"""Adapter bridging AgentEngine, ToolExecutor, and optional Elasticsearch into AgentWorker."""

import logging
from typing import Any, Dict, List, Optional

from app.agents.definition import AgentDefinition, agent_definition_from_model
from app.agents.engine import AgentEngine
from app.agents.results import AgentExecutionContext
from app.events import EventEnvelope
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.orchestration.evidence import EvidenceEvaluator
from app.services.elasticsearch_index_service import (
    ElasticsearchIndexService,
    FindingDocument,
)
from app.services.elasticsearch_vector_service import (
    ElasticsearchVectorService,
    EmbeddingProvider,
    VectorDocument,
)
from app.workers.agent_worker import AgentExecutor
from app.workers.retry import NonRetryableError, RetryableError

logger = logging.getLogger("neurogrid.engine_executor")

_RETRIEVAL_CAPABILITIES = frozenset({"research", "analysis", "verification"})
_MAX_RETRIEVED_ITEMS = 5
_MAX_ITEM_CONTENT_CHARS = 12000
_MAX_PRIOR_FINDINGS_TOTAL_CHARS = 24000


def _trim_at_boundary(text: str, max_chars: int) -> str:
    """Trim text cleanly at a sentence or word boundary without cutting mid-word."""
    if max_chars <= 0:
        return ""
    if len(text) <= max_chars:
        return text

    candidate = text[:max_chars].rstrip()
    # Prefer cutting at a sentence/newline boundary in the latter half of the budget.
    min_boundary = max_chars // 2
    for sep in ("\n\n", "\n", ". ", "! ", "? "):
        idx = candidate.rfind(sep)
        if idx >= min_boundary:
            end = idx + (1 if sep in (". ", "! ", "? ") else 0)
            return candidate[:end].rstrip()

    # Fall back to word boundary.
    space_idx = candidate.rfind(" ")
    if space_idx >= min_boundary:
        return candidate[:space_idx].rstrip()
    return candidate


def _compress_structured_content(text: str, max_chars: int) -> tuple[str, bool, bool]:
    """Fit finding content within max_chars using loss-aware structured preservation.

    Returns (formatted_text, truncated, summarized).
    """
    if len(text) <= max_chars:
        return text, False, False

    notice = "\n\n[Note: Content compressed to fit context budget; key sections preserved.]"
    budget = max(0, max_chars - len(notice))
    if budget == 0:
        return _trim_at_boundary(text, max_chars), True, False

    # Split into markdown sections/paragraphs to preserve coverage across findings,
    # evidence, risks, recommendations, and confidence.
    blocks = [b.strip() for b in text.split("\n\n") if b.strip()]
    if len(blocks) <= 1:
        return _trim_at_boundary(text, budget) + notice, True, False

    per_block_budget = max(120, budget // len(blocks))
    selected: List[str] = []
    used = 0
    for block in blocks:
        remaining = budget - used
        if remaining <= 40:
            break
        piece_limit = min(per_block_budget, remaining)
        piece = (
            block
            if len(block) <= piece_limit
            else _trim_at_boundary(block, piece_limit)
        )
        if piece:
            selected.append(piece)
            used += len(piece) + 2

    if not selected:
        return _trim_at_boundary(text, budget) + notice, True, False

    combined = "\n\n".join(selected)
    if len(combined) > budget:
        combined = _trim_at_boundary(combined, budget)
    return combined + notice, True, True


class EngineAgentExecutor(AgentExecutor):
    """Executes an assigned AgentExecution using AgentEngine + authorized tools + optional ES."""

    def __init__(
        self,
        engine: AgentEngine,
        *,
        agent_model: Optional[Agent] = None,
        index_service: Optional[ElasticsearchIndexService] = None,
        vector_service: Optional[ElasticsearchVectorService] = None,
        embedding_provider: Optional[EmbeddingProvider] = None,
    ) -> None:
        self._engine = engine
        self._agent_model = agent_model
        self._index_service = index_service
        self._vector_service = vector_service
        self._embedding_provider = embedding_provider

    async def _retrieve_prior_findings(
        self,
        definition: AgentDefinition,
        event: EventEnvelope[Any],
        task_title: str,
    ) -> List[Dict[str, Any]]:
        if not (set(definition.capabilities) & _RETRIEVAL_CAPABILITIES):
            return []
        if self._index_service is None and self._vector_service is None:
            return []

        query_vector: Optional[List[float]] = None
        if self._vector_service is not None and self._embedding_provider is not None:
            try:
                query_vector = await self._embedding_provider.embed_text(task_title)
            except Exception as exc:
                logger.warning(
                    "Embedding generation for retrieval degraded (%s)",
                    type(exc).__name__,
                )
                query_vector = None

        evaluator = EvidenceEvaluator(
            index_service=self._index_service,
            vector_service=self._vector_service,
        )
        hits = await evaluator.retrieve_supporting_evidence(
            query_text=task_title,
            task_id=event.task_id,
            limit=_MAX_RETRIEVED_ITEMS,
            query_vector=query_vector,
        )
        bounded: List[Dict[str, Any]] = []
        selected_hits = hits[:_MAX_RETRIEVED_ITEMS]
        remaining_total = _MAX_PRIOR_FINDINGS_TOTAL_CHARS
        for idx, hit in enumerate(selected_hits):
            raw_content = str(hit.source.get("content") or "")
            items_left = max(1, len(selected_hits) - idx)
            item_budget = min(
                _MAX_ITEM_CONTENT_CHARS,
                max(500, remaining_total // items_left),
            )
            content, truncated, summarized = _compress_structured_content(
                raw_content, item_budget
            )
            remaining_total = max(0, remaining_total - len(content))
            raw_title = str(hit.source.get("title") or "")
            bounded.append(
                {
                    "id": hit.id,
                    "title": _trim_at_boundary(raw_title, 160),
                    "content": content,
                    "source": str(hit.source.get("source") or ""),
                    "unverified_reference": True,
                    "truncated": truncated,
                    "summarized": summarized,
                    "original_chars": len(raw_content),
                    "included_chars": len(content),
                }
            )
        return bounded

    async def _project_execution_output(
        self,
        *,
        event: EventEnvelope[Any],
        execution: AgentExecution,
        definition: AgentDefinition,
        summary: str,
        confidence: Optional[float],
    ) -> None:
        if not summary.strip():
            return
        if self._index_service is None and self._vector_service is None:
            return

        if self._index_service is not None:
            try:
                await self._index_service.index_finding(
                    FindingDocument(
                        finding_id=execution.id,
                        task_id=event.task_id,
                        execution_id=execution.id,
                        agent_id=definition.agent_id,
                        title=summary[:300],
                        content=summary,
                        category=definition.role,
                        confidence=confidence if confidence is not None else 0.0,
                        source="agent_execution",
                    )
                )
            except Exception as exc:
                logger.warning(
                    "Elasticsearch execution projection degraded (%s)",
                    type(exc).__name__,
                )

        if self._vector_service is not None and self._embedding_provider is not None:
            try:
                vec = await self._embedding_provider.embed_text(summary[:2000])
                await self._vector_service.index_vector_document(
                    VectorDocument(
                        doc_id=execution.id,
                        task_id=event.task_id,
                        execution_id=execution.id,
                        agent_id=definition.agent_id,
                        category=definition.role,
                        title=summary[:300],
                        content=summary,
                        embedding=vec,
                    )
                )
            except Exception as exc:
                logger.warning(
                    "Elasticsearch execution vector projection degraded (%s)",
                    type(exc).__name__,
                )

    async def execute(
        self,
        event: EventEnvelope[Any],
        execution: AgentExecution,
        *,
        agent_model: Optional[Agent] = None,
    ) -> Dict[str, Any]:
        resolved_agent = agent_model or self._agent_model
        if resolved_agent is None:
            raise NonRetryableError("Agent model is required for EngineAgentExecutor.")

        definition = agent_definition_from_model(resolved_agent)
        authorized_tools = [
            t.name for t in self._engine.get_authorized_tools(definition)
        ]

        input_data = dict(execution.input_data or {})
        input_data["authorized_tools"] = authorized_tools
        task_title = str(input_data.get("task_title") or f"Task {event.task_id}")

        retrieved = await self._retrieve_prior_findings(definition, event, task_title)
        if retrieved:
            input_data["retrieved_prior_findings"] = retrieved

        context = AgentExecutionContext(
            task_id=event.task_id,
            execution_id=execution.id,
            correlation_id=event.correlation_id,
            task_title=task_title,
            input_data=input_data,
        )

        result = await self._engine.execute(definition, context)
        if result.status == "failed":
            err = result.error
            if err is not None and err.retryable:
                raise RetryableError(err.message)
            raise NonRetryableError(err.message if err else "Agent execution failed.")

        output = result.output
        summary = output.summary if output else ""
        await self._project_execution_output(
            event=event,
            execution=execution,
            definition=definition,
            summary=summary,
            confidence=result.confidence,
        )

        return {
            "summary": summary,
            "findings": output.findings if output else [],
            "confidence": result.confidence,
            "evidence_refs": result.evidence_refs,
            "token_usage": result.token_usage,
            "duration_ms": result.duration_ms,
            "authorized_tools": authorized_tools,
            "retrieved_finding_ids": [r["id"] for r in retrieved],
        }
