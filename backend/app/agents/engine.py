"""Asynchronous agent execution engine using ProviderRegistry."""

import asyncio
import json
import logging
import time
from typing import List, Optional

from app.agents.definition import AgentDefinition
from app.agents.providers.registry import ProviderRegistry
from app.agents.results import (
    AgentExecutionContext,
    AgentExecutionError,
    AgentOutput,
    AgentResult,
)
from app.agents.schemas import (
    LLMMessage,
    LLMRequest,
    ProviderNotConfiguredError,
    ProviderResponseError,
    ProviderTimeoutError,
    UnknownProviderError,
)
from app.agents.tools.base import BaseTool
from app.agents.tools.executor import ToolExecutor
from app.core.config import Settings

logger = logging.getLogger("neurogrid.agent_engine")


class AgentEngine:
    """Executes an AgentDefinition against an AgentExecutionContext safely."""

    def __init__(
        self,
        registry: ProviderRegistry,
        settings: Settings,
        *,
        tool_executor: Optional[ToolExecutor] = None,
    ) -> None:
        self._registry = registry
        self._settings = settings
        self._tool_executor = tool_executor

    def get_authorized_tools(self, definition: AgentDefinition) -> List[BaseTool]:
        """Return enabled tools authorized by the agent's declared capabilities."""
        if self._tool_executor is None:
            return []
        return self._tool_executor.registry.list_authorized_tools(
            definition.capabilities
        )

    def _build_request(
        self, definition: AgentDefinition, context: AgentExecutionContext
    ) -> LLMRequest:
        user_payload = {
            "task_title": context.task_title,
            "task_description": context.task_description,
            "input_data": context.input_data,
        }
        serialized = json.dumps(user_payload, default=str)
        max_chars = 32000
        if len(serialized) > max_chars:
            serialized = serialized[:max_chars] + "... [TRUNCATED]"
        return LLMRequest(
            messages=[
                LLMMessage(role="system", content=definition.system_prompt),
                LLMMessage(
                    role="user",
                    content=serialized,
                ),
            ],
            model=definition.model_name,
        )

    async def execute(
        self,
        definition: AgentDefinition,
        context: AgentExecutionContext,
        *,
        structured: bool = False,
    ) -> AgentResult:
        """Run the configured LLM provider with bounded timeout and safe error handling."""
        started = time.perf_counter()

        if not definition.enabled:
            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=AgentExecutionError(
                    error_type="AgentDisabled",
                    message="Agent definition is disabled.",
                    retryable=False,
                ),
            )

        try:
            provider = self._registry.get(definition.provider_name, self._settings)
        except (UnknownProviderError, ProviderNotConfiguredError) as exc:
            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=AgentExecutionError(
                    error_type=type(exc).__name__,
                    message=str(exc),
                    retryable=False,
                ),
            )

        request = self._build_request(definition, context)

        try:
            if structured:
                output = await asyncio.wait_for(
                    provider.generate_structured(request, AgentOutput),
                    timeout=context.timeout_seconds,
                )
                token_usage: dict[str, int] = {}
            else:
                llm_resp = await asyncio.wait_for(
                    provider.generate_text(request),
                    timeout=context.timeout_seconds,
                )
                output = AgentOutput(
                    summary=llm_resp.content,
                    raw_text=llm_resp.content,
                    confidence=None,
                    evidence_refs=[],
                )
                token_usage = dict(llm_resp.usage)

            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="completed",
                output=output,
                confidence=output.confidence,
                evidence_refs=list(output.evidence_refs),
                token_usage=token_usage,
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
            )
        except (asyncio.TimeoutError, ProviderTimeoutError) as exc:
            logger.warning(
                "Agent %s execution timed out (%s)",
                definition.agent_id,
                type(exc).__name__,
            )
            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=AgentExecutionError(
                    error_type="ExecutionTimeout",
                    message="Agent execution timed out.",
                    retryable=True,
                ),
            )
        except ProviderResponseError as exc:
            logger.warning(
                "Agent %s provider error (%s)",
                definition.agent_id,
                type(exc).__name__,
            )
            msg = str(exc)
            is_auth_err = "authentication failed" in msg.lower() or "401" in msg or "403" in msg
            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=AgentExecutionError(
                    error_type=type(exc).__name__,
                    message=msg,
                    retryable=not is_auth_err,
                ),
            )
        except Exception as exc:
            logger.warning(
                "Agent %s unexpected execution failure (%s)",
                definition.agent_id,
                type(exc).__name__,
            )
            return AgentResult(
                agent_id=definition.agent_id,
                execution_id=context.execution_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=AgentExecutionError(
                    error_type=type(exc).__name__,
                    message="Agent execution failed.",
                    retryable=False,
                ),
            )
