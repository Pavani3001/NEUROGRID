"""Multi-agent collaboration service with bounded reviews and coordinator routing."""

import logging
import time
import uuid
from typing import Dict, List, Optional, Sequence

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.events import (
    AGENT_EXECUTIONS_TOPIC,
    AgentTaskAssignedPayload,
    EventEnvelope,
)
from app.models.execution import AgentExecution
from app.orchestration.collaboration_schemas import (
    AgentFinding,
    AgentReview,
    CollaborationLimits,
    CollaborationRound,
    CollaborationSummary,
    RevisionRequest,
)
from app.orchestration.coordinator import WorkflowCoordinator
from app.orchestration.evidence import EvidenceEvaluator
from app.repositories.agent_repository import AgentRepository
from app.repositories.execution_repository import ExecutionRepository
from app.repositories.outbox_repository import OutboxRepository
from app.services.elasticsearch_index_service import (
    ElasticsearchIndexService,
    EvidenceDocument,
    FindingDocument,
)
from app.services.elasticsearch_vector_service import (
    ElasticsearchVectorService,
    EmbeddingProvider,
    VectorDocument,
)

logger = logging.getLogger("neurogrid.collaboration")


class CollaborationService:
    """Coordinates finding sharing, peer review, and bounded revision routing."""

    def __init__(
        self,
        coordinator: WorkflowCoordinator,
        settings: Settings,
        *,
        evaluator: Optional[EvidenceEvaluator] = None,
        index_service: Optional[ElasticsearchIndexService] = None,
        vector_service: Optional[ElasticsearchVectorService] = None,
        embedding_provider: Optional[EmbeddingProvider] = None,
    ) -> None:
        self._coordinator = coordinator
        self._settings = settings
        self._index_service = index_service
        self._vector_service = vector_service
        self._embedding_provider = embedding_provider
        self._evaluator = evaluator or EvidenceEvaluator(
            index_service=index_service, vector_service=vector_service
        )

    async def record_finding(
        self, finding: AgentFinding, session: AsyncSession
    ) -> bool:
        """Idempotently persist a finding on its AgentExecution in Neon."""
        exec_repo = ExecutionRepository(session)
        execution = await exec_repo.get_by_id(finding.execution_id)
        if execution is None:
            raise ValueError(f"Execution {finding.execution_id} not found.")

        output_data = dict(execution.output_data or {})
        ledger = list(output_data.get("findings_ledger", []))
        existing_ids = {str(item.get("finding_id")) for item in ledger if isinstance(item, dict)}
        if str(finding.finding_id) in existing_ids:
            return False

        ledger.append(finding.model_dump(mode="json"))
        output_data["findings_ledger"] = ledger
        await exec_repo.update(execution, output_data=output_data)
        await session.flush()

        # Best-effort Elasticsearch projection (Neon remains durable source of truth)
        await self._project_finding_to_elasticsearch(finding)
        return True

    async def _project_finding_to_elasticsearch(self, finding: AgentFinding) -> None:
        if self._index_service is None and self._vector_service is None:
            return
        if self._index_service is not None:
            try:
                await self._index_service.index_finding(
                    FindingDocument(
                        finding_id=finding.finding_id,
                        task_id=finding.task_id,
                        execution_id=finding.execution_id,
                        agent_id=finding.agent_id,
                        title=finding.conclusion[:300],
                        content=finding.conclusion,
                        category="finding",
                        confidence=finding.confidence if finding.confidence is not None else 0.0,
                        source="collaboration",
                    )
                )
                for ev in finding.evidence_refs:
                    await self._index_service.index_evidence(
                        EvidenceDocument(
                            evidence_id=ev.evidence_id,
                            task_id=finding.task_id,
                            execution_id=finding.execution_id,
                            finding_id=finding.finding_id,
                            evidence_type=ev.source_type,
                            content=ev.excerpt or ev.provenance,
                            source_url=ev.source_ref,
                        )
                    )
            except Exception as exc:
                logger.warning(
                    "Elasticsearch finding projection degraded (%s)", type(exc).__name__
                )

        if self._vector_service is not None and self._embedding_provider is not None:
            try:
                vec = await self._embedding_provider.embed_text(finding.conclusion)
                await self._vector_service.index_vector_document(
                    VectorDocument(
                        doc_id=finding.finding_id,
                        task_id=finding.task_id,
                        execution_id=finding.execution_id,
                        agent_id=finding.agent_id,
                        category="finding",
                        title=finding.conclusion[:300],
                        content=finding.conclusion,
                        embedding=vec,
                    )
                )
            except Exception as exc:
                logger.warning(
                    "Elasticsearch vector projection degraded (%s)", type(exc).__name__
                )

    async def list_shared_findings(
        self, task_id: uuid.UUID, session: AsyncSession
    ) -> List[AgentFinding]:
        """Load all findings recorded across executions for a workflow task."""
        exec_repo = ExecutionRepository(session)
        executions = await exec_repo.list_by_task(task_id)
        findings: List[AgentFinding] = []
        for ex in executions:
            for raw in (ex.output_data or {}).get("findings_ledger", []):
                try:
                    findings.append(AgentFinding.model_validate(raw))
                except Exception as exc:
                    logger.warning(
                        "Skipping malformed finding in execution %s (%s)",
                        ex.id,
                        type(exc).__name__,
                    )
        return findings

    def review_finding(
        self,
        finding: AgentFinding,
        *,
        reviewer_agent_id: uuid.UUID,
        all_findings: Sequence[AgentFinding],
        allow_self_review: bool = False,
        comments: Optional[str] = None,
    ) -> AgentReview:
        """Evaluate a finding as a peer reviewer, blocking self-review by default."""
        if reviewer_agent_id == finding.agent_id and not allow_self_review:
            raise PermissionError(
                f"Agent '{reviewer_agent_id}' cannot review its own finding '{finding.finding_id}'."
            )

        assessment = self._evaluator.evaluate_finding(finding, all_findings)
        return AgentReview(
            finding_id=finding.finding_id,
            reviewer_agent_id=reviewer_agent_id,
            approved=(assessment.status == "verified"),
            assessment=assessment,
            comments=comments,
        )

    async def route_revision_request(
        self,
        *,
        finding: AgentFinding,
        review: AgentReview,
        attempt_number: int,
        session: AsyncSession,
    ) -> RevisionRequest:
        """Create a RevisionRequest and dispatch it through the existing outbox/coordinator."""
        reasons = list(review.assessment.notes)
        if review.assessment.unsupported_claim_ids:
            reasons.append(
                f"Unsupported claims: {[str(cid) for cid in review.assessment.unsupported_claim_ids]}"
            )
        if review.assessment.missing_evidence_claim_ids:
            reasons.append(
                f"Missing evidence for claims: {[str(cid) for cid in review.assessment.missing_evidence_claim_ids]}"
            )
        if not reasons:
            reasons.append(f"Evidence status is '{review.assessment.status}'.")

        revision = RevisionRequest(
            finding_id=finding.finding_id,
            task_id=finding.task_id,
            target_agent_id=finding.agent_id,
            requested_by_agent_id=review.reviewer_agent_id,
            correlation_id=finding.correlation_id,
            attempt_number=attempt_number,
            reasons=reasons,
        )

        exec_repo = ExecutionRepository(session)
        agent_repo = AgentRepository(session)
        outbox_repo = OutboxRepository(session)

        parent_exec = await exec_repo.get_by_id(finding.execution_id)
        workflow_id = parent_exec.workflow_id if parent_exec else None
        agent = await agent_repo.get_by_id(finding.agent_id)

        rev_exec_id = uuid.uuid5(
            uuid.NAMESPACE_URL,
            f"neurogrid:revision:{finding.finding_id}:{attempt_number}",
        )
        existing = await exec_repo.get_by_id(rev_exec_id)
        if existing is None:
            input_data = {
                "revision_id": str(revision.revision_id),
                "finding_id": str(finding.finding_id),
                "attempt_number": attempt_number,
                "reasons": reasons,
                "dispatched": True,
            }
            await exec_repo.create(
                id=rev_exec_id,
                task_id=finding.task_id,
                agent_id=finding.agent_id,
                workflow_id=workflow_id,
                status="pending",
                input_data=input_data,
            )

            assigned = EventEnvelope[AgentTaskAssignedPayload](
                event_type="agent.task.assigned",
                task_id=finding.task_id,
                execution_id=rev_exec_id,
                correlation_id=finding.correlation_id,
                source="neurogrid-collaboration",
                payload=AgentTaskAssignedPayload(
                    agent_id=finding.agent_id,
                    agent_name=agent.name if agent else str(finding.agent_id),
                    agent_role=agent.role if agent else "worker",
                    model_provider=agent.model_provider if agent else "openai",
                    model_name=agent.model_name if agent else self._settings.LLM_MODEL,
                    input_data=input_data,
                ),
            )
            await outbox_repo.enqueue(
                aggregate_type="agent_execution",
                aggregate_id=rev_exec_id,
                event_type=assigned.event_type,
                schema_version=assigned.schema_version,
                topic=self._settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
                partition_key=str(finding.task_id),
                payload=assigned.model_dump(mode="json"),
            )
            await session.flush()

        return revision

    async def evaluate_collaboration_round(
        self,
        *,
        task_id: uuid.UUID,
        correlation_id: uuid.UUID,
        findings: Sequence[AgentFinding],
        reviewer_agent_ids: Sequence[uuid.UUID],
        limits: CollaborationLimits,
        session: AsyncSession,
        round_number: int = 1,
        revision_counts: Optional[Dict[uuid.UUID, int]] = None,
        total_tasks_so_far: int = 0,
        started_monotonic: Optional[float] = None,
        allow_self_review: bool = False,
    ) -> CollaborationSummary:
        """Run one bounded peer-review & revision round without fabricating consensus."""
        if round_number > limits.max_rounds:
            return CollaborationSummary(
                task_id=task_id,
                correlation_id=correlation_id,
                status="incomplete",
                rounds_completed=round_number - 1,
                total_findings=len(findings),
                total_reviews=0,
                total_revisions=0,
                incomplete_reason=f"Maximum collaboration rounds ({limits.max_rounds}) reached.",
            )

        if (
            started_monotonic is not None
            and (time.monotonic() - started_monotonic) > limits.max_execution_seconds
        ):
            return CollaborationSummary(
                task_id=task_id,
                correlation_id=correlation_id,
                status="incomplete",
                rounds_completed=round_number - 1,
                total_findings=len(findings),
                total_reviews=0,
                total_revisions=0,
                incomplete_reason="Maximum collaboration execution time exceeded.",
            )

        rev_counts = dict(revision_counts or {})
        capped_reviewers = list(reviewer_agent_ids)[: limits.max_reviewers]
        reviews: List[AgentReview] = []
        revisions: List[RevisionRequest] = []
        incomplete_reason: Optional[str] = None
        current_tasks = total_tasks_so_far

        for finding in findings:
            eligible_reviewers = [
                rid
                for rid in capped_reviewers
                if allow_self_review or rid != finding.agent_id
            ]
            if not eligible_reviewers:
                incomplete_reason = (
                    f"No eligible peer reviewer for finding '{finding.finding_id}'."
                )
                continue

            for reviewer_id in eligible_reviewers:
                review = self.review_finding(
                    finding,
                    reviewer_agent_id=reviewer_id,
                    all_findings=findings,
                    allow_self_review=allow_self_review,
                )
                reviews.append(review)

                if not review.approved:
                    used = rev_counts.get(finding.finding_id, 0)
                    if used >= limits.max_revisions_per_finding:
                        incomplete_reason = (
                            f"Max revisions ({limits.max_revisions_per_finding}) reached for finding '{finding.finding_id}'."
                        )
                    elif current_tasks >= limits.max_total_tasks:
                        incomplete_reason = (
                            f"Max total collaboration tasks ({limits.max_total_tasks}) reached."
                        )
                    else:
                        next_attempt = used + 1
                        rev_req = await self.route_revision_request(
                            finding=finding,
                            review=review,
                            attempt_number=next_attempt,
                            session=session,
                        )
                        rev_counts[finding.finding_id] = next_attempt
                        current_tasks += 1
                        revisions.append(rev_req)
                        incomplete_reason = (
                            incomplete_reason
                            or f"Revision requested for finding '{finding.finding_id}'."
                        )

        all_approved = bool(reviews) and all(r.approved for r in reviews) and incomplete_reason is None
        status = "consensus" if all_approved else "incomplete"
        if status == "incomplete" and not incomplete_reason:
            incomplete_reason = "No findings or reviews reached verified consensus."

        round_record = CollaborationRound(
            round_number=round_number,
            finding_ids=[f.finding_id for f in findings],
            reviews=reviews,
            revision_requests=revisions,
        )
        return CollaborationSummary(
            task_id=task_id,
            correlation_id=correlation_id,
            status=status,
            rounds_completed=round_number,
            total_findings=len(findings),
            total_reviews=len(reviews),
            total_revisions=len(revisions),
            assessments=[r.assessment for r in reviews],
            incomplete_reason=incomplete_reason,
            rounds=[round_record],
        )
