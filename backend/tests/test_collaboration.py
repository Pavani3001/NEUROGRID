"""Mocked unit tests for Milestone 7C collaboration and evidence evaluation."""

import time
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.core.config import Settings
from app.models.execution import AgentExecution
from app.orchestration import (
    AgentFinding,
    Claim,
    CollaborationLimits,
    CollaborationService,
    EvidenceEvaluator,
    EvidenceReference,
    WorkflowCoordinator,
)


def _finding(
    *,
    task_id=None,
    execution_id=None,
    agent_id=None,
    correlation_id=None,
    claims=None,
    evidence_refs=None,
    confidence=None,
) -> AgentFinding:
    return AgentFinding(
        task_id=task_id or uuid.uuid4(),
        execution_id=execution_id or uuid.uuid4(),
        agent_id=agent_id or uuid.uuid4(),
        correlation_id=correlation_id or uuid.uuid4(),
        conclusion="Assessment conclusion.",
        claims=claims or [],
        evidence_refs=evidence_refs or [],
        confidence=confidence,
    )


@pytest.mark.asyncio
async def test_shared_findings_and_duplicate_finding_idempotency() -> None:
    """Findings are persisted once per finding_id and shared across workflow executions."""
    task_id = uuid.uuid4()
    exec_id = uuid.uuid4()
    agent_id = uuid.uuid4()
    corr_id = uuid.uuid4()

    execution = AgentExecution(
        id=exec_id, task_id=task_id, agent_id=agent_id, status="completed", output_data={}
    )
    finding = _finding(
        task_id=task_id,
        execution_id=exec_id,
        agent_id=agent_id,
        correlation_id=corr_id,
    )
    assert finding.confidence is None  # no fabricated confidence

    session = AsyncMock()
    svc = CollaborationService(WorkflowCoordinator(Settings(_env_file=None)), Settings(_env_file=None))

    with patch("app.orchestration.collaboration.ExecutionRepository.get_by_id", return_value=execution):
        assert await svc.record_finding(finding, session) is True
        # Duplicate finding_id is idempotent
        assert await svc.record_finding(finding, session) is False

    with patch("app.orchestration.collaboration.ExecutionRepository.list_by_task", return_value=[execution]):
        shared = await svc.list_shared_findings(task_id, session)
    assert len(shared) == 1
    assert shared[0].finding_id == finding.finding_id
    assert shared[0].correlation_id == corr_id


def test_evidence_provenance_unsupported_missing_and_contradictions() -> None:
    """EvidenceEvaluator flags unsupported/missing claims, unverified refs, and contradictions."""
    evaluator = EvidenceEvaluator()

    # 1. Verified finding
    ev_ok = EvidenceReference(
        source_type="document",
        source_ref="doc://123",
        verification_status="verified",
        provenance="neon-audit",
    )
    c_ok = Claim(
        statement="Service A is healthy.",
        subject_key="service_a_health",
        polarity="affirms",
        evidence_ids=[ev_ok.evidence_id],
    )
    f_verified = _finding(claims=[c_ok], evidence_refs=[ev_ok])
    res_ok = evaluator.evaluate_finding(f_verified, [f_verified])
    assert res_ok.status == "verified"
    assert res_ok.unsupported_claim_ids == []

    # 2. Missing evidence & verified without source_ref
    ev_no_ref = EvidenceReference(
        source_type="external_url",
        source_ref=None,
        verification_status="verified",
        provenance="claim-only",
    )
    c_missing = Claim(statement="Unsupported claim", evidence_ids=[])
    f_insuff = _finding(claims=[c_missing], evidence_refs=[ev_no_ref])
    res_insuff = evaluator.evaluate_finding(f_insuff)
    assert res_insuff.status == "insufficient"
    assert c_missing.claim_id in res_insuff.missing_evidence_claim_ids
    assert ev_no_ref.evidence_id in res_insuff.unverified_evidence_ids

    # 3. Contradictory findings
    c_deny = Claim(
        statement="Service A is down.",
        subject_key="service_a_health",
        polarity="denies",
        evidence_ids=[ev_ok.evidence_id],
    )
    f_contradict = _finding(claims=[c_deny], evidence_refs=[ev_ok])
    res_conflict = evaluator.evaluate_finding(f_verified, [f_verified, f_contradict])
    assert res_conflict.status == "conflicting"
    assert f_contradict.finding_id in res_conflict.contradicting_finding_ids


def test_self_review_prevention() -> None:
    """An agent cannot review its own finding unless explicitly permitted."""
    agent_id = uuid.uuid4()
    finding = _finding(agent_id=agent_id)
    svc = CollaborationService(WorkflowCoordinator(Settings(_env_file=None)), Settings(_env_file=None))

    with pytest.raises(PermissionError, match="cannot review its own finding"):
        svc.review_finding(finding, reviewer_agent_id=agent_id, all_findings=[finding])

    # Allowed only when explicitly permitted
    review = svc.review_finding(
        finding,
        reviewer_agent_id=agent_id,
        all_findings=[finding],
        allow_self_review=True,
    )
    assert review.reviewer_agent_id == agent_id


@pytest.mark.asyncio
async def test_revision_routing_and_bounded_limits() -> None:
    """Revisions route through outbox with correlation IDs; limits mark summary incomplete."""
    task_id = uuid.uuid4()
    corr_id = uuid.uuid4()
    author_id = uuid.uuid4()
    reviewer_id = uuid.uuid4()
    exec_id = uuid.uuid4()

    unsupported = _finding(
        task_id=task_id,
        execution_id=exec_id,
        agent_id=author_id,
        correlation_id=corr_id,
        claims=[Claim(statement="Unbacked claim", evidence_ids=[])],
    )
    parent_exec = AgentExecution(
        id=exec_id, task_id=task_id, agent_id=author_id, workflow_id=uuid.uuid4(), status="completed"
    )
    session = AsyncMock()
    session.add = MagicMock()
    enqueued = []

    async def _fake_enqueue(**kwargs):
        enqueued.append(kwargs)
        return SimpleNamespace(**kwargs)

    svc = CollaborationService(
        WorkflowCoordinator(Settings(_env_file=None)),
        Settings(_env_file=None),
    )

    with (
        patch(
            "app.orchestration.collaboration.ExecutionRepository.get_by_id",
            side_effect=[parent_exec, None],
        ),
        patch("app.orchestration.collaboration.AgentRepository.get_by_id", return_value=None),
        patch("app.orchestration.collaboration.ExecutionRepository.create", new=AsyncMock()),
        patch("app.orchestration.collaboration.OutboxRepository.enqueue", side_effect=_fake_enqueue),
    ):
        summary = await svc.evaluate_collaboration_round(
            task_id=task_id,
            correlation_id=corr_id,
            findings=[unsupported],
            reviewer_agent_ids=[reviewer_id],
            limits=CollaborationLimits(max_rounds=2, max_revisions_per_finding=1),
            session=session,
            round_number=1,
        )

    assert summary.status == "incomplete"
    assert summary.total_revisions == 1
    assert summary.rounds[0].revision_requests[0].correlation_id == corr_id
    assert len(enqueued) == 1
    assert enqueued[0]["event_type"] == "agent.task.assigned"
    assert enqueued[0]["payload"]["correlation_id"] == str(corr_id)

    # Round limit reached -> incomplete without running reviews
    round_limit = await svc.evaluate_collaboration_round(
        task_id=task_id,
        correlation_id=corr_id,
        findings=[unsupported],
        reviewer_agent_ids=[reviewer_id],
        limits=CollaborationLimits(max_rounds=2),
        session=session,
        round_number=3,
    )
    assert round_limit.status == "incomplete"
    assert "Maximum collaboration rounds" in (round_limit.incomplete_reason or "")

    # Revision attempt limit reached -> incomplete without routing new revision
    rev_limit = await svc.evaluate_collaboration_round(
        task_id=task_id,
        correlation_id=corr_id,
        findings=[unsupported],
        reviewer_agent_ids=[reviewer_id],
        limits=CollaborationLimits(max_rounds=3, max_revisions_per_finding=1),
        session=session,
        round_number=2,
        revision_counts={unsupported.finding_id: 1},
    )
    assert rev_limit.status == "incomplete"
    assert rev_limit.total_revisions == 0
    assert "Max revisions" in (rev_limit.incomplete_reason or "")

    # Execution time limit reached
    time_limit = await svc.evaluate_collaboration_round(
        task_id=task_id,
        correlation_id=corr_id,
        findings=[unsupported],
        reviewer_agent_ids=[reviewer_id],
        limits=CollaborationLimits(max_execution_seconds=0.01),
        session=session,
        started_monotonic=time.monotonic() - 5.0,
    )
    assert time_limit.status == "incomplete"
    assert "time exceeded" in (time_limit.incomplete_reason or "")


@pytest.mark.asyncio
async def test_elasticsearch_unavailable_fallback_in_evidence_evaluator() -> None:
    """EvidenceEvaluator degrades cleanly when Elasticsearch is unavailable."""
    failing_es = MagicMock()
    failing_es.search = AsyncMock(side_effect=RuntimeError("es down"))
    evaluator = EvidenceEvaluator(index_service=failing_es)

    hits = await evaluator.retrieve_supporting_evidence(
        query_text="kafka", task_id=uuid.uuid4()
    )
    assert hits == []
