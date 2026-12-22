"""Pydantic schemas for multi-agent collaboration and evidence evaluation."""

import uuid
from datetime import datetime, timezone
from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


EvidenceStatus = Literal["verified", "unverified", "insufficient", "conflicting"]


class EvidenceReference(BaseModel):
    """Reference to supporting evidence; never fabricates URLs or verification."""

    model_config = ConfigDict(extra="forbid")

    evidence_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    source_type: str = Field(..., min_length=1, max_length=64)
    source_ref: Optional[str] = Field(default=None, max_length=2048)
    excerpt: Optional[str] = Field(default=None, max_length=4000)
    verification_status: EvidenceStatus = "unverified"
    provenance: str = Field(..., min_length=1, max_length=200)


class Claim(BaseModel):
    """Individual claim made inside an AgentFinding."""

    model_config = ConfigDict(extra="forbid")

    claim_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    statement: str = Field(..., min_length=1, max_length=4000)
    subject_key: Optional[str] = Field(default=None, max_length=160)
    polarity: Literal["affirms", "denies", "neutral"] = "neutral"
    evidence_ids: List[uuid.UUID] = Field(default_factory=list)
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)


class AgentFinding(BaseModel):
    """Structured finding produced by an agent during a workflow execution."""

    model_config = ConfigDict(extra="forbid")

    finding_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    task_id: uuid.UUID
    execution_id: uuid.UUID
    agent_id: uuid.UUID
    correlation_id: uuid.UUID
    conclusion: str = Field(..., min_length=1, max_length=4000)
    claims: List[Claim] = Field(default_factory=list)
    evidence_refs: List[EvidenceReference] = Field(default_factory=list)
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    limitations: List[str] = Field(default_factory=list)
    assumptions: List[str] = Field(default_factory=list)
    uncertainty: Optional[str] = Field(default=None, max_length=1000)
    revision_number: int = Field(default=0, ge=0)
    created_at: datetime = Field(default_factory=_utcnow)

    @field_validator("created_at")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class EvidenceAssessment(BaseModel):
    """Result of evaluating claims, provenance, and contradictions for a finding."""

    model_config = ConfigDict(extra="forbid")

    finding_id: uuid.UUID
    status: EvidenceStatus
    unsupported_claim_ids: List[uuid.UUID] = Field(default_factory=list)
    missing_evidence_claim_ids: List[uuid.UUID] = Field(default_factory=list)
    contradicting_finding_ids: List[uuid.UUID] = Field(default_factory=list)
    unverified_evidence_ids: List[uuid.UUID] = Field(default_factory=list)
    verified_evidence_ids: List[uuid.UUID] = Field(default_factory=list)
    notes: List[str] = Field(default_factory=list)


class AgentReview(BaseModel):
    """Peer review of an AgentFinding by another agent."""

    model_config = ConfigDict(extra="forbid")

    review_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    finding_id: uuid.UUID
    reviewer_agent_id: uuid.UUID
    approved: bool
    assessment: EvidenceAssessment
    comments: Optional[str] = Field(default=None, max_length=2000)
    created_at: datetime = Field(default_factory=_utcnow)


class RevisionRequest(BaseModel):
    """Bounded request for an agent to revise a finding."""

    model_config = ConfigDict(extra="forbid")

    revision_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    finding_id: uuid.UUID
    task_id: uuid.UUID
    target_agent_id: uuid.UUID
    requested_by_agent_id: uuid.UUID
    correlation_id: uuid.UUID
    attempt_number: int = Field(..., ge=1)
    reasons: List[str] = Field(..., min_length=1)
    created_at: datetime = Field(default_factory=_utcnow)


class CollaborationLimits(BaseModel):
    """Hard bounds preventing infinite agent-to-agent collaboration loops."""

    model_config = ConfigDict(extra="forbid")

    max_rounds: int = Field(default=3, ge=1, le=20)
    max_revisions_per_finding: int = Field(default=2, ge=0, le=10)
    max_reviewers: int = Field(default=3, ge=1, le=20)
    max_total_tasks: int = Field(default=20, ge=1, le=100)
    max_execution_seconds: float = Field(default=300.0, gt=0.0)


class CollaborationRound(BaseModel):
    """Record of a single peer-review and revision round."""

    model_config = ConfigDict(extra="forbid")

    round_number: int = Field(..., ge=1)
    finding_ids: List[uuid.UUID] = Field(default_factory=list)
    reviews: List[AgentReview] = Field(default_factory=list)
    revision_requests: List[RevisionRequest] = Field(default_factory=list)


class CollaborationSummary(BaseModel):
    """Final outcome of a bounded multi-agent collaboration session."""

    model_config = ConfigDict(extra="forbid")

    task_id: uuid.UUID
    correlation_id: uuid.UUID
    status: Literal["consensus", "incomplete", "failed"]
    rounds_completed: int = Field(..., ge=0)
    total_findings: int = Field(..., ge=0)
    total_reviews: int = Field(..., ge=0)
    total_revisions: int = Field(..., ge=0)
    assessments: List[EvidenceAssessment] = Field(default_factory=list)
    incomplete_reason: Optional[str] = None
    rounds: List[CollaborationRound] = Field(default_factory=list)
