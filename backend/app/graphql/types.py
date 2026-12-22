"""Strawberry GraphQL output types and explicit secret-safe mappers."""

from datetime import datetime
from typing import Any, Dict, List, Optional

import strawberry
from strawberry.scalars import JSON

from app.graphql.errors import GraphQLErrorDetail
from app.graphql.scalars import redact_sensitive_data
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.task import Task
from app.models.workflow import Workflow
from app.orchestration.collaboration_schemas import (
    AgentFinding,
    AgentReview,
    Claim,
    CollaborationRound,
    CollaborationSummary,
    EvidenceAssessment,
    EvidenceReference,
    RevisionRequest,
)
from app.orchestration.schemas import (
    ExecutionPlan,
    PlannedAgentTask,
    WorkflowDependency,
    WorkflowLimits,
    WorkflowStep,
)


@strawberry.type(name="Agent")
class AgentType:
    """Public GraphQL representation of an AI agent (secrets redacted)."""

    id: str
    name: str
    description: Optional[str]
    role: str
    system_prompt: str
    model_provider: str
    model_name: str
    configuration: JSON
    is_active: bool
    created_at: datetime
    updated_at: datetime


@strawberry.type(name="WorkflowDependency")
class WorkflowDependencyType:
    """Directed dependency between workflow steps."""

    depends_on_step_id: str
    output_mapping: JSON


@strawberry.type(name="WorkflowStep")
class WorkflowStepType:
    """Single step inside a workflow definition."""

    step_id: str
    name: str
    agent_id: str
    required_capabilities: List[str]
    dependencies: List[WorkflowDependencyType]
    input_contract: JSON
    output_contract: JSON
    timeout_seconds: float


@strawberry.type(name="WorkflowLimits")
class WorkflowLimitsType:
    """Bounded complexity and concurrency limits."""

    max_steps: int
    max_concurrency: int


@strawberry.type(name="Workflow")
class WorkflowType:
    """Public GraphQL representation of a workflow definition."""

    id: str
    name: str
    description: Optional[str]
    status: str
    steps: List[WorkflowStepType]
    limits: WorkflowLimitsType
    configuration: JSON
    created_at: datetime
    updated_at: datetime


@strawberry.type(name="PlannedAgentTask")
class PlannedAgentTaskType:
    """Deterministic planned step within an execution plan."""

    planned_task_id: str
    task_id: str
    correlation_id: str
    workflow_id: str
    step_id: str
    step_name: str
    agent_id: str
    stage_index: int
    depends_on_step_ids: List[str]
    timeout_seconds: float


@strawberry.type(name="WorkflowExecutionPlan")
class WorkflowExecutionPlanType:
    """Topologically ordered, concurrency-bounded execution plan."""

    plan_id: str
    task_id: str
    correlation_id: str
    workflow_id: str
    ordered_step_ids: List[str]
    stages: List[List[PlannedAgentTaskType]]
    total_steps: int
    max_concurrency: int


@strawberry.type(name="WorkflowValidationResult")
class WorkflowValidationResultType:
    """Result of validating a workflow DAG definition."""

    valid: bool
    ordered_step_ids: List[str]
    waves: List[List[str]]
    errors: List[GraphQLErrorDetail]


@strawberry.type(name="Task")
class TaskType:
    """Public GraphQL representation of a NEUROGRID task."""

    id: str
    title: str
    description: Optional[str]
    status: str
    priority: int
    created_at: datetime
    updated_at: datetime
    completed_at: Optional[datetime]


@strawberry.type(name="AgentExecution")
class AgentExecutionType:
    """Public GraphQL representation of an agent execution record."""

    id: str
    task_id: str
    agent_id: str
    workflow_id: Optional[str]
    status: str
    input_data: JSON
    output_data: Optional[JSON]
    error_message: Optional[str]
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    created_at: datetime


@strawberry.type(name="EvidenceReference")
class EvidenceReferenceType:
    """Reference to supporting evidence for an agent finding."""

    evidence_id: str
    source_type: str
    source_ref: Optional[str]
    excerpt: Optional[str]
    verification_status: str
    provenance: str


@strawberry.type(name="Claim")
class ClaimType:
    """Individual claim inside an AgentFinding."""

    claim_id: str
    statement: str
    subject_key: Optional[str]
    polarity: str
    evidence_ids: List[str]
    confidence: Optional[float]


@strawberry.type(name="AgentFinding")
class AgentFindingType:
    """Structured finding produced during an agent execution."""

    finding_id: str
    task_id: str
    execution_id: str
    agent_id: str
    correlation_id: str
    conclusion: str
    claims: List[ClaimType]
    evidence_refs: List[EvidenceReferenceType]
    confidence: Optional[float]
    limitations: List[str]
    assumptions: List[str]
    uncertainty: Optional[str]
    revision_number: int
    created_at: datetime


@strawberry.type(name="EvidenceAssessment")
class EvidenceAssessmentType:
    """Evaluation of claims, provenance, and contradictions."""

    finding_id: str
    status: str
    unsupported_claim_ids: List[str]
    missing_evidence_claim_ids: List[str]
    contradicting_finding_ids: List[str]
    unverified_evidence_ids: List[str]
    verified_evidence_ids: List[str]
    notes: List[str]


@strawberry.type(name="AgentReview")
class AgentReviewType:
    """Peer review of an AgentFinding."""

    review_id: str
    finding_id: str
    reviewer_agent_id: str
    approved: bool
    assessment: EvidenceAssessmentType
    comments: Optional[str]
    created_at: datetime


@strawberry.type(name="RevisionRequest")
class RevisionRequestType:
    """Bounded request to revise an AgentFinding."""

    revision_id: str
    finding_id: str
    task_id: str
    target_agent_id: str
    requested_by_agent_id: str
    correlation_id: str
    attempt_number: int
    reasons: List[str]
    created_at: datetime


@strawberry.type(name="CollaborationRound")
class CollaborationRoundType:
    """Single peer-review and revision round."""

    round_number: int
    finding_ids: List[str]
    reviews: List[AgentReviewType]
    revision_requests: List[RevisionRequestType]


@strawberry.type(name="CollaborationSummary")
class CollaborationSummaryType:
    """Outcome summary for a multi-agent collaboration task."""

    task_id: str
    correlation_id: str
    status: str
    rounds_completed: int
    total_findings: int
    total_reviews: int
    total_revisions: int
    assessments: List[EvidenceAssessmentType]
    incomplete_reason: Optional[str]
    rounds: List[CollaborationRoundType]


@strawberry.type
class PaginationInfo:
    """Pagination metadata for collection queries."""

    offset: int
    limit: int
    total_count: int
    has_next_page: bool


@strawberry.type
class PaginatedAgents:
    """Paginated list of agents."""

    items: List[AgentType]
    page_info: PaginationInfo


@strawberry.type
class PaginatedWorkflows:
    """Paginated list of workflows."""

    items: List[WorkflowType]
    page_info: PaginationInfo


@strawberry.type
class PaginatedTasks:
    """Paginated list of tasks."""

    items: List[TaskType]
    page_info: PaginationInfo


@strawberry.type
class PaginatedExecutions:
    """Paginated list of agent executions."""

    items: List[AgentExecutionType]
    page_info: PaginationInfo


@strawberry.type
class HealthIntegrationStatus:
    """Safe status of an external integration without credentials."""

    name: str
    status: str
    detail: Optional[str] = None
    latency_ms: Optional[float] = None


@strawberry.type(name="HealthStatus")
class HealthStatusType:
    """System-wide health status reported via GraphQL."""

    status: str
    service: str
    version: str
    environment: str
    timestamp: str
    integrations: List[HealthIntegrationStatus]


@strawberry.type
class OperationResult:
    """Generic structured result for GraphQL mutations."""

    success: bool
    message: str
    correlation_id: Optional[str] = None
    error: Optional[GraphQLErrorDetail] = None
    agent: Optional[AgentType] = None
    workflow: Optional[WorkflowType] = None
    task: Optional[TaskType] = None
    execution_plan: Optional[WorkflowExecutionPlanType] = None
    finding: Optional[AgentFindingType] = None
    review: Optional[AgentReviewType] = None
    revision_request: Optional[RevisionRequestType] = None


@strawberry.type
class TaskUpdateEvent:
    """Real-time task progress event delivered over Redis Pub/Sub."""

    event_id: str
    event_type: str
    task_id: str
    correlation_id: str
    timestamp: datetime
    source: str
    payload: JSON


@strawberry.type
class ExecutionUpdateEvent:
    """Real-time execution event delivered over Redis Pub/Sub."""

    event_id: str
    event_type: str
    task_id: str
    execution_id: Optional[str]
    correlation_id: str
    timestamp: datetime
    source: str
    payload: JSON


@strawberry.type
class WorkflowUpdateEvent:
    """Real-time workflow event delivered over Redis Pub/Sub."""

    event_id: str
    event_type: str
    workflow_id: str
    task_id: str
    correlation_id: str
    timestamp: datetime
    source: str
    payload: JSON


@strawberry.type
class CollaborationUpdateEvent:
    """Real-time collaboration event delivered over Redis Pub/Sub."""

    event_id: str
    event_type: str
    task_id: str
    execution_id: Optional[str]
    correlation_id: str
    timestamp: datetime
    source: str
    payload: JSON


def agent_to_graphql(agent: Agent) -> AgentType:
    """Map an Agent SQLAlchemy model to AgentType with secret redaction."""
    return AgentType(
        id=str(agent.id),
        name=agent.name,
        description=agent.description,
        role=agent.role,
        system_prompt=agent.system_prompt,
        model_provider=agent.model_provider,
        model_name=agent.model_name,
        configuration=redact_sensitive_data(dict(agent.configuration or {})),
        is_active=bool(agent.is_active),
        created_at=agent.created_at,
        updated_at=agent.updated_at,
    )


def _step_to_graphql(step: WorkflowStep) -> WorkflowStepType:
    return WorkflowStepType(
        step_id=step.step_id,
        name=step.name,
        agent_id=str(step.agent_id),
        required_capabilities=list(step.required_capabilities),
        dependencies=[
            WorkflowDependencyType(
                depends_on_step_id=dep.depends_on_step_id,
                output_mapping=redact_sensitive_data(dict(dep.output_mapping)),
            )
            for dep in step.dependencies
        ],
        input_contract=redact_sensitive_data(dict(step.input_contract)),
        output_contract=redact_sensitive_data(dict(step.output_contract)),
        timeout_seconds=step.timeout_seconds,
    )


def workflow_to_graphql(workflow: Workflow) -> WorkflowType:
    """Map a Workflow SQLAlchemy model to WorkflowType with safe configuration."""
    config = dict(workflow.configuration or {})
    raw_steps = config.get("steps", []) if isinstance(config.get("steps"), list) else []
    parsed_steps: List[WorkflowStepType] = []
    for raw in raw_steps:
        try:
            parsed_steps.append(_step_to_graphql(WorkflowStep.model_validate(raw)))
        except Exception:
            continue

    raw_limits = config.get("limits", {})
    try:
        limits_model = (
            WorkflowLimits.model_validate(raw_limits)
            if isinstance(raw_limits, dict) and raw_limits
            else WorkflowLimits()
        )
    except Exception:
        limits_model = WorkflowLimits()

    return WorkflowType(
        id=str(workflow.id),
        name=workflow.name,
        description=workflow.description,
        status=workflow.status,
        steps=parsed_steps,
        limits=WorkflowLimitsType(
            max_steps=limits_model.max_steps,
            max_concurrency=limits_model.max_concurrency,
        ),
        configuration=redact_sensitive_data(config),
        created_at=workflow.created_at,
        updated_at=workflow.updated_at,
    )


def execution_plan_to_graphql(plan: ExecutionPlan) -> WorkflowExecutionPlanType:
    """Map an ExecutionPlan Pydantic model to WorkflowExecutionPlanType."""
    return WorkflowExecutionPlanType(
        plan_id=str(plan.plan_id),
        task_id=str(plan.task_id),
        correlation_id=str(plan.correlation_id),
        workflow_id=str(plan.workflow_id),
        ordered_step_ids=list(plan.ordered_step_ids),
        stages=[
            [
                PlannedAgentTaskType(
                    planned_task_id=str(t.planned_task_id),
                    task_id=str(t.task_id),
                    correlation_id=str(t.correlation_id),
                    workflow_id=str(t.workflow_id),
                    step_id=t.step_id,
                    step_name=t.step_name,
                    agent_id=str(t.agent_id),
                    stage_index=t.stage_index,
                    depends_on_step_ids=list(t.depends_on_step_ids),
                    timeout_seconds=t.timeout_seconds,
                )
                for t in stage
            ]
            for stage in plan.stages
        ],
        total_steps=plan.total_steps,
        max_concurrency=plan.max_concurrency,
    )


def task_to_graphql(task: Task) -> TaskType:
    """Map a Task SQLAlchemy model to TaskType."""
    return TaskType(
        id=str(task.id),
        title=task.title,
        description=task.description,
        status=task.status,
        priority=task.priority,
        created_at=task.created_at,
        updated_at=task.updated_at,
        completed_at=task.completed_at,
    )


def execution_to_graphql(execution: AgentExecution) -> AgentExecutionType:
    """Map an AgentExecution SQLAlchemy model to AgentExecutionType."""
    return AgentExecutionType(
        id=str(execution.id),
        task_id=str(execution.task_id),
        agent_id=str(execution.agent_id),
        workflow_id=str(execution.workflow_id) if execution.workflow_id else None,
        status=execution.status,
        input_data=redact_sensitive_data(dict(execution.input_data or {})),
        output_data=(
            redact_sensitive_data(dict(execution.output_data))
            if execution.output_data is not None
            else None
        ),
        error_message=execution.error_message,
        started_at=execution.started_at,
        completed_at=execution.completed_at,
        created_at=execution.created_at,
    )


def finding_to_graphql(finding: AgentFinding) -> AgentFindingType:
    """Map an AgentFinding Pydantic model to AgentFindingType."""
    return AgentFindingType(
        finding_id=str(finding.finding_id),
        task_id=str(finding.task_id),
        execution_id=str(finding.execution_id),
        agent_id=str(finding.agent_id),
        correlation_id=str(finding.correlation_id),
        conclusion=finding.conclusion,
        claims=[
            ClaimType(
                claim_id=str(c.claim_id),
                statement=c.statement,
                subject_key=c.subject_key,
                polarity=c.polarity,
                evidence_ids=[str(eid) for eid in c.evidence_ids],
                confidence=c.confidence,
            )
            for c in finding.claims
        ],
        evidence_refs=[
            EvidenceReferenceType(
                evidence_id=str(e.evidence_id),
                source_type=e.source_type,
                source_ref=e.source_ref,
                excerpt=e.excerpt,
                verification_status=e.verification_status,
                provenance=e.provenance,
            )
            for e in finding.evidence_refs
        ],
        confidence=finding.confidence,
        limitations=list(finding.limitations),
        assumptions=list(finding.assumptions),
        uncertainty=finding.uncertainty,
        revision_number=finding.revision_number,
        created_at=finding.created_at,
    )


def assessment_to_graphql(assessment: EvidenceAssessment) -> EvidenceAssessmentType:
    """Map an EvidenceAssessment Pydantic model to EvidenceAssessmentType."""
    return EvidenceAssessmentType(
        finding_id=str(assessment.finding_id),
        status=assessment.status,
        unsupported_claim_ids=[str(uid) for uid in assessment.unsupported_claim_ids],
        missing_evidence_claim_ids=[
            str(uid) for uid in assessment.missing_evidence_claim_ids
        ],
        contradicting_finding_ids=[
            str(uid) for uid in assessment.contradicting_finding_ids
        ],
        unverified_evidence_ids=[str(uid) for uid in assessment.unverified_evidence_ids],
        verified_evidence_ids=[str(uid) for uid in assessment.verified_evidence_ids],
        notes=list(assessment.notes),
    )


def review_to_graphql(review: AgentReview) -> AgentReviewType:
    """Map an AgentReview Pydantic model to AgentReviewType."""
    return AgentReviewType(
        review_id=str(review.review_id),
        finding_id=str(review.finding_id),
        reviewer_agent_id=str(review.reviewer_agent_id),
        approved=review.approved,
        assessment=assessment_to_graphql(review.assessment),
        comments=review.comments,
        created_at=review.created_at,
    )


def revision_to_graphql(revision: RevisionRequest) -> RevisionRequestType:
    """Map a RevisionRequest Pydantic model to RevisionRequestType."""
    return RevisionRequestType(
        revision_id=str(revision.revision_id),
        finding_id=str(revision.finding_id),
        task_id=str(revision.task_id),
        target_agent_id=str(revision.target_agent_id),
        requested_by_agent_id=str(revision.requested_by_agent_id),
        correlation_id=str(revision.correlation_id),
        attempt_number=revision.attempt_number,
        reasons=list(revision.reasons),
        created_at=revision.created_at,
    )


def collaboration_summary_to_graphql(
    summary: CollaborationSummary,
) -> CollaborationSummaryType:
    """Map a CollaborationSummary Pydantic model to CollaborationSummaryType."""
    return CollaborationSummaryType(
        task_id=str(summary.task_id),
        correlation_id=str(summary.correlation_id),
        status=summary.status,
        rounds_completed=summary.rounds_completed,
        total_findings=summary.total_findings,
        total_reviews=summary.total_reviews,
        total_revisions=summary.total_revisions,
        assessments=[assessment_to_graphql(a) for a in summary.assessments],
        incomplete_reason=summary.incomplete_reason,
        rounds=[
            CollaborationRoundType(
                round_number=r.round_number,
                finding_ids=[str(fid) for fid in r.finding_ids],
                reviews=[review_to_graphql(rev) for rev in r.reviews],
                revision_requests=[revision_to_graphql(req) for req in r.revision_requests],
            )
            for r in summary.rounds
        ],
    )
