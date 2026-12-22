"""Strawberry GraphQL input types for NEUROGRID."""

from typing import List, Optional

import strawberry
from strawberry.scalars import JSON

from app.graphql.scalars import DEFAULT_PAGE_SIZE


@strawberry.input
class PaginationInput:
    """Bounded pagination parameters."""

    offset: int = 0
    limit: int = DEFAULT_PAGE_SIZE


@strawberry.input
class CreateAgentInput:
    """Input for creating an AI agent."""

    name: str
    role: str
    system_prompt: str
    model_provider: str
    model_name: str
    description: Optional[str] = None
    configuration: Optional[JSON] = None
    is_active: bool = True


@strawberry.input
class UpdateAgentInput:
    """Input for updating an existing AI agent."""

    name: Optional[str] = None
    role: Optional[str] = None
    system_prompt: Optional[str] = None
    model_provider: Optional[str] = None
    model_name: Optional[str] = None
    description: Optional[str] = None
    configuration: Optional[JSON] = None
    is_active: Optional[bool] = None


@strawberry.input
class WorkflowAgentInput:
    """Agent participant declared in a workflow definition."""

    agent_id: str
    name: str
    role: str
    capabilities: List[str] = strawberry.field(default_factory=list)
    enabled: bool = True


@strawberry.input
class WorkflowDependencyInput:
    """Dependency edge from one workflow step to an upstream step."""

    depends_on_step_id: str
    output_mapping: Optional[JSON] = None


@strawberry.input
class WorkflowStepInput:
    """Single workflow DAG step."""

    step_id: str
    name: str
    agent_id: str
    required_capabilities: List[str] = strawberry.field(default_factory=list)
    dependencies: List[WorkflowDependencyInput] = strawberry.field(default_factory=list)
    input_contract: Optional[JSON] = None
    output_contract: Optional[JSON] = None
    timeout_seconds: float = 60.0


@strawberry.input
class WorkflowLimitsInput:
    """Bounded complexity and concurrency limits."""

    max_steps: int = 25
    max_concurrency: int = 5


@strawberry.input
class WorkflowDefinitionInput:
    """Validated workflow DAG structure."""

    workflow_id: Optional[str] = None
    name: str
    description: Optional[str] = None
    agents: List[WorkflowAgentInput]
    steps: List[WorkflowStepInput]
    limits: Optional[WorkflowLimitsInput] = None


@strawberry.input
class CreateWorkflowInput:
    """Input for creating a persisted workflow."""

    name: str
    description: Optional[str] = None
    status: str = "draft"
    definition: WorkflowDefinitionInput


@strawberry.input
class UpdateWorkflowInput:
    """Input for updating an existing persisted workflow."""

    name: Optional[str] = None
    description: Optional[str] = None
    status: Optional[str] = None
    definition: Optional[WorkflowDefinitionInput] = None


@strawberry.input
class StartWorkflowInput:
    """Input for planning and starting a workflow execution."""

    workflow_id: str
    task_title: str
    task_description: Optional[str] = None
    priority: int = 5
    correlation_id: Optional[str] = None


@strawberry.input
class EvidenceReferenceInput:
    """Evidence reference attached to an agent finding."""

    source_type: str
    provenance: str
    source_ref: Optional[str] = None
    excerpt: Optional[str] = None
    verification_status: str = "unverified"


@strawberry.input
class ClaimInput:
    """Structured claim made within an agent finding."""

    statement: str
    subject_key: Optional[str] = None
    polarity: str = "neutral"
    evidence_ids: List[str] = strawberry.field(default_factory=list)
    confidence: Optional[float] = None


@strawberry.input
class SubmitFindingInput:
    """Input for recording an agent finding on an execution."""

    finding_id: Optional[str] = None
    task_id: str
    execution_id: str
    agent_id: str
    correlation_id: Optional[str] = None
    conclusion: str
    claims: List[ClaimInput] = strawberry.field(default_factory=list)
    evidence_refs: List[EvidenceReferenceInput] = strawberry.field(default_factory=list)
    confidence: Optional[float] = None
    limitations: List[str] = strawberry.field(default_factory=list)
    assumptions: List[str] = strawberry.field(default_factory=list)
    uncertainty: Optional[str] = None
    revision_number: int = 0


@strawberry.input
class ReviewFindingInput:
    """Input for peer-reviewing an agent finding."""

    task_id: str
    execution_id: str
    finding_id: str
    reviewer_agent_id: str
    allow_self_review: bool = False
    comments: Optional[str] = None


@strawberry.input
class RequestRevisionInput:
    """Input for requesting a bounded revision of an agent finding."""

    task_id: str
    execution_id: str
    finding_id: str
    reviewer_agent_id: str
    attempt_number: int = 1
    allow_self_review: bool = False
    comments: Optional[str] = None
