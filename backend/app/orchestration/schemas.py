"""Pydantic schemas for multi-agent workflow definitions and execution plans."""

import uuid
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


class WorkflowValidationError(ValueError):
    """Raised when a workflow definition fails structural or capability validation."""


class WorkflowAgent(BaseModel):
    """Agent participant declared inside a WorkflowDefinition."""

    model_config = ConfigDict(extra="forbid")

    agent_id: uuid.UUID
    name: str = Field(..., min_length=1, max_length=120)
    role: str = Field(..., min_length=1, max_length=100)
    capabilities: List[str] = Field(default_factory=list)
    enabled: bool = True


class WorkflowDependency(BaseModel):
    """Directed dependency from one workflow step to an upstream step."""

    model_config = ConfigDict(extra="forbid")

    depends_on_step_id: str = Field(..., min_length=1, max_length=100)
    output_mapping: Dict[str, str] = Field(default_factory=dict)


class WorkflowStep(BaseModel):
    """Single step assigned to an agent within a workflow DAG."""

    model_config = ConfigDict(extra="forbid")

    step_id: str = Field(..., min_length=1, max_length=100)
    name: str = Field(..., min_length=1, max_length=160)
    agent_id: uuid.UUID
    required_capabilities: List[str] = Field(default_factory=list)
    dependencies: List[WorkflowDependency] = Field(default_factory=list)
    input_contract: Dict[str, Any] = Field(default_factory=dict)
    output_contract: Dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: float = Field(default=60.0, gt=0.0)

    @field_validator("step_id")
    @classmethod
    def validate_step_id(cls, value: str) -> str:
        clean = value.strip()
        if not clean or any(ch.isspace() for ch in clean):
            raise ValueError("step_id must be non-empty and contain no whitespace.")
        return clean


class WorkflowLimits(BaseModel):
    """Bounded complexity and concurrency limits for a workflow."""

    model_config = ConfigDict(extra="forbid")

    max_steps: int = Field(default=25, ge=1, le=200)
    max_concurrency: int = Field(default=5, ge=1, le=50)


class WorkflowDefinition(BaseModel):
    """Validated multi-agent workflow DAG definition."""

    model_config = ConfigDict(extra="forbid")

    workflow_id: uuid.UUID
    name: str = Field(..., min_length=1, max_length=160)
    description: Optional[str] = Field(default=None, max_length=2000)
    agents: List[WorkflowAgent] = Field(..., min_length=1)
    steps: List[WorkflowStep] = Field(..., min_length=1)
    limits: WorkflowLimits = Field(default_factory=WorkflowLimits)


class PlannedAgentTask(BaseModel):
    """Deterministic planned execution unit for a single workflow step."""

    model_config = ConfigDict(extra="forbid")

    planned_task_id: uuid.UUID
    task_id: uuid.UUID
    correlation_id: uuid.UUID
    workflow_id: uuid.UUID
    step_id: str
    step_name: str
    agent_id: uuid.UUID
    stage_index: int = Field(..., ge=0)
    depends_on_step_ids: List[str] = Field(default_factory=list)
    input_contract: Dict[str, Any] = Field(default_factory=dict)
    output_contract: Dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: float = Field(..., gt=0.0)


class ExecutionPlan(BaseModel):
    """Topologically ordered, concurrency-bounded multi-agent execution plan."""

    model_config = ConfigDict(extra="forbid")

    plan_id: uuid.UUID
    task_id: uuid.UUID
    correlation_id: uuid.UUID
    workflow_id: uuid.UUID
    ordered_step_ids: List[str]
    stages: List[List[PlannedAgentTask]]
    total_steps: int = Field(..., ge=1)
    max_concurrency: int = Field(..., ge=1)
