"""Structured context, output, error, and result schemas for agent execution."""

import uuid
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class AgentExecutionContext(BaseModel):
    """Input context passed to AgentEngine.execute()."""

    model_config = ConfigDict(extra="forbid")

    task_id: uuid.UUID
    execution_id: uuid.UUID
    correlation_id: Optional[uuid.UUID] = None
    task_title: str = Field(..., min_length=1, max_length=200)
    task_description: Optional[str] = None
    input_data: Dict[str, Any] = Field(default_factory=dict)
    timeout_seconds: float = Field(default=30.0, gt=0.0)


class AgentOutput(BaseModel):
    """Structured agent output; confidence and evidence are never fabricated."""

    model_config = ConfigDict(extra="forbid")

    summary: str = Field(..., min_length=1)
    findings: List[Dict[str, Any]] = Field(default_factory=list)
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    evidence_refs: List[str] = Field(default_factory=list)
    raw_text: Optional[str] = None


class AgentExecutionError(BaseModel):
    """Safe error classification when an agent execution fails."""

    model_config = ConfigDict(extra="forbid")

    error_type: str = Field(..., min_length=1)
    message: str = Field(..., min_length=1)
    retryable: bool = False


class AgentResult(BaseModel):
    """Complete execution result produced by AgentEngine."""

    model_config = ConfigDict(extra="forbid")

    agent_id: uuid.UUID
    execution_id: uuid.UUID
    status: Literal["completed", "failed"]
    output: Optional[AgentOutput] = None
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    evidence_refs: List[str] = Field(default_factory=list)
    token_usage: Dict[str, int] = Field(default_factory=dict)
    duration_ms: float = Field(..., ge=0.0)
    error: Optional[AgentExecutionError] = None
