"""Schemas and safe exceptions for the NEUROGRID agent tool framework."""

import uuid
from typing import Any, Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class DuplicateToolError(ValueError):
    """Raised when registering a tool name that already exists."""


class UnknownToolError(KeyError):
    """Raised when requesting an unregistered tool."""


class ToolDisabledError(RuntimeError):
    """Raised when attempting to access or run a disabled tool."""


class ToolAuthorizationError(PermissionError):
    """Raised when an agent lacks required capabilities for a tool."""


class ToolExecutionContext(BaseModel):
    """Execution metadata and capability claims for a tool invocation."""

    model_config = ConfigDict(extra="forbid")

    execution_id: uuid.UUID
    correlation_id: Optional[uuid.UUID] = None
    agent_id: uuid.UUID
    agent_capabilities: List[str] = Field(default_factory=list)


class ToolExecutionError(BaseModel):
    """Structured error classification for failed tool executions."""

    model_config = ConfigDict(extra="forbid")

    error_type: str = Field(..., min_length=1)
    message: str = Field(..., min_length=1)
    retryable: bool = False


class ToolResult(BaseModel):
    """Validated result returned by ToolExecutor.execute()."""

    model_config = ConfigDict(extra="forbid")

    tool_name: str
    execution_id: uuid.UUID
    correlation_id: Optional[uuid.UUID] = None
    status: Literal["completed", "failed"]
    output: Optional[Dict[str, Any]] = None
    duration_ms: float = Field(..., ge=0.0)
    error: Optional[ToolExecutionError] = None
