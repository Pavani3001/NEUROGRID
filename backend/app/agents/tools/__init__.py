"""Capability-gated agent tool execution framework."""

from app.agents.tools.base import BaseTool
from app.agents.tools.builtin import (
    CalculatorTool,
    JsonExtractionTool,
    TextAnalysisTool,
    create_default_tool_registry,
    safe_calculate,
)
from app.agents.tools.executor import ToolExecutor
from app.agents.tools.registry import ToolRegistry
from app.agents.tools.schemas import (
    DuplicateToolError,
    ToolAuthorizationError,
    ToolDisabledError,
    ToolExecutionContext,
    ToolExecutionError,
    ToolResult,
    UnknownToolError,
)

__all__ = [
    "BaseTool",
    "ToolRegistry",
    "ToolExecutor",
    "ToolExecutionContext",
    "ToolExecutionError",
    "ToolResult",
    "DuplicateToolError",
    "UnknownToolError",
    "ToolDisabledError",
    "ToolAuthorizationError",
    "TextAnalysisTool",
    "JsonExtractionTool",
    "CalculatorTool",
    "create_default_tool_registry",
    "safe_calculate",
]
