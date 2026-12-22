"""Asynchronous tool executor with validation, capability checks, and timeouts."""

import asyncio
import logging
import time
from typing import Any, Dict

from pydantic import ValidationError

from app.agents.tools.registry import ToolRegistry
from app.agents.tools.schemas import (
    ToolDisabledError,
    ToolExecutionContext,
    ToolExecutionError,
    ToolResult,
    UnknownToolError,
)

logger = logging.getLogger("neurogrid.tool_executor")


class ToolExecutor:
    """Executes registered tools with strict input/output validation and timeouts."""

    def __init__(self, registry: ToolRegistry) -> None:
        self._registry = registry

    @property
    def registry(self) -> ToolRegistry:
        return self._registry

    async def execute(
        self,
        tool_name: str,
        raw_input: Dict[str, Any],
        context: ToolExecutionContext,
    ) -> ToolResult:
        """Validate, authorize, and execute a tool within its configured timeout."""
        started = time.perf_counter()

        try:
            tool = self._registry.get(tool_name)
        except (UnknownToolError, ToolDisabledError) as exc:
            return ToolResult(
                tool_name=tool_name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type=type(exc).__name__,
                    message=str(exc),
                    retryable=False,
                ),
            )

        if not self._registry.is_authorized(tool, context.agent_capabilities):
            return ToolResult(
                tool_name=tool.name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type="ToolAuthorizationError",
                    message=f"Agent lacks required capabilities for tool '{tool.name}'.",
                    retryable=False,
                ),
            )

        try:
            validated_input = tool.input_schema.model_validate(raw_input)
        except ValidationError as exc:
            return ToolResult(
                tool_name=tool.name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type="InputValidationError",
                    message=f"Tool input validation failed ({exc.error_count()} error(s)).",
                    retryable=False,
                ),
            )

        try:
            raw_output = await asyncio.wait_for(
                tool.run(validated_input),
                timeout=tool.timeout_seconds,
            )
            validated_output = tool.output_schema.model_validate(raw_output)
        except asyncio.TimeoutError:
            logger.warning(
                "Tool '%s' timed out (execution_id=%s)",
                tool.name,
                context.execution_id,
            )
            return ToolResult(
                tool_name=tool.name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type="ToolTimeout",
                    message=f"Tool '{tool.name}' exceeded timeout.",
                    retryable=True,
                ),
            )
        except ValidationError as exc:
            return ToolResult(
                tool_name=tool.name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type="OutputValidationError",
                    message=f"Tool output validation failed ({exc.error_count()} error(s)).",
                    retryable=False,
                ),
            )
        except Exception as exc:
            logger.warning(
                "Tool '%s' execution failed (%s, execution_id=%s)",
                tool.name,
                type(exc).__name__,
                context.execution_id,
            )
            return ToolResult(
                tool_name=tool.name,
                execution_id=context.execution_id,
                correlation_id=context.correlation_id,
                status="failed",
                duration_ms=round((time.perf_counter() - started) * 1000, 2),
                error=ToolExecutionError(
                    error_type=type(exc).__name__,
                    message=str(exc) or "Tool execution failed.",
                    retryable=False,
                ),
            )

        return ToolResult(
            tool_name=tool.name,
            execution_id=context.execution_id,
            correlation_id=context.correlation_id,
            status="completed",
            output=validated_output.model_dump(),
            duration_ms=round((time.perf_counter() - started) * 1000, 2),
        )
