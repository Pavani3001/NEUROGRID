"""Tool registry with capability permission checks."""

from typing import Dict, Iterable, List

from app.agents.tools.base import BaseTool
from app.agents.tools.schemas import (
    DuplicateToolError,
    ToolDisabledError,
    UnknownToolError,
)


class ToolRegistry:
    """Registry managing agent tools and capability-based access."""

    def __init__(self) -> None:
        self._tools: Dict[str, BaseTool] = {}

    def register(self, tool: BaseTool) -> None:
        """Register a tool, rejecting duplicate names."""
        clean_name = tool.name.strip().lower()
        if not clean_name:
            raise ValueError("Tool name must be non-empty.")
        if clean_name in self._tools:
            raise DuplicateToolError(f"Tool '{clean_name}' is already registered.")
        self._tools[clean_name] = tool

    def get(self, name: str) -> BaseTool:
        """Retrieve an enabled tool by name, rejecting unknown or disabled tools."""
        clean_name = name.strip().lower()
        tool = self._tools.get(clean_name)
        if tool is None:
            raise UnknownToolError(f"Unknown tool: '{name}'")
        if not tool.enabled:
            raise ToolDisabledError(f"Tool '{clean_name}' is disabled.")
        return tool

    def list_tools(self, *, include_disabled: bool = False) -> List[BaseTool]:
        """List registered tools."""
        tools = list(self._tools.values())
        if include_disabled:
            return tools
        return [t for t in tools if t.enabled]

    def is_authorized(
        self, tool: BaseTool, agent_capabilities: Iterable[str]
    ) -> bool:
        """Return True when agent_capabilities satisfy all tool.required_capabilities."""
        granted = {cap.strip().lower() for cap in agent_capabilities}
        required = {cap.strip().lower() for cap in tool.required_capabilities}
        return required.issubset(granted)

    def list_authorized_tools(
        self, agent_capabilities: Iterable[str]
    ) -> List[BaseTool]:
        """Return enabled tools that the agent is authorized to invoke."""
        return [
            tool
            for tool in self.list_tools(include_disabled=False)
            if self.is_authorized(tool, agent_capabilities)
        ]
