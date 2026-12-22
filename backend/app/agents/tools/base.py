"""Abstract base class for validated NEUROGRID agent tools."""

from abc import ABC, abstractmethod
from typing import Generic, Tuple, Type, TypeVar

from pydantic import BaseModel

InputT = TypeVar("InputT", bound=BaseModel)
OutputT = TypeVar("OutputT", bound=BaseModel)


class BaseTool(ABC, Generic[InputT, OutputT]):
    """Base interface for capability-gated, schema-validated tools."""

    name: str
    description: str
    input_schema: Type[InputT]
    output_schema: Type[OutputT]
    required_capabilities: Tuple[str, ...] = ()
    timeout_seconds: float = 5.0
    enabled: bool = True

    @abstractmethod
    async def run(self, validated_input: InputT) -> OutputT:
        """Execute the tool with a validated Pydantic input model."""
