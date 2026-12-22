"""Capability definitions and validation registry for NEUROGRID agents."""

from dataclasses import dataclass
from typing import Dict, Iterable, List


@dataclass(frozen=True)
class CapabilitySpec:
    """Metadata describing a supported agent capability."""

    name: str
    description: str


BUILTIN_CAPABILITIES: tuple[CapabilitySpec, ...] = (
    CapabilitySpec("research", "Gather and synthesize information from provided inputs."),
    CapabilitySpec("analysis", "Analyze patterns, root causes, and trade-offs."),
    CapabilitySpec("engineering", "Propose or evaluate software/system designs."),
    CapabilitySpec("cost_estimation", "Estimate resource usage and cost implications."),
    CapabilitySpec("risk_assessment", "Identify operational, security, or delivery risks."),
    CapabilitySpec("verification", "Check consistency, constraints, and correctness."),
    CapabilitySpec("summarization", "Produce concise structured summaries."),
)


class CapabilityRegistry:
    """Registry validating declared agent capabilities."""

    def __init__(self) -> None:
        self._capabilities: Dict[str, CapabilitySpec] = {}

    def register(self, spec: CapabilitySpec) -> None:
        clean = spec.name.strip().lower()
        if not clean:
            raise ValueError("Capability name must be non-empty.")
        self._capabilities[clean] = CapabilitySpec(
            name=clean, description=spec.description
        )

    def is_valid(self, name: str) -> bool:
        return name.strip().lower() in self._capabilities

    def validate_many(self, names: Iterable[str]) -> List[str]:
        normalized: List[str] = []
        seen = set()
        for raw in names:
            clean = raw.strip().lower()
            if clean not in self._capabilities:
                raise ValueError(f"Unsupported agent capability: '{raw}'")
            if clean not in seen:
                seen.add(clean)
                normalized.append(clean)
        return normalized

    def list_capabilities(self) -> List[str]:
        return sorted(self._capabilities.keys())


def create_default_capability_registry() -> CapabilityRegistry:
    """Return a CapabilityRegistry populated with built-in NEUROGRID capabilities."""
    registry = CapabilityRegistry()
    for spec in BUILTIN_CAPABILITIES:
        registry.register(spec)
    return registry
