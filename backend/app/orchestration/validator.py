"""DAG, capability, and complexity validator for NEUROGRID workflows."""

import uuid
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Dict, List, Optional

from app.agents.capabilities import (
    CapabilityRegistry,
    create_default_capability_registry,
)
from app.orchestration.schemas import (
    WorkflowAgent,
    WorkflowDefinition,
    WorkflowStep,
    WorkflowValidationError,
)


@dataclass(frozen=True)
class ValidatedWorkflowDAG:
    """Result of validating a WorkflowDefinition."""

    ordered_step_ids: List[str]
    waves: List[List[str]]
    steps_by_id: Dict[str, WorkflowStep]


class WorkflowValidator:
    """Validates workflow structure, agent references, capabilities, and DAG acyclicity."""

    def __init__(
        self, capability_registry: Optional[CapabilityRegistry] = None
    ) -> None:
        self._capability_registry = (
            capability_registry or create_default_capability_registry()
        )

    def validate(self, workflow: WorkflowDefinition) -> ValidatedWorkflowDAG:
        """Validate a WorkflowDefinition and return its topological waves."""
        if not workflow.steps:
            raise WorkflowValidationError("Workflow must contain at least one step.")
        if len(workflow.steps) > workflow.limits.max_steps:
            raise WorkflowValidationError(
                f"Workflow has {len(workflow.steps)} steps, exceeding max_steps={workflow.limits.max_steps}."
            )

        agents_by_id: Dict[uuid.UUID, WorkflowAgent] = {}
        for agent in workflow.agents:
            if agent.agent_id in agents_by_id:
                raise WorkflowValidationError(
                    f"Duplicate agent_id '{agent.agent_id}' in workflow."
                )
            agents_by_id[agent.agent_id] = agent

        steps_by_id: Dict[str, WorkflowStep] = {}
        for step in workflow.steps:
            if step.step_id in steps_by_id:
                raise WorkflowValidationError(
                    f"Duplicate step_id '{step.step_id}' in workflow."
                )
            steps_by_id[step.step_id] = step

            agent = agents_by_id.get(step.agent_id)
            if agent is None:
                raise WorkflowValidationError(
                    f"Step '{step.step_id}' references unknown agent_id '{step.agent_id}'."
                )
            if not agent.enabled:
                raise WorkflowValidationError(
                    f"Step '{step.step_id}' references disabled agent '{agent.agent_id}'."
                )

            try:
                required_caps = self._capability_registry.validate_many(
                    step.required_capabilities
                )
            except ValueError as exc:
                raise WorkflowValidationError(
                    f"Step '{step.step_id}' has invalid capability: {exc}"
                ) from exc

            agent_caps = {c.strip().lower() for c in agent.capabilities}
            missing_caps = [c for c in required_caps if c not in agent_caps]
            if missing_caps:
                raise WorkflowValidationError(
                    f"Agent '{agent.agent_id}' lacks required capabilities {missing_caps} for step '{step.step_id}'."
                )

        # Build adjacency & in-degree for topological sort
        dependents: Dict[str, List[str]] = defaultdict(list)
        in_degree: Dict[str, int] = {sid: 0 for sid in steps_by_id}

        for step in workflow.steps:
            seen_deps = set()
            for dep in step.dependencies:
                upstream_id = dep.depends_on_step_id.strip()
                if upstream_id == step.step_id:
                    raise WorkflowValidationError(
                        f"Step '{step.step_id}' cannot depend on itself."
                    )
                if upstream_id not in steps_by_id:
                    raise WorkflowValidationError(
                        f"Step '{step.step_id}' depends on missing step '{upstream_id}'."
                    )
                if upstream_id not in seen_deps:
                    seen_deps.add(upstream_id)
                    dependents[upstream_id].append(step.step_id)
                    in_degree[step.step_id] += 1

        # Kahn's algorithm grouped by topological wave (independent concurrent steps)
        queue = deque(sorted(sid for sid, deg in in_degree.items() if deg == 0))
        if not queue:
            raise WorkflowValidationError(
                "Workflow contains a circular dependency (no root steps found)."
            )

        ordered_step_ids: List[str] = []
        waves: List[List[str]] = []

        while queue:
            wave = list(queue)
            queue.clear()
            waves.append(wave)
            next_ready: List[str] = []
            for sid in wave:
                ordered_step_ids.append(sid)
                for downstream in dependents[sid]:
                    in_degree[downstream] -= 1
                    if in_degree[downstream] == 0:
                        next_ready.append(downstream)
            queue.extend(sorted(next_ready))

        if len(ordered_step_ids) != len(steps_by_id):
            blocked = sorted(set(steps_by_id.keys()) - set(ordered_step_ids))
            raise WorkflowValidationError(
                f"Workflow contains circular or unreachable steps: {blocked}"
            )

        return ValidatedWorkflowDAG(
            ordered_step_ids=ordered_step_ids,
            waves=waves,
            steps_by_id=steps_by_id,
        )
