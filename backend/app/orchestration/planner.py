"""Deterministic workflow execution planner."""

import uuid
from typing import List, Optional

from app.orchestration.schemas import (
    ExecutionPlan,
    PlannedAgentTask,
    WorkflowDefinition,
)
from app.orchestration.validator import WorkflowValidator


def _deterministic_uuid(seed: str) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"neurogrid:{seed}")


class WorkflowPlanner:
    """Converts a validated WorkflowDefinition into a concurrency-bounded ExecutionPlan."""

    def __init__(self, validator: Optional[WorkflowValidator] = None) -> None:
        self._validator = validator or WorkflowValidator()

    def build_execution_plan(
        self,
        workflow: WorkflowDefinition,
        *,
        task_id: uuid.UUID,
        correlation_id: Optional[uuid.UUID] = None,
    ) -> ExecutionPlan:
        """Validate workflow and build a deterministic ExecutionPlan."""
        dag = self._validator.validate(workflow)
        resolved_correlation_id = correlation_id or _deterministic_uuid(
            f"corr:{task_id}:{workflow.workflow_id}"
        )
        plan_id = _deterministic_uuid(f"plan:{task_id}:{workflow.workflow_id}")
        max_conc = workflow.limits.max_concurrency

        stages: List[List[PlannedAgentTask]] = []
        stage_index = 0

        for wave in dag.waves:
            # Chunk each independent wave to enforce limits.max_concurrency
            for start in range(0, len(wave), max_conc):
                chunk = wave[start : start + max_conc]
                stage_tasks: List[PlannedAgentTask] = []
                for step_id in chunk:
                    step = dag.steps_by_id[step_id]
                    planned_id = _deterministic_uuid(
                        f"step:{task_id}:{workflow.workflow_id}:{step.step_id}"
                    )
                    stage_tasks.append(
                        PlannedAgentTask(
                            planned_task_id=planned_id,
                            task_id=task_id,
                            correlation_id=resolved_correlation_id,
                            workflow_id=workflow.workflow_id,
                            step_id=step.step_id,
                            step_name=step.name,
                            agent_id=step.agent_id,
                            stage_index=stage_index,
                            depends_on_step_ids=[
                                d.depends_on_step_id for d in step.dependencies
                            ],
                            input_contract=dict(step.input_contract),
                            output_contract=dict(step.output_contract),
                            timeout_seconds=step.timeout_seconds,
                        )
                    )
                stages.append(stage_tasks)
                stage_index += 1

        return ExecutionPlan(
            plan_id=plan_id,
            task_id=task_id,
            correlation_id=resolved_correlation_id,
            workflow_id=workflow.workflow_id,
            ordered_step_ids=dag.ordered_step_ids,
            stages=stages,
            total_steps=len(dag.ordered_step_ids),
            max_concurrency=max_conc,
        )
