"""Service-level conversion and persistence preparation using existing DB models."""

from typing import List, Optional, Sequence

from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.workflow import Workflow
from app.orchestration.planner import WorkflowPlanner
from app.orchestration.schemas import (
    ExecutionPlan,
    WorkflowAgent,
    WorkflowDefinition,
    WorkflowLimits,
    WorkflowStep,
)
from app.repositories.execution_repository import ExecutionRepository


def workflow_definition_from_model(
    workflow_model: Workflow,
    agents: Sequence[Agent],
) -> WorkflowDefinition:
    """Convert SQLAlchemy Workflow + Agent models into a validated WorkflowDefinition."""
    config = dict(workflow_model.configuration or {})
    raw_steps = config.get("steps", [])
    raw_limits = config.get("limits", {})

    wf_agents = [
        WorkflowAgent(
            agent_id=agent.id,
            name=agent.name,
            role=agent.role,
            capabilities=list((agent.configuration or {}).get("capabilities", [])),
            enabled=agent.is_active,
        )
        for agent in agents
    ]
    steps = [WorkflowStep.model_validate(s) for s in raw_steps]
    limits = WorkflowLimits.model_validate(raw_limits) if raw_limits else WorkflowLimits()

    return WorkflowDefinition(
        workflow_id=workflow_model.id,
        name=workflow_model.name,
        description=workflow_model.description,
        agents=wf_agents,
        steps=steps,
        limits=limits,
    )


async def prepare_execution_records(
    plan: ExecutionPlan,
    execution_repo: Optional[ExecutionRepository] = None,
) -> List[AgentExecution]:
    """Build or stage pending AgentExecution records from an ExecutionPlan."""
    records: List[AgentExecution] = []
    for stage in plan.stages:
        for planned in stage:
            fields = dict(
                id=planned.planned_task_id,
                task_id=planned.task_id,
                agent_id=planned.agent_id,
                workflow_id=planned.workflow_id,
                status="pending",
                input_data={
                    "step_id": planned.step_id,
                    "stage_index": planned.stage_index,
                    "correlation_id": str(planned.correlation_id),
                    "depends_on": planned.depends_on_step_ids,
                    "max_concurrency": plan.max_concurrency,
                    "input_contract": planned.input_contract,
                },
            )
            if execution_repo is not None:
                records.append(await execution_repo.create(**fields))
            else:
                records.append(AgentExecution(**fields))
    return records


__all__ = [
    "WorkflowPlanner",
    "workflow_definition_from_model",
    "prepare_execution_records",
]
