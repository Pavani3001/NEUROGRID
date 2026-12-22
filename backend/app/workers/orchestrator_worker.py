"""Orchestrator worker dispatching tasks to specialized agent executions."""

import logging
import uuid
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy.ext.asyncio import AsyncSession

from app.events import (
    AGENT_EXECUTIONS_TOPIC,
    TASK_EVENTS_TOPIC,
    AgentTaskAssignedPayload,
    EventEnvelope,
    TaskDispatchedPayload,
)
from app.repositories.agent_repository import AgentRepository
from app.repositories.execution_repository import ExecutionRepository
from app.repositories.outbox_repository import OutboxRepository
from app.repositories.task_repository import TaskRepository
from app.workers.base import BaseKafkaWorker
from app.workers.retry import NonRetryableError

if TYPE_CHECKING:
    from app.orchestration.coordinator import WorkflowCoordinator

logger = logging.getLogger("neurogrid.worker.orchestrator")


class OrchestratorWorker(BaseKafkaWorker):
    """Consumes task.events and agent.executions to coordinate workflow progress."""

    def __init__(
        self,
        *,
        coordinator: Optional["WorkflowCoordinator"] = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self._coordinator = coordinator

    async def handle_event(
        self, event: EventEnvelope[Any], session: AsyncSession
    ) -> None:
        if event.event_type == "agent.execution.completed" and self._coordinator is not None:
            if event.execution_id is None:
                raise NonRetryableError("agent.execution.completed missing execution_id")
            await self._coordinator.on_execution_completed(
                task_id=event.task_id,
                execution_id=event.execution_id,
                correlation_id=event.correlation_id,
                output_data=dict(getattr(event.payload, "output_data", {}) or {}),
                session=session,
            )
            return

        if event.event_type == "agent.execution.failed" and self._coordinator is not None:
            if event.execution_id is None:
                raise NonRetryableError("agent.execution.failed missing execution_id")
            await self._coordinator.on_execution_failed(
                task_id=event.task_id,
                execution_id=event.execution_id,
                correlation_id=event.correlation_id,
                error_message=getattr(event.payload, "error_message", "Execution failed"),
                session=session,
            )
            return

        if event.event_type != "task.created":
            return

        task_repo = TaskRepository(session)
        agent_repo = AgentRepository(session)
        exec_repo = ExecutionRepository(session)
        outbox_repo = OutboxRepository(session)

        task = await task_repo.get_by_id(event.task_id)
        if task is None:
            raise NonRetryableError(f"Task {event.task_id} does not exist")

        agents = await agent_repo.list_active(limit=10)
        if not agents:
            await task_repo.update(task, status="queued")
            return

        await task_repo.update(task, status="queued")
        execution_ids: list[uuid.UUID] = []

        for agent in agents:
            execution = await exec_repo.create(
                task_id=task.id,
                agent_id=agent.id,
                workflow_id=getattr(event.payload, "workflow_id", None),
                status="pending",
                input_data={"task_title": task.title},
            )
            execution_ids.append(execution.id)

            assigned_env = EventEnvelope[AgentTaskAssignedPayload](
                event_type="agent.task.assigned",
                task_id=task.id,
                execution_id=execution.id,
                correlation_id=event.correlation_id,
                source="neurogrid-orchestrator",
                payload=AgentTaskAssignedPayload(
                    agent_id=agent.id,
                    agent_name=agent.name,
                    agent_role=agent.role,
                    model_provider=agent.model_provider,
                    model_name=agent.model_name,
                    input_data={"task_title": task.title},
                ),
            )
            await outbox_repo.enqueue(
                aggregate_type="agent_execution",
                aggregate_id=execution.id,
                event_type=assigned_env.event_type,
                schema_version=assigned_env.schema_version,
                topic=self.settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
                partition_key=str(task.id),
                payload=assigned_env.model_dump(mode="json"),
            )

        dispatched_env = EventEnvelope[TaskDispatchedPayload](
            event_type="task.dispatched",
            task_id=task.id,
            correlation_id=event.correlation_id,
            source="neurogrid-orchestrator",
            payload=TaskDispatchedPayload(
                workflow_id=getattr(event.payload, "workflow_id", None),
                execution_ids=execution_ids,
            ),
        )
        await outbox_repo.enqueue(
            aggregate_type="task",
            aggregate_id=task.id,
            event_type=dispatched_env.event_type,
            schema_version=dispatched_env.schema_version,
            topic=self.settings.kafka_topic(TASK_EVENTS_TOPIC),
            partition_key=str(task.id),
            payload=dispatched_env.model_dump(mode="json"),
        )
        logger.info("Dispatched task %s to %d agent(s)", task.id, len(execution_ids))
