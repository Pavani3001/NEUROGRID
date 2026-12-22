"""Agent worker foundation with role/identity routing and executor interface."""

import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Set

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.kafka import KafkaProducerManager
from app.events import (
    AGENT_EXECUTIONS_TOPIC,
    AgentExecutionCompletedPayload,
    AgentExecutionFailedPayload,
    AgentExecutionStartedPayload,
    EventEnvelope,
)
from app.models.execution import AgentExecution
from app.repositories.agent_repository import AgentRepository
from app.repositories.execution_repository import ExecutionRepository
from app.repositories.outbox_repository import OutboxRepository
from app.workers.base import BaseKafkaWorker
from app.workers.retry import NonRetryableError, RetryableError


class AgentExecutor(ABC):
    """Execution interface to be implemented by LLM/tool runtimes in later milestones."""

    @abstractmethod
    async def execute(
        self, event: EventEnvelope[Any], execution: AgentExecution
    ) -> Dict[str, Any]:
        """Run the assigned agent task and return structured output data."""


class AgentWorker(BaseKafkaWorker):
    """Consumes agent.executions and routes work by agent identity or role."""

    def __init__(
        self,
        *,
        topics: list[str],
        group_id: str,
        session_factory: async_sessionmaker[AsyncSession],
        producer: KafkaProducerManager,
        settings: Settings,
        executor: Optional[AgentExecutor] = None,
        supported_roles: Optional[Set[str]] = None,
        supported_agent_ids: Optional[Set[uuid.UUID]] = None,
    ) -> None:
        super().__init__(
            topics=topics,
            group_id=group_id,
            session_factory=session_factory,
            producer=producer,
            settings=settings,
        )
        self.executor = executor
        self.supported_roles = supported_roles
        self.supported_agent_ids = supported_agent_ids

    def can_handle(self, event: EventEnvelope[Any]) -> bool:
        """Return True if this worker is authorized for the target agent/role."""
        payload = event.payload
        if self.supported_agent_ids is not None:
            if getattr(payload, "agent_id", None) not in self.supported_agent_ids:
                return False
        if self.supported_roles is not None:
            if getattr(payload, "agent_role", None) not in self.supported_roles:
                return False
        return True

    async def handle_event(
        self, event: EventEnvelope[Any], session: AsyncSession
    ) -> None:
        if event.event_type != "agent.task.assigned":
            return
        if not self.can_handle(event):
            return
        if event.execution_id is None:
            raise NonRetryableError("agent.task.assigned missing execution_id")

        exec_repo = ExecutionRepository(session)
        outbox_repo = OutboxRepository(session)
        execution = await exec_repo.get_by_id(event.execution_id)
        if execution is None:
            raise NonRetryableError(f"Execution {event.execution_id} not found")
        if execution.status in ("completed", "failed", "cancelled"):
            return

        if self.executor is None:
            raise NonRetryableError(
                "No AgentExecutor implementation is registered for this worker."
            )

        started_at = datetime.now(timezone.utc)
        await exec_repo.update(execution, status="running", started_at=started_at)
        started_env = EventEnvelope[AgentExecutionStartedPayload](
            event_type="agent.execution.started",
            task_id=event.task_id,
            execution_id=execution.id,
            correlation_id=event.correlation_id,
            source=self.group_id,
            payload=AgentExecutionStartedPayload(
                agent_id=execution.agent_id,
                started_at=started_at,
            ),
        )
        await outbox_repo.enqueue(
            aggregate_type="agent_execution",
            aggregate_id=execution.id,
            event_type=started_env.event_type,
            schema_version=started_env.schema_version,
            topic=self.settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
            partition_key=str(event.task_id),
            payload=started_env.model_dump(mode="json"),
        )

        try:
            from app.agents.engine_executor import EngineAgentExecutor

            if isinstance(self.executor, EngineAgentExecutor):
                agent_model = await AgentRepository(session).get_by_id(
                    execution.agent_id
                )
                output_data = await self.executor.execute(
                    event, execution, agent_model=agent_model
                )
            else:
                output_data = await self.executor.execute(event, execution)
        except RetryableError:
            if event.attempt < self.settings.KAFKA_MAX_RETRIES:
                # Eligible for retry: let BaseKafkaWorker roll back and schedule events.retry
                raise
            # Max retries exhausted -> record terminal failure and emit outbox event
            await self._record_terminal_failure(
                event=event,
                execution=execution,
                exec_repo=exec_repo,
                outbox_repo=outbox_repo,
                error_code="MaxRetriesExceeded",
                error_message="Agent execution failed after maximum retry attempts.",
            )
            return
        except NonRetryableError as exc:
            await self._record_terminal_failure(
                event=event,
                execution=execution,
                exec_repo=exec_repo,
                outbox_repo=outbox_repo,
                error_code=type(exc).__name__,
                error_message=str(exc) or "Non-retryable agent execution failure.",
            )
            return
        except Exception as exc:
            if event.attempt < self.settings.KAFKA_MAX_RETRIES:
                raise
            await self._record_terminal_failure(
                event=event,
                execution=execution,
                exec_repo=exec_repo,
                outbox_repo=outbox_repo,
                error_code=type(exc).__name__,
                error_message="Agent execution failed.",
            )
            return

        completed_at = datetime.now(timezone.utc)
        await exec_repo.update(
            execution,
            status="completed",
            output_data=output_data,
            completed_at=completed_at,
        )
        completed_env = EventEnvelope[AgentExecutionCompletedPayload](
            event_type="agent.execution.completed",
            task_id=event.task_id,
            execution_id=execution.id,
            correlation_id=event.correlation_id,
            source=self.group_id,
            payload=AgentExecutionCompletedPayload(
                agent_id=execution.agent_id,
                output_data=output_data,
                duration_ms=round((completed_at - started_at).total_seconds() * 1000, 2),
            ),
        )
        await outbox_repo.enqueue(
            aggregate_type="agent_execution",
            aggregate_id=execution.id,
            event_type=completed_env.event_type,
            schema_version=completed_env.schema_version,
            topic=self.settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
            partition_key=str(event.task_id),
            payload=completed_env.model_dump(mode="json"),
        )

    async def _record_terminal_failure(
        self,
        *,
        event: EventEnvelope[Any],
        execution: AgentExecution,
        exec_repo: ExecutionRepository,
        outbox_repo: OutboxRepository,
        error_code: str,
        error_message: str,
    ) -> None:
        """Persist terminal failure on AgentExecution and enqueue agent.execution.failed."""
        if execution.status in ("completed", "failed"):
            return
        failed_at = datetime.now(timezone.utc)
        await exec_repo.update(
            execution,
            status="failed",
            error_message=error_message[:500],
            completed_at=failed_at,
        )
        failed_env = EventEnvelope[AgentExecutionFailedPayload](
            event_type="agent.execution.failed",
            task_id=event.task_id,
            execution_id=execution.id,
            correlation_id=event.correlation_id,
            source=self.group_id,
            payload=AgentExecutionFailedPayload(
                agent_id=execution.agent_id,
                error_code=error_code,
                error_message=error_message[:300],
                retryable=False,
            ),
        )
        await outbox_repo.enqueue(
            aggregate_type="agent_execution",
            aggregate_id=execution.id,
            event_type=failed_env.event_type,
            schema_version=failed_env.schema_version,
            topic=self.settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
            partition_key=str(event.task_id),
            payload=failed_env.model_dump(mode="json"),
        )
