"""Service layer for Task management."""

import uuid
from typing import Any, Optional, Sequence

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings, get_settings
from app.core.exceptions import NotFoundError
from app.events import (
    TASK_EVENTS_TOPIC,
    EventEnvelope,
    TaskCreatedPayload,
)
from app.models.task import Task
from app.repositories.outbox_repository import OutboxRepository
from app.repositories.task_repository import TaskRepository


class TaskService:
    """Business logic coordinating Task repository and transactional outbox."""

    def __init__(
        self, session: AsyncSession, settings: Optional[Settings] = None
    ) -> None:
        self.session = session
        self.settings = settings or get_settings()
        self.repository = TaskRepository(session)
        self.outbox_repository = OutboxRepository(session)

    async def create_task(
        self,
        *,
        title: str,
        description: Optional[str] = None,
        status: str = "pending",
        priority: int = 5,
        workflow_id: Optional[uuid.UUID] = None,
        correlation_id: Optional[uuid.UUID] = None,
    ) -> Task:
        """Create a task and enqueue its task.created outbox event atomically."""
        try:
            task = await self.repository.create(
                id=uuid.uuid4(),
                title=title,
                description=description,
                status=status,
                priority=priority,
            )
            envelope = EventEnvelope[TaskCreatedPayload](
                event_type="task.created",
                task_id=task.id,
                correlation_id=correlation_id or uuid.uuid4(),
                source="neurogrid-api",
                payload=TaskCreatedPayload(
                    title=task.title,
                    priority=task.priority,
                    status=task.status,
                    workflow_id=workflow_id,
                ),
            )
            await self.outbox_repository.enqueue(
                aggregate_type="task",
                aggregate_id=task.id,
                event_type=envelope.event_type,
                schema_version=envelope.schema_version,
                topic=self.settings.kafka_topic(TASK_EVENTS_TOPIC),
                partition_key=str(task.id),
                payload=envelope.model_dump(mode="json"),
            )
            await self.session.commit()
            return task
        except Exception:
            await self.session.rollback()
            raise

    async def get_task(self, task_id: uuid.UUID) -> Task:
        """Retrieve a task by ID or raise NotFoundError."""
        task = await self.repository.get_by_id(task_id)
        if task is None:
            raise NotFoundError("Task not found", details={"task_id": str(task_id)})
        return task

    async def list_tasks(
        self, *, status: Optional[str] = None, offset: int = 0, limit: int = 50
    ) -> Sequence[Task]:
        """List tasks, optionally filtered by status."""
        if status is not None:
            return await self.repository.list_by_status(
                status, offset=offset, limit=limit
            )
        return await self.repository.list(offset=offset, limit=limit)

    async def update_task(self, task_id: uuid.UUID, **fields: Any) -> Task:
        """Update an existing task and commit."""
        task = await self.get_task(task_id)
        updated = await self.repository.update(task, **fields)
        await self.session.commit()
        return updated

    async def delete_pending_task(self, task_id: uuid.UUID) -> bool:
        """Delete a pending or cancelled task and commit."""
        deleted = await self.repository.delete_if_pending(task_id)
        if deleted:
            await self.session.commit()
        return deleted
