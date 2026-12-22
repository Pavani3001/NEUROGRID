"""Repository for Task persistence."""

import uuid
from typing import Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.task import Task
from app.repositories.base import BaseRepository


class TaskRepository(BaseRepository[Task]):
    """Database operations for Task entities."""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, Task)

    async def list_by_status(
        self, status: str, *, offset: int = 0, limit: int = 50
    ) -> Sequence[Task]:
        """Return tasks filtered by status ordered by priority and creation time."""
        stmt = (
            select(Task)
            .where(Task.status == status)
            .order_by(Task.priority.desc(), Task.created_at.asc())
            .offset(offset)
            .limit(limit)
        )
        result = await self.session.execute(stmt)
        return result.scalars().all()

    async def delete_if_pending(self, task_id: uuid.UUID) -> bool:
        """Delete a task only if it has not started running (status is pending or cancelled)."""
        task = await self.get_by_id(task_id)
        if task is None or task.status not in ("pending", "cancelled"):
            return False
        await self.session.delete(task)
        await self.session.flush()
        return True
