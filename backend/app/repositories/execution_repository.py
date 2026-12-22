"""Repository for AgentExecution persistence."""

import uuid
from typing import Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.execution import AgentExecution
from app.repositories.base import BaseRepository


class ExecutionRepository(BaseRepository[AgentExecution]):
    """Database operations for AgentExecution entities."""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, AgentExecution)

    async def list_by_task(self, task_id: uuid.UUID) -> Sequence[AgentExecution]:
        """Return all executions associated with a task."""
        stmt = (
            select(AgentExecution)
            .where(AgentExecution.task_id == task_id)
            .order_by(AgentExecution.created_at.asc())
        )
        result = await self.session.execute(stmt)
        return result.scalars().all()
