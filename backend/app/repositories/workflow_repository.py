"""Repository for Workflow persistence."""

import uuid
from typing import Optional, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.workflow import Workflow
from app.repositories.base import BaseRepository


class WorkflowRepository(BaseRepository[Workflow]):
    """Database operations for Workflow entities."""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, Workflow)

    async def get_by_name(self, name: str) -> Optional[Workflow]:
        """Fetch a workflow by unique name."""
        stmt = select(Workflow).where(Workflow.name == name)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_by_status(
        self, status: str, *, offset: int = 0, limit: int = 50
    ) -> Sequence[Workflow]:
        """Return workflows filtered by status."""
        stmt = (
            select(Workflow)
            .where(Workflow.status == status)
            .order_by(Workflow.created_at.desc())
            .offset(offset)
            .limit(limit)
        )
        result = await self.session.execute(stmt)
        return result.scalars().all()

    async def delete_if_draft(self, workflow_id: uuid.UUID) -> bool:
        """Delete a workflow only when it is in 'draft' status."""
        workflow = await self.get_by_id(workflow_id)
        if workflow is None or workflow.status != "draft":
            return False
        await self.session.delete(workflow)
        await self.session.flush()
        return True
