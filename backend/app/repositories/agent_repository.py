"""Repository for Agent persistence."""

import uuid
from typing import Optional, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.agent import Agent
from app.repositories.base import BaseRepository


class AgentRepository(BaseRepository[Agent]):
    """Database operations for Agent entities."""

    def __init__(self, session: AsyncSession) -> None:
        super().__init__(session, Agent)

    async def get_by_name(self, name: str) -> Optional[Agent]:
        """Fetch an agent by unique name."""
        stmt = select(Agent).where(Agent.name == name)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_active(
        self, *, offset: int = 0, limit: int = 50
    ) -> Sequence[Agent]:
        """Return active agents."""
        stmt = (
            select(Agent)
            .where(Agent.is_active.is_(True))
            .order_by(Agent.created_at.desc())
            .offset(offset)
            .limit(limit)
        )
        result = await self.session.execute(stmt)
        return result.scalars().all()

    async def delete_if_inactive(self, agent_id: uuid.UUID) -> bool:
        """Delete an agent only when it exists and is inactive."""
        agent = await self.get_by_id(agent_id)
        if agent is None or agent.is_active:
            return False
        await self.session.delete(agent)
        await self.session.flush()
        return True
