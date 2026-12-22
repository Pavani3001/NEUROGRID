"""Service layer for Agent management."""

import uuid
from typing import Any, Dict, Optional, Sequence

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import NotFoundError
from app.models.agent import Agent
from app.repositories.agent_repository import AgentRepository


class AgentService:
    """Business logic coordinating Agent repository operations."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.repository = AgentRepository(session)

    async def create_agent(
        self,
        *,
        name: str,
        role: str,
        system_prompt: str,
        model_provider: str,
        model_name: str,
        description: Optional[str] = None,
        configuration: Optional[Dict[str, Any]] = None,
        is_active: bool = True,
    ) -> Agent:
        """Create and commit a new AI agent definition."""
        agent = await self.repository.create(
            name=name,
            role=role,
            system_prompt=system_prompt,
            model_provider=model_provider,
            model_name=model_name,
            description=description,
            configuration=configuration or {},
            is_active=is_active,
        )
        await self.session.commit()
        return agent

    async def get_agent(self, agent_id: uuid.UUID) -> Agent:
        """Retrieve an agent by ID or raise NotFoundError."""
        agent = await self.repository.get_by_id(agent_id)
        if agent is None:
            raise NotFoundError("Agent not found", details={"agent_id": str(agent_id)})
        return agent

    async def list_agents(
        self, *, active_only: bool = False, offset: int = 0, limit: int = 50
    ) -> Sequence[Agent]:
        """List registered agents."""
        if active_only:
            return await self.repository.list_active(offset=offset, limit=limit)
        return await self.repository.list(offset=offset, limit=limit)

    async def update_agent(self, agent_id: uuid.UUID, **fields: Any) -> Agent:
        """Update an existing agent and commit changes."""
        agent = await self.get_agent(agent_id)
        updated = await self.repository.update(agent, **fields)
        await self.session.commit()
        return updated

    async def delete_inactive_agent(self, agent_id: uuid.UUID) -> bool:
        """Delete an inactive agent and commit."""
        deleted = await self.repository.delete_if_inactive(agent_id)
        if deleted:
            await self.session.commit()
        return deleted
