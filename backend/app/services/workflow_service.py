"""Service layer for Workflow management."""

import uuid
from typing import Any, Dict, Iterable, Optional, Sequence

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ConflictError, NotFoundError
from app.models.agent import Agent
from app.models.workflow import Workflow
from app.repositories.workflow_repository import WorkflowRepository

VALID_WORKFLOW_STATUSES = frozenset({"draft", "active", "paused", "archived"})
MAX_WORKFLOW_NAME_LENGTH = 160


class WorkflowService:
    """Business logic coordinating Workflow repository operations."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session
        self.repository = WorkflowRepository(session)

    async def validate_agents_exist(self, agent_ids: Iterable[uuid.UUID]) -> None:
        """Verify all referenced agent UUIDs exist in the database."""
        unique_ids = list(dict.fromkeys(agent_ids))
        if not unique_ids:
            return
        stmt = select(Agent.id).where(Agent.id.in_(unique_ids))
        result = await self.session.execute(stmt)
        found_ids = set(result.scalars().all())
        missing = [str(aid) for aid in unique_ids if aid not in found_ids]
        if missing:
            raise NotFoundError(
                f"Referenced agent(s) not found: {', '.join(missing)}",
                details={"missing_agent_ids": missing},
            )

    @staticmethod
    def _validate_name(name: str) -> str:
        cleaned = name.strip()
        if not cleaned:
            raise ValueError("Workflow name must not be empty.")
        if len(cleaned) > MAX_WORKFLOW_NAME_LENGTH:
            raise ValueError(
                f"Workflow name must not exceed {MAX_WORKFLOW_NAME_LENGTH} characters."
            )
        return cleaned

    @staticmethod
    def _validate_status(status: str) -> str:
        if status not in VALID_WORKFLOW_STATUSES:
            allowed = ", ".join(sorted(VALID_WORKFLOW_STATUSES))
            raise ValueError(f"Invalid workflow status '{status}'. Allowed: {allowed}.")
        return status

    async def create_workflow(
        self,
        *,
        name: str,
        description: Optional[str] = None,
        status: str = "draft",
        configuration: Optional[Dict[str, Any]] = None,
        referenced_agent_ids: Optional[Iterable[uuid.UUID]] = None,
    ) -> Workflow:
        """Create and commit a new workflow definition."""
        cleaned_name = self._validate_name(name)
        validated_status = self._validate_status(status)

        existing = await self.repository.get_by_name(cleaned_name)
        if existing is not None:
            raise ConflictError(
                f"A workflow named '{cleaned_name}' already exists.",
                details={"name": cleaned_name},
            )

        if referenced_agent_ids is not None:
            await self.validate_agents_exist(referenced_agent_ids)

        workflow = await self.repository.create(
            name=cleaned_name,
            description=description,
            status=validated_status,
            configuration=configuration or {},
        )
        await self.session.commit()
        return workflow

    async def get_workflow(self, workflow_id: uuid.UUID) -> Workflow:
        """Retrieve a workflow by ID or raise NotFoundError."""
        workflow = await self.repository.get_by_id(workflow_id)
        if workflow is None:
            raise NotFoundError(
                "Workflow not found", details={"workflow_id": str(workflow_id)}
            )
        return workflow

    async def list_workflows(
        self, *, status: Optional[str] = None, offset: int = 0, limit: int = 50
    ) -> Sequence[Workflow]:
        """List workflows, optionally filtered by status."""
        if status is not None:
            return await self.repository.list_by_status(
                status, offset=offset, limit=limit
            )
        return await self.repository.list(offset=offset, limit=limit)

    async def update_workflow(
        self,
        workflow_id: uuid.UUID,
        *,
        referenced_agent_ids: Optional[Iterable[uuid.UUID]] = None,
        **fields: Any,
    ) -> Workflow:
        """Update an existing workflow and commit."""
        workflow = await self.get_workflow(workflow_id)
        if "name" in fields and fields["name"] is not None:
            cleaned_name = self._validate_name(str(fields["name"]))
            if cleaned_name != workflow.name:
                existing = await self.repository.get_by_name(cleaned_name)
                if existing is not None:
                    raise ConflictError(
                        f"A workflow named '{cleaned_name}' already exists.",
                        details={"name": cleaned_name},
                    )
            fields["name"] = cleaned_name
        if "status" in fields and fields["status"] is not None:
            fields["status"] = self._validate_status(str(fields["status"]))
        if referenced_agent_ids is not None:
            await self.validate_agents_exist(referenced_agent_ids)
        updated = await self.repository.update(workflow, **fields)
        await self.session.commit()
        return updated

    async def delete_draft_workflow(self, workflow_id: uuid.UUID) -> bool:
        """Delete a draft workflow and commit."""
        deleted = await self.repository.delete_if_draft(workflow_id)
        if deleted:
            await self.session.commit()
        return deleted
