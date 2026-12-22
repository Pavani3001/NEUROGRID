"""Regression tests for workflow creation validation, agent resolution, and safe DB error mapping."""

import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import IntegrityError, OperationalError

from app.core.config import Settings
from app.graphql.context import NeurogridGraphQLContext
from app.graphql.errors import map_exception_to_error_detail
from app.graphql.schema import schema
from app.models.agent import Agent
from app.models.workflow import Workflow


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class _ScalarResult:
    def __init__(self, items: List[Any]) -> None:
        self._items = items

    def scalar_one_or_none(self) -> Any:
        return self._items[0] if self._items else None

    def scalars(self) -> "_ScalarResult":
        return self

    def all(self) -> List[Any]:
        return list(self._items)


class _WorkflowFakeSession:
    """In-memory async session supporting Agent lookup and Workflow persistence."""

    def __init__(self) -> None:
        self.agents: Dict[uuid.UUID, Agent] = {}
        self.workflows: Dict[uuid.UUID, Workflow] = {}
        self.committed = False
        self.rolled_back = False
        self.raise_on_flush: Exception | None = None

    def add(self, instance: Any) -> None:
        if getattr(instance, "id", None) is None:
            instance.id = uuid.uuid4()
        now = _utcnow()
        if hasattr(instance, "created_at") and getattr(instance, "created_at") is None:
            instance.created_at = now
        if hasattr(instance, "updated_at") and getattr(instance, "updated_at") is None:
            instance.updated_at = now
        if isinstance(instance, Workflow):
            self.workflows[instance.id] = instance
        elif isinstance(instance, Agent):
            self.agents[instance.id] = instance

    async def flush(self) -> None:
        if self.raise_on_flush is not None:
            raise self.raise_on_flush

    async def refresh(self, _instance: Any) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True

    async def execute(self, stmt: Any) -> _ScalarResult:
        sql_text = str(stmt)
        if "FROM workflows" in sql_text and "workflows.name" in sql_text:
            params = stmt.compile().params
            target_name = next(iter(params.values()), None)
            matches = [w for w in self.workflows.values() if w.name == target_name]
            return _ScalarResult(matches)
        if "FROM agents" in sql_text:
            params = stmt.compile().params
            requested_ids = set()
            for val in params.values():
                if isinstance(val, (list, tuple, set)):
                    requested_ids.update(val)
                elif isinstance(val, uuid.UUID):
                    requested_ids.add(val)
            found = [aid for aid in self.agents if aid in requested_ids]
            return _ScalarResult(found)
        return _ScalarResult([])


_CREATE_WORKFLOW_MUTATION = """
mutation CreateWorkflow($input: CreateWorkflowInput!) {
  createWorkflow(input: $input) {
    success
    message
    correlationId
    error {
      code
      message
      field
      correlationId
    }
    workflow {
      id
      name
      status
      steps {
        stepId
        agentId
        dependencies {
          dependsOnStepId
        }
      }
    }
  }
}
"""


def _make_context(session: _WorkflowFakeSession) -> NeurogridGraphQLContext:
    settings = Settings(APP_ENV="test", GRAPHQL_ALLOW_UNAUTHENTICATED_DEV=True)
    return NeurogridGraphQLContext(
        settings=settings,
        session=session,  # type: ignore[arg-type]
        is_authorized=True,
        auth_mode="explicit_dev_access",
    )


def _two_agent_workflow_input(
    *,
    wf_name: str,
    researcher_id: uuid.UUID,
    reviewer_id: uuid.UUID,
    status: str = "active",
) -> Dict[str, Any]:
    return {
        "name": wf_name,
        "description": "Research and review pipeline",
        "status": status,
        "definition": {
            "name": wf_name,
            "description": "Research and review pipeline",
            "agents": [
                {
                    "agentId": str(researcher_id),
                    "name": "Researcher Agent",
                    "role": "researcher",
                    "capabilities": [],
                    "enabled": True,
                },
                {
                    "agentId": str(reviewer_id),
                    "name": "Reviewer Agent",
                    "role": "reviewer",
                    "capabilities": [],
                    "enabled": True,
                },
            ],
            "steps": [
                {
                    "stepId": "step_1",
                    "name": "Initial Research",
                    "agentId": str(researcher_id),
                    "requiredCapabilities": [],
                    "dependencies": [],
                    "timeoutSeconds": 60,
                },
                {
                    "stepId": "step_2",
                    "name": "Peer Review",
                    "agentId": str(reviewer_id),
                    "requiredCapabilities": [],
                    "dependencies": [{"dependsOnStepId": "step_1"}],
                    "timeoutSeconds": 60,
                },
            ],
            "limits": {"maxSteps": 25, "maxConcurrency": 5},
        },
    }


@pytest.mark.asyncio
async def test_create_workflow_with_two_existing_agents_succeeds() -> None:
    session = _WorkflowFakeSession()
    researcher = Agent(
        id=uuid.uuid4(),
        name="Researcher Agent",
        role="researcher",
        system_prompt="Research",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    reviewer = Agent(
        id=uuid.uuid4(),
        name="Reviewer Agent",
        role="reviewer",
        system_prompt="Review",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    session.add(researcher)
    session.add(reviewer)

    result = await schema.execute(
        _CREATE_WORKFLOW_MUTATION,
        variable_values={
            "input": _two_agent_workflow_input(
                wf_name="Research and Review Pipeline",
                researcher_id=researcher.id,
                reviewer_id=reviewer.id,
            )
        },
        context_value=_make_context(session),
    )

    assert result.errors is None
    payload = result.data["createWorkflow"]
    assert payload["success"] is True
    assert payload["error"] is None
    assert payload["workflow"]["name"] == "Research and Review Pipeline"
    assert len(payload["workflow"]["steps"]) == 2
    assert payload["workflow"]["steps"][1]["dependencies"] == [{"dependsOnStepId": "step_1"}]
    assert session.committed is True
    assert session.rolled_back is False


@pytest.mark.asyncio
async def test_create_workflow_duplicate_name_returns_conflict_and_rolls_back() -> None:
    session = _WorkflowFakeSession()
    researcher = Agent(
        id=uuid.uuid4(),
        name="Researcher Agent",
        role="researcher",
        system_prompt="Research",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    reviewer = Agent(
        id=uuid.uuid4(),
        name="Reviewer Agent",
        role="reviewer",
        system_prompt="Review",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    session.add(researcher)
    session.add(reviewer)
    session.add(
        Workflow(
            id=uuid.uuid4(),
            name="NEUROGRID Research & Review",
            status="active",
            configuration={},
        )
    )

    result = await schema.execute(
        _CREATE_WORKFLOW_MUTATION,
        variable_values={
            "input": _two_agent_workflow_input(
                wf_name="NEUROGRID Research & Review",
                researcher_id=researcher.id,
                reviewer_id=reviewer.id,
            )
        },
        context_value=_make_context(session),
    )

    assert result.errors is None
    payload = result.data["createWorkflow"]
    assert payload["success"] is False
    assert payload["error"]["code"] == "conflict"
    assert "already exists" in payload["error"]["message"]
    assert session.committed is False
    assert session.rolled_back is True


@pytest.mark.asyncio
async def test_create_workflow_missing_agent_returns_not_found_and_rolls_back() -> None:
    session = _WorkflowFakeSession()
    researcher = Agent(
        id=uuid.uuid4(),
        name="Researcher Agent",
        role="researcher",
        system_prompt="Research",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    session.add(researcher)
    missing_reviewer_id = uuid.uuid4()

    result = await schema.execute(
        _CREATE_WORKFLOW_MUTATION,
        variable_values={
            "input": _two_agent_workflow_input(
                wf_name="Missing Agent Workflow",
                researcher_id=researcher.id,
                reviewer_id=missing_reviewer_id,
            )
        },
        context_value=_make_context(session),
    )

    assert result.errors is None
    payload = result.data["createWorkflow"]
    assert payload["success"] is False
    assert payload["error"]["code"] == "not_found"
    assert str(missing_reviewer_id) in payload["error"]["message"]
    assert session.committed is False
    assert session.rolled_back is True


@pytest.mark.asyncio
async def test_create_workflow_invalid_status_returns_invalid_input() -> None:
    session = _WorkflowFakeSession()
    researcher = Agent(
        id=uuid.uuid4(),
        name="Researcher Agent",
        role="researcher",
        system_prompt="Research",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    reviewer = Agent(
        id=uuid.uuid4(),
        name="Reviewer Agent",
        role="reviewer",
        system_prompt="Review",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    session.add(researcher)
    session.add(reviewer)

    result = await schema.execute(
        _CREATE_WORKFLOW_MUTATION,
        variable_values={
            "input": _two_agent_workflow_input(
                wf_name="Invalid Status Workflow",
                researcher_id=researcher.id,
                reviewer_id=reviewer.id,
                status="invalid_state",
            )
        },
        context_value=_make_context(session),
    )

    assert result.errors is None
    payload = result.data["createWorkflow"]
    assert payload["success"] is False
    assert payload["error"]["code"] == "invalid_input"
    assert "Invalid workflow status" in payload["error"]["message"]
    assert session.committed is False
    assert session.rolled_back is True


@pytest.mark.asyncio
async def test_create_workflow_db_integrity_race_and_secret_redaction() -> None:
    session = _WorkflowFakeSession()
    researcher = Agent(
        id=uuid.uuid4(),
        name="Researcher Agent",
        role="researcher",
        system_prompt="Research",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    reviewer = Agent(
        id=uuid.uuid4(),
        name="Reviewer Agent",
        role="reviewer",
        system_prompt="Review",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        is_active=True,
    )
    session.add(researcher)
    session.add(reviewer)

    orig_unique = type(
        "FakeUniqueErr",
        (Exception,),
        {"sqlstate": "23505", "constraint_name": "uq_workflows_name"},
    )("secret_db_url_should_not_leak")
    session.raise_on_flush = IntegrityError("INSERT INTO workflows", {}, orig_unique)

    result = await schema.execute(
        _CREATE_WORKFLOW_MUTATION,
        variable_values={
            "input": _two_agent_workflow_input(
                wf_name="Race Condition Workflow",
                researcher_id=researcher.id,
                reviewer_id=reviewer.id,
            )
        },
        context_value=_make_context(session),
    )

    assert result.errors is None
    payload = result.data["createWorkflow"]
    assert payload["success"] is False
    assert payload["error"]["code"] == "conflict"
    assert "secret_db_url_should_not_leak" not in payload["error"]["message"]
    assert session.rolled_back is True

    # Also verify generic OperationalError never leaks connection strings
    op_exc = OperationalError("SELECT 1", {}, Exception("postgresql://user:supersecret@host/db"))
    detail = map_exception_to_error_detail(op_exc)
    assert detail.code == "database_error"
    assert detail.message == "A database operation failed."
    assert "supersecret" not in detail.message
