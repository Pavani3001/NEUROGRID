"""Isolated unit tests for database config, models, repositories, and DB health."""

import ssl
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi.testclient import TestClient

from app.core.config import Settings, get_settings
from app.core.database import (
    Base,
    DatabaseNotConfiguredError,
    normalize_database_url,
)
from app.main import create_app
from app.models import Agent, AgentExecution, Task, Workflow
from app.repositories import AgentRepository, TaskRepository, WorkflowRepository


def test_normalize_postgresql_url_for_neon() -> None:
    """postgresql:// URLs with sslmode/channel_binding normalize safely for asyncpg."""
    raw = "postgresql://user:pass@ep-cool-host.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require"
    normalized, connect_args = normalize_database_url(raw)

    assert normalized.startswith("postgresql+asyncpg://")
    assert "sslmode" not in normalized
    assert "channel_binding" not in normalized
    assert isinstance(connect_args.get("ssl"), ssl.SSLContext)


def test_normalize_postgres_scheme_and_disable_ssl() -> None:
    """postgres:// scheme normalizes and sslmode=disable disables SSL context."""
    raw = "postgres://user:pass@localhost:5432/neurogrid?sslmode=disable"
    normalized, connect_args = normalize_database_url(raw)

    assert normalized == "postgresql+asyncpg://user:pass@localhost:5432/neurogrid"
    assert "ssl" not in connect_args


def test_normalize_empty_database_url_raises() -> None:
    """Blank DATABASE_URL raises DatabaseNotConfiguredError."""
    with pytest.raises(DatabaseNotConfiguredError):
        normalize_database_url("")


def test_normalize_invalid_scheme_raises() -> None:
    """Non-PostgreSQL URLs are rejected."""
    with pytest.raises(ValueError):
        normalize_database_url("mysql://user:pass@localhost/db")


def test_model_definitions_and_relationships() -> None:
    """All four models register expected tables, columns, FKs, and relationships."""
    tables = Base.metadata.tables
    assert {"agents", "tasks", "workflows", "agent_executions"}.issubset(tables.keys())

    exec_table = tables["agent_executions"]
    fk_targets = {fk.column.table.name for fk in exec_table.foreign_keys}
    assert fk_targets == {"tasks", "agents", "workflows"}

    assert Agent.__tablename__ == "agents"
    assert Task.__tablename__ == "tasks"
    assert Workflow.__tablename__ == "workflows"
    assert AgentExecution.__tablename__ == "agent_executions"
    assert hasattr(Agent, "executions")
    assert hasattr(Task, "executions")
    assert hasattr(Workflow, "executions")
    assert hasattr(AgentExecution, "task")
    assert hasattr(AgentExecution, "agent")
    assert hasattr(AgentExecution, "workflow")


@pytest.mark.asyncio
async def test_agent_repository_create_and_safe_delete() -> None:
    """AgentRepository creates agents and only deletes inactive ones."""
    session = AsyncMock()
    session.add = MagicMock()
    repo = AgentRepository(session)

    agent = await repo.create(
        name="planner-1",
        role="planner",
        system_prompt="Plan tasks.",
        model_provider="openai",
        model_name="gpt-4o",
        is_active=True,
    )
    assert agent.name == "planner-1"
    session.add.assert_called_once_with(agent)
    session.flush.assert_awaited()
    session.refresh.assert_awaited_once_with(agent)

    # Active agent must not be deleted
    with patch.object(repo, "get_by_id", return_value=agent):
        assert await repo.delete_if_inactive(uuid.uuid4()) is False
        session.delete.assert_not_called()

    # Inactive agent may be deleted
    agent.is_active = False
    with patch.object(repo, "get_by_id", return_value=agent):
        assert await repo.delete_if_inactive(uuid.uuid4()) is True
        session.delete.assert_awaited_once_with(agent)


@pytest.mark.asyncio
async def test_task_and_workflow_repositories_update_and_safe_delete() -> None:
    """TaskRepository and WorkflowRepository enforce safe delete preconditions."""
    session = AsyncMock()
    task_repo = TaskRepository(session)
    workflow_repo = WorkflowRepository(session)

    running_task = Task(title="Run job", status="running", priority=5)
    with patch.object(task_repo, "get_by_id", return_value=running_task):
        assert await task_repo.delete_if_pending(uuid.uuid4()) is False

    updated_task = await task_repo.update(running_task, status="completed")
    assert updated_task.status == "completed"

    active_wf = Workflow(name="wf-1", status="active")
    with patch.object(workflow_repo, "get_by_id", return_value=active_wf):
        assert await workflow_repo.delete_if_draft(uuid.uuid4()) is False


def test_database_health_unconfigured_returns_503() -> None:
    """GET /api/v1/health/database returns 503 when DATABASE_URL is unset."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(_env_file=None)
    client = TestClient(app)

    response = client.get("/api/v1/health/database")
    assert response.status_code == 503
    data = response.json()
    assert data["status"] == "unavailable"
    assert data["database"] == "not_configured"


def test_database_health_connected_returns_200() -> None:
    """GET /api/v1/health/database returns 200 when connectivity check succeeds."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        DATABASE_URL="postgresql://user:supersecret@db.example.neon.tech/neondb",
    )

    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    mock_factory = MagicMock(return_value=mock_cm)

    with (
        patch(
            "app.services.database_health_service.get_session_factory",
            return_value=mock_factory,
        ),
        patch(
            "app.services.database_health_service.check_database_connectivity",
            new=AsyncMock(return_value=True),
        ),
    ):
        client = TestClient(app)
        response = client.get("/api/v1/health/database")

    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "healthy"
    assert data["database"] == "connected"
    assert isinstance(data["latency_ms"], float)
    assert "supersecret" not in response.text


def test_database_health_failure_hides_credentials() -> None:
    """Connection failures return 503 without leaking DSNs or passwords."""
    app = create_app()
    app.dependency_overrides[get_settings] = lambda: Settings(
        _env_file=None,
        DATABASE_URL="postgresql://user:topsecretpw@db.example.neon.tech/neondb",
    )

    with patch(
        "app.services.database_health_service.get_session_factory",
        side_effect=OSError("could not connect to postgresql://user:topsecretpw@host"),
    ):
        client = TestClient(app)
        response = client.get("/api/v1/health/database")

    assert response.status_code == 503
    data = response.json()
    assert data["status"] == "unavailable"
    assert data["database"] == "unreachable"
    assert data["detail"] == "Database connectivity check failed."
    assert "topsecretpw" not in response.text
