"""Milestone 18 & 19 mocked end-to-end pipeline and security/performance hardening tests."""

import time
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastapi import FastAPI

from app.agents import (
    AgentDefinition,
    AgentEngine,
    AgentExecutionContext,
    create_default_registry,
)
from app.core.config import Settings
from app.core.rate_limit import RateLimitMiddleware
from app.events import AgentTaskAssignedPayload, EventEnvelope
from app.graphql.context import _evaluate_authorization
from app.graphql.schema import schema
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.task import Task
from app.models.workflow import Workflow
from app.orchestration import (
    WorkflowAgent,
    WorkflowCoordinator,
    WorkflowDefinition,
    WorkflowDependency,
    WorkflowLimits,
    WorkflowPlanner,
    WorkflowStep,
)
from app.workers.runner import build_agent_worker
from tests.test_graphql import FakeAsyncSession, _make_context


@pytest.mark.asyncio
async def test_e2e_multi_step_workflow_gemini_and_collaboration_mocked() -> None:
    """M18: Full mocked E2E from GraphQL startWorkflow -> AgentWorker (Gemini) -> Coordinator -> Collaboration."""
    session = FakeAsyncSession()
    agent1 = Agent(
        id=uuid.uuid4(),
        name="e2e-researcher",
        role="researcher",
        system_prompt="Research cleanly.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["research"]},
        is_active=True,
    )
    agent2 = Agent(
        id=uuid.uuid4(),
        name="e2e-reviewer",
        role="reviewer",
        system_prompt="Verify claims.",
        model_provider="gemini",
        model_name="gemini-flash-lite-latest",
        configuration={"capabilities": ["verification"]},
        is_active=True,
    )
    session.agents[agent1.id] = agent1
    session.agents[agent2.id] = agent2

    wf = Workflow(
        id=uuid.uuid4(),
        name="e2e-dag",
        description="Two-step E2E DAG",
        status="active",
        configuration={
            "steps": [
                {
                    "step_id": "step_1",
                    "name": "Research",
                    "agent_id": str(agent1.id),
                    "required_capabilities": ["research"],
                    "dependencies": [],
                },
                {
                    "step_id": "step_2",
                    "name": "Verify",
                    "agent_id": str(agent2.id),
                    "required_capabilities": ["verification"],
                    "dependencies": [{"depends_on_step_id": "step_1"}],
                },
            ],
            "limits": {"max_steps": 10, "max_concurrency": 2},
        },
    )
    session.workflows[wf.id] = wf

    settings = Settings(
        _env_file=None,
        APP_ENV="test",
        LLM_PROVIDER="gemini",
        LLM_API_KEY="AIza-e2e-mock-key",
        LLM_MODEL="gemini-flash-lite-latest",
        KAFKA_TOPIC_PREFIX="neurogrid",
        KAFKA_CONSUMER_GROUP="neurogrid-workers",
    )
    ctx = _make_context(session, settings=settings)

    # 1. Start workflow via GraphQL
    t0 = time.perf_counter()
    start_res = await schema.execute(
        f"""
        mutation {{
            startWorkflow(input: {{
                workflowId: "{wf.id}",
                taskTitle: "E2E Verification",
                priority: 9
            }}) {{
                success
                task {{ id status }}
                executionPlan {{ totalSteps orderedStepIds }}
            }}
        }}
        """,
        context_value=ctx,
    )
    gql_ms = (time.perf_counter() - t0) * 1000
    assert start_res.errors is None
    assert start_res.data["startWorkflow"]["success"] is True
    assert gql_ms < 2000.0

    task_id = uuid.UUID(start_res.data["startWorkflow"]["task"]["id"])
    execs = [e for e in session.executions.values() if e.task_id == task_id]
    assert len(execs) == 2

    step1_exec = next(e for e in execs if e.input_data.get("step_id") == "step_1")
    step2_exec = next(e for e in execs if e.input_data.get("step_id") == "step_2")

    # 2. Execute step_1 via AgentWorker + mocked GeminiProvider
    cm = AsyncMock()
    cm.__aenter__.return_value = session
    cm.__aexit__.return_value = False
    worker = build_agent_worker(
        settings=settings,
        session_factory=MagicMock(return_value=cm),
        producer=AsyncMock(),
    )

    ok_resp = MagicMock(status_code=200)
    ok_resp.json.return_value = {
        "model": "gemini-flash-lite-latest",
        "choices": [{"message": {"content": "Step 1 Gemini finding."}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 8, "completion_tokens": 4, "total_tokens": 12},
    }
    client_mock = MagicMock()
    client_mock.__aenter__ = AsyncMock(return_value=client_mock)
    client_mock.__aexit__ = AsyncMock(return_value=False)
    client_mock.post = AsyncMock(return_value=ok_resp)

    step1_env = EventEnvelope[AgentTaskAssignedPayload](
        event_type="agent.task.assigned",
        task_id=task_id,
        execution_id=step1_exec.id,
        correlation_id=uuid.uuid4(),
        source="e2e",
        payload=AgentTaskAssignedPayload(
            agent_id=agent1.id,
            agent_name=agent1.name,
            agent_role=agent1.role,
            model_provider="gemini",
            model_name="gemini-flash-lite-latest",
            input_data=step1_exec.input_data,
        ),
    )

    with (
        patch("app.workers.agent_worker.ExecutionRepository") as mock_ex_cls,
        patch("app.workers.agent_worker.AgentRepository") as mock_ag_cls,
        patch("app.workers.agent_worker.OutboxRepository") as mock_ob_cls,
        patch("app.agents.providers.gemini_provider.httpx.AsyncClient", return_value=client_mock),
    ):
        mock_ex_cls.return_value.get_by_id = AsyncMock(return_value=step1_exec)
        mock_ex_cls.return_value.update = AsyncMock()
        mock_ag_cls.return_value.get_by_id = AsyncMock(return_value=agent1)
        mock_ob_cls.return_value.enqueue = AsyncMock()

        await worker.handle_event(step1_env, session)
        assert mock_ob_cls.return_value.enqueue.await_args_list[1].kwargs["event_type"] == "agent.execution.completed"

    # 3. Coordinator unblocks step_2 when step_1 completes
    coord = WorkflowCoordinator(settings)
    unblocked = await coord.on_execution_completed(
        task_id=task_id,
        execution_id=step1_exec.id,
        correlation_id=step1_env.correlation_id,
        output_data={"summary": "Step 1 Gemini finding."},
        session=session,
    )
    assert step2_exec.id in unblocked


@pytest.mark.asyncio
async def test_security_rate_limit_auth_and_prompt_truncation() -> None:
    """M19: Rate limiting, non-dev auth enforcement, and prompt size bounding."""
    # 1. Rate limiter returns 429 after limit, while sparing /health
    mini_app = FastAPI()
    mini_app.add_middleware(RateLimitMiddleware, enabled=True, max_requests_per_minute=2)

    @mini_app.get("/health")
    async def _health():
        return {"status": "ok"}

    @mini_app.post("/graphql")
    async def _gql():
        return {"ok": True}

    transport = httpx.ASGITransport(app=mini_app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        assert (await client.post("/graphql")).status_code == 200
        assert (await client.post("/graphql")).status_code == 200
        assert (await client.post("/graphql")).status_code == 429
        # Health probe remains exempt
        assert (await client.get("/health")).status_code == 200

    # 2. Production auth requires GRAPHQL_ADMIN_API_KEY
    prod_settings = Settings(
        _env_file=None,
        APP_ENV="production",
        GRAPHQL_ADMIN_API_KEY="super-secret-admin-key",
    )
    bad_req = MagicMock()
    bad_req.headers = {"x-api-key": "wrong-key"}
    assert _evaluate_authorization(settings=prod_settings, request=bad_req, websocket=None)[0] is False

    good_ws = MagicMock()
    good_ws.headers = {"authorization": "Bearer super-secret-admin-key"}
    assert _evaluate_authorization(settings=prod_settings, request=None, websocket=good_ws)[0] is True

    # 3. Prompt size bounded in AgentEngine
    engine = AgentEngine(
        create_default_registry(),
        Settings(_env_file=None, LLM_PROVIDER="gemini", LLM_API_KEY="k", LLM_MODEL="gemini-flash-lite-latest"),
    )
    defn = AgentDefinition(
        agent_id=uuid.uuid4(),
        name="bounded-agent",
        role="analyst",
        system_prompt="Be concise.",
        provider_name="gemini",
        model_name="gemini-flash-lite-latest",
        capabilities=["analysis"],
    )
    huge_ctx = AgentExecutionContext(
        task_id=uuid.uuid4(),
        execution_id=uuid.uuid4(),
        correlation_id=uuid.uuid4(),
        task_title="Big input",
        input_data={"blob": "x" * 50000},
    )
    req = engine._build_request(defn, huge_ctx)
    assert len(req.messages[1].content) <= 32020
    assert req.messages[1].content.endswith("[TRUNCATED]")
