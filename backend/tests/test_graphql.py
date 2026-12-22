"""Comprehensive mocked unit tests for the NEUROGRID GraphQL API (Milestone 8)."""

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from sqlalchemy.exc import OperationalError

from app.core.config import Settings
from app.graphql.context import NeurogridGraphQLContext, get_graphql_context
from app.graphql.schema import create_graphql_router, schema
from app.main import create_app
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.outbox import OutboxEvent
from app.models.task import Task
from app.models.workflow import Workflow
from app.services.redis_pubsub_service import PubSubEvent


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class _ScalarResult:
    def __init__(self, items: List[Any], scalar_val: Any = None) -> None:
        self._items = items
        self._scalar_val = scalar_val

    def scalar_one_or_none(self) -> Any:
        return self._items[0] if self._items else None

    def scalar_one(self) -> Any:
        if self._scalar_val is not None:
            return self._scalar_val
        return len(self._items)

    def scalars(self) -> "_ScalarResult":
        return self

    def all(self) -> List[Any]:
        return list(self._items)


class FakeAsyncSession:
    """In-memory async session supporting Agent, Workflow, Task, AgentExecution, OutboxEvent."""

    def __init__(self) -> None:
        self.agents: Dict[uuid.UUID, Agent] = {}
        self.workflows: Dict[uuid.UUID, Workflow] = {}
        self.tasks: Dict[uuid.UUID, Task] = {}
        self.executions: Dict[uuid.UUID, AgentExecution] = {}
        self.outbox: List[OutboxEvent] = []
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self.fail_on_execute = False

    def add(self, instance: Any) -> None:
        if getattr(instance, "id", None) is None:
            instance.id = uuid.uuid4()
        now = _utcnow()
        if hasattr(instance, "created_at") and getattr(instance, "created_at") is None:
            instance.created_at = now
        if hasattr(instance, "updated_at") and getattr(instance, "updated_at") is None:
            instance.updated_at = now

        if isinstance(instance, Agent):
            self.agents[instance.id] = instance
        elif isinstance(instance, Workflow):
            self.workflows[instance.id] = instance
        elif isinstance(instance, Task):
            self.tasks[instance.id] = instance
        elif isinstance(instance, AgentExecution):
            self.executions[instance.id] = instance
        elif isinstance(instance, OutboxEvent):
            self.outbox.append(instance)

    async def flush(self) -> None:
        return None

    async def refresh(self, _instance: Any) -> None:
        return None

    async def commit(self) -> None:
        self.committed = True

    async def rollback(self) -> None:
        self.rolled_back = True

    async def close(self) -> None:
        self.closed = True

    async def execute(self, stmt: Any) -> _ScalarResult:
        if self.fail_on_execute:
            raise OperationalError("SELECT 1", {}, Exception("secret_db_password_leak"))

        sql_text = str(stmt)
        params = stmt.compile().params if hasattr(stmt, "compile") else {}

        if "count(" in sql_text.lower():
            if "FROM agents" in sql_text:
                items = list(self.agents.values())
                if "is_active" in sql_text:
                    items = [a for a in items if a.is_active]
                return _ScalarResult([], scalar_val=len(items))
            if "FROM workflows" in sql_text:
                return _ScalarResult([], scalar_val=len(self.workflows))
            if "FROM tasks" in sql_text:
                return _ScalarResult([], scalar_val=len(self.tasks))

        if "FROM agents" in sql_text:
            for val in params.values():
                if isinstance(val, uuid.UUID):
                    found = self.agents.get(val)
                    return _ScalarResult([found] if found else [])
                if isinstance(val, (list, tuple)):
                    return _ScalarResult(
                        [self.agents[v] for v in val if v in self.agents]
                    )
            items = list(self.agents.values())
            if "is_active" in sql_text:
                items = [a for a in items if a.is_active]
            offset = getattr(stmt, "_offset", None) or 0
            limit = getattr(stmt, "_limit", None)
            if limit is not None:
                items = items[offset : offset + limit]
            return _ScalarResult(items)

        if "FROM workflows" in sql_text:
            for val in params.values():
                if isinstance(val, uuid.UUID):
                    found = self.workflows.get(val)
                    return _ScalarResult([found] if found else [])
            items = list(self.workflows.values())
            offset = getattr(stmt, "_offset", None) or 0
            limit = getattr(stmt, "_limit", None)
            if limit is not None:
                items = items[offset : offset + limit]
            return _ScalarResult(items)

        if "FROM tasks" in sql_text:
            for val in params.values():
                if isinstance(val, uuid.UUID):
                    found = self.tasks.get(val)
                    return _ScalarResult([found] if found else [])
            items = list(self.tasks.values())
            offset = getattr(stmt, "_offset", None) or 0
            limit = getattr(stmt, "_limit", None)
            if limit is not None:
                items = items[offset : offset + limit]
            return _ScalarResult(items)

        if "FROM agent_executions" in sql_text:
            if "WHERE agent_executions.task_id" in sql_text:
                for val in params.values():
                    if isinstance(val, uuid.UUID):
                        return _ScalarResult(
                            [e for e in self.executions.values() if e.task_id == val]
                        )
            for val in params.values():
                if isinstance(val, uuid.UUID):
                    found = self.executions.get(val)
                    return _ScalarResult([found] if found else [])
            return _ScalarResult(list(self.executions.values()))

        return _ScalarResult([])


def _seed_sample_data(session: FakeAsyncSession) -> Dict[str, Any]:
    agent1 = Agent(
        id=uuid.uuid4(),
        name="researcher-1",
        description="Research specialist",
        role="researcher",
        system_prompt="Investigate carefully.",
        model_provider="openai",
        model_name="gpt-4o-mini",
        configuration={"capabilities": ["research"], "api_key": "sk-secret-do-not-leak"},
        is_active=True,
        created_at=_utcnow(),
        updated_at=_utcnow(),
    )
    agent2 = Agent(
        id=uuid.uuid4(),
        name="reviewer-1",
        description="Verification specialist",
        role="reviewer",
        system_prompt="Verify claims.",
        model_provider="openai",
        model_name="gpt-4o-mini",
        configuration={"capabilities": ["verification"]},
        is_active=True,
        created_at=_utcnow(),
        updated_at=_utcnow(),
    )
    session.agents[agent1.id] = agent1
    session.agents[agent2.id] = agent2

    wf = Workflow(
        id=uuid.uuid4(),
        name="research-and-verify",
        description="Two-step DAG",
        status="active",
        configuration={
            "steps": [
                {
                    "step_id": "step_1",
                    "name": "Gather",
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
        created_at=_utcnow(),
        updated_at=_utcnow(),
    )
    session.workflows[wf.id] = wf

    task = Task(
        id=uuid.uuid4(),
        title="Analyze architecture",
        description="Initial task",
        status="running",
        priority=7,
        created_at=_utcnow(),
        updated_at=_utcnow(),
    )
    session.tasks[task.id] = task

    execution = AgentExecution(
        id=uuid.uuid4(),
        task_id=task.id,
        agent_id=agent1.id,
        workflow_id=wf.id,
        status="running",
        input_data={"step_id": "step_1", "token": "secret-token-value"},
        output_data={"findings_ledger": [], "reviews_ledger": []},
        created_at=_utcnow(),
    )
    session.executions[execution.id] = execution

    return {"agent1": agent1, "agent2": agent2, "workflow": wf, "task": task, "execution": execution}


def _make_context(
    session: FakeAsyncSession,
    *,
    settings: Optional[Settings] = None,
    redis_manager: Any = None,
    is_authorized: bool = True,
) -> NeurogridGraphQLContext:
    return NeurogridGraphQLContext(
        settings=settings or Settings(APP_ENV="test"),
        session=session,  # type: ignore[arg-type]
        redis_manager=redis_manager,
        is_authorized=is_authorized,
        auth_mode="test",
    )


async def test_graphql_foundation_endpoint_ide_and_rest_health() -> None:
    dev_router = create_graphql_router(Settings(APP_ENV="development"))
    prod_router = create_graphql_router(Settings(APP_ENV="production"))
    assert dev_router.graphql_ide == "graphiql"
    assert prod_router.graphql_ide is None

    app = create_app()
    fake_session = FakeAsyncSession()
    _seed_sample_data(fake_session)

    async def _override_ctx():
        yield _make_context(fake_session)

    app.dependency_overrides[get_graphql_context] = _override_ctx

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        rest_health = await client.get("/health")
        assert rest_health.status_code == 200
        assert rest_health.json()["status"] == "ok"

        v1_health = await client.get("/api/v1/health")
        assert v1_health.status_code == 200

        gql_resp = await client.post(
            "/graphql",
            json={
                "query": """
                query {
                    systemHealth {
                        status
                        service
                        integrations { name status }
                    }
                }
                """
            },
        )
        assert gql_resp.status_code == 200
        body = gql_resp.json()
        assert "errors" not in body
        assert body["data"]["systemHealth"]["status"] == "ok"
        assert len(body["data"]["systemHealth"]["integrations"]) == 5


async def test_queries_pagination_redaction_missing_and_invalid_uuid() -> None:
    session = FakeAsyncSession()
    seeded = _seed_sample_data(session)
    ctx = _make_context(session)

    # Agents list + secret redaction
    res = await schema.execute(
        """
        query {
            agents(pagination: { offset: 0, limit: 1 }) {
                items { id name configuration }
                pageInfo { offset limit totalCount hasNextPage }
            }
        }
        """,
        context_value=ctx,
    )
    assert res.errors is None
    assert len(res.data["agents"]["items"]) == 1
    assert res.data["agents"]["pageInfo"]["totalCount"] == 2
    assert res.data["agents"]["pageInfo"]["hasNextPage"] is True
    assert res.data["agents"]["items"][0]["configuration"]["api_key"] == "[REDACTED]"

    # Exceeding MAX_PAGE_SIZE rejected
    bad_page = await schema.execute(
        "query { agents(pagination: { offset: 0, limit: 500 }) { items { id } } }",
        context_value=ctx,
    )
    assert bad_page.errors is not None
    assert "100" in bad_page.errors[0].message

    # Missing agent returns null, invalid UUID returns safe error
    missing = await schema.execute(
        f'query {{ agent(id: "{uuid.uuid4()}") {{ id }} }}',
        context_value=ctx,
    )
    assert missing.errors is None
    assert missing.data["agent"] is None

    invalid = await schema.execute(
        'query { agent(id: "not-a-uuid") { id } }',
        context_value=ctx,
    )
    assert invalid.errors is not None
    assert "Invalid UUID" in invalid.errors[0].message

    # Workflow, Task, Execution queries & secret redaction on inputData
    exec_id = str(seeded["execution"].id)
    task_id = str(seeded["task"].id)
    wf_id = str(seeded["workflow"].id)
    multi = await schema.execute(
        f"""
        query {{
            workflow(id: "{wf_id}") {{ id name steps {{ stepId }} }}
            task(id: "{task_id}") {{ id title status }}
            taskExecutions(taskId: "{task_id}") {{ items {{ id inputData }} }}
            execution(id: "{exec_id}") {{ id status }}
        }}
        """,
        context_value=ctx,
    )
    assert multi.errors is None
    assert multi.data["workflow"]["name"] == "research-and-verify"
    assert multi.data["task"]["status"] == "running"
    assert multi.data["taskExecutions"]["items"][0]["inputData"]["token"] == "[REDACTED]"
    assert multi.data["execution"]["id"] == exec_id


async def test_agent_and_workflow_mutations_and_start_workflow() -> None:
    session = FakeAsyncSession()
    seeded = _seed_sample_data(session)
    ctx = _make_context(session)
    agent1_id = str(seeded["agent1"].id)
    wf_id = str(seeded["workflow"].id)

    # Reject sensitive key in createAgent configuration
    bad_agent = await schema.execute(
        """
        mutation {
            createAgent(input: {
                name: "bad-agent",
                role: "worker",
                systemPrompt: "hi",
                modelProvider: "openai",
                modelName: "gpt-4o-mini",
                configuration: { api_key: "sk-123" }
            }) {
                success
                error { code message }
            }
        }
        """,
        context_value=ctx,
    )
    assert bad_agent.errors is None
    assert bad_agent.data["createAgent"]["success"] is False
    assert bad_agent.data["createAgent"]["error"]["code"] == "invalid_input"

    # Create, update, disable, enable agent
    created = await schema.execute(
        """
        mutation {
            createAgent(input: {
                name: "engineer-1",
                role: "engineer",
                systemPrompt: "Build cleanly.",
                modelProvider: "openai",
                modelName: "gpt-4o-mini"
            }) {
                success
                agent { id name isActive }
            }
        }
        """,
        context_value=ctx,
    )
    assert created.data["createAgent"]["success"] is True
    new_agent_id = created.data["createAgent"]["agent"]["id"]

    disabled = await schema.execute(
        f'mutation {{ disableAgent(id: "{new_agent_id}") {{ success agent {{ isActive }} }} }}',
        context_value=ctx,
    )
    assert disabled.data["disableAgent"]["agent"]["isActive"] is False

    enabled = await schema.execute(
        f'mutation {{ enableAgent(id: "{new_agent_id}") {{ success agent {{ isActive }} }} }}',
        context_value=ctx,
    )
    assert enabled.data["enableAgent"]["agent"]["isActive"] is True

    # Validate invalid cyclic workflow
    cyclic = await schema.execute(
        f"""
        query {{
            validateWorkflow(input: {{
                name: "cyclic",
                agents: [{{ agentId: "{agent1_id}", name: "a1", role: "researcher" }}],
                steps: [
                    {{ stepId: "s1", name: "S1", agentId: "{agent1_id}", dependencies: [{{ dependsOnStepId: "s2" }}] }},
                    {{ stepId: "s2", name: "S2", agentId: "{agent1_id}", dependencies: [{{ dependsOnStepId: "s1" }}] }}
                ]
            }}) {{
                valid
                errors {{ code message }}
            }}
        }}
        """,
        context_value=ctx,
    )
    assert cyclic.data["validateWorkflow"]["valid"] is False
    assert cyclic.data["validateWorkflow"]["errors"][0]["code"] == "workflow_validation_error"

    # Start workflow -> creates Task, AgentExecutions, and OutboxEvents atomically
    outbox_before = len(session.outbox)
    started = await schema.execute(
        f"""
        mutation {{
            startWorkflow(input: {{
                workflowId: "{wf_id}",
                taskTitle: "Run full audit",
                priority: 8
            }}) {{
                success
                task {{ id status }}
                executionPlan {{ totalSteps orderedStepIds }}
            }}
        }}
        """,
        context_value=ctx,
    )
    assert started.errors is None
    assert started.data["startWorkflow"]["success"] is True
    assert started.data["startWorkflow"]["executionPlan"]["totalSteps"] == 2
    assert len(session.outbox) > outbox_before

    # Cancel task
    new_task_id = started.data["startWorkflow"]["task"]["id"]
    cancelled = await schema.execute(
        f'mutation {{ cancelTask(id: "{new_task_id}") {{ success task {{ status }} }} }}',
        context_value=ctx,
    )
    assert cancelled.data["cancelTask"]["success"] is True
    assert cancelled.data["cancelTask"]["task"]["status"] == "cancelled"


async def test_collaboration_mutations_idempotency_and_queries() -> None:
    session = FakeAsyncSession()
    seeded = _seed_sample_data(session)
    ctx = _make_context(session)

    task_id = str(seeded["task"].id)
    exec_id = str(seeded["execution"].id)
    agent1_id = str(seeded["agent1"].id)
    agent2_id = str(seeded["agent2"].id)
    finding_id = str(uuid.uuid4())

    # Submit finding
    submit_q = f"""
    mutation {{
        submitFinding(input: {{
            findingId: "{finding_id}",
            taskId: "{task_id}",
            executionId: "{exec_id}",
            agentId: "{agent1_id}",
            conclusion: "Service uses outbox pattern.",
            claims: [{{ statement: "Outbox ensures atomic persistence.", polarity: "affirms" }}],
            evidenceRefs: [{{ sourceType: "code", provenance: "outbox_repository.py", verificationStatus: "unverified" }}]
        }}) {{
            success
            message
            finding {{ findingId conclusion }}
        }}
    }}
    """
    r1 = await schema.execute(submit_q, context_value=ctx)
    assert r1.data["submitFinding"]["success"] is True
    assert r1.data["submitFinding"]["message"] == "Finding recorded."

    # Duplicate finding submission is idempotent
    r2 = await schema.execute(submit_q, context_value=ctx)
    assert r2.data["submitFinding"]["success"] is True
    assert "Duplicate" in r2.data["submitFinding"]["message"]

    # Self-review is blocked
    self_rev = await schema.execute(
        f"""
        mutation {{
            reviewFinding(input: {{
                taskId: "{task_id}",
                executionId: "{exec_id}",
                findingId: "{finding_id}",
                reviewerAgentId: "{agent1_id}"
            }}) {{
                success
                error {{ code message }}
            }}
        }}
        """,
        context_value=ctx,
    )
    assert self_rev.data["reviewFinding"]["success"] is False
    assert self_rev.data["reviewFinding"]["error"]["code"] == "unauthorized"

    # Peer review succeeds and persists on execution
    peer_rev = await schema.execute(
        f"""
        mutation {{
            reviewFinding(input: {{
                taskId: "{task_id}",
                executionId: "{exec_id}",
                findingId: "{finding_id}",
                reviewerAgentId: "{agent2_id}",
                comments: "Needs verified evidence."
            }}) {{
                success
                review {{ approved assessment {{ status }} }}
            }}
        }}
        """,
        context_value=ctx,
    )
    assert peer_rev.data["reviewFinding"]["success"] is True
    assert peer_rev.data["reviewFinding"]["review"]["approved"] is False

    # Request revision routes through outbox
    rev_req = await schema.execute(
        f"""
        mutation {{
            requestRevision(input: {{
                taskId: "{task_id}",
                executionId: "{exec_id}",
                findingId: "{finding_id}",
                reviewerAgentId: "{agent2_id}",
                attemptNumber: 1
            }}) {{
                success
                revisionRequest {{ attemptNumber targetAgentId }}
            }}
        }}
        """,
        context_value=ctx,
    )
    assert rev_req.data["requestRevision"]["success"] is True
    assert rev_req.data["requestRevision"]["revisionRequest"]["attemptNumber"] == 1

    # Query findings, reviews, and collaboration summary
    collab_q = await schema.execute(
        f"""
        query {{
            executionFindings(executionId: "{exec_id}") {{ findingId }}
            executionReviews(executionId: "{exec_id}") {{ reviewId approved }}
            collaborationSummary(taskId: "{task_id}") {{ status totalFindings totalReviews totalRevisions }}
        }}
        """,
        context_value=ctx,
    )
    assert collab_q.errors is None
    assert len(collab_q.data["executionFindings"]) == 1
    assert len(collab_q.data["executionReviews"]) == 1
    assert collab_q.data["collaborationSummary"]["totalFindings"] == 1
    assert collab_q.data["collaborationSummary"]["totalRevisions"] == 1


async def test_subscriptions_delivery_filtering_cleanup_and_redis_unavailable() -> None:
    session = FakeAsyncSession()
    target_task_id = uuid.uuid4()
    other_task_id = uuid.uuid4()

    # 1. Redis unavailable returns safe error
    unavail_ctx = _make_context(
        session, settings=Settings(APP_ENV="test", REDIS_URL=None), redis_manager=None
    )
    sub_err = await schema.subscribe(
        f'subscription {{ taskUpdates(taskId: "{target_task_id}") {{ eventId }} }}',
        context_value=unavail_ctx,
    )
    results = [item async for item in sub_err]
    assert results[0].errors is not None
    assert "Redis" in results[0].errors[0].message

    # 2. Invalid UUID rejected
    bad_sub = await schema.subscribe(
        'subscription { taskUpdates(taskId: "bad-uuid") { eventId } }',
        context_value=unavail_ctx,
    )
    bad_results = [item async for item in bad_sub]
    assert bad_results[0].errors is not None

    # 3. Mocked Redis Pub/Sub delivers matching events, filters mismatched, and cleans up
    wrong_event = PubSubEvent(
        event_type="task.progress.updated",
        task_id=other_task_id,
        source="test",
        payload={"progress": 0.1},
    )
    right_event = PubSubEvent(
        event_type="task.progress.updated",
        task_id=target_task_id,
        source="test",
        payload={"progress": 0.5, "stage": "running"},
    )
    fake_pubsub = MagicMock()
    fake_pubsub.subscribe = AsyncMock()
    fake_pubsub.unsubscribe = AsyncMock()
    fake_pubsub.aclose = AsyncMock()
    fake_pubsub.get_message = AsyncMock(
        side_effect=[
            {"type": "message", "data": wrong_event.model_dump_json()},
            {"type": "message", "data": right_event.model_dump_json()},
        ]
    )
    fake_client = MagicMock()
    fake_client.pubsub.return_value = fake_pubsub

    fake_redis_mgr = MagicMock()
    fake_redis_mgr.is_started = True
    fake_redis_mgr.client = fake_client

    redis_ctx = _make_context(
        session,
        settings=Settings(APP_ENV="test", REDIS_URL="redis://localhost:6379/0"),
        redis_manager=fake_redis_mgr,
    )

    stream = await schema.subscribe(
        f'subscription {{ taskUpdates(taskId: "{target_task_id}") {{ eventId taskId payload }} }}',
        context_value=redis_ctx,
    )
    received = []
    async for item in stream:
        received.append(item)
        break
    await stream.aclose()

    assert len(received) == 1
    assert received[0].errors is None
    assert received[0].data["taskUpdates"]["taskId"] == str(target_task_id)
    assert received[0].data["taskUpdates"]["payload"]["progress"] == 0.5
    fake_pubsub.unsubscribe.assert_awaited()
    fake_pubsub.aclose.assert_awaited()


async def test_security_auth_depth_alias_introspection_and_safe_db_errors() -> None:
    session = FakeAsyncSession()
    _seed_sample_data(session)

    # Unauthorized mutation rejected
    unauth_ctx = _make_context(session, is_authorized=False)
    unauth_res = await schema.execute(
        f'mutation {{ cancelTask(id: "{uuid.uuid4()}") {{ success error {{ code }} }} }}',
        context_value=unauth_ctx,
    )
    assert unauth_res.data["cancelTask"]["success"] is False
    assert unauth_res.data["cancelTask"]["error"]["code"] == "unauthorized"

    # Depth limit enforced
    shallow_ctx = _make_context(
        session, settings=Settings(APP_ENV="test", GRAPHQL_MAX_QUERY_DEPTH=2)
    )
    deep_res = await schema.execute(
        "query { agents { items { id } } }",
        context_value=shallow_ctx,
    )
    assert deep_res.errors is not None
    assert "depth" in deep_res.errors[0].message.lower()

    # Alias limit enforced
    alias_ctx = _make_context(
        session, settings=Settings(APP_ENV="test", GRAPHQL_MAX_ALIASES=1)
    )
    alias_res = await schema.execute(
        "query { a1: systemHealth { status } a2: systemHealth { status } }",
        context_value=alias_ctx,
    )
    assert alias_res.errors is not None
    assert "alias" in alias_res.errors[0].message.lower()

    # Production introspection disabled
    prod_ctx = _make_context(
        session,
        settings=Settings(
            APP_ENV="production", GRAPHQL_ALLOW_INTROSPECTION_IN_PRODUCTION=False
        ),
    )
    intro_res = await schema.execute(
        "query { __schema { queryType { name } } }",
        context_value=prod_ctx,
    )
    assert intro_res.errors is not None
    assert "introspection" in intro_res.errors[0].message.lower()

    # Database error does not leak SQL or password
    session.fail_on_execute = True
    db_err_res = await schema.execute(
        "query { agents { items { id } } }",
        context_value=_make_context(session),
    )
    assert db_err_res.errors is not None
    err_msg = db_err_res.errors[0].message
    assert "secret_db_password_leak" not in err_msg
    assert "SELECT" not in err_msg
