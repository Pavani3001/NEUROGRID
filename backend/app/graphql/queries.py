"""Strawberry GraphQL Query resolvers for NEUROGRID."""

import uuid
from datetime import datetime, timezone
from typing import List, Optional

import strawberry
from sqlalchemy import func, select
from strawberry.types import Info

from app.core.exceptions import NotFoundError
from app.graphql.context import NeurogridGraphQLContext
from app.graphql.errors import GraphQLErrorDetail, raise_safe_graphql_error
from app.graphql.inputs import PaginationInput, WorkflowDefinitionInput
from app.graphql.scalars import DEFAULT_PAGE_SIZE, normalize_pagination, parse_uuid
from app.graphql.types import (
    AgentExecutionType,
    AgentFindingType,
    AgentReviewType,
    AgentType,
    CollaborationSummaryType,
    HealthIntegrationStatus,
    HealthStatusType,
    PaginatedAgents,
    PaginatedExecutions,
    PaginatedTasks,
    PaginatedWorkflows,
    PaginationInfo,
    TaskType,
    WorkflowType,
    WorkflowValidationResultType,
    agent_to_graphql,
    collaboration_summary_to_graphql,
    execution_to_graphql,
    finding_to_graphql,
    review_to_graphql,
    task_to_graphql,
    workflow_to_graphql,
)
from app.models.agent import Agent
from app.models.execution import AgentExecution
from app.models.task import Task
from app.models.workflow import Workflow
from app.orchestration.collaboration_schemas import (
    AgentFinding,
    AgentReview,
    EvidenceAssessment,
)
from app.orchestration.evidence import EvidenceEvaluator
from app.orchestration.schemas import (
    WorkflowAgent,
    WorkflowDefinition,
    WorkflowDependency,
    WorkflowLimits,
    WorkflowStep,
    WorkflowValidationError,
)
from app.orchestration.validator import WorkflowValidator
from app.repositories.execution_repository import ExecutionRepository
from app.services.agent_service import AgentService
from app.services.database_health_service import verify_database_health
from app.services.elasticsearch_health_service import verify_elasticsearch_health
from app.services.kafka_health_service import verify_kafka_health
from app.services.redis_health_service import verify_redis_health
from app.services.task_service import TaskService
from app.services.workflow_service import WorkflowService


def build_workflow_definition_from_input(
    data: WorkflowDefinitionInput, *, fallback_workflow_id: Optional[uuid.UUID] = None
) -> WorkflowDefinition:
    """Convert GraphQL WorkflowDefinitionInput into a validated Pydantic WorkflowDefinition."""
    wf_id = (
        parse_uuid(data.workflow_id, "workflow_id")
        if data.workflow_id is not None
        else (fallback_workflow_id or uuid.uuid4())
    )
    agents = [
        WorkflowAgent(
            agent_id=parse_uuid(a.agent_id, "agent_id"),
            name=a.name,
            role=a.role,
            capabilities=list(a.capabilities),
            enabled=a.enabled,
        )
        for a in data.agents
    ]
    steps = [
        WorkflowStep(
            step_id=s.step_id,
            name=s.name,
            agent_id=parse_uuid(s.agent_id, "agent_id"),
            required_capabilities=list(s.required_capabilities),
            dependencies=[
                WorkflowDependency(
                    depends_on_step_id=d.depends_on_step_id,
                    output_mapping=dict(d.output_mapping or {}),
                )
                for d in s.dependencies
            ],
            input_contract=dict(s.input_contract or {}),
            output_contract=dict(s.output_contract or {}),
            timeout_seconds=s.timeout_seconds,
        )
        for s in data.steps
    ]
    limits = (
        WorkflowLimits(
            max_steps=data.limits.max_steps,
            max_concurrency=data.limits.max_concurrency,
        )
        if data.limits is not None
        else WorkflowLimits()
    )
    return WorkflowDefinition(
        workflow_id=wf_id,
        name=data.name,
        description=data.description,
        agents=agents,
        steps=steps,
        limits=limits,
    )


@strawberry.type
class Query:
    """NEUROGRID GraphQL root queries."""

    @strawberry.field(description="List configured agents with bounded pagination.")
    async def agents(
        self,
        info: Info[NeurogridGraphQLContext, None],
        active_only: bool = False,
        pagination: Optional[PaginationInput] = None,
    ) -> PaginatedAgents:
        ctx = info.context
        try:
            offset, limit = normalize_pagination(
                pagination.offset if pagination else 0,
                pagination.limit if pagination else DEFAULT_PAGE_SIZE,
            )
            session = ctx.require_session()
            async with ctx.session_lock:
                service = AgentService(session)
                items = await service.list_agents(
                    active_only=active_only, offset=offset, limit=limit
                )
                count_stmt = select(func.count()).select_from(Agent)
                if active_only:
                    count_stmt = count_stmt.where(Agent.is_active.is_(True))
                total_count = int((await session.execute(count_stmt)).scalar_one() or 0)
            return PaginatedAgents(
                items=[agent_to_graphql(a) for a in items],
                page_info=PaginationInfo(
                    offset=offset,
                    limit=limit,
                    total_count=total_count,
                    has_next_page=(offset + len(items)) < total_count,
                ),
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve a single agent by UUID.")
    async def agent(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> Optional[AgentType]:
        ctx = info.context
        try:
            agent_id = parse_uuid(id, "id")
            session = ctx.require_session()
            service = AgentService(session)
            try:
                agent_model = await service.get_agent(agent_id)
                return agent_to_graphql(agent_model)
            except NotFoundError:
                return None
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="List workflows with bounded pagination.")
    async def workflows(
        self,
        info: Info[NeurogridGraphQLContext, None],
        status: Optional[str] = None,
        pagination: Optional[PaginationInput] = None,
    ) -> PaginatedWorkflows:
        ctx = info.context
        try:
            offset, limit = normalize_pagination(
                pagination.offset if pagination else 0,
                pagination.limit if pagination else DEFAULT_PAGE_SIZE,
            )
            session = ctx.require_session()
            async with ctx.session_lock:
                service = WorkflowService(session)
                items = await service.list_workflows(
                    status=status, offset=offset, limit=limit
                )
                count_stmt = select(func.count()).select_from(Workflow)
                if status is not None:
                    count_stmt = count_stmt.where(Workflow.status == status)
                total_count = int((await session.execute(count_stmt)).scalar_one() or 0)
            return PaginatedWorkflows(
                items=[workflow_to_graphql(w) for w in items],
                page_info=PaginationInfo(
                    offset=offset,
                    limit=limit,
                    total_count=total_count,
                    has_next_page=(offset + len(items)) < total_count,
                ),
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve a single workflow by UUID.")
    async def workflow(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> Optional[WorkflowType]:
        ctx = info.context
        try:
            workflow_id = parse_uuid(id, "id")
            session = ctx.require_session()
            service = WorkflowService(session)
            try:
                wf = await service.get_workflow(workflow_id)
                return workflow_to_graphql(wf)
            except NotFoundError:
                return None
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Validate a workflow DAG definition without persisting.")
    async def validate_workflow(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: WorkflowDefinitionInput,
    ) -> WorkflowValidationResultType:
        ctx = info.context
        try:
            definition = build_workflow_definition_from_input(input)
            dag = WorkflowValidator().validate(definition)
            return WorkflowValidationResultType(
                valid=True,
                ordered_step_ids=dag.ordered_step_ids,
                waves=dag.waves,
                errors=[],
            )
        except WorkflowValidationError as exc:
            return WorkflowValidationResultType(
                valid=False,
                ordered_step_ids=[],
                waves=[],
                errors=[
                    GraphQLErrorDetail(
                        code="workflow_validation_error",
                        message=str(exc),
                        correlation_id=str(ctx.correlation_id),
                    )
                ],
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="List tasks with bounded pagination.")
    async def tasks(
        self,
        info: Info[NeurogridGraphQLContext, None],
        status: Optional[str] = None,
        pagination: Optional[PaginationInput] = None,
    ) -> PaginatedTasks:
        ctx = info.context
        try:
            offset, limit = normalize_pagination(
                pagination.offset if pagination else 0,
                pagination.limit if pagination else DEFAULT_PAGE_SIZE,
            )
            session = ctx.require_session()
            async with ctx.session_lock:
                service = TaskService(session, settings=ctx.settings)
                items = await service.list_tasks(
                    status=status, offset=offset, limit=limit
                )
                count_stmt = select(func.count()).select_from(Task)
                if status is not None:
                    count_stmt = count_stmt.where(Task.status == status)
                total_count = int((await session.execute(count_stmt)).scalar_one() or 0)
            return PaginatedTasks(
                items=[task_to_graphql(t) for t in items],
                page_info=PaginationInfo(
                    offset=offset,
                    limit=limit,
                    total_count=total_count,
                    has_next_page=(offset + len(items)) < total_count,
                ),
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve a single task by UUID.")
    async def task(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> Optional[TaskType]:
        ctx = info.context
        try:
            task_id = parse_uuid(id, "id")
            session = ctx.require_session()
            service = TaskService(session, settings=ctx.settings)
            try:
                task_model = await service.get_task(task_id)
                return task_to_graphql(task_model)
            except NotFoundError:
                return None
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="List agent executions for a task with pagination.")
    async def task_executions(
        self,
        info: Info[NeurogridGraphQLContext, None],
        task_id: str,
        pagination: Optional[PaginationInput] = None,
    ) -> PaginatedExecutions:
        ctx = info.context
        try:
            parsed_task_id = parse_uuid(task_id, "taskId")
            offset, limit = normalize_pagination(
                pagination.offset if pagination else 0,
                pagination.limit if pagination else DEFAULT_PAGE_SIZE,
            )
            session = ctx.require_session()
            async with ctx.session_lock:
                exec_repo = ExecutionRepository(session)
                all_execs = list(await exec_repo.list_by_task(parsed_task_id))
            total_count = len(all_execs)
            page_items = all_execs[offset : offset + limit]
            return PaginatedExecutions(
                items=[execution_to_graphql(ex) for ex in page_items],
                page_info=PaginationInfo(
                    offset=offset,
                    limit=limit,
                    total_count=total_count,
                    has_next_page=(offset + len(page_items)) < total_count,
                ),
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve a single agent execution by UUID.")
    async def execution(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> Optional[AgentExecutionType]:
        ctx = info.context
        try:
            exec_id = parse_uuid(id, "id")
            session = ctx.require_session()
            exec_repo = ExecutionRepository(session)
            ex = await exec_repo.get_by_id(exec_id)
            return execution_to_graphql(ex) if ex is not None else None
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve findings recorded on an agent execution.")
    async def execution_findings(
        self, info: Info[NeurogridGraphQLContext, None], execution_id: str
    ) -> List[AgentFindingType]:
        ctx = info.context
        try:
            exec_id = parse_uuid(execution_id, "executionId")
            session = ctx.require_session()
            exec_repo = ExecutionRepository(session)
            ex = await exec_repo.get_by_id(exec_id)
            if ex is None:
                return []
            findings: List[AgentFindingType] = []
            for raw in (ex.output_data or {}).get("findings_ledger", []):
                try:
                    findings.append(finding_to_graphql(AgentFinding.model_validate(raw)))
                except Exception:
                    continue
            return findings
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Retrieve peer reviews recorded on an agent execution.")
    async def execution_reviews(
        self, info: Info[NeurogridGraphQLContext, None], execution_id: str
    ) -> List[AgentReviewType]:
        ctx = info.context
        try:
            exec_id = parse_uuid(execution_id, "executionId")
            session = ctx.require_session()
            exec_repo = ExecutionRepository(session)
            ex = await exec_repo.get_by_id(exec_id)
            if ex is None:
                return []
            reviews: List[AgentReviewType] = []
            for raw in (ex.output_data or {}).get("reviews_ledger", []):
                try:
                    reviews.append(review_to_graphql(AgentReview.model_validate(raw)))
                except Exception:
                    continue
            return reviews
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Aggregate collaboration summary for a task.")
    async def collaboration_summary(
        self, info: Info[NeurogridGraphQLContext, None], task_id: str
    ) -> Optional[CollaborationSummaryType]:
        ctx = info.context
        try:
            parsed_task_id = parse_uuid(task_id, "taskId")
            session = ctx.require_session()
            exec_repo = ExecutionRepository(session)
            executions = list(await exec_repo.list_by_task(parsed_task_id))
            if not executions:
                return None

            findings = await ctx.collaboration_service.list_shared_findings(
                parsed_task_id, session
            )
            reviews: List[AgentReview] = []
            revision_count = 0
            for ex in executions:
                if (ex.input_data or {}).get("revision_id"):
                    revision_count += 1
                for raw_rev in (ex.output_data or {}).get("reviews_ledger", []):
                    try:
                        reviews.append(AgentReview.model_validate(raw_rev))
                    except Exception:
                        continue

            evaluator = EvidenceEvaluator()
            assessments: List[EvidenceAssessment] = [
                evaluator.evaluate_finding(f, findings) for f in findings
            ]
            all_verified = bool(findings) and all(
                a.status == "verified" for a in assessments
            )
            status = "consensus" if all_verified else "incomplete"
            incomplete_reason = (
                None
                if all_verified
                else (
                    "No findings recorded yet."
                    if not findings
                    else "Not all findings have verified evidence."
                )
            )
            corr_id = findings[0].correlation_id if findings else ctx.correlation_id
            from app.orchestration.collaboration_schemas import CollaborationSummary

            summary = CollaborationSummary(
                task_id=parsed_task_id,
                correlation_id=corr_id,
                status=status,
                rounds_completed=1 if reviews else 0,
                total_findings=len(findings),
                total_reviews=len(reviews),
                total_revisions=revision_count,
                assessments=assessments,
                incomplete_reason=incomplete_reason,
                rounds=[],
            )
            return collaboration_summary_to_graphql(summary)
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)

    @strawberry.field(description="Report actual application and integration health without secrets.")
    async def system_health(
        self, info: Info[NeurogridGraphQLContext, None]
    ) -> HealthStatusType:
        ctx = info.context
        settings = ctx.settings
        try:
            db_res = await verify_database_health(settings)
            kafka_res = await verify_kafka_health(settings)
            redis_res = await verify_redis_health(settings)
            es_res = await verify_elasticsearch_health(settings)

            integrations = [
                HealthIntegrationStatus(
                    name="database",
                    status=db_res.database,
                    detail=db_res.detail,
                    latency_ms=db_res.latency_ms,
                ),
                HealthIntegrationStatus(
                    name="kafka",
                    status=kafka_res.kafka,
                    detail=kafka_res.detail,
                    latency_ms=kafka_res.latency_ms,
                ),
                HealthIntegrationStatus(
                    name="redis",
                    status=redis_res.redis,
                    detail=redis_res.detail,
                    latency_ms=redis_res.latency_ms,
                ),
                HealthIntegrationStatus(
                    name="elasticsearch",
                    status=es_res.elasticsearch,
                    detail=es_res.detail,
                    latency_ms=es_res.latency_ms,
                ),
                HealthIntegrationStatus(
                    name="llm",
                    status="configured_not_connected"
                    if settings.is_llm_configured
                    else "not_configured",
                    detail="No startup API calls performed.",
                ),
            ]
            return HealthStatusType(
                status="ok",
                service="neurogrid-backend",
                version=settings.APP_VERSION,
                environment=settings.APP_ENV,
                timestamp=datetime.now(timezone.utc).isoformat(),
                integrations=integrations,
            )
        except Exception as exc:
            raise_safe_graphql_error(exc, correlation_id=ctx.correlation_id)
