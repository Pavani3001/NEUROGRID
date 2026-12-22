"""Strawberry GraphQL Mutation resolvers for NEUROGRID."""

import uuid
from typing import Any, Dict, List

import strawberry
from sqlalchemy import select
from strawberry.types import Info

from app.core.exceptions import NotFoundError
from app.graphql.context import NeurogridGraphQLContext
from app.graphql.errors import GraphQLErrorDetail, map_exception_to_error_detail
from app.graphql.inputs import (
    CreateAgentInput,
    CreateWorkflowInput,
    RequestRevisionInput,
    ReviewFindingInput,
    StartWorkflowInput,
    SubmitFindingInput,
    UpdateAgentInput,
    UpdateWorkflowInput,
    WorkflowDefinitionInput,
)
from app.graphql.queries import build_workflow_definition_from_input
from app.graphql.scalars import is_sensitive_key, parse_uuid
from app.graphql.types import (
    OperationResult,
    WorkflowValidationResultType,
    agent_to_graphql,
    execution_plan_to_graphql,
    finding_to_graphql,
    review_to_graphql,
    revision_to_graphql,
    task_to_graphql,
    workflow_to_graphql,
)
from app.models.agent import Agent
from app.orchestration.collaboration_schemas import (
    AgentFinding,
    Claim,
    EvidenceReference,
)
from app.orchestration.planner import WorkflowPlanner
from app.orchestration.schemas import WorkflowValidationError
from app.orchestration.service import workflow_definition_from_model
from app.orchestration.validator import WorkflowValidator
from app.repositories.execution_repository import ExecutionRepository
from app.repositories.task_repository import TaskRepository
from app.services.agent_service import AgentService
from app.services.workflow_service import WorkflowService


def _reject_sensitive_config(obj: Any) -> None:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if is_sensitive_key(str(k)):
                raise ValueError(f"Sensitive configuration key '{k}' is not permitted.")
            _reject_sensitive_config(v)
    elif isinstance(obj, list):
        for item in obj:
            _reject_sensitive_config(item)


def _failure_result(
    exc: Exception, *, correlation_id: uuid.UUID
) -> OperationResult:
    detail = map_exception_to_error_detail(exc, correlation_id=correlation_id)
    return OperationResult(
        success=False,
        message=detail.message,
        correlation_id=str(correlation_id),
        error=detail,
    )


@strawberry.type
class Mutation:
    """NEUROGRID GraphQL root mutations."""

    @strawberry.mutation(description="Create a new AI agent definition.")
    async def create_agent(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: CreateAgentInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            config = dict(input.configuration or {})
            _reject_sensitive_config(config)
            session = ctx.require_session()
            service = AgentService(session)
            agent = await service.create_agent(
                name=input.name.strip(),
                role=input.role.strip(),
                system_prompt=input.system_prompt,
                model_provider=input.model_provider.strip(),
                model_name=input.model_name.strip(),
                description=input.description,
                configuration=config,
                is_active=input.is_active,
            )
            return OperationResult(
                success=True,
                message="Agent created.",
                correlation_id=str(ctx.correlation_id),
                agent=agent_to_graphql(agent),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Update an existing AI agent definition.")
    async def update_agent(
        self,
        info: Info[NeurogridGraphQLContext, None],
        id: str,
        input: UpdateAgentInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            agent_id = parse_uuid(id, "id")
            fields: Dict[str, Any] = {}
            if input.name is not None:
                fields["name"] = input.name.strip()
            if input.role is not None:
                fields["role"] = input.role.strip()
            if input.system_prompt is not None:
                fields["system_prompt"] = input.system_prompt
            if input.model_provider is not None:
                fields["model_provider"] = input.model_provider.strip()
            if input.model_name is not None:
                fields["model_name"] = input.model_name.strip()
            if input.description is not None:
                fields["description"] = input.description
            if input.configuration is not None:
                config = dict(input.configuration)
                _reject_sensitive_config(config)
                fields["configuration"] = config
            if input.is_active is not None:
                fields["is_active"] = input.is_active

            session = ctx.require_session()
            service = AgentService(session)
            updated = await service.update_agent(agent_id, **fields)
            return OperationResult(
                success=True,
                message="Agent updated.",
                correlation_id=str(ctx.correlation_id),
                agent=agent_to_graphql(updated),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Enable an AI agent.")
    async def enable_agent(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            agent_id = parse_uuid(id, "id")
            session = ctx.require_session()
            updated = await AgentService(session).update_agent(agent_id, is_active=True)
            return OperationResult(
                success=True,
                message="Agent enabled.",
                correlation_id=str(ctx.correlation_id),
                agent=agent_to_graphql(updated),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Disable an AI agent.")
    async def disable_agent(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            agent_id = parse_uuid(id, "id")
            session = ctx.require_session()
            updated = await AgentService(session).update_agent(agent_id, is_active=False)
            return OperationResult(
                success=True,
                message="Agent disabled.",
                correlation_id=str(ctx.correlation_id),
                agent=agent_to_graphql(updated),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Validate a workflow DAG definition.")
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
            detail = map_exception_to_error_detail(exc, correlation_id=ctx.correlation_id)
            return WorkflowValidationResultType(
                valid=False,
                ordered_step_ids=[],
                waves=[],
                errors=[detail],
            )

    @strawberry.mutation(description="Validate and persist a new workflow definition.")
    async def create_workflow(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: CreateWorkflowInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            definition = build_workflow_definition_from_input(input.definition)
            WorkflowValidator().validate(definition)

            config = {
                "steps": [s.model_dump(mode="json") for s in definition.steps],
                "limits": definition.limits.model_dump(mode="json"),
                "agents": [a.model_dump(mode="json") for a in definition.agents],
            }
            _reject_sensitive_config(config)

            session = ctx.require_session()
            referenced_agent_ids = [a.agent_id for a in definition.agents] + [
                s.agent_id for s in definition.steps
            ]
            wf = await WorkflowService(session).create_workflow(
                name=input.name.strip(),
                description=input.description,
                status=input.status,
                configuration=config,
                referenced_agent_ids=referenced_agent_ids,
            )
            return OperationResult(
                success=True,
                message="Workflow created.",
                correlation_id=str(ctx.correlation_id),
                workflow=workflow_to_graphql(wf),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Validate and update an existing workflow.")
    async def update_workflow(
        self,
        info: Info[NeurogridGraphQLContext, None],
        id: str,
        input: UpdateWorkflowInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            workflow_id = parse_uuid(id, "id")
            session = ctx.require_session()
            service = WorkflowService(session)
            existing = await service.get_workflow(workflow_id)

            fields: Dict[str, Any] = {}
            if input.name is not None:
                fields["name"] = input.name.strip()
            if input.description is not None:
                fields["description"] = input.description
            if input.status is not None:
                fields["status"] = input.status
            referenced_agent_ids = None
            if input.definition is not None:
                definition = build_workflow_definition_from_input(
                    input.definition, fallback_workflow_id=existing.id
                )
                WorkflowValidator().validate(definition)
                config = {
                    "steps": [s.model_dump(mode="json") for s in definition.steps],
                    "limits": definition.limits.model_dump(mode="json"),
                    "agents": [a.model_dump(mode="json") for a in definition.agents],
                }
                _reject_sensitive_config(config)
                fields["configuration"] = config
                referenced_agent_ids = [a.agent_id for a in definition.agents] + [
                    s.agent_id for s in definition.steps
                ]

            updated = await service.update_workflow(
                workflow_id,
                referenced_agent_ids=referenced_agent_ids,
                **fields,
            )
            return OperationResult(
                success=True,
                message="Workflow updated.",
                correlation_id=str(ctx.correlation_id),
                workflow=workflow_to_graphql(updated),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(
        description="Plan and start a workflow execution via transactional outbox."
    )
    async def start_workflow(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: StartWorkflowInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            workflow_id = parse_uuid(input.workflow_id, "workflowId")
            corr_id = (
                parse_uuid(input.correlation_id, "correlationId")
                if input.correlation_id
                else ctx.correlation_id
            )
            session = ctx.require_session()
            wf = await WorkflowService(session).get_workflow(workflow_id)

            raw_steps = (wf.configuration or {}).get("steps", [])
            step_agent_ids = {
                parse_uuid(str(s["agent_id"]), "agent_id")
                for s in raw_steps
                if isinstance(s, dict) and s.get("agent_id")
            }
            if not step_agent_ids:
                raise WorkflowValidationError(
                    "Workflow configuration contains no valid agent references."
                )

            stmt = select(Agent).where(Agent.id.in_(list(step_agent_ids)))
            agents = list((await session.execute(stmt)).scalars().all())
            definition = workflow_definition_from_model(wf, agents)

            task_repo = TaskRepository(session)
            task = await task_repo.create(
                id=uuid.uuid4(),
                title=input.task_title.strip(),
                description=input.task_description,
                status="pending",
                priority=input.priority,
            )
            plan = WorkflowPlanner().build_execution_plan(
                definition, task_id=task.id, correlation_id=corr_id
            )
            await ctx.coordinator.start_plan(plan, session)
            await session.commit()

            return OperationResult(
                success=True,
                message="Workflow started and root steps enqueued via outbox.",
                correlation_id=str(corr_id),
                workflow=workflow_to_graphql(wf),
                task=task_to_graphql(task),
                execution_plan=execution_plan_to_graphql(plan),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Cancel a running or pending task.")
    async def cancel_task(
        self, info: Info[NeurogridGraphQLContext, None], id: str
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            task_id = parse_uuid(id, "id")
            session = ctx.require_session()
            task_repo = TaskRepository(session)
            task = await task_repo.get_by_id(task_id)
            if task is None:
                raise NotFoundError("Task not found", details={"task_id": str(task_id)})

            cancelled_count = await ctx.coordinator.cancel_task(task_id, session)
            await session.commit()
            refreshed = await task_repo.get_by_id(task_id)
            return OperationResult(
                success=True,
                message=f"Task cancelled ({cancelled_count} active executions cancelled).",
                correlation_id=str(ctx.correlation_id),
                task=task_to_graphql(refreshed or task),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Idempotently submit a structured agent finding.")
    async def submit_finding(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: SubmitFindingInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            task_id = parse_uuid(input.task_id, "taskId")
            execution_id = parse_uuid(input.execution_id, "executionId")
            agent_id = parse_uuid(input.agent_id, "agentId")
            corr_id = (
                parse_uuid(input.correlation_id, "correlationId")
                if input.correlation_id
                else ctx.correlation_id
            )
            finding_id = (
                parse_uuid(input.finding_id, "findingId")
                if input.finding_id
                else uuid.uuid4()
            )

            evidence_refs = [
                EvidenceReference(
                    source_type=e.source_type,
                    source_ref=e.source_ref,
                    excerpt=e.excerpt,
                    verification_status=e.verification_status,  # type: ignore[arg-type]
                    provenance=e.provenance,
                )
                for e in input.evidence_refs
            ]
            claims = [
                Claim(
                    statement=c.statement,
                    subject_key=c.subject_key,
                    polarity=c.polarity,  # type: ignore[arg-type]
                    evidence_ids=[parse_uuid(eid, "evidenceIds") for eid in c.evidence_ids],
                    confidence=c.confidence,
                )
                for c in input.claims
            ]
            finding = AgentFinding(
                finding_id=finding_id,
                task_id=task_id,
                execution_id=execution_id,
                agent_id=agent_id,
                correlation_id=corr_id,
                conclusion=input.conclusion,
                claims=claims,
                evidence_refs=evidence_refs,
                confidence=input.confidence,
                limitations=list(input.limitations),
                assumptions=list(input.assumptions),
                uncertainty=input.uncertainty,
                revision_number=input.revision_number,
            )

            session = ctx.require_session()
            recorded = await ctx.collaboration_service.record_finding(finding, session)
            await session.commit()
            return OperationResult(
                success=True,
                message=(
                    "Finding recorded."
                    if recorded
                    else "Duplicate finding ignored (idempotent)."
                ),
                correlation_id=str(corr_id),
                finding=finding_to_graphql(finding),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(description="Peer-review a recorded agent finding.")
    async def review_finding(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: ReviewFindingInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            task_id = parse_uuid(input.task_id, "taskId")
            execution_id = parse_uuid(input.execution_id, "executionId")
            finding_id = parse_uuid(input.finding_id, "findingId")
            reviewer_id = parse_uuid(input.reviewer_agent_id, "reviewerAgentId")

            session = ctx.require_session()
            all_findings = await ctx.collaboration_service.list_shared_findings(
                task_id, session
            )
            target = next((f for f in all_findings if f.finding_id == finding_id), None)
            if target is None:
                raise NotFoundError(
                    "Finding not found", details={"finding_id": str(finding_id)}
                )

            review = ctx.collaboration_service.review_finding(
                target,
                reviewer_agent_id=reviewer_id,
                all_findings=all_findings,
                allow_self_review=input.allow_self_review,
                comments=input.comments,
            )

            exec_repo = ExecutionRepository(session)
            ex = await exec_repo.get_by_id(execution_id)
            if ex is None:
                raise NotFoundError(
                    "Execution not found", details={"execution_id": str(execution_id)}
                )

            output_data = dict(ex.output_data or {})
            ledger = list(output_data.get("reviews_ledger", []))
            ledger.append(review.model_dump(mode="json"))
            output_data["reviews_ledger"] = ledger
            await exec_repo.update(ex, output_data=output_data)
            await session.commit()

            return OperationResult(
                success=True,
                message="Finding reviewed.",
                correlation_id=str(target.correlation_id),
                review=review_to_graphql(review),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)

    @strawberry.mutation(
        description="Request a bounded revision for a finding via the outbox/coordinator."
    )
    async def request_revision(
        self,
        info: Info[NeurogridGraphQLContext, None],
        input: RequestRevisionInput,
    ) -> OperationResult:
        ctx = info.context
        try:
            ctx.require_authorized()
            task_id = parse_uuid(input.task_id, "taskId")
            parse_uuid(input.execution_id, "executionId")
            finding_id = parse_uuid(input.finding_id, "findingId")
            reviewer_id = parse_uuid(input.reviewer_agent_id, "reviewerAgentId")

            session = ctx.require_session()
            all_findings = await ctx.collaboration_service.list_shared_findings(
                task_id, session
            )
            target = next((f for f in all_findings if f.finding_id == finding_id), None)
            if target is None:
                raise NotFoundError(
                    "Finding not found", details={"finding_id": str(finding_id)}
                )

            review = ctx.collaboration_service.review_finding(
                target,
                reviewer_agent_id=reviewer_id,
                all_findings=all_findings,
                allow_self_review=input.allow_self_review,
                comments=input.comments,
            )
            revision = await ctx.collaboration_service.route_revision_request(
                finding=target,
                review=review,
                attempt_number=input.attempt_number,
                session=session,
            )
            await session.commit()

            return OperationResult(
                success=True,
                message="Revision request routed via transactional outbox.",
                correlation_id=str(target.correlation_id),
                revision_request=revision_to_graphql(revision),
            )
        except Exception as exc:
            if ctx.session is not None:
                await ctx.session.rollback()
            return _failure_result(exc, correlation_id=ctx.correlation_id)
