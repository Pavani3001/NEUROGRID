"""Strawberry GraphQL Subscriptions backed by best-effort Redis Pub/Sub."""

import logging
from typing import AsyncGenerator

import strawberry
from strawberry.types import Info

from app.graphql.context import NeurogridGraphQLContext
from app.graphql.errors import GraphQLServiceError
from app.graphql.scalars import parse_uuid, redact_sensitive_data
from app.graphql.types import (
    CollaborationUpdateEvent,
    ExecutionUpdateEvent,
    TaskUpdateEvent,
    WorkflowUpdateEvent,
)
from app.services.redis_pubsub_service import RedisPubSubService

logger = logging.getLogger("neurogrid.graphql.subscriptions")


def _build_pubsub_service(ctx: NeurogridGraphQLContext) -> RedisPubSubService:
    if (
        not ctx.settings.is_redis_configured
        or ctx.redis_manager is None
        or not ctx.redis_manager.is_started
    ):
        raise GraphQLServiceError(
            "Real-time subscriptions are unavailable because Redis is not connected.",
            code="redis_unavailable",
            correlation_id=ctx.correlation_id,
        )
    return RedisPubSubService(ctx.redis_manager, ctx.settings)


@strawberry.type
class Subscription:
    """Best-effort real-time GraphQL subscriptions via Redis Pub/Sub."""

    @strawberry.subscription(
        description="Subscribe to real-time updates for a task (best-effort Redis Pub/Sub)."
    )
    async def task_updates(
        self, info: Info[NeurogridGraphQLContext, None], task_id: str
    ) -> AsyncGenerator[TaskUpdateEvent, None]:
        ctx = info.context
        ctx.require_authorized()
        parsed_task_id = parse_uuid(task_id, "taskId")
        pubsub = _build_pubsub_service(ctx)
        channel = f"task:{parsed_task_id}"
        try:
            async for event in pubsub.subscribe(channel):
                if event.task_id != parsed_task_id:
                    continue
                yield TaskUpdateEvent(
                    event_id=str(event.event_id),
                    event_type=event.event_type,
                    task_id=str(event.task_id),
                    correlation_id=str(event.correlation_id),
                    timestamp=event.timestamp,
                    source=event.source,
                    payload=redact_sensitive_data(dict(event.payload)),
                )
        finally:
            await pubsub.close()

    @strawberry.subscription(
        description="Subscribe to real-time updates for an agent execution."
    )
    async def execution_updates(
        self, info: Info[NeurogridGraphQLContext, None], execution_id: str
    ) -> AsyncGenerator[ExecutionUpdateEvent, None]:
        ctx = info.context
        ctx.require_authorized()
        parsed_exec_id = parse_uuid(execution_id, "executionId")
        pubsub = _build_pubsub_service(ctx)
        channel = f"execution:{parsed_exec_id}"
        try:
            async for event in pubsub.subscribe(channel):
                if event.execution_id != parsed_exec_id:
                    continue
                yield ExecutionUpdateEvent(
                    event_id=str(event.event_id),
                    event_type=event.event_type,
                    task_id=str(event.task_id),
                    execution_id=str(event.execution_id)
                    if event.execution_id
                    else None,
                    correlation_id=str(event.correlation_id),
                    timestamp=event.timestamp,
                    source=event.source,
                    payload=redact_sensitive_data(dict(event.payload)),
                )
        finally:
            await pubsub.close()

    @strawberry.subscription(
        description="Subscribe to real-time updates for a workflow."
    )
    async def workflow_updates(
        self, info: Info[NeurogridGraphQLContext, None], workflow_id: str
    ) -> AsyncGenerator[WorkflowUpdateEvent, None]:
        ctx = info.context
        ctx.require_authorized()
        parsed_wf_id = parse_uuid(workflow_id, "workflowId")
        pubsub = _build_pubsub_service(ctx)
        channel = f"workflow:{parsed_wf_id}"
        try:
            async for event in pubsub.subscribe(channel):
                payload_wf_id = str(event.payload.get("workflow_id", ""))
                if payload_wf_id and payload_wf_id != str(parsed_wf_id):
                    continue
                yield WorkflowUpdateEvent(
                    event_id=str(event.event_id),
                    event_type=event.event_type,
                    workflow_id=str(parsed_wf_id),
                    task_id=str(event.task_id),
                    correlation_id=str(event.correlation_id),
                    timestamp=event.timestamp,
                    source=event.source,
                    payload=redact_sensitive_data(dict(event.payload)),
                )
        finally:
            await pubsub.close()

    @strawberry.subscription(
        description="Subscribe to real-time collaboration updates for a task."
    )
    async def collaboration_updates(
        self, info: Info[NeurogridGraphQLContext, None], task_id: str
    ) -> AsyncGenerator[CollaborationUpdateEvent, None]:
        ctx = info.context
        ctx.require_authorized()
        parsed_task_id = parse_uuid(task_id, "taskId")
        pubsub = _build_pubsub_service(ctx)
        channel = f"collaboration:{parsed_task_id}"
        try:
            async for event in pubsub.subscribe(channel):
                if event.task_id != parsed_task_id:
                    continue
                yield CollaborationUpdateEvent(
                    event_id=str(event.event_id),
                    event_type=event.event_type,
                    task_id=str(event.task_id),
                    execution_id=str(event.execution_id)
                    if event.execution_id
                    else None,
                    correlation_id=str(event.correlation_id),
                    timestamp=event.timestamp,
                    source=event.source,
                    payload=redact_sensitive_data(dict(event.payload)),
                )
        finally:
            await pubsub.close()
