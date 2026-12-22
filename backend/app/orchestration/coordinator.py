"""Multi-agent workflow execution coordinator backed by Neon, Outbox, and Redis."""

import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.events import (
    AGENT_EXECUTIONS_TOPIC,
    TASK_EVENTS_TOPIC,
    TASK_RESULTS_TOPIC,
    AgentTaskAssignedPayload,
    EventEnvelope,
    TaskCompletedPayload,
    TaskDispatchedPayload,
    TaskFailedPayload,
    TaskProgressUpdatedPayload,
)
from app.models.execution import AgentExecution
from app.orchestration.schemas import ExecutionPlan, WorkflowValidationError
from app.orchestration.service import prepare_execution_records
from app.repositories.agent_repository import AgentRepository
from app.repositories.execution_repository import ExecutionRepository
from app.repositories.outbox_repository import OutboxRepository
from app.repositories.task_repository import TaskRepository
from app.repositories.workflow_repository import WorkflowRepository
from app.services.redis_lock_service import RedisLockService
from app.services.redis_pubsub_service import PubSubEvent, RedisPubSubService
from app.services.redis_state_service import (
    ExecutionStateRecord,
    RedisStateService,
    TaskStateRecord,
)

logger = logging.getLogger("neurogrid.workflow_coordinator")


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class WorkflowCoordinator:
    """Coordinates DAG step dispatch, dependency unblocking, and failure propagation."""

    def __init__(
        self,
        settings: Settings,
        *,
        state_service: Optional[RedisStateService] = None,
        lock_service: Optional[RedisLockService] = None,
        pubsub_service: Optional[RedisPubSubService] = None,
    ) -> None:
        self._settings = settings
        self._state_service = state_service
        self._lock_service = lock_service
        self._pubsub_service = pubsub_service

    async def _acquire_lock(self, lock_name: str) -> Optional[str]:
        if self._lock_service is None:
            return None
        try:
            return await self._lock_service.acquire(lock_name, ttl_seconds=30.0)
        except Exception as exc:
            logger.warning("Redis lock acquire degraded (%s)", type(exc).__name__)
            return None

    async def _release_lock(self, lock_name: str, token: Optional[str]) -> None:
        if self._lock_service is None or token is None:
            return
        try:
            await self._lock_service.release(lock_name, token)
        except Exception as exc:
            logger.warning("Redis lock release degraded (%s)", type(exc).__name__)

    async def _sync_redis_task_state(
        self,
        *,
        task_id: uuid.UUID,
        status: str,
        stage: str,
        progress: float,
        correlation_id: Optional[uuid.UUID] = None,
    ) -> None:
        if self._state_service is not None:
            try:
                await self._state_service.set_task_state(
                    TaskStateRecord(
                        task_id=task_id,
                        status=status,
                        stage=stage,
                        progress=progress,
                    )
                )
            except Exception as exc:
                logger.warning("Redis state update degraded (%s)", type(exc).__name__)
        if self._pubsub_service is not None:
            try:
                await self._pubsub_service.publish(
                    f"task:{task_id}",
                    PubSubEvent(
                        event_type="task.progress.updated",
                        task_id=task_id,
                        correlation_id=correlation_id or uuid.uuid4(),
                        source="neurogrid-coordinator",
                        payload={"status": status, "stage": stage, "progress": progress},
                    ),
                )
            except Exception as exc:
                logger.warning("Redis pubsub degraded (%s)", type(exc).__name__)

    async def _sync_redis_execution_state(
        self,
        *,
        execution: AgentExecution,
        stage: str,
        progress: float,
    ) -> None:
        if self._state_service is None:
            return
        try:
            await self._state_service.set_execution_state(
                ExecutionStateRecord(
                    task_id=execution.task_id,
                    execution_id=execution.id,
                    status=execution.status,
                    stage=stage,
                    progress=progress,
                )
            )
        except Exception as exc:
            logger.warning("Redis execution state degraded (%s)", type(exc).__name__)

    async def _enqueue_assignment(
        self,
        *,
        execution: AgentExecution,
        agent_repo: AgentRepository,
        outbox_repo: OutboxRepository,
        correlation_id: uuid.UUID,
        task_title: str,
    ) -> None:
        agent = await agent_repo.get_by_id(execution.agent_id)
        agent_name = agent.name if agent else str(execution.agent_id)
        agent_role = agent.role if agent else "worker"
        model_provider = agent.model_provider if agent else "openai"
        model_name = agent.model_name if agent else self._settings.LLM_MODEL

        input_data = dict(execution.input_data or {})
        input_data["dispatched"] = True
        input_data["task_title"] = task_title
        execution.input_data = input_data

        assigned = EventEnvelope[AgentTaskAssignedPayload](
            event_type="agent.task.assigned",
            task_id=execution.task_id,
            execution_id=execution.id,
            correlation_id=correlation_id,
            source="neurogrid-coordinator",
            payload=AgentTaskAssignedPayload(
                agent_id=execution.agent_id,
                agent_name=agent_name,
                agent_role=agent_role,
                model_provider=model_provider,
                model_name=model_name,
                input_data=input_data,
            ),
        )
        await outbox_repo.enqueue(
            aggregate_type="agent_execution",
            aggregate_id=execution.id,
            event_type=assigned.event_type,
            schema_version=assigned.schema_version,
            topic=self._settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
            partition_key=str(execution.task_id),
            payload=assigned.model_dump(mode="json"),
        )

    async def start_plan(
        self, plan: ExecutionPlan, session: AsyncSession
    ) -> List[AgentExecution]:
        """Persist planned executions and dispatch root steps via transactional outbox."""
        lock_name = f"workflow:dispatch:{plan.task_id}"
        token = await self._acquire_lock(lock_name)
        try:
            task_repo = TaskRepository(session)
            exec_repo = ExecutionRepository(session)
            agent_repo = AgentRepository(session)
            outbox_repo = OutboxRepository(session)

            # Prevent duplicate dispatch if executions already exist for this task
            existing = await exec_repo.list_by_task(plan.task_id)
            if existing:
                return list(existing)

            task = await task_repo.get_by_id(plan.task_id)
            task_title = task.title if task else f"Workflow {plan.workflow_id}"
            if task is not None:
                await task_repo.update(task, status="running")

            records = await prepare_execution_records(plan, execution_repo=exec_repo)
            dispatched_ids: List[uuid.UUID] = []

            for rec in records:
                deps = list((rec.input_data or {}).get("depends_on", []))
                if not deps and len(dispatched_ids) < plan.max_concurrency:
                    await self._enqueue_assignment(
                        execution=rec,
                        agent_repo=agent_repo,
                        outbox_repo=outbox_repo,
                        correlation_id=plan.correlation_id,
                        task_title=task_title,
                    )
                    dispatched_ids.append(rec.id)

            dispatched_env = EventEnvelope[TaskDispatchedPayload](
                event_type="task.dispatched",
                task_id=plan.task_id,
                correlation_id=plan.correlation_id,
                source="neurogrid-coordinator",
                payload=TaskDispatchedPayload(
                    workflow_id=plan.workflow_id,
                    execution_ids=dispatched_ids,
                ),
            )
            await outbox_repo.enqueue(
                aggregate_type="task",
                aggregate_id=plan.task_id,
                event_type=dispatched_env.event_type,
                schema_version=dispatched_env.schema_version,
                topic=self._settings.kafka_topic(TASK_EVENTS_TOPIC),
                partition_key=str(plan.task_id),
                payload=dispatched_env.model_dump(mode="json"),
            )

            await session.flush()
            await self._sync_redis_task_state(
                task_id=plan.task_id,
                status="running",
                stage="dispatched",
                progress=0.0,
                correlation_id=plan.correlation_id,
            )
            return records
        finally:
            await self._release_lock(lock_name, token)

    async def _resolve_max_concurrency(
        self,
        *,
        explicit: Optional[int],
        target: AgentExecution,
        session: AsyncSession,
    ) -> int:
        if explicit is not None:
            if explicit < 1:
                raise WorkflowValidationError("max_concurrency must be >= 1.")
            return explicit

        raw_from_input = (target.input_data or {}).get("max_concurrency")
        if isinstance(raw_from_input, int) and raw_from_input >= 1:
            return raw_from_input

        if target.workflow_id is not None:
            wf = await WorkflowRepository(session).get_by_id(target.workflow_id)
            if wf is not None:
                limits = (wf.configuration or {}).get("limits", {})
                raw_from_wf = limits.get("max_concurrency") if isinstance(limits, dict) else None
                if isinstance(raw_from_wf, int) and raw_from_wf >= 1:
                    return raw_from_wf

        raise WorkflowValidationError(
            f"Cannot determine configured max_concurrency for task '{target.task_id}'."
        )

    async def on_execution_completed(
        self,
        *,
        task_id: uuid.UUID,
        execution_id: uuid.UUID,
        correlation_id: uuid.UUID,
        output_data: Dict[str, Any],
        session: AsyncSession,
        max_concurrency: Optional[int] = None,
    ) -> List[uuid.UUID]:
        """Mark execution completed, unblock ready downstream steps, or finalize task."""
        lock_name = f"workflow:step:{task_id}"
        token = await self._acquire_lock(lock_name)
        try:
            task_repo = TaskRepository(session)
            exec_repo = ExecutionRepository(session)
            agent_repo = AgentRepository(session)
            outbox_repo = OutboxRepository(session)

            executions = list(await exec_repo.list_by_task(task_id))
            target = next((e for e in executions if e.id == execution_id), None)
            if target is None:
                return []

            # Idempotent guard: already coordinated by orchestrator
            target_meta = dict(target.input_data or {})
            if target_meta.get("orchestrator_completed"):
                return []

            resolved_max_concurrency = await self._resolve_max_concurrency(
                explicit=max_concurrency,
                target=target,
                session=session,
            )

            target_meta["orchestrator_completed"] = True
            update_fields: Dict[str, Any] = {"input_data": target_meta}
            if target.status != "completed":
                update_fields.update(
                    status="completed",
                    output_data=output_data,
                    completed_at=_utcnow(),
                )
            await exec_repo.update(target, **update_fields)
            await self._sync_redis_execution_state(
                execution=target, stage="completed", progress=100.0
            )

            task = await task_repo.get_by_id(task_id)
            task_title = task.title if task else str(task_id)

            completed_steps: Set[str] = {
                str((e.input_data or {}).get("step_id", ""))
                for e in executions
                if e.status == "completed"
            }
            active_count = sum(
                1
                for e in executions
                if e.status == "running"
                or (
                    e.status == "pending"
                    and bool((e.input_data or {}).get("dispatched"))
                )
            )

            newly_dispatched: List[uuid.UUID] = []
            for ex in executions:
                if ex.status != "pending":
                    continue
                meta = dict(ex.input_data or {})
                if meta.get("dispatched"):
                    continue
                deps = [str(d) for d in meta.get("depends_on", [])]
                if all(d in completed_steps for d in deps):
                    if active_count + len(newly_dispatched) < resolved_max_concurrency:
                        await self._enqueue_assignment(
                            execution=ex,
                            agent_repo=agent_repo,
                            outbox_repo=outbox_repo,
                            correlation_id=correlation_id,
                            task_title=task_title,
                        )
                        newly_dispatched.append(ex.id)

            total = len(executions)
            done_count = sum(1 for e in executions if e.status == "completed")
            percent = round((done_count / total) * 100.0, 2) if total else 100.0

            progress_env = EventEnvelope[TaskProgressUpdatedPayload](
                event_type="task.progress.updated",
                task_id=task_id,
                correlation_id=correlation_id,
                source="neurogrid-coordinator",
                payload=TaskProgressUpdatedPayload(
                    completed_steps=done_count,
                    total_steps=max(1, total),
                    percent=percent,
                    status="completed" if done_count == total else "running",
                ),
            )
            await outbox_repo.enqueue(
                aggregate_type="task",
                aggregate_id=task_id,
                event_type=progress_env.event_type,
                schema_version=progress_env.schema_version,
                topic=self._settings.kafka_topic(TASK_EVENTS_TOPIC),
                partition_key=str(task_id),
                payload=progress_env.model_dump(mode="json"),
            )

            remaining = [
                e for e in executions if e.status in ("pending", "running")
            ]
            if not remaining:
                any_failed = any(e.status == "failed" for e in executions)
                final_status = "failed" if any_failed else "completed"
                completed_at = _utcnow()
                if task is not None:
                    await task_repo.update(
                        task, status=final_status, completed_at=completed_at
                    )
                if final_status == "completed":
                    done_env = EventEnvelope[TaskCompletedPayload](
                        event_type="task.completed",
                        task_id=task_id,
                        correlation_id=correlation_id,
                        source="neurogrid-coordinator",
                        payload=TaskCompletedPayload(
                            completed_at=completed_at,
                            total_executions=total,
                        ),
                    )
                    await outbox_repo.enqueue(
                        aggregate_type="task",
                        aggregate_id=task_id,
                        event_type=done_env.event_type,
                        schema_version=done_env.schema_version,
                        topic=self._settings.kafka_topic(TASK_RESULTS_TOPIC),
                        partition_key=str(task_id),
                        payload=done_env.model_dump(mode="json"),
                    )
                await self._sync_redis_task_state(
                    task_id=task_id,
                    status=final_status,
                    stage=final_status,
                    progress=percent,
                    correlation_id=correlation_id,
                )
            else:
                await self._sync_redis_task_state(
                    task_id=task_id,
                    status="running",
                    stage="executing",
                    progress=percent,
                    correlation_id=correlation_id,
                )

            await session.flush()
            return newly_dispatched
        finally:
            await self._release_lock(lock_name, token)

    async def on_execution_failed(
        self,
        *,
        task_id: uuid.UUID,
        execution_id: uuid.UUID,
        correlation_id: uuid.UUID,
        error_message: str,
        session: AsyncSession,
    ) -> List[uuid.UUID]:
        """Mark execution failed, cancel blocked downstream steps, and fail task if terminal."""
        lock_name = f"workflow:step:{task_id}"
        token = await self._acquire_lock(lock_name)
        try:
            task_repo = TaskRepository(session)
            exec_repo = ExecutionRepository(session)
            outbox_repo = OutboxRepository(session)

            executions = list(await exec_repo.list_by_task(task_id))
            target = next((e for e in executions if e.id == execution_id), None)
            if target is None or (target.input_data or {}).get("orchestrator_failed"):
                return []

            target_meta = dict(target.input_data or {})
            target_meta["orchestrator_failed"] = True
            fail_fields: Dict[str, Any] = {"input_data": target_meta}
            if target.status != "failed":
                fail_fields.update(
                    status="failed",
                    error_message=error_message[:500],
                    completed_at=_utcnow(),
                )
            await exec_repo.update(target, **fail_fields)
            await self._sync_redis_execution_state(
                execution=target, stage="failed", progress=0.0
            )

            failed_step_id = str((target.input_data or {}).get("step_id", ""))
            blocked_steps: Set[str] = {failed_step_id} if failed_step_id else set()
            blocked_ids: List[uuid.UUID] = []

            # Propagate blockage transitively across pending downstream steps
            changed = True
            while changed:
                changed = False
                for ex in executions:
                    if ex.status != "pending":
                        continue
                    deps = {str(d) for d in (ex.input_data or {}).get("depends_on", [])}
                    if deps & blocked_steps:
                        await exec_repo.update(
                            ex,
                            status="cancelled",
                            error_message=f"Blocked by failed dependency '{failed_step_id}'.",
                            completed_at=_utcnow(),
                        )
                        blocked_ids.append(ex.id)
                        step_id = str((ex.input_data or {}).get("step_id", ""))
                        if step_id:
                            blocked_steps.add(step_id)
                        changed = True

            remaining = [
                e for e in executions if e.status in ("pending", "running")
            ]
            if not remaining:
                task = await task_repo.get_by_id(task_id)
                if task is not None:
                    await task_repo.update(
                        task, status="failed", completed_at=_utcnow()
                    )
                fail_env = EventEnvelope[TaskFailedPayload](
                    event_type="task.failed",
                    task_id=task_id,
                    correlation_id=correlation_id,
                    source="neurogrid-coordinator",
                    payload=TaskFailedPayload(
                        error_message=error_message[:500],
                        failed_execution_id=execution_id,
                    ),
                )
                await outbox_repo.enqueue(
                    aggregate_type="task",
                    aggregate_id=task_id,
                    event_type=fail_env.event_type,
                    schema_version=fail_env.schema_version,
                    topic=self._settings.kafka_topic(TASK_RESULTS_TOPIC),
                    partition_key=str(task_id),
                    payload=fail_env.model_dump(mode="json"),
                )
                await self._sync_redis_task_state(
                    task_id=task_id,
                    status="failed",
                    stage="failed",
                    progress=0.0,
                    correlation_id=correlation_id,
                )

            await session.flush()
            return blocked_ids
        finally:
            await self._release_lock(lock_name, token)

    async def cancel_task(
        self, task_id: uuid.UUID, session: AsyncSession
    ) -> int:
        """Cancel a task and all non-terminal AgentExecution records."""
        task_repo = TaskRepository(session)
        exec_repo = ExecutionRepository(session)

        task = await task_repo.get_by_id(task_id)
        if task is not None and task.status not in ("completed", "failed", "cancelled"):
            await task_repo.update(task, status="cancelled", completed_at=_utcnow())

        cancelled_count = 0
        for ex in await exec_repo.list_by_task(task_id):
            if ex.status in ("pending", "running"):
                await exec_repo.update(
                    ex,
                    status="cancelled",
                    error_message="Workflow cancelled.",
                    completed_at=_utcnow(),
                )
                cancelled_count += 1

        await self._sync_redis_task_state(
            task_id=task_id,
            status="cancelled",
            stage="cancelled",
            progress=0.0,
        )
        await session.flush()
        return cancelled_count
