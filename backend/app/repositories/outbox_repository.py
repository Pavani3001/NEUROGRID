"""Repositories for transactional outbox and consumer deduplication."""

import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Sequence

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent, ProcessedEvent


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


class OutboxRepository:
    """Persistence operations for outbox_events."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def enqueue(
        self,
        *,
        aggregate_type: str,
        aggregate_id: uuid.UUID,
        event_type: str,
        schema_version: str,
        topic: str,
        partition_key: str,
        payload: Dict[str, Any],
        available_at: datetime | None = None,
    ) -> OutboxEvent:
        """Stage an outbox event in the active transaction without committing."""
        event = OutboxEvent(
            aggregate_type=aggregate_type,
            aggregate_id=aggregate_id,
            event_type=event_type,
            schema_version=schema_version,
            topic=topic,
            partition_key=partition_key,
            payload=payload,
            status="pending",
            attempts=0,
            available_at=available_at or _utcnow(),
        )
        self.session.add(event)
        await self.session.flush()
        await self.session.refresh(event)
        return event

    async def claim_pending_batch(self, limit: int = 50) -> Sequence[OutboxEvent]:
        """Claim a batch of ready outbox events using FOR UPDATE SKIP LOCKED."""
        now = _utcnow()
        stmt = (
            select(OutboxEvent)
            .where(OutboxEvent.status == "pending")
            .where(OutboxEvent.available_at <= now)
            .order_by(OutboxEvent.created_at.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        result = await self.session.execute(stmt)
        return result.scalars().all()

    async def mark_published(self, event: OutboxEvent) -> None:
        """Mark an outbox event as successfully published."""
        event.status = "published"
        event.published_at = _utcnow()
        event.last_error = None
        await self.session.flush()

    async def mark_retry_or_failed(
        self,
        event: OutboxEvent,
        *,
        error_message: str,
        max_attempts: int = 5,
        backoff_base_seconds: float = 5.0,
    ) -> None:
        """Increment retry counter or mark failed when attempts are exhausted."""
        event.attempts += 1
        event.last_error = error_message[:500]
        if event.attempts >= max_attempts:
            event.status = "failed"
        else:
            delay = backoff_base_seconds * (2 ** (event.attempts - 1))
            event.available_at = _utcnow() + timedelta(seconds=delay)
        await self.session.flush()


class ProcessedEventRepository:
    """Idempotency ledger for Kafka consumer groups."""

    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def mark_processed_if_new(
        self, event_id: uuid.UUID, consumer_group: str
    ) -> bool:
        """Insert (event_id, consumer_group) atomically; return False if duplicate."""
        stmt = (
            pg_insert(ProcessedEvent)
            .values(
                event_id=event_id,
                consumer_group=consumer_group,
                processed_at=_utcnow(),
            )
            .on_conflict_do_nothing(
                index_elements=["event_id", "consumer_group"]
            )
        )
        result = await self.session.execute(stmt)
        return (result.rowcount or 0) > 0
