"""Transactional outbox relay service publishing pending events to Kafka."""

import asyncio
import json
import logging
from typing import Callable

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.kafka import KafkaProducerManager
from app.repositories.outbox_repository import OutboxRepository

logger = logging.getLogger("neurogrid.outbox_relay")


class OutboxRelayService:
    """Polls outbox_events and publishes pending records to Kafka."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        producer: KafkaProducerManager,
        settings: Settings,
    ) -> None:
        self._session_factory = session_factory
        self._producer = producer
        self._settings = settings

    async def relay_once(self) -> int:
        """Claim and publish one bounded batch of pending outbox events."""
        published_count = 0
        async with self._session_factory() as session:
            repo = OutboxRepository(session)
            batch = await repo.claim_pending_batch(
                limit=self._settings.KAFKA_OUTBOX_BATCH_SIZE
            )
            if not batch:
                await session.commit()
                return 0

            for event in batch:
                try:
                    encoded = json.dumps(event.payload, default=str).encode("utf-8")
                    await self._producer.publish(
                        event.topic,
                        value=encoded,
                        key=event.partition_key,
                    )
                    await repo.mark_published(event)
                    published_count += 1
                except Exception as exc:
                    logger.warning(
                        "Outbox event %s publish failed (%s)",
                        event.id,
                        type(exc).__name__,
                    )
                    await repo.mark_retry_or_failed(
                        event,
                        error_message=type(exc).__name__,
                        max_attempts=self._settings.KAFKA_MAX_RETRIES,
                        backoff_base_seconds=self._settings.KAFKA_RETRY_BACKOFF_BASE_SECONDS,
                    )

            await session.commit()
        return published_count

    async def run_loop(
        self,
        stop_event: asyncio.Event,
        *,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        """Continuously relay pending outbox events until stop_event is set."""
        poll_interval = self._settings.KAFKA_OUTBOX_POLL_INTERVAL_SECONDS
        while not stop_event.is_set():
            try:
                count = await self.relay_once()
                if count > 0:
                    continue
            except Exception as exc:
                logger.warning("Outbox relay iteration failed (%s)", type(exc).__name__)
                if on_error is not None:
                    on_error(exc)

            try:
                await asyncio.wait_for(stop_event.wait(), timeout=poll_interval)
            except asyncio.TimeoutError:
                continue
