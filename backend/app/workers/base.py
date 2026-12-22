"""Base asynchronous Kafka worker with manual commits, deduplication, and DLQ."""

import asyncio
import logging
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Sequence

from aiokafka import OffsetAndMetadata, TopicPartition
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.kafka import KafkaProducerManager, create_kafka_consumer
from app.events import (
    EVENTS_DLQ_TOPIC,
    EVENTS_RETRY_TOPIC,
    EventEnvelope,
    deserialize_event,
)
from app.repositories.outbox_repository import ProcessedEventRepository
from app.workers.retry import (
    DeadLetterEnvelope,
    NonRetryableError,
    RetryEnvelope,
    next_retry_timestamp,
)

logger = logging.getLogger("neurogrid.worker")


class BaseKafkaWorker(ABC):
    """Base class for manual-commit, idempotent Kafka consumer workers."""

    def __init__(
        self,
        *,
        topics: Sequence[str],
        group_id: str,
        session_factory: async_sessionmaker[AsyncSession],
        producer: KafkaProducerManager,
        settings: Settings,
    ) -> None:
        self.topics = list(topics)
        self.group_id = group_id
        self.session_factory = session_factory
        self.producer = producer
        self.settings = settings
        self._consumer: Any = None
        self._in_flight: Optional[asyncio.Task[Any]] = None

    @abstractmethod
    async def handle_event(
        self, event: EventEnvelope[Any], session: AsyncSession
    ) -> None:
        """Process a validated, deduplicated event inside an active DB session."""

    async def process_raw_message(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        key: Optional[bytes],
        value: bytes,
    ) -> None:
        """Validate, deduplicate, process, and route failures to retry or DLQ."""
        partition_key = key.decode("utf-8", errors="replace") if key else None
        try:
            event = deserialize_event(value)
        except Exception as exc:
            logger.warning(
                "Malformed event on %s[%s]@%s routed to DLQ (%s)",
                topic,
                partition,
                offset,
                type(exc).__name__,
            )
            await self._publish_dlq(
                original_topic=topic,
                partition=partition,
                offset=offset,
                partition_key=partition_key,
                error_class=type(exc).__name__,
                error_message="Event validation failed",
                raw_payload=value,
            )
            return

        try:
            async with self.session_factory() as session:
                dedup_repo = ProcessedEventRepository(session)
                is_new = await dedup_repo.mark_processed_if_new(
                    event.event_id, self.group_id
                )
                if not is_new:
                    await session.rollback()
                    logger.info(
                        "Skipping duplicate event %s for group %s",
                        event.event_id,
                        self.group_id,
                    )
                    return

                await self.handle_event(event, session)
                await session.commit()
        except NonRetryableError as exc:
            logger.warning(
                "Non-retryable failure in worker=%s for event=%s type=%s at %s[%s]@%s: %s",
                self.group_id,
                event.event_id,
                event.event_type,
                topic,
                partition,
                offset,
                str(exc)[:200],
            )
            await self._publish_dlq(
                original_topic=topic,
                partition=partition,
                offset=offset,
                partition_key=partition_key or str(event.task_id),
                error_class=type(exc).__name__,
                error_message=str(exc),
                raw_payload=value,
            )
        except Exception as exc:
            if event.attempt >= self.settings.KAFKA_MAX_RETRIES:
                logger.warning(
                    "Max retries (%s) reached for event %s; routing to DLQ",
                    self.settings.KAFKA_MAX_RETRIES,
                    event.event_id,
                )
                await self._publish_dlq(
                    original_topic=topic,
                    partition=partition,
                    offset=offset,
                    partition_key=partition_key or str(event.task_id),
                    error_class=type(exc).__name__,
                    error_message="Max retry attempts exceeded",
                    raw_payload=value,
                )
            else:
                next_attempt = event.attempt + 1
                next_at = next_retry_timestamp(
                    event.attempt,
                    base_seconds=self.settings.KAFKA_RETRY_BACKOFF_BASE_SECONDS,
                )
                updated_event = event.model_copy(update={"attempt": next_attempt})
                retry_env = RetryEnvelope.from_raw(
                    target_topic=topic,
                    partition_key=partition_key or str(event.task_id),
                    attempt=next_attempt,
                    next_attempt_at=next_at,
                    error_class=type(exc).__name__,
                    error_message=type(exc).__name__,
                    raw_payload=updated_event.model_dump_json().encode("utf-8"),
                )
                await self.producer.publish(
                    self.settings.kafka_topic(EVENTS_RETRY_TOPIC),
                    value=retry_env.model_dump_json().encode("utf-8"),
                    key=retry_env.partition_key,
                )

    async def _publish_dlq(
        self,
        *,
        original_topic: str,
        partition: Optional[int],
        offset: Optional[int],
        partition_key: Optional[str],
        error_class: str,
        error_message: str,
        raw_payload: bytes,
    ) -> None:
        dlq = DeadLetterEnvelope.from_raw(
            original_topic=original_topic,
            partition=partition,
            offset=offset,
            partition_key=partition_key,
            error_class=error_class,
            error_message=error_message,
            raw_payload=raw_payload,
        )
        await self.producer.publish(
            self.settings.kafka_topic(EVENTS_DLQ_TOPIC),
            value=dlq.model_dump_json().encode("utf-8"),
            key=partition_key,
        )

    async def run(self, stop_event: asyncio.Event) -> None:
        """Consume messages with manual commits until stop_event is set."""
        self._consumer = create_kafka_consumer(
            self.topics, self.group_id, self.settings
        )
        await self._consumer.start()
        logger.info(
            "Worker %s started on topics %s", self.group_id, self.topics
        )
        try:
            while not stop_event.is_set():
                records = await self._consumer.getmany(timeout_ms=1000, max_records=10)
                for _tp, messages in records.items():
                    for msg in messages:
                        if stop_event.is_set():
                            break
                        self._in_flight = asyncio.create_task(
                            self.process_raw_message(
                                topic=msg.topic,
                                partition=msg.partition,
                                offset=msg.offset,
                                key=msg.key,
                                value=msg.value,
                            )
                        )
                        await self._in_flight
                        self._in_flight = None
                        tp = TopicPartition(msg.topic, msg.partition)
                        await self._consumer.commit(
                            {tp: OffsetAndMetadata(msg.offset + 1, "")}
                        )
        finally:
            if self._in_flight is not None and not self._in_flight.done():
                try:
                    await asyncio.wait_for(
                        self._in_flight,
                        timeout=self.settings.KAFKA_WORKER_SHUTDOWN_TIMEOUT_SECONDS,
                    )
                except asyncio.TimeoutError:
                    self._in_flight.cancel()
            await self._consumer.stop()
            self._consumer = None
            logger.info("Worker %s stopped", self.group_id)


class RetrySchedulerWorker:
    """Schedules delayed retries from events.retry without blocking consumer polling."""

    def __init__(
        self,
        *,
        producer: KafkaProducerManager,
        settings: Settings,
        group_id: str = "neurogrid-retry-scheduler",
    ) -> None:
        self.producer = producer
        self.settings = settings
        self.group_id = group_id
        self._consumer: Any = None
        self._paused_partitions: Dict[TopicPartition, datetime] = {}

    async def process_retry_record(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        raw_value: bytes,
    ) -> bool:
        """Process a retry record without sleeping.

        Returns True when the record was republished or moved to DLQ (safe to commit).
        Returns False when next_attempt_at is still in the future (caller must seek+pause).
        """
        tp = TopicPartition(topic, partition)
        try:
            retry_env = RetryEnvelope.model_validate_json(raw_value.decode("utf-8"))
        except Exception as exc:
            dlq = DeadLetterEnvelope.from_raw(
                original_topic=topic,
                partition=partition,
                offset=offset,
                partition_key=None,
                error_class=type(exc).__name__,
                error_message="Malformed retry envelope",
                raw_payload=raw_value,
            )
            await self.producer.publish(
                self.settings.kafka_topic(EVENTS_DLQ_TOPIC),
                value=dlq.model_dump_json().encode("utf-8"),
            )
            return True

        if retry_env.attempt > self.settings.KAFKA_MAX_RETRIES:
            dlq = DeadLetterEnvelope.from_raw(
                original_topic=retry_env.target_topic,
                partition=partition,
                offset=offset,
                partition_key=retry_env.partition_key,
                error_class="MaxRetriesExceeded",
                error_message="Retry envelope exceeded KAFKA_MAX_RETRIES",
                raw_payload=retry_env.decode_payload(),
            )
            await self.producer.publish(
                self.settings.kafka_topic(EVENTS_DLQ_TOPIC),
                value=dlq.model_dump_json().encode("utf-8"),
                key=retry_env.partition_key,
            )
            return True

        now = datetime.now(timezone.utc)
        if retry_env.next_attempt_at > now:
            self._paused_partitions[tp] = retry_env.next_attempt_at
            return False

        await self.producer.publish(
            retry_env.target_topic,
            value=retry_env.decode_payload(),
            key=retry_env.partition_key,
        )
        return True

    def _resume_due_partitions(self) -> None:
        """Resume any paused partitions whose scheduled retry time has arrived."""
        if not self._paused_partitions or self._consumer is None:
            return
        now = datetime.now(timezone.utc)
        due = [tp for tp, ready_at in self._paused_partitions.items() if now >= ready_at]
        if due:
            self._consumer.resume(*due)
            for tp in due:
                self._paused_partitions.pop(tp, None)

    async def poll_once(self, stop_event: Optional[asyncio.Event] = None) -> None:
        """Execute a single non-blocking poll/resume/dispatch cycle."""
        self._resume_due_partitions()
        records = await self._consumer.getmany(timeout_ms=500, max_records=5)
        for _tp, messages in records.items():
            for msg in messages:
                if stop_event is not None and stop_event.is_set():
                    break
                tp = TopicPartition(msg.topic, msg.partition)
                ready = await self.process_retry_record(
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                    raw_value=msg.value,
                )
                if ready:
                    await self._consumer.commit(
                        {tp: OffsetAndMetadata(msg.offset + 1, "")}
                    )
                else:
                    self._consumer.seek(tp, msg.offset)
                    self._consumer.pause(tp)
                    break

    async def run(self, stop_event: asyncio.Event) -> None:
        """Consume delayed retry messages until stop_event is set."""
        retry_topic = self.settings.kafka_topic(EVENTS_RETRY_TOPIC)
        self._consumer = create_kafka_consumer(
            [retry_topic], self.group_id, self.settings
        )
        await self._consumer.start()
        try:
            while not stop_event.is_set():
                await self.poll_once(stop_event)
        finally:
            self._paused_partitions.clear()
            await self._consumer.stop()
            self._consumer = None
