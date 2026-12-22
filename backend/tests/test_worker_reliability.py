"""Regression tests for safe per-offset commits and non-blocking retry scheduling."""

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from aiokafka import OffsetAndMetadata, TopicPartition

from app.core.config import Settings
from app.core.kafka import KafkaProducerManager, KafkaPublishError
from app.events import EventEnvelope, TaskCreatedPayload, serialize_event
from app.workers.base import BaseKafkaWorker, RetrySchedulerWorker
from app.workers.retry import DeadLetterEnvelope, RetryEnvelope


class _RecordingWorker(BaseKafkaWorker):
    def __init__(self, fail_on_task_id=None, **kwargs):
        super().__init__(**kwargs)
        self.handled_task_ids = []
        self.fail_on_task_id = fail_on_task_id

    async def handle_event(self, event, session) -> None:
        if self.fail_on_task_id and event.task_id == self.fail_on_task_id:
            raise RuntimeError("transient db error")
        self.handled_task_ids.append(event.task_id)


def _make_record(topic: str, partition: int, offset: int, task_id=None) -> SimpleNamespace:
    tid = task_id or uuid.uuid4()
    env = EventEnvelope[TaskCreatedPayload](
        event_type="task.created",
        task_id=tid,
        source="reliability-test",
        payload=TaskCreatedPayload(title=f"Task {offset}", priority=5),
    )
    return SimpleNamespace(
        topic=topic,
        partition=partition,
        offset=offset,
        key=str(tid).encode("utf-8"),
        value=serialize_event(env),
        task_id=tid,
    )


def _mock_session_factory():
    mock_session = AsyncMock()
    mock_cm = AsyncMock()
    mock_cm.__aenter__.return_value = mock_session
    mock_cm.__aexit__.return_value = False
    return MagicMock(return_value=mock_cm)


@pytest.mark.asyncio
async def test_partial_batch_commits_only_first_message_when_second_fails() -> None:
    """When msg1 succeeds and msg2's retry/DLQ publish fails, only msg1's offset+1 is committed."""
    topic = "neurogrid.task.events"
    tp0 = TopicPartition(topic, 0)
    msg1 = _make_record(topic, 0, 10)
    msg2 = _make_record(topic, 0, 11)

    producer = AsyncMock(spec=KafkaProducerManager)
    producer.publish.side_effect = KafkaPublishError("broker unreachable")

    mock_consumer = AsyncMock()
    mock_consumer.getmany.return_value = {tp0: [msg1, msg2]}

    worker = _RecordingWorker(
        fail_on_task_id=msg2.task_id,
        topics=[topic],
        group_id="test-group",
        session_factory=_mock_session_factory(),
        producer=producer,
        settings=Settings(_env_file=None, KAFKA_MAX_RETRIES=3),
    )

    with (
        patch("app.workers.base.create_kafka_consumer", return_value=mock_consumer),
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            return_value=True,
        ),
    ):
        with pytest.raises(KafkaPublishError):
            await worker.run(asyncio.Event())

    # Only msg1 (offset 10 -> commit 11) was committed; msg2 (offset 11) was NOT committed.
    assert mock_consumer.commit.await_count == 1
    assert mock_consumer.commit.await_args_list[0].args[0] == {
        tp0: OffsetAndMetadata(11, "")
    }
    mock_consumer.stop.assert_awaited_once()


@pytest.mark.asyncio
async def test_multi_partition_poll_commits_each_partition_independently() -> None:
    """Messages from multiple partitions commit exact per-partition OffsetAndMetadata."""
    topic = "neurogrid.task.events"
    tp0 = TopicPartition(topic, 0)
    tp1 = TopicPartition(topic, 1)
    m0 = _make_record(topic, 0, 5)
    m1 = _make_record(topic, 1, 20)

    stop_event = asyncio.Event()
    mock_consumer = AsyncMock()
    mock_consumer.getmany.return_value = {tp0: [m0], tp1: [m1]}

    commit_calls = []

    async def _record_commit(offsets):
        commit_calls.append(offsets)
        if len(commit_calls) == 2:
            stop_event.set()

    mock_consumer.commit.side_effect = _record_commit

    worker = _RecordingWorker(
        topics=[topic],
        group_id="test-group",
        session_factory=_mock_session_factory(),
        producer=AsyncMock(spec=KafkaProducerManager),
        settings=Settings(_env_file=None),
    )

    with (
        patch("app.workers.base.create_kafka_consumer", return_value=mock_consumer),
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            return_value=True,
        ),
    ):
        await worker.run(stop_event)

    assert commit_calls == [
        {tp0: OffsetAndMetadata(6, "")},
        {tp1: OffsetAndMetadata(21, "")},
    ]


@pytest.mark.asyncio
async def test_worker_restart_redelivers_uncommitted_and_deduplicates_duplicate() -> None:
    """After restart, redelivered message is deduplicated if already in processed_events."""
    topic = "neurogrid.task.events"
    tp0 = TopicPartition(topic, 0)
    m0 = _make_record(topic, 0, 10)
    m1 = _make_record(topic, 0, 11)

    stop_event = asyncio.Event()
    mock_consumer = AsyncMock()
    mock_consumer.getmany.return_value = {tp0: [m0, m1]}

    async def _commit(offsets):
        if tp0 in offsets and offsets[tp0].offset == 12:
            stop_event.set()

    mock_consumer.commit.side_effect = _commit

    worker = _RecordingWorker(
        topics=[topic],
        group_id="test-group",
        session_factory=_mock_session_factory(),
        producer=AsyncMock(spec=KafkaProducerManager),
        settings=Settings(_env_file=None),
    )

    # Simulate m0 already processed before crash, m1 not yet processed
    with (
        patch("app.workers.base.create_kafka_consumer", return_value=mock_consumer),
        patch(
            "app.workers.base.ProcessedEventRepository.mark_processed_if_new",
            side_effect=[False, True],
        ),
    ):
        await worker.run(stop_event)

    assert worker.handled_task_ids == [m1.task_id]
    assert mock_consumer.commit.await_count == 2


@pytest.mark.asyncio
async def test_retry_scheduler_pauses_future_partition_and_polls_other_partitions() -> None:
    """Future retry pauses its partition without sleeping while ready partitions still process."""
    retry_topic = "neurogrid.events.retry"
    tp0 = TopicPartition(retry_topic, 0)
    tp1 = TopicPartition(retry_topic, 1)

    future_env = RetryEnvelope.from_raw(
        target_topic="neurogrid.task.events",
        partition_key="k0",
        attempt=2,
        next_attempt_at=datetime.now(timezone.utc) + timedelta(seconds=60),
        error_class="RetryableError",
        error_message="temp",
        raw_payload=b'{"future": true}',
    )
    ready_env = RetryEnvelope.from_raw(
        target_topic="neurogrid.task.events",
        partition_key="k1",
        attempt=2,
        next_attempt_at=datetime.now(timezone.utc) - timedelta(seconds=1),
        error_class="RetryableError",
        error_message="temp",
        raw_payload=b'{"ready": true}',
    )

    m_future = SimpleNamespace(
        topic=retry_topic,
        partition=0,
        offset=3,
        value=future_env.model_dump_json().encode("utf-8"),
    )
    m_ready = SimpleNamespace(
        topic=retry_topic,
        partition=1,
        offset=7,
        value=ready_env.model_dump_json().encode("utf-8"),
    )

    producer = AsyncMock(spec=KafkaProducerManager)
    mock_consumer = AsyncMock()
    mock_consumer.seek = MagicMock()
    mock_consumer.pause = MagicMock()
    mock_consumer.resume = MagicMock()
    mock_consumer.getmany.return_value = {tp0: [m_future], tp1: [m_ready]}

    scheduler = RetrySchedulerWorker(
        producer=producer,
        settings=Settings(_env_file=None, KAFKA_MAX_RETRIES=3),
    )
    scheduler._consumer = mock_consumer

    await scheduler.poll_once()

    # Future message on tp0 was NOT published and NOT committed; tp0 was sought+paused.
    mock_consumer.seek.assert_called_once_with(tp0, 3)
    mock_consumer.pause.assert_called_once_with(tp0)
    assert tp0 in scheduler._paused_partitions

    # Ready message on tp1 WAS published and committed at offset 8.
    producer.publish.assert_awaited_once_with(
        "neurogrid.task.events", value=b'{"ready": true}', key="k1"
    )
    mock_consumer.commit.assert_awaited_once_with({tp1: OffsetAndMetadata(8, "")})


@pytest.mark.asyncio
async def test_retry_scheduler_resumes_and_survives_restart_and_shutdown() -> None:
    """Paused partition resumes once due; shutdown exits cleanly without committing future retries."""
    retry_topic = "neurogrid.events.retry"
    tp0 = TopicPartition(retry_topic, 0)

    future_env = RetryEnvelope.from_raw(
        target_topic="neurogrid.task.events",
        partition_key="k0",
        attempt=2,
        next_attempt_at=datetime.now(timezone.utc) + timedelta(seconds=120),
        error_class="RetryableError",
        error_message="temp",
        raw_payload=b'{"task": "survive"}',
    )
    raw_bytes = future_env.model_dump_json().encode("utf-8")
    msg = SimpleNamespace(topic=retry_topic, partition=0, offset=9, value=raw_bytes)

    # 1. Worker 1 sees future message, pauses tp0, and shuts down immediately
    stop_event = asyncio.Event()
    c1 = AsyncMock()
    c1.seek = MagicMock()
    c1.pause = MagicMock()
    c1.resume = MagicMock()

    async def _poll_then_stop(**_kwargs):
        stop_event.set()
        return {tp0: [msg]}

    c1.getmany.side_effect = _poll_then_stop
    p1 = AsyncMock(spec=KafkaProducerManager)
    s1 = RetrySchedulerWorker(producer=p1, settings=Settings(_env_file=None))

    with patch("app.workers.base.create_kafka_consumer", return_value=c1):
        await s1.run(stop_event)

    c1.commit.assert_not_awaited()
    p1.publish.assert_not_awaited()
    c1.stop.assert_awaited_once()

    # 2. Worker 2 restarts later when next_attempt_at has elapsed -> republishes & commits once
    due_env = future_env.model_copy(
        update={"next_attempt_at": datetime.now(timezone.utc) - timedelta(seconds=1)}
    )
    due_msg = SimpleNamespace(
        topic=retry_topic,
        partition=0,
        offset=9,
        value=due_env.model_dump_json().encode("utf-8"),
    )
    stop2 = asyncio.Event()
    c2 = AsyncMock()
    c2.seek = MagicMock()
    c2.pause = MagicMock()
    c2.resume = MagicMock()
    c2.getmany.return_value = {tp0: [due_msg]}

    async def _commit_and_stop(offsets):
        stop2.set()

    c2.commit.side_effect = _commit_and_stop
    p2 = AsyncMock(spec=KafkaProducerManager)
    s2 = RetrySchedulerWorker(producer=p2, settings=Settings(_env_file=None))

    with patch("app.workers.base.create_kafka_consumer", return_value=c2):
        await s2.run(stop2)

    p2.publish.assert_awaited_once_with(
        "neurogrid.task.events", value=b'{"task": "survive"}', key="k0"
    )
    c2.commit.assert_awaited_once_with({tp0: OffsetAndMetadata(10, "")})


@pytest.mark.asyncio
async def test_retry_scheduler_routes_exceeded_max_attempts_to_dlq() -> None:
    """RetryEnvelope exceeding KAFKA_MAX_RETRIES routes to DLQ and commits offset."""
    retry_topic = "neurogrid.events.retry"
    tp0 = TopicPartition(retry_topic, 0)
    exceeded = RetryEnvelope.from_raw(
        target_topic="neurogrid.task.events",
        partition_key="k9",
        attempt=4,
        next_attempt_at=datetime.now(timezone.utc) - timedelta(seconds=1),
        error_class="RetryableError",
        error_message="still failing",
        raw_payload=b'{"id": 9}',
    )
    msg = SimpleNamespace(
        topic=retry_topic,
        partition=0,
        offset=15,
        value=exceeded.model_dump_json().encode("utf-8"),
    )
    producer = AsyncMock(spec=KafkaProducerManager)
    mock_consumer = AsyncMock()
    mock_consumer.getmany.return_value = {tp0: [msg]}

    scheduler = RetrySchedulerWorker(
        producer=producer,
        settings=Settings(_env_file=None, KAFKA_MAX_RETRIES=3),
    )
    scheduler._consumer = mock_consumer

    await scheduler.poll_once()

    assert producer.publish.await_args.args[0] == "neurogrid.events.dlq"
    dlq = DeadLetterEnvelope.model_validate_json(
        producer.publish.await_args.kwargs["value"].decode("utf-8")
    )
    assert dlq.error_class == "MaxRetriesExceeded"
    mock_consumer.commit.assert_awaited_once_with({tp0: OffsetAndMetadata(16, "")})
