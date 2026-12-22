"""Standalone worker runner process for NEUROGRID Kafka & Outbox services."""

import argparse
import asyncio
import logging
import signal
from typing import List

from app.agents.engine import AgentEngine
from app.agents.engine_executor import EngineAgentExecutor
from app.agents.providers.base import ProviderEmbeddingAdapter
from app.agents.providers.registry import create_default_registry
from app.agents.tools.builtin import create_default_tool_registry
from app.agents.tools.executor import ToolExecutor
from app.core.config import Settings, get_settings
from app.core.database import dispose_engine, get_session_factory
from app.core.elasticsearch import ElasticsearchManager
from app.core.kafka import KafkaProducerManager
from app.core.logging import configure_logging
from app.core.redis import RedisManager
from app.events import AGENT_EXECUTIONS_TOPIC, TASK_EVENTS_TOPIC
from app.orchestration.coordinator import WorkflowCoordinator
from app.services.elasticsearch_index_service import ElasticsearchIndexService
from app.services.elasticsearch_vector_service import ElasticsearchVectorService
from app.services.outbox_relay_service import OutboxRelayService
from app.services.redis_lock_service import RedisLockService
from app.services.redis_pubsub_service import RedisPubSubService
from app.services.redis_state_service import RedisStateService
from app.workers.agent_worker import AgentWorker
from app.workers.base import RetrySchedulerWorker
from app.workers.orchestrator_worker import OrchestratorWorker

logger = logging.getLogger("neurogrid.worker.runner")


def build_orchestrator_worker(
    *,
    settings: Settings,
    session_factory: object,
    producer: KafkaProducerManager,
    redis_manager: RedisManager | None = None,
) -> OrchestratorWorker:
    """Create OrchestratorWorker subscribed to task.events and agent.executions."""
    coordinator = WorkflowCoordinator(
        settings,
        state_service=RedisStateService(redis_manager, settings) if redis_manager else None,
        lock_service=RedisLockService(redis_manager, settings) if redis_manager else None,
        pubsub_service=RedisPubSubService(redis_manager, settings) if redis_manager else None,
    )
    return OrchestratorWorker(
        coordinator=coordinator,
        topics=[
            settings.kafka_topic(TASK_EVENTS_TOPIC),
            settings.kafka_topic(AGENT_EXECUTIONS_TOPIC),
        ],
        group_id=f"{settings.KAFKA_CONSUMER_GROUP}-orchestrator",
        session_factory=session_factory,  # type: ignore[arg-type]
        producer=producer,
        settings=settings,
    )


def build_agent_worker(
    *,
    settings: Settings,
    session_factory: object,
    producer: KafkaProducerManager,
    es_manager: ElasticsearchManager | None = None,
) -> AgentWorker:
    """Create AgentWorker wired with ProviderRegistry, ToolExecutor, AgentEngine, and optional ES."""
    if not settings.is_llm_configured:
        logger.warning(
            "LLM_API_KEY is not configured; AgentWorker will fail executions with ProviderNotConfiguredError without fabricating results."
        )
    registry = create_default_registry()
    tool_executor = ToolExecutor(create_default_tool_registry())
    engine = AgentEngine(registry, settings, tool_executor=tool_executor)

    index_service = None
    vector_service = None
    embedding_provider = None
    if es_manager is not None and es_manager.is_started:
        index_service = ElasticsearchIndexService(es_manager, settings)
        if settings.is_llm_configured and settings.LLM_PROVIDER:
            try:
                llm_provider = registry.get(settings.LLM_PROVIDER, settings)
                embedding_provider = ProviderEmbeddingAdapter(
                    llm_provider, dimension=settings.LLM_EMBEDDING_DIMENSION
                )
            except Exception as exc:
                logger.warning(
                    "Embedding adapter unavailable in AgentWorker (%s)",
                    type(exc).__name__,
                )
        vector_service = ElasticsearchVectorService(
            es_manager,
            settings,
            embedding_dimension=settings.LLM_EMBEDDING_DIMENSION,
            embedding_provider=embedding_provider,
        )

    executor = EngineAgentExecutor(
        engine,
        index_service=index_service,
        vector_service=vector_service,
        embedding_provider=embedding_provider,
    )
    return AgentWorker(
        topics=[settings.kafka_topic(AGENT_EXECUTIONS_TOPIC)],
        group_id=f"{settings.KAFKA_CONSUMER_GROUP}-agent",
        session_factory=session_factory,  # type: ignore[arg-type]
        producer=producer,
        settings=settings,
        executor=executor,
    )


async def run_workers(mode: str) -> None:
    """Start selected worker tasks and shut down gracefully on SIGINT/SIGTERM."""
    settings = get_settings()
    configure_logging(level=settings.LOG_LEVEL, app_env=settings.APP_ENV)

    if not settings.is_kafka_configured:
        raise RuntimeError(
            "KAFKA_BOOTSTRAP_SERVERS must be configured before starting workers."
        )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _request_stop() -> None:
        logger.info("Shutdown signal received; stopping workers...")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _request_stop)
        except NotImplementedError:
            signal.signal(sig, lambda *_args: _request_stop())

    producer = KafkaProducerManager(settings)
    await producer.start()
    redis_manager: RedisManager | None = None
    if settings.is_redis_configured:
        try:
            redis_manager = RedisManager(settings)
            await redis_manager.start()
        except Exception as exc:
            logger.warning(
                "Redis unavailable in worker runner (%s); continuing degraded",
                type(exc).__name__,
            )
            redis_manager = None

    es_manager: ElasticsearchManager | None = None
    if settings.is_elasticsearch_configured:
        try:
            es_manager = ElasticsearchManager(settings)
            await es_manager.start()
        except Exception as exc:
            logger.warning(
                "Elasticsearch unavailable in worker runner (%s); continuing degraded",
                type(exc).__name__,
            )
            es_manager = None

    session_factory = get_session_factory()

    tasks: List[asyncio.Task[None]] = []
    try:
        if mode in ("all", "relay"):
            relay = OutboxRelayService(
                session_factory=session_factory,
                producer=producer,
                settings=settings,
            )
            tasks.append(asyncio.create_task(relay.run_loop(stop_event), name="relay"))

        if mode in ("all", "orchestrator"):
            orchestrator = build_orchestrator_worker(
                settings=settings,
                session_factory=session_factory,
                producer=producer,
                redis_manager=redis_manager,
            )
            tasks.append(
                asyncio.create_task(orchestrator.run(stop_event), name="orchestrator")
            )

        if mode in ("all", "agent"):
            agent_worker = build_agent_worker(
                settings=settings,
                session_factory=session_factory,
                producer=producer,
                es_manager=es_manager,
            )
            tasks.append(
                asyncio.create_task(agent_worker.run(stop_event), name="agent")
            )

        if mode in ("all", "retry"):
            retry_worker = RetrySchedulerWorker(
                producer=producer,
                settings=settings,
                group_id=f"{settings.KAFKA_CONSUMER_GROUP}-retry",
            )
            tasks.append(
                asyncio.create_task(retry_worker.run(stop_event), name="retry")
            )

        await asyncio.gather(*tasks)
    finally:
        stop_event.set()
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        if es_manager is not None:
            try:
                await es_manager.stop()
            except Exception as exc:
                logger.warning("Elasticsearch worker cleanup failed (%s)", type(exc).__name__)
        if redis_manager is not None:
            try:
                await redis_manager.stop()
            except Exception as exc:
                logger.warning("Redis worker cleanup failed (%s)", type(exc).__name__)
        try:
            await producer.stop()
        finally:
            await dispose_engine()


def main() -> None:
    parser = argparse.ArgumentParser(description="NEUROGRID Kafka worker runner")
    parser.add_argument(
        "--worker",
        choices=("all", "relay", "orchestrator", "agent", "retry"),
        default="all",
        help="Worker component(s) to run",
    )
    args = parser.parse_args()
    asyncio.run(run_workers(args.worker))


if __name__ == "__main__":
    main()
