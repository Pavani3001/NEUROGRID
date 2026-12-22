"""Service for verifying Kafka broker connectivity safely."""

import logging
import time
from dataclasses import dataclass
from typing import Optional

from aiokafka import AIOKafkaProducer

from app.core.config import Settings
from app.core.kafka import build_kafka_security_kwargs

logger = logging.getLogger("neurogrid.kafka_health")


@dataclass(frozen=True)
class KafkaHealthStatus:
    """Structured result of a Kafka broker connectivity check."""

    healthy: bool
    status: str
    kafka: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


async def verify_kafka_health(settings: Settings) -> KafkaHealthStatus:
    """Check Kafka broker reachability without exposing credentials or DSNs."""
    if not settings.is_kafka_configured:
        return KafkaHealthStatus(
            healthy=False,
            status="unavailable",
            kafka="not_configured",
            detail="Kafka is not configured.",
        )

    started = time.perf_counter()
    probe: Optional[AIOKafkaProducer] = None
    try:
        security_kwargs = build_kafka_security_kwargs(settings)
        probe = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            request_timeout_ms=settings.KAFKA_REQUEST_TIMEOUT_MS,
            **security_kwargs,
        )
        await probe.start()
        await probe.client.fetch_all_metadata()
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        return KafkaHealthStatus(
            healthy=True,
            status="healthy",
            kafka="connected",
            latency_ms=elapsed_ms,
        )
    except Exception as exc:
        logger.warning("Kafka health check failed (%s)", type(exc).__name__)
        return KafkaHealthStatus(
            healthy=False,
            status="unavailable",
            kafka="unreachable",
            detail="Kafka connectivity check failed.",
        )
    finally:
        if probe is not None:
            try:
                await probe.stop()
            except Exception:
                pass
