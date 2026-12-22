"""Service for verifying Elasticsearch connectivity safely."""

import logging
import time
from dataclasses import dataclass
from typing import Optional

from app.core.config import Settings
from app.core.elasticsearch import (
    ElasticsearchManager,
    ElasticsearchNotConfiguredError,
)

logger = logging.getLogger("neurogrid.elasticsearch_health")


@dataclass(frozen=True)
class ElasticsearchHealthStatus:
    """Structured result of an Elasticsearch connectivity check."""

    healthy: bool
    status: str
    elasticsearch: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


async def verify_elasticsearch_health(
    settings: Settings,
) -> ElasticsearchHealthStatus:
    """Ping Elasticsearch without exposing URLs, credentials, or raw exceptions."""
    if not settings.is_elasticsearch_configured:
        return ElasticsearchHealthStatus(
            healthy=False,
            status="unavailable",
            elasticsearch="not_configured",
            detail="Elasticsearch is not configured.",
        )

    started = time.perf_counter()
    probe: Optional[ElasticsearchManager] = None
    try:
        probe = ElasticsearchManager(settings)
        await probe.start()
        ok = await probe.ping()
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        if ok:
            return ElasticsearchHealthStatus(
                healthy=True,
                status="healthy",
                elasticsearch="connected",
                latency_ms=elapsed_ms,
            )
        return ElasticsearchHealthStatus(
            healthy=False,
            status="unavailable",
            elasticsearch="unreachable",
            detail="Elasticsearch connectivity check failed.",
        )
    except ElasticsearchNotConfiguredError:
        return ElasticsearchHealthStatus(
            healthy=False,
            status="unavailable",
            elasticsearch="not_configured",
            detail="Elasticsearch is not configured.",
        )
    except Exception as exc:
        logger.warning("Elasticsearch health check failed (%s)", type(exc).__name__)
        return ElasticsearchHealthStatus(
            healthy=False,
            status="unavailable",
            elasticsearch="unreachable",
            detail="Elasticsearch connectivity check failed.",
        )
    finally:
        if probe is not None:
            try:
                await probe.stop()
            except Exception:
                pass
