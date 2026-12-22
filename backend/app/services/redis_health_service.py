"""Service for verifying Redis connectivity safely."""

import logging
import time
from dataclasses import dataclass
from typing import Optional

from app.core.config import Settings
from app.core.redis import RedisManager, RedisNotConfiguredError

logger = logging.getLogger("neurogrid.redis_health")


@dataclass(frozen=True)
class RedisHealthStatus:
    """Structured result of a Redis connectivity check."""

    healthy: bool
    status: str
    redis: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


async def verify_redis_health(settings: Settings) -> RedisHealthStatus:
    """Ping Redis without exposing URLs, credentials, or raw exception messages."""
    if not settings.is_redis_configured:
        return RedisHealthStatus(
            healthy=False,
            status="unavailable",
            redis="not_configured",
            detail="Redis is not configured.",
        )

    started = time.perf_counter()
    probe: Optional[RedisManager] = None
    try:
        probe = RedisManager(settings)
        await probe.start()
        ok = await probe.ping()
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        if ok:
            return RedisHealthStatus(
                healthy=True,
                status="healthy",
                redis="connected",
                latency_ms=elapsed_ms,
            )
        return RedisHealthStatus(
            healthy=False,
            status="unavailable",
            redis="unreachable",
            detail="Redis connectivity check failed.",
        )
    except RedisNotConfiguredError:
        return RedisHealthStatus(
            healthy=False,
            status="unavailable",
            redis="not_configured",
            detail="Redis is not configured.",
        )
    except Exception as exc:
        logger.warning("Redis health check failed (%s)", type(exc).__name__)
        return RedisHealthStatus(
            healthy=False,
            status="unavailable",
            redis="unreachable",
            detail="Redis connectivity check failed.",
        )
    finally:
        if probe is not None:
            try:
                await probe.stop()
            except Exception:
                pass
