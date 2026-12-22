"""Service for checking Neon PostgreSQL connectivity safely."""

import logging
import time
from dataclasses import dataclass
from typing import Optional

from app.core.config import Settings
from app.core.database import (
    DatabaseNotConfiguredError,
    check_database_connectivity,
    get_session_factory,
)

logger = logging.getLogger("neurogrid.database_health")


@dataclass(frozen=True)
class DatabaseHealthStatus:
    """Structured result of a database connectivity check."""

    healthy: bool
    status: str
    database: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


async def verify_database_health(settings: Settings) -> DatabaseHealthStatus:
    """Perform a lightweight SELECT 1 check without exposing connection strings."""
    if not settings.DATABASE_URL:
        return DatabaseHealthStatus(
            healthy=False,
            status="unavailable",
            database="not_configured",
            detail="Database is not configured.",
        )

    started = time.perf_counter()
    try:
        session_factory = get_session_factory()
        async with session_factory() as session:
            ok = await check_database_connectivity(session)
        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        if ok:
            return DatabaseHealthStatus(
                healthy=True,
                status="healthy",
                database="connected",
                latency_ms=elapsed_ms,
            )
        return DatabaseHealthStatus(
            healthy=False,
            status="unavailable",
            database="unreachable",
            detail="Database connectivity check returned unexpected result.",
        )
    except DatabaseNotConfiguredError:
        return DatabaseHealthStatus(
            healthy=False,
            status="unavailable",
            database="not_configured",
            detail="Database is not configured.",
        )
    except Exception as exc:
        # Log only the exception class name so credentials or DSNs are never exposed.
        logger.warning("Database health check failed (%s)", type(exc).__name__)
        return DatabaseHealthStatus(
            healthy=False,
            status="unavailable",
            database="unreachable",
            detail="Database connectivity check failed.",
        )
