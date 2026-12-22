"""Health check endpoints reporting actual application and integration status."""

from datetime import datetime, timezone
from typing import Dict, Optional

from fastapi import APIRouter, Depends, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from app.core.config import Settings, get_settings
from app.services.database_health_service import verify_database_health
from app.services.elasticsearch_health_service import verify_elasticsearch_health
from app.services.kafka_health_service import verify_kafka_health
from app.services.redis_health_service import verify_redis_health

router = APIRouter(tags=["health"])


class HealthResponse(BaseModel):
    """Schema for application health status."""

    status: str
    service: str
    version: str
    environment: str
    timestamp: str
    integrations: Dict[str, str]


class DatabaseHealthResponse(BaseModel):
    """Schema for database connectivity health status."""

    status: str
    database: str
    timestamp: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


class KafkaHealthResponse(BaseModel):
    """Schema for Kafka broker connectivity health status."""

    status: str
    kafka: str
    timestamp: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


class RedisHealthResponse(BaseModel):
    """Schema for Redis connectivity health status."""

    status: str
    redis: str
    timestamp: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


class ElasticsearchHealthResponse(BaseModel):
    """Schema for Elasticsearch connectivity health status."""

    status: str
    elasticsearch: str
    timestamp: str
    latency_ms: Optional[float] = None
    detail: Optional[str] = None


def _integration_state(configured: bool) -> str:
    return "configured_not_connected" if configured else "not_configured"


def build_health_payload(settings: Settings) -> HealthResponse:
    """Build an honest health payload without claiming unconfigured services are healthy."""
    return HealthResponse(
        status="ok",
        service="neurogrid-backend",
        version=settings.APP_VERSION,
        environment=settings.APP_ENV,
        timestamp=datetime.now(timezone.utc).isoformat(),
        integrations={
            "database": _integration_state(bool(settings.DATABASE_URL)),
            "kafka": _integration_state(bool(settings.KAFKA_BOOTSTRAP_SERVERS)),
            "redis": _integration_state(bool(settings.REDIS_URL)),
            "elasticsearch": _integration_state(bool(settings.ELASTICSEARCH_URL)),
            "llm": _integration_state(bool(settings.LLM_API_KEY)),
        },
    )


@router.get("/health", response_model=HealthResponse, summary="Application health check")
async def health_check(settings: Settings = Depends(get_settings)) -> HealthResponse:
    """Return current application health and integration readiness."""
    return build_health_payload(settings)


@router.get(
    "/health/database",
    response_model=DatabaseHealthResponse,
    summary="Database connectivity health check",
)
async def database_health_check(
    settings: Settings = Depends(get_settings),
) -> JSONResponse:
    """Verify Neon PostgreSQL reachability without exposing credentials."""
    result = await verify_database_health(settings)
    payload = DatabaseHealthResponse(
        status=result.status,
        database=result.database,
        timestamp=datetime.now(timezone.utc).isoformat(),
        latency_ms=result.latency_ms,
        detail=result.detail,
    )
    http_status = (
        status.HTTP_200_OK
        if result.healthy
        else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return JSONResponse(status_code=http_status, content=payload.model_dump())


@router.get(
    "/health/kafka",
    response_model=KafkaHealthResponse,
    summary="Kafka broker connectivity health check",
)
async def kafka_health_check(
    settings: Settings = Depends(get_settings),
) -> JSONResponse:
    """Verify Kafka broker reachability without exposing credentials."""
    result = await verify_kafka_health(settings)
    payload = KafkaHealthResponse(
        status=result.status,
        kafka=result.kafka,
        timestamp=datetime.now(timezone.utc).isoformat(),
        latency_ms=result.latency_ms,
        detail=result.detail,
    )
    http_status = (
        status.HTTP_200_OK
        if result.healthy
        else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return JSONResponse(status_code=http_status, content=payload.model_dump())


@router.get(
    "/health/redis",
    response_model=RedisHealthResponse,
    summary="Redis connectivity health check",
)
async def redis_health_check(
    settings: Settings = Depends(get_settings),
) -> JSONResponse:
    """Verify Redis reachability without exposing credentials."""
    result = await verify_redis_health(settings)
    payload = RedisHealthResponse(
        status=result.status,
        redis=result.redis,
        timestamp=datetime.now(timezone.utc).isoformat(),
        latency_ms=result.latency_ms,
        detail=result.detail,
    )
    http_status = (
        status.HTTP_200_OK
        if result.healthy
        else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return JSONResponse(status_code=http_status, content=payload.model_dump())


@router.get(
    "/health/elasticsearch",
    response_model=ElasticsearchHealthResponse,
    summary="Elasticsearch connectivity health check",
)
async def elasticsearch_health_check(
    settings: Settings = Depends(get_settings),
) -> JSONResponse:
    """Verify Elasticsearch reachability without exposing credentials."""
    result = await verify_elasticsearch_health(settings)
    payload = ElasticsearchHealthResponse(
        status=result.status,
        elasticsearch=result.elasticsearch,
        timestamp=datetime.now(timezone.utc).isoformat(),
        latency_ms=result.latency_ms,
        detail=result.detail,
    )
    http_status = (
        status.HTTP_200_OK
        if result.healthy
        else status.HTTP_503_SERVICE_UNAVAILABLE
    )
    return JSONResponse(status_code=http_status, content=payload.model_dump())
