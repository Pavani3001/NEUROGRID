"""FastAPI application entry point for NEUROGRID."""

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.health import router as health_router
from app.core.config import get_settings
from app.core.database import dispose_engine
from app.core.elasticsearch import (
    dispose_elasticsearch_manager,
    get_elasticsearch_manager,
)
from app.core.exceptions import register_exception_handlers
from app.core.kafka import dispose_kafka_producer, get_kafka_producer
from app.core.logging import configure_logging
from app.core.rate_limit import RateLimitMiddleware
from app.core.redis import dispose_redis_manager, get_redis_manager
from app.graphql import create_graphql_router

logger = logging.getLogger("neurogrid.main")


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    """Handle application startup and shutdown lifecycle events."""
    settings = get_settings()
    logger.info(
        "Starting %s backend (env=%s, version=%s)",
        settings.APP_NAME,
        settings.APP_ENV,
        settings.APP_VERSION,
    )
    if settings.is_kafka_configured:
        try:
            await get_kafka_producer().start()
        except Exception as exc:
            logger.warning(
                "Kafka producer unavailable on startup (%s); continuing in degraded mode",
                type(exc).__name__,
            )
    if settings.is_redis_configured:
        try:
            redis_mgr = get_redis_manager()
            await redis_mgr.start()
            await redis_mgr.ping()
        except Exception as exc:
            logger.warning(
                "Redis unavailable on startup (%s); continuing in degraded mode",
                type(exc).__name__,
            )
    if settings.is_elasticsearch_configured:
        try:
            es_mgr = get_elasticsearch_manager()
            await es_mgr.start()
            await es_mgr.ping()
        except Exception as exc:
            logger.warning(
                "Elasticsearch unavailable on startup (%s); continuing in degraded mode",
                type(exc).__name__,
            )
    yield
    for resource_name, dispose_fn in (
        ("elasticsearch", dispose_elasticsearch_manager),
        ("redis", dispose_redis_manager),
        ("kafka", dispose_kafka_producer),
        ("database", dispose_engine),
    ):
        try:
            await dispose_fn()
        except Exception as exc:
            logger.warning(
                "Error disposing %s on shutdown (%s)",
                resource_name,
                type(exc).__name__,
            )
    logger.info("Shutting down %s backend", settings.APP_NAME)


def create_app() -> FastAPI:
    """Create and configure the FastAPI application instance."""
    settings = get_settings()
    configure_logging(level=settings.LOG_LEVEL, app_env=settings.APP_ENV)

    app = FastAPI(
        title=f"{settings.APP_NAME} API",
        version=settings.APP_VERSION,
        debug=settings.DEBUG,
        lifespan=lifespan,
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    app.add_middleware(
        RateLimitMiddleware,
        enabled=settings.RATE_LIMIT_ENABLED,
        max_requests_per_minute=settings.RATE_LIMIT_REQUESTS_PER_MINUTE,
    )

    register_exception_handlers(app)

    # Root health endpoint and versioned API health endpoint
    app.include_router(health_router)
    app.include_router(health_router, prefix=settings.API_V1_PREFIX)

    if settings.GRAPHQL_ENABLED:
        app.include_router(
            create_graphql_router(settings),
            prefix=settings.GRAPHQL_PATH,
        )

    return app


app = create_app()
