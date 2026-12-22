"""Request-scoped GraphQL context and resource lifecycle management."""

import asyncio
import hmac
import logging
import uuid
from typing import AsyncIterator, Optional

from fastapi import Depends, Request, WebSocket
from sqlalchemy.ext.asyncio import AsyncSession
from strawberry.fastapi import BaseContext

from app.core.config import Settings, get_settings
from app.core.database import DatabaseNotConfiguredError, get_session_factory
from app.core.redis import RedisManager, get_redis_manager
from app.orchestration.collaboration import CollaborationService
from app.orchestration.coordinator import WorkflowCoordinator
from app.services.redis_lock_service import RedisLockService
from app.services.redis_pubsub_service import RedisPubSubService
from app.services.redis_state_service import RedisStateService

logger = logging.getLogger("neurogrid.graphql.context")


def _extract_api_key(
    request: Optional[Request], websocket: Optional[WebSocket]
) -> Optional[str]:
    headers = None
    if request is not None:
        headers = request.headers
    elif websocket is not None:
        headers = websocket.headers
    if headers is None:
        return None

    api_key = headers.get("x-api-key")
    if api_key:
        return api_key.strip()

    auth = headers.get("authorization")
    if auth and auth.lower().startswith("bearer "):
        return auth[7:].strip()

    return None


def _evaluate_authorization(
    *,
    settings: Settings,
    request: Optional[Request],
    websocket: Optional[WebSocket],
) -> tuple[bool, str]:
    """Evaluate request authorization without trusting client-supplied user IDs.

    Note: Full multi-user authentication/RBAC is not yet implemented.
    """
    configured_key = (settings.GRAPHQL_ADMIN_API_KEY or "").strip()
    if configured_key:
        supplied = _extract_api_key(request, websocket) or ""
        if supplied and hmac.compare_digest(supplied, configured_key):
            return True, "api_key"
        return False, "api_key_required"

    if settings.APP_ENV in ("development", "test") and settings.GRAPHQL_ALLOW_UNAUTHENTICATED_DEV:
        return True, "explicit_dev_access"

    return False, "auth_not_configured"


class NeurogridGraphQLContext(BaseContext):
    """Request-scoped GraphQL context injecting DB session and NEUROGRID services."""

    def __init__(
        self,
        *,
        settings: Settings,
        session: Optional[AsyncSession] = None,
        redis_manager: Optional[RedisManager] = None,
        coordinator: Optional[WorkflowCoordinator] = None,
        collaboration_service: Optional[CollaborationService] = None,
        is_authorized: bool = False,
        auth_mode: str = "unauthenticated",
        correlation_id: Optional[uuid.UUID] = None,
    ) -> None:
        super().__init__()
        self.settings = settings
        self.session = session
        self.redis_manager = redis_manager
        self.is_authorized = is_authorized
        self.auth_mode = auth_mode
        self.correlation_id = correlation_id or uuid.uuid4()
        self.session_lock = asyncio.Lock()

        if coordinator is not None:
            self.coordinator = coordinator
        else:
            state_svc = (
                RedisStateService(redis_manager, settings)
                if redis_manager is not None
                else None
            )
            lock_svc = (
                RedisLockService(redis_manager, settings)
                if redis_manager is not None
                else None
            )
            pubsub_svc = (
                RedisPubSubService(redis_manager, settings)
                if redis_manager is not None
                else None
            )
            self.coordinator = WorkflowCoordinator(
                settings,
                state_service=state_svc,
                lock_service=lock_svc,
                pubsub_service=pubsub_svc,
            )

        self.collaboration_service = collaboration_service or CollaborationService(
            self.coordinator, settings
        )

    def require_session(self) -> AsyncSession:
        """Return the request-scoped AsyncSession or raise DatabaseNotConfiguredError."""
        if self.session is None:
            raise DatabaseNotConfiguredError("DATABASE_URL is not configured.")
        return self.session

    def require_authorized(self) -> None:
        """Enforce authorization for protected mutations and sensitive actions."""
        if not self.is_authorized:
            raise PermissionError(
                "Unauthorized: valid API key required for this GraphQL operation."
            )


async def get_graphql_context(
    request: Request = None,  # type: ignore[assignment]
    websocket: WebSocket = None,  # type: ignore[assignment]
    settings: Settings = Depends(get_settings),
) -> AsyncIterator[NeurogridGraphQLContext]:
    """FastAPI dependency creating and cleaning up a request-scoped GraphQL context."""
    session: Optional[AsyncSession] = None
    if settings.DATABASE_URL and settings.DATABASE_URL.strip():
        try:
            session_factory = get_session_factory()
            session = session_factory()
        except Exception as exc:
            logger.warning(
                "Could not acquire database session for GraphQL request (%s)",
                type(exc).__name__,
            )
            session = None

    redis_manager: Optional[RedisManager] = None
    if settings.is_redis_configured:
        try:
            redis_manager = get_redis_manager()
        except Exception:
            redis_manager = None

    is_authorized, auth_mode = _evaluate_authorization(
        settings=settings, request=request, websocket=websocket
    )

    corr_id: Optional[uuid.UUID] = None
    headers = request.headers if request is not None else (websocket.headers if websocket else None)
    if headers and headers.get("x-correlation-id"):
        try:
            corr_id = uuid.UUID(headers["x-correlation-id"].strip())
        except ValueError:
            corr_id = None

    ctx = NeurogridGraphQLContext(
        settings=settings,
        session=session,
        redis_manager=redis_manager,
        is_authorized=is_authorized,
        auth_mode=auth_mode,
        correlation_id=corr_id,
    )
    try:
        yield ctx
    finally:
        if session is not None:
            try:
                await session.close()
            except Exception as exc:
                logger.warning(
                    "Error closing GraphQL request database session (%s)",
                    type(exc).__name__,
                )
