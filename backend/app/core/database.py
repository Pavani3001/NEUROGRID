"""Async SQLAlchemy engine, session factory, and Neon URL normalization."""

import ssl
from typing import Any, AsyncIterator, Dict, Optional, Tuple
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from sqlalchemy import MetaData, text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase

from app.core.config import Settings, get_settings

# Consistent naming convention for Alembic migrations and PostgreSQL constraints
NAMING_CONVENTION: Dict[str, str] = {
    "ix": "ix_%(column_0_label)s",
    "uq": "uq_%(table_name)s_%(column_0_name)s",
    "ck": "ck_%(table_name)s_%(constraint_name)s",
    "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Declarative base for all NEUROGRID SQLAlchemy models."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class DatabaseNotConfiguredError(RuntimeError):
    """Raised when database operations are requested without DATABASE_URL."""


def normalize_database_url(
    raw_url: str, ssl_required: bool = True
) -> Tuple[str, Dict[str, Any]]:
    """Normalize a PostgreSQL URL for asyncpg and return (url, connect_args).

    Converts ``postgresql://`` or ``postgres://`` to ``postgresql+asyncpg://``
    and translates ``sslmode`` / ``channel_binding`` query parameters into
    asyncpg-compatible ``connect_args`` without logging or exposing secrets.
    """
    if not raw_url or not raw_url.strip():
        raise DatabaseNotConfiguredError("DATABASE_URL is not configured.")

    parsed = urlsplit(raw_url.strip())
    scheme = parsed.scheme.lower()
    if scheme in ("postgresql", "postgres"):
        scheme = "postgresql+asyncpg"
    elif scheme != "postgresql+asyncpg":
        raise ValueError("Unsupported database URL scheme; expected PostgreSQL.")

    query_items = parse_qsl(parsed.query, keep_blank_values=True)
    sslmode_value: Optional[str] = None
    filtered_query = []
    for key, val in query_items:
        lower_key = key.lower()
        if lower_key == "sslmode":
            sslmode_value = val.lower()
        elif lower_key == "channel_binding":
            # asyncpg does not accept channel_binding as a URL query kwarg
            continue
        else:
            filtered_query.append((key, val))

    connect_args: Dict[str, Any] = {}
    use_ssl = ssl_required
    if sslmode_value in ("disable", "allow"):
        use_ssl = False
    elif sslmode_value in ("require", "verify-ca", "verify-full", "prefer"):
        use_ssl = True

    if use_ssl:
        connect_args["ssl"] = ssl.create_default_context()

    normalized_url = urlunsplit(
        (scheme, parsed.netloc, parsed.path, urlencode(filtered_query), parsed.fragment)
    )
    return normalized_url, connect_args


_engine: Optional[AsyncEngine] = None
_session_factory: Optional[async_sessionmaker[AsyncSession]] = None


def create_engine_from_settings(settings: Settings) -> AsyncEngine:
    """Create a configured AsyncEngine from application settings."""
    if not settings.DATABASE_URL:
        raise DatabaseNotConfiguredError("DATABASE_URL is not configured.")

    url, connect_args = normalize_database_url(
        settings.DATABASE_URL, ssl_required=settings.DB_SSL_REQUIRED
    )
    return create_async_engine(
        url,
        echo=settings.DB_ECHO,
        pool_size=settings.DB_POOL_SIZE,
        max_overflow=settings.DB_MAX_OVERFLOW,
        pool_timeout=settings.DB_POOL_TIMEOUT,
        pool_recycle=settings.DB_POOL_RECYCLE,
        pool_pre_ping=True,
        connect_args=connect_args,
    )


def get_engine() -> AsyncEngine:
    """Return the singleton AsyncEngine, creating it on demand."""
    global _engine
    if _engine is None:
        _engine = create_engine_from_settings(get_settings())
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return the singleton async_sessionmaker."""
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=get_engine(),
            class_=AsyncSession,
            expire_on_commit=False,
            autoflush=False,
        )
    return _session_factory


async def dispose_engine() -> None:
    """Dispose the active AsyncEngine on application shutdown."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        _engine = None
    _session_factory = None


async def get_db_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency yielding an AsyncSession per request."""
    session_factory = get_session_factory()
    async with session_factory() as session:
        yield session


async def check_database_connectivity(session: AsyncSession) -> bool:
    """Run a lightweight SELECT 1 query to verify database reachability."""
    result = await session.execute(text("SELECT 1"))
    return result.scalar_one() == 1
