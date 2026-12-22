"""Asynchronous Elasticsearch client manager using elasticsearch.AsyncElasticsearch."""

import logging
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

from elasticsearch import AsyncElasticsearch

from app.core.config import Settings, get_settings

logger = logging.getLogger("neurogrid.elasticsearch")


class ElasticsearchNotConfiguredError(RuntimeError):
    """Raised when Elasticsearch operations are requested without ELASTICSEARCH_URL."""


def validate_elasticsearch_url(raw_url: Optional[str]) -> str:
    """Validate that ELASTICSEARCH_URL uses http:// or https:// without exposing secrets."""
    if not raw_url or not raw_url.strip():
        raise ElasticsearchNotConfiguredError("ELASTICSEARCH_URL is not configured.")

    cleaned = raw_url.strip()
    scheme = urlsplit(cleaned).scheme.lower()
    if scheme not in ("http", "https"):
        raise ValueError(
            "Unsupported Elasticsearch URL scheme; expected http:// or https://."
        )
    return cleaned


def build_elasticsearch_kwargs(settings: Settings) -> Dict[str, Any]:
    """Build AsyncElasticsearch constructor kwargs without logging credentials."""
    url = validate_elasticsearch_url(settings.ELASTICSEARCH_URL)
    kwargs: Dict[str, Any] = {
        "hosts": [url],
        "verify_certs": settings.ELASTICSEARCH_VERIFY_CERTS,
        "request_timeout": settings.ELASTICSEARCH_REQUEST_TIMEOUT_SECONDS,
    }
    if settings.ELASTICSEARCH_API_KEY and settings.ELASTICSEARCH_API_KEY.strip():
        kwargs["api_key"] = settings.ELASTICSEARCH_API_KEY.strip()
    elif (
        settings.ELASTICSEARCH_USERNAME
        and settings.ELASTICSEARCH_PASSWORD is not None
    ):
        kwargs["basic_auth"] = (
            settings.ELASTICSEARCH_USERNAME,
            settings.ELASTICSEARCH_PASSWORD,
        )
    return kwargs


class ElasticsearchManager:
    """Lifecycle-managed asynchronous Elasticsearch client."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: Optional[AsyncElasticsearch] = None

    @property
    def is_started(self) -> bool:
        """Return True when the AsyncElasticsearch client is initialized."""
        return self._client is not None

    @property
    def client(self) -> AsyncElasticsearch:
        """Return the active AsyncElasticsearch client."""
        if self._client is None:
            raise ElasticsearchNotConfiguredError(
                "Elasticsearch client is not initialized."
            )
        return self._client

    async def start(self) -> None:
        """Initialize the AsyncElasticsearch client once."""
        if self.is_started:
            return
        kwargs = build_elasticsearch_kwargs(self._settings)
        self._client = AsyncElasticsearch(**kwargs)
        logger.info("Elasticsearch client initialized")

    async def ping(self) -> bool:
        """Verify Elasticsearch connectivity via ping()."""
        if not self.is_started or self._client is None:
            return False
        return bool(await self._client.ping())

    async def stop(self) -> None:
        """Close the AsyncElasticsearch client safely (idempotent)."""
        if self._client is None:
            return
        try:
            await self._client.close()
        except Exception as exc:
            logger.warning(
                "Elasticsearch client close failed (%s)", type(exc).__name__
            )
        finally:
            self._client = None
            logger.info("Elasticsearch client closed")


_es_manager: Optional[ElasticsearchManager] = None


def get_elasticsearch_manager() -> ElasticsearchManager:
    """Return the singleton ElasticsearchManager."""
    global _es_manager
    if _es_manager is None:
        _es_manager = ElasticsearchManager(get_settings())
    return _es_manager


async def dispose_elasticsearch_manager() -> None:
    """Close and clear the singleton ElasticsearchManager."""
    global _es_manager
    if _es_manager is not None:
        await _es_manager.stop()
        _es_manager = None
