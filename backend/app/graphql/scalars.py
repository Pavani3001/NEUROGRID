"""Validation helpers, pagination bounds, and secret-redaction utilities for GraphQL."""

import uuid
from typing import Any, Dict, Tuple

DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 100

_SENSITIVE_KEY_MARKERS = (
    "api_key",
    "apikey",
    "api_secret",
    "secret",
    "password",
    "token",
    "credential",
    "private_key",
    "database_url",
    "redis_url",
    "kafka_api_secret",
    "llm_api_key",
    "connection_string",
)


def parse_uuid(raw: str, field_name: str = "id") -> uuid.UUID:
    """Parse and validate a UUID string, raising ValueError with a safe message."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"Invalid UUID for '{field_name}'.")
    try:
        return uuid.UUID(raw.strip())
    except (ValueError, AttributeError, TypeError) as exc:
        raise ValueError(f"Invalid UUID format for '{field_name}'.") from exc


def normalize_pagination(
    offset: int = 0, limit: int = DEFAULT_PAGE_SIZE
) -> Tuple[int, int]:
    """Clamp pagination parameters within safe bounds."""
    if offset < 0:
        raise ValueError("Pagination offset must be >= 0.")
    if limit < 1:
        raise ValueError("Pagination limit must be >= 1.")
    if limit > MAX_PAGE_SIZE:
        raise ValueError(f"Pagination limit must be <= {MAX_PAGE_SIZE}.")
    return offset, limit


def is_sensitive_key(key: str) -> bool:
    """Return True if a dictionary key looks like a credential or secret."""
    lower = key.strip().lower()
    return any(marker in lower for marker in _SENSITIVE_KEY_MARKERS)


def redact_sensitive_data(value: Any) -> Any:
    """Recursively redact sensitive keys from dictionaries and lists."""
    if isinstance(value, dict):
        sanitized: Dict[str, Any] = {}
        for k, v in value.items():
            key_str = str(k)
            if is_sensitive_key(key_str):
                sanitized[key_str] = "[REDACTED]"
            else:
                sanitized[key_str] = redact_sensitive_data(v)
        return sanitized
    if isinstance(value, list):
        return [redact_sensitive_data(item) for item in value]
    return value
