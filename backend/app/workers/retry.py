"""Retry classification, exponential backoff with jitter, and DLQ schemas."""

import base64
import random
from datetime import datetime, timedelta, timezone
from typing import Optional

from pydantic import BaseModel, Field


class RetryableError(Exception):
    """Error indicating a transient failure eligible for bounded retry."""


class NonRetryableError(Exception):
    """Error indicating a permanent failure that must be routed to the DLQ."""


def compute_backoff_seconds(
    attempt: int,
    *,
    base_seconds: float = 5.0,
    max_seconds: float = 300.0,
    jitter_ratio: float = 0.2,
) -> float:
    """Compute bounded exponential backoff with symmetric jitter."""
    exponent = max(0, attempt - 1)
    raw = min(max_seconds, base_seconds * (2**exponent))
    jitter = raw * jitter_ratio * random.uniform(-1.0, 1.0)
    return max(0.1, round(raw + jitter, 3))


def next_retry_timestamp(
    attempt: int,
    *,
    base_seconds: float = 5.0,
    max_seconds: float = 300.0,
) -> datetime:
    """Return the UTC timestamp when the next retry attempt should execute."""
    delay = compute_backoff_seconds(
        attempt, base_seconds=base_seconds, max_seconds=max_seconds
    )
    return datetime.now(timezone.utc) + timedelta(seconds=delay)


class RetryEnvelope(BaseModel):
    """Envelope published to events.retry for delayed re-delivery."""

    target_topic: str
    partition_key: Optional[str] = None
    attempt: int = Field(..., ge=1)
    next_attempt_at: datetime
    error_class: str
    error_message: str
    payload_b64: str

    @classmethod
    def from_raw(
        cls,
        *,
        target_topic: str,
        partition_key: Optional[str],
        attempt: int,
        next_attempt_at: datetime,
        error_class: str,
        error_message: str,
        raw_payload: bytes,
    ) -> "RetryEnvelope":
        return cls(
            target_topic=target_topic,
            partition_key=partition_key,
            attempt=attempt,
            next_attempt_at=next_attempt_at,
            error_class=error_class,
            error_message=error_message[:300],
            payload_b64=base64.b64encode(raw_payload).decode("ascii"),
        )

    def decode_payload(self) -> bytes:
        return base64.b64decode(self.payload_b64.encode("ascii"))


class DeadLetterEnvelope(BaseModel):
    """Envelope published to events.dlq for unrecoverable or malformed events."""

    original_topic: str
    partition: Optional[int] = None
    offset: Optional[int] = None
    partition_key: Optional[str] = None
    error_class: str
    error_message: str
    failed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    payload_b64: str

    @classmethod
    def from_raw(
        cls,
        *,
        original_topic: str,
        partition: Optional[int],
        offset: Optional[int],
        partition_key: Optional[str],
        error_class: str,
        error_message: str,
        raw_payload: bytes,
    ) -> "DeadLetterEnvelope":
        return cls(
            original_topic=original_topic,
            partition=partition,
            offset=offset,
            partition_key=partition_key,
            error_class=error_class,
            error_message=error_message[:300],
            payload_b64=base64.b64encode(raw_payload).decode("ascii"),
        )
