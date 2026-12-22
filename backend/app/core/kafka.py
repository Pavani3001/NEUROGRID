"""Asynchronous Kafka producer/consumer infrastructure using aiokafka."""

import logging
import ssl
from typing import Any, Dict, Iterable, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from app.core.config import Settings, get_settings

logger = logging.getLogger("neurogrid.kafka")


class KafkaNotConfiguredError(RuntimeError):
    """Raised when Kafka operations are requested without broker configuration."""


class KafkaPublishError(RuntimeError):
    """Raised when publishing a message to Kafka fails."""


def build_kafka_security_kwargs(settings: Settings) -> Dict[str, Any]:
    """Build TLS and SASL configuration kwargs for aiokafka without logging secrets."""
    protocol = settings.KAFKA_SECURITY_PROTOCOL.upper()
    kwargs: Dict[str, Any] = {"security_protocol": protocol}

    if "SSL" in protocol:
        ssl_context = (
            ssl.create_default_context(cafile=settings.KAFKA_SSL_CA_FILE)
            if settings.KAFKA_SSL_CA_FILE
            else ssl.create_default_context()
        )
        kwargs["ssl_context"] = ssl_context

    if "SASL" in protocol:
        kwargs["sasl_mechanism"] = settings.KAFKA_SASL_MECHANISM
        if settings.KAFKA_API_KEY is not None:
            kwargs["sasl_plain_username"] = settings.KAFKA_API_KEY
        if settings.KAFKA_API_SECRET is not None:
            kwargs["sasl_plain_password"] = settings.KAFKA_API_SECRET

    return kwargs


class KafkaProducerManager:
    """Lifecycle-managed asynchronous Kafka producer."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._producer: Optional[AIOKafkaProducer] = None
        self._started: bool = False

    @property
    def is_started(self) -> bool:
        """Return True when the underlying AIOKafkaProducer is started."""
        return self._started and self._producer is not None

    async def start(self) -> None:
        """Initialize and start the AIOKafkaProducer."""
        if not self._settings.is_kafka_configured:
            raise KafkaNotConfiguredError("KAFKA_BOOTSTRAP_SERVERS is not configured.")
        if self.is_started:
            return

        security_kwargs = build_kafka_security_kwargs(self._settings)
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._settings.KAFKA_BOOTSTRAP_SERVERS,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=self._settings.KAFKA_REQUEST_TIMEOUT_MS,
            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
            **security_kwargs,
        )
        await self._producer.start()
        self._started = True
        logger.info("Kafka producer started")

    async def publish(
        self, topic: str, value: bytes, key: Optional[str] = None
    ) -> None:
        """Publish a serialized message and await broker acknowledgement."""
        if not self.is_started or self._producer is None:
            raise KafkaPublishError("Kafka producer is not started.")
        try:
            await self._producer.send_and_wait(topic, value=value, key=key)
        except (KafkaError, TimeoutError, OSError) as exc:
            logger.warning("Kafka publish failed (%s)", type(exc).__name__)
            raise KafkaPublishError(
                f"Failed to publish message to Kafka ({type(exc).__name__})."
            ) from exc

    async def flush(self) -> None:
        """Flush any buffered producer messages."""
        if self._producer is not None and self._started:
            await self._producer.flush()

    async def stop(self) -> None:
        """Flush and stop the AIOKafkaProducer cleanly."""
        if self._producer is not None:
            try:
                if self._started:
                    await self._producer.flush()
                    await self._producer.stop()
            finally:
                self._producer = None
                self._started = False
                logger.info("Kafka producer stopped")


def create_kafka_consumer(
    topics: Iterable[str],
    group_id: str,
    settings: Settings,
) -> AIOKafkaConsumer:
    """Create a manually-committed AIOKafkaConsumer for worker processes."""
    if not settings.is_kafka_configured:
        raise KafkaNotConfiguredError("KAFKA_BOOTSTRAP_SERVERS is not configured.")

    security_kwargs = build_kafka_security_kwargs(settings)
    return AIOKafkaConsumer(
        *topics,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=settings.KAFKA_REQUEST_TIMEOUT_MS,
        **security_kwargs,
    )


_producer_manager: Optional[KafkaProducerManager] = None


def get_kafka_producer() -> KafkaProducerManager:
    """Return the singleton KafkaProducerManager."""
    global _producer_manager
    if _producer_manager is None:
        _producer_manager = KafkaProducerManager(get_settings())
    return _producer_manager


async def dispose_kafka_producer() -> None:
    """Stop and clear the singleton KafkaProducerManager."""
    global _producer_manager
    if _producer_manager is not None:
        await _producer_manager.stop()
        _producer_manager = None
