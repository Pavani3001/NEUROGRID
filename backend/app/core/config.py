"""Application configuration managed via Pydantic Settings."""

from functools import lru_cache
from pathlib import Path
from typing import List, Literal, Optional

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_ROOT_ENV_FILE = Path(__file__).resolve().parents[3] / ".env"


class Settings(BaseSettings):
    """Typed application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=(".env", str(_ROOT_ENV_FILE)),
        env_file_encoding="utf-8",
        case_sensitive=True,
        extra="ignore",
    )

    # Core application settings
    APP_NAME: str = "NEUROGRID"
    APP_VERSION: str = "0.1.0"
    APP_ENV: Literal["development", "staging", "production", "test"] = "development"
    DEBUG: bool = True
    LOG_LEVEL: str = "INFO"
    API_V1_PREFIX: str = "/api/v1"
    CORS_ORIGINS: List[str] = Field(
        default_factory=lambda: ["http://localhost:3000", "http://127.0.0.1:3000"]
    )

    # Neon PostgreSQL & SQLAlchemy pool configuration
    DATABASE_URL: Optional[str] = None
    DB_POOL_SIZE: int = 5
    DB_MAX_OVERFLOW: int = 10
    DB_POOL_TIMEOUT: int = 30
    DB_POOL_RECYCLE: int = 1800
    DB_ECHO: bool = False
    DB_SSL_REQUIRED: bool = True

    # Cloud-Managed Apache Kafka configuration (optional when unconfigured)
    KAFKA_BOOTSTRAP_SERVERS: Optional[str] = None
    KAFKA_API_KEY: Optional[str] = None
    KAFKA_API_SECRET: Optional[str] = None
    KAFKA_SECURITY_PROTOCOL: str = "SASL_SSL"
    KAFKA_SASL_MECHANISM: str = "SCRAM-SHA-256"
    KAFKA_TOPIC_PREFIX: str = "neurogrid"
    KAFKA_CONSUMER_GROUP: str = "neurogrid-workers"
    KAFKA_MAX_RETRIES: int = 3
    KAFKA_SSL_CA_FILE: Optional[str] = None
    KAFKA_REQUEST_TIMEOUT_MS: int = 10000
    KAFKA_RETRY_BACKOFF_BASE_SECONDS: float = 5.0
    KAFKA_OUTBOX_POLL_INTERVAL_SECONDS: float = 2.0
    KAFKA_OUTBOX_BATCH_SIZE: int = 50
    KAFKA_WORKER_SHUTDOWN_TIMEOUT_SECONDS: float = 10.0

    # Cloud-Managed Redis configuration (optional when unconfigured)
    REDIS_URL: Optional[str] = None
    REDIS_MAX_CONNECTIONS: int = 10
    REDIS_SOCKET_TIMEOUT_SECONDS: float = 5.0
    REDIS_KEY_PREFIX: str = "neurogrid"
    REDIS_STATE_TTL_SECONDS: int = 3600

    # Cloud-Managed Elasticsearch configuration (optional when unconfigured)
    ELASTICSEARCH_URL: Optional[str] = None
    ELASTICSEARCH_API_KEY: Optional[str] = None
    ELASTICSEARCH_USERNAME: Optional[str] = None
    ELASTICSEARCH_PASSWORD: Optional[str] = None
    ELASTICSEARCH_VERIFY_CERTS: bool = True
    ELASTICSEARCH_REQUEST_TIMEOUT_SECONDS: float = 10.0

    # AI Model Provider configuration (optional; no startup API calls)
    LLM_PROVIDER: Optional[str] = None
    LLM_API_KEY: Optional[str] = None
    LLM_BASE_URL: str = "https://api.openai.com/v1"
    LLM_MODEL: str = "gpt-4o-mini"
    LLM_EMBEDDING_MODEL: str = "text-embedding-3-small"
    LLM_EMBEDDING_DIMENSION: int = 1536
    LLM_REQUEST_TIMEOUT_SECONDS: float = 30.0

    # GraphQL API & security settings
    GRAPHQL_ENABLED: bool = True
    GRAPHQL_PATH: str = "/graphql"
    GRAPHQL_MAX_QUERY_DEPTH: int = 8
    GRAPHQL_MAX_ALIASES: int = 10
    GRAPHQL_ALLOW_INTROSPECTION_IN_PRODUCTION: bool = False
    GRAPHQL_ALLOW_UNAUTHENTICATED_DEV: bool = True
    GRAPHQL_ADMIN_API_KEY: Optional[str] = None

    # Rate limiting (bounded in-memory middleware)
    RATE_LIMIT_ENABLED: bool = True
    RATE_LIMIT_REQUESTS_PER_MINUTE: int = 120

    @property
    def is_development(self) -> bool:
        """Return True when running in development mode."""
        return self.APP_ENV == "development"

    @property
    def is_kafka_configured(self) -> bool:
        """Return True when Kafka bootstrap servers are provided."""
        return bool(self.KAFKA_BOOTSTRAP_SERVERS and self.KAFKA_BOOTSTRAP_SERVERS.strip())

    @property
    def is_redis_configured(self) -> bool:
        """Return True when REDIS_URL is provided."""
        return bool(self.REDIS_URL and self.REDIS_URL.strip())

    @property
    def is_elasticsearch_configured(self) -> bool:
        """Return True when ELASTICSEARCH_URL is provided."""
        return bool(self.ELASTICSEARCH_URL and self.ELASTICSEARCH_URL.strip())

    @property
    def is_llm_configured(self) -> bool:
        """Return True when LLM_API_KEY is provided."""
        return bool(self.LLM_API_KEY and self.LLM_API_KEY.strip())

    def kafka_topic(self, logical_name: str) -> str:
        """Build a prefixed Kafka topic name from a logical topic identifier."""
        prefix = self.KAFKA_TOPIC_PREFIX.strip().strip(".")
        return f"{prefix}.{logical_name}" if prefix else logical_name

    def redis_key(self, suffix: str) -> str:
        """Build a prefixed Redis key name."""
        prefix = self.REDIS_KEY_PREFIX.strip().strip(":")
        clean_suffix = suffix.lstrip(":")
        return f"{prefix}:{clean_suffix}" if prefix else clean_suffix


@lru_cache
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
