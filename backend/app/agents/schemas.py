"""Pydantic schemas and safe exception types for AI model providers."""

from typing import Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class ProviderError(RuntimeError):
    """Base error raised by LLM providers without exposing credentials."""


class ProviderNotConfiguredError(ProviderError):
    """Raised when a provider is invoked without required credentials."""


class ProviderTimeoutError(ProviderError):
    """Raised when a provider request exceeds its bounded timeout."""


class ProviderResponseError(ProviderError):
    """Raised when a provider returns an HTTP error or invalid/unparseable output."""


class UnknownProviderError(KeyError):
    """Raised when requesting an unregistered provider name."""


class ProviderCapabilities(BaseModel):
    """Capabilities declared by an AI model provider."""

    model_config = ConfigDict(frozen=True)

    text_generation: bool = True
    structured_output: bool = True
    embeddings: bool = True


class LLMMessage(BaseModel):
    """Single chat message passed to an LLM provider."""

    model_config = ConfigDict(extra="forbid")

    role: Literal["system", "user", "assistant"]
    content: str = Field(..., min_length=1)


class LLMRequest(BaseModel):
    """Provider-independent generation request."""

    model_config = ConfigDict(extra="forbid")

    messages: List[LLMMessage] = Field(..., min_length=1)
    model: Optional[str] = None
    temperature: float = Field(default=0.2, ge=0.0, le=2.0)
    max_tokens: Optional[int] = Field(default=None, ge=1)


class LLMResponse(BaseModel):
    """Standardized response returned by all LLM providers."""

    content: str
    model: str
    provider: str
    usage: Dict[str, int] = Field(default_factory=dict)
    finish_reason: Optional[str] = None
