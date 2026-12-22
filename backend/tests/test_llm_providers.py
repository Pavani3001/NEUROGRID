"""Mocked unit tests for AI model providers, registry, and EmbeddingProvider adapter."""

from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from pydantic import BaseModel

from app.agents import (
    GeminiProvider,
    LLMMessage,
    LLMRequest,
    OpenAICompatibleProvider,
    ProviderEmbeddingAdapter,
    ProviderNotConfiguredError,
    ProviderResponseError,
    ProviderTimeoutError,
    UnknownProviderError,
    create_default_registry,
)
from app.core.config import Settings
from app.services.elasticsearch_vector_service import EmbeddingProvider


class _StructuredPlan(BaseModel):
    step_count: int
    summary: str


def _settings(**overrides) -> Settings:
    defaults = dict(
        _env_file=None,
        LLM_PROVIDER="openai",
        LLM_API_KEY="sk-super-secret-test-key",
        LLM_BASE_URL="https://api.example.com/v1",
        LLM_MODEL="gpt-4o-mini",
        LLM_EMBEDDING_MODEL="text-embedding-3-small",
        LLM_EMBEDDING_DIMENSION=3,
        LLM_REQUEST_TIMEOUT_SECONDS=15.0,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _mock_httpx_client(response=None, side_effect=None):
    client = MagicMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    if side_effect is not None:
        client.post = AsyncMock(side_effect=side_effect)
    else:
        client.post = AsyncMock(return_value=response)
    return client


def test_registry_lookup_custom_registration_and_unknown_provider() -> None:
    """Registry resolves registered providers, supports new ones, and rejects unknown names."""
    registry = create_default_registry()
    assert "openai" in registry.list_providers()

    provider = registry.get("openai", _settings())
    assert isinstance(provider, OpenAICompatibleProvider)
    assert provider.capabilities.text_generation is True
    assert provider.capabilities.structured_output is True
    assert provider.capabilities.embeddings is True

    with pytest.raises(UnknownProviderError):
        registry.get("nonexistent", _settings())

    with pytest.raises(ProviderNotConfiguredError):
        registry.get("openai", Settings(_env_file=None))


@pytest.mark.asyncio
async def test_text_and_structured_generation_with_mocked_http() -> None:
    """OpenAICompatibleProvider handles text generation and structured JSON validation."""
    provider = OpenAICompatibleProvider(_settings())
    req = LLMRequest(messages=[LLMMessage(role="user", content="Summarize status")])

    text_resp = MagicMock(status_code=200)
    text_resp.json.return_value = {
        "model": "gpt-4o-mini",
        "choices": [
            {"message": {"content": "All systems nominal."}, "finish_reason": "stop"}
        ],
        "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15},
    }
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=text_resp),
    ):
        res = await provider.generate_text(req)
    assert res.content == "All systems nominal."
    assert res.provider == "openai"
    assert res.usage["total_tokens"] == 15

    # Structured output valid
    struct_resp = MagicMock(status_code=200)
    struct_resp.json.return_value = {
        "choices": [{"message": {"content": '{"step_count": 3, "summary": "ok"}'}}]
    }
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=struct_resp),
    ):
        parsed = await provider.generate_structured(req, _StructuredPlan)
    assert parsed.step_count == 3
    assert parsed.summary == "ok"

    # Structured output invalid JSON / schema mismatch
    bad_struct_resp = MagicMock(status_code=200)
    bad_struct_resp.json.return_value = {
        "choices": [{"message": {"content": '{"step_count": "not-an-int"}'}}]
    }
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=bad_struct_resp),
    ):
        with pytest.raises(ProviderResponseError, match="schema validation"):
            await provider.generate_structured(req, _StructuredPlan)


@pytest.mark.asyncio
async def test_embeddings_dimension_validation_and_es_adapter() -> None:
    """Embeddings validate dimension/finiteness and integrate via ProviderEmbeddingAdapter."""
    provider = OpenAICompatibleProvider(_settings(LLM_EMBEDDING_DIMENSION=3))
    adapter = ProviderEmbeddingAdapter(provider, dimension=3)
    assert isinstance(adapter, EmbeddingProvider)
    assert adapter.dimension == 3

    emb_resp = MagicMock(status_code=200)
    emb_resp.json.return_value = {
        "data": [{"index": 0, "embedding": [0.1, 0.2, 0.3]}]
    }
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=emb_resp),
    ):
        vec = await adapter.embed_text("hello world")
    assert vec == [0.1, 0.2, 0.3]

    # Wrong dimension rejected
    wrong_dim_resp = MagicMock(status_code=200)
    wrong_dim_resp.json.return_value = {
        "data": [{"index": 0, "embedding": [0.1, 0.2]}]
    }
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=wrong_dim_resp),
    ):
        with pytest.raises(ProviderResponseError, match="dimension mismatch"):
            await adapter.embed_text("hello world")


@pytest.mark.asyncio
async def test_timeout_http_error_and_secret_redaction() -> None:
    """Timeouts and HTTP errors raise safe exceptions without exposing API keys."""
    provider = OpenAICompatibleProvider(_settings())
    req = LLMRequest(messages=[LLMMessage(role="user", content="ping")])

    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(
            side_effect=httpx.ReadTimeout("timed out with sk-super-secret-test-key")
        ),
    ):
        with pytest.raises(ProviderTimeoutError) as exc_to:
            await provider.generate_text(req)
        assert "sk-super-secret-test-key" not in str(exc_to.value)

    err_resp = MagicMock(status_code=401)
    with patch(
        "app.agents.providers.openai_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=err_resp),
    ):
        with pytest.raises(ProviderResponseError) as exc_http:
            await provider.generate_text(req)
        assert "401" in str(exc_http.value)
        assert "sk-super-secret-test-key" not in str(exc_http.value)


@pytest.mark.asyncio
async def test_gemini_registry_text_structured_and_errors() -> None:
    """GeminiProvider integrates with ProviderRegistry and handles text, JSON, 401, 429, timeout, and missing key."""
    registry = create_default_registry()
    assert "gemini" in registry.list_providers()

    with pytest.raises(ProviderNotConfiguredError):
        registry.get("gemini", Settings(_env_file=None, LLM_PROVIDER="gemini"))

    # Missing/non-Gemini LLM_MODEL rejected without hardcoding an outdated model
    with pytest.raises(ProviderNotConfiguredError, match="LLM_MODEL"):
        registry.get(
            "gemini",
            Settings(
                _env_file=None,
                LLM_PROVIDER="gemini",
                LLM_API_KEY="AIza-fake-gemini-key",
                LLM_MODEL="gpt-4o-mini",
            ),
        )

    gemini_settings = Settings(
        _env_file=None,
        LLM_PROVIDER="gemini",
        LLM_API_KEY="AIza-fake-gemini-key",
        LLM_MODEL="gemini-2.5-flash",
        LLM_EMBEDDING_DIMENSION=3,
    )
    provider = registry.get("gemini", gemini_settings)
    assert isinstance(provider, GeminiProvider)
    assert provider.name == "gemini"
    assert provider._base_url == "https://generativelanguage.googleapis.com/v1beta/openai"
    assert provider._default_model == "gemini-2.5-flash"
    assert provider._embedding_model == "gemini-embedding-001"

    req = LLMRequest(messages=[LLMMessage(role="user", content="Hello Gemini")])

    # Text generation
    text_resp = MagicMock(status_code=200)
    text_resp.json.return_value = {
        "model": "gemini-2.5-flash",
        "choices": [{"message": {"content": "Gemini response OK."}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 5, "completion_tokens": 3, "total_tokens": 8},
    }
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=text_resp),
    ):
        res = await provider.generate_text(req)
    assert res.content == "Gemini response OK."
    assert res.provider == "gemini"

    # Structured JSON generation
    struct_resp = MagicMock(status_code=200)
    struct_resp.json.return_value = {
        "choices": [{"message": {"content": '{"step_count": 2, "summary": "gemini"}'}}]
    }
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=struct_resp),
    ):
        parsed = await provider.generate_structured(req, _StructuredPlan)
    assert parsed.step_count == 2
    assert parsed.summary == "gemini"

    # Invalid API key (401) without secret leak
    auth_resp = MagicMock(status_code=401)
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=auth_resp),
    ):
        with pytest.raises(ProviderResponseError) as exc_401:
            await provider.generate_text(req)
        assert "401" in str(exc_401.value)
        assert "AIza-fake-gemini-key" not in str(exc_401.value)

    # Rate limit (429)
    rate_resp = MagicMock(status_code=429)
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=rate_resp),
    ):
        with pytest.raises(ProviderResponseError, match="rate limit"):
            await provider.generate_text(req)

    # Timeout without secret leak
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(
            side_effect=httpx.ReadTimeout("timeout AIza-fake-gemini-key")
        ),
    ):
        with pytest.raises(ProviderTimeoutError) as exc_to:
            await provider.generate_text(req)
        assert "AIza-fake-gemini-key" not in str(exc_to.value)


@pytest.mark.asyncio
async def test_gemini_embeddings_and_dimension_validation() -> None:
    """GeminiProvider calls batchEmbedContents and validates embedding dimensions."""
    provider = GeminiProvider(
        Settings(
            _env_file=None,
            LLM_PROVIDER="gemini",
            LLM_API_KEY="AIza-fake-gemini-key",
            LLM_MODEL="gemini-2.5-flash",
            LLM_EMBEDDING_DIMENSION=3,
        )
    )
    adapter = ProviderEmbeddingAdapter(provider, dimension=3)
    emb_resp = MagicMock(status_code=200)
    emb_resp.json.return_value = {
        "embeddings": [{"values": [0.25, 0.5, 0.75]}]
    }
    mock_client = _mock_httpx_client(response=emb_resp)
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=mock_client,
    ):
        vec = await adapter.embed_text("search query")
    assert vec == [0.25, 0.5, 0.75]
    call_args = mock_client.post.await_args
    assert "models/gemini-embedding-001:batchEmbedContents" in call_args.args[0]
    assert call_args.kwargs["headers"]["x-goog-api-key"] == "AIza-fake-gemini-key"

    # Dimension mismatch rejected
    bad_resp = MagicMock(status_code=200)
    bad_resp.json.return_value = {"embeddings": [{"values": [0.25, 0.5]}]}
    with patch(
        "app.agents.providers.gemini_provider.httpx.AsyncClient",
        return_value=_mock_httpx_client(response=bad_resp),
    ):
        with pytest.raises(ProviderResponseError, match="dimension mismatch"):
            await adapter.embed_text("search query")
