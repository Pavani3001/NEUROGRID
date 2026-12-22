"""Registry for AI model provider factories."""

from typing import Callable, Dict, List

from app.agents.providers.base import BaseLLMProvider
from app.agents.providers.gemini_provider import GeminiProvider
from app.agents.providers.openai_provider import OpenAICompatibleProvider
from app.agents.schemas import UnknownProviderError
from app.core.config import Settings

ProviderFactory = Callable[[Settings], BaseLLMProvider]


class ProviderRegistry:
    """Thread-safe registry mapping provider names to factory functions."""

    def __init__(self) -> None:
        self._factories: Dict[str, ProviderFactory] = {}

    def register(self, name: str, factory: ProviderFactory) -> None:
        clean = name.strip().lower()
        if not clean:
            raise ValueError("Provider name must be non-empty.")
        self._factories[clean] = factory

    def get(self, name: str, settings: Settings) -> BaseLLMProvider:
        clean = name.strip().lower()
        factory = self._factories.get(clean)
        if factory is None:
            raise UnknownProviderError(f"Unknown LLM provider: '{name}'")
        return factory(settings)

    def list_providers(self) -> List[str]:
        return sorted(self._factories.keys())


def create_default_registry() -> ProviderRegistry:
    """Return a ProviderRegistry pre-populated with built-in providers."""
    registry = ProviderRegistry()
    registry.register("openai", OpenAICompatibleProvider)
    registry.register("gemini", GeminiProvider)
    return registry
