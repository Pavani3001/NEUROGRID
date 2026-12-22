"""Validated agent definition schema and SQLAlchemy model conversion."""

import uuid
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.agents.capabilities import (
    CapabilityRegistry,
    create_default_capability_registry,
)
from app.models.agent import Agent

_FORBIDDEN_CONFIG_KEYS = frozenset(
    {
        "api_key",
        "api_secret",
        "password",
        "secret",
        "token",
        "database_url",
        "redis_url",
        "elasticsearch_api_key",
        "elasticsearch_password",
        "kafka_api_secret",
        "llm_api_key",
    }
)

_DEFAULT_CAPABILITY_REGISTRY = create_default_capability_registry()


def _assert_no_secrets(obj: Any) -> None:
    if isinstance(obj, dict):
        for key, value in obj.items():
            if str(key).lower() in _FORBIDDEN_CONFIG_KEYS:
                raise ValueError(f"Forbidden sensitive key in agent configuration: {key}")
            _assert_no_secrets(value)
    elif isinstance(obj, list):
        for item in obj:
            _assert_no_secrets(item)


class AgentDefinition(BaseModel):
    """Validated runtime configuration for a NEUROGRID AI agent."""

    model_config = ConfigDict(extra="forbid")

    agent_id: uuid.UUID
    name: str = Field(..., min_length=1, max_length=120)
    role: str = Field(..., min_length=1, max_length=100)
    description: Optional[str] = Field(default=None, max_length=2000)
    system_prompt: str = Field(..., min_length=1, max_length=20000)
    provider_name: str = Field(..., min_length=1, max_length=64)
    model_name: Optional[str] = Field(default=None, min_length=1, max_length=120)
    capabilities: List[str] = Field(default_factory=list)
    enabled: bool = True
    configuration: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("capabilities")
    @classmethod
    def validate_capabilities(cls, value: List[str]) -> List[str]:
        return _DEFAULT_CAPABILITY_REGISTRY.validate_many(value)

    @model_validator(mode="after")
    def validate_safe_configuration(self) -> "AgentDefinition":
        _assert_no_secrets(self.configuration)
        return self


def agent_definition_from_model(
    agent: Agent,
    *,
    capability_registry: Optional[CapabilityRegistry] = None,
) -> AgentDefinition:
    """Convert an Agent SQLAlchemy model into a validated AgentDefinition."""
    raw_config = dict(agent.configuration or {})
    raw_caps = raw_config.get("capabilities", [])
    if not isinstance(raw_caps, list):
        raise ValueError("Agent configuration 'capabilities' must be a list.")

    reg = capability_registry or _DEFAULT_CAPABILITY_REGISTRY
    validated_caps = reg.validate_many([str(c) for c in raw_caps])

    return AgentDefinition(
        agent_id=agent.id,
        name=agent.name,
        role=agent.role,
        description=agent.description,
        system_prompt=agent.system_prompt,
        provider_name=agent.model_provider,
        model_name=agent.model_name,
        capabilities=validated_caps,
        enabled=agent.is_active,
        configuration=raw_config,
    )
