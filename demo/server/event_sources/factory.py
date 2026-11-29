"""Configuration factory for industrial event providers."""

from typing import Any, Mapping, Optional

from .event_interface import I3XEventProvider


class EventProviderFactory:
    """Create the independently configured event provider, when enabled."""

    @staticmethod
    def create_event_provider(
        events_config: Optional[Mapping[str, Any]],
    ) -> Optional[I3XEventProvider]:
        config = dict(events_config or {})
        if not config.get("enabled", False):
            return None

        provider = config.get("provider")
        if not isinstance(provider, Mapping):
            raise ValueError("events.provider must be configured when events are enabled")

        provider_type = str(provider.get("type", "")).strip().lower()
        provider_config = provider.get("config", {})
        if not isinstance(provider_config, Mapping):
            raise ValueError("events.provider.config must be an object")

        if provider_type in {"postgres", "postgresql"}:
            from .postgres.postgres_event_provider import PostgresEventProvider

            return PostgresEventProvider(provider_config)

        raise ValueError(f"Unsupported event provider type: {provider_type or '<empty>'}")

    @staticmethod
    def get_supported_types() -> list[str]:
        return ["postgres"]
