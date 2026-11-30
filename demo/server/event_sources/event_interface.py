"""Backend-neutral interface for the Industrial Events extension.

The HTTP adapter owns wire validation and envelopes. Providers own durable event
state and return plain Python mappings so a future Kafka or NATS implementation
does not change the public API layer.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, AsyncIterator, Dict, List, Mapping, Optional, Union

if TYPE_CHECKING:
    from .security import EventScope

Scope = Union[str, "EventScope"]


@dataclass(frozen=True)
class EventProviderCapabilities:
    """Capabilities implemented and verified by an event provider.

    ``baseline`` is internal. The v0.4 wire contract has no partial-baseline
    capability flags, so an extension is not advertised until every mandatory
    baseline event operation is available.
    """

    baseline: bool = False
    version: str = "0.4.0"
    declarations: bool = False
    publish: bool = False
    payload_filter: bool = False
    replay: bool = False
    resume: bool = False
    stream: bool = False

    def as_public_dict(self) -> Optional[Dict[str, Any]]:
        """Return the exact ``/info`` events shape, or ``None`` if not ready."""

        if not self.baseline:
            return None
        return {
            "version": self.version,
            "declarations": self.declarations,
            "publish": self.publish,
            "payloadFilter": self.payload_filter,
            "replay": self.replay,
            "resume": self.resume,
            "stream": self.stream,
        }


class EventProviderError(RuntimeError):
    """Provider failure that can be mapped to the extension error envelope."""

    def __init__(self, status: int, code: str, detail: str):
        super().__init__(detail)
        self.status = status
        self.code = code
        self.detail = detail


class EventProviderConfigurationError(RuntimeError):
    """Invalid or incomplete provider startup configuration."""


class I3XEventProvider(ABC):
    """Storage and delivery boundary for first-class industrial events.

    Default operation implementations deliberately fail with 501. This permits
    providers to be built in phases while keeping capability advertisement honest.
    """

    provider_name = "event-provider"

    def bind_object_model(self, instance_source, type_source) -> None:
        """Supply the running exploratory object model to declaration-capable providers."""

    @property
    @abstractmethod
    def capabilities(self) -> EventProviderCapabilities:
        """Return only operations implemented and verified by this provider."""

    @abstractmethod
    async def start(self) -> None:
        """Open resources and verify the provider is ready."""

    @abstractmethod
    async def stop(self) -> None:
        """Close resources without discarding durable state."""

    @abstractmethod
    async def health(self) -> Mapping[str, Any]:
        """Return a non-secret provider health summary."""

    def _unsupported(self, operation: str) -> None:
        raise EventProviderError(
            501,
            "CAPABILITY_UNSUPPORTED",
            f"Industrial event operation is not implemented: {operation}",
        )

    async def list_event_types(
        self,
        *,
        namespace_uri: Optional[str] = None,
        element_id: Optional[str] = None,
        version: Optional[int] = None,
        principal_id: str,
        scope_id: Scope,
    ) -> List[Mapping[str, Any]]:
        self._unsupported("list_event_types")

    async def list_event_declarations(
        self,
        *,
        filters: Mapping[str, Any],
        principal_id: str,
        scope_id: Scope,
    ) -> List[Mapping[str, Any]]:
        self._unsupported("list_event_declarations")

    async def publish_event(
        self, event: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        self._unsupported("publish_event")

    async def get_event(
        self, event_id: str, *, principal_id: str, scope_id: Scope
    ) -> Optional[Mapping[str, Any]]:
        self._unsupported("get_event")

    async def query_events(
        self, query: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        self._unsupported("query_events")

    async def create_subscription(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        self._unsupported("create_subscription")

    async def list_subscriptions(
        self, client_id: str, *, principal_id: str, scope_id: Scope
    ) -> List[Mapping[str, Any]]:
        self._unsupported("list_subscriptions")

    async def register(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        self._unsupported("register")

    async def unregister(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        self._unsupported("unregister")

    async def acknowledge(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        self._unsupported("acknowledge")

    async def sync(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> Mapping[str, Any]:
        self._unsupported("sync")

    async def stream(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> AsyncIterator[Mapping[str, Any]]:
        self._unsupported("stream")

    async def delete_subscription(
        self, request: Mapping[str, Any], *, principal_id: str, scope_id: Scope
    ) -> None:
        self._unsupported("delete_subscription")
