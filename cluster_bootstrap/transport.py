"""Deterministic in-process message transport with bind/kill semantics.

The transport models the small cluster's network: services bind an endpoint
address to their current process identity; synchronous RPC calls deliver a
:class:`Message` to the bound handler and return a :class:`Response`.  Killing a
process unbind its address, so later calls fail with
:class:`EndpointUnreachable` — this is how process interruption and listener
closure are simulated without sockets or real sleeps.

Messages carry the sender's :class:`~cluster_bootstrap.identity.NodeIdentity` so
receivers can apply incarnation fencing (old generation vs new identity).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .errors import EndpointUnreachable, ProtocolError
from .identity import NodeIdentity


@dataclass
class Message:
    type: str
    sender: Optional[NodeIdentity] = None
    payload: dict[str, Any] = field(default_factory=dict)
    msg_id: str = ""

    def to_dict(self) -> dict:
        return {
            "type": self.type,
            "sender": self.sender.to_dict() if self.sender else None,
            "payload": self.payload,
            "msg_id": self.msg_id,
        }


@dataclass
class Response:
    ok: bool
    payload: dict[str, Any] = field(default_factory=dict)
    error: str = ""
    error_kind: str = ""
    responder: Optional[NodeIdentity] = None

    @classmethod
    def success(cls, payload: dict[str, Any], responder: Optional[NodeIdentity] = None) -> "Response":
        return cls(ok=True, payload=payload, responder=responder)

    @classmethod
    def failure(cls, error: str, kind: str = "error", responder: Optional[NodeIdentity] = None) -> "Response":
        return cls(ok=False, error=error, error_kind=kind, responder=responder)

    def raise_for_status(self) -> dict[str, Any]:
        if not self.ok:
            raise ProtocolError(f"{self.error_kind}: {self.error}")
        return self.payload


Handler = Callable[[Message], Response]


class InMemoryTransport:
    """Maps endpoint addresses to live service handlers."""

    def __init__(self, events=None) -> None:
        self.events = events
        self._handlers: dict[str, Handler] = {}
        self._owners: dict[str, NodeIdentity] = {}
        self.calls: list[dict[str, Any]] = []

    def bind(self, address: str, handler: Handler, identity: NodeIdentity) -> None:
        if address in self._handlers:
            old = self._owners.get(address)
            if old is not None and old is not identity:
                raise RuntimeError(
                    f"address {address!r} already bound by {old.label}; "
                    "must unbind the old incarnation first"
                )
        self._handlers[address] = handler
        self._owners[address] = identity

    def unbind(self, address: str) -> Optional[NodeIdentity]:
        owner = self._owners.pop(address, None)
        self._handlers.pop(address, None)
        return owner

    def is_bound(self, address: str) -> bool:
        return address in self._handlers

    def owner(self, address: str) -> Optional[NodeIdentity]:
        return self._owners.get(address)

    def addresses(self) -> list[str]:
        return sorted(self._handlers)

    def call(self, dst: str, message: Message) -> Response:
        self.calls.append(
            {
                "dst": dst,
                "type": message.type,
                "sender": message.sender.label if message.sender else None,
            }
        )
        handler = self._handlers.get(dst)
        if handler is None:
            raise EndpointUnreachable(f"no live process bound to {dst!r}")
        return handler(message)

    def try_call(self, dst: str, message: Message) -> Optional[Response]:
        """Like :meth:`call` but returns ``None`` when the endpoint is down."""
        if dst not in self._handlers:
            return None
        return self.call(dst, message)
