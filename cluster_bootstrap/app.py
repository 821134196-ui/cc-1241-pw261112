"""Application side.

An :class:`Application` is constructed with ONLY an :class:`AppResolver` (which
only reads official DNS) and the transport used to reach the resolved official
endpoints.  It has no bootstrap directory, credential, lease or seed address
parameter — by construction the application side cannot read temporary
bootstrap records.  Every outbound call is logged with the exact official
generation and publisher identity it routed to.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .clock import Clock
from .dns import AppResolver, AppRouter
from .identity import NodeIdentity
from .transport import InMemoryTransport, Message, Response


@dataclass
class AppCall:
    t: float
    service: str
    endpoint: str
    generation: int
    publisher_instance: str
    publisher_incarnation: int
    ok: bool
    error: str = ""


class Application:
    def __init__(
        self,
        *,
        app_id: str,
        resolver: AppResolver,
        transport: InMemoryTransport,
        clock: Clock,
        events=None,
    ) -> None:
        self.identity = NodeIdentity(node_id=app_id, role="application")
        self.app_id = app_id
        self.resolver = resolver
        self.router = AppRouter(resolver, events=events)
        self.net = transport
        self.clock = clock
        self.events = events
        self.calls: list[AppCall] = []

    def call(self, service_name: str, payload: Optional[dict[str, Any]] = None, *, now: Optional[float] = None) -> Response:
        """Resolve ``service_name`` from official DNS and call the official endpoint."""
        at = self.clock.now() if now is None else float(now)
        decision = self.router.route(service_name, at)
        msg = Message(
            type="app.request",
            sender=self.identity,
            payload={"service": service_name, "payload": payload or {}},
        )
        try:
            resp = self.net.call(decision.endpoint, msg)
            ok = resp.ok
            error = resp.error
        except Exception as exc:  # endpoint down / unreachable
            resp = Response.failure(str(exc), kind=type(exc).__name__)
            ok = False
            error = str(exc)
        call = AppCall(
            t=at,
            service=service_name,
            endpoint=decision.endpoint,
            generation=decision.generation,
            publisher_instance=decision.publisher.instance_id,
            publisher_incarnation=decision.publisher.incarnation,
            ok=ok,
            error=error,
        )
        self.calls.append(call)
        if self.events is not None:
            self.events.record(
                "app.call",
                actor=self.app_id,
                service=service_name,
                endpoint=decision.endpoint,
                generation=decision.generation,
                publisher=decision.publisher.short,
                ok=ok,
                error=error,
            )
        return resp

    def latest_call(self) -> Optional[AppCall]:
        return self.calls[-1] if self.calls else None
