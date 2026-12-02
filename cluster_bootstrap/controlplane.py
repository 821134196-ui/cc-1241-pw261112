"""Control plane and generation handover.

A :class:`ControlPlane` process serves the control-plane API and, once its
storage cluster is formed, publishes official DNS records via
:class:`~cluster_bootstrap.dns.OfficialDNS`.  Each publish batch carries a
monotonic routing ``generation`` and the publisher's
:class:`~cluster_bootstrap.identity.NodeIdentity` (stable node id + fresh
instance/incarnation).

During a rolling handover (new nodes joined / control plane restarted with a
new identity), the OLD control plane stays alive and keeps answering with its
old generation for a bounded drain grace.  :class:`HandoverManager` records the
superseded endpoints and fences (stops) them at the deadline — this is the
verified "old generation briefly still responds, then temporary/legacy address
expires" behavior.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from .clock import Clock
from .dns import OfficialDNS
from .errors import StorageNotReady
from .identity import NodeIdentity
from .transport import InMemoryTransport, Message, Response


@dataclass
class LegacyRoute:
    """A superseded official endpoint kept alive during drain grace."""

    name: str
    endpoint: str
    generation: int
    identity: NodeIdentity
    superseded_at: float
    grace: float
    expires_at: float
    fenced: bool = False
    fence_reason: str = ""

    def is_alive_at(self, now: float) -> bool:
        return not self.fenced and now < self.expires_at


class HandoverManager:
    """Tracks old-generation routes and runs their fence callbacks."""

    def __init__(self, clock: Clock, events=None) -> None:
        self.clock = clock
        self.events = events
        self.legacy: list[LegacyRoute] = []
        self._fence_callbacks: dict[str, Callable[[LegacyRoute], None]] = {}

    def register(
        self,
        *,
        name: str,
        endpoint: str,
        generation: int,
        identity: NodeIdentity,
        grace: float,
        fence: Optional[Callable[[LegacyRoute], None]] = None,
    ) -> LegacyRoute:
        now = self.clock.now()
        route = LegacyRoute(
            name=name,
            endpoint=endpoint,
            generation=generation,
            identity=identity,
            superseded_at=now,
            grace=grace,
            expires_at=now + grace,
        )
        self.legacy.append(route)
        if fence is not None:
            self._fence_callbacks[endpoint] = fence
        if self.events is not None:
            self.events.record(
                "handover.legacy_registered",
                actor="handover-manager",
                name=name,
                endpoint=endpoint,
                old_generation=generation,
                old_identity=identity.short,
                superseded_at=now,
                grace=grace,
                expires_at=route.expires_at,
            )
        return route

    def sweep(self, now: Optional[float] = None) -> list[LegacyRoute]:
        at = self.clock.now() if now is None else float(now)
        fenced: list[LegacyRoute] = []
        for route in self.legacy:
            if not route.fenced and at >= route.expires_at:
                route.fenced = True
                route.fence_reason = "drain grace expired"
                cb = self._fence_callbacks.get(route.endpoint)
                if cb is not None:
                    cb(route)
                if self.events is not None:
                    self.events.record(
                        "handover.legacy_fenced",
                        actor="handover-manager",
                        name=route.name,
                        endpoint=route.endpoint,
                        old_generation=route.generation,
                        old_identity=route.identity.short,
                        expires_at=route.expires_at,
                        at=at,
                    )
                fenced.append(route)
        return fenced

    def active_legacy(self, now: Optional[float] = None) -> list[LegacyRoute]:
        at = self.clock.now() if now is None else float(now)
        return [r for r in self.legacy if r.is_alive_at(at)]


class ControlPlane:
    """A control-plane process: serves app API and publishes official records."""

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        listen: str,
        transport: InMemoryTransport,
        clock: Clock,
        dns: OfficialDNS,
        events=None,
        storage_ready: Optional[Callable[[], bool]] = None,
    ) -> None:
        if identity.role != "control-plane":
            raise ValueError("ControlPlane requires role='control-plane'")
        self.identity = identity
        self.listen = listen
        self.net = transport
        self.clock = clock
        self.dns = dns
        self.events = events
        # Optional structural gate: the control plane may only publish official
        # DNS once its storage cluster has formed (the bootstrap causal order).
        self.storage_ready_provider = storage_ready
        # The generation this live process is currently serving/has published.
        self.serving_generation: int = 0
        self.published: list[dict[str, Any]] = []
        self.started = False
        self.requests: list[dict[str, Any]] = []

    def start(self) -> "ControlPlane":
        self.net.bind(self.listen, self.handle, self.identity)
        self.started = True
        if self.events is not None:
            self.events.record(
                "controlplane.started",
                actor=self.identity.short,
                endpoint=self.listen,
                incarnation=self.identity.incarnation,
            )
        return self

    def stop(self, reason: str = "stopped") -> None:
        if self.started:
            self.net.unbind(self.listen)
            self.started = False
            if self.events is not None:
                self.events.record(
                    "controlplane.stopped",
                    actor=self.identity.short,
                    endpoint=self.listen,
                    generation=self.serving_generation,
                    reason=reason,
                )

    def fence(self, reason: str = "drain grace expired") -> None:
        """Drain and stop this old-generation instance."""
        self.stop(reason=reason)

    def publish_official(
        self,
        generation: int,
        records: dict[str, list[str] | tuple[str, ...]],
        *,
        reason: str = "",
        ttl: float = 30.0,
    ) -> list:
        """Publish a new official batch and mark this process as serving it.

        Raises :class:`StorageNotReady` when a readiness provider is wired and
        reports the storage cluster is not yet formed — the control plane must
        start its storage before it can publish official DNS.
        """
        if self.storage_ready_provider is not None and not self.storage_ready_provider():
            raise StorageNotReady(
                f"control plane {self.identity.short} refuses to publish generation "
                f"{generation}: storage cluster has not reached quorum"
            )
        recs = self.dns.publish_batch(
            generation=generation,
            publisher=self.identity,
            records=records,
            ttl=ttl,
            reason=reason,
        )
        self.serving_generation = generation
        self.published.append(
            {
                "t": self.clock.now(),
                "generation": generation,
                "identity": self.identity.to_dict(),
                "records": {k: list(v) for k, v in records.items()},
                "visible_at": max(r.visible_at for r in recs),
                "reason": reason,
            }
        )
        if self.events is not None:
            self.events.record(
                "controlplane.official_published",
                actor=self.identity.short,
                generation=generation,
                publisher_incarnation=self.identity.incarnation,
                names=list(records),
                visible_at=max(r.visible_at for r in recs),
                reason=reason,
            )
        return recs

    def handle(self, msg: Message) -> Response:
        self.requests.append(
            {"t": self.clock.now(), "type": msg.type, "from": msg.sender.short if msg.sender else None}
        )
        if msg.type in ("app.request", "cp.status", "control.ping"):
            return Response.success(
                {
                    "service": "control-plane",
                    "ok": True,
                    "generation": self.serving_generation,
                    "node_id": self.identity.node_id,
                    "instance_id": self.identity.instance_id,
                    "incarnation": self.identity.incarnation,
                    "endpoint": self.listen,
                    "received": msg.payload,
                },
                responder=self.identity,
            )
        return Response.failure(
            f"unknown control-plane message {msg.type!r}", kind="unknown_message", responder=self.identity
        )

    def call_status(self) -> Response:
        return self.net.call(self.listen, Message(type="cp.status", sender=self.identity))
