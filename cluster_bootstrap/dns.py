"""Official DNS / routing registry and the application-side resolver.

The official registry is the *only* routing source the application side is
allowed to read.  Records are versioned by a cluster-wide monotonic
``generation`` and carry the publishing control-plane identity (stable node id
+ instance/incarnation).  A publish becomes *visible* after a configurable
propagation delay, which makes the exact "official routing takeover" instant
observable on a virtual clock.

:class:`AppResolver` models a caching recursive resolver (TTL cache) used by
application processes; :class:`AppRouter` turns a resolved record into a
:class:`RouteDecision`.  Neither class accepts bootstrap addresses — the
type surface has no parameter for them.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .clock import Clock
from .errors import NoOfficialRecord
from .identity import NodeIdentity


@dataclass(frozen=True)
class OfficialRecord:
    """One versioned official routing record for a DNS name."""

    name: str
    generation: int
    publisher: NodeIdentity
    endpoints: tuple[str, ...]
    committed_at: float
    visible_at: float
    ttl: float = 30.0
    reason: str = ""

    def is_visible_at(self, now: float) -> bool:
        return now >= self.visible_at

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "generation": self.generation,
            "publisher": self.publisher.to_dict(),
            "endpoints": list(self.endpoints),
            "committed_at": self.committed_at,
            "visible_at": self.visible_at,
            "ttl": self.ttl,
            "reason": self.reason,
        }


@dataclass
class RouteDecision:
    name: str
    record: OfficialRecord
    endpoint: str
    endpoint_index: int

    @property
    def generation(self) -> int:
        return self.record.generation

    @property
    def publisher(self) -> NodeIdentity:
        return self.record.publisher


class OfficialDNS:
    """Authoritative official record store with propagation visibility."""

    def __init__(self, clock: Clock, propagation_delay: float = 2.0, events=None) -> None:
        self.clock = clock
        self.propagation_delay = propagation_delay
        self.events = events
        # name -> all published records, in publish order
        self.history: dict[str, list[OfficialRecord]] = {}
        self.published_generations: list[int] = []

    def publish(
        self,
        name: str,
        *,
        generation: int,
        publisher: NodeIdentity,
        endpoints: list[str] | tuple[str, ...],
        ttl: float = 30.0,
        reason: str = "",
    ) -> OfficialRecord:
        if not endpoints:
            raise ValueError(f"cannot publish empty endpoint set for {name!r}")
        now = self.clock.now()
        prior = self.history.get(name)
        if prior:
            newest = max(r.generation for r in prior)
            if generation < newest:
                raise ValueError(
                    f"refusing to publish generation {generation} for {name!r}; "
                    f"newest is {newest} (generations must be monotonic)"
                )
        rec = OfficialRecord(
            name=name,
            generation=generation,
            publisher=publisher,
            endpoints=tuple(endpoints),
            committed_at=now,
            visible_at=now + self.propagation_delay,
            ttl=ttl,
            reason=reason,
        )
        self.history.setdefault(name, []).append(rec)
        if generation not in self.published_generations:
            self.published_generations.append(generation)
        if self.events is not None:
            self.events.record(
                "dns.record_published",
                actor=publisher.short,
                name=name,
                generation=generation,
                endpoints=list(endpoints),
                committed_at=now,
                visible_at=rec.visible_at,
                reason=reason,
            )
        return rec

    def publish_batch(
        self,
        *,
        generation: int,
        publisher: NodeIdentity,
        records: dict[str, list[str] | tuple[str, ...]],
        ttl: float = 30.0,
        reason: str = "",
    ) -> list[OfficialRecord]:
        return [
            self.publish(
                name,
                generation=generation,
                publisher=publisher,
                endpoints=endpoints,
                ttl=ttl,
                reason=reason,
            )
            for name, endpoints in records.items()
        ]

    def lookup(self, name: str, now: Optional[float] = None) -> OfficialRecord:
        """Return the newest generation currently visible for ``name``.

        Raises :class:`NoOfficialRecord` before the first visible publication
        (this is the state the application sees during first startup).
        """
        at = self.clock.now() if now is None else float(now)
        candidates = [r for r in self.history.get(name, []) if r.is_visible_at(at)]
        if not candidates:
            raise NoOfficialRecord(f"no visible official record for {name!r} at t={at:g}")
        return max(candidates, key=lambda r: (r.generation, r.committed_at))

    def visible_names(self, now: Optional[float] = None) -> list[str]:
        at = self.clock.now() if now is None else float(now)
        return [name for name in self.history if any(r.is_visible_at(at) for r in self.history[name])]


class AppResolver:
    """Application-side caching resolver.

    The resolver only talks to :class:`OfficialDNS`; it has no knowledge of
    bootstrap addresses.  ``cache_ttl=0`` means every resolve queries the
    authority view (used to pin takeover instants in tests); a positive TTL
    models real recursive caching and is used to show why superseded control
    planes must keep serving during the drain grace.
    """

    def __init__(self, dns: OfficialDNS, clock: Clock, cache_ttl: float = 0.0, events=None) -> None:
        self.dns = dns
        self.clock = clock
        self.cache_ttl = cache_ttl
        self.events = events
        self._cache: dict[str, tuple[OfficialRecord, float]] = {}
        # Every successful resolution, for takeover verification.
        self.observations: list[dict] = []

    def resolve(self, name: str, now: Optional[float] = None, *, force: bool = False) -> OfficialRecord:
        at = self.clock.now() if now is None else float(now)
        cached = self._cache.get(name)
        if not force and cached is not None and at - cached[1] < self.cache_ttl:
            rec = cached[0]
            self.observations.append(
                {"t": at, "name": name, "generation": rec.generation,
                 "publisher": rec.publisher.short, "cached": True}
            )
            return rec
        rec = self.dns.lookup(name, at)  # raises NoOfficialRecord
        self._cache[name] = (rec, at)
        self.observations.append(
            {"t": at, "name": name, "generation": rec.generation,
             "publisher": rec.publisher.short, "cached": False}
        )
        if self.events is not None:
            self.events.record(
                "app.resolved_official",
                actor="app-resolver",
                name=name,
                generation=rec.generation,
                publisher=rec.publisher.short,
                target=rec.endpoints[0],
                cached=False,
            )
        return rec

    def cached(self, name: str) -> Optional[OfficialRecord]:
        item = self._cache.get(name)
        return item[0] if item else None

    def invalidate(self, name: Optional[str] = None) -> None:
        if name is None:
            self._cache.clear()
        else:
            self._cache.pop(name, None)


class AppRouter:
    """Selects an endpoint from an official record.

    Accepts only a DNS name string (or an :class:`OfficialRecord`); passing a
    :class:`~cluster_bootstrap.addresses.BootstrapLease` is a type error by
    construction — application routing has no bootstrap path.
    """

    def __init__(self, resolver: AppResolver, *, selector: str = "first", events=None) -> None:
        self.resolver = resolver
        self.selector = selector
        self.events = events
        self._rr_cursor: dict[str, int] = {}

    def route(self, name_or_record: str | OfficialRecord, now: Optional[float] = None) -> RouteDecision:
        if isinstance(name_or_record, OfficialRecord):
            rec = name_or_record
            name = rec.name
        elif isinstance(name_or_record, str):
            name = name_or_record
            rec = self.resolver.resolve(name, now)
        else:
            raise TypeError(
                "AppRouter routes official DNS names (str) or OfficialRecord only; "
                f"got {type(name_or_record).__name__!r} — bootstrap/temporary addresses "
                "are never valid application routing targets"
            )
        if self.selector == "round_robin":
            i = self._rr_cursor.get(name, 0) % len(rec.endpoints)
            self._rr_cursor[name] = i + 1
        else:
            i = 0
        decision = RouteDecision(name=name, record=rec, endpoint=rec.endpoints[i], endpoint_index=i)
        if self.events is not None:
            self.events.record(
                "app.route_decision",
                actor="app-router",
                name=name,
                generation=rec.generation,
                publisher=rec.publisher.short,
                endpoint=decision.endpoint,
            )
        return decision
