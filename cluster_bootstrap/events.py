"""Structured event timeline used for verification and the demo report."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterator, Optional

from .clock import Clock


@dataclass(frozen=True)
class Event:
    t: float
    kind: str
    actor: str
    detail: dict[str, Any] = field(default_factory=dict)

    def line(self) -> str:
        detail = " ".join(f"{k}={_fmt(v)}" for k, v in self.detail.items())
        return f"t={self.t:>6.2f}  {self.kind:<34} {self.actor:<28} {detail}".rstrip()


def _fmt(v: Any) -> str:
    if isinstance(v, float):
        return f"{v:g}"
    if isinstance(v, (list, tuple, set, frozenset)):
        return "[" + ",".join(_fmt(x) for x in v) + "]"
    if isinstance(v, dict):
        return "{" + ",".join(f"{k}:{_fmt(x)}" for k, x in v.items()) + "}"
    return str(v)


class Timeline:
    """Append-only ordered event log with convenience queries.

    When bound to a :class:`Clock`, :meth:`record` stamps the current clock
    time automatically.  ``record_at`` is available for scripted/logged times.
    """

    def __init__(self, clock: Optional[Clock] = None) -> None:
        self.clock = clock
        self.events: list[Event] = []

    def bind_clock(self, clock: Clock) -> None:
        self.clock = clock

    def record(self, kind: str, actor: str = "", **detail: Any) -> Event:
        t = self.clock.now() if self.clock is not None else detail.pop("_t", 0.0)
        return self.record_at(t, kind, actor, **detail)

    def record_at(self, t: float, kind: str, actor: str = "", **detail: Any) -> Event:
        ev = Event(t=float(t), kind=kind, actor=actor, detail=detail)
        self.events.append(ev)
        return ev

    def kinds(self) -> list[str]:
        seen: list[str] = []
        for ev in self.events:
            if ev.kind not in seen:
                seen.append(ev.kind)
        return seen

    def all(self, kind: str) -> list[Event]:
        return [e for e in self.events if e.kind == kind]

    def first(self, kind: str) -> Event | None:
        for ev in self.events:
            if ev.kind == kind:
                return ev
        return None

    def last(self, kind: str) -> Event | None:
        for ev in reversed(self.events):
            if ev.kind == kind:
                return ev
        return None

    def __iter__(self) -> Iterator[Event]:
        return iter(self.events)

    def __len__(self) -> int:
        return len(self.events)

    def text(self) -> str:
        return "\n".join(e.line() for e in self.events)
