"""Time abstraction.

The whole simulation is driven by a virtual clock so that TTL / grace /
propagation boundaries can be asserted at exact instants.  A real clock adapter
is provided for future live-transport usage; the acceptance tests only use
:class:`VirtualClock`.
"""

from __future__ import annotations

import time
from typing import Protocol


class Clock(Protocol):
    def now(self) -> float:
        """Current time in seconds (monotonic-ish; test clocks start at 0)."""
        ...


class VirtualClock:
    """Manually advanced clock.  All arithmetic uses plain float seconds."""

    __slots__ = ("_t",)

    def __init__(self, start: float = 0.0) -> None:
        self._t = float(start)

    def now(self) -> float:
        return self._t

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("cannot move a virtual clock backwards")
        self._t += float(seconds)
        return self._t

    def advance_to(self, target: float) -> float:
        if target < self._t:
            raise ValueError(f"cannot advance clock to {target} from {self._t}")
        self._t = float(target)
        return self._t

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"VirtualClock(t={self._t:g})"


class SystemClock:
    """Real monotonic clock adapter (used by a potential live transport)."""

    def now(self) -> float:
        return time.monotonic()
