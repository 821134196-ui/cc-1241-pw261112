"""Process / node identity.

A stable ``node_id`` identifies a member across restarts (e.g. ``storage-1``),
while each process incarnation gets a fresh ``instance_id`` and a monotonic
``incarnation`` counter persisted in the node's state.  Routing *generation*
(``OfficialRecord.generation``) is a separate, cluster-wide epoch for the
official records: together they let the system distinguish an old routing
generation published by an old process identity from the new generation
published by the recovered/new identity.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass


def new_instance_id() -> str:
    return uuid.uuid4().hex[:12]


@dataclass(frozen=True)
class NodeIdentity:
    node_id: str
    role: str  # "storage" | "control-plane" | "bootstrap-supervisor" | "application"
    instance_id: str = ""
    incarnation: int = 1

    def __post_init__(self) -> None:
        if not self.instance_id:
            object.__setattr__(self, "instance_id", new_instance_id())
        if self.incarnation < 1:
            raise ValueError("incarnation must be >= 1")

    @property
    def label(self) -> str:
        return f"{self.role}:{self.node_id}#{self.instance_id[:10]}(inc{self.incarnation})"

    @property
    def short(self) -> str:
        return f"{self.node_id}#{self.instance_id[:8]}"

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "role": self.role,
            "instance_id": self.instance_id,
            "incarnation": self.incarnation,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "NodeIdentity":
        return cls(
            node_id=d["node_id"],
            role=d["role"],
            instance_id=d.get("instance_id", ""),
            incarnation=int(d.get("incarnation", 1)),
        )
