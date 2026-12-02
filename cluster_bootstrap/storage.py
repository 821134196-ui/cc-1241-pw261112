"""Storage cluster membership and the storage member agent.

The storage layer is the dependency the control plane must start *before*
publishing official DNS.  Storage nodes discover peers through the
capability-gated bootstrap seed (see :mod:`cluster_bootstrap.bootstrap`); once
introduced they exchange membership views directly at their permanent member
endpoints.

``MembershipBoard`` is the introducer-side committed member set (kept by the
bootstrap supervisor and checkpointed); ``StorageMemberAgent`` is the process
that actually runs on each storage node, persists its own view, answers
membership RPCs and applies incarnation fencing to remote identities.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .clock import Clock
from .errors import StaleIdentity
from .identity import NodeIdentity
from .state import JsonStateStore
from .transport import InMemoryTransport, Message, Response


@dataclass
class MemberRecord:
    node_id: str
    endpoint: str
    identity: NodeIdentity
    joined_at: float
    role: str = "storage"

    def to_dict(self) -> dict:
        return {
            "node_id": self.node_id,
            "endpoint": self.endpoint,
            "identity": self.identity.to_dict(),
            "joined_at": self.joined_at,
            "role": self.role,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "MemberRecord":
        return cls(
            node_id=d["node_id"],
            endpoint=d["endpoint"],
            identity=NodeIdentity.from_dict(d["identity"]),
            joined_at=float(d["joined_at"]),
            role=d.get("role", "storage"),
        )


class IdentityFence:
    """Tracks the highest incarnation observed per stable node id.

    A message from an older incarnation of the same stable node is rejected as
    stale — this is the mechanism that separates an interrupted old process
    identity from the recovered/new identity.
    """

    def __init__(self, events=None) -> None:
        self.events = events
        self.latest_incarnation: dict[str, int] = {}
        self.latest_instance: dict[str, str] = {}

    def observe(self, identity: NodeIdentity, *, where: str = "") -> None:
        prev = self.latest_incarnation.get(identity.node_id)
        if prev is not None and identity.incarnation < prev:
            if self.events is not None:
                self.events.record(
                    "identity.stale_rejected",
                    actor=where or identity.node_id,
                    node_id=identity.node_id,
                    claimed_incarnation=identity.incarnation,
                    known_incarnation=prev,
                    claimed_instance=identity.instance_id,
                )
            raise StaleIdentity(
                f"stale identity {identity.label} from {where}: incarnation "
                f"{identity.incarnation} < observed {prev} for node {identity.node_id!r}"
            )
        if prev is None or identity.incarnation >= prev:
            changed = prev is not None and identity.incarnation > prev
            self.latest_incarnation[identity.node_id] = identity.incarnation
            self.latest_instance[identity.node_id] = identity.instance_id
            if changed and self.events is not None:
                self.events.record(
                    "identity.generation_changed",
                    actor=where or identity.node_id,
                    node_id=identity.node_id,
                    from_incarnation=prev,
                    to_incarnation=identity.incarnation,
                    new_instance=identity.instance_id,
                )

    def known(self, node_id: str) -> bool:
        return node_id in self.latest_incarnation


class MembershipBoard:
    """Committed storage membership view (introducer side)."""

    def __init__(self, cluster_id: str, clock: Clock, events=None) -> None:
        self.cluster_id = cluster_id
        self.clock = clock
        self.events = events
        self.members: dict[str, MemberRecord] = {}
        self.epoch = 0

    def add(self, identity: NodeIdentity, endpoint: str) -> MemberRecord:
        now = self.clock.now()
        existing = self.members.get(identity.node_id)
        if existing is not None and existing.identity.incarnation > identity.incarnation:
            raise StaleIdentity(
                f"refusing older incarnation {identity.incarnation} for existing "
                f"member {identity.node_id!r} (have {existing.identity.incarnation})"
            )
        rec = MemberRecord(
            node_id=identity.node_id,
            endpoint=endpoint,
            identity=identity,
            joined_at=existing.joined_at if existing else now,
        )
        self.members[identity.node_id] = rec
        self.epoch += 1
        if self.events is not None:
            self.events.record(
                "storage.membership_committed",
                actor=identity.short,
                cluster=self.cluster_id,
                node_id=identity.node_id,
                endpoint=endpoint,
                epoch=self.epoch,
                members=sorted(self.members),
                incarnation=identity.incarnation,
            )
        return rec

    def remove(self, node_id: str) -> Optional[MemberRecord]:
        rec = self.members.pop(node_id, None)
        if rec is not None:
            self.epoch += 1
        return rec

    def view(self) -> list[dict[str, Any]]:
        return [
            {
                "node_id": m.node_id,
                "endpoint": m.endpoint,
                "instance_id": m.identity.instance_id,
                "incarnation": m.identity.incarnation,
                "joined_at": m.joined_at,
            }
            for m in sorted(self.members.values(), key=lambda m: m.node_id)
        ]

    def endpoints(self) -> list[str]:
        return [m.endpoint for m in sorted(self.members.values(), key=lambda m: m.node_id)]

    def quorum_ready(self, min_members: int) -> bool:
        return len(self.members) >= min_members

    def to_dict(self) -> dict:
        return {
            "cluster_id": self.cluster_id,
            "epoch": self.epoch,
            "members": [m.to_dict() for m in self.members.values()],
        }

    @classmethod
    def from_dict(cls, state: dict, clock: Clock, events=None) -> "MembershipBoard":
        board = cls(cluster_id=state["cluster_id"], clock=clock, events=events)
        board.epoch = int(state.get("epoch", 0))
        for md in state.get("members", []):
            rec = MemberRecord.from_dict(md)
            board.members[rec.node_id] = rec
        return board


class StorageMemberAgent:
    """A storage node process: persists identity state, serves member RPCs,
    and tracks the cluster view discovered through bootstrap + gossip."""

    def __init__(
        self,
        *,
        identity: NodeIdentity,
        listen: str,
        store: JsonStateStore,
        transport: InMemoryTransport,
        clock: Clock,
        cluster_id: str = "cluster",
        min_quorum: int = 2,
        events=None,
    ) -> None:
        self.identity = identity
        self.listen = listen
        self.store = store
        self.net = transport
        self.clock = clock
        self.cluster_id = cluster_id
        self.min_quorum = min_quorum
        self.events = events
        self.fence = IdentityFence(events=events)
        # Local durable view of peers: node_id -> endpoint
        self.peers: dict[str, str] = {}
        self.membership_epoch = 0
        self.started = False
        self.rpc_log: list[dict[str, Any]] = []
        self._load_state()

    # -- lifecycle / persistence -------------------------------------------

    def _load_state(self) -> None:
        state = self.store.load()
        if state:
            self.cluster_id = state.get("cluster_id", self.cluster_id)
            self.peers = dict(state.get("peers", {}))
            self.membership_epoch = int(state.get("membership_epoch", 0))

    def _checkpoint(self) -> None:
        self.store.save(
            {
                "cluster_id": self.cluster_id,
                "node_id": self.identity.node_id,
                "instance_id": self.identity.instance_id,
                "incarnation": self.identity.incarnation,
                "peers": self.peers,
                "membership_epoch": self.membership_epoch,
            }
        )

    def start(self) -> "StorageMemberAgent":
        self.net.bind(self.listen, self.handle, self.identity)
        self.started = True
        self._checkpoint()
        if self.events is not None:
            self.events.record(
                "storage.started",
                actor=self.identity.short,
                endpoint=self.listen,
                cluster=self.cluster_id,
                incarnation=self.identity.incarnation,
            )
        return self

    def stop(self, reason: str = "stopped") -> None:
        if self.started:
            self.net.unbind(self.listen)
            self.started = False
            if self.events is not None:
                self.events.record(
                    "storage.stopped",
                    actor=self.identity.short,
                    endpoint=self.listen,
                    reason=reason,
                )

    # -- RPC surface ---------------------------------------------------------

    def handle(self, msg: Message) -> Response:
        self.rpc_log.append({"t": self.clock.now(), "type": msg.type, "from": msg.sender.short if msg.sender else None})
        if msg.type == "member.ping":
            return Response.success(
                {
                    "ok": True,
                    "node_id": self.identity.node_id,
                    "endpoint": self.listen,
                    "membership_epoch": self.membership_epoch,
                    "peers": dict(self.peers),
                    "quorum_ready": len(self.peers) + 1 >= self.min_quorum,
                },
                responder=self.identity,
            )
        if msg.type == "member.view":
            return Response.success(
                {
                    "node_id": self.identity.node_id,
                    "endpoint": self.listen,
                    "membership_epoch": self.membership_epoch,
                    "peers": dict(self.peers),
                },
                responder=self.identity,
            )
        return Response.failure(f"unknown storage message {msg.type!r}", kind="unknown_message", responder=self.identity)

    # -- discovery protocol (client side) -----------------------------------

    def register_seed_identity(self, identity: NodeIdentity) -> None:
        """Fence-check the seed/server identity from a bootstrap reply."""
        self.fence.observe(identity, where=f"seed:{self.listen}")

    def learn_members(self, members: list[dict[str, Any]], epoch: int) -> None:
        """Merge a membership view obtained from the introducer/gossip."""
        changed = False
        for m in members:
            nid = m["node_id"]
            ep = m["endpoint"]
            if nid == self.identity.node_id:
                continue
            if self.peers.get(nid) != ep:
                self.peers[nid] = ep
                changed = True
            # Fence the advertised identity if present.
            if "incarnation" in m and "instance_id" in m:
                ident = NodeIdentity(
                    node_id=nid,
                    role="storage",
                    instance_id=m["instance_id"],
                    incarnation=int(m["incarnation"]),
                )
                try:
                    self.fence.observe(ident, where=f"membership:{nid}")
                except StaleIdentity:
                    raise
        if epoch > self.membership_epoch:
            self.membership_epoch = epoch
        if changed:
            self._checkpoint()
            if self.events is not None:
                self.events.record(
                    "storage.peers_learned",
                    actor=self.identity.short,
                    peers=dict(self.peers),
                    epoch=self.membership_epoch,
                )

    def ping_peer(self, endpoint: str) -> Response:
        msg = Message(type="member.ping", sender=self.identity, payload={})
        return self.net.call(endpoint, msg)

    def peer_mesh_ok(self) -> dict[str, bool]:
        """Dial every learned permanent peer endpoint directly."""
        result: dict[str, bool] = {}
        for nid, ep in sorted(self.peers.items()):
            try:
                resp = self.ping_peer(ep)
                result[nid] = resp.ok
            except Exception:
                result[nid] = False
        return result
