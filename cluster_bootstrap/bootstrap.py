"""The bootstrap supervisor — the interruptible, recoverable bootstrap process.

Responsibilities:

* own the :class:`~cluster_bootstrap.addresses.BootstrapDirectory` (temporary
  address leases + component credentials);
* host the temporary seed listeners (``bootstrap://...``) that storage members
  and the control plane use for first discovery;
* run the bootstrap state machine and persist a checkpoint after every phase
  transition so that an interrupted process can be recovered as a NEW identity
  (fresh instance id + bumped incarnation) over the same stable node id;
* commit the storage membership board as joiners arrive and transition to
  ``STORAGE_FORMED`` once the configured quorum is reached;
* close seed listeners when a round reaches its effective expiry (the physical
  side of temporary-address invalidation; the directory gate is the logical
  side).

The supervisor never publishes official DNS itself — it only makes storage
discoverable; the control plane publishes official records after reading the
formed membership.
"""

from __future__ import annotations

from typing import Any, Optional

from .addresses import (
    BootstrapCredential,
    BootstrapDirectory,
    BootstrapLease,
)
from .clock import Clock
from .errors import BootstrapError, StaleIdentity
from .identity import NodeIdentity
from .state import JsonStateStore
from .storage import MembershipBoard
from .transport import InMemoryTransport, Message, Response


PHASE_INIT = "INIT"
PHASE_DISCOVERING = "DISCOVERING"
PHASE_STORAGE_FORMED = "STORAGE_FORMED"
PHASE_READY_FOR_PUBLISH = "READY_FOR_PUBLISH"
PHASE_OFFICIAL_PUBLISHED = "OFFICIAL_PUBLISHED"
PHASE_DECOMMISSIONED = "DECOMMISSIONED"


class BootstrapSupervisor:
    def __init__(
        self,
        *,
        identity: NodeIdentity,
        store: JsonStateStore,
        transport: InMemoryTransport,
        clock: Clock,
        events=None,
        min_members: int = 2,
    ) -> None:
        if identity.role != "bootstrap-supervisor":
            raise ValueError("BootstrapSupervisor requires role='bootstrap-supervisor'")
        self.identity = identity
        self.store = store
        self.net = transport
        self.clock = clock
        self.events = events
        self.min_members = min_members
        self.directory = BootstrapDirectory(clock=clock, events=events)
        self.board: Optional[MembershipBoard] = None
        self.round_id: Optional[str] = None
        self.addresses: list[str] = []
        self.phase = PHASE_INIT
        self.started = False
        self.listener_open: dict[str, bool] = {}
        self.checkpoint_state: dict[str, Any] = {}

    # -- checkpoint ----------------------------------------------------------

    def _checkpoint(self) -> None:
        state = {
            "kind": "bootstrap-supervisor",
            "cluster_id": self.board.cluster_id if self.board else "cluster",
            "identity": self.identity.to_dict(),
            "phase": self.phase,
            "round_id": self.round_id,
            "addresses": list(self.addresses),
            "min_members": self.min_members,
            "updated_at": self.clock.now(),
            "directory": self.directory.export_state(),
            "board": self.board.to_dict() if self.board else None,
            "listener_open": dict(self.listener_open),
        }
        self.store.save(state)
        self.checkpoint_state = state

    def _load_checkpoint(self) -> dict[str, Any]:
        return self.store.load()

    # -- first start ---------------------------------------------------------

    def bootstrap(
        self,
        round_id: str,
        addresses: list[str],
        *,
        cluster_id: str = "cluster",
        generation: int = 1,
        allowed_components=frozenset({"storage-member", "control-plane-bootstrap"}),
        ttl: float = 600.0,
    ) -> list[BootstrapLease]:
        """Fresh first boot: open the round, create the board and bind seeds."""
        if self.store.exists():
            raise RuntimeError(
                f"state file {self.store.path} already exists; use recover() for a restart"
            )
        self.round_id = round_id
        self.addresses = list(addresses)
        self.phase = PHASE_DISCOVERING
        self.board = MembershipBoard(cluster_id, self.clock, events=self.events)
        leases = self.directory.open_round(
            round_id,
            addresses,
            generation=generation,
            allowed_components=allowed_components,
            ttl=ttl,
        )
        for addr in addresses:
            self.net.bind(addr, self.handle, self.identity)
            self.listener_open[addr] = True
        self.started = True
        self._checkpoint()
        if self.events is not None:
            self.events.record(
                "bootstrap.process_started",
                actor=self.identity.short,
                round=round_id,
                addresses=list(addresses),
                incarnation=self.identity.incarnation,
                mode="fresh",
            )
        return leases

    # -- recovery after interruption ----------------------------------------

    def recover(self) -> "BootstrapSupervisor":
        """Resume from the checkpoint left by an interrupted incarnation."""
        state = self._load_checkpoint()
        if not state:
            raise FileNotFoundError(f"no checkpoint at {self.store.path}")
        old_identity = NodeIdentity.from_dict(state["identity"])
        self.checkpoint_state = state
        self.round_id = state["round_id"]
        self.addresses = list(state.get("addresses", []))
        self.phase = state.get("phase", PHASE_DISCOVERING)
        self.min_members = int(state.get("min_members", self.min_members))
        self.directory.load_state(state.get("directory", {}))
        board_state = state.get("board")
        self.board = (
            MembershipBoard.from_dict(board_state, self.clock, events=self.events)
            if board_state
            else MembershipBoard(state.get("cluster_id", "cluster"), self.clock, events=self.events)
        )
        # Rebind the same temporary addresses; the transport now maps them to
        # the NEW identity (new instance id / bumped incarnation).
        for addr in self.addresses:
            self.net.bind(addr, self.handle, self.identity)
            self.listener_open[addr] = True
        self.started = True
        # Persist the recovered incarnation so a later interruption recovers
        # with the next incarnation.
        self._checkpoint()
        if self.events is not None:
            self.events.record(
                "bootstrap.process_recovered",
                actor=self.identity.short,
                round=self.round_id,
                phase=self.phase,
                old_identity=old_identity.short,
                old_incarnation=old_identity.incarnation,
                new_identity=self.identity.short,
                new_incarnation=self.identity.incarnation,
                members=sorted(self.board.members),
                epoch=self.board.epoch,
                mode="recovered",
            )
        return self

    # -- phase control (driven by the orchestration script / control plane) --

    def set_phase(self, phase: str) -> None:
        self.phase = phase
        self._checkpoint()
        if self.events is not None:
            self.events.record("bootstrap.phase", actor=self.identity.short, phase=phase)

    def note_official_published(self, generation: int) -> None:
        self.set_phase(PHASE_OFFICIAL_PUBLISHED)
        if self.events is not None:
            self.events.record(
                "bootstrap.official_published_observed",
                actor=self.identity.short,
                generation=generation,
            )

    def decommission(self, *, grace: float) -> float:
        """Close the current round after official takeover (policy deadline)."""
        assert self.round_id is not None
        deadline = self.directory.close_round(self.round_id, grace=grace)
        self.set_phase(PHASE_DECOMMISSIONED)
        return deadline

    # -- lifecycle ------------------------------------------------------------

    def kill(self, reason: str = "interrupted") -> None:
        """Simulate the bootstrap process being interrupted (SIGKILL-like).

        Checkpoint on disk is left untouched; listeners are unbound.
        """
        for addr in list(self.addresses):
            if self.listener_open.get(addr):
                self.net.unbind(addr)
                self.listener_open[addr] = False
        self.started = False
        if self.events is not None:
            self.events.record(
                "bootstrap.process_killed",
                actor=self.identity.short,
                reason=reason,
                phase=self.phase,
                round=self.round_id,
                incarnation=self.identity.incarnation,
                checkpoint=self.store.path,
            )

    def stop(self, reason: str = "stopped") -> None:
        self.kill(reason=reason)

    def sweep(self, now: Optional[float] = None) -> list[str]:
        """Active reaper: close seed listeners whose round has expired."""
        at = self.clock.now() if now is None else float(now)
        closed: list[str] = []
        for rnd in self.directory.rounds.values():
            expiry = min(self.directory._effective_expiry(l) for l in rnd.leases) if rnd.leases else rnd.deadline
            if expiry is None:
                continue
            if at >= expiry:
                for lease in rnd.leases:
                    addr = lease.address
                    if self.listener_open.get(addr):
                        self.net.unbind(addr)
                        self.listener_open[addr] = False
                        closed.append(addr)
                        if self.events is not None:
                            self.events.record(
                                "bootstrap.seed_listener_closed",
                                actor=self.identity.short,
                                address=addr,
                                round=rnd.round_id,
                                expiry=expiry,
                                at=at,
                            )
        return closed

    # -- RPC handler -----------------------------------------------------------

    def handle(self, msg: Message) -> Response:
        try:
            if msg.type == "bootstrap.join":
                return self._handle_join(msg)
            if msg.type == "bootstrap.discover":
                return self._handle_discover(msg)
            if msg.type == "bootstrap.ping":
                self._authorize_message(msg)
                return Response.success({"ok": True, "phase": self.phase, "round": self.round_id}, responder=self.identity)
            return Response.failure(f"unknown bootstrap message {msg.type!r}", kind="unknown_message", responder=self.identity)
        except BootstrapError as exc:
            return Response.failure(str(exc), kind=type(exc).__name__, responder=self.identity)
        except StaleIdentity as exc:
            return Response.failure(str(exc), kind="StaleIdentity", responder=self.identity)

    def _authorize_message(self, msg: Message) -> BootstrapLease:
        payload = msg.payload
        lease = BootstrapLease.from_dict(payload["lease"])
        credential = BootstrapCredential.from_dict(payload["credential"])
        self.directory.authorize(lease, credential)
        return lease

    def _handle_join(self, msg: Message) -> Response:
        lease = self._authorize_message(msg)
        sender = msg.sender
        if sender is None:
            return Response.failure("join requires sender identity", kind="ProtocolError", responder=self.identity)
        endpoint = msg.payload.get("endpoint")
        if not endpoint:
            return Response.failure("join requires member endpoint", kind="ProtocolError", responder=self.identity)
        assert self.board is not None
        # Fence against older incarnations of the same stable member id.
        existing = self.board.members.get(sender.node_id)
        if existing is not None and sender.incarnation < existing.identity.incarnation:
            raise StaleIdentity(
                f"join from stale {sender.label}; board has incarnation "
                f"{existing.identity.incarnation} for {sender.node_id!r}"
            )
        self.board.add(sender, endpoint)
        if self.phase == PHASE_DISCOVERING and self.board.quorum_ready(self.min_members):
            self.phase = PHASE_STORAGE_FORMED
            self._checkpoint()
            if self.events is not None:
                self.events.record(
                    "bootstrap.storage_quorum_formed",
                    actor=self.identity.short,
                    min_members=self.min_members,
                    members=sorted(self.board.members),
                    epoch=self.board.epoch,
                )
        else:
            self._checkpoint()
        return Response.success(
            {
                "round_id": self.round_id,
                "lease_address": lease.address,
                "phase": self.phase,
                "membership_epoch": self.board.epoch,
                "members": self.board.view(),
                "quorum_ready": self.board.quorum_ready(self.min_members),
                "server_identity": self.identity.to_dict(),
                "official_hint": self._official_hint(),
            },
            responder=self.identity,
        )

    def _handle_discover(self, msg: Message) -> Response:
        self._authorize_message(msg)
        assert self.board is not None
        return Response.success(
            {
                "round_id": self.round_id,
                "phase": self.phase,
                "membership_epoch": self.board.epoch,
                "members": self.board.view(),
                "quorum_ready": self.board.quorum_ready(self.min_members),
                "server_identity": self.identity.to_dict(),
                "official_hint": self._official_hint(),
            },
            responder=self.identity,
        )

    def _official_hint(self) -> Optional[dict]:
        """Optional pointer to the official records once published.

        In the two-address-set scenario the join response carries the current
        official set so a newly joined component receives BOTH address sets in
        one recovery round.  The hint is populated by the orchestration layer
        via :meth:`attach_official_hint` (the supervisor itself does not publish
        DNS).
        """
        return getattr(self, "_official_hint_payload", None)

    def attach_official_hint(self, hint: dict) -> None:
        self._official_hint_payload = hint
        self._checkpoint()
