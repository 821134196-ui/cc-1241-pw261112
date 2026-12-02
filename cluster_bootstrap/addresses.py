"""Address sets and the bootstrap authorization gate.

Two strictly separated address families exist in this system:

* :class:`BootstrapLease` — a *temporary* bootstrap address (typically a
  ``bootstrap://...`` seed endpoint) handed out for one bootstrap round.  It is
  usable only by components that (a) hold a :class:`BootstrapCredential` issued
  for a designated component role and (b) are listed in the lease's
  ``allowed_components``, and only before the lease's effective expiry.
* :class:`OfficialRecord` — a versioned record in the official DNS/routing
  registry.  The application side sees nothing else.

Expiry semantics (all times on the injected clock):

* ``ttl_expires_at = issued_at + ttl`` is the natural lease lifetime;
* when a round is decommissioned after official takeover, the round deadline
  becomes ``closed_at + drain_grace``;
* the effective expiry is ``min(ttl_expires_at, round_deadline)`` and validity
  is ``now < expires_at`` — the expiry instant itself is already invalid.
"""

from __future__ import annotations

import secrets
from dataclasses import dataclass, field
from typing import Optional

from .errors import BootstrapExpired, BootstrapUnauthorized


# Component roles that are allowed to hold bootstrap credentials.  The
# application role is deliberately absent: application processes never receive
# a bootstrap credential and therefore can never present a bootstrap address.
DESIGNATED_COMPONENTS = frozenset(
    {
        "storage-member",
        "control-plane-bootstrap",
        "bootstrap-supervisor",
    }
)

APPLICATION_COMPONENT = "application"


@dataclass(frozen=True)
class BootstrapCredential:
    """Out-of-band provisioned bootstrap token for one component owner."""

    component: str
    owner: str
    secret: str

    @classmethod
    def mint(cls, component: str, owner: str) -> "BootstrapCredential":
        return cls(component=component, owner=owner, secret="btok_" + secrets.token_hex(12))

    def to_dict(self) -> dict:
        return {"component": self.component, "owner": self.owner, "secret": self.secret}

    @classmethod
    def from_dict(cls, d: dict) -> "BootstrapCredential":
        return cls(component=d["component"], owner=d["owner"], secret=d["secret"])


@dataclass(frozen=True)
class BootstrapLease:
    """A time-bounded claim on one temporary bootstrap address."""

    round_id: str
    address: str
    allowed_components: frozenset[str]
    issued_at: float
    ttl: float
    ttl_expires_at: float
    generation: int = 1
    # Set by the directory when the round is decommissioned:
    round_deadline: Optional[float] = None

    @property
    def effective_expires_at(self) -> float:
        deadline = self.ttl_expires_at
        if self.round_deadline is not None:
            deadline = min(deadline, self.round_deadline)
        return deadline

    def is_valid_at(self, now: float) -> bool:
        return now < self.effective_expires_at

    def to_dict(self) -> dict:
        return {
            "round_id": self.round_id,
            "address": self.address,
            "allowed_components": sorted(self.allowed_components),
            "issued_at": self.issued_at,
            "ttl": self.ttl,
            "ttl_expires_at": self.ttl_expires_at,
            "generation": self.generation,
            "round_deadline": self.round_deadline,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "BootstrapLease":
        return cls(
            round_id=d["round_id"],
            address=d["address"],
            allowed_components=frozenset(d["allowed_components"]),
            issued_at=float(d["issued_at"]),
            ttl=float(d["ttl"]),
            ttl_expires_at=float(d["ttl_expires_at"]),
            generation=int(d.get("generation", 1)),
            round_deadline=d.get("round_deadline"),
        )


@dataclass
class RoundState:
    round_id: str
    generation: int
    leases: list[BootstrapLease] = field(default_factory=list)
    opened_at: float = 0.0
    ttl: float = 0.0
    closed_at: Optional[float] = None
    grace: Optional[float] = None
    deadline: Optional[float] = None

    def addresses(self) -> list[str]:
        return [lease.address for lease in self.leases]

    def to_dict(self) -> dict:
        return {
            "round_id": self.round_id,
            "generation": self.generation,
            "opened_at": self.opened_at,
            "ttl": self.ttl,
            "closed_at": self.closed_at,
            "grace": self.grace,
            "deadline": self.deadline,
            "leases": [lease.to_dict() for lease in self.leases],
        }

    @classmethod
    def from_dict(cls, d: dict) -> "RoundState":
        return cls(
            round_id=d["round_id"],
            generation=int(d["generation"]),
            leases=[BootstrapLease.from_dict(x) for x in d.get("leases", [])],
            opened_at=float(d["opened_at"]),
            ttl=float(d["ttl"]),
            closed_at=d.get("closed_at"),
            grace=d.get("grace"),
            deadline=d.get("deadline"),
        )


class BootstrapDirectory:
    """Authority that issues credentials/leases and enforces the gate.

    The directory is normally owned by the bootstrap supervisor process; its
    round + credential state is checkpointed so a recovered supervisor can
    re-validate the same outstanding claims.
    """

    def __init__(self, clock=None, events=None) -> None:
        self.clock = clock
        self.events = events
        self._credentials: dict[str, BootstrapCredential] = {}
        self._by_owner: dict[str, BootstrapCredential] = {}
        self.rounds: dict[str, RoundState] = {}

    def _now(self) -> float:
        return self.clock.now() if self.clock is not None else 0.0

    # -- credential provisioning -------------------------------------------

    def issue_credential(self, component: str, owner: str) -> BootstrapCredential:
        if component == APPLICATION_COMPONENT or component not in DESIGNATED_COMPONENTS:
            raise BootstrapUnauthorized(
                f"component {component!r} is not a designated bootstrap component; "
                "application-side processes may only read official records"
            )
        cred = BootstrapCredential.mint(component, owner)
        self._credentials[cred.secret] = cred
        self._by_owner[owner] = cred
        if self.events is not None:
            self.events.record(
                "bootstrap.credential_issued",
                actor="bootstrap-directory",
                component=component,
                owner=owner,
            )
        return cred

    def credential_for(self, owner: str) -> Optional[BootstrapCredential]:
        return self._by_owner.get(owner)

    def _check_credential(self, credential: Optional[BootstrapCredential]) -> BootstrapCredential:
        if credential is None:
            raise BootstrapUnauthorized("missing bootstrap credential")
        known = self._credentials.get(credential.secret)
        if known is None or known != credential:
            raise BootstrapUnauthorized("unknown or revoked bootstrap credential")
        return known

    # -- round / lease management ------------------------------------------

    def open_round(
        self,
        round_id: str,
        addresses: list[str],
        *,
        generation: int = 1,
        allowed_components: frozenset[str] | set[str] = DESIGNATED_COMPONENTS,
        ttl: float = 300.0,
    ) -> list[BootstrapLease]:
        if round_id in self.rounds:
            raise ValueError(f"bootstrap round {round_id!r} already open")
        allowed = frozenset(allowed_components)
        unknown = allowed - DESIGNATED_COMPONENTS
        if unknown:
            raise BootstrapUnauthorized(f"allowed components not designated: {sorted(unknown)}")
        now = self._now()
        leases = [
            BootstrapLease(
                round_id=round_id,
                address=addr,
                allowed_components=allowed,
                issued_at=now,
                ttl=ttl,
                ttl_expires_at=now + ttl,
                generation=generation,
            )
            for addr in addresses
        ]
        self.rounds[round_id] = RoundState(
            round_id=round_id,
            generation=generation,
            leases=leases,
            opened_at=now,
            ttl=ttl,
        )
        if self.events is not None:
            self.events.record(
                "bootstrap.round_opened",
                actor="bootstrap-directory",
                round=round_id,
                generation=generation,
                addresses=list(addresses),
                allowed=sorted(allowed),
                ttl=ttl,
                issued_at=now,
                ttl_expires_at=now + ttl,
            )
        return leases

    def close_round(self, round_id: str, *, grace: float) -> float:
        """Begin decommissioning a round after official takeover.

        Every lease of the round becomes invalid at ``now + grace`` (the drain
        window).  Returns the effective expiry instant.
        """
        rnd = self.rounds.get(round_id)
        if rnd is None:
            raise KeyError(f"unknown bootstrap round {round_id!r}")
        now = self._now()
        deadline = now + grace
        rnd.closed_at = now
        rnd.grace = grace
        rnd.deadline = deadline
        for lease in rnd.leases:
            object.__setattr__(lease, "round_deadline", deadline)
        if self.events is not None:
            self.events.record(
                "bootstrap.round_decommissioned",
                actor="bootstrap-directory",
                round=round_id,
                closed_at=now,
                grace=grace,
                expires_at=deadline,
            )
        return deadline

    def round_expiry(self, round_id: str) -> Optional[float]:
        rnd = self.rounds.get(round_id)
        if rnd is None or not rnd.leases:
            return rnd.deadline if rnd else None
        return min(self._effective_expiry(l) for l in rnd.leases)

    def _effective_expiry(self, lease: BootstrapLease) -> float:
        # The round state in the directory is the source of truth for the
        # decommission deadline (it survives supervisor recovery); the lease's
        # own fields carry the natural TTL and any deadline known at issue.
        expiry = lease.effective_expires_at
        rnd = self.rounds.get(lease.round_id)
        if rnd is not None and rnd.deadline is not None:
            expiry = min(expiry, rnd.deadline)
        return expiry

    def is_expired(self, lease: BootstrapLease, now: Optional[float] = None) -> bool:
        at = self._now() if now is None else float(now)
        return at >= self._effective_expiry(lease)

    # -- the gate -----------------------------------------------------------

    def authorize(
        self,
        lease: BootstrapLease,
        credential: Optional[BootstrapCredential],
        now: Optional[float] = None,
    ) -> str:
        """Validate a bootstrap use and return the permitted address.

        Raises :class:`BootstrapUnauthorized` for missing/unknown credentials or
        disallowed component roles and :class:`BootstrapExpired` once the lease
        has reached its effective expiry instant (boundary inclusive).
        """
        at = self._now() if now is None else float(now)
        cred = self._check_credential(credential)
        if cred.component not in lease.allowed_components:
            raise BootstrapUnauthorized(
                f"component {cred.component!r} (owner={cred.owner!r}) is not permitted "
                f"to use bootstrap address {lease.address!r} for round {lease.round_id}"
            )
        expiry = self._effective_expiry(lease)
        if at >= expiry:
            raise BootstrapExpired(
                f"bootstrap address {lease.address!r} (round {lease.round_id}) expired at "
                f"t={expiry:g}; attempted use at t={at:g}"
            )
        if self.events is not None:
            self.events.record(
                "bootstrap.address_authorized",
                actor=cred.owner,
                address=lease.address,
                component=cred.component,
                round=lease.round_id,
                at=at,
                expires_at=expiry,
            )
        return lease.address

    # -- persistence for supervisor recovery --------------------------------

    def export_state(self) -> dict:
        return {
            "credentials": [c.to_dict() for c in self._credentials.values()],
            "rounds": [r.to_dict() for r in self.rounds.values()],
        }

    def load_state(self, state: dict) -> None:
        self._credentials.clear()
        self._by_owner.clear()
        self.rounds.clear()
        for cd in state.get("credentials", []):
            cred = BootstrapCredential.from_dict(cd)
            self._credentials[cred.secret] = cred
            self._by_owner[cred.owner] = cred
        for rd in state.get("rounds", []):
            rnd = RoundState.from_dict(rd)
            self.rounds[rnd.round_id] = rnd
            # Re-link the frozen lease objects' deadline view (dataclass is
            # frozen but round_deadline is already serialized on each lease).


@dataclass
class AddressSet:
    """One coherent set of addresses delivered to a component."""

    kind: str  # "bootstrap-temporary" | "official"
    source: str
    entries: list[str]
    received_at: float = 0.0
    generation: Optional[int] = None
    expires_at: Optional[float] = None
    round_id: Optional[str] = None

    def describe(self) -> str:
        tail = []
        if self.generation is not None:
            tail.append(f"gen={self.generation}")
        if self.expires_at is not None:
            tail.append(f"expires_at={self.expires_at:g}")
        if self.round_id:
            tail.append(f"round={self.round_id}")
        return f"{self.kind}[{self.source}] {self.entries} " + " ".join(tail)


class ComponentAddressBook:
    """The address book of a component that may legitimately hold BOTH sets.

    A designated bootstrap component (e.g. a newly joining storage node) can
    receive the temporary bootstrap set for discovery AND an official set
    (carried in the join response / read from DNS).  The application side never
    builds such a book: it only ever sees the official set via its resolver.
    """

    def __init__(self) -> None:
        self.sets: list[AddressSet] = []

    def receive_bootstrap(
        self,
        leases: list[BootstrapLease],
        now: float,
        *,
        expires_at: Optional[float] = None,
        source: str = "bootstrap-supervisor",
    ) -> AddressSet:
        leases = list(leases)
        if expires_at is None and leases:
            expires_at = min(l.effective_expires_at for l in leases)
        rnd = leases[0].round_id if leases else None
        s = AddressSet(
            kind="bootstrap-temporary",
            source=source,
            entries=[l.address for l in leases],
            received_at=now,
            expires_at=expires_at,
            round_id=rnd,
        )
        self.sets.append(s)
        return s

    def receive_official_hint(self, hint: dict, now: float, *, source: str = "official-dns") -> AddressSet:
        """Ingest an official snapshot shaped as ``{"official": {name: body}}``.

        ``body`` is ``{"generation": int, "endpoints": [...]}`` (as attached
        by the orchestration layer / returned in a bootstrap join response).
        """
        official = hint.get("official", hint) if isinstance(hint, dict) else {}
        entries: list[str] = []
        generation: Optional[int] = None
        for _name, body in official.items():
            entries.extend(body.get("endpoints", []))
            g = body.get("generation")
            if g is not None:
                generation = max(generation or 0, int(g))
        s = AddressSet(
            kind="official",
            source=source,
            entries=entries,
            received_at=now,
            generation=generation,
        )
        self.sets.append(s)
        return s

    @property
    def bootstrap_set(self) -> Optional[AddressSet]:
        for s in self.sets:
            if s.kind == "bootstrap-temporary":
                return s
        return None

    @property
    def official_set(self) -> Optional[AddressSet]:
        for s in self.sets:
            if s.kind == "official":
                return s
        return None

    def has_both(self) -> bool:
        return self.bootstrap_set is not None and self.official_set is not None and bool(self.bootstrap_set.entries) and bool(self.official_set.entries)

