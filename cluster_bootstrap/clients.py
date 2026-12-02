"""Client-side protocol helpers for bootstrap discovery.

These functions are the only way storage members / the control plane talk to a
bootstrap seed: every request carries the lease claim and the component
credential; the supervisor's handler enforces the gate server-side.  A
successful reply is fence-checked against the sender identity.
"""

from __future__ import annotations

from typing import Optional

from .addresses import BootstrapCredential, BootstrapLease
from .identity import NodeIdentity
from .storage import IdentityFence
from .transport import InMemoryTransport, Message, Response


def _bootstrap_message(
    kind: str,
    identity: NodeIdentity,
    lease: BootstrapLease,
    credential: BootstrapCredential,
    extra: Optional[dict] = None,
) -> Message:
    payload = {
        "lease": lease.to_dict(),
        "credential": credential.to_dict(),
    }
    if extra:
        payload.update(extra)
    return Message(type=kind, sender=identity, payload=payload)


def storage_join(
    agent,
    seed: str,
    lease: BootstrapLease,
    credential: BootstrapCredential,
) -> Response:
    """Storage member join through the temporary bootstrap address."""
    msg = _bootstrap_message(
        "bootstrap.join",
        agent.identity,
        lease,
        credential,
        {"endpoint": agent.listen},
    )
    resp = agent.net.call(seed, msg)
    if resp.ok:
        server = NodeIdentity.from_dict(resp.payload["server_identity"])
        agent.register_seed_identity(server)
        agent.learn_members(resp.payload["members"], resp.payload["membership_epoch"])
    return resp


def bootstrap_discover(
    identity: NodeIdentity,
    net: InMemoryTransport,
    seed: str,
    lease: BootstrapLease,
    credential: BootstrapCredential,
    fence: Optional[IdentityFence] = None,
    *,
    where: str = "bootstrap-seed",
) -> Response:
    """Discover the current storage membership through a bootstrap seed."""
    msg = _bootstrap_message("bootstrap.discover", identity, lease, credential)
    resp = net.call(seed, msg)
    if resp.ok and fence is not None:
        fence.observe(NodeIdentity.from_dict(resp.payload["server_identity"]), where=where)
    return resp


def bootstrap_ping(
    identity: NodeIdentity,
    net: InMemoryTransport,
    seed: str,
    lease: BootstrapLease,
    credential: BootstrapCredential,
) -> Response:
    """Authenticated liveness probe against a bootstrap address."""
    msg = _bootstrap_message("bootstrap.ping", identity, lease, credential)
    return net.call(seed, msg)
