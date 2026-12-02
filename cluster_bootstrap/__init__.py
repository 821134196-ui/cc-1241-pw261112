"""Small-cluster bootstrap with capability-scoped temporary addresses and
generationed official DNS records.

The package is a deterministic, transport-agnostic reference implementation of
the bootstrap flow described in the task:

* storage nodes discover each other through temporary *bootstrap addresses*
  that are only usable by designated components holding a bootstrap credential;
* the control plane starts from the formed storage cluster and then publishes
  *official DNS records* carrying a routing generation and a publisher
  identity (stable node id + per-incarnation instance id);
* the application side can only read official records and therefore switches
  routing to the official set at a precisely observable takeover instant;
* bootstrap addresses expire at a policy-defined deadline (natural TTL or
  round decommission + drain grace), and superseded control-plane generations
  keep answering for a bounded grace window before being fenced.

All timing goes through :class:`~cluster_bootstrap.clock.Clock` so the three
acceptance scenarios can assert exact takeover/expiry boundaries without real
sleeps.
"""

from .clock import Clock, VirtualClock
from .errors import (
    BootstrapError,
    BootstrapExpired,
    BootstrapUnauthorized,
    EndpointUnreachable,
    NoOfficialRecord,
    StaleIdentity,
    StorageNotReady,
)
from .identity import NodeIdentity
from .addresses import (
    BootstrapCredential,
    BootstrapLease,
    ComponentAddressBook,
    AddressSet,
)
from .events import Event, Timeline
from .dns import OfficialDNS, AppResolver, AppRouter, OfficialRecord, RouteDecision
from .transport import InMemoryTransport, Message, Response
from .storage import StorageMemberAgent, MembershipBoard, MemberRecord, IdentityFence
from .bootstrap import BootstrapSupervisor
from .controlplane import ControlPlane, HandoverManager, LegacyRoute
from .app import Application
from .world import Harness
from .scenarios import (
    ScenarioReport,
    Check,
    run_first_boot,
    run_interrupted_recovery,
    run_two_address_sets,
    run_all_scenarios,
)

__all__ = [
    "Clock",
    "VirtualClock",
    "BootstrapError",
    "BootstrapExpired",
    "BootstrapUnauthorized",
    "EndpointUnreachable",
    "NoOfficialRecord",
    "StaleIdentity",
    "StorageNotReady",
    "NodeIdentity",
    "BootstrapCredential",
    "BootstrapLease",
    "ComponentAddressBook",
    "AddressSet",
    "OfficialRecord",
    "RouteDecision",
    "Event",
    "Timeline",
    "OfficialDNS",
    "AppResolver",
    "AppRouter",
    "InMemoryTransport",
    "Message",
    "Response",
    "StorageMemberAgent",
    "MembershipBoard",
    "MemberRecord",
    "IdentityFence",
    "BootstrapSupervisor",
    "ControlPlane",
    "HandoverManager",
    "LegacyRoute",
    "Application",
    "Harness",
    "ScenarioReport",
    "Check",
    "run_first_boot",
    "run_interrupted_recovery",
    "run_two_address_sets",
    "run_all_scenarios",
]

__version__ = "0.1.0"
