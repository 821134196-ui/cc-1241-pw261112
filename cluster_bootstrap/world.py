"""Wiring harness for deterministic cluster scenarios and tests.

A :class:`Harness` owns the virtual clock, timeline, in-memory transport, the
official DNS authority and the handover manager, plus a temp directory for
persisted checkpoints.  Factory methods construct the processes with sensible
defaults; ``advance_to`` moves time and runs active reapers (bootstrap listener
closure, legacy control-plane fencing) at the new instant.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from typing import Optional

from .app import Application
from .clock import VirtualClock
from .controlplane import ControlPlane, HandoverManager
from .dns import OfficialDNS
from .events import Timeline
from .identity import NodeIdentity
from .state import JsonStateStore
from .storage import StorageMemberAgent
from .bootstrap import BootstrapSupervisor
from .transport import InMemoryTransport


class Harness:
    def __init__(
        self,
        tmpdir: Optional[str] = None,
        *,
        clock: Optional[VirtualClock] = None,
        propagation_delay: float = 2.0,
        timeline: Optional[Timeline] = None,
    ) -> None:
        self.tmpdir = tmpdir or tempfile.mkdtemp(prefix="cluster-bootstrap-")
        self._owns_tmp = tmpdir is None
        self.clock = clock or VirtualClock(0.0)
        self.timeline = timeline or Timeline(self.clock)
        if self.timeline.clock is None:
            self.timeline.bind_clock(self.clock)
        self.net = InMemoryTransport(events=self.timeline)
        self.dns = OfficialDNS(self.clock, propagation_delay=propagation_delay, events=self.timeline)
        self.handover = HandoverManager(self.clock, events=self.timeline)
        self.supervisors: list[BootstrapSupervisor] = []
        self.storage: dict[str, StorageMemberAgent] = {}
        self.control_planes: dict[str, ControlPlane] = {}
        self.apps: dict[str, Application] = []

    # -- filesystem -----------------------------------------------------------

    def path(self, name: str) -> str:
        return os.path.join(self.tmpdir, name)

    def state_store(self, name: str) -> JsonStateStore:
        return JsonStateStore(self.path(name))

    def cleanup(self) -> None:
        if self._owns_tmp and os.path.isdir(self.tmpdir):
            shutil.rmtree(self.tmpdir, ignore_errors=True)

    # -- time + sweeps --------------------------------------------------------

    def advance(self, seconds: float) -> float:
        self.clock.advance(seconds)
        self.sweep()
        return self.clock.now()

    def advance_to(self, target: float) -> float:
        self.clock.advance_to(target)
        self.sweep()
        return self.clock.now()

    def sweep(self) -> None:
        for sup in self.supervisors:
            sup.sweep()
        self.handover.sweep()

    # -- component factories -------------------------------------------------

    def supervisor(
        self,
        *,
        instance_id: str,
        address: str,
        state_name: str = "supervisor.json",
        node_id: str = "bootstrap-supervisor",
        incarnation: int = 1,
        min_members: int = 2,
    ) -> BootstrapSupervisor:
        sup = BootstrapSupervisor(
            identity=NodeIdentity(node_id=node_id, role="bootstrap-supervisor",
                                  instance_id=instance_id, incarnation=incarnation),
            store=self.state_store(state_name),
            transport=self.net,
            clock=self.clock,
            events=self.timeline,
            min_members=min_members,
        )
        self.supervisors.append(sup)
        return sup

    def recover_supervisor(
        self,
        state_name: str,
        *,
        instance_id: str,
        address: str,
        incarnation: int = 2,
        node_id: str = "bootstrap-supervisor",
        min_members: int = 2,
    ) -> BootstrapSupervisor:
        """Construct a fresh supervisor over the same checkpoint and recover."""
        sup = self.supervisor(
            instance_id=instance_id,
            address=address,
            state_name=state_name,
            node_id=node_id,
            incarnation=incarnation,
            min_members=min_members,
        )
        sup.recover()
        return sup

    def storage_node(
        self,
        node_id: str,
        address: str,
        instance_id: str,
        *,
        state_name: Optional[str] = None,
        incarnation: int = 1,
        min_quorum: int = 2,
        cluster_id: str = "cluster",
        start: bool = True,
    ) -> StorageMemberAgent:
        agent = StorageMemberAgent(
            identity=NodeIdentity(node_id=node_id, role="storage",
                                  instance_id=instance_id, incarnation=incarnation),
            listen=address,
            store=self.state_store(state_name or f"storage-{node_id}.json"),
            transport=self.net,
            clock=self.clock,
            cluster_id=cluster_id,
            min_quorum=min_quorum,
            events=self.timeline,
        )
        self.storage[node_id] = agent
        if start:
            agent.start()
        return agent

    def control_plane(
        self,
        instance_id: str,
        address: str,
        *,
        node_id: str = "control-plane",
        incarnation: int = 1,
        start: bool = True,
        storage_ready=None,
    ) -> ControlPlane:
        cp = ControlPlane(
            identity=NodeIdentity(node_id=node_id, role="control-plane",
                                  instance_id=instance_id, incarnation=incarnation),
            listen=address,
            transport=self.net,
            clock=self.clock,
            dns=self.dns,
            events=self.timeline,
            storage_ready=storage_ready,
        )
        self.control_planes[instance_id] = cp
        if start:
            cp.start()
        return cp

    def application(self, app_id: str, *, cache_ttl: float = 0.0) -> Application:
        from .dns import AppResolver

        resolver = AppResolver(self.dns, self.clock, cache_ttl=cache_ttl, events=self.timeline)
        app = Application(
            app_id=app_id,
            resolver=resolver,
            transport=self.net,
            clock=self.clock,
            events=self.timeline,
        )
        self.apps.append(app)
        return app
