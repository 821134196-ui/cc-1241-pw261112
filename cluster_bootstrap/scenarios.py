"""Canonical acceptance scenarios.

Each scenario is a scripted, deterministic run of the full bootstrap flow and
returns a :class:`ScenarioReport` with named checks and the event timeline.
The same scripts are executed by ``python -m cluster_bootstrap.demo`` and by
``tests/test_scenarios.py``; the granular boundary tests live in the
``tests/test_*`` modules.

Timing convention: all instants are virtual seconds on one clock; boundary
semantics are ``now >= expiry`` (the expiry instant itself is invalid).
"""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from typing import Callable, Optional

from .addresses import ComponentAddressBook
from .clients import bootstrap_discover, bootstrap_ping, storage_join
from .errors import BootstrapExpired, BootstrapUnauthorized, EndpointUnreachable, NoOfficialRecord, StaleIdentity
from .identity import NodeIdentity
from .transport import Message
from .world import Harness

CP_NAME = "control-plane.cluster.local"
STORAGE_NAME = "storage.cluster.local"

PROPAGATION_DELAY = 2.0
BOOT_GRACE = 5.0
CP_DRAIN_GRACE = 6.0
LEGACY_CACHE_TTL = 10.0


@dataclass
class Check:
    name: str
    ok: bool
    detail: str = ""

    def line(self) -> str:
        mark = "PASS" if self.ok else "FAIL"
        return f"  [{mark}] {self.name}" + (f" — {self.detail}" if self.detail else "")


@dataclass
class ScenarioReport:
    key: str
    title: str
    timeline: object
    checks: list[Check] = field(default_factory=list)
    facts: dict = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)

    def failed(self) -> list[Check]:
        return [c for c in self.checks if not c.ok]

    def render(self, *, with_timeline: bool = True) -> str:
        lines = [f"=== Scenario {self.key}: {self.title} ===", ""]
        for c in self.checks:
            lines.append(c.line())
        lines.append("")
        lines.append("Key instants:")
        for k, v in self.facts.items():
            lines.append(f"  - {k}: {v}")
        if with_timeline:
            lines.append("")
            lines.append("Timeline:")
            lines.append(self.timeline.text())
        lines.append("")
        lines.append(f"Result: {'ALL CHECKS PASSED' if self.ok else f'{len(self.failed())} CHECK(S) FAILED'}")
        return "\n".join(lines)


def _check(checks: list[Check], name: str, cond: bool, detail: str = "") -> bool:
    checks.append(Check(name=name, ok=bool(cond), detail=detail))
    return bool(cond)


def _expect_raises(
    checks: list[Check],
    name: str,
    exc_type: type[BaseException],
    fn: Callable[[], object],
) -> Optional[BaseException]:
    try:
        fn()
    except exc_type as exc:  # noqa: BLE001 - we want to record the outcome
        checks.append(Check(name=name, ok=True, detail=f"{type(exc).__name__}: {exc}"))
        return exc
    except Exception as exc:  # noqa: BLE001
        checks.append(Check(name=name, ok=False, detail=f"expected {exc_type.__name__}, got {type(exc).__name__}: {exc}"))
        return exc
    checks.append(Check(name=name, ok=False, detail=f"expected {exc_type.__name__} but nothing was raised"))
    return None


# ---------------------------------------------------------------------------
# Scenario 1: first startup
# ---------------------------------------------------------------------------

def run_first_boot(harness: Optional[Harness] = None) -> ScenarioReport:
    owned = harness is None
    h = harness or Harness(propagation_delay=PROPAGATION_DELAY)
    checks: list[Check] = []
    facts: dict = {}
    SEED = "bootstrap://seed-1:7100"

    sup = h.supervisor(instance_id="sup-a", address=SEED, state_name="sup-a.json", incarnation=1)
    leases = sup.bootstrap(
        round_id="R-A",
        addresses=[SEED],
        cluster_id="cluster-a",
        generation=1,
        ttl=600.0,
    )
    lease = leases[0]
    cred_s1 = sup.directory.issue_credential("storage-member", "storage-1")
    cred_s2 = sup.directory.issue_credential("storage-member", "storage-2")
    cred_cp = sup.directory.issue_credential("control-plane-bootstrap", "control-plane")

    n1 = h.storage_node("storage-1", "storage-a1:7200", "n1-inst", state_name="storage-a1.json")
    n2 = h.storage_node("storage-2", "storage-a2:7200", "n2-inst", state_name="storage-a2.json")
    app = h.application("app-a", cache_ttl=0.0)

    # t=0: nothing official exists yet; the application cannot route.
    _expect_raises(
        checks, "first-boot: app sees no official record at t=0",
        NoOfficialRecord, lambda: app.resolver.resolve(CP_NAME),
    )
    _expect_raises(
        checks, "first-boot: app call is blocked before official DNS exists",
        NoOfficialRecord, lambda: app.call(CP_NAME),
    )
    _expect_raises(
        checks, "first-boot: application role cannot obtain bootstrap credential",
        BootstrapUnauthorized, lambda: sup.directory.issue_credential("application", "app-a"),
    )
    _expect_raises(
        checks, "first-boot: app router rejects a bootstrap lease object",
        TypeError, lambda: app.router.route(lease),
    )
    _check(checks, "first-boot: Application has no bootstrap handle",
           not hasattr(app, "directory") and not hasattr(app, "lease") and not hasattr(app, "credential"))

    # t=1: first storage node discovers via the temporary address.
    h.advance_to(1)
    r1 = storage_join(n1, SEED, lease, cred_s1)
    _check(checks, "first-boot: storage-1 joins through bootstrap address at t=1",
           r1.ok, r1.error or f"epoch={r1.payload.get('membership_epoch')}")
    _check(checks, "first-boot: seed reply carries old? identity sup-a incarnation 1",
           r1.ok and r1.payload["server_identity"]["instance_id"] == "sup-a"
           and r1.payload["server_identity"]["incarnation"] == 1)

    # t=2: second node joins -> quorum of 2 -> storage formed; direct mesh.
    h.advance_to(2)
    r2 = storage_join(n2, SEED, lease, cred_s2)
    _check(checks, "first-boot: storage-2 joins through bootstrap at t=2", r2.ok, r2.error)
    n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])
    mesh1 = n1.peer_mesh_ok()
    mesh2 = n2.peer_mesh_ok()
    _check(checks, "first-boot: storage mesh reaches peers at permanent endpoints",
           all(mesh1.values()) and all(mesh2.values()), f"n1={mesh1} n2={mesh2}")
    quorum_ev = h.timeline.first("bootstrap.storage_quorum_formed")
    _check(checks, "first-boot: storage quorum formed at t=2", quorum_ev is not None and quorum_ev.t == 2.0,
           f"event={quorum_ev.kind if quorum_ev else None}@{quorum_ev.t if quorum_ev else '-'}")
    facts["storage_quorum_at"] = 2.0

    # t=3: control plane discovers storage through the same gated bootstrap set.
    h.advance_to(3)
    cp = h.control_plane("cp-a-inst", "cp-a:8443", incarnation=1)
    dresp = bootstrap_discover(cp.identity, h.net, SEED, lease, cred_cp)
    _check(checks, "first-boot: control plane discovers storage via bootstrap at t=3", dresp.ok, dresp.error)
    storage_endpoints = [m["endpoint"] for m in dresp.payload["members"]] if dresp.ok else []
    storage_reachable = all(
        h.net.call(ep, Message(type="member.ping", sender=cp.identity)).ok for ep in storage_endpoints
    )
    _check(checks, "first-boot: control plane can reach all storage members directly",
           storage_reachable, f"endpoints={storage_endpoints}")

    # t=4: control plane publishes official generation 1 (visible at t=6).
    h.advance_to(4)
    recs = cp.publish_official(
        1,
        {CP_NAME: ["cp-a:8443"],
         STORAGE_NAME: ["storage-a1:7200", "storage-a2:7200"]},
        reason="first-boot-official-publication",
    )
    visible_at = max(r.visible_at for r in recs)
    _check(checks, "first-boot: official gen=1 committed at t=4 with propagation delay 2",
           visible_at == 6.0, f"visible_at={visible_at}")
    facts["official_committed_at"] = 4.0
    facts["official_visible_at"] = 6.0

    # t=5: propagation window — still no visible official record.
    h.advance_to(5)
    _expect_raises(checks, "first-boot: official record not visible at t=5 (propagation)",
                   NoOfficialRecord, lambda: app.resolver.resolve(CP_NAME))

    # t=6: official routing takes over.
    h.advance_to(6)
    rec = app.resolver.resolve(CP_NAME)
    takeover_t = app.resolver.observations[-1]["t"]
    call_resp = app.call(CP_NAME)
    call = app.latest_call()
    _check(checks, "first-boot: app resolves official gen=1 exactly at t=6 (takeover)",
           rec.generation == 1 and takeover_t == 6.0, f"gen={rec.generation} at t={takeover_t}")
    _check(checks, "first-boot: app traffic routes to official cp-a:8443 with gen=1",
           call_resp.ok and call is not None and call.endpoint == "cp-a:8443"
           and call.generation == 1 and call.publisher_instance == "cp-a-inst",
           f"call={call.endpoint if call else None} gen={call.generation if call else None}")
    facts["official_takeover_at"] = 6.0

    # t=6: decommission the bootstrap round; temp addresses expire at 6 + grace.
    expiry = sup.decommission(grace=BOOT_GRACE)
    facts["bootstrap_expires_at"] = expiry
    _check(checks, "first-boot: bootstrap round deadline = takeover(6) + grace(5) = 11",
           expiry == 11.0, f"expiry={expiry}")

    # t=10: inside the drain window the designated storage component may still
    # use the temporary address; the gate and the seed listener are alive.
    h.advance_to(10)
    authorized = sup.directory.authorize(lease, cred_s1)
    ping_ok = bootstrap_ping(n1.identity, h.net, SEED, lease, cred_s1)
    _check(checks, "first-boot: temp address still authorized at t=10 (< expiry 11)",
           authorized == SEED and ping_ok.ok, f"ping={ping_ok.ok} {ping_ok.error}")

    # t=11: expiry boundary (now >= expiry) -> logical gate closed AND listener gone.
    h.advance_to(11)
    _expect_raises(checks, "first-boot: bootstrap gate rejects use exactly at expiry t=11",
                   BootstrapExpired, lambda: sup.directory.authorize(lease, cred_s1))
    _expect_raises(checks, "first-boot: seed listener closed at t=11 -> endpoint unreachable",
                   EndpointUnreachable, lambda: bootstrap_ping(n1.identity, h.net, SEED, lease, cred_s1))

    # t=12: application routing remains on the official record.
    h.advance_to(12)
    late = app.call(CP_NAME)
    _check(checks, "first-boot: app still routes officially at t=12 after temp expiry",
           late.ok and app.latest_call().endpoint == "cp-a:8443" and app.latest_call().generation == 1)
    _check(checks, "first-boot: every app call ever made used an official endpoint",
           all(not c.endpoint.startswith("bootstrap://") for c in app.calls),
           f"endpoints={[c.endpoint for c in app.calls]}")

    report = ScenarioReport(
        key="1-first-boot",
        title="First startup: storage self-discovery then official DNS takeover",
        timeline=h.timeline,
        checks=checks,
        facts=facts,
    )
    if owned:
        h.cleanup()
    return report


# ---------------------------------------------------------------------------
# Scenario 2: bootstrap process interruption and recovery
# ---------------------------------------------------------------------------

def run_interrupted_recovery(harness: Optional[Harness] = None) -> ScenarioReport:
    owned = harness is None
    h = harness or Harness(propagation_delay=PROPAGATION_DELAY)
    checks: list[Check] = []
    facts: dict = {}
    SEED = "bootstrap://seed-b:7100"
    STATE = "sup-b.json"

    sup1 = h.supervisor(instance_id="sup-b1", address=SEED, state_name=STATE, incarnation=1)
    leases = sup1.bootstrap(round_id="R-B", addresses=[SEED], cluster_id="cluster-b", ttl=600.0)
    lease = leases[0]
    cred_s1 = sup1.directory.issue_credential("storage-member", "storage-1")
    cred_s2 = sup1.directory.issue_credential("storage-member", "storage-2")
    cred_cp = sup1.directory.issue_credential("control-plane-bootstrap", "control-plane")

    n1 = h.storage_node("storage-1", "storage-b1:7200", "b-n1-inst", state_name="storage-b1.json")
    n2 = h.storage_node("storage-2", "storage-b2:7200", "b-n2-inst", state_name="storage-b2.json")
    app = h.application("app-b", cache_ttl=0.0)
    cp = h.control_plane("cp-b-inst", "cp-b:8443", incarnation=1)

    h.advance_to(1)
    r1 = storage_join(n1, SEED, lease, cred_s1)
    _check(checks, "recovery: storage-1 joins before interruption", r1.ok, r1.error)
    h.advance_to(2)
    r2 = storage_join(n2, SEED, lease, cred_s2)
    n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])
    _check(checks, "recovery: storage quorum formed before interruption",
           r2.ok and h.timeline.first("bootstrap.storage_quorum_formed") is not None)

    h.advance_to(3)
    dresp = bootstrap_discover(cp.identity, h.net, SEED, lease, cred_cp)
    _check(checks, "recovery: control plane discovered storage before interruption", dresp.ok, dresp.error)

    # t=4: the bootstrap process is interrupted mid-flow (after storage formed,
    # before official publication).
    h.advance_to(4)
    sup1.kill(reason="bootstrap-process-interrupted")
    checkpoint = sup1.store.load()
    facts["interrupted_at"] = 4.0
    _check(checks, "recovery: seed address unbound after kill", not h.net.is_bound(SEED))
    _expect_raises(checks, "recovery: calls to dead bootstrap process fail",
                   EndpointUnreachable, lambda: bootstrap_ping(n1.identity, h.net, SEED, lease, cred_s1))
    _check(checks, "recovery: checkpoint survives interruption with phase STORAGE_FORMED",
           checkpoint.get("phase") == "STORAGE_FORMED" and len(checkpoint.get("board", {}).get("members", [])) == 2,
           f"phase={checkpoint.get('phase')} members={len(checkpoint.get('board', {}).get('members', []))}")
    _check(checks, "recovery: no official record exists while bootstrap is down (CP never published)",
           CP_NAME not in h.dns.history or not h.dns.history[CP_NAME])
    _expect_raises(checks, "recovery: app has no official route during outage",
                   NoOfficialRecord, lambda: app.resolver.resolve(CP_NAME))

    # t=5: the storage mesh keeps working directly even though the introducer is dead.
    h.advance_to(5)
    mesh = n1.peer_mesh_ok()
    _check(checks, "recovery: storage nodes keep peer mesh alive after introducer death",
           all(mesh.values()), f"n1 mesh={mesh}")

    # t=6: recover the bootstrap process from the same checkpoint as a NEW identity.
    h.advance_to(6)
    sup2 = h.recover_supervisor(STATE, instance_id="sup-b2", address=SEED, incarnation=2)
    facts["recovered_at"] = 6.0
    owner = h.net.owner(SEED)
    _check(checks, "recovery: same seed address rebound to new incarnation (sup-b2/inc2)",
           owner is not None and owner.instance_id == "sup-b2" and owner.incarnation == 2,
           f"owner={owner.label if owner else None}")
    rec_ev = h.timeline.last("bootstrap.process_recovered")
    _check(checks, "recovery: recovery event records old inc1 -> new inc2 identity change",
           rec_ev is not None and rec_ev.detail["old_incarnation"] == 1
           and rec_ev.detail["new_incarnation"] == 2 and rec_ev.detail["old_identity"] != rec_ev.detail["new_identity"])
    _check(checks, "recovery: directory rounds/credentials restored from checkpoint",
           "R-B" in sup2.directory.rounds
           and sup2.directory.credential_for("storage-1") is not None
           and sup2.directory.credential_for("storage-1").secret == cred_s1.secret)
    _check(checks, "recovery: resumed phase is STORAGE_FORMED", sup2.phase == "STORAGE_FORMED", sup2.phase)

    # t=7: members re-contact the recovered seed; identity fencing tracks the
    # incarnation change and rejects the stale old identity.
    h.advance_to(7)
    dresp2 = bootstrap_discover(n1.identity, h.net, SEED, lease, cred_s1, fence=n1.fence)
    _check(checks, "recovery: storage re-discovers via recovered seed at t=7", dresp2.ok, dresp2.error)
    _check(checks, "recovery: member fence now tracks seed incarnation 2",
           n1.fence.latest_incarnation.get("bootstrap-supervisor") == 2
           and n1.fence.latest_instance.get("bootstrap-supervisor") == "sup-b2")
    _expect_raises(
        checks, "recovery: stale sup-b1 incarnation-1 identity is rejected by fence",
        StaleIdentity,
        lambda: n1.fence.observe(NodeIdentity("bootstrap-supervisor", "bootstrap-supervisor", "sup-b1", 1), where="late-reply"),
    )
    dresp_cp = bootstrap_discover(cp.identity, h.net, SEED, lease, cred_cp)
    _check(checks, "recovery: control plane re-discovers storage via recovered seed", dresp_cp.ok, dresp_cp.error)

    # t=8: CP verifies storage directly.
    h.advance_to(8)
    reachable = all(
        h.net.call(m["endpoint"], Message(type="member.ping", sender=cp.identity)).ok
        for m in dresp_cp.payload["members"]
    )
    _check(checks, "recovery: control plane reaches restored storage membership at t=8", reachable)

    # t=9: CP publishes official gen=1 after recovery (visible t=11).
    h.advance_to(9)
    recs = cp.publish_official(
        1,
        {CP_NAME: ["cp-b:8443"],
         STORAGE_NAME: ["storage-b1:7200", "storage-b2:7200"]},
        reason="post-recovery-official-publication",
    )
    _check(checks, "recovery: official gen=1 published at t=9, visible at t=11",
           max(r.visible_at for r in recs) == 11.0)

    # t=10: still in propagation.
    h.advance_to(10)
    _expect_raises(checks, "recovery: official record still invisible at t=10",
                   NoOfficialRecord, lambda: app.resolver.resolve(CP_NAME))

    # t=11: official routing takes over after recovery.
    h.advance_to(11)
    rec = app.resolver.resolve(CP_NAME)
    takeover_t = app.resolver.observations[-1]["t"]
    resp = app.call(CP_NAME)
    call = app.latest_call()
    facts["official_takeover_at"] = takeover_t
    _check(checks, "recovery: official takeover at t=11 with gen=1",
           rec.generation == 1 and takeover_t == 11.0, f"gen={rec.generation} t={takeover_t}")
    _check(checks, "recovery: app routes to cp-b:8443",
           resp.ok and call.endpoint == "cp-b:8443" and call.publisher_instance == "cp-b-inst")
    sup2.note_official_published(1)

    expiry = sup2.decommission(grace=BOOT_GRACE)
    facts["bootstrap_expires_at"] = expiry
    _check(checks, "recovery: temp set expiry = 11 + 5 = 16", expiry == 16.0, f"expiry={expiry}")

    # t=15: still usable by the designated component.
    h.advance_to(15)
    ping_ok = bootstrap_ping(n2.identity, h.net, SEED, lease, cred_s2)
    _check(checks, "recovery: bootstrap address usable at t=15 (< 16)", ping_ok.ok, ping_ok.error)

    # t=16: expired and listener closed.
    h.advance_to(16)
    _expect_raises(checks, "recovery: gate expires at t=16",
                   BootstrapExpired, lambda: sup2.directory.authorize(lease, cred_s2))
    _expect_raises(checks, "recovery: seed listener closed at t=16",
                   EndpointUnreachable, lambda: bootstrap_ping(n2.identity, h.net, SEED, lease, cred_s2))

    # t=17: official path still serving; checkpoint records completed flow.
    h.advance_to(17)
    late = app.call(CP_NAME)
    final_checkpoint = sup2.store.load()
    _check(checks, "recovery: app remains on official route at t=17",
           late.ok and app.latest_call().generation == 1 and app.latest_call().endpoint == "cp-b:8443")
    _check(checks, "recovery: recovered checkpoint persisted DECOMMISSIONED + deadline 16",
           final_checkpoint.get("phase") == "DECOMMISSIONED"
           and final_checkpoint["directory"]["rounds"][0]["deadline"] == 16.0)

    report = ScenarioReport(
        key="2-interrupted-recovery",
        title="Bootstrap process interrupted mid-flow, recovered with new identity",
        timeline=h.timeline,
        checks=checks,
        facts=facts,
    )
    if owned:
        h.cleanup()
    return report


# ---------------------------------------------------------------------------
# Scenario 3: after recovery, two address sets arrive together + generation
# handover with old control plane briefly still responding
# ---------------------------------------------------------------------------

def run_two_address_sets(harness: Optional[Harness] = None) -> ScenarioReport:
    owned = harness is None
    h = harness or Harness(propagation_delay=PROPAGATION_DELAY)
    checks: list[Check] = []
    facts: dict = {}
    SEED = "bootstrap://seed-c:7100"
    STATE = "sup-c.json"

    sup1 = h.supervisor(instance_id="sup-c1", address=SEED, state_name=STATE, incarnation=1)
    leases = sup1.bootstrap(round_id="R-C", addresses=[SEED], cluster_id="cluster-c", ttl=600.0)
    lease = leases[0]
    cred_s1 = sup1.directory.issue_credential("storage-member", "storage-1")
    cred_s2 = sup1.directory.issue_credential("storage-member", "storage-2")
    cred_s3 = sup1.directory.issue_credential("storage-member", "storage-3")
    cred_cp = sup1.directory.issue_credential("control-plane-bootstrap", "control-plane")

    n1 = h.storage_node("storage-1", "storage-c1:7200", "c-n1-inst", state_name="storage-c1.json")
    n2 = h.storage_node("storage-2", "storage-c2:7200", "c-n2-inst", state_name="storage-c2.json")
    # The OLD control-plane identity: publishes gen=1 and is later superseded.
    cp_old = h.control_plane("cp-old-inst", "cp-old:8443", node_id="control-plane", incarnation=1)
    app = h.application("app-c", cache_ttl=0.0)
    legacy_app = h.application("legacy-app", cache_ttl=LEGACY_CACHE_TTL)

    # First bootstrap attempt forms storage quorum, then the supervisor is killed.
    h.advance_to(1)
    r1 = storage_join(n1, SEED, lease, cred_s1)
    _check(checks, "two-sets: storage-1 joined in first attempt", r1.ok, r1.error)
    h.advance_to(2)
    r2 = storage_join(n2, SEED, lease, cred_s2)
    n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])
    _check(checks, "two-sets: quorum formed before interruption", r2.ok)
    h.advance_to(3)
    sup1.kill(reason="interrupted-before-recovery")
    facts["first_attempt_interrupted_at"] = 3.0
    _check(checks, "two-sets: first bootstrap process killed at t=3", not h.net.is_bound(SEED))

    h.advance_to(4)
    _check(checks, "two-sets: storage mesh survives interruption", all(n1.peer_mesh_ok().values()))

    # Recovery with a new supervisor identity.
    h.advance_to(5)
    sup2 = h.recover_supervisor(STATE, instance_id="sup-c2", address=SEED, incarnation=2)
    facts["recovered_at"] = 5.0
    _check(checks, "two-sets: recovered supervisor is new identity sup-c2/inc2",
           h.net.owner(SEED).instance_id == "sup-c2" and h.net.owner(SEED).incarnation == 2)

    # Old control plane discovers restored storage and publishes gen=1.
    h.advance_to(6)
    dresp = bootstrap_discover(cp_old.identity, h.net, SEED, lease, cred_cp)
    _check(checks, "two-sets: old CP discovers recovered storage", dresp.ok, dresp.error)
    h.advance_to(7)
    cp_old.publish_official(
        1,
        {CP_NAME: ["cp-old:8443"],
         STORAGE_NAME: ["storage-c1:7200", "storage-c2:7200"]},
        reason="recovery-gen1",
    )

    # t=9: gen=1 becomes visible -> first official takeover; legacy app caches it.
    h.advance_to(9)
    rec1 = app.resolver.resolve(CP_NAME)
    app_resp1 = app.call(CP_NAME)
    legacy_resp1 = legacy_app.call(CP_NAME)
    facts["takeover_gen1_at"] = 9.0
    _check(checks, "two-sets: official gen=1 takeover at t=9 (old identity cp-old/inc1)",
           rec1.generation == 1 and rec1.publisher.instance_id == "cp-old-inst"
           and rec1.publisher.incarnation == 1 and app.latest_call().endpoint == "cp-old:8443",
           f"gen={rec1.generation} pub={rec1.publisher.short}")
    _check(checks, "two-sets: legacy client caches gen=1 record at t=9 (TTL 10)",
           legacy_resp1.ok and legacy_app.latest_call().generation == 1
           and legacy_app.resolver.cached(CP_NAME) is not None)

    # Decommission the bootstrap round -> temp set expires at 9 + 5 = 14.
    boot_expiry = sup2.decommission(grace=BOOT_GRACE)
    facts["bootstrap_expires_at"] = boot_expiry
    _check(checks, "two-sets: bootstrap temp set deadline = 14", boot_expiry == 14.0, f"{boot_expiry}")

    # The join response will carry the current official snapshot so the new
    # node receives both sets together at t=10.
    official_hint = {
        "official": {
            CP_NAME: {"generation": 1, "endpoints": ["cp-old:8443"]},
            STORAGE_NAME: {"generation": 1, "endpoints": ["storage-c1:7200", "storage-c2:7200"]},
        }
    }
    sup2.attach_official_hint(official_hint)

    # t=10: a brand-new storage node (provisioned with the ORIGINAL temp set +
    # credential) joins and simultaneously receives the official set.
    h.advance_to(10)
    n3 = h.storage_node("storage-3", "storage-c3:7200", "c-n3-inst", state_name="storage-c3.json")
    r3 = storage_join(n3, SEED, lease, cred_s3)
    _check(checks, "two-sets: new node storage-3 joins via original temp set at t=10",
           r3.ok, r3.error)
    book = ComponentAddressBook()
    boot_set = book.receive_bootstrap(
        [lease], 10.0,
        expires_at=sup2.directory.round_expiry("R-C"),
        source="recovered-bootstrap-supervisor",
    )
    off_set = book.receive_official_hint(r3.payload.get("official_hint") or official_hint, 10.0)
    h.timeline.record(
        "two_sets.received", actor="storage-3",
        bootstrap_entries=boot_set.entries, official_entries=off_set.entries,
        bootstrap_expires_at=boot_set.expires_at, official_generation=off_set.generation,
    )
    facts["two_sets_received_at"] = 10.0
    _check(checks, "two-sets: component address book holds BOTH address sets at t=10",
           book.has_both(), book.bootstrap_set.describe() + " || " + book.official_set.describe())
    _check(checks, "two-sets: bootstrap set carries expiry t=14 (temp addresses)",
           boot_set.expires_at == 14.0 and boot_set.entries == [SEED])
    _check(checks, "two-sets: official set is gen=1 with permanent endpoints",
           off_set.generation == 1 and "cp-old:8443" in off_set.entries
           and "storage-c1:7200" in off_set.entries)
    _check(checks, "two-sets: temp and official address families are disjoint",
           not (set(boot_set.entries) & set(off_set.entries)))
    mesh3 = n3.peer_mesh_ok()
    _check(checks, "two-sets: storage-3 reaches peers at permanent endpoints from membership view",
           all(mesh3.values()), f"mesh={mesh3}")
    _expect_raises(
        checks, "two-sets: storage-3 fence rejects stale sup-c1 identity",
        StaleIdentity,
        lambda: n3.fence.observe(NodeIdentity("bootstrap-supervisor", "bootstrap-supervisor", "sup-c1", 1), where="late"),
    )

    # t=11: NEW control-plane identity joins for the expansion/handover and
    # publishes routing generation 2 (visible t=13).
    h.advance_to(11)
    cp_new = h.control_plane("cp-new-inst", "cp-new:8443", node_id="control-plane", incarnation=2)
    dnew = bootstrap_discover(cp_new.identity, h.net, SEED, lease, cred_cp)
    _check(checks, "two-sets: new CP discovers expanded 3-member storage",
           dnew.ok and len(dnew.payload["members"]) == 3,
           f"members={[m['node_id'] for m in dnew.payload['members']] if dnew.ok else dnew.error}")
    cp_new.publish_official(
        2,
        {CP_NAME: ["cp-new:8443"],
         STORAGE_NAME: ["storage-c1:7200", "storage-c2:7200", "storage-c3:7200"]},
        reason="new-node-join-generation-handover",
    )

    # t=12: gen2 not visible yet -> app still routes to old gen1 CP.
    h.advance_to(12)
    rec12 = app.resolver.resolve(CP_NAME)
    resp12 = app.call(CP_NAME)
    _check(checks, "two-sets: at t=12 official still gen=1 -> old CP continues serving",
           rec12.generation == 1 and resp12.ok and app.latest_call().endpoint == "cp-old:8443")

    # t=13: gen2 visible -> official routing takes over to the NEW identity.
    h.advance_to(13)
    rec2 = app.resolver.resolve(CP_NAME)
    resp2 = app.call(CP_NAME)
    facts["takeover_gen2_at"] = 13.0
    _check(checks, "two-sets: official takeover to gen=2 at t=13 (new identity cp-new/inc2)",
           rec2.generation == 2 and rec2.publisher.instance_id == "cp-new-inst"
           and rec2.publisher.incarnation == 2 and app.latest_call().endpoint == "cp-new:8443"
           and app.latest_call().generation == 2,
           f"gen={rec2.generation} pub={rec2.publisher.short}")
    # Register the old endpoint as a legacy route with a drain grace covering
    # the legacy client's 10s cache (cached at t=9 -> stale until t=19).
    legacy = h.handover.register(
        name=CP_NAME, endpoint="cp-old:8443", generation=1, identity=cp_old.identity,
        grace=CP_DRAIN_GRACE, fence=lambda route: cp_old.fence("drain grace expired"),
    )
    facts["legacy_old_cp_expires_at"] = legacy.expires_at
    _check(checks, "two-sets: old gen=1 CP registered for drain grace until t=19",
           legacy.expires_at == 19.0 and cp_old.started, f"deadline={legacy.expires_at}")

    # t=14: bootstrap temp addresses expire (boundary) and their listener closes.
    h.advance_to(14)
    _expect_raises(checks, "two-sets: bootstrap gate expired at t=14",
                   BootstrapExpired, lambda: sup2.directory.authorize(lease, cred_s3))
    _expect_raises(checks, "two-sets: bootstrap seed unreachable after t=14",
                   EndpointUnreachable, lambda: bootstrap_ping(n3.identity, h.net, SEED, lease, cred_s3))
    mesh3_after = n3.peer_mesh_ok()
    app_after_boot = app.call(CP_NAME)
    _check(checks, "two-sets: storage membership continues via permanent endpoints after temp expiry",
           all(mesh3_after.values()), f"mesh={mesh3_after}")
    _check(checks, "two-sets: app official routing to gen2 unaffected by temp expiry",
           app_after_boot.ok and app.latest_call().endpoint == "cp-new:8443")
    facts["bootstrap_expired_at"] = 14.0

    # t=15 and t=18: a client still holding the cached gen1 record keeps
    # reaching the OLD control plane, which must still answer (old generation
    # briefly remains responsive after the new official takeover).
    h.advance_to(15)
    legacy_call_15 = legacy_app.call(CP_NAME)
    old_status_15 = cp_old.call_status()
    _check(checks, "two-sets: OLD gen=1 CP still responds at t=15 after gen2 takeover",
           legacy_call_15.ok and legacy_app.latest_call().endpoint == "cp-old:8443"
           and legacy_app.latest_call().generation == 1 and old_status_15.ok
           and old_status_15.payload["generation"] == 1
           and old_status_15.payload["instance_id"] == "cp-old-inst",
           f"legacy target={legacy_app.latest_call().endpoint}")
    h.advance_to(18)
    legacy_call_18 = legacy_app.call(CP_NAME)
    _check(checks, "two-sets: OLD gen=1 CP still responds at t=18 (before grace deadline 19)",
           legacy_call_18.ok and legacy_app.latest_call().endpoint == "cp-old:8443")

    # t=19: grace deadline -> handover reaper fences/stops the old CP; the
    # legacy cache also lapses and the client re-resolves to gen2.
    h.advance_to(19)
    _check(checks, "two-sets: handover manager fenced old route exactly at t=19",
           h.handover.legacy[0].fenced and h.handover.legacy[0].fence_reason == "drain grace expired")
    _expect_raises(checks, "two-sets: old cp-old:8443 unreachable after fence at t=19",
                   EndpointUnreachable,
                   lambda: h.net.call("cp-old:8443", Message(type="cp.status", sender=cp_old.identity)))
    legacy_after = legacy_app.call(CP_NAME)
    _check(checks, "two-sets: legacy client re-resolves to official gen=2 after cache/grace end",
           legacy_after.ok and legacy_app.latest_call().endpoint == "cp-new:8443"
           and legacy_app.latest_call().generation == 2)
    facts["old_generation_fenced_at"] = 19.0

    # t=20: steady state — only official routing remains; temp set stays dead.
    h.advance_to(20)
    steady_app = app.call(CP_NAME)
    _check(checks, "two-sets: steady-state app traffic on gen2 cp-new at t=20",
           steady_app.ok and app.latest_call().endpoint == "cp-new:8443" and app.latest_call().generation == 2)
    _check(checks, "two-sets: storage-3 mesh healthy at t=20", all(n3.peer_mesh_ok().values()))
    _expect_raises(checks, "two-sets: bootstrap addresses remain expired at t=20",
                   BootstrapExpired, lambda: sup2.directory.authorize(lease, cred_s1))

    # Identity/generation distinction across the whole history.
    cp_history = h.dns.history[CP_NAME]
    gen_bodies = [(r.generation, r.publisher.node_id, r.publisher.instance_id, r.publisher.incarnation)
                  for r in cp_history]
    _check(checks, "two-sets: DNS history distinguishes gen1/cp-old(inc1) from gen2/cp-new(inc2)",
           gen_bodies == [(1, "control-plane", "cp-old-inst", 1),
                          (2, "control-plane", "cp-new-inst", 2)],
           f"history={gen_bodies}")
    _check(checks, "two-sets: observing app never routed to any bootstrap address",
           all(not c.endpoint.startswith("bootstrap://") for c in app.calls + legacy_app.calls))

    report = ScenarioReport(
        key="3-two-address-sets",
        title="Recovery with two address sets; generation handover and temp expiry",
        timeline=h.timeline,
        checks=checks,
        facts=facts,
    )
    if owned:
        h.cleanup()
    return report


def run_all_scenarios() -> list[ScenarioReport]:
    # Each scenario gets its own temp directory via Harness default ownership.
    return [
        run_first_boot(),
        run_interrupted_recovery(),
        run_two_address_sets(),
    ]
