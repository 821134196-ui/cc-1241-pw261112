"""Unit-level semantics: bootstrap gate authorization/expiry, DNS generation
visibility, router type boundary, identity fencing and checkpoint persistence."""

import tempfile
import unittest

from cluster_bootstrap.addresses import BootstrapDirectory, BootstrapCredential, BootstrapLease
from cluster_bootstrap.clock import VirtualClock
from cluster_bootstrap.dns import OfficialDNS, AppResolver, AppRouter
from cluster_bootstrap.errors import BootstrapExpired, BootstrapUnauthorized, NoOfficialRecord, StaleIdentity
from cluster_bootstrap.identity import NodeIdentity
from cluster_bootstrap.state import JsonStateStore
from cluster_bootstrap.storage import IdentityFence


class BootstrapGateTests(unittest.TestCase):
    def setUp(self):
        self.clock = VirtualClock(0.0)
        self.dir = BootstrapDirectory(clock=self.clock)

    def test_application_component_cannot_get_credential(self):
        with self.assertRaises(BootstrapUnauthorized):
            self.dir.issue_credential("application", "app-1")
        with self.assertRaises(BootstrapUnauthorized):
            self.dir.issue_credential("not-a-designated-role", "x")

    def test_authorize_requires_valid_credential(self):
        leases = self.dir.open_round("R", ["bootstrap://s:1"], ttl=100)
        lease = leases[0]
        with self.assertRaises(BootstrapUnauthorized):
            self.dir.authorize(lease, None)
        fake = BootstrapCredential(component="storage-member", owner="x", secret="bogus")
        with self.assertRaises(BootstrapUnauthorized):
            self.dir.authorize(lease, fake)

    def test_authorize_enforces_lease_allowed_components(self):
        leases = self.dir.open_round(
            "R", ["bootstrap://s:1"], allowed_components=frozenset({"storage-member"}), ttl=100
        )
        lease = leases[0]
        cp_cred = self.dir.issue_credential("control-plane-bootstrap", "cp-1")
        with self.assertRaises(BootstrapUnauthorized):
            self.dir.authorize(lease, cp_cred)
        st_cred = self.dir.issue_credential("storage-member", "st-1")
        self.assertEqual(self.dir.authorize(lease, st_cred), "bootstrap://s:1")

    def test_natural_ttl_expiry_is_inclusive_boundary(self):
        leases = self.dir.open_round("R", ["bootstrap://s:1"], ttl=10.0)
        lease = leases[0]
        cred = self.dir.issue_credential("storage-member", "st-1")
        self.clock.advance_to(9.999)
        self.assertTrue(self.dir.authorize(lease, cred).endswith("s:1"))
        self.clock.advance_to(10.0)
        with self.assertRaises(BootstrapExpired):
            self.dir.authorize(lease, cred)

    def test_round_decommission_deadline_cuts_lease_short(self):
        leases = self.dir.open_round("R", ["bootstrap://s:1"], ttl=600.0)
        lease = leases[0]
        cred = self.dir.issue_credential("storage-member", "st-1")
        deadline = self.dir.close_round("R", grace=5.0)  # closed at t=0
        self.assertEqual(deadline, 5.0)
        self.clock.advance_to(4.999)
        self.dir.authorize(lease, cred)  # still inside drain window
        self.clock.advance_to(5.0)
        with self.assertRaises(BootstrapExpired):
            self.dir.authorize(lease, cred)

    def test_recovered_directory_uses_round_deadline_from_state(self):
        """A lease object minted by the old process still honors a deadline
        restored from the checkpoint by the recovered directory."""
        leases = self.dir.open_round("R", ["bootstrap://s:1"], ttl=600.0)
        old_lease = leases[0]
        cred = self.dir.issue_credential("storage-member", "st-1")
        state = self.dir.export_state()

        recovered = BootstrapDirectory(clock=self.clock)
        recovered.load_state(state)
        # Simulate the recovered supervisor decommissioning at t=11.
        self.clock.advance_to(11)
        recovered.close_round("R", grace=5.0)  # deadline 16
        self.clock.advance_to(15.9)
        recovered.authorize(old_lease, cred)
        self.clock.advance_to(16.0)
        with self.assertRaises(BootstrapExpired):
            recovered.authorize(old_lease, cred)


class OfficialDNSTests(unittest.TestCase):
    def setUp(self):
        self.clock = VirtualClock(0.0)
        self.dns = OfficialDNS(self.clock, propagation_delay=2.0)
        self.cp1 = NodeIdentity("control-plane", "control-plane", "cp-old", 1)
        self.cp2 = NodeIdentity("control-plane", "control-plane", "cp-new", 2)

    def test_visibility_delay_and_generation_precedence(self):
        self.dns.publish("api.local", generation=1, publisher=self.cp1, endpoints=["cp-old:8443"])
        with self.assertRaises(NoOfficialRecord):
            self.dns.lookup("api.local", 1.999)
        rec = self.dns.lookup("api.local", 2.0)
        self.assertEqual(rec.generation, 1)

        self.clock.advance_to(3)
        self.dns.publish("api.local", generation=2, publisher=self.cp2, endpoints=["cp-new:8443"])
        # gen2 visible only at 5
        self.assertEqual(self.dns.lookup("api.local", 4.999).generation, 1)
        rec2 = self.dns.lookup("api.local", 5.0)
        self.assertEqual((rec2.generation, rec2.publisher.instance_id), (2, "cp-new"))

    def test_generations_must_be_monotonic(self):
        self.dns.publish("api.local", generation=2, publisher=self.cp2, endpoints=["x:1"])
        with self.assertRaises(ValueError):
            self.dns.publish("api.local", generation=1, publisher=self.cp1, endpoints=["y:1"])

    def test_resolver_cache_ttl_and_router_rejects_bootstrap_lease(self):
        resolver = AppResolver(self.dns, self.clock, cache_ttl=10.0)
        self.dns.publish("api.local", generation=1, publisher=self.cp1, endpoints=["cp-old:8443"])
        self.clock.advance_to(2)
        rec = resolver.resolve("api.local")
        self.assertEqual(rec.generation, 1)
        # Publish gen2 at t=3 (visible 5); cached gen1 is returned until t=12.
        self.clock.advance_to(3)
        self.dns.publish("api.local", generation=2, publisher=self.cp2, endpoints=["cp-new:8443"])
        self.clock.advance_to(11)
        cached = resolver.resolve("api.local")
        self.assertEqual(cached.generation, 1, "positive cache TTL keeps old record")
        self.clock.advance_to(12)
        refreshed = resolver.resolve("api.local")
        self.assertEqual(refreshed.generation, 2)

        router = AppRouter(resolver)
        lease = BootstrapLease(
            round_id="R", address="bootstrap://seed:1", allowed_components=frozenset({"storage-member"}),
            issued_at=0.0, ttl=10.0, ttl_expires_at=10.0,
        )
        with self.assertRaises(TypeError):
            router.route(lease)


class IdentityFenceTests(unittest.TestCase):
    def test_older_incarnation_is_stale_newer_is_accepted(self):
        fence = IdentityFence()
        old = NodeIdentity("sup", "bootstrap-supervisor", "sup-1", 1)
        new = NodeIdentity("sup", "bootstrap-supervisor", "sup-2", 2)
        fence.observe(old)
        fence.observe(new)
        self.assertEqual(fence.latest_incarnation["sup"], 2)
        with self.assertRaises(StaleIdentity):
            fence.observe(old)


class StateStoreTests(unittest.TestCase):
    def test_atomic_roundtrip(self):
        with tempfile.TemporaryDirectory() as td:
            store = JsonStateStore(f"{td}/nested/state.json")
            self.assertFalse(store.exists())
            store.save({"phase": "DISCOVERING", "n": 2})
            self.assertTrue(store.exists())
            self.assertEqual(store.load()["phase"], "DISCOVERING")


if __name__ == "__main__":
    unittest.main()
