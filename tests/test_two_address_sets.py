"""Use case 3 — after recovery a joining component receives BOTH address sets.

Timeline under test (virtual seconds):

* t=1..3  first bootstrap attempt forms a 2-node storage quorum, then the
  bootstrap process is interrupted;
* t=5     recovered supervisor returns as a new identity (incarnation 2);
* t=7..9  old control-plane identity (cp-old/inc1) publishes official gen=1,
          visible and taken over at t=9; round decommission gives the temp
          set expiry t=14;
* t=10    new storage node storage-3 joins with the ORIGINAL temp set and its
          join reply carries the official gen=1 set -> the component address
          book holds both;
* t=11..13 new control-plane identity (cp-new/inc2) publishes gen=2; official
          routing switches at t=13; the old gen=1 CP is registered with a
          drain grace ending t=19;
* t=14    bootstrap temp addresses expire (gate + listener); permanent mesh
          and official routing keep working;
* t=15/18 a cached-gen1 client still reaches the OLD CP (old generation briefly
          still responds);
* t=19    grace deadline fences cp-old; the cached client re-resolves to gen=2.
"""

import tempfile
import unittest

from cluster_bootstrap.addresses import ComponentAddressBook
from cluster_bootstrap.clients import bootstrap_discover, bootstrap_ping, storage_join
from cluster_bootstrap.errors import BootstrapExpired, EndpointUnreachable, StaleIdentity
from cluster_bootstrap.identity import NodeIdentity
from cluster_bootstrap.scenarios import CP_NAME, STORAGE_NAME
from cluster_bootstrap.transport import Message
from cluster_bootstrap.world import Harness


class TwoAddressSetsUseCaseTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="cb-two-sets-")
        self.h = Harness(tmpdir=self._td.name, propagation_delay=2.0)
        self.SEED = "bootstrap://seed-c:7100"
        self.STATE = "sup-c.json"
        self.sup1 = self.h.supervisor(instance_id="sup-c1", address=self.SEED,
                                      state_name=self.STATE, incarnation=1)
        self.leases = self.sup1.bootstrap("R-C", [self.SEED], cluster_id="c-c", ttl=600.0)
        self.lease = self.leases[0]
        self.cred_s1 = self.sup1.directory.issue_credential("storage-member", "storage-1")
        self.cred_s2 = self.sup1.directory.issue_credential("storage-member", "storage-2")
        self.cred_s3 = self.sup1.directory.issue_credential("storage-member", "storage-3")
        self.cred_cp = self.sup1.directory.issue_credential("control-plane-bootstrap", "cp")
        self.n1 = self.h.storage_node("storage-1", "c1:7200", "c-n1")
        self.n2 = self.h.storage_node("storage-2", "c2:7200", "c-n2")
        self.cp_old = self.h.control_plane("cp-old-inst", "cp-old:8443", incarnation=1)
        self.app = self.h.application("app-c", cache_ttl=0.0)
        self.legacy = self.h.application("legacy-app", cache_ttl=10.0)

    def tearDown(self):
        self._td.cleanup()

    def test_two_sets_precedence_handover_and_expiry(self):
        # Interrupted first attempt.
        self.h.advance_to(1)
        self.assertTrue(storage_join(self.n1, self.SEED, self.lease, self.cred_s1).ok)
        self.h.advance_to(2)
        r2 = storage_join(self.n2, self.SEED, self.lease, self.cred_s2)
        self.assertTrue(r2.ok, r2.error)
        self.n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])
        self.h.advance_to(3)
        self.sup1.kill("interrupted")
        self.assertFalse(self.h.net.is_bound(self.SEED))
        self.h.advance_to(4)
        self.assertTrue(all(self.n1.peer_mesh_ok().values()))

        # Recovery with new identity.
        self.h.advance_to(5)
        sup2 = self.h.recover_supervisor(self.STATE, instance_id="sup-c2",
                                         address=self.SEED, incarnation=2)
        self.assertEqual(self.h.net.owner(self.SEED).instance_id, "sup-c2")

        # Old CP publishes gen=1; takeover at t=9.
        self.h.advance_to(6)
        d = bootstrap_discover(self.cp_old.identity, self.h.net, self.SEED,
                               self.lease, self.cred_cp)
        self.assertTrue(d.ok, d.error)
        self.h.advance_to(7)
        self.cp_old.publish_official(
            1, {CP_NAME: ["cp-old:8443"], STORAGE_NAME: ["c1:7200", "c2:7200"]},
            reason="gen1")
        self.h.advance_to(9)
        rec1 = self.app.resolver.resolve(CP_NAME)
        self.assertEqual((rec1.generation, rec1.publisher.instance_id), (1, "cp-old-inst"))
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp-old:8443")
        self.assertTrue(self.legacy.call(CP_NAME).ok)  # caches gen1 until t=19

        # Temp set deadline 14.
        self.assertEqual(sup2.decommission(grace=5.0), 14.0)
        sup2.attach_official_hint({
            "official": {
                CP_NAME: {"generation": 1, "endpoints": ["cp-old:8443"]},
                STORAGE_NAME: {"generation": 1, "endpoints": ["c1:7200", "c2:7200"]},
            }
        })

        # t=10: new node receives both sets at once.
        self.h.advance_to(10)
        n3 = self.h.storage_node("storage-3", "c3:7200", "c-n3")
        r3 = storage_join(n3, self.SEED, self.lease, self.cred_s3)
        self.assertTrue(r3.ok, r3.error)
        book = ComponentAddressBook()
        bset = book.receive_bootstrap([self.lease], 10.0,
                                      expires_at=sup2.directory.round_expiry("R-C"))
        oset = book.receive_official_hint(r3.payload["official_hint"], 10.0)
        self.assertTrue(book.has_both())
        self.assertEqual(bset.kind, "bootstrap-temporary")
        self.assertEqual(bset.entries, [self.SEED])
        self.assertEqual(bset.expires_at, 14.0)
        self.assertEqual(oset.kind, "official")
        self.assertEqual(oset.generation, 1)
        self.assertIn("cp-old:8443", oset.entries)
        self.assertIn("c1:7200", oset.entries)
        self.assertFalse(set(bset.entries) & set(oset.entries))
        # The joining node immediately dials peers at permanent endpoints.
        self.assertTrue(all(n3.peer_mesh_ok().values()))
        with self.assertRaises(StaleIdentity):
            n3.fence.observe(NodeIdentity("bootstrap-supervisor", "bootstrap-supervisor",
                                          "sup-c1", 1), where="stale")

        # t=11: new CP identity publishes gen=2.
        self.h.advance_to(11)
        cp_new = self.h.control_plane("cp-new-inst", "cp-new:8443", incarnation=2)
        dnew = bootstrap_discover(cp_new.identity, self.h.net, self.SEED,
                                  self.lease, self.cred_cp)
        self.assertTrue(dnew.ok)
        self.assertEqual(len(dnew.payload["members"]), 3)
        cp_new.publish_official(
            2,
            {CP_NAME: ["cp-new:8443"],
             STORAGE_NAME: ["c1:7200", "c2:7200", "c3:7200"]},
            reason="handover")

        # t=12: gen2 still propagating -> old gen1 still official.
        self.h.advance_to(12)
        self.assertEqual(self.app.resolver.resolve(CP_NAME).generation, 1)
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp-old:8443")

        # t=13: gen2 takeover to the new identity; register old-route grace.
        self.h.advance_to(13)
        rec2 = self.app.resolver.resolve(CP_NAME)
        self.assertEqual((rec2.generation, rec2.publisher.instance_id, rec2.publisher.incarnation),
                         (2, "cp-new-inst", 2))
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp-new:8443")
        legacy_route = self.h.handover.register(
            name=CP_NAME, endpoint="cp-old:8443", generation=1,
            identity=self.cp_old.identity, grace=6.0,
            fence=lambda route: self.cp_old.fence("grace expired"),
        )
        self.assertEqual(legacy_route.expires_at, 19.0)

        # t=14: temp addresses expire; durable membership + official path survive.
        self.h.advance_to(14)
        with self.assertRaises(BootstrapExpired):
            sup2.directory.authorize(self.lease, self.cred_s3)
        with self.assertRaises(EndpointUnreachable):
            bootstrap_ping(n3.identity, self.h.net, self.SEED, self.lease, self.cred_s3)
        self.assertTrue(all(n3.peer_mesh_ok().values()))
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp-new:8443")

        # t=15/18: cached-gen1 client still hits the responsive old CP.
        self.h.advance_to(15)
        self.assertTrue(self.legacy.call(CP_NAME).ok)
        self.assertEqual(self.legacy.latest_call().endpoint, "cp-old:8443")
        self.assertEqual(self.legacy.latest_call().generation, 1)
        status = self.cp_old.call_status()
        self.assertTrue(status.ok)
        self.assertEqual((status.payload["generation"], status.payload["instance_id"]),
                         (1, "cp-old-inst"))
        self.h.advance_to(18)
        self.assertTrue(self.legacy.call(CP_NAME).ok)
        self.assertEqual(self.legacy.latest_call().endpoint, "cp-old:8443")

        # t=19: fence deadline -> old CP gone; legacy client refreshes to gen2.
        self.h.advance_to(19)
        self.assertTrue(self.h.handover.legacy[0].fenced)
        with self.assertRaises(EndpointUnreachable):
            self.h.net.call("cp-old:8443", Message(type="cp.status", sender=self.cp_old.identity))
        self.assertTrue(self.legacy.call(CP_NAME).ok)
        self.assertEqual(self.legacy.latest_call().endpoint, "cp-new:8443")
        self.assertEqual(self.legacy.latest_call().generation, 2)

        # t=20 steady state; temp stays dead; history keeps both generations.
        self.h.advance_to(20)
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().generation, 2)
        with self.assertRaises(BootstrapExpired):
            sup2.directory.authorize(self.lease, self.cred_s1)
        history = [(r.generation, r.publisher.instance_id, r.publisher.incarnation)
                   for r in self.h.dns.history[CP_NAME]]
        self.assertEqual(history, [(1, "cp-old-inst", 1), (2, "cp-new-inst", 2)])
        all_endpoints = [c.endpoint for c in self.app.calls + self.legacy.calls]
        self.assertTrue(all(not e.startswith("bootstrap://") for e in all_endpoints))


if __name__ == "__main__":
    unittest.main()
