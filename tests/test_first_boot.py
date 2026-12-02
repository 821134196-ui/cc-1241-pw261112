"""Use case 1 — first startup.

Verifies the complete happy path and, with exact virtual-clock probes:

* the application has no official route (and no bootstrap access) before the
  official record is visible;
* storage nodes discover each other only through capability-gated temporary
  addresses;
* official routing takes over at the propagation-visible instant;
* the temporary address remains usable inside the drain window and is invalid
  at the exact expiry boundary (logical gate + physical listener).
"""

import tempfile
import unittest

from cluster_bootstrap.clients import bootstrap_discover, bootstrap_ping, storage_join
from cluster_bootstrap.errors import (
    BootstrapExpired,
    BootstrapUnauthorized,
    EndpointUnreachable,
    NoOfficialRecord,
)
from cluster_bootstrap.scenarios import CP_NAME, STORAGE_NAME
from cluster_bootstrap.transport import Message
from cluster_bootstrap.world import Harness


class FirstBootUseCaseTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="cb-first-")
        self.td = self._td.name
        self.h = Harness(tmpdir=self.td, propagation_delay=2.0)
        self.SEED = "bootstrap://seed-1:7100"
        self.sup = self.h.supervisor(instance_id="sup-a", address=self.SEED,
                                      state_name="sup-a.json", incarnation=1)
        self.leases = self.sup.bootstrap("R1", [self.SEED], cluster_id="c1", ttl=600.0)
        self.lease = self.leases[0]
        self.cred_s1 = self.sup.directory.issue_credential("storage-member", "storage-1")
        self.cred_s2 = self.sup.directory.issue_credential("storage-member", "storage-2")
        self.cred_cp = self.sup.directory.issue_credential("control-plane-bootstrap", "cp")
        self.n1 = self.h.storage_node("storage-1", "s1:7200", "n1", state_name="s1.json")
        self.n2 = self.h.storage_node("storage-2", "s2:7200", "n2", state_name="s2.json")
        self.app = self.h.application("app", cache_ttl=0.0)

    def tearDown(self):
        self._td.cleanup()

    def test_application_is_blind_to_bootstrap_and_official_initially_absent(self):
        with self.assertRaises(NoOfficialRecord):
            self.app.resolver.resolve(CP_NAME)
        with self.assertRaises(NoOfficialRecord):
            self.app.call(CP_NAME)
        # The app role cannot be provisioned with a bootstrap credential.
        with self.assertRaises(BootstrapUnauthorized):
            self.sup.directory.issue_credential("application", "app")
        # And a lease object cannot be fed to the official router.
        with self.assertRaises(TypeError):
            self.app.router.route(self.lease)

    def test_full_first_boot_takeover_and_temp_expiry_boundaries(self):
        # t=1..2: discovery + quorum.
        self.h.advance_to(1.0)
        r1 = storage_join(self.n1, self.SEED, self.lease, self.cred_s1)
        self.assertTrue(r1.ok, r1.error)
        self.h.advance_to(2.0)
        r2 = storage_join(self.n2, self.SEED, self.lease, self.cred_s2)
        self.assertTrue(r2.ok, r2.error)
        self.n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])
        self.assertTrue(all(self.n1.peer_mesh_ok().values()))
        self.assertTrue(all(self.n2.peer_mesh_ok().values()))
        self.assertIsNotNone(self.h.timeline.first("bootstrap.storage_quorum_formed"))

        # t=3: CP uses the gated bootstrap set to reach storage.
        self.h.advance_to(3.0)
        cp = self.h.control_plane("cp-inst", "cp:8443", incarnation=1)
        d = bootstrap_discover(cp.identity, self.h.net, self.SEED, self.lease, self.cred_cp)
        self.assertTrue(d.ok, d.error)
        for m in d.payload["members"]:
            pong = self.h.net.call(m["endpoint"], Message(type="member.ping", sender=cp.identity))
            self.assertTrue(pong.ok)

        # t=4 publish -> visible t=6.
        self.h.advance_to(4.0)
        cp.publish_official(1, {CP_NAME: ["cp:8443"], STORAGE_NAME: ["s1:7200", "s2:7200"]},
                             reason="first")
        self.h.advance_to(5.0)
        with self.assertRaises(NoOfficialRecord):
            self.app.resolver.resolve(CP_NAME)

        # Exact takeover instant.
        self.h.advance_to(6.0)
        rec = self.app.resolver.resolve(CP_NAME)
        self.assertEqual(rec.generation, 1)
        self.assertEqual(self.app.resolver.observations[-1]["t"], 6.0)
        resp = self.app.call(CP_NAME)
        self.assertTrue(resp.ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp:8443")
        self.assertEqual(self.app.latest_call().generation, 1)

        # Round decommission: deadline 6 + 5 = 11.
        expiry = self.sup.decommission(grace=5.0)
        self.assertEqual(expiry, 11.0)

        # Just before the boundary the designated component still gets through
        # both the logical gate and the live seed listener.
        self.h.advance_to(10.999)
        self.assertEqual(self.sup.directory.authorize(self.lease, self.cred_s1), self.SEED)
        ping = bootstrap_ping(self.n1.identity, self.h.net, self.SEED, self.lease, self.cred_s1)
        self.assertTrue(ping.ok, ping.error)
        self.assertTrue(self.h.net.is_bound(self.SEED))

        # At the boundary: gate rejects (inclusive >=) and the sweep has closed
        # the physical listener.
        self.h.advance_to(11.0)
        with self.assertRaises(BootstrapExpired):
            self.sup.directory.authorize(self.lease, self.cred_s1)
        with self.assertRaises(EndpointUnreachable):
            bootstrap_ping(self.n1.identity, self.h.net, self.SEED, self.lease, self.cred_s1)

        # Official routing is unaffected afterwards.
        self.h.advance_to(12.0)
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp:8443")
        self.assertTrue(all(not c.endpoint.startswith("bootstrap://") for c in self.app.calls))


if __name__ == "__main__":
    unittest.main()
