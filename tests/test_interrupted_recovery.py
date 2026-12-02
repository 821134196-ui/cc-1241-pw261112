"""Use case 2 — bootstrap process interruption and recovery.

Verifies that:

* the bootstrap checkpoint is durable and contains the formed membership phase;
* killing the process removes the temporary listener while the storage mesh
  keeps working peer-to-peer;
* a recovered supervisor loads the checkpoint and re-binds the SAME temporary
  address under a NEW identity (new instance id + incarnation bump);
* restored credentials/round state still authorize the outstanding leases;
* an older incarnation of the same stable node is fenced as stale;
* after recovery the control plane completes publication and official routing
  takes over at the asserted instant, and the temporary set expires on policy.
"""

import json
import os
import tempfile
import unittest

from cluster_bootstrap.clients import bootstrap_discover, bootstrap_ping, storage_join
from cluster_bootstrap.errors import BootstrapExpired, EndpointUnreachable, NoOfficialRecord, StaleIdentity
from cluster_bootstrap.identity import NodeIdentity
from cluster_bootstrap.scenarios import CP_NAME
from cluster_bootstrap.world import Harness


class InterruptedRecoveryUseCaseTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="cb-recovery-")
        self.td = self._td.name
        self.h = Harness(tmpdir=self.td, propagation_delay=2.0)
        self.SEED = "bootstrap://seed-b:7100"
        self.STATE = "sup-b.json"
        self.sup1 = self.h.supervisor(instance_id="sup-b1", address=self.SEED,
                                      state_name=self.STATE, incarnation=1)
        self.leases = self.sup1.bootstrap("R-B", [self.SEED], cluster_id="c-b", ttl=600.0)
        self.lease = self.leases[0]
        self.cred_s1 = self.sup1.directory.issue_credential("storage-member", "storage-1")
        self.cred_s2 = self.sup1.directory.issue_credential("storage-member", "storage-2")
        self.cred_cp = self.sup1.directory.issue_credential("control-plane-bootstrap", "cp")
        self.n1 = self.h.storage_node("storage-1", "b1:7200", "b-n1", state_name="b-s1.json")
        self.n2 = self.h.storage_node("storage-2", "b2:7200", "b-n2", state_name="b-s2.json")
        self.cp = self.h.control_plane("cp-b", "cp-b:8443", incarnation=1)
        self.app = self.h.application("app-b", cache_ttl=0.0)

    def tearDown(self):
        self._td.cleanup()

    def test_interrupt_recover_and_takeover_timing(self):
        # Form the storage cluster before the interruption.
        self.h.advance_to(1)
        self.assertTrue(storage_join(self.n1, self.SEED, self.lease, self.cred_s1).ok)
        self.h.advance_to(2)
        r2 = storage_join(self.n2, self.SEED, self.lease, self.cred_s2)
        self.assertTrue(r2.ok, r2.error)
        self.n1.learn_members(r2.payload["members"], r2.payload["membership_epoch"])

        # Checkpoint on disk is a real JSON file with the resumed state.
        ckpt_path = os.path.join(self.td, self.STATE)
        self.assertTrue(os.path.exists(ckpt_path))
        with open(ckpt_path, encoding="utf-8") as fh:
            on_disk = json.load(fh)
        self.assertEqual(on_disk["phase"], "STORAGE_FORMED")
        self.assertEqual(len(on_disk["board"]["members"]), 2)
        self.assertEqual(on_disk["identity"]["incarnation"], 1)

        # Interrupt the bootstrap process at t=4 (before DNS publication).
        self.h.advance_to(4)
        self.sup1.kill(reason="crash")
        self.assertFalse(self.h.net.is_bound(self.SEED))
        with self.assertRaises(EndpointUnreachable):
            bootstrap_ping(self.n1.identity, self.h.net, self.SEED, self.lease, self.cred_s1)
        with self.assertRaises(NoOfficialRecord):
            self.app.resolver.resolve(CP_NAME)

        # Storage nodes keep their direct mesh.
        self.h.advance_to(5)
        self.assertTrue(all(self.n1.peer_mesh_ok().values()))

        # Recover at t=6 as a new identity over the same checkpoint file.
        self.h.advance_to(6)
        sup2 = self.h.recover_supervisor(self.STATE, instance_id="sup-b2",
                                         address=self.SEED, incarnation=2)
        owner = self.h.net.owner(self.SEED)
        self.assertEqual((owner.node_id, owner.instance_id, owner.incarnation),
                         ("bootstrap-supervisor", "sup-b2", 2))
        self.assertEqual(sup2.phase, "STORAGE_FORMED")
        self.assertIn("R-B", sup2.directory.rounds)
        self.assertEqual(sup2.directory.credential_for("storage-1").secret, self.cred_s1.secret)

        # Re-contact: the member fence sees incarnation 2 and rejects inc 1.
        self.h.advance_to(7)
        d = bootstrap_discover(self.n1.identity, self.h.net, self.SEED, self.lease,
                               self.cred_s1, fence=self.n1.fence)
        self.assertTrue(d.ok, d.error)
        self.assertEqual(self.n1.fence.latest_incarnation["bootstrap-supervisor"], 2)
        with self.assertRaises(StaleIdentity):
            self.n1.fence.observe(
                NodeIdentity("bootstrap-supervisor", "bootstrap-supervisor", "sup-b1", 1),
                where="late-delayed-reply",
            )

        # Complete the flow: publish at t=9 -> visible/takeover at t=11.
        self.h.advance_to(9)
        recs = self.cp.publish_official(1, {CP_NAME: ["cp-b:8443"]}, reason="post-recovery")
        self.assertEqual(max(r.visible_at for r in recs), 11.0)
        self.h.advance_to(10)
        with self.assertRaises(NoOfficialRecord):
            self.app.resolver.resolve(CP_NAME)
        self.h.advance_to(11)
        rec = self.app.resolver.resolve(CP_NAME)
        self.assertEqual(rec.generation, 1)
        self.assertEqual(self.app.resolver.observations[-1]["t"], 11.0)
        self.assertTrue(self.app.call(CP_NAME).ok)
        self.assertEqual(self.app.latest_call().endpoint, "cp-b:8443")

        # Temp set expires at 16; boundary probes.
        expiry = sup2.decommission(grace=5.0)
        self.assertEqual(expiry, 16.0)
        self.h.advance_to(15.9)
        self.assertTrue(bootstrap_ping(self.n2.identity, self.h.net, self.SEED,
                                       self.lease, self.cred_s2).ok)
        self.h.advance_to(16.0)
        with self.assertRaises(BootstrapExpired):
            sup2.directory.authorize(self.lease, self.cred_s2)
        with self.assertRaises(EndpointUnreachable):
            bootstrap_ping(self.n2.identity, self.h.net, self.SEED, self.lease, self.cred_s2)

        # The recovered checkpoint records the finished, decommissioned flow.
        with open(ckpt_path, encoding="utf-8") as fh:
            final = json.load(fh)
        self.assertEqual(final["phase"], "DECOMMISSIONED")
        self.assertEqual(final["directory"]["rounds"][0]["deadline"], 16.0)


if __name__ == "__main__":
    unittest.main()
