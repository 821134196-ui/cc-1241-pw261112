"""Enforcement tests for the two architectural invariants:

1. the control plane cannot publish official DNS before storage quorum exists;
2. the bootstrap seed enforces credentials server-side over the RPC boundary
   (a forged/absent credential is rejected even if the caller knows the seed
   address).
"""

import tempfile
import unittest

from cluster_bootstrap.addresses import BootstrapCredential
from cluster_bootstrap.clients import storage_join
from cluster_bootstrap.errors import BootstrapUnauthorized, StorageNotReady
from cluster_bootstrap.world import Harness


class StorageReadinessGateTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="cb-enforce-")
        self.h = Harness(tmpdir=self._td.name)
        self.ready = {"v": False}
        self.cp = self.h.control_plane(
            "cp-gate", "cp-gate:8443",
            storage_ready=lambda: self.ready["v"],
        )

    def tearDown(self):
        self._td.cleanup()

    def test_publish_blocked_until_storage_ready(self):
        with self.assertRaises(StorageNotReady):
            self.cp.publish_official(1, {"svc.local": ["cp-gate:8443"]})
        self.assertEqual(self.h.dns.history, {})
        self.ready["v"] = True
        recs = self.cp.publish_official(1, {"svc.local": ["cp-gate:8443"]})
        self.assertEqual(len(recs), 1)
        self.assertEqual(self.cp.serving_generation, 1)


class ServerSideBootstrapAuthzTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(prefix="cb-authz-")
        self.h = Harness(tmpdir=self._td.name)
        self.SEED = "bootstrap://seed:7100"
        self.sup = self.h.supervisor(instance_id="sup", address=self.SEED)
        self.leases = self.sup.bootstrap("R", [self.SEED], ttl=600.0)
        self.lease = self.leases[0]
        self.valid = self.sup.directory.issue_credential("storage-member", "st-1")
        self.agent = self.h.storage_node("storage-1", "s1:7200", "n1")

    def tearDown(self):
        self._td.cleanup()

    def test_forged_credential_rejected_by_seed_handler(self):
        forged = BootstrapCredential(component="storage-member", owner="st-1", secret="btok-forged")
        resp = storage_join(self.agent, self.SEED, self.lease, forged)
        self.assertFalse(resp.ok)
        self.assertEqual(resp.error_kind, "BootstrapUnauthorized")
        # No membership was committed.
        self.assertEqual(self.sup.board.epoch, 0)

    def test_application_component_credential_cannot_be_used(self):
        # A non-designated component role is refused at credential issuance.
        with self.assertRaises(BootstrapUnauthorized):
            self.sup.directory.issue_credential("application", "app")

    def test_valid_credential_join_succeeds(self):
        resp = storage_join(self.agent, self.SEED, self.lease, self.valid)
        self.assertTrue(resp.ok, resp.error)
        self.assertEqual(self.sup.board.epoch, 1)


if __name__ == "__main__":
    unittest.main()
