"""Run the three canonical acceptance scenarios and require every check."""

import tempfile
import unittest

from cluster_bootstrap.world import Harness
from cluster_bootstrap.scenarios import (
    run_first_boot,
    run_interrupted_recovery,
    run_two_address_sets,
)


class ScenarioAcceptanceTests(unittest.TestCase):
    def _run(self, fn):
        with tempfile.TemporaryDirectory(prefix="cb-test-") as td:
            h = Harness(tmpdir=td, propagation_delay=2.0)
            report = fn(h)
            if not report.ok:
                for c in report.failed():
                    print(f"FAILED CHECK {report.key}: {c.name} -- {c.detail}")
            self.assertTrue(
                report.ok,
                msg=f"{report.key} had {len(report.failed())} failed checks:\n"
                + "\n".join(f"  - {c.name}: {c.detail}" for c in report.failed()),
            )
            return report

    def test_scenario_1_first_boot(self):
        report = self._run(run_first_boot)
        self.assertEqual(report.facts["official_takeover_at"], 6.0)
        self.assertEqual(report.facts["bootstrap_expires_at"], 11.0)

    def test_scenario_2_interrupted_recovery(self):
        report = self._run(run_interrupted_recovery)
        self.assertEqual(report.facts["interrupted_at"], 4.0)
        self.assertEqual(report.facts["recovered_at"], 6.0)
        self.assertEqual(report.facts["official_takeover_at"], 11.0)
        self.assertEqual(report.facts["bootstrap_expires_at"], 16.0)

    def test_scenario_3_two_address_sets(self):
        report = self._run(run_two_address_sets)
        self.assertEqual(report.facts["two_sets_received_at"], 10.0)
        self.assertEqual(report.facts["takeover_gen1_at"], 9.0)
        self.assertEqual(report.facts["takeover_gen2_at"], 13.0)
        self.assertEqual(report.facts["bootstrap_expired_at"], 14.0)
        self.assertEqual(report.facts["old_generation_fenced_at"], 19.0)


if __name__ == "__main__":
    unittest.main()
