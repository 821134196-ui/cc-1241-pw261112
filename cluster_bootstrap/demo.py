"""Run the three acceptance scenarios and print the verification report.

Usage:  python -m cluster_bootstrap.demo
"""

from __future__ import annotations

import sys

from .scenarios import run_all_scenarios


def main(argv: list[str] | None = None) -> int:
    reports = run_all_scenarios()
    for report in reports:
        print(report.render(with_timeline=True))
    total = sum(len(r.checks) for r in reports)
    failed = sum(len(r.failed()) for r in reports)
    print("=" * 72)
    print(f"SCENARIO SUMMARY: {len(reports)} scenarios, {total - failed}/{total} checks passed")
    for r in reports:
        print(f"  {r.key}: {'PASS' if r.ok else 'FAIL'} ({len(r.checks) - len(r.failed())}/{len(r.checks)})")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
