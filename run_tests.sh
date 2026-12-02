#!/usr/bin/env bash
# Run the full verification: unit/acceptance tests plus the three-scenario demo.
set -euo pipefail
cd "$(dirname "$0")"

echo "==> Running unittest suite"
python3 -m unittest discover -s tests -v "$@"

echo
echo "==> Running acceptance demo (three scenarios with timelines)"
python3 -m cluster_bootstrap.demo
