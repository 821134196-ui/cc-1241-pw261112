# This file makes the repository root importable when tests are run with
# pytest from the repository root (pytest inserts the conftest directory into
# sys.path in prepend mode).  The test suite itself is stdlib unittest and runs
# under `python -m unittest discover -s tests` with no pytest dependency.
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
