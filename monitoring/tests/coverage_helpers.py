"""Builders and the loaded module for the coverage tests.

monitoring/scripts is not a package (the scripts are run directly, not
imported), so ci_observe_coverage.py is loaded from its path the way
conftest.py loads the other script modules, once per session, and its
public names are re-exported here so the test modules read the same
names as the production callers. The plan's later coverage tasks add
their own builders to this module.
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"


def _load_coverage():
    """Load ci_observe_coverage.py once, under its own name, so every
    test module shares one module object with any sibling import."""
    if "ci_observe_coverage" in sys.modules:
        return sys.modules["ci_observe_coverage"]
    spec = importlib.util.spec_from_file_location(
        "ci_observe_coverage", SCRIPTS_DIR / "ci_observe_coverage.py"
    )
    module = importlib.util.module_from_spec(spec)
    sys.modules["ci_observe_coverage"] = module
    spec.loader.exec_module(module)
    return module


coverage = _load_coverage()

STORES = coverage.STORES
CoverageItem = coverage.CoverageItem
ensure_schema = coverage.ensure_schema
upsert_item = coverage.upsert_item
items_for = coverage.items_for
watermarks_for = coverage.watermarks_for
compute_watermarks = coverage.compute_watermarks
prune_coverage = coverage.prune_coverage

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
NOW_TEXT = "2027-01-01T12:00:00Z"


def item(item_key, store, state, finished_at):
    """A run-kind ledger row; the suite and run id come from the key."""
    return CoverageItem(item_key=item_key, store=store, kind="run", repo="osac",
                        run_id=item_key.split(":")[2], suite="vmaas",
                        finished_at=finished_at, state=state,
                        updated_at=NOW_TEXT)
