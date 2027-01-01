"""The coverage ledger and its watermark math
(monitoring/scripts/ci_observe_coverage.py).

One row per in-scope run or pull request and store records whether the
store holds that record. The two watermarks answer "data complete
through" from those states: the strict watermark stops one second before
the earliest pending or terminal item, the resolved watermark passes
terminal gaps and shows their count, and a late item behind a watermark
retracts it. Rows age out at CI_OBSERVE_KEEP_DAYS like the stores they
describe.
"""

from __future__ import annotations

import sqlite3
from dataclasses import replace

import pytest

from coverage_helpers import (
    NOW,
    NOW_TEXT,
    CoverageItem,
    compute_watermarks,
    ensure_schema,
    item,
    items_for,
    prune_coverage,
    upsert_item,
    watermarks_for,
)


@pytest.fixture
def conn():
    """An in-memory ledger with the coverage schema in place."""
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


def test_pending_item_blocks_both_watermarks(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"))
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "pending", "2027-01-01T11:00:00Z"))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] == "2027-01-01T10:59:59Z"
    assert marks["test_results"]["resolved_complete_through"] == "2027-01-01T10:59:59Z"


def test_terminal_item_blocks_only_strict_watermark(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"))
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "terminal", "2027-01-01T11:00:00Z"))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] == "2027-01-01T10:59:59Z"
    assert marks["test_results"]["resolved_complete_through"] == NOW_TEXT
    assert marks["test_results"]["terminal_count"] == 1


def test_late_item_retracts_a_watermark(conn):
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "complete", "2027-01-01T11:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == NOW_TEXT
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "pending", "2027-01-01T10:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == "2027-01-01T09:59:59Z"


def test_not_applicable_does_not_block(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "not_applicable", "2027-01-01T10:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == NOW_TEXT


def test_old_terminal_item_ages_out(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "terminal", "2026-09-01T10:00:00Z"))
    prune_coverage(conn, NOW)
    assert items_for(conn, "test_results") == []


def test_unknown_finish_time_blocks_the_watermark(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", ""))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] is None
    prune_coverage(conn, NOW)
    assert len(items_for(conn, "test_results")) == 1


def test_unknown_pending_finish_time_hides_the_oldest(conn):
    """A pending row without finished_at could be older than every known
    one, so the oldest pending age is unknown, never the youngest known
    time presented as the oldest."""
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "pending", "2027-01-01T11:00:00Z"))
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "pending", ""))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["oldest_pending"] is None
    assert marks["test_results"]["pending_count"] == 2


def test_empty_ledger_has_no_watermark(conn):
    """A store with no rows has no watermark: an empty store is proved by
    its verifier, never assumed here."""
    assert compute_watermarks(conn, NOW) == {}


def test_watermarks_for_groups_the_items_it_is_given():
    """watermarks_for is pure: the verifier proves a watermark from the
    items it observed itself, not from the ledger."""
    marks = watermarks_for(
        [
            item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"),
            item("run:osac:2:vmaas", "spans", "pending", "2027-01-01T11:00:00Z"),
            item("run:osac:3:vmaas", "spans", "terminal", "2027-01-01T10:30:00Z"),
        ],
        NOW,
    )
    assert set(marks) == {"test_results", "spans"}
    assert set(marks["spans"]) == {
        "data_complete_through",
        "resolved_complete_through",
        "pending_count",
        "terminal_count",
        "oldest_pending",
    }
    # The earliest of two blockers pins the strict boundary; only pending
    # pins the resolved one.
    assert marks["spans"]["data_complete_through"] == "2027-01-01T10:29:59Z"
    assert marks["spans"]["resolved_complete_through"] == "2027-01-01T10:59:59Z"
    assert marks["spans"]["pending_count"] == 1
    assert marks["spans"]["terminal_count"] == 1
    assert marks["spans"]["oldest_pending"] == "2027-01-01T11:00:00Z"
    assert marks["test_results"]["data_complete_through"] == NOW_TEXT
    assert marks["test_results"]["resolved_complete_through"] == NOW_TEXT
    assert marks["test_results"]["pending_count"] == 0
    assert marks["test_results"]["oldest_pending"] is None


def test_upsert_round_trips_and_replaces(conn):
    """Every field survives the ledger, the state filter selects one state,
    and a second write of the same (item_key, store) replaces the row."""
    pending = CoverageItem(
        item_key="run:osac:9:vmaas", store="test_results", kind="run", repo="osac",
        run_id="9", suite="vmaas", finished_at="2027-01-01T09:00:00Z", state="pending",
        reason="no artifact", attempts=2, last_attempt_at="2027-01-01T11:00:00Z",
        next_retry_at="2027-01-01T12:10:00Z", updated_at=NOW_TEXT,
        details={"artifact_ids": [42, 43]},
    )
    complete = item("run:osac:10:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z")
    upsert_item(conn, pending)
    upsert_item(conn, complete)
    assert items_for(conn, "test_results") == [pending, complete]
    assert items_for(conn, "test_results", "pending") == [pending]
    resolved = replace(pending, state="complete", reason="", updated_at="2027-01-01T11:30:00Z")
    upsert_item(conn, resolved)
    assert items_for(conn, "test_results") == [resolved, complete]


def test_unanchored_pending_item_leaves_no_watermark(conn):
    """A pending item without finished_at cannot be placed on the time
    line, so no watermark may claim an instant: never a fresh timestamp."""
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"))
    upsert_item(conn, CoverageItem(item_key="pr:osac:7", store="pull_requests",
                                   kind="pull_request", repo="osac", number=7,
                                   state="pending", updated_at=NOW_TEXT))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] == NOW_TEXT
    assert marks["pull_requests"]["data_complete_through"] is None
    assert marks["pull_requests"]["resolved_complete_through"] is None
    assert marks["pull_requests"]["pending_count"] == 1


def test_prune_returns_the_count_and_keeps_younger_rows(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "terminal", "2026-09-01T10:00:00Z"))
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "complete", "2026-12-05T12:00:00Z"))
    assert prune_coverage(conn, NOW) == 1
    assert prune_coverage(conn, NOW) == 0
    assert items_for(conn, "test_results") == [
        item("run:osac:2:vmaas", "test_results", "complete", "2026-12-05T12:00:00Z")
    ]


def test_registry_day_cache_keeps_one_row_per_day(conn):
    """The verifier's per-day registry proof cache: one row per day,
    replaced on every recheck, so a full-window proof costs its GitHub
    calls once a day."""
    conn.execute(
        "INSERT INTO coverage_registry_days (day, etag, run_ids, checked_at) "
        "VALUES ('2026-12-31', 'etag-1', '[501, 502]', ?)",
        (NOW_TEXT,),
    )
    conn.execute(
        "INSERT OR REPLACE INTO coverage_registry_days (day, etag, run_ids, checked_at) "
        "VALUES ('2026-12-31', 'etag-2', '[501]', ?)",
        (NOW_TEXT,),
    )
    rows = conn.execute(
        "SELECT day, etag, run_ids, checked_at FROM coverage_registry_days"
    ).fetchall()
    assert rows == [("2026-12-31", "etag-2", "[501]", NOW_TEXT)]
