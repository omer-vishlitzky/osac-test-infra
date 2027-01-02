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
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from coverage_helpers import (
    NOW,
    NOW_TEXT,
    CoverageItem,
    artifact,
    compute_watermarks,
    coverage,
    coverage_stores,
    derive_item,
    ensure_schema,
    insert_run_fetch,
    insert_suite_run,
    insert_test_run,
    item,
    items_for,
    merged,
    prune_coverage,
    ran_tests,
    recover,
    response,
    source_run,
    source_runs,
    status_document,
    status_document_for_path,
    sync_coverage,
    upsert_item,
    watermarks_for,
    zip_with_junit,
)
from helpers import iso


@pytest.fixture
def conn():
    """An in-memory ledger with the coverage schema in place."""
    connection = sqlite3.connect(":memory:")
    ensure_schema(connection)
    yield connection
    connection.close()


@pytest.fixture(autouse=True)
def frozen_clock(monkeypatch):
    """Pin the module clock to NOW: retention derivation must not depend on
    the wall clock of the machine running the tests."""
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return NOW.replace(tzinfo=None)
            return NOW.astimezone(tz)

    monkeypatch.setattr(coverage, "datetime", FrozenDateTime)


def _days_ago(days):
    """A stored UTC timestamp relative to the frozen NOW."""
    return (NOW - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")


@pytest.mark.parametrize("fetch_state", [None, "missing", "parsed"])
def test_expired_test_results_age_to_terminal(conn, fetch_state):
    """A run whose artifact is past the 30-day retention can never gain
    test rows, so the item ages out instead of holding the proof open
    forever (the same rule the spans and logs items already have)."""
    run = source_run(finished_at=_days_ago(40))
    if fetch_state is None:
        # The table exists (another run was fetched); this run has no row.
        insert_run_fetch(conn, "999")
    else:
        insert_run_fetch(conn, "501", state=fetch_state)
        if fetch_state == "parsed":
            # Another suite's rows: this suite's artifact never arrived.
            insert_test_run(conn, "501", suite_key="caas")
    item = derive_item(conn, run, "test_results")
    assert item.state == "terminal"
    assert "past retention" in item.reason


@pytest.mark.parametrize("fetch_state", [None, "missing", "parsed"])
def test_fresh_missing_test_results_stay_pending(conn, fetch_state):
    """Inside the artifact retention the missing rows are recoverable, so
    the item stays pending and keeps blocking the watermark."""
    run = source_run()
    if fetch_state is not None:
        insert_run_fetch(conn, "501", state=fetch_state)
        if fetch_state == "parsed":
            insert_test_run(conn, "501", suite_key="caas")
    item = derive_item(conn, run, "test_results")
    assert item.state == "pending"


def test_the_module_clock_is_frozen():
    assert coverage.datetime.now(UTC) == NOW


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


# -- source registry and state derivation -----------------------------------


def test_source_runs_expands_each_suite(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path, suite="vmaas")
    runs = source_runs(str(exporter_db), str(trends_db), NOW)
    assert [(r.run_id, r.suite) for r in runs] == [("501", "vmaas")]


def test_source_runs_expands_every_suite_of_one_run(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    insert_suite_run(conn, run_id="502", suite="it-fulfillment")
    insert_suite_run(conn, run_id="502", suite="it-operator")
    runs = source_runs(str(exporter_db), str(trends_db), NOW)
    assert [(r.run_id, r.suite) for r in runs] == [
        ("501", "vmaas"),
        ("502", "it-fulfillment"),
        ("502", "it-operator"),
    ]


def test_source_runs_fails_when_the_jobs_table_is_missing(tmp_path):
    """An unreadable fresh registry must not look like an empty one: the
    archive alone would let recent runs vanish while watermarks advance."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    exporter = sqlite3.connect(exporter_db)
    exporter.execute("DROP TABLE jobs")
    exporter.commit()
    exporter.close()
    with pytest.raises(sqlite3.OperationalError):
        source_runs(str(exporter_db), str(trends_db), NOW)


def test_fresh_registry_rows_are_completed_runs_only(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    exporter = sqlite3.connect(exporter_db)
    exporter.execute(
        "INSERT INTO jobs (id, repo, workflow, category, run_id, run_attempt,"
        " updated_at, created_at, event, steps_json, status)"
        " VALUES (9001, 'osac', 'E2E VMaaS Full Install', 'e2e', '502', 1,"
        " ?, ?, 'schedule', '[{\"name\": \"Run E2E tests\"}]', 'in_progress')",
        (NOW_TEXT, NOW_TEXT),
    )
    exporter.commit()
    exporter.close()

    assert [run.run_id for run in source_runs(str(exporter_db), str(trends_db), NOW)] == ["501"]

    exporter = sqlite3.connect(exporter_db)
    exporter.execute("UPDATE jobs SET status = 'completed' WHERE run_id = '502'")
    exporter.commit()
    exporter.close()

    assert [run.run_id for run in source_runs(str(exporter_db), str(trends_db), NOW)] == [
        "501", "502",
    ]


def test_run_that_never_reached_tests_is_not_applicable(conn):
    run = source_run(steps_json='[{"name": "install osac"}]')
    assert ran_tests(run) is False
    assert derive_item(conn, run, "test_results").state == "not_applicable"


@pytest.mark.parametrize("steps_json", ["[]", "", "{}", '[{"name": ""}]'])
def test_empty_or_unknown_steps_stay_in_scope(conn, steps_json):
    run = source_run(steps_json=steps_json)
    assert ran_tests(run) is True
    assert derive_item(conn, run, "test_results").state == "pending"


def test_ran_tests_recognizes_e2e_and_integration_steps():
    assert ran_tests(source_run(steps_json='[{"name": "Run E2E tests"}]')) is True
    assert ran_tests(source_run(steps_json='[{"name": "Run integration tests"}]')) is True
    assert ran_tests(source_run(steps_json='[{"name": "install osac"}]')) is False


def test_missing_test_rows_are_pending(conn):
    run = source_run()
    assert derive_item(conn, run, "test_results").state == "pending"


def test_parsed_test_rows_are_complete(conn):
    run = source_run()
    insert_run_fetch(conn, run.run_id, state="parsed")
    insert_test_run(conn, run.run_id)
    assert derive_item(conn, run, "test_results").state == "complete"


def test_no_data_test_rows_are_terminal_with_the_reason(conn):
    run = source_run()
    insert_run_fetch(conn, run.run_id, state="no_data", reason="artifact expired")
    item = derive_item(conn, run, "test_results")
    assert item.state == "terminal"
    assert item.reason == "artifact expired"


def test_parsed_without_stored_rows_stays_pending(conn):
    run = source_run()
    insert_run_fetch(conn, run.run_id, state="parsed")
    assert derive_item(conn, run, "test_results").state == "pending"


def test_sync_coverage_writes_one_row_per_run_and_store(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    counts = sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    assert counts["test_results"] == 1
    assert {i.store for i in items_for(conn, "test_results")} == {"test_results"}


def test_sync_coverage_writes_every_run_store(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    counts = sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    assert counts == {"test_results": 1, "spans": 1, "logs": 1, "root_causes": 1}
    assert {i.store for i in items_for(conn, "spans")} == {"spans"}
    assert {i.store for i in items_for(conn, "logs")} == {"logs"}
    assert {i.store for i in items_for(conn, "root_causes")} == {"root_causes"}


def test_sync_coverage_preserves_retry_state(tmp_path):
    """Re-deriving a pending item must not reset the reconciler's backoff."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    pending = items_for(conn, "test_results")[0]
    upsert_item(conn, replace(
        pending,
        attempts=3,
        last_attempt_at="2027-01-01T11:30:00Z",
        next_retry_at="2027-01-01T13:00:00Z",
        details={"stale": True},
    ))
    sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    after = items_for(conn, "test_results")[0]
    assert after.attempts == 3
    assert after.last_attempt_at == "2027-01-01T11:30:00Z"
    assert after.next_retry_at == "2027-01-01T13:00:00Z"
    # Derivation owns details; recovery's old details are not carried.
    assert after.details == {}


def test_sync_coverage_clears_retry_state_when_the_state_changes(tmp_path):
    """A pending row that becomes complete must not keep its backoff."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    pending = items_for(conn, "test_results")[0]
    upsert_item(conn, replace(
        pending,
        attempts=3,
        last_attempt_at="2027-01-01T11:30:00Z",
        next_retry_at="2027-01-01T13:00:00Z",
        details={"stale": True},
    ))
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    after = items_for(conn, "test_results")[0]
    assert after.state == "complete"
    assert after.attempts == 0
    assert after.last_attempt_at == ""
    assert after.next_retry_at == ""
    assert after.details == {}


# -- store-specific derivation ----------------------------------------------


def _span_table(conn):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS span_runs ("
        " capture_id TEXT PRIMARY KEY, run_id INTEGER, run_attempt INTEGER,"
        " suite TEXT NOT NULL DEFAULT '', day TEXT NOT NULL,"
        " created_at TEXT NOT NULL DEFAULT '', trace_id TEXT NOT NULL DEFAULT '',"
        " state TEXT NOT NULL, complete INTEGER NOT NULL DEFAULT 0,"
        " spans_total INTEGER, tests INTEGER, waits INTEGER, session_s REAL,"
        " unattributed_waits INTEGER, rolled_at TEXT NOT NULL,"
        " notes TEXT NOT NULL DEFAULT '')"
    )


def _insert_span(conn, state, complete, run_id="501", suite="vmaas", attempt=1):
    conn.execute(
        "INSERT OR REPLACE INTO span_runs (capture_id, run_id, run_attempt, suite,"
        " day, created_at, trace_id, state, complete, rolled_at)"
        " VALUES (?, ?, ?, ?, '2027-01-01', ?, 'trace', ?, ?, ?)",
        (f"cap-{run_id}-{suite}", int(run_id), attempt, suite, NOW_TEXT,
         state, complete, NOW_TEXT),
    )
    conn.commit()


def test_span_missing_inside_retention_is_pending(conn):
    _span_table(conn)
    assert derive_item(conn, source_run(), "spans").state == "pending"


def test_span_missing_after_retention_is_terminal(conn):
    _span_table(conn)
    old = source_run(finished_at=_days_ago(31))
    assert derive_item(conn, old, "spans").state == "terminal"


@pytest.mark.parametrize("state", ["no_session", "missing", "unavailable"])
def test_non_ok_span_rows_after_retention_are_terminal(conn, state):
    """A row that stopped the rollup retrying is still missing data. It
    ages out with Tempo, it does not stay pending until the 90-day prune."""
    _span_table(conn)
    old = source_run(finished_at=_days_ago(31))
    _insert_span(conn, state, 1, run_id=old.run_id)
    assert derive_item(conn, old, "spans").state == "terminal"


def test_span_complete_and_too_large(conn):
    _span_table(conn)
    _insert_span(conn, "ok", 1)
    assert derive_item(conn, source_run(), "spans").state == "complete"
    _insert_span(conn, "too_large", 1)
    assert derive_item(conn, source_run(), "spans").state == "terminal"
    _insert_span(conn, "missing", 0)
    assert derive_item(conn, source_run(), "spans").state == "pending"
    # A trace the parser gave up on has no session span: complete=1 only
    # stops the rollup retrying it. It is not a complete span record.
    _insert_span(conn, "no_session", 1)
    assert derive_item(conn, source_run(), "spans").state == "pending"


def test_integration_run_has_no_e2e_spans(conn):
    run = source_run(suite="it-fulfillment", workflow="IT fulfillment (Tests)",
                     steps_json='[{"name": "Run integration tests"}]')
    assert derive_item(conn, run, "spans").state == "not_applicable"


def test_fresh_rerun_does_not_use_an_old_attempts_spans(conn):
    _span_table(conn)
    _insert_span(conn, "ok", 1, attempt=1)
    fresh = source_run(attempt="2")
    assert derive_item(conn, fresh, "spans").state == "pending"


def _log_table(conn):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS artifact_logs ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, repo TEXT NOT NULL,"
        " state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',"
        " files INTEGER NOT NULL DEFAULT 0, lines INTEGER NOT NULL DEFAULT 0,"
        " error_lines INTEGER NOT NULL DEFAULT 0,"
        " skipped_files INTEGER NOT NULL DEFAULT 0,"
        " skipped_lines INTEGER NOT NULL DEFAULT 0,"
        " ingested_at TEXT NOT NULL, attempt TEXT NOT NULL DEFAULT '',"
        " gatherer_lines INTEGER NOT NULL DEFAULT 0,"
        " PRIMARY KEY (run_id, suite))"
    )


def _insert_log(conn, state, reason="", run_id="501", suite="vmaas", attempt="1"):
    conn.execute(
        "INSERT OR REPLACE INTO artifact_logs (run_id, suite, repo, state, reason,"
        " ingested_at, attempt) VALUES (?, ?, 'osac', ?, ?, ?, ?)",
        (run_id, suite, state, reason, NOW_TEXT, attempt),
    )
    conn.commit()


def test_log_states(conn):
    _log_table(conn)
    assert derive_item(conn, source_run(), "logs").state == "pending"
    old = source_run(finished_at=_days_ago(31))
    assert derive_item(conn, old, "logs").state == "terminal"
    _insert_log(conn, "indexed")
    assert derive_item(conn, source_run(), "logs").state == "complete"
    _insert_log(conn, "unavailable", "artifact expired")
    assert derive_item(conn, source_run(), "logs").state == "terminal"
    _insert_log(conn, "missing")
    assert derive_item(conn, source_run(), "logs").state == "pending"
    _insert_log(conn, "rejected")
    assert derive_item(conn, source_run(), "logs").state == "pending"


def test_fresh_rerun_does_not_use_an_old_attempts_log(conn):
    _log_table(conn)
    _insert_log(conn, "indexed", attempt="1")
    fresh = source_run(attempt="2")
    assert derive_item(conn, fresh, "logs").state == "pending"


def test_sync_coverage_reads_pre_migration_artifact_logs(tmp_path):
    """The logs rollup adds artifact_logs.attempt when it opens the store.
    Until then the column is absent, and derivation must read the table
    instead of aborting the pass."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    conn.execute(
        "CREATE TABLE artifact_logs ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, repo TEXT NOT NULL,"
        " state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',"
        " files INTEGER NOT NULL DEFAULT 0, lines INTEGER NOT NULL DEFAULT 0,"
        " error_lines INTEGER NOT NULL DEFAULT 0,"
        " skipped_files INTEGER NOT NULL DEFAULT 0,"
        " skipped_lines INTEGER NOT NULL DEFAULT 0,"
        " ingested_at TEXT NOT NULL, PRIMARY KEY (run_id, suite))"
    )
    conn.execute(
        "INSERT INTO artifact_logs (run_id, suite, repo, state, ingested_at)"
        " VALUES ('501', 'vmaas', 'osac', 'indexed', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    counts = sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    assert counts["logs"] == 1
    assert items_for(conn, "logs")[0].state == "complete"


def _rc_tables(conn):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS run_root_causes ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,"
        " rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,"
        " phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,"
        " computed_at TEXT NOT NULL, evidence_lines TEXT, source_url TEXT,"
        " PRIMARY KEY (run_id, suite, attempt, rc_tier))"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS rc_lane_markers ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,"
        " outcome TEXT NOT NULL, at TEXT NOT NULL,"
        " PRIMARY KEY (run_id, suite, attempt))"
    )


def test_root_causes_non_failed_run_is_not_applicable(tmp_path):
    conn, _, _ = coverage_stores(tmp_path)
    _rc_tables(conn)
    assert derive_item(conn, source_run(), "root_causes").state == "not_applicable"


def test_pull_request_state_comes_from_pr_events(conn):
    conn.execute(
        "CREATE TABLE pr_events ("
        " repo TEXT NOT NULL, number INTEGER NOT NULL, state TEXT,"
        " fetched_at TEXT NOT NULL, PRIMARY KEY (repo, number))"
    )
    pull = source_run(run_id="7", suite="")
    assert derive_item(conn, pull, "pull_requests").state == "pending"
    conn.execute(
        "INSERT INTO pr_events (repo, number, state, fetched_at)"
        " VALUES ('osac', 7, 'closed', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    item = derive_item(conn, pull, "pull_requests")
    assert item.state == "complete"
    assert item.item_key == "pr:osac:7"
    assert item.kind == "pull_request"
    conn.execute("UPDATE pr_events SET state = 'open'")
    conn.commit()
    assert derive_item(conn, pull, "pull_requests").state == "not_applicable"


def test_root_causes_failed_run_uses_current_attempt(tmp_path):
    conn, _, _ = coverage_stores(tmp_path)
    _rc_tables(conn)
    conn.execute("UPDATE suite_runs SET conclusion = 'failure' WHERE run_id = '501'")
    conn.commit()
    assert derive_item(conn, source_run(), "root_causes").state == "pending"
    conn.execute(
        "INSERT INTO run_root_causes (run_id, suite, attempt, rc_tier, rc_scheme,"
        " rc_id, computed_at) VALUES ('501', 'vmaas', '1', 2, 2, 'rc-2.2-abc', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    assert derive_item(conn, source_run(), "root_causes").state == "complete"
    conn.execute("DELETE FROM run_root_causes")
    conn.execute(
        "INSERT INTO rc_lane_markers (run_id, suite, attempt, outcome, at)"
        " VALUES ('501', 'vmaas', '1', 'log_unavailable', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    assert derive_item(conn, source_run(), "root_causes").state == "terminal"
    conn.execute("UPDATE rc_lane_markers SET outcome = 'no_failed_job'")
    conn.commit()
    assert derive_item(conn, source_run(), "root_causes").state == "pending"
    conn.execute("UPDATE rc_lane_markers SET attempt = '2'")
    conn.commit()
    assert derive_item(conn, source_run(), "root_causes").state == "pending"


def test_fresh_rerun_does_not_use_an_old_attempts_root_cause(tmp_path):
    """A rerun's attempt comes from the fresh registry row, so an archived
    root cause for attempt 1 cannot make attempt 2 look complete."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    _rc_tables(conn)
    conn.execute(
        "UPDATE suite_runs SET conclusion = 'failure', run_attempt = 1"
        " WHERE run_id = '501'"
    )
    conn.execute(
        "INSERT INTO run_root_causes (run_id, suite, attempt, rc_tier, rc_scheme,"
        " rc_id, computed_at) VALUES ('501', 'vmaas', '1', 2, 2, 'rc-2.2-old', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    exporter = sqlite3.connect(exporter_db)
    exporter.execute(
        "INSERT INTO jobs (id, repo, workflow, category, run_id, run_attempt,"
        " updated_at, created_at, event, steps_json, status)"
        " VALUES (9001, 'osac', 'E2E VMaaS Full Install', 'e2e', '501', 2,"
        " ?, ?, 'schedule', '[{\"name\": \"Run E2E tests\"}]', 'completed')",
        (NOW_TEXT, NOW_TEXT),
    )
    exporter.commit()
    exporter.close()

    runs = source_runs(str(exporter_db), str(trends_db), NOW)
    assert [(r.run_id, r.suite, r.attempt) for r in runs] == [("501", "vmaas", "2")]
    assert derive_item(conn, runs[0], "root_causes").state == "pending"


# -- reconciliation and the two CLIs ------------------------------------------


@pytest.fixture
def stores(tmp_path):
    """The three stores' paths; the archive and exporter are read-only inputs."""
    connection, exporter_db, trends_db = coverage_stores(tmp_path)
    connection.close()
    prs_db = tmp_path / "prs.db"
    prs = sqlite3.connect(prs_db)
    prs.execute(
        "CREATE TABLE pr_events ("
        " repo TEXT NOT NULL, number INTEGER NOT NULL, state TEXT,"
        " merged_at TEXT, closed_at TEXT, fetched_at TEXT NOT NULL,"
        " PRIMARY KEY (repo, number))"
    )
    prs.commit()
    prs.close()
    return SimpleNamespace(
        exporter_db=str(exporter_db),
        trends_db=str(trends_db),
        prs_db=str(prs_db),
    )


class FakeArtifacts:
    def run_artifacts(self, repo, run_id):
        return []

    def private_artifacts(self):
        return []

    def download(self, ref):
        raise AssertionError("the dry run must not download")


class FakeTempo:
    def read_trace(self, trace_id):
        raise AssertionError("the dry run must not read Tempo")


class FakeJobs:
    def list_suite_jobs(self, run):
        return [], True

    def fetch_job_log(self, job, run):
        raise AssertionError("the dry run must not read a job log")


class FakePRs:
    def __init__(self):
        self.calls = []

    def backfill(self, days=90, mode="auto", **kwargs):
        self.calls.append((days, mode))
        return {
            "prs_stored": 0,
            "prs_failed": 0,
            "listing_complete": True,
        }


class FakeGitHub:
    def __init__(self):
        self.etags = []
        self.closed_calls = []

    def list_runs(self, repo, since, until, etag=None):
        self.etags.append(etag)
        return response(200, {"workflow_runs": []}, headers={"ETag": '"registry"'})

    def list_closed_pulls(self, repo, since=None):
        self.closed_calls.append((repo, since))
        return []

    def direct_pull(self, repo, number):
        return None


@pytest.fixture
def context(conn, stores):
    return recover.RecoveryContext(
        conn=conn,
        exporter_db=stores.exporter_db,
        trends_db=stores.trends_db,
        prs_db=stores.prs_db,
        artifact_client=FakeArtifacts(),
        tempo=FakeTempo(),
        jobs=FakeJobs(),
        prs=FakePRs(),
        github=FakeGitHub(),
        budget=recover.GitHubBudget(reserve=100),
    )


def report(**overrides):
    values = {"store": "test_results", "attempted": 1}
    values.update(overrides)
    return recover.RecoveryReport(**values)


def dump(conn):
    """The coverage tables as SQL, so a dry run can be compared byte for byte."""
    tables = [
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
            " AND name LIKE 'coverage_%' ORDER BY name"
        )
    ]
    return {
        table: conn.execute(f"SELECT * FROM {table}").fetchall()
        for table in tables
    }


def test_test_results_adapter_uses_the_context_budget_for_its_fetcher(
    conn, stores, context, monkeypatch
):
    created = []

    class FakeFetcher:
        def __init__(self, reserve=None):
            self.reserve = reserve
            self.budget = None
            created.append(self)

    seen = {}

    def fake_recover(conn, items, client, now, dry_run=False, fetcher=None,
                    exporter_db=None):
        seen["fetcher"] = fetcher
        return recover.RecoveryReport(store="test_results")

    monkeypatch.setattr(recover.trends, "ArtifactFetcher", FakeFetcher)
    monkeypatch.setattr(recover, "recover_test_results", fake_recover)
    budget = recover.GitHubBudget(reserve=37)

    recover.RECOVERERS["test_results"](
        replace(context, budget=budget), [], NOW, False
    )

    assert len(created) == 1
    assert created[0].reserve == 37
    assert seen["fetcher"] is created[0]
    assert seen["fetcher"].budget is budget


def test_reconcile_retries_pending_work_and_verifies(conn, stores, context, monkeypatch):
    calls = []
    monkeypatch.setitem(
        recover.RECOVERERS,
        "test_results",
        lambda *a, **k: calls.append("test_results") or report(),
    )
    result = recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        stores=("test_results",),
        dry_run=False,
    )
    assert calls == ["test_results"]
    assert result["verified"] is True


def test_rate_limit_leaves_pending_with_backoff(conn, stores, context, monkeypatch):
    def limited(*a, **k):
        raise recover.GitHubRateLimited("spent")

    monkeypatch.setitem(recover.RECOVERERS, "test_results", limited)
    result = recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        stores=("test_results",),
        dry_run=False,
    )
    item = items_for(conn, "test_results", "pending")[0]
    assert item.attempts == 1
    assert item.next_retry_at > iso(NOW)
    assert result["pending"] == 1


def test_pr_items_reach_status_and_recovery(conn, stores, context):
    pull = merged(1)
    context.github.list_closed_pulls = (
        lambda repo, since=None: [pull] if repo == "osac" else []
    )
    context.github.direct_pull = lambda repo, number: None
    prs_conn = sqlite3.connect(stores.prs_db)
    try:
        proof = recover._audit_module().verify_pull_requests(
            prs_conn, context.github, NOW, trends_conn=conn
        )
    finally:
        prs_conn.close()

    assert proof.pending_count == 1
    document = status_document(conn, NOW)
    assert document["stores"]["pull_requests"]["pending_count"] == 1
    assert [row["item_key"] for row in document["pending"]] == ["pr:osac:1"]

    recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        stores=("pull_requests",),
        dry_run=False,
        verify=False,
    )

    # The 15-minute pass verifies PRs but leaves the full backfill to the
    # daily recovery, so it cannot hold the coverage lock for an hour.
    assert context.prs.calls == []

    recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        stores=("pull_requests",),
        dry_run=False,
        verify=False,
        recover_empty=True,
    )
    assert context.prs.calls == [(90, "full")]


def test_dry_run_writes_nothing(conn, stores, context):
    sync_coverage(conn, stores.exporter_db, stores.trends_db, NOW)
    before = dump(conn)
    recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        dry_run=True,
    )
    assert dump(conn) == before


def test_pending_backoff_survives_reconciliation(conn, stores, context, monkeypatch):
    sync_coverage(conn, stores.exporter_db, stores.trends_db, NOW)
    pending = items_for(conn, "test_results", "pending")[0]
    upsert_item(conn, replace(
        pending,
        attempts=3,
        last_attempt_at=NOW_TEXT,
        next_retry_at="2027-01-01T13:00:00Z",
    ))
    monkeypatch.setitem(
        recover.RECOVERERS,
        "test_results",
        lambda *a, **k: pytest.fail("an item inside its backoff must not be retried"),
    )

    recover.reconcile(
        conn,
        stores.exporter_db,
        stores.trends_db,
        stores.prs_db,
        NOW,
        context=context,
        stores=("test_results",),
        dry_run=False,
    )

    after = items_for(conn, "test_results", "pending")[0]
    assert after.attempts == 3
    assert after.next_retry_at == "2027-01-01T13:00:00Z"


def test_production_github_adapter_uses_etags_and_stops_at_the_reserve():
    calls = []
    github = recover.CoverageGitHub(
        budget=recover.GitHubBudget(reserve=2),
        fetch=lambda url, headers, timeout: calls.append((url, headers)) or response(
            200,
            {"workflow_runs": [{"id": 501, "name": "E2E VMaaS Full Install"}]},
            headers={
                "ETag": '"new"',
                "X-RateLimit-Remaining": "3",
                "X-RateLimit-Reset": "1893456000",
            },
        ),
    )

    answer = github.list_runs("osac", "2027-01-01T00:00:00Z",
                              "2027-01-01T23:59:59Z", etag='"old"')

    assert answer.status_code == 200
    assert answer.headers["ETag"] == '"new"'
    assert answer.json()["workflow_runs"][0]["id"] == 501
    assert calls[0][1]["If-None-Match"] == '"old"'
    assert github.budget.remaining == 3

    github.budget.remaining = 2
    with pytest.raises(recover.GitHubRateLimited):
        github.list_runs("osac", "2027-01-01T00:00:00Z", "2027-01-01T23:59:59Z")
    assert len(calls) == 1


def test_coverage_cli_dry_run_writes_nothing(stores, capsys):
    before = {
        name: Path(path).read_bytes()
        for name, path in (
            ("exporter", stores.exporter_db),
            ("trends", stores.trends_db),
            ("prs", stores.prs_db),
        )
    }

    result = coverage.main([
        "--dry-run",
        "--exporter-db", stores.exporter_db,
        "--trends-db", stores.trends_db,
        "--prs-db", stores.prs_db,
    ])

    assert result == 0
    assert capsys.readouterr().out
    for name, path in (
        ("exporter", stores.exporter_db),
        ("trends", stores.trends_db),
        ("prs", stores.prs_db),
    ):
        assert Path(path).read_bytes() == before[name], name


def test_recovery_cli_runs_every_store(stores, monkeypatch, capsys):
    calls = []

    def fake_context(conn, exporter_db, trends_db, prs_db):
        return recover.RecoveryContext(
            conn=conn,
            exporter_db=exporter_db,
            trends_db=trends_db,
            prs_db=prs_db,
            artifact_client=FakeArtifacts(),
            tempo=FakeTempo(),
            jobs=FakeJobs(),
            prs=FakePRs(),
            github=FakeGitHub(),
            budget=recover.GitHubBudget(reserve=100),
        )

    monkeypatch.setattr(recover, "build_context", fake_context)
    for store in recover.STORES:
        monkeypatch.setitem(
            recover.RECOVERERS,
            store,
            lambda ctx, items, now, dry_run, store=store: (
                calls.append(store)
                or recover.RecoveryReport(store=store)
            ),
        )

    result = recover.main([
        "--store", "all",
        "--days", "90",
        "--apply",
        "--exporter-db", stores.exporter_db,
        "--trends-db", stores.trends_db,
        "--prs-db", stores.prs_db,
    ])

    assert result == 0
    assert calls == list(recover.STORES)
    assert capsys.readouterr().out


# -- the status document ------------------------------------------------------


def write_watermark(conn, store, data_through, resolved_through, verified_at,
                    proof_ok=1):
    conn.execute(
        "INSERT OR REPLACE INTO coverage_watermarks (store,"
        " data_complete_through, resolved_complete_through, verified_at,"
        " proof_ok, proof, updated_at) VALUES (?, ?, ?, ?, ?, 'hash', ?)",
        (store, data_through, resolved_through, verified_at, proof_ok,
         verified_at or NOW_TEXT),
    )
    conn.commit()


def test_status_document_has_both_watermarks(conn):
    write_watermark(
        conn, "test_results",
        "2027-01-01T11:00:00Z", "2027-01-01T11:30:00Z", NOW_TEXT,
    )

    doc = status_document(conn, NOW)

    row = doc["stores"]["test_results"]
    assert row["data_complete_through"] == "2027-01-01T11:00:00Z"
    assert row["resolved_complete_through"] == "2027-01-01T11:30:00Z"
    assert row["verified_at"] == NOW_TEXT
    assert row["proof_ok"] == 1
    assert row["status"] == "verified"
    assert doc["overall"]["proof_ok"] in (0, 1)
    assert doc["generated_at"] == NOW_TEXT


def test_status_document_for_path_reads_a_store(tmp_path):
    path = tmp_path / "trends.db"
    connection = sqlite3.connect(path)
    ensure_schema(connection)
    write_watermark(connection, "logs", NOW_TEXT, NOW_TEXT, NOW_TEXT)
    connection.close()

    document = status_document_for_path(str(path), NOW)

    assert document["stores"]["logs"]["proof_ok"] == 1
    assert document["stores"]["logs"]["data_complete_through"] == NOW_TEXT


def test_status_document_for_path_unreadable_store_raises(tmp_path):
    path = tmp_path / "trends.db"
    path.write_bytes(b"this is not a sqlite database")

    with pytest.raises(sqlite3.DatabaseError):
        status_document_for_path(str(path), NOW)


def test_status_document_for_path_missing_store_is_unverified(tmp_path):
    document = status_document_for_path(str(tmp_path / "missing.db"), NOW)

    assert document["overall"]["proof_ok"] == 0
    assert document["overall"]["status"] == "unverified"
    assert all(
        row["data_complete_through"] is None
        for row in document["stores"].values()
    )


def test_a_stale_proof_is_unverified_but_keeps_its_last_watermark(conn):
    write_watermark(
        conn, "test_results",
        "2027-01-01T11:00:00Z", "2027-01-01T11:30:00Z",
        "2027-01-01T11:29:59Z",
    )

    row = status_document(conn, NOW)["stores"]["test_results"]

    assert row["proof_ok"] == 0
    assert row["status"] == "unverified"
    assert row["data_complete_through"] == "2027-01-01T11:00:00Z"
    assert row["resolved_complete_through"] == "2027-01-01T11:30:00Z"
    assert row["verified_at"] == "2027-01-01T11:29:59Z"
    assert row["proof_age_s"] == 30 * 60 + 1
    assert "30 minutes" in row["unverified_reason"]


def test_a_failed_proof_is_unverified(conn):
    write_watermark(
        conn, "logs", "2027-01-01T10:00:00Z", "2027-01-01T11:00:00Z",
        NOW_TEXT, proof_ok=0,
    )

    row = status_document(conn, NOW)["stores"]["logs"]

    assert row["proof_ok"] == 0
    assert row["status"] == "unverified"
    assert row["data_complete_through"] == "2027-01-01T10:00:00Z"
    assert "failed" in row["unverified_reason"]


def test_overall_is_the_minimum_of_the_four_run_stores(conn):
    for store, moment in (
        ("test_results", "2027-01-01T11:00:00Z"),
        ("spans", "2027-01-01T10:00:00Z"),
        ("logs", "2027-01-01T11:30:00Z"),
        ("root_causes", "2027-01-01T11:45:00Z"),
        ("pull_requests", "2027-01-01T09:00:00Z"),
    ):
        write_watermark(conn, store, moment, moment, NOW_TEXT)

    doc = status_document(conn, NOW)

    assert doc["overall"]["data_complete_through"] == "2027-01-01T10:00:00Z"
    assert doc["overall"]["resolved_complete_through"] == "2027-01-01T10:00:00Z"
    assert doc["overall"]["proof_ok"] == 1
    assert doc["overall"]["status"] == "verified"
    assert doc["stores"]["pull_requests"]["data_complete_through"] == "2027-01-01T09:00:00Z"


def test_overall_is_unverified_when_a_run_store_has_no_proof(conn):
    for store in ("test_results", "spans", "logs"):
        write_watermark(conn, store, NOW_TEXT, NOW_TEXT, NOW_TEXT)

    doc = status_document(conn, NOW)

    assert doc["overall"]["proof_ok"] == 0
    assert doc["overall"]["status"] == "unverified"
    assert doc["overall"]["data_complete_through"] is None
    assert "root_causes" in doc["overall"]["unverified_reason"]


def test_status_lists_pending_and_terminal_items_with_their_reasons(conn):
    upsert_item(conn, CoverageItem(
        item_key="run:osac:1:vmaas", store="logs", kind="run", repo="osac",
        run_id="1", suite="vmaas", finished_at="2027-01-01T10:00:00Z",
        state="pending", reason="the artifact is not written yet",
        attempts=2, next_retry_at="2027-01-01T12:10:00Z",
        updated_at=NOW_TEXT,
    ))
    upsert_item(conn, CoverageItem(
        item_key="run:osac:2:vmaas", store="test_results", kind="run",
        repo="osac", run_id="2", suite="vmaas",
        finished_at="2027-01-01T09:00:00Z", state="terminal",
        reason="the artifact expired",
        updated_at=NOW_TEXT,
    ))

    doc = status_document(conn, NOW)

    assert [(row["store"], row["reason"]) for row in doc["pending"]] == [
        ("logs", "the artifact is not written yet"),
    ]
    assert doc["pending"][0]["next_retry_at"] == "2027-01-01T12:10:00Z"
    assert doc["pending"][0]["run_url"].endswith("/actions/runs/1")
    assert [(row["store"], row["reason"]) for row in doc["terminal"]] == [
        ("test_results", "the artifact expired"),
    ]
    assert doc["terminal"][0]["run_url"].endswith("/actions/runs/2")
    assert doc["stores"]["logs"]["pending_count"] == 1
    assert doc["stores"]["test_results"]["terminal_count"] == 1
    assert doc["stores"]["logs"]["oldest_pending"] == "2027-01-01T10:00:00Z"
