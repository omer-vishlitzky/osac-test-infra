"""The coverage ledger and its watermark math (trends.db).

CI Observe must not show a fresh timestamp while data is missing, so one
row per in-scope run or pull request and store records whether that
store holds the record (`coverage_items`). The reconciler derives those
states from the real stores (`source_runs`, `derive_item`,
`sync_coverage`); this module is the registry, the ledger they write and
the arithmetic everyone reads.

States:

- pending: the source may still exist. Retry it.
- complete: the expected data is present.
- terminal: the source is gone, unreadable or outside retention. The
  reason stays in the row.
- not_applicable: the run did not produce this kind of data.

Each store gets two watermarks. Both are the greatest instant where the
condition below holds, and neither is published before the independent
verifier proves it (`coverage_watermarks`, a later plan task):

- data_complete_through: every item before it is complete or
  not_applicable. A pending or terminal item blocks it one second
  before that item's finished_at.
- resolved_complete_through: terminal also counts as resolved, so only
  a pending item blocks it, and the terminal count is shown beside it.

A late item behind a watermark retracts it: the watermark moves back
until that item resolves. A store with no rows has no watermark at all;
an empty store is proved by its verifier, never assumed here. An item
whose finished_at is unknown cannot be placed on the time line, so it
leaves the store's watermarks unset (None) instead of a fresh timestamp,
and prune keeps it: the gap it records stays visible.

Rows age out at CI_OBSERVE_KEEP_DAYS (90 by default), the same boundary
as the stores they describe: a terminal item holds strict coverage only
while it is inside retention.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_phases as phases
import ci_observe_recover as recover
import rc_fingerprint

# The recovery context and reconciler live with the recovery functions; the
# coverage CLI exposes the same objects as its production entry point.
RecoveryContext = recover.RecoveryContext
RECOVERERS = recover.RECOVERERS
reconcile = recover.reconcile
build_context = recover.build_context
CoverageGitHub = recover.CoverageGitHub
GitHubClient = recover.GitHubClient
GitHubBudget = recover.GitHubBudget
GitHubRateLimited = recover.GitHubRateLimited
GitHubRefused = recover.GitHubRefused

# The stores the ledger covers. The four run stores share the overall
# watermark; pull requests are their own population.
STORES = ("test_results", "spans", "logs", "root_causes", "pull_requests")

# The stores that describe a run. sync_coverage derives one row per run and
# run store; pull requests are a separate population, recovered by their own
# backfill.
RUN_STORES = ("test_results", "spans", "logs", "root_causes")

# Artifact, Tempo and Loki retention. A missing source is retried while it
# may still exist, then recorded as terminal: gone, not zero.
SOURCE_RETENTION_DAYS = 30

# Same environment variable and default as every other ci-observe rollup,
# so the ledger prunes at the same boundary as the stores it describes.
KEEP_DAYS = int(os.getenv("CI_OBSERVE_KEEP_DAYS", "90"))

# Every timestamp in the ledger is UTC, second resolution, trailing Z:
# lexicographic order is chronological order, so SQL can compare windows.
TIMESTAMP_FORMAT = "%Y-%m-%dT%H:%M:%SZ"

SCHEMA = """
-- One row per in-scope run or pull request and store: whether the store
-- holds that record, and what the reconciler last did about it.
CREATE TABLE IF NOT EXISTS coverage_items (
    item_key TEXT NOT NULL,
    store TEXT NOT NULL,
    kind TEXT NOT NULL,          -- run or pull_request
    repo TEXT NOT NULL,
    run_id TEXT,
    suite TEXT,
    number INTEGER,
    finished_at TEXT,
    state TEXT NOT NULL,         -- pending, complete, terminal, not_applicable
    reason TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_attempt_at TEXT,
    next_retry_at TEXT,
    updated_at TEXT NOT NULL,
    details TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (item_key, store)
);
-- The verified watermark of each store, written only by the verifier.
CREATE TABLE IF NOT EXISTS coverage_watermarks (
    store TEXT PRIMARY KEY,
    data_complete_through TEXT,
    resolved_complete_through TEXT,
    verified_at TEXT,
    proof_ok INTEGER NOT NULL,
    proof TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
-- One row per verifier pass: what it checked, and with what result.
CREATE TABLE IF NOT EXISTS coverage_proofs (
    id INTEGER PRIMARY KEY,
    store TEXT NOT NULL,
    complete_through TEXT,
    checked_at TEXT NOT NULL,
    ok INTEGER NOT NULL,
    run_count INTEGER NOT NULL,
    pending_count INTEGER NOT NULL,
    terminal_count INTEGER NOT NULL,
    source_hash TEXT NOT NULL,
    details TEXT NOT NULL
);
-- The verifier's per-day cache of the GitHub run listing it checked the
-- source registry against: one row per day, replaced on every recheck.
-- Every pass sends a conditional request per day (If-None-Match); a 304
-- reuses the cached run ids, so a late run is still seen without spending
-- the hourly API budget.
CREATE TABLE IF NOT EXISTS coverage_registry_days (
    day TEXT PRIMARY KEY,
    etag TEXT,
    run_ids TEXT NOT NULL,
    checked_at TEXT NOT NULL
);
"""

# The ledger columns in the order they are selected and inserted.
ITEM_COLUMNS = (
    "item_key", "store", "kind", "repo", "run_id", "suite", "number",
    "finished_at", "state", "reason", "attempts", "last_attempt_at",
    "next_retry_at", "updated_at", "details",
)


@dataclass(frozen=True)
class CoverageItem:
    """One ledger row: the state of one run or pull request in one store."""

    item_key: str
    store: str
    kind: str
    repo: str
    run_id: str = ""
    suite: str = ""
    number: int = 0
    finished_at: str = ""
    state: str = "pending"
    reason: str = ""
    attempts: int = 0
    last_attempt_at: str = ""
    next_retry_at: str = ""
    updated_at: str = ""
    details: dict = field(default_factory=dict)


@dataclass(frozen=True)
class SourceRun:
    """One in-scope suite run from the source registry.

    A GitHub run that holds several suites (a merge-queue run, an
    integration CI run) becomes one SourceRun per suite, so the ledger can
    hold one state per run and store for each suite's data.
    """

    repo: str
    run_id: str
    suite: str
    finished_at: str
    trigger: str
    workflow: str
    steps_json: str
    attempt: str = "1"


def parse_utc(text: str) -> datetime:
    """Parse a stored timestamp into an aware UTC datetime. A value in
    another format is a writer bug, so it raises instead of guessing."""
    return datetime.strptime(text, TIMESTAMP_FORMAT).replace(tzinfo=timezone.utc)


def format_utc(moment: datetime) -> str:
    """Format an aware datetime in the stored UTC format. A naive datetime
    is refused: assuming its local offset would silently move a
    watermark."""
    if moment.tzinfo is None:
        raise ValueError(f"refusing a naive datetime: {moment!r}")
    return moment.astimezone(timezone.utc).strftime(TIMESTAMP_FORMAT)


def ensure_schema(conn: sqlite3.Connection) -> None:
    """Create the coverage tables if they are missing. The ledger lives in
    trends.db beside the rollups it describes; every writer and reader
    calls this first, so a fresh file needs no separate step."""
    conn.executescript(SCHEMA)


def upsert_item(conn: sqlite3.Connection, item: CoverageItem) -> None:
    """Write one item, replacing the row for its (item_key, store). The
    caller passes the whole row, so a reopen (a terminal item whose source
    came back, a complete item the verifier disputed) is just another
    write. Commits, so a ledger write survives the process."""
    conn.execute(
        f"INSERT OR REPLACE INTO coverage_items ({', '.join(ITEM_COLUMNS)}) "
        f"VALUES ({', '.join('?' * len(ITEM_COLUMNS))})",
        (item.item_key, item.store, item.kind, item.repo, item.run_id, item.suite,
         item.number, item.finished_at, item.state, item.reason, item.attempts,
         item.last_attempt_at, item.next_retry_at, item.updated_at,
         json.dumps(item.details)),
    )
    conn.commit()


def items_for(conn: sqlite3.Connection, store: str, state: str | None = None) -> list[CoverageItem]:
    """The items of one store, oldest finished first, optionally only one
    state, so a caller processing pending work takes the oldest first."""
    query = f"SELECT {', '.join(ITEM_COLUMNS)} FROM coverage_items WHERE store = ?"
    params: list = [store]
    if state is not None:
        query += " AND state = ?"
        params.append(state)
    query += " ORDER BY finished_at, item_key"
    return _items(conn.execute(query, params).fetchall())


def watermarks_for(items: list[CoverageItem], now: datetime) -> dict[str, dict]:
    """The watermark document of the given items, grouped by store.

    Pure: the verifier proves a watermark from the items it observed
    itself, not from the ledger, so it calls this with its own list. A
    store absent from the items is absent from the document.
    """
    by_store: dict[str, list[CoverageItem]] = {}
    for entry in items:
        by_store.setdefault(entry.store, []).append(entry)
    return {store: _store_marks(store_items, now) for store, store_items in by_store.items()}


def compute_watermarks(conn: sqlite3.Connection, now: datetime) -> dict[str, dict]:
    """The candidate watermarks of every store with ledger rows. A store
    with no rows has no entry: an empty store has no watermark until its
    verifier proves one."""
    rows = conn.execute(f"SELECT {', '.join(ITEM_COLUMNS)} FROM coverage_items").fetchall()
    return watermarks_for(_items(rows), now)


def prune_coverage(conn: sqlite3.Connection, now: datetime) -> int:
    """Delete the rows older than KEEP_DAYS and return how many. A row
    without finished_at cannot be placed on the time line; it is kept, so
    the gap it records stays visible instead of quietly disappearing."""
    cutoff = format_utc(now - timedelta(days=KEEP_DAYS))
    deleted = conn.execute(
        "DELETE FROM coverage_items WHERE finished_at != '' AND finished_at < ?",
        (cutoff,),
    ).rowcount
    conn.commit()
    return deleted


def _items(rows: list) -> list[CoverageItem]:
    """Ledger rows to CoverageItems; details is stored as JSON text."""
    items = []
    for row in rows:
        values = dict(zip(ITEM_COLUMNS, row))
        values["details"] = json.loads(values["details"])
        items.append(CoverageItem(**values))
    return items


def _store_marks(items: list[CoverageItem], now: datetime) -> dict:
    """One store's watermark document from its items."""
    pending = [entry for entry in items if entry.state == "pending"]
    # An item whose finish time is unknown cannot be placed on the time
    # line, so no instant can be claimed for the store: None, never a
    # fresh timestamp. Whatever is known is still counted below.
    unknown_finish = any(not entry.finished_at for entry in items)
    # A pending row without finished_at could be older than every known
    # one, so the oldest pending age is unknown too: None, never the
    # youngest known time presented as the oldest.
    unknown_pending = any(not entry.finished_at for entry in pending)
    oldest_pending = None if unknown_pending else min(
        (entry.finished_at for entry in pending), default=None)
    strict_blockers = [entry for entry in items if entry.state in ("pending", "terminal")]
    return {
        "data_complete_through": None if unknown_finish else _boundary(strict_blockers, now),
        "resolved_complete_through": None if unknown_finish else _boundary(pending, now),
        "pending_count": len(pending),
        "terminal_count": sum(1 for entry in items if entry.state == "terminal"),
        "oldest_pending": oldest_pending,
    }


def _boundary(blockers: list[CoverageItem], now: datetime) -> str:
    """The greatest instant the store is clear through: one second before
    the earliest blocker's finished_at, or `now` when nothing blocks."""
    if not blockers:
        return format_utc(now)
    earliest = min(parse_utc(entry.finished_at) for entry in blockers)
    return format_utc(earliest - timedelta(seconds=1))


# -- the source registry and state derivation --------------------------------


def source_runs(exporter_db: str, trends_db: str, now: datetime,
                days: int = 90) -> list[SourceRun]:
    """The in-scope runs of the last `days`, one per run and suite.

    `suite_runs` is the 90-day archive and the authority for the whole
    window, in particular for days 31-90, which the exporter's 30-day job
    history no longer holds. The exporter's recent E2E job rows fill the
    archive's lag: a run that finished since the last hourly archive pass is
    already in the registry, and the ledger must see it. The two sources
    are one registry: a run present in both appears once, and the fresher
    row wins.
    """
    cutoff = format_utc(now - timedelta(days=days))
    recent = format_utc(now - timedelta(days=SOURCE_RETENTION_DAYS))
    found: dict[tuple[str, str, str], tuple[tuple, SourceRun]] = {}
    archive = _read_rows(
        trends_db,
        "SELECT repo, run_id, workflow, event, updated_at, created_at,"
        " run_attempt, steps_json FROM suite_runs"
        " WHERE (updated_at != '' AND updated_at >= ?)"
        " OR (updated_at = '' AND created_at >= ?)",
        (cutoff, cutoff),
    )
    for row in archive:
        _offer_run(found, row)
    # The jobs table is the fresh half of the registry. It must be there:
    # an exporter DB without it is unreadable, not a registry with no runs.
    jobs = _read_rows(
        exporter_db,
        "SELECT repo, run_id, workflow, event, updated_at, created_at,"
        " run_attempt, steps_json FROM jobs"
        " WHERE category = 'e2e' AND updated_at >= ?",
        (recent,),
    )
    for row in jobs:
        # The exporter is the fresh registry: its row wins a tie with the
        # archive copy (a rerun attempt the hourly archive has not copied
        # yet). An older job row cannot displace a newer archive row.
        _offer_run(found, row, prefer=True)
    return sorted(
        (entry[1] for entry in found.values()),
        key=lambda run: (run.finished_at, run.run_id, run.suite),
    )


def ran_tests(run: SourceRun) -> bool:
    """Whether the run reached the step that executes its tests.

    A run whose steps cannot be read is treated as possibly having tested:
    marking it not_applicable would hide its missing data instead of
    retrying it.
    """
    try:
        steps = json.loads(run.steps_json or "[]")
    except (TypeError, ValueError):
        return True
    if not isinstance(steps, list):
        return True
    for step in steps:
        if not isinstance(step, dict):
            continue
        name = str(step.get("name") or "").lower()
        if "e2e tests" in name or "integration tests" in name:
            return True
    return False


def derive_item(conn: sqlite3.Connection, run: SourceRun, store: str) -> CoverageItem:
    """The ledger row for one run and store, derived from the real tables.

    The public entry point uses the current clock for the 30-day retention
    boundary. `sync_coverage` passes its own `now`, so a whole pass makes
    the same age decision for every row.
    """
    return _derive_item(conn, run, store, datetime.now(timezone.utc))


def sync_coverage(conn: sqlite3.Connection, exporter_db: str, trends_db: str,
                  now: datetime, days: int = 90) -> dict[str, int]:
    """Derive every run and run store into the ledger, then prune old rows.

    Returns the number of rows written per store. Pull requests are not
    part of this pass: their population comes from the pull request
    backfill, not from the run registry.
    """
    ensure_schema(conn)
    counts = {store: 0 for store in RUN_STORES}
    existing = {
        (entry.item_key, entry.store): entry
        for entry in _items(conn.execute(
            f"SELECT {', '.join(ITEM_COLUMNS)} FROM coverage_items"
        ).fetchall())
    }
    for run in source_runs(exporter_db, trends_db, now, days):
        for store in RUN_STORES:
            item = _derive_item(conn, run, store, now)
            prior = existing.get((item.item_key, item.store))
            if (prior is not None and prior.state == "pending"
                    and item.state == "pending"):
                # Only an unchanged pending item keeps its backoff. A state
                # change clears the old retry schedule, and details always
                # come from the writer that just derived the row.
                item = replace(
                    item,
                    attempts=prior.attempts,
                    last_attempt_at=prior.last_attempt_at,
                    next_retry_at=prior.next_retry_at,
                )
            upsert_item(conn, item)
            counts[store] += 1
    prune_coverage(conn, now)
    return counts


def _derive_item(conn: sqlite3.Connection, run: SourceRun, store: str,
                 now: datetime) -> CoverageItem:
    if store == "test_results":
        return _test_results_item(conn, run, now)
    if store == "spans":
        return _spans_item(conn, run, now)
    if store == "logs":
        return _logs_item(conn, run, now)
    if store == "root_causes":
        return _root_causes_item(conn, run, now)
    if store == "pull_requests":
        return _pull_requests_item(conn, run, now)
    raise ValueError(f"unknown coverage store: {store!r}")


def _test_results_item(conn: sqlite3.Connection, run: SourceRun,
                       now: datetime) -> CoverageItem:
    """run_fetches plus stored test rows: parsed and rows means complete."""
    if not ran_tests(run):
        return _run_item(run, "test_results", "not_applicable",
                         "the run never reached its test step", now)
    run_id = _int(run.run_id)
    if run_id is None:
        return _run_item(run, "test_results", "pending",
                         "the run id is not numeric", now)
    if not _table_exists(conn, "run_fetches"):
        return _run_item(run, "test_results", "pending",
                         "no run_fetches table", now)
    fetch = _one(
        conn,
        "SELECT state, reason FROM run_fetches WHERE run_id = ?",
        (run_id,),
    )
    if fetch is None:
        return _run_item(run, "test_results", "pending",
                         "no run_fetches row", now)
    state = fetch["state"]
    if state == "no_data":
        return _run_item(run, "test_results", "terminal",
                         fetch["reason"] or "no test data", now)
    if state != "parsed":
        return _run_item(run, "test_results", "pending",
                         f"run_fetches state {state}", now)
    if not _table_exists(conn, "test_runs"):
        return _run_item(run, "test_results", "pending",
                         "parsed, but no test_runs table", now)
    stored = _one(
        conn,
        "SELECT COUNT(*) AS count FROM test_runs WHERE run_id = ?",
        (run_id,),
    )
    if stored and stored["count"]:
        return _run_item(run, "test_results", "complete", "", now)
    # A parsed row with no stored rows is not complete: the write that
    # should have followed the parse is missing.
    return _run_item(run, "test_results", "pending",
                     "parsed, but no stored test rows", now)


def _spans_item(conn: sqlite3.Connection, run: SourceRun,
                now: datetime) -> CoverageItem:
    """span_runs, or the missing E2E capture's retention state."""
    if run.suite.startswith("it-"):
        return _run_item(run, "spans", "not_applicable",
                         "an integration run has no E2E capture", now)
    rows = []
    if _table_exists(conn, "span_runs"):
        attempt = _int(run.attempt) or 1
        rows = [
            row for row in _rows(
                conn,
                "SELECT state, complete, run_attempt FROM span_runs"
                " WHERE run_id = ? AND suite = ?",
                (_int(run.run_id), run.suite),
            )
            if (_int(row.get("run_attempt")) or 1) == attempt
        ]
    if not rows:
        if _inside_retention(run.finished_at, now):
            return _run_item(run, "spans", "pending",
                             "no E2E capture read yet", now)
        return _run_item(run, "spans", "terminal",
                         "the E2E capture is past Tempo retention", now)
    latest = _latest_attempt(rows)
    if any(row["complete"] and row["state"] == "ok" for row in latest):
        return _run_item(run, "spans", "complete", "", now)
    if any(row["state"] == "too_large" for row in latest):
        return _run_item(run, "spans", "terminal",
                         "the trace is too large for Tempo", now)
    if not _inside_retention(run.finished_at, now):
        # complete=1 alone is the rollup's "stop retrying" marker, not
        # data. A non-ok row must not stay pending after Tempo drops the
        # trace; the 90-day prune is not a coverage answer.
        return _run_item(run, "spans", "terminal",
                         "the span read is incomplete and the capture is past"
                         " Tempo retention", now)
    # complete=1 alone is the rollup's "stop retrying" marker. A trace
    # with no session span is still missing its data.
    return _run_item(run, "spans", "pending",
                     "the span read is incomplete", now)


def _logs_item(conn: sqlite3.Connection, run: SourceRun,
               now: datetime) -> CoverageItem:
    """artifact_logs, or the missing bundle's retention state."""
    row = None
    if _table_exists(conn, "artifact_logs"):
        # The logs rollup adds `attempt` when it next opens the store.
        # Until then every row is the first attempt's, so read the table
        # with a constant instead of failing the whole pass.
        columns = _columns(conn, "artifact_logs")
        attempt_column = "attempt" if "attempt" in columns else "'' AS attempt"
        row = _one(
            conn,
            f"SELECT state, reason, {attempt_column} FROM artifact_logs"
            " WHERE run_id = ? AND suite = ?",
            (run.run_id, run.suite),
        )
        attempt = str(_int(run.attempt) or 1)
        if row is not None and str(row.get("attempt") or "1") != attempt:
            # The stored row belongs to an older attempt of this run.
            row = None
    if row is None:
        if _inside_retention(run.finished_at, now):
            return _run_item(run, "logs", "pending",
                             "no artifact log read yet", now)
        return _run_item(run, "logs", "terminal",
                         "the run's artifact is past retention", now)
    state = row["state"]
    if state == "indexed":
        return _run_item(run, "logs", "complete", "", now)
    if state == "unavailable":
        return _run_item(run, "logs", "terminal",
                         row["reason"] or "the artifact is unavailable", now)
    if state in ("missing", "rejected"):
        return _run_item(run, "logs", "pending",
                         row["reason"] or f"artifact log {state}", now)
    return _run_item(run, "logs", "pending",
                     row["reason"] or f"artifact log state {state}", now)


def _root_causes_item(conn: sqlite3.Connection, run: SourceRun,
                      now: datetime) -> CoverageItem:
    """run_root_causes for the current attempt, or its lane marker."""
    metadata = _run_metadata(conn, run)
    conclusion = (metadata or {}).get("conclusion") or ""
    if metadata is not None and conclusion and conclusion != "failure":
        return _run_item(run, "root_causes", "not_applicable",
                         f"the run concluded {conclusion}", now)
    attempt = str(_int(run.attempt) or 1)
    if _table_exists(conn, "run_root_causes"):
        current = _one(
            conn,
            "SELECT rc_id FROM run_root_causes"
            " WHERE run_id = ? AND suite = ? AND attempt = ?",
            (run.run_id, run.suite, attempt),
        )
        if current is not None:
            return _run_item(run, "root_causes", "complete", "", now)
    if metadata is None:
        return _run_item(run, "root_causes", "pending",
                         "the run is not in suite_runs", now)
    if not conclusion:
        return _run_item(run, "root_causes", "pending",
                         "the run has no conclusion", now)
    marker = None
    if _table_exists(conn, "rc_lane_markers"):
        marker = _one(
            conn,
            "SELECT outcome FROM rc_lane_markers"
            " WHERE run_id = ? AND suite = ? AND attempt = ?",
            (run.run_id, run.suite, attempt),
        )
    if marker is None:
        return _run_item(run, "root_causes", "pending",
                         "no root-cause row or lane marker", now)
    outcome = marker["outcome"]
    if outcome in rc_fingerprint.FINAL_OUTCOMES:
        return _run_item(run, "root_causes", "terminal", outcome, now)
    return _run_item(run, "root_causes", "pending", outcome, now)


def _pull_requests_item(conn: sqlite3.Connection, run: SourceRun,
                        now: datetime) -> CoverageItem:
    """A current pr_events row means the closed pull request is stored.

    Pull requests are not enumerated by `source_runs` (the run registry
    cannot see them); this mapping is for callers that build a SourceRun
    from a pull request number. Open pull requests stay live and are not
    part of the closed-PR watermark.
    """
    number = _int(run.run_id)
    state, reason = "pending", ""
    if number is None:
        reason = "the pull request number is not numeric"
    elif not _table_exists(conn, "pr_events"):
        reason = "no pr_events table"
    else:
        row = _one(
            conn,
            "SELECT state FROM pr_events WHERE repo = ? AND number = ?",
            (run.repo, number),
        )
        if row is None:
            reason = "no pr_events row"
        elif (row["state"] or "").lower() == "open":
            state, reason = "not_applicable", "the pull request is open"
        else:
            state = "complete"
    return CoverageItem(
        item_key=f"pr:{run.repo}:{run.run_id}",
        store="pull_requests",
        kind="pull_request",
        repo=run.repo,
        number=number or 0,
        finished_at=run.finished_at,
        state=state,
        reason=reason,
        updated_at=format_utc(now),
    )


def _run_metadata(conn: sqlite3.Connection, run: SourceRun) -> dict | None:
    """The suite_runs row for this run, suite and attempt.

    A fresh rerun may not be archived yet. Matching only its attempt keeps
    the archived attempt's conclusion (and its root-cause rows) from being
    read as the fresh attempt's state.
    """
    if not _table_exists(conn, "suite_runs"):
        return None
    attempt = _int(run.attempt) or 1
    rows = _rows(
        conn,
        "SELECT conclusion, run_attempt, updated_at, workflow FROM suite_runs"
        " WHERE run_id = ? AND repo = ?",
        (run.run_id, run.repo),
    )
    matching = [
        row for row in rows
        if phases.suite_key(row["workflow"]) == run.suite
        and (_int(row["run_attempt"]) or 1) == attempt
    ]
    if not matching:
        return None
    return max(
        matching,
        key=lambda row: (_int(row["run_attempt"]) or 0, row["updated_at"] or ""),
    )


def _run_item(run: SourceRun, store: str, state: str, reason: str,
              now: datetime) -> CoverageItem:
    return CoverageItem(
        item_key=f"run:{run.repo}:{run.run_id}:{run.suite}",
        store=store,
        kind="run",
        repo=run.repo,
        run_id=run.run_id,
        suite=run.suite,
        finished_at=run.finished_at,
        state=state,
        reason=reason,
        updated_at=format_utc(now),
    )


def _inside_retention(finished_at: str, now: datetime) -> bool:
    """Whether a missing source may still exist. An unknown or unreadable
    finish time stays pending: age cannot prove the source is gone."""
    if not finished_at:
        return True
    return now - parse_utc(finished_at) <= timedelta(days=SOURCE_RETENTION_DAYS)


def _latest_attempt(rows: list[dict]) -> list[dict]:
    latest = max(_int(row.get("run_attempt")) or 0 for row in rows)
    return [row for row in rows if (_int(row.get("run_attempt")) or 0) == latest]


def _run_key(row: dict) -> tuple[str, str, str] | None:
    suite = phases.suite_key(row.get("workflow"))
    run_id = str(row.get("run_id") or "")
    if not suite or not run_id:
        return None
    return (row.get("repo") or "", run_id, suite)


def _offer_run(found: dict, row: dict, prefer: bool = False) -> None:
    key = _run_key(row)
    if key is None:
        return
    rank = (
        _int(row.get("run_attempt")) or 0,
        row.get("updated_at") or "",
        row.get("created_at") or "",
    )
    held = found.get(key)
    if held is not None and (held[0] > rank or (held[0] == rank and not prefer)):
        return
    found[key] = (
        rank,
        SourceRun(
            repo=key[0],
            run_id=key[1],
            suite=key[2],
            finished_at=row.get("updated_at") or "",
            trigger=phases.trigger_key(row.get("event"), row.get("workflow")),
            workflow=row.get("workflow") or "",
            steps_json=row.get("steps_json") or "[]",
            attempt=str(_int(row.get("run_attempt")) or 1),
        ),
    )


def _read_rows(path: str, query: str, params: tuple) -> list[dict]:
    """Read a store read-only. A missing file or table is an error: an
    unreadable source must not look like an empty one."""
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
    try:
        return _rows(conn, query, params)
    finally:
        conn.close()


def _rows(conn: sqlite3.Connection, query: str, params: tuple = ()) -> list[dict]:
    cursor = conn.execute(query, params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _one(conn: sqlite3.Connection, query: str, params: tuple = ()) -> dict | None:
    rows = _rows(conn, query, params)
    return rows[0] if rows else None


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone() is not None


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    """The column names of a store table. Table names here are literals
    from this module, never caller input."""
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _int(value) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


# -- the reconciler CLI -------------------------------------------------------


def _verify_only(conn, exporter_db, trends_db, prs_db, now):
    """One independent verification pass, with no reconciliation."""
    audit = recover._audit_module()
    budget = GitHubBudget(recover.COVERAGE_GITHUB_RESERVE)
    github = CoverageGitHub(budget=budget)
    proofs = list(audit.verify_all(conn, exporter_db, trends_db, github, now))
    if not os.path.exists(prs_db):
        raise FileNotFoundError(f"the pull request store {prs_db} does not exist")
    prs_conn = sqlite3.connect(f"file:{prs_db}?mode=ro", uri=True, timeout=5)
    try:
        proofs.append(
            audit.verify_pull_requests(
                prs_conn, github, now, trends_conn=conn
            )
        )
    finally:
        prs_conn.close()
    return [_proof_dict(proof) for proof in proofs]


def _proof_dict(proof):
    return {
        "store": proof.store,
        "ok": proof.ok,
        "data_complete_through": proof.data_complete_through,
        "resolved_complete_through": proof.resolved_complete_through,
        "run_count": proof.run_count,
        "pending_count": proof.pending_count,
        "terminal_count": proof.terminal_count,
        "source_hash": proof.source_hash,
        "details": proof.details,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--exporter-db", default=recover.trends.EXPORTER_DB)
    parser.add_argument("--trends-db", default=recover.trends.TRENDS_DB)
    parser.add_argument("--prs-db", default=None)
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--time-budget-s", type=int, default=600)
    parser.add_argument(
        "--store", action="append", choices=STORES, default=None,
        help="limit reconciliation and verification to this store; repeatable",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument(
        "--verify-only", "--verify", "--audit",
        dest="verify_only", action="store_true",
        help="run the independent verifier without reconciliation",
    )
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")
    if args.time_budget_s < 0:
        parser.error("--time-budget-s cannot be negative")

    if args.prs_db is None:
        import ci_observe_prs as prs_module

        args.prs_db = prs_module.PRS_DB_FILE
    stores = tuple(args.store) if args.store else STORES
    now = datetime.now(timezone.utc)

    if args.dry_run:
        conn = recover._open_existing(args.trends_db)
        try:
            result = reconcile(
                conn, args.exporter_db, args.trends_db, args.prs_db, now,
                stores=stores, dry_run=True, days=args.days,
            )
        finally:
            conn.close()
    elif args.verify_only:
        conn = sqlite3.connect(args.trends_db, timeout=5)
        try:
            proofs = _verify_only(
                conn, args.exporter_db, args.trends_db, args.prs_db, now
            )
        finally:
            conn.close()
        result = {
            "verified": True,
            "proofs": proofs,
            "proofs_ok": all(proof["ok"] for proof in proofs),
            "stores": list(stores),
        }
    else:
        conn = sqlite3.connect(args.trends_db, timeout=5)
        try:
            result = reconcile(
                conn, args.exporter_db, args.trends_db, args.prs_db, now,
                stores=stores, dry_run=False,
                time_budget_s=args.time_budget_s, days=args.days,
            )
        finally:
            conn.close()
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
