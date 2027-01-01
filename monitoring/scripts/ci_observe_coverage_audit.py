"""Independent coverage verification and proofs (trends.db).

The reconciler derives the ledger; this module proves it. It does not call
``derive_item``. It reads the source registry and the real store tables with
its own SQL, builds its own CoverageItem list, and calls ``watermarks_for``
on what it observed. A watermark advances only when the proof passes.

Two proofs guard publication:

- ``verify_store`` checks every run (or pull request) the registry names
  against the store's rows. Pending work fails the proof; terminal gaps are
  resolved but still hold the strict watermark before them.
- ``verify_run_registry`` lists GitHub's runs for the whole 90-day window,
  one conditional request per UTC day. A 304 reuses the cached run ids, so
  a late run is still seen without spending the hourly API budget. A
  missing run fails the proof, and ``verify_all`` then keeps every run
  store's watermark unverified.

A failed proof sets ``proof_ok=0`` and leaves the last successful watermark
values and ``verified_at`` untouched. Every proof stores a SHA-256 hash of
the sorted item keys, states and reasons.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_coverage as coverage
import ci_observe_phases as phases
import rc_fingerprint

CoverageItem = coverage.CoverageItem
SourceRun = coverage.SourceRun
STORES = coverage.STORES
SOURCE_RETENTION_DAYS = coverage.SOURCE_RETENTION_DAYS
ensure_schema = coverage.ensure_schema
watermarks_for = coverage.watermarks_for
source_runs = coverage.source_runs
format_utc = coverage.format_utc
parse_utc = coverage.parse_utc

# The repository whose Actions runs make up the source registry. The
# verifier lists it directly; the exporter's gap check is not enough.
REGISTRY_REPO = "osac"


@dataclass(frozen=True)
class Proof:
    """One verification pass over one store (or the source registry)."""

    store: str
    ok: bool
    data_complete_through: str | None
    resolved_complete_through: str | None
    run_count: int
    pending_count: int
    terminal_count: int
    source_hash: str
    details: dict = field(default_factory=dict)


def verify_store(conn: sqlite3.Connection, store: str, now: datetime) -> Proof:
    """Prove one store from the source registry and its own rows.

    The registry here is the 90-day ``suite_runs`` archive in ``conn``.
    ``verify_all`` adds the exporter's fresh jobs through ``source_runs``.
    """
    ensure_schema(conn)
    if store not in STORES:
        raise ValueError(f"unknown coverage store: {store!r}")
    if store == "pull_requests":
        items = _pull_request_items(conn, now)
        empty_proven = False
    else:
        runs = _archive_runs(conn, now)
        items = [_observe_run(conn, run, store, now) for run in runs]
        # The archive is the source registry: no runs means the store is
        # empty, and the verifier can say so instead of assuming it.
        empty_proven = True
    return _record_proof(conn, store, items, now, publish=True,
                         empty_proven=empty_proven)


def verify_run_registry(conn: sqlite3.Connection, github, now: datetime,
                        days: int = 90) -> Proof:
    """Prove that ``suite_runs`` holds every in-scope GitHub run.

    One conditional request per UTC day covers the whole window. A 304
    reuses the day's cached run ids; a 200 replaces them. The result is
    compared with ``suite_runs``. A run GitHub has and the archive lacks is
    a gap, so the proof fails and watermarks must stay unverified.
    """
    ensure_schema(conn)
    github_ids: set[str] = set()
    errors: list[dict] = []
    for day, since, until in _window_days(now, days):
        cached = _one(
            conn,
            "SELECT day, etag, run_ids, checked_at FROM coverage_registry_days"
            " WHERE day = ?",
            (day,),
        )
        etag = cached["etag"] if cached else None
        response = github.list_runs(REGISTRY_REPO, since, until, etag=etag)
        status = response.status_code
        if status == 304:
            # A 304 means the cached listing is current. A day with no
            # cached row has nothing to reuse, so it contributes no ids.
            ids = json.loads(cached["run_ids"]) if cached else []
            conn.execute(
                "INSERT OR REPLACE INTO coverage_registry_days"
                " (day, etag, run_ids, checked_at) VALUES (?, ?, ?, ?)",
                (day, etag, json.dumps(ids), format_utc(now)),
            )
        elif status == 200:
            try:
                ids = _github_run_ids(response.json())
            except (TypeError, ValueError) as error:
                # A 200 whose body cannot be read is not an empty listing.
                errors.append({"day": day, "status": status, "error": str(error)})
                continue
            new_etag = (response.headers or {}).get("ETag") or ""
            conn.execute(
                "INSERT OR REPLACE INTO coverage_registry_days"
                " (day, etag, run_ids, checked_at) VALUES (?, ?, ?, ?)",
                (day, new_etag, json.dumps(ids), format_utc(now)),
            )
        else:
            # A refused or failed listing is not an empty listing.
            errors.append({"day": day, "status": status})
            continue
        github_ids.update(ids)
    conn.commit()

    suite_ids = _suite_run_ids(conn, now, days)
    missing = sorted(github_ids - suite_ids)
    extra = sorted(suite_ids - github_ids)
    ok = not missing and not errors
    details = {
        "missing_runs": missing,
        "extra_runs": extra,
        "errors": errors,
        "days": days,
        "github_runs": len(github_ids),
    }
    return Proof(
        store="registry",
        ok=ok,
        data_complete_through=None,
        resolved_complete_through=None,
        run_count=len(github_ids),
        pending_count=len(missing),
        terminal_count=0,
        source_hash=_hash_rows((run_id, "github", "") for run_id in sorted(github_ids)),
        details=details,
    )


def verify_all(conn: sqlite3.Connection, exporter_db: str, trends_db: str,
               github, now: datetime) -> list[Proof]:
    """Prove every store, gating the run stores on the registry proof.

    Returns one proof per store, in ``STORES`` order. Pull requests are a
    separate population, so the run registry does not gate their watermark.
    """
    ensure_schema(conn)
    runs = source_runs(exporter_db, trends_db, now)
    registry = verify_run_registry(conn, github, now)
    proofs = []
    for store in STORES:
        if store == "pull_requests":
            items = _pull_request_items(conn, now)
            publish = True
            empty_proven = False
        else:
            items = [_observe_run(conn, run, store, now) for run in runs]
            # A watermark may approach the present only when the registry
            # proof is current. A failed registry proof leaves every run
            # store's last successful watermark values untouched.
            publish = registry.ok
            empty_proven = True
        proofs.append(_record_proof(conn, store, items, now, publish=publish,
                                    empty_proven=empty_proven))
    return proofs


# -- independent store observation -------------------------------------------


def _observe_run(conn: sqlite3.Connection, run: SourceRun, store: str,
                 now: datetime) -> CoverageItem:
    """One run's state in one store, read from the store's own tables."""
    if store == "test_results":
        return _test_results_item(conn, run, now)
    if store == "spans":
        return _spans_item(conn, run, now)
    if store == "logs":
        return _logs_item(conn, run, now)
    if store == "root_causes":
        return _root_causes_item(conn, run, now)
    raise ValueError(f"unknown run store: {store!r}")


def _test_results_item(conn: sqlite3.Connection, run: SourceRun,
                       now: datetime) -> CoverageItem:
    """run_fetches plus stored test rows: parsed and rows means complete."""
    if not _ran_tests(run):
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
    return _run_item(run, "test_results", "pending",
                     "parsed, but no stored test rows", now)


def _spans_item(conn: sqlite3.Connection, run: SourceRun,
                now: datetime) -> CoverageItem:
    """span_runs for this attempt, or the missing capture's retention state."""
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
    if any(row["complete"] and row["state"] != "too_large" for row in latest):
        return _run_item(run, "spans", "complete", "", now)
    if any(row["state"] == "too_large" for row in latest):
        return _run_item(run, "spans", "terminal",
                         "the trace is too large for Tempo", now)
    return _run_item(run, "spans", "pending",
                     "the span read is incomplete", now)


def _logs_item(conn: sqlite3.Connection, run: SourceRun,
               now: datetime) -> CoverageItem:
    """artifact_logs for this attempt, or the missing bundle's retention."""
    row = None
    if _table_exists(conn, "artifact_logs"):
        # The logs rollup adds `attempt` when it next opens the store. A
        # missing column reads as an empty value, never a crash.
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
    """run_root_causes for this attempt, or its lane marker."""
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


def _pull_request_items(conn: sqlite3.Connection,
                        now: datetime) -> list[CoverageItem]:
    """The closed pull requests the store holds.

    The pull request population comes from the pulls API and direct reads,
    not from the run registry. Here a stored non-open row is complete; an
    open row stays live and is not part of the closed-PR watermark.
    """
    if not _table_exists(conn, "pr_events"):
        return []
    items = []
    for row in _rows(
        conn,
        "SELECT repo, number, state, closed_at, merged_at, fetched_at"
        " FROM pr_events",
    ):
        number = _int(row.get("number")) or 0
        state = (row.get("state") or "").lower()
        if state == "open":
            item_state, reason = "not_applicable", "the pull request is open"
        else:
            item_state, reason = "complete", ""
        finished_at = (row.get("closed_at") or row.get("merged_at")
                       or row.get("fetched_at") or "")
        items.append(CoverageItem(
            item_key=f"pr:{row.get('repo') or ''}:{number}",
            store="pull_requests",
            kind="pull_request",
            repo=row.get("repo") or "",
            number=number,
            finished_at=finished_at,
            state=item_state,
            reason=reason,
            updated_at=format_utc(now),
        ))
    return items


def _run_metadata(conn: sqlite3.Connection, run: SourceRun) -> dict | None:
    """The suite_runs row for this run, suite and attempt."""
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


# -- the source registry ------------------------------------------------------


def _archive_runs(conn: sqlite3.Connection, now: datetime,
                  days: int = 90) -> list[SourceRun]:
    """The in-scope runs of the 90-day ``suite_runs`` archive, one per suite.

    This is the verifier's own read of the archive. It does not use the
    reconciler's derivation; ``verify_all`` uses ``source_runs`` so the
    exporter's fresh jobs join the same registry.
    """
    if not _table_exists(conn, "suite_runs"):
        raise sqlite3.OperationalError("no suite_runs table")
    cutoff = format_utc(now - timedelta(days=days))
    rows = _rows(
        conn,
        "SELECT repo, run_id, workflow, event, updated_at, created_at,"
        " run_attempt, steps_json FROM suite_runs"
        " WHERE (updated_at != '' AND updated_at >= ?)"
        " OR (updated_at = '' AND created_at >= ?)",
        (cutoff, cutoff),
    )
    found: dict[tuple[str, str, str], tuple[tuple, SourceRun]] = {}
    for row in rows:
        suite = phases.suite_key(row.get("workflow"))
        run_id = str(row.get("run_id") or "")
        if not suite or not run_id:
            continue
        key = (row.get("repo") or "", run_id, suite)
        rank = (
            _int(row.get("run_attempt")) or 0,
            row.get("updated_at") or "",
            row.get("created_at") or "",
        )
        held = found.get(key)
        if held is not None and held[0] >= rank:
            continue
        found[key] = (
            rank,
            SourceRun(
                repo=key[0],
                run_id=run_id,
                suite=suite,
                finished_at=row.get("updated_at") or "",
                trigger=phases.trigger_key(row.get("event"), row.get("workflow")),
                workflow=row.get("workflow") or "",
                steps_json=row.get("steps_json") or "[]",
                attempt=str(_int(row.get("run_attempt")) or 1),
            ),
        )
    return sorted(
        (entry[1] for entry in found.values()),
        key=lambda run: (run.finished_at, run.run_id, run.suite),
    )


def _suite_run_ids(conn: sqlite3.Connection, now: datetime,
                   days: int) -> set[str]:
    """The run ids the archive holds in the window."""
    if not _table_exists(conn, "suite_runs"):
        raise sqlite3.OperationalError("no suite_runs table")
    cutoff = format_utc(now - timedelta(days=days))
    rows = _rows(
        conn,
        "SELECT run_id FROM suite_runs"
        " WHERE (updated_at != '' AND updated_at >= ?)"
        " OR (updated_at = '' AND created_at >= ?)",
        (cutoff, cutoff),
    )
    return {str(row["run_id"]) for row in rows if row.get("run_id") not in (None, "")}


def _window_days(now: datetime, days: int):
    """The ``days`` UTC days ending today, oldest first, as (day, since, until)."""
    today = now.astimezone(timezone.utc).date()
    first = today - timedelta(days=days - 1)
    for offset in range(days):
        day = first + timedelta(days=offset)
        since = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
        until = since + timedelta(days=1) - timedelta(seconds=1)
        yield day.isoformat(), format_utc(since), format_utc(until)


def _github_run_ids(payload) -> list[str]:
    """The in-scope run ids of one GitHub listing (a list or a payload)."""
    if isinstance(payload, dict):
        if "workflow_runs" not in payload:
            raise ValueError("the run listing has no workflow_runs")
        runs = payload["workflow_runs"]
    elif isinstance(payload, list):
        runs = payload
    else:
        raise ValueError("the run listing is not a list")
    if not isinstance(runs, list):
        raise ValueError("workflow_runs is not a list")
    ids = set()
    for run in runs:
        if not isinstance(run, dict):
            continue
        workflow = run.get("workflow") or run.get("name") or ""
        if not phases.suite_key(workflow):
            continue
        run_id = run.get("id")
        if run_id is not None:
            ids.add(str(run_id))
    return sorted(ids)


# -- proof recording ----------------------------------------------------------


def _record_proof(conn: sqlite3.Connection, store: str,
                  items: list[CoverageItem], now: datetime,
                  publish: bool, empty_proven: bool) -> Proof:
    """Write the proof row and, when it passes, the store's watermark.

    ``empty_proven`` says the source registry was read and named no items,
    so an empty store is a proved empty store, not missing data.
    """
    marks = watermarks_for(items, now).get(store)
    pending = [entry for entry in items if entry.state == "pending"]
    terminal = [entry for entry in items if entry.state == "terminal"]
    ok = publish and not pending
    checked_at = format_utc(now)
    source_hash = _source_hash(items)
    details = {
        "pending": [_item_detail(entry) for entry in pending[:10]],
        "terminal": [_item_detail(entry) for entry in terminal[:10]],
    }
    # An empty store proved from an empty source registry has no blockers,
    # so both watermarks are the proof time. Any other empty store has no
    # watermark at all.
    empty_watermark = marks is None and ok and empty_proven
    data_through = checked_at if empty_watermark else (
        marks["data_complete_through"] if marks else None)
    resolved_through = checked_at if empty_watermark else (
        marks["resolved_complete_through"] if marks else None)
    conn.execute(
        "INSERT INTO coverage_proofs (store, complete_through, checked_at, ok,"
        " run_count, pending_count, terminal_count, source_hash, details)"
        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (store, data_through, checked_at, 1 if ok else 0, len(items),
         len(pending), len(terminal), source_hash, json.dumps(details)),
    )
    if marks is not None:
        _write_watermark(conn, store, data_through, resolved_through,
                         checked_at, ok, source_hash)
    elif empty_watermark:
        # The source registry named no runs, so the store is proved empty.
        # The condition holds for the whole window, so both watermarks are
        # the proof time; this is an observation, not an assumed fresh time.
        _write_watermark(conn, store, checked_at, checked_at,
                         checked_at, True, source_hash)
    elif _watermark_exists(conn, store):
        # No observed rows and no proof of emptiness: the old watermark is
        # no longer proved.
        conn.execute(
            "UPDATE coverage_watermarks SET proof_ok = 0, proof = ?,"
            " updated_at = ? WHERE store = ?",
            (source_hash, checked_at, store),
        )
    conn.commit()
    return Proof(
        store=store,
        ok=ok,
        data_complete_through=data_through,
        resolved_complete_through=resolved_through,
        run_count=len(items),
        pending_count=len(pending),
        terminal_count=len(terminal),
        source_hash=source_hash,
        details=details,
    )


def _write_watermark(conn: sqlite3.Connection, store: str,
                     data_through: str | None, resolved_through: str | None,
                     checked_at: str, ok: bool, source_hash: str) -> None:
    """Advance on success; on failure keep the last successful values."""
    if ok:
        conn.execute(
            "INSERT OR REPLACE INTO coverage_watermarks (store,"
            " data_complete_through, resolved_complete_through, verified_at,"
            " proof_ok, proof, updated_at) VALUES (?, ?, ?, ?, 1, ?, ?)",
            (store, data_through, resolved_through, checked_at,
             source_hash, checked_at),
        )
        return
    if not _watermark_exists(conn, store):
        conn.execute(
            "INSERT INTO coverage_watermarks (store, data_complete_through,"
            " resolved_complete_through, verified_at, proof_ok, proof,"
            " updated_at) VALUES (?, NULL, NULL, NULL, 0, ?, ?)",
            (store, source_hash, checked_at),
        )
        return
    conn.execute(
        "UPDATE coverage_watermarks SET proof_ok = 0, proof = ?,"
        " updated_at = ? WHERE store = ?",
        (source_hash, checked_at, store),
    )


def _watermark_exists(conn: sqlite3.Connection, store: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM coverage_watermarks WHERE store = ?",
        (store,),
    ).fetchone() is not None


def _source_hash(items: list[CoverageItem]) -> str:
    """SHA-256 of the sorted item keys, states and reasons."""
    return _hash_rows(sorted(
        (entry.item_key, entry.state, entry.reason) for entry in items
    ))


def _hash_rows(rows) -> str:
    payload = json.dumps(list(rows), separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _item_detail(entry: CoverageItem) -> dict:
    return {
        "item_key": entry.item_key,
        "state": entry.state,
        "reason": entry.reason,
        "finished_at": entry.finished_at,
    }


# -- small SQL and value helpers ---------------------------------------------


def _ran_tests(run: SourceRun) -> bool:
    """Whether the run reached its test step; unreadable steps stay in scope."""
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


def _inside_retention(finished_at: str, now: datetime) -> bool:
    """Whether a missing source may still exist."""
    if not finished_at:
        return True
    return now - parse_utc(finished_at) <= timedelta(days=SOURCE_RETENTION_DAYS)


def _latest_attempt(rows: list[dict]) -> list[dict]:
    latest = max(_int(row.get("run_attempt")) or 0 for row in rows)
    return [row for row in rows if (_int(row.get("run_attempt")) or 0) == latest]


def _rows(conn: sqlite3.Connection, query: str,
          params: tuple = ()) -> list[dict]:
    cursor = conn.execute(query, params)
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def _one(conn: sqlite3.Connection, query: str,
         params: tuple = ()) -> dict | None:
    rows = _rows(conn, query, params)
    return rows[0] if rows else None


def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone() is not None


def _columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def _int(value) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
