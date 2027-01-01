"""The coverage ledger and its watermark math (trends.db).

CI Observe must not show a fresh timestamp while data is missing, so one
row per in-scope run or pull request and store records whether that
store holds the record (`coverage_items`). The reconciler derives those
states from the real stores (a later plan task); this module is the
ledger they write and the arithmetic everyone reads.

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

import json
import os
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

# The stores the ledger covers. The four run stores share the overall
# watermark; pull requests are their own population.
STORES = ("test_results", "spans", "logs", "root_causes", "pull_requests")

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
-- source registry against: one row per day, replaced on every recheck,
-- so a full-window proof costs its API calls once a day.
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
