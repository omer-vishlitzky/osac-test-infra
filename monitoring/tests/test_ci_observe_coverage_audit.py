"""The independent coverage verifier (ci_observe_coverage_audit.py).

The verifier does not trust the ledger or the reconciler's derivation. It
reads the source registry and the real store tables itself, builds its own
CoverageItem list, and only advances a store's watermarks when every item
is resolved. A failed proof marks the watermark unverified and leaves the
last proved values untouched.
"""

from __future__ import annotations

import importlib.util
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from coverage_helpers import (
    NOW,
    NOW_TEXT,
    coverage,
    coverage_stores,
    derive_item,
    insert_run_fetch,
    insert_suite_run,
    insert_test_run,
    merged,
    source_run,
)
from helpers import FakeResponse

from datetime import timedelta

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name, filename):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


audit = _load("ci_observe_coverage_audit", "ci_observe_coverage_audit.py")


@pytest.fixture
def stores(tmp_path):
    """The temporary trends and exporter stores, with one archived run."""
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    return SimpleNamespace(
        conn=conn,
        exporter_db=str(exporter_db),
        trends_db=str(trends_db),
    )


@pytest.fixture
def conn(stores):
    """The trends connection the verifier reads and writes."""
    yield stores.conn
    stores.conn.close()


class FakeGitHub:
    """The run-listing client the verifier sees.

    With no queued responses it returns the runs it is given. A queued
    response is one ``(status, payload)`` per day, so a test can answer 200
    for one day and 304 for the rest of the 90-day window.
    """

    def __init__(self):
        self.runs = []
        self.responses = []
        self.calls = 0
        self.etags = []
        self.response_etags = []
        # Pull requests: the pulls API listing is the population. The
        # search count is a distractor, never an input.
        self.pulls = {}
        self.direct_pulls = {}
        self.search_numbers = set()
        self.list_closed_calls = []
        self.direct_reads = []

    def list_runs(self, repo, since, until, etag=None):
        self.calls += 1
        self.etags.append(etag)
        if self.responses:
            status, payload = self.responses.pop(0)
        else:
            status, payload = 200, list(self.runs)
        headers = {"ETag": f'"day-{self.calls}"'} if status == 200 else {}
        self.response_etags.append(headers.get("ETag"))
        return FakeResponse(status, payload, headers=headers)

    def list_closed_pulls(self, repo, since):
        """Closed pulls for one repository.

        The tests name a flat ``pulls`` dict of ``merged(number)`` values;
        those belong to ``osac``. A ``(repo, number)`` key or a ``repo``
        field can name another repository.
        """
        self.list_closed_calls.append((repo, since))
        found = []
        for key, pull in self.pulls.items():
            if isinstance(key, tuple):
                if key[0] == repo:
                    found.append(pull)
                continue
            if (pull.get("repo") or "osac") == repo:
                found.append(pull)
        return list(found)

    def direct_pull(self, repo, number):
        self.direct_reads.append((repo, number))
        if (repo, number) in self.direct_pulls:
            return self.direct_pulls[(repo, number)]
        return self.direct_pulls.get(number)


@pytest.fixture
def fake_github():
    return FakeGitHub()


@pytest.fixture
def prs_conn():
    """A prs.db connection, separate from the trends.db ledger."""
    connection = sqlite3.connect(":memory:")
    connection.row_factory = sqlite3.Row
    yield connection
    connection.close()


def _ensure_pr_events(conn):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS pr_events ("
        " repo TEXT NOT NULL,"
        " number INTEGER NOT NULL,"
        " state TEXT,"
        " merged_at TEXT,"
        " closed_at TEXT,"
        " fetched_at TEXT NOT NULL,"
        " PRIMARY KEY (repo, number))"
    )


def store_pr_row(conn, number, state, merged_at=None, closed_at=None,
                 fetched_at=NOW_TEXT, repo="osac"):
    _ensure_pr_events(conn)
    conn.execute(
        "INSERT OR REPLACE INTO pr_events"
        " (repo, number, state, merged_at, closed_at, fetched_at)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (repo, number, state, merged_at, closed_at, fetched_at),
    )
    conn.commit()


def store_prs(conn, numbers, repo="osac"):
    """Insert one merged pr_events row for each number."""
    _ensure_pr_events(conn)
    for number in numbers:
        pull = merged(number)
        store_pr_row(
            conn,
            number,
            "merged",
            merged_at=pull["merged_at"],
            closed_at=pull["closed_at"],
            repo=repo,
        )


def watermark(conn, store):
    """The stored watermark row for one store, or None."""
    row = conn.execute(
        "SELECT store, data_complete_through, resolved_complete_through,"
        " verified_at, proof_ok, proof, updated_at"
        " FROM coverage_watermarks WHERE store = ?",
        (store,),
    ).fetchone()
    if row is None:
        return None
    return dict(zip(
        ("store", "data_complete_through", "resolved_complete_through",
         "verified_at", "proof_ok", "proof", "updated_at"),
        row,
    ))


def insert_pending_item(conn):
    """A second archived run with no test rows, so it stays pending."""
    insert_suite_run(conn, run_id="502", suite="vmaas")


@pytest.mark.parametrize("fetch_state", [None, "missing", "parsed"])
def test_the_verifier_ages_expired_test_results_like_the_ledger(conn, fetch_state):
    """The verifier must derive the same ageing as the ledger: a run past
    the artifact retention is terminal to both, or the proof the ledger
    could pass fails forever on data nothing can recover."""
    expired = (NOW - timedelta(days=40)).strftime("%Y-%m-%dT%H:%M:%SZ")
    run = source_run(finished_at=expired)
    if fetch_state is not None:
        insert_run_fetch(conn, "501", state=fetch_state)
        if fetch_state == "parsed":
            insert_test_run(conn, "501", suite_key="caas")
    item = audit._test_results_item(conn, run, NOW)
    assert item.state == "terminal"
    assert "past retention" in item.reason
    assert derive_item(conn, run, "test_results").state == "terminal"


def test_proof_advances_only_when_every_item_is_resolved(conn, stores):
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    proof = audit.verify_store(conn, "test_results", NOW)
    assert proof.ok is True
    assert watermark(conn, "test_results")["proof_ok"] == 1
    insert_pending_item(conn)
    proof = audit.verify_store(conn, "test_results", NOW)
    assert proof.ok is False
    assert watermark(conn, "test_results")["proof_ok"] == 0


def test_failed_proof_does_not_advance_watermark(conn, stores):
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    audit.verify_store(conn, "test_results", NOW)
    before = watermark(conn, "test_results")
    insert_pending_item(conn)
    audit.verify_store(conn, "test_results", NOW)
    after = watermark(conn, "test_results")
    assert after["data_complete_through"] == before["data_complete_through"]
    assert after["resolved_complete_through"] == before["resolved_complete_through"]
    assert after["verified_at"] == before["verified_at"]
    assert after["proof_ok"] == 0


def test_registry_proof_finds_a_run_github_has_and_the_store_lacks(conn, fake_github):
    fake_github.runs = [
        {"id": 501, "workflow": "E2E VMaaS Full Install"},
        {"id": 502, "workflow": "E2E VMaaS Full Install"},
    ]
    proof = audit.verify_run_registry(conn, fake_github, NOW)
    assert proof.ok is False
    assert "502" in proof.details["missing_runs"]


def test_failed_registry_proof_marks_watermarks_unverified(conn, stores, fake_github):
    fake_github.runs = [
        {"id": 501, "workflow": "E2E VMaaS Full Install"},
        {"id": 502, "workflow": "E2E VMaaS Full Install"},
    ]
    audit.verify_all(conn, stores.exporter_db, stores.trends_db, fake_github, NOW)
    assert watermark(conn, "test_results")["proof_ok"] == 0


def test_registry_reuses_a_days_cached_ids_on_304(conn, fake_github):
    fake_github.responses = [(200, [{"id": 501, "workflow": "E2E VMaaS Full Install"}])]
    fake_github.responses += [(200, [])] * 89
    first = audit.verify_run_registry(conn, fake_github, NOW)
    fake_github.responses = [(304, None)] * 90
    second = audit.verify_run_registry(conn, fake_github, NOW)
    assert first.ok is True
    assert second.ok is True
    assert second.run_count == 1
    assert fake_github.calls == 180
    # The second pass sends the ETag the first 200 returned for that day.
    assert fake_github.etags[90] == fake_github.response_etags[0]


def test_registry_does_not_hold_the_write_lock_between_days(conn, stores):
    other = sqlite3.connect(stores.trends_db, timeout=0.2)
    other.execute("PRAGMA busy_timeout=200")

    class GitHub(FakeGitHub):
        def list_runs(self, repo, since, until, etag=None):
            if self.calls == 1:
                # The first day's cache row must already be committed.
                other.execute("CREATE TABLE IF NOT EXISTS lock_probe (x)")
                other.commit()
            return super().list_runs(repo, since, until, etag=etag)

    github = GitHub()
    github.responses = [(200, [])] * 90
    try:
        audit.verify_run_registry(conn, github, NOW)
    finally:
        other.close()


def test_registry_304_without_a_cached_row_is_an_error(conn, fake_github):
    fake_github.responses = [(304, None)] * 90
    proof = audit.verify_run_registry(conn, fake_github, NOW)
    assert proof.ok is False
    assert proof.details["errors"]
    # The missing cache is not fabricated as an empty day.
    assert conn.execute(
        "SELECT COUNT(*) FROM coverage_registry_days"
    ).fetchone()[0] == 0


def test_pull_requests_are_not_verified_by_the_run_verifier(conn, stores, fake_github):
    fake_github.runs = [{"id": 501, "workflow": "E2E VMaaS Full Install"}]
    with pytest.raises(ValueError, match="pull request"):
        audit.verify_store(conn, "pull_requests", NOW)
    proofs = audit.verify_all(
        conn, stores.exporter_db, stores.trends_db, fake_github, NOW)
    assert [proof.store for proof in proofs] == [
        "test_results", "spans", "logs", "root_causes",
    ]
    assert watermark(conn, "pull_requests") is None


def test_unproven_empty_store_proof_and_watermark_agree(conn, stores):
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    audit.verify_store(conn, "test_results", NOW)
    before = watermark(conn, "test_results")
    assert before["proof_ok"] == 1

    proof = audit._record_proof(
        conn, "test_results", [], NOW, publish=True, empty_proven=False)
    after = watermark(conn, "test_results")

    assert proof.ok is False
    assert after["proof_ok"] == 0
    assert after["data_complete_through"] == before["data_complete_through"]
    assert after["verified_at"] == before["verified_at"]


def test_terminal_gap_holds_strict_but_not_resolved(conn, stores):
    insert_run_fetch(conn, "501", state="no_data", reason="artifact expired")
    proof = audit.verify_store(conn, "test_results", NOW)
    assert proof.ok is True
    assert proof.terminal_count == 1
    mark = watermark(conn, "test_results")
    assert mark["data_complete_through"] == "2027-01-01T11:59:59Z"
    assert mark["resolved_complete_through"] == "2027-01-01T12:00:00Z"
    assert mark["proof_ok"] == 1


def test_empty_source_registry_proves_an_empty_store(conn, stores):
    conn.execute("DELETE FROM suite_runs")
    conn.commit()
    proof = audit.verify_store(conn, "test_results", NOW)
    assert proof.ok is True
    assert proof.run_count == 0
    mark = watermark(conn, "test_results")
    assert mark["data_complete_through"] == "2027-01-01T12:00:00Z"
    assert mark["resolved_complete_through"] == "2027-01-01T12:00:00Z"
    assert mark["proof_ok"] == 1


@pytest.mark.parametrize(("state", "complete", "finished_at", "expected"), [
    ("ok", 1, "2027-01-01T11:00:00Z", "complete"),
    ("no_session", 1, "2027-01-01T11:00:00Z", "pending"),
    ("missing", 0, "2027-01-01T11:00:00Z", "pending"),
    ("too_large", 1, "2027-01-01T11:00:00Z", "terminal"),
    ("no_session", 1, "2026-11-01T12:00:00Z", "terminal"),
])
def test_verifier_uses_the_ledgers_span_rule(
    conn, state, complete, finished_at, expected
):
    conn.execute(
        "CREATE TABLE IF NOT EXISTS span_runs ("
        " capture_id TEXT PRIMARY KEY, run_id INTEGER, run_attempt INTEGER,"
        " suite TEXT NOT NULL DEFAULT '', state TEXT NOT NULL,"
        " complete INTEGER NOT NULL DEFAULT 0)"
    )
    conn.execute(
        "INSERT OR REPLACE INTO span_runs"
        " (capture_id, run_id, run_attempt, suite, state, complete)"
        " VALUES ('cap-501', 501, 1, 'vmaas', ?, ?)",
        (state, complete),
    )
    conn.commit()
    run = source_run(finished_at=finished_at)

    assert coverage._derive_item(conn, run, "spans", NOW).state == expected
    assert audit._observe_run(conn, run, "spans", NOW).state == expected


def test_test_result_completeness_is_per_suite(conn):
    insert_suite_run(conn, run_id="501", suite="it-fulfillment")
    insert_suite_run(conn, run_id="501", suite="it-operator")
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501", suite_key="it-fulfillment")
    fulfillment = source_run(
        suite="it-fulfillment", workflow="IT fulfillment (Tests)",
        steps_json='[{"name": "Run integration tests"}]',
    )
    operator = source_run(
        suite="it-operator", workflow="IT operator (Tests)",
        steps_json='[{"name": "Run integration tests"}]',
    )

    assert coverage._derive_item(conn, fulfillment, "test_results", NOW).state == "complete"
    assert audit._observe_run(conn, fulfillment, "test_results", NOW).state == "complete"
    assert coverage._derive_item(conn, operator, "test_results", NOW).state == "pending"
    assert audit._observe_run(conn, operator, "test_results", NOW).state == "pending"


def test_verifier_does_not_call_derive_item(conn, stores, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("the verifier must not use the reconciler's derivation")

    monkeypatch.setattr(audit.coverage, "derive_item", forbidden)
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    assert audit.verify_store(conn, "test_results", NOW).ok is True


def open_pull(number):
    """One open pull request in the pulls API shape."""
    pull = merged(number)
    pull.update({
        "state": "open",
        "merged_at": None,
        "closed_at": None,
        "merged": False,
    })
    return pull


def test_search_omission_does_not_make_the_store_incomplete(prs_conn, fake_github):
    fake_github.search_numbers = {1, 2}
    fake_github.pulls = {1: merged(1), 2: merged(2), 3: merged(3)}
    store_prs(prs_conn, [1, 2, 3])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 3
    assert proof.pending_count == 0


def test_listed_pr_missing_from_the_store_is_pending(prs_conn, fake_github):
    fake_github.pulls = {1: merged(1), 2: merged(2), 3: merged(3)}
    store_prs(prs_conn, [1, 2])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is False
    assert proof.pending_count == 1
    assert proof.details["pending"][0]["item_key"] == "pr:osac:3"


def test_store_pr_missing_from_the_listing_is_direct_read(prs_conn, fake_github):
    fake_github.pulls = {1: merged(1), 2: merged(2)}
    fake_github.direct_pulls = {3: merged(3)}
    store_prs(prs_conn, [1, 2, 3])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 3
    assert ("osac", 3) in fake_github.direct_reads


def test_unconfirmed_store_pr_is_pending(prs_conn, fake_github):
    fake_github.pulls = {1: merged(1), 2: merged(2)}
    store_prs(prs_conn, [1, 2, 3])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is False
    assert proof.pending_count == 1
    assert proof.details["pending"][0]["item_key"] == "pr:osac:3"


def test_open_pr_stays_out_of_the_closed_watermark(prs_conn, fake_github):
    fake_github.pulls = {1: merged(1)}
    fake_github.direct_pulls = {2: open_pull(2)}
    store_prs(prs_conn, [1])
    store_pr_row(prs_conn, 2, "open", fetched_at=NOW_TEXT)

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 1
    assert ("osac", 2) in fake_github.direct_reads


def test_unknown_finish_does_not_fall_back_to_fetched_at(prs_conn, fake_github):
    unknown = merged(1)
    unknown.update({"state": "closed", "merged_at": None, "closed_at": None})
    fake_github.pulls = {}
    fake_github.direct_pulls = {1: unknown}
    store_pr_row(prs_conn, 1, "closed", fetched_at=NOW_TEXT)

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 1
    assert proof.data_complete_through is None
    assert proof.resolved_complete_through is None


def test_closed_unmerged_pr_uses_closed_at(prs_conn, fake_github):
    closed = merged(2)
    closed.update({
        "merged_at": None,
        "merged": False,
        "closed_at": "2027-01-01T09:00:00Z",
    })
    fake_github.pulls = {2: closed}
    store_pr_row(
        prs_conn, 2, "closed",
        merged_at=None, closed_at="2027-01-01T09:00:00Z",
    )

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 1
    assert proof.data_complete_through == NOW_TEXT


def test_pr_finished_before_the_window_is_out_of_scope(prs_conn, fake_github):
    old = merged(3)
    old.update({
        "merged_at": "2026-09-01T09:00:00Z",
        "closed_at": "2026-09-01T09:00:00Z",
    })
    fake_github.pulls = {3: old}
    # The direct read is what confirms a stored old row is out of scope.
    fake_github.direct_pulls = {3: old}
    store_pr_row(
        prs_conn, 3, "merged",
        merged_at="2026-09-01T09:00:00Z", closed_at="2026-09-01T09:00:00Z",
    )

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    assert proof.run_count == 0
    assert ("osac", 3) in fake_github.direct_reads


def test_old_pr_without_direct_confirmation_is_pending(prs_conn, fake_github):
    store_pr_row(
        prs_conn, 3, "merged",
        merged_at="2026-09-01T09:00:00Z", closed_at="2026-09-01T09:00:00Z",
    )

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is False
    assert proof.pending_count == 1
    assert proof.details["pending"][0]["item_key"] == "pr:osac:3"


def test_open_pr_without_direct_confirmation_is_pending(prs_conn, fake_github):
    store_pr_row(prs_conn, 2, "open", fetched_at=NOW_TEXT)

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is False
    assert proof.pending_count == 1
    assert proof.details["pending"][0]["item_key"] == "pr:osac:2"


def test_pr_verifier_reads_pr_events_from_prs_db_not_trends(conn, prs_conn, fake_github):
    # The row is in the wrong database. The verifier must not read it from
    # the trends connection it writes its proof to.
    store_prs(conn, [1])
    fake_github.pulls = {1: merged(1)}

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW, trends_conn=conn)

    assert proof.ok is False
    assert proof.pending_count == 1


def test_pr_verifier_writes_proof_and_watermark_to_trends(conn, prs_conn, fake_github):
    fake_github.pulls = {1: merged(1)}
    store_prs(prs_conn, [1])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW, trends_conn=conn)

    assert proof.ok is True
    mark = watermark(conn, "pull_requests")
    assert mark is not None
    assert mark["proof_ok"] == 1
    tables = {
        row[0] for row in prs_conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )
    }
    assert not any(name.startswith("coverage_") for name in tables)


def test_pr_verifier_without_trends_writes_nothing(prs_conn, fake_github):
    fake_github.pulls = {1: merged(1)}
    store_prs(prs_conn, [1])

    proof = audit.verify_pull_requests(prs_conn, fake_github, NOW)

    assert proof.ok is True
    tables = {
        row[0] for row in prs_conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        )
    }
    assert not any(name.startswith("coverage_") for name in tables)
