"""The independent coverage verifier (ci_observe_coverage_audit.py).

The verifier does not trust the ledger or the reconciler's derivation. It
reads the source registry and the real store tables itself, builds its own
CoverageItem list, and only advances a store's watermarks when every item
is resolved. A failed proof marks the watermark unverified and leaves the
last proved values untouched.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from coverage_helpers import (
    NOW,
    coverage_stores,
    insert_run_fetch,
    insert_suite_run,
    insert_test_run,
)
from helpers import FakeResponse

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


@pytest.fixture
def fake_github():
    return FakeGitHub()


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


def test_verifier_does_not_call_derive_item(conn, stores, monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("the verifier must not use the reconciler's derivation")

    monkeypatch.setattr(audit.coverage, "derive_item", forbidden)
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    assert audit.verify_store(conn, "test_results", NOW).ok is True
