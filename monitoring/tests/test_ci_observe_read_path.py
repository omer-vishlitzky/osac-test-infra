"""Acceptance tests for the ci-observe read path.

The live load harness is `ci_observe_read_path_test.py`, beside this file.
These tests talk to the real exporter handler over loopback and check the
rules a live host cannot prove: no outbound call on the registry indexes,
one Tempo search for four concurrent Capture views, a cache that outlives the
dashboard refresh, truncated counts, and the verdict matrix that must never
turn an exception into `not collected`.

The skip is keyed on the HTTP routes, not on a module name: once
workflow-exporter.py routes `/api/ci-observe/captures`, every test here runs
and a missing behaviour fails.
"""

from __future__ import annotations

import http.client
import importlib.util
import json
import re
import sqlite3
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qsl, urlparse

import pytest
from helpers import make_job

TESTS = Path(__file__).resolve().parent
MONITORING = TESTS.parent
SCRIPTS = MONITORING / "scripts"
EXPORTER = SCRIPTS / "workflow-exporter.py"
DASHBOARDS = MONITORING / "config" / "grafana" / "dashboards"
HOME_DASHBOARD = DASHBOARDS / "ci-observe-runs-home.json"

_spec = importlib.util.spec_from_file_location(
    "ci_observe_read_path_test", TESTS / "ci_observe_read_path_test.py"
)
harness = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
# The script uses dataclasses with postponed annotations, which look the
# module up in sys.modules while the class is built.
sys.modules[_spec.name] = harness
_spec.loader.exec_module(harness)

REGISTRY_ROUTES = (
    '"/api/ci-observe/captures"',
    '"/api/ci-observe/cohorts"',
    '"/api/ci-observe/capture"',
)
RUN_ID = 41310072671
CAPTURE = f"vmaas-main-{RUN_ID}-a1"
SYNTHETIC_CAPTURE = "vmaas-main-99999999999-a1"


def registry_is_routed() -> bool:
    """True when workflow-exporter.py serves the registry read endpoints."""
    text = EXPORTER.read_text()
    return all(route in text for route in REGISTRY_ROUTES)


requires_registry = pytest.mark.skipif(
    not registry_is_routed(),
    reason="the registry read path is not routed in workflow-exporter.py on this branch",
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def iso(minutes_ago: float) -> str:
    return (datetime.now(UTC) - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_job(run_id: int = RUN_ID, **overrides) -> dict:
    """A run-level E2E row: its url has no /job/ segment, which is what the
    run index lists."""
    row = make_job(
        id=run_id,
        workflow="E2E VMaaS Full Install",
        display_name="osac / E2E VMaaS Full Install",
        category="e2e",
        conclusion="success",
        created_at=iso(180),
        updated_at=iso(120),
        url=f"https://github.com/osac-project/osac/actions/runs/{run_id}",
    )
    row.update(overrides)
    return row


def dashboard_refresh_seconds() -> int:
    """The Start here refresh interval, which the capture cache must outlive.

    A cache shorter than the refresh makes every dashboard reload pay the
    cold path again, which is how the old Tempo lookup turned a 5-minute
    refresh into a 20-second wait.
    """
    text = json.loads(HOME_DASHBOARD.read_text())["refresh"]
    match = re.fullmatch(r"(\d+)([smh])", text)
    assert match, f"the dashboard refresh {text!r} is not a duration this test understands"
    return int(match.group(1)) * {"s": 1, "m": 60, "h": 3600}[match.group(2)]


def get_json(base_url: str, path: str, timeout: float = 10.0) -> tuple[int, dict | None]:
    """A loopback GET with http.client, not urllib: the no-outbound tests
    replace urllib.request.urlopen and must still be able to reach the
    handler under test."""
    parsed = urlparse(base_url)
    connection = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=timeout)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        body = response.read()
        return response.status, json.loads(body) if body else None
    finally:
        connection.close()


class FakeTempo:
    """Serves the two Tempo calls the Capture view may make: a tight-window
    search for the session trace id, and a trace fetch."""

    def __init__(self):
        self.searches: list[str] = []
        self.traces: list[str] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urlparse(self.path)
                if parsed.path == "/api/search" or parsed.path.startswith("/api/search/"):
                    query = dict(parse_qsl(parsed.query))
                    outer.searches.append(query.get("q", ""))
                    status, document = 200, {"traces": []}
                elif parsed.path.startswith("/api/traces/"):
                    outer.traces.append(parsed.path.rsplit("/", 1)[-1])
                    status, document = 200, {"batches": []}
                else:
                    status, document = 404, {"error": f"unknown path {parsed.path}"}
                body = json.dumps(document).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(
            target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
        )
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def searches_for(self, capture_id: str) -> int:
        return sum(1 for query in self.searches if capture_id in query)

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def api(wfe, exporter, monkeypatch):
    """The real handler on an empty exporter, on a loopback port."""
    monkeypatch.setattr(wfe.ExporterHandler, "exporter", exporter)
    server = ThreadingHTTPServer(("127.0.0.1", 0), wfe.ExporterHandler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


@pytest.fixture
def jobs(exporter):
    for offset in range(12):
        exporter._upsert_job(run_job(RUN_ID + offset))
    return exporter


def seed_source(exporter, wfe, rows: list[dict]) -> None:
    """Write capture_source rows straight into the exporter's DB.

    The endpoint reads the table; seeding it is the only way to test the
    verdict rule for a source that answered completely, partially or never.
    """
    connection = sqlite3.connect(wfe.DB_FILE)
    try:
        connection.execute(
            "CREATE TABLE IF NOT EXISTS capture_source ("
            "source TEXT PRIMARY KEY, coverage_from TEXT NOT NULL, last_ok_at TEXT,"
            "last_ok_count INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',"
            "last_error_at TEXT)"
        )
        for row in rows:
            connection.execute(
                "INSERT OR REPLACE INTO capture_source"
                " (source, coverage_from, last_ok_at, last_ok_count, last_error, last_error_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (
                    row["source"],
                    row.get("coverage_from", iso(60 * 24 * 20)),
                    row.get("last_ok_at"),
                    row.get("last_ok_count", 0),
                    row.get("last_error", ""),
                    row.get("last_error_at"),
                ),
            )
        connection.commit()
    finally:
        connection.close()


# ---------------------------------------------------------------------------
# Acceptance gate: the registry-backed endpoints
# ---------------------------------------------------------------------------
@requires_registry
def test_the_registry_indexes_make_no_outbound_call(api, monkeypatch, wfe):
    """The whole point of the registry: /runs, /captures and /cohorts read
    SQLite. Any outbound call there is the old Tempo path coming back."""
    def forbidden(*args, **kwargs):
        raise AssertionError("the read path made an outbound HTTP call")

    monkeypatch.setattr(urllib.request, "urlopen", forbidden)
    monkeypatch.setattr(wfe.requests, "get", forbidden)

    for path in ("/api/ci-observe/runs?days=7", "/api/ci-observe/captures?days=7",
                 "/api/ci-observe/cohorts?days=7", "/api/ci-observe/prs?days=7"):
        status, document = get_json(api, path)
        assert status == 200, path
        assert isinstance(document, dict), path


@requires_registry
def test_the_capture_view_searches_tempo_at_most_once_for_four_readers(api, exporter, jobs, monkeypatch):
    """Single-flight: four readers that arrive together share one search.
    Zero searches is also correct when the registry already holds the
    session trace id; more than one is the thundering herd the cache exists
    to prevent."""
    tempo = FakeTempo()
    # The view reads its URL at construction, so the env var set after the
    # exporter exists would not reach it. Point the live object at the fake.
    exporter._capture_view.tempo_url = tempo.url
    try:
        job = run_job(RUN_ID)
        job["run_id"] = str(RUN_ID)
        exporter._upsert_job(job)
        results = harness.load(
            f"{api}/api/ci-observe/capture?capture_id={CAPTURE}", readers=4, per_reader=1, timeout=15
        )
    finally:
        tempo.close()

    assert [result.status for result in results.results] == [200, 200, 200, 200]
    states = {result.document.get("state") for result in results.results if result.document}
    assert len(states) == 1, f"four readers saw different states: {states}"
    assert states <= harness.CAPTURE_VIEW_STATES
    # The fake returns no traces, so a cold load searches twice: the session
    # span, then the test-span fallback. Four readers share those two
    # searches; eight means the single flight is not working.
    assert tempo.searches_for(CAPTURE) == 2


@requires_registry
def test_the_capture_cache_outlives_the_dashboard_refresh():
    """The spec says a 10-minute cache; the dashboard reloads every 5
    minutes. A shorter cache makes every reload pay the cold path."""
    refresh = dashboard_refresh_seconds()
    pattern = r"^(\s*)([A-Z][A-Z0-9_]*)\s*=\s*([0-9*\s+]+)$"
    ttls = []
    for path in [EXPORTER, *sorted(SCRIPTS.glob("*.py"))]:
        text = path.read_text()
        in_capture_view = "not_indexed" in text
        for match in re.finditer(pattern, text, re.M):
            name = match.group(2)
            if "CACHE_TTL" not in name:
                continue
            if not in_capture_view and "CAPTURE" not in name:
                continue
            seconds = 1
            for factor in match.group(3).split("*"):
                seconds *= int(factor.strip())
            ttls.append((path.name, name, seconds))

    assert ttls, "no capture view cache TTL found in the ci-observe scripts"
    for filename, name, seconds in ttls:
        if "NEGATIVE" in name or "INCOMPLETE" in name:
            # These hold a document that is expected to change: a missing,
            # busy, transient or in-progress capture. They are not the final
            # document cache under test, and must stay short.
            assert seconds <= 60, f"{filename}:{name}={seconds}s is not a short TTL"
            continue
        assert seconds >= refresh, f"{filename}:{name}={seconds}s is shorter than the {refresh}s refresh"
    assert max(seconds for _, _, seconds in ttls) >= 600, (
        f"no cache TTL reaches the spec's 10 minutes: {ttls}"
    )


@requires_registry
def test_the_run_index_reports_both_counts(jobs, api):
    status, document = get_json(api, "/api/ci-observe/runs?days=7&limit=5")

    assert status == 200
    checks = {check.name: check for check in harness.check_index("runs", document, 5)}
    assert checks["runs/limit"].ok is True
    assert checks["runs/truncated"].ok is True
    assert len(document["runs"]) == 5

    status, whole = get_json(api, "/api/ci-observe/runs?days=7&limit=2000")
    assert status == 200
    assert whole["truncated"] is False
    assert len(whole["runs"]) == 12


@requires_registry
def test_the_runs_document_carries_the_registry_block(jobs, api):
    status, document = get_json(api, "/api/ci-observe/runs?days=7")

    assert status == 200
    checks = harness.check_shape("runs", document)
    assert all(check.ok is True for check in checks), [check.render() for check in checks]
    assert harness.normalize_sources(document), "the source block has no per-source rows"


@requires_registry
@pytest.mark.parametrize(
    ("source_rows", "run_overrides", "expected"),
    [
        # No source has ever answered.
        ([], {}, "unknown"),
        # A source row exists but has no complete answer yet.
        ([{"source": "loki", "last_ok_at": None}], {}, "unknown"),
        # The run finished after the last complete discovery.
        (
            [{"source": "loki", "last_ok_at": iso(60), "last_ok_count": 212}],
            {"updated_at": iso(30)},
            "unknown",
        ),
        # The run just ended; telemetry may still arrive.
        (
            [{"source": "loki", "last_ok_at": iso(1), "last_ok_count": 212}],
            {"updated_at": iso(5)},
            "unknown",
        ),
        # The run is not finished, so nothing can be missing.
        (
            [{"source": "loki", "last_ok_at": iso(1), "last_ok_count": 212}],
            {"status": "in_progress", "conclusion": "", "updated_at": iso(120)},
            "unknown",
        ),
        # The run predates capture coverage.
        (
            [{"source": "loki", "last_ok_at": iso(5), "last_ok_count": 212,
              "coverage_from": iso(60 * 24)}],
            {"created_at": iso(60 * 24 * 3), "updated_at": iso(60 * 24 * 3 - 60)},
            "unknown",
        ),
        # Every rule passes: the capture is really absent. The registry
        # requires every source that covers the window, not just one.
        (
            [
                {"source": "prometheus", "last_ok_at": iso(5), "last_ok_count": 217,
                 "coverage_from": iso(60 * 24 * 20)},
                {"source": "loki", "last_ok_at": iso(5), "last_ok_count": 212,
                 "coverage_from": iso(60 * 24 * 20)},
                {"source": "info", "last_ok_at": iso(5), "last_ok_count": 217,
                 "coverage_from": iso(60 * 24 * 20)},
            ],
            {"updated_at": iso(120)},
            "not collected",
        ),
    ],
)
def test_the_verdict_matrix_never_turns_an_incomplete_source_into_not_collected(
    exporter, wfe, api, source_rows, run_overrides, expected
):
    exporter._upsert_job(run_job(**run_overrides))
    seed_source(exporter, wfe, source_rows)

    status, document = get_json(api, "/api/ci-observe/runs?days=7")

    assert status == 200
    rows = [row for row in document["runs"] if row["id"] == str(RUN_ID)]
    assert len(rows) == 1, document.get("notes")
    assert rows[0]["capture_state"] == expected


@requires_registry
def test_an_exception_path_never_produces_not_collected(api, exporter, wfe):
    """A source that recorded an error and never a complete answer leaves
    every run unknown. This is the failure the old endpoint produced as
    `not collected` for 9-11 runs."""
    exporter._upsert_job(run_job())
    seed_source(
        exporter,
        wfe,
        [{"source": "loki", "last_ok_at": None, "last_error": "connection refused",
          "last_error_at": iso(1)}],
    )

    status, document = get_json(api, "/api/ci-observe/runs?days=7")

    assert status == 200
    assert all(row["capture_state"] != harness.NOT_COLLECTED for row in document["runs"])
    assert harness.normalize_sources(document)


@requires_registry
def test_a_synthetic_capture_is_never_not_collected_and_answers_fast(api, exporter):
    exporter._capture_view.tempo_url = "http://127.0.0.1:1"

    started = time.monotonic()
    status, document = get_json(api, f"/api/ci-observe/capture?capture_id={SYNTHETIC_CAPTURE}")
    elapsed = time.monotonic() - started

    assert status == 200
    assert document.get("state") in harness.CAPTURE_VIEW_STATES
    assert document.get("state") != harness.NOT_COLLECTED
    assert document.get("notes")
    assert elapsed <= harness.BUDGETS["capture"][0], (
        f"{elapsed:.3f}s exceeds the cold Capture budget "
        f"{harness.BUDGETS['capture'][0]:.3f}s; a dead source must answer, not hang"
    )


@requires_registry
def test_four_readers_of_the_registry_indexes_get_no_429(api):
    for path in ("/api/ci-observe/runs?days=7&limit=200",
                 "/api/ci-observe/captures?days=7&limit=200"):
        samples = harness.load(f"{api}{path}", readers=4, per_reader=2, timeout=10)
        assert all(check.ok is True for check in harness.check_clean(path, samples)), (
            [check.render() for check in harness.check_clean(path, samples)]
        )
