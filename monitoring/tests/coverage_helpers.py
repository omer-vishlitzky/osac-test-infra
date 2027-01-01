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
import io
import json
import sqlite3
import sys
import zipfile
import zlib
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from helpers import FakeResponse

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"


def _load(name: str, filename: str):
    """Load one monitoring script under its own name, once per session."""
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS_DIR / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


coverage = _load("ci_observe_coverage", "ci_observe_coverage.py")
recover = _load("ci_observe_recover", "ci_observe_recover.py")
trends = _load("ci_observe_trends", "ci_observe_trends.py")
phases = _load("ci_observe_phases", "ci_observe_phases.py")

STORES = coverage.STORES
CoverageItem = coverage.CoverageItem
SourceRun = coverage.SourceRun
RecoveryContext = coverage.RecoveryContext
RECOVERERS = coverage.RECOVERERS
RecoveryReport = recover.RecoveryReport
CoverageGitHub = coverage.CoverageGitHub
GitHubBudget = coverage.GitHubBudget
GitHubRateLimited = coverage.GitHubRateLimited
GitHubRefused = coverage.GitHubRefused
ensure_schema = coverage.ensure_schema
upsert_item = coverage.upsert_item
items_for = coverage.items_for
watermarks_for = coverage.watermarks_for
compute_watermarks = coverage.compute_watermarks
status_document = coverage.status_document
status_document_for_path = coverage.status_document_for_path
prune_coverage = coverage.prune_coverage
source_runs = coverage.source_runs
ran_tests = coverage.ran_tests
derive_item = coverage.derive_item
sync_coverage = coverage.sync_coverage
reconcile = coverage.reconcile

NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
NOW_TEXT = "2027-01-01T12:00:00Z"

# The stored workflow name one suite's runs use. The coverage store reads
# suite_runs, and suite_runs rows carry the workflow name.
SUITE_WORKFLOWS = {
    "vmaas": "E2E VMaaS Full Install",
    "caas": "E2E CaaS Full Install",
    "bmaas": "E2E BMaaS Full Install",
    "it-fulfillment": "IT fulfillment (Tests)",
    "it-operator": "IT operator (Tests)",
    "it-bmf": "IT BMF (Tests)",
    "it-caas": "IT CaaS (Tests)",
}


def item(item_key, store, state, finished_at):
    """A run-kind ledger row; the suite and run id come from the key."""
    return CoverageItem(item_key=item_key, store=store, kind="run", repo="osac",
                        run_id=item_key.split(":")[2], suite="vmaas",
                        finished_at=finished_at, state=state,
                        updated_at=NOW_TEXT)


def source_run(**overrides):
    """One in-scope run as the source registry reports it."""
    values = {
        "repo": "osac",
        "run_id": "501",
        "suite": "vmaas",
        "finished_at": NOW_TEXT,
        "trigger": "scheduled",
        "workflow": SUITE_WORKFLOWS["vmaas"],
        "steps_json": json.dumps([{"name": "Run E2E tests", "duration_s": 60}]),
        "attempt": "1",
    }
    values.update(overrides)
    return SourceRun(**values)


def run(run_id=501, **overrides):
    """One run dict in the shape the recovery code consumes."""
    finished = NOW - timedelta(hours=1)
    values = {
        "run_id": str(run_id),
        "repo": "osac",
        "suite": "vmaas",
        "workflow": SUITE_WORKFLOWS["vmaas"],
        "trigger": "scheduled",
        "attempt": "1",
        "conclusion": "failure",
        "outcome": "failure",
        "failed_step": "Run E2E tests",
        "day": finished.strftime("%Y-%m-%d"),
        "created_at": finished - timedelta(hours=1),
        "finished_at": finished,
        "source_sha": "9f1c2ab37d54e6f0a1b2c3d4e5f60718293a4b5c",
        "pr": "",
        "url": f"https://github.com/osac-project/osac/actions/runs/{run_id}",
        "steps": [{"name": "Run E2E tests", "duration_s": 60}],
        "timeline_json": "",
    }
    values.update(overrides)
    return values


def capture(**overrides):
    """One E2E capture row, as the exporter's captures table holds it."""
    values = {
        "capture_id": "cap-501-vmaas",
        "run_id": "501",
        "run_attempt": "1",
        "suite": "vmaas",
        "workflow": SUITE_WORKFLOWS["vmaas"],
        "trace_id": "0123456789abcdef0123456789abcdef",
        "day": "2027-01-01",
        "created_at": NOW_TEXT,
        "capture_started_at": NOW_TEXT,
        "first_seen_at": NOW_TEXT,
        "last_seen_at": NOW_TEXT,
    }
    values.update(overrides)
    return values


@dataclass(frozen=True)
class Artifact:
    """The ArtifactRef fields recovery reads, without importing its module."""

    name: str
    run_id: str
    source: str = "run"
    repo: str = "osac"
    artifact_id: int = 0
    expired: bool = False
    size_in_bytes: int = 1024
    archive_download_url: str = ""


def artifact(name, run_id, source="run"):
    """One artifact inventory entry (a run's artifact or the private repo's)."""
    repo = "osac-ci-artifacts" if source == "private" else "osac"
    return Artifact(
        name=name,
        run_id=str(run_id),
        source=source,
        repo=repo,
        artifact_id=zlib.crc32(f"{name}:{run_id}:{source}".encode()),
        archive_download_url=f"https://artifacts.example/{name}.zip",
    )


def zip_with_junit(filename="junit.xml", test_name="test_example"):
    """A zip holding one JUnit file with one passing test case."""
    xml = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<testsuite name="vmaas" tests="1" failures="0">'
        f'<testcase classname="tests.test_smoke" name="{test_name}" time="1.25"/>'
        "</testsuite>"
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr(filename, xml)
    return buffer.getvalue()


def case(name):
    """One parsed JUnit case, in the shape store_cases writes."""
    return {
        "suite": "vmaas",
        "test_id": f"tests/test_smoke.py::{name}",
        "passed": True,
        "duration_s": 1.25,
        "suite_key": "vmaas",
        "message": "",
    }


def merged(number):
    """One closed, merged pull request in the pulls API shape."""
    return {
        "number": number,
        "state": "closed",
        "title": f"Merged pull request {number}",
        "user": {"login": "dev"},
        "author": "dev",
        "html_url": f"https://github.com/osac-project/osac/pull/{number}",
        "created_at": "2026-12-30T10:00:00Z",
        "updated_at": NOW_TEXT,
        "closed_at": "2027-01-01T10:00:00Z",
        "merged_at": "2027-01-01T10:00:00Z",
        "merged": True,
    }


def response(status, payload=None, **kwargs):
    """A fake requests answer with the status and JSON payload given."""
    return FakeResponse(status, payload, **kwargs)


def jobs_payload():
    """A GitHub jobs listing with one failed vmaas suite job."""
    return {
        "total_count": 1,
        "jobs": [
            {
                "id": 9001,
                "name": "e2e-vmaas-full-install",
                "status": "completed",
                "conclusion": "failure",
                "html_url": "https://github.com/osac-project/osac/actions/jobs/9001",
                "steps": [
                    {"name": "Run E2E tests", "conclusion": "failure", "number": 7},
                ],
            }
        ],
    }


def _steps_for(suite):
    if suite.startswith("it-"):
        return json.dumps([{"name": "Run integration tests", "duration_s": 60}])
    return json.dumps([{"name": "Run E2E tests", "duration_s": 60}])


def insert_suite_run(conn, run_id="501", suite="vmaas", workflow=None,
                     repo="osac", event="schedule", conclusion="success",
                     updated_at=NOW_TEXT, created_at=None, run_attempt=1,
                     steps_json=None, failed_step=""):
    """Insert one suite_runs row (the 90-day archive) and return it."""
    values = {
        "run_id": str(run_id),
        "repo": repo,
        "workflow": workflow or SUITE_WORKFLOWS[suite],
        "branch": "main",
        "pr_display": "",
        "status": "completed",
        "conclusion": conclusion,
        "event": event,
        "trigger": "",
        "duration_s": 3600,
        "created_at": created_at or updated_at,
        "updated_at": updated_at,
        "run_attempt": run_attempt,
        "failed_step": failed_step,
        "steps_json": steps_json if steps_json is not None else _steps_for(suite),
        "failure_reason": "",
        "head_sha": "",
        "url": f"https://github.com/osac-project/osac/actions/runs/{run_id}",
        "runner_name": "",
        "timeline_json": "",
    }
    columns = ", ".join(values)
    placeholders = ", ".join("?" for _ in values)
    conn.execute(
        f"INSERT INTO suite_runs ({columns}) VALUES ({placeholders})",
        tuple(values.values()),
    )
    conn.commit()
    return values


def coverage_stores(tmp_path, suite="vmaas"):
    """A trends.db with the coverage schema and one suite_runs row, plus an
    exporter.db with the jobs and captures tables.

    Returns (conn, exporter_db, trends_db). The suite argument picks the
    stored workflow name, so vmaas becomes "E2E VMaaS Full Install".
    """
    trends_db = Path(tmp_path) / "trends.db"
    conn = trends.open_trends_db(str(trends_db))
    ensure_schema(conn)
    insert_suite_run(conn, run_id="501", suite=suite)

    exporter_db = Path(tmp_path) / "exporter.db"
    exporter = sqlite3.connect(exporter_db)
    exporter.execute(
        "CREATE TABLE IF NOT EXISTS jobs ("
        " id INTEGER PRIMARY KEY, repo TEXT, workflow TEXT, display_name TEXT,"
        " category TEXT, branch TEXT, pr_url TEXT, pr_display TEXT, status TEXT,"
        " conclusion TEXT, event TEXT, trigger TEXT, duration_s INTEGER,"
        " duration TEXT, actor TEXT, url TEXT, created_at TEXT, updated_at TEXT,"
        " run_number INTEGER, run_attempt INTEGER, failed_step TEXT,"
        " steps_json TEXT, failure_reason TEXT, runner_name TEXT, head_sha TEXT,"
        " run_id TEXT, timeline_json TEXT)"
    )
    exporter.execute(
        "CREATE TABLE IF NOT EXISTS captures ("
        " capture_id TEXT PRIMARY KEY,"
        " run_id TEXT NOT NULL DEFAULT '',"
        " run_attempt TEXT NOT NULL DEFAULT '',"
        " suite TEXT NOT NULL DEFAULT '',"
        " pr TEXT NOT NULL DEFAULT '',"
        " workflow TEXT NOT NULL DEFAULT '',"
        " test_ref TEXT NOT NULL DEFAULT '',"
        " test_sha TEXT NOT NULL DEFAULT '',"
        " test_infra_ref TEXT NOT NULL DEFAULT '',"
        " test_infra_sha TEXT NOT NULL DEFAULT '',"
        " test_infra_workflow_sha TEXT NOT NULL DEFAULT '',"
        " test_suite TEXT NOT NULL DEFAULT '',"
        " test_filter TEXT NOT NULL DEFAULT '',"
        " test_marker TEXT NOT NULL DEFAULT '',"
        " session_trace_id TEXT NOT NULL DEFAULT '',"
        " identity_source TEXT NOT NULL DEFAULT 'none',"
        " capture_started_at TEXT,"
        " first_seen_at TEXT NOT NULL,"
        " last_seen_at TEXT NOT NULL)"
    )
    exporter.commit()
    exporter.close()
    return conn, exporter_db, trends_db


def pre_migration_suite_runs(conn, run_id="501"):
    """Replace suite_runs with a pre-migration table.

    The optional head_sha and pr_display columns are absent, as they are in
    an archive written before those fields existed.
    """
    conn.execute("DROP TABLE suite_runs")
    conn.execute(
        "CREATE TABLE suite_runs ("
        " run_id TEXT, repo TEXT, workflow TEXT, created_at TEXT, trigger TEXT)"
    )
    conn.execute(
        "INSERT INTO suite_runs (run_id, repo, workflow, created_at, trigger)"
        " VALUES (?, 'osac', ?, ?, 'scheduled')",
        (str(run_id), SUITE_WORKFLOWS["vmaas"], NOW_TEXT),
    )
    conn.commit()


def insert_run_fetch(conn, run_id, state="parsed", reason=""):
    """Insert one run_fetches row, creating the table when the test's
    in-memory ledger does not have the trends schema."""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS run_fetches ("
        " run_id INTEGER PRIMARY KEY,"
        " day TEXT NOT NULL,"
        " state TEXT NOT NULL,"
        " reason TEXT NOT NULL DEFAULT '',"
        " version INTEGER NOT NULL,"
        " checked_at TEXT NOT NULL,"
        " finished_at TEXT NOT NULL DEFAULT '',"
        " checked_version INTEGER)"
    )
    conn.execute(
        "INSERT OR REPLACE INTO run_fetches"
        " (run_id, day, state, reason, version, checked_at, finished_at, checked_version)"
        " VALUES (?, '2027-01-01', ?, ?, 1, ?, ?, 1)",
        (int(run_id), state, reason, NOW_TEXT, NOW_TEXT),
    )
    conn.commit()


def insert_test_run(conn, run_id, suite_key="vmaas", workflow=None,
                    test_id="tests/test_smoke.py::test_example"):
    """Insert one stored test row, creating test_runs when needed."""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS test_runs ("
        " day TEXT NOT NULL,"
        " repo TEXT NOT NULL,"
        " workflow TEXT NOT NULL,"
        " suite TEXT NOT NULL,"
        " test_id TEXT NOT NULL,"
        " source_sha TEXT NOT NULL,"
        " run_id INTEGER NOT NULL,"
        " created_at TEXT NOT NULL,"
        " duration_s REAL,"
        " passed INTEGER NOT NULL,"
        " suite_key TEXT,"
        " test_key TEXT,"
        " trigger TEXT,"
        " pr TEXT,"
        " message TEXT)"
    )
    conn.execute(
        "INSERT INTO test_runs (day, repo, workflow, suite, test_id, source_sha,"
        " run_id, created_at, duration_s, passed, suite_key, test_key, trigger, pr, message)"
        " VALUES ('2027-01-01', 'osac', ?, ?, ?, 'abc123', ?, ?, 1.25, 1, ?, ?,"
        " 'scheduled', '', '')",
        (workflow or SUITE_WORKFLOWS["vmaas"], suite_key, test_id, int(run_id),
         NOW_TEXT, suite_key, test_id),
    )
    conn.commit()
