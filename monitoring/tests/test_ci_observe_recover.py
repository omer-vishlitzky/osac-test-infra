"""Recovery of missing CI Observe test results.

The normal reader knows today's artifact names. Recovery is the second path:
it inventories every artifact of a run, then the private artifact repository,
so an old or unexpectedly named bundle is still read. A missing source is a
terminal fact with a reason; an unreadable one is never stored as zero tests.
"""

from __future__ import annotations

import importlib.util
import io
import sqlite3
import sys
import zipfile
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

from coverage_helpers import (
    NOW,
    NOW_TEXT,
    SUITE_WORKFLOWS,
    CoverageItem,
    artifact,
    capture,
    case,
    coverage,
    coverage_stores,
    derive_item,
    insert_suite_run,
    pre_migration_suite_runs,
    run,
    source_run,
    trends,
    zip_with_junit,
)
from helpers import FakeResponse

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name: str):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="session")
def recover():
    return _load("ci_observe_recover")


logs = _load("ci_observe_logs")


@pytest.fixture
def conn(tmp_path):
    connection, _, _ = coverage_stores(tmp_path)
    yield connection
    connection.close()


class FakeArtifacts:
    """The run and private artifact inventories, plus their downloads."""

    def __init__(self):
        self.refs = []
        self.zips = {}
        self.run_calls = []
        self.private_calls = 0
        self.downloads = []

    def run_artifacts(self, repo, run_id):
        self.run_calls.append((repo, str(run_id)))
        return [
            ref for ref in self.refs
            if ref.source == "run" and ref.repo == repo and str(ref.run_id) == str(run_id)
        ]

    def private_artifacts(self):
        self.private_calls += 1
        return [ref for ref in self.refs if ref.source == "private"]

    def download(self, ref):
        self.downloads.append(ref)
        # A test that cares about the bytes sets them. The rest get one
        # passing JUnit case, the common shape of a readable bundle.
        return self.zips.get(ref.name, zip_with_junit())


class FakeFetcher:
    """The expected-name lookup that runs before the inventory."""

    def __init__(self):
        self.calls = []
        self.cases = None
        self.reason = "no expected artifact"
        self.error = None

    def fetch(self, run):
        self.calls.append(run)
        if self.error is not None:
            raise self.error
        return self.cases, self.reason


@pytest.fixture
def fake_artifacts():
    return FakeArtifacts()


class FakeTempo:
    """The trace read of one recovery pass; `error` names its failure."""

    def __init__(self):
        self.error = None
        self.reads = []

    def read_trace(self, trace_id):
        self.reads.append(trace_id)
        if self.error == "too_large":
            raise recover_module().TempoTooLarge("the trace answer is too large")
        if self.error == "missing":
            raise recover_module().TempoMissing("HTTP 404: trace not found")
        if self.error == "busy":
            raise recover_module().TempoBusy("HTTP 429")
        if self.error:
            raise recover_module().TempoError(self.error)
        return {"batches": []}


def recover_module():
    return _load("ci_observe_recover")


@pytest.fixture
def fake_tempo():
    return FakeTempo()


@pytest.fixture
def fake_fetcher():
    return FakeFetcher()


class FakePRs:
    """The pull-request backfill entry point recovery calls."""

    def __init__(self):
        self.calls = []
        self.summary = {
            "prs_stored": 2,
            "prs_skipped": 1,
            "prs_failed": 0,
            "listing_complete": True,
            "stopped_early": "",
        }

    def backfill(self, days=90, force=False, limit=None, now=None, mode="auto"):
        self.calls.append(("backfill", days, mode))
        if isinstance(self.summary, dict):
            return dict(self.summary)
        return self.summary


@pytest.fixture
def fake_prs():
    return FakePRs()


def test_full_pr_recovery_uses_the_whole_window(conn, fake_prs):
    report = recover_module().recover_pull_requests(conn, fake_prs, days=90, now=NOW)
    assert fake_prs.calls == [("backfill", 90, "full")]
    assert report.store == "pull_requests"


def test_pr_recovery_dry_run_does_not_backfill(conn, fake_prs):
    report = recover_module().recover_pull_requests(
        conn, fake_prs, days=90, now=NOW, dry_run=True
    )
    assert fake_prs.calls == []
    assert report.store == "pull_requests"


def test_pr_recovery_rejects_a_non_dict_summary(conn, fake_prs):
    fake_prs.summary = None

    with pytest.raises(TypeError, match="summary"):
        recover_module().recover_pull_requests(conn, fake_prs, days=90, now=NOW)


def test_pr_recovery_rejects_missing_summary_fields(conn, fake_prs):
    fake_prs.summary = {"prs_stored": 1}

    with pytest.raises(ValueError, match="prs_failed"):
        recover_module().recover_pull_requests(conn, fake_prs, days=90, now=NOW)


def test_failed_prs_stay_pending(conn, fake_prs):
    fake_prs.summary = {
        "prs_stored": 1,
        "prs_failed": 2,
        "listing_complete": True,
    }

    report = recover_module().recover_pull_requests(conn, fake_prs, days=90, now=NOW)

    assert report.recovered == 1
    assert report.attempted == 3
    assert report.pending == 2


def test_partial_pr_listing_stays_pending(conn, fake_prs):
    fake_prs.summary = {
        "prs_stored": 1,
        "prs_failed": 0,
        "listing_complete": False,
        "stopped_early": "rate limited",
    }

    report = recover_module().recover_pull_requests(conn, fake_prs, days=90, now=NOW)

    assert report.recovered == 1
    assert report.pending == 1


def _test_runs_for(conn, run_id):
    return [
        dict(row) for row in conn.execute(
            "SELECT * FROM test_runs WHERE run_id = ?", (int(run_id),)
        )
    ]


def _test_runs(conn):
    return [dict(row) for row in conn.execute("SELECT * FROM test_runs")]


def test_unexpected_artifact_name_is_recovered(conn, fake_artifacts, fake_fetcher, recover):
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]
    fake_artifacts.zips["custom-junit.zip"] = zip_with_junit()

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert _test_runs_for(conn, 501)


def test_expired_candidate_does_not_discard_readable_cases(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_artifacts.refs = [
        replace(artifact("expired.zip", run_id=501), expired=True),
        artifact("custom-junit.zip", run_id=501),
    ]
    fake_artifacts.zips["custom-junit.zip"] = zip_with_junit()

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert report.terminal == 0
    assert _test_runs_for(conn, 501)
    fetch = conn.execute(
        "SELECT state FROM run_fetches WHERE run_id = 501"
    ).fetchone()
    assert fetch["state"] == "parsed"


def test_source_registry_runs_are_recovered(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]

    report = recover.recover_test_results(
        conn, [source_run()], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert _test_runs_for(conn, 501)


def test_source_registry_reads_pre_migration_suite_runs(
    conn, fake_artifacts, fake_fetcher, recover
):
    pre_migration_suite_runs(conn)
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]

    report = recover.recover_test_results(
        conn, [source_run()], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert _test_runs_for(conn, 501)


def test_one_runs_suite_entries_are_merged(
    conn, fake_artifacts, recover
):
    class SuitesFetcher:
        def __init__(self):
            self.suites = None

        def fetch(self, run):
            self.suites = run.get("suites")
            return [case("expected")], None

    fetcher = SuitesFetcher()
    runs = [
        source_run(suite="vmaas"),
        source_run(suite="caas", workflow="E2E CaaS Full Install"),
    ]

    report = recover.recover_test_results(
        conn, runs, fake_artifacts, NOW, fetcher=fetcher
    )

    assert report.recovered == 1
    assert set(fetcher.suites) == {"vmaas", "caas"}


def test_private_repo_artifact_is_recovered(conn, fake_artifacts, fake_fetcher, recover):
    fake_artifacts.refs = [
        artifact("osac-logs-full-install-501", run_id=501, source="private")
    ]

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert _test_runs_for(conn, 501)


def test_private_inventory_only_uses_this_runs_names(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_artifacts.refs = [
        artifact("osac-logs-full-install-501", run_id=501, source="private"),
        artifact("osac-logs-full-install-502", run_id=502, source="private"),
    ]

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert [ref.name for ref in fake_artifacts.downloads] == [
        "osac-logs-full-install-501"
    ]


def test_missing_artifact_is_terminal_with_reason(
    conn, fake_artifacts, fake_fetcher, recover
):
    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.terminal == 1
    assert "no artifact" in report.details["501"]
    fetch = conn.execute(
        "SELECT state, reason FROM run_fetches WHERE run_id = 501"
    ).fetchone()
    assert fetch["state"] == "no_data"
    assert "no artifact" in fetch["reason"]


def test_unreadable_artifact_is_pending_not_zero_tests(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]
    fake_artifacts.zips["custom-junit.zip"] = None

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.pending == 1
    assert report.recovered == 0
    assert report.terminal == 0
    assert _test_runs_for(conn, 501) == []
    assert conn.execute(
        "SELECT COUNT(*) FROM run_fetches WHERE run_id = 501"
    ).fetchone()[0] == 0


def test_expected_artifact_hit_skips_the_inventory(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_fetcher.cases = [case("expected")]

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert fake_artifacts.run_calls == []
    assert fake_artifacts.private_calls == 0
    assert _test_runs_for(conn, 501)


def test_dry_run_reports_without_writing(conn, fake_artifacts, fake_fetcher, recover):
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, dry_run=True, fetcher=fake_fetcher
    )

    assert report.recovered == 1
    assert _test_runs(conn) == []
    assert conn.execute("SELECT COUNT(*) FROM run_fetches").fetchone()[0] == 0


def test_low_github_budget_leaves_the_run_pending(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_fetcher.budget = recover.GitHubBudget(reserve=10)
    fake_fetcher.budget.remaining = 5

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.pending == 1
    assert report.attempted == 1
    assert fake_fetcher.calls == []
    assert fake_artifacts.run_calls == []
    assert "below" in report.details["501"]


def test_budget_at_reserve_stops_recovery_calls(
    conn, fake_artifacts, fake_fetcher, recover
):
    fake_fetcher.budget = recover.GitHubBudget(reserve=10)
    fake_fetcher.budget.remaining = 10

    report = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )

    assert report.pending == 1
    assert fake_fetcher.calls == []
    assert fake_artifacts.run_calls == []


def test_client_at_reserve_makes_no_request(monkeypatch, recover):
    calls = []

    def get(url, headers=None, timeout=None):
        calls.append(url)
        return FakeResponse(200, {"artifacts": []})

    monkeypatch.setattr(recover.requests, "get", get)
    client = recover.ArtifactClient(token="token", reserve=10)
    client.budget.remaining = 10

    with pytest.raises(recover.GitHubRateLimited):
        client.run_artifacts("osac", "501")

    assert calls == []


def test_private_inventory_paginates_once_and_caches(monkeypatch, recover):
    pages = [
        FakeResponse(
            200,
            {"total_count": 2, "artifacts": [{
                "id": 1,
                "name": "osac-logs-full-install-501",
                "expired": False,
                "size_in_bytes": 10,
                "archive_download_url": "https://artifacts.example/1.zip",
            }]},
            next_url="https://api.github.com/repos/osac-project/osac-ci-artifacts/actions/artifacts?page=2",
        ),
        FakeResponse(
            200,
            {"total_count": 2, "artifacts": [{
                "id": 2,
                "name": "osac-logs-full-install-502",
                "expired": False,
                "size_in_bytes": 10,
                "archive_download_url": "https://artifacts.example/2.zip",
            }]},
        ),
    ]
    calls = []

    def get(url, headers=None, timeout=None):
        calls.append(url)
        return pages.pop(0)

    monkeypatch.setattr(recover.requests, "get", get)
    client = recover.ArtifactClient(token="token", reserve=0)

    first = client.private_artifacts()
    second = client.private_artifacts()

    assert [ref.name for ref in first] == [
        "osac-logs-full-install-501",
        "osac-logs-full-install-502",
    ]
    assert second == first
    assert len(calls) == 2


def test_private_inventory_404_is_a_refusal_not_an_empty_listing(
    monkeypatch, recover
):
    monkeypatch.setattr(
        recover.requests,
        "get",
        lambda *args, **kwargs: FakeResponse(404, text="not found"),
    )
    client = recover.ArtifactClient(token="token", reserve=0)

    with pytest.raises(recover.GitHubRefused):
        client.private_artifacts()


def test_store_cases_keeps_other_runs_rows(conn):
    trends.store_cases(conn, run(501), cases=[case("a")], now=NOW)
    trends.store_cases(conn, run(502), cases=[case("b")], now=NOW)

    assert {row["run_id"] for row in _test_runs(conn)} == {501, 502}


def test_span_recovery_marks_too_large_terminal(conn, fake_tempo):
    fake_tempo.error = "too_large"
    report = recover_module().recover_spans(conn, [capture()], fake_tempo, NOW)
    assert report.terminal == 1
    row = conn.execute(
        "SELECT state, complete FROM span_runs WHERE capture_id = 'cap-501-vmaas'"
    ).fetchone()
    assert tuple(row) == ("too_large", 1)


def test_log_recovery_marks_unavailable_terminal(conn, fake_artifacts):
    fake_artifacts.refs = []
    old = run(501, finished_at=NOW - timedelta(hours=logs.MISSING_RETRY_HOURS + 1))
    report = recover_module().recover_logs(conn, [old], fake_artifacts, NOW)
    assert report.terminal == 1
    row = conn.execute(
        "SELECT state, reason FROM artifact_logs WHERE run_id = '501' AND suite = 'vmaas'"
    ).fetchone()
    assert row["state"] == "unavailable"
    assert "no osac-logs-full-install-501 artifact" in row["reason"]


def test_young_log_gap_stays_pending(conn, fake_artifacts):
    fake_artifacts.refs = []
    report = recover_module().recover_logs(conn, [run(501)], fake_artifacts, NOW)
    assert report.pending == 1
    assert report.terminal == 0
    row = conn.execute(
        "SELECT state FROM artifact_logs WHERE run_id = '501' AND suite = 'vmaas'"
    ).fetchone()
    assert row["state"] == "missing"


def test_unfinished_log_run_is_skipped(conn, fake_artifacts):
    fake_artifacts.refs = []
    report = recover_module().recover_logs(
        conn, [run(501, finished_at=NOW + timedelta(hours=1))], fake_artifacts, NOW
    )
    assert report.attempted == 0
    assert report.pending == 0
    assert report.terminal == 0
    tables = {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert "artifact_logs" not in tables or conn.execute(
        "SELECT COUNT(*) FROM artifact_logs").fetchone()[0] == 0


def test_log_recovery_empty_bundle_is_terminal(conn, fake_artifacts):
    ref = artifact("osac-logs-full-install-501", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = _zip_of({"junit.xml": "<testsuite/>"})

    report = recover_module().recover_logs(conn, [run(501)], fake_artifacts, NOW)

    assert report.recovered == 0
    assert report.terminal == 1
    row = conn.execute(
        "SELECT state, reason FROM artifact_logs WHERE run_id = '501' AND suite = 'vmaas'"
    ).fetchone()
    assert row["state"] == "unavailable"
    assert "no readable log file" in row["reason"]


def _zip_of(files):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for path, text in files.items():
            archive.writestr(path, text)
    return buffer.getvalue()


def test_log_recovery_indexes_a_bundle(conn, fake_artifacts):
    ref = artifact("osac-logs-full-install-501", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = _zip_of({
        "aap-jobs/install.log": "2027-01-01T11:00:00Z fatal: cert-manager cannot get lease\n",
    })

    report = recover_module().recover_logs(conn, [run(501)], fake_artifacts, NOW)

    assert report.recovered == 1
    row = conn.execute(
        "SELECT state, attempt, error_lines FROM artifact_logs"
        " WHERE run_id = '501' AND suite = 'vmaas'"
    ).fetchone()
    assert tuple(row) == ("indexed", "1", 1)
    assert conn.execute(
        "SELECT COUNT(*) FROM artifact_log_signatures WHERE run_id = '501'"
    ).fetchone()[0] == 1


def test_log_recovery_reads_a_source_registry_run(conn, fake_artifacts):
    """A SourceRun's stored timestamps are text; read_bundle needs dates."""
    ref = artifact("osac-logs-full-install-501", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = _zip_of({
        "aap-jobs/install.log": "2027-01-01T11:00:00Z fatal: cert-manager cannot get lease\n",
    })

    report = recover_module().recover_logs(conn, [source_run()], fake_artifacts, NOW)

    assert report.recovered == 1


JOB_LOG = "\n".join([
    "2027-01-01T11:00:00.0000000Z ##[group]Run make build-images",
    "2027-01-01T11:00:01.0000000Z ##[endgroup]",
    "2027-01-01T11:00:02.0000000Z internal/kafka/kafka_tool.go:26:2: no required module"
    " provides package github.com/magiconair/properties; to add it:",
    "2027-01-01T11:00:03.0000000Z ##[error]Process completed with exit code 1.",
])


class FakeJobs:
    """The failed suite-leg job and its log, at the run's attempt."""

    def __init__(self, log=JOB_LOG):
        self.log = log
        self.list_calls = []
        self.fetch_calls = []
        self.failed_steps = []

    def list_suite_jobs(self, run):
        self.list_calls.append((run["run_id"], run["attempt"]))
        self.failed_steps.append(run.get("failed_step"))
        return [{
            "id": 9001,
            "name": "vmaas / e2e-vmaas-full-install / e2e",
            "conclusion": "failure",
            "html_url": "https://github.com/osac-project/osac/actions/jobs/9001",
            "steps": [{"number": 7, "name": "Build images", "conclusion": "failure"}],
        }], True

    def fetch_job_log(self, job, run):
        self.fetch_calls.append((job["id"], run["attempt"]))
        return self.log, True


def test_root_cause_recovery_writes_the_runs_own_attempt(conn):
    jobs = FakeJobs()
    report = recover_module().recover_root_causes(
        conn, [run(501, attempt="2")], jobs, NOW
    )
    assert report.recovered == 1
    row = conn.execute(
        "SELECT attempt, rc_id FROM run_root_causes WHERE run_id = '501'"
    ).fetchone()
    assert row["attempt"] == "2"
    assert jobs.list_calls == [("501", "2")]
    assert jobs.fetch_calls == [(9001, "2")]


def test_root_cause_recovery_leaves_a_refused_lane_pending(conn):
    class RefusedJobs(FakeJobs):
        def list_suite_jobs(self, run):
            raise recover_module().GitHubRefused("the run's job listing answered HTTP 502")

    report = recover_module().recover_root_causes(conn, [run(501)], RefusedJobs(), NOW)

    assert report.pending == 1
    assert report.terminal == 0
    tables = {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert "run_root_causes" not in tables or conn.execute(
        "SELECT COUNT(*) FROM run_root_causes").fetchone()[0] == 0


def test_root_cause_recovery_marks_a_missing_log_terminal(conn):
    class GoneJobs(FakeJobs):
        def fetch_job_log(self, job, run):
            raise recover_module().JobLogUnavailable("the job log read answered HTTP 404")

    report = recover_module().recover_root_causes(conn, [run(501)], GoneJobs(), NOW)

    assert report.terminal == 1
    marker = conn.execute(
        "SELECT outcome FROM rc_lane_markers WHERE run_id = '501' AND attempt = '1'"
    ).fetchone()
    assert marker["outcome"] == "log_unavailable"


def test_root_cause_recovery_dry_run_writes_nothing(conn):
    before = {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    report = recover_module().recover_root_causes(
        conn, [run(501)], FakeJobs(), NOW, dry_run=True
    )
    after = {
        row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert report.recovered == 1
    assert after == before


def test_root_cause_recovery_reads_its_own_suites_archive_row(conn):
    """A run id can hold several suites; a failed suite must not borrow a
    sibling suite's success or failed step."""
    insert_suite_run(conn, run_id="501", suite="vmaas", conclusion="success",
                     failed_step="", run_attempt=1)
    insert_suite_run(conn, run_id="501", suite="caas", conclusion="failure",
                     failed_step="caas install step", run_attempt=1)
    jobs = FakeJobs()
    caas = source_run(suite="caas", workflow=SUITE_WORKFLOWS["caas"], attempt="1")

    report = recover_module().recover_root_causes(conn, [caas], jobs, NOW)

    assert report.recovered == 1
    assert jobs.list_calls == [("501", "1")]
    assert jobs.failed_steps == ["caas install step"]


def test_root_cause_recovery_stops_at_the_reserve(conn):
    jobs = FakeJobs()
    jobs.budget = recover_module().GitHubBudget(reserve=10)
    jobs.budget.remaining = 10

    report = recover_module().recover_root_causes(conn, [run(501)], jobs, NOW)

    assert report.pending == 1
    assert jobs.list_calls == []


def test_root_cause_recovery_checks_the_reserve_before_the_log_fetch(conn):
    class ReserveAfterListing(FakeJobs):
        def list_suite_jobs(self, run):
            self.budget.remaining = 10
            return super().list_suite_jobs(run)

    jobs = ReserveAfterListing()
    jobs.budget = recover_module().GitHubBudget(reserve=10)
    jobs.budget.remaining = 11

    report = recover_module().recover_root_causes(conn, [run(501)], jobs, NOW)

    assert report.pending == 1
    assert jobs.list_calls == [("501", "1")]
    assert jobs.fetch_calls == []


def test_span_recovery_resolves_a_ledger_item_from_the_exporter(tmp_path, fake_tempo):
    conn, exporter_db, _ = coverage_stores(tmp_path)
    trace_id = "fedcba9876543210fedcba9876543210"
    with sqlite3.connect(exporter_db) as exporter:
        exporter.execute(
            "INSERT INTO captures (capture_id, run_id, run_attempt, suite,"
            " session_trace_id, capture_started_at, first_seen_at, last_seen_at)"
            " VALUES ('cap-501-vmaas-a2', '501', '2', 'vmaas', ?, ?, ?, ?)",
            (trace_id, NOW_TEXT, NOW_TEXT, NOW_TEXT),
        )
        exporter.commit()
    item = CoverageItem(
        item_key="run:osac:501:vmaas", store="spans", kind="run", repo="osac",
        run_id="501", suite="vmaas", finished_at=NOW_TEXT, state="pending",
        updated_at=NOW_TEXT,
    )
    fake_tempo.error = "too_large"

    report = recover_module().recover_spans(
        conn, [item], fake_tempo, NOW, exporter_db=str(exporter_db)
    )

    assert report.terminal == 1
    assert fake_tempo.reads == [trace_id]
    row = conn.execute(
        "SELECT run_attempt, trace_id, state FROM span_runs"
        " WHERE capture_id = 'cap-501-vmaas-a2'"
    ).fetchone()
    assert tuple(row) == (2, trace_id, "too_large")
    conn.close()


def test_span_recovery_no_session_is_not_complete(conn, fake_tempo):
    finished = NOW - timedelta(days=3)
    old = capture(
        created_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        capture_started_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        first_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        last_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        day=finished.strftime("%Y-%m-%d"),
    )
    report = recover_module().recover_spans(conn, [old], fake_tempo, NOW)
    assert report.recovered == 0
    assert report.pending == 1
    row = conn.execute(
        "SELECT state, complete FROM span_runs WHERE capture_id = 'cap-501-vmaas'"
    ).fetchone()
    assert tuple(row) == ("no_session", 1)


def test_span_recovery_no_session_after_retention_is_terminal(conn, fake_tempo):
    finished = NOW - timedelta(days=31)
    old = capture(
        capture_id="cap-old",
        created_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        capture_started_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        first_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        last_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        day=finished.strftime("%Y-%m-%d"),
    )
    report = recover_module().recover_spans(conn, [old], fake_tempo, NOW)
    assert report.terminal == 1
    assert report.recovered == 0


def test_a_non_ok_span_row_ages_to_terminal_after_retention(conn, fake_tempo):
    """The row recovery writes inside retention must not pin the ledger
    at pending after Tempo drops the trace."""
    finished = NOW - timedelta(days=3)
    recent = capture(
        created_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        capture_started_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        first_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        last_seen_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"),
        day=finished.strftime("%Y-%m-%d"),
    )
    assert recover_module().recover_spans(conn, [recent], fake_tempo, NOW).pending == 1
    stored = conn.execute(
        "SELECT state, complete FROM span_runs WHERE capture_id = 'cap-501-vmaas'"
    ).fetchone()
    assert tuple(stored) == ("no_session", 1)

    later = NOW + timedelta(days=28)
    aged = source_run(finished_at=finished.strftime("%Y-%m-%dT%H:%M:%SZ"))
    assert coverage._derive_item(conn, aged, "spans", later).state == "terminal"


def test_span_recovery_missing_inside_retention_is_pending(conn, fake_tempo):
    fake_tempo.error = "missing"
    report = recover_module().recover_spans(conn, [capture()], fake_tempo, NOW)
    assert report.pending == 1
    assert report.terminal == 0


def test_span_recovery_missing_after_retention_is_terminal(conn, fake_tempo):
    fake_tempo.error = "missing"
    old = capture(
        created_at="2026-11-01T12:00:00Z",
        capture_started_at="2026-11-01T12:00:00Z",
        first_seen_at="2026-11-01T12:00:00Z",
        last_seen_at="2026-11-01T12:00:00Z",
        day="2026-11-01",
    )
    report = recover_module().recover_spans(conn, [old], fake_tempo, NOW)
    assert report.terminal == 1


def test_log_recovery_refused_inventory_is_pending(conn):
    class RefusedArtifacts:
        def run_artifacts(self, repo, run_id):
            raise recover_module().GitHubRefused("the artifact listing answered HTTP 502")

        def private_artifacts(self):
            raise recover_module().GitHubRefused("the artifact listing answered HTTP 502")

    report = recover_module().recover_logs(conn, [run(501)], RefusedArtifacts(), NOW)

    assert report.pending == 1
    assert report.terminal == 0


def test_recovery_uses_exporter_job_metadata_when_the_archive_lags(
    tmp_path, fake_artifacts, fake_fetcher, recover
):
    conn, exporter_db, _ = coverage_stores(tmp_path)
    conn.execute("DELETE FROM suite_runs")
    conn.commit()
    exporter = sqlite3.connect(exporter_db)
    exporter.execute(
        "INSERT INTO jobs (id, repo, workflow, category, run_id, run_attempt,"
        " updated_at, created_at, event, trigger, steps_json, status, conclusion,"
        " failed_step, head_sha, timeline_json)"
        " VALUES (9001, 'osac', 'E2E VMaaS Full Install', 'e2e', '501', 1,"
        " '2027-01-01T11:00:00Z', '2027-01-01T09:00:00Z', 'schedule',"
        " 'scheduled', '[{\"name\": \"Run E2E tests\"}]', 'completed',"
        " 'failure', 'e2e → Install OSAC', 'deadbeef', '')"
    )
    exporter.commit()
    exporter.close()
    item = CoverageItem(
        item_key="run:osac:501:vmaas", store="test_results", kind="run",
        repo="osac", run_id="501", suite="vmaas",
        finished_at="2027-01-01T11:00:00Z", state="pending",
        updated_at=NOW_TEXT,
    )
    ref = artifact("osac-logs-full-install-501", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = zip_with_junit()

    report = recover.recover_test_results(
        conn, [item], fake_artifacts, NOW,
        fetcher=fake_fetcher, exporter_db=str(exporter_db),
    )

    assert report.recovered == 1
    row = conn.execute(
        "SELECT workflow, source_sha, day FROM test_runs WHERE run_id = 501"
    ).fetchone()
    assert tuple(row) == ("E2E VMaaS Full Install", "deadbeef", "2027-01-01")

    fake_artifacts.zips[ref.name] = _zip_of({
        "aap-jobs/install.log": "2027-01-01T10:00:00Z fatal: cert-manager cannot get lease\n",
    })
    report = recover.recover_logs(
        conn, [item], fake_artifacts, NOW, exporter_db=str(exporter_db)
    )

    assert report.recovered == 1
    signature = conn.execute(
        "SELECT outcome, phase FROM artifact_log_signatures WHERE run_id = '501'"
    ).fetchone()
    assert tuple(signature) == ("failure", "install")
    conn.close()


def test_daily_recovery_reopens_a_terminal_item_when_its_source_appears(
    tmp_path, fake_artifacts, fake_fetcher, recover, monkeypatch
):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    first = recover.recover_test_results(
        conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher
    )
    assert first.terminal == 1
    coverage.sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    assert [entry.state for entry in coverage.items_for(conn, "test_results")] == [
        "terminal",
    ]
    assert recover._due_items(conn, "test_results", NOW) == []

    ref = artifact("custom-junit.zip", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = zip_with_junit()

    class Fetcher:
        def __init__(self, reserve=None):
            self.budget = None

        def fetch(self, run):
            return None, "no expected artifact"

    monkeypatch.setattr(recover.trends, "ArtifactFetcher", Fetcher)
    context = recover.RecoveryContext(
        conn=conn,
        exporter_db=str(exporter_db),
        trends_db=str(trends_db),
        prs_db=str(tmp_path / "prs.db"),
        artifact_client=fake_artifacts,
        tempo=None,
        jobs=None,
        prs=None,
        github=None,
        budget=recover.GitHubBudget(reserve=100),
    )

    recover.reconcile(
        conn, str(exporter_db), str(trends_db), str(tmp_path / "prs.db"), NOW,
        context=context, stores=("test_results",), verify=False,
        recover_empty=True,
    )

    assert [entry.state for entry in coverage.items_for(conn, "test_results")] == [
        "complete",
    ]
    conn.close()


def test_log_recovery_reads_integration_artifact_variants(conn, fake_artifacts):
    run_it = run(
        501,
        suite="it-fulfillment",
        workflow="IT fulfillment (Tests)",
        trigger="push",
    )
    ref = artifact("osac-logs-it-fulfillment-501-group-1", run_id=501)
    fake_artifacts.refs = [ref]
    fake_artifacts.zips[ref.name] = _zip_of({
        "aap-jobs/install.log": "2027-01-01T10:00:00Z fatal: cert-manager cannot get lease\n",
    })

    report = recover_module().recover_logs(conn, [run_it], fake_artifacts, NOW)

    assert report.recovered == 1
    row = conn.execute(
        "SELECT state FROM artifact_logs"
        " WHERE run_id = '501' AND suite = 'it-fulfillment'"
    ).fetchone()
    assert row["state"] == "indexed"


def test_root_cause_recovery_honors_transient_lane_marker_backoff(conn):
    logs.rc_fingerprint.ensure_tables(conn)
    conn.execute(
        "INSERT INTO rc_lane_markers (run_id, suite, attempt, outcome, at)"
        " VALUES ('501', 'vmaas', '1', 'no_failed_job', ?)",
        (NOW_TEXT,),
    )
    conn.commit()
    jobs = FakeJobs()

    report = recover_module().recover_root_causes(conn, [run(501)], jobs, NOW)

    assert jobs.list_calls == []
    assert report.attempted == 0
    assert report.pending == 1
    marker = conn.execute(
        "SELECT outcome, at FROM rc_lane_markers"
        " WHERE run_id = '501' AND suite = 'vmaas' AND attempt = '1'"
    ).fetchone()
    assert tuple(marker) == ("no_failed_job", NOW_TEXT)
