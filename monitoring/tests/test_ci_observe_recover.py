"""Recovery of missing CI Observe test results.

The normal reader knows today's artifact names. Recovery is the second path:
it inventories every artifact of a run, then the private artifact repository,
so an old or unexpectedly named bundle is still read. A missing source is a
terminal fact with a reason; an unreadable one is never stored as zero tests.
"""

from __future__ import annotations

import importlib.util
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from coverage_helpers import (
    NOW,
    artifact,
    case,
    coverage_stores,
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


@pytest.fixture
def fake_fetcher():
    return FakeFetcher()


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