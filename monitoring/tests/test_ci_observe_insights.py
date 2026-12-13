"""The at-a-glance documents behind the Overview, Where the time goes, Why
runs fail and Test history pages (ci_observe_insights.py).

Small hand-built stores pin each definition with exact numbers: pass rate,
time to result, the runner wait, failure causes, flakiness, the previous
window, the filters, the per-test time split and the cache. The seeded
dataset (ci_observe_seed) checks that every document builds and adds up.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import ci_observe_seed

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
NOW = datetime(2026, 11, 7, 12, 0, tzinfo=UTC)


def _load(name, filename):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


insights = _load("ci_observe_insights", "ci_observe_insights.py")
phases = _load("ci_observe_phases", "ci_observe_phases.py")
trends = _load("ci_observe_trends", "ci_observe_trends.py")
spans = _load("ci_observe_spans", "ci_observe_spans.py")


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


STEPS = (
    ("Checkout repository", 60),
    ("Boot cluster clone", 600),
    ("Build and load component images", 300),
    ("Install OSAC", 900),
    ("Run E2E tests (ci-observe capture)", 1800),
    ("Gather cluster logs", 120),
)


def timeline(created, queue_s, steps=STEPS, failed=None, conclusion="success", job_name="vmaas / e2e",
             runner="box-1"):
    """One suite job: its wait for a runner, then its steps back to back."""
    started = created + timedelta(seconds=queue_s)
    moment = started
    rows = []
    for number, (name, seconds) in enumerate(steps, start=1):
        end = moment + timedelta(seconds=seconds)
        rows.append({
            "number": number, "name": name, "status": "completed",
            "conclusion": "failure" if name == failed else "success",
            "started_at": iso(moment), "completed_at": iso(end),
        })
        moment = end
        if name == failed:
            break
    return [{
        "name": job_name, "status": "completed", "conclusion": conclusion, "created_at": iso(created),
        "started_at": iso(started), "completed_at": iso(moment), "runner_name": runner, "steps": rows,
    }]


class Stores:
    """A workflow-exporter.db and a trends.db with only what a test adds."""

    def __init__(self, directory):
        self.jobs_db = str(directory / "workflow-exporter.db")
        self.trends_db = str(directory / "trends.db")
        with sqlite3.connect(self.jobs_db) as conn:
            conn.execute(
                "CREATE TABLE jobs (id INTEGER PRIMARY KEY, run_id TEXT, repo TEXT, workflow TEXT, category TEXT,"
                " pr_display TEXT, conclusion TEXT, status TEXT, event TEXT, duration_s INTEGER, created_at TEXT,"
                " updated_at TEXT, run_attempt INTEGER, failed_step TEXT, steps_json TEXT, failure_reason TEXT,"
                " head_sha TEXT, url TEXT, runner_name TEXT, timeline_json TEXT)"
            )
            conn.execute(
                "CREATE TABLE captures (capture_id TEXT PRIMARY KEY, run_id TEXT, run_attempt TEXT, suite TEXT)"
            )
        trends.open_trends_db(self.trends_db).close()
        spans.open_db(self.trends_db).close()
        self.next_id = 1000

    def run(self, created, conclusion="success", suite="vmaas", queue_s=60, failed=None, repo="osac",
            event="schedule", workflow=None, sha="a" * 40, with_timeline=True, duration_s=None, attempt=1,
            run_id=None, job_name="vmaas / e2e", runner="box-1"):
        self.next_id += 1
        workflow = workflow or {
            "vmaas": "E2E VMaaS Full Install", "caas": "E2E CaaS Full Install", "bmaas": "E2E BMaaS Full Install",
            "it-fulfillment": "IT fulfillment (Tests)", "it-operator": "IT operator (Tests)",
            "it-bmf": "IT BMF (Tests)", "it-caas": "IT CaaS (Tests)",
        }[suite]
        jobs = timeline(created, queue_s, failed=failed, conclusion=conclusion, job_name=job_name,
                        runner=runner) if with_timeline else []
        ended = phases.parse_time(jobs[0]["completed_at"]) if jobs else created + timedelta(seconds=duration_s or 0)
        steps = [{"name": name, "duration_s": seconds} for name, seconds in STEPS]
        with sqlite3.connect(self.jobs_db) as conn:
            conn.execute(
                "INSERT INTO jobs VALUES (?, ?, ?, ?, 'e2e', '', ?, 'completed', ?, ?, ?, ?, ?, ?, ?, '', ?, '',"
                " ?, ?)",
                (
                    self.next_id, run_id or str(self.next_id), repo, workflow, conclusion, event,
                    duration_s if duration_s is not None else int((ended - created).total_seconds()),
                    iso(created), iso(ended), attempt,
                    f"{suite} / e2e → {failed}" if failed else "", json.dumps(steps), sha,
                    runner, json.dumps(jobs) if with_timeline else "",
                ),
            )
        return str(self.next_id)

    def test(self, run_id, test_id, passed, duration_s, created, suite="vmaas", sha="a" * 40, message="",
             trigger="scheduled", repo="osac"):
        with sqlite3.connect(self.trends_db) as conn:
            conn.execute(
                "INSERT INTO test_runs (day, repo, workflow, suite, test_id, source_sha, run_id, created_at,"
                " duration_s, passed, suite_key, test_key, trigger, pr, message)"
                " VALUES (?, ?, 'E2E', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?)",
                (
                    iso(created)[:10], repo, f"tests/e2e/{suite}", test_id, sha, int(run_id), iso(created),
                    duration_s, 1 if passed else 0, suite, phases.canonical_test_key(test_id), trigger, message,
                ),
            )

    def capture(self, capture_id, run_id, suite="vmaas"):
        with sqlite3.connect(self.jobs_db) as conn:
            conn.execute("INSERT INTO captures VALUES (?, ?, '1', ?)", (capture_id, run_id, suite))

    def spans(self, capture_id, run_id, created, tests, waits=(), fixtures=(), suite="vmaas", state="ok"):
        conn = spans.open_db(self.trends_db)
        try:
            spans.write_capture(conn, {
                "capture_id": capture_id, "run_id": int(run_id), "run_attempt": 1, "suite": suite,
                "day": iso(created)[:10], "created_at": iso(created), "trace_id": "t" * 32, "state": state,
                "complete": 1, "spans_total": 10, "tests": len(tests), "waits": len(waits), "session_s": 100.0,
                "unattributed_waits": 0, "rolled_at": iso(NOW), "notes": "",
            }, list(tests), list(waits), list(fixtures))
        finally:
            conn.close()

    def api(self, now=NOW):
        return insights.CIObserveInsights(self.jobs_db, self.trends_db, clock=lambda: now)


@pytest.fixture
def stores(tmp_path):
    return Stores(tmp_path)


def get(api, kind, **params):
    return api.get_json(kind, {name: [str(value)] for name, value in params.items()})


def span_test(key, setup, call, teardown, wait_setup=0.0, wait_call=0.0, wait_teardown=0.0):
    def total(*values):
        return None if any(value is None for value in values) else sum(values)

    return {
        "test_key": key, "nodeid": key, "worker": "gw0", "status": "passed", "started_at": iso(NOW),
        "duration_s": total(setup, call, teardown),
        "setup_s": setup, "call_s": call, "teardown_s": teardown,
        "wait_s": total(wait_setup, wait_call, wait_teardown),
        "wait_setup_s": wait_setup, "wait_call_s": wait_call,
        "wait_teardown_s": wait_teardown, "shared_setup_s": 0.0, "waits": 1,
    }


def span_wait(key, name, kind, seconds, phase="call", failed=0):
    return {
        "test_key": key, "nodeid": key, "phase": phase, "name": name, "signature": spans.wait_signature(name, ""),
        "resource_kind": kind, "started_at": iso(NOW), "duration_s": seconds, "attempts": 3,
        "condition_met": 0 if failed else 1, "failed": failed,
    }


# -- health ---------------------------------------------------------------------------------------


def test_pass_rate_leaves_cancelled_runs_out(stores):
    for hours, conclusion in enumerate(["success", "success", "success", "failure", "cancelled", "cancelled"], 1):
        failed = "Install OSAC" if conclusion == "failure" else None
        stores.run(NOW - timedelta(hours=hours * 3), conclusion, failed=failed)

    tile = get(stores.api(), "health")["tiles"][0]

    assert (tile["runs"], tile["passed"], tile["failed"], tile["cancelled"]) == (6, 3, 1, 2)
    assert tile["pass_rate"] == 0.75


def test_a_failure_hidden_by_a_re_run_shows_in_the_first_try_pass_rate(stores):
    """GitHub keeps one row per run and a re-run replaces its outcome: a run
    that failed and passed on its second attempt reads as passed."""
    stores.run(NOW - timedelta(hours=3), "success")
    stores.run(NOW - timedelta(hours=6), "success", attempt=2)
    stores.run(NOW - timedelta(hours=9), "failure", failed="Run E2E tests")
    stores.run(NOW - timedelta(hours=12), "cancelled")

    document = get(stores.api(), "health")
    tile, all_suites = document["tiles"][0], document["suites"][-1]

    assert (tile["pass_rate"], tile["first_try_pass_rate"]) == (round(2 / 3, 4), round(1 / 3, 4))
    assert (tile["reruns"], tile["rerun_share"]) == (1, 0.25)
    assert (all_suites["first_try_pass_rate"], all_suites["reruns"]) == (round(1 / 3, 4), 1)
    assert document["daily"][0]["first_try_pass_rate"] == round(1 / 3, 4)


def test_time_to_result_counts_the_wait_for_a_runner(stores):
    """From the first job's creation to the last job's end: the 300 seconds
    in GitHub's queue are part of what the developer waits for."""
    stores.run(NOW - timedelta(hours=5), queue_s=300)

    tile = get(stores.api(), "health")["tiles"][0]

    assert tile["median_result_s"] == 300 + sum(seconds for _, seconds in STEPS)
    assert tile["median_queue_s"] == 300


def test_a_run_stored_before_timelines_has_its_duration_but_no_runner_wait(stores):
    stores.run(NOW - timedelta(hours=5), with_timeline=False, duration_s=4000)

    document = get(stores.api(), "health")

    assert document["tiles"][0]["median_result_s"] == 4000
    assert document["tiles"][0]["median_queue_s"] is None, "not measured, never zero"
    assert any("before job timelines existed" in note for note in document["notes"])


def test_a_failure_is_charged_to_its_first_failed_phase(stores):
    """Install failed first, so the run failed in the OSAC install even though
    the log collection after it failed too. A cluster failure is CI
    infrastructure."""
    created = NOW - timedelta(hours=5)
    run_id = stores.run(created, "failure", failed="Install OSAC")
    with sqlite3.connect(stores.jobs_db) as conn:
        conn.execute(
            "UPDATE jobs SET failed_step = ? WHERE run_id = ?",
            ("vmaas / e2e → Gather cluster logs; vmaas / e2e → Install OSAC", run_id),
        )
    stores.run(NOW - timedelta(hours=7), "failure", failed="Boot cluster clone")

    document = get(stores.api(), "health")
    failures = {row["failed_step"]: row["cause_label"] for row in document["recent_failures"]}

    assert failures == {"Install OSAC": "OSAC install failed", "Boot cluster clone": "Cluster or host setup failed"}
    assert document["tiles"][0]["infra_share"] == 0.5
    causes = next(row for row in document["causes"] if row["suite"] == "all")
    assert (causes["install"], causes["cluster"], causes["area_install"], causes["area_infra"]) == (1, 1, 1, 1)


def test_a_flaky_test_passed_and_failed_on_the_same_commit(stores):
    run_a = stores.run(NOW - timedelta(hours=5))
    run_b = stores.run(NOW - timedelta(hours=4))
    created = NOW - timedelta(hours=4)
    stores.test(run_a, "tests/e2e/vmaas/test_vm.py::test_create", True, 10.0, created, sha="1" * 40)
    stores.test(run_b, "tests/e2e/vmaas/test_vm.py::test_create", False, 12.0, created, sha="1" * 40)
    stores.test(run_a, "tests/e2e/vmaas/test_vm.py::test_delete", False, 5.0, created, sha="1" * 40)
    stores.test(run_b, "tests/e2e/vmaas/test_vm.py::test_delete", True, 5.0, created, sha="2" * 40)

    tile = get(stores.api(), "health")["tiles"][0]
    failures = get(stores.api(), "failures")

    assert (tile["flaky_tests"], tile["failing_tests"]) == (1, 2)
    assert [row["test"] for row in failures["flaky"]] == ["test_vm::test_create"]
    assert failures["flaky"][0]["flaky_shas"] == 1


def test_the_window_is_compared_with_the_one_before(stores):
    stored_since(stores)
    for days_ago, conclusion in ((1, "success"), (2, "failure"), (8, "failure"), (9, "failure"), (10, "success")):
        failed = "Install OSAC" if conclusion == "failure" else None
        stores.run(NOW - timedelta(days=days_ago), conclusion, failed=failed)

    tile = get(stores.api(), "health", days=7)["tiles"][0]

    assert (tile["pass_rate"], tile["pass_rate_prev"]) == (0.5, round(1 / 3, 4))
    assert tile["pass_rate_delta"] == round(0.5 - round(1 / 3, 4), 4)


def test_every_number_says_not_measured_when_nothing_ran(stores):
    tile = get(stores.api(), "health")["tiles"][0]

    assert tile["runs"] == 0
    for field in ("pass_rate", "median_result_s", "median_queue_s", "infra_share"):
        assert tile[field] is None, field


def test_the_suite_rows_link_to_their_pages_with_the_filters(stores):
    stores.run(NOW - timedelta(hours=5), suite="caas")

    rows = {row["suite"]: row for row in get(stores.api(), "health", days=14, repo="osac")["suites"]}

    assert set(rows) == {*phases.SUITES, "all"}
    assert rows["caas"]["time_url"].startswith(phases.TIME_PAGE)
    assert "var-suite=caas" in rows["caas"]["time_url"]
    assert "var-days=14" in rows["caas"]["failures_url"]
    assert "var-repo=osac" in rows["caas"]["failures_url"]


# -- filters ----------------------------------------------------------------------------------------


@pytest.mark.parametrize(("params", "expected"), [
    ({}, (7, "all", "", "all")),
    ({"days": "3"}, (3, "all", "", "all")),
    ({"days": "400"}, (insights.KEEP_DAYS, "all", "", "all")),
    ({"days": "x"}, (7, "all", "", "all")),
    ({"suite": "core"}, (7, "all", "", "all")),
    ({"suite": "CaaS"}, (7, "caas", "", "all")),
    ({"repo": "all", "trigger": "merge_queue"}, (7, "all", "", "merge_queue")),
    ({"repo": "osac-test-infra"}, (7, "all", "osac-test-infra", "all")),
])
def test_the_filters_are_validated(params, expected):
    filters = insights.Filters({key: [value] for key, value in params.items()}, NOW)

    assert (filters.days, filters.suite, filters.repo, filters.trigger) == expected
    # The merge-queue population carries the run-vs-job conclusion note on
    # every answer; every other valid population is note-free.
    if filters.trigger == "merge_queue":
        assert len(filters.notes) == 1
        assert "merge-queue runs read cancelled" in filters.notes[0]
        assert "count the job's own conclusion" in filters.notes[0]
    else:
        assert filters.notes == []


@pytest.mark.parametrize("params", [{"suite": "netris"}, {"trigger": "nightly"}, {"repo": "../etc"}])
def test_an_unknown_filter_is_a_note_and_is_ignored(params):
    filters = insights.Filters({key: [value] for key, value in params.items()}, NOW)

    assert (filters.suite, filters.repo, filters.trigger) == ("all", "", "all")
    assert len(filters.notes) == 1


def test_the_previous_window_exists_only_inside_the_archive():
    assert insights.Filters({"days": ["30"]}, NOW).has_previous is True
    assert insights.Filters({"days": ["90"]}, NOW).has_previous is False


def test_an_end_moves_the_window_and_the_cache_key():
    filters = insights.Filters({"days": ["7"], "end": ["2026-11-01"]}, NOW)
    assert filters.window_to == datetime(2026, 11, 1, tzinfo=UTC)
    assert filters.window_from == datetime(2026, 10, 25, tzinfo=UTC)
    assert filters.key() == (7, "all", "", "all", "2026-11-01T00:00:00Z")
    assert filters.window()["end"] == "2026-11-01T00:00:00Z"
    # Without end the window ends now, as the dashboards' fixed windows do.
    assert insights.Filters({"days": ["7"]}, NOW).key() == (7, "all", "", "all", "")


@pytest.mark.parametrize(("end", "note_wants"), [
    ("2026-11-01T12:00:00Z", None),  # a full UTC time is accepted too
    ("2026-12-01", "in the future"),
    ("yesterday", "neither a date"),
])
def test_an_end_that_is_not_a_past_moment_is_a_note_and_ends_now(end, note_wants):
    filters = insights.Filters({"days": ["7"], "end": [end]}, NOW)
    if note_wants:
        assert filters.window_to == NOW
        assert len(filters.notes) == 1 and note_wants in filters.notes[0]
    else:
        assert filters.window_to == datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
        assert filters.notes == []


def test_an_end_window_counts_only_the_runs_before_it(stores):
    stores.run(NOW - timedelta(days=1), suite="vmaas")
    stores.run(NOW - timedelta(days=4), suite="caas")
    stores.run(NOW - timedelta(days=9), suite="bmaas")
    api = stores.api()

    # The default 7-day window holds the runs of Nov 6 and Nov 3, not Oct 29.
    assert get(api, "health")["tiles"][0]["runs"] == 2
    # The window [2026-11-02, 2026-11-04]: only the run of Nov 3 is inside.
    ended = get(api, "health", days="2", end="2026-11-04")
    assert ended["tiles"][0]["runs"] == 1
    assert ended["window"][0]["end"] == "2026-11-04T00:00:00Z"
    assert ended["about"][0]["window"] == "2026-11-02 00:00 to 2026-11-04 00:00 UTC"
    # Two different ends are two different documents, not one cache entry.
    assert get(api, "health", days="2", end="2026-11-05")["tiles"][0]["runs"] == 1
    assert get(api, "health", days="2", end="2026-11-04")["tiles"][0]["runs"] == 1


def test_the_suite_trigger_and_repository_filters_narrow_the_runs(stores):
    stores.run(NOW - timedelta(hours=2), suite="vmaas", event="schedule")
    stores.run(NOW - timedelta(hours=3), suite="caas", event="merge_group", workflow="E2E caas (merge queue)")
    stores.run(NOW - timedelta(hours=4), suite="bmaas", event="workflow_dispatch",
               workflow="E2E suite · bmaas · #12 · abcdef1", repo="osac-test-infra")
    # Netris and an agentless CaaS run are other scenarios: never counted.
    stores.run(NOW - timedelta(hours=5), workflow="E2E Netris Full Install")
    stores.run(NOW - timedelta(hours=6), workflow="E2E CaaS Agentless Net Full Install")
    api = stores.api()

    assert get(api, "health")["tiles"][0]["runs"] == 3
    assert get(api, "health", suite="caas")["tiles"][0]["runs"] == 1
    assert get(api, "health", trigger="pr")["tiles"][0]["runs"] == 1
    assert get(api, "health", trigger="merge_queue")["tiles"][0]["runs"] == 1
    assert get(api, "health", repo="osac-test-infra")["tiles"][0]["runs"] == 1


def test_flake_campaign_runs_are_counted_only_when_asked_for_by_name(stores):
    """A campaign re-runs one fixed commit a hundred-plus times; under Any
    trigger its rows would swamp every pass rate, so "all" leaves them out
    and "flake" is the only selection that shows them -- their pass rate is
    the flake rate."""
    stores.run(NOW - timedelta(hours=2), suite="it-fulfillment", event="schedule")
    stores.run(NOW - timedelta(hours=3), suite="it-fulfillment", event="schedule",
               workflow="IT fulfillment (Flake detection)")
    stores.run(NOW - timedelta(hours=4), "failure", suite="it-caas", event="schedule",
               workflow="IT CaaS (Flake detection)")
    api = stores.api()

    assert get(api, "health")["tiles"][0]["runs"] == 1, "only the plain Tests run counts by default"
    assert get(api, "health", trigger="scheduled")["tiles"][0]["runs"] == 1
    flake = get(api, "health", trigger="flake")
    assert flake["tiles"][0]["runs"] == 2
    assert flake["tiles"][0]["failed"] == 1
    by_suite = {row["suite"]: row for row in flake["suites"]}
    assert by_suite["it-fulfillment"]["runs"] == 1
    assert by_suite["it-caas"]["runs"] == 1
    assert "only when asked for by name" in get(api, "health")["population"]


def test_a_rerun_leg_counts_once_and_repetitions_count_each(stores):
    """A GitHub re-run stores a new row under a new job id and the
    superseded attempt's row stays stored; the rates count each
    execution's last attempt (see _rates), so a re-run leg counts once at
    its newest attempt -- while two campaign repetitions of one suite are
    different jobs of one run and count each."""
    stores.run(NOW - timedelta(hours=3), "failure", suite="it-fulfillment", event="pull_request",
               run_id="500", attempt=1,
               job_name="Integration test (fulfillment-service) / it-fulfillment-service")
    stores.run(NOW - timedelta(hours=2), suite="it-fulfillment", event="pull_request",
               run_id="500", attempt=2,
               job_name="Integration test (fulfillment-service) / it-fulfillment-service")
    stores.run(NOW - timedelta(hours=4), suite="it-caas", event="schedule", run_id="600",
               job_name="Integration repetition 4 / Integration test (CaaS) / it-caas",
               workflow="IT CaaS (Flake detection)")
    stores.run(NOW - timedelta(hours=5), "failure", suite="it-caas", event="schedule", run_id="600",
               job_name="Integration repetition 5 / Integration test (CaaS) / it-caas",
               workflow="IT CaaS (Flake detection)")
    api = stores.api()

    by_suite = {row["suite"]: row for row in get(api, "health")["suites"]}
    assert by_suite["it-fulfillment"]["runs"] == 1, "the re-run leg counts once, at its last attempt"
    assert by_suite["it-fulfillment"]["passed"] == 1
    assert by_suite["it-fulfillment"]["first_try_pass_rate"] == 0, "someone re-ran it"
    assert by_suite["it-fulfillment"]["reruns"] == 1
    flake = {row["suite"]: row for row in get(api, "health", trigger="flake")["suites"]}
    assert flake["it-caas"]["runs"] == 2, "two repetitions are two jobs of one run"
    assert flake["it-caas"]["passed"] == 1
    assert flake["it-caas"]["failed"] == 1


# -- time -------------------------------------------------------------------------------------------


def test_the_phases_of_a_passing_run_add_up_to_its_time(stores):
    stores.run(NOW - timedelta(hours=5), queue_s=120)
    stores.run(NOW - timedelta(hours=6), "failure", failed="Install OSAC")

    document = get(stores.api(), "time")
    table = {row["phase"]: row for row in document["phase_table"]}
    total = document["totals"][0]

    assert total["passing_runs"] == 1, "a failed run stops early, so phases use passing runs"
    assert table["queue"]["mean_s"] == 120
    assert (table["cluster"]["mean_s"], table["install"]["mean_s"], table["test"]["mean_s"]) == (600, 900, 1800)
    assert sum(row["mean_s"] for row in document["phase_table"]) == total["mean_result_s"]
    assert round(sum(row["share"] for row in document["phase_table"]), 3) == 1.0
    steps = {row["step"]: row for row in document["steps"]}
    assert steps["Install OSAC"]["phase_label"] == "Install OSAC"
    assert steps["Install OSAC"]["median_s"] == 900


def test_runner_hours_count_every_run_and_name_the_failed_share(stores):
    stores.run(NOW - timedelta(hours=5), queue_s=0)
    stores.run(NOW - timedelta(hours=6), "failure", queue_s=0, failed="Run E2E tests (ci-observe capture)")

    total = get(stores.api(), "time")["totals"][0]

    passing = sum(seconds for _, seconds in STEPS)
    failing = sum(seconds for _, seconds in STEPS[:5])
    assert total["runner_hours"] == round((passing + failing) / 3600, 1)
    assert total["failed_share"] == round(total["failed_hours"] / total["runner_hours"], 4)


# -- tests and one test --------------------------------------------------------------------------------


def stored_since(stores, days_ago=61):
    """A run older than any window compared here: the stores reach back to
    it, so 'vs before' has a fully stored span to compare with."""
    stores.run(NOW - timedelta(days=days_ago))


def seed_tests(stores):
    stored_since(stores)
    run_a = stores.run(NOW - timedelta(days=2))
    run_b = stores.run(NOW - timedelta(days=1))
    old = stores.run(NOW - timedelta(days=9))
    created_a, created_b, created_old = NOW - timedelta(days=2), NOW - timedelta(days=1), NOW - timedelta(days=9)
    for run_id, created in ((run_a, created_a), (run_b, created_b)):
        stores.test(run_id, "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create", True, 100.0, created)
        stores.test(run_id, "tests.e2e.vmaas.sanity.test_vm.TestVm::test_delete", run_id == run_a, 20.0, created,
                    message="StuckState: VM vm-1234 not Ready after 600s")
    stores.test(old, "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create", True, 80.0, created_old)
    return run_a, run_b


def test_every_test_link_and_option_reaches_its_test(stores):
    """Grafana runs a data link's URL through encodeURI: a percent-escaped
    key would arrive escaped twice and match no test. Links and the Test
    drop-down carry the key unescaped, or its hash when a URL cannot."""
    run_id = stores.run(NOW - timedelta(days=1))
    stores.test(run_id, "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create", True, 100.0, NOW - timedelta(days=1))
    stores.test(run_id, "tests/e2e/vmaas/sanity/test_p.py::test_p[a&b]", True, 10.0, NOW - timedelta(days=1))
    api = stores.api()

    document = get(api, "tests")

    for row in document["tests"]:
        assert "%" not in row["test_url"], row["test_url"]
    for option in document["options"]:
        assert get(api, "test", test=option["value"])["summary"], option


def test_tests_of_out_of_scope_runs_are_not_counted(stores):
    """Staging Install calls the VMaaS full-install workflow, so its JUnit
    artifact is filed as VMaaS. The run pages leave the run out; so must the
    test pages. A merge-queue suite row carries its parent run's id, which is
    the id its tests are stored under."""
    created = NOW - timedelta(days=1)
    in_scope = stores.run(created)
    staging = stores.run(created, workflow="E2E VMaaS Staging Install")
    with sqlite3.connect(stores.jobs_db) as conn:
        conn.execute(
            "INSERT INTO jobs (id, run_id, repo, workflow, category, conclusion, status, event, created_at)"
            " VALUES (77, '7000', 'osac', 'E2E vmaas (merge queue)', 'e2e', 'success', 'completed', 'merge_group', ?)",
            (iso(created),),
        )
    for run_id in (in_scope, staging, "7000"):
        stores.test(run_id, "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create", run_id != staging, 100.0,
                    created)

    tests = get(stores.api(), "tests")["tests"]
    health = get(stores.api(), "health")["tiles"][0]

    assert [(row["test"], row["runs"]) for row in tests] == [("test_vm::TestVm::test_create", 2)]
    assert health["failing_tests"] == 0, "the Staging failure is not a VMaaS failure"


def test_the_tests_document_ranks_by_time_failures_or_name(stores):
    seed_tests(stores)
    api = stores.api()

    by_time = get(api, "tests")["tests"]
    by_failures = get(api, "tests", sort="failures")["tests"]

    assert [row["test"] for row in by_time] == ["test_vm::TestVm::test_create", "test_vm::TestVm::test_delete"]
    assert [row["test"] for row in by_failures][0] == "test_vm::TestVm::test_delete"
    create = by_time[0]
    assert (create["runs"], create["median_s"], create["median_prev_s"]) == (2, 100.0, 80.0)
    assert create["delta"] == 0.25, "the median is 25% slower than the window before"
    assert create["group"] == "vmaas/sanity"
    assert create["test_url"].startswith(phases.TEST_PAGE)
    assert [row["test"] for row in get(api, "tests", q="delete")["tests"]] == ["test_vm::TestVm::test_delete"]
    assert len(get(api, "tests", limit=1)["tests"]) == 1
    assert get(api, "tests")["options"][0] == {
        "text": "VMaaS · vmaas/sanity · test_vm::TestVm::test_create",
        "value": "tests.e2e.vmaas.sanity.test_vm::TestVm::test_create",
    }


def test_one_test_is_found_by_any_of_its_names(stores):
    seed_tests(stores)
    api = stores.api()

    for name in (
        "tests.e2e.vmaas.sanity.test_vm::TestVm::test_delete",
        "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_delete",
        "test_delete",
    ):
        document = get(api, "test", test=name)
        assert document["test_key"] == "tests.e2e.vmaas.sanity.test_vm::TestVm::test_delete", name
        assert document["summary"][0]["failed"] == 1

    ambiguous = get(api, "test", test="test_vm")
    assert any("2 tests contain" in note for note in ambiguous["notes"])
    missing = get(api, "test", test="test_nothing")
    assert missing["summary"] == [] and any("no test in this window" in note for note in missing["notes"])
    assert any("choose a test" in note for note in get(api, "test")["notes"])


def test_one_test_lists_every_run_and_groups_its_errors(stores):
    run_a, run_b = seed_tests(stores)
    stores.capture("vmaas-main-a1", run_a)

    document = get(stores.api(), "test", test="test_delete")
    runs = {row["run"]: row for row in document["runs"]}

    assert runs[run_a]["result"] == "passed" and runs[run_a]["passed_s"] == 20.0 and runs[run_a]["failed_s"] is None
    assert runs[run_b]["result"] == "failed" and runs[run_b]["failed_s"] == 20.0
    assert runs[run_a]["details_url"].startswith(phases.RUN_PAGE), "a recorded run opens its run page"
    assert runs[run_b]["details_url"].startswith("https://github.com/"), "an unrecorded one opens GitHub"
    assert document["messages"] == [{
        "message": "StuckState: VM <id> not Ready after N", "count": 1, "last_seen": runs[run_b]["time"],
        "example": "StuckState: VM vm-1234 not Ready after 600s", "run": run_b,
    }]
    assert [row["failures"] for row in document["daily"]] == [0, 1]


def test_one_test_splits_its_time_from_the_span_rollup(stores):
    run_a, run_b = seed_tests(stores)
    key = "tests.e2e.vmaas.sanity.test_vm::TestVm::test_create"
    stores.spans("cap-a", run_a, NOW - timedelta(days=2), [span_test(key, 30.0, 60.0, 10.0, wait_call=40.0)],
                 [span_wait(key, "ComputeInstance ci-1 to become Ready", "ComputeInstance", 40.0)],
                 [{"test_key": key, "nodeid": key, "fixture": "cluster", "scope": "session", "started_at": iso(NOW),
                   "duration_s": 25.0}])
    stores.spans("cap-b", run_b, NOW - timedelta(days=1), [span_test(key, 10.0, 80.0, 10.0, wait_setup=4.0,
                                                                     wait_call=60.0)],
                 [span_wait(key, "ComputeInstance ci-2 to become Ready", "ComputeInstance", 64.0, failed=1)])

    document = get(stores.api(), "test", test=key)
    split = document["breakdown"][0]

    assert document["summary"][0]["recorded_runs"] == 2
    assert (split["setup"], split["waits"], split["actions"], split["teardown"]) == (18.0, 52.0, 20.0, 10.0)
    assert sum(split[part] for part in ("setup", "waits", "actions", "teardown")) == 100.0
    assert len(document["waits"]) == 1, "two waits on two instances are one wait signature"
    wait = document["waits"][0]
    assert (wait["count"], wait["per_run"], wait["timeouts"], wait["resource_kind"]) == (2, 1.0, 1, "ComputeInstance")
    assert document["fixtures"][0]["fixture"] == "cluster"


# -- waits ------------------------------------------------------------------------------------------


def test_the_tests_time_split_adds_up_and_names_the_product_share(stores):
    run_a = stores.run(NOW - timedelta(days=1))
    run_b = stores.run(NOW - timedelta(days=1, hours=1), suite="caas")
    stores.spans("cap-a", run_a, NOW - timedelta(days=1), [span_test("a", 10.0, 70.0, 20.0, wait_call=50.0)],
                 [span_wait("a", "VM vm-1 to become Ready", "VirtualMachine", 50.0)])
    stores.spans("cap-b", run_b, NOW - timedelta(days=1), [span_test("b", 0.0, 100.0, 0.0, wait_call=100.0)],
                 [span_wait("b", "ClusterOrder co-1 to become Ready", "ClusterOrder", 100.0)], suite="caas")

    document = get(stores.api(), "waits")
    rows = {row["suite"]: row for row in document["test_time"]}

    assert rows["vmaas"]["wait_share"] == 0.5 and rows["caas"]["wait_share"] == 1.0
    assert rows["all"]["waits"] == round(150 / 3600, 2)
    for row in document["test_time"]:
        if row["tests"]:
            shares = sum(row[f"{part}_share"] for part in ("setup", "waits", "actions", "teardown"))
            assert round(shares, 3) == 1.0, row["suite"]
    kinds = {row["resource_kind"]: row for row in document["kinds"]}
    assert kinds["ClusterOrder"]["share"] == 0.5, "of all recorded test time"
    assert document["chart"][0] == {"category": "ClusterOrder", "hours": round(100 / 3600, 2)}
    assert document["coverage"][0]["recorded_runs"] == 2


def test_the_repository_filter_reaches_the_span_rollup_through_the_run(stores):
    ours = stores.run(NOW - timedelta(days=1), repo="osac")
    theirs = stores.run(NOW - timedelta(days=1, hours=2), repo="osac-test-infra")
    stores.spans("cap-ours", ours, NOW - timedelta(days=1), [span_test("a", 0.0, 10.0, 0.0, wait_call=10.0)],
                 [span_wait("a", "VM vm-1 to become Ready", "VirtualMachine", 10.0)])
    stores.spans("cap-theirs", theirs, NOW - timedelta(days=1), [span_test("b", 0.0, 99.0, 0.0, wait_call=99.0)],
                 [span_wait("b", "ClusterOrder co-1 to become Ready", "ClusterOrder", 99.0)])

    document = get(stores.api(), "waits", repo="osac")

    assert [row["resource_kind"] for row in document["kinds"]] == ["VirtualMachine"]
    assert document["coverage"][0]["recorded_runs"] == 1


def test_one_wait_on_differently_named_vms_is_one_row(stores):
    """Each run names its VM with a random suffix ("vm-ssvtr", "vm-9btxs").
    A signature stored before the suffix rule existed still groups with the
    signatures stored after it."""
    run_a, _ = seed_tests(stores)
    key = "tests.e2e.vmaas.sanity.test_vm::TestVm::test_create"
    old = span_wait(key, "vm-ssvtr Running", "ComputeInstance", 30.0)
    old["signature"] = "vm-ssvtr Running"
    stores.spans("cap", run_a, NOW - timedelta(days=1), [span_test(key, 0.0, 100.0, 0.0, wait_call=90.0)],
                 [old, span_wait(key, "vm-9btxs Running", "ComputeInstance", 20.0),
                  span_wait(key, "vm-ltcml Running", "ComputeInstance", 40.0)])

    waits = get(stores.api(), "waits")["waits"]
    test_waits = get(stores.api(), "test", test=key)["waits"]

    assert [(row["wait"], row["waits"]) for row in waits] == [("<id> Running", 3)]
    assert [(row["wait"], row["count"]) for row in test_waits] == [("<id> Running", 3)]


def test_an_incomplete_trace_adds_no_waits(stores):
    run_id = stores.run(NOW - timedelta(days=1))
    stores.spans("cap", run_id, NOW - timedelta(days=1), [span_test("a", 0.0, 10.0, 0.0, wait_call=10.0)],
                 [span_wait("a", "VM vm-1 to become Ready", "VirtualMachine", 10.0)], state="incomplete")

    document = get(stores.api(), "waits")

    assert document["kinds"] == [] and document["coverage"][0]["incomplete_runs"] == 1
    assert any("complete trace" in note for note in document["notes"])


# -- missing stores, the cache, the about row ------------------------------------------------------


def test_an_unreadable_rollup_pass_table_is_unknown_freshness_not_a_crash(stores):
    """A read failure of the rollup pass table is 'freshness unknown', not
    a crash and not 'no pass recorded yet'. The handler that says unknown
    called a logger the module never defined, so the honest path raised
    NameError and took the document down instead."""
    stores.run(NOW - timedelta(hours=2))
    record_passes(stores, trends=0.5, spans=1)
    # A file that opens but is not a database: _open returns a connection,
    # the first execute raises sqlite3.Error inside rollup_passes.
    Path(stores.trends_db).write_bytes(b"SQLite format 3\x00" + b"\x00" * 4080)

    assert stores.api().stores.rollup_passes() is None
    text, _notes = stores.api()._freshness(NOW)
    assert "could not be read, so their freshness is unknown" in text
    assert "no pass recorded yet" not in text, "unknown freshness is not 'never ran'"


def test_missing_stores_are_notes_never_errors(tmp_path):
    # Every kind must answer with a note rather than an error.
    api = insights.CIObserveInsights(str(tmp_path / "none.db"), str(tmp_path / "none-trends.db"),
                                     clock=lambda: NOW)

    for kind in insights.CIObserveInsights.KINDS:
        document = get(api, kind, test="anything")
        assert document["notes"], kind
        assert document["about"][0]["missing"] != "Nothing is missing in this window.", kind
    assert get(api, "health")["tiles"][0]["flaky_tests"] is None, "not measured, never zero"
    assert get(api, "nothing")["notes"] == ["unknown document 'nothing'"]


def test_every_document_says_what_it_counts_and_when(stores):
    stores.run(NOW - timedelta(hours=5))

    for kind in ("health", "time", "failures", "tests", "waits", "failure_hosts"):
        about = get(stores.api(), kind, days=14)["about"][0]
        assert about["population"], kind
        assert about["window"] == "2026-10-24 12:00 to 2026-11-07 12:00 UTC", kind
        assert about["generated_at"] == "2026-11-07T12:00:00Z"


def record_passes(stores, **ages):
    with sqlite3.connect(stores.trends_db) as conn:
        for job, hours in ages.items():
            phases.record_pass(conn, job, NOW - timedelta(hours=hours))


def test_the_about_row_says_how_old_each_source_is(stores):
    stored_since(stores)
    stores.run(NOW - timedelta(hours=2))
    record_passes(stores, trends=0.5, spans=1, logs=1.5)

    about = get(stores.api(), "health")["about"][0]

    assert about["sources"] == (
        "Runs: up to 2026-11-07 10:00 UTC · Test results: updated 2026-11-07 11:30 UTC"
        " · Inside the tests: updated 2026-11-07 11:00 UTC · Error signatures: updated 2026-11-07 10:30 UTC"
        " · Not checked against GitHub yet (ci-observe-audit.timer)"
    )
    assert about["missing"] == "Nothing is missing in this window."


def test_a_log_rollup_that_stopped_says_so(stores):
    stored_since(stores)
    stores.run(NOW - timedelta(hours=2))
    record_passes(stores, trends=0.5, spans=1, logs=30)
    about = get(stores.api(), "failures")["about"][0]
    assert "error signatures were last updated 30 h ago (ci-observe-logs.timer)" in about["missing"]


def write_audit(stores, hours_ago, **e2e):
    block = {"listed_from": "2026-10-10T12:00:00Z", "runs_listed": 5309, "runs_missing": 0, "runs_other_result": 0,
             "lists_incomplete": 0, "sample": 30, "sample_differ": 0, "recount_ok": True, **e2e}
    summary = {"checked_at": (NOW - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H:%M:%SZ"), "days": 30,
               "e2e": block, "prs": None, "ok": True}
    folder = Path(stores.jobs_db).parent
    (folder / phases.AUDIT_FILE_NAME).write_text(json.dumps({"summary": summary, "e2e": {"sample": []}}))


def test_the_about_row_says_what_the_check_against_github_found(stores):
    stored_since(stores)
    stores.run(NOW - timedelta(hours=2))
    record_passes(stores, trends=0.5, spans=1)
    write_audit(stores, 3)
    about = get(stores.api(), "health")["about"][0]
    assert about["sources"].endswith(
        "Checked against GitHub 2026-11-07 09:00 UTC: 5,309 completed suite runs since 2026-10-10, 0 not stored;"
        " 30 sampled runs, 0 differ"
    )
    assert about["missing"] == "Nothing is missing in this window."

    write_audit(stores, 3, runs_missing=61, runs_other_result=2, sample_differ=1, recount_ok=False,
                lists_incomplete=1)
    missing = get(stores.api(), "health")["about"][0]["missing"]
    assert "found 61 of 5,309 completed suite runs since 2026-10-10 not stored" in missing
    assert "found 2 stored runs with an outdated result or attempt" in missing
    assert "1 of 30 sampled runs differ from GitHub (ci-observe-audit.json lists them)" in missing
    assert "the Overview's counts differ from a recount of the stored rows" in missing
    assert "GitHub could not list every run of 1 workflows" in missing


def test_a_late_check_against_github_says_so(stores):
    stores.run(NOW - timedelta(hours=2))
    write_audit(stores, 40)
    missing = get(stores.api(), "failures")["about"][0]["missing"]
    assert "the last check against GitHub ran 40 h ago (2026-11-05 20:00 UTC); the daily check is late" in missing


def test_an_unreadable_check_is_a_broken_check_not_no_check(stores):
    # "Not checked yet" would hide that the guard itself is down.
    stores.run(NOW - timedelta(hours=2))
    (Path(stores.jobs_db).parent / phases.AUDIT_FILE_NAME).write_text("{not json")
    about = get(stores.api(), "health")["about"][0]
    assert "The check against GitHub cannot be read (ci-observe-audit.json could not be read" in about["sources"]
    assert "the result of the daily check against GitHub cannot be read" in about["missing"]


def test_without_stored_runs_before_the_window_nothing_is_compared(stores):
    """The stores hold three weeks; a 30-day window has no earlier window.
    Comparing with nothing would make every count read as all new."""
    stores.run(NOW - timedelta(days=21), "failure", failed="Run E2E tests")
    stores.run(NOW - timedelta(days=10), "success")
    stores.run(NOW - timedelta(days=2), "failure", failed="Run E2E tests")
    stores.run(NOW - timedelta(days=1), "success")

    month = get(stores.api(), "health", days="30")
    causes = get(stores.api(), "failures", days="30")["causes"]
    week = get(stores.api(), "health", days="7")

    assert month["tiles"][0]["pass_rate_delta"] is None
    assert all(row["delta"] is None for row in causes)
    assert "'vs before' is empty: the stored runs start on 2026-10-17" in month["about"][0]["missing"]
    assert week["tiles"][0]["pass_rate_delta"] is not None, "a week ago is stored"
    assert "vs before" not in week["about"][0]["missing"]


def test_a_window_longer_than_the_stored_test_results_says_so(stores):
    """Runs reach back further than the JUnit reports read from them; the
    test pages must not look like the tests started running last week."""
    stored_since(stores)
    run_id = stores.run(NOW - timedelta(days=3))
    stores.test(run_id, "tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create", True, 100.0, NOW - timedelta(days=3))

    month = get(stores.api(), "tests", days="30")["about"][0]["missing"]
    week = get(stores.api(), "tests", days="7")["about"][0]["missing"]
    time = get(stores.api(), "time", days="30")["about"][0]["missing"]

    assert "test results are stored from 2026-11-04: the test numbers do not cover 2026-10-08 to 2026-11-04" in month
    assert "test results are stored from 2026-11-04" in week
    assert "test results are stored from 2026-11-04" in time, "its test table counts tests"


def test_a_rollup_that_stopped_says_what_is_missing(stores):
    """A timer that stops leaves its last pass behind: the page must not
    claim nothing is missing while its test numbers end a day ago."""
    stores.run(NOW - timedelta(hours=2))
    record_passes(stores, trends=26, spans=1)

    for kind in ("health", "tests", "test", "failures", "time", "waits"):
        missing = get(stores.api(), kind, test="anything")["about"][0]["missing"]
        assert "test results were last updated 26 h ago (ci-observe-trends.timer)" in missing, kind
        assert "2026-11-06 10:00 UTC" in missing, kind


def test_a_source_never_written_is_named_without_a_note(stores):
    stores.run(NOW - timedelta(days=2))

    about = get(stores.api(), "health")["about"][0]

    assert "Test results: no pass recorded yet" in about["sources"]
    assert "no workflow run has been stored for 48 h" in about["missing"]


def test_a_document_is_computed_once_per_window_until_it_expires(stores, monkeypatch):
    api = stores.api()
    calls = []
    original = api._health
    monkeypatch.setattr(api, "_health", lambda filters, params: calls.append(1) or original(filters, params))
    clock = [1000.0]
    monkeypatch.setattr(insights.time, "monotonic", lambda: clock[0])

    first = get(api, "health")
    assert get(api, "health") is first
    get(api, "health", days=14)
    assert len(calls) == 2, "another window is another document"
    clock[0] += insights.CACHE_SECONDS + 1
    get(api, "health")
    assert len(calls) == 3, "an expired document is computed again"


def test_concurrent_requests_share_one_computation(stores, monkeypatch):
    api = stores.api()
    calls = []
    release = threading.Event()

    def slow(filters, params):
        calls.append(1)
        release.wait(5)
        return {"tiles": []}

    monkeypatch.setattr(api, "_health", slow)
    results = []
    threads = [threading.Thread(target=lambda: results.append(get(api, "health"))) for _ in range(4)]
    for thread in threads:
        thread.start()
    time.sleep(0.2)
    release.set()
    for thread in threads:
        thread.join(5)

    assert len(calls) == 1
    assert len(results) == 4 and all(result is results[0] for result in results)


# -- helpers ------------------------------------------------------------------------------------


def test_percentiles_are_nearest_rank():
    assert insights.percentile([], 0.5) is None
    assert insights.percentile([5, None, 1, 3], 0.5) == 3
    assert insights.percentile([1, 2, 3, 4], 0.9) == 4
    assert insights.change(12, 10) == 0.2
    assert insights.change(12, 0) is None


def test_an_error_message_groups_without_its_ids_and_numbers():
    signature = insights.message_signature(
        "Timeout: ClusterOrder co-7f3a2 not Ready after 1800s (uuid 0f8fad5b-d9cb-469f-a165-70867728950e)"
    )

    assert signature == "Timeout: ClusterOrder <id> not Ready after N (uuid <id>)"


def test_a_tests_time_parts_add_up_to_its_phases():
    parts = insights.time_parts(span_test("k", 10.0, 70.0, 20.0, wait_call=50.0))
    assert sum(parts) == 100.0
    # A phase the trace did not measure is None, never 0: "not measured"
    # must not read as "took no time".
    parts = insights.time_parts(span_test("k", None, 70.0, 20.0))
    assert parts[0] is None and parts[1] == 0.0 and sum(
        value for value in parts if value is not None) == 90.0


def test_the_waits_page_answers_when_a_phase_was_not_measured(stores):
    """A test_spans row with a NULL phase (the span rollup writes one
    whenever a trace lacks a phase span) must not crash the waits page:
    the part is excluded from its column and from the total."""
    run = stores.run(NOW - timedelta(days=1))
    stores.spans("cap-a", run, NOW - timedelta(days=1),
                 [span_test("a", None, 70.0, 20.0, wait_call=None)])

    document = get(stores.api(), "waits")
    row = next(row for row in document["test_time"] if row["tests"])
    assert row["setup"] is None, "the unmeasured phase is unknown, not 0 hours"
    assert row["actions"] == round(70.0 / 3600, 2)
    row = {"setup_s": 10.0, "call_s": 50.0, "teardown_s": 5.0, "wait_s": 35.0, "wait_setup_s": 5.0,
           "wait_call_s": 30.0, "wait_teardown_s": 0.0}

    assert insights.time_parts(row) == (5.0, 35.0, 20.0, 5.0)
    assert sum(insights.time_parts(row)) == 65.0


# -- failure hosts ---------------------------------------------------------------------


def seed_two_day_old_run(stores):
    """A finished run two days back, so a one-day window's history notes
    ('the stored runs start after this window'; "'vs before' is empty")
    stay quiet and the test reads only its own notes."""
    return stores.run(NOW - timedelta(days=2), "success", with_timeline=False)


def test_failures_group_by_the_host_prefix_of_the_runner_name(stores):
    """The December 9-12 build failures lived on six of fifteen hosts, and
    finding that took a day of log forensics: this document answers it in
    one question, at HOST level -- the runner name's part before
    '-runner-' -- with the runner instances of one host folded into one
    row."""
    seed_two_day_old_run(stores)
    for hours, (runner, conclusion, failed) in enumerate([
        ("osac-13-runner-02", "failure", "Run E2E tests"),
        ("osac-13-runner-01", "failure", "Install OSAC"),
        ("osac-13-runner-02", "failure", "Build and load component images"),
        ("osac-1-runner-01", "failure", "Run E2E tests"),
        ("osac-2-runner-01", "success", None),
    ], 1):
        stores.run(NOW - timedelta(hours=hours * 2), conclusion, failed=failed, runner=runner)

    document = get(stores.api(), "failure_hosts", days=1)
    assert [row["host"] for row in document["hosts"]] == ["osac-13", "osac-1", "osac-2"]
    assert document["totals"] == {"hosts": 3, "runs": 5, "failed": 4, "cancelled": 0}
    rows = {row["host"]: row for row in document["hosts"]}
    osac13 = rows["osac-13"]
    # Two runner instances of one host are one row: 3 failed of 3 runs.
    assert (osac13["failed"], osac13["runs"], osac13["pass_rate"]) == (3, 3, 0.0)
    assert osac13["share_of_failures"] == 0.75
    # The cause columns the _health cause table carries, one per top-level
    # cause; a failed run has exactly one.
    assert (osac13["test"], osac13["install"], osac13["build"]) == (1, 1, 1)
    assert osac13["area_tests"] == 1 and osac13["area_build"] == 1
    assert (rows["osac-1"]["failed"], rows["osac-1"]["share_of_failures"], rows["osac-1"]["test"]) == (1, 0.25, 1)
    # A host that only passed is still a row: its pass rate is the
    # comparison that tells a broken host from a busy one.
    assert (rows["osac-2"]["failed"], rows["osac-2"]["runs"], rows["osac-2"]["pass_rate"]) == (0, 1, 1.0)
    assert document["notes"] == []


def test_a_run_without_a_runner_is_grouped_under_the_empty_host_and_said(stores):
    """Missing runner names are missing data, not zero: the run stays in
    the window under a row that names what it is, and the notes say how
    many."""
    seed_two_day_old_run(stores)
    stores.run(NOW - timedelta(hours=2), "failure", failed="Run E2E tests", runner="")
    stores.run(NOW - timedelta(hours=4), "success", runner="")
    document = get(stores.api(), "failure_hosts", days=1)
    assert [(row["host"], row["failed"], row["runs"], row["pass_rate"]) for row in document["hosts"]] == \
        [("", 1, 2, 0.5)]
    assert document["notes"] == ["2 of 2 finished runs have no runner recorded;"
                                 " they are grouped under the empty host"]


def test_a_runner_name_without_the_marker_stays_verbatim(stores):
    """box-1 carries no '-runner-': the row names what the data says, never
    a guess at a host."""
    seed_two_day_old_run(stores)
    stores.run(NOW - timedelta(hours=2), "failure", failed="Run E2E tests", runner="box-1")
    document = get(stores.api(), "failure_hosts", days=1)
    assert [row["host"] for row in document["hosts"]] == ["box-1"]
    assert document["notes"] == []


def test_a_run_on_several_hosts_counts_once_on_each_and_says_so(stores):
    """A row can hold several comma-joined runner names (a run whose jobs
    ran on several machines): the run counts once on every host it ran on,
    and the notes say when the host rows can sum past the window's runs."""
    seed_two_day_old_run(stores)
    stores.run(NOW - timedelta(hours=2), "failure", failed="Run E2E tests",
               runner="osac-1-runner-01, osac-13-runner-02")
    document = get(stores.api(), "failure_hosts", days=1)
    assert document["totals"]["runs"] == 1
    rows = {row["host"]: row for row in document["hosts"]}
    assert (rows["osac-1"]["failed"], rows["osac-1"]["runs"]) == (1, 1)
    assert (rows["osac-13"]["failed"], rows["osac-13"]["runs"]) == (1, 1)
    assert document["notes"] == [
        "1 run(s) carried jobs on several hosts (several runner names); each counts once on every host"
        " it ran on, so the host rows can sum to more than the window's runs"
    ]


def test_failure_hosts_takes_the_same_population_filters_as_failure_causes(stores):
    seed_two_day_old_run(stores)
    stores.run(NOW - timedelta(hours=2), "failure", failed="Run E2E tests", suite="caas",
               runner="osac-5-runner-01")
    stores.run(NOW - timedelta(hours=4), "failure", failed="Run E2E tests", suite="vmaas",
               runner="osac-6-runner-01")
    document = get(stores.api(), "failure_hosts", suite="caas", days=1)
    assert [row["host"] for row in document["hosts"]] == ["osac-5"]
    assert document["totals"] == {"hosts": 1, "runs": 1, "failed": 1, "cancelled": 0}


# -- root-cause fingerprints ----------------------------------------------------------------------


ROOT_CAUSE_DDL = (
    "CREATE TABLE IF NOT EXISTS run_root_causes ("
    "run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,"
    " rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,"
    " phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,"
    " computed_at TEXT NOT NULL,"
    " PRIMARY KEY (run_id, suite, attempt, rc_tier))",
    "CREATE TABLE IF NOT EXISTS rc_aliases ("
    "old_id TEXT NOT NULL, new_id TEXT NOT NULL, reason TEXT,"
    " at TEXT NOT NULL, PRIMARY KEY (old_id, new_id))",
)


def root_cause_row(run_id, suite, rc_id, tier=2, scheme=1, phase="build", step="build and load component images",
                   classes=None, flags=None, evidence="bundle", attempt="1", computed="2026-11-07T11:00:00Z"):
    """One fingerprint row exactly as the writers' DDL freezes it: classes
    a JSON array (a tier-1 row stores none), flags a JSON object of the
    six fact booleans, evidence one of structured, bundle, steplog."""
    flags = flags or {"fast_fail": False, "install_attempted": False, "timeout": False,
                      "runner_lost": False, "build_cache_served": False, "cluster_nodes_present": True}
    return (str(run_id), suite, attempt, tier, scheme, rc_id, phase, step,
            json.dumps(classes) if classes is not None else None,
            json.dumps(flags), evidence, computed)


def seed_root_causes(stores, rows, aliases=()):
    """The fingerprint tables, created with the writers' exact DDL, holding
    the given root_cause_row tuples and (old, new, reason, at) aliases."""
    with sqlite3.connect(stores.trends_db) as conn:
        for statement in ROOT_CAUSE_DDL:
            conn.execute(statement)
        conn.executemany("INSERT INTO run_root_causes VALUES (?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.executemany("INSERT INTO rc_aliases VALUES (?,?,?,?)", aliases)


def test_the_registry_tells_decembers_two_build_failures_apart(stores):
    """December 9-12 hid two different failures behind one phase label:
    158 runs whose build could not resolve a Go module (the sickness of
    six hosts of fifteen, whose same commits passed on the other nine)
    and 61 fleet-wide runs that found no cluster nodes and no CNI
    configuration. The registry must answer with exactly two rows, each
    with its own classes, hosts and host-bound verdict."""
    alpha_id = "rc-1.2-" + "a1" * 8
    beta_id = "rc-1.2-" + "b2" * 8
    tier1_alpha = "rc-1.1-" + "a3" * 8
    tier1_beta = "rc-1.1-" + "b4" * 8
    hosts = [f"osac-{i}-runner-01" for i in range(1, 16)]
    alpha_flags = {"fast_fail": True, "install_attempted": False, "timeout": False, "runner_lost": False,
                   "build_cache_served": True, "cluster_nodes_present": True}
    beta_flags = {"fast_fail": False, "install_attempted": False, "timeout": False, "runner_lost": False,
                  "build_cache_served": False, "cluster_nodes_present": False}
    alpha_classes = ["go.no-required-module[github.com/magiconair/properties]"]
    beta_classes = ["cluster.cni.no-config", "cluster.nodes.none-loading"]
    alpha_runs, beta_runs, passing = [], [], []
    for index in range(158):
        created = NOW - timedelta(minutes=5 * (index + 1))
        alpha_runs.append(stores.run(created, "failure", failed="Build and load component images",
                                     event="pull_request", sha=("1" * 40 if index % 2 == 0 else "2" * 40),
                                     runner=hosts[index % 6]))
    for index in range(61):
        created = NOW - timedelta(hours=1) - timedelta(minutes=10 * index)
        beta_runs.append(stores.run(created, "failure", failed="Build and load component images",
                                    event="schedule", sha=("3" * 40 if index % 2 == 0 else "4" * 40),
                                    runner=hosts[index % 15]))
    # The same commits passed on hosts the build failures never touched.
    for sha in ("1" * 40, "2" * 40):
        for host_index in range(6, 15):
            created = NOW - timedelta(minutes=120 - len(passing))
            passing.append(stores.run(created, "success", event="pull_request", sha=sha,
                                      runner=hosts[host_index]))
    with sqlite3.connect(stores.jobs_db) as conn:
        conn.executemany("UPDATE jobs SET pr_display = ? WHERE run_id = ?",
                         [("#2502" if index % 2 == 0 else "#2849", run_id)
                          for index, run_id in enumerate(alpha_runs)])
    rows = []
    for run_id in alpha_runs:
        rows.append(root_cause_row(run_id, "vmaas", alpha_id, classes=alpha_classes, flags=alpha_flags))
        rows.append(root_cause_row(run_id, "vmaas", tier1_alpha, tier=1, flags=alpha_flags))
    for run_id in beta_runs:
        rows.append(root_cause_row(run_id, "vmaas", beta_id, classes=beta_classes, flags=beta_flags))
        rows.append(root_cause_row(run_id, "vmaas", tier1_beta, tier=1, flags=beta_flags))
    seed_root_causes(stores, rows)

    document = get(stores.api(), "failures")

    # The registry carries both tiers' views of the same runs: each
    # window run holds a tier-1 row and a tier-2 row, so the storm reads
    # as its two tier-2 failures and the tier-1 views beside them,
    # heaviest first, ties by id.
    assert [row["rc_id"] for row in document["root_causes"]] == [
        tier1_alpha, alpha_id, tier1_beta, beta_id]
    registry = {row["rc_id"]: row for row in document["root_causes"]}
    assert (registry[tier1_alpha]["tier"], registry[tier1_alpha]["count"],
            registry[tier1_alpha]["current_count"]) == (1, 158, 158)
    assert (registry[tier1_beta]["tier"], registry[tier1_beta]["count"],
            registry[tier1_beta]["current_count"]) == (1, 61, 61)
    alpha, beta = registry[alpha_id], registry[beta_id]
    assert (alpha["tier"], alpha["scheme"], alpha["auto"], alpha["phase"]) == (2, 1, False, "build")
    assert alpha["step"] == "build and load component images"
    assert alpha["classes"] == alpha_classes
    assert alpha["flags"] == alpha_flags
    assert (alpha["count"], alpha["current_count"]) == (158, 158)
    assert alpha["first_seen"] == iso(NOW - timedelta(minutes=5 * 158))
    assert alpha["last_seen"] == iso(NOW - timedelta(minutes=5))
    assert alpha["still_active"] is True
    assert alpha["hosts"] == {f"osac-{i}": 27 if i <= 2 else 26 for i in range(1, 7)}
    assert alpha["affected_prs"] == [2502, 2849]
    assert alpha["suites"] == {"vmaas": 158}
    assert alpha["host_bound"] == {"failed_hosts": 6, "ran_hosts": 15, "pass_elsewhere": True,
                                   "method": "same-sha"}
    assert alpha["host_bound_summary"] == "6/15 hosts, passes elsewhere"
    assert alpha["example_runs"] == {"failed": [int(alpha_runs[0])], "passed_same_sha": [int(passing[-1])]}
    assert alpha["run"] == int(alpha_runs[0])
    assert alpha["details_url"] == f"https://github.com/{insights.ORG}/osac/actions/runs/{alpha_runs[0]}"
    assert (beta["tier"], beta["auto"]) == (2, False)
    assert beta["classes"] == beta_classes
    assert beta["flags"] == beta_flags
    assert (beta["count"], beta["current_count"]) == (61, 61)
    assert beta["first_seen"] == iso(NOW - timedelta(hours=1, minutes=600))
    assert beta["last_seen"] == iso(NOW - timedelta(hours=1))
    assert set(beta["hosts"]) == {f"osac-{i}" for i in range(1, 16)}
    assert beta["host_bound"] == {"failed_hosts": 15, "ran_hosts": 15, "pass_elsewhere": False,
                                  "method": "fleet"}
    assert beta["host_bound_summary"] == "fleet-wide"
    assert beta["affected_prs"] == []
    assert beta["example_runs"] == {"failed": [int(beta_runs[0])], "passed_same_sha": []}
    assert beta["run"] == int(beta_runs[0])
    [cause] = document["causes"]
    assert cause["cause"] == "build"
    assert cause["rc_ids"] == [{"rc_id": alpha_id, "count": 158, "auto": False},
                               {"rc_id": beta_id, "count": 61, "auto": False}]


def test_the_failures_document_resolves_the_same_root_cause_lookups(stores):
    """same_root_cause's two sides resolve here: a 40-hex commit names
    every failed run of the window that tested it, a run number names that
    run's own rows -- every tier its own attempt holds, one row per tier
    under that row's own id, so a both-tier run beside a tier-1-only run
    still compares -- a side that resolves to nothing is data (the MCP
    layer turns it into its verdict), and a value that is neither a number
    nor a SHA is a note naming it."""
    sha_a, sha_b = "1" * 40, "2" * 40
    shared_id = "rc-1.2-" + "60" * 8
    other_id = "rc-1.2-" + "61" * 8
    tier1_id = "rc-1.1-" + "62" * 8
    run_a = stores.run(NOW - timedelta(hours=4), "failure", failed="Install OSAC", sha=sha_a)
    run_b = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC", sha=sha_a)
    run_c = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", sha=sha_b)
    run_d = stores.run(NOW - timedelta(hours=1), "failure", failed="Install OSAC", sha=sha_b)
    seed_root_causes(stores, [
        root_cause_row(run_a, "vmaas", shared_id),
        root_cause_row(run_b, "vmaas", shared_id),
        root_cause_row(run_c, "vmaas", other_id),
        root_cause_row(run_c, "vmaas", tier1_id, tier=1),
        root_cause_row(run_d, "vmaas", tier1_id, tier=1),
    ])
    api = stores.api()

    both = get(api, "failures", rc_x=sha_a, rc_y=run_c)
    assert both["rc_rows"] == [
        {"lookup": "x", "run": int(run_a), "suite": "vmaas", "rc_tier": 2, "rc_id": shared_id},
        {"lookup": "x", "run": int(run_b), "suite": "vmaas", "rc_tier": 2, "rc_id": shared_id},
        # run_c holds both tiers, and both are served, each under its own
        # id: the reader falls back to the tier both sides hold.
        {"lookup": "y", "run": int(run_c), "suite": "vmaas", "rc_tier": 1, "rc_id": tier1_id},
        {"lookup": "y", "run": int(run_c), "suite": "vmaas", "rc_tier": 2, "rc_id": other_id},
    ]
    assert all(isinstance(row["rc_tier"], int) for row in both["rc_rows"]), "the MCP layer compares strictly"
    # A run number names one run's rows -- here a tier-1 fallback run
    # whose tier-1 id is the same id run_c's tier-1 row holds: the mixed
    # comparison the served tiers make answerable.
    one = get(api, "failures", rc_y=run_d)
    assert one["rc_rows"] == [
        {"lookup": "y", "run": int(run_d), "suite": "vmaas", "rc_tier": 1, "rc_id": tier1_id},
    ]
    # A commit no failed run of the window tested resolves to no rows --
    # data, never an error.
    assert get(api, "failures", rc_x="f" * 40)["rc_rows"] == []
    # A value that is neither a number nor a SHA is a note, and the other
    # side still answers.
    malformed = get(api, "failures", rc_x="run-xyz", rc_y=run_c)
    assert malformed["rc_rows"] == [
        {"lookup": "y", "run": int(run_c), "suite": "vmaas", "rc_tier": 1, "rc_id": tier1_id},
        {"lookup": "y", "run": int(run_c), "suite": "vmaas", "rc_tier": 2, "rc_id": other_id},
    ]
    assert any("rc_x 'run-xyz' is neither a workflow run number nor a 40-hex commit"
               in note for note in malformed["notes"])
    # Without the lookups the block is not served at all.
    assert "rc_rows" not in get(api, "failures")


def test_a_run_prefers_its_tier_2_id_and_only_its_own_attempt(stores):
    """The registry prefers the tier-2 row when a run holds both tiers,
    keeps a tier-1-only run as its own row, and never pins the id of a
    superseded attempt on a re-run's result. The preference picks which
    row represents a run; the two tiers' censuses still both count every
    run holding them at that tier, so a both-tier run appears in both
    rows."""
    tier1_id = "rc-1.1-" + "0c" * 8
    tier2_id = "rc-1.2-" + "0d" * 8
    both = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC")
    plain = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    rerun = stores.run(NOW - timedelta(hours=1), "failure", failed="Install OSAC", attempt=2, run_id="777")
    seed_root_causes(stores, [
        root_cause_row(both, "vmaas", tier1_id, tier=1),
        root_cause_row(both, "vmaas", tier2_id, tier=2, classes=["k8s.probe.failed"]),
        root_cause_row(plain, "vmaas", tier1_id, tier=1),
        root_cause_row(rerun, "vmaas", tier1_id, tier=1, attempt="1"),
    ])

    rows = {row["rc_id"]: row for row in get(stores.api(), "failures")["root_causes"]}

    assert sorted(rows) == sorted((tier1_id, tier2_id))
    assert (rows[tier2_id]["tier"], rows[tier2_id]["classes"]) == (2, ["k8s.probe.failed"])
    assert (rows[tier2_id]["count"], rows[tier2_id]["current_count"]) == (1, 1)
    assert (rows[tier1_id]["tier"], rows[tier1_id]["classes"]) == (1, [])
    assert (rows[tier1_id]["count"], rows[tier1_id]["current_count"]) == (2, 2), \
        "both holds it at tier 1 as well as plain; the rerun's attempt-1 row pins nothing"


def test_an_auto_class_row_shows_its_auto_flag(stores):
    """A signature no curated class matches becomes an auto class of its
    own; the registry row and the drilldown say so, because "auto" means
    nobody has named this failure mode yet."""
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    auto_id = "rc-1.2-" + "40" * 8
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", auto_id,
                                             classes=["auto.0f1e2d3c4b5a6978"], phase="install",
                                             step="install osac")])

    document = get(stores.api(), "failures")

    [row] = document["root_causes"]
    assert row["auto"] is True
    assert [drilldown["auto"] for drilldown in document["causes"][0]["rc_ids"]] == [True]


def test_first_and_last_seen_span_the_whole_store_not_the_window(stores):
    """An outbreak older than the window must not read as new: the
    registry counts and dates the id over everything the run stores
    hold."""
    storm_id = "rc-1.2-" + "5e" * 8
    runs = [
        stores.run(NOW - timedelta(days=20), "failure", failed="Install OSAC"),
        stores.run(NOW - timedelta(hours=30), "failure", failed="Install OSAC"),
        stores.run(NOW - timedelta(hours=7), "failure", failed="Install OSAC"),
    ]
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", storm_id) for run_id in runs])

    [row] = get(stores.api(), "failures", days=7)["root_causes"]

    assert (row["count"], row["current_count"]) == (3, 2)
    assert row["first_seen"] == iso(NOW - timedelta(days=20))
    assert row["last_seen"] == iso(NOW - timedelta(hours=7))
    assert row["still_active"] is False, "the newest failure is 7 h old, past the 6 h line"


def test_the_coverage_note_names_the_runs_the_ids_do_not_reach(stores):
    stores.run(NOW - timedelta(days=3), "failure", failed="Install OSAC")
    fresh_a = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    fresh_b = stores.run(NOW - timedelta(hours=4), "failure", failed="Install OSAC")
    covered_id = "rc-1.2-" + "71" * 8
    seed_root_causes(stores, [
        root_cause_row(fresh_a, "vmaas", covered_id, computed=iso(NOW - timedelta(hours=1))),
        root_cause_row(fresh_b, "vmaas", covered_id, computed=iso(NOW - timedelta(hours=1))),
    ])

    document = get(stores.api(), "failures")

    expected = ("root-cause fingerprints cover 2 of 3 failed runs in the window;"
                " 1 older failed runs predate the fingerprint store and carry no id")
    assert expected in document["notes"]
    [row] = document["root_causes"]
    assert (row["count"], row["current_count"]) == (2, 2)


def test_an_id_the_store_no_longer_names_is_followed_through_one_alias(stores):
    """A rescheme keeps the old rows and records the change: the registry
    groups the old id's runs under the new one, one level deep."""
    old_id = "rc-1.1-" + "8f" * 8
    new_id = "rc-2.2-" + "8e" * 8
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", old_id, tier=1, scheme=1,
                                             computed="2026-11-01T10:00:00Z")],
                     aliases=[(old_id, new_id, "rescheme", "2026-11-05T10:00:00Z")])

    [row] = get(stores.api(), "failures")["root_causes"]

    assert row["rc_id"] == new_id
    assert (row["tier"], row["scheme"]) == (2, 2), "read out of the id itself, not the old row"
    assert row["count"] == 1


def test_failure_hosts_narrows_to_the_runs_holding_one_root_cause(stores):
    held_id = "rc-1.2-" + "93" * 8
    held_a = stores.run(NOW - timedelta(hours=4), "failure", failed="Run E2E tests",
                        runner="osac-1-runner-01")
    held_b = stores.run(NOW - timedelta(hours=3), "failure", failed="Run E2E tests",
                        runner="osac-2-runner-01")
    stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", runner="osac-1-runner-01")
    seed_root_causes(stores, [
        root_cause_row(held_a, "vmaas", held_id),
        root_cause_row(held_b, "vmaas", held_id),
    ])
    api = stores.api()

    document = get(api, "failure_hosts", rc_id=held_id)

    assert [(row["host"], row["failed"], row["runs"], row["pass_rate"]) for row in document["hosts"]] \
        == [("osac-1", 1, 1, 0.0), ("osac-2", 1, 1, 0.0)]
    assert document["totals"] == {"hosts": 2, "runs": 2, "failed": 2, "cancelled": 0}
    assert document["hosts"][0]["share_of_failures"] == round(1 / 3, 4), "its share of the window's failures"
    assert document["population"].endswith(f"narrowed to the runs holding root cause {held_id}")
    missing = get(api, "failure_hosts", rc_id="rc-1.2-" + "44" * 8)
    assert missing["hosts"] == [] and missing["totals"]["runs"] == 0
    assert any(note.startswith("root cause 'rc-1.2-") and "is held by no failed run in this window"
               for note in missing["notes"])


def test_a_trends_store_from_before_the_fingerprints_reads_as_no_ids_with_a_note(stores):
    """Old trends.db files predate the fingerprint tables: no rows and a
    note, never an error -- and the drilldowns answer empty, not broken."""
    stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    # open_trends_db now guarantees the fingerprint tables on any db it
    # creates; a db written before the feature has none -- drop them so the
    # read side meets the store it must still answer for.
    with sqlite3.connect(stores.trends_db) as conn:
        conn.execute("DROP TABLE run_root_causes")
        conn.execute("DROP TABLE rc_aliases")
    api = stores.api()

    document = get(api, "failures")

    assert document["root_causes"] == []
    assert [row["rc_ids"] for row in document["causes"]] == [[]]
    assert ("the trends store holds no root-cause fingerprint tables yet, so no failed run"
            " carries a root-cause id") in document["notes"]
    hosts = get(api, "failure_hosts", rc_id="rc-1.2-" + "ee" * 8)
    assert hosts["hosts"] == [] and hosts["totals"]["runs"] == 0
    assert any("holds no root-cause fingerprint tables yet" in note for note in hosts["notes"])


def test_the_failures_document_gains_root_causes_without_losing_a_key(stores):
    """The dashboards and the MCP tools read the failures document's keys
    by name: the registry block is an addition, never a reshuffle."""
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    held_id = "rc-1.2-" + "b0" * 8
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", held_id, phase="install", step="install osac")])

    document = get(stores.api(), "failures")

    assert set(document) == {
        "population", "tiles", "by_suite", "daily", "causes", "steps", "signatures", "root_causes",
        "runs", "tests", "flaky", "messages", "notes", "window", "generated_at", "about",
    }
    [row] = document["root_causes"]
    assert set(row) == {
        "rc_id", "tier", "scheme", "auto", "phase", "step", "classes", "flags", "count",
        "current_count", "first_seen", "last_seen", "still_active", "hosts", "host_bound",
        "host_bound_summary", "example_runs", "run", "details_url", "affected_prs", "suites",
    }
    [cause] = document["causes"]
    assert set(cause) == {"cause", "label", "area", "failures", "share", "previous", "delta", "rc_ids"}
    assert cause["rc_ids"] == [{"rc_id": held_id, "count": 1, "auto": False}]


def test_a_run_holding_both_tiers_counts_in_both_its_ids_censuses(stores):
    """The membership defect the production audit caught: a census counted
    only the runs whose PREFERRED tier is that id, so a both-tier run
    showed in neither its tier-1 id's census (its preferred tier is 2)
    nor its tier-2 id's (a tier-1-only neighbour's census swallowed
    nothing) -- while the rc_rows lookup served both its tiers. The
    frozen spec is the registry row's own: the two tiers' rows are two
    views of the same runs, so every run HOLDING an id at that tier is in
    that id's census, and the rows overlap by design."""
    tier1_id = "rc-1.1-" + "d1" * 8
    tier2_id = "rc-1.2-" + "d2" * 8
    both = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC")
    only_t1 = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    only_t2 = stores.run(NOW - timedelta(hours=1), "failure", failed="Install OSAC")
    seed_root_causes(stores, [
        root_cause_row(both, "vmaas", tier1_id, tier=1),
        root_cause_row(both, "vmaas", tier2_id, tier=2, classes=["k8s.probe.failed"]),
        root_cause_row(only_t1, "vmaas", tier1_id, tier=1),
        root_cause_row(only_t2, "vmaas", tier2_id, tier=2, classes=["k8s.probe.failed"]),
    ])

    rows = {row["rc_id"]: row for row in get(stores.api(), "failures")["root_causes"]}

    assert (rows[tier1_id]["count"], rows[tier1_id]["current_count"]) == (2, 2)
    assert (rows[tier2_id]["count"], rows[tier2_id]["current_count"]) == (2, 2)
    for row in rows.values():
        assert row["current_count"] <= row["count"]
    # The both-tier run still carries its preferred id for the drilldowns:
    # preference picks which row represents a run, never who is in one.
    [cause] = get(stores.api(), "failures")["causes"]
    assert sorted(cause["rc_ids"], key=lambda entry: entry["rc_id"]) == [
        {"rc_id": tier1_id, "count": 1, "auto": False},
        {"rc_id": tier2_id, "count": 2, "auto": False},
    ]


def test_first_seen_spans_the_ids_holders_not_only_the_runs_that_prefer_it(stores):
    """The production artifact: a tier-1 id reported first_seen Dec 10
    while one of its holder runs had been created Dec 9 16:28 -- the
    census dropped the earlier run because it preferred its tier-2 row.
    The frozen spec says first_seen (and last_seen) span the id's runs:
    every run HOLDING the id at that tier, whichever tier the reader
    prefers for it."""
    tier1_id = "rc-1.1-" + "c0" * 8
    old_tier2 = "rc-1.2-" + "c1" * 8
    holder_created = NOW - timedelta(days=2, hours=16, minutes=28)
    holder = stores.run(holder_created, "failure", failed="Install OSAC")
    later = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    seed_root_causes(stores, [
        root_cause_row(holder, "vmaas", tier1_id, tier=1),
        root_cause_row(holder, "vmaas", old_tier2, tier=2, classes=["aap.project-update.failed"]),
        root_cause_row(later, "vmaas", tier1_id, tier=1),
    ])

    rows = {row["rc_id"]: row for row in get(stores.api(), "failures")["root_causes"]}

    assert rows[tier1_id]["first_seen"] == iso(holder_created), \
        "the holder the old census skipped must move the id's first_seen to its own creation"
    assert rows[tier1_id]["last_seen"] == iso(NOW - timedelta(hours=2))
    assert (rows[tier1_id]["count"], rows[tier1_id]["current_count"]) == (2, 2)
    assert (rows[old_tier2]["count"], rows[old_tier2]["current_count"]) == (1, 1)
    for row in rows.values():
        assert row["current_count"] <= row["count"]


def test_a_windows_count_never_exceeds_the_whole_store_count(stores):
    """The other production artifact: an id reported 43 window runs
    against 33 whole-store runs. The shape that broke the two numbers
    apart: the window is a window in time, but the whole-store side also
    reads every LATER attempt the run stores hold -- a run that failed in
    the queried window and passed on a later attempt after it fell out of
    the census while the window's own share still counted it. The window
    share must be the census's own restriction, drawn from one membership,
    so a share of the store can never outnumber the store."""
    shared_id = "rc-1.1-" + "e1" * 8
    unit = "901"
    stores.run(NOW - timedelta(hours=5), "failure", failed="Install OSAC", attempt=1, run_id=unit)
    stores.run(NOW - timedelta(hours=1), "success", attempt=2, run_id=unit)
    seed_root_causes(stores, [root_cause_row(unit, "vmaas", shared_id, tier=1, attempt="1")])

    end = iso(NOW - timedelta(hours=3))
    rows = {row["rc_id"]: row for row in get(stores.api(), "failures", end=end)["root_causes"]}

    for row in rows.values():
        assert row["current_count"] <= row["count"], \
            "a window share of the census outnumbered the census it is a share of"
    assert (rows[shared_id]["count"], rows[shared_id]["current_count"]) == (0, 0), \
        "the census excluded the re-run that passed; its window share must exclude it too"


def test_every_id_the_rc_rows_lookup_serves_has_a_census_row(stores):
    """The lookup and the census must agree on membership: rc_rows serves
    every tier a resolved run holds, and in production an id showed in a
    lookup's rows while no census row described it -- the census only
    counted runs that preferred it. Every served id carries a census row
    now, so nothing the MCP layer can compare is undescribed."""
    tier1_id = "rc-1.1-" + "f1" * 8
    tier2_id = "rc-1.2-" + "f2" * 8
    both = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    seed_root_causes(stores, [
        root_cause_row(both, "vmaas", tier1_id, tier=1),
        root_cause_row(both, "vmaas", tier2_id, tier=2, classes=["k8s.probe.failed"]),
    ])

    document = get(stores.api(), "failures", rc_x=both)

    served = {row["rc_id"] for row in document["rc_rows"]}
    assert served == {tier1_id, tier2_id}
    assert served <= {row["rc_id"] for row in document["root_causes"]}


def test_the_host_drilldown_narrows_to_the_ids_holders_not_its_preferred_runs(stores):
    """failure_hosts' rc_id narrowing is the census's own drilldown, so
    it narrows to every run HOLDING the id -- a both-tier run whose
    tier-1 row holds the asked-for id belongs, even though the reader
    prefers its tier-2 row for display."""
    tier1_id = "rc-1.1-" + "a1" * 8
    other_tier2 = "rc-1.2-" + "a2" * 8
    holder = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC",
                        runner="osac-7-runner-01")
    preferrer = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC",
                           runner="osac-8-runner-01")
    seed_root_causes(stores, [
        root_cause_row(holder, "vmaas", tier1_id, tier=1),
        root_cause_row(holder, "vmaas", other_tier2, tier=2, classes=["k8s.probe.failed"]),
        root_cause_row(preferrer, "vmaas", tier1_id, tier=1),
    ])

    document = get(stores.api(), "failure_hosts", rc_id=tier1_id)

    assert {row["host"] for row in document["hosts"]} == {"osac-7", "osac-8"}


# -- the seeded dataset -----------------------------------------------------------------------------


@pytest.fixture(scope="module")
def seeded(tmp_path_factory):
    directory = tmp_path_factory.mktemp("seed")
    paths = ci_observe_seed.seed(directory, now=NOW)
    return insights.CIObserveInsights(paths["jobs_db"], paths["trends_db"], clock=lambda: NOW)


@pytest.mark.parametrize("days", [7, 30])
def test_every_seeded_document_adds_up(seeded, days):
    health = get(seeded, "health", days=days)
    every = next(row for row in health["suites"] if row["suite"] == "all")
    assert every["runs"] == sum(row["runs"] for row in health["suites"] if row["suite"] != "all")
    assert every["runs"] == health["tiles"][0]["runs"]
    failures = get(seeded, "failures", days=days)
    tile = failures["tiles"][0]
    assert tile["failed"] == sum(row["failures"] for row in failures["causes"])
    assert tile["failed"] == sum(tile[area] for area in ("tests", "build", "install", "infra", "blocked"))
    for day in failures["daily"]:
        assert day["failed"] == sum(day[key] for key in phases.AREA_KEYS.values())
    assert failures["runs"] and failures["tests"] and failures["messages"]
    hosts_document = get(seeded, "failure_hosts", days=days)
    assert hosts_document["totals"]["failed"] == tile["failed"]
    # The hosts page must hold what the failure pages counted: the seeded
    # runs are single-job, so the per-host failures add up to the window's
    # and every host's cause columns add up to its failures.
    assert sum(row["failed"] for row in hosts_document["hosts"]) == tile["failed"]
    for row in hosts_document["hosts"]:
        assert row["failed"] == sum(row[cause] for cause in phases.CAUSE_KEYS)
        assert row["failed"] == sum(row[key] for key in phases.AREA_KEYS.values())
        assert row["share_of_failures"] is None or row["share_of_failures"] >= 0
    tests = get(seeded, "tests", days=days)["tests"]
    assert round(sum(row["share"] for row in tests), 2) == 1.0
    waits = get(seeded, "waits", days=days)
    assert waits["kinds"] and waits["fixtures"]
    one = get(seeded, "test", days=days, test=tests[0]["test_key"])
    assert one["summary"][0]["runs"] == len(one["runs"])
    assert one["breakdown"] and one["waits"]
    time_document = get(seeded, "time", days=days)
    assert {row["category"] for row in time_document["phases"]} == {
        "VMaaS", "CaaS", "BMaaS", "IT fulfillment", "IT operator", "IT BMF", "IT CaaS", "All suites"}


def test_the_seeded_test_that_gets_slower_says_so(seeded):
    rows = {row["test_key"]: row for row in get(seeded, "tests", days=14)["tests"]}

    assert rows[ci_observe_seed.GETTING_SLOWER]["delta"] > 0.03


# -- the error signatures of the artifact-log rollup ----------------------------------------


def index_bundles(stores, runs, signatures, attempt="1", state="indexed"):
    """The rollup's tables: each (run id, outcome) indexed, with the given
    signatures [(signature, phase)] for it."""
    with sqlite3.connect(stores.trends_db) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS artifact_logs (run_id TEXT NOT NULL, suite TEXT NOT NULL,"
                     " repo TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',"
                     " files INTEGER NOT NULL DEFAULT 0, lines INTEGER NOT NULL DEFAULT 0,"
                     " error_lines INTEGER NOT NULL DEFAULT 0, skipped_files INTEGER NOT NULL DEFAULT 0,"
                     " skipped_lines INTEGER NOT NULL DEFAULT 0, ingested_at TEXT NOT NULL,"
                     " attempt TEXT NOT NULL DEFAULT '', PRIMARY KEY (run_id, suite))")
        conn.execute("CREATE TABLE IF NOT EXISTS artifact_log_signatures (run_id TEXT NOT NULL, suite TEXT NOT NULL,"
                     " kind TEXT NOT NULL, signature TEXT NOT NULL, outcome TEXT NOT NULL, phase TEXT NOT NULL,"
                     " lines INTEGER NOT NULL, PRIMARY KEY (run_id, suite, kind, signature))")
        for run_id, outcome in runs:
            conn.execute("INSERT INTO artifact_logs (run_id, suite, repo, state, ingested_at, attempt)"
                         " VALUES (?, 'vmaas', 'osac', ?, ?, ?)", (run_id, state, iso(NOW), attempt))
            for signature, phase in signatures(run_id, outcome):
                conn.execute("INSERT INTO artifact_log_signatures VALUES (?, 'vmaas', 'pod', ?, ?, ?, 3)",
                             (run_id, signature, outcome, phase))


def test_the_cause_outranks_the_noise_every_run_logs_when_most_runs_fail(stores):
    """The review's case: 80 failed and 20 passing runs. Every run logs the
    same noise; 60 failed runs and no passing one log the cause. By counts
    the noise led (80 - 20 = 60 against 60 - 0); by shares it is 100% of
    both, a difference of nothing, and the cause is 75% against 0%."""
    runs = []
    for i in range(100):
        failed = i < 80
        run_id = stores.run(NOW - timedelta(hours=i + 1), conclusion="failure" if failed else "success",
                            failed="Install OSAC" if failed else None)
        runs.append((run_id, "failure" if failed else "success", i))
    index_bundles(stores, [(run_id, outcome) for run_id, outcome, _ in runs],
                  lambda run_id, outcome: [("informer sync timeout after <n>s", "install" if outcome == "failure"
                                            else "")] + ([("cert-manager cannot get lease", "install")]
                                                         if outcome == "failure" and int(run_id) % 100 < 61 else []))
    rows = get(stores.api(), "failures", days="7", suite="vmaas")["signatures"]
    assert [row["signature"] for row in rows] == ["cert-manager cannot get lease", "informer sync timeout after <n>s"]
    cause, noise = rows
    assert (noise["failed_runs"], noise["passing_runs"], noise["score"]) == (80, 20, 0.0)
    assert cause["passing_runs"] == 0 and cause["score"] == cause["failed_share"] > 0.7


def test_one_signature_is_one_row_whatever_phase_its_runs_stopped_in(stores):
    # Failed runs stop in different phases and passing runs in none; a row
    # per phase gave every failed phase "0 passing runs".
    failed_install = stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    failed_test = stores.run(NOW - timedelta(hours=2), conclusion="failure", failed="Run E2E tests")
    passing = stores.run(NOW - timedelta(hours=3))
    index_bundles(stores, [(failed_install, "failure"), (failed_test, "failure"), (passing, "success")],
                  lambda run_id, outcome: [("the same noise", {failed_install: "install", failed_test: "test"}
                                            .get(run_id, ""))])
    rows = get(stores.api(), "failures", days="7")["signatures"]
    assert len(rows) == 1
    assert (rows[0]["failed_runs"], rows[0]["passing_runs"]) == (2, 1)


def test_the_signatures_say_how_much_of_the_window_they_cover(stores):
    indexed = stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    stores.run(NOW - timedelta(hours=2), conclusion="failure", failed="Install OSAC")  # no bundle indexed
    index_bundles(stores, [(indexed, "failure")], lambda run_id, outcome: [("an error", "install")])
    notes = get(stores.api(), "failures", days="7")["notes"]
    assert any("cover 1 of 2 failed and 0 of 0 passing suite runs" in note for note in notes)
    assert any("cannot tell a cause from the noise" in note for note in notes)


def test_an_unreadable_signature_store_is_unknown_not_empty(stores, monkeypatch):
    stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    api = stores.api()
    # A store that exists but cannot be opened (a permission, a lock) is a
    # read failure, not "nothing indexed yet".
    real_connect = insights.sqlite3.connect

    def connect(database, *args, **kwargs):
        if str(stores.trends_db) in str(database):
            raise sqlite3.OperationalError("unable to open database file")
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(insights.sqlite3, "connect", connect)
    notes = get(api, "failures", days="7")["notes"]
    assert any("could not be read" in note for note in notes)
    assert not any("has indexed no bundle" in note for note in notes)


def test_each_signature_links_its_runs_lines_by_metadata_over_their_time(stores):
    run_id = stores.run(NOW - timedelta(hours=5), conclusion="failure", failed="Install OSAC")
    index_bundles(stores, [(run_id, "failure")], lambda run_id, outcome: [("an error", "install")])
    [row] = get(stores.api(), "failures", days="7")["signatures"]
    assert row["logs_query"] == f'{{source="artifact"}} | run_id=~"{run_id}"'
    assert row["logs_from"] == iso(NOW - timedelta(hours=7))
    assert row["logs_to"] > row["logs_from"]


def test_a_reruns_older_attempt_does_not_count_under_its_newer_result(stores):
    """A run that failed, was indexed, and then passed on a re-run: until
    the rollup reads the new bundle, the run has no indexed bundle at its
    latest attempt -- its old failure signatures must not count in the
    passing pool, and the coverage note must say it is not covered."""
    with sqlite3.connect(stores.jobs_db) as conn:
        for attempt, conclusion, failed in ((1, "failure", "Install OSAC"), (2, "success", "")):
            conn.execute(
                "INSERT INTO jobs (run_id, repo, workflow, category, status, conclusion, event, created_at,"
                " updated_at, run_attempt) VALUES ('777', 'osac', 'E2E VMaaS Full Install', 'e2e', 'completed',"
                " ?, 'schedule', ?, ?, ?)",
                (conclusion, iso(NOW - timedelta(hours=4)), iso(NOW - timedelta(hours=2) if attempt == 2
                                                                else NOW - timedelta(hours=3)), attempt))
    index_bundles(stores, [("777", "failure")], lambda run_id, outcome: [("cert-manager cannot get lease", "install")],
                  attempt="1")
    rows = get(stores.api(), "failures", days="7")["signatures"]
    assert rows == [], "the older attempt's signatures are not this result's"
    notes = get(stores.api(), "failures", days="7")["notes"]
    assert any("cover 0 of 0 failed and 0 of 1 passing" in note for note in notes)


def test_a_bundle_loki_rejected_lines_for_still_counts_its_signatures(stores):
    """A rejected bundle was read: its signatures are bundle facts, and
    the ranking counts them even though the lines are not in Loki."""
    failed = stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    index_bundles(stores, [(failed, "failure")], lambda run_id, outcome: [("an error", "install")],
                  state="rejected")
    rows = get(stores.api(), "failures", days="7")["signatures"]
    assert [row["signature"] for row in rows] == ["an error"]


# -- windows the stores do not wholly hold --------------------------------------------------


def test_a_window_that_starts_before_the_stored_runs_says_which_part_it_covers(stores):
    for days_ago in (20, 15, 12):
        stores.run(NOW - timedelta(days=days_ago))
    doc = get(stores.api(), "health", days="30", end=(NOW - timedelta(days=10)).strftime("%Y-%m-%d"))
    assert doc["tiles"][0]["runs"] == 3
    assert any("after this window's start" in note and "cover 2026-10-18" in note for note in doc["notes"])


def test_vs_before_of_a_past_window_names_no_date_it_will_never_reach(stores):
    stores.run(NOW - timedelta(days=20))
    doc = get(stores.api(), "health", days="30", end=(NOW - timedelta(days=10)).strftime("%Y-%m-%d"))
    note = next(note for note in doc["notes"] if note.startswith("'vs before' is empty"))
    assert "after the start of the 30 days before the window" in note
    assert "are stored from" not in note


def test_a_signature_table_from_before_the_attempt_column_is_read(stores):
    """The rollup adds artifact_logs.attempt when it next opens the store;
    until then the rows are the first attempt's. Selecting the column before
    that made the whole table unreadable after the 2026-11-22 deploy."""
    failed = stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    with sqlite3.connect(stores.trends_db) as conn:
        conn.execute("CREATE TABLE artifact_logs (run_id TEXT NOT NULL, suite TEXT NOT NULL, repo TEXT NOT NULL,"
                     " state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', ingested_at TEXT NOT NULL,"
                     " PRIMARY KEY (run_id, suite))")
        conn.execute("CREATE TABLE artifact_log_signatures (run_id TEXT NOT NULL, suite TEXT NOT NULL,"
                     " kind TEXT NOT NULL, signature TEXT NOT NULL, outcome TEXT NOT NULL, phase TEXT NOT NULL,"
                     " lines INTEGER NOT NULL, PRIMARY KEY (run_id, suite, kind, signature))")
        conn.execute("INSERT INTO artifact_logs VALUES (?, 'vmaas', 'osac', 'indexed', '', ?)", (failed, iso(NOW)))
        conn.execute("INSERT INTO artifact_log_signatures VALUES (?, 'vmaas', 'pod', 'an error', 'failure',"
                     " 'install', 3)", (failed,))
    document = get(stores.api(), "failures", days="7")
    assert [row["signature"] for row in document["signatures"]] == ["an error"]
    assert not any("could not be read" in note for note in document["notes"])


def test_an_unreadable_signature_table_names_sqlites_reason(stores):
    stores.run(NOW - timedelta(hours=1), conclusion="failure", failed="Install OSAC")
    with sqlite3.connect(stores.trends_db) as conn:
        conn.execute("CREATE TABLE artifact_logs (run_id TEXT)")
        conn.execute("CREATE TABLE artifact_log_signatures (run_id TEXT)")
    notes = get(stores.api(), "failures", days="7")["notes"]
    note = next(note for note in notes if "signature table could not be read" in note)
    assert "no such column" in note, "the page says why, not only that"


def test_runs_a_pass_left_for_the_next_ones_are_on_the_page(stores):
    """A pass the shared GitHub budget stopped is a pass; the runs it left
    are said next to its time, and in Missing or partial data."""
    stores.run(NOW - timedelta(hours=1))
    with sqlite3.connect(stores.trends_db) as conn:
        phases.record_pass(conn, "trends", NOW - timedelta(minutes=20), "summary", pending=1148)
    document = get(stores.api(), "health", days="7")
    assert "Test results: updated 2026-11-07 11:40 UTC, 1,148 runs not read yet" in document["about"][0]["sources"]
    assert any(note.startswith("1,148 runs are not in the test results yet") for note in document["notes"])


def test_an_old_pass_table_gains_its_pending_count(tmp_path):
    path = tmp_path / "trends.db"
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE rollup_passes (job TEXT PRIMARY KEY, finished_at TEXT NOT NULL,"
                     " summary TEXT NOT NULL DEFAULT '')")
        conn.execute("INSERT INTO rollup_passes VALUES ('spans', '2026-11-07T10:00:00Z', '')")
        # The migration's check-then-add runs inside record_pass's own
        # immediate transaction (it must hold the write lock while it reads
        # the schema), so the seed lands committed first: it is the schema
        # being upgraded.
        conn.commit()
        phases.record_pass(conn, "trends", NOW, "s", pending=3)
        assert sorted(conn.execute("SELECT job, pending FROM rollup_passes")) == [("spans", 0), ("trends", 3)]


def test_concurrent_documents_of_one_window_parse_its_runs_once(stores, monkeypatch):
    """An agent's fan-out (a kind per suite and trigger) asks one window
    many times at once: the runs are parsed once and shared, and every
    document still counts only its own population."""
    for hours in range(1, 7):
        stores.run(NOW - timedelta(hours=hours), suite="vmaas")
        stores.run(NOW - timedelta(hours=hours, minutes=5), suite="caas", conclusion="failure", failed="Install OSAC")
    api = stores.api()
    reads = []
    real = api.stores.suite_run_rows

    def counted(since, until):
        reads.append((since, until))
        time.sleep(0.05)  # long enough for every asker to arrive while the first parses
        return real(since, until)

    monkeypatch.setattr(api.stores, "suite_run_rows", counted)
    answers = {}

    def ask(kind, suite):
        answers[(kind, suite)] = get(api, kind, days="7", suite=suite)

    threads = [threading.Thread(target=ask, args=(kind, suite))
               for kind in ("health", "failures", "time") for suite in ("vmaas", "caas")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(reads) == 1, "one parse for the window, whatever the population"
    health = {suite: answers[("health", suite)]["suites"][0] for suite in ("vmaas", "caas")}
    assert (health["vmaas"]["runs"], health["vmaas"]["failed"]) == (6, 0)
    assert (health["caas"]["runs"], health["caas"]["failed"]) == (6, 6)


def test_concurrent_documents_of_one_window_scan_its_test_rows_once(stores, monkeypatch):
    """The other half of the 2026-12-12 fan-out: the shared run parse left
    every suite document paying its own multi-second test_runs scan and
    in-scope id query, which is what pushed the seven-suite fan-out past
    its read timeouts. The scan is suite-independent -- a document filters
    its own population from it in Python -- so one kind's fan-out across
    the suites pays it once, and each document still sees only its own
    rows."""
    vmaas = stores.run(NOW - timedelta(hours=1), suite="vmaas")
    caas = stores.run(NOW - timedelta(hours=1, minutes=5), suite="caas",
                      conclusion="failure", failed="Install OSAC")
    stores.test(vmaas, "test_a", True, 30, NOW - timedelta(hours=1))
    stores.test(caas, "test_b", False, 40, NOW - timedelta(hours=1, minutes=5), suite="caas")
    api = stores.api()
    reads = []
    real = api.stores.trends_rows

    def counted(table, where, args, columns):
        reads.append((table, where))
        time.sleep(0.05)  # long enough for every asker to arrive during the first scan
        return real(table, where, args, columns)

    monkeypatch.setattr(api.stores, "trends_rows", counted)
    answers = {}

    def ask(kind, suite):
        answers[(kind, suite)] = get(api, kind, days="7", suite=suite)

    suites = ("vmaas", "caas", "bmaas", "it-fulfillment", "it-operator", "it-bmf", "it-caas")
    threads = [threading.Thread(target=ask, args=("health", suite)) for suite in suites]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(reads) == 1, "one test_runs scan for the window, whatever the suite"
    health = {suite: answers[("health", suite)]["suites"] for suite in ("vmaas", "caas")}
    assert (health["vmaas"][0]["runs"], health["vmaas"][0]["failed"]) == (1, 0)
    assert (health["caas"][0]["runs"], health["caas"][0]["failed"]) == (1, 1)
    # A different kind reads with its own window bounds and columns, so it
    # pays its own scan -- the share is per window, not a free-for-all.
    failing = get(api, "failures", days="7", suite="caas")
    assert len(reads) == 2
    assert {row["test_key"] for row in failing["tests"]} == {"test_b"}


def test_the_run_facts_shelf_spans_the_grid_step_it_was_keyed_to(stores, monkeypatch):
    """The 2026-12-12 miss in miniature: a 60-second shelf keyed to a
    window that ends 'now' made each new minute's first caller pay the
    whole parse again. The key is aligned to the five-minute grid, so
    populations asked inside one grid step share one parse, and only
    crossing into the next step costs a new one."""
    for suite in ("vmaas", "caas", "bmaas"):
        stores.run(NOW - timedelta(hours=1), suite=suite)
    moment = {"now": NOW + timedelta(minutes=1)}
    api = insights.CIObserveInsights(stores.jobs_db, stores.trends_db, clock=lambda: moment["now"])
    reads = []
    real = api.stores.suite_run_rows

    def counted(since, until):
        reads.append((since, until))
        return real(since, until)

    monkeypatch.setattr(api.stores, "suite_run_rows", counted)

    get(api, "health", days="7", suite="vmaas")
    moment["now"] = NOW + timedelta(minutes=4)
    get(api, "health", days="7", suite="caas")
    assert len(reads) == 1, "two populations inside one grid step share the parse"
    assert reads[0][1] == NOW.replace(minute=5), "the key is the grid boundary, not the asking time"

    moment["now"] = NOW + timedelta(minutes=7)
    get(api, "health", days="7", suite="bmaas")
    assert len(reads) == 2, "the next grid step parses again -- its window actually differs"
    assert reads[1][1] == NOW.replace(minute=10)


def test_the_shared_run_facts_keep_at_most_a_few_windows(stores, monkeypatch):
    """A window's facts are some 6 KB a run: three windows asked in a row
    keep the newest FACTS_CACHE_ENTRIES, not all of them."""
    stores.run(NOW - timedelta(hours=1))
    api = stores.api()
    for days in ("1", "7", "30"):
        get(api, "health", days=days)
    assert len(api._facts_cache) == insights.FACTS_CACHE_ENTRIES
