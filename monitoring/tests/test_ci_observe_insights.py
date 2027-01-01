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
import re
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
    ({"days": "90"}, (insights.KEEP_DAYS, "all", "", "all")),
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


@pytest.mark.parametrize(("params", "refusal"), [
    ({"suite": "netris"}, "suite 'netris' is not one of the seven ci-observe suites"),
    ({"trigger": "nightly"}, "trigger 'nightly' is not one of all, pr, merge_queue"),
    ({"repo": "../etc"}, "repository '../etc' is not a repository name"),
    ({"days": "ten"}, "days must be a whole number from 1 to 90"),
    ({"days": "0"}, "days must be a whole number from 1 to 90"),
    ({"days": "91"}, "days must be a whole number from 1 to 90"),
])
def test_a_filter_that_cannot_be_answered_as_asked_is_refused(params, refusal):
    """Before, an unknown value was dropped with a note at the bottom of the
    page and the document answered for every suite, trigger or 90 days:
    numbers for a population nobody asked for."""
    with pytest.raises(insights.FilterRefused, match=re.escape(refusal)):
        insights.Filters({key: [value] for key, value in params.items()}, NOW)


def test_an_empty_ends_box_is_a_window_ending_now():
    filters = insights.Filters({"days": ["7"], "end": [""]}, NOW)
    assert (filters.window_to, filters.end, filters.notes) == (NOW, "", [])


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


def test_a_full_utc_time_is_an_end_too():
    filters = insights.Filters({"days": ["7"], "end": ["2026-11-01T12:00:00Z"]}, NOW)
    assert filters.window_to == datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    assert filters.notes == []


@pytest.mark.parametrize(("end", "refusal"), [("2026-12-01", "is in the future"), ("yesterday", "neither a date")])
def test_an_end_that_is_not_a_past_moment_is_refused(end, refusal):
    with pytest.raises(insights.FilterRefused, match=refusal):
        insights.Filters({"days": ["7"], "end": [end]}, NOW)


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
    record_passes(stores, trends=0.5, spans=1, logs=1.5, root_causes=0.75)

    about = get(stores.api(), "health")["about"][0]

    assert about["sources"] == (
        "Runs: up to 2026-11-07 10:00 UTC · Test results: updated 2026-11-07 11:30 UTC"
        " · Inside the tests: updated 2026-11-07 11:00 UTC · Error signatures: updated 2026-11-07 10:30 UTC"
        " · Root causes: updated 2026-11-07 11:15 UTC"
        " · Not checked against GitHub yet (ci-observe-audit.timer)"
    )
    assert about["missing"] == "Nothing is missing in this window."


def test_insight_about_carries_coverage(stores):
    stores.run(NOW - timedelta(hours=2))

    about = get(stores.api(), "health")["about"][0]

    assert "coverage" in about
    coverage = about["coverage"]
    assert set(coverage["stores"]) == {
        "test_results", "spans", "logs", "root_causes", "pull_requests",
    }
    assert coverage["generated_at"] == "2026-11-07T12:00:00Z"
    assert coverage["overall"]["status"] == "unverified"
    assert "data_complete_through" in coverage["stores"]["test_results"]


def test_freshness_includes_the_root_cause_lane(stores):
    stores.run(NOW - timedelta(hours=2))

    about = get(stores.api(), "health")["about"][0]

    assert "Root causes" in about["sources"]


def test_an_unreadable_trends_store_is_not_an_empty_coverage_document(stores, monkeypatch):
    """A store that exists but cannot be opened is a read failure, not an
    empty ledger. The no-fallback rule: missing data must not become zero
    counts or a fresh timestamp."""
    stores.run(NOW - timedelta(hours=2))
    real_connect = insights.sqlite3.connect

    def connect(database, *args, **kwargs):
        if str(stores.trends_db) in str(database):
            raise sqlite3.OperationalError("unable to open database file")
        return real_connect(database, *args, **kwargs)

    monkeypatch.setattr(insights.sqlite3, "connect", connect)

    with pytest.raises(sqlite3.OperationalError, match="unable to open database file"):
        stores.api().stores.coverage_document(NOW)

    # The page that embeds the watermarks keeps answering, but says the
    # coverage read failed instead of showing an empty ledger.
    document = get(stores.api(), "health")
    assert "coverage watermarks could not be read: unable to open database file" in document["notes"]
    coverage = document["about"][0]["coverage"]
    assert coverage["status"] == "unverified"
    assert "unable to open database file" in coverage["error"]
    assert "stores" not in coverage


def test_a_missing_coverage_store_is_unverified_not_an_error(tmp_path):
    api = insights.CIObserveInsights(
        str(tmp_path / "missing-jobs.db"),
        str(tmp_path / "missing-trends.db"),
        clock=lambda: NOW,
    )

    document = api.stores.coverage_document(NOW)

    assert document["overall"]["proof_ok"] == 0
    assert document["overall"]["status"] == "unverified"
    assert all(
        row["data_complete_through"] is None
        for row in document["stores"].values()
    )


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


RC = insights.rc_fingerprint
CURRENT = f"rc-{RC.SCHEME}.{RC.TIER}-"
MODULE_LINE = ("internal/kafka/kafka_tool.go:26:2: no required module provides package"
               " github.com/magiconair/properties; to add it:")


def root_cause_row(run_id, suite, rc_id, scheme=None, tier=None, phase="build",
                   step="build and load component images", classes=None, flags=None, evidence="steplog",
                   attempt="1", computed="2026-11-07T11:00:00Z", evidence_lines=None, source_url=""):
    """One fingerprint row as the logs pass writes it: classes and evidence
    lines JSON arrays in class order, flags the facts' JSON object, the
    failing step's log URL. Scheme and tier default to the current ones."""
    flags = flags or {"fast_fail": True, "install_attempted": False, "timeout": False, "runner_lost": False,
                      "build_cache_served": True}
    classes = ["go.no-required-module[github.com/magiconair/properties]"] if classes is None else classes
    return (str(run_id), suite, attempt, RC.TIER if tier is None else tier,
            RC.SCHEME if scheme is None else scheme, rc_id, phase, step, json.dumps(classes), json.dumps(flags),
            evidence, computed, json.dumps(evidence_lines if evidence_lines is not None else [MODULE_LINE]),
            source_url)


def seed_root_causes(stores, rows, aliases=(), markers=()):
    """The fingerprint tables, created by rc_fingerprint's own DDL, holding
    root_cause_row tuples, (old, new, reason, at) aliases and
    (run, suite, attempt, outcome, at) lane markers."""
    with sqlite3.connect(stores.trends_db) as conn:
        RC.ensure_tables(conn)
        conn.executemany("INSERT INTO run_root_causes VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.executemany("INSERT INTO rc_aliases VALUES (?,?,?,?)", aliases)
        conn.executemany("INSERT INTO rc_lane_markers VALUES (?,?,?,?,?)", markers)


def test_the_registry_tells_decembers_two_build_failures_apart(stores):
    """December 9-12 hid two failures behind one phase label: 158 runs whose
    build could not resolve a Go module (on six of fifteen hosts, whose
    same commits passed on the other nine) and 61 fleet-wide runs that found
    no cluster nodes. The registry answers with exactly two rows, each with
    its classes, the lines they were read from, its hosts and what the same
    commits did elsewhere."""
    alpha_id = CURRENT + "a1" * 8
    beta_id = CURRENT + "b2" * 8
    hosts = [f"osac-{i}-runner-01" for i in range(1, 16)]
    alpha_classes = ["go.no-required-module[github.com/magiconair/properties]"]
    beta_classes = ["cluster.nodes.none-loading"]
    beta_line = "No cluster nodes found for loading component images"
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
    for sha in ("1" * 40, "2" * 40):
        for host_index in range(6, 15):
            created = NOW - timedelta(minutes=120 - len(passing))
            passing.append(stores.run(created, "success", event="pull_request", sha=sha,
                                      runner=hosts[host_index]))
    with sqlite3.connect(stores.jobs_db) as conn:
        conn.executemany("UPDATE jobs SET pr_display = ? WHERE run_id = ?",
                         [("#2502" if index % 2 == 0 else "#2849", run_id)
                          for index, run_id in enumerate(alpha_runs)])
    rows = [root_cause_row(run_id, "vmaas", alpha_id, classes=alpha_classes,
                           source_url=f"https://github.com/osac-project/osac/actions/runs/{run_id}/job/1#step:7:1")
            for run_id in alpha_runs]
    rows += [root_cause_row(run_id, "vmaas", beta_id, classes=beta_classes, evidence_lines=[beta_line],
                            flags={"fast_fail": False, "install_attempted": False, "timeout": False,
                                   "runner_lost": False, "build_cache_served": False})
             for run_id in beta_runs]
    seed_root_causes(stores, rows)

    document = get(stores.api(), "failures")

    assert [row["rc_id"] for row in document["root_causes"]] == [alpha_id, beta_id]
    alpha, beta = document["root_causes"]
    assert (alpha["tier"], alpha["scheme"], alpha["auto"], alpha["phase"]) == (RC.TIER, RC.SCHEME, False, "build")
    assert alpha["classes"] == alpha_classes
    assert (alpha["evidence_lines"], alpha["evidence"]) == ([MODULE_LINE], MODULE_LINE)
    assert alpha["source_url"] == f"https://github.com/osac-project/osac/actions/runs/{alpha_runs[0]}/job/1#step:7:1"
    assert alpha["facts"]["fast_fail"] == {"true": 158, "false": 0, "unknown": 0}
    assert (alpha["count"], alpha["current_count"]) == (158, 158)
    assert alpha["first_seen"] == iso(NOW - timedelta(minutes=5 * 158))
    assert alpha["still_active"] is True
    assert alpha["hosts"] == {f"osac-{i}": 27 if i <= 2 else 26 for i in range(1, 7)}
    assert alpha["affected_prs"] == [2502, 2849]
    assert alpha["host_bound"] == {"failed_hosts": 6, "window_hosts": 15, "other_hosts": 9,
                                   "pass_elsewhere": True,
                                   "summary": "6/15 hosts; its commit passed on another host"}
    assert alpha["host_bound_summary"] == alpha["host_bound"]["summary"]
    assert alpha["example_runs"] == {"failed": [int(alpha_runs[0])], "passed_same_sha": [int(passing[-1])]}
    assert beta["classes"] == beta_classes and beta["evidence"] == beta_line
    assert (beta["count"], beta["current_count"]) == (61, 61)
    assert set(beta["hosts"]) == {f"osac-{i}" for i in range(1, 16)}
    assert beta["host_bound"]["pass_elsewhere"] is None
    assert beta["host_bound_summary"] == ("15/15 hosts (every host that ran in the window); its commit ran on"
                                          " no other host, so not compared")
    assert beta["example_runs"] == {"failed": [int(beta_runs[0])], "passed_same_sha": []}


def test_one_host_is_one_host_and_an_uncompared_commit_says_so(stores):
    """Scheme 1 called a failure on one host "fleet-wide" when its commit's
    other run passed on that same host, and "no pass elsewhere" when the
    commit never ran elsewhere."""
    hosts = [f"osac-{i}-runner-01" for i in range(1, 16)]
    failed = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", sha="5" * 40, runner=hosts[2])
    stores.run(NOW - timedelta(hours=1), "success", sha="5" * 40, runner=hosts[2])
    for index, host in enumerate(hosts):
        stores.run(NOW - timedelta(hours=3, minutes=index), "success", sha="6" * 40, runner=host)
    seed_root_causes(stores, [root_cause_row(failed, "vmaas", CURRENT + "c3" * 8)])

    [row] = get(stores.api(), "failures")["root_causes"]

    assert row["host_bound"]["pass_elsewhere"] is None
    assert row["host_bound_summary"] == "1/15 hosts; its commit ran on no other host, so not compared"


def test_a_commit_that_failed_on_other_hosts_too_says_so(stores):
    failed = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", sha="5" * 40,
                        runner="osac-1-runner-01")
    stores.run(NOW - timedelta(hours=1), "failure", failed="Run E2E tests", sha="5" * 40,
               runner="osac-2-runner-01")
    seed_root_causes(stores, [root_cause_row(failed, "vmaas", CURRENT + "c4" * 8)])

    [row] = get(stores.api(), "failures")["root_causes"]

    assert row["host_bound"]["pass_elsewhere"] is False
    assert row["host_bound_summary"] == "1/2 hosts; its commit ran on 1 other host(s) and passed on none"


def test_the_lookups_resolve_each_failed_run_to_its_id_or_why_it_holds_none(stores):
    """same_root_cause's sides: a 40-hex commit names every failed run of
    the window that tested it, a run number that run; each resolved run is
    its current id or its status and the reason -- never another run's id
    or an older scheme's."""
    sha_a = "1" * 40
    signed = stores.run(NOW - timedelta(hours=4), "failure", failed="Install OSAC", sha=sha_a)
    silent = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC", sha=sha_a)
    unread = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", sha=sha_a)
    older = stores.run(NOW - timedelta(hours=1), "failure", failed="Install OSAC")
    signed_id = CURRENT + "60" * 8
    seed_root_causes(stores, [
        root_cause_row(signed, "vmaas", signed_id),
        root_cause_row(older, "vmaas", "rc-1.2-" + "61" * 8, scheme=1, tier=2),
    ], markers=[(silent, "vmaas", "1", "no_error_text", iso(NOW))])
    api = stores.api()

    both = get(api, "failures", rc_x=sha_a, rc_y=older)

    assert both["rc_rows"] == [
        {"lookup": "x", "run": int(signed), "suite": "vmaas", "rc_id": signed_id, "status": "fingerprinted",
         "reason": ""},
        {"lookup": "x", "run": int(silent), "suite": "vmaas", "rc_id": None, "status": "no_error_text",
         "reason": RC.LANE_OUTCOMES["no_error_text"]},
        {"lookup": "x", "run": int(unread), "suite": "vmaas", "rc_id": None, "status": "not_read",
         "reason": "the hourly logs pass has not read its job log yet"},
        {"lookup": "y", "run": int(older), "suite": "vmaas", "rc_id": None, "status": "older_scheme",
         "reason": "it holds only an earlier scheme's id, which the logs pass replaces"},
    ]
    assert get(api, "failures", rc_x="f" * 40)["rc_rows"] == []
    malformed = get(api, "failures", rc_x="run-xyz", rc_y=older)
    assert [row["lookup"] for row in malformed["rc_rows"]] == ["y"]
    assert any("rc_x 'run-xyz' is neither a workflow run number nor a 40-hex commit" in note
               for note in malformed["notes"])
    assert "rc_rows" not in get(api, "failures")


def test_only_current_scheme_ids_count_and_coverage_says_why_the_rest_do_not(stores):
    signed = stores.run(NOW - timedelta(hours=4), "failure", failed="Install OSAC")
    older = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC")
    silent = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    stores.run(NOW - timedelta(hours=1), "failure", failed="Install OSAC")
    seed_root_causes(stores, [
        root_cause_row(signed, "vmaas", CURRENT + "70" * 8),
        root_cause_row(older, "vmaas", "rc-1.2-" + "71" * 8, scheme=1, tier=2, classes=["k8s.probe.failed"]),
        root_cause_row(older, "vmaas", "rc-1.1-" + "72" * 8, scheme=1, tier=1, classes=[]),
    ], markers=[(silent, "vmaas", "1", "no_error_text", iso(NOW))])

    document = get(stores.api(), "failures")

    assert [row["rc_id"] for row in document["root_causes"]] == [CURRENT + "70" * 8]
    assert document["root_cause_coverage"] == [{"failed": 4, "fingerprinted": 1, "unclassified": 1,
                                                "older_scheme": 1, "not_read": 1,
                                                "reasons": {"no_error_text": 1}}]
    assert ("root-cause fingerprints cover 1 of 4 failed runs in the window: 1 not read yet (the hourly logs"
            " pass reads 30 failed runs' job logs a pass); 1 hold only an earlier scheme's id (the logs pass"
            " replaces them; --refingerprint does it at once); 1 without an id because its failing step"
            " reported no error beyond GitHub's own exit message") in document["notes"]


def test_an_earlier_scheme_s_id_resolves_to_the_ids_its_runs_carry_now(stores):
    old_id = "rc-1.2-" + "8f" * 8
    new_id = CURRENT + "8e" * 8
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", new_id)],
                     aliases=[(old_id, new_id, "rescheme", "2026-11-05T10:00:00Z")])
    api = stores.api()

    assert get(api, "failures", rc_id=old_id)["rc_lookup"] == [
        {"rc_id": old_id, "current": False, "replaced_by": [new_id]}]
    assert get(api, "failures", rc_id=new_id)["rc_lookup"] == [
        {"rc_id": new_id, "current": True, "replaced_by": []}]
    hosts = get(api, "failure_hosts", rc_id=old_id)
    assert hosts["totals"]["runs"] == 1
    assert f"{old_id} is an earlier scheme's id; its runs now carry {new_id}" in hosts["notes"]


def test_an_auto_class_row_shows_its_auto_flag(stores):
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    auto_id = CURRENT + "40" * 8
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", auto_id, classes=["auto.0f1e2d3c4b5a6978"],
                                             phase="install", step="install osac")])

    document = get(stores.api(), "failures")

    [row] = document["root_causes"]
    assert row["auto"] is True
    assert [drilldown["auto"] for drilldown in document["causes"][0]["rc_ids"]] == [True]


def test_first_and_last_seen_span_the_whole_store_not_the_window(stores):
    storm_id = CURRENT + "5e" * 8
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


def test_window_and_whole_store_membership_are_one_rule(stores):
    """The live store (2026-12-13) held an id whose 7-day window count (2)
    beat its whole-store count (0) while its first_seen/last_seen rendered
    empty: the window side read each failed fact's id at the fact's own
    attempt, while the whole-store side required the run's latest attempt
    to hold the id -- two legs of one run, re-run at different attempts,
    fell between the rules. One rule now: an id's members are the failed
    executions whose own attempt holds it, window and store alike, so the
    store count can never fall below the window count and the spans of an
    id the window holds are never empty."""
    alpha_id, beta_id = CURRENT + "9a" * 8, CURRENT + "9b" * 8
    run_id = stores.run(NOW - timedelta(hours=3), "failure", failed="Install OSAC", attempt=2,
                        job_name="vmaas / e2e (second pass)")
    stores.run(NOW - timedelta(hours=2), "failure", failed="Run E2E tests", attempt=1, run_id=run_id,
               job_name="vmaas / e2e")
    seed_root_causes(stores, [
        root_cause_row(run_id, "vmaas", alpha_id, attempt="1"),
        root_cause_row(run_id, "vmaas", beta_id, attempt="2", classes=["cluster.nodes.none-loading"],
                       evidence_lines=["No cluster nodes found for loading component images"]),
    ])
    # The rollup read the run's bundle at its second attempt only: the
    # bundle context must answer for beta and stay empty for alpha rather
    # than substitute beta's signatures.
    index_bundles(stores, [(run_id, "failure")],
                  lambda run_id, outcome: [("lease rejected", "install")], attempt="2")

    rows = {row["rc_id"]: row for row in get(stores.api(), "failures")["root_causes"]}

    # Each leg counts under its own attempt's id, on both sides of the
    # comparison; neither id's history is empty.
    assert (rows[alpha_id]["count"], rows[alpha_id]["current_count"]) == (1, 1)
    assert (rows[alpha_id]["first_seen"], rows[alpha_id]["last_seen"]) == \
        (iso(NOW - timedelta(hours=2)), iso(NOW - timedelta(hours=2)))
    assert (rows[beta_id]["count"], rows[beta_id]["current_count"]) == (1, 1)
    assert (rows[beta_id]["first_seen"], rows[beta_id]["last_seen"]) == \
        (iso(NOW - timedelta(hours=3)), iso(NOW - timedelta(hours=3)))
    assert rows[alpha_id]["still_active"] is True
    assert rows[alpha_id]["bundle_context"] == []
    assert rows[beta_id]["bundle_context"] == [{"signature": "lease rejected", "runs": 1}]
    assert rows[beta_id]["bundle_context_summary"] == "lease rejected (in 1 of 1 runs' bundles)"


def test_a_run_is_never_its_own_passed_same_sha_example(stores):
    """The live registry listed one run as both a failed example and its own
    passed-same-sha sibling: a merge-queue run whose vmaas leg failed with
    the id while its caas leg, of the same commit, passed on another host.
    The sibling set excludes the id's own failed runs entirely now -- a
    pass beside the failure is not "elsewhere"."""
    storm_id = CURRENT + "9c" * 8
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", suite="vmaas",
                        sha="e" * 40)
    stores.run(NOW - timedelta(hours=2), "success", suite="caas", sha="e" * 40, run_id=run_id,
               job_name="caas / e2e", runner="box-2")
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", storm_id)])

    [row] = get(stores.api(), "failures")["root_causes"]

    assert row["example_runs"]["failed"] == [int(run_id)]
    assert row["example_runs"]["passed_same_sha"] == []
    assert row["host_bound"]["pass_elsewhere"] is None
    assert row["host_bound_summary"] == "1/2 hosts; its commit ran on no other host, so not compared"


def test_the_bundle_signatures_most_runs_show_are_context_beside_the_id(stores):
    held_id = CURRENT + "c5" * 8
    runs = [stores.run(NOW - timedelta(hours=hours), "failure", failed="Install OSAC") for hours in (1, 2, 3)]
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", held_id) for run_id in runs])
    index_bundles(stores, [(run_id, "failure") for run_id in runs],
                  lambda run_id, outcome: [("informer timed out", "install")]
                  + ([("lease rejected", "install")] if run_id != runs[2] else []))

    [row] = get(stores.api(), "failures")["root_causes"]

    assert row["bundle_context"] == [{"signature": "informer timed out", "runs": 3},
                                     {"signature": "lease rejected", "runs": 2}]
    assert row["bundle_context_summary"] == "informer timed out (in 3 of 3 runs' bundles)"


def test_failure_hosts_narrows_to_the_runs_holding_one_root_cause(stores):
    held_id = CURRENT + "93" * 8
    held_a = stores.run(NOW - timedelta(hours=4), "failure", failed="Run E2E tests", runner="osac-1-runner-01")
    held_b = stores.run(NOW - timedelta(hours=3), "failure", failed="Run E2E tests", runner="osac-2-runner-01")
    stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC", runner="osac-1-runner-01")
    seed_root_causes(stores, [root_cause_row(held_a, "vmaas", held_id), root_cause_row(held_b, "vmaas", held_id)])
    api = stores.api()

    document = get(api, "failure_hosts", rc_id=held_id)

    assert [(row["host"], row["failed"], row["runs"], row["pass_rate"]) for row in document["hosts"]] \
        == [("osac-1", 1, 1, 0.0), ("osac-2", 1, 1, 0.0)]
    assert document["totals"] == {"hosts": 2, "runs": 2, "failed": 2, "cancelled": 0}
    assert document["population"].endswith(f"narrowed to the runs holding root cause {held_id}")
    missing = get(api, "failure_hosts", rc_id=CURRENT + "44" * 8)
    assert missing["hosts"] == [] and missing["totals"]["runs"] == 0
    assert any("is held by no failed run in this window" in note for note in missing["notes"])


def test_a_trends_store_from_before_the_fingerprints_reads_as_no_ids_with_a_note(stores):
    stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    api = stores.api()

    document = get(api, "failures")

    assert document["root_causes"] == []
    assert [row["rc_ids"] for row in document["causes"]] == [[]]
    assert ("the trends store holds no root-cause fingerprint tables yet, so no failed run"
            " carries a root-cause id") in document["notes"]
    hosts = get(api, "failure_hosts", rc_id=CURRENT + "ee" * 8)
    assert hosts["hosts"] == [] and hosts["totals"]["runs"] == 0


def test_the_failures_document_gains_root_causes_without_losing_a_key(stores):
    """The dashboards and the MCP tools read the failures document's keys
    by name: the registry block is an addition, never a reshuffle."""
    run_id = stores.run(NOW - timedelta(hours=2), "failure", failed="Install OSAC")
    held_id = CURRENT + "b0" * 8
    seed_root_causes(stores, [root_cause_row(run_id, "vmaas", held_id, phase="install", step="install osac")])

    document = get(stores.api(), "failures")

    assert set(document) == {
        "population", "tiles", "by_suite", "daily", "causes", "steps", "signatures", "root_causes",
        "root_cause_coverage", "runs", "tests", "flaky", "messages", "notes", "window", "generated_at", "about",
    }
    [row] = document["root_causes"]
    assert set(row) == {
        "rc_id", "tier", "scheme", "auto", "phase", "step", "classes", "evidence_lines", "evidence", "facts",
        "count", "current_count", "first_seen", "last_seen", "still_active", "hosts", "host_bound",
        "host_bound_summary", "bundle_context", "bundle_context_summary", "example_runs", "run", "details_url",
        "source_url", "affected_prs", "suites",
    }
    [cause] = document["causes"]
    assert cause["rc_ids"] == [{"rc_id": held_id, "count": 1, "auto": False}]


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
