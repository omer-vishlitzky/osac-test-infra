"""Structural tests for the ci-observe E2E run page.

`ci-observe-runs.json` answers one question about one run: did it pass, what
failed, and how long did the tests take? The first screen answers it: the
summary row ends with the run's root cause -- the failing step's own error
line, with a link to its log -- and the open Failures row shows the failed
tests, the error lines of the run's log bundle and what the page could not
read. The detail rows below start collapsed.

Every selector is resolved against a fixture document with the same keys as
`/api/ci-observe/capture` and `/api/ci-observe/run`.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

DASHBOARDS_DIR = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"
DASHBOARD = json.loads((DASHBOARDS_DIR / "ci-observe-runs.json").read_text())
HOME = json.loads((DASHBOARDS_DIR / "ci-observe-home.json").read_text())
CAPTURE_URL = "http://127.0.0.1:9103/api/ci-observe/capture?capture_id=${capture_id:percentencode}"
RUN_URL = "http://127.0.0.1:9103/api/ci-observe/run?capture_id=${capture_id:percentencode}"
FAILED_TESTS_URL = "http://127.0.0.1:9103/api/ci-observe/failed-tests?capture_id=${capture_id:percentencode}"
COVERAGE_URL = (
    "http://127.0.0.1:9103/api/ci-observe/coverage?days=${days}&suite=${suite}"
    "&repo=${repo}&trigger=${trigger}&end=${end:percentencode}"
)

CAPTURE_DOCUMENT = {
    "session": {
        "status": "error",
        "tests": 148,
        "duration_seconds": 1554.5,
    },
    "summary": [
        {
            "status": "error",
            "tests": 148,
            "duration_seconds": 1554.5,
        }
    ],
    "tests": [
        {
            "name": "tests/e2e/vmaas/test_cluster_create.py::TestCluster::test_create",
            "status": "error",
            "started_at": "2026-11-04T09:13:10Z",
            "duration_s": 95.2,
            "setup_s": 10.0,
            "wait_s": 60.0,
            "actions_s": 20.2,
            "teardown_s": 5.0,
            "waits": 3,
        }
    ],
    "waits": [
        {
            "name": "wait for ComputeInstance ci-1 to become Ready",
            "worker": "gw0",
            "started_at": "2026-11-04T09:13:20Z",
            "duration_s": 60.0,
            "status": "ok",
            "attempts": 12,
            "condition_met": True,
            "resource_kind": "ComputeInstance",
            "resource_id": "ci-1",
        }
    ],
    "fixtures": [
        {
            "name": "cluster setup",
            "fixture_name": "cluster",
            "scope": "session",
            "phase": "setup",
            "worker": "gw0",
            "started_at": "2026-11-04T09:10:00Z",
            "duration_s": 180.0,
            "status": "ok",
        }
    ],
    "identity": {
        "run_id": "41709318840",
        "pr": "752",
        "workflow": "E2E VMaaS Full Install",
        "test_sha": "a" * 40,
        "test_suite": "tests/e2e/vmaas/ tests/e2e/references/",
        "repo": "osac",
        "run_url": "https://github.com/osac-project/osac/actions/runs/41709318840",
        "pr_url": "https://github.com/osac-project/osac/pull/752",
        "commit_url": "https://github.com/osac-project/osac/commit/" + "a" * 40,
    },
}

RUN_DOCUMENT = {
    "jobs": [
        {
            "name": "e2e",
            "workflow": "E2E VMaaS Full Install",
            "conclusion": "failure",
            "duration_s": 3600,
            "failed_step": "Run E2E tests",
            "failure_reason": "test",
            "cause_label": "Tests failed",
            "url": "https://github.com/osac-project/osac/actions/runs/41709318840/job/1",
            "history_url": (
                "/d/ci-observe-time/ci-observe-e28094-where-the-time-goes"
                "?var-suite=vmaas&var-days=30&var-repo=osac&var-trigger=all"
            ),
        }
    ],
    "steps": [
        {
            "job_name": "e2e",
            "step_name": "Run E2E tests",
            "duration_s": 1800,
            "conclusion": "failure",
        }
    ],
    "phases": [
        {"category": "VMaaS", "queue": 120.0, "prepare": 60.0, "cluster": 900.0, "build": 700.0,
         "install": 1500.0, "test": 2400.0, "collect": 300.0, "other": 0.0},
    ],
    "timing": [
        {"suite": "VMaaS", "total_s": 6000.0, "queue_s": 120.0, "source": "timeline",
         "cause_label": "Tests failed", "cause_area": "Tests", "failed_step": "Run E2E tests"},
    ],
    "timeline": [
        {"suite": "VMaaS", "job": "vmaas / e2e", "step": "Run E2E tests", "phase": "test", "phase_label": "Tests",
         "start_s": 3300, "duration_s": 2400, "conclusion": "failure"},
    ],
    "root_cause": [
        {"suite": "vmaas", "rc_id": "rc-2.2-0123456789abcdef", "status": "fingerprinted", "reason": "",
         "step": "run e2e tests", "classes": "auto.0f1e2d3c4b5a6978",
         "evidence": "FAILED tests/e2e/vmaas/test_cluster_create.py::TestCluster::test_create",
         "source_url": "https://github.com/osac-project/osac/actions/runs/1/job/2#step:9:1"},
    ],
    "error_lines": [
        {"signature": "unable to read tree <id>", "kind": "error", "file": "aap-jobs/install.log",
         "line": "fatal: unable to read tree (9b17fa51)", "ts": "1795273933000000000"},
    ],
    "about": [{"missing": "Nothing is missing for this run."}],
}

FAILED_TESTS_DOCUMENT = {
    "failed_tests": [
        {
            "name": "test_create",
            "classname": "tests.e2e.vmaas.test_create",
            "type": "AssertionError",
            "message": "AssertionError: cluster did not reach Ready",
            "time_s": 95.2,
            "artifact_url": "https://github.com/osac-project/osac-ci-artifacts/actions/runs/9001/artifacts/77",
        }
    ],
}


def walk(panels: list[dict]):
    for panel in panels:
        yield panel
        yield from walk(panel.get("panels", []))


def panel(titled: str) -> dict:
    return next(candidate for candidate in walk(DASHBOARD["panels"]) if candidate.get("title") == titled)


def home_panel(titled: str) -> dict:
    return next(candidate for candidate in walk(HOME["panels"]) if candidate.get("title") == titled)


def variables() -> dict[str, dict]:
    return {variable["name"]: variable for variable in DASHBOARD["templating"]["list"]}


def selectors(table: dict) -> list[str]:
    return [column["selector"] for column in table["targets"][0]["columns"]]


def display_names(table: dict) -> dict[str, str]:
    names = {}
    for entry in table["fieldConfig"]["overrides"]:
        field = entry["matcher"].get("options")
        for prop in entry["properties"]:
            if prop["id"] == "displayName":
                names[field] = prop["value"]
    return names


def resolve(document: dict, root_selector: str) -> dict:
    node = document
    for part in root_selector.lstrip("$.").split("."):
        node = node[part]
    return node[0] if isinstance(node, list) else node


def assert_selectors_resolve(table: dict, document: dict) -> None:
    row = resolve(document, table["targets"][0]["root_selector"])
    for column in selectors(table):
        assert column in row, f"{table['title']}: {column}"


def test_identity_and_folder() -> None:
    assert DASHBOARD["uid"] == "ci-observe-runs"
    assert DASHBOARD["title"] == "CI Observe — E2E run"
    assert "ci-observe" in DASHBOARD["tags"]


def test_the_page_refreshes_while_a_run_is_live() -> None:
    assert DASHBOARD["refresh"] == "1m"


def test_the_only_variable_is_the_recording() -> None:
    assert set(variables()) == {"capture_id"}


def test_the_summary_answers_three_questions() -> None:
    assert [panel(title)["type"] for title in ("Result", "Tests run", "Test time")] == ["stat", "stat", "stat"]
    # A duration reads as d hh:mm:ss here as on every other page, not "2.87 hours".
    assert panel("Test time")["fieldConfig"]["defaults"]["unit"] == "dtdhms"


def summary_panels() -> list[dict]:
    """The panels of the open Run summary row, in page order."""
    top = DASHBOARD["panels"]
    start = next(index for index, candidate in enumerate(top) if candidate.get("title") == "Run summary")
    end = next(index for index, candidate in enumerate(top) if index > start and candidate["type"] == "row")
    return top[start + 1:end]


def test_the_summary_shows_where_the_run_spent_its_time() -> None:
    """Below the result: the run's phases as one stacked bar per suite, its
    time to result and its wait for a runner, from the job timeline the
    exporter stored. A merge-queue run has a bar and a number per suite."""
    titles = [candidate["title"] for candidate in summary_panels()]
    assert titles == [
        "Result", "Tests run", "Test time", "Where this run's time went", "Time to result", "Waited for a runner",
        "Root cause",
    ]
    chart = panel("Where this run's time went")
    assert chart["type"] == "barchart"
    assert chart["options"]["stacking"] == "normal"
    assert chart["targets"][0]["url"] == RUN_URL
    assert chart["targets"][0]["root_selector"] == "phases"
    assert_selectors_resolve(chart, RUN_DOCUMENT)
    for title, field in (("Time to result", "total_s"), ("Waited for a runner", "queue_s")):
        stat = panel(title)
        assert stat["targets"][0]["root_selector"] == "timing"
        assert selectors(stat) == [field, "suite"]
        assert stat["options"]["reduceOptions"]["values"] is True, "one number per suite"
        # No display name: the stat's field regex matches the display name,
        # so a template one hid the value. The suite string names each row.
        assert "displayName" not in stat["fieldConfig"]["defaults"]
        assert_selectors_resolve(stat, RUN_DOCUMENT)


def test_the_first_screen_says_why_the_run_failed_with_its_evidence() -> None:
    """The root cause sits on the first screen: the failing step, its error
    classes and the line they were read from, which opens the failing
    step's log on GitHub -- the evidence, one click away."""
    table = panel("Root cause")
    assert table["targets"][0]["url"] == RUN_URL
    assert table["targets"][0]["root_selector"] == "root_cause"
    assert_selectors_resolve(table, RUN_DOCUMENT)
    assert selectors(table) == ["suite", "step", "classes", "evidence", "source_url", "rc_id", "reason"]
    evidence = next(entry for entry in table["fieldConfig"]["overrides"] if entry["matcher"]["options"] == "evidence")
    links = next(prop["value"] for prop in evidence["properties"] if prop["id"] == "links")
    assert links[0]["url"] == "${__data.fields.source_url}"


def test_the_failures_row_is_open_and_says_what_it_could_not_read() -> None:
    top = DASHBOARD["panels"]
    start = next(index for index, candidate in enumerate(top) if candidate.get("title") == "Failures")
    end = next(index for index, candidate in enumerate(top) if index > start and candidate["type"] == "row")
    assert [candidate["title"] for candidate in top[start + 1:end]] == [
        "Failed tests", "Error lines from the run's log bundle", "Missing from this page",
    ]
    lines = panel("Error lines from the run's log bundle")
    assert (lines["targets"][0]["url"], lines["targets"][0]["root_selector"]) == (RUN_URL, "error_lines")
    assert_selectors_resolve(lines, RUN_DOCUMENT)
    missing = panel("Missing from this page")
    assert (missing["targets"][0]["url"], missing["targets"][0]["root_selector"]) == (RUN_URL, "about")
    assert_selectors_resolve(missing, RUN_DOCUMENT)


def test_the_tests_split_their_time_four_ways() -> None:
    table = panel("All tests")
    names = display_names(table)
    assert [names[field] for field in ("setup_s", "wait_s", "actions_s", "teardown_s")] == [
        "Setup", "Waiting for product", "Test actions", "Teardown",
    ]


def test_waits_fixtures_and_the_step_timeline_are_one_collapsed_row() -> None:
    title = "Waits, fixtures and the step timeline"
    row = next(candidate for candidate in DASHBOARD["panels"] if candidate.get("title") == title)
    assert row["collapsed"] is True
    assert [child["title"] for child in row["panels"]] == ["Waits", "Fixture setups", "Step timeline"]
    assert panel("Waits")["targets"][0]["url"] == CAPTURE_URL
    assert_selectors_resolve(panel("Waits"), CAPTURE_DOCUMENT)
    assert_selectors_resolve(panel("Fixture setups"), CAPTURE_DOCUMENT)
    assert panel("Step timeline")["targets"][0]["url"] == RUN_URL
    assert_selectors_resolve(panel("Step timeline"), RUN_DOCUMENT)


def test_a_live_capture_reads_as_still_running() -> None:
    result = panel("Result")
    defaults = result["fieldConfig"]["defaults"]
    options = defaults["mappings"][0]["options"]
    assert options["running"]["text"] == "Still running"
    assert options["null"]["text"] == "Not finished"
    assert options["cancelled"]["text"] == "Canceled"
    assert defaults["noValue"] == "Not finished"


def test_the_summary_reads_the_capture_endpoint() -> None:
    for title, selector in (("Result", "status"), ("Tests run", "tests"), ("Test time", "duration_seconds")):
        target = panel(title)["targets"][0]
        assert target["url"] == CAPTURE_URL
        assert target["root_selector"] == "summary"
        assert selectors(panel(title)) == [selector]
    assert_selectors_resolve(panel("Result"), CAPTURE_DOCUMENT)


def test_the_summary_row_is_open_and_detail_rows_are_collapsed() -> None:
    rows = {row["title"]: row for row in DASHBOARD["panels"] if row["type"] == "row"}
    assert rows["Run summary"]["collapsed"] is False
    assert rows["Failures"]["collapsed"] is False
    assert rows["Jobs and steps"]["collapsed"] is True
    assert rows["Test list"]["collapsed"] is True
    assert rows["Run info"]["collapsed"] is True
    assert rows["Waits, fixtures and the step timeline"]["collapsed"] is True


def test_jobs_read_the_run_endpoint() -> None:
    table = panel("Jobs")
    assert table["targets"][0]["url"] == RUN_URL
    assert table["targets"][0]["root_selector"] == "jobs"
    assert_selectors_resolve(table, RUN_DOCUMENT)
    assert display_names(table) == {
        "name": "Job",
        "workflow": "Workflow",
        "conclusion": "Result",
        "duration_s": "Duration",
        "failed_step": "Failed step",
        "cause_label": "Cause",
    }


def test_a_job_name_opens_its_history_not_github() -> None:
    """The question after a run is whether the job is failing more often or
    getting slower, so the name opens its suite's Where the time goes page in
    its repository. The stored GitHub link stays on the hidden url column."""
    table = panel("Jobs")
    links = {}
    for entry in table["fieldConfig"]["overrides"]:
        field = entry["matcher"].get("options")
        for prop in entry["properties"]:
            if prop["id"] == "links":
                links[field] = prop["value"][0]["url"]
    assert links["name"] == "${__data.fields.history_url}"
    assert "history_url" in selectors(table)
    assert RUN_DOCUMENT["jobs"][0]["history_url"].startswith("/d/ci-observe-time/")
    assert "var-suite=vmaas" in RUN_DOCUMENT["jobs"][0]["history_url"]
    assert "var-repo=osac" in RUN_DOCUMENT["jobs"][0]["history_url"]


def test_steps_read_the_run_endpoint() -> None:
    table = panel("Steps")
    assert table["targets"][0]["url"] == RUN_URL
    assert table["targets"][0]["root_selector"] == "steps"
    assert_selectors_resolve(table, RUN_DOCUMENT)
    assert display_names(table) == {
        "job_name": "Job",
        "step_name": "Step",
        "duration_s": "Duration",
        "conclusion": "Result",
    }


def test_failures_read_the_failed_tests_endpoint() -> None:
    """Its own endpoint: when the JUnit file cannot be read, the endpoint
    fails and this panel shows the error; the job-history panels do not."""
    table = panel("Failed tests")
    assert table["targets"][0]["url"] == FAILED_TESTS_URL
    assert table["targets"][0]["root_selector"] == "failed_tests"
    assert_selectors_resolve(table, FAILED_TESTS_DOCUMENT)
    # "No failures." read as a pass on a run that failed before its tests.
    assert table["fieldConfig"]["defaults"]["noValue"].startswith("No failed test in this run's JUnit report")


def test_the_test_list_reads_the_capture_endpoint() -> None:
    table = panel("All tests")
    assert table["targets"][0]["url"] == CAPTURE_URL
    assert table["targets"][0]["root_selector"] == "tests"
    assert_selectors_resolve(table, CAPTURE_DOCUMENT)


def test_run_info_reads_the_capture_identity() -> None:
    table = panel("Details")
    assert table["targets"][0]["url"] == CAPTURE_URL
    assert table["targets"][0]["root_selector"] == "identity"
    assert_selectors_resolve(table, CAPTURE_DOCUMENT)
    assert display_names(table) == {
        "run_id": "GitHub run",
        "pr": "Pull request",
        "workflow": "Workflow",
        "test_sha": "Commit",
        "test_suite": "Test paths",
        "run_url": "run_url",
        "pr_url": "pr_url",
        "commit_url": "commit_url",
    }


def test_run_info_links_every_identifier() -> None:
    details = panel("Details")
    assert "run_url" in selectors(details)
    assert "pr_url" in selectors(details)
    assert "commit_url" in selectors(details)
    links = {}
    for entry in details["fieldConfig"]["overrides"]:
        field = entry["matcher"].get("options")
        for prop in entry["properties"]:
            if prop["id"] == "links":
                links[field] = prop["value"][0]["url"]
    assert links["run_id"] == "${__data.fields.run_url}"
    assert links["pr"] == "${__data.fields.pr_url}"
    assert links["test_sha"] == "${__data.fields.commit_url}"


def test_cluster_graphs_are_one_collapsed_row() -> None:
    row = next(panel for panel in DASHBOARD["panels"] if panel.get("title") == "Cluster")
    assert row["type"] == "row"
    assert row["collapsed"] is True
    assert [child["title"] for child in row["panels"]] == [
        "Pods",
        "CPU by pod",
        "Memory by pod",
        "Node CPU",
        "Node memory",
    ]
    for child in row["panels"]:
        assert child["datasource"]["uid"] == "ci-observe-metrics"
        assert "$capture_id" in child["targets"][0]["expr"]


def test_every_panel_has_a_title() -> None:
    assert all(candidate.get("title") for candidate in walk(DASHBOARD["panels"]))



def test_no_template_token_is_left_unresolved() -> None:
    known = set(variables()) | {"__data", "__value"}
    for text in re.findall(r"\$\{?([A-Za-z_][A-Za-z0-9_]*)", json.dumps(DASHBOARD)):
        assert text in known or text.startswith("__"), text


# -- the Overview's coverage row -------------------------------------------------


COVERAGE_DOCUMENT = {
    "stores": {},
    "store_rows": [
        {
            "store": "test_results",
            "store_label": "Test results",
            "data_complete_through": "2027-01-01T11:00:00Z",
            "resolved_complete_through": "2027-01-01T11:30:00Z",
            "verified_at": "2027-01-01T12:00:00Z",
            "proof_ok": 1,
            "status": "verified",
            "proof_age_s": 5,
            "unverified_reason": "",
            "pending_count": 0,
            "terminal_count": 1,
            "oldest_pending": None,
        }
    ],
    "overall": {},
    "pending": [
        {
            "store": "spans",
            "suite": "vmaas",
            "run": "1",
            "reason": "no spans stored",
            "next_retry_at": "2027-01-01T12:10:00Z",
            "details_url": "https://github.com/osac-project/osac/actions/runs/1",
        }
    ],
    "terminal": [
        {
            "store": "test_results",
            "suite": "vmaas",
            "run": "2",
            "reason": "the artifact expired",
            "details_url": "https://github.com/osac-project/osac/actions/runs/2",
        }
    ],
    "generated_at": "2027-01-01T12:00:00Z",
}


def coverage_row_panels() -> list[dict]:
    top = HOME["panels"]
    start = next(index for index, candidate in enumerate(top)
                 if candidate.get("title") == "Coverage")
    end = next((index for index, candidate in enumerate(top)
                if index > start and candidate["type"] == "row"), len(top))
    return [panel for panel in top[start + 1:end]
            if panel.get("title") != "About these numbers"]


def test_the_overview_has_a_coverage_row() -> None:
    row = home_panel("Coverage")
    assert row["type"] == "row"
    assert row["collapsed"] is False
    assert [panel["title"] for panel in coverage_row_panels()] == [
        "Coverage by store", "Pending coverage", "Terminal coverage",
    ]


def test_coverage_by_store_shows_both_watermarks_and_proof_age() -> None:
    table = home_panel("Coverage by store")
    assert table["targets"][0]["url"] == COVERAGE_URL
    assert table["targets"][0]["root_selector"] == "store_rows"
    assert selectors(table) == [
        "store_label", "data_complete_through", "resolved_complete_through",
        "proof_age_s", "proof_ok", "pending_count", "terminal_count",
        "oldest_pending",
    ]
    assert_selectors_resolve(table, COVERAGE_DOCUMENT)
    assert display_names(table) == {
        "store_label": "Store",
        "data_complete_through": "Data complete through",
        "resolved_complete_through": "Resolved complete through",
        "proof_age_s": "Proof age",
        "proof_ok": "Proof",
        "pending_count": "Pending",
        "terminal_count": "Terminal",
        "oldest_pending": "Oldest pending",
    }
    # The proof column names the state in words: an unverified watermark
    # must never read as a fresh timestamp.
    assert "unverified" in json.dumps(table["fieldConfig"])


def test_pending_and_terminal_coverage_link_to_the_affected_runs() -> None:
    for title, root, reason in (
        ("Pending coverage", "pending", "no spans stored"),
        ("Terminal coverage", "terminal", "the artifact expired"),
    ):
        table = home_panel(title)
        assert table["targets"][0]["url"] == COVERAGE_URL
        assert table["targets"][0]["root_selector"] == root
        assert_selectors_resolve(table, COVERAGE_DOCUMENT)
        assert "reason" in selectors(table)
        assert COVERAGE_DOCUMENT[root][0]["reason"] == reason
        run_override = next(
            entry for entry in table["fieldConfig"]["overrides"]
            if entry["matcher"].get("options") == "run"
        )
        link = next(prop["value"] for prop in run_override["properties"]
                    if prop["id"] == "links")[0]
        assert link["url"] == "${__data.fields.details_url}"


def test_the_coverage_row_sits_above_the_about_row() -> None:
    panels = HOME["panels"]
    coverage = next(panel for panel in panels if panel.get("title") == "Coverage")
    about = next(panel for panel in panels if panel.get("title") == "About these numbers")
    assert coverage["gridPos"]["y"] < about["gridPos"]["y"]
    assert max(panel["gridPos"]["y"] for panel in panels) == about["gridPos"]["y"]
