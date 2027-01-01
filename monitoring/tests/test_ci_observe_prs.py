"""The ci-observe pull-request backfill (ci_observe_prs.py) and its endpoint.

Covered here:

- the parser: a merged pull request's stage boundaries, a closed pull
  request with no queue history, and a merged pull request whose first
  queue attempt was ejected (comment reason) and whose second was
  cancelled (run-conclusion fallback);
- the merge_group link: the gh-readonly-queue branch names one pull
  request, and a queue comment that links a run adds the other pull
  requests of the group;
- idempotency: a second run stores nothing, a --force run rewrites in
  place, and a failed GitHub page leaves the pull request unstored so the
  next run retries it;
- the API cost: one pass per pull request, merge_group runs listed once per
  repository, and no merge_group query in an hour with nothing new;
- the pass schedule: auto mode is a full pass once a day and incremental
  otherwise, a pull request merged between two runs appears on the next one,
  the listing carries `since`, and stored rows are skipped; the stale-format
  slice reads old rows straight from pr_events between listings;
- freshness: never, fresh and stale, plus the pass history in
  pr_backfill_runs;
- the four miss states (open, not_yet_fetched, missing, outside_window),
  including the read-only live lookup and its cache;
- the endpoint: index + funnel, one pull request, missing DB, clamping,
  invalid input;
- the dashboard contract: the real response resolves every selector the
  dashboard queries.

Fixtures live in fixtures/ci_observe_prs/. The window is pinned with
backfill(now=...) so the tests never race the clock.
"""

from __future__ import annotations

import json
import sqlite3
import sys
import threading
import urllib.request
from datetime import UTC, datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import requests

from helpers import FakeGitHub, FakeResponse, iso, setup_arrays

# The scripts put their own directory on sys.path when they load; a test
# module may load before any of them has, so the directory goes on here
# too, the way test_ci_observe_logs.py does it.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from ci_observe_phases import FilterRefused  # noqa: E402


if TYPE_CHECKING:
    from ci_observe_prs import CIObservePRs

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "ci_observe_prs"
DASHBOARDS_DIR = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"
DASHBOARD_FILE = DASHBOARDS_DIR / "ci-observe-pull-requests.json"

NOW = datetime(2026, 10, 15, tzinfo=UTC)
DAYS = 30
REPO = "osac"
RETENTION_START = NOW - timedelta(days=DAYS)
REPOS_PATH = "/orgs/osac-project/repos?per_page=100&type=all"


# ---------------------------------------------------------------------------
# Harness
# ---------------------------------------------------------------------------
def load_fixture(name):
    return json.loads((FIXTURES / f"{name}.json").read_text())


def pulls_path(since):
    """A closed-PR listing bounded by updated_at, the `since` the backfill
    sends on every pass."""
    return f"/repos/osac-project/{REPO}/pulls?state=closed&sort=updated&direction=desc&per_page=100&since={iso(since)}"


def open_pulls_path(since):
    """An open-PR listing bounded by updated_at, the population the open
    queue path reads on every pass."""
    return f"/repos/osac-project/{REPO}/pulls?state=open&sort=updated&direction=desc&per_page=100&since={iso(since)}"


PULLS_PATH = pulls_path(RETENTION_START)


def oldest_pending():
    """The earliest created_at among the three fixture pull requests. The
    merge_group query starts there: a queue entry cannot predate its PR."""
    return min(
        datetime.fromisoformat(load_fixture(name)["pr"]["created_at"].replace("Z", "+00:00"))
        for name in ("merged_pr", "ejected_pr", "closed_pr")
    )


def merge_runs_path(now=NOW):
    return runs_window_path(oldest_pending(), now)


def runs_window_path(since, until):
    return f"/repos/osac-project/{REPO}/actions/runs?event=merge_group&created={iso(since)}..{iso(until)}&per_page=100"


class FakeAPI:
    """The exporter-shaped API surface the backfill uses: _get, _post (the
    lifecycle GraphQL query) and headers."""

    def __init__(self, github):
        self.github = github
        self.headers = {}

    def _get(self, url):
        return self.github.get(url)

    def _post(self, url, body):
        return self.github.post(url, body)


def refused_teams_response(graph, remaining=4990):
    """The answer to a token that may not read the organization's teams:
    every team null, one FORBIDDEN error per team, the rest of the data."""
    reviews = [{**node, "onBehalfOf": {"nodes": [None for _ in (node.get("onBehalfOf") or {}).get("nodes") or []]}}
               for node in graph["reviews"]["nodes"]]
    requests_ = [{**node, "requestedReviewer": None} for node in graph["reviewRequests"]["nodes"]]
    errors = [
        {"type": "FORBIDDEN", "message": "Resource not accessible by personal access token",
         "path": ["repository", "pullRequest", "reviews", "nodes", index, "onBehalfOf", "nodes", 0]}
        for index, node in enumerate(graph["reviews"]["nodes"]) if (node.get("onBehalfOf") or {}).get("nodes")
    ] + [
        {"type": "FORBIDDEN", "message": "Resource not accessible by personal access token",
         "path": ["repository", "pullRequest", "reviewRequests", "nodes", index, "requestedReviewer"]}
        for index, _ in enumerate(graph["reviewRequests"]["nodes"])
    ]
    pull = {**graph, "reviews": {"nodes": reviews}, "reviewRequests": {"nodes": requests_}}
    return FakeResponse(payload={
        "data": {"rateLimit": {"cost": 1, "remaining": remaining}, "repository": {"pullRequest": pull}},
        "errors": errors or [{"type": "FORBIDDEN", "message": "Resource not accessible by personal access token",
                              "path": ["repository", "pullRequest", "reviews", "nodes", 0, "onBehalfOf"]}],
    })


def graphql_response(graph, remaining=4990):
    """The GraphQL answer for one pull request, as GitHub wraps it."""
    return FakeResponse(
        payload={"data": {"rateLimit": {"cost": 1, "remaining": remaining}, "repository": {"pullRequest": graph}}}
    )


def route_pr(github, fixture, number=None):
    number = number or fixture["pr"]["number"]
    github.add(
        f"/repos/osac-project/{REPO}/issues/{number}/timeline?per_page=100", FakeResponse(payload=fixture["timeline"])
    )
    github.add(
        f"/repos/osac-project/{REPO}/pulls/{number}/reviews?per_page=100", FakeResponse(payload=fixture["reviews"])
    )
    github.add(
        f"/repos/osac-project/{REPO}/pulls/{number}/commits?per_page=100", FakeResponse(payload=fixture["commits"])
    )
    if "graph" in fixture:
        github.add_graphql(REPO, number, graphql_response(fixture["graph"]))


@pytest.fixture
def fixtures():
    return [load_fixture("merged_pr"), load_fixture("ejected_pr"), load_fixture("closed_pr")]


@pytest.fixture
def github(wfe):
    fake = FakeGitHub(wfe.API_URL)
    for fixture in [load_fixture("merged_pr"), load_fixture("ejected_pr"), load_fixture("closed_pr")]:
        route_pr(fake, fixture)
    fake.add(REPOS_PATH, FakeResponse(payload=[{"name": REPO}]))
    fake.add(
        PULLS_PATH,
        FakeResponse(payload=[load_fixture(name)["pr"] for name in ("merged_pr", "ejected_pr", "closed_pr")]),
    )
    # The open pull request listing the open queue path reads: empty by
    # default, so a pass that lists no open pull request costs one call.
    fake.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[]))
    fake.add(
        merge_runs_path(),
        FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
    )
    return fake


@pytest.fixture(autouse=True)
def fixed_clock(prs, monkeypatch):
    """Pin the read path to NOW. `get_json` defaults to the wall clock, and a
    test whose window depends on today would expire."""
    original = prs.CIObservePRs.get_json

    def get_json(self, params, now=None):
        return original(self, params, NOW if now is None else now)

    monkeypatch.setattr(prs.CIObservePRs, "get_json", get_json)


@pytest.fixture
def service(prs, github, tmp_path, monkeypatch):
    # The live lookup cache is module-level so the exporter's per-request
    # CIObservePRs shares it. Start every test from a cold cache.
    prs._LIVE_PR_CACHE.clear()
    # The store's world is the two repositories the page shows; the tests
    # work with one.
    monkeypatch.setattr(prs, "PRS_REPOS", (REPO,))
    return prs.CIObservePRs(db_file=str(tmp_path / "prs.db"), api=FakeAPI(github))


def run_backfill(service, **kwargs):
    # The parser tests describe one full pass; the schedule behaviour has its
    # own section and asks for mode explicitly.
    kwargs.setdefault("days", DAYS)
    kwargs.setdefault("now", NOW)
    kwargs.setdefault("mode", "full")
    return service.backfill(**kwargs)


def pull(number, **overrides):
    """A closed-PR listing entry based on the merged_pr fixture."""
    pr = dict(load_fixture("merged_pr")["pr"])
    pr.update({"number": number, **overrides})
    return pr


def rows(service, sql, params=()):
    with sqlite3.connect(service.db_file) as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute(sql, params)]


def pr_row(service, number):
    return rows(service, "SELECT * FROM pr_events WHERE number = ?", (number,))[0]


def attempts(service, number):
    return rows(service, "SELECT * FROM pr_queue_attempts WHERE number = ? ORDER BY started_at", (number,))


def seed_jobs(service, entries, pr=101):
    """A workflow-exporter job history next to prs.db, with the columns the
    runs lookup reads. entries are (id, run_id, workflow, event, head_sha,
    created_at, conclusion) tuples; everything else takes a default."""
    db_file = Path(service.db_file).parent / "workflow-exporter.db"
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS jobs ("
            "id INTEGER PRIMARY KEY, repo TEXT, workflow TEXT, display_name TEXT, category TEXT,"
            "branch TEXT, pr_url TEXT, pr_display TEXT, status TEXT, conclusion TEXT, event TEXT,"
            "trigger TEXT, duration_s INTEGER, duration TEXT, actor TEXT, url TEXT, created_at TEXT,"
            "updated_at TEXT, run_number INTEGER, run_attempt INTEGER, failed_step TEXT, steps_json TEXT,"
            "failure_reason TEXT, runner_name TEXT, head_sha TEXT, run_id TEXT)"
        )
        for job_id, run_id, workflow, event, head_sha, created_at, conclusion in entries:
            # A merge-group row carries the entry's real queue branch -- the
            # only place GitHub names the pull request a queue run belongs
            # to -- and the live read links a pull request's attempts by it.
            branch = (
                f"gh-readonly-queue/main/pr-{pr}-{head_sha[:12]}" if event == "merge_group" else "branch"
            )
            conn.execute(
                "INSERT INTO jobs (id, repo, workflow, display_name, category, branch, pr_display, status,"
                " conclusion, event, trigger, duration_s, url, created_at, updated_at, run_number,"
                " run_attempt, failed_step, steps_json, failure_reason, runner_name, head_sha, run_id)"
                " VALUES (?, 'osac', ?, ?, 'e2e', ?, ?, 'completed', ?, ?, ?, 600,"
                " ?, ?, ?, 1, 1, '', '[]', '', 'runner-1', ?, ?)",
                (
                    job_id,
                    workflow,
                    f"osac / {workflow}",
                    branch,
                    f"#{pr}",
                    conclusion,
                    event,
                    event,
                    f"https://github.com/osac-project/osac/actions/runs/{run_id}",
                    created_at,
                    created_at,
                    head_sha,
                    str(run_id),
                ),
            )


# ---------------------------------------------------------------------------
# Parser: the three fixtures
# ---------------------------------------------------------------------------
class TestParser:
    def test_merged_pull_request_stage_durations(self, service):
        summary = run_backfill(service)
        assert summary["prs_stored"] == 3
        assert summary["attempts_stored"] == 5

        row = pr_row(service, 101)
        assert row["state"] == "merged"
        assert row["final_stage"] == "merged"
        assert row["author"] == "author1"
        assert row["labels"] == "ok-to-test"
        assert row["commit_count"] == 3
        assert row["review_count"] == 3
        assert row["review_request_count"] == 1
        # Bot reviews do not start the authoring stage and cannot approve.
        assert row["first_review_at"] == "2026-10-01T10:20:00Z"
        assert row["first_approval_at"] == "2026-10-01T10:50:00Z"
        # Enqueued is the start of the first merge_group run.
        assert row["queued_at"] == "2026-10-01T11:00:00Z"
        assert row["authoring_seconds"] == 20 * 60
        assert row["review_seconds"] == 30 * 60
        assert row["waiting_seconds"] == 10 * 60
        assert row["queue_seconds"] == 34 * 60
        assert row["merged_seconds"] == 60
        assert row["total_seconds"] == 95 * 60

    def test_measured_stages_sum_to_the_total(self, service: CIObservePRs) -> None:
        """The queue ends at the last attempt and the merge starts there, so
        the five stages account for the whole life without overlap."""
        run_backfill(service)
        row = pr_row(service, 101)
        measured = sum(
            row[key]
            for key in ("authoring_seconds", "review_seconds", "waiting_seconds", "queue_seconds", "merged_seconds")
        )
        assert abs(measured - row["total_seconds"]) <= 60

    def test_merged_pull_request_keeps_both_attempts(self, service):
        run_backfill(service)
        first, second = attempts(service, 101)
        assert first["run_id"] == 5001
        assert first["ejected"] == 1
        assert first["ejection_kind"] == "check_failed"
        assert first["reason_source"] == "comment"
        assert "e2e / vmaas" in first["ejection_reason"]
        assert first["comment_author"] == "github-actions[bot]"
        assert first["comment_at"] == "2026-10-01T11:07:00Z"
        assert second["run_id"] == 5002
        assert second["ejected"] == 0
        assert second["ejection_reason"] == ""
        assert second["reason_source"] == ""

    def test_two_workflows_on_one_queue_entry_are_one_attempt(self, service):
        """One queue entry starts several workflows at one head_sha. Grouping
        them keeps a clean pass from looking like an ejection."""
        run_backfill(service)
        first, second = attempts(service, 101)

        assert first["run_id"] == 5001
        assert json.loads(first["run_ids"]) == [5001, 5003]
        assert first["conclusion"] == "failure"
        assert first["started_at"] == "2026-10-01T11:00:00Z"
        assert first["completed_at"] == "2026-10-01T11:05:00Z"

        assert second["run_id"] == 5002
        assert json.loads(second["run_ids"]) == [5002]

    def test_merged_via_is_stored(self, service):
        """How a merged pull request merged, saved per row: queue when the
        entry GitHub merged is the one the merger enqueued, person when a
        human merged around (or without) the queue. A merged row without
        either signal says so instead of guessing."""
        run_backfill(service)
        merged = pr_row(service, 101)
        # The fixture carries no merger anywhere; the passing entry that
        # preceded the merge by a minute is the evidence, and it is enough.
        assert merged["merged_via"] == "queue"
        assert merged["merged_by"] is None
        closed = pr_row(service, 102)
        assert closed["merged_via"] is None
        assert closed["merged_by"] is None
        ejected = pr_row(service, 103)
        # A passed entry ten minutes before the merge is not the one GitHub
        # merged; the GraphQL timeline naming no queue entries either, the
        # row says it cannot tell.
        assert ejected["merged_via"] is None

    def test_merged_via_person_when_a_human_merged_directly(self, service, github):
        fixture = load_fixture("merged_pr")
        pr = dict(fixture["pr"])
        pr.update({"number": 105, "html_url": fixture["pr"]["html_url"].replace("101", "105")})
        timeline = [
            event for event in fixture["timeline"] if event.get("event") not in ("merged", "commented")
        ] + [{"event": "merged", "created_at": "2026-10-01T11:35:00Z", "actor": {"login": "human3"}}]
        github.add(
            f"/repos/osac-project/{REPO}/issues/105/timeline?per_page=100",
            FakeResponse(payload=timeline),
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/105/reviews?per_page=100",
            FakeResponse(payload=fixture["reviews"]),
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/105/commits?per_page=100",
            FakeResponse(payload=fixture["commits"]),
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/105",
            FakeResponse(payload=pr),
        )
        github.add_graphql(REPO, 105, graphql_response(fixture["graph"]))
        github.add(PULLS_PATH, FakeResponse(payload=[pr]))

        run_backfill(service)

        row = pr_row(service, 105)
        assert row["merged_by"] == "human3"
        assert row["merged_via"] == "person"

    def test_merged_via_person_when_a_human_merged_around_the_queue(self, service, github):
        """The stuck-queue case: the author re-enqueued repeatedly, a person
        merged anyway. GitHub's own actor is that person, and the queue's
        enqueuer is left behind."""
        fixture = load_fixture("lifecycle_pr")
        pr = dict(fixture["pr"])
        timeline = [
            event for event in fixture["timeline"] if event.get("event") != "merged"
        ] + [{"event": "merged", "created_at": "2026-10-05T16:00:00Z", "actor": {"login": "human5"}}]
        github.add(
            f"/repos/osac-project/{REPO}/issues/104/timeline?per_page=100", FakeResponse(payload=timeline)
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/104/reviews?per_page=100", FakeResponse(payload=fixture["reviews"])
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/104/commits?per_page=100", FakeResponse(payload=fixture["commits"])
        )
        github.add_graphql(REPO, 104, graphql_response(fixture["graph"]))
        github.add(PULLS_PATH, FakeResponse(payload=[pr]))
        created = datetime.fromisoformat(pr["created_at"].replace("Z", "+00:00"))
        github.add(
            runs_window_path(created, NOW),
            FakeResponse(payload={"total_count": 0, "workflow_runs": []}),
        )

        run_backfill(service)
        row = pr_row(service, 104)
        assert row["merged_by"] == "human5"
        assert row["merged_via"] == "person"

    def test_merged_via_is_null_when_no_one_is_named_as_the_merger(self, service, github):
        """The queue's own history says the pull request rode it, but neither
        the PR payload nor the timeline names the merger: there is nothing to
        compare the enqueuer against, so the row stays not-measured."""
        fixture = load_fixture("lifecycle_pr")
        pr = dict(fixture["pr"])
        pr["number"] = 107
        timeline = [
            event for event in fixture["timeline"] if event.get("event") != "merged"
        ]  # no merged event at all: no actor, no merger
        github.add(
            f"/repos/osac-project/{REPO}/issues/107/timeline?per_page=100", FakeResponse(payload=timeline)
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/107/reviews?per_page=100", FakeResponse(payload=fixture["reviews"])
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/107/commits?per_page=100", FakeResponse(payload=fixture["commits"])
        )
        github.add_graphql(REPO, 107, graphql_response(fixture["graph"]))
        github.add(PULLS_PATH, FakeResponse(payload=[pr]))
        created = datetime.fromisoformat(pr["created_at"].replace("Z", "+00:00"))
        github.add(
            runs_window_path(created, NOW),
            FakeResponse(payload={"total_count": 0, "workflow_runs": []}),
        )

        run_backfill(service)

        row = pr_row(service, 107)
        assert row["merged_by"] is None
        assert row["merged_via"] is None

    @staticmethod
    def _runs_with_passed_completed_at(github, completed_at):
        """The merged_pr queue run set, with the passing entry's completion
        moved: the queue survives only inside the slack around the merge."""
        created = datetime.fromisoformat(load_fixture("merged_pr")["pr"]["created_at"].replace("Z", "+00:00"))
        runs = json.loads(json.dumps(load_fixture("merge_group_runs")["runs"]))
        for run in runs:
            if run["id"] == 5002:
                run["updated_at"] = completed_at
        github.add(runs_window_path(created, NOW),
                   FakeResponse(payload={"total_count": len(runs), "workflow_runs": runs}))

    def test_a_passed_entry_completed_exactly_at_the_merge_is_the_queue(self, service, github):
        self._runs_with_passed_completed_at(github, "2026-10-01T11:35:00Z")
        run_backfill(service)
        assert pr_row(service, 101)["merged_via"] == "queue"

    def test_a_passed_entry_completed_after_the_merge_is_not_evidence(self, service, github):
        self._runs_with_passed_completed_at(github, "2026-10-01T11:36:00Z")
        run_backfill(service)
        assert pr_row(service, 101)["merged_via"] is None

    def test_merged_via_person_when_the_queue_let_go_before_the_merger(self, service, github):
        """The reviewer's blind spot: the last enqueuer is the same person
        who merged, and the plain actor rule would say queue. But the queue
        removed the pull request after its final entry -- an ejection, more
        than the slack before the merge -- and a person merged what the
        queue had let go. The removal timeline is the evidence."""
        fixture = load_fixture("lifecycle_pr")
        pr = dict(fixture["pr"])
        pr["number"] = 108
        # The merger is author4, the last enqueuer: the actor rule alone
        # cannot tell this from a queue merge.
        timeline = [
            event for event in fixture["timeline"] if event.get("event") != "merged"
        ] + [{"event": "merged", "created_at": "2026-10-05T16:00:00Z", "actor": {"login": "author4"}}]
        graph = json.loads(json.dumps(fixture["graph"]))
        # The final entry is 15:12; the queue ejected it at 15:20, and the
        # person merged at 16:00 -- a removal the queue never undoes.
        graph["timelineItems"]["nodes"].append({
            "__typename": "RemovedFromMergeQueueEvent",
            "actor": {"login": "github"},
            "reason": "FAILED_CHECKS",
            "createdAt": "2026-10-05T15:20:00Z",
        })
        github.add(
            f"/repos/osac-project/{REPO}/issues/108/timeline?per_page=100", FakeResponse(payload=timeline)
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/108/reviews?per_page=100", FakeResponse(payload=fixture["reviews"])
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/108/commits?per_page=100", FakeResponse(payload=fixture["commits"])
        )
        github.add_graphql(REPO, 108, graphql_response(graph))
        github.add(PULLS_PATH, FakeResponse(payload=[pr]))
        created = datetime.fromisoformat(pr["created_at"].replace("Z", "+00:00"))
        github.add(
            runs_window_path(created, NOW),
            FakeResponse(payload={"total_count": 0, "workflow_runs": []}),
        )

        run_backfill(service)

        row = pr_row(service, 108)
        assert row["merged_by"] == "author4"
        assert row["merged_via"] == "person"

    def test_merged_via_queue_forgets_the_merge_own_removal(self, service, github):
        """The removal GitHub records when the queue merges -- reason
        merged, in the slack before merged_at -- is the merge itself, not
        evidence the queue let go: the actor rule answers queue."""
        fixture = load_fixture("lifecycle_pr")
        pr = dict(fixture["pr"])
        pr["number"] = 109
        timeline = [
            event for event in fixture["timeline"] if event.get("event") != "merged"
        ] + [{"event": "merged", "created_at": "2026-10-05T16:00:00Z", "actor": {"login": "author4"}}]
        graph = json.loads(json.dumps(fixture["graph"]))
        # The fixture's own ejection (13:50) sits before the final entry
        # (15:12) -- a re-queue cadence, not evidence against this merge.
        graph["timelineItems"]["nodes"].append({
            "__typename": "RemovedFromMergeQueueEvent",
            "actor": {"login": "github"},
            "reason": "merged",
            "createdAt": "2026-10-05T15:59:00Z",
        })
        github.add(
            f"/repos/osac-project/{REPO}/issues/109/timeline?per_page=100", FakeResponse(payload=timeline)
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/109/reviews?per_page=100", FakeResponse(payload=fixture["reviews"])
        )
        github.add(
            f"/repos/osac-project/{REPO}/pulls/109/commits?per_page=100", FakeResponse(payload=fixture["commits"])
        )
        github.add_graphql(REPO, 109, graphql_response(graph))
        github.add(PULLS_PATH, FakeResponse(payload=[pr]))
        created = datetime.fromisoformat(pr["created_at"].replace("Z", "+00:00"))
        github.add(
            runs_window_path(created, NOW),
            FakeResponse(payload={"total_count": 0, "workflow_runs": []}),
        )

        run_backfill(service)

        row = pr_row(service, 109)
        assert row["merged_by"] == "author4"
        assert row["merged_via"] == "queue"

    def test_closed_pull_request_has_no_queue_history(self, service):
        run_backfill(service)
        row = pr_row(service, 102)
        assert row["state"] == "closed"
        assert row["final_stage"] == "closed in review"
        assert row["merged_at"] is None
        assert row["first_approval_at"] is None
        assert row["queued_at"] is None
        assert row["queue_seconds"] is None
        assert row["merged_seconds"] is None
        assert row["authoring_seconds"] == 30 * 60
        assert row["review_seconds"] is None  # no approval: unknown, not zero
        assert row["total_seconds"] == 3 * 60 * 60
        assert attempts(service, 102) == []

    def test_ejected_attempts_and_run_conclusion_fallback(self, service):
        run_backfill(service)
        ejected = attempts(service, 103)
        assert [attempt["run_id"] for attempt in ejected] == [5101, 5102, 5103]
        assert ejected[0]["ejection_kind"] == "check_failed"
        assert ejected[0]["reason_source"] == "comment"
        assert "removed from the merge queue" in ejected[0]["ejection_reason"]
        # The cancelled attempt has no comment: the reason is the run itself.
        assert ejected[1]["conclusion"] == "cancelled"
        assert ejected[1]["ejection_kind"] == "cancelled"
        assert ejected[1]["reason_source"] == "run"
        assert ejected[1]["ejection_reason"] == "merge_group entry (run 5102) concluded cancelled"
        assert ejected[2]["ejected"] == 0

    def test_unrelated_merge_group_run_is_not_attached(self, service):
        run_backfill(service)
        attached = {attempt["run_id"] for number in (101, 102, 103) for attempt in attempts(service, number)}
        assert attached == {5001, 5002, 5101, 5102, 5103}
        assert 5999 not in attached

    def test_comment_can_link_a_run_named_for_another_pull_request(self, prs, service, fixtures):
        """One merge group carries up to four pull requests; its branch names
        one. A queue comment that links the run adds the others."""
        runs = load_fixture("merge_group_runs")["runs"]
        timeline = [
            {
                "event": "commented",
                "created_at": "2026-10-03T09:16:00Z",
                "user": {"login": "github-actions[bot]", "type": "Bot"},
                "body": (
                    "Removed from the merge queue after https://github.com/osac-project/osac/actions/runs/5999 failed."
                ),
            }
        ]
        built = service._build_attempts(REPO, 101, runs, timeline)
        assert 5999 in [attempt["run_id"] for attempt in built]
        assert [attempt["run_id"] for attempt in built] == [5001, 5002, 5999]

    def test_e2e_counts_read_the_exporter_job_history(self, prs, github, tmp_path):
        """Every E2E run of the pull request counts: the pull_request rows, the
        merge-queue rows and the suite runs the decision starts with
        workflow_dispatch, which name the pull request only in their run
        name. A retest is a run beyond the first of its suite; a version is
        a distinct commit its pull-request runs tested."""
        jobs_db = tmp_path / "workflow-exporter.db"
        with sqlite3.connect(jobs_db) as conn:
            conn.execute(
                "CREATE TABLE jobs (id INTEGER PRIMARY KEY, repo TEXT, pr_display TEXT, category TEXT, event TEXT,"
                " workflow TEXT, conclusion TEXT, head_sha TEXT, failure_reason TEXT)"
            )
            conn.executemany(
                "INSERT INTO jobs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (1, REPO, "", "e2e", "workflow_dispatch", "E2E suite · vmaas · #101 · aaaaaaa", "failure",
                     "main1", ""),
                    (2, REPO, "", "e2e", "workflow_dispatch", "E2E suite · vmaas · #101 · bbbbbbb", "success",
                     "main2", ""),
                    (3, REPO, "", "e2e", "workflow_dispatch", "E2E suite · caas · #101 · bbbbbbb", "success",
                     "main2", ""),
                    (4, REPO, "#101", "e2e", "merge_group", "E2E vmaas (merge queue)", "success", "merge", ""),
                    (5, REPO, "", "e2e", "workflow_dispatch", "E2E suite · vmaas · #1010 · ccccccc", "success",
                     "main3", ""),
                    (6, REPO, "#101", "e2e", "pull_request", "E2E caas-gate", "failure", "x", "gate"),
                    (7, REPO, "#102", "e2e", "pull_request", "E2E VMaaS Full Install", "success", "ddd", ""),
                ],
            )
        service = prs.CIObservePRs(db_file=str(tmp_path / "prs.db"), api=FakeAPI(github))
        run_backfill(service)
        first = pr_row(service, 101)
        assert (first["e2e_runs"], first["e2e_failures"], first["e2e_retests"], first["e2e_versions"]) == (4, 1, 2, 2)
        assert first["retest_count"] == 2
        assert (pr_row(service, 102)["e2e_runs"], pr_row(service, 102)["retest_count"]) == (1, 0)

    def test_retest_count_is_unknown_without_a_jobs_db(self, service):
        run_backfill(service)
        assert pr_row(service, 101)["retest_count"] is None


# ---------------------------------------------------------------------------
# Idempotency and API cost
# ---------------------------------------------------------------------------
class TestBackfill:
    def test_api_cost_is_one_pass_per_pull_request(self, service, github):
        summary = run_backfill(service)
        # 1 closed-PR page + 1 open-PR page + 1 merge_group runs page, then
        # timeline + reviews + commits for each of the three pull requests.
        # The org listing is gone: the world is PRS_REPOS, no call.
        assert summary["api_calls"] == 12
        assert github.count(merge_runs_path()) == 1

    def test_second_run_stores_nothing(self, service, github):
        run_backfill(service)
        before = rows(service, "SELECT * FROM pr_events ORDER BY number")
        attempts_before = rows(service, "SELECT * FROM pr_queue_attempts ORDER BY run_id")
        calls_before = len(github.calls)

        summary = run_backfill(service)

        assert summary["prs_stored"] == 0
        assert summary["prs_skipped"] == 3
        assert rows(service, "SELECT * FROM pr_events ORDER BY number") == before
        assert rows(service, "SELECT * FROM pr_queue_attempts ORDER BY run_id") == attempts_before
        # The two listings only -- closed and open -- with nothing new in
        # either: no per-PR fetch and no merge_group query.
        assert len(github.calls) - calls_before == 2

    def test_force_rewrites_in_place(self, service):
        run_backfill(service)
        run_backfill(service, force=True)
        assert len(rows(service, "SELECT * FROM pr_events")) == 3
        assert len(rows(service, "SELECT * FROM pr_queue_attempts")) == 5

    def test_failed_page_leaves_the_pull_request_unstored(self, service, github):
        broken = f"/repos/osac-project/{REPO}/pulls/102/reviews?per_page=100"
        github.add(broken, FakeResponse(500, text="boom"))

        summary = run_backfill(service)

        assert summary["prs_stored"] == 2
        assert summary["prs_failed"] == 1
        assert rows(service, "SELECT number FROM pr_events ORDER BY number") == [{"number": 101}, {"number": 103}]
        # The next run retries only the missing pull request. Its queue window
        # starts at that pull request's creation, not at the oldest of three.
        github.add(broken, FakeResponse(payload=load_fixture("closed_pr")["reviews"]))
        github.add(
            runs_window_path(datetime(2026, 10, 2, 9, tzinfo=UTC), NOW),
            FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
        )
        second = run_backfill(service)
        assert second["prs_stored"] == 1
        assert pr_row(service, 102)["state"] == "closed"

    def test_network_timeout_is_a_gap_not_a_crash(self, service, github):
        """One timeout must not end the daily run before the other pull
        requests are stored; the affected one is retried next time."""
        broken = f"/repos/osac-project/{REPO}/issues/102/timeline?per_page=100"
        github.add(broken, requests.Timeout("timed out"))

        summary = run_backfill(service)

        assert summary["prs_stored"] == 2
        assert summary["prs_failed"] == 1
        assert [row["number"] for row in rows(service, "SELECT number FROM pr_events ORDER BY number")] == [101, 103]

    def test_failed_merge_group_query_leaves_pull_requests_unstored(self, service, github):
        """A transient failure on the runs query must not be written down as
        'no queue history'; the next run retries it."""
        healthy = FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]})
        github.add(merge_runs_path(), FakeResponse(500, text="boom"))

        summary = run_backfill(service)

        assert summary["prs_stored"] == 0
        assert summary["prs_failed"] == 3
        assert rows(service, "SELECT number FROM pr_events") == []

        github.add(merge_runs_path(), healthy)
        retry = run_backfill(service)
        assert retry["prs_stored"] == 3
        assert retry["attempts_stored"] == 5

    def test_merge_group_window_is_split_at_the_result_cap(self, service, github):
        """A busy window is split until each query fits, so runs past
        GitHub's list cap are not silently dropped. The window starts at the
        oldest pending pull request, not at the retention cutoff: a queue
        entry cannot predate the pull request that entered it."""
        start = datetime.fromisoformat(load_fixture("merged_pr")["pr"]["created_at"].replace("Z", "+00:00"))
        middle = start + (NOW - start) / 2
        top = runs_window_path(start, NOW)
        left = runs_window_path(start, middle)
        right = runs_window_path(middle, NOW)
        github.add(top, FakeResponse(payload={"total_count": 950, "workflow_runs": []}))
        github.add(
            left, FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]})
        )
        github.add(right, FakeResponse(payload={"total_count": 0, "workflow_runs": []}))

        summary = run_backfill(service)

        assert github.count(top) == 1
        assert github.count(left) == 1
        assert github.count(right) == 1
        assert summary["attempts_stored"] == 5

    def test_an_existing_attempt_table_gains_run_ids(self, prs, github, tmp_path):
        """A database written before grouping keeps its rows and gains the
        new column in place."""
        db_file = tmp_path / "prs.db"
        with sqlite3.connect(db_file) as conn:
            conn.execute("CREATE TABLE pr_queue_attempts (repo TEXT, number INTEGER, run_id INTEGER)")

        service = prs.CIObservePRs(db_file=str(db_file), api=FakeAPI(github))
        service._init_db()

        with sqlite3.connect(db_file) as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(pr_queue_attempts)")}
        assert "run_ids" in columns

    def test_rate_limit_budget_stops_the_run(self, service, github):
        limit = {"remaining": "50"}
        original_get = github.get

        def limited(url, **kwargs):
            response = original_get(url, **kwargs)
            response.headers["X-RateLimit-Remaining"] = limit["remaining"]
            return response

        github.get = limited
        summary = run_backfill(service)

        assert summary["rate_limit_remaining"] == 50
        assert "rate limit" in summary["stopped_early"]
        # The listing itself landed below the floor, so the next request
        # (the merge-group runs) is not sent and no pull request is stored.
        assert summary["prs_stored"] == 0

    def test_the_rest_floor_defaults_to_the_module_constant(self, prs, github, tmp_path):
        service = prs.CIObservePRs(
            db_file=str(tmp_path / "prs.db"), api=FakeAPI(github)
        )
        assert service.rate_limit_floor == prs.MIN_RATE_LIMIT_REMAINING

    def test_a_custom_rest_floor_stops_at_equality(self, prs, github, tmp_path):
        service = prs.CIObservePRs(
            db_file=str(tmp_path / "prs.db"),
            api=FakeAPI(github),
            rate_limit_floor=300,
        )
        assert service.rate_limit_floor == 300

        service.rate_limit_remaining = 301
        assert service._budget_floor_reason() == ""
        service.rate_limit_remaining = 300
        assert "300" in service._budget_floor_reason()
        service.rate_limit_remaining = 299
        assert "299" in service._budget_floor_reason()

        # A custom instance must not change the module's default.
        assert prs.MIN_RATE_LIMIT_REMAINING == 200

    def test_a_request_at_the_floor_is_not_sent(self, prs, github, tmp_path):
        service = prs.CIObservePRs(
            db_file=str(tmp_path / "prs.db"),
            api=FakeAPI(github),
            rate_limit_floor=300,
        )
        service.rate_limit_remaining = 300
        before = list(github.calls)

        with pytest.raises(prs.GitHubRateLimited):
            service._get(f"{prs.API_URL}/repos/osac-project/osac/pulls?state=closed")

        assert github.calls == before

    def test_coverage_context_passes_its_reserve_to_pr_backfill(
        self, prs, tmp_path
    ):
        import ci_observe_recover as recover

        conn = sqlite3.connect(":memory:")
        try:
            context = recover.build_context(
                conn,
                str(tmp_path / "exporter.db"),
                str(tmp_path / "trends.db"),
                str(tmp_path / "prs.db"),
                reserve=2750,
            )
        finally:
            conn.close()

        assert context.budget.reserve == 2750
        assert context.prs.rate_limit_floor == 2750
        assert prs.MIN_RATE_LIMIT_REMAINING == 200


# ---------------------------------------------------------------------------
# Incremental passes
# ---------------------------------------------------------------------------
class TestHourly:
    """The timer fires every ten minutes. A full pass is daily; every other
    pass lists only what changed, minus a two-hour overlap, and spends no
    call at all on the merge queue when there is nothing to store."""

    def test_auto_is_full_then_incremental(self, service, github):
        first = run_backfill(service, mode="auto")
        assert first["mode"] == "full"
        assert first["since"] == iso(RETENTION_START)

        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        second = run_backfill(service, mode="auto", now=NOW + timedelta(hours=1))

        assert second["mode"] == "incremental"
        assert second["since"] == iso(NOW - timedelta(hours=2))
        assert github.count(pulls_path(NOW - timedelta(hours=2))) == 1

    def test_a_full_pass_runs_again_after_a_day(self, service, github):
        run_backfill(service, mode="auto")
        for hour in range(1, 26):
            # coverage before run `hour` is NOW + (hour - 1); the listing
            # floor is that minus the two-hour overlap.
            github.add(pulls_path(NOW + timedelta(hours=hour - 3)), FakeResponse(payload=[]))
            summary = run_backfill(service, mode="auto", now=NOW + timedelta(hours=hour))

        assert summary["mode"] == "full", "24 hours after the last full pass, the daily pass is due again"

    def test_pr_merged_between_runs_appears_next_hour(self, service, github):
        """The regression this section exists for: a pull request merged at
        10:10 was absent until the next day. With the ten-minute pass it is
        stored on the 10:15 run."""
        run_backfill(service, mode="auto")
        run_at = NOW + timedelta(hours=1)
        merged_at = iso(NOW + timedelta(minutes=10))
        new_pr = pull(
            104,
            title="Merged between two runs",
            created_at=iso(NOW - timedelta(hours=2)),
            updated_at=merged_at,
            merged_at=merged_at,
            closed_at=merged_at,
        )
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[new_pr]))
        route_pr(github, load_fixture("merged_pr"), number=104)
        github.add(
            runs_window_path(NOW - timedelta(hours=2), run_at),
            FakeResponse(payload={"total_count": 0, "workflow_runs": []}),
        )

        summary = run_backfill(service, mode="incremental", now=run_at)

        assert summary["prs_stored"] == 1
        row = pr_row(service, 104)
        assert row["merged_at"] == merged_at
        document = service.get_json({"number": ["104"], "repo": [REPO]}, now=run_at)
        assert document["pr_state"] == "stored"
        assert document["freshness"]["last_fetched_at"] == iso(run_at)

    def test_an_idle_hour_stays_under_thirty_api_calls(self, service, github):
        run_backfill(service, mode="auto")
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        calls_before = len(github.calls)

        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        assert summary["api_calls"] == len(github.calls) - calls_before
        assert summary["api_calls"] <= 30
        # The two PR listings, closed and open; no merge_group window and no
        # org listing.
        assert summary["api_calls"] == 2
        assert sum(1 for call in github.calls if "event=merge_group" in call) == 1

    def test_force_still_lists_the_full_window(self, service, github):
        """--force refetches stored rows, which needs the whole retention
        window; an incremental listing would only see the last hours."""
        run_backfill(service, mode="auto")
        run_at = NOW + timedelta(hours=1)
        github.add(
            runs_window_path(oldest_pending(), run_at),
            FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
        )

        summary = run_backfill(service, mode="auto", force=True, now=run_at)

        assert summary["mode"] == "full"
        assert summary["since"] == iso(run_at - timedelta(days=DAYS))

    def test_stored_pull_requests_in_the_overlap_are_skipped(self, service, github):
        run_backfill(service, mode="auto")
        stored = [load_fixture(name)["pr"] for name in ("merged_pr", "ejected_pr", "closed_pr")]
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=stored))
        calls_before = len(github.calls)

        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        assert summary["prs_stored"] == 0
        assert summary["prs_skipped"] == 3
        # The two listings only -- closed and open; no per-PR pages and no
        # merge_group window for already stored rows.
        assert len(github.calls) - calls_before == 2

    def test_a_failed_listing_does_not_advance_coverage(self, service, github):
        run_backfill(service, mode="auto")
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(500, text="boom"))

        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        assert summary["ok"] is False
        assert summary["listing_complete"] is False
        assert service._coverage_until() == iso(NOW)

    def test_the_backfill_covers_exactly_the_page_repositories_and_lists_no_org(self, service, github):
        """The store's world is the two repositories the Pull requests page
        shows; the organization is never listed. Listing it walked into
        osac-ci-artifacts, whose pull requests this token may not list, and
        stalled every pass from 2026-11-16 to 2026-11-21."""
        summary = run_backfill(service, mode="auto")

        assert summary["listing_complete"] is True
        assert summary["ok"] is True
        assert summary["stopped_early"] == ""
        assert service._coverage_until() == iso(NOW)
        assert all("/orgs/" not in call for call in github.calls)

    def test_an_unfiltered_index_claims_no_author_filter(self, service):
        """The row loop once rebound the `author` filter parameter, so every
        unfiltered index document carried a bogus 'Filtered: author <the
        newest pull request's author>.' note -- three reviewers saw three
        different names in one evening, and the document's author field lied
        with them."""
        run_backfill(service)

        clean = service.get_json({"days": [str(DAYS)]}, now=NOW)
        assert clean["prs"], "the seeded window holds pull requests"
        assert not [note for note in clean["notes"] if note.startswith("Filtered")]
        assert clean["author"] == ""

        author = clean["authors"][0]["author"]
        filtered = service.get_json({"days": [str(DAYS)], "author": [author]}, now=NOW)
        assert f"Filtered: author {author}." in filtered["notes"]
        assert filtered["author"] == author
        assert len(filtered["prs"]) < len(clean["prs"])


# ---------------------------------------------------------------------------
# The stale-format slice: old rows, read between listings
# ---------------------------------------------------------------------------
def parse_iso(moment):
    return datetime.fromisoformat(moment.replace("Z", "+00:00"))


def seed_stale_row(service, number, ended, *, queued=None, version=4):
    """A row an earlier record format left: written directly, as the era's
    own pass would have stored it. `ended` is the row's merged_at and
    closed_at -- what the slice orders by."""
    with sqlite3.connect(service.db_file) as conn:
        conn.execute(
            "INSERT INTO pr_events (repo, number, title, state, opened_at, queued_at, merged_at,"
            " closed_at, authoring_seconds, record_version, fetched_at)"
            " VALUES (?, ?, 'an older-format row', 'merged', ?, ?, ?, ?, 100, ?, '2026-09-30T00:00:00Z')",
            (REPO, number, ended, queued, ended, ended, version),
        )


class TestStaleSlice:
    """A row stored before the current record format is invisible to an
    incremental listing -- GitHub last updated it long ago -- and the full
    pass reaches it only in listing order, where every newer row of every
    repository ahead of it in PRS_REPOS is refreshed first. The 2026-12-12
    merged_via backfill showed both: osac-test-infra's NULL rows sat behind
    about thirteen hundred osac rows at a hundred a day. So every pass also
    refetches a bounded, per-repository slice read straight from the
    database."""

    def test_a_stale_row_is_refetched_between_listings(self, service, github, prs):
        run_backfill(service, mode="full")
        row = pr_row(service, 101)
        with sqlite3.connect(service.db_file) as conn:
            conn.execute(
                "UPDATE pr_events SET record_version = 4, merged_via = NULL, merged_by = NULL"
                " WHERE number = 101"
            )
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        # The slice's own reads: the pull request object, then the pages the
        # listing path also uses. Nothing else is routed for it, so the test
        # fails loud if the slice invents a different path.
        github.add(f"/repos/osac-project/{REPO}/pulls/101",
                   FakeResponse(payload=load_fixture("merged_pr")["pr"]))
        github.add(
            runs_window_path(
                parse_iso(row["queued_at"]) - prs.LEGACY_SLICE_SLACK,
                parse_iso(load_fixture("merged_pr")["pr"]["merged_at"]) + prs.LEGACY_SLICE_SLACK,
            ),
            FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
        )

        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        refetched = pr_row(service, 101)
        assert refetched["record_version"] == prs.RECORD_VERSION
        assert refetched["merged_via"] is not None, "the new format's columns are filled, not NULL forever"
        assert summary["prs_stored"] == 1
        assert summary["repos"][0]["stale_remaining"] == 0
        # One fetch of the pull request, one queue-run window -- and the
        # window starts at the row's own queue life, not at its creation or
        # the retention floor.
        assert github.count(f"/repos/osac-project/{REPO}/pulls/101") == 1
        assert github.count(runs_window_path(
            parse_iso(row["queued_at"]) - prs.LEGACY_SLICE_SLACK,
            parse_iso(load_fixture("merged_pr")["pr"]["merged_at"]) + prs.LEGACY_SLICE_SLACK,
        )) == 1

    def test_the_slice_is_bounded_newest_first_and_fair_per_repository(self, service, prs, monkeypatch):
        monkeypatch.setattr(prs, "LEGACY_SLICE_PER_REPO", 2)
        service._init_db()
        seed_stale_row(service, 201, "2026-10-14T18:00:00Z")
        seed_stale_row(service, 202, "2026-10-13T18:00:00Z")
        seed_stale_row(service, 203, "2026-10-12T18:00:00Z")
        with sqlite3.connect(service.db_file) as conn:
            conn.execute(
                "INSERT INTO pr_events (repo, number, title, state, opened_at, merged_at, closed_at,"
                " authoring_seconds, record_version, fetched_at)"
                " VALUES ('osac-test-infra', 301, 'an older-format row', 'merged', '2026-10-02T00:00:00Z',"
                " '2026-10-02T12:00:00Z', '2026-10-02T12:00:00Z', 100, 4, '2026-09-30T00:00:00Z')"
            )

        assert [row["number"] for row in service._stale_slice_rows(REPO)] == [201, 202]
        # The smaller repository's share exists no matter how many rows the
        # bigger one holds: that share is what osac-test-infra waited days
        # for in the 2026-12-12 backfill.
        assert [row["number"] for row in service._stale_slice_rows("osac-test-infra")] == [301]

        service.refresh_old = True
        assert [row["number"] for row in service._stale_slice_rows(REPO)] == [201, 202, 203]

    def test_a_row_whose_read_fails_stays_in_the_older_format_and_retries(self, service, github):
        run_backfill(service, mode="full")
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = 4, merged_via = NULL WHERE number = 101")
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        # The single pull request is not routed: the read fails, and nothing
        # may be written over it -- a row read without its queue history
        # reads as final in the current format.
        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        assert summary["repos"][0]["prs_failed"] == 1
        assert summary["repos"][0]["stale_remaining"] == 1
        assert pr_row(service, 101)["merged_via"] is None
        assert summary["ok"] is False

        github.add(f"/repos/osac-project/{REPO}/pulls/101",
                   FakeResponse(payload=load_fixture("merged_pr")["pr"]))
        github.add(
            runs_window_path(
                parse_iso(pr_row(service, 101)["queued_at"]) - timedelta(hours=1),
                parse_iso(load_fixture("merged_pr")["pr"]["merged_at"]) + timedelta(hours=1),
            ),
            FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
        )
        # The failed pass covered its (empty) listing, so the retry pass's
        # overlap floor moved forward with it.
        github.add(pulls_path(NOW - timedelta(hours=1)), FakeResponse(payload=[]))
        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=2))
        assert summary["prs_failed"] == 0
        assert pr_row(service, 101)["merged_via"] is not None

    def test_a_slice_that_spends_the_budget_stops_the_pass_before_the_listing(self, service, github):
        run_backfill(service, mode="full")
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = 4, merged_via = NULL WHERE number = 101")
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        github.add(f"/repos/osac-project/{REPO}/pulls/101",
                   FakeResponse(payload=load_fixture("merged_pr")["pr"]))
        github.add(
            runs_window_path(
                parse_iso(pr_row(service, 101)["queued_at"]) - timedelta(hours=1),
                parse_iso(load_fixture("merged_pr")["pr"]["merged_at"]) + timedelta(hours=1),
            ),
            FakeResponse(payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}),
        )
        listing_calls = sum(1 for call in github.calls if "/pulls?" in call)
        limit = {"remaining": "150"}
        original_get = github.get

        def remaining_after(url, **kwargs):
            response = original_get(url, **kwargs)
            response.headers["X-RateLimit-Remaining"] = limit["remaining"]
            return response

        # The REST floor is hit as the slice reads its rows: the pass must
        # stop there, not carry on into the listing on a spent budget.
        github.get = remaining_after

        summary = run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        assert "stale-format slice" in summary["stopped_early"]
        assert "rate limit remaining 150" in summary["stopped_early"]
        assert summary["listing_complete"] is False
        assert sum(1 for call in github.calls if "/pulls?" in call) == listing_calls
        assert service._coverage_until() == iso(NOW)


# ---------------------------------------------------------------------------
# pr_backfill_runs: what each pass did
# ---------------------------------------------------------------------------
class TestBackfillRuns:
    def test_each_pass_is_recorded(self, service):
        run_backfill(service, mode="full")

        [run] = rows(service, "SELECT * FROM pr_backfill_runs")
        assert run["ran_at"] == iso(NOW)
        assert run["mode"] == "full"
        assert run["window_from"] == iso(RETENTION_START)
        assert run["window_to"] == iso(NOW)
        assert (run["stored"], run["skipped"], run["failed"]) == (3, 0, 0)
        # The closed-PR page, the open-PR page and the merge_group runs page,
        # then timeline + reviews + commits for each of the three pull requests.
        assert run["api_calls"] == 12
        assert run["rate_limit_remaining"] is None
        assert run["stopped_early"] == ""
        assert run["listing_complete"] == 1
        assert run["ok"] == 1

    def test_a_stopped_pass_does_not_advance_coverage(self, service, github):
        """A pass that stops before it read every repository did not cover
        its window. Coverage stays where it was, so the pull requests it
        missed read "not fetched yet" instead of "missing", and a full pass
        that stopped here is retried on the next hour."""
        limit = {"remaining": "50"}
        original_get = github.get

        def limited(url, **kwargs):
            response = original_get(url, **kwargs)
            response.headers["X-RateLimit-Remaining"] = limit["remaining"]
            return response

        github.get = limited
        summary = run_backfill(service, mode="full")

        [run] = rows(service, "SELECT * FROM pr_backfill_runs")
        assert run["listing_complete"] == 0
        assert run["ok"] == 0
        assert "rate limit" in run["stopped_early"]
        assert summary["ok"] is False
        assert service._coverage_until() is None
        assert service._full_pass_due(NOW + timedelta(hours=1)) is True

    def test_a_repository_filtered_pass_does_not_move_org_coverage(self, service, github, prs):
        """--repo reads one repository. It must not advance org-wide
        coverage or count as the day's full pass."""
        run_backfill(service, mode="full")  # the real org-wide pass
        coverage = service._coverage_until()

        filtered = prs.CIObservePRs(db_file=service.db_file, api=FakeAPI(github), repos=[REPO])
        run_at = NOW + timedelta(hours=6)
        # Route the URL this pass actually asks for, so it reads the listing
        # successfully and the only reason coverage stays put is the filter.
        github.add(pulls_path(run_at - timedelta(days=DAYS)), FakeResponse(payload=[]))
        run_backfill(filtered, mode="full", now=run_at)

        [latest] = rows(service, "SELECT * FROM pr_backfill_runs ORDER BY id DESC LIMIT 1")
        assert latest["listing_complete"] == 0
        assert latest["ok"] == 0
        assert "org-wide coverage did not advance" in latest["stopped_early"]
        assert "the pull request listing failed" not in latest["stopped_early"]
        assert service._coverage_until() == coverage
        assert service._full_pass_due(run_at + timedelta(hours=19)) is True

    def test_an_incremental_pass_is_recorded_with_its_since(self, service, github):
        run_backfill(service, mode="auto")
        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))

        latest = rows(service, "SELECT * FROM pr_backfill_runs ORDER BY id DESC LIMIT 1")[0]
        assert latest["mode"] == "incremental"
        assert latest["window_from"] == iso(NOW - timedelta(hours=2))
        assert latest["window_to"] == iso(NOW + timedelta(hours=1))
        assert latest["ok"] == 1


# ---------------------------------------------------------------------------
# Freshness
# ---------------------------------------------------------------------------
class TestFreshness:
    def test_never(self, service):
        doc = service.get_json({"days": ["30"]}, now=NOW)

        assert doc["freshness"]["state"] == "never"
        assert doc["last_fetched_at"] is None
        assert doc["coverage_until"] is None
        assert doc["next_run_at"] == iso(NOW.replace(minute=5))
        assert "has not run yet" in doc["freshness"]["message"]

    def test_fresh_and_stale(self, service):
        run_backfill(service, mode="full")

        fresh = service.get_json({"days": ["30"]}, now=NOW + timedelta(minutes=20))
        assert fresh["freshness"]["state"] == "fresh"
        assert fresh["freshness"]["age_seconds"] == 20 * 60
        assert fresh["freshness"]["coverage_until"] == iso(NOW)
        assert fresh["last_fetched_at"] == iso(NOW)
        assert fresh["next_run_at"] == iso(NOW + timedelta(minutes=25))
        assert iso(NOW) in fresh["freshness"]["message"]
        assert "20 min ago" in fresh["freshness"]["message"]

        stale = service.get_json({"days": ["30"]}, now=NOW + timedelta(hours=3))
        assert stale["freshness"]["state"] == "stale"
        assert any("stale" in note for note in stale["notes"])

    def test_the_message_binds_to_last_fetched_at(self, service, github):
        """The dashboard text is built from the same field the panel shows,
        so the two cannot disagree about when the backfill last ran."""
        run_backfill(service, mode="full")
        early = service.get_json({}, now=NOW + timedelta(minutes=5))
        assert early["freshness"]["last_fetched_at"] == iso(NOW)
        assert f"last ran at {iso(NOW)}" in early["freshness"]["message"]

        github.add(pulls_path(NOW - timedelta(hours=2)), FakeResponse(payload=[]))
        run_backfill(service, mode="incremental", now=NOW + timedelta(hours=1))
        late = service.get_json({}, now=NOW + timedelta(minutes=65))

        assert late["freshness"]["last_fetched_at"] == iso(NOW + timedelta(hours=1))
        assert late["freshness"]["last_fetched_at"] != early["freshness"]["last_fetched_at"]
        assert f"last ran at {iso(NOW + timedelta(hours=1))}" in late["freshness"]["message"]

    def test_freshness_follows_the_coverage_age_not_the_last_run(self, service):
        """A pass whose listing keeps failing still writes a row, so
        the last-run time stays current while the data does not. The page
        must call that stale, or it reports days-old data as fresh."""
        service._init_db()
        with sqlite3.connect(service.db_file) as conn:
            conn.execute(
                "INSERT INTO pr_backfill_runs (ran_at, mode, window_from, window_to, stored, skipped,"
                " failed, api_calls, rate_limit_remaining, stopped_early, listing_complete, ok)"
                " VALUES (?, 'full', ?, ?, 0, 0, 0, 0, NULL, '', 0, 0)",
                (iso(NOW), iso(NOW - timedelta(days=DAYS)), iso(NOW)),
            )
            conn.execute(
                "INSERT INTO pr_backfill_runs (ran_at, mode, window_from, window_to, stored, skipped,"
                " failed, api_calls, rate_limit_remaining, stopped_early, listing_complete, ok)"
                " VALUES (?, 'full', ?, ?, 3, 0, 0, 12, NULL, '', 1, 1)",
                (iso(NOW - timedelta(hours=6)), iso(NOW - timedelta(days=DAYS)), iso(NOW - timedelta(hours=6))),
            )

        doc = service.get_json({"days": ["30"]}, now=NOW + timedelta(minutes=10))

        assert doc["freshness"]["last_fetched_at"] == iso(NOW)
        assert doc["freshness"]["coverage_until"] == iso(NOW - timedelta(hours=6))
        assert doc["freshness"]["coverage_age_seconds"] >= 6 * 3600
        assert doc["freshness"]["state"] == "stale"

    def test_the_next_run_is_the_next_slot_on_the_ten_minute_grid(self, service):
        run_backfill(service, mode="full")

        doc = service.get_json({}, now=NOW + timedelta(hours=2, minutes=7))
        assert doc["next_run_at"] == iso(NOW + timedelta(hours=2, minutes=15))

    def test_a_database_without_the_pass_table_reads_as_never(self, prs, tmp_path):
        """A prs.db written before this change has no pr_backfill_runs. The
        read path says never and must not fail until the next pass."""
        db_file = tmp_path / "prs.db"
        prs.CIObservePRs(db_file=str(db_file))._init_db()
        with sqlite3.connect(db_file) as conn:
            conn.execute("DROP TABLE pr_backfill_runs")

        service = prs.CIObservePRs(db_file=str(db_file), api=None)
        index = service.get_json({"days": ["30"]}, now=NOW)
        one = service.get_json({"number": ["101"]}, now=NOW)

        assert index["freshness"]["state"] == "never"
        assert index["prs"] == []
        assert one["pr_state"] == "missing"
        assert "no GitHub access" in one["pr_state_message"] or "no answer" in one["pr_state_message"]


# ---------------------------------------------------------------------------
# The four miss states
# ---------------------------------------------------------------------------
def route_live_pr(github, number, **overrides):
    payload = {
        "number": number,
        "state": "closed",
        "title": f"Live pull request {number}",
        "user": {"login": "author1"},
        "html_url": f"https://github.com/osac-project/{REPO}/pull/{number}",
        "labels": [{"name": "ok-to-test"}],
        "created_at": "2026-10-01T10:00:00Z",
        "updated_at": "2026-10-20T00:00:00Z",
        "merged_at": None,
        "closed_at": None,
    }
    payload.update(overrides)
    github.add(f"/repos/osac-project/{REPO}/pulls/{number}", FakeResponse(payload=payload))


class TestStates:
    def detail(self, service, number, now, repo=REPO):
        return service.get_json({"number": [str(number)], "repo": [repo]}, now=now)

    def test_open(self, service, github):
        run_backfill(service, mode="full")
        route_live_pr(github, 200, state="open")

        doc = self.detail(service, 200, NOW + timedelta(minutes=20))

        assert doc["pr_state"] == "open"
        assert doc["source"] == "live"
        assert doc["pr"]["state"] == "open"
        assert doc["pr"]["title"] == "Live pull request 200"
        assert "is open" in doc["pr_state_message"]

    def test_not_yet_fetched(self, service, github):
        run_backfill(service, mode="full")
        merged_at = iso(NOW + timedelta(minutes=10))
        route_live_pr(github, 201, state="closed", merged_at=merged_at, closed_at=merged_at)

        doc = self.detail(service, 201, NOW + timedelta(minutes=20))

        assert doc["pr_state"] == "not_yet_fetched"
        assert doc["source"] == "live"
        assert merged_at in doc["pr_state_message"]
        assert doc["next_run_at"] in doc["pr_state_message"]

    def test_a_stopped_pass_makes_its_pull_requests_not_yet_fetched(self, service, github):
        """A stopped pass did not cover its window, so an absent pull request
        inside that window is a delay with a next run, not a gap."""
        limit = {"remaining": "50"}
        original_get = github.get

        def limited(url, **kwargs):
            response = original_get(url, **kwargs)
            response.headers["X-RateLimit-Remaining"] = limit["remaining"]
            return response

        github.get = limited
        run_backfill(service, mode="full")
        ended = "2026-10-02T12:00:00Z"  # inside the window the pass listed
        route_live_pr(github, 202, state="closed", merged_at=ended, closed_at=ended)

        doc = self.detail(service, 202, NOW)

        assert doc["pr_state"] == "not_yet_fetched"
        assert "next backfill run" in doc["pr_state_message"]

    def test_a_failed_live_lookup_is_cached_for_a_few_seconds(self, service, github):
        """Every detail panel refreshes. While GitHub returns 403, a refresh
        must not spend the shared budget again on each panel."""
        run_backfill(service, mode="full")
        path = f"/repos/osac-project/{REPO}/pulls/206"
        github.add(path, FakeResponse(403, text="rate limited"))
        before = github.count(path)

        first = self.detail(service, 206, NOW)
        second = self.detail(service, 206, NOW)

        assert first["pr_state"] == second["pr_state"] == "missing"
        assert "HTTP 403" in first["pr_state_message"]
        assert github.count(path) == before + 1

    def test_missing_without_a_live_answer(self, service):
        run_backfill(service, mode="full")

        doc = self.detail(service, 203, NOW)

        assert doc["pr_state"] == "missing"
        assert doc["source"] == "none"
        assert "no pull request #203" in doc["pr_state_message"]

    def test_a_repository_that_is_not_a_name_is_never_requested(self, service, github):
        """repo comes from the query string. A path segment there would move
        the live lookup, made with the shared token, to another repository."""
        run_backfill(service, mode="full")
        before = len(github.calls)

        doc = self.detail(service, 205, NOW, repo="../../repos/other-org/private-repo")

        assert doc["pr_state"] == "missing"
        assert "not a repository name" in doc["pr_state_message"]
        assert len(github.calls) == before

    def test_outside_window(self, prs, service, github):
        run_backfill(service, mode="full")
        ended = iso(NOW - timedelta(days=prs.PRS_HISTORY_DAYS, hours=1))
        route_live_pr(github, 204, state="closed", merged_at=ended, closed_at=ended)

        doc = self.detail(service, 204, NOW)

        assert doc["pr_state"] == "outside_window"
        assert "retention" in doc["pr_state_message"]

    def test_every_document_lists_the_four_states(self, service, github):
        run_backfill(service, mode="full")
        route_live_pr(github, 205, state="open")

        document = self.detail(service, 205, NOW)

        assert [state["state"] for state in document["states"]] == [
            "open",
            "not_yet_fetched",
            "missing",
            "outside_window",
        ]
        assert all(state["message"] for state in document["states"])

    def test_a_stored_pull_request_is_not_a_miss(self, service):
        run_backfill(service, mode="full")

        doc = self.detail(service, 101, NOW)

        assert doc["pr_state"] == "stored"
        assert doc["source"] == "store"
        assert "Stored from the backfill" in doc["pr_state_message"]

    def test_the_live_lookup_is_read_only_and_cached(self, service, github):
        run_backfill(service, mode="full")
        route_live_pr(github, 206, state="open")
        path = f"/repos/osac-project/{REPO}/pulls/206"

        self.detail(service, 206, NOW)
        self.detail(service, 206, NOW)

        assert github.count(path) == 1, "the second read must come from the cache"
        assert rows(service, "SELECT number FROM pr_events WHERE number = 206") == []


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
class TestHelpers:
    def test_merge_queue_branch_parsing(self, prs):
        assert prs.merge_queue_pr_number("gh-readonly-queue/main/pr-42-abc123") == 42
        assert prs.merge_queue_pr_number("gh-readonly-queue/release/4.20/pr-7-deadbeef") == 7
        assert prs.merge_queue_pr_number("gh-readonly-queue/main/pr-42") is None
        assert prs.merge_queue_pr_number("main") is None

    def test_comment_body_is_one_clean_line(self, prs):
        body = "**The merge queue failed** for this pull request.\n\nSee [the run](https://x)."
        assert prs.clean_comment_body(body) == "The merge queue failed for this pull request."

    def test_ejection_kind_prefers_the_failed_check(self, prs):
        assert prs.ejection_kind("failure", "removed from the merge queue because a check failed") == "check_failed"
        assert prs.ejection_kind("cancelled", "") == "cancelled"
        assert prs.ejection_kind("failure", "the run timed out after 60 minutes") == "timed_out"
        assert prs.ejection_kind("success", "removed from the merge queue") == "removed"
        assert prs.ejection_kind("", "") == "unknown"

    def test_is_merge_bookkeeping(self, prs):
        """The rule the ejection count is built on, each line pinned by the
        pull request that was observed to break the line before it."""
        merged_at = datetime(2026, 12, 9, 9, 23, 49, tzinfo=UTC)
        removed_at = datetime(2026, 12, 9, 9, 23, 39, tzinfo=UTC)
        # GitHub stamps its own merge-time removal with reason "merged";
        # teardown ejections of other entries read "failed checks".
        assert prs.is_merge_bookkeeping(removed_at, merged_at, "eranco74", "eranco74",
                                        "github-merge-queue[bot]", "merged")
        # #2677: the queue bot ten seconds before the merge it performed,
        # attributed to the entry's last enqueuer -- bookkeeping.
        assert prs.is_merge_bookkeeping(removed_at, merged_at, "eranco74", "eranco74",
                                        "github-merge-queue[bot]", "")
        # #935: a bot ejection, then a hand merge seventeen seconds later by
        # someone who is not the enqueuer -- an ejection.
        assert not prs.is_merge_bookkeeping(
            datetime(2026, 12, 9, 15, 35, 50, tzinfo=UTC), datetime(2026, 12, 9, 15, 36, 7, tzinfo=UTC),
            "omer-vishlitzky", "danmanor", "github-merge-queue[bot]", "failed checks")
        # #3155: a person taking their entry out nine seconds before
        # hand-merging it -- an ejection, whoever merged and however soon.
        assert not prs.is_merge_bookkeeping(
            datetime(2026, 12, 15, 14, 28, 40, tzinfo=UTC), datetime(2026, 12, 15, 14, 28, 49, tzinfo=UTC),
            "omer-vishlitzky", "omer-vishlitzky", "omer-vishlitzky", "")
        # A legacy row, the names never read: the five-minute slack stands
        # until the next full pass refetches it.
        assert prs.is_merge_bookkeeping(datetime(2026, 12, 9, 9, 20, 0, tzinfo=UTC), merged_at,
                                        None, "", "github-merge-queue[bot]", "")
        # Without a merge, or beyond the slack, there is nothing to be.
        assert not prs.is_merge_bookkeeping(removed_at, None, "eranco74", "eranco74",
                                            "github-merge-queue[bot]", "")
        assert not prs.is_merge_bookkeeping(datetime(2026, 12, 9, 9, 10, 0, tzinfo=UTC), merged_at,
                                            "eranco74", "eranco74", "github-merge-queue[bot]", "")
        # The stamp stands on a legacy row whose actor was never read.
        assert prs.is_merge_bookkeeping(removed_at, merged_at, "eranco74", "eranco74", "", "merged")

    def test_entry_conclusion_names_the_real_failure(self, prs):
        assert prs._entry_conclusion([{"conclusion": "cancelled"}, {"conclusion": "failure"}]) == "failure"
        assert prs._entry_conclusion([{"conclusion": "success"}, {"conclusion": "skipped"}]) == "success"
        assert prs._entry_conclusion([{"conclusion": "success"}, {"conclusion": None}]) == ""

    def test_missing_boundary_is_never_zero(self, prs):
        assert prs.seconds_between(None, "2026-10-01T10:00:00Z") is None
        assert prs.seconds_between("2026-10-01T10:00:00Z", None) is None
        assert prs.seconds_between("2026-10-01T10:00:00Z", "2026-10-01T10:01:00Z") == 60

    def test_percentile_matches_linear_interpolation(self, prs):
        assert prs.percentile([], 50) is None
        assert prs.percentile([600, 1200, 1800], 50) == 1200
        assert prs.percentile([600, 1200, 1800], 95) == 1740
        assert prs.percentile([100], 95) == 100

    def test_final_stage_names_where_a_closed_pr_stopped(self, prs):
        assert prs.final_stage("merged", "a", "b", "c") == "merged"
        assert prs.final_stage("closed", "a", "b", "c") == "closed in queue"
        assert prs.final_stage("closed", "a", "b", None) == "closed after approval"
        assert prs.final_stage("closed", "a", None, None) == "closed in review"
        assert prs.final_stage("closed", None, None, None) == "closed in authoring"


# ---------------------------------------------------------------------------
# Endpoint document
# ---------------------------------------------------------------------------
class TestEndpointDocument:
    @pytest.fixture
    def filled(self, service):
        run_backfill(service)
        return service

    def test_index_lists_recent_pull_requests(self, filled):
        doc = filled.get_json({"days": [str(DAYS)]})

        assert doc["mode"] == "index"
        assert doc["days"] == DAYS
        assert [pr["number"] for pr in doc["prs"]] == [103, 102, 101]
        first = doc["prs"][0]
        assert first["repo"] == REPO
        assert first["final_stage"] == "merged"
        assert first["author"] == "author3"
        assert first["url"] == "https://github.com/osac-project/osac/pull/103"
        assert first["queue_attempt_count"] == 3
        # One failed attempt and one cancelled one: the cancelled entry was
        # re-queued, the pull request was not ejected for it.
        assert first["ejected_attempt_count"] == 1
        assert first["requeued_attempt_count"] == 1
        assert first["age_display"]
        assert first["option_label"].startswith("#103 · merged · ")
        # Attempt outcomes are derived from the merge_group runs; the
        # window's removal events are GitHub's own, and say who removed.
        assert "An attempt's outcome is derived" in doc["derivation"]["ejections"]
        assert "removed-from-merge-queue event" in doc["derivation"]["ejection_events"]
        assert "github-merge-queue[bot]" in doc["derivation"]["ejection_events"]

    def test_kpis_count_the_windows_ejection_events(self, filled):
        """Ejection events are GitHub's own removed-from-merge-queue events
        inside the window, the merge's own bookkeeping removal excluded:
        every pull request with queue activity counts -- an open one opened
        long before the window stays counted -- and the split names who
        took the entry out."""
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("DELETE FROM pr_timeline WHERE kind = 'dequeued'")

            def removed(number, seq, at, actor, detail=""):
                conn.execute(
                    "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                    "since_open_s) VALUES (?, ?, ?, ?, 'dequeued', 'Removed from the merge queue', "
                    "?, ?, '', 0)",
                    (REPO, number, seq, at, actor, detail),
                )

            # A bot removal well before PR 101's merge: an ejection. GitHub's
            # GraphQL names the queue without the "[bot]" suffix -- the REST
            # timeline and the web UI show it -- so the store holds the bare
            # login; both spellings are the queue's doing.
            removed(101, 900, "2026-10-01T11:00:00Z", "github-merge-queue", "failed checks")
            # The queue's own removal a second before the merge: bookkeeping.
            removed(101, 901, "2026-10-01T11:34:59Z", "github-merge-queue[bot]", "")
            # GitHub stamps the merge-time removal reason "merged": bookkeeping
            # even when it sits outside the merge-slack window.
            removed(101, 905, "2026-10-01T09:30:00Z", "github-merge-queue", "merged")
            # A person taking their pull request out by hand.
            removed(101, 902, "2026-10-01T11:10:00Z", "author1", "")
            # An open pull request opened months before the window, ejected
            # inside it: counted, although it never appears in the index rows.
            conn.execute(
                "INSERT INTO pr_events (repo, number, state, opened_at, fetched_at) "
                "VALUES (?, 999, 'open', '2026-08-01T00:00:00Z', '2026-10-14T00:00:00Z')",
                (REPO,),
            )
            removed(999, 900, "2026-10-07T10:00:00Z", "github-merge-queue[bot]", "failed checks")
            # The runs-derived fallback carries no actor; still the queue's doing.
            removed(999, 901, "2026-10-07T11:00:00Z", "", "merge_group entry concluded cancelled")
            # Before the window: not counted.
            removed(103, 900, "2026-09-01T00:00:00Z", "github-merge-queue[bot]", "failed checks")

        doc = filled.get_json({"days": [str(DAYS)]})
        kpis = doc["kpis"][0]
        assert kpis["ejection_events"] == 4
        assert kpis["ejection_events_queue"] == 3
        assert kpis["ejection_events_manual"] == 1
        assert kpis["ejection_events_prs"] == 2
        # The reason classes name what the queue removed each entry for;
        # they add up to the same total, split by trust order: who removed
        # it, GitHub's reason text, the runs when the text is missing.
        assert kpis["ejection_events_failed_checks"] == 2
        assert kpis["ejection_events_cancelled_batch"] == 1
        assert kpis["ejection_events_timeout"] == 0
        assert kpis["ejection_events_conflict"] == 0
        assert kpis["ejection_events_other"] == 0
        assert (kpis["ejection_events_failed_checks"] + kpis["ejection_events_cancelled_batch"]
                + kpis["ejection_events_timeout"] + kpis["ejection_events_conflict"]
                + kpis["ejection_events_other"] + kpis["ejection_events_manual"]
                == kpis["ejection_events"])
        assert 999 not in [pr["number"] for pr in doc["prs"]]

    def test_kpis_a_manual_takeout_before_its_own_merge_counts(self, filled):
        """#3155: a person took their entry out and hand-merged it nine
        seconds later. The old five-minute slack read that as the merge's
        own removal; the classifier never treats a person's take-out as
        bookkeeping, whoever merged and however soon."""
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("DELETE FROM pr_timeline WHERE kind = 'dequeued'")
            conn.execute("DELETE FROM pr_timeline WHERE repo = ? AND number = 101 AND kind = 'queued'", (REPO,))
            conn.execute("UPDATE pr_events SET merged_by = 'author1' WHERE repo = ? AND number = 101", (REPO,))
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 800, '2026-10-01T10:00:00Z', 'queued', "
                "'Added to the merge queue', 'author1', '', '', 0)",
                (REPO,),
            )
            # The queue bot ten seconds before the merge, attributed to the
            # enqueuer: bookkeeping, the widest merge-time skew observed
            # (#2677 merged by the queue 10s after its own removal).
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 906, '2026-10-01T11:34:50Z', 'dequeued', "
                "'Removed from the merge queue', 'github-merge-queue[bot]', '', '', 0)",
                (REPO,),
            )
            # A person nine seconds before the merge: an ejection, by hand.
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 907, '2026-10-01T11:34:51Z', 'dequeued', "
                "'Removed from the merge queue', 'author1', '', '', 0)",
                (REPO,),
            )
        kpis = filled.get_json({"days": [str(DAYS)]})["kpis"][0]
        assert kpis["ejection_events"] == 1
        assert kpis["ejection_events_queue"] == 0
        assert kpis["ejection_events_manual"] == 1

    def test_kpis_an_ejection_then_a_hand_merge_counts(self, filled):
        """#935: the queue bot took the entry out, and seventeen seconds
        later a person who was not the enqueuer merged it by hand. GitHub
        attributes every queue merge to the enqueuer, so a merge in another
        name is not the queue's and the removal is an ejection -- which the
        old five-minute slack would have read as bookkeeping."""
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("DELETE FROM pr_timeline WHERE kind = 'dequeued'")
            conn.execute("DELETE FROM pr_timeline WHERE repo = ? AND number = 101 AND kind = 'queued'", (REPO,))
            conn.execute(
                "UPDATE pr_events SET merged_by = 'omer-vishlitzky' WHERE repo = ? AND number = 101",
                (REPO,),
            )
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 800, '2026-10-01T10:00:00Z', 'queued', "
                "'Added to the merge queue', 'danmanor', '', '', 0)",
                (REPO,),
            )
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 906, '2026-10-01T11:34:43Z', 'dequeued', "
                "'Removed from the merge queue', 'github-merge-queue[bot]', 'failed checks', '', 0)",
                (REPO,),
            )
        kpis = filled.get_json({"days": [str(DAYS)]})["kpis"][0]
        assert kpis["ejection_events"] == 1
        assert kpis["ejection_events_queue"] == 1
        assert kpis["ejection_events_failed_checks"] == 1

    def test_kpis_a_legacy_row_keeps_the_merge_slack(self, filled):
        """A row stored before the merger was read has no name to check the
        attribution with, so the queue bot's removal within the five-minute
        slack still reads as bookkeeping until the next full pass refetches
        the row with both names."""
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("DELETE FROM pr_timeline WHERE kind = 'dequeued'")
            conn.execute("DELETE FROM pr_timeline WHERE repo = ? AND number = 101 AND kind = 'queued'", (REPO,))
            conn.execute("UPDATE pr_events SET merged_by = NULL WHERE repo = ? AND number = 101", (REPO,))
            conn.execute(
                "INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                "since_open_s) VALUES (?, 101, 906, '2026-10-01T11:32:00Z', 'dequeued', "
                "'Removed from the merge queue', 'github-merge-queue[bot]', '', '', 0)",
                (REPO,),
            )
        kpis = filled.get_json({"days": [str(DAYS)]})["kpis"][0]
        assert kpis["ejection_events"] == 0

    @pytest.mark.parametrize(
        ("actor", "reason", "kind", "conclusion", "expected"),
        [
            # A person removing their own entry is a take-out by hand,
            # whatever the checks said.
            ("wgordon17", "", "", "", "manual"),
            ("wgordon17", "failed checks", "", "", "manual"),
            # GitHub's own reason text, the spellings it is observed to send.
            ("github-merge-queue[bot]", "failed checks", "", "", "failed_checks"),
            ("github-merge-queue[bot]", "FAILED_CHECKS", "", "", "failed_checks"),
            ("github-merge-queue[bot]", "timed out awaiting CI", "", "", "timeout"),
            ("github-merge-queue[bot]", "conflict with the base branch", "", "", "conflict"),
            ("github-merge-queue[bot]", "branch protection could not be resolved", "", "", "conflict"),
            # GitHub's GraphQL names the queue "github-merge-queue" with no
            # "[bot]" suffix, where REST and the web UI show it: both
            # spellings are the queue's doing, never a person's.
            ("github-merge-queue", "failed checks", "", "", "failed_checks"),
            ("github-merge-queue", "", "", "", "other"),
            # The runs-derived fallback: no actor, no GitHub reason.
            ("", "merge_group entry (run 5102) concluded cancelled", "", "", "cancelled_batch"),
            ("", "merge queue run concluded failure", "check_failed", "", "failed_checks"),
            ("", "merge_group entry timed out", "timed_out", "", "timeout"),
            ("", "", "", "cancelled", "cancelled_batch"),
            ("", "", "check_failed", "", "failed_checks"),
            ("", "", "", "failure", "failed_checks"),
            # What no evidence names keeps its raw text and reads as other.
            ("github-merge-queue[bot]", "", "", "", "other"),
            ("", "", "", "", "other"),
        ],
    )
    def test_the_removal_reason_class_trusts_the_evidence_in_order(
        self, actor, reason, kind, conclusion, expected
    ):
        from ci_observe_prs import removal_reason_class

        assert removal_reason_class(actor, reason, kind, conclusion) == expected


    def test_index_filters_by_repository(self, filled):
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute(
                "INSERT INTO pr_events (repo, number, title, final_stage, opened_at, fetched_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                ("osac-test-infra", 9, "Other repo", "merged", "2026-10-01T00:00:00Z", "2026-10-01T00:00:00Z"),
            )

        doc = filled.get_json({"days": [str(DAYS)], "repo": ["osac-test-infra"]})

        assert [pr["number"] for pr in doc["prs"]] == [9]

    def test_every_index_row_has_a_picker_label(self, filled):
        doc = filled.get_json({"days": [str(DAYS)]})

        for pr in doc["prs"]:
            assert pr["option_label"] == f"#{pr['number']} · {pr['final_stage']} · {pr['title']}"

    def test_each_stage_carries_a_display_duration(self, filled, prs):
        doc = filled.get_json({"number": ["103"], "repo": [REPO], "days": [str(DAYS)]})

        for stage in doc["stages"]:
            assert stage["time_display"] == prs.human_duration(stage["seconds"])
            assert stage["time_display"], stage["stage"]

    def test_index_age_is_the_lifetime_not_the_time_since_opened(self, filled):
        """The column says "opened to merge or close", so a pull request
        merged 95 minutes after it opened is 95 minutes old, however long
        ago that was."""
        by_number = {pr["number"]: pr for pr in filled.get_json({"days": [str(DAYS)]})["prs"]}

        assert by_number[101]["age_seconds"] == by_number[101]["total_seconds"] == 95 * 60
        assert by_number[101]["age_display"] == "1h 35m"

    def test_the_index_also_answers_the_detail_panels(self, filled):
        """The detail panels query the same endpoint with an empty number.
        The index document must carry their roots and the four states, so
        they render an explanation instead of a missing-root error."""
        doc = filled.get_json({"days": [str(DAYS)]})

        assert doc["pr"] is None
        assert doc["stages"] == []
        assert doc["attempts"] == []
        assert [state["state"] for state in doc["states"]] == ["open", "not_yet_fetched", "missing", "outside_window"]

    def test_index_funnel_median_and_p95(self, filled):
        funnel = {row["stage"]: row for row in filled.get_json({"days": [str(DAYS)]})["funnel"]}

        assert set(funnel) == {"authoring", "review", "waiting", "queue", "merged"}
        assert funnel["authoring"]["samples"] == 3
        assert funnel["authoring"]["median_seconds"] == 1200
        assert funnel["authoring"]["p95_seconds"] == 1740
        # The closed PR was never approved, so it contributes to neither
        # review, waiting, queue nor merged.
        assert funnel["review"]["samples"] == 2
        assert funnel["review"]["median_seconds"] == 1500
        assert funnel["queue"]["samples"] == 2
        assert funnel["queue"]["median_seconds"] == 2520
        assert funnel["merged"]["median_seconds"] == 330

    def test_one_pull_request_document(self, filled):
        doc = filled.get_json({"number": ["103"], "repo": [REPO], "days": [str(DAYS)]})

        assert doc["mode"] == "pr"
        assert doc["pr"]["number"] == 103
        assert doc["pr"]["final_stage"] == "merged"
        assert doc["pr"]["queue_history"] == "present"
        assert doc["pr"]["queue_attempt_count"] == 3
        assert doc["pr"]["age_seconds"] == doc["pr"]["total_seconds"] == 2 * 60 * 60
        states = {stage["stage"]: stage["state"] for stage in doc["stages"]}
        assert states == {stage: "measured" for stage in ("authoring", "review", "waiting", "queue", "merged")}
        assert [attempt["run_id"] for attempt in doc["attempts"]] == [5101, 5102, 5103]
        assert doc["attempts"][0]["ejected"] is True
        assert doc["attempts"][0]["capture_url"] == ""
        assert doc["attempts"][0]["ejection"] == "ejected"
        assert doc["attempts"][0]["started_display"] == "03 Oct 09:00"
        assert doc["attempts"][0]["why_url"] == doc["attempts"][0]["comment_url"]
        assert doc["attempts"][1]["why_url"] == doc["attempts"][1]["run_url"]
        assert [attempt["queue_outcome"] for attempt in doc["attempts"]] == ["ejected", "re-queued", "passed"]
        # Why each entry left, as one class a reader can group by: the
        # ejected one failed its own checks, the re-queued one was cancelled
        # with the batch, the passed one merged and left nothing behind.
        assert [attempt["removal_reason"] for attempt in doc["attempts"]] == [
            "failed checks", "cancelled batch", ""
        ]
        assert (doc["pr"]["ejected_attempt_count"], doc["pr"]["requeued_attempt_count"]) == (1, 1)
        assert any("An attempt's outcome is derived" in note for note in doc["notes"])

    def test_the_summary_and_chart_name_measured_stages(self, filled: CIObservePRs) -> None:
        doc = filled.get_json({"number": ["101"], "repo": [REPO], "days": [str(DAYS)]})

        assert doc["summary"] == [
            {"total": "1h 35m", "authoring": "20m", "review": "30m", "waiting": "10m", "queue": "34m",
             "total_s": 5700, "authoring_s": 1200, "review_s": 1800, "waiting_s": 600, "queue_s": 2040}
        ]
        assert doc["chart"] == [
            {
                "category": "PR #101",
                "authoring": 1200,
                "review": 1800,
                "waiting": 600,
                "queue": 2040,
                "merged": 60,
            }
        ]

    def test_the_identity_line_links_and_dates(self, filled: CIObservePRs) -> None:
        pr = filled.get_json({"number": ["101"], "repo": [REPO], "days": [str(DAYS)]})["pr"]

        assert pr["author_url"] == "https://github.com/author1"
        assert pr["repo_url"] == "https://github.com/osac-project/osac"
        assert pr["dates_display"] == "Opened 01 Oct 10:00 · Merged 01 Oct 11:35"

    def test_a_bot_login_goes_into_its_link_unescaped(self, filled: CIObservePRs) -> None:
        """Grafana escapes a data link's "[" and "]" itself; an escaped login
        would arrive as dependabot%255Bbot%255D."""
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("UPDATE pr_events SET author = ? WHERE number = 101", ("dependabot[bot]",))

        pr = filled.get_json({"number": ["101"], "repo": [REPO], "days": [str(DAYS)]})["pr"]

        assert pr["author_url"] == "https://github.com/dependabot[bot]"

    def test_missing_stages_say_not_measured_and_are_absent_from_the_chart(self, filled: CIObservePRs) -> None:
        doc = filled.get_json({"number": ["102"]})

        assert doc["summary"][0]["review"] == "not measured"
        assert doc["summary"][0]["queue"] == "not measured"
        assert (doc["summary"][0]["review_s"], doc["summary"][0]["queue_s"]) == (None, None)
        assert doc["chart"] == [
            {
                "category": "PR #102",
                "authoring": 1800,
                "review": None,
                "waiting": None,
                "queue": None,
                "merged": None,
            }
        ]

    def test_a_normal_stored_pull_request_has_no_status_message(self, filled: CIObservePRs) -> None:
        seed_jobs(filled, [])
        doc = filled.get_json({"number": ["101"], "repo": [REPO], "days": [str(DAYS)]})

        assert doc["status_message"] == ""

    def test_a_missing_pull_request_status_says_why(self, filled: CIObservePRs) -> None:
        doc = filled.get_json({"number": ["999"]})

        assert doc["pr"] is None
        assert doc["status_message"]
        assert doc["status_message"] == doc["pr_state_message"]

    def test_closed_pull_request_says_no_queue_history(self, filled):
        doc = filled.get_json({"number": ["102"]})
        assert doc["pr"]["queue_history"] == "none"
        assert doc["attempts"] == []
        states = {stage["stage"]: stage["state"] for stage in doc["stages"]}
        assert states["merged"] == "not_reached"
        assert states["queue"] == "not_reached"
        assert states["waiting"] == "not_reached"
        assert any("no queue history" in note for note in doc["notes"])

    def test_unknown_number_is_an_empty_document_not_an_error(self, filled):
        doc = filled.get_json({"number": ["999"]})
        assert doc["mode"] == "pr"
        assert doc["pr"] is None
        assert doc["attempts"] == []
        assert "no stored row in the backfill" in doc["notes"][0]

    def test_invalid_number_is_explained(self, filled):
        doc = filled.get_json({"number": ["abc"]})
        assert doc["pr"] is None
        assert "not a pull request number" in doc["notes"][0]

    def test_wrong_repository_returns_empty(self, filled):
        doc = filled.get_json({"number": ["101"], "repo": ["other"]})
        assert doc["pr"] is None

    def test_days_and_end_name_a_window_or_are_refused(self, filled):
        """The insights endpoints refuse a window they cannot answer; the
        pull-request document answers the same way, never silently clamping:
        a clamped window would pass for the one that was asked for."""
        with pytest.raises(FilterRefused) as refused:
            filled.get_json({"days": ["999"]})
        assert "whole number from 1 to 90" in str(refused.value)
        with pytest.raises(FilterRefused):
            filled.get_json({"days": ["0"]})
        with pytest.raises(FilterRefused):
            filled.get_json({"days": ["nonsense"]})
        # A window ending in the past is answered as asked; one the store no
        # longer holds, or that has not happened yet, is refused.
        doc = filled.get_json({"days": ["30"], "end": ["2026-10-01"]})
        assert doc["days"] == 30
        assert doc["about"][0]["window"].endswith("to 2026-10-01 00:00 UTC")
        with pytest.raises(FilterRefused) as refused:
            filled.get_json({"days": ["30"], "end": ["2026-01-01"]})
        assert "starts before the 90 days the store keeps" in str(refused.value)
        with pytest.raises(FilterRefused):
            filled.get_json({"end": ["2030-01-01"]})
        # end names a window; one pull request has none.
        with pytest.raises(FilterRefused):
            filled.get_json({"number": ["101"], "end": ["2026-10-01"]})

    def test_missing_db_is_an_empty_dataset_and_read_only(self, prs, github, tmp_path):
        db_file = tmp_path / "missing" / "prs.db"
        service = prs.CIObservePRs(db_file=str(db_file), api=FakeAPI(github))

        index = service.get_json({"days": ["30"]})
        one = service.get_json({"number": ["101"]})

        assert index["prs"] == []
        assert {row["stage"] for row in index["funnel"]} == {"authoring", "review", "waiting", "queue", "merged"}
        assert all(row["samples"] == 0 for row in index["funnel"])
        assert "has not been backfilled" in index["notes"][0]
        assert index["freshness"]["state"] == "never"
        assert index["last_fetched_at"] is None
        assert index["next_run_at"]
        assert one["pr"] is None
        assert one["pr_state"] == "not_yet_fetched"
        assert "does not exist yet" in one["notes"][-1]
        assert "does not exist yet" in one["status_message"]
        assert not db_file.exists(), "the read path must not create prs.db"

    def test_no_token_or_header_leaks(self, filled):
        body = json.dumps([filled.get_json({}), filled.get_json({"number": ["101"]})])
        assert "PRIVATE_GITHUB_TOKEN" not in body
        assert "Authorization" not in body


# ---------------------------------------------------------------------------
# The pull request's runs
# ---------------------------------------------------------------------------
class TestRuns:
    def test_every_run_is_listed_and_each_commit_is_a_version(self, service):
        run_backfill(service)
        seed_jobs(
            service,
            [
                (1, 9001, "E2E VMaaS Full Install", "pull_request", "a" * 40, "2026-10-01T10:00:00Z", "success"),
                (2, 9002, "E2E vmaas (pull requests)", "pull_request", "b" * 40, "2026-10-02T10:00:00Z", "failure"),
                (3, 9003, "E2E vmaas (merge queue)", "merge_group", "b" * 40, "2026-10-03T10:00:00Z", "success"),
                (4, 9004, "E2E vmaas-gate", "pull_request", "c" * 40, "2026-10-04T10:00:00Z", "failure"),
            ],
        )
        seed_jobs(
            service,
            [(5, 9005, "E2E VMaaS Full Install", "pull_request", "d" * 40, "2026-10-01T10:00:00Z", "success")],
            pr=102,
        )
        doc = service.get_json({"number": ["101"]})

        assert [run["run_id"] for run in doc["runs"]] == ["9003", "9002", "9001"]
        assert [run["version"] for run in doc["runs"]] == ["", 2, 1]
        assert [run["suite"] for run in doc["runs"]] == ["VMaaS", "VMaaS", "VMaaS"]
        assert [run["event"] for run in doc["runs"]] == ["merge_group", "pull_request", "pull_request"]
        # A merge-queue run tests a temporary merge commit, not the PR head:
        # it is not a code version and has no commit link.
        assert doc["runs"][0]["head"] == ""
        assert doc["runs"][0]["commit_url"] == ""
        # The gate row and another pull request's row are not e2e results.
        assert all(run["run_id"] != "9004" for run in doc["runs"])
        assert doc["runs"][0]["recorded"] == ""
        assert doc["runs"][0]["run_url"] == ""

    def test_a_failed_run_names_its_exact_step_and_area(self, service: CIObservePRs) -> None:
        run_backfill(service)
        seed_jobs(
            service,
            [(2, 9002, "E2E vmaas (pull requests)", "pull_request", "b" * 40, "2026-10-02T10:00:00Z", "failure")],
        )
        with sqlite3.connect(Path(service.db_file).parent / "workflow-exporter.db") as conn:
            conn.execute(
                "UPDATE jobs SET failed_step = ?, failure_reason = ? WHERE id = 2",
                (
                    "vmaas / e2e-vmaas-full-install / e2e → Install OSAC; "
                    "vmaas / e2e-vmaas-full-install / test → Run E2E tests",
                    "test",
                ),
            )
        doc = service.get_json({"number": ["101"]})

        # The stored area is "test", so the pytest step wins over the
        # earlier install step even though install is the first entry.
        assert doc["runs"][0]["failed_step_name"] == "Run E2E tests"
        assert doc["runs"][0]["failure_area"] == "test"
        assert doc["runs"][0]["code_display"] == "v1 · " + "b" * 12
        assert doc["runs"][0]["created_display"] == "02 Oct 10:00"
        assert doc["runs"][0]["status_display"] == "failure"
        assert doc["runs"][0]["run_link"] == "https://github.com/osac-project/osac/actions/runs/9002"

        # A non-test area keeps the first failed step.
        with sqlite3.connect(Path(service.db_file).parent / "workflow-exporter.db") as conn:
            conn.execute("UPDATE jobs SET failure_reason = 'setup' WHERE id = 2")
        doc = service.get_json({"number": ["101"]})
        assert doc["runs"][0]["failed_step_name"] == "Install OSAC"

    def test_a_passed_run_has_no_failed_step(self, service: CIObservePRs) -> None:
        run_backfill(service)
        seed_jobs(
            service,
            [(1, 9001, "E2E VMaaS Full Install", "pull_request", "a" * 40, "2026-10-01T10:00:00Z", "success")],
        )
        doc = service.get_json({"number": ["101"]})

        assert doc["runs"][0]["failed_step_name"] == ""
        assert doc["runs"][0]["failure_area"] == ""

    def test_a_missing_duration_is_empty_not_zero(self, service):
        run_backfill(service)
        seed_jobs(
            service,
            [(1, 9001, "E2E VMaaS Full Install", "pull_request", "a" * 40, "2026-10-01T10:00:00Z", "success")],
        )
        with sqlite3.connect(Path(service.db_file).parent / "workflow-exporter.db") as conn:
            conn.execute("UPDATE jobs SET duration_s = NULL WHERE id = 1")
        doc = service.get_json({"number": ["101"]})
        assert doc["runs"][0]["duration_s"] is None
        assert doc["runs"][0]["duration_display"] == ""

    def test_a_pull_request_without_runs_says_why(self, service):
        run_backfill(service)
        seed_jobs(service, [])
        doc = service.get_json({"number": ["102"]})
        assert doc["runs"] == []
        assert "no E2E run" in doc["notes"][-1]

    def test_an_open_pull_request_is_read_from_github_with_stages_and_queue_runs(self, service, github):
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 777, "state": "open", "merged_at": None, "closed_at": None})
        github.add(f"/repos/osac-project/{REPO}/pulls/777", FakeResponse(payload=open_pr))
        route_pr(github, {**fixture, "pr": open_pr}, number=777)
        seed_jobs(
            service,
            [
                (11, 9101, "E2E vmaas (pull requests)", "pull_request", "a" * 40, "2026-10-05T10:00:00Z", "success"),
                (12, 9102, "E2E vmaas (merge queue)", "merge_group", "b" * 40, "2026-10-06T11:00:00Z", "failure"),
                (13, 9103, "E2E caas (merge queue)", "merge_group", "b" * 40, "2026-10-06T11:05:00Z", "success"),
            ],
            pr=777,
        )

        doc = service.get_json({"number": ["777"], "repo": [REPO]})

        assert doc["source"] == "live", (doc.get("pr_state_message"), doc.get("notes"))
        assert doc["pr_state"] == "open"
        assert doc["pr"]["state"] == "open"
        assert doc["pr"]["merged_at"] is None
        # The review history produces the same stages the backfill stores.
        assert [stage["stage"] for stage in doc["stages"]] == [
            "authoring", "review", "waiting", "queue", "merged"
        ]
        assert doc["stages"][1]["state"] == "measured"
        assert doc["pr"]["queued_at"] == "2026-10-06T11:00:00Z"
        assert doc["pr"]["final_stage"] == "open in queue"
        # Queue time runs to the live as-of moment while the pull request is
        # still queued. The stage, the stat and the bar all end there.
        assert doc["pr"]["as_of"] == "2026-10-15T00:00:00Z"
        assert doc["stages"][3]["state"] == "measured"
        assert doc["stages"][3]["end_at"] == "2026-10-15T00:00:00Z"
        assert doc["stages"][3]["seconds"] > 0
        assert doc["summary"][0]["queue"] == doc["stages"][3]["time_display"]
        assert doc["chart"][0]["queue"] == round(doc["stages"][3]["seconds"])
        assert doc["stages"][4]["state"] == "not_reached"
        assert len(doc["runs"]) == 3
        # The queue history comes from the stored merge_group runs. The two
        # workflows of one queue entry share a branch and commit, so they are
        # one attempt; the failed workflow marks it ejected. The rows have
        # the same shape the backfill stores -- integers where it stores
        # integers -- because both paths build them the same way.
        assert len(doc["attempts"]) == 1
        assert doc["attempts"][0]["run_ids"] == [9102, 9103]
        assert doc["attempts"][0]["run_count"] == 2
        assert doc["attempts"][0]["run_id"] == 9102
        assert doc["attempts"][0]["ejected"] is True
        assert doc["attempts"][0]["ejection_kind"] == "check_failed"

    def test_an_approved_pull_request_not_in_the_queue_ends_waiting_at_as_of(
        self, service: CIObservePRs, github: FakeGitHub
    ) -> None:
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 778, "state": "open", "merged_at": None, "closed_at": None})
        github.add(f"/repos/osac-project/{REPO}/pulls/778", FakeResponse(payload=open_pr))
        route_pr(github, {**fixture, "pr": open_pr}, number=778)
        seed_jobs(
            service,
            [(21, 9201, "E2E vmaas (pull requests)", "pull_request", "a" * 40, "2026-10-05T10:00:00Z", "success")],
            pr=778,
        )

        doc = service.get_json({"number": ["778"], "repo": [REPO]})

        waiting = next(stage for stage in doc["stages"] if stage["stage"] == "waiting")
        queue = next(stage for stage in doc["stages"] if stage["stage"] == "queue")
        assert doc["pr"]["as_of"] == "2026-10-15T00:00:00Z"
        assert waiting["state"] == "measured"
        assert waiting["end_at"] == "2026-10-15T00:00:00Z"
        assert waiting["seconds"] > 0
        assert queue["state"] == "not_reached"
        assert doc["summary"][0]["waiting"] == waiting["time_display"]
        assert doc["chart"][0]["waiting"] == round(waiting["seconds"])

    def test_an_unreadable_review_history_does_not_invent_stages(self, service, github):
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 888, "state": "open", "merged_at": None, "closed_at": None})
        # The pull request itself is readable; its timeline is not routed.
        github.add(f"/repos/osac-project/{REPO}/pulls/888", FakeResponse(payload=open_pr))

        doc = service.get_json({"number": ["888"], "repo": [REPO]})

        assert doc["source"] == "live"
        assert doc["pr"]["state"] == "open"
        # An unreadable history is missing, not "never reviewed".
        assert doc["stages"] == []
        assert any("review history could not be read" in note for note in doc["notes"])
        assert "review history could not be read" in doc["status_message"]

    def test_a_live_entry_that_only_its_ci_run_failed_is_ejected(
        self, service: CIObservePRs, github: FakeGitHub
    ) -> None:
        """The known gap, closed: an open pull request's queue attempts come
        from every merge_group workflow of its entries -- the CI gate
        included -- not from the E2E rows alone. Before, an entry that only
        its CI run failed read as passed, and one whose suites never
        started vanished."""
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 778, "state": "open", "merged_at": None, "closed_at": None})
        github.add(f"/repos/osac-project/{REPO}/pulls/778", FakeResponse(payload=open_pr))
        route_pr(github, {**fixture, "pr": open_pr}, number=778)
        seed_jobs(service, [], pr=778)
        # One queue entry whose only failed workflow is the CI gate: a
        # category the E2E-only query the live path used to make never saw.
        db_file = Path(service.db_file).parent / "workflow-exporter.db"
        with sqlite3.connect(db_file) as conn:
            for run_id, workflow, category, conclusion in (
                (9201, "CI", "ci", "failure"),
                (9202, "jira-reference", "checks", "success"),
                (9203, "E2E vmaas (merge queue)", "e2e", "cancelled"),
            ):
                conn.execute(
                    "INSERT INTO jobs (id, repo, workflow, display_name, category, branch, pr_display,"
                    " status, conclusion, event, trigger, duration_s, url, created_at, updated_at,"
                    " run_number, run_attempt, failed_step, steps_json, failure_reason, runner_name,"
                    " head_sha, run_id)"
                    " VALUES (?, 'osac', ?, ?, ?, ?, '#778', 'completed', ?, 'merge_group', 'merge_group',"
                    " 600, ?, '2026-10-06T11:00:00Z', '2026-10-06T11:10:00Z', 1, 1, '', '[]', '',"
                    " 'runner-1', 'c' * 40, ?)",
                    (
                        run_id,
                        workflow,
                        f"osac / {workflow}",
                        category,
                        f"gh-readonly-queue/main/pr-778-{'c' * 12}",
                        conclusion,
                        f"https://github.com/osac-project/osac/actions/runs/{run_id}",
                        str(run_id),
                    ),
                )

        doc = service.get_json({"number": ["778"], "repo": [REPO]})

        assert doc["source"] == "live", (doc.get("pr_state_message"), doc.get("notes"))
        # One entry: three workflows, one branch and commit. The CI gate's
        # failure outranks the cancellations it caused, so the attempt reads
        # ejected with the failing check -- not passed, not vanished.
        assert len(doc["attempts"]) == 1
        attempt = doc["attempts"][0]
        assert attempt["queue_outcome"] == "ejected"
        assert attempt["ejected"] is True
        assert attempt["ejection_kind"] == "check_failed"
        assert attempt["run_count"] == 3
        assert doc["pr"]["ejected_attempt_count"] == 1

    def test_an_open_pr_the_queue_touched_is_stored_and_its_ejection_counts(
        self, service: CIObservePRs, github: FakeGitHub
    ) -> None:
        """The closed listing never saw open pull requests, so one that was
        ejected and never re-queued -- the pull requests "how many were
        ejected" asks about -- stayed invisible and the count read low. The
        discovery is the open listing by updated_at, so an entry ejected
        before any batch was ever built for it -- no merge-group run names
        it, which is why the old runs-based discovery missed it -- is
        stored like any other: the removal event, with GitHub's GraphQL
        spelling of the queue actor, reaches pr_timeline and the window's
        count."""
        run_backfill(service)
        before = service.get_json({"days": [str(DAYS)]})["kpis"][0]

        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 888, "state": "open", "merged_at": None, "closed_at": None,
                        "created_at": "2026-10-12T00:00:00Z", "updated_at": "2026-10-14T22:00:00Z"})
        # The queue's own timeline as GitHub's GraphQL serves it: the actor
        # is "github-merge-queue" with no "[bot]" suffix, and the removal
        # reason is "failed_checks".
        graph = json.loads(json.dumps(fixture["graph"]))
        graph["timelineItems"]["nodes"] = [
            {"__typename": "AddedToMergeQueueEvent", "createdAt": "2026-10-14T20:00:00Z",
             "actor": {"login": "osac-ci[bot]"}, "enqueuer": {"login": "osac-ci[bot]"}},
            {"__typename": "RemovedFromMergeQueueEvent", "createdAt": "2026-10-14T21:00:00Z",
             "actor": {"login": "github-merge-queue"}, "reason": "failed_checks"},
        ]
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[open_pr]))
        route_pr(github, {**fixture, "pr": open_pr, "graph": graph}, number=888)
        github.add(runs_window_path(datetime(2026, 10, 12, tzinfo=UTC), NOW),
                   FakeResponse(payload={"total_count": 0, "workflow_runs": []}))

        run_backfill(service)

        stored = rows(service, "SELECT state FROM pr_events WHERE number = 888")
        assert stored == [{"state": "open"}]
        events = rows(service, "SELECT actor, detail FROM pr_timeline WHERE number = 888 AND kind = 'dequeued'")
        assert events == [{"actor": "github-merge-queue", "detail": "failed checks"}]

        after = service.get_json({"days": [str(DAYS)]})["kpis"][0]
        assert after["ejection_events"] == before["ejection_events"] + 1
        assert after["ejection_events_queue"] == before["ejection_events_queue"] + 1
        assert after["ejection_events_failed_checks"] == before["ejection_events_failed_checks"] + 1

        # A pass whose listing no longer names it leaves it alone: caught,
        # out of the queue, known.
        calls_before = sum(1 for call in github.calls if "/888/" in call)
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[]))
        run_backfill(service)
        assert sum(1 for call in github.calls if "/888/" in call) == calls_before

        # The refresh bound: a listed open pull request whose row is fresh
        # is not re-read -- a busy repository updates every open pull
        # request constantly, and the shared budget is not spent on rows
        # whose queue events did not move. Aged past the bound, it is.
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[open_pr]))
        run_backfill(service)
        assert sum(1 for call in github.calls if "/888/" in call) == calls_before
        with sqlite3.connect(service.db_file) as conn:
            conn.execute(
                "UPDATE pr_events SET fetched_at = ? WHERE number = 888",
                (iso(NOW - timedelta(minutes=25)),),
            )
        run_backfill(service)
        assert sum(1 for call in github.calls if "/888/" in call) > calls_before

    def test_the_merge_queue_entries_read_from_the_events(self, service, github):
        """The queue has no API of its own -- the page a reader opens is
        UI-only -- so the entries are the store's own add and removal
        events: an entry is an open pull request whose last queue event is
        an add. A merged pull request is not an entry whatever its events,
        and a removal after the add takes the entry out. Two ways the view
        can read low are said in the notes, never hidden."""
        run_backfill(service)
        doc = service.get_json({"mode": ["queue"]})
        # The three fixture pull requests all ended: none is an entry.
        assert doc["queue"] == []
        assert doc["not_answerable"] == ""
        assert any("open pull request whose last stored queue event is an add" in note
                   for note in doc["notes"])

        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 887, "state": "open", "merged_at": None, "closed_at": None,
                        "created_at": "2026-10-12T00:00:00Z", "updated_at": "2026-10-14T22:00:00Z"})
        graph = json.loads(json.dumps(fixture["graph"]))
        graph["timelineItems"]["nodes"] = [
            {"__typename": "AddedToMergeQueueEvent", "createdAt": "2026-10-14T20:00:00Z",
             "actor": {"login": "osac-ci[bot]"}, "enqueuer": {"login": "osac-ci[bot]"}},
        ]
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[open_pr]))
        route_pr(github, {**fixture, "pr": open_pr, "graph": graph}, number=887)
        github.add(runs_window_path(datetime(2026, 10, 12, tzinfo=UTC), NOW),
                   FakeResponse(payload={"total_count": 0, "workflow_runs": []}))
        run_backfill(service)

        doc = service.get_json({"mode": ["queue"]})
        assert [(entry["number"], entry["enqueued_at"], entry["enqueued_by"]) for entry in doc["queue"]] == [
            (887, "2026-10-14T20:00:00Z", "osac-ci[bot]")
        ]

        # A removal after the add takes the entry out, whoever removed it.
        graph["timelineItems"]["nodes"].append(
            {"__typename": "RemovedFromMergeQueueEvent", "createdAt": "2026-10-15T00:30:00Z",
             "actor": {"login": "github-merge-queue"}, "reason": "failed_checks"}
        )
        route_pr(github, {**fixture, "pr": open_pr, "graph": graph}, number=887)
        # The refresh bound again: the removal reaches the store within one
        # bound of the pull request's last read, not on the very next pass.
        with sqlite3.connect(service.db_file) as conn:
            conn.execute(
                "UPDATE pr_events SET fetched_at = ? WHERE number = 887",
                (iso(NOW - timedelta(minutes=25)),),
            )
        run_backfill(service)
        doc = service.get_json({"mode": ["queue"]})
        assert doc["queue"] == []

    def test_a_stored_open_pr_is_refetched_when_it_later_merges(
        self, service: CIObservePRs, github: FakeGitHub
    ) -> None:
        """A row the open-queue path left open must be rewritten once GitHub
        shows it closed -- a row left open forever would read as a pull
        request that never landed."""
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        open_pr = dict(fixture["pr"])
        open_pr.update({"number": 889, "state": "open", "merged_at": None, "closed_at": None,
                        "created_at": "2026-10-12T00:00:00Z", "updated_at": "2026-10-14T22:00:00Z"})
        graph = json.loads(json.dumps(fixture["graph"]))
        graph["timelineItems"]["nodes"] = [
            {"__typename": "AddedToMergeQueueEvent", "createdAt": "2026-10-14T20:00:00Z",
             "actor": {"login": "osac-ci[bot]"}, "enqueuer": {"login": "osac-ci[bot]"}},
        ]
        github.add(f"/repos/osac-project/{REPO}/pulls/889", FakeResponse(payload=open_pr))
        route_pr(github, {**fixture, "pr": open_pr, "graph": graph}, number=889)
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[open_pr]))
        seed_jobs(
            service,
            [(31, 9401, "CI", "merge_group", "e" * 40, "2026-10-14T20:30:00Z", "success")],
            pr=889,
        )
        run_payload = {
            "id": 9401, "head_branch": f"gh-readonly-queue/main/pr-889-{'e' * 12}", "head_sha": "e" * 40,
            "created_at": "2026-10-14T20:00:00Z", "updated_at": "2026-10-14T21:00:00Z",
            "status": "completed", "conclusion": "success", "run_attempt": 1, "name": "CI",
            "event": "merge_group",
        }
        github.add(runs_window_path(datetime(2026, 10, 12, tzinfo=UTC), NOW),
                   FakeResponse(payload={"total_count": 1, "workflow_runs": [run_payload]}))
        run_backfill(service)
        assert rows(service, "SELECT state FROM pr_events WHERE number = 889") == [{"state": "open"}]

        # It merges: the open listing stops naming it and the closed listing
        # sees it, so the stored-open row is refetched instead of skipped.
        merged_pr = dict(open_pr)
        merged_pr.update({"state": "closed", "merged_at": "2026-10-14T23:00:00Z",
                          "closed_at": "2026-10-14T23:00:00Z"})
        merged_fixture = {**fixture, "pr": merged_pr, "graph": graph}
        route_pr(github, merged_fixture, number=889)
        listing = f"/repos/osac-project/{REPO}/pulls?state=closed&sort=updated&direction=desc&per_page=100" \
                  f"&since={iso(RETENTION_START)}"
        github.add(listing, FakeResponse(payload=[merged_pr]))
        github.add(open_pulls_path(RETENTION_START), FakeResponse(payload=[]))

        run_backfill(service)

        assert rows(service, "SELECT state FROM pr_events WHERE number = 889") == [{"state": "merged"}]

    def test_a_live_merged_pull_request_measures_its_merge_segment(
        self, service: CIObservePRs, github: FakeGitHub
    ) -> None:
        run_backfill(service)
        fixture = load_fixture("merged_pr")
        merged_pr = dict(fixture["pr"])
        merged_pr.update({"number": 779, "state": "closed", "created_at": "2026-10-06T10:00:00Z"})
        merged_pr.update({"merged_at": "2026-10-06T12:00:00Z", "closed_at": "2026-10-06T12:00:00Z"})
        github.add(f"/repos/osac-project/{REPO}/pulls/779", FakeResponse(payload=merged_pr))
        route_pr(github, {**fixture, "pr": merged_pr}, number=779)
        seed_jobs(
            service,
            [(31, 9301, "E2E vmaas (merge queue)", "merge_group", "b" * 40, "2026-10-06T11:00:00Z", "success")],
            pr=779,
        )

        doc = service.get_json({"number": ["779"], "repo": [REPO]})

        merged = next(stage for stage in doc["stages"] if stage["stage"] == "merged")
        assert doc["pr"]["state"] == "merged"
        assert doc["pr"]["merged_seconds"] == 3600
        assert merged["state"] == "measured"
        assert merged["end_at"] == "2026-10-06T12:00:00Z"
        assert doc["chart"][0]["merged"] == 3600


# ---------------------------------------------------------------------------
# HTTP route
# ---------------------------------------------------------------------------
class TestHTTP:
    @pytest.fixture
    def base_url(self, wfe, service, monkeypatch, tmp_path):
        # The route reads prs.db next to the exporter's DB_FILE, which the
        # shared fixture points at tmp_path. Give it the backfilled file.
        monkeypatch.setattr(wfe, "DB_FILE", str(tmp_path / "workflow-exporter.db"))
        monkeypatch.setattr(wfe.ExporterHandler, "exporter", service)
        server = ThreadingHTTPServer(("127.0.0.1", 0), wfe.ExporterHandler)
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        thread.start()
        yield f"http://127.0.0.1:{server.server_address[1]}"
        server.shutdown()
        server.server_close()

    def get(self, url):
        with urllib.request.urlopen(url, timeout=5) as resp:
            return resp.status, resp.headers, resp.read()

    def test_index_route(self, base_url, service):
        run_backfill(service)
        status, headers, body = self.get(f"{base_url}/api/ci-observe/prs?days=60")

        assert status == 200
        assert headers.get("Content-Type") == "application/json"
        assert headers.get("Access-Control-Allow-Origin") == "*"
        doc = json.loads(body)
        assert doc["mode"] == "index"
        assert len(doc["prs"]) == 3

    def test_one_pull_request_route(self, base_url, service):
        run_backfill(service)
        status, _, body = self.get(f"{base_url}/api/ci-observe/prs?number=101&repo=osac")

        assert status == 200
        doc = json.loads(body)
        assert doc["mode"] == "pr"
        assert doc["pr"]["number"] == 101
        assert len(doc["attempts"]) == 2

    def test_queue_attempt_links_to_its_capture(self, base_url, service):
        """The store has no capture id; the exporter joins the run id to the
        Tempo cache and fills the Capture link. A missing cache stays empty."""
        run_backfill(service)

        class FakeRuns:
            def capture_ids_by_run(self):
                return {"5101": ["caas-pr103-5101-a1"]}

        service._runs = FakeRuns()
        status, _, body = self.get(f"{base_url}/api/ci-observe/prs?number=103&repo=osac")

        assert status == 200
        attempt = json.loads(body)["attempts"][0]
        assert attempt["capture_ids"] == ["caas-pr103-5101-a1"]
        assert "var-capture_id=caas-pr103-5101-a1" in attempt["capture_url"]
        assert attempt["capture_url"].startswith("/d/ci-observe-runs/")

    def test_a_run_links_to_its_own_suite_capture_or_unknown(self, base_url, service):
        """One pull-request-flow run holds a capture per suite, and a missing
        capture is only a proven absence when the registry can judge it."""
        run_backfill(service)
        seed_jobs(
            service,
            [
                (1, 9201, "E2E VMaaS Full Install", "pull_request", "a" * 40, "2026-10-01T10:00:00Z", "success"),
                (2, 9202, "E2E VMaaS Full Install", "pull_request", "b" * 40, "2026-10-02T10:00:00Z", "failure"),
                (3, 9203, "E2E vmaas (pull requests)", "pull_request", "c" * 40, "2026-10-03T10:00:00Z", "success"),
                (4, 9203, "E2E caas (pull requests)", "pull_request", "c" * 40, "2026-10-03T10:00:00Z", "success"),
            ],
        )

        class FakeRuns:
            def capture_ids_by_run(self):
                return {
                    "9201": ["vmaas-pr101-9201-a1"],
                    "9203": ["caas-pr101-9203-a1", "vmaas-pr101-9203-a1"],
                }

            @staticmethod
            def parse_capture_id(capture_id):
                suite = capture_id.split("-pr")[0].split("-main")[0]
                return {"suite": suite, "run_attempt": capture_id.rsplit("-a", 1)[1]}

            def verdict(self, run, now=None):
                if run["capture_ids"]:
                    return "capture", ""
                return "unknown", "the capture registry has no complete answer yet"

        service._runs = FakeRuns()
        status, _, body = self.get(f"{base_url}/api/ci-observe/prs?number=101&repo=osac")

        assert status == 200
        runs = json.loads(body)["runs"]
        by_run = {run["run_id"]: run for run in runs}
        assert by_run["9201"]["capture_id"] == "vmaas-pr101-9201-a1"
        assert by_run["9201"]["recorded"] == "yes"
        assert "var-capture_id=vmaas-pr101-9201-a1" in by_run["9201"]["run_url"]
        # No capture and a registry that cannot judge: unknown, not "No".
        assert by_run["9202"]["recorded"] == "unknown"
        assert by_run["9202"]["recorded_reason"]
        assert by_run["9202"]["run_url"] == ""
        # Two suites of one run each link to their own capture.
        vmaas_row = next(run for run in runs if run["run_id"] == "9203" and run["suite_key"] == "vmaas")
        caas_row = next(run for run in runs if run["run_id"] == "9203" and run["suite_key"] == "caas")
        assert vmaas_row["capture_id"] == "vmaas-pr101-9203-a1"
        assert caas_row["capture_id"] == "caas-pr101-9203-a1"


# ---------------------------------------------------------------------------
# Dashboard contract: the real response resolves what the dashboard queries
# ---------------------------------------------------------------------------
requires_dashboard = pytest.mark.skipif(
    not DASHBOARD_FILE.exists(), reason="ci-observe-pull-requests.json ships in the dashboard change"
)


def iter_panels(panels):
    for panel in panels:
        yield panel
        yield from iter_panels(panel.get("panels", []))


@requires_dashboard
def test_dashboard_selectors_resolve_against_the_real_response(service):
    """Every root_selector and column the dashboard asks for must exist in
    the real endpoint response, so the two cannot drift apart."""
    run_backfill(service)
    seed_jobs(
        service,
        [
            (1, 9001, "E2E VMaaS Full Install", "pull_request", "a" * 40, "2026-10-01T10:00:00Z", "success"),
        ],
    )
    dashboard = json.loads(DASHBOARD_FILE.read_text())
    documents = {
        "index": service.get_json({"days": [str(DAYS)]}),
        "pr": service.get_json({"number": ["101"], "repo": [REPO], "days": [str(DAYS)]}),
    }

    checked = 0
    for panel in iter_panels(dashboard["panels"]):
        for target in panel.get("targets", []):
            doc = documents["pr"] if "number=" in target["url"] else documents["index"]
            selector = target["root_selector"]
            if selector == "$":
                sample = doc
            else:
                if selector.startswith("$."):
                    selector = selector[2:]
                node = doc
                for part in selector.split("."):
                    node = node[part]
                if not node and selector.startswith("scatter_"):
                    # A working-group group with no pull request is empty;
                    # every group's rows have one shape, so check another.
                    node = next(doc[key] for key in doc if key.startswith("scatter_") and doc[key])
                assert node, f"{panel['title']}: {target['root_selector']} is empty"
                sample = node[0] if isinstance(node, list) else node
            for column in target["columns"]:
                assert column["selector"] in sample, (
                    f"{panel['title']}: column {column['selector']} is not in the endpoint response"
                )
            checked += 1
    assert checked >= 9, "the page has an identity row, five tiles, a chart and three tables"


def test_backfill_is_mounted_in_the_exporter_and_scheduled_every_ten_minutes():
    """The backfill runs inside the exporter container: that is where the
    token, requests and the /data volume live. It runs every ten minutes so
    a merge shows up within minutes; --mode auto keeps one full pass a day,
    and every pass refetches a bounded per-repository slice of the
    stale-format rows straight from the database."""
    monitoring = Path(__file__).resolve().parents[1]
    quadlet = (monitoring / "quadlet" / "workflow-exporter.container").read_text()
    assert "ci_observe_prs.py:/app/ci_observe_prs.py" in quadlet

    service = (monitoring / "systemd" / "ci-observe-prs.service").read_text()
    assert "podman exec workflow-exporter python3 /app/ci_observe_prs.py --days 90 --mode auto" in service

    timer = (monitoring / "systemd" / "ci-observe-prs.timer").read_text()
    assert "OnCalendar=*-*-* *:5/10:00" in timer
    assert "RandomizedDelaySec=60" in timer
    assert "Persistent=true" in timer

    setup = (monitoring / "scripts" / "monitoring-setup.sh").read_text()
    assert "ci-observe-prs.service" in setup_arrays(setup, "CENTRAL_SYSTEMD_UNITS")
    assert "ci-observe-prs.timer" in setup_arrays(setup, "CI_OBSERVE_TIMERS")
    assert "enable_ci_observe_timers --now" in setup
    assert "    enable_ci_observe_timers\n" in setup


def test_the_scheduled_pass_owns_the_hourly_refresh_old_sweep(prs, monkeypatch, tmp_path):
    """The ten-minute pass refreshes the stale-format rows a bounded
    per-repository slice at a time, so a record-format bump backfills over
    days. The same pass owns the unbounded catch-up the separate hourly
    timer used to run: at most once an hour it runs the --refresh-old
    sweep in the same invocation -- full mode, every per-pass bound
    lifted, stopping at the rate-limit floor and resuming on the next
    hour's pass."""
    calls = []

    def backfill(self, days, force, limit, mode):
        calls.append((mode, self.refresh_old))
        return {"ok": True}

    due = {"value": True}
    monkeypatch.setattr(prs.CIObservePRs, "backfill", backfill)
    monkeypatch.setattr(prs.CIObservePRs, "_refresh_old_due", lambda self, now: due["value"])
    monkeypatch.setattr(prs, "StandaloneAPI", lambda: object())

    assert prs.main(["--db", str(tmp_path / "prs.db"), "--mode", "auto"]) == 0
    assert calls == [("auto", False), ("full", True)]

    calls.clear()
    due["value"] = False
    assert prs.main(["--db", str(tmp_path / "prs.db"), "--mode", "auto"]) == 0
    assert calls == [("auto", False)]


def test_a_sweep_runs_at_most_once_an_hour(service):
    """The sweep's clock is the recorded sweep, not the pass: a bounded
    pass in between does not postpone or reset it."""
    assert service._refresh_old_due(NOW) is True
    service.refresh_old = True
    run_backfill(service)
    service.refresh_old = False
    assert service._refresh_old_due(NOW) is False
    assert service._refresh_old_due(NOW + timedelta(hours=1, minutes=1)) is True
    run_backfill(service, now=NOW + timedelta(hours=1, minutes=1))
    assert service._refresh_old_due(NOW + timedelta(hours=1, minutes=2)) is True


# ---------------------------------------------------------------------------
# The second record format: rebases, review rounds, readiness, E2E counts,
# and the window's headline numbers
# ---------------------------------------------------------------------------
class TestRecordFormat:
    def test_rebases_reviews_and_readiness_are_stored(self, prs, github, service):
        fixture = load_fixture("merged_pr")
        timeline = [
            *fixture["timeline"],
            {"event": "head_ref_force_pushed", "created_at": "2026-10-01T10:30:00Z"},
            {"event": "head_ref_force_pushed", "created_at": "2026-10-01T10:40:00Z"},
            {"event": "ready_for_review", "created_at": "2026-10-01T10:10:00Z"},
        ]
        reviews = [
            *fixture["reviews"],
            {"state": "CHANGES_REQUESTED", "user": {"login": "reviewer2", "type": "User"},
             "submitted_at": "2026-10-01T10:25:00Z"},
        ]
        github.add(f"/repos/osac-project/{REPO}/issues/101/timeline?per_page=100", FakeResponse(payload=timeline))
        github.add(f"/repos/osac-project/{REPO}/pulls/101/reviews?per_page=100", FakeResponse(payload=reviews))
        run_backfill(service)
        row = pr_row(service, 101)
        assert row["force_push_count"] == 2
        assert row["changes_requested_count"] == 1
        assert row["human_review_count"] == 3
        assert row["ready_at"] == "2026-10-01T10:10:00Z"
        assert row["review_wait_seconds"] == 600, "ready at 10:10, first human review at 10:20"
        assert row["record_version"] == prs.RECORD_VERSION

    def test_a_pull_request_that_was_never_a_draft_is_ready_when_opened(self, service):
        run_backfill(service)
        row = pr_row(service, 101)
        assert row["ready_at"] == row["opened_at"]
        assert row["force_push_count"] == 0

    def test_a_row_of_the_older_format_is_refetched_a_bounded_number_per_pass(self, prs, service, github,
                                                                               monkeypatch):
        # A pass that refetches one pull request asks for the merge-group
        # runs from that pull request's creation.
        for name in ("merged_pr", "ejected_pr", "closed_pr"):
            created = datetime.fromisoformat(load_fixture(name)["pr"]["created_at"].replace("Z", "+00:00"))
            github.add(runs_window_path(created, NOW), FakeResponse(
                payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}))
        run_backfill(service)
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = NULL, force_push_count = NULL")
        monkeypatch.setattr(prs, "LEGACY_REFRESH_PER_PASS", 1)
        summary = run_backfill(service)
        assert summary["prs_stored"] == 1
        assert summary["prs_skipped"] == 2
        summary = run_backfill(service)
        assert summary["prs_stored"] == 1
        upgraded = rows(service, "SELECT number FROM pr_events WHERE record_version = ?", (prs.RECORD_VERSION,))
        assert len(upgraded) == 2


class TestMachineAccountsAndTheFinalApproval:
    """Machine accounts GitHub does not mark as bots are not reviewers, and the
    review stage ends at the final approval: the last one before the queue."""

    def machine_reviews(self, github):
        fixture = load_fixture("merged_pr")
        reviews = [
            {"id": 9010, "state": "APPROVED", "user": {"login": "osac-ci-bot", "type": "User"},
             "submitted_at": "2026-10-01T10:02:00Z", "commit_id": "c1"},
            {"id": 9011, "state": "COMMENTED", "user": {"login": "redhat-chai-bot", "type": "User"},
             "submitted_at": "2026-10-01T10:03:00Z", "commit_id": "c1"},
            *fixture["reviews"],
        ]
        timeline = [
            {"event": "review_requested", "created_at": "2026-10-01T10:01:00Z",
             "actor": {"login": "author1"}, "requested_reviewer": {"login": "redhat-chai-bot"}},
            *fixture["timeline"],
        ]
        github.add(f"/repos/osac-project/{REPO}/pulls/101/reviews?per_page=100", FakeResponse(payload=reviews))
        github.add(f"/repos/osac-project/{REPO}/issues/101/timeline?per_page=100", FakeResponse(payload=timeline))

    def test_a_machine_account_is_not_a_reviewer(self, prs, github, service):
        self.machine_reviews(github)
        run_backfill(service)
        row = pr_row(service, 101)
        assert row["first_review_at"] == "2026-10-01T10:20:00Z", "reviewer1, not osac-ci-bot at 10:02"
        assert row["first_approval_at"] == "2026-10-01T10:50:00Z"
        assert row["human_review_count"] == 2
        assert row["review_request_count"] == 1
        events = rows(service, "SELECT kind, actor, detail FROM pr_timeline WHERE number = 101")
        assert not [e for e in events if "bot" in (e["actor"] + e["detail"])]

    def test_the_machine_accounts_come_from_the_environment(self, prs, monkeypatch):
        assert prs.is_bot({"login": "osac-ci-bot", "type": "User"})
        assert prs.is_bot({"login": "Redhat-Chai-Bot", "type": "User"})
        assert prs.is_bot({"login": "dependabot[bot]", "type": "Bot"})
        assert not prs.is_bot({"login": "reviewer1", "type": "User"})
        monkeypatch.setattr(prs, "MACHINE_ACCOUNTS", frozenset({"reviewer1"}))
        assert prs.is_bot({"login": "reviewer1", "type": "User"})
        assert not prs.is_bot({"login": "osac-ci-bot", "type": "User"})

    def test_the_review_ends_at_the_final_approval(self, prs, github, service):
        fixture = load_fixture("merged_pr")
        reviews = [
            *fixture["reviews"],
            {"id": 9004, "state": "APPROVED", "user": {"login": "reviewer2", "type": "User"},
             "submitted_at": "2026-10-01T11:00:00Z", "commit_id": "c1"},
        ]
        github.add(f"/repos/osac-project/{REPO}/pulls/101/reviews?per_page=100", FakeResponse(payload=reviews))
        run_backfill(service)
        row = pr_row(service, 101)
        assert row["first_approval_at"] == "2026-10-01T10:50:00Z"
        assert row["last_approval_at"] == "2026-10-01T11:00:00Z", "reviewer2's, before the queue entry"
        assert row["review_seconds"] == 40 * 60, "first review 10:20 to the final approval 11:00"
        assert row["waiting_seconds"] == prs.ordered_seconds(row["last_approval_at"], row["queued_at"])
        doc = service.get_json({"number": ["101"], "repo": [REPO]})
        review = next(stage for stage in doc["stages"] if stage["stage"] == "review")
        assert (review["start_at"], review["end_at"], review["seconds"]) == (
            "2026-10-01T10:20:00Z", "2026-10-01T11:00:00Z", 2400)

    def test_reviewed_but_never_approved_says_so(self, prs):
        stages = {stage["stage"]: stage for stage in prs._stages({
            "state": "closed", "opened_at": "2026-10-01T10:00:00Z", "first_review_at": "2026-10-01T10:20:00Z",
            "authoring_seconds": 1200, "review_seconds": None, "closed_at": "2026-10-01T12:00:00Z",
        })}
        assert stages["review"]["state"] == "unknown"
        assert stages["review"]["missing_reason"] == "no human approval before the merge queue"
        assert stages["waiting"]["state"] == "not_reached"

    def test_how_often_the_first_review_is_the_approval(self, prs):
        def merged(number, first_review, first_approval, final=None):
            return {"repo": REPO, "number": number, "state": "merged", "first_review_at": first_review,
                    "first_approval_at": first_approval, "ready_at": "2026-10-01T09:00:00Z",
                    "last_approval_at": final or first_approval, "total_seconds": 3600,
                    "lifecycle_seconds": json.dumps({"waiting_review": 3600})}

        rows_ = [
            merged(1, "2026-10-01T10:00:00Z", "2026-10-01T10:00:00Z"),
            merged(2, "2026-10-01T10:00:00Z", "2026-10-01T10:00:00Z", final="2026-10-01T13:00:00Z"),
            merged(3, "2026-10-01T10:00:00Z", "2026-10-01T11:00:00Z"),
            merged(4, None, None),
        ]
        kpis = prs._kpis(rows_, {})[0]
        assert (kpis["approved_first_review"], kpis["reviewed"]) == (2, 3)
        assert kpis["approved_first_review_share"] == round(2 / 3, 4)
        # Ready at 09:00 to the final approvals at 10:00, 13:00 and 11:00.
        assert kpis["ready_to_approval_median_s"] == 2 * 3600

    def test_an_older_row_is_promoted_or_read_again(self, prs, github, service):
        self.machine_reviews(github)
        run_backfill(service)
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = 3, review_seconds = 1, waiting_seconds = 1")
            # As format 3 stored it: osac-ci-bot's approval counted as a review.
            conn.execute("INSERT INTO pr_timeline (repo, number, seq, at, kind, label, actor, detail, url, "
                         "since_open_s) VALUES (?, 101, 999, '2026-10-01T10:02:00Z', 'review', 'Approved', "
                         "'osac-ci-bot', '', '', 120)", (REPO,))
        assert service._migrate_rows() == 2
        versions = {row["number"]: row["record_version"] for row in rows(service, "SELECT * FROM pr_events")}
        assert versions == {101: 3, 102: prs.PROMOTED_RECORD_VERSION, 103: prs.PROMOTED_RECORD_VERSION}
        for row in rows(service, "SELECT * FROM pr_events"):
            assert row["review_seconds"] == prs.seconds_between(row["first_review_at"], row["last_approval_at"])
            assert row["waiting_seconds"] == prs.ordered_seconds(row["last_approval_at"], row["queued_at"])
        assert service._migrate_rows() == 0
        # The next pass reads #101 again and stores it in the new format; the
        # promoted rows, one format short, are read again too and gain the
        # columns the promotion could not fill.
        run_backfill(service)
        assert {pr_row(service, n)["record_version"] for n in (101, 102, 103)} == {prs.RECORD_VERSION}
        assert {pr_row(service, n)["merged_via"] for n in (101, 102, 103)} == {"queue", None, None}

    def test_a_row_without_its_events_is_read_again(self, prs, service):
        run_backfill(service)
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = 3")
            conn.execute("DELETE FROM pr_timeline WHERE number = 103")
        assert service._migrate_rows() == 2
        assert pr_row(service, 103)["record_version"] == 3
        assert {pr_row(service, n)["record_version"] for n in (101, 102)} == {prs.PROMOTED_RECORD_VERSION}


class TestAboutTheseNumbers:
    """The page says what it counts, how old the data is, and what the last
    check against GitHub found."""

    def test_before_any_check(self, service):
        run_backfill(service)
        about = service.get_json({"days": ["30"], "repo": [REPO]})["about"][0]
        assert about["population"].startswith(f"Pull requests of {REPO} merged or closed in the window")
        assert about["sources"].endswith("Not checked against GitHub yet (ci-observe-audit.timer)")
        assert about["generated_at"] == "2026-10-15T00:00:00Z"

    def test_what_the_check_found(self, prs, service):
        run_backfill(service)
        summary = {"checked_at": "2026-10-14T03:40:00Z", "days": 30, "e2e": None, "ok": False, "prs": {
            "repo": REPO, "sample": 60, "sample_differ": 1, "merged_ok": False, "api_ok": True,
            "order_violations": 1,
            "order_examples": ["#2061 queued_at 2026-10-28T14:49:31Z before opened_at 2026-10-28T18:51:29Z"]}}
        folder = Path(service.db_file).parent
        (folder / prs.phases.AUDIT_FILE_NAME).write_text(json.dumps({"summary": summary}))
        about = service.get_json({"days": ["30"], "repo": [REPO]})["about"][0]
        assert about["sources"].endswith(
            "Checked against GitHub 2026-10-14 03:40 UTC: 60 sampled merged pull requests, 1 differ;"
            " the merged count differs")
        assert "1 of 60 sampled pull requests differ from GitHub (ci-observe-audit.json lists them)" in about["missing"]
        assert "the stored merged count differs from GitHub's search" in about["missing"]
        assert "1 stored pull requests have their times out of order (#2061 queued_at" in about["missing"]

    def test_an_empty_store_says_so(self, prs, tmp_path):
        empty = prs.CIObservePRs(db_file=str(tmp_path / "none" / "prs.db"))
        about = empty.get_json({"days": ["30"]}, now=NOW)["about"][0]
        assert "prs.db has not been backfilled yet" in about["missing"]


class TestIndexNumbers:
    def test_the_index_carries_kpis_and_a_weekly_trend(self, service):
        run_backfill(service)
        doc = service.get_json({"days": ["30"]})
        kpis = doc["kpis"][0]
        assert kpis["prs"] == 3
        assert kpis["merged"] == 2
        assert kpis["closed"] == 1
        assert kpis["lead_median_s"] is not None
        assert kpis["queued_share"] is not None
        assert kpis["measured_prs"] == 2
        assert doc["weekly"], "the merged pull requests fall in at least one week"
        assert all(week["week"] <= NOW.strftime("%Y-%m-%d") for week in doc["weekly"])
        assert sum(week["merged"] for week in doc["weekly"]) == 2
        assert all(row["detail_url"].startswith("/d/ci-observe-pull-requests/") for row in doc["prs"])

    def test_an_empty_window_measures_nothing(self, prs):
        kpis = prs._kpis([], {})[0]
        assert kpis["merged"] == 0
        assert kpis["lead_median_s"] is None
        assert kpis["rebased_share"] is None
        assert kpis["e2e_retests_mean"] is None
        assert prs._weekly([]) == []

    def test_the_e2e_numbers_describe_the_pull_requests_that_ran_e2e(self, prs):
        """Most pull requests run no suite: a median over all of them is 0."""
        def merged(number, runs, retests, failures):
            return {"repo": "osac", "number": number, "state": "merged", "total_seconds": 3600, "record_version": 2,
                    "e2e_runs": runs, "e2e_retests": retests, "e2e_failures": failures,
                    "merged_at": "2026-10-05T10:00:00Z"}

        rows_ = [merged(1, 0, 0, 0), merged(2, 0, 0, 0), merged(3, 0, 0, 0), merged(4, 3, 0, 0),
                 merged(5, 9, 6, 2), merged(6, None, None, None)]
        kpis = prs._kpis(rows_, {})[0]

        assert kpis["e2e_ran_share"] == 0.4
        assert kpis["e2e_runs_median"] == 6
        assert kpis["e2e_retests_median"] == 3
        assert kpis["e2e_failed_share"] == 0.5

    def test_kpis_use_measured_rows_only_for_the_new_counts(self, prs):
        rows_ = [
            {"repo": "osac", "number": 1, "state": "merged", "total_seconds": 3600, "record_version": 2,
             "force_push_count": 2, "e2e_runs": 3, "e2e_retests": 1, "e2e_failures": 1,
             "changes_requested_count": 0, "merged_at": "2026-10-05T10:00:00Z"},
            {"repo": "osac", "number": 2, "state": "merged", "total_seconds": 7200, "record_version": None,
             "force_push_count": None, "merged_at": "2026-10-06T10:00:00Z"},
        ]
        attempts_ = {("osac", 1): [{"ejected": 1, "conclusion": "failure"}, {"ejected": 1, "conclusion": "cancelled"},
                                   {"ejected": 0, "conclusion": "success"}]}
        kpis = prs._kpis(rows_, attempts_)[0]
        assert kpis["rebased_share"] == 1.0
        assert kpis["force_pushes_mean"] == 2.0
        assert kpis["e2e_retests_mean"] == 1.0
        assert kpis["e2e_failed_share"] == 1.0
        assert kpis["ejected_share"] == 1.0
        assert kpis["ejected_attempts"] == 1
        assert kpis["requeued_attempts"] == 1
        assert kpis["queued_share"] == 0.5
        assert kpis["measured_prs"] == 1
        weekly = prs._weekly(rows_)
        assert [week["week"] for week in weekly] == ["2026-10-05"]
        assert weekly[0]["merged"] == 2


@pytest.mark.parametrize(
    ("attempt", "outcome"),
    [
        ({"ejected": 0, "conclusion": "success"}, "passed"),
        ({"ejected": 1, "conclusion": "failure", "ejection_kind": "check_failed"}, "ejected"),
        ({"ejected": 1, "conclusion": "timed_out", "ejection_kind": "timed_out"}, "ejected"),
        ({"ejected": 1, "conclusion": "startup_failure"}, "ejected"),
        # Every entry behind a failing one is cancelled and queued again.
        ({"ejected": 1, "conclusion": "cancelled", "ejection_kind": "cancelled",
          "ejection_reason": "merge_group entry (run 5102) concluded cancelled"}, "requeued"),
        # GitHub cancels an entry that ran past the queue's time limit.
        ({"ejected": 1, "conclusion": "cancelled", "ejection_kind": "cancelled",
          "ejection_reason": "removed from the merge queue: the required checks timed out"}, "ejected"),
        # A passed entry that a later attempt replaced.
        ({"ejected": 1, "conclusion": "success", "ejection_kind": "unknown"}, "requeued"),
    ],
)
def test_queue_outcome(prs, attempt, outcome):
    assert prs.queue_outcome(attempt) == outcome


def test_a_pull_request_suite_run_appears_with_the_commit_it_tested(prs, service):
    """The decision starts a pull request's suite with workflow_dispatch from
    the default branch: the row names the pull request and the commit only
    in its run name."""
    run_backfill(service)
    seed_jobs(service, [
        (900, 900, "E2E suite · vmaas · #101 · 0123456789abcdef0123456789abcdef01234567", "workflow_dispatch",
         "mainsha", iso(NOW - timedelta(days=2)), "success"),
    ], pr="")
    doc = service.get_json({"number": ["101"], "repo": [REPO], "days": ["30"]})
    assert [run["run_id"] for run in doc["runs"]] == ["900"]
    assert doc["runs"][0]["head"] == "0123456789ab"
    assert doc["runs"][0]["code_display"].startswith("v1 · 0123456789ab")


class TestE2EHistory:
    """A pull request's E2E counts come from the exporter's 30 days of jobs
    and the 90-day run archive in trends.db, and say "not measured" when
    the stores start after the pull request was opened."""

    def archive(self, service, rows):
        trends_db = Path(service.db_file).parent / "trends.db"
        with sqlite3.connect(trends_db) as conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS suite_runs (id INTEGER PRIMARY KEY, run_id TEXT, repo TEXT,"
                " workflow TEXT, conclusion TEXT, event TEXT, created_at TEXT, pr_display TEXT, head_sha TEXT,"
                " failure_reason TEXT)"
            )
            conn.executemany(
                "INSERT INTO suite_runs (id, run_id, repo, workflow, conclusion, event, created_at, pr_display,"
                " head_sha, failure_reason) VALUES (?, ?, 'osac', ?, ?, ?, ?, '#101', ?, '')",
                rows,
            )

    def test_runs_older_than_the_exporter_window_come_from_the_archive(self, service):
        opened = iso(NOW - timedelta(days=50))
        seed_jobs(service, [
            (1, 1, "E2E VMaaS Full Install", "workflow_dispatch", "a" * 40, iso(NOW - timedelta(days=20)),
             "success"),
        ])
        self.archive(service, [
            (1, "1", "E2E VMaaS Full Install", "success", "workflow_dispatch", iso(NOW - timedelta(days=20)), "a" * 40),
            (2, "2", "E2E VMaaS Full Install", "failure", "workflow_dispatch", iso(NOW - timedelta(days=45)), "b" * 40),
            (3, "3", "E2E CaaS Full Install", "success", "workflow_dispatch", iso(NOW - timedelta(days=60)), "b" * 40),
        ])
        stats = service._e2e_stats("osac", 101, opened_at=opened)
        assert stats == {"runs": 3, "failures": 1, "retests": 1, "versions": 2}, "a job in both stores counts once"

    def test_a_pull_request_opened_before_the_stores_begin_is_not_measured(self, service):
        seed_jobs(service, [
            (1, 1, "E2E VMaaS Full Install", "workflow_dispatch", "a" * 40, iso(NOW - timedelta(days=20)),
             "success"),
        ])
        stats = service._e2e_stats("osac", 101, opened_at=iso(NOW - timedelta(days=40)))
        assert stats == {"runs": None, "failures": None, "retests": None, "versions": None}

    def test_no_store_is_not_measured(self, service):
        assert service._e2e_stats("osac", 101)["runs"] is None

    def test_only_the_three_suites_count(self, service):
        seed_jobs(service, [
            (1, 1, "E2E VMaaS Full Install", "workflow_dispatch", "a" * 40, iso(NOW - timedelta(days=2)), "success"),
            (2, 2, "E2E VMaaS Netris Full Install", "workflow_dispatch", "a" * 40, iso(NOW - timedelta(days=2)),
             "failure"),
        ])
        stats = service._e2e_stats("osac", 101)
        assert (stats["runs"], stats["failures"]) == (1, 0), "Netris is another scenario"


def test_the_overview_asks_for_both_repositories(service):
    run_backfill(service)
    both = service.get_json({"days": ["30"], "repo": ["all"]})
    assert both["kpis"] == service.get_json({"days": ["30"]})["kpis"]
    assert both["kpis"][0]["prs"] == 3


# ---------------------------------------------------------------------------
# Lifecycle: the events, the states, the working groups
# ---------------------------------------------------------------------------
LIFECYCLE = "lifecycle_pr"


def lifecycle_of(prs, name=LIFECYCLE, graph=True, attempts=()):
    fixture = load_fixture(name)
    return prs.lifecycle_events(fixture["pr"], fixture["timeline"], fixture["reviews"], fixture["commits"],
                                fixture["graph"] if graph else None, list(attempts))


def at(clock, day="2026-10-05"):
    return f"{day}T{clock}:00Z"


def event(clock, kind, **fields):
    return {"at": at(clock), "kind": kind, "actor": fields.pop("actor", ""), "detail": "", "url": "", **fields}


def states(segments):
    return [(segment["state"], segment["start"][11:16], segment["end"][11:16]) for segment in segments]


@pytest.fixture
def lifecycle_github(wfe):
    """GitHub with one pull request, #104, and its whole story."""
    fake = FakeGitHub(wfe.API_URL)
    fixture = load_fixture(LIFECYCLE)
    route_pr(fake, fixture)
    fake.add(REPOS_PATH, FakeResponse(payload=[{"name": REPO}]))
    fake.add(PULLS_PATH, FakeResponse(payload=[fixture["pr"]]))
    created = datetime.fromisoformat(fixture["pr"]["created_at"].replace("Z", "+00:00"))
    fake.add(runs_window_path(created, NOW), FakeResponse(payload={"total_count": 0, "workflow_runs": []}))
    return fake


@pytest.fixture
def lifecycle_service(prs, lifecycle_github, tmp_path):
    prs._LIVE_PR_CACHE.clear()
    return prs.CIObservePRs(db_file=str(tmp_path / "prs.db"), api=FakeAPI(lifecycle_github))


class TestLifecycle:
    def test_the_events_tell_the_story_in_order(self, prs):
        events = lifecycle_of(prs)
        assert [(item["at"][11:16], item["kind"]) for item in events] == [
            ("08:00", "opened"), ("09:00", "ready"), ("09:00", "review_requested"), ("09:00", "review_requested"),
            ("10:00", "review"), ("11:00", "review"), ("13:00", "review"), ("13:05", "auto_merge_on"),
            ("13:05", "queued"), ("13:50", "dequeued"), ("14:30", "force_push"), ("14:30", "dismissed"),
            ("14:30", "dismissed"), ("15:00", "review"), ("15:05", "merge_commit"), ("15:10", "review"),
            ("15:12", "auto_merge_on"), ("15:12", "queued"), ("16:00", "merged"),
        ]
        assert events[0]["draft"] is True, "the first draft event is ready_for_review: it opened as a draft"
        assert "author4" not in [item["actor"] for item in events if item["kind"] == "review"], (
            "the author's reply in a review thread is not a review"
        )
        force_push = next(item for item in events if item["kind"] == "force_push")
        assert force_push["detail"] == "to f00d123, 2 commits", "the rebased commits fold into their push"
        assert not [item for item in events if item["kind"] == "commit"]
        removed = next(item for item in events if item["kind"] == "dequeued")
        assert (removed["detail"], removed["reason"], removed["source"]) == ("failed checks", "FAILED_CHECKS", "github")
        dismissed = [item for item in events if item["kind"] == "dismissed"]
        assert [item["detail"] for item in dismissed] == ["rev-vm's review", "rev-caas's review"]
        assert {item["state"] for item in dismissed} == {"APPROVED"}, "the dismissal keeps what the review was"
        approvals = [item for item in events if item["kind"] == "review" and item["state"] == "APPROVED"]
        assert [item["teams"] for item in approvals] == [
            ["wg-vmaas"], ["maintainers", "wg-caas"], ["wg-vmaas"], ["maintainers", "wg-caas"],
        ], "GitHub left the later approvals without onBehalfOf; the reviewers' teams still count them"
        assert approvals[1]["detail"] == "for wg-caas, maintainers"

    def test_the_states_follow_the_events(self, prs):
        fixture = load_fixture(LIFECYCLE)
        segments, _ = prs.lifecycle_from_events(
            lifecycle_of(prs), fixture["pr"]["merged_at"], prs.required_teams(fixture["graph"])
        )
        assert states(segments) == [
            ("draft", "08:00", "09:00"),
            ("waiting_review", "09:00", "10:00"),
            ("with_author", "10:00", "11:00"),
            # wg-vmaas approved; wg-caas had not.
            ("partly_approved", "11:00", "13:00"),
            ("approved", "13:00", "13:05"),
            ("in_queue", "13:05", "13:50"),
            ("out_of_queue", "13:50", "14:30"),
            # The rebase dismissed both approvals.
            ("waiting_review", "14:30", "15:00"),
            ("partly_approved", "15:00", "15:10"),
            ("approved", "15:10", "15:12"),
            ("in_queue", "15:12", "16:00"),
        ]
        assert sum(segment["seconds"] for segment in segments) == 8 * 3600, "every moment, once"
        assert prs.lifecycle_seconds(segments) == {
            "draft": 3600, "waiting_review": 5400, "with_author": 3600, "partly_approved": 7800,
            "approved": 420, "in_queue": 5580, "out_of_queue": 2400,
        }

    def test_the_numbers_of_the_story(self, prs):
        _, facts = prs.lifecycle_from_events(lifecycle_of(prs), at("16:00"), {"wg-vmaas", "wg-caas"})
        assert facts == {
            # aaa, bbb, ccc, ddd and eee each got a review.
            "review_rounds": 5,
            "approval_count": 4,
            "reapprovals": 2,
            "rebase_rereviews": 2,
            # rev-vm re-approved 30 minutes after the rebase; rev-caas 5
            # minutes after "Update branch". The longest counts.
            "rereview_seconds": 1800,
            "approvals_dismissed": 2,
            "merge_commits": 1,
            "force_pushes": 1,
            "pushes": 2,
            "last_approval_at": at("13:00"),
            "enqueued_at": at("13:05"),
            "queue_entries": 2,
            "queue_removals": 1,
            "removal_reasons": ["failed checks"],
            "auto_merge": 1,
        }

    def test_one_approval_is_enough_when_no_working_group_is_named(self, prs):
        for required in (set(), None):
            segments, _ = prs.lifecycle_from_events(lifecycle_of(prs), at("16:00"), required)
            assert "partly_approved" not in {segment["state"] for segment in segments}, required
            assert states(segments)[3] == ("approved", "11:00", "13:05")

    def test_a_change_request_holds_until_its_reviewer_approves(self, prs):
        events = [
            event("10:00", "opened"),
            event("11:00", "review", actor="r1", state="CHANGES_REQUESTED", review_id=1),
            event("12:00", "commit"),
            event("13:00", "review", actor="r2", state="APPROVED", review_id=2),
            event("14:00", "review", actor="r1", state="APPROVED", review_id=3),
            event("15:00", "merged"),
        ]
        segments, _ = prs.lifecycle_from_events(events, at("15:00"))
        assert states(segments) == [
            ("waiting_review", "10:00", "11:00"),
            ("with_author", "11:00", "12:00"),
            ("waiting_review", "12:00", "14:00"),
            ("approved", "14:00", "15:00"),
        ]

    def test_a_push_after_the_approval_is_a_re_review_only_when_an_approval_follows(self, prs):
        base = [
            event("10:00", "opened"),
            event("11:00", "review", actor="r1", state="APPROVED", review_id=1),
            event("12:00", "commit"),
        ]
        kept, _ = prs.lifecycle_from_events(
            [*base, event("13:00", "queued"), event("14:00", "merged")], at("14:00")
        )
        assert states(kept) == [("waiting_review", "10:00", "11:00"), ("approved", "11:00", "13:00"),
                                ("in_queue", "13:00", "14:00")]
        renewed, facts = prs.lifecycle_from_events(
            [*base, event("12:30", "review", actor="r1", state="APPROVED", review_id=2), event("13:00", "queued"),
             event("14:00", "merged")], at("14:00"),
        )
        assert states(renewed) == [("waiting_review", "10:00", "11:00"), ("approved", "11:00", "12:00"),
                                   ("waiting_review", "12:00", "12:30"), ("approved", "12:30", "13:00"),
                                   ("in_queue", "13:00", "14:00")]
        assert (facts["reapprovals"], facts["rebase_rereviews"], facts["rereview_seconds"]) == (1, 0, 1800)

    def test_the_removal_by_the_merge_is_not_a_removal(self, prs):
        events = [
            event("10:00", "opened"),
            event("10:10", "review", actor="r1", state="APPROVED", review_id=1),
            event("10:20", "queued"),
            event("10:58", "dequeued", detail="merged"),
            event("11:00", "merged"),
        ]
        segments, facts = prs.lifecycle_from_events(events, at("11:00"))
        assert states(segments)[-1] == ("in_queue", "10:20", "11:00")
        assert (facts["queue_entries"], facts["queue_removals"]) == (1, 0)

    def test_a_comment_after_the_merge_is_not_part_of_its_way_in(self, prs):
        events = [event("10:00", "opened"), event("11:00", "merged"),
                  event("12:00", "review", actor="r1", state="COMMENTED", review_id=1, commit="abc")]
        _, facts = prs.lifecycle_from_events(events, at("11:00"))
        assert facts["review_rounds"] == 0

    def test_without_graphql_the_queue_comes_from_the_runs(self, prs):
        attempts = [
            {"started_at": at("13:05"), "completed_at": at("13:50"), "ejected": 1, "conclusion": "failure",
             "ejection_kind": "check_failed", "ejection_reason": "e2e / vmaas failed", "url": "https://run/1"},
            {"started_at": at("15:12"), "completed_at": at("15:59"), "ejected": 0, "conclusion": "success",
             "url": "https://run/2"},
        ]
        events = lifecycle_of(prs, graph=False, attempts=attempts)
        queue = [(item["at"][11:16], item["kind"], item["source"], item["detail"])
                 for item in events if item["kind"] in ("queued", "dequeued")]
        assert queue == [("13:05", "queued", "runs", ""), ("13:50", "dequeued", "runs", "e2e / vmaas failed"),
                         ("15:12", "queued", "runs", "")]
        assert not [item for item in events if item["kind"] == "auto_merge_on"], "auto-merge is GraphQL only"
        assert all(item["teams"] == [] for item in events if item["kind"] == "review")

    def test_working_groups_come_from_who_approved_for_whom(self, prs):
        cases = {
            # reviewer1 commented for wg-vmaas, then approved.
            "merged_pr": (["wg-vmaas"], 1, "wg-vmaas"),
            # Only the parent of the working groups: any one of them.
            "ejected_pr": (["maintainers"], 1, "any WG"),
            # Two code-owner requests still pending at the close; a request
            # for a person is not a team.
            "closed_pr": (["wg-connectivity", "wg-infra"], 2, "wg-connectivity, wg-infra"),
            # maintainers next to working groups adds nothing.
            LIFECYCLE: (["maintainers", "wg-caas", "wg-vmaas"], 2, "wg-caas, wg-vmaas"),
        }
        for name, (teams, count, display) in cases.items():
            graph = load_fixture(name)["graph"]
            assert prs.owner_teams(graph) == teams, name
            assert prs.wgs_required(prs.owner_teams(graph)) == count, name
            assert prs.wgs_display(prs.owner_teams(graph)) == display, name
        assert prs.owner_teams(None) is None and prs.wgs_required(None) is None
        assert (prs.wgs_required([]), prs.wgs_display([])) == (0, "none")
        assert prs.required_teams(load_fixture(LIFECYCLE)["graph"]) == {"wg-caas", "wg-vmaas"}

    def test_the_teams_come_from_github_then_from_the_review_requests(self, prs):
        events = lifecycle_of(prs)
        graph = load_fixture(LIFECYCLE)["graph"]
        assert prs.requested_teams(events) == ["wg-caas", "wg-vmaas"], "team requests, not people"
        assert prs.code_owner_teams(events, graph) == (["maintainers", "wg-caas", "wg-vmaas"], "codeowner")
        assert prs.code_owner_teams(events, {**graph, "teams_unknown": True}) == (["wg-caas", "wg-vmaas"], "hidden")
        assert prs.code_owner_teams(events, None) == (["wg-caas", "wg-vmaas"], "hidden")
        no_teams = {**graph, "reviews": {"nodes": []}, "reviewRequests": {"nodes": []}}
        assert prs.code_owner_teams(events, no_teams) == (["wg-caas", "wg-vmaas"], "requested")
        assert prs.code_owner_teams([], no_teams) == ([], "codeowner"), "no team at all: none"

    def test_the_wgs_filter_reads_the_plus_however_it_arrives(self, prs):
        assert [prs.wgs_filter(value) for value in ("", "all", "$__all", "0", "1", "2", "3", "3+", "3plus", "x")] == [
            "", "", "", "0", "1", "2", "3plus", "3plus", "3plus", "",
        ]

    def test_the_cycles_keep_the_order_of_the_stretches(self, prs):
        segments = [
            {"state": "waiting_review", "seconds": 10}, {"state": "with_author", "seconds": 20},
            {"state": "waiting_review", "seconds": 30}, {"state": "approved", "seconds": 40},
            {"state": "in_queue", "seconds": 50},
        ]
        row = prs.lifecycle_cycles(segments)
        assert list(row) == prs._cycle_fields()
        assert {key: value for key, value in row.items() if value} == {
            "waiting_review_1": 10, "with_author_1": 20, "waiting_review_2": 30, "approved_2": 40, "in_queue_2": 50,
        }
        many = [{"state": state, "seconds": 1} for _ in range(12) for state in ("waiting_review", "with_author")]
        row = prs.lifecycle_cycles(many)
        last = prs.LIFECYCLE_CYCLES
        assert row[f"waiting_review_{last}"] == 12 - last + 1, "the rounds past the last cycle add up in it"
        assert sum(value or 0 for value in row.values()) == 24


class TestLifecycleStored:
    def test_the_backfill_stores_the_lifecycle_and_its_events(self, prs, lifecycle_service, lifecycle_github):
        summary = run_backfill(lifecycle_service)
        assert summary["prs_stored"] == 1
        assert summary["graphql_calls"] == 1
        assert summary["graphql_remaining"] == 4990
        assert lifecycle_github.posts == ["graphql:osac#104"]
        row = pr_row(lifecycle_service, 104)
        assert row["record_version"] == prs.RECORD_VERSION
        assert (row["files_changed"], row["additions"], row["deletions"]) == (7, 240, 31)
        assert json.loads(row["owner_teams"]) == ["maintainers", "wg-caas", "wg-vmaas"]
        assert row["wgs_required"] == 2
        assert (row["review_rounds"], row["reapprovals"], row["rebase_rereviews"]) == (5, 2, 2)
        assert (row["approvals_dismissed"], row["merge_commits"], row["auto_merge"]) == (2, 1, 1)
        assert (row["queue_entries"], row["queue_removals"]) == (2, 1)
        assert json.loads(row["removal_reasons"]) == ["failed checks"]
        # The queue entry is GitHub's own time; no merge_group run is needed.
        assert row["enqueued_at"] == row["queued_at"] == at("13:05")
        # The entry GitHub merged at 16:00 was the one the merger enqueued at 15:12.
        assert row["merged_by"] == "author4"
        assert row["merged_via"] == "queue"
        # A dismissed approval was still the first one.
        assert row["first_approval_at"] == at("11:00")
        assert row["first_review_at"] == at("10:00")
        # The review ends at the final approval, the last one before the first
        # queue entry: rev-caas at 13:00, dismissed later by the rebase.
        assert row["last_approval_at"] == at("13:00")
        assert row["review_seconds"] == 3 * 3600, "first review to the final approval"
        assert row["waiting_seconds"] == row["last_approval_wait_seconds"] == 5 * 60, "final approval to the queue"
        assert [segment["state"] for segment in json.loads(row["lifecycle"])][:4] == [
            "draft", "waiting_review", "with_author", "partly_approved",
        ]
        timeline = rows(lifecycle_service, "SELECT * FROM pr_timeline WHERE number = 104 ORDER BY seq")
        assert len(timeline) == 19
        assert (timeline[0]["kind"], timeline[0]["label"], timeline[0]["since_open_s"]) == (
            "opened", "Opened as a draft", 0,
        )
        assert (timeline[-1]["kind"], timeline[-1]["since_open_s"]) == ("merged", 8 * 3600)
        assert next(item for item in timeline if item["kind"] == "dequeued")["detail"] == "failed checks"

    def test_a_force_run_rewrites_the_events_in_place(self, lifecycle_service):
        run_backfill(lifecycle_service)
        run_backfill(lifecycle_service, force=True)
        assert len(rows(lifecycle_service, "SELECT * FROM pr_timeline WHERE number = 104")) == 19

    def test_the_pull_request_document_carries_the_lifecycle(self, lifecycle_service):
        run_backfill(lifecycle_service)
        doc = lifecycle_service.get_json({"number": ["104"], "repo": [REPO]})
        chart = doc["lifecycle"][0]
        assert list(chart)[:4] == ["category", "01 · Draft", "02 · Waiting for a reviewer", "03 · With the author"]
        assert chart["04 · Waiting for another WG"] == 7200
        assert list(chart)[-1] == "11 · In the merge queue"
        assert doc["events"][0] == {
            "at": at("08:00"), "when": "05 Oct 08:00", "since_open_s": 0, "what": "Opened as a draft",
            "who": "author4", "detail": "draft", "url": "https://github.com/osac-project/osac/pull/104",
            "kind": "opened",
        }
        facts = {row["fact"]: row["value"] for row in doc["facts"]}
        assert facts["Size"] == "7 files, +240 -31 lines"
        assert facts["Working groups to approve"] == "2 (wg-caas, wg-vmaas)"
        assert facts["Review rounds"] == "5"
        assert facts["Re-approved after a change"] == "2 (2 after a rebase); the longest took 30m"
        assert facts["Merge queue"] == "2 entries, removed once (failed checks)"
        assert facts["Merge when ready"] == "used"
        assert facts["Final approval to the queue"] == "5m"

    def test_a_row_stored_before_the_lifecycle_says_not_measured(self, prs, lifecycle_service):
        run_backfill(lifecycle_service)
        with sqlite3.connect(lifecycle_service.db_file) as conn:
            columns = [name for name, _ in prs.PR_EVENT_ADDED_COLUMNS if name not in (
                "ready_at", "review_wait_seconds", "force_push_count", "changes_requested_count",
                "human_review_count", "e2e_runs", "e2e_failures", "e2e_retests", "e2e_versions", "record_version")]
            conn.execute(f"UPDATE pr_events SET {', '.join(f'{name} = NULL' for name in columns)}")
            conn.execute("DELETE FROM pr_timeline")
        doc = lifecycle_service.get_json({"number": ["104"], "repo": [REPO]})
        assert doc["lifecycle"] == [] and doc["events"] == []
        facts = {row["fact"]: row["value"] for row in doc["facts"]}
        assert facts["Review rounds"].startswith("not measured yet")
        assert facts["Working groups to approve"].startswith("not measured yet")
        assert any("stored before the lifecycle" in note for note in doc["notes"])

    def test_a_failed_graphql_answer_stores_the_older_format_and_retries(self, prs, lifecycle_service,
                                                                         lifecycle_github):
        lifecycle_github.add_graphql(REPO, 104, FakeResponse(502, text="bad gateway"))
        summary = run_backfill(lifecycle_service)
        assert summary["prs_stored"] == 1
        row = pr_row(lifecycle_service, 104)
        assert row["record_version"] == prs.COUNTS_RECORD_VERSION, "read again by a later pass"
        assert row["files_changed"] is None, "not measured, not zero"
        # The REST history still gives the lifecycle, without the queue, and
        # the working groups from the team review requests.
        assert json.loads(row["lifecycle"])[0]["state"] == "draft"
        assert (row["wgs_required"], row["owner_teams_source"]) == (2, "hidden")
        lifecycle_github.add_graphql(REPO, 104, graphql_response(load_fixture(LIFECYCLE)["graph"]))
        run_backfill(lifecycle_service)
        row = pr_row(lifecycle_service, 104)
        assert (row["record_version"], row["wgs_required"]) == (prs.RECORD_VERSION, 2)

    def test_refused_teams_fall_back_to_the_team_review_requests(self, prs, lifecycle_service,
                                                                 lifecycle_github, caplog):
        graph = load_fixture(LIFECYCLE)["graph"]
        lifecycle_github.add_graphql(REPO, 104, refused_teams_response(graph))
        prs._TEAMS_WARNED_AT[0] = float("-inf")
        with caplog.at_level("WARNING", logger=prs.logger.name):
            summary = run_backfill(lifecycle_service)
        assert summary["teams_refused"] == 1
        refusals = [record for record in caplog.records if "code-owner team names" in record.getMessage()]
        assert len(refusals) == 1 and "Members: Read-only" in refusals[0].getMessage()
        assert not [record for record in caplog.records if record.getMessage().startswith("GitHub GraphQL errors")], (
            "a refused field is one explained line, not the raw errors"
        )
        row = pr_row(lifecycle_service, 104)
        assert row["record_version"] == prs.RECORD_VERSION
        # The REST timeline's team review requests stand in: wg-vmaas and
        # wg-caas, the two CODEOWNERS asked for.
        assert json.loads(row["owner_teams"]) == ["wg-caas", "wg-vmaas"]
        assert (row["wgs_required"], row["owner_teams_source"]) == (2, "hidden")
        # Who approved for which team is what GitHub hid: no partial state.
        assert "partly_approved" not in {segment["state"] for segment in json.loads(row["lifecycle"])}
        assert (row["files_changed"], row["queue_entries"], row["auto_merge"]) == (7, 2, 1), "the rest is kept"
        facts = {fact["fact"]: fact["value"] for fact in lifecycle_service.get_json(
            {"number": ["104"], "repo": [REPO]})["facts"]}
        assert facts["Working groups to approve"].startswith("2 (wg-caas, wg-vmaas), from the team review requests")

        # Still refused: read again once per pass, then left alone.
        assert run_backfill(lifecycle_service)["prs_stored"] == 1
        # The token can read teams now: the working groups fill in.
        lifecycle_github.add_graphql(REPO, 104, graphql_response(graph))
        assert run_backfill(lifecycle_service)["prs_stored"] == 1
        row = pr_row(lifecycle_service, 104)
        assert (row["wgs_required"], row["owner_teams_source"]) == (2, "codeowner")
        assert "partly_approved" in {segment["state"] for segment in json.loads(row["lifecycle"])}
        assert run_backfill(lifecycle_service)["prs_stored"] == 0, "complete now: skipped"

    def test_one_refusal_spares_the_other_rows_of_the_pass(self, prs, service, github):
        for name in ("merged_pr", "ejected_pr", "closed_pr"):
            created = datetime.fromisoformat(load_fixture(name)["pr"]["created_at"].replace("Z", "+00:00"))
            github.add(runs_window_path(created, NOW), FakeResponse(
                payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}))
        run_backfill(service)
        with sqlite3.connect(service.db_file) as conn:
            # Stored before the teams' source was kept.
            conn.execute("UPDATE pr_events SET owner_teams_source = NULL")
        for name in ("merged_pr", "ejected_pr", "closed_pr"):
            fixture = load_fixture(name)
            github.add_graphql(REPO, fixture["pr"]["number"], refused_teams_response(fixture["graph"]))
        summary = run_backfill(service)
        assert (summary["prs_stored"], summary["prs_skipped"], summary["teams_refused"]) == (1, 2, 1), (
            "the first refusal says the token cannot read teams; the rest wait for a pass that can"
        )

    def test_refused_queue_events_fall_back_to_the_runs(self, prs):
        graph = {**load_fixture(LIFECYCLE)["graph"], "timeline": None}
        fixture = load_fixture(LIFECYCLE)
        attempt = {"started_at": at("13:06"), "completed_at": at("15:59"), "ejected": 0, "conclusion": "success",
                   "url": "https://run/1"}
        events = prs.lifecycle_events(fixture["pr"], fixture["timeline"], fixture["reviews"], fixture["commits"],
                                      graph, [attempt])
        assert [(item["at"][11:16], item["source"]) for item in events if item["kind"] == "queued"] == [
            ("13:06", "runs"),
        ]

    def test_the_exporter_posts_the_query(self, wfe, exporter, github, monkeypatch):
        # This module's github fixture does not patch requests; the POST
        # must not leave the test.
        monkeypatch.setattr(wfe.requests, "post", github.post)
        github.add_graphql(REPO, 7, graphql_response({"changedFiles": 1}))
        resp = exporter._post(f"{wfe.API_URL}/graphql", {"query": "query", "variables": {"name": REPO, "number": 7}})
        assert resp.ok
        assert github.posts == [f"graphql:{REPO}#7"]

    def test_a_graphql_error_payload_is_a_failed_answer(self, prs, lifecycle_service, lifecycle_github):
        lifecycle_github.add_graphql(REPO, 104, FakeResponse(payload={"errors": [{"message": "rate limited"}]}))
        run_backfill(lifecycle_service)
        assert pr_row(lifecycle_service, 104)["record_version"] == prs.COUNTS_RECORD_VERSION

    def test_a_low_graphql_budget_stops_the_pass(self, prs, lifecycle_service, lifecycle_github):
        lifecycle_github.add_graphql(REPO, 104, graphql_response(load_fixture(LIFECYCLE)["graph"], remaining=50))
        summary = run_backfill(lifecycle_service)
        assert "GraphQL points remaining 50" in summary["stopped_early"]
        assert summary["listing_complete"] is False

    def test_refresh_old_refetches_every_older_row_in_one_pass(self, prs, service, github, monkeypatch):
        for name in ("merged_pr", "ejected_pr", "closed_pr"):
            created = datetime.fromisoformat(load_fixture(name)["pr"]["created_at"].replace("Z", "+00:00"))
            github.add(runs_window_path(created, NOW), FakeResponse(
                payload={"total_count": 7, "workflow_runs": load_fixture("merge_group_runs")["runs"]}))
        run_backfill(service)
        with sqlite3.connect(service.db_file) as conn:
            conn.execute("UPDATE pr_events SET record_version = 2")
        monkeypatch.setattr(prs, "LEGACY_REFRESH_PER_PASS", 1)
        service.refresh_old = True
        summary = run_backfill(service)
        assert summary["prs_stored"] == 3, "no per-pass bound"
        upgraded = rows(service, "SELECT number FROM pr_events WHERE record_version = ?", (prs.RECORD_VERSION,))
        assert len(upgraded) == 3

    def test_the_command_line_refresh_old_runs_a_full_pass(self, prs, monkeypatch, tmp_path):
        seen = {}

        def backfill(self, days, force, limit, mode):
            seen.update(days=days, mode=mode, refresh_old=self.refresh_old)
            return {"ok": True}

        monkeypatch.setattr(prs.CIObservePRs, "backfill", backfill)
        monkeypatch.setattr(prs.CIObservePRs, "_refresh_old_due", lambda self, now: False)
        monkeypatch.setattr(prs, "StandaloneAPI", lambda: object())
        assert prs.main(["--days", "90", "--refresh-old", "--db", str(tmp_path / "prs.db")]) == 0
        assert seen == {"days": 90, "mode": "full", "refresh_old": True}
        assert prs.main(["--days", "90", "--db", str(tmp_path / "prs.db")]) == 0
        assert seen == {"days": 90, "mode": "auto", "refresh_old": False}

    def test_an_open_pull_request_gets_its_lifecycle_to_now(self, prs, service, github):
        run_backfill(service)
        fixture = load_fixture(LIFECYCLE)
        open_pr = {**fixture["pr"], "number": 905, "state": "open", "merged_at": None, "closed_at": None}
        github.add(f"/repos/osac-project/{REPO}/pulls/905", FakeResponse(payload=open_pr))
        timeline = [item for item in fixture["timeline"] if item.get("event") != "merged"]
        route_pr(github, {**fixture, "pr": open_pr, "timeline": timeline}, number=905)
        graph = {**fixture["graph"], "timelineItems": {"pageInfo": {"hasNextPage": False}, "nodes": [
            node for node in fixture["graph"]["timelineItems"]["nodes"] if node["createdAt"] < at("15:00")
        ]}}
        github.add_graphql(REPO, 905, graphql_response(graph))

        doc = service.get_json({"number": ["905"], "repo": [REPO]})

        assert doc["source"] == "live"
        chart = doc["lifecycle"][0]
        last = list(chart)[-1]
        # Re-approved by both working groups at 15:10 and not queued again:
        # approved, not queued, up to the page's now.
        assert last.endswith("Approved, not queued")
        assert chart[last] == round((NOW - datetime(2026, 10, 5, 15, 10, tzinfo=UTC)).total_seconds())
        assert doc["events"][-1]["what"] == "Approved"
        assert {row["fact"]: row["value"] for row in doc["facts"]}["Working groups to approve"] == (
            "2 (wg-caas, wg-vmaas)"
        )


class TestAcrossPullRequests:
    @pytest.fixture
    def filled(self, service, lifecycle_github, github):
        """The three fixture pull requests and #104 in one store."""
        run_backfill(service)
        fixture = load_fixture(LIFECYCLE)
        route_pr(github, fixture)
        github.add(PULLS_PATH, FakeResponse(payload=[fixture["pr"]]))
        created = datetime.fromisoformat(fixture["pr"]["created_at"].replace("Z", "+00:00"))
        github.add(runs_window_path(created, NOW), FakeResponse(payload={"total_count": 0, "workflow_runs": []}))
        run_backfill(service)
        return service

    def test_the_index_filters_by_author_and_working_groups(self, filled):
        everything = filled.get_json({"days": ["30"]})
        assert [row["number"] for row in everything["prs"]] == [104, 103, 102, 101]
        assert everything["authors"] == [
            {"author": "author1", "label": "author1 (1)"}, {"author": "author2", "label": "author2 (1)"},
            {"author": "author3", "label": "author3 (1)"}, {"author": "author4", "label": "author4 (1)"},
        ]
        one = filled.get_json({"days": ["30"], "author": ["author4"]})
        assert [row["number"] for row in one["prs"]] == [104]
        assert one["authors"] == everything["authors"], "the author list does not filter itself"
        assert one["kpis"][0]["prs"] == 1
        assert "author author4" in one["notes"][-1]
        two = filled.get_json({"days": ["30"], "wgs": ["2"]})
        assert [row["number"] for row in two["prs"]] == [104, 102]
        assert [row["number"] for row in filled.get_json({"days": ["30"], "wgs": ["1"]})["prs"]] == [103, 101]
        assert filled.get_json({"days": ["30"], "wgs": ["3+"]})["prs"] == []
        assert len(filled.get_json({"days": ["30"], "author": ["all"], "wgs": ["all"]})["prs"]) == 4
        assert "var-pr_author=author4&var-wgs=all" in one["prs"][0]["detail_url"], "the filters ride along"
        # Opening a pull request from the unfiltered list keeps it
        # unfiltered: before, the link set the author filter to the row's
        # author, and the list above the opened pull request shrank to it.
        assert all("var-pr_author=$__all&" in row["detail_url"] for row in everything["prs"])

    def test_the_index_serves_every_across_pr_view(self, filled):
        doc = filled.get_json({"days": ["30"]})
        assert [point["pull_request"] for point in doc["scatter_wg1"]] == [
            "#103 Retry the metrics exporter", "#101 Add VM restart coverage",
        ]
        assert [point["hours"] for point in doc["scatter_wg2"]] == [8.0]
        assert doc["scatter_wg2"][0]["teams"] == "wg-caas, wg-vmaas"
        assert doc["scatter_wg0"] == doc["scatter_wg3plus"] == doc["scatter_unknown"] == []
        by_wgs = {row["group"]: row for row in doc["time_by_wgs"]}
        assert by_wgs["2 WGs · 1 PR"]["partly_approved"] == 7800
        assert by_wgs["No working group · 0 PRs"]["draft"] is None, "no pull request is not zero"
        assert doc["time_by_files"][0]["group"].startswith("up to 2 files")
        assert doc["rounds_histogram"] == [
            {"bucket": "0", "prs": 0}, {"bucket": "1", "prs": 2}, {"bucket": "2", "prs": 0},
            {"bucket": "3", "prs": 0}, {"bucket": "4", "prs": 0}, {"bucket": "5+", "prs": 1},
        ]
        assert [row["prs"] for row in doc["queue_histogram"]] == [0, 0, 2, 1, 0]
        assert doc["wgs_histogram"] == [
            {"bucket": "No working group", "prs": 0}, {"bucket": "1 WG", "prs": 2},
            {"bucket": "2 WGs", "prs": 1}, {"bucket": "3+ WGs", "prs": 0},
        ]
        weeks = [row["week"] for row in doc["merge_time_heatmap"]]
        assert weeks == sorted(weeks) and len(weeks) == 5, "every week of the window, the empty ones too"
        merged_week = next(row for row in doc["merge_time_heatmap"] if row["week"] == "2026-10-05")
        assert merged_week["h4_24"] == 1, "#104 took 8 hours"
        # Grafana draws a heatmap row over the interval ending at its time.
        assert merged_week["week_end"] == "2026-10-12"
        slowest = doc["lifecycles"]
        assert slowest[0]["pull_request"].startswith("#104 ")
        assert slowest[0]["partly_approved_1"] == 7200 and slowest[0]["partly_approved_2"] == 600
        kpis = doc["kpis"][0]
        assert kpis["lifecycle_prs"] == 3
        assert kpis["multi_wg_share"] == round(1 / 3, 4)
        assert kpis["reapproved_share"] == round(1 / 3, 4)
        assert kpis["last_approval_wait_median_s"] == 600

    def test_the_index_is_built_once_for_the_panels_that_ask_together(self, prs, filled, monkeypatch):
        calls = []
        original = prs.CIObservePRs.index_document

        def counting(self, *args, **kwargs):
            calls.append(args)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(prs.CIObservePRs, "index_document", counting)
        prs._INDEX_CACHE.clear()
        first = filled.get_json({"days": ["30"]})
        assert filled.get_json({"days": ["30"]}) is first
        assert len(calls) == 1
        filled.get_json({"days": ["30"], "author": ["author1"]})
        assert len(calls) == 2, "another filter is another document"
        with sqlite3.connect(filled.db_file) as conn:
            conn.execute("UPDATE pr_events SET title = 'Renamed' WHERE number = 101")
        assert next(row for row in filled.get_json({"days": ["30"]})["prs"] if row["number"] == 101)["title"] == (
            "Renamed"
        ), "a write to the store is never hidden"
        assert len(calls) == 3

    def test_the_list_leaves_out_the_raw_lifecycle(self, filled):
        row = filled.get_json({"days": ["30"]})["prs"][0]
        for column in ("lifecycle", "lifecycle_seconds", "removal_reasons", "owner_teams"):
            assert column not in row, column
        assert row["teams_display"] == "wg-caas, wg-vmaas"
        assert row["lines_display"] == "+240 -31"

    def test_an_empty_store_still_answers_every_view(self, prs, tmp_path):
        doc = prs.CIObservePRs(db_file=str(tmp_path / "missing.db")).get_json({"days": ["30"]})
        for key in ("authors", "scatter_wg1", "time_by_wgs", "rounds_histogram", "merge_time_heatmap",
                    "lifecycles", "lifecycle", "events", "facts"):
            assert key in doc, key
        assert doc["lifecycles"] == [] and doc["authors"] == []
