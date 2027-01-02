"""The polling cycle of workflow-exporter.py: collect(), completed runs, main()."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from helpers import FakeResponse, make_gh_job, make_job, make_run, make_step, rows


def gauge(metric, **labels):
    return metric.labels(**labels)._value.get()


def counter(metric, **labels):
    return metric.labels(**labels)._value.get()


@pytest.fixture
def R(wfe):
    return lambda path: f"/repos/{wfe.ORG}/{path}"





class TestProcessCompletedRun:
    def test_skips_ignored_and_current_runs(self, exporter):
        assert not exporter._process_completed_run("osac", make_run(event="dynamic"))
        exporter._upsert_job(make_job(id=100))
        assert not exporter._process_completed_run("osac", make_run())

    def test_skips_failed_jobs_fetch(self, exporter):
        assert not exporter._process_completed_run("osac", make_run())
        assert rows(exporter, "SELECT id FROM jobs") == []

    def test_records_failure_and_metrics(self, exporter, wfe, github, R):
        wf = "E2E metrics test"
        github.add(R("osac/actions/runs/100/attempts/1/jobs?per_page=30"), FakeResponse(payload={"jobs": [
            make_gh_job("e2e", "failure", [make_step("Run E2E tests", "failure")])]}))
        run = make_run(name=wf, conclusion="failure")
        before = counter(wfe.failed_step_total, org=wfe.ORG, workflow=wf, step="Run E2E tests")
        assert exporter._process_completed_run("osac", run)
        assert counter(wfe.completed_runs, org=wfe.ORG, repo="osac", workflow=wf, conclusion="failure") == 1
        assert counter(wfe.failed_step_total, org=wfe.ORG, workflow=wf, step="Run E2E tests") == before + 1
        row = rows(exporter, "SELECT failure_reason, failed_step FROM jobs")[0]
        assert row == {"failure_reason": "test", "failed_step": "e2e → Run E2E tests"}
        # The same attempt again changes nothing.
        assert not exporter._process_completed_run("osac", run)

    def test_upsert_race_returns_false(self, exporter, github, R, monkeypatch):
        github.add(R("osac/actions/runs/100/attempts/1/jobs?per_page=30"), FakeResponse(payload={"jobs": []}))
        monkeypatch.setattr(exporter, "_upsert_job", lambda record: False)
        assert not exporter._process_completed_run("osac", make_run(run_started_at=None))


class TestCollect:
    @pytest.fixture
    def setup(self, exporter, wfe, monkeypatch):
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac", "quiet", "broken"])
        monkeypatch.setattr(exporter, "_refresh_pr_map", lambda repos: None)
        return exporter

    def test_full_cycle(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 2}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 1}))
        # A quiet repo answers a real zero, which is published as zero.
        github.add(R("quiet/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("quiet/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 0}))
        queued = [
            make_run(id=1, name="E2E VMaaS", status="queued", conclusion=None),
            make_run(id=2, name="pre-commit", status="queued", conclusion=None),
        ]
        in_progress = [make_run(id=3, name="E2E CaaS", status="in_progress", conclusion=None)]
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: (
            [dict(exporter._make_job_record(queued[0], repo), zombie=True),
             exporter._make_job_record(queued[1], repo),
             exporter._make_job_record(in_progress[0], repo)], True))
        github.add(R("osac/actions/runs?status=completed&per_page=50"),
                   FakeResponse(payload={"workflow_runs": [make_run(id=10, name="Unit tests")]}))
        github.add(R("osac/actions/runs/10/attempts/1/jobs?per_page=30"), FakeResponse(payload={"jobs": []}))
        # A repo whose count raises: the exception path must not publish
        # by-category gauges from the surviving repos either -- an
        # undercount that looks like a real drop is not an answer.
        github.add(R("broken/actions/runs?status=queued&per_page=1"), RuntimeError("boom"))

        # Runs that were active last cycle and are gone now.
        exporter.active_runs = [
            {"id": 3, "repo": "osac"},
            {"id": 20, "repo": "osac"},
            {"id": 21, "repo": "osac"},
            {"id": 22, "repo": "osac"},
            {"id": 23, "repo": "osac"},
        ]
        github.add(R("osac/actions/runs/20"), FakeResponse(payload=make_run(id=20, name="Long E2E")))
        github.add(R("osac/actions/runs/20/attempts/1/jobs?per_page=30"), FakeResponse(payload={"jobs": []}))
        github.add(R("osac/actions/runs/21"), FakeResponse(payload=make_run(id=21, status="in_progress")))
        github.add(R("osac/actions/runs/22"), RuntimeError("boom"))
        # "broken" answers a real failure on its counts (not an omitted
        # route): its gauges keep their previous values and the by-category
        # gauges are skipped, per the _run_count None contract.
        wfe.queued_runs.labels(org=org, repo="broken").set(5)
        wfe.queued_by_category.labels(org=org, category="lint").set(7)

        # Recent: the cycle evicts jobs older than the 30-day job history,
        # and a fixed date stops being recent.
        recent = (datetime.now(UTC) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        exporter._upsert_job(make_job(id=50, event="merge_group", branch="gh-readonly-queue/main/pr-5-ab",
                                      created_at=recent, updated_at=recent))
        exporter.collect()

        assert gauge(wfe.queued_runs, org=org, repo="osac") == 1
        assert gauge(wfe.zombie_runs, org=org, repo="osac") == 1
        assert gauge(wfe.in_progress_runs, org=org, repo="osac") == 1
        assert gauge(wfe.queued_runs, org=org, repo="quiet") == 0
        assert gauge(wfe.queued_total, org=org) == 1
        assert gauge(wfe.zombie_total, org=org) == 1
        # "broken" raised mid-collection, so the by-category gauges keep
        # their previous values instead of publishing an undercount.
        assert gauge(wfe.queued_by_category, org=org, category="lint") == 7
        assert gauge(wfe.in_progress_by_category, org=org, category="e2e") == 0
        # Its per-repo gauges keep their last values too.
        assert gauge(wfe.queued_runs, org=org, repo="broken") == 5
        stored = {r["id"] for r in rows(exporter, "SELECT id FROM jobs")}
        # Run 20's completion is NOT stored this cycle: the dropped-active
        # catch-up is gated on active_runs_complete, and "broken" raised.
        # The reconciliation covers it within 48 hours -- honest delay, not
        # a fabricated completion.
        assert stored == {10, 50}
        # Run 21 (still in_progress per its fetch) is not re-added: the
        # dropped-active catch-up that would re-add it is skipped this
        # cycle. It is neither completed nor lost -- the reconciliation
        # covers it.
        assert {r["id"] for r in exporter.active_runs} == {1, 2, 3}
        assert exporter._pr_backfill_done
        assert rows(exporter, "SELECT pr_display FROM jobs WHERE id = 50") == [{"pr_display": "#5"}]

    def test_incomplete_active_fetch_keeps_category_gauges(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        wfe.queued_by_category.labels(org=org, category="release").set(7)
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 3}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 1}))
        # Every repo answers its counts, so the per-repo gauges publish; the
        # active fetch itself fails, so the by-category gauges keep their
        # previous values instead of an undercount that looks like a drop.
        github.add(R("quiet/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("quiet/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 1}))
        exporter.active_runs = [{"id": 99, "repo": "osac"}]

        def fetch(repo):
            if repo == "osac":
                return [], False
            raise RuntimeError("boom")

        monkeypatch.setattr(exporter, "_fetch_active_runs", fetch)
        exporter.collect()
        assert gauge(wfe.queued_runs, org=org, repo="osac") == 3
        assert gauge(wfe.zombie_runs, org=org, repo="osac") == 0
        assert gauge(wfe.queued_by_category, org=org, category="release") == 7
        assert R("osac/actions/runs/99") not in github.calls
        assert exporter.active_runs == []

    def _active(self, exporter, repo):
        """A pull-request run with three e2e suites running, plus a lint run: the run row
        is the flow's own bookkeeping (automation), each suite is an e2e row of its own."""
        pr_run = exporter._make_job_record(make_run(id=1, name="E2E for pull requests", status="in_progress",
                                                    conclusion=None), repo)
        pr_run["category"] = "automation"
        suites = [dict(pr_run, id=100 + n, run_id=1, suite=True, category="e2e", status="in_progress")
                  for n in range(3)]
        lint = exporter._make_job_record(make_run(id=2, name="pre-commit", status="in_progress", conclusion=None), repo)
        lint["category"] = "lint"
        return [pr_run, *suites, lint]

    def test_in_progress_total_is_the_e2e_jobs_plus_everything_else(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        # GitHub counts two RUNS in progress (the pull-request run and the lint run).
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 2}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        active = self._active(exporter, "osac")
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: (active, True))
        exporter.collect()

        # The e2e series counts the three suites that are actually running ...
        assert gauge(wfe.in_progress_by_category, org=org, category="e2e") == 3
        assert gauge(wfe.in_progress_by_category, org=org, category="automation") == 1
        assert gauge(wfe.in_progress_by_category, org=org, category="lint") == 1
        # ... and "All" is e2e plus the rest (3 + 1 + 1), not GitHub's 2 runs, so e2e never exceeds it.
        total = gauge(wfe.in_progress_total, org=org)
        assert total == 5
        assert gauge(wfe.in_progress_by_category, org=org, category="e2e") <= total
        # The per-repo gauge still reports GitHub's run count.
        assert gauge(wfe.in_progress_runs, org=org, repo="osac") == 2

    def test_integration_legs_are_not_counted_as_e2e_load(self, setup, wfe, github, R, monkeypatch):
        """The e2e series is the load of the e2e runner pool (4 jobs per host): an integration leg is an
        e2e row for ci-observe but runs on a GitHub-hosted runner, so it is counted as its own category.
        The total still holds every running job."""
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 1}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 2}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        active = self._active(exporter, "osac")
        legs = [dict(active[1], id=200 + n, workflow=name, status=status)
                for n, (name, status) in enumerate((("IT fulfillment (Tests)", "in_progress"),
                                                    ("IT CaaS (Tests)", "in_progress"),
                                                    ("IT operator (Flake detection)", "queued")))]
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: ([*active, *legs], True))
        exporter.collect()

        assert gauge(wfe.in_progress_by_category, org=org, category="e2e") == 3
        assert gauge(wfe.in_progress_by_category, org=org, category="integration") == 2
        assert gauge(wfe.queued_by_category, org=org, category="e2e") == 0
        assert gauge(wfe.queued_by_category, org=org, category="integration") == 1
        # 3 suites + 2 legs + the flow's own row + the lint run.
        assert gauge(wfe.in_progress_total, org=org) == 7

    def test_incomplete_active_fetch_keeps_the_in_progress_total(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        wfe.in_progress_total.labels(org=org).set(9)
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 2}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: ([], False))
        exporter.collect()
        # A partial fetch would undercount, so the total keeps its last value like the categories do.
        assert gauge(wfe.in_progress_total, org=org) == 9

    def test_unreadable_integration_jobs_hold_back_only_the_totals(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        wfe.in_progress_total.labels(org=org).set(9)
        wfe.in_progress_by_category.labels(org=org, category="e2e").set(4)
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 1}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 1}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        # Run 20 was active last cycle and is gone now: its completion must still be caught up.
        exporter.active_runs = [{"id": 20, "repo": "osac"}]
        github.add(R("osac/actions/runs/20"), FakeResponse(payload=make_run(id=20, name="CI")))
        github.add(R("osac/actions/runs/20/attempts/1/jobs?per_page=30"), FakeResponse(payload={"jobs": []}))

        def fetch(repo):
            # What the real fetch does when a CI run's jobs cannot be read: the listing is complete,
            # the run is flagged.
            exporter._active_jobs_unread.add(1)
            queued = dict(exporter._make_job_record(make_run(id=2, name="pre-commit", status="queued",
                                                             conclusion=None), repo), zombie=True)
            running = exporter._make_job_record(make_run(id=1, name="CI", status="in_progress", conclusion=None),
                                                repo)
            return [queued, running], True

        monkeypatch.setattr(exporter, "_fetch_active_runs", fetch)
        exporter.collect()
        # The total and the categories keep their last values ...
        assert gauge(wfe.in_progress_total, org=org) == 9
        assert gauge(wfe.in_progress_by_category, org=org, category="e2e") == 4
        # ... but the queued listing was fine: the zombie is still counted as one ...
        assert gauge(wfe.zombie_runs, org=org, repo="osac") == 1
        # ... and the run that dropped out of the list is still caught up.
        assert 20 in {r["id"] for r in rows(exporter, "SELECT id FROM jobs")}

    def test_oldest_queued_age_is_the_longest_wait_without_zombies(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 3}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        stamp = lambda minutes: (datetime.now(UTC) - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")

        def queued(run_id, minutes, **extra):
            record = exporter._make_job_record(make_run(id=run_id, name="pre-commit", status="queued",
                                                        conclusion=None), "osac")
            return dict(record, queued_since=stamp(minutes), **extra)

        # A zombie waiting for days must not count; of the real ones the 90-minute wait is the oldest.
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: (
            [queued(1, 90), queued(2, 5), queued(3, 60 * 24 * 8, zombie=True)], True))
        exporter.collect()
        age = gauge(wfe.oldest_queued_age, org=org)
        assert 90 * 60 <= age < 91 * 60

    def test_oldest_queued_age_is_kept_on_a_partial_fetch(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 1}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        wfe.oldest_queued_age.labels(org=org).set(4000)
        monkeypatch.setattr(exporter, "_fetch_active_runs", lambda repo: ([], False))
        exporter.collect()
        # A partial fetch could miss the oldest run: the last value stays instead of reading as calm.
        assert gauge(wfe.oldest_queued_age, org=org) == 4000

    def test_oldest_queued_age_is_zero_when_nothing_is_queued(self, setup, wfe, github, R, monkeypatch):
        exporter = setup
        org = wfe.ORG
        monkeypatch.setattr(wfe, "REPOS_FILTER", ["osac"])
        github.add(R("osac/actions/runs?status=queued&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=in_progress&per_page=1"), FakeResponse(payload={"total_count": 0}))
        github.add(R("osac/actions/runs?status=completed&per_page=50"), FakeResponse(payload={"workflow_runs": []}))
        wfe.oldest_queued_age.labels(org=org).set(4000)
        exporter.collect()
        assert gauge(wfe.oldest_queued_age, org=org) == 0


class TestMain:
    class Stop(BaseException):
        pass

    def test_requires_token(self, wfe, monkeypatch):
        monkeypatch.setattr(wfe, "TOKEN", None)
        with pytest.raises(SystemExit):
            wfe.main()

    def test_backfill_mode(self, wfe, monkeypatch):
        calls = []

        class FakeExporter:
            def backfill(self, days):
                calls.append(days)

        monkeypatch.setattr(wfe, "TOKEN", "t")
        monkeypatch.setattr(wfe, "WorkflowExporter", FakeExporter)
        monkeypatch.setenv("BACKFILL_DAYS", "3")
        wfe.main()
        assert calls == [3]

    def test_serve_mode_polls_until_stopped(self, wfe, monkeypatch):
        events = []

        class FakeExporter:
            def initial_load(self):
                events.append("load")

            def start_capture_poll(self):
                events.append("captures")

            def collect(self):
                events.append("collect")
                if events.count("collect") == 1:
                    raise RuntimeError("one bad cycle")

        class FakeServer:
            def __init__(self, addr, handler):
                events.append(("server", addr[1], handler))

            def serve_forever(self):
                events.append("serving")

        def sleep(seconds):
            if events.count("collect") == 2:
                raise self.Stop

        monkeypatch.setattr(wfe, "TOKEN", "t")
        monkeypatch.delenv("BACKFILL_DAYS", raising=False)
        monkeypatch.setattr(wfe, "WorkflowExporter", FakeExporter)
        monkeypatch.setattr(wfe, "ThreadingHTTPServer", FakeServer)
        monkeypatch.setattr(wfe.time, "sleep", sleep)
        monkeypatch.setattr(wfe.ExporterHandler, "exporter", None)
        with pytest.raises(self.Stop):
            wfe.main()
        assert ("server", wfe.PORT, wfe.ExporterHandler) in events
        assert events.count("collect") == 2
        assert isinstance(wfe.ExporterHandler.exporter, FakeExporter)
