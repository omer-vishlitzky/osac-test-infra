"""The artifact-log rollup (ci_observe_logs.py): failed runs' error lines into
Loki with few stream labels and the run as structured metadata, every run's
signatures into trends.db, at the latest attempt, with a refusal stopping
the pass and a run's own problem recorded as the run's fact.

The root-cause catch-up riding the pass (see rc_fingerprint.py): tier 1 from
the run's stored facts, and tier 2 from the indexed bundle signatures -- the
curated table's classes, or an auto class over each signature when none
matched -- else from the step-log lane that fetches the failed job's own
log over GitHub's 302-to-blob redirect, for the runs with no indexed
signature at all; --refingerprint recomputes both tiers under the current
scheme and records replaced ids in rc_aliases."""

from __future__ import annotations

import importlib.util
import io
import json
import sqlite3
import sys
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from helpers import FakeGitHub, FakeResponse

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name):
    sys.path.insert(0, str(SCRIPTS))
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


logs = _load("ci_observe_logs")

NOW = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def bundle(files):
    """A zip of {path: text}."""
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        for path, text in files.items():
            archive.writestr(path, text)
    data.seek(0)
    return zipfile.ZipFile(data)


def run(run_id="501", outcome="failure", attempt="1", created=NOW - timedelta(hours=2),
        finished=NOW - timedelta(hours=1), suite="vmaas"):
    return {"run_id": run_id, "repo": "osac", "trigger": "scheduled", "workflow": "E2E VMaaS Full Install",
            "failed_step": "e2e → Install OSAC" if outcome == "failure" else "", "suite": suite,
            "conclusion": outcome, "outcome": outcome, "attempt": attempt, "created_at": created,
            "finished_at": finished}


INSTALL_LOG = "\n".join([
    "2026-11-20T10:05:00Z TASK [cert-manager] fatal: cert-manager cannot get lease id=4f2a9c",
    "2026-11-20T10:05:01Z ok: [host-1]",
])
POD_LOG = "E1120 10:06:00.000000 1 leader.go:42] error retrieving lock kube-system/cert-manager: forbidden\n"
SUMMARY = "=== failure summary ===\ninstall failed at the cert-manager step\n"


def test_a_failed_run_is_pushed_with_few_labels_and_its_run_as_metadata():
    archive = bundle({"aap-jobs/install.log": INSTALL_LOG, "namespaces/cm/pods/cm.log": POD_LOG,
                      "failure-summary.txt": SUMMARY})
    streams, signatures, counts = logs.read_bundle(archive, run(), NOW)
    labels = {key for group in streams for key, _ in group}
    # One stream per repository, suite, kind and stamp-day: the run and the
    # signature would make one per run and signature, and a stream shared
    # by every run of a suite would lose backfill entries older than
    # Loki's out-of-order window to a 400.
    assert labels == {"source", "repo", "suite", "kind", "bucket"}
    by_kind = {dict(group)["kind"]: values for group, values in streams.items()}
    assert set(by_kind) == {"error", "summary"}
    errors = by_kind["error"]
    assert {value[2]["run_id"] for value in errors} == {"501"}
    assert all(value[2]["attempt"] == "1" and value[2]["signature"] for value in errors)
    assert all("signature" not in value[2] for value in by_kind["summary"])
    assert counts["error_lines"] == 3 and counts["files"] == 3
    assert {signature for signature, _ in signatures} == {value[2]["signature"] for value in errors}


def test_lines_of_different_days_land_in_different_streams():
    """A stream's entries must stay within Loki's out-of-order window
    (max_chunk_age/2, 84 h here) of its newest entry: a backfill works
    through the backlog newest first, so lines days apart must not share
    a stream. The bucket is the stamp's own UTC day, so a run that spans
    midnight splits its lines across two streams."""
    across = run(created=datetime(2026, 11, 19, 23, 30, tzinfo=UTC),
                 finished=datetime(2026, 11, 20, 0, 30, tzinfo=UTC))
    lines = "\n".join([
        "2026-11-19T23:45:00Z error: before midnight",
        "2026-11-20T00:15:00Z error: after midnight",
    ])
    streams, _, _ = logs.read_bundle(bundle({"x.log": lines}), across, NOW)
    buckets = {dict(group)["bucket"]: [value[0] for value in values] for group, values in streams.items()}
    assert set(buckets) == {"2026-11-19", "2026-11-20"}
    for stamps in buckets.values():
        assert (max(stamps) - min(stamps)) / 1e9 <= 86400, "one stream spans more than a day"


def test_runs_days_apart_never_share_a_stream():
    first = logs.read_bundle(bundle({"x.log": "2026-11-19T10:00:00Z error: newer run\n"}),
                             run(run_id="1", created=datetime(2026, 11, 19, 9, tzinfo=UTC),
                                 finished=datetime(2026, 11, 19, 11, tzinfo=UTC)), NOW)
    second = logs.read_bundle(bundle({"x.log": "2026-11-16T10:00:00Z error: older run\n"}),
                              run(run_id="2", created=datetime(2026, 11, 16, 9, tzinfo=UTC),
                                  finished=datetime(2026, 11, 16, 11, tzinfo=UTC)), NOW)
    streams = {**first[0], **second[0]}
    assert len(streams) == 2
    assert {dict(group)["bucket"] for group in streams} == {"2026-11-19", "2026-11-16"}


def test_a_passing_run_pushes_nothing_and_still_counts_its_signatures():
    archive = bundle({"aap-jobs/install.log": INSTALL_LOG})
    streams, signatures, counts = logs.read_bundle(archive, run(outcome="success"), NOW)
    assert streams == {}
    assert len(signatures) == 1


def test_a_line_stamped_outside_the_run_takes_the_run_end():
    lines = "\n".join([
        f"{iso(NOW - timedelta(hours=1, minutes=30))} error: inside the run",
        f"{iso(NOW + timedelta(hours=3))} error: a skewed clock",
        "2026-10-01T08:00:00Z error: a date quoted from long ago",
        "error: no stamp at all",
    ])
    streams, _, _ = logs.read_bundle(bundle({"x.log": lines}), run(), NOW)
    stamps = {value[1].split("error: ")[1]: value[0] for values in streams.values() for value in values}
    end = int((NOW - timedelta(hours=1)).timestamp() * 1e9)
    assert stamps["inside the run"] == int((NOW - timedelta(hours=1, minutes=30)).timestamp() * 1e9)
    assert stamps["a skewed clock"] == end
    assert stamps["a date quoted from long ago"] == end
    assert stamps["no stamp at all"] == end


def test_a_run_that_just_ended_never_stamps_a_line_in_the_future():
    just = run(finished=NOW - timedelta(minutes=5))
    lines = f"{iso(NOW + timedelta(minutes=30))} error: ahead of the clock\n"
    streams, _, _ = logs.read_bundle(bundle({"x.log": lines}), just, NOW)
    [values] = streams.values()
    assert values[0][0] <= int(NOW.timestamp() * 1e9)


def test_a_run_ended_ahead_of_the_local_clock_clamps_its_unstamped_lines():
    """The fallback stamp is the run's end, held to `latest` (now): a run
    whose stored end is ahead of the local clock must not stamp its
    unstamped lines into the future, where the run-page query cannot see
    them."""
    ahead = run(finished=NOW + timedelta(minutes=90))
    streams, _, _ = logs.read_bundle(bundle({"x.log": "error: no stamp\n"}), ahead, NOW)
    [values] = streams.values()
    assert values[0][0] == int(NOW.timestamp() * 1e9)


def test_oversized_files_and_lines_are_skipped_and_counted():
    archive = bundle({"big.log": "error: x\n" * (logs.MAX_FILE_BYTES // 9 + 10),
                      "wide.log": "error: " + "y" * (logs.MAX_LINE_BYTES + 1) + "\nerror: short\n"})
    streams, _, counts = logs.read_bundle(archive, run(), NOW)
    assert counts["skipped_files"] == 1 and counts["skipped_lines"] == 1
    assert [value[1] for values in streams.values() for value in values] == ["error: short"]


# The gatherer boilerplate the signature index must not score as a failure
# discriminator (the INC-2026-11-install follow-up): the oc logs --previous
# refusal on a pod that never restarted, and the tolerations every oc
# describe pod prints.
GATHERER_LOG = "\n".join([
    'Error from server (BadRequest): previous terminated container "controller-manager"'
    ' in pod "osac-controller-7d9f8b6c5-x2k4p" not found',
    "Tolerations:                 node.kubernetes.io/not-ready:NoExecute op=Exists for 300s",
    "                             node.kubernetes.io/unreachable:NoExecute op=Exists for 300s",
    "Tolerations:",
])


def test_the_gatherers_own_boilerplate_is_not_an_error_line_or_a_signature():
    """Only failed runs are gathered fully, so the gatherer's own output
    scores 100 percent of failed and 0 percent of passing runs and used to
    outrank every real cause. It is filtered at index time and counted."""
    archive = bundle({"pods/osac-controller/describe.txt": GATHERER_LOG,
                      "aap-jobs/install.log": INSTALL_LOG})
    streams, signatures, counts = logs.read_bundle(archive, run(), NOW)
    assert counts["gatherer_lines"] == 4
    assert counts["error_lines"] == 1, "only the real error line counts"
    pushed = [value[1] for values in streams.values() for value in values]
    assert pushed == [INSTALL_LOG.splitlines()[0]], "the boilerplate is not pushed to Loki"
    assert len(signatures) == 1, "the boilerplate leaves no signature"
    assert "cert-manager cannot get lease" in next(iter(signatures))[0]


@pytest.mark.parametrize("line", [
    'Error from server (BadRequest): previous terminated container "x" in pod "y" not found',
    "node.kubernetes.io/unreachable:NoExecute op=Exists for 300s",
    "node.kubernetes.io/not-ready:NoExecute op=Exists for 300s",
    "Tolerations:",
    "Tolerations:                 node.kubernetes.io/not-ready:NoExecute op=Exists for 300s",
])
def test_one_gatherer_line_shape_at_a_time(line):
    assert logs.is_gatherer_line(line)


@pytest.mark.parametrize("line", [
    "error: a real failure",
    "E1120 10:06:00.000000 1 leader.go:42] error retrieving lock kube-system/cert-manager: forbidden",
    "node.kubernetes.io/unreachable:NoSchedule",  # a taint, not the toleration boilerplate
    "Tolerations of the pod were checked",
])
def test_a_real_error_line_is_not_mistaken_for_boilerplate(line):
    assert not logs.is_gatherer_line(line)


def test_the_pass_summary_says_how_many_gatherer_lines_were_filtered(world):
    """The count is surfaced, never dropped silently: the pass record and
    the per-run row both carry it."""
    world.run(1, "601", "failure")
    world.bundles = {"601": {"pods/describe.txt": GATHERER_LOG, "aap-jobs/install.log": INSTALL_LOG}}
    assert logs.main(["--days", "30"]) == 0
    assert "4 gatherer boilerplate line(s) filtered" in world.passes()["logs"]
    state = world.state()[("601", "vmaas")]
    assert state["gatherer_lines"] == 4
    assert state["error_lines"] == 1, "only the real error line counts"


class Response:
    def __init__(self, status, text=""):
        self.status_code = status
        self.text = text


class Session:
    """Loki: answers the pushes from `answers` (204 once they run out)."""

    def __init__(self, answers=()):
        self.answers = list(answers)
        self.pushes = []
        self.headers = {}

    def post(self, url, json=None, timeout=None, **kwargs):
        if url.endswith("/flush"):
            return Response(204)
        self.pushes.append((url, json, kwargs))
        answer = self.answers.pop(0) if self.answers else Response(204)
        if isinstance(answer, Exception):
            raise answer
        return answer


class LaneGitHub(FakeGitHub):
    """FakeGitHub plus what the step-log lane's endpoints need. GitHub
    answers the job-log endpoint with a 302 to a short-lived blob and
    requests follows it; the fake follows it too and hands the redirect
    hop's response over as `history`, the way requests does -- the hop is
    what carries the rate headers, the blob does not. An unrouted jobs
    listing answers an empty listing instead of the fake's default 404,
    so a pass test that prepared no route reads "no failed leg job", not
    a refusal; every other unrouted URL stays a loud 404."""

    def get(self, url, headers=None, timeout=None, stream=False):
        answer = super().get(url, headers=headers, timeout=timeout, stream=stream)
        location = answer.headers.get("Location")
        if answer.status_code in (301, 302, 303, 307, 308) and location:
            followed = super().get(location, headers=headers, timeout=timeout, stream=stream)
            followed.history = [answer]
            return followed
        if answer.status_code == 404 and "/actions/runs/" in url and "/jobs?" in url:
            return FakeResponse(200, payload={"total_count": 0, "jobs": []})
        return answer


def test_a_push_carries_structured_metadata_in_batches():
    session = Session()
    values = [(i, f"line {i}", {"run_id": "501", "attempt": "1", "signature": "s"}) for i in range(1, 502)]
    logs.push_streams({(("kind", "error"), ("repo", "osac"), ("source", "artifact"), ("suite", "vmaas")): values},
                      session)
    assert len(session.pushes) == 2  # 500 a push
    stream = session.pushes[0][1]["streams"][0]
    assert stream["stream"] == {"kind": "error", "repo": "osac", "source": "artifact", "suite": "vmaas"}
    assert stream["values"][0] == ["1", "line 1", {"run_id": "501", "attempt": "1", "signature": "s"}]


@pytest.mark.parametrize(("answer", "error"), [
    (Response(400, "entry too far behind"), "LokiRejected"),
    (Response(503, "ingester down"), "LokiRefused"),
    (Response(429, "rate limited"), "LokiRefused"),
    (logs.requests.exceptions.ConnectionError("refused"), "LokiRefused"),
])
def test_loki_answers_are_told_apart(answer, error):
    with pytest.raises(getattr(logs, error)):
        logs.push_streams({(("source", "artifact"),): [(1, "x", {})]}, Session([answer]))


# -- the pass -----------------------------------------------------------------------------


@pytest.fixture
def world(tmp_path, monkeypatch):
    """The exporter's job history, an empty trends.db, GitHub's bundles and Loki."""
    jobs = tmp_path / "workflow-exporter.db"
    with sqlite3.connect(jobs) as conn:
        conn.execute("CREATE TABLE jobs (id INTEGER PRIMARY KEY, run_id TEXT, repo TEXT, workflow TEXT, event TEXT,"
                     " trigger TEXT, failed_step TEXT, conclusion TEXT, created_at TEXT, updated_at TEXT,"
                     " run_attempt INTEGER, category TEXT, steps_json TEXT, timeline_json TEXT)")
    monkeypatch.setattr(logs, "EXPORTER_DB", str(jobs))
    monkeypatch.setattr(logs, "TRENDS_DB", str(tmp_path / "trends.db"))
    monkeypatch.setattr(logs, "TOKEN", "ghp_the_token")

    class World:
        bundles = {}
        session = Session()
        looked_up = []

        @staticmethod
        def run(job_id, run_id, conclusion, attempt=1, ended_hours_ago=1,
                workflow="E2E VMaaS Full Install", steps_json="[]", timeline_json=""):
            ended = NOW - timedelta(hours=ended_hours_ago)
            with sqlite3.connect(jobs) as conn:
                conn.execute("INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?,?, 'e2e', ?, ?)",
                             (job_id, run_id, "osac", workflow, "schedule", "scheduled",
                              "e2e → Install OSAC" if conclusion == "failure" else "", conclusion,
                              iso(ended - timedelta(hours=1)), iso(ended), attempt,
                              steps_json, timeline_json))

        @staticmethod
        def state():
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                conn.row_factory = sqlite3.Row
                return {(row["run_id"], row["suite"]): dict(row) for row in conn.execute("SELECT * FROM artifact_logs")}

        @staticmethod
        def signatures():
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                return sorted(conn.execute("SELECT run_id, outcome, signature FROM artifact_log_signatures"))

        @staticmethod
        def root_causes():
            """The fingerprint rows written so far, keyed by the full primary key."""
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                conn.row_factory = sqlite3.Row
                return {(row["run_id"], row["suite"], row["attempt"], row["rc_tier"]): dict(row)
                        for row in conn.execute("SELECT * FROM run_root_causes")}

        @staticmethod
        def aliases():
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                return sorted(conn.execute("SELECT old_id, new_id, reason FROM rc_aliases"))

        @staticmethod
        def lane_markers():
            """The lane's retry markers: {(run, suite, attempt): (outcome, at)}."""
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                return {(row[0], row[1], row[2]): (row[3], row[4])
                        for row in conn.execute("SELECT * FROM rc_lane_markers")}

        @staticmethod
        def passes():
            with sqlite3.connect(tmp_path / "trends.db") as conn:
                tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
                if "rollup_passes" not in tables:
                    return {}
                return dict(conn.execute("SELECT job, summary FROM rollup_passes"))

    world = World()
    # The shared GitHub budget each lookup's answer states (None: GitHub
    # sends no count), and the lookup from which GitHub says it is spent.
    world.remaining = None
    world.spent_from = None

    def list_bundle(run, headers, budget=None):
        if world.spent_from is not None and len(world.looked_up) >= world.spent_from:
            raise logs.GitHubRateLimited("osac-project/osac-ci-artifacts answered HTTP 403 to the artifact"
                                         " listing: the token's GitHub API rate limit is spent")
        world.looked_up.append((run["run_id"], run["attempt"]))
        assert headers["Authorization"] == "Bearer ghp_the_token"
        if budget is not None and world.remaining is not None:
            budget.observe(type("Answer", (), {"headers": {"X-RateLimit-Remaining": str(world.remaining)}})())
            world.remaining -= 1
        found = world.bundles.get(run["run_id"])
        return None if found is None else {"suite": run["suite"], "artifact": found, "label": "", "private": True}

    monkeypatch.setattr(logs, "list_bundle", list_bundle)
    monkeypatch.setattr(logs, "download_bundle", lambda artifact, headers, budget=None: (bundle(artifact), ""))
    monkeypatch.setattr(logs.requests, "Session", lambda: world.session)
    # The lane's GitHub endpoints, routed the way the exporter's tests
    # route the API (FakeGitHub): the bundles go through the monkey-
    # patched seams above, the job listings and job logs through this
    # fake. An unrouted jobs listing answers an empty listing, so an
    # unprepared pass test sees "no failed leg job" and no network call,
    # and only a test that routes a log asserts on it.
    world.github = LaneGitHub(logs.API_URL)
    monkeypatch.setattr(logs.requests, "get", world.github.get)
    fixed = type("FixedDatetime", (datetime,), {"now": staticmethod(lambda tz=None: NOW)})
    monkeypatch.setattr(logs, "datetime", fixed)
    return world


def test_a_pass_indexes_failed_and_passing_runs_and_records_itself(world):
    world.run(1, "501", "failure")
    world.run(2, "502", "success")
    world.bundles = {"501": {"aap-jobs/install.log": INSTALL_LOG}, "502": {"aap-jobs/install.log": INSTALL_LOG}}
    assert logs.main(["--days", "30"]) == 0
    state = world.state()
    assert {key: (row["state"], row["attempt"]) for key, row in state.items()} == {
        ("501", "vmaas"): ("indexed", "1"), ("502", "vmaas"): ("indexed", "1")}
    # Only the failed run's lines go to Loki; both runs' signatures are kept.
    pushed = {value[2]["run_id"] for _, payload, _ in world.session.pushes
              for stream in payload["streams"] for value in stream["values"]}
    assert pushed == {"501"}
    assert {(run_id, outcome) for run_id, outcome, _ in world.signatures()} == {("501", "failure"), ("502", "success")}
    assert "2 indexed" in world.passes()["logs"]


def test_the_loki_pushes_do_not_carry_the_github_token(world):
    world.run(1, "501", "failure")
    world.bundles = {"501": {"aap-jobs/install.log": INSTALL_LOG}}
    logs.main(["--days", "30"])
    assert world.session.pushes
    assert "ghp_the_token" not in repr(world.session.headers) + repr([p[2] for p in world.session.pushes])


def test_a_run_read_once_is_not_read_again_until_a_newer_attempt(world):
    world.run(1, "501", "failure")
    world.bundles = {"501": {"aap-jobs/install.log": INSTALL_LOG}}
    logs.main(["--days", "30"])
    logs.main(["--days", "30"])
    assert world.looked_up == [("501", "1")]
    # The re-run passed: its bundle is read and its signatures replace the failed attempt's.
    world.run(2, "501", "success", attempt=2)
    assert logs.main(["--days", "30"]) == 0
    assert world.looked_up == [("501", "1"), ("501", "2")]
    assert world.state()[("501", "vmaas")]["attempt"] == "2"
    assert {outcome for _, outcome, _ in world.signatures()} == {"success"}


def test_only_the_latest_attempt_of_a_suite_is_read(world):
    world.run(1, "601", "failure", attempt=1, ended_hours_ago=3, workflow="E2E vmaas (merge queue)")
    world.run(2, "601", "success", attempt=2, ended_hours_ago=1, workflow="E2E vmaas (merge queue)")
    world.bundles = {"601": {"aap-jobs/install.log": INSTALL_LOG}}
    logs.main(["--days", "30"])
    assert world.looked_up == [("601", "2")]


def test_failures_only_selects_the_latest_attempt_before_filtering(world):
    """A run whose re-run passed is not a failure: filtering the SQL first
    would keep its attempt-1 failure row, read the newest bundle under
    that old attempt, and count its signatures toward a failure that no
    longer happened."""
    world.run(1, "601", "failure", attempt=1, ended_hours_ago=3, workflow="E2E vmaas (merge queue)")
    world.run(2, "601", "success", attempt=2, ended_hours_ago=1, workflow="E2E vmaas (merge queue)")
    world.bundles = {"601": {"aap-jobs/install.log": INSTALL_LOG}}
    assert logs.main(["--days", "30", "--failures-only"]) == 0
    assert world.looked_up == []
    assert world.state() == {}


def test_a_re_run_concluded_outside_the_result_set_is_not_its_old_failure(world):
    """The conclusion filter runs after the latest attempt is picked, never
    before it -- the rule the trends pass's tier-1 writer states for both
    passes (see ci_observe_trends.failed_suite_runs), so both fingerprint
    tiers describe the same execution of the same run. A run whose re-run
    was cancelled is not its attempt-1 failure: filtering the SQL first
    would keep the old failure row, read its newest bundle under that old
    attempt, and file both tiers of fingerprints for an attempt that is no
    longer the run's latest -- evidence for an execution the run no longer
    holds."""
    world.run(1, "601", "failure", attempt=1, ended_hours_ago=3, workflow="E2E vmaas (merge queue)")
    world.run(2, "601", "cancelled", attempt=2, ended_hours_ago=1, workflow="E2E vmaas (merge queue)")
    world.bundles = {"601": {"aap-jobs/install.log": INSTALL_LOG}}
    assert logs.main(["--days", "30", "--failures-only"]) == 0
    assert world.looked_up == []
    assert world.state() == {}
    assert world.root_causes() == {}
    # The hourly full pass reads the same population the same way: a run
    # whose latest attempt produced no e2e result is out of scope for both
    # passes, not just for the failures-only one.
    assert logs.main(["--days", "30"]) == 0
    assert world.looked_up == []
    assert world.state() == {}
    assert world.root_causes() == {}


def test_a_missing_bundle_is_retried_while_young_then_unavailable(world):
    world.run(1, "701", "failure", ended_hours_ago=1)
    world.run(2, "702", "failure", ended_hours_ago=logs.MISSING_RETRY_HOURS + 2)
    assert logs.main(["--days", "30"]) == 0
    state = world.state()
    assert state[("701", "vmaas")]["state"] == "missing"
    assert state[("702", "vmaas")]["state"] == "unavailable"
    assert "hours after the run ended" in state[("702", "vmaas")]["reason"]
    world.looked_up.clear()
    logs.main(["--days", "30"])
    assert world.looked_up == [("701", "1")]  # the young one again, the unavailable one never


def test_a_run_loki_rejects_is_its_own_fact_and_the_pass_goes_on(world):
    world.run(1, "801", "failure", ended_hours_ago=1)
    world.run(2, "802", "failure", ended_hours_ago=2)
    world.bundles = {"801": {"x.log": "error: one\n"}, "802": {"x.log": "error: two\n"}}
    world.session.answers = [Response(400, "entry for stream has timestamp too new")]
    assert logs.main(["--days", "30"]) == 1  # visible
    state = world.state()
    assert state[("801", "vmaas")]["state"] == "rejected"
    assert "timestamp too new" in state[("801", "vmaas")]["reason"]
    assert state[("802", "vmaas")]["state"] == "indexed"
    assert "1 unreadable or rejected" in world.passes()["logs"]
    pushes = len(world.session.pushes)
    logs.main(["--days", "30"])
    assert len(world.session.pushes) == pushes  # the rejected run is not pushed twice


def test_a_refusal_stops_the_pass_and_records_no_pass(world):
    world.run(1, "901", "failure", ended_hours_ago=1)
    world.run(2, "902", "failure", ended_hours_ago=2)
    world.bundles = {"901": {"x.log": "error: one\n"}, "902": {"x.log": "error: two\n"}}
    world.session.answers = [Response(503, "ingester unavailable")]
    assert logs.main(["--days", "30"]) == 1
    assert world.state() == {}
    assert world.passes() == {}


def test_the_limit_counts_every_run_looked_up(world):
    for job_id in range(1, 6):
        world.run(job_id, str(1000 + job_id), "failure", ended_hours_ago=job_id)
    logs.main(["--days", "30", "--limit", "2"])  # every bundle is missing: still GitHub calls
    assert len(world.looked_up) == 2


def test_rows_from_before_the_attempt_column_read_as_the_first_attempt(world, tmp_path):
    with sqlite3.connect(tmp_path / "trends.db") as conn:
        conn.execute(
            "CREATE TABLE artifact_logs (run_id TEXT NOT NULL, suite TEXT NOT NULL, repo TEXT NOT NULL,"
            " state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', files INTEGER NOT NULL DEFAULT 0,"
            " lines INTEGER NOT NULL DEFAULT 0, error_lines INTEGER NOT NULL DEFAULT 0,"
            " skipped_files INTEGER NOT NULL DEFAULT 0, skipped_lines INTEGER NOT NULL DEFAULT 0,"
            " ingested_at TEXT NOT NULL, PRIMARY KEY (run_id, suite))")
        conn.execute("INSERT INTO artifact_logs (run_id, suite, repo, state, ingested_at)"
                     " VALUES ('501', 'vmaas', 'osac', 'indexed', '2026-11-19T00:00:00Z')")
    world.run(1, "501", "failure")
    logs.main(["--days", "30"])
    assert world.looked_up == []  # not re-read (its lines are already in Loki)


def test_a_run_loki_rejects_keeps_its_signatures(world):
    """The data-loss path of 2026-11-22's review: a rejected run's signatures
    are bundle facts, recorded whatever Loki said about its lines, and the
    ranking counts them. Before, they were lost for good: a rejected run is
    not read again at its attempt."""
    world.run(1, "801", "failure", ended_hours_ago=1)
    world.bundles = {"801": {"aap-jobs/install.log": INSTALL_LOG}}
    world.session.answers = [Response(400, "entry too far behind")]
    logs.main(["--days", "30"])
    assert world.state()[("801", "vmaas")]["state"] == "rejected"
    assert {run_id for run_id, _, _ in world.signatures()} == {"801"}


def test_a_spent_budget_ends_the_pass_with_what_it_read(world):
    """GitHub saying the budget is spent is neither the run's fact nor a
    fault: what was read is recorded, the pass is a pass, and the runs left
    are counted for the pages."""
    for job_id in range(1, 4):
        world.run(job_id, str(700 + job_id), "failure", ended_hours_ago=job_id)
    world.bundles = {str(700 + job_id): {"aap-jobs/install.log": INSTALL_LOG} for job_id in range(1, 4)}
    world.spent_from = 1
    assert logs.main(["--days", "30"]) == 0
    assert {key[0]: row["state"] for key, row in world.state().items()} == {"701": "indexed"}
    summary = world.passes()["logs"]
    assert "1 indexed" in summary and "2 left for the next passes" in summary
    assert "rate limit is spent" in summary
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        assert conn.execute("SELECT pending FROM rollup_passes WHERE job = 'logs'").fetchone() == (2,)


def test_a_pass_the_spent_budget_let_read_nothing_is_not_a_pass(world):
    world.run(1, "701", "failure", ended_hours_ago=1)
    world.bundles = {"701": {"aap-jobs/install.log": INSTALL_LOG}}
    world.spent_from = 0
    assert logs.main(["--days", "30"]) == 1
    assert world.passes() == {}, "nothing it had to read was read: the store's freshness ages and alerts"


def test_the_lookups_stop_at_the_reserve_left_for_the_exporter(world, monkeypatch):
    monkeypatch.setattr(logs, "GITHUB_RESERVE", 1000)
    for job_id in range(1, 4):
        world.run(job_id, str(700 + job_id), "failure", ended_hours_ago=job_id)
    world.remaining = 1000  # the first answer leaves exactly the reserve, the second one below it
    logs.main(["--days", "30"])
    assert [run_id for run_id, _ in world.looked_up] == ["701", "702"]
    assert "below the 1000 this reader leaves for the exporter" in world.passes()["logs"]


def test_resign_recomputes_a_rejected_runs_signatures_and_keeps_its_state(world):
    """Runs rejected before 2026-11-22 have no signatures; --resign recomputes
    them from the bundle, pushes nothing, and the run stays rejected (its
    lines are in Loki only in part)."""
    world.run(1, "801", "failure", ended_hours_ago=1)
    world.bundles = {"801": {"aap-jobs/install.log": INSTALL_LOG}}
    world.session.answers = [Response(400, "entry too far behind")]
    logs.main(["--days", "30"])
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("DELETE FROM artifact_log_signatures")
    pushes = len(world.session.pushes)
    assert logs.main(["--days", "30", "--resign"]) == 0
    assert len(world.session.pushes) == pushes, "a repair pushes nothing"
    assert {run_id for run_id, _, _ in world.signatures()} == {"801"}
    row = world.state()[("801", "vmaas")]
    assert (row["state"], row["reason"]) == (
        "rejected", "Loki answered HTTP 400 to a push of 1 lines: entry too far behind")


def test_a_stamp_with_an_offset_buckets_by_its_utc_day():
    """01:15+02:00 on the 20th is 23:15 UTC on the 19th: the bucket the
    module docstring promises, so a reader can find it by its UTC day."""
    late = run(created=datetime(2026, 11, 19, 22, tzinfo=UTC), finished=datetime(2026, 11, 20, 0, 30, tzinfo=UTC))
    streams, _, _ = logs.read_bundle(bundle({"x.log": "2026-11-20T01:15:00+02:00 error: offset stamp\n"}), late, NOW)
    [group] = streams
    assert dict(group)["bucket"] == "2026-11-19"


def test_failures_only_reads_newest_first_like_a_full_pass(world):
    world.run(1, "601", "failure", ended_hours_ago=5)
    world.run(2, "602", "failure", ended_hours_ago=1)
    world.run(3, "603", "success", ended_hours_ago=2)
    logs.main(["--days", "30", "--failures-only"])
    assert [run_id for run_id, _ in world.looked_up] == ["602", "601"]


def test_each_listing_and_download_asks_for_the_token_again(world, monkeypatch):
    """A pass can outlive an app token."""
    issued = iter(f"t{number}" for number in range(1, 20))
    monkeypatch.setattr(logs.github_credentials, "token", lambda fallback=None: next(issued))
    sent = []

    def list_bundle(run, headers, budget=None):
        sent.append(headers["Authorization"])
        return {"suite": run["suite"], "artifact": {"aap-jobs/install.log": INSTALL_LOG}, "label": "", "private": True}

    def download_bundle(artifact, headers, budget=None):
        sent.append(headers["Authorization"])
        return bundle(artifact), ""

    monkeypatch.setattr(logs, "list_bundle", list_bundle)
    monkeypatch.setattr(logs, "download_bundle", download_bundle)
    world.run(1, "501", "failure")
    world.run(2, "502", "success")
    assert logs.main(["--days", "30"]) == 0
    assert len(sent) == 4
    assert len(set(sent)) == 4, sent


# -- root-cause fingerprints -------------------------------------------------
# (the catch-up riding the pass: tier 1 from the run's facts, tier 2 from the
# bundle signatures or the step-log lane, and the --refingerprint sweep)

# The synthetic step log of a failed suite-leg job: the raw go error of the
# December magiconair storm (the class must keep the clean module path and
# drop the "; to add it:" tail), buildkit's cache-hit tell anywhere on a
# line and the tools that print CACHED indented, and the workflow's own
# error annotation about the missing cluster nodes.
JOB_LOG = "\n".join([
    "2026-12-09T16:03:00Z ##[group]Build and load component images",
    "internal/kafka/kafka_tool.go:26:2: no required module provides package"
    " github.com/magiconair/properties; to add it:",
    "#8 sha256:9f01c0ffee00de --> Using cache",
    "  CACHED [osac install] step 2/3",
    "::error::No cluster nodes found for loading component images",
])

FAST_FAIL_STEPS = json.dumps([{"name": "Install OSAC", "duration_s": 30}])


def lane_classes():
    return [
        "cluster.nodes.none-loading",
        "go.no-required-module[github.com/magiconair/properties]",
    ]


def jobs_path(run_id, attempt=1, repo="osac"):
    """The lane's jobs-listing route, pinned to the stored attempt: the
    path under logs.API_URL GitHub's attempt-specific listing answers."""
    return f"/repos/{logs.ORG}/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"


def job_log_path(job_id, repo="osac"):
    return f"/repos/{logs.ORG}/{repo}/actions/jobs/{job_id}/logs"


def route_job(fake, run_id="501", job_id=9001, log=JOB_LOG, remaining=None, repo="osac", attempt=1):
    """The lane's two GitHub endpoints for one run: the stored attempt's
    jobs listing with the suite leg's failed job, and its log behind the
    302-to-blob redirect. `remaining` puts the observed rate count on the
    listing and on the redirect hop -- the blob's answer carries none,
    the way GitHub's does."""
    rating = {"X-RateLimit-Remaining": str(remaining)} if remaining is not None else {}
    fake.add(jobs_path(run_id, attempt=attempt, repo=repo),
             FakeResponse(200, payload={"total_count": 1, "jobs": [
                 {"id": job_id, "name": "vmaas / e2e-vmaas-full-install / e2e",
                  "conclusion": "failure"}]}, headers=dict(rating)))
    fake.add(job_log_path(job_id, repo),
             FakeResponse(302, headers={**rating,
                                        "Location": f"https://objects.githubusercontent.com/log-{run_id}"}))
    fake.add(f"https://objects.githubusercontent.com/log-{run_id}", FakeResponse(200, text=log))


def test_the_lane_fingerprints_a_failed_run_from_its_job_log(world):
    """The lane's whole path: the bundle named no class, so the failed
    job's own step log -- fetched through GitHub's 302-to-blob redirect --
    signs the tier-2 row and the run's facts sign tier 1. The class keeps
    the clean module path of the raw go line; the cache-hit tells set
    build_cache_served, the ::error:: annotation about the missing nodes
    sets its class and clears cluster_nodes_present."""
    world.run(1, "501", "failure", steps_json=FAST_FAIL_STEPS)
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    assert set(world.root_causes()) == {("501", "vmaas", "1", 1), ("501", "vmaas", "1", 2)}
    one = world.root_causes()[("501", "vmaas", "1", 1)]
    two = world.root_causes()[("501", "vmaas", "1", 2)]
    assert (one["evidence"], one["phase"], one["classes"]) == ("structured", "install", "[]")
    assert (two["evidence"], two["phase"], two["step"]) == ("steplog", "install", "install osac")
    assert json.loads(two["classes"]) == lane_classes()
    assert json.loads(two["flags"]) == {
        "fast_fail": True, "install_attempted": True, "timeout": False,
        "runner_lost": False, "build_cache_served": True, "cluster_nodes_present": False}
    # The id is the one rc_fingerprint itself computes from the same facts
    # and lines: the pass adds nothing of its own to the fingerprint.
    facts = {**logs.rc_fingerprint.flags_from_fact({
        "conclusion": "failure", "failed_step": "e2e → Install OSAC",
        "steps_json": FAST_FAIL_STEPS, "timeline_json": ""}),
        **logs.rc_fingerprint.flags_from_lines(JOB_LOG.splitlines())}
    description = logs.rc_fingerprint.canonical("install", "Install OSAC", facts,
                                                tier=logs.rc_fingerprint.TIER_SIGNED,
                                                classes=lane_classes())
    assert two["rc_id"] == logs.rc_fingerprint.rc_id(description)
    assert two["rc_scheme"] == logs.rc_fingerprint.SCHEME
    assert (" 2 root-cause row(s) written (1 tier 1, 0 from bundle signatures, 1 from job logs)"
            in world.passes()["logs"])


def test_an_uncurated_indexed_signature_signs_its_auto_class(world):
    """The indexed signature is the design's own auto-ingestion source: an
    error the curated table does not know -- the lease-rejection storm's
    line -- signs a tier-2 row from an auto class over its scrubbed text
    (evidence "bundle") instead of waiting on a job-log fetch a missing
    log could never answer. The same error in two runs is one id."""
    world.run(1, "501", "failure")
    world.run(2, "502", "failure", ended_hours_ago=2)
    world.bundles = {"501": {"aap-jobs/install.log": "fatal: lease controller rejected ownership\n"},
                     "502": {"aap-jobs/install.log": "fatal: lease controller rejected ownership\n"}}
    route_job(world.github)  # must stay uncalled: the lane is for runs with no signature at all
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    one, two = rows[("501", "vmaas", "1", 2)], rows[("502", "vmaas", "1", 2)]
    assert (one["evidence"], two["evidence"]) == ("bundle", "bundle")
    [signature] = {row[2] for row in world.signatures()}
    assert json.loads(one["classes"]) == [logs.rc_fingerprint.auto_class(signature)]
    assert one["rc_id"] == two["rc_id"], "the same error in two runs minted two ids"
    assert not any("/actions/" in path for path in world.github.calls), \
        "the lane fetched a log for runs the indexed bundle already answers"


def test_a_curated_match_wins_over_auto_classes_for_the_bundle(world):
    """Curated-first, all-or-nothing: where any indexed signature names a
    curated class, that class alone signs the row -- the unmatched
    signatures add no auto class beside it, and the id stays one a
    curated-row edit under a bumped scheme changes."""
    world.run(1, "501", "failure")
    world.bundles = {"501": {
        "aap-jobs/install.log": "fatal: lease controller rejected ownership\n",
        "namespaces/cm/events.log": "Readiness probe failed: the pod never came up\n"}}
    assert logs.main(["--days", "30"]) == 0
    one = world.root_causes()[("501", "vmaas", "1", 2)]
    assert json.loads(one["classes"]) == ["k8s.probe.failed"]


def test_auto_classes_come_from_indexed_signatures_not_from_log_chatter(world):
    """The asymmetry is the point: the signature the pass indexed is
    pre-screened error text, so it auto-classes; the same text as a raw
    line of a job log stays what classify_lines makes of it -- nothing,
    until a curated row or an ::error:: annotation names it -- or the
    build chatter around a real error would mint a class per log."""
    world.run(1, "501", "failure", ended_hours_ago=2)
    world.run(2, "502", "failure")
    world.bundles = {"501": {"aap-jobs/install.log": "fatal: lease controller rejected ownership\n"}}
    route_job(world.github, run_id="502", job_id=9002,
              log="fatal: lease controller rejected ownership\n")
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    [signature] = {row[2] for row in world.signatures() if row[0] == "501"}
    assert json.loads(rows[("501", "vmaas", "1", 2)]["classes"]) == [
        logs.rc_fingerprint.auto_class(signature)]
    assert json.loads(rows[("502", "vmaas", "1", 2)]["classes"]) == [], \
        "raw job-log chatter minted an auto class"
    assert rows[("502", "vmaas", "1", 2)]["evidence"] == "steplog"


def test_the_sweep_recomputes_the_same_auto_class_from_the_signature(world):
    """The sweep recomputes tier 2 from the same sources the pass used:
    the auto class re-mints from the stored signature with no lane fetch,
    so the id stands under the unchanged scheme, un-aliased."""
    world.run(1, "501", "failure")
    world.bundles = {"501": {"aap-jobs/install.log": "fatal: lease controller rejected ownership\n"}}
    assert logs.main(["--days", "30"]) == 0
    before = world.root_causes()[("501", "vmaas", "1", 2)]["rc_id"]
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    assert world.root_causes()[("501", "vmaas", "1", 2)]["rc_id"] == before
    assert world.aliases() == []
    assert not any("/actions/" in path for path in world.github.calls)


def test_bundle_classes_win_over_the_lane(world):
    """A run whose indexed bundle signatures already name classes is signed
    by them (evidence "bundle") and the lane never starts for it: the
    failed job's log is not fetched at all, routed or not."""
    world.run(1, "501", "failure")
    world.bundles = {"501": {"aap-jobs/install.log":
                                 "TASK [Project sync] The Project Update - osac, failed\n"}}
    route_job(world.github)  # must stay uncalled
    assert logs.main(["--days", "30"]) == 0
    two = world.root_causes()[("501", "vmaas", "1", 2)]
    assert two["evidence"] == "bundle"
    assert json.loads(two["classes"]) == ["aap.project-update.failed"]
    assert json.loads(two["flags"])["cluster_nodes_present"] is True
    assert not any("/actions/" in path for path in world.github.calls), \
        "the lane fetched a job the bundle had already answered"


def test_the_lane_reads_at_most_thirty_runs_a_pass(world):
    """The lane's per-pass bound: a backlog is worked off newest first,
    thirty failed runs at a time, and the oldest are left for the next
    passes."""
    for number in range(1, 33):
        world.run(number, str(1000 + number), "failure", ended_hours_ago=number)
        route_job(world.github, run_id=str(1000 + number), job_id=20000 + number)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert sum(1 for key in rows if key[3] == logs.rc_fingerprint.TIER_SIGNED) \
        == logs.RC_STEPLOG_RUNS_PER_PASS == 30
    assert ("1030", "vmaas", "1", 2) in rows      # the thirtieth-newest read
    assert ("1031", "vmaas", "1", 2) not in rows  # the thirty-first is left
    read = sum(1 for path in world.github.calls
               if path.startswith("https://objects.githubusercontent.com"))
    assert read == 30


def test_the_lane_stops_at_the_shared_budget_s_reserve_floor(world, monkeypatch):
    """The lane spends the same budget the bundle lookups do and stops at
    the same reserve floor: what it read is written, the rest is left for
    the next pass, and the recorded pass says why."""
    monkeypatch.setattr(logs, "GITHUB_RESERVE", 1000)
    world.run(1, "701", "failure", ended_hours_ago=1)
    world.run(2, "702", "failure", ended_hours_ago=2)
    route_job(world.github, run_id="701", job_id=9001, remaining=999)
    route_job(world.github, run_id="702", job_id=9002, remaining=999)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert rows[("701", "vmaas", "1", 2)]["evidence"] == "steplog"
    assert ("702", "vmaas", "1", 2) not in rows
    summary = world.passes()["logs"]
    assert "the step-log lane stopped" in summary
    assert "below the 1000 this reader leaves for the exporter" in summary


def test_an_older_attempt_s_signatures_never_fingerprint_a_newer_attempt(world):
    """The attempt guard: a re-run that failed again, whose own bundle has
    not been read yet, is not signed by the previous attempt's indexed
    classes -- the state row says those signatures belong to the older
    attempt -- and the lane signs the new attempt from its own job log.
    Both attempts' rows coexist, keyed by attempt."""
    world.run(1, "601", "failure", attempt=1, ended_hours_ago=3)
    world.bundles = {"601": {"aap-jobs/install.log":
                                 "TASK [Project sync] The Project Update - osac, failed\n"}}
    logs.main(["--days", "30"])
    assert world.root_causes()[("601", "vmaas", "1", 2)]["evidence"] == "bundle"
    world.run(2, "601", "failure", attempt=2, ended_hours_ago=1)
    world.bundles = {}
    route_job(world.github, run_id="601", job_id=9003, attempt=2)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert rows[("601", "vmaas", "1", 2)]["evidence"] == "bundle"   # untouched
    assert rows[("601", "vmaas", "2", 2)]["evidence"] == "steplog"  # its own evidence
    assert json.loads(rows[("601", "vmaas", "2", 2)]["classes"]) == lane_classes()
    assert ("601", "vmaas", "2", 1) in rows


def test_the_lane_lists_the_jobs_of_the_stored_attempt_only(world):
    """The candidate carries the attempt the exporter DB read named, and
    the jobs listing the lane asks GitHub for is pinned to it: the
    run-level endpoint serves GitHub's latest attempt, which a rerun can
    push past the stored one after the DB read, and a newer attempt's job
    classified into the older attempt's row would be evidence the stored
    attempt never produced. Attempt 1's failed job never answers for a
    run the DB holds at attempt 2."""
    world.run(1, "601", "failure", attempt=2, ended_hours_ago=1)
    route_job(world.github, run_id="601", job_id=9001, attempt=1)  # must stay uncalled
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert ("601", "vmaas", "2", 1) in rows
    assert ("601", "vmaas", "2", 2) not in rows, "attempt 1's job log is not attempt 2's evidence"
    assert any("/runs/601/attempts/2/jobs" in path for path in world.github.calls), \
        "the listing the lane asked for names the stored attempt"
    assert world.github.count(job_log_path(9001)) == 0


def test_a_failed_log_fetch_leaves_the_run_unfingerprinted_and_is_loud(world):
    """Never a partial id: a fetch the lane could not finish writes no
    tier-2 row, the run stays for the next pass, and the refusal is
    visible -- logged, named in the recorded pass summary, and the pass
    exits non-zero (what it read stands)."""
    world.run(1, "501", "failure")
    world.github.add(jobs_path("501"),
                     FakeResponse(200, payload={"total_count": 1, "jobs": [
                         {"id": 9001, "name": "vmaas / e2e-vmaas-full-install / e2e",
                          "conclusion": "failure"}]}))
    world.github.add(job_log_path(9001), FakeResponse(500, text="the log service is down"))
    assert logs.main(["--days", "30"]) == 1
    rows = world.root_causes()
    assert ("501", "vmaas", "1", 2) not in rows
    assert ("501", "vmaas", "1", 1) in rows
    assert "the step-log lane stopped: the job log read answered HTTP 500" in world.passes()["logs"]


def test_a_run_without_a_failed_leg_job_stays_unfingerprinted(world):
    """A failed run whose suite-leg job did not fail (the leg itself
    succeeded; a collect job failed) holds no log the lane may read: the
    run keeps no tier-2 row this pass, the lane says so, and no log is
    fetched."""
    world.run(1, "501", "failure")
    world.github.add(jobs_path("501"),
                     FakeResponse(200, payload={"total_count": 2, "jobs": [
                         {"id": 9001, "name": "vmaas / e2e-vmaas-full-install / e2e",
                          "conclusion": "success"},
                         {"id": 9002, "name": "collect and upload the bundle",
                          "conclusion": "failure"}]}))
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert ("501", "vmaas", "1", 2) not in rows
    assert ("501", "vmaas", "1", 1) in rows
    assert world.github.count(job_log_path(9001)) == 0


def test_the_job_log_read_counts_its_redirect_hop_s_budget(world):
    """The blob's answer carries no rate headers; GitHub's 302 hop does, so
    the hop is what the lane observes -- a lane that did not count its own
    reads would eat the reserve it promised the exporter."""
    route_job(world.github, run_id="501", job_id=9001, remaining=999)
    budget = logs.GitHubBudget(1000)
    text, complete = logs.fetch_job_log({"id": 9001}, run(), {}, budget=budget)
    assert text == JOB_LOG and complete is True
    assert budget.low() is True


def test_a_log_read_whole_at_exactly_the_bound_is_complete(world):
    """A text of exactly RC_STEPLOG_MAX_BYTES was read to its end: the
    bound cuts nothing, and the run stays eligible for tier 2."""
    route_job(world.github, run_id="501", job_id=9001,
              log="x" * (logs.RC_STEPLOG_MAX_BYTES - len(JOB_LOG)) + JOB_LOG)
    text, complete = logs.fetch_job_log({"id": 9001}, run(), {})
    assert len(text) == logs.RC_STEPLOG_MAX_BYTES
    assert complete is True


def test_a_log_over_the_bound_is_answered_truncated_and_incomplete(world):
    """A log longer than the lane's byte bound is cut at it and answered
    complete=False -- never a log that only looks whole."""
    over = logs.RC_STEPLOG_MAX_BYTES + 64
    route_job(world.github, run_id="501", job_id=9001, log="y" * over)
    text, complete = logs.fetch_job_log({"id": 9001}, run(), {})
    assert len(text) == logs.RC_STEPLOG_MAX_BYTES and complete is False


def test_a_truncated_log_signs_no_row(world):
    """The whole point of complete=False: a truncated log's missing half
    may hold the only class, and a signed row over the prefix would be an
    id no later pass repairs (the row would answer the catch-up's
    "has tier 2" check forever). No tier-2 row is written and tier 1
    stays; the run stays one the retry discipline owns."""
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log="z" * (logs.RC_STEPLOG_MAX_BYTES + 64))
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert ("501", "vmaas", "1", 1) in rows
    assert ("501", "vmaas", "1", 2) not in rows


class DyingBody(FakeResponse):
    """A blob whose stream dies after the headers and some bytes: the
    ChunkedEncodingError requests raises out of iter_content mid-body."""

    def iter_content(self, chunk_size=None):
        yield b"the first bytes before the connection died"
        raise logs.requests.exceptions.ChunkedEncodingError("Connection broke: malformed chunk")


def test_a_body_that_dies_mid_stream_is_the_same_refusal(world):
    """Only requests.get was guarded before; a stream error out of
    iter_content -- after the headers -- bypassed the lane's refusal
    handling and the pass's own summary. It is a GitHubRefused like every
    other unreadable answer: no partial text, no row, the pass exits
    non-zero and says why."""
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001)
    world.github.add("https://objects.githubusercontent.com/log-501", DyingBody(200, text=""))
    with pytest.raises(logs.GitHubRefused, match="reading the body"):
        logs.fetch_job_log({"id": 9001}, run(), {})
    assert logs.main(["--days", "30"]) == 1
    rows = world.root_causes()
    assert ("501", "vmaas", "1", 2) not in rows
    assert ("501", "vmaas", "1", 1) in rows
    summary = world.passes()["logs"]
    assert "the step-log lane stopped" in summary
    assert "reading the body of run 501's job log failed" in summary


def test_the_sweep_names_the_signed_rows_it_leaves_on_an_earlier_scheme(world, monkeypatch, caplog):
    """The sweep's success used to hide them: a run holding an old-scheme
    signed row whose leg job yielded no log stayed on the old scheme
    while main returned 0 and the summary said only what was recomputed.
    The count is its own clause in the summary -- the operator's cue to
    rerun, never a failed sweep -- and the row keeps its id, with no
    fabricated replacement and no alias."""
    world.run(1, "501", "failure")
    logs.open_state(logs.TRENDS_DB).close()  # the writer's own DDL, so the row can be seeded
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("INSERT INTO run_root_causes VALUES ('501', 'vmaas', '1', 2, 1,"
                     " 'rc-1.2-0badc0de0badc0de', 'install', 'install osac',"
                     " '[\"aap.project-update.failed\"]', '{}', 'bundle', '2026-11-01T00:00:00Z')")
    monkeypatch.setattr(logs.rc_fingerprint, "SCHEME", 2)
    caplog.set_level("INFO")
    assert logs.main(["--days", "30", "--refingerprint"]) == 0, \
        "an unmigrated row is surfaced, not a failed sweep"
    two = world.root_causes()[("501", "vmaas", "1", 2)]
    assert (two["rc_scheme"], two["rc_id"]) == (1, "rc-1.2-0badc0de0badc0de")
    assert world.aliases() == []
    assert "1 signed row(s) still on an earlier scheme" in caplog.text
    assert "the migration is unfinished, rerun the sweep later" in caplog.text


def test_a_rerun_sweep_finishes_a_row_it_left_when_evidence_returns(world, monkeypatch, caplog):
    """What the count is for: the operator reruns the sweep once the
    missing evidence exists again (a leg job restored, a bundle indexed),
    and the left-behind row is reschemed with its alias, clearing the
    clause from the summary."""
    world.run(1, "501", "failure")
    logs.open_state(logs.TRENDS_DB).close()
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("INSERT INTO run_root_causes VALUES ('501', 'vmaas', '1', 2, 1,"
                     " 'rc-1.2-0badc0de0badc0de', 'install', 'install osac',"
                     " '[\"aap.project-update.failed\"]', '{}', 'bundle', '2026-11-01T00:00:00Z')")
    monkeypatch.setattr(logs.rc_fingerprint, "SCHEME", 2)
    caplog.set_level("INFO")
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    assert "1 signed row(s) still on an earlier scheme" in caplog.text
    route_job(world.github, run_id="501", job_id=9001)
    caplog.clear()
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    two = world.root_causes()[("501", "vmaas", "1", 2)]
    assert two["rc_scheme"] == 2 and two["rc_id"] != "rc-1.2-0badc0de0badc0de"
    assert ("rc-1.2-0badc0de0badc0de", two["rc_id"], "rescheme") in world.aliases()
    assert "signed row(s) still on an earlier scheme" not in caplog.text


def test_the_lane_fetches_with_no_write_transaction_held_on_the_store(world, monkeypatch):
    """SQLite allows one writer: before, the catch-up's tier-1 insert held
    a write transaction open on trends.db from before the lane's first
    GitHub call until the whole lane returned, and a slow log read made
    every other store writer -- the trends pass, on its 10-second lock
    wait -- wait the download out. Every fingerprint row now commits in
    its own short transaction, so a probe write from outside during the
    lane's fetch takes the lock at once."""
    world.run(1, "501", "failure")  # no bundle: the run reaches the lane
    route_job(world.github)
    inner = world.github.get
    probes = []

    def get(url, **kwargs):
        if "/jobs?" in url:  # the lane's first network call of the pass
            probe = sqlite3.connect(logs.TRENDS_DB, timeout=0.2)
            try:
                probe.execute("INSERT INTO rc_aliases VALUES"
                              " ('probe', 'probe', 'probe', '2026-01-01T00:00:00Z')")
            except sqlite3.OperationalError as error:
                probes.append(f"locked: {error}")
            else:
                probes.append("wrote")
                probe.rollback()
            finally:
                probe.close()
        return inner(url, **kwargs)

    monkeypatch.setattr(logs.requests, "get", get)
    assert logs.main(["--days", "30"]) == 0
    assert probes == ["wrote"], "a probe write was locked out while the lane fetched"
    assert ("501", "vmaas", "1", 2) in world.root_causes()
    assert not any(row for row in world.aliases()), "the probe left its row behind"


def test_no_match_candidates_rotate_behind_the_untried(world):
    """The thirty newest candidates can all be runs whose listing holds no
    failed leg job; before the markers, every pass spent all thirty slots
    on them and the thirty-first -- with a readable log -- was never
    reached until a newer candidate left the window. A bounded pass now
    skips a marked candidate without spending its slot, so the untried
    progress; the marker says what happened, never an id."""
    for number in range(1, 32):
        world.run(number, str(2000 + number), "failure", ended_hours_ago=number)
    # 2001..2030, the thirty newest by end time, hold no failed leg job
    # (their listing is unrouted: the fake answers an empty listing). The
    # thirty-first, the oldest, has a readable log.
    route_job(world.github, run_id="2031", job_id=29031)
    assert logs.main(["--days", "30"]) == 0
    assert ("2031", "vmaas", "1", 2) not in world.root_causes(), \
        "the thirty no-match candidates ate every slot before the readable one"
    markers = world.lane_markers()
    assert {key[:2] for key in markers} == {(str(2000 + number), "vmaas") for number in range(1, 31)}
    assert {outcome for outcome, _ in markers.values()} == {logs.LANE_NO_FAILED_JOB}
    # The second pass skips the fresh markers -- no slot, no fetch -- and
    # reaches the readable candidate.
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert ("2031", "vmaas", "1", 2) in rows
    assert rows[("2031", "vmaas", "1", 2)]["evidence"] == "steplog"
    for number in range(1, 31):
        assert (str(2000 + number), "vmaas", "1", 2) not in rows, \
            "a marker turned into, or stands in for, a fingerprint row"
    assert world.github.count(job_log_path(29031)) == 1


def test_a_marker_holds_the_candidate_for_the_retry_wait_then_releases_it(world):
    """The wait is what keeps the bounded pass off a hopeless candidate
    every hour, and its passing is what keeps the try honest: a run whose
    listing held no failed leg job yesterday is asked again once the wait
    is over -- the leg's job may come back (a name drift fixed, a pruned
    job restored)."""
    world.run(1, "501", "failure")
    assert logs.main(["--days", "30"]) == 0  # unrouted listing: no failed leg job
    assert world.lane_markers() == {("501", "vmaas", "1"): (logs.LANE_NO_FAILED_JOB,
                                                            "2026-11-20T12:00:00Z")}
    route_job(world.github, run_id="501", job_id=9001)
    assert logs.main(["--days", "30"]) == 0
    assert ("501", "vmaas", "1", 2) not in world.root_causes(), \
        "the fresh marker did not hold the candidate back"
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("UPDATE rc_lane_markers SET at = '2026-11-19T11:00:00Z'"
                     " WHERE run_id = '501' AND suite = 'vmaas'")
    assert logs.main(["--days", "30"]) == 0
    assert ("501", "vmaas", "1", 2) in world.root_causes()
    assert world.lane_markers() == {}, "the signed run's marker was cleared"


def test_a_truncated_log_is_retried_after_the_wait_not_every_hour(world):
    """The truncated log's marker spaces its retries the same way the
    no-match marker does: within the wait no slot is spent, past it the
    log is asked again (a rerun's log can be shorter)."""
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log="z" * (logs.RC_STEPLOG_MAX_BYTES + 64))
    assert logs.main(["--days", "30"]) == 0
    assert world.lane_markers() == {("501", "vmaas", "1"): (logs.LANE_TRUNCATED_LOG,
                                                            "2026-11-20T12:00:00Z")}
    assert logs.main(["--days", "30"]) == 0
    assert world.github.count(jobs_path("501")) == 1, "a fresh marker was skipped without a fetch"
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("UPDATE rc_lane_markers SET at = '2026-11-19T11:00:00Z'"
                     " WHERE run_id = '501' AND suite = 'vmaas'")
    assert logs.main(["--days", "30"]) == 0
    assert world.github.count(jobs_path("501")) == 2, "the released marker retried the log"


def test_the_refingerprint_sweep_ignores_the_markers(world):
    """The sweep reads every candidate however fresh its marker is: run by
    hand until it reports it finished, it must see the whole window, and
    the markers it writes keep the hourly lane off the same hopeless
    candidates for the next day."""
    world.run(1, "501", "failure")
    assert logs.main(["--days", "30"]) == 0  # unrouted listing: marker written
    route_job(world.github, run_id="501", job_id=9001)
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    rows = world.root_causes()
    assert ("501", "vmaas", "1", 2) in rows and rows[("501", "vmaas", "1", 2)]["evidence"] == "steplog"
    assert world.github.count(job_log_path(9001)) == 1
    assert world.lane_markers() == {}, "the signed run's marker was cleared"


def test_refingerprint_records_aliases_when_the_scheme_changed(world, monkeypatch):
    """The rescheme sweep: both tiers are recomputed under the current
    scheme and upserted over their old ids, and every changed id is
    recorded in rc_aliases with reason "rescheme". Old rows are never
    deleted: a run outside the sweep's window keeps its row and its id."""
    world.run(1, "501", "failure")
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    before = world.root_causes()
    old = {tier: before[("501", "vmaas", "1", tier)]["rc_id"] for tier in (1, 2)}
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute(
            "INSERT INTO run_root_causes VALUES ('999', 'vmaas', '1', 1, 1,"
            " 'rc-1.1-deadbeefdeadbeef', 'build', 'build and load component images',"
            " '[]', '{}', 'structured', '2026-11-01T00:00:00Z')")
    monkeypatch.setattr(logs.rc_fingerprint, "SCHEME", 2)
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    rows = world.root_causes()
    assert rows[("501", "vmaas", "1", 1)]["rc_scheme"] == 2
    assert rows[("501", "vmaas", "1", 1)]["rc_id"].startswith("rc-2.1-")
    assert rows[("501", "vmaas", "1", 2)]["rc_id"].startswith("rc-2.2-")
    assert sorted(world.aliases()) == sorted([
        (old[1], rows[("501", "vmaas", "1", 1)]["rc_id"], "rescheme"),
        (old[2], rows[("501", "vmaas", "1", 2)]["rc_id"], "rescheme"),
    ])
    # The sweep's window never saw run 999: its old-scheme row stands.
    assert rows[("999", "vmaas", "1", 1)]["rc_id"] == "rc-1.1-deadbeefdeadbeef"


def test_refingerprint_under_the_unchanged_scheme_changes_nothing(world):
    """Recomputing under the scheme the rows were written with is the same
    ids: no aliases, no rewritten rows, and a stored tier-2 row of the
    current scheme is not fetched again -- its log would only repeat the
    id it already holds."""
    world.run(1, "501", "failure")
    route_job(world.github)
    logs.main(["--days", "30"])
    before = {key: row["rc_id"] for key, row in world.root_causes().items()}
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    rows = world.root_causes()
    assert {key: row["rc_id"] for key, row in rows.items()} == before
    assert world.aliases() == []
    assert world.github.count(job_log_path(9001)) == 1


def test_a_routine_pass_never_rewrites_a_row_of_an_earlier_scheme(world, monkeypatch):
    """Migration belongs to --refingerprint and its aliases; the hourly
    catch-up used to upsert the recomputed id over an old-scheme row in
    place, silently, and a later sweep could no longer recover the id the
    row held. A routine pass now preserves the old-scheme row as it
    stands -- and does not fall through to the lane either, the row
    answers the "has tier 2" check -- while the sweep still replaces it
    with its alias."""
    world.run(1, "501", "failure")
    route_job(world.github)  # must stay uncalled: the lane must not sign around the guard
    world.bundles = {"501": {"aap-jobs/install.log":
                                  "TASK [Project sync] The Project Update - osac, failed\n"}}
    assert logs.main(["--days", "30"]) == 0
    kept = world.root_causes()[("501", "vmaas", "1", 2)]
    assert kept["rc_scheme"] == 1
    monkeypatch.setattr(logs.rc_fingerprint, "SCHEME", 2)
    assert logs.main(["--days", "30", "--force"]) == 0
    rows = world.root_causes()
    assert (rows[("501", "vmaas", "1", 2)]["rc_scheme"],
            rows[("501", "vmaas", "1", 2)]["rc_id"]) == (kept["rc_scheme"], kept["rc_id"]), \
        "the routine pass rewrote a row an earlier scheme minted"
    assert world.aliases() == []
    assert not any("/actions/" in path for path in world.github.calls), \
        "the lane fetched evidence for a run the old-scheme row already answers"
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    swept = world.root_causes()[("501", "vmaas", "1", 2)]
    assert swept["rc_scheme"] == 2 and swept["rc_id"] != kept["rc_id"]
    assert (kept["rc_id"], swept["rc_id"], "rescheme") in world.aliases()


def test_a_same_scheme_routine_refresh_still_updates_the_row(world):
    """Preserving earlier schemes narrows the routine write, never kills
    it: a stored row of the CURRENT scheme whose recomputed id differs
    (the indexed evidence changed) is still upserted in place -- and
    without an alias, which is the sweep's record, not the pass's."""
    world.run(1, "501", "failure")
    logs.open_state(logs.TRENDS_DB).close()  # the writer's own DDL, so the row can be seeded
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("INSERT INTO run_root_causes VALUES ('501', 'vmaas', '1', 2, 1,"
                     " 'rc-1.2-feedfacefeedface', 'install', 'install osac',"
                     " '[\"aap.project-update.failed\"]', '{}', 'bundle', '2026-11-01T00:00:00Z')")
    world.bundles = {"501": {"namespaces/cm/pods/leader.log":
                                  "Readiness probe failed: the pod never came up\n"}}
    assert logs.main(["--days", "30"]) == 0
    two = world.root_causes()[("501", "vmaas", "1", 2)]
    assert two["rc_id"] != "rc-1.2-feedfacefeedface", "the changed evidence did not change the row"
    assert json.loads(two["classes"]) == ["k8s.probe.failed"]
    assert world.aliases() == []
