"""The artifact-log rollup (ci_observe_logs.py): failed runs' error lines into
Loki with few stream labels and the run as structured metadata, every run's
signatures into trends.db, at the latest attempt, with a refusal stopping
the pass and a run's own problem recorded as the run's fact.

The root-cause lane riding the pass (see rc_fingerprint.py): one source for
every failed run, the failed suite-leg job's log, fetched over GitHub's
302-to-blob redirect and read as GitHub serves it; the failing step's error
classes make the id, the bundle is never part of it. A run whose log says
nothing to compare holds a marker instead of an id; --refingerprint reads
every failed run of the window without a current id and records replaced
ids in rc_aliases."""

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

from coverage_helpers import jobs_payload, response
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
    # Every line names the bundle file it came from, so a line on a page
    # or in an answer traces back to the file that holds it.
    assert {value[2]["file"] for values in streams.values() for value in values} == {
        "aap-jobs/install.log", "namespaces/cm/pods/cm.log", "failure-summary.txt"}
    assert {value[2]["file"] for value in by_kind["summary"]} == {"failure-summary.txt"}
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
    """FakeGitHub plus what the job-log lane's endpoints need. GitHub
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
    # The lane's retries are real in production; a test must not wait them out.
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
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


def test_old_artifact_rows_are_pruned_only_by_a_writing_pass(world):
    state = logs.open_state(logs.TRENDS_DB)
    old = iso(NOW - timedelta(days=90, seconds=1))
    recent = iso(NOW - timedelta(days=1))
    state.executemany(
        "INSERT INTO artifact_logs (run_id, suite, repo, state, ingested_at) VALUES (?, 'vmaas', 'osac', 'indexed', ?)",
        [("old", old), ("recent", recent)],
    )
    state.executemany(
        "INSERT INTO artifact_log_signatures (run_id, suite, kind, signature, outcome, phase, lines)"
        " VALUES (?, 'vmaas', 'error', ?, 'failure', 'install', 1)",
        [("old", "old signature"), ("recent", "recent signature"), ("orphan", "orphan signature")],
    )
    state.commit()
    state.close()

    assert logs.main(["--days", "30", "--dry-run"]) == 0
    state = logs.open_state(logs.TRENDS_DB)
    assert {row[0] for row in state.execute("SELECT run_id FROM artifact_logs")} == {"old", "recent"}
    state.close()

    assert logs.main(["--days", "30"]) == 0
    state = logs.open_state(logs.TRENDS_DB)
    try:
        assert {row[0] for row in state.execute("SELECT run_id FROM artifact_logs")} == {"recent"}
        assert {row[0] for row in state.execute("SELECT run_id FROM artifact_log_signatures")} == {"recent"}
    finally:
        state.close()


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
#
# One source for every failed run: the failed suite-leg job's GitHub log,
# served the way GitHub serves it -- every line stamped, the workflow's
# errors annotated ##[error], each step behind a "##[group]Run ..." header.


def gh_log(*lines):
    return "\n".join(f"2026-11-20T10:{index // 60:02d}:{index % 60:02d}.0000000Z {line}"
                     for index, line in enumerate(lines))


def failing(command, output, errors=("Process completed with exit code 2.",)):
    """A job log whose step `command` fails with `output` before its error
    annotations, after a healthy checkout, followed by the log gathering
    that runs after every failure and fails on its own."""
    return gh_log("##[group]Run actions/checkout@v4", "with:", "##[endgroup]", "Syncing repository",
                  f"##[group]Run {command}", command, "shell: /usr/bin/bash -e {0}", "##[endgroup]",
                  *output, *[f"##[error]{error}" for error in errors],
                  "##[group]Run ./scripts/gather-osac-logs.sh", "./scripts/gather-osac-logs.sh", "##[endgroup]",
                  "error: the server could not find the requested resource",
                  "##[error]Process completed with exit code 1.")


MODULE_LINE = ("internal/kafka/kafka_tool.go:26:2: no required module provides package"
               " github.com/magiconair/properties; to add it:")
JOB_LOG = failing("make build-images", ["#8 sha256:9f01c0ffee00de --> Using cache", MODULE_LINE,
                                        "make: *** [Makefile:41: build-images] Error 1"])
LEASE_LOG = failing("make install-osac", ["fatal: lease controller rejected ownership"])
FORBIDDEN_LOG = failing("make install-osac", ['Error from server (Forbidden): secrets "keycloak-admin" is forbidden'],
                        ("Install failed: keycloak admin secret unreadable", "Process completed with exit code 1."))
TIMEOUT_LOG = failing("make install-osac", ['fatal: [localhost]: FAILED! => {"msg": "Timed out waiting for'
                                            ' deployment fulfillment-api"}'])
SILENT_LOG = failing("make install-osac", ["waiting for pods"])
JOB_HTML = "https://github.com/osac-project/osac/actions/runs/{run_id}/job/{job_id}"


def module_class():
    return ["go.no-required-module[github.com/magiconair/properties]"]


def jobs_path(run_id, attempt=1, repo="osac"):
    """The lane's jobs-listing route, pinned to the stored attempt."""
    return f"/repos/{logs.ORG}/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=100"


def job_log_path(job_id, repo="osac"):
    return f"/repos/{logs.ORG}/{repo}/actions/jobs/{job_id}/logs"


def route_job(fake, run_id="501", job_id=9001, log=JOB_LOG, remaining=None, repo="osac", attempt=1):
    """The lane's two GitHub endpoints for one run: the stored attempt's
    jobs listing with the suite leg's failed job (its page and its failed
    step's number, as GitHub lists them), and its log behind the
    302-to-blob redirect. `remaining` puts the observed rate count on the
    listing and on the redirect hop -- the blob's answer carries none, the
    way GitHub's does."""
    rating = {"X-RateLimit-Remaining": str(remaining)} if remaining is not None else {}
    fake.add(jobs_path(run_id, attempt=attempt, repo=repo),
             FakeResponse(200, payload={"total_count": 1, "jobs": [
                 {"id": job_id, "name": "vmaas / e2e-vmaas-full-install / e2e", "conclusion": "failure",
                  "html_url": JOB_HTML.format(run_id=run_id, job_id=job_id),
                  "steps": [{"number": 1, "name": "Set up job", "conclusion": "success"},
                            {"number": 7, "name": "Install OSAC", "conclusion": "failure"}]}]},
                          headers=dict(rating)))
    fake.add(job_log_path(job_id, repo),
             FakeResponse(302, headers={**rating,
                                        "Location": f"https://objects.githubusercontent.com/log-{run_id}"}))
    fake.add(f"https://objects.githubusercontent.com/log-{run_id}", FakeResponse(200, text=log))


def current(rows, run_id, attempt="1"):
    return rows.get((run_id, "vmaas", attempt, logs.rc_fingerprint.TIER))


def test_the_lane_fingerprints_a_failed_run_from_its_failing_step(world):
    """The whole path: the failed job's log, fetched through GitHub's
    302-to-blob redirect, signs the run's row from the failing step's own
    lines, with the line each class was read from, the failing step's page
    and the facts beside it."""
    world.run(1, "501", "failure")
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    row = current(world.root_causes(), "501")
    assert (row["rc_scheme"], row["evidence"]) == (logs.rc_fingerprint.SCHEME, "steplog")
    assert json.loads(row["classes"]) == module_class()
    assert json.loads(row["evidence_lines"]) == [MODULE_LINE]
    assert row["source_url"] == JOB_HTML.format(run_id="501", job_id=9001) + "#step:7:1"
    assert json.loads(row["flags"])["build_cache_served"] is True
    assert row["rc_id"] == logs.rc_fingerprint.rc_id(
        logs.rc_fingerprint.canonical("install", "Install OSAC", module_class()))
    assert "1 root-cause fingerprint(s) written from job logs" in world.passes()["logs"]


def test_the_bundle_is_context_and_never_changes_the_id(world):
    """Scheme 1 hashed whichever source answered: the bundle's signatures
    when it had any (one ambient probe event took the real error's place),
    the job log only when it had none. Now two runs that failed the same
    way hold one id whatever their bundles say."""
    world.run(1, "501", "failure")
    world.run(2, "502", "failure", ended_hours_ago=2)
    world.bundles = {"501": {"aap-jobs/install.log": "fatal: lease controller rejected ownership\n",
                             "namespaces/cm/events.log": "Readiness probe failed: the pod never came up\n"}}
    route_job(world.github, run_id="501", job_id=9001, log=LEASE_LOG)
    route_job(world.github, run_id="502", job_id=9002, log=LEASE_LOG)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert current(rows, "501")["rc_id"] == current(rows, "502")["rc_id"]
    assert world.signatures(), "the bundle was still indexed, as context"


def test_different_failures_are_different_ids_and_the_same_failure_one(world):
    """The five cases scheme 1 answered wrong, through the real pass."""
    for number, log in enumerate((LEASE_LOG, LEASE_LOG, FORBIDDEN_LOG, TIMEOUT_LOG), start=1):
        world.run(number, str(700 + number), "failure", ended_hours_ago=number)
        route_job(world.github, run_id=str(700 + number), job_id=9700 + number, log=log)
    assert logs.main(["--days", "30"]) == 0
    ids = {run_id: current(world.root_causes(), run_id)["rc_id"] for run_id in ("701", "702", "703", "704")}
    assert ids["701"] == ids["702"]
    assert len({ids["701"], ids["703"], ids["704"]}) == 3


def test_a_failing_step_that_said_nothing_holds_no_id_and_says_why(world):
    """GitHub's exit message is not evidence: no id is written, the marker
    names the reason, and an hourly pass does not read the same log again."""
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log=SILENT_LOG)
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "501") is None
    assert world.lane_markers() == {("501", "vmaas", "1"): ("no_error_text", "2026-11-20T12:00:00Z")}
    assert logs.main(["--days", "30"]) == 0
    assert world.github.count(job_log_path(9001)) == 1, "a final outcome was read again"


def test_a_log_without_an_error_annotation_holds_no_id(world):
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log=gh_log("##[group]Run make test", "##[endgroup]", "ok"))
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "501") is None
    assert world.lane_markers()[("501", "vmaas", "1")][0] == "no_error_annotation"


def test_a_run_whose_facts_name_no_failed_step_is_not_fetched(world):
    """No phase and no step to hash: the run waits for its timeline, and
    no GitHub call is spent on it."""
    world.run(1, "501", "failure")
    with sqlite3.connect(logs.EXPORTER_DB) as conn:
        conn.execute("UPDATE jobs SET failed_step = '' WHERE run_id = '501'")
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "501") is None
    assert world.lane_markers()[("501", "vmaas", "1")][0] == "no_cause"
    assert world.github.calls == []


def test_the_lane_reads_at_most_thirty_runs_a_pass(world):
    """A backlog is worked off newest first, thirty failed runs at a time."""
    for number in range(1, 33):
        world.run(number, str(1000 + number), "failure", ended_hours_ago=number)
        route_job(world.github, run_id=str(1000 + number), job_id=20000 + number)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert len(rows) == logs.RC_STEPLOG_RUNS_PER_PASS == 30
    assert current(rows, "1030") is not None and current(rows, "1031") is None
    read = sum(1 for path in world.github.calls if path.startswith("https://objects.githubusercontent.com"))
    assert read == 30


def test_the_lane_stops_at_the_shared_budget_s_reserve_floor(world, monkeypatch):
    """The lane spends the bundle lookups' budget and stops at the same
    floor: what it read is written, the rest waits, and the pass says why."""
    monkeypatch.setattr(logs, "GITHUB_RESERVE", 1000)
    world.run(1, "701", "failure", ended_hours_ago=1)
    world.run(2, "702", "failure", ended_hours_ago=2)
    route_job(world.github, run_id="701", job_id=9001, remaining=1001)
    # The log read's redirect hop is the call that lands on the reserve.
    world.github.add(job_log_path(9001), FakeResponse(
        302,
        headers={
            "X-RateLimit-Remaining": "1000",
            "Location": "https://objects.githubusercontent.com/log-701",
        },
    ))
    route_job(world.github, run_id="702", job_id=9002, remaining=1000)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert current(rows, "701") is not None and current(rows, "702") is None
    summary = world.passes()["logs"]
    assert "the job-log lane stopped" in summary
    assert "below the 1000 this reader leaves for the exporter" in summary
    assert "root_causes" not in world.passes()


def test_each_attempt_is_signed_from_its_own_job_log(world):
    """A re-run that failed again is read from its own attempt's job; the
    first attempt's row stays as it was."""
    world.run(1, "601", "failure", attempt=1, ended_hours_ago=3)
    route_job(world.github, run_id="601", job_id=9001, attempt=1, log=LEASE_LOG)
    logs.main(["--days", "30"])
    world.run(2, "601", "failure", attempt=2, ended_hours_ago=1)
    route_job(world.github, run_id="601", job_id=9002, attempt=2)
    assert logs.main(["--days", "30"]) == 0
    rows = world.root_causes()
    assert json.loads(current(rows, "601", "2")["classes"]) == module_class()
    assert current(rows, "601", "1")["rc_id"] != current(rows, "601", "2")["rc_id"]


def test_the_lane_lists_the_jobs_of_the_stored_attempt_only(world):
    """The listing is pinned to the attempt the job history names: a newer
    attempt GitHub serves at the run level is not the stored attempt's
    evidence."""
    world.run(1, "601", "failure", attempt=2, ended_hours_ago=1)
    route_job(world.github, run_id="601", job_id=9001, attempt=1)  # must stay uncalled
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "601", "2") is None
    assert any("/runs/601/attempts/2/jobs" in path for path in world.github.calls)
    assert world.github.count(job_log_path(9001)) == 0


def test_a_failed_log_fetch_leaves_the_run_unfingerprinted_and_is_loud(world):
    """Never a partial id: the run waits for the next pass, and the refusal
    is logged, named in the pass summary, and the exit status."""
    world.run(1, "501", "failure")
    route_job(world.github)
    world.github.add(job_log_path(9001), FakeResponse(500, text="the log service is down"))
    assert logs.main(["--days", "30"]) == 1
    assert current(world.root_causes(), "501") is None
    assert world.lane_markers() == {}, "a refusal is GitHub's, not the run's"
    assert "the job-log lane stopped: the job log read answered HTTP 500" in world.passes()["logs"]


def test_a_run_without_a_failed_leg_job_holds_no_id_and_is_retried_after_the_wait(world):
    """The leg succeeded and a collect job failed: there is no failing step
    of the suite to read. The marker says so; past the wait the listing is
    asked again (a pruned job can come back)."""
    world.run(1, "501", "failure")
    world.github.add(jobs_path("501"), FakeResponse(200, payload={"total_count": 2, "jobs": [
        {"id": 9001, "name": "vmaas / e2e-vmaas-full-install / e2e", "conclusion": "success"},
        {"id": 9002, "name": "collect and upload the bundle", "conclusion": "failure"}]}))
    assert logs.main(["--days", "30"]) == 0
    assert world.lane_markers() == {("501", "vmaas", "1"): ("no_failed_job", "2026-11-20T12:00:00Z")}
    assert logs.main(["--days", "30"]) == 0
    assert world.github.count(jobs_path("501")) == 1, "a fresh marker was skipped without a fetch"
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        conn.execute("UPDATE rc_lane_markers SET at = '2026-11-19T11:00:00Z' WHERE run_id = '501'")
    assert logs.main(["--days", "30"]) == 0
    assert world.github.count(jobs_path("501")) == 2


def test_the_job_log_read_counts_its_redirect_hop_s_budget(world):
    """The blob's answer carries no rate headers; GitHub's 302 hop does."""
    route_job(world.github, run_id="501", job_id=9001, remaining=999)
    budget = logs.GitHubBudget(1000)
    text, complete = logs.fetch_job_log({"id": 9001}, run(), {}, budget=budget)
    assert text == JOB_LOG and complete is True
    assert budget.low() is True


def test_a_log_read_whole_at_exactly_the_bound_is_complete(world):
    route_job(world.github, run_id="501", job_id=9001,
              log="x" * (logs.RC_STEPLOG_MAX_BYTES - len(JOB_LOG)) + JOB_LOG)
    text, complete = logs.fetch_job_log({"id": 9001}, run(), {})
    assert len(text) == logs.RC_STEPLOG_MAX_BYTES
    assert complete is True


def test_a_truncated_log_signs_no_row_and_is_retried_after_the_wait(world):
    """The missing half may hold the error: no id over the prefix."""
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log="z" * (logs.RC_STEPLOG_MAX_BYTES + 64))
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "501") is None
    assert world.lane_markers()[("501", "vmaas", "1")][0] == "truncated_log"


class DyingBody(FakeResponse):
    """A blob whose stream dies after the headers and some bytes."""

    def iter_content(self, chunk_size=None):
        yield b"the first bytes before the connection died"
        raise logs.requests.exceptions.ChunkedEncodingError("Connection broke: malformed chunk")


def test_a_body_that_dies_mid_stream_is_the_same_refusal(world):
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001)
    world.github.add("https://objects.githubusercontent.com/log-501", DyingBody(200, text=""))
    with pytest.raises(logs.GitHubRefused, match="reading the body"):
        logs.fetch_job_log({"id": 9001}, run(), {})
    assert logs.main(["--days", "30"]) == 1
    assert current(world.root_causes(), "501") is None
    assert "reading the body of run 501's job log failed" in world.passes()["logs"]


def test_the_lane_fetches_with_no_write_transaction_held_on_the_store(world, monkeypatch):
    """Every row commits in its own short transaction: a probe write from
    outside during the lane's fetch takes the lock at once."""
    world.run(1, "501", "failure")
    route_job(world.github)
    inner = world.github.get
    probes = []

    def get(url, **kwargs):
        if "/jobs?" in url:
            probe = sqlite3.connect(logs.TRENDS_DB, timeout=0.2)
            try:
                probe.execute("INSERT INTO rc_aliases VALUES ('probe', 'probe', 'probe', '2026-01-01T00:00:00Z')")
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
    assert current(world.root_causes(), "501") is not None


def test_marked_candidates_rotate_behind_the_untried(world):
    """Thirty newest candidates without a failed leg job do not eat every
    pass's slots: the second pass skips their fresh markers and reaches the
    readable one."""
    for number in range(1, 32):
        world.run(number, str(2000 + number), "failure", ended_hours_ago=number)
    route_job(world.github, run_id="2031", job_id=29031)
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "2031") is None
    assert {outcome for outcome, _ in world.lane_markers().values()} == {"no_failed_job"}
    assert logs.main(["--days", "30"]) == 0
    assert current(world.root_causes(), "2031") is not None
    assert world.github.count(job_log_path(29031)) == 1


def scheme_one_rows(run_id="501"):
    """The two rows #962 wrote for a run: a tier-1 row and a tier-2 row of
    scheme 1."""
    with sqlite3.connect(logs.TRENDS_DB) as conn:
        logs.rc_fingerprint.ensure_tables(conn)
        for tier, rc_id in ((1, "rc-1.1-" + "a" * 16), (2, "rc-1.2-" + "b" * 16)):
            conn.execute("INSERT INTO run_root_causes (run_id, suite, attempt, rc_tier, rc_scheme, rc_id, phase,"
                         " step, classes, flags, evidence, computed_at) VALUES (?, 'vmaas', '1', ?, 1, ?, 'install',"
                         " 'install osac', '[]', '{}', 'bundle', '2026-11-19T00:00:00Z')", (run_id, tier, rc_id))
    return "rc-1.1-" + "a" * 16, "rc-1.2-" + "b" * 16


def test_a_run_holding_only_scheme_1_ids_is_re_signed_and_its_old_ids_resolve(world):
    """The hourly pass replaces a scheme-1 row as it reaches the run, and
    every id the run held under scheme 1 is aliased to its new id: an id
    quoted before the change still names the run."""
    world.run(1, "501", "failure")
    old_tier1, old_tier2 = scheme_one_rows()
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    new_id = current(world.root_causes(), "501")["rc_id"]
    assert world.aliases() == sorted([(old_tier1, new_id, "rescheme"), (old_tier2, new_id, "rescheme")])
    assert ("501", "vmaas", "1", 1) in world.root_causes(), "the scheme-1 tier-1 row is kept"


def test_the_sweep_reads_every_run_without_a_current_id_markers_or_not(world):
    """--refingerprint: unbounded, markers ignored, and its summary counts
    the window's failed runs still without an id."""
    world.run(1, "501", "failure")
    world.run(2, "502", "failure", ended_hours_ago=2)
    route_job(world.github, run_id="501", job_id=9001, log=SILENT_LOG)
    assert logs.main(["--days", "30"]) == 0          # 501: no_error_text; 502: no failed leg job
    route_job(world.github, run_id="501", job_id=9001, log=LEASE_LOG)
    route_job(world.github, run_id="502", job_id=9002)
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    rows = world.root_causes()
    assert current(rows, "501") is not None and current(rows, "502") is not None
    assert world.lane_markers() == {}


def test_the_sweep_says_what_it_left(world, caplog):
    world.run(1, "501", "failure")
    route_job(world.github, run_id="501", job_id=9001, log=SILENT_LOG)
    with caplog.at_level("INFO", logger="ci_observe_logs"):
        assert logs.main(["--days", "30", "--refingerprint"]) == 0
    assert "0 fingerprint(s) written; 1 failed run(s) of the window hold no scheme-2 fingerprint" in caplog.text


def test_a_run_that_holds_a_current_id_is_not_read_again(world):
    world.run(1, "501", "failure")
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    assert logs.main(["--days", "30"]) == 0
    assert logs.main(["--days", "30", "--refingerprint"]) == 0
    assert world.github.count(job_log_path(9001)) == 1


def test_refingerprint_refuses_dry_run(world):
    assert logs.main(["--days", "30", "--refingerprint", "--dry-run"]) == 1


def test_job_listing_retries_a_transient_502(monkeypatch):
    answers = [response(502), response(502), response(200, jobs_payload())]
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: answers.pop(0))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    jobs, complete = logs.list_suite_jobs(run(), {})
    assert complete is True


def test_job_listing_gives_up_after_the_retries(monkeypatch):
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: response(502))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    with pytest.raises(logs.GitHubRefused):
        logs.list_suite_jobs(run(), {})


def test_job_listing_retries_a_rate_limited_429(monkeypatch):
    answers = [
        FakeResponse(429, headers={"Retry-After": "1"}),
        FakeResponse(429),
        response(200, jobs_payload()),
    ]
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: answers.pop(0))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    jobs, complete = logs.list_suite_jobs(run(), {})
    assert complete is True


def test_retries_stop_when_the_budget_reaches_the_reserve(monkeypatch):
    calls = []

    def get(url, **kwargs):
        calls.append(url)
        return FakeResponse(502, headers={"X-RateLimit-Remaining": "10"})

    monkeypatch.setattr(logs.requests, "get", get)
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    budget = logs.GitHubBudget(10)
    with pytest.raises(logs.GitHubRefused):
        logs.list_suite_jobs(run(), {}, budget)
    assert len(calls) == 1


def test_a_request_at_the_reserve_is_not_sent(monkeypatch):
    calls = []
    monkeypatch.setattr(
        logs.requests, "get", lambda *args, **kwargs: calls.append(args)
    )
    budget = logs.GitHubBudget(10)
    budget.remaining = 10

    with pytest.raises(logs.GitHubRateLimited):
        logs.request_with_retries("get", "https://api.github.com/x", budget=budget)

    assert calls == []


def test_lane_refusal_does_not_stamp_root_causes_fresh(world, monkeypatch):
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: response(502))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    world.run(1, "501", "failure")
    assert logs.main(["--days", "30"]) == 1
    assert "logs" in world.passes()
    assert "root_causes" not in world.passes()


def test_rate_limited_lane_does_not_stamp_root_causes_fresh(world):
    world.run(1, "501", "failure")
    world.github.add(jobs_path("501"), FakeResponse(
        429,
        text="rate limit",
        headers={"X-RateLimit-Remaining": "0", "Retry-After": "0"},
    ))

    assert logs.main(["--days", "30"]) == 0
    assert "logs" in world.passes()
    assert "root_causes" not in world.passes()


def test_lane_success_records_root_cause_freshness(world):
    world.run(1, "501", "failure")
    route_job(world.github)
    assert logs.main(["--days", "30"]) == 0
    assert "root_causes" in world.passes()
