"""The fleet endpoints of workflow-exporter.py (/api/fleet/runners, hosts
and queue): the CI Fleet questions -- runners, machines, queue -- answered
from the central Prometheus, which an investigation could previously read
only through the Grafana dashboards.

A fake Prometheus serves the pinned instant queries over loopback with the
live label shapes (verified against the central Prometheus on osac-ci-1 on
2026-12-12: github_runner_org_status is one series per (name, status) and
github_runner_org_busy one per (name, busy, status), both carrying the
scrape's instance/job labels, a comma string in `labels` and value 1 as the
fact; the *_org gauges are a single series; the per-repo gauges one series
per (org, repo); osac_service_active is one series per (instance, unit)
with the full systemd unit name, e.g. libvirt, haproxy.service,
podman.socket and actions.runner.osac-project.<runner>.service; up names
one node-exporter series per friendly host in instance, role central or
agent). A Prometheus that does not answer is a 200 whose notes name every
query that failed, never a 500, and a fresh snapshot is one Prometheus
read for FLEET_CACHE_SECONDS, not one per request."""

from __future__ import annotations

import json
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from helpers import serve_forever

MONITORING = Path(__file__).resolve().parents[1]
NOW = 1797084536.897  # a fixed sample timestamp: the documents read values, not stamps


def series(labels: dict, value) -> dict:
    """One instant-vector sample, the exact item shape the live Prometheus
    answers: the label dict (callers include __name__ where the live answer
    has it) and [timestamp, "value"]."""
    return {"metric": dict(labels), "value": [NOW, str(value)]}


class FakePrometheus:
    """Serves /api/v1/query answers keyed by the PromQL text, and remembers
    every query it was asked (the cache tests count them). junk_mode answers
    every query with a broken answer instead of the canned ones: "text" a
    200 that is not JSON, "shape" a 200 whose JSON is not a query result."""

    def __init__(self):
        self.answers: dict[str, list] = {}
        self.queries: list[str] = []
        self.junk_mode: str | None = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urllib.parse.urlparse(self.path)
                if parsed.path == "/api/v1/query":
                    query = dict(urllib.parse.parse_qsl(parsed.query)).get("query", "")
                    outer.queries.append(query)
                    if outer.junk_mode == "text":
                        status, body = 200, b"just text, not JSON"
                        self.send_response(status)
                        self.send_header("Content-Type", "text/plain")
                        self.send_header("Content-Length", str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                        return
                    if outer.junk_mode == "shape":
                        status, document = 200, {"status": "success", "data": None}
                    else:
                        canned = outer.answers.get(query)
                        if canned is None:
                            status, document = 404, {"status": "error", "error": f"no canned answer for {query!r}"}
                        else:
                            status, document = 200, {"status": "success", "data": {"result": canned}}
                else:
                    status, document = 404, {"status": "error", "error": f"unknown path {parsed.path}"}
                body = json.dumps(document).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def prom():
    server = FakePrometheus()
    yield server
    server.close()


@pytest.fixture
def exporter(wfe, tmp_path, monkeypatch):
    """A WorkflowExporter on an empty DB in tmp_path, pointed at the fake
    Prometheus. Its GitHub-side requests stay real (nothing in this file
    fakes them away): no fleet request reaches GitHub."""
    monkeypatch.setattr(wfe, "CACHE_DIR", str(tmp_path))
    monkeypatch.setattr(wfe, "DB_FILE", str(tmp_path / "workflow-exporter.db"))
    monkeypatch.setattr(wfe, "LEGACY_CACHE_FILE", str(tmp_path / "workflow-exporter-cache.json"))
    monkeypatch.setattr(wfe, "TOKEN", None)
    monkeypatch.setattr(wfe, "REPOS_FILTER", [])
    return wfe.WorkflowExporter()


def get(base_url: str, path: str) -> tuple[int, dict]:
    with urllib.request.urlopen(base_url + path, timeout=10) as response:
        return response.status, json.loads(response.read())


@pytest.fixture
def api(wfe, exporter, monkeypatch, prom):
    """The real handler on the exporter, on a loopback port, reading the
    fake Prometheus."""
    monkeypatch.setattr(wfe, "FLEET_PROMETHEUS_URL", prom.url)
    monkeypatch.setattr(wfe.ExporterHandler, "exporter", exporter)
    with serve_forever(wfe.ExporterHandler) as server:
        yield f"http://127.0.0.1:{server.server_address[1]}"


# ---------------------------------------------------------------------------
# The runner fixtures: the live label shapes, three runners and the hiccup
# ---------------------------------------------------------------------------
def runner_status_series():
    """github_runner_org_status: one series per (name, status)."""

    def one(name, status, value, labels="osac-1,osac-ci", runner_id="260"):
        return series(
            {
                "__name__": "github_runner_org_status",
                "id": runner_id,
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": labels,
                "name": name,
                "os": "Linux",
                "status": status,
            },
            value,
        )

    return [
        one("osac-1-runner-02", "online", 1),
        one("osac-1-runner-02", "offline", 0),
        one("osac-13-runner-03", "online", 1, runner_id="312"),
        one("osac-13-runner-03", "offline", 0, runner_id="312"),
    ]


def runner_busy_series():
    """github_runner_org_busy: one series per (name, busy, status). The
    third runner is missing from the status metric entirely -- the exporter
    hiccup the note is for."""

    def one(name, busy, status, value, labels="osac-1,osac-ci", runner_id="260"):
        return series(
            {
                "__name__": "github_runner_org_busy",
                "busy": busy,
                "id": runner_id,
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": labels,
                "name": name,
                "os": "Linux",
                "status": status,
            },
            value,
        )

    return [
        one("osac-1-runner-02", "true", "online", 1),
        one("osac-1-runner-02", "true", "offline", 0),
        one("osac-1-runner-02", "false", "online", 0),
        one("osac-1-runner-02", "false", "offline", 0),
        one("osac-13-runner-03", "true", "online", 0, runner_id="312"),
        one("osac-13-runner-03", "false", "online", 1, runner_id="312"),
        one("osac-2-runner-01", "true", "online", 1, labels="osac-ci", runner_id="401"),
    ]


def seed_runners(prom):
    prom.answers["github_runner_org_status"] = runner_status_series()
    prom.answers["github_runner_org_busy"] = runner_busy_series()


# ---------------------------------------------------------------------------
# /api/fleet/runners
# ---------------------------------------------------------------------------
def test_runners_rows_totals_and_the_hiccup_note(api, prom):
    seed_runners(prom)
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [
        {"name": "osac-1-runner-02", "os": "Linux", "labels": "osac-1,osac-ci", "status": "online", "busy": True},
        {"name": "osac-13-runner-03", "os": "Linux", "labels": "osac-1,osac-ci", "status": "online", "busy": False},
        # Present only in busy: the row survives, its status read from the
        # busy series' own status label, and the notes say so.
        {"name": "osac-2-runner-01", "os": "Linux", "labels": "osac-ci", "status": "online", "busy": True},
    ]
    assert document["totals"] == {"online": 3, "offline": 0, "busy": 2, "idle": 1}
    assert document["notes"] == [
        "runner osac-2-runner-01 is missing from github_runner_org_status; its status comes from github_runner_org_busy"
    ]
    about = document["about"][0]
    assert about["missing"] == document["notes"][0]
    assert about["window"].startswith("an instant snapshot at ")
    assert about["source"].endswith(prom.url)


def test_a_runner_no_series_value_answers_for_is_unknown_not_a_crash(api, prom):
    """A runner all of whose series carry 0 (the org-runner exporter between
    gauge updates) reads as unknown, with the note; it never crashes the
    handler thread."""
    prom.answers["github_runner_org_status"] = [
        series(
            {
                "__name__": "github_runner_org_status",
                "id": "402",
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": "osac-ci",
                "name": "osac-2-runner-01",
                "os": "Linux",
                "status": "online",
            },
            0,
        )
    ]
    prom.answers["github_runner_org_busy"] = [
        series(
            {
                "__name__": "github_runner_org_busy",
                "busy": "true",
                "id": "402",
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": "osac-ci",
                "name": "osac-2-runner-01",
                "os": "Linux",
                "status": "online",
            },
            0,
        )
    ]
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [
        {"name": "osac-2-runner-01", "os": "Linux", "labels": "osac-ci", "status": "unknown", "busy": False}
    ]
    assert document["totals"] == {"online": 0, "offline": 0, "busy": 0, "idle": 1}
    assert document["notes"] == ["no series of runner osac-2-runner-01 says a status; it reads as unknown"]


# ---------------------------------------------------------------------------
# /api/fleet/hosts
# ---------------------------------------------------------------------------
CENTRAL_ROOT_FREE = 20_000_000_000
CENTRAL_ROOT_SIZE = 100_000_000_000
OSAC1_ROOT_SIZE = 80_000_000_000
OSAC1_ROOT_FREE = 46_000_000_000


def seed_hosts(prom):
    """Two hosts with the live metric shapes. central is complete; osac-1
    has no CPU or memory series (a metric that did not answer reads as
    null, not as zero) and no /disk1."""

    def node(metric, instance, value, **labels):
        return series(
            {"__name__": metric, "instance": instance, "job": "node-exporter", "role": "agent", **labels}, value
        )

    prom.answers['up{job=~"node-exporter.*"}'] = [
        series({"__name__": "up", "instance": "central", "job": "node-exporter", "role": "central"}, 1),
        series({"__name__": "up", "instance": "osac-1", "job": "node-exporter-remote", "role": "agent"}, 1),
    ]
    prom.answers['(1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))) * 100'] = [
        series({"instance": "central"}, 12.538)
    ]
    prom.answers["node_memory_MemAvailable_bytes"] = [
        node("node_memory_MemAvailable_bytes", "central", 8_000_000_000_000)
    ]
    prom.answers["node_memory_MemTotal_bytes"] = [node("node_memory_MemTotal_bytes", "central", 16_000_000_000_000)]
    prom.answers["node_load1"] = [node("node_load1", "central", 0.4237), node("node_load1", "osac-1", 1.7461)]
    boot = time.time() - 3600
    prom.answers["node_boot_time_seconds"] = [
        node("node_boot_time_seconds", "central", boot),
        node("node_boot_time_seconds", "osac-1", boot),
    ]
    fs_labels = {"device": "/dev/nvme0n1p1", "fstype": "xfs"}
    prom.answers['node_filesystem_avail_bytes{mountpoint=~"/|/disk1",fstype!="tmpfs"}'] = [
        node("node_filesystem_avail_bytes", "central", CENTRAL_ROOT_FREE, mountpoint="/", **fs_labels),
        node("node_filesystem_avail_bytes", "central", 2 * (1 << 30), mountpoint="/disk1", **fs_labels),
        node("node_filesystem_avail_bytes", "osac-1", OSAC1_ROOT_FREE, mountpoint="/", **fs_labels),
    ]
    prom.answers['node_filesystem_size_bytes{mountpoint=~"/|/disk1",fstype!="tmpfs"}'] = [
        node("node_filesystem_size_bytes", "central", CENTRAL_ROOT_SIZE, mountpoint="/", **fs_labels),
        node("node_filesystem_size_bytes", "central", 10 * (1 << 30), mountpoint="/disk1", **fs_labels),
        node("node_filesystem_size_bytes", "osac-1", OSAC1_ROOT_SIZE, mountpoint="/", **fs_labels),
    ]
    prom.answers["osac_service_active"] = [
        node("osac_service_active", "central", 1, unit="actions.runner.osac-project.osac-ci-1-runner-01.service"),
        # value 0: a service the textfile collector reports as not active.
        node("osac_service_active", "central", 0, unit="haproxy.service"),
        node("osac_service_active", "osac-1", 1, unit="actions.runner.osac-project.osac-1-runner-01.service"),
        # The live unit is "libvirt", not "libvirtd.service": the raw unit
        # string is the key, exactly as collected.
        node("osac_service_active", "osac-1", 1, unit="libvirt"),
    ]


def used_pct(free: float, size: float) -> float:
    return round((1 - free / size) * 100, 1)


def free_gb(byte_count: float) -> float:
    return round(byte_count / (1 << 30), 1)


def test_hosts_rows_join_every_metric_by_friendly_name(api, prom):
    seed_hosts(prom)
    status, document = get(api, "/api/fleet/hosts")
    assert status == 200
    assert document["notes"] == []
    central, osac1 = document["hosts"]

    assert central == {
        "host": "central",
        "role": "central",
        "up": True,
        "cpu_busy_pct": 12.5,
        "mem_used_pct": 50.0,
        "load1": 0.42,
        "uptime_s": pytest.approx(3600, abs=5),
        "disks": [
            {
                "mountpoint": "/",
                "used_pct": used_pct(CENTRAL_ROOT_FREE, CENTRAL_ROOT_SIZE),
                "free_gb": free_gb(CENTRAL_ROOT_FREE),
            },
            {"mountpoint": "/disk1", "used_pct": used_pct(2 * (1 << 30), 10 * (1 << 30)), "free_gb": 2.0},
        ],
        "services": {"actions.runner.osac-project.osac-ci-1-runner-01.service": True, "haproxy.service": False},
    }
    # osac-1 answered up, load, boot and the / disk; its missing CPU and
    # memory series read as null, and its own services are its own.
    assert osac1["host"] == "osac-1" and osac1["role"] == "agent" and osac1["up"] is True
    assert osac1["cpu_busy_pct"] is None
    assert osac1["mem_used_pct"] is None
    assert osac1["load1"] == 1.75
    assert osac1["uptime_s"] == pytest.approx(3600, abs=5)
    assert osac1["disks"] == [
        {"mountpoint": "/", "used_pct": used_pct(OSAC1_ROOT_FREE, OSAC1_ROOT_SIZE), "free_gb": free_gb(OSAC1_ROOT_FREE)}
    ]
    assert osac1["services"] == {"actions.runner.osac-project.osac-1-runner-01.service": True, "libvirt": True}
    about = document["about"][0]
    assert about["missing"] == "Nothing is missing."


def test_hosts_are_one_row_per_node_exporter_instance_sorted_by_name(api, prom):
    seed_hosts(prom)
    _, document = get(api, "/api/fleet/hosts")
    assert [row["host"] for row in document["hosts"]] == ["central", "osac-1"]


# ---------------------------------------------------------------------------
# /api/fleet/queue
# ---------------------------------------------------------------------------
def seed_queue(prom):
    def org_gauge(metric, value):
        return series(
            {"__name__": metric, "instance": "central", "job": "workflow-exporter", "org": "osac-project"}, value
        )

    def org_runner_gauge(metric, value):
        return series(
            {"__name__": metric, "instance": "central", "job": "org-runner-exporter", "org": "osac-project"}, value
        )

    def repo_gauge(metric, repo, value):
        return series(
            {
                "__name__": metric,
                "instance": "central",
                "job": "workflow-exporter",
                "org": "osac-project",
                "repo": repo,
            },
            value,
        )

    prom.answers["github_actions_queued_runs_org"] = [org_gauge("github_actions_queued_runs_org", 2)]
    prom.answers["github_actions_in_progress_runs_org"] = [org_gauge("github_actions_in_progress_runs_org", 5)]
    prom.answers["github_actions_zombie_queued_runs_org"] = [
        org_gauge("github_actions_zombie_queued_runs_org", 18)
    ]
    prom.answers["github_actions_queued_runs"] = [
        repo_gauge("github_actions_queued_runs", "osac", 2),
        repo_gauge("github_actions_queued_runs", "osac-test-infra", 0),
    ]
    prom.answers["github_actions_in_progress_runs"] = [
        repo_gauge("github_actions_in_progress_runs", "osac", 4),
        repo_gauge("github_actions_in_progress_runs", "osac-test-infra", 1),
    ]
    prom.answers["github_actions_zombie_queued_runs"] = [
        repo_gauge("github_actions_zombie_queued_runs", "osac", 18),
        repo_gauge("github_actions_zombie_queued_runs", "osac-test-infra", 0),
    ]
    prom.answers["github_actions_api_rate_limit_remaining"] = [
        org_gauge("github_actions_api_rate_limit_remaining", 14714)
    ]
    prom.answers["github_runner_api_remain_rate_limit"] = [
        org_runner_gauge("github_runner_api_remain_rate_limit", 14794)
    ]
    seed_runners(prom)


def test_the_queue_document_numbers(api, prom):
    seed_queue(prom)
    status, document = get(api, "/api/fleet/queue")
    assert status == 200
    assert document["queued_org"] == 2
    assert document["in_progress_org"] == 5
    assert document["zombie_org"] == 18
    assert document["queued_by_repo"] == {"osac": 2, "osac-test-infra": 0}
    assert document["in_progress_by_repo"] == {"osac": 4, "osac-test-infra": 1}
    assert document["zombie_by_repo"] == {"osac": 18, "osac-test-infra": 0}
    assert document["rate_limit"] == {"actions_api_remaining": 14714, "runner_api_remaining": 14794}
    # The runner totals come from the same helper and cache as the runners
    # endpoint's, not from a second fetch.
    assert document["runners"] == {"online": 3, "busy": 2}
    assert document["notes"] == [
        "runner osac-2-runner-01 is missing from github_runner_org_status; its status comes from github_runner_org_busy"
    ]
    # queued excludes zombies, so the answer must say what it subtracts --
    # the 0-vs-18 discrepancy of 2026-12-12 read as a stale metric until it
    # did. The definition rides in the about row, verbatim.
    assert "queued already excludes the zombie runs" in document["about"][0]["population"]


def test_the_queue_reuses_the_runners_fetch_not_a_second_one(api, prom):
    seed_queue(prom)
    get(api, "/api/fleet/queue")
    assert prom.queries.count("github_runner_org_status") == 1
    assert prom.queries.count("github_runner_org_busy") == 1
    get(api, "/api/fleet/runners")
    # Still one: the shared cache answered the second endpoint too.
    assert prom.queries.count("github_runner_org_status") == 1


# ---------------------------------------------------------------------------
# Degradation
# ---------------------------------------------------------------------------
def test_a_prometheus_that_does_not_answer_is_a_200_with_the_reason(api, prom, wfe, monkeypatch):
    monkeypatch.setattr(wfe, "FLEET_PROMETHEUS_URL", "http://127.0.0.1:1")
    for path, empty in (
        ("/api/fleet/runners", {"runners": [], "totals": None}),
        ("/api/fleet/hosts", {"hosts": []}),
        ("/api/fleet/queue", None),
    ):
        status, document = get(api, path)
        assert status == 200, path
        if empty:
            for key, value in empty.items():
                assert document[key] == value, key
        else:
            assert document["queued_org"] is None
            assert document["zombie_org"] is None
            assert document["queued_by_repo"] == {}
            assert document["zombie_by_repo"] == {}
            assert document["runners"]["online"] is None
        assert len(document["notes"]) > 0, path
        assert all(
            note.startswith("Prometheus could not be read at http://127.0.0.1:1: ") for note in document["notes"]
        ), path
        assert document["about"][0]["missing"] != "Nothing is missing."


def test_one_failed_query_degrades_the_whole_document_with_the_query_named(api, prom):
    """All-or-nothing: the document refuses to mix numbers read with numbers
    not read, and the note names the query that failed."""
    seed_runners(prom)
    del prom.answers["github_runner_org_busy"]
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [] and document["totals"] is None
    assert len(document["notes"]) == 1
    assert document["notes"][0].startswith(
        f"Prometheus could not be read at {prom.url}: busy (github_runner_org_busy): HTTP 404: "
    )


def test_a_prometheus_that_answers_junk_degrades_the_document(api, prom):
    """A 200 whose body is not a JSON query result is a named gap per broken
    answer kind, never a traceback through the handler thread."""
    for junk_mode, reason in (
        ("text", "the answer is not JSON"),
        ("shape", "the answer is not a successful query result"),
    ):
        prom.queries.clear()
        prom.junk_mode = junk_mode
        try:
            status, document = get(api, "/api/fleet/runners")
        finally:
            prom.junk_mode = None
        assert status == 200, junk_mode
        assert document["runners"] == [] and document["totals"] is None
        assert len(document["notes"]) == 2, junk_mode
        assert all(
            note.startswith(f"Prometheus could not be read at {prom.url}: ") and reason in note
            for note in document["notes"]
        ), junk_mode


def test_a_malformed_sample_degrades_the_whole_document(api, prom, wfe, monkeypatch):
    """A sample whose value is not a number, or that carries no [ts, value]
    list at all, is a malformed answer: the whole document refuses it, the
    note names the query and the sample, and nothing reads as a metric that
    silently vanished."""
    # One exporter, several reads: the fleet cache would answer the
    # second read with the first read's data, so this fact pins the
    # documents, not the cache.
    monkeypatch.setattr(wfe, "FLEET_CACHE_SECONDS", 0.0)
    # busy answers healthy empty: the refusal under test is the malformed
    # status sample alone, and the note count says so.
    prom.answers["github_runner_org_busy"] = []
    prom.answers["github_runner_org_status"] = [
        series(
            {
                "__name__": "github_runner_org_status",
                "id": "9",
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": "osac-ci",
                "name": "osac-9-runner-01",
                "os": "Linux",
                "status": "online",
            },
            "not-a-number",
        ),
    ]
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [] and document["totals"] is None
    assert len(document["notes"]) == 1
    assert document["notes"][0].startswith(
        f"Prometheus could not be read at {prom.url}: status (github_runner_org_status): "
    )
    assert "carries a value that is not a number" in document["notes"][0]

    # A sample with no value list at all: same refusal, same named query.
    prom.answers["github_runner_org_status"] = [
        {
            "metric": {
                "__name__": "github_runner_org_status",
                "id": "10",
                "instance": "central",
                "job": "org-runner-exporter",
                "labels": "osac-ci",
                "name": "osac-9-runner-02",
                "os": "Linux",
                "status": "online",
            },
            "value": "not-a-sample-list",
        },
    ]
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [] and document["totals"] is None
    assert "carries no value" in document["notes"][0]


MALFORMED_REASON = ("an answer Prometheus returned was not the shape the pinned queries are"
                    " documented to answer")


def test_a_missing_identity_label_degrades_the_whole_document(api, prom):
    """The pinned metrics carry one identity label each -- name for the
    runner gauges, instance for the host metrics, repo per-repo. A series
    without it is a contract break, not a fact to skip: the document says
    which shape failed, and answers nothing."""
    seed_runners(prom)
    prom.answers["github_runner_org_status"] = [
        series({"__name__": "github_runner_org_status", "instance": "central",
                "job": "org-runner-exporter", "os": "Linux", "status": "online"}, 1),
    ]
    status, document = get(api, "/api/fleet/runners")
    assert status == 200
    assert document["runners"] == [] and document["totals"] is None
    assert document["notes"] == [
        f"{MALFORMED_REASON}: a github_runner_org_status series carries no name label"
    ]

    seed_hosts(prom)
    prom.answers['up{job=~"node-exporter.*"}'] = [
        series({"__name__": "up", "job": "node-exporter", "role": "agent"}, 1),
    ]
    status, hosts = get(api, "/api/fleet/hosts")
    assert status == 200
    assert hosts["hosts"] == []
    assert hosts["notes"] == [
        f"{MALFORMED_REASON}: an up series carries no instance label; a host nobody can name"
        " is not a host to skip"
    ]


def test_duplicate_series_and_multi_series_gauges_degrade_the_document(api, prom, wfe, monkeypatch):
    """One series per instance, mount and unit is the contract the pinned
    queries carry; the org-wide gauges are one series full stop. Duplicates
    and splits refuse -- a silent first or last pick would read whichever
    series happened to answer best, as if it were the whole truth."""
    # One exporter, several reads: the fleet cache would answer the
    # second read with the first read's data, so this fact pins the
    # documents, not the cache.
    monkeypatch.setattr(wfe, "FLEET_CACHE_SECONDS", 0.0)
    seed_hosts(prom)
    name_query = "node_load1"
    prom.answers[name_query] = [
        series({"__name__": "node_load1", "instance": "osac-1", "job": "node-exporter"}, 0.5),
        series({"__name__": "node_load1", "instance": "osac-1", "job": "node-exporter-remote"}, 9.5),
    ]
    status, hosts = get(api, "/api/fleet/hosts")
    assert status == 200
    assert hosts["hosts"] == []
    assert len(hosts["notes"]) == 1
    assert "two of them name the instance 'osac-1'" in hosts["notes"][0]

    seed_hosts(prom)
    fs_query = 'node_filesystem_avail_bytes{mountpoint=~"/|/disk1",fstype!="tmpfs"}'
    prom.answers[fs_query] = [
        series({"__name__": "node_filesystem_avail_bytes", "instance": "osac-1",
                "job": "node-exporter", "mountpoint": "/", "fstype": "xfs"}, 5),
        series({"__name__": "node_filesystem_avail_bytes", "instance": "osac-1",
                "job": "node-exporter", "mountpoint": "/", "fstype": "xfs"}, 7),
    ]
    status, hosts = get(api, "/api/fleet/hosts")
    assert status == 200
    assert hosts["hosts"] == []
    assert "named the mount osac-1:/ twice" in hosts["notes"][0]

    seed_runners(prom)
    seed_queue(prom)
    prom.answers["github_actions_queued_runs_org"] = [
        series({"__name__": "github_actions_queued_runs_org", "instance": "central",
                "job": "workflow-exporter", "org": "osac-project"}, 1),
        series({"__name__": "github_actions_queued_runs_org", "instance": "central",
                "job": "workflow-exporter", "org": "another-org"}, 2),
    ]
    status, queue = get(api, "/api/fleet/queue")
    assert status == 200
    assert queue["queued_org"] is None
    assert len(queue["notes"]) == 1
    assert "the single-series query 'github_actions_queued_runs_org' answered 2 series" in queue["notes"][0]


def test_empty_series_answers_read_as_null_not_zero(api, prom, wfe, monkeypatch):
    """A query that answered no series is a complete, healthy answer: the
    org-wide gauge reads null, never zero, while its per-repo sibling still
    answers; a host-metric hole reads as a host with null fields; and a
    fleet with no hosts at all is empty, not an error."""
    # One exporter, several reads: the fleet cache would answer the
    # second read with the first read's data, so this fact pins the
    # documents, not the cache.
    monkeypatch.setattr(wfe, "FLEET_CACHE_SECONDS", 0.0)
    seed_runners(prom)
    seed_queue(prom)
    prom.answers["github_actions_queued_runs_org"] = []
    prom.answers["github_actions_api_rate_limit_remaining"] = []
    prom.answers["github_runner_api_remain_rate_limit"] = []
    status, queue = get(api, "/api/fleet/queue")
    assert status == 200
    assert queue["queued_org"] is None
    assert queue["rate_limit"] == {"actions_api_remaining": None, "runner_api_remaining": None}

    seed_hosts(prom)
    prom.answers["node_load1"] = []
    status, hosts = get(api, "/api/fleet/hosts")
    assert status == 200
    host = next(row for row in hosts["hosts"] if row["host"] == "osac-1")
    assert host["load1"] is None

    for query in (
        "github_runner_org_status",
        "github_runner_org_busy",
    ):
        prom.answers[query] = []
    status, runners = get(api, "/api/fleet/runners")
    assert status == 200
    assert runners["runners"] == []
    assert runners["totals"] == {"online": 0, "offline": 0, "busy": 0, "idle": 0}
    assert runners["notes"] == []


# ---------------------------------------------------------------------------
# The cache
# ---------------------------------------------------------------------------
def test_a_fresh_snapshot_is_one_prometheus_read(api, prom, wfe, monkeypatch):
    seed_runners(prom)
    get(api, "/api/fleet/runners")
    get(api, "/api/fleet/runners")
    assert prom.queries.count("github_runner_org_status") == 1
    assert prom.queries.count("github_runner_org_busy") == 1
    # Once the cache window passes, the next request reads again.
    monkeypatch.setattr(wfe, "FLEET_CACHE_SECONDS", 0.0)
    get(api, "/api/fleet/runners")
    assert prom.queries.count("github_runner_org_status") == 2


def test_a_failed_read_is_not_cached(api, prom):
    seed_runners(prom)
    del prom.answers["github_runner_org_busy"]
    get(api, "/api/fleet/runners")
    get(api, "/api/fleet/runners")
    assert prom.queries.count("github_runner_org_busy") == 2


# ---------------------------------------------------------------------------
# Deployment
# ---------------------------------------------------------------------------
def test_the_quadlet_reaches_the_fleet_prometheus_on_the_host():
    """The fleet endpoints read the central Prometheus (127.0.0.1:9091), the
    one the CI Fleet dashboards query. It is loopback-only, so the container
    keeps host networking -- the same arrangement the capture registry's
    sources (9092, 3100) already use."""
    quadlet = (MONITORING / "quadlet" / "workflow-exporter.container").read_text()

    assert "Network=host" in quadlet
    assert "Environment=CI_OBSERVE_PROMETHEUS_URL=http://127.0.0.1:9091" in quadlet


def test_the_fleet_default_matches_the_central_prometheus_port(wfe):
    """The built-in default is the central Prometheus's own address (the CI
    Fleet dashboards' Prometheus), so an unset variable still reaches it."""
    assert wfe.FLEET_PROMETHEUS_URL == "http://127.0.0.1:9091"
