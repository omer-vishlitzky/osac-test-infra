"""Every ci-observe panel reads fields the API serves.

The pages are JSON and the API is Python, so a renamed field breaks a panel
without failing anything else. This test serves the real workflow exporter
over the seeded dataset (ci_observe_seed: job timelines, JUnit rows, span
rollup, pull requests) and runs every Infinity query of every ci-observe
page against it, with the page's own default filters: the root selector
must resolve and every column must be a field of the rows it returns.

It also pins the links: every page a panel, a link or the API points at
exists, under the slug Grafana derives from its title.
"""

from __future__ import annotations

import hashlib
import http.client
import io
import json
import re
import sqlite3
import sys
import threading
import zipfile
from datetime import UTC, datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote, urlparse

import pytest

import ci_observe_seed
from helpers import FakeGitHub, FakeResponse

DASHBOARDS = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"
API = "http://127.0.0.1:9103"
NOW = datetime.now(UTC).replace(microsecond=0)

# Panels that read the trace through Tempo (the capture view): no Tempo
# here, so their fields are pinned by test_ci_observe_dashboard.py and by
# test_the_capture_rows_carry_every_run_page_column below.
TEMPO_PATHS = {"/api/ci-observe/capture"}
# No root may be empty on the seed: an empty table shows its "nothing here"
# text, and a root that is empty here is a panel whose columns nothing
# checks. The Failed tests table was one, and it said "No failures." for
# runs whose JUnit file could not be read.
JUNIT = (b'<testsuites><testsuite name="pytest">'
         b'<testcase classname="tests.e2e.vmaas.test_vm" name="test_vm_create" time="91.5">'
         b'<failure type="AssertionError" message="ComputeInstance did not reach Ready"/></testcase>'
         b'<testcase classname="tests.e2e.vmaas.test_vm" name="test_vm_delete" time="12.0"/>'
         b"</testsuite></testsuites>")


def pages():
    return {path.name: json.loads(path.read_text()) for path in sorted(DASHBOARDS.glob("ci-observe-*.json"))}


def walk(panels):
    for panel in panels:
        yield panel
        yield from walk(panel.get("panels") or [])


def infinity_targets(document):
    """(panel title, target) for every Infinity query of the page, panels and variables."""
    for panel in walk(document["panels"]):
        for target in panel.get("targets") or []:
            if target.get("url", "").startswith(API):
                yield panel.get("title") or panel["type"], target
    for variable in document["templating"]["list"]:
        query = variable.get("query")
        if isinstance(query, dict) and "infinityQuery" in query:
            yield f"variable {variable['name']}", query["infinityQuery"]


def grafana_slug(title):
    """Grafana's slug of a title: ASCII letters and digits lowercased, spaces
    and dashes to one dash, any other character as the hex of its UTF-8."""
    parts = []
    for char in title.strip():
        if char.isascii() and char.isalnum():
            parts.append(char.lower())
        elif char in " -_":
            parts.append("-")
        elif not char.isascii():
            parts.append(char.encode().hex())
    return re.sub(r"-+", "-", "".join(parts)).strip("-")


def resolve(document, root):
    node = document
    path = root.removeprefix("$").lstrip(".")
    for part in path.split(".") if path else []:
        assert isinstance(node, dict) and part in node, f"root {root!r}: no {part!r}"
        node = node[part]
    return node if isinstance(node, list) else [node]


class Served:
    def __init__(self, base_url, seeded, exporter=None, github=None):
        self.base_url = base_url
        self.seeded = seeded
        self.exporter = exporter
        self.github = github
        self.cache = {}

    def publish(self, capture_id):
        """The capture's artifact, where its run's trigger puts it."""
        evidence_module = sys.modules["ci_observe_run_evidence"]
        suite, run_id = capture_id.split("-")[0], int(capture_id.split("-")[2])
        rows = self.exporter._run_evidence._ci_observe_run_rows(run_id)
        trigger = self.exporter._run_evidence.run_trigger(rows, run_id)
        repo = rows[0]["repo"]
        path, _, private = evidence_module.artifact_place(trigger, repo, run_id)
        name = evidence_module.SUITE_ARTIFACTS[suite].format(run_id=run_id)
        download = f"/repos/osac-project/{repo}/actions/artifacts/{run_id}/zip"
        entry = {"id": run_id, "name": name, "size_in_bytes": 512, "expired": False,
                 "created_at": "2026-11-01T00:00:00Z", "archive_download_url": f"{self.github.api_url}{download}",
                 "workflow_run": {"id": 1}}
        listing = f"{path}?name={name}&per_page=100" if private else path
        self.github.add(listing, FakeResponse(payload={"total_count": 1, "artifacts": [entry]}))
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as archive:
            archive.writestr("junit.xml", JUNIT)
        self.github.add(download, FakeResponse(content=buffer.getvalue()))

    def get(self, url):
        if url not in self.cache:
            parsed = urlparse(url)
            target = urlparse(self.base_url)
            connection = http.client.HTTPConnection(target.hostname, target.port, timeout=30)
            try:
                connection.request("GET", f"{parsed.path}?{parsed.query}" if parsed.query else parsed.path)
                response = connection.getresponse()
                body = response.read()
                assert response.status == 200, f"{url}: HTTP {response.status}"
                self.cache[url] = json.loads(body)
            finally:
                connection.close()
        return self.cache[url]


# The root-cause fingerprint store's tables, in the shape rc_fingerprint's
# ensure_tables creates them. This file contracts the pages against the
# served API, so it writes the DDL's literals itself instead of importing
# the module it contracts.
ROOT_CAUSE_DDL = """
CREATE TABLE IF NOT EXISTS run_root_causes (
  run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
  rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,
  phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,
  computed_at TEXT NOT NULL, evidence_lines TEXT, source_url TEXT,
  PRIMARY KEY (run_id, suite, attempt, rc_tier));
CREATE TABLE IF NOT EXISTS rc_aliases (
  old_id TEXT NOT NULL, new_id TEXT NOT NULL, reason TEXT,
  at TEXT NOT NULL, PRIMARY KEY (old_id, new_id));
CREATE TABLE IF NOT EXISTS rc_lane_markers (
  run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
  outcome TEXT NOT NULL, at TEXT NOT NULL,
  PRIMARY KEY (run_id, suite, attempt));
"""


def _seed_root_causes(seeded, now):
    """Fingerprints over the seed's own failed runs, the way the logs pass
    writes them: one id per (failing step, error classes), the line each
    class was read from, the failing step's log URL. Steps without a
    curated class get an auto class, so the Root causes panel has an
    auto-generated id to mark; every fifth failed run's step said nothing
    and holds a marker instead of an id, so the coverage reads a reason;
    runs with no failed step stay unread."""
    import ci_observe_phases as phases

    def curated(step):
        if "Install" in step:
            return ["aap.project-update.failed"], ["TASK [osac.aap : sync the project] fatal: project update failed"]
        if step in ("Boot cluster clone", "Prepare cluster environment"):
            return ["cluster.nodes.none-loading"], ["No cluster nodes found for loading component images"]
        if step == "Build and load component images":
            return (["go.no-required-module[github.com/magiconair/properties]"],
                    ["internal/kafka/kafka_tool.go:26:2: no required module provides package"
                     " github.com/magiconair/properties; to add it:"])
        line = f"{step}: exited after an error the curated table does not name"
        return ["auto." + hashlib.sha256(line.encode()).hexdigest()[:16]], [line]

    def fingerprint(phase, step, classes):
        canonical = {"rc_scheme": 2, "rc_tier": 2, "phase": phase, "step": step.lower(),
                     "classes": sorted(classes)}
        digest = hashlib.sha256(
            json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()[:16]
        return f"rc-2.2-{digest}"

    jobs = sqlite3.connect(seeded["jobs_db"])
    runs = jobs.execute(
        "SELECT run_id, workflow, run_attempt, failed_step FROM jobs"
        " WHERE category = 'e2e' AND conclusion = 'failure' AND failed_step != ''"
        " AND run_attempt = (SELECT MAX(k.run_attempt) FROM jobs k"
        "                     WHERE k.run_id = jobs.run_id)"
        " ORDER BY run_id"
    ).fetchall()
    jobs.close()
    computed_at = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    rows, markers = [], []
    for index, (run_id, workflow, attempt, failed_step) in enumerate(runs):
        suite = phases.suite_key(workflow)
        cause = phases.failure_cause("failure", failed_step, None)
        step, phase = cause["step"], cause["phase"] or "other"
        if not step:
            continue
        if index % 5 == 4:
            markers.append((str(run_id), suite, str(attempt), "no_error_text", computed_at))
            continue
        classes, lines = curated(step)
        facts = {"fast_fail": step in ("Fetch and write secrets", "Authorize fork PR"),
                 "install_attempted": phase in ("install", "test", "collect"), "timeout": False,
                 "runner_lost": False, "build_cache_served": phase == "build"}
        rows.append((
            str(run_id), suite, str(attempt), 2, 2, fingerprint(phase, step, classes), phase, step.lower(),
            json.dumps(classes), json.dumps(facts), "steplog", computed_at, json.dumps(lines),
            f"https://github.com/osac-project/osac/actions/runs/{run_id}/job/{index + 1}#step:7:1",
        ))
    conn = sqlite3.connect(seeded["trends_db"])
    try:
        conn.executescript(ROOT_CAUSE_DDL)
        conn.executemany("INSERT OR REPLACE INTO run_root_causes VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        conn.executemany("INSERT OR REPLACE INTO rc_lane_markers VALUES (?,?,?,?,?)", markers)
        conn.commit()
    finally:
        conn.close()


@pytest.fixture(scope="module")
def served(wfe, tmp_path_factory):
    directory = tmp_path_factory.mktemp("seed")
    seeded = ci_observe_seed.seed(directory, now=NOW)
    # The failures page's Root causes panel reads the fingerprint registry
    # through the failures document; the seed above writes the runs, so the
    # fingerprints are minted over those runs here.
    _seed_root_causes(seeded, NOW)
    patch = pytest.MonkeyPatch()
    patch.setattr(wfe, "CACHE_DIR", str(directory))
    patch.setattr(wfe, "DB_FILE", seeded["jobs_db"])
    patch.setattr(wfe, "LEGACY_CACHE_FILE", str(directory / "workflow-exporter-cache.json"))
    patch.setattr(wfe, "TOKEN", "seed-token")
    patch.setattr(wfe, "REPOS_FILTER", [])
    # Nothing leaves the test: every GitHub call is a 404 unless a test
    # routes it (the Failed tests panel's artifact: Served.publish).
    github = FakeGitHub(wfe.API_URL)
    patch.setattr(wfe.requests, "get", github.get)
    patch.setattr(wfe.requests, "post", github.post)
    exporter = wfe.WorkflowExporter()
    exporter.headers = {"Authorization": "token seed-token"}
    patch.setattr(wfe.ExporterHandler, "exporter", exporter)
    server = ThreadingHTTPServer(("127.0.0.1", 0), wfe.ExporterHandler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield Served(f"http://127.0.0.1:{server.server_address[1]}", seeded, exporter, github)
    finally:
        server.shutdown()
        server.server_close()
        patch.undo()


def variable_values(document, served):
    """The page's defaults: a custom variable's current value, a query
    variable's first option, and a recorded capture for the run page."""
    values = {}
    for variable in document["templating"]["list"]:
        if variable["type"] in ("custom", "textbox"):
            values[variable["name"]] = variable["current"]["value"]
    for variable in document["templating"]["list"]:
        query = variable.get("query")
        if variable["type"] != "query":
            continue
        if isinstance(query, dict) and "infinityQuery" in query:
            infinity = query["infinityQuery"]
            rows = resolve(served.get(interpolate(infinity["url"], values)), infinity["root_selector"])
            value_column = next(column["selector"] for column in infinity["columns"] if column["text"] == "__value")
            assert rows, f"variable {variable['name']} has no options on the seed"
            if variable.get("includeAll") and (variable.get("current") or {}).get("value") == "$__all":
                # A page that opens on All sends the variable's All value.
                values[variable["name"]] = variable["allValue"]
                continue
            values[variable["name"]] = str(rows[0][value_column])
            if variable["name"] == "pr_number":
                # The newest pull request may have run no E2E suite, which the
                # page shows as such; check the panels against one that did.
                def ran_e2e(number):
                    url = f"{API}/api/ci-observe/prs?number={number}&repo=${{pr_repo}}&days=${{days}}"
                    return bool(served.get(interpolate(url, values)).get("runs"))

                numbers = [str(row[value_column]) for row in rows]
                values["pr_number"] = next((number for number in numbers if ran_e2e(number)), numbers[0])
        elif variable["name"] == "capture_id":
            # A run whose tests failed: every run page table has rows for it.
            conn = sqlite3.connect(served.seeded["jobs_db"])
            values["capture_id"] = conn.execute(
                "SELECT capture_id FROM captures JOIN jobs ON jobs.run_id = captures.run_id"
                " WHERE jobs.conclusion = 'failure' AND jobs.failed_step LIKE '%Run E2E tests%'"
                " ORDER BY capture_id"
            ).fetchone()[0]
            conn.close()
            served.publish(values["capture_id"])
    return values


def interpolate(text, values):
    def encoded(match):
        return quote(str(values[match.group(1)]), safe="")

    text = re.sub(r"\$\{(\w+):percentencode\}", encoded, text)
    text = re.sub(r"\$\{(\w+)\}", lambda match: str(values[match.group(1)]), text)
    return re.sub(r"\$(\w+)", lambda match: str(values.get(match.group(1), match.group(0))), text)


@pytest.mark.parametrize("name", sorted(pages()))
def test_every_query_resolves_against_the_served_api(served, name):
    document = pages()[name]
    values = variable_values(document, served)
    checked = 0
    for title, target in infinity_targets(document):
        url = interpolate(target["url"], values)
        path = urlparse(url).path
        if path in TEMPO_PATHS:
            continue
        rows = resolve(served.get(url), target["root_selector"])
        if target["root_selector"] == "error_lines":
            # Loki serves a bundle's error lines, and no Loki runs here: the
            # run page says so on its about row instead.
            assert not rows and "error lines" in served.get(url)["about"][0]["missing"], url
            continue
        assert rows, f"{name} / {title}: no rows at {url}"
        fields = set().union(*(row.keys() for row in rows if isinstance(row, dict)))
        for column in target["columns"]:
            assert column["selector"] in fields, f"{name} / {title}: {column['selector']!r} is not served by {url}"
            if column["type"] == "timestamp":
                value = next(row[column["selector"]] for row in rows if row.get(column["selector"]))
                assert datetime.fromisoformat(str(value).replace("Z", "+00:00")), (name, title, value)
        checked += 1
    assert checked, f"{name} has no query this test could check"


def test_the_failures_page_root_causes_panel_reads_the_served_registry(served):
    """The Why-runs-fail page's Root causes table renders the registry the
    failures document serves: each failure's id, the failing step, its
    error classes and the line they were read from (a link to the failing
    step's log), counts, first and last seen, the hosts, the bundle
    context and an example run."""
    document = pages()["ci-observe-failures.json"]
    panel = next(item for item in walk(document["panels"]) if item.get("title") == "Root causes")
    target = panel["targets"][0]
    assert target["root_selector"] == "root_causes"
    assert [column["selector"] for column in target["columns"]] == [
        "rc_id", "auto", "step", "classes", "evidence", "source_url", "count", "current_count",
        "first_seen", "last_seen", "still_active", "host_bound_summary", "bundle_context_summary", "run",
        "details_url",
    ]
    evidence = next(entry for entry in panel["fieldConfig"]["overrides"] if entry["matcher"]["options"] == "evidence")
    links = next(prop["value"] for prop in evidence["properties"] if prop["id"] == "links")
    assert links[0]["url"] == "${__data.fields.source_url}"
    url = interpolate(target["url"], variable_values(document, served))
    rows = resolve(served.get(url), "root_causes")
    assert rows, "the seeded fingerprints must surface as root_causes rows"
    for row in rows:
        assert row["rc_id"].startswith("rc-2.2-"), row["rc_id"]
        assert row["evidence"] and row["evidence"] == row["evidence_lines"][0], row
        assert row["source_url"].startswith("https://github.com/") and "#step:" in row["source_url"], row
        assert row["run"] and row["details_url"], "every row opens an example failed run"
        assert "hosts" in row["host_bound_summary"], row["host_bound_summary"]
    auto = [row for row in rows if row.get("auto")]
    assert auto, "the seed must surface an auto-generated id"
    assert any(token.startswith("auto.") for row in auto for token in row["classes"]), auto
    assert any(not row.get("auto") for row in rows), "the seed must surface a curated id too"


def test_the_root_cause_coverage_counts_every_failed_run_once(served):
    """The coverage stat's numbers add up to the window's failed runs, and
    the seed's marked runs read as "Read, no id", with their reason in the
    notes."""
    document = pages()["ci-observe-failures.json"]
    panel = next(item for item in walk(document["panels"]) if item.get("title") == "Root-cause coverage")
    target = panel["targets"][0]
    served_document = served.get(interpolate(target["url"], variable_values(document, served)))
    [coverage] = served_document["root_cause_coverage"]
    assert coverage["failed"] == (coverage["fingerprinted"] + coverage["not_read"] + coverage["unclassified"]
                                  + coverage["older_scheme"])
    assert coverage["fingerprinted"] and coverage["unclassified"]
    assert coverage["reasons"] == {"no_error_text": coverage["unclassified"]}
    assert any("without an id because its failing step reported no error" in note
               for note in served_document["notes"])


def test_the_ci_fleet_overview_reads_ci_observes_numbers_from_the_served_api(served):
    """The CI Fleet Health Overview's pull request panel and alert record
    are ci-observe documents: their columns resolve against the served API,
    the alert record with Grafana's time range as the browser sends it."""
    document = json.loads((DASHBOARDS / "ci-health.json").read_text())
    by_title = {item.get("title"): item for item in walk(document["panels"])}
    target = by_title["Pull requests (ci-observe's numbers)"]["targets"][0]
    rows = resolve(served.get(target["url"].replace("${repo_filter}", "All")), target["root_selector"])
    assert rows, "the seeded pull requests answer the index's kpis"
    for column in target["columns"]:
        assert column["selector"] in rows[0], column["selector"]
    start = (datetime.now(UTC) - timedelta(days=30)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    stop = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    for title in ("Alert episodes", "What the alert record could not answer"):
        target = by_title[title]["targets"][0]
        url = target["url"].replace("${__from:date:iso}", start).replace("${__to:date:iso}", stop)
        answer = served.get(url)
        assert isinstance(answer[target["root_selector"]], list), title
    assert served.get(url)["about"][0]["missing"], "the record says what it could not answer, or nothing missing"


def test_a_filter_the_api_cannot_answer_is_a_400_with_the_reason(served):
    """A value the API cannot answer as asked -- a typed Ends that is not a
    date, a window past the archive -- is refused on the panel, never
    answered for another window."""
    target = urlparse(served.base_url)
    for query, reason in (("days=7&end=yesterday", "end 'yesterday' is neither a date"),
                          ("days=120", "days must be a whole number from 1 to 90")):
        connection = http.client.HTTPConnection(target.hostname, target.port, timeout=30)
        try:
            connection.request("GET", f"/api/ci-observe/failures?{query}")
            response = connection.getresponse()
            body = json.loads(response.read())
        finally:
            connection.close()
        assert response.status == 400, query
        assert reason in body["error"], body


def test_the_capture_rows_carry_every_run_page_column(wfe):
    """The run page's wait and fixture tables read rows the capture view
    builds from spans; those builders are pure, so their keys are checked
    without Tempo."""
    import ci_observe_capture_view as view

    entry = {
        "name": "wait for ComputeInstance ci-1 to become Ready", "worker": "gw0",
        "started_at": "2026-11-01T10:00:00Z", "duration_s": 12.0, "status": "ok",
        "attributes": {"poll.attempts": 4, "poll.condition_met": True, "osac.wait.resource_kind": "ComputeInstance",
                       "pytest.fixture_scope": "session", "code.function": "cluster"},
    }
    rows = {"waits": view.CIObserveCaptureView._wait_row(entry),
            "fixtures": view.CIObserveCaptureView._fixture_row({**entry, "name": "cluster setup"})}
    document = pages()["ci-observe-runs.json"]
    checked = 0
    for title, target in infinity_targets(document):
        if urlparse(target["url"]).path != "/api/ci-observe/capture" or target["root_selector"] not in rows:
            continue
        for column in target["columns"]:
            assert column["selector"] in rows[target["root_selector"]], (title, column["selector"])
        checked += 1
    assert checked == 2


def page_paths():
    """{"/d/<uid>/<slug>": title} for every ci-observe page."""
    return {
        f"/d/{document['uid']}/{grafana_slug(document['title'])}": document["title"]
        for document in pages().values()
    }


def test_the_page_paths_match_the_provisioned_pages(wfe):
    import ci_observe_phases as phases

    paths = page_paths()
    for constant in ("OVERVIEW_PAGE", "TIME_PAGE", "FAILURES_PAGE", "TEST_PAGE", "PR_PAGE", "RUNS_PAGE", "RUN_PAGE"):
        assert getattr(phases, constant) in paths, constant


def test_the_slug_rule_matches_grafana():
    assert grafana_slug("CI Observe — Start here") == "ci-observe-e28094-start-here"
    assert grafana_slug("CI Observe — E2E run") == "ci-observe-e28094-e2e-run"


def dashboard_uids():
    return {document["uid"] for document in pages().values()}


def links_in(value):
    """Every /d/<uid> link in a page or a document."""
    return re.findall(r"/d/([A-Za-z0-9_-]+)", json.dumps(value))


@pytest.mark.parametrize("name", sorted(pages()))
def test_every_link_on_a_page_opens_a_page_that_exists(name):
    uids = dashboard_uids()
    for uid in links_in(pages()[name]):
        assert uid in uids, f"{name} links to {uid}"


def test_every_link_the_api_serves_opens_a_page_that_exists(served):
    uids = dashboard_uids()
    tests = served.get(f"{API}/api/ci-observe/tests?days=30")["tests"]
    documents = [
        served.get(f"{API}/api/ci-observe/{kind}?days=30")
        for kind in ("health", "time", "failures", "tests", "waits")
    ] + [
        served.get(f"{API}/api/ci-observe/test?days=30&test={quote(tests[0]['test_key'], safe='')}"),
        served.get(f"{API}/api/ci-observe/prs?days=30&repo=osac"),
        served.get(f"{API}/api/ci-observe/runs?days=30"),
    ]
    seen = 0
    for document in documents:
        for uid in links_in(document):
            assert uid in uids, f"a served document links to {uid}"
            seen += 1
    assert seen > 50, "the documents carry page links"


def test_the_overview_is_the_entry_page():
    overview = pages()["ci-observe-home.json"]
    assert overview["title"] == "CI Observe — Overview"
    for name, document in pages().items():
        if name == "ci-observe-home.json":
            continue
        assert any(link["url"].startswith("/d/ci-observe-home/") for link in document["links"]), name
