"""Structural tests for the CI Fleet pages: Health Overview, Runner Status,
Runner Health, Workflow Metrics and Workflow Jobs.

* Every panel says what it counts (its ⓘ), and the pages link to each other.
* Missing reads as missing: a runner count is 0 only when the runner exporter
  answered, never because a query substituted it.
* The pull request numbers are ci-observe's, by its definitions, and link to
  the page that breaks them down; the alert record is on the Health Overview,
  over its time range.

test_ci_observe_dashboard_contract.py resolves the Health Overview's
ci-observe queries against the served API.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

DASHBOARDS = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"
PAGES = {
    "ci-health.json": "CI Fleet — Health Overview",
    "runner-status.json": "CI Fleet — Runner Status",
    "runner-health.json": "CI Fleet — Runner Health",
    "workflow-metrics.json": "CI Fleet — Workflow Metrics",
    "workflow-jobs.json": "CI Fleet — Workflow Jobs",
}


def page(name):
    return json.loads((DASHBOARDS / name).read_text())


def walk(panels):
    for panel in panels:
        yield panel
        yield from walk(panel.get("panels") or [])


def panel(document, title):
    return next(item for item in walk(document["panels"]) if item.get("title") == title)


def exprs(document):
    return [target.get("expr") or "" for item in walk(document["panels"]) for target in item.get("targets") or []]


@pytest.mark.parametrize("name", sorted(PAGES))
def test_every_panel_says_what_it_counts(name):
    for item in walk(page(name)["panels"]):
        if item["type"] == "row":
            continue
        assert item.get("description", "").strip(), (name, item.get("title"))


@pytest.mark.parametrize("name", sorted(PAGES))
def test_every_page_links_to_the_others_and_to_ci_observe(name):
    document = page(name)
    assert document["title"] == PAGES[name]
    titles = [link["title"] for link in document["links"]]
    assert titles == [title for title in (*PAGES.values(), "CI Observe — Overview") if title != PAGES[name]]
    for link in document["links"]:
        assert link["type"] == "link" and link["url"].startswith("/d/"), link


@pytest.mark.parametrize("name", sorted(PAGES))
def test_no_query_shows_missing_data_as_zero(name):
    """`or vector(0)` answered 0 runners when the runner exporter was down,
    and `clamp_min(... or vector(1), 1)` a 0% utilization with no runner
    online. A zero now needs the exporter's own series."""
    for expr in exprs(page(name)):
        assert "vector(0)" not in expr and "vector(1)" not in expr and "clamp_min" not in expr, expr


@pytest.mark.parametrize("name", sorted(PAGES))
def test_every_panel_has_its_own_id(name):
    """Grafana edits and saves a panel by its id: a panel without one is
    renumbered on the first save, and two panels sharing one are one panel."""
    ids = [panel.get("id") for panel in walk(page(name)["panels"])]
    assert all(isinstance(value, int) for value in ids), (name, ids)
    assert len(ids) == len(set(ids)), name


@pytest.mark.parametrize("name", sorted(PAGES))
def test_every_custom_filter_reads_back_as_its_options(name):
    """The query string is what Grafana rebuilds the options from: a filter
    whose query said "All" while its stored option said ".*" came back
    meaning something else after a reload. Each label : value pair must be
    the option it stands for."""
    for variable in page(name)["templating"]["list"]:
        if variable["type"] != "custom":
            continue
        parsed = []
        for entry in variable["query"].split(","):
            text, colon, value = entry.strip().partition(" : ")
            parsed.append((text, value if colon else text))
        assert parsed == [(option["text"], option["value"]) for option in variable["options"]], (
            name, variable["name"])


def test_the_workflow_metrics_page_does_not_replot_the_queue():
    """The queue depth is the Workflow Jobs page's panel, linked from the
    bar: Workflow Metrics keeps the durations, the per-repository completions
    and the API budgets."""
    document = page("workflow-metrics.json")
    titles = [item.get("title") for item in walk(document["panels"])]
    for gone in ("Queued Runs", "In Progress Runs", "Job Queue & In-Progress Over Time"):
        assert gone not in titles, gone
    linked = {link["title"] for link in document["links"]}
    assert "CI Fleet — Workflow Jobs" in linked


def test_the_node_exporter_scrape_panel_is_not_called_runner_status():
    """Runner Status is the page that asks GitHub which runners are online.
    This panel asks Prometheus whether it could scrape node_exporter, and
    says so."""
    document = page("runner-health.json")
    titles = [item.get("title") for item in walk(document["panels"])]
    assert "Runner Status" not in titles
    assert panel(document, "Node-exporter scrape health")["targets"][0]["expr"] == 'up{job=~"node-exporter.*"}'


def test_a_runner_count_is_zero_only_when_the_exporter_answered():
    online = panel(page("runner-status.json"), "Offline Runners")["targets"][0]["expr"]
    assert online.endswith(" or (0 * count(github_runner_org_status))")
    busy = panel(page("workflow-metrics.json"), "Busy Runners")["targets"][0]["expr"]
    assert busy.endswith(" or (0 * count(github_runner_org_busy))")


def test_the_pull_request_numbers_are_ci_observes():
    """One definition per number: the Health Overview's pull request panel
    reads the ci-observe index document, keeps its own 30-day window (the
    panel badge says so) and opens the Pull requests page."""
    document = page("ci-health.json")
    titles = [item.get("title") for item in walk(document["panels"])]
    for gone in ("Time to Merge (First Approval, Median)", "Time to Merge by Repo", "Time to Merge Outliers",
                 "Merge Queue Latency Percentiles", "Merge Queue Latency by Repo", "Merge Queue Slowest PRs"):
        assert gone not in titles, gone
    prs = panel(document, "Pull requests (ci-observe's numbers)")
    target = prs["targets"][0]
    assert target["url"] == "http://127.0.0.1:9103/api/ci-observe/prs?days=30&repo=${repo_filter}"
    assert target["root_selector"] == "kpis"
    assert [column["selector"] for column in target["columns"]] == [
        "merged", "lead_median_s", "review_wait_median_s", "last_approval_wait_median_s", "queue_median_s",
        "ejected_share",
    ]
    assert prs["timeFrom"] == "30d"
    assert prs["links"][0]["url"] == "/d/ci-observe-pull-requests/ci-observe-e28094-pull-requests?var-days=30"
    units = {entry["matcher"]["options"]: next(p["value"] for p in entry["properties"] if p["id"] == "unit")
             for entry in prs["fieldConfig"]["overrides"]}
    assert units["queue_median_s"] == "dtdhms" and units["ejected_share"] == "percentunit"


def test_the_alert_record_is_on_the_health_overview_over_its_time_range():
    document = page("ci-health.json")
    for title, root in (("Alert episodes", "episodes"), ("What the alert record could not answer", "about")):
        target = panel(document, title)["targets"][0]
        assert target["url"] == ("http://127.0.0.1:9103/api/ci-observe/alerts-history"
                                 "?from=${__from:date:iso}&to=${__to:date:iso}")
        assert target["root_selector"] == root
    columns = [column["selector"] for column in panel(document, "Alert episodes")["targets"][0]["columns"]]
    assert columns == ["alertname", "labels_text", "state", "active_since", "seen_until", "window"]
