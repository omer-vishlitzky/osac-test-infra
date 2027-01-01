"""Structural tests for the Autopilot Service dashboard.

`autopilot.json` shows the health, the work and the room of the Autopilot service (osac-ci) from the metrics it exposes
at /metrics. Every query is checked against the metric names and the event kinds the service really has, so a rename in
the service fails here and not on a blank panel; the layout is checked so that no panel hides another.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

DASHBOARDS_DIR = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"
DASHBOARD = json.loads((DASHBOARDS_DIR / "autopilot.json").read_text())
RESOURCES = json.loads((DASHBOARDS_DIR / "autopilot-resources.json").read_text())
PROMETHEUS = {"type": "prometheus", "uid": "prometheus"}

# What the service exposes (osac-ci, service/server.py `metrics`) and the kinds it counts in autopilot_events_total.
METRICS = {
    "autopilot_healthy",
    "autopilot_pending",
    "autopilot_oldest_wait_seconds",
    "autopilot_longest_busy_seconds",
    "autopilot_last_sweep_age_seconds",
    "autopilot_github_requests_total",
    "autopilot_events_total",
    "autopilot_rate_remaining",
    "autopilot_merges_recent",
    "autopilot_forced_merge_timestamp_seconds",
    "autopilot_merges_by_gate",
    "autopilot_quarantine_entry_age_days",
    "autopilot_quarantine_list_changed_timestamp_seconds",
    "autopilot_quarantine_list_ok",
    "autopilot_quarantine_oldest_age_days",
    "autopilot_quarantine_over_age",
    "autopilot_quarantine_tests",
    "autopilot_queue_failed_entries_total",
    "autopilot_queue_failures_total",
    "autopilot_slack_messages_total",
    "autopilot_cost_usd",
    "autopilot_cost_updated_timestamp_seconds",
    "autopilot_memory_bytes",
    "autopilot_cache_entries",
    "autopilot_cache_bytes",
    "autopilot_cache_limit_bytes",
    "autopilot_task_cpu_limit_vcpus",
    "autopilot_task_cpu_seconds_total",
    "autopilot_task_memory_limit_bytes",
    "autopilot_task_memory_used_bytes",
    "autopilot_task_started_timestamp_seconds",
    "autopilot_task_info",
    "autopilot_service_tasks",
    "autopilot_service_rollout_info",
    "up",
}
KINDS = {
    "applied",
    "plan",
    "entry-applied",
    "entry-plan",
    "queued",
    "ignored",
    "duplicate",
    "refused",
    "held",
    "error",
    "comment-error",
    "history-error",
    "flakes-error",
    "replay-error",
}


COST_PANELS = {"Estimated per month", "Estimated per day", "Estimated cost per month, by item"}
# the line of the events table that says the range is too short, appended to its query
RANGE_NOTE = (
    'label_replace(vector(0) and on() (vector($__range_s) < 120), "kind", '
    '"range under 2 minutes: counts are partial or missing", "", "")'
)
# the whole expression, nothing before or after it: a number, the month over 30.4 days, or a number with its item name
COST_QUERY = re.compile(
    r'vector\([0-9.]+( / 30\.4)?\)|label_replace\(vector\((?P<amount>[0-9.]+)\), "item", "[^"]+", "", ""\)'
)


def panels() -> list[dict]:
    return [p for p in DASHBOARD["panels"] if p["type"] != "row"]


def queries() -> list[tuple[str, str]]:
    return [(p["title"], t["expr"]) for p in panels() for t in p.get("targets", [])]


def covers(a: dict, b: dict) -> bool:
    return (
        a["x"] < b["x"] + b["w"] and b["x"] < a["x"] + a["w"] and a["y"] < b["y"] + b["h"] and b["y"] < a["y"] + a["h"]
    )


def test_the_dashboard_has_a_stable_identity_and_leads_to_the_resources_page() -> None:
    assert DASHBOARD["uid"] == "osac-autopilot" and DASHBOARD["title"] == "Autopilot — Service"
    assert [link["url"] for link in DASHBOARD["links"]] == [f"/d/{RESOURCES['uid']}"]
    assert {"osac", "ci", "autopilot"} <= set(DASHBOARD["tags"])
    assert DASHBOARD["schemaVersion"] == 39 and DASHBOARD["refresh"] == "30s"


def test_every_panel_reads_the_prometheus_data_source_and_has_a_description() -> None:
    for panel in panels():
        if panel["type"] == "text":
            continue  # the runbook reads nothing
        assert panel["datasource"] == PROMETHEUS, panel["title"]
        assert panel.get("description"), f"{panel['title']} says what it shows"
        for target in panel["targets"]:
            assert target["datasource"] == PROMETHEUS


def test_every_query_uses_only_metrics_and_event_kinds_the_service_has() -> None:
    for title, expr in queries():
        names = set(re.findall(r"\b(autopilot_[a-z_]+|up)\b", expr))
        if title in COST_PANELS:  # only the cost row may read no metric: it is a stated estimate, of this exact shape
            assert not names and COST_QUERY.fullmatch(expr), f"{title}: {expr}"
            continue
        assert names, f"{title} reads no metric of the service"
        assert names <= METRICS, f"{title}: {names - METRICS}"
        for matcher in re.findall(r'autopilot_events_total\{[^}]*kind=~?"([^"]+)"', expr):  # the cost metric has its own kind
            assert set(matcher.split("|")) <= KINDS, f"{title}: {set(matcher.split('|')) - KINDS}"


def test_the_questions_asked_first_are_answered_by_words_and_by_colour() -> None:
    top = {p["title"]: p for p in panels() if p["gridPos"]["y"] == 1}
    assert list(top)[:2] == ["Service", "Health"], "is it up and is it well come first"
    for title, up_word, down_word in (("Service", "Up", "Down"), ("Health", "Healthy", "Stuck")):
        mapping = top[title]["fieldConfig"]["defaults"]["mappings"][0]["options"]
        assert (mapping["1"]["text"], mapping["0"]["text"]) == (up_word, down_word), (
            "state is a word, not only a colour"
        )
    for title in ("Longest wait", "Longest look", "Last sweep", "API requests left", "Failed looks (1 h)"):
        steps = top[title]["fieldConfig"]["defaults"]["thresholds"]["steps"]
        assert len(steps) >= 2, f"{title} turns colour when it matters"


def test_headline_stats_read_now_and_show_no_data_when_the_service_is_gone() -> None:
    """A stat over the range would keep showing the last value from before an outage."""
    top = [p for p in panels() if p["type"] == "stat" and p["gridPos"]["y"] == 1]  # the headline row
    assert len(top) == 8
    for panel in top:
        assert all(t.get("instant") for t in panel["targets"]), f"{panel['title']} must use an instant query"


def test_the_restart_panel_does_not_claim_more_than_a_counter_reset_shows() -> None:
    by_title = {p["title"]: p for p in panels()}
    assert "Restarts (24 h)" not in by_title
    panel = by_title["Counter resets (24 h)"]
    assert "missed" in panel["description"], "say that a restart can go unseen"


def test_the_merges_row_shows_how_pull_requests_were_merged_and_which_ones_were_forced() -> None:
    by_title = {p["title"]: p for p in panels()}
    merges = by_title["Merges in the last 24 hours, by how they were merged"]
    expr = merges["targets"][0]["expr"]
    assert "autopilot_merges_recent" in expr and 'window="24h"' in expr and "by (verdict)" in expr
    colours = {o["matcher"]["options"]: o["properties"][0]["value"]["fixedColor"] for o in merges["fieldConfig"]["overrides"]}
    assert colours["forced"] == "red", "a force merge is the one that stands out"
    forced = by_title["Forced merges, last 30 days"]
    assert forced["type"] == "table" and forced["targets"][0].get("instant"), "a table of now, not a range"
    assert "autopilot_forced_merge_timestamp_seconds * 1000" in forced["targets"][0]["expr"], "the value is the time, in ms"


def test_the_queue_failures_row_counts_failed_entries_and_says_when_slack_was_not_told() -> None:
    by_title = {p["title"]: p for p in panels()}
    entries = by_title["Failed entries, 24h"]
    assert "autopilot_queue_failed_entries_total" in entries["targets"][0]["expr"] and entries["targets"][0].get("instant")
    failed = by_title["Slack messages failed, 24h"]
    assert 'result="failed"' in failed["targets"][0]["expr"]
    steps = failed["fieldConfig"]["defaults"]["thresholds"]["steps"]
    assert steps[-1] == {"color": "red", "value": 1}, "one message that Slack did not take is red"
    kinds = by_title["Failed entries in the last hour, by kind of job"]
    assert "by (kind)" in kinds["targets"][0]["expr"] and "autopilot_queue_failures_total" in kinds["targets"][0]["expr"]
    colours = {o["matcher"]["options"] for o in kinds["fieldConfig"]["overrides"]}
    assert colours == {"unit", "integration", "e2e", "other", "unknown"}, "every kind the service counts has a colour"
    assert "queue-failure" in by_title["Which pull request, which job"]["options"]["content"], "where the details are"


def test_the_quarantine_row_says_whether_the_list_is_fine_and_how_old_its_entries_are() -> None:
    by_title = {p["title"]: p for p in panels()}
    status = by_title["Quarantine list"]
    texts = {k: v["text"] for k, v in status["fieldConfig"]["defaults"]["mappings"][0]["options"].items()}
    assert texts == {"0": "Problem", "1": "OK"} and "autopilot_quarantine_list_ok" in status["targets"][0]["expr"]
    over = by_title["Over the age limit"]
    assert over["fieldConfig"]["defaults"]["thresholds"]["steps"][-1] == {"color": "red", "value": 1}
    table = by_title["Quarantined tests"]
    assert table["type"] == "table" and table["targets"][0].get("instant")
    assert "autopilot_quarantine_entry_age_days" in table["targets"][0]["expr"]
    ages = [o for o in table["fieldConfig"]["overrides"] if o["matcher"]["options"] == "Days quarantined"][0]
    limits = [s["value"] for p in ages["properties"] if p["id"] == "thresholds" for s in p["value"]["steps"]]
    assert limits == [None, 21, 30], "yellow from three weeks, red from a month"
    assert "autopilot_quarantine_tests" in by_title["Quarantined tests, by suite"]["targets"][0]["expr"]
    count = by_title["Tests quarantined"]["targets"][0]["expr"]
    # The cases of this expression (a healthy empty list is 0; an invalid list and missing metrics are no data) are
    # evaluated by promtool in alert-rules.test.yml, on exactly this text: the two must not drift apart.
    tested = {
        t["expr"]
        for group in yaml.safe_load((Path(__file__).parent / "alert-rules.test.yml").read_text())["tests"]
        for t in group.get("promql_expr_test", [])
    }
    assert count in tested, "the panel's expression is the one the promtool test evaluates"


def test_the_forced_merges_table_links_each_pull_request_and_says_when_who_and_what_was_missing() -> None:
    forced = {p["title"]: p for p in panels()}["Forced merges, last 30 days"]
    rename = forced["transformations"][0]["options"]["renameByName"]
    assert rename == {"Value": "Merged", "pr": "Pull request", "repo": "Repository", "by": "Merged by",
                      "missing": "Checks missing"}  # fmt: skip
    overrides = {o["matcher"]["options"]: {p["id"]: p["value"] for p in o["properties"]} for o in forced["fieldConfig"]["overrides"]}
    link = overrides["Pull request"]["links"][0]
    assert link["url"] == "https://github.com/${__data.fields.Repository}/pull/${__value.raw}" and link["targetBlank"]
    assert "Repository" in rename.values(), "the link is built from the column the table shows"
    assert overrides["Merged"]["unit"] == "dateTimeAsLocal", "a time a person reads, not epoch milliseconds"
    assert forced["options"]["sortBy"] == [{"displayName": "Merged", "desc": True}], "the latest first"


def test_the_merges_are_shown_against_what_the_gate_said() -> None:
    panel = {p["title"]: p for p in panels()}["Merges against the gate, last 30 days"]
    expr = panel["targets"][0]["expr"]
    assert "by (repo, verdict, gate)" in expr and 'window="30d"' in expr, "the parity evidence, per verdict and gate"
    assert panel["type"] == "table" and panel["targets"][0].get("instant")
    rename = panel["transformations"][0]["options"]["renameByName"]
    assert rename["gate"] == "Gate said" and rename["verdict"] == "How merged"


def test_the_cost_row_is_a_stated_estimate_and_its_items_add_up_to_the_total() -> None:
    by_title = {p["title"]: p for p in panels()}
    month = by_title["Estimated per month"]
    assert "estimate" in month["description"].lower() and "Cost Explorer" in month["description"], "not a bill"
    total = float(re.fullmatch(r"vector\(([0-9.]+)\)", month["targets"][0]["expr"]).group(1))  # type: ignore[union-attr]
    items = by_title["Estimated cost per month, by item"]["targets"]
    matched = [COST_QUERY.fullmatch(t["expr"]) for t in items]
    assert len(items) == 7 and all(m and m["amount"] for m in matched), "seven items, each exactly an item expression"
    values = [float(m["amount"]) for m in matched if m]
    assert abs(sum(values) - total) < 0.06, f"the items add up to {sum(values)}, the total says {total}"
    day = by_title["Estimated per day"]["targets"][0]["expr"]
    assert f"vector({total:g} / 30.4)" == day, "the day is the month over 30.4 days"
    for panel in (month, by_title["Estimated per day"], by_title["Estimated cost per month, by item"]):
        assert panel["fieldConfig"]["defaults"]["unit"] == "currencyUSD", panel["title"]
    assert "About the estimate" in by_title and "list prices" in by_title["About the estimate"]["options"]["content"]


def test_the_cost_row_shows_the_real_figures_the_service_reads_both_before_the_plan_credit_and_amortized() -> None:
    by_title = {p["title"]: p for p in panels()}
    amortized = by_title["Month to date (amortized)"]["targets"][0]["expr"]
    before = by_title["Month to date (before plan credit)"]["targets"][0]["expr"]
    assert amortized == 'sum(autopilot_cost_usd{kind="amortized",window="month"})'
    assert before == 'sum(autopilot_cost_usd{kind="unblended",window="month"})', "before the credit, which has no tag"
    assert "not the invoice" in by_title["Month to date (before plan credit)"]["description"], "never called the invoice"
    assert by_title["Yesterday (amortized)"]["targets"][0]["expr"] == 'sum(autopilot_cost_usd{kind="amortized",window="yesterday"})'
    services = by_title["Month to date, by AWS service (amortized)"]
    assert "by (service)" in services["targets"][0]["expr"] and 'kind="amortized"' in services["targets"][0]["expr"]
    assert services["type"] == "bargauge" and services["targets"][0].get("instant")
    for title in ("Month to date (amortized)", "Month to date (before plan credit)", "Yesterday (amortized)"):
        assert by_title[title]["fieldConfig"]["defaults"]["unit"] == "currencyUSD", title
        assert by_title[title]["targets"][0].get("instant"), f"{title}: a number of now, not a range"


def test_a_cost_that_has_not_been_read_for_a_day_and_a_half_turns_red_and_before_the_first_read_says_no_data() -> None:
    last = {p["title"]: p for p in panels()}["Cost last read"]
    expr = last["targets"][0]["expr"]
    assert "autopilot_cost_updated_timestamp_seconds > 0" in expr, "0 means never read: no data, not 'it was read in 1970'"
    steps_ = {step["color"]: step["value"] for step in last["fieldConfig"]["defaults"]["thresholds"]["steps"]}
    assert steps_["yellow"] == 129600 and steps_["red"] == 259200, "it is read twice a day: 36 h late is a miss"
    assert last["fieldConfig"]["defaults"]["unit"] == "s"


def test_every_threshold_step_has_a_colour_that_is_a_name_not_a_list() -> None:
    """The base step was once written as a list: Grafana ignores such a colour and paints the tile grey."""
    for panel in panels():
        steps_ = panel.get("fieldConfig", {}).get("defaults", {}).get("thresholds", {}).get("steps", [])
        for step in steps_:
            assert isinstance(step["color"], str) and step["color"], f"{panel['title']}: {step}"
        if steps_:
            assert steps_[0]["value"] is None, f"{panel['title']}: the base step has no value"


def test_the_events_table_follows_the_time_range_selected_at_the_top_not_a_fixed_hour() -> None:
    panel = {p["title"]: p for p in panels()}["Events by kind, in the selected time range"]
    expr = panel["targets"][0]["expr"]
    assert "increase(autopilot_events_total[$__range])" in expr, "the range of the dashboard, whatever it is"
    assert "[1h]" not in expr and "last hour" not in panel["title"].lower() + panel["description"].lower()
    assert panel["targets"][0].get("instant") and panel["type"] == "table", "one count per kind for the whole range"
    description = panel["description"]
    assert "up to now" not in description, "a range can end in the past"
    assert "selected end time" in description and "2 minutes" in description
    assert "estimates at any range" in description, "increase() extrapolates: the counts are never exact"
    assert "30 days" in description and "only since it started scraping" in description, "what Prometheus holds"
    assert len(panel["targets"]) == 1, "one query, one frame: the columns keep their names"
    assert f" or label_replace({RANGE_NOTE}" in expr or RANGE_NOTE in expr, "a row that says so while the range is short"
    assert panel["transformations"][0]["id"] == "organize"


# every kind of event the service can emit (osac-ci service/): a row of the events table must say what it means
EVENT_KINDS = {
    "queued", "ignored", "duplicate", "refused", "found", "plan", "applied", "entry-plan", "entry-applied", "held",
    "swept", "error", "comment-error", "history-error", "flakes-error", "observe-error", "merge-error", "cost-error",
    "replay-error", "replayed", "relay", "merge", "merges-rejudged", "request", "pr-event", "cost", "started",
    "stopped", "history-loaded", "history-pruned",
}  # fmt: skip


def test_every_row_of_the_events_table_has_a_hover_text_that_says_what_the_event_means() -> None:
    panel = {p["title"]: p for p in panels()}["Events by kind, in the selected time range"]
    expr = panel["targets"][0]["expr"]
    for kind in sorted(EVENT_KINDS):
        found = re.search(r'label_replace\(.*?, "meaning", "([^"]+)", "kind", "' + re.escape(kind) + r'"\)', expr)
        assert found, f"{kind} has no meaning in the query"
        text = found.group(1)
        assert 15 < len(text) <= 260, f"{kind}: a sentence, short enough for a tooltip"
        assert text.endswith("."), f"{kind}: a sentence"
    assert expr.count('"meaning", "') >= len(EVENT_KINDS) + 2, "every kind, the short-range line and the fallback"
    assert 'label_replace(' in expr and expr.endswith('"meaning", "No description of this event yet.", "meaning", "")'), (
        "a kind the dashboard does not know yet still gets a tooltip, not an empty box"
    )


def test_the_events_column_shows_its_meaning_as_a_tooltip_and_the_meaning_is_not_a_column() -> None:
    """Grafana 13: the option 'Tooltip from field' is custom.tooltip.field (a field name), and 'Hide in table' is
    custom.hideFrom.viz (a boolean); other shapes are ignored and the column shows up instead."""
    panel = {p["title"]: p for p in panels()}["Events by kind, in the selected time range"]
    props = {o["matcher"]["options"]: {p["id"]: p["value"] for p in o["properties"]} for o in panel["fieldConfig"]["overrides"]}
    assert props["Event"]["custom.tooltip.field"] == "meaning"
    assert props["meaning"]["custom.hideFrom.viz"] is True
    assert panel["fieldConfig"]["defaults"]["custom"]["cellOptions"]["type"] == "auto", "tooltips need the auto cell type"
    assert "meaning" not in panel["transformations"][0]["options"]["renameByName"], "the field keeps its name"


def test_no_hover_text_can_break_the_promql_string_that_carries_it() -> None:
    panel = {p["title"]: p for p in panels()}["Events by kind, in the selected time range"]
    expr = panel["targets"][0]["expr"]
    texts = re.findall(r'"meaning", "([^"]*)"', expr)
    assert len(texts) >= len(EVENT_KINDS) and all("\\" not in t and "\n" not in t for t in texts)
    assert expr.count("(") == expr.count(")"), "balanced"


def test_no_text_panel_shows_a_backslash_n_where_it_means_a_line_break() -> None:
    """A doubled escape once put a literal backslash-n between the paragraphs of a note."""
    for panel in DASHBOARD["panels"]:
        content = (panel.get("options") or {}).get("content")
        if content:
            assert "\\n" not in content, f"{panel['title']} shows a backslash-n"


def test_each_chart_has_one_axis_and_a_series_has_the_same_colour_everywhere() -> None:
    colours: dict[str, str] = {}
    for panel in panels():
        if panel["type"] != "timeseries":
            continue
        assert "unit" in panel["fieldConfig"]["defaults"], panel["title"]
        for override in panel["fieldConfig"]["overrides"]:
            assert not any(p["id"] == "custom.axisPlacement" for p in override["properties"]), "no second axis"
            name = override["matcher"]["options"]
            fixed = next(p["value"]["fixedColor"] for p in override["properties"] if p["id"] == "color")
            assert colours.setdefault(name, fixed) == fixed, f"{name} changes colour between charts"


def test_the_limits_that_matter_are_drawn_on_the_charts_that_have_them() -> None:
    by_title = {p["title"]: p for p in panels()}
    waits = by_title["Waits"]["fieldConfig"]["defaults"]
    assert waits["custom"]["thresholdsStyle"]["mode"] == "line" and waits["thresholds"]["steps"][-1]["value"] == 300
    assert waits["custom"]["axisSoftMax"] > 300, "the 5 minute line is inside the chart"
    budget = by_title["API budget left"]["fieldConfig"]["defaults"]
    assert budget["thresholds"]["steps"][-1]["value"] == 1000, "the reserve of the service"


# the second page: what the task has and uses


def resource_panels() -> list[dict]:
    return [p for p in RESOURCES["panels"] if p["type"] != "row"]


def test_the_resources_page_has_a_stable_identity_and_leads_back() -> None:
    assert RESOURCES["uid"] == "osac-autopilot-resources" and RESOURCES["title"] == "Autopilot — Resources"
    assert {"osac", "ci", "autopilot"} <= set(RESOURCES["tags"])
    assert RESOURCES["schemaVersion"] == 39 and RESOURCES["refresh"] == "30s"
    assert [link["url"] for link in RESOURCES["links"]] == [f"/d/{DASHBOARD['uid']}"]


def test_the_resources_panels_read_only_what_the_service_has_and_cover_nothing() -> None:
    ids = [p["id"] for p in RESOURCES["panels"]]
    assert len(ids) == len(set(ids))
    boxes = [(p["gridPos"], p["title"]) for p in resource_panels()]
    for i, (a, title_a) in enumerate(boxes):
        assert a["x"] + a["w"] <= 24, title_a
        for b, title_b in boxes[i + 1 :]:
            assert not covers(a, b), f"{title_a} covers {title_b}"
    for panel in resource_panels():
        if panel["type"] == "text":
            continue
        assert panel["datasource"] == PROMETHEUS and panel.get("description"), panel["title"]
        for target in panel["targets"]:
            names = set(re.findall(r"\b(autopilot_[a-z_]+)\b", target["expr"]))
            assert names and names <= METRICS, f"{panel['title']}: {names - METRICS}"


def test_every_use_is_shown_against_what_there_is() -> None:
    """Used alone says nothing: each of memory, CPU and cache is read beside its limit."""
    by_title = {p["title"]: [t["expr"] for t in p["targets"]] for p in resource_panels() if p["type"] != "text"}
    for title, limit in (
        ("Memory", "autopilot_task_memory_limit_bytes"),
        ("CPU", "autopilot_task_cpu_limit_vcpus"),
        ("Cache of GitHub's answers", "autopilot_cache_limit_bytes"),
        ("Memory used", "autopilot_task_memory_limit_bytes"),
        ("CPU used", "autopilot_task_cpu_limit_vcpus"),
        ("Cache used", "autopilot_cache_limit_bytes"),
    ):
        assert any(limit in expr for expr in by_title[title]), title
