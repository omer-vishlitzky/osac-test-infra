"""Structural tests for the Autopilot quarantined tests dashboard.

`autopilot-quarantine.json` shows the flaky tests on the quarantine list of this repository (quarantine/quarantine.yml)
by working group, over time, from the metrics the Autopilot service (osac-ci) exposes at /metrics. Every query is
checked against the metric names the service really has, so a rename there fails here and not on a blank panel.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent
DASHBOARD = json.loads((HERE.parent / "config" / "grafana" / "dashboards" / "autopilot-quarantine.json").read_text())
PROMETHEUS = {"type": "prometheus", "uid": "prometheus"}

# What the service exposes about the list (osac-ci, service/quarantine.py `lines`).
METRICS = {
    "autopilot_quarantine_list_ok",
    "autopilot_quarantine_list_changed_timestamp_seconds",
    "autopilot_quarantine_list_read_timestamp_seconds",
    "autopilot_quarantine_group_tests",
    "autopilot_quarantine_group_oldest_age_days",
    "autopilot_quarantine_group_over_age",
    "autopilot_quarantine_entry_age_days",
}
GROUPS = {"bmaas", "vmaas", "core", "maas", "networking", "storage", "caas", "metering", "infra", "other"}


def panels() -> dict[str, dict]:
    return {p["title"]: p for p in DASHBOARD["panels"]}


def test_the_dashboard_has_a_stable_identity_and_leads_back_to_the_service_page() -> None:
    assert DASHBOARD["uid"] == "osac-autopilot-quarantine" and DASHBOARD["title"] == "Autopilot — Quarantined tests"
    assert [link["url"] for link in DASHBOARD["links"]] == ["/d/osac-autopilot"]
    assert {"osac", "ci", "autopilot", "quarantine"} <= set(DASHBOARD["tags"])
    assert DASHBOARD["schemaVersion"] == 39
    assert DASHBOARD["time"]["from"] == "now-7d", "over time: a week, the metrics are kept for 30 days"


def test_every_panel_reads_prometheus_has_a_description_and_only_known_metrics() -> None:
    for title, panel in panels().items():
        assert panel["datasource"] == PROMETHEUS and panel.get("description"), title
        for target in panel["targets"]:
            assert target["datasource"] == PROMETHEUS, title
            names = set(re.findall(r"\b(autopilot_[a-z_]+)\b", target["expr"]))
            assert names and names <= METRICS, f"{title}: {names - METRICS}"


def test_the_groups_are_chosen_with_a_variable_every_panel_but_the_status_follows() -> None:
    (variable,) = DASHBOARD["templating"]["list"]
    assert variable["name"] == "group" and variable["multi"] and variable["includeAll"]
    assert variable["definition"] == "label_values(autopilot_quarantine_group_tests, group)"
    for title, panel in panels().items():
        text = " ".join(t["expr"] for t in panel["targets"])
        if title in {"Quarantine list", "List changed"}:
            assert "$group" not in text, f"{title} is about the list, not a group"
        else:
            assert re.search(r'group=~?"\$group"', text), f"{title} follows the chosen groups"


def test_the_time_chart_and_the_table_say_what_each_group_has() -> None:
    by_title = panels()
    chart = by_title["Quarantined tests over time"]
    assert chart["type"] == "timeseries" and "autopilot_quarantine_group_tests" in chart["targets"][0]["expr"]
    table = by_title["Now, by working group"]
    assert table["type"] == "table" and all(t.get("instant") and t["format"] == "table" for t in table["targets"])
    assert [t["expr"].split("{")[0] for t in table["targets"]] == [
        "autopilot_quarantine_group_tests",
        "autopilot_quarantine_group_oldest_age_days",
        "autopilot_quarantine_group_over_age",
    ]
    ids = [t["id"] for t in table["transformations"]]
    assert ids == ["organize", "merge", "organize"], "the fields that differ between the queries go before the merge"
    assert {"__name__", "Time"} <= set(table["transformations"][0]["options"]["excludeByName"])
    rename = table["transformations"][-1]["options"]["renameByName"]
    assert rename == {"group": "Working group", "Value #A": "Tests", "Value #B": "Oldest (days)", "Value #C": "Over the limit"}
    detail = by_title["Quarantined tests"]
    assert detail["targets"][0]["expr"].startswith("autopilot_quarantine_entry_age_days{")
    assert [t["id"] for t in detail["transformations"]] == ["organize"]
    assert detail["transformations"][0]["options"]["renameByName"]["group"] == "Working group"


def test_the_time_chart_has_a_line_for_each_group_in_the_colour_the_group_keeps() -> None:
    chart = panels()["Quarantined tests over time"]
    (target,) = chart["targets"]
    assert target["expr"].startswith("sum by (group) (autopilot_quarantine_group_tests{") and target["legendFormat"] == "{{group}}"
    colours = {
        o["matcher"]["options"]: next(p["value"]["fixedColor"] for p in o["properties"] if p["id"] == "color")
        for o in chart["fieldConfig"]["overrides"]
    }
    assert set(colours) == GROUPS, "a colour for every group the service counts, other too"
    assert len(set(colours.values())) == len(GROUPS), "no two groups share a colour"
    assert chart["options"]["legend"]["displayMode"] == "table" and "lastNotNull" in chart["options"]["legend"]["calcs"]
    assert chart["options"]["legend"]["showLegend"] is True


def test_a_ticket_opens_in_jira_and_a_row_is_coloured_by_how_long_it_has_been_quarantined() -> None:
    table = panels()["Quarantined tests"]
    overrides = {o["matcher"]["options"]: {p["id"]: p["value"] for p in o["properties"]} for o in table["fieldConfig"]["overrides"]}
    (link,) = overrides["Ticket"]["links"]
    assert link["url"] == "https://redhat.atlassian.net/browse/${__value.raw}" and link["targetBlank"]
    assert "Ticket" in table["transformations"][0]["options"]["renameByName"].values(), "the column the override names"
    age = overrides["Days quarantined"]
    assert age["custom.cellOptions"] == {"type": "color-background", "mode": "basic", "applyToRow": True}
    steps = age["thresholds"]["steps"]
    assert [(s["color"], s["value"]) for s in steps] == [("green", None), ("yellow", 3), ("red", 6)], (
        "yellow once it is more than 2 days old, red once it is more than 5 (an age is whole days)"
    )
    assert "more than 2 days" in table["description"] and "more than 5 days" in table["description"]


def test_the_other_ages_on_the_page_keep_their_own_longer_thresholds() -> None:
    for title in ("Oldest entry",):
        steps = panels()[title]["fieldConfig"]["defaults"]["thresholds"]["steps"]
        assert [(s["color"], s["value"]) for s in steps] == [("green", None), ("orange", 21), ("red", 30)], title
    table = panels()["Now, by working group"]
    oldest = next(o for o in table["fieldConfig"]["overrides"] if o["matcher"]["options"] == "Oldest (days)")
    steps = next(p["value"] for p in oldest["properties"] if p["id"] == "thresholds")["steps"]
    assert [(s["color"], s["value"]) for s in steps] == [("green", None), ("orange", 21), ("red", 30)]
    assert json.dumps(DASHBOARD).count('"yellow"') == 1, "yellow is the matrix's alone"


def test_each_group_has_a_chart_of_its_own_in_one_colour_and_a_taller_axis_only_when_it_needs_one() -> None:
    """Ten groups are too many colours to tell apart, so the groups are small charts that are all alike, repeated for
    each chosen group, and no group needs a colour. The axis starts at 0 and is at least 4 tests high (a soft maximum):
    a group with more tests gets a taller axis of its own and nothing is clipped. Panels of a repeat cannot share one
    axis, so the description says that heights above 4 are not comparable."""
    chart = panels()["$group"]
    assert chart["repeat"] == "group" and chart["repeatDirection"] == "h" and chart["maxPerRow"] == 4
    assert 'group="$group"' in chart["targets"][0]["expr"]
    custom = chart["fieldConfig"]["defaults"]["custom"]
    assert custom["axisSoftMin"] == 0 and custom["axisSoftMax"] == 4, "alike up to 4 tests"
    assert "max" not in chart["fieldConfig"]["defaults"], "a hard maximum would clip a group with more tests"
    description = chart["description"]
    assert "more than 4" in description and "axis of its own" in description, "it says where the heights differ"
    assert "same scale" not in description
    assert chart["fieldConfig"]["defaults"]["color"] == {"mode": "fixed", "fixedColor": "blue"}
    assert chart["options"]["legend"]["showLegend"] is False


def test_a_count_is_shown_only_once_the_list_was_read() -> None:
    """The service exports every group at 0 from its start, before it has read the list; that zero is not a count. The
    guard is exactly the one promtool evaluates in alert-rules.test.yml."""
    tested = {
        t["expr"]
        for group in yaml.safe_load((HERE / "alert-rules.test.yml").read_text())["tests"]
        for t in group.get("promql_expr_test", [])
    }
    count = panels()["Tests quarantined"]["targets"][0]["expr"]
    assert count.replace("$group", ".+") in tested, "the stat's expression is the one the promtool test evaluates"
    for title in ("Quarantined tests over time", "Now, by working group", "$group", "Over the age limit", "Oldest entry"):
        for target in panels()[title]["targets"]:
            assert "autopilot_quarantine_list_read_timestamp_seconds) > 0" in target["expr"], title


def test_the_age_colours_match_the_service_page_and_the_status_stat_says_a_word() -> None:
    by_title = panels()
    texts = {k: v["text"] for k, v in by_title["Quarantine list"]["fieldConfig"]["defaults"]["mappings"][0]["options"].items()}
    assert texts == {"0": "Problem", "1": "OK"}
    over = by_title["Over the age limit"]["fieldConfig"]["defaults"]["thresholds"]["steps"]
    assert over[-1] == {"color": "red", "value": 1}
    oldest = [s["value"] for s in by_title["Oldest entry"]["fieldConfig"]["defaults"]["thresholds"]["steps"]]
    assert oldest == [None, 21, 30], "yellow from three weeks, red from a month, as on the service page"


def test_the_description_names_the_groups_the_service_counts() -> None:
    text = panels()["Now, by working group"]["description"]
    assert all(name in text for name in GROUPS - {"other"}) and "wg-connectivity" in text and "other" in text
