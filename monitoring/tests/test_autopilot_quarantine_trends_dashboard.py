"""Structural tests for the Autopilot quarantine trends dashboard.

`autopilot-quarantine-trends.json` reads /api/ci-observe/quarantine of the workflow exporter (ci_observe_quarantine.py)
through the Infinity data source. A renamed field of the API breaks a panel without failing anything else, so every root
selector and column of every query is checked against the fields the module really serves.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

DASHBOARD = json.loads(
    (Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards" / "autopilot-quarantine-trends.json").read_text()
)
INFINITY = {"type": "yesoreyeram-infinity-datasource", "uid": "workflow-api"}
SUMMARY_FIELDS = {"tests", "ready", "failing", "few_runs", "no_data", "untracked"}


def panels() -> dict[str, dict]:
    return {p["title"]: p for p in DASHBOARD["panels"]}


def test_the_dashboard_has_a_stable_identity_and_leads_to_its_neighbours() -> None:
    assert DASHBOARD["uid"] == "osac-autopilot-quarantine-trends" and DASHBOARD["title"] == "Autopilot — Quarantine trends"
    assert [link["url"] for link in DASHBOARD["links"]] == ["/d/osac-autopilot-quarantine", "/d/osac-autopilot"]
    assert {"osac", "ci", "autopilot", "quarantine"} <= set(DASHBOARD["tags"]) and DASHBOARD["schemaVersion"] == 39
    assert DASHBOARD["time"]["from"] == "now-30d", "the runs are kept for 30 days"


def test_every_query_asks_the_quarantine_api_for_fields_it_serves(quarantine) -> None:
    for title, panel in panels().items():
        if panel["type"] == "text":
            continue
        assert panel["datasource"] == INFINITY and panel.get("description"), title
        for target in panel["targets"]:
            assert target["datasource"] == INFINITY and target["format"] == "table", title
            assert target["url"].startswith("http://127.0.0.1:9103/api/ci-observe/quarantine?"), title
            assert target["root_selector"] in ("summary", "entries", "note_rows"), title
            served = {"summary": SUMMARY_FIELDS, "entries": set(quarantine.FIELDS), "note_rows": {"note"}}[target["root_selector"]]
            for column in target["columns"]:
                assert column["selector"] in served, f"{title}: {column['selector']} is not served"


def test_the_variables_default_to_the_rule_the_api_defaults_to(quarantine) -> None:
    variables = {v["name"]: v for v in DASHBOARD["templating"]["list"]}
    assert set(variables) == {"min_runs", "quiet_days"}
    assert variables["min_runs"]["query"] == str(quarantine.DEFAULT_MIN_RUNS)
    assert variables["quiet_days"]["current"]["value"] == str(quarantine.DEFAULT_QUIET_DAYS)
    assert {o["value"] for o in variables["quiet_days"]["options"]} == {"7", "14", "30"} and quarantine.MAX_DAYS == 30
    for panel in DASHBOARD["panels"]:
        for target in panel.get("targets", []):
            assert "min_runs=${min_runs}" in target["url"] and "quiet_days=${quiet_days}" in target["url"]


def test_every_verdict_the_api_gives_has_a_word_and_a_colour(quarantine) -> None:
    overrides = {o["matcher"]["options"]: o for o in panels()["Quarantined tests: can they leave the list?"]["fieldConfig"]["overrides"]}
    options = next(p["value"] for p in overrides["Verdict"]["properties"] if p["id"] == "mappings")[0]["options"]
    assert set(options) == set(quarantine.VERDICTS)
    assert options["ready"]["color"] == "green" and options["failing"]["color"] == "red"
    assert all(v["text"] for v in options.values())


def test_the_pass_rate_columns_turn_red_below_ninety_and_green_from_ninety_nine() -> None:
    table = panels()["Quarantined tests: can they leave the list?"]
    overrides = {o["matcher"]["options"]: o for o in table["fieldConfig"]["overrides"]}
    for name in ("Pass 3 d", "Pass 7 d", "Pass 14 d", "Pass 30 d"):
        steps = next(p["value"] for p in overrides[name]["properties"] if p["id"] == "thresholds")["steps"]
        assert [s["value"] for s in steps] == [None, 90, 99] and steps[0]["color"] == "red" and steps[-1]["color"] == "green"
    columns = {c["text"] for c in table["targets"][0]["columns"]}
    assert {"Pass 3 d", "Runs 3 d", "Pass 7 d", "Pass 14 d", "Pass 30 d", "Runs not counted", "Last failure", "Verdict", "Why"} <= columns
    # the counts of the windows the quiet days variable offers (7, 14 and 30), as columns that can be sorted and filtered
    assert {"Runs 7 d", "Failures 7 d", "Runs 14 d", "Failures 14 d"} <= columns


def test_the_help_text_names_the_rule_and_where_the_other_view_is() -> None:
    text = panels()["How to read this page"]["options"]["content"]
    assert re.search(r"at least \*Minimum runs\* runs", text) and "Quiet days" in text and "go-unit" in text
    assert "Autopilot — Quarantined tests" in text


def test_what_the_service_says_about_the_data_is_on_the_page() -> None:
    notes = panels()["Notes about this data"]
    (target,) = notes["targets"]
    assert target["root_selector"] == "note_rows" and [c["selector"] for c in target["columns"]] == ["note"]
    assert notes["type"] == "table" and "last good one" in notes["description"]


def test_a_ticket_opens_in_jira() -> None:
    table = panels()["Quarantined tests: can they leave the list?"]
    overrides = {o["matcher"]["options"]: {p["id"]: p["value"] for p in o["properties"]} for o in table["fieldConfig"]["overrides"]}
    (link,) = overrides["Ticket"]["links"]
    assert link["url"] == "https://redhat.atlassian.net/browse/${__value.raw}" and link["targetBlank"]
    assert "Ticket" in {c["text"] for c in table["targets"][0]["columns"]}, "the column the override names"
