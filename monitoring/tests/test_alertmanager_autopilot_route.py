"""The Autopilot alerts notify nobody until the service is released, and no other alert is affected."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

CONFIG = Path(__file__).resolve().parents[1] / "config"
ALERTMANAGER = yaml.safe_load((CONFIG / "alertmanager.yml").read_text())
RULES = yaml.safe_load((CONFIG / "alert-rules.yml").read_text())


def alert_names() -> list[str]:
    return [rule["alert"] for group in RULES["groups"] for rule in group["rules"] if "alert" in rule]


def route_of(alertname: str, severity: str) -> str:
    """The receiver the first matching route of Alertmanager picks, as Alertmanager does it."""
    for route in ALERTMANAGER["route"]["routes"]:
        exact: dict[str, str] = route.get("match", {})
        regex: dict[str, str] = route.get("match_re", {})
        labels: dict[str, Any] = {"alertname": alertname, "severity": severity}
        if all(labels.get(k) == v for k, v in exact.items()) and all(
            re.fullmatch(v, str(labels.get(k, ""))) for k, v in regex.items()
        ):
            return route["receiver"]
    return ALERTMANAGER["route"]["receiver"]


def test_every_autopilot_alert_goes_to_the_receiver_that_notifies_nobody() -> None:
    autopilot = [name for name in alert_names() if name.startswith("Autopilot")]
    assert len(autopilot) == 7 and "AutopilotQuarantineListBroken" in autopilot
    receivers = {r["name"]: r for r in ALERTMANAGER["receivers"]}
    for name in autopilot:
        for severity in ("critical", "warning"):
            receiver = route_of(name, severity)
            assert receiver == "autopilot-silent", f"{name} ({severity}) would notify {receiver}"
    assert set(receivers["autopilot-silent"]) == {"name"}, "that receiver sends nothing"


def test_every_ci_observe_self_alert_notifies_nobody() -> None:
    """The monitoring stack's own health shows on its dashboards and never
    pages the CI channel, whatever its severity."""
    self_alerts = [name for name in alert_names() if name.startswith("CiObserve")]
    assert "CiObserveCoverageProofStale" in self_alerts and "CiObserveHourlyStoreStale" in self_alerts
    receivers = {r["name"]: r for r in ALERTMANAGER["receivers"]}
    for name in self_alerts:
        for severity in ("critical", "warning"):
            receiver = route_of(name, severity)
            assert receiver == "ci-observe-silent", f"{name} ({severity}) would notify {receiver}"
    assert set(receivers["ci-observe-silent"]) == {"name"}, "that receiver sends nothing"


def test_the_other_alerts_still_go_where_their_severity_sends_them() -> None:
    assert route_of("RunnerDown", "critical") == "slack-critical"
    assert route_of("RunnerDown", "warning") == "slack-warnings"
    assert route_of("RunnerDown", "") == "slack-warnings", "the default receiver"
    others = [name for name in alert_names() if not name.startswith(("Autopilot", "CiObserve"))]
    assert others, "there are other alerts"
