"""Generic structure checks every Grafana dashboard shares.

One parameterized test per rule instead of a copy per page: identity,
unique panel ids, no panel covering another, and no template token a
dashboard cannot resolve. The ci-observe pages' queries and links are
checked against the real API by test_ci_observe_dashboard_contract.py;
this file only holds the rules that apply to every dashboard.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

DASHBOARDS = Path(__file__).resolve().parents[1] / "config" / "grafana" / "dashboards"


def documents():
    return {path.name: json.loads(path.read_text()) for path in sorted(DASHBOARDS.glob("*.json"))}


def walk(panels):
    for panel in panels:
        yield panel
        yield from walk(panel.get("panels") or [])


NAMES = sorted(documents())


@pytest.mark.parametrize("name", NAMES)
def test_the_identity_is_stable(name):
    document = documents()[name]
    assert document["uid"], f"{name}: no uid"
    assert document["title"], f"{name}: no title"
    assert document.get("tags"), f"{name}: every dashboard names its folder"


def test_every_uid_is_unique():
    uids = [document["uid"] for document in documents().values()]
    assert len(uids) == len(set(uids))


@pytest.mark.parametrize("name", NAMES)
def test_panel_ids_are_unique_and_no_panel_covers_another(name):
    document = documents()[name]
    panels = list(walk(document["panels"]))
    ids = [panel["id"] for panel in panels]
    assert len(ids) == len(set(ids))
    # Rows lay their children out inside the row's own box, so only the
    # top-level panels are compared against each other.
    boxes = [(panel["gridPos"], panel.get("title")) for panel in document["panels"]]
    for i, (a, title_a) in enumerate(boxes):
        assert a["x"] + a["w"] <= 24, title_a
        for b, title_b in boxes[i + 1:]:
            separate = (
                a["x"] + a["w"] <= b["x"] or b["x"] + b["w"] <= a["x"]
                or a["y"] + a["h"] <= b["y"] or b["y"] + b["h"] <= a["y"]
            )
            assert separate, f"{name}: {title_a} covers {title_b}"


@pytest.mark.parametrize("name", NAMES)
def test_no_template_token_is_left_unresolved(name):
    document = documents()[name]
    known = {variable["name"] for variable in document["templating"]["list"]}
    for text in re.findall(r"\$\{?([A-Za-z_][A-Za-z0-9_]*)", json.dumps(document)):
        assert text in known or text.startswith("__"), f"{name}: {text}"
