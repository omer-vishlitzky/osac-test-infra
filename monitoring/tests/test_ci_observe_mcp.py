"""The ci-observe MCP server (ci_observe_mcp.py): typed questions over the
exporter API, answered with rows, the exact API URL, a Grafana URL and the
about row -- and a plain reason when the question is not answerable. Plus
the GitHub-OAuth gate that admits anyone with a Grafana user and nobody
else."""

from __future__ import annotations

import importlib.util
import json
import math
import re
import socket
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def load(name):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


mcp = load("ci_observe_mcp")


class FakeWeb:
    """Routes requests.get by URL, the way the exporter tests fake GitHub."""

    def __init__(self):
        self.routes: dict[str, object] = {}
        self.calls: list[str] = []

    def add(self, url, payload, status=200):
        self.routes[url] = (status, payload)

    def get(self, url, **kwargs):
        self.calls.append(url)
        route = self.routes.get(url)
        if route is None:
            return FakeStatus(404, {"message": "not routed"})

        class Answer:
            def __init__(self, status, payload):
                self.status_code = status
                self.ok = 200 <= status < 300
                self._payload = payload

            def json(self):
                return self._payload

        return Answer(*route)


class FakeStatus:
    def __init__(self, status, payload):
        self.status_code = status
        self.ok = 200 <= status < 300
        self._payload = payload

    def json(self):
        return self._payload


def grafana_user(login, role="Viewer", disabled=False, labels=("GitHub",)):
    """One /api/org/users entry, the fields Grafana 13 answers with."""
    return {"login": login, "role": role, "isDisabled": disabled, "authLabels": list(labels)}


@pytest.fixture
def web(monkeypatch):
    fake = FakeWeb()
    monkeypatch.setattr(mcp.requests, "get", fake.get)
    return fake


@pytest.fixture
def config():
    return mcp.Config(
        bind="127.0.0.1", port=0, exporter_url="http://exporter", grafana_url="https://grafana",
        grafana_api_url="https://grafana", external_url="https://outside",
        github_client_id="cid", github_client_secret="secret",
        grafana_service_token="token", service_token="service-secret-0123456789abcdefXYZ",
        session_secret="session-secret", github_api_url="https://gh",
        grafana_verify_tls=False,
    )


def rpc(config, payload, now=1000000.0):
    return mcp.handle_rpc(config, payload, now)


def tool_call(config, name, arguments):
    return mcp.call_tool(config, name, arguments)


# -- configuration ------------------------------------------------------------------


def test_a_missing_configuration_lists_every_absent_variable(monkeypatch):
    for name in mcp.Config.REQUIRED:
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(SystemExit) as stopped:
        mcp.Config.from_env()
    message = str(stopped.value)
    for name in mcp.Config.REQUIRED:
        assert name in message
    assert "refuses to start" in message


def test_a_complete_configuration_builds(monkeypatch):
    values = {
        "MCP_GITHUB_CLIENT_ID": "cid", "MCP_GITHUB_CLIENT_SECRET": "secret",
        "MCP_GRAFANA_URL": "https://grafana", "MCP_GRAFANA_SERVICE_TOKEN": "token",
        "MCP_SESSION_SECRET": "session-secret", "MCP_EXTERNAL_URL": "https://outside/mcp",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    config = mcp.Config.from_env()
    assert config.port == 9105
    assert config.exporter_url == "http://127.0.0.1:9103"
    assert config.service_token == ""


def test_a_short_service_token_refuses_to_start(monkeypatch):
    values = {
        "MCP_GITHUB_CLIENT_ID": "cid", "MCP_GITHUB_CLIENT_SECRET": "secret",
        "MCP_GRAFANA_URL": "https://grafana", "MCP_GRAFANA_SERVICE_TOKEN": "token",
        "MCP_SESSION_SECRET": "session-secret", "MCP_EXTERNAL_URL": "https://outside/mcp",
        "MCP_SERVICE_TOKEN": "too-short",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(SystemExit, match="at least 32 characters"):
        mcp.Config.from_env()


# -- the signed tokens ---------------------------------------------------------------


def test_a_token_round_trips_and_expires():
    token = mcp.mint_token("secret", "dev", now=1000.0)
    assert mcp.read_token("secret", token, now=1000.0 + 1) == "dev"
    assert mcp.read_token("secret", token, now=1000.0 + mcp.TOKEN_SECONDS + 1) is None


def test_a_forged_token_is_refused():
    token = mcp.mint_token("secret", "dev", now=1000.0)
    assert mcp.read_token("other-secret", token, now=1000.0) is None
    assert mcp.read_token("secret", token[:-1] + ("0" if token[-1] != "0" else "1"), now=1000.0) is None
    assert mcp.read_token("secret", "not-a-token", now=1000.0) is None


# -- the JSON-RPC surface ------------------------------------------------------------


def test_initialize_negotiates_the_protocol_and_names_the_server(config):
    status, answer = rpc(config, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                                  "params": {"protocolVersion": "2025-03-26"}})
    assert status == HTTPStatus.OK
    assert answer["result"]["protocolVersion"] == "2025-03-26"
    assert answer["result"]["serverInfo"]["name"] == "ci-observe"


def test_initialize_answers_an_unknown_version_with_ours(config):
    _, answer = rpc(config, {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                             "params": {"protocolVersion": "1999-01-01"}})
    assert answer["result"]["protocolVersion"] == "2025-06-18"


def test_tools_list_names_every_tool_with_its_required_parameters(config):
    _, answer = rpc(config, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    tools = {tool["name"]: tool for tool in answer["result"]["tools"]}
    assert set(tools) == {
        "suite_health", "failing_tests", "flaky_tests", "failure_causes", "failure_hosts",
        "failure_signatures", "time_to_result", "slowest_tests", "time_phases", "waits", "test_history",
        "run_failed_tests", "list_runs", "pull_request_stats", "pull_requests", "pull_request_detail",
        "runner_status", "runner_health", "ci_queue", "alerts_history",
        "root_causes", "same_root_cause",
    }
    # Every population dimension is required with no default: the agent
    # must ask which suite, trigger, repository and window it means.
    assert tools["suite_health"]["inputSchema"]["required"] == ["suite", "trigger", "repo", "days"]
    assert tools["suite_health"]["inputSchema"]["properties"]["suite"]["enum"] == list(mcp.SUITES)
    assert tools["suite_health"]["inputSchema"]["properties"]["trigger"]["enum"] == list(mcp.TRIGGERS)
    # failure_hosts takes the same population as failure_causes: which
    # suite, trigger, repository and window the question is about.
    assert tools["failure_hosts"]["inputSchema"]["required"] == ["suite", "trigger", "repo", "days"]
    # The fingerprint registry questions: root_causes defaults to the whole
    # fleet -- "what is failing and since when" spans suites -- and narrows
    # with rc_id; same_root_cause needs only its two sides, a run number or
    # a commit SHA each.
    assert tools["root_causes"]["inputSchema"]["required"] == ["days"]
    assert tools["root_causes"]["inputSchema"]["properties"]["rc_id"]["pattern"] == mcp.RC_ID_RULE
    assert tools["same_root_cause"]["inputSchema"]["required"] == ["x", "y"]
    # The fleet tools ask a snapshot question: no argument to forget means
    # none is required. The alert record asks only for its window.
    for name in ("runner_status", "runner_health", "ci_queue"):
        assert tools[name]["inputSchema"] == {"type": "object", "properties": {}, "required": []}, name
    assert tools["alerts_history"]["inputSchema"]["required"] == ["days"]

def test_the_suite_vocabulary_covers_the_integration_suites(config):
    """The four Tests-workflow integration suites are askable, and so are
    the push trigger they run under and the flake-detection campaigns
    (which only an explicit trigger picks)."""
    assert mcp.SUITES == ("vmaas", "caas", "bmaas", "it-fulfillment", "it-operator", "it-bmf", "it-caas")
    assert "push" in mcp.TRIGGERS
    assert "flake" in mcp.TRIGGERS
    _, answer = rpc(config, {"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    tools = {tool["name"]: tool for tool in answer["result"]["tools"]}
    for name in ("suite_health", "failing_tests", "test_history", "list_runs"):
        assert tools[name]["inputSchema"]["properties"]["suite"]["enum"] == list(mcp.SUITES), name


def test_a_notification_answers_nothing(config):
    status, answer = rpc(config, {"jsonrpc": "2.0", "method": "notifications/initialized"})
    assert status == HTTPStatus.ACCEPTED and answer is None


def test_an_unknown_method_is_a_json_rpc_error(config):
    with pytest.raises(mcp.JsonRpcError) as error:
        rpc(config, {"jsonrpc": "2.0", "id": 3, "method": "no/such"})
    assert error.value.code == -32601


# -- the tools -----------------------------------------------------------------------


def test_a_health_question_returns_rows_urls_and_the_about_row(config, web):
    web.add("http://exporter/api/ci-observe/health?days=7&suite=vmaas&trigger=pr&repo=osac", {
        "suites": [{"suite": "vmaas", "runs": 10, "pass_rate": 0.9}],
        "about": [{"population": "VMaaS suite runs"}],
        "window": [{"days": 7}],
        "notes": [],
    })
    answer = tool_call(config, "suite_health",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert answer["rows"] == [{"suite": "vmaas", "runs": 10, "pass_rate": 0.9}]
    assert answer["api_url"] == ("http://exporter/api/ci-observe/health"
                                 "?days=7&suite=vmaas&trigger=pr&repo=osac")
    assert answer["grafana_url"] == ("https://grafana/d/ci-observe-home/ci-observe-e28094-overview"
                                     "?var-days=7&var-suite=vmaas&var-trigger=pr&var-repo=osac")
    assert answer["about"] == {"population": "VMaaS suite runs"}
    assert answer["not_answerable"] == ""


def days_ago(days):
    return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")


def test_an_end_reaches_the_api_and_the_question(config, web):
    end = days_ago(3)
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=vmaas&trigger=pr&repo=osac"
            f"&end={end}T00%3A00%3A00Z", {"flaky": [{"test": "t"}], "about": [{}], "window": [{}], "notes": []})
    answer = tool_call(config, "flaky_tests",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7, "end": end})
    assert answer["api_url"].endswith(f"end={end}T00%3A00%3A00Z")
    assert f"ending {end}T00:00:00Z" in answer["question"]


@pytest.mark.parametrize(("end", "reason"), [
    ("2026-11-01T12:00:00+02:00", "must be a UTC date"),  # the API would answer it for a window ending now
    ("2026-11-01 12:00", "must be a UTC date"),
    ("not a date", "must be a UTC date"),
    (7, "must be a UTC date"),
])
def test_an_end_the_api_cannot_read_is_refused_before_any_call(config, web, end, reason):
    with pytest.raises(mcp.ToolError, match=reason):
        tool_call(config, "suite_health", {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7,
                                           "end": end})
    assert web.calls == []


def test_a_future_end_is_refused(config, web):
    tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
    with pytest.raises(mcp.ToolError, match="in the future"):
        tool_call(config, "suite_health", {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7,
                                           "end": tomorrow})
    assert web.calls == []


def test_a_window_ending_in_the_past_must_lie_inside_the_retention(config, web):
    # 30 days ending 70 days ago reach back 100: past the 90-day archive.
    with pytest.raises(mcp.ToolError, match="starts before the 90 days"):
        tool_call(config, "suite_health", {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 30,
                                           "end": days_ago(70)})
    # The job history keeps 30 days: 7 days ending 25 days ago reach 32.
    with pytest.raises(mcp.ToolError, match="starts before the 30 days the job history keeps"):
        tool_call(config, "list_runs", {"suite": "vmaas", "result": "failure", "repo": "osac", "days": 7,
                                        "end": days_ago(25)})
    with pytest.raises(mcp.ToolError, match="starts before the 90 days"):
        tool_call(config, "pull_requests", {"repo": "osac", "days": 30, "state": "merged", "end": days_ago(80)})
    assert web.calls == []


def test_a_failed_tests_502_is_the_reason_not_an_empty_answer(config, web):
    web.add("http://exporter/api/ci-observe/failed-tests?capture_id=vmaas-main-42-a1",
            {"error": "no osac-logs-full-install-42 artifact in osac-project/osac-ci-artifacts,"
                      " where scheduled runs keep it"}, status=502)
    answer = tool_call(config, "run_failed_tests", {"capture_id": "vmaas-main-42-a1"})
    assert answer["rows"] == []
    assert "osac-ci-artifacts" in answer["not_answerable"]
    assert "42" in answer["not_answerable"]


def test_a_run_whose_junit_lists_no_failure_says_so(config, web):
    web.add("http://exporter/api/ci-observe/failed-tests?capture_id=vmaas-main-42-a1",
            {"failed_tests": []})
    answer = tool_call(config, "run_failed_tests", {"capture_id": "vmaas-main-42-a1"})
    assert answer["not_answerable"] == ""
    assert answer["notes"] == ["the junit.xml of vmaas-main-42-a1 lists no failed test"]


def test_an_unrecorded_run_is_not_answerable(config, web):
    web.add("http://exporter/api/ci-observe/runs?days=7&repo=osac&suite=vmaas&result=failure&limit=20",
            {"runs": [], "truncated": False})
    answer = tool_call(config, "list_runs",
                       {"suite": "vmaas", "result": "failure", "repo": "osac", "days": 7})
    assert answer["not_answerable"] == "no runs match in this window"


def test_the_exporter_being_down_is_not_answerable(config, web):
    web.add("http://exporter/api/ci-observe/health?days=7&suite=vmaas&trigger=pr&repo=osac",
            {"message": "down"}, status=500)
    answer = tool_call(config, "suite_health",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert "HTTP 500" in answer["not_answerable"]


def test_rows_are_capped_at_twenty(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=vmaas&trigger=pr&repo=osac",
            {"tests": [{"test": f"t{i}"} for i in range(50)], "about": [{}], "window": [{}],
             "notes": []})
    answer = tool_call(config, "failing_tests",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert len(answer["rows"]) == mcp.MAX_ROWS == 20
    # A cut list says it is one: how many there were and that there are more.
    assert answer["rows_total"] == 50
    assert any("showing 20 of 50" in note for note in answer["notes"])


def test_a_list_that_fits_has_no_cut_note(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=vmaas&trigger=pr&repo=osac",
            {"tests": [{"test": "t"}], "about": [{}], "window": [{}], "notes": []})
    answer = tool_call(config, "failing_tests", {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert answer["rows_total"] == 1 and not any("showing" in note for note in answer["notes"])


def test_a_capped_runs_page_names_its_total_and_the_next_page(config, web):
    """The exporter pages by run id (keyset): the next page is the same
    window, older than the last run shown, so a page neither repeats nor
    skips a run and a 30-day window pages to its end. Moving end back, the
    advice before 2026-11-22, moved the window out of the job history."""
    web.add("http://exporter/api/ci-observe/runs?days=30&repo=osac&suite=vmaas&result=failure&limit=20",
            {"runs": [{"id": str(900 - i)} for i in range(20)], "truncated": True, "total": 57,
             "next_before": "881"})
    web.add("http://exporter/api/ci-observe/runs?days=30&repo=osac&suite=vmaas&result=failure&limit=20&before=881",
            {"runs": [{"id": str(880 - i)} for i in range(20)], "truncated": True, "total": 57,
             "next_before": "861"})
    first = tool_call(config, "list_runs", {"suite": "vmaas", "result": "failure", "repo": "osac", "days": 30})
    assert first["rows_total"] == 57
    assert first["next_page"] == {"before": "881"}
    assert any("20 of the 57 runs" in note and "before=881" in note for note in first["notes"])
    second = tool_call(config, "list_runs", {"suite": "vmaas", "result": "failure", "repo": "osac", "days": 30,
                                             **first["next_page"]})
    assert {row["id"] for row in first["rows"]}.isdisjoint(row["id"] for row in second["rows"])
    assert second["next_page"] == {"before": "861"}


def test_a_runs_page_can_hold_up_to_a_hundred_and_the_cursor_is_checked(config, web):
    web.add("http://exporter/api/ci-observe/runs?days=7&repo=osac&suite=vmaas&result=failure&limit=100",
            {"runs": [{"id": str(i)} for i in range(57)], "truncated": False, "total": 57, "next_before": None})
    answer = tool_call(config, "list_runs", {"suite": "vmaas", "result": "failure", "repo": "osac", "days": 7,
                                             "limit": 100})
    assert len(answer["rows"]) == 57 and "next_page" not in answer
    for bad in ("41310072671; DROP", "-1", 881, "1" * 21):
        with pytest.raises(mcp.ToolError, match="before"):
            mcp.TOOL_BY_NAME["list_runs"].handler(config, {"suite": "vmaas", "result": "failure", "repo": "osac",
                                                           "days": 7, "before": bad})
    with pytest.raises(mcp.ToolError):
        mcp.TOOL_BY_NAME["list_runs"].handler(config, {"suite": "vmaas", "result": "failure", "repo": "osac",
                                                       "days": 7, "limit": 101})


def pr_row(number, merged_days_ago=None, opened_days_ago=40, closed_days_ago=None, state="merged"):
    def moment(days):
        return (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")

    return {"number": number, "repo": "osac", "title": f"PR {number}", "state": state,
            "opened_at": moment(opened_days_ago),
            "merged_at": moment(merged_days_ago) if merged_days_ago is not None else None,
            "closed_at": moment(closed_days_ago) if closed_days_ago is not None else None}


def test_the_pull_requests_rows_carry_how_each_merged(config, web):
    """merged_via and merged_by survive the keep-list crop, with the kept
    fields' not-None discipline: what the store measured arrives."""
    rows = [{**pr_row(2, merged_days_ago=1), "merged_via": "queue", "merged_by": "osac-ci"},
            {**pr_row(3, merged_days_ago=3), "merged_via": "person", "merged_by": "human5"},
            {**pr_row(4, merged_days_ago=5), "queue_attempt_count": 9, "ejected_attempt_count": 9}]
    web.add(f"http://exporter/api/ci-observe/prs?days=7&repo=osac", {"prs": rows, "about": [{}], "notes": []})
    answer = tool_call(config, "pull_requests", {"repo": "osac", "days": 7, "state": "merged"})
    by_number = {row["number"]: row for row in answer["rows"]}
    assert by_number[2]["merged_via"] == "queue"
    assert by_number[2]["merged_by"] == "osac-ci"
    assert by_number[3]["merged_via"] == "person"
    assert by_number[3]["merged_by"] == "human5"
    # A row the store has not measured yet keeps the field out entirely,
    # rather than answering None.
    assert "merged_via" not in by_number[4]
    assert "merged_by" not in by_number[4]


def test_the_pull_requests_of_a_past_window_are_its_own(config, web, monkeypatch):
    # Window: the 7 days ending 10 days ago. #1 merged after it, #2 and #3 inside, #4 before it,
    # #5 was closed inside it (the index windows a closed one by its close).
    rows = [pr_row(1, merged_days_ago=5), pr_row(2, merged_days_ago=11), pr_row(3, merged_days_ago=16),
            pr_row(4, merged_days_ago=18), pr_row(5, closed_days_ago=12, state="closed")]
    # One fixed clock for the rows, the expected URL and the tool: UTC
    # midnight passing between them would round the fetch to another day.
    clock = datetime.now(timezone.utc)
    monkeypatch.setattr(mcp, "datetime", type("Fixed", (type(clock),), {"now": staticmethod(lambda tz=None: clock)}))
    end = (clock - timedelta(days=10)).strftime("%Y-%m-%d")
    start = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc) - timedelta(days=7)
    fetch = math.ceil((clock - start).total_seconds() / 86400)
    web.add(f"http://exporter/api/ci-observe/prs?days={fetch}&repo=osac", {"prs": rows, "about": [{}], "notes": []})
    answer = tool_call(config, "pull_requests", {"repo": "osac", "days": 7, "state": "all", "end": end})
    assert [row["number"] for row in answer["rows"]] == [2, 5, 3]
    assert answer["rows_total"] == 3
    merged = tool_call(config, "pull_requests", {"repo": "osac", "days": 7, "state": "merged", "end": end})
    assert [row["number"] for row in merged["rows"]] == [2, 3]


def test_more_than_twenty_pull_requests_page_through_the_same_window(config, web):
    """The cursor is (moment, number): ties on a moment neither repeat nor
    skip, and every page is the window asked for. Before 2026-11-22 the
    advice was end=<oldest shown>, which repeated that pull request, moved
    the window's start back by the same days, and on a tie of more than
    twenty answered the same page forever."""
    # Older than all thirty, so the 25 that share one moment span two pages.
    tied = (datetime.now(timezone.utc) - timedelta(days=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
    rows = [pr_row(number, merged_days_ago=1 + number / 10) for number in range(1, 31)]
    rows += [{**pr_row(number), "merged_at": tied} for number in range(100, 125)]
    web.add("http://exporter/api/ci-observe/prs?days=7&repo=osac", {"prs": rows, "about": [{}], "notes": []})
    seen = []
    arguments = {"repo": "osac", "days": 7, "state": "merged"}
    for _ in range(5):
        answer = tool_call(config, "pull_requests", arguments)
        assert answer["rows_total"] == 55
        seen += [row["number"] for row in answer["rows"]]
        if "next_page" not in answer:
            break
        assert any(f"before={answer['next_page']['before']}" in note for note in answer["notes"])
        arguments = {**arguments, **answer["next_page"]}
    assert seen[:20] == list(range(1, 21))  # the latest first
    assert sorted(seen) == sorted(row["number"] for row in rows), "every pull request once, no repeats"
    with pytest.raises(mcp.ToolError, match="before"):
        mcp.TOOL_BY_NAME["pull_requests"].handler(config, {**arguments, "before": "yesterday"})


def test_a_failing_tool_is_an_error_answer_not_a_reset_connection(config, monkeypatch):
    def broken(config, arguments):
        raise KeyError("boom")

    monkeypatch.setitem(mcp.TOOL_BY_NAME, "suite_health",
                        mcp.Tool("suite_health", "", {}, broken))
    status, answer = rpc(config, {"jsonrpc": "2.0", "id": 9, "method": "tools/call",
                                  "params": {"name": "suite_health", "arguments": {}}})
    assert answer["result"]["isError"] is True
    assert "failed answering" in answer["result"]["content"][0]["text"]


def test_initialize_survives_params_that_are_not_an_object(config):
    status, answer = rpc(config, {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": []})
    assert answer["result"]["protocolVersion"] == mcp.PROTOCOL_VERSIONS[0]


def test_every_population_dimension_is_required(config):
    for missing in ("suite", "trigger", "repo", "days"):
        arguments = {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7}
        arguments.pop(missing)
        with pytest.raises(mcp.ToolError, match=missing):
            tool_call(config, "suite_health", arguments)


def test_a_window_beyond_the_retention_is_refused_before_any_call(config, web):
    with pytest.raises(mcp.ToolError, match="between 1 and 90"):
        tool_call(config, "suite_health", {"suite": "vmaas", "trigger": "pr", "repo": "osac",
                                           "days": 91})
    with pytest.raises(mcp.ToolError, match="between 1 and 30"):
        tool_call(config, "list_runs", {"suite": "vmaas", "result": "failure", "repo": "osac",
                                        "days": 31})
    assert web.calls == []


def test_a_bad_capture_id_is_refused_before_any_call(config, web):
    with pytest.raises(mcp.ToolError, match="capture_id must look like"):
        tool_call(config, "run_failed_tests", {"capture_id": "not-a-capture"})
    assert web.calls == []


@pytest.mark.parametrize("capture_id", [
    "it-fulfillment-pr2530-45123456789-a1",
    "it-operator-main-45123456790-a2",
    "it-bmf-pr7-45123456791-a1",
    "it-caas-main-45123456792-a1",
])
def test_an_integration_capture_id_names_its_suite_artifact(config, capture_id):
    """The run_failed_tests capture-id pattern accepts the four integration
    suites: their bundle is named after the suite the id carries."""
    assert re.match(mcp.CAPTURE_ID_RULE, capture_id)


def test_a_suite_nobody_knows_is_still_refused(config):
    assert not re.match(mcp.CAPTURE_ID_RULE, "it-nosuchsuite-pr1-45123456789-a1")
    assert not re.match(mcp.CAPTURE_ID_RULE, "netris-pr1-45123456789-a1")


def test_an_unknown_tool_is_a_tool_error(config):
    with pytest.raises(mcp.ToolError, match="unknown tool"):
        tool_call(config, "no_such_tool", {})


def test_a_tool_error_is_an_error_result_not_a_crash(config, web):
    status, answer = rpc(config, {"jsonrpc": "2.0", "id": 9, "method": "tools/call",
                                  "params": {"name": "suite_health", "arguments": {}}})
    assert status == HTTPStatus.OK
    assert answer["result"]["isError"] is True
    assert "suite is required" in answer["result"]["content"][0]["text"]


def test_a_test_history_question_passes_the_test(config, web):
    web.add("http://exporter/api/ci-observe/test?days=30&suite=vmaas&trigger=pr&repo=osac"
            "&test=tests.e2e.vmaas.sanity.test_vm%3A%3ATestVm%3A%3Atest_create",
            {"summary": {"runs": 5}, "runs": [{"run_id": 1}], "about": [{}], "window": [{}],
             "notes": []})
    answer = tool_call(config, "test_history",
                       {"test": "tests.e2e.vmaas.sanity.test_vm::TestVm::test_create",
                        "suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 30})
    assert answer["rows"][0] == {"runs": 5}
    assert "var-test=" in answer["grafana_url"]


def test_pull_request_rows_come_from_the_kpis_and_the_funnel(config, web):
    # The document's kpis is a list of one row, as ci_observe_prs serves it.
    web.add("http://exporter/api/ci-observe/prs?days=30&repo=osac",
            {"kpis": [{"merged": 10}], "funnel": [{"stage": "review"}], "about": [{}], "notes": []})
    answer = tool_call(config, "pull_request_stats", {"repo": "osac", "days": 30})
    assert answer["rows"] == [{"merged": 10}, {"stage": "review"}]


def test_the_pull_request_numbers_include_the_real_document_kpis(config, web):
    """The served document, not a hand-made one: its kpis row must reach
    the answer (a dict-only check dropped it)."""
    prs = load("ci_observe_prs")
    document = {"kpis": prs._kpis([], {}), "funnel": prs._funnel([]), "about": [{}], "notes": []}
    web.add("http://exporter/api/ci-observe/prs?days=30&repo=osac", document)
    answer = tool_call(config, "pull_request_stats", {"repo": "osac", "days": 30})
    assert "lead_median_s" in answer["rows"][0]


def test_a_note_written_by_the_exporter_reaches_the_failure_answers(config, web):
    """The exporter can write a one-line context note into any document --
    at the time of writing, the health and failure documents say when the
    window was checked against GitHub last; the tools carry the documents'
    notes, so the notes answer a window question."""
    line = ("this window overlaps incident INC-2026-11-install: Install failures from defective snapshots"
            " (identified, confirmed) — Install failures doubled weekly from Nov 5.")
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=vmaas&trigger=pr&repo=osac", {
        "causes": [{"cause": "install"}], "signatures": [{"signature": "cert-manager cannot get lease"}],
        "about": [{}], "window": [{}], "notes": [line],
    })
    web.add("http://exporter/api/ci-observe/health?days=7&suite=vmaas&trigger=pr&repo=osac", {
        "suites": [{"suite": "vmaas", "pass_rate": 0.6}], "about": [{}], "window": [{}], "notes": [line],
    })
    population = {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7}
    answer = tool_call(config, "failure_causes", population)
    assert line in answer["notes"]
    signatures = tool_call(config, "failure_signatures", population)
    assert line in signatures["notes"]
    health = tool_call(config, "suite_health", population)
    assert line in health["notes"]


# -- the fleet tools -----------------------------------------------------------------


def test_runner_status_answers_rows_urls_and_the_about_row(config, web):
    web.add("http://exporter/api/fleet/runners", {
        "runners": [{"name": "osac-1-runner-02", "os": "Linux", "labels": "osac-1,osac-ci",
                     "status": "online", "busy": True}],
        "totals": {"online": 3, "offline": 1, "busy": 2, "idle": 2},
        "about": [{"population": "every self-hosted GitHub runner"}],
        "notes": [],
    })
    answer = tool_call(config, "runner_status", {})
    # The totals row first (the headline survives the cut), then the runners.
    assert answer["rows"] == [
        {"totals": True, "online": 3, "offline": 1, "busy": 2, "idle": 2},
        {"name": "osac-1-runner-02", "os": "Linux", "labels": "osac-1,osac-ci",
         "status": "online", "busy": True},
    ]
    assert answer["api_url"] == "http://exporter/api/fleet/runners"
    assert answer["grafana_url"] == "https://grafana/d/osac-runner-status/ci-fleet-e28094-runner-status"
    assert answer["about"] == {"population": "every self-hosted GitHub runner"}
    assert answer["not_answerable"] == ""
    assert answer["rows_total"] == 2


def test_runner_status_caps_a_large_fleet_and_keeps_the_headline(config, web):
    web.add("http://exporter/api/fleet/runners", {
        "runners": [{"name": f"osac-{i}-runner-01", "os": "Linux", "labels": "osac-ci",
                     "status": "online", "busy": False} for i in range(172)],
        "totals": {"online": 172, "offline": 0, "busy": 0, "idle": 172},
        "about": [{}], "notes": [],
    })
    answer = tool_call(config, "runner_status", {})
    assert len(answer["rows"]) == mcp.MAX_ROWS == 20
    assert answer["rows"][0] == {"totals": True, "online": 172, "offline": 0, "busy": 0, "idle": 172}
    assert answer["rows_total"] == 173
    assert any("showing 20 of 173 runner rows" in note for note in answer["notes"])


def test_runner_health_answers_host_rows_and_urls(config, web):
    web.add("http://exporter/api/fleet/hosts", {
        "hosts": [{"host": "osac-5", "role": "agent", "up": True, "cpu_busy_pct": 91.2,
                   "mem_used_pct": 88.0, "load1": 14.42, "uptime_s": 3600,
                   "disks": [{"mountpoint": "/", "used_pct": 95.5, "free_gb": 4.1}],
                   "services": {"actions.runner.osac-project.osac-5-runner-01.service": False}}],
        "about": [{"population": "every machine"}],
        "notes": [],
    })
    answer = tool_call(config, "runner_health", {})
    assert answer["rows"] == [{"host": "osac-5", "role": "agent", "up": True, "cpu_busy_pct": 91.2,
                              "mem_used_pct": 88.0, "load1": 14.42, "uptime_s": 3600,
                              "disks": [{"mountpoint": "/", "used_pct": 95.5, "free_gb": 4.1}],
                              "services": {"actions.runner.osac-project.osac-5-runner-01.service": False}}]
    assert answer["api_url"] == "http://exporter/api/fleet/hosts"
    assert answer["grafana_url"] == "https://grafana/d/osac-runner-health/ci-fleet-e28094-runner-health"
    assert answer["about"] == {"population": "every machine"}
    assert answer["not_answerable"] == ""
    assert answer["rows_total"] == 1


def test_ci_queue_answers_the_headline_and_the_repositories(config, web):
    web.add("http://exporter/api/fleet/queue", {
        "queued_org": 2, "in_progress_org": 5, "zombie_org": 18,
        "queued_by_repo": {"osac": 2, "osac-test-infra": 0},
        "in_progress_by_repo": {"osac": 4, "osac-test-infra": 1},
        "zombie_by_repo": {"osac": 18, "osac-test-infra": 0},
        "rate_limit": {"actions_api_remaining": 14714, "runner_api_remaining": 14794},
        "runners": {"online": 3, "busy": 2},
        "about": [{"population": "the workflow queue"}],
        "notes": [],
    })
    answer = tool_call(config, "ci_queue", {})
    assert answer["rows"] == [
        {"queued_org": 2, "zombie_org": 18, "in_progress_org": 5, "actions_api_remaining": 14714,
         "runner_api_remaining": 14794, "runners_online": 3, "runners_busy": 2},
        {"repo": "osac", "queued": 2, "zombie": 18, "in_progress": 4},
        {"repo": "osac-test-infra", "queued": 0, "zombie": 0, "in_progress": 1},
    ]
    assert answer["api_url"] == "http://exporter/api/fleet/queue"
    # The workflow-metrics dashboard: its panels show the queue depth, the
    # per-repository queues and the API rate limits the document carries.
    assert answer["grafana_url"] == "https://grafana/d/osac-workflow-metrics/ci-fleet-e28094-workflow-metrics"
    assert answer["about"] == {"population": "the workflow queue"}
    assert answer["not_answerable"] == ""
    # Zombies are the one place this answer honestly disagrees with GitHub's
    # own status=queued total; the note says so before an investigator reads
    # the 2-vs-20 gap as a stale metric (the 0-vs-18 read of 2026-12-12).
    assert len(answer["notes"]) == 1
    assert "18 zombie run(s) are excluded from 'queued'" in answer["notes"][0]
    assert "GitHub's own status=queued total still counts them" in answer["notes"][0]


def test_a_prometheus_the_exporter_cannot_read_is_not_answerable(config, web):
    """The exporter answers 200 with empty rows and the reason in its notes;
    the fleet tools turn that into the answer's reason, never into an empty
    success. The queue document's nulls must not read as an empty -- and
    healthy -- queue."""
    for path, document in (
        ("/api/fleet/runners", {"runners": [], "totals": None,
                                "notes": ["Prometheus could not be read at http://127.0.0.1:9091: "
                                          "the request failed: connection refused"],
                                "about": [{}]}),
        ("/api/fleet/hosts", {"hosts": [],
                              "notes": ["Prometheus could not be read at http://127.0.0.1:9091: "
                                        "the request failed: connection refused"],
                              "about": [{}]}),
        ("/api/fleet/queue", {"queued_org": None, "in_progress_org": None, "zombie_org": None,
                              "queued_by_repo": {}, "in_progress_by_repo": {}, "zombie_by_repo": {},
                              "rate_limit": {"actions_api_remaining": None,
                                             "runner_api_remaining": None},
                              "runners": {"online": None, "busy": None},
                              "notes": ["Prometheus could not be read at http://127.0.0.1:9091: "
                                        "the request failed: connection refused"],
                              "about": [{}]}),
    ):
        web.add(f"http://exporter{path}", document)
    runners = tool_call(config, "runner_status", {})
    assert runners["rows"] == []
    assert "Prometheus could not be read at http://127.0.0.1:9091" in runners["not_answerable"]
    hosts = tool_call(config, "runner_health", {})
    assert hosts["rows"] == []
    assert "Prometheus could not be read" in hosts["not_answerable"]
    queue = tool_call(config, "ci_queue", {})
    assert queue["rows"] == []
    assert "Prometheus could not be read" in queue["not_answerable"]


def test_a_fleet_endpoint_503_is_not_answerable(config, web):
    web.add("http://exporter/api/fleet/hosts", {"message": "down"}, status=503)
    answer = tool_call(config, "runner_health", {})
    assert answer["rows"] == []
    assert "HTTP 503" in answer["not_answerable"]


# -- the alert record -------------------------------------------------------------------


def alerts_document(episodes=(), counts=None, notes=()):
    return {
        "episodes": [
            {"alertname": episode, "labels": {"alertname": episode, "instance": "osac-1", "severity": "critical"},
             "state": "firing", "active_since": f"2026-12-11T1{i}:07:33Z",
             "seen_until": f"2026-12-11T1{i}:27:33Z", "window": f"fired 2026-12-11T1{i}:07:33Z"}
            for i, episode in enumerate(episodes)
        ],
        "counts": counts if counts is not None else {name: 1 for name in episodes},
        "window": [{"days": 7, "end": "", "window_from": "2026-12-05T00:00:00Z",
                    "window_to": "2026-12-12T00:00:00Z"}],
        "about": [{"population": "every alert episode", "missing": "Nothing is missing in this window."}],
        "notes": list(notes),
    }


def test_alerts_history_answers_the_counts_row_first_then_the_episodes(config, web):
    web.add("http://exporter/api/ci-observe/alerts-history?days=7",
            alerts_document(("DiskAlmostFull", "DiskAlmostFull", "HighQueueDepth"),
                            counts={"DiskAlmostFull": 2, "HighQueueDepth": 1}))
    answer = tool_call(config, "alerts_history", {"days": 7})
    # The headline first, like the runner totals row: the per-alertname
    # episode counts survive the cut when the window holds more episodes
    # than a page.
    assert answer["rows"][0] == {"totals": True, "episodes": 3, "DiskAlmostFull": 2, "HighQueueDepth": 1}
    assert [row["alertname"] for row in answer["rows"][1:]] == \
        ["DiskAlmostFull", "DiskAlmostFull", "HighQueueDepth"]
    assert answer["api_url"] == "http://exporter/api/ci-observe/alerts-history?days=7"
    # No dashboard shows alert history: the link opens Why runs fail over
    # the same window, the page whose failures the record explains.
    assert answer["grafana_url"] == ("https://grafana/d/ci-observe-failures/"
                                     "ci-observe-e28094-why-runs-fail?var-days=7")
    assert answer["about"] == {"population": "every alert episode", "missing": "Nothing is missing in this window."}
    assert answer["window"]["window_to"] == "2026-12-12T00:00:00Z"
    assert answer["not_answerable"] == ""
    assert answer["rows_total"] == 4


def test_alerts_history_caps_the_window_and_keeps_the_counts(config, web):
    web.add("http://exporter/api/ci-observe/alerts-history?days=90",
            alerts_document(tuple(f"Alert{i}" for i in range(25))))
    answer = tool_call(config, "alerts_history", {"days": 90})
    assert len(answer["rows"]) == mcp.MAX_ROWS == 20
    assert answer["rows"][0]["totals"] is True and answer["rows"][0]["episodes"] == 25
    assert answer["rows_total"] == 26
    assert any("showing 20 of 26" in note for note in answer["notes"])


def test_a_recorder_that_never_ran_is_not_answerable(config, web):
    web.add("http://exporter/api/ci-observe/alerts-history?days=7",
            alerts_document(notes=["no alert recorder pass is recorded in trends.db: the recorder"
                                   " (ci_observe_alerts.py, the ci-observe-alerts timer) has never"
                                   " completed a poll Prometheus answered",
                                   "trends.db has no alerts_history table: the alert recorder has"
                                   " never written an episode, so this window cannot be answered"]))
    answer = tool_call(config, "alerts_history", {"days": 7})
    assert answer["rows"] == []
    assert "has never completed a poll Prometheus answered" in answer["not_answerable"]
    assert "has no alerts_history table" in answer["not_answerable"]


def test_a_quiet_window_says_what_it_means(config, web):
    web.add("http://exporter/api/ci-observe/alerts-history?days=7",
            alerts_document(notes=["no alert episode overlaps this window; the record holds episodes"
                                   " from 2026-11-01T00:00:00Z on (the alert recorder polled"
                                   " successfully at 2026-12-12T11:59:00Z)"]))
    answer = tool_call(config, "alerts_history", {"days": 7})
    assert answer["rows"] == []
    assert answer["not_answerable"] == ("no alert episode overlaps this window; the record holds episodes"
                                        " from 2026-11-01T00:00:00Z on (the alert recorder polled"
                                        " successfully at 2026-12-12T11:59:00Z)")


def test_alerts_history_refuses_windows_the_record_cannot_answer(config, web):
    with pytest.raises(mcp.ToolError, match="days is required"):
        tool_call(config, "alerts_history", {})
    with pytest.raises(mcp.ToolError, match="days must be between 1 and 90; got 91"):
        tool_call(config, "alerts_history", {"days": 91})
    # 7 days ending 85 days ago reach back 92: past the record's 90 days.
    with pytest.raises(mcp.ToolError, match="starts before the 90 days the alert episode record keeps"):
        tool_call(config, "alerts_history", {"days": 7, "end": days_ago(85)})
    assert web.calls == []


def test_an_alert_window_ending_in_the_past_reaches_the_api(config, web):
    end = days_ago(3)
    web.add(f"http://exporter/api/ci-observe/alerts-history?days=7&end={end}T00%3A00%3A00Z",
            alerts_document(("DiskAlmostFull",)))
    answer = tool_call(config, "alerts_history", {"days": 7, "end": end})
    assert answer["api_url"].endswith(f"end={end}T00%3A00%3A00Z")
    assert f"the 7 days before {end}T00:00:00Z" in answer["question"]
    assert answer["not_answerable"] == ""


def test_an_alerts_document_that_is_not_json_is_not_answerable(config, web):
    web.add("http://exporter/api/ci-observe/alerts-history?days=7", {"message": "down"}, status=503)
    answer = tool_call(config, "alerts_history", {"days": 7})
    assert answer["rows"] == []
    assert "HTTP 503" in answer["not_answerable"]


# -- the failure hosts -------------------------------------------------------------------


def hosts_document(hosts=(), totals=None, notes=()):
    return {
        "totals": totals if totals is not None else {"hosts": len(hosts), "runs": 6, "failed": 4,
                                                     "cancelled": 0},
        "hosts": [
            {"host": host, "failed": failed, "runs": runs, "pass_rate": pass_rate,
             "share_of_failures": share, "test": 1 if failed else 0, "build": 0, "install": 0,
             "cluster": 0, "prepare": 0, "collect": 0, "timeout": 0, "runner": 0, "blocked": 0,
             "other": 0, "unknown": 0, "area_tests": 1 if failed else 0, "area_build": 0,
             "area_install": 0, "area_infra": 0, "area_blocked": 0}
            for host, failed, runs, pass_rate, share in hosts
        ],
        "window": [{"days": 7, "suite": "vmaas", "trigger": "all", "repo": "osac"}],
        "about": [{"population": "suite runs grouped by host", "missing": "Nothing is missing in this window."}],
        "notes": list(notes),
    }


def test_failure_hosts_answers_the_totals_row_then_the_hosts(config, web):
    web.add("http://exporter/api/ci-observe/failure_hosts?days=7&suite=vmaas&trigger=pr&repo=osac",
            hosts_document((("osac-13", 3, 3, 0.0, 0.75), ("osac-1", 1, 2, 0.5, 0.25),
                            ("osac-2", 0, 1, 1.0, 0.0))))
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    # The window's headline first, then the hosts by failing weight: the
    # cut keeps the headline when the fleet outgrows a page.
    assert answer["rows"][0] == {"totals": True, "hosts": 3, "runs": 6, "failed": 4, "cancelled": 0}
    assert [row["host"] for row in answer["rows"][1:]] == ["osac-13", "osac-1", "osac-2"]
    assert answer["api_url"] == ("http://exporter/api/ci-observe/failure_hosts"
                                 "?days=7&suite=vmaas&trigger=pr&repo=osac")
    # No dashboard breaks failures out per host: the link opens the runner
    # status page of the CI Fleet folder, which names the fleet's runners
    # now -- the next question after "which hosts".
    assert answer["grafana_url"] == ("https://grafana/d/osac-runner-status/ci-fleet-e28094-runner-status"
                                     "?var-days=7&var-suite=vmaas&var-trigger=pr&var-repo=osac")
    assert answer["about"] == {"population": "suite runs grouped by host",
                               "missing": "Nothing is missing in this window."}
    assert answer["not_answerable"] == ""
    assert answer["rows_total"] == 4


def test_a_bigger_fleet_than_a_page_keeps_the_headline(config, web):
    web.add("http://exporter/api/ci-observe/failure_hosts?days=30&suite=vmaas&trigger=pr&repo=osac",
            hosts_document(tuple((f"osac-{i}", 2, 4, 0.5, 0.01) for i in range(25)),
                           totals={"hosts": 25, "runs": 100, "failed": 50, "cancelled": 0}))
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 30})
    assert len(answer["rows"]) == mcp.MAX_ROWS == 20
    assert answer["rows"][0] == {"totals": True, "hosts": 25, "runs": 100, "failed": 50, "cancelled": 0}
    assert answer["rows_total"] == 26
    assert any("showing 20 of 26 failure_hosts rows" in note for note in answer["notes"])


def test_a_window_without_matching_runs_is_not_answerable(config, web):
    """No host rows means no run matched the population: the totals are
    zeros over nothing, and the tool must refuse the question instead of
    answering an all-zero headline."""
    web.add("http://exporter/api/ci-observe/failure_hosts?days=7&suite=vmaas&trigger=pr&repo=osac",
            hosts_document((), totals={"hosts": 0, "runs": 0, "failed": 0, "cancelled": 0}))
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert answer["rows"] == []
    assert answer["not_answerable"] == ("the failure_hosts document holds no failure_hosts rows"
                                        " in this window")


def test_the_failure_hosts_notes_reach_the_answer(config, web):
    document = hosts_document((("osac-13", 2, 2, 0.0, 1.0),))
    document["notes"] = ["1 of 3 finished runs have no runner recorded;"
                         " they are grouped under the empty host"]
    web.add("http://exporter/api/ci-observe/failure_hosts?days=7&suite=vmaas&trigger=pr&repo=osac", document)
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7})
    assert answer["not_answerable"] == ""
    assert answer["notes"] == document["notes"]


# -- the root-cause fingerprints ------------------------------------------------------
#
# The failures document serves the registry of root-cause ids (the frozen
# row shape) and the rc_rows lookup that resolves a run -- or a commit's
# failed latest-attempt runs -- to the ids it holds. The mocked documents
# below carry the shapes the fingerprint store serves; the December 2026
# storm split provides every fixture.


ALPHA_ID = "rc-1.2-0123456789abcdef"      # the storm's build failure
ALPHA_T1_ID = "rc-1.1-aaaaaaaaaaaaaaaa"    # its tier-1 shape (facts alone)
BETA_ID = "rc-1.2-fedcba9876543210"        # the storm's cluster bring-up failure
STORM_SHA = "a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4"
# The joint-run false-same the production audit demonstrated: one AAP id
# shared by both runs' unrelated caas legs, beside the vmaas aspects the
# question was about -- an install-phase failure against a build-phase
# run that read `same`.
INSTALL_ID = "rc-1.2-1010101010101010"     # the install-phase failure (vmaas leg)
BUILD_ID = "rc-1.2-1212121212121212"       # the build-phase run (vmaas leg)
AAP_ID = "rc-1.2-1414141414141414"         # the AAP id both runs' caas legs hold
# The AAP cause's per-suite split: one real failure, one id per suite leg.
AAP_VMAAS_ID = "rc-1.2-1616161616161616"   # its vmaas-leg id
AAP_CAAS_ID = "rc-1.2-1818181818181818"    # its caas-leg id
COVERAGE_NOTE = ("root-cause fingerprints cover 219 of 219 failed runs in the window; 0 older failed"
                 " runs predate the fingerprint store and carry no id")


def alpha_row():
    """The storm's build-failure fingerprint in the registry's row shape:
    158 runs, six of fifteen hosts, the same SHAs passing elsewhere."""
    return {
        "rc_id": ALPHA_ID, "tier": 2, "scheme": 1, "auto": False,
        "phase": "build", "step": "build and load component images",
        "classes": ["go.no-required-module[github.com/magiconair/properties]"],
        "flags": {"fast_fail": True, "build_cache_served": True, "cluster_nodes_present": True,
                  "install_attempted": False, "timeout": False, "runner_lost": False},
        "count": 158, "current_count": 12,
        "first_seen": "2026-12-09T16:42:11Z", "last_seen": "2026-12-10T15:12:29Z",
        "still_active": False,
        "hosts": {"osac-10": 32, "osac-13": 32},
        "host_bound": {"failed_hosts": 6, "ran_hosts": 15, "pass_elsewhere": True,
                       "method": "same-sha"},
        "example_runs": {"failed": [48575184275], "passed_same_sha": [48573881162]},
        "affected_prs": [2502, 2849], "suites": {"vmaas": 120, "caas": 38},
    }


def beta_row():
    """The storm's other half: cluster bring-up failing fleet-wide, no
    same-SHA pass anywhere (the weaker fleet comparison)."""
    return {
        "rc_id": BETA_ID, "tier": 2, "scheme": 1, "auto": False,
        "phase": "cluster", "step": "wait for cluster operators",
        "classes": ["cluster.nodes.none-loading", "cluster.cni.no-config"],
        "flags": {"fast_fail": False, "build_cache_served": False, "cluster_nodes_present": False,
                  "install_attempted": True, "timeout": False, "runner_lost": False},
        "count": 61, "current_count": 3,
        "first_seen": "2026-12-10T01:02:03Z", "last_seen": "2026-12-11T09:10:11Z",
        "still_active": True,
        "hosts": {f"osac-{i}": 5 for i in range(15)},
        "host_bound": {"failed_hosts": 15, "ran_hosts": 15, "pass_elsewhere": False,
                       "method": "fleet"},
        "example_runs": {"failed": [48580000001], "passed_same_sha": []},
        "affected_prs": [2860], "suites": {"vmaas": 61},
    }


def registry_document(rows=(), rc_rows=None, notes=()):
    """The failures document as the fingerprint registry serves it: the
    root_causes block, optionally the rc_rows lookup same_root_cause
    resolves its two sides through (a document from an exporter that
    predates the registry carries no rc_rows key), and the house-style
    about/window/notes."""
    document = {
        "root_causes": list(rows),
        "about": [{"population": "every failed suite run's root-cause fingerprints",
                   "missing": "Nothing is missing in this window."}],
        "window": [{"days": 7, "suite": "all", "trigger": "all", "repo": "all"}],
        "notes": list(notes),
    }
    if rc_rows is not None:
        document["rc_rows"] = rc_rows
    return document


def rc_lookup_row(side, run, rc_id, tier=2, suite="vmaas"):
    """One rc_rows row: the id one run of one lookup side holds, at the
    tier the evidence gave it (2: classes, 1: structured facts)."""
    return {"lookup": side, "run": run, "suite": suite, "rc_tier": tier, "rc_id": rc_id}


def same_root_cause_url(x, y):
    return ("http://exporter/api/ci-observe/failures?days=90&suite=all&trigger=all&repo=all"
            f"&rc_x={x}&rc_y={y}")


def test_failure_hosts_narrows_to_one_root_cause(config, web):
    """The rc_id the failure_causes drilldown and root_causes hand over
    narrows the hosts to the failed runs holding it: the per-cause version
    of the December storm's six-of-fifteen question."""
    web.add("http://exporter/api/ci-observe/failure_hosts?days=7&suite=vmaas&trigger=pr&repo=osac"
            f"&rc_id={ALPHA_ID}",
            hosts_document((("osac-13", 3, 3, 0.0, 1.0),)))
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7, "rc_id": ALPHA_ID})
    assert answer["not_answerable"] == ""
    assert answer["rows_total"] == 2  # the totals row, then the one host
    assert [row["host"] for row in answer["rows"][1:]] == ["osac-13"]
    assert answer["api_url"] == ("http://exporter/api/ci-observe/failure_hosts"
                                 f"?days=7&suite=vmaas&trigger=pr&repo=osac&rc_id={ALPHA_ID}")


def test_failure_hosts_names_an_id_no_failed_run_holds(config, web):
    note = f"no failed run in this window holds {BETA_ID}; the rc_id filter matched nothing"
    web.add("http://exporter/api/ci-observe/failure_hosts?days=7&suite=vmaas&trigger=pr&repo=osac"
            f"&rc_id={BETA_ID}",
            hosts_document((), totals={"hosts": 0, "runs": 0, "failed": 0, "cancelled": 0},
                           notes=[note]))
    answer = tool_call(config, "failure_hosts",
                       {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7, "rc_id": BETA_ID})
    assert answer["rows"] == []
    # The document's own note, naming the id, is the reason -- 'no rows'
    # would read as 'the cause failed nowhere'.
    assert answer["not_answerable"] == note


def test_a_malformed_rc_id_is_refused_before_any_call(config, web):
    for bad in ("rc-99", "rc-1.2-0123456789ABCDEF", "rc-1.2-0123456789abcde", 12, True):
        with pytest.raises(mcp.ToolError, match="rc_id must look like"):
            tool_call(config, "failure_hosts",
                      {"suite": "vmaas", "trigger": "pr", "repo": "osac", "days": 7, "rc_id": bad})
        with pytest.raises(mcp.ToolError, match="rc_id must look like"):
            tool_call(config, "root_causes", {"days": 7, "rc_id": bad})
    assert web.calls == []


def test_the_root_causes_registry_passes_through_rows_urls_and_the_about_row(config, web):
    document = registry_document([alpha_row(), beta_row()], notes=[COVERAGE_NOTE])
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all", document)
    answer = tool_call(config, "root_causes", {"days": 7})
    # Rows pass through untouched, in the document's order (heaviest
    # first); the tool adds the URLs and the document's own notes.
    assert answer["rows"] == [alpha_row(), beta_row()]
    assert answer["rows_total"] == 2
    assert answer["not_answerable"] == ""
    assert answer["api_url"] == ("http://exporter/api/ci-observe/failures"
                                 "?days=7&suite=all&trigger=all&repo=all")
    assert answer["grafana_url"] == ("https://grafana/d/ci-observe-failures/"
                                     "ci-observe-e28094-why-runs-fail"
                                     "?var-days=7&var-suite=all&var-trigger=all&var-repo=all")
    assert answer["about"] == {"population": "every failed suite run's root-cause fingerprints",
                               "missing": "Nothing is missing in this window."}
    assert COVERAGE_NOTE in answer["notes"]
    assert answer["question"] == "Root causes across every suite, trigger and repository, last 7 days"


def test_root_causes_narrows_the_population_like_every_insight_tool(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=30&suite=vmaas&trigger=pr&repo=osac",
            registry_document([alpha_row()]))
    answer = tool_call(config, "root_causes",
                       {"days": 30, "suite": "vmaas", "trigger": "pr", "repo": "osac"})
    assert answer["question"] == "Root causes of vmaas suite runs started by pr in osac, last 30 days"
    assert answer["rows"] == [alpha_row()]


def test_root_causes_picks_one_id_from_the_registry(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all",
            registry_document([alpha_row(), beta_row()]))
    answer = tool_call(config, "root_causes", {"days": 7, "rc_id": BETA_ID})
    assert answer["rows"] == [beta_row()]
    assert answer["rows_total"] == 1
    assert answer["not_answerable"] == ""


def test_an_rc_id_no_failed_run_holds_is_named_not_empty(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all",
            registry_document([alpha_row()]))
    answer = tool_call(config, "root_causes", {"days": 7, "rc_id": BETA_ID})
    assert answer["rows"] == []
    assert BETA_ID in answer["not_answerable"]


def test_root_causes_caps_the_registry_at_twenty_rows(config, web):
    rows = [dict(alpha_row(), rc_id=f"rc-1.2-{i:016x}", current_count=25 - i) for i in range(25)]
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all",
            registry_document(rows))
    answer = tool_call(config, "root_causes", {"days": 7})
    assert len(answer["rows"]) == mcp.MAX_ROWS == 20
    assert answer["rows_total"] == 25
    assert any("showing 20 of 25 root_causes rows" in note for note in answer["notes"])


def test_a_failures_document_without_fingerprint_rows_is_not_answerable(config, web):
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all",
            {"causes": [{"cause": "build"}], "about": [{}], "window": [{}],
             "notes": ["trends.db has no run_root_causes table: failed runs carry no id yet"]})
    answer = tool_call(config, "root_causes", {"days": 7})
    assert answer["rows"] == []
    assert answer["not_answerable"] == "the failures document holds no root_causes rows in this window"
    assert any("run_root_causes" in note for note in answer["notes"])


def test_root_causes_refuses_windows_and_values_it_cannot_ask(config, web):
    # The one required argument is the window; the population dimensions
    # are optional but validated; the end must lie inside the archive.
    for bad in ({}, {"days": 0}, {"days": 91}, {"days": 7, "suite": "nosuch"},
                {"days": 7, "trigger": "sometimes"}, {"days": 7, "repo": "somebody"},
                {"days": 30, "end": days_ago(80)}):
        with pytest.raises(mcp.ToolError):
            tool_call(config, "root_causes", bad)
    assert web.calls == []


def test_an_end_reaches_the_root_causes_window(config, web):
    end = days_ago(3)
    web.add("http://exporter/api/ci-observe/failures?days=7&suite=all&trigger=all&repo=all"
            f"&end={end}T00%3A00%3A00Z", registry_document([alpha_row()]))
    answer = tool_call(config, "root_causes", {"days": 7, "end": end})
    assert answer["api_url"].endswith(f"end={end}T00%3A00%3A00Z")
    assert f"last 7 days ending {end}T00:00:00Z" in answer["question"]


def test_same_root_cause_compares_two_runs_on_their_tier_2_ids(config, web):
    rc_rows = [
        rc_lookup_row("x", "48575184275", ALPHA_ID),
        rc_lookup_row("y", "48573881162", ALPHA_ID, suite="caas"),
    ]
    web.add(same_root_cause_url("48575184275", "48573881162"),
            registry_document([alpha_row(), beta_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": 48575184275, "y": 48573881162})
    assert answer["verdict"] == "same"
    assert answer["not_answerable"] == ""
    # The shared id's registry summary is the answer's row: what the two
    # runs failed on, not just the fact that they share a cause.
    assert answer["rows"] == [alpha_row()]
    assert answer["rows_total"] == 1
    assert answer["question"] == ("Whether run 48575184275 and run 48573881162 failed for the"
                                  " same root cause")
    assert answer["api_url"] == same_root_cause_url("48575184275", "48573881162")
    # Decided on the tier-2 ids: no fallback note.
    assert not any("tier" in note for note in answer["notes"])


def test_two_different_failures_say_so_and_show_both_summaries(config, web):
    rc_rows = [
        rc_lookup_row("x", "48575184275", ALPHA_ID),
        rc_lookup_row("y", "48580000001", BETA_ID),
    ]
    web.add(same_root_cause_url("48575184275", "48580000001"),
            registry_document([alpha_row(), beta_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": 48575184275, "y": 48580000001})
    assert answer["verdict"] == "different"
    assert answer["not_answerable"] == ""
    assert answer["rows"] == [alpha_row(), beta_row()]
    assert answer["rows_total"] == 2


def test_a_side_without_tier_2_rows_falls_back_to_tier_1_and_says_so(config, web):
    rc_rows = [
        rc_lookup_row("x", "100", ALPHA_ID, tier=2),
        rc_lookup_row("x", "100", ALPHA_T1_ID, tier=1),
        rc_lookup_row("y", "101", ALPHA_T1_ID, tier=1, suite="caas"),
    ]
    web.add(same_root_cause_url("100", "101"), registry_document([alpha_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": "100", "y": "101"})
    assert answer["verdict"] == "same"
    tier_note = next(note for note in answer["notes"] if "tier-1" in note)
    assert "no tier-2 rows for y" in tier_note
    # The ids' summaries arrive for both tiers; the tier-1 id that decided
    # the verdict has no registry row in this window's block, and that is
    # said, not skipped.
    assert {row["rc_id"] for row in answer["rows"]} == {ALPHA_ID}
    assert any(ALPHA_T1_ID in note and "no row" in note for note in answer["notes"])


def test_tier_2_decides_when_both_sides_hold_it_even_if_tier_1_matches(config, web):
    """The mixed-tier shape the exporter serves (a both-tier run beside a
    tier-1-only run) falls back to tier 1 only when a side holds no
    tier-2 row at all: when both sides hold tier-2 ids -- however
    different their tier-1 ids are -- the stronger evidence decides, and
    no fallback note names tier 1."""
    rc_rows = [
        rc_lookup_row("x", "100", ALPHA_ID, tier=2, suite="vmaas"),
        rc_lookup_row("x", "100", ALPHA_T1_ID, tier=1, suite="vmaas"),
        rc_lookup_row("y", "101", BETA_ID, tier=2, suite="vmaas"),
        rc_lookup_row("y", "101", ALPHA_T1_ID, tier=1, suite="vmaas"),
    ]
    web.add(same_root_cause_url("100", "101"),
            registry_document([alpha_row(), beta_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": "100", "y": "101"})
    assert answer["verdict"] == "different"
    assert not any("tier-1" in note for note in answer["notes"]), \
        "the tier-1 ids matched, but tier 2 decides while both sides hold it"
    assert {row["rc_id"] for row in answer["rows"]} == {ALPHA_ID, BETA_ID}


def test_one_unfingerprinted_side_is_unknown_not_a_verdict(config, web):
    rc_rows = [rc_lookup_row("x", "48575184275", ALPHA_ID)]
    web.add(same_root_cause_url("48575184275", "48579999999"),
            registry_document([alpha_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": "48575184275", "y": "48579999999"})
    assert answer["verdict"] == "unknown"
    assert answer["not_answerable"] == ""
    assert any("y (run 48579999999) holds no fingerprint rows" in note for note in answer["notes"])
    # The fingerprinted side's summary still arrives: the evidence the
    # re-ask, once the hourly catch-up fingerprints the other side,
    # compares against.
    assert answer["rows"] == [alpha_row()]


def test_neither_side_holding_rows_is_not_answerable_with_the_reason(config, web):
    web.add(same_root_cause_url("1", "2"),
            registry_document([], rc_rows=[],
                              notes=["trends.db has no run_root_causes table: failed runs carry no id yet"]))
    answer = tool_call(config, "same_root_cause", {"x": 1, "y": 2})
    assert answer["rows"] == [] and "verdict" not in answer
    assert "neither run 1 nor run 2 holds root-cause rows" in answer["not_answerable"]
    # An exporter that predates the fingerprint store serves no rc_rows at
    # all; the tool says that instead of answering 'nothing'.
    web.add(same_root_cause_url("3", "4"), registry_document([alpha_row()]))
    answer = tool_call(config, "same_root_cause", {"x": 3, "y": 4})
    assert answer["rows"] == [] and "verdict" not in answer
    assert "serves no root-cause lookup" in answer["not_answerable"]


def test_a_same_root_cause_502_is_not_answerable(config, web):
    web.add(same_root_cause_url("5", "6"), {"message": "down"}, status=502)
    answer = tool_call(config, "same_root_cause", {"x": 5, "y": 6})
    assert answer["rows"] == []
    assert "HTTP 502" in answer["not_answerable"]
    assert "verdict" not in answer


def test_a_sha_stands_for_its_failed_latest_attempt_runs(config, web):
    rc_rows = [
        rc_lookup_row("x", "48575184275", ALPHA_ID),
        rc_lookup_row("y", "48580000001", BETA_ID),
    ]
    # An uppercase SHA is normalized: the API reads one spelling.
    web.add(same_root_cause_url(STORM_SHA, "48580000001"),
            registry_document([alpha_row(), beta_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": STORM_SHA.upper(), "y": 48580000001})
    assert answer["verdict"] == "different"
    assert answer["question"] == (f"Whether commit {STORM_SHA[:8]}... and run 48580000001 failed for"
                                  " the same root cause")
    assert answer["api_url"] == same_root_cause_url(STORM_SHA, "48580000001")


def test_same_root_cause_refuses_sides_it_cannot_read(config, web):
    for bad in ({"x": "run 12", "y": 13}, {"x": 12}, {"y": 13}, {"x": True, "y": 13},
                {"x": "a1b2c3", "y": 13}, {"x": -5, "y": 13}):
        with pytest.raises(mcp.ToolError, match="must be a workflow run number or a 40-hex"):
            tool_call(config, "same_root_cause", bad)
    assert web.calls == []


def test_a_shared_id_from_an_unrelated_leg_cannot_verdict_same(config, web):
    """The demonstrated inversion: an install-phase failure came back
    `same` against a build-phase run because both runs ALSO failed a
    caas leg on one shared AAP id -- a leg neither side of the question
    was about, reachable only because a run number resolves to every
    failed suite leg it holds. Unscoped, the verdict is computed per
    common suite leg and the answer carries the legs: the vmaas leg --
    the aspects the two runs were pointed at -- reads different, and the
    notes name both the leg that matched and the leg that did not,
    instead of one bare `same` from the leg nobody asked about."""
    rc_rows = [
        rc_lookup_row("x", "100", INSTALL_ID, suite="vmaas"),
        rc_lookup_row("x", "100", AAP_ID, suite="caas"),
        rc_lookup_row("y", "200", BUILD_ID, suite="vmaas"),
        rc_lookup_row("y", "200", AAP_ID, suite="caas"),
    ]
    web.add(same_root_cause_url("100", "200"), registry_document(
        [dict(alpha_row(), rc_id=INSTALL_ID), dict(alpha_row(), rc_id=BUILD_ID),
         dict(alpha_row(), rc_id=AAP_ID)], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": 100, "y": 200})
    assert answer["verdict"] == "different"
    assert answer["not_answerable"] == ""
    assert any(note == f"vmaas leg: different -- run 100 holds {INSTALL_ID},"
                       f" run 200 holds {BUILD_ID}" for note in answer["notes"])
    assert any(note == f"caas leg: same -- both sides hold {AAP_ID}"
                       for note in answer["notes"]), \
        "the leg that matched must be named, not silently the verdict"
    assert {row["rc_id"] for row in answer["rows"]} == {INSTALL_ID, BUILD_ID, AAP_ID}


def test_the_suite_argument_scopes_both_sides_resolution_to_one_suites_rows(config, web):
    """The new suite argument: a comparison a run number's every failed
    leg would blur can be scoped to one suite's rows on both sides, so
    the install-vs-build question answers on the vmaas legs alone and the
    shared AAP question on the caas legs alone -- one call each, one
    verdict each."""
    rc_rows = [
        rc_lookup_row("x", "100", INSTALL_ID, suite="vmaas"),
        rc_lookup_row("x", "100", AAP_ID, suite="caas"),
        rc_lookup_row("y", "200", BUILD_ID, suite="vmaas"),
        rc_lookup_row("y", "200", AAP_ID, suite="caas"),
    ]
    web.add(same_root_cause_url("100", "200"), registry_document(
        [dict(alpha_row(), rc_id=INSTALL_ID), dict(alpha_row(), rc_id=BUILD_ID),
         dict(alpha_row(), rc_id=AAP_ID)], rc_rows=rc_rows))
    on_vmaas = tool_call(config, "same_root_cause", {"x": 100, "y": 200, "suite": "vmaas"})
    assert on_vmaas["verdict"] == "different"
    assert on_vmaas["question"] == ("Whether run 100 and run 200 failed for the same root"
                                    " cause in vmaas")
    assert {row["rc_id"] for row in on_vmaas["rows"]} == {INSTALL_ID, BUILD_ID}
    assert not any("leg" in note and note.startswith(("vmaas", "caas"))
                   for note in on_vmaas["notes"]), "a scoped comparison is one leg, not a list"
    on_caas = tool_call(config, "same_root_cause", {"x": 100, "y": 200, "suite": "caas"})
    assert on_caas["verdict"] == "same"
    assert {row["rc_id"] for row in on_caas["rows"]} == {AAP_ID}


def test_one_cause_split_per_suite_leg_is_unknown_not_a_false_different(config, web):
    """The second demonstrated inversion: the AAP project-update failure
    mints one id per suite leg, so a run that failed it on its vmaas leg
    read `different` against a run that failed it on its caas leg -- a
    verdict two different ids never established. With no common suite
    leg there is no aspect the two sides share to compare: unknown, with
    the note naming the legs and the suite argument; and under a suite
    scope the side that never failed that suite says so, itself not a
    bare different."""
    rc_rows = [
        rc_lookup_row("x", "300", AAP_VMAAS_ID, suite="vmaas"),
        rc_lookup_row("y", "400", AAP_CAAS_ID, suite="caas"),
    ]
    web.add(same_root_cause_url("300", "400"), registry_document(
        [dict(alpha_row(), rc_id=AAP_VMAAS_ID), dict(alpha_row(), rc_id=AAP_CAAS_ID)],
        rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": 300, "y": 400})
    assert answer["verdict"] == "unknown"
    assert answer["not_answerable"] == ""
    assert any("no common suite leg" in note and "vmaas" in note and "caas" in note
               and "suite" in note for note in answer["notes"])
    scoped = tool_call(config, "same_root_cause", {"x": 300, "y": 400, "suite": "vmaas"})
    assert scoped["verdict"] == "unknown"
    assert any("y (run 400) holds no fingerprint rows in suite vmaas" in note
               for note in scoped["notes"])
    # The same split with neither side indexed at tier 2 (no bundle, no
    # log yet): the weaker tier cannot compare across legs either, and
    # the answer stays unknown with both the tier note and the legs
    # named -- never a bare different from ids that never met.
    tier1_rows = [
        rc_lookup_row("x", "500", "rc-1.1-" + "1a" * 8, tier=1, suite="vmaas"),
        rc_lookup_row("y", "600", "rc-1.1-" + "1b" * 8, tier=1, suite="caas"),
    ]
    web.add(same_root_cause_url("500", "600"), registry_document([], rc_rows=tier1_rows))
    unindexed = tool_call(config, "same_root_cause", {"x": 500, "y": 600})
    assert unindexed["verdict"] == "unknown"
    assert any("tier-1" in note for note in unindexed["notes"])
    assert any("no common suite leg" in note for note in unindexed["notes"])


def test_a_leg_without_tier_2_rows_falls_back_to_tier_1_and_says_so(config, web):
    """The tier fallback the frozen behavior keeps, now per leg: on the
    one common suite leg, a side whose rows hold only tier-1 fingerprints
    compares on the tier-1 ids and the note names the tier and the
    leg."""
    rc_rows = [
        rc_lookup_row("x", "100", ALPHA_ID, tier=2, suite="vmaas"),
        rc_lookup_row("x", "100", ALPHA_T1_ID, tier=1, suite="vmaas"),
        rc_lookup_row("y", "101", ALPHA_T1_ID, tier=1, suite="vmaas"),
    ]
    web.add(same_root_cause_url("100", "101"), registry_document([alpha_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": "100", "y": "101"})
    assert answer["verdict"] == "same"
    tier_note = next(note for note in answer["notes"] if "tier-1" in note)
    assert "no tier-2 rows for y" in tier_note
    assert "vmaas" in tier_note, "the fallback note names the leg it fell back on"


def test_a_leg_without_a_shared_tier_is_named_not_misread_as_unfingerprinted(config, web):
    """The per-leg comparison's own honest corner: a common leg where one
    side holds only a tier-2 row and the other only a tier-1 row has no
    tier to compare on. The old whole-side code called the tier-1 side
    'holds no fingerprint rows' -- it holds rows, just none at a shared
    tier. The answer is unknown with the leg and its tiers named."""
    rc_rows = [
        rc_lookup_row("x", "100", ALPHA_ID, tier=2, suite="vmaas"),
        rc_lookup_row("y", "101", ALPHA_T1_ID, tier=1, suite="vmaas"),
    ]
    web.add(same_root_cause_url("100", "101"), registry_document([alpha_row()], rc_rows=rc_rows))
    answer = tool_call(config, "same_root_cause", {"x": "100", "y": "101"})
    assert answer["verdict"] == "unknown"
    assert not any("holds no fingerprint rows" in note for note in answer["notes"])
    assert any("vmaas" in note and "tier" in note for note in answer["notes"])


# -- the HTTP server and the OAuth gate ----------------------------------------------


@pytest.fixture
def server(config, monkeypatch):
    state = mcp.McpState(config)
    mcp.McpHandler.state = state
    httpd = mcp.McpServer(("127.0.0.1", 0), mcp.McpHandler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield httpd
    httpd.shutdown()


def request(server, method, path, body=None, headers=None):
    import http.client
    connection = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=10)
    connection.request(method, path, body=body, headers=headers or {})
    answer = connection.getresponse()
    payload = answer.read()
    connection.close()
    return answer, payload


def start_login(server, client_id, redirect_uri="http://localhost:41111/callback",
                challenge=None, state="st"):
    """Run /authorize the way a client does and return the nonce GitHub
    will echo back as the state (the client's parameters stay server-side)."""
    challenge = challenge or mcp._sha256_b64("the-verifier-the-client-made-up")
    query = urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": redirect_uri,
        "code_challenge": challenge, "code_challenge_method": "S256", "state": state})
    answer, _ = request(server, "GET", f"/authorize?{query}")
    assert answer.status == 302
    location = answer.getheader("Location")
    assert location.startswith("https://github.com/login/oauth/authorize")
    return urllib.parse.parse_qs(urllib.parse.urlparse(location).query)["state"][0]


def test_the_well_known_documents_name_the_endpoints(server):
    answer, payload = request(server, "GET", "/.well-known/oauth-authorization-server")
    document = json.loads(payload)
    assert answer.status == 200
    assert document["issuer"] == "https://outside"
    assert document["authorization_endpoint"] == "https://outside/authorize"
    # RFC 8414 names: a client's schema rejects the document without them.
    assert document["response_types_supported"] == ["code"]
    assert document["grant_types_supported"] == ["authorization_code"]
    assert document["token_endpoint_auth_methods_supported"] == ["none"]
    assert document["code_challenge_methods_supported"] == ["S256"]


def test_registration_accepts_only_loopback_redirects(server):
    answer, payload = request(server, "POST", "/register",
                              body=json.dumps({"redirect_uris": ["http://localhost:41111/callback"]}),
                              headers={"Content-Type": "application/json"})
    assert answer.status == 201
    assert json.loads(payload)["client_id"]
    answer, _ = request(server, "POST", "/register",
                        body=json.dumps({"redirect_uris": ["https://evil.example/callback"]}),
                        headers={"Content-Type": "application/json"})
    assert answer.status == 400


def test_a_401_leaves_the_keep_alive_connection_usable(server, config, monkeypatch):
    """The 401 must not poison the connection: an unread request body
    becomes the next request's request line, and the client's retry then
    arrives as garbage (a 501 quoting the body). One connection, two
    requests: refused, then served."""
    import http.client
    token = mcp.mint_token(config.session_secret, "dev", time.time())
    connection = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=10)
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                       "params": {"protocolVersion": "2025-11-25"}})
    connection.request("POST", "/mcp", body=body, headers={"Content-Type": "application/json"})
    first = connection.getresponse()
    first.read()
    assert first.status == 401
    connection.request("POST", "/mcp", body=body,
                       headers={"Content-Type": "application/json",
                                "Authorization": f"Bearer {token}"})
    second = connection.getresponse()
    payload = second.read()
    connection.close()
    assert second.status == 200
    assert json.loads(payload)["result"]["protocolVersion"] == "2025-06-18"


def test_an_mcp_call_without_a_token_is_refused_with_the_resource_metadata(server):
    answer, payload = request(server, "POST", "/mcp", body=json.dumps({"jsonrpc": "2.0", "id": 1,
                                                                       "method": "ping"}),
                              headers={"Content-Type": "application/json"})
    assert answer.status == 401
    assert answer.getheader("WWW-Authenticate") == (
        "Bearer resource_metadata=https://outside/.well-known/oauth-protected-resource")


def test_a_service_token_admits_a_call(server, config):
    """A Slack bot or IDE integration cannot run the browser OAuth flow;
    MCP_SERVICE_TOKEN stands in for it with the same read-only tools."""
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize",
                       "params": {"protocolVersion": "2025-06-18"}})
    answer, payload = request(server, "POST", "/mcp", body=body,
                              headers={"Content-Type": "application/json",
                                       "Authorization": f"Bearer {config.service_token}"})
    assert answer.status == 200
    assert json.loads(payload)["result"]["serverInfo"]["name"] == "ci-observe"


def test_a_wrong_service_token_is_refused(server):
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "ping"})
    answer, _ = request(server, "POST", "/mcp", body=body,
                        headers={"Content-Type": "application/json",
                                 "Authorization": "Bearer not-the-service-token"})
    assert answer.status == 401


def test_the_full_login_ends_in_a_working_token(server, config, monkeypatch):
    monkeypatch.setattr(mcp, "github_login", lambda config, code: "dev" if code == "gh-code" else "")
    monkeypatch.setattr(mcp, "grafana_admission", lambda config, login: "" if login == "dev" else "no user")

    # 1. Register the client and send the browser to /authorize.
    _, payload = request(server, "POST", "/register",
                         body=json.dumps({"redirect_uris": ["http://localhost:41111/callback"]}),
                         headers={"Content-Type": "application/json"})
    client_id = json.loads(payload)["client_id"]
    verifier = "the-verifier-the-client-made-up"
    nonce = start_login(server, client_id, challenge=mcp._sha256_b64(verifier))

    # 2. GitHub calls back; the login is checked and the client's redirect
    #    receives a code.
    answer, _ = request(server, "GET",
                        f"/oauth/callback?code=gh-code&state={urllib.parse.quote(nonce)}")
    assert answer.status == 302
    back = urllib.parse.urlparse(answer.getheader("Location"))
    assert back.scheme == "http" and back.hostname == "localhost"
    code = urllib.parse.parse_qs(back.query)["code"][0]
    # No browser session: a cookie on this host would be a bearer token
    # every port of the host receives.
    assert answer.getheader("Set-Cookie") is None

    # 3. The client exchanges the code with its verifier (RFC 6749 4.1.3:
    # the exchange carries the client's own id and redirect URI).
    answer, payload = request(server, "POST", "/token",
                              body=urllib.parse.urlencode({"grant_type": "authorization_code",
                                                           "code": code,
                                                           "code_verifier": verifier,
                                                           "client_id": client_id,
                                                           "redirect_uri": "http://localhost:41111/callback"}),
                              headers={"Content-Type": "application/x-www-form-urlencoded"})
    assert answer.status == 200
    token = json.loads(payload)["access_token"]
    assert mcp.read_token(config.session_secret, token, time.time()) == "dev"

    # 4. The token opens the MCP endpoint.
    answer, payload = request(server, "POST", "/mcp",
                              body=json.dumps({"jsonrpc": "2.0", "id": 7, "method": "tools/list"}),
                              headers={"Content-Type": "application/json",
                                       "Authorization": f"Bearer {token}"})
    assert answer.status == 200
    assert json.loads(payload)["result"]["tools"]


def test_the_state_github_receives_is_a_short_nonce(server, monkeypatch):
    """The client's parameters must not travel through GitHub's state: a
    ~300-character state made GitHub mint codes it then refused at
    exchange (bad_verification_code). GitHub receives a short nonce."""
    _, payload = request(server, "POST", "/register",
                         body=json.dumps({"redirect_uris": ["http://localhost:41111/callback"]}),
                         headers={"Content-Type": "application/json"})
    client_id = json.loads(payload)["client_id"]
    nonce = start_login(server, client_id)
    assert len(nonce) < 64
    assert "http" not in nonce and "%" not in nonce


def test_a_verifier_that_does_not_match_is_refused(server, monkeypatch):
    monkeypatch.setattr(mcp, "github_login", lambda config, code: "dev")
    monkeypatch.setattr(mcp, "grafana_admission", lambda config, login: "")
    _, payload = request(server, "POST", "/register",
                         body=json.dumps({"redirect_uris": ["http://127.0.0.1:41111/callback"]}),
                         headers={"Content-Type": "application/json"})
    client_id = json.loads(payload)["client_id"]
    nonce = start_login(server, client_id, redirect_uri="http://127.0.0.1:41111/callback",
                        challenge=mcp._sha256_b64("right"))
    answer, _ = request(server, "GET",
                        f"/oauth/callback?code=x&state={urllib.parse.quote(nonce)}")
    code = urllib.parse.parse_qs(urllib.parse.urlparse(answer.getheader("Location")).query)["code"][0]
    answer, _ = request(server, "POST", "/token",
                        body=urllib.parse.urlencode({"grant_type": "authorization_code", "code": code,
                                                     "code_verifier": "wrong"}),
                        headers={"Content-Type": "application/x-www-form-urlencoded"})
    assert answer.status == 400


def test_a_refused_login_code_names_githubs_reason(config, monkeypatch):
    """The error carries GitHub's own reason, not a generic line: a burned
    code (bad_verification_code) and a wrong secret (incorrect_client_
    credentials) must be tellable apart from the browser."""
    class Refused:
        ok = True
        status_code = 200

        def json(self):
            return {"error": "bad_verification_code",
                    "error_description": "The code passed is incorrect or expired."}

    monkeypatch.setattr(mcp.requests, "post", lambda *args, **kwargs: Refused())
    with pytest.raises(mcp.AuthError, match="bad_verification_code"):
        mcp.github_login(config, "the-code")


def test_the_grafana_check_reads_a_separate_reachable_address(config, web):
    """The VPN-only Grafana name does not resolve on the monitoring host;
    the check goes through MCP_GRAFANA_API_URL (loopback there) while the
    links keep the public name."""
    reachable = mcp.Config(
        bind="127.0.0.1", port=0, exporter_url="http://exporter", grafana_url="https://grafana",
        grafana_api_url="https://127.0.0.1:3000", external_url="https://outside",
        github_client_id="cid", github_client_secret="secret",
        grafana_service_token="token", service_token="", session_secret="session-secret",
        github_api_url="https://gh", grafana_verify_tls=False,
    )
    web.add("https://127.0.0.1:3000/api/org/users", [grafana_user("dev")])
    assert mcp.grafana_admission(reachable, "dev") == ""
    assert all("127.0.0.1:3000" in call for call in web.calls)


def test_an_unreachable_grafana_is_an_error_not_a_crash(config, web, monkeypatch):
    """A DNS failure in the Grafana check must answer a clear error, not
    kill the request: the browser then reloaded the dead page and the
    consumed nonce read as 'the login state was broken'."""
    monkeypatch.setattr(
        mcp.requests, "get",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            mcp.requests.exceptions.ConnectionError("Failed to resolve 'osac-ci.redhat.com'")))
    with pytest.raises(mcp.AuthError, match="could not be reached"):
        mcp.grafana_admission(config, "dev")


def test_the_grafana_gate_reads_the_org_user_list(config, web):
    web.add("https://grafana/api/org/users", [grafana_user("dev", role="Admin"), grafana_user("other")])
    assert mcp.grafana_admission(config, "dev") == ""
    assert "no Grafana user" in mcp.grafana_admission(config, "stranger")


def test_a_disabled_grafana_user_is_refused(config, web):
    # Disabling the user is how access is taken away; the gate must follow it.
    web.add("https://grafana/api/org/users", [grafana_user("left-the-team", disabled=True)])
    assert "is disabled" in mcp.grafana_admission(config, "left-the-team")


def test_a_local_grafana_user_does_not_stand_for_a_github_login(config, web):
    # A local account that shares a GitHub account's name is not that account.
    web.add("https://grafana/api/org/users", [grafana_user("ops", labels=[])])
    assert "does not sign in with GitHub" in mcp.grafana_admission(config, "ops")


def test_a_grafana_that_hides_the_user_state_is_an_error(config, web):
    web.add("https://grafana/api/org/users", [{"login": "dev", "authLabels": ["GitHub"]}])
    with pytest.raises(mcp.AuthError, match="isDisabled"):
        mcp.grafana_admission(config, "dev")
    web.add("https://grafana/api/org/users", [{"login": "dev", "isDisabled": False}])
    with pytest.raises(mcp.AuthError, match="authLabels"):
        mcp.grafana_admission(config, "dev")


def test_a_refused_grafana_token_names_the_fix(config, web):
    web.add("https://grafana/api/org/users", {"message": "no"}, status=403)
    with pytest.raises(mcp.AuthError, match="Admin basic role"):
        mcp.grafana_admission(config, "dev")


def test_a_grafana_that_does_not_answer_is_an_error(config, web):
    web.add("https://grafana/api/org/users", {"message": "broken"}, status=502)
    with pytest.raises(mcp.AuthError, match="HTTP 502"):
        mcp.grafana_admission(config, "dev")


def test_a_login_without_a_grafana_user_is_refused(server, monkeypatch):
    monkeypatch.setattr(mcp, "github_login", lambda config, code: "stranger")
    monkeypatch.setattr(mcp, "grafana_admission",
                        lambda config, login: (_ for _ in ()).throw(AssertionError("looked up")))
    answer, payload = request(server, "GET", "/oauth/callback?code=gh&state=broken")
    assert answer.status == 400  # the broken state, before any lookup


def test_a_github_login_without_a_grafana_user_is_refused(server, monkeypatch):
    monkeypatch.setattr(mcp, "github_login", lambda config, code: "stranger")
    monkeypatch.setattr(mcp, "grafana_admission",
                        lambda config, login: f"the GitHub login {login} has no Grafana user on grafana")
    _, payload = request(server, "POST", "/register",
                         body=json.dumps({"redirect_uris": ["http://localhost:1/cb"]}),
                         headers={"Content-Type": "application/json"})
    client_id = json.loads(payload)["client_id"]
    nonce = start_login(server, client_id, redirect_uri="http://localhost:1/cb")
    answer, payload = request(server, "GET",
                              f"/oauth/callback?code=gh&state={urllib.parse.quote(nonce)}")
    assert answer.status == 403
    assert "no Grafana user" in json.loads(payload)["error"]


# -- the redirect, the client and the limits -------------------------------------------


def register(server, *uris):
    answer, payload = request(server, "POST", "/register", body=json.dumps({"redirect_uris": list(uris)}),
                              headers={"Content-Type": "application/json"})
    return answer, json.loads(payload)


def authorize(server, client_id, redirect_uri, verifier="the-verifier-the-client-made-up", headers=None):
    query = urllib.parse.urlencode({
        "response_type": "code", "client_id": client_id, "redirect_uri": redirect_uri,
        "code_challenge": mcp._sha256_b64(verifier), "code_challenge_method": "S256", "state": "st"})
    return request(server, "GET", f"/authorize?{query}", headers=headers)


@pytest.mark.parametrize("uri", [
    "http://evil.example\\@localhost/cb",      # Python reads host localhost, a browser evil.example
    "http://evil.example%5C@localhost/cb",
    "http://evil.example%5c@127.0.0.1:8080/cb",
    "http://user@localhost/cb",
    "http://localhost#@evil.example/",
    "https://localhost/cb",
    "http://localhost.evil.example/cb",
    "http://localhost:99999/cb",
    "http://local host/cb",
])
def test_a_redirect_that_is_not_plain_loopback_is_refused(uri):
    assert mcp.loopback_redirect(uri) is None


def test_the_backslash_redirect_can_be_neither_registered_nor_asked_for(server, config):
    """The login theft the review reproduced: a signed-in user's code sent to
    http://evil.example\\@localhost/cb, which a browser opens on evil.example."""
    answer, document = register(server, "http://evil.example\\@localhost/cb")
    assert answer.status == 400
    answer, document = register(server, "http://127.0.0.1/cb")
    answer, payload = authorize(server, document["client_id"], "http://evil.example\\@localhost/cb")
    assert answer.status == 400
    assert json.loads(payload)["error"] == "invalid_redirect_uri"


def test_authorize_admits_only_a_registered_redirect_on_any_port(server):
    _, document = register(server, "http://127.0.0.1:41111/callback")
    client_id = document["client_id"]
    assert authorize(server, client_id, "http://127.0.0.1:41111/callback")[0].status == 302
    # RFC 8252 7.3: a loopback client binds an ephemeral port at login time.
    assert authorize(server, client_id, "http://127.0.0.1:50999/callback")[0].status == 302
    assert authorize(server, client_id, "http://127.0.0.1:41111/elsewhere")[0].status == 400
    assert authorize(server, client_id, "http://localhost:41111/callback")[0].status == 400


def test_a_client_id_this_server_did_not_sign_is_unknown(server, config):
    _, document = register(server, "http://localhost/cb")
    prefix, payload, signature = document["client_id"].split(".")
    forged = f"{prefix}.{mcp._b64(json.dumps(['http://evil.example/cb']).encode())}.{signature}"
    for client_id in (forged, "plain-random-id", ""):
        answer, payload = authorize(server, client_id, "http://localhost/cb")
        assert answer.status == 400 and json.loads(payload)["error"] == "invalid_client"


def test_a_registration_survives_a_restart(server, config):
    # The client id carries its registration: a new process admits it.
    _, document = register(server, "http://localhost:41111/callback")
    mcp.McpHandler.state = mcp.McpState(config)
    assert authorize(server, document["client_id"], "http://localhost:41111/callback")[0].status == 302


def test_login_does_not_skip_github_on_a_cookie(server, config, monkeypatch):
    # The old session cookie minted codes without GitHub or Grafana; it is gone.
    _, document = register(server, "http://localhost:41111/callback")
    cookie = f"ci_observe_mcp_session={mcp.mint_token(config.session_secret, 'victim', time.time())}"
    answer, _ = authorize(server, document["client_id"], "http://localhost:41111/callback", headers={"Cookie": cookie})
    assert answer.getheader("Location").startswith("https://github.com/login/oauth/authorize")


def full_login(server, monkeypatch, redirect="http://localhost:41111/callback", verifier="v" * 43):
    monkeypatch.setattr(mcp, "github_login", lambda config, code: "dev")
    monkeypatch.setattr(mcp, "grafana_admission", lambda config, login: "")
    _, document = register(server, redirect)
    answer, _ = authorize(server, document["client_id"], redirect, verifier=verifier)
    nonce = urllib.parse.parse_qs(urllib.parse.urlparse(answer.getheader("Location")).query)["state"][0]
    answer, _ = request(server, "GET", f"/oauth/callback?code=gh&state={urllib.parse.quote(nonce)}")
    code = urllib.parse.parse_qs(urllib.parse.urlparse(answer.getheader("Location")).query)["code"][0]
    return document["client_id"], code


def exchange(server, **form):
    answer, payload = request(server, "POST", "/token", body=urllib.parse.urlencode(form),
                              headers={"Content-Type": "application/x-www-form-urlencoded"})
    return answer, json.loads(payload)


def test_the_code_is_exchanged_only_by_its_client_and_redirect(server, monkeypatch):
    verifier = "v" * 43
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier,
                                client_id="someone-else")
    assert answer.status == 400 and document["error"] == "invalid_grant"
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier,
                                redirect_uri="http://localhost:41111/other")
    assert answer.status == 400
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier,
                                client_id=client_id, redirect_uri="http://localhost:41111/callback")
    assert answer.status == 200 and document["access_token"]


def raw(server, data, wait=3.0):
    """Send bytes on a fresh connection; return what came back before it
    closed or `wait` passed."""
    sock = socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=wait)
    sock.sendall(data)
    received = b""
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            received += chunk
    except TimeoutError:
        pass
    finally:
        sock.close()
    return received


def test_an_oversized_body_is_refused_unread(server):
    # The review's case: 4 GB declared without a token held a thread waiting for it.
    started = time.monotonic()
    answer = raw(server, b"POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Length: 4000000000\r\n\r\n{")
    assert answer.startswith(b"HTTP/1.1 413")
    assert b"Connection: close" in answer
    assert time.monotonic() - started < 2


@pytest.mark.parametrize(("headers", "status"), [
    (b"Content-Length: lots\r\n", b"400"),
    (b"Transfer-Encoding: chunked\r\n", b"411"),
])
def test_a_body_of_unknown_length_is_refused(server, headers, status):
    answer = raw(server, b"POST /register HTTP/1.1\r\nHost: x\r\n" + headers + b"\r\n")
    assert answer.startswith(b"HTTP/1.1 " + status)


def test_a_silent_connection_is_dropped(server, monkeypatch):
    monkeypatch.setattr(mcp.McpHandler, "timeout", 1)
    started = time.monotonic()
    answer = raw(server, b"POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n{", wait=5)
    assert time.monotonic() - started < 4  # closed by the server, not by the client's patience
    assert not answer.startswith(b"HTTP/1.1 200")


def test_connections_past_the_limit_are_closed_at_once(config):
    mcp.McpHandler.state = mcp.McpState(config)
    httpd = mcp.McpServer(("127.0.0.1", 0), mcp.McpHandler, limit=1)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        holder = socket.create_connection(("127.0.0.1", httpd.server_address[1]), timeout=3)
        holder.sendall(b"POST /mcp HTTP/1.1\r\nHost: x\r\n")  # occupies the one slot
        time.sleep(0.3)
        second = socket.create_connection(("127.0.0.1", httpd.server_address[1]), timeout=3)
        second.sendall(b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
        assert second.recv(100) == b""  # closed without an answer
        second.close()
        holder.close()
    finally:
        httpd.shutdown()


def test_registrations_keep_no_state(server):
    for _ in range(50):
        register(server, "http://localhost/cb")
    assert not hasattr(mcp.McpHandler.state, "clients")


def test_logins_in_flight_are_bounded(server, monkeypatch):
    monkeypatch.setattr(mcp, "MAX_LOGINS_IN_FLIGHT", 2)
    monkeypatch.setattr(mcp, "AUTHORIZES", {})
    _, document = register(server, "http://localhost/cb")
    statuses = [authorize(server, document["client_id"], "http://localhost/cb")[0].status for _ in range(3)]
    assert statuses == [302, 302, 503]


def test_codes_in_flight_are_bounded(monkeypatch):
    monkeypatch.setattr(mcp, "MAX_CODES_IN_FLIGHT", 1)
    monkeypatch.setattr(mcp, "CODES", {})
    assert mcp.mint_code("dev", "c", "http://localhost/cb", "client", 1000.0)
    assert mcp.mint_code("dev", "c", "http://localhost/cb", "client", 1000.0) is None
    # An expired code makes room.
    assert mcp.mint_code("dev", "c", "http://localhost/cb", "client", 1000.0 + mcp.CODE_SECONDS + 1)


def test_a_content_length_of_thousands_of_digits_is_refused_not_crashed(server):
    # isdigit() passes it; int() refuses it. The answer must be a status,
    # not a dropped connection.
    answer = raw(server, b"POST /mcp HTTP/1.1\r\nHost: x\r\nContent-Length: "
                    + b"9" * 5000 + b"\r\n\r\n")
    assert answer.startswith(b"HTTP/1.1 400")


def test_non_ascii_tokens_clients_and_verifiers_are_refused_not_crashed(server, config, monkeypatch):
    """A header is latin-1: a non-ASCII bearer token, client id or code
    verifier would make the digest comparisons raise TypeError. Each is
    answered, and the verifier one is a mismatch, not a crash (the code
    is spent either way: PKCE codes are one use)."""
    answer, payload = request(server, "POST", "/mcp", headers={"Authorization": "Bearer dev.1800000000.\xe9"})
    assert answer.status == 401

    _, document = register(server, "http://localhost/cb")
    answer, payload = authorize(server, "c1.W10.\xe9" * 3, "http://localhost/cb")
    assert answer.status == 400 and json.loads(payload)["error"] == "invalid_client"

    monkeypatch.setattr(mcp, "github_login", lambda config, code: "dev")
    monkeypatch.setattr(mcp, "grafana_admission", lambda config, login: "")
    client_id, code = full_login(server, monkeypatch)
    answer, document = exchange(server, grant_type="authorization_code", code=code,
                                code_verifier="v" * 42 + "\xe9", client_id=client_id,
                                redirect_uri="http://localhost:41111/callback")
    assert answer.status == 400 and document["error"] == "invalid_grant"


def test_a_deeply_nested_body_is_refused_not_crashed(server, config):
    answer, payload = request(server, "POST", "/register", body="[" * 500000,
                              headers={"Content-Type": "application/json"})
    assert answer.status == 400 and json.loads(payload)["error"] == "invalid_client_metadata"
    token = mcp.mint_token(config.session_secret, "dev", time.time())
    answer, payload = request(server, "POST", "/mcp", body="[" * 500000,
                              headers={"Content-Type": "application/json",
                                       "Authorization": f"Bearer {token}"})
    assert answer.status == 400 and json.loads(payload)["error"]["code"] == -32700


def test_a_github_network_blip_mid_login_is_an_error_not_a_crash(server, monkeypatch):
    """The reviewer's case: GitHub times out while exchanging the code; the
    nonce is spent, but the answer names GitHub instead of dropping the
    connection."""
    monkeypatch.setattr(mcp, "github_login",
                        lambda config, code: (_ for _ in ()).throw(
                            mcp.AuthError("GitHub could not be reached to exchange the login code: timeout")))
    _, document = register(server, "http://localhost:41111/callback")
    answer, _ = authorize(server, document["client_id"], "http://localhost:41111/callback")
    nonce = urllib.parse.parse_qs(urllib.parse.urlparse(answer.getheader("Location")).query)["state"][0]
    answer, payload = request(server, "GET", f"/oauth/callback?code=gh&state={urllib.parse.quote(nonce)}")
    assert answer.status == 400
    assert "GitHub could not be reached" in json.loads(payload)["error"]


def test_a_redirect_with_a_bare_fragment_delimiter_is_refused():
    # The parser drops an empty fragment; the code would be appended after
    # "#" where the loopback server never sees it.
    assert mcp.loopback_redirect("http://localhost/cb#") is None


def test_the_token_and_client_signature_domains_are_apart(config):
    token = mcp.mint_token(config.session_secret, "client", time.time())
    prefix, payload, signature = token.split(".")
    forged = f"c1.{payload}.{signature}"
    assert mcp.read_client_id(config.session_secret, forged) is None


def test_the_token_exchange_requires_its_client_and_checks_a_redirect_it_is_sent(server, monkeypatch):
    """A public client names itself with its id (RFC 6749 4.1.3, OAuth 2.1
    alike): leaving it out is a refusal. The redirect URI is checked when
    sent and may be left out: OAuth 2.1 (10.2), which MCP's authorization
    builds on, drops it from the token request, and a client that follows
    only 2.1 does not send it."""
    verifier = "v" * 43
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier)
    assert answer.status == 400 and document["error"] == "invalid_grant"
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier,
                                client_id=client_id)
    assert answer.status == 200 and document["access_token"]
    client_id, code = full_login(server, monkeypatch, verifier=verifier)
    answer, document = exchange(server, grant_type="authorization_code", code=code, code_verifier=verifier,
                                client_id=client_id, redirect_uri="http://localhost:41111/elsewhere")
    assert answer.status == 400 and document["error"] == "invalid_grant"


class Answered:
    """A GitHub answer for github_login: a status and a body that json()
    returns, or raises when it is not JSON (requests raises its
    JSONDecodeError, a RequestException and a ValueError at once)."""

    def __init__(self, status, payload=None, not_json=False):
        self.status_code = status
        self.ok = 200 <= status < 300
        self._payload = payload
        self._not_json = not_json

    def json(self):
        if self._not_json:
            raise mcp.requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0)
        return self._payload


@pytest.mark.parametrize(("post", "get", "message"), [
    (mcp.requests.exceptions.ConnectionError("reset"), None, "could not be reached to exchange the login code"),
    (Answered(200, not_json=True), None, "token exchange with something other than JSON"),
    (Answered(200, payload=["not", "an", "object"]), None, "JSON that is not an object"),
    (Answered(200, payload={"access_token": "t"}), mcp.requests.exceptions.Timeout("slow"),
     "could not be reached to say who logged in"),
    (Answered(200, payload={"access_token": "t"}), Answered(200, not_json=True),
     "user lookup with something other than JSON"),
])
def test_github_login_answers_every_github_failure_with_an_auth_error(config, monkeypatch, post, get, message):
    def answer(result):
        def call(*args, **kwargs):
            if isinstance(result, BaseException):
                raise result
            return result
        return call
    monkeypatch.setattr(mcp.requests, "post", answer(post))
    monkeypatch.setattr(mcp.requests, "get", answer(get))
    with pytest.raises(mcp.AuthError, match=message):
        mcp.github_login(config, "code")


@pytest.mark.parametrize(("tool", "kind", "key"), [("time_phases", "time", "phases"), ("waits", "waits", "waits")])
def test_the_time_tools_read_their_documents_rows(config, web, tool, kind, key):
    """Where the time goes, by phase and by product wait: the exporter's
    time and waits documents, which no tool served before 2026-11-22."""
    web.add(f"http://exporter/api/ci-observe/{kind}?days=7&suite=vmaas&trigger=merge_queue&repo=osac",
            {key: [{"name": "install", "median_s": 960}], "about": [{"population": "p"}], "notes": []})
    answer = tool_call(config, tool, {"suite": "vmaas", "trigger": "merge_queue", "repo": "osac", "days": 7})
    assert answer["rows"] == [{"name": "install", "median_s": 960}]
    assert "/d/ci-observe-time/" in answer["grafana_url"]


def test_a_grafana_null_authlabels_is_a_local_account_not_a_broken_answer(config, web):
    # Grafana 13 answers null for a user with no provider entry.
    web.add("https://grafana/api/org/users",
            [{"login": "ops", "isDisabled": False, "authLabels": None}])
    assert "does not sign in with GitHub" in mcp.grafana_admission(config, "ops")


def test_the_callback_log_line_leaves_out_the_login_code(caplog, server, monkeypatch):
    with caplog.at_level("INFO", logger="ci_observe_mcp"):
        request(server, "GET", "/oauth/callback?code=secret-github-code&state=nonce")
    assert "secret-github-code" not in caplog.text
