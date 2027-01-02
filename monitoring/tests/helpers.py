"""Fakes and record builders shared by the monitoring/scripts unit tests."""

from __future__ import annotations

import re
from contextlib import contextmanager
from datetime import datetime, timezone
from importlib import util as importlib_util
from http.server import ThreadingHTTPServer
from pathlib import Path
from sys import modules as sys_modules
from threading import Thread

import requests
import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"


def load_script(name: str, filename: str | None = None):
    """Load a monitoring script as a module, once per session.

    The scripts are run directly, not imported as a package, and a second
    load would re-register a module's Prometheus metrics and fail.
    """
    if name in sys_modules:
        return sys_modules[name]
    spec = importlib_util.spec_from_file_location(name, SCRIPTS_DIR / (filename or f"{name}.py"))
    module = importlib_util.module_from_spec(spec)
    sys_modules[name] = module
    spec.loader.exec_module(module)
    return module


def setup_arrays(text: str, name: str) -> list[str]:
    """The quoted entries of one array of monitoring-setup.sh."""
    match = re.search(rf"(?ms)^{name}=\((.*?)^\)", text)
    assert match, f"{name} is not an array of monitoring-setup.sh"
    return re.findall(r'"([^"]+)"', match.group(1))


@contextmanager
def serve_forever(handler):
    """Run one HTTP handler on a loopback port until the block exits."""
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        yield httpd
    finally:
        httpd.shutdown()
        httpd.server_close()


def rows(exporter, sql, *args):
    """The exporter's rows for one query, as plain dicts."""
    with exporter._db() as conn:
        return [dict(r) for r in conn.execute(sql, args).fetchall()]


@pytest.fixture
def W(wfe):
    """The exporter class, for building one on a custom DB."""
    return wfe.WorkflowExporter


@pytest.fixture
def R(wfe):
    """Builds a route under /repos/<org>/."""
    return lambda path: f"/repos/{wfe.ORG}/{path}"


class FakeSources:
    """Stands in for the registry's three sources: Prometheus, Loki and
    the info metrics query.

    `prometheus`, `loki` and `info` are the values/series each source
    returns; `failures` maps a source name to the HTTP status that source
    should fail with. Every request is recorded so a test can prove the
    request path never made one.
    """

    def __init__(self):
        self.prometheus = []
        self.loki = []
        self.info = []
        self.failures = {}
        self.calls = []

    def get(self, url, timeout=None, headers=None):
        self.calls.append(url)
        if "/loki/api/v1/label/" in url:
            source = "loki"
        elif "/api/v1/label/" in url:
            source = "prometheus"
        elif "/api/v1/query" in url:
            source = "info"
        else:
            return FakeResponse(404, text=f"unknown url {url}")
        if source in self.failures:
            return FakeResponse(self.failures[source], text=f"{source} is down")
        if source == "info":
            data = {
                "resultType": "vector",
                "result": [
                    {"metric": labels, "value": [datetime.now(timezone.utc).timestamp(), "1"]}
                    for labels in self.info
                ],
            }
        else:
            data = list(getattr(self, source))
        return FakeResponse(200, payload={"status": "success", "data": data})

    def count(self, source):
        needles = {
            "prometheus": "/api/v1/label/",
            "loki": "/loki/api/v1/label/",
            "info": "/api/v1/query",
        }
        return sum(1 for url in self.calls if needles[source] in url)


@pytest.fixture
def sources(exporter, wfe, monkeypatch):
    """The fake registry sources. Depends on the exporter fixture so its
    patch of requests.get is applied after the fake GitHub's."""
    fake = FakeSources()
    monkeypatch.setattr(wfe.requests, "get", fake.get)
    return fake


@pytest.fixture
def registry(exporter, sources):
    return exporter._captures


class FakeResponse:
    """The subset of requests.Response the scripts use."""

    def __init__(self, status=200, payload=None, headers=None, next_url=None, text="", content=None):
        self.status_code = status
        self.ok = 200 <= status < 300
        self._payload = payload
        self.headers = headers or {}
        self.links = {"next": {"url": next_url}} if next_url else {}
        self.text = text
        # Binary body for streamed downloads (artifact zips); defaults to
        # the text so a FakeResponse built either way reads the same.
        self.content = content if content is not None else text.encode()

    def json(self):
        return self._payload

    def iter_content(self, chunk_size=None):
        yield self.content

    def close(self):
        pass

    def raise_for_status(self):
        if not self.ok:
            raise requests.exceptions.HTTPError(f"HTTP {self.status_code}", response=self)


class FakeGitHub:
    """Routes requests.get by URL. A route is the URL without API_URL, and
    its value is a FakeResponse, a list of them (returned in turn, the last
    one repeating), or an exception instance to raise. Unrouted URLs get a
    404."""

    def __init__(self, api_url):
        self.api_url = api_url
        self.routes = {}
        self.calls = []
        self.posts = []

    def add(self, path, *responses):
        self.routes[path] = list(responses)

    def get(self, url, headers=None, timeout=None, stream=False):
        path = url.removeprefix(self.api_url)
        self.calls.append(path)
        queue = self.routes.get(path)
        if not queue:
            return FakeResponse(404, text="not routed")
        result = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(result, BaseException):
            raise result
        return result

    def count(self, path):
        return self.calls.count(path)

    def add_graphql(self, repo, number, *responses):
        """Route the lifecycle GraphQL query for one pull request."""
        self.routes[f"graphql:{repo}#{number}"] = list(responses)

    def post(self, url, body=None, json=None, headers=None, timeout=None):
        """A GraphQL POST, routed by the repository and pull request in its
        variables. POSTs are kept apart from `calls`, which counts the REST
        budget. Called as requests.post(url, json=...) or as an API
        object's _post(url, body)."""
        variables = (body or json or {}).get("variables") or {}
        key = f"graphql:{variables.get('name')}#{variables.get('number')}"
        self.posts.append(key)
        queue = self.routes.get(key)
        if not queue:
            return FakeResponse(404, text="not routed")
        result = queue.pop(0) if len(queue) > 1 else queue[0]
        if isinstance(result, BaseException):
            raise result
        return result


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def make_job(**overrides):
    """A stored job record with sensible defaults, for _upsert_job."""
    job = {
        "id": 1,
        "repo": "osac",
        "workflow": "E2E VMaaS",
        "display_name": "osac / E2E VMaaS",
        "category": "e2e",
        "branch": "main",
        "pr_url": "",
        "pr_display": "",
        "status": "success",
        "conclusion": "success",
        "event": "pull_request",
        "trigger": "PR #1",
        "duration_s": 600,
        "duration": "10m 0s",
        "actor": "dev",
        "url": "https://github.com/x",
        "created_at": "2026-10-10T10:00:00Z",
        "updated_at": "2026-10-10T10:10:00Z",
        "run_number": 1,
        "run_attempt": 1,
        "failed_step": "",
        "failure_reason": None,
        "runner_name": "",
        "head_sha": "",
        "steps": [],
    }
    job.update(overrides)
    return job


def make_run(**overrides):
    """A raw GitHub workflow-run object."""
    run = {
        "id": 100,
        "name": "E2E VMaaS",
        "event": "pull_request",
        "status": "completed",
        "conclusion": "success",
        "head_branch": "feature",
        "head_sha": "9f1c2ab37d54e6f0a1b2c3d4e5f60718293a4b5c",
        "pull_requests": [{"number": 7}],
        "actor": {"login": "dev"},
        "html_url": "https://github.com/osac-project/osac/actions/runs/100",
        "created_at": "2026-10-10T10:00:00Z",
        "run_started_at": "2026-10-10T10:00:00Z",
        "updated_at": "2026-10-10T10:30:00Z",
        "run_number": 5,
        "run_attempt": 1,
    }
    run.update(overrides)
    return run


def make_step(name, conclusion="success", start="2026-10-10T10:00:00Z", end="2026-10-10T10:01:00Z"):
    return {"name": name, "status": "completed", "conclusion": conclusion,
            "started_at": start, "completed_at": end}


def make_gh_job(name="e2e", conclusion="success", steps=None, runner="box-runner-01"):
    return {"name": name, "conclusion": conclusion, "steps": steps or [], "runner_name": runner}
