"""Recover CI Observe data whose first reader missed it.

Test results are the only copy of a run's per-test outcomes once GitHub
removes its artifacts. The hourly reader knows the artifact names today's
workflows use. This module is the second path: it asks that reader first,
then inventories every artifact on the run and, when that finds nothing, the
whole private artifact repository. Any artifact name is a candidate, because
a workflow rename must not turn a recoverable run into a permanent gap.

Recovery never writes a zero-test success. A run with no artifact at all is
terminal with the inventories and reason recorded. A failed download stays
pending, so the next pass can try again. A readable but unusable bundle is
terminal with its reason, never a passing test run.
"""

from __future__ import annotations

import argparse
import inspect
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
import zipfile
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_logs as logs
import ci_observe_phases as phases
import ci_observe_spans as spans
import ci_observe_trends as trends
import github_credentials
import rc_fingerprint
import requests
from ci_observe_capture_view import CIObserveCaptureView, TempoBusy, TempoError, TempoMissing, TempoTooLarge
from ci_observe_logs import JobLogUnavailable
from ci_observe_run_evidence import (
    API_URL,
    ORG,
    PRIVATE_ARTIFACT_REPO,
    SUITE_ARTIFACTS,
    TOKEN_FIX,
    ArtifactGone,
    CIObserveRunEvidence,
    GitHubBudget,
    GitHubRateLimited,
    GitHubRefused,
    artifact_is_variant,
    rate_limit_refusal,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

TOKEN = os.getenv("PRIVATE_GITHUB_TOKEN")

# The HTTP retry policy lives with the job-log lane that needs it; recovery
# uses the same one through its injected clients.
request_with_retries = logs.request_with_retries


def _at_reserve(budget):
    """Whether the shared budget is at or below the configured reserve."""
    remaining = getattr(budget, "remaining", None)
    reserve = getattr(budget, "reserve", None)
    return remaining is not None and reserve is not None and remaining <= reserve


@dataclass(frozen=True)
class ArtifactRef:
    """One artifact in a run's repository or the private repository."""

    repo: str
    run_id: str
    artifact_id: int
    name: str
    expired: bool
    size_in_bytes: int
    archive_download_url: str
    source: str  # run or private


@dataclass(frozen=True)
class RecoveryReport:
    """What one recovery pass did, per run and in total."""

    store: str = "test_results"
    attempted: int = 0
    recovered: int = 0
    terminal: int = 0
    pending: int = 0
    details: dict = field(default_factory=dict)


@dataclass(frozen=True)
class CoverageResponse:
    """The small response surface the independent verifier reads.

    A GitHub listing can span several pages. The adapter returns one response
    whose JSON holds every page, with the first page's headers, so a caller
    never sees a partial listing presented as a complete one.
    """

    status_code: int
    payload: object
    headers: dict

    @property
    def ok(self):
        return 200 <= self.status_code < 300

    def json(self):
        return self.payload


# The coverage reader shares the exporter's GitHub token. A separate variable
# names the reserve only when an operator wants coverage to stop elsewhere.
COVERAGE_GITHUB_RESERVE = int(
    os.getenv("CI_OBSERVE_COVERAGE_GITHUB_RESERVE", str(trends.GITHUB_RESERVE))
)


class CoverageGitHub:
    """The GitHub reads the coverage verifier and recovery need.

    One object serves three callers: the daily run-registry proof, the closed
    pull-request population, and direct reads of stored pull requests that a
    listing did not name. Every request passes the shared budget gate and
    feeds its rate-limit headers back into that budget. A conditional run
    listing sends If-None-Match and leaves a 304 as a 304: the verifier alone
    decides whether its cached day may answer for it.
    """

    def __init__(self, token=None, budget=None, reserve=None, fetch=None,
                 org=ORG, api_url=API_URL):
        self._given_token = token
        self.budget = budget if budget is not None else GitHubBudget(
            COVERAGE_GITHUB_RESERVE if reserve is None else reserve
        )
        self._fetch = fetch or requests.get
        self.org = org
        self.api_url = api_url.rstrip("/")

    @property
    def token(self):
        if self._given_token is not None:
            return self._given_token
        return github_credentials.token(TOKEN)

    @property
    def headers(self):
        token = self.token
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return headers

    def _get(self, url, label, etag=None):
        if _at_reserve(self.budget):
            raise GitHubRateLimited(self.budget.describe())
        headers = self.headers
        if etag:
            headers["If-None-Match"] = etag
        try:
            response = self._fetch(url, headers=headers, timeout=60)
        except requests.exceptions.RequestException as error:
            raise GitHubRefused(f"{label} failed: {error}") from None
        self.budget.observe(response)
        return response

    @staticmethod
    def _next_url(response):
        links = getattr(response, "links", None) or {}
        return (links.get("next") or {}).get("url")

    def _url(self, path, query=None):
        url = f"{self.api_url}{path}"
        if query:
            url += "?" + urlencode(query)
        return url

    def list_runs(self, repo, since, until, etag=None):
        """Every in-scope run created in one UTC day, or the raw refusal.

        A 304 is meaningful only to the verifier's cache, so it is returned
        unchanged. A 200 is followed through every page and returned as one
        complete workflow_runs document. Any other status is returned to the
        verifier, which records a failed proof instead of an empty day.
        """
        if not since or not until:
            raise ValueError("the run listing needs both ends of its window")
        url = self._url(
            f"/repos/{self.org}/{repo}/actions/runs",
            {"created": f"{since}..{until}", "per_page": 100},
        )
        first = self._get(url, f"listing the runs of {self.org}/{repo}", etag)
        if first.status_code != 200:
            return first
        payload = first.json()
        if not isinstance(payload, dict) or not isinstance(
            payload.get("workflow_runs"), list
        ):
            # The verifier turns a malformed 200 into a failed proof; a
            # partial or surprising body is not an empty day.
            return first
        runs = list(payload["workflow_runs"])
        next_url = self._next_url(first)
        seen = {url}
        while next_url:
            if next_url in seen:
                raise GitHubRefused(
                    f"the run listing of {self.org}/{repo} repeats {next_url}"
                )
            seen.add(next_url)
            page = self._get(next_url, f"listing the runs of {self.org}/{repo}")
            if page.status_code != 200:
                raise GitHubRefused(
                    f"listing the runs of {self.org}/{repo} answered"
                    f" HTTP {page.status_code} on a later page"
                )
            body = page.json()
            if not isinstance(body, dict) or not isinstance(
                body.get("workflow_runs"), list
            ):
                raise GitHubRefused(
                    f"listing the runs of {self.org}/{repo} returned a"
                    " malformed page"
                )
            runs.extend(body["workflow_runs"])
            next_url = self._next_url(page)
        return CoverageResponse(
            status_code=200,
            payload={"workflow_runs": runs},
            headers=dict(getattr(first, "headers", None) or {}),
        )

    def list_closed_pulls(self, repo, since=None):
        """The closed pull requests of one repository, newest update first.

        ``since`` bounds the walk: the listing is sorted by update time, so
        once a page ends before that instant no later page can hold a pull
        request closed inside the verifier's window. A failed listing is an
        error or None, never an empty repository.
        """
        url = self._url(
            f"/repos/{self.org}/{repo}/pulls",
            {
                "state": "closed",
                "sort": "updated",
                "direction": "desc",
                "per_page": 100,
            },
        )
        if since is not None and not isinstance(since, datetime):
            parsed_since = phases.parse_time(since)
            if parsed_since is None:
                raise ValueError(f"invalid closed pull request cutoff: {since!r}")
            since = parsed_since
        found = []
        seen = set()
        while url:
            if url in seen:
                raise GitHubRefused(
                    f"the closed pull request listing of {repo} repeats {url}"
                )
            seen.add(url)
            response = self._get(
                url, f"listing the closed pull requests of {self.org}/{repo}"
            )
            if response.status_code in (404, 410):
                return None
            if response.status_code != 200:
                limited = rate_limit_refusal(
                    response, f"{self.org}/{repo}", "the closed pull request listing"
                )
                if limited is not None:
                    raise limited
                raise GitHubRefused(
                    f"listing the closed pull requests of {self.org}/{repo}"
                    f" answered HTTP {response.status_code}"
                )
            page = response.json()
            if not isinstance(page, list) or not all(
                isinstance(pull, dict) for pull in page
            ):
                raise GitHubRefused(
                    f"the closed pull request listing of {self.org}/{repo}"
                    " is not a list"
                )
            found.extend(page)
            if since is not None and page:
                oldest = page[-1].get("updated_at") or ""
                parsed = phases.parse_time(oldest)
                if parsed is not None and parsed < since:
                    break
            url = self._next_url(response)
        return found

    def direct_pull(self, repo, number):
        """One pull request's raw record, or None when GitHub has none."""
        response = self._get(
            self._url(f"/repos/{self.org}/{repo}/pulls/{int(number)}"),
            f"reading {self.org}/{repo}#{number}",
        )
        if response.status_code in (404, 410):
            return None
        if response.status_code != 200:
            limited = rate_limit_refusal(
                response, f"{self.org}/{repo}", f"pull request #{number}"
            )
            if limited is not None:
                raise limited
            raise GitHubRefused(
                f"reading {self.org}/{repo}#{number} answered"
                f" HTTP {response.status_code}"
            )
        pull = response.json()
        if not isinstance(pull, dict):
            raise GitHubRefused(
                f"reading {self.org}/{repo}#{number} returned no pull request"
            )
        return pull


# The names callers and tests use for the production adapter.
GitHubClient = CoverageGitHub
ProductionGitHub = CoverageGitHub


def recover_pull_requests(conn: sqlite3.Connection, prs, days: int, now: datetime,
                          dry_run: bool = False) -> RecoveryReport:
    """Run the full pull-request backfill and report its counts.

    Pull requests have their own store and population. The backfill lists
    the whole retention window, so a pull request an earlier incremental
    pass missed is read again. A dry run must not write prs.db, and the
    backfill has no dry-run mode, so it is not called at all.
    """
    if dry_run:
        return RecoveryReport(store="pull_requests", details={"dry_run": True})
    summary = prs.backfill(days=days, mode="full")
    if not isinstance(summary, dict):
        raise TypeError(
            "the pull request backfill summary must be a dict,"
            f" got {type(summary).__name__}"
        )
    required = ("prs_stored", "prs_failed", "listing_complete")
    missing = [name for name in required if name not in summary]
    if missing:
        raise ValueError(
            "the pull request backfill summary is missing "
            + ", ".join(missing)
        )
    stored = summary["prs_stored"]
    failed = summary["prs_failed"]
    listing_complete = summary["listing_complete"]
    for name, value in (("prs_stored", stored), ("prs_failed", failed)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(
                f"the pull request backfill summary field {name} must be a"
                f" non-negative integer, got {value!r}"
            )
    if not isinstance(listing_complete, bool):
        raise ValueError(
            "the pull request backfill summary field listing_complete must"
            f" be a boolean, got {listing_complete!r}"
        )
    pending = failed
    if not listing_complete:
        # A window that was not fully listed is not complete, even if every
        # pull request it did list is stored.
        pending += 1
    details = {"backfill": summary}
    return RecoveryReport(
        store="pull_requests",
        # A skipped row was already stored by an earlier pass; it is not
        # work this pass attempted.
        attempted=stored + failed,
        recovered=stored,
        terminal=0,
        pending=pending,
        details=details,
    )


class ArtifactClient:
    """The artifact inventory of one recovery pass.

    The private repository is listed in full once and cached for the life of
    the client. The run inventory is read per run. Both listings follow
    GitHub's pagination, so an artifact is not missed because it is on the
    second page.
    """

    def __init__(self, token=None, org=ORG, reserve=None):
        self._given_token = token
        self.org = org
        self.api_url = API_URL
        self.budget = GitHubBudget(trends.GITHUB_RESERVE if reserve is None else reserve)
        self.NATIVE_MAX_DOWNLOAD_BYTES = CIObserveRunEvidence.NATIVE_MAX_DOWNLOAD_BYTES
        self._evidence = CIObserveRunEvidence(self)
        self._private_cache = None

    @property
    def token(self):
        if self._given_token is not None:
            return self._given_token
        return github_credentials.token(TOKEN)

    @property
    def headers(self):
        token = self.token
        if not token:
            return {}
        return {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def _update_rate_limit(self, response):
        self.budget.observe(response)

    def _get(self, url, label):
        if _at_reserve(self.budget):
                raise GitHubRateLimited(self.budget.describe())
        try:
            response = requests.get(url, headers=self.headers, timeout=60)
        except requests.exceptions.RequestException as error:
            raise GitHubRefused(f"{label} failed: {error}") from None
        self.budget.observe(response)
        limited = rate_limit_refusal(response, "GitHub", label)
        if limited is not None:
            raise limited
        if response.status_code in (404, 410):
            raise ArtifactGone(f"{label} answered HTTP {response.status_code}")
        if not response.ok:
            raise GitHubRefused(f"{label} answered HTTP {response.status_code}")
        return response

    def _artifact_page(self, url, label):
        response = self._get(url, label)
        try:
            payload = response.json()
        except ValueError:
            payload = None
        artifacts = payload.get("artifacts") if isinstance(payload, dict) else None
        if not isinstance(artifacts, list) or not all(
            isinstance(artifact, dict) for artifact in artifacts
        ):
            raise GitHubRefused(f"{label} answered something that is not an artifact listing")
        links = getattr(response, "links", None) or {}
        next_url = (links.get("next") or {}).get("url")
        return artifacts, next_url

    def _inventory(self, url, label):
        artifacts = []
        seen_pages = set()
        while url:
            if url in seen_pages:
                raise GitHubRefused(f"{label} pagination repeats {url}")
            seen_pages.add(url)
            page, url = self._artifact_page(url, label)
            artifacts.extend(page)
        return artifacts

    @staticmethod
    def _run_id_from_name(name):
        match = re.search(r"(?<!\d)(\d+)(?!\d)", name or "")
        return match.group(1) if match else ""

    def _ref(self, artifact, repo, run_id, source):
        name = artifact.get("name")
        if not name:
            raise GitHubRefused(f"an artifact of {repo} has no name")
        if source == "run":
            artifact_run_id = str(run_id)
        else:
            workflow_run = artifact.get("workflow_run")
            artifact_run_id = ""
            if isinstance(workflow_run, dict) and workflow_run.get("id") is not None:
                artifact_run_id = str(workflow_run["id"])
            if not artifact_run_id:
                artifact_run_id = self._run_id_from_name(name)
        return ArtifactRef(
            repo=repo,
            run_id=artifact_run_id,
            artifact_id=int(artifact.get("id") or 0),
            name=name,
            expired=bool(artifact.get("expired")),
            size_in_bytes=int(artifact.get("size_in_bytes") or 0),
            archive_download_url=artifact.get("archive_download_url") or "",
            source=source,
        )

    def run_artifacts(self, repo: str, run_id: str) -> list[ArtifactRef]:
        """Every artifact on one run, in the run's own repository."""
        label = f"run {run_id} of {self.org}/{repo}"
        url = (
            f"{self.api_url}/repos/{self.org}/{repo}/actions/runs/{run_id}"
            "/artifacts?per_page=100"
        )
        return [
            self._ref(artifact, repo, run_id, "run")
            for artifact in self._inventory(url, f"listing {label}")
        ]

    def private_artifacts(self) -> list[ArtifactRef]:
        """The whole private artifact repository listing, cached for the pass."""
        if self._private_cache is not None:
            return list(self._private_cache)
        label = f"{self.org}/{PRIVATE_ARTIFACT_REPO}"
        url = (
            f"{self.api_url}/repos/{self.org}/{PRIVATE_ARTIFACT_REPO}"
            "/actions/artifacts?per_page=100"
        )
        try:
            artifacts = self._inventory(url, f"listing {label}")
        except ArtifactGone as error:
            # The private repository is not optional. A 404 here means the
            # token cannot see it, not that it holds no artifacts.
            raise GitHubRefused(
                f"{label}: {error}. "
                + TOKEN_FIX.format(org=self.org, repo=PRIVATE_ARTIFACT_REPO)
            ) from None
        self._private_cache = [
            self._ref(artifact, PRIVATE_ARTIFACT_REPO, "", "private")
            for artifact in artifacts
        ]
        return list(self._private_cache)

    def download(self, ref: ArtifactRef) -> bytes | None:
        """The artifact's bytes, or None when a bounded read cannot hold it.

        HTTP refusals and network failures raise: they say nothing about the
        run, so recovery must not turn one into a terminal zero-test answer.
        """
        if not ref.archive_download_url:
            return None
        if _at_reserve(self.budget):
                raise GitHubRateLimited(self.budget.describe())
        data, reason = self._evidence._download_artifact(ref.archive_download_url)
        if data is not None:
            return data
        if reason == "too_large":
            return None
        if "HTTP 404" in (reason or "") or "HTTP 410" in (reason or ""):
            raise ArtifactGone(f"{ref.name}: {reason}")
        raise GitHubRefused(f"downloading {ref.name} failed: {reason}")


def _run_id(run):
    value = str(run.get("run_id") or "")
    if not value:
        raise ValueError(f"a run has no run_id: {run!r}")
    return value


def _timestamp(value):
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError(f"refusing a naive datetime: {value!r}")
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")
    return value or ""


def _stored_run_fields(conn, run_id, suite="", attempt=""):
    """The archive's run-level fields for this run, suite and attempt.

    A run id can hold several suites and several attempts. Reading the
    newest row by run id alone would give a failed suite its sibling's
    success, or a re-run its older attempt's failed step.
    """
    present = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'suite_runs'"
    ).fetchone()
    if present is None:
        return {}
    existing = trends.column_names(conn, "suite_runs")
    if "run_id" not in existing:
        return {}
    selected = trends.select_columns(
        conn, "suite_runs",
        ("repo", "workflow", "created_at", "updated_at", "head_sha", "trigger",
         "pr_display", "conclusion", "failed_step", "run_attempt", "timeline_json"),
        existing,
    )
    rows = conn.execute(
        f"SELECT {selected} FROM suite_runs WHERE run_id = ?",
        (str(run_id),),
    ).fetchall()

    def attempt_of(row):
        try:
            return int(row["run_attempt"] or 1)
        except (TypeError, ValueError):
            return 1

    try:
        wanted_attempt = int(attempt) if attempt not in (None, "") else None
    except (TypeError, ValueError):
        wanted_attempt = None
    matching = []
    for row in rows:
        if suite and phases.suite_key(row["workflow"] or "") != suite:
            continue
        row_attempt = attempt_of(row)
        if wanted_attempt is not None and row_attempt != wanted_attempt:
            continue
        matching.append((row_attempt, row))
    if not matching:
        return {}
    if wanted_attempt is None:
        latest = max(row_attempt for row_attempt, _ in matching)
        matching = [item for item in matching if item[0] == latest]
    row = max(
        matching,
        key=lambda item: (
            item[0],
            item[1]["updated_at"] or item[1]["created_at"] or "",
        ),
    )[1]
    return {
        "repo": row["repo"] or "",
        "workflow": row["workflow"] or "",
        "created_at": row["created_at"] or "",
        "source_sha": row["head_sha"] or "",
        "trigger": row["trigger"] or "",
        "pr": phases.pr_number(row["pr_display"] or "", row["workflow"] or ""),
        "conclusion": row["conclusion"] or "",
        "failed_step": row["failed_step"] or "",
        "attempt": str(attempt_of(row)),
        "timeline_json": row["timeline_json"] or "",
    }


def _exporter_run_fields(exporter_db, run_id, suite="", attempt=""):
    """The exporter's fresh jobs row for this run, suite and attempt.

    suite_runs is archived hourly. A run recovered during that lag has no
    archive row, but its jobs row already carries the workflow, SHA, creation
    time, conclusion and failed step. Matching the suite and attempt keeps a
    sibling suite or an older attempt from lending its metadata.
    """
    if not exporter_db:
        return {}
    conn = sqlite3.connect(f"file:{exporter_db}?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        present = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'jobs'"
        ).fetchone()
        if present is None:
            return {}
        rows = [dict(row) for row in conn.execute(
            "SELECT * FROM jobs WHERE run_id = ?", (str(run_id),)
        ).fetchall()]
    finally:
        conn.close()
    try:
        wanted_attempt = int(attempt) if attempt not in (None, "") else None
    except (TypeError, ValueError):
        wanted_attempt = None
    matching = []
    for row in rows:
        if suite and phases.suite_key(row.get("workflow") or "") != suite:
            continue
        try:
            row_attempt = int(row.get("run_attempt") or 1)
        except (TypeError, ValueError):
            row_attempt = 1
        if wanted_attempt is not None and row_attempt != wanted_attempt:
            continue
        matching.append((row_attempt, row))
    if not matching:
        return {}
    if wanted_attempt is None:
        latest = max(attempt for attempt, _ in matching)
        matching = [entry for entry in matching if entry[0] == latest]
    row = max(
        matching,
        key=lambda entry: (
            entry[0],
            entry[1].get("updated_at") or entry[1].get("created_at") or "",
        ),
    )[1]
    return {
        "repo": row.get("repo") or "",
        "workflow": row.get("workflow") or "",
        "created_at": row.get("created_at") or "",
        "source_sha": row.get("head_sha") or "",
        "trigger": row.get("trigger") or phases.trigger_key(
            row.get("event"), row.get("workflow")
        ),
        "pr": phases.pr_number(
            row.get("pr_display") or "", row.get("workflow") or ""
        ),
        "conclusion": row.get("conclusion") or "",
        "failed_step": row.get("failed_step") or "",
        "attempt": str(row.get("run_attempt") or "1"),
        "timeline_json": row.get("timeline_json") or "",
    }


def _as_run(conn, entry, exporter_db=None):
    """A recovery run dict from a dict, a SourceRun or a CoverageItem.

    A registry row carries no source SHA or creation time. The archived
    suite_runs row supplies them when it exists; a fresh run falls back to
    the exporter's jobs row, so its workflow, SHA, day, outcome and failed
    step survive the archive lag.
    """
    if isinstance(entry, dict):
        run = dict(entry)
        if exporter_db:
            exporter = _exporter_run_fields(
                exporter_db,
                run.get("run_id") or "",
                run.get("suite") or "",
                run.get("attempt") or "",
            )
            for key, value in exporter.items():
                if not run.get(key):
                    run[key] = value
            if not run.get("day"):
                run["day"] = (
                    run.get("created_at") or _timestamp(run.get("finished_at"))
                )[:10]
            if not run.get("outcome"):
                conclusion = run.get("conclusion") or ""
                run["outcome"] = (
                    "success" if conclusion == "success"
                    else "failure" if conclusion else ""
                )
        return run
    if not hasattr(entry, "run_id"):
        raise TypeError(f"not a run: {entry!r}")
    run_id = str(getattr(entry, "run_id", "") or "")
    suite = getattr(entry, "suite", "") or ""
    entry_attempt = getattr(entry, "attempt", "") or ""
    archived = _stored_run_fields(conn, run_id, suite, entry_attempt)
    exporter = _exporter_run_fields(exporter_db, run_id, suite, entry_attempt)

    def field(name):
        return archived.get(name) or exporter.get(name) or ""

    finished_at = getattr(entry, "finished_at", "") or ""
    created_at = field("created_at")
    conclusion = field("conclusion")
    return {
        "run_id": run_id,
        "repo": getattr(entry, "repo", "") or field("repo"),
        "suite": suite,
        "workflow": getattr(entry, "workflow", "") or field("workflow"),
        "trigger": getattr(entry, "trigger", "") or field("trigger"),
        "finished_at": finished_at,
        "day": (created_at or _timestamp(finished_at))[:10],
        "created_at": created_at,
        "source_sha": field("source_sha"),
        "pr": field("pr"),
        "attempt": entry_attempt or field("attempt") or "1",
        "conclusion": conclusion,
        "outcome": "success" if conclusion == "success" else "failure" if conclusion else "",
        "failed_step": field("failed_step"),
        "timeline_json": field("timeline_json"),
        "suites": [suite] if suite else [],
    }


def _unique_runs(conn, runs, exporter_db=None):
    """One entry per repository and run, with every suite it names.

    The source registry has one row per run and suite, while test results are
    stored per run. Merging the suite list keeps the expected-name lookup
    from stopping after the first suite of a multi-suite run.
    """
    unique = {}
    for entry in runs:
        run = dict(_as_run(conn, entry, exporter_db))
        suites = list(run.get("suites") or [])
        if run.get("suite") and run["suite"] not in suites:
            suites.append(run["suite"])
        run["suites"] = suites
        key = (str(run.get("repo") or ""), _run_id(run))
        current = unique.get(key)
        if current is None:
            unique[key] = run
            continue
        for suite in suites:
            if suite not in current["suites"]:
                current["suites"].append(suite)
    return list(unique.values())


def _name_has_run_id(name, run_id):
    """Whether the run id is a whole numeric part of an artifact name."""
    return re.search(rf"(?<!\d){re.escape(str(run_id))}(?!\d)", name or "") is not None


def _merge_cases(destination, index, incoming, run_id, source_name):
    for case in incoming:
        key = (case.get("suite_key") or "", case["suite"], case["test_id"])
        current = index.get(key)
        if current is None:
            index[key] = case
            destination.append(case)
            continue
        logger.warning(
            "run %s: %s also reports %s; counting it once",
            run_id, source_name, case["test_id"],
        )
        if not case["passed"]:
            current["passed"] = False
            current["message"] = current.get("message") or case.get("message") or ""
        duration = case.get("duration_s")
        if duration is not None and (
            current.get("duration_s") is None or duration > current["duration_s"]
        ):
            current["duration_s"] = duration


def _read_candidates(client, refs, run):
    """Read every candidate artifact of one run.

    Returns (cases, pending reasons, terminal reasons, notes). A candidate
    that cannot be read is not treated as an empty one: it blocks a complete
    answer, either as pending (retry) or terminal (an explicit dead end).
    """
    cases = []
    index = {}
    pending = []
    terminal = []
    notes = []
    run_id = _run_id(run)
    suite_key = run.get("suite") or ""
    for ref in refs:
        label = f"{ref.name} ({ref.source})"
        if ref.expired:
            terminal.append(f"{label}: expired")
            continue
        if (ref.size_in_bytes or 0) > CIObserveRunEvidence.NATIVE_MAX_DOWNLOAD_BYTES:
            terminal.append(f"{label}: larger than the download bound")
            continue
        try:
            data = client.download(ref)
        except ArtifactGone as error:
            terminal.append(f"{label}: {error}")
            continue
        except (GitHubRateLimited, GitHubRefused) as error:
            pending.append(f"{label}: {error}")
            continue
        if data is None:
            pending.append(f"{label}: the artifact could not be read")
            continue
        files, extract_reason = _EVIDENCE._extract_junit_files(data)
        if files is None:
            if extract_reason == "artifact has no junit.xml":
                notes.append(f"{label}: {extract_reason}")
            else:
                terminal.append(f"{label}: {extract_reason}")
            continue
        artifact_suite = trends.artifact_suite(ref.name) or suite_key
        parsed, parse_reason = trends.parse_junit_outcomes(
            [(name, content, artifact_suite) for name, content in files]
        )
        if parsed is None:
            terminal.append(f"{label}: {parse_reason}")
            continue
        if not parsed:
            notes.append(f"{label}: no testcase that ran")
            continue
        _merge_cases(cases, index, parsed, run_id, label)
    return cases, pending, terminal, notes


def _own_inventory(client, run):
    """(refs, pending reasons, notes) for the run's own artifact listing."""
    try:
        return client.run_artifacts(run.get("repo") or "", _run_id(run)), [], []
    except ArtifactGone as error:
        return [], [], [f"run inventory: {error}"]
    except (GitHubRateLimited, GitHubRefused) as error:
        return [], [f"run inventory: {error}"], []


def _private_inventory(client, run):
    """(matching refs, pending reasons, notes) from the private listing."""
    try:
        refs = client.private_artifacts()
    except ArtifactGone as error:
        return [], [], [f"private inventory: {error}"]
    except (GitHubRateLimited, GitHubRefused) as error:
        return [], [f"private inventory: {error}"], []
    return [
        ref for ref in refs if _name_has_run_id(ref.name, _run_id(run))
    ], [], []


def _combined_cases(run_id, *case_lists):
    combined = []
    index = {}
    for label, cases in case_lists:
        _merge_cases(combined, index, cases, run_id, label)
    return combined


def _terminal_reason(run, expected_reason, own_refs, private_refs, pending, terminal, notes):
    run_id = _run_id(run)
    lead = "no usable artifact" if own_refs or private_refs else "no artifact"
    parts = [f"{lead} for run {run_id}"]
    if expected_reason:
        parts.append(f"expected-name lookup: {expected_reason}")
    names = [ref.name for ref in own_refs]
    parts.append(
        "run inventory: " + (", ".join(names) if names else "no artifacts")
    )
    private_names = [ref.name for ref in private_refs]
    parts.append(
        "private inventory: "
        + (", ".join(private_names[:10]) if private_names else "no matching artifact")
    )
    parts.extend(pending)
    parts.extend(terminal)
    parts.extend(notes)
    return "; ".join(parts)


def _record_fetch(conn, run, state, reason, now):
    """Write one run_fetches row with an explicit state and reason."""
    if not reason:
        raise ValueError("a terminal run_fetches row needs a reason")
    run_id = int(_run_id(run))
    trends.record_fetches(conn, [{
        "run_id": run_id,
        "day": run.get("day") or _timestamp(run.get("finished_at"))[:10],
        "state": state,
        "reason": reason,
        "version": trends.PARSER_VERSION,
        "checked_at": _timestamp(now),
        "finished_at": _timestamp(run.get("finished_at")),
    }])


def _fetch_expected(fetcher, run):
    """The expected-name reader is an ArtifactFetcher or a callable."""
    fetch = getattr(fetcher, "fetch", None)
    if fetch is None:
        fetch = fetcher
    return fetch(run)


def recover_test_results(conn: sqlite3.Connection, runs: list[dict], client,
                         now: datetime, dry_run: bool = False, fetcher=None,
                         exporter_db: str | None = None) -> RecoveryReport:
    """Recover every missing test result in `runs`.

    The expected-name reader runs first. Only a run it cannot answer uses the
    exhaustive inventories. The run's own artifacts are tried before the
    private repository, whose whole listing is cached by `client` for the
    pass. Every candidate zip is opened and every junit.xml/junit-*.xml is
    parsed. A run with no source at all is terminal with an explicit reason;
    an unreadable one stays pending.
    """
    fetcher = fetcher or trends.ArtifactFetcher()
    attempted = recovered = terminal = pending = 0
    details = {}
    for run in _unique_runs(conn, runs, exporter_db):
        run_id = _run_id(run)
        attempted += 1
        budget = getattr(fetcher, "budget", None)
        if _at_reserve(budget):
            pending += 1
            details[run_id] = budget.describe()
            continue
        try:
            cases, expected_reason = _fetch_expected(fetcher, run)
        except (GitHubRateLimited, GitHubRefused) as error:
            pending += 1
            details[run_id] = str(error)
            continue
        if cases:
            if not dry_run:
                trends.store_cases(conn, run, cases, now)
            recovered += 1
            details[run_id] = f"recovered {len(cases)} test(s) from the expected artifact"
            continue
        if _at_reserve(budget):
            pending += 1
            details[run_id] = budget.describe()
            continue

        own_refs, own_pending, own_notes = _own_inventory(client, run)
        own_cases, own_read_pending, own_terminal, own_read_notes = _read_candidates(
            client, own_refs, run
        )
        if own_cases and not own_pending and not own_read_pending:
            if not dry_run:
                trends.store_cases(conn, run, own_cases, now)
            recovered += 1
            details[run_id] = (
                f"recovered {len(own_cases)} test(s) from "
                f"{len(own_refs)} run artifact(s)"
            )
            continue

        private_refs, private_pending, private_notes = _private_inventory(client, run)
        private_cases, private_read_pending, private_terminal, private_read_notes = (
            _read_candidates(client, private_refs, run)
        )
        cases = _combined_cases(
            run_id,
            ("run inventory", own_cases),
            ("private inventory", private_cases),
        )
        pending_reasons = own_pending + own_read_pending + private_pending + private_read_pending
        terminal_reasons = own_terminal + private_terminal
        notes = own_notes + own_read_notes + private_notes + private_read_notes
        if cases and not pending_reasons:
            if not dry_run:
                trends.store_cases(conn, run, cases, now)
            recovered += 1
            details[run_id] = (
                f"recovered {len(cases)} test(s) from "
                f"{len(own_refs) + len(private_refs)} inventoried artifact(s)"
            )
            continue
        if pending_reasons:
            pending += 1
            details[run_id] = "; ".join(pending_reasons + terminal_reasons + notes)
            continue
        reason = _terminal_reason(
            run, expected_reason, own_refs, private_refs, pending_reasons,
            terminal_reasons, notes,
        )
        if not dry_run:
            _record_fetch(conn, run, "no_data", reason, now)
        terminal += 1
        details[run_id] = reason
    return RecoveryReport(
        store="test_results",
        attempted=attempted,
        recovered=recovered,
        terminal=terminal,
        pending=pending,
        details=details,
    )


_EVIDENCE = CIObserveRunEvidence(None)


# -- spans, logs and root causes ---------------------------------------------
#
# The same rule as test results: the injected client is the only source.
# A recovery pass never reaches GitHub, Tempo or Loki on its own, so a test
# can drive every branch with a fake and a live pass uses the real clients
# the reconciler hands it.


def _table_exists(conn, table):
    return conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
    ).fetchone() is not None


def _run_with_defaults(conn, entry, exporter_db=None):
    """A run dict with the fields the log and root-cause writers read."""
    run = dict(_as_run(conn, entry, exporter_db))
    run.setdefault("repo", "")
    run.setdefault("suite", "")
    run.setdefault("attempt", "1")
    run.setdefault("failed_step", "")
    run.setdefault("timeline_json", "")
    if not run.get("conclusion") and run.get("outcome"):
        run["conclusion"] = run["outcome"]
    run.setdefault("conclusion", "")
    if not run.get("outcome"):
        run["outcome"] = (
            "success" if run["conclusion"] == "success"
            else "failure" if run["conclusion"] else ""
        )
    return run


def _exporter_capture(exporter_db, run_id, suite):
    """The newest capture of one run and suite from the exporter registry.

    A CoverageItem carries no capture id, trace id or attempt. The
    exporter's captures table does; without it a ledger item cannot be
    read at all.
    """
    if not exporter_db:
        return None
    conn = sqlite3.connect(f"file:{exporter_db}?mode=ro", uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    try:
        present = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'captures'"
        ).fetchone()
        if present is None:
            return None
        columns = {row[1] for row in conn.execute("PRAGMA table_info(captures)")}
        if not {"run_id", "suite"} <= columns:
            return None
        rows = conn.execute(
            "SELECT * FROM captures WHERE run_id = ? AND suite = ?",
            (str(run_id), suite),
        ).fetchall()
    finally:
        conn.close()
    if not rows:
        return None

    def value(row, name, default=""):
        if name not in row.keys():
            return default
        found = row[name]
        return default if found is None else found

    def attempt_of(row):
        text = str(value(row, "run_attempt", "1") or "1")
        return int(text) if text.isdigit() else 1

    chosen = max(
        rows,
        key=lambda row: (
            attempt_of(row),
            str(value(row, "last_seen_at", "") or ""),
        ),
    )
    trace_id = value(chosen, "session_trace_id", "") or value(chosen, "trace_id", "")
    created = (
        value(chosen, "capture_started_at", "")
        or value(chosen, "first_seen_at", "")
    )
    return {
        "capture_id": str(value(chosen, "capture_id", "") or ""),
        "run_id": str(run_id),
        "run_attempt": str(value(chosen, "run_attempt", "1") or "1"),
        "suite": suite,
        "trace_id": str(trace_id or ""),
        "created_at": created,
        "capture_started_at": value(chosen, "capture_started_at", "") or created,
        "first_seen_at": value(chosen, "first_seen_at", "") or created,
        "last_seen_at": value(chosen, "last_seen_at", "") or "",
        "updated_at": value(chosen, "last_seen_at", "") or created,
    }


def _capture_row(conn, entry, exporter_db=None):
    """A captures-table row, or the closest fields a ledger item carries."""
    if isinstance(entry, dict):
        row = dict(entry)
    else:
        row = {
            "capture_id": getattr(entry, "capture_id", "") or "",
            "run_id": getattr(entry, "run_id", "") or "",
            "run_attempt": getattr(entry, "run_attempt", "")
            or getattr(entry, "attempt", "") or "1",
            "suite": getattr(entry, "suite", "") or "",
            "trace_id": getattr(entry, "trace_id", "") or "",
            "created_at": getattr(entry, "created_at", "") or "",
            "capture_started_at": getattr(entry, "capture_started_at", "") or "",
            "first_seen_at": getattr(entry, "first_seen_at", "") or "",
            "last_seen_at": getattr(entry, "last_seen_at", "") or "",
            "updated_at": getattr(entry, "updated_at", "")
            or getattr(entry, "finished_at", "") or "",
        }
    row["run_id"] = str(row.get("run_id") or "")
    row["run_attempt"] = str(row.get("run_attempt") or row.get("attempt") or "1")
    row["suite"] = row.get("suite") or ""
    row["capture_id"] = row.get("capture_id") or ""
    row["trace_id"] = str(row.get("trace_id") or row.get("session_trace_id") or "")
    if not row["capture_id"] and not row["trace_id"] and exporter_db:
        found = _exporter_capture(exporter_db, row["run_id"], row["suite"])
        if found is not None:
            row.update(found)
    created = row.get("created_at") or row.get("capture_started_at") or row.get("first_seen_at") or ""
    updated = (
        row.get("updated_at") or row.get("finished_at")
        or row.get("last_seen_at") or created
    )
    row["created_at"] = created
    row["updated_at"] = updated
    row.setdefault("capture_started_at", created)
    row.setdefault("first_seen_at", created)
    row.setdefault("last_seen_at", updated)
    row["day"] = row.get("day") or (created or updated)[:10]
    if not row["capture_id"] and not exporter_db and _table_exists(conn, "span_runs"):
        run_id = int(row["run_id"]) if row["run_id"].isdigit() else None
        attempt = int(row["run_attempt"]) if row["run_attempt"].isdigit() else 1
        stored = conn.execute(
            "SELECT capture_id, trace_id FROM span_runs"
            " WHERE run_id = ? AND suite = ? AND run_attempt = ? LIMIT 1",
            (run_id, row["suite"], attempt),
        ).fetchone()
        if stored is not None:
            row["capture_id"] = stored["capture_id"] or ""
            row["trace_id"] = row["trace_id"] or stored["trace_id"] or ""
    return row


def _resolve_capture(conn, tempo, row, exporter_db=None):
    """Give the Tempo client a chance to name a capture the item lacks."""
    if row["capture_id"] or row["trace_id"]:
        return row
    for name in ("capture_for", "find_capture"):
        method = getattr(tempo, name, None)
        if callable(method):
            found = method(row)
            if isinstance(found, dict):
                merged = dict(row)
                merged.update({key: value for key, value in found.items() if value})
                return _capture_row(conn, merged, exporter_db)
            break
    return row


def _too_large(error):
    text = str(error).lower()
    return "too_large" in text or "too large" in text


def _span_summary(row, now, state, complete, notes):
    return {
        "capture_id": row["capture_id"],
        "run_id": int(row["run_id"]) if row["run_id"].isdigit() else None,
        "run_attempt": int(row["run_attempt"]) if row["run_attempt"].isdigit() else None,
        "suite": row["suite"],
        "day": row["day"],
        "created_at": row["created_at"],
        "trace_id": row["trace_id"],
        "state": state,
        "complete": complete,
        "spans_total": None,
        "tests": None,
        "waits": None,
        "session_s": None,
        "unattributed_waits": None,
        "rolled_at": _timestamp(now),
        "notes": (notes or "")[:500],
    }


def _tempo_trace(tempo, trace_id, row=None):
    """The injected client's trace read, whatever it names it."""
    for name in ("read_trace", "fetch_trace", "_fetch_trace", "trace", "read", "fetch"):
        method = getattr(tempo, name, None)
        if callable(method):
            if row is not None:
                try:
                    first = next(iter(inspect.signature(method).parameters))
                except (StopIteration, TypeError, ValueError):
                    first = ""
                if first in ("capture", "row", "capture_row"):
                    return method(row)
            return method(trace_id)
    if callable(tempo):
        return tempo(trace_id)
    raise TypeError("the Tempo client cannot read a trace")


class _TempoView:
    """The slice of CIObserveCaptureView that spans.read_capture uses.

    Trace reads go to the injected client. Span parsing stays with the
    real capture view, so a recovered row has exactly the shape the hourly
    span rollup writes.
    """

    def __init__(self, tempo, row, payload=None):
        self.tempo = tempo
        self.row = row
        self.payload = payload
        self.parser = spans.CIObserveCaptureView(None)

    def _registry(self, capture_id):
        if self.row.get("trace_id"):
            return None, {"session_trace_id": self.row["trace_id"]}
        method = getattr(self.tempo, "_registry", None)
        if callable(method):
            return method(capture_id)
        return None, None

    def _run_window(self, run_id, run_attempt, registry):
        method = getattr(self.tempo, "run_window", None) or getattr(
            self.tempo, "_run_window", None)
        if callable(method):
            return method(run_id, run_attempt, registry)
        return None

    def _discover_trace(self, capture_id, window, *, registry_present):
        method = getattr(self.tempo, "discover_trace", None) or getattr(
            self.tempo, "_discover_trace", None)
        if callable(method):
            return method(capture_id, window, registry_present=registry_present)
        return "", "missing", ["no trace discovery client"]

    def _fetch_trace(self, trace_id):
        if self.payload is not None:
            return self.payload
        payload = _tempo_trace(self.tempo, trace_id, self.row)
        if payload is None:
            raise TempoMissing("the trace read returned no payload")
        return payload

    def _iter_spans(self, payload):
        return self.parser._iter_spans(payload)

    def _span_entry(self, span, resource):
        return self.parser._span_entry(span, resource)

    def _resolve_workers(self, entries):
        return self.parser._resolve_workers(entries)


def _normalize_summary(row, now, summary):
    """A fake's short summary, filled out to the span_runs row shape."""
    normalized = _span_summary(
        row,
        now,
        summary.get("state") or "",
        1 if summary.get("complete") else 0,
        summary.get("notes") or "",
    )
    for key in normalized:
        if key in summary and summary[key] is not None:
            normalized[key] = summary[key]
    return normalized


def _read_capture(tempo, row, now):
    """(span_runs row, tests, waits, fixtures) from the injected client."""
    reader = getattr(tempo, "read_capture", None)
    if callable(reader):
        try:
            takes_now = len(inspect.signature(reader).parameters) >= 2
        except (TypeError, ValueError):
            takes_now = True
        result = reader(row, now) if takes_now else reader(row)
        if isinstance(result, tuple) and len(result) == 4:
            summary, tests, waits, fixtures = result
            return _normalize_summary(row, now, summary), tests, waits, fixtures
        if isinstance(result, dict) and "state" in result:
            return _normalize_summary(row, now, result), [], [], []
        if result is None:
            return _span_summary(row, now, "unavailable", 0, "the trace read returned no payload"), [], [], []
        return spans.read_capture(_TempoView(tempo, row, payload=result), row, now)
    return spans.read_capture(_TempoView(tempo, row), row, now)


def _past_tempo_retention(row, now):
    stamp = phases.parse_time(row.get("created_at") or row.get("updated_at"))
    return stamp is not None and now - stamp > timedelta(days=spans.TEMPO_RETENTION_DAYS)


def recover_spans(conn: sqlite3.Connection, captures: list, tempo, now: datetime,
                  dry_run: bool = False, exporter_db: str | None = None) -> RecoveryReport:
    """Read the captures whose spans are missing and write their rows.

    A trace Tempo refuses as too large is terminal: the same read will be
    too large tomorrow. A missing or busy trace stays pending inside
    Tempo's retention, and becomes terminal once it ages out. Only the
    injected client is used.
    """
    attempted = recovered = terminal = pending = 0
    details = {}
    for entry in captures:
        row = _resolve_capture(
            conn, tempo, _capture_row(conn, entry, exporter_db), exporter_db)
        key = row["capture_id"] or f"{row['run_id']}:{row['suite']}:{row['run_attempt']}"
        attempted += 1
        if not row["capture_id"] and not row["trace_id"]:
            if _past_tempo_retention(row, now):
                terminal += 1
                details[key] = "the E2E capture is past Tempo retention"
            else:
                pending += 1
                details[key] = "no capture id or trace id to read"
            continue
        if not row["trace_id"] and not callable(getattr(tempo, "read_capture", None)):
            discovers = callable(getattr(tempo, "discover_trace", None)) or callable(
                getattr(tempo, "_discover_trace", None))
            if not discovers:
                if _past_tempo_retention(row, now):
                    terminal += 1
                    details[key] = "the E2E capture is past Tempo retention"
                else:
                    pending += 1
                    details[key] = "no trace id to read"
                continue
        try:
            summary, tests, waits, fixtures = _read_capture(tempo, row, now)
        except (TempoBusy, TempoMissing, TempoTooLarge, TempoError) as error:
            state = "too_large" if isinstance(error, TempoTooLarge) or _too_large(error) \
                else "unavailable"
            summary = _span_summary(
                row, now, state, 1 if state == "too_large" else 0, str(error))
            tests, waits, fixtures = [], [], []
        except Exception as error:
            if not _too_large(error):
                raise
            summary = _span_summary(row, now, "too_large", 1, str(error))
            tests, waits, fixtures = [], [], []
        state = summary.get("state") or ""
        complete = bool(summary.get("complete"))
        write_row = True
        if state == "too_large":
            terminal += 1
            details[key] = summary.get("notes") or "the trace is too large for Tempo"
        elif state in ("missing", "unavailable"):
            # No trace is not a recovered capture. Inside retention it
            # stays retryable; past it, it is gone. No row is written:
            # absence is exactly what the coverage derivation reads.
            write_row = False
            if _past_tempo_retention(row, now):
                terminal += 1
                details[key] = summary.get("notes") or "the E2E capture is past Tempo retention"
            else:
                pending += 1
                details[key] = summary.get("notes") or f"the span read is {state}"
        elif state == "ok" and complete:
            recovered += 1
            details[key] = f"recovered {summary.get('tests') or 0} test span(s)"
        elif _past_tempo_retention(row, now):
            # A trace that exists but never parsed (no session span) is
            # still missing data. Past Tempo retention it cannot be read
            # again, so it is terminal and no row hides that.
            write_row = False
            terminal += 1
            details[key] = summary.get("notes") or "the E2E capture is past Tempo retention"
        else:
            pending += 1
            details[key] = summary.get("notes") or f"the span read is {state or 'incomplete'}"
        if not dry_run and write_row:
            conn.executescript(spans.SCHEMA)
            spans.write_capture(conn, summary, tests, waits, fixtures)
    return RecoveryReport(
        store="spans",
        attempted=attempted,
        recovered=recovered,
        terminal=terminal,
        pending=pending,
        details=details,
    )


def _log_run(conn, entry, exporter_db=None):
    """A run whose timestamps are the datetimes read_bundle clamps to."""
    run = _run_with_defaults(conn, entry, exporter_db)
    for key in ("created_at", "finished_at"):
        value = run.get(key)
        if isinstance(value, str) and value:
            parsed = phases.parse_time(value)
            if parsed is not None:
                run[key] = parsed
    return run


def _run_finished_at(run):
    """The run's finish as an aware datetime, None when it has none."""
    value = run.get("finished_at")
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else None
    if isinstance(value, str) and value:
        return phases.parse_time(value)
    return None


def _log_refs(client, run):
    """(matching bundle refs, pending reasons, terminal reasons)."""
    name = SUITE_ARTIFACTS[run["suite"]].format(run_id=run["run_id"])
    pending = []
    terminal = []
    try:
        own = client.run_artifacts(run.get("repo") or "", run["run_id"])
    except ArtifactGone as error:
        own = []
        terminal.append(f"run inventory: {error}")
    except (GitHubRateLimited, GitHubRefused) as error:
        own = []
        pending.append(f"run inventory: {error}")
    try:
        private = [
            ref for ref in client.private_artifacts()
            if _name_has_run_id(ref.name, run["run_id"])
        ]
    except ArtifactGone as error:
        private = []
        terminal.append(f"private inventory: {error}")
    except (GitHubRateLimited, GitHubRefused) as error:
        private = []
        pending.append(f"private inventory: {error}")
    return [
        ref for ref in own + private
        if ref.name == name or artifact_is_variant(ref.name, name)
    ], pending, terminal


def _write_log_state(conn, run, state, reason, counts, now):
    logs.record_run(conn, run, state, reason, counts, now)
    conn.commit()


def recover_logs(conn: sqlite3.Connection, runs: list[dict], artifacts, now: datetime,
                 dry_run: bool = False,
                 exporter_db: str | None = None) -> RecoveryReport:
    """Read missing artifact bundles and store their log signatures.

    A run that has not finished is skipped: its bundle may still be
    uploaded. A missing bundle stays pending until MISSING_RETRY_HOURS,
    then becomes terminal, the same rule the hourly log pass uses. A
    refused inventory or download stays pending. The rows are written at
    the run's own attempt, so a re-run never inherits an older attempt's
    state.
    """
    attempted = recovered = terminal = pending = 0
    details = {}
    seen = set()
    for entry in runs:
        run = _log_run(conn, entry, exporter_db)
        run_id = _run_id(run)
        suite = run.get("suite") or ""
        key = (run.get("repo") or "", run_id, suite, str(run.get("attempt") or "1"))
        if key in seen:
            continue
        seen.add(key)
        finished = _run_finished_at(run)
        if finished is None or finished > now:
            # The run has not finished: its bundle may still be uploaded.
            continue
        attempted += 1
        if suite not in SUITE_ARTIFACTS:
            terminal += 1
            details[run_id] = f"no artifact name for suite {suite!r}"
            continue
        refs, pending_reasons, terminal_reasons = _log_refs(artifacts, run)
        if not refs and not pending_reasons:
            hours = (now - finished).total_seconds() / 3600
            final = hours > logs.MISSING_RETRY_HOURS
            reason = "; ".join(
                [f"no {SUITE_ARTIFACTS[suite].format(run_id=run_id)} artifact"
                 f" for run {run_id}"] + terminal_reasons
            )
            if final:
                reason += f" {hours:.0f} hours after the run ended"
            if not dry_run:
                logs.ensure_log_tables(conn)
                _write_log_state(
                    conn, run,
                    "unavailable" if final else "missing",
                    reason, logs.NO_COUNTS, now,
                )
            if final:
                terminal += 1
            else:
                pending += 1
            details[run_id] = reason
            continue
        recovered_here = False
        for ref in refs:
            label = f"{ref.name} ({ref.source})"
            if ref.expired:
                terminal_reasons.append(f"{label}: expired")
                continue
            if (ref.size_in_bytes or 0) > logs.MAX_BUNDLE_BYTES:
                terminal_reasons.append(f"{label}: larger than the download bound")
                continue
            try:
                data = artifacts.download(ref)
            except ArtifactGone as error:
                terminal_reasons.append(f"{label}: {error}")
                continue
            except (GitHubRateLimited, GitHubRefused) as error:
                pending_reasons.append(f"{label}: {error}")
                continue
            if data is None:
                terminal_reasons.append(f"{label}: the artifact could not be read")
                continue
            try:
                archive = zipfile.ZipFile(io.BytesIO(data))
            except zipfile.BadZipFile:
                terminal_reasons.append(f"{label}: the artifact is not a zip archive")
                continue
            try:
                _, signatures, counts = logs.read_bundle(archive, run, now)
            except logs.EvidenceError as error:
                terminal_reasons.append(f"{label}: {error}")
                continue
            if counts["files"] == 0:
                terminal_reasons.append(f"{label}: no readable log file in the bundle")
                continue
            if not dry_run:
                logs.ensure_log_tables(conn)
                logs.record_run(conn, run, "indexed", "", counts, now)
                logs.record_signatures(conn, run, signatures)
            recovered += 1
            recovered_here = True
            details[run_id] = (
                f"recovered {counts['files']} file(s),"
                f" {counts['error_lines']} error line(s) from {label}"
            )
            break
        if recovered_here:
            continue
        if pending_reasons:
            pending += 1
            details[run_id] = "; ".join(pending_reasons + terminal_reasons)
            continue
        reason = "; ".join(
            [f"no usable {SUITE_ARTIFACTS[suite].format(run_id=run_id)} artifact"
             f" for run {run_id}"] + terminal_reasons
        )
        if not dry_run:
            logs.ensure_log_tables(conn)
            _write_log_state(conn, run, "unavailable", reason, logs.NO_COUNTS, now)
        terminal += 1
        details[run_id] = reason
    return RecoveryReport(
        store="logs",
        attempted=attempted,
        recovered=recovered,
        terminal=terminal,
        pending=pending,
        details=details,
    )


class JobLogClient:
    """The root-cause lane's GitHub client, for a recovery pass."""

    def __init__(self, token=None, reserve=None):
        self._given_token = token
        self.budget = GitHubBudget(logs.GITHUB_RESERVE if reserve is None else reserve)

    @property
    def headers(self):
        if self._given_token is None:
            return logs.github_headers()
        return {
            "Authorization": f"Bearer {self._given_token}",
            "Accept": "application/vnd.github+json",
        }

    def list_suite_jobs(self, run):
        return logs.list_suite_jobs(run, self.headers, self.budget)

    def fetch_job_log(self, job, run):
        return logs.fetch_job_log(job, run, self.headers, self.budget)


# A short name for the reconciler's context, which only needs the two reads.
JobClient = JobLogClient


def _listed_jobs(result):
    """(jobs, complete) from a job client's answer."""
    if isinstance(result, tuple):
        return result
    if isinstance(result, dict):
        jobs = result.get("jobs")
        if not isinstance(jobs, list):
            return [], True
        return jobs, result.get("total_count") == len(jobs)
    return result, True


def _call_job_method(method, *args):
    """Call a job client method, filling a headers argument it requires."""
    try:
        parameters = [
            parameter for parameter in inspect.signature(method).parameters.values()
            if parameter.default is parameter.empty
            and parameter.kind in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
        ]
    except (TypeError, ValueError):
        parameters = []
    call_args = list(args)
    while len(call_args) < len(parameters):
        call_args.append({})
    return method(*call_args)


def _list_jobs(jobs, run):
    for name in ("list_suite_jobs", "suite_jobs", "jobs_for", "list_jobs"):
        method = getattr(jobs, name, None)
        if callable(method):
            return _listed_jobs(_call_job_method(method, run))
    raise TypeError("the job client cannot list a run's jobs")


def _fetched_log(result):
    """(text, complete) from a job client's answer."""
    if isinstance(result, tuple):
        return result
    if isinstance(result, dict):
        return result.get("text") or "", bool(result.get("complete", True))
    return result, True


def _fetch_job_log(jobs, job, run):
    for name in ("fetch_job_log", "job_log", "fetch_log", "log_for", "log"):
        method = getattr(jobs, name, None)
        if callable(method):
            return _fetched_log(_call_job_method(method, job, run))
    raise TypeError("the job client cannot read a job log")


def _budget_reason(budget):
    describe = getattr(budget, "describe", None)
    return describe() if callable(describe) else "the GitHub budget is at its reserve"


def _root_cause_exists(conn, run):
    if not _table_exists(conn, "run_root_causes"):
        return False
    columns = {row[1] for row in conn.execute("PRAGMA table_info(run_root_causes)")}
    if not {"run_id", "suite", "attempt", "rc_tier", "rc_scheme"} <= columns:
        # A pre-migration table cannot answer for the current scheme; the
        # recovery writes the current row and leaves the old ones alone.
        return False
    return conn.execute(
        "SELECT 1 FROM run_root_causes"
        " WHERE run_id = ? AND suite = ? AND attempt = ?"
        " AND rc_tier = ? AND rc_scheme = ?",
        (run["run_id"], run["suite"], run["attempt"],
         rc_fingerprint.TIER, rc_fingerprint.SCHEME),
    ).fetchone() is not None


def _lane_marker_row(conn, run):
    """The lane marker as a mapping, whatever row factory conn uses."""
    marker = logs.lane_marker(conn, run)
    if marker is None or hasattr(marker, "keys"):
        return marker
    return {"outcome": marker[0], "at": marker[1]}


def _record_lane_marker(conn, run, outcome, now, dry_run):
    if dry_run:
        return
    rc_fingerprint.ensure_tables(conn)
    logs.record_lane_marker(conn, run, outcome, now)


def _clear_lane_marker(conn, run, dry_run):
    if dry_run or not _table_exists(conn, "rc_lane_markers"):
        return
    logs.clear_lane_marker(conn, run)


def recover_root_causes(conn: sqlite3.Connection, runs: list[dict], jobs, now: datetime,
                        dry_run: bool = False,
                        exporter_db: str | None = None) -> RecoveryReport:
    """Fingerprint failed runs from their failed suite-leg job logs.

    Only the injected job client is used. A log GitHub no longer serves is
    terminal for that run; a 403, 429 or 5xx after the retries leaves it
    pending with no marker, because the refusal is not the run's fact. Rows
    and markers are written at the run's own attempt.
    """
    attempted = recovered = terminal = pending = 0
    details = {}
    for entry in runs:
        run = _run_with_defaults(conn, entry, exporter_db)
        if run.get("outcome") == "success" or (
            run.get("conclusion") and run["conclusion"] != "failure"
        ):
            continue
        run_id = _run_id(run)
        if _root_cause_exists(conn, run):
            continue
        marker = (
            _lane_marker_row(conn, run)
            if _table_exists(conn, "rc_lane_markers") else None
        )
        if marker is not None and logs.lane_marker_blocks(marker, now):
            # A transient outcome waits out the same 24-hour backoff the
            # hourly lane uses; refreshing the marker here would starve it.
            pending += 1
            details[run_id] = (
                f"lane marker {marker['outcome']} is still in backoff"
            )
            continue
        attempted += 1
        budget = getattr(jobs, "budget", None)
        if _at_reserve(budget):
            pending += 1
            details[run_id] = _budget_reason(budget)
            break
        cause, _, _ = logs.fingerprint_cause(run)
        if cause in ("", "unknown"):
            _record_lane_marker(conn, run, "no_cause", now, dry_run)
            pending += 1
            details[run_id] = "the stored facts name no failed step"
            continue
        try:
            listed, _complete = _list_jobs(jobs, run)
        except GitHubRateLimited as error:
            pending += 1
            details[run_id] = str(error)
            break
        except GitHubRefused as error:
            pending += 1
            details[run_id] = str(error)
            break
        job = next(
            (candidate for candidate in listed
             if (candidate.get("conclusion") or "") in phases.FAILED_CONCLUSIONS),
            None,
        )
        if job is None:
            _record_lane_marker(conn, run, "no_failed_job", now, dry_run)
            pending += 1
            details[run_id] = "the run's job listing holds no failed suite-leg job"
            continue
        if _at_reserve(budget):
            pending += 1
            details[run_id] = _budget_reason(budget)
            break
        try:
            text, complete = _fetch_job_log(jobs, job, run)
        except JobLogUnavailable as error:
            _record_lane_marker(conn, run, "log_unavailable", now, dry_run)
            terminal += 1
            details[run_id] = str(error)
            continue
        except GitHubRateLimited as error:
            pending += 1
            details[run_id] = str(error)
            break
        except GitHubRefused as error:
            pending += 1
            details[run_id] = str(error)
            break
        if not complete:
            _record_lane_marker(conn, run, "truncated_log", now, dry_run)
            pending += 1
            details[run_id] = "the job log was read only to the bound"
            continue
        step = rc_fingerprint.failing_step(text)
        if step is None:
            _record_lane_marker(conn, run, "no_error_annotation", now, dry_run)
            terminal += 1
            details[run_id] = "the job log holds no error annotation"
            continue
        classes, evidence_lines = rc_fingerprint.classify_step(step)
        if not classes:
            _record_lane_marker(conn, run, "no_error_text", now, dry_run)
            terminal += 1
            details[run_id] = "the failing step reported no error text"
            continue
        if not dry_run:
            rc_fingerprint.ensure_tables(conn)
            facts = {
                **rc_fingerprint.run_facts(run),
                **rc_fingerprint.log_facts(text.splitlines()),
            }
            logs.write_root_cause(
                conn, run, classes, evidence_lines, logs.failed_step_url(job), facts, now)
            _clear_lane_marker(conn, run, dry_run)
        recovered += 1
        details[run_id] = f"recovered root cause from {len(classes)} class(es)"
    return RecoveryReport(
        store="root_causes",
        attempted=attempted,
        recovered=recovered,
        terminal=terminal,
        pending=pending,
        details=details,
    )


# -- reconciliation -----------------------------------------------------------


# The same order as coverage.STORES. Kept here as a literal so this module can
# be imported before the coverage CLI without a circular import.
STORES = ("test_results", "spans", "logs", "root_causes", "pull_requests")


@dataclass(frozen=True)
class RecoveryContext:
    """Everything one reconciliation pass needs, with its real clients."""

    conn: sqlite3.Connection
    exporter_db: str
    trends_db: str
    prs_db: str
    artifact_client: object
    tempo: object
    jobs: object
    prs: object
    github: object
    budget: object


def _recover_test_results(ctx, items, now, dry_run):
    """The expected-name fetcher spends the context's shared budget."""
    fetcher = trends.ArtifactFetcher(reserve=ctx.budget.reserve)
    fetcher.budget = ctx.budget
    return recover_test_results(
        ctx.conn, items, ctx.artifact_client, now, dry_run, fetcher=fetcher,
        exporter_db=ctx.exporter_db,
    )


RECOVERERS = {
    "test_results": _recover_test_results,
    "spans": lambda ctx, items, now, dry_run: recover_spans(
        ctx.conn, items, ctx.tempo, now, dry_run, ctx.exporter_db),
    "logs": lambda ctx, items, now, dry_run: recover_logs(
        ctx.conn, items, ctx.artifact_client, now, dry_run,
        exporter_db=ctx.exporter_db),
    "root_causes": lambda ctx, items, now, dry_run: recover_root_causes(
        ctx.conn, items, ctx.jobs, now, dry_run,
        exporter_db=ctx.exporter_db),
    "pull_requests": lambda ctx, items, now, dry_run: recover_pull_requests(
        ctx.conn, ctx.prs, 90, now, dry_run),
}


class _LazyPRApi:
    """Build the pull-request API on the first request, not at wiring time.

    A reconciliation of run stores must not need the pull-request token. A
    full recovery that reaches the backfill asks for it and fails if the
    credential is missing.
    """

    def __init__(self):
        self._api = None

    def _real(self):
        if self._api is None:
            import ci_observe_prs as prs_module

            self._api = prs_module.StandaloneAPI()
        return self._api

    def __getattr__(self, name):
        return getattr(self._real(), name)


def build_context(conn, exporter_db, trends_db, prs_db, reserve=None):
    """The production clients, all spending one GitHub budget.

    The pull-request backfill owns a database and its own API client. The
    other recovery lanes share the coverage reserve, including the artifact
    and job-log clients that would otherwise each carry a separate counter.
    """
    import ci_observe_prs as prs_module

    budget = GitHubBudget(
        COVERAGE_GITHUB_RESERVE if reserve is None else reserve
    )
    artifacts = ArtifactClient(reserve=budget.reserve)
    artifacts.budget = budget
    jobs = JobLogClient(reserve=budget.reserve)
    jobs.budget = budget
    github = CoverageGitHub(budget=budget)
    return RecoveryContext(
        conn=conn,
        exporter_db=str(exporter_db),
        trends_db=str(trends_db),
        prs_db=str(prs_db),
        artifact_client=artifacts,
        tempo=CIObserveCaptureView(None),
        jobs=jobs,
        prs=prs_module.CIObservePRs(
            db_file=str(prs_db),
            api=_LazyPRApi(),
            rate_limit_floor=budget.reserve,
        ),
        github=github,
        budget=budget,
    )


def _coverage_module():
    # Imported lazily: coverage.py re-exports this module's reconciler and
    # adapters for its own CLI, so a top-level import would be a cycle.
    import ci_observe_coverage as coverage

    return coverage


def _audit_module():
    import ci_observe_coverage_audit as audit

    return audit


def retry_delay_seconds(attempts):
    """One minute after the first attempt, doubling, capped at one hour."""
    exponent = max(0, min(int(attempts) - 1, 6))
    return min(3600, 60 * (1 << exponent))


def _next_retry_at(now, attempts):
    coverage = _coverage_module()
    return coverage.format_utc(
        now + timedelta(seconds=retry_delay_seconds(attempts))
    )


def _due_items(conn, store, now, include_terminal=False):
    coverage = _coverage_module()
    due = []
    for entry in coverage.items_for(conn, store, "pending"):
        if not entry.next_retry_at:
            due.append(entry)
            continue
        if coverage.parse_utc(entry.next_retry_at) <= now:
            due.append(entry)
    if include_terminal:
        # The daily full recovery re-inventories terminal rows whose source
        # may still exist. A late artifact can then reopen the item; the
        # 15-minute reconciler stays pending-only.
        retention_days = (
            coverage.KEEP_DAYS if store == "pull_requests"
            else coverage.SOURCE_RETENTION_DAYS
        )
        for entry in coverage.items_for(conn, store, "terminal"):
            if not entry.finished_at:
                due.append(entry)
                continue
            try:
                age = now - coverage.parse_utc(entry.finished_at)
            except ValueError:
                due.append(entry)
                continue
            if age <= timedelta(days=retention_days):
                due.append(entry)
    due.sort(key=lambda entry: (entry.finished_at, entry.item_key))
    return due


def _record_attempts(conn, items, now):
    """One failed or unfinished pass: keep the item pending and back off."""
    if not items:
        return
    coverage = _coverage_module()
    for entry in items:
        attempts = entry.attempts + 1
        coverage.upsert_item(conn, replace(
            entry,
            attempts=attempts,
            last_attempt_at=coverage.format_utc(now),
            next_retry_at=_next_retry_at(now, attempts),
            updated_at=coverage.format_utc(now),
        ))


def _pending_count(conn, stores):
    coverage = _coverage_module()
    return sum(
        len(coverage.items_for(conn, store, "pending"))
        for store in stores
    )


def _planned_pending(conn, stores, now):
    """Read-only plan for --dry-run: no schema creation and no writes."""
    present = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table'"
        " AND name = 'coverage_items'"
    ).fetchone()
    if present is None:
        # Unknown is not zero: a dry run against a store with no ledger must
        # not report an empty pending set as if it had read one.
        return None, {store: None for store in stores}, False
    counts = {store: len(_due_items(conn, store, now)) for store in stores}
    return sum(counts.values()), counts, True


def _proof_dict(proof):
    return {
        "store": proof.store,
        "ok": proof.ok,
        "data_complete_through": proof.data_complete_through,
        "resolved_complete_through": proof.resolved_complete_through,
        "run_count": proof.run_count,
        "pending_count": proof.pending_count,
        "terminal_count": proof.terminal_count,
        "source_hash": proof.source_hash,
        "details": proof.details,
    }


def _mark_unverified(conn, stores, now):
    """A verifier that could not run proves nothing: keep old values, drop
    the proof flag. No fresh timestamp is written.

    A registry failure invalidates every store, so `stores` documents the
    requested scope while the update covers every published watermark.
    """
    coverage = _coverage_module()
    checked_at = coverage.format_utc(now)
    conn.execute(
        "UPDATE coverage_watermarks SET proof_ok = 0, updated_at = ?",
        (checked_at,),
    )
    conn.commit()


def _verify(conn, exporter_db, trends_db, prs_db, github, now, stores):
    """Run the independent verifier for the run stores and pull requests."""
    audit = _audit_module()
    proofs = list(audit.verify_all(conn, exporter_db, trends_db, github, now))
    prs_conn = sqlite3.connect(prs_db, timeout=5)
    try:
        proofs.append(
            audit.verify_pull_requests(prs_conn, github, now, trends_conn=conn)
        )
    finally:
        prs_conn.close()
    return [_proof_dict(proof) for proof in proofs]


def reconcile(conn: sqlite3.Connection, exporter_db: str, trends_db: str,
              prs_db: str, now: datetime,
              context: RecoveryContext | None = None,
              stores: tuple[str, ...] = STORES,
              dry_run: bool = False, time_budget_s: int = 600,
              *, verify: bool = True, days: int = 90,
              recover_empty: bool = False,
              pull_request_days: int | None = None) -> dict:
    """Derive the ledger, retry due pending rows, then prove the stores.

    Re-derivation owns state, while the retry bookkeeping survives it for as
    long as the item stays pending. A recovery that changes the source lets
    the next derivation change the state and clear the old backoff. A rate
    limit or a refused GitHub lane leaves the item pending with its attempts
    incremented and a future retry time. Nothing failed is ever counted as
    complete.
    """
    if now.tzinfo is None:
        raise ValueError(f"refusing a naive datetime: {now!r}")
    unknown = [store for store in stores if store not in RECOVERERS]
    if unknown:
        raise ValueError(f"unknown coverage store(s): {', '.join(unknown)}")
    coverage = _coverage_module()
    started = time.monotonic()

    if dry_run:
        # A dry run is read-only by construction: no ensure_schema, no
        # recovery call, no verifier and no connection that could create a
        # missing database.
        pending, due, initialized = _planned_pending(conn, stores, now)
        return {
            "verified": False,
            "dry_run": True,
            "ledger_initialized": initialized,
            "pending": pending,
            "due": due,
            "recovered": 0,
            "terminal": 0,
            "attempts": 0,
            "stores": list(stores),
        }

    if context is None:
        context = build_context(conn, exporter_db, trends_db, prs_db)

    coverage.sync_coverage(conn, exporter_db, trends_db, now, days=days)
    reports = {}
    attempted_items = 0
    rate_limited = False
    refused = ""
    timed_out = False
    for store in stores:
        if time.monotonic() - started >= time_budget_s:
            timed_out = True
            break
        if store == "pull_requests" and not recover_empty:
            # A full PR backfill is a daily recovery job, not a 15-minute
            # one. The verifier still refreshes PR items and watermarks on
            # every pass; the daily recovery retries the gaps.
            continue
        due = _due_items(conn, store, now, include_terminal=recover_empty)
        if not due and not recover_empty:
            continue
        recoverer = RECOVERERS[store]
        if store == "pull_requests" and pull_request_days not in (None, 90):
            # The reconciler's adapter is the 90-day retention pass. The
            # explicit recovery CLI may ask for a shorter window.
            def recoverer(ctx, items, now, dry_run):
                return recover_pull_requests(
                    ctx.conn, ctx.prs, pull_request_days, now, dry_run
                )
        try:
            report = recoverer(context, due, now, False)
            if not isinstance(report, RecoveryReport):
                raise TypeError(
                    f"the {store} recoverer returned"
                    f" {type(report).__name__}, not RecoveryReport"
                )
        except GitHubRateLimited as error:
            _record_attempts(conn, due, now)
            attempted_items += len(due)
            rate_limited = True
            refused = str(error)
            reports[store] = {
                "store": store,
                "pending": len(due),
                "error": str(error),
            }
            break
        except GitHubRefused as error:
            _record_attempts(conn, due, now)
            attempted_items += len(due)
            refused = str(error)
            reports[store] = {
                "store": store,
                "pending": len(due),
                "error": str(error),
            }
            break
        _record_attempts(conn, due, now)
        attempted_items += len(due)
        reports[store] = {
            "store": report.store,
            "attempted": report.attempted,
            "recovered": report.recovered,
            "terminal": report.terminal,
            "pending": report.pending,
            "details": report.details,
        }

    if time.monotonic() - started >= time_budget_s:
        timed_out = True

    # Recovery wrote the real stores, not the ledger. Derive again so a
    # completed source clears its backoff and a still-missing source keeps
    # the attempt that was just recorded.
    coverage.sync_coverage(conn, exporter_db, trends_db, now, days=days)
    pending = _pending_count(conn, stores)
    result = {
        "verified": False,
        "dry_run": False,
        "pending": pending,
        "recovered": sum(
            report.get("recovered", 0) for report in reports.values()
        ),
        "terminal": sum(
            report.get("terminal", 0) for report in reports.values()
        ),
        "attempts": attempted_items,
        "rate_limited": rate_limited,
        "refused": refused,
        "timed_out": timed_out,
        "stores": list(stores),
        "reports": reports,
    }
    if not verify:
        return result
    try:
        proofs = _verify(
            conn, exporter_db, trends_db, prs_db, context.github, now, stores
        )
    except (GitHubRateLimited, GitHubRefused) as error:
        _mark_unverified(conn, stores, now)
        result["verified"] = False
        result["verification_error"] = str(error)
        return result
    # `verified` says the independent pass ran to completion. The per-store
    # proof rows are the verdicts; a completed pass can still find pending
    # work, and hiding that behind a false `verified` would make the word
    # mean something else.
    result["verified"] = True
    result["proofs"] = proofs
    result["proofs_ok"] = all(proof["ok"] for proof in proofs)
    return result


def _selected_stores(value):
    if value == "all":
        return tuple(_coverage_module().STORES)
    return (value,)


def _open_existing(path):
    if not os.path.exists(path):
        raise FileNotFoundError(
            f"{path} does not exist; a dry run never creates a store"
        )
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)


def main(argv=None):
    """Recover every store for a window, without touching the verifier."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--store", choices=("all",) + tuple(_coverage_module().STORES),
        default="all",
    )
    parser.add_argument("--days", type=int, default=90)
    parser.add_argument("--exporter-db", default=trends.EXPORTER_DB)
    parser.add_argument("--trends-db", default=trends.TRENDS_DB)
    parser.add_argument("--prs-db", default=None)
    parser.add_argument("--time-budget-s", type=int, default=600)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--apply", action="store_true")
    mode.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.days < 1:
        parser.error("--days must be at least 1")
    if args.time_budget_s < 0:
        parser.error("--time-budget-s cannot be negative")

    if args.prs_db is None:
        import ci_observe_prs as prs_module

        args.prs_db = prs_module.PRS_DB_FILE
    now = datetime.now(timezone.utc)
    stores = _selected_stores(args.store)
    if args.dry_run:
        conn = _open_existing(args.trends_db)
        try:
            result = reconcile(
                conn, args.exporter_db, args.trends_db, args.prs_db, now,
                stores=stores, dry_run=True, days=args.days,
            )
        finally:
            conn.close()
    else:
        conn = sqlite3.connect(args.trends_db, timeout=5)
        try:
            context = build_context(
                conn, args.exporter_db, args.trends_db, args.prs_db
            )
            result = reconcile(
                conn, args.exporter_db, args.trends_db, args.prs_db, now,
                context=context, stores=stores, dry_run=False,
                time_budget_s=args.time_budget_s, verify=False, days=args.days,
                recover_empty=True, pull_request_days=args.days,
            )
        finally:
            conn.close()
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
