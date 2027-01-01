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

import logging
import os
import re
import sqlite3
import sys
from dataclasses import dataclass, field
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests

import ci_observe_phases as phases
import ci_observe_trends as trends
import github_credentials
from ci_observe_run_evidence import (
    API_URL,
    ORG,
    PRIVATE_ARTIFACT_REPO,
    TOKEN_FIX,
    ArtifactGone,
    CIObserveRunEvidence,
    GitHubBudget,
    GitHubRateLimited,
    GitHubRefused,
    rate_limit_refusal,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

TOKEN = os.getenv("PRIVATE_GITHUB_TOKEN")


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


def _stored_run_fields(conn, run_id):
    """The archive's run-level fields, when this run has been archived."""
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
        ("repo", "workflow", "created_at", "head_sha", "trigger", "pr_display"),
        existing,
    )
    order = "created_at DESC" if "created_at" in existing else "rowid DESC"
    row = conn.execute(
        f"SELECT {selected} FROM suite_runs"
        f" WHERE run_id = ? ORDER BY {order} LIMIT 1",
        (str(run_id),),
    ).fetchone()
    if row is None:
        return {}
    return {
        "repo": row["repo"] or "",
        "workflow": row["workflow"] or "",
        "created_at": row["created_at"] or "",
        "source_sha": row["head_sha"] or "",
        "trigger": row["trigger"] or "",
        "pr": phases.pr_number(row["pr_display"] or "", row["workflow"] or ""),
    }


def _as_run(conn, entry):
    """A recovery run dict from a dict, a SourceRun or a CoverageItem.

    A registry row carries no source SHA or creation time. The archived
    suite_runs row supplies them when it exists; otherwise they stay empty
    rather than borrowing a fresh timestamp.
    """
    if isinstance(entry, dict):
        return entry
    if not hasattr(entry, "run_id"):
        raise TypeError(f"not a run: {entry!r}")
    run_id = str(getattr(entry, "run_id", "") or "")
    archived = _stored_run_fields(conn, run_id)
    finished_at = getattr(entry, "finished_at", "") or ""
    suite = getattr(entry, "suite", "") or ""
    created_at = archived.get("created_at", "")
    return {
        "run_id": run_id,
        "repo": getattr(entry, "repo", "") or archived.get("repo", ""),
        "suite": suite,
        "workflow": getattr(entry, "workflow", "") or archived.get("workflow", ""),
        "trigger": getattr(entry, "trigger", "") or archived.get("trigger", ""),
        "finished_at": finished_at,
        "day": (created_at or _timestamp(finished_at))[:10],
        "created_at": created_at,
        "source_sha": archived.get("source_sha", ""),
        "pr": archived.get("pr", ""),
        "attempt": getattr(entry, "attempt", "1") or "1",
        "suites": [suite] if suite else [],
    }


def _unique_runs(conn, runs):
    """One entry per repository and run, with every suite it names.

    The source registry has one row per run and suite, while test results are
    stored per run. Merging the suite list keeps the expected-name lookup
    from stopping after the first suite of a multi-suite run.
    """
    unique = {}
    for entry in runs:
        run = dict(_as_run(conn, entry))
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
                         now: datetime, dry_run: bool = False, fetcher=None) -> RecoveryReport:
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
    for run in _unique_runs(conn, runs):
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