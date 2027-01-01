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

import inspect
import io
import logging
import os
import re
import sqlite3
import sys
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests

import ci_observe_logs as logs
import ci_observe_phases as phases
import ci_observe_spans as spans
import ci_observe_trends as trends
import github_credentials
import rc_fingerprint
from ci_observe_logs import JobLogUnavailable
from ci_observe_capture_view import (
    TempoBusy,
    TempoError,
    TempoMissing,
    TempoTooLarge,
)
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
    suite = getattr(entry, "suite", "") or ""
    entry_attempt = getattr(entry, "attempt", "") or ""
    archived = _stored_run_fields(conn, run_id, suite, entry_attempt)
    finished_at = getattr(entry, "finished_at", "") or ""
    created_at = archived.get("created_at", "")
    conclusion = archived.get("conclusion", "")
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
        "attempt": entry_attempt or archived.get("attempt", "1") or "1",
        "conclusion": conclusion,
        "outcome": "success" if conclusion == "success" else "failure" if conclusion else "",
        "failed_step": archived.get("failed_step", ""),
        "timeline_json": archived.get("timeline_json", ""),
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


def _run_with_defaults(conn, entry):
    """A run dict with the fields the log and root-cause writers read."""
    run = dict(_as_run(conn, entry))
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


def _log_run(conn, entry):
    """A run whose timestamps are the datetimes read_bundle clamps to."""
    run = _run_with_defaults(conn, entry)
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
    return [ref for ref in own + private if ref.name == name], pending, terminal


def _write_log_state(conn, run, state, reason, counts, now):
    logs.record_run(conn, run, state, reason, counts, now)
    conn.commit()


def recover_logs(conn: sqlite3.Connection, runs: list[dict], artifacts, now: datetime,
                 dry_run: bool = False) -> RecoveryReport:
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
        run = _log_run(conn, entry)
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
    return logs.current_root_cause(conn, run) is not None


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
                        dry_run: bool = False) -> RecoveryReport:
    """Fingerprint failed runs from their failed suite-leg job logs.

    Only the injected job client is used. A log GitHub no longer serves is
    terminal for that run; a 403, 429 or 5xx after the retries leaves it
    pending with no marker, because the refusal is not the run's fact. Rows
    and markers are written at the run's own attempt.
    """
    attempted = recovered = terminal = pending = 0
    details = {}
    for entry in runs:
        run = _run_with_defaults(conn, entry)
        if run.get("outcome") == "success" or (
            run.get("conclusion") and run["conclusion"] != "failure"
        ):
            continue
        run_id = _run_id(run)
        if _root_cause_exists(conn, run):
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
