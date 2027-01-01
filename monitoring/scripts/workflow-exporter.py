#!/usr/bin/env python3
"""OSAC Workflow Exporter — GitHub Actions job queue and history metrics for Prometheus.

Polls the GitHub API for workflow run status across all repos in the org and exposes:
  - Queue depth (queued + waiting runs)
  - In-progress runs
  - Completed run counts by conclusion
  - Run duration histogram
  - JSON API at /api/jobs with detailed recent job info for Grafana Infinity
"""

import os
import re
import sys
import time
import json
import logging
import sqlite3
import statistics
import threading
from datetime import datetime, timezone, timedelta
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from typing import ClassVar
from urllib.parse import urlparse, parse_qs, quote
import urllib.parse

import requests
from prometheus_client import (
    generate_latest,
    CONTENT_TYPE_LATEST,
    Gauge,
    Counter,
    Histogram,
)

# ci_observe_run_evidence.py is a sibling module: the run-evidence half of
# /api/ci-observe/run (CIObserveRunEvidence, wired in below). This
# script's file name has a hyphen, so it is run directly or loaded from
# its path by the tests (monitoring/tests/conftest.py) -- neither puts
# this directory on sys.path the way a package import would, so the
# directory is added here before importing the sibling.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_phases
import ci_observe_selection
from ci_observe_capture_view import CIObserveCaptureView
from ci_observe_insights import CIObserveInsights, DEFAULT_DAYS, FilterRefused, KEEP_DAYS as INSIGHT_KEEP_DAYS
from ci_observe_run_evidence import CIObserveRunEvidence, EvidenceError
from ci_observe_runs import CIObserveRuns
import github_credentials

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
ORG = os.getenv("GITHUB_ORG", "osac-project")


def epoch_ms(value):
    """Unix milliseconds for an ISO timestamp, or None.

    Grafana data links are rendered with this: its URL parser takes epoch
    milliseconds everywhere, while a 20-character `...Z` string is not one
    of the formats it accepts, so the range is silently ignored.
    """
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)
TOKEN = os.getenv("PRIVATE_GITHUB_TOKEN")
API_URL = os.getenv("API_URL", "https://api.github.com")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "90"))
PORT = int(os.getenv("PORT", "9103"))
# The listen address. The quadlet runs this container with host networking (so
# it can reach the ci-observe Tempo on the host's loopback), which would
# otherwise expose this API on every interface; the quadlet therefore sets
# 127.0.0.1 explicitly, matching the loopback-only PublishPort it replaces.
BIND_ADDRESS = os.getenv("BIND_ADDRESS", "0.0.0.0")
# A "queued" run with no jobs at all is a zombie: GitHub accepted the trigger
# during an outage but never created its jobs, so it will never run (a real
# backlog always has jobs waiting for a runner). Zombies are counted in
# github_actions_zombie_queued_runs* instead of the queued gauges, so they
# don't keep the queue-depth alerts firing. The grace period covers the
# normal few seconds between a run being created and its jobs appearing.
ZOMBIE_GRACE_MINUTES = float(os.getenv("ZOMBIE_GRACE_MINUTES", "15"))
# How long a confirmed zombie is trusted before its jobs are fetched again,
# so a batch of zombies doesn't cost one API call each per poll cycle.
ZOMBIE_RECHECK_MINUTES = float(os.getenv("ZOMBIE_RECHECK_MINUTES", "15"))
# Comma-separated list of repos to monitor. Empty = auto-discover active repos.
REPOS_FILTER = [r.strip() for r in os.getenv("REPOS", "").split(",") if r.strip()]
# How many days of job history to retain in the DB. A count cap alone (the
# old JOBS_HISTORY_SIZE behavior, 500 jobs shared across all repos) gets
# exhausted in ~10 hours during busy periods since PR/comment-triggered runs
# vastly outnumber scheduled ones -- silently truncating dashboards that
# select "last 30 days".
JOBS_HISTORY_DAYS = int(os.getenv("JOBS_HISTORY_DAYS", "30"))
# Hard cap on stored job count regardless of age, as a memory/disk safety
# net. It must not be the binding constraint before the 30-day retention:
# ~5k jobs/day at current CI volume is ~150k jobs in 30 days.
JOBS_HISTORY_MAX_COUNT = int(os.getenv("JOBS_HISTORY_MAX_COUNT", "400000"))
# Data directory for the SQLite DB (persists across restarts) and the
# legacy JSON cache file this exporter migrates from on first startup.
CACHE_DIR = os.getenv("CACHE_DIR", os.path.expanduser("~/.monitoring-server/data"))
DB_FILE = os.path.join(CACHE_DIR, "workflow-exporter.db")
LEGACY_CACHE_FILE = os.path.join(CACHE_DIR, "workflow-exporter-cache.json")

JOB_COLUMNS = [
    "id", "repo", "workflow", "display_name", "category", "branch",
    "pr_url", "pr_display", "status",
    "conclusion", "event", "trigger", "duration_s", "duration", "actor",
    "url", "created_at", "updated_at", "run_number", "run_attempt",
    "failed_step", "steps_json", "failure_reason", "runner_name", "head_sha",
    "run_id", "timeline_json",
]

# How many stored E2E rows without a timeline get one per poll cycle, and the
# GitHub budget below which the catch-up waits. One row costs one jobs call;
# a dozen per 90-second cycle fills a month of E2E history in a few hours
# without competing with the poller for the shared token.
TIMELINE_BACKFILL_PER_CYCLE = int(os.getenv("TIMELINE_BACKFILL_PER_CYCLE", "12"))
TIMELINE_BACKFILL_MIN_RATE_LIMIT = int(os.getenv("TIMELINE_BACKFILL_MIN_RATE_LIMIT", "1500"))

# How many stored CI and Integration Tests runs get their integration legs
# examined per poll cycle (see WorkflowExporter._backfill_integration_legs_
# if_needed), and the GitHub budget below which that catch-up waits. One run
# costs one jobs call; forty per 90-second cycle re-reads a month of CI runs
# (~6,700, each holding zero or more legs) in a few hours, then stays idle:
# rows ingested after the first examination already carry their legs.
INTEGRATION_LEG_BACKFILL_PER_CYCLE = int(os.getenv("INTEGRATION_LEG_BACKFILL_PER_CYCLE", "40"))
INTEGRATION_LEG_BACKFILL_MIN_RATE_LIMIT = int(os.getenv("INTEGRATION_LEG_BACKFILL_MIN_RATE_LIMIT", "1500"))

# The polling reads the 50 newest completed runs per repo and follows the runs
# it saw active. A burst of more than 50 runs between two polls, a restart or a
# failed poll loses runs for good, and a run whose result changes under the same
# attempt (it waited for approval, then ran) keeps its first result. Every
# RECONCILE_INTERVAL seconds, and on the first cycle, the exporter lists every
# completed run created in the last RECONCILE_HOURS hours and stores the ones
# it does not have or has with another conclusion. A few dozen list calls per
# pass; it waits while the shared budget is below RECONCILE_MIN_RATE_LIMIT.
RECONCILE_INTERVAL = int(os.getenv("RECONCILE_INTERVAL", "1800"))
RECONCILE_HOURS = int(os.getenv("RECONCILE_HOURS", "48"))
RECONCILE_MIN_RATE_LIMIT = int(os.getenv("RECONCILE_MIN_RATE_LIMIT", "1000"))

# The reconciliation re-lists only the last RECONCILE_HOURS. The gap check
# guards the whole retention window: once an hour it asks GitHub how many
# completed runs each fully-past day holds (one call per repo per day) and
# compares that with the stored rows. A day whose count matches is marked ok;
# a day that differs is verified run by run through the same storing path the
# backfill uses. So the check is instant while everything is there and spends
# calls only on a real gap. GitHub's day count includes event="dynamic" runs
# the exporter never stores, and counts a run created at the window's edge on
# both days that touch it; a verified day records that difference as its
# adjustment instead of re-verifying every hour. A probe GitHub did not answer
# is recorded as an error for that day, never as "no gap".
GAP_CHECK_INTERVAL = int(os.getenv("GAP_CHECK_INTERVAL", "3600"))
GAP_CHECK_MIN_RATE_LIMIT = int(os.getenv("GAP_CHECK_MIN_RATE_LIMIT", "2500"))
GAP_CHECK_VERIFIES_PER_PASS = int(os.getenv("GAP_CHECK_VERIFIES_PER_PASS", "4"))
# The count proves every run is stored, not that it is current: a re-run
# keeps its id and its created_at, so a run re-run after the reconciliation's
# window would keep its old attempt and result. Each gap-check pass therefore
# lists this many (repo, day) pairs whole, the least recently swept first,
# and re-stores every run whose GitHub attempt is newer than the stored one:
# with two repos and 29 days, each day is swept about once a day.
GAP_CHECK_ATTEMPT_SWEEPS_PER_PASS = int(os.getenv("GAP_CHECK_ATTEMPT_SWEEPS_PER_PASS", "3"))

# The central Prometheus the CI Fleet dashboards read (the org-runner
# exporter, node_exporter and the textfile collector publish the fleet
# metrics there). Distinct from CI_OBSERVE_METRICS_URL, which is the
# ci-observe LGTM bundle's own Prometheus and holds capture telemetry, not
# fleet metrics. The /api/fleet/* endpoints run pinned instant queries
# here; the exporter container shares the host's loopback (Network=host),
# so the default reaches it.
FLEET_PROMETHEUS_URL = os.getenv("CI_OBSERVE_PROMETHEUS_URL", "http://127.0.0.1:9091")
# A fleet snapshot is one read, no matter how many dashboards and MCP
# questions ask for it inside this window (three fleet endpoints share
# their runner queries through the same cache).
FLEET_CACHE_SECONDS = float(os.getenv("FLEET_CACHE_SECONDS", "30"))
FLEET_HTTP_TIMEOUT_SECONDS = 10

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
queued_runs = Gauge(
    "github_actions_queued_runs",
    "Queued workflow runs per repo",
    ["org", "repo"],
)
in_progress_runs = Gauge(
    "github_actions_in_progress_runs",
    "In-progress workflow runs per repo",
    ["org", "repo"],
)
queued_total = Gauge(
    "github_actions_queued_runs_org",
    "Total queued workflow runs across all repos",
    ["org"],
)
zombie_runs = Gauge(
    "github_actions_zombie_queued_runs",
    "Queued runs with no jobs per repo (excluded from github_actions_queued_runs)",
    ["org", "repo"],
)
zombie_total = Gauge(
    "github_actions_zombie_queued_runs_org",
    "Queued runs with no jobs across all repos (excluded from github_actions_queued_runs_org)",
    ["org"],
)
in_progress_total = Gauge(
    "github_actions_in_progress_runs_org",
    "In-progress work across all repos: the e2e suites, the integration legs and every other in-progress "
    "workflow run (the sum of github_actions_in_progress_runs_by_category)",
    ["org"],
)
queued_by_category = Gauge(
    "github_actions_queued_runs_by_category",
    "Queued workflow runs by category (e2e, integration, ai, lint, ci, automation, release). e2e is the "
    "e2e suites that wait for a runner of the e2e pool; integration is the integration legs, which run on "
    "GitHub-hosted runners",
    ["org", "category"],
)
in_progress_by_category = Gauge(
    "github_actions_in_progress_runs_by_category",
    "In-progress workflow runs by category (e2e, integration, ai, lint, ci, automation, release). e2e is the "
    "e2e suites running on the e2e runner pool; integration is the integration legs, which run on "
    "GitHub-hosted runners and never hold a runner of that pool",
    ["org", "category"],
)
oldest_queued_age = Gauge(
    "github_actions_oldest_queued_run_age_seconds",
    "Seconds the longest-waiting queued run (zombies excluded) has been waiting for a runner; 0 when nothing is queued",
    ["org"],
)
completed_runs = Counter(
    "github_actions_completed_runs_total",
    "Completed workflow runs",
    ["org", "repo", "workflow", "conclusion"],
)
run_duration = Histogram(
    "github_actions_run_duration_seconds",
    "Workflow run duration in seconds",
    ["org", "repo", "conclusion"],
    buckets=[60, 120, 300, 600, 900, 1200, 1800, 2700, 3600, 5400, 7200],
)
failed_step_total = Counter(
    "github_actions_failed_step_total",
    "Failed workflow run steps",
    ["org", "workflow", "step"],
)
api_remaining = Gauge(
    "github_actions_api_rate_limit_remaining",
    "GitHub API rate limit remaining (workflow exporter)",
    ["org"],
)
reconciled_runs = Counter(
    "github_actions_reconciled_runs_total",
    "Completed runs the polling missed or kept with an outdated result, stored by the reconciliation",
    ["org", "repo"],
)
gap_check_days = Gauge(
    "github_actions_gap_check_days",
    "Fully-past days of the retention window in each gap-check state "
    "(ok: count matches, pending: differs, verification queued, gapped: runs verified missing, error: GitHub did not answer)",
    ["org", "repo", "state"],
)
gap_check_missing = Gauge(
    "github_actions_gap_check_missing_runs",
    "Runs the gap check verified as missing from the job history",
    ["org", "repo"],
)
gap_check_skipped = Counter(
    "github_actions_gap_check_skipped_total",
    "Gap-check passes skipped because the shared GitHub budget was below GAP_CHECK_MIN_RATE_LIMIT",
    ["org"],
)
gap_check_attempts_refreshed = Counter(
    "github_actions_gap_check_attempts_refreshed_total",
    "Runs the gap check's attempt sweep found re-run on GitHub after they were stored, and stored again",
    ["org", "repo"],
)
gap_check_last_success = Gauge(
    "github_actions_gap_check_last_success",
    "Unix time of the last gap-check pass that got an answer for every day of every repo",
    ["org"],
)
store_last_success = Gauge(
    "ci_observe_store_last_success",
    "Unix time of the last success of each ci-observe store: jobs a finished poll cycle, "
    "trends, spans and logs their last rollup pass, prs the end of the last fully covered window, "
    "audit the daily check. A store that cannot be read keeps its last value and ages; one never "
    "read since the exporter started has none",
    ["org", "store"],
)
# Coverage-ledger gauges for the alerts. A value that is not in the ledger
# is absent, not zero: no table, row, proof or timestamp is not healthy
# coverage. A pending count of zero is published only for a store that an
# item or a verifier row names.
coverage_pending = Gauge(
    "ci_observe_coverage_pending_count",
    "Pending coverage-ledger items per store",
    ["org", "store"],
)
coverage_oldest_pending = Gauge(
    "ci_observe_coverage_oldest_pending",
    "Unix time of the oldest pending item per store; absent when its age is unknown",
    ["org", "store"],
)
coverage_proof_ok = Gauge(
    "ci_observe_coverage_proof_ok",
    "The stored coverage proof state per store: 1 passed, 0 failed",
    ["org", "store"],
)
coverage_verified_at = Gauge(
    "ci_observe_coverage_verified_at",
    "Unix time of the stored coverage proof per store",
    ["org", "store"],
)
coverage_data_complete_through = Gauge(
    "ci_observe_coverage_data_complete_through",
    "Unix time of the strict verified coverage watermark per store",
    ["org", "store"],
)
coverage_resolved_complete_through = Gauge(
    "ci_observe_coverage_resolved_complete_through",
    "Unix time of the resolved verified coverage watermark per store",
    ["org", "store"],
)

# The same stores as ci_observe_coverage.STORES. Kept here so the exporter's
# metric path does not import the recovery stack every poll cycle.
COVERAGE_STORES = ("test_results", "spans", "logs", "root_causes", "pull_requests")
COVERAGE_GAUGES = (
    coverage_pending,
    coverage_oldest_pending,
    coverage_proof_ok,
    coverage_verified_at,
    coverage_data_complete_through,
    coverage_resolved_complete_through,
)


# ---------------------------------------------------------------------------
# Capture registry
# ---------------------------------------------------------------------------
class CaptureRegistry:
    """The capture set in workflow-exporter.db, refreshed by a 60-second poll.

    The set is the union of three answers: the Prometheus label values of
    `osac_ci_capture_id` (30-day retention), the Loki label values of the same
    label (30-day retention), and the `osac_ci_capture_info` metric, which
    carries the identity fields. Tempo is never queried for discovery; its
    tag-values scan took 21-29s for 7 days against 17ms for Prometheus.

    `captures` is the only table the request path reads. An upsert never
    empties a known field: a source that only knows the capture id cannot
    erase an identity another source already wrote. No row is deleted before
    PRUNE_DAYS.

    `capture_source` records, per source, how far back its coverage reaches
    and when it last answered completely. `coverage_from` is written once, on
    the first complete answer, and never moves; `last_ok_at` moves only on a
    complete answer, so a failed poll cannot extend the window in which a
    missing capture is judged as "not collected".
    """

    PROMETHEUS_RETENTION_DAYS = 30
    LOKI_RETENTION_DAYS = 30
    INFO_RETENTION_DAYS = 30
    PRUNE_DAYS = 30
    # A registry that has not answered for this long is stale. The verdict
    # then says unknown, never not collected: telemetry may have arrived
    # while the poller was down.
    STALE_SECONDS = 900
    POLL_SECONDS = int(os.getenv("CAPTURE_POLL_INTERVAL", "60"))
    HTTP_TIMEOUT_SECONDS = 10
    MAX_LIMIT = 2000
    MAX_REJECTED_NAMES = 50

    METRICS_URL_ENV = "CI_OBSERVE_METRICS_URL"
    LOKI_URL_ENV = "CI_OBSERVE_LOKI_URL"
    DEFAULT_METRICS_URL = "http://127.0.0.1:9092"
    DEFAULT_LOKI_URL = "http://127.0.0.1:3100"
    CAPTURE_LABEL = "osac_ci_capture_id"
    INFO_METRIC = "osac_ci_capture_info"

    SOURCES = ("prometheus", "loki", "info")

    # The persisted identity fields, in table order. The info metric's
    # datapoint attributes carry them; a parsed capture id carries run_id,
    # run_attempt and suite only.
    IDENTITY_COLUMNS = (
        "run_id", "run_attempt", "suite", "pr", "workflow", "test_ref",
        "test_sha", "test_infra_ref", "test_infra_sha",
        "test_infra_workflow_sha", "test_suite", "test_filter", "test_marker",
    )
    # Metric label -> column for the info metric's datapoint attributes.
    INFO_LABELS = {
        "ci_run_id": "run_id",
        "ci_run_attempt": "run_attempt",
        "ci_suite": "suite",
        "ci_pr": "pr",
        "ci_workflow": "workflow",
        "ci_test_ref": "test_ref",
        "ci_test_sha": "test_sha",
        "ci_test_infra_ref": "test_infra_ref",
        "ci_test_infra_sha": "test_infra_sha",
        "ci_test_infra_workflow_sha": "test_infra_workflow_sha",
        "ci_test_suite": "test_suite",
        "ci_test_filter": "test_filter",
        "ci_test_marker": "test_marker",
    }
    # The identity a cohort groups on: the suite plus the five refs/SHAs that
    # say which code and harness ran. Empty or "unknown" in any field keeps a
    # capture out of the cohorts list, never in a cohort called unknown.
    # The six fields an exact cohort groups on. test_ref is metadata: the
    # same commit can be named `main` and a tag name.
    COHORT_FIELDS = (
        "test_sha", "test_infra_sha", "test_infra_workflow_sha",
        "test_suite", "test_filter", "test_marker",
    )
    # A cohort needs all six identity fields. The action records "none" for
    # no filter or marker and "unknown" for an unrecorded suite, so an empty
    # value means the label never arrived. The Compare span queries require
    # each of these to be non-empty, so an empty one would key a cohort whose
    # tables can never return a row.
    COHORT_REQUIRED_FIELDS = COHORT_FIELDS

    def __init__(self, exporter):
        self.exporter = exporter
        self.metrics_url = (
            os.getenv(self.METRICS_URL_ENV) or self.DEFAULT_METRICS_URL
        ).rstrip("/")
        self.loki_url = (
            os.getenv(self.LOKI_URL_ENV) or self.DEFAULT_LOKI_URL
        ).rstrip("/")
        # The junk ids seen by the latest poll, as {source: [id, ...]}. Named
        # in the response so a format change is visible, not silently
        # dropped.
        self.rejected = {}

    # -- schema ------------------------------------------------------------
    def ensure_schema(self, conn):
        conn.execute("""
            CREATE TABLE IF NOT EXISTS captures (
                capture_id TEXT PRIMARY KEY,
                run_id TEXT NOT NULL DEFAULT '',
                run_attempt TEXT NOT NULL DEFAULT '',
                suite TEXT NOT NULL DEFAULT '',
                pr TEXT NOT NULL DEFAULT '',
                workflow TEXT NOT NULL DEFAULT '',
                test_ref TEXT NOT NULL DEFAULT '',
                test_sha TEXT NOT NULL DEFAULT '',
                test_infra_ref TEXT NOT NULL DEFAULT '',
                test_infra_sha TEXT NOT NULL DEFAULT '',
                test_infra_workflow_sha TEXT NOT NULL DEFAULT '',
                test_suite TEXT NOT NULL DEFAULT '',
                test_filter TEXT NOT NULL DEFAULT '',
                test_marker TEXT NOT NULL DEFAULT '',
                session_trace_id TEXT NOT NULL DEFAULT '',
                identity_source TEXT NOT NULL DEFAULT 'none',
                capture_started_at TEXT,
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL
            )
        """)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_captures_run ON captures(run_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_captures_seen ON captures(first_seen_at)")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS capture_source (
                source TEXT PRIMARY KEY,
                coverage_from TEXT NOT NULL,
                last_ok_at TEXT,
                last_ok_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT NOT NULL DEFAULT '',
                last_error_at TEXT
            )
        """)

    # -- the poll ----------------------------------------------------------
    def refresh(self, now=None):
        """Union the three sources, upsert the captures, prune old rows.

        Never raises: one source failing is recorded in capture_source and
        leaves its last good answer in place. Returns the source summary.
        """
        now = now or datetime.now(timezone.utc)
        found = {}
        rejected = {}
        for source, fetch in (
            ("prometheus", self._prometheus_captures),
            ("loki", self._loki_captures),
            ("info", self._info_captures),
        ):
            try:
                captures, junk = fetch(now)
            except Exception as exc:
                logger.warning("Capture discovery from %s failed: %s", source, exc)
                self._record_failure(source, exc, now)
                continue
            rejected[source] = junk
            self._record_success(source, len(captures), now)
            for capture in captures:
                entry = found.setdefault(capture["capture_id"], self._empty_capture(capture["capture_id"]))
                # An identity-carrying answer wins over an id-only one, and
                # never fills a field with an empty value.
                if capture["identity_source"] == "info":
                    entry["identity_source"] = "info"
                for column in self.IDENTITY_COLUMNS:
                    value = capture.get(column)
                    if value:
                        entry[column] = value
        self.rejected = rejected
        if found:
            self._upsert_captures(list(found.values()), now)
        self._prune(now)
        return self.source_summary(now)

    def poll_forever(self):
        while True:
            try:
                self.refresh()
            except Exception:
                logger.exception("Capture registry poll failed")
            time.sleep(self.POLL_SECONDS)

    @staticmethod
    def _empty_capture(capture_id):
        capture = {"capture_id": capture_id, "identity_source": "none", "capture_started_at": None}
        for column in CaptureRegistry.IDENTITY_COLUMNS:
            capture[column] = ""
        return capture

    # -- source readers ----------------------------------------------------
    def _prometheus_captures(self, now):
        start = now - timedelta(days=self.PROMETHEUS_RETENTION_DAYS)
        query = urllib.parse.urlencode({
            "start": start.timestamp(), "end": now.timestamp(),
        })
        url = f"{self.metrics_url}/api/v1/label/{self.CAPTURE_LABEL}/values?{query}"
        values = self._get_json(url)
        if not isinstance(values, list):
            raise ValueError("the label-values response has no data list")
        return self._captures_from_values(values)

    def _loki_captures(self, now):
        start = now - timedelta(days=self.LOKI_RETENTION_DAYS)
        query = urllib.parse.urlencode({
            "start": int(start.timestamp() * 1_000_000_000),
            "end": int(now.timestamp() * 1_000_000_000),
        })
        url = f"{self.loki_url}/loki/api/v1/label/{self.CAPTURE_LABEL}/values?{query}"
        values = self._get_json(url)
        if not isinstance(values, list):
            raise ValueError("the label-values response has no data list")
        return self._captures_from_values(values)

    def _info_captures(self, now):
        metric = f"last_over_time({self.INFO_METRIC}[{self.INFO_RETENTION_DAYS}d])"
        query = urllib.parse.urlencode({"query": metric, "time": now.timestamp()})
        data = self._get_json(f"{self.metrics_url}/api/v1/query?{query}")
        series = data.get("result") if isinstance(data, dict) else None
        if not isinstance(series, list):
            raise ValueError("the query response has no result list")
        captures = {}
        junk = []
        for item in series:
            labels = item.get("metric") if isinstance(item, dict) else None
            labels = labels if isinstance(labels, dict) else {}
            capture_id = (
                labels.get(self.CAPTURE_LABEL)
                or labels.get("capture_id")
                or labels.get("ci_capture_id")
                or ""
            )
            parsed = self.parse_capture_id(capture_id)
            if not parsed:
                junk.append(capture_id or "<empty>")
                continue
            capture = self._empty_capture(capture_id)
            capture["identity_source"] = "info"
            capture.update(parsed)
            for label, column in self.INFO_LABELS.items():
                value = labels.get(label)
                if value:
                    capture[column] = str(value)
            # A capture can have one series per verify post; keep the answer
            # with the most fields rather than letting the last one win.
            known = captures.get(capture_id)
            if known is None or self._known_fields(capture) > self._known_fields(known):
                captures[capture_id] = capture
        return list(captures.values()), junk

    def _captures_from_values(self, values):
        captures = []
        junk = []
        for value in values:
            if not isinstance(value, str):
                continue
            parsed = self.parse_capture_id(value)
            if not parsed:
                junk.append(value)
                continue
            capture = self._empty_capture(value)
            capture.update(parsed)
            captures.append(capture)
        return captures, junk

    @staticmethod
    def _known_fields(capture):
        return sum(1 for column in CaptureRegistry.IDENTITY_COLUMNS if capture.get(column))

    @staticmethod
    def parse_capture_id(capture_id):
        """{"run_id", "run_attempt", "suite"} or None for a junk id.

        The current form is "<suite>-<prN|main>-<run id>-a<attempt>"; the
        legacy form is "run-<run id>-attempt-<attempt>". A bare run id is not
        a capture id and is reported as junk.
        """
        cid = (capture_id or "").strip()
        match = CIObserveRunEvidence.CAPTURE_ID_RE.match(cid)
        if match:
            suite = re.sub(r"-(?:pr\d+|main)-\d+-a\d+$", "", cid)
            return {"run_id": match.group(1), "run_attempt": match.group(2), "suite": suite}
        legacy = CIObserveRunEvidence.LEGACY_CAPTURE_ID_RE.match(cid)
        if legacy:
            return {"run_id": legacy.group(1), "run_attempt": legacy.group(2), "suite": ""}
        return None

    def _get_json(self, url):
        response = requests.get(url, timeout=self.HTTP_TIMEOUT_SECONDS)
        if not response.ok:
            raise ValueError(f"HTTP {response.status_code}: {(response.text or '')[:200]}")
        document = response.json()
        if not isinstance(document, dict) or document.get("status") != "success":
            raise ValueError("the response is not a successful query result")
        return document.get("data")

    # -- persistence -------------------------------------------------------
    def _upsert_captures(self, captures, now):
        stamp = self._iso(now)
        identity = ",\n                ".join(
            f"{column} = CASE WHEN excluded.{column} != '' "
            f"THEN excluded.{column} ELSE captures.{column} END"
            for column in self.IDENTITY_COLUMNS
        )
        sql = f"""
            INSERT INTO captures (
                capture_id, {", ".join(self.IDENTITY_COLUMNS)},
                session_trace_id, identity_source, capture_started_at,
                first_seen_at, last_seen_at
            ) VALUES (
                :capture_id, {", ".join(":" + c for c in self.IDENTITY_COLUMNS)},
                '', :identity_source, :capture_started_at, :first_seen_at, :last_seen_at
            )
            ON CONFLICT(capture_id) DO UPDATE SET
                {identity},
                identity_source = CASE WHEN excluded.identity_source = 'info'
                    THEN 'info' ELSE captures.identity_source END,
                capture_started_at = COALESCE(excluded.capture_started_at, captures.capture_started_at),
                last_seen_at = excluded.last_seen_at
        """
        rows = []
        for capture in captures:
            row = {column: capture.get(column) or "" for column in self.IDENTITY_COLUMNS}
            row.update(
                capture_id=capture["capture_id"],
                identity_source=capture.get("identity_source") or "none",
                capture_started_at=capture.get("capture_started_at"),
                first_seen_at=stamp,
                last_seen_at=stamp,
            )
            rows.append(row)
        with self.exporter._db() as conn:
            conn.executemany(sql, rows)

    def _record_success(self, source, count, now):
        retention = {
            "prometheus": self.PROMETHEUS_RETENTION_DAYS,
            "loki": self.LOKI_RETENTION_DAYS,
            "info": self.INFO_RETENTION_DAYS,
        }[source]
        # coverage_from is now - retention + one day: a run older than that
        # may have lost its telemetry to retention, so its absence proves
        # nothing. Written on the first complete answer and never moved.
        coverage_from = self._iso(now - timedelta(days=retention - 1))
        with self.exporter._db() as conn:
            conn.execute(
                """
                INSERT INTO capture_source
                    (source, coverage_from, last_ok_at, last_ok_count, last_error)
                VALUES (:source, :coverage_from, :now, :count, '')
                ON CONFLICT(source) DO UPDATE SET
                    coverage_from = CASE WHEN capture_source.coverage_from = ''
                        THEN :coverage_from ELSE capture_source.coverage_from END,
                    last_ok_at = :now,
                    last_ok_count = :count,
                    last_error = ''
                """,
                {
                    "source": source, "coverage_from": coverage_from,
                    "now": self._iso(now), "count": count,
                },
            )

    def _record_failure(self, source, exc, now):
        message = str(exc)[:300] or exc.__class__.__name__
        with self.exporter._db() as conn:
            conn.execute(
                """
                INSERT INTO capture_source
                    (source, coverage_from, last_ok_at, last_ok_count, last_error, last_error_at)
                VALUES (:source, '', NULL, 0, :error, :now)
                ON CONFLICT(source) DO UPDATE SET
                    last_error = :error,
                    last_error_at = :now
                """,
                {"source": source, "error": message, "now": self._iso(now)},
            )

    def _prune(self, now):
        cutoff = self._iso(now - timedelta(days=self.PRUNE_DAYS))
        with self.exporter._db() as conn:
            conn.execute("DELETE FROM captures WHERE last_seen_at < ?", (cutoff,))

    @staticmethod
    def _iso(value):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")

    @staticmethod
    def _parse_iso(value):
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)

    # -- request path ------------------------------------------------------
    def source_summary(self, now=None):
        """The `source` block of /api/ci-observe/runs.

        Aggregated conservatively across the three sources: a run is inside
        coverage only if it is inside every source's, and judgeable only if
        every source answered after it finished. `state` is ok, partial or
        unknown.
        """
        now = now or datetime.now(timezone.utc)
        with self.exporter._db() as conn:
            rows = {
                row["source"]: dict(row)
                for row in conn.execute("SELECT * FROM capture_source")
            }
            total = conn.execute("SELECT COUNT(*) FROM captures").fetchone()[0]
        sources = []
        last_oks = []
        coverage_froms = []
        for name in self.SOURCES:
            row = rows.get(name) or {
                "source": name, "coverage_from": "", "last_ok_at": None,
                "last_ok_count": 0, "last_error": "", "last_error_at": None,
            }
            last_ok = self._parse_iso(row["last_ok_at"])
            coverage_from = self._parse_iso(row["coverage_from"])
            last_oks.append(last_ok)
            coverage_froms.append(coverage_from)
            sources.append({
                "source": name,
                "coverage_from": row["coverage_from"] or "",
                "last_ok_at": row["last_ok_at"] or "",
                "last_ok_count": row["last_ok_count"] or 0,
                "last_error": row["last_error"] or "",
                "last_error_at": row["last_error_at"] or "",
                "fresh": bool(last_ok and (now - last_ok).total_seconds() <= self.STALE_SECONDS),
            })
        answered = [value for value in last_oks if value is not None]
        if not answered:
            state = "unknown"
        elif len(answered) < len(self.SOURCES):
            state = "partial"
        elif all(now - value <= timedelta(seconds=self.STALE_SECONDS) for value in answered):
            state = "ok"
        else:
            state = "partial"
        rejected = []
        for values in self.rejected.values():
            rejected.extend(values)
        rejected = sorted(set(rejected))
        last_ok_at = min(answered) if answered else None
        coverage_from = max(coverage_froms) if answered and all(coverage_froms) else None
        return {
            "state": state,
            "last_ok_at": self._iso(last_ok_at) if last_ok_at else "",
            "coverage_from": self._iso(coverage_from) if coverage_from else "",
            "captures": total,
            "rejected": {
                "count": len(rejected),
                "ids": rejected[: self.MAX_REJECTED_NAMES],
            },
            "sources": sources,
        }

    def capture_ids_by_run(self, days=30, now=None):
        """{run id: [capture id, ...]} from SQLite. The Pull requests page
        reads this, so it never pays a Tempo query for a capture link."""
        now = now or datetime.now(timezone.utc)
        since = self._iso(now - timedelta(days=days))
        with self.exporter._db() as conn:
            rows = conn.execute(
                "SELECT run_id, capture_id FROM captures "
                "WHERE run_id != '' AND last_seen_at >= ? ORDER BY run_id, capture_id",
                (since,),
            ).fetchall()
        captures = {}
        for row in rows:
            captures.setdefault(row["run_id"], []).append(row["capture_id"])
        return captures

    def captures_json(self, params):
        """GET /api/ci-observe/captures: registry rows, newest seen first."""
        now = datetime.now(timezone.utc)
        days, limit = self._window(params), self._limit(params)
        window_from = self._iso(now - timedelta(days=days))
        # An explicit but empty lookup is the Find box with nothing typed. It
        # must answer "no rows", not every capture in the window.
        blank_lookup = [
            name
            for name in ("capture_id", "run_id", "suite")
            if name in params and not (params[name][0] or "").strip()
        ]
        if blank_lookup:
            return {
                "days": days,
                "window_from": window_from,
                "window_to": self._iso(now),
                "captures": [],
                "truncated": False,
                "counts": {"returned": 0, "matched": 0},
                "notes": [
                    f"the {name} lookup is empty; enter a value, or clear it to list every capture"
                    for name in blank_lookup
                ],
            }
        where = ["last_seen_at >= :since"]
        args = {"since": window_from, "fetch": limit + 1}
        for name, column in (
            ("capture_id", "capture_id"),
            ("run_id", "run_id"),
            ("suite", "suite"),
        ):
            value = (params.get(name, [""])[0] or "").strip()
            if value:
                where.append(f"{column} = :{name}")
                args[name] = value
        sql = (
            "SELECT capture_id, run_id, run_attempt, suite, pr, workflow, "
            "test_ref, test_sha, test_infra_ref, test_infra_sha, "
            "test_infra_workflow_sha, test_suite, test_filter, test_marker, "
            "session_trace_id, identity_source, capture_started_at, "
            "first_seen_at, last_seen_at, "
            "COALESCE(capture_started_at, "
            "strftime('%Y-%m-%dT%H:%M:%SZ', first_seen_at, '-2 hours')) AS capture_window_from, "
            "last_seen_at AS capture_window_to, "
            "COUNT(*) OVER () AS matched "
            "FROM captures WHERE " + " AND ".join(where) +
            " ORDER BY last_seen_at DESC, capture_id LIMIT :fetch"
        )
        with self.exporter._db() as conn:
            rows = [dict(row) for row in conn.execute(sql, args)]
        matched = rows[0]["matched"] if rows else 0
        truncated = len(rows) > limit
        for row in rows[:limit]:
            row.pop("matched", None)
            row["capture_window_from_ms"] = epoch_ms(row["capture_window_from"])
            row["capture_window_to_ms"] = epoch_ms(row["capture_window_to"])
        return {
            "days": days,
            "window_from": window_from,
            "window_to": self._iso(now),
            "captures": rows[:limit],
            "truncated": truncated,
            "counts": {"returned": min(len(rows), limit), "matched": matched},
            "notes": [],
        }

    def cohorts_json(self, params):
        """GET /api/ci-observe/cohorts: exact cohorts plus the ungrouped rows.

        A cohort is one exact combination of the six identity fields, and
        only rows with identity_source=info and all six fields present and
        not `unknown` take part. An empty field means the info metric never
        carried it, and the Compare span queries would never match it. Everything else is listed under `ungrouped`; "unknown" is never
        used as a cohort value. The requested ref is metadata: the same
        commit can be named `main` and a tag, and that must not split a
        cohort.
        """
        now = datetime.now(timezone.utc)
        days, limit = self._window(params), self._limit(params)
        window_from = self._iso(now - timedelta(days=days))
        fields = self.COHORT_FIELDS
        complete = " AND ".join(
            f"LOWER(COALESCE({field}, '')) NOT IN ('', 'unknown')"
            for field in self.COHORT_REQUIRED_FIELDS
        )
        group_by = ", ".join(fields)
        args = {"since": window_from, "fetch": limit + 1, "ungrouped_fetch": limit + 1}
        with self.exporter._db() as conn:
            cohorts = [dict(row) for row in conn.execute(
                f"""
                SELECT {group_by}, MIN(test_ref) AS test_ref,
                       GROUP_CONCAT(DISTINCT test_ref) AS test_refs,
                       COUNT(*) AS captures,
                       MIN(first_seen_at) AS first_seen_at,
                       MAX(last_seen_at) AS last_seen_at,
                       GROUP_CONCAT(capture_id) AS capture_ids,
                       COUNT(*) OVER () AS matched
                FROM captures
                WHERE last_seen_at >= :since
                  AND identity_source = 'info'
                  AND {complete}
                GROUP BY {group_by}
                ORDER BY last_seen_at DESC, {group_by}
                LIMIT :fetch
                """,
                args,
            )]
            ungrouped = [dict(row) for row in conn.execute(
                f"""
                SELECT capture_id, run_id, run_attempt, suite, pr, workflow,
                       test_ref, test_sha, test_infra_ref, test_infra_sha,
                       test_infra_workflow_sha, test_suite, test_filter,
                       test_marker, identity_source, capture_started_at,
                       first_seen_at, last_seen_at,
                       -- A row without an info-metric start time still needs
                       -- a window that contains the capture: it was first
                       -- seen within a poll interval of starting, so two
                       -- hours back is a safe lower bound.
                       COALESCE(
                           capture_started_at,
                           strftime('%Y-%m-%dT%H:%M:%SZ', first_seen_at, '-2 hours')
                       ) AS capture_window_from,
                       last_seen_at AS capture_window_to
                FROM captures
                WHERE last_seen_at >= :since
                  AND (identity_source != 'info' OR NOT ({complete}))
                ORDER BY last_seen_at DESC, capture_id
                LIMIT :ungrouped_fetch
                """,
                args,
            )]
        matched = cohorts[0]["matched"] if cohorts else 0
        truncated = len(cohorts) > limit or len(ungrouped) > limit
        for row in cohorts[:limit]:
            row["capture_ids"] = sorted((row.get("capture_ids") or "").split(","))
            row.pop("matched", None)
        ungrouped = [
            row
            | {
                "reason": self._ungrouped_reason(row),
                "capture_window_from_ms": epoch_ms(row["capture_window_from"]),
                "capture_window_to_ms": epoch_ms(row["capture_window_to"]),
            }
            for row in ungrouped[:limit]
        ]
        notes = []
        if truncated:
            notes.append(
                f"the row limit ({limit}) was reached; narrow the window to see "
                "every cohort and ungrouped capture"
            )
        return {
            "days": days,
            "window_from": window_from,
            "window_to": self._iso(now),
            "group_by": list(fields),
            "cohorts": cohorts[:limit],
            "ungrouped": ungrouped,
            "truncated": truncated,
            "counts": {
                "cohorts": min(len(cohorts), limit),
                "cohorts_matched": matched,
                "ungrouped": min(len(ungrouped), limit),
            },
            "source": self.source_summary(now),
            "notes": notes,
        }

    def _ungrouped_reason(self, row):
        """Why a capture is not in a cohort, in plain words."""
        if row.get("identity_source") != "info":
            return "no identity from the info metric"
        missing = [
            field for field in self.COHORT_REQUIRED_FIELDS
            if not (row.get(field) or "").strip()
        ]
        if missing:
            return "missing identity: " + ", ".join(missing)
        unknown = [
            field for field in self.COHORT_FIELDS
            if (row.get(field) or "").strip().lower() == "unknown"
        ]
        return "unknown identity: " + ", ".join(unknown)

    def _window(self, params):
        return self._int_param(params, "days", 7, 1, 60)

    def _limit(self, params):
        return self._int_param(params, "limit", 200, 1, self.MAX_LIMIT)

    @staticmethod
    def _int_param(params, name, default, low, high):
        try:
            value = int(params.get(name, [""])[0] or default)
        except (TypeError, ValueError):
            value = default
        return max(low, min(value, high))


# ---------------------------------------------------------------------------
# Exporter logic
# ---------------------------------------------------------------------------
class WorkflowExporter:
    # Ordered category mapping — first match wins (case-insensitive substring).
    # automation and ai are both checked before BOTH "e2e" and the broad
    # "ci" catch-all (test/check/build): before ci so bot-maintenance
    # workflows like "Remove ok-to-test on new push" don't get caught by
    # ci's "test" pattern, and before e2e so bot workflows that merely
    # reference e2e without running it don't get caught by e2e's bare
    # "e2e" substring -- confirmed live: "E2E on CodeRabbit approval"
    # (kicks off the real e2e workflows via the GitHub API, runs none
    # itself), "Remove e2e-ready label on new push" (label housekeeping),
    # "Scan E2E logs" (log retention), "E2E on unlock label" (same
    # API-trigger pattern as the CodeRabbit-approval workflow, just a
    # different label as the source event -- its only job is "start-e2e",
    # which calls the GitHub API and runs no test of its own), and
    # "Reserve E2E comment slot on start" (posts a placeholder PR comment when an
    # e2e starts, on a GitHub-hosted runner -- skipped for most runs, never a
    # test), "AI diagnostic (E2E fork PR failures)" (a post-hoc bot that inspects
    # an already-completed e2e run's logs and posts/updates a PR comment --
    # "Resolve PR"/"Mark Resolved"/"Diagnose" jobs, no test execution)
    # were all miscategorized "e2e" and polluting e2e pass-rate/infra-
    # failure stats with runs that never executed a single real test.
    # ai is its own category (split out from automation) rather than
    # folded into it, so it gets its own queued/in-progress gauges and
    # failure_reason semantics (see AI_DIAGNOSIS_STEP and
    # _classify_failure_reason's "ai" branch) instead of being invisible
    # inside automation's aggregate counts.
    # release is checked before ci too, so "Build container image" matches
    # "container image" instead of ci's generic "build" pattern.
    WORKFLOW_CATEGORIES: ClassVar[dict[str, list[str]]] = {
        "automation": ["bump", "dependabot", "copilot", "slash", "ok-to-test",
                       "coderabbit approval", "e2e-ready label", "scan e2e logs",
                       "e2e on unlock label", "reserve e2e comment"],
        "ai":         ["ai diagnostic"],
        # Every suite workflow's stored name categorizes as e2e, not just the
        # ones with "e2e" in them: the integration suites' leg-row names
        # ("IT fulfillment (Tests)", ...) carry "tests", which the ci patterns
        # below would otherwise catch -- flipping rows the exporter's
        # _integration_leg_records already stores as e2e (the startup
        # recategorization does exactly that). Derived from
        # ci_observe_phases.SUITE_WORKFLOWS so a future suite whose name
        # lacks "e2e" cannot hit the same bug.
        "e2e":        ["e2e", *(name.lower()
                                for names in ci_observe_phases.SUITE_WORKFLOWS.values()
                                for name in names)],
        "lint":       ["pre-commit", "lint", "checklist", "kustomize", "check image"],
        "release":    ["publish", "container image", "mirror"],
        "ci":         ["ci", "test", "check", "build"],
    }

    # GitHub Actions synthetic "workflow runs" that aren't real CI: e.g. the
    # Dependency Graph's auto-generated "Configured Graph Update: ... #<id>"
    # entries (actor dependabot[bot], event "dynamic"). Each has a unique
    # auto-generated name embedding a numeric ID, so it can never be merged
    # with anything else -- left unfiltered, every one of these becomes a
    # permanent single-occurrence entry bloating every workflow-grouped panel.
    IGNORED_EVENTS = {"dynamic"}

    # Steps across e2e flavors (VMaaS, BMaaS, CaaS, Netris) that
    # represent the product actually being installed/tested, as opposed to
    # CI plumbing (checkout, secret-fetching, cluster/infra provisioning,
    # teardown, notifications). Deliberately a *small*, stable allowlist
    # of "real work" steps rather than an ever-growing list of every infra
    # step name -- each e2e flavor invents its own setup/teardown step
    # names (e.g. BMaaS's "Setup virtual BareMetalHosts", Netris's "Deploy
    # Netris lab"), so enumerating infra steps requires updating this list
    # every time a new flavor ships; enumerating the few genuine test/
    # install steps does not. A step failing here means OSAC itself likely
    # broke; anything else failing means CI/environment broke instead.
    # Used to classify presubmit failures into failure_reason "infra" vs
    # "test" (see _classify_failure_reason).
    TEST_STEPS = frozenset({
        "Install OSAC",
        "Install infrastructure operators",
        "Deploy OSAC (make deploy-osac)",
        "Deploy OSAC from snapshot (make deploy-osac)",
        "Run E2E tests",
        "Run CaaS e2e tests",
        # The Tests workflow's integration legs (the four IT suites of
        # ci_observe_phases): the installs on Kind, the CaaS environment
        # make prepare builds, and the suites themselves.
        "Install infrastructure on Kind",
        "Prepare CaaS integration environment",
        "Run integration tests",
        "Run CaaS integration tests",
        "Test BMF NetBox Secret lookup",
    })

    # The one step, shared verbatim by both phases of the AI diagnostic
    # pipeline (Phase 1: embedded directly in a failed E2E *-Full-Install
    # job, categorized "e2e" not "ai" -- see WORKFLOW_CATEGORIES; Phase 2:
    # the "diagnose / Diagnose" job in the "AI diagnostic (E2E fork PR
    # failures)" listener workflow, categorized "ai"), that represents the
    # AI actually being invoked -- see osac-test-infra's own
    # ai-diagnose-failure.py, called from this exact step name in both
    # ai-diagnostic-e2e.yml and each e2e-*-full-install.yml. Every OTHER
    # step in the Diagnose job (minting a token, fetching the diff,
    # posting the comment, ...) is plumbing around this one; a "skipped"
    # Diagnose job never reaches it at all -- most commonly because there
    # was no open PR to diagnose, or the E2E job it's listening to never
    # actually ran a test in the first place (see _is_gate_job). Used only
    # for the "ai" category's failure_reason classification below -- e2e's
    # own TEST_STEPS/failure_reason logic is untouched by this.
    AI_DIAGNOSIS_STEP = "Run AI failure diagnosis"

    # Suffix used by pure pass-through relay jobs/workflows that exist only
    # to give the merge-queue ruleset a stable required-check name -- e.g.
    # "label-gate" (a whole workflow) and "e2e-caas-gate" (one job within a
    # bigger e2e workflow, alongside the real "e2e-caas-full-install" job).
    # Neither adds test/infra signal of its own: a job-level gate's only
    # step is "if an upstream job failed, exit 1", which would otherwise
    # misclassify as failure_reason "infra" (it never matches TEST_STEPS)
    # even when the real failure was already correctly classified from the
    # actual e2e job in the same run; a workflow-level gate like
    # "label-gate" is almost always a trivial auto-pass on merge_group and
    # a real-but-unrelated label check on pull_request, neither of which is
    # "CI health" signal worth counting.
    GATE_NAME_SUFFIX = "-gate"

    # Other known plumbing jobs that precede the real e2e job within each
    # e2e-*-full-install run (see osac/.github/workflows/e2e-*-full-install.yml)
    # but don't follow the "-gate" suffix convention: "changes" (dorny/paths-filter
    # precondition -- should the expensive e2e job run at all) and
    # "e2e-readiness" (fleet/capacity precondition). A failure here means a
    # precondition wasn't met, not that OSAC itself broke -- when
    # "e2e-readiness" fails, the real e2e job is skipped entirely (confirmed
    # live), so there's no product signal to attribute the failure to.
    # A small, stable, explicit list rather than a broader substring guess,
    # for the same reason TEST_STEPS above is a small allowlist rather than
    # an ever-growing denylist of infra step names.
    GATE_JOB_NAMES = frozenset({"changes", "e2e-readiness"})

    @staticmethod
    def _is_gate_name(name):
        """Whole-workflow gate check (e.g. "label-gate") -- suffix only."""
        return (name or "").lower().endswith(WorkflowExporter.GATE_NAME_SUFFIX)

    @staticmethod
    def _is_gate_job(name):
        """Job-level gate/precondition check within a bigger workflow run --
        suffix match (e.g. "e2e-caas-gate") or one of GATE_JOB_NAMES.
        """
        lname = (name or "").lower()
        return lname.endswith(WorkflowExporter.GATE_NAME_SUFFIX) or lname in WorkflowExporter.GATE_JOB_NAMES

    # The pull-request flow's own workflows (osac-ci's shared flow, called from
    # each repo's e2e-pr.yml / e2e-queue.yml / e2e-review-relay.yml / e2e-comment.yml). One run of
    # them holds the orchestration jobs (decide, track, finish, plan: seconds on
    # a GitHub-hosted runner) and, when the change needs them, the real suite
    # jobs (hours on the self-hosted fleet). Most runs hold no suite at all
    # (docs only, waiting for an approval, a request answered by the comment),
    # so the workflow name alone cannot say "this ran an e2e": counting them all
    # as e2e fills the pass rate with runs that tested nothing and the queue
    # panels with runs that never wait for a runner. They are "automation"
    # unless a suite job really ran (see _refine_pipeline_category). The
    # workflow file is the stable identity: the run name changes with every
    # event ("E2E <fork>:<branch> @ <sha>", "E2E #12 (suites checked ...)").
    PIPELINE_WORKFLOW_FILES: ClassVar[dict[str, str]] = {
        "e2e-pr.yml": "E2E for pull requests",
        "e2e-queue.yml": "E2E for the merge queue",
        "e2e-review-relay.yml": "E2E review relay",
        "e2e-comment.yml": "E2E comment",
    }
    PIPELINE_WORKFLOW_NAMES = frozenset(PIPELINE_WORKFLOW_FILES.values())

    # Jobs of those workflows that only decide, report or record. They are
    # always jobs of a called workflow, so they carry the "<caller job> / <job>"
    # prefix (e.g. "decide / Remove the relay run"); requiring it keeps an
    # ordinary job that happens to be called "plan" (osac's ci.yml has one)
    # out of the plumbing list.
    ORCHESTRATION_JOB_RE = re.compile(r"^(decide|track|finish|plan) / ")

    # The job that really runs a suite: "<caller job> / e2e-<suite>-full-install
    # / <job>" (e.g. "caas / e2e-caas-full-install / e2e").
    SUITE_JOB_RE = re.compile(r"(^| / )e2e-[a-z0-9-]*full-install( / |$)")
    ACTIVE_JOB_STATUSES = frozenset({"queued", "in_progress", "waiting", "pending", "requested"})

    @staticmethod
    def _pipeline_workflow_name(run):
        """The stable name of a pull-request-flow workflow run, or "" when the
        run belongs to any other workflow. Keyed by the workflow file
        (".github/workflows/e2e-pr.yml"), because the run name varies."""
        path = (run.get("path") or "").split("@", 1)[0]
        return WorkflowExporter.PIPELINE_WORKFLOW_FILES.get(path.rsplit("/", 1)[-1], "")

    @staticmethod
    def _is_orchestration_job(name):
        return bool(WorkflowExporter.ORCHESTRATION_JOB_RE.match((name or "").strip()))

    @staticmethod
    def _is_plumbing(job):
        """A job that is not a test of its own run row: a gate/precondition job
        (any workflow), or a job whose steps belong to a row of its own -- a
        suite of the pull-request flow's run, or an integration leg of an
        Integration Tests or CI run (marked by _refine_pipeline_category and
        _refine_integration_legs, only in those workflows). Such a suite or
        leg is stored as a row of its own (see _suite_records), so the run's
        row holds none of its steps."""
        return (
            bool(job.get("pipeline_plumbing"))
            or bool(job.get("pipeline_suite"))
            or WorkflowExporter._is_gate_job(job.get("name"))
        )

    @staticmethod
    def _is_suite_job(job):
        return bool(WorkflowExporter.SUITE_JOB_RE.search((job.get("name") or "").strip()))

    @staticmethod
    def _suite_of(job):
        """The suite a job of a flow run belongs to: the caller job id before the
        first " / " ("vmaas", "caas", "bmaas", "netris"), "" for any other job.
        A suite can have several jobs (netris: authorize, provision, push-secrets,
        e2e, teardown); they all carry that prefix."""
        name = (job.get("name") or "").strip()
        if " / " not in name or not WorkflowExporter._is_suite_job(job):
            return ""
        return name.split(" / ", 1)[0].strip()

    @staticmethod
    def _suite_result(group, active=False):
        """What one suite's jobs say, as the status/conclusion of its row, or ""
        when it produced no test result: "success" (its test job passed),
        "failure" (a job failed or timed out), "in_progress" / "queued" (still
        going or waiting for a runner, only while the run is active). A suite
        that was skipped, never started or was cancelled is no e2e result and
        gets no row: the run's own row (category automation) still shows it."""
        if active and any(j.get("status") in WorkflowExporter.ACTIVE_JOB_STATUSES for j in group):
            return "in_progress" if any(j.get("status") == "in_progress" for j in group) else "queued"
        if any(j.get("conclusion") in ("failure", "timed_out") for j in group):
            return "failure"
        tests = [j for j in group if (j.get("name") or "").rstrip().endswith(" / e2e")] or group
        if tests and all(j.get("conclusion") == "success" for j in tests):
            return "success"
        return ""

    @staticmethod
    def _refine_run_record(record, jobs, active=False):
        """Refine a run record from its jobs, wherever they are known: the
        pull-request flow's job marks (see _refine_pipeline_category), then
        the integration legs' stored-elsewhere marks (see
        _refine_integration_legs). Both read the jobs before the record's
        steps and failure classification are built."""
        WorkflowExporter._refine_pipeline_category(record, jobs, active=active)
        WorkflowExporter._refine_integration_legs(record, jobs)

    @staticmethod
    def _refine_pipeline_category(record, jobs, active=False):
        """Mark the jobs of a pull-request-flow run: orchestration jobs as
        plumbing, suite jobs as stored elsewhere (see _suite_records). The run's
        own row stays "automation": it is the flow's bookkeeping, not an e2e
        test, and each suite that ran is a row of its own. Called wherever the
        run's jobs are known, before their steps and failures are read. No-op
        for any other workflow."""
        if record.get("workflow") not in WorkflowExporter.PIPELINE_WORKFLOW_NAMES:
            return
        for j in jobs or []:
            if WorkflowExporter._is_orchestration_job(j.get("name")):
                j["pipeline_plumbing"] = True
            elif WorkflowExporter._is_suite_job(j):
                j["pipeline_suite"] = True

    @staticmethod
    def _integration_leg_kind(job):
        """The integration-test kind of a called Tests job ("it-fulfillment-service"),
        "" for any other job. A leg of the osac mono-repo's unit and integration
        matrix is a called job of the reusable tests.yml, and it carries its
        caller's job name as a prefix, so the last " / " part is the leg; a
        CI run's sharded fulfillment legs append the group number to it, which
        ci_observe_phases.integration_leg_kind strips."""
        return ci_observe_phases.integration_leg_kind(job.get("name"))

    # The stored workflow names of the integration-leg rows (the Tests callers' and the
    # flake campaigns'). Their category is "e2e" for ci-observe, but each leg is a job of
    # a GitHub-hosted runner, not of the e2e runner pool the by-category gauges and the
    # "now" tiles size.
    INTEGRATION_ROW_WORKFLOWS: ClassVar[frozenset[str]] = frozenset(
        name.lower()
        for name in (*ci_observe_phases.IT_SUITE_WORKFLOWS.values(), *ci_observe_phases.IT_FLAKE_SUITE_WORKFLOWS.values())
    )

    @staticmethod
    def _is_integration_row(record):
        """True for the row of one integration leg (see INTEGRATION_ROW_WORKFLOWS)."""
        return (record.get("workflow") or "").strip().lower() in WorkflowExporter.INTEGRATION_ROW_WORKFLOWS

    @staticmethod
    def _is_integration_leg_run(record):
        """True for a run of the osac mono-repo's three integration-test
        callers (ci_observe_phases.IT_WORKFLOW, CI_WORKFLOW,
        FLAKE_WORKFLOW): the scheduled, manual and nightly Integration Tests
        workflow, the pull-request and merge-queue CI workflow whose matrix
        holds the legs most runs actually contain, and the flake-detection
        campaigns whose repetition matrix holds a hundred-plus executions of
        every leg on one fixed commit."""
        name = (record.get("workflow") or "").strip().lower()
        return name in (ci_observe_phases.IT_WORKFLOW.lower(), ci_observe_phases.CI_WORKFLOW.lower(),
                        ci_observe_phases.FLAKE_WORKFLOW.lower())

    @staticmethod
    def _refine_integration_legs(record, jobs):
        """Mark the in-scope integration legs of an Integration Tests, CI or
        Flake detection run as stored elsewhere (see
        _integration_leg_records): each of the four in-scope kinds
        (ci_observe_phases.IT_JOB_SUITES) becomes an e2e row of its own
        under its suite's workflow name, so the run's own row keeps the
        workflow's name and category and holds none of their steps -- the
        same shape the pull-request flow's suites follow (see
        _refine_pipeline_category). A scheduled Integration Tests run
        contains every leg; a CI run contains the legs its paths-filter
        plan picked, zero or more; a flake-detection campaign contains a
        repetition of every leg per repetition job. Every other leg (unit
        tests, contract checks, the installer, preflight and AAP suites) is
        out of scope and stays a job of the run's own row. Called wherever
        _refine_pipeline_category is, before the failure classification.
        No-op for any other workflow."""
        if not WorkflowExporter._is_integration_leg_run(record):
            return
        for job in jobs or []:
            if ci_observe_phases.IT_JOB_SUITES.get(WorkflowExporter._integration_leg_kind(job)):
                job["pipeline_suite"] = True

    SUITE_ROW_KIND: ClassVar[dict[str, str]] = {
        "E2E for pull requests": "pull requests",
        "E2E for the merge queue": "merge queue",
    }

    # The stored workflow names of the integration suites' leg rows,
    # lowercased (ci_observe_phases.IT_SUITE_WORKFLOWS,
    # IT_FLAKE_SUITE_WORKFLOWS): a leg row wears one with a job id; a
    # run-level row wearing the plain Tests name is a stale rename of the
    # old single-suite refine (see git history: _refine_integration_suite),
    # which named a whole Integration Tests run after its first in-scope
    # leg whatever the job order happened to be. The leg catch-up restores
    # those run rows to the workflow's own name.
    INTEGRATION_SUITE_WORKFLOWS = frozenset(
        name.lower()
        for names in (ci_observe_phases.IT_SUITE_WORKFLOWS, ci_observe_phases.IT_FLAKE_SUITE_WORKFLOWS)
        for name in names.values()
    )

    def _suite_records(self, record, jobs, active=False):
        """One "e2e" row per suite that produced a result in a run, each
        counted as one e2e test and built from the run's row and the suite's
        own jobs: the pull-request flow's suites (vmaas, caas, bmaas,
        netris ...), and the integration legs of an Integration Tests or CI
        run. [] for any other workflow. The row's id is the id of the
        suite's main job, its "suite" and "run_id" keys tell it from a run
        (the active-run tracking is by run)."""
        if not jobs:
            return []
        if record.get("workflow") in WorkflowExporter.PIPELINE_WORKFLOW_NAMES:
            return self._flow_suite_records(record, jobs, active)
        return self._integration_leg_records(record, jobs, active)

    def _flow_suite_records(self, record, jobs, active=False):
        """The pull-request flow's rows (see _suite_records): one per suite
        whose caller job appears in the run's jobs."""
        groups = {}
        for job in jobs:
            suite = self._suite_of(job)
            if suite:
                groups.setdefault(suite, []).append({**job, "pipeline_suite": False})
        kind = self.SUITE_ROW_KIND.get(record["workflow"], record["workflow"])
        rows = []
        for suite, group in groups.items():
            main = next((j for j in group if (j.get("name") or "").rstrip().endswith(" / e2e")), group[0])
            row = self._suite_row(record, group, f"E2E {suite} ({kind})", main, active)
            if row:
                rows.append(row)
        return rows

    def _integration_leg_records(self, record, jobs, active=False):
        """The integration rows (see _suite_records): one per in-scope
        integration leg JOB the run contains -- a leg is one called job, so
        a CI or Integration Tests run yields one row per leg it holds and a
        flake-detection campaign one row per repetition (each repetition
        job has its own id) -- each built from the run's record and that
        job, under the suite's workflow name so every ci-observe reader
        maps it like any other suite run: IT_SUITE_WORKFLOWS for the Tests
        callers, IT_FLAKE_SUITE_WORKFLOWS for the campaigns (the name is
        what trigger_key reads "flake" off, and what keeps the campaigns
        out of the default population). A leg that was skipped, never
        started or was cancelled produced no result and gets no row: the
        run's own row still shows it."""
        if not WorkflowExporter._is_integration_leg_run(record):
            return []
        flake = (record.get("workflow") or "").strip().lower() == ci_observe_phases.FLAKE_WORKFLOW.lower()
        names = ci_observe_phases.IT_FLAKE_SUITE_WORKFLOWS if flake else ci_observe_phases.IT_SUITE_WORKFLOWS
        rows = []
        for job in jobs:
            suite = ci_observe_phases.IT_JOB_SUITES.get(WorkflowExporter._integration_leg_kind(job))
            if not suite:
                continue
            group = [{**job, "pipeline_suite": False}]
            row = self._suite_row(record, group, names[suite], group[0], active)
            if row:
                rows.append(row)
        return rows

    def _suite_row(self, record, group, workflow, main, active=False):
        """One suite's row (a pull-request flow's suite or an integration
        leg): the run's record under the suite's own workflow name, its id
        the suite's main job id, its status, conclusion, duration, steps and
        timeline the group's own -- a merge-queue run holds every suite and
        a CI run every leg, and each row times only its own. None when the
        group produced no result (skipped, cancelled, never started)."""
        result = self._suite_result(group, active)
        if not result:
            return None
        started = min((j["started_at"] for j in group if j.get("started_at")), default="")
        ended = max((j["completed_at"] for j in group if j.get("completed_at")), default="")
        duration_s = 0.0
        if started:
            try:
                t0 = datetime.fromisoformat(started.replace("Z", "+00:00"))
                t1 = (
                    datetime.fromisoformat(ended.replace("Z", "+00:00"))
                    if ended and result in ("success", "failure")
                    else datetime.now(timezone.utc)
                )
                duration_s = max(0.0, (t1 - t0).total_seconds())
            except (ValueError, TypeError):
                pass
        timeline = self._extract_timeline(group)
        row = {k: v for k, v in record.items() if k != "zombie"}
        row.update({
            "id": main["id"],
            "job_name": timeline[0].get("name") if len(timeline) == 1 else None,
            "workflow": workflow,
            "display_name": f"{record['repo']} / {workflow}",
            "category": "e2e",
            "status": result,
            "conclusion": "" if result in ("in_progress", "queued") else result,
            "duration_s": round(duration_s) if duration_s is not None else None,
            "duration": self._fmt_duration(duration_s),
            "updated_at": ended if result in ("success", "failure") else "",
            "url": main.get("html_url") or record.get("url", ""),
            "runner_name": self._extract_runner_names(group),
            "steps": self._extract_step_durations(group),
            "timeline_json": json.dumps(timeline, separators=(",", ":")),
            "failure_reason": "",
            "failed_step": "",
            "suite": True,
            "run_id": record["id"],
            # The attempt the suite's own test job ran in. A re-run of the
            # failed jobs moves the run to the next attempt, and a suite
            # that did not run again keeps its job, and its attempt.
            "run_attempt": main.get("run_attempt") or record.get("run_attempt"),
        })
        failed = self._extract_failed_steps(group) if result == "failure" else []
        if result == "failure":
            row["failure_reason"] = self._classify_failure_reason("e2e", failed, group)
            if failed:
                row["failed_step"] = "; ".join(f["display"] for f in failed)
        row["_failed"] = failed
        return row

    @staticmethod
    def _is_gate_only_failure(jobs):
        """True if every FAILED job in this run's job list is a gate/
        precondition job (see _is_gate_job) -- i.e. "e2e-readiness" (or
        another precondition) failed, the real e2e job was never even
        started (GitHub reports it "skipped"), and the only "failure"
        conclusions in the whole run belong to gate jobs relaying that
        upstream skip (confirmed live: osac run 32196167957 -- changes:
        success, e2e-readiness: failure, e2e-vmaas-gate: failure,
        e2e-vmaas-full-install: skipped). Nothing broke (not infra) and
        nothing ran (not test) -- there's no e2e signal in this run at all.
        """
        failed_jobs = [j for j in (jobs or []) if j.get("conclusion") == "failure"]
        if not failed_jobs:
            return False
        return all(WorkflowExporter._is_plumbing(j) for j in failed_jobs)

    @staticmethod
    def _classify_failure_reason(category, failed_steps, jobs=None):
        """category: only "e2e" and "ai" jobs get classified. Returns
        "n/a" for any other category.

        failed_steps: the list from _extract_failed_steps
        ([{"display":.., "step":..}, ...]), already excluding gate/
        precondition jobs (see _is_gate_job). Only used for "e2e".
        jobs: the raw per-job list from _fetch_run_jobs. Used by "e2e" only
        to detect the gate-only-failure case below (pass None when
        unavailable, e.g. reclassifying from already-stored text, to skip
        that check); used by "ai" as its ONLY input (see below).

        For "e2e": returns "gate" if every job that actually failed was a
        gate/precondition job (see _is_gate_only_failure) -- excluded from
        all stats by get_jobs_json, not just this infra/test breakdown,
        since it's neither. Otherwise "test" if any failed step is in
        TEST_STEPS (OSAC's own install/test execution), "infra" if there's
        failure detail but none of it is a test step, and "infra" too when
        there's no per-step detail at all (e.g. the job itself shows
        conclusion "cancelled" with zero recorded steps even though the
        run's overall conclusion is "failure" -- a real observed case: a
        runner-level crash/timeout that GitHub cancelled mid-job). A
        genuine product/test failure always produces step-level data (a
        red "Run E2E tests" step); the total absence of any step data is
        itself an infra-level symptom, not an ambiguous third category.

        For "ai": returns "ran" if AI_DIAGNOSIS_STEP appears, with a
        non-skipped conclusion, in ANY job in `jobs`; "skipped" otherwise;
        "n/a" if `jobs` itself is falsy (e.g. the fetch legitimately
        returned zero job entries). Deliberately independent of the run's
        own conclusion, unlike e2e's classification above -- an AI
        diagnostic run's overall conclusion is essentially always
        "success" whether or not the Diagnose job's real work happened at
        all (see AI_DIAGNOSIS_STEP's docstring), so gating this on
        conclusion == "failure" the way callers do for e2e would never
        fire. Every ingestion call site instead calls this unconditionally
        for "ai" category records via _apply_ai_status.
        """
        if category == "ai":
            if not jobs:
                return "n/a"
            for job in jobs:
                for step in job.get("steps") or []:
                    if (step.get("name") == WorkflowExporter.AI_DIAGNOSIS_STEP
                            and step.get("conclusion") not in (None, "skipped")):
                        return "ran"
            return "skipped"
        if category != "e2e":
            return "n/a"
        if jobs is not None and WorkflowExporter._is_gate_only_failure(jobs):
            return "gate"
        if not failed_steps:
            return "infra"
        for f in failed_steps:
            if f["step"] in WorkflowExporter.TEST_STEPS:
                return "test"
        return "infra"

    # The steps that run pytest. TEST_STEPS above also holds install steps
    # (the exporter counts them as "test" for its failure stats), and it
    # predates the capture wrapper's own step name. failure_area reads only
    # these: a run that died in install has no test data, so calling it
    # "Test" would explain nothing.
    TEST_AREA_STEPS = frozenset({
        "Run E2E tests",
        "Run E2E tests (ci-observe capture)",
        "Run CaaS e2e tests",
    })

    @staticmethod
    def _failed_step_name(failed_step: str) -> str:
        """The exact step a failed run stopped in, from its stored failed-step
        text ("job → step; job2 → step2"): the first entry's step. Empty when
        there is no failed step."""
        entries = [entry for entry in (failed_step or "").split("; ") if entry]
        if not entries:
            return ""
        return entries[0].rsplit("→", 1)[-1].strip()

    @staticmethod
    def _failure_area(failed_step):
        """The area a failed run stopped in, from its stored failed-step text
        ("job → step; job2 → step2"): "test", "setup", "gate", or "" when
        there is no failed step (a pass, or a cancelled run with no step).

        Read from the step, not failure_reason: that value counts install
        steps as "test" and does not know the capture wrapper's step name.
        A test step wins over a setup step when a grouped run has both.
        """
        entries = [entry for entry in (failed_step or "").split("; ") if entry]
        if not entries:
            return ""
        areas = set()
        for entry in entries:
            job, _, step = entry.partition(" → ")
            job_name = job.strip().lower()
            gate_job = WorkflowExporter._is_gate_job(job_name) or (
                job_name.rsplit(" / ", 1)[-1] in WorkflowExporter.GATE_JOB_NAMES
            )
            if step in WorkflowExporter.TEST_AREA_STEPS:
                areas.add("test")
            elif gate_job or WorkflowExporter._is_gate_name(step):
                areas.add("gate")
            else:
                areas.add("setup")
        if "test" in areas:
            return "test"
        if "setup" in areas:
            return "setup"
        return "gate"

    @staticmethod
    def _apply_ai_status(record, jobs):
        """Set record["failure_reason"] to "ran"/"skipped"/"n/a" for
        category "ai" records, independent of the run's own conclusion --
        see _classify_failure_reason's "ai" branch for why this can't be
        gated on conclusion == "failure" the way e2e's infra/test/gate
        classification is. No-op for every other category.

        Called unconditionally (not just on failure) from each of this
        exporter's ingestion call sites (_backfill_page, _backfill_range,
        initial_load, _process_completed_run), right alongside where
        record["steps"] gets set from the same `jobs` fetch.
        """
        if record.get("category") == "ai":
            record["failure_reason"] = WorkflowExporter._classify_failure_reason("ai", None, jobs)

    @staticmethod
    def _categorize_workflow(name):
        """Categorize a workflow name using substring matching.

        Iterates WORKFLOW_CATEGORIES in order, returns first match.
        Defaults to 'ci' for unknown workflows.
        """
        lower = name.lower()
        for category, patterns in WorkflowExporter.WORKFLOW_CATEGORIES.items():
            for pattern in patterns:
                if pattern in lower:
                    return category
        return "ci"

    @staticmethod
    def _category_of_run(name, conclusion):
        """The category of a run: its workflow's, except that a run GitHub
        skipped as a whole ran no job at all, so it is no e2e signal even when
        the workflow's name says "E2E" (e.g. a Netris caller on pull_request_target
        whose `if` was false). Such a run is "automation"."""
        category = WorkflowExporter._categorize_workflow(name)
        if category == "e2e" and conclusion == "skipped":
            return "automation"
        return category

    @property
    def headers(self):
        """Built for each request: an app token expires within the hour.
        Headers assigned explicitly are used as they are."""
        if self._headers is not None:
            return self._headers
        return {
            "Authorization": f"token {self._github_token()}",
            "Accept": "application/vnd.github.v3+json",
        }

    @headers.setter
    def headers(self, value):
        self._headers = value

    def __init__(self):
        self._headers = None
        self._repos_cache = []
        self._repos_cache_ts = 0
        self._active_repos = None
        self._active_repos_ts = 0
        # Current in-flight runs (queued + in_progress) — pure in-memory,
        # unrelated to the persisted job history below.
        self.active_runs = []
        # Ids of active integration-leg runs (CI, Integration Tests, Flake
        # detection) whose jobs could not be read this cycle. The run list
        # itself is complete, but the legs -- e2e rows only the jobs can
        # produce -- are missing, so only the by-category gauges and the
        # in-progress total are held back (see collect()); zombie counting
        # and the dropped-run catch-up depend on the run list alone.
        self._active_jobs_unread = set()
        # Zombie detection caches, keyed by (run id, run_attempt) -- see
        # _is_zombie_run. _runs_with_jobs: seen with >=1 job.
        # _zombie_recheck_at: confirmed jobless -> time.monotonic() of the
        # next jobs fetch.
        self._runs_with_jobs = set()
        self._zombie_recheck_at = {}
        self._lock = threading.Lock()
        # Branch-to-PR mapping: {repo: {branch: (pr_num, pr_url)}}
        self._pr_map = {}
        self._pr_map_ts = 0
        self._pr_backfill_done = False
        # The last X-RateLimit-Remaining GitHub sent, None before the first
        # call. The timeline catch-up and the reconciliation read it.
        self._rate_limit_remaining = None
        # time.monotonic() of the last reconciliation; None runs one on the
        # first cycle, which also covers what a restart missed.
        self._reconciled_at = None
        # time.monotonic() of the last gap check; None runs one on the first
        # cycle, so a restart proves the whole window before it trusts it.
        self._gap_checked_at = None
        # The last freshness error logged per store, so a store that stays
        # unreadable logs once per distinct reason, not once per cycle.
        self._store_freshness_errors: dict[str, str] = {}
        # The same for the coverage-metric reads.
        self._coverage_metrics_errors: dict[str, str] = {}
        # Run-evidence lookup for /api/ci-observe/run (see
        # get_ci_observe_run_json and ci_observe_run_evidence.py): parsed
        # native JUnit results and run metadata fetched on demand from
        # GitHub, keyed by (kind, run id[, run attempt]), bounded and
        # cached. It holds this exporter as the shared DB, GitHub API and
        # headers -- no second poller, no new artifact.
        self._run_evidence = CIObserveRunEvidence(self)
        # The capture registry: the union of Prometheus, Loki and the info
        # metric, polled every 60 seconds into workflow-exporter.db. The
        # request path only ever reads this table (see CaptureRegistry).
        self._captures = CaptureRegistry(self)
        # The E2E run list with its capture verdict, for /api/ci-observe/runs
        # (see get_ci_observe_runs_json and ci_observe_runs.py). It reads the
        # job history and the capture registry above, both SQLite; Tempo is
        # never called.
        self._runs = CIObserveRuns(self)
        # The Capture document: one session trace fetched by id and classified
        # (see ci_observe_capture_view.py). Cached and single-flighted; the
        # Capture dashboard is the only reader.
        self._capture_view = CIObserveCaptureView(self)
        # The at-a-glance documents behind the ci-observe Overview, time,
        # failure and test pages (ci_observe_insights.py): read-only over
        # this DB and trends.db, cached per parameter set.
        self._insights = CIObserveInsights(DB_FILE, os.path.join(CACHE_DIR, "trends.db"))
        # The fleet endpoints' instant-query results (see the fleet block
        # below): {query text: (read at, result list)}. A read that failed
        # is not cached -- the next request retries; the HTTP handler is
        # threaded, so every read and write holds the lock.
        self._fleet_cache = {}
        self._fleet_cache_lock = threading.Lock()
        self._init_db()

    # -- SQLite persistence ---------------------------------------------------
    #
    # Job history lives in a SQLite DB (DB_FILE), not in memory: at 30 days
    # of retention (~35-40k jobs at current CI volume) a JSON-file dump on
    # every 90s poll cycle -- the previous design -- rewrites the entire
    # history every cycle, and every dashboard query re-scans the entire
    # list in Python. SQLite gives cheap appends and indexed queries
    # instead. Connections are opened short-lived, per operation, rather
    # than shared across threads (the collect() polling loop and the HTTP
    # handler both touch the DB) -- simplest way to avoid sqlite3's
    # same-thread restriction without adding a lock, and cheap enough at
    # this call frequency.

    def _db(self):
        conn = sqlite3.connect(DB_FILE, timeout=5)
        conn.execute("PRAGMA busy_timeout=5000")
        conn.row_factory = sqlite3.Row
        return conn

    def _init_db(self):
        os.makedirs(CACHE_DIR, exist_ok=True)
        with self._db() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(f"""
                CREATE TABLE IF NOT EXISTS jobs (
                    {JOB_COLUMNS[0]} INTEGER PRIMARY KEY,
                    {", ".join(f"{c} TEXT" if c not in ("duration_s", "run_number", "run_attempt")
                                else f"{c} INTEGER" for c in JOB_COLUMNS[1:])}
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_created_at ON jobs(created_at)")
            # The ci-observe run index walks one category over a date range.
            # A composite index reads those rows directly instead of scanning
            # every workflow's jobs in the window.
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_category_created ON jobs(category, created_at)"
            )
            # Add columns introduced after the table was first created --
            # CREATE TABLE IF NOT EXISTS doesn't alter an existing table's
            # schema, so a DB from before pr_url/pr_display existed needs
            # an explicit migration.
            existing_cols = {row[1] for row in conn.execute("PRAGMA table_info(jobs)")}
            for col in ("pr_url", "pr_display", "failure_reason", "runner_name", "head_sha", "run_id",
                        "timeline_json"):
                if col not in existing_cols:
                    conn.execute(f"ALTER TABLE jobs ADD COLUMN {col} TEXT DEFAULT ''")
            # The run index joins captures to jobs on the GitHub run id. The
            # index keeps that lookup one statement over run-level rows.
            conn.execute("CREATE INDEX IF NOT EXISTS idx_jobs_run ON jobs(run_id)")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS pr_merges (
                    id INTEGER PRIMARY KEY,
                    repo TEXT,
                    number INTEGER,
                    title TEXT,
                    author TEXT,
                    created_at TEXT,
                    merged_at TEXT,
                    merge_seconds INTEGER,
                    first_approval_at TEXT,
                    approval_to_merge_seconds INTEGER,
                    retest_count INTEGER
                )
            """)
            conn.execute("CREATE INDEX IF NOT EXISTS idx_pr_merges_merged_at ON pr_merges(merged_at)")
            pr_merges_cols = {row[1] for row in conn.execute("PRAGMA table_info(pr_merges)")}
            for col in ("first_approval_at", "queued_at"):
                if col not in pr_merges_cols:
                    conn.execute(f"ALTER TABLE pr_merges ADD COLUMN {col} TEXT")
            for col in ("approval_to_merge_seconds", "retest_count", "queue_wait_seconds",
                        "approval_to_queue_seconds", "via_merge_queue"):
                if col not in pr_merges_cols:
                    conn.execute(f"ALTER TABLE pr_merges ADD COLUMN {col} INTEGER")
            # One row per (repo, day) of the retention window, written by the
            # hourly gap check: GitHub's completed-run count for the day, the
            # difference a verification could not store (dynamic runs, a run
            # created at the day's edge and counted on both days), the stored
            # count, and the state the comparison ended in.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS day_checks (
                    repo TEXT NOT NULL,
                    day TEXT NOT NULL,
                    expected INTEGER,
                    adjustment INTEGER NOT NULL DEFAULT 0,
                    stored INTEGER,
                    missing INTEGER,
                    state TEXT NOT NULL,
                    error TEXT NOT NULL DEFAULT '',
                    checked_at TEXT NOT NULL,
                    PRIMARY KEY (repo, day)
                )
            """)
            # One row per (repo, day) the attempt sweep listed whole: when,
            # how many runs GitHub listed, how many had a newer attempt than
            # the stored one and were stored again, and why a sweep failed.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS attempt_sweeps (
                    repo TEXT NOT NULL,
                    day TEXT NOT NULL,
                    swept_at TEXT NOT NULL,
                    listed INTEGER,
                    refreshed INTEGER,
                    error TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (repo, day)
                )
            """)
            # One row per run whose integration legs the leg catch-up
            # examined (see _backfill_integration_legs_if_needed): the mark
            # that keeps a runless re-examination from repeating forever, and
            # the timestamp whose minimum bounds the catch-up to rows stored
            # before the first examination -- rows ingested since already
            # carry their legs. The table holds one small row per examined
            # run and never grows after the initial catch-up drains.
            conn.execute("""
                CREATE TABLE IF NOT EXISTS integration_leg_checks (
                    run_id INTEGER PRIMARY KEY,
                    checked_at TEXT NOT NULL
                )
            """)
            # The capture registry the request path reads (see
            # CaptureRegistry): captures and the per-source coverage rows.
            self._captures.ensure_schema(conn)
        self._backfill_job_run_ids_if_needed()
        self._migrate_json_cache_if_needed()
        self._backfill_pr_data_from_legacy_cache()
        self._backfill_pr_approval_data_if_needed()
        self._purge_ignored_events_if_needed()
        self._recategorize_jobs_if_needed()
        self._reclassify_failure_reasons_if_needed()
        self._reclassify_ai_status_if_needed()
        self._clean_hosted_runner_noise_if_needed()
        self._normalize_pipeline_rows_if_needed()

    def _purge_ignored_events_if_needed(self):
        """One-time cleanup of already-stored jobs whose event is now in
        IGNORED_EVENTS (e.g. GitHub's Dependency Graph auto-submission runs,
        event "dynamic") -- these were persisted before that filter existed
        at ingestion time, and each has a unique auto-generated name that
        permanently bloats every workflow-grouped panel. Safe to re-run:
        no-op once they're gone.
        """
        placeholders = ", ".join("?" for _ in self.IGNORED_EVENTS)
        with self._db() as conn:
            cur = conn.execute(
                f"DELETE FROM jobs WHERE event IN ({placeholders})",
                tuple(self.IGNORED_EVENTS),
            )
            if cur.rowcount:
                logger.info(
                    "Purged %d stored job(s) with now-ignored event type(s) %s",
                    cur.rowcount, sorted(self.IGNORED_EVENTS),
                )

    def _recategorize_jobs_if_needed(self):
        """Re-apply _category_of_run to already-stored jobs.

        Category is computed once at insert time and stored, so a
        WORKFLOW_CATEGORIES change (e.g. checking automation before the
        broad "ci" catch-all) only affects new rows unless existing ones
        are re-walked here. Safe to re-run every startup: no-op once every
        row's stored category already matches what _category_of_run
        would assign today (a skipped run of an "E2E ..." workflow is automation).
        """
        with self._db() as conn:
            rows = conn.execute("SELECT id, workflow, category, conclusion FROM jobs").fetchall()
            updated = 0
            for row in rows:
                if row["workflow"] in self.PIPELINE_WORKFLOW_NAMES:
                    # Decided by the run's jobs when it was stored, not by its name.
                    continue
                correct = self._category_of_run(row["workflow"], row["conclusion"])
                if correct != row["category"]:
                    conn.execute(
                        "UPDATE jobs SET category = ? WHERE id = ?", (correct, row["id"])
                    )
                    updated += 1
            if updated:
                logger.info(
                    "Recategorized %d job(s) after a WORKFLOW_CATEGORIES change", updated
                )

    def _reclassify_failure_reasons_if_needed(self):
        """Re-apply _classify_failure_reason to already-stored failed jobs.

        failure_reason is computed at ingestion time from live per-step API
        data, but rows stored before this field existed only have the
        already-flattened `failed_step` text ("job -> step; job2 -> step2").
        Re-parses that stored text (no GitHub API calls needed) so existing
        history gets (re)classified too, not just new rows. Also re-checks
        rows already classified "infra" or "test" -- a TEST_STEPS change
        (e.g. covering a new e2e flavor's step names) only affects new rows
        unless existing ones are re-walked here, same rationale as
        _recategorize_jobs_if_needed for WORKFLOW_CATEGORIES. Safe to
        re-run every startup: no-op once every failed row already matches
        what _classify_failure_reason would assign today.

        The live-jobs list _classify_failure_reason optionally uses to
        detect a gate-only failure (see _is_gate_only_failure) isn't
        available here -- only the flattened text is stored, not each
        job's raw conclusion. Approximated instead from the stored
        "job -> step" entries themselves: if every entry's job name is a
        gate job (rows recorded before the ingestion-time gate filter
        existed still have these), it's a gate-only failure by the same
        definition. Rows recorded after that filter existed have an empty
        failed_step for a true gate-only failure (the entries were already
        dropped before storage) -- for those, an empty failed_step is
        genuinely ambiguous from text alone (it could equally mean "no
        data at all", which is legitimately "infra"), so a row already
        classified "gate" is left as-is rather than re-derived here.
        Without that, every exporter restart would silently flip an
        already-correct "gate" row back to "infra" the moment its
        failed_step happens to be empty -- confirmed live, e.g. osac run
        #32265159432, reclassified back and forth across restarts before
        this guard existed.

        Excludes category "ai" rows: this function only knows how to
        re-derive e2e's gate/test/infra reasons from stored failed_step
        text, which doesn't apply to "ai"'s ran/skipped classification at
        all (see _classify_failure_reason's "ai" branch) -- calling it on
        one with jobs=None would return "n/a" and silently clobber an
        already-correct "ran"/"skipped" value on every restart.
        _reclassify_ai_status_if_needed handles "ai" rows separately, from
        stored steps_json instead of failed_step text.
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, category, failed_step, failure_reason FROM jobs "
                "WHERE conclusion = 'failure' AND category != 'ai'"
            ).fetchall()
            updated = 0
            for row in rows:
                entries = [e for e in (row["failed_step"] or "").split("; ") if e]
                if row["category"] == "e2e" and entries and all(
                    self._is_gate_job(entry.split(" → ")[0]) for entry in entries
                ):
                    reason = "gate"
                elif row["category"] == "e2e" and not entries and row["failure_reason"] == "gate":
                    reason = "gate"
                else:
                    steps = [{"step": entry.split(" → ")[-1]} for entry in entries]
                    reason = self._classify_failure_reason(row["category"], steps)
                if reason != row["failure_reason"]:
                    conn.execute(
                        "UPDATE jobs SET failure_reason = ? WHERE id = ?", (reason, row["id"])
                    )
                    updated += 1
            if updated:
                logger.info(
                    "Reclassified failure_reason for %d already-stored failed job(s)", updated
                )

    def _reclassify_ai_status_if_needed(self):
        """Backfill failure_reason ("ran"/"skipped") for already-stored
        "ai" category rows -- e.g. rows just recategorized from
        "automation" to "ai" by _recategorize_jobs_if_needed above (a
        fresh deploy of the "ai" category itself), or upgraded via a
        WORKFLOW_CATEGORIES/AI_DIAGNOSIS_STEP change later.

        No GitHub API calls: reuses the already-stored steps_json (see
        _extract_step_durations). Its presence for AI_DIAGNOSIS_STEP is a
        reliable enough signal from stored data alone even though
        steps_json doesn't retain each step's conclusion (unlike the live
        `jobs` _classify_failure_reason's "ai" branch prefers) -- the
        Diagnose job is only ever entirely skipped or fully executed,
        never partially, and _extract_step_durations already drops every
        step belonging to a job whose OWN conclusion isn't success/failure
        (i.e. a skipped Diagnose job contributes zero steps at all) -- so
        "does AI_DIAGNOSIS_STEP appear in the stored list" and "did it
        have a non-skipped conclusion" agree in every real case this
        pipeline produces.

        Safe to re-run every startup: no-op once every "ai" row already
        has the correct value.

        A row with empty/malformed steps_json is genuinely ambiguous from
        stored data alone -- it can mean either a legitimately skipped
        Diagnose job (the common case) or "the jobs fetch itself returned
        zero entries" (the rare, degenerate case _classify_failure_reason's
        "ai" branch calls "n/a" at ingestion time, when it still had the
        live `jobs` list to tell the two apart). Rewriting an existing
        "n/a" to "skipped" here would assert something this migration
        can't actually verify -- so an existing "n/a" is left alone in
        that case rather than downgraded; only a row with real step data
        gets (re)classified to "ran"/"skipped".
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, steps_json, failure_reason FROM jobs WHERE category = 'ai'"
            ).fetchall()
            updated = 0
            for row in rows:
                try:
                    steps = json.loads(row["steps_json"] or "[]")
                except (json.JSONDecodeError, TypeError):
                    steps = []
                if not steps:
                    if row["failure_reason"] == "n/a":
                        continue
                    reason = "skipped"
                else:
                    reason = "ran" if any(
                        s.get("name") == WorkflowExporter.AI_DIAGNOSIS_STEP for s in steps
                    ) else "skipped"
                if reason != row["failure_reason"]:
                    conn.execute(
                        "UPDATE jobs SET failure_reason = ? WHERE id = ?", (reason, row["id"])
                    )
                    updated += 1
            if updated:
                logger.info(
                    "Reclassified failure_reason for %d already-stored 'ai' job(s)", updated
                )

    def _clean_hosted_runner_noise_if_needed(self):
        """Strip GitHub-hosted runner entries ("GitHub Actions <id>") from
        runner_name on already-stored rows -- that exclusion was added
        after runner_name tracking already existed, so rows ingested in
        between have the noise baked in. Pure string cleanup on the
        already-stored value, no GitHub API calls needed. Safe to re-run:
        no-op once every stored row is already clean.
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, runner_name FROM jobs WHERE runner_name LIKE '%GitHub Actions %'"
            ).fetchall()
            updated = 0
            for row in rows:
                names = [
                    n for n in row["runner_name"].split(", ")
                    if n and not n.startswith("GitHub Actions ")
                ]
                cleaned = ", ".join(names)
                if cleaned != row["runner_name"]:
                    conn.execute(
                        "UPDATE jobs SET runner_name = ? WHERE id = ?", (cleaned, row["id"])
                    )
                    updated += 1
            if updated:
                logger.info(
                    "Cleaned GitHub-hosted-runner noise from %d already-stored job(s)", updated
                )

    # Run names the pull-request flow gave its runs before they were stored
    # under the workflow's own name (see PIPELINE_WORKFLOW_FILES).
    PIPELINE_RUN_NAME_RE = re.compile(
        r"^E2E (#\d+ \(.*\)|\S+:\S+ @ [0-9a-f]{7,40})$"
    )

    def _normalize_pipeline_rows_if_needed(self):
        """Move already-stored pull-request-flow runs to the stable workflow
        name and file them under "automation".

        Rows stored before the flow had its own handling carry the run name
        ("E2E <repo>:<branch> @ <sha>") and the "e2e" category the name gave
        them (also "E2E for the merge queue" and "E2E review relay", which
        were always "e2e" by name); rows stored since carry "e2e" when a suite
        ran in them. A flow run is bookkeeping, not an e2e test: the tests are
        the rows of its suites (see _suite_records), which the jobs of an
        already-stored run can no longer give, so the run's row is always
        "automation". Safe to re-run: a row already under its stable name as
        "automation" is left alone.
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, repo, workflow, runner_name, category FROM jobs "
                "WHERE workflow LIKE 'E2E %'"
            ).fetchall()
            updated = 0
            for row in rows:
                name = row["workflow"]
                if name in self.PIPELINE_WORKFLOW_NAMES:
                    label = name
                elif self.PIPELINE_RUN_NAME_RE.match(name):
                    # Every run named after its commit or its comment is a
                    # decision run of e2e-pr.yml (also on a merge queue branch).
                    label = self.PIPELINE_WORKFLOW_FILES["e2e-pr.yml"]
                else:
                    continue
                category = "automation"
                if label == name and category == row["category"]:
                    continue
                conn.execute(
                    "UPDATE jobs SET workflow = ?, display_name = ?, category = ?, "
                    "failure_reason = CASE WHEN ? = 'automation' THEN 'n/a' ELSE failure_reason END "
                    "WHERE id = ?",
                    (label, f"{row['repo']} / {label}", category, category, row["id"]),
                )
                updated += 1
            if updated:
                logger.info(
                    "Moved %d stored pull-request-flow run(s) to their stable workflow name", updated
                )

    def _migrate_json_cache_if_needed(self):
        """One-time import of the legacy JSON cache into the new DB.

        Only runs if the jobs table is empty and the old cache file exists
        -- preserves whatever history was already collected under the old
        design instead of starting from zero. The old file is renamed
        (not deleted) so it isn't re-imported on the next restart.
        """
        if not os.path.exists(LEGACY_CACHE_FILE):
            return
        with self._db() as conn:
            count = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        if count > 0:
            return

        try:
            with open(LEGACY_CACHE_FILE) as f:
                data = json.load(f)
            jobs = data.get("recent_jobs", [])
            imported = 0
            for job in jobs:
                if "display_name" not in job:
                    repo = job.get("repo", "")
                    wf = job.get("workflow", "unknown")
                    job["display_name"] = f"{repo} / {wf}"
                if "category" not in job:
                    job["category"] = self._categorize_workflow(
                        job.get("workflow", "unknown"))
                if self._upsert_job(job):
                    imported += 1
            os.replace(LEGACY_CACHE_FILE, LEGACY_CACHE_FILE + ".migrated")
            logger.info("Migrated %d/%d jobs from legacy JSON cache into SQLite",
                         imported, len(jobs))
        except Exception:
            logger.exception("Failed to migrate legacy JSON cache")

    def _backfill_pr_data_from_legacy_cache(self):
        """One-time backfill of pr_url/pr_display for jobs already imported
        from the legacy JSON cache before pr_url/pr_display were tracked.

        _migrate_json_cache_if_needed() only imports once (it skips the
        whole file if the jobs table is already non-empty), so if that
        import already ran before pr_url/pr_display existed in
        JOB_COLUMNS, those rows are stuck without PR info even though the
        renamed cache file still has it. Re-reads that renamed file (if
        still present) and patches matching rows, then renames it again so
        this doesn't re-scan it on every restart.
        """
        migrated_file = LEGACY_CACHE_FILE + ".migrated"
        if not os.path.exists(migrated_file):
            return
        try:
            with open(migrated_file) as f:
                data = json.load(f)
            updated = 0
            with self._db() as conn:
                for job in data.get("recent_jobs", []):
                    if not job.get("pr_url"):
                        continue
                    cur = conn.execute(
                        "UPDATE jobs SET pr_url = :pr_url, pr_display = :pr_display "
                        "WHERE id = :id AND (pr_url IS NULL OR pr_url = '')",
                        {
                            "pr_url": job["pr_url"],
                            "pr_display": job.get("pr_display", ""),
                            "id": job["id"],
                        },
                    )
                    updated += cur.rowcount
            os.replace(migrated_file, migrated_file + ".pr-backfilled")
            logger.info("Backfilled pr_url/pr_display for %d historical jobs", updated)
        except Exception:
            logger.exception("Failed to backfill PR data from legacy cache")

    def _upsert_job(self, record):
        """Insert a job record, or overwrite it if a row with the same id
        already exists but with an older run_attempt, or with the same attempt
        and another, non-empty conclusion.

        A GitHub run keeps the same id across re-runs (e.g. "re-run failed
        jobs") -- only run_attempt increments and the run's own
        conclusion/duration/steps change to reflect the latest attempt.
        Without this, a failed run that's later successfully re-run would
        leave a permanently stale "failure" row, since the id alone would
        already look "seen".

        The same attempt changes its result when a run that waited for
        approval (action_required) is approved and runs, and a row stored
        before its run finished has no result yet. An empty conclusion never
        overwrites a stored one.

        Returns True if a row was inserted or updated, False if an
        existing row was already as current (i.e. nothing changed).
        """
        row = {c: record.get(c) for c in JOB_COLUMNS if c != "steps_json"}
        row["id"] = record.get("id")
        # A suite row carries its parent run's id in record["run_id"]; a
        # run-level row is its own run. Stored as TEXT because a capture id
        # embeds the run id as text.
        row["run_id"] = str(record.get("run_id") or record.get("id") or "")
        row["steps_json"] = json.dumps(record.get("steps", []))
        placeholders = ", ".join(f":{c}" for c in JOB_COLUMNS)
        update_clause = ", ".join(
            f"{c} = excluded.{c}" for c in JOB_COLUMNS if c != "id"
        )
        with self._db() as conn:
            cur = conn.execute(
                f"INSERT INTO jobs ({', '.join(JOB_COLUMNS)}) VALUES ({placeholders}) "
                f"ON CONFLICT(id) DO UPDATE SET {update_clause} "
                f"WHERE excluded.run_attempt > jobs.run_attempt "
                f"OR (excluded.run_attempt = jobs.run_attempt AND COALESCE(excluded.conclusion, '') != '' "
                f"AND COALESCE(excluded.conclusion, '') != COALESCE(jobs.conclusion, ''))",
                row,
            )
            return cur.rowcount > 0

    def _upsert_job_and_suites(self, record, jobs):
        """Upsert a run's row and, for a pull-request-flow run, the row of each
        suite that produced a result. Returns whether the run's row was
        inserted or updated."""
        stored = self._upsert_job(record)
        if stored:
            for suite in self._suite_records(record, jobs):
                self._upsert_job(suite)
        return stored

    def _backfill_job_run_ids_if_needed(self):
        """Fill jobs.run_id from the run URL for rows stored before the
        column existed.

        The URL carries the run id: ".../actions/runs/<run id>" for a
        run-level row and ".../actions/runs/<run id>/job/<job id>" for a
        suite row. Idempotent: rows that already have a run_id are skipped,
        and a URL that does not match stays empty rather than guessing.
        """
        with self._db() as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(jobs)")}
            if not {"url", "run_id"} <= columns:
                # A very old schema (the migration test's table) has neither
                # the URL nor the column; there is nothing to backfill.
                return
            rows = conn.execute(
                "SELECT id, url FROM jobs WHERE COALESCE(run_id, '') = ''"
            ).fetchall()
            updates = []
            for row in rows:
                match = re.search(r"/actions/runs/(\d+)", row["url"] or "")
                if match:
                    updates.append((match.group(1), row["id"]))
            if updates:
                conn.executemany("UPDATE jobs SET run_id = ? WHERE id = ?", updates)
        if updates:
            logger.info("Backfilled run_id on %d stored job row(s)", len(updates))

    def _backfill_timelines_if_needed(self, limit=None):
        """Give stored E2E rows the timeline they were stored without.

        Rows written before timeline_json existed have step durations but no
        job or step timestamps, so the time page cannot tell their wait for
        a runner or where a timed-out run stopped. A few rows per poll
        cycle, newest first, refetch their jobs (one call each) and store
        the timeline; the rest wait for the next cycle. The pass waits while
        the shared GitHub budget is below TIMELINE_BACKFILL_MIN_RATE_LIMIT.

        Only rows of in-scope suite runs (ci_observe_phases.suite_key) are
        fetched: the ci-observe pages read no other row's timeline, and the
        dry-run, cancel-stale and netris rows outnumber them.

        A row's own jobs are those of its attempt. A suite row of the
        pull-request or merge-queue flow keeps only its suite's jobs, the
        same group _suite_records stored it from. A failed fetch leaves the
        row for a later cycle; a run with no jobs at all stores "[]" so it
        is not fetched again. Returns the number of rows updated.
        """
        limit = TIMELINE_BACKFILL_PER_CYCLE if limit is None else limit
        if not self._github_token() or limit <= 0:
            return 0
        if (self._rate_limit_remaining is not None
                and self._rate_limit_remaining < TIMELINE_BACKFILL_MIN_RATE_LIMIT):
            return 0
        rows = []
        with self._db() as conn:
            for row in conn.execute(
                "SELECT id, repo, run_id, run_attempt, workflow FROM jobs "
                "WHERE category = 'e2e' AND COALESCE(timeline_json, '') = '' "
                "AND COALESCE(conclusion, '') != '' AND COALESCE(run_id, '') != '' "
                "ORDER BY created_at DESC"
            ):
                if not ci_observe_phases.suite_key(row["workflow"]):
                    continue
                rows.append(row)
                if len(rows) >= limit:
                    break
        updated = 0
        for row in rows:
            try:
                run_id = int(row["run_id"])
            except (TypeError, ValueError):
                continue
            jobs = self._fetch_run_jobs(row["repo"], run_id, row["run_attempt"] or 1)
            if jobs is None:
                continue
            if row["id"] == run_id:
                stub = {"workflow": row["workflow"], "category": "e2e"}
                self._refine_pipeline_category(stub, jobs)
                group = jobs
            else:
                group = self._suite_row_group(jobs, row["workflow"], row["id"])
            timeline = json.dumps(self._extract_timeline(group), separators=(",", ":"))
            with self._db() as conn:
                conn.execute(
                    "UPDATE jobs SET timeline_json = ? WHERE id = ? AND COALESCE(timeline_json, '') = ''",
                    (timeline, row["id"]),
                )
            updated += 1
        if updated:
            logger.info("Stored the job timeline of %d earlier E2E row(s)", updated)
        return updated

    def _suite_row_group(self, jobs, workflow, row_id):
        """The jobs a stored suite row keeps (see _backfill_timelines_if_needed):
        the ones under its suite's caller job ("vmaas / e2e-vmaas-full-install
        / e2e"), or, for an integration leg row, its own job -- a flake
        campaign holds a repetition per leg, and the row's id is the
        repetition job's. Unmarked either way, the same group the row was
        stored from."""
        name = (workflow or "").strip().lower()
        if name in WorkflowExporter.INTEGRATION_SUITE_WORKFLOWS:
            return [
                {**job, "pipeline_suite": False}
                for job in jobs
                if job.get("id") == row_id
            ]
        suite = (workflow or "").split(" ", 2)[1] if " " in (workflow or "") else ""
        return [
            {**job, "pipeline_suite": False}
            for job in jobs
            if self._suite_of(job) and self._suite_of(job).lower() == suite.lower()
        ]

    def _backfill_integration_legs_if_needed(self, limit=None):
        """Give the integration legs of already-stored runs the suite rows
        this refinement introduced (see _integration_leg_records).

        A run's legs are only readable from its jobs, and its own row never
        changes shape once they are stored, so rows stored before the
        refinement ran are examined here instead of on every listing pass
        (see _needs_upsert): every stored CI, Integration Tests and Flake
        detection run row created before the first examination -- roughly
        the ~6,700 CI rows of a full 30-day window, most holding one or
        more legs -- plus the rows the old single-suite refine renamed to a
        suite's name, which are restored to the workflow's own name and
        category while their legs become rows of their own. Each examined
        parent also gets its own steps and failed step rebuilt with the
        same builders a fresh ingestion uses (out-of-scope jobs kept, leg
        steps and leg-pointing failed steps gone) and written back
        explicitly, because _upsert_job will not rewrite an unchanged run.
        A few runs per poll cycle, newest first, refetch their jobs (one
        call each); the rest wait for the next cycle, and the pass waits
        while the shared GitHub budget is below
        INTEGRATION_LEG_BACKFILL_MIN_RATE_LIMIT.

        Each examined run is marked in integration_leg_checks whatever its
        jobs hold: a CI run whose plan picked no in-scope leg has no leg
        rows to show for the fetch, and without the mark it would be
        examined again on every cycle. The minimum checked_at bounds the
        examination to rows created before it -- rows ingested since
        already carry their legs -- and a run that already has a leg row
        (a late-listed run stored by the new code) is skipped without a
        fetch. A failed fetch leaves the run for a later cycle. Returns
        the number of runs examined.
        """
        limit = INTEGRATION_LEG_BACKFILL_PER_CYCLE if limit is None else limit
        if not self._github_token() or limit <= 0:
            return 0
        if (self._rate_limit_remaining is not None
                and self._rate_limit_remaining < INTEGRATION_LEG_BACKFILL_MIN_RATE_LIMIT):
            return 0
        now_stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        with self._db() as conn:
            # Rows created after the first examination were ingested with
            # their legs; before it (or with no examination yet) they were
            # not, and neither the workflow name nor the stored steps can
            # tell the two apart -- a run whose legs sit past the jobs
            # page cap has no leg steps stored either.
            since = conn.execute(
                "SELECT MIN(checked_at) FROM integration_leg_checks"
            ).fetchone()[0] or now_stamp
            rows = conn.execute(
                "SELECT * FROM jobs j"
                " WHERE j.run_id = CAST(j.id AS TEXT)"
                " AND COALESCE(j.conclusion, '') != '' AND COALESCE(j.created_at, '') != ''"
                " AND j.created_at < ?"
                " AND (LOWER(COALESCE(j.workflow, '')) IN (?, ?, ?)"
                f" OR LOWER(COALESCE(j.workflow, '')) IN ({', '.join('?' * len(WorkflowExporter.INTEGRATION_SUITE_WORKFLOWS))}))"
                " AND NOT EXISTS (SELECT 1 FROM integration_leg_checks c WHERE c.run_id = j.id)"
                " AND NOT EXISTS (SELECT 1 FROM jobs l"
                " WHERE l.run_id = CAST(j.id AS TEXT) AND l.id != j.id)"
                " ORDER BY j.created_at DESC"
                " LIMIT ?",
                (since, ci_observe_phases.IT_WORKFLOW.lower(), ci_observe_phases.CI_WORKFLOW.lower(),
                 ci_observe_phases.FLAKE_WORKFLOW.lower(),
                 *WorkflowExporter.INTEGRATION_SUITE_WORKFLOWS, limit),
            ).fetchall()
        examined = 0
        for row in rows:
            jobs = self._fetch_run_jobs(row["repo"], row["id"], row["run_attempt"] or 1)
            if jobs is None:
                continue  # a failed fetch leaves the run for a later cycle
            record = dict(row)
            record["steps"] = json.loads(record.pop("steps_json") or "[]")
            renamed = (record.get("workflow") or "").strip().lower() in WorkflowExporter.INTEGRATION_SUITE_WORKFLOWS
            if renamed:
                # The old single-suite refine renamed the run's own row to
                # its first leg's suite: back to the workflow's own name,
                # the legs are rows of their own now.
                record["workflow"] = ci_observe_phases.IT_WORKFLOW
                record["display_name"] = f"{record['repo']} / {ci_observe_phases.IT_WORKFLOW}"
                record["category"] = WorkflowExporter._category_of_run(
                    ci_observe_phases.IT_WORKFLOW, record.get("conclusion") or "")
            self._refine_run_record(record, jobs)
            # Rebuild the parent's own details with the same builders a
            # fresh ingestion uses: the legs' steps moved to rows of their
            # own, and a failed_step that still points at a leg (or, for a
            # renamed parent, the rename's e2e classification) must not
            # survive on the run's row. _upsert_job would not write any of
            # this back -- an unchanged run's row is already current to it
            # -- so the values are persisted explicitly below.
            failed = self._extract_failed_steps(jobs) if record.get("conclusion") == "failure" else []
            if record.get("conclusion") == "failure":
                record["failure_reason"] = self._classify_failure_reason(record.get("category", ""), failed, jobs)
                record["failed_step"] = "; ".join(f["display"] for f in failed)
            else:
                record["failure_reason"] = None
                record["failed_step"] = ""
            record["steps"] = self._extract_step_durations(jobs)
            for suite in self._suite_records(record, jobs):
                self._upsert_job(suite)
            with self._db() as conn:
                if renamed:
                    conn.execute(
                        "UPDATE jobs SET workflow = ?, display_name = ?, category = ? WHERE id = ?",
                        (ci_observe_phases.IT_WORKFLOW, record["display_name"], record["category"], row["id"]),
                    )
                conn.execute(
                    "UPDATE jobs SET steps_json = ?, failed_step = ?, failure_reason = ? WHERE id = ?",
                    (json.dumps(record["steps"]), record["failed_step"], record["failure_reason"], row["id"]),
                )
                conn.execute(
                    "INSERT OR IGNORE INTO integration_leg_checks (run_id, checked_at) VALUES (?, ?)",
                    (row["id"], now_stamp),
                )
            examined += 1
        if examined:
            logger.info("Examined the integration legs of %d earlier run(s)", examined)
        return examined

    def start_capture_poll(self):
        """Start the 60-second capture registry poll on a daemon thread.

        Only main() calls this: constructing an exporter (as the tests and
        the one-off backfill do) must not start a poller.
        """
        thread = threading.Thread(target=self._captures.poll_forever, daemon=True)
        thread.start()
        return thread

    def _prune_jobs(self):
        """Evict jobs older than JOBS_HISTORY_DAYS, then enforce the hard
        JOBS_HISTORY_MAX_COUNT cap as a disk safety net.
        """
        cutoff = (datetime.now(timezone.utc) - timedelta(days=JOBS_HISTORY_DAYS)).isoformat()
        with self._db() as conn:
            conn.execute("DELETE FROM jobs WHERE created_at < ?", (cutoff,))
            conn.execute(
                "DELETE FROM jobs WHERE id NOT IN "
                "(SELECT id FROM jobs ORDER BY created_at DESC LIMIT ?)",
                (JOBS_HISTORY_MAX_COUNT,),
            )

    def _prune_pr_merges(self):
        """Evict merged-PR records older than JOBS_HISTORY_DAYS (same
        retention window as jobs), then enforce JOBS_HISTORY_MAX_COUNT as a
        disk safety net -- same pattern as _prune_jobs, keyed on merged_at
        instead of created_at since "how far back does PR merge-time data
        go" is what matters for this table.
        """
        cutoff = (datetime.now(timezone.utc) - timedelta(days=JOBS_HISTORY_DAYS)).isoformat()
        with self._db() as conn:
            conn.execute("DELETE FROM pr_merges WHERE merged_at < ?", (cutoff,))
            conn.execute(
                "DELETE FROM pr_merges WHERE id NOT IN "
                "(SELECT id FROM pr_merges ORDER BY merged_at DESC LIMIT ?)",
                (JOBS_HISTORY_MAX_COUNT,),
            )

    def get_cache_coverage(self):
        """Return the oldest job's created_at in the DB -- how far back the
        exporter's data actually goes, independent of any dashboard query
        filters. None if empty.
        """
        with self._db() as conn:
            row = conn.execute("SELECT MIN(created_at) FROM jobs").fetchone()
        return row[0] if row else None

    # -- helpers -------------------------------------------------------------

    def _update_rate_limit(self, resp):
        remaining = resp.headers.get("X-RateLimit-Remaining")
        if remaining is not None:
            api_remaining.labels(org=ORG).set(int(remaining))
            # Kept for the timeline catch-up, which waits while the shared
            # budget is low.
            self._rate_limit_remaining = int(remaining)

    def _get(self, url):
        resp = requests.get(url, headers=self.headers, timeout=15)
        self._update_rate_limit(resp)
        return resp

    def _post(self, url, body):
        """A POST to the GitHub API: the GraphQL query the Pull requests
        page sends for an open pull request's lifecycle. GraphQL has its own
        budget, so the REST rate-limit counters are left as they are."""
        return requests.post(url, json=body, headers=self.headers, timeout=30)

    # -- repo listing --------------------------------------------------------

    def get_repos(self):
        """List non-archived repos in the org (cached 10 min)."""
        now = time.time()
        if self._repos_cache and now - self._repos_cache_ts < 600:
            return self._repos_cache

        repos = []
        url = f"{API_URL}/orgs/{ORG}/repos?per_page=100&type=all"
        while url:
            resp = self._get(url)
            if not resp.ok:
                # A failed listing is not an organization with no
                # repositories. With no previous answer cached, refuse:
                # an empty list here is cached as "no active repos" for
                # 30 minutes and every gauge reads a calm that is not real.
                logger.error("Failed to list repos: %s %s", resp.status_code, resp.text[:200])
                if not self._repos_cache:
                    raise RuntimeError(
                        f"the organization repository listing failed (HTTP {resp.status_code}) and no"
                        " previous listing is cached, so this cycle refuses to publish empty repos"
                    )
                return self._repos_cache
            body = resp.json()
            if not isinstance(body, list):
                logger.error("The repository listing answered something that is not a list")
                if not self._repos_cache:
                    raise RuntimeError("the organization repository listing answered no list")
                return self._repos_cache
            repos.extend(r["name"] for r in body if isinstance(r, dict) and not r.get("archived"))
            url = resp.links.get("next", {}).get("url")

        self._repos_cache = repos
        self._repos_cache_ts = now
        logger.info("Cached %d repos", len(repos))
        return repos

    def get_active_repos(self):
        """Return repos that have at least one workflow run (cached 30 min)."""
        now = time.time()
        if self._active_repos is not None and now - self._active_repos_ts < 1800:
            return self._active_repos

        all_repos = self.get_repos()
        active = []
        for repo in all_repos:
            resp = self._get(
                f"{API_URL}/repos/{ORG}/{repo}/actions/runs?per_page=1"
            )
            if resp.ok:
                total = resp.json().get("total_count")
                if isinstance(total, int):
                    if total > 0:
                        active.append(repo)
                else:
                    # A malformed 200 is a failed probe, not proof of
                    # inactivity: keep the previous membership.
                    was_active = bool(self._active_repos) and repo in self._active_repos
                    logger.error(
                        "The activity probe of %s named no total_count; keeping its"
                        " previous membership (%s)", repo,
                        "active" if was_active else "not active")
                    if was_active:
                        active.append(repo)
            elif resp.status_code == 409:
                continue
            else:
                # A failed probe is not proof the repository has no runs:
                # keep its previous membership instead of silently dropping
                # a monitored repository -- and the gap check with it.
                was_active = bool(self._active_repos) and repo in self._active_repos
                logger.error(
                    "The activity probe of %s failed (HTTP %s); keeping its previous"
                    " membership (%s)", repo, resp.status_code,
                    "active" if was_active else "not active"),
                if was_active:
                    active.append(repo)

        self._active_repos = active
        self._active_repos_ts = now
        logger.info("Active repos (with Actions): %d / %d", len(active), len(all_repos))
        return active

    def _refresh_pr_map(self, repos):
        """Fetch open+recently-closed PRs per repo, build branch->PR map.

        Refreshed at most once per poll cycle (cached for POLL_INTERVAL).
        Costs 1 API call per repo (~5 calls total). The runs API's own
        `pull_requests` field is often empty for a pull_request-triggered
        run, so this is the fallback used to resolve a PR from the run's
        head branch instead.
        """
        now = time.time()
        if self._pr_map and now - self._pr_map_ts < POLL_INTERVAL:
            return
        pr_map = {}
        for repo in repos:
            mapping = {}
            for state in ("open", "closed"):
                url = (f"{API_URL}/repos/{ORG}/{repo}/pulls"
                       f"?state={state}&per_page=30&sort=updated"
                       f"&direction=desc")
                try:
                    resp = self._get(url)
                    if resp.status_code == 200:
                        body = resp.json()
                        if not isinstance(body, list):
                            raise ValueError("the pulls answer is not a list")
                        for pr in body:
                            branch = pr.get("head", {}).get("ref", "")
                            num = pr.get("number")
                            if branch and num:
                                mapping[branch] = (
                                    num,
                                    f"https://github.com/{ORG}/{repo}/pull/{num}",
                                )
                            if state == "closed" and pr.get("merged_at"):
                                self._upsert_pr_merge(repo, pr)
                    else:
                        raise RuntimeError(f"HTTP {resp.status_code}")
                except Exception as error:
                    # A failed listing permanently loses PR attribution for
                    # every run completed this cycle (the row is stored with
                    # an empty pr_display and never revisited), so it is an
                    # ERROR. Entries already read this cycle stay (they are
                    # fresher than the cache); the cached ones fill the rest.
                    logger.error(
                        "The %s pull request listing of %s failed (%s); keeping the"
                        " freshest mapping available", state, repo, error,
                    )
                    previous = (self._pr_map or {}).get(repo) or {}
                    mapping = {**previous, **mapping}
            pr_map[repo] = mapping
        self._pr_map = pr_map
        self._pr_map_ts = now
        total = sum(len(v) for v in pr_map.values())
        logger.info("PR map refreshed: %d branches across %d repos", total, len(pr_map))

    def _lookup_pr(self, repo, branch):
        """Look up PR number and URL from the branch->PR map."""
        mapping = self._pr_map.get(repo, {})
        return mapping.get(branch, (None, ""))

    def _fetch_first_approval(self, repo, pr_number):
        """Earliest human-reviewer APPROVED review's timestamp for a PR.

        Excludes bot reviewers (e.g. coderabbitai[bot]) deliberately --
        automated review tools typically approve within seconds of a PR
        being opened, which would collapse this metric back to roughly
        "time since PR opened" for any PR that has one, defeating the
        entire point of separating approval-to-merge from open-to-merge.

        Returns one of three distinct outcomes, which callers must not
        conflate:
        - a timestamp string: found a human approval.
        - "": the API call succeeded but there's genuinely no human
          approval on record (e.g. merged by an admin override) -- safe
          to store and never re-check.
        - None: the fetch itself failed (network error, rate limit, non-2xx
          response) -- callers must treat this as "unknown, try again
          later", never as "confirmed no approval", or a transient failure
          would get permanently misrecorded as "this PR was never
          approved" and silently exclude it from the metric forever.
        """
        try:
            resp = self._get(f"{API_URL}/repos/{ORG}/{repo}/pulls/{pr_number}/reviews?per_page=100")
        except requests.exceptions.RequestException:
            logger.warning("Failed to fetch reviews for %s#%s (network error), will retry later",
                            repo, pr_number)
            return None
        if not resp.ok:
            return None
        approvals = [
            r for r in resp.json()
            if r.get("state") == "APPROVED" and r.get("user", {}).get("type") != "Bot"
        ]
        if not approvals:
            return ""
        approvals.sort(key=lambda r: r["submitted_at"])
        return approvals[0]["submitted_at"]

    def _count_e2e_retests(self, repo, pr_number):
        """Number of stored e2e job rows of this PR's `pull_request` runs beyond the first. Each new push or re-run of
        those runs adds rows (one per suite job, so this is a count of rows, not of whole suite-matrix executions: a
        run that started only some suites adds only their rows). Runs of the shared osac-ci flow (`workflow_run`, and
        the `issue_comment` runs of a `/test` comment) are stored without a PR number and are not counted here.
        Computed purely from already-stored job history, no extra API calls.
        """
        with self._db() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM jobs WHERE repo = :repo AND pr_display = :pr_display "
                "AND category = 'e2e' AND event = 'pull_request'",
                {"repo": repo, "pr_display": f"#{pr_number}"},
            ).fetchone()
        return max(0, (row["c"] if row else 0) - 1)

    def _lookup_queued_at(self, repo, pr_number):
        """Latest (not earliest) merge_group job's created_at for this PR,
        i.e. when the queue attempt that actually led to the merge started
        -- a PR that gets dequeued (failed batch, bisection) and re-enters
        later would otherwise have its very first, unrelated attempt
        counted as "entered queue", inflating queue-wait for a reason that
        has nothing to do with the merge that eventually happened.

        Pure local query against already-stored jobs (see _make_job_record's
        merge_group branch, which populates pr_display the same way
        pull_request runs already are) -- no GitHub API call, so safe to
        call on every _upsert_pr_merge invocation rather than caching.
        Returns None if this PR never went through the merge queue.
        """
        with self._db() as conn:
            row = conn.execute(
                "SELECT MAX(created_at) AS queued_at FROM jobs "
                "WHERE repo = :repo AND pr_display = :pr_display AND event = 'merge_group'",
                {"repo": repo, "pr_display": f"#{pr_number}"},
            ).fetchone()
        return row["queued_at"] if row else None

    @staticmethod
    def _seconds_between(start_iso, end_iso):
        """max(0, end - start) in whole seconds between two ISO-8601
        timestamps, or None if either is falsy/unparseable. Shared by
        every pr_merges timing calculation (approval_to_merge_seconds and
        now the queue-wait fields) to avoid re-deriving the same
        try/except dance at each call site.
        """
        if not start_iso or not end_iso:
            return None
        try:
            start_dt = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
            end_dt = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
        except (ValueError, TypeError, AttributeError):
            return None
        return max(0, round((end_dt - start_dt).total_seconds()))

    @staticmethod
    def _percentile(sorted_values, p):
        """Compute the p-th percentile from an already-sorted list of
        numeric values using linear interpolation. Returns None if the
        list is empty. Used for merge-queue latency percentile
        breakdowns (p50/p90/p99) alongside the existing
        statistics.median usage -- kept as a standalone helper so
        callers can sort once and compute multiple percentiles without
        re-sorting per call.
        """
        if not sorted_values:
            return None
        n = len(sorted_values)
        k = (n - 1) * p / 100
        f = int(k)
        c = f + 1
        if c >= n:
            return round(sorted_values[f])
        return round(sorted_values[f] + (k - f) * (sorted_values[c] - sorted_values[f]))

    def _upsert_pr_merge(self, repo, pr):
        """Persist a merged PR's timing/retest data into pr_merges.

        Piggybacks on _refresh_pr_map's existing per-repo "closed" PR fetch
        (already polled every cycle for the branch->PR map) -- no extra API
        calls for the open-to-merge time itself. Keyed by the PR's
        GitHub-global `id` (stable, unique across repos), so this is
        naturally idempotent across polls.

        first_approval_at requires one extra API call per PR (reviews
        aren't in the /pulls list response) -- only fetched when the
        column is truly NULL (never checked), not just falsy, so a PR
        confirmed to have no human approval (stored as "", distinct from
        NULL) doesn't get re-fetched every single 90s poll cycle for as
        long as it sits in _refresh_pr_map's 30-most-recent window --
        confirmed live this was happening for every one of the ~55% of
        PRs here merged without a formal approval, before this fix.
        """
        try:
            created = datetime.fromisoformat(pr["created_at"].replace("Z", "+00:00"))
            merged = datetime.fromisoformat(pr["merged_at"].replace("Z", "+00:00"))
        except (ValueError, TypeError, KeyError):
            return
        merge_seconds = max(0, round((merged - created).total_seconds()))

        with self._db() as conn:
            existing = conn.execute(
                "SELECT first_approval_at FROM pr_merges WHERE id = ?", (pr["id"],)
            ).fetchone()
        if existing is None or existing["first_approval_at"] is None:
            # NULL means "never checked" (brand new row, or a fetch
            # previously failed and left it unresolved) -- fetch now. A
            # failed fetch here again returns None, which we store as-is
            # (NULL), naturally retrying on a future poll cycle rather
            # than getting stuck as a false "confirmed no approval".
            first_approval_at = self._fetch_first_approval(repo, pr["number"])
        else:
            first_approval_at = existing["first_approval_at"]

        approval_to_merge_seconds = None
        if first_approval_at:
            try:
                approved = datetime.fromisoformat(first_approval_at.replace("Z", "+00:00"))
                approval_to_merge_seconds = max(0, round((merged - approved).total_seconds()))
            except (ValueError, TypeError):
                pass

        retest_count = self._count_e2e_retests(repo, pr["number"])

        # Merge-queue timing -- pure local lookup (see _lookup_queued_at),
        # so unlike first_approval_at this is always recomputed, never
        # cached: merge_group jobs for a just-merged PR can still be
        # trickling into the jobs table across polling cycles.
        queued_at = self._lookup_queued_at(repo, pr["number"])
        via_merge_queue = 1 if queued_at else 0
        queue_wait_seconds = self._seconds_between(queued_at, pr["merged_at"])
        approval_to_queue_seconds = self._seconds_between(first_approval_at, queued_at)

        with self._db() as conn:
            conn.execute(
                "INSERT OR REPLACE INTO pr_merges "
                "(id, repo, number, title, author, created_at, merged_at, merge_seconds, "
                "first_approval_at, approval_to_merge_seconds, retest_count, "
                "queued_at, queue_wait_seconds, approval_to_queue_seconds, via_merge_queue) "
                "VALUES (:id, :repo, :number, :title, :author, :created_at, :merged_at, :merge_seconds, "
                ":first_approval_at, :approval_to_merge_seconds, :retest_count, "
                ":queued_at, :queue_wait_seconds, :approval_to_queue_seconds, :via_merge_queue)",
                {
                    "id": pr["id"],
                    "repo": repo,
                    "number": pr.get("number"),
                    "title": pr.get("title", ""),
                    "author": pr.get("user", {}).get("login", ""),
                    "created_at": pr["created_at"],
                    "merged_at": pr["merged_at"],
                    "merge_seconds": merge_seconds,
                    "first_approval_at": first_approval_at,
                    "approval_to_merge_seconds": approval_to_merge_seconds,
                    "retest_count": retest_count,
                    "queued_at": queued_at,
                    "queue_wait_seconds": queue_wait_seconds,
                    "approval_to_queue_seconds": approval_to_queue_seconds,
                    "via_merge_queue": via_merge_queue,
                },
            )

    def _backfill_queue_data_if_needed(self):
        """One-time-per-process backfill of queue_wait_seconds/etc. for
        pr_merges rows recorded before those columns existed. Called once
        from collect() (behind _pr_backfill_done), the same lifecycle as
        _backfill_missing_pr_data -- not an _init_db migration.

        Unlike _backfill_pr_approval_data_if_needed, this makes no GitHub
        API calls (_lookup_queued_at is a pure local jobs-table query), so
        it isn't gated on TOKEN and processes every affected row in one
        pass rather than a rate-limit-driven cap. Targets rows where
        via_merge_queue IS NULL (never computed) -- 0 is a real, settled
        "confirmed not via the queue" answer and must not be re-checked
        on the next restart, same NULL-vs-falsy distinction used for
        first_approval_at elsewhere in this class.
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, repo, number, merged_at, first_approval_at FROM pr_merges "
                "WHERE via_merge_queue IS NULL"
            ).fetchall()
        if not rows:
            return
        updated = 0
        # One write connection reused for every row, not one per iteration
        # -- _lookup_queued_at's own short-lived read connection per row
        # is unaffected (and fine alongside this one under WAL).
        with self._db() as conn:
            for row in rows:
                queued_at = self._lookup_queued_at(row["repo"], row["number"])
                via_merge_queue = 1 if queued_at else 0
                queue_wait_seconds = self._seconds_between(queued_at, row["merged_at"])
                approval_to_queue_seconds = self._seconds_between(row["first_approval_at"], queued_at)
                conn.execute(
                    "UPDATE pr_merges SET queued_at = ?, queue_wait_seconds = ?, "
                    "approval_to_queue_seconds = ?, via_merge_queue = ? WHERE id = ?",
                    (queued_at, queue_wait_seconds, approval_to_queue_seconds, via_merge_queue, row["id"]),
                )
                updated += 1
        logger.info("Backfilled merge-queue timing for %d pr_merges row(s)", updated)

    def _backfill_pr_approval_data_if_needed(self):
        """One-time-ish startup backfill for pr_merges rows recorded before
        approval-time tracking existed, or that have since fallen out of
        _refresh_pr_map's 30-most-recent-closed-PRs-per-repo window (and so
        would otherwise never get this data filled in by normal polling).

        Skipped entirely without a token (e.g. local dry-run testing
        against a copy of the DB) -- this makes real API calls, unlike
        every other _init_db migration, so it shouldn't turn constructing
        a WorkflowExporter() into a slow, network-dependent operation in
        contexts that never call collect()/initial_load() anyway.
        Bounded to 200 rows per startup as a rate-limit safety net.

        Only targets rows where first_approval_at is truly NULL (never
        checked) -- "" (confirmed no human approval) is intentionally
        excluded so this doesn't re-fetch settled answers every restart.
        Rows where the fetch itself fails are simply skipped (left NULL),
        not written with a failure result, so a transient network/API
        error can't get permanently misrecorded as "no approval" -- they
        naturally retry on the next startup or poll cycle instead.
        """
        if not self._github_token():
            return
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, repo, number, merged_at FROM pr_merges "
                "WHERE first_approval_at IS NULL "
                "LIMIT 200"
            ).fetchall()
        if not rows:
            return
        updated = 0
        for row in rows:
            first_approval_at = self._fetch_first_approval(row["repo"], row["number"])
            if first_approval_at is None:
                continue  # fetch failed -- leave NULL, retry later
            retest_count = self._count_e2e_retests(row["repo"], row["number"])
            approval_to_merge_seconds = None
            if first_approval_at:
                try:
                    merged = datetime.fromisoformat(row["merged_at"].replace("Z", "+00:00"))
                    approved = datetime.fromisoformat(first_approval_at.replace("Z", "+00:00"))
                    approval_to_merge_seconds = max(0, round((merged - approved).total_seconds()))
                except (ValueError, TypeError):
                    pass
            with self._db() as conn:
                conn.execute(
                    "UPDATE pr_merges SET first_approval_at = ?, "
                    "approval_to_merge_seconds = ?, retest_count = ? WHERE id = ?",
                    (first_approval_at, approval_to_merge_seconds, retest_count, row["id"]),
                )
            updated += 1
        logger.info("Backfilled approval/retest data for %d pr_merges row(s)", updated)

    def _backfill_missing_pr_data(self):
        """One-time catch-up pass: fill pr_url/pr_display for already-stored
        pull_request and merge_group jobs that predate PR tracking (or were
        collected while it was broken).

        _upsert_job only touches a row when a run's run_attempt increases,
        so an already-completed run is never revisited by normal polling
        -- without this, jobs stored before pr_url/pr_display existed
        would stay stuck with an empty PR column forever, even though
        _make_job_record now resolves it correctly for every newly
        collected run. pull_request rows only resolve branches still
        present in the live PR map (recently open/closed, same as
        _lookup_pr elsewhere); PRs old enough to have fallen out of that
        window stay unresolved. merge_group rows have no such limitation
        -- the PR number is embedded in the branch name itself
        (_extract_merge_queue_pr), so every historical merge_group row
        resolves in one pass. Called once per process lifetime since
        that's the only case that can ever improve for pull_request rows.
        """
        with self._db() as conn:
            rows = conn.execute(
                "SELECT id, repo, branch, event FROM jobs "
                "WHERE event IN ('pull_request', 'merge_group') "
                "AND (pr_url IS NULL OR pr_url = '')"
            ).fetchall()
            updated = 0
            for row in rows:
                if row["event"] == "merge_group":
                    pr_num = self._extract_merge_queue_pr(row["branch"])
                    pr_url = ""
                else:
                    pr_num, pr_url = self._lookup_pr(row["repo"], row["branch"])
                if not pr_num:
                    continue
                pr_url = pr_url or f"https://github.com/{ORG}/{row['repo']}/pull/{pr_num}"
                conn.execute(
                    "UPDATE jobs SET pr_url = :pr_url, pr_display = :pr_display WHERE id = :id",
                    {"pr_url": pr_url, "pr_display": f"#{pr_num}", "id": row["id"]},
                )
                updated += 1
        logger.info(
            "PR backfill: resolved %d/%d already-stored pull_request/merge_group jobs "
            "missing PR info (rest not in the current open/recently-closed PR window)",
            updated, len(rows),
        )

    # -- helpers for detailed job info ---------------------------------------

    # GitHub's merge queue runs checks against a temporary branch named
    # "gh-readonly-queue/<base>/pr-<N>-<sha>" -- this is the only place
    # the PR number is exposed for a merge_group-triggered run. `.+`
    # (not `[^/]+`) for <base>, anchored on the pr-<N>-<sha> suffix: a
    # base branch containing its own "/" (e.g. "release/4.20") would
    # otherwise shift <base>'s match short and miss the PR number
    # entirely. Neither repo currently queues against anything but
    # "main", but the anchored-suffix form costs nothing and doesn't
    # silently break if that changes.
    MERGE_QUEUE_BRANCH_RE = re.compile(r"^gh-readonly-queue/.+/pr-(\d+)-[0-9a-f]+$")

    @staticmethod
    def _extract_merge_queue_pr(branch):
        """PR number embedded in a merge-queue branch name, or None."""
        m = WorkflowExporter.MERGE_QUEUE_BRANCH_RE.match(branch or "")
        return int(m.group(1)) if m else None

    @staticmethod
    def _extract_trigger(run):
        """Derive a human-readable trigger label from the run."""
        event = run.get("event", "unknown")
        if event == "pull_request":
            prs = run.get("pull_requests") or []
            if prs:
                pr_num = prs[0].get("number", "?")
                return f"PR #{pr_num}"
            # head_branch may hint at the PR
            return f"PR ({run.get('head_branch', '?')})"
        if event == "merge_group":
            pr_num = WorkflowExporter._extract_merge_queue_pr(run.get("head_branch", ""))
            return f"merge queue (PR #{pr_num})" if pr_num else "merge queue"
        if event == "push":
            return f"push ({run.get('head_branch', '?')})"
        if event == "schedule":
            return "scheduled"
        if event == "workflow_dispatch":
            return "manual"
        return event

    def _make_job_record(self, run, repo):
        """Build a flat dict for the JSON API from a workflow run."""
        started = run.get("run_started_at") or run.get("created_at", "")
        ended = run.get("updated_at", "")
        # A duration the stored timestamps cannot support is None ("not
        # measured"), never 0: a 0-second run reads as a measured instant
        # and silently joins every average.
        duration_s = None
        if started and ended:
            try:
                t0 = datetime.fromisoformat(started.replace("Z", "+00:00"))
                t1 = datetime.fromisoformat(ended.replace("Z", "+00:00"))
                duration_s = max(0, (t1 - t0).total_seconds())
            except (ValueError, TypeError):
                logger.warning("Run %s has unparseable timestamps (%r, %r); its duration is not measured",
                               run.get("id"), started, ended)

        conclusion = run.get("conclusion") or ""
        status = run.get("status", "unknown")
        display_status = conclusion if conclusion else status

        # Resolve PR number/URL for pull_request-triggered runs. The run's
        # own pull_requests array is often empty (a GitHub API quirk for
        # forked-repo PRs in particular), so fall back to the branch->PR
        # map built from the pulls API.
        branch = run.get("head_branch", "")
        pr_url = ""
        pr_display = ""
        if run.get("event") == "pull_request":
            prs = run.get("pull_requests") or []
            pr_num = prs[0].get("number") if prs else None
            if not pr_num:
                pr_num, pr_url = self._lookup_pr(repo, branch)
            if pr_num:
                pr_url = pr_url or f"https://github.com/{ORG}/{repo}/pull/{pr_num}"
                pr_display = f"#{pr_num}"
        elif run.get("event") == "merge_group":
            # GitHub's merge queue runs checks against a temporary branch
            # named "gh-readonly-queue/<base>/pr-<N>-<sha>" -- the PR
            # number is embedded in the branch name itself, so this needs
            # no extra API call (unlike the pull_request fallback above).
            pr_num = WorkflowExporter._extract_merge_queue_pr(branch)
            if pr_num:
                pr_url = f"https://github.com/{ORG}/{repo}/pull/{pr_num}"
                pr_display = f"#{pr_num}"

        # A pull-request-flow run is named by its workflow, not by its run name,
        # and is "automation" until its jobs show a suite really ran.
        pipeline_name = WorkflowExporter._pipeline_workflow_name(run)
        workflow_name = pipeline_name or run.get("name", "unknown")
        return {
            "id": run.get("id"),
            "repo": repo,
            "workflow": workflow_name,
            "display_name": f"{repo} / {workflow_name}",
            "category": "automation" if pipeline_name else WorkflowExporter._category_of_run(workflow_name, conclusion),
            "branch": branch,
            "pr_url": pr_url,
            "pr_display": pr_display,
            "status": display_status,
            "conclusion": conclusion,
            "event": run.get("event", "unknown"),
            "trigger": WorkflowExporter._extract_trigger(run),
            "duration_s": round(duration_s) if duration_s is not None else None,
            "duration": WorkflowExporter._fmt_duration(duration_s),
            "actor": run.get("actor", {}).get("login", ""),
            "url": run.get("html_url", ""),
            "created_at": run.get("created_at", ""),
            "updated_at": ended,
            "run_number": run.get("run_number", 0),
            "run_attempt": run.get("run_attempt", 1),
            "runner_name": "",
            # The commit the run checked out, from the run object itself: the
            # polling list already carries it, so storing it costs no extra
            # GitHub call. It joins a capture's spans (osac.ci.run_id) to the
            # source SHA without a live metadata fetch per query.
            "head_sha": run.get("head_sha", ""),
            # The GitHub run id, indexed: the capture ids embed it and the
            # ci-observe run index joins captures on it (idx_jobs_run).
            "run_id": str(run.get("id", "")),
        }

    @staticmethod
    def _fmt_duration(seconds):
        if seconds is None:
            return "not measured"
        if seconds <= 0:
            return "-"
        m, s = divmod(int(seconds), 60)
        h, m = divmod(m, 60)
        if h > 0:
            return f"{h}h {m}m {s}s"
        if m > 0:
            return f"{m}m {s}s"
        return f"{s}s"

    # -- metric collection ---------------------------------------------------

    def _run_count(self, repo, status):
        """The count of runs with the given status, or None when GitHub
        did not answer. A failed count is not a backlog of zero: the caller
        leaves the gauges untouched instead of publishing calm."""
        resp = self._get(
            f"{API_URL}/repos/{ORG}/{repo}/actions/runs?status={status}&per_page=1"
        )
        if not resp.ok:
            logger.error("The %s run count of %s failed (HTTP %s)", status, repo, resp.status_code)
            return None
        total = resp.json().get("total_count")
        if not isinstance(total, int):
            logger.error("The %s run count of %s named no total_count", status, repo)
            return None
        return total

    def _is_zombie_run(self, repo, run):
        """True for a queued run that has no jobs after the grace period.

        Uses run_started_at (reset on a re-run) over created_at. Runs seen
        with jobs are cached (jobs never disappear), so a large real
        backlog costs one jobs call per run, not one per cycle. Confirmed
        zombies are cached for ZOMBIE_RECHECK_MINUTES, then checked again
        in case jobs appeared. Both caches are keyed per attempt (a re-run
        keeps its run id), and the jobs fetch asks for the listed attempt,
        so a re-run between the list and the fetch cannot file the new
        attempt's jobs under the old key. A failed jobs fetch keeps the
        last known answer and waits ZOMBIE_RECHECK_MINUTES before trying
        again; it is not a zombie when there is no answer -- unknown
        counts as queued.
        """
        run_id = run.get("id")
        run_attempt = run.get("run_attempt")
        key = (run_id, run_attempt)
        if key in self._runs_with_jobs:
            return False
        if time.monotonic() < self._zombie_recheck_at.get(key, 0):
            return True
        queued_at = run.get("run_started_at") or run.get("created_at")
        if not queued_at:
            return False
        try:
            t0 = datetime.fromisoformat(queued_at.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            return False
        if datetime.now(timezone.utc) - t0 < timedelta(minutes=ZOMBIE_GRACE_MINUTES):
            return False
        jobs = self._fetch_run_jobs(repo, run_id, run_attempt)
        if jobs is None:
            if key not in self._zombie_recheck_at:
                return False
            self._zombie_recheck_at[key] = time.monotonic() + ZOMBIE_RECHECK_MINUTES * 60
            return True
        if jobs:
            self._zombie_recheck_at.pop(key, None)
            if len(self._runs_with_jobs) > 5000:
                self._runs_with_jobs.clear()
            self._runs_with_jobs.add(key)
            return False
        if len(self._zombie_recheck_at) > 5000:
            self._zombie_recheck_at.clear()
        self._zombie_recheck_at[key] = time.monotonic() + ZOMBIE_RECHECK_MINUTES * 60
        return True

    def _fetch_active_runs(self, repo):
        """Fetch current queued and in_progress runs for the active list.

        Also resolves which machine each run is on for in_progress runs --
        the whole point of the active list is "what's running right now",
        so runner_name matters most there. A queued run has no runner
        assigned yet, so _fetch_run_jobs on one would just burn an API
        call for a jobs list with nothing meaningful to extract -- skipped
        entirely for that status, which also keeps a large queued backlog
        (exactly the scenario this list needs to represent accurately)
        from multiplying into hundreds of near-useless extra calls per
        collect() cycle.

        Paginates fully rather than a single per_page page: a single busy
        repo can queue more runs than one page during a real backlog (a
        GitHub Actions incident, a capacity crunch), and this list backs
        every "queued now"/"in progress now" stat panel -- silently
        capping it at one page's worth understates the real number
        exactly when an accurate one matters most.

        Returns (runs, complete). complete is False if any page fetch
        failed partway through a repo's pagination -- runs is then a
        partial list that undercounts the real total, not "there
        genuinely are only this many". Callers deriving counts from this
        list (e.g. the by-category queued/in-progress gauges) should skip
        publishing on an incomplete fetch rather than publish an
        undercount that looks like a real drop. The same holds when the
        job details of an in-progress pull-request-flow run cannot be read:
        its category comes from its jobs, so it would count as automation.
        """
        runs = []
        complete = True
        for status in ("queued", "in_progress"):
            url = (
                f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
                f"?status={status}&per_page=100"
            )
            while url:
                resp = self._get(url)
                if not resp.ok:
                    complete = False
                    break
                body = resp.json()
                page_runs = body.get("workflow_runs") if isinstance(body, dict) else None
                if not isinstance(page_runs, list):
                    # A malformed page is a failed page, not "no runs":
                    # reading it as empty would zero the by-category gauges
                    # as a complete answer.
                    logger.error(
                        "The %s run list of %s named no workflow_runs list", status, repo
                    )
                    complete = False
                    break
                for run in page_runs:
                    if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                        continue
                    record = self._make_job_record(run, repo)
                    if status == "queued":
                        # When this attempt started waiting (run_started_at is
                        # reset by a re-run; created_at is not).
                        record["queued_since"] = run.get("run_started_at") or run.get("created_at", "")
                    if status == "queued" and self._is_zombie_run(repo, run):
                        record["zombie"] = True
                    suites = []
                    if status == "in_progress":
                        # Two pages, not every page: this list is rebuilt
                        # every cycle, and a flake-detection campaign holds
                        # two thousand jobs -- reading them all every 90
                        # seconds for the hours it runs would starve the
                        # poller (see _fetch_run_jobs' max_pages).
                        jobs = self._fetch_run_jobs(repo, run["id"], max_pages=2)
                        if jobs:
                            record["runner_name"] = self._extract_runner_names(jobs)
                            self._refine_run_record(record, jobs, active=True)
                            suites = self._suite_records(record, jobs, active=True)
                        elif jobs is None and (
                            record["workflow"] in WorkflowExporter.PIPELINE_WORKFLOW_NAMES
                            or WorkflowExporter._is_integration_leg_run(record)
                        ):
                            # The category of a pull-request-flow run, and the
                            # integration legs of a CI / Integration Tests /
                            # Flake detection run, come from the run's jobs:
                            # unread, the e2e count and the in-progress total
                            # derived from the categories would undercount.
                            # The run LIST is still complete, so this is
                            # recorded apart from `complete`: it holds back only
                            # those gauges. Zombie counting and the dropped-run
                            # catch-up depend on the run list alone -- tying
                            # them to one run's transient jobs failure let the
                            # stuck zombies count as queued and fire the queue
                            # alerts.
                            self._active_jobs_unread.add(run["id"])
                    runs.append(record)
                    runs.extend(suites)
                url = resp.links.get("next", {}).get("url")
        return runs, complete

    def _recent_completed(self, repo):
        """Fetch recently completed runs to detect new completions.

        Fetches 50 per page and relies on _needs_upsert() to skip
        already-processed ones. Correctly, cheaply catches short-lived runs
        (created and completed within roughly one poll interval), which
        always sort near the top regardless of ordering.

        Does NOT reliably catch long-running runs on a busy repo: this
        endpoint's default sort is by created_at descending (confirmed
        live against the real API -- this docstring previously assumed
        updated_at descending, which is not what GitHub actually returns),
        so a run's position here is fixed by when it STARTED, not when it
        finished. A run that takes hours to complete sinks in this
        ordering for its entire runtime, and on a repo producing 50+ other
        completions in that window (confirmed live on osac-test-infra),
        it can be pushed past this single, unpaginated 50-item page before
        ever being looked at again -- silently and permanently, not just
        delayed, since nothing before it in created_at order will ever
        rank lower. See collect()'s dropped-from-active-list catch-up for
        the mechanism that actually covers long-running runs; this
        function alone is not sufficient for them. Bursts of more than 50
        completions per poll, restarts and failed polls are covered by
        _reconcile_if_due.
        """
        resp = self._get(
            f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
            f"?status=completed&per_page=50"
        )
        if not resp.ok:
            return []
        body = resp.json()
        runs = body.get("workflow_runs") if isinstance(body, dict) else None
        if not isinstance(runs, list):
            # A malformed page is a failed poll, not "no completions".
            logger.error("The completed run list of %s named no workflow_runs list", repo)
            return []
        return runs

    def _fetch_recent_history(self, repo):
        """Fetch the most recent completed runs for initial history load.

        Fetches 100 most recent completed runs per repo to seed Prometheus
        counters and the JSON API with a meaningful baseline.
        """
        resp = self._get(
            f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
            f"?status=completed&per_page=100"
        )
        if not resp.ok:
            return []
        return resp.json().get("workflow_runs", [])

    def _fetch_run_jobs(self, repo, run_id, run_attempt=None, max_pages=None):
        """Fetch job-level details for a run, every page of them.

        With run_attempt, fetches that attempt's jobs; without it, the
        latest attempt's. A run's jobs can exceed one 30-entry page: the
        CI workflow's matrix holds a job per unit and integration leg next
        to its other checks, so a full pull-request run passes 30 -- the
        legs beyond the first page would be invisible to the suite rows and
        the failed-step extraction alike. Follows the Link headers the same
        way the run listings do. max_pages caps the fetch for the active
        list, which is rebuilt every cycle and must not spend the budget on
        one run: a flake-detection campaign holds two thousand jobs (a
        repetition of every leg per repetition job), and reading all of
        them every 90 seconds for the hours it runs would starve the
        poller; a capped fetch there undercounts that one run's in-progress
        legs, it never stores anything partial. Returns the raw jobs list
        from the GitHub API, [] if the run genuinely has no jobs, or None
        if the fetch itself failed -- any page of it, or a malformed one:
        a partial list would be stored as a complete, jobless-looking run
        forever, since a run already stored looks "seen" to _needs_upsert.
        Callers must treat None as "try again later".
        """
        if run_attempt is None:
            url = (
                f"{API_URL}/repos/{ORG}/{repo}/actions/runs/{run_id}/jobs"
                f"?filter=latest&per_page=30"
            )
        else:
            url = (
                f"{API_URL}/repos/{ORG}/{repo}/actions/runs/{run_id}"
                f"/attempts/{run_attempt}/jobs?per_page=30"
            )
        jobs = []
        pages = 0
        while url:
            resp = self._get(url)
            if not resp.ok:
                return None
            page = resp.json().get("jobs")
            if not isinstance(page, list):
                # A malformed answer is a failed fetch, not a jobless run: []
                # here would be stored forever as a complete-looking run.
                logger.error("The jobs answer of run %s named no jobs list", run_id)
                return None
            jobs.extend(page)
            pages += 1
            url = resp.links.get("next", {}).get("url")
            if url and max_pages is not None and pages >= max_pages:
                logger.info("The jobs of run %s span more than %d page(s); reading the first %d",
                            run_id, max_pages, pages)
                break
        return jobs

    def _extract_failed_steps(self, jobs):
        """Extract failed step info from a list of job objects.

        Returns: [{"display": "job → step", "step": "step_name"}, ...]
        """
        failed_steps = []
        for job in jobs:
            if self._is_plumbing(job):
                continue
            if job.get("conclusion") != "failure":
                continue
            for step in job.get("steps", []):
                if step.get("conclusion") == "failure":
                    failed_steps.append({
                        "display": f"{job['name']} → {step['name']}",
                        "step": step["name"],
                    })
        return failed_steps

    def _extract_step_durations(self, jobs):
        """Extract step durations from a list of job objects.

        Returns: [{"name": "step_name", "duration_s": N}, ...]
        Only includes completed steps with valid timestamps.
        """
        steps = []
        for job in jobs:
            if self._is_plumbing(job):
                continue
            if job.get("conclusion") not in ("success", "failure"):
                continue
            for step in job.get("steps", []):
                if step.get("status") != "completed":
                    continue
                started = step.get("started_at", "")
                completed = step.get("completed_at", "")
                if not started or not completed:
                    continue
                try:
                    t0 = datetime.fromisoformat(started.replace("Z", "+00:00"))
                    t1 = datetime.fromisoformat(completed.replace("Z", "+00:00"))
                    dur = max(0, (t1 - t0).total_seconds())
                    steps.append({"name": step["name"], "duration_s": round(dur)})
                except (ValueError, TypeError):
                    pass
        return steps

    def _extract_timeline(self, jobs):
        """When each job and step of a run happened, for the ci-observe time
        and failure pages.

        One entry per job that is not plumbing (the same jobs
        _extract_step_durations reads): when GitHub created it, when a
        runner picked it up and when it finished, so the wait for a runner
        is created_at to started_at; and every step with its own start,
        end, status and conclusion, so a step GitHub cancelled at the job's
        time limit is visible. Unlike the step durations, steps of a job
        that did not finish (cancelled, still running) are kept: that is
        where a timed-out or lost run stopped.
        """
        timeline = []
        for job in jobs or []:
            if self._is_plumbing(job):
                continue
            timeline.append({
                "name": job.get("name") or "",
                "status": job.get("status") or "",
                "conclusion": job.get("conclusion") or "",
                "created_at": job.get("created_at") or "",
                "started_at": job.get("started_at") or "",
                "completed_at": job.get("completed_at") or "",
                "runner_name": job.get("runner_name") or "",
                "steps": [
                    {
                        "number": step.get("number"),
                        "name": step.get("name") or "",
                        "status": step.get("status") or "",
                        "conclusion": step.get("conclusion") or "",
                        "started_at": step.get("started_at") or "",
                        "completed_at": step.get("completed_at") or "",
                    }
                    for step in job.get("steps") or []
                ],
            })
        return timeline

    def _timeline_json(self, record, jobs):
        """The stored timeline of an E2E row, "" for every other category:
        only the ci-observe pages read it, and they read E2E rows only."""
        if (record.get("category") or "") != "e2e":
            return ""
        return json.dumps(self._extract_timeline(jobs), separators=(",", ":"))

    @staticmethod
    def _extract_runner_names(jobs):
        """Extract the machine(s) a run's job(s) executed on.

        Usually one job per run, but matrix strategies can have several --
        returns a sorted, deduplicated, comma-joined string rather than a
        single value so that case is never silently collapsed to one name.

        Excludes GitHub-hosted runners ("GitHub Actions <id>", GitHub's
        default display name for its own hosted runners) -- those aren't
        our fleet, carry no useful "which machine" signal, and are
        ephemeral/unstable identifiers anyway.
        """
        names = sorted({
            j["runner_name"] for j in jobs
            if j.get("runner_name") and not j["runner_name"].startswith("GitHub Actions ")
        })
        return ", ".join(names)

    def _needs_upsert(self, run):
        """Whether `run` (a raw GitHub API run object) is worth fetching
        job-level details for and upserting -- true if it's not stored at
        all yet, if the incoming run_attempt is newer than what's stored,
        or if the same attempt now has another conclusion (see
        _upsert_job). False means the stored row is already as current as
        this run, so the caller can skip the extra _fetch_run_jobs API call
        entirely.

        A run's integration legs (see _integration_leg_records) are only
        readable from its jobs, but its own row never changes shape once
        they are stored, so a listing-side guard would re-fetch the same
        rows on every pass. Rows stored before that refinement ran are
        re-examined by _backfill_integration_legs_if_needed instead, which
        examines each stored row once and then leaves it alone.
        """
        with self._db() as conn:
            row = conn.execute(
                "SELECT run_attempt, conclusion FROM jobs WHERE id = ?", (run["id"],)
            ).fetchone()
        if row is None:
            return True
        attempt = run.get("run_attempt", 1)
        if attempt != row[0]:
            return attempt > row[0]
        conclusion = run.get("conclusion") or ""
        return bool(conclusion) and conclusion != (row[1] or "")

    # GitHub's workflow-runs list endpoint stops paginating around 1000
    # results regardless of total_count -- a documented REST API list
    # limit, not specific to this endpoint. A single since-only query for a
    # high-volume repo silently returns only its most recent ~1000 runs,
    # truncating the requested window without any error. Stay well under
    # that with a safety margin before bisecting the date range.
    BACKFILL_SAFE_RESULT_LIMIT = 900

    def _backfill_page(self, repo, url, wait=True):
        """Paginate a single (already narrow enough) runs-list query,
        upserting every run. Returns (seen, new). With wait=False an
        exhausted rate limit ends the page instead of sleeping until the
        reset: the poll loop must not stop for an hour.
        """
        seen = new = 0
        while url:
            resp = self._get(url)

            if resp.status_code == 403 and resp.headers.get("X-RateLimit-Remaining") == "0":
                if not wait:
                    logger.warning("Rate limit exhausted; %s: the rest of this listing waits for the next pass", repo)
                    break
                reset = int(resp.headers.get("X-RateLimit-Reset", time.time() + 60))
                pause = max(reset - time.time(), 0) + 5
                logger.warning("Rate limit exhausted, sleeping %.0fs until reset", pause)
                time.sleep(pause)
                continue  # retry the same url

            if not resp.ok:
                logger.error("Backfill fetch failed for %s: %s %s",
                             repo, resp.status_code, resp.text[:200])
                break

            body = resp.json()
            page_runs = body.get("workflow_runs") if isinstance(body, dict) else None
            if not isinstance(page_runs, list):
                # A malformed page is a failed page, not the end of the
                # listing: reading it as empty would mark the window read.
                logger.error("The backfill listing of %s named no workflow_runs list", repo)
                break
            for run in page_runs:
                if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                    continue
                run_id = run["id"]
                seen += 1
                if not self._needs_upsert(run):
                    continue

                record = self._make_job_record(run, repo)
                conclusion = run.get("conclusion") or "unknown"
                # The listed attempt (see _process_completed_run).
                jobs = self._fetch_run_jobs(repo, run_id, run.get("run_attempt") or 1)
                if jobs is None:
                    logger.warning(
                        "Skipping run %s (%s): job-details fetch failed, will retry next pass",
                        run_id, repo,
                    )
                    continue
                self._refine_run_record(record, jobs)
                if jobs:
                    record["runner_name"] = self._extract_runner_names(jobs)
                    record["steps"] = self._extract_step_durations(jobs)
                record["timeline_json"] = self._timeline_json(record, jobs)
                self._apply_ai_status(record, jobs)
                if conclusion == "failure":
                    # jobs may be [] (fetch succeeded, zero job entries) --
                    # classify anyway rather than leaving failure_reason
                    # unset; _classify_failure_reason treats "no per-step
                    # detail at all" as infra, which is correct here too.
                    failed = self._extract_failed_steps(jobs or [])
                    record["failure_reason"] = self._classify_failure_reason(record.get("category", ""), failed, jobs)
                    if failed:
                        record["failed_step"] = "; ".join(
                            f["display"] for f in failed
                        )

                if self._upsert_job_and_suites(record, jobs):
                    new += 1

            url = resp.links.get("next", {}).get("url")

        return seen, new

    def _backfill_range(self, repo, since_dt, until_dt, wait=True):
        """Fetch completed runs for repo in [since_dt, until_dt), recursing
        by bisecting the date range whenever a query's total_count would
        need to paginate past GitHub's ~1000-result list cap. Returns
        (seen, new). With wait=False an exhausted rate limit skips the
        range instead of sleeping until the reset.
        """
        since_str = since_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        until_str = until_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        url = (f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
               f"?status=completed&per_page=100&created={since_str}..{until_str}")

        probe = self._get(url)
        if probe.status_code == 403 and probe.headers.get("X-RateLimit-Remaining") == "0":
            if not wait:
                logger.warning("Rate limit exhausted; %s [%s..%s] waits for the next pass", repo, since_str, until_str)
                return 0, 0
            reset = int(probe.headers.get("X-RateLimit-Reset", time.time() + 60))
            pause = max(reset - time.time(), 0) + 5
            logger.warning("Rate limit exhausted, sleeping %.0fs until reset", pause)
            time.sleep(pause)
            return self._backfill_range(repo, since_dt, until_dt)  # retry whole range

        if not probe.ok:
            logger.error("Backfill probe failed for %s [%s..%s]: %s %s",
                         repo, since_str, until_str, probe.status_code, probe.text[:200])
            return 0, 0

        total_count = probe.json().get("total_count")
        if not isinstance(total_count, int):
            # A malformed probe is a failed probe: (0, 0) already means
            # "window covered, nothing new", so a missing count must not
            # read as that. Its siblings (_probe_day, _list_window_runs)
            # validate the same way.
            logger.error("Backfill probe of %s [%s..%s] named no total_count",
                         repo, since_str, until_str)
            return 0, 0
        if total_count > self.BACKFILL_SAFE_RESULT_LIMIT and (until_dt - since_dt) > timedelta(hours=1):
            mid = since_dt + (until_dt - since_dt) / 2
            logger.info("%s [%s..%s]: %d runs, bisecting at %s",
                        repo, since_str, until_str, total_count, mid.isoformat())
            seen1, new1 = self._backfill_range(repo, since_dt, mid, wait)
            seen2, new2 = self._backfill_range(repo, mid, until_dt, wait)
            return seen1 + seen2, new1 + new2

        # Narrow enough range -- paginate normally, reusing the probe
        # response as the first page instead of refetching it.
        seen = new = 0
        for run in probe.json().get("workflow_runs", []):
            if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                continue
            run_id = run["id"]
            seen += 1
            if not self._needs_upsert(run):
                continue
            record = self._make_job_record(run, repo)
            conclusion = run.get("conclusion") or "unknown"
            # The listed attempt (see _process_completed_run).
            jobs = self._fetch_run_jobs(repo, run_id, run.get("run_attempt") or 1)
            if jobs is None:
                logger.warning(
                    "Skipping run %s (%s): job-details fetch failed, will retry next pass",
                    run_id, repo,
                )
                continue
            self._refine_run_record(record, jobs)
            if jobs:
                record["runner_name"] = self._extract_runner_names(jobs)
                record["steps"] = self._extract_step_durations(jobs)
            record["timeline_json"] = self._timeline_json(record, jobs)
            self._apply_ai_status(record, jobs)
            if conclusion == "failure":
                # jobs may be [] (fetch succeeded, zero job entries) --
                # classify anyway rather than leaving failure_reason unset;
                # _classify_failure_reason treats "no per-step detail at
                # all" as infra, which is correct here too.
                failed = self._extract_failed_steps(jobs or [])
                record["failure_reason"] = self._classify_failure_reason(record.get("category", ""), failed, jobs)
                if failed:
                    record["failed_step"] = "; ".join(f["display"] for f in failed)
            if self._upsert_job_and_suites(record, jobs):
                new += 1

        next_url = probe.links.get("next", {}).get("url")
        if next_url:
            more_seen, more_new = self._backfill_page(repo, next_url, wait)
            seen += more_seen
            new += more_new

        return seen, new

    def _reconcile_if_due(self, repos):
        """List every completed run created in the last RECONCILE_HOURS
        hours and store the ones the polling missed or kept with an
        outdated result; see RECONCILE_INTERVAL. Runs on the first cycle,
        then every RECONCILE_INTERVAL seconds, and waits a cycle while the
        shared budget is low. Returns the number of runs stored, or None
        when it did not run."""
        now = time.monotonic()
        if self._reconciled_at is not None and now - self._reconciled_at < RECONCILE_INTERVAL:
            return None
        if self._rate_limit_remaining is not None and self._rate_limit_remaining < RECONCILE_MIN_RATE_LIMIT:
            logger.info("Reconciliation waits: %d API calls left, below %d",
                        self._rate_limit_remaining, RECONCILE_MIN_RATE_LIMIT)
            return None
        self._reconciled_at = now
        until_dt = datetime.now(timezone.utc)
        since_dt = until_dt - timedelta(hours=RECONCILE_HOURS)
        stored = 0
        for repo in repos:
            seen, new = self._backfill_range(repo, since_dt, until_dt, wait=False)
            if new:
                reconciled_runs.labels(org=ORG, repo=repo).inc(new)
                logger.warning("Reconciliation stored %d run(s) of %s the polling had missed or kept with an "
                               "outdated result (%d listed, last %d h)", new, repo, seen, RECONCILE_HOURS)
            stored += new
        return stored

    # -- gap check ------------------------------------------------------------

    GAP_CHECK_STATES = ("ok", "pending", "gapped", "error")

    @staticmethod
    def _gap_check_days(now):
        """The fully-past days of the retention window, oldest first. The
        oldest day still lies entirely inside the retention (the prune
        deletes by created_at age, so a straddling day would never match),
        and today is left to the polling and the reconciliation: its count
        is still growing."""
        first = (now - timedelta(days=JOBS_HISTORY_DAYS - 1)).date()
        last = now.date() - timedelta(days=1)
        days = []
        day = first
        while day <= last:
            days.append(day.isoformat())
            day += timedelta(days=1)
        return days

    def _stored_runs_on_day(self, repo, day):
        """Distinct runs stored for one repo and day, [00:00:00Z, next
        00:00:00Z). A suite row carries its parent run's id in run_id; a
        run row carries its own in id, so counting ids must fold the two
        together."""
        with self._db() as conn:
            row = conn.execute(
                "SELECT COUNT(DISTINCT COALESCE(NULLIF(run_id, ''), CAST(id AS TEXT))) FROM jobs"
                " WHERE repo = ? AND created_at >= ? AND created_at < ?",
                (repo, f"{day}T00:00:00Z", f"{self._next_day(day)}T00:00:00Z"),
            ).fetchone()
        return row[0]

    @staticmethod
    def _next_day(day):
        return (datetime.strptime(day, "%Y-%m-%d") + timedelta(days=1)).date().isoformat()

    def _probe_day(self, repo, day):
        """GitHub's count of completed runs created from a day's start to
        the next day's start (one call), or (None, reason) when GitHub did
        not answer. The created filter includes both ends, so a run created
        at the next day's midnight is counted here and on its own day; the
        verification absorbs that as adjustment."""
        url = (f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
               f"?status=completed&per_page=1&created={day}T00:00:00Z..{self._next_day(day)}T00:00:00Z")
        resp = self._get(url)
        if resp.status_code == 403 and resp.headers.get("X-RateLimit-Remaining") == "0":
            return None, "the shared GitHub budget ran out"
        if not resp.ok:
            return None, f"HTTP {resp.status_code}: {resp.text[:200]}"
        try:
            total = resp.json().get("total_count")
        except ValueError:
            return None, f"HTTP {resp.status_code}: the answer was not a listing"
        if not isinstance(total, int):
            return None, f"HTTP {resp.status_code}: the answer named no total_count"
        return total, ""

    def _record_day_check(self, repo, day, *, expected=None, adjustment=None, stored=None,
                          missing=None, state, error=""):
        with self._db() as conn:
            conn.execute(
                "INSERT INTO day_checks (repo, day, expected, adjustment, stored, missing, state, error, checked_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(repo, day) DO UPDATE SET"
                " expected=excluded.expected, adjustment=excluded.adjustment, stored=excluded.stored,"
                " missing=excluded.missing, state=excluded.state, error=excluded.error,"
                " checked_at=excluded.checked_at",
                (repo, day, expected, adjustment or 0, stored, missing,
                 state, error, datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")),
            )

    def _day_check_row(self, repo, day):
        with self._db() as conn:
            row = conn.execute("SELECT * FROM day_checks WHERE repo = ? AND day = ?", (repo, day)).fetchone()
        return dict(row) if row else None

    def _missing_run_ids(self, ids):
        """Which of the listed run ids have no row at all, in batches."""
        missing = []
        with self._db() as conn:
            for start in range(0, len(ids), 500):
                batch = [int(run_id) for run_id in ids[start:start + 500]]
                marks = ",".join("?" * len(batch))
                present = {row[0] for row in conn.execute(f"SELECT id FROM jobs WHERE id IN ({marks})", batch)}
                missing.extend(run_id for run_id in batch if run_id not in present)
        return missing

    def _list_window_runs(self, repo, since_dt, until_dt, keep_runs=False):
        """(ids, dynamic) of the completed runs GitHub lists for
        [since_dt, until_dt), splitting any window whose total_count would
        be truncated by GitHub's ~1000-result list cap, so every run of the
        window is seen. With keep_runs the first item is the run objects
        instead of their ids. (None, reason) when GitHub did not answer."""
        since_str = since_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        until_str = until_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        probe = self._get(f"{API_URL}/repos/{ORG}/{repo}/actions/runs"
                          f"?status=completed&per_page=100&created={since_str}..{until_str}")
        if probe.status_code == 403 and probe.headers.get("X-RateLimit-Remaining") == "0":
            return None, "the shared GitHub budget ran out during the verification"
        if not probe.ok:
            return None, f"HTTP {probe.status_code}: {probe.text[:200]}"
        total_count = probe.json().get("total_count")
        if not isinstance(total_count, int):
            return None, f"HTTP {probe.status_code}: the answer named no total_count"
        if total_count > self.BACKFILL_SAFE_RESULT_LIMIT and (until_dt - since_dt) > timedelta(hours=1):
            mid = since_dt + (until_dt - since_dt) / 2
            first = self._list_window_runs(repo, since_dt, mid, keep_runs)
            if first[0] is None:
                return first
            second = self._list_window_runs(repo, mid, until_dt, keep_runs)
            if second[0] is None:
                return second
            return first[0] + second[0], first[1] + second[1]

        ids = []
        dynamic = 0
        for run in probe.json().get("workflow_runs") or []:
            if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                dynamic += 1
            else:
                ids.append(run if keep_runs else run["id"])
        url = probe.links.get("next", {}).get("url")
        while url:
            page = self._get(url)
            if not page.ok:
                return None, f"HTTP {page.status_code}: {page.text[:200]}"
            runs = page.json().get("workflow_runs")
            if not isinstance(runs, list):
                return None, f"HTTP {page.status_code}: the answer named no workflow_runs"
            for run in runs:
                if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                    dynamic += 1
                else:
                    ids.append(run if keep_runs else run["id"])
            url = page.links.get("next", {}).get("url")
        return ids, dynamic

    def _verify_day(self, repo, day):
        """(dynamic, missing_ids) for one day after storing the runs the
        history lacks, or (None, reason) when GitHub did not answer.
        dynamic counts the event="dynamic" runs the exporter never stores;
        missing are listed run ids with no row at all -- a run created at
        the day's edge and stored under the next day counts as present."""
        day_start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        result = self._list_window_runs(repo, day_start, day_start + timedelta(days=1))
        if result[0] is None:
            return None, result[1]
        ids, dynamic = result
        missing = self._missing_run_ids(ids)
        if missing:
            self._backfill_range(repo, day_start, day_start + timedelta(days=1), wait=False)
            missing = self._missing_run_ids(ids)
        return dynamic, missing

    def _sweep_attempts(self, repos, days, now):
        """List the least recently swept (repo, day) pairs whole and store
        again every run GitHub has a newer attempt of (see
        GAP_CHECK_ATTEMPT_SWEEPS_PER_PASS). Returns how many runs were
        refreshed; a day GitHub would not list is recorded with its error
        and swept again first next time."""
        candidates = [(repo, day) for repo in repos for day in days]
        if not candidates:
            return 0
        with self._db() as conn:
            swept = {(row["repo"], row["day"]): (row["swept_at"] if not row["error"] else "")
                     for row in conn.execute("SELECT repo, day, swept_at, error FROM attempt_sweeps")}
        candidates.sort(key=lambda pair: (swept.get(pair, ""), pair[1]))
        refreshed_total = 0
        for repo, day in candidates[:GAP_CHECK_ATTEMPT_SWEEPS_PER_PASS]:
            day_start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            runs, error = self._list_window_runs(repo, day_start, day_start + timedelta(days=1), keep_runs=True)
            stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
            if runs is None:
                logger.error("Attempt sweep of %s %s could not list the day: %s", repo, day, error)
                self._record_sweep(repo, day, stamp, None, None, error)
                continue
            stored = self._stored_attempts([run["id"] for run in runs])
            refreshed = 0
            unread = ""
            for run in runs:
                attempt = stored.get(run["id"])
                if attempt is None or (run.get("run_attempt") or 1) <= attempt:
                    continue
                outcome = self._process_completed_run(repo, run)
                if outcome is None:
                    # The fetch failed: the day is not swept clean, or the
                    # re-run would keep its old attempt until the day comes
                    # around again (~a day at three sweeps an hour).
                    logger.error("Attempt sweep of %s %s: the job details of run %s could not"
                                 " be read; the day stays to sweep again", repo, day, run["id"])
                    unread = f"job details of run {run['id']} could not be read"
                    break
                refreshed += int(outcome)
            if refreshed:
                gap_check_attempts_refreshed.labels(org=ORG, repo=repo).inc(refreshed)
                logger.info("Attempt sweep of %s %s stored %d re-run(s) again", repo, day, refreshed)
            # Recorded once, with the error when a fetch failed: before
            # 2026-11-22 the clean record after the loop overwrote it, and
            # the day waited a whole rotation anyway.
            self._record_sweep(repo, day, stamp, len(runs), refreshed, unread)
            refreshed_total += refreshed
        return refreshed_total

    def _stored_attempts(self, ids):
        """{run id: stored run_attempt} of the listed runs that have a row."""
        attempts = {}
        with self._db() as conn:
            for start in range(0, len(ids), 500):
                batch = [int(run_id) for run_id in ids[start:start + 500]]
                marks = ",".join("?" * len(batch))
                for row in conn.execute(f"SELECT id, run_attempt FROM jobs WHERE id IN ({marks})", batch):
                    attempts[row[0]] = row[1] or 1
        return attempts

    def _record_sweep(self, repo, day, swept_at, listed, refreshed, error):
        with self._db() as conn:
            conn.execute(
                "INSERT INTO attempt_sweeps (repo, day, swept_at, listed, refreshed, error) VALUES (?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(repo, day) DO UPDATE SET swept_at=excluded.swept_at, listed=excluded.listed,"
                " refreshed=excluded.refreshed, error=excluded.error",
                (repo, day, swept_at, listed, refreshed, error),
            )

    def _gap_check_if_due(self, repos, now=None):
        """Once an hour, prove the job history complete over the whole
        retention window (see GAP_CHECK_INTERVAL). Every fully-past day of
        every repo is probed with one call; a day whose count does not
        match is verified run by run, at most GAP_CHECK_VERIFIES_PER_PASS
        per pass so a first run or a burst of gaps spreads over a few
        hours. Returns the number of days left unverified, or None when
        the pass did not run."""
        now_mono = time.monotonic()
        if self._gap_checked_at is not None and now_mono - self._gap_checked_at < GAP_CHECK_INTERVAL:
            return None
        if self._rate_limit_remaining is not None and self._rate_limit_remaining < GAP_CHECK_MIN_RATE_LIMIT:
            gap_check_skipped.labels(org=ORG).inc()
            logger.info("Gap check waits: %d API calls left, below %d",
                        self._rate_limit_remaining, GAP_CHECK_MIN_RATE_LIMIT)
            return None
        self._gap_checked_at = now_mono
        now = now or datetime.now(timezone.utc)
        days = self._gap_check_days(now)
        verified = 0
        unverified = 0
        answered_all = True
        for repo in repos:
            # Newest day first: a fresh gap is verified before an old one.
            for day in reversed(days):
                expected, error = self._probe_day(repo, day)
                if expected is None:
                    self._record_day_check(repo, day, state="error", error=error)
                    answered_all = False
                    logger.error("Gap check for %s %s could not read GitHub: %s", repo, day, error)
                    continue
                stored = self._stored_runs_on_day(repo, day)
                previous = self._day_check_row(repo, day)
                adjustment = previous["adjustment"] if previous else 0
                if expected - adjustment == stored:
                    self._record_day_check(repo, day, expected=expected, adjustment=adjustment,
                                           stored=stored, missing=0, state="ok")
                    continue
                if verified >= GAP_CHECK_VERIFIES_PER_PASS:
                    self._record_day_check(repo, day, expected=expected, adjustment=adjustment,
                                           stored=stored, state="pending")
                    unverified += 1
                    continue
                verified += 1
                result = self._verify_day(repo, day)
                if result[0] is None:
                    self._record_day_check(repo, day, expected=expected, adjustment=adjustment,
                                           stored=stored, state="error", error=result[1])
                    answered_all = False
                    logger.error("Gap check for %s %s could not verify the day: %s", repo, day, result[1])
                    continue
                dynamic, missing = result
                if missing:
                    self._record_day_check(repo, day, expected=expected, adjustment=adjustment,
                                           stored=stored, missing=len(missing), state="gapped",
                                           error=f"{len(missing)} listed run(s) stored nowhere: "
                                 f"{', '.join(str(m) for m in missing[:10])}")
                    logger.error("Gap check for %s %s: %d run(s) missing from the job history: %s",
                                 repo, day, len(missing), ", ".join(str(m) for m in missing[:10]))
                    continue
                stored = self._stored_runs_on_day(repo, day)
                self._record_day_check(repo, day, expected=expected,
                                       adjustment=max(0, expected - stored), stored=stored,
                                       missing=0, state="ok")
        self._sweep_attempts(repos, days, now)
        self._export_gap_check_gauges(repos)
        if answered_all:
            gap_check_last_success.labels(org=ORG).set(time.time())
        return unverified

    def _export_gap_check_gauges(self, repos):
        """Day counts by state and missing-run totals, zeroing states that
        vanished since the last pass (a healed day must not linger)."""
        with self._db() as conn:
            rows_ = conn.execute("SELECT repo, state, COUNT(*) AS days, COALESCE(SUM(missing), 0) AS missing"
                                 " FROM day_checks GROUP BY repo, state").fetchall()
        by_repo = {repo: {state: [0, 0] for state in WorkflowExporter.GAP_CHECK_STATES} for repo in repos}
        for row in rows_:
            if row["repo"] in by_repo and row["state"] in WorkflowExporter.GAP_CHECK_STATES:
                by_repo[row["repo"]][row["state"]] = [row["days"], row["missing"]]
        for repo, states in by_repo.items():
            for state, (days, _missing) in states.items():
                gap_check_days.labels(org=ORG, repo=repo, state=state).set(days)
            gap_check_missing.labels(org=ORG, repo=repo).set(
                sum(missing for _, missing in states.values()))

    def backfill(self, days):
        """One-off backfill: fetch completed runs from the last `days` days
        across all monitored repos and upsert them into the DB, bisecting
        each repo's date range as needed to stay under GitHub's ~1000-
        result list pagination cap.

        Safe to re-run any number of times -- _upsert_job's INSERT OR
        IGNORE against the id primary key means already-stored runs are
        silently skipped, never duplicated. Intended to be invoked directly
        (BACKFILL_DAYS env var, see main()), not during normal polling.
        """
        since_dt = datetime.now(timezone.utc) - timedelta(days=days)
        until_dt = datetime.now(timezone.utc)
        repos = REPOS_FILTER if REPOS_FILTER else self.get_active_repos()
        self._refresh_pr_map(repos)
        total_seen = total_new = 0

        for repo in repos:
            logger.info("Backfilling %s (created >= %s)...", repo, since_dt.isoformat())
            repo_seen, repo_new = self._backfill_range(repo, since_dt, until_dt)
            logger.info("%s: %d runs seen, %d newly inserted", repo, repo_seen, repo_new)
            total_seen += repo_seen
            total_new += repo_new

        logger.info("Backfill complete: %d runs seen total, %d newly inserted", total_seen, total_new)
        return total_seen, total_new

    def initial_load(self):
        """Seed history from the GitHub API on a genuinely fresh DB.

        The DB persists across restarts, and _migrate_json_cache_if_needed
        (run during __init__) already imports any legacy JSON cache -- so
        this only hits the GitHub API when there's truly no history yet
        (first-ever deploy).

        Does NOT increment Prometheus counters — those are only incremented
        for genuinely new completions detected during regular polling. This
        prevents increase() from showing inflated numbers after every
        restart.
        """
        with self._db() as conn:
            count = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        if count > 0:
            logger.info("DB already has %d jobs, skipping initial API fetch", count)
            return

        repos = REPOS_FILTER if REPOS_FILTER else self.get_active_repos()
        self._refresh_pr_map(repos)
        loaded = 0
        for repo in repos:
            try:
                for run in self._fetch_recent_history(repo):
                    if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
                        continue
                    run_id = run["id"]
                    record = self._make_job_record(run, repo)
                    conclusion = run.get("conclusion") or "unknown"

                    # Fetch job-level data for failed steps and step durations
                    # (the listed attempt; see _process_completed_run).
                    jobs = self._fetch_run_jobs(repo, run_id, run.get("run_attempt") or 1)
                    if jobs is None:
                        logger.warning(
                            "Skipping run %s (%s): job-details fetch failed, will retry next pass",
                            run_id, repo,
                        )
                        continue
                    self._refine_run_record(record, jobs)
                    if jobs:
                        record["runner_name"] = self._extract_runner_names(jobs)
                        record["steps"] = self._extract_step_durations(jobs)
                    record["timeline_json"] = self._timeline_json(record, jobs)
                    self._apply_ai_status(record, jobs)
                    if conclusion == "failure":
                        # jobs may be [] (fetch succeeded, zero job entries)
                        # -- classify anyway rather than leaving
                        # failure_reason unset; _classify_failure_reason
                        # treats "no per-step detail at all" as infra,
                        # which is correct here too.
                        failed = self._extract_failed_steps(jobs or [])
                        record["failure_reason"] = self._classify_failure_reason(
                            record.get("category", ""), failed, jobs)
                        if failed:
                            record["failed_step"] = "; ".join(
                                f["display"] for f in failed
                            )

                    if self._upsert_job_and_suites(record, jobs):
                        loaded += 1
            except Exception:
                logger.exception("Error loading history for %s", repo)

        logger.info("Initial load: %d jobs seeded", loaded)

    def _process_completed_run(self, repo, run):
        """Fetch job-level detail for one completed run and upsert it,
        incrementing the completed/duration/failed-step metrics on
        success. Returns True if the row was actually (newly) upserted,
        False if there was nothing to do (an ignored event, or a stored
        row already current), and None when the job-details fetch itself
        failed -- "try again later", which a caller sweeping a whole day
        must not record as a clean sweep.

        Shared by collect()'s two independent ways of finding a candidate
        run -- _recent_completed's polling loop, and the dropped-from-
        active-list catch-up below -- so both go through identical
        processing. Safe to call twice for the same run (e.g. if both
        paths happen to surface it in the same cycle): _needs_upsert/
        _upsert_job are the actual dedup point, keyed on run id + attempt.
        """
        if run.get("event") in WorkflowExporter.IGNORED_EVENTS:
            return False
        run_id = run["id"]
        if not self._needs_upsert(run):
            return False

        conclusion = run.get("conclusion") or "unknown"

        record = self._make_job_record(run, repo)
        # The stable name, not the run name: a flow run is named after its
        # commit or comment, which would give every run its own label set.
        workflow_name = record["workflow"]
        # The listed attempt, not the latest: a re-run completing between
        # the listing and this fetch would otherwise pair the listed
        # attempt's record with a newer attempt's jobs and failure reason.
        jobs = self._fetch_run_jobs(repo, run_id, run.get("run_attempt") or 1)
        if jobs is None:
            logger.warning(
                "Skipping run %s (%s): job-details fetch failed, will retry next pass",
                run_id, repo,
            )
            return None
        failed = []
        self._refine_run_record(record, jobs)
        if jobs:
            record["runner_name"] = self._extract_runner_names(jobs)
            record["steps"] = self._extract_step_durations(jobs)
        record["timeline_json"] = self._timeline_json(record, jobs)
        self._apply_ai_status(record, jobs)
        if conclusion == "failure":
            # jobs may be [] (fetch succeeded, zero job entries)
            # -- classify anyway rather than leaving
            # failure_reason unset; _classify_failure_reason
            # treats "no per-step detail at all" as infra,
            # which is correct here too.
            failed = self._extract_failed_steps(jobs or [])
            record["failure_reason"] = self._classify_failure_reason(record.get("category", ""), failed, jobs)
            if failed:
                record["failed_step"] = "; ".join(
                    f["display"] for f in failed
                )

        if not self._upsert_job(record):
            return False  # stored row's run_attempt was already current

        # Each suite that produced a result is one e2e test: its own row and its
        # own counts, under a workflow name of its own ("E2E vmaas (pull requests)").
        for suite in self._suite_records(record, jobs):
            if self._upsert_job(suite):
                completed_runs.labels(
                    org=ORG, repo=repo, workflow=suite["workflow"], conclusion=suite["conclusion"]
                ).inc()
                for f in suite["_failed"]:
                    failed_step_total.labels(
                        org=ORG, workflow=suite["workflow"], step=f["step"]
                    ).inc()

        completed_runs.labels(
            org=ORG, repo=repo, workflow=workflow_name, conclusion=conclusion
        ).inc()

        started = run.get("run_started_at")
        ended = run.get("updated_at")
        if started and ended:
            t0 = datetime.fromisoformat(started.replace("Z", "+00:00"))
            t1 = datetime.fromisoformat(ended.replace("Z", "+00:00"))
            dur = (t1 - t0).total_seconds()
            if dur > 0:
                run_duration.labels(
                    org=ORG, repo=repo, conclusion=conclusion
                ).observe(dur)

        for f in failed:
            failed_step_total.labels(
                org=ORG, workflow=workflow_name, step=f["step"]
            ).inc()

        return True

    def collect(self):
        self._prune_jobs()
        self._prune_pr_merges()
        repos = REPOS_FILTER if REPOS_FILTER else self.get_active_repos()
        self._refresh_pr_map(repos)
        if not self._pr_backfill_done:
            self._backfill_missing_pr_data()
            # Must run after the above: it depends on merge_group jobs'
            # pr_display already being resolved.
            self._backfill_queue_data_if_needed()
            self._pr_backfill_done = True
        tot_queued = 0
        tot_zombies = 0
        tot_in_progress = 0
        # False when any repo's counts failed: the org-wide totals derived
        # from them must keep their previous values, not publish a smaller
        # number that reads as a real drop.
        counts_complete = True
        current_active = []
        # False if any repo's active-runs fetch was partial/failed this
        # cycle -- gates the by-category gauge update below (see
        # _fetch_active_runs' docstring): publishing counts derived from
        # an incomplete current_active would look like a real drop in
        # queued/in-progress e2e work rather than "we couldn't fetch it".
        active_runs_complete = True
        self._active_jobs_unread = set()

        # Snapshot before this cycle's active-runs fetch overwrites it --
        # see the dropped-from-active-list catch-up after the main loop
        # below for why. {run_id: repo}; a run id is globally unique
        # across repos so this can't collide.
        with self._lock:
            previous_active_by_id = {
                r["id"]: r["repo"] for r in self.active_runs if not r.get("suite")
            }

        for repo in repos:
            try:
                q = self._run_count(repo, "queued")
                ip = self._run_count(repo, "in_progress")
                if q is None or ip is None:
                    # A failed count is not a backlog of zero: leave this
                    # repo's gauges at their last values and mark the
                    # active picture incomplete, rather than publish calm.
                    # Completed-run ingestion continues: it does not depend
                    # on the count, and skipping it here would store new
                    # completions without their Prometheus counters (the
                    # reconcile later upserts them as already-seen).
                    active_runs_complete = False
                    counts_complete = False
                    for run in self._recent_completed(repo):
                        try:
                            self._process_completed_run(repo, run)
                        except Exception:
                            logger.exception("Error processing completed run in %s", repo)
                    continue

                # Collect active (queued/in_progress) runs for the active list
                z = 0
                if q > 0 or ip > 0:
                    try:
                        active_runs, was_complete = self._fetch_active_runs(repo)
                        current_active.extend(active_runs)
                        if was_complete:
                            z = sum(1 for r in active_runs if r.get("zombie"))
                        else:
                            active_runs_complete = False
                    except Exception:
                        logger.exception("Error fetching active runs for %s", repo)
                        active_runs_complete = False
                # z stays 0 when the fetch was partial/failed, so an
                # unknown age counts as queued (alerts) rather than hiding
                # a real backlog. Clamped: total_count and the run list
                # are separate API calls and can disagree by a run.
                z = min(z, q)

                queued_runs.labels(org=ORG, repo=repo).set(q - z)
                zombie_runs.labels(org=ORG, repo=repo).set(z)
                in_progress_runs.labels(org=ORG, repo=repo).set(ip)
                tot_queued += q - z
                tot_zombies += z
                tot_in_progress += ip

                # Track newly completed runs. _process_completed_run checks
                # for an existing up-to-date row (cheaply) before spending
                # the extra _fetch_run_jobs API call, so already-recorded
                # (and not-newer-attempt) runs don't burn rate-limit budget.
                # This alone only reliably catches short-lived runs -- see
                # _recent_completed's docstring and the dropped-from-active
                # catch-up after this loop for long-running ones.
                for run in self._recent_completed(repo):
                    self._process_completed_run(repo, run)

            except Exception:
                logger.exception("Error collecting metrics for %s", repo)
                # A repo that raised mid-collection leaves the active
                # picture incomplete: the by-category gauges derived from
                # it must not publish an undercount that looks like a
                # drop.
                active_runs_complete = False

        if counts_complete:
            queued_total.labels(org=ORG).set(tot_queued)
            zombie_total.labels(org=ORG).set(tot_zombies)
        else:
            # A repo's count failed: the sums are undercounts, not answers.
            # The per-repo gauges already keep their last values; the org
            # totals must too, or a partial failure reads as a real drop.
            logger.warning("Org-wide queue totals keep their previous values: a repo's count failed")

        # Age of the longest-waiting queued run: what the queue alert cares
        # about is how long work waits, not how many runs are queued. Needs
        # only the run list, so it does not wait for the jobs of every run.
        if active_runs_complete:
            now_utc = datetime.now(timezone.utc)
            oldest = 0.0
            for run in current_active:
                if run.get("status") != "queued" or run.get("zombie") or not run.get("queued_since"):
                    continue
                try:
                    since = datetime.fromisoformat(run["queued_since"].replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    continue
                oldest = max(oldest, (now_utc - since).total_seconds())
            oldest_queued_age.labels(org=ORG).set(round(oldest))

        # By-category breakdown of the same org-wide totals above -- e2e
        # runs on self-hosted runners, a completely different resource
        # pool/queue from the GitHub-hosted runners lint/build/automation
        # workflows use, so the combined total can look calm while e2e's
        # own queue is backed up (or vice versa). Reuses current_active
        # (already fully fetched above for the active-run list) rather
        # than making extra API calls -- each record already carries its
        # category from _make_job_record.
        #
        # Skipped entirely when active_runs_complete is False: unlike
        # tot_queued/tot_in_progress above (each repo's own reliable
        # total_count from a single API call, unaffected by pagination
        # failures), these gauges are derived from current_active itself,
        # so a partial fetch would publish an undercount that looks like a
        # real drop in queued/in-progress work rather than "we couldn't
        # fetch it this cycle" -- leaving the previous values in place
        # (Gauges hold their last value until explicitly set) is more
        # honest than overwriting them with a known-wrong number.
        if active_runs_complete and not self._active_jobs_unread:
            category_queued = {}
            category_in_progress = {}
            for run in current_active:
                cat = run.get("category", "ci")
                if cat == "e2e" and WorkflowExporter._is_integration_row(run):
                    # An integration leg runs on a GitHub-hosted runner: counted
                    # apart, so the e2e series stays the load of the e2e runner pool.
                    cat = "integration"
                if run.get("status") == "queued":
                    if run.get("zombie"):
                        continue
                    category_queued[cat] = category_queued.get(cat, 0) + 1
                elif run.get("status") == "in_progress":
                    category_in_progress[cat] = category_in_progress.get(cat, 0) + 1
            # Explicitly zero every known category every cycle -- a Gauge
            # holds its last value forever otherwise, so a category that
            # drops to zero active runs would otherwise show a stale
            # nonzero count rather than actually reaching zero.
            for cat in set(WorkflowExporter.WORKFLOW_CATEGORIES.keys()) | {"ci", "integration"}:
                queued_by_category.labels(org=ORG, category=cat).set(category_queued.get(cat, 0))
                in_progress_by_category.labels(org=ORG, category=cat).set(category_in_progress.get(cat, 0))
            # The in-progress total is the sum of the categories, so "All" is
            # always "e2e + everything else running" and e2e can never exceed
            # it. GitHub's own run count is not used for it: a pull-request
            # or CI run is one run for GitHub but holds several e2e suites or
            # integration legs, and those are counted as rows of their own
            # (see _suite_records) next to the run's own bookkeeping row.
            in_progress_total.labels(org=ORG).set(sum(category_in_progress.values()))
        else:
            logger.warning(
                "Active-runs fetch incomplete (or an integration run's jobs "
                "unreadable) this cycle -- skipping by-category "
                "queued/in-progress gauge update and the in-progress org "
                "total, keeping previous values"
            )

        # Catch-up for runs that dropped out of the active list since last
        # cycle -- i.e. they must have finished (or been cancelled) in the
        # meantime. This is the actual fix for long-running runs, which
        # _recent_completed alone cannot reliably catch on a busy repo (see
        # its docstring): rather than hoping a completed run resurfaces in
        # that noisy, unpaginated top-50 feed before it's pushed out, fetch
        # each one directly by the id+repo we already know from tracking it
        # as active. Confirmed live: two ~2.5h E2E CaaS runs on
        # osac-test-infra were silently and permanently dropped this way --
        # _process_completed_run is idempotent, so any overlap with
        # _recent_completed above is harmless.
        #
        # Gated on active_runs_complete for the same reason the by-category
        # gauges are: if this cycle's active-runs fetch was itself partial
        # (an API error mid-pagination, not a genuine drop), a run missing
        # from current_active could just be a fetch gap, not a real
        # completion -- treating that as "finished" would risk recording a
        # wrong conclusion (or none) for a run that's actually still going.
        # Skipping the whole catch-up this cycle just retries next cycle,
        # same as the gauge update's own skip does.
        if active_runs_complete:
            still_active_ids = {r["id"] for r in current_active}
            for run_id, dropped_repo in previous_active_by_id.items():
                if run_id in still_active_ids:
                    continue
                try:
                    resp = self._get(
                        f"{API_URL}/repos/{ORG}/{dropped_repo}/actions/runs/{run_id}"
                    )
                    if not resp.ok:
                        # A failed fetch is not proof the run ended. The run
                        # drops out of the active list this cycle -- visible
                        # above as a WARNING -- and the reconciliation
                        # covers its completion within 48 hours, proven by
                        # the hourly gap check. Silent would be a fallback.
                        logger.warning(
                            "The dropped-active fetch of run %s (%s) failed (HTTP %s);"
                            " its completion waits for the reconciliation",
                            run_id, dropped_repo, resp.status_code,
                        )
                        continue
                    run_json = resp.json()
                    if run_json.get("status") != "completed":
                        # Dropping out of current_active doesn't always mean
                        # the run finished -- _run_count silently returns 0
                        # on a transient API failure (it doesn't flip
                        # active_runs_complete), which skips
                        # _fetch_active_runs for that repo entirely this
                        # cycle even though the run is still genuinely
                        # queued/in_progress. Calling _process_completed_run
                        # on a non-completed run would upsert a premature
                        # row with an empty conclusion under this run's
                        # current run_attempt, shown as "in_progress" until
                        # the real completion (same attempt number, now a
                        # conclusion) replaces it. Re-add it to this cycle's
                        # active list instead, so it's retained for next
                        # cycle's diff and this catch-up gets another chance
                        # once it's actually done.
                        current_active.append(
                            self._make_job_record(run_json, dropped_repo)
                        )
                        continue
                    self._process_completed_run(dropped_repo, run_json)
                except Exception:
                    logger.exception(
                        "Error catching up dropped-active run %s (%s)",
                        run_id, dropped_repo,
                    )

        with self._lock:
            self.active_runs = current_active

        # Then what neither the top-50 feed nor the active list saw: a burst,
        # a restart, a failed poll, a result that changed under the same
        # attempt. Best-effort, like the timeline catch-up below.
        try:
            self._reconcile_if_due(repos)
        except Exception:
            logger.exception("Reconciliation failed this cycle")

        # The reconciliation covers the last two days; the gap check proves
        # the whole retention window once an hour. Its own failures are
        # recorded per day in day_checks, not silent.
        try:
            self._gap_check_if_due(repos)
        except Exception:
            logger.exception("Gap check failed this cycle")

        # Last, after this cycle's own work: older E2E rows get their job
        # timeline a few at a time, and older CI and Integration Tests runs
        # get the integration-leg rows they were stored without. Best-effort;
        # neither must ever stop a cycle.
        try:
            self._backfill_timelines_if_needed()
        except Exception:
            logger.exception("Timeline catch-up failed this cycle")
        try:
            self._backfill_integration_legs_if_needed()
        except Exception:
            logger.exception("Integration-leg catch-up failed this cycle")

        with self._db() as conn:
            total_jobs = conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]

        logger.info(
            "Collected: repos=%d queued=%d zombies=%d in_progress=%d history=%d",
            len(repos),
            tot_queued,
            tot_zombies,
            tot_in_progress,
            total_jobs,
        )
        # Last line of the cycle on purpose: a cycle that raised anywhere
        # above does not pin the poll's own freshness, so the gauge ages and
        # the stale alert fires.
        self._update_store_freshness()

    # -- store freshness -------------------------------------------------------

    def _update_store_freshness(self):
        """Pin the last success of every ci-observe store, so a stalled
        pass is an alert, not a quiet gap (see CiObserveHourlyStoreStale). A
        store that cannot be read keeps its last value: the gauge ages and
        the alert fires. A store that could not be read since the exporter
        started has no value at all, which no age comparison sees;
        CiObserveStoreUnknown alerts on the absent gauge. The failure is
        logged once per distinct reason."""
        store_last_success.labels(org=ORG, store="jobs").set(time.time())
        self._pin_store_freshness(
            "trends", self._read_store_scalar(
                os.path.join(CACHE_DIR, "trends.db"),
                "SELECT MAX(finished_at) FROM rollup_passes WHERE job = 'trends'"))
        self._pin_store_freshness(
            "spans", self._read_store_scalar(
                os.path.join(CACHE_DIR, "trends.db"),
                "SELECT MAX(finished_at) FROM rollup_passes WHERE job = 'spans'"))
        self._pin_store_freshness(
            "logs", self._read_store_scalar(
                os.path.join(CACHE_DIR, "trends.db"),
                "SELECT MAX(finished_at) FROM rollup_passes WHERE job = 'logs'"))
        self._pin_store_freshness(
            "prs", self._read_store_scalar(
                os.path.join(CACHE_DIR, "prs.db"),
                "SELECT MAX(window_to) FROM pr_backfill_runs WHERE listing_complete = 1"))
        self._pin_store_freshness("audit", self._read_audit_checked_at())
        self._update_coverage_metrics()

    # -- coverage metrics ---------------------------------------------------

    def _update_coverage_metrics(self):
        """Publish the coverage ledger's real values for the alerts.

        Every gauge is cleared first. A missing trends.db, a missing coverage
        table, a missing watermark row and an unreadable timestamp therefore
        leave the affected series absent; none of them can read as zero or
        healthy. A pending count of zero is published only for a store that an
        item or a verifier row names.
        """
        for gauge in COVERAGE_GAUGES:
            gauge.clear()
        path = os.path.join(CACHE_DIR, "trends.db")
        if not os.path.exists(path):
            return
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error as error:
            self._note_coverage_metric_error("open", f"{path} could not be opened: {error}")
            return
        try:
            try:
                self._export_pending_coverage(conn)
            except sqlite3.Error as error:
                self._note_coverage_metric_error("pending", f"coverage_items could not be read: {error}")
            try:
                self._export_watermark_coverage(conn)
            except sqlite3.Error as error:
                self._note_coverage_metric_error(
                    "watermarks", f"coverage_watermarks could not be read: {error}"
                )
        finally:
            conn.close()

    def _export_pending_coverage(self, conn):
        """Pending count and oldest pending time for every known store."""
        if not self._coverage_table_exists(conn, "coverage_items"):
            return
        rows = conn.execute(
            "SELECT store,"
            " SUM(CASE WHEN state = 'pending' THEN 1 ELSE 0 END),"
            " MIN(CASE WHEN state = 'pending' AND finished_at IS NOT NULL"
            " AND finished_at != '' THEN finished_at END),"
            " MAX(CASE WHEN state = 'pending' AND (finished_at IS NULL"
            " OR finished_at = '') THEN 1 ELSE 0 END)"
            " FROM coverage_items GROUP BY store"
        ).fetchall()
        # A store is only known once an item or a verifier row names it. An
        # entirely unwritten ledger has no store series: a zero there would
        # look like measured coverage. A verifier row also proves an empty
        # store, whose real pending count is zero.
        known_stores = set()
        if self._coverage_table_exists(conn, "coverage_watermarks"):
            known_stores = {
                row[0] for row in conn.execute("SELECT store FROM coverage_watermarks")
                if row[0]
            }
        known_stores.update(row[0] for row in rows if row[0])
        for store in COVERAGE_STORES:
            if store in known_stores:
                coverage_pending.labels(org=ORG, store=store).set(0)
        for store, count, oldest, unknown_age in rows:
            if not store:
                self._note_coverage_metric_error(
                    "pending:store", "a coverage_items row has no store"
                )
                continue
            count = int(count or 0)
            coverage_pending.labels(org=ORG, store=store).set(count)
            if count == 0:
                continue
            if unknown_age:
                # One pending row cannot be placed on the time line. Its age
                # is unknown, not the age of the oldest row that has a time.
                continue
            if not oldest:
                continue
            epoch = self._coverage_timestamp(store, "oldest_pending", oldest)
            if epoch is not None:
                coverage_oldest_pending.labels(org=ORG, store=store).set(epoch)
        self._coverage_metrics_errors.pop("pending", None)

    def _export_watermark_coverage(self, conn):
        """The stored proof state, proof time and both watermarks per store."""
        if not self._coverage_table_exists(conn, "coverage_watermarks"):
            return
        rows = conn.execute(
            "SELECT store, data_complete_through, resolved_complete_through,"
            " verified_at, proof_ok FROM coverage_watermarks"
        ).fetchall()
        for store, data_through, resolved_through, verified_at, raw_proof in rows:
            if not store:
                self._note_coverage_metric_error(
                    "watermarks:store", "a coverage_watermarks row has no store"
                )
                continue
            try:
                proof_ok = 1 if int(raw_proof or 0) else 0
            except (TypeError, ValueError):
                self._note_coverage_metric_error(
                    f"{store}:proof_ok", f"proof_ok is not 0 or 1: {raw_proof!r}"
                )
                proof_ok = 0
            coverage_proof_ok.labels(org=ORG, store=store).set(proof_ok)
            for field, gauge, value in (
                ("verified_at", coverage_verified_at, verified_at),
                ("data_complete_through", coverage_data_complete_through, data_through),
                ("resolved_complete_through", coverage_resolved_complete_through,
                 resolved_through),
            ):
                if value is None or value == "":
                    continue
                epoch = self._coverage_timestamp(store, field, value)
                if epoch is not None:
                    gauge.labels(org=ORG, store=store).set(epoch)
        self._coverage_metrics_errors.pop("watermarks", None)

    @staticmethod
    def _coverage_table_exists(conn, table):
        return conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
            (table,),
        ).fetchone() is not None

    def _coverage_timestamp(self, store, field, value):
        """Unix time of a stored UTC timestamp, or None when it is unreadable.

        An unreadable time is not zero: the caller leaves that gauge absent,
        and the proof/pending alert's absent guard refuses to call it healthy.
        """
        key = f"{store}:{field}"
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if parsed.tzinfo is None:
                raise ValueError("naive timestamp")
        except (TypeError, ValueError):
            self._note_coverage_metric_error(
                key, f"{field} is not a timestamp: {value!r}"
            )
            return None
        self._coverage_metrics_errors.pop(key, None)
        return parsed.timestamp()

    def _note_coverage_metric_error(self, key, message):
        if self._coverage_metrics_errors.get(key) == message:
            return
        self._coverage_metrics_errors[key] = message
        logger.error("Coverage metrics %s: %s", key, message)

    def _pin_store_freshness(self, store, result):
        """Set one store's gauge from (value, error). A value that is not a
        timestamp is logged with the error and leaves the gauge alone."""
        value, error = result
        epoch = None
        if value and not error:
            try:
                epoch = datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
            except ValueError:
                error = f"the last-success time of {store} is not a timestamp: {value!r}"
        if epoch is None:
            if self._store_freshness_errors.get(store) != error:
                self._store_freshness_errors[store] = error
                logger.error("Store freshness of %s could not be read: %s", store, error)
            return
        self._store_freshness_errors.pop(store, None)
        store_last_success.labels(org=ORG, store=store).set(epoch)

    def _read_store_scalar(self, path, sql):
        """(value, error) of the first column of a read-only query on a
        sibling store. The error says what could not be read; it is never
        turned into a value."""
        if not os.path.exists(path):
            return None, f"{path} does not exist"
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error as error:
            return None, f"{path} could not be opened: {error}"
        try:
            row = conn.execute(sql).fetchone()
        except sqlite3.Error as error:
            return None, f"{path} could not be read: {error}"
        finally:
            conn.close()
        if row is None or row[0] in (None, ""):
            return None, f"{path} has no row for the query"
        return row[0], ""

    def _read_audit_checked_at(self):
        """(checked_at, error) of the daily audit's JSON, which every page
        also shows under 'Data as of'."""
        path = os.path.join(CACHE_DIR, "ci-observe-audit.json")
        try:
            with open(path, encoding="utf-8") as handle:
                checked_at = json.load(handle).get("summary", {}).get("checked_at")
        except (OSError, ValueError) as error:
            return None, f"{path} could not be read: {error}"
        if not checked_at:
            return None, f"{path} names no checked_at"
        return checked_at, ""

    # Maps job_type filter values to GitHub Actions event names
    JOB_TYPE_EVENTS = {
        "periodic":    {"schedule"},
        "presubmit":   {"pull_request"},
        "manual":      {"workflow_dispatch"},
        "merge_queue": {"merge_group"},
    }

    def _parse_grafana_param(self, params, key):
        """Parse a Grafana template variable query param.

        Returns the cleaned value, or None if the value is empty, "All",
        contains unresolved template syntax like "${var}", or has
        trailing colons from Grafana variable quirks.
        """
        raw = params.get(key, [None])[0]
        if not raw:
            return None
        cleaned = raw.strip().rstrip(":").strip()
        if (cleaned.lower() == "all"
                or cleaned == ""
                or "${" in cleaned):
            return None
        return cleaned

    @staticmethod
    def _parse_limit(params, default=200):
        """Safely parse the `limit` query param.

        Falls back to `default` on anything non-integer (a malformed
        client request shouldn't produce a 500 from an uncaught
        ValueError), and clamps the result to [1, JOBS_HISTORY_MAX_COUNT]
        -- a negative value would otherwise reach SQLite's LIMIT clause,
        where a negative LIMIT means "no limit" rather than "zero rows".
        """
        raw = params.get("limit", [default])[0]
        try:
            value = int(raw)
        except (TypeError, ValueError):
            value = default
        return max(1, min(value, JOBS_HISTORY_MAX_COUNT))

    @staticmethod
    def _normalize_iso(dt_str):
        """Parse an ISO-8601 timestamp (any offset/precision) and re-render
        it as "YYYY-MM-DDTHH:MM:SSZ" -- the exact format the GitHub API (and
        thus every stored created_at) always uses. Needed so the SQL range
        comparison below (plain TEXT comparison) orders the same way the
        previous datetime-object comparison did, regardless of the
        precision/format a caller's since/until param happens to use (e.g.
        Grafana's ${__from:date:iso} includes milliseconds).
        """
        dt = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _row_to_job(self, row):
        job = dict(row)
        steps_json = job.pop("steps_json", None)
        job["steps"] = json.loads(steps_json) if steps_json else []
        # The per-job timeline is for the ci-observe pages, which read it
        # with their own SQL. /api/jobs serves up to the whole history, so it
        # stays out of every job document here.
        timeline = ci_observe_phases.load_timeline(job.pop("timeline_json", None))
        job["job_name"] = timeline[0].get("name") if len(timeline) == 1 else None
        return job

    def get_jobs_json(self, params):
        """Return jobs list as JSON, with optional filters.

        Query params:
          status    - filter by conclusion (success, failure, cancelled)
          repo      - filter by repo name
          workflow  - comma-separated workflow name substrings (case-insensitive)
          limit     - max results (default 200)
          active    - include queued/in_progress runs (true/false)
          since     - ISO 8601 timestamp, only return jobs created at or after
          until     - ISO 8601 timestamp, only return jobs created before
          job_type  - periodic, presubmit, manual, or merge_queue
          failure_reason - infra, test, gate (category "e2e"), or ran,
                      skipped (category "ai") -- see
                      _classify_failure_reason. For e2e's values, implies
                      status=failure and takes precedence over the status
                      param if both are given -- NOT true for ai's ran/
                      skipped, since an ai row is essentially never
                      conclusion=="failure" regardless of whether the
                      Diagnose job's real work ran (see AI_DIAGNOSIS_STEP).
          runner    - filter by machine/runner name (matches a
                      "<runner>-runner-" prefix, case-insensitively;
                      runner_name can hold more than one comma-joined
                      name for matrix-strategy runs)
          search    - free-text substring match across workflow, repo,
                      trigger, branch, PR, display name, and actor
          pool      - "runners" leaves out the integration-leg rows, which run
                      on GitHub-hosted runners: what remains is the work of
                      the e2e runner pool. Any other value changes nothing.
        """
        status_filter = self._parse_grafana_param(params, "status")
        repo_filter = self._parse_grafana_param(params, "repo")
        workflow_filter = params.get("workflow", [None])[0]
        workflow_name_filter = self._parse_grafana_param(params, "workflow_name")
        job_type_filter = self._parse_grafana_param(params, "job_type")
        category_filter = self._parse_grafana_param(params, "category")
        failure_reason_filter = self._parse_grafana_param(params, "failure_reason")
        runner_filter = self._parse_grafana_param(params, "runner")
        search_filter = self._parse_grafana_param(params, "search")
        search_lower = search_filter.lower() if search_filter else None
        limit = self._parse_limit(params)
        include_active = params.get("active", ["false"])[0].lower() == "true"
        runners_only = params.get("pool", [""])[0].lower() == "runners"

        # Parse time-range filters — kept as both datetime objects (for the
        # in-memory active_runs filter below) and normalized strings (for
        # the SQL query against the DB-backed history).
        since_str = params.get("since", [None])[0]
        until_str = params.get("until", [None])[0]
        since_dt = until_dt = since_norm = until_norm = None
        if since_str:
            try:
                since_dt = datetime.fromisoformat(since_str.replace("Z", "+00:00"))
                since_norm = self._normalize_iso(since_str)
            except (ValueError, TypeError):
                pass
        if until_str:
            try:
                until_dt = datetime.fromisoformat(until_str.replace("Z", "+00:00"))
                until_norm = self._normalize_iso(until_str)
            except (ValueError, TypeError):
                pass

        # Parse workflow filter into list of lowercase substrings
        wf_filters = []
        if workflow_filter:
            wf_filters = [w.strip().lower() for w in workflow_filter.split(",") if w.strip()]

        # Resolve job_type to a set of allowed event names
        allowed_events = None
        if job_type_filter:
            allowed_events = self.JOB_TYPE_EVENTS.get(job_type_filter.lower())

        # -- DB-backed completed-job history -----------------------------
        where = []
        args = {"limit": limit}
        # Whole-workflow gates (e.g. "label-gate") add no CI-health signal
        # of their own -- excluded from every stats consumer of this
        # method unconditionally, not behind an opt-in filter, since
        # there's no legitimate reason to count them. Job-level gates
        # (e.g. "e2e-caas-gate", one job within a bigger e2e workflow) are
        # handled separately in _extract_failed_steps/_extract_step_durations,
        # since they're not their own row here.
        where.append("LOWER(workflow) NOT LIKE '%' || :gate_suffix")
        args["gate_suffix"] = WorkflowExporter.GATE_NAME_SUFFIX
        # Gate-only failures (failure_reason "gate", see
        # _is_gate_only_failure): a precondition like "e2e-readiness"
        # failed and the real e2e job never ran, so there's no e2e signal
        # here at all -- excluded unconditionally, same as the
        # whole-workflow gate filter above, no opt-in override.
        # NOT `LOWER(failure_reason) != 'gate'` -- failure_reason is NULL
        # for every non-failure row (success/cancelled/skipped never set
        # it, see the ingestion code), and SQL's three-valued NULL logic
        # makes any comparison against NULL evaluate to NULL, not TRUE --
        # a bare `!=` here silently excluded the entire table except the
        # ~7k rows that happen to have a real failure_reason, making every
        # dashboard look like "100% failures" (confirmed live in
        # production immediately after this shipped). COALESCE first so
        # NULL rows compare as '' (never equal to 'gate') and pass through.
        where.append("COALESCE(LOWER(failure_reason), '') != 'gate'")
        if failure_reason_filter:
            # Picking an e2e failure reason (infra/test/gate) implies
            # "only failures" -- the same effect as also picking
            # status=failure. Takes precedence over status_filter since
            # Grafana has no native way to make one dropdown's selection
            # change another dropdown's displayed value, so this is how
            # "selecting Failure Reason behaves as if Status were set to
            # Failed" actually gets enforced. Does NOT apply to ai's
            # ran/skipped values: an "ai" row is essentially never
            # conclusion=="failure" regardless of whether the Diagnose
            # job's real work happened (see AI_DIAGNOSIS_STEP) -- forcing
            # conclusion='failure' here would make selecting Ran/Skipped
            # return zero rows every time.
            if failure_reason_filter.lower() not in ("ran", "skipped"):
                where.append("conclusion = 'failure'")
            where.append("LOWER(failure_reason) = :failure_reason")
            args["failure_reason"] = failure_reason_filter.lower()
        elif status_filter:
            where.append("conclusion = :status")
            args["status"] = status_filter
        if repo_filter:
            where.append("repo = :repo")
            args["repo"] = repo_filter
        if category_filter:
            where.append("LOWER(category) = :category")
            args["category"] = category_filter.lower()
        if runners_only:
            names = sorted(WorkflowExporter.INTEGRATION_ROW_WORKFLOWS)
            where.append("LOWER(workflow) NOT IN (" + ", ".join(f":it{i}" for i in range(len(names))) + ")")
            for i, name in enumerate(names):
                args[f"it{i}"] = name
        if runner_filter:
            # Anchored to the "-runner-" boundary rather than a bare
            # substring -- runner_name is a single "box-runner-NN" or a
            # comma-joined list of those (matrix runs). An unanchored
            # substring would let a box filter like "osac-42" also match
            # "osac-421-runner-01"; requiring "-runner-" immediately after
            # the filter value (either at the start of the string, or
            # right after a ", " separator) rules that out while still
            # matching every real box name the Machine dropdown can send.
            where.append(
                "(LOWER(runner_name) LIKE :runner_start OR LOWER(runner_name) LIKE :runner_mid)"
            )
            runner_lower = runner_filter.lower()
            args["runner_start"] = f"{runner_lower}-runner-%"
            args["runner_mid"] = f"%, {runner_lower}-runner-%"
        if wf_filters:
            where.append("(" + " OR ".join(
                f"LOWER(workflow) LIKE :wf{i}" for i in range(len(wf_filters))
            ) + ")")
            for i, f in enumerate(wf_filters):
                args[f"wf{i}"] = f"%{f}%"
        if workflow_name_filter:
            where.append("LOWER(workflow) LIKE :workflow_name")
            args["workflow_name"] = f"%{workflow_name_filter.lower()}%"
        if allowed_events:
            events = sorted(allowed_events)
            where.append("event IN (" + ", ".join(f":ev{i}" for i in range(len(events))) + ")")
            for i, ev in enumerate(events):
                args[f"ev{i}"] = ev
        if since_norm:
            where.append("created_at >= :since")
            args["since"] = since_norm
        if until_norm:
            where.append("created_at < :until")
            args["until"] = until_norm
        if search_lower:
            search_cols = ("workflow", "repo", "trigger", "branch",
                           "pr_display", "display_name", "actor")
            where.append("(" + " OR ".join(
                f"LOWER({c}) LIKE :search" for c in search_cols
            ) + ")")
            args["search"] = f"%{search_lower}%"

        sql = "SELECT * FROM jobs"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY created_at DESC LIMIT :limit"

        with self._db() as conn:
            rows = conn.execute(sql, args).fetchall()
        result = [self._row_to_job(r) for r in rows]

        # -- in-memory active (queued/in_progress) runs -------------------
        # Not persisted in the DB, so filtered in Python against the same
        # criteria. Prepended if requested, not counted against the limit
        # so they never displace history.
        if include_active:
            def matches_active(job):
                # Same unconditional whole-workflow-gate exclusion as the
                # SQL-backed branch above -- without this, a queued/
                # in-progress run of e.g. "label-gate" would appear here
                # (the ?active=true path) even though it's excluded from
                # every completed-history query.
                if WorkflowExporter._is_gate_name(job.get("workflow")):
                    return False
                if failure_reason_filter:
                    # Active (queued/in_progress) jobs are never
                    # conclusion == "failure" yet -- same precedence as
                    # the SQL branch above.
                    return False
                if status_filter and job.get("conclusion") != status_filter:
                    return False
                if repo_filter and job["repo"] != repo_filter:
                    return False
                if category_filter and job.get("category", "").lower() != category_filter.lower():
                    return False
                if runners_only and WorkflowExporter._is_integration_row(job):
                    return False
                if wf_filters:
                    wf_name = job.get("workflow", "").lower()
                    if not any(f in wf_name for f in wf_filters):
                        return False
                if (workflow_name_filter
                        and workflow_name_filter.lower()
                        not in job.get("workflow", "").lower()):
                    return False
                if runner_filter:
                    # Same "-runner-" boundary anchoring as the SQL branch
                    # above, checked against each comma-separated token
                    # individually rather than the raw joined string.
                    tokens = [t.strip().lower() for t in job.get("runner_name", "").split(",")]
                    if not any(t.startswith(f"{runner_filter.lower()}-runner-") for t in tokens):
                        return False
                if allowed_events and job.get("event") not in allowed_events:
                    return False
                if search_lower:
                    haystack = " ".join([
                        job.get("workflow", ""),
                        job.get("repo", ""),
                        job.get("trigger", ""),
                        job.get("branch", ""),
                        job.get("pr_display", ""),
                        job.get("display_name", ""),
                        job.get("actor", ""),
                    ]).lower()
                    if search_lower not in haystack:
                        return False
                if since_dt or until_dt:
                    created = job.get("created_at", "")
                    if created:
                        try:
                            job_dt = datetime.fromisoformat(created.replace("Z", "+00:00"))
                            if since_dt and job_dt < since_dt:
                                return False
                            if until_dt and job_dt >= until_dt:
                                return False
                        except (ValueError, TypeError):
                            pass
                return True

            active_matched = []
            with self._lock:
                for job in self.active_runs:
                    if matches_active(job):
                        active_matched.append(job)
            result = active_matched + result

        return result

    def get_counts_by_workflow_json(self, params):
        """Return per-workflow counts, with the same filters as get_jobs_json.

        Returns: [{"workflow": "...", "success": N, "failure": N,
                   "cancelled": N, "total": N, "success_rate": 0.xx}, ...]
        """
        jobs = self.get_jobs_json(params)
        merge = self._parse_grafana_param(params, "merge_similar")
        use_display = not (merge and merge.lower() in ("true", "yes", "1"))
        by_wf = {}
        for job in jobs:
            wf = (job.get("display_name") or job.get("workflow", "unknown")
                  ) if use_display else job.get("workflow", "unknown")
            c = job.get("conclusion") or job.get("status", "unknown")
            if wf not in by_wf:
                by_wf[wf] = {"workflow": wf, "success": 0, "failure": 0,
                             "cancelled": 0, "total": 0}
            by_wf[wf][c] = by_wf[wf].get(c, 0) + 1
            by_wf[wf]["total"] += 1

        result = []
        for wf_data in by_wf.values():
            decisive = wf_data["success"] + wf_data["failure"]
            wf_data["success_rate"] = (
                round(wf_data["success"] / decisive, 4) if decisive > 0 else 0
            )
            result.append(wf_data)
        return sorted(result, key=lambda x: x["workflow"])

    # Job-count-per-PR buckets for the histogram -- single values up to 5
    # (the bulk of PRs land here), then widening ranges for the long tail
    # of heavy-retry PRs, so a handful of 50-95-job outliers don't force
    # every other bucket down to an unreadable sliver.
    JOBS_PER_PR_BUCKETS = ["1", "2", "3", "4", "5", "6-10", "11-20", "21-50", "51+"]

    @staticmethod
    def _jobs_per_pr_bucket(count):
        if count <= 5:
            return str(count)
        if count <= 10:
            return "6-10"
        if count <= 20:
            return "11-20"
        if count <= 50:
            return "21-50"
        return "51+"

    def get_jobs_per_pr_json(self, params):
        """How many e2e job runs (including retries/re-runs) accumulate on
        each PR, with the same filters as get_jobs_json -- callers
        typically pass category=e2e, since this question ("how many jobs
        did this PR need") is specific to e2e, not lint/build noise.

        Groups by (repo, pr_display); jobs with no pr_display (not
        PR-triggered) are excluded entirely rather than counted as one
        enormous fake "PR".

        Returns: {"total_jobs": N, "distinct_prs": N, "avg_jobs_per_pr": X,
                  "median_jobs_per_pr": X, "max_jobs_per_pr": N,
                  "histogram": [{"bucket": "1", "prs": N, "success": N,
                                 "cancelled": N, "failure": N}, ...]
                  (success/cancelled/failure are job-level counts across
                  every PR in that bucket, not PR-level -- lets a caller
                  render each bucket's bar as a proportional 3-way stack
                  without changing what the bar's total height means),
                  "top_prs": [{"repo":.., "pr":.., "jobs": N}, ...] (top 10),
                  "outcomes": [{"outcome": "Success", "count": N}, ...]}
                  (fixed Success/Cancelled/Failure order, list rather than
                  an object so it plots the same way as histogram --
                  one field selector per row instead of one per column)
        """
        # Force active=false regardless of what the caller passed: an
        # in-progress job has no conclusion yet, so it would inflate
        # total_jobs/distinct_prs/each bucket's "prs" count (which count
        # every matching job) while being silently excluded from the
        # success/cancelled/failure breakdown (which only counts jobs with
        # a matching conclusion) -- breaking the documented invariant that
        # a bucket's outcome segments sum to its bar height.
        completed_params = dict(params)
        completed_params["active"] = ["false"]
        jobs = [j for j in self.get_jobs_json(completed_params) if j.get("pr_display")]
        by_pr = {}
        outcome_counts = {"success": 0, "cancelled": 0, "failure": 0}
        for job in jobs:
            key = (job["repo"], job["pr_display"])
            by_pr.setdefault(key, []).append(job.get("conclusion"))
            c = job.get("conclusion")
            if c in outcome_counts:
                outcome_counts[c] += 1

        outcomes = [
            {"outcome": "Success", "count": outcome_counts["success"]},
            {"outcome": "Cancelled", "count": outcome_counts["cancelled"]},
            {"outcome": "Failure", "count": outcome_counts["failure"]},
        ]

        if not by_pr:
            return {
                "total_jobs": 0, "distinct_prs": 0, "avg_jobs_per_pr": 0,
                "median_jobs_per_pr": 0, "max_jobs_per_pr": 0,
                "histogram": [
                    {"bucket": b, "prs": 0, "success": 0, "cancelled": 0, "failure": 0}
                    for b in self.JOBS_PER_PR_BUCKETS
                ],
                "top_prs": [], "outcomes": outcomes,
            }

        counts = sorted(len(v) for v in by_pr.values())
        n = len(counts)
        median = counts[n // 2] if n % 2 else (counts[n // 2 - 1] + counts[n // 2]) / 2

        bucket_counts = {}
        bucket_outcomes = {b: {"success": 0, "cancelled": 0, "failure": 0} for b in self.JOBS_PER_PR_BUCKETS}
        for conclusions in by_pr.values():
            b = self._jobs_per_pr_bucket(len(conclusions))
            bucket_counts[b] = bucket_counts.get(b, 0) + 1
            for concl in conclusions:
                if concl in bucket_outcomes[b]:
                    bucket_outcomes[b][concl] += 1
        histogram = [
            {
                "bucket": b,
                "prs": bucket_counts.get(b, 0),
                "success": bucket_outcomes[b]["success"],
                "cancelled": bucket_outcomes[b]["cancelled"],
                "failure": bucket_outcomes[b]["failure"],
            }
            for b in self.JOBS_PER_PR_BUCKETS
        ]

        top = sorted(by_pr.items(), key=lambda kv: -len(kv[1]))[:10]
        top_prs = [{"repo": k[0], "pr": k[1], "jobs": len(v)} for k, v in top]

        return {
            "total_jobs": len(jobs),
            "distinct_prs": n,
            "avg_jobs_per_pr": round(sum(counts) / n, 2),
            "median_jobs_per_pr": median,
            "max_jobs_per_pr": max(counts),
            "histogram": histogram,
            "top_prs": top_prs,
            "outcomes": outcomes,
        }

    def get_flake_rate_json(self, params):
        """Retry-to-green flake rate per workflow, with the same filters as
        get_jobs_json (OSAC-2064).

        A stored job row's run_attempt/conclusion always reflect the LATEST
        attempt (see _upsert_job's run_attempt-guarded upsert) -- so
        run_attempt > 1 together with conclusion == "success" means the run
        failed at least once on this exact commit, then passed on a re-run
        with no code change: a flake, not a real fix. A run that never
        succeeded (still failing after N attempts) is a real failure, not a
        flake, and is correctly excluded by only considering
        conclusion == "success" rows here.

        Returns: [{"workflow": "...", "flaky_passes": N,
                   "total_successes": N, "flake_rate": 0.xx}, ...]
        sorted by flake_rate descending (worst offenders first).
        """
        jobs = self.get_jobs_json(params)
        merge = self._parse_grafana_param(params, "merge_similar")
        use_display = not (merge and merge.lower() in ("true", "yes", "1"))
        by_wf = {}
        for job in jobs:
            if job.get("conclusion") != "success":
                continue
            wf = (job.get("display_name") or job.get("workflow", "unknown")
                  ) if use_display else job.get("workflow", "unknown")
            entry = by_wf.setdefault(
                wf, {"workflow": wf, "flaky_passes": 0, "total_successes": 0}
            )
            entry["total_successes"] += 1
            if (job.get("run_attempt") or 1) > 1:
                entry["flaky_passes"] += 1

        result = []
        for entry in by_wf.values():
            entry["flake_rate"] = round(
                entry["flaky_passes"] / entry["total_successes"], 4
            )
            result.append(entry)
        return sorted(result, key=lambda x: x["flake_rate"], reverse=True)

    def get_mttr_json(self, params):
        """Per-workflow + overall MTTR, with the same filters as
        get_jobs_json (OSAC-2064): mean time from a failing run to the next
        run of that same workflow that succeeds.

        Runs sorted chronologically per workflow; a "failure" opens a
        recovery window (if one isn't already open), the next "success"
        closes it and records the elapsed time. Any other conclusion
        (cancelled, etc.) is skipped over -- it neither starts nor ends a
        recovery window, since it's neither a real failure nor a fix.

        Returns: {"by_workflow": [{"workflow": "...", "mttr_seconds": N,
                   "mttr_display": "1h 2m", "num_recoveries": N}, ...]
                   (sorted by mttr_seconds descending, worst first),
                   "overall": {...same shape, no "workflow" key...} | None}
        """
        jobs = self.get_jobs_json(params)
        merge = self._parse_grafana_param(params, "merge_similar")
        use_display = not (merge and merge.lower() in ("true", "yes", "1"))
        by_wf = {}
        for job in jobs:
            wf = (job.get("display_name") or job.get("workflow", "unknown")
                  ) if use_display else job.get("workflow", "unknown")
            by_wf.setdefault(wf, []).append(job)

        result = []
        all_recoveries = []
        for wf, wf_jobs in by_wf.items():
            wf_jobs.sort(key=lambda j: j.get("created_at", ""))
            recoveries = []
            failed_at = None
            for job in wf_jobs:
                c = job.get("conclusion")
                if c == "failure":
                    if failed_at is None:
                        failed_at = job.get("created_at")
                elif c == "success":
                    if failed_at is not None:
                        t0 = datetime.fromisoformat(failed_at.replace("Z", "+00:00"))
                        t1 = datetime.fromisoformat(
                            job["created_at"].replace("Z", "+00:00")
                        )
                        recoveries.append((t1 - t0).total_seconds())
                        failed_at = None
            if recoveries:
                avg = sum(recoveries) / len(recoveries)
                result.append({
                    "workflow": wf,
                    "mttr_seconds": round(avg),
                    "mttr_display": WorkflowExporter._fmt_duration(avg),
                    "num_recoveries": len(recoveries),
                })
                all_recoveries.extend(recoveries)

        overall = None
        if all_recoveries:
            avg = sum(all_recoveries) / len(all_recoveries)
            overall = {
                "mttr_seconds": round(avg),
                "mttr_display": WorkflowExporter._fmt_duration(avg),
                "num_recoveries": len(all_recoveries),
            }
        return {
            "by_workflow": sorted(
                result, key=lambda x: x["mttr_seconds"], reverse=True
            ),
            "overall": overall,
        }

    def get_workflows_json(self, params):
        """Return distinct workflow names from the job history.

        Accepts the same filters (workflow substring, since, until) so the
        dropdown only shows workflows relevant to the current view.

        Returns: [{"workflow": "...", "__text": "...", "__value": "..."}, ...]
        The __text/__value keys are for Grafana variable data source compatibility.
        """
        jobs = self.get_jobs_json(params)
        names = sorted(set(j.get("workflow", "unknown") for j in jobs))
        return [{"workflow": n, "__text": n, "__value": n} for n in names]

    # Below this fraction of the total, a "Most Failing Steps" entry is
    # folded into a single "Other" slice instead of its own -- with dozens
    # of distinct "job -> step" combinations across e2e flavors, a
    # piechart/legend listing every single-digit-count step is unreadable.
    FAILED_STEPS_OTHER_THRESHOLD = 0.10

    def get_failed_steps_json(self, params):
        """Return failure counts by step name for jobs matching the filters.

        Parses the 'failed_step' field (semicolon-separated "job -> step" entries)
        from each matching failed job. Entries below FAILED_STEPS_OTHER_THRESHOLD
        of the total are combined into a single "Other" entry.

        Returns: [{"step": "step_name", "count": N}, ...] sorted by count desc.
        """
        jobs = self.get_jobs_json(params)
        step_counts = {}
        for job in jobs:
            fs = job.get("failed_step", "")
            if not fs:
                continue
            for entry in fs.split("; "):
                entry = entry.strip()
                if entry:
                    step_counts[entry] = step_counts.get(entry, 0) + 1

        total = sum(step_counts.values())
        main = []
        other_count = 0
        for step, count in step_counts.items():
            if total and count / total >= self.FAILED_STEPS_OTHER_THRESHOLD:
                main.append({"step": step, "count": count})
            else:
                other_count += count
        if other_count:
            main.append({"step": "Other", "count": other_count})
        return sorted(main, key=lambda x: -x["count"])

    # Maps event names back to human-readable job type labels
    EVENT_TYPE_LABELS = {
        "schedule": "Periodic",
        "pull_request": "Presubmit",
        "workflow_dispatch": "Manual",
        "merge_group": "Merge Queue",
    }

    def get_avg_duration_by_type_json(self, params):
        """Return average run duration grouped by job type.

        Returns: [{"job_type": "Periodic", "avg_duration_s": N,
                   "avg_duration": "Xm Ys", "count": N}, ...]
        """
        jobs = self.get_jobs_json(params)
        by_type = {}
        for job in jobs:
            event = job.get("event", "unknown")
            label = self.EVENT_TYPE_LABELS.get(event, event)
            dur = job.get("duration_s", 0)
            if dur <= 0:
                continue
            if label not in by_type:
                by_type[label] = {"total_s": 0, "count": 0}
            by_type[label]["total_s"] += dur
            by_type[label]["count"] += 1

        result = []
        for label, data in sorted(by_type.items()):
            avg = round(data["total_s"] / data["count"]) if data["count"] else 0
            result.append({
                "job_type": label,
                "avg_duration_s": avg,
                "avg_duration": self._fmt_duration(avg),
                "count": data["count"],
            })
        return result

    def get_avg_step_duration_json(self, params):
        """Return average duration per step name across matching jobs.

        Returns: [{"step": "step_name", "avg_duration_s": N,
                   "avg_duration": "Xm Ys", "count": N}, ...]
        sorted by typical execution order (average position in the step list).
        """
        jobs = self.get_jobs_json(params)
        by_step = {}
        step_order = {}  # track average position for ordering
        for job in jobs:
            steps = job.get("steps", [])
            for idx, step in enumerate(steps):
                name = step.get("name", "")
                dur = step.get("duration_s", 0)
                if not name or dur <= 0:
                    continue
                if name not in by_step:
                    by_step[name] = {"total_s": 0, "count": 0}
                    step_order[name] = {"total_idx": 0, "count": 0}
                by_step[name]["total_s"] += dur
                by_step[name]["count"] += 1
                step_order[name]["total_idx"] += idx
                step_order[name]["count"] += 1

        result = []
        for name, data in by_step.items():
            avg = round(data["total_s"] / data["count"]) if data["count"] else 0
            if avg < 5:
                continue  # skip trivial steps (< 5s avg)
            avg_idx = (step_order[name]["total_idx"] /
                       step_order[name]["count"]) if step_order[name]["count"] else 0
            result.append({
                "step": name,
                "avg_duration_s": avg,
                "avg_duration": self._fmt_duration(avg),
                "count": data["count"],
                "_order": avg_idx,
            })
        # Sort by execution order, then remove the internal field
        result.sort(key=lambda x: x["_order"])
        for r in result:
            del r["_order"]
        return result

    def get_counts_json(self, params):
        """Return job counts by conclusion, with the same filters as get_jobs_json.

        Returns: {"success": N, "failure": N, "cancelled": N,
                  "queued": N, "zombie": N, "in_progress": N, "total": N,
                  "failure_rate": 0.xx, "success_rate": 0.xx,
                  "cache_oldest_at": "2026-..." | None}
        """
        # Reuse the same filtering logic — just count instead of return
        jobs = self.get_jobs_json(params)
        counts = {}
        for job in jobs:
            c = job.get("conclusion") or job.get("status", "unknown")
            # Zombies (see _is_zombie_run) are counted apart from "queued",
            # matching the github_actions_queued_runs* gauges.
            if c == "queued" and job.get("zombie"):
                c = "zombie"
            counts[c] = counts.get(c, 0) + 1
        total = len(jobs)
        success_count = counts.get("success", 0)
        failure_count = counts.get("failure", 0)
        decisive = success_count + failure_count  # exclude cancelled
        # A window with no decisive runs has no rate: 0 would read as
        # "all passed", perfect health fabricated over nothing.
        failure_rate = round(failure_count / decisive, 4) if decisive > 0 else None
        return {
            "success": success_count,
            "failure": failure_count,
            "cancelled": counts.get("cancelled", 0),
            "queued": counts.get("queued", 0),
            "zombie": counts.get("zombie", 0),
            "in_progress": counts.get("in_progress", 0),
            "total": total,
            "failure_rate": failure_rate,
            # For a standup-facing "pass rate" stat panel (OSAC-2064) --
            # 1 - failure_rate rather than success_count/decisive so the
            # two rates always sum to exactly 1 (avoids float rounding
            # drift between two separately-rounded fractions).
            "success_rate": round(1 - failure_rate, 4) if failure_rate is not None else None,
            # How far back the exporter's in-memory data actually goes,
            # regardless of the query's own filters -- lets the dashboard
            # show "data since: X" instead of implying full coverage of
            # whatever time range is selected (see OSAC-2211).
            "cache_oldest_at": self.get_cache_coverage(),
        }

    def get_presubmit_infra_failures_json(self, params):
        """Break down failed jobs by failure_reason, with the same filters
        as get_jobs_json -- callers typically pass
        job_type=presubmit&category=e2e&since=... to ask "of presubmit e2e
        failures in this window, how many were CI's fault (infra) vs the
        product's (test)?", but any filter combination works.

        infra failures are further broken out by which specific step
        failed (failure_reason alone only says infra/test/unknown, not
        which step) by re-parsing each job's stored `failed_step` text.

        Returns: {"infra_by_step": [{"step": "...", "count": N}, ...]
                  (sorted by count descending), "infra_total": N,
                  "test_total": N, "unattributed_total": N,
                  "total_failures": N}
        """
        params = dict(params)
        params["status"] = ["failure"]
        jobs = self.get_jobs_json(params)

        infra_by_step = {}
        infra_total = test_total = unattributed_total = 0
        for job in jobs:
            reason = job.get("failure_reason") or "unknown"
            if reason == "infra":
                infra_total += 1
                for entry in (job.get("failed_step") or "").split("; "):
                    if not entry:
                        continue
                    step = entry.split(" → ")[-1]
                    if step not in self.TEST_STEPS:
                        infra_by_step[step] = infra_by_step.get(step, 0) + 1
            elif reason == "test":
                test_total += 1
            else:
                unattributed_total += 1

        return {
            "infra_by_step": sorted(
                (
                    {"step": step, "count": count}
                    for step, count in infra_by_step.items()
                ),
                key=lambda x: x["count"],
                reverse=True,
            ),
            "infra_total": infra_total,
            "test_total": test_total,
            "unattributed_total": unattributed_total,
            "total_failures": len(jobs),
        }

    def get_pr_merge_time_json(self, params):
        """PR merge timing/retest stats, filtered by when the PR was
        *merged* (not opened) -- "in the past week" means the merge event
        fell in that window, regardless of how old the PR itself was.

        Query params: since, until (ISO 8601, compared against merged_at),
        repo (optional, exact match).

        Reports two distinct timing metrics, since they answer different
        questions:
        - open-to-merge: full PR lifecycle (create to merge). Skewed by
          PRs that sat stale for a long time before anyone reviewed them.
        - approval-to-merge: first APPROVED review to merge -- "how long
          did it take to land once approved," not muddied by staleness.
          None/excluded for PRs merged without a formal approval (e.g. an
          admin override).

        Also reports avg_retest_count (e2e runs beyond the first, per PR
        -- see _count_e2e_retests).

        Both timing metrics report mean AND median -- a handful of PRs
        approved and then simply never merged for days/weeks (no new
        commits, no blocker, just forgotten) skew the mean heavily; median
        shows the typical case instead.

        Also reports queue-wait stats (entered merge queue -> merged) and
        approval-to-queue stats (first approval -> entered merge queue),
        split out from approval-to-merge for exactly the reason described
        in _upsert_pr_merge/_lookup_queued_at: since the merge queue
        rolled out, approval-to-merge silently includes label-gate and
        batch-wait time that has nothing to do with review speed.
        approval-to-queue is the part that's still a genuine human/process
        signal; queue-wait is the new structural cost. Both are None/"n/a"
        for a window with no merge-queue PRs at all (e.g. before rollout).

        Returns: {"avg_open_to_merge_seconds": N, "avg_open_to_merge_display": "Xh Ym",
                  "median_open_to_merge_seconds": N, "median_open_to_merge_display": "Xh Ym",
                  "avg_approval_to_merge_seconds": N|None, "avg_approval_to_merge_display": "Xh Ym"|"n/a",
                  "median_approval_to_merge_seconds": N|None, "median_approval_to_merge_display": "Xh Ym"|"n/a",
                  "avg_approval_to_queue_seconds": N|None, "avg_approval_to_queue_display": "Xh Ym"|"n/a",
                  "median_approval_to_queue_seconds": N|None, "median_approval_to_queue_display": "Xh Ym"|"n/a",
                  "avg_queue_wait_seconds": N|None, "avg_queue_wait_display": "Xh Ym"|"n/a",
                  "median_queue_wait_seconds": N|None, "median_queue_wait_display": "Xh Ym"|"n/a",
                  "via_merge_queue_count": N,
                  "approved_count": N, "avg_retest_count": N, "count": N,
                  "by_repo": [{"repo":.., ...same fields..}, ...]}
        """
        repo_filter = self._parse_grafana_param(params, "repo")
        since_str = params.get("since", [None])[0]
        until_str = params.get("until", [None])[0]

        where = []
        args = {}
        if repo_filter:
            where.append("repo = :repo")
            args["repo"] = repo_filter
        # Same try/except-around-_normalize_iso convention as get_jobs_json --
        # a malformed since/until shouldn't 500 the endpoint, just be ignored.
        if since_str:
            try:
                args["since"] = self._normalize_iso(since_str)
                where.append("merged_at >= :since")
            except (ValueError, TypeError):
                pass
        if until_str:
            try:
                args["until"] = self._normalize_iso(until_str)
                where.append("merged_at < :until")
            except (ValueError, TypeError):
                pass

        sql = ("SELECT repo, number, title, merge_seconds, approval_to_merge_seconds, retest_count, "
               "queue_wait_seconds, approval_to_queue_seconds, via_merge_queue FROM pr_merges")
        if where:
            sql += " WHERE " + " AND ".join(where)

        with self._db() as conn:
            rows = conn.execute(sql, args).fetchall()

        def avg(values):
            return round(sum(values) / len(values)) if values else None

        def median(values):
            # A handful of PRs approved and then simply forgotten for days
            # or weeks (no new commits, no blocker -- just never merged)
            # skew the mean heavily; median reports the typical case
            # instead of letting a few outliers dominate the headline
            # number. Both are reported since the mean-vs-median gap
            # itself is a useful signal that outliers exist at all.
            return round(statistics.median(values)) if values else None

        def stats(rs):
            open_vals = [r["merge_seconds"] for r in rs]
            approval_vals = [
                r["approval_to_merge_seconds"] for r in rs
                if r["approval_to_merge_seconds"] is not None
            ]
            queue_wait_vals = [
                r["queue_wait_seconds"] for r in rs if r["queue_wait_seconds"] is not None
            ]
            approval_to_queue_vals = [
                r["approval_to_queue_seconds"] for r in rs
                if r["approval_to_queue_seconds"] is not None
            ]
            via_queue_count = sum(1 for r in rs if r["via_merge_queue"])
            retest_vals = [r["retest_count"] or 0 for r in rs]
            avg_open = avg(open_vals)
            avg_approval = avg(approval_vals)
            avg_queue_wait = avg(queue_wait_vals)
            avg_approval_to_queue = avg(approval_to_queue_vals)
            median_open = median(open_vals)
            median_approval = median(approval_vals)
            median_queue_wait = median(queue_wait_vals)
            median_approval_to_queue = median(approval_to_queue_vals)
            return {
                "avg_open_to_merge_seconds": avg_open,
                "avg_open_to_merge_display": self._fmt_duration(avg_open),
                "median_open_to_merge_seconds": median_open,
                "median_open_to_merge_display": self._fmt_duration(median_open),
                "avg_approval_to_merge_seconds": avg_approval,
                "avg_approval_to_merge_display": (
                    self._fmt_duration(avg_approval) if avg_approval is not None else "n/a"
                ),
                "median_approval_to_merge_seconds": median_approval,
                "median_approval_to_merge_display": (
                    self._fmt_duration(median_approval) if median_approval is not None else "n/a"
                ),
                "avg_approval_to_queue_seconds": avg_approval_to_queue,
                "avg_approval_to_queue_display": (
                    self._fmt_duration(avg_approval_to_queue) if avg_approval_to_queue is not None else "n/a"
                ),
                "median_approval_to_queue_seconds": median_approval_to_queue,
                "median_approval_to_queue_display": (
                    self._fmt_duration(median_approval_to_queue) if median_approval_to_queue is not None else "n/a"
                ),
                "avg_queue_wait_seconds": avg_queue_wait,
                "avg_queue_wait_display": (
                    self._fmt_duration(avg_queue_wait) if avg_queue_wait is not None else "n/a"
                ),
                "median_queue_wait_seconds": median_queue_wait,
                "median_queue_wait_display": (
                    self._fmt_duration(median_queue_wait) if median_queue_wait is not None else "n/a"
                ),
                "via_merge_queue_count": via_queue_count,
                "approved_count": len(approval_vals),
                "avg_retest_count": round(sum(retest_vals) / len(retest_vals), 1) if retest_vals else 0,
                "count": len(rs),
            }

        by_repo_rows = {}
        for r in rows:
            by_repo_rows.setdefault(r["repo"], []).append(r)

        result = stats(rows)
        result["by_repo"] = sorted(
            ({"repo": repo, **stats(rs)} for repo, rs in by_repo_rows.items()),
            key=lambda x: x["repo"],
        )

        # Individual PRs approved-then-forgotten for days/weeks are exactly
        # what the median (above) is deliberately insensitive to -- but
        # that doesn't mean they should be invisible. Surfaced separately
        # so a real problem PR doesn't just vanish from the reported
        # numbers. Threshold is relative (3x the window's own median) with
        # an absolute floor so a tight cluster of small values (e.g. all
        # under 10 minutes) doesn't get "outliers" 3x'd into noise.
        approved_rows = [r for r in rows if r["approval_to_merge_seconds"] is not None]
        overall_median_approval = median([r["approval_to_merge_seconds"] for r in approved_rows])
        outliers = []
        # Not `if overall_median_approval:` -- a median of exactly 0
        # (plausible: "mostly-instant approvals, one straggler") is falsy
        # and would silently skip outlier detection for precisely the
        # "mostly fine, one real problem" case this feature targets.
        if overall_median_approval is not None:
            threshold = max(overall_median_approval * 3, 3600)
            outliers = sorted(
                (r for r in approved_rows if r["approval_to_merge_seconds"] > threshold),
                key=lambda r: r["approval_to_merge_seconds"],
                reverse=True,
            )[:5]
        result["approval_outliers"] = [
            {
                "repo": r["repo"],
                "number": r["number"],
                "title": r["title"],
                "approval_to_merge_seconds": r["approval_to_merge_seconds"],
                "approval_to_merge_display": self._fmt_duration(r["approval_to_merge_seconds"]),
            }
            for r in outliers
        ]
        return result

    def get_merge_queue_metrics_json(self, params):
        """Merge queue latency percentiles and throughput, filtered by when
        the PR was *merged* (same convention as get_pr_merge_time_json).

        Only includes PRs that actually went through the merge queue
        (via_merge_queue = 1) -- PRs merged without the queue have no
        queue-wait data and would dilute the percentiles with NULLs.

        Query params: since, until (ISO 8601, compared against merged_at),
        repo (optional, exact match).

        Reports p50/p90/p99 for two timing metrics:
        - queue_wait: time spent in the merge queue (entered → merged).
          Answers "how long does the queue itself take."
        - approval_to_queue: first approval → entered merge queue.
          Answers "how long between approval and entering the queue,"
          which includes human delays (label-gate, batch wait, retests).

        Returns: {"p50_queue_wait_seconds": N, "p50_queue_wait_display": "Xm Ys",
                  "p90_queue_wait_seconds": N, "p90_queue_wait_display": "Xm Ys",
                  "p99_queue_wait_seconds": N, "p99_queue_wait_display": "Xm Ys",
                  "p50_approval_to_queue_seconds": N|None, ...,
                  "p90_approval_to_queue_seconds": N|None, ...,
                  "p99_approval_to_queue_seconds": N|None, ...,
                  "total_queued_prs": N,
                  "by_repo": [{"repo":.., ...same percentile fields..}, ...]}
        """
        repo_filter = self._parse_grafana_param(params, "repo")
        since_str = params.get("since", [None])[0]
        until_str = params.get("until", [None])[0]

        args = {"repo": repo_filter, "since": None, "until": None}
        if since_str:
            try:
                args["since"] = self._normalize_iso(since_str)
            except (ValueError, TypeError):
                pass
        if until_str:
            try:
                args["until"] = self._normalize_iso(until_str)
            except (ValueError, TypeError):
                pass

        sql = (
            "SELECT repo, number, title, author, merged_at, "
            "queue_wait_seconds, approval_to_queue_seconds FROM pr_merges "
            "WHERE via_merge_queue = 1 "
            "AND (:repo IS NULL OR repo = :repo) "
            "AND (:since IS NULL OR merged_at >= :since) "
            "AND (:until IS NULL OR merged_at < :until)"
        )

        with self._db() as conn:
            rows = conn.execute(sql, args).fetchall()

        def percentile_stats(rs):
            """Compute p50/p90/p99 for queue-wait and approval-to-queue
            from a list of pr_merges rows. Returns a dict with display
            strings and raw seconds for each percentile, plus a count.
            """
            queue_vals = sorted(r["queue_wait_seconds"] for r in rs if r["queue_wait_seconds"] is not None)
            a2q_vals = sorted(r["approval_to_queue_seconds"] for r in rs if r["approval_to_queue_seconds"] is not None)
            p50_qw = self._percentile(queue_vals, 50)
            p90_qw = self._percentile(queue_vals, 90)
            p99_qw = self._percentile(queue_vals, 99)
            p50_a2q = self._percentile(a2q_vals, 50)
            p90_a2q = self._percentile(a2q_vals, 90)
            p99_a2q = self._percentile(a2q_vals, 99)
            return {
                "p50_queue_wait_seconds": p50_qw,
                "p50_queue_wait_display": self._fmt_duration(p50_qw) if p50_qw is not None else "n/a",
                "p90_queue_wait_seconds": p90_qw,
                "p90_queue_wait_display": self._fmt_duration(p90_qw) if p90_qw is not None else "n/a",
                "p99_queue_wait_seconds": p99_qw,
                "p99_queue_wait_display": self._fmt_duration(p99_qw) if p99_qw is not None else "n/a",
                "p50_approval_to_queue_seconds": p50_a2q,
                "p50_approval_to_queue_display": self._fmt_duration(p50_a2q) if p50_a2q is not None else "n/a",
                "p90_approval_to_queue_seconds": p90_a2q,
                "p90_approval_to_queue_display": self._fmt_duration(p90_a2q) if p90_a2q is not None else "n/a",
                "p99_approval_to_queue_seconds": p99_a2q,
                "p99_approval_to_queue_display": self._fmt_duration(p99_a2q) if p99_a2q is not None else "n/a",
                "total_queued_prs": len(rs),
            }

        by_repo_rows = {}
        for r in rows:
            by_repo_rows.setdefault(r["repo"], []).append(r)

        result = percentile_stats(rows)
        result["by_repo"] = sorted(
            ({"repo": repo, **percentile_stats(rs)} for repo, rs in by_repo_rows.items()),
            key=lambda x: x["repo"],
        )

        # Slowest PRs — same spirit as approval_outliers in
        # get_pr_merge_time_json: the PRs that spent the longest time in
        # the merge queue, capped at 5. Useful for investigating
        # queue-level delays (bisection loops, capacity issues, flaky
        # batches that caused ejection and re-entry).
        slowest = sorted(
            (r for r in rows if r["queue_wait_seconds"] is not None),
            key=lambda r: r["queue_wait_seconds"],
            reverse=True,
        )[:5]
        result["slowest_prs"] = [
            {
                "repo": r["repo"],
                "number": r["number"],
                "title": r["title"],
                "author": r["author"],
                "merged_at": r["merged_at"],
                "queue_wait_seconds": r["queue_wait_seconds"],
                "queue_wait_display": self._fmt_duration(r["queue_wait_seconds"]),
            }
            for r in slowest
        ]
        return result

    # -- ci-observe run evidence --------------------------------------------
    #
    # GET /api/ci-observe/run?capture_id=<id> backs the "CI Observe — Run
    # evidence" dashboard. The implementation lives in the sibling
    # ci_observe_run_evidence module (CIObserveRunEvidence, held as
    # self._run_evidence): a capture id embeds a GitHub run id and attempt,
    # and the evidence ties the capture to the GitHub-side data this
    # exporter already stores (job history in SQLite) and to the native
    # JUnit results inside the logs artifact of the capture's suite (for
    # /api/ci-observe/failed-tests), downloaded from GitHub on demand,
    # bounded and cached. Same exporter, same token, same data -- no second
    # poller, no new artifact.

    # The run-evidence bounds the tests read on WorkflowExporter
    # (monitoring/tests/test_exporter_ci_observe_run.py), re-exported from
    # their canonical home on CIObserveRunEvidence. The download bound is
    # additionally monkeypatched there by the tests, so the evidence code
    # reads it through the exporter at call time -- see
    # CIObserveRunEvidence._download_artifact.
    NATIVE_MAX_DOWNLOAD_BYTES = CIObserveRunEvidence.NATIVE_MAX_DOWNLOAD_BYTES
    NATIVE_MAX_MESSAGE_CHARS = CIObserveRunEvidence.NATIVE_MAX_MESSAGE_CHARS
    NATIVE_FAILURE_CACHE_TTL_SECONDS = CIObserveRunEvidence.NATIVE_FAILURE_CACHE_TTL_SECONDS

    def _github_token(self):
        """The GitHub token as of right now: the monitoring app's, or else
        TOKEN, a module-level global the tests patch after constructing the
        exporter. Callers ask each time instead of keeping a copy."""
        return github_credentials.token(TOKEN)

    @staticmethod
    def _parse_capture_id(capture_id):
        """Split a capture id into (parsed, run_id, run_attempt) -- thin
        wrapper over CIObserveRunEvidence._parse_capture_id, kept here
        because the tests call it on WorkflowExporter."""
        return CIObserveRunEvidence._parse_capture_id(capture_id)

    def get_ci_observe_run_json(self, params):
        """The /api/ci-observe/run document: everything the job history
        stores about one ci-observe capture's GitHub run -- the run summary,
        its jobs, steps and timing. Thin wrapper over
        CIObserveRunEvidence.get_ci_observe_run_json, which also documents
        the query params and the response shape."""
        return self._run_evidence.get_ci_observe_run_json(params)

    def get_ci_observe_failed_tests_json(self, params):
        """The /api/ci-observe/failed-tests document: the failed tests of
        one capture, from the JUnit file in its suite's artifact. Thin
        wrapper over CIObserveRunEvidence.get_ci_observe_failed_tests_json.

        When the JUnit file cannot be read (a run that failed before its
        tests, an expired artifact) and the artifact-log rollup indexed the
        run's bundle, the document answers with the run's indexed error
        lines instead of refusing: "what failed in this run" has an answer
        even when no test ever ran. The lines carry their signature and
        kind, and the notes say both why there is no junit and where the
        lines come from. With nothing indexed the EvidenceError propagates
        and the endpoint answers 502 with the reason, as before.

        Before the error lines: when GitHub cannot serve the file (a spent
        budget, a refusal, an expired artifact) and the test-history rollup
        read it, the failed tests come from trends.db, and the notes say so
        (see CIObserveRunEvidence.failed_tests_from_history)."""
        try:
            return self._run_evidence.get_ci_observe_failed_tests_json(params)
        except EvidenceError as error:
            capture_id = (params.get("capture_id", [""])[0] or "").strip()
            history = self._run_evidence.failed_tests_from_history(
                capture_id, error, os.path.join(CACHE_DIR, "trends.db"))
            if history is not None:
                return history
            match = re.search(r"-([0-9]+)-a[0-9]+$", capture_id)
            # Only a run the artifact-log rollup recorded can have indexed
            # lines; asking Loki for anything else is a query for nothing.
            if match is None or not self._logs_indexed(match.group(1)):
                raise
            lines = self._indexed_error_lines(match.group(1), suite=capture_id.split("-", 1)[0])
            if not lines:
                raise
            return {
                "capture_id": capture_id,
                "run_id": match.group(1),
                "failed_tests": [],
                "error_lines": lines,
                "notes": [
                    f"no JUnit file could be read: {error}",
                    "these are the run's artifact error lines, indexed by the artifact-log rollup"
                    " (the same lines are in Loki, linked from the run row)",
                ],
            }

    def _run_span(self, run_id):
        """(first created_at, last updated_at) of a run's stored rows, or
        None when the job history no longer holds it."""
        try:
            with self._db() as conn:
                row = conn.execute(
                    "SELECT MIN(created_at), MAX(updated_at) FROM jobs WHERE run_id = ? OR id = ?",
                    (str(run_id), int(run_id) if str(run_id).isdigit() else -1)).fetchone()
        except sqlite3.Error:
            return None
        if not row:
            return None
        start, end = ci_observe_phases.parse_time(row[0]), ci_observe_phases.parse_time(row[1])
        return (start, end) if start and end else None

    def _indexed_error_lines(self, run_id, limit=20, suite=""):
        """The run's indexed artifact error lines from Loki, newest first:
        [{signature, kind, file, line, ts}]. [] when nothing was indexed for the
        run. None when Loki refused: "no lines" is a fact, a refusal is
        not, and the caller keeps the original error then.

        The run and the signature are structured metadata (the rollup keeps
        stream labels few), so they are filters after the selector; the
        same filters match the older lines that carried them as labels. The
        rollup stamps every line inside the run (an hour of slack each
        side), so the run's own time range finds them all and keeps the
        query to that range of chunks."""
        selector = 'source="artifact"'
        if suite in ci_observe_phases.SUITES:
            selector += f', suite="{suite}"'
        query = quote(f'{{{selector}}} | run_id="{run_id}" | signature!=""')
        span = self._run_span(run_id)
        now_ns = int(time.time() * 1e9)
        if span:
            start = int((span[0] - timedelta(hours=2)).timestamp() * 1e9)
            end = min(int((span[1] + timedelta(hours=2)).timestamp() * 1e9), now_ns)
        else:
            # The job history no longer holds the run: the whole retention,
            # just under Loki's 30d1h query-length limit (a range over it is
            # a 400).
            start, end = int((time.time() - 29 * 86400) * 1e9), now_ns
        url = (f"{self._captures.loki_url}/loki/api/v1/query_range?query={query}"
               f"&limit={limit}&start={start}&end={end}&direction=backward")
        try:
            response = requests.get(url, timeout=10)
        except requests.exceptions.RequestException as error:
            logger.warning("the indexed error lines of run %s could not be read: %s", run_id, error)
            return None
        if not response.ok:
            logger.warning("Loki answered HTTP %s for the error lines of run %s",
                           response.status_code, run_id)
            return None
        try:
            result = response.json().get("data", {}).get("result", [])
        except ValueError:
            return None
        rows = []
        for stream in result if isinstance(result, list) else []:
            labels = stream.get("stream") or {}
            for value in stream.get("values") or []:
                if not isinstance(value, list) or len(value) < 2:
                    continue
                # Loki answers structured metadata among the stream's labels,
                # or -- when asked to categorize -- as the entry's third item.
                extra = value[2] if len(value) > 2 and isinstance(value[2], dict) else {}
                extra = extra.get("structuredMetadata", extra) if isinstance(extra, dict) else {}
                rows.append({
                    "signature": labels.get("signature") or extra.get("signature") or "",
                    "kind": labels.get("kind") or extra.get("kind") or "",
                    # The bundle file the line came from; lines indexed
                    # before the logs pass recorded it carry none.
                    "file": labels.get("file") or extra.get("file") or "",
                    "line": str(value[1])[:500],
                    "ts": value[0],
                })
        rows.sort(key=lambda row: row["ts"], reverse=True)
        return rows[:limit]

    # -- ci-observe runs (begin) --------------------------------------------
    #
    # GET /api/ci-observe/runs?days=<n>&limit=<n>&before=<run id>&run=<run id>
    #     &repo=<repo>&suite=<suite>&result=<conclusion>
    # backs the entry page's "Recent E2E runs" table: one row per E2E run,
    # with the per-run verdict the front door needs (capture, not collected,
    # or unknown). The verdict lives in the sibling ci_observe_runs module
    # (CIObserveRuns, held as self._runs); the SQL lives here, next to the
    # schema it reads.
    #
    # The page is one statement over run-level job rows joined to the
    # registry's captures on run_id, paged by run id (ids increase with
    # creation time), with the total computed by a window function so no
    # second count query is needed. No Tempo.

    # The suite filter's closed vocabulary: suite key -> the exact stored
    # workflow names (lowercased). A full-install reusable workflow run, the
    # PR starter that dispatches it, and the merge-queue suite row all name
    # the same suite. The named installs (Production, Staging, Chart
    # Packaging Smoke, CI Large) run the same workflow but test a different
    # scenario, so they are not suites: a substring match on "VMaaS" used to
    # fold them into vmaas here.
    CI_OBSERVE_SUITE_WORKFLOWS: ClassVar[dict[str, tuple[str, ...]]] = {
        "vmaas": (
            "e2e vmaas",
            "e2e vmaas full install",
            "e2e vmaas pr suite",
            "e2e vmaas (pull requests)",
            "e2e vmaas (merge queue)",
        ),
        "caas": (
            "e2e caas full install",
            "e2e caas pr suite",
            "e2e caas (pull requests)",
            "e2e caas (merge queue)",
            "e2e caas agentless-net full install",
        ),
        "bmaas": (
            "e2e bmaas full install",
            "e2e bmaas pr suite",
            "e2e bmaas (pull requests)",
            "e2e bmaas (merge queue)",
        ),
        "netris": (
            "e2e vmaas netris full install",
            "e2e bmaas netris full install",
            "e2e vmaas netris pr suite",
            "e2e bmaas netris pr suite",
            "e2e netris full suite",
            "e2e netris (pull requests)",
            "e2e netris (merge queue)",
        ),
        "stretched": (
            "e2e stretched netris full install",
            "e2e stretched netris pr suite",
        ),
    }
    # The four integration suites of the osac mono-repo's Tests workflow, as
    # the exporter stores them (see _integration_leg_records): a leg row of
    # the Tests callers or of a flake-detection campaign. The campaign names
    # are in each suite's list but not in "core": the runs page lists them
    # under their suite, and the ci-observe population (insights, the audit)
    # counts them only when the Started by filter asks for them by name.
    CI_OBSERVE_SUITE_WORKFLOWS.update({
        suite: (name.lower(), ci_observe_phases.IT_FLAKE_SUITE_WORKFLOWS[suite].lower())
        for suite, name in ci_observe_phases.IT_SUITE_WORKFLOWS.items()
    })

    # The osac-ci dispatcher names a PR suite run "E2E suite · <suite> ·
    # #<pr> · <sha>", and the Netris callers append " / PR #<n> @ <sha>" to
    # their run name. The PR number and SHA vary, so these are prefixes of
    # one suite's naming scheme, not a substring match on the whole name.
    # "core" is the ci-observe population together: the three E2E suites and
    # the four integration suites every other ci-observe page reads
    # (ci_observe_phases). The agentless-net CaaS variant runs on other
    # infrastructure and is not one; neither are the flake-detection
    # campaigns, which the Started by filter counts only when asked for by
    # name (see ci_observe_phases.trigger_selected).
    CI_OBSERVE_SUITE_WORKFLOWS["core"] = (
        CI_OBSERVE_SUITE_WORKFLOWS["vmaas"]
        + tuple(filter(lambda name: "agentless" not in name, CI_OBSERVE_SUITE_WORKFLOWS["caas"]))
        + CI_OBSERVE_SUITE_WORKFLOWS["bmaas"]
        + tuple(filter(lambda name: "flake detection" not in name, CI_OBSERVE_SUITE_WORKFLOWS["it-fulfillment"]))
        + tuple(filter(lambda name: "flake detection" not in name, CI_OBSERVE_SUITE_WORKFLOWS["it-operator"]))
        + tuple(filter(lambda name: "flake detection" not in name, CI_OBSERVE_SUITE_WORKFLOWS["it-bmf"]))
        + tuple(filter(lambda name: "flake detection" not in name, CI_OBSERVE_SUITE_WORKFLOWS["it-caas"]))
    )

    CI_OBSERVE_SUITE_PREFIXES: ClassVar[dict[str, tuple[str, ...]]] = {
        "vmaas": ("e2e suite · vmaas · ",),
        "caas": ("e2e suite · caas · ",),
        "bmaas": ("e2e suite · bmaas · ",),
        "netris": (
            "e2e suite · vmaas-netris · ",
            "e2e suite · bmaas-netris · ",
            "e2e vmaas netris full install / pr #",
            "e2e bmaas netris full install / pr #",
            "e2e netris full suite / pr #",
        ),
        "stretched": ("e2e suite · stretched-netris · ",),
        "core": ("e2e suite · vmaas · ", "e2e suite · caas · ", "e2e suite · bmaas · "),
    }

    def _ci_observe_run_where(
        self, window_from, window_to, before="", run_id="", repo="", suite="",
        failed_step: str = "",
    ):
        """The WHERE clause every run-level ci-observe query shares.

        A full-install run has one e2e row whose id is the run id. A
        pull-request-flow run (e2e-pr.yml, e2e-queue.yml) has one e2e row per
        suite: its id is a job id and its run_id is the parent run. Both are
        runs, and a capture id always names the parent run, so the index
        groups by run_id and a run is visible either way. The gated runs are
        not E2E.

        `repo`, `suite` and `failed_step` narrow the rows before grouping.
        `failed_step` is a case-insensitive substring of the stored text.
        The result filter runs on the grouped conclusion in the caller, so a
        run with one failed suite cannot appear as a success.
        """
        where = [
            "j.category = 'e2e'",
            "j.run_id != ''",
            "LOWER(j.workflow) NOT LIKE '%' || :gate_suffix",
            "COALESCE(LOWER(j.failure_reason), '') != 'gate'",
        ]
        args = {"gate_suffix": self.GATE_NAME_SUFFIX}
        if run_id:
            # Stored run ids are canonical digit strings, so a text compare
            # uses idx_jobs_run. A non-numeric id matches nothing instead of
            # matching a neighbouring id through a cast.
            args["run_id"] = str(int(run_id)) if str(run_id).isdigit() else "\x00"
            where.append("j.run_id = :run_id")
        else:
            where.append("j.created_at >= :since")
            where.append("j.created_at < :until")
            args["since"] = self._iso_utc(window_from)
            args["until"] = self._iso_utc(window_to)
            if repo:
                where.append("j.repo = :repo")
                args["repo"] = repo
            if suite:
                clauses = []
                names = self.CI_OBSERVE_SUITE_WORKFLOWS.get(suite, ())
                if names:
                    placeholders = []
                    for index, name in enumerate(names):
                        key = f"suite_name_{index}"
                        placeholders.append(f":{key}")
                        args[key] = name
                    clauses.append(f"LOWER(j.workflow) IN ({', '.join(placeholders)})")
                for index, prefix in enumerate(self.CI_OBSERVE_SUITE_PREFIXES.get(suite, ())):
                    key = f"suite_prefix_{index}"
                    clauses.append(f"LOWER(j.workflow) LIKE :{key}")
                    args[key] = prefix + "%"
                if clauses:
                    where.append("(" + " OR ".join(clauses) + ")")
            if failed_step:
                where.append("LOWER(j.failed_step) LIKE :failed_step")
                args["failed_step"] = f"%{failed_step.lower()}%"
            if before:
                # Keyset paging on the indexed text column. Run ids are
                # fixed-length digit strings, so text order is numeric order.
                where.append("j.run_id < :before")
                args["before"] = str(int(before))
        return " AND ".join(where), args

    # A run can have several e2e rows, so every selected column states how it
    # combines them. The conclusion follows GitHub: any failed row fails the
    # run, a row still without one leaves it unfinished, and an all-cancelled
    # run is cancelled.
    CI_OBSERVE_RUN_CONCLUSION = (
        "CASE"
        " WHEN SUM(CASE WHEN LOWER(COALESCE(j.conclusion, ''))"
        " IN ('failure', 'timed_out', 'startup_failure') THEN 1 ELSE 0 END) > 0"
        " THEN 'failure'"
        " WHEN SUM(CASE WHEN COALESCE(j.conclusion, '') = '' THEN 1 ELSE 0 END) > 0"
        " THEN ''"
        " WHEN SUM(CASE WHEN LOWER(COALESCE(j.conclusion, '')) = 'cancelled' THEN 1 ELSE 0 END) > 0"
        " THEN 'cancelled'"
        # action_required, neutral, stale or anything else keeps its own name
        # instead of being reported as a success.
        " WHEN SUM(CASE WHEN LOWER(j.conclusion) != 'success' THEN 1 ELSE 0 END) > 0"
        " THEN MAX(CASE WHEN LOWER(j.conclusion) != 'success' THEN j.conclusion END)"
        " ELSE 'success'"
        " END"
    )
    CI_OBSERVE_RUN_STATUS = (
        "CASE WHEN SUM(CASE WHEN LOWER(COALESCE(j.status, '')) != 'completed' THEN 1 ELSE 0 END) > 0"
        " THEN MAX(CASE WHEN LOWER(COALESCE(j.status, '')) != 'completed' THEN j.status END)"
        " ELSE 'completed' END"
    )
    CI_OBSERVE_RUN_WORKFLOW = (
        "CASE WHEN COUNT(DISTINCT j.workflow) > 1"
        " THEN GROUP_CONCAT(DISTINCT j.workflow)"
        " ELSE MAX(j.workflow) END"
    )
    # The stored url of a suite row is its job page. Prefer the run-level
    # row's url; otherwise build the run page from the repo and run id.
    CI_OBSERVE_RUN_URL = (
        "COALESCE("
        " MAX(CASE WHEN CAST(j.id AS TEXT) = j.run_id THEN j.url END),"
        " MAX(CASE WHEN j.repo != '' THEN"
        " 'https://github.com/' || :org || '/' || j.repo || '/actions/runs/' || j.run_id END),"
        " MAX(j.url)"
        ")"
    )

    @staticmethod
    def _iso_utc(value):
        return value.strftime("%Y-%m-%dT%H:%M:%SZ")

    def _logs_indexed(self, run_id):
        """Whether the artifact-log rollup recorded this run's bundle (any
        suite). The run rows link to Loki only for what was indexed: a link
        to nothing is a lie. An unreadable trends.db logs and answers no --
        the link is an affordance, not an answer; the signatures document
        is where a read failure says so."""
        path = os.path.join(CACHE_DIR, "trends.db")
        if not os.path.exists(path):
            return False
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
            try:
                row = conn.execute(
                    "SELECT COUNT(*) FROM artifact_logs WHERE run_id = ? AND state = 'indexed'",
                    (str(run_id),)).fetchone()
                return bool(row and row[0])
            finally:
                conn.close()
        except sqlite3.Error as error:
            logger.warning("the artifact log table could not be read for the run links: %s", error)
            return False

    def get_ci_observe_run_window(self, days, repo="", suite="", result="", failed_step: str = "", end=None):
        """Every run-level row in the window, one per run.

        The entry page's verdict cards count the whole window, so they cannot
        read a 200-row page. Same filter as get_ci_observe_run_page, no page
        limit: about 3,700 rows for 30 days. `end` moves the window's end
        into the past, like the page call's.
        """
        now = end if isinstance(end, datetime) else datetime.now(timezone.utc)
        window_from = now - timedelta(days=days)
        where, args = self._ci_observe_run_where(
            window_from, now, repo=repo, suite=suite, failed_step=failed_step
        )
        having = ""
        if result:
            having = f" HAVING {self.CI_OBSERVE_RUN_CONCLUSION} = :result"
            args["result"] = result
        sql = f"""
            SELECT j.run_id AS id,
                   {self.CI_OBSERVE_RUN_CONCLUSION} AS conclusion,
                   {self.CI_OBSERVE_RUN_STATUS} AS status,
                   MIN(j.created_at) AS created_at,
                   MAX(j.updated_at) AS updated_at,
                   GROUP_CONCAT(DISTINCT c.capture_id) AS capture_ids
            FROM jobs j
            LEFT JOIN captures c ON c.run_id = j.run_id
            WHERE {where}
            GROUP BY j.run_id
            {having}
            ORDER BY j.run_id DESC
        """
        with self._db() as conn:
            rows = [dict(row) for row in conn.execute(sql, args)]
        for row in rows:
            row["id"] = str(row["id"])
            row["capture_ids"] = sorted(
                capture_id for capture_id in (row["capture_ids"] or "").split(",") if capture_id
            )
        return rows

    def get_ci_observe_run_page(
        self, days, limit, before="", run_id="", repo="", suite="", result="",
        failed_step: str = "", end=None,
    ):
        """One page of run-level E2E rows, joined to their captures.

        Returns rows, matched, truncated, window_from, window_to. `before` is
        the id of the last run on the previous page: real keyset paging, so a
        page neither repeats nor skips a run. `run_id` is an exact lookup and
        ignores the window, so an old run still resolves. `repo`, `suite` and
        `failed_step` narrow the rows; `result` filters the grouped
        conclusion, so a run with one failed suite cannot appear as a success.
        `end` moves the window's end into the past (a date or an ISO moment),
        so a window nobody can query because newer runs bury it -- "the runs
        of the week the pass rate fell" -- is one call.
        """
        now = end if isinstance(end, datetime) else datetime.now(timezone.utc)
        window_from = now - timedelta(days=days)
        where_sql, args = self._ci_observe_run_where(
            window_from, now, before, run_id, repo=repo, suite=suite,
            failed_step=failed_step,
        )
        having = ""
        if result:
            having = f" HAVING {self.CI_OBSERVE_RUN_CONCLUSION} = :result"
            args["result"] = result
        args["fetch"] = limit + 1
        args["org"] = ORG
        sql = f"""
            SELECT j.run_id AS id,
                   j.run_id AS run_id,
                   {self.CI_OBSERVE_RUN_WORKFLOW} AS workflow,
                   MAX(j.repo) AS repo,
                   MAX(j.trigger) AS trigger,
                   MAX(j.branch) AS branch,
                   MAX(j.pr_display) AS pr_display,
                   MAX(j.pr_url) AS pr_url,
                   {self.CI_OBSERVE_RUN_CONCLUSION} AS conclusion,
                   {self.CI_OBSERVE_RUN_STATUS} AS status,
                   MIN(j.created_at) AS created_at,
                   MAX(j.updated_at) AS updated_at,
                   {self.CI_OBSERVE_RUN_URL} AS url,
                   MAX(CASE WHEN LOWER(COALESCE(j.conclusion, ''))
                       IN ('failure', 'timed_out', 'startup_failure')
                       THEN j.failure_reason END) AS failure_reason,
                   MAX(CASE WHEN LOWER(COALESCE(j.conclusion, ''))
                       IN ('failure', 'timed_out', 'startup_failure')
                       THEN j.failed_step END) AS failed_step,
                   MAX(j.duration_s) AS duration_s,
                   MAX(CASE WHEN LOWER(COALESCE(j.conclusion, ''))
                       IN ('failure', 'timed_out', 'startup_failure')
                       THEN j.timeline_json END) AS failed_timeline,
                   COUNT(*) OVER () AS matched,
                   GROUP_CONCAT(DISTINCT c.capture_id) AS capture_ids,
                   GROUP_CONCAT(DISTINCT NULLIF(j.runner_name, '')) AS runners,
                   json_group_array(json_object('workflow', j.workflow,
                       'attempt', COALESCE(j.run_attempt, 1))) AS _selection_jobs,
                   MAX(CASE WHEN c.identity_source = 'info' THEN 1 ELSE 0 END) AS identity_info
            FROM jobs j
            LEFT JOIN captures c ON c.run_id = j.run_id
            WHERE {where_sql}
            GROUP BY j.run_id
            {having}
            ORDER BY j.run_id DESC
            LIMIT :fetch
        """
        with self._db() as conn:
            rows = [dict(row) for row in conn.execute(sql, args)]
        matched = rows[0]["matched"] if rows else 0
        truncated = len(rows) > limit
        page = []
        for row in rows[:limit]:
            capture_ids = sorted(
                capture_id for capture_id in (row.pop("capture_ids") or "").split(",") if capture_id
            )
            row.pop("matched", None)
            failure_reason = str(row.pop("failure_reason") or "").strip().lower()
            failed_step = str(row.pop("failed_step") or "").strip()
            failure_area = self._failure_area(failed_step)
            failed_step_name = self._failed_step_name(failed_step)
            # The cause the other ci-observe pages name, so the run list and
            # the failure page agree on why a run failed.
            cause = ci_observe_phases.failure_cause(
                row.get("conclusion"), failed_step, ci_observe_phases.load_timeline(row.pop("failed_timeline", ""))
            )
            workflow = ",".join(sorted(str(row["workflow"] or "").split(",")))
            pr_display = str(row.pop("pr_display") or "").strip()
            pr_url = str(row.pop("pr_url") or "").strip()
            if not pr_display:
                match = re.search(r"#(\d+)", workflow)
                if match:
                    pr_display = f"#{match.group(1)}"
            suite_match = re.match(r"E2E suite · ([a-z-]+) · #\d+ · [0-9a-f]+$", workflow)
            if suite_match:
                workflow = {
                    "vmaas": "E2E VMaaS Full Install",
                    "bmaas": "E2E BMaaS Full Install",
                    "caas": "E2E CaaS Full Install",
                    "vmaas-netris": "E2E VMaaS Netris Full Install",
                    "bmaas-netris": "E2E BMaaS Netris Full Install",
                    "stretched-netris": "E2E Stretched Netris Full Install",
                }.get(suite_match.group(1), workflow)
            if pr_display and not pr_url:
                pr_url = f"https://github.com/{ORG}/{row['repo']}/pull/{pr_display.lstrip('#')}"
            trigger = str(row.get("trigger") or "")
            if pr_display and not trigger.lower().startswith("merge queue"):
                trigger = "PR"
            page.append(
                row | {
                    "id": str(row["id"]),
                    # A multi-suite run lists every suite. GROUP_CONCAT's
                    # order is row order, which SQLite does not promise, so
                    # sort it: the label must not change between requests.
                    "workflow": workflow,
                    "trigger": trigger,
                    "pr": pr_display,
                    "pr_url": pr_url,
                    "capture_ids": capture_ids,
                    "identity_source": "info" if row.pop("identity_info") else "none",
                    # Why the run has no test data, when it failed. The
                    # dashboard reads failed_step_name (the exact step);
                    # failure_area is the older classification and
                    # failure_reason the older still, both kept for API
                    # consumers.
                    "failure_reason": failure_reason,
                    "failure_area": failure_area,
                    "failed_step_name": failed_step_name or cause["step"],
                    "failed_step": failed_step,
                    "cause": cause["cause"],
                    "cause_label": cause["label"],
                    "cause_area": cause["area"],
                    "suite_label": ", ".join(sorted({
                        ci_observe_phases.suite_label(ci_observe_phases.suite_key(name))
                        for name in str(row["workflow"] or "").split(",")
                        if ci_observe_phases.suite_key(name)
                    })),
                }
            )
        selection_note = ci_observe_selection.read_selections(os.path.join(CACHE_DIR, "trends.db"), page)
        return {
            "rows": page,
            "selection_note": selection_note,
            "matched": matched,
            "truncated": truncated,
            "window_from": window_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "window_to": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

    def get_ci_observe_runs_json(self, params):
        """The /api/ci-observe/runs document: runs, days, window_from,
        window_to, source, truncated, counts and notes. Thin wrapper over
        CIObserveRuns.get_json, which also documents the response shape."""
        return self._runs.get_json(params)

    def get_ci_observe_captures_json(self, params):
        """GET /api/ci-observe/captures: the registry rows. Reads SQLite
        only; the poller, not this request, talks to Prometheus and Loki."""
        return self._captures.captures_json(params)

    def get_ci_observe_cohorts_json(self, params):
        """GET /api/ci-observe/cohorts: exact cohorts and the ungrouped
        rows. Reads SQLite only."""
        return self._captures.cohorts_json(params)

    # -- ci-observe runs (end) ----------------------------------------------

    # -- ci-observe trends (begin) ------------------------------------------
    #
    # GET /api/ci-observe/trends reads the daily per-test JUnit rollup that
    # monitoring/scripts/ci_observe_trends.py writes to trends.db, next to
    # this exporter's own DB. Per-test outcomes do not exist in the job
    # history, and a run's artifact is gone after 30 days, so the rollup is
    # the only source for them. The file is opened read-only and this
    # endpoint never touches workflow-exporter.db.
    #
    # Query params: days -- how many days back to read (default 60, the
    # job-history retention), test -- substring of the test id (empty means
    # every test), summary -- "test" returns one row per (test id, suite,
    # repo) with runs and failures summed over the whole window, for the
    # entry page's test id lookup. The sums run in SQL, over every row of the
    # window, so the response row cap cannot make a total cover only part of
    # its window.
    CIOBS_TRENDS_FILE = "trends.db"
    CIOBS_TRENDS_DEFAULT_DAYS = 30
    CIOBS_TRENDS_MAX_DAYS = 30
    CIOBS_TRENDS_MAX_ROWS = 5000
    CIOBS_TRENDS_MAX_TESTS = 500
    CIOBS_TRENDS_COLUMNS = (
        "day", "repo", "workflow", "suite", "test_id", "source_sha",
        "runs", "passes", "failures", "p50_duration_s", "p95_duration_s",
        "p99_duration_s", "mean_duration_s",
    )

    def _trends_history_url(self, kind, name, days=30, repo=""):
        """The history page of one unit (a test opens Test history). The builder lives
        in ci_observe_history, next to the endpoint that serves it."""
        import ci_observe_history

        return ci_observe_history.history_url(kind, name, days, repo)

    def get_ci_observe_trends_json(self, params):
        """The /api/ci-observe/trends document: the rollup rows of the
        requested window, plus one row per rolled-up day saying how many
        runs it listed and how many still had a readable artifact.

        Returns days, test, summary, window_from, source, rows, tests,
        coverage, notes. With summary=test, rows stays empty and tests
        carries one row per test id, suite and repo. Never fails the
        request: a missing rollup, a DB that cannot be opened, or a window
        with no rows all come back as notes. A trends.db written before the
        p99/mean columns existed is read with those columns as NULL, so the
        old p50/p95 charts keep working until the rollup migrates it.
        """
        try:
            days = int((params.get("days", [""])[0] or self.CIOBS_TRENDS_DEFAULT_DAYS))
        except (TypeError, ValueError):
            days = self.CIOBS_TRENDS_DEFAULT_DAYS
        days = max(1, min(days, self.CIOBS_TRENDS_MAX_DAYS))
        test = (params.get("test", [""])[0] or "").strip()
        summary = (params.get("summary", [""])[0] or "").strip().lower()
        window_from = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
        doc = {
            "days": days,
            "test": test,
            "summary": summary,
            "window_from": window_from,
            "source": (
                "trends.db: the daily per-test JUnit rollup written by "
                "ci_observe_trends.py (one row per day, repo, workflow, suite, "
                "test id and source SHA)"
            ),
            "rows": [],
            "tests": [],
            "coverage": [],
            "notes": [],
        }
        path = os.path.join(CACHE_DIR, self.CIOBS_TRENDS_FILE)
        if not os.path.exists(path):
            doc["notes"].append(
                "no per-test rollup has been written on this machine yet, so there "
                "are no test outcomes here; overall job numbers come from Prometheus"
            )
            return doc
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error as exc:
            doc["notes"].append(f"the rollup DB could not be opened: {exc}")
            return doc
        try:
            conn.row_factory = sqlite3.Row
            where = "WHERE day >= ?"
            args = [window_from]
            if test:
                where += " AND test_id LIKE ?"
                args.append(f"%{test}%")
            if summary == "test":
                # Summed in SQL over the whole window, before any cap, so a
                # busy window cannot make one test's total cover only part
                # of its days. Worst first: the page is a lookup for
                # failures, not an alphabetical list.
                doc["tests"] = [
                    dict(row) for row in conn.execute(
                        "SELECT test_id, suite, repo, SUM(runs) AS runs,"
                        " SUM(failures) AS failures"
                        f" FROM test_rollup {where}"
                        " GROUP BY test_id, suite, repo"
                        " ORDER BY failures DESC, runs DESC, test_id"
                        " LIMIT ?",
                        [*args, self.CIOBS_TRENDS_MAX_TESTS],
                    )
                ]
                for row in doc["tests"]:
                    row["history_url"] = self._trends_history_url(
                        "test", row["test_id"], days, row["repo"]
                    )
            else:
                # A trends.db written before a column existed must not turn
                # the page into a query error: the read path names only the
                # columns the file has and reads the missing ones as NULL
                # ("not measured"). The rollup migrates the file on its next
                # run; this path never writes.
                existing = {
                    row["name"] for row in conn.execute("PRAGMA table_info(test_rollup)")
                }
                columns = ", ".join(
                    column if column in existing else f"NULL AS {column}"
                    for column in self.CIOBS_TRENDS_COLUMNS
                )
                query = f"SELECT {columns} FROM test_rollup {where}"
                # Newest days first, so the cap drops the oldest rows, not the
                # most recent days; restore chronological order for the chart.
                query += " ORDER BY day DESC, repo, workflow, suite, test_id, source_sha LIMIT ?"
                doc["rows"] = [dict(row) for row in conn.execute(query, [*args, self.CIOBS_TRENDS_MAX_ROWS])]
                order = ("day", "repo", "workflow", "suite", "test_id", "source_sha")
                doc["rows"].sort(key=lambda row: tuple(row[field] for field in order))
            doc["coverage"] = [
                dict(row) for row in conn.execute(
                    "SELECT day, runs_listed, runs_parsed, runs_unavailable, generated_at"
                    " FROM rollup_days WHERE day >= ? ORDER BY day",
                    (window_from,),
                )
            ]
        except sqlite3.Error as exc:
            doc["notes"].append(f"the rollup DB could not be read: {exc}")
            return doc
        finally:
            conn.close()
        if summary == "test":
            if len(doc["tests"]) >= self.CIOBS_TRENDS_MAX_TESTS:
                doc["notes"].append(
                    f"the test limit ({self.CIOBS_TRENDS_MAX_TESTS}) was reached; narrow the "
                    "test filter or the window"
                )
            if not doc["tests"]:
                doc["notes"].append(
                    f"the rollup has no rows on or after {window_from} for this filter"
                )
            return doc
        if len(doc["rows"]) >= self.CIOBS_TRENDS_MAX_ROWS:
            doc["notes"].append(
                f"the row limit ({self.CIOBS_TRENDS_MAX_ROWS}) was reached; narrow the "
                "test filter or the window"
            )
        if not doc["rows"]:
            doc["notes"].append(
                f"the rollup has no rows on or after {window_from} for this filter"
            )
        return doc

    # -- ci-observe trends (end) --------------------------------------------

    # --- ci-observe trends compare (begin): single additive block ----------
    # GET /api/ci-observe/trends/compare?base=<sha>&head=<sha>&days=<n>
    # answers "which fixes matter most?": the tests that failed on the base
    # source revision and pass on the head one, and how their durations and
    # failure counts differ. Read-only over the same trends.db the trends
    # route reads; the query itself lives in ci_observe_trends.py
    # (compare_document) so the rollup and its reader share one schema.
    #
    # Population: all jobs the daily rollup stored in the requested window,
    # not captured runs. It is not a per-capture comparison, and the
    # document says so. A missing rollup, an unreadable DB, an unknown SHA
    # or a missing parameter is a note in a 200, never an error.
    CIOBS_COMPARE_DEFAULT_DAYS = 30
    CIOBS_COMPARE_MAX_DAYS = 30

    def get_ci_observe_trends_compare_json(self, params):
        """The /api/ci-observe/trends/compare document. Thin wrapper: parse
        base, head and days here, delegate the join to ci_observe_trends."""
        import ci_observe_trends

        base_sha = (params.get("base", [""])[0] or "").strip()
        head_sha = (params.get("head", [""])[0] or "").strip()
        try:
            days = int(params.get("days", [""])[0] or self.CIOBS_COMPARE_DEFAULT_DAYS)
        except (TypeError, ValueError):
            days = self.CIOBS_COMPARE_DEFAULT_DAYS
        days = max(1, min(days, self.CIOBS_COMPARE_MAX_DAYS))
        return ci_observe_trends.compare_document(
            os.path.join(CACHE_DIR, self.CIOBS_TRENDS_FILE), base_sha, head_sha, days
        )

    # --- ci-observe trends compare (end) ----------------------------------

    # --- ci-observe history (begin): single additive block ----------------
    # GET /api/ci-observe/history?kind=test|job&name=<id>&days=<n>&repo=<repo>
    # answers "is this test or this job failing more often or getting slower?"
    # for one unit over 7 or 30 days: a summary, a daily series and the recent
    # runs. Tests read trends.db (the rollup plus its raw per-run rows);
    # jobs read this exporter's own job history. Both are read-only and a
    # missing store, an unknown unit and an empty window are notes in a 200.
    #
    # GET /api/ci-observe/jobs?days=<n>&q=<text>&repo=<repo>&limit=<n>
    # is the picker behind the same page: the job names matching a substring,
    # with a link that opens their history. Job names are high cardinality,
    # so it is a bounded list, not a fixed dropdown.
    def get_ci_observe_history_json(self, params):
        """The /api/ci-observe/history document. Thin wrapper: the query
        lives in ci_observe_history.py so the rollup and its readers share
        one schema."""
        import ci_observe_history

        return ci_observe_history.history_document(
            os.path.join(CACHE_DIR, self.CIOBS_TRENDS_FILE), DB_FILE, params
        )

    def get_ci_observe_quarantine_json(self, params):
        """The /api/ci-observe/quarantine document: each quarantined test with its recent pass rate and whether it
        can leave the list. The query lives in ci_observe_quarantine.py."""
        import ci_observe_quarantine

        return ci_observe_quarantine.quarantine_document(
            os.path.join(CACHE_DIR, self.CIOBS_TRENDS_FILE), params
        )

    def get_ci_observe_jobs_json(self, params):
        """The /api/ci-observe/jobs document: job names matching a query."""
        import ci_observe_history

        return ci_observe_history.jobs_document(DB_FILE, params)

    # --- ci-observe history (end) -----------------------------------------

    # --- ci-observe insights (begin) ----------------------------------------
    # GET /api/ci-observe/{health,time,failures,tests,test,waits}: the
    # at-a-glance documents. Read-only over this exporter's DB and
    # trends.db; see ci_observe_insights.py for the parameters and shapes.
    CI_OBSERVE_INSIGHT_PATHS: ClassVar[dict[str, str]] = {
        f"/api/ci-observe/{kind}": kind for kind in CIObserveInsights.KINDS
    }

    def get_ci_observe_insights_json(self, kind, params):
        return self._insights.get_json(kind, params)

    def get_ci_observe_coverage_json(self):
        """The /api/ci-observe/coverage document: the verified watermarks
        of every store, the overall run watermark, and the pending and
        terminal items. Read-only over trends.db; it never runs the
        verifier. A missing ledger is unverified, not fresh; an unreadable
        one raises, the same as the insights coverage read."""
        import ci_observe_coverage

        path = os.path.join(CACHE_DIR, self.CIOBS_TRENDS_FILE)
        return ci_observe_coverage.status_document_for_path(
            path, datetime.now(timezone.utc)
        )

    # --- ci-observe insights (end) ------------------------------------------

    # --- ci-observe alert history (begin): single additive block -------------
    #
    # GET /api/ci-observe/alerts-history?days=<n>&end=<date|time>
    # GET /api/ci-observe/alerts-history?from=<UTC time>&to=<UTC time>
    # The record behind "did an alert fire during this window": every alert
    # episode the recorder (ci_observe_alerts.py, run by the
    # ci-observe-alerts timer about once a minute) observed whose lifetime
    # overlaps the window, and the episode counts per alertname. Why a
    # record at all: Prometheus's /api/v1/alerts answers only what is
    # firing now, so an alert that lives twenty minutes is invisible to a
    # coarse query step -- the December 9-12 storm's three DiskAlmostFull
    # firings on the monitoring host (10-20 minutes each) read as "no
    # alerts fired" to a later one-hour-step investigation. The recorder
    # writes what it sees minute by minute into trends.db's alerts_history;
    # this endpoint answers windows from that record.
    #
    # An episode row is honest about what the recorder knows: active_since
    # is Prometheus's activeAt (when the alert became active), seen_until is
    # the last poll that saw it alive -- NOT the resolve instant, which no
    # poll observed; the recorder resolves an episode to within about a
    # minute of that stamp. state is the last state observed (firing or
    # pending).
    #
    # The window is the one asked for, never another: days (1 to 90) with an
    # optional end -- the MCP's window -- or from and to, the CI Fleet
    # pages' time range. A window the record cannot answer as asked is a
    # 400 naming why (FilterRefused). An end past now is answered as asked:
    # an episode list over a window that reaches past the last poll is
    # exact, and the freshness note says when the recorder last polled.
    #
    # Otherwise always 200 with the full shape, like the fleet documents: a
    # missing recorder is a loud note, never an empty success -- a window
    # with no episode says since when the record holds episodes and when
    # the recorder last polled, so "no alerts" stays distinguishable from
    # "the recorder is not running".

    # The recorder polls about once a minute; a last successful pass this
    # old means the timer is not running, or every poll since was refused
    # (the pass is recorded only on a poll Prometheus answered) -- either
    # way the record is missing whatever fired after the last pass.
    ALERTS_STALE_MINUTES = 5

    @staticmethod
    def _alerts_first(params, name, default=""):
        """The first value of a query parameter, the insights windows' rule."""
        values = params.get(name) if hasattr(params, "get") else None
        return (values[0] if values else default) or default

    @staticmethod
    def _alerts_duration(seconds):
        """A short human span for a row's window text: 20m, 3h05m, 1d2h."""
        seconds = max(0, int(seconds))
        days, rest = divmod(seconds, 86400)
        hours, rest = divmod(rest, 3600)
        minutes = rest // 60
        if days:
            return f"{days}d{hours}h"
        if hours:
            return f"{hours}h{minutes:02d}m"
        return f"{minutes}m"

    @classmethod
    def _alerts_window(cls, params, now):
        """(window_from, window_to, days, end_iso) of one request, exactly as
        asked, or FilterRefused naming what cannot be answered."""

        def moment(name, value):
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                parsed = None
            if parsed is None or parsed.utcoffset() != timedelta(0):
                raise FilterRefused(f"{name} {value!r} is not a UTC time (2026-12-11T12:00:00Z)")
            return parsed

        asked = {name: cls._alerts_first(params, name).strip() for name in ("days", "end", "from", "to")}
        if asked["from"] or asked["to"]:
            if asked["days"] or asked["end"]:
                raise FilterRefused("ask for days (and end) or for from and to, not both")
            if not (asked["from"] and asked["to"]):
                raise FilterRefused("from and to come together")
            window_from, window_to = moment("from", asked["from"]), moment("to", asked["to"])
            if window_from >= window_to:
                raise FilterRefused(f"from {asked['from']!r} is not before to {asked['to']!r}")
            days, end_iso = None, window_to.strftime("%Y-%m-%dT%H:%M:%SZ")
        else:
            days = asked["days"] or str(DEFAULT_DAYS)
            if not days.isdigit() or not 1 <= int(days) <= INSIGHT_KEEP_DAYS:
                raise FilterRefused(f"days must be a whole number from 1 to {INSIGHT_KEEP_DAYS} (the record"
                                    f" keeps {INSIGHT_KEEP_DAYS} days); got {days!r}")
            days = int(days)
            window_to, end_iso = now, ""
            if asked["end"]:
                window_to = None
                for pattern in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ"):
                    try:
                        window_to = datetime.strptime(asked["end"], pattern).replace(tzinfo=timezone.utc)
                        break
                    except ValueError:
                        continue
                if window_to is None:
                    raise FilterRefused(f"end {asked['end']!r} is neither a date (2026-12-11) nor a UTC time"
                                        " (2026-12-11T12:00:00Z)")
                end_iso = window_to.strftime("%Y-%m-%dT%H:%M:%SZ")
            window_from = window_to - timedelta(days=days)
        if now - window_from > timedelta(days=INSIGHT_KEEP_DAYS, minutes=5):
            raise FilterRefused(f"the window starts {window_from:%Y-%m-%d %H:%M} UTC, before the"
                                f" {INSIGHT_KEEP_DAYS} days the alert record keeps")
        return window_from, window_to, days, end_iso

    @classmethod
    def _alerts_window_text(cls, row, still_live):
        """One episode's lifetime as a person reads it: the stamps and the
        span, and -- because seen_until is "alive as of", not the resolve
        instant -- the difference between an episode the last poll still
        saw and one a poll stopped seeing. An unreadable stamp is a corrupt
        row, and the window says so instead of raising through the handler
        thread -- the episode itself still answers."""
        active, seen = row["active_since"], row["seen_until"]
        active_at, seen_at = ci_observe_phases.parse_time(active), ci_observe_phases.parse_time(seen)
        if active_at is None or seen_at is None:
            return f"its stamps cannot be read (active {active!r}, seen {seen!r})"
        span = cls._alerts_duration((seen_at - active_at).total_seconds())
        if still_live:
            return f"firing since {active}, alive as of {seen} ({span})"
        # seen_until is the last poll that saw the alert; it resolved
        # within about a minute after it.
        return f"fired {active} to {seen} ({span})"

    def get_ci_observe_alerts_history_json(self, params):
        """The /api/ci-observe/alerts-history document: one row per alert
        episode overlapping the window (newest active_since first), the
        episode counts per alertname, and the recorder's health in the
        notes."""
        now = datetime.now(timezone.utc)
        notes = []
        window_from, window_to, days, end_iso = self._alerts_window(params, now)
        low, high = (window_from.strftime("%Y-%m-%dT%H:%M:%SZ"), window_to.strftime("%Y-%m-%dT%H:%M:%SZ"))

        stores = self._insights.stores
        # Overlap, not containment: an alert that was firing while runs of
        # the window were failing belongs to the window even when it
        # started before the window opened or outlived its end.
        rows = stores.trends_rows("alerts_history", "active_since < ? AND seen_until >= ?", (high, low))
        # The whole table's first episode: the empty-window note says since
        # when the record holds episodes, so "no episodes in this window"
        # never reads as "the recorder has never recorded".
        oldest = None
        if rows is not None:
            every = stores.trends_rows("alerts_history", "1=1", (), columns=("active_since",)) or []
            stamps = [row["active_since"] for row in every if row.get("active_since")]
            if stamps:
                oldest = min(stamps)

        passes = stores.rollup_passes()
        last_pass = passes.get("alerts") if isinstance(passes, dict) else None
        if passes is None:
            notes.append("the rollup pass table could not be read, so when the alert recorder last polled"
                         " is unknown")
        elif last_pass is None:
            notes.append("no alert recorder pass is recorded in trends.db: the recorder (ci_observe_alerts.py,"
                         " the ci-observe-alerts timer) has never completed a poll Prometheus answered")
        else:
            finished = ci_observe_phases.parse_time(last_pass)
            if finished is not None:
                minutes = (now - finished).total_seconds() / 60
                if minutes > self.ALERTS_STALE_MINUTES:
                    notes.append(f"the alert recorder's last successful poll finished at {last_pass}"
                                 f" ({minutes:.0f} minutes ago), so the ci-observe-alerts timer is not"
                                 f" recording: alerts after {last_pass} are missing from this record")
            else:
                notes.append(f"the rollup pass the recorder wrote ({last_pass!r}) is not a timestamp"
                             " anybody can read; the record's freshness is unknown")

        episodes = []
        if rows is None:
            notes.append("trends.db has no alerts_history table: the alert recorder has never written an"
                         " episode, so this window cannot be answered -- deploy the recorder"
                         " (ci_observe_alerts.py and the ci-observe-alerts systemd timer)")
        else:
            for row in rows:
                # Labels that cannot be read are missing (None) and named,
                # never shown as an empty label map.
                try:
                    labels = json.loads(row.get("labels_json") or "{}")
                except ValueError:
                    labels = None
                    notes.append(f"episode {row.get('id')} of {row.get('alertname')} has labels that could"
                                 " not be decoded; its labels are missing")
                if labels is not None and not isinstance(labels, dict):
                    notes.append(f"episode {row.get('id')} of {row.get('alertname')} has labels that are"
                                 f" not a label map ({type(labels).__name__}); its labels are missing")
                    labels = None
                episodes.append({
                    "alertname": row["alertname"],
                    "labels": labels,
                    # The labels as a table cell reads them; empty when they
                    # are missing (the note above names the episode).
                    "labels_text": ", ".join(f"{key}={value}" for key, value in sorted((labels or {}).items())
                                             if key != "alertname"),
                    "state": row["state"],
                    "active_since": row["active_since"],
                    "seen_until": row["seen_until"],
                    "window": self._alerts_window_text(row, still_live=row["seen_until"] == (last_pass or "")),
                })
            episodes.sort(key=lambda episode: episode["active_since"], reverse=True)
            if not episodes:
                if passes is None:
                    quiet = "when the alert recorder last polled is unknown"
                elif last_pass is None:
                    quiet = "no alert recorder pass is recorded"
                else:
                    quiet = f"the alert recorder polled successfully at {last_pass}"
                if oldest is not None:
                    notes.append(f"no alert episode overlaps this window; the record holds episodes"
                                 f" from {oldest} on ({quiet})")
                else:
                    notes.append(f"the record holds no episode yet ({quiet})")
            counts = {}
            for episode in episodes:
                counts[episode["alertname"]] = counts.get(episode["alertname"], 0) + 1
            counts = dict(sorted(counts.items()))

        freshness = f", its last successful poll at {last_pass}" if last_pass else \
            ", no successful poll recorded yet"
        return {
            "population": "every alert episode the recorder observed whose lifetime overlaps the window"
                          " (a Prometheus alert: name, the labels that identify what fired, the state"
                          " last observed, and the window it was alive in)",
            "episodes": episodes,
            "counts": counts if rows is not None else {},
            "window": [{
                "days": days,
                "end": end_iso,
                "window_from": low,
                "window_to": high,
            }],
            "about": [{
                "population": "every alert episode the recorder observed whose lifetime overlaps the"
                              " window (Prometheus alerts the monitoring stack evaluates)",
                "window": f"{window_from:%Y-%m-%d %H:%M} to {window_to:%Y-%m-%d %H:%M} UTC",
                "missing": "; ".join(notes) or "Nothing is missing in this window.",
                "sources": f"trends.db's alerts_history table, written by the alert recorder"
                           f" (ci_observe_alerts.py, the ci-observe-alerts timer) from the monitoring"
                           f" Prometheus at {FLEET_PROMETHEUS_URL}" + freshness,
                "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }],
            "notes": notes,
        }

    # --- ci-observe alert history (end) ---------------------------------------

    # --- fleet (begin): single additive block --------------------------------
    #
    # GET /api/fleet/runners, /api/fleet/hosts and /api/fleet/queue answer
    # the fleet questions a CI investigation asks first -- are the runners
    # up, are the machines healthy, is the queue moving -- from the central
    # Prometheus (FLEET_PROMETHEUS_URL), the same store the CI Fleet
    # dashboards already query. None of this data is in this exporter's DB
    # or its own metrics: the org-runner exporter, node_exporter and the
    # textfile collector publish it, Prometheus scrapes it, and these
    # endpoints post-process it. The queries are pinned instant queries as
    # dumb as the dashboards' own; every join happens here in Python.
    #
    # Always 200 with the full document shape: a Prometheus that cannot be
    # read degrades the way a down Tempo degrades the capture route (see
    # CIObserveCaptureView._build_document's error states) -- empty rows,
    # null numbers and notes naming every query that failed -- because a
    # fleet question must read "cannot answer, and why", never as an empty
    # success and never as a 500 that hides the reason. A field a query did
    # not answer is null, never zero.

    FLEET_RUNNERS_QUERIES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("status", "github_runner_org_status"),
        ("busy", "github_runner_org_busy"),
    )

    # The hosts document's pinned queries. The CPU expression is the runner
    # health dashboard's own; the filesystem filter is the one its Disk
    # panels use (/ and /disk1, tmpfs excluded).
    FLEET_HOSTS_QUERIES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("up", 'up{job=~"node-exporter.*"}'),
        ("cpu", '(1 - avg by (instance) (rate(node_cpu_seconds_total{mode="idle"}[5m]))) * 100'),
        ("mem_available", "node_memory_MemAvailable_bytes"),
        ("mem_total", "node_memory_MemTotal_bytes"),
        ("load1", "node_load1"),
        ("boot", "node_boot_time_seconds"),
        ("fs_avail", 'node_filesystem_avail_bytes{mountpoint=~"/|/disk1",fstype!="tmpfs"}'),
        ("fs_size", 'node_filesystem_size_bytes{mountpoint=~"/|/disk1",fstype!="tmpfs"}'),
        ("services", "osac_service_active"),
    )

    FLEET_QUEUE_QUERIES: ClassVar[tuple[tuple[str, str], ...]] = (
        ("queued_org", "github_actions_queued_runs_org"),
        ("in_progress_org", "github_actions_in_progress_runs_org"),
        ("zombie_org", "github_actions_zombie_queued_runs_org"),
        ("queued", "github_actions_queued_runs"),
        ("in_progress", "github_actions_in_progress_runs"),
        ("zombie", "github_actions_zombie_queued_runs"),
        ("actions_rate", "github_actions_api_rate_limit_remaining"),
        ("runner_rate", "github_runner_api_remain_rate_limit"),
        ("status", "github_runner_org_status"),
        ("busy", "github_runner_org_busy"),
    )

    def _fleet_query(self, query):
        """One instant query's result list, or the cache's copy while it is
        fresher than FLEET_CACHE_SECONDS.

        Raises ValueError with the reason for every way the read can fail
        (connection refused, a non-200 answer, an answer that is not a
        successful query result) -- the same checks CaptureRegistry._get_json
        makes -- so the fleet documents can name the failure instead of
        crashing the handler thread. A failure is not cached."""
        now = time.time()
        with self._fleet_cache_lock:
            cached = self._fleet_cache.get(query)
            if cached and now - cached[0] < FLEET_CACHE_SECONDS:
                return cached[1]
        try:
            response = requests.get(
                f"{FLEET_PROMETHEUS_URL}/api/v1/query?" + urllib.parse.urlencode({"query": query}),
                timeout=FLEET_HTTP_TIMEOUT_SECONDS,
            )
        except requests.exceptions.RequestException as error:
            raise ValueError(f"the request failed: {error}") from error
        if not response.ok:
            raise ValueError(f"HTTP {response.status_code}: {(response.text or '')[:200]}")
        try:
            document = response.json()
        except ValueError as error:
            raise ValueError("the answer is not JSON") from error
        data = document.get("data") if isinstance(document, dict) else None
        result = data.get("result") if isinstance(data, dict) else None
        if not isinstance(document, dict) or document.get("status") != "success" or not isinstance(result, list):
            raise ValueError("the answer is not a successful query result")
        for index, sample in enumerate(result):
            # A malformed sample is a malformed answer, and the documents
            # take the whole answer or none of it -- a sample that silently
            # vanishes into a builder would read as a metric nobody
            # reported, which is how missing data masquerades as healthy.
            if not isinstance(sample, dict) or not isinstance(sample.get("metric"), dict):
                raise ValueError(f"sample {index} carries no label map")
            value = sample.get("value")
            if not isinstance(value, list) or len(value) < 2:
                raise ValueError(f"sample {index} carries no value")
            try:
                float(value[1])
            except (TypeError, ValueError) as error:
                raise ValueError(f"sample {index} carries a value that is not a number: {value[1]!r}") from error
        with self._fleet_cache_lock:
            self._fleet_cache[query] = (now, result)
        return result

    def _fleet_queries(self, queries):
        """({name: result list}, [error strings]) for a pinned query set. One
        query failing does not stop the others, and every failure is named
        with its query; the documents degrade on any error rather than mix
        numbers read seconds apart with numbers not read at all."""
        results, errors = {}, []
        for name, query in queries:
            try:
                results[name] = self._fleet_query(query)
            except ValueError as error:
                results[name] = None
                errors.append(f"{name} ({query}): {error}")
        return results, errors

    def _fleet_error_notes(self, errors, reason=None):
        """One note per failed or malformed query, naming what went wrong.
        The default reason names the store that was not read; a malformed
        answer says so in its own words instead of blaming the store."""
        reason = reason if reason is not None else f"Prometheus could not be read at {FLEET_PROMETHEUS_URL}"
        return [f"{reason}: {error}" for error in errors]

    @staticmethod
    def _fleet_labels(item):
        """The sample's label map. Raises ValueError when the sample is not
        the shape _fleet_query validates -- this helper never invents an
        empty label map, because a sample nobody can read is a bug to name,
        not a fact to drop."""
        if not isinstance(item, dict) or not isinstance(item.get("metric"), dict):
            raise ValueError(f"the sample carries no label map: {item!r}")
        return item["metric"]

    @staticmethod
    def _fleet_value(item):
        """The sample's numeric value. Raises ValueError when the sample
        carries none -- missing data must not read as a silent None."""
        value = item.get("value") if isinstance(item, dict) else None
        if not isinstance(value, list) or len(value) < 2:
            raise ValueError(f"the sample carries no value: {item!r}")
        try:
            return float(value[1])
        except (TypeError, ValueError) as error:
            raise ValueError(f"the sample's value is not a number: {value[1]!r}") from error

    def _fleet_scalar(self, series, query):
        """The value of a single-series gauge (the org-wide counts and rate
        limits), or None when the query answered no series -- a missing
        gauge is missing, not zero. More than one series breaks the
        single-series contract these queries are pinned to; that is an
        error to name, never a silent first pick."""
        if not series:
            return None
        if len(series) > 1:
            raise ValueError(
                f"the single-series query {query!r} answered {len(series)} series; the pinned "
                "answer is one, so the contract of the gauge changed and this stopped being "
                "a scalar")
        return self._fleet_value(series[0])

    @staticmethod
    def _fleet_int(value):
        """A gauge Prometheus stores whole (counts, rate limits), or None
        when the query answered nothing."""
        return int(value) if value is not None else None

    def _fleet_about(self, population, notes, now):
        """The one row an answer's about panel reads (the insights
        documents' about row, with the fleet's own source): what is
        counted, that it is one instant snapshot, and what is missing."""
        return {
            "population": population,
            "window": f"an instant snapshot at {now.strftime('%Y-%m-%dT%H:%M:%SZ')}",
            "missing": "; ".join(notes) or "Nothing is missing.",
            "source": f"the monitoring Prometheus at {FLEET_PROMETHEUS_URL}",
            "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        }

    # -- fleet runners ------------------------------------------------------

    def _fleet_runner_rows(self, status_series, busy_series):
        """([rows sorted by name], totals, [notes]) from the two runner
        metrics. The live shapes: github_runner_org_status is one series per
        (name, status) and github_runner_org_busy one per (name, busy,
        status); value 1 holds the fact, and the labels (id, labels, name,
        os, status) ride along, including the scrape's instance/job labels.

        A runner the status series do not name -- the org-runner exporter
        hiccuped between its two gauge updates -- keeps its row: the busy
        series still prove it exists, a busy series' own status label is
        the status left, and the notes say which rows that happened to. A
        runner no series value answers for reads "unknown", also noted. A
        runner with no busy series reads as idle -- the same default the
        dashboards' PromQL applies (`... or ... * 0`). A series whose name
        label is missing is not a runner fact to skip: the metric's one
        identity label gone means the answer is not the shape the pinned
        queries are documented to answer, so the caller hears it."""
        rows = {}
        named = set()
        for item in status_series or []:
            labels = self._fleet_labels(item)
            name = str(labels.get("name") or "")
            if not name:
                raise ValueError("a github_runner_org_status series carries no name label")
            row = rows.setdefault(
                name, {"name": name, "os": "", "labels": "", "status": "", "busy": False})
            for column in ("os", "labels"):
                if labels.get(column):
                    row[column] = str(labels[column])
            if self._fleet_value(item) == 1:
                row["status"] = str(labels.get("status") or "")
                named.add(name)
        for item in busy_series or []:
            labels = self._fleet_labels(item)
            name = str(labels.get("name") or "")
            if not name:
                raise ValueError("a github_runner_org_busy series carries no name label")
            row = rows.setdefault(
                name, {"name": name, "os": "", "labels": "", "status": "", "busy": False})
            for column in ("os", "labels"):
                if labels.get(column):
                    row[column] = str(labels[column])
            if labels.get("busy") == "true" and self._fleet_value(item) == 1:
                row["busy"] = True
            if self._fleet_value(item) == 1 and not row["status"] and labels.get("status"):
                row["status"] = str(labels["status"])
        notes = []
        for name in sorted(rows):
            row = rows[name]
            if name not in named and row["status"]:
                notes.append(
                    f"runner {name} is missing from github_runner_org_status; "
                    "its status comes from github_runner_org_busy")
            if not row["status"]:
                row["status"] = "unknown"
                notes.append(f"no series of runner {name} says a status; it reads as unknown")
        ordered = [rows[name] for name in sorted(rows)]
        totals = {
            "online": sum(1 for row in ordered if row["status"] == "online"),
            "offline": sum(1 for row in ordered if row["status"] == "offline"),
            "busy": sum(1 for row in ordered if row["busy"]),
            "idle": sum(1 for row in ordered if not row["busy"]),
        }
        return ordered, totals, notes

    def get_fleet_runners_json(self):
        """The /api/fleet/runners document: one row per self-hosted runner
        (name, os, org labels string, online/offline status, busy) sorted by
        name, plus the online/offline/busy/idle totals."""
        now = datetime.now(timezone.utc)
        results, errors = self._fleet_queries(self.FLEET_RUNNERS_QUERIES)
        runners, totals, notes = [], None, []
        if errors:
            notes = self._fleet_error_notes(errors)
        else:
            try:
                runners, totals, notes = self._fleet_runner_rows(results["status"], results["busy"])
            except ValueError as error:
                notes = self._fleet_error_notes(
                    [str(error)], reason="an answer Prometheus returned was not the shape the pinned "
                                         "queries are documented to answer")
        return {
            "runners": runners,
            "totals": totals,
            "about": [self._fleet_about(
                "every self-hosted GitHub runner the org-runner exporter reports "
                "(github_runner_org_status and github_runner_org_busy)",
                notes, now)],
            "notes": notes,
        }

    # -- fleet hosts --------------------------------------------------------

    def _fleet_host_rows(self, results):
        """One row per node-exporter instance, its metrics joined here in
        Python. up{job=~"node-exporter.*"} names the fleet (the instance
        label is the friendly host name); every other query fills a field of
        that row, and a metric the query did not answer for a host stays
        null -- a host with no metrics reads as missing, not as zero. Disks
        are the / and /disk1 mounts the runner health dashboard watches;
        services are every osac_service_active series of the instance,
        keyed by the full systemd unit name."""
        hosts = {}
        for item in results["up"] or []:
            labels = self._fleet_labels(item)
            name = str(labels.get("instance") or "")
            if not name:
                raise ValueError("an up series carries no instance label; a host nobody can name"
                                 " is not a host to skip")
            hosts[name] = {
                "host": name,
                "role": str(labels.get("role") or ""),
                "up": self._fleet_value(item) == 1,
                "cpu_busy_pct": None,
                "mem_used_pct": None,
                "load1": None,
                "uptime_s": None,
                "disks": [],
                "services": {},
            }

        def by_instance(series):
            """{instance: value}. A duplicate instance in one query breaks
            the one-series-per-instance contract the pinned metric queries
            carry; naming it beats a silent last pick, which would read whichever
            series happened to answer last. An instance label that is missing
            is the same break, not a fact to skip."""
            values = {}
            for item in series or []:
                name = str(self._fleet_labels(item).get("instance") or "")
                if not name:
                    raise ValueError("a host metric series carries no instance label")
                if name in values:
                    raise ValueError(f"the query answered {len(series)} series and two of them"
                                     f" name the instance {name!r}; the pinned metrics answer one")
                values[name] = self._fleet_value(item)
            return values

        cpu = by_instance(results["cpu"])
        available = by_instance(results["mem_available"])
        total = by_instance(results["mem_total"])
        load1 = by_instance(results["load1"])
        boot = by_instance(results["boot"])

        filesystems = {}
        for key in ("fs_avail", "fs_size"):
            for item in results[key] or []:
                labels = self._fleet_labels(item)
                name = str(labels.get("instance") or "")
                mountpoint = str(labels.get("mountpoint") or "")
                if not name or not mountpoint:
                    raise ValueError(f"a {key} series carries no instance or mountpoint label"
                                     f" (instance={name!r}, mountpoint={mountpoint!r})")
                mount = filesystems.setdefault((name, mountpoint), {})
                if key in mount:
                    raise ValueError(f"the {key} query named the mount {name}:{mountpoint} twice;"
                                     " one series per mount is the contract")
                mount[key] = self._fleet_value(item)
        services = {}
        for item in results["services"] or []:
            labels = self._fleet_labels(item)
            name = str(labels.get("instance") or "")
            unit = str(labels.get("unit") or "")
            if not name or not unit:
                raise ValueError(f"a osac_service_active series carries no instance or unit label"
                                 f" (instance={name!r}, unit={unit!r})")
            host_services = services.setdefault(name, {})
            if unit in host_services:
                raise ValueError(f"the osac_service_active query named the unit {name}:{unit} twice;"
                                 " one series per unit is the contract")
            host_services[unit] = self._fleet_value(item) == 1

        now = time.time()
        for name, row in hosts.items():
            if cpu.get(name) is not None:
                row["cpu_busy_pct"] = round(cpu[name], 1)
            if (available.get(name) is not None and total.get(name) is not None and total[name] > 0):
                row["mem_used_pct"] = round((1 - available[name] / total[name]) * 100, 1)
            if load1.get(name) is not None:
                row["load1"] = round(load1[name], 2)
            if boot.get(name) is not None and boot[name] > 0:
                row["uptime_s"] = max(0, int(now - boot[name]))
            for _, mountpoint in sorted(pair for pair in filesystems if pair[0] == name):
                entry = filesystems[(name, mountpoint)]
                avail, size = entry.get("fs_avail"), entry.get("fs_size")
                row["disks"].append({
                    "mountpoint": mountpoint,
                    "used_pct": round((1 - avail / size) * 100, 1)
                    if avail is not None and size else None,
                    "free_gb": round(avail / (1 << 30), 1) if avail is not None else None,
                })
            row["services"] = dict(sorted(services.get(name, {}).items()))
        return [hosts[name] for name in sorted(hosts)]

    def get_fleet_hosts_json(self):
        """The /api/fleet/hosts document: one row per machine the central
        Prometheus scrapes with node-exporter -- up state, CPU, memory,
        load, uptime, the / and /disk1 disks and the systemd services the CI
        depends on -- sorted by host name."""
        now = datetime.now(timezone.utc)
        results, errors = self._fleet_queries(self.FLEET_HOSTS_QUERIES)
        notes = []
        hosts = []
        if errors:
            notes = self._fleet_error_notes(errors)
        else:
            try:
                hosts = self._fleet_host_rows(results)
            except ValueError as error:
                notes = self._fleet_error_notes(
                    [str(error)], reason="an answer Prometheus returned was not the shape the pinned "
                                         "queries are documented to answer")
        return {
            "hosts": hosts,
            "about": [self._fleet_about(
                "every machine the central Prometheus scrapes with node-exporter "
                "(the friendly instance label is the host name)",
                notes, now)],
            "notes": notes,
        }

    # -- fleet queue --------------------------------------------------------

    def _fleet_by_repo(self, series):
        """{repo: count} of a per-repo gauge, sorted by repository name. A
        series that carries no repo label is not a per-repo fact to skip:
        the identity label of the pinned metric is gone, so the caller
        hears an answer that is not the documented shape."""
        counts = {}
        for item in series or []:
            labels = self._fleet_labels(item)
            repo = str(labels.get("repo") or "")
            if not repo:
                raise ValueError("a per-repo series carries no repo label")
            counts[repo] = self._fleet_int(self._fleet_value(item))
        return dict(sorted(counts.items()))

    def get_fleet_queue_json(self):
        """The /api/fleet/queue document: the workflow queue's depth
        org-wide and per repository, both GitHub API rate limits, and the
        runner totals -- the same runner fetch /api/fleet/runners makes,
        through the same helper and cache. The zombie counts are published
        beside the queued ones because queued already excludes them: an
        answer that says 0 while GitHub's own lists count 18 stuck runs
        reads as stale or broken unless it names what it subtracted."""
        now = datetime.now(timezone.utc)
        results, errors = self._fleet_queries(self.FLEET_QUEUE_QUERIES)
        document = {
            "queued_org": None,
            "in_progress_org": None,
            "zombie_org": None,
            "queued_by_repo": {},
            "in_progress_by_repo": {},
            "zombie_by_repo": {},
            "rate_limit": {"actions_api_remaining": None, "runner_api_remaining": None},
            "runners": {"online": None, "busy": None},
        }
        notes = []
        if errors:
            notes = self._fleet_error_notes(errors)
        else:
            queries = dict(self.FLEET_QUEUE_QUERIES)
            try:
                answer = {
                    "queued_org": self._fleet_int(
                        self._fleet_scalar(results["queued_org"], queries["queued_org"])),
                    "in_progress_org": self._fleet_int(
                        self._fleet_scalar(results["in_progress_org"], queries["in_progress_org"])),
                    "zombie_org": self._fleet_int(
                        self._fleet_scalar(results["zombie_org"], queries["zombie_org"])),
                    "queued_by_repo": self._fleet_by_repo(results["queued"]),
                    "in_progress_by_repo": self._fleet_by_repo(results["in_progress"]),
                    "zombie_by_repo": self._fleet_by_repo(results["zombie"]),
                    "rate_limit": {"actions_api_remaining": self._fleet_int(
                        self._fleet_scalar(results["actions_rate"], queries["actions_rate"])),
                        "runner_api_remaining": self._fleet_int(
                            self._fleet_scalar(results["runner_rate"], queries["runner_rate"]))},
                }
                # The runner fetch the runners document makes; its notes ride
                # along, and its scalar totals close the document.
                _, totals, notes = self._fleet_runner_rows(results["status"], results["busy"])
                answer["runners"] = {"online": totals["online"], "busy": totals["busy"]}
                document.update(answer)
            except ValueError as error:
                notes = self._fleet_error_notes(
                    [str(error)], reason="an answer Prometheus returned was not the shape the pinned "
                                         "queries are documented to answer")
        document["about"] = [self._fleet_about(
            "the workflow queue org-wide and per repository (queued already excludes the zombie runs, "
            "published beside it: queued runs older than the zombie grace that GitHub never created "
            "jobs for, stuck forever and still counted by GitHub's own status=queued total), the "
            "GitHub API rate limits and the runner fleet's online/busy totals",
            notes, now)]
        document["notes"] = notes
        return document

    # --- fleet (end) ---------------------------------------------------------


# ---------------------------------------------------------------------------
# Custom HTTP handler: /metrics + /api/jobs
# ---------------------------------------------------------------------------
class ExporterHandler(BaseHTTPRequestHandler):
    exporter = None  # set after instantiation

    def do_GET(self):
        parsed = urlparse(self.path)

        if parsed.path == "/metrics":
            output = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(output)

        elif parsed.path == "/api/jobs":
            params = parse_qs(parsed.query)
            jobs = self.exporter.get_jobs_json(params)
            payload = json.dumps(jobs, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/counts":
            params = parse_qs(parsed.query)
            # Override limit to max so we count all matching jobs
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            # Always include active runs in counts so in-progress/queued
            # periodic jobs are reflected in the totals
            params["active"] = ["true"]
            counts = self.exporter.get_counts_json(params)
            payload = json.dumps(counts, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/presubmit-infra-failures":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            breakdown = self.exporter.get_presubmit_infra_failures_json(params)
            payload = json.dumps(breakdown, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/pr-merge-time":
            params = parse_qs(parsed.query)
            merge_time = self.exporter.get_pr_merge_time_json(params)
            payload = json.dumps(merge_time, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/merge-queue-metrics":
            params = parse_qs(parsed.query)
            data = self.exporter.get_merge_queue_metrics_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/workflows":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            workflows = self.exporter.get_workflows_json(params)
            payload = json.dumps(workflows, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/failed-steps":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            steps = self.exporter.get_failed_steps_json(params)
            payload = json.dumps(steps, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/counts-by-workflow":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            counts = self.exporter.get_counts_by_workflow_json(params)
            payload = json.dumps(counts, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/jobs-per-pr":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            data = self.exporter.get_jobs_per_pr_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/flake-rate":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            data = self.exporter.get_flake_rate_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/mttr":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            data = self.exporter.get_mttr_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/avg-duration-by-type":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            data = self.exporter.get_avg_duration_by_type_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/avg-step-duration":
            params = parse_qs(parsed.query)
            params["limit"] = [str(JOBS_HISTORY_MAX_COUNT)]
            data = self.exporter.get_avg_step_duration_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/active":
            with self.exporter._lock:
                active = list(self.exporter.active_runs)
            payload = json.dumps(active, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/categories":
            categories = list(WorkflowExporter.WORKFLOW_CATEGORIES.keys())
            payload = json.dumps(categories, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/ci-observe/failed-tests":
            # GET /api/ci-observe/failed-tests?capture_id=<id>: 200 with the
            # JUnit file's failed tests, or 502 when they cannot be read. The
            # reason is the status line's text, which is what Grafana shows
            # on the panel, and the JSON body; the evidence module logged it.
            params = parse_qs(parsed.query)
            try:
                data = self.exporter.get_ci_observe_failed_tests_json(params)
            except EvidenceError as error:
                payload = json.dumps({"error": str(error), "capture_id": (params.get("capture_id") or [""])[0]})
                reason = re.sub(r"[^\x20-\x7e]", "?", str(error))[:400]
                self.send_response(502, reason)
                self.send_header("Content-Type", "application/json")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(payload.encode())
                return
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/ci-observe/run":
            params = parse_qs(parsed.query)
            # Always 200 with a document that says what is missing: a
            # malformed capture id or an unknown run is a data gap the
            # dashboard must show, not an error it would hide. It reads the
            # job history only; the failed tests have their own endpoint.
            data = self.exporter.get_ci_observe_run_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # -- ci-observe trends (begin) --
        elif parsed.path == "/api/ci-observe/trends":
            params = parse_qs(parsed.query)
            # Reads trends.db read-only. An empty rollup, or one that was
            # never written, is 200 with a note, so the dashboard shows
            # "no per-test data yet" rather than a query error.
            data = self.exporter.get_ci_observe_trends_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # -- ci-observe trends (end) --

        # GET /api/ci-observe/runs?days=<n>&limit=<n>&before=<run id>&run=<run id>
        # E2E runs + capture verdict (ci_observe_runs.py). Always 200: a
        # registry with no complete answer is a data gap the table must show
        # as "unknown", not an error the dashboard would render as an empty
        # panel.
        elif parsed.path == "/api/ci-observe/runs":
            # keep_blank_values: an explicit run= with an empty Find box must
            # read as "no rows", not disappear and return the whole window.
            params = parse_qs(parsed.query, keep_blank_values=True)
            data = self.exporter.get_ci_observe_runs_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # GET /api/ci-observe/capture?capture_id=<id>
        # One capture document for the Capture dashboard: the session trace
        # fetched by id and classified, with the coverage invariant. Tempo is
        # read once here; the document is cached and single-flighted.
        elif parsed.path == "/api/ci-observe/capture":
            params = parse_qs(parsed.query)
            data = self.exporter._capture_view.get_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # GET /api/ci-observe/captures?days=<n>&limit=<n>&capture_id=&run_id=&suite=
        # The registry rows, read from SQLite only. Never queries Prometheus,
        # Loki or Tempo: the 60-second poller already did.
        elif parsed.path == "/api/ci-observe/captures":
            # keep_blank_values: an explicit but empty capture_id/run_id/suite
            # lookup answers "no rows" instead of listing every capture.
            params = parse_qs(parsed.query, keep_blank_values=True)
            data = self.exporter.get_ci_observe_captures_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # GET /api/ci-observe/cohorts?days=<n>&limit=<n>
        # Exact cohorts over the six identity fields; rows without a complete
        # identity are listed separately as ungrouped.
        elif parsed.path == "/api/ci-observe/cohorts":
            params = parse_qs(parsed.query)
            data = self.exporter.get_ci_observe_cohorts_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # --- ci-observe trends compare: begin (single additive block) ------
        # GET /api/ci-observe/trends/compare?base=<sha>&head=<sha>&days=<n>
        # Read-only over trends.db, like /api/ci-observe/trends above.
        elif parsed.path == "/api/ci-observe/trends/compare":
            params = parse_qs(parsed.query)
            data = self.exporter.get_ci_observe_trends_compare_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- ci-observe trends compare: end --------------------------------

        # --- ci-observe history: begin (single additive block) -------------
        # GET /api/ci-observe/history?kind=test|job&name=<id>&days=<n>
        # One unit over one window. Always 200: a missing rollup, an unknown
        # unit or an empty window is a note, so the page shows why instead of
        # an empty panel. Read-only over trends.db and workflow-exporter.db.
        elif parsed.path == "/api/ci-observe/history":
            params = parse_qs(parsed.query, keep_blank_values=True)
            data = self.exporter.get_ci_observe_history_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # GET /api/ci-observe/quarantine?min_runs=<n>&quiet_days=<n>
        # Each entry of the quarantine list with its stored runs: pass rate over 7, 14 and 30 days, the last
        # failure and a verdict (ready to leave the list, failing, too few runs, no data, not tracked).
        elif parsed.path == "/api/ci-observe/quarantine":
            params = parse_qs(parsed.query, keep_blank_values=True)
            data = self.exporter.get_ci_observe_quarantine_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        # GET /api/ci-observe/jobs?days=<n>&q=<text>&repo=<repo>&limit=<n>
        # The job-name picker: a bounded list, read from SQLite only.
        elif parsed.path == "/api/ci-observe/jobs":
            params = parse_qs(parsed.query, keep_blank_values=True)
            data = self.exporter.get_ci_observe_jobs_json(params)
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- ci-observe history: end ---------------------------------------
        # --- ci-observe insights: begin ------------------------------------
        # GET /api/ci-observe/coverage: the verified coverage watermarks and
        # the pending/terminal items behind them. Always 200: a ledger that
        # has not been written yet is unverified, never a fresh timestamp.
        elif parsed.path == "/api/ci-observe/coverage":
            data = self.exporter.get_ci_observe_coverage_json()
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # GET /api/ci-observe/{health,time,failures,tests,test,waits}. Always
        # 200: a store that is not written yet is a note in the document.
        elif parsed.path in WorkflowExporter.CI_OBSERVE_INSIGHT_PATHS:
            params = parse_qs(parsed.query, keep_blank_values=True)
            kind = WorkflowExporter.CI_OBSERVE_INSIGHT_PATHS[parsed.path]
            # A filter the stores cannot answer as asked is refused, never
            # answered for another window or population (FilterRefused).
            try:
                data, status = self.exporter.get_ci_observe_insights_json(kind, params), 200
            except FilterRefused as error:
                data, status = {"error": str(error)}, 400
            payload = json.dumps(data, default=str)
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- ci-observe insights: end --------------------------------------
        # --- ci-observe pull requests: begin (single additive block) --------
        # GET /api/ci-observe/prs?number=<n>&repo=<name>  one PR's life and
        #                                                 its queue attempts
        # GET /api/ci-observe/prs?days=<n>                recent PRs + stage
        #                                                 funnel
        # Read-only over prs.db, which the one-shot backfill in
        # ci_observe_prs.py writes. This handler never calls GitHub and the
        # 90-second collect() loop never reads or writes this data. The DB
        # path is derived from DB_FILE at request time (tests patch it); a
        # missing file returns an empty document that says the backfill has
        # not run, never an error the dashboard would hide.
        elif parsed.path == "/api/ci-observe/prs":
            import ci_observe_prs

            prs_db_file = os.path.join(os.path.dirname(DB_FILE), "prs.db")
            # A window or population the store cannot answer is refused with
            # a 400 naming why (FilterRefused), exactly as the insights
            # endpoints are: a clamped or emptied document would pass for
            # the one that was asked for.
            try:
                data = ci_observe_prs.CIObservePRs(db_file=prs_db_file, api=self.exporter).get_json(
                    parse_qs(parsed.query)
                )
            except FilterRefused as error:
                data, status = {"error": str(error)}, 400
                payload = json.dumps(data, default=str)
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(payload.encode())
                return
            # A queue attempt and an E2E run store no capture id. The run id
            # does appear on every captured span, so the registry turns it
            # into the capture id the run page needs -- SQLite, no Tempo.
            # The journal and the run list stay store-only when the registry
            # cannot answer: an empty link is honest, a guessed one is not.
            registry = getattr(self.exporter, "_runs", None)
            captures = {}
            registry_error = ""
            if data.get("mode") == "pr" and registry is not None:
                try:
                    captures = registry.capture_ids_by_run()
                except (OSError, ValueError, sqlite3.Error) as error:
                    # A registry read failure is not "no captures": an empty
                    # link is honest, but the page must say the registry
                    # could not be read instead of letting every run read
                    # as unrecorded.
                    captures = {}
                    registry_error = f"the capture registry could not be read: {error}"
                    logger.error("The capture registry read of the prs page failed: %s", error)
            if registry_error:
                data.setdefault("notes", []).append(registry_error)
            if data.get("mode") == "pr" and captures:
                for attempt in data.get("attempts") or []:
                    capture_ids = []
                    for run_id in attempt.get("run_ids") or [attempt.get("run_id")]:
                        for capture_id in captures.get(str(run_id), []):
                            if capture_id not in capture_ids:
                                capture_ids.append(capture_id)
                    if capture_ids:
                        attempt["capture_ids"] = capture_ids
                        attempt["capture_url"] = (
                            "/d/ci-observe-runs/ci-observe-e28094-e2e-run"
                            f"?var-capture_id={capture_ids[0]}"
                        )
            if data.get("mode") == "pr":
                now = datetime.now(timezone.utc)
                for run in data.get("runs") or []:
                    # One pull-request-flow run holds one capture per suite,
                    # and a rerun adds an attempt. The row names both, so the
                    # link can only point at its own capture.
                    capture_ids = []
                    for capture_id in captures.get(str(run.get("run_id")), []):
                        parsed = registry.parse_capture_id(capture_id) if registry is not None else None
                        if (
                            parsed
                            and parsed["run_attempt"] == str(run.get("run_attempt") or 1)
                            # A legacy capture names no suite: it belongs to
                            # the whole run, so every suite row can use it.
                            and parsed["suite"] in ("", run.get("suite_key"))
                        ):
                            capture_ids.append(capture_id)
                    if capture_ids:
                        run["capture_id"] = capture_ids[0]
                    if registry is None:
                        state, reason = "unknown", "the capture registry is not available"
                    else:
                        state, reason = registry.verdict({**run, "capture_ids": capture_ids}, now)
                    run["recorded"] = {
                        "capture": "yes",
                        "not collected": "no",
                    }.get(state, "unknown")
                    run["recorded_reason"] = reason
                    # A recorded run opens the run page with its capture id.
                    # An unrecorded run has no capture to open it with, so
                    # the GitHub link is its entry point.
                    if run.get("capture_id"):
                        query = f"?orgId=1&var-capture_id={urllib.parse.quote(run['capture_id'], safe='')}"
                        if run.get("started_at_ms") and run.get("done_at_ms"):
                            query += f"&from={run['started_at_ms']}&to={run['done_at_ms']}"
                        run["run_url"] = "/d/ci-observe-runs/ci-observe-e28094-e2e-run" + query
                    # One link for the Run column: the run page when there is
                    # a capture, GitHub otherwise.
                    run["run_link"] = run.get("run_url") or run.get("url") or ""
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- ci-observe pull requests: end ---------------------------------
        # --- ci-observe alert history (begin) ------------------------------
        # GET /api/ci-observe/alerts-history?days=<n>&end=<date|time>
        # One row per recorded alert episode overlapping the window, plus
        # the episode counts per alertname and, in the notes, the recorder's
        # health. Always 200: a recorder that has never written an episode,
        # or whose last poll is old, is a loud note -- an empty table must
        # never read as "no alerts fired". Read-only over trends.db's
        # alerts_history table (see the alert history block in
        # WorkflowExporter).
        elif parsed.path == "/api/ci-observe/alerts-history":
            params = parse_qs(parsed.query, keep_blank_values=True)
            try:
                data = self.exporter.get_ci_observe_alerts_history_json(params)
            except FilterRefused as error:
                self.send_response(400)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"error": str(error)}).encode())
                return
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- ci-observe alert history (end) --------------------------------
        # --- fleet (begin): single additive block ---------------------------
        # GET /api/fleet/runners | /api/fleet/hosts | /api/fleet/queue
        # The CI Fleet questions (runners, machines, queue), read from the
        # central Prometheus -- the same queries the CI Fleet dashboards
        # make. Always 200 with the full shape: a Prometheus that cannot be
        # read degrades the way a down Tempo degrades the capture route --
        # empty rows, null numbers, the reason in the notes -- never a bare
        # 500. See the fleet block in WorkflowExporter.
        elif parsed.path == "/api/fleet/runners":
            data = self.exporter.get_fleet_runners_json()
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/fleet/hosts":
            data = self.exporter.get_fleet_hosts_json()
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())

        elif parsed.path == "/api/fleet/queue":
            data = self.exporter.get_fleet_queue_json()
            payload = json.dumps(data, default=str)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(payload.encode())
        # --- fleet (end) ------------------------------------------------------
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, format, *args):
        logger.debug("HTTP %s", self.path)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    if not github_credentials.token(TOKEN):
        logger.error("no GitHub credential: configure the monitoring app or set PRIVATE_GITHUB_TOKEN")
        sys.exit(1)

    exporter = WorkflowExporter()

    # One-off backfill mode: run to completion and exit, instead of serving
    # HTTP and polling forever. Intended for manual invocation (e.g. a
    # throwaway `podman run` against the same DB volume) with a dedicated
    # token, not as part of the long-running service.
    backfill_days = os.getenv("BACKFILL_DAYS")
    if backfill_days:
        exporter.backfill(int(backfill_days))
        return

    ExporterHandler.exporter = exporter

    logger.info("Starting workflow exporter on port %d (poll every %ds)", PORT, POLL_INTERVAL)

    server = ThreadingHTTPServer((BIND_ADDRESS, PORT), ExporterHandler)
    # Otherwise a client request still in flight when the process is asked
    # to exit would keep it alive -- this is a long-running daemon, not a
    # service with a graceful-drain shutdown path.
    server.daemon_threads = True
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    # The capture registry polls Prometheus, Loki and the info metric every
    # 60 seconds. Started before the job history load so the first /runs
    # request has an answer as soon as possible; until then every run is
    # `unknown`, never `not collected`.
    exporter.start_capture_poll()

    # Load recent job history so the table isn't empty on startup.
    # HTTP server is already running so /metrics and /api/jobs are available
    # (they'll return empty data until this finishes).
    logger.info("Loading recent job history...")
    # A failed initial load must not kill the service before the polling
    # loop can retry it: the reconcile and the gap check recover what a
    # failed startup load missed, and the store-freshness alert fires
    # while it keeps failing.
    try:
        exporter.initial_load()
    except Exception:
        logger.exception("Initial history load failed; the polling loop retries and the"
                         " reconciliation covers the gap")

    while True:
        try:
            exporter.collect()
        except Exception:
            logger.exception("Collection error")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
