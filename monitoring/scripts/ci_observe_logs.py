"""Index the failed runs' artifact logs into Loki, and every run's error
signatures into trends.db.

The artifact bundles (osac-logs-[<suite>-]full-install-<run id>) hold the
only error text an install or infrastructure failure leaves behind: the
gather script writes pod logs, AAP job outputs, events and a
failure-summary.txt into them, and nobody read them. The bundles live for
30 days on GitHub (see ci_observe_run_evidence.find_artifacts for the two
places). This job reads them and answers two different questions:

"What failed in this run?" -- Loki holds the failed runs' error lines and
their failure-summary context, queryable per run, outliving the artifacts.
Stream labels stay few, because Loki keeps one index entry and one chunk
per label set:
    source="artifact"      these lines came from a bundle, not the live
                           capture (the live lane pushes without it)
    repo, suite            the run's repository and suite (vmaas, caas or
                           bmaas, from the artifact name)
    kind                   "error" for an error line, "summary" for the
                           gather script's failure-summary context
    bucket                 the UTC day of the line's stamp: Loki refuses
                           an entry more than max_chunk_age/2 (84 h here)
                           behind its stream's newest one, so without the
                           bucket one stream per (repo, suite, kind)
                           would lose every run of a backfill older than
                           that; with it a stream's entries are at most a
                           day apart, and thirty buckets a month per
                           (repo, suite, kind) stay bounded
Every line also carries structured metadata, which LogQL filters on after
the selector without an index entry per value:
    run_id, attempt        the run the bundle belongs to
    signature              only on error lines: the message with its
                           instance-specific parts and log prefixes
                           replaced (ci_observe_phases.message_signature),
                           so the same error in two runs counts as one
so the lines of one run are {source="artifact"} | run_id="<id>". (Before
2026-11-22 run_id, attempt and signature were stream labels: one stream
per run and signature, tens of thousands a week. A label filter after the
selector matches both kinds of line.) Lines are stored verbatim, without a
file label. A line's own RFC 3339 timestamp is kept when it falls inside
the run (an hour of slack each side, never in the future); any other line
is stamped with the run's end, so a query over the run's time range finds
all of its lines and Loki never refuses a stamp as too old or too new.

"What makes failed runs different from passing ones?" -- trends.db (the
ci-observe store) holds one row per (run, signature): how often each
signature occurred, in failed and in passing runs alike. Passing runs
contribute table rows only, no Loki lines: a signature that appears in
both answers nothing, and only the comparison can tell a cause from the
ambient noise every cluster logs (informer timeouts, libvirt races).
Gatherer boilerplate (oc logs --previous on a pod that never restarted,
the tolerations every pod describe prints) is not indexed at all: failed
runs are gathered fully and passing runs are not, so those lines would
score as a perfect failure discriminator while saying nothing about any
run. What is filtered is counted, per run in artifact_logs and in the
pass summary.

A failed run also gets its root-cause fingerprint (rc_fingerprint.py),
from one source: its failed suite-leg job's own GitHub log, the failing
step's error annotations and the lines just before them. Each pass reads
the logs of at most RC_STEPLOG_RUNS_PER_PASS failed runs that hold no
fingerprint of the current scheme, newest first, after the bundle work and
off the same budget, whose reserve floor stops it like it stops the bundle
lookups. A fetch GitHub refuses leaves the run for the next pass; a log the
read bound cut, a job listing with no failed leg job, a log with no error
annotation or a failing step that said nothing beyond GitHub's exit
message is recorded in rc_lane_markers with that reason, so the pages can
say why the run holds no id, and an id is never written without its
evidence. The bundles are not read for it: they are the cluster's view,
context beside an id. Writing a run's id records every id an earlier
scheme gave it in rc_aliases; --refingerprint reads the window's failed
runs unbounded, markers or not, after a scheme change.

Population: the in-scope suites (ci_observe_phases.SUITE_WORKFLOWS), every
trigger, the latest attempt of each run. Failed runs are indexed fully;
passing runs contribute their signatures.

State lives in trends.db:
    artifact_logs          per (run, suite), with the attempt it read:
                          "indexed"; "missing" (no bundle in either place
                          yet: a collect run can trail its source run by
                          minutes, so it is asked for again every pass for
                          MISSING_RETRY_HOURS after the run ended, then
                          recorded "unavailable"); "unavailable" (expired,
                          over the bound, not a zip, or never published:
                          the run's own fact, said once); "rejected" (Loki
                          refused the run's own lines: the run's fact, the
                          reason kept, the pass goes on). A newer attempt of
                          the run is read again.
    artifact_log_signatures per (run, suite, signature): occurrence count,
                          of the attempt the state names
    run_root_causes       the failed runs' root-cause fingerprints (see
                          rc_fingerprint.py), one row per run, suite and
                          attempt, with the evidence lines each class was
                          read from and the failing step's log URL. Rows of
                          scheme 1 (#962) stay as they are until this pass
                          or the sweep writes the run's current id.
    rc_aliases            every id a run held under an earlier scheme, and
                          the id its current row carries (reason
                          "rescheme"): an id quoted before a scheme change
                          still resolves.
    rc_lane_markers       why the lane could not sign a run's attempt (see
                          rc_fingerprint.LANE_OUTCOMES). A pass tries a
                          transient outcome again after
                          RC_LANE_MARKER_RETRY_HOURS and a final one never
                          (the same log says the same thing); the marker is
                          deleted when the lane signs the run.
    rollup_passes          the jobs "logs" and "root_causes": when each pass
                           last ran to its end, which the pages and
                           CiObserveHourlyStoreStale read. The root-cause
                           pass is written only when the job-log lane was
                           not refused, so a refused lane ages.
                           The bundle pass also records how many runs it
                           left for the next passes.

The lookups share one GitHub token and one hourly budget with the exporter's
polling, the run pages and the other rollups. A pass stops looking up when
it reaches --limit, when the budget falls to GITHUB_RESERVE, or when GitHub
says the budget is spent; what it read is recorded and the runs it left are
counted on the pages. A pass that read nothing it had to read is not a pass.

Usage:
    ci_observe_logs.py [--days N] [--limit N] [--force] [--dry-run]
                        [--failures-only] [--resign] [--refingerprint]

Exit status: 0 when the pass ran and every run's bundle was read; 1 when
GitHub or Loki refused the pass (it stops: the refusal is the same for
every following run, and the next hour retries) or when a run's bundle
could not be read or was rejected (the pass goes on; the failure must be
visible, never silent). The job-log lane refusing GitHub is the same
kind of visible failure: what the pass read and wrote stands, the exit
says the rest was left, and the next pass retries the lane. A
--refingerprint sweep that stopped early (the shared budget's floor)
also exits 1, to say it did not finish the window.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
import zipfile
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import requests

import ci_observe_phases as phases
import ci_observe_selection as selection
import github_credentials
import rc_fingerprint
from ci_observe_run_evidence import (
    SUITE_ARTIFACTS,
    EvidenceError,
    GitHubBudget,
    GitHubRateLimited,
    GitHubRefused,
    artifact_places,
    find_artifacts,
    rate_limit_refusal,
)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(), format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

ORG = os.getenv("GITHUB_ORG", "osac-project")
API_URL = os.getenv("API_URL", "https://api.github.com")
TOKEN = os.getenv("PRIVATE_GITHUB_TOKEN")
LOKI_URL = os.getenv("CI_OBSERVE_LOKI_URL", "http://127.0.0.1:3100").rstrip("/")
CACHE_DIR = os.getenv("CACHE_DIR", os.path.expanduser("~/.monitoring-server/data"))
EXPORTER_DB = os.path.join(CACHE_DIR, "workflow-exporter.db")
TRENDS_DB = os.path.join(CACHE_DIR, "trends.db")

# The same window as the trends job: past it the artifacts are gone.
ARTIFACT_RETENTION_DAYS = 30
# A bundle larger than this is refused, not truncated: a truncated log is a
# lie about what was collected. The largest observed bundle is 6 MB zipped.
MAX_BUNDLE_BYTES = 64 * 1024 * 1024
# Files above this are skipped and counted, not read: the cluster-state
# text dumps can dwarf the logs, and Loki lines are not the place for them.
MAX_FILE_BYTES = 2 * 1024 * 1024
# Loki refuses entries over 262144 bytes (its max entry size). A longer
# line is skipped and counted, never split: half a line says something its
# author never said.
MAX_LINE_BYTES = 262144
# One Loki push carries at most this many lines: keeps request bodies small
# enough for the LGTM defaults.
PUSH_BATCH_LINES = 500
# A line's own timestamp is kept only inside the run, with this slack each
# side: a stamp outside it (a skewed clock, a local time read as UTC, an
# old date quoted in a message) would put the line where no query over the
# run looks, or be refused by Loki as too new or too old.
LINE_TIME_SLACK = timedelta(hours=1)
# A bundle not found in either place is asked for again every pass for this
# long after the run ended (a collect run can trail its source run), then
# recorded unavailable: a bundle that never came is the run's own fact.
MISSING_RETRY_HOURS = 6
# What a pass leaves of the shared token's hourly GitHub API budget for the
# exporter's polling and the run pages; below it the pass stops looking up
# bundles and the next pass goes on (see ci_observe_run_evidence.GitHubBudget).
GITHUB_RESERVE = int(os.getenv("CI_OBSERVE_LOGS_GITHUB_RESERVE", "1000"))

# A GitHub edge can answer 429 or 5xx for a call that would succeed a moment
# later. The call is retried with the wait GitHub names, or with an
# exponential pause when it names none. After the last attempt the answer is
# returned as it is: the caller decides whether it is a refusal, a terminal
# missing log or a pending one. Network failures are retried the same way.
RETRY_PAUSES = (1, 2, 4, 8)
MAX_RETRY_AFTER = 120


def _at_reserve(budget):
    """Whether the shared budget is at or below the configured reserve."""
    remaining = getattr(budget, "remaining", None)
    reserve = getattr(budget, "reserve", None)
    return remaining is not None and reserve is not None and remaining <= reserve


def _retry_pause(response, attempt):
    """The wait before the next attempt: Retry-After, else backoff."""
    headers = getattr(response, "headers", None) or {}
    retry_after = str(headers.get("Retry-After") or "")
    if retry_after.isascii() and retry_after.isdigit():
        return min(int(retry_after), MAX_RETRY_AFTER)
    return RETRY_PAUSES[attempt]


def request_with_retries(method, url: str, **kwargs):
    """One HTTP request, retried on 429, 5xx and network failures.

    `observe` is an optional response callback (the shared GitHub budget);
    it sees every attempt. The last response is returned even when it is a
    refusal, so the caller keeps its own terminal-versus-pending decision.
    """
    observe = kwargs.pop("observe", None)
    budget = kwargs.pop("budget", None)
    request = getattr(requests, method.lower())
    for attempt in range(len(RETRY_PAUSES) + 1):
        if _at_reserve(budget):
            raise GitHubRateLimited(budget.describe())
        try:
            response = request(url, **kwargs)
        except requests.exceptions.RequestException:
            if attempt >= len(RETRY_PAUSES) or _at_reserve(budget):
                raise
            time.sleep(RETRY_PAUSES[attempt])
            continue
        if observe is not None:
            observe(response)
        if _at_reserve(budget):
            return response
        status = response.status_code
        if not (status == 429 or 500 <= status < 600) or attempt >= len(RETRY_PAUSES):
            return response
        pause = _retry_pause(response, attempt)
        close = getattr(response, "close", None)
        if close is not None:
            close()
        time.sleep(pause)
    raise AssertionError("unreachable")

# The job-log lane fetches the failed job's GitHub log for at most this many
# failed runs a pass, newest first: the backlog is worked off pass by pass,
# and the shared budget stays shared.
RC_STEPLOG_RUNS_PER_PASS = int(os.getenv("RC_STEPLOG_RUNS_PER_PASS", "30"))
# A transient outcome (rc_fingerprint.LANE_OUTCOMES: no cause named yet, no
# failed leg job listed, a log over the bound) holds the candidate back this
# long, so the newest inconclusive runs cannot eat every pass's slots.
RC_LANE_MARKER_RETRY_HOURS = 24
# The lane reads at most this much of one job's step log, streamed: the
# classes, the cache hits and the error annotations live in the steps'
# own lines, and an unbounded read would buffer a whole log to read its
# tail. A log cut at the bound says so, loudly.
RC_STEPLOG_MAX_BYTES = 2 * 1024 * 1024
# The job of the run whose log the lane reads: the run's own suite leg,
# named by its marker -- the full-install jobs are named after their leg
# (e2e-vmaas-full-install), and the Tests workflow's called leg jobs
# after their kind input (ci_observe_phases.IT_JOB_SUITES is the shared
# vocabulary). A merge-queue run holds three suites' jobs, and only the
# failed leg's log says why this suite failed.
SUITE_LEG_MARKERS = {
    "vmaas": "e2e-vmaas-full-install",
    "caas": "e2e-caas-full-install",
    "bmaas": "e2e-bmaas-full-install",
    **{suite: leg for leg, suite in phases.IT_JOB_SUITES.items()},
}

# Gatherer boilerplate the error patterns match but no run's health says
# anything about. The gather script reads failed runs fully and passing runs
# not at all, so these lines score 100 percent of failed and 0 percent of
# passing runs and outranked every real cause in the signature ranking (the
# INC-2026-11-install follow-up): `oc logs --previous` on a pod that never
# restarted answers BadRequest, and every `oc describe pod` prints the same
# two taint tolerations. They are dropped at index time and counted, never
# silently: the pass summary says how many lines were filtered.
OC_LOGS_PREVIOUS_RE = re.compile(
    r'^Error from server \(BadRequest\): previous terminated container "[^"]*" in pod "[^"]*" not found$')
TOLERATION_RE = re.compile(
    r'node\.kubernetes\.io/(?:unreachable|not-ready):NoExecute op=Exists for \d+s')
TOLERATIONS_HEADER_RE = re.compile(r'^Tolerations:\s*$')
# A line's message begins after these prefixes, stripped before the
# signature is computed: the gather's "N-" line number before an RFC 3339
# timestamp (bare or bracketed), Kubernetes' "I1121 12:00:00.000 1
# file.go:42]" log prefix, and a syslog-style "Nov 21 12:00:00.000" date.
# Applied in rounds, because a logger can stack them ("N-" then a
# timestamp then a k8s prefix); three rounds cover every observed shape.
STAMP_PREFIX_RE = re.compile(
    r"^\s*(?:\d+[-:])?"
    r"\[?\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?\]?\s*")
K8S_PREFIX_RE = re.compile(r"^\s*[IWEF]\d{4} \d{2}:\d{2}:\d{2}\.\d+ +\d+ [^\s]+:\d+\]\s*")
SYSLOG_PREFIX_RE = re.compile(r"^\s*[A-Z][a-z]{2} +\d{1,2} \d{2}:\d{2}:\d{2}(?:\.\d+)?\s*")
# A JSON log line's message field, when the line is one: the signature
# groups on what was said, not on the logger's envelope.
JSON_MESSAGE_RE = re.compile(r'"(?:msg|message)"\s*:\s*"([^"]*)"')
LINE_TIME_RE = re.compile(
    r"^\s*(?:\d+[-:])?"
    r"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)"
)
# A JSON log line's time field, for lines whose timestamp is not first.
JSON_TIME_RE = re.compile(r'"(?:time|timestamp)"\s*:\s*"(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}[^"]*)"')

# Bundle areas, in match order: the first pattern that fits the path wins.
KIND_PATTERNS = (
    (re.compile(r"(^|/)aap-jobs/"), "aap-jobs"),
    (re.compile(r"(^|/)failures/"), "test-failure"),
    (re.compile(r"events"), "events"),
    (re.compile(r"(^|/)namespaces/|(^|/)pods?[-/]|(^|/)pod-"), "pod"),
)
TEXT_SUFFIXES = (".log", ".txt", ".out", ".err")


def line_message(line):
    """The line with its log prefixes stripped and, for a JSON log line,
    its message field: what the signature is computed on, so the same
    error in two logs groups together however each logger prefixed it."""
    text = line
    for _ in range(3):
        stripped = SYSLOG_PREFIX_RE.sub(
            "", K8S_PREFIX_RE.sub("", STAMP_PREFIX_RE.sub("", text, count=1), count=1), count=1)
        if stripped == text:
            break
        text = stripped
    if text.lstrip().startswith("{"):
        match = JSON_MESSAGE_RE.search(text)
        if match:
            return match.group(1)
    return text.strip()


def parse_line_time(line, fallback, earliest=None, latest=None):
    """The line's own timestamp when it falls in [earliest, latest], else
    `fallback` (the run's end, itself held to `latest`): a stamp outside
    the run would put the line where no query over the run looks, or be
    refused by Loki. The fallback is clamped too, so a run whose stored
    end is ahead of the local clock cannot stamp lines into the future."""
    if latest is not None and fallback > latest:
        fallback = latest
    match = LINE_TIME_RE.match(line) or JSON_TIME_RE.search(line[:200])
    if not match:
        return fallback
    text = match.group(1).replace(" ", "T")
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return fallback
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    if (earliest is not None and moment < earliest) or (latest is not None and moment > latest):
        return fallback
    return moment


def is_error_line(line):
    stripped = line.strip()
    # The gather script's own markers: the summary file's header and its
    # per-file separators ("--- path ---", "PLAY RECAP"). They carry the
    # words the error patterns grep for, and they say nothing failed.
    if stripped.startswith("===") or stripped.startswith("---") or stripped == "PLAY RECAP":
        return False
    return bool(phases.ERROR_LINE_RE.search(line)) and not phases.NOT_ERROR_RE.search(line)


def is_gatherer_line(line):
    """Whether a line is gatherer boilerplate (see OC_LOGS_PREVIOUS_RE):
    text the act of gathering writes into every bundle it reads fully, not
    anything the run under test said. Such a line is not an error line, so
    it counts in neither the error lines nor the signatures; the reader is
    told how many were dropped (see read_bundle's counts)."""
    return bool(OC_LOGS_PREVIOUS_RE.match(line.strip()) or TOLERATION_RE.search(line)
                or TOLERATIONS_HEADER_RE.match(line.strip()))


def file_kind(path):
    for pattern, kind in KIND_PATTERNS:
        if pattern.search(path):
            return kind
    return "other"


def run_phase(run):
    """The failing step's phase, the vocabulary the pages already use (the
    first failed step in run order decides; see
    ci_observe_phases.failure_cause)."""
    return phases.failure_cause(run.get("conclusion"), run["failed_step"], None)["phase"] or "other"


def ensure_log_tables(conn):
    """Create and migrate this job's artifact-log tables on `conn`."""
    conn.execute(
        "CREATE TABLE IF NOT EXISTS artifact_logs ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, repo TEXT NOT NULL,"
        " state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '',"
        " files INTEGER NOT NULL DEFAULT 0, lines INTEGER NOT NULL DEFAULT 0,"
        " error_lines INTEGER NOT NULL DEFAULT 0, skipped_files INTEGER NOT NULL DEFAULT 0,"
        " skipped_lines INTEGER NOT NULL DEFAULT 0,"
        " ingested_at TEXT NOT NULL, attempt TEXT NOT NULL DEFAULT '', PRIMARY KEY (run_id, suite))"
    )
    columns = {row[1] for row in conn.execute("PRAGMA table_info(artifact_logs)")}
    if "skipped_lines" not in columns:
        conn.execute("ALTER TABLE artifact_logs ADD COLUMN skipped_lines INTEGER NOT NULL DEFAULT 0")
    if "gatherer_lines" not in columns:
        # Rows from before the gatherer filter count none: unknown, not zero,
        # but a plain count column cannot say so; the pass summary has said
        # how many it filtered since the filter landed.
        conn.execute("ALTER TABLE artifact_logs ADD COLUMN gatherer_lines INTEGER NOT NULL DEFAULT 0")
    if "attempt" not in columns:
        # Rows from before carry no attempt; they were read at the attempt
        # stored then, which is the first for nearly every run (see
        # stored_attempt).
        conn.execute("ALTER TABLE artifact_logs ADD COLUMN attempt TEXT NOT NULL DEFAULT ''")
    conn.execute(
        "CREATE TABLE IF NOT EXISTS artifact_log_signatures ("
        " run_id TEXT NOT NULL, suite TEXT NOT NULL, kind TEXT NOT NULL, signature TEXT NOT NULL,"
        " outcome TEXT NOT NULL, phase TEXT NOT NULL,"
        " lines INTEGER NOT NULL, PRIMARY KEY (run_id, suite, kind, signature))"
    )
    return conn


def open_state(db_path):
    """The trends DB with this job's tables (it is the ci-observe store:
    one place for what was read and what was not). The connection waits
    up to a minute for the write lock: the exporter's document reads and
    the other rollups share this file, and a locked-out write must wait
    its turn, not fail the pass (the DB runs in WAL mode, so readers do
    not block writers; the timeout covers the checkpoint moments)."""
    conn = sqlite3.connect(db_path, timeout=60)
    conn.row_factory = sqlite3.Row
    ensure_log_tables(conn)
    # The fingerprint tables every writer and reader opens on the same
    # store (see rc_fingerprint.ensure_tables). The DDL commits inside,
    # and this is the pass's open: no half-written pass state exists yet.
    rc_fingerprint.ensure_tables(conn)
    selection.ensure_table(conn)
    return conn


def stored_attempt(row):
    """The attempt a state row was read at: rows recorded before the attempt
    was kept read the first."""
    return (row["attempt"] if "attempt" in row.keys() else "") or "1"


def runs_in_window(days, now, failures_only):
    """The in-scope suite runs inside the window, newest first: [{run_id,
    repo, trigger, workflow, suite, conclusion, failed_step, attempt,
    created_at, finished_at, outcome}], one per (run, suite) at its latest
    attempt. A merge-queue run appears once per suite (it holds three
    bundles); every other run once for its own suite. A re-run leaves a
    suite row per attempt behind; only the latest attempt's is the run's
    result, and its bundle is the newest of that name. The trigger is the
    taxonomy word (pr, merge_queue, scheduled, manual) the artifact places
    route on, not the raw stored text ("merge queue (PR #2180)"): the
    stored text names the run, the taxonomy names where its artifact
    lives."""
    conn = sqlite3.connect(f"file:{EXPORTER_DB}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    since = (now - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    conclusion = "AND conclusion IN ('success', 'failure')"
    try:
        rows = conn.execute(
            "SELECT run_id, repo, workflow, event, trigger, failed_step, conclusion, created_at, updated_at,"
            f" run_attempt, timeline_json FROM jobs WHERE category = 'e2e' {conclusion}"
            " AND updated_at >= ? ORDER BY updated_at DESC", (since,)).fetchall()
    finally:
        conn.close()
    latest = {}
    for row in rows:
        suite = phases.suite_key(row["workflow"])
        if not suite:
            continue
        finished = phases.parse_time(row["updated_at"]) or now
        run = {
            "run_id": str(row["run_id"]), "repo": row["repo"],
            "trigger": phases.trigger_key(row["event"], row["workflow"]),
            "workflow": row["workflow"], "failed_step": row["failed_step"], "suite": suite,
            "conclusion": row["conclusion"], "outcome": "success" if row["conclusion"] == "success" else "failure",
            "attempt": str(row["run_attempt"] or 1),
            "created_at": phases.parse_time(row["created_at"]) or finished,
            "finished_at": finished,
            # The timeline the facts beside a root-cause id are read from
            # (see rc_fingerprint.run_facts): kept as stored, including
            # None for a row from before the column existed.
            "timeline_json": row["timeline_json"],
        }
        key = (run["run_id"], suite)
        held = latest.get(key)
        if held is None or (int(run["attempt"]), run["finished_at"]) > (int(held["attempt"]), held["finished_at"]):
            latest[key] = run
    # --failures-only keeps the failed results after the latest attempt is
    # picked: filtering in the SQL would make a run whose re-run passed
    # look like its attempt-1 failure, and its newest bundle would be
    # recorded under that old attempt.
    picked = sorted(latest.values(), key=lambda run: run["finished_at"], reverse=True)
    if failures_only:
        return [run for run in picked if run["conclusion"] == "failure"]
    return picked


def github_headers():
    """Built for each listing and download: a pass can outlive an app token."""
    return {"Authorization": f"Bearer {github_credentials.token(TOKEN)}", "Accept": "application/vnd.github+json"}


def list_bundle(run, headers, budget=None):
    """The run's own-suite bundle: {suite, artifact, label, private}, or
    None when neither place has it. GitHub refusing raises (a spent budget
    as GitHubRateLimited). `budget` reads what is left off every answer."""
    name = SUITE_ARTIFACTS[run["suite"]].format(run_id=run["run_id"])
    observe = budget.observe if budget is not None else (lambda response: response)
    found = find_artifacts(
        lambda url: observe(requests.get(url, headers=headers, timeout=60)),
        run["trigger"], run["repo"], run["run_id"], [name], org=ORG, api_url=API_URL)
    for artifact_name, artifact, label, private in found:
        if artifact_name == name:
            return {"suite": run["suite"], "artifact": artifact, "label": label, "private": private}
    return None


def download_bundle(artifact, headers, budget=None):
    """The bundle as a zip, or (None, reason) for the run's own facts
    (expired, over the bound, not a zip). GitHub refusing raises (a spent
    budget as GitHubRateLimited)."""
    if artifact.get("expired"):
        return None, f"the artifact expired on {artifact.get('expires_at') or 'an unknown date'}"
    size = artifact.get("size_in_bytes") or 0
    if size > MAX_BUNDLE_BYTES:
        return None, f"the artifact is {size} bytes, over the {MAX_BUNDLE_BYTES}-byte bound"
    url = artifact.get("archive_download_url") or ""
    try:
        response = requests.get(url, headers=headers, timeout=300)
    except requests.exceptions.RequestException as error:
        raise GitHubRefused(f"downloading the artifact failed: {error}") from None
    if budget is not None:
        budget.observe(response)
    limited = rate_limit_refusal(response, "GitHub", "the artifact download")
    if limited is not None:
        raise limited
    if not response.ok:
        raise GitHubRefused(f"the artifact download answered HTTP {response.status_code}")
    try:
        return zipfile.ZipFile(io.BytesIO(response.content)), ""
    except zipfile.BadZipFile:
        return None, "the artifact is not a zip archive"


def read_bundle(archive, run, now=None):
    """(streams, signatures, counts) of one bundle:
    streams -- {labels tuple: [(ns, line, metadata)]} of the lines to push
        to Loki (failed runs only: every error line, and the failure
        summary's context lines); the labels are few (see the module
        docstring), the run and the signature ride as structured metadata
    signatures -- [(signature, kind, lines)] for the presence table, the
        same for failed and passing runs; the file each line came from
        rides beside them
    counts -- files, error_lines, skipped_files, lines
    A file over MAX_FILE_BYTES is skipped and counted, never truncated."""
    now = now or datetime.now(timezone.utc)
    streams = {}
    signatures = {}
    counts = {"files": 0, "lines": 0, "error_lines": 0, "skipped_files": 0, "skipped_lines": 0,
              "gatherer_lines": 0}
    failed = run["outcome"] == "failure"
    finished = run["finished_at"]
    earliest = (run.get("created_at") or finished) - LINE_TIME_SLACK
    latest = min(finished + LINE_TIME_SLACK, now)
    for info in archive.infolist():
        if info.is_dir() or not info.filename.endswith(TEXT_SUFFIXES):
            continue
        is_summary = info.filename.rsplit("/", 1)[-1] == "failure-summary.txt"
        # The summary is read whatever its size up to the bundle's own
        # bound: it is the gather script's digest, and a bundle may not
        # declare a summary bigger than itself (a zip bomb would).
        bound = MAX_BUNDLE_BYTES if is_summary else MAX_FILE_BYTES
        if info.file_size > bound:
            counts["skipped_files"] += 1
            continue
        counts["files"] += 1
        kind = "summary" if is_summary else file_kind(info.filename)
        try:
            text = archive.read(info).decode("utf-8", "replace")
        except (OSError, zipfile.BadZipFile) as error:
            raise EvidenceError(f"{info.filename} could not be read: {error}") from None
        for line in text.splitlines():
            line = line.rstrip("\r")
            if not line.strip():
                continue
            counts["lines"] += 1
            if len(line.encode("utf-8", "replace")) > MAX_LINE_BYTES:
                counts["skipped_lines"] += 1
                continue
            if is_gatherer_line(line):
                # Boilerplate the act of gathering writes, not the run: it
                # is dropped before the error-line patterns can score it as
                # a failure discriminator (see is_gatherer_line), and
                # counted so the drop is visible.
                counts["gatherer_lines"] += 1
                continue
            error_line = is_error_line(line)
            if error_line:
                counts["error_lines"] += 1
                signature = phases.message_signature(line_message(line))
                entry = signatures.setdefault((signature, kind), 0)
                signatures[(signature, kind)] = entry + 1
            if not failed or not (error_line or is_summary):
                continue
            labels = {"source": "artifact", "repo": run["repo"], "suite": run["suite"],
                      "kind": "error" if error_line else "summary"}
            # The bundle file the line came from: a line on a page or in an
            # MCP answer traces back to the file that holds it.
            metadata = {"run_id": run["run_id"], "attempt": run["attempt"], "file": info.filename}
            if error_line:
                metadata["signature"] = signature
            moment = parse_line_time(line, finished, earliest, latest)
            # The day of the line's own stamp, clamped inside the run: a
            # stream's entries are at most a day apart, however far apart
            # the runs that wrote them are. Loki refuses an entry more
            # than max_chunk_age/2 (84 h here) behind its stream's newest
            # one, so one stream per (repo, suite, kind) would lose every
            # run older than that to a 400 while a backfill works through
            # the backlog newest first -- and a rejected run's lines and
            # signatures are never retried. Thirty buckets a month per
            # (repo, suite, kind) is bounded; queries select
            # {source="artifact"} and filter after the selector, so the
            # bucket changes nothing for them.
            labels["bucket"] = moment.astimezone(timezone.utc).strftime("%Y-%m-%d")
            streams.setdefault(tuple(sorted(labels.items())), []).append(
                (int(moment.timestamp() * 1e9), line, metadata))
    return streams, signatures, counts


class LokiRefused(RuntimeError):
    """Loki did not take a push for a reason every following run shares
    (it is down, overloaded, or refusing this client): the pass stops."""


class LokiRejected(EvidenceError):
    """Loki answered 400 to this run's own lines (their content, not the
    service): the run's fact, recorded with Loki's reason; the pass goes
    on. The lines it accepted before stay; the run's signatures are
    recorded whatever Loki said; the lines are not pushed again unless
    forced, so nothing is stored twice."""


def push_streams(streams, session):
    """Push the stream groups to Loki in batches. Loki refusing anything
    raises with its answer; nothing is silently dropped."""
    for labels, values in streams.items():
        group_labels = dict(labels)
        for start in range(0, len(values), PUSH_BATCH_LINES):
            batch = values[start:start + PUSH_BATCH_LINES]
            payload = {"streams": [{
                "stream": group_labels,
                "values": [[str(when), line, metadata] for when, line, metadata in batch],
            }]}
            try:
                response = session.post(f"{LOKI_URL}/loki/api/v1/push", json=payload, timeout=120)
            except requests.exceptions.RequestException as error:
                raise LokiRefused(f"Loki did not answer a push of {len(batch)} lines: {error}") from None
            if response.status_code == 204:
                continue
            answer = f"Loki answered HTTP {response.status_code} to a push of {len(batch)} lines: " \
                     f"{(response.text or '')[:300]}"
            if response.status_code == 400:
                raise LokiRejected(answer)
            raise LokiRefused(answer)


def flush_loki(session):
    """Old-timestamped entries stay invisible to queries until their chunk
    is flushed (see the loki override's comment); the pass flushes at the
    end so a backfill is queryable at once."""
    try:
        response = session.post(f"{LOKI_URL}/flush", timeout=60)
        if response.status_code not in (200, 204):
            logger.warning("Loki answered HTTP %s to the flush", response.status_code)
    except requests.exceptions.RequestException as error:
        logger.warning("the Loki flush failed: %s", error)


NO_COUNTS = {"files": 0, "lines": 0, "error_lines": 0, "skipped_files": 0, "skipped_lines": 0,
             "gatherer_lines": 0}


def record_run(state, run, state_name, reason, counts, now):
    state.execute(
        "INSERT OR REPLACE INTO artifact_logs (run_id, suite, repo, state, reason, files, lines, error_lines,"
        " skipped_files, skipped_lines, gatherer_lines, ingested_at, attempt) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (run["run_id"], run["suite"], run["repo"], state_name, reason,
         counts["files"], counts["lines"], counts["error_lines"], counts["skipped_files"],
         counts["skipped_lines"], counts["gatherer_lines"], now.strftime("%Y-%m-%dT%H:%M:%SZ"), run["attempt"]))


def record_signatures(state, run, signatures):
    state.execute("DELETE FROM artifact_log_signatures WHERE run_id = ? AND suite = ?",
                  (run["run_id"], run["suite"]))
    state.executemany(
        "INSERT INTO artifact_log_signatures VALUES (?,?,?,?,?,?,?)",
        [(run["run_id"], run["suite"], kind, signature, run["outcome"], run_phase(run), lines)
         for (signature, kind), lines in signatures.items()])
    state.commit()


# -- root-cause fingerprints -------------------------------------------------
# (see rc_fingerprint.py: the id, the classes, the facts and the tables are
# defined there; this pass is their only writer, hourly and as the
# --refingerprint sweep)


def fingerprint_cause(run):
    """(cause, phase, step) of a failed run by the shared taxonomy, the same
    call every page makes, so the id's phase and step are the ones the pages
    show for the run."""
    cause = phases.failure_cause(run.get("conclusion"), run.get("failed_step"),
                                 phases.load_timeline(run.get("timeline_json")))
    return cause["cause"], cause["phase"], cause["step"]


def current_root_cause(state, run):
    """The run's fingerprint id of the current scheme at this attempt, None
    when it holds none."""
    row = state.execute(
        "SELECT rc_id FROM run_root_causes"
        " WHERE run_id = ? AND suite = ? AND attempt = ? AND rc_tier = ? AND rc_scheme = ?",
        (run["run_id"], run["suite"], run["attempt"], rc_fingerprint.TIER, rc_fingerprint.SCHEME)).fetchone()
    return row["rc_id"] if row is not None else None


def write_root_cause(state, run, classes, evidence_lines, source_url, facts, now):
    """Write the run's current-scheme row and alias to it every id an
    earlier scheme gave the same attempt, so an id quoted before the change
    still resolves. Committed at once: no write transaction is held while
    the lane's next fetch runs (trends.db has one writer, and the trends
    pass must not wait out a stalled download). Returns the id."""
    _, phase, step = fingerprint_cause(run)
    description = rc_fingerprint.canonical(phase, step, classes)
    rcid = rc_fingerprint.rc_id(description)
    stamp = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    earlier = [row["rc_id"] for row in state.execute(
        "SELECT rc_id FROM run_root_causes WHERE run_id = ? AND suite = ? AND attempt = ? AND rc_scheme != ?",
        (run["run_id"], run["suite"], run["attempt"], rc_fingerprint.SCHEME))]
    for old in earlier:
        state.execute("INSERT OR REPLACE INTO rc_aliases (old_id, new_id, reason, at) VALUES (?, ?, 'rescheme', ?)",
                      (old, rcid, stamp))
    state.execute(
        "INSERT OR REPLACE INTO run_root_causes (run_id, suite, attempt, rc_tier, rc_scheme, rc_id, phase, step,"
        " classes, flags, evidence, computed_at, evidence_lines, source_url) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (run["run_id"], run["suite"], run["attempt"], rc_fingerprint.TIER, rc_fingerprint.SCHEME, rcid, phase,
         description["step"], json.dumps(description["classes"]), json.dumps(facts, sort_keys=True),
         rc_fingerprint.EVIDENCE_STEPLOG, stamp, json.dumps(evidence_lines), source_url))
    state.commit()
    return rcid


def failed_step_url(job):
    """The failed job's page at its first failed step, the place a reader
    checks the evidence lines; the job's page when GitHub listed no failed
    step; "" when GitHub named no page."""
    url = job.get("html_url") or ""
    if not url:
        return ""
    for step in job.get("steps") or []:
        if (step.get("conclusion") or "") in phases.FAILED_CONCLUSIONS and isinstance(step.get("number"), int):
            return f"{url}#step:{step['number']}:1"
    return url


def list_suite_jobs(run: dict, headers: dict, budget: GitHubBudget | None = None) -> tuple[list[dict], bool]:
    """Return matching suite-leg jobs and whether the attempt's listing is complete.

    Attempt-specific reads keep a concurrent rerun's logs out of older evidence.
    GitHub refusals raise GitHubRefused or GitHubRateLimited.
    """
    marker = SUITE_LEG_MARKERS[run["suite"]]
    url = (f"{API_URL}/repos/{ORG}/{run['repo']}/actions/runs/{run['run_id']}"
           f"/attempts/{int(run['attempt'])}/jobs?per_page=100")
    observe = budget.observe if budget is not None else (lambda response: response)
    try:
        response = request_with_retries(
            "get", url, headers=headers, timeout=60, observe=observe, budget=budget)
    except requests.exceptions.RequestException as error:
        raise GitHubRefused(f"listing the jobs of run {run['run_id']} failed: {error}") from None
    limited = rate_limit_refusal(response, "GitHub", "the run's job listing")
    if limited is not None:
        raise limited
    if not response.ok:
        raise GitHubRefused(f"the run's job listing answered HTTP {response.status_code}")
    try:
        listing = response.json()
    except ValueError:
        listing = None
    jobs = listing.get("jobs") if isinstance(listing, dict) else None
    if not isinstance(jobs, list):
        raise GitHubRefused("the run's job listing answered something that is not a job listing")
    complete = listing.get("total_count") == len(jobs)
    return [job for job in jobs if isinstance(job, dict) and marker in (job.get("name") or "").lower()], complete


class JobLogUnavailable(GitHubRefused):
    """GitHub has no retained log for this job."""


def fetch_job_log(job, run, headers, budget=None, *, max_bytes: int = RC_STEPLOG_MAX_BYTES):
    """The job's log text and whether it was read whole:
    (text, complete). The endpoint answers a 302 to a short-lived blob;
    requests follows it, and it is the redirect hop that carries the rate
    headers (the blob does not), so the hop is observed too -- a lane
    that did not count its own reads would eat the reserve it promised
    to leave. GitHub refusing raises (a spent budget as
    GitHubRateLimited), and the body is read inside that guarded path: a
    stream that dies mid-body (a ChunkedEncodingError after the headers)
    is the same refusal as a listing that never answered -- no partial
    text, no row. A body longer than max_bytes (default RC_STEPLOG_MAX_BYTES)
    is cut at the bound and answered complete=False -- never a log that only looks
    whole: a truncated log's missing half may hold the only class, and
    the id it would sign is not the id the whole text signs. A text of
    exactly the bound was read to its end and is complete."""
    observe = budget.observe if budget is not None else (lambda response: response)
    url = f"{API_URL}/repos/{ORG}/{run['repo']}/actions/jobs/{job.get('id')}/logs"
    try:
        response = request_with_retries(
            "get", url, headers=headers, timeout=120, stream=True,
            observe=observe, budget=budget)
    except requests.exceptions.RequestException as error:
        raise GitHubRefused(f"reading the job log of run {run['run_id']} failed: {error}") from None
    try:
        for hop in getattr(response, "history", ()):
            observe(hop)
        observe(response)
        limited = rate_limit_refusal(response, "GitHub", "the job log read")
        if limited is not None:
            raise limited
        if response.status_code in (404, 410):
            raise JobLogUnavailable(f"the job log read answered HTTP {response.status_code}")
        if not response.ok:
            raise GitHubRefused(f"the job log read answered HTTP {response.status_code}")
        chunks = []
        read = 0
        complete = True
        try:
            # One extra byte distinguishes a complete log from a bounded prefix.
            for chunk in response.iter_content(chunk_size=max_bytes + 1):
                chunks.append(chunk)
                read += len(chunk)
                if read > max_bytes:
                    if max_bytes == RC_STEPLOG_MAX_BYTES:
                        logger.warning("  %s run %s: the job log passed the %d-byte bound and was cut",
                                       run["repo"], run["run_id"], max_bytes)
                    complete = False
                    break
        except requests.exceptions.RequestException as error:
            raise GitHubRefused(
                f"reading the body of run {run['run_id']}'s job log failed: {error}") from None
        return b"".join(chunks)[:max_bytes].decode("utf-8", "replace"), complete
    finally:
        response.close()


def lane_marker(state, run):
    """The lane's marker row for this run at this attempt, None when the
    lane never recorded one."""
    return state.execute(
        "SELECT outcome, at FROM rc_lane_markers WHERE run_id = ? AND suite = ? AND attempt = ?",
        (run["run_id"], run["suite"], run["attempt"])).fetchone()


def lane_marker_blocks(marker, now):
    """Whether an hourly pass skips the marked candidate: always for a final
    outcome (the same log says the same thing), while the retry wait runs
    for a transient one. A marker whose `at` will not parse is past the
    wait: a retried candidate costs a slot, a starved one costs the run."""
    if marker["outcome"] in rc_fingerprint.FINAL_OUTCOMES:
        return True
    moment = phases.parse_time(marker["at"])
    return moment is not None and now - moment < timedelta(hours=RC_LANE_MARKER_RETRY_HOURS)


def record_lane_marker(state, run, outcome, now):
    """Record why the lane could not sign this run's attempt (one of
    rc_fingerprint.LANE_OUTCOMES), committed on its own."""
    state.execute(
        "INSERT OR REPLACE INTO rc_lane_markers (run_id, suite, attempt, outcome, at) VALUES (?,?,?,?,?)",
        (run["run_id"], run["suite"], run["attempt"], outcome, now.strftime("%Y-%m-%dT%H:%M:%SZ")))
    state.commit()


def clear_lane_marker(state, run):
    """Drop the run's marker: the lane signed the run."""
    state.execute("DELETE FROM rc_lane_markers WHERE run_id = ? AND suite = ? AND attempt = ?",
                  (run["run_id"], run["suite"], run["attempt"]))
    state.commit()


def steplog_lane(state, runs, budget, now, bound=None, markers=True):
    """The job-log lane, the fingerprint's one source. For the failed `runs`
    (newest first) it lists the stored attempt's jobs, reads the failed
    suite-leg job's log and writes the run's id from the failing step's
    error annotations and the lines before them (rc_fingerprint), with the
    evidence lines, the step's log URL and the run's facts. At most `bound`
    runs are read (the pass's RC_STEPLOG_RUNS_PER_PASS; 0: all, for the
    sweep), and the shared budget's reserve floor stops the lane the way it
    stops the bundle lookups. A run the lane cannot sign gets a marker with
    the reason (see lane_marker_blocks for when it is tried again; the
    sweep, markers=False, tries every run). GitHub refusing stops the lane
    and leaves the run for the next pass. Returns (written, stopped,
    refused): ids written, why the lane stopped (None when it did not),
    and whether GitHub refused it (a spent budget is neither a fault nor
    the run's)."""
    written = 0
    stopped = None
    refused = False
    limit = RC_STEPLOG_RUNS_PER_PASS if bound is None else bound
    taken = 0
    for run in runs:
        if limit and taken >= limit:
            break
        if _at_reserve(budget):
            stopped = budget.describe()
            break
        if markers:
            marker = lane_marker(state, run)
            if marker is not None and lane_marker_blocks(marker, now):
                continue
        cause, _, _ = fingerprint_cause(run)
        if cause in ("", "unknown"):
            # No failed step named yet (the timeline that names a timeout or
            # a lost runner may still come): nothing to hash a phase and a
            # step from, and no fetch spent on it.
            record_lane_marker(state, run, "no_cause", now)
            continue
        taken += 1
        try:
            jobs, listing_complete = list_suite_jobs(run, github_headers(), budget)
            job = next((job for job in jobs if (job.get("conclusion") or "") in phases.FAILED_CONCLUSIONS), None)
            if job is None:
                logger.warning("  %s run %s (%s): no failed job named %s in the run's job listing;"
                               " no fingerprint this pass",
                               run["repo"], run["run_id"], run["suite"], SUITE_LEG_MARKERS[run["suite"]])
                record_lane_marker(state, run, "no_failed_job", now)
                continue
            text, complete = fetch_job_log(job, run, github_headers(), budget)
            if markers and listing_complete and len(jobs) == 1 and run["suite"] in selection.CORE_SUITES:
                inputs = selection.parse_inputs(text)
                record_selection(state, run, str(job["id"]), inputs,
                                 "recorded" if inputs is not None else "unknown", now)
        except GitHubRateLimited as error:
            logger.warning("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)
            stopped = str(error)
            break
        except JobLogUnavailable as error:
            logger.warning("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)
            record_lane_marker(state, run, "log_unavailable", now)
            if markers and listing_complete and len(jobs) == 1 and run["suite"] in selection.CORE_SUITES:
                record_selection(state, run, str(job["id"]), None, "unavailable", now)
            continue
        except GitHubRefused as error:
            logger.error("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)
            stopped = str(error)
            refused = True
            break
        if not complete:
            # The missing half may hold the error; an id over the prefix
            # would be an id no retry could fix.
            record_lane_marker(state, run, "truncated_log", now)
            continue
        step = rc_fingerprint.failing_step(text)
        if step is None:
            record_lane_marker(state, run, "no_error_annotation", now)
            continue
        classes, evidence_lines = rc_fingerprint.classify_step(step)
        if not classes:
            record_lane_marker(state, run, "no_error_text", now)
            continue
        facts = {**rc_fingerprint.run_facts(run), **rc_fingerprint.log_facts(text.splitlines())}
        rcid = write_root_cause(state, run, classes, evidence_lines, failed_step_url(job), facts, now)
        clear_lane_marker(state, run)
        written += 1
        logger.info("  %s run %s (%s): root cause %s from the job log: %s",
                    run["repo"], run["run_id"], run["suite"], rcid, ", ".join(classes))
    return written, stopped, refused


def fingerprint_catchup(state, runs, budget, now):
    """The root-cause catch-up riding every pass, after its bundle work:
    the job-log lane over the window's failed runs that hold no id of the
    current scheme. Returns the pass-summary fragment ("" when the lane
    wrote nothing and did not stop), whether GitHub refused the lane (the
    pass's exit status says so), and whether the lane stopped early for any
    reason (its freshness must not advance)."""
    candidates = [run for run in runs
                  if run["conclusion"] == "failure" and current_root_cause(state, run) is None]
    written, stopped, refused = steplog_lane(state, candidates, budget, now)
    fragment = f", {written} root-cause fingerprint(s) written from job logs" if written else ""
    if stopped is not None:
        fragment += f", the job-log lane stopped: {stopped}"
    return fragment, refused, stopped is not None


def refingerprint(state, runs, budget, now):
    """--refingerprint: read the job log of every failed latest-attempt run
    in `runs` that holds no id of the current scheme, unbounded and markers
    or not -- after a scheme change, or to retry what the hourly lane gave
    up on. Returns (written, stopped, refused, left): ids written, why the
    sweep stopped before the window's end (None when it did not), whether
    GitHub refused it, and how many of the window's failed runs still hold
    no current id (their markers say why)."""
    failed = [run for run in runs if run["conclusion"] == "failure"]
    candidates = [run for run in failed if current_root_cause(state, run) is None]
    written, stopped, refused = steplog_lane(state, candidates, budget, now, bound=0, markers=False)
    left = sum(1 for run in failed if current_root_cause(state, run) is None)
    return written, stopped, refused, left


def selection_candidates(now: datetime) -> list[dict]:
    """Latest core-suite attempts in the exporter's retained window, newest first."""
    since = (now - timedelta(days=ARTIFACT_RETENTION_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    conn = sqlite3.connect(f"file:{EXPORTER_DB}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'captures'").fetchone():
            logger.warning("selection catch-up requires the exporter's capture registry")
            return []
        rows = conn.execute(
            "SELECT repo, run_id, workflow, run_attempt, conclusion, created_at, updated_at"
            " FROM jobs WHERE category = 'e2e' AND created_at >= ? ORDER BY updated_at DESC", (since,)).fetchall()
        captured = {(row["run_id"], row["suite"], row["run_attempt"]) for row in conn.execute(
            "SELECT run_id, suite, run_attempt FROM captures WHERE identity_source = 'info'"
            " AND test_suite NOT IN ('', 'unknown', '-')"
            " AND test_marker NOT IN ('', 'unknown', '-') AND test_filter NOT IN ('', 'unknown', '-')")}
    finally:
        conn.close()
    latest = {}
    for row in rows:
        suite = phases.suite_key(row["workflow"])
        if suite not in selection.CORE_SUITES:
            continue
        key = (row["repo"], str(row["run_id"]), suite)
        attempt = int(row["run_attempt"] or 1)
        if key in latest and int(latest[key]["attempt"]) >= attempt:
            continue
        latest[key] = dict(row) | {"run_id": key[1], "suite": suite, "attempt": str(attempt)}
    return [run for run in sorted(latest.values(), key=lambda run: run["updated_at"] or "", reverse=True)
            if run["conclusion"] and (finished := phases.parse_time(run["updated_at"])) is not None
            and now - finished >= timedelta(minutes=15)
            and (run["run_id"], run["suite"], run["attempt"]) not in captured]


def record_selection(
    state: sqlite3.Connection, run: dict, job_id: str, inputs: dict | None, outcome: str, now: datetime,
) -> None:
    state.execute(
        "INSERT INTO requested_selections"
        " (repo, run_id, suite, attempt, job_id, state, inputs_json, checked_at, created_at)"
        " VALUES (?,?,?,?,?,?,?,?,?)"
        " ON CONFLICT (repo, run_id, suite, attempt) DO UPDATE SET"
        " job_id=excluded.job_id, state=excluded.state, inputs_json=excluded.inputs_json,"
        " checked_at=excluded.checked_at, created_at=excluded.created_at"
        " WHERE requested_selections.state != 'recorded'",
        (run["repo"], run["run_id"], run["suite"], run["attempt"], job_id, outcome,
         json.dumps(inputs) if inputs is not None else None, now.strftime("%Y-%m-%dT%H:%M:%SZ"),
         phases.parse_time(run["created_at"]).strftime("%Y-%m-%dT%H:%M:%SZ")))
    state.commit()


def selection_catchup(state: sqlite3.Connection, budget: GitHubBudget, now: datetime, limit: int | None) -> str:
    """Cache requested selection with bounded reads and daily retries for transient refusals."""
    cutoff = (now - timedelta(days=ARTIFACT_RETENTION_DAYS)).strftime("%Y-%m-%dT%H:%M:%SZ")
    state.execute("DELETE FROM requested_selections WHERE created_at < ?", (cutoff,))
    state.commit()
    taken = recorded = 0
    stopped = ""
    for run in selection_candidates(now):
        key = (run["repo"], run["run_id"], run["suite"], run["attempt"])
        cached = state.execute(
            "SELECT state, checked_at FROM requested_selections WHERE repo=? AND run_id=? AND suite=? AND attempt=?",
            key).fetchone()
        if cached is not None and (cached["state"] != "retry"
                or now - phases.parse_time(cached["checked_at"]) < timedelta(hours=24)):
            continue
        if (limit and taken >= limit) or budget.low():
            stopped = budget.describe() if budget.low() else f"{limit}-run pass bound"
            break
        taken += 1
        job_id, inputs, outcome = "", None, "unknown"
        try:
            jobs, listing_complete = list_suite_jobs(run, github_headers(), budget)
            if budget.low():
                stopped = budget.describe()
                break
            if listing_complete and len(jobs) == 1 and str(jobs[0].get("id") or "").isdigit():
                job_id = str(jobs[0]["id"])
                text, _ = fetch_job_log(jobs[0], run, github_headers(), budget, max_bytes=64 * 1024)
                inputs = selection.parse_inputs(text)
                outcome = "recorded" if inputs is not None else "unknown"
        except GitHubRateLimited as error:
            stopped = str(error)
            break
        except JobLogUnavailable:
            outcome = "unavailable"
        except GitHubRefused:
            outcome = "retry"
            stopped = "GitHub refused a selection read; retry after 24 hours"
        record_selection(state, run, job_id, inputs, outcome, now)
        recorded += outcome == "recorded"
        if stopped:
            break
    return f"; selection: {recorded} recorded, {taken} attempted" + (f", stopped: {stopped}" if stopped else "")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Index the artifact logs of ci-observe's suite runs.")
    parser.add_argument("--days", type=int, default=1, help="read runs updated in the last N days")
    parser.add_argument("--limit", type=int, default=None,
                        help="stop after looking up N runs' bundles (indexed, missing or unreadable alike:"
                             " each costs GitHub calls); the next pass goes on")
    parser.add_argument("--force", action="store_true", help="re-index runs the guard already recorded")
    parser.add_argument("--dry-run", action="store_true", help="resolve and read, push and record nothing")
    parser.add_argument("--failures-only", action="store_true",
                        help="skip passing runs (their signatures are the noise baseline; "
                             "the hourly pass wants them, a backfill may not)")
    parser.add_argument("--resign", action="store_true",
                        help="recompute the signature table of runs already recorded as indexed"
                             " or rejected, pushing nothing to Loki (their lines are already there,"
                             " all or in part). For repairing the table after the signature"
                             " normalization changes, or for runs rejected before 2026-11-22, whose"
                             " signatures were not recorded; a plain re-index would duplicate"
                             " every line in Loki.")
    parser.add_argument("--refingerprint", action="store_true",
                        help="recompute both fingerprint tiers of every failed latest-attempt run"
                             " in the window under the current scheme, reading and pushing no"
                             " bundles: run by hand after a scheme bump. An id that changed is"
                             " recorded in rc_aliases; the sweep replaces each in-window row in"
                             " place, and the alias is what carries the old id; it reads"
                             " job logs for the runs no bundle answered and stops at the shared"
                             " budget's reserve floor, exiting 1 when it did not finish;"
                             " its summary names any signed rows it still left on an earlier"
                             " scheme -- the migration is unfinished, rerun it later")
    args = parser.parse_args(argv)

    if not github_credentials.token(TOKEN):
        logger.error("no GitHub credential; the artifacts cannot be listed")
        return 1
    now = datetime.now(timezone.utc)
    session = requests.Session()
    budget = GitHubBudget(GITHUB_RESERVE)

    state = open_state(TRENDS_DB)
    if args.refingerprint:
        if args.dry_run:
            # Refusing, not quietly honoring: a sweep that wrote rows would
            # contradict what --dry-run promises, and one that computed and
            # wrote nothing would be a pretend answer.
            logger.error("--refingerprint recomputes and writes rows; --dry-run records nothing."
                         " Run them one at a time")
            return 1
        runs = runs_in_window(args.days, now, True)
        logger.info("refingerprinting the root causes of %d failed latest-attempt run(s) of the"
                    " last %d day(s) under scheme %d", len(runs), args.days, rc_fingerprint.SCHEME)
        written, stopped, refused, left = refingerprint(state, runs, budget, now)
        summary = f"{written} fingerprint(s) written"
        if left:
            summary += (f"; {left} failed run(s) of the window hold no scheme-{rc_fingerprint.SCHEME}"
                        " fingerprint (rc_lane_markers says why)")
        if stopped is not None:
            summary += f"; the sweep stopped before the window's end: {stopped}"
        logger.info("%s", summary)
        state.close()
        return 1 if stopped is not None else 0
    runs = runs_in_window(args.days, now, args.failures_only)
    logger.info("%d in-scope suite run(s) in the last %d day(s)", len(runs), args.days)

    indexed = skipped = failed = missing = unavailable = 0
    looked_up = 0
    filtered_gatherer_lines = 0
    stopped = ""
    left = 0
    for position, run in enumerate(runs):
        row = state.execute("SELECT * FROM artifact_logs WHERE run_id = ? AND suite = ?",
                            (run["run_id"], run["suite"])).fetchone()
        if not needs_lookup(row, run, args):
            skipped += 1
            continue
        # "missing": a collect run can trail its source run by minutes, so a
        # missing bundle is asked for again every pass while the run is young.
        if args.limit and looked_up >= args.limit:
            stopped = f"a pass looks up at most {args.limit} runs"
        elif budget.low():
            stopped = budget.describe()
        if stopped:
            left = pending_lookups(state, runs[position:], args)
            logger.info("the pass stops (%s); %d run(s) are left for the next passes", stopped, left)
            break
        looked_up += 1
        try:
            bundle = list_bundle(run, github_headers(), budget)
            if bundle is None:
                expected, other = artifact_places(run["trigger"], run["repo"], run["run_id"], ORG)
                reason = (f"no {SUITE_ARTIFACTS[run['suite']].format(run_id=run['run_id'])} artifact"
                          f" in {expected} or in {other}")
                hours = (now - run["finished_at"]).total_seconds() / 3600
                final = hours > MISSING_RETRY_HOURS
                if final:
                    reason += f" {hours:.0f} hours after the run ended"
                if not args.dry_run:
                    record_run(state, run, "unavailable" if final else "missing", reason, NO_COUNTS, now)
                    state.commit()
                if final:
                    unavailable += 1
                else:
                    missing += 1
                logger.info("  %s run %s (%s, %s): %s", run["repo"], run["run_id"], run["suite"],
                            run["outcome"], reason)
                continue
            archive, reason = download_bundle(bundle["artifact"], github_headers(), budget)
            if archive is None:
                if not args.dry_run:
                    record_run(state, run, "unavailable", reason, NO_COUNTS, now)
                    state.commit()
                unavailable += 1
                logger.info("  %s run %s (%s, %s): %s", run["repo"], run["run_id"], run["suite"],
                            run["outcome"], reason)
                continue
            streams, signatures, counts = read_bundle(archive, run, now)
            if not args.dry_run and streams and not args.resign:
                try:
                    push_streams(streams, session)
                except LokiRejected as error:
                    # Recorded before the next run, so a later pass does not
                    # push the lines Loki already took a second time. The
                    # signatures are bundle facts, not Loki's, so they are
                    # recorded (and counted by the pages) whatever Loki said
                    # about the lines.
                    record_run(state, run, "rejected", str(error), counts, now)
                    record_signatures(state, run, signatures)
                    state.commit()
                    raise
            if not args.dry_run:
                # A repair keeps the run's state: a rejected run's lines are
                # in Loki only in part, and the run rows say so.
                kept = row["state"] if args.resign else "indexed"
                record_run(state, run, kept, row["reason"] if args.resign else "", counts, now)
                record_signatures(state, run, signatures)
            indexed += 1
            filtered_gatherer_lines += counts["gatherer_lines"]
            logger.info("  %s run %s (%s, %s): %d file(s), %d error line(s), %d signature(s)%s",
                        run["repo"], run["run_id"], run["suite"], run["outcome"], counts["files"],
                        counts["error_lines"], len(signatures),
                        f", {counts['skipped_files']} file(s) skipped" if counts["skipped_files"] else "")
            if counts["skipped_lines"]:
                logger.info("  %s run %s: %d line(s) over Loki's entry bound were not stored",
                            run["repo"], run["run_id"], counts["skipped_lines"])
            if counts["gatherer_lines"]:
                logger.info("  %s run %s: %d gatherer boilerplate line(s) were not indexed as errors",
                            run["repo"], run["run_id"], counts["gatherer_lines"])
        except GitHubRateLimited as error:
            # The shared budget is spent: not this run's fact and not a
            # fault. What was read is recorded; the rest waits for the next
            # pass, after the budget resets.
            looked_up -= 1
            stopped = str(error)
            left = pending_lookups(state, runs[position:], args)
            logger.warning("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)
            break
        except (GitHubRefused, LokiRefused) as error:
            # A refusal is the same for every following run: stop the pass,
            # say why, exit non-zero. The guard retries next hour. No pass
            # is recorded, so the store's freshness ages and alerts.
            logger.error("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)
            logger.error("the artifact log pass stopped, nothing more was stored")
            state.close()
            return 1
        except EvidenceError as error:
            # This run's own unreadable or rejected bundle; the pass continues.
            failed += 1
            logger.error("  %s run %s (%s): %s", run["repo"], run["run_id"], run["suite"], error)

    summary = (f"{indexed} indexed, {missing} missing, {unavailable} unavailable, {skipped} already read,"
               f" {failed} unreadable or rejected")
    if filtered_gatherer_lines:
        summary += f", {filtered_gatherer_lines} gatherer boilerplate line(s) filtered (not errors)"
    if left:
        summary += f", {left} left for the next passes ({stopped})"
    lane_refused = False
    if not args.dry_run:
        flush_loki(session)
        # The root-cause catch-up riding this pass (see fingerprint_catchup):
        # after the bundle work, off the same shared budget. A dry run
        # records nothing, so there is nothing for it to do.
        fingerprints, lane_refused, lane_stopped = fingerprint_catchup(
            state, runs, budget, now
        )
        summary += fingerprints
        if not args.resign and not lane_refused:
            summary += selection_catchup(state, budget, now, args.limit)
        if left and not looked_up:
            # It read none of what it had to read: not a pass. The pages and
            # CiObserveHourlyStoreStale say the signatures are stale.
            logger.error("the artifact log pass read none of the %d run(s) it has to read: %s", left, stopped)
            state.close()
            return 1
        phases.record_pass(state, "logs", now, summary, pending=left)
        if not lane_stopped:
            # The lane's own freshness is separate from the bundle work:
            # any early stop (refusal, rate limit, or the reserve) leaves
            # the old root-cause pass in place, so the stale alert can fire
            # even though the bundles were read.
            lane_summary = fingerprints.lstrip(", ") or "the job-log lane ran"
            phases.record_pass(state, "root_causes", now, lane_summary)
    state.close()
    logger.info("%s%s", summary, " (dry run, nothing pushed or recorded)" if args.dry_run else "")
    return 1 if failed or lane_refused else 0


def needs_lookup(row, run, args):
    """Whether this pass looks up the run's bundle, given its artifact_logs
    row (None when never read)."""
    same_attempt = row is not None and stored_attempt(row) == run["attempt"]
    if args.resign:
        # A repair pass recomputes what was read: indexed, or rejected by
        # Loki (whose signatures were not recorded before 2026-11-22). A run
        # with no recorded bundle has nothing to recompute.
        return row is not None and row["state"] in ("indexed", "rejected") and same_attempt
    # The run's own fact at this attempt is not read again unless forced; a
    # newer attempt is a new bundle and is read.
    return not (row is not None and same_attempt and not args.force
                and row["state"] in ("indexed", "unavailable", "rejected"))


def pending_lookups(state, runs, args):
    """How many of `runs` still need a lookup: what a stopped pass leaves."""
    count = 0
    for run in runs:
        row = state.execute("SELECT * FROM artifact_logs WHERE run_id = ? AND suite = ?",
                            (run["run_id"], run["suite"])).fetchone()
        count += needs_lookup(row, run, args)
    return count


if __name__ == "__main__":
    sys.exit(main())
