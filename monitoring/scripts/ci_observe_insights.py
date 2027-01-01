"""The at-a-glance half of ci-observe: E2E health, where the time goes, why
runs fail, and every test's history, across runs.

Endpoints (all GET, all JSON, all 200: a missing store or an empty window is
a note in the document, never an error):

    /api/ci-observe/health     pass rate, time to result, failure causes,
                               phases, per suite and per day
    /api/ci-observe/time       phases, steps, runner wait, per day
    /api/ci-observe/failures   causes, failing steps, failed runs, failing
                               and flaky tests, error messages, root causes
    /api/ci-observe/tests      every test: runs, failures, flakiness,
                               duration, share of test time, trend
    /api/ci-observe/test       one test: every run, its trend, where its time
                               goes and what it waits for
    /api/ci-observe/waits      what the tests wait for in the product, by
                               resource kind and by wait, and shared fixtures

Common parameters: days (7 by default, at most KEEP_DAYS), suite (all,
vmaas, caas, bmaas, it-fulfillment, it-operator, it-bmf, it-caas), repo (all, osac, osac-test-infra), trigger (all, pr,
merge_queue, scheduled, manual, push, flake). Every number compares the window with the
window just before it when the stores reach back that far.

The population is the standard VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs
(ci_observe_phases.suite_key): a full-install run, a pull-request suite run,
one suite of a merge-queue run, or one in-scope leg of the osac mono-repo's
Tests workflow for the four integration suites (pull-request, merge-queue
and push triggered). The flake-detection campaigns re-run one fixed commit
a hundred-plus times, so their rows are counted only when the trigger
filter asks for them by name. GitHub owns pass or fail.

Stores, all read-only here:
- workflow-exporter.db `jobs` (live, 30 days) and `captures` (run page
  links), owned by the workflow exporter;
- trends.db `suite_runs` (the same rows, archived for KEEP_DAYS),
  `test_runs` (JUnit per test per run), and the span rollup's `test_spans`,
  `wait_spans`, `fixture_spans`.

Definitions the pages state in their descriptions:
- Pass rate = passed / (passed + failed). Cancelled runs are not counted.
- Time to result = from GitHub creating the suite's first job to its last
  job finishing (waiting for a runner included), measured on passing runs.
  A row stored before job timelines existed falls back to its run duration.
- A failure's cause is the phase of its first failed step
  (ci_observe_phases.failure_cause).
- A flaky test passed and failed on the same commit in the window.

Documents are cached for CACHE_SECONDS per parameter set, and concurrent
requests for the same document share one computation: one dashboard load
asks the same URL from many panels.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import sqlite3
import sys
import threading
import time
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_phases as phases
from ci_observe_phases import FilterRefused, parse_end
import ci_observe_spans
import rc_fingerprint

logger = logging.getLogger(__name__)

# The clause every population string ends with: the flake-detection
# campaigns re-run one fixed commit a hundred-plus times, so the Started by
# filter counts them only when asked for by name
# (ci_observe_phases.trigger_selected).
FLAKE_POPULATION_NOTE = "flake-detection campaign runs are counted only when asked for by name"

ORG = os.getenv("GITHUB_ORG", "osac-project")
KEEP_DAYS = int(os.getenv("CI_OBSERVE_KEEP_DAYS", "90"))
DEFAULT_DAYS = 7
CACHE_SECONDS = 120
# Every document of one window parses the same suite runs, whatever its
# population: on 2026-11-22 an agent's fan-out of thirteen questions (a kind
# per suite and trigger) parsed some 20,000 runs thirteen times at once and
# timed out at the exporter's 120 s. The parsed runs of a window are shared
# for this long, and each document filters its own population from them.
# The key is aligned to the FACTS_CACHE_GRID below, so a shelf that
# outlived only the first minute of its own key made every fan-out pay the
# whole parse again once a minute: on 2026-12-12 seven concurrent suite
# documents each re-paid ~15 s of parsing a minute apart. Five minutes
# spans any fan-out's spread while keeping the newest runs at most one
# grid step old.
FACTS_CACHE_SECONDS = 5 * 60
FACTS_CACHE_GRID_MINUTES = 5
# A window's facts take about 6 KB a run (a 30-day page reads 60 days, some
# 80,000 runs): at most this many windows are kept, the newest -- the live
# grid step and the one before it.
FACTS_CACHE_ENTRIES = 2
# The test_runs scan and the in-scope suite-run id set _test_rows filters
# in Python are suite-independent, so they are shared per window too
# (see _test_rows): a fan-out of one document per suite pays them once.
# Retries and small column sets make a few live keys at once; none is
# anywhere near the facts' memory. Same shelf life as the facts.
SCAN_CACHE_SECONDS = 5 * 60
SCAN_CACHE_ENTRIES = 4
CACHE_MAX_ENTRIES = 64
# How old a source may be before the page says its numbers stop early. The
# rollups run hourly. The exporter stores every workflow run it polls, and
# the scheduled E2E workflows alone start one every few hours.
ROLLUP_STALE_HOURS = 3
RUNS_STALE_HOURS = 12
REPO_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
# A root-cause id: rc-<scheme>.<tier>-<16 hex> (rc_fingerprint.py).
RC_ID_RE = re.compile(r"^rc-(\d+)\.(\d+)-[0-9a-f]{16}$")
# A commit SHA as the rc_x/rc_y lookups accept it: 40 lowercase hex. A
# value that is neither that nor a run number is a note naming it, the
# filters' style, and the lookup is ignored.
RC_SHA_RE = re.compile(r"[0-9a-f]{40}")
# A root cause whose newest failure is older than this many hours is no
# longer active.
RC_ACTIVE_HOURS = 6
# Why a failed run holds no current root-cause id, by its status.
RC_STATUS_REASONS = {
    "fingerprinted": "",
    "not_read": "the hourly logs pass has not read its job log yet",
    "older_scheme": "it holds only an earlier scheme's id, which the logs pass replaces",
    **{outcome: text for outcome, text in rc_fingerprint.LANE_OUTCOMES.items()},
}
# How many failed runs' job logs the hourly logs pass reads (its
# RC_STEPLOG_RUNS_PER_PASS), for the coverage note.
RC_LANE_RUNS_PER_PASS = int(os.getenv("RC_STEPLOG_RUNS_PER_PASS", "30"))
# The run-store columns the root-cause registry reads on its own: identity,
# outcome, host, commit and pull request -- neither the step nor the
# timeline blobs, which the window parse already paid for.
RUN_LIGHT_COLUMNS = (
    "id", "run_id", "repo", "workflow", "pr_display", "conclusion", "event", "failure_reason",
    "created_at", "run_attempt", "head_sha", "runner_name",
)

RUN_PAGE = phases.RUN_PAGE
TEST_PAGE = phases.TEST_PAGE
TIME_PAGE = phases.TIME_PAGE
FAILURES_PAGE = phases.FAILURES_PAGE
RUNS_PAGE = phases.RUNS_PAGE
PR_PAGE = phases.PR_PAGE

# Columns of a suite-run row, in both the exporter's jobs table and the
# trends.db archive.
RUN_COLUMNS = (
    "id", "run_id", "repo", "workflow", "pr_display", "conclusion", "event", "duration_s", "created_at",
    "updated_at", "run_attempt", "failed_step", "steps_json", "failure_reason", "head_sha", "url",
    "runner_name", "timeline_json",
)


# -- small helpers -------------------------------------------------------------

def percentile(values, fraction):
    """Nearest-rank percentile, None for no values (the rollups' rule)."""
    values = sorted(value for value in values if value is not None)
    if not values:
        return None
    rank = math.ceil(fraction * len(values))
    return round(values[min(max(rank, 1), len(values)) - 1], 3)


def mean(values):
    values = [value for value in values if value is not None]
    return round(sum(values) / len(values), 3) if values else None


def grid_align(moment, step_minutes, up=False):
    """The moment moved to a grid-step boundary: floor by default, ceil when
    up. The shared caches below key on aligned windows so the value one
    document produced is reused by every other document of the same grid
    step, instead of being keyed to the minute each request happened to
    arrive and expiring a minute later (see FACTS_CACHE_SECONDS)."""
    base = moment.replace(second=0, microsecond=0)
    minutes = base.hour * 60 + base.minute
    carry, offset = divmod(minutes, step_minutes)
    aligned = (carry + (1 if up and offset else 0)) * step_minutes
    return base.replace(hour=0, minute=0) + timedelta(minutes=aligned)


def ratio(part, whole):
    return round(part / whole, 4) if whole else None


def change(current, previous):
    """(current - previous) / previous, None when either is unknown or zero."""
    if current is None or previous in (None, 0):
        return None
    return round((current - previous) / previous, 4)


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def wait_group(row):
    """The signature a stored wait groups under: the stored signature with
    the current rules applied, so a wait rolled up before a rule existed
    groups with the same wait rolled up after it."""
    return ci_observe_spans.wait_signature(row.get("signature") or row.get("name") or "")


def message_signature(message):
    """A failure message with its instance-specific parts replaced, so the
    same error in two runs groups together. The patterns live in
    ci_observe_phases (shared vocabulary); this re-export keeps the pages'
    imports stable."""
    return phases.message_signature(message)


def time_parts(row):
    """(setup, waits, actions, teardown) seconds of one recorded test.

    Waits are every poll_until wait the test made, in any phase; setup,
    actions (the call phase) and teardown are each phase minus its waits. The
    four add up to the test's setup + call + teardown time. A phase the
    trace did not measure is None, never 0: "not measured" must not read
    as "took no time".
    """

    def phase(total, wait):
        if total is None:
            return None
        return max(0.0, total - (wait or 0.0))

    setup = phase(row.get("setup_s"), row.get("wait_setup_s"))
    actions = phase(row.get("call_s"), row.get("wait_call_s"))
    teardown = phase(row.get("teardown_s"), row.get("wait_teardown_s"))
    return setup, row.get("wait_s"), actions, teardown


def runner_hosts(runner_name: str) -> list[str]:
    """The machine names a stored runner name stands for, in order, each
    once. A fleet runner is named "<host>-runner-<number>"
    (osac-13-runner-02), so the host is the part before the first literal
    "-runner-" -- split on that, not on a pattern, because host names
    contain hyphens and numbers of their own. A name that does not match
    (the seeded "box-1", a future naming scheme) stays verbatim: the row
    names what the data says, never a guess. A row can carry several names,
    comma-joined, when several jobs of one run ran on several machines; the
    run then counts once on each named host. An empty runner name answers
    no host at all: the caller groups such runs under the empty host and
    says so, instead of hiding them."""
    hosts = []
    for name in (runner_name or "").split(", "):
        name = name.strip()
        if not name:
            continue
        host = name.split("-runner-")[0] if "-runner-" in name else name
        if host not in hosts:
            hosts.append(host)
    return hosts


def _run_number(run_id):
    """A run id as the registry's frozen row shape shows it: a number when
    it is digits (GitHub's run ids are), the stored text otherwise."""
    value = str(run_id or "")
    return int(value) if value.isdigit() else value


def _rc_attempt(value):
    """A stored fingerprint attempt as the comparable key the registry
    matches a run's own attempt with: digits without their padding, an
    absent value as the first attempt."""
    value = str(value or "").strip()
    if value.isdigit():
        return str(int(value))
    return value or "1"


def _rc_number(row, name):
    """A fingerprint row's numeric column, or a StoreReadError naming the
    run: a value that is not a number is writer corruption the page must
    name, never a tier or scheme guessed at and displayed."""
    try:
        return int(row[name])
    except (TypeError, ValueError) as error:
        raise StoreReadError(
            f"run {row.get('run_id')} holds a root-cause {name} that is not a number:"
            f" {row.get(name)!r}") from error


def _rc_json(row, column, kind):
    """A current-scheme fingerprint row's JSON column as `kind`. The writer
    fills every one of them: an empty column, or text that is not that
    JSON, is writer corruption, and a StoreReadError names the run -- never
    a guess displayed."""
    text = row.get(column)
    if text is None or not str(text).strip():
        raise StoreReadError(f"run {row.get('run_id')}'s root-cause row holds no {column}")
    try:
        value = json.loads(text)
    except (TypeError, ValueError) as error:
        raise StoreReadError(f"run {row.get('run_id')}'s root-cause {column} is not JSON: {error}") from error
    if not isinstance(value, kind):
        raise StoreReadError(f"run {row.get('run_id')}'s root-cause {column} is not a JSON {kind.__name__}")
    return value


def _rc_facts(rows):
    """{fact: {"true", "false", "unknown"}}: how many of an id's failed runs
    each fact is true, false or unknown for. The facts are stored beside
    the ids, never hashed, so one id's runs can differ in them."""
    summary = {key: {"true": 0, "false": 0, "unknown": 0} for key in rc_fingerprint.FACT_KEYS}
    for row in rows:
        facts = _rc_json(row, "flags", dict)
        for key in rc_fingerprint.FACT_KEYS:
            value = facts.get(key)
            summary[key]["unknown" if value is None else ("true" if value else "false")] += 1
    return summary


def _host_bound(failed_hosts, window_hosts, same_commit):
    """The host facet of one root cause: on how many of the window's hosts
    it failed, and what runs of the same commits did on the other hosts.

    pass_elsewhere is True when such a run passed on a host the id never
    failed on, False when such runs exist and none passed, None when the
    commits ran on no other host -- the comparison did not happen, and the
    summary says so rather than "no pass elsewhere"."""
    elsewhere = [info for info in same_commit
                 if set(runner_hosts(info["runner_name"]) or [""]) - set(failed_hosts)]
    passing = sorted((info for info in elsewhere if info["result"] == "passed"),
                     key=lambda info: (info["created_at"] or "", info["run_id"]), reverse=True)
    other_hosts = sorted({host for info in elsewhere
                          for host in (runner_hosts(info["runner_name"]) or [""])} - set(failed_hosts))
    count = f"{len(failed_hosts)}/{len(window_hosts)} hosts"
    if len(failed_hosts) == len(window_hosts):
        count += " (every host that ran in the window)"
    if passing:
        pass_elsewhere = True
        summary = f"{count}; its commit passed on another host"
    elif elsewhere:
        pass_elsewhere = False
        summary = f"{count}; its commit ran on {len(other_hosts)} other host(s) and passed on none"
    else:
        pass_elsewhere = None
        summary = f"{count}; its commit ran on no other host, so not compared"
    return {
        "failed_hosts": len(failed_hosts),
        "window_hosts": len(window_hosts),
        "other_hosts": len(other_hosts),
        "pass_elsewhere": pass_elsewhere,
        "summary": summary,
        "example_pass": passing[0] if passing else None,
    }


def _bundle_context_summary(context, members):
    """The top bundle signature of an id's runs as one line, "" when their
    bundles hold none."""
    if not context:
        return ""
    top = context[0]
    return f"{top['signature']} (in {top['runs']} of {members} runs' bundles)"


def _rc_coverage(failed, status):
    """How many of the window's failed runs hold a current id, and why the
    rest do not."""
    counts = defaultdict(int)
    for fact in failed:
        counts[status.get((str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"])), "not_read")] += 1
    return {
        "failed": len(failed),
        "fingerprinted": counts["fingerprinted"],
        "unclassified": sum(counts[outcome] for outcome in rc_fingerprint.LANE_OUTCOMES),
        "older_scheme": counts["older_scheme"],
        "not_read": counts["not_read"],
        "reasons": {outcome: counts[outcome] for outcome in rc_fingerprint.LANE_OUTCOMES if counts[outcome]},
    }


def _rc_coverage_notes(coverage):
    """The coverage line the page and the MCP show when some failed runs of
    the window hold no current id: the count, and each reason."""
    if not coverage["failed"] or coverage["fingerprinted"] == coverage["failed"]:
        return []
    parts = []
    if coverage["not_read"]:
        parts.append(f"{coverage['not_read']} not read yet (the hourly logs pass reads"
                     f" {RC_LANE_RUNS_PER_PASS} failed runs' job logs a pass)")
    if coverage["older_scheme"]:
        parts.append(f"{coverage['older_scheme']} hold only an earlier scheme's id (the logs pass replaces"
                     " them; --refingerprint does it at once)")
    for outcome, count in coverage["reasons"].items():
        parts.append(f"{count} without an id because {rc_fingerprint.LANE_OUTCOMES[outcome]}")
    return [f"root-cause fingerprints cover {coverage['fingerprinted']} of {coverage['failed']} failed runs"
            f" in the window: " + "; ".join(parts)]


def _run_unit_info(row):
    """One run-store row as the registry reads it: the (run id, suite)
    unit it belongs to, its outcome, host, tested commit and pull request
    at the row's attempt. None for a row outside the population (no
    suite, or a gate row) -- the registry counts what the pages count."""
    workflow = row.get("workflow") or ""
    if (row.get("failure_reason") or "").lower() == "gate" or workflow.lower().endswith("-gate"):
        return None
    suite = phases.suite_key(workflow)
    if not suite:
        return None
    attempt = str(row.get("run_attempt") or "").strip()
    return {
        "run_id": str(row.get("run_id") or row.get("id") or ""),
        "suite": suite,
        "result": phases.result_key(row.get("conclusion")),
        "created_at": row.get("created_at") or "",
        "attempt": int(attempt) if attempt.isdigit() else 1,
        "runner_name": row.get("runner_name") or "",
        "sha": phases.tested_sha(workflow, row.get("head_sha")),
        "head_sha": (row.get("head_sha") or "").strip(),
        "pr": phases.pr_number(row.get("pr_display"), workflow),
    }


def _fact_unit_info(fact):
    """A window fact in the registry's own shape: the sibling check reads
    the window's runs with the facts' own attempt and tested-commit
    reading, which the raw store rows cannot give for every case."""
    attempt = str(fact.get("attempt") or "").strip()
    return {
        "run_id": fact["run_id"],
        "suite": fact["suite"],
        "result": fact["result"],
        "created_at": fact["created_at"],
        "attempt": int(attempt) if attempt.isdigit() else 1,
        "runner_name": fact.get("runner_name") or "",
        "sha": fact.get("sha") or "",
        "head_sha": "",
        "pr": fact["pr"] or "",
    }


def test_url(test_key, filters, suite="all"):
    return phases.link_to_test(test_key, filters.days, suite, filters.end)


def suite_page(page, suite, filters):
    return phases.link_to_suite(page, suite, filters.days, filters.repo, filters.trigger, filters.end)


def _param(params, name, default=""):
    values = params.get(name) if hasattr(params, "get") else None
    if isinstance(values, list):
        return (values[0] if values else default) or default
    return values or default


# -- filters -------------------------------------------------------------------

class Filters:
    """The common parameters, validated: an absent parameter takes its
    default, a value that cannot be answered as asked raises FilterRefused."""

    TRIGGERS = ("pr", "merge_queue", "scheduled", "manual", "push", "flake", "other")

    def __init__(self, params, now):
        self.notes = []
        days = _param(params, "days", str(DEFAULT_DAYS)).strip()
        if not days.isdigit() or not 1 <= int(days) <= KEEP_DAYS:
            raise FilterRefused(f"days must be a whole number from 1 to {KEEP_DAYS} (the archive keeps"
                                f" {KEEP_DAYS} days); got {days!r}")
        self.days = int(days)
        suite = _param(params, "suite", "all").strip().lower()
        # The runs list names the whole ci-observe population "core".
        if suite == "core":
            suite = "all"
        if suite not in ("all", *phases.SUITES):
            raise FilterRefused(f"suite {suite!r} is not one of the seven ci-observe suites"
                                f" ({', '.join(phases.SUITES)}) or all")
        self.suite = suite
        repo = _param(params, "repo", "all").strip()
        if repo.lower() == "all" or not repo:
            repo = ""
        elif not REPO_NAME_RE.match(repo):
            raise FilterRefused(f"repository {repo!r} is not a repository name")
        self.repo = repo
        trigger = _param(params, "trigger", "all").strip().lower()
        if trigger not in ("all", *self.TRIGGERS):
            raise FilterRefused(f"trigger {trigger!r} is not one of all, {', '.join(self.TRIGGERS)}")
        self.trigger = trigger
        if trigger == "merge_queue":
            # Verifiable on any failed merge-queue run: GitHub marks the run
            # itself cancelled once the queue cancels the rest after a failed
            # check, while the failed gate job reads failure. ci-observe
            # counts the job's own conclusion -- the suite run's -- so an
            # audit that reads run-level conclusions finds fewer failed
            # merge-group runs than the failed suite runs these pages show.
            self.notes.append(
                "merge-queue runs read cancelled at GitHub's run level while the failed gate job reads "
                "failure; these numbers count the job's own conclusion, so GitHub's run list shows "
                "fewer failed merge-group runs than the failed suite runs here"
            )
        self.now = now
        # The end of the window. Without `end` (or with the pages' empty Ends
        # box) it is now; with it, the window is the `days` before that
        # moment. A moment in the future is refused: its days would read as
        # days without failures, not as days not yet lived.
        end = _param(params, "end", "").strip()
        window_to = now
        self.end = ""
        if end:
            parsed = parse_end(end)
            if parsed is None:
                raise FilterRefused(f"end {end!r} is neither a date (2026-11-01) nor a UTC time"
                                    " (2026-11-01T12:00:00Z)")
            if parsed > now:
                raise FilterRefused(f"end {end!r} is in the future; leave Ends empty for a window ending now")
            window_to = parsed
            self.end = iso(parsed)
        self.window_to = window_to
        self.window_from = window_to - timedelta(days=self.days)
        self.previous_from = window_to - timedelta(days=2 * self.days)
        self.has_previous = 2 * self.days <= KEEP_DAYS

    @property
    def suites(self):
        return phases.SUITES if self.suite == "all" else (self.suite,)

    def key(self):
        return (self.days, self.suite, self.repo, self.trigger, self.end)

    def matches(self, fact):
        if fact["suite"] not in self.suites:
            return False
        if self.repo and fact["repo"] != self.repo:
            return False
        return phases.trigger_selected(self.trigger, fact["trigger"])

    def window(self):
        return {
            "days": self.days,
            "suite": self.suite,
            "repo": self.repo or "all",
            "trigger": self.trigger,
            "end": self.end,
            "window_from": iso(self.window_from),
            "window_to": iso(self.window_to),
            "previous_from": iso(self.previous_from) if self.has_previous else "",
        }


# -- the stores ------------------------------------------------------------------

class StoreReadError(Exception):
    """A store or table exists and SQLite cannot read it. The message is
    SQLite's reason, which the page's note carries: "could not be read"
    alone left the 2026-11-22 reader guessing at a missing column."""


class Stores:
    """Read-only connections to the exporter DB and trends.db."""

    def __init__(self, jobs_db, trends_db):
        self.jobs_db = jobs_db
        self.trends_db = trends_db

    @staticmethod
    def _open(path):
        if not path or not os.path.exists(path):
            return None
        try:
            conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error:
            return None
        conn.row_factory = sqlite3.Row
        return conn

    @staticmethod
    def _tables(conn):
        return {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}

    @staticmethod
    def _columns(conn, table):
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}

    def _select_runs(self, conn, table, since, until, exclude_ids=()):
        columns = self._columns(conn, table)
        select = ", ".join(column if column in columns else f"NULL AS {column}" for column in RUN_COLUMNS)
        where = "created_at >= ? AND created_at < ?"
        if table == "jobs":
            where += " AND category = 'e2e'"
        rows = conn.execute(f"SELECT {select} FROM {table} WHERE {where}", (iso(since), iso(until))).fetchall()
        return [dict(row) for row in rows if row["id"] not in exclude_ids]

    def suite_run_rows(self, since, until):
        """(rows, notes): the exporter's live rows, then the archive's rows
        the exporter no longer holds."""
        notes = []
        rows = []
        live_ids = set()
        conn = self._open(self.jobs_db)
        if conn is None:
            notes.append("the workflow exporter's job history is not readable, so only archived runs are shown")
        else:
            try:
                if "jobs" in self._tables(conn):
                    rows = self._select_runs(conn, "jobs", since, until)
                    live_ids = {row["id"] for row in rows}
            except sqlite3.Error as exc:
                notes.append(f"the job history could not be read: {exc}")
            finally:
                conn.close()
        conn = self._open(self.trends_db)
        if conn is not None:
            try:
                if "suite_runs" in self._tables(conn):
                    rows.extend(self._select_runs(conn, "suite_runs", since, until, live_ids))
            except sqlite3.Error as exc:
                notes.append(f"the run archive could not be read: {exc}")
            finally:
                conn.close()
        return rows, notes

    def suite_run_ids(self, since, until):
        """The GitHub run ids of the in-scope suite runs created in
        [since, until), from the exporter's rows and the archive; None when
        neither store could be read. A pull-request-flow or merge-queue suite
        row carries its parent run's id, which is the id its JUnit rows have."""
        ids = set()
        read = False
        for path, table in ((self.jobs_db, "jobs"), (self.trends_db, "suite_runs")):
            conn = self._open(path)
            if conn is None:
                continue
            try:
                if table not in self._tables(conn):
                    continue
                read = True
                where = "created_at >= ? AND created_at < ?" + (" AND category = 'e2e'" if table == "jobs" else "")
                for row in conn.execute(f"SELECT id, run_id, workflow FROM {table} WHERE {where}",
                                        (iso(since), iso(until))):
                    if phases.suite_key(row["workflow"]):
                        ids.add(str(row["run_id"] or row["id"]))
            except sqlite3.Error:
                continue
            finally:
                conn.close()
        return ids if read else None

    def oldest_run(self):
        """created_at of the oldest E2E row either run store holds; None when
        neither holds one."""
        oldest = []
        for path, table, where in ((self.jobs_db, "jobs", " WHERE category = 'e2e'"),
                                   (self.trends_db, "suite_runs", "")):
            conn = self._open(path)
            if conn is None:
                continue
            try:
                if table in self._tables(conn):
                    value = conn.execute(f"SELECT MIN(created_at) FROM {table}{where}").fetchone()[0]
                    if value:
                        oldest.append(value)
            except sqlite3.Error:
                continue
            finally:
                conn.close()
        return min(oldest) if oldest else None

    def oldest_test_day(self):
        """The first day with a stored test result (YYYY-MM-DD); None when
        there is none."""
        conn = self._open(self.trends_db)
        if conn is None:
            return None
        try:
            if "test_runs" not in self._tables(conn):
                return None
            return conn.execute("SELECT MIN(day) FROM test_runs").fetchone()[0]
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def newest_run(self):
        """created_at of the newest workflow run the exporter stored, any
        workflow: when the exporter last saw GitHub. None when unreadable."""
        conn = self._open(self.jobs_db)
        if conn is None:
            return None
        try:
            if "jobs" not in self._tables(conn):
                return None
            return conn.execute("SELECT MAX(created_at) FROM jobs").fetchone()[0]
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def audit_summary(self):
        """The last check against GitHub (ci_observe_audit.py), written next
        to the stores; None when it has not run."""
        folder = os.path.dirname(self.jobs_db or self.trends_db or "")
        return phases.read_audit_summary(os.path.join(folder, phases.AUDIT_FILE_NAME))

    def coverage_document(self, now):
        """The verified coverage watermarks of the trends store, from the
        same status_document the exporter's coverage endpoint serves. The
        ledger is read-only here. A missing store is an unverified document,
        never a fresh timestamp; a store that exists but cannot be read
        raises, because an empty ledger with zero counts would hide the
        failure."""
        import ci_observe_coverage as coverage

        return coverage.status_document_for_path(self.trends_db, now)

    def rollup_passes(self):
        """{job: finished_at} of the hourly rollups' last passes, or None
        when the table could not be read: a read failure is not 'the
        rollup never ran', and it must not turn staleness detection off."""
        conn = self._open(self.trends_db)
        if conn is None:
            return {}
        try:
            if "rollup_passes" not in self._tables(conn):
                return {}
            rows = conn.execute("SELECT job, finished_at FROM rollup_passes")
            return {row["job"]: row["finished_at"] for row in rows}
        except sqlite3.Error as error:
            logger.error("the rollup pass table could not be read: %s", error)
            return None
        finally:
            conn.close()

    def rollup_pending(self):
        """{job: runs its last pass left for the next ones} (the shared
        GitHub budget or the pass's bound stopped its reads); {} when no
        pass recorded one, or the table predates the count."""
        conn = self._open(self.trends_db)
        if conn is None:
            return {}
        try:
            if "rollup_passes" not in self._tables(conn) or "pending" not in self._columns(conn, "rollup_passes"):
                return {}
            rows = conn.execute("SELECT job, pending FROM rollup_passes")
            return {row["job"]: int(row["pending"] or 0) for row in rows}
        except sqlite3.Error as error:
            logger.error("the rollup pass table could not be read: %s", error)
            return {}
        finally:
            conn.close()

    def captures(self):
        """{run id: [(capture id, attempt, suite), ...]} from the registry."""
        conn = self._open(self.jobs_db)
        if conn is None:
            return {}
        try:
            if "captures" not in self._tables(conn):
                return {}
            out = defaultdict(list)
            for row in conn.execute("SELECT capture_id, run_id, run_attempt, suite FROM captures WHERE run_id != ''"):
                out[str(row["run_id"])].append((row["capture_id"], str(row["run_attempt"] or ""), row["suite"] or ""))
            return out
        except sqlite3.Error:
            return {}
        finally:
            conn.close()

    def trends_rows(self, table, where, args, columns="*"):
        """Rows of a trends.db table, [] when the table or file is missing."""
        conn = self._open(self.trends_db)
        if conn is None:
            return None
        try:
            if table not in self._tables(conn):
                return None
            available = self._columns(conn, table)
            if columns != "*":
                columns = ", ".join(column if column in available else f"NULL AS {column}" for column in columns)
            return [dict(row) for row in conn.execute(f"SELECT {columns} FROM {table} WHERE {where}", args)]
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def root_cause_rows(self):
        """(rows, aliases, markers, notes): every root-cause fingerprint
        row, every alias and every job-log lane marker the trends store
        holds. A store or table that is not there reads as no rows with a
        note -- a trends.db from before the fingerprints must not read as a
        store that holds none -- and a table that exists but cannot be read
        raises StoreReadError naming SQLite's reason: a broken read is
        never 'no fingerprints'."""
        conn = self._open(self.trends_db)
        if conn is None:
            return [], [], [], ["the trends store is not readable, so no failed run carries a root-cause id yet"]
        try:
            tables = self._tables(conn)
            if "run_root_causes" not in tables:
                return [], [], [], ["the trends store holds no root-cause fingerprint tables yet,"
                                    " so no failed run carries a root-cause id"]
            # A table the logs pass has not migrated yet lacks scheme 2's
            # columns; its rows are all scheme 1, which the registry counts
            # as earlier-scheme runs and never reads as evidence.
            available = self._columns(conn, "run_root_causes")
            columns = ", ".join(name if name in available else f"NULL AS {name}" for name in (
                "run_id", "suite", "attempt", "rc_tier", "rc_scheme", "rc_id", "phase", "step", "classes",
                "flags", "evidence", "computed_at", "evidence_lines", "source_url"))
            rows = [dict(row) for row in conn.execute(f"SELECT {columns} FROM run_root_causes")]
            aliases = []
            if "rc_aliases" in tables:
                aliases = [dict(row) for row in conn.execute(
                    "SELECT old_id, new_id, reason, at FROM rc_aliases")]
            markers = []
            if "rc_lane_markers" in tables:
                markers = [dict(row) for row in conn.execute(
                    "SELECT run_id, suite, attempt, outcome, at FROM rc_lane_markers")]
            return rows, aliases, markers, []
        except sqlite3.Error as error:
            raise StoreReadError(str(error)) from error
        finally:
            conn.close()

    def _light_rows(self, column, values):
        """(rows, notes): the light run rows (RUN_LIGHT_COLUMNS) whose
        `column` holds one of `values`, from the live job history and the
        archive, dropping the archive's copy of a row the exporter still
        holds (by row id, as suite_run_rows does). A store or table that
        is not there is skipped; one that cannot be read is a note naming
        SQLite's reason, never a silent skip."""
        values = sorted({str(value) for value in values if str(value or "").strip()})
        rows, notes, live_ids = [], [], set()
        if not values:
            return rows, notes
        for path, table in ((self.jobs_db, "jobs"), (self.trends_db, "suite_runs")):
            conn = self._open(path)
            if conn is None:
                continue
            try:
                if table not in self._tables(conn):
                    continue
                columns = self._columns(conn, table)
                select = ", ".join(
                    name if name in columns else f"NULL AS {name}" for name in RUN_LIGHT_COLUMNS)
                for start in range(0, len(values), 400):
                    chunk = values[start:start + 400]
                    marks = ",".join("?" * len(chunk))
                    where = f"{column} IN ({marks})" + (" AND category = 'e2e'" if table == "jobs" else "")
                    for row in conn.execute(f"SELECT {select} FROM {table} WHERE {where}", chunk):
                        if table == "jobs":
                            live_ids.add(str(row["id"]))
                            rows.append(dict(row))
                        elif str(row["id"]) not in live_ids:
                            rows.append(dict(row))
            except sqlite3.Error as error:
                notes.append(f"the {'job history' if table == 'jobs' else 'run archive'}"
                             f" could not be read: {error}")
            finally:
                conn.close()
        return rows, notes

    def run_rows_for(self, run_ids):
        """(rows, notes): the light run rows of the given GitHub run ids,
        from both run stores -- the whole-store side of the root-cause
        registry, which must see runs outside the queried window."""
        return self._light_rows("run_id", run_ids)

    def run_rows_for_shas(self, shas):
        """(rows, notes): the light run rows that tested any of the given
        commits (matched on the stored head SHA), for the registry's
        same-SHA sibling check."""
        return self._light_rows("head_sha", shas)

    def artifact_signatures(self, units):
        """The artifact-log rollup's record of the given suite runs: (indexed,
        rows). `units` maps each (run id, suite) of the window to
        (result, attempt) -- "passed" or "failed", and the attempt the
        result belongs to; a merge-queue run holds three bundles, one per
        suite, so a run is counted per suite. A bundle counts as indexed
        only when the rollup read it at the unit's own attempt: a re-run
        changes the result, and the older attempt's signatures must not be
        counted under the newer result (until the next rollup pass reads
        the new bundle, the run counts as not indexed). A bundle Loki
        rejected lines for is indexed too: its signatures are bundle
        facts. rows are [(signature, kind, phase, run id, suite, lines)]
        of the indexed units. ([], []) when the rollup has indexed nothing
        yet (its tables are absent, or the store does not exist). Raises
        StoreReadError, naming SQLite's reason, when the store or a table
        cannot be read: a read failure is not "no signatures", and the page
        says why."""
        if not units:
            return set(), []
        if not self.trends_db or not os.path.exists(self.trends_db):
            return set(), []
        try:
            conn = sqlite3.connect(f"file:{self.trends_db}?mode=ro", uri=True, timeout=5)
        except sqlite3.Error as error:
            logger.error("the artifact log tables could not be opened: %s", error)
            raise StoreReadError(f"trends.db could not be opened: {error}") from error
        conn.row_factory = sqlite3.Row
        try:
            tables = self._tables(conn)
            if "artifact_logs" not in tables or "artifact_log_signatures" not in tables:
                return set(), []
            # The rollup adds the attempt column when it next opens the
            # store; until then every row is the first attempt's (see
            # ci_observe_logs.stored_attempt). Selecting the column before
            # that made the whole table unreadable after the 2026-11-22
            # deploy, for the hour until the rollup's next pass.
            attempt = "attempt" if "attempt" in self._columns(conn, "artifact_logs") else "'' AS attempt"
            run_ids = sorted({run_id for run_id, _ in units})
            indexed, rows = set(), []
            for start in range(0, len(run_ids), 400):
                chunk = run_ids[start:start + 400]
                marks = ",".join("?" * len(chunk))
                for row in conn.execute(
                        f"SELECT run_id, suite, {attempt} FROM artifact_logs"
                        f" WHERE state IN ('indexed', 'rejected') AND run_id IN ({marks})", chunk):
                    unit = (str(row["run_id"]), row["suite"])
                    if unit in units and units[unit][1] == ((row["attempt"] or "") or "1"):
                        indexed.add(unit)
                for row in conn.execute(
                        "SELECT signature, kind, phase, run_id, suite, lines FROM artifact_log_signatures"
                        f" WHERE run_id IN ({marks})", chunk):
                    unit = (str(row["run_id"]), row["suite"])
                    if unit in indexed:
                        rows.append((row["signature"], row["kind"], row["phase"] or "", unit[0], unit[1],
                                     row["lines"]))
            return indexed, rows
        except sqlite3.Error as error:
            logger.error("the artifact log signature table could not be read: %s", error)
            raise StoreReadError(str(error)) from error
        finally:
            conn.close()


# -- suite-run facts -------------------------------------------------------------

def suite_run_fact(row, captures):
    """One suite run, as every page reads it."""
    workflow = row.get("workflow") or ""
    suite = phases.suite_key(workflow)
    if not suite:
        return None
    if (row.get("failure_reason") or "").lower() == "gate" or workflow.lower().endswith("-gate"):
        return None
    conclusion = (row.get("conclusion") or "").lower()
    timeline = phases.load_timeline(row.get("timeline_json"))
    # The re-run unit the row belongs to (see latest_attempt_facts): a
    # GitHub re-run stores a new row under a new job id whose NAME is the
    # same, so the name tells one execution's attempts from two
    # executions. A leg row's timeline is exactly its own job -- distinct
    # campaign repetitions of one suite are different job names in one
    # run -- while a flow suite row with several jobs (netris) and a row
    # stored before timelines keep the workflow name, which a re-run pair
    # shares too.
    unit = workflow
    if len(timeline) == 1 and (timeline[0].get("name") or "").strip():
        unit = timeline[0]["name"]
    try:
        steps = json.loads(row.get("steps_json") or "[]")
    except (TypeError, ValueError):
        steps = []
    steps = steps if isinstance(steps, list) else []
    timing = phases.run_phases(timeline, steps)
    step_seconds = []
    if timeline:
        for job in timeline:
            for step in job.get("steps") or []:
                seconds = phases.seconds_between(step.get("started_at"), step.get("completed_at"))
                if seconds is not None and step.get("name"):
                    step_seconds.append((step["name"], seconds))
    else:
        for step in steps:
            if isinstance(step, dict) and isinstance(step.get("duration_s"), (int, float)) and step.get("name"):
                step_seconds.append((step["name"], float(step["duration_s"])))
    duration = row.get("duration_s")
    total = timing["total_s"] if timing["total_s"] is not None else (float(duration) if duration else None)
    cause = phases.failure_cause(conclusion, row.get("failed_step"), timeline)
    run_id = str(row.get("run_id") or row.get("id") or "")
    attempt = str(row.get("run_attempt") or 1)
    trigger = phases.trigger_key(row.get("event"), workflow)
    pr = phases.pr_number(row.get("pr_display"), workflow)
    repo = row.get("repo") or ""
    github_url = f"https://github.com/{ORG}/{repo}/actions/runs/{run_id}" if repo and run_id else (row.get("url") or "")
    capture_id = ""
    for candidate, capture_attempt, capture_suite in captures.get(run_id, []):
        if capture_attempt in ("", attempt) and capture_suite in ("", suite):
            capture_id = candidate
            break
    created = phases.parse_time(row.get("created_at"))
    updated = phases.parse_time(row.get("updated_at"))
    details = github_url
    if capture_id:
        details = f"{RUN_PAGE}?orgId=1&var-capture_id={quote(capture_id, safe='')}"
        if created and updated:
            details += f"&from={int(created.timestamp() * 1000)}&to={int(updated.timestamp() * 1000)}"
    return {
        "id": row.get("id"),
        "run_id": run_id,
        "attempt": int(attempt) if attempt.isdigit() else 1,
        "repo": repo,
        "suite": suite,
        "suite_label": phases.suite_label(suite),
        "trigger": trigger,
        "trigger_label": phases.TRIGGER_LABELS.get(trigger, trigger),
        "workflow": workflow,
        "pr": pr,
        "sha": phases.tested_sha(workflow, row.get("head_sha")),
        "created_at": row.get("created_at") or "",
        "created": created,
        "day": (row.get("created_at") or "")[:10],
        "finished_at": row.get("updated_at") or "",
        "conclusion": conclusion,
        "result": phases.result_key(conclusion),
        "total_s": total,
        "queue_s": timing["queue_s"],
        "runner_name": row.get("runner_name") or "",
        "phases": timing["phases"] if timing["measured"] else None,
        "timing_source": timing["source"] if timing["measured"] else "",
        "cause": cause["cause"],
        "cause_label": cause["label"],
        "area": cause["area"],
        "failed_step": cause["step"],
        "failed_phase": cause["phase"],
        "capture_id": capture_id,
        "github_url": github_url,
        "details_url": details,
        "pr_url": f"{PR_PAGE}?var-pr_number={pr}&var-repo={quote(repo, safe='')}" if pr else "",
        "_steps": step_seconds,
        "_unit": unit,
    }


def latest_attempt_facts(facts):
    """One fact per re-run unit, its last attempt. A GitHub re-run stores a
    new row (a new job id) under the same run and job name, and the
    superseded attempt's row stays stored; counting every fact would count
    both attempts of one execution, against _rates' rule that pass rate
    counts each run's last attempt. Distinct campaign repetitions of one
    suite are different job names in one run, so they stay separate; a
    re-run leg shares its name with the attempt it supersedes and collapses
    to the newest attempt."""
    latest = {}
    for fact in facts:
        key = (fact["run_id"], fact.get("_unit") or fact["workflow"])
        kept = latest.get(key)
        if kept is None or (fact["attempt"] or 1) > (kept["attempt"] or 1):
            latest[key] = fact
    return list(latest.values())


# -- the documents ---------------------------------------------------------------

class CIObserveInsights:
    """The insights endpoints. Built once per exporter; reads the stores on
    every uncached request."""

    # "failure_hosts" answers "which machines did the failures live on",
    # one row per host derived from the runner names (see runner_hosts).
    KINDS = ("health", "time", "failures", "tests", "test", "waits", "failure_hosts")

    def __init__(self, jobs_db, trends_db, clock=None):
        self.stores = Stores(jobs_db, trends_db)
        self._clock = clock or (lambda: datetime.now(UTC))
        self._cache = {}
        self._inflight = {}
        self._lock = threading.Lock()
        self._facts_cache = {}
        self._facts_inflight = {}
        self._scan_cache = {}
        self._scan_inflight = {}

    # -- cache -------------------------------------------------------------
    def get_json(self, kind, params):
        if kind not in self.KINDS:
            return {"notes": [f"unknown document {kind!r}"]}
        now = self._clock()
        filters = Filters(params, now)
        extra = tuple(sorted(
            (name, _param(params, name)) for name in ("test", "q", "sort", "limit", "rc_id", "rc_x", "rc_y")
            if _param(params, name)
        ))
        key = (kind, filters.key(), extra)
        while True:
            with self._lock:
                entry = self._cache.get(key)
                if entry and entry[0] > time.monotonic():
                    return entry[1]
                event = self._inflight.get(key)
                leader = event is None
                if leader:
                    event = threading.Event()
                    self._inflight[key] = event
            if not leader:
                event.wait(timeout=60)
                continue
            try:
                self._limit_to_stored_history(filters)
                document = getattr(self, f"_{kind}")(filters, params)
                document.setdefault("notes", [])
                sources, stale = self._freshness(now)
                document["notes"] = (filters.notes + document["notes"] + stale
                                     + self._test_history_notes(kind, filters))
                document["window"] = [filters.window()]
                document["generated_at"] = iso(now)
                # The one row a page's "About these numbers" panel reads: what
                # is counted, over which window, and what is missing.
                try:
                    coverage = self.stores.coverage_document(now)
                except sqlite3.Error as error:
                    # The coverage read fails loudly on its own endpoint. A
                    # page that only embeds it keeps answering, but says the
                    # watermarks could not be read instead of showing an
                    # empty ledger with zero counts.
                    coverage = {
                        "error": str(error),
                        "status": "unverified",
                        "generated_at": document["generated_at"],
                    }
                    document["notes"].append(
                        f"coverage watermarks could not be read: {error}"
                    )
                document["about"] = [{
                    "population": document.get("population", ""),
                    "window": (
                        f"{filters.window_from:%Y-%m-%d %H:%M} to {filters.window_to:%Y-%m-%d %H:%M} UTC"
                    ),
                    "missing": "; ".join(document["notes"]) or "Nothing is missing in this window.",
                    "sources": sources,
                    "generated_at": document["generated_at"],
                    "coverage": coverage,
                }]
                with self._lock:
                    self._cache[key] = (time.monotonic() + CACHE_SECONDS, document)
                    while len(self._cache) > CACHE_MAX_ENTRIES:
                        self._cache.pop(next(iter(self._cache)))
            finally:
                with self._lock:
                    self._inflight.pop(key, None)
                event.set()
            return document

    def _limit_to_stored_history(self, filters):
        """Say when the stores do not reach back to the start of a window,
        and leave 'vs before' empty when they do not hold its span.

        The window itself: a window that starts before the oldest stored
        run (a fresh install, or an end moved into the past) is counted
        over the part the stores hold, and the page says which part,
        instead of passing a short window off as a full one.

        'vs before' compares with the same span just before the window,
        which is only stored once the stores reach back to its start (a day
        of slack). A partly stored span would make every count look like
        growth, and an unstored one like everything new, so the comparison
        is left empty and the page says why -- and, for a window that ends
        now, from when it will be filled."""
        oldest = phases.parse_time(self.stores.oldest_run())
        if oldest is not None and oldest > filters.window_from + timedelta(days=1):
            filters.notes.append(
                f"the stored runs start on {oldest:%Y-%m-%d %H:%M} UTC, after this window's start"
                f" ({filters.window_from:%Y-%m-%d %H:%M} UTC): its numbers cover {oldest:%Y-%m-%d %H:%M} to"
                f" {filters.window_to:%Y-%m-%d %H:%M} UTC only")
        if not filters.has_previous:
            return
        if oldest is not None and oldest <= filters.previous_from + timedelta(days=1):
            return
        filters.has_previous = False
        if oldest is None:
            reason = "the stores hold no run yet"
        elif filters.end:
            # A window ending in the past: the span before it will never be
            # stored if the stores begin after it starts.
            reason = (f"the stored runs start on {oldest:%Y-%m-%d}, after the start of the {filters.days} days"
                      f" before the window ({filters.previous_from:%Y-%m-%d})")
        else:
            ready = oldest + timedelta(days=2 * filters.days - 1)
            reason = (f"the stored runs start on {oldest:%Y-%m-%d}, so the {filters.days} days before the window "
                      f"are stored from {ready:%Y-%m-%d}")
        filters.notes.append(f"'vs before' is empty: {reason}")

    def _test_history_notes(self, kind, filters):
        """Test numbers come from the JUnit reports, stored since the trends
        job first read them; a window reaching further back counts fewer days
        of tests than of runs, and the page says so."""
        if kind not in ("health", "time", "failures", "tests", "test"):
            return []
        first = self.stores.oldest_test_day()
        start = filters.window_from.strftime("%Y-%m-%d")
        if first is None or first <= start:
            return []
        return [f"test results are stored from {first}: the test numbers do not cover {start} to {first}"]

    # -- freshness ---------------------------------------------------------
    def _freshness(self, now):
        """(text, notes): when each source was last written, and a note for
        each source older than its schedule allows."""
        parts, notes = [], []
        newest = phases.parse_time(self.stores.newest_run())
        if newest is None:
            parts.append("Runs: none stored")
        else:
            parts.append(f"Runs: up to {newest:%Y-%m-%d %H:%M} UTC")
            hours = (now - newest).total_seconds() / 3600
            if hours > RUNS_STALE_HOURS:
                notes.append(
                    f"no workflow run has been stored for {hours:.0f} h, so the exporter may not be reading "
                    "GitHub; newer runs are missing"
                )
        passes = self.stores.rollup_passes()
        if passes is None:
            # Unknown is not "never ran": the per-job lines below would
            # say "no pass recorded yet" over a table nobody could read.
            parts.append("Test results, inside-the-tests and error signatures: the rollup pass table could"
                         " not be read, so their freshness is unknown")
        else:
            pending = self.stores.rollup_pending()
            for job, label, noun, timer in (
                ("trends", "Test results", "test results", "ci-observe-trends.timer"),
                ("spans", "Inside the tests", "inside-the-tests numbers", "ci-observe-spans.timer"),
                ("logs", "Error signatures", "error signatures", "ci-observe-logs.timer"),
                ("root_causes", "Root causes", "root-cause fingerprints", "ci-observe-logs.timer"),
            ):
                finished = phases.parse_time(passes.get(job))
                if finished is None:
                    parts.append(f"{label}: no pass recorded yet")
                    continue
                left = pending.get(job) or 0
                parts.append(f"{label}: updated {finished:%Y-%m-%d %H:%M} UTC"
                             + (f", {left:,} runs not read yet" if left else ""))
                if left:
                    notes.append(
                        f"{left:,} runs are not in the {noun} yet: each {timer} pass reads what the shared"
                        " GitHub API budget allows and leaves the rest to the next passes"
                    )
                hours = (now - finished).total_seconds() / 3600
                if hours > ROLLUP_STALE_HOURS:
                    notes.append(
                        f"{noun} were last updated {hours:.0f} h ago ({timer}), so nothing after "
                        f"{finished:%Y-%m-%d %H:%M} UTC is counted"
                    )
        # The daily check against GitHub: what it compared and what differed.
        checked, found = phases.audit_lines(self.stores.audit_summary(), now, "e2e")
        parts.append(checked)
        notes.extend(found)
        return " · ".join(parts), notes

    # -- facts -------------------------------------------------------------
    def _shared_entry(self, cache, inflight, key, produce, ttl, keep):
        """One value per key, produced once: concurrent askers of one key
        wait for the first one's produce() instead of each producing their
        own (a fan-out of documents for one window must not pay the
        window's parse per document). A produce() that returns None -- a
        read that failed -- is not cached, and the next asker produces
        again, which also gives a follower whose leader failed its own
        turn."""
        while True:
            with self._lock:
                now = time.monotonic()
                for stale in [k for k, (expires, _) in cache.items() if expires <= now]:
                    del cache[stale]
                entry = cache.get(key)
                if entry:
                    return entry[1]
                event = inflight.get(key)
                leader = event is None
                if leader:
                    event = threading.Event()
                    inflight[key] = event
            if not leader:
                event.wait(timeout=60)
                continue
            try:
                value = produce()
                if value is not None:
                    with self._lock:
                        cache[key] = (time.monotonic() + ttl, value)
                        while len(cache) > keep:
                            oldest = min(cache, key=lambda k: cache[k][0])
                            del cache[oldest]
            finally:
                with self._lock:
                    inflight.pop(key, None)
                event.set()
            # One produce per leader, whatever came back: a leader whose read
            # failed returns the failure now -- only a follower that waited
            # gets its own turn at producing. Falling through to the loop's
            # top instead would make the leader re-produce forever on a
            # store that cannot be read.
            return value

    def _window_facts(self, since, until):
        """(facts, notes): every suite run created in [since, until), parsed
        once per grid-aligned window (aligned outward, so every document of
        one grid step shares one parse, whatever its population; see
        FACTS_CACHE_SECONDS and FACTS_CACHE_GRID_MINUTES). The facts are
        read-only to their readers. Concurrent askers of one window wait
        for the first one's parse instead of parsing it again."""
        key = (grid_align(since, FACTS_CACHE_GRID_MINUTES),
               grid_align(until, FACTS_CACHE_GRID_MINUTES, up=True))
        facts, notes = self._shared_entry(
            self._facts_cache, self._facts_inflight, key,
            lambda: self._parse_window_facts(*key),
            FACTS_CACHE_SECONDS, FACTS_CACHE_ENTRIES,
        )
        low, high = iso(since), iso(until)
        return [fact for fact in facts if low <= fact["created_at"] < high], list(notes)

    def _parse_window_facts(self, start, end):
        """The parse one window's facts shelf holds: every suite run created
        in the aligned [start, end), as facts, with the stores' own notes."""
        rows, notes = self.stores.suite_run_rows(start, end)
        captures = self.stores.captures()
        facts = latest_attempt_facts(
            [fact for fact in (suite_run_fact(row, captures) for row in rows) if fact is not None])
        return facts, notes

    def _facts(self, filters, since=None, until=None):
        since = since or filters.previous_from
        until = until or filters.window_to
        every, notes = self._window_facts(since, until)
        facts = [fact for fact in every if filters.matches(fact)]
        facts.sort(key=lambda fact: (fact["created_at"], str(fact["id"])))
        current = [fact for fact in facts if fact["created"] and fact["created"] >= filters.window_from]
        previous = [fact for fact in facts if fact["created"] and fact["created"] < filters.window_from]
        return current, previous, notes

    @staticmethod
    def _finished(facts):
        return [fact for fact in facts if fact["result"] in ("passed", "failed", "cancelled")]

    @staticmethod
    def _rates(facts):
        """Pass rate counts each execution's last attempt: a re-run of a
        run-level row replaces its outcome, and a re-run of a suite or leg
        row stores a new row whose superseded sibling latest_attempt_facts
        has already left out of the facts. First-try pass rate counts a
        run someone re-ran as not passing the first time, so the gap between
        the two is the failures a re-run hid."""
        passed = sum(1 for fact in facts if fact["result"] == "passed")
        failed = sum(1 for fact in facts if fact["result"] == "failed")
        cancelled = sum(1 for fact in facts if fact["result"] == "cancelled")
        first_try = sum(1 for fact in facts if fact["result"] == "passed" and (fact["attempt"] or 1) == 1)
        reruns = sum(1 for fact in facts if (fact["attempt"] or 1) > 1)
        passing_times = [fact["total_s"] for fact in facts if fact["result"] == "passed"]
        return {
            "runs": passed + failed + cancelled,
            "passed": passed,
            "failed": failed,
            "cancelled": cancelled,
            "pass_rate": ratio(passed, passed + failed),
            "first_try_pass_rate": ratio(first_try, passed + failed),
            "reruns": reruns,
            "rerun_share": ratio(reruns, passed + failed + cancelled),
            "median_result_s": percentile(passing_times, 0.5),
            "p90_result_s": percentile(passing_times, 0.9),
            "median_queue_s": percentile([fact["queue_s"] for fact in facts], 0.5),
            "queue_measured": sum(1 for fact in facts if fact["queue_s"] is not None),
        }

    def _scan_test_rows(self, since, window_to, columns):
        """The suite-independent reads _test_rows filters in Python, shared
        per window: the raw test_runs rows from the day `since` falls on,
        and the id set of the suite runs in scope around [since, window_to].
        A fan-out of one document per suite pays this once, not once per
        document. None -- a read that failed -- is not cached."""
        rows = self.stores.trends_rows("test_runs", "day >= ?", [since.strftime("%Y-%m-%d")], columns)
        if rows is None:
            return None
        in_scope = self.stores.suite_run_ids(since - timedelta(days=1), window_to + timedelta(days=1))
        if in_scope is None:
            return None
        return {"rows": list(rows), "in_scope": frozenset(in_scope)}

    def _test_rows(self, filters, since=None, columns="*"):
        """test_runs rows in the window (and the previous one), filtered.

        A row counts only when its run is an in-scope suite run. The trends
        job reads the JUnit of every E2E run and files a row under the suite
        its artifact names: Staging, Production and Chart Packaging Smoke call
        the VMaaS full-install workflow, so without this their tests would
        count as VMaaS on the test pages while the run rows leave them out.

        The scan behind the filters is shared by every document of the same
        window (see _scan_test_rows); the rows a document filters are its
        own copies, because the loop below writes into each row."""
        since = since or filters.previous_from
        if columns != "*" and "run_id" not in columns:
            columns = (*columns, "run_id")
        key = (
            grid_align(since, FACTS_CACHE_GRID_MINUTES),
            grid_align(filters.window_to, FACTS_CACHE_GRID_MINUTES, up=True),
            "*" if columns == "*" else tuple(columns),
        )
        shared = self._shared_entry(
            self._scan_cache, self._scan_inflight, key,
            lambda: self._scan_test_rows(since, filters.window_to, columns),
            SCAN_CACHE_SECONDS, SCAN_CACHE_ENTRIES,
        )
        if shared is None:
            return None
        in_scope = shared["in_scope"]
        out = []
        for row in (dict(row) for row in shared["rows"]):
            if str(row.get("run_id") or "") not in in_scope:
                continue
            suite = row.get("suite_key") or phases.suite_key(row.get("workflow")) or ""
            if suite not in filters.suites:
                continue
            if filters.repo and row.get("repo") != filters.repo:
                continue
            trigger = row.get("trigger") or phases.trigger_key("", row.get("workflow"))
            if not phases.trigger_selected(filters.trigger, trigger):
                continue
            row["suite_key"] = suite
            row["trigger"] = trigger
            row["test_key"] = row.get("test_key") or phases.canonical_test_key(row.get("test_id"))
            row["created"] = phases.parse_time(row.get("created_at"))
            out.append(row)
        return out

    # -- health ------------------------------------------------------------
    def _health(self, filters, params):
        current, previous, notes = self._facts(filters)
        finished = self._finished(current)
        rates = self._rates(finished)
        previous_rates = self._rates(self._finished(previous)) if filters.has_previous else {}
        failed = [fact for fact in finished if fact["result"] == "failed"]
        by_area = defaultdict(int)
        for fact in failed:
            by_area[fact["area"]] += 1
        test_rows = self._test_rows(filters, since=filters.window_from, columns=(
            "test_key", "test_id", "suite_key", "workflow", "repo", "trigger", "passed", "source_sha", "day",
            "created_at"))
        flaky, failing = 0, 0
        if test_rows is not None:
            outcomes = defaultdict(lambda: defaultdict(set))
            failing_keys = set()
            for row in test_rows:
                outcomes[(row["suite_key"], row["test_key"])][row.get("source_sha") or ""].add(bool(row["passed"]))
                if not row["passed"]:
                    failing_keys.add((row["suite_key"], row["test_key"]))
            flaky = sum(
                1 for shas in outcomes.values()
                if any(sha and len(results) == 2 for sha, results in shas.items())
            )
            failing = len(failing_keys)
        else:
            notes.append("no per-test rollup is stored yet, so flaky and failing test counts are not measured")
        # Runner hours sum only the runs that have a duration: a run with
        # none is excluded (missing, never zero) and the tile says how many.
        durations = [fact["total_s"] for fact in finished if fact["total_s"] is not None]
        unmeasured = sum(1 for fact in finished if fact["total_s"] is None)
        failed_durations = [fact["total_s"] for fact in failed if fact["total_s"] is not None]
        if unmeasured:
            notes.append(f"{unmeasured} run(s) have no duration and are not in the runner hours")
        runner_seconds = sum(durations)
        failed_seconds = sum(failed_durations)
        tile = {
            **rates,
            "pass_rate_prev": previous_rates.get("pass_rate"),
            "pass_rate_delta": (
                round(rates["pass_rate"] - previous_rates["pass_rate"], 4)
                if rates["pass_rate"] is not None and previous_rates.get("pass_rate") is not None else None
            ),
            "median_result_prev_s": previous_rates.get("median_result_s"),
            "median_result_delta": change(rates["median_result_s"], previous_rates.get("median_result_s")),
            "failures_tests": by_area["Tests"],
            "failures_build": by_area["Build"],
            "failures_install": by_area["OSAC install"],
            "failures_infra": by_area["CI infrastructure"],
            "failures_blocked": by_area["Blocked"],
            "infra_share": ratio(by_area["CI infrastructure"], len(failed)),
            "tests_share": ratio(by_area["Tests"], len(failed)),
            "runner_hours": round(runner_seconds / 3600, 1),
            "failed_runner_hours": round(failed_seconds / 3600, 1),
            "failed_runner_share": ratio(failed_seconds, runner_seconds),
            "flaky_tests": flaky if test_rows is not None else None,
            "failing_tests": failing if test_rows is not None else None,
            "timed_runs": sum(1 for fact in finished if fact["timing_source"] == "timeline"),
        }
        suites = []
        for suite in (*filters.suites, "all") if filters.suite == "all" else filters.suites:
            group = [fact for fact in finished if suite == "all" or fact["suite"] == suite]
            previous_group = [fact for fact in self._finished(previous) if suite == "all" or fact["suite"] == suite]
            group_rates = self._rates(group)
            previous_group_rates = self._rates(previous_group) if filters.has_previous else {}
            group_failed = [fact for fact in group if fact["result"] == "failed"]
            causes = defaultdict(int)
            for fact in group_failed:
                causes[fact["cause"]] += 1
            top = max(causes.items(), key=lambda item: item[1]) if causes else ("", 0)
            suites.append({
                "suite": suite,
                "suite_label": phases.suite_label(suite),
                **group_rates,
                "pass_rate_prev": previous_group_rates.get("pass_rate"),
                "pass_rate_delta": (
                    round(group_rates["pass_rate"] - previous_group_rates["pass_rate"], 4)
                    if group_rates["pass_rate"] is not None and previous_group_rates.get("pass_rate") is not None
                    else None
                ),
                "median_result_prev_s": previous_group_rates.get("median_result_s"),
                "median_result_delta": change(
                    group_rates["median_result_s"], previous_group_rates.get("median_result_s")),
                "top_cause": phases.CAUSE_LABELS.get(top[0], "") if top[0] else "",
                "top_cause_share": ratio(top[1], len(group_failed)),
                "time_url": suite_page(TIME_PAGE, suite, filters),
                "failures_url": suite_page(FAILURES_PAGE, suite, filters),
            })
        daily = self._daily_health(finished, filters)
        return {
            "population": (
                f"VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs created in"
                f" the last {filters.days} days (full-install, pull-request and merge-queue E2E suite runs,"
                " and the Tests workflow's pull-request and push integration runs);"
                f" {FLAKE_POPULATION_NOTE}; GitHub owns pass or fail"
            ),
            "tiles": [tile],
            "suites": suites,
            "daily": daily,
            "causes": self._cause_rows(finished, filters),
            "phases": self._phase_rows(finished, filters),
            "recent_failures": self._failed_runs(failed, limit=15),
            "notes": notes + self._coverage_notes(finished),
        }

    def _daily_health(self, finished, filters):
        days = defaultdict(list)
        for fact in finished:
            days[fact["day"]].append(fact)
        out = []
        for day in sorted(days):
            group = days[day]
            row = {"day": day, **{key: value for key, value in self._rates(group).items() if key != "queue_measured"}}
            for suite in phases.SUITES:
                suite_group = [fact for fact in group if fact["suite"] == suite]
                suite_rates = self._rates(suite_group)
                row[f"{suite}_pass_rate"] = suite_rates["pass_rate"]
                row[f"{suite}_median_s"] = suite_rates["median_result_s"]
                row[f"{suite}_runs"] = suite_rates["runs"]
            out.append(row)
        return out

    def _cause_rows(self, finished, filters):
        """One row per suite (and all), one count column per cause."""
        rows = []
        for suite in (*filters.suites, "all") if filters.suite == "all" else filters.suites:
            group = [
                fact for fact in finished
                if fact["result"] == "failed" and (suite == "all" or fact["suite"] == suite)
            ]
            row = {"category": phases.suite_label(suite), "suite": suite, "failed": len(group)}
            for cause in phases.CAUSE_KEYS:
                row[cause] = sum(1 for fact in group if fact["cause"] == cause)
            for area, key in phases.AREA_KEYS.items():
                row[key] = sum(1 for fact in group if fact["area"] == area)
            rows.append(row)
        return rows

    def _phase_rows(self, finished, filters, result="passed"):
        """One row per suite (and all): the mean seconds a passing run spent
        in each phase, so the segments add up to the mean run."""
        rows = []
        for suite in (*filters.suites, "all") if filters.suite == "all" else filters.suites:
            group = [
                fact for fact in finished
                if fact["phases"] and (result == "all" or fact["result"] == result)
                and (suite == "all" or fact["suite"] == suite)
            ]
            row = {"category": phases.suite_label(suite), "suite": suite, "runs": len(group)}
            for phase in phases.PHASE_KEYS:
                values = [fact["phases"][phase] for fact in group]
                if phase == "queue":
                    values = [fact["queue_s"] for fact in group if fact["queue_s"] is not None]
                row[phase] = mean(values)
            rows.append(row)
        return rows

    @staticmethod
    def _coverage_notes(finished):
        notes = []
        untimed = sum(1 for fact in finished if fact["timing_source"] != "timeline")
        if finished and untimed:
            notes.append(
                f"{untimed} of {len(finished)} runs were stored before job timelines existed: their phases come "
                "from step durations and their wait for a runner is not measured"
            )
        return notes

    def _failed_runs(self, failed, limit=100, test_failures=None):
        rows = []
        for fact in sorted(failed, key=lambda fact: fact["created_at"], reverse=True)[:limit]:
            tests = (test_failures or {}).get((fact["run_id"], fact["suite"]), [])
            rows.append({
                "created_at": fact["created_at"],
                "suite": fact["suite"],
                "suite_label": fact["suite_label"],
                "trigger_label": fact["trigger_label"],
                "repo": fact["repo"],
                "pr": f"#{fact['pr']}" if fact["pr"] else "",
                "pr_url": fact["pr_url"],
                "cause": fact["cause"],
                "cause_label": fact["cause_label"],
                "area": fact["area"],
                "failed_step": fact["failed_step"],
                "failed_tests": len(tests),
                "first_failed_test": tests[0]["name"] if tests else "",
                "message": tests[0]["message"] if tests else "",
                "duration_s": fact["total_s"],
                "run": fact["run_id"],
                "details_url": fact["details_url"],
                "github_url": fact["github_url"],
            })
        return rows

    # -- time --------------------------------------------------------------
    def _time(self, filters, params):
        current, previous, notes = self._facts(filters)
        finished = self._finished(current)
        previous_finished = self._finished(previous)
        passed = [fact for fact in finished if fact["result"] == "passed" and fact["phases"]]
        previous_passed = [fact for fact in previous_finished if fact["result"] == "passed" and fact["phases"]]
        phase_table = []
        total_mean = mean([fact["total_s"] for fact in passed])
        for phase in phases.PHASE_KEYS:
            if phase == "queue":
                values = [fact["queue_s"] for fact in passed if fact["queue_s"] is not None]
                previous_values = [fact["queue_s"] for fact in previous_passed if fact["queue_s"] is not None]
            else:
                values = [fact["phases"][phase] for fact in passed]
                previous_values = [fact["phases"][phase] for fact in previous_passed]
            phase_mean = mean(values)
            phase_table.append({
                "phase": phase,
                "label": phases.PHASE_LABELS[phase],
                "mean_s": phase_mean,
                "median_s": percentile(values, 0.5),
                "p90_s": percentile(values, 0.9),
                "share": ratio(phase_mean or 0, total_mean) if phase_mean is not None else None,
                "mean_prev_s": mean(previous_values) if filters.has_previous else None,
                "delta": change(phase_mean, mean(previous_values)) if filters.has_previous else None,
                "runs": len(values),
            })
        phase_daily = []
        by_day = defaultdict(list)
        for fact in passed:
            by_day[fact["day"]].append(fact)
        for day in sorted(by_day):
            group = by_day[day]
            row = {"day": day, "runs": len(group)}
            for phase in phases.PHASE_KEYS:
                if phase == "queue":
                    row[phase] = mean([fact["queue_s"] for fact in group if fact["queue_s"] is not None])
                else:
                    row[phase] = mean([fact["phases"][phase] for fact in group])
            row["total_s"] = mean([fact["total_s"] for fact in group])
            phase_daily.append(row)
        queue_daily = []
        by_day = defaultdict(list)
        for fact in finished:
            if fact["queue_s"] is not None:
                by_day[fact["day"]].append(fact["queue_s"])
        for day in sorted(by_day):
            queue_daily.append({
                "day": day,
                "median_s": percentile(by_day[day], 0.5),
                "p90_s": percentile(by_day[day], 0.9),
                "runs": len(by_day[day]),
            })
        # Hours sum only runs with a duration; a run without one is
        # excluded (missing, never zero) and the totals say so.
        known = [fact["total_s"] for fact in finished if fact["total_s"] is not None]
        unmeasured = len(finished) - len(known)
        if unmeasured:
            notes.append(f"{unmeasured} run(s) have no duration and are not in the hours")
        total_seconds = sum(known)
        totals = {
            "runs": len(finished),
            "passing_runs": len(passed),
            "runner_hours": round(total_seconds / 3600, 1),
            "failed_hours": round(sum(f["total_s"] for f in finished
                                      if f["result"] == "failed" and f["total_s"] is not None) / 3600, 1),
            "cancelled_hours": round(
                sum(f["total_s"] for f in finished
                    if f["result"] == "cancelled" and f["total_s"] is not None) / 3600, 1),
            "mean_result_s": total_mean,
            "median_result_s": percentile([fact["total_s"] for fact in passed], 0.5),
            "p90_result_s": percentile([fact["total_s"] for fact in passed], 0.9),
            "median_queue_s": percentile([fact["queue_s"] for fact in finished], 0.5),
            "p90_queue_s": percentile([fact["queue_s"] for fact in finished], 0.9),
        }
        totals["failed_share"] = ratio(totals["failed_hours"], totals["runner_hours"])
        return {
            "population": (
                f"passing VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs in"
                f" the last {filters.days} days for the phases and "
                "steps; every finished run for the runner wait and the hours; "
                f"{FLAKE_POPULATION_NOTE}"
            ),
            "phases": self._phase_rows(finished, filters),
            "phase_table": phase_table,
            "phase_daily": phase_daily,
            "queue_daily": queue_daily,
            "steps": self._step_rows(passed, previous_passed, filters),
            "totals": [totals],
            "notes": notes + self._coverage_notes(finished),
        }

    def _step_rows(self, passed, previous_passed, filters):
        """Every step a passing run executed: how long it takes and how much
        of the run it is. Steps of a timeline carry their job; old rows only
        their name."""
        def collect(facts):
            durations = defaultdict(list)
            for fact in facts:
                seen = defaultdict(float)
                for step, seconds in self._fact_steps(fact):
                    seen[step] += seconds
                for step, seconds in seen.items():
                    durations[step].append(seconds)
            return durations

        current = collect(passed)
        before = collect(previous_passed)
        run_mean = mean([fact["total_s"] for fact in passed]) or 0
        rows = []
        for step, values in current.items():
            step_mean = mean(values)
            previous_median = percentile(before.get(step, []), 0.5) if filters.has_previous else None
            median = percentile(values, 0.5)
            phase = phases.step_phase(step)
            rows.append({
                "step": step,
                "phase": phase,
                "phase_label": phases.PHASE_LABELS[phase],
                "runs": len(values),
                "median_s": median,
                "p90_s": percentile(values, 0.9),
                "mean_s": step_mean,
                "share": ratio((step_mean or 0) * len(values) / max(len(passed), 1), run_mean),
                "median_prev_s": previous_median,
                "delta": change(median, previous_median),
                "delta_s": round(median - previous_median, 1) if median is not None and previous_median else None,
            })
        rows.sort(key=lambda row: -((row["mean_s"] or 0) * row["runs"]))
        return rows

    @staticmethod
    def _fact_steps(fact):
        """(step name, seconds) of one run: from its timeline when stored,
        else from the stored step durations."""
        return fact.get("_steps", [])

    # -- failures ------------------------------------------------------------
    def _failures(self, filters, params):
        current, previous, notes = self._facts(filters)
        finished = self._finished(current)
        failed = [fact for fact in finished if fact["result"] == "failed"]
        previous_failed = [fact for fact in self._finished(previous) if fact["result"] == "failed"]
        rc_ids, root_causes, rc_status, rc_coverage, rc_notes = self._root_cause_view(failed, finished, filters)
        notes.extend(rc_notes)
        # The drilldown under each phase label: which root causes this
        # window's failures of that phase were, the top three by count.
        rc_counts = defaultdict(lambda: defaultdict(int))
        for fact in failed:
            rc_id = rc_ids.get((str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"])))
            if rc_id:
                rc_counts[fact["cause"]][rc_id] += 1
        # same_root_cause's two sides resolve here: rc_x/rc_y each name a
        # commit (every failed run of the window that tested it) or one
        # workflow run. Each resolved failed run is one row with its current
        # id, or none and the reason (its status): a side whose runs hold no
        # id is data -- the MCP layer turns it into its verdict -- and a
        # value that is neither a number nor a SHA is a note, the filters'
        # style.
        rc_rows = []
        for lookup, value in (("x", _param(params, "rc_x").strip()),
                              ("y", _param(params, "rc_y").strip())):
            if not value:
                continue
            if RC_SHA_RE.fullmatch(value):
                resolved = [fact for fact in failed if fact["sha"] == value]
            elif value.isdigit():
                resolved = [fact for fact in failed if fact["run_id"] == value]
            else:
                notes.append(f"rc_{lookup} {value!r} is neither a workflow run number nor a"
                             " 40-hex commit; the lookup was ignored")
                continue
            for fact in resolved:
                key = (str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"]))
                status = rc_status.get(key, "not_read")
                rc_rows.append({
                    "lookup": lookup,
                    "run": _run_number(fact["run_id"]),
                    "suite": fact["suite"],
                    "rc_id": rc_ids.get(key),
                    "status": status,
                    "reason": RC_STATUS_REASONS.get(status, ""),
                })
        rc_asked = bool(_param(params, "rc_x").strip() or _param(params, "rc_y").strip())
        test_rows = self._test_rows(filters) or []
        window_day = filters.window_from.strftime("%Y-%m-%d")
        current_tests = [row for row in test_rows if row["day"] >= window_day]
        failures_by_run = defaultdict(list)
        for row in current_tests:
            if not row["passed"]:
                failures_by_run[(str(row["run_id"]), row["suite_key"])].append({
                    "name": phases.describe_test(row["test_key"])["name"],
                    "message": row.get("message") or "",
                })
        by_area = defaultdict(int)
        for fact in failed:
            by_area[fact["area"]] += 1
        causes = []
        rc_rows_by_id = {row["rc_id"]: row for row in root_causes}
        for cause in phases.CAUSE_KEYS:
            count = sum(1 for fact in failed if fact["cause"] == cause)
            before = sum(1 for fact in previous_failed if fact["cause"] == cause)
            if not count and not before:
                continue
            causes.append({
                "cause": cause,
                "label": phases.CAUSE_LABELS[cause],
                "area": phases.CAUSE_AREAS[cause],
                "failures": count,
                "share": ratio(count, len(failed)),
                "previous": before if filters.has_previous else None,
                "delta": count - before if filters.has_previous else None,
                "rc_ids": [
                    {"rc_id": rc_id, "count": rc_count, "auto": rc_rows_by_id[rc_id]["auto"]}
                    for rc_id, rc_count in sorted(
                        rc_counts.get(cause, {}).items(), key=lambda item: (-item[1], item[0]))[:3]
                ],
            })
        causes.sort(key=lambda row: -row["failures"])
        daily = []
        by_day = defaultdict(list)
        for fact in finished:
            by_day[fact["day"]].append(fact)
        for day in sorted(by_day):
            row = {"day": day, "passed": sum(1 for fact in by_day[day] if fact["result"] == "passed")}
            day_failed = [fact for fact in by_day[day] if fact["result"] == "failed"]
            row["failed"] = len(day_failed)
            for cause in phases.CAUSE_KEYS:
                row[cause] = sum(1 for fact in day_failed if fact["cause"] == cause)
            for area, key in phases.AREA_KEYS.items():
                row[key] = sum(1 for fact in day_failed if fact["area"] == area)
            daily.append(row)
        steps = defaultdict(list)
        for fact in failed:
            if fact["failed_step"]:
                steps[fact["failed_step"]].append(fact)
        step_rows = []
        for step, group in steps.items():
            latest = max(group, key=lambda fact: fact["created_at"])
            step_rows.append({
                "step": step,
                "phase_label": phases.PHASE_LABELS.get(phases.step_phase(step), ""),
                "cause_label": latest["cause_label"],
                "failures": len(group),
                "share": ratio(len(group), len(failed)),
                "suites": ", ".join(sorted({fact["suite_label"] for fact in group})),
                "last_failed_at": latest["created_at"],
                "last_run_url": latest["details_url"],
            })
        step_rows.sort(key=lambda row: (-row["failures"], row["step"]))
        tile = {
            "runs": len(finished),
            "failed": len(failed),
            "failure_rate": ratio(len(failed), sum(1 for fact in finished if fact["result"] in ("passed", "failed"))),
            "cancelled": sum(1 for fact in finished if fact["result"] == "cancelled"),
            "tests": by_area["Tests"],
            "build": by_area["Build"],
            "install": by_area["OSAC install"],
            "infra": by_area["CI infrastructure"],
            "blocked": by_area["Blocked"],
            "failed_prev": len(previous_failed) if filters.has_previous else None,
        }
        tests = self._test_summaries(test_rows, filters)
        failing = [row for row in tests if row["failed"]]
        failing.sort(key=lambda row: (-row["failed"], -(row["fail_rate"] or 0), row["test"]))
        messages = defaultdict(lambda: {"count": 0, "tests": set(), "last_seen": "", "example": "", "run": ""})
        for row in current_tests:
            if row["passed"] or not row.get("message"):
                continue
            signature = message_signature(row["message"])
            entry = messages[signature]
            entry["count"] += 1
            entry["tests"].add(row["test_key"])
            if (row.get("created_at") or "") > entry["last_seen"]:
                entry["last_seen"] = row.get("created_at") or ""
                entry["example"] = row["message"]
                entry["run"] = str(row["run_id"])
        message_rows = [
            {
                "message": signature,
                "example": entry["example"],
                "count": entry["count"],
                "tests": len(entry["tests"]),
                "last_seen": entry["last_seen"],
                "run": entry["run"],
            }
            for signature, entry in messages.items()
        ]
        message_rows.sort(key=lambda row: (-row["count"], row["message"]))
        if not test_rows:
            notes.append("no per-test rollup is stored for this window, so failing tests and messages are empty")
        signature_rows, signature_notes = self._artifact_signature_rows(finished, filters)
        notes.extend(signature_notes)
        document = {
            "population": (
                f"failed VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs in the"
                f" last {filters.days} days; a run's cause is the "
                f"phase of its first failed step; {FLAKE_POPULATION_NOTE}"
            ),
            "tiles": [tile],
            "by_suite": self._cause_rows(finished, filters),
            "daily": daily,
            "causes": causes,
            "steps": step_rows,
            "signatures": signature_rows,
            "root_causes": root_causes,
            "root_cause_coverage": [rc_coverage] if rc_coverage else [],
            "runs": self._failed_runs(failed, limit=100, test_failures=failures_by_run),
            "tests": failing[:100],
            "flaky": sorted(
                (row for row in tests if row["flaky_shas"]),
                key=lambda row: (-row["flaky_shas"], -row["failed"], row["test"]),
            )[:100],
            "messages": message_rows[:50],
            "notes": notes,
        }
        if rc_asked:
            document["rc_rows"] = rc_rows
        asked_id = _param(params, "rc_id").strip()
        if asked_id:
            document["rc_lookup"] = [self._rc_lookup(asked_id, root_causes)]
        return document

    def _rc_lookup(self, rc_id, root_causes):
        """What one asked id is: an id of the current registry, or the
        current ids the runs it named carry now (an earlier scheme's id,
        through rc_aliases), or neither."""
        if any(row["rc_id"] == rc_id for row in root_causes):
            return {"rc_id": rc_id, "current": True, "replaced_by": []}
        try:
            _rows, aliases, _markers, _notes = self.stores.root_cause_rows()
        except StoreReadError:
            aliases = []
        replaced_by = sorted({row["new_id"] for row in aliases if row["old_id"] == rc_id})
        return {"rc_id": rc_id, "current": False, "replaced_by": replaced_by}

    # -- failure hosts -------------------------------------------------------
    #
    # Why this document: the December 9-12 build failures lived on exactly
    # six of the fifteen runner hosts, and finding that took a day of log
    # forensics. It must be one question. The rows are HOST level -- the
    # part of a fleet runner name before the first "-runner-" (see
    # runner_hosts) -- not the runner instance, because a host is the
    # thing one machine's sickness shows up on, whatever runner on it ran
    # the job; the pass rate next to the failures says whether the host
    # was broken or merely busy.

    def _failure_hosts(self, filters, params):
        current, previous, notes = self._facts(filters)
        finished = self._finished(current)
        failed = [fact for fact in finished if fact["result"] == "failed"]
        population = (
            f"VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs in the"
            f" last {filters.days} days, grouped by the host their runner names come from (the part"
            f" before '-runner-'); {FLAKE_POPULATION_NOTE}; GitHub owns pass or fail"
        )
        rc_id = _param(params, "rc_id").strip()
        if rc_id:
            # The drilldown from a registry row's host-bound facet: only the
            # runs holding one root cause. The store's own notes say when
            # ids cannot be read at all; a readable store whose window holds
            # no run under the id owes the note naming the id -- a filter
            # that matches nothing is a note, never an empty answer that
            # looks like "no failures".
            held_ids, registry, _status, _coverage, rc_notes = self._root_cause_view(failed, finished, filters)
            notes.extend(rc_notes)
            wanted = {rc_id}
            lookup = self._rc_lookup(rc_id, registry)
            if not lookup["current"] and lookup["replaced_by"]:
                wanted = set(lookup["replaced_by"])
                notes.append(f"{rc_id} is an earlier scheme's id; its runs now carry"
                             f" {', '.join(lookup['replaced_by'])}")
            finished = [fact for fact in finished
                        if held_ids.get((str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"])))
                        in wanted]
            if not finished:
                notes.append(f"root cause {rc_id!r} is held by no failed run in this window")
            population += f", narrowed to the runs holding root cause {rc_id}"
        groups = defaultdict(list)
        unnamed = 0
        for fact in finished:
            hosts = runner_hosts(fact.get("runner_name") or "")
            if not hosts:
                # A run with no runner recorded (stored before runner names
                # were, or never claimed a runner) is missing data, not a
                # zero: it still belongs to the window, under a row that
                # names what it is.
                unnamed += 1
                hosts = [""]
            for host in hosts:
                groups[host].append(fact)
        if unnamed:
            notes.append(f"{unnamed} of {len(finished)} finished runs have no runner recorded;"
                         " they are grouped under the empty host")
        multi = sum(1 for fact in finished if len(runner_hosts(fact.get("runner_name") or "")) > 1)
        if multi:
            notes.append(f"{multi} run(s) carried jobs on several hosts (several runner names); each"
                         " counts once on every host it ran on, so the host rows can sum to more than"
                         " the window's runs")
        rows = []
        for host, group in sorted(groups.items()):
            rates = self._rates(group)
            group_failed = [fact for fact in group if fact["result"] == "failed"]
            # The cause and area columns _health's cause table carries, one
            # count per top-level cause (a failed run has exactly one).
            row = {
                "host": host,
                "failed": rates["failed"],
                "runs": rates["runs"],
                "pass_rate": rates["pass_rate"],
                "share_of_failures": ratio(rates["failed"], len(failed)),
            }
            for cause in phases.CAUSE_KEYS:
                row[cause] = sum(1 for fact in group_failed if fact["cause"] == cause)
            for area, key in phases.AREA_KEYS.items():
                row[key] = sum(1 for fact in group_failed if fact["area"] == area)
            rows.append(row)
        rows.sort(key=lambda row: (-row["failed"], row["host"]))
        return {
            "population": population,
            "totals": {
                "hosts": len(rows),
                "runs": len(finished),
                "failed": sum(1 for fact in finished if fact["result"] == "failed"),
                "cancelled": sum(1 for fact in finished if fact["result"] == "cancelled"),
            },
            "hosts": rows,
            "notes": notes,
        }

    # A signature in fewer failed runs than this ranks after the rest: one
    # run in three is a third of a small window, and is still one run.
    SIGNATURE_MIN_FAILED_RUNS = 2

    def _artifact_signature_rows(self, finished, filters, limit=50):
        """(rows, notes): the error signatures of this window's runs, ranked
        by how much more often failed runs show them than passing ones: the
        share of the indexed failed runs that show a signature minus the
        share of the indexed passing runs that do. Raw counts would not do:
        when most runs fail, noise that every run logs has more failed runs
        than any cause. A signature is one row whatever phase each failed
        run stopped in (the phase column names the most common): grouping
        by phase put every passing run, which has none, in a row of its
        own. The notes say when the answer is not available, and how many
        of the window's runs it covers."""
        units = {}
        facts = {}
        for fact in finished:
            if fact["result"] not in ("passed", "failed"):
                continue
            unit = (str(fact["run_id"]), fact["suite"])
            # A re-run leaves a suite row per attempt behind; the unit's
            # result and attempt are the latest one's, or the older
            # attempt's signatures would count under the newer result.
            held = facts.get(unit)
            if held is None or (fact["attempt"] or 1, fact["created_at"] or "") > \
                    (held["attempt"] or 1, held["created_at"] or ""):
                facts[unit] = fact
        for unit, fact in facts.items():
            units[unit] = (fact["result"], str(fact["attempt"] or 1))
        try:
            indexed, stored = self.stores.artifact_signatures(units)
        except StoreReadError as error:
            return [], [f"the artifact log signature table could not be read ({error}), so the error"
                        " signatures of this window are unknown"]
        if not indexed and not units:
            return [], ["the artifact log rollup has indexed no bundle of this window yet, so no error"
                        " signatures are known (ci-observe-logs.timer)"]
        # With runs but none indexed at its own attempt -- the rollup never
        # ran, has not reached these runs yet, or read their bundles at an
        # older attempt of a re-run -- the coverage note below says so,
        # which is the honest answer; "no signatures are known" alone would
        # hide the runs it failed to cover.
        total = {result: sum(1 for value in units.values() if value[0] == result) for result in ("failed", "passed")}
        covered = {result: sum(1 for unit in indexed if units[unit][0] == result) for result in ("failed", "passed")}
        notes = []
        if covered != total:
            notes.append(f"the error signatures cover {covered['failed']} of {total['failed']} failed and"
                         f" {covered['passed']} of {total['passed']} passing suite runs of this window; the"
                         " others have no indexed bundle yet or none at all")
        if not covered["passed"]:
            notes.append("no passing run of this window has an indexed bundle, so the ranking cannot tell a"
                         " cause from the noise every run logs")
        grouped = {}
        for signature, kind, phase, run_id, suite, lines in stored:
            entry = grouped.setdefault((signature, kind), {"failed": set(), "passed": set(), "lines": 0,
                                                           "phases": defaultdict(int)})
            unit = (run_id, suite)
            entry[units[unit][0]].add(unit)
            if units[unit][0] == "failed":
                entry["lines"] += lines
                entry["phases"][phase or "other"] += 1
        rows = []
        for (signature, kind), entry in grouped.items():
            if not entry["failed"]:
                continue
            failed_share = len(entry["failed"]) / covered["failed"] if covered["failed"] else None
            passing_share = len(entry["passed"]) / covered["passed"] if covered["passed"] else None
            score = (failed_share or 0) - (passing_share or 0)
            examples = sorted(entry["failed"], key=lambda unit: facts[unit]["created_at"], reverse=True)[:3]
            created = [facts[unit]["created_at"] for unit in entry["failed"] if facts[unit]["created_at"]]
            started = [phases.parse_time(facts[unit]["created_at"]) for unit in examples]
            ended = [phases.parse_time(facts[unit]["finished_at"] or facts[unit]["created_at"]) for unit in examples]
            started = [moment for moment in started if moment]
            ended = [moment for moment in ended if moment]
            rows.append({
                "signature": signature, "kind": kind,
                "phase": max(entry["phases"].items(), key=lambda item: (item[1], item[0]))[0],
                "failed_runs": len(entry["failed"]), "passing_runs": len(entry["passed"]),
                "failed_share": round(failed_share, 4) if failed_share is not None else None,
                "passing_share": round(passing_share, 4) if passing_share is not None else None,
                "score": round(score, 4),
                "failed_lines": entry["lines"],
                "first_seen": min(created) if created else "",
                "last_seen": max(created) if created else "",
                "runs": [run_id for run_id, _ in examples],
                # The example runs' lines: the run is structured metadata on
                # them (a filter after the selector), and they are stamped
                # inside the run, so this range holds them all. The drill-
                # down selects runs, not the signature: Loki's copy of the
                # normalization can lag a change to it.
                "logs_query": '{source="artifact"} | run_id=~"%s"' % "|".join(
                    run_id.replace('"', "") for run_id, _ in examples),
                "logs_from": iso(min(started) - timedelta(hours=2)) if started else "",
                "logs_to": iso(max(ended) + timedelta(hours=2)) if ended else "",
            })
        rows.sort(key=lambda row: (row["failed_runs"] < self.SIGNATURE_MIN_FAILED_RUNS, -row["score"],
                                   -row["failed_runs"], row["signature"]))
        return rows[:limit], notes

    # -- root-cause fingerprints ---------------------------------------------
    #
    # The logs pass fingerprints every failed run from its failing step's
    # own job log (rc_fingerprint.py writes the ids); this half reads them:
    # the same failure is the same id, and the registry says since when, on
    # which machines, whether the same commit passed elsewhere, and what
    # lines the id was read from. Only ids of the current scheme count: a
    # run still holding an id of an earlier scheme, or none, is counted
    # with the reason, never shown under another id.

    def _root_cause_view(self, failed, finished, filters):
        """(ids, rows, status, coverage, notes): each window failed run's
        current id at its own attempt (None when it holds none), keyed
        (run id, suite, attempt); the registry rows of the ids this
        window's failures hold, each failed run's status
        ("fingerprinted", an rc_fingerprint.LANE_OUTCOMES key,
        "older_scheme" or "not_read"), the coverage counts, and the notes
        the reads owe. A store or table that is not there is no rows with a
        note; a read that fails is a note naming the reason, never a guess
        displayed as an answer."""
        notes = []
        try:
            stored, _aliases, markers, read_notes = self.stores.root_cause_rows()
            notes.extend(read_notes)
            current = [row for row in stored
                       if _rc_number(row, "rc_scheme") == rc_fingerprint.SCHEME
                       and _rc_number(row, "rc_tier") == rc_fingerprint.TIER]
            ids, status = self._root_cause_status(failed, stored, current, markers)
            coverage = _rc_coverage(failed, status)
            notes.extend(_rc_coverage_notes(coverage))
            if not current:
                return ids, [], status, coverage, notes
            rows, own = self._root_cause_registry(failed, finished, filters, current)
            return ids, rows, status, coverage, notes + own
        except StoreReadError as error:
            return {}, [], {}, None, notes + [
                f"the root-cause fingerprints could not be read ({error}), so which failures share"
                " a root cause is unknown"]

    def run_root_causes(self, run_id, attempt, suites):
        """The root cause of one failed run's attempt, per suite: its
        current id with the failing step, the error classes, the lines they
        were read from and the failing step's log URL -- or, with no id,
        the status and the reason, the same reading Why runs fail counts
        (see _root_cause_status). (rows, notes); a read that fails is a
        note naming SQLite's reason, never "no root cause"."""
        failed = [{"run_id": str(run_id), "suite": suite, "attempt": str(attempt)} for suite in suites]
        try:
            stored, _aliases, markers, notes = self.stores.root_cause_rows()
            current = [row for row in stored
                       if _rc_number(row, "rc_scheme") == rc_fingerprint.SCHEME
                       and _rc_number(row, "rc_tier") == rc_fingerprint.TIER]
            ids, status = self._root_cause_status(failed, stored, current, markers)
            by_unit = {(str(row["run_id"]), str(row["suite"]), _rc_attempt(row["attempt"])): row for row in current}
            rows = []
            for fact in failed:
                key = (fact["run_id"], fact["suite"], _rc_attempt(fact["attempt"]))
                row = by_unit.get(key) if ids[key] else None
                lines = _rc_json(row, "evidence_lines", list) if row else []
                rows.append({
                    "suite": fact["suite"],
                    "rc_id": ids[key] or "",
                    "status": status[key],
                    "reason": RC_STATUS_REASONS[status[key]],
                    "step": row["step"] if row else "",
                    "classes": ", ".join(_rc_json(row, "classes", list)) if row else "",
                    "evidence": lines[0] if lines else "",
                    "source_url": (row.get("source_url") or "") if row else "",
                })
            return rows, notes
        except StoreReadError as error:
            return [], [f"the root-cause fingerprints could not be read ({error}), so this run's root cause"
                        " is unknown"]

    @staticmethod
    def _root_cause_status(failed, stored, current, markers):
        """(ids, status) of the window's failed runs, keyed (run id, suite,
        attempt) and read at each fact's own attempt -- never collapsed per
        (run, suite): two suite legs of one run can hold different ids, and
        collapsing them would count one leg's failure under the other's id."""
        current_by_unit = {(str(row["run_id"]), str(row["suite"]), _rc_attempt(row["attempt"])): row["rc_id"]
                           for row in current}
        any_by_unit = {(str(row["run_id"]), str(row["suite"]), _rc_attempt(row["attempt"])) for row in stored}
        marker_by_unit = {(str(row["run_id"]), str(row["suite"]), _rc_attempt(row["attempt"])): row["outcome"]
                          for row in markers}
        ids, status = {}, {}
        for fact in failed:
            key = (str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"]))
            ids[key] = current_by_unit.get(key)
            if ids[key]:
                status[key] = "fingerprinted"
            elif marker_by_unit.get(key) in rc_fingerprint.LANE_OUTCOMES:
                status[key] = marker_by_unit[key]
            elif key in any_by_unit:
                status[key] = "older_scheme"
            else:
                status[key] = "not_read"
        return ids, status

    def _root_cause_registry(self, failed, finished, filters, current):
        """(rows, notes) over the current-scheme rows; see _root_cause_view.
        Raises StoreReadError when a row this answer leans on is not what
        its DDL promises."""
        notes = []
        # ONE membership rule, window and whole store alike: a failed
        # suite-run execution holds the id its own attempt's fingerprint
        # row names. The window side reads each failed fact's id at the
        # fact's own attempt; the whole-store side below counts every
        # failed execution row that holds the id, superseded attempts
        # included. The window's facts are a subset of those executions,
        # so an id's whole-store count can never fall below its window
        # count, and its first/last-seen spans are never empty for an id
        # the window holds -- the two sides used to disagree (the window
        # counted per fact, the store per run-and-suite latest attempt,
        # and a run whose legs held different ids at different attempts
        # showed a window count over an empty whole-store count).
        row_of = {(str(row["run_id"]), str(row["suite"]), _rc_attempt(row["attempt"])): row
                  for row in current}
        window_counts = defaultdict(int)
        for fact in failed:
            row = row_of.get((str(fact["run_id"]), fact["suite"], _rc_attempt(fact["attempt"])))
            if row is not None:
                window_counts[row["rc_id"]] += 1
        window_ids = sorted(window_counts)
        rows_by_id, units_by_id = defaultdict(list), defaultdict(set)
        for row in current:
            unit = (str(row["run_id"]), str(row["suite"]))
            rows_by_id[row["rc_id"]].append(row)
            units_by_id[row["rc_id"]].add(unit)
        if not window_ids:
            return [], notes

        # The whole-store side: every run-store row of every unit the
        # window's ids touch, read light (RUN_LIGHT_COLUMNS) from both
        # stores, so a run outside the queried window still counts toward
        # the id's first_seen and counts.
        scan = sorted({unit[0] for rc_id in window_ids for unit in units_by_id[rc_id]})
        light_rows, light_notes = self.stores.run_rows_for(scan)
        notes.extend(light_notes)
        executions_by_unit = defaultdict(list)
        for row in light_rows:
            info = _run_unit_info(row)
            if info is not None:
                executions_by_unit[(info["run_id"], info["suite"])].append(info)
        members_by_id, orphans = defaultdict(list), 0
        for rc_id in window_ids:
            for unit in sorted(units_by_id[rc_id]):
                infos = executions_by_unit.get(unit)
                if not infos:
                    # The run stores no longer hold the run a fingerprint
                    # names: missing is said, never silently skipped.
                    orphans += 1
                    continue
                for info in infos:
                    if info["result"] != "failed":
                        continue  # an execution that passed holds no id
                    row = row_of.get((info["run_id"], info["suite"], str(info["attempt"])))
                    if row is None or row["rc_id"] != rc_id:
                        continue
                    members_by_id[rc_id].append((info, row))
        if orphans:
            notes.append(f"{orphans} root-cause fingerprint row(s) name runs the run stores"
                         " no longer hold; they are left out of the registry")

        # The same-commit sibling pool: every run that tested a commit one
        # of the ids failed on -- from the stores, plus the window's own
        # facts (their tested commit is the parsed one, not the stored head).
        shas_by_id, scan_shas = {}, set()
        for rc_id in window_ids:
            shas = {info["sha"] for info, _ in members_by_id[rc_id] if info["sha"]}
            shas |= {info["head_sha"] for info, _ in members_by_id[rc_id] if info["head_sha"]}
            shas_by_id[rc_id] = shas
            scan_shas |= shas
        sibling_rows, sibling_notes = self.stores.run_rows_for_shas(scan_shas)
        notes.extend(sibling_notes)
        siblings = {}
        for fact in finished:
            info = _fact_unit_info(fact)
            siblings.setdefault((info["run_id"], info["suite"]), info)
        for row in sibling_rows:
            info = _run_unit_info(row)
            if info is None:
                continue
            unit = (info["run_id"], info["suite"])
            held = siblings.get(unit)
            if held is None or (info["attempt"], info["created_at"]) > (held["attempt"], held["created_at"]):
                siblings[unit] = info
        # The hosts that ran any suite run in the window: what "every
        # host" means for an id seen in it.
        window_hosts = {host for fact in finished for host in (runner_hosts(fact.get("runner_name") or "") or [""])}
        facts_by_unit = {(fact["run_id"], fact["suite"]): fact for fact in failed}
        bundle_context = self._bundle_context(members_by_id)

        rows = []
        for rc_id in window_ids:
            members = members_by_id[rc_id]
            # The id's own failed runs, by run: the sibling comparison must
            # not hold them -- one run can hold a failed leg with this id
            # and a passing leg of the same commit beside it, and that pass
            # is not "elsewhere".
            member_runs = {info["run_id"] for info, _ in members}
            failed_hosts = sorted({host for info, _ in members
                                   for host in (runner_hosts(info["runner_name"]) or [""])})
            same_commit = [info for info in siblings.values()
                           if info["run_id"] not in member_runs
                           and (info["sha"] in shas_by_id[rc_id] or info["head_sha"] in shas_by_id[rc_id])]
            host_bound = _host_bound(failed_hosts, sorted(window_hosts | set(failed_hosts)), same_commit)
            newest_member = max(members, key=lambda member: (member[0]["created_at"] or "",
                                                             member[0]["run_id"]), default=None)
            newest = newest_member[0] if newest_member else None
            example_fact = facts_by_unit.get((newest["run_id"], newest["suite"])) if newest else None
            example_pass = host_bound.pop("example_pass")
            representative = max(rows_by_id[rc_id], key=lambda row: (row["computed_at"] or "",
                                                                    str(row["run_id"]), str(row["suite"])))
            classes = _rc_json(representative, "classes", list)
            evidence_lines = _rc_json(representative, "evidence_lines", list)
            newest_row = dict(newest_member[1]) if newest_member else {}
            created = sorted({info["created_at"] for info, _ in members if info["created_at"]})
            last_seen = created[-1] if created else ""
            last = phases.parse_time(last_seen)
            hosts, suites, prs = defaultdict(int), defaultdict(int), set()
            for info, _row in members:
                for host in (runner_hosts(info["runner_name"]) or [""]):
                    hosts[host] += 1
                suites[info["suite"]] += 1
                if info["pr"]:
                    prs.add(int(info["pr"]))
            rows.append({
                "rc_id": rc_id,
                "tier": rc_fingerprint.TIER,
                "scheme": rc_fingerprint.SCHEME,
                "auto": any(str(token).startswith("auto.") for token in classes),
                "phase": representative["phase"] or "",
                "step": representative["step"] or "",
                "classes": classes,
                "evidence_lines": evidence_lines,
                "evidence": evidence_lines[0] if evidence_lines else "",
                "facts": _rc_facts([row for _info, row in members]),
                "count": len(members),
                "current_count": window_counts[rc_id],
                "first_seen": created[0] if created else "",
                "last_seen": last_seen,
                "still_active": last is not None and last >= filters.now - timedelta(hours=RC_ACTIVE_HOURS),
                "hosts": {host: hosts[host] for host in sorted(hosts)},
                "host_bound": host_bound,
                "host_bound_summary": host_bound["summary"],
                "bundle_context": bundle_context.get(rc_id, []),
                "bundle_context_summary": _bundle_context_summary(bundle_context.get(rc_id, []), len(members)),
                "example_runs": {
                    "failed": [_run_number(newest["run_id"])] if newest else [],
                    "passed_same_sha": [_run_number(example_pass["run_id"])] if example_pass else [],
                },
                "run": _run_number(newest["run_id"]) if newest else None,
                "details_url": example_fact["details_url"] if example_fact else None,
                "source_url": newest_row.get("source_url") or "",
                "affected_prs": sorted(prs),
                "suites": {suite: suites[suite] for suite in sorted(suites)},
            })
        rows.sort(key=lambda row: (-row["current_count"], row["rc_id"]))
        return rows, notes

    def _bundle_context(self, members_by_id):
        """{rc_id: [{signature, runs}]}: the artifact-bundle signatures most
        of an id's failed runs show, the top three by how many of them do.
        Context beside the id, never part of it: a bundle is the cluster's
        view and holds what every cluster logs. A bundle store that cannot
        be read leaves the context empty; the signature table's own notes
        say why. Members are read per attempt -- the rollup indexes a
        bundle at its own attempt, and two attempts of one suite run can
        hold different ids -- so one attempt's signatures never answer for
        another's."""
        member_keys = {rc_id: {(info["run_id"], info["suite"], str(info["attempt"]))
                               for info, _ in members}
                       for rc_id, members in members_by_id.items()}
        counts_by_id = defaultdict(lambda: defaultdict(int))
        for attempt in sorted({key[2] for keys in member_keys.values() for key in keys}):
            units = {key[:2]: ("failed", attempt)
                     for keys in member_keys.values() for key in keys if key[2] == attempt}
            try:
                _indexed, rows = self.stores.artifact_signatures(units)
            except StoreReadError:
                return {}
            shown_by_signature = defaultdict(set)
            for signature, _kind, _phase, run_id, suite, _lines in rows:
                shown_by_signature[signature].add((run_id, suite, attempt))
            for rc_id, keys in member_keys.items():
                for signature, shown in shown_by_signature.items():
                    overlap = len(shown & keys)
                    if overlap:
                        counts_by_id[rc_id][signature] += overlap
        return {rc_id: [{"signature": signature, "runs": count}
                        for signature, count in sorted(counts_by_id[rc_id].items(),
                                                       key=lambda item: (-item[1], item[0]))[:3]]
                for rc_id in member_keys}

    # -- tests -------------------------------------------------------------
    def _test_summaries(self, rows, filters):
        """One row per (suite, test) over the window, with the previous
        window's median for the trend."""
        window_day = filters.window_from.strftime("%Y-%m-%d")
        groups = defaultdict(lambda: {"current": [], "previous": []})
        for row in rows:
            bucket = "current" if row["day"] >= window_day else "previous"
            groups[(row["suite_key"], row["test_key"])][bucket].append(row)
        total_time = sum(
            row["duration_s"] or 0 for group in groups.values() for row in group["current"]
        )
        summaries = []
        for (suite, key), group in groups.items():
            current = group["current"]
            if not current:
                continue
            durations = [row["duration_s"] for row in current]
            failures = [row for row in current if not row["passed"]]
            shas = defaultdict(set)
            for row in current:
                if row.get("source_sha"):
                    shas[row["source_sha"]].add(bool(row["passed"]))
            median = percentile(durations, 0.5)
            previous_median = percentile([row["duration_s"] for row in group["previous"]], 0.5)
            last_failure = max(failures, key=lambda row: row.get("created_at") or "") if failures else None
            labels = phases.describe_test(key)
            summaries.append({
                "test_key": key,
                "test": labels["name"],
                "group": labels["group"],
                "suite": suite,
                "suite_label": phases.suite_label(suite),
                "runs": len(current),
                "passed": len(current) - len(failures),
                "failed": len(failures),
                "fail_rate": ratio(len(failures), len(current)),
                "flaky_shas": sum(1 for results in shas.values() if len(results) == 2),
                "median_s": median,
                "p90_s": percentile(durations, 0.9),
                "mean_s": mean(durations),
                "total_s": round(sum(value or 0 for value in durations), 1),
                "share": ratio(sum(value or 0 for value in durations), total_time),
                "median_prev_s": previous_median if filters.has_previous else None,
                "delta": change(median, previous_median) if filters.has_previous else None,
                "last_failed_at": (last_failure or {}).get("created_at") or "",
                "last_message": (last_failure or {}).get("message") or "",
                "test_url": test_url(key, filters, suite),
            })
        return summaries

    def _tests(self, filters, params):
        rows = self._test_rows(filters)
        if rows is None:
            return {"tests": [], "options": [], "notes": ["no per-test rollup has been written yet"]}
        tests = self._test_summaries(rows, filters)
        query = _param(params, "q").strip().lower()
        if query:
            tests = [row for row in tests if query in row["test_key"].lower() or query in row["test"].lower()]
        sort = _param(params, "sort", "time").strip().lower()
        orders = {
            "time": lambda row: (-(row["total_s"] or 0), row["test"]),
            "failures": lambda row: (-row["failed"], -(row["fail_rate"] or 0), row["test"]),
            "flaky": lambda row: (-row["flaky_shas"], -row["failed"], row["test"]),
            "slower": lambda row: (-(row["delta"] if row["delta"] is not None else -9), row["test"]),
            "slowest": lambda row: (-(row["median_s"] or 0), row["test"]),
            "name": lambda row: (row["group"], row["test"]),
        }
        tests.sort(key=orders.get(sort, orders["time"]))
        try:
            limit = max(1, min(int(_param(params, "limit", "500")), 2000))
        except ValueError:
            limit = 500
        options = [
            {"text": f"{row['suite_label']} · {row['group']} · {row['test']}",
             "value": phases.test_link_value(row["test_key"])}
            for row in sorted(tests, key=orders["time"])
        ]
        return {
            "population": (
                f"tests of VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS suite runs in"
                f" the last {filters.days} days, from the JUnit "
                f"artifacts; a skipped test is not a run; {FLAKE_POPULATION_NOTE}"
            ),
            "tests": tests[:limit],
            "options": options,
            "notes": [] if tests else ["no test matches this window and filter"],
        }

    def _resolve_test(self, rows, wanted):
        """The canonical key the page asked for: exact, then by its canonical
        form, then the one test whose key contains the text."""
        keys = {row["test_key"] for row in rows}
        if wanted in keys:
            return wanted, ""
        if wanted.startswith("~"):
            key = phases.test_for_link_value(wanted, keys)
            return (key, "") if key else ("", f"no test in this window matches the link {wanted!r}")
        canonical = phases.canonical_test_key(wanted)
        if canonical in keys:
            return canonical, ""
        matches = sorted(key for key in keys if wanted.lower() in key.lower())
        if len(matches) == 1:
            return matches[0], ""
        if matches:
            return matches[0], f"{len(matches)} tests contain {wanted!r}; showing {matches[0]}"
        return "", f"no test in this window matches {wanted!r}"

    def _test(self, filters, params):
        wanted = _param(params, "test").strip()
        empty = {
            "population": (
                f"runs of one test in the VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT CaaS"
                f" suite runs of the last {filters.days} days, from "
                f"the JUnit reports; where its time goes, from the recorded runs' traces; "
                f"{FLAKE_POPULATION_NOTE}"
            ),
            "summary": [], "runs": [], "daily": [], "breakdown": [], "breakdown_daily": [], "waits": [],
            "fixtures": [], "messages": [],
        }
        rows = self._test_rows(filters)
        if rows is None:
            return {**empty, "notes": ["no per-test rollup has been written yet"]}
        if not wanted:
            return {**empty, "notes": ["choose a test above"]}
        key, note = self._resolve_test(rows, wanted)
        if not key:
            return {**empty, "notes": [note]}
        notes = [note] if note else []
        mine = [row for row in rows if row["test_key"] == key]
        window_day = filters.window_from.strftime("%Y-%m-%d")
        current = [row for row in mine if row["day"] >= window_day]
        summary = self._test_summaries(mine, filters)
        captures = self.stores.captures()
        runs = []
        for row in sorted(current, key=lambda row: row.get("created_at") or ""):
            run_id = str(row["run_id"])
            capture = next((cid for cid, _, suite in captures.get(run_id, []) if suite in ("", row["suite_key"])), "")
            github = f"https://github.com/{ORG}/{row['repo']}/actions/runs/{run_id}"
            runs.append({
                "time": row.get("created_at") or "",
                "duration_s": row["duration_s"],
                "passed_s": row["duration_s"] if row["passed"] else None,
                "failed_s": None if row["passed"] else row["duration_s"],
                "result": "passed" if row["passed"] else "failed",
                "run": run_id,
                "sha": row.get("source_sha") or "",
                "short_sha": (row.get("source_sha") or "")[:10],
                "suite_label": phases.suite_label(row["suite_key"]),
                "trigger_label": phases.TRIGGER_LABELS.get(row["trigger"], row["trigger"]),
                "pr": f"#{row['pr']}" if row.get("pr") else "",
                "message": row.get("message") or "",
                "details_url": (
                    f"{RUN_PAGE}?orgId=1&var-capture_id={quote(capture, safe='')}" if capture else github
                ),
                "github_url": github,
            })
        daily = []
        by_day = defaultdict(list)
        for row in current:
            by_day[row["day"]].append(row)
        for day in sorted(by_day):
            group = by_day[day]
            daily.append({
                "day": day,
                "median_s": percentile([row["duration_s"] for row in group], 0.5),
                "p90_s": percentile([row["duration_s"] for row in group], 0.9),
                "runs": len(group),
                "passes": sum(1 for row in group if row["passed"]),
                "failures": sum(1 for row in group if not row["passed"]),
            })
        messages = defaultdict(lambda: {"count": 0, "last_seen": "", "example": "", "run": ""})
        for row in current:
            if row["passed"] or not row.get("message"):
                continue
            entry = messages[message_signature(row["message"])]
            entry["count"] += 1
            if (row.get("created_at") or "") >= entry["last_seen"]:
                entry["last_seen"] = row.get("created_at") or ""
                entry["example"] = row["message"]
                entry["run"] = str(row["run_id"])
        message_rows = sorted(
            ({"message": signature, **entry} for signature, entry in messages.items()),
            key=lambda row: (-row["count"], row["message"]),
        )
        spans = self._spans_for(filters, key)
        return {
            "population": empty["population"],
            "test_key": key,
            "summary": [{
                **(summary[0] if summary else {}),
                "recorded_runs": spans["recorded_runs"],
            }] if summary else [],
            "runs": runs,
            "daily": daily,
            "breakdown": spans["breakdown"],
            "breakdown_daily": spans["breakdown_daily"],
            "waits": spans["waits"],
            "fixtures": spans["fixtures"],
            "messages": message_rows[:30],
            "notes": notes + spans["notes"],
        }

    def _spans_for(self, filters, key):
        """The span rollup's view of one test in the window."""
        window_day = filters.window_from.strftime("%Y-%m-%d")
        out = {"recorded_runs": 0, "breakdown": [], "breakdown_daily": [], "waits": [], "fixtures": [], "notes": []}
        tests = self.stores.trends_rows("test_spans", "test_key = ? AND day >= ?", [key, window_day])
        if tests is None:
            out["notes"].append("no span rollup has been written yet, so where the test's time goes is not measured")
            return out
        kept = self._span_filter(filters)
        tests = [row for row in tests if kept(row)]
        if not tests:
            out["notes"].append("no recorded run of this test in the window, so its time breakdown is empty")
            return out
        out["recorded_runs"] = len({row["capture_id"] for row in tests})
        split = [time_parts(row) for row in tests]
        out["breakdown"] = [{
            "category": f"Average of {len(split)} recorded run(s)",
            "setup": mean([value[0] for value in split]),
            "waits": mean([value[1] for value in split]),
            "actions": mean([value[2] for value in split]),
            "teardown": mean([value[3] for value in split]),
        }]
        by_day = defaultdict(list)
        for row, value in zip(tests, split, strict=True):
            by_day[row["day"]].append(value)
        out["breakdown_daily"] = [
            {
                "day": day,
                "setup": mean([value[0] for value in values]),
                "waits": mean([value[1] for value in values]),
                "actions": mean([value[2] for value in values]),
                "teardown": mean([value[3] for value in values]),
            }
            for day, values in sorted(by_day.items())
        ]
        captures = {row["capture_id"] for row in tests}
        waits = self.stores.trends_rows("wait_spans", "test_key = ? AND day >= ?", [key, window_day]) or []
        waits = [row for row in waits if row["capture_id"] in captures]
        grouped = defaultdict(list)
        for row in waits:
            grouped[(wait_group(row), row["resource_kind"])].append(row)
        test_time = sum(row["duration_s"] for row in tests if row["duration_s"] is not None)
        for (signature, kind), group in grouped.items():
            durations = [row["duration_s"] for row in group]
            out["waits"].append({
                "wait": signature,
                "resource_kind": kind,
                "count": len(group),
                "per_run": round(len(group) / len(captures), 2),
                "median_s": percentile(durations, 0.5),
                "p90_s": percentile(durations, 0.9),
                "max_s": max((value for value in durations if value is not None), default=None),
                "total_s": round(sum(value or 0 for value in durations), 1),
                "share": ratio(sum(value or 0 for value in durations), test_time),
                "timeouts": sum(1 for row in group if row.get("failed")),
                "phase": ", ".join(sorted({row["phase"] for row in group if row["phase"]})),
            })
        out["waits"].sort(key=lambda row: -row["total_s"])
        fixtures = self.stores.trends_rows("fixture_spans", "test_key = ? AND day >= ?", [key, window_day]) or []
        grouped = defaultdict(list)
        for row in fixtures:
            if row["capture_id"] in captures:
                grouped[(row["fixture"], row["scope"])].append(row["duration_s"])
        out["fixtures"] = sorted(
            (
                {
                    "fixture": fixture,
                    "scope": scope,
                    "setups": len(values),
                    "median_s": percentile(values, 0.5),
                    "p90_s": percentile(values, 0.9),
                    "total_s": round(sum(value or 0 for value in values), 1),
                }
                for (fixture, scope), values in grouped.items()
            ),
            key=lambda row: -row["total_s"],
        )
        return out

    def _span_filter(self, filters):
        """Whether a span-rollup row is in the filtered population. The
        rollup knows the suite; the repository and the trigger come from the
        suite run with the same run id."""
        if not filters.repo and filters.trigger == "all":
            return lambda row: row.get("suite") in filters.suites
        current, previous, _ = self._facts(filters)
        run_ids = {fact["run_id"] for fact in current + previous}
        return lambda row: row.get("suite") in filters.suites and str(row.get("run_id") or "") in run_ids

    # -- waits -------------------------------------------------------------
    def _waits(self, filters, params):
        since = filters.previous_from.strftime("%Y-%m-%d")
        window_day = filters.window_from.strftime("%Y-%m-%d")
        waits = self.stores.trends_rows("wait_spans", "day >= ?", [since])
        empty = {"kinds": [], "waits": [], "chart": [], "fixtures": [], "coverage": [], "test_time": []}
        if waits is None:
            return {**empty, "notes": ["no span rollup has been written yet, so product waits are not measured"]}
        kept = self._span_filter(filters)
        runs = self.stores.trends_rows("span_runs", "day >= ?", [since]) or []
        runs = [row for row in runs if kept(row)]
        # Only complete traces: an incomplete one would add waits without
        # the test time they belong to.
        complete = {row["capture_id"] for row in runs if row["state"] == "ok"}
        current_runs = {row["capture_id"] for row in runs if row["day"] >= window_day and row["state"] == "ok"}
        tests = self.stores.trends_rows("test_spans", "day >= ?", [window_day]) or []
        tests = [row for row in tests if row["capture_id"] in current_runs]
        test_time = sum(row["duration_s"] for row in tests if row["duration_s"] is not None)
        waits = [row for row in waits if row["capture_id"] in complete]
        current = [row for row in waits if row["day"] >= window_day]
        previous = [row for row in waits if row["day"] < window_day]

        def summarize(group_key):
            groups = defaultdict(lambda: {"current": [], "previous": []})
            for row in current:
                groups[group_key(row)]["current"].append(row)
            for row in previous:
                groups[group_key(row)]["previous"].append(row)
            out = []
            for key, group in groups.items():
                if not group["current"]:
                    continue
                durations = [row["duration_s"] for row in group["current"]]
                median = percentile(durations, 0.5)
                previous_median = percentile([row["duration_s"] for row in group["previous"]], 0.5)
                total = sum(value or 0 for value in durations)
                out.append({
                    "key": key,
                    "waits": len(durations),
                    "tests": len({row["test_key"] for row in group["current"] if row["test_key"]}),
                    "median_s": median,
                    "p90_s": percentile(durations, 0.9),
                    "max_s": max((value for value in durations if value is not None), default=None),
                    "total_s": round(total, 1),
                    "share": ratio(total, test_time),
                    "timeouts": sum(1 for row in group["current"] if row.get("failed")),
                    "median_prev_s": previous_median if filters.has_previous else None,
                    "delta": change(median, previous_median) if filters.has_previous else None,
                })
            out.sort(key=lambda row: -row["total_s"])
            return out

        kinds = [
            {"resource_kind": row.pop("key") or "(unnamed)", **row}
            for row in summarize(lambda row: row["resource_kind"])
        ]
        signatures = []
        for row in summarize(lambda row: (wait_group(row), row["resource_kind"])):
            signature, kind = row.pop("key")
            signatures.append({"wait": signature, "resource_kind": kind or "(unnamed)", **row})
        fixtures = self.stores.trends_rows("fixture_spans", "day >= ?", [window_day]) or []
        grouped = defaultdict(list)
        for row in fixtures:
            if row["capture_id"] in current_runs and row["scope"] in ("session", "module", "package"):
                grouped[(row["fixture"], row["scope"])].append(row["duration_s"])
        fixture_rows = sorted(
            (
                {
                    "fixture": fixture,
                    "scope": scope,
                    "setups": len(values),
                    "median_s": percentile(values, 0.5),
                    "p90_s": percentile(values, 0.9),
                    "total_s": round(sum(value or 0 for value in values), 1),
                }
                for (fixture, scope), values in grouped.items()
            ),
            key=lambda row: -row["total_s"],
        )
        coverage = {
            "recorded_runs": len(current_runs),
            "incomplete_runs": sum(
                1 for row in runs if row["day"] >= window_day and row["state"] != "ok"
            ),
            "waits": len(current),
            "wait_hours": round(sum(row["duration_s"] or 0 for row in current) / 3600, 1),
            "test_hours": round(test_time / 3600, 1),
            # Waits the trace could not be attributed to a test: they are in
            # the tables above, so the share must say how many are unproven.
            "unattributed_waits": sum(row.get("unattributed_waits") or 0 for row in runs
                                      if row["day"] >= window_day),
        }
        coverage["wait_share"] = ratio(coverage["wait_hours"], coverage["test_hours"])
        notes = []
        if not current_runs:
            notes.append("no recorded run in this window has a complete trace yet")
        if coverage["unattributed_waits"]:
            notes.append(
                f"{coverage['unattributed_waits']} wait(s) could not be attributed to a test; they are"
                " counted in the wait tables but not in any test's own time"
            )
        return {
            "population": (
                f"poll_until waits of recorded VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF and IT"
                f" CaaS runs in the last {filters.days} days, from "
                f"the span rollup of their traces; {FLAKE_POPULATION_NOTE}"
            ),
            "kinds": kinds,
            "waits": signatures[:100],
            "chart": [
                {"category": row["resource_kind"], "hours": round(row["total_s"] / 3600, 2)} for row in kinds[:10]
            ],
            "fixtures": fixture_rows[:30],
            "coverage": [coverage],
            "test_time": self._test_time_rows(tests, filters),
            "notes": notes,
        }

    @staticmethod
    def _test_time_rows(tests, filters):
        """Where the recorded tests' time went, per suite and for all: hours
        of setup, waiting for the product, test actions and teardown. The
        four parts add up to the tests' own time. A phase a trace did not
        measure is None and is excluded from its column and from the total."""
        def known(part_index):
            return [value for parts in split for value in [parts[part_index]] if value is not None]

        def known_sum(part_index):
            """The phase's measured hours, or None when nothing was
            measured: an unmeasured phase is not 0 hours."""
            values = known(part_index)
            return round(sum(values) / 3600, 2) if values else None

        rows = []
        for suite in (*filters.suites, "all") if filters.suite == "all" else filters.suites:
            group = [row for row in tests if suite == "all" or row.get("suite") == suite]
            split = [time_parts(row) for row in group]
            total = sum(value for parts in split for value in parts if value is not None)
            rows.append({
                "category": phases.suite_label(suite),
                "suite": suite,
                "tests": len(group),
                "recorded_runs": len({row["capture_id"] for row in group}),
                "setup": known_sum(0) if group else None,
                "waits": known_sum(1) if group else None,
                "actions": known_sum(2) if group else None,
                "teardown": known_sum(3) if group else None,
                "wait_share": ratio(sum(known(1)), total),
            })
            for index, part in enumerate(("setup", "waits", "actions", "teardown")):
                rows[-1][f"{part}_share"] = ratio(sum(known(index)), total)
        return rows
