"""The root-cause fingerprint of a failed suite run.

A fingerprint is a short deterministic id, rc-<scheme>.<tier>-<16 hex>,
over what the run's failing step itself reported: the step's phase, its
name and the error classes read from its own output. The same failure is
the same id across runs, suites, hosts and days, so "what is failing and
since when" is one stored row, and "do these two failures share a root
cause?" is a comparison of ids.

One source, for every failed run: the failed suite-leg job's log, read as
GitHub serves it -- every line stamped, a step's errors annotated
`##[error]`. The failing step is the step that holds the log's first
`##[error]`; its evidence is its error annotations and the WINDOW_LINES
output lines just before the first one. A log that cannot be read, or a
failing step whose evidence names no error, leaves the run without a
fingerprint, counted with the reason -- never an id from another source.
The artifact bundle's signatures are context shown beside an id, not part
of it: they hold the cluster's view, ambient lines included, and a run
whose bundle was read must not hash differently from one whose bundle was
not.

Classes: the curated table first (CLASS_TABLE, the first matching row per
line). When no evidence line matches it, every error line of the evidence
becomes an auto class over its scrubbed signature, so a failure nobody has
named yet still groups with itself. GitHub's own end-of-step messages
("Process completed with exit code 1.") say that a step ended, not why,
and name no class.

The id is pure: no clock, no env, no randomness, key order normalized by
sorted JSON keys. SCHEME names the classifier and the canonical form that
produced an id: a change to either bumps it, and the --refingerprint sweep
records every id it replaces in rc_aliases. Facts about the run
(fast_fail, install_attempted, timeout, runner_lost, build_cache_served)
are stored beside the id and shown, never hashed: a duration threshold or
a late timeline must not split one failure into two ids. A fact the run's
data cannot decide is None, never a default.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys
from dataclasses import dataclass

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_phases as phases

# -- the id -------------------------------------------------------------------

# Scheme 1 (#962) hashed bundle signatures or job-log lines, whichever was
# there, plus six flags; scheme 2 reads the failing step's own job log only.
SCHEME = 2
# One tier: the ids keep the rc-<scheme>.<tier>- shape the pages and the MCP
# validate, and a tier-1 row of scheme 1 stays an old id an alias resolves.
TIER = 2
# What a stored row's `evidence` column says computed it.
EVIDENCE_STEPLOG = "steplog"

# The facts stored beside an id, in this order on the pages.
FACT_KEYS = ("fast_fail", "install_attempted", "timeout", "runner_lost", "build_cache_served")
FAST_FAIL_SECONDS = 60
# "--> Using cache" anywhere on a line (buildkit prefixes it with a step
# header); "CACHED" starting the line once GitHub's stamp is stripped, up to
# leading whitespace, because the tools that print it indent it.
BUILD_CACHE_LINE_RE = re.compile(r"--> Using cache|^\s*(?:#\d+ )?CACHED")

# -- reading a GitHub job log ------------------------------------------------

# GitHub stamps every line of a job log; the first line may carry a BOM.
GITHUB_STAMP_RE = re.compile(r"^﻿?\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ?")
STEP_HEADER = "##[group]Run "
GROUP_START = "##[group]"
GROUP_END = "##[endgroup]"
ERROR_MARK = "##[error]"
# The evidence before the first error annotation: enough for a compiler's
# or a playbook's own report, short of the step's earlier, healthy output.
WINDOW_LINES = 40
# GitHub's own end-of-step messages: they say that a step ended, not why.
GENERIC_ERROR_RES = (
    re.compile(r"^Process completed with exit code \d+\.?$"),
    re.compile(r"^The operation was canceled\.?$"),
    re.compile(r"^The job (?:running on runner .+ )?has exceeded the maximum execution time"),
    re.compile(r"^The runner has received a shutdown signal"),
    re.compile(r"^The (?:self-hosted |hosted )?runner: .+ lost communication with the server"),
)


@dataclass(frozen=True)
class FailingStep:
    """The step that holds a job log's first error annotation: the command
    GitHub's step header names, its output lines before the first error
    (the last WINDOW_LINES of them, stamps stripped) and every error
    annotation it printed."""

    command: str
    lines: tuple[str, ...]
    errors: tuple[str, ...]


def strip_stamp(line: str) -> str:
    """The line without GitHub's timestamp."""
    return GITHUB_STAMP_RE.sub("", line.rstrip("\r"), count=1)


def failing_step(text: str) -> FailingStep | None:
    """The failing step of a GitHub job log, None when the log holds no
    `##[error]` line at all.

    A step starts at its "##[group]Run ..." header, whose group (the
    script, the shell, the env) is the workflow's text and not the step's
    output. Inside the output, other `##[...]` lines are markers (a group
    the step opened, a warning, a debug line) and not its words. After
    the first error the step's further annotations are collected until the
    next group starts: what follows belongs to the steps that ran after it
    (log gathering, teardown), whose errors are not this failure's."""
    command = ""
    in_header = False
    output: list[str] = []
    errors: list[str] = []
    for raw in text.splitlines():
        line = strip_stamp(raw)
        if errors:
            if line.startswith(GROUP_START):
                break
            if line.startswith(ERROR_MARK):
                errors.append(line[len(ERROR_MARK):].strip())
            continue
        if line.startswith(STEP_HEADER):
            command = line[len(STEP_HEADER):].strip()
            in_header = True
            output = []
            continue
        if in_header:
            if line.startswith(GROUP_END):
                in_header = False
            continue
        if line.startswith(ERROR_MARK):
            errors.append(line[len(ERROR_MARK):].strip())
            continue
        if line.startswith("##["):
            continue
        output.append(line)
    if not errors:
        return None
    return FailingStep(command=command, lines=tuple(output[-WINDOW_LINES:]), errors=tuple(errors))


def is_generic_error(message: str) -> bool:
    return any(pattern.search(message) for pattern in GENERIC_ERROR_RES)


def is_error_text(line: str) -> bool:
    """An error line by the shared patterns (ci_observe_phases)."""
    return bool(phases.ERROR_LINE_RE.search(line)) and not phases.NOT_ERROR_RE.search(line)

# -- error classes --------------------------------------------------------

# (regex, token): the pinned table; the first row that matches a line names
# its class. A token may carry the regex's first capture ({0}) so the class
# names what it hit -- the module, the namespace -- without the
# instance-specific noise that would split one failure into a class per
# run. A row names a cause, never a symptom every cluster prints (a probe
# that failed while a pod started is not why a run failed). An edit here is
# an id change: bump SCHEME with it.
CLASS_TABLE = (
    # The capture is the import path's own characters: the raw go error
    # ends the path with "; to add it:", and the class must not.
    (re.compile(r"no required module provides package ([A-Za-z0-9._/~-]+)"),
     "go.no-required-module[{0}]"),
    (re.compile(r"No cluster nodes found for loading component images"),
     "cluster.nodes.none-loading"),
    (re.compile(r"no CNI configuration file"),
     "cluster.cni.no-config"),
    (re.compile(r'namespaces "([A-Za-z0-9._-]+)" not found'),
     "k8s.namespace.missing[{0}]"),
    (re.compile(r"(?:the server doesn't have the resource type|no resource type)"
                r" \"([A-Za-z0-9._-]+)\""),
     "k8s.resource.missing[{0}]"),
    (re.compile(r"The Project Update - osac, failed"),
     "aap.project-update.failed"),
    (re.compile(r"fatal: unable to read tree"),
     "aap.project-update.failed"),
)


def classify_line(line: str) -> str:
    """The curated class of one line, "" when the table knows nothing of
    it. First match wins, in the pinned table order."""
    text = (line or "").strip()
    if not text:
        return ""
    for pattern, token in CLASS_TABLE:
        match = pattern.search(text)
        if match:
            return token.format(*match.groups())
    return ""


def auto_class(text: str) -> str:
    """The pseudo-class of an error line no curated row matches:
    auto.<16 hex> over its scrubbed signature, so instance-specific noise
    (ids, hosts, numbers, paths) collapses and the same error in two runs
    is one class."""
    signature = phases.message_signature(text)
    return f"auto.{hashlib.sha256(signature.encode()).hexdigest()[:16]}"


def classify_step(step: FailingStep) -> tuple[list[str], list[str]]:
    """(classes, evidence) of a failing step: the sorted distinct classes
    and, in the same order, the line each class was read from.

    The evidence lines are the step's window and its error annotations
    other than GitHub's generic ones. When any of them matches the curated
    table, the curated classes are the answer: a known cause defines the
    failure, and the build chatter around it does not split it. Otherwise
    every error line of the evidence names its auto class. ([], []) when
    the evidence holds no error line: the step ended without saying why."""
    specific = [message for message in step.errors if not is_generic_error(message)]
    evidence = list(step.lines) + specific
    curated: dict[str, str] = {}
    for line in evidence:
        token = classify_line(line)
        if token and token not in curated:
            curated[token] = line.strip()
    if curated:
        order = sorted(curated)
        return order, [curated[token] for token in order]
    automatic: dict[str, str] = {}
    for line in [line for line in step.lines if is_error_text(line)] + specific:
        token = auto_class(line)
        if token not in automatic:
            automatic[token] = line.strip()
    order = sorted(automatic)
    return order, [automatic[token] for token in order]

# -- facts ----------------------------------------------------------------


def run_facts(row) -> dict:
    """The run's facts read from its stored row (a plain dict, a sqlite3.Row
    -- anything that names its columns): fast_fail, install_attempted,
    timeout and runner_lost, each True, False or None when the row cannot
    decide it. Stored text that does not parse decides nothing.

    - fast_fail: the failing step ran under FAST_FAIL_SECONDS, measured on
      the failed jobs' own steps in the stored timeline -- one source, so
      a run without a timeline does not know.
    - install_attempted: True when the failing step is an install step;
      else whether any install-phase step started, which only a timeline
      says (the stored step list holds completed steps only).
    - timeout, runner_lost: what the shared taxonomy names, None when it
      names no cause."""
    row = _mapping(row)
    timeline = phases.load_timeline(row.get("timeline_json"))
    cause = phases.failure_cause(row.get("conclusion"), row.get("failed_step"), timeline)
    seconds = _step_seconds(cause["step"], timeline)
    if cause["phase"] == "install":
        installed = True
    elif timeline:
        installed = _install_started(timeline)
    else:
        installed = None
    named = cause["cause"] not in ("", "unknown")
    return {
        "fast_fail": None if seconds is None else seconds < FAST_FAIL_SECONDS,
        "install_attempted": installed,
        "timeout": cause["cause"] == "timeout" if named else None,
        "runner_lost": cause["cause"] == "runner" if named else None,
    }


def log_facts(lines) -> dict:
    """The facts a whole job log decides: build_cache_served, whether any
    line says a build step was served from cache instead of building."""
    return {"build_cache_served": any(BUILD_CACHE_LINE_RE.search(strip_stamp(line)) for line in lines)}


def _mapping(row):
    """`row` as a dict: the logs pass reads sqlite3.Row, tests pass dicts."""
    if isinstance(row, dict):
        return row
    return {key: row[key] for key in row.keys()}


def _step_seconds(step, timeline):
    """The failing step's duration, from the failed jobs' own steps on the
    timeline: several jobs share step names ("Set up job"), and a passing
    job's step of the same name is another step. None when no failed job's
    step of that name was measured."""
    wanted = (step or "").strip().lower()
    if not wanted:
        return None
    for job in timeline:
        if (job.get("conclusion") or "") not in phases.FAILED_CONCLUSIONS:
            continue
        for entry in job.get("steps") or []:
            if (entry.get("name") or "").strip().lower() != wanted:
                continue
            seconds = phases.seconds_between(entry.get("started_at"), entry.get("completed_at"))
            if seconds is not None:
                return seconds
    return None


def _install_started(timeline) -> bool:
    return any(
        (step.get("started_at") or "") and phases.step_phase(step.get("name"), job.get("name")) == "install"
        for job in timeline
        for step in job.get("steps") or []
    )

# -- the canonical description and the id --------------------------------


def canonical(phase, step, classes) -> dict:
    """The canonical failure description an id hashes: the scheme, the
    tier, the failing step's phase and lowercased name, and its sorted
    distinct classes. An empty class list is a loud error: an id without
    evidence would group every failure of a step, whatever it said."""
    tokens = sorted(set(classes or []))
    if not tokens:
        raise ValueError("a fingerprint needs at least one error class")
    for token in tokens:
        if not isinstance(token, str) or not token:
            raise ValueError(f"a class token must be a non-empty string: {token!r}")
    return {
        "rc_scheme": SCHEME,
        "rc_tier": TIER,
        "phase": phase or "",
        "step": (step or "").strip().lower(),
        "classes": tokens,
    }


def rc_id(description: dict) -> str:
    """rc-<scheme>.<tier>-<16 hex>: the first 16 hex digits of sha256 over
    the description's compact, key-sorted JSON bytes."""
    payload = json.dumps(description, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return f"rc-{description['rc_scheme']}.{description['rc_tier']}-{digest}"

# -- the tables ---------------------------------------------------------------

# One row per failed run's execution and tier. Scheme-2 rows are tier 2;
# scheme-1 rows of either tier stay where they are, as old ids the aliases
# resolve. `classes` and `evidence_lines` hold JSON arrays (the line each
# class was read from, in class order), `flags` the facts' JSON object,
# `source_url` the failing step's log on GitHub. computed_at is the
# writer's clock -- the ids read none.
#
# Retention is deliberate: prune (ci_observe_trends.prune_old_days) never
# drops these rows. They are the id's identity -- which execution held
# which id, with its classes, evidence lines and the failing step's log --
# and they must never go on a shorter clock than the run stores hold
# their runs, or an id's whole-store history would reset behind the run
# archive's own window. The registry's counts and first/last-seen spans
# are computed from the run stores' surviving execution rows: once both
# run stores have pruned a run, its fingerprint row stops feeding them
# (the registry says so in its orphan note) and stays only for what it
# alone holds -- the aliases resolve it, rc_lookup names it. The cost of
# keeping every row is bounded by failures, not by runs: one row per
# failed suite run per tier (one today), roughly a retention era's failed
# runs -- single-digit MB per year at current failure rates. What would
# have to become true to reconsider pruning: a per-id first/last-seen
# summary table the registry reads instead, so a run's fingerprint rows
# could finally go with it.
RUN_ROOT_CAUSES_SCHEMA = """
CREATE TABLE IF NOT EXISTS run_root_causes (
  run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
  rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,
  phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,
  computed_at TEXT NOT NULL, evidence_lines TEXT, source_url TEXT,
  PRIMARY KEY (run_id, suite, attempt, rc_tier));
"""
# The columns scheme 2 added to a table scheme 1 created.
ADDED_COLUMNS = (("evidence_lines", "TEXT"), ("source_url", "TEXT"))

# An id that changed into another id, and why ("rescheme" for a scheme
# bump). Readers follow one level of it.
RC_ALIASES_SCHEMA = """
CREATE TABLE IF NOT EXISTS rc_aliases (
  old_id TEXT NOT NULL, new_id TEXT NOT NULL, reason TEXT,
  at TEXT NOT NULL, PRIMARY KEY (old_id, new_id));
"""

# Why a failed run holds no fingerprint, as the job-log lane recorded it:
# one row per (run, suite, attempt) it tried and could not sign.
RC_LANE_MARKERS_SCHEMA = """
CREATE TABLE IF NOT EXISTS rc_lane_markers (
  run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
  outcome TEXT NOT NULL, at TEXT NOT NULL,
  PRIMARY KEY (run_id, suite, attempt));
"""
LANE_OUTCOMES = {
    "no_cause": "its stored facts name no failed step yet",
    "no_failed_job": "its job listing holds no failed job of its suite leg",
    "truncated_log": "its failed job's log passed the read bound",
    "no_error_annotation": "its failed job's log holds no ##[error] line",
    "no_error_text": "its failing step reported no error beyond GitHub's own exit message",
}
# What the same log can never change: an hourly pass does not try these
# again; a --refingerprint sweep under a new scheme does.
FINAL_OUTCOMES = ("no_error_annotation", "no_error_text")


def ensure_tables(conn) -> None:
    """Create the fingerprint tables, and the scheme-2 columns of a table
    scheme 1 created. Idempotent; the DDL commits here, so arrive outside
    anyone's half-written transaction."""
    with conn:
        conn.execute(RUN_ROOT_CAUSES_SCHEMA)
        conn.execute(RC_ALIASES_SCHEMA)
        conn.execute(RC_LANE_MARKERS_SCHEMA)
        present = {row[1] for row in conn.execute("PRAGMA table_info(run_root_causes)")}
        for name, kind in ADDED_COLUMNS:
            if name not in present:
                conn.execute(f"ALTER TABLE run_root_causes ADD COLUMN {name} {kind}")
