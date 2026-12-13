"""The root-cause fingerprint of a failed suite run.

A fingerprint is a short deterministic id, rc-<scheme>.<tier>-<16 hex>,
over a canonical description of why a run failed, so the same failure is
the same id across runs, suites, hosts, days and pages -- "what is
failing and since when" becomes one stored row instead of a spreadsheet.

The canonical description hashes the phase, the first failed step, six
fact flags and, for tier 2, the run's error classes:

- tier 1 (coarse) is computed from the structured facts every stored
  suite run carries: its suite-run row's conclusion, failed-step text,
  steps_json and timeline_json (flags_from_fact reads those itself);
- tier 2 (signed) adds the error classes read from a run's indexed
  bundle signatures or from its failed job's step log (flags_from_lines
  plus the classifiers). Both rows may sit next to each other for one
  run; readers prefer tier 2, fall back to tier 1, and count a run with
  neither as unfingerprinted, never as any id.

Classes are curated first (CLASS_TABLE, pinned order, first match
wins); an ::error:: line the table does not know self-ingests as an
auto pseudo-class, auto.<16 hex> over the scrubbed signature -- the
same scrubbing (ci_observe_phases.message_signature) the error pages
group messages with -- so a brand-new failure mode appears with an id,
a count and a first_seen the hour it first happens, no human involved.

The id computation is pure: no clock, no env, no randomness, key order
normalized by sorted JSON keys. The same description hashes to the same
id over the same bytes forever. SCHEME names the curated table and
canonical form that produced the ids: a curated edit or a canonical
change bumps it, new runs get new ids, old ids stay valid, and the
change is recorded through rc_aliases. The only I/O here is
ensure_tables, the DDL every writer and reader runs on open; the tables
are new, so an old store comes without them and a reader finds no rows
-- missing data for a note, never an error.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import ci_observe_phases as phases

# -- the id -------------------------------------------------------------------

# Scheme 2: the k8s.secret.missing curated row was added (a missing
# Secret's NotFound line -- the December 12 keycloak-database-password
# cohort), so the runs holding that line hash into their own tier-2 id
# instead of the probe class their liveness lines left them under. A
# curated edit is an id change: ids minted under scheme 1 stay valid
# where they stand, and the operator's --refingerprint sweep is what
# re-records each one through rc_aliases. See the module docstring.
SCHEME = 2
TIER_COARSE = 1
TIER_SIGNED = 2
# What a stored row's `evidence` column says computed it: tier 1 from the
# run's structured facts, tier 2 from its indexed bundle signatures or
# its failed job's step log.
EVIDENCE_STRUCTURED = "structured"
EVIDENCE_BUNDLE = "bundle"
EVIDENCE_STEPLOG = "steplog"

# Flags v1: exactly these six booleans, this set, no others -- a flag
# added or renamed later is a scheme bump, not a silent id change. The
# last two carry line evidence, which a suite-run row does not hold: they
# keep their no-evidence values in flags_from_fact (no cache line served
# the build; nothing says the cluster's nodes were missing) and tier 2
# replaces them with flags_from_lines' values.
FLAG_KEYS = (
    # The failing step ran under FAST_FAIL_SECONDS.
    "fast_fail",
    # Any install-phase step started, so the run got as far as installing.
    "install_attempted",
    # The shared phases taxonomy named a timeout: a step GitHub cancelled
    # at the job's time limit, or GitHub's own timed_out conclusion.
    "timeout",
    # The shared phases taxonomy named a lost runner: a failed run whose
    # timeline shows no failed step at all.
    "runner_lost",
    # Evidence only: at least BUILD_CACHE_MIN_LINES lines of the run's
    # text say a build step was served from cache instead of building.
    "build_cache_served",
    # Evidence only: False exactly when a cluster.nodes.* class matched
    # the run's lines; True otherwise.
    "cluster_nodes_present",
)

FAST_FAIL_SECONDS = 60
BUILD_CACHE_MIN_LINES = 1
# "--> Using cache" matches anywhere on a line (buildkit prefixes it
# with a step header); "CACHED" starts its line, but only up to leading
# whitespace, because the tools that print it indent it.
BUILD_CACHE_LINE_RE = re.compile(r"--> Using cache|^\s*CACHED")
# The annotation GitHub puts around a workflow's own error message. What
# it wraps is what carries the error, so that is what gets classified.
ERROR_PREFIX = "::error::"

# -- the tables ---------------------------------------------------------------

# Written by the hourly passes (tier 1 in the trends pass, tier 2 in the
# logs pass) and read by the failures page's registry. Writers INSERT OR
# REPLACE keyed by the full primary key, so a re-roll rewrites the row it
# wrote and the tier in the key keeps the passes apart: a tier-1 upsert
# can never touch a run's tier-2 row. `classes` holds a JSON array's
# text, `flags` a JSON object's; `evidence` is one of the EVIDENCE_*
# values. computed_at is the writer's clock -- the ids read none.
RUN_ROOT_CAUSES_SCHEMA = """
CREATE TABLE IF NOT EXISTS run_root_causes (
  run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
  rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,
  phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,
  computed_at TEXT NOT NULL,
  PRIMARY KEY (run_id, suite, attempt, rc_tier));
"""

# An id that changed into another id, and why ("rescheme" for a scheme
# bump). A rescheme upserts each swept row in place under the same key;
# the old id survives here, and readers may follow one level of it.
RC_ALIASES_SCHEMA = """
CREATE TABLE IF NOT EXISTS rc_aliases (
  old_id TEXT NOT NULL, new_id TEXT NOT NULL, reason TEXT,
  at TEXT NOT NULL, PRIMARY KEY (old_id, new_id));
"""


def ensure_tables(conn) -> None:
    """Create the two fingerprint tables when the store does not have
    them yet. Idempotent, and meant to run on every open: the tables are
    new, an old trends.db comes without them, and a reader that finds
    none reads no rows and says so in a note -- a missing table is
    missing data, not an error. The DDL commits here, so arrive outside
    anyone's half-written transaction."""
    with conn:
        conn.execute(RUN_ROOT_CAUSES_SCHEMA)
        conn.execute(RC_ALIASES_SCHEMA)

# -- error classes --------------------------------------------------------

# (regex, token): the pinned table; the first row that matches a text
# names its class. A token may carry the regex's first capture ({0}) so
# the class names what it hit -- the module, the namespace -- without
# the instance-specific noise that would split one failure into a class
# per run. An edit here is an id change: bump SCHEME with it.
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
    # Beside the namespace row: the same kubectl NotFound spelling, for
    # the Secret a pod's probes die without -- the keycloak cohort's
    # runs carried their liveness lines too, and the probe class eclipsed
    # this line until it had a row of its own.
    (re.compile(r'secrets "([A-Za-z0-9._-]+)" not found'),
     "k8s.secret.missing[{0}]"),
    (re.compile(r"(?:the server doesn't have the resource type|no resource type)"
                r" \"([A-Za-z0-9._-]+)\""),
     "k8s.resource.missing[{0}]"),
    (re.compile(r"The Project Update - osac, failed"),
     "aap.project-update.failed"),
    (re.compile(r"fatal: unable to read tree"),
     "aap.project-update.failed"),
    (re.compile(r"(?:Readiness|Liveness) probe failed"),
     "k8s.probe.failed"),
)


def _error_text(text: str) -> str:
    """What an ::error:: annotation wraps: the remainder, stripped."""
    return text[len(ERROR_PREFIX):].strip()


def classify_line(line: str) -> str:
    """The curated class of one log line, "" when the table knows nothing
    of it. An ::error:: line is classified by its remainder. First match
    wins, in the pinned table order."""
    text = (line or "").strip()
    if text.startswith(ERROR_PREFIX):
        text = _error_text(text)
    if not text:
        return ""
    for pattern, token in CLASS_TABLE:
        match = pattern.search(text)
        if match:
            return token.format(*match.groups())
    return ""


def auto_class(text: str) -> str:
    """The pseudo-class of an error no curated row matches: auto.<16 hex>
    over the scrubbed signature, so instance-specific noise (ids, hosts,
    numbers, paths) collapses and the same new error in two runs is one
    class. A first-class class: it gets ids, counts and a first_seen with
    no human involved, and when it earns a curated row the table edit
    bumps SCHEME and the change is recorded through rc_aliases."""
    signature = phases.message_signature(text)
    return f"auto.{hashlib.sha256(signature.encode()).hexdigest()[:16]}"


def classify_lines(lines) -> list[str]:
    """The sorted, distinct classes of a whole text -- what the tier-2
    passes feed, from a bundle's indexed error signatures or a failed
    job's step log. A curated class counts wherever it appears: the same
    error prints bare in a playbook's output and wrapped in an
    annotation, so every line goes through the table. An ::error:: line
    the table does not know names its auto pseudo-class, so a new
    failure mode ingests itself; any other line that matches nothing
    names nothing, or the build chatter around a real error would mint a
    class per log."""
    classes = set()
    for line in lines or []:
        text = (line or "").strip()
        if not text:
            continue
        token = classify_line(text)
        if token:
            classes.add(token)
        elif text.startswith(ERROR_PREFIX):
            remainder = _error_text(text)
            if remainder:
                classes.add(auto_class(remainder))
    return sorted(classes)

# -- flags ----------------------------------------------------------------


def flags_from_fact(row) -> dict:
    """The six v1 flags of one suite-run row: the row the exporter stores
    and the trends pass archives (a plain dict, a sqlite3.Row -- anything
    that names its columns), parsed here through its own steps_json and
    timeline_json.

    - fast_fail: the failing step's own duration, measured on the
      timeline when one was stored, else on the stored step durations.
      Nothing names it (a row stored before steps and timelines) and the
      flag reads False: an unknown duration is not a fast fail.
    - install_attempted: any install-phase step started -- on a
      timeline, a step GitHub gave a start time (a queued or skipped one
      has none); on rows stored before timelines, presence in steps_json,
      which holds exactly the steps that completed with valid times.
    - timeout, runner_lost: what the shared phases taxonomy names for
      this run on its timeline.
    - build_cache_served, cluster_nodes_present carry line evidence, and
      a row carries no lines: they keep their no-evidence values here
      and tier 2 replaces them, as in
      {**flags_from_fact(row), **flags_from_lines(lines)}.
    """
    row = _mapping(row)
    timeline = phases.load_timeline(row.get("timeline_json"))
    steps = _stored_steps(row.get("steps_json"))
    cause = phases.failure_cause(row.get("conclusion"), row.get("failed_step"), timeline)
    seconds = _step_seconds(cause["step"], timeline, steps)
    return {
        "fast_fail": seconds is not None and seconds < FAST_FAIL_SECONDS,
        "install_attempted": _install_attempted(timeline, steps),
        "timeout": cause["cause"] == "timeout",
        "runner_lost": cause["cause"] == "runner",
        "build_cache_served": False,
        "cluster_nodes_present": True,
    }


def flags_from_lines(lines) -> dict:
    """The two evidence flags of a text's lines, for tier 2 to merge over
    the row's own: {**flags_from_fact(row), **flags_from_lines(lines)}.

    - build_cache_served: at least BUILD_CACHE_MIN_LINES cache-hit lines
      ("--> Using cache" anywhere on a line, "CACHED" starting one,
      leading spaces allowed) -- the tell of a build step that ran and
      did no work.
    - cluster_nodes_present: False exactly when the same lines matched a
      cluster.nodes.* class: the classes say the cluster's nodes were
      missing, and the flag reads what the evidence says, not the
      no-evidence default.
    """
    lines = list(lines or [])
    cache_lines = sum(1 for line in lines if BUILD_CACHE_LINE_RE.search(line))
    classes = classify_lines(lines)
    return {
        "build_cache_served": cache_lines >= BUILD_CACHE_MIN_LINES,
        "cluster_nodes_present": not any(token.startswith("cluster.nodes.") for token in classes),
    }


def _mapping(row):
    """`row` as a dict: the trends pass writes plain dicts, the logs pass
    reads sqlite3.Row, and both name their columns. A row that does not
    name its columns is a loud error here, not a guessed-at position."""
    if isinstance(row, dict):
        return row
    return {key: row[key] for key in row.keys()}


def _stored_steps(value) -> list:
    """The stored steps_json as a list: [{"name", "duration_s"}, ...] --
    exactly the steps that completed with valid start and end times, the
    way the exporter stores them. [] for empty or unreadable text, the
    same tolerance the timeline reader has: broken stored text reads as
    no facts, never as an error."""
    if isinstance(value, list):
        return value
    if not value:
        return []
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return []
    return parsed if isinstance(parsed, list) else []


def _step_seconds(step, timeline, steps):
    """The duration of one step, by name: the failed jobs' own steps
    first (several jobs can share a step name -- "Set up job" -- and the
    failed job is the one whose duration this is), then any job's,
    measured on the timeline; or the stored step duration for a row from
    before timelines. None when nothing measures the step: steps_json
    holds a subset of the timeline's steps (same jobs, same times), so
    the timeline not naming it means steps_json will not either."""
    wanted = (step or "").strip().lower()
    if not wanted:
        return None
    if timeline:
        ordered = [job for job in timeline
                   if (job.get("conclusion") or "") in phases.FAILED_CONCLUSIONS]
        ordered += [job for job in timeline
                    if (job.get("conclusion") or "") not in phases.FAILED_CONCLUSIONS]
        for job in ordered:
            for entry in job.get("steps") or []:
                if (entry.get("name") or "").strip().lower() != wanted:
                    continue
                seconds = phases.seconds_between(entry.get("started_at"), entry.get("completed_at"))
                if seconds is not None:
                    return seconds
        return None
    for entry in steps:
        if (entry.get("name") or "").strip().lower() != wanted:
            continue
        duration = entry.get("duration_s")
        if isinstance(duration, (int, float)):
            return float(duration)
    return None


def _install_attempted(timeline, steps) -> bool:
    """Did any install-phase step of the run start?"""
    if timeline:
        return any(
            (step.get("started_at") or "")
            and phases.step_phase(step.get("name"), job.get("name")) == "install"
            for job in timeline
            for step in job.get("steps") or []
        )
    return any(phases.step_phase(step.get("name")) == "install" for step in steps)

# -- the canonical description and the id --------------------------------


def canonical(phase, step, flags, tier=TIER_COARSE, classes=None) -> dict:
    """The canonical failure description an id hashes. Tier 1:
    {rc_scheme, rc_tier, phase, step, flags}; tier 2 adds the sorted
    classes. The step is lowercased and the flags come out as exactly
    FLAG_KEYS booleans, so capitalization or a stray extra key cannot
    mint a second id for one failure. A class that is not a non-empty
    string, classes on tier 1, or an unknown tier are loud errors: the
    id must not hash a guess."""
    if tier not in (TIER_COARSE, TIER_SIGNED):
        raise ValueError(f"unknown rc tier: {tier!r}")
    if classes and tier != TIER_SIGNED:
        raise ValueError("classes belong to tier 2; pass tier=TIER_SIGNED")
    result = {
        "rc_scheme": SCHEME,
        "rc_tier": tier,
        "phase": phase or "",
        "step": (step or "").strip().lower(),
        "flags": {key: bool((flags or {}).get(key)) for key in FLAG_KEYS},
    }
    if tier != TIER_SIGNED:
        return result
    for token in classes or []:
        if not isinstance(token, str) or not token:
            raise ValueError(f"a class token must be a non-empty string: {token!r}")
    result["classes"] = sorted(set(classes or []))
    return result


def rc_id(canonical: dict) -> str:
    """The id of a canonical description: rc-<scheme>.<tier>-<16 hex>,
    the hex the first 16 of sha256 over the description's compact,
    key-sorted JSON bytes. The scheme and tier are read off the
    description, so a scheme bump or a tier change changes the id the
    moment it is in the dict. Same description, same bytes, same id,
    forever."""
    payload = json.dumps(canonical, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return f"rc-{canonical['rc_scheme']}.{canonical['rc_tier']}-{digest}"
