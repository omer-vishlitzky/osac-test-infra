#!/usr/bin/env python3
"""Per-phase durations from timestamped vcluster run logs.

Reads a directory of per-run log files (the setup log and the install log,
each line prefixed with an ISO-8601 timestamp) and reports one duration per
phase plus the p50 and p95 across runs.

The install log spans Helm's first and last lines, so it cannot tell the
post-install hooks apart from the rollout. ``--kubeconfig`` points the report
at a run's vcluster instead: it reads the Job objects in the ``osac``
namespace and reports each Helm hook Job's start, completion and duration.
Without a kubeconfig, or when the API cannot be reached, the hook phases are
missing and the log-based phases still print; nothing crashes and nothing is
estimated.

Every marker this script matches is a line a committed script or the
installed tool actually prints. ``--markers`` lists them with their source.
A phase whose start or end line is absent from a run is reported as missing
for that run. Nothing is inferred or extrapolated.

Exit codes:
  0  at least one phase interval was computed
  1  the logs parsed but no phase interval could be computed
  2  usage or input error
"""

from __future__ import annotations

import argparse
import json
import math
import re
import subprocess
import sys
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

# Timestamp prefixes: 2026-11-28T18:35:25Z, 2026-11-28T18:35:25.123+02:00,
# 2026-11-28 18:35:25, optionally wrapped in brackets. moreutils' ts and the
# stamp() helper in docs/vcluster-e2e-README.md write the first form.
TIMESTAMP_RE = re.compile(
    r"^\[?(?P<ts>\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)\]?[ \t]+"
)


@dataclass(frozen=True)
class Marker:
    """One printed line that marks a point in the run."""

    key: str
    label: str
    pattern: re.Pattern[str]
    source: str


# Each pattern is anchored to the message part of the line. The sources are
# the lines that print them; keep them in sync when a script changes.
MARKERS: tuple[Marker, ...] = (
    Marker(
        "checks_start",
        "precondition checks start",
        re.compile(r"^Checking outer cluster connectivity\.\.\.$"),
        "scripts/vcluster-run-setup.sh check_all_preconditions",
    ),
    Marker(
        "values_rendered",
        "vcluster values rendered",
        re.compile(r"^Rendered vcluster values to .+\.$"),
        "scripts/vcluster-run-setup.sh render_values",
    ),
    Marker(
        "kafka_secret",
        "fulfillment Kafka secret in the vcluster",
        re.compile(r"^Created secret \S+-fulfillment-service-kafka in vcluster namespace \S+\.$"),
        "scripts/vcluster-run-setup.sh create_kafka_connection_secret",
    ),
    Marker(
        "realm_rendered",
        "realm rendered",
        re.compile(r"^Rendered realm \S+ from .+\.$"),
        "scripts/vcluster-run-setup.sh render_realm_json",
    ),
    Marker(
        "realm_imported",
        "realm imported",
        re.compile(r"^Imported realm \S+ into the outer Keycloak\.$"),
        "scripts/vcluster-run-setup.sh import_keycloak_realm",
    ),
    Marker(
        "realm_ready",
        "realm serves discovery",
        re.compile(r"^Realm \S+ is ready\.$"),
        "scripts/vcluster-run-setup.sh wait_for_keycloak_realm",
    ),
    Marker(
        "realm_tokens",
        "realm registration policies set",
        re.compile(r"^Ensured reusable registration tokens for service-account clients in realm \S+\.$"),
        "scripts/vcluster-run-setup.sh ensure_service_account_registration_token_policy",
    ),
    Marker(
        "aap_org",
        "AAP organization pre-created",
        re.compile(r"^Pre-created AAP organization \S+ \(id \S+\)\.$"),
        "scripts/vcluster-run-setup.sh (pre-create block)",
    ),
    Marker(
        "aap_credential",
        "AAP credential pre-created or refreshed",
        re.compile(r"^(?:Pre-created|Refreshed) AAP credential \S+.*\.$"),
        "scripts/vcluster-run-setup.sh (pre-create block)",
    ),
    Marker(
        "ca_bundle",
        "shared CA bundle copied",
        re.compile(r"^Created configmap ca-bundle in vcluster namespace \S+\.$"),
        "scripts/vcluster-run-setup.sh copy_outer_secrets_into_vcluster",
    ),
    Marker(
        "overlay_written",
        "per-run values overlay written",
        re.compile(r"^Wrote per-run values overlay to .+\.$"),
        "scripts/vcluster-run-setup.sh write_instance_values",
    ),
    Marker(
        "setup_complete",
        "run setup complete",
        re.compile(r"^Run setup complete\.$"),
        "scripts/vcluster-run-setup.sh print_next_steps",
    ),
    Marker(
        "helm_start",
        "helm install or upgrade started",
        re.compile(r'^Release ".*" (?:does not exist\. Installing it now\.|has been upgraded\. Happy Helming!)$'),
        "helm, printed by make install-osac",
    ),
    Marker(
        "helm_done",
        "helm install finished",
        re.compile(r"^STATUS: (?:deployed|failed)$"),
        "helm, printed by make install-osac",
    ),
)


@dataclass(frozen=True)
class Phase:
    """A named interval between two markers."""

    label: str
    start: str
    end: str


PHASES: tuple[Phase, ...] = (
    Phase("setup: preconditions", "checks_start", "values_rendered"),
    Phase("setup: vcluster, namespaces, cert-manager, Kafka users", "values_rendered", "kafka_secret"),
    Phase("setup: metering secrets and realm render", "kafka_secret", "realm_rendered"),
    Phase("setup: realm import", "realm_rendered", "realm_imported"),
    Phase("setup: realm readiness", "realm_imported", "realm_ready"),
    Phase("setup: passwords, roles, policies, tokens", "realm_ready", "realm_tokens"),
    Phase("setup: AAP service account, pre-create, copies, overlay", "realm_tokens", "setup_complete"),
    Phase("setup: AAP organization pre-create", "aap_org", "aap_credential"),
    Phase("install: helm", "helm_start", "helm_done"),
    Phase("end to end: setup start to install finished", "checks_start", "helm_done"),
)

MARKER_LABELS: dict[str, str] = {marker.key: marker.label for marker in MARKERS}

# The install's post-install hooks run as Jobs in the vcluster. The namespace
# is fixed: scripts/vcluster-run-setup.sh creates the vcluster with osac as its
# namespace, and the chart installs everything else there.
NAMESPACE = "osac"
BOOTSTRAP_JOB = "osac-aap-bootstrap"
BOOTSTRAP_LABEL = "install: bootstrap"
HOOK_TOTAL_LABEL = "install: hooks total"
KUBECTL_TIMEOUT_SECONDS = 30
KUBECONFIG_PREFIX = "kubeconfig"


@dataclass(frozen=True)
class HookJob:
    """One Helm hook Job read from the vcluster."""

    name: str
    start: datetime | None
    completion: datetime | None
    # True when the Job has not finished and completionTime is "now".
    running: bool

    @property
    def seconds(self) -> float | None:
        if self.start is None or self.completion is None:
            return None
        seconds = (self.completion - self.start).total_seconds()
        return seconds if seconds >= 0 else None


@dataclass
class RunLog:
    """One run's parsed log lines and hook Jobs."""

    name: str
    files: list[Path] = field(default_factory=list)
    # marker key -> earliest timestamp seen for it
    points: dict[str, datetime] = field(default_factory=dict)
    naive_timestamps: bool = False
    plain_lines: int = 0
    untimestamped_markers: int = 0
    kubeconfigs: list[Path] = field(default_factory=list)
    hook_jobs: list[HookJob] = field(default_factory=list)
    # one message per kubeconfig whose Jobs could not be read
    hook_errors: list[str] = field(default_factory=list)


def parse_timestamp(raw: str) -> tuple[datetime, bool]:
    """Return the timestamp and whether it carried no timezone."""
    text = raw.replace(" ", "T", 1) if " " in raw else raw
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    # Normalize +HHMM to +HH:MM so Python 3.11's fromisoformat accepts it.
    text = re.sub(r"([+-]\d{2})(\d{2})$", r"\1:\2", text)
    naive = "+" not in text[10:] and "-" not in text[10:]
    if naive:
        return datetime.fromisoformat(text).replace(tzinfo=UTC), True
    return datetime.fromisoformat(text), False


def parse_rfc3339(raw: object) -> datetime | None:
    """Parse a Kubernetes timestamp, or None when it is absent or invalid."""
    if not isinstance(raw, str) or not raw:
        return None
    try:
        stamp, _ = parse_timestamp(raw)
    except ValueError:
        return None
    return stamp


def format_iso(stamp: datetime | None) -> str:
    if stamp is None:
        return "-"
    return stamp.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def condition_time(status: dict[str, Any], kind: str) -> datetime | None:
    """The lastTransitionTime of a true Job condition, e.g. Failed."""
    conditions = status.get("conditions")
    if not isinstance(conditions, list):
        return None
    for condition in conditions:
        if not isinstance(condition, dict):
            continue
        if condition.get("type") != kind or condition.get("status") != "True":
            continue
        stamp = parse_rfc3339(condition.get("lastTransitionTime"))
        if stamp is not None:
            return stamp
    return None


def job_sort_key(job: HookJob) -> tuple[bool, datetime, str]:
    return (job.start is None, job.start or datetime.max.replace(tzinfo=UTC), job.name)


def fetch_hook_jobs(kubeconfig: Path) -> tuple[list[HookJob], str | None]:
    """Read the Helm hook Jobs from a run's vcluster.

    Returns the Jobs and an error message. An error never stops the report:
    the log-based phases still print and the caller reports the reason.
    """
    command = ["kubectl", "--kubeconfig", str(kubeconfig), "get", "jobs", "-n", NAMESPACE, "-o", "json"]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=KUBECTL_TIMEOUT_SECONDS, check=False)
    except FileNotFoundError:
        return [], "kubectl was not found on PATH"
    except subprocess.TimeoutExpired:
        return [], f"kubectl did not answer within {KUBECTL_TIMEOUT_SECONDS}s"
    if result.returncode != 0:
        lines = (result.stderr or result.stdout).strip().splitlines()
        detail = lines[-1] if lines else "no output"
        return [], f"kubectl exited {result.returncode}: {detail}"
    try:
        payload = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        return [], f"kubectl returned invalid JSON: {exc}"
    items = payload.get("items") if isinstance(payload, dict) else None
    if not isinstance(items, list):
        return [], "kubectl returned no Job list"

    now = datetime.now(UTC)
    jobs: list[HookJob] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        metadata = item.get("metadata")
        if not isinstance(metadata, dict):
            continue
        annotations = metadata.get("annotations")
        if not isinstance(annotations, dict) or "helm.sh/hook" not in annotations:
            continue
        name = metadata.get("name")
        if not isinstance(name, str) or not name:
            continue
        status = item.get("status")
        if not isinstance(status, dict):
            status = {}
        start = parse_rfc3339(status.get("startTime"))
        completion = parse_rfc3339(status.get("completionTime"))
        running = False
        if completion is None and start is not None:
            # A failed Job may finish without completionTime; take the
            # condition's timestamp instead of calling it still running.
            completion = condition_time(status, "Failed")
            if completion is None:
                completion = now
                running = True
        jobs.append(HookJob(name=name, start=start, completion=completion, running=running))
    return sorted(jobs, key=job_sort_key), None


def kubeconfig_run_name(path: Path) -> str:
    """Derive the run name from a kubeconfig path.

    ``<run>/kubeconfig`` and ``<run>/kubeconfig-local`` belong to run
    ``<run>``; a flat ``<run>.kubeconfig`` keeps its stem.
    """
    stem = path.stem
    if stem == KUBECONFIG_PREFIX or stem.startswith(f"{KUBECONFIG_PREFIX}-"):
        parent = path.parent.name
        if parent and parent != ".":
            return parent
    return stem


def prefer_one_kubeconfig_per_run(paths: list[Path]) -> list[Path]:
    """Keep one kubeconfig per run, preferring the port-forwarded *-local copy.

    A run directory holds both ``kubeconfig`` (the in-cluster address) and
    ``kubeconfig-local`` (127.0.0.1 with a port-forward). Only the second one
    answers from the host, so it wins when both are collected.
    """
    chosen: dict[str, Path] = {}
    order: list[str] = []
    for path in paths:
        name = kubeconfig_run_name(path)
        current = chosen.get(name)
        if current is None:
            chosen[name] = path
            order.append(name)
        elif "local" in path.name and "local" not in current.name:
            chosen[name] = path
    return [chosen[name] for name in order]


def is_kubeconfig_file(path: Path) -> bool:
    return path.is_file() and (path.name.startswith(KUBECONFIG_PREFIX) or path.suffix == ".kubeconfig")


def kubeconfig_files_in(directory: Path) -> list[Path]:
    """Kubeconfig files directly in a directory, or one level down."""
    try:
        found = sorted(path for path in directory.iterdir() if is_kubeconfig_file(path))
    except OSError as exc:
        print(f"warning: cannot read {directory}: {exc}; no hook timings", file=sys.stderr)
        return []
    if found:
        return found
    try:
        children = sorted(child for child in directory.iterdir() if child.is_dir())
    except OSError as exc:
        print(f"warning: cannot read {directory}: {exc}; no hook timings", file=sys.stderr)
        return []
    for child in children:
        try:
            found.extend(path for path in child.iterdir() if is_kubeconfig_file(path))
        except OSError:
            # A run directory the caller cannot read is not this entry's
            # problem; the "no kubeconfig files" warning below covers it.
            continue
    return found


def expand_kubeconfig_entries(entries: list[Path]) -> list[Path]:
    """Turn the --kubeconfig arguments into kubeconfig files.

    A directory either holds kubeconfig files or one run directory per run,
    each holding one kubeconfig (the .vcluster-runs layout).
    """
    files: list[Path] = []
    for entry in entries:
        if entry.is_dir():
            found = kubeconfig_files_in(entry)
            if not found:
                print(f"warning: no kubeconfig files in {entry}; no hook timings", file=sys.stderr)
            files.extend(found)
        elif entry.is_file():
            files.append(entry)
        else:
            print(f"warning: {entry} does not exist; no hook timings", file=sys.stderr)
    return prefer_one_kubeconfig_per_run(files)


def attach_hook_jobs(runs: dict[str, RunLog], kubeconfigs: list[Path]) -> None:
    """Read each kubeconfig's hook Jobs into the matching run."""
    for path in kubeconfigs:
        name = kubeconfig_run_name(path)
        run = runs.get(name)
        if run is None:
            print(
                f"warning: kubeconfig {path} maps to run '{name}', which has no logs; reporting hook phases only",
                file=sys.stderr,
            )
            run = runs.setdefault(name, RunLog(name=name))
        run.kubeconfigs.append(path)
        jobs, error = fetch_hook_jobs(path)
        run.hook_jobs.extend(jobs)
        if error is not None:
            run.hook_errors.append(f"{path}: {error}")


def bootstrap_seconds(run: RunLog) -> float | None:
    for job in run.hook_jobs:
        if job.name == BOOTSTRAP_JOB:
            return job.seconds
    return None


def hooks_total_seconds(run: RunLog) -> float | None:
    """Earliest hook start to latest hook completion (now, while running)."""
    starts = [job.start for job in run.hook_jobs if job.start is not None]
    ends = [job.completion for job in run.hook_jobs if job.completion is not None]
    if not starts or not ends:
        return None
    seconds = (max(ends) - min(starts)).total_seconds()
    return seconds if seconds >= 0 else None


def hook_phase_values(run: RunLog) -> dict[str, float]:
    """The hook phases for one run, in report order."""
    values: dict[str, float] = {}
    bootstrap = bootstrap_seconds(run)
    if bootstrap is not None:
        values[BOOTSTRAP_LABEL] = bootstrap
    total = hooks_total_seconds(run)
    if total is not None:
        values[HOOK_TOTAL_LABEL] = total
    for job in run.hook_jobs:
        if job.seconds is not None:
            values[f"hook: {job.name}"] = job.seconds
    return values


def phase_values(run: RunLog) -> dict[str, float]:
    """Every measured phase for one run, log-based first."""
    values: dict[str, float] = {}
    for phase in PHASES:
        seconds = phase_seconds(run, phase)
        if seconds is not None:
            values[phase.label] = seconds
    values.update(hook_phase_values(run))
    return values


def phase_labels(runs: dict[str, RunLog]) -> list[str]:
    """Every phase label across runs, in report order."""
    labels = [phase.label for phase in PHASES]
    labels += [BOOTSTRAP_LABEL, HOOK_TOTAL_LABEL]
    seen = set(labels)
    for run in runs.values():
        for label in hook_phase_values(run):
            if label not in seen:
                seen.add(label)
                labels.append(label)
    return labels


GENERIC_STEMS = {"create", "install", "setup", "teardown", "suite", "timed", "log"}


def run_name_from_path(path: Path) -> str:
    """Derive the run name from a log file name.

    ``f1v1-setup.log`` and ``f1v1-install.log`` both belong to run ``f1v1``.
    A generic file name (``install.log``) takes its run from the directory
    (``f1v1-timed/install.log`` belongs to run ``f1v1``).
    """
    stem = path.stem
    if stem.lower() in GENERIC_STEMS:
        parent = path.parent.name
        if parent.endswith("-timed"):
            return parent[: -len("-timed")]
        return parent
    for suffix in ("-setup", "-install", "-create", "-teardown", "-suite", "-timed"):
        if stem.endswith(suffix):
            return stem[: -len(suffix)]
    return stem


def read_lines(path: Path) -> Iterable[str]:
    with path.open("r", encoding="utf-8", errors="replace") as handle:
        yield from handle


def match_markers(run: RunLog, path: Path) -> None:
    for line in read_lines(path):
        line = line.rstrip("\n")
        if not line.strip():
            continue
        match = TIMESTAMP_RE.match(line)
        message = line[match.end() :] if match else line
        matched = [marker for marker in MARKERS if marker.pattern.match(message)]
        if not match:
            run.plain_lines += 1
            if matched:
                run.untimestamped_markers += 1
            continue
        stamp, naive = parse_timestamp(match.group("ts"))
        run.naive_timestamps = run.naive_timestamps or naive
        for marker in matched:
            current = run.points.get(marker.key)
            if current is None or stamp < current:
                run.points[marker.key] = stamp


def collect_runs(directory: Path) -> dict[str, RunLog]:
    runs: dict[str, RunLog] = {}
    paths = sorted(p for p in directory.iterdir() if p.is_file() and p.suffix in {".log", ".txt"})
    if not paths:
        paths = sorted(p for p in directory.iterdir() if p.is_file())
    for path in paths:
        name = run_name_from_path(path)
        run = runs.setdefault(name, RunLog(name=name))
        run.files.append(path)
        match_markers(run, path)
    return runs


@dataclass(frozen=True)
class BackwardsInterval:
    """A phase whose end marker precedes its start marker."""

    phase: str
    start_label: str
    end_label: str
    seconds: float


def phase_seconds(run: RunLog, phase: Phase) -> float | None:
    start = run.points.get(phase.start)
    end = run.points.get(phase.end)
    if start is None or end is None:
        return None
    seconds = (end - start).total_seconds()
    # Markers are matched per file and merged, so an out-of-order pair means
    # the logs came from different runs or the clock moved. Report nothing.
    if seconds < 0:
        return None
    return seconds


def backwards_intervals(run: RunLog) -> list[BackwardsInterval]:
    """Every phase whose end timestamp is earlier than its start timestamp."""
    found: list[BackwardsInterval] = []
    for phase in PHASES:
        start = run.points.get(phase.start)
        end = run.points.get(phase.end)
        if start is None or end is None:
            continue
        seconds = (end - start).total_seconds()
        if seconds >= 0:
            continue
        found.append(
            BackwardsInterval(
                phase=phase.label,
                start_label=MARKER_LABELS[phase.start],
                end_label=MARKER_LABELS[phase.end],
                seconds=seconds,
            )
        )
    return found


def logs_out_of_order(run: RunLog) -> bool:
    """True when the install started before the setup finished."""
    setup_done = run.points.get("setup_complete")
    install_start = run.points.get("helm_start")
    if setup_done is None or install_start is None:
        return False
    return install_start < setup_done


def percentile(values: list[float], pct: float) -> float:
    """Nearest-rank percentile, no interpolation."""
    if not values:
        raise ValueError("percentile of an empty list")
    ordered = sorted(values)
    rank = math.ceil(pct / 100 * len(ordered))
    index = min(max(rank - 1, 0), len(ordered) - 1)
    return ordered[index]


def format_seconds(value: float | None) -> str:
    if value is None:
        return "missing"
    if value < 120:
        return f"{value:.0f}s"
    minutes, seconds = divmod(round(value), 60)
    return f"{minutes}m{seconds:02d}s"


def print_markers() -> None:
    print("Marker                                        Source")
    print("--------------------------------------------- ----------------------------------------")
    for marker in MARKERS:
        print(f"{marker.label:<45} {marker.source}")


def print_hook_jobs(run: RunLog) -> None:
    for error in run.hook_errors:
        print(f"  WARNING: hook timings unavailable ({error}); falling back to log markers")
    if not run.kubeconfigs:
        return
    sources = ", ".join(str(path) for path in run.kubeconfigs)
    print(f"  hook jobs from {sources} (namespace {NAMESPACE})")
    if not run.hook_jobs:
        if not run.hook_errors:
            print("    no Helm hook Job found; the hooks may not have run yet")
        return
    print(f"    {'job':<26} {'start (UTC)':<20} {'completion (UTC)':<20} {'duration':>9}")
    for job in run.hook_jobs:
        start = format_iso(job.start) if job.start is not None else "-"
        completion = format_iso(job.completion) if job.completion is not None else "-"
        if job.running:
            completion = f"{completion} (running)"
        print(f"    {job.name:<26} {start:<20} {completion:<29} {format_seconds(job.seconds):>9}")
    print(f"    {HOOK_TOTAL_LABEL}: {format_seconds(hooks_total_seconds(run))} (earliest start to latest completion)")


def print_text(runs: dict[str, RunLog]) -> int:
    measured = 0
    values_by_run = {run.name: phase_values(run) for run in runs.values()}
    for run in runs.values():
        files = ", ".join(path.name for path in run.files) or "no logs"
        print(f"Run {run.name} ({files})")
        if run.untimestamped_markers:
            print(
                f"  {run.untimestamped_markers} phase marker line(s) had no timestamp; "
                "log the step through stamp() (see docs/vcluster-e2e-README.md)"
            )
        if not run.points:
            print("  no timestamped phase marker matched")
        for label, seconds in values_by_run[run.name].items():
            print(f"  {label:<58} {format_seconds(seconds):>8}")
            measured += 1
        print_hook_jobs(run)
        if run.plain_lines:
            print(f"  {run.plain_lines} line(s) had no timestamp and were skipped")
        if run.naive_timestamps:
            print("  timestamps had no timezone; read as UTC")
        for backwards in backwards_intervals(run):
            print(
                f"  WARNING: '{backwards.phase}' runs backwards by {abs(backwards.seconds):.0f}s: "
                f"'{backwards.end_label}' comes before '{backwards.start_label}'; "
                "check the clock and the file pairing"
            )
        if logs_out_of_order(run):
            print(
                "  WARNING: the install log starts before the setup log finishes; check the clock and the file pairing"
            )
        print()

    if not measured:
        print("No phase interval could be computed from these logs and Jobs.")
        print("Re-run the steps through stamp() so every line carries a timestamp, or pass --kubeconfig;")
        print("see docs/vcluster-e2e-README.md.")
        return 1

    print("Per-phase summary (seconds, nearest-rank percentiles)")
    print(f"{'phase':<58} {'n':>3} {'p50':>7} {'p95':>7} {'min':>7} {'max':>7}")
    print("-" * 96)
    for label in phase_labels(runs):
        values = [seconds for run_values in values_by_run.values() if (seconds := run_values.get(label)) is not None]
        if not values:
            print(f"{label:<58} {0:>3} {'-':>7} {'-':>7} {'-':>7} {'-':>7}")
            continue
        print(
            f"{label:<58} {len(values):>3} "
            f"{percentile(values, 50):>7.0f} {percentile(values, 95):>7.0f} "
            f"{min(values):>7.0f} {max(values):>7.0f}"
        )

    print()
    print(f"runs parsed: {len(runs)}")
    missing = [run.name for run in runs.values() if not run.points]
    if missing:
        print(f"runs with no timestamped marker: {', '.join(missing)}")
    print("A phase with n below the number of runs is missing in the other runs; it was not estimated.")
    print("Hook phases need --kubeconfig; 'install: helm' contains the post-install hooks.")
    return 0 if measured else 1


def print_json(runs: dict[str, RunLog]) -> int:
    payload: dict[str, object] = {"runs": {}, "summary": {}}
    run_data: dict[str, object] = {}
    values_by_run = {run.name: phase_values(run) for run in runs.values()}
    measured = sum(len(values) for values in values_by_run.values())
    for run in runs.values():
        phases = {label: round(seconds, 3) for label, seconds in values_by_run[run.name].items()}
        run_data[run.name] = {
            "files": [path.name for path in run.files],
            "phases": phases,
            "hooks": {
                "namespace": NAMESPACE,
                "kubeconfigs": [str(path) for path in run.kubeconfigs],
                "jobs": [
                    {
                        "name": job.name,
                        "startTime": format_iso(job.start) if job.start is not None else None,
                        "completionTime": format_iso(job.completion) if job.completion is not None else None,
                        "running": job.running,
                        "seconds": round(job.seconds, 3) if job.seconds is not None else None,
                    }
                    for job in run.hook_jobs
                ],
                "errors": run.hook_errors,
            },
            "backwards_intervals": [
                {
                    "phase": backwards.phase,
                    "start_marker": backwards.start_label,
                    "end_marker": backwards.end_label,
                    "seconds": round(backwards.seconds, 3),
                }
                for backwards in backwards_intervals(run)
            ],
            "untimestamped_lines": run.plain_lines,
            "naive_timestamps_read_as_utc": run.naive_timestamps,
        }
    payload["runs"] = run_data

    summary: dict[str, object] = {}
    for label in phase_labels(runs):
        values = [seconds for run_values in values_by_run.values() if (seconds := run_values.get(label)) is not None]
        if not values:
            summary[label] = {"n": 0}
            continue
        summary[label] = {
            "n": len(values),
            "p50": round(percentile(values, 50), 3),
            "p95": round(percentile(values, 95), 3),
            "min": round(min(values), 3),
            "max": round(max(values), 3),
        }
    payload["summary"] = summary
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if measured else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Per-phase durations from timestamped vcluster run logs.",
        epilog="Log each step with an ISO-8601 prefix; see docs/vcluster-e2e-README.md, How to measure.",
    )
    parser.add_argument("log_dir", nargs="?", type=Path, help="directory holding one log pair per run")
    parser.add_argument("--json", action="store_true", help="print machine-readable JSON instead of tables")
    parser.add_argument("--markers", action="store_true", help="list the marker lines and their sources, then exit")
    parser.add_argument(
        "--kubeconfig",
        action="append",
        default=[],
        type=Path,
        metavar="PATH",
        help=(
            "kubeconfig of a run's vcluster, or a directory of kubeconfigs; repeatable. "
            f"Reads the Helm hook Jobs in namespace {NAMESPACE} with kubectl"
        ),
    )
    args = parser.parse_args(argv)

    if args.markers:
        print_markers()
        return 0
    if args.log_dir is None:
        parser.error("a log directory is required unless --markers is given")
    if not args.log_dir.is_dir():
        print(f"error: {args.log_dir} is not a directory", file=sys.stderr)
        return 2

    runs = collect_runs(args.log_dir)
    if not runs:
        print(
            f"error: no log files in {args.log_dir} (the script reads the directory's own files, not subdirectories)",
            file=sys.stderr,
        )
        return 2

    attach_hook_jobs(runs, expand_kubeconfig_entries(args.kubeconfig))

    if args.json:
        return print_json(runs)
    return print_text(runs)


if __name__ == "__main__":
    sys.exit(main())
