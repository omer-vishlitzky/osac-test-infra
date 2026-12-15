"""What a ci-observe suite run spent its time on, and why it failed.

One small vocabulary, shared by the rollups and the read side, so every page
names a phase and a failure cause the same way:

- a *suite run* is one VMaaS, CaaS or BMaaS E2E execution (a full-install
  run, a pull-request suite run, or one suite of a merge-queue run), or one
  in-scope integration leg of the osac mono-repo's Tests workflow for the
  four integration suites (fulfillment, operator, BMF, CaaS; see
  IT_WORKFLOW, CI_WORKFLOW and FLAKE_WORKFLOW);
- a *phase* is a group of workflow steps (queue, CI setup, cluster and
  hosts, build, install OSAC, tests, logs and teardown);
- a *cause* is the phase of the first step that failed, plus three causes no
  step can name (timed out, runner lost, blocked request).

Only the standard VMaaS, CaaS and BMaaS suites and the four integration
suites are in scope. Netris, stretched, agentless-net, full-regression, the
named VMaaS installs and every other leg of the Tests workflow (unit tests,
contract checks, the installer and AAP suites) are other scenarios, so they
are not part of the population and `suite_key` returns "" for them.

Pure functions only: no I/O, no clock. The E2E step names come from the
e2e-*-full-install.yml and e2e-vmaas.yml workflows of this repository; the
integration steps come from the osac mono-repo's tests.yml (see
IT_WORKFLOW). A test pins that every step of those jobs lands in a named
phase, so a new step cannot silently fall into "other".
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import UTC, datetime
from urllib.parse import quote


# -- refusals -----------------------------------------------------------------

class FilterRefused(ValueError):
    """A filter value that names no window or population the stores can
    answer. The API answers HTTP 400 with its message: a document for a
    window or population the caller did not ask for would pass for the one
    they did. Shared by every ci-observe store so one error shape answers
    every endpoint."""


def parse_end(value):
    """A UTC date (2026-11-01) or a UTC second-precision time
    (2026-11-01T12:00:00Z), or None when the value is neither. The one
    parser for every window's end, so the pages and the API accept and
    refuse the same values."""
    for pattern in ("%Y-%m-%d", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            return datetime.strptime(value, pattern).replace(tzinfo=UTC)
        except ValueError:
            continue
    return None

# -- pages --------------------------------------------------------------------

# Grafana paths of the ci-observe pages, /d/<uid>/<slug>. The slug is
# Grafana's slug of the title (the em dash becomes e28094). Grafana opens a
# page by its uid, so an old slug still works; a test pins these against the
# provisioned dashboards.
OVERVIEW_PAGE = "/d/ci-observe-home/ci-observe-e28094-overview"
TIME_PAGE = "/d/ci-observe-time/ci-observe-e28094-where-the-time-goes"
FAILURES_PAGE = "/d/ci-observe-failures/ci-observe-e28094-why-runs-fail"
TEST_PAGE = "/d/ci-observe-test/ci-observe-e28094-test-history"
PR_PAGE = "/d/ci-observe-pull-requests/ci-observe-e28094-pull-requests"
RUNS_PAGE = "/d/ci-observe-runs-home/ci-observe-e28094-runs"
RUN_PAGE = "/d/ci-observe-runs/ci-observe-e28094-e2e-run"

# -- suites -------------------------------------------------------------------

SUITES = ("vmaas", "caas", "bmaas", "it-fulfillment", "it-operator", "it-bmf", "it-caas")
SUITE_LABELS = {
    "vmaas": "VMaaS",
    "caas": "CaaS",
    "bmaas": "BMaaS",
    "it-fulfillment": "IT fulfillment",
    "it-operator": "IT operator",
    "it-bmf": "IT BMF",
    "it-caas": "IT CaaS",
    "all": "All suites",
}

# The stored workflow names that are one in-scope suite. The exporter stores
# the run name GitHub reports, so a pull-request suite run appears as
# "E2E suite · vmaas · #123 · <sha>" and a merge-queue suite as
# "E2E vmaas (merge queue)". Lowercased, exact.
SUITE_WORKFLOWS = {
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
    ),
    "bmaas": (
        "e2e bmaas full install",
        "e2e bmaas pr suite",
        "e2e bmaas (pull requests)",
        "e2e bmaas (merge queue)",
    ),
    # The osac mono-repo's integration-test legs: the exporter stores each
    # in-scope leg of an "Integration Tests" or "CI" run under its suite's
    # name, and each flake-campaign repetition under the suite's
    # flake-detection name (see workflow-exporter.py's
    # _integration_leg_records), so these read like any other suite's
    # workflows.
    "it-fulfillment": ("it fulfillment (tests)", "it fulfillment (flake detection)"),
    "it-operator": ("it operator (tests)", "it operator (flake detection)"),
    "it-bmf": ("it bmf (tests)", "it bmf (flake detection)"),
    "it-caas": ("it caas (tests)", "it caas (flake detection)"),
}
SUITE_PREFIXES = {suite: (f"e2e suite · {suite} · ",) for suite in SUITES if not suite.startswith("it-")}
_WORKFLOW_SUITE = {name: suite for suite, names in SUITE_WORKFLOWS.items() for name in names}

# The osac mono-repo's three callers of the reusable tests.yml, which runs
# one job per unit- or integration-test leg (.github/ci-tests.yml). GitHub
# names each run after the CALLER, never tests.yml's own name "Tests", and
# each leg is a called job named after its `kind` input ("it-fulfillment-service",
# "it-osac-operator", "it-bare-metal-fulfillment-operator", "it-caas"; the
# called job carries the caller's job name as a prefix, so the last " / "
# part is the leg; a leg with a `dir` input names that instead).
#
# "Integration Tests" (.github/workflows/integration-tests.yml) runs EVERY
# integration leg on a schedule (2x/day), by hand and from the nightly
# build: one run holds all of them at once.
# "CI" (.github/workflows/ci.yml) runs on every pull request and merge
# queue entry: its `plan` job picks the legs the change touches, so a run
# holds zero or more of them among its other checks (unit, contract, helm,
# ui) -- the bulk of all integration volume.
# "Flake detection" (.github/workflows/flake-detection.yml) runs campaigns
# (~2x/week, by hand): a matrix of repetition jobs ("Integration repetition
# N", up to 256) each calls Integration Tests again, so ONE campaign run
# holds a hundred-plus executions of every leg on one FIXED commit,
# deliberately repeated to measure flakiness. The exporter stores one suite
# row per repetition (each repetition job has its own id) under the suite's
# flake-detection name below, with the trigger "flake".
#
# The matrices also run the unit, contract, installer, preflight and AAP
# legs; those are out of scope, and only the four kinds below name a suite
# ci-observe counts. The exporter stores one suite row per in-scope leg job
# a run contains (workflow-exporter.py's _integration_leg_records), so a
# multi-leg run counts each leg with its own conclusion.
IT_WORKFLOW = "Integration Tests"
CI_WORKFLOW = "CI"
FLAKE_WORKFLOW = "Flake detection"
IT_JOB_SUITES = {
    "it-fulfillment-service": "it-fulfillment",
    "it-osac-operator": "it-operator",
    "it-bare-metal-fulfillment-operator": "it-bmf",
    "it-caas": "it-caas",
}
# The CI workflow runs its fulfillment legs sharded: tests.yml names each
# called job after its kind plus the group number
# ("it-fulfillment-service-group-2"), while the Tests and flake callers
# pass no group. The shard is an execution detail of the same suite -- one
# run+suite holds every group's bundle -- so the kind a leg job name gives
# up has it stripped.
IT_LEG_GROUP_RE = re.compile(r"-group-\d+$")


def integration_leg_kind(job_name: str) -> str:
    """The integration-test kind of a leg job's name ("it-fulfillment-service"):
    the last " / " part, lowercased, with any Fulfillment group number
    stripped (see IT_LEG_GROUP_RE). The unit, installer and preflight legs
    keep their last part and simply match no suite."""
    return IT_LEG_GROUP_RE.sub("", (job_name or "").strip().rsplit(" / ", 1)[-1].lower())


# The stored workflow name of one integration suite's Tests runs (display
# case; suite_key reads the lowercased form through SUITE_WORKFLOWS).
IT_SUITE_WORKFLOWS = {
    "it-fulfillment": "IT fulfillment (Tests)",
    "it-operator": "IT operator (Tests)",
    "it-bmf": "IT BMF (Tests)",
    "it-caas": "IT CaaS (Tests)",
}
# The stored workflow name of one integration suite's flake-campaign
# repetition rows: the same suites, named by their caller so trigger_key
# reads "flake" off them (the way "(merge queue)" names the merge queue)
# and the default population can leave the campaigns out -- a hundred
# repetitions of one fixed commit would swamp every pass rate. They are
# counted only when the Started by filter asks for them by name.
IT_FLAKE_SUITE_WORKFLOWS = {
    "it-fulfillment": "IT fulfillment (Flake detection)",
    "it-operator": "IT operator (Flake detection)",
    "it-bmf": "IT BMF (Flake detection)",
    "it-caas": "IT CaaS (Flake detection)",
}

PR_IN_NAME_RE = re.compile(r"#(\d+)")
SHA_IN_NAME_RE = re.compile(r" · ([0-9a-f]{7,40})$")


def suite_key(workflow: str | None) -> str:
    """The suite an in-scope workflow names ("vmaas", "caas", "bmaas",
    "it-fulfillment", ...), "" otherwise."""
    name = (workflow or "").strip().lower()
    if name in _WORKFLOW_SUITE:
        return _WORKFLOW_SUITE[name]
    for suite, prefixes in SUITE_PREFIXES.items():
        if name.startswith(prefixes):
            return suite
    return ""


def suite_label(suite: str) -> str:
    return SUITE_LABELS.get(suite, suite or "Unknown")


# -- triggers -----------------------------------------------------------------

TRIGGERS = ("pr", "merge_queue", "scheduled", "manual", "push", "flake", "other")
TRIGGER_LABELS = {
    "pr": "Pull request",
    "merge_queue": "Merge queue",
    "scheduled": "Scheduled",
    "manual": "Manual",
    "push": "Push",
    "flake": "Flake detection",
    "other": "Other",
}


def trigger_key(event: str | None, workflow: str | None) -> str:
    """Why the suite ran. A pull-request suite is started by the decision with
    workflow_dispatch, so its name, not its event, says it is a PR run."""
    event = (event or "").strip().lower()
    name = (workflow or "").strip().lower()
    if event == "merge_group" or name.endswith("(merge queue)"):
        return "merge_queue"
    if name.endswith("(flake detection)") or name == FLAKE_WORKFLOW.lower():
        return "flake"
    if event == "pull_request" or name.startswith("e2e suite · ") or name.endswith((" pr suite", "(pull requests)")):
        return "pr"
    if event == "schedule":
        return "scheduled"
    if event == "workflow_dispatch":
        return "manual"
    if event == "push":
        return "push"
    return "other"


def trigger_selected(selected: str, trigger: str) -> bool:
    """Whether a row's trigger passes the Started by filter. "all" is the
    suite-health population: every trigger except the flake-detection
    campaigns, whose hundred-plus repetitions of one fixed commit would
    swamp every pass rate -- their pass rate IS the flake rate, so they are
    counted only when asked for by name."""
    if selected == "flake":
        return trigger == "flake"
    if trigger == "flake":
        return False
    return selected == "all" or trigger == selected


def pr_number(pr_display: str | None, workflow: str | None) -> str:
    """The pull request a suite run tested, as digits, or ""."""
    match = re.fullmatch(r"#?(\d+)", (pr_display or "").strip())
    if match:
        return match.group(1)
    if (workflow or "").lower().startswith("e2e suite · "):
        match = PR_IN_NAME_RE.search(workflow or "")
        if match:
            return match.group(1)
    return ""


def tested_sha(workflow: str | None, head_sha: str | None) -> str:
    """The commit the suite tested. A pull-request suite run starts from the
    default branch, so its head_sha is main; the commit is in its name."""
    match = SHA_IN_NAME_RE.search((workflow or "").strip())
    if match and (workflow or "").lower().startswith("e2e suite · "):
        return match.group(1)
    return (head_sha or "").strip()


# -- test identity ------------------------------------------------------------

# A test is named three ways: a pytest node id in the trace
# ("tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create[x]"), and a
# JUnit classname plus name in the artifact, dotted
# ("tests.e2e.vmaas.sanity.test_vm.TestVm" + "test_create[x]") or, from some
# plugins, slashed. All three become one canonical key:
# "tests.e2e.vmaas.sanity.test_vm::TestVm::test_create[x]".


def canonical_test_key(test_id: str | None) -> str:
    """The canonical key of a test, from a node id or a JUnit "classname::name"."""
    value = (test_id or "").strip()
    if not value:
        return ""
    head, sep, tail = value.partition("::")
    if not sep:
        return value
    if head.endswith(".py"):
        module = head[:-3].replace("/", ".")
        return f"{module}::{tail}"
    # A JUnit classname: the module path, then any test classes. Modules are
    # lowercase by convention and test classes are CamelCase, so the first
    # capitalized component starts the classes.
    components = [part for part in re.split(r"[./]", head) if part]
    split = next((index for index, part in enumerate(components) if part[:1].isupper()), len(components))
    module = ".".join(components[:split])
    classes = components[split:]
    return "::".join([module, *classes, tail]) if module else "::".join([*classes, tail])


def describe_test(key: str) -> dict:
    """{name, group, suite} for a canonical key: the short name a reader
    recognizes ("test_vm::TestVm::test_create"), the directory under
    tests/e2e ("vmaas/sanity") and the suite directory it lives in."""
    module, _, rest = (key or "").partition("::")
    parts = module.split(".")
    leaf = parts[-1] if parts else module
    inner = parts[2:-1] if parts[:2] == ["tests", "e2e"] else parts[:-1]
    group = "/".join(inner)
    suite = inner[0] if inner and inner[0] in SUITES else ""
    return {"name": f"{leaf}::{rest}" if rest else leaf, "group": group, "suite": suite}


# A data link's URL reaches the browser through Grafana's encodeURI, which
# percent-encodes the "%" of an already encoded value once more: "%3A" arrives
# as "%3A" and the page looks for a test that does not exist. So a key goes
# into a link as itself when encodeURI turns it into a valid query value
# (it encodes "[", "]" and spaces, and leaves these characters alone), and
# otherwise as "~" and a hash of the key, which test_for_link_value maps back.
LINK_SAFE_KEY_RE = re.compile(r"[A-Za-z0-9._:/\-\[\]()@!*',;$ ]+")


def test_link_value(key: str) -> str:
    """The form of a canonical test key that a page link and the Test drop-down carry."""
    if LINK_SAFE_KEY_RE.fullmatch(key or ""):
        return key
    return "~" + hashlib.sha1((key or "").encode()).hexdigest()[:16]


def test_for_link_value(value: str, keys) -> str:
    """The key among `keys` a link value names; "" when none does."""
    if not value.startswith("~"):
        return value if value in keys else ""
    return next((key for key in keys if test_link_value(key) == value), "")


def link_to_test(test_id: str | None, days=30, suite: str = "", end: str = "") -> str:
    """The Test history page of one test, from any of its three names, over
    the same window: its days and, for a past window, its end (a validated
    date or UTC time, which a data link carries as it is)."""
    key = canonical_test_key(test_id)
    if suite not in SUITES:
        suite = describe_test(key)["suite"] or "all"
    return (f"{TEST_PAGE}?var-test={test_link_value(key)}&var-days={int(days)}&var-suite={suite}"
            + (f"&var-end={end}" if end else ""))


def link_to_suite(page: str, suite: str = "all", days=7, repo: str = "", trigger: str = "all",
                  end: str = "") -> str:
    """A page filtered to one suite (or all), keeping the reader's filters
    and window: the pages' Window takes any whole number of days, so the
    page counts the same days the link was made from."""
    suite = suite if suite in SUITES else "all"
    return (
        f"{page}?var-suite={suite}&var-days={int(days)}"
        f"&var-repo={quote(repo or 'all', safe='')}&var-trigger={quote(trigger or 'all', safe='')}"
        + (f"&var-end={end}" if end else "")
    )


# -- phases -------------------------------------------------------------------

# The eight categorical colors, in their fixed order. A chart gives its
# series slot 1, 2, 3... in order, never skipping. The order keeps neighbors
# apart for color-blind readers: validated on Grafana's dark (#181b1f) and
# light (#ffffff) panels, worst adjacent CVD delta E 8.4, normal vision 19.3.
PALETTE = ("#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300", "#9085e9", "#e66767")

# (key, label, color). Ordered as a run executes them.
PHASES = (
    ("queue", "Waiting for a runner", PALETTE[0]),
    ("prepare", "CI setup", PALETTE[1]),
    ("cluster", "Cluster and hosts", PALETTE[2]),
    ("build", "Build", PALETTE[3]),
    ("install", "Install OSAC", PALETTE[4]),
    ("test", "Tests", PALETTE[5]),
    ("collect", "Logs and teardown", PALETTE[6]),
    ("other", "Other steps", PALETTE[7]),
)
PHASE_KEYS = tuple(key for key, _, _ in PHASES)
PHASE_LABELS = {key: label for key, label, _ in PHASES}
STEP_PHASES = tuple(key for key in PHASE_KEYS if key != "queue")

# Exact step names first: they are the workflows' own words.
_STEP_PHASE = {
    # CI setup: the runner, the code, credentials and tools.
    "set up job": "prepare",
    "checkout repository": "prepare",
    "overlay tests from osac mono-repo": "prepare",
    "validate and bootstrap": "prepare",
    "resolve and validate components input": "prepare",
    "reject stamped-image overrides in oci mode": "prepare",
    "authorize fork pr": "prepare",
    "fetch and write secrets": "prepare",
    "fetch caas secrets": "prepare",
    "fetch and merge stage registry credential": "prepare",
    "fetch and merge prod registry credential": "prepare",
    "fetch konflux dev registry credential": "prepare",
    "ensure helm and yq are available": "prepare",
    "install grpcurl": "prepare",
    "prepare installer": "prepare",
    "read approle credentials": "prepare",
    "retrieve secrets from vault": "prepare",
    "write secrets": "prepare",
    # Steps of the osac mono-repo's Tests workflow (the integration suites):
    # the code, the language toolchains and the Kind/Helm/ginkgo binaries.
    # "Run ./.github/actions/setup-go" is an unnamed step, which GitHub names
    # after the action it runs; "Run actions/checkout@<sha>" (also unnamed)
    # the "checkout" fallback pattern below already covers.
    "run ./.github/actions/setup-go": "prepare",
    "run ./.github/actions/setup-python": "prepare",
    "set up go": "prepare",
    "set up python": "prepare",
    "install kind": "prepare",
    "install ginkgo": "prepare",
    # The BMaaS full-install workflow's NetBox inventory backend (PR #628).
    "install uv": "prepare",
    # The test cluster and its virtual hosts.
    "set clone name": "cluster",
    "prepare cluster environment": "cluster",
    "boot cluster clone": "cluster",
    "prepare cluster prerequisites": "cluster",
    "activate ironic": "cluster",
    "setup virtual baremetalhosts": "cluster",
    "setup virtual netbox devices": "cluster",
    "setup caas agent": "cluster",
    # Build what the run installs and tests with.
    "log in to the chart's oci registry": "build",
    "resolve chart version to install": "build",
    "pull resolved chart and read its stamped image refs": "build",
    "extract osac cli from resolved staged image": "build",
    "build and load component images": "build",
    "extract osac cli from published image (fallback)": "build",
    "extract osac cli": "build",
    "build test image": "build",
    # Install OSAC and what it needs.
    "install infrastructure operators": "install",
    "install osac": "install",
    "deploy osac": "install",
    "resolve deployed fulfillment-service image": "install",
    "create test adapter route for metering tests": "install",
    # The Tests workflow's installs: make install-infra creates the Kind
    # cluster and installs the operators on it in one step, and the CaaS
    # leg's make prepare builds and installs everything the suite runs
    # against.
    "install infrastructure on kind": "install",
    "prepare caas integration environment": "install",
    # Run the suite.
    "resolve effective test suite (fallback if tier dir is empty)": "test",
    "resolve effective test suite (fail if requested tier is empty)": "test",
    "resolve effective test selection": "test",
    "run e2e tests": "test",
    "run e2e tests (ci-observe capture)": "test",
    "run caas e2e tests": "test",
    "run integration tests": "test",
    "run caas integration tests": "test",
    # A live check of the product against the installed cluster (the BMF
    # leg's NetBox secret lookup), between the install and the suite.
    "test bmf netbox secret lookup": "test",
    # Afterwards: evidence, cleanup and notifications.
    "gather compact boot diagnostics": "collect",
    "gather cluster logs": "collect",
    "gather cluster logs (job cancelled, short cap)": "collect",
    "teardown": "collect",
    "scan and upload artifacts": "collect",
    "scan and upload artifacts (job cancelled)": "collect",
    "collect diagnostic logs": "collect",
    "collect caas diagnostics": "collect",
    "authenticate for ai diagnosis": "collect",
    "run ai failure diagnosis": "collect",
    "notify slack on failure": "collect",
    "prepare ai diagnosis for slack": "collect",
    "post ai diagnosis to slack thread": "collect",
    "ping chai-bot to verify failure": "collect",
    "complete job": "collect",
}

# Fallbacks for a renamed or new step, most specific first.
_STEP_PATTERNS = (
    # An unnamed actions/upload-artifact step appears as
    # "Run actions/upload-artifact@<sha>" (the Tests workflow's bundles), so
    # the upload word also matches mid-line, not only at a step's start.
    (re.compile(r"^post |^(gather|collect|teardown|scan and upload|upload|destroy|clean ?up)\b"
                r"|\bupload-artifact\b|\bupload artifacts?\b"), "collect"),
    (re.compile(r"\b(e2e|pytest)\b.*\btests?\b|^run .*tests?\b|^resolve effective test"), "test"),
    (re.compile(r"slack|ai (failure )?diagnosis|chai-bot|notify"), "collect"),
    (re.compile(r"^(install|deploy) (osac|infrastructure operators)|^setup osac|metering"), "install"),
    (re.compile(r"cluster|clone|baremetalhost|virtual host|caas agent"), "cluster"),
    (re.compile(r"^build |image|chart|^extract osac cli"), "build"),
    (re.compile(r"checkout|secret|credential|vault|approle|token|authorize|validate|bootstrap|^fetch |^ensure |"
                r"^install (grpcurl|helm|yq|kind|ginkgo|tools?)|^set up [a-z]"
                r"|^run \./\.github/actions/setup-"), "prepare"),
    # The gate and queue bookkeeping a suite run does before it starts: its
    # check run, readiness, superseded runs, the pull request and its labels,
    # and the shared suite-inputs action.
    (re.compile(r"\bgate\b|readiness|superseded|^read the |/suite-inputs@"), "prepare"),
)

# Steps whose failure means the request itself was refused: an unapproved
# fork, or inputs the workflow rejects. Nothing was installed or tested.
BLOCKED_STEPS = frozenset({
    "authorize fork pr",
    "reject stamped-image overrides in oci mode",
    "resolve and validate components input",
})


def step_phase(step: str | None, job: str | None = "") -> str:
    """The phase a workflow step belongs to."""
    name = (step or "").strip().lower()
    if name in _STEP_PHASE:
        return _STEP_PHASE[name]
    job_leaf = (job or "").strip().lower().rsplit(" / ", 1)[-1]
    if job_leaf == "verify":
        # The pull-request suite's input check, a job of its own.
        return "prepare"
    for pattern, phase in _STEP_PATTERNS:
        if pattern.search(name):
            return phase
    return "other"


# -- message signatures -------------------------------------------------------

# A failure message with its instance-specific parts replaced, so the same
# error in two runs groups together. Shared vocabulary: the insights pages
# group test errors with it, and the artifact-log rollup labels install and
# infrastructure errors with it.
MESSAGE_SIGNATURE_RES = (
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<id>"),
    (re.compile(r"\b(?=[A-Za-z0-9._-]*\d)[A-Za-z0-9]+(?:[._-][A-Za-z0-9]+)+\b"), "<id>"),
    (re.compile(r"\b(?=[0-9a-f]*\d)[0-9a-f]{7,}\b", re.I), "<id>"),
    # A filesystem path in prose: the variable part of messages like
    # "skipping a dir without errors: /manifests", which otherwise split
    # into one signature per directory and crowd the ranking. The path is
    # rarely the signal; where it is, the kind and the raw line carry it.
    (re.compile(r"(?<![\w`\"'])/(?:[\w.-]+/)*[\w.-]+"), "<path>"),
    (re.compile(r"\b\d+(\.\d+)?s?\b"), "N"),
)


# A line that reports an error: the strong patterns the gather script's own
# summary greps for, minus its noise filter (a zero counter is not an
# error). The artifact-log rollup reads bundles with them and the
# root-cause fingerprint reads a failing step's job log with them, so a
# line is an error line in both or in neither.
ERROR_LINE_RE = re.compile(r"(?i)\b(errors?|panick?|fatal|fail(ed|ure)?|unreachable|exception|traceback)\b")
NOT_ERROR_RE = re.compile(r"(?i)\b(fail(ed|ure)?|unreachable|errors?)\s*[=:]\s*0\b")


def message_signature(message):
    """A failure message with its instance-specific parts replaced, so the
    same error in two runs groups together."""
    text = " ".join((message or "").split())
    for pattern, replacement in MESSAGE_SIGNATURE_RES:
        text = pattern.sub(replacement, text)
    return text[:200]


# -- failure causes -----------------------------------------------------------

# (key, label, area, color). The area is the one-word answer to "did my code
# break, or did CI?".
# The areas a chart shows, one color each; a cause wears its area's color.
AREAS = ("Tests", "Build", "OSAC install", "CI infrastructure", "Blocked")
AREA_COLORS = dict(zip(AREAS, PALETTE, strict=False))
# The field a document counts an area's failures in.
AREA_KEYS = {
    "Tests": "area_tests",
    "Build": "area_build",
    "OSAC install": "area_install",
    "CI infrastructure": "area_infra",
    "Blocked": "area_blocked",
}
CAUSES = (
    ("test", "Tests failed", "Tests", AREA_COLORS["Tests"]),
    ("build", "Build failed", "Build", AREA_COLORS["Build"]),
    ("install", "OSAC install failed", "OSAC install", AREA_COLORS["OSAC install"]),
    ("cluster", "Cluster or host setup failed", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    ("prepare", "CI setup failed", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    ("collect", "Logs or teardown failed", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    ("timeout", "Timed out", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    ("runner", "Runner lost", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    ("blocked", "Blocked request", "Blocked", AREA_COLORS["Blocked"]),
    ("other", "Other step failed", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
    # Not a cause anyone wants on a page: the honest answer when neither
    # the failed-step text nor the timeline can name one. It rolls up with
    # CI infrastructure (where the fabricated "Runner lost" put it too),
    # but the label says what is true instead of blaming CI.
    ("unknown", "Cause unknown: no step data", "CI infrastructure", AREA_COLORS["CI infrastructure"]),
)
CAUSE_KEYS = tuple(key for key, *_ in CAUSES)
CAUSE_LABELS = {key: label for key, label, _, _ in CAUSES}
CAUSE_AREAS = {key: area for key, _, area, _ in CAUSES}

FAILED_CONCLUSIONS = frozenset({"failure", "timed_out", "startup_failure"})
# A failure's root cause is the earliest phase that failed: a teardown error
# after a failed test is not why the run failed.
_PHASE_ORDER = {key: index for index, key in enumerate(PHASE_KEYS)}


def result_key(conclusion: str | None) -> str:
    """"passed", "failed", "cancelled" or "other" for a GitHub conclusion."""
    value = (conclusion or "").strip().lower()
    if value == "success":
        return "passed"
    if value in FAILED_CONCLUSIONS:
        return "failed"
    if value == "cancelled":
        return "cancelled"
    return "other"


def failed_steps(failed_step_text: str | None) -> list[tuple[str, str]]:
    """[(job, step), ...] from the exporter's "job → step; job → step" text."""
    entries = []
    for entry in (failed_step_text or "").split("; "):
        if not entry.strip():
            continue
        job, _, step = entry.rpartition(" → ")
        entries.append((job.strip(), step.strip()))
    return entries


def failure_cause(conclusion: str | None, failed_step_text: str | None, timeline: list | None = None) -> dict:
    """Why a failed suite run failed: {cause, label, area, step, phase}.

    The first failed step in run order decides; when the exporter stored the
    run's timeline, a step GitHub cancelled at the time limit names a timeout,
    and a failure with no failed or cancelled step is a lost runner. Returns
    the empty cause for a run that did not fail.
    """
    if result_key(conclusion) != "failed":
        return {"cause": "", "label": "", "area": "", "step": "", "phase": ""}
    steps = failed_steps(failed_step_text)
    if steps:
        job, step = min(
            steps, key=lambda entry: (_PHASE_ORDER.get(step_phase(entry[1], entry[0]), 99))
        )
        phase = step_phase(step, job)
        if step.strip().lower() in BLOCKED_STEPS:
            cause = "blocked"
        elif (conclusion or "").lower() == "timed_out":
            cause = "timeout"
        else:
            cause = phase if phase in CAUSE_LABELS else "other"
        return _cause(cause, step, phase)
    cancelled = _cancelled_step(timeline)
    if (conclusion or "").lower() == "timed_out" or cancelled:
        step = cancelled[1] if cancelled else ""
        return _cause("timeout", step, step_phase(step, cancelled[0]) if cancelled else "")
    if not timeline:
        # No failed-step text and no timeline: the data to name a cause is
        # missing, and "Runner lost" is a confident claim that blames CI.
        # "unknown" says what is true; the audit's sample comparison still
        # flags the row.
        return _cause("unknown", "", "")
    return _cause("runner", "", "")


def _cause(cause: str, step: str, phase: str) -> dict:
    return {
        "cause": cause,
        "label": CAUSE_LABELS[cause],
        "area": CAUSE_AREAS[cause],
        "step": step,
        "phase": phase,
    }


def _cancelled_step(timeline):
    """(job, step) of the step GitHub cancelled inside a failed job: what a
    job that hit its time limit looks like. None when there is none."""
    for job in timeline or []:
        if (job.get("conclusion") or "") not in ("failure", "timed_out"):
            continue
        for step in job.get("steps") or []:
            if (step.get("conclusion") or "") == "cancelled":
                return job.get("name") or "", step.get("name") or ""
    return None


# -- rollup passes ----------------------------------------------------------

# When each hourly rollup last finished a pass, new data or not, in
# trends.db. The pages read it to say how old their numbers are: a timer that
# stops leaves its last pass behind and the gap grows.
ROLLUP_PASSES_SCHEMA = """
CREATE TABLE IF NOT EXISTS rollup_passes (
    job TEXT PRIMARY KEY,
    finished_at TEXT NOT NULL,
    summary TEXT NOT NULL DEFAULT '',
    pending INTEGER NOT NULL DEFAULT 0
)
"""


def record_pass(conn, job: str, now: datetime, summary: str = "", pending: int = 0) -> None:
    """Remember that `job` ("trends", "spans", "logs") finished a pass at
    `now`, and how many runs it had to read are left for its next passes
    (`pending`: the shared GitHub budget or the pass's own bound stopped its
    reads), which the pages say next to the pass's time.

    `pending` is also a migration run here for stores older than the column
    (fresh stores carry it from ROLLUP_PASSES_SCHEMA). Two openers can be
    inside this function at once -- two timer fires overlap, or a deploy
    restarts the unit next to an on-time fire, in another thread or another
    process -- and the migration must survive that. A loose check-then-add
    does not: both openers read the old schema, both run the ALTER TABLE,
    and the second dies on "duplicate column name: pending", taking its
    whole pass with it. BEGIN IMMEDIATE takes the store's write lock
    BEFORE the schema is read, so a second opener waits for the migration
    in flight and then finds the column already there, whatever the
    interleaving. That also frames the contract: the connection must
    arrive outside any transaction -- sqlite refuses a second BEGIN
    loudly, and no caller may hold the lock this check depends on."""
    conn.execute("BEGIN IMMEDIATE")
    with conn:
        conn.execute(ROLLUP_PASSES_SCHEMA)
        columns = {row[1] for row in conn.execute("PRAGMA table_info(rollup_passes)")}
        if "pending" not in columns:
            conn.execute("ALTER TABLE rollup_passes ADD COLUMN pending INTEGER NOT NULL DEFAULT 0")
        conn.execute(
            "INSERT INTO rollup_passes (job, finished_at, summary, pending) VALUES (?, ?, ?, ?)"
            " ON CONFLICT(job) DO UPDATE SET finished_at = excluded.finished_at, summary = excluded.summary,"
            " pending = excluded.pending",
            (job, now.strftime("%Y-%m-%dT%H:%M:%SZ"), summary, int(pending)),
        )


# -- timelines ----------------------------------------------------------------

def parse_time(value) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def seconds_between(start, end) -> float | None:
    first, last = parse_time(start), parse_time(end)
    if first is None or last is None:
        return None
    return max(0.0, (last - first).total_seconds())


def load_timeline(value) -> list:
    """The stored timeline_json as a list; [] for empty or unreadable text."""
    if not value:
        return []
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return []
    return parsed if isinstance(parsed, list) else []


def main_job(timeline: list) -> dict | None:
    """The job that ran the suite: the one named ".../ e2e" (or "e2e"), else
    the job that ran longest. The pull-request suite also has a short
    "verify" job on a GitHub-hosted runner, which is not the suite."""
    jobs = [job for job in timeline if job.get("started_at")]
    if not jobs:
        return None
    named = [job for job in jobs if (job.get("name") or "").strip().lower().rsplit(" / ", 1)[-1] == "e2e"]
    if named:
        return named[-1]
    return max(jobs, key=lambda job: seconds_between(job.get("started_at"), job.get("completed_at")) or 0)


def run_phases(timeline: list | None, steps: list | None = None) -> dict:
    """{phase: seconds} for one suite run, plus `queue_s` and `total_s`.

    With a timeline: each step's own start and end, the main job's wait for a
    runner as `queue`, and the wall clock from the first job's creation to
    the last job's completion as `total_s`. Without one (a row stored before
    timelines existed): the stored step durations, no queue, and `total_s`
    None so the caller can fall back to the stored run duration.
    """
    phases = dict.fromkeys(PHASE_KEYS, 0.0)
    measured = False
    if timeline:
        for job in timeline:
            for step in job.get("steps") or []:
                seconds = seconds_between(step.get("started_at"), step.get("completed_at"))
                if seconds is None:
                    continue
                phases[step_phase(step.get("name"), job.get("name"))] += seconds
                measured = True
        main = main_job(timeline)
        queue = seconds_between(main.get("created_at"), main.get("started_at")) if main else None
        if queue is not None:
            phases["queue"] = queue
        created = [parse_time(job.get("created_at")) for job in timeline]
        completed = [parse_time(job.get("completed_at")) for job in timeline]
        created = [moment for moment in created if moment]
        completed = [moment for moment in completed if moment]
        total = (max(completed) - min(created)).total_seconds() if created and completed else None
        return {
            "phases": phases,
            "queue_s": queue,
            "total_s": max(0.0, total) if total is not None else None,
            "measured": measured,
            "source": "timeline",
        }
    for step in steps or []:
        seconds = step.get("duration_s")
        if not isinstance(seconds, (int, float)):
            continue
        phases[step_phase(step.get("name"))] += float(seconds)
        measured = True
    return {"phases": phases, "queue_s": None, "total_s": None, "measured": measured, "source": "steps"}


# ---------------------------------------------------------------------------
# The daily check against GitHub
# ---------------------------------------------------------------------------
# ci_observe_audit.py (ci-observe-audit.timer) writes its result next to the
# stores. The pages print its summary; they compute nothing from it.
AUDIT_FILE_NAME = "ci-observe-audit.json"
# The timer runs daily; a check older than this is late.
AUDIT_LATE_HOURS = 36


def read_audit_summary(path: str) -> dict | None:
    """The summary block of the last check; None when no check has written
    one yet. A file that exists but cannot be read or holds no summary is
    {"unreadable": reason}: a broken result is not "not checked yet"."""
    try:
        with open(path, encoding="utf-8") as handle:
            document = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as error:
        return {"unreadable": f"{os.path.basename(path)} could not be read: {error}"}
    summary = document.get("summary") if isinstance(document, dict) else None
    if not isinstance(summary, dict):
        return {"unreadable": f"{os.path.basename(path)} holds no summary"}
    return summary


def _audit_test_notes(tests: dict, when: str) -> list[str]:
    """What the daily check found about test results and failed tests."""
    notes = []
    repo = tests.get("private_repo") or "the private artifact repository"
    if tests.get("private_readable") is False:
        notes.append(f"the check against GitHub ({when}) cannot read {repo}, where scheduled and manual E2E runs "
                     f"publish their JUnit files ({tests.get('private_note') or 'no access'}): the test results and "
                     "failed tests of those runs are missing")
    if tests.get("runs_missing"):
        since = (tests.get("missing_since") or "")[:10]
        reasons = "; ".join(f"{count:,}: {reason}" for reason, count in tests.get("missing_reasons") or [])
        notes.append(f"{tests['runs_missing']:,} of {tests.get('runs', 0):,} suite runs that ran their tests have "
                     f"no test results" + (f", the first from {since}" if since else "")
                     + (f" ({reasons})" if reasons else ""))
    failed = tests.get("failed_runs", 0)
    if tests.get("pages_error"):
        notes.append(f"{tests['pages_error']} of {failed} runs that failed in their tests cannot show their failed "
                     f"tests on their run page: {tests.get('page_error') or 'see ' + AUDIT_FILE_NAME}")
    if tests.get("pages_claim_none"):
        notes.append(f"{tests['pages_claim_none']} of {failed} runs that failed in their tests show no failed test "
                     f"on their run page ({AUDIT_FILE_NAME} lists them)")
    if tests.get("pages_differ"):
        notes.append(f"{tests['pages_differ']} of {failed} runs that failed in their tests list other failed tests "
                     f"on their run page than in their JUnit file ({AUDIT_FILE_NAME} lists them)")
    if tests.get("history_differ"):
        notes.append(f"{tests['history_differ']} of {failed} runs that failed in their tests have other failed "
                     f"tests in the test history than in their JUnit file ({AUDIT_FILE_NAME} lists them)")
    return notes


def audit_lines(summary: dict | None, now: datetime, part: str) -> tuple[str, list[str]]:
    """(source, notes) for one page: the line next to "Data as of" and what
    the check found, for "Missing or partial data". part is "e2e" for the run
    pages and "prs" for the Pull requests page."""
    if summary and summary.get("unreadable"):
        reason = summary["unreadable"]
        return (f"The check against GitHub cannot be read ({reason})",
                [f"the result of the daily check against GitHub cannot be read ({reason}), so nothing is known"
                 " about how this page compares with GitHub"])
    block = (summary or {}).get(part)
    checked = parse_time((summary or {}).get("checked_at"))
    if not block or checked is None:
        return "Not checked against GitHub yet (ci-observe-audit.timer)", []
    when = f"{checked:%Y-%m-%d %H:%M} UTC"
    notes = []
    hours = (now - checked).total_seconds() / 3600
    if hours > AUDIT_LATE_HOURS:
        notes.append(f"the last check against GitHub ran {hours:.0f} h ago ({when}); the daily check is late")
    if part == "e2e":
        listed_from = parse_time(block.get("listed_from"))
        since = f" since {listed_from:%Y-%m-%d}" if listed_from else ""
        source = (f"Checked against GitHub {when}: {block.get('runs_listed', 0):,} completed suite runs{since}, "
                  f"{block.get('runs_missing', 0):,} not stored; {block.get('sample', 0)} sampled runs, "
                  f"{block.get('sample_differ', 0)} differ")
        if block.get("runs_missing"):
            notes.append(f"the check against GitHub ({when}) found {block['runs_missing']:,} of "
                         f"{block.get('runs_listed', 0):,} completed suite runs{since} not stored")
        if block.get("runs_other_result"):
            notes.append(f"the check against GitHub ({when}) found {block['runs_other_result']:,} stored runs "
                         "with an outdated result or attempt")
        if block.get("sample_differ"):
            notes.append(f"{block['sample_differ']} of {block.get('sample', 0)} sampled runs differ from GitHub "
                         f"({AUDIT_FILE_NAME} lists them)")
        if block.get("recount_ok") is False:
            notes.append("the Overview's counts differ from a recount of the stored rows by the documented scope")
        if block.get("lists_incomplete"):
            notes.append(f"GitHub could not list every run of {block['lists_incomplete']} workflows; "
                         "the check covers the rest")
        tests = (summary or {}).get("tests")
        if tests:
            source += (f"; test results stored for {tests.get('runs_with_results', 0):,} of "
                       f"{tests.get('runs', 0):,} suite runs that ran their tests")
            notes.extend(_audit_test_notes(tests, when))
        return source, notes
    merged = {True: "matches", False: "differs"}.get(block.get("merged_ok"), "was not checked")
    source = (f"Checked against GitHub {when}: {block.get('sample', 0)} sampled merged pull requests, "
              f"{block.get('sample_differ', 0)} differ; the merged count {merged}")
    if block.get("sample_differ"):
        notes.append(f"{block['sample_differ']} of {block.get('sample', 0)} sampled pull requests differ from "
                     f"GitHub ({AUDIT_FILE_NAME} lists them)")
    if block.get("merged_ok") is False:
        notes.append("the stored merged count differs from GitHub's search")
    if block.get("api_ok") is False:
        notes.append("a number on this page differs from a recount of its stored rows")
    if block.get("order_violations"):
        examples = "; ".join(block.get("order_examples") or [])
        notes.append(f"{block['order_violations']} stored pull requests have their times out of order"
                     + (f" ({examples})" if examples else ""))
    return source, notes
