"""The root-cause fingerprint core (rc_fingerprint.py): the id over a
canonical failure description, the curated classes with their auto
fallbacks, the fact flags parsed from a stored run row, and the two
tables the hourly passes write and the registry reads."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import sqlite3
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def _load(name):
    sys.path.insert(0, str(SCRIPTS))
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


rc = _load("rc_fingerprint")
phases = _load("ci_observe_phases")


def expected_id(description):
    """The id hand-computed from the frozen rule -- 16 hex of sha256 over
    the compact, key-sorted JSON of the description -- so a test that
    compares against it fails if the module quietly redefines the
    fingerprint."""
    payload = json.dumps(description, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return f"rc-{description['rc_scheme']}.{description['rc_tier']}-{digest}"


def build_row():
    """A fast-failing build run, stored with its timeline and its step
    durations the way the exporter stores them (hand-written, not read
    from a store: the row shapes come from the exporter's own dumps)."""
    timeline = [{
        "name": "vmaas / e2e-vmaas-full-install / e2e", "conclusion": "failure",
        "created_at": "2026-12-09T16:00:00Z", "started_at": "2026-12-09T16:02:00Z",
        "completed_at": "2026-12-09T16:05:11Z",
        "steps": [
            {"name": "Set up job", "conclusion": "success",
             "started_at": "2026-12-09T16:02:00Z", "completed_at": "2026-12-09T16:02:30Z"},
            {"name": "Build and load component images", "conclusion": "failure",
             "started_at": "2026-12-09T16:03:00Z", "completed_at": "2026-12-09T16:03:40Z"},
        ],
    }]
    return {
        "conclusion": "failure",
        "failed_step": "vmaas / e2e-vmaas-full-install / e2e → Build and load component images",
        "steps_json": json.dumps([
            {"name": "Set up job", "duration_s": 30},
            {"name": "Build and load component images", "duration_s": 40},
        ]),
        "timeline_json": json.dumps(timeline, separators=(",", ":")),
    }


def install_row():
    """A run that got all the way to installing OSAC and failed there,
    slowly: not a fast fail, and the install was attempted."""
    timeline = [{
        "name": "vmaas / e2e-vmaas-full-install / e2e", "conclusion": "failure",
        "steps": [
            {"name": "Set up job", "conclusion": "success",
             "started_at": "2026-12-09T16:00:00Z", "completed_at": "2026-12-09T16:00:30Z"},
            {"name": "Boot cluster clone", "conclusion": "success",
             "started_at": "2026-12-09T16:01:00Z", "completed_at": "2026-12-09T16:21:00Z"},
            {"name": "Install OSAC", "conclusion": "failure",
             "started_at": "2026-12-09T16:22:00Z", "completed_at": "2026-12-09T16:33:40Z"},
        ],
    }]
    return {
        "conclusion": "failure",
        "failed_step": "vmaas / e2e-vmaas-full-install / e2e → Install OSAC",
        "steps_json": "[]",
        "timeline_json": json.dumps(timeline, separators=(",", ":")),
    }


# -- the id -------------------------------------------------------------------


def test_the_same_description_hashed_twice_is_the_same_id():
    """Determinism is the whole point: two runs that failed the same way
    in the same phase with the same facts must share one id, whatever
    order their dict keys were built in."""
    description = rc.canonical(
        "build", "Build and load component images", rc.flags_from_fact(build_row()),
        tier=rc.TIER_SIGNED, classes=["go.no-required-module[github.com/magiconair/properties]"],
    )
    assert rc.rc_id(description) == rc.rc_id(description)
    assert rc.rc_id(description) == expected_id(description)
    shuffled = {key: description[key] for key in reversed(list(description))}
    assert rc.rc_id(shuffled) == rc.rc_id(description)
    assert re.fullmatch(rf"rc-{rc.SCHEME}\.2-[0-9a-f]{{16}}", rc.rc_id(description))


def test_tier_one_hashes_phase_step_and_flags_and_nothing_else():
    description = rc.canonical("install", "Install OSAC",
                               {"fast_fail": False, "install_attempted": True})
    assert set(description) == {"rc_scheme", "rc_tier", "phase", "step", "flags"}
    assert description["rc_scheme"] == rc.SCHEME
    assert description["rc_tier"] == rc.TIER_COARSE
    assert description["step"] == "install osac"
    assert set(description["flags"]) == set(rc.FLAG_KEYS)
    assert description["flags"]["install_attempted"] is True


def test_tier_two_adds_the_sorted_distinct_classes():
    description = rc.canonical(
        "build", "Build and load component images", {}, tier=rc.TIER_SIGNED,
        classes=["k8s.probe.failed", "go.no-required-module[x]", "k8s.probe.failed"],
    )
    assert description["classes"] == ["go.no-required-module[x]", "k8s.probe.failed"]


def test_capitalization_and_stray_flag_keys_cannot_mint_a_new_id():
    one = rc.canonical("Build", "Run E2E tests", {"timeout": True, "junk": True})
    two = rc.canonical("Build", "run e2e tests", {"timeout": 1})
    assert one["step"] == two["step"] == "run e2e tests"
    assert rc.rc_id(one) == rc.rc_id(two)
    for description in (one, two):
        assert set(description["flags"]) == set(rc.FLAG_KEYS)


def test_a_scheme_bump_changes_the_id():
    """--refingerprint recomputes under the current scheme: with SCHEME
    bumped, the same description gains a new id and the old ids stay."""
    under = rc.canonical("build", "Build and load component images",
                         {"fast_fail": True})
    bumped = dict(under, rc_scheme=rc.SCHEME + 1)
    assert rc.rc_id(under) != rc.rc_id(bumped)
    assert rc.rc_id(under).startswith(f"rc-{rc.SCHEME}.1-")
    assert rc.rc_id(bumped).startswith(f"rc-{rc.SCHEME + 1}.1-")


def test_scheme_two_mints_rc_2_ids_and_parts_from_the_scheme_one_rows():
    """The frozen rule in action, at the bump that named the missing
    Secret: the k8s.secret.missing curated row changed what tier-2
    evidence hashes into, so SCHEME rose 1 -> 2. New runs mint rc-2.*
    ids; the scheme-1 rows the store already held stay exactly as
    written -- the hourly writers preserve them and the documented
    --refingerprint sweep is what re-records each one through
    rc_aliases -- and no description hashes to the same id under both
    schemes, so the migration is a move, never a merge."""
    assert rc.SCHEME == 2
    tier2 = rc.canonical("install", "Install OSAC", rc.flags_from_fact(install_row()),
                         tier=rc.TIER_SIGNED,
                         classes=["k8s.secret.missing[keycloak-database-password]"])
    tier1 = rc.canonical("install", "Install OSAC", rc.flags_from_fact(install_row()),
                         tier=rc.TIER_COARSE)
    assert rc.rc_id(tier2).startswith("rc-2.2-")
    assert rc.rc_id(tier1).startswith("rc-2.1-")
    for description in (tier1, tier2):
        under_scheme_one = dict(description, rc_scheme=1)
        assert rc.rc_id(under_scheme_one).startswith("rc-1.")
        assert rc.rc_id(under_scheme_one) != rc.rc_id(description), \
            "a scheme bump that changed no id is not a bump"


def test_tier_two_ids_differ_from_tier_one_for_the_same_run():
    flags = dict.fromkeys(rc.FLAG_KEYS, False)
    coarse = rc.canonical("build", "Build and load component images", flags)
    signed = rc.canonical("build", "Build and load component images", flags,
                          tier=rc.TIER_SIGNED, classes=["k8s.probe.failed"])
    assert rc.rc_id(coarse) != rc.rc_id(signed)
    assert rc.rc_id(coarse).startswith(f"rc-{rc.SCHEME}.1-")
    assert rc.rc_id(signed).startswith(f"rc-{rc.SCHEME}.2-")


def test_an_unknown_tier_or_a_broken_class_is_a_loud_error():
    with pytest.raises(ValueError):
        rc.canonical("build", "step", {}, tier=3)
    with pytest.raises(ValueError):
        rc.canonical("build", "step", {}, tier=rc.TIER_SIGNED, classes=[""])
    with pytest.raises(ValueError):
        rc.canonical("build", "step", {}, tier=rc.TIER_SIGNED, classes=[7])
    with pytest.raises(ValueError):
        rc.canonical("build", "step", {}, classes=["k8s.probe.failed"])


# -- error classes ---------------------------------------------------------


@pytest.mark.parametrize(("line", "token"), [
    ("go: no required module provides package github.com/magiconair/properties",
     "go.no-required-module[github.com/magiconair/properties]"),
    # The raw go line ends the path with "; to add it:" -- the class
    # keeps the spec's token anyway.
    ("go: no required module provides package github.com/magiconair/properties; to add it:",
     "go.no-required-module[github.com/magiconair/properties]"),
    ("TASK [Load component images] No cluster nodes found for loading component images",
     "cluster.nodes.none-loading"),
    ("fatal: no CNI configuration file found", "cluster.cni.no-config"),
    ('Error from server (NotFound): namespaces "osac-system" not found',
     "k8s.namespace.missing[osac-system]"),
    ('Error from server (NotFound): secrets "keycloak-database-password" not found',
     "k8s.secret.missing[keycloak-database-password]"),
    ("error: the server doesn't have the resource type \"osacclusters\"",
     "k8s.resource.missing[osacclusters]"),
    ("the runner could not run: no resource type \"bobsled\"",
     "k8s.resource.missing[bobsled]"),
    ("TASK [Project sync] The Project Update - osac, failed",
     "aap.project-update.failed"),
    ("stderr: fatal: unable to read tree 0123456789abcdef0123456789abcdef01234567",
     "aap.project-update.failed"),
    ("Readiness probe failed: Get \"https://10.0.0.1:6443/readyz\": timeout",
     "k8s.probe.failed"),
    ("Liveness probe failed", "k8s.probe.failed"),
    ("::error::no CNI configuration file", "cluster.cni.no-config"),
    ("::error::namespaces \"kube-system\" not found", "k8s.namespace.missing[kube-system]"),
])
def test_every_curated_class(line, token):
    assert rc.classify_line(line) == token


def test_the_first_table_row_that_matches_wins():
    """The pinned order is part of the id: a line two rows could name
    carries the row the table puts first (project update above probe)."""
    assert rc.classify_line(
        "The Project Update - osac, failed: Readiness probe failed"
    ) == "aap.project-update.failed"


def test_a_line_the_table_does_not_know_names_nothing():
    assert rc.classify_line("some totally novel explosion") == ""
    assert rc.classify_line("") == ""
    assert rc.classify_line("   ") == ""


def test_the_missing_secret_line_names_its_class_beside_the_probes_it_runs_with():
    """The December 12 keycloak cohort: each run's log carried the
    secret's NotFound line and, beside it, the liveness probes of the
    pods that could never come up without the secret -- and the secret's
    line matched nothing, so the probe class eclipsed it and the cohort
    wore the probe's id. The curated row names the secret now, in the
    same classes set the probes give."""
    lines = [
        'Error from server (NotFound): secrets "keycloak-database-password" not found',
        'Liveness probe failed: Get "https://10.0.0.1:6443/livez": timeout',
    ]
    assert rc.classify_lines(lines) == [
        "k8s.probe.failed",
        "k8s.secret.missing[keycloak-database-password]",
    ]


def test_a_whole_text_yields_its_sorted_distinct_classes():
    lines = [
        "#12 writing image sha256:0f2a done",
        "::error::No cluster nodes found for loading component images",
        "TASK [ansible] The Project Update - osac, failed",
        'Error from server (NotFound): namespaces "osac-system" not found',
        'Error from server (NotFound): namespaces "osac-system" not found',
        "level=info msg=stretching existing cluster",
    ]
    assert rc.classify_lines(lines) == [
        "aap.project-update.failed",
        "cluster.nodes.none-loading",
        "k8s.namespace.missing[osac-system]",
    ]


def test_an_unknown_error_annotation_ingests_itself_as_one_auto_class():
    """The promise the feature makes: a failure mode no curated row knows
    appears, counted, on its own. Two runs' noise (different hosts) is
    one class; a bare ::error:: carries nothing to hash."""
    classes = rc.classify_lines([
        "::error::pod osac-10-runner-01 crashed and burned",
        "::error::pod osac-13-runner-02 crashed and burned",
        "::error::",
    ])
    assert len(classes) == 1
    assert re.fullmatch(r"auto\.[0-9a-f]{16}", classes[0])


def test_an_auto_class_hashes_the_scrubbed_signature():
    """Instance-specific noise must not split one new failure into a
    class per run: the token is the hash of the scrubbed signature, the
    same scrubbing the error pages group messages with."""
    signature = phases.message_signature("pod osac-13-runner-02 crashed and burned")
    expected = "auto." + hashlib.sha256(signature.encode()).hexdigest()[:16]
    assert rc.auto_class("pod osac-10-runner-01 crashed and burned") == expected
    assert rc.auto_class("pod osac-13-runner-02 crashed and burned") == expected
    assert rc.auto_class("something else entirely") != expected


def test_an_auto_class_lives_in_its_own_namespace():
    """Auto classes are first-class, so they must stay impossible to
    confuse with a curated one, even by accident."""
    assert re.fullmatch(r"auto\.[0-9a-f]{16}", rc.auto_class("novel"))
    for _, template in rc.CLASS_TABLE:
        assert not template.startswith("auto.")


# -- flags -----------------------------------------------------------------


def test_the_flags_of_a_fast_failing_build_run():
    assert rc.flags_from_fact(build_row()) == {
        "fast_fail": True, "install_attempted": False, "timeout": False,
        "runner_lost": False, "build_cache_served": False, "cluster_nodes_present": True,
    }


def test_the_flags_of_a_run_that_failed_during_install():
    assert rc.flags_from_fact(install_row()) == {
        "fast_fail": False, "install_attempted": True, "timeout": False,
        "runner_lost": False, "build_cache_served": False, "cluster_nodes_present": True,
    }


def test_a_timeout_and_a_lost_runner_read_off_the_timeline():
    timed_out = rc.flags_from_fact({
        "conclusion": "failure", "failed_step": "",
        "timeline_json": json.dumps([{"name": "e2e", "conclusion": "failure", "steps": [
            {"name": "Run E2E tests", "conclusion": "cancelled",
             "started_at": "2026-12-09T10:00:00Z", "completed_at": "2026-12-09T10:36:00Z"}]}]),
    })
    assert timed_out["timeout"] is True
    assert timed_out["runner_lost"] is False
    assert timed_out["fast_fail"] is False, "a step cancelled after 36 minutes is not fast"
    lost = rc.flags_from_fact({
        "conclusion": "failure", "failed_step": "",
        "timeline_json": json.dumps([{"name": "e2e", "conclusion": "failure", "steps": []}]),
    })
    assert lost["runner_lost"] is True
    assert lost["timeout"] is False
    assert lost["fast_fail"] is False, "no failed step, so no step duration"


def test_a_row_stored_before_timelines_reads_its_step_durations():
    row = {
        "conclusion": "failure",
        "failed_step": "e2e → Build and load component images",
        "timeline_json": "",
        "steps_json": json.dumps([
            {"name": "Build and load component images", "duration_s": 45},
            {"name": "Install OSAC", "duration_s": 700},
        ]),
    }
    flags = rc.flags_from_fact(row)
    assert flags["fast_fail"] is True
    assert flags["install_attempted"] is True, "steps_json holds the steps that ran"
    slow = dict(row, steps_json=json.dumps([{"name": "Build and load component images",
                                             "duration_s": 900}]))
    assert rc.flags_from_fact(slow)["fast_fail"] is False


def test_missing_data_reads_as_no_fact_never_as_an_error():
    """A run's row can predate steps, timelines or both: the flags it
    cannot know read as their no-evidence values and nothing raises --
    fingerprints are computed for every failed run, including old ones.
    No flag is fabricated: an unknown duration or an unreadable store
    is not a fast fail, an install or a lost runner."""
    bare = rc.flags_from_fact({"conclusion": "failure",
                               "failed_step": "e2e → Install OSAC"})
    assert bare == {"fast_fail": False, "install_attempted": False, "timeout": False,
                    "runner_lost": False, "build_cache_served": False,
                    "cluster_nodes_present": True}
    unreadable = rc.flags_from_fact({"conclusion": "failure",
                                     "failed_step": "e2e → Install OSAC",
                                     "steps_json": "not json",
                                     "timeline_json": "[truncated"})
    assert unreadable == bare


def test_a_sqlite_row_names_its_columns_like_a_dict_does(tmp_path):
    """The trends pass writes dicts, the logs pass reads sqlite3.Row;
    one function reads both, or the two passes would read two different
    facts for one run."""
    conn = sqlite3.connect(tmp_path / "runs.db")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE runs (conclusion TEXT, failed_step TEXT,"
        " steps_json TEXT, timeline_json TEXT)")
    conn.execute(
        "INSERT INTO runs VALUES (?, ?, ?, ?)",
        ("failure", "e2e → Boot cluster clone",
         json.dumps([{"name": "Boot cluster clone", "duration_s": 12}]), ""))
    row = conn.execute("SELECT * FROM runs").fetchone()
    assert rc.flags_from_fact(row)["fast_fail"] is True
    conn.close()


def test_line_evidence_flags():
    lines = [
        "#7 [internal] load metadata",
        "#8 sha256:0123abcdeadbeef --> Using cache",
        "#10 writing layer",
        "CACHED [osac install] step 2/3",
        "::error::No cluster nodes found for loading component images",
    ]
    flags = rc.flags_from_lines(lines)
    assert flags == {"build_cache_served": True, "cluster_nodes_present": False}
    # The merge recipe tier 2 uses: the lines replace exactly the row's
    # two evidence flags and nothing else.
    from_fact = rc.flags_from_fact(build_row())
    assert {**from_fact, **flags} == {
        "fast_fail": True, "install_attempted": False, "timeout": False,
        "runner_lost": False, "build_cache_served": True, "cluster_nodes_present": False,
    }


def test_no_cache_lines_and_a_healthy_cluster_keep_the_no_evidence_flags():
    quiet = rc.flags_from_lines(["level=info cluster booted fine"])
    assert quiet == {"build_cache_served": False, "cluster_nodes_present": True}
    assert rc.flags_from_lines([]) == quiet


def test_one_cache_line_says_the_build_was_served_from_cache():
    assert rc.flags_from_lines(["#3 --> Using cache"])["build_cache_served"] is True
    # Indented cache hits count; a mid-line word still does not.
    assert rc.flags_from_lines(["  CACHED [osac install] step 2/3"])["build_cache_served"] is True
    assert rc.flags_from_lines(["#3 building from scratch"])["build_cache_served"] is False
    midline = rc.flags_from_lines(["step status CACHED"])["build_cache_served"]
    assert midline is False, "leading whitespace is tolerated, a mid-line word is not"


# -- the tables ---------------------------------------------------------------


def test_ensure_tables_is_idempotent_and_carries_the_frozen_columns(tmp_path):
    conn = sqlite3.connect(tmp_path / "trends.db")
    for _ in range(2):
        rc.ensure_tables(conn)
    causes = list(conn.execute("PRAGMA table_info(run_root_causes)"))
    assert [row[1] for row in causes] == [
        "run_id", "suite", "attempt", "rc_tier", "rc_scheme", "rc_id",
        "phase", "step", "classes", "flags", "evidence", "computed_at",
    ]
    assert {row[1] for row in causes if row[5]} == {"run_id", "suite", "attempt", "rc_tier"}
    aliases = list(conn.execute("PRAGMA table_info(rc_aliases)"))
    assert [row[1] for row in aliases] == ["old_id", "new_id", "reason", "at"]
    assert {row[1] for row in aliases if row[5]} == {"old_id", "new_id"}
    conn.close()


def test_both_tiers_coexist_and_a_tier_one_rewrite_never_touches_tier_two(tmp_path):
    """Writers INSERT OR REPLACE on the full primary key, and the tier in
    the key is what keeps the passes apart: re-running the coarse pass
    rewrites its own row and leaves a run's signed row alone."""
    conn = sqlite3.connect(tmp_path / "trends.db")
    rc.ensure_tables(conn)

    def write(tier, rcid):
        with conn:
            conn.execute(
                "INSERT OR REPLACE INTO run_root_causes (run_id, suite, attempt, rc_tier,"
                " rc_scheme, rc_id, phase, step, classes, flags, evidence, computed_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                ("48575184275", "vmaas", "1", tier, 1, rcid, "build",
                 "build and load component images", "[]",
                 '{"fast_fail": true}', rc.EVIDENCE_STRUCTURED
                 if tier == rc.TIER_COARSE else rc.EVIDENCE_STEPLOG,
                 "2026-12-09T16:42:11Z"),
            )

    write(rc.TIER_COARSE, "rc-1.1-0000000000000001")
    write(rc.TIER_SIGNED, "rc-1.2-0000000000000002")
    write(rc.TIER_COARSE, "rc-1.1-000000000000000a")
    rows = {(row[3], row[5]) for row in conn.execute("SELECT * FROM run_root_causes")}
    assert rows == {(rc.TIER_COARSE, "rc-1.1-000000000000000a"),
                    (rc.TIER_SIGNED, "rc-1.2-0000000000000002")}
    conn.close()
