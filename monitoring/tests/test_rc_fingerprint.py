"""The root-cause fingerprint core (rc_fingerprint.py): reading the failing
step out of a GitHub job log as GitHub serves it, the classes read from
that step's own lines, the id over the canonical description, the facts
stored beside it, and the tables the logs pass writes and the registry
reads."""

from __future__ import annotations

import hashlib
import importlib.util
import json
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


def gh_log(*lines):
    """A job log the way GitHub serves it: every line stamped (the first
    with the BOM GitHub writes), the workflow's ::error:: commands rendered
    as ##[error] annotations, a step's script echoed inside its
    "##[group]Run ..." header."""
    stamped = [f"2026-12-09T16:03:{index % 60:02d}.{index:07d}Z {line}" for index, line in enumerate(lines)]
    stamped[0] = "﻿" + stamped[0]
    return "\n".join(stamped)


def step(command, script, output, errors):
    """One step's lines: its header group (the script GitHub echoes), its
    output, then its error annotations."""
    return [f"##[group]Run {command}", *script, "shell: /usr/bin/bash -e {0}", "##[endgroup]",
            *output, *[f"##[error]{error}" for error in errors]]


SETUP = step("actions/checkout@v4", ["with:", "  fetch-depth: 1"], ["Syncing repository: osac-project/osac"], [])
GATHER = step("./scripts/gather-osac-logs.sh", ["./scripts/gather-osac-logs.sh"],
              ["error: the server could not find the requested resource"],
              ["Process completed with exit code 1."])

STORM_MODULE = gh_log(*SETUP, *step(
    "make build-images", ["make build-images", 'echo "::error::No cluster nodes found for loading component images"'],
    ["#8 sha256:9f01c0ffee00de --> Using cache",
     "#9 CACHED [osac install] step 2/3",
     "internal/kafka/kafka_tool.go:26:2: no required module provides package"
     " github.com/magiconair/properties; to add it:",
     "make: *** [Makefile:41: build-images] Error 1"],
    ["Process completed with exit code 2."]), *GATHER)

STORM_NODES = gh_log(*SETUP, *step(
    "make build-images", ["make build-images"],
    ["building component images", "loading images into the cluster"],
    ["No cluster nodes found for loading component images", "Process completed with exit code 1."]), *GATHER)


def expected_id(description):
    """The id hand-computed from the frozen rule -- 16 hex of sha256 over
    the compact, key-sorted JSON of the description -- so a test that
    compares against it fails if the module quietly redefines the id."""
    payload = json.dumps(description, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode()).hexdigest()[:16]
    return f"rc-{description['rc_scheme']}.{description['rc_tier']}-{digest}"

# -- reading the failing step ---------------------------------------------------


def test_the_failing_step_is_the_one_holding_the_first_error():
    found = rc.failing_step(STORM_MODULE)
    assert found.command == "make build-images"
    assert found.errors == ("Process completed with exit code 2.",)
    assert found.lines[-1] == "make: *** [Makefile:41: build-images] Error 1"


def test_the_step_header_is_the_workflow_s_text_not_the_step_s_output():
    """The echoed script holds an ::error:: command the step never ran to
    its annotation: it is not evidence."""
    found = rc.failing_step(STORM_MODULE)
    assert not any("No cluster nodes" in line for line in found.lines)
    assert not any(line.startswith("shell:") for line in found.lines)


def test_errors_of_the_steps_after_the_failure_are_not_its_evidence():
    """The log gathering runs after the failure and fails on its own; its
    lines and annotations belong to it."""
    found = rc.failing_step(STORM_MODULE)
    assert not any("requested resource" in line for line in found.lines + found.errors)


def test_the_evidence_window_is_the_lines_just_before_the_first_error():
    output = [f"progress line {index}" for index in range(100)] + ["error: the real failure"]
    log = gh_log(*step("make install", ["make install"], output, ["Process completed with exit code 2."]))
    found = rc.failing_step(log)
    assert len(found.lines) == rc.WINDOW_LINES
    assert found.lines[-1] == "error: the real failure"
    assert found.lines[0] == f"progress line {101 - rc.WINDOW_LINES}"


def test_a_log_with_no_error_annotation_has_no_failing_step():
    assert rc.failing_step(gh_log(*SETUP, "all good")) is None


def test_markers_inside_the_output_are_not_the_step_s_words():
    found = rc.failing_step(gh_log(*step("make install", ["make install"],
                                         ["##[group]Inner group", "fatal: inner failure", "##[endgroup]",
                                          "##[warning]slow mirror"],
                                         ["Process completed with exit code 2."])))
    assert found.lines == ("fatal: inner failure",)

# -- the classes ----------------------------------------------------------------


def test_a_curated_class_defines_the_failure_and_the_chatter_around_it_does_not():
    classes, evidence = rc.classify_step(rc.failing_step(STORM_MODULE))
    assert classes == ["go.no-required-module[github.com/magiconair/properties]"]
    assert evidence == ["internal/kafka/kafka_tool.go:26:2: no required module provides package"
                        " github.com/magiconair/properties; to add it:"]


def test_a_workflow_annotation_is_evidence():
    classes, evidence = rc.classify_step(rc.failing_step(STORM_NODES))
    assert classes == ["cluster.nodes.none-loading"]
    assert evidence == ["No cluster nodes found for loading component images"]


def test_december_s_two_build_failures_are_two_classes():
    """The storm's split behind one "Build failed" label, read from the
    logs the way GitHub serves them."""
    module = rc.classify_step(rc.failing_step(STORM_MODULE))[0]
    nodes = rc.classify_step(rc.failing_step(STORM_NODES))[0]
    assert module != nodes


def test_an_uncurated_failure_names_its_error_lines_as_auto_classes():
    found = rc.failing_step(gh_log(*step("make install-osac", ["make install-osac"], [
        "TASK [osac_install : wait for the fulfillment service] ***",
        'fatal: [localhost]: FAILED! => {"msg": "Timed out waiting for deployment fulfillment-api"}',
        "PLAY RECAP *********************************************************************",
        "localhost : ok=21 changed=5 unreachable=0 failed=1 skipped=3",
    ], ["Process completed with exit code 2."])))
    classes, evidence = rc.classify_step(found)
    assert evidence == ['fatal: [localhost]: FAILED! => {"msg": "Timed out waiting for deployment fulfillment-api"}']
    assert classes == [rc.auto_class(evidence[0])]


def test_two_different_uncurated_failures_are_two_ids():
    """The failure scheme 1 merged: two errors nobody curated, at the same
    step, in GitHub's format."""
    first = rc.failing_step(gh_log(*step("make install-osac", ["make install-osac"],
                                         ["fatal: Timed out waiting for deployment fulfillment-api"],
                                         ["Process completed with exit code 2."])))
    second = rc.failing_step(gh_log(*step("make install-osac", ["make install-osac"],
                                          ['Error from server (Forbidden): secrets "keycloak-admin" is forbidden'],
                                          ["Install failed: keycloak admin secret unreadable",
                                           "Process completed with exit code 1."])))
    ids = [rc.rc_id(rc.canonical("install", "Install OSAC", rc.classify_step(found)[0]))
           for found in (first, second)]
    assert ids[0] != ids[1]


def test_the_same_error_with_other_numbers_is_one_class():
    one = rc.failing_step(gh_log(*step("make install-osac", ["make install-osac"],
                                       ["fatal: lease controller rejected ownership of osac-10-runner-01 after 31s"],
                                       ["Process completed with exit code 1."])))
    two = rc.failing_step(gh_log(*step("make install-osac", ["make install-osac"],
                                       ["fatal: lease controller rejected ownership of osac-13-runner-02 after 7s"],
                                       ["Process completed with exit code 1."])))
    assert rc.classify_step(one)[0] == rc.classify_step(two)[0]


def test_github_s_own_exit_message_names_nothing():
    found = rc.failing_step(gh_log(*step("make install", ["make install"], ["waiting for pods"],
                                         ["Process completed with exit code 2."])))
    assert rc.classify_step(found) == ([], [])


def test_a_timeout_or_a_lost_runner_says_nothing_by_itself():
    for message in ("The operation was canceled.",
                    "The job running on runner osac-3-runner-01 has exceeded the maximum execution time of"
                    " 360 minutes.",
                    "The self-hosted runner: osac-3-runner-01 lost communication with the server."):
        found = rc.failing_step(gh_log(*step("make test", ["make test"], ["waiting"], [message])))
        assert rc.classify_step(found) == ([], []), message


def test_a_probe_that_failed_while_a_pod_started_is_not_a_curated_cause():
    """Scheme 1's probe class replaced the real error of every run whose
    bundle held one probe event."""
    assert rc.classify_line("Warning  Unhealthy  kubelet  Readiness probe failed: HTTP 503") == ""


@pytest.mark.parametrize("line,token", [
    ("go: no required module provides package github.com/magiconair/properties",
     "go.no-required-module[github.com/magiconair/properties]"),
    ("go: no required module provides package github.com/magiconair/properties; to add it:",
     "go.no-required-module[github.com/magiconair/properties]"),
    ("No cluster nodes found for loading component images", "cluster.nodes.none-loading"),
    ("failed to find plugin: no CNI configuration file in /etc/cni/net.d/", "cluster.cni.no-config"),
    ('Error from server (NotFound): namespaces "osac-e2e" not found', "k8s.namespace.missing[osac-e2e]"),
    ('error: the server doesn\'t have the resource type "clusterorders"', "k8s.resource.missing[clusterorders]"),
    ("The Project Update - osac, failed", "aap.project-update.failed"),
    ("fatal: unable to read tree (9b17fa51)", "aap.project-update.failed"),
])
def test_every_curated_class(line, token):
    assert rc.classify_line(line) == token


def test_an_auto_class_hashes_the_scrubbed_signature():
    text = "fatal: lease controller rejected ownership"
    expected = hashlib.sha256(phases.message_signature(text).encode()).hexdigest()[:16]
    assert rc.auto_class(text) == f"auto.{expected}"

# -- the id ---------------------------------------------------------------------


def test_the_same_description_hashed_twice_is_the_same_id():
    description = rc.canonical("build", "Build and load component images",
                               ["go.no-required-module[github.com/magiconair/properties]"])
    assert rc.rc_id(description) == rc.rc_id(dict(description)) == expected_id(description)
    assert rc.rc_id(description).startswith(f"rc-{rc.SCHEME}.{rc.TIER}-")


def test_the_description_is_phase_step_and_sorted_distinct_classes_only():
    description = rc.canonical("build", "  Build And Load Component Images ", ["b", "a", "b"])
    assert description == {"rc_scheme": rc.SCHEME, "rc_tier": rc.TIER, "phase": "build",
                           "step": "build and load component images", "classes": ["a", "b"]}


def test_an_id_without_evidence_is_a_loud_error():
    with pytest.raises(ValueError, match="at least one error class"):
        rc.canonical("build", "Build", [])
    with pytest.raises(ValueError, match="non-empty string"):
        rc.canonical("build", "Build", ["", "a"])


def test_a_scheme_bump_changes_the_id(monkeypatch):
    description = rc.canonical("build", "Build", ["a"])
    bumped = dict(description, rc_scheme=description["rc_scheme"] + 1)
    assert rc.rc_id(bumped) != rc.rc_id(description)

# -- facts ----------------------------------------------------------------------


def timeline(*steps, conclusion="failure"):
    return json.dumps([{"name": "vmaas / e2e-vmaas-full-install / e2e", "conclusion": conclusion,
                        "steps": [{"name": name, "conclusion": result, "started_at": start, "completed_at": end}
                                  for name, result, start, end in steps]}])


def test_the_facts_of_a_fast_failing_build():
    facts = rc.run_facts({
        "conclusion": "failure", "failed_step": "e2e → Build and load component images",
        "timeline_json": timeline(("Set up job", "success", "2026-12-09T16:00:00Z", "2026-12-09T16:00:30Z"),
                                  ("Build and load component images", "failure",
                                   "2026-12-09T16:01:00Z", "2026-12-09T16:01:40Z")),
    })
    assert facts == {"fast_fail": True, "install_attempted": False, "timeout": False, "runner_lost": False}


def test_the_facts_of_a_slow_install_failure():
    facts = rc.run_facts({
        "conclusion": "failure", "failed_step": "e2e → Install OSAC",
        "timeline_json": timeline(("Install OSAC", "failure", "2026-12-09T16:22:00Z", "2026-12-09T16:33:40Z")),
    })
    assert facts == {"fast_fail": False, "install_attempted": True, "timeout": False, "runner_lost": False}


def test_a_fact_the_row_cannot_decide_is_unknown_not_false():
    """Scheme 1 read 'install_attempted: False' for a run whose failed step
    was Install OSAC when its timeline was missing."""
    bare = rc.run_facts({"conclusion": "failure", "failed_step": "e2e → Install OSAC"})
    assert bare == {"fast_fail": None, "install_attempted": True, "timeout": False, "runner_lost": False}
    build = rc.run_facts({"conclusion": "failure", "failed_step": "e2e → Build and load component images",
                          "timeline_json": "[truncated"})
    assert build["fast_fail"] is None and build["install_attempted"] is None
    # A passing job's step of the same name is another step: it measures
    # nothing about the failing one.
    passing = rc.run_facts({
        "conclusion": "failure", "failed_step": "e2e → Build and load component images",
        "timeline_json": timeline(("Build and load component images", "success",
                                   "2026-12-09T16:01:00Z", "2026-12-09T16:01:10Z"), conclusion="success"),
    })
    assert passing["fast_fail"] is None
    nameless = rc.run_facts({"conclusion": "failure"})
    assert nameless["timeout"] is None and nameless["runner_lost"] is None


def test_the_cache_fact_reads_the_log_as_github_serves_it():
    assert rc.log_facts(STORM_MODULE.splitlines()) == {"build_cache_served": True}
    assert rc.log_facts(STORM_NODES.splitlines()) == {"build_cache_served": False}

# -- the tables -----------------------------------------------------------------


def test_ensure_tables_creates_them_and_is_idempotent(tmp_path):
    conn = sqlite3.connect(tmp_path / "trends.db")
    rc.ensure_tables(conn)
    rc.ensure_tables(conn)
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    assert {"run_root_causes", "rc_aliases", "rc_lane_markers"} <= tables
    columns = [row[1] for row in conn.execute("PRAGMA table_info(run_root_causes)")]
    assert columns[-2:] == ["evidence_lines", "source_url"]


def test_a_scheme_1_table_gains_the_evidence_columns_and_keeps_its_rows(tmp_path):
    conn = sqlite3.connect(tmp_path / "trends.db")
    conn.execute("""CREATE TABLE run_root_causes (
      run_id TEXT NOT NULL, suite TEXT NOT NULL, attempt TEXT NOT NULL,
      rc_tier INTEGER NOT NULL, rc_scheme INTEGER NOT NULL, rc_id TEXT NOT NULL,
      phase TEXT, step TEXT, classes TEXT, flags TEXT, evidence TEXT,
      computed_at TEXT NOT NULL, PRIMARY KEY (run_id, suite, attempt, rc_tier))""")
    conn.execute("INSERT INTO run_root_causes VALUES ('7', 'vmaas', '1', 2, 1, 'rc-1.2-0123456789abcdef',"
                 " 'build', 'b', '[]', '{}', 'bundle', '2026-12-13T00:00:00Z')")
    conn.commit()
    rc.ensure_tables(conn)
    row = conn.execute("SELECT rc_id, evidence_lines, source_url FROM run_root_causes").fetchone()
    assert row == ("rc-1.2-0123456789abcdef", None, None)
