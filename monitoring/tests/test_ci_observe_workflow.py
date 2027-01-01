"""Structural tests for the ci-observe CI integration (Milestone 2, C0).

The integration is the composite action
.github/actions/ci-observe-capture/action.yml and its wiring into the
reusable e2e-{vmaas,bmaas,caas}-full-install.yml workflows. These tests pin
the contract that makes the telemetry safe to turn on for a real E2E job:

- the telemetry is opt-in (the workflow input defaults to false),
- the action reuses the repo's collector configs instead of its own copies,
- the action pushes telemetry live to the central backend (basic-auth
  OTLP/HTTP from the collector gateway) and uploads no artifact,
- the test command's exit code is preserved: the run step has no
  continue-on-error and exits with the captured return code, while every
  telemetry-side step before the test degrades to a warning instead of
  failing the job,
- an empty OTLP password degrades to running the test without telemetry,
  never to an unauthenticated push,
- the post-test verification step makes a telemetry failure impossible to
  miss: when telemetry was requested (a password was passed), it scrapes the
  gateway's self-metrics and FAILS the job on refused input, failed sends,
  undelivered data or nothing-collected -- the 2026-11-01 incident (a dead
  central endpoint under 30 green runs) must not repeat.

The backend wiring is pinned too: the ci-observe-sync.yml workflow on the
central monitoring machine (manual dispatch only -- the schedule is
disabled because live pushes made the artifact sync unnecessary and its
backend restart would drop in-flight live-ingest batches), the new
ci-observe-backend.yml that redeploys the backend on config changes (never
on a schedule, same reason), the Grafana datasources that point at its
fixed ports, and the Caddy ingest vhost whose basic-auth hash is rendered
at deploy time from a machine-local secret (a credential is never
committed).

Runtime behavior (deploy, live push) is exercised on a live cluster by the
capture supervisor's own validation; see monitoring/ci-observe.md.
"""

from __future__ import annotations

import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
ACTION_PATH = REPO_ROOT / ".github" / "actions" / "ci-observe-capture" / "action.yml"
SYNC_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci-observe-sync.yml"
BACKEND_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci-observe-backend.yml"
CADDYFILE_PATH = REPO_ROOT / "monitoring" / "config" / "caddy" / "Caddyfile"
MONITORING_SETUP_PATH = REPO_ROOT / "monitoring" / "scripts" / "monitoring-setup.sh"
DATASOURCES_PATH = REPO_ROOT / "monitoring" / "config" / "grafana" / "datasources.yml"
ROUTER_CONFIG_PATH = REPO_ROOT / "monitoring" / "config" / "ci-observe" / "otelcol-router" / "config.yaml"
ROUTER_SERVICE_PATH = REPO_ROOT / "monitoring" / "config" / "ci-observe" / "otelcol-router" / "otelcol-router.service"
ROUTER_DEPLOY_SCRIPT_PATH = REPO_ROOT / "monitoring" / "scripts" / "deploy-otelcol-router.sh"
TEMPO210_QUADLET_PATH = REPO_ROOT / "monitoring" / "quadlet" / "ci-observe-tempo210.container"
TEMPO210_CONFIG_PATH = REPO_ROOT / "monitoring" / "config" / "ci-observe" / "tempo210" / "tempo.yaml"
SCRIPT = REPO_ROOT / "monitoring" / "scripts" / "ci-observe.py"
_spec = importlib.util.spec_from_file_location("ci_observe_workflow_mod", SCRIPT)
ci_observe = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ci_observe)
CAPTURE_SCRIPT = REPO_ROOT / "monitoring" / "scripts" / "ci_observe_capture.py"
_capture_spec = importlib.util.spec_from_file_location("ci_observe_capture_workflow_mod", CAPTURE_SCRIPT)
capture_module = importlib.util.module_from_spec(_capture_spec)
sys.modules[_capture_spec.name] = capture_module
_capture_spec.loader.exec_module(capture_module)
CLUSTER_MANIFEST = REPO_ROOT / "monitoring" / "config" / "ci-observe" / "cluster.yaml"
COLLECTOR_LIVE_CONFIG = REPO_ROOT / "monitoring" / "config" / "ci-observe" / "collector-live.yaml"

# The three full-install reusable workflows wired for capture, and the
# callers that own their workflow_dispatch inputs.
SUITES = ("vmaas", "bmaas", "caas")
FULL_INSTALL_WORKFLOWS = {
    suite: REPO_ROOT / ".github" / "workflows" / f"e2e-{suite}-full-install.yml" for suite in SUITES
}
FULL_INSTALL_CALLERS = {
    suite: REPO_ROOT / ".github" / "workflows" / f"e2e-{suite}-full-install-caller.yml" for suite in SUITES
}
PR_SUITE_STARTERS = {suite: REPO_ROOT / ".github" / "workflows" / f"e2e-pr-{suite}.yml" for suite in SUITES}

CAPTURE_ACTION = "./.github/actions/ci-observe-capture"

# A `schedule` event leaves the `inputs` context empty, so passing
# `${{ inputs.ci-observe }}` straight through hands the reusable workflow an
# empty string where it needs a boolean, and GitHub refuses to start the run.
# This form passes true on a schedule and the checkbox on a dispatch.
SCHEDULE_SAFE_CI_OBSERVE = "${{ github.event_name == 'schedule' || inputs.ci-observe }}"

# The -e flags the observed command adds so the action's OTEL exports reach
# the container under test. Trailing backslash: each is a continued podman
# argument line inside the invocation.
OTEL_PASS_THROUGH = ("-e OTEL_EXPORTER_OTLP_ENDPOINT \\", "-e OTEL_EXPORTER_OTLP_TIMEOUT \\", "-e PYTEST_ADDOPTS \\")


@pytest.fixture(scope="module")
def action() -> dict:
    return yaml.safe_load(ACTION_PATH.read_text())


@pytest.fixture(scope="module")
def workflow(request: pytest.FixtureRequest) -> dict:
    return yaml.safe_load(FULL_INSTALL_WORKFLOWS[request.param].read_text())


@pytest.fixture(scope="module")
def caller(request: pytest.FixtureRequest) -> dict:
    return yaml.safe_load(FULL_INSTALL_CALLERS[request.param].read_text())


@pytest.fixture(scope="module")
def pr_starter(request: pytest.FixtureRequest) -> dict:
    return yaml.safe_load(PR_SUITE_STARTERS[request.param].read_text())


@pytest.fixture(scope="module")
def sync_workflow() -> dict:
    return yaml.safe_load(SYNC_WORKFLOW_PATH.read_text())


@pytest.fixture(scope="module")
def backend_workflow() -> dict:
    return yaml.safe_load(BACKEND_WORKFLOW_PATH.read_text())


@pytest.fixture(scope="module")
def datasources() -> dict:
    return yaml.safe_load(DATASOURCES_PATH.read_text())


def workflow_call(document: dict) -> dict:
    """The workflow_call trigger of a parsed workflow file.

    PyYAML parses the YAML 1.1 boolean-looking ``on`` key as True.
    """
    triggers = document.get("on") or document.get(True)
    assert isinstance(triggers, dict)
    return triggers["workflow_call"]


def workflow_dispatch_inputs(document: dict) -> dict:
    """The workflow_dispatch inputs of a parsed workflow file."""
    triggers = document.get("on") or document.get(True)
    assert isinstance(triggers, dict)
    return triggers["workflow_dispatch"]["inputs"]


def steps_of(document: dict) -> list[dict]:
    return document["jobs"]["e2e"]["steps"]


def step_by_id(steps: list[dict], step_id: str) -> dict:
    matches = [step for step in steps if step.get("id") == step_id]
    assert len(matches) == 1, f"expected exactly one step with id {step_id}"
    return matches[0]


def sync_steps(document: dict) -> list[dict]:
    return document["jobs"]["sync"]["steps"]


def called_workflow_with(document: dict) -> dict:
    """The `with:` block of the caller's single reusable-workflow job."""
    calling = [job for job in document["jobs"].values() if "uses" in job]
    assert len(calling) == 1, "expected exactly one job calling a reusable workflow"
    return calling[0]["with"]


class TestAction:
    def test_is_a_well_formed_composite_action(self, action: dict) -> None:
        assert action["runs"]["using"] == "composite"
        inputs = action["inputs"]
        assert inputs["kubeconfig-path"]["required"] is True
        assert inputs["namespace"]["required"] is True
        assert inputs["command"]["required"] is True
        assert inputs["capture-id"]["required"] is False
        assert inputs["capture-id"]["default"] == ""
        assert inputs["suite"]["required"] is False
        assert inputs["suite"]["default"] == ""
        assert inputs["pr"]["required"] is False
        assert inputs["pr"]["default"] == ""
        for name in ("test-sha", "test-infra-workflow-sha", "test-suite", "test-filter", "test-marker"):
            assert inputs[name]["required"] is False, name
            assert inputs[name]["default"] == "", name
        # The ingest password is a secret callers pass; empty is valid and
        # degrades to running the test without telemetry.
        assert inputs["otlp-password"]["required"] is False
        assert inputs["otlp-password"]["default"] == ""
        # Self-contained: every step is an inline run, never a script of its
        # own or a nested action.
        for step in action["runs"]["steps"]:
            assert "run" in step, step.get("name")
            assert not str(step.get("run", "")).startswith("python3 "), step.get("name")

    def test_reuses_the_repo_collector_configs(self, action: dict) -> None:
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert "monitoring/config/ci-observe/cluster.yaml" in script
        assert "monitoring/config/ci-observe/collector-live.yaml" in script
        assert CLUSTER_MANIFEST.is_file()
        assert COLLECTOR_LIVE_CONFIG.is_file()

    def test_renders_suite_and_pr_into_the_cluster_manifest(self, action: dict) -> None:
        """The suite and PR inputs become the CI_OBSERVE_SUITE / CI_OBSERVE_PR
        env values of the gateway (the collector turns them into the
        osac.ci.suite / osac.ci.pr resource attributes), and are narrowed to
        safe charsets first: they land inside a sed replacement and a
        double-quoted manifest value."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert deploy["env"]["SUITE_INPUT"] == "${{ inputs.suite }}"
        assert deploy["env"]["PR_INPUT"] == "${{ inputs.pr }}"
        for token in ("CI_OBSERVE_SUITE", "CI_OBSERVE_PR"):
            assert f'-e "s|\\${{{token}}}' in script, token
        assert "tr -cd 'a-z0-9-'" in script
        assert "tr -cd '0-9'" in script

    def test_renders_the_run_identity_into_the_cluster_manifest(self, action: dict) -> None:
        """Requested refs, resolved SHAs, selection, workflow name, attempt,
        spec image refs and runtime image IDs become distinct resource
        attributes. The resolved osac commit (test-sha) and the harness
        workspace SHA come from git metadata; job.workflow_sha identifies
        the reusable-workflow file; GITHUB_SHA is only the event SHA."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        for name in ("test-ref", "test-sha", "test-infra-ref"):
            assert action["inputs"][name]["required"] is False, name
            assert action["inputs"][name]["default"] == "", name
        assert deploy["env"]["TEST_REF_INPUT"] == "${{ inputs.test-ref }}"
        assert deploy["env"]["TEST_SHA_INPUT"] == "${{ inputs.test-sha }}"
        assert deploy["env"]["TEST_INFRA_REF_INPUT"] == "${{ inputs.test-infra-ref }}"
        for token in (
            "CI_OBSERVE_RUN_ID",
            "CI_OBSERVE_TEST_REF",
            "CI_OBSERVE_TEST_SHA",
            "CI_OBSERVE_TEST_INFRA_REF",
            "CI_OBSERVE_TEST_INFRA_SHA",
            "CI_OBSERVE_TEST_INFRA_WORKFLOW_SHA",
            "CI_OBSERVE_WORKFLOW",
            "CI_OBSERVE_RUN_ATTEMPT",
            "CI_OBSERVE_OSAC_IMAGES",
            "CI_OBSERVE_OSAC_IMAGE_IDS",
            "CI_OBSERVE_OSAC_IMAGE_IDS_COMPLETE",
            "CI_OBSERVE_TEST_SUITE",
            "CI_OBSERVE_TEST_FILTER",
            "CI_OBSERVE_TEST_MARKER",
        ):
            assert f'-e "s|\\${{{token}}}' in script, token
        # Fail-loud ref validation: a ref is safe only when the whole
        # string is the allowlist charset. The regex alone is not enough --
        # whether POSIX ERE "$" matches before a trailing newline is
        # engine-dependent -- so ref_is_safe rejects newlines explicitly
        # (see test_the_ref_validation_degrades_newline_refs_to_unknown).
        # An invalid ref is "unknown", not a stripped remainder that
        # matches no real ref.
        assert "ref_is_safe() {" in script
        assert "!= *$'\\n'*" in script
        assert 'if ref_is_safe "${TEST_REF_INPUT}"; then' in script
        assert 'test_infra_ref="${TEST_INFRA_REF_INPUT:-unspecified}"' in script
        assert 'if ! ref_is_safe "${test_infra_ref}"; then' in script
        # The resolved osac commit is a SHA or "unknown" -- never the
        # requested ref (see test_the_sha_validation_rejects_hostile_values).
        assert 'test_sha="${TEST_SHA_INPUT}"' in script
        assert 'if ! sha_is_safe "${test_sha}"; then' in script
        assert "is not a 40/64-character lowercase hex SHA" in script
        # The harness SHA is HEAD only when every harness file is tracked
        # at HEAD and matches the worktree: the cat-file probes close the
        # gap git diff alone leaves (an untracked replacement for a path
        # HEAD does not contain).
        assert "harness_paths=(" in script
        assert 'git -C "${GITHUB_WORKSPACE}" cat-file -e "HEAD:${path}"' in script
        assert 'git -C "${GITHUB_WORKSPACE}" diff --quiet HEAD -- "${harness_paths[@]}"' in script
        assert "if harness_matches_head; then" in script
        assert 'git -C "${GITHUB_WORKSPACE}" rev-parse --verify HEAD' in script
        assert 'test_infra_sha="unknown"' in script
        assert 'test_infra_workflow_sha="${TEST_INFRA_WORKFLOW_SHA_INPUT}"' in script
        # An empty test-suite input means the caller reported nothing, not
        # that every suite ran: only a reported selection is recorded.
        assert 'if [[ -n "${TEST_SUITE_INPUT}" ]]; then' in script
        assert 'selection_is_bounded "${TEST_SUITE_INPUT}" 256' in script
        assert 'selection_is_bounded "${test_filter_input}" 512' in script
        assert 'selection_is_bounded "${test_marker_input}" 512' in script
        assert "test-suite is over 256 UTF-8 bytes; recording unknown" in script
        assert "test-filter is over 512 UTF-8 bytes; recording unknown" in script
        assert "test-marker is over 512 UTF-8 bytes; recording unknown" in script
        # One selection_is_bounded definition, counting UTF-8 bytes like
        # the local supervisor (a duplicate character-count definition
        # silently overrode the byte-counting one in an earlier revision,
        # and the extract-then-probe test below only saw the dead first
        # copy).
        assert script.count("selection_is_bounded() {") == 1
        assert "wc -c" in script
        assert '[[ "${#1}" -le "$2" ]]' not in script
        assert "json.dumps(sys.stdin.read()).replace" in script
        assert "\\u0024" in script
        assert "sed_escape() {" in script
        # The workflow name is a display string and keeps the denylist
        # strip (newline, backslash, double quote, sed-special | and &,
        # and $ so an embedded token cannot be rewritten by a later
        # substitution).
        assert "tr -d '\\n|\\\\&\"$'" in script
        assert 'workflow_name="${workflow_name:-unknown}"' in script
        assert 'run_attempt="${run_attempt:-1}"' in script
        # The run id is GitHub's numeric run id, stamped on every signal so a
        # trace joins the exporter's jobs table without parsing the capture
        # id string. Digits only, "unknown" when GitHub provides none.
        assert '"${GITHUB_RUN_ID:-}"' in script
        assert 'run_id="${run_id:-unknown}"' in script

    def test_selection_length_check_rejects_overlong_values(self, action: dict) -> None:
        """Runs the deploy step's actual selection_is_bounded. The bound is
        UTF-8 bytes, matching the local supervisor's len(encode("utf-8"))
        check: a multibyte dispatch input must not pass here five characters
        at what the supervisor measures as ten bytes."""
        script = step_by_id(action["runs"]["steps"], "deploy")["run"]
        match = re.search(r"(?ms)^selection_is_bounded\(\) \{.*?^\}", script)
        assert match
        probe = match.group(0) + '\nselection_is_bounded "$1" 8 && echo accepted || echo unknown\n'
        for value, expected in (
            ("short", "accepted"),
            ("123456789", "unknown"),
            ("éééé", "accepted"),
            ("ééééé", "unknown"),
        ):
            result = subprocess.run(["bash", "-c", probe, "probe", value], capture_output=True, text=True, check=True)
            assert result.stdout.strip() == expected, value

    def test_the_sha_validation_rejects_hostile_values(self, action: dict) -> None:
        """Runs the deploy step's actual sha_is_safe on the shapes the
        test-sha and workflow-sha inputs can meet: 40- and 64-character
        lowercase hex pass; uppercase, short, long, ref-like and multiline
        values all degrade to "unknown"."""
        script = step_by_id(action["runs"]["steps"], "deploy")["run"]
        match = re.search(r"(?ms)^sha_is_safe\(\) \{.*?^\}", script)
        assert match
        probe = match.group(0) + '\nsha_is_safe "$1" && echo sha || echo unknown\n'
        for value, expected in (
            ("a" * 40, "sha"),
            ("a" * 64, "sha"),
            ("A" * 40, "unknown"),
            ("a" * 39, "unknown"),
            ("a" * 65, "unknown"),
            ("main", "unknown"),
            ("main\nsha", "unknown"),
            ("", "unknown"),
        ):
            result = subprocess.run(["bash", "-c", probe, "probe", value], capture_output=True, text=True, check=True)
            assert result.stdout.strip() == expected, value

    def test_test_selection_rendering_preserves_yaml_and_sed_special_characters(self, action: dict) -> None:
        script = step_by_id(action["runs"]["steps"], "deploy")["run"]
        yaml_quote = re.search(r"(?ms)^yaml_quote\(\) \{.*?^\}", script)
        sed_escape = re.search(r"(?ms)^sed_escape\(\) \{.*?^\}", script)
        assert yaml_quote and sed_escape
        probe = (
            yaml_quote.group(0)
            + "\n"
            + sed_escape.group(0)
            + r"""
quoted="$(yaml_quote "$1")"
escaped="$(sed_escape "$quoted")"
printf 'value: ${TOKEN}\n' | sed "s|\${TOKEN}|${escaped}|g"
"""
        )
        value = 'not TestBmaasNetworking | "edge" & slash\\path\nsecond line café'
        rendered = subprocess.run(
            ["bash", "-c", probe, "probe", value], capture_output=True, text=True, check=True
        ).stdout
        assert yaml.safe_load(rendered)["value"] == value

    def test_selection_rendering_defuses_embedded_tokens(self, action: dict) -> None:
        """The deploy step's sed chain substitutes tokens sequentially, so a
        caller-controlled selection value embedding a later token's text
        (a test-filter containing ${CI_OBSERVE_TEST_MARKER}) would be
        rewritten by that token's substitution. yaml_quote escapes $ to the
        JSON \\u0024 form, which never matches a token pattern during the
        chain and decodes back to $ in the final YAML scalar. The local
        supervisor needs no equivalent: its single-pass regex substitution
        never rescans replaced text."""
        script = step_by_id(action["runs"]["steps"], "deploy")["run"]
        yaml_quote = re.search(r"(?ms)^yaml_quote\(\) \{.*?^\}", script)
        sed_escape = re.search(r"(?ms)^sed_escape\(\) \{.*?^\}", script)
        assert yaml_quote and sed_escape
        probe = (
            yaml_quote.group(0)
            + "\n"
            + sed_escape.group(0)
            + r"""
filter_replacement="$(sed_escape "$(yaml_quote "$1")")"
marker_replacement="$(sed_escape "$(yaml_quote 'sanity')")"
printf 'filter: ${CI_OBSERVE_TEST_FILTER}\nmarker: ${CI_OBSERVE_TEST_MARKER}\n' \
  | sed -e "s|\${CI_OBSERVE_TEST_FILTER}|${filter_replacement}|g" \
        -e "s|\${CI_OBSERVE_TEST_MARKER}|${marker_replacement}|g"
"""
        )
        value = "a or ${CI_OBSERVE_TEST_MARKER} and $b"
        rendered = subprocess.run(
            ["bash", "-c", probe, "probe", value], capture_output=True, text=True, check=True
        ).stdout
        document = yaml.safe_load(rendered)
        assert document["filter"] == value
        assert document["marker"] == "sanity"

    def test_reads_the_deployed_osac_images_and_degrades_to_unknown(self, action: dict) -> None:
        """The OSAC images come from the observed namespace (one
        deployment=image1,image2 line per deployment) and degrade to the
        literal "unknown" on any failure -- never an empty string, which the
        collector's resource processor rejects at config load. Newlines
        collapse to ";" separators: the value crosses the sed replacement
        and the double-quoted manifest env value, neither of which can
        carry a newline."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert 'oc get deployments -n "${OBSERVED_NAMESPACE}"' in script
        assert "jsonpath='{range .items[*]}{.metadata.name}={.spec.template.spec.containers[*].image}" in script
        assert '\')" || osac_images=""' in script
        assert "tr '\\n' ';'" in script
        assert 'osac_images="${osac_images:-unknown}"' in script

    def test_reads_runtime_image_ids_with_the_shared_osac_pod_filter(self, action: dict) -> None:
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert "from ci_observe_capture import osac_image_ids" in script
        assert 'osac_image_ids(Path(os.environ["KUBECONFIG"]), sys.argv[1])' in script
        assert 'osac_image_ids="${osac_image_ids:-unknown}"' in script
        assert 'osac_image_ids_complete="${image_id_capture%%|*}"' in script
        assert "CI_OBSERVE_OSAC_IMAGE_IDS_COMPLETE" in script
        assert "CI_OBSERVE_OSAC_IMAGE_IDS" in script

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ("main", "safe"),
            ("a902331b0b11c390a56381ad16ebd13914f8d5", "safe"),
            ("feature_x", "safe"),
            ("feature/x", "safe"),
            ("main\n", "unknown"),
            ("main\nsha", "unknown"),
            ("feature!(x)", "unknown"),
            ("", "unknown"),
        ],
    )
    def test_the_ref_validation_degrades_newline_refs_to_unknown(self, action: dict, value: str, expected: str) -> None:
        """Runs the deploy step's actual ref_is_safe on each value. A
        trailing newline ("main\\n", from a YAML block scalar or a sloppy
        dispatch input) must degrade to "unknown": whether POSIX ERE "$"
        also matches just before a trailing newline is engine-dependent,
        and a ref that slipped through would break the sed rendering --
        with telemetry requested, the verify step would then gate the run
        on a caller typo, against the never-gate design."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        match = re.search(r"^ref_is_safe\(\) \{.*?\n\}", script, re.DOTALL | re.MULTILINE)
        assert match, "ref_is_safe definition not found in the deploy script"
        probe = subprocess.run(
            ["bash", "-c", match.group(0) + '\nref_is_safe "$1" && echo safe || echo unknown\n', "probe", value],
            capture_output=True,
            text=True,
        )
        assert probe.returncode == 0, probe.stderr
        assert probe.stdout.strip() == expected, (value, probe.stdout)

    def test_renders_the_otlp_endpoint_and_auth_into_the_cluster_manifest(self, action: dict) -> None:
        """The deploy step computes the basic-auth header from the
        otlp-password secret input ("Basic <base64 of ci-observe:password>",
        so the password itself never lands in the manifest) and renders the
        endpoint and header into the gateway env, which collector-live.yaml
        reads for the live push."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert deploy["env"]["OTLP_PASSWORD_INPUT"] == "${{ inputs.otlp-password }}"
        assert 'printf \'%s:%s\' "ci-observe" "${OTLP_PASSWORD_INPUT}"' in script
        assert "| base64 -w0)" in script
        for token in ("CI_OBSERVE_OTLP_ENDPOINT", "CI_OBSERVE_OTLP_AUTH"):
            assert f'-e "s|\\${{{token}}}' in script, token
        assert "https://osac-ci-1.redhat.com" in script

    def test_missing_otlp_password_degrades_to_no_telemetry(self, action: dict) -> None:
        """An empty password (or endpoint) must never become an
        unauthenticated push: the deploy step warns, marks the deployment
        failed for the summary and exits success so the test still runs."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert '-z "${OTLP_PASSWORD_INPUT}"' in script
        assert "running the test without telemetry" in script
        assert 'touch "${ci_dir}/deploy-failed"' in script

    def test_capture_id_is_a_short_dns_label(self, action: dict) -> None:
        """The capture id becomes the osac.ci.capture_id attribute and a
        label in the central backend; the action refuses anything that is
        not a DNS-1123 label of at most 44 characters."""
        deploy = step_by_id(action["runs"]["steps"], "deploy")
        script = deploy["run"]
        assert '"${#capture_id}" -gt 44' in script

    def test_beyla_image_is_configurable_and_defaults_to_the_pinned_patch_build(self, action: dict) -> None:
        beyla = action["inputs"]["beyla-image"]
        assert beyla["required"] is False
        documents = [doc for doc in yaml.safe_load_all(CLUSTER_MANIFEST.read_text()) if doc]
        daemonset = next(doc for doc in documents if doc.get("kind") == "DaemonSet")
        pinned = daemonset["spec"]["template"]["spec"]["containers"][0]["image"]
        assert beyla["default"] == pinned

    def test_test_exit_code_is_preserved(self, action: dict) -> None:
        steps = action["runs"]["steps"]
        run = step_by_id(steps, "run")
        # The run step is the test's own outcome, and the verify step's
        # failure is the telemetry's own outcome: neither may be softened.
        # Every other step is a warning-only side show.
        assert "continue-on-error" not in run
        assert 'bash -e -o pipefail "${ci_dir}/command.sh" || rc=$?' in run["run"]
        assert 'exit "${rc}"' in run["run"]
        for step in steps:
            # The run step is the test's own outcome and stays gating;
            # everything else, verify included, is opt-in telemetry or
            # cleanup and never changes the job's conclusion.
            if step.get("id") != "run":
                assert step.get("continue-on-error") is True, step.get("name", step)

    def test_a_cancelled_job_takes_the_cheap_cleanup_path(self, action: dict) -> None:
        steps = action["runs"]["steps"]
        quick = step_by_id(steps, "quick-cancelled-cleanup")
        assert quick["if"] == "cancelled() && env.CI_OBSERVE_DEPLOYED == '1'"
        script = quick["run"]
        assert "--wait=false" in script
        assert "deployment/ci-observe-gateway" in script
        assert "daemonset/ci-observe-beyla" in script
        # Best-effort cleanup, but never silent: every failure warns.
        assert "|| true" not in script
        assert script.count("::warning::") == 2

    def test_there_is_no_post_test_artifact_tail(self, action: dict) -> None:
        """The action is deploy, run, cheap cleanup, summary, verify --
        nothing else. The old file-capture tail (close and copy, readout
        pod, staging, AAP license preparation, artifact upload, staged-file
        cleanup) is gone entirely: telemetry is pushed live during the run."""
        steps = action["runs"]["steps"]
        ids = {step["id"] for step in steps if step.get("id")}
        names = {step.get("name") for step in steps}
        assert ids == {"deploy", "run", "quick-cancelled-cleanup", "verify"}
        assert names == {
            "Deploy collectors",
            "Run test command",
            "Quick cleanup (job cancelled)",
            "Write capture summary",
            "Verify telemetry delivery",
        }
        assert not any(step.get("uses") for step in steps), "no nested actions: every step is inline"
        for gone in ("readout", "metadata.json", "osac-artifacts", "aap-license", "ci-observe-capture-"):
            for step in steps:
                assert gone not in step.get("run", ""), (gone, step.get("name"))

    def test_summary_defers_the_delivery_verdict_to_the_verify_step(self, action: dict) -> None:
        """The summary step writes the header and the capture id, and never
        claims delivery: that claim is the verify step's to make (or
        refute), so a green summary line can no longer sit on top of a dead
        endpoint."""
        steps = action["runs"]["steps"]
        summary = next(step for step in steps if step.get("name") == "Write capture summary")
        script = summary["run"]
        assert "capture id" in script
        assert "artifact" in script
        assert "telemetry not requested" in script
        assert "Verify telemetry delivery" in script
        # The old unconditional success line is exactly what hid the
        # 2026-11-01 incident; it must not come back.
        assert "telemetry pushed live to the central backend" not in script

    def test_run_step_sets_the_otel_environment(self, action: dict) -> None:
        run = step_by_id(action["runs"]["steps"], "run")
        script = run["run"]
        assert 'OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:${CI_OBSERVE_OTLP_PORT}"' in script
        assert 'OTEL_EXPORTER_OTLP_TIMEOUT="15"' in script
        assert "--export-traces" in script
        # Only when the collectors came up: a failed deployment must leave
        # the command's environment untouched.
        assert 'if [[ -n "${CI_OBSERVE_OTLP_PORT:-}" ]]' in script
        # The verify step reads the run's duration to tell a dead capture
        # from a command that ended within seconds.
        assert "CI_OBSERVE_TEST_DURATION" in script


class TestRunIdentityAttributes:
    """The run identity contract across the three files that carry it: the
    collector stamps the osac.ci.* attributes (collector-live.yaml), the
    shared cluster manifest carries the gateway env values (cluster.yaml),
    and the local capture supervisor must render every manifest token (its
    rendering fails on unresolved tokens, so a token added for the CI action
    alone would break local captures)."""

    def test_collector_live_upserts_the_run_identity_attributes(self) -> None:
        collector = yaml.safe_load(COLLECTOR_LIVE_CONFIG.read_text())
        actions = {a["key"]: a for a in collector["processors"]["resource/capture"]["attributes"]}
        expected = {
            # The run id as its own key: joins a span to the exporter's jobs
            # table without parsing the capture id string.
            "osac.ci.run_id": "${env:CI_OBSERVE_RUN_ID}",
            "osac.ci.test_ref": "${env:CI_OBSERVE_TEST_REF}",
            "osac.ci.test_sha": "${env:CI_OBSERVE_TEST_SHA}",
            "osac.ci.test_infra_ref": "${env:CI_OBSERVE_TEST_INFRA_REF}",
            "osac.ci.test_infra_sha": "${env:CI_OBSERVE_TEST_INFRA_SHA}",
            "osac.ci.test_infra_workflow_sha": "${env:CI_OBSERVE_TEST_INFRA_WORKFLOW_SHA}",
            "osac.ci.workflow": "${env:CI_OBSERVE_WORKFLOW}",
            "osac.ci.run_attempt": "${env:CI_OBSERVE_RUN_ATTEMPT}",
            "osac.ci.osac_images": "${env:CI_OBSERVE_OSAC_IMAGES}",
            "osac.ci.osac_image_ids": "${env:CI_OBSERVE_OSAC_IMAGE_IDS}",
            "osac.ci.osac_image_ids_complete": "${env:CI_OBSERVE_OSAC_IMAGE_IDS_COMPLETE}",
            "osac.ci.test_suite": "${env:CI_OBSERVE_TEST_SUITE}",
            "osac.ci.test_filter": "${env:CI_OBSERVE_TEST_FILTER}",
            "osac.ci.test_marker": "${env:CI_OBSERVE_TEST_MARKER}",
        }
        for key, value in expected.items():
            assert actions[key]["value"] == value, key
            assert actions[key]["action"] == "upsert", key

    def test_cluster_manifest_carries_the_run_identity_env_values(self) -> None:
        documents = [doc for doc in yaml.safe_load_all(CLUSTER_MANIFEST.read_text()) if doc]
        deployment = next(doc for doc in documents if doc.get("kind") == "Deployment")
        env = {e["name"]: e["value"] for e in deployment["spec"]["template"]["spec"]["containers"][0]["env"]}
        for name in (
            "CI_OBSERVE_RUN_ID",
            "CI_OBSERVE_TEST_REF",
            "CI_OBSERVE_TEST_SHA",
            "CI_OBSERVE_TEST_INFRA_REF",
            "CI_OBSERVE_TEST_INFRA_SHA",
            "CI_OBSERVE_TEST_INFRA_WORKFLOW_SHA",
            "CI_OBSERVE_WORKFLOW",
            "CI_OBSERVE_RUN_ATTEMPT",
            "CI_OBSERVE_OSAC_IMAGES",
            "CI_OBSERVE_OSAC_IMAGE_IDS",
            "CI_OBSERVE_OSAC_IMAGE_IDS_COMPLETE",
            "CI_OBSERVE_TEST_SUITE",
            "CI_OBSERVE_TEST_FILTER",
            "CI_OBSERVE_TEST_MARKER",
        ):
            assert env[name] == "${" + name + "}", name

    def test_the_local_supervisor_renders_every_manifest_token(self) -> None:
        """render_manifest resolves every ${CI_OBSERVE_*} token in the shared
        manifest with only its default (local) values: a token added for the
        CI action alone would stay unresolved and fail every local
        capture."""
        rendered = capture_module.render_manifest(
            capture_id="cap123",
            namespace="osac-e2e-ci",
            cluster_uid="uid-1",
            kubelet_endpoint="https://192.0.2.1:10250",
        )
        assert "${CI_OBSERVE_" not in rendered


class TestVerifyStep:
    """The post-test verification: the loud backstop that makes a telemetry
    failure impossible to miss (2026-11-01: 30 green runs pushed into a dead
    central endpoint because every telemetry failure degraded to a
    warning). The checks live in monitoring/scripts/ci_observe_verify.py so
    they can be tested; the step only supplies the secret and the exit 0."""

    @pytest.fixture(scope="class")
    def verify(self, action: dict) -> dict:
        return step_by_id(action["runs"]["steps"], "verify")

    def test_runs_after_the_test_and_never_gates(self, verify: dict, action: dict) -> None:
        assert verify["if"] == "always() && !cancelled()"
        # The owner's rule: ci-observe is opt-in telemetry, so a delivery
        # failure must be visible (::warning, summary) but must never change
        # the job's conclusion or block the required E2E check.
        assert verify["continue-on-error"] is True
        assert "OTLP_PASSWORD_INPUT" in verify["env"]
        assert verify["env"]["OTLP_PASSWORD_INPUT"] == "${{ inputs.otlp-password }}"

    def test_delegates_to_the_tested_script_and_always_exits_zero(self, verify: dict, action: dict) -> None:
        script = verify["run"]
        assert "monitoring/scripts/ci_observe_verify.py" in script
        assert "verify" in script
        assert "--ci-dir" in script
        # A telemetry problem must never gate the test: every path is zero,
        # and the step has no bare arithmetic command (the old
        # `(( deficit = accepted - sent ))` exited 1 on a perfect capture).
        assert script.rstrip().endswith("exit 0")
        assert "exit 1" not in script
        assert re.search(r"(?<!\$)\(\(", script) is None
        # One port-forward: deploy opens :4317 and :8888 together, verify
        # reuses it through the recorded port instead of opening a second.
        assert "port-forward" not in script
        deploy = step_by_id(action["runs"]["steps"], "deploy")["run"]
        forwards = re.findall(r"oc port-forward[^\n]*", deploy)
        assert len(forwards) == 1, forwards
        assert ":4317 :8888" in forwards[0]
        assert "CI_OBSERVE_METRICS_PORT" in deploy
        # The cleanup step kills the forward; only deploy opens one and
        # only the verify step may reuse it through the recorded ports.
        for step in action["runs"]["steps"]:
            if step.get("id") not in ("deploy", "quick-cancelled-cleanup"):
                assert "oc port-forward" not in step.get("run", ""), step.get("id")

    def test_the_info_metric_is_posted_once_and_only_after_a_deploy(
        self, action: dict, verify: dict
    ) -> None:
        deploy = step_by_id(action["runs"]["steps"], "deploy")["run"]
        script = verify["run"]
        assert "write-identity" in deploy
        assert "post-info" in deploy
        assert "post-info" not in script, "verify posts through its own subcommand, not a second shell call"
        # The identity is recorded once, before the deploy attempt (it is a
        # diagnostic file on a failed deploy, never posted), and the post is
        # gated on the deployed marker.
        assert deploy.index("write-identity") < deploy.index("if ! deploy_collectors")
        assert 'CI_OBSERVE_DEPLOYED="${CI_OBSERVE_DEPLOYED:-}"' in deploy
        assert "CI_OBSERVE_DEPLOYED=1" in deploy
        source = (Path(__file__).resolve().parents[1] / "scripts" / "ci_observe_verify.py").read_text()
        assert "def telemetry_deployed(" in source
        assert 'ci_dir / "deploy-failed"' in source
        assert "the gateway did not deploy; the capture info metric was not posted" in source



def _shell_scripts() -> list[tuple[str, str]]:
    """Every embedded shell script: all run: blocks of the action, the sync
    workflow and the wired workflows, plus the observed command inputs (they
    are bash too)."""
    scripts: list[tuple[str, str]] = []

    def walk(node: object, origin: str) -> None:
        if isinstance(node, dict):
            run = node.get("run")
            if isinstance(run, str):
                scripts.append((origin, run))
            command = node.get("with", {}).get("command") if isinstance(node.get("with"), dict) else None
            if isinstance(command, str):
                scripts.append((origin, command))
            for value in node.values():
                walk(value, origin)
        elif isinstance(node, list):
            for value in node:
                walk(value, origin)

    origins = [
        ACTION_PATH,
        SYNC_WORKFLOW_PATH,
        BACKEND_WORKFLOW_PATH,
        *FULL_INSTALL_WORKFLOWS.values(),
        *PR_SUITE_STARTERS.values(),
    ]
    for origin in origins:
        for doc in (d for d in yaml.safe_load_all(origin.read_text()) if d):
            walk(doc, str(origin))
    return scripts


@pytest.mark.parametrize(
    "origin,script", _shell_scripts(), ids=[f"{Path(o).name}:{i}" for i, (o, _) in enumerate(_shell_scripts())]
)
def test_every_embedded_shell_script_parses(origin: str, script: str) -> None:
    """bash -n on every embedded script. A review of an earlier revision found
    a `fi` and a `for` joined onto one line by an editing slip: syntactically
    valid YAML, a broken shell script, and a close step that would have lost
    every capture. This test keeps that class of mistake out."""
    result = subprocess.run(["bash", "-n"], input=script, capture_output=True, text=True)
    assert result.returncode == 0, f"{origin}: {result.stderr}"


def test_every_workflow_using_the_action_gates_it_behind_the_input() -> None:
    referencing = [
        path for path in (REPO_ROOT / ".github" / "workflows").glob("*.yml") if CAPTURE_ACTION in path.read_text()
    ]
    assert set(referencing) == set(FULL_INSTALL_WORKFLOWS.values()), (
        "exactly the three full-install reusable workflows must use the action"
    )
    for path in referencing:
        entry = workflow_call(yaml.safe_load(path.read_text()))["inputs"]["ci-observe"]
        assert entry.get("default") is True, path


@pytest.mark.parametrize(
    "workflow, suite_env",
    [
        ("vmaas", ("-e OSAC_VM_TEMPLATE", "-e OSAC_CLUSTER_TEMPLATE", "-e METERING_ADAPTER_URL")),
        ("bmaas", ("-e OSAC_BMI_TEMPLATE", "-e OSAC_BMH_NAMESPACE")),
        ("caas", ("-e OSAC_CLUSTER_TEMPLATE", "-e METERING_ADAPTER_URL", "caas_ssh_key.pub")),
    ],
    indirect=["workflow"],
)
def test_observed_command_carries_the_suite_specific_environment(
    workflow: dict, suite_env: tuple[str, str, ...]
) -> None:
    observed = step_by_id(steps_of(workflow), "test-observed")
    command = observed["with"]["command"]
    for fragment in suite_env:
        assert fragment in command
    # Every suite-specific value the plain step passes through its env block
    # is present on the observed step too (as data, not script text).
    plain_env = step_by_id(steps_of(workflow), "test")["env"]
    for name in plain_env:
        if name in command or f"${{{name}}}" in command:
            assert name in observed["env"], name


@pytest.mark.parametrize("workflow", SUITES, indirect=True)
class TestWorkflowWiring:
    def test_capture_is_on_by_default(self, workflow: dict) -> None:
        entry = workflow_call(workflow)["inputs"]["ci-observe"]
        assert entry["type"] == "boolean"
        assert entry["required"] is False
        assert entry["default"] is True

    def test_the_otlp_password_secret_is_declared_and_passed_to_the_action(self, workflow: dict) -> None:
        """The reusable workflow declares the ingest-password secret and
        hands it to the capture action; callers that pass nothing leave it
        empty, which the action degrades to no telemetry."""
        secret = workflow_call(workflow)["secrets"]["ci-observe-otlp-password"]
        assert secret["required"] is False
        observed = step_by_id(steps_of(workflow), "test-observed")
        assert observed["with"]["otlp-password"] == "${{ secrets.ci-observe-otlp-password }}"

    def test_observed_step_passes_a_flavored_capture_identity(self, workflow: dict) -> None:
        """The capture id is <suite>-pr<N|main>-<run id>-a<attempt>: readable
        in the Grafana capture dropdown, DNS-1123 by construction (fixed
        suite word, digits, "main"), unique through the full run id, and
        short enough (under 30 characters) that the PVC and readout pod names
        built from it fit the 63-character pod-name cap. Suite and PR reach
        the action separately and become the osac.ci.suite / osac.ci.pr
        resource attributes."""
        observed = step_by_id(steps_of(workflow), "test-observed")
        capture_id = observed["with"]["capture-id"]
        match = re.fullmatch(
            r"\$\{\{ format\('(?P<suite>[a-z]+)-\{0\}-\{1\}-a\{2\}', "
            r"inputs\.pr-number != '' && format\('pr\{0\}', inputs\.pr-number\) \|\| 'main', "
            r"github\.run_id, github\.run_attempt\) \}\}",
            capture_id,
        )
        assert match, f"capture-id is not the flavored format: {capture_id}"
        assert match.group("suite") in SUITES
        assert observed["with"]["suite"] == match.group("suite")
        assert observed["with"]["pr"] == "${{ inputs.pr-number }}"

    def test_the_observed_step_passes_both_git_refs(self, workflow: dict) -> None:
        """Requested refs do not stand in for resolved SHAs: the requested
        osac ref, the overlay step's resolved commit, the requested
        test-infra ref, the workflow file SHA and the recorded selection are
        five separate inputs."""
        observed = step_by_id(steps_of(workflow), "test-observed")
        if "VMaaS" in workflow["name"]:
            # The release-line step can replace the overlay's tests with a
            # release branch's: what ran is its ref and commit when it picked
            # one, and the overlay's otherwise (main, an explicit ref, or no
            # chart). "auto" never reaches the capture as a ref.
            assert observed["with"]["test-ref"] == (
                "${{ steps.line-refs.outputs.test-ref || (inputs.test-ref == 'auto' && 'main' || inputs.test-ref) }}"
            )
            assert observed["with"]["test-sha"] == (
                "${{ steps.line-refs.outputs.test-sha || steps.overlay-tests.outputs.test-sha }}"
            )
        else:
            assert observed["with"]["test-ref"] == "${{ inputs.test-ref }}"
            assert observed["with"]["test-sha"] == "${{ steps.overlay-tests.outputs.test-sha }}"
        assert observed["with"]["test-infra-ref"] == "${{ inputs.test-infra-ref }}"
        assert observed["with"]["test-infra-workflow-sha"] == "${{ job.workflow_sha }}"
        if "BMaaS" in workflow["name"]:
            assert observed["with"]["test-suite"] == "${{ steps.resolve-test-selection.outputs.test-selection }}"
        else:
            assert observed["with"]["test-suite"] == "${{ steps.resolve-test-suite.outputs.test-selection }}"
        assert observed["with"]["test-filter"] == "${{ inputs.test-filter }}"
        assert observed["with"]["test-marker"] == "${{ inputs.test-marker }}"

    def test_the_release_line_refs_are_picked_before_anything_uses_tests(self, workflow: dict) -> None:
        """VMaaS only: the chart's release line decides the tests and the
        installer, so the step that picks them runs after the chart version is
        resolved and before the test image is built, the installer is cloned
        and the tests run. The first overlay starts from main when test-ref is
        auto."""
        if "VMaaS" not in workflow["name"]:
            pytest.skip("only the VMaaS workflow installs a published chart")
        steps = steps_of(workflow)
        ids = [step.get("id") for step in steps]
        names = [step.get("name") for step in steps]
        picked = steps[ids.index("line-refs")]
        assert picked["uses"] == "./.github/actions/pick-release-line-refs"
        assert picked["with"]["chart-version"] == "${{ steps.chart-version.outputs.version }}"
        assert ids.index("chart-version") < ids.index("line-refs")
        assert ids.index("line-refs") < names.index("Build test image")
        assert ids.index("line-refs") < names.index("Prepare installer")
        assert ids.index("line-refs") < names.index("Install infrastructure operators")
        assert ids.index("line-refs") < ids.index("test-observed")
        installer = steps[names.index("Prepare installer")]
        assert "steps.line-refs.outputs.installer-ref" in installer["env"]["INSTALLER_REF"]
        overlay = steps[ids.index("overlay-tests")]
        assert overlay["env"]["TEST_REF"] == "${{ inputs.test-ref == 'auto' && 'main' || inputs.test-ref }}"

    def test_the_overlay_step_reports_the_resolved_osac_commit(self, workflow: dict) -> None:
        """The overlay step is the only place that knows which commit of the
        osac test source actually ran (the requested test-ref can be a
        moving branch). It writes rev-parse HEAD to its output best-effort:
        a rev-parse failure leaves the output empty, the action records
        "unknown", and the test is never gated on telemetry."""
        overlay = step_by_id(steps_of(workflow), "overlay-tests")
        assert overlay["name"] == "Overlay tests from osac mono-repo"
        script = overlay["run"]
        assert 'git -C "$OSAC_CLONE_DIR" rev-parse HEAD 2>/dev/null || true' in script
        assert 'echo "test-sha=${overlay_test_sha}" >> "$GITHUB_OUTPUT"' in script
        # The output is written after a successful checkout, before the
        # tests/ overlay mutates the workspace.
        assert script.index("rev-parse HEAD") > script.index("checkout FETCH_HEAD")
        assert script.index("rev-parse HEAD") < script.index("rm -rf tests/")

    def test_job_workflow_sha_names_the_reusable_workflow_definition(self, workflow: dict) -> None:
        checkout = next(step for step in steps_of(workflow) if step.get("name") == "Checkout repository")
        assert "job.workflow_repository" in checkout["with"]["repository"]
        assert "job.workflow_sha" in checkout["with"]["ref"]
        observed = step_by_id(steps_of(workflow), "test-observed")
        assert observed["with"]["test-infra-workflow-sha"] == "${{ job.workflow_sha }}"

    def test_exactly_one_test_step_runs_depending_on_the_input(self, workflow: dict) -> None:
        steps = steps_of(workflow)
        plain = step_by_id(steps, "test")
        observed = step_by_id(steps, "test-observed")
        assert plain["if"] == "${{ !inputs.ci-observe }}"
        assert observed["if"] == "${{ inputs.ci-observe }}"
        assert observed["uses"] == CAPTURE_ACTION
        assert steps.index(observed) == steps.index(plain) + 1
        assert plain["name"] == "Run E2E tests"

    def test_observed_command_mirrors_the_plain_test_invocation(self, workflow: dict) -> None:
        steps = steps_of(workflow)
        plain = step_by_id(steps, "test")
        observed = step_by_id(steps, "test-observed")
        command = observed["with"]["command"]

        # The observed script is the plain step's WHOLE script, line for
        # line -- preamble, test selection, podman invocation and pytest
        # args -- plus the three OTEL pass-through flags. Comparing only
        # the podman block would let a preamble edit drift silently and
        # make a labeled pull request run a different test selection than
        # the plain path.
        plain_lines = [line.strip() for line in plain["run"].splitlines() if line.strip()]
        command_lines = [line.strip() for line in command.splitlines() if line.strip()]
        observed_lines = [line for line in command_lines if line not in OTEL_PASS_THROUGH]
        assert observed_lines == plain_lines
        for flag in OTEL_PASS_THROUGH:
            assert flag in command_lines

        # Same container, same suite selection, same action inputs. The
        # image tag and every suite input reach the script as environment
        # variables -- the same data-only channel the plain step uses.
        assert observed["env"]["E2E_IMAGE"] == "osac-e2e-tests:${{ github.run_id }}"
        assert "tests/e2e/" in command
        assert observed["with"]["namespace"] == "${{ inputs.namespace }}"
        assert observed["env"]["OSAC_NAMESPACE"] == "${{ inputs.namespace }}"
        assert "${{ inputs." not in command
        assert "${{ steps." not in command

        # The plain step's own script stays the unwrapped podman run.
        for flag in OTEL_PASS_THROUGH:
            assert flag not in plain["run"]

    def test_job_result_covers_both_test_steps(self, workflow: dict) -> None:
        result = workflow["jobs"]["e2e"]["outputs"]["result"]
        assert "steps.test.outcome" in result
        assert "steps.test-observed.outcome" in result
        assert "'PASSED'" in result and "'FAILED'" in result


@pytest.mark.parametrize("workflow", SUITES, indirect=True)
class TestRecordedSelection:
    """The recorded test_suite attribute must name every path pytest
    collected: the suite fallback AND the references/ addition a marker
    triggers. The selection is computed in a resolve step that mirrors the
    test steps' own TEST_ARGS block -- the test command itself stays
    untouched, telemetry must never change it -- and the differential test
    below runs both blocks on the same inputs to pin them to identical
    results."""

    def resolve_step(self, workflow: dict) -> dict:
        steps = steps_of(workflow)
        if "BMaaS" in workflow["name"]:
            return step_by_id(steps, "resolve-test-selection")
        return step_by_id(steps, "resolve-test-suite")

    def test_the_resolve_step_emits_the_effective_selection(self, workflow: dict) -> None:
        resolve = self.resolve_step(workflow)
        script = resolve["run"]
        assert 'echo "test-selection=${TEST_PATHS}" >> "$GITHUB_OUTPUT"' in script
        assert 'TEST_PATHS="tests/e2e/"' in script
        # The marker decides the references/ addition, so the step must
        # read it through the same data-only env channel as the test steps.
        assert resolve["env"]["TEST_MARKER"] == "${{ inputs.test-marker }}"
        assert resolve["env"]["TEST_SUITE"] == "${{ inputs.test-suite }}"
        if "VMaaS" in workflow["name"]:
            # Only the VMaaS machinery takes an explicit test-paths input
            # (the gatewayapi suite, OSAC-8548, selects files with it).
            assert resolve["env"]["TEST_PATHS_INPUT"] == "${{ inputs.test-paths }}"
        if "BMaaS" not in workflow["name"]:
            # VMaaS and CaaS resolve a suite fallback first; BMaaS runs the
            # raw input.
            assert "EFFECTIVE_TEST_SUITE" in script
        observed = step_by_id(steps_of(workflow), "test-observed")
        assert observed["with"]["test-suite"] == f"${{{{ steps.{resolve['id']}.outputs.test-selection }}}}"

    @pytest.mark.parametrize(
        ("suite", "marker"),
        [
            ("", ""),
            ("", "sanity"),
            ("vmaas", ""),
            ("vmaas", "not requires_caas and not requires_bmaas"),
            ("vmaas/regression", "sanity or regression"),
            ("caas", ""),
            ("caas", "sanity"),
            ("caas/sanity", "sanity"),
            ("caas/regression", "regression"),
            ("bmaas", ""),
            ("bmaas/sanity", "not TestBmaasNetworking"),
            ("bmaas/regression", "regression"),
        ],
    )
    def test_the_recorded_selection_matches_the_test_command(self, workflow: dict, suite: str, marker: str) -> None:
        """Runs the resolve step's selection block and the plain test step's
        TEST_ARGS block on the same (suite, marker) inputs: the recorded
        value must equal the path arguments pytest received, word for
        word, including the references/ addition."""
        resolve_script = self.resolve_step(workflow)["run"]
        resolve_block = re.search(r'(?ms)^TEST_PATHS="tests/e2e/".*?"\$GITHUB_OUTPUT"$', resolve_script)
        assert resolve_block, "selection computation not found in the resolve step"
        run_script = step_by_id(steps_of(workflow), "test")["run"]
        run_block = re.search(r"(?ms)^TEST_ARGS=.*?(?=^FILTER_ARGS)", run_script)
        assert run_block, "TEST_ARGS computation not found in the plain test step"
        is_array = run_block.group(0).lstrip().startswith("TEST_ARGS=(")

        preamble = (
            f"TEST_SUITE={suite!r}\nEFFECTIVE_TEST_SUITE={suite!r}\nTEST_MARKER={marker!r}\nGITHUB_OUTPUT=/dev/null\n"
        )
        resolve_probe = preamble + resolve_block.group(0) + "\nprintf '%s\\n' \"${TEST_PATHS}\"\n"
        # The plain step invokes pytest with the string form unquoted
        # (word-split) and the array form quoted, so the effective path
        # arguments are read the same way here.
        if is_array:
            run_probe = preamble + run_block.group(0) + "\nprintf '%s\\n' \"${TEST_ARGS[@]}\"\n"
        else:
            run_probe = preamble + run_block.group(0) + "\nprintf '%s\\n' ${TEST_ARGS}\n"

        recorded = subprocess.run(
            ["bash", "-c", resolve_probe], capture_output=True, text=True, check=True
        ).stdout.split()
        ran = subprocess.run(["bash", "-c", run_probe], capture_output=True, text=True, check=True).stdout.split()
        assert recorded == ran, (suite, marker, recorded, ran)

    def test_the_recorded_selection_matches_the_test_command_with_explicit_paths(self, workflow: dict) -> None:
        """Explicit test-paths replace the suite selection on all three
        blocks: the recorded value must equal the path arguments pytest
        received, and the capture command's block must produce the same
        selection as the plain step's. VMaaS only: the other machineries
        do not take the input."""
        if "VMaaS" not in workflow["name"]:
            pytest.skip("test-paths is a VMaaS-machinery input (OSAC-8548)")
        paths = "vmaas/sanity/test_a.py vmaas/sanity/test_b.py"
        resolve_script = self.resolve_step(workflow)["run"]
        resolve_block = re.search(r'(?ms)^TEST_PATHS="tests/e2e/".*?"\$GITHUB_OUTPUT"$', resolve_script)
        assert resolve_block, "selection computation not found in the resolve step"
        run_script = step_by_id(steps_of(workflow), "test")["run"]
        run_block = re.search(r"(?ms)^TEST_ARGS=.*?(?=^FILTER_ARGS)", run_script)
        assert run_block, "TEST_ARGS computation not found in the plain test step"

        preamble = (
            f"TEST_SUITE='vmaas'\nEFFECTIVE_TEST_SUITE='vmaas'\nTEST_MARKER=''\n"
            f"TEST_PATHS_INPUT={paths!r}\nGITHUB_OUTPUT=/dev/null\n"
        )
        resolve_probe = preamble + resolve_block.group(0) + "\nprintf '%s\\n' \"${TEST_PATHS}\"\n"
        run_probe = preamble + run_block.group(0) + "\nprintf '%s\\n' \"${TEST_ARGS}\"\n"

        # Exact strings, not .split(): the recorded selection feeds the
        # capture action as the test-suite input, so a leading space (the
        # paths-mode loop used to prefix one) is a real defect, not
        # whitespace noise the split would absorb.
        recorded = subprocess.run(
            ["bash", "-c", resolve_probe], capture_output=True, text=True, check=True
        ).stdout
        ran = subprocess.run(
            ["bash", "-c", run_probe], capture_output=True, text=True, check=True
        ).stdout
        expected = "tests/e2e/vmaas/sanity/test_a.py tests/e2e/vmaas/sanity/test_b.py\n"
        assert recorded == expected, recorded
        assert ran == expected, ran

    def test_a_whitespace_only_paths_input_falls_back_to_the_suite_selection(self, workflow: dict) -> None:
        """A whitespace-only test-paths input must read as unset: every block
        normalizes before the nonempty check, so the selection falls back to
        the configured suite instead of handing pytest zero paths. Spans the
        normalization itself (the explicit-paths test extracts from below it),
        on both the recorded selection and the plain test step's TEST_ARGS;
        the capture command's block is pinned byte-identical to the plain
        step's by the mirror test below. VMaaS only: the other machineries
        do not take the input."""
        if "VMaaS" not in workflow["name"]:
            pytest.skip("test-paths is a VMaaS-machinery input (OSAC-8548)")
        raw = "   "
        resolve_script = self.resolve_step(workflow)["run"]
        resolve_block = re.search(r'(?ms)^TEST_PATHS_INPUT=\$\(printf.*?"\$GITHUB_OUTPUT"$', resolve_script)
        assert resolve_block, "normalization + selection not found in the resolve step"
        run_script = step_by_id(steps_of(workflow), "test")["run"]
        run_block = re.search(r"(?ms)^TEST_PATHS_INPUT=\$\(printf.*?(?=^FILTER_ARGS)", run_script)
        assert run_block, "TEST_PATHS_INPUT normalization + TEST_ARGS not found in the plain test step"

        preamble = (
            f"TEST_SUITE='vmaas'\nEFFECTIVE_TEST_SUITE='vmaas'\nTEST_MARKER=''\n"
            f"TEST_PATHS_INPUT={raw!r}\nGITHUB_OUTPUT=/dev/null\nGITHUB_ENV=/dev/null\n"
        )
        resolve_probe = preamble + resolve_block.group(0) + "\nprintf '%s\\n' \"${TEST_PATHS}\"\n"
        run_probe = preamble + run_block.group(0) + "\nprintf '%s\\n' ${TEST_ARGS}\n"

        recorded = subprocess.run(
            ["bash", "-c", resolve_probe], capture_output=True, text=True, check=True
        ).stdout.split()
        ran = subprocess.run(
            ["bash", "-c", run_probe], capture_output=True, text=True, check=True
        ).stdout.split()
        assert recorded == ["tests/e2e/vmaas/"], recorded
        assert recorded == ran, (recorded, ran)

    def test_the_capture_commands_selection_block_is_identical_to_the_plain_test_step(self, workflow: dict) -> None:
        """Under ci-observe the action's command: block runs instead of the
        plain test step, so the differential test above must describe it too.
        The command's TEST_ARGS block is pinned byte-for-byte to the plain
        step's: the recorded selection names what pytest ran on both paths,
        and a drift here would make a labeled run collect a different
        selection than the plain path without any test noticing."""
        pattern = r"(?ms)^TEST_ARGS=.*?(?=^FILTER_ARGS)"
        plain_block = re.search(pattern, step_by_id(steps_of(workflow), "test")["run"])
        command_block = re.search(pattern, step_by_id(steps_of(workflow), "test-observed")["with"]["command"])
        assert plain_block, "TEST_ARGS computation not found in the plain test step"
        assert command_block, "TEST_ARGS computation not found in the capture command"
        assert command_block.group(0) == plain_block.group(0)


@pytest.mark.parametrize("caller", SUITES, indirect=True)
class TestCallerWiring:
    """The full-install callers own the workflow_dispatch input and pass it on."""

    def test_dispatch_input_is_on_by_default(self, caller: dict) -> None:
        entry = workflow_dispatch_inputs(caller)["ci-observe"]
        assert entry["type"] == "boolean"
        assert entry["required"] is False
        assert entry["default"] is True

    def test_input_is_passed_to_the_reusable_workflow(self, caller: dict) -> None:
        assert called_workflow_with(caller)["ci-observe"] == SCHEDULE_SAFE_CI_OBSERVE


def test_every_caller_passes_a_schedule_safe_capture_input() -> None:
    """A scheduled run starts with an empty `inputs` context. A caller that
    forwards `ci-observe: ${{ inputs.ci-observe }}` then passes an empty
    string to a boolean reusable input and GitHub fails the run before any
    job starts (live run 42353988542). Scheduled callers must ask for
    capture explicitly; a dispatch must still honor the checkbox."""
    callers = []
    for path in sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml")):
        document = yaml.safe_load(path.read_text())
        for job in (document.get("jobs") or {}).values():
            uses = job.get("uses")
            if isinstance(uses, str) and uses.endswith("full-install.yml"):
                callers.append((path, job))
    assert callers, "no caller of a full-install workflow was found"
    for path, job in callers:
        value = (job.get("with") or {}).get("ci-observe")
        if value is None:
            continue
        assert value != "${{ inputs.ci-observe }}", (
            f"{path.name} forwards an empty schedule input to ci-observe"
        )
        assert value in (True, SCHEDULE_SAFE_CI_OBSERVE), f"{path.name}: unexpected ci-observe {value!r}"


@pytest.mark.parametrize("pr_starter", SUITES, indirect=True)
class TestPrStarterWiring:
    """A pull request records by default. The starter passes the capture on
    without asking for a label."""

    def test_the_suite_job_waits_only_for_verify(self, pr_starter: dict) -> None:
        suite_job = next(job for name, job in pr_starter["jobs"].items() if name != "verify")
        assert suite_job["needs"] == ["verify"]

    def test_there_is_no_label_gate(self, pr_starter: dict) -> None:
        assert "labels" not in pr_starter["jobs"]

    def test_the_capture_is_on(self, pr_starter: dict) -> None:
        suite_job = next(job for name, job in pr_starter["jobs"].items() if name != "verify")
        assert suite_job["with"]["ci-observe"] is True


class TestFullInstallCallerSecrets:
    """Every caller of a capture-wired full-install workflow passes the live
    capture secret.

    A caller that omits it still runs the tests, but the capture action has
    no password and degrades to no telemetry: the run then shows "Recorded:
    No" on the entry page although pytest ran. Production Install and the
    chart packaging smoke shipped exactly that gap.
    """

    CAPTURE_WIRED = {f"./.github/workflows/e2e-{suite}-full-install.yml" for suite in SUITES}

    def calling_workflows(self) -> list[tuple[Path, dict]]:
        callers = []
        for path in sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml")):
            document = yaml.safe_load(path.read_text())
            for job in (document.get("jobs") or {}).values():
                if job.get("uses") in self.CAPTURE_WIRED:
                    callers.append((path, job))
        return callers

    def test_every_caller_passes_the_capture_secret(self) -> None:
        callers = self.calling_workflows()
        assert callers, "no caller of a capture-wired full-install workflow was found"
        for path, job in callers:
            assert job.get("secrets", {}).get("ci-observe-otlp-password") == (
                "${{ secrets.CI_OBSERVE_OTLP_PASSWORD }}"
            ), f"{path.name} does not pass the capture secret"

    @pytest.mark.parametrize(
        "name",
        [
            "e2e-vmaas-prod-install-caller.yml",
            "e2e-vmaas-staging-install-caller.yml",
            "e2e-vmaas-chart-packaging-smoke-caller.yml",
            "e2e-vmaas-ci-large-caller.yml",
        ],
    )
    def test_a_named_install_turns_capture_on_explicitly(self, name: str) -> None:
        """These are not suite rows (see the suite filter), so they do not
        inherit the suite callers' wiring. They must ask for capture."""
        document = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / name).read_text())
        job = next(job for job in document["jobs"].values() if "uses" in job)
        assert job["with"]["ci-observe"] is True


class TestSyncWorkflow:
    """The backend wiring: ci-observe-sync.yml on monitoring-central."""

    def test_runs_on_the_central_machine_and_is_manual_only(self, sync_workflow: dict) -> None:
        """The schedule is disabled: live pushes made the artifact sync
        unnecessary for new runs, and the workflow's quadlet restart would
        drop in-flight live-ingest batches. Manual dispatch stays for
        backfilling historical artifacts."""
        job = sync_workflow["jobs"]["sync"]
        assert job["runs-on"] == "monitoring-central"
        triggers = sync_workflow.get("on") or sync_workflow.get(True)
        assert "schedule" not in triggers
        assert "workflow_dispatch" in triggers
        text = SYNC_WORKFLOW_PATH.read_text()
        assert "Schedule disabled" in text, "the disabled schedule must say why"

    def test_serializes_runs_and_times_out(self, sync_workflow: dict) -> None:
        job = sync_workflow["jobs"]["sync"]
        assert job["concurrency"] == {"group": "ci-observe-sync", "cancel-in-progress": False}
        assert job["timeout-minutes"] == 30
        assert job["permissions"] == {"contents": "read"}

    def test_a_token_of_the_monitoring_app_authenticates_gh(self, sync_workflow: dict) -> None:
        steps = sync_steps(sync_workflow)
        for step_id in ("sync_osac", "sync_osac_test_infra"):
            assert step_by_id(steps, step_id)["env"]["GH_TOKEN"] == "${{ steps.app_token.outputs.token }}"

    @pytest.mark.parametrize("helper_succeeds", [True, False])
    def test_the_token_step_publishes_a_masked_token_or_fails(
        self, sync_workflow: dict, tmp_path: Path, helper_succeeds: bool
    ) -> None:
        """The step's own script, with the credential helper stood in for."""
        secrets = tmp_path / "home" / ".monitoring-server" / "secrets"
        secrets.mkdir(parents=True)
        (secrets / "github-app-id").write_bytes(b"123\r\n")  # whitespace is stripped, as the setup does
        helper = tmp_path / "monitoring" / "scripts" / "github_credentials.py"
        helper.parent.mkdir(parents=True)
        helper.write_text(
            "import os, sys\n"
            "assert os.environ['MONITORING_APP_ID'] == '123'\n"
            "assert os.environ['MONITORING_APP_KEY_FILE'].endswith('/secrets/github-app.pem')\n"
            + ("print('app-token')\n" if helper_succeeds else "sys.exit(1)\n")
        )
        output = tmp_path / "output"
        output.touch()
        result = subprocess.run(
            ["bash", "-c", step_by_id(sync_steps(sync_workflow), "app_token")["run"]],
            cwd=tmp_path,
            env={"PATH": os.environ["PATH"], "HOME": str(tmp_path / "home"), "GITHUB_OUTPUT": str(output)},
            capture_output=True,
            text=True,
        )
        if helper_succeeds:
            assert result.returncode == 0, result.stderr
            assert output.read_text() == "token=app-token\n"
            assert "::add-mask::app-token" in result.stdout
        else:
            assert result.returncode != 0
            assert "::error::" in result.stdout
            assert output.read_text() == ""

    def test_the_backend_uses_a_persistent_state_dir_and_a_quadlet(self, sync_workflow: dict) -> None:
        steps = sync_steps(sync_workflow)
        assert "${HOME}/monitoring/ci-observe" in step_by_id(steps, "prepare")["run"]
        up = step_by_id(steps, "up")["run"]
        assert 'python3 monitoring/scripts/ci-observe.py --state-dir "${CI_OBSERVE_STATE_DIR}" up --quadlet' in up
        # An ad-hoc container would lose its port forwarding when the runner
        # reaps the job's process group; the backend must be a systemd quadlet.
        assert "--ui-port" not in up

    def test_the_quadlet_ports_match_the_provisioned_datasources(self, sync_workflow: dict) -> None:
        """The rendered quadlet publishes the ports the Grafana datasources point at."""
        rendered = ci_observe.render_quadlet(Path("/home/github-runner/monitoring/ci-observe"))
        datasources = yaml.safe_load((REPO_ROOT / "monitoring" / "config" / "grafana" / "datasources.yml").read_text())
        by_uid = {ds["uid"]: ds for ds in datasources["datasources"]}
        for uid, attr in (("ci-observe-logs", "loki"), ("ci-observe-metrics", "metrics")):
            port = ci_observe.QUADLET_PORTS[attr]
            assert by_uid[uid]["url"] == f"http://127.0.0.1:{port}", uid
            assert f"PublishPort=127.0.0.1:{port}:" in rendered, uid
        # Since the 2026-11-01 cutover, new traces go to the separate Tempo
        # 2.10 container, not the LGTM bundle: the traces datasource points
        # at its 3210 API port, published by the tempo210 quadlet, and the
        # LGTM bundle's Tempo port 3200 serves the read-only archive
        # datasource for traces ingested before the cutover.
        assert by_uid["ci-observe-traces"]["url"] == "http://127.0.0.1:3210"
        assert by_uid["ci-observe-traces-archive"]["url"] == f"http://127.0.0.1:{ci_observe.QUADLET_PORTS['tempo']}"
        assert f"PublishPort=127.0.0.1:{ci_observe.QUADLET_PORTS['tempo']}:" in rendered
        tempo210_quadlet = (REPO_ROOT / "monitoring" / "quadlet" / "ci-observe-tempo210.container").read_text()
        assert "PublishPort=127.0.0.1:3210:3210" in tempo210_quadlet
        assert "PublishPort=127.0.0.1:14418:4418" in tempo210_quadlet
        # The stack record's ports are the quadlet's, so the import path and
        # the Grafana URL never drift apart.
        assert ci_observe.QUADLET_PORTS["otlp"] == 4318
        assert ci_observe.QUADLET_PORTS["ui"] == 3300

    def test_both_osac_repositories_are_synced(self, sync_workflow: dict) -> None:
        steps = sync_steps(sync_workflow)
        assert "sync --repository osac-project/osac --since 24h" in step_by_id(steps, "sync_osac")["run"]
        assert (
            "sync --repository osac-project/osac-test-infra --since 24h"
            in step_by_id(steps, "sync_osac_test_infra")["run"]
        )
        # Both syncs and the prune run against the same state dir as up.
        for step_id in ("sync_osac", "sync_osac_test_infra"):
            assert '"${CI_OBSERVE_STATE_DIR}"' in step_by_id(steps, step_id)["run"]

    def test_prunes_cached_data_older_than_14_days(self, sync_workflow: dict) -> None:
        prune = step_by_id(sync_steps(sync_workflow), "prune")
        assert prune["if"] == "always()"
        assert "-mtime +14" in prune["run"]
        assert "captures" in prune["run"]
        assert "artifacts" in prune["run"]

    def test_posts_each_repository_report_to_the_job_summary(self, sync_workflow: dict) -> None:
        summary = step_by_id(sync_steps(sync_workflow), "summary")
        assert summary["if"] == "always()"
        assert "$GITHUB_STEP_SUMMARY" in summary["run"]
        assert "osac-project/${repo}" in summary["run"]


class TestBackendWorkflow:
    """ci-observe-backend.yml: the backend's deploy path, left open when the
    sync workflow's schedule was disabled. Exactly the sync workflow's
    `up --quadlet` step, on the central machine, and nothing else."""

    def test_triggers_on_config_changes_and_manual_dispatch_only(self, backend_workflow: dict) -> None:
        """Never a schedule: a backend restart drops in-flight live-ingest
        batches (the same reason the sync schedule was disabled). No
        pull_request trigger either, so it never shows in a PR's checks."""
        triggers = backend_workflow.get("on") or backend_workflow.get(True)
        assert set(triggers) == {"push", "workflow_dispatch"}
        assert triggers["push"]["branches"] == ["main"]
        assert triggers["push"]["paths"] == ["monitoring/config/ci-observe/**"]
        text = BACKEND_WORKFLOW_PATH.read_text()
        assert "NO schedule" in text, "the missing schedule must say why"

    def test_single_job_on_the_central_machine(self, backend_workflow: dict) -> None:
        assert set(backend_workflow["jobs"]) == {"backend"}
        job = backend_workflow["jobs"]["backend"]
        assert job["runs-on"] == "monitoring-central"
        assert job["permissions"] == {"contents": "read"}
        assert job["concurrency"] == {"group": "ci-observe-backend", "cancel-in-progress": False}
        assert job["timeout-minutes"] == 15
        # A dispatch from any branch but main must not touch the machine.
        assert "github.event_name == 'push'" in job["if"]
        assert "github.ref == 'refs/heads/main'" in job["if"]

    def test_does_up_quadlet_and_nothing_else(self, backend_workflow: dict) -> None:
        steps = backend_workflow["jobs"]["backend"]["steps"]
        ids = [step.get("id") for step in steps]
        assert ids == ["checkout", "prepare", "up"]
        up = step_by_id(steps, "up")["run"]
        assert 'python3 monitoring/scripts/ci-observe.py --state-dir "${CI_OBSERVE_STATE_DIR}" up --quadlet' in up
        assert "unset CONTAINERS_STORAGE_CONF" in up
        # The sync workflow's other work must not be here.
        for absent in ("sync --repository", "prune", "-mtime", "GITHUB_STEP_SUMMARY"):
            assert absent not in up, absent


class TestIngestVhost:
    """The Caddy vhost that terminates the runner fleet's live OTLP push
    (2026-11-01 incident: it existed only live on the machine, a deploy
    wiped it, and 30 runs pushed into a dead endpoint). The vhost lives in
    the repo; the credential never does."""

    def test_vhost_is_committed_with_a_placeholder_hash(self) -> None:
        text = CADDYFILE_PATH.read_text()
        assert "https://osac-ci-1.redhat.com:4319 {" in text
        assert "tls internal" in text
        # The vhost proxies to the host otelcol-router service, not directly
        # to a backend container (see TestOtelcolRouter below).
        assert "reverse_proxy 127.0.0.1:14318" in text
        # The basic_auth user line carries the render-time placeholder, and
        # it is the only occurrence of the token in the file.
        assert "\t\tci-observe CI_OBSERVE_OTLP_HASH\n" in text
        assert text.count("CI_OBSERVE_OTLP_HASH") == 1
        # Rotation is documented on the vhost itself.
        assert "caddy hash-password" in text
        assert "CI_OBSERVE_OTLP_PASSWORD" in text

    def test_the_deploy_renders_the_hash_and_never_clobbers_the_live_one(self) -> None:
        """monitoring-setup.sh's deploy_caddyfile: env var or machine-local
        secret file, falling back to the hash already deployed live; with
        no hash at all the deployed file stays untouched (deploying the
        placeholder would break Caddy's config load)."""
        script = MONITORING_SETUP_PATH.read_text()
        assert "deploy_caddyfile()" in script
        # The three hash sources.
        assert "CI_OBSERVE_OTLP_HASH:-" in script
        assert "secrets/ci-observe-otlp-hash" in script
        assert "'$1 == \"ci-observe\" { print $2; exit }'" in script
        # The placeholder is validated as a bcrypt hash before rendering.
        assert "bcrypt" in script
        # Both deploy paths go through the renderer, never a plain cp.
        assert 'cp "${MONITORING_REPO_DIR}/config/caddy/Caddyfile"' not in script
        assert script.count("deploy_caddyfile") >= 3, "definition plus both deploy sites (central + update-central)"

    def test_haproxy_route_is_documented_as_system_config(self) -> None:
        readme = (REPO_ROOT / "monitoring" / "README.md").read_text()
        assert "otlp-ci-observe" in readme
        assert "127.0.0.1:4319" in readme
        assert "req.ssl_sni -i osac-ci-1.redhat.com" in readme
        # The README must say this route is NOT deployed by the repo.
        assert "NOT deployed by this repo" in readme


class TestOtelcolRouter:
    """The host OTLP signal router behind the :4319 vhost, and the Tempo
    2.10 traces backend it feeds (both added live on 2026-11-01 and
    committed here so a deploy-monitoring run cannot revert them). The
    router is a root-managed system service, like the HAProxy route; the
    Tempo 2.10 container is a user quadlet, like the rest of the central
    stack."""

    def test_router_config_splits_the_signals_on_loopback(self) -> None:
        config = yaml.safe_load(ROUTER_CONFIG_PATH.read_text())
        receiver = config["receivers"]["otlp"]["protocols"]["http"]["endpoint"]
        assert receiver == "127.0.0.1:14318", "Caddy proxies the :4319 vhost here"
        exporters = config["exporters"]
        # Traces -> Tempo 2.10 (14418); logs + metrics -> the LGTM bundle (4318).
        assert exporters["otlphttp/tempo210"]["endpoint"] == "http://127.0.0.1:14418"
        # One push must stay under the ingester limit. The default 8192
        # exceeded 16 MiB and blocked the whole ingest path.
        batch = config["processors"]["batch"]
        assert batch["send_batch_size"] == 1024
        assert batch["send_batch_max_size"] == 2048
        assert batch["send_batch_size"] <= batch["send_batch_max_size"]
        assert exporters["otlphttp/lgtm"]["endpoint"] == "http://127.0.0.1:4318"
        pipelines = config["service"]["pipelines"]
        assert pipelines["traces"]["exporters"] == ["otlphttp/tempo210"]
        assert pipelines["logs"]["exporters"] == ["otlphttp/lgtm"]
        assert pipelines["metrics"]["exporters"] == ["otlphttp/lgtm"]
        # Retries must be on: a central deploy must not drop in-flight
        # batches (the same contract as the gateway's live exporter).
        for exporter in exporters.values():
            assert exporter["retry_on_failure"]["enabled"] is True

    def test_router_self_metrics_are_scraped_by_central_prometheus(self) -> None:
        config = yaml.safe_load(ROUTER_CONFIG_PATH.read_text())
        readers = config["service"]["telemetry"]["metrics"]["readers"]
        prometheus = readers[0]["pull"]["exporter"]["prometheus"]
        assert prometheus["host"] == "127.0.0.1"
        assert prometheus["port"] == 18888
        prometheus_config = yaml.safe_load((REPO_ROOT / "monitoring" / "config" / "prometheus.yml").read_text())
        jobs = {job["job_name"]: job for job in prometheus_config["scrape_configs"]}
        targets = jobs["otelcol-router"]["static_configs"][0]["targets"]
        assert targets == ["127.0.0.1:18888"]

    def test_router_service_is_a_hardened_system_unit(self) -> None:
        text = ROUTER_SERVICE_PATH.read_text()
        assert "ExecStart=/usr/local/bin/otelcol-contrib --config=/etc/otelcol-router/config.yaml" in text
        assert "User=otelcol-router" in text
        # The router needs no privileges; the hardening lines must stay.
        for hardening in ("NoNewPrivileges=true", "ProtectSystem=strict", "ProtectHome=true"):
            assert hardening in text, hardening

    def test_router_deploy_script_extracts_the_pinned_binary(self) -> None:
        """deploy-otelcol-router.sh installs the binary, config and unit
        from this repo as root -- the router's only deploy path."""
        script = ROUTER_DEPLOY_SCRIPT_PATH.read_text()
        # The same digest ci-observe.py pins (COLLECTOR_IMAGE).
        assert "340c9ca6a36617084c6661bdc4f0fe92b7cda5a805d61673ec8db375fddc522b" in script
        assert "podman cp" in script
        assert "/usr/local/bin/otelcol-contrib" in script
        assert "useradd --system" in script

    def test_tempo210_quadlet_publishes_the_router_and_grafana_ports(self) -> None:
        text = TEMPO210_QUADLET_PATH.read_text()
        assert "Image=docker.io/grafana/tempo:2.10.10" in text
        # 3210 is the API port the ci-observe-traces datasource points at;
        # 14418 is the OTLP receiver the router exports to.
        assert "PublishPort=127.0.0.1:3210:3210" in text
        assert "PublishPort=127.0.0.1:14418:4418" in text
        assert "Volume=ci-observe-tempo210-data:/data" in text
        # The config is the repo's, deployed into the ci-observe state dir.
        assert "Volume=%h/monitoring/ci-observe/config/tempo210/tempo.yaml:/etc/tempo.yaml:ro,Z" in text

    def test_monitoring_setup_deploys_the_tempo210_unit_and_config(self) -> None:
        """The tempo210 quadlet rides the normal central deploy paths
        (--central and --update-central); without this, a deploy-monitoring
        run leaves the live quadlet stale and a fresh machine without it."""
        script = MONITORING_SETUP_PATH.read_text()
        assert "ci-observe-tempo210.container" in script
        assert "ci-observe-tempo210.service" in script
        assert "deploy_tempo210_config()" in script
        # Both deploy modes install the unit and the config.
        assert script.count("deploy_tempo210_config") >= 3, "definition plus both deploy sites"
        # The config the quadlet mounts is the repo's file.
        assert "config/ci-observe/tempo210/tempo.yaml" in script

    def test_tempo210_config_serves_search_and_keeps_30_days(self) -> None:
        config = yaml.safe_load(TEMPO210_CONFIG_PATH.read_text())
        assert config["server"]["http_listen_port"] == 3210
        # The 16 MiB default rejected full-install trace batches, which
        # backed up the router and the gateway and lost the pytest spans.
        assert config["server"]["grpc_server_max_recv_msg_size"] == 67108864
        assert config["storage"]["trace"]["backend"] == "local"
        # 720h retention: matches the 30-day window the CI Observe
        # dashboard's default time range assumes.
        assert config["compactor"]["compaction"]["block_retention"] == "720h"


class TestCiObserveDatasources:
    """The Grafana datasources point at the ports the backend publishes."""

    def test_the_datasources_match_the_backend_ports(self, datasources: dict) -> None:
        entries = {ds["uid"]: ds for ds in datasources["datasources"]}
        for uid, ds_type, attr in (
            ("ci-observe-logs", "loki", "loki"),
            ("ci-observe-metrics", "prometheus", "metrics"),
        ):
            entry = entries[uid]
            assert entry["type"] == ds_type
            assert entry["url"] == f"http://127.0.0.1:{ci_observe.QUADLET_PORTS[attr]}"
            assert entry["editable"] is False
        # Traces are split since the 2026-11-01 cutover: Tempo 2.10 (API
        # 3210, its own container) serves new traces; the LGTM bundle's
        # Tempo 3.1.1 keeps port 3200 as the read-only archive for traces
        # ingested before the cutover.
        assert entries["ci-observe-traces"]["type"] == "tempo"
        assert entries["ci-observe-traces"]["url"] == "http://127.0.0.1:3210"
        assert entries["ci-observe-traces"]["editable"] is False
        assert entries["ci-observe-traces-archive"]["type"] == "tempo"
        assert entries["ci-observe-traces-archive"]["url"] == f"http://127.0.0.1:{ci_observe.QUADLET_PORTS['tempo']}"
        assert entries["ci-observe-traces-archive"]["editable"] is False
        assert entries["ci-observe-metrics"]["jsonData"]["timeInterval"] == "60s"

    def test_existing_datasources_are_unchanged(self, datasources: dict) -> None:
        entries = {ds["uid"]: ds for ds in datasources["datasources"]}
        assert entries["prometheus"]["url"] == "http://127.0.0.1:9091"
        assert entries["prometheus"]["isDefault"] is True
        assert entries["workflow-api"]["type"] == "yesoreyeram-infinity-datasource"
