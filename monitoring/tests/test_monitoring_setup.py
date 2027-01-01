"""The provisioning behavior of monitoring-setup.sh.

Two behaviors are pinned here because both have broken silently before:

- Quadlet-generated services cannot be enabled -- systemd refuses
  ("transient or generated"); their boot activation is the generator's
  WantedBy symlink. The enable loop used to exit 1 on the first generated
  unit of a healthy host and never enabled the plain units after it.
- --update-central used to exit 0 at "Central update complete." before the
  script's final otelcol-router check, so a deployed Caddyfile proxying
  OTLP to a dead upstream read as a green job.
"""

from __future__ import annotations

import ast
import fcntl
import os
import re
import shlex
import shutil
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

MONITORING = Path(__file__).resolve().parents[1]
SCRIPT = MONITORING / "scripts" / "monitoring-setup.sh"


def update_central_block() -> str:
    setup = SCRIPT.read_text()
    return setup.split('if [[ "${MODE}" == "update-central" ]]', 1)[1].split(
        'if [[ "${MODE}" == "update-agent" ]]', 1
    )[0]


def run_update_central(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    env = {
        key: value for key, value in os.environ.items()
        if key != "SLACK_WEBHOOK_URL"
    }
    env.update(HOME=str(home), MONITORING_REPO_DIR=str(MONITORING))
    return subprocess.run(
        [str(SCRIPT), "--update-central"],
        env=env,
        capture_output=True,
        text=True,
    )


def podman_available():
    return shutil.which("podman") is not None


def prepare_alertmanager_dir(tmp_path):
    """Run the setup's own storage function on a test directory."""
    target = tmp_path / "alertmanager"
    target.mkdir()
    function = re.search(
        r"(?ms)^prepare_alertmanager_storage\(\) \{.*?^\}", SCRIPT.read_text()
    )
    assert function, "prepare_alertmanager_storage must stay a top-level function"
    result = subprocess.run(
        ["bash", "-c", function.group(0)
         + f"\nprepare_alertmanager_storage {shlex.quote(str(target))}"],
        env=os.environ.copy(),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return target


def owner(path):
    """The uid as rootless podman sees it inside its user namespace."""
    result = subprocess.run(
        ["podman", "unshare", "stat", "-c", "%u", str(path)],
        check=True,
        capture_output=True,
        text=True,
    )
    return int(result.stdout.strip())


def group(path):
    result = subprocess.run(
        ["podman", "unshare", "stat", "-c", "%g", str(path)],
        check=True,
        capture_output=True,
        text=True,
    )
    return int(result.stdout.strip())


def test_missing_slack_webhook_fails_the_update(tmp_path, monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    result = run_update_central(tmp_path)
    assert result.returncode != 0
    assert "SLACK_WEBHOOK_URL" in result.stderr


def test_alertmanager_data_is_writable_by_the_container_user(tmp_path):
    if not podman_available():
        pytest.skip("podman is not available")
    directory = prepare_alertmanager_dir(tmp_path)
    assert owner(directory) == 65534
    assert group(directory) == 65534


def test_the_enable_loop_skips_quadlet_generated_units_and_fails_on_real_ones(tmp_path):
    """enable_units runs against a fake systemctl: the generated units are
    skipped (their boot activation is the generator's), the plain ones are
    enabled, and a plain unit that cannot be enabled fails the setup."""
    function = re.search(r"(?ms)^enable_units\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "enable_units must stay a top-level function of monitoring-setup.sh"

    calls = tmp_path / "calls"
    systemctl = tmp_path / "systemctl"
    systemctl.write_text(
        "#!/usr/bin/env bash\n"
        'if [[ "${2}" == "is-enabled" ]]; then\n'
        "    case \"${3}\" in\n"
        "        node-exporter.service|prometheus.service) echo generated; exit 0 ;;\n"
        "        *) echo disabled; exit 1 ;;\n"
        "    esac\n"
        "fi\n"
        'if [[ "${2}" == "enable" ]]; then\n'
        '    echo "enable ${3}" >> ' + shlex.quote(str(calls)) + "\n"
        '    [[ "${3}" == "bad.timer" ]] && exit 1\n'
        "    exit 0\n"
        "fi\n"
        "exit 0\n"
    )
    systemctl.chmod(0o755)
    probe = function.group(0) + '\nenable_units "$@"\n'

    def run(*units):
        return subprocess.run(
            ["bash", "-c", probe, "probe", *units],
            capture_output=True,
            text=True,
            env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"},
        )

    # A generated unit is not an enable call; the plain ones after it still
    # are -- the loop must not stop or fail before reaching them.
    result = run("node-exporter.service", "service-health-textfile.timer")
    assert result.returncode == 0, result.stderr
    assert calls.read_text().splitlines() == ["enable service-health-textfile.timer"]

    # A plain unit that cannot be enabled fails the setup and names it.
    result = run("node-exporter.service", "bad.timer")
    assert result.returncode == 1
    assert "bad.timer" in result.stderr
    assert "will not come back" in result.stderr


def test_update_central_exits_nonzero_over_a_dead_otelcol_router():
    """The unhealthy-router guard must run inside --update-central, before
    its own exit 0: the mode never reaches the script's final check, and a
    deployed Caddyfile proxying OTLP to a dead upstream must not read as a
    green update."""
    block = update_central_block()

    complete = block.index('info "Central update complete."')
    guard = block.index("OTEL_ROUTER_UNHEALTHY", complete)
    exit_zero = block.index("exit 0", guard)
    assert "exit 1" in block[guard:exit_zero], "the guard must fail the update, not warn"
    assert "deployed Caddyfile" in block[guard:exit_zero], "the error says what is wrong"


# -- every piece the units need reaches the host, in both central modes ------------------------

QUADLETS = MONITORING / "quadlet"
TIMERS = MONITORING / "systemd"


def full_install_block() -> str:
    """The script after the update modes: the first --central install."""
    rest = SCRIPT.read_text().split('if [[ "${MODE}" == "update-agent" ]]', 1)[1]
    return rest.split("\n    exit 0\nfi\n", 1)[1]


def bash_array(text: str, name: str) -> list[str]:
    match = re.search(rf"(?ms)^{name}=\((.*?)^\)", text)
    assert match, f"{name} is not an array of monitoring-setup.sh"
    return re.findall(r'"([^"]+)"', match.group(1))


def mounted_scripts(quadlet: Path) -> list[str]:
    return re.findall(r"^Volume=%h/\.monitoring-server/scripts/([^:]+):", quadlet.read_text(), re.M)


def test_every_script_a_container_mounts_is_copied_by_both_central_modes():
    """podman refuses a missing bind-mount source: a script a quadlet mounts
    but an install does not copy is a container that does not start (a first
    install lacked ci_observe_logs.py, so it had no exporter)."""
    setup = SCRIPT.read_text()
    copied = set(bash_array(setup, "CENTRAL_SCRIPTS"))
    update, full = update_central_block(), full_install_block()
    for quadlet in sorted(QUADLETS.glob("*.container")):
        for script in mounted_scripts(quadlet):
            assert script in copied, f"CENTRAL_SCRIPTS does not copy {script} ({quadlet.name} mounts it)"
    assert "install_central_scripts" in update, "--update-central does not install the scripts"
    assert "install_central_scripts" in full, "--central does not install the scripts"


def test_both_central_modes_install_the_same_containers():
    update = update_central_block()
    full = full_install_block()
    for block, name in ((update, "--update-central"), (full, "--central")):
        assert '"${COMMON_UNITS[@]}"' in block or "install_quadlets" in block, (
            f"{name} does not install the common quadlets"
        )
        assert '"${CENTRAL_UNITS[@]}"' in block or "install_quadlets" in block, (
            f"{name} does not install the central quadlets"
        )
    setup = SCRIPT.read_text()
    installed = set(bash_array(setup, "CENTRAL_UNITS")) | set(bash_array(setup, "COMMON_UNITS"))
    assert "ci-observe-mcp.container" in installed


def test_every_ci_observe_timer_runs_after_both_central_modes():
    """A timer copied but never enabled never runs, and nothing says so."""
    setup = SCRIPT.read_text()
    timers = set(bash_array(setup, "CI_OBSERVE_TIMERS"))
    for timer in sorted(path.name for path in TIMERS.glob("ci-observe-*.timer")):
        assert timer in timers, f"{timer} is not in CI_OBSERVE_TIMERS"
    update = update_central_block()
    assert "enable_ci_observe_timers --now" in update, "--update-central does not enable the timers"
    assert "install_systemd_units" in update, "--update-central does not install the units"
    assert "install_systemd_units" in full_install_block(), "--central does not install the units"
    assert "${CI_OBSERVE_TIMERS[@]}" in bash_array(setup, "CENTRAL_SERVICES")


def test_both_central_modes_install_the_coverage_services_and_timers():
    setup = SCRIPT.read_text()
    timers = set(bash_array(setup, "CI_OBSERVE_TIMERS"))
    for timer in ("ci-observe-coverage", "ci-observe-recover", "ci-observe-coverage-audit"):
        assert f"{timer}.timer" in timers
        assert f"{timer}.service" in bash_array(setup, "CENTRAL_SYSTEMD_UNITS")
    for block, name in (
        (update_central_block(), "--update-central"),
        (full_install_block(), "--central"),
    ):
        assert "install_systemd_units" in block, f"{name} does not install the coverage units"


def test_update_stops_rollups_before_the_exporter_and_starts_coverage_after():
    update = update_central_block()
    restart = update.index('systemctl --user restart "${svc}"')
    for unit in (
        "ci-observe-trends.service",
        "ci-observe-logs.service",
        "ci-observe-spans.service",
        "ci-observe-prs.service",
        "ci-observe-prs-catchup.service",
    ):
        assert unit in update[:restart], f"{unit} is not stopped before the restart"
    assert (
        "systemctl --user start ci-observe-coverage.service" in update[restart:]
    ), "coverage catch-up waits for the next timer"


def test_the_alert_recorder_is_deployed_like_the_rollups():
    """The alert episode recorder runs inside the exporter container (the
    /data volume where trends.db lives, the host loopback to reach
    Prometheus), so its script and both its units must be installed by
    each central mode -- and its service must exec the mounted script the
    way the spans and logs rollups do, at the minute cadence a 10-20
    minute alert episode needs to be sampled more than once."""
    service = (TIMERS / "ci-observe-alerts.service").read_text()
    timer = (TIMERS / "ci-observe-alerts.timer").read_text()
    assert "ExecStart=/usr/bin/podman exec workflow-exporter python3 /app/ci_observe_alerts.py" in service
    assert "After=workflow-exporter.service" in service
    assert "OnUnitActiveSec=60s" in timer
    for block, name in ((update_central_block(), "--update-central"), (full_install_block(), "--central")):
        assert "install_central_scripts" in block, name
        assert "install_systemd_units" in block, name
    setup = SCRIPT.read_text()
    assert "ci_observe_alerts.py" in bash_array(setup, "CENTRAL_SCRIPTS")
    timers = bash_array(setup, "CI_OBSERVE_TIMERS")
    assert "ci-observe-alerts.timer" in timers
    assert "ci-observe-alerts.service" in bash_array(setup, "CENTRAL_SYSTEMD_UNITS")


def test_every_local_module_a_mounted_script_imports_is_mounted_too():
    """A script that imports a sibling module needs that module in the same
    container: the MCP container mounted ci_observe_mcp.py but not the
    ci_observe_phases.py it imports, so it crash-looped on the first start."""
    scripts = MONITORING / "scripts"
    local = {path.stem for path in scripts.glob("*.py")}

    def local_imports(script: str) -> set[str]:
        found = set()
        for node in ast.walk(ast.parse((scripts / script).read_text())):
            if isinstance(node, ast.Import):
                found |= {alias.name.split(".")[0] for alias in node.names}
            elif isinstance(node, ast.ImportFrom) and node.module and node.level == 0:
                found.add(node.module.split(".")[0])
        return found & local

    for quadlet in sorted(QUADLETS.glob("*.container")):
        mounted = set(mounted_scripts(quadlet))
        for script in sorted(mounted):
            missing = {f"{module}.py" for module in local_imports(script)} - mounted
            assert not missing, f"{quadlet.name} mounts {script} but not {sorted(missing)}, which it imports"


def test_a_script_mounted_by_two_containers_uses_the_shared_selinux_label():
    """Z gives a file the private category of the last container to start, so
    a second container that mounts the same file with Z locks the first one
    out where SELinux enforces. A shared script needs the shared label z."""
    labels: dict[str, dict[str, str]] = {}
    for quadlet in sorted(QUADLETS.glob("*.container")):
        for script, options in re.findall(
            r"^Volume=%h/\.monitoring-server/scripts/([^:]+):[^:]+:(\S+)$", quadlet.read_text(), re.M
        ):
            labels.setdefault(script, {})[quadlet.name] = options
    for script, mounts in labels.items():
        if len(mounts) > 1:
            private = [name for name, options in mounts.items() if "Z" in options.split(",")]
            assert not private, f"{script} is mounted by {sorted(mounts)}; {private} label it with Z, use z"


def test_every_container_of_the_exporter_image_runs_its_own_program():
    """The image's default command is the workflow exporter: a second
    container without Exec= ran a second exporter (the MCP container did)."""
    for quadlet in sorted(QUADLETS.glob("*.container")):
        text = quadlet.read_text()
        if "Image=localhost/osac-workflow-exporter" not in text or "ContainerName=workflow-exporter\n" in text:
            continue
        program = re.search(r"^Exec=/app/(\S+)", text, re.M)
        assert program, f"{quadlet.name} runs the image's default program, the exporter"
        assert program.group(1) in mounted_scripts(quadlet), f"{quadlet.name} runs a script it does not mount"


def test_the_mcp_container_receives_only_its_own_keys():
    """The one container the VPN reaches without the fleet's basic auth gets
    its MCP_* keys from the .env, not the whole file with PRIVATE_GITHUB_TOKEN."""
    import importlib.util
    import sys

    spec = importlib.util.spec_from_file_location("ci_observe_mcp_for_setup",
                                                  MONITORING / "scripts" / "ci_observe_mcp.py")
    mcp = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mcp  # its dataclasses resolve their annotations through it
    spec.loader.exec_module(mcp)
    text = (QUADLETS / "ci-observe-mcp.container").read_text()
    container = text.split("\n[Container]\n", 1)[1].split("\n[Service]\n", 1)[0]
    service = text.split("\n[Service]\n", 1)[1]
    assert "EnvironmentFile=" not in container
    assert "EnvironmentFile=%h/.monitoring-server/.env" in service
    passed = set(re.findall(r"--env (\w+)", container))
    assert set(mcp.Config.REQUIRED) <= passed
    assert "PRIVATE_GITHUB_TOKEN" not in passed


def test_the_mcp_check_warns_for_a_missing_or_empty_key_and_the_setup_goes_on(tmp_path):
    """start_mcp_if_configured runs under the script's own set -euo pipefail.
    On 2026-11-22 its grep for an absent key failed the pipeline and ended
    the whole setup there, silently, before the ci-observe timers were
    enabled. A missing key, an empty one, a quoted empty one and no .env at
    all warn and go on; the last assignment wins, as systemd reads it."""
    function = re.search(r"(?ms)^start_mcp_if_configured\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "start_mcp_if_configured must stay a top-level function of monitoring-setup.sh"
    assert "set -euo pipefail" in SCRIPT.read_text()
    systemctl = tmp_path / "systemctl"
    systemctl.write_text('#!/usr/bin/env bash\necho "systemctl $*"\n')
    systemctl.chmod(0o755)
    keys = ("MCP_GITHUB_CLIENT_ID", "MCP_GITHUB_CLIENT_SECRET", "MCP_GRAFANA_URL", "MCP_GRAFANA_SERVICE_TOKEN",
            "MCP_EXTERNAL_URL")
    base = "".join(f"{key}=v\n" for key in keys)
    cases = {
        "complete": (base + "MCP_SESSION_SECRET=s\n", True),
        "missing": (base, False),
        "empty": (base + "MCP_SESSION_SECRET=\n", False),
        "double-quoted empty": (base + 'MCP_SESSION_SECRET=""\n', False),
        "single-quoted empty": (base + "MCP_SESSION_SECRET=''\n", False),
        "emptied by a later line": (base + "MCP_SESSION_SECRET=s\nMCP_SESSION_SECRET=\n", False),
        "set by a later line": (base + "MCP_SESSION_SECRET=\nMCP_SESSION_SECRET=s\n", True),
        "no .env": (None, False),
    }
    for name, (env, starts) in cases.items():
        home = tmp_path / name.replace(" ", "-")
        home.mkdir()
        if env is not None:
            (home / ".env").write_text(env)
        probe = ("set -euo pipefail\n" + function.group(0)
                 + f"\nMONITORING_HOME={shlex.quote(str(home))}\nstart_mcp_if_configured\necho the-setup-goes-on\n")
        result = subprocess.run(["bash", "-c", probe], capture_output=True, text=True,
                                env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"})
        assert result.returncode == 0, (name, result.stderr)
        assert "the-setup-goes-on" in result.stdout, name
        assert ("systemctl --user restart ci-observe-mcp.service" in result.stdout) is starts, name
        assert ("is NOT started" in result.stderr) is (not starts), name


def caddy_site(address: str) -> str:
    caddyfile = (MONITORING / "config" / "caddy" / "Caddyfile").read_text()
    return caddyfile.split(f"\n{address} {{\n", 1)[1].split("\n}\n", 1)[0]


def test_the_internet_facing_vhost_never_reaches_the_mcp_server():
    """HAProxy's :443 route ends at this vhost, so anything it proxies to the
    MCP server (:9105) is on the internet. Only the loopback listener the VPN
    relay tunnels may serve it."""
    public = caddy_site("https://osac-ci-1.redhat.com:4319")
    assert "127.0.0.1:9105" not in public
    assert re.search(r"handle @mcp \{\n\t\trespond 404\n", public)

    relay = caddy_site("https://osac-ci.redhat.com:9445")
    assert "\tbind 127.0.0.1\n" in relay
    assert "reverse_proxy 127.0.0.1:9105" in relay


def make_pair(directory: Path) -> tuple[str, str]:
    directory.mkdir()
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=relay",
         "-keyout", str(directory / "key"), "-out", str(directory / "crt")],
        check=True, capture_output=True,
    )
    return (directory / "crt").read_text(), (directory / "key").read_text()


def test_only_a_usable_relay_certificate_pair_is_installed(tmp_path):
    """deploy_caddyfile ships a Caddyfile that loads this pair, and Caddy
    refuses the whole config when it cannot: anything unusable must fail the
    function so the deployed Caddyfile stays in place."""
    function = re.search(r"(?ms)^install_relay_certificate\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "install_relay_certificate must stay a top-level function"

    def run():
        return subprocess.run(
            ["bash", "-c", function.group(0) + "\ninstall_relay_certificate\n"],
            env={**os.environ, "MONITORING_HOME": str(tmp_path)},
        ).returncode

    crt, key = make_pair(tmp_path / "first")
    _, other_key = make_pair(tmp_path / "second")
    certs = tmp_path / "certs"
    certs.mkdir()
    installed = tmp_path / "data" / "caddy" / "relay-tls"

    (certs / "grafana.crt").write_text(crt)
    assert run() != 0, "a certificate without its key"
    for bad_crt, bad_key, why in (
        (crt, other_key, "another certificate's key"),
        ("not a certificate", key, "a damaged certificate"),
        (crt, "not a key", "a damaged key"),
    ):
        (certs / "grafana.crt").write_text(bad_crt)
        (certs / "grafana.key").write_text(bad_key)
        assert run() != 0, why
        assert not installed.exists(), why

    (certs / "grafana.crt").write_text(crt)
    (certs / "grafana.key").write_text(key)
    assert run() == 0
    assert (installed / "relay.crt").read_text() == crt
    assert (installed / "relay.key").stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize(
    ("tool", "failing_argument"),
    [("install", "*relay.key"), ("mv", "*relay-tls.new")],
    ids=["copying-the-key-fails", "swapping-the-pair-in-fails"],
)
def test_a_failed_replacement_keeps_the_previous_relay_pair(tmp_path, tool, failing_argument):
    """The deployed Caddyfile already loads these files, and the deploy goes on
    to restart Caddy: a replacement that fails part-way must not leave a new
    certificate beside the old key."""
    function = re.search(r"(?ms)^install_relay_certificate\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "install_relay_certificate must stay a top-level function"
    certs = tmp_path / "certs"
    certs.mkdir()
    installed = tmp_path / "data" / "caddy" / "relay-tls"
    fake = tmp_path / "bin"
    fake.mkdir()

    def run(path=os.environ["PATH"]):
        return subprocess.run(
            ["bash", "-c", function.group(0) + "\ninstall_relay_certificate\n"],
            env={**os.environ, "MONITORING_HOME": str(tmp_path), "PATH": path},
        ).returncode

    def provision(name):
        crt, key = make_pair(tmp_path / name)
        (certs / "grafana.crt").write_text(crt)
        (certs / "grafana.key").write_text(key)
        return crt, key

    def deployed():
        return (installed / "relay.crt").read_text(), (installed / "relay.key").read_text()

    first = provision("first")
    assert run() == 0
    second = provision("second")

    # The real tool, except when an argument matches failing_argument.
    (fake / tool).write_text(
        "#!/usr/bin/env bash\n"
        f'for argument in "$@"; do [[ "${{argument}}" == {failing_argument} ]] && exit 1; done\n'
        f'exec {shutil.which(tool)} "$@"\n'
    )
    (fake / tool).chmod(0o755)

    assert run(f"{fake}:{os.environ['PATH']}") != 0
    assert deployed() == first
    assert sorted(p.name for p in installed.parent.iterdir()) == ["relay-tls"], "no staging left behind"

    assert run() == 0
    assert deployed() == second


def test_a_failed_restore_is_reported_apart_and_keeps_the_previous_pair(tmp_path):
    """With neither the new nor the previous pair in place, Caddy must not be
    restarted: the function says so with its own status and keeps the saved
    pair."""
    function = re.search(r"(?ms)^install_relay_certificate\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "install_relay_certificate must stay a top-level function"
    certs = tmp_path / "certs"
    certs.mkdir()
    installed = tmp_path / "data" / "caddy" / "relay-tls"
    saved = installed.with_name("relay-tls.old")
    fake = tmp_path / "bin"
    fake.mkdir()
    # Every move onto the live directory fails: the swap and the restore.
    (fake / "mv").write_text(
        "#!/usr/bin/env bash\n"
        '[[ "${@: -1}" == */relay-tls ]] && exit 1\n'
        f'exec {shutil.which("mv")} "$@"\n'
    )
    (fake / "mv").chmod(0o755)

    def run(path=os.environ["PATH"]):
        return subprocess.run(
            ["bash", "-c", function.group(0) + "\ninstall_relay_certificate\n"],
            env={**os.environ, "MONITORING_HOME": str(tmp_path), "PATH": path},
        ).returncode

    first = make_pair(tmp_path / "first")
    for name, content in zip(("grafana.crt", "grafana.key"), first, strict=True):
        (certs / name).write_text(content)
    assert run() == 0

    assert run(f"{fake}:{os.environ['PATH']}") == 2
    assert ((saved / "relay.crt").read_text(), (saved / "relay.key").read_text()) == first


def run_deploy_caddyfile(tmp_path, stubs: str, otlp_hash: str, path: str | None = None, script: str | None = None):
    """deploy_caddyfile as the script runs it: "set -e", a plain call, then
    the restart, which leaves a marker."""
    script = script or SCRIPT.read_text()
    functions = []
    for name in ("restore_relay_certificate", "deploy_caddyfile"):
        found = re.search(rf"(?ms)^{name}\(\) \{{.*?^\}}", script)
        assert found, f"{name} must stay a top-level function"
        functions.append(found.group(0))
    repo, home = tmp_path / "repo", tmp_path / "home"
    (repo / "config" / "caddy").mkdir(parents=True)
    (repo / "config" / "caddy" / "Caddyfile").write_text("new CI_OBSERVE_OTLP_HASH\n")
    live = home / "config" / "caddy" / "Caddyfile"
    live.parent.mkdir(parents=True)
    live.write_text("deployed\n")
    restarted = tmp_path / "restarted"
    probe = "set -euo pipefail\ninfo() { :; }\ncurl() { return 0; }\n" + stubs
    probe += "\n".join(functions) + f"\ndeploy_caddyfile\ntouch {restarted}\n"
    done = subprocess.run(
        ["bash", "-c", probe],
        env={
            **os.environ,
            "MONITORING_REPO_DIR": str(repo),
            "MONITORING_HOME": str(home),
            "CI_OBSERVE_OTLP_HASH": otlp_hash,
            "PATH": path or os.environ["PATH"],
        },
        capture_output=True,
        text=True,
    )
    assert live.read_text() == "deployed\n"
    return done, restarted.exists()


@pytest.mark.parametrize(
    ("relay_status", "succeeds"),
    [(1, True), (2, False)],
    ids=["rejected-pair-deploy-goes-on", "failed-restore-stops-the-deploy"],
)
def test_deploy_caddyfile_stops_only_when_no_relay_pair_is_left(tmp_path, relay_status, succeeds):
    # The hash format is not under test here: accept a plain placeholder so
    # that the run reaches the relay certificate step.
    accepting, replaced = re.subn(
        r'(\[\[ "\$\{hash\}" =~ )\S+( \]\])', r"\1^placeholder$\2", SCRIPT.read_text()
    )
    assert replaced == 1, "the hash format check moved"

    stub = f"install_relay_certificate() {{ return {relay_status}; }}\n"
    done, restarted = run_deploy_caddyfile(tmp_path, stub, "placeholder", script=accepting)

    assert (done.returncode == 0) is succeeds, done.stdout + done.stderr
    assert restarted is succeeds


@pytest.mark.parametrize("otlp_hash", ["", "placeholder"], ids=["no-hash", "invalid-hash"])
@pytest.mark.parametrize("restore_works", [True, False], ids=["restored", "restore-fails"])
def test_a_saved_relay_pair_is_restored_even_when_nothing_is_rendered(tmp_path, otlp_hash, restore_works):
    """Without a usable hash the Caddyfile is left alone, but Caddy is still
    restarted, so a pair saved by an earlier failed restore must be back."""
    caddy_data = tmp_path / "home" / "data" / "caddy"
    saved = caddy_data / "relay-tls.old"
    saved.mkdir(parents=True)
    (saved / "relay.crt").write_text("saved")
    path = None
    if not restore_works:
        fake = tmp_path / "bin"
        fake.mkdir()
        (fake / "mv").write_text("#!/usr/bin/env bash\nexit 1\n")
        (fake / "mv").chmod(0o755)
        path = f"{fake}:{os.environ['PATH']}"

    done, restarted = run_deploy_caddyfile(tmp_path, "", otlp_hash, path)

    assert (done.returncode == 0) is restore_works, done.stdout + done.stderr
    assert restarted is restore_works
    kept = caddy_data / ("relay-tls" if restore_works else "relay-tls.old")
    assert (kept / "relay.crt").read_text() == "saved"


def test_the_relay_pair_is_touched_by_one_run_at_a_time(tmp_path):
    """A manual setup run can overlap a CI deploy. While one holds the lock,
    another must not start recovering or replacing the pair."""
    home = tmp_path / "home"
    saved = home / "data" / "caddy" / "relay-tls.old"
    saved.mkdir(parents=True)
    (saved / "relay.crt").write_text("saved")

    with ThreadPoolExecutor(max_workers=1) as pool:
        with open(home / ".relay-tls.lock", "w") as other_run:
            fcntl.flock(other_run, fcntl.LOCK_EX)
            waiting = pool.submit(run_deploy_caddyfile, tmp_path, "", "")
            with pytest.raises(TimeoutError):
                waiting.result(timeout=1)
            assert saved.is_dir(), "recovery ran without the lock"
        done, restarted = waiting.result(timeout=30)

    assert done.returncode == 0, done.stdout + done.stderr
    assert restarted
    assert (saved.with_name("relay-tls") / "relay.crt").read_text() == "saved"


def test_the_monitoring_app_is_used_only_with_its_two_files(tmp_path):
    """With the id and a usable key, drop-ins give the collectors the app and
    take the personal token from the runner exporter, which would prefer it.
    Without them the drop-ins go away and the token is used again."""
    function = re.search(r"(?ms)^configure_monitoring_app\(\) \{.*?^\}", SCRIPT.read_text())
    assert function, "configure_monitoring_app must stay a top-level function"
    home, quadlets, fakes = tmp_path / "home", tmp_path / "quadlets", tmp_path / "bin"
    secrets = home / "secrets"
    secrets.mkdir(parents=True)
    fakes.mkdir()
    calls = tmp_path / "podman-calls"
    (fakes / "podman").write_text(f'#!/usr/bin/env bash\necho "$*" >> {calls}\n')
    (fakes / "podman").chmod(0o755)
    drop_ins = [quadlets / f"{unit}.container.d" / "github-app.conf"
                for unit in ("workflow-exporter", "org-runner-exporter")]

    def run():
        done = subprocess.run(
            ["bash", "-c", "set -euo pipefail\ninfo() { echo \"$*\"; }\n" + function.group(0)
             + "\nconfigure_monitoring_app\n"],
            env={**os.environ, "MONITORING_HOME": str(home), "QUADLET_DIR": str(quadlets),
                 "PATH": f"{fakes}:{os.environ['PATH']}"},
            capture_output=True, text=True,
        )
        assert done.returncode == 0, done.stdout + done.stderr
        return done.stdout

    assert "not configured" in run()
    assert not any(path.exists() for path in drop_ins)

    (secrets / "github-app-id").write_text("123\n")
    subprocess.run(["openssl", "genrsa", "-out", str(secrets / "github-app.pem"), "2048"], check=True,
                   capture_output=True)
    assert "123 configured" in run()
    exporter, runners = (path.read_text() for path in drop_ins)
    assert "Environment=MONITORING_APP_ID=123\n" in exporter
    assert "github-app.pem:/app/github-app.pem:ro" in exporter
    assert "Environment=PRIVATE_GITHUB_TOKEN=\n" in runners
    assert "Secret=monitoring-app-key,type=env,target=GITHUB_PRIVATE_KEY" in runners
    assert "secret create --replace monitoring-app-key" in calls.read_text()

    (secrets / "github-app.pem").write_text("not a key")
    assert "not configured" in run()
    assert not any(path.exists() for path in drop_ins)


def _deploy_steps():
    workflow = yaml.safe_load(
        (Path(__file__).resolve().parents[2] / ".github" / "workflows" / "deploy-monitoring.yml").read_text())
    return workflow["jobs"]["deploy"]["steps"]


def _deploy_step(step_id):
    (step,) = [s for s in _deploy_steps() if s.get("id") == step_id]
    return step


def _deployed_host(tmp_path, app_id, key, github_accepts=True):
    """A fake central machine after the update: the app files as given, whatever
    the setup's own configure_monitoring_app made of them, and a .env that still
    holds the personal token. GitHub is stood in for by the credential helper."""
    home, fakes = tmp_path / "home", tmp_path / "bin"
    server = home / ".monitoring-server"
    (server / "secrets").mkdir(parents=True)
    fakes.mkdir()
    if app_id is not None:
        (server / "secrets" / "github-app-id").write_bytes(app_id)
    if key == "rsa":
        subprocess.run(["openssl", "genrsa", "-out", str(server / "secrets" / "github-app.pem"), "2048"],
                       check=True, capture_output=True)
    elif key is not None:
        (server / "secrets" / "github-app.pem").write_text(key)
    (server / ".env").write_text("PRIVATE_GITHUB_TOKEN=old\nMCP_SERVICE_TOKEN=keep\n")
    for name in ("podman", "systemctl"):
        (fakes / name).write_text(f'#!/usr/bin/env bash\necho "$*" >> {tmp_path}/{name}-calls\n')
        (fakes / name).chmod(0o755)
    env = {"PATH": f"{fakes}:{os.environ['PATH']}", "HOME": str(home)}

    function = re.search(r"(?ms)^configure_monitoring_app\(\) \{.*?^\}", SCRIPT.read_text())
    subprocess.run(
        ["bash", "-c", "set -euo pipefail\ninfo() { :; }\n" + function.group(0) + "\nconfigure_monitoring_app\n"],
        env={**env, "MONITORING_HOME": str(server), "QUADLET_DIR": str(home / ".config" / "containers" / "systemd")},
        check=True, capture_output=True)

    helper = tmp_path / "monitoring" / "scripts" / "github_credentials.py"
    helper.parent.mkdir(parents=True)
    helper.write_text(
        "import os, sys\n"
        "assert os.environ['MONITORING_APP_ID'] == '123', repr(os.environ['MONITORING_APP_ID'])\n"
        "assert os.environ['MONITORING_APP_KEY_FILE'].endswith('/secrets/github-app.pem')\n"
        + ("print('app-token')\n" if github_accepts else "sys.exit(1)\n"))
    return env, server / ".env"


def _remove_the_token(tmp_path, env):
    return subprocess.run(["bash", "-c", _deploy_step("drop_pat")["run"]], cwd=tmp_path, env=env,
                          capture_output=True, text=True)


@pytest.mark.parametrize("app_id", [b"123\n", b"123\r\n"])
def test_the_deploy_removes_the_personal_token_once_the_app_works(tmp_path, app_id):
    env, dotenv = _deployed_host(tmp_path, app_id, "rsa")
    result = _remove_the_token(tmp_path, env)
    assert result.returncode == 0, result.stdout + result.stderr
    assert dotenv.read_text() == "MCP_SERVICE_TOKEN=keep\n"
    assert "app-token" not in result.stdout
    # The update started the exporter with the token; it is restarted without it.
    assert "--user restart workflow-exporter.service" in (tmp_path / "systemctl-calls").read_text()
    # A later deploy has nothing to remove and restarts nothing.
    (tmp_path / "systemctl-calls").unlink()
    assert _remove_the_token(tmp_path, env).returncode == 0
    assert not (tmp_path / "systemctl-calls").exists()


@pytest.mark.parametrize(("app_id", "key", "github_accepts"), [
    (None, None, True),
    (b"123\n", None, True),
    (None, "rsa", True),
    (b"123\n", "not a key", True),
    (b"Iv1.abc\n", "rsa", True),
    (b"123\n", "rsa", False),
], ids=["no-files", "no-key", "no-id", "invalid-key", "id-not-numeric", "github-refuses"])
def test_the_deploy_keeps_the_personal_token_and_fails_without_a_working_app(
    tmp_path, app_id, key, github_accepts
):
    env, dotenv = _deployed_host(tmp_path, app_id, key, github_accepts)
    before = dotenv.read_text()
    result = _remove_the_token(tmp_path, env)
    assert result.returncode != 0
    assert "::error::" in result.stdout
    assert dotenv.read_text() == before


def test_the_personal_token_is_removed_only_after_a_successful_update(tmp_path):
    """A failed update (podman refusing the secret, say) must leave the token:
    the removal is a later step that runs only when the earlier ones passed."""
    ids = [s.get("id") for s in _deploy_steps()]
    assert ids.index("drop_pat") == ids.index("update_central") + 1
    assert "if" not in _deploy_step("drop_pat")

    step = _deploy_step("write_env")
    server = tmp_path / ".monitoring-server"
    server.mkdir()
    (server / ".env").write_text("PRIVATE_GITHUB_TOKEN=old\n")
    env = {name: "value" for name in step["env"]}
    env.update(PATH=os.environ["PATH"], HOME=str(tmp_path))
    subprocess.run(["bash", "-c", step["run"]], env=env, check=True, capture_output=True)
    assert (server / ".env").read_text() == "PRIVATE_GITHUB_TOKEN=old\n"
