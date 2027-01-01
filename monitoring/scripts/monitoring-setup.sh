#!/usr/bin/env bash
# monitoring-setup.sh -- Deploy Prometheus + Grafana monitoring on OSAC CI runners.
#
# Modes:
#   --central   Deploy full stack (Prometheus, Grafana, Alertmanager,
#               org-runner-exporter, node_exporter, the ci-observe Tempo
#               2.10 traces backend).
#               Run on ONE designated central machine only.
#
#   --agent     Deploy exporters only (node_exporter).
#               Run on every other runner machine.
#
#   --add-tunnel <host> <base_port> [label]
#               Set up a persistent SSH tunnel from the central machine to
#               a remote runner. Forwards remote 9100 (node_exporter) and
#               9104 (haproxy_exporter) to local <base_port> and
#               <base_port>+1 respectively. Also registers the runner in
#               prometheus.yml and reloads Prometheus -- no manual
#               scrape-config edit needed.
#               <host> is the SSH target (IP or resolvable hostname). If
#               <host> isn't a meaningful Prometheus instance label on its
#               own (e.g. a bare IP), pass [label] to set a friendly
#               "instance" label instead -- it defaults to <host>.
#               Choose <base_port> values at least 2 apart so <base_port>+1
#               never collides with another host's registered port.
#
#   --remove-tunnel <label>
#               Tear down a remote runner's tunnel and remove it from
#               Prometheus's scrape config, by the label it was registered
#               with (see --add-tunnel).
#
#   --update-central / --update-agent
#               Refresh configs/scripts/quadlets on an ALREADY-provisioned
#               machine (used by the deploy-monitoring.yml CI workflow, see
#               OSAC-2204) and restart the affected services -- restart, not
#               reload, since a config-file reload can silently miss changes
#               if anything ever replaces a bind-mounted file via rename
#               (see the cp -f comment on regenerate_remote_targets below).
#               Unlike --central/--agent, these assume Phase 1's directory
#               layout and Phase 4's first-time container startup already
#               happened, so they skip straight to copying + restarting.
#
# Prerequisites:
#   - podman installed
#   - This script is run from the repo root (or REPO_ROOT is set)
#   - For --central: jq, curl installed
#   - For --add-tunnel: ssh, ssh-keygen installed
set -euo pipefail

# `systemctl --user` needs XDG_RUNTIME_DIR/DBUS_SESSION_BUS_ADDRESS to reach
# the user's systemd/dbus instance. An interactive login shell always has
# these, but a process spawned outside one -- e.g. a GitHub Actions
# self-hosted runner job (see deploy-monitoring.yml, OSAC-2204) -- may not,
# even though loginctl enable-linger (Phase 7 below) keeps that instance
# running persistently at the standard path. Default to that path instead
# of failing with "Failed to connect to user scope bus via local transport".
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
export DBUS_SESSION_BUS_ADDRESS="${DBUS_SESSION_BUS_ADDRESS:-unix:path=${XDG_RUNTIME_DIR}/bus}"

# This script manages the host's own quadlet-run containers, which always
# use the shared default podman storage -- never a per-runner isolated one.
# But when it runs as a step inside a GitHub Actions job (see above), it
# inherits that job's shell environment, and the runner instance executing
# it may have CONTAINERS_STORAGE_CONF set to an isolated, runner-specific
# storage.conf (see setup-runner-podman.sh's concurrent-e2e-build race
# fix). Left set, `podman build`/`podman inspect` here would silently
# target that isolated storage instead of the shared one the quadlets
# actually run from -- confirmed live on the "monitoring-central"-labeled
# runner (osac-ci-1-runner-04), which doubles as a member of the isolated
# e2e runner pool: deploys reported success while building into storage
# nothing was actually serving from, and health-check container-inspect
# checks failed outright. Unset unconditionally so this script's own
# podman calls always see the real, shared storage regardless of which
# runner instance happens to execute it.
unset CONTAINERS_STORAGE_CONF

MONITORING_HOME="${HOME}/.monitoring-server"
# Resolve to the monitoring/ directory: scripts live at monitoring/scripts/
MONITORING_REPO_DIR="${MONITORING_REPO_DIR:-$(cd "$(dirname "$0")/.." && pwd)}"

QUADLET_DIR="${HOME}/.config/containers/systemd"
SYSTEMD_USER_DIR="${HOME}/.config/systemd/user"

# Registry of remote runners wired into Prometheus: one
# "<label> <ssh_host> <port>" line per runner, keyed by label (the
# Prometheus "instance" value -- e.g. a friendly name like "osac-9" even
# when <ssh_host> is a bare IP). Source of truth for the auto-generated
# BEGIN/END REMOTE TARGETS block in prometheus.yml -- see
# regenerate_remote_targets() below.
REMOTE_REGISTRY="${MONITORING_HOME}/config/remote-runners.txt"
# Serializes --add-tunnel / --remove-tunnel against each other: both do a
# read-check-then-write on REMOTE_REGISTRY (port collision check, or lookup,
# followed by upsert/remove), which isn't safe if two invocations overlap --
# e.g. two concurrent --add-tunnel calls could both pass the collision check
# against the pre-write registry state before either writes, allocating the
# same port pair to two hosts.
REGISTRY_LOCK_FILE="${MONITORING_HOME}/config/.remote-runners.lock"

###############################################################################
phase() { echo -e "\n==> Phase $1: $2"; }
info()  { echo "    $1"; }
warn()  { echo "    WARNING: $1" >&2; }
###############################################################################

usage() {
    echo "Usage: $(basename "$0") [--central | --agent | --update-central | --update-agent |"
    echo "                          --add-tunnel <host> <base_port> [label] | --remove-tunnel <label>]"
    echo ""
    echo "Modes:"
    echo "  --central              Full monitoring stack (central machine only)"
    echo "  --agent                Exporters only (every runner machine)"
    echo "  --update-central       Refresh configs/scripts + restart (already-provisioned central)"
    echo "  --update-agent         Refresh configs/scripts + restart (already-provisioned agent)"
    echo "  --add-tunnel <h> <p> [l]  Add SSH tunnel to remote runner, wire it into"
    echo "                            Prometheus. [l] sets the instance label if <h>"
    echo "                            (e.g. a bare IP) isn't a good label on its own;"
    echo "                            defaults to <h>."
    echo "  --remove-tunnel <l>    Remove a remote runner's tunnel and Prometheus"
    echo "                         target, by the label it was registered with."
    exit 1
}

###############################################################################
# Remote runner registry + Prometheus scrape-config management
#
# remote-runners.txt is the source of truth for which remote runners are
# wired into Prometheus. The BEGIN/END REMOTE TARGETS block in prometheus.yml
# is regenerated from this file on every --add-tunnel / --remove-tunnel run --
# never hand-edited.
###############################################################################
registry_upsert() {
    local label="$1" host="$2" port="$3"
    local tmp
    tmp="$(mktemp)"
    touch "${REMOTE_REGISTRY}"
    # Exact first-field match via awk, not grep -- a label is a fixed
    # string, not a regex, and labels may legally contain "." (see the
    # hostname/label validation regex above), which grep would otherwise
    # interpret as "match any character" and could touch the wrong entry.
    { awk -v l="${label}" '$1 != l' "${REMOTE_REGISTRY}"; echo "${label} ${host} ${port}"; } > "${tmp}"
    mv "${tmp}" "${REMOTE_REGISTRY}"
}

registry_remove() {
    local label="$1"
    [[ -f "${REMOTE_REGISTRY}" ]] || return 0
    local tmp
    tmp="$(mktemp)"
    awk -v l="${label}" '$1 != l' "${REMOTE_REGISTRY}" > "${tmp}"
    mv "${tmp}" "${REMOTE_REGISTRY}"
}

# Prints "<ssh_host> <port>" for a given label, or fails if not found.
registry_lookup() {
    local label="$1"
    [[ -f "${REMOTE_REGISTRY}" ]] || return 1
    awk -v l="${label}" '$1 == l { print $2, $3; found=1 } END { exit !found }' "${REMOTE_REGISTRY}"
}

# Reject a --add-tunnel whose base_port (node_exporter) or base_port+1
# (haproxy_exporter, see monitoring-tunnel@.service, OSAC-2206) collides
# with any other registered runner's port pair. An unnoticed collision
# would make the new tunnel's local -L bind fail (port already in use by
# another host's tunnel), or worse, silently mix two hosts' metrics under
# the wrong instance label if it didn't fail outright.
#
# Excludes the target label's own existing row -- re-running --add-tunnel
# to change an already-registered host's port shouldn't be rejected as
# colliding with itself.
check_port_collision() {
    local new_label="$1" new_port="$2"
    [[ -f "${REMOTE_REGISTRY}" ]] || return 0
    local existing_label existing_host existing_port
    while read -r existing_label existing_host existing_port; do
        [[ -z "${existing_label}" || "${existing_label}" == "${new_label}" ]] && continue
        if (( new_port == existing_port || new_port == existing_port + 1 || \
              new_port + 1 == existing_port || new_port + 1 == existing_port + 1 )); then
            echo "ERROR: base port ${new_port} (and/or ${new_port}+1 for haproxy_exporter)" \
                 "collides with ${existing_label}'s registered port ${existing_port}" \
                 "(and its +1) at ${existing_host}." >&2
            echo "  Choose a base_port at least 2 away from every registered port." >&2
            return 1
        fi
    done < "${REMOTE_REGISTRY}"
}

regenerate_remote_targets() {
    local prom_config="${MONITORING_HOME}/config/prometheus.yml"
    [[ -f "${prom_config}" ]] || return 0

    local body
    body="$(mktemp)"
    if [[ -s "${REMOTE_REGISTRY}" ]]; then
        {
            echo "  - job_name: node-exporter-remote"
            echo "    static_configs:"
            while read -r label _host port; do
                [[ -z "${label}" ]] && continue
                printf '      - targets:\n          - 127.0.0.1:%s\n        labels:\n          instance: %s\n          role: agent\n' \
                    "${port}" "${label}"
            done < "${REMOTE_REGISTRY}"

            # haproxy-exporter shares the same tunnel as node_exporter, one
            # port higher (see monitoring-tunnel@.service) -- registered base
            # ports are always allocated 10 apart specifically to leave room
            # for this (OSAC-2206), so base_port+1 never collides with
            # another host's registered port.
            echo "  - job_name: haproxy-exporter-remote"
            echo "    static_configs:"
            while read -r label _host port; do
                [[ -z "${label}" ]] && continue
                printf '      - targets:\n          - 127.0.0.1:%s\n        labels:\n          instance: %s\n          role: agent\n' \
                    "$(( port + 1 ))" "${label}"
            done < "${REMOTE_REGISTRY}"
        } > "${body}"
    fi

    local tmp
    tmp="$(mktemp)"
    awk -v bodyfile="${body}" '
        /# BEGIN REMOTE TARGETS/ {
            print
            while ((getline line < bodyfile) > 0) print line
            close(bodyfile)
            skipping = 1
            next
        }
        /# END REMOTE TARGETS/ { skipping = 0 }
        skipping { next }
        { print }
    ' "${prom_config}" > "${tmp}"
    # NOT `mv` -- prom_config is bind-mounted as a single file into the
    # Prometheus container, and Podman/Docker single-file bind mounts follow
    # the inode, not the path. `mv` (rename) swaps in a new inode that the
    # running container never sees, so edits would silently stop reaching
    # Prometheus until the container is restarted. `cp -f` onto an existing
    # destination truncates and rewrites the same inode in place instead.
    cp -f "${tmp}" "${prom_config}"
    rm -f "${tmp}" "${body}"
}

reload_prometheus() {
    if command -v curl &>/dev/null; then
        if curl -sf -X POST http://127.0.0.1:9091/-/reload 2>/dev/null; then
            info "Prometheus config reloaded."
        else
            # The scrape config on disk is not loaded: a runner registered
            # now is silently missing from Prometheus until someone reloads
            # by hand. One retry, then fail the operation -- "registered"
            # must not read as done.
            sleep 3
            if curl -sf -X POST http://127.0.0.1:9091/-/reload 2>/dev/null; then
                info "Prometheus config reloaded (second attempt)."
            else
                echo "  ERROR: Prometheus reload failed twice -- the scrape config on disk is NOT loaded." >&2
                echo "         Reload it by hand:  curl -X POST http://127.0.0.1:9091/-/reload" >&2
                return 1
            fi
        fi
    else
        echo "  ERROR: curl not available -- Prometheus cannot be reloaded:" >&2
        echo "    curl -X POST http://127.0.0.1:9091/-/reload" >&2
        return 1
    fi
}

# Enable units so they survive reboots. Quadlet-generated services
# (node-exporter.service, prometheus.service, ...) cannot be enabled:
# systemd refuses ("transient or generated"), because their boot
# activation is the generator's WantedBy symlink, which `is-enabled`
# reports as "generated". Anything else that cannot be enabled will not
# come back after a reboot, and that is a failure.
enable_units() {
    local svc state
    for svc in "$@"; do
        state="$(systemctl --user is-enabled "${svc}" 2>/dev/null || true)"
        if [[ "${state}" == "generated" || "${state}" == "transient" ]]; then
            continue
        fi
        if ! systemctl --user enable "${svc}" 2>/dev/null; then
            echo "ERROR: systemctl --user enable ${svc} failed -- it will not come back" >&2
            echo "       after a reboot." >&2
            exit 1
        fi
    done
}

# Start (or restart) the ci-observe MCP server, but only with its secrets:
# it refuses to run without them (fail fast, with the list of what is
# missing). Saying so here beats a container restarting every 30 seconds
# against an empty .env. Used by --central and --update-central alike.
configure_monitoring_app() {
    # The read-only monitoring GitHub app, used when its two files are on this
    # machine: secrets/github-app-id and secrets/github-app.pem (mode 600).
    # Drop-ins give the collectors the app; without the files they are removed
    # and the collectors use PRIVATE_GITHUB_TOKEN as before.
    local id_file="${MONITORING_HOME}/secrets/github-app-id"
    local key_file="${MONITORING_HOME}/secrets/github-app.pem"
    local exporter="${QUADLET_DIR}/workflow-exporter.container.d"
    local runners="${QUADLET_DIR}/org-runner-exporter.container.d"
    local app_id=""
    if [[ -r "${id_file}" ]]; then
        app_id="$(tr -d '[:space:]' < "${id_file}")"
    fi
    if ! [[ "${app_id}" =~ ^[0-9]+$ ]] ||
        ! openssl rsa -in "${key_file}" -passin pass: -check -noout >/dev/null 2>&1; then
        rm -f "${exporter}/github-app.conf" "${runners}/github-app.conf"
        info "Monitoring GitHub app not configured: the collectors use PRIVATE_GITHUB_TOKEN."
        return 0
    fi
    # The third-party runner exporter takes the key itself, as a variable, and
    # prefers a personal token over the app, so that variable is emptied.
    podman secret create --replace monitoring-app-key "${key_file}" >/dev/null
    mkdir -p "${exporter}" "${runners}"
    cat > "${exporter}/github-app.conf" <<APP
[Container]
Volume=%h/.monitoring-server/secrets/github-app.pem:/app/github-app.pem:ro,Z
Environment=MONITORING_APP_ID=${app_id}
Environment=MONITORING_APP_KEY_FILE=/app/github-app.pem
APP
    cat > "${runners}/github-app.conf" <<APP
[Container]
Environment=PRIVATE_GITHUB_TOKEN=
Environment=GITHUB_APP_ID=${app_id}
Secret=monitoring-app-key,type=env,target=GITHUB_PRIVATE_KEY
APP
    info "Monitoring GitHub app ${app_id} configured for the collectors."
}

start_mcp_if_configured() {
    local mcp_missing="" key value
    for key in MCP_GITHUB_CLIENT_ID MCP_GITHUB_CLIENT_SECRET MCP_GRAFANA_URL \
               MCP_GRAFANA_SERVICE_TOKEN MCP_SESSION_SECRET MCP_EXTERNAL_URL; do
        # The effective value, not the assignment's presence: "KEY=" or
        # 'KEY=""' or spaces would start a server that refuses to run and
        # restarts against the empty value every 30 seconds. Read with
        # cut, never by sourcing the file (it holds secrets). The last
        # assignment, as systemd's EnvironmentFile reads it. A key that is
        # absent (or no .env at all) is an empty value, not a failure: under
        # set -euo pipefail a grep without a match ended the whole setup
        # here, silently, before the timers were enabled.
        value="$( { grep "^${key}=" "${MONITORING_HOME}/.env" 2>/dev/null || true; } | tail -n 1 | cut -d= -f2-)"
        # One pair of quotes, double or single, as systemd strips them.
        if [[ "${value}" == \"*\" || "${value}" == \'*\' ]]; then
            value="${value:1:${#value}-2}"
        fi
        if [[ -z "${value// /}" ]]; then
            mcp_missing="${mcp_missing} ${key}"
        fi
    done
    if [[ -n "${mcp_missing}" ]]; then
        echo "  WARNING: ci-observe-mcp.service is NOT started:${mcp_missing}" >&2
        echo "           missing or empty in ${MONITORING_HOME}/.env. Add them (see" >&2
        echo "           the module docstring of monitoring/scripts/ci_observe_mcp.py), then run:" >&2
        echo "           systemctl --user restart ci-observe-mcp.service" >&2
        systemctl --user stop ci-observe-mcp.service 2>/dev/null || true
    else
        echo "  Restarting ci-observe-mcp.service ..."
        systemctl --user restart ci-observe-mcp.service
    fi
}

# Deploy the repo's Caddyfile, rendering the ci-observe OTLP ingest vhost's
# CI_OBSERVE_OTLP_HASH placeholder (a credential, never committed) into a real
# bcrypt hash. The hash comes, in priority order, from:
#   1. the CI_OBSERVE_OTLP_HASH environment variable,
#   2. the machine-local secret file ${MONITORING_HOME}/secrets/ci-observe-otlp-hash
#      (one line, the bcrypt hash, readable by the deploying user),
#   3. the hash already in the deployed live Caddyfile -- a re-deploy must
#      never clobber the live credential.
# This is the 2026-11-01 incident's other half: the vhost was added live on
# osac-ci-1 but not committed, so a --update-central run copied the repo's
# (vhost-less) Caddyfile over the live one and killed live ingest for 30 E2E
# runs. Live config must live in the repo, credentials must not -- so the
# repo file carries the placeholder and only this function ever deploys it.
# With no valid hash available at all, the deployed file is left untouched
# rather than overwritten with the placeholder (same policy as alertmanager.yml's
# SLACK_WEBHOOK_URL): a Caddyfile containing the placeholder would fail Caddy's
# config load and take down the whole proxy, not just the OTLP vhost.
# The Caddyfile's VPN-only MCP listener loads Grafana's relay certificate from
# Caddy's data volume. Caddy refuses a whole config whose certificate is
# missing, which would take the OTLP ingest down with it.
# A saved pair with nothing deployed is an earlier failed restore: put it back.
# Fails only when that cannot be done.
restore_relay_certificate() {
    local target="${MONITORING_HOME}/data/caddy/relay-tls"
    [[ ! -d "${target}" && -d "${target}.old" ]] || return 0
    mv "${target}.old" "${target}"
}

# Returns 1 when the pair is not replaced and the deployed one is as it was, and
# 2 when no pair is deployed and the previous one could not be put back. Run
# restore_relay_certificate first: this removes a saved pair.
install_relay_certificate() {
    local certs="${MONITORING_HOME}/certs"
    local target="${MONITORING_HOME}/data/caddy/relay-tls"
    local staged="${target}.new" previous="${target}.old"
    [[ -r "${certs}/grafana.crt" && -r "${certs}/grafana.key" ]] || return 1
    # Readable is not enough: a damaged or mismatched pair is refused too.
    local cert_public key_public
    cert_public="$(openssl x509 -in "${certs}/grafana.crt" -noout -pubkey 2>/dev/null)" || return 1
    key_public="$(openssl pkey -in "${certs}/grafana.key" -pubout -passin pass: 2>/dev/null)" || return 1
    [[ "${cert_public}" == "${key_public}" ]] || return 1
    # The deployed Caddyfile may already load this pair, so replace it as a
    # whole: stage both files, then swap the directory. Each step is checked
    # because the caller tests this function, which suspends "set -e" here.
    rm -rf "${staged}" "${previous}" || return 1
    if ! { install -d -m 700 "${staged}" &&
        install -m 644 "${certs}/grafana.crt" "${staged}/relay.crt" &&
        install -m 600 "${certs}/grafana.key" "${staged}/relay.key"; }; then
        rm -rf "${staged}"
        return 1
    fi
    if [[ -d "${target}" ]]; then
        mv "${target}" "${previous}" || return 1
    fi
    if ! mv "${staged}" "${target}"; then
        rm -rf "${staged}"
        if [[ -d "${previous}" ]]; then
            mv "${previous}" "${target}" || return 2
        fi
        return 1
    fi
    rm -rf "${previous}"
}

deploy_caddyfile() {
    local repo_caddyfile="${MONITORING_REPO_DIR}/config/caddy/Caddyfile"
    local live_caddyfile="${MONITORING_HOME}/config/caddy/Caddyfile"
    local secret_file="${MONITORING_HOME}/secrets/ci-observe-otlp-hash"

    # One run at a time from recovering the relay pair to replacing it: a manual
    # setup run can overlap a CI deploy. Held until this process exits; the wait
    # is bounded so that a stuck holder fails the deploy instead of hanging it.
    exec 201>"${MONITORING_HOME}/.relay-tls.lock"
    if ! flock -w 600 -x 201; then
        echo "  ERROR: another run still holds ${MONITORING_HOME}/.relay-tls.lock." >&2
        return 1
    fi

    # Before any early return below: the deploy goes on to restart Caddy.
    if ! restore_relay_certificate; then
        echo "  ERROR: the saved relay certificate pair could not be restored; it is in" \
             "${MONITORING_HOME}/data/caddy/relay-tls.old. Stopping before Caddy restarts." >&2
        return 1
    fi

    local hash=""
    if [[ -n "${CI_OBSERVE_OTLP_HASH:-}" ]]; then
        hash="${CI_OBSERVE_OTLP_HASH}"
    elif [[ -r "${secret_file}" ]]; then
        hash="$(head -n1 "${secret_file}")"
    elif [[ -f "${live_caddyfile}" ]]; then
        # The live vhost's own credential line: "ci-observe <hash>".
        hash="$(awk '$1 == "ci-observe" { print $2; exit }' "${live_caddyfile}")"
    fi

    if [[ -z "${hash}" ]]; then
        echo "  WARNING: no ci-observe OTLP hash available (CI_OBSERVE_OTLP_HASH env," \
             "${secret_file}, or the deployed Caddyfile) -- leaving the deployed Caddyfile" \
             "untouched; deploying the placeholder would break Caddy's config load."
        return 0
    fi
    # A bcrypt hash is $2[aby]$<cost>$<53 chars of [./A-Za-z0-9] -- none of
    # sed's special replacement characters (&, |, backslash), so it can go
    # straight into the replacement side.
    if ! [[ "${hash}" =~ ^\$2[aby]\$[0-9]{2}\$[./A-Za-z0-9]{53}$ ]]; then
        echo "  WARNING: the ci-observe OTLP hash is not a valid bcrypt hash -- leaving the" \
             "deployed Caddyfile untouched. Rotate with 'caddy hash-password' (see" \
             "monitoring/README.md)."
        return 0
    fi

    # The rendered Caddyfile proxies the OTLP ingest vhost to the
    # otelcol-router on 127.0.0.1:14318. That router is a root-managed host
    # service installed by monitoring/scripts/deploy-otelcol-router.sh --
    # NOT by this script. If it is not running, every authenticated OTLP
    # request fails the moment Caddy reloads with the new file. Warn loudly
    # instead of gating: telemetry must never block a monitoring deploy.
    if ! curl -sf -m 5 http://127.0.0.1:14333/healthcheck >/dev/null 2>&1; then
        echo "  ERROR: otelcol-router is NOT healthy on 127.0.0.1:14333." >&2
        echo "         Deploying this Caddyfile anyway (telemetry must not block a monitoring" >&2
        echo "         deploy), but it will break the ci-observe OTLP ingest: Caddy will proxy" >&2
        echo "         to a dead upstream on :14318. Install/recover the router first:" >&2
        echo "           sudo monitoring/scripts/deploy-otelcol-router.sh" >&2
        # The deploy continues on purpose, but the job must not read as
        # green while a known-dead upstream is being shipped.
        OTEL_ROUTER_UNHEALTHY=1
    fi

    local relay_status=0
    install_relay_certificate || relay_status=$?
    if (( relay_status == 2 )); then
        echo "  ERROR: the previous relay certificate pair could not be restored; it is in" \
             "${MONITORING_HOME}/data/caddy/relay-tls.old. Stopping before Caddy restarts." >&2
        return 1
    fi
    if (( relay_status != 0 )); then
        echo "  WARNING: no usable relay certificate pair at ${MONITORING_HOME}/certs/grafana.{crt,key} --" \
             "leaving the deployed Caddyfile untouched."
        return 0
    fi

    local tmp
    tmp="$(mktemp)"
    # cp -f, not mv -- the Caddyfile is bind-mounted as a single file into
    # the Caddy container, which follows the inode, not the path (see the
    # regenerate_remote_targets comment on prometheus.yml).
    sed "s|CI_OBSERVE_OTLP_HASH|${hash}|" "${repo_caddyfile}" > "${tmp}"
    if grep -qF "CI_OBSERVE_OTLP_HASH" "${tmp}"; then
        echo "  ERROR: rendering the Caddyfile left an unresolved CI_OBSERVE_OTLP_HASH placeholder." >&2
        rm -f "${tmp}"
        return 1
    fi
    mkdir -p "${MONITORING_HOME}/config/caddy"
    cp -f "${tmp}" "${live_caddyfile}"
    rm -f "${tmp}"
    info "Caddyfile deployed (ci-observe OTLP ingest vhost rendered with the machine's hash)."
}

# Deploy the Tempo 2.10 config for the ci-observe traces backend
# (quadlet/ci-observe-tempo210.container mounts it read-only). The quadlet
# resolves the config at ~/monitoring/ci-observe/config/tempo210/tempo.yaml
# -- inside the ci-observe state dir, the same layout the live 2026-11-01
# cutover used -- so this function keeps that copy in sync with
# monitoring/config/ci-observe/tempo210/tempo.yaml. Without it, a
# --update-central run would refresh the quadlet but leave the config
# behind, and a fresh central machine would start Tempo with no config at
# all. ci-observe.py only manages its own four LGTM override files in that
# directory; it never touches tempo210/, so the two deploy paths do not
# collide.
deploy_tempo210_config() {
    local target_dir="${HOME}/monitoring/ci-observe/config/tempo210"
    mkdir -p "${target_dir}"
    # cp -f, not mv -- the config is bind-mounted as a single file into the
    # Tempo container, which follows the inode, not the path (see the
    # regenerate_remote_targets comment on prometheus.yml).
    cp -f "${MONITORING_REPO_DIR}/config/ci-observe/tempo210/tempo.yaml" "${target_dir}/tempo.yaml"
    info "Tempo 2.10 config deployed to ${target_dir}/tempo.yaml."
}

# Deploy the provisioned dashboards into their three Grafana folders. The
# split is by filename, so the repo stays flat and every dashboard test keeps
# reading its file at one path. Remove stale files first: a plain cp only
# adds and overwrites, so a dashboard removed from the repo would otherwise
# linger here and keep being provisioned.
deploy_dashboards() {
    local dest="${MONITORING_HOME}/dashboards"
    local f base
    mkdir -p "${dest}/ci-fleet" "${dest}/ci-observe" "${dest}/autopilot"
    rm -f "${dest}"/*.json "${dest}/ci-fleet"/*.json "${dest}/ci-observe"/*.json "${dest}/autopilot"/*.json
    for f in "${MONITORING_REPO_DIR}/config/grafana/dashboards/"*.json; do
        base="$(basename "${f}")"
        case "${base}" in
            ci-observe-*) cp "${f}" "${dest}/ci-observe/${base}" ;;
            autopilot*)   cp "${f}" "${dest}/autopilot/${base}" ;;
            *)            cp "${f}" "${dest}/ci-fleet/${base}" ;;
        esac
    done
    info "Dashboards deployed to ${dest}/ci-fleet, ${dest}/ci-observe and ${dest}/autopilot."
}

# Alertmanager runs as nobody (65534) and writes its notification log under
# /alertmanager. A host chown would target the wrong uid: rootless podman maps
# container uid 65534 through the user namespace, so do it from inside.
prepare_alertmanager_storage() {
    local dir="$1"
    if [[ -z "${dir}" ]]; then
        echo "ERROR: prepare_alertmanager_storage requires a directory" >&2
        return 2
    fi
    mkdir -p "${dir}"
    podman unshare chown -R 65534:65534 "${dir}"
}

###############################################################################
# Parse arguments
###############################################################################
MODE=""
TUNNEL_HOST=""
TUNNEL_BASE_PORT=""
TUNNEL_LABEL=""

case "${1:-}" in
    --central)        MODE="central" ;;
    --agent)          MODE="agent" ;;
    --update-central) MODE="update-central" ;;
    --update-agent)   MODE="update-agent" ;;
    --add-tunnel)
        MODE="tunnel"
        TUNNEL_HOST="${2:-}"
        TUNNEL_BASE_PORT="${3:-}"
        TUNNEL_LABEL="${4:-${TUNNEL_HOST}}"
        if [[ -z "${TUNNEL_HOST}" || -z "${TUNNEL_BASE_PORT}" ]]; then
            echo "ERROR: --add-tunnel requires <host> and <base_port> (optional [label])" >&2
            usage
        fi
        # Validate hostname (alphanumeric, dots, single hyphens)
        # Double hyphens are rejected because the tunnel service uses "--" as
        # the delimiter between host and port in the systemd instance name.
        if ! [[ "${TUNNEL_HOST}" =~ ^[a-zA-Z0-9._-]+$ ]] || [[ "${TUNNEL_HOST}" == *--* ]]; then
            echo "ERROR: Invalid hostname: ${TUNNEL_HOST}" >&2
            echo "  (must not contain '--' — used as instance-name delimiter)" >&2
            exit 1
        fi
        if ! [[ "${TUNNEL_LABEL}" =~ ^[a-zA-Z0-9._-]+$ ]]; then
            echo "ERROR: Invalid label: ${TUNNEL_LABEL}" >&2
            exit 1
        fi
        # Validate port (numeric, valid range)
        if ! [[ "${TUNNEL_BASE_PORT}" =~ ^[0-9]+$ ]] || \
           (( TUNNEL_BASE_PORT < 1024 || TUNNEL_BASE_PORT > 65535 )); then
            echo "ERROR: Invalid port: ${TUNNEL_BASE_PORT} (must be 1024-65535)" >&2
            exit 1
        fi
        ;;
    --remove-tunnel)
        MODE="remove-tunnel"
        TUNNEL_LABEL="${2:-}"
        if [[ -z "${TUNNEL_LABEL}" ]]; then
            echo "ERROR: --remove-tunnel requires <label>" >&2
            usage
        fi
        ;;
    *)  usage ;;
esac

###############################################################################
# Handle --add-tunnel / --remove-tunnel modes
#
# These operate on an already-provisioned central machine and only touch the
# tunnel service + Prometheus scrape config -- they don't need any of the
# central/agent setup phases below, so they exit early.
###############################################################################
if [[ "${MODE}" == "tunnel" ]]; then
    mkdir -p "$(dirname "${REGISTRY_LOCK_FILE}")"
    exec 200>"${REGISTRY_LOCK_FILE}"
    flock -x 200

    if ! check_port_collision "${TUNNEL_LABEL}" "${TUNNEL_BASE_PORT}"; then
        exit 1
    fi

    # If this label is already registered under a different host/port,
    # re-registering it here would otherwise leave the OLD
    # monitoring-tunnel@<old_host>--<old_port>.service running forever --
    # an orphaned SSH connection holding a local port bound to a host this
    # label no longer points at. --remove-tunnel already stops the right
    # instance via the same registry lookup; do the same here before
    # starting the new one.
    old_lookup="$(registry_lookup "${TUNNEL_LABEL}")" || true
    if [[ -n "${old_lookup}" ]]; then
        read -r old_host old_port <<< "${old_lookup}"
        if [[ "${old_host}" != "${TUNNEL_HOST}" || "${old_port}" != "${TUNNEL_BASE_PORT}" ]]; then
            old_instance="${old_host}--${old_port}"
            systemctl --user disable --now "monitoring-tunnel@${old_instance}.service" 2>/dev/null || true
            info "Stopped superseded tunnel: monitoring-tunnel@${old_instance}.service"
        fi
    fi

    phase 1 "Setting up SSH tunnel to ${TUNNEL_HOST} (base port ${TUNNEL_BASE_PORT})"

    SSH_DIR="${MONITORING_HOME}/.ssh"
    mkdir -p "${SSH_DIR}"
    chmod 700 "${SSH_DIR}"

    # Generate SSH key if it doesn't exist
    KEY_FILE="${SSH_DIR}/monitoring_ed25519"
    if [[ ! -f "${KEY_FILE}" ]]; then
        ssh-keygen -t ed25519 -N "" -f "${KEY_FILE}" -C "monitoring@$(hostname)"
        info "SSH key generated: ${KEY_FILE}"
        echo ""
        echo "  Copy the public key to the remote runner:"
        echo "    ssh-copy-id -i ${KEY_FILE}.pub <user>@${TUNNEL_HOST}"
        echo ""
        echo "  Or manually append to ~/.ssh/authorized_keys on the remote host:"
        cat "${KEY_FILE}.pub"
        echo ""
    fi

    # Install tunnel template if not already present
    mkdir -p "${SYSTEMD_USER_DIR}"
    cp "${MONITORING_REPO_DIR}/systemd/monitoring-tunnel@.service" \
       "${SYSTEMD_USER_DIR}/monitoring-tunnel@.service"
    systemctl --user daemon-reload

    # Start the tunnel service
    INSTANCE="${TUNNEL_HOST}--${TUNNEL_BASE_PORT}"
    systemctl --user enable --now "monitoring-tunnel@${INSTANCE}.service"
    info "Tunnel started: monitoring-tunnel@${INSTANCE}.service"
    info "  Remote 9100 -> local ${TUNNEL_BASE_PORT} (node_exporter)"
    info "  Remote 9104 -> local $(( TUNNEL_BASE_PORT + 1 )) (haproxy_exporter)"

    phase 2 "Wiring ${TUNNEL_LABEL} (${TUNNEL_HOST}) into Prometheus"
    registry_upsert "${TUNNEL_LABEL}" "${TUNNEL_HOST}" "${TUNNEL_BASE_PORT}"
    regenerate_remote_targets
    reload_prometheus
    info "Registered in ${REMOTE_REGISTRY} and prometheus.yml (instance label: ${TUNNEL_LABEL})"

    echo ""
    echo "Next steps (if not already done):"
    echo "  1. Ensure the SSH key is authorized on ${TUNNEL_HOST}:"
    echo "       ssh-copy-id -i ${KEY_FILE}.pub <user>@${TUNNEL_HOST}"
    echo "  2. Run monitoring-health-check.sh to verify the target is up"
    exit 0
fi

if [[ "${MODE}" == "remove-tunnel" ]]; then
    mkdir -p "$(dirname "${REGISTRY_LOCK_FILE}")"
    exec 200>"${REGISTRY_LOCK_FILE}"
    flock -x 200

    phase 1 "Removing SSH tunnel for ${TUNNEL_LABEL}"

    lookup_result="$(registry_lookup "${TUNNEL_LABEL}")" || true
    if [[ -z "${lookup_result}" ]]; then
        echo "ERROR: ${TUNNEL_LABEL} is not registered in ${REMOTE_REGISTRY}" >&2
        exit 1
    fi
    read -r host port <<< "${lookup_result}"

    INSTANCE="${host}--${port}"
    systemctl --user disable --now "monitoring-tunnel@${INSTANCE}.service" 2>/dev/null || true
    info "Tunnel stopped: monitoring-tunnel@${INSTANCE}.service"

    phase 2 "Unwiring ${TUNNEL_LABEL} from Prometheus"
    registry_remove "${TUNNEL_LABEL}"
    regenerate_remote_targets
    reload_prometheus
    info "Removed from ${REMOTE_REGISTRY} and prometheus.yml"
    exit 0
fi

###############################################################################
# Handle --update-central / --update-agent modes
#
# For an already-provisioned machine (see the deploy-monitoring.yml CI
# workflow, OSAC-2204): refresh configs/scripts/quadlets from the repo and
# restart the affected services. Skips Phase 1 (directories already exist)
# and Phase 4's first-time start-and-wait-for-healthy sequence.
###############################################################################
if [[ "${MODE}" == "update-central" ]]; then
    # The repo's alertmanager.yml only has the placeholder. Leaving it in
    # place looks like a successful deploy while Alertmanager cannot notify
    # anyone, so an update without the real webhook is a failed deploy.
    if [[ -z "${SLACK_WEBHOOK_URL:-}" ]]; then
        echo "ERROR: SLACK_WEBHOOK_URL must be set and non-empty for --update-central." >&2
        echo "       Refusing to deploy alertmanager.yml with the placeholder webhook." >&2
        exit 1
    fi

    phase 1 "Updating config files"

    cp "${MONITORING_REPO_DIR}/config/prometheus.yml"   "${MONITORING_HOME}/config/prometheus.yml"
    cp "${MONITORING_REPO_DIR}/config/alert-rules.yml"  "${MONITORING_HOME}/config/alert-rules.yml"

    # alertmanager.yml's api_url is a real credential (Slack webhook) that's
    # never committed to git -- the repo copy only has the SLACK_WEBHOOK_URL
    # placeholder. Render it from the required env var, and replace the
    # deployed file only after the rendering succeeded.
    # Escape sed's special replacement characters (&, |, backslash) -- a raw
    # URL containing any of them would otherwise corrupt the substitution.
    escaped_webhook="$(printf '%s' "${SLACK_WEBHOOK_URL}" | sed -e 's/[\&|]/\\&/g')"
    tmp_alertmanager="$(mktemp)"
    # Scoped to lines containing "api_url:": a blind file-wide substitution
    # also matched the file's introductory TODO comment.
    sed "/api_url:/s|SLACK_WEBHOOK_URL|${escaped_webhook}|g" \
        "${MONITORING_REPO_DIR}/config/alertmanager.yml" > "${tmp_alertmanager}"
    # cp -f, not mv -- alertmanager.yml is bind-mounted as a single file, and
    # mv would swap in an inode the running container never sees.
    cp -f "${tmp_alertmanager}" "${MONITORING_HOME}/config/alertmanager.yml"
    rm -f "${tmp_alertmanager}"
    cp "${MONITORING_REPO_DIR}/config/grafana/datasources.yml" "${MONITORING_HOME}/config/grafana/datasources.yml"
    cp "${MONITORING_REPO_DIR}/config/grafana/dashboards.yml"  "${MONITORING_HOME}/config/grafana/dashboards.yml"
    deploy_tempo210_config
    deploy_caddyfile
    deploy_dashboards
    cp "${MONITORING_REPO_DIR}/scripts/service-health-textfile.sh" \
       "${MONITORING_HOME}/scripts/service-health-textfile.sh"
    chmod +x "${MONITORING_HOME}/scripts/service-health-textfile.sh"
    # workflow-exporter.py is bind-mounted into its container at runtime
    # (not baked into the image), so refreshing it here just needs the
    # container restarted below to pick it up -- no image rebuild required
    # for a script-only change.
    cp "${MONITORING_REPO_DIR}/scripts/workflow-exporter.py" \
       "${MONITORING_HOME}/scripts/workflow-exporter.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_run_evidence.py" \
       "${MONITORING_HOME}/scripts/ci_observe_run_evidence.py"
    # The E2E run list + capture verdict behind /api/ci-observe/runs.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_runs.py" \
       "${MONITORING_HOME}/scripts/ci_observe_runs.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_selection.py" \
       "${MONITORING_HOME}/scripts/ci_observe_selection.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_capture_view.py" \
       "${MONITORING_HOME}/scripts/ci_observe_capture_view.py"
    # The per-test rollup the ci-observe Trends dashboard reads (trends.db).
    # Run from here by hand or by a timer; it is not part of the exporter.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_trends.py" \
       "${MONITORING_HOME}/scripts/ci_observe_trends.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_trends.py"
    # The read side of the same store: one test or one job over a window,
    # behind /api/ci-observe/history. workflow-exporter.py imports it.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_history.py" \
       "${MONITORING_HOME}/scripts/ci_observe_history.py"
    # Each quarantined test with its recent pass rate (/api/ci-observe/quarantine).
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_quarantine.py" \
       "${MONITORING_HOME}/scripts/ci_observe_quarantine.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_prs.py" \
       "${MONITORING_HOME}/scripts/ci_observe_prs.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_prs.py"
    # The shared phase and failure-cause vocabulary, the at-a-glance
    # endpoints (/api/ci-observe/health, time, failures, tests, test, waits)
    # and the span rollup the ci-observe-spans timer runs.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_phases.py" \
       "${MONITORING_HOME}/scripts/ci_observe_phases.py"
    # The root-cause fingerprint core the trends and logs passes import.
    cp "${MONITORING_REPO_DIR}/scripts/rc_fingerprint.py" \
       "${MONITORING_HOME}/scripts/rc_fingerprint.py"
    cp "${MONITORING_REPO_DIR}/scripts/github_credentials.py" \
       "${MONITORING_HOME}/scripts/github_credentials.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_insights.py" \
       "${MONITORING_HOME}/scripts/ci_observe_insights.py"
    # The coverage ledger, reconciler and independent verifier the
    # /api/ci-observe/coverage endpoint and the coverage timers use.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_coverage.py" \
       "${MONITORING_HOME}/scripts/ci_observe_coverage.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_coverage_audit.py" \
       "${MONITORING_HOME}/scripts/ci_observe_coverage_audit.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_recover.py" \
       "${MONITORING_HOME}/scripts/ci_observe_recover.py"
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_spans.py" \
       "${MONITORING_HOME}/scripts/ci_observe_spans.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_spans.py"
    # The artifact-log rollup the ci-observe-logs timer runs: failed runs'
    # error lines into Loki, every run's signatures into trends.db.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_logs.py" \
       "${MONITORING_HOME}/scripts/ci_observe_logs.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_logs.py"
    # The alert episode recorder the ci-observe-alerts timer runs: every
    # firing of the monitoring stack's Prometheus alerts, one row per
    # episode in trends.db's alerts_history, so a window can be answered
    # that live Prometheus (which only holds what fires now) cannot.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_alerts.py" \
       "${MONITORING_HOME}/scripts/ci_observe_alerts.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_alerts.py"
    # The daily check of the pages against GitHub (ci-observe-audit.timer).
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_audit.py" \
       "${MONITORING_HOME}/scripts/ci_observe_audit.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_audit.py"
    # The ci-observe MCP server module (quadlet/ci-observe-mcp.container
    # mounts it). The container itself starts only once its secrets are in
    # ${MONITORING_HOME}/.env -- see phase 4 below.
    cp "${MONITORING_REPO_DIR}/scripts/ci_observe_mcp.py" \
       "${MONITORING_HOME}/scripts/ci_observe_mcp.py"
    chmod +x "${MONITORING_HOME}/scripts/ci_observe_mcp.py"
    info "Config files + scripts updated."

    # The prometheus.yml copy above just brought in the repo's template
    # (empty BEGIN/END REMOTE TARGETS markers) -- the live 7-runner scrape
    # list only exists in the registry (${REMOTE_REGISTRY}), which isn't in
    # git and wasn't touched by that copy. Without this, every deploy would
    # silently wipe all remote targets until someone re-ran --add-tunnel.
    regenerate_remote_targets
    info "Remote-runner scrape targets restored from ${REMOTE_REGISTRY}."

    phase 2 "Installing Quadlet units"
    for unit in node-exporter.container haproxy-exporter.container prometheus.container grafana.container \
                alertmanager.container org-runner-exporter.container workflow-exporter.container \
                caddy.container ci-observe-tempo210.container ci-observe-mcp.container; do
        cp "${MONITORING_REPO_DIR}/quadlet/${unit}" "${QUADLET_DIR}/${unit}"
        info "Installed ${unit}"
    done
    cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.service" \
       "${SYSTEMD_USER_DIR}/service-health-textfile.service"
    cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.timer" \
       "${SYSTEMD_USER_DIR}/service-health-textfile.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-trends.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-trends.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-trends.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-trends.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-logs.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-logs.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-logs.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-logs.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs-catchup.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs-catchup.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs-catchup.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs-catchup.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-spans.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-spans.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-spans.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-spans.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-audit.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-audit.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-audit.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-audit.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-alerts.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-alerts.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-alerts.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-alerts.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-recover.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-recover.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-recover.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-recover.timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage-audit.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage-audit.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage-audit.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage-audit.timer"
    # Refresh the tunnel template too (OSAC-2206 added a second -L forward
    # to it) -- this was previously never refreshed by --update-central at
    # all, so a template change would silently never reach production
    # through the automated CI path. Existing tunnel instances are
    # per-instance systemd units generated from this template at
    # `systemctl --user enable` time, so they also need restarting to pick
    # up the new ExecStart -- a plain daemon-reload only affects units not
    # yet started.
    cp "${MONITORING_REPO_DIR}/systemd/monitoring-tunnel@.service" \
       "${SYSTEMD_USER_DIR}/monitoring-tunnel@.service"
    configure_monitoring_app
    systemctl --user daemon-reload
    while read -r tunnel_unit; do
        [[ -z "${tunnel_unit}" ]] && continue
        echo "  Restarting ${tunnel_unit} ..."
        systemctl --user restart "${tunnel_unit}"
    done < <(systemctl --user list-units 'monitoring-tunnel@*.service' --plain --no-legend --state=active | awk '{print $1}')

    phase 3 "Rebuilding workflow-exporter image"
    # Cheap/cached when Containerfile.workflow-exporter hasn't changed --
    # only actually rebuilds layers when the base image or deps change.
    podman build -t localhost/osac-workflow-exporter:latest \
        -f "${MONITORING_REPO_DIR}/containers/Containerfile.workflow-exporter" \
        "${MONITORING_REPO_DIR}"

    phase 4 "Restarting central services"
    # These long rollups run inside the exporter container. Stop them before
    # its restart so podman does not kill them half-way through a write.
    echo "  Stopping ci-observe-trends.service before the exporter restart ..."
    systemctl --user stop ci-observe-trends.service
    echo "  Stopping ci-observe-logs.service before the exporter restart ..."
    systemctl --user stop ci-observe-logs.service
    echo "  Stopping ci-observe-spans.service before the exporter restart ..."
    systemctl --user stop ci-observe-spans.service
    echo "  Stopping ci-observe-prs.service before the exporter restart ..."
    systemctl --user stop ci-observe-prs.service
    echo "  Stopping ci-observe-prs-catchup.service before the exporter restart ..."
    systemctl --user stop ci-observe-prs-catchup.service
    # Alertmanager must be able to write its notification log after the
    # restart, including on a host whose data directory predates this fix.
    prepare_alertmanager_storage "${MONITORING_HOME}/data/alertmanager"
    # Restart, not reload -- see the cp -f comment on
    # regenerate_remote_targets. A restart can't be left silently stuck on
    # stale config the way a reload can if a file was ever replaced via
    # rename; it always re-opens everything fresh.
    for svc in alertmanager.service prometheus.service grafana.service \
               org-runner-exporter.service workflow-exporter.service node-exporter.service \
               haproxy-exporter.service caddy.service ci-observe-tempo210.service; do
        echo "  Restarting ${svc} ..."
        systemctl --user restart "${svc}"
    done
    # Catch up now: the deploy must not leave the new coverage service
    # waiting for its next 15-minute timer.
    systemctl --user start ci-observe-coverage.service --no-block
    start_mcp_if_configured
    systemctl --user restart service-health-textfile.timer
    systemctl --user enable --now ci-observe-trends.timer
    systemctl --user enable --now ci-observe-logs.timer
    systemctl --user enable --now ci-observe-prs.timer
    systemctl --user enable --now ci-observe-prs-catchup.timer
    systemctl --user enable --now ci-observe-spans.timer
    systemctl --user enable --now ci-observe-audit.timer
    systemctl --user enable --now ci-observe-alerts.timer
    systemctl --user enable --now ci-observe-coverage.timer
    systemctl --user enable --now ci-observe-recover.timer
    systemctl --user enable --now ci-observe-coverage-audit.timer
    # Queue the rollup once now so this deploy starts a trends.db migration
    # and the read of any run not read yet, instead of waiting for the next
    # hourly timer. --no-block returns as soon as the unit is queued; a first
    # backfill can take many minutes. Until it finishes the pages show the
    # previous rollup, and the read path tolerates the old schema. A failure
    # here only means systemd could not queue the unit; the timer retries
    # within the hour.
    if ! systemctl --user start --no-block ci-observe-trends.service; then
        warn "could not queue ci-observe-trends.service; trends.db keeps its old schema until the next hourly timer run"
    fi

    info "Central update complete."
    # The same check the full setup ends with: an unhealthy otelcol-router
    # must not exit 0 just because this was only an update -- the freshly
    # deployed Caddyfile proxies OTLP to a dead upstream either way.
    if [[ -n "${OTEL_ROUTER_UNHEALTHY:-}" ]]; then
        echo "  ERROR: the otelcol-router is unhealthy, so the deployed Caddyfile" >&2
        echo "         proxies OTLP to a dead upstream." >&2
        echo "  Recover it:  sudo monitoring/scripts/deploy-otelcol-router.sh" >&2
        exit 1
    fi
    exit 0
fi

if [[ "${MODE}" == "update-agent" ]]; then
    phase 1 "Updating agent scripts"

    cp "${MONITORING_REPO_DIR}/scripts/service-health-textfile.sh" \
       "${MONITORING_HOME}/scripts/service-health-textfile.sh"
    chmod +x "${MONITORING_HOME}/scripts/service-health-textfile.sh"
    info "Scripts updated."

    phase 2 "Installing Quadlet units"
    cp "${MONITORING_REPO_DIR}/quadlet/node-exporter.container" "${QUADLET_DIR}/node-exporter.container"
    cp "${MONITORING_REPO_DIR}/quadlet/haproxy-exporter.container" "${QUADLET_DIR}/haproxy-exporter.container"
    cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.service" \
       "${SYSTEMD_USER_DIR}/service-health-textfile.service"
    cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.timer" \
       "${SYSTEMD_USER_DIR}/service-health-textfile.timer"
    systemctl --user daemon-reload

    phase 3 "Restarting agent services"
    systemctl --user restart node-exporter.service
    systemctl --user restart haproxy-exporter.service
    systemctl --user restart service-health-textfile.timer

    info "Agent update complete."
    exit 0
fi

###############################################################################
# Phase 1: Create directory layout
###############################################################################
phase 1 "Creating directory layout under ${MONITORING_HOME}"

mkdir -p "${MONITORING_HOME}"/{config/grafana,data/textfile-collector,dashboards,scripts}
chmod 700 "${MONITORING_HOME}"

if [[ "${MODE}" == "central" ]]; then
    mkdir -p "${MONITORING_HOME}/data/"{prometheus,grafana,alertmanager,caddy}
    mkdir -p "${MONITORING_HOME}/config/caddy"
    mkdir -p "${MONITORING_HOME}/.ssh"
    chmod 700 "${MONITORING_HOME}/.ssh"
    # Grafana's TLS cert/key live here -- provisioned manually (real
    # credential material, never committed), see monitoring/README.md.
    mkdir -p "${MONITORING_HOME}/certs"
    chmod 700 "${MONITORING_HOME}/certs"

    # Data dirs are owned by the current user; containers run with
    # keep-id so the host uid maps into the container.
    # No special chown needed.
fi

###############################################################################
# Phase 2: Copy config files from repo
###############################################################################
phase 2 "Copying config files from repo"

if [[ "${MODE}" == "central" ]]; then
    cp "${MONITORING_REPO_DIR}/config/prometheus.yml"   "${MONITORING_HOME}/config/prometheus.yml"
    cp "${MONITORING_REPO_DIR}/config/alert-rules.yml"  "${MONITORING_HOME}/config/alert-rules.yml"
    cp "${MONITORING_REPO_DIR}/config/alertmanager.yml" "${MONITORING_HOME}/config/alertmanager.yml"
    cp "${MONITORING_REPO_DIR}/config/grafana/datasources.yml" "${MONITORING_HOME}/config/grafana/datasources.yml"
    cp "${MONITORING_REPO_DIR}/config/grafana/dashboards.yml"  "${MONITORING_HOME}/config/grafana/dashboards.yml"
    deploy_tempo210_config
    deploy_caddyfile

    deploy_dashboards

    info "Config files copied for central deployment."

    # Create .env file for org-runner-exporter if it doesn't exist
    if [[ ! -f "${MONITORING_HOME}/.env" ]]; then
        echo "# GitHub token for org-runner-exporter" > "${MONITORING_HOME}/.env"
        echo "# Provide a PAT with admin:org scope" >> "${MONITORING_HOME}/.env"
        echo "PRIVATE_GITHUB_TOKEN=REPLACE_ME" >> "${MONITORING_HOME}/.env"
        chmod 600 "${MONITORING_HOME}/.env"
        echo ""
        echo "  WARNING: Edit ${MONITORING_HOME}/.env with your GitHub token."
        echo "  The org-runner-exporter will not work without a valid token."
    fi

    # Create .env.grafana for GitHub OAuth login + root URL + admin
    # password if it doesn't exist
    if [[ ! -f "${MONITORING_HOME}/.env.grafana" ]]; then
        {
            echo "# GitHub OAuth app credentials + root URL + admin password for Grafana"
            echo "# Create an OAuth app: https://github.com/organizations/osac-project/settings/applications"
            echo "GF_AUTH_GITHUB_CLIENT_ID=REPLACE_ME"
            echo "GF_AUTH_GITHUB_CLIENT_SECRET=REPLACE_ME"
            echo "GF_SERVER_ROOT_URL=https://REPLACE_ME:3000"
            # Only takes effect on Grafana's first-ever boot (seeds the
            # initial admin user) -- without it, a fresh deployment
            # defaults to the well-known admin/admin.
            echo "GF_SECURITY_ADMIN_PASSWORD=REPLACE_ME"
        } > "${MONITORING_HOME}/.env.grafana"
        chmod 600 "${MONITORING_HOME}/.env.grafana"
        echo ""
        echo "  WARNING: Edit ${MONITORING_HOME}/.env.grafana with your GitHub OAuth app"
        echo "  credentials, this host's address, and a strong admin password."
        echo "  Also place a TLS cert/key at ${MONITORING_HOME}/certs/grafana.{crt,key}."
        echo "  Grafana will not start without both."
    fi
else
    info "Agent mode -- no config files to copy."
fi

# Scripts common to every machine (central + agents).
cp "${MONITORING_REPO_DIR}/scripts/service-health-textfile.sh" \
   "${MONITORING_HOME}/scripts/service-health-textfile.sh"
chmod +x "${MONITORING_HOME}/scripts/service-health-textfile.sh"
info "Installed service-health-textfile.sh"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_trends.py" \
   "${MONITORING_HOME}/scripts/ci_observe_trends.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_trends.py"
info "Installed ci_observe_trends.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_history.py" \
   "${MONITORING_HOME}/scripts/ci_observe_history.py"
info "Installed ci_observe_history.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_prs.py" \
   "${MONITORING_HOME}/scripts/ci_observe_prs.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_prs.py"
info "Installed ci_observe_prs.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_spans.py" \
   "${MONITORING_HOME}/scripts/ci_observe_spans.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_spans.py"
info "Installed ci_observe_spans.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_audit.py" \
   "${MONITORING_HOME}/scripts/ci_observe_audit.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_audit.py"
info "Installed ci_observe_audit.py"
# The artifact-log rollup (ci-observe-logs.timer). workflow-exporter.container
# bind-mounts it, and podman refuses a missing mount source: without this a
# first install has no exporter.
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_logs.py" \
   "${MONITORING_HOME}/scripts/ci_observe_logs.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_logs.py"
info "Installed ci_observe_logs.py"
# The alert episode recorder (ci-observe-alerts.timer). workflow-exporter.container
# bind-mounts it too, and the ci-observe-alerts timer runs it inside that
# container: podman exec refuses a missing mount source the same way.
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_alerts.py" \
   "${MONITORING_HOME}/scripts/ci_observe_alerts.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_alerts.py"
info "Installed ci_observe_alerts.py"
# The ci-observe MCP server module (ci-observe-mcp.container mounts it).
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_mcp.py" \
   "${MONITORING_HOME}/scripts/ci_observe_mcp.py"
chmod +x "${MONITORING_HOME}/scripts/ci_observe_mcp.py"
info "Installed ci_observe_mcp.py"
# The workflow-exporter quadlet bind-mounts these from
# ${MONITORING_HOME}/scripts, and workflow-exporter.py imports them at load.
# A first install must copy them or the container cannot start.
cp "${MONITORING_REPO_DIR}/scripts/workflow-exporter.py" \
   "${MONITORING_HOME}/scripts/workflow-exporter.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_run_evidence.py" \
   "${MONITORING_HOME}/scripts/ci_observe_run_evidence.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_runs.py" \
   "${MONITORING_HOME}/scripts/ci_observe_runs.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_selection.py" \
   "${MONITORING_HOME}/scripts/ci_observe_selection.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_capture_view.py" \
   "${MONITORING_HOME}/scripts/ci_observe_capture_view.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_history.py" \
   "${MONITORING_HOME}/scripts/ci_observe_history.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_quarantine.py" \
   "${MONITORING_HOME}/scripts/ci_observe_quarantine.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_phases.py" \
   "${MONITORING_HOME}/scripts/ci_observe_phases.py"
# The root-cause fingerprint core the trends and logs passes import.
cp "${MONITORING_REPO_DIR}/scripts/rc_fingerprint.py" \
   "${MONITORING_HOME}/scripts/rc_fingerprint.py"
cp "${MONITORING_REPO_DIR}/scripts/github_credentials.py" \
   "${MONITORING_HOME}/scripts/github_credentials.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_insights.py" \
   "${MONITORING_HOME}/scripts/ci_observe_insights.py"
# The coverage ledger, reconciler and independent verifier the coverage
# endpoint and timers run from.
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_coverage.py" \
   "${MONITORING_HOME}/scripts/ci_observe_coverage.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_coverage_audit.py" \
   "${MONITORING_HOME}/scripts/ci_observe_coverage_audit.py"
cp "${MONITORING_REPO_DIR}/scripts/ci_observe_recover.py" \
   "${MONITORING_HOME}/scripts/ci_observe_recover.py"
info "Installed workflow-exporter and its ci-observe modules"

###############################################################################
# Phase 3: Deploy Quadlet units
###############################################################################
phase 3 "Installing Quadlet units"

mkdir -p "${QUADLET_DIR}" "${SYSTEMD_USER_DIR}"

# Common units (deployed on all machines)
COMMON_UNITS=(
    "node-exporter.container"
    "haproxy-exporter.container"
)

# Central-only units
CENTRAL_UNITS=(
    "prometheus.container"
    "grafana.container"
    "alertmanager.container"
    "org-runner-exporter.container"
    "workflow-exporter.container"
    "caddy.container"
    "ci-observe-tempo210.container"
    "ci-observe-mcp.container"
)

for unit in "${COMMON_UNITS[@]}"; do
    cp "${MONITORING_REPO_DIR}/quadlet/${unit}" "${QUADLET_DIR}/${unit}"
    info "Installed ${unit}"
done

# Plain systemd units common to every machine (not Podman quadlets).
cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.service" \
   "${SYSTEMD_USER_DIR}/service-health-textfile.service"
cp "${MONITORING_REPO_DIR}/systemd/service-health-textfile.timer" \
   "${SYSTEMD_USER_DIR}/service-health-textfile.timer"
info "Installed service-health-textfile.service + .timer"

if [[ "${MODE}" == "central" ]]; then
    for unit in "${CENTRAL_UNITS[@]}"; do
        cp "${MONITORING_REPO_DIR}/quadlet/${unit}" "${QUADLET_DIR}/${unit}"
        info "Installed ${unit}"
    done

    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-trends.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-trends.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-trends.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-trends.timer"
    info "Installed ci-observe-trends.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-logs.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-logs.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-logs.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-logs.timer"
    info "Installed ci-observe-logs.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs.timer"
    info "Installed ci-observe-prs.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs-catchup.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs-catchup.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-prs-catchup.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-prs-catchup.timer"
    info "Installed ci-observe-prs-catchup.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-spans.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-spans.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-spans.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-spans.timer"
    info "Installed ci-observe-spans.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-audit.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-audit.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-audit.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-audit.timer"
    info "Installed ci-observe-audit.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-alerts.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-alerts.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-alerts.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-alerts.timer"
    info "Installed ci-observe-alerts.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage.timer"
    info "Installed ci-observe-coverage.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-recover.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-recover.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-recover.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-recover.timer"
    info "Installed ci-observe-recover.service + .timer"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage-audit.service" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage-audit.service"
    cp "${MONITORING_REPO_DIR}/systemd/ci-observe-coverage-audit.timer" \
       "${SYSTEMD_USER_DIR}/ci-observe-coverage-audit.timer"
    info "Installed ci-observe-coverage-audit.service + .timer"

    # Install the SSH tunnel template unit
    cp "${MONITORING_REPO_DIR}/systemd/monitoring-tunnel@.service" \
       "${SYSTEMD_USER_DIR}/monitoring-tunnel@.service"
    info "Installed monitoring-tunnel@.service template"
    configure_monitoring_app
fi

systemctl --user daemon-reload
if [[ "${MODE}" == "central" ]]; then
    systemctl --user enable ci-observe-trends.timer
    systemctl --user enable ci-observe-logs.timer
    systemctl --user enable ci-observe-prs.timer
    systemctl --user enable ci-observe-prs-catchup.timer
    systemctl --user enable ci-observe-spans.timer
    systemctl --user enable ci-observe-audit.timer
    systemctl --user enable ci-observe-alerts.timer
    systemctl --user enable ci-observe-coverage.timer
    systemctl --user enable ci-observe-recover.timer
    systemctl --user enable ci-observe-coverage-audit.timer
    prepare_alertmanager_storage "${MONITORING_HOME}/data/alertmanager"
fi

###############################################################################
# Phase 4: Start services and wait for containers
###############################################################################
phase 4 "Starting services"

# Start common services. service-health-textfile.timer (not the .service --
# that's Type=oneshot, triggered by the timer, never started directly) runs
# on every machine since libvirtd/haproxy/podman.socket/runner-agent all
# exist on agents too, not just the central box.
COMMON_SERVICES=(
    "node-exporter.service"
    "haproxy-exporter.service"
    "service-health-textfile.timer"
)

CENTRAL_SERVICES=(
    "alertmanager.service"
    "prometheus.service"
    "grafana.service"
    "org-runner-exporter.service"
    "workflow-exporter.service"
    "caddy.service"
    "ci-observe-tempo210.service"
    "ci-observe-trends.timer"
    "ci-observe-logs.timer"
    "ci-observe-prs.timer"
    "ci-observe-prs-catchup.timer"
    "ci-observe-spans.timer"
    "ci-observe-audit.timer"
    "ci-observe-alerts.timer"
    "ci-observe-coverage.timer"
    "ci-observe-recover.timer"
    "ci-observe-coverage-audit.timer"
)

for svc in "${COMMON_SERVICES[@]}"; do
    echo "  Starting ${svc} ..."
    systemctl --user start "${svc}"
done

if [[ "${MODE}" == "central" ]]; then
    for svc in "${CENTRAL_SERVICES[@]}"; do
        echo "  Starting ${svc} ..."
        systemctl --user start "${svc}"
    done
    # Not in CENTRAL_SERVICES: it starts only once its secrets are in .env.
    start_mcp_if_configured
fi

# Wait for containers to be running
echo ""
echo "Waiting for containers to be healthy ..."
ALL_CONTAINERS=("node-exporter" "haproxy-exporter")
if [[ "${MODE}" == "central" ]]; then
    ALL_CONTAINERS+=("prometheus" "grafana" "alertmanager" "org-runner-exporter" "workflow-exporter" "caddy"
                     "ci-observe-tempo210")
fi

containers_ready=true
for container in "${ALL_CONTAINERS[@]}"; do
    ready=false
    for _ in $(seq 1 30); do
        if podman inspect --format '{{.State.Running}}' "${container}" 2>/dev/null | grep -q true; then
            ready=true
            break
        fi
        sleep 1
    done
    if [[ "${ready}" == "true" ]]; then
        info "${container}: running"
    else
        echo "  WARNING: ${container} not running after 30 seconds."
        containers_ready=false
    fi
done

if [[ "${containers_ready}" != "true" ]]; then
    echo ""
    echo "ERROR: Some containers did not start. Check with:"
    echo "  podman ps -a"
    echo "  podman logs <container-name>"
    exit 1
fi

###############################################################################
# Phase 5: (Central) Verify Prometheus targets
###############################################################################
if [[ "${MODE}" == "central" ]]; then
    phase 5 "Verifying Prometheus targets"

    # Give Prometheus a moment to perform its first scrape
    sleep 5

    if command -v curl &>/dev/null && command -v jq &>/dev/null; then
        targets_json=$(curl -sf http://127.0.0.1:9091/api/v1/targets 2>/dev/null || echo "")
        if [[ -n "${targets_json}" ]]; then
            up_count=$(echo "${targets_json}" | jq '[.data.activeTargets[] | select(.health == "up")] | length' 2>/dev/null || echo "0")
            total_count=$(echo "${targets_json}" | jq '.data.activeTargets | length' 2>/dev/null || echo "0")
            info "Prometheus targets: ${up_count}/${total_count} UP"

            if [[ "${up_count}" -lt "${total_count}" ]]; then
                echo ""
                echo "  Targets not yet UP (may need SSH tunnels or time to connect):"
                echo "${targets_json}" | jq -r '.data.activeTargets[] | select(.health != "up") | "    \(.labels.job) (\(.scrapeUrl)) - \(.health)"' 2>/dev/null || true
            fi
        else
            info "Could not query Prometheus API -- it may still be starting."
        fi
    else
        info "curl/jq not available -- skipping target verification."
    fi

    ###########################################################################
    # Phase 6: Test Alertmanager
    ###########################################################################
    phase 6 "Testing Alertmanager connectivity"

    if command -v curl &>/dev/null; then
        am_status=$(curl -sf http://127.0.0.1:9093/-/healthy 2>/dev/null || echo "")
        if [[ -n "${am_status}" ]]; then
            info "Alertmanager is healthy."
        else
            info "Alertmanager not responding -- it may still be starting."
        fi
    else
        info "curl not available -- skipping Alertmanager test."
    fi
fi

###############################################################################
# Phase 7: Enable linger and systemd services
###############################################################################
if [[ "${MODE}" == "central" ]]; then
    phase_num=7
else
    phase_num=5
fi
phase ${phase_num} "Enabling loginctl linger"

# Linger must be on: without it the entire user-level stack dies when the
# deploying user logs out. A failure here is setup that did not happen.
if ! loginctl enable-linger "$(whoami)" 2>/dev/null; then
    echo "ERROR: loginctl enable-linger failed -- the monitoring stack will stop" >&2
    echo "       when this user logs out. Fix it before deploying again." >&2
    exit 1
fi

# Enable services so they survive reboots (enable_units skips the
# Quadlet-generated ones, whose boot activation is the generator's).
enable_units "${COMMON_SERVICES[@]}"
if [[ "${MODE}" == "central" ]]; then
    enable_units "${CENTRAL_SERVICES[@]}"
fi

###############################################################################
# Done
###############################################################################
echo ""
echo "============================================"
if [[ -n "${OTEL_ROUTER_UNHEALTHY:-}" ]]; then
    echo "  Setup complete, WITH A FAILURE: the otelcol-router is unhealthy," >&2
    echo "  so the deployed Caddyfile proxies OTLP to a dead upstream." >&2
    echo "  Recover it:  sudo monitoring/scripts/deploy-otelcol-router.sh" >&2
    echo "============================================" >&2
    exit 1
fi
if [[ "${MODE}" == "central" ]]; then
    echo "  Monitoring setup complete (central)!"
else
    echo "  Monitoring setup complete (agent)!"
fi
echo "============================================"
echo ""

if [[ "${MODE}" == "central" ]]; then
    echo "Services running:"
    echo "  - Prometheus:          http://127.0.0.1:9091"
    echo "  - Grafana:             http://127.0.0.1:3000"
    echo "  - Alertmanager:        http://127.0.0.1:9093"
    echo "  - node_exporter:       http://127.0.0.1:9100"
    echo "  - haproxy_exporter:    http://127.0.0.1:9104"
    echo "  - org-runner-exporter: http://127.0.0.1:9102"
    echo ""
    echo "Access Grafana via SSH tunnel:"
    echo "  ssh -L 3000:127.0.0.1:3000 -L 9091:127.0.0.1:9091 <user>@<central-host>"
    echo "  Then open http://localhost:3000"
    echo ""
    echo "Next steps:"
    echo "  1. Set GITHUB_TOKEN in ${MONITORING_HOME}/.env"
    echo "  2. Set SLACK_WEBHOOK_URL in ${MONITORING_HOME}/config/alertmanager.yml"
    echo "  3. Run monitoring-setup.sh --agent on each runner machine"
    echo "  4. Run monitoring-setup.sh --add-tunnel <host> <base_port> for each runner"
    echo "  5. Run monitoring-health-check.sh to verify"
else
    echo "Services running:"
    echo "  - node_exporter:   http://127.0.0.1:9100"
    echo ""
    echo "Next steps:"
    echo "  1. On central machine, run: monitoring-setup.sh --add-tunnel $(hostname -f) <base_port>"
    echo "  2. Verify metrics at http://127.0.0.1:9100/metrics"
fi
echo ""
