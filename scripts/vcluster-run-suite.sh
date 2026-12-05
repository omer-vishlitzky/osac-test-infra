#!/usr/bin/env bash
# vcluster-run-suite.sh -- run one OSAC E2E suite tree against one vcluster
# run (OSAC-7085).
#
# The suite step of the thin vcluster E2E CI workflow: it takes the run
# `make vcluster-up` created and the osac checkout the workflow cloned,
# and runs pytest against the run's vcluster with every variable the
# suites read derived from the run, the outer cluster or the checkout --
# no hardcoded domain, no fallback password. Ported from the verified lab
# runner (the vcluster-run-suite.sh of the abandoned PR #854 harness).
#
# Usage:
#   KUBECONFIG=<run vcluster kubeconfig> \
#   REMOTE_KUBECONFIG=<outer cluster kubeconfig> \
#       ./scripts/vcluster-run-suite.sh RUN SUITE OSAC_CHECKOUT
#
#   RUN           the vcluster run name (^[a-z0-9]{1,12}$), the id the
#                 run's namespace, Keycloak realm and route hostnames
#                 carry
#   SUITE         the suite tree under tests/e2e/ of OSAC_CHECKOUT:
#                 vmaas, bmaas or caas
#   OSAC_CHECKOUT the osac monorepo checkout: its tests/e2e/<SUITE>/ runs,
#                 its osac-installer/.vcluster-runs/<RUN>/ holds the run's
#                 files, and its .bin/osac is the CLI the suites invoke
#                 (built here when missing -- a released binary predates
#                 the fields the branch's server returns)
#
# Environment:
#   KUBECONFIG        the run's vcluster kubeconfig, the hub the suites
#                     talk to (required)
#   REMOTE_KUBECONFIG the outer cluster's kubeconfig (required): the
#                     workload cluster, the Keycloak credentials, the CI
#                     certificate authority and, for bmaas/caas, the BMH
#                     inventory
#   CLUSTER_DOMAIN    the outer cluster's ingress domain (default: read
#                     from ingresses.config/cluster through
#                     REMOTE_KUBECONFIG)
#   TEST_FILTER       pytest -k expression (optional)
#   TEST_MARKER       pytest -m expression (optional)
#   OSAC_TENANT       tenant the suites act on (default: tenant1)
#   OSAC_TENANT_USER  tenant user the suites log in as (default: tenant1_user)
#
# The vcluster API is reached by the kubeconfig's server. When that
# server is a localhost port that does not answer, the script starts a
# port-forward for the run's service in the background, waits for the
# API to answer, and stops the port-forward on exit (reviving it between
# the pre-applied Tenant creates, which a dropped forward used to kill).
# A server that is not a localhost port is used as it is: the machine
# must resolve outer-cluster service names for that.
set -euo pipefail

###############################################################################
# Constants
###############################################################################

# The namespace inside the vcluster `make install-osac` installs into
# (NS=osac), so this is not configurable.
VCLUSTER_OSAC_NAMESPACE="osac"

# Outer-cluster namespaces and objects, fixed by the outer cluster's
# `make install-infra ... PROFILE=full-ci`: the shared Keycloak and its
# credentials secret, and the shared CI certificate authority.
KEYCLOAK_NAMESPACE="keycloak"
KEYCLOAK_ADMIN_SECRET="keycloak-admin-credentials"
CERT_MANAGER_NAMESPACE="cert-manager"
CI_CA_SECRET="default-ca"

# The realm client the suites' CLI and gRPC fixtures authenticate as. The
# realm itself is the run (vcluster-up imports it under the run name).
KEYCLOAK_CLIENT_ID="osac-cli"

# The run's virtual bare-metal hosts (bmaas/caas) live in the outer
# cluster's <run>-hosts namespace, passed to the install as
# bmf.metal3.namespace.
BMH_NAMESPACE_SUFFIX="-hosts"

# How long to wait for a fresh port-forward to make the vcluster API
# answer (60 attempts, 2s apart: two minutes, never unbounded), and how
# many times to retry each pre-applied Tenant create.
API_WAIT_ATTEMPTS=60
API_WAIT_INTERVAL=2
TENANT_APPLY_ATTEMPTS=5

# The three suite trees this script maps to a run: everything under a
# tree shares the tree's environment wiring.
SUITE_TREES="vmaas bmaas caas"

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
SUITE=""
OSAC_CHECKOUT=""
OSAC_INSTALLER_DIR=""
RUN_DIR=""

REMOTE_KUBECONFIG="${REMOTE_KUBECONFIG:-}"
CLUSTER_DOMAIN="${CLUSTER_DOMAIN:-}"
TEST_FILTER="${TEST_FILTER:-}"
TEST_MARKER="${TEST_MARKER:-}"
OSAC_TENANT="${OSAC_TENANT:-tenant1}"
OSAC_TENANT_USER="${OSAC_TENANT_USER:-tenant1_user}"

# Set in check_preconditions from KUBECONFIG (the run's vcluster
# kubeconfig) and the checkout layout.
VCLUSTER_KUBECONFIG=""

KEYCLOAK_ADMIN_PASSWORD=""
KEYCLOAK_DEFAULT_USER_PASSWORD=""
CA_FILE=""

# PID of the port-forward this script started; empty when it started
# none, so the exit trap only kills what it owns.
PF_PID=""

# Temp directory for the CA copy and the port-forward log; removed on
# exit. Not the run dir: the junit XML must survive this script.
WORK_DIR="$(mktemp -d)"

cleanup() {
    if [[ -n "${PF_PID}" ]]; then
        kill "${PF_PID}" 2>/dev/null || echo "WARNING: the port-forward (pid ${PF_PID}) was already gone." >&2
        wait "${PF_PID}" 2>/dev/null || true
    fi
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=<run vcluster kubeconfig> \
  REMOTE_KUBECONFIG=<outer cluster kubeconfig> \
      ./scripts/vcluster-run-suite.sh RUN SUITE OSAC_CHECKOUT

Runs one E2E suite tree against one vcluster run: the run's vcluster
kubeconfig, the outer cluster's domain, Keycloak credentials and CI
certificate authority, and the OSAC_CHECKOUT's CLI and suites.

SUITE is a tree under tests/e2e/ in OSAC_CHECKOUT: vmaas, bmaas or caas.

Environment:
  KUBECONFIG         the run's vcluster kubeconfig (required)
  REMOTE_KUBECONFIG  the outer cluster's kubeconfig (required)
  CLUSTER_DOMAIN     the outer cluster's ingress domain (default: read
                     from ingresses.config/cluster)
  TEST_FILTER        pytest -k expression (optional)
  TEST_MARKER        pytest -m expression (optional)
  OSAC_TENANT        tenant the suites act on (default: tenant1)
  OSAC_TENANT_USER   tenant user the suites log in as (default: tenant1_user)
EOF
}

die() {
    echo "ERROR: $*" >&2
    exit 1
}

require_command() {
    local command_name="$1"
    command -v "${command_name}" >/dev/null 2>&1 \
        || die "${command_name} is not installed or not in PATH; install it and rerun."
}

# Absolute form of an existing path. The suite runs with OSAC_CHECKOUT as
# its working directory, so a relative kubeconfig or checkout path handed
# to pytest would resolve somewhere else.
absolute_path() {
    local directory base
    directory="$(cd "$(dirname "$1")" && pwd -P)"
    base="$(basename "$1")"
    printf '%s/%s' "${directory%/}" "${base}"
}

###############################################################################
# Preconditions
###############################################################################

check_preconditions() {
    require_command kubectl
    require_command helm
    require_command uv
    require_command python3

    [[ -n "${OSAC_CHECKOUT}" ]] \
        || die "OSAC_CHECKOUT (the third argument) is required: point it at the osac monorepo checkout whose suites run."
    [[ -d "${OSAC_CHECKOUT}/tests/e2e" ]] \
        || die "${OSAC_CHECKOUT} is not an osac monorepo checkout: tests/e2e is missing."
    [[ -d "${OSAC_CHECKOUT}/tests/e2e/${SUITE}" ]] \
        || die "Suite directory tests/e2e/${SUITE} does not exist in ${OSAC_CHECKOUT}."

    # The run's files land under the installer directory make vcluster-up
    # ran from: osac-installer/ inside the monorepo, or the checkout
    # itself for a standalone installer repository.
    if [[ -d "${OSAC_CHECKOUT}/osac-installer" ]]; then
        OSAC_INSTALLER_DIR="${OSAC_CHECKOUT}/osac-installer"
    else
        OSAC_INSTALLER_DIR="${OSAC_CHECKOUT}"
    fi
    RUN_DIR="${OSAC_INSTALLER_DIR}/.vcluster-runs/${RUN_NAME}"

    [[ -n "${KUBECONFIG}" ]] \
        || die "KUBECONFIG is required: point it at the run's vcluster kubeconfig."
    [[ -f "${KUBECONFIG}" ]] \
        || die "KUBECONFIG (${KUBECONFIG}) is not a file. Point it at the kubeconfig make vcluster-up wrote (${RUN_DIR}/kubeconfig)."
    VCLUSTER_KUBECONFIG="${KUBECONFIG}"

    [[ -n "${REMOTE_KUBECONFIG}" ]] \
        || die "REMOTE_KUBECONFIG is required: point it at the outer cluster's kubeconfig."
    [[ -f "${REMOTE_KUBECONFIG}" ]] \
        || die "REMOTE_KUBECONFIG (${REMOTE_KUBECONFIG}) is not a file."
    kubectl --kubeconfig "${REMOTE_KUBECONFIG}" get --raw /readyz >/dev/null \
        || die "Cannot reach the outer cluster with REMOTE_KUBECONFIG=${REMOTE_KUBECONFIG}."

    OSAC_CHECKOUT="$(absolute_path "${OSAC_CHECKOUT}")"
    REMOTE_KUBECONFIG="$(absolute_path "${REMOTE_KUBECONFIG}")"
    VCLUSTER_KUBECONFIG="$(absolute_path "${VCLUSTER_KUBECONFIG}")"
    mkdir -p "${RUN_DIR}"
}

# The outer cluster's ingress domain: the run's route hostnames and the
# Keycloak URL are built from it. A vcluster has no ingresses.config, so
# it can only come from the outer cluster.
read_cluster_domain() {
    if [[ -z "${CLUSTER_DOMAIN}" ]]; then
        CLUSTER_DOMAIN="$(kubectl --kubeconfig "${REMOTE_KUBECONFIG}" \
            get ingresses.config/cluster -o jsonpath='{.spec.domain}')" \
            || die "Cannot read ingresses.config/cluster from the outer cluster. Set CLUSTER_DOMAIN to the outer cluster's ingress domain."
    fi
    [[ -n "${CLUSTER_DOMAIN}" ]] \
        || die "The outer cluster's ingress config has no domain. Set CLUSTER_DOMAIN to the outer cluster's ingress domain."
}

###############################################################################
# Outer-cluster credentials
###############################################################################

# Print one key of a secret from the outer cluster, base64-decoded. Fails
# loudly when the secret, the key or its value is missing: no fallback
# password is ever assumed.
read_outer_secret_key() {
    local namespace="$1" secret_name="$2" key="$3"
    local encoded value
    encoded="$(kubectl --kubeconfig "${REMOTE_KUBECONFIG}" \
        --namespace "${namespace}" get secret "${secret_name}" \
        -o jsonpath="{.data.${key//./\\.}}")" \
        || die "Cannot read secret ${secret_name} in namespace ${namespace} of the outer cluster. Was the outer cluster prepared with the installer's full-ci infra profile?"
    [[ -n "${encoded}" ]] \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} is empty."
    value="$(printf '%s' "${encoded}" | base64 -d)" \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} is not valid base64."
    [[ -n "${value}" ]] \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} decodes to an empty value."
    printf '%s' "${value}"
}

# The master-realm admin password the suite's organization-membership
# fixture logs in with, and the realm users' password the JWT fixtures
# use. The run setup sets every fixture user's password to the secret's
# default-user-password, so OSAC_JWT_PASSWORD is that key, not a constant.
read_keycloak_credentials() {
    KEYCLOAK_ADMIN_PASSWORD="$(read_outer_secret_key \
        "${KEYCLOAK_NAMESPACE}" "${KEYCLOAK_ADMIN_SECRET}" admin-password)"
    KEYCLOAK_DEFAULT_USER_PASSWORD="$(read_outer_secret_key \
        "${KEYCLOAK_NAMESPACE}" "${KEYCLOAK_ADMIN_SECRET}" default-user-password)"
}

# Python-based probes (metering URL checks) verify TLS against the CI CA,
# which only exists on the outer cluster's cert-manager. Copy it out before
# anything switches kubeconfig to the vcluster.
fetch_ci_ca() {
    CA_FILE="${WORK_DIR}/${CI_CA_SECRET}.ca.crt"
    read_outer_secret_key "${CERT_MANAGER_NAMESPACE}" "${CI_CA_SECRET}" \
        ca.crt >"${CA_FILE}"
    [[ -s "${CA_FILE}" ]] \
        || die "The CI certificate authority written to ${CA_FILE} is empty."
}

###############################################################################
# vcluster API reachability
###############################################################################

api_reachable() {
    kubectl --kubeconfig "${VCLUSTER_KUBECONFIG}" get namespace default \
        >/dev/null 2>&1
}

# Start a port-forward for the run's vcluster API service and wait, with a
# bounded number of attempts, until the kubeconfig's localhost port
# answers. The forward is killed by the EXIT trap.
start_api_port_forward() {
    local port="$1"
    echo "Starting a port-forward to vcluster service ${RUN_NAME} in namespace vc-${RUN_NAME} (local port ${port})."
    kubectl --kubeconfig "${REMOTE_KUBECONFIG}" \
        --namespace "vc-${RUN_NAME}" \
        port-forward "svc/${RUN_NAME}" "${port}:443" \
        >"${WORK_DIR}/port-forward.log" 2>&1 &
    PF_PID=$!
    for _ in $(seq 1 "${API_WAIT_ATTEMPTS}"); do
        if api_reachable; then
            echo "The vcluster API answers on localhost port ${port} (port-forward pid ${PF_PID})."
            return 0
        fi
        if ! kill -0 "${PF_PID}" 2>/dev/null; then
            sed 's/^/  /' "${WORK_DIR}/port-forward.log" >&2
            die "The port-forward (pid ${PF_PID}) exited before the vcluster API answered; see its log above."
        fi
        sleep "${API_WAIT_INTERVAL}"
    done
    sed 's/^/  /' "${WORK_DIR}/port-forward.log" >&2
    die "The port-forward did not make the vcluster API answer within $((API_WAIT_ATTEMPTS * API_WAIT_INTERVAL))s. Check that the run's vcluster is up (kubectl --namespace vc-${RUN_NAME} get pods) and that nothing else holds local port ${port}."
}

# Ensure the vcluster API is reachable. When the kubeconfig's server is a
# localhost port (a kubeconfig rewritten for a port-forward) and it does
# not answer, start the forward the run needs. Any other unreachable
# server is a DNS or connectivity problem this script cannot fix, so it
# fails instead of guessing.
ensure_vcluster_api() {
    if api_reachable; then
        return 0
    fi

    local server host_port host port
    server="$(kubectl --kubeconfig "${VCLUSTER_KUBECONFIG}" config view \
        --minify -o jsonpath='{.clusters[0].cluster.server}')" \
        || die "Cannot read the server URL from ${VCLUSTER_KUBECONFIG}."
    [[ -n "${server}" ]] \
        || die "The vcluster kubeconfig ${VCLUSTER_KUBECONFIG} names no server URL."
    host_port="${server#*://}"
    host_port="${host_port%%/*}"
    [[ "${host_port}" == *:* ]] \
        || die "The vcluster kubeconfig's server ${server} carries no port; cannot derive a port-forward."
    host="${host_port%:*}"
    port="${host_port##*:}"
    [[ "${port}" =~ ^[0-9]+$ ]] \
        || die "Cannot parse a port from the vcluster kubeconfig's server ${server}."

    case "${host}" in
        localhost|127.0.0.1|"[::1]")
            start_api_port_forward "${port}"
            ;;
        *)
            die "Cannot reach the vcluster API at ${server}. This machine must resolve outer-cluster service names; alternatively point KUBECONFIG at a kubeconfig whose server is a localhost port-forward."
            ;;
    esac
}

# Revive the API connection between the Tenant pre-applies: a dropped
# port-forward used to kill the whole suite there (the API forward's
# keepalive restarts take a couple of seconds under load). Only restarts
# a forward this script owns; an unreachable non-localhost server fails
# loudly instead.
revive_api_connection() {
    if api_reachable; then
        return 0
    fi
    if [[ -n "${PF_PID}" ]]; then
        kill "${PF_PID}" 2>/dev/null \
            || echo "WARNING: the port-forward (pid ${PF_PID}) was already gone." >&2
        wait "${PF_PID}" 2>/dev/null || true
        PF_PID=""
    fi
    ensure_vcluster_api
}

# An aborted install leaves part of OSAC working, so its gaps would
# surface as test failures. Refuse to run a suite unless the release is
# deployed.
check_release_deployed() {
    local deployed
    deployed="$(helm list --kubeconfig "${VCLUSTER_KUBECONFIG}" \
        --namespace "${VCLUSTER_OSAC_NAMESPACE}" --deployed --short --filter '^osac$')" \
        || die "Cannot list the Helm releases in the run's vcluster."
    [[ "${deployed}" == "osac" ]] \
        || die "No deployed osac release in namespace ${VCLUSTER_OSAC_NAMESPACE} of the run's vcluster: the install failed or has not finished. This is an infrastructure failure, not a test failure; see helm status osac --namespace ${VCLUSTER_OSAC_NAMESPACE} --kubeconfig ${VCLUSTER_KUBECONFIG}."
}

###############################################################################
# Tenant pre-apply and the CLI
###############################################################################

# The E2E workflows apply the install-namespace and shared Tenant CRs
# between install and test (see the cluster_tenants fixture note in
# tests/e2e/conftest.py). Without this, the xdist workers race the same
# two creates and the losers fail their whole session. Apply them once,
# serially, before pytest starts, retrying around a revivable API
# connection.
apply_tenant_crs() {
    local tenant attempt
    for tenant in osac shared; do
        for attempt in $(seq 1 "${TENANT_APPLY_ATTEMPTS}"); do
            if printf 'apiVersion: osac.openshift.io/v1alpha1\nkind: Tenant\nmetadata:\n  name: %s\n  namespace: %s\nspec: {}\n' \
                "${tenant}" "${VCLUSTER_OSAC_NAMESPACE}" \
                | kubectl --kubeconfig "${VCLUSTER_KUBECONFIG}" apply -f - >/dev/null; then
                echo "Tenant '${tenant}' applied."
                continue 2
            fi
            echo "Tenant '${tenant}' apply failed (attempt ${attempt}/${TENANT_APPLY_ATTEMPTS}); reviving the API connection." >&2
            revive_api_connection
            sleep 10
        done
        die "Could not apply Tenant '${tenant}' after ${TENANT_APPLY_ATTEMPTS} attempts; the vcluster API is not staying reachable."
    done
}

# The suites invoke the checkout's own CLI: a released binary predates the
# fields the branch's server returns. Use the checked-in build when it is
# there; otherwise build it the way the monorepo's Containerfile does
# (go build ./cmd/osac from the workspace root), failing loudly when
# neither is possible. The result lands in OSAC_CLI_PATH.
ensure_osac_cli() {
    local cli="${OSAC_CHECKOUT}/.bin/osac"
    if [[ -x "${cli}" ]]; then
        echo "Using the existing osac CLI at ${cli}."
        OSAC_CLI_PATH="${cli}"
        return 0
    fi
    require_command go
    echo "Building the branch's osac CLI into ${cli}..."
    (cd "${OSAC_CHECKOUT}" && go build -o .bin/osac ./fulfillment-service/cmd/osac) \
        || die "Cannot build the osac CLI from ${OSAC_CHECKOUT} (go build ./fulfillment-service/cmd/osac). Fix the build and rerun."
    [[ -x "${cli}" ]] \
        || die "go build reported success but ${cli} is not an executable file."
    OSAC_CLI_PATH="${cli}"
}

###############################################################################
# Suite environment
###############################################################################

# The variables the suites read today. Every one is derived from the run,
# the outer cluster or the checkout: no hardcoded domain and no fallback
# password.
export_suite_environment() {
    # The vcluster is the hub the suites talk to; the outer cluster owns
    # the workload cluster (VMs), the BMH inventory and the CaaS target
    # cluster.
    export KUBECONFIG="${VCLUSTER_KUBECONFIG}"
    export OSAC_VM_KUBECONFIG="${REMOTE_KUBECONFIG}"
    export OSAC_INSTANCE_ID="${RUN_NAME}"

    export OSAC_NAMESPACE="${VCLUSTER_OSAC_NAMESPACE}"
    export OSAC_CLUSTER_DOMAIN="${CLUSTER_DOMAIN}"
    export OSAC_FULFILLMENT_ADDRESS="fulfillment-api-${RUN_NAME}.${CLUSTER_DOMAIN}:443"
    export OSAC_FULFILLMENT_PRIVATE_ADDRESS="fulfillment-internal-api-${RUN_NAME}.${CLUSTER_DOMAIN}:443"

    # The shared Keycloak serves the run's realm; vcluster-up imported it
    # under the run name.
    export OSAC_KEYCLOAK_URL="https://keycloak-keycloak.${CLUSTER_DOMAIN}"
    export OSAC_KEYCLOAK_REALM="${RUN_NAME}"
    export OSAC_KEYCLOAK_CLIENT_ID="${KEYCLOAK_CLIENT_ID}"
    export OSAC_KEYCLOAK_ADMIN_PASSWORD="${KEYCLOAK_ADMIN_PASSWORD}"
    export OSAC_JWT_PASSWORD="${KEYCLOAK_DEFAULT_USER_PASSWORD}"

    export METERING_ADAPTER_URL="https://osac-metering-echo-adapter-${RUN_NAME}.${CLUSTER_DOMAIN}"
    export SSL_CERT_FILE="${CA_FILE}"
    export OSAC_TENANT
    export OSAC_TENANT_USER

    # The bmaas and caas suites order resources against the run's virtual
    # bare-metal hosts, which live in the outer cluster's <run>-hosts
    # namespace.
    case "${SUITE}" in
        bmaas|caas)
            export OSAC_BMH_KUBECONFIG="${REMOTE_KUBECONFIG}"
            export OSAC_BMH_NAMESPACE="${RUN_NAME}${BMH_NAMESPACE_SUFFIX}"
            ;;
    esac
}

print_run_summary() {
    echo "Running suite ${SUITE} against run ${RUN_NAME}."
    echo "  checkout:       ${OSAC_CHECKOUT}"
    echo "  vcluster:       ${VCLUSTER_KUBECONFIG}"
    echo "  outer cluster:  ${REMOTE_KUBECONFIG}"
    echo "  domain:         ${CLUSTER_DOMAIN}"
    echo "  keycloak realm: ${RUN_NAME}"
    echo "  tenant:         ${OSAC_TENANT} (user ${OSAC_TENANT_USER})"
}

###############################################################################
# Main
###############################################################################

main() {
    while [[ $# -gt 0 ]]; do
        case "$1" in
            -h|--help)
                usage
                exit 0
                ;;
            --)
                shift
                break
                ;;
            -*)
                die "Unknown option: $1. This script takes RUN SUITE OSAC_CHECKOUT; pytest is not configurable through it."
                ;;
            *)
                break
                ;;
        esac
    done

    if [[ $# -ne 3 ]]; then
        usage >&2
        exit 1
    fi
    RUN_NAME="$1"
    SUITE="$2"
    OSAC_CHECKOUT="$3"

    # The same rule the run setup uses: 1-12 lowercase letters and digits.
    # The name is part of the namespace, the realm and every route
    # hostname.
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."
    case " ${SUITE_TREES} " in
        *" ${SUITE} "*)
            ;;
        *)
            die "SUITE '${SUITE}' is not a supported suite tree: use one of ${SUITE_TREES// /, }. Sub-suites are selected with TEST_MARKER or TEST_FILTER."
            ;;
    esac

    check_preconditions
    read_cluster_domain
    read_keycloak_credentials
    fetch_ci_ca
    ensure_vcluster_api
    check_release_deployed
    apply_tenant_crs
    export_suite_environment
    ensure_osac_cli
    export OSAC_CLI_PATH
    print_run_summary

    # Arrays, not plain strings: TEST_FILTER and TEST_MARKER can be
    # compound pytest expressions, and unquoted string expansion below
    # would word-split them into separate arguments.
    FILTER_ARGS=()
    if [[ -n "${TEST_FILTER}" ]]; then
        FILTER_ARGS=(-k "${TEST_FILTER}")
    fi
    MARKER_ARGS=()
    if [[ -n "${TEST_MARKER}" ]]; then
        MARKER_ARGS=(-m "${TEST_MARKER}")
    fi

    # Sync once here, then run with --no-sync so a second invocation of
    # this script against the same checkout cannot race the .venv
    # creation. Do not exec: the EXIT trap has to stop the port-forward
    # after pytest returns, and pytest's exit status is this script's.
    cd "${OSAC_CHECKOUT}"
    uv sync --quiet
    set +e
    uv run --no-sync pytest "tests/e2e/${SUITE}/" \
        --junitxml="${RUN_DIR}/junit.xml" \
        -q --tb=line "${FILTER_ARGS[@]}" "${MARKER_ARGS[@]}"
    pytest_status=$?
    set -e
    exit "${pytest_status}"
}

main "$@"
