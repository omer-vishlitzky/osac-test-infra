#!/usr/bin/env bash
# vcluster-run-suite.sh -- run one OSAC E2E suite against one vcluster run.
#
# The committed flow's suite step. It takes the run name
# vcluster-run-setup.sh created (and vcluster-run-postinstall.sh finished)
# and runs pytest against the run's vcluster, with every variable the
# suites read derived from the run and the outer cluster: the run's file
# paths from .vcluster-runs/<run>, the domain from the outer cluster's
# ingress config, the admin and fixture-user passwords from the outer
# Keycloak's credentials secret, the CI certificate authority from the
# outer cert-manager, and the CLI from the OSAC_REPO checkout.
#
# Usage:
#   OSAC_REPO=/path/to/osac \
#   KUBECONFIG=/path/to/outer-kubeconfig \
#       ./scripts/vcluster-run-suite.sh RUN_NAME [SUITE_DIR] [PYTEST_ARGS...]
#
# SUITE_DIR is a suite under tests/e2e/ in OSAC_REPO, in the vmaas, caas or
# bmaas tree: vmaas/sanity (the default), caas/sanity or bmaas/sanity.
# Every argument after it goes to pytest unchanged.
#
# Environment:
#   OSAC_REPO            the osac monorepo checkout whose suites run
#                        (required, no default); its .bin/osac is the CLI
#                        the suites use, because a released binary predates
#                        the fields the branch's server returns
#   VCLUSTER_KUBECONFIG  the run's vcluster kubeconfig (default:
#                        <repo>/.vcluster-runs/RUN_NAME/kubeconfig, the file
#                        vcluster-run-setup.sh writes)
#   OUTER_KUBECONFIG     kubeconfig of the outer cluster (default:
#                        KUBECONFIG). The domain, the Keycloak credentials,
#                        the CI certificate authority and the port-forward
#                        for the vcluster API come from it; the b and c
#                        suites also read the BMH inventory and (c only) the
#                        CaaS target cluster through it
#   OUTER_DOMAIN         the outer cluster's ingress domain (default: read
#                        from ingresses.config/cluster through
#                        OUTER_KUBECONFIG)
#   OSAC_TENANT          tenant the suites act on (default: tenant1)
#   OSAC_TENANT_USER     tenant user the suites log in as (default:
#                        tenant1_user)
#
# The vcluster API is reached by the kubeconfig's server. When that server
# is a localhost port that does not answer, the script starts a
# port-forward for the run's service in the background, waits for the API
# to answer, and stops the port-forward on exit. A server that is not a
# localhost port is used as it is: the machine must resolve outer-cluster
# service names for that.
#
# See docs/vcluster-run-setup.md for the end-to-end flow.
set -euo pipefail

###############################################################################
# Constants
###############################################################################

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

# The namespace inside the vcluster the printed `make install-osac` installs
# into (NS=osac), so this is not configurable.
VCLUSTER_OSAC_NAMESPACE="osac"

# Outer-cluster namespaces, fixed by `make install-infra PLATFORM=openshift
# PROFILE=vmaas-ci NS=osac` in the osac monorepo: the shared Keycloak and
# its credentials secret, and the shared CI certificate authority.
KEYCLOAK_NAMESPACE="keycloak"
KEYCLOAK_ADMIN_SECRET="keycloak-admin-credentials"
CERT_MANAGER_NAMESPACE="cert-manager"
CI_CA_SECRET="default-ca"

# The realm client the suites' CLI and gRPC fixtures authenticate as. The
# realm itself is the run (vcluster-run-setup.sh imports it under the run
# name).
KEYCLOAK_CLIENT_ID="osac-cli"

# The run's virtual bare-metal hosts (b and c suites) live in the outer
# cluster's <run>-hosts namespace, created by scripts/vcluster-run-bmhs.sh
# and passed to the install as bmf.metal3.namespace.
BMH_NAMESPACE_SUFFIX="-hosts"

# How long to wait for a fresh port-forward to make the vcluster API
# answer (60 attempts, 2s apart: two minutes, never unbounded).
API_WAIT_ATTEMPTS=60
API_WAIT_INTERVAL=2

# The three suite trees the script maps to a run: everything under a tree
# shares the tree's environment wiring.
SUITE_TREES="vmaas caas bmaas"

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
SUITE_DIR=""
OSAC_REPO="${OSAC_REPO:-}"
VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG:-}"
OUTER_KUBECONFIG="${OUTER_KUBECONFIG:-${KUBECONFIG:-}}"
OUTER_DOMAIN="${OUTER_DOMAIN:-}"
OSAC_TENANT="${OSAC_TENANT:-tenant1}"
OSAC_TENANT_USER="${OSAC_TENANT_USER:-tenant1_user}"

KEYCLOAK_ADMIN_PASSWORD=""
KEYCLOAK_DEFAULT_USER_PASSWORD=""
CA_FILE=""

# PID of the port-forward this script started; empty when it started none,
# so the exit trap only kills what it owns.
PF_PID=""

# Temp directory for the CA copy and the port-forward log; removed on exit.
WORK_DIR="$(mktemp -d)"

cleanup() {
    if [[ -n "${PF_PID}" ]]; then
        kill "${PF_PID}" 2>/dev/null || true
        wait "${PF_PID}" 2>/dev/null || true
    fi
    rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

usage() {
    cat <<'EOF'
Usage:
  OSAC_REPO=/path/to/osac \
  KUBECONFIG=/path/to/outer-kubeconfig \
      ./scripts/vcluster-run-suite.sh RUN_NAME [SUITE_DIR] [PYTEST_ARGS...]

Runs one E2E suite against one vcluster run: the run's vcluster
kubeconfig, the outer cluster's domain, Keycloak credentials and CI
certificate authority, and the OSAC_REPO checkout's CLI and suites.

SUITE_DIR is a suite under tests/e2e/ in OSAC_REPO: vmaas/sanity (the
default), caas/sanity or bmaas/sanity. Arguments after it go to pytest.

Environment:
  OSAC_REPO            osac monorepo checkout (required)
  VCLUSTER_KUBECONFIG  the run's vcluster kubeconfig (default:
                       <repo>/.vcluster-runs/RUN_NAME/kubeconfig)
  OUTER_KUBECONFIG     outer cluster kubeconfig (default: KUBECONFIG)
  OUTER_DOMAIN         outer cluster ingress domain (default: read from
                       ingresses.config/cluster)
  OSAC_TENANT          tenant the suites act on (default: tenant1)
  OSAC_TENANT_USER     tenant user the suites log in as (default:
                       tenant1_user)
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

# Absolute form of an existing path. The suite runs with OSAC_REPO as its
# working directory, so a relative kubeconfig or checkout path handed to
# pytest would resolve somewhere else.
absolute_path() {
    local directory base
    directory="$(cd "$(dirname "$1")" && pwd -P)"
    base="$(basename "$1")"
    printf '%s/%s' "${directory%/}" "${base}"
}

###############################################################################
# Preconditions
###############################################################################

# The suite must name a suite directory under one of the three trees: the
# tree selects the extra wiring (BMH inventory, CaaS target cluster) and a
# directory that does not exist would only fail later, inside pytest.
check_suite_dir() {
    local tree="${SUITE_DIR%%/*}"
    case " ${SUITE_TREES} " in
        *" ${tree} "*)
            ;;
        *)
            die "SUITE_DIR '${SUITE_DIR}' is not under a supported suite tree: use a suite directory in ${SUITE_TREES// /, } (for example vmaas/sanity)."
            ;;
    esac
    [[ "${SUITE_DIR}" != "${tree}" ]] \
        || die "SUITE_DIR '${SUITE_DIR}' names the whole ${tree} tree; name one of its suites (for example ${tree}/sanity)."
    [[ -d "${OSAC_REPO}/tests/e2e/${SUITE_DIR}" ]] \
        || die "Suite directory ${OSAC_REPO}/tests/e2e/${SUITE_DIR} does not exist."
}

check_preconditions() {
    require_command kubectl
    require_command uv

    [[ -n "${OSAC_REPO}" ]] \
        || die "OSAC_REPO is required: point it at the osac monorepo checkout whose suites run."
    [[ -d "${OSAC_REPO}" ]] \
        || die "OSAC_REPO (${OSAC_REPO}) is not a directory."
    [[ -d "${OSAC_REPO}/tests/e2e" ]] \
        || die "OSAC_REPO (${OSAC_REPO}) is not an osac monorepo checkout: tests/e2e is missing."
    [[ -f "${OSAC_REPO}/.bin/osac" ]] \
        || die "The osac CLI ${OSAC_REPO}/.bin/osac is missing. Build the branch's CLI in the checkout; a released binary predates the fields the branch's server returns."
    [[ -x "${OSAC_REPO}/.bin/osac" ]] \
        || die "The osac CLI ${OSAC_REPO}/.bin/osac is not executable."

    [[ -n "${OUTER_KUBECONFIG}" ]] \
        || die "OUTER_KUBECONFIG (or KUBECONFIG) is required: point it at the outer cluster's kubeconfig."
    [[ -f "${OUTER_KUBECONFIG}" ]] \
        || die "OUTER_KUBECONFIG (${OUTER_KUBECONFIG}) is not a file."
    kubectl --kubeconfig "${OUTER_KUBECONFIG}" get --raw /readyz >/dev/null \
        || die "Cannot reach the outer cluster with OUTER_KUBECONFIG=${OUTER_KUBECONFIG}."

    [[ -f "${VCLUSTER_KUBECONFIG}" ]] \
        || die "The vcluster kubeconfig ${VCLUSTER_KUBECONFIG} does not exist. Point VCLUSTER_KUBECONFIG at the file vcluster-run-setup.sh wrote, or create the run first."

    OSAC_REPO="$(absolute_path "${OSAC_REPO}")"
    OUTER_KUBECONFIG="$(absolute_path "${OUTER_KUBECONFIG}")"
    VCLUSTER_KUBECONFIG="$(absolute_path "${VCLUSTER_KUBECONFIG}")"

    check_suite_dir
}

# The outer cluster's ingress domain: the run's route hostnames and the
# Keycloak URL are built from it. A vcluster has no ingresses.config, so it
# can only come from the outer cluster.
read_outer_domain() {
    if [[ -z "${OUTER_DOMAIN}" ]]; then
        OUTER_DOMAIN="$(kubectl --kubeconfig "${OUTER_KUBECONFIG}" \
            get ingresses.config/cluster -o jsonpath='{.spec.domain}')" \
            || die "Cannot read ingresses.config/cluster from the outer cluster. Set OUTER_DOMAIN to the domain the run setup printed."
    fi
    [[ -n "${OUTER_DOMAIN}" ]] \
        || die "The outer cluster's ingress config has no domain. Set OUTER_DOMAIN to the domain the run setup printed."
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
    encoded="$(kubectl --kubeconfig "${OUTER_KUBECONFIG}" \
        --namespace "${namespace}" get secret "${secret_name}" \
        -o jsonpath="{.data.${key//./\\.}}")" \
        || die "Cannot read secret ${secret_name} in namespace ${namespace} of the outer cluster. Was make install-infra run with PROFILE=vmaas-ci?"
    [[ -n "${encoded}" ]] \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} is empty."
    value="$(printf '%s' "${encoded}" | base64 -d)" \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} is not valid base64."
    [[ -n "${value}" ]] \
        || die "Key '${key}' of secret ${secret_name} in namespace ${namespace} decodes to an empty value."
    printf '%s' "${value}"
}

# The master-realm admin password the suite's organization-membership
# fixture logs in with, and the realm users' password the JWT fixtures use.
# The run setup sets every fixture user's password to the secret's
# default-user-password, so OSAC_JWT_PASSWORD is that key, not a constant.
read_keycloak_credentials() {
    KEYCLOAK_ADMIN_PASSWORD="$(read_outer_secret_key \
        "${KEYCLOAK_NAMESPACE}" "${KEYCLOAK_ADMIN_SECRET}" admin-password)"
    KEYCLOAK_DEFAULT_USER_PASSWORD="$(read_outer_secret_key \
        "${KEYCLOAK_NAMESPACE}" "${KEYCLOAK_ADMIN_SECRET}" default-user-password)"
}

# Python-based probes (metering URL checks) verify TLS against the lab CA,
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
    kubectl --kubeconfig "${OUTER_KUBECONFIG}" \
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
# not answer, start the forward the run needs. Any other unreachable server
# is a DNS or connectivity problem this script cannot fix, so it fails
# instead of guessing.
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
            die "Cannot reach the vcluster API at ${server}. This machine must resolve outer-cluster service names; alternatively point VCLUSTER_KUBECONFIG at a kubeconfig whose server is a localhost port-forward."
            ;;
    esac
}

###############################################################################
# Suite environment
###############################################################################

# The variables the suites read today. Every one is derived from the run,
# the outer cluster or OSAC_REPO: no POC path and no hardcoded domain.
export_suite_environment() {
    # The vcluster is the hub the suites talk to; the outer cluster owns the
    # workload cluster (VMs), the BMH inventory and the CaaS target cluster.
    export KUBECONFIG="${VCLUSTER_KUBECONFIG}"
    export OSAC_HUB_KUBECONFIG="${VCLUSTER_KUBECONFIG}"
    export OSAC_VM_KUBECONFIG="${OUTER_KUBECONFIG}"

    export OSAC_NAMESPACE="${VCLUSTER_OSAC_NAMESPACE}"
    export OSAC_CLUSTER_DOMAIN="${OUTER_DOMAIN}"
    export OSAC_FULFILLMENT_ADDRESS="fulfillment-api-${RUN_NAME}.${OUTER_DOMAIN}:443"
    export OSAC_FULFILLMENT_PRIVATE_ADDRESS="fulfillment-internal-api-${RUN_NAME}.${OUTER_DOMAIN}:443"

    # The shared Keycloak serves the run's realm; the setup imported it
    # under the run name.
    export OSAC_KEYCLOAK_URL="https://keycloak-keycloak.${OUTER_DOMAIN}"
    export OSAC_KEYCLOAK_REALM="${RUN_NAME}"
    export OSAC_KEYCLOAK_CLIENT_ID="${KEYCLOAK_CLIENT_ID}"
    export OSAC_KEYCLOAK_ADMIN_PASSWORD="${KEYCLOAK_ADMIN_PASSWORD}"
    export OSAC_JWT_PASSWORD="${KEYCLOAK_DEFAULT_USER_PASSWORD}"

    # The run id scopes tenant StorageClass resolution and teardown on a
    # shared outer cluster (the storage-tier check reads OSAC_INSTANCE_ID).
    export OSAC_INSTANCE_ID="${RUN_NAME}"

    export METERING_ADAPTER_URL="https://osac-metering-echo-adapter-${RUN_NAME}.${OUTER_DOMAIN}"
    export SSL_CERT_FILE="${CA_FILE}"
    export OSAC_CLI_PATH="${OSAC_REPO}/.bin/osac"
    export OSAC_TENANT
    export OSAC_TENANT_USER

    # The b and c suites order resources against the run's virtual
    # bare-metal hosts, which live in the outer cluster's <run>-hosts
    # namespace; c additionally watches the outer cluster as its target.
    case "${SUITE_DIR%%/*}" in
        bmaas|caas)
            export OSAC_BMH_KUBECONFIG="${OUTER_KUBECONFIG}"
            export OSAC_BMH_NAMESPACE="${RUN_NAME}${BMH_NAMESPACE_SUFFIX}"
            ;;
    esac
    case "${SUITE_DIR%%/*}" in
        caas)
            export OSAC_TARGET_KUBECONFIG="${OUTER_KUBECONFIG}"
            ;;
    esac
}

print_run_summary() {
    echo "Running suite ${SUITE_DIR} against run ${RUN_NAME}."
    echo "  checkout:       ${OSAC_REPO}"
    echo "  vcluster:       ${VCLUSTER_KUBECONFIG}"
    echo "  outer cluster:  ${OUTER_KUBECONFIG}"
    echo "  domain:         ${OUTER_DOMAIN}"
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
                die "Unknown option: $1. Put pytest arguments after the run name and suite directory."
                ;;
            *)
                break
                ;;
        esac
    done

    if [[ $# -eq 0 ]]; then
        usage >&2
        exit 1
    fi
    RUN_NAME="$1"
    shift
    # The same rule the setup uses: 1-12 lowercase letters and digits. The
    # name is part of the namespace, the realm and every route hostname.
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."

    SUITE_DIR="vmaas/sanity"
    if [[ $# -gt 0 && "$1" != -* ]]; then
        SUITE_DIR="$1"
        shift
    fi

# Refuse to test an install that did not finish. Helm marks a release
# deployed only after every post-install hook succeeds. A pending or failed
# release means a hook did not complete (the AAP stage, for example); the
# suites would then fail in setup and read as test failures.
check_release_deployed() {
    local status
    status="$(helm --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        status osac -o json 2>/dev/null \
        | python3 -c 'import json,sys; print(json.load(sys.stdin)["info"]["status"])' 2>/dev/null)" || status=""
    if [[ "${status}" != "deployed" ]]; then
        echo "INFRASTRUCTURE FAILURE: the OSAC release in run ${RUN_NAME} is '${status:-missing}', not 'deployed'." >&2
        echo "An install hook did not finish. Do not read the suite result as a product failure." >&2
        exit 3
    fi
}

    VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG:-${REPO_ROOT}/.vcluster-runs/${RUN_NAME}/kubeconfig}"

    check_preconditions
    check_release_deployed
    read_outer_domain
    read_keycloak_credentials
    fetch_ci_ca
    ensure_vcluster_api
    export_suite_environment
    print_run_summary

    # The venv is shared between concurrent suite runs: sync once here, then
    # run with --no-sync so they cannot race on .venv creation. Do not exec:
    # the EXIT trap has to stop the port-forward after pytest returns, and
    # pytest's exit status is this script's.
    cd "${OSAC_REPO}"
    uv sync --quiet
    uv run --no-sync pytest "tests/e2e/${SUITE_DIR}/" "$@"
}

main "$@"
