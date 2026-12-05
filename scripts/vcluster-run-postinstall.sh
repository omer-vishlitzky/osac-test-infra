#!/usr/bin/env bash
# vcluster-run-postinstall.sh -- complete one OSAC E2E run's wiring after
# `make install-osac` has installed OSAC into the run's vcluster.
#
# The install leaves three things that only exist in a full (osac-infra)
# install, because a vcluster run does not install osac-infra:
#
#   1. OpenBao: the run's namespace, JWT auth at path `jwt`, the
#      `lifecycle` policy, and the JWT auth config/role that trust the
#      run's Keycloak realm. Without them the fulfillment service cannot
#      provision a tenant's OpenBao namespace.
#   2. The outer cluster's `openshift-service-ca.crt` ConfigMap in the
#      vcluster's osac namespace, for the pods that mount it under the
#      OpenShift convention.
#   3. The unprefixed `fulfillment-controller-credentials` Secret in the
#      vcluster, copied from the run's prefixed
#      `<run>-fulfillment-controller-credentials`. The AAP job pods read
#      the literal unprefixed name.
#
# Every step is idempotent: it converges an existing object instead of
# failing on it, and it fails loudly (nonzero exit, no fallback) when a
# precondition is missing or a write cannot be verified.
#
# Usage:
#   KUBECONFIG=/path/to/outer-kubeconfig \
#       ./scripts/vcluster-run-postinstall.sh RUN_NAME
#
# Environment:
#   KUBECONFIG            kubeconfig of the outer cluster (required)
#   VCLUSTER_KUBECONFIG   kubeconfig of the run's vcluster (default:
#                         <repo>/.vcluster-runs/RUN_NAME/kubeconfig, the
#                         file vcluster-run-setup.sh writes)
#   OUTER_DOMAIN          the outer cluster's ingress domain, used to build
#                         the run's Keycloak issuer URL (default: read from
#                         the outer cluster's ingresses.config/cluster)
#   OPENBAO_NAMESPACE     namespace of the shared OpenBao (default:
#                         osac-infra, where make install-infra puts it)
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

# The shared OpenBao, deployed by `make install-infra PLATFORM=openshift
# PROFILE=vmaas-ci NS=osac` in the osac monorepo. Its pods carry app=openbao
# and the Vault-compatible `bao` CLI runs in the `server` container; the
# root token sits in the bootstrap file the chart writes into the pod, and
# the CA bundle that signs the Keycloak route is mounted next to it.
OPENBAO_NAMESPACE_DEFAULT="osac-infra"
OPENBAO_POD_SELECTOR="app=openbao"
OPENBAO_CONTAINER="server"
OPENBAO_BOOTSTRAP_FILE="/vault/data/bootstrap.json"
OPENBAO_CA_BUNDLE_FILE="/vault/ca/bundle.pem"

# The auth mount path and the policy/role names the fulfillment service's
# OpenBao client expects (fulfillment-service internal/vault).
OPENBAO_AUTH_PATH="jwt"
OPENBAO_POLICY="lifecycle"
OPENBAO_ROLE="lifecycle"
OPENBAO_BOUND_AUDIENCE="osac-api"
OPENBAO_TOKEN_TTL="1h"

# The run-prefixed secret the setup writes and the unprefixed name the AAP
# job pods read from the same namespace.
CONTROLLER_CREDENTIALS_SECRET="fulfillment-controller-credentials"

# OpenShift's service CA bundle ConfigMap, injected into every namespace of
# the outer cluster; the vcluster has no service CA operator, so it has to
# be copied. The outer namespace is the shared osac-infra install's
# (PROFILE=vmaas-ci NS=osac), not pinned by any chart, so it is overridable.
SERVICE_CA_CONFIGMAP="openshift-service-ca.crt"
OUTER_SHARED_NAMESPACE="${OUTER_SHARED_NAMESPACE:-osac}"

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG:-}"
OUTER_DOMAIN=""
OPENBAO_NAMESPACE="${OPENBAO_NAMESPACE:-${OPENBAO_NAMESPACE_DEFAULT}}"
OPENBAO_POD=""
ISSUER_URL=""

# Temp directory for object payloads; removed on exit. Secret values are
# decoded into files here rather than passed on a command line.
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "${WORK_DIR}"' EXIT

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=/path/to/outer-kubeconfig \
      ./scripts/vcluster-run-postinstall.sh RUN_NAME

Completes the run's wiring after the install: the OpenBao namespace and JWT
auth for the run's realm, the outer openshift-service-ca.crt ConfigMap, and
the unprefixed fulfillment-controller-credentials Secret in the vcluster.

Environment:
  KUBECONFIG            outer cluster kubeconfig (required)
  VCLUSTER_KUBECONFIG   the run's vcluster kubeconfig (default:
                        <repo>/.vcluster-runs/RUN_NAME/kubeconfig)
  OUTER_DOMAIN          outer cluster ingress domain (default: read from
                        ingresses.config/cluster)
  OPENBAO_NAMESPACE     namespace of the shared OpenBao (default: osac-infra)
  OUTER_SHARED_NAMESPACE
                        outer namespace holding openshift-service-ca.crt
                        (default: osac, the shared osac-infra install's)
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

###############################################################################
# Preconditions
###############################################################################

check_preconditions() {
    require_command oc
    : "${KUBECONFIG:?ERROR: KUBECONFIG (the outer cluster) is required}"
    [[ -f "${KUBECONFIG}" ]] || die "KUBECONFIG (${KUBECONFIG}) is not a file."

    [[ -f "${VCLUSTER_KUBECONFIG}" ]] \
        || die "The vcluster kubeconfig ${VCLUSTER_KUBECONFIG} does not exist. Point VCLUSTER_KUBECONFIG at the kubeconfig vcluster-run-setup.sh printed."

    OUTER_DOMAIN="${OUTER_DOMAIN:-$(oc get ingresses.config/cluster -o jsonpath='{.spec.domain}')}"
    [[ -n "${OUTER_DOMAIN}" ]] \
        || die "Cannot read the outer cluster's ingress domain. Set OUTER_DOMAIN to the domain the run setup printed."

    ISSUER_URL="https://keycloak-keycloak.${OUTER_DOMAIN}/realms/${RUN_NAME}"

    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get namespace "${VCLUSTER_OSAC_NAMESPACE}" >/dev/null \
        || die "Cannot reach the vcluster with kubeconfig ${VCLUSTER_KUBECONFIG}, or namespace ${VCLUSTER_OSAC_NAMESPACE} is missing: run the install first."
}

###############################################################################
# OpenBao: the run's namespace and JWT auth
###############################################################################

openbao_exec() {
    oc exec -i --namespace "${OPENBAO_NAMESPACE}" "${OPENBAO_POD}" \
        --container "${OPENBAO_CONTAINER}" -- "$@"
}

# Run the run's OpenBao wiring inside the shared OpenBao pod. The root token
# never leaves the pod: the script reads it from the bootstrap file the chart
# wrote, exactly where the POC driver read it. The here-document is quoted,
# so every value reaches the script as a positional argument and nothing
# expands in this shell.
configure_openbao() {
    echo "Wiring OpenBao namespace ${RUN_NAME} (auth path ${OPENBAO_AUTH_PATH}) via pod ${OPENBAO_POD}."
    openbao_exec sh -s \
        "${RUN_NAME}" \
        "${ISSUER_URL}" \
        "${OPENBAO_BOOTSTRAP_FILE}" \
        "${OPENBAO_CA_BUNDLE_FILE}" \
        "${OPENBAO_AUTH_PATH}" \
        "${OPENBAO_POLICY}" \
        "${OPENBAO_ROLE}" \
        "${OPENBAO_BOUND_AUDIENCE}" \
        "${OPENBAO_TOKEN_TTL}" <<'BAOEOF' \
        || die "OpenBao wiring for ${RUN_NAME} failed inside pod ${OPENBAO_POD} (namespace ${OPENBAO_NAMESPACE}); see the error above."
set -e

RUN="$1"
ISSUER="$2"
BOOTSTRAP_FILE="$3"
CA_BUNDLE_FILE="$4"
AUTH_PATH="$5"
POLICY_NAME="$6"
ROLE_NAME="$7"
AUDIENCE="$8"
TOKEN_TTL="$9"

export BAO_ADDR=https://127.0.0.1:8200
export BAO_SKIP_VERIFY=true

[ -r "${BOOTSTRAP_FILE}" ] || { echo "missing ${BOOTSTRAP_FILE} in the OpenBao pod" >&2; exit 1; }
[ -r "${CA_BUNDLE_FILE}" ] || { echo "missing ${CA_BUNDLE_FILE} in the OpenBao pod" >&2; exit 1; }

BAO_TOKEN="$(sed -n 's/.*"root_token": *"\([^"]*\)".*/\1/p' "${BOOTSTRAP_FILE}")"
[ -n "${BAO_TOKEN}" ] || { echo "no root_token in ${BOOTSTRAP_FILE}" >&2; exit 1; }
export BAO_TOKEN

# Namespace: create when absent. The list output includes a header, so the
# check matches the bare name exactly (entries carry a trailing slash).
if bao namespace list 2>/dev/null | sed 's:/$::' | grep -qx "${RUN}"; then
    echo "OpenBao namespace ${RUN} already exists."
else
    bao namespace create "${RUN}"
    echo "Created OpenBao namespace ${RUN}."
    bao namespace list | sed 's:/$::' | grep -qx "${RUN}" \
        || { echo "namespace ${RUN} did not appear after creation" >&2; exit 1; }
fi

# JWT auth at path jwt, verified by type: a tolerated "already exists" is
# not enough, the mount has to be the jwt one.
if bao auth list -namespace="${RUN}" 2>/dev/null | grep -q "^${AUTH_PATH}/"; then
    echo "JWT auth already enabled at ${AUTH_PATH} in namespace ${RUN}."
else
    bao auth enable -namespace="${RUN}" -path="${AUTH_PATH}" jwt
    echo "Enabled JWT auth at ${AUTH_PATH} in namespace ${RUN}."
fi
bao read -namespace="${RUN}" -format=json "sys/auth/${AUTH_PATH}" \
    | grep -Eq '"type"[[:space:]]*:[[:space:]]*"jwt"' \
    || { echo "auth mount ${AUTH_PATH} in namespace ${RUN} is not of type jwt" >&2; exit 1; }

# The lifecycle policy the fulfillment service's OpenBao client uses.
POLICY_FILE=/tmp/lifecycle-policy.hcl
cat > "${POLICY_FILE}" <<'POLICY'
path "sys/namespaces/*" { capabilities = ["create", "read", "update", "delete", "list", "sudo"] }
path "sys/namespaces" { capabilities = ["list"] }
path "+/sys/mounts/*" { capabilities = ["create", "read", "update", "delete", "sudo"] }
path "+/sys/mounts" { capabilities = ["read", "list"] }
path "+/sys/policies/*" { capabilities = ["create", "read", "update", "delete", "list", "sudo"] }
path "+/sys/auth/*" { capabilities = ["create", "read", "update", "delete", "list", "sudo"] }
path "+/auth/*" { capabilities = ["create", "read", "update", "delete", "list", "sudo"] }
POLICY
bao policy write -namespace="${RUN}" "${POLICY_NAME}" "${POLICY_FILE}" >/dev/null
rm -f "${POLICY_FILE}"
echo "Wrote policy ${POLICY_NAME} in namespace ${RUN}."

# The JWT auth trusts the run's realm; the role binds the audience the
# fulfillment service requests.
bao write -namespace="${RUN}" "auth/${AUTH_PATH}/config" \
    oidc_discovery_url="${ISSUER}" \
    oidc_discovery_ca_pem=@"${CA_BUNDLE_FILE}" \
    default_role="${POLICY_NAME}" >/dev/null
bao write -namespace="${RUN}" "auth/${AUTH_PATH}/role/${ROLE_NAME}" \
    role_type=jwt \
    bound_audiences="${AUDIENCE}" \
    user_claim=sub \
    policies="${POLICY_NAME}" \
    token_ttl="${TOKEN_TTL}" >/dev/null
echo "Configured JWT auth for issuer ${ISSUER} with role ${ROLE_NAME} in namespace ${RUN}."
BAOEOF
}

find_openbao_pod() {
    local pods
    pods="$(oc --namespace "${OPENBAO_NAMESPACE}" get pods \
        --selector "${OPENBAO_POD_SELECTOR}" \
        -o go-template='{{range .items}}{{.metadata.name}}{{"\n"}}{{end}}')" \
        || die "Cannot list OpenBao pods (${OPENBAO_POD_SELECTOR}) in namespace ${OPENBAO_NAMESPACE}."
    pods="$(printf '%s' "${pods}" | sed '/^$/d')"
    [[ -n "${pods}" ]] \
        || die "No pod matches ${OPENBAO_POD_SELECTOR} in namespace ${OPENBAO_NAMESPACE}. Is the shared OpenBao installed on this outer cluster?"
    OPENBAO_POD="$(head -n 1 <<<"${pods}")"
    echo "Using OpenBao pod ${OPENBAO_POD} in namespace ${OPENBAO_NAMESPACE}."
}

###############################################################################
# vcluster objects
###############################################################################

# Copy a ConfigMap from an outer-cluster namespace into the vcluster's osac
# namespace when the vcluster does not have it yet. The object is rebuilt
# from its data keys, so no outer-cluster metadata (resourceVersion, uid)
# is carried over. An existing vcluster ConfigMap of the same name is left
# in place only when its key set matches the outer one: a different key set
# means the object belongs to the chart or to an earlier install, so the
# script fails loudly with both key sets instead of overwriting it silently.
copy_configmap_if_missing() {
    local name="$1" source_namespace="$2"
    local keys key data_file create_args=()
    local outer_keys vcluster_keys

    oc --namespace "${source_namespace}" get configmap "${name}" >/dev/null \
        || die "ConfigMap ${name} is missing from namespace ${source_namespace} of the outer cluster."
    outer_keys="$(oc --namespace "${source_namespace}" get configmap "${name}" \
        -o go-template='{{range $key, $value := .data}}{{$key}}{{"\n"}}{{end}}' \
        | sed '/^$/d' | sort)" \
        || die "Cannot read the data keys of ConfigMap ${name} in ${source_namespace}."
    [[ -n "${outer_keys}" ]] || die "ConfigMap ${name} in ${source_namespace} has no data keys."

    if oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get configmap "${name}" >/dev/null 2>&1; then
        vcluster_keys="$(oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
            get configmap "${name}" \
            -o go-template='{{range $key, $value := .data}}{{$key}}{{"\n"}}{{end}}' \
            | sed '/^$/d' | sort)" \
            || die "Cannot read the data keys of ConfigMap ${name} in the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE}."
        [[ "${vcluster_keys}" == "${outer_keys}" ]] \
            || die "ConfigMap ${name} already exists in the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE} with a different key set and is not overwritten: it may belong to the chart or to an earlier install, and replacing its content could break the pods that mount it. Outer keys (${source_namespace}): [${outer_keys//$'\n'/, }]. Vcluster keys: [${vcluster_keys//$'\n'/, }]. Delete the vcluster ConfigMap (or fix its keys) and rerun."
        echo "ConfigMap ${name} already exists in the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE} with the expected keys; leaving it."
        return 0
    fi

    keys="${outer_keys}"
    while IFS= read -r key; do
        [[ -n "${key}" ]] || continue
        data_file="${WORK_DIR}/configmap-${name}.${key}"
        oc --namespace "${source_namespace}" get configmap "${name}" \
            -o go-template="{{index .data \"${key}\"}}" >"${data_file}" \
            || die "Cannot read key '${key}' of ConfigMap ${name} in ${source_namespace}."
        [[ -s "${data_file}" ]] \
            || die "Key '${key}' of ConfigMap ${name} in ${source_namespace} is empty."
        create_args+=(--from-file="${key}=${data_file}")
    done <<<"${keys}"

    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        create configmap "${name}" "${create_args[@]}" \
        --dry-run=client -o yaml \
        | oc --kubeconfig "${VCLUSTER_KUBECONFIG}" apply -f - >/dev/null \
        || die "Cannot create ConfigMap ${name} in the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE}."
    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get configmap "${name}" >/dev/null \
        || die "ConfigMap ${name} is not readable in the vcluster after creating it."
    echo "Copied ConfigMap ${name} from ${source_namespace} into the vcluster."
}

# Copy the run's prefixed controller credentials Secret to the unprefixed
# name the AAP job pods read. Applied on every run, so a stale copy from an
# earlier incarnation converges instead of surviving.
copy_controller_credentials() {
    local source_secret="${RUN_NAME}-${CONTROLLER_CREDENTIALS_SECRET}"
    local keys key data_file create_args=()

    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get secret "${source_secret}" >/dev/null \
        || die "Secret ${source_secret} is missing from the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE}. It is written by scripts/vcluster-run-setup.sh."
    keys="$(oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get secret "${source_secret}" \
        -o go-template='{{range $key, $value := .data}}{{$key}}{{"\n"}}{{end}}')" \
        || die "Cannot read the data keys of Secret ${source_secret} in the vcluster."
    [[ -n "${keys}" ]] || die "Secret ${source_secret} in the vcluster has no data keys."
    while IFS= read -r key; do
        [[ -n "${key}" ]] || continue
        data_file="${WORK_DIR}/secret-${source_secret}.${key}"
        oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
            get secret "${source_secret}" \
            -o go-template="{{index .data \"${key}\"}}" | base64 -d >"${data_file}" \
            || die "Cannot read key '${key}' of Secret ${source_secret} in the vcluster."
        [[ -s "${data_file}" ]] \
            || die "Key '${key}' of Secret ${source_secret} in the vcluster is empty."
        create_args+=(--from-file="${key}=${data_file}")
    done <<<"${keys}"

    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        create secret generic "${CONTROLLER_CREDENTIALS_SECRET}" "${create_args[@]}" \
        --dry-run=client -o yaml \
        | oc --kubeconfig "${VCLUSTER_KUBECONFIG}" apply -f - >/dev/null \
        || die "Cannot create Secret ${CONTROLLER_CREDENTIALS_SECRET} in the vcluster namespace ${VCLUSTER_OSAC_NAMESPACE}."
    oc --kubeconfig "${VCLUSTER_KUBECONFIG}" --namespace "${VCLUSTER_OSAC_NAMESPACE}" \
        get secret "${CONTROLLER_CREDENTIALS_SECRET}" >/dev/null \
        || die "Secret ${CONTROLLER_CREDENTIALS_SECRET} is not readable in the vcluster after creating it."
    echo "Copied Secret ${source_secret} to ${CONTROLLER_CREDENTIALS_SECRET} in the vcluster."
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
            -*)
                die "Unknown option: $1"
                ;;
            *)
                [[ -z "${RUN_NAME}" ]] || die "Exactly one run name is required."
                RUN_NAME="$1"
                shift
                ;;
        esac
    done

    [[ -n "${RUN_NAME}" ]] || usage
    # The same rule the setup uses: digits and lowercase letters only, no
    # '-'. The run name is part of the OpenBao namespace and of the
    # prefixed secret the script copies.
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."

    VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG:-${REPO_ROOT}/.vcluster-runs/${RUN_NAME}/kubeconfig}"

    check_preconditions
    echo "Completing the post-install wiring for run ${RUN_NAME}."
    echo "Outer cluster: ${KUBECONFIG}"
    echo "Vcluster kubeconfig: ${VCLUSTER_KUBECONFIG}"
    echo "Keycloak issuer: ${ISSUER_URL}"

    find_openbao_pod
    configure_openbao

    copy_configmap_if_missing "${SERVICE_CA_CONFIGMAP}" "${OUTER_SHARED_NAMESPACE}"
    copy_controller_credentials

    echo
    echo "Post-install wiring complete for run ${RUN_NAME}."
}

main "$@"
