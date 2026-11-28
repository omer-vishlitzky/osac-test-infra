#!/usr/bin/env bash
# Functional test for scripts/vcluster-run-setup.sh,
# scripts/vcluster-run-teardown.sh, scripts/vcluster-publish-routes.sh and
# scripts/vcluster-run-postinstall.sh.
#
# Runs the REAL scripts end to end against stubbed kubectl, helm, vcluster,
# curl, oc and bao binaries backed by a directory of marker files (the
# "cluster state"), with the REAL realm.json from the osac monorepo and
# REAL python3, openssl, sed and base64. A VMaaS and a BMaaS run are set up side
# by side to prove the per-run isolation; the first is torn down to prove
# the name-anchored verification leaves the second (and a run whose name is
# a prefix of another) untouched, and that a pre-existing orders namespace
# survives; a CaaS run on an outer cluster without an orders namespace
# proves the run creates it (labelled) and its teardown deletes it; a
# planted leftover must fail the teardown loudly. A run name without a
# suite letter must fail the setup loudly.
#
# The shared AAP controller API is stubbed too: the setup pre-creates each
# run's organization and vcluster credential (looking the credential type
# up by name) and the teardown lists the run's schedules. The b/c runs take
# the deferred bare-metal host path (--skip-bmhs), and the CaaS run reads
# its per-lab values from tests/fixtures/vcluster-lab.env.
#
# The oc stub parses applied Route manifests strictly (a name, a valid
# host, backend and port), so the route publisher is run before and after
# the install and a comment line that leaks into the here-document fails
# the test. `oc exec` runs the post-install script's quoted OpenBao script
# locally against a bao stub, and the post-install run is tried with a
# conflicting service CA ConfigMap and with a missing or dash-carrying run
# name. The whole test stays offline.
#
# The sed-hostile Keycloak admin password (p#ss&\word$x) and the
# JSON-hostile fixture password (p@ss"w0rd\2) exercise the escape handling
# copied from osac-infra's resolve-realm-secrets.sh and the reset-password
# payload encoding.
#
# Usage:
#   ./tests/vcluster-run-setup-test.sh [/path/to/osac/realm.json]
#
# The realm.json path may also come from $OSAC_REALM_JSON; it defaults to
# an osac checkout next to this repository.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
SETUP_SCRIPT="${REPO_ROOT}/scripts/vcluster-run-setup.sh"
TEARDOWN_SCRIPT="${REPO_ROOT}/scripts/vcluster-run-teardown.sh"
ROUTES_SCRIPT="${REPO_ROOT}/scripts/vcluster-publish-routes.sh"
POSTINSTALL_SCRIPT="${REPO_ROOT}/scripts/vcluster-run-postinstall.sh"

REALM_JSON="${1:-${OSAC_REALM_JSON:-${REPO_ROOT}/../osac/osac-installer/charts/osac-infra/files/realm.json}}"
[[ -f "${REALM_JSON}" ]] || { echo "usage: $0 /path/to/realm.json (or set OSAC_REALM_JSON)" >&2; exit 1; }

# Fixture values the outer "cluster" holds. The Keycloak admin password is
# sed-hostile on purpose (#, &, backslash, dollar); the default user
# password is JSON-hostile on purpose (quote, backslash).
OUTER_DOMAIN="apps.ci.example.com"
KEYCLOAK_ADMIN_USERNAME="admin"
# shellcheck disable=SC2016  # the $ and every other character must stay literal: this is the sed-hostile fixture
KEYCLOAK_ADMIN_PASSWORD='p#ss&\word$x'
KEYCLOAK_DEFAULT_USER_PASSWORD='p@ss"w0rd\2'

WORKSPACE="$(mktemp -d)"
KEEP_WORKSPACE="false"
# Keep the workspace when a check fails, so the stub state and recorded
# calls can be inspected.
trap 'if [[ "${KEEP_WORKSPACE}" == "true" ]]; then
        echo "Workspace kept for debugging: ${WORKSPACE}"
    else
        rm -rf "${WORKSPACE}"
    fi' EXIT
export WORKSPACE

echo "Workspace: ${WORKSPACE}"

###############################################################################
# Stubs
###############################################################################

# Keep the test's filesystem footprint inside the workspace: the BMH
# teardown it drives derives its sushy-emulator and VM-disk paths from
# $HOME and $VM_DISK_DIR. Resolve python3 first: on this workstation it is
# an asdf shim that finds its install through $HOME, and the scripts under
# test call plain python3.
PYTHON_BIN="$(python3 -c 'import sys; print(sys.executable)')"
export HOME="${WORKSPACE}/home"
export VM_DISK_DIR="${WORKSPACE}/vm-disks"
mkdir -p "${HOME}" "${VM_DISK_DIR}" "${WORKSPACE}/bin" "${WORKSPACE}/calls"
ln -sf "${PYTHON_BIN}" "${WORKSPACE}/bin/python3"

# Only CaaS needs the per-lab values (the RFC 2136 DNS server and the guest
# ingress range); the fixture is a fake lab, so nothing here reaches a real
# host. Pointing the setup at it also proves it reads $VCLUSTER_LAB_CONFIG.
export VCLUSTER_LAB_CONFIG="${REPO_ROOT}/tests/fixtures/vcluster-lab.env"

# Stub kubectl. Backs two kinds of "cluster": the outer one (no
# --kubeconfig) and one vcluster per --kubeconfig path, so objects created
# inside a vcluster are invisible to the outer-cluster scans the teardown
# runs, exactly as on a real outer cluster.
cat >"${WORKSPACE}/bin/kubectl" <<'EOF'
#!/usr/bin/env bash
# Stub kubectl: implements exactly the calls the run setup and teardown
# scripts make, against marker files under ${WORKSPACE}/state. Any other
# call fails loudly so an unexpected invocation surfaces in the test.
set -euo pipefail

# One summary line per invocation, shared with the other stubs, so the test
# can assert call order across binaries.
log_call() {
    printf 'kubectl %s\n' "$*" >>"${WORKSPACE}/calls/all-calls.txt"
}

# A --kubeconfig flag selects the vcluster state named after the
# kubeconfig's directory (the run's output directory); without one, the
# outer cluster's state is used.
state_root() {
    local args=("$@") i
    for ((i = 0; i < ${#args[@]}; i++)); do
        if [[ "${args[i]}" == "--kubeconfig" ]]; then
            local run
            run="$(basename "$(dirname "${args[i + 1]}")")"
            printf '%s/state/vcluster-%s' "${WORKSPACE}" "${run}"
            return
        fi
    done
    printf '%s/state/outer' "${WORKSPACE}"
}

NAMESPACE=""
KUBECONFIG_ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --kubeconfig)
            KUBECONFIG_ARGS+=(--kubeconfig "$2")
            shift 2
            ;;
        --namespace|-n)
            NAMESPACE="$2"
            shift 2
            ;;
        *)
            break
            ;;
    esac
done

STATE="$(state_root "${KUBECONFIG_ARGS[@]}")"
mkdir -p "${STATE}"
log_call "$*"

case "$1" in
    get)
        shift
        if [[ "$1" == "--raw" ]]; then
            exit 0
        fi
        resource="$1"
        name=""
        output=""
        shift
        while [[ $# -gt 0 ]]; do
            case "$1" in
                -A|--all-namespaces) shift ;;
                -o) output="$2"; shift 2 ;;
                *) name="$1"; shift ;;
            esac
        done
        # kubectl receives the output format as "jsonpath={...}"; strip the
        # format name so only the query remains.
        output="${output#jsonpath=}"
        case "${resource}" in
            ingresses.config/cluster)
                [[ "${output}" == *spec.domain* ]] || { echo "unexpected jsonpath ${output}" >&2; exit 1; }
                echo "apps.ci.example.com"
                ;;
            namespace)
                if [[ -z "${name}" ]]; then
                    find "${STATE}/namespace" -mindepth 1 -maxdepth 1 2>/dev/null \
                        | sed 's|.*/|namespace/|' || true
                    echo "namespace/default"
                elif [[ "${output}" == *uid-range* ]]; then
                    [[ -d "${STATE}/namespace/${name}" ]] || { echo "Error from server (NotFound): namespaces \"${name}\" not found" >&2; exit 1; }
                    echo "1000880000/10000"
                elif [[ "${output}" == *".labels."* ]]; then
                    # A label query: the instance label the setup records
                    # when it creates the namespace, empty for a
                    # pre-existing one.
                    [[ -d "${STATE}/namespace/${name}" ]] || { echo "Error from server (NotFound): namespaces \"${name}\" not found" >&2; exit 1; }
                    if [[ -f "${STATE}/namespace/${name}/instance-label" ]]; then
                        cat "${STATE}/namespace/${name}/instance-label"
                    fi
                elif [[ -d "${STATE}/namespace/${name}" ]]; then
                    echo "namespace/${name}"
                else
                    echo "Error from server (NotFound): namespaces \"${name}\" not found" >&2
                    exit 1
                fi
                ;;
            service)
                # The only service read is the outer cluster's DNS service.
                echo "172.30.0.10"
                ;;
            route)
                # The only route read is the shared AAP instance's.
                echo "osac-aap.apps.ci.example.com"
                ;;
            kafka)
                echo "kafka.kafka.strimzi.io/osac-kafka"
                ;;
            secret)
                if [[ -n "${name}" ]]; then
                    [[ -d "${STATE}/secret/${NAMESPACE}/${name}" ]] \
                        || { echo "Error from server (NotFound): secrets \"${name}\" not found" >&2; exit 1; }
                    if [[ "${output}" == go-template* ]]; then
                        find "${STATE}/secret/${NAMESPACE}/${name}" -type f | sed 's|.*/||' | tr '\n' ' '
                        echo
                    else
                        key="${output#\{.data.}"
                        key="${key%\}}"
                        key="${key//\\./.}"
                        [[ -f "${STATE}/secret/${NAMESPACE}/${name}/${key}" ]] \
                            || { echo "Error from server (NotFound): key ${key} of secret \"${name}\" not found" >&2; exit 1; }
                        base64 -w0 "${STATE}/secret/${NAMESPACE}/${name}/${key}"
                        echo
                    fi
                else
                    find "${STATE}/secret" -mindepth 2 -maxdepth 2 -type d 2>/dev/null \
                        | sed "s|.*secret/[^/]*/|secret/|" || true
                fi
                ;;
            configmap)
                key="${output#\{.data.}"
                key="${key%\}}"
                key="${key//\\./.}"
                [[ -f "${STATE}/configmap/${NAMESPACE}/${name}/${key}" ]] \
                    || { echo "Error from server (NotFound): configmaps \"${name}\" not found" >&2; exit 1; }
                cat "${STATE}/configmap/${NAMESPACE}/${name}/${key}"
                ;;
            kafkauser.kafka.strimzi.io|kafkauser)
                if [[ -n "${name}" ]]; then
                    [[ -d "${STATE}/kafkauser/${name}" ]] \
                        || { echo "Error from server (NotFound): kafkausers \"${name}\" not found" >&2; exit 1; }
                    echo "kafkauser.kafka.strimzi.io/${name}"
                else
                    find "${STATE}/kafkauser" -mindepth 1 -maxdepth 1 2>/dev/null \
                        | sed 's|.*/|kafkauser.kafka.strimzi.io/|' || true
                fi
                ;;
            bmh|baremetalhost|baremetalhosts)
                # reconcile-bmhs.py lists the run's BareMetalHosts before
                # deleting them; the emptied inventory means none exist.
                ;;
            clusterrole|clusterrolebinding)
                if [[ -n "${name}" ]]; then
                    [[ -d "${STATE}/${resource}/${name}" ]] \
                        || { echo "Error from server (NotFound): ${resource} \"${name}\" not found" >&2; exit 1; }
                    echo "${resource}/${name}"
                else
                    find "${STATE}/${resource}" -mindepth 1 -maxdepth 1 2>/dev/null \
                        | sed "s|.*/|${resource}/|" || true
                fi
                ;;
            *)
                echo "stub kubectl: unhandled get: ${resource} ${name}" >&2
                exit 1
                ;;
        esac
        ;;
    create)
        subcommand="$2"
        # `create secret generic NAME` carries the type word "generic";
        # every other kind the scripts use takes the name directly.
        if [[ "${subcommand}" == "secret" ]]; then
            name="$4"; shift 4
        else
            name="$3"; shift 3
        fi
        dry_run="false"
        args=()
        while [[ $# -gt 0 ]]; do
            case "$1" in
                --dry-run=client) dry_run="true"; shift ;;
                -o) shift 2 ;;
                *) args+=("$1"); shift ;;
            esac
        done
        case "${subcommand}" in
            namespace)
                if [[ "${dry_run}" == "true" ]]; then
                    printf 'apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n' "${name}"
                else
                    mkdir -p "${STATE}/namespace/${name}"
                    echo "namespace/${name} created"
                fi
                ;;
            secret|configmap)
                # Emit the object as YAML with the literal or file-sourced
                # values in stringData, including the namespace like
                # kubectl's own --dry-run=client -o yaml output does; the
                # piped `apply -f -` records it and writes it into the
                # state.
                # The YAML kind, not the resource name: ConfigMap, not
                # Configmap, so the apply's kind-keyed state path matches.
                case "${subcommand}" in
                    configmap) kind="ConfigMap" ;;
                    secret) kind="Secret" ;;
                esac
                {
                    echo "apiVersion: v1"
                    echo "kind: ${kind}"
                    echo "metadata:"
                    echo "  name: ${name}"
                    if [[ -n "${NAMESPACE}" ]]; then
                        echo "  namespace: ${NAMESPACE}"
                    fi
                    echo "stringData:"
                    for arg in "${args[@]}"; do
                        case "${arg}" in
                            --from-literal=*)
                                pair="${arg#--from-literal=}"
                                echo "  ${pair%%=*}: ${pair#*=}"
                                ;;
                            --from-file=*)
                                pair="${arg#--from-file=}"
                                echo "  ${pair%%=*}:"
                                sed 's/^/    /' "${pair#*=}"
                                ;;
                        esac
                    done
                }
                ;;
            serviceaccount|clusterrolebinding)
                kind="$(printf '%s' "${subcommand}" | sed 's/^./\U&/')"
                printf 'apiVersion: v1\nkind: %s\nmetadata:\n  name: %s\n' "${kind}" "${name}"
                ;;
            token)
                # kubectl create token SA --duration 8760h
                echo "stub-token-${name}"
                ;;
            *)
                echo "stub kubectl: unhandled create: ${subcommand}" >&2
                exit 1
                ;;
        esac
        ;;
    apply)
        shift
        [[ "$1" == "-f" && "$2" == "-" ]] || { echo "stub kubectl: unhandled apply: $*" >&2; exit 1; }
        shift 2
        input="$(cat)"
        {
            echo "# kubectl apply -n ${NAMESPACE}"
            printf '%s\n' "${input}"
        } >>"${WORKSPACE}/calls/applies.txt"
        # Write the applied objects into the state: secrets and configmaps
        # key by key, other kinds by name. The namespace comes from the -n
        # flag or from the object's own metadata.
        kind="$(printf '%s\n' "${input}" | sed -n 's/^kind: //p' | head -1)"
        object_name="$(printf '%s\n' "${input}" | sed -n 's/^  name: //p' | head -1)"
        object_namespace="$(printf '%s\n' "${input}" | sed -n 's/^  namespace: //p' | head -1)"
        if [[ -n "${object_namespace}" ]]; then
            NAMESPACE="${object_namespace}"
        fi
        case "${kind}" in
            Secret|ConfigMap)
                mkdir -p "${STATE}/${kind,,}/${NAMESPACE}/${object_name}"
                # The stub's create emits every value under stringData: a
                # single-line key carries its value after the colon, a
                # file-sourced one carries the file content indented by
                # four spaces. Record both key by key.
                printf '%s\n' "${input}" >"${WORKSPACE}/calls/kubectl-apply-$$.yaml"
                python3 - "${STATE}/${kind,,}/${NAMESPACE}/${object_name}" \
                    "${WORKSPACE}/calls/kubectl-apply-$$.yaml" <<'PYEOF'
import os
import sys

target, path = sys.argv[1:3]
with open(path) as source:
    lines = source.read().splitlines()
values = {}
current = None
in_data = False
for line in lines:
    if line == "stringData:":
        in_data = True
        continue
    if not in_data or not line.strip():
        continue
    if line.startswith("  ") and not line.startswith("    "):
        key, separator, value = line[2:].partition(": ")
        if separator:
            values[key] = [value]
            current = None
        else:
            current = key.rstrip(":")
            values[current] = []
    elif current is not None and line.startswith("    "):
        values[current].append(line[4:])
os.makedirs(target, exist_ok=True)
for key, parts in values.items():
    with open(os.path.join(target, key), "w") as sink:
        sink.write("\n".join(parts) + "\n")
PYEOF
                rm -f "${WORKSPACE}/calls/kubectl-apply-$$.yaml"
                ;;
            KafkaUser)
                # Strimzi generates a secret named after each user; the
                # stub does it synchronously on apply.
                for user in $(printf '%s\n' "${input}" | sed -n 's/^  name: //p'); do
                    mkdir -p "${STATE}/kafkauser/${user}"
                    mkdir -p "${STATE}/secret/osac-kafka/${user}"
                    echo "stub-password-${user}" >"${STATE}/secret/osac-kafka/${user}/password"
                done
                ;;
            Namespace)
                # Record the instance label the run setup writes when it
                # creates the orders namespace, so the teardown's
                # label-based check can read it back.
                mkdir -p "${STATE}/namespace/${object_name}"
                label="$(printf '%s\n' "${input}" | sed -n 's/^    osac\.openshift\.io\/instance: //p')"
                if [[ -n "${label}" ]]; then
                    printf '%s\n' "${label}" >"${STATE}/namespace/${object_name}/instance-label"
                fi
                ;;
            *)
                mkdir -p "${STATE}/${kind,,}/${object_name}"
                ;;
        esac
        echo "${kind,,}/${object_name} created"
        ;;
    delete)
        resource="$2"
        name="$3"
        shift 3
        # --ignore-not-found and --wait are accepted and ignored.
        case "${resource}" in
            namespace) rm -rf "${STATE}/namespace/${name}" ;;
            kafkauser) rm -rf "${STATE}/kafkauser/${name}" ;;
            secret) rm -rf "${STATE}/secret/${NAMESPACE}/${name}" ;;
            # The BMH teardown removes its per-run Role and RoleBinding;
            # the stub keeps no RBAC state.
            role|rolebinding) ;;
            *) echo "stub kubectl: unhandled delete: ${resource}" >&2; exit 1 ;;
        esac
        echo "${resource}/${name} deleted"
        ;;
    wait)
        exit 0
        ;;
    *)
        echo "stub kubectl: unhandled command: $*" >&2
        exit 1
        ;;
esac
EOF

# Stub helm: releases are markers under the state, keyed by --kubeconfig
# the same way the kubectl stub keys its state.
cat >"${WORKSPACE}/bin/helm" <<'EOF'
#!/usr/bin/env bash
# Stub helm: list, upgrade --install and uninstall over marker files.
set -euo pipefail

# Record the invocation as issued (flags included), shared with the other
# stubs so the test can assert call order across binaries.
printf 'helm %s\n' "$*" >>"${WORKSPACE}/calls/all-calls.txt"

NAMESPACE="default"
KUBECONFIG_ARG=""
FILTER=""
ALL_NAMESPACES="false"
ALL_STATUSES="false"
subcommand=""
positional=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --kubeconfig) KUBECONFIG_ARG="$2"; shift 2 ;;
        --namespace|-n) NAMESPACE="$2"; shift 2 ;;
        --filter) FILTER="$2"; shift 2 ;;
        -A|--all-namespaces) ALL_NAMESPACES="true"; shift ;;
        --all) ALL_STATUSES="true"; shift ;;
        # --short only changes the output format; this stub always prints
        # release names, one per line, which is the short format.
        --short|--install|--wait|--create-namespace) shift ;;
        --repo|--version|--values|--timeout|--set|--repository-config) shift 2 ;;
        --repository-config=*) shift ;;
        list|upgrade|uninstall)
            if [[ -z "${subcommand}" ]]; then
                subcommand="$1"
            else
                positional+=("$1")
            fi
            shift
            ;;
        *) positional+=("$1"); shift ;;
    esac
done

STATE="${WORKSPACE}/state/outer"
if [[ -n "${KUBECONFIG_ARG}" ]]; then
    run="$(basename "$(dirname "${KUBECONFIG_ARG}")")"
    STATE="${WORKSPACE}/state/vcluster-${run}"
fi
mkdir -p "${STATE}/helmrelease"

case "${subcommand}" in
    list)
        # Each marker file is "<namespace>__<release>" and holds the
        # release status. Like helm, list without --all hides statuses a
        # normal install does not leave behind (pending-install, say);
        # --all shows every status. Names print one per line.
        find "${STATE}/helmrelease" -type f 2>/dev/null | sort | while IFS= read -r marker; do
            release_ns="$(basename "${marker}" | sed 's|__.*||')"
            release="$(basename "${marker}" | sed 's|.*__||')"
            if [[ "${ALL_NAMESPACES}" != "true" && "${release_ns}" != "${NAMESPACE}" ]]; then
                continue
            fi
            if [[ -n "${FILTER}" ]]; then
                wanted="${FILTER#^}"
                wanted="${wanted%\$}"
                [[ "${release}" == "${wanted}" ]] || continue
            fi
            status="$(cat "${marker}" 2>/dev/null || true)"
            status="${status%%$'\n'*}"
            status="${status:-deployed}"
            if [[ "${ALL_STATUSES}" != "true" && "${status}" != "deployed" && "${status}" != "failed" ]]; then
                continue
            fi
            printf '%s\n' "${release}"
        done
        ;;
    upgrade)
        name="${positional[0]}"
        echo "helm upgrade --install ${name} (namespace ${NAMESPACE})" >>"${WORKSPACE}/calls/helm.txt"
        printf 'deployed\n' >"${STATE}/helmrelease/${NAMESPACE}__${name}"
        ;;
    uninstall)
        name="${positional[0]}"
        echo "helm uninstall ${name} (namespace ${NAMESPACE})" >>"${WORKSPACE}/calls/helm.txt"
        rm -f "${STATE}/helmrelease/${NAMESPACE}__${name}"
        ;;
    *)
        echo "stub helm: unhandled command: ${subcommand}" >&2
        exit 1
        ;;
esac
EOF

# Stub vcluster: connect prints a kubeconfig.
cat >"${WORKSPACE}/bin/vcluster" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
case "$1" in
    connect)
        cat <<'KUBECONFIG'
apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://stub-vcluster.example.com
  name: stub
contexts:
- context:
    cluster: stub
    user: stub
  name: stub
current-context: stub
users:
- name: stub
  user:
    token: stub-vcluster-token
KUBECONFIG
        ;;
    *)
        echo "stub vcluster: unhandled command: $*" >&2
        exit 1
        ;;
esac
EOF

# Stub curl: a small stateful Keycloak. Realm imports create a marker the
# readiness probe and the teardown's realm checks read; every request is
# recorded under ${WORKSPACE}/calls.
cat >"${WORKSPACE}/bin/curl" <<'EOF'
#!/usr/bin/env bash
# Stub curl for the outer Keycloak's admin API. Handles the exact request
# shapes the setup and teardown scripts issue.
set -euo pipefail

METHOD="GET"
URL=""
DATA=""
DATA_BINARY_FILE=""
WRITE_OUT=""
ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        -X|--request) METHOD="$2"; shift 2 ;;
        -H|--header) shift 2 ;;
        -d|--data) DATA="$2"; shift 2 ;;
        --data-binary) DATA_BINARY_FILE="${2#@}"; shift 2 ;;
        --data-urlencode) ARGS+=("$2"); shift 2 ;;
        -G|--get) shift ;;
        -u|--user|--cacert|--connect-timeout|--max-time|--retry|--retry-delay|-o|--output)
            shift 2
            ;;
        -w|--write-out) WRITE_OUT="$2"; shift 2 ;;
        --fail|--fail-with-body|--insecure|--silent|--show-error|--location) shift ;;
        # Any combination of the single-letter flags (-sS, -ks, -fsS, ...).
        -[A-Za-z]*) shift ;;
        http://*|https://*) URL="$1"; shift ;;
        *) echo "stub curl: unhandled argument: $1" >&2; exit 1 ;;
    esac
done

REALMS_DIR="${WORKSPACE}/state/outer/realm"
AAP_DIR="${WORKSPACE}/state/outer/aap"
mkdir -p "${REALMS_DIR}" "${AAP_DIR}" "${WORKSPACE}/calls"

# The shared AAP controller API (v2). The setup pre-creates the run's
# organization and vcluster credential through it; the teardown lists the
# run's schedules. Answers use the shapes the scripts parse: .count and
# .results[].id for the queries, .id for a create.
if [[ "${URL}" == */api/controller/v2/* ]]; then
    path="${URL#*/api/controller/v2/}"
    path="${path%%\?*}"
    name=""
    query=""
    if [[ "${URL}" == *\?* ]]; then
        query="${URL#*\?}"
        for pair in ${query//&/ }; do
            case "${pair}" in
                name=*|name__icontains=*) name="${pair#*=}" ;;
            esac
        done
    fi
    for arg in "${ARGS[@]:-}"; do
        case "${arg}" in
            name=*) name="${arg#name=}" ;;
        esac
    done
    printf '%s %s %s\n' "${METHOD}" "${path}" "${name}" >>"${WORKSPACE}/calls/aap.txt"

    # Emit the body, plus the --write-out format curl would append (the
    # teardown appends '\n%{http_code}' to read the status).
    respond() {
        local body="$1" code="${2:-200}"
        printf '%s' "${body}"
        if [[ -n "${WRITE_OUT}" ]]; then
            printf '%b' "${WRITE_OUT//%\{http_code\}/$code}"
        fi
    }

    case "${path}" in
        organizations/)
            case "${METHOD}" in
                POST)
                    name="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["name"])' "${DATA}")"
                    printf '1\n' >"${AAP_DIR}/organization-${name}"
                    respond '{"id":1}'
                    ;;
                *)
                    if [[ -n "${name}" && -f "${AAP_DIR}/organization-${name}" ]]; then
                        respond '{"count":1,"results":[{"id":1,"name":"'"${name}"'"}]}'
                    else
                        respond '{"count":0,"results":[]}'
                    fi
                    ;;
            esac
            exit 0
            ;;
        credential_types/)
            if [[ "${name}" == "OpenShift or Kubernetes API Bearer Token" ]]; then
                respond '{"count":1,"results":[{"id":7,"name":"OpenShift or Kubernetes API Bearer Token"}]}'
            else
                respond '{"count":0,"results":[]}'
            fi
            exit 0
            ;;
        credentials/)
            if [[ "${METHOD}" == "POST" ]]; then
                name="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["name"])' "${DATA}")"
                printf '11\n' >"${AAP_DIR}/credential-${name}"
                respond '{"id":11}'
            elif [[ -n "${name}" && -f "${AAP_DIR}/credential-${name}" ]]; then
                respond '{"count":1,"results":[{"id":11,"name":"'"${name}"'"}]}'
            else
                respond '{"count":0,"results":[]}'
            fi
            exit 0
            ;;
        credentials/*)
            case "${METHOD}" in
                PATCH|PUT)
                    name="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["name"])' "${DATA}")"
                    printf '11\n' >"${AAP_DIR}/credential-${name}"
                    respond '{"id":11}'
                    ;;
                *)
                    echo "stub curl: unhandled AAP ${METHOD} ${path}" >&2
                    exit 1
                    ;;
            esac
            exit 0
            ;;
        schedules/)
            respond '{"count":0,"results":[]}'
            exit 0
            ;;
        *)
            echo "stub curl: unhandled AAP path: ${METHOD} ${path}" >&2
            exit 1
            ;;
    esac
fi

if [[ "${URL}" == */realms/master/protocol/openid-connect/token ]]; then
    echo "{\"access_token\":\"stub-admin-token\"}"
    exit 0
fi

# The master realm always exists; the setup's reachability probe uses it.
if [[ "${URL}" == */realms/master ]]; then
    echo '{}'
    exit 0
fi

if [[ "${URL}" == */admin/realms && "${METHOD}" == "POST" ]]; then
    run="$(python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['realm'])" "${DATA_BINARY_FILE}")"
    if [[ -e "${REALMS_DIR}/${run}" ]]; then
        echo "stub curl: realm ${run} already exists (HTTP 409)" >&2
        exit 22
    fi
    cp "${DATA_BINARY_FILE}" "${WORKSPACE}/calls/imported-realm-${run}.json"
    touch "${REALMS_DIR}/${run}"
    if [[ -n "${WRITE_OUT}" ]]; then
        printf '%s' "201"
    fi
    exit 0
fi

# The admin API branches come before the public-realm branch: an URL like
# /admin/realms/<run> also ends in /realms/<run> and must not answer the
# public probe instead.
if [[ "${URL}" =~ /admin/realms/([^/]+)/clients$ ]]; then
    client_id=""
    for arg in "${ARGS[@]:-}"; do
        case "${arg}" in
            clientId=*) client_id="${arg#clientId=}" ;;
        esac
    done
    echo "client-query ${client_id}" >>"${WORKSPACE}/calls/client-queries.txt"
    echo "[{\"id\":\"client-id-${client_id}\",\"clientId\":\"${client_id}\"}]"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/clients/([^/]+)/service-account-user$ ]]; then
    echo "{\"id\":\"sa-user-${BASH_REMATCH[2]}\"}"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/clients/([^/]+)/roles/([^/]+)$ ]]; then
    role="${BASH_REMATCH[3]}"
    echo "{\"id\":\"role-id-${role}\",\"name\":\"${role}\",\"description\":\"stub role\",\"scope\":\"client\"}"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/users/([^/]+)/role-mappings/clients/([^/]+)$ ]]; then
    echo "${METHOD} ${URL} ${DATA}" >>"${WORKSPACE}/calls/role-mappings.txt"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/components$ ]]; then
    if [[ "${METHOD}" == "PUT" ]]; then
        echo "stub curl: unhandled PUT ${URL}" >&2
        exit 1
    fi
    echo '[{"id":"component-allowed-protocol-mappers","name":"Allowed Protocol Mappers","providerId":"allowed-protocol-mappers","subType":"authenticated","config":{"allowed-protocol-mapper-types":["oidc-user-property-mapper"]}},{"id":"component-allowed-client-templates","name":"Allowed Client Templates","providerId":"allowed-client-templates","subType":"authenticated","config":{"allowed-client-scopes":["basic"]}}]'
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/components/([^/]+)$ ]]; then
    echo "${DATA}" >>"${WORKSPACE}/calls/component-puts.txt"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/client-policies/(profiles|policies)$ ]]; then
    policies_kind="${BASH_REMATCH[2]}"
    if [[ "${METHOD}" == "PUT" ]]; then
        echo "${DATA}" >>"${WORKSPACE}/calls/client-policies-${policies_kind}.txt"
        exit 0
    fi
    echo "{\"${policies_kind}\":[]}"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/users$ ]]; then
    username=""
    for arg in "${ARGS[@]:-}"; do
        case "${arg}" in
            username=*) username="${arg#username=}" ;;
        esac
    done
    echo "${username}" >>"${WORKSPACE}/calls/user-queries.txt"
    echo "[{\"id\":\"user-id-${username}\"}]"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)/users/([^/]+)/reset-password$ ]]; then
    echo "${DATA}" >>"${WORKSPACE}/calls/reset-passwords.txt"
    exit 0
fi

if [[ "${URL}" =~ /admin/realms/([^/]+)$ ]]; then
    run="${BASH_REMATCH[1]}"
    if [[ "${METHOD}" == "DELETE" ]]; then
        rm -f "${REALMS_DIR}/${run}"
        printf '%s' "204"
        exit 0
    fi
    if [[ -e "${REALMS_DIR}/${run}" ]]; then
        printf '%s' "200"
    else
        printf '%s' "404"
    fi
    exit 0
fi

if [[ "${URL}" =~ /realms/([^/]+)$ ]]; then
    run="${BASH_REMATCH[1]}"
    if [[ -e "${REALMS_DIR}/${run}" ]]; then
        echo '{"issuer":"stub"}'
        exit 0
    fi
    # --fail turns a 404 into a non-zero exit, which the realm wait treats
    # as not ready.
    exit 22
fi

echo "stub curl: unhandled URL: ${METHOD} ${URL}" >&2
exit 1
EOF

# Stub oc: the route publisher and the post-install script make oc-only
# calls (Routes, `oc exec`, and the ConfigMap/Secret dry-run plumbing) that
# the kubectl stub does not model, so those are handled here against the
# same marker-file state. Everything else (the run setup and teardown only
# require oc to exist and drive kubectl) is forwarded to the kubectl stub
# with its arguments unchanged.
#
# Route applies are parsed strictly: a manifest must be a Route with a
# metadata.name and a valid host, backend and port. A comment line inside
# the route table leaves the applied Route without a name, which is the
# regression that reached main once; this stub turns it into a failure.
cat >"${WORKSPACE}/bin/oc" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

ORIGINAL=("$@")
printf 'oc %s\n' "$*" >>"${WORKSPACE}/calls/all-calls.txt"

fail() {
    echo "stub oc: $*" >&2
    exit 1
}

state_root() {
    local args=("$@") i
    for ((i = 0; i < ${#args[@]}; i++)); do
        if [[ "${args[i]}" == "--kubeconfig" ]]; then
            local run
            run="$(basename "$(dirname "${args[i + 1]}")")"
            printf '%s/state/vcluster-%s' "${WORKSPACE}" "${run}"
            return
        fi
    done
    printf '%s/state/outer' "${WORKSPACE}"
}

NAMESPACE=""
POSITIONAL=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --kubeconfig) shift 2 ;;
        --namespace|-n) NAMESPACE="$2"; shift 2 ;;
        *) POSITIONAL+=("$1"); shift ;;
    esac
done

STATE="$(state_root "${ORIGINAL[@]}")"
mkdir -p "${STATE}"
ROUTE_LOG="${WORKSPACE}/calls/routes-applied.txt"
# The bootstrap file and CA bundle live inside the real OpenBao pod; `exec`
# substitutes these workspace copies so the quoted inner script runs here.
STUB_VAULT="${WORKSPACE}/fixtures/openbao"

delegate() {
    exec kubectl "${ORIGINAL[@]}"
}

# emit_object KIND NAME FROM_FILE... -- the YAML `create --dry-run=client
# -o yaml` prints. ConfigMap values stay plain strings, Secret values are
# base64, as kubectl prints them, so `apply` can decode the same way.
emit_object() {
    local kind="$1" name="$2"
    shift 2
    python3 - "${kind}" "${name}" "${NAMESPACE}" "$@" <<'PYEOF'
import base64
import sys

import yaml

kind, name, namespace = sys.argv[1:4]
data = {}
for pair in sys.argv[4:]:
    key, path = pair.split("=", 1)
    with open(path) as source:
        value = source.read()
    if kind == "Secret":
        value = base64.b64encode(value.encode()).decode()
    data[key] = value
document = {"apiVersion": "v1", "kind": kind, "metadata": {"name": name}, "data": data}
if namespace:
    document["metadata"]["namespace"] = namespace
print(yaml.safe_dump(document, sort_keys=False), end="")
PYEOF
}

# apply_object STATE NAMESPACE YAML_FILE -- write the ConfigMap/Secret the
# post-install script pipes in back into the marker-file state.
apply_object() {
    local state="$1" namespace="$2" yaml_file="$3"
    python3 - "${state}" "${namespace}" "${yaml_file}" <<'PYEOF'
import base64
import os
import sys

import yaml

state, namespace, yaml_file = sys.argv[1:4]
with open(yaml_file) as source:
    document = yaml.safe_load(source)
kind = document["kind"]
name = document["metadata"]["name"]
namespace = document["metadata"].get("namespace") or namespace
target = os.path.join(state, kind.lower(), namespace, name)
os.makedirs(target, exist_ok=True)
for key, value in (document.get("data") or {}).items():
    if kind == "Secret":
        value = base64.b64decode(value).decode()
    with open(os.path.join(target, key), "w") as sink:
        sink.write(value)
print(f"{kind.lower()}/{name} created")
PYEOF
}

command="${POSITIONAL[0]:-}"
case "${command}" in
    get)
        args=("${POSITIONAL[@]:2}")
        resource="${POSITIONAL[1]:-}"
        name=""
        output=""
        selector=""
        while [[ ${#args[@]} -gt 0 ]]; do
            case "${args[0]}" in
                -o|--output)
                    output="${args[1]}"
                    args=("${args[@]:2}")
                    ;;
                --selector|-l)
                    selector="${args[1]}"
                    args=("${args[@]:2}")
                    ;;
                -A|--all-namespaces) args=("${args[@]:1}") ;;
                *)
                    [[ -n "${name}" ]] || name="${args[0]}"
                    args=("${args[@]:1}")
                    ;;
            esac
        done
        case "${resource}" in
            ingresses.config/cluster)
                echo "apps.ci.example.com"
                ;;
            namespace)
                # Namespace existence and labels are the kubectl stub's job.
                delegate
                ;;
            services)
                if [[ -d "${STATE}/service/${NAMESPACE}" ]]; then
                    find "${STATE}/service/${NAMESPACE}" -mindepth 1 -maxdepth 1 \
                        -type d | sed 's|.*/||' | sort
                fi
                ;;
            service)
                service_dir="${STATE}/service/${NAMESPACE}/${name}"
                [[ -d "${service_dir}" ]] \
                    || fail "Error from server (NotFound): services \"${name}\" not found"
                if [[ -f "${service_dir}/ports" ]]; then
                    cat "${service_dir}/ports"
                fi
                ;;
            route)
                route_dir="${STATE}/route/${NAMESPACE}/${name}"
                if [[ ! -d "${route_dir}" ]]; then
                    echo "Error from server (NotFound): routes.route.openshift.io \"${name}\" not found" >&2
                    exit 1
                fi
                if [[ "${output}" == *Admitted* && -f "${route_dir}/admitted" ]]; then
                    cat "${route_dir}/admitted"
                fi
                ;;
            routes)
                if [[ -d "${STATE}/route/${NAMESPACE}" ]]; then
                    find "${STATE}/route/${NAMESPACE}" -mindepth 1 -maxdepth 1 \
                        -type d | sed 's|.*/||' | sort
                fi
                ;;
            pods)
                [[ "${selector}" == "app=openbao" ]] \
                    || fail "unexpected pod selector: ${selector}"
                echo "openbao-stub-0"
                ;;
            configmap|secret)
                object_dir="${STATE}/${resource}/${NAMESPACE}/${name}"
                [[ -d "${object_dir}" ]] \
                    || fail "Error from server (NotFound): ${resource}s \"${name}\" not found"
                if [[ "${output}" == *"index .data"* ]]; then
                    key="$(printf '%s' "${output}" | sed -n 's/.*index \.data "\([^"]*\)".*/\1/p')"
                    [[ -n "${key}" ]] || fail "cannot parse the go-template: ${output}"
                    [[ -f "${object_dir}/${key}" ]] \
                        || fail "Error from server (NotFound): key ${key} of ${resource} \"${name}\" not found"
                    if [[ "${resource}" == "secret" ]]; then
                        base64 -w0 "${object_dir}/${key}"
                        echo
                    else
                        cat "${object_dir}/${key}"
                    fi
                elif [[ "${output}" == *range* ]]; then
                    find "${object_dir}" -mindepth 1 -maxdepth 1 -type f \
                        | sed 's|.*/||' | sort
                else
                    echo "${resource}/${name}"
                fi
                ;;
            *)
                delegate
                ;;
        esac
        ;;
    apply)
        [[ "${POSITIONAL[1]:-}" == "-f" ]] || delegate
        target="${POSITIONAL[2]:-}"
        [[ -n "${target}" ]] || fail "apply without a manifest"
        if [[ "${target}" == "-" ]]; then
            manifest_file="${WORKSPACE}/calls/oc-apply-$$.yaml"
            cat >"${manifest_file}"
            apply_object "${STATE}" "${NAMESPACE}" "${manifest_file}"
            rm -f "${manifest_file}"
            exit 0
        fi
        [[ -f "${target}" ]] || fail "manifest ${target} does not exist"
        manifest="$(cat "${target}")"
        kind="$(printf '%s\n' "${manifest}" | sed -n 's/^kind: //p' | head -1)"
        [[ "${kind}" == "Route" ]] \
            || fail "applied manifest ${target} is not a Route (kind '${kind}')"
        # A YAML comment after the colon leaves the name empty, which is
        # exactly what a comment line in the route table produced.
        object_name="$(printf '%s\n' "${manifest}" | sed -n 's/^  name: //p' | head -1)"
        object_name="${object_name%%#*}"
        object_name="$(printf '%s' "${object_name}" | sed 's/[[:space:]]*$//')"
        [[ -n "${object_name}" ]] \
            || fail "applied Route ${target} has no metadata.name: a line of the route table is not a route"
        object_namespace="$(printf '%s\n' "${manifest}" | sed -n 's/^  namespace: //p' | head -1)"
        host="$(printf '%s\n' "${manifest}" | sed -n 's/^  host: //p' | head -1)"
        [[ "${host}" =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] \
            || fail "applied Route ${object_name} has no valid host ('${host}')"
        service="$(printf '%s\n' "${manifest}" | sed -n 's/^    name: //p' | head -1)"
        [[ "${service}" =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]] \
            || fail "applied Route ${object_name} points at an invalid service name ('${service}')"
        port="$(printf '%s\n' "${manifest}" | sed -n 's/^    targetPort: //p' | head -1)"
        [[ -n "${port}" ]] || fail "applied Route ${object_name} has no targetPort"
        termination="$(printf '%s\n' "${manifest}" | sed -n 's/^    termination: //p' | head -1)"
        [[ -n "${termination}" ]] || fail "applied Route ${object_name} has no TLS termination"
        object_namespace="${object_namespace:-${NAMESPACE}}"
        mkdir -p "${STATE}/route/${object_namespace}/${object_name}"
        # The router admits the route in the same apply here, so the
        # admission wait returns on its first read.
        echo "True" >"${STATE}/route/${object_namespace}/${object_name}/admitted"
        {
            printf -- '---\n'
            printf '%s\n' "${manifest}"
        } >>"${ROUTE_LOG}"
        echo "route.route.openshift.io/${object_name} created"
        ;;
    create)
        subcommand="${POSITIONAL[1]:-}"
        case "${subcommand}" in
            configmap)
                name="${POSITIONAL[2]}"
                rest=("${POSITIONAL[@]:3}")
                ;;
            secret)
                [[ "${POSITIONAL[2]:-}" == "generic" ]] \
                    || delegate
                name="${POSITIONAL[3]}"
                rest=("${POSITIONAL[@]:4}")
                ;;
            *)
                delegate
                ;;
        esac
        files=()
        for arg in "${rest[@]}"; do
            case "${arg}" in
                --from-file=*) files+=("${arg#--from-file=}") ;;
            esac
        done
        [[ "${#files[@]}" -gt 0 ]] || fail "create ${subcommand} without --from-file"
        kind="$(printf '%s' "${subcommand}" | sed 's/^./\U&/')"
        emit_object "${kind}" "${name}" ${files[@]+"${files[@]}"}
        ;;
    exec)
        args=("${POSITIONAL[@]:1}")
        pod=""
        container=""
        exec_args=()
        i=0
        while [[ "${i}" -lt "${#args[@]}" ]]; do
            case "${args[i]}" in
                -i|-t|--stdin|--tty) i=$((i + 1)) ;;
                --container|-c)
                    container="${args[i + 1]}"
                    i=$((i + 2))
                    ;;
                --)
                    exec_args=("${args[@]:i+1}")
                    break
                    ;;
                *)
                    [[ -n "${pod}" ]] || pod="${args[i]}"
                    i=$((i + 1))
                    ;;
            esac
        done
        [[ -n "${pod}" && -n "${container}" && "${#exec_args[@]}" -gt 0 ]] \
            || fail "unhandled exec: $*"
        printf 'exec %s %s\n' "${pod}" "${exec_args[*]}" >>"${WORKSPACE}/calls/oc-exec.txt"
        for i in "${!exec_args[@]}"; do
            case "${exec_args[i]}" in
                /vault/data/bootstrap.json)
                    exec_args[i]="${STUB_VAULT}/bootstrap.json"
                    ;;
                /vault/ca/bundle.pem)
                    exec_args[i]="${STUB_VAULT}/bundle.pem"
                    ;;
            esac
        done
        "${exec_args[@]}"
        ;;
    *)
        delegate
        ;;
esac
EOF

# Stub bao: the OpenBao CLI the post-install script's inner script drives.
# It models the namespace, auth mount, policy and JWT config/role writes
# over marker files under ${WORKSPACE}/state/openbao and logs every call.
cat >"${WORKSPACE}/bin/bao" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail

STATE="${WORKSPACE}/state/openbao"
mkdir -p "${STATE}"
printf 'bao %s\n' "$*" >>"${WORKSPACE}/calls/bao.txt"

NAMESPACE=""
FORMAT=""
ARGS=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        -namespace=*) NAMESPACE="${1#-namespace=}"; shift ;;
        -format=*) FORMAT="${1#-format=}"; shift ;;
        -path=*) ARGS+=("path=${1#-path=}"); shift ;;
        *) ARGS+=("$1"); shift ;;
    esac
done

command="${ARGS[0]:-}"
sub="${ARGS[1]:-}"

case "${command}" in
    namespace)
        case "${sub}" in
            list)
                echo "Keys"
                echo "----"
                if [[ -f "${STATE}/namespaces" ]]; then
                    sed 's|$|/|' "${STATE}/namespaces"
                fi
                ;;
            create)
                target="${ARGS[2]:-}"
                [[ -n "${target}" ]] || exit 1
                if ! grep -qx -- "${target}" "${STATE}/namespaces" 2>/dev/null; then
                    printf '%s\n' "${target}" >>"${STATE}/namespaces"
                fi
                ;;
            *) exit 1 ;;
        esac
        ;;
    auth)
        case "${sub}" in
            list)
                echo "Keys"
                echo "----"
                if [[ -f "${STATE}/auth-${NAMESPACE}" ]]; then
                    cat "${STATE}/auth-${NAMESPACE}"
                fi
                ;;
            enable)
                printf 'jwt/\n' >"${STATE}/auth-${NAMESPACE}"
                ;;
            *) exit 1 ;;
        esac
        ;;
    read)
        [[ -f "${STATE}/auth-${NAMESPACE}" ]] || exit 2
        if [[ "${FORMAT}" == "json" ]]; then
            echo '{"type": "jwt", "description": "stub jwt mount"}'
        else
            echo "jwt"
        fi
        ;;
    policy)
        [[ "${sub}" == "write" ]] || exit 1
        name="${ARGS[2]:-}"
        file="${ARGS[3]:-}"
        [[ -n "${name}" && -f "${file}" ]] || exit 1
        cp "${file}" "${STATE}/policy-${NAMESPACE}-${name}"
        ;;
    write)
        path="${sub}"
        values=""
        for arg in "${ARGS[@]:2}"; do
            values="${values} ${arg}"
        done
        printf '%s|%s\n' "${path}" "${values# }" >>"${STATE}/writes-${NAMESPACE}.txt"
        ;;
    *) exit 1 ;;
esac
EOF

# Stub virsh: the BMH teardown probes libvirt for the run's domains and
# storage pool. There is no libvirt here, so the domain list is empty and
# everything else is absent (non-zero), which is what a machine whose VMs
# are already gone reports.
cat >"${WORKSPACE}/bin/virsh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
if [[ "${1:-}" == "-c" ]]; then
    shift 2
fi
case "${1:-}" in
    list)
        # `list --all --name` with no domains: empty, success.
        exit 0
        ;;
    *)
        exit 1
        ;;
esac
EOF

# Stub podman: the BMH teardown asks whether the run's virtual-media cache
# container and volume exist. Nothing exists, so every query reports "no".
cat >"${WORKSPACE}/bin/podman" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
exit 1
EOF

chmod +x "${WORKSPACE}/bin/"*

###############################################################################
# Fixtures: the outer cluster's pre-existing objects
###############################################################################

seed_outer_cluster() {
    local outer="${WORKSPACE}/state/outer"
    mkdir -p "${outer}/secret/cert-manager/default-ca" \
        "${outer}/secret/keycloak/keycloak-admin-credentials" \
        "${outer}/secret/osac/osac-aap-admin-password" \
        "${outer}/secret/osac/osac-aap-api-token" \
        "${outer}/configmap/osac/ca-bundle" \
        "${outer}/configmap/osac/openshift-service-ca.crt" \
        "${outer}/namespace/osac"
    # The outer cluster's own osac namespace, as a real outer cluster has
    # it (the shared AAP and the CA bundle live there): the run setup must
    # reuse it for the run's ClusterOrders and never label or delete it.
    printf -- '-----BEGIN CERTIFICATE-----\nstub-ca\n-----END CERTIFICATE-----\n' \
        >"${outer}/secret/cert-manager/default-ca/ca.crt"
    printf -- '-----BEGIN CERTIFICATE-----\nstub-leaf\n-----END CERTIFICATE-----\n' \
        >"${outer}/secret/cert-manager/default-ca/tls.crt"
    # Not a PEM block on purpose: pre-commit's detect-private-key rejects
    # a fixture that looks like a real key, and nothing parses this file.
    printf '%s\n' "stub-private-key" \
        >"${outer}/secret/cert-manager/default-ca/tls.key"
    printf '%s' "${KEYCLOAK_ADMIN_USERNAME}" >"${outer}/secret/keycloak/keycloak-admin-credentials/admin-username"
    printf '%s' "${KEYCLOAK_ADMIN_PASSWORD}" >"${outer}/secret/keycloak/keycloak-admin-credentials/admin-password"
    printf '%s' "${KEYCLOAK_DEFAULT_USER_PASSWORD}" >"${outer}/secret/keycloak/keycloak-admin-credentials/default-user-password"
    printf '%s' "stub-aap-admin-password" >"${outer}/secret/osac/osac-aap-admin-password/password"
    # The shared AAP's API token, under the key the run setup reads to
    # pre-create the run's organization and vcluster credential.
    printf '%s' "stub-aap-api-token" >"${outer}/secret/osac/osac-aap-api-token/token"
    printf -- '-----BEGIN CERTIFICATE-----\nstub-bundle\n-----END CERTIFICATE-----\n' \
        >"${outer}/configmap/osac/ca-bundle/bundle.pem"
    # OpenShift's service CA bundle, which the setup copies into the
    # vcluster before the install and the post-install script reconciles.
    printf -- '-----BEGIN CERTIFICATE-----\nstub-service-ca\n-----END CERTIFICATE-----\n' \
        >"${outer}/configmap/osac/openshift-service-ca.crt/service-ca.crt"
}

seed_outer_cluster

# The bootstrap file and the CA bundle the post-install script reads inside
# the shared OpenBao pod. The oc exec stub substitutes these workspace
# copies for the pod's /vault paths, so the quoted inner script runs here.
mkdir -p "${WORKSPACE}/fixtures/openbao"
printf '{"root_token": "stub-root-token"}\n' \
    >"${WORKSPACE}/fixtures/openbao/bootstrap.json"
printf -- '-----BEGIN CERTIFICATE-----\nstub-keycloak-ca\n-----END CERTIFICATE-----\n' \
    >"${WORKSPACE}/fixtures/openbao/bundle.pem"

export PATH="${WORKSPACE}/bin:${PATH}"
export KUBECONFIG="${WORKSPACE}/outer-kubeconfig"
printf 'stub outer kubeconfig\n' >"${KUBECONFIG}"

# Reruns start clean.
rm -rf "${REPO_ROOT}/.vcluster-runs/vcrunv1" "${REPO_ROOT}/.vcluster-runs/vcrunb1" \
    "${REPO_ROOT}/.vcluster-runs/vcrunc1"

###############################################################################
# Assertions
###############################################################################

FAILURES=0

fail() {
    echo "FAIL: $*" >&2
    FAILURES=$((FAILURES + 1))
    KEEP_WORKSPACE="true"
}

assert_contains() {
    local file="$1" pattern="$2" description="$3"
    if grep -q -- "${pattern}" "${file}"; then
        echo "ok: ${description}"
    else
        fail "${description}: '${pattern}' not found in ${file}"
    fi
}

assert_not_contains() {
    local file="$1" pattern="$2" description="$3"
    if grep -q -- "${pattern}" "${file}"; then
        fail "${description}: '${pattern}' unexpectedly found in ${file}"
    else
        echo "ok: ${description}"
    fi
}

assert_count() {
    local file="$1" pattern="$2" expected="$3" description="$4"
    local count
    count="$(grep -c -- "${pattern}" "${file}" || true)"
    if [[ "${count}" -eq "${expected}" ]]; then
        echo "ok: ${description}"
    else
        fail "${description}: expected ${expected} matches of '${pattern}' in ${file}, found ${count}"
    fi
}

assert_file_exists() {
    if [[ -e "$1" ]]; then
        echo "ok: $2"
    else
        fail "$2: $1 does not exist"
    fi
}

assert_file_absent() {
    if [[ -e "$1" ]]; then
        fail "$2: $1 still exists"
    else
        echo "ok: $2"
    fi
}

###############################################################################
# Run the setup for the runs
###############################################################################

run_setup() {
    local run="$1"
    shift
    "${SETUP_SCRIPT}" "${run}" --realm-json "${REALM_JSON}" \
        --output-dir "${REPO_ROOT}/.vcluster-runs/${run}" "$@"
}

# No sushy-emulator pid file and no <run>-hosts namespace exist for these
# runs: the b/c runs deferred their bare-metal hosts (--skip-bmhs), and the
# VMaaS run never has any. That absence is the state the teardown's gates
# and its BMH delete path must handle, so the test leaves it in place
# instead of seeding it.

echo
echo "== A run name without a suite letter fails loudly =="
if "${SETUP_SCRIPT}" vcrun1 --realm-json "${REALM_JSON}" \
    --output-dir "${REPO_ROOT}/.vcluster-runs/vcrun1" \
    >"${WORKSPACE}/calls/setup-badname.log" 2>&1; then
    fail "setup accepted a run name without a suite letter"
else
    echo "ok: setup rejected a run name without a suite letter"
fi
assert_contains "${WORKSPACE}/calls/setup-badname.log" "suite letter" \
    "the failure explains the suite-letter convention"

echo
echo "== Setting up run vcrunv1 (VMaaS) =="
run_setup vcrunv1 >"${WORKSPACE}/calls/setup-vcrunv1.log" 2>&1 \
    || { cat "${WORKSPACE}/calls/setup-vcrunv1.log"; fail "setup for vcrunv1 failed"; }

echo
echo "== Setting up run vcrunb1 (BMaaS) =="
# The BMaaS suite needs bare-metal hosts; this test has no libvirt, so it
# takes the deferred path the script documents (--skip-bmhs) and checks it.
run_setup vcrunb1 --skip-bmhs >"${WORKSPACE}/calls/setup-vcrunb1.log" 2>&1 \
    || { cat "${WORKSPACE}/calls/setup-vcrunb1.log"; fail "setup for vcrunb1 failed"; }
assert_contains "${WORKSPACE}/calls/setup-vcrunb1.log" \
    "BMH provisioning deferred (--skip-bmhs)" "vcrunb1 setup defers BMH provisioning"

APPLIES="${WORKSPACE}/calls/applies.txt"

echo
echo "== KafkaUsers are run-prefixed =="
assert_contains "${APPLIES}" "name: vcrunv1-fulfillment-service$" "fulfillment KafkaUser named after run vcrunv1"
assert_contains "${APPLIES}" "name: vcrunv1-osac-metering$" "metering KafkaUser named after run vcrunv1"
assert_contains "${APPLIES}" "name: vcrunv1-osac-metering-echo-adapter$" "echo adapter KafkaUser named after run vcrunv1"
assert_contains "${APPLIES}" "name: vcrunb1-fulfillment-service$" "fulfillment KafkaUser named after run vcrunb1"
assert_not_contains "${APPLIES}" "^  name: fulfillment-service$" "no unprefixed fulfillment KafkaUser"
assert_not_contains "${APPLIES}" "^  name: osac-metering$" "no unprefixed metering KafkaUser"

echo
echo "== Kafka ACLs carry the run prefixes =="
for prefix in "vcrunv1.events." "vcrunv1.system." "vcrunv1.metering.heartbeat." "vcrunv1.metering.dlq."; do
    assert_contains "${APPLIES}" "name: ${prefix}" "ACL prefix ${prefix}"
done
assert_contains "${APPLIES}" "name: vcrunv1.metering.inference$" "inference topic is run-prefixed"
assert_contains "${APPLIES}" "name: vcrunv1.metering.inference.dlq$" "inference dead-letter topic is run-prefixed"
assert_not_contains "${APPLIES}" "name: osac.events." "no shared osac.events. ACL"
assert_not_contains "${APPLIES}" "name: osac.system." "no shared osac.system. ACL"

echo
echo "== The vcluster secrets are run-prefixed =="
assert_contains "${APPLIES}" "name: vcrunv1-fulfillment-service-kafka" "fulfillment Kafka connection secret"
assert_contains "${APPLIES}" "user: vcrunv1-fulfillment-service" "connection secret carries the run-prefixed user"
assert_contains "${APPLIES}" "password: stub-password-vcrunv1-fulfillment-service" "connection secret carries this run's Strimzi password"
assert_contains "${APPLIES}" "name: vcrunv1-osac-metering$" "metering Strimzi secret mirrored under its run-prefixed name"
assert_contains "${APPLIES}" "name: vcrunv1-aap-vcluster-token" "AAP token secret"
assert_contains "${APPLIES}" "token: stub-token-vcrunv1-aap" "AAP token secret holds the minted token"
assert_contains "${APPLIES}" "name: vcrunv1-fulfillment-controller-credentials" "controller credentials secret"
assert_contains "${APPLIES}" "client-id: osac-controller" "controller credentials carry the realm client id"
assert_contains "${APPLIES}" "name: vcrunv1-osac-ui-backend-credentials" "UI backend credentials secret"
assert_contains "${APPLIES}" "client-id: osac-ui-backend" "UI backend credentials carry the realm client id"
assert_contains "${APPLIES}" "name: osac-aap-admin-password" "AAP admin password copied under the chart's name"

echo
echo "== Each run's Strimzi password is used exactly once, by that run =="
assert_count "${APPLIES}" "stub-password-vcrunv1-fulfillment-service" 1 "vcrunv1's fulfillment password appears once"
assert_count "${APPLIES}" "stub-password-vcrunb1-fulfillment-service" 1 "vcrunb1's fulfillment password appears once"

echo
echo "== The run's AAP organization and vcluster credential are pre-created =="
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" \
    "Pre-created AAP organization vcrunv1" "vcrunv1 AAP organization created"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" \
    "Pre-created AAP credential vcrunv1-vcluster" "vcrunv1 AAP credential created"
# The credential type is looked up by name, never by the instance's numeric id.
assert_contains "${WORKSPACE}/calls/aap.txt" \
    "GET credential_types/ OpenShift or Kubernetes API Bearer Token" \
    "the credential type is looked up by name"
assert_contains "${WORKSPACE}/calls/aap.txt" \
    "GET credentials/ vcrunv1-vcluster" "the run's credential is queried before create"
assert_file_exists "${WORKSPACE}/state/outer/aap/organization-vcrunb1" "vcrunb1 AAP organization recorded"
assert_file_exists "${WORKSPACE}/state/outer/aap/credential-vcrunb1-vcluster" "vcrunb1 AAP credential recorded"

echo
echo "== The realm JSON: rename, id drop, placeholder resolution =="
python3 - "${WORKSPACE}/calls/imported-realm-vcrunv1.json" \
    "${KEYCLOAK_ADMIN_USERNAME}" "${KEYCLOAK_ADMIN_PASSWORD}" <<'PYEOF' || fail "realm JSON assertions failed"
import json
import sys

realm_path, admin_username, admin_password = sys.argv[1], sys.argv[2], sys.argv[3]
with open(realm_path) as source:
    realm = json.load(source)

checks = []
checks.append(("realm renamed to the run", realm.get("realm") == "vcrunv1"))
checks.append(("top-level id dropped", "id" not in realm))

admin_user = next(u for u in realm["users"] if u["username"] == admin_username)
checks.append((
    "realm admin password resolved with sed-hostile characters intact",
    admin_user["credentials"][0]["value"] == admin_password,
))

controller = next(c for c in realm["clients"] if c["clientId"] == "osac-controller")
ui_backend = next(c for c in realm["clients"] if c["clientId"] == "osac-ui-backend")
checks.append(("controller client secret resolved", bool(controller["secret"])))
checks.append(("UI backend client secret resolved", bool(ui_backend["secret"])))

ui_client = next(c for c in realm["clients"] if c["clientId"] == "osac-ui")
checks.append((
    "UI URL resolved to the run's route",
    ui_client["rootUrl"] == "https://osac-ui-vcrunv1.apps.ci.example.com",
))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

assert_not_contains "${WORKSPACE}/calls/imported-realm-vcrunv1.json" "__OSAC_" "no unresolved placeholders in the realm"

echo
echo "== The realm's controller secret matches the vcluster credentials =="
controller_secret="$(python3 -c "
import json, sys
with open(sys.argv[1]) as source:
    realm = json.load(source)
print(next(c for c in realm['clients'] if c['clientId'] == 'osac-controller')['secret'])
" "${WORKSPACE}/calls/imported-realm-vcrunv1.json")"
assert_contains "${APPLIES}" "client-secret: ${controller_secret}" "vcluster controller credentials hold the realm's secret"

echo
echo "== Fixture user passwords are set with JSON-safe encoding =="
# Both setups reset the same 8 fixture users of realm.json, so 16 payloads.
python3 - "${WORKSPACE}/calls/reset-passwords.txt" "${KEYCLOAK_DEFAULT_USER_PASSWORD}" <<'PYEOF' || fail "reset-password assertions failed"
import json
import sys

password_path, expected_password = sys.argv[1], sys.argv[2]
with open(password_path) as source:
    payloads = [json.loads(line) for line in source if line.strip()]

checks = []
checks.append(("one reset per fixture user per run (8 users x 2 runs)", len(payloads) == 16))
for payload in payloads:
    checks.append((
        "password payload for a fixture user is correctly encoded",
        payload == {"type": "password", "value": expected_password, "temporary": False},
    ))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF
assert_contains "${WORKSPACE}/calls/user-queries.txt" "tenant1_admin" "fixture user tenant1_admin looked up"
assert_not_contains "${WORKSPACE}/calls/user-queries.txt" "service-account-" "service-account users are skipped"

echo
echo "== The controller client's service account gets its realm-management roles =="
assert_contains "${WORKSPACE}/calls/client-queries.txt" "osac-controller" "controller client looked up"
assert_contains "${WORKSPACE}/calls/client-queries.txt" "realm-management" "realm-management client looked up"
python3 - "${WORKSPACE}/calls/role-mappings.txt" <<'PYEOF' || fail "role-grant assertions failed"
import json
import sys

with open(sys.argv[1]) as source:
    calls = [line.split(" ", 2) for line in source if line.strip()]

checks = []
grants = [json.loads(data) for method, url, data in calls if method == "POST"]
revocations = [json.loads(data) for method, url, data in calls if method == "DELETE"]
checks.append(("one role grant and one revocation per run (2 runs)", len(grants) == 2 and len(revocations) == 2))
for grant in grants:
    role_names = sorted(role["name"] for role in grant)
    checks.append((
        "the grant carries create-client and view-clients",
        role_names == ["create-client", "view-clients"],
    ))
for revocation in revocations:
    checks.append((
        "the revocation removes manage-clients",
        [role["name"] for role in revocation] == ["manage-clients"],
    ))
for method, url, data in calls:
    checks.append((
        "the mapping targets the controller's service-account user in realm-management",
        "/users/sa-user-client-id-osac-controller/role-mappings/clients/client-id-realm-management" in url,
    ))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

echo
echo "== The registration policies allow the service-account client shape =="
python3 - "${WORKSPACE}/calls/component-puts.txt" <<'PYEOF' || fail "registration-policy assertions failed"
import json
import sys

with open(sys.argv[1]) as source:
    components = [json.loads(line) for line in source if line.strip()]

checks = []
by_provider = {component["providerId"]: component for component in components}
checks.append(("both policy components updated (per run: 2 runs x 2)", len(components) == 4))
mappers = by_provider.get("allowed-protocol-mappers", {}).get("config", {}).get("allowed-protocol-mapper-types", [])
checks.append((
    "the protocol-mapper allowlist carries the tenant-client mappers",
    all(mapper in mappers for mapper in ("oidc-hardcoded-claim-mapper", "oidc-audience-mapper", "oidc-usersessionmodel-note-mapper")),
))
scopes = by_provider.get("allowed-client-templates", {}).get("config", {}).get("allowed-client-scopes", [])
checks.append(("the client-scope allowlist carries service_account", "service_account" in scopes))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF
python3 - "${WORKSPACE}/calls/client-policies-profiles.txt" "${WORKSPACE}/calls/client-policies-policies.txt" <<'PYEOF' || fail "registration-token-policy assertions failed"
import json
import sys

with open(sys.argv[1]) as source:
    profile_payloads = [json.loads(line) for line in source if line.strip()]
with open(sys.argv[2]) as source:
    policy_payloads = [json.loads(line) for line in source if line.strip()]

checks = []
checks.append(("one profile and one policy PUT per run (2 runs)", len(profile_payloads) == 2 and len(policy_payloads) == 2))
for payload in profile_payloads:
    profile = next(p for p in payload["profiles"] if p["name"] == "osac-service-account-registration-token-reuse")
    executors = [executor["executor"] for executor in profile["executors"]]
    checks.append((
        "the profile disables registration-token rotation",
        "registration-access-token-rotation-disabled" in executors,
    ))
for payload in policy_payloads:
    policy = next(p for p in payload["policies"] if p["name"] == "osac-service-account-registration-token-reuse")
    checks.append((
        "the policy binds the profile to registration-token updates",
        policy["conditions"][0]["configuration"]["update-client-source"] == ["ByRegistrationAccessToken"]
        and policy["profiles"] == ["osac-service-account-registration-token-reuse"],
    ))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

echo
echo "== The per-run values overlay =="
OVERLAY="${REPO_ROOT}/.vcluster-runs/vcrunv1/instance-values.yaml"
assert_file_exists "${OVERLAY}" "overlay written"
python3 - "${OVERLAY}" <<'PYEOF' || fail "overlay assertions failed"
import sys

import yaml

with open(sys.argv[1]) as source:
    values = yaml.safe_load(source)

checks = [
    ("instanceId", values["global"]["instanceId"] == "vcrunv1"),
    ("eventTopicPrefix", values["global"]["eventTopicPrefix"] == "vcrunv1.events."),
    ("issuer realm", values["service"]["auth"]["issuerUrl"].endswith("/realms/vcrunv1")),
    ("vault issuer realm", values["service"]["vault"]["keycloakIssuerUrl"].endswith("/realms/vcrunv1")),
    ("ui issuer realm", values["ui"]["auth"]["oidcIssuerURL"].endswith("/realms/vcrunv1")),
    ("vault namespace", values["service"]["vault"]["namespace"] == "vcrunv1"),
    ("controller credentials", values["service"]["auth"]["controllerCredentials"][0]["secret"]["name"] == "vcrunv1-fulfillment-controller-credentials"),
    ("idp credentials", values["service"]["idp"]["credentials"][0]["secret"]["name"] == "vcrunv1-fulfillment-controller-credentials"),
    ("ui backend credentials", values["ui"]["auth"]["serviceAccount"]["credentialsSecret"] == "vcrunv1-osac-ui-backend-credentials"),
    ("service db config", values["service"]["database"]["connection"][0]["secret"]["name"] == "vcrunv1-db-config"),
    ("service db cert", values["service"]["database"]["connection"][1]["secret"]["name"] == "vcrunv1-db-client-cert"),
    ("metering db config", values["metering"]["database"]["connection"][0]["secret"]["name"] == "vcrunv1-db-metering-config"),
    ("metering db cert", values["metering"]["database"]["connection"][1]["secret"]["name"] == "vcrunv1-db-metering-client-cert"),
    ("kafka connection", values["service"]["kafka"]["connection"][0]["secret"]["name"] == "vcrunv1-fulfillment-service-kafka"),
    ("operator template prefix", values["operator"]["aap"]["templatePrefix"] == "vcrunv1"),
    ("operator aap url", values["operator"]["aap"]["url"] == "https://osac-aap.apps.ci.example.com/api/controller"),
    ("operator fulfillment credentials", values["operator"]["fulfillment"]["credentials"]["secretName"] == "vcrunv1-fulfillment-controller-credentials"),
    ("aap api server url", values["aap"]["vcluster"]["apiServerUrl"] == "https://vcrunv1.vc-vcrunv1.svc.cluster.local"),
    ("aap token secret", values["aap"]["vcluster"]["tokenSecret"] == {"name": "vcrunv1-aap-vcluster-token", "key": "token"}),
    ("no aap.organization", "organization" not in values.get("aap", {})),
    ("no aap.templatePrefix", "templatePrefix" not in values.get("aap", {})),
    # VMaaS suite: the vmaas service key restates the profile default and
    # nothing else is toggled.
    ("vmaas service enabled", values["global"]["services"] == {"vmaas": {"enabled": True}}),
    ("no networking override", "networking" not in values["global"]),
    ("no bmf block", "bmf" not in values),
    ("no clusterVersions block", "clusterVersions" not in values),
    ("no controller overrides", "controllers" not in values["operator"]),
    ("no ignition override", "ignition" not in values["operator"]),
    ("no instance group overrides", "instanceGroups" not in values.get("aap", {})),
]

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

echo
echo "== The BMaaS overlay selects the suite =="
BMAAS_OVERLAY="${REPO_ROOT}/.vcluster-runs/vcrunb1/instance-values.yaml"
assert_file_exists "${BMAAS_OVERLAY}" "BMaaS overlay written"
python3 - "${BMAAS_OVERLAY}" <<'PYEOF' || fail "BMaaS overlay assertions failed"
import sys

import yaml

with open(sys.argv[1]) as source:
    values = yaml.safe_load(source)

checks = [
    ("instanceId", values["global"]["instanceId"] == "vcrunb1"),
    ("bmaas service enabled", values["global"]["services"]["bmaas"]["enabled"] is True),
    ("vmaas service disabled", values["global"]["services"]["vmaas"]["enabled"] is False),
    ("caas absent", "caas" not in values["global"]["services"]),
    ("k8s manager cleared", values["global"]["networking"]["k8sManager"] == ""),
    ("cluster fulfillment instance group", values["aap"]["instanceGroups"]["clusterFulfillment"]["enabled"] is True),
    ("bmf metal3 namespace", values["bmf"]["metal3"] == {"enabled": True, "namespace": "vcrunb1-hosts"}),
    ("bmf aap url", values["bmf"]["env"]["aapUrl"] == "https://osac-aap.apps.ci.example.com/api/controller"),
    ("bmf aap insecure", values["bmf"]["env"]["aapInsecureSkipVerify"] == "true"),
    ("bmf aap template prefix", values["bmf"]["env"]["aapTemplatePrefix"] == "vcrunb1"),
    ("bmf issuer realm", values["bmf"]["secretAPI"]["issuerUrl"].endswith("/realms/vcrunb1")),
    ("bmf credentials secret", values["bmf"]["secretAPI"]["credentialsSecret"] == "vcrunb1-fulfillment-controller-credentials"),
    ("operator aap url", values["operator"]["aap"]["url"] == "https://osac-aap.apps.ci.example.com/api/controller"),
    ("no clusterVersions block", "clusterVersions" not in values),
]

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

echo
echo "== The printed make command =="
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "--values ${OVERLAY}" "make command passes the overlay"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "fulfillment-api-vcrunv1.${OUTER_DOMAIN}" "make command passes the run-prefixed API hostname"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "osac-ui-vcrunv1.${OUTER_DOMAIN}" "make command passes the run-prefixed UI hostname"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "OSAC_KEYCLOAK_REALM=vcrunv1" "printed hint names the run's realm"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "aap.controllerUrl=https://osac-aap.${OUTER_DOMAIN}" "make command passes the shared AAP controller URL (resolved from the route)"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "aap.bootstrap.adminPasswordSecret.name=osac-aap-admin-password" "make command passes the AAP admin password secret name"

echo
echo "== Isolation between the two runs =="
assert_file_exists "${WORKSPACE}/state/outer/kafkauser/vcrunv1-fulfillment-service" "vcrunv1 KafkaUser exists in the outer cluster"
assert_file_exists "${WORKSPACE}/state/outer/kafkauser/vcrunb1-fulfillment-service" "vcrunb1 KafkaUser exists in the outer cluster"
assert_file_exists "${WORKSPACE}/state/outer/realm/vcrunv1" "realm vcrunv1 exists"
assert_file_exists "${WORKSPACE}/state/outer/realm/vcrunb1" "realm vcrunb1 exists"
assert_file_exists "${WORKSPACE}/state/vcluster-vcrunv1/secret/osac/vcrunv1-aap-vcluster-token" "vcrunv1's AAP token secret is inside its vcluster"
assert_file_exists "${WORKSPACE}/state/vcluster-vcrunb1/secret/osac/vcrunb1-aap-vcluster-token" "vcrunb1's AAP token secret is inside its vcluster"
assert_file_absent "${WORKSPACE}/state/vcluster-vcrunv1/secret/osac/vcrunb1-aap-vcluster-token" "vcrunb1's AAP token secret is not in vcrunv1"

echo
echo "== The orders namespace is reused, not created or labelled =="
# The outer cluster came with its own osac namespace (seeded above), so the
# setup must reuse it: no labelled Namespace apply, no label written. (The
# plain "kind: Namespace" applies in the log are the vcluster's own osac
# and osac-kafka namespaces, created inside the vcluster.)
assert_not_contains "${APPLIES}" "osac.openshift.io/instance:" "no labelled Namespace is applied when osac exists"
assert_file_absent "${WORKSPACE}/state/outer/namespace/osac/instance-label" "the pre-existing osac namespace carries no instance label"
assert_contains "${WORKSPACE}/calls/setup-vcrunv1.log" "already exists on the outer cluster; the run reuses it" "vcrunv1 setup reports the reuse"
assert_contains "${WORKSPACE}/calls/setup-vcrunb1.log" "already exists on the outer cluster; the run reuses it" "vcrunb1 setup reports the reuse"

###############################################################################
# Routes: publishing before and after the install
###############################################################################

ROUTE_LOG="${WORKSPACE}/calls/routes-applied.txt"
VCLUSTER_KUBECONFIG="${REPO_ROOT}/.vcluster-runs/vcrunv1/kubeconfig"

# The services the install leaves in the run's host namespace, under the
# syncer's names and with the ports the routes need. This test has no
# install, so seed them; the post-install publisher must discover them.
seed_synced_services() {
    local run="$1" component port root
    root="${WORKSPACE}/state/outer/service/vc-${run}"
    for entry in \
        "fulfillment-api:external-api" \
        "fulfillment-internal-api:internal-api" \
        "osac-ui:http" \
        "osac-metering-echo-adapter:http"; do
        component="${entry%%:*}"
        port="${entry##*:}"
        mkdir -p "${root}/${component}-x-osac-x-${run}"
        printf '%s\n' "${port}" >"${root}/${component}-x-osac-x-${run}/ports"
    done
}

# Parse the Route manifests the oc stub applied and check every field the
# route contract fixes: one route per component, each with a name, the
# run-prefixed hostname, the syncer's backend service, its port and its TLS
# termination.
assert_published_routes() {
    local log="$1" mode="$2"
    python3 - "${log}" "${mode}" <<'PYEOF' || fail "route assertions failed (${mode})"
import sys

import yaml

log, mode = sys.argv[1], sys.argv[2]
with open(log) as source:
    routes = [document for document in yaml.safe_load_all(source) if document]

expected = {
    "fulfillment-api": ("fulfillment-api", "external-api", "passthrough"),
    "fulfillment-internal-api": ("fulfillment-internal-api", "internal-api", "passthrough"),
    "osac-ui": ("osac-ui", "http", "edge"),
    "osac-metering-echo-adapter": ("osac-metering-echo-adapter", "http", "edge"),
}
checks = [("exactly four routes are applied", len(routes) == 4)]
checks.append((
    "every applied Route has a metadata.name",
    all(document.get("metadata", {}).get("name") for document in routes),
))
by_name = {
    document["metadata"]["name"]: document
    for document in routes
    if document.get("metadata", {}).get("name")
}
checks.append((
    "the four expected route names are applied",
    sorted(by_name) == sorted(expected),
))
for name, (component, port, termination) in expected.items():
    spec = by_name.get(name, {}).get("spec", {})
    checks.append((f"{name} host", spec.get("host") == f"{component}-vcrunv1.apps.ci.example.com"))
    checks.append((f"{name} backend", spec.get("to", {}).get("name") == f"{component}-x-osac-x-vcrunv1"))
    checks.append((f"{name} port", spec.get("port", {}).get("targetPort") == port))
    checks.append((f"{name} termination", spec.get("tls", {}).get("termination") == termination))

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + f"{mode}: {description}")
if failed:
    sys.exit(1)
PYEOF
}

echo
echo "== The routes are published before the install =="
: >"${ROUTE_LOG}"
if "${ROUTES_SCRIPT}" vcrunv1 --before-install >"${WORKSPACE}/calls/routes-before-install.log" 2>&1; then
    echo "ok: the route publisher ran in --before-install mode"
else
    cat "${WORKSPACE}/calls/routes-before-install.log"
    fail "the route publisher failed in --before-install mode"
fi
assert_contains "${WORKSPACE}/calls/routes-before-install.log" \
    "Routes published BEFORE the install" "the publisher reports the before-install mode"
assert_count "${WORKSPACE}/calls/routes-before-install.log" \
    "pointing the route at the syncer name" 4 \
    "all four before-install routes point at the syncer's service names"
assert_not_contains "${WORKSPACE}/calls/routes-before-install.log" \
    "admitted" "the before-install mode skips the admission wait"
assert_published_routes "${ROUTE_LOG}" "before-install"

echo
echo "== The routes are reconciled against the installed services =="
seed_synced_services vcrunv1
: >"${ROUTE_LOG}"
if "${ROUTES_SCRIPT}" vcrunv1 >"${WORKSPACE}/calls/routes-after-install.log" 2>&1; then
    echo "ok: the route publisher ran after the install"
else
    cat "${WORKSPACE}/calls/routes-after-install.log"
    fail "the route publisher failed after the install"
fi
assert_not_contains "${WORKSPACE}/calls/routes-after-install.log" \
    "does not exist yet" "the post-install run discovers the synced services"
assert_contains "${WORKSPACE}/calls/routes-after-install.log" \
    "Routes published and admitted in namespace vc-vcrunv1" \
    "the post-install run waits for the router to admit the routes"
assert_published_routes "${ROUTE_LOG}" "after-install"
assert_file_exists "${WORKSPACE}/state/outer/route/vc-vcrunv1/osac-metering-echo-adapter/admitted" \
    "the metering adapter route is admitted"

echo
echo "== A comment line in the route table fails the publisher (N1) =="
PATCHED_ROUTES="${WORKSPACE}/bin/publish-routes-with-comment.sh"
python3 - "${ROUTES_SCRIPT}" "${PATCHED_ROUTES}" <<'PYEOF' || fail "could not build the patched route publisher"
import sys

source, destination = sys.argv[1], sys.argv[2]
with open(source) as handle:
    text = handle.read()
marker = "done <<'EOF'\n"
if text.count(marker) != 1:
    raise SystemExit(f"expected one route here-document, found {text.count(marker)}")
with open(destination, "w") as handle:
    handle.write(text.replace(marker, marker + "# a comment that must not be a route\n"))
PYEOF
chmod +x "${PATCHED_ROUTES}"
: >"${ROUTE_LOG}"
if "${PATCHED_ROUTES}" vcrunv1 --before-install >"${WORKSPACE}/calls/routes-comment.log" 2>&1; then
    fail "a comment line in the route table was published as a route"
else
    echo "ok: a comment line in the route table fails the publisher"
fi
assert_contains "${WORKSPACE}/calls/routes-comment.log" "has no metadata.name" \
    "the failure names the Route a comment line left without a name"

###############################################################################
# Post-install wiring
###############################################################################

echo
echo "== The post-install script refuses a missing or dash-carrying run name =="
if "${POSTINSTALL_SCRIPT}" >"${WORKSPACE}/calls/postinstall-noname.log" 2>&1; then
    fail "the post-install script ran without a run name"
else
    echo "ok: the post-install script fails without a run name"
fi
assert_contains "${WORKSPACE}/calls/postinstall-noname.log" "Usage:" \
    "the failure prints the usage"
if "${POSTINSTALL_SCRIPT}" vcrun-1 >"${WORKSPACE}/calls/postinstall-dashname.log" 2>&1; then
    fail "the post-install script accepted a run name with '-'"
else
    echo "ok: the post-install script rejects '-' in the run name"
fi
assert_contains "${WORKSPACE}/calls/postinstall-dashname.log" "with no '-'" \
    "the failure explains the run-name rule"

echo
echo "== The post-install wiring runs against the stubs =="
SERVICE_CA_STATE="${WORKSPACE}/state/vcluster-vcrunv1/configmap/osac/openshift-service-ca.crt/service-ca.crt"
SERVICE_CA_BEFORE="$(cat "${SERVICE_CA_STATE}")"
if VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG}" "${POSTINSTALL_SCRIPT}" vcrunv1 \
    >"${WORKSPACE}/calls/postinstall-vcrunv1.log" 2>&1; then
    echo "ok: the post-install script completed"
else
    cat "${WORKSPACE}/calls/postinstall-vcrunv1.log"
    fail "the post-install script failed"
fi
assert_contains "${WORKSPACE}/calls/postinstall-vcrunv1.log" \
    "Post-install wiring complete for run vcrunv1" "the post-install script reports success"
assert_contains "${WORKSPACE}/calls/postinstall-vcrunv1.log" \
    "Keycloak issuer: https://keycloak-keycloak.apps.ci.example.com/realms/vcrunv1" \
    "the issuer is the run's realm on the outer domain"

echo
echo "== The OpenBao namespace, JWT auth, policy and role are wired =="
assert_contains "${WORKSPACE}/calls/bao.txt" "namespace create vcrunv1" \
    "the run's OpenBao namespace is created"
assert_contains "${WORKSPACE}/calls/bao.txt" "auth enable -namespace=vcrunv1 -path=jwt jwt" \
    "JWT auth is enabled at path jwt"
assert_contains "${WORKSPACE}/calls/bao.txt" "read -namespace=vcrunv1 -format=json sys/auth/jwt" \
    "the jwt mount is verified by type, not by the enable answer"
assert_contains "${WORKSPACE}/state/openbao/policy-vcrunv1-lifecycle" "sys/namespaces" \
    "the lifecycle policy is written"
BAO_WRITES="${WORKSPACE}/state/openbao/writes-vcrunv1.txt"
assert_contains "${BAO_WRITES}" \
    "auth/jwt/config|oidc_discovery_url=https://keycloak-keycloak.apps.ci.example.com/realms/vcrunv1" \
    "the JWT auth config trusts the run's realm"
assert_contains "${BAO_WRITES}" "default_role=lifecycle" \
    "the JWT auth config defaults to the lifecycle role"
assert_contains "${BAO_WRITES}" "auth/jwt/role/lifecycle|role_type=jwt" \
    "the lifecycle role is a JWT role"
assert_contains "${BAO_WRITES}" "bound_audiences=osac-api" \
    "the role binds the osac-api audience"
assert_contains "${BAO_WRITES}" "user_claim=sub" "the role uses the sub claim"
assert_contains "${BAO_WRITES}" "token_ttl=1h" "the role issues 1h tokens"

echo
echo "== An existing, correct service CA ConfigMap is left untouched =="
assert_contains "${WORKSPACE}/calls/postinstall-vcrunv1.log" \
    "ConfigMap openshift-service-ca.crt already exists in the vcluster namespace osac with the expected keys; leaving it." \
    "the post-install script reports the existing ConfigMap"
if [[ "$(cat "${SERVICE_CA_STATE}")" == "${SERVICE_CA_BEFORE}" ]]; then
    echo "ok: the existing ConfigMap content is untouched"
else
    fail "the post-install script overwrote the vcluster ConfigMap"
fi

echo
echo "== The unprefixed controller credentials Secret is copied =="
COPIED_SECRET="${WORKSPACE}/state/vcluster-vcrunv1/secret/osac/fulfillment-controller-credentials"
SOURCE_SECRET="${WORKSPACE}/state/vcluster-vcrunv1/secret/osac/vcrunv1-fulfillment-controller-credentials"
assert_contains "${WORKSPACE}/calls/postinstall-vcrunv1.log" \
    "Copied Secret vcrunv1-fulfillment-controller-credentials to fulfillment-controller-credentials" \
    "the post-install script reports the copy"
assert_file_exists "${COPIED_SECRET}/client-id" "the unprefixed credentials Secret exists"
assert_contains "${COPIED_SECRET}/client-id" "osac-controller" \
    "the copied Secret carries the realm client id"
if cmp -s "${SOURCE_SECRET}/client-secret" "${COPIED_SECRET}/client-secret"; then
    echo "ok: the copied Secret carries the source client secret"
else
    fail "the copied Secret's client secret differs from the prefixed source"
fi

echo
echo "== The post-install script refuses a ConfigMap with a different key set =="
# Plant an extra key in the vcluster's copy: a different key set means the
# object belongs to the chart or an earlier install, so it must not be
# overwritten.
SERVICE_CA_DIR="${WORKSPACE}/state/vcluster-vcrunv1/configmap/osac/openshift-service-ca.crt"
printf -- '-----BEGIN CERTIFICATE-----\nstub-other-ca\n-----END CERTIFICATE-----\n' \
    >"${SERVICE_CA_DIR}/unexpected-ca.crt"
if VCLUSTER_KUBECONFIG="${VCLUSTER_KUBECONFIG}" "${POSTINSTALL_SCRIPT}" vcrunv1 \
    >"${WORKSPACE}/calls/postinstall-mismatch.log" 2>&1; then
    fail "the post-install script overwrote a vcluster ConfigMap with a different key set"
else
    echo "ok: the post-install script refuses a ConfigMap with a different key set"
fi
assert_contains "${WORKSPACE}/calls/postinstall-mismatch.log" "different key set" \
    "the failure explains the key-set mismatch"
assert_contains "${WORKSPACE}/calls/postinstall-mismatch.log" "unexpected-ca.crt" \
    "the failure lists the vcluster's keys"
assert_contains "${WORKSPACE}/calls/postinstall-mismatch.log" \
    "OpenBao namespace vcrunv1 already exists." \
    "the OpenBao namespace step is idempotent"
assert_contains "${WORKSPACE}/calls/postinstall-mismatch.log" \
    "JWT auth already enabled at jwt in namespace vcrunv1." \
    "the JWT auth step is idempotent"
rm -f "${SERVICE_CA_DIR}/unexpected-ca.crt"

###############################################################################
# Teardown
###############################################################################

# A decoy belonging to a run whose name starts with vcrunv1: the teardown of
# vcrunv1 must not match or delete it (name anchoring).
mkdir -p "${WORKSPACE}/state/outer/secret/osac-kafka/vcrunv10-osac-metering"
echo "stub-password-vcrunv10-osac-metering" \
    >"${WORKSPACE}/state/outer/secret/osac-kafka/vcrunv10-osac-metering/password"

echo
echo "== Tearing down run vcrunv1 (vcrunb1 and vcrunv10 stay) =="
"${TEARDOWN_SCRIPT}" vcrunv1 >"${WORKSPACE}/calls/teardown-vcrunv1.log" 2>&1 \
    || { cat "${WORKSPACE}/calls/teardown-vcrunv1.log"; fail "teardown of vcrunv1 failed"; }
assert_contains "${WORKSPACE}/calls/teardown-vcrunv1.log" "Teardown complete" "teardown reports success"
# A VMaaS run has no <run>-hosts namespace, so the teardown must skip the
# BMH step rather than call libvirt (its name carries no b/c suite letter).
assert_contains "${WORKSPACE}/calls/teardown-vcrunv1.log" \
    "has no virtual bare-metal hosts (no namespace vcrunv1-hosts" \
    "the VMaaS teardown skips the BMH cleanup"

echo
echo "== vcrunv1's objects are gone, vcrunb1's and vcrunv10's remain =="
assert_file_absent "${WORKSPACE}/state/outer/namespace/vc-vcrunv1" "namespace vc-vcrunv1 deleted"
assert_file_absent "${WORKSPACE}/state/outer/kafkauser/vcrunv1-fulfillment-service" "vcrunv1 fulfillment KafkaUser deleted"
assert_file_absent "${WORKSPACE}/state/outer/kafkauser/vcrunv1-osac-metering" "vcrunv1 metering KafkaUser deleted"
assert_file_absent "${WORKSPACE}/state/outer/secret/osac-kafka/vcrunv1-fulfillment-service" "vcrunv1 Strimzi secret deleted"
assert_file_absent "${WORKSPACE}/state/outer/realm/vcrunv1" "realm vcrunv1 deleted"
assert_file_absent "${REPO_ROOT}/.vcluster-runs/vcrunv1" "output files deleted"
assert_file_exists "${WORKSPACE}/state/outer/kafkauser/vcrunb1-fulfillment-service" "vcrunb1 KafkaUser untouched"
assert_file_exists "${WORKSPACE}/state/outer/secret/osac-kafka/vcrunb1-osac-metering" "vcrunb1 Strimzi secret untouched"
assert_file_exists "${WORKSPACE}/state/outer/realm/vcrunb1" "realm vcrunb1 untouched"
assert_file_exists "${WORKSPACE}/state/outer/secret/osac-kafka/vcrunv10-osac-metering" "vcrunv10 decoy untouched (name anchoring)"
assert_file_exists "${REPO_ROOT}/.vcluster-runs/vcrunb1" "vcrunb1 output files untouched"
# The orders namespace pre-existed the runs, so the teardown of vcrunv1
# must leave it exactly as it was.
assert_file_exists "${WORKSPACE}/state/outer/namespace/osac" "the pre-existing orders namespace survives the teardown"
assert_contains "${WORKSPACE}/calls/teardown-vcrunv1.log" "carries no osac.openshift.io/instance label" "teardown explains why the orders namespace stays"
assert_not_contains "${WORKSPACE}/calls/teardown-vcrunv1.log" "kubectl delete namespace osac" "the pre-existing orders namespace is not deleted"

echo
echo "== The vcluster release was found, uninstalled, and is gone =="
# helm list must honor --all (the teardown no longer uses --filter) and
# --short, and helm uninstall must mutate the stub's release state. grep
# exits non-zero on no match; under pipefail that would kill the test
# silently, so every match is checked explicitly instead.
assert_contains "${WORKSPACE}/calls/all-calls.txt" \
    "helm list --namespace vc-vcrunv1 --all --short" \
    "the teardown lists the run's releases with --all --short"
assert_contains "${WORKSPACE}/calls/all-calls.txt" \
    "helm list -A --all --short" \
    "the post-teardown verification lists releases across namespaces"
uninstall_line="$(grep -n "helm uninstall vcrunv1" "${WORKSPACE}/calls/all-calls.txt" | cut -d: -f1 || true)"
delete_namespace_line="$(grep -n "kubectl delete namespace vc-vcrunv1" "${WORKSPACE}/calls/all-calls.txt" | cut -d: -f1 || true)"
if [[ -n "${uninstall_line}" ]]; then
    echo "ok: the teardown uninstalls the run's helm release"
else
    fail "the teardown never uninstalled the run's helm release"
fi
if [[ -n "${uninstall_line}" && -n "${delete_namespace_line}" \
    && "${uninstall_line}" -lt "${delete_namespace_line}" ]]; then
    echo "ok: helm uninstall of the vcluster precedes the namespace deletion"
else
    fail "helm uninstall of the vcluster does not precede the namespace deletion (uninstall line '${uninstall_line}', namespace deletion line '${delete_namespace_line}')"
    echo "--- all-calls.txt (teardown of vcrunv1 onwards) ---" >&2
    grep -n "vcrunv1" "${WORKSPACE}/calls/all-calls.txt" | tail -20 >&2
fi
assert_file_absent "${WORKSPACE}/state/outer/helmrelease/vc-vcrunv1__vcrunv1" \
    "the stub release is removed by helm uninstall"
assert_not_contains "${WORKSPACE}/calls/teardown-vcrunv1.log" "helm release(s):" \
    "the post-teardown verification sees no leftover release"

###############################################################################
# A CaaS run on an outer cluster without an osac namespace
###############################################################################

# Remove the pre-seeded orders namespace: an outer cluster whose osac
# namespace does not exist (the AAP placed elsewhere, say). The next run
# must create it, labelled, and its teardown must delete it again.
rm -rf "${WORKSPACE}/state/outer/namespace/osac"

echo
echo "== Setting up run vcrunc1 (CaaS, orders namespace absent) =="
run_setup vcrunc1 --skip-bmhs >"${WORKSPACE}/calls/setup-vcrunc1.log" 2>&1 \
    || { cat "${WORKSPACE}/calls/setup-vcrunc1.log"; fail "setup for vcrunc1 failed"; }
assert_contains "${WORKSPACE}/calls/setup-vcrunc1.log" \
    "BMH provisioning deferred (--skip-bmhs)" "vcrunc1 setup defers BMH provisioning"

echo
echo "== The run created the orders namespace, labelled with its name =="
assert_contains "${APPLIES}" "^kind: Namespace$" "a Namespace object is applied when osac is absent"
assert_contains "${APPLIES}" "osac.openshift.io/instance: vcrunc1" "the orders namespace carries the run's instance label"
assert_file_exists "${WORKSPACE}/state/outer/namespace/osac/instance-label" "the label is recorded on the namespace"
assert_contains "${WORKSPACE}/calls/setup-vcrunc1.log" "Created namespace osac on the outer cluster" "setup reports the creation"

echo
echo "== The CaaS overlay selects the suite =="
CAAS_OVERLAY="${REPO_ROOT}/.vcluster-runs/vcrunc1/instance-values.yaml"
assert_file_exists "${CAAS_OVERLAY}" "CaaS overlay written"
python3 - "${CAAS_OVERLAY}" <<'PYEOF' || fail "CaaS overlay assertions failed"
import sys

import yaml

with open(sys.argv[1]) as source:
    values = yaml.safe_load(source)

cluster_fulfillment = values["aap"]["instanceGroups"]["clusterFulfillment"]
checks = [
    ("instanceId", values["global"]["instanceId"] == "vcrunc1"),
    ("caas service enabled", values["global"]["services"]["caas"]["enabled"] is True),
    ("bmaas service enabled", values["global"]["services"]["bmaas"]["enabled"] is True),
    ("vmaas service stays on", values["global"]["services"]["vmaas"]["enabled"] is True),
    ("agentless_net fabric manager", values["global"]["networking"]["fabricManager"] == "agentless_net"),
    ("compute instance controller off", values["operator"]["controllers"]["computeInstance"] is False),
    ("ingress CA trusted", values["operator"]["ignition"]["trustIngressCA"] is True),
    (
        "cluster fulfillment config",
        cluster_fulfillment["config"] == {
            "HOSTED_CLUSTER_CONTROLLER_AVAILABILITY_POLICY": "SingleReplica",
            "HOSTED_CLUSTER_INFRASTRUCTURE_AVAILABILITY_POLICY": "SingleReplica",
            "HOSTED_CLUSTER_BASE_DOMAIN": "hosted.ci.example.com",
            "CI_GUEST_INGRESS_IP_RANGE": "192.0.2.240-192.0.2.250",
            "DNS_CLASS": "dns.rfc2136.dns",
            "DNS_ZONE": "hosted.ci.example.com",
            "EXTERNAL_ACCESS_BASE_DOMAIN": "hosted.ci.example.com",
            "EXTERNAL_ACCESS_SUPPORTED_BASE_DOMAINS": "hosted.ci.example.com",
            "DNS_RFC2136_SERVER": "192.0.2.53",
            "DNS_RFC2136_PORT": "5333",
            "DNS_RFC2136_PROTOCOL": "udp",
            "DNS_RFC2136_KEY_NAME": "osac-ci-test-key",
            "DNS_RFC2136_KEY_ALGORITHM": "hmac-sha256",
            "DNS_SERVER": "192.0.2.53",
        },
    ),
    (
        "cluster fulfillment DNS key secret",
        cluster_fulfillment["secret"]
        == {"DNS_RFC2136_KEY_SECRET": "c3R1Yi10c2lnLXNlY3JldA=="},
    ),
    ("cluster fulfillment enabled", cluster_fulfillment["enabled"] is True),
    (
        "cluster versions",
        values["clusterVersions"] == {
            "enabled": True,
            "versions": [
                {"version": "4.20.0", "image": "quay.io/openshift-release-dev/ocp-release:4.20.0-multi"},
                {
                    "version": "4.22.0",
                    "image": "quay.io/openshift-release-dev/ocp-release:4.22.0-multi",
                    "default": True,
                    "diskImage": {"name": "rhcos-4-22", "sourceRef": "oci://quay.io/osac-project/rhcos:4.22.0"},
                },
            ],
        },
    ),
    ("bmf metal3 namespace", values["bmf"]["metal3"] == {"enabled": True, "namespace": "vcrunc1-hosts"}),
    ("bmf aap template prefix", values["bmf"]["env"]["aapTemplatePrefix"] == "vcrunc1"),
    ("bmf credentials secret", values["bmf"]["secretAPI"]["credentialsSecret"] == "vcrunc1-fulfillment-controller-credentials"),
    ("k8s manager not overridden", "k8sManager" not in values["global"]["networking"]),
]

failed = [description for description, ok in checks if not ok]
for description, ok in checks:
    print(("ok: " if ok else "FAIL: ") + description)
if failed:
    sys.exit(1)
PYEOF

echo
echo "== Tearing down run vcrunc1 deletes the orders namespace it created =="
"${TEARDOWN_SCRIPT}" vcrunc1 >"${WORKSPACE}/calls/teardown-vcrunc1.log" 2>&1 \
    || { cat "${WORKSPACE}/calls/teardown-vcrunc1.log"; fail "teardown of vcrunc1 failed"; }
assert_contains "${WORKSPACE}/calls/teardown-vcrunc1.log" "Teardown complete" "vcrunc1 teardown reports success"
assert_file_absent "${WORKSPACE}/state/outer/namespace/osac" "the orders namespace the run created is deleted"
assert_file_absent "${WORKSPACE}/state/outer/helmrelease/vc-vcrunc1__vcrunc1" \
    "the CaaS run's stub release is removed too"
# The CaaS run deferred its hosts (--skip-bmhs) but carries the c suite
# letter, so the BMH step runs and must report that there is nothing to
# clean up rather than failing.
assert_contains "${WORKSPACE}/calls/teardown-vcrunc1.log" \
    "has no virtual bare-metal hosts on this machine or in namespace vcrunc1-hosts" \
    "the deferred CaaS run has no hosts to clean up"

echo
echo "== A leftover fails the teardown loudly =="
mkdir -p "${WORKSPACE}/state/outer/secret/osac-kafka/vcrunb1-stray-secret"
echo "leftover" >"${WORKSPACE}/state/outer/secret/osac-kafka/vcrunb1-stray-secret/password"
if "${TEARDOWN_SCRIPT}" vcrunb1 >"${WORKSPACE}/calls/teardown-vcrunb1.log" 2>&1; then
    fail "teardown of vcrunb1 succeeded with a leftover present"
else
    echo "ok: teardown of vcrunb1 failed with a leftover present"
fi
assert_contains "${WORKSPACE}/calls/teardown-vcrunb1.log" "secret/vcrunb1-stray-secret" "failure names the leftover object"

echo
if [[ "${FAILURES}" -eq 0 ]]; then
    echo "ALL CHECKS PASSED"
else
    echo "${FAILURES} CHECK(S) FAILED" >&2
    exit 1
fi
