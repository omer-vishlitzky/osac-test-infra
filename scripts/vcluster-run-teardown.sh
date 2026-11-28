#!/usr/bin/env bash
# vcluster-run-teardown.sh -- remove one OSAC E2E run's objects from the
# shared outer cluster, the counterpart of scripts/vcluster-run-setup.sh.
#
# The teardown first deletes the run's periodic AAP schedules (otherwise a
# dead run keeps launching error jobs in the shared AAP every few minutes),
# then deletes, in order:
#   1. the run's vcluster Helm release (before the namespace, so the
#      chart's cluster-scoped RBAC is removed by helm itself);
#   2. namespace vc-<run>, which held the vcluster's pods and copied
#      objects;
#   3. the orders namespace (osac) on the outer cluster, but only when
#      this run created it: its instance label carries the run's name,
#      and a pre-existing namespace (the shared AAP and CA bundle live
#      in osac on today's outer clusters) is left alone;
#   4. the run's virtual bare-metal hosts (b and c suites), but only when
#      the run has a <run>-hosts namespace or its suite letter is b/c:
#      through scripts/vcluster-run-bmhs.sh --delete, the VMs,
#      sushy-tools emulator, storage pool and cache on this machine, then
#      namespace <run>-hosts with its per-run RBAC and BareMetalHosts.
#      Best effort, verified at the end, so one stuck host never leaves the
#      rest of the run behind. A VMaaS run without a hosts namespace never
#      touches libvirt (or needs virsh), so it tears down anywhere;
#   5. the run's outer KafkaUsers and their Strimzi secrets;
#   6. the run's OpenBao namespace, which the run postinstall created
#      inside the shared OpenBao (see delete_openbao_namespace);
#   7. the run's Keycloak realm, through the outer Keycloak's admin API;
#   8. the run's output files (.vcluster-runs/<run> by default).
#
# It then verifies that nothing named after the run remains among the kinds
# the run setup and the vcluster create, and fails loudly otherwise.
#
# Known gaps, deliberate:
#   - The run's AAP organization is left in place, and so are its job
#     templates. Its schedules are deleted (see above), because they would
#     keep launching error jobs, but deleting an organization the shared
#     AAP still references is more destructive than leaving it for the
#     nightly fresh outer cluster.
#   - The run's Kafka topics and databases are not deleted: they are broker
#     and PostgreSQL state, not Kubernetes objects, and hold the run's data.
#   - Objects the TESTS create in the outer cluster through OSAC (subnet
#     namespaces and ClusterUserDefinedNetworks, VirtualMachines,
#     StorageClasses, MetalLB pools) are not touched. They carry the
#     instance label; label-based deletion is the follow-up.
#
# Usage:
#   KUBECONFIG=/path/to/outer-kubeconfig ./scripts/vcluster-run-teardown.sh RUN_NAME [options]
#
# Options:
#   --output-dir PATH   the run's output directory to delete
#                       (default: <repo>/.vcluster-runs/RUN_NAME; must be
#                       the same value the setup was given)
#   --keycloak-url URL  outer Keycloak base URL (default:
#                       https://keycloak.keycloak.svc.cluster.local)
#   --aap-instance NAME        shared AAP instance name (default: osac-aap)
#   --aap-namespace NAMESPACE  namespace of the shared AAP instance
#                              (default: osac)
#   --openbao-namespace NAMESPACE  namespace of the shared OpenBao
#                              (default: osac-infra, where make
#                              install-infra puts it)
#   --skip-bmhs, --no-bmhs     do not remove the run's virtual bare-metal
#                              hosts (VMs, sushy emulator, <run>-hosts);
#                              they are removed by default when the run has
#                              them. A b/c run whose <run>-hosts namespace
#                              still exists is then left behind, and the
#                              leftover verification below fails on that
#                              namespace: skip only when the hosts are
#                              already gone (or are meant to outlive the
#                              run)
#   -h, --help          show this help
#
# Environment:
#   KUBECONFIG          kubeconfig of the outer cluster (required)
#   VM_DISK_DIR         parent of the run's VM disks, when the setup was
#                       given it (default: /tmp)
#   OPENBAO_NAMESPACE   namespace of the shared OpenBao, when the setup was
#                       given it (default: osac-infra)
set -euo pipefail

###############################################################################
# Constants
###############################################################################

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

KAFKA_NAMESPACE="osac-kafka"
KEYCLOAK_NAMESPACE="keycloak"
KEYCLOAK_ADMIN_CREDENTIALS_SECRET="keycloak-admin-credentials"
KEYCLOAK_URL_DEFAULT="https://keycloak.keycloak.svc.cluster.local"
CERT_MANAGER_NAMESPACE="cert-manager"

# The shared OpenBao the run postinstall wires a namespace into
# (scripts/vcluster-run-postinstall.sh). Its namespace, pod selector,
# container and bootstrap file are the postinstall's own, so both scripts
# reach the same store and read the root token the same way.
OPENBAO_NAMESPACE_DEFAULT="osac-infra"
OPENBAO_POD_SELECTOR="app=openbao"
OPENBAO_CONTAINER="server"
OPENBAO_BOOTSTRAP_FILE="/vault/data/bootstrap.json"

# The shared AAP whose schedules the run deletes. The defaults mirror
# scripts/vcluster-run-setup.sh (--aap-instance/--aap-namespace): the
# operator names the controller route and the admin password secret after
# the instance, and the run's org, templates and schedules after the run.
AAP_INSTANCE_DEFAULT="osac-aap"
AAP_NAMESPACE_DEFAULT="osac"
AAP_ADMIN_USERNAME="admin"

# The ClusterOrder namespace on the outer cluster, created by the run setup
# when absent (OSAC-8054). Deleted only when this run created it: the
# instance label the setup wrote carries the run's name, and a namespace
# without this run's label is not this run's to delete.
ORDERS_NAMESPACE="osac"
INSTANCE_LABEL_KEY="osac.openshift.io/instance"

# The kinds whose names the run setup and the vcluster chart prefix with
# the run. Synced objects inside vc-<run> keep their inner names, so the
# namespace deletion is what removes them; these kinds are the ones a
# name-anchored scan can speak about.
NAMESPACED_SCAN_KINDS=("kafkauser.kafka.strimzi.io" "secret")
CLUSTER_SCOPED_SCAN_KINDS=("namespace" "clusterrole" "clusterrolebinding")

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
OUTPUT_DIR=""
KEYCLOAK_URL="${KEYCLOAK_URL_DEFAULT}"
AAP_INSTANCE="${AAP_INSTANCE_DEFAULT}"
AAP_NAMESPACE="${AAP_NAMESPACE_DEFAULT}"
OPENBAO_NAMESPACE="${OPENBAO_NAMESPACE:-${OPENBAO_NAMESPACE_DEFAULT}}"
AAP_ADMIN_PASSWORD=""
SKIP_BMHS="false"

# Set when scripts/vcluster-run-bmhs.sh --delete reports leftovers: the rest
# of the teardown still runs, and the final verification fails the run.
BMH_CLEANUP_FAILED="false"

# Set when the run's OpenBao namespace could not be deleted or did not
# disappear in time: same treatment, the rest of the teardown still runs and
# the final verification fails the run.
OPENBAO_CLEANUP_FAILED="false"

HOST_NAMESPACE=""
HOSTS_NAMESPACE=""
KEYCLOAK_CA_FILE=""
KEYCLOAK_ADMIN_USERNAME=""
KEYCLOAK_ADMIN_PASSWORD=""

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=/path/to/outer-kubeconfig ./scripts/vcluster-run-teardown.sh RUN_NAME [options]

Options:
  --output-dir PATH   the run's output directory to delete
                      (default: <repo>/.vcluster-runs/RUN_NAME; must be
                      the same value the setup was given)
  --keycloak-url URL  outer Keycloak base URL (default:
                      https://keycloak.keycloak.svc.cluster.local)
  --aap-instance NAME       shared AAP instance name (default: osac-aap)
  --aap-namespace NAMESPACE namespace of the shared AAP instance
                            (default: osac)
  --openbao-namespace NAMESPACE
                            namespace of the shared OpenBao
                            (default: osac-infra)
  --skip-bmhs, --no-bmhs    do not remove the run's virtual bare-metal hosts
                            (VMs, sushy emulator, namespace <run>-hosts).
                            A b/c run whose <run>-hosts namespace still
                            exists is left behind, and the leftover
                            verification then fails on that namespace.
  -h, --help          show this help

Deletes the run's AAP schedules, then deletes the run's vcluster (Helm
release, then namespace vc-<run>), its orders namespace on the outer
cluster when the run created it, its virtual bare-metal hosts (VMs,
sushy-tools emulator, storage pool, cache and namespace <run>-hosts with
its RBAC and BareMetalHosts) when the run has any, its outer KafkaUsers and
Strimzi secrets, its OpenBao namespace, its Keycloak realm and its output
files, then verifies nothing named after the run remains among the kinds
the run setup and the vcluster create. The run's AAP organization and job
templates are left in place (known gap), as are its Kafka topics and
databases (known gap). Objects the tests create in the outer cluster are
not touched (known gap, label-based deletion is the follow-up).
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
# Helpers
###############################################################################

read_secret_key() {
    local namespace="$1" secret_name="$2" key="$3"
    local jsonpath_key="${key//./\\.}"
    kubectl --namespace "${namespace}" get secret "${secret_name}" \
        -o jsonpath="{.data.${jsonpath_key}}"
}

keycloak_curl() {
    curl --cacert "${KEYCLOAK_CA_FILE}" "$@"
}

# The shared AAP's controller API, reached through its outer route. The
# route presents a certificate signed by the CI certificate authority
# (cert-manager secret default-ca), the same CA this script already reads
# for the service URLs, and the certificate names the route host. Verify
# it: the request carries the shared AAP's admin password.
aap_curl() {
    curl -sS --cacert "${KEYCLOAK_CA_FILE}" --connect-timeout 10 --max-time 60 \
        -u "${AAP_ADMIN_USERNAME}:${AAP_ADMIN_PASSWORD}" "$@"
}

keycloak_admin_token() {
    keycloak_curl -s --fail-with-body -X POST \
        "${KEYCLOAK_URL}/realms/master/protocol/openid-connect/token" \
        -H 'Content-Type: application/x-www-form-urlencoded' \
        -d 'grant_type=password' \
        -d 'client_id=admin-cli' \
        --data-urlencode "username=${KEYCLOAK_ADMIN_USERNAME}" \
        --data-urlencode "password=${KEYCLOAK_ADMIN_PASSWORD}" \
        | python3 -c "import json,sys; print(json.load(sys.stdin)['access_token'])"
}

read_keycloak_admin_credentials() {
    KEYCLOAK_ADMIN_USERNAME="$(read_secret_key "${KEYCLOAK_NAMESPACE}" \
        "${KEYCLOAK_ADMIN_CREDENTIALS_SECRET}" admin-username | base64 -d)" \
        || die "Cannot read key admin-username of secret ${KEYCLOAK_ADMIN_CREDENTIALS_SECRET} in ${KEYCLOAK_NAMESPACE}."
    KEYCLOAK_ADMIN_PASSWORD="$(read_secret_key "${KEYCLOAK_NAMESPACE}" \
        "${KEYCLOAK_ADMIN_CREDENTIALS_SECRET}" admin-password | base64 -d)" \
        || die "Cannot read key admin-password of secret ${KEYCLOAK_ADMIN_CREDENTIALS_SECRET} in ${KEYCLOAK_NAMESPACE}."
}

fetch_keycloak_ca() {
    KEYCLOAK_CA_FILE="$(mktemp)"
    read_secret_key "${CERT_MANAGER_NAMESPACE}" default-ca ca.crt | base64 -d >"${KEYCLOAK_CA_FILE}"
    [[ -s "${KEYCLOAK_CA_FILE}" ]] \
        || die "Key ca.crt of secret default-ca in ${CERT_MANAGER_NAMESPACE} is empty."
    trap 'rm -f "${KEYCLOAK_CA_FILE}"' EXIT
}

kubectl_get() {
    local resource="$1" name="$2" namespace="$3"
    if [[ -n "${namespace}" ]]; then
        kubectl --namespace "${namespace}" get "${resource}" "${name}" -o name
    else
        kubectl get "${resource}" "${name}" -o name
    fi
}

# Wait until one named object is gone. The probe is an existence check, so
# its error output is captured; a failure other than NotFound is shown and
# fails the teardown instead of passing for successful deletion.
wait_until_absent() {
    local resource="$1" name="$2" namespace="$3" attempts="$4"
    local attempt output
    for attempt in $(seq 1 "${attempts}"); do
        if output="$(kubectl_get "${resource}" "${name}" "${namespace}" 2>&1)"; then
            echo "  Waiting for ${resource}/${name} to disappear (attempt ${attempt}/${attempts})..."
            sleep 5
            continue
        fi
        if [[ "${output}" == *"NotFound"* ]]; then
            echo "${resource}/${name} is gone."
            return 0
        fi
        die "Cannot read ${resource}/${name}: ${output}"
    done
    die "${resource}/${name} did not disappear within $(( attempts * 5 ))s. Check what still holds it (finalizers, operator)."
}

###############################################################################
# Teardown steps
###############################################################################

# Delete the run's periodical AAP schedules through the shared AAP's
# controller API. The run's organization and job templates stay (known
# gap), but the three schedules the config-as-code role creates in it --
# <run>-sync every 10 minutes, <run>-config-as-code hourly,
# <run>-publish-templates every 30 minutes -- keep launching jobs against a
# vcluster that no longer exists, and every launch ends as an error job in
# the shared AAP. Deleting them stops that; they belong to the run alone,
# so nothing the shared AAP needs goes with them.
#
# Only schedules whose name starts with "<run>-" are touched: the listing
# is a name substring match, so this prefix test is what keeps run vcrun1
# away from run vcrun10's schedules.
#
# Best effort on purpose: an unreachable shared AAP, a missing admin
# password secret, or one schedule that cannot be deleted must not fail the
# teardown or stop it from deleting the run's other objects. Each such
# failure is a warning that names what is still armed.
delete_aap_schedules() {
    local route_host password_b64 listing url
    route_host="$(kubectl --namespace "${AAP_NAMESPACE}" get route "${AAP_INSTANCE}" \
        -o jsonpath='{.spec.host}' 2>/dev/null)" || true
    if [[ -z "${route_host}" ]]; then
        echo "WARNING: cannot read route ${AAP_INSTANCE} in namespace ${AAP_NAMESPACE}; the AAP schedules of run ${RUN_NAME} stay in place."
        return
    fi

    # The AAP operator creates the admin password secret the setup also
    # checks, <instance>-admin-password, with the gateway admin's password
    # under key password.
    password_b64="$(read_secret_key "${AAP_NAMESPACE}" "${AAP_INSTANCE}-admin-password" password 2>/dev/null)" || true
    if [[ -z "${password_b64}" ]]; then
        echo "WARNING: cannot read key password of secret ${AAP_INSTANCE}-admin-password in namespace ${AAP_NAMESPACE}; the AAP schedules of run ${RUN_NAME} stay in place."
        return
    fi
    AAP_ADMIN_PASSWORD="$(printf '%s' "${password_b64}" | base64 -d)"
    url="https://${route_host}/api/controller/v2/schedules/"

    local listing_http
    if ! listing="$(aap_curl -w '\n%{http_code}' "${url}?name__icontains=${RUN_NAME}&page_size=200")"; then
        echo "WARNING: cannot reach the AAP to list schedules; the AAP schedules of run ${RUN_NAME} stay in place."
        return
    fi
    listing_http="${listing##*$'\n'}"
    listing="${listing%$'\n'*}"
    if [[ "${listing_http}" != "200" ]]; then
        # Without this check a 401 looks exactly like "no schedules found"
        # (curl -sS without --fail exits 0, the body has no results), and
        # the run's schedules would silently survive the teardown.
        echo "WARNING: the AAP schedule listing returned HTTP ${listing_http}; the AAP schedules of run ${RUN_NAME} stay in place."
        return
    fi

    local schedule_lines schedule_id schedule_name status
    local deleted=0 failed=0
    if ! schedule_lines="$(python3 -c '
import json
import sys

prefix = sys.argv[1] + "-"
try:
    results = json.load(sys.stdin).get("results", [])
except ValueError:
    raise SystemExit("schedule listing is not JSON")
for item in results:
    name = item.get("name") or ""
    if name.startswith(prefix):
        print("{}\t{}".format(item.get("id", ""), name))
' "${RUN_NAME}" <<<"${listing}")"; then
        echo "WARNING: cannot parse the AAP schedule listing; the AAP schedules of run ${RUN_NAME} stay in place."
        return
    fi

    if [[ -z "${schedule_lines}" ]]; then
        echo "No AAP schedules named ${RUN_NAME}-* in the shared AAP; nothing to delete."
        return
    fi

    while IFS=$'\t' read -r schedule_id schedule_name; do
        [[ -n "${schedule_id}" ]] || continue
        status="$(aap_curl -o /dev/null -w '%{http_code}' -X DELETE \
            "${url}${schedule_id}/")" || status=""
        case "${status}" in
            204)
                echo "Deleted AAP schedule ${schedule_name}."
                deleted=$((deleted + 1))
                ;;
            404)
                echo "AAP schedule ${schedule_name} was already gone."
                deleted=$((deleted + 1))
                ;;
            *)
                echo "WARNING: deleting AAP schedule ${schedule_name} returned HTTP ${status:-no response}; it stays in place and keeps launching jobs."
                failed=$((failed + 1))
                ;;
        esac
    done <<<"${schedule_lines}"

    if [[ "${failed}" -gt 0 ]]; then
        echo "Deleted ${deleted} AAP schedule(s) of run ${RUN_NAME}; ${failed} could not be deleted (see the warnings above)."
    else
        echo "Deleted ${deleted} AAP schedule(s) of run ${RUN_NAME}."
    fi
}

uninstall_vcluster_release() {
    local releases
    # --all, not --filter: helm's status filter hides a release stuck in
    # pending-install, and that release still owns the name (a reinstall
    # fails, and its namespace objects are never removed). The name is
    # matched exactly in the shell so no other release is touched.
    releases="$(helm list --namespace "${HOST_NAMESPACE}" --all --short)" \
        || die "Cannot list Helm releases in namespace ${HOST_NAMESPACE}."
    if ! grep -qx -- "${RUN_NAME}" <<<"${releases}"; then
        echo "No vcluster Helm release ${RUN_NAME} in namespace ${HOST_NAMESPACE}; nothing to uninstall."
        return
    fi
    # Before the namespace deletion: helm removes the chart's cluster-scoped
    # RBAC (the ClusterRole and ClusterRoleBinding the syncer needs), which
    # a namespace deletion would leave behind.
    helm uninstall "${RUN_NAME}" --namespace "${HOST_NAMESPACE}" --wait --timeout 10m
}

delete_host_namespace() {
    kubectl delete namespace "${HOST_NAMESPACE}" --ignore-not-found
    # Namespace termination is asynchronous and finalizes every object in
    # it, so it can take minutes; the teardown must not report success
    # while the namespace still exists.
    wait_until_absent namespace "${HOST_NAMESPACE}" "" 120
}

# Delete the orders namespace only when this run created it: the instance
# label the setup wrote at creation carries the run's name. An absent
# namespace, or one labelled for another run (or not labelled at all --
# today's outer clusters keep the shared AAP and CA bundle in osac), is
# left in place; the run's ClusterOrders are gone with the vcluster
# anyway.
delete_orders_namespace() {
    local output label
    if ! output="$(kubectl get namespace "${ORDERS_NAMESPACE}" \
        -o jsonpath="{.metadata.labels.${INSTANCE_LABEL_KEY//./\\.}}" 2>&1)"; then
        if [[ "${output}" == *"NotFound"* ]]; then
            echo "Namespace ${ORDERS_NAMESPACE} does not exist on the outer cluster; nothing to delete."
            return
        fi
        die "Cannot read namespace ${ORDERS_NAMESPACE}: ${output}"
    fi
    label="${output}"
    if [[ -z "${label}" ]]; then
        echo "Namespace ${ORDERS_NAMESPACE} carries no ${INSTANCE_LABEL_KEY} label; not this run's to delete."
        return
    fi
    if [[ "${label}" != "${RUN_NAME}" ]]; then
        echo "Namespace ${ORDERS_NAMESPACE} carries ${INSTANCE_LABEL_KEY}=${label}, not ${RUN_NAME}; leaving it in place."
        return
    fi
    kubectl delete namespace "${ORDERS_NAMESPACE}" --ignore-not-found
    wait_until_absent namespace "${ORDERS_NAMESPACE}" "" 120
}

# The run's virtual bare-metal hosts live half on the outer cluster
# (namespace <run>-hosts, its RBAC, the BareMetalHosts) and half on this
# machine (the libvirt VMs, the sushy-tools emulator, the storage pool and
# the virtual-media cache). scripts/vcluster-run-bmhs.sh --delete owns both
# halves and derives the same run-named objects the setup created.
#
# The run name's suite letter, derived exactly like the setup's
# suite_from_run_name: strip the trailing attempt digits, then read the
# last letter. Prints nothing when the name is all digits.
suite_letter_of_run() {
    local base="${RUN_NAME}"
    while [[ "${base}" =~ [0-9]$ ]]; do
        base="${base%?}"
    done
    if [[ -z "${base}" ]]; then
        return 0
    fi
    printf '%s' "${base: -1}"
}

# Whether this run has virtual bare-metal hosts to remove: it does when its
# <run>-hosts namespace exists (a partial create may have left one) or when
# its name carries the b or c suite letter (its hosts may outlive the
# namespace, as VMs and a storage pool). A run that says no here must not
# reach libvirt at all: the VMaaS teardown runs on machines with no virsh,
# which used to fail the whole teardown even though the run never had a
# host. --skip-bmhs/--no-bmhs opts out regardless of what exists.
should_delete_run_bmhs() {
    if [[ "${SKIP_BMHS}" == "true" ]]; then
        if kubectl get namespace "${HOSTS_NAMESPACE}" -o name >/dev/null 2>&1; then
            echo "Skipping the run's virtual bare-metal hosts (--skip-bmhs); namespace ${HOSTS_NAMESPACE} still exists, so the leftover verification will fail on it."
        else
            echo "Skipping the run's virtual bare-metal hosts (--skip-bmhs)."
        fi
        return 1
    fi
    if kubectl get namespace "${HOSTS_NAMESPACE}" -o name >/dev/null 2>&1; then
        return 0
    fi
    case "$(suite_letter_of_run)" in
        b|c) return 0 ;;
    esac
    echo "Run ${RUN_NAME} has no virtual bare-metal hosts (no namespace ${HOSTS_NAMESPACE}, and its name does not carry the b or c suite letter); skipping that step."
    return 1
}

# Best effort like the AAP schedules: a failure here must not stop the
# Kafka, realm and file cleanup, but it must fail the teardown at the end
# rather than pass as a clean run with leaked VMs or hosts.
delete_run_bmhs() {
    local status=0
    "${SCRIPT_DIR}/vcluster-run-bmhs.sh" "${RUN_NAME}" --delete \
        --output-dir "${OUTPUT_DIR}" || status=$?
    if [[ "${status}" -ne 0 ]]; then
        BMH_CLEANUP_FAILED="true"
        echo "WARNING: removing the virtual bare-metal hosts of run ${RUN_NAME} failed (exit ${status}); continuing with the rest of the teardown."
    fi
}

delete_kafka_users() {
    local kafka_user
    local kafka_users=("${RUN_NAME}-fulfillment-service" "${RUN_NAME}-osac-metering" "${RUN_NAME}-osac-metering-echo-adapter")
    for kafka_user in "${kafka_users[@]}"; do
        # The KafkaUsers go first: while a KafkaUser exists, the Strimzi
        # user operator recreates its secret, so deleting the secret first
        # would race the operator.
        kubectl --namespace "${KAFKA_NAMESPACE}" delete kafkauser "${kafka_user}" --ignore-not-found
    done
    for kafka_user in "${kafka_users[@]}"; do
        wait_until_absent kafkauser "${kafka_user}" "${KAFKA_NAMESPACE}" 60
    done
    # Strimzi removes each secret with its user; this catches a secret left
    # behind by a broken operator.
    for kafka_user in "${kafka_users[@]}"; do
        kubectl --namespace "${KAFKA_NAMESPACE}" delete secret "${kafka_user}" --ignore-not-found
    done
    for kafka_user in "${kafka_users[@]}"; do
        wait_until_absent secret "${kafka_user}" "${KAFKA_NAMESPACE}" 60
    done
}

# Delete the run's OpenBao namespace, the one the run postinstall created
# (scripts/vcluster-run-postinstall.sh, configure_openbao). An OpenBao
# namespace is internal state of the shared pod, not a Kubernetes object,
# so the deletion runs the `bao` CLI in that pod and reads the root token
# from the bootstrap file the same way the postinstall does: the token never
# leaves the pod.
#
# Idempotent: an absent namespace is success, so a teardown of a run that
# never reached the postinstall does not fail here. A shared OpenBao that is
# not installed (no namespace, no matching pod) is reported and skipped; a
# teardown must not fail for a service this machine does not have. Every
# other failure fails the teardown: a namespace left behind keeps the run's
# secrets and auth mounts in the shared store.
#
# The deletion is asynchronous (OpenBao 2.6.2 runs it as a background job:
# openbao/openbao#2226 moved it to the job manager, and since #1206 the
# DELETE answers "status in-progress" while the namespace stays listed), so
# reading the list once right after the DELETE proves nothing. The script in
# the pod polls the list until the namespace disappears, 40 checks 3s apart,
# and exits 3 when it is still there. That failure is recorded and the rest
# of the teardown still runs: the realm, the output files and the final
# verification must not be skipped because of one stuck backend deletion.
delete_openbao_namespace() {
    local output pods pod status=0
    if ! output="$(kubectl get namespace "${OPENBAO_NAMESPACE}" -o name 2>&1)"; then
        if [[ "${output}" == *"NotFound"* ]]; then
            echo "Namespace ${OPENBAO_NAMESPACE} does not exist on the outer cluster (the shared OpenBao is not installed here); no OpenBao namespace to delete for run ${RUN_NAME}."
            return 0
        fi
        die "Cannot read namespace ${OPENBAO_NAMESPACE}: ${output}"
    fi
    pods="$(kubectl --namespace "${OPENBAO_NAMESPACE}" get pods \
        --selector "${OPENBAO_POD_SELECTOR}" \
        -o go-template='{{range .items}}{{.metadata.name}}{{"\n"}}{{end}}')" \
        || die "Cannot list OpenBao pods (${OPENBAO_POD_SELECTOR}) in namespace ${OPENBAO_NAMESPACE}."
    pods="$(printf '%s' "${pods}" | sed '/^$/d')"
    if [[ -z "${pods}" ]]; then
        echo "No pod matches ${OPENBAO_POD_SELECTOR} in namespace ${OPENBAO_NAMESPACE}; the shared OpenBao is not installed here, so run ${RUN_NAME} has no OpenBao namespace to delete."
        return 0
    fi
    pod="$(head -n 1 <<<"${pods}")"
    echo "Deleting OpenBao namespace ${RUN_NAME} via pod ${pod} in namespace ${OPENBAO_NAMESPACE}."
    kubectl exec -i --namespace "${OPENBAO_NAMESPACE}" "${pod}" \
        --container "${OPENBAO_CONTAINER}" -- sh -s \
        "${RUN_NAME}" "${OPENBAO_BOOTSTRAP_FILE}" <<'BAOEOF' \
        || status=$?
set -e

RUN="$1"
BOOTSTRAP_FILE="$2"

# How long to wait for the background deletion job: 40 checks 3s apart.
DELETE_ATTEMPTS=40
DELETE_INTERVAL=3

export BAO_ADDR=https://127.0.0.1:8200
export BAO_SKIP_VERIFY=true

[ -r "${BOOTSTRAP_FILE}" ] || { echo "missing ${BOOTSTRAP_FILE} in the OpenBao pod" >&2; exit 1; }
BAO_TOKEN="$(sed -n 's/.*"root_token": *"\([^"]*\)".*/\1/p' "${BOOTSTRAP_FILE}")"
[ -n "${BAO_TOKEN}" ] || { echo "no root_token in ${BOOTSTRAP_FILE}" >&2; exit 1; }
export BAO_TOKEN

# Print the namespace listing. An empty store makes `bao namespace list`
# exit 2 with no output ("No value found at sys/namespaces/"), which means
# absent, not failed; anything else with a non-zero status is a real error.
list_namespaces() {
    list_rc=0
    list="$(bao namespace list 2>/dev/null)" || list_rc=$?
    if [ "${list_rc}" -eq 2 ] && [ -z "${list}" ]; then
        return 0
    fi
    if [ "${list_rc}" -ne 0 ]; then
        echo "cannot list OpenBao namespaces (bao namespace list exited ${list_rc})" >&2
        return 1
    fi
    printf '%s\n' "${list}"
}

# List entries carry a trailing slash and the list output has a header, so
# the check matches the bare name exactly.
namespace_present() {
    printf '%s\n' "$1" | sed 's:/$::' | grep -qx "${RUN}"
}

# An absent namespace is success: a run that never reached the postinstall
# has nothing to delete. A list that fails is an error, not an absence.
namespaces="$(list_namespaces)" || exit 1
if ! namespace_present "${namespaces}"; then
    echo "OpenBao namespace ${RUN} does not exist; nothing to delete."
    exit 0
fi

bao namespace delete "${RUN}"

# The DELETE above only starts the deletion: OpenBao 2.6.2 answers
# "status in-progress" and removes the namespace from the list when its
# background job has finished, so poll instead of reading the list once.
attempt=1
while :; do
    namespaces="$(list_namespaces)" || exit 1
    if ! namespace_present "${namespaces}"; then
        echo "Deleted OpenBao namespace ${RUN}."
        exit 0
    fi
    if [ "${attempt}" -ge "${DELETE_ATTEMPTS}" ]; then
        echo "OpenBao namespace ${RUN} is still present after ${attempt}" >&2
        echo "checks, ${DELETE_INTERVAL}s apart; its deletion job has not finished" >&2
        exit 3
    fi
    echo "  Waiting for OpenBao namespace ${RUN} to disappear (check ${attempt}/${DELETE_ATTEMPTS})..."
    attempt=$((attempt + 1))
    sleep "${DELETE_INTERVAL}"
done
BAOEOF
    if [[ "${status}" -ne 0 ]]; then
        OPENBAO_CLEANUP_FAILED="true"
        echo "WARNING: deleting OpenBao namespace ${RUN_NAME} failed inside pod ${pod} (namespace ${OPENBAO_NAMESPACE}, exit ${status}); continuing with the rest of the teardown. A namespace left behind keeps the run's secrets and auth mounts in the shared store."
    fi
}

delete_keycloak_realm() {
    local token status
    token="$(keycloak_admin_token)"
    # 204: deleted. 404: already gone. Anything else is an error body,
    # surfaced by --fail-with-body.
    status="$(keycloak_curl -s -o /dev/null -w '%{http_code}' -X DELETE \
        "${KEYCLOAK_URL}/admin/realms/${RUN_NAME}" \
        -H "Authorization: Bearer ${token}")"
    case "${status}" in
        204|404) echo "Keycloak realm ${RUN_NAME} is deleted (HTTP ${status})." ;;
        *) die "Deleting Keycloak realm ${RUN_NAME} returned HTTP ${status}." ;;
    esac
}

delete_output_files() {
    [[ -n "${OUTPUT_DIR}" && "${OUTPUT_DIR}" != "/" ]] \
        || die "Refusing to delete output directory '${OUTPUT_DIR}'."
    if [[ -d "${OUTPUT_DIR}" ]]; then
        rm -rf -- "${OUTPUT_DIR}"
        echo "Deleted output directory ${OUTPUT_DIR}."
    else
        echo "Output directory ${OUTPUT_DIR} does not exist; nothing to delete."
    fi
}

###############################################################################
# Verification
###############################################################################

# Print every object of the scanned kinds whose name is anchored to this
# run: the run name at the start of "<kind>/<name>" or after its slash,
# followed by end-of-string or a dash. An object named after another run
# that merely contains this run's name is not this run's leftover, and the
# vcluster's own namespace and the run's hosts namespace are named with a
# prefix/suffix, so both alternatives are spelled out:
#
#   (^|/)(vc-)?RUN_NAME(-|$)
#
# matches namespace/vc-vcrun1, namespace/vcrun1-hosts, secret/vcrun1-foo and
# namespace/vcrun1, but not secret/xvcrun1 or vc-vcrun10.
#
# This function runs inside a command substitution, where bash does not
# apply set -e to the function body, so every listing is checked
# explicitly: a failed listing must fail the teardown, never pass the
# verification as an empty result.
run_name_leftovers() {
    local resource names matches found=""
    local pattern="(^|/)(vc-)?${RUN_NAME}(-|\$)"
    for resource in "${NAMESPACED_SCAN_KINDS[@]}"; do
        if ! names="$(kubectl get "${resource}" -A -o name)"; then
            die "Cannot list ${resource} across namespaces; cannot verify run ${RUN_NAME}'s leftovers."
        fi
        matches="$(printf '%s\n' "${names}" | grep -E "${pattern}" || true)"
        if [[ -n "${matches}" ]]; then
            found+="${matches}"$'\n'
        fi
    done
    for resource in "${CLUSTER_SCOPED_SCAN_KINDS[@]}"; do
        if ! names="$(kubectl get "${resource}" -o name)"; then
            die "Cannot list ${resource}; cannot verify run ${RUN_NAME}'s leftovers."
        fi
        matches="$(printf '%s\n' "${names}" | grep -E "${pattern}" || true)"
        if [[ -n "${matches}" ]]; then
            found+="${matches}"$'\n'
        fi
    done
    if ! names="$(helm list -A --all --short)"; then
        die "Cannot list Helm releases; cannot verify run ${RUN_NAME}'s leftovers."
    fi
    matches="$(printf '%s\n' "${names}" | grep -E "^${RUN_NAME}\$" || true)"
    if [[ -n "${matches}" ]]; then
        found+="helm release(s): ${matches}"$'\n'
    fi
    printf '%s' "${found}"
}

# The realm check re-uses the admin API: 404 means gone, 200 means the
# realm survived the deletion above, anything else means the check itself
# could not run.
keycloak_realm_leftovers() {
    local token status
    if ! token="$(keycloak_admin_token)"; then
        die "Cannot get an admin token from the outer Keycloak; cannot verify realm ${RUN_NAME} is gone."
    fi
    status="$(keycloak_curl -s -o /dev/null -w '%{http_code}' \
        "${KEYCLOAK_URL}/admin/realms/${RUN_NAME}" \
        -H "Authorization: Bearer ${token}")"
    case "${status}" in
        404) return 0 ;;
        200) echo "Keycloak realm ${RUN_NAME}"; return 0 ;;
        *) die "Checking Keycloak realm ${RUN_NAME} returned HTTP ${status}." ;;
    esac
}

verify_no_run_objects_remain() {
    local leftovers
    leftovers="$(run_name_leftovers)"
    local realm_leftovers
    realm_leftovers="$(keycloak_realm_leftovers)"
    if [[ -n "${realm_leftovers}" ]]; then
        leftovers+="${realm_leftovers}"$'\n'
    fi
    if [[ "${BMH_CLEANUP_FAILED}" == "true" ]]; then
        leftovers+="virtual bare-metal hosts of run ${RUN_NAME} (see the error above)"$'\n'
    fi
    if [[ "${OPENBAO_CLEANUP_FAILED}" == "true" ]]; then
        leftovers+="OpenBao namespace ${RUN_NAME} (see the error above)"$'\n'
    fi

    if [[ -n "${leftovers}" ]]; then
        echo "ERROR: objects of run ${RUN_NAME} remain after teardown:" >&2
        printf '%s' "${leftovers}" >&2
        exit 1
    fi

    echo
    echo "Teardown complete: no objects matching ${RUN_NAME}-* remain among"
    echo "the kinds the run setup and the vcluster create (namespaces,"
    echo "KafkaUsers, secrets, cluster roles and bindings, Helm releases,"
    echo "Keycloak realm), the run's AAP schedules and its OpenBao namespace"
    echo "are deleted, the run's virtual bare-metal hosts are gone with"
    echo "their VMs, storage pool and Redfish services, and the run's output"
    echo "files are deleted. The orders namespace was deleted only if this"
    echo "run created it."
    echo "Left in place on purpose: the run's AAP organization and job"
    echo "templates (its schedules are deleted above), its Kafka topics and"
    echo "databases, and any objects the tests created in the outer cluster"
    echo "(see the known gaps in docs/vcluster-run-setup.md)."
}

###############################################################################
# Main
###############################################################################

main() {
    local positional_args=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --output-dir)
                [[ $# -ge 2 ]] || die "--output-dir needs a value."
                OUTPUT_DIR="$2"
                shift 2
                ;;
            --keycloak-url)
                [[ $# -ge 2 ]] || die "--keycloak-url needs a value."
                KEYCLOAK_URL="$2"
                shift 2
                ;;
            --aap-instance)
                [[ $# -ge 2 ]] || die "--aap-instance needs a value."
                AAP_INSTANCE="$2"
                shift 2
                ;;
            --aap-namespace)
                [[ $# -ge 2 ]] || die "--aap-namespace needs a value."
                AAP_NAMESPACE="$2"
                shift 2
                ;;
            --openbao-namespace)
                [[ $# -ge 2 ]] || die "--openbao-namespace needs a value."
                OPENBAO_NAMESPACE="$2"
                shift 2
                ;;
            --skip-bmhs|--no-bmhs)
                SKIP_BMHS="true"
                shift
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            -*)
                die "Unknown option: $1"
                ;;
            *)
                positional_args+=("$1")
                shift
                ;;
        esac
    done

    [[ ${#positional_args[@]} -eq 1 ]] \
        || die "Exactly one run name is required. Usage: $0 RUN_NAME [options]."
    RUN_NAME="${positional_args[0]}"
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."

    HOST_NAMESPACE="vc-${RUN_NAME}"
    HOSTS_NAMESPACE="${RUN_NAME}-hosts"
    OUTPUT_DIR="${OUTPUT_DIR:-${REPO_ROOT}/.vcluster-runs/${RUN_NAME}}"

    require_command kubectl
    require_command helm
    require_command curl
    require_command python3

    [[ -n "${KUBECONFIG:-}" ]] \
        || die "KUBECONFIG is not set. Point it at the outer cluster's kubeconfig."
    [[ -f "${KUBECONFIG}" ]] \
        || die "KUBECONFIG (${KUBECONFIG}) is not a file."

    echo "Checking outer cluster connectivity..."
    kubectl get --raw /readyz \
        || die "Cannot reach the outer cluster with KUBECONFIG=${KUBECONFIG}."

    # The CI certificate authority verifies both the AAP route and the
    # Keycloak routes; without it every API call below is unverifiable, so
    # read it before the first one and fail loudly if it is missing.
    fetch_keycloak_ca

    # Next: a run that is being torn down must stop firing jobs in the
    # shared AAP immediately, even if a later precondition fails (the
    # Keycloak admin secret is gone, say) and the teardown aborts.
    delete_aap_schedules

    read_keycloak_admin_credentials

    uninstall_vcluster_release
    delete_host_namespace
    delete_orders_namespace
    if should_delete_run_bmhs; then
        delete_run_bmhs
    fi
    delete_kafka_users
    delete_openbao_namespace
    delete_keycloak_realm
    delete_output_files
    verify_no_run_objects_remain
}

main "$@"
