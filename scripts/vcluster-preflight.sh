#!/usr/bin/env bash
# vcluster-preflight.sh -- the thin residue gate before a vcluster E2E run
# (OSAC-7085).
#
# A vcluster run lives on a long-lived shared outer cluster, so a
# cancelled predecessor's half-torn-down run (a vc-<run> namespace whose
# Helm release is gone, or a namespace old enough that no live job owns
# it) must stop the next run before it stacks on top of the residue.
# Every check fails loudly and names the exact thing to fix; nothing is
# self-healed here.
#
# Usage:
#   KUBECONFIG=<outer cluster kubeconfig> ./scripts/vcluster-preflight.sh
#
# Environment:
#   KUBECONFIG            the outer cluster's kubeconfig (required)
#   AAP_INSTANCE          the shared AAP instance name whose route is
#                         checked (default: osac-aap, matching the
#                         installer's full-ci infra profile)
#   AAP_NAMESPACE         namespace of the shared AAP instance (default:
#                         osac)
#   MAX_NAMESPACE_AGE_HOURS  a vc-* namespace older than this fails the
#                         gate even when its Helm release is intact
#                         (default: 24; no live run stays up that long)
#
# Exit status: 0 the outer cluster is ready for a new run; 1 it is not,
# with every leftover listed and a remediation hint.
set -euo pipefail

###############################################################################
# Constants
###############################################################################

# The shared services every vcluster run depends on, installed once by
# the osac installer's full-ci infra profile on the outer cluster.
SHARED_NAMESPACES="keycloak osac-kafka osac-infra osac"

# A run's namespace is vc-<run> and its vcluster Helm release is named
# after the run (both fixed by `make vcluster-up`), so the residue scan
# anchors on exactly that pair.
RUN_NAMESPACE_PREFIX="vc-"
RUN_NAME_REGEX='^[a-z0-9]{1,12}$'

###############################################################################
# Arguments and globals
###############################################################################

AAP_INSTANCE="${AAP_INSTANCE:-osac-aap}"
AAP_NAMESPACE="${AAP_NAMESPACE:-osac}"
MAX_NAMESPACE_AGE_HOURS="${MAX_NAMESPACE_AGE_HOURS:-24}"

KUBECONFIG="${KUBECONFIG:-}"

die() {
    echo "ERROR: $*" >&2
    exit 1
}

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=<outer cluster kubeconfig> ./scripts/vcluster-preflight.sh

Checks the shared outer cluster before a vcluster E2E run: API
reachability, the shared services, and residue from earlier runs
(orphaned or over-aged vc-* namespaces). Fails loudly listing every
leftover with a remediation hint.

Environment:
  KUBECONFIG               the outer cluster's kubeconfig (required)
  AAP_INSTANCE             shared AAP instance name (default: osac-aap)
  AAP_NAMESPACE            namespace of the shared AAP instance (default: osac)
  MAX_NAMESPACE_AGE_HOURS  maximum age of a vc-* namespace in hours
                           (default: 24)
EOF
}

###############################################################################
# Checks
###############################################################################

check_api_reachability() {
    kubectl get --raw /readyz >/dev/null \
        || die "Cannot reach the outer cluster with KUBECONFIG=${KUBECONFIG}. Fix the kubeconfig or the connectivity and rerun."
    echo "OK: the outer cluster API answers /readyz."
}

# Every shared namespace the run's install reads (Keycloak credentials,
# Kafka users, OpenBao, the AAP admin password) and the shared AAP's
# route (the install resolves the controller URL from it).
check_shared_services() {
    local missing=() namespace
    for namespace in ${SHARED_NAMESPACES}; do
        if kubectl get namespace "${namespace}" >/dev/null 2>&1; then
            echo "OK: namespace ${namespace} exists."
        else
            missing+=("${namespace}")
        fi
    done
    if [[ ${#missing[@]} -gt 0 ]]; then
        die "Shared namespace(s) missing on the outer cluster: ${missing[*]}. The outer cluster must be prepared with the osac installer's full-ci infra profile before vcluster runs."
    fi

    # route.route.openshift.io is an OpenShift resource: kubectl cannot
    # list it, so this check needs oc.
    command -v oc >/dev/null 2>&1 \
        || die "oc is not installed or not in PATH; it is required to check the shared AAP route."
    oc get route "${AAP_INSTANCE}" -n "${AAP_NAMESPACE}" >/dev/null \
        || die "Route ${AAP_INSTANCE} in namespace ${AAP_NAMESPACE} not found on the outer cluster. The shared AAP the vcluster runs launch their jobs through is not reachable; was the outer cluster prepared with the installer's full-ci infra profile?"
    echo "OK: route ${AAP_INSTANCE} in namespace ${AAP_NAMESPACE} exists."
}

# A vc-<run> namespace is residue when its vcluster Helm release (named
# after the run) is gone -- a cancelled predecessor whose teardown never
# finished -- or when it is older than MAX_NAMESPACE_AGE_HOURS, however
# it got there. Both stop the next run: stacking a new run on leftovers
# turns an infrastructure problem into confusing test failures.
scan_run_residue() {
    local leftovers=() namespace run_name created age_seconds
    local namespaces
    namespaces="$(kubectl get namespaces \
        -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')" \
        || die "Cannot list the namespaces of the outer cluster."
    while IFS= read -r namespace; do
        [[ -n "${namespace}" ]] || continue
        run_name="${namespace#"${RUN_NAMESPACE_PREFIX}"}"
        [[ "${run_name}" =~ ${RUN_NAME_REGEX} ]] || continue

        if [[ -z "$(helm list --kubeconfig "${KUBECONFIG}" --namespace "${namespace}" \
            --all --short --filter "^${run_name}$")" ]]; then
            leftovers+=("${namespace} (no Helm release '${run_name}': a cancelled predecessor's residue)")
            continue
        fi

        created="$(kubectl get namespace "${namespace}" \
            -o jsonpath='{.metadata.creationTimestamp}')" \
            || die "Cannot read the creation timestamp of namespace ${namespace}."
        age_seconds=$(( $(date +%s) - $(date -d "${created}" +%s) ))
        if (( age_seconds > MAX_NAMESPACE_AGE_HOURS * 3600 )); then
            leftovers+=("${namespace} ($(( age_seconds / 3600 ))h old, over the ${MAX_NAMESPACE_AGE_HOURS}h limit)")
        fi
    done <<<"${namespaces}"

    if [[ ${#leftovers[@]} -gt 0 ]]; then
        echo "ERROR: leftover vcluster run namespace(s) on the outer cluster:" >&2
        printf '  %s\n' "${leftovers[@]}" >&2
        echo "Remove each with: make -C <osac-checkout>/osac-installer vcluster-down RUN=<run> REMOTE_KUBECONFIG=${KUBECONFIG} CLUSTER_DOMAIN=<outer domain>" >&2
        exit 1
    fi
    echo "OK: no orphaned or over-aged ${RUN_NAMESPACE_PREFIX}* namespaces."
}

###############################################################################
# Main
###############################################################################

main() {
    case "${1:-}" in
        -h|--help)
            usage
            exit 0
            ;;
        "")
            ;;
        *)
            usage >&2
            exit 1
            ;;
    esac

    [[ -n "${KUBECONFIG}" ]] \
        || die "KUBECONFIG is required: point it at the outer cluster's kubeconfig."
    [[ -f "${KUBECONFIG}" ]] \
        || die "KUBECONFIG (${KUBECONFIG}) is not a file."

    command -v kubectl >/dev/null 2>&1 \
        || die "kubectl is not installed or not in PATH."
    command -v helm >/dev/null 2>&1 \
        || die "helm is not installed or not in PATH."

    check_api_reachability
    check_shared_services
    scan_run_residue
    echo "Preflight passed: the outer cluster is ready for a new vcluster run."
}

main "$@"
