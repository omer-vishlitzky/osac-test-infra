#!/usr/bin/env bash
# vcluster-publish-routes.sh -- publish a run's routes in the outer cluster.
#
# The chart renders no routes for the vcluster variant: the services it
# creates sync into the host namespace under the vcluster syncer's names
# (<service>-x-<vcluster namespace>-x-<vcluster name>), so passthrough
# routes there publish them under the run's hostnames. The certificates the
# chart issues cover exactly these names (the install's externalHostname and
# internalHostname values), so passthrough terminates nothing and the envoy
# frontend presents the CI-CA certificate. The UI route is edge instead: the
# router terminates TLS there and forwards plain HTTP to the UI service.
# Namespace deletion removes the routes with everything else, so the
# teardown needs no route step.
#
# Publish the routes BEFORE the install (--before-install): the
# console-proxy fetches its JWKS through the run's external hostname and
# blocks `helm --wait` until the route answers with the backend's
# certificate. With no route the router serves its default certificate and
# the proxy never becomes ready, so a route-less fresh install deadlocks.
# In that mode a route may point at a service that does not exist yet; the
# script then uses the syncer's documented name for it. Run the script
# again after the install (without --before-install) to discover the real
# service names and reconcile the routes, and to wait until the router has
# admitted them.
#
# The script is idempotent: it applies each Route manifest, so an existing
# route is updated in place rather than created twice.
#
# Usage:
#   KUBECONFIG=/path/to/outer-kubeconfig \
#       ./scripts/vcluster-publish-routes.sh RUN_NAME [--before-install]
#
# The run name must be the same one vcluster-run-setup.sh used: it names the
# host namespace (vc-<run name>) and the route hostnames.
#
# See docs/vcluster-run-setup.md for the end-to-end flow.
set -euo pipefail

###############################################################################
# Constants
###############################################################################

# The in-vcluster namespace of the OSAC release. The chart's services sync
# into the host namespace as <service>-x-<this>-x-<run name>; the setup
# installs with NS=osac, so this is not configurable.
VCLUSTER_OSAC_NAMESPACE="osac"

# The run-identity label the run setup puts on the objects it creates in the
# outer cluster; the routes carry it too, so a run's objects are findable by
# label as well as by namespace.
INSTANCE_LABEL_KEY="osac.openshift.io/instance"

# How long to wait for the router to admit a route after the install (60
# attempts, 2s apart).
ROUTE_ADMIT_ATTEMPTS=60
ROUTE_ADMIT_INTERVAL=2

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
BEFORE_INSTALL="false"
HOST_NAMESPACE=""
OUTER_DOMAIN="${OUTER_DOMAIN:-}"

# The rendered Route manifests, kept so a NotFound during the admission wait
# can be re-applied (created again) instead of retried blindly. Removed on
# exit.
MANIFEST_DIR="$(mktemp -d)"
trap 'rm -rf "${MANIFEST_DIR}"' EXIT

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=/path/to/outer-kubeconfig \
      ./scripts/vcluster-publish-routes.sh RUN_NAME [--before-install]

Publishes the run's fulfillment, UI and metering adapter routes in
the outer cluster
(namespace vc-<run name>).

Options:
  --before-install   publish the routes before `make install-osac`, when the
                     synced services do not exist yet: the routes point at
                     the vcluster syncer's names and no readiness check runs
  -h, --help         show this help

Environment:
  KUBECONFIG         kubeconfig of the outer cluster (required)
  OUTER_DOMAIN       the outer cluster's ingress domain (default: read from
                     the outer cluster's ingresses.config/cluster)

Run the script again after the install to reconcile the route backends with
the services the install created and to wait until the router admits them.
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
# Outer-cluster lookups
###############################################################################

read_outer_domain() {
    if [[ -n "${OUTER_DOMAIN}" ]]; then
        return
    fi
    OUTER_DOMAIN="$(oc get ingresses.config/cluster -o jsonpath='{.spec.domain}')" \
        || die "Cannot read ingresses.config/cluster from the outer cluster. Is KUBECONFIG pointing at the outer cluster?"
    [[ -n "${OUTER_DOMAIN}" ]] || die "The outer cluster's ingress config has no domain."
}

check_host_namespace() {
    oc get namespace "${HOST_NAMESPACE}" >/dev/null \
        || die "Namespace ${HOST_NAMESPACE} does not exist on the outer cluster. Run scripts/vcluster-run-setup.sh ${RUN_NAME} first."
}

###############################################################################
# Route backends
###############################################################################

# Resolve the host-namespace Service a route must point at, into
# DISCOVERED_SERVICE. The chart's service syncs into the host namespace
# under a syncer-generated name, so the script looks for the chart's name
# plus that suffix rather than assuming the unsynced name (which does not
# exist in the host namespace). Returns 1 when the service is not there
# yet, and fails loudly when the match is ambiguous.
resolve_service() {
    local component="$1"
    local names name
    local matches=()
    local synced=()

    DISCOVERED_SERVICE=""
    names="$(oc --namespace "${HOST_NAMESPACE}" get services \
        -o go-template='{{range .items}}{{.metadata.name}}{{"\n"}}{{end}}')" \
        || die "Cannot list services in namespace ${HOST_NAMESPACE}."
    while IFS= read -r name; do
        [[ -n "${name}" ]] || continue
        if [[ "${name}" == "${component}" || "${name}" == "${component}-x-"* ]]; then
            matches+=("${name}")
        fi
    done <<<"${names}"

    case "${#matches[@]}" in
        0)
            return 1
            ;;
        1)
            DISCOVERED_SERVICE="${matches[0]}"
            return 0
            ;;
    esac

    # Both the unsynced name and a syncer-suffixed one exist (for example
    # when syncer naming changed between vcluster versions). The suffixed
    # one is the service the route has to reach; anything else is a
    # configuration the script must not guess about.
    for name in "${matches[@]}"; do
        if [[ "${name}" == "${component}-x-"* ]]; then
            synced+=("${name}")
        fi
    done
    [[ "${#synced[@]}" -eq 1 ]] \
        || die "Services in namespace ${HOST_NAMESPACE} match ${component} ambiguously: ${matches[*]}. Expected one syncer-suffixed service."
    DISCOVERED_SERVICE="${synced[0]}"
}

# The syncer's name for a chart service, used when the service does not
# exist yet (--before-install). vcluster names a synced object
# <name>-x-<vcluster namespace>-x-<vcluster name>.
syncer_service_name() {
    local component="$1"
    echo "${component}-x-${VCLUSTER_OSAC_NAMESPACE}-x-${RUN_NAME}"
}

check_service_port() {
    local service="$1" port="$2"
    local ports
    ports="$(oc --namespace "${HOST_NAMESPACE}" get service "${service}" \
        -o go-template='{{range .spec.ports}}{{.name}}{{"\n"}}{{end}}')" \
        || die "Cannot read the ports of service ${service} in namespace ${HOST_NAMESPACE}."
    grep -qx -- "${port}" <<<"${ports}" \
        || die "Service ${service} in namespace ${HOST_NAMESPACE} has no port named '${port}' (ports: ${ports//$'\n'/ })."
}

# Wait until the router has admitted a route, the same gate the console-proxy
# depends on: an unadmitted route answers nothing. A read that fails for any
# reason other than NotFound (RBAC, connection, a rejected API call) fails
# here with the API's error instead of turning into a timeout that blames
# the hostname. NotFound means the route is not there, so it is applied
# again from the manifest this script wrote and the wait continues.
wait_for_route_admitted() {
    local route="$1"
    local attempt admitted
    for attempt in $(seq 1 "${ROUTE_ADMIT_ATTEMPTS}"); do
        if admitted="$(oc --namespace "${HOST_NAMESPACE}" get route "${route}" \
            -o jsonpath='{.status.ingress[0].conditions[?(@.type=="Admitted")].status}' 2>&1)"; then
            :
        elif [[ "${admitted}" == *"NotFound"* ]]; then
            echo "  Route ${route} is not there after the apply; creating it again."
            oc apply -f "${MANIFEST_DIR}/${route}.yaml" >/dev/null
            admitted=""
        else
            die "Cannot read route ${route} in namespace ${HOST_NAMESPACE}: ${admitted}"
        fi
        if [[ "${admitted}" == "True" ]]; then
            return 0
        fi
        echo "  Waiting for route ${route} to be admitted (attempt ${attempt}/${ROUTE_ADMIT_ATTEMPTS})..."
        sleep "${ROUTE_ADMIT_INTERVAL}"
    done
    die "Route ${route} in namespace ${HOST_NAMESPACE} did not report Admitted=True within $((ROUTE_ADMIT_ATTEMPTS * ROUTE_ADMIT_INTERVAL))s (last observed status: '${admitted}'). Check the OpenShift router's logs in namespace openshift-ingress and that hostname ${route}-${RUN_NAME}.${OUTER_DOMAIN} is not already served by another route."
}

###############################################################################
# Route publishing
###############################################################################

# publish_route ROUTE_NAME COMPONENT PORT TERMINATION INSECURE_POLICY
# Points the route at DISCOVERED_SERVICE and the hostname
# <component>-<run>.<outer domain>.
publish_route() {
    local route_name="$1" component="$2" port="$3" termination="$4" insecure_policy="$5"
    local hostname="${component}-${RUN_NAME}.${OUTER_DOMAIN}"
    local service="${DISCOVERED_SERVICE}"
    local manifest="${MANIFEST_DIR}/${route_name}.yaml"

    cat >"${manifest}" <<EOF
apiVersion: route.openshift.io/v1
kind: Route
metadata:
  name: ${route_name}
  namespace: ${HOST_NAMESPACE}
  labels:
    ${INSTANCE_LABEL_KEY}: ${RUN_NAME}
spec:
  host: ${hostname}
  to:
    kind: Service
    name: ${service}
    weight: 100
  port:
    targetPort: ${port}
  tls:
    termination: ${termination}
    insecureEdgeTerminationPolicy: ${insecure_policy}
  wildcardPolicy: None
EOF
    oc apply -f "${manifest}" >/dev/null
    echo "Published route ${route_name} -> service ${service}:${port} at https://${hostname}"
}

publish_all_routes() {
    local route_name component port termination insecure_policy

    # Route name, chart service (and route hostname) stem, service port,
    # TLS termination, insecure edge termination policy. The fulfillment
    # APIs are gRPC passthrough; the UI is an edge route so the router
    # terminates TLS and redirects plain HTTP.
    while IFS='|' read -r route_name component port termination insecure_policy; do
        [[ -n "${route_name}" ]] || continue
        if ! resolve_service "${component}"; then
            if [[ "${BEFORE_INSTALL}" != "true" ]]; then
                die "No service for ${component} in namespace ${HOST_NAMESPACE}: the install has not created it. Publish the routes with --before-install before the install."
            fi
            DISCOVERED_SERVICE="$(syncer_service_name "${component}")"
            echo "  Service for ${component} does not exist yet; pointing the route at the syncer name ${DISCOVERED_SERVICE}."
        else
            check_service_port "${DISCOVERED_SERVICE}" "${port}"
        fi
        publish_route "${route_name}" "${component}" "${port}" "${termination}" "${insecure_policy}"
    # The suite reads
    # METERING_ADAPTER_URL=https://osac-metering-echo-adapter-<run>.<domain>.
    # The chart renders that route only for variant openshift, which a
    # vcluster run is not, so the run publishes it here.
    # Keep every line below a route: the here-document has no comment syntax.
    done <<'EOF'
fulfillment-api|fulfillment-api|external-api|passthrough|None
fulfillment-internal-api|fulfillment-internal-api|internal-api|passthrough|None
osac-ui|osac-ui|http|edge|Redirect
osac-metering-echo-adapter|osac-metering-echo-adapter|http|edge|Redirect
EOF
}

wait_for_all_routes() {
    local route_name
    for route_name in fulfillment-api fulfillment-internal-api osac-ui osac-metering-echo-adapter; do
        wait_for_route_admitted "${route_name}"
    done
}

main() {
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --before-install)
                BEFORE_INSTALL="true"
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
                [[ -z "${RUN_NAME}" ]] || die "Exactly one run name is required."
                RUN_NAME="$1"
                shift
                ;;
        esac
    done

    [[ -n "${RUN_NAME}" ]] || usage
    # Digits and lowercase letters only, no '-': the run setup and the
    # teardown use the same rule, and generated names add prefixes to the
    # run name up to the 63-character DNS label limit.
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."

    require_command oc
    : "${KUBECONFIG:?ERROR: KUBECONFIG (the outer cluster) is required}"
    [[ -f "${KUBECONFIG}" ]] || die "KUBECONFIG (${KUBECONFIG}) is not a file."

    HOST_NAMESPACE="vc-${RUN_NAME}"

    read_outer_domain
    echo "Outer cluster domain is ${OUTER_DOMAIN}."
    check_host_namespace

    publish_all_routes

    if [[ "${BEFORE_INSTALL}" == "true" ]]; then
        echo
        echo "Routes published BEFORE the install in namespace ${HOST_NAMESPACE}."
        echo "Their backends are the vcluster syncer's names because the"
        echo "services do not exist yet. Run this script again without"
        echo "--before-install after the install to reconcile them."
    else
        wait_for_all_routes
        echo
        echo "Routes published and admitted in namespace ${HOST_NAMESPACE}:"
        oc --namespace "${HOST_NAMESPACE}" get routes
    fi
}

main "$@"
