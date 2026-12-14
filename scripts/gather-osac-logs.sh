#!/bin/bash
#
# Collect OSAC cluster diagnostics, redact sensitive data, and surface failure patterns.
#
# Usage:
#   KUBECONFIG=/path/to/kubeconfig ./scripts/gather-osac-logs.sh [output-dir]
#
# Environment:
#   KUBECONFIG             — path to cluster kubeconfig (required)
#   E2E_NAMESPACE          — OSAC namespace (default: osac-e2e-ci)
#   OSAC_AGENT_NAMESPACE   — namespace where Assisted Installer Agent CRs live (default: E2E_NAMESPACE)
#   OSAC_LOG_NAMESPACES    — additional namespaces to collect (space-separated)
#   JUNIT_PATH             — path to JUnit XML to include (optional)
#   OSAC_E2E_OUTPUT_DIR    — where the E2E suites write their output
#                            (default: dirname of JUNIT_PATH, else /tmp/test-output);
#                            copied to e2e/
#   INVENTORY_FILE         — path to the raw virtual-BMH inventory (optional;
#                            set by setup-virtual-bmh.sh through GITHUB_ENV;
#                            collected with the BMC passwords redacted)
#   BMH_CONSOLE_LOG_DIR    — directory containing per-VM *.serial.log files
#   SUSHY_LOG_FILE         — Redfish emulator log file (optional)
#   SUSHY_CACHE_CONTAINER  — virtual-media cache container name (optional)
#
set -o nounset
set -o pipefail

ARTIFACT_DIR="${1:-./osac-logs}"
MGMT_CLUSTER_DIR="$ARTIFACT_DIR/mgmt-cluster"
STORAGE_DIR="$MGMT_CLUSTER_DIR/storage"
# Netris opts into the OLM grouping from its artifact-staging path; all other
# callers keep the existing management-cluster/storage location.
if [[ "${NETRIS_ARTIFACT_LAYOUT:-false}" == "true" ]]; then
    STORAGE_DIR="$MGMT_CLUSTER_DIR/olm/storage"
fi
E2E_NAMESPACE="${E2E_NAMESPACE:-osac-e2e-ci}"
JUNIT_PATH="${JUNIT_PATH:-}"
# Order: OSAC_E2E_OUTPUT_DIR, the directory of JUNIT_PATH (workflows that run the
# tests in a container mount it at /tmp/test-output, and this script runs on the
# host), then /tmp/test-output.
E2E_OUTPUT_DIR="${OSAC_E2E_OUTPUT_DIR:-${JUNIT_PATH:+$(dirname "${JUNIT_PATH}")}}"
E2E_OUTPUT_DIR="${E2E_OUTPUT_DIR:-/tmp/test-output}"
# Router hop evidence. The ingress access log is the only record of whether
# the router received a request that a test saw fail, so the gather keeps the
# lines for the routes this run could reach, bounded to the tail. The router
# writes access logs to its container stdout only when the IngressController
# logs to Container, so that setting is recorded beside the lines.
#
# The cap is per pod, not across pods: a global tail of every router pod's
# output keeps only the last pod's lines, which is exactly the wrong pod when
# the request landed on the first one. The read is deeper than the cap so a
# busy router's last 2000 raw lines are not all unrelated traffic.
ROUTER_NAMESPACE="openshift-ingress"
ROUTER_LOG_MAX_LINES=2000
ROUTER_LOG_READ_LINES=20000

if [[ ! -f "${KUBECONFIG:-}" ]]; then
    echo "ERROR: KUBECONFIG not set or file does not exist" >&2
    exit 1
fi

mkdir -p "$ARTIFACT_DIR" "$MGMT_CLUSTER_DIR"

# ── Collect ──────────────────────────────────────────────────────────

echo "Gathering OSAC logs from namespace ${E2E_NAMESPACE}..."

capture_with_timeout() {
    local label="$1" duration="$2" rc
    shift 2
    timeout "${duration}" "$@" || {
        rc=$?
        printf '%s: exit status %s\n' "${label}" "${rc}" >&2
        return "${rc}"
    }
}

# Clone jobs stage their own kubeconfig here and embed the last seven run ID digits in the name.
if [[ -n "${RUNNER_TEMP:-}" && "$KUBECONFIG" == "$RUNNER_TEMP/kubeconfig" &&
      -n "${GITHUB_RUN_ID:-}" && ${CLONE_NAME:-} == ?"${GITHUB_RUN_ID: -7}"-* ]]; then
    net="test-infra-net-${CLONE_NAME}"
    net_dir="$MGMT_CLUSTER_DIR/clone-network"
    install -d -m 700 "$net_dir"
    virsh=(capture_with_timeout virsh 3s virsh --readonly -c qemu:///system)
    "${virsh[@]}" net-dumpxml "$net" > "$net_dir/network.xml" 2>&1 || true
    "${virsh[@]}" net-dhcp-leases "$net" > "$net_dir/dhcp-leases.txt" 2>&1 || true
    "${virsh[@]}" net-port-list "$net" > "$net_dir/libvirt-ports.txt" 2>&1 || true
    # An inactive clone can still name a bridge now used by another clone.
    if bridge=$(LC_ALL=C "${virsh[@]}" net-info "$net" 2>/dev/null | awk '
        $1 == "Active:" { active = $2 }
        $1 == "Bridge:" { bridge = $2 }
        END { if (active == "yes") print bridge }
    ') && [[ -n "$bridge" ]]; then
        capture_with_timeout ip 3s ip neighbor show dev "$bridge" > "$net_dir/neighbors.txt" 2>&1 || true
        capture_with_timeout ip 3s ip link show master "$bridge" > "$net_dir/ports.txt" 2>&1 || true
        capture_with_timeout bridge 3s bridge fdb show br "$bridge" > "$net_dir/fdb.txt" 2>&1 || true
    fi
    # BMaaS accepts a suite override but always installs its own profile.
    if [[ -z "${BMAAS_PROFILE:-}" && ${CLONE_NAME#*-} =~ ^(caas|caassanity|caasregression|full)$ ]]; then
        hub=(capture_with_timeout oc 3s oc)
        "${hub[@]}" -n metallb-system get ipaddresspool.metallb.io/caas-address-pool -o yaml > "$net_dir/pool.yaml" 2>&1 || true
        "${hub[@]}" -n metallb-system get l2advertisement.metallb.io/caas-l2-advertisement -o yaml > "$net_dir/l2.yaml" 2>&1 || true
        "${hub[@]}" get services -A --field-selector=metadata.name=kube-apiserver -o wide > "$net_dir/api-services.txt" 2>&1 || true
    fi
fi

if [[ -d "${BMH_CONSOLE_LOG_DIR:-}" ]]; then
    mkdir -p "$ARTIFACT_DIR/worker-console"
    printf 'Console log directory: %s\n' "${BMH_CONSOLE_LOG_DIR}" > "$ARTIFACT_DIR/worker-console/collection.txt"
    for console_log in "${BMH_CONSOLE_LOG_DIR}"/*.serial.log; do
        [[ -f "${console_log}" ]] || continue
        capture_with_timeout "console copy $(basename "${console_log}")" 30s \
            cp -- "${console_log}" "$ARTIFACT_DIR/worker-console/" \
            2>> "$ARTIFACT_DIR/worker-console/collection.txt" || true
        if [[ ! -s "${console_log}" ]]; then
            printf '%s: empty console recording\n' "$(basename "${console_log}")" \
                >> "$ARTIFACT_DIR/worker-console/collection.txt"
        fi
    done
fi
if [[ -f "${SUSHY_LOG_FILE:-}" ]]; then
    mkdir -p "$MGMT_CLUSTER_DIR/bare-metal"
    capture_with_timeout "sushy log copy" 30s \
        cp -- "${SUSHY_LOG_FILE}" "$MGMT_CLUSTER_DIR/bare-metal/sushy.log" \
        2> "$MGMT_CLUSTER_DIR/bare-metal/sushy-copy-errors.txt" || true
fi
if [[ -n "${SUSHY_CACHE_CONTAINER:-}" ]]; then
    mkdir -p "$MGMT_CLUSTER_DIR/bare-metal"
    capture_with_timeout "virtual-media cache logs" 30s podman logs --timestamps "${SUSHY_CACHE_CONTAINER}" \
        > "$MGMT_CLUSTER_DIR/bare-metal/virtual-media-cache.log" 2>&1 || true
fi

collect_namespace_logs() {
    local ns="$1"
    local dir="$2"
    local log_tail="${3:--1}"
    local gathered_pod_logs="$MGMT_CLUSTER_DIR/namespaces/$ns/pods"
    if [[ -d "$gathered_pod_logs" ]]; then
        echo "Namespace $ns already has categorized pod diagnostics; skipping duplicate capture"
        return 0
    fi
    mkdir -p "${dir}"
    capture_with_timeout "pods ${ns}" 30s oc get pods -n "${ns}" -o wide > "${dir}/pods.txt" 2>&1 || true
    capture_with_timeout "events ${ns}" 30s oc get events -n "${ns}" --sort-by=.lastTimestamp \
        > "${dir}/events.txt" 2>&1 || true
    capture_with_timeout "pod descriptions ${ns}" 30s oc describe pods -n "${ns}" \
        > "${dir}/pods-describe.txt" 2>&1 || true
    capture_with_timeout "deployments ${ns}" 30s oc get deployments -n "${ns}" -o wide \
        > "${dir}/deployments.txt" 2>&1 || true
    capture_with_timeout "jobs ${ns}" 30s oc get jobs -n "${ns}" -o wide > "${dir}/jobs.txt" 2>&1 || true
    capture_with_timeout "statefulsets ${ns}" 30s oc get statefulsets -n "${ns}" -o wide \
        > "${dir}/statefulsets.txt" 2>&1 || true
    local pods_json pod container kind log_prefix pending=0
    pods_json=$(capture_with_timeout "pod discovery ${ns}" 30s oc get pods -n "${ns}" -o json \
        2> "${dir}/pod-discovery-errors.txt") || true
    while IFS=$'\t' read -r pod container kind; do
        # Kubernetes names exclude underscores, keeping each filename component distinct.
        log_prefix="${dir}/pod-${pod}__${kind}__${container}"
        (
            capture_with_timeout "pod logs ${ns}/${pod}/${container} current" 60s \
                oc logs "${pod}" -n "${ns}" -c "${container}" --timestamps --tail="${log_tail}" \
                > "${log_prefix}__current.log" 2>&1 || true
            capture_with_timeout "pod logs ${ns}/${pod}/${container} previous" 60s \
                oc logs "${pod}" -n "${ns}" -c "${container}" --timestamps --tail="${log_tail}" --previous \
                > "${log_prefix}__previous.log" 2>&1 || true
        ) &
        pending=$((pending + 1))
        if (( pending == 4 )); then
            wait
            pending=0
        fi
    done < <(jq -r '.items[]? | .metadata.name as $pod |
        (.spec.containers[]? | [$pod, .name, "container"]),
        (.spec.initContainers[]? | [$pod, .name, "init"]) | @tsv' \
        <<< "${pods_json}" 2>> "${dir}/pod-discovery-errors.txt")
    wait
}

collect_compact_mco_diagnostics() {
    local dir="$MGMT_CLUSTER_DIR/mco"
    local ns="openshift-machine-config-operator"
    mkdir -p "${dir}"

    # Keep only the MCO inputs used by compact-boot's identity gate. Other
    # MachineConfig files can contain credentials and must not be archived.
    capture_with_timeout "MCO ControllerConfig" 15s oc --request-timeout=10s \
        get controllerconfig machine-config-controller -o json 2> "${dir}/controllerconfig-errors.txt" \
        | jq '{metadata: (.metadata | del(.managedFields, .annotations)),
            spec: {infra: .spec.infra, dns: .spec.dns}, status}' \
        > "${dir}/controllerconfig.json" 2>> "${dir}/controllerconfig-errors.txt" || true
    capture_with_timeout "MCO 00-master identity" 15s oc --request-timeout=10s \
        get machineconfig 00-master -o json 2> "${dir}/00-master-errors.txt" \
        | jq '{metadata: (.metadata | del(.managedFields, .annotations)),
            identityFiles: [.spec.config.storage.files[]? |
                select(.path == "/etc/kubernetes/apiserver-url.env" or
                    .path == "/etc/kubernetes/static-pod-resources/coredns/Corefile.tmpl") |
                {path, source: .contents.source}]}' \
        > "${dir}/00-master-identity.json" 2>> "${dir}/00-master-errors.txt" || true
    capture_with_timeout "MCO leader leases" 15s oc --request-timeout=10s \
        get leases -n "${ns}" -o json > "${dir}/leases.json" 2>&1 || true

    # Reuse namespace collection for pod state, events, descriptions and both
    # current/previous container logs, with bounded log tails for boot failures.
    collect_namespace_logs "${ns}" "$MGMT_CLUSTER_DIR/namespaces/${ns}" 1000
}

collect_resource_status() {
    local resource="$1" ns="$2" dir="$3"
    mkdir -p "${dir}"
    : > "${dir}/${resource}-errors.txt"
    capture_with_timeout "${resource} ${ns}" 30s oc get "${resource}" -n "${ns}" -o json \
        2>> "${dir}/${resource}-errors.txt" \
        | jq '{apiVersion, kind, items: [.items[]? | {
            apiVersion, kind,
            metadata: (.metadata | del(.managedFields, .annotations)),
            status: (if .kind == "InfraEnv" then .status | del(.isoDownloadURL) else .status end)
        }]}' > "${dir}/${resource}.json" 2>> "${dir}/${resource}-errors.txt" || true
}

# The router hop answers "did the router receive it, and what did it record?".
# Hosts come from the namespace's own Routes, which is what a test can reach;
# there is no per-test host in the artifact, so every route in the namespace
# is filtered for. endpoints/endpointslices say whether a Service had a ready
# backend at all, which separates "the router rejected it" from "nothing
# behind the Route".
collect_router_evidence() {
    local ns="$1"
    local dir="$MGMT_CLUSTER_DIR/namespaces/$ns"
    mkdir -p "${dir}"

    local routes_json
    routes_json=$(timeout 30s oc get route -n "${ns}" -o json 2>/dev/null) || routes_json='{"items":[]}'
    # Route objects can carry a TLS private key. Delete it before the file is
    # written; the artifact must never hold a key, and no redaction pass can
    # reliably match a PEM block.
    # Delete the live TLS key and the last-applied annotation, which can
    # carry the same key inside a serialized copy of the object. If jq
    # fails, write an empty list rather than the unsanitized response.
    jq '.items |= map(
        (if .spec.tls then .spec.tls |= del(.key) else . end)
        | del(.metadata.annotations["kubectl.kubernetes.io/last-applied-configuration"])
    )' <<<"${routes_json}" > "${dir}/routes.yaml" 2>/dev/null \
        || printf '%s\n' '{"items":[]}' > "${dir}/routes.yaml"
    timeout 30s oc get endpoints -n "${ns}" -o yaml > "${dir}/endpoints.yaml" 2>&1 || true
    timeout 30s oc get endpointslices -n "${ns}" -o yaml > "${dir}/endpointslices.yaml" 2>&1 || true

    # A HAProxy timeout annotation cuts a slow response at the router before
    # the test's own client timeout would fire, so it belongs with the routes.
    {
        printf 'NAME\tHOST\tTIMEOUT\n'
        jq -r '.items[]? | [.metadata.name, .spec.host,
            (.metadata.annotations["haproxy.router.openshift.io/timeout"] // "none")] | @tsv' \
            <<<"${routes_json}" 2>/dev/null || true
    } > "${dir}/routes.txt"

    local hosts
    hosts=$(jq -r '.items[]?.spec.host // empty' <<<"${routes_json}" 2>/dev/null | sort -u) || hosts=""

    local access_logging
    access_logging=$(timeout 30s oc get ingresscontroller default -n openshift-ingress-operator \
        -o jsonpath='{.spec.logging.access.destination.type}' 2>/dev/null) || access_logging=""
    access_logging="${access_logging:-disabled}"

    local pods
    pods=$(timeout 30s oc get pods -n "${ROUTER_NAMESPACE}" \
        -l ingresscontroller.operator.openshift.io/owning-ingresscontroller \
        -o jsonpath='{.items[*].metadata.name}' 2>/dev/null) || pods=""
    # The label comes from the IngressController operator. Falling back to the
    # whole namespace keeps a label rename from silently reporting "no lines".
    if [[ -z "${pods}" ]]; then
        pods=$(timeout 30s oc get pods -n "${ROUTER_NAMESPACE}" \
            -o jsonpath='{.items[*].metadata.name}' 2>/dev/null) || pods=""
    fi

    local body
    body=$(mktemp)
    if [[ -n "${hosts}" && -n "${pods}" ]]; then
        local host_patterns=()
        local host
        while IFS= read -r host; do
            [[ -n "${host}" ]] && host_patterns+=(-e "${host}")
        done <<<"${hosts}"
        local pod
        for pod in ${pods}; do
            { timeout 60s oc logs "${pod}" -n "${ROUTER_NAMESPACE}" \
                --tail="${ROUTER_LOG_READ_LINES}" 2>/dev/null || true; } \
                | grep -F "${host_patterns[@]}" 2>/dev/null \
                | tail -n "${ROUTER_LOG_MAX_LINES}" >> "${body}" || true
        done
    fi

    local host_list="${hosts//$'\n'/ }"
    {
        printf '# router access log: namespace=%s accessLogging=%s\n' \
            "${ROUTER_NAMESPACE}" "${access_logging}"
        printf '# pods: %s\n' "${pods:-none}"
        printf '# route hosts: %s\n' "${host_list:-none}"
        printf '# kept: last %s lines matching a route host, per pod (read up to %s)\n' \
            "${ROUTER_LOG_MAX_LINES}" "${ROUTER_LOG_READ_LINES}"
        cat "${body}"
    } > "${dir}/router-access.log"
    rm -f "${body}"
}

# Install-time Helm hook jobs (apply-ca-bundle, configure-mce, the AAP
# bootstrap) run against a 1800s deadline in osac-infra, ansible-aap or the
# release namespace, and teardown destroys their pods. The pod logs and the
# rollout state of the operators they drive are the only record of why an
# install stalled (OSAC-9028, OSAC-9030, OSAC-9031), so they are gathered
# right after the E2E namespace, before the heavier sweeps. Every capture is
# best-effort: bounded by capture_with_timeout, a failure prints a loud
# line, and the function continues.
collect_install_hook_evidence() {
    local dir="$MGMT_CLUSTER_DIR/install-hooks"
    local jobs_json pods_json job_ns job_name job_uid job_dir
    local pod container kind log_prefix
    local mce_json mce_name
    local deploy_hits deploy_ns deploy_name
    mkdir -p "${dir}"

    # Full snapshot first: every job in the cluster and its status at gather
    # time, before anything below can fail.
    capture_with_timeout "jobs -A wide" 30s oc get jobs -A -o wide \
        > "${dir}/jobs-all.txt" 2>&1 \
        || echo "  CAPTURE FAILED: jobs -A -o wide (exit $?); continuing" >&2

    # The hook jobs the osac chart owns, whatever namespace the release put
    # them in; matched by name so a renamed namespace cannot hide them.
    jobs_json=$(capture_with_timeout "hook job discovery" 30s oc get jobs -A -o json \
        2> "${dir}/job-discovery-errors.txt") \
        || { echo "  CAPTURE FAILED: jobs -A -o json (exit $?); continuing" >&2; jobs_json='{"items":[]}'; }
    while IFS=$'\t' read -r job_ns job_name job_uid; do
        [[ -z "${job_name}" ]] && continue
        job_dir="${dir}/${job_ns}__${job_name}"
        mkdir -p "${job_dir}"
        capture_with_timeout "hook job yaml ${job_ns}/${job_name}" 30s \
            oc get job "${job_name}" -n "${job_ns}" -o yaml \
            > "${job_dir}/job.yaml" 2>&1 \
            || echo "  CAPTURE FAILED: job yaml ${job_ns}/${job_name} (exit $?); continuing" >&2
        # The namespace's events: the tickets ask for the hook pods'
        # readiness events, and the late namespace sweep is truncated
        # whenever the gather runs against its cancelled-path budget.
        capture_with_timeout "hook namespace events ${job_ns}" 30s \
            oc get events -n "${job_ns}" --sort-by=.lastTimestamp \
            > "${job_dir}/events.txt" 2>&1 \
            || echo "  CAPTURE FAILED: events -n ${job_ns} (exit $?); continuing" >&2

        # The job's pods, matched on the job's UID: pods of an earlier job
        # with a similar name must not be missed, and unrelated pods must
        # not be captured.
        pods_json=$(capture_with_timeout "hook job pods ${job_ns}" 30s \
            oc get pods -n "${job_ns}" -o json 2>> "${job_dir}/capture-errors.txt") \
            || { echo "  CAPTURE FAILED: pods -n ${job_ns} -o json (exit $?); continuing" >&2; pods_json='{"items":[]}'; }
        while IFS=$'\t' read -r pod container kind; do
            [[ -z "${pod}" ]] && continue
            capture_with_timeout "hook pod yaml ${job_ns}/${pod}" 30s \
                oc get pod "${pod}" -n "${job_ns}" -o yaml \
                > "${job_dir}/pod-${pod}.yaml" 2>&1 \
                || echo "  CAPTURE FAILED: pod yaml ${job_ns}/${pod} (exit $?); continuing" >&2
            # describe's Events section carries the pod events; the yaml
            # plus describe pair is the pod's full state.
            capture_with_timeout "hook pod describe ${job_ns}/${pod}" 30s \
                oc describe pod "${pod}" -n "${job_ns}" \
                > "${job_dir}/pod-${pod}-describe.txt" 2>&1 \
                || echo "  CAPTURE FAILED: pod describe ${job_ns}/${pod} (exit $?); continuing" >&2
            # Current and previous logs with the same flags
            # collect_namespace_logs uses, tail-bounded: a hook pod that
            # looped for half an hour has far more output than is useful.
            # 30s per capture, not 60s: this sweep also runs inside the
            # cancelled path's tight budget, and losing later captures to
            # two slow ones would defeat the point.
            log_prefix="${job_dir}/pod-${pod}__${kind}__${container}"
            capture_with_timeout "hook pod logs ${job_ns}/${pod}/${container} current" 30s \
                oc logs "${pod}" -n "${job_ns}" -c "${container}" --timestamps --tail=500 \
                > "${log_prefix}__current.log" 2>&1 \
                || echo "  CAPTURE FAILED: pod logs ${job_ns}/${pod}/${container} current (exit $?); continuing" >&2
            capture_with_timeout "hook pod logs ${job_ns}/${pod}/${container} previous" 30s \
                oc logs "${pod}" -n "${job_ns}" -c "${container}" --timestamps --tail=500 --previous \
                > "${log_prefix}__previous.log" 2>&1 \
                || echo "  CAPTURE FAILED: pod logs ${job_ns}/${pod}/${container} previous (exit $?); continuing" >&2
        done < <(jq -r --arg uid "${job_uid}" \
            '.items[]? | select(any(.metadata.ownerReferences[]?; .uid == $uid)) |
            .metadata.name as $pod |
            (.spec.containers[]? | [$pod, .name, "container"]),
            (.spec.initContainers[]? | [$pod, .name, "init"]) | @tsv' \
            <<< "${pods_json}" 2>> "${job_dir}/capture-errors.txt")
    done < <(jq -r '.items[]?
        | select(.metadata.name | test("osac-infra-|osac-aap-bootstrap"))
        | [.metadata.namespace, .metadata.name, (.metadata.uid // "")] | @tsv' \
        <<< "${jobs_json}" 2>> "${dir}/job-discovery-errors.txt")

    # Rollout states of the operators the install hooks drive. MCE first:
    # the wide snapshot always, plus the full object whenever one exists.
    # multiclusterengine is CLUSTER-SCOPED: it has no namespace, so the
    # object is requested without -n and the discovery emits the name only
    # (an @tsv with a null namespace emits a leading tab that the read
    # below would strip, silently skipping every object).
    capture_with_timeout "multiclusterengine -A wide" 30s \
        oc get multiclusterengine -A -o wide > "${dir}/multiclusterengine.txt" 2>&1 \
        || echo "  CAPTURE FAILED: multiclusterengine -A -o wide (exit $?); continuing" >&2
    mce_json=$(capture_with_timeout "multiclusterengine discovery" 30s \
        oc get multiclusterengine -A -o json 2> "${dir}/multiclusterengine-errors.txt") \
        || { echo "  CAPTURE FAILED: multiclusterengine -A -o json (exit $?); continuing" >&2; mce_json='{"items":[]}'; }
    while IFS= read -r mce_name; do
        [[ -z "${mce_name}" ]] && continue
        capture_with_timeout "multiclusterengine yaml ${mce_name}" 30s \
            oc get multiclusterengine "${mce_name}" -o yaml \
            > "${dir}/multiclusterengine-${mce_name}.yaml" 2>&1 \
            || echo "  CAPTURE FAILED: multiclusterengine yaml ${mce_name} (exit $?); continuing" >&2
    done < <(jq -r '.items[]? | .metadata.name' \
        <<< "${mce_json}" 2>> "${dir}/multiclusterengine-errors.txt")

    # The deployments the hook tickets name -- assisted-service, HyperShift,
    # keycloak-service, trust-manager -- across every namespace. A grep that
    # matches nothing is recorded as such on purpose, not left as a silent
    # empty file. Note: grep's exit 1 on no match is expected here; this
    # script does not run under errexit, so the unguarded assignment only
    # ever yields an empty deploy_hits variable.
    capture_with_timeout "deploys -A wide" 60s oc get deploy -A -o wide \
        > "${dir}/deploys-all.txt" 2>&1 \
        || echo "  CAPTURE FAILED: deploy -A -o wide (exit $?); continuing" >&2
    deploy_hits=$(grep -Ei 'assisted-service|hypershift|keycloak|trust-manager' "${dir}/deploys-all.txt")
    if [[ -n "${deploy_hits}" ]]; then
        printf '%s\n' "${deploy_hits}" > "${dir}/rollout-deploys.txt"
    else
        echo "no match" > "${dir}/rollout-deploys.txt"
    fi
    while IFS=$'\t' read -r deploy_ns deploy_name; do
        [[ -z "${deploy_name}" ]] && continue
        capture_with_timeout "deploy describe ${deploy_ns}/${deploy_name}" 30s \
            oc describe deploy "${deploy_name}" -n "${deploy_ns}" \
            > "${dir}/deploy-${deploy_ns}__${deploy_name}.txt" 2>&1 \
            || echo "  CAPTURE FAILED: describe deploy ${deploy_ns}/${deploy_name} (exit $?); continuing" >&2
    done < <(awk '{print $1 "\t" $2}' <<< "${deploy_hits}")
}

# Collect MCO evidence first, before workload diagnostics use the collection
# budget. The host helper's marker limits this addition to compact MNO runs;
# all files still pass through the redaction and upload checks below.
if [[ -f "${ARTIFACT_DIR}/compact-boot/.collection-complete" ]]; then
    echo "Collecting compact boot MCO diagnostics..."
    collect_compact_mco_diagnostics
fi

collect_namespace_logs "$E2E_NAMESPACE" "$MGMT_CLUSTER_DIR/namespaces/$E2E_NAMESPACE"

# Install-hook evidence before the heavier sweeps: teardown destroys these
# pods, and a crash later in the gather must not lose what they left behind.
echo "Collecting install hook evidence (jobs, pods, rollout states)..."
collect_install_hook_evidence

echo "Collecting router hop evidence (routes, endpoints, router access log)..."
collect_router_evidence "$E2E_NAMESPACE"

for ns in keycloak ansible-aap openshift-cnv; do
    if capture_with_timeout "namespace lookup ${ns}" 30s oc get namespace "${ns}" \
        >/dev/null 2>> "$MGMT_CLUSTER_DIR/namespace-discovery-errors.txt"; then
        echo "Gathering logs from namespace ${ns}..."
        collect_namespace_logs "$ns" "$MGMT_CLUSTER_DIR/namespaces/$ns"
    fi
done

echo "Collecting CNV diagnostics..."
mkdir -p "$MGMT_CLUSTER_DIR/cnv"
oc get hyperconverged -A -o yaml > "$MGMT_CLUSTER_DIR/cnv/hyperconverged.yaml" 2>&1 || true
oc get vms -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/cnv/vms.txt" 2>&1 || true
oc get vmis -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/cnv/vmis.txt" 2>&1 || true
oc get datavolumes -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/cnv/datavolumes.txt" 2>&1 || true
oc get pvc -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/cnv/pvcs.txt" 2>&1 || true
oc get events -n openshift-cnv --sort-by=.lastTimestamp > "$MGMT_CLUSTER_DIR/cnv/events-openshift-cnv.txt" 2>&1 || true

VM_NAMESPACES=$(oc get computeinstances -n "${E2E_NAMESPACE}" \
    -o jsonpath='{.items[*].status.virtualMachineReference.namespace}' 2>/dev/null | tr ' ' '\n' | sort -u)
for ns in ${VM_NAMESPACES}; do
    [[ -z "${ns}" || "${ns}" == "${E2E_NAMESPACE}" ]] && continue
    echo "  Gathering VM diagnostics from subnet namespace ${ns}..."
    mkdir -p "$MGMT_CLUSTER_DIR/cnv/${ns}"
    oc get vms -n "${ns}" -o wide > "$MGMT_CLUSTER_DIR/cnv/${ns}/vms.txt" 2>&1 || true
    oc get vms -n "${ns}" -o yaml > "$MGMT_CLUSTER_DIR/cnv/${ns}/vms.yaml" 2>&1 || true
    oc get vmis -n "${ns}" -o wide > "$MGMT_CLUSTER_DIR/cnv/${ns}/vmis.txt" 2>&1 || true
    oc get datavolumes -n "${ns}" -o wide > "$MGMT_CLUSTER_DIR/cnv/${ns}/datavolumes.txt" 2>&1 || true
    oc get datavolumes -n "${ns}" -o yaml > "$MGMT_CLUSTER_DIR/cnv/${ns}/datavolumes.yaml" 2>&1 || true
    oc get pvc -n "${ns}" -o wide > "$MGMT_CLUSTER_DIR/cnv/${ns}/pvcs.txt" 2>&1 || true
    oc get events -n "${ns}" --sort-by=.lastTimestamp > "$MGMT_CLUSTER_DIR/cnv/${ns}/events.txt" 2>&1 || true
    oc get networkpolicies -n "${ns}" -o yaml > "$MGMT_CLUSTER_DIR/cnv/${ns}/networkpolicies.yaml" 2>&1 || true
    oc get pods -n "${ns}" -o wide > "$MGMT_CLUSTER_DIR/cnv/${ns}/pods.txt" 2>&1 || true
    collect_namespace_logs "$ns" "$MGMT_CLUSTER_DIR/cnv/${ns}"
done

echo "Collecting compute instance status..."
oc get computeinstances -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/computeinstances.txt" 2>&1 || true
oc get computeinstances -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/computeinstances.yaml" 2>&1 || true

echo "Collecting cluster order status..."
oc get clusterorders -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/clusterorders.txt" 2>&1 || true
oc get clusterorders -n "${E2E_NAMESPACE}" -o json 2>"$MGMT_CLUSTER_DIR/clusterorders-errors.txt" \
    | jq 'del(.items[]?.spec.templateParameters)' \
    > "$MGMT_CLUSTER_DIR/clusterorders.json" || true

collect_resource_status infraenvs.agent-install.openshift.io "$E2E_NAMESPACE" "$MGMT_CLUSTER_DIR"

while IFS= read -r ns; do
    echo "Gathering hosted cluster diagnostics from namespace ${ns}..."
    collect_namespace_logs "$ns" "$MGMT_CLUSTER_DIR/namespaces/$ns"
    for resource in hostedclusters.hypershift.openshift.io \
        hostedcontrolplanes.hypershift.openshift.io nodepools.hypershift.openshift.io; do
        collect_resource_status "$resource" "$ns" "$MGMT_CLUSTER_DIR/namespaces/$ns"
    done
done < <(jq -r '[.items[]?.status.clusterReference |
    select(.namespace and .hostedClusterName) |
    .namespace, (.namespace + "-" + .hostedClusterName)] | unique[]' \
    "$MGMT_CLUSTER_DIR/clusterorders.json" 2>> "$MGMT_CLUSTER_DIR/clusterorders-errors.txt")

echo "Collecting agent status..."
AGENT_NAMESPACE="${OSAC_AGENT_NAMESPACE:-${E2E_NAMESPACE}}"
if oc get namespace "${AGENT_NAMESPACE}" &>/dev/null; then
    oc get agents.agent-install.openshift.io -n "${AGENT_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/agents.txt" 2>&1 || true
    oc get agents.agent-install.openshift.io -n "${AGENT_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/agents.yaml" 2>&1 || true
else
    echo "  Agent namespace ${AGENT_NAMESPACE} not found, skipping agent collection"
fi

echo "Collecting networking status..."
oc get virtualnetworks -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/virtualnetworks.txt" 2>&1 || true
oc get virtualnetworks -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/virtualnetworks.yaml" 2>&1 || true
oc get subnets -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/subnets.txt" 2>&1 || true
oc get subnets -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/subnets.yaml" 2>&1 || true
oc get securitygroups -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/securitygroups.txt" 2>&1 || true
oc get clusteruserdefinednetwork -o yaml > "$MGMT_CLUSTER_DIR/clusteruserdefinednetwork.yaml" 2>&1 || true

echo "Collecting cert-manager status..."
oc get certificates -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/certificates.txt" 2>&1 || true
oc get certificates -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/certificates.yaml" 2>&1 || true
oc get routes -n "${E2E_NAMESPACE}" -o wide > "$MGMT_CLUSTER_DIR/routes.txt" 2>&1 || true
oc get routes -n keycloak -o wide > "$MGMT_CLUSTER_DIR/routes-keycloak.txt" 2>&1 || true

read -r -a extra_log_namespaces <<< "${OSAC_LOG_NAMESPACES:-}"
for ns in cert-manager openshift-machine-api osac-operators multicluster-engine hypershift osac-infra osac-deps "${extra_log_namespaces[@]}"; do
    if capture_with_timeout "namespace lookup ${ns}" 30s oc get namespace "${ns}" \
        >/dev/null 2>> "$MGMT_CLUSTER_DIR/namespace-discovery-errors.txt"; then
        echo "Gathering logs from namespace ${ns}..."
        collect_namespace_logs "$ns" "$MGMT_CLUSTER_DIR/namespaces/$ns"
    fi
done

echo "Collecting OLM operator status..."
mkdir -p "$MGMT_CLUSTER_DIR/olm"
oc get subscriptions -A -o yaml > "$MGMT_CLUSTER_DIR/olm/subscriptions.yaml" 2>&1 || true
oc get csv -A -o wide > "$MGMT_CLUSTER_DIR/olm/csv.txt" 2>&1 || true
oc get installplan -A -o wide > "$MGMT_CLUSTER_DIR/olm/installplans.txt" 2>&1 || true
oc get catalogsource -n openshift-marketplace -o yaml > "$MGMT_CLUSTER_DIR/olm/catalogsources.yaml" 2>&1 || true
oc get pods -n openshift-marketplace -o wide > "$MGMT_CLUSTER_DIR/olm/marketplace-pods.txt" 2>&1 || true

# Project the kubelet summary before writing anything to the artifact.
collect_node_disk_usage() {
    # Leave time for the rest of the gather even if several nodes are unreachable.
    local deadline=$((SECONDS + 20)) nodes node remaining summary
    if ! nodes=$(capture_with_timeout "disk stats node discovery" 6s oc --request-timeout=5s \
        get nodes -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null) \
        || [[ -z "$nodes" ]]; then
        printf '%s\n' '{"status":"node-discovery-unavailable"}'
        return
    fi

    while IFS= read -r node; do
        remaining=$((deadline - SECONDS))
        (( remaining > 6 )) && remaining=6
        # Kubernetes node names are DNS subdomains and need no JSON escaping.
        if (( remaining <= 0 )); then
            printf '{"node":"%s","status":"collection-budget-exhausted"}\n' "$node"
        elif summary=$(capture_with_timeout "node disk stats" "${remaining}s" \
            oc --request-timeout=5s get --raw "/api/v1/nodes/${node}/proxy/stats/summary" 2>/dev/null \
            | jq -cse --arg node "$node" '
                def fs_stats:
                    objects
                    | ({capacityBytes, usedBytes, availableBytes, inodes, inodesUsed, inodesFree}
                       | with_entries(.value |= (numbers // null))) + {time: (.time | strings // null)};
                select(length == 1) | .[0] | select(.node | objects) | {
                    node: $node,
                    nodefs: (.node.fs | fs_stats // null),
                    imagefs: (.node.runtime.imageFs | fs_stats // null),
                    containerfs: (.node.runtime.containerFs | fs_stats // null),
                    topPodsByEphemeralStorage: ((.pods | arrays | map({
                        namespace: (.podRef.namespace | strings // null),
                        name: (.podRef.name | strings // null),
                        usedBytes: ."ephemeral-storage".usedBytes
                    } | select(.usedBytes | numbers)) | sort_by(.usedBytes) | reverse | .[:10]) // null)
                }' 2>/dev/null); then
            printf '%s\n' "$summary"
        else
            printf '{"node":"%s","status":"unavailable"}\n' "$node"
        fi
    done <<< "$nodes"
}

echo "Collecting node resource usage..."
oc adm top node > "$MGMT_CLUSTER_DIR/node-resources.txt" 2>&1 || true
oc adm top pod -n "${E2E_NAMESPACE}" --sort-by=memory > "$MGMT_CLUSTER_DIR/pod-resources.txt" 2>&1 || true
oc get nodes -o wide > "$MGMT_CLUSTER_DIR/nodes.txt" 2>&1 || true
oc describe node > "$MGMT_CLUSTER_DIR/node-describe.txt" 2>&1 || true
collect_node_disk_usage > "$MGMT_CLUSTER_DIR/node-disk-usage.jsonl" || true

echo "Collecting cluster operator status..."
oc get co > "$MGMT_CLUSTER_DIR/clusteroperators.txt" 2>&1 || true
oc get csv -n openshift-cnv -o wide > "$MGMT_CLUSTER_DIR/cnv/csv.txt" 2>&1 || true

echo "Collecting software BOM..."
# Everything below is already gathered elsewhere in this script in raw form
# (mgmt-cluster/olm/csv.txt, mgmt-cluster/clusteroperators.txt, ...) -- this distills
# just the "what did this run actually test against" facts (OCP version,
# each Red Hat prerequisite operator's resolved CSV, and every workload
# image actually running in the namespaces that matter) into one small,
# structured file, so nobody has to go spelunking through the full
# diagnostic bundle -- or worse, hand-maintain a spreadsheet -- to answer
# that question for a given run.
collect_bom() {
    local ocp_version ocp_channel
    ocp_version=$(oc get clusterversion version -o jsonpath='{.status.desired.version}' 2>/dev/null || echo "")
    ocp_channel=$(oc get clusterversion version -o jsonpath='{.spec.channel}' 2>/dev/null || echo "")

    # component label -> "subscriptionName:namespace" for every OLM-managed
    # prerequisite OSAC itself installs (osac-installer/charts/osac-deps).
    # Not every flavor enables every one of these (e.g. LVMS/Kafka are
    # disabled by default) -- installedCSV/version come back null rather
    # than erroring when a subscription doesn't exist in this cluster.
    local -A olm_components=(
        ["OpenShift Virtualization (CNV/KubeVirt)"]="kubevirt-hyperconverged:openshift-cnv"
        ["Multicluster Engine (MCE)"]="multicluster-engine:multicluster-engine"
        ["Ansible Automation Platform (AAP)"]="dev-ansible-automation-platform:ansible-aap"
        ["cert-manager Operator"]="openshift-cert-manager-operator:cert-manager-operator"
        ["MetalLB Operator"]="metallb-operator:metallb-system"
        ["LVMS (LVM Storage)"]="lvms-operator:openshift-storage"
        ["Kafka / Strimzi (AMQ Streams)"]="amq-streams:osac-kafka"
    )

    local operator_entries=()
    local label sub_name sub_ns installed_csv configured_channel version entry
    for label in "${!olm_components[@]}"; do
        sub_name="${olm_components[$label]%%:*}"
        sub_ns="${olm_components[$label]##*:}"
        installed_csv=$(oc get subscription "${sub_name}" -n "${sub_ns}" \
            -o jsonpath='{.status.installedCSV}' 2>/dev/null || echo "")
        # Subscription.spec.channel is what we asked OLM to track, not
        # necessarily the channel the resolved installedCSV/version actually
        # shipped on (e.g. after a manual startingCSV pin, or mid channel
        # migration) -- name it accordingly so the two can't be confused.
        configured_channel=$(oc get subscription "${sub_name}" -n "${sub_ns}" \
            -o jsonpath='{.spec.channel}' 2>/dev/null || echo "")
        version=""
        if [[ -n "${installed_csv}" ]]; then
            version=$(oc get csv "${installed_csv}" -n "${sub_ns}" \
                -o jsonpath='{.spec.version}' 2>/dev/null || echo "")
        fi
        entry=$(jq -n \
            --arg component "${label}" --arg namespace "${sub_ns}" --arg subscription "${sub_name}" \
            --arg configuredChannel "${configured_channel}" --arg csv "${installed_csv}" --arg version "${version}" \
            'def blank_to_null: if length > 0 then . else null end;
            {
                component: $component,
                namespace: $namespace,
                subscription: $subscription,
                configuredChannel: ($configuredChannel | blank_to_null),
                installedCSV: ($csv | blank_to_null),
                version: ($version | blank_to_null)
            }')
        operator_entries+=("${entry}")
    done
    local operators_json
    operators_json=$(printf '%s\n' "${operator_entries[@]}" | jq -s '.')

    # Every deployment/statefulset's actual *running* image in the namespaces
    # that matter: OSAC's own components plus bundled Postgres (both live in
    # E2E_NAMESPACE), and standalone Keycloak (its own "keycloak" namespace).
    # Reports whatever is actually running rather than hand-listing every
    # component name, so this doesn't need updating when a new one is added.
    #
    # Reads status.containerStatuses on each matching Pod (not
    # spec.template.spec.containers on the Deployment/StatefulSet itself):
    # the template is only the *desired* image, which can be a floating tag
    # that hasn't finished resolving, or can legitimately differ pod-to-pod
    # mid-rollout -- containerStatuses.image/imageID is what that specific
    # pod actually pulled and is running. Pods are matched to their owning
    # workload via its own spec.selector.matchLabels rather than walking
    # ownerReferences (Deployment -> ReplicaSet -> Pod is a 2-hop chain;
    # StatefulSet -> Pod is 1-hop) -- the label selector is exactly what the
    # workload itself already uses to claim its pods, so it's the simpler,
    # equally-correct way to find them. Results are kept per-pod (not
    # deduped by container name) so a rollout in progress -- some pods on
    # the old image, some on the new -- is visible instead of collapsed
    # away.
    collect_namespace_workload_images() {
        local ns="$1"
        local ns_error
        if ! ns_error=$(oc get namespace "${ns}" 2>&1 >/dev/null); then
            if grep -qi "notfound" <<<"${ns_error}"; then
                echo "[]"
            else
                echo "::warning::collect_namespace_workload_images: could not check namespace '${ns}': ${ns_error//$'\n'/ }" >&2
                jq -cn --arg error "${ns_error}" '{error: $error}'
            fi
            return
        fi

        local workloads_raw
        workloads_raw=$(oc get deployments,statefulsets -n "${ns}" -o json 2>/dev/null) || workloads_raw='{"items":[]}'

        local entries=()
        local workload kind name selector pods_json entry
        while IFS= read -r workload; do
            [[ -z "${workload}" ]] && continue
            kind=$(jq -r '.kind' <<<"${workload}")
            name=$(jq -r '.metadata.name' <<<"${workload}")
            selector=$(jq -r '.spec.selector.matchLabels // {} | to_entries | map("\(.key)=\(.value)") | join(",")' <<<"${workload}")
            pods_json='{"items":[]}'
            if [[ -n "${selector}" ]]; then
                pods_json=$(oc get pods -n "${ns}" -l "${selector}" -o json 2>/dev/null) || pods_json='{"items":[]}'
            fi
            entry=$(jq -n --arg kind "${kind}" --arg name "${name}" --argjson pods "${pods_json}" \
                '{
                    kind: $kind,
                    name: $name,
                    pods: [$pods.items[]? | {
                        pod: .metadata.name,
                        containers: [.status.containerStatuses[]? | {name: .name, image: .image, imageID: .imageID}]
                    }]
                }')
            entries+=("${entry}")
        done < <(jq -c '.items[]?' <<<"${workloads_raw}")

        if [[ ${#entries[@]} -eq 0 ]]; then
            echo "[]"
        else
            printf '%s\n' "${entries[@]}" | jq -s '.'
        fi
    }
    local workloads_json
    workloads_json=$(jq -n \
        --argjson main "$(collect_namespace_workload_images "${E2E_NAMESPACE}")" \
        --argjson keycloak "$(collect_namespace_workload_images keycloak)" \
        --arg main_ns "${E2E_NAMESPACE}" \
        '{($main_ns): $main, "keycloak": $keycloak}')

    jq -n \
        --arg capturedAt "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
        --arg ocpVersion "${ocp_version}" --arg ocpChannel "${ocp_channel}" \
        --argjson operators "${operators_json}" \
        --argjson workloadImages "${workloads_json}" \
        'def blank_to_null: if length > 0 then . else null end;
        {
            capturedAt: $capturedAt,
            ocp: {version: ($ocpVersion | blank_to_null), channel: ($ocpChannel | blank_to_null)},
            operators: $operators,
            workloadImages: $workloadImages
        }' > "$MGMT_CLUSTER_DIR/bom.json"
}
collect_bom
echo "Software BOM written to $MGMT_CLUSTER_DIR/bom.json"

echo "Collecting OLM marketplace diagnostics..."
mkdir -p "$MGMT_CLUSTER_DIR/olm/marketplace"
timeout 30s oc get catalogsource -n openshift-marketplace -o wide > "$MGMT_CLUSTER_DIR/olm/marketplace/catalogsources.txt" 2>&1 || true
timeout 30s oc get catalogsource -n openshift-marketplace -o yaml > "$MGMT_CLUSTER_DIR/olm/marketplace/catalogsources.yaml" 2>&1 || true
timeout 30s oc get pods -n openshift-marketplace -o wide > "$MGMT_CLUSTER_DIR/olm/marketplace/pods.txt" 2>&1 || true
timeout 30s oc describe pods -n openshift-marketplace > "$MGMT_CLUSTER_DIR/olm/marketplace/pods-describe.txt" 2>&1 || true
timeout 30s oc get events -n openshift-marketplace --sort-by=.lastTimestamp > "$MGMT_CLUSTER_DIR/olm/marketplace/events.txt" 2>&1 || true
timeout 30s oc get subscriptions -A -o wide > "$MGMT_CLUSTER_DIR/olm/marketplace/subscriptions.txt" 2>&1 || true
timeout 30s oc get installplans -A -o wide > "$MGMT_CLUSTER_DIR/olm/marketplace/installplans.txt" 2>&1 || true
MARKETPLACE_PODS=$(timeout 30s oc get pods -n openshift-marketplace -o jsonpath='{.items[*].metadata.name}' 2>"$MGMT_CLUSTER_DIR/olm/marketplace/pod-discovery-errors.txt") || true
for pod in ${MARKETPLACE_PODS}; do
    { timeout 60s oc logs "${pod}" -n openshift-marketplace --all-containers --tail=200 > "$MGMT_CLUSTER_DIR/olm/marketplace/pod-${pod}.log" 2>&1 || true; } &
done
wait

echo "Collecting storage diagnostics..."
mkdir -p "$STORAGE_DIR"
oc get pods -n openshift-storage -o wide > "$STORAGE_DIR/pods.txt" 2>&1 || true
oc get events -n openshift-storage --sort-by=.lastTimestamp > "$STORAGE_DIR/events.txt" 2>&1 || true
oc get lvmcluster -n openshift-storage -o yaml > "$STORAGE_DIR/lvmcluster.yaml" 2>&1 || true
oc get lvmvolumegroups -n openshift-storage -o yaml > "$STORAGE_DIR/lvmvolumegroups.yaml" 2>&1 || true
oc get sc -o wide > "$STORAGE_DIR/storageclasses.txt" 2>&1 || true
oc get pv -o wide > "$STORAGE_DIR/pvs.txt" 2>&1 || true
oc get pvc -A -o wide > "$STORAGE_DIR/pvcs-all.txt" 2>&1 || true
oc get volumeattachments -o wide > "$STORAGE_DIR/volumeattachments.txt" 2>&1 || true
for pod in $(oc get pods -n openshift-storage -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
    oc logs "${pod}" -n openshift-storage > "$STORAGE_DIR/pod-${pod}.log" 2>&1 || true
done

# ── VAST storage endpoint (OSAC-8073) ─────────────────────────────────────────
# Only present on a lab that deployed the storage endpoint, and the appliance runs as a
# libvirt domain on this host, so the cluster side and the host side are both collected.
# Nothing here reads a Secret: the tenant config Secrets are listed by name only, and the
# IG ConfigMap holds settings (VAST_*, POD_*) rather than credentials.
if oc get namespace vast-csi-system >/dev/null 2>&1 || capture_with_timeout "virsh discovery" 3s virsh list --all --name 2>/dev/null | grep -qi vast; then
    echo "Collecting VAST storage endpoint diagnostics..."
    VAST_DIR="$MGMT_CLUSTER_DIR/storage/vast"
    mkdir -p "$VAST_DIR"

    # The two controllers and two node agents, plus the CSI operator: a provisioning or
    # attach failure (VIP pool resolution, VMS TLS) shows up only in their logs.
    if oc get namespace vast-csi-system >/dev/null 2>&1; then
        capture_with_timeout "vast-csi-system pods" 30s oc get pods -n vast-csi-system -o wide > "$VAST_DIR/csi-pods.txt" 2>&1 || true
        capture_with_timeout "vast-csi-system pod descriptions" 30s oc describe pods -n vast-csi-system > "$VAST_DIR/csi-pods-describe.txt" 2>&1 || true
        for pod in $(oc get pods -n vast-csi-system -o jsonpath='{.items[*].metadata.name}' 2>/dev/null); do
            capture_with_timeout "vast pod ${pod} log" 30s oc logs "${pod}" -n vast-csi-system > "$VAST_DIR/pod-${pod}.log" 2>&1 || true
            capture_with_timeout "vast pod ${pod} previous log" 30s oc logs "${pod}" -n vast-csi-system --previous > "$VAST_DIR/pod-${pod}.previous.log" 2>&1 || true
        done
    fi

    # Registration state: which drivers exist, what the tenants were granted, and the
    # StorageClass parameters (they name the per-tenant CSI Secrets, not their contents).
    capture_with_timeout "csidrivers" 30s oc get csidrivers -o yaml > "$VAST_DIR/csidrivers.yaml" 2>&1 || true
    capture_with_timeout "tenants" 30s oc get tenants -A -o yaml > "$VAST_DIR/tenants.yaml" 2>&1 || true
    capture_with_timeout "storageclasses" 30s oc get sc -o yaml > "$VAST_DIR/storageclasses.yaml" 2>&1 || true
    capture_with_timeout "volumesnapshotclasses" 30s oc get volumesnapshotclasses -o yaml > "$VAST_DIR/volumesnapshotclasses.yaml" 2>&1 || true
    capture_with_timeout "volumeattachments" 30s oc get volumeattachments -o wide > "$VAST_DIR/volumeattachments.txt" 2>&1 || true
    oc get pvc -A -o wide > "$VAST_DIR/pvcs-all.txt" 2>&1 || true

    # The AAP install lock: a storage job whose Lease was rejected (empty ownerReferences,
    # POD_NAME/POD_UID missing) retries for ~40 minutes and leaves no other trace.
    capture_with_timeout "aap leases" 30s oc get leases -n "${E2E_NAMESPACE}" -o yaml > "$VAST_DIR/aap-leases.yaml" 2>&1 || true

    # The instance group's inputs decide TLS validation, the VIP pool supernet and the
    # POD_* variables, and are what a lab patch changes.
    capture_with_timeout "storage IG config" 30s oc get configmap storage-operations-ig -n "${E2E_NAMESPACE}" -o yaml > "$VAST_DIR/storage-ig-configmap.yaml" 2>&1 || true
    oc get secret -n "${E2E_NAMESPACE}" -o custom-columns='NAME:.metadata.name,LABELS:.metadata.labels' 2>/dev/null \
        | grep -E "vast-(tenant|csi)-" > "$VAST_DIR/storage-secrets-index.txt" 2>&1 || true

    # Host side: the appliance domain, its disks, and the golden image it was cloned from.
    if command -v virsh >/dev/null 2>&1; then
        for domain in $(capture_with_timeout "virsh list" 3s virsh list --all --name 2>/dev/null | grep -i vast); do
            capture_with_timeout "virsh dominfo ${domain}" 5s virsh dominfo "${domain}" > "$VAST_DIR/domain-${domain}-info.txt" 2>&1 || true
            capture_with_timeout "virsh dumpxml ${domain}" 5s virsh dumpxml "${domain}" > "$VAST_DIR/domain-${domain}.xml" 2>&1 || true
            capture_with_timeout "virsh domblklist ${domain}" 5s virsh domblklist "${domain}" --details > "$VAST_DIR/domain-${domain}-disks.txt" 2>&1 || true
            capture_with_timeout "virsh dommemstat ${domain}" 5s virsh dommemstat "${domain}" > "$VAST_DIR/domain-${domain}-memory.txt" 2>&1 || true
            for target in $(capture_with_timeout "virsh domblklist ${domain}" 5s virsh domblklist "${domain}" 2>/dev/null | awk 'NR>2 {print $1}'); do
                capture_with_timeout "virsh domblkinfo ${domain} ${target}" 5s virsh domblkinfo "${domain}" "${target}" > "$VAST_DIR/domain-${domain}-${target}-blk.txt" 2>&1 || true
            done
        done
    fi
    ls -la /var/lib/libvirt/images/vast/ > "$VAST_DIR/golden-files.txt" 2>&1 || true
    # The host firewall decides whether tenant and node traffic reaches the
    # appliance, and deploy-storage edits it during the run; a capture taken after
    # a failure needs the rules as they stood, not as the role meant them.
    capture_with_timeout "firewalld zones" 10s firewall-cmd --list-all > "$VAST_DIR/host-firewall-zones.txt" 2>&1 || true
    capture_with_timeout "firewalld direct rules" 10s firewall-cmd --direct --get-all-rules > "$VAST_DIR/host-firewall-direct.txt" 2>&1 || true
    capture_with_timeout "nft ruleset" 15s sudo nft list ruleset > "$VAST_DIR/host-nft-ruleset.txt" 2>&1 || true

    # The appliance itself: a deploy that never reaches READY leaves its reason only
    # on the box (a failed platform install, a stuck DB copy, NO_NFS_EXPORT). SSH
    # needs the key the deploy used, which _storage-env records in .env.infra; its
    # VMS API needs credentials, so the journal is what this captures -- the deploy
    # logs already report the degraded_reason it waited on.
    ENV_INFRA="${GITHUB_WORKSPACE:-.}/infra/netris/.env.infra"
    if [ -f "${ENV_INFRA}" ]; then
        set -a
        # shellcheck disable=SC1090
        . "${ENV_INFRA}" 2>/dev/null || true
        set +a
    fi
    # .env.infra is written after a successful deploy-storage, so a run that
    # *failed* to deploy the appliance -- the case worth collecting -- has none.
    # Fall back to the backend Makefile's defaults (LAB_VAST_MGMT_IP /
    # LAB_VAST_SSH_IDENTITY), which is what the playbooks used anyway.
    : "${OSAC_STORAGE_SSH_HOST:=centos@192.168.16.60}"
    : "${OSAC_STORAGE_SSH_IDENTITY:=/root/.ssh/lab-vast}"
    if [[ -n "${OSAC_STORAGE_SSH_HOST:-}" && -n "${OSAC_STORAGE_SSH_IDENTITY:-}" && -r "${OSAC_STORAGE_SSH_IDENTITY}" ]]; then
        VAST_SSH=(ssh -i "${OSAC_STORAGE_SSH_IDENTITY}" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=10)
        capture_with_timeout "appliance journal" 60s "${VAST_SSH[@]}" "${OSAC_STORAGE_SSH_HOST}" \
            'sudo journalctl --no-pager -n 600 2>&1' > "$VAST_DIR/appliance-journal.txt" 2>&1 || true
        capture_with_timeout "appliance log inventory" 30s "${VAST_SSH[@]}" "${OSAC_STORAGE_SSH_HOST}" \
            'ls -la /var/log 2>&1; echo; sudo bash -c "ls -la /var/log/vms /var/log/vast* /vast/log 2>&1"' \
            > "$VAST_DIR/appliance-log-inventory.txt" 2>&1 || true
        # Why the VMS never left NO_NFS_EXPORT: the journal tail above is two
        # minutes of nvme_cli noise. Its own state, the cluster create log, its
        # containers, the NFS side, and VAST's logs filtered to the export. The
        # remote login shell is zsh, whose unmatched globs abort the command, so
        # this runs as one bash script.
        capture_with_timeout "appliance diagnostics" 120s "${VAST_SSH[@]}" "${OSAC_STORAGE_SSH_HOST}" 'sudo bash -s' \
            > "$VAST_DIR/appliance-diagnostics.txt" 2>&1 <<'APPLIANCE' || true
section() { echo; echo "=== $*"; }
section uptime and top CPU
uptime; top -bn1 -o %CPU | head -25
section disks
df -h; mount | grep -Ei 'nfs|vast' | head -40
section VMS state
# The VMS API listens on the management address, not on localhost.
mgmt=$(ip -4 -o addr show eth0 | awk '{print $4}' | cut -d/ -f1)
curl -sk -m 20 -u admin:123456 "https://${mgmt}/api/latest/vms/" \
  | python3 -c 'import json,sys; [print({k: v.get(k) for k in ("state","degraded_reason","build","mgmt_vip","ip","sw_version")}) for v in json.load(sys.stdin)]' 2>&1
curl -sk -m 20 -u admin:123456 "https://${mgmt}/api/latest/clusters/" \
  | python3 -c 'import json,sys; [print({k: v.get(k) for k in ("name","state","sw_version","leader_cnode","mgmt_vip")}) for v in json.load(sys.stdin)]' 2>&1
section cluster create log
tail -n 200 /home/centos/vast-cluster-create.log 2>&1
section containers
docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Image}}' 2>&1 | head -60
for c in $(docker ps -a --format '{{.Names}}' 2>/dev/null | grep -i vms); do
  section "docker logs ${c} (NFS/export/error, last 300)"
  docker logs --tail 20000 "${c}" 2>&1 | grep -aiE 'nfs|export|mount|degraded|error|traceback' | tail -n 300
done
section NFS exports
timeout -k 2 10 exportfs -v 2>&1 | head -40; timeout -k 2 10 showmount -e localhost 2>&1 | head -40
section VAST log files
find /vast /var/log /opt /home -xdev -maxdepth 6 -type f -name '*.log' -mmin -360 -size +0 2>/dev/null \
  | grep -iE 'vast|vms|cnode|dnode|mcvms' | head -60
for f in $(find /vast /var/log /opt /home -xdev -maxdepth 6 -type f -name '*vms*.log' -mmin -360 2>/dev/null | head -8); do
  section "${f} (NFS/export/error, last 200)"
  grep -aiE 'nfs|export|mount|degraded|error|traceback' "${f}" | tail -n 200
done
section messages NFS/export
grep -aiE 'nfs|export|mount' /var/log/messages 2>/dev/null | tail -n 200
section failed logins by source and user
grep -aE 'Failed password|Invalid user|authentication failure' /var/log/secure 2>/dev/null \
  | grep -oE '(for (invalid user )?[^ ]+ from [0-9.]+)|(user=[^ ]+)|(rhost=[^ ]*)' | sort | uniq -c | sort -rn | head -20
grep -aE 'Failed password|Invalid user' /var/log/secure 2>/dev/null | head -3
grep -aE 'Failed password|Invalid user' /var/log/secure 2>/dev/null | tail -3
section journal warnings since boot
journalctl --no-pager -b -p warning -n 3000 2>&1 | grep -v nvme_cli | tail -n 300
APPLIANCE
    fi
    cat /var/lib/libvirt/images/vast/*.meta > "$VAST_DIR/golden-meta.txt" 2>&1 || true
    du -sh /var/lib/libvirt/images/vast 2>/dev/null > "$VAST_DIR/vast-dir-size.txt" || true
fi

echo "Collecting MachineConfig diagnostics..."
mkdir -p "$MGMT_CLUSTER_DIR/mco"
oc get mcp -o wide > "$MGMT_CLUSTER_DIR/mco/mcp.txt" 2>&1 || true
oc get mc --sort-by=.metadata.creationTimestamp > "$MGMT_CLUSTER_DIR/mco/mc.txt" 2>&1 || true
oc get secret pull-secret -n openshift-config -o jsonpath='{.data.\.dockerconfigjson}' \
    | base64 -d | jq -r '.auths | keys[]' > "$MGMT_CLUSTER_DIR/mco/pull-secret-registries.txt" 2>&1 || true

echo "Collecting service account and secret state..."
oc get sa -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/serviceaccounts.yaml" 2>&1 || true
oc get secrets -n "${E2E_NAMESPACE}" -o custom-columns='NAME:.metadata.name,TYPE:.type' > "$MGMT_CLUSTER_DIR/secrets-types.txt" 2>&1 || true

echo "Collecting AAP operator status..."
oc get ansibleautomationplatform -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/aap-status.yaml" 2>&1 || true
oc get automationcontroller -n "${E2E_NAMESPACE}" -o yaml > "$MGMT_CLUSTER_DIR/automationcontroller-status.yaml" 2>&1 || true

echo "Collecting AAP job stdout..."
mkdir -p "$MGMT_CLUSTER_DIR/aap-jobs"
AAP_ROUTE=$(oc get route osac-aap -n "${E2E_NAMESPACE}" -o jsonpath='{.spec.host}' 2>/dev/null) || true
AAP_ADMIN_PW=$(oc get secret osac-aap-controller-admin-password -n "${E2E_NAMESPACE}" \
    -o jsonpath='{.data.password}' 2>/dev/null | base64 -d) || true
if [[ -n "${AAP_ADMIN_PW}" && -n "${GITHUB_ACTIONS:-}" ]]; then
    echo "::add-mask::${AAP_ADMIN_PW}"
fi
if [[ -n "${AAP_ROUTE}" && -n "${AAP_ADMIN_PW}" ]]; then
    AAP_AUTH=(-sSk --connect-timeout 10 --max-time 30 -u "admin:${AAP_ADMIN_PW}")
    MAX_PAGES=5
    page=1
    while [[ ${page} -le ${MAX_PAGES} ]]; do
        page_file="$MGMT_CLUSTER_DIR/aap-jobs/jobs-page-${page}.json"
        curl "${AAP_AUTH[@]}" \
            "https://${AAP_ROUTE}/api/controller/v2/jobs/?page=${page}&page_size=50&order_by=id" \
            > "${page_file}" 2>&1 || break
        jq -e '.results' "${page_file}" &>/dev/null || break
        for job_id in $(jq -r '.results[]?.id // empty' "${page_file}"); do
            status=$(jq -r ".results[] | select(.id == ${job_id}) | .status // \"unknown\"" "${page_file}")
            name=$(jq -r ".results[] | select(.id == ${job_id}) | .name // \"unknown\"" "${page_file}" \
                | tr -c 'A-Za-z0-9._-' '_' | head -c 100)
            curl "${AAP_AUTH[@]}" \
                "https://${AAP_ROUTE}/api/controller/v2/jobs/${job_id}/stdout/?format=txt" \
                > "$MGMT_CLUSTER_DIR/aap-jobs/job-${job_id}-${status}-${name}.txt" 2>&1 &
        done
        next=$(jq -r '.next // empty' "${page_file}")
        [[ -z "${next}" || "${next}" == "null" ]] && break
        page=$((page + 1))
    done
    wait
    echo "  Captured stdout for $(find "$MGMT_CLUSTER_DIR/aap-jobs" -name "job-*.txt" | wc -l) AAP jobs"
    curl "${AAP_AUTH[@]}" \
        "https://${AAP_ROUTE}/api/controller/v2/project_updates/?page_size=50&order_by=id" \
        > "$MGMT_CLUSTER_DIR/aap-jobs/project-updates.json" 2>&1 || true
    if ! jq -e '.results | type == "array"' "$MGMT_CLUSTER_DIR/aap-jobs/project-updates.json" &>/dev/null; then
        echo "  Skipping AAP project updates: invalid response"
    else
    for pu_id in $(jq -r '.results[]?.id // empty' "$MGMT_CLUSTER_DIR/aap-jobs/project-updates.json"); do
        status=$(jq -r ".results[] | select(.id == ${pu_id}) | .status // \"unknown\"" \
            "$MGMT_CLUSTER_DIR/aap-jobs/project-updates.json")
        curl "${AAP_AUTH[@]}" \
            "https://${AAP_ROUTE}/api/controller/v2/project_updates/${pu_id}/stdout/?format=txt" \
            > "$MGMT_CLUSTER_DIR/aap-jobs/project-update-${pu_id}-${status}.txt" 2>&1 &
        # A failed update blocks every job launch until the next one succeeds ("Missing a
        # revision to run due to failed project update"). Its stdout can end cleanly and the
        # list omits result_traceback, which only the detail record carries.
        if [[ "${status}" == "error" || "${status}" == "failed" ]]; then
            (
                tb_file="$MGMT_CLUSTER_DIR/aap-jobs/project-update-${pu_id}-${status}-traceback.json"
                if detail=$(curl -f "${AAP_AUTH[@]}" "https://${AAP_ROUTE}/api/controller/v2/project_updates/${pu_id}/" 2>&1) \
                    && jq -e --argjson id "${pu_id}" '.id == $id' <<<"${detail}" &>/dev/null; then
                    jq '{id, status, launch_type, created, finished, execution_node, job_explanation, result_traceback}' \
                        <<<"${detail}" > "${tb_file}"
                else
                    echo "Fetching project update ${pu_id} detail failed: $(head -c 500 <<<"${detail}")" > "${tb_file%.json}.error.txt"
                fi
            ) &
        fi
    done
    wait
    fi
    echo "  Captured $(find "$MGMT_CLUSTER_DIR/aap-jobs" -name "project-update-*.txt" | wc -l) AAP project updates"
else
    echo "  AAP route or admin password not found, skipping job stdout capture"
fi

# Raw virtual-BMH inventory (see setup-virtual-bmh.sh). jq redacts the
# BMC passwords at copy time, so raw values never enter the artifact
# directory; the bmc_password sed sweep below is defense in depth.
if [[ -n "${INVENTORY_FILE:-}" && -f "${INVENTORY_FILE}" ]]; then
    INVENTORY_BASENAME="$(basename "${INVENTORY_FILE}")"
    INVENTORY_DEST="${ARTIFACT_DIR}/${INVENTORY_BASENAME}"
    # An inventory already inside the artifact directory is redacted in
    # place: a plain redirect would truncate it before jq reads it.
    if [[ "$(realpath -m "${INVENTORY_DEST}")" == "$(realpath -m "${INVENTORY_FILE}")" ]]; then
        INVENTORY_TMP="$(mktemp)"
        if jq '(.hosts[]? | select(has("bmc_password")) | .bmc_password) |= "REDACTED"' \
            "${INVENTORY_FILE}" > "${INVENTORY_TMP}"; then
            mv "${INVENTORY_TMP}" "${INVENTORY_FILE}"
            echo "Redacted the virtual BMH inventory in place: ${INVENTORY_FILE}"
        else
            rm -f "${INVENTORY_TMP}"
            echo "::warning::could not redact ${INVENTORY_FILE}" >&2
        fi
    elif jq '(.hosts[]? | select(has("bmc_password")) | .bmc_password) |= "REDACTED"' \
        "${INVENTORY_FILE}" > "${INVENTORY_DEST}"; then
        echo "Collected virtual BMH inventory (bmc_password redacted): ${INVENTORY_FILE}"
    else
        echo "::warning::could not redact ${INVENTORY_FILE}; not collecting it" >&2
        rm -f "${INVENTORY_DEST}"
    fi
else
    echo "No virtual BMH inventory (INVENTORY_FILE not set or missing), skipping"
fi

if [[ -n "${JUNIT_PATH}" && -f "${JUNIT_PATH}" ]]; then
    cp "${JUNIT_PATH}" "${ARTIFACT_DIR}/junit.xml"
    for extra in "$(dirname "${JUNIT_PATH}")"/junit-*.xml; do
        [[ -f "${extra}" ]] && cp "${extra}" "${ARTIFACT_DIR}/"
    done
fi

if [[ -n "${JUNIT_PATH}" ]]; then
    E2E_LOGS=("$(dirname "${JUNIT_PATH}")"/e2e*.log)
    if [[ -e "${E2E_LOGS[0]}" ]]; then
        sort -m -t' ' -k1,1 "${E2E_LOGS[@]}" > "${ARTIFACT_DIR}/e2e.log"
    fi
fi

# E2E suite output: the merged log, results-*.jsonl and failures/. A killed
# session writes no JUnit file, so this does not depend on JUNIT_PATH. Every
# step is best effort: a missing directory or a failed copy must not fail the
# collection, which is all-or-nothing.
if [[ -d "${E2E_OUTPUT_DIR}" ]]; then
    echo "Collecting E2E output from ${E2E_OUTPUT_DIR}..."
    mkdir -p "${ARTIFACT_DIR}/e2e" || true
    E2E_PARTS=("${E2E_OUTPUT_DIR}"/e2e*.log)
    # The JUnit block above already merged the logs of its own directory to e2e.log.
    junit_dir=""
    [[ -n "${JUNIT_PATH}" ]] && junit_dir="$(cd "$(dirname "${JUNIT_PATH}")" 2>/dev/null && pwd -P)"
    if [[ -e "${E2E_PARTS[0]}" ]] \
        && ! [[ -f "${ARTIFACT_DIR}/e2e.log" && "${junit_dir}" == "$(cd "${E2E_OUTPUT_DIR}" && pwd -P)" ]]; then
        sort -m -t' ' -k1,1 "${E2E_PARTS[@]}" > "${ARTIFACT_DIR}/e2e/e2e.log" 2>/dev/null || true
    fi
    for results in "${E2E_OUTPUT_DIR}"/results-*.jsonl; do
        [[ -f "${results}" ]] && { cp "${results}" "${ARTIFACT_DIR}/e2e/" || true; }
    done
    for snapshots in failures snapshots; do
        if [[ -d "${E2E_OUTPUT_DIR}/${snapshots}" ]]; then
            # The reporter creates private directories; copied files must be readable for redaction.
            cp -r --no-preserve=mode,ownership "${E2E_OUTPUT_DIR}/${snapshots}" "${ARTIFACT_DIR}/e2e/" || true
            chmod -R u+rwX "${ARTIFACT_DIR}/e2e" 2>/dev/null || true
        fi
    done
fi

# ── Redact ───────────────────────────────────────────────────────────

echo "Redacting sensitive data..."

# AAP RESOURCE_SERVER SECRET_KEY in YAML, logs, and escaped JSON annotations
find "${ARTIFACT_DIR}" -type f \( -name "*.yaml" -o -name "*.log" -o -name "*.txt" -o -name "*.json" -o -name "*.jsonl" \) -print0 \
    | xargs -0 sed -i -E \
        -e 's/(SECRET_KEY[":\\]+\s*["\\]*)[A-Za-z0-9_-]{40,}/\1REDACTED/g' \
        -e 's/(SECRET_KEY[^A-Za-z0-9]*value[^A-Za-z0-9]*)[A-Za-z0-9_-]{40,}/\1REDACTED/g' \
        -e 's/("value":\s*")[A-Za-z0-9_-]{40,}/\1REDACTED/g' \
    || true

# JWT tokens in pod descriptions, logs, and AAP job stdout
find "${ARTIFACT_DIR}" \( -name "pods-describe.txt" -o -name "*.log" -o -name "*.txt" \) -print0 \
    | xargs -0 sed -i -E 's/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+/REDACTED_JWT/g' || true

# Router access logs record the request path, query string included. A
# credential passed as a query parameter is not in the JSON shapes below, so
# keep the parameter name and drop its value.
find "${ARTIFACT_DIR}" -name "router-access.log" -print0 \
    | xargs -0 -r sed -i -E 's/([?&](access_token|id_token|refresh_token|token|code|password|passwd|secret|client_secret|api_?key|auth|authorization|signature|sig|x-amz-signature)=)[^&[:space:]"]+/\1REDACTED/gI' || true

# Base64-encoded database passwords and API tokens (operator logs, AAP job stdout)
# [^"]+ (not [A-Za-z0-9+/=]) so passwords with punctuation (@/%/#) are covered too.
# find -exec succeeds on zero matches (unlike xargs); fail closed on sed errors.
# bmc_password: defense in depth on top of the jq redaction at collection.
find "${ARTIFACT_DIR}" -type f \( -name "*.log" -o -name "*.txt" -o -name "*.json" -o -name "*.jsonl" \) \
    -exec sed -i -E \
        -e 's/"password":\s*"[^"]+"/"password": "REDACTED"/g' \
        -e 's/"bmc_password":\s*"[^"]+"/"bmc_password": "REDACTED"/g' \
        -e 's/"token":\s*"[^"]+"/"token": "REDACTED"/g' \
        {} + || {
    echo "ERROR: password/token redaction failed" >&2
    exit 1
}

# Fulfillment: break-glass credentials in controller and grpc-server logs
# (plaintext JSON form). Broader than pod-fulfillment-* so describe/event
# dumps that copy the same payload are covered too.
find "${ARTIFACT_DIR}" -type f \( -name "*.log" -o -name "*.txt" -o -name "*.json" -o -name "*.jsonl" \) \
    -exec sed -i -E 's/"break_glass_credentials"\s*:\s*\{[^}]+\}/"break_glass_credentials":{"password":"REDACTED","username":"REDACTED"}/g' {} + || {
    echo "ERROR: break-glass plaintext redaction failed" >&2
    exit 1
}

# Fulfillment: break-glass credentials base64-encoded inside SQL DEBUG
# parameters (e.g. tenants.data). The plaintext JSON redaction above never
# sees these; the JWT redaction only matches three-segment eyJ.a.b tokens;
# and the large-blob sweep below only kicks in at 500+ chars.
#
# Decode-based (not a base64-substring of the key name): embedding
# "break_glass_credentials" at an arbitrary byte offset does not guarantee
# a stable base64 substring, so we decode each quoted candidate and look
# for the key in the plaintext. Without this, the failure-summary grep
# (-C3 around "error") reprints those SQL lines into the GitHub Actions
# job log (OSAC-1684).
redact_break_glass_b64() {
    # Paths as args: rewrite files in place. No args: stdin -> stdout.
    python3 /dev/fd/3 "$@" 3<<'PY'
import base64
import re
import sys
from pathlib import Path

B64_RE = re.compile(rb'"([A-Za-z0-9+/_-]{32,}={0,2})"')
NEEDLE = b"break_glass_credentials"
PLACEHOLDER = b'"REDACTED_BREAK_GLASS_B64"'


def try_decode(raw):
    s = raw.rstrip(b"=")
    pad = b"=" * (-len(s) % 4)
    candidate = s + pad
    for dec in (
        lambda v: base64.b64decode(v, validate=True),
        lambda v: base64.b64decode(v, altchars=b"-_", validate=True),
    ):
        try:
            return dec(candidate)
        except Exception:
            continue
    return None


def scrub(data):
    def repl(match):
        decoded = try_decode(match.group(1))
        if decoded is not None and NEEDLE in decoded:
            return PLACEHOLDER
        return match.group(0)

    return B64_RE.sub(repl, data)


paths = sys.argv[1:]
if not paths:
    sys.stdout.buffer.write(scrub(sys.stdin.buffer.read()))
else:
    errors = []
    for path in paths:
        p = Path(path)
        try:
            original = p.read_bytes()
        except OSError as exc:
            print(f"ERROR: cannot read {p}: {exc}", file=sys.stderr)
            errors.append(str(p))
            continue
        updated = scrub(original)
        if updated != original:
            try:
                p.write_bytes(updated)
            except OSError as exc:
                print(f"ERROR: cannot write {p}: {exc}", file=sys.stderr)
                errors.append(str(p))
    if errors:
        sys.exit(1)
PY
}

if ! command -v python3 &>/dev/null; then
    echo "ERROR: python3 is required to redact base64-encoded break-glass credentials" >&2
    exit 1
fi
readarray -d '' b64_files < <(find "${ARTIFACT_DIR}" -type f \( -name "*.log" -o -name "*.txt" -o -name "*.json" -o -name "*.jsonl" \) -print0)
if [[ ${#b64_files[@]} -gt 0 ]]; then
    redact_break_glass_b64 "${b64_files[@]}" || exit 1
fi

# Broad sweep: .dockerconfigjson base64 blobs
find "${ARTIFACT_DIR}" -type f \( -name "*.yaml" -o -name "*.json" -o -name "*.jsonl" \) -print0 \
    | xargs -0 sed -i -E 's/(\.dockerconfigjson:\s*)[A-Za-z0-9+/=]{50,}/\1REDACTED/g' || true

# Broad sweep: curl -u "admin:password" patterns
find "${ARTIFACT_DIR}" -type f \( -name "*.log" -o -name "*.txt" \) -print0 \
    | xargs -0 sed -i -E 's/-u "admin:[^"]*"/-u "admin:REDACTED"/g' || true

# Env var passwords in pod/deploy descriptions (e.g. KEYCLOAK_ADMIN_PASSWORD: admin)
# Skips K8s-masked values that start with '<set to'. install-hook evidence
# writes pod-*-describe.txt and deploy-*.txt (OSAC-9028/9030/9031); they must
# get the same pass the older pods-describe.txt files get.
find "${ARTIFACT_DIR}" \( -name "pods-describe.txt" -o -name "pod-*-describe.txt" -o -name "deploy-*.txt" \) -print0 \
    | xargs -0 sed -i -E 's/(_PASSWORD[A-Z_]*:\s+)([^< \t]\S*)/\1REDACTED/g' || true

# Large base64 blobs in log files (may contain kubeconfigs, certs, serialized secrets)
find "${ARTIFACT_DIR}" -type f -name "*.log" -print0 \
    | xargs -0 sed -i -E 's/"[A-Za-z0-9+/]{500,}[A-Za-z0-9+/=]*"/"REDACTED_BLOB"/g' || true

# Clean up empty files from failed log captures
find "${ARTIFACT_DIR}" -type f -empty -delete || true

# ── Failure Summary ─────────────────────────────────────────────────
# Built only after redaction above. Written to the artifact for offline
# debugging; a short pointer (not the full -C3 dump) goes to the job log
# so a future redaction gap can't re-introduce secrets into GitHub Actions
# console output the way OSAC-1684's scanner caught.

FAILURE_SUMMARY="${ARTIFACT_DIR}/failure-summary.txt"
{
echo "=== Failure Summary (error/panic/fatal/failed/unreachable) ==="
found=0
total_lines=0
MAX_SUMMARY_LINES=1000
while IFS= read -r -d '' f; do
    remaining=$((MAX_SUMMARY_LINES - total_lines))
    [[ ${remaining} -le 0 ]] && break
    matches=$(grep -inE --color=never -B1 -A3 \
        '\b(errors?|panick?|fatal|fail(ed|ure)?|unreachable)\b' "$f" 2>/dev/null \
        | grep -ivE '\b(fail(ed|ure)?|unreachable)=0\b') || continue
    printf '%s\n' "$matches" | grep -qE '^[0-9]+:' || continue
    echo ""
    echo "--- ${f#"${ARTIFACT_DIR}"/} ---"
    printf '%s\n' "$matches" | head -n "${remaining}"
    match_lines=$(printf '%s\n' "$matches" | wc -l)
    total_lines=$((total_lines + (match_lines < remaining ? match_lines : remaining)))
    found=$((found + 1))
done < <(find "${ARTIFACT_DIR}" -type f \( -name '*.log' -o -name '*.txt' \) \
    ! -name 'failure-summary.txt' -print0 | sort -z)
if [[ ${total_lines} -ge ${MAX_SUMMARY_LINES} ]]; then
    echo ""
    echo "... truncated at ${MAX_SUMMARY_LINES} lines — see artifacts for full logs"
fi
if [[ ${found} -eq 0 ]]; then
    echo "No error/panic/fatal/failed/unreachable patterns found in collected artifacts."
fi
echo "=== End Failure Summary ==="
} > "${FAILURE_SUMMARY}"
# Defense in depth: scrub any base64-encoded break-glass credentials
# BEFORE anything from this file is echoed to the job console.
redact_break_glass_b64 "${FAILURE_SUMMARY}" || exit 1
echo "Failure summary written to ${FAILURE_SUMMARY} (${found} pattern group(s) found)"

FILE_COUNT=$(find "${ARTIFACT_DIR}" -type f | wc -l)
TOTAL_SIZE=$(du -sh "${ARTIFACT_DIR}" | cut -f1)
echo "Done. ${FILE_COUNT} files (${TOTAL_SIZE}) in ${ARTIFACT_DIR}"
