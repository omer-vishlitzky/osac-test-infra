#!/usr/bin/env bash
# vcluster-run-bmhs.sh -- provision (or remove) one OSAC E2E run's virtual
# bare-metal hosts on the shared outer cluster and this machine.
#
# The b and c suites need BareMetalHosts: the BMaaS tests order
# BareMetalInstances against them, and the CaaS tests get their
# bare-metal workers from them. On a shared outer cluster every run owns
# its own group, and every object is named after the run:
#
#   namespace   <run>-hosts (labelled osac.openshift.io/instance=<run>)
#   BMHs        bmh-<run>-<token>   BMC secrets <bmh name>-bmc-secret
#   libvirt     pool bmh-<run>, domains bmh-<run>-<token>,
#               disks /tmp/virtual-bmh-disks-<run>
#   Redfish     sushy-tools on an allocated port pair (~/sushy-<run>)
#   inventory   <output dir>/virtual-bmh-inventory.json
#
# The script:
#   1. checks every precondition against the outer cluster and this
#      machine and fails loudly;
#   2. applies namespace <run>-hosts and the namespaced Role/RoleBinding
#      that let the outer osac namespace's osac-remote-access service
#      account manage BareMetalHosts, HardwareData and BMC secrets there:
#      in remote mode the BMF chart renders no such RBAC
#      (bare-metal-fulfillment-operator/charts/operator/templates/
#      bmc-secret-role.yaml);
#   3. starts the run's sushy-tools emulator and nginx virtual-media cache
#      (setup-sushy-tools.sh) on the run's ports and storage pool;
#   4. creates the run's VM group and its raw inventory
#      (manage-virtual-bmh-vms.py);
#   5. reconciles the run's BareMetalHosts with the inventory and waits for
#      them to become available (reconcile-bmhs.py).
#
# activate-ironic.sh is deliberately NOT run here: Ironic activation is a
# one-time outer-cluster ops step (idempotent), shared by every run. The
# script verifies it happened and points at the script otherwise.
#
# --delete reverses steps 2-5 for the run's teardown: the VMs go first,
# then the BMHs (emptied-inventory reconcile, with finalizer stripping),
# then the per-run RBAC and namespace, then the sushy/pool/disk artifacts.
#
# Usage:
#   KUBECONFIG=/path/to/outer-kubeconfig \
#       ./scripts/vcluster-run-bmhs.sh RUN_NAME --network NET [options]
#   KUBECONFIG=/path/to/outer-kubeconfig \
#       ./scripts/vcluster-run-bmhs.sh RUN_NAME --delete [options]
#
# Options:
#   --network NAME      libvirt network the outer SNO node reaches
#                       (required for create, unused on --delete; the CI
#                       scripts derive test-infra-net-<clone>, runs pass
#                       the shared outer/poc network name)
#   --delete            remove the run's hosts and host-side artifacts
#                       instead of creating them
#   --output-dir PATH   where the run's files live
#                       (default: <repo>/.vcluster-runs/RUN_NAME; must be
#                       the same value vcluster-run-setup.sh was given)
#   --port-offset N     pin the offset into the run's port block; ports are
#                       8100 + 2*N and 8101 + 2*N for N in 0-63 (default:
#                       allocate the first free slot, starting the scan at
#                       the run name's checksum)
#   -h, --help          show this help
#
# Environment:
#   KUBECONFIG          kubeconfig of the outer cluster (required)
#   BMH_COUNT           virtual BMHs per run (default: 2)
#   BMH_CPU             vCPUs per virtual BMH (default: 4)
#   BMH_MEMORY_MIB      memory per virtual BMH in MiB (default: 8192)
#   BMH_DISK_SIZE       qcow2 virtual disk size (default: 150G)
#   VM_DISK_DIR         parent directory for the run's VM disks
#                       (default: /tmp; must be absolute)
set -euo pipefail

###############################################################################
# Constants
###############################################################################

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
TOOLS_DIR="${REPO_ROOT}/.github/scripts"

# The run-identity label every object a run creates in the outer cluster
# carries (the design's convention, same key as vcluster-run-setup.sh). It
# marks the hosts namespace, so the teardown knows the namespace is this
# run's to delete and a concurrent run's is not.
INSTANCE_LABEL_KEY="osac.openshift.io/instance"

# The outer cluster's shared OSAC namespace: it holds the
# osac-remote-access service account the operator and the BMF operator use
# to reach the outer cluster (the per-run RBAC below is bound to it).
REMOTE_ACCESS_NAMESPACE="osac"
REMOTE_ACCESS_SERVICE_ACCOUNT="osac-remote-access"

# Name of the per-run Role and RoleBinding in <run>-hosts. The BMC secrets
# have dynamic names, so RBAC cannot narrow by name; that is exactly why
# the chart keeps the BMH namespace dedicated (see the header).
HOST_RBAC_NAME="osac-remote-access-bmh"

# Ironic activation is a cluster-wide ops step (activate-ironic.sh), so
# the script only verifies its outcome: the Provisioning CR and the BMH
# admission webhook.
PROVISIONING_CR="provisioning-configuration"
METAL3_NAMESPACE="openshift-machine-api"
METAL3_WEBHOOK_SERVICE="baremetal-operator-webhook-service"

# Defaults from setup-virtual-bmh.sh: 2 hosts x 4 vCPU / 8 GiB / 150G.
BMH_COUNT="${BMH_COUNT:-2}"
BMH_CPU="${BMH_CPU:-4}"
BMH_MEMORY_MIB="${BMH_MEMORY_MIB:-8192}"
BMH_DISK_SIZE="${BMH_DISK_SIZE:-150G}"

# Each run gets two consecutive ports out of 8100-8227: the fixed sushy
# 8000/8080 pair would collide between concurrent runs on one machine.
# A slot is allocated, not derived: the run name's checksum is only the
# starting hint for the scan (see allocate_port_offset).
BMH_SUSHY_PORT_BASE=8100
BMH_PORT_SPAN=64

# Machine-wide allocation state for the sushy port range: one machine, one
# lock, one reservation directory. The lock protects a machine-wide
# resource (ports 8100-8227), so every run on this machine must take the
# same lock. A path under the run's VM disk root would not: two runs given
# different VM_DISK_DIR values would take different locks, scan the same
# ports at the same time and could pick the same slot. /var/lock is the
# standard home for such locks; /tmp is the fixed fallback when /var/lock
# is not writable (an unprivileged runner). Neither depends on
# VM_DISK_DIR.
BMH_PORT_STATE_DIRS=("/var/lock" "/tmp")
BMH_PORT_LOCK_BASENAME="vcluster-bmh-ports.lock"
BMH_PORT_RESERVATION_BASENAME="vcluster-bmh-ports.d"

VIRSH=(virsh -c qemu:///system)

###############################################################################
# Arguments and globals
###############################################################################

RUN_NAME=""
NETWORK=""
OUTPUT_DIR=""
DELETE="false"
PORT_OFFSET=""
PORT_OFFSET_REQUESTED=""
PORT_LOCK_FILE=""
PORT_RESERVATION_DIR=""

# Set once a create has passed its preconditions. From that point the run
# owns its slot (its objects and host-side files exist) and only --delete
# gives it back; before that the create's EXIT trap releases it, so a
# precondition failure does not burn the slot.
PORT_RESERVATION_OWNED="false"

# The offset this process committed, so the EXIT trap releases exactly what
# it took and never an earlier attempt's entry.
PORT_RESERVATION_OFFSET=""

# Run-derived names, set in main once RUN_NAME is validated. The teardown
# derives the same values from the same run name, so a rerun of either
# script finds exactly the objects the other created.
BMH_NAMESPACE=""      # <run>-hosts
VM_NAME_PREFIX=""     # bmh-<run>; VM names are <prefix>-<hex token>
POOL_NAME=""          # bmh-<run>
SUSHY_CONFIG_DIR=""   # ~/sushy-<run>
SUSHY_CACHE_NAME=""   # sushy-cache-<run> (container and volume)
SUSHY_VMEDIA_TMP=""   # ~/sushy-vmedia-tmp-<run>
INVENTORY_FILE=""     # <output dir>/virtual-bmh-inventory.json

VM_DISK_ROOT=""
# The documented VM_DISK_DIR environment variable places the run's disks on
# real disk instead of /tmp, which may be tmpfs. It does not move the port
# allocation state (see BMH_PORT_STATE_DIRS): that is machine-wide, not
# per-run. VM_DISK_DIR_OVERRIDE stays for callers that set it internally.
# Default changed /tmp -> /data/virtual-bmh-disks (2026-12-05): a caas worker
# VM's RHCOS qcow2 grows to ~17GiB during install, so five concurrent runs
# filled the 200GiB root filesystem and libvirt paused every worker VM with
# I/O errors seconds after first boot ("No space left on device") — BMHs
# provisioned, discovery ignition applied, but the agent never ran and zero
# Agents registered. /data has ~900GiB free; the per-run directory below it
# keeps cleanup scoped.
VM_DISK_DIR="${VM_DISK_DIR_OVERRIDE:-${VM_DISK_DIR:-/data/virtual-bmh-disks}}"
# The sushy emulator config and its virtual-media cache are per-run state on
# the libvirt host. They are a few GiB each, so keep them off a small root
# filesystem: SUSHY_STATE_DIR points at a large volume (default HOME).
SUSHY_STATE_DIR="${SUSHY_STATE_DIR:-${HOME}}"

NETWORK_GATEWAY=""
SUSHY_PORT=""
SUSHY_CACHE_PORT=""

# Deletions record failures instead of aborting, so one stuck object never
# leaves the rest of a run behind; the final verification fails loudly.
DELETE_FAILURES=()

usage() {
    cat <<'EOF'
Usage:
  KUBECONFIG=/path/to/outer-kubeconfig \
      ./scripts/vcluster-run-bmhs.sh RUN_NAME --network NET [options]
  KUBECONFIG=/path/to/outer-kubeconfig \
      ./scripts/vcluster-run-bmhs.sh RUN_NAME --delete [options]

Options:
  --network NAME      libvirt network the outer SNO node reaches (required
                      for create; the CI scripts derive
                      test-infra-net-<clone>, runs pass the shared
                      outer/poc network name)
  --delete            remove the run's hosts and host-side artifacts
                      instead of creating them
  --output-dir PATH   where the run's files live
                      (default: <repo>/.vcluster-runs/RUN_NAME; must be the
                      same value vcluster-run-setup.sh was given)
  --port-offset N     pin the offset into the run's port block, 0-63
                      (default: allocate the first free slot, starting the
                      scan at the run name's checksum)
  -h, --help          show this help

Provisions namespace <run>-hosts with its per-run RBAC, the run's
sushy-tools emulator, its libvirt VM group and its BareMetalHosts.
Ironic must already be active on the outer cluster (activate-ironic.sh is
a one-time ops step, not run here). --delete reverses all of it.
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

record_failure() {
    DELETE_FAILURES+=("$*")
    echo "ERROR: $*" >&2
}

###############################################################################
# Preconditions
###############################################################################

# Read the run's suite letter from its name exactly like
# vcluster-run-setup.sh's suite_from_run_name: the last letter before the
# trailing attempt digits. Only the b and c suites have bare-metal hosts.
check_suite_letter() {
    local base="${RUN_NAME}"
    while [[ "${base}" =~ [0-9-]$ ]]; do
        base="${base%?}"
    done
    case "${base: -1}" in
        b|c) ;;
        *)
            die "Run name '${RUN_NAME}' does not carry the BMaaS (b) or CaaS (c) suite letter; only those suites have virtual bare-metal hosts."
            ;;
    esac
}

check_outer_cluster() {
    [[ -n "${KUBECONFIG:-}" ]] \
        || die "KUBECONFIG is not set. Point it at the outer cluster's kubeconfig."
    [[ -f "${KUBECONFIG}" ]] \
        || die "KUBECONFIG (${KUBECONFIG}) is not a file."
    echo "Checking outer cluster connectivity..."
    kubectl get --raw /readyz >/dev/null \
        || die "Cannot reach the outer cluster with KUBECONFIG=${KUBECONFIG}."
}

# Ironic must be active before any BMH can be created: its webhook validates
# every BareMetalHost. Activation itself is the lead's one-time ops step
# (activate-ironic.sh), so a missing activation is a loud precondition, not
# something this script silently fixes for one run.
check_ironic_active() {
    if ! kubectl get provisionings.metal3.io "${PROVISIONING_CR}" -o name >/dev/null 2>&1; then
        die "Ironic is not active on the outer cluster (no Provisioning/${PROVISIONING_CR}). Run .github/scripts/activate-ironic.sh once on the outer cluster; that is a shared ops step, not per run."
    fi
    local endpoints
    endpoints="$(kubectl --namespace "${METAL3_NAMESPACE}" get endpoints "${METAL3_WEBHOOK_SERVICE}" \
        -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null || true)"
    [[ -n "${endpoints}" ]] \
        || die "Service ${METAL3_WEBHOOK_SERVICE} in ${METAL3_NAMESPACE} has no ready endpoints; the BareMetalHost webhook cannot admit hosts. Run .github/scripts/activate-ironic.sh on the outer cluster."
    echo "Ironic is active; BMH webhook endpoints: ${endpoints}."
}

check_remote_access_service_account() {
    kubectl --namespace "${REMOTE_ACCESS_NAMESPACE}" get serviceaccount \
        "${REMOTE_ACCESS_SERVICE_ACCOUNT}" -o name >/dev/null 2>&1 \
        || die "ServiceAccount ${REMOTE_ACCESS_SERVICE_ACCOUNT} is missing in namespace ${REMOTE_ACCESS_NAMESPACE} of the outer cluster; the per-run BMH RBAC would bind nothing. Was the shared OSAC install run?"
}

# The hosts namespace may already exist from a rerun; it may not belong to
# another run. An existent namespace with this run's label (or none at all,
# which only a hand-created one has) is reused.
check_host_namespace_ownership() {
    local output
    if ! output="$(kubectl get namespace "${BMH_NAMESPACE}" \
        -o jsonpath="{.metadata.labels.${INSTANCE_LABEL_KEY//./\\.}}" 2>&1)"; then
        case "${output}" in
            *NotFound*) return 0 ;;
            *) die "Cannot read namespace ${BMH_NAMESPACE}: ${output}" ;;
        esac
    fi
    if [[ -n "${output}" && "${output}" != "${RUN_NAME}" ]]; then
        die "Namespace ${BMH_NAMESPACE} carries ${INSTANCE_LABEL_KEY}=${output}, not ${RUN_NAME}; refusing to attach this run's hosts to another run's namespace."
    fi
}

# Discover the libvirt network and its gateway IP: the gateway is where the
# VMs live and where sushy-tools must listen for the outer node.
check_run_network() {
    [[ -n "${NETWORK}" ]] \
        || die "--network is required for create: name the libvirt network the outer SNO node reaches (the shared outer/poc network)."
    if ! "${VIRSH[@]}" net-info "${NETWORK}" >/dev/null 2>&1; then
        echo "ERROR: libvirt network '${NETWORK}' not found." >&2
        "${VIRSH[@]}" net-list --all >&2 || true
        exit 1
    fi
    NETWORK_GATEWAY="$("${VIRSH[@]}" net-dumpxml "${NETWORK}" | python3 -c '
import sys
import xml.etree.ElementTree as ET

root = ET.parse(sys.stdin).getroot()
address = root.find(".//ip").get("address")
if not address:
    raise SystemExit("network has no IPv4 address element")
print(address)
')" || die "Cannot read the gateway IP of libvirt network ${NETWORK}."
    echo "libvirt network ${NETWORK} gateway: ${NETWORK_GATEWAY}."
}

port_is_free() {
    python3 - "$1" <<'PY'
import socket
import sys

sock = socket.socket()
try:
    sock.bind(("0.0.0.0", int(sys.argv[1])))
except OSError:
    sys.exit(1)
finally:
    sock.close()
PY
}

# A rerun of the same run reuses its own emulator and cache (the setup tool
# replaces them); any other holder is a concurrent run whose hash collided,
# and silently sharing the port would cross-wire two runs' BMCs.
check_ports_available() {
    if [[ -f "${SUSHY_CONFIG_DIR}/sushy.pid" ]] \
        || podman container exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
        return
    fi
    local port
    for port in "${SUSHY_PORT}" "${SUSHY_CACHE_PORT}"; do
        if ! port_is_free "${port}"; then
            die "Port ${port} is already in use and is not this run's (no ${SUSHY_CONFIG_DIR}/sushy.pid, no ${SUSHY_CACHE_NAME} container). Another run holds it; pass a different --port-offset for run ${RUN_NAME}."
        fi
    done
}

# Pick the machine-wide port state directory: the first candidate that
# exists and is writable. The choice is fixed per machine (it never looks
# at VM_DISK_DIR), so runs with different VM_DISK_DIR values still share
# one lock and one set of reservation files. Reservations written by an
# older version into a VM_DISK_DIR-derived directory are not seen here:
# delete that directory by hand when upgrading a machine with live runs.
resolve_port_state_dir() {
    local dir
    for dir in "${BMH_PORT_STATE_DIRS[@]}"; do
        if [[ -d "${dir}" && -w "${dir}" ]]; then
            PORT_LOCK_FILE="${dir}/${BMH_PORT_LOCK_BASENAME}"
            PORT_RESERVATION_DIR="${dir}/${BMH_PORT_RESERVATION_BASENAME}"
            echo "BMH port allocation state: ${PORT_LOCK_FILE} and ${PORT_RESERVATION_DIR}."
            return 0
        fi
    done
    die "Neither /var/lock nor /tmp is writable; cannot place the machine-wide BMH port lock."
}

# Allocate the run's two sushy ports. Deriving them from a checksum of the
# run name collides for about 15% of five concurrent b/c runs on one
# machine, so the checksum is only where the scan starts.
#
# The choice is committed under a machine-wide lock: the lock serialises the
# scan across concurrent creates, and one reservation file per offset keeps
# a choice visible after the lock is released but before this run's emulator
# binds the ports (the port probe alone cannot see a run that has only just
# reserved its slot). Both ports of a candidate slot are probed free before
# the slot is committed. A rerun of the same run reuses its own reservation.
# A pinned --port-offset still wins, but refuses a slot another run holds.
#
# A reservation records the run, the reserving PID and that process's start
# time, so a reservation left by a create that died is recognised as stale
# and reclaimed: the PID is gone, and the run it named left nothing behind.
allocate_port_offset() {
    local hint offset port holder chosen="" attempt
    hint=$(( $(printf '%s' "${RUN_NAME}" | cksum | awk '{print $1}') % BMH_PORT_SPAN ))
    mkdir -p "${PORT_RESERVATION_DIR}"
    exec 9>"${PORT_LOCK_FILE}"
    if ! flock -w 120 9; then
        die "Timed out after 120s waiting for the BMH port lock ${PORT_LOCK_FILE}; another run is allocating ports."
    fi

    local candidates=()
    if [[ -n "${PORT_OFFSET_REQUESTED}" ]]; then
        candidates=("${PORT_OFFSET_REQUESTED}")
    else
        for attempt in $(seq 0 $(( BMH_PORT_SPAN - 1 ))); do
            candidates+=("$(( (hint + attempt) % BMH_PORT_SPAN ))")
        done
    fi

    for offset in "${candidates[@]}"; do
        port=$(( BMH_SUSHY_PORT_BASE + offset * 2 ))
        holder="$(reservation_run_name "${PORT_RESERVATION_DIR}/${offset}")"
        if [[ -n "${holder}" && "${holder}" != "${RUN_NAME}" ]]; then
            if reservation_is_stale "${PORT_RESERVATION_DIR}/${offset}"; then
                echo "Reclaiming stale sushy port reservation ${offset}: run ${holder} left nothing behind."
                rm -f -- "${PORT_RESERVATION_DIR}/${offset}"
                holder=""
            elif [[ -n "${PORT_OFFSET_REQUESTED}" ]]; then
                die "Port offset ${offset} (ports ${port} and $(( port + 1 ))) is reserved by run ${holder}; pick another --port-offset."
            else
                continue
            fi
        fi
        if [[ "${holder}" == "${RUN_NAME}" ]]; then
            write_port_reservation "${offset}"
            chosen="${offset}"
            break
        fi
        if port_is_free "${port}" && port_is_free "$(( port + 1 ))"; then
            write_port_reservation "${offset}"
            chosen="${offset}"
            break
        fi
        if [[ -n "${PORT_OFFSET_REQUESTED}" ]]; then
            die "Ports ${port} and $(( port + 1 )) (offset ${offset}) are already in use; pick another --port-offset for run ${RUN_NAME}."
        fi
    done
    exec 9>&-

    [[ -n "${chosen}" ]] \
        || die "No free sushy port slot for run ${RUN_NAME}: all ${BMH_PORT_SPAN} two-port slots in ${BMH_SUSHY_PORT_BASE}-$(( BMH_SUSHY_PORT_BASE + BMH_PORT_SPAN * 2 - 1 )) are reserved or in use. A reservation is reclaimed automatically when its run left nothing behind; if a run was deleted by hand, remove its entry under ${PORT_RESERVATION_DIR}."
    PORT_OFFSET="${chosen}"
}

# The run name in a reservation file (first tab-separated field). Prints
# nothing for an absent or malformed file.
reservation_run_name() {
    local line
    [[ -f "$1" ]] || return 0
    IFS= read -r line <"$1" 2>/dev/null || return 0
    printf '%s' "${line%%$'\t'*}"
}

write_port_reservation() {
    local offset="$1" identity
    identity="$(ps -p "$$" -o lstart= 2>/dev/null || true)"
    printf '%s\t%s\t%s\n' "${RUN_NAME}" "$$" "${identity}" \
        >"${PORT_RESERVATION_DIR}/${offset}"
    PORT_RESERVATION_OFFSET="${offset}"
}

# A reservation is stale when the create that wrote it is gone (its PID no
# longer carries the recorded start time, so a reused PID does not count)
# and the run it names holds no host-side artifact: no sushy config or pid
# file, no disk directory, no virtual-media cache container. Such a run was
# deleted by hand, or its create died before it created anything, and its
# slot must not stay burned.
reservation_is_stale() {
    local file="$1" holder_name="" holder_pid="" holder_identity="" line
    [[ -f "${file}" ]] || return 1
    IFS= read -r line <"${file}" 2>/dev/null || return 1
    IFS=$'\t' read -r holder_name holder_pid holder_identity <<<"${line}" || true
    [[ -n "${holder_name}" && "${holder_name}" != "${RUN_NAME}" ]] || return 1
    if [[ -n "${holder_pid}" && -n "${holder_identity}" ]] \
        && [[ "$(ps -p "${holder_pid}" -o lstart= 2>/dev/null)" == "${holder_identity}" ]]; then
        return 1
    fi
    if [[ -e "${SUSHY_STATE_DIR%/}/sushy-${holder_name}" \
        || -e "${SUSHY_STATE_DIR%/}/sushy-vmedia-tmp-${holder_name}" \
        || -e "${VM_DISK_ROOT%/}/virtual-bmh-disks-${holder_name}" ]]; then
        return 1
    fi
    if command -v podman >/dev/null 2>&1 \
        && { podman container exists "sushy-cache-${holder_name}" 2>/dev/null \
            || podman volume exists "sushy-cache-${holder_name}" 2>/dev/null; }; then
        return 1
    fi
    return 0
}

# Give the slot back so the next run can take it. Called from the teardown
# path; a live run keeps its reservation, which is what stops a concurrent
# create from probing the ports before this run's emulator binds them. Also
# called from the create path's EXIT trap, which is how a create that fails
# its preconditions gives the slot back instead of leaking it.
release_port_reservation() {
    # Runs on every teardown, including runs that never allocated: the
    # absent directory is not an error (a bare `|| return` returned 1 and
    # set -e failed the teardown after it had already succeeded).
    [[ -d "${PORT_RESERVATION_DIR}" ]] || return 0
    local file
    for file in "${PORT_RESERVATION_DIR}"/*; do
        [[ -f "${file}" ]] || continue
        if [[ "$(reservation_run_name "${file}")" == "${RUN_NAME}" ]]; then
            rm -f -- "${file}"
            echo "Released sushy port reservation for offset ${file##*/}."
        fi
    done
}

require_create_commands() {
    require_command kubectl
    require_command oc
    require_command virsh
    require_command qemu-img
    require_command python3
    require_command podman
    require_command pip
    require_command curl
    require_command flock
}

# Free space (GiB) on the filesystem that backs a path. The run's own
# directories do not exist yet when the preconditions run (the setup
# steps create them), so walk up to the nearest existing ancestor: its
# filesystem is the one the run's files will land on.
disk_free_gib() {
    local path="$1"
    while [[ ! -d "${path}" && "${path}" != "/" ]]; do
        path="$(dirname "${path}")"
    done
    df -PBG "${path}" | awk 'NR==2 { sub(/G$/, "", $4); print $4 }'
}

# A virtual BMH costs real host disk well beyond its sparse qcow2 file:
# every InsertMedia parks a full boot ISO (~1.4GB) in the run's sushy
# virtual-media TMPDIR and keeps it there until teardown, the guest
# grows the qcow2 as it writes, and the nginx cache duplicates the
# images. On 2026-12-04 six concurrent provisions filled the rdu host's
# 200GB root disk through three paths on the same /dev/mapper/os-root
# filesystem; at 100% full sqlite3 could no longer create the -wal/-shm
# sidecar files of the sushy emulators' databases, every Redfish GET
# Systems answered HTTP 500 ("unable to open database file"), and BMH
# inspection failed in all six runs. A create therefore refuses to
# start unless both filesystems it writes hold ~4GiB per BMH (tonight's
# measured cost) plus a 10GiB margin for everything else the host
# writes meanwhile.
check_disk_headroom() {
    # ~17GiB observed per worker VM (RHCOS qcow2 growth during install),
    # rounded to 20GiB per BMH plus a 10GiB margin. 2026-12-05: the first
    # estimate (4GiB/BMH) let five concurrent runs fill the 200GiB root.
    local required_gib=$(( BMH_COUNT * 20 + 10 ))
    local path free_gib
    for path in "${VM_DISK_DIR}" "${SUSHY_VMEDIA_TMP}"; do
        if ! free_gib="$(disk_free_gib "${path}")" || [[ ! "${free_gib}" =~ ^[0-9]+$ ]]; then
            die "Cannot read the free space of the filesystem backing ${path}; check that the path is reachable and rerun."
        fi
        if (( free_gib < required_gib )); then
            die "Only ${free_gib}GiB free on the filesystem backing ${path}, but run ${RUN_NAME} needs at least ${required_gib}GiB there (${BMH_COUNT} BMH(s) x 20GiB plus a 10GiB margin) for its VM disks and sushy virtual-media downloads; a full disk pauses worker VMs mid-boot with I/O errors and no agent ever registers (2026-12-05, three caas workers on rdu root). Free space, or point VM_DISK_DIR/SUSHY_STATE_DIR at a larger filesystem, and retry."
        fi
        echo "Disk headroom on the filesystem of ${path}: ${free_gib}GiB free (need ${required_gib}GiB)."
    done
}

check_preconditions() {
    check_outer_cluster
    check_ironic_active
    check_remote_access_service_account
    check_host_namespace_ownership
    check_run_network
    check_ports_available
    check_disk_headroom
}

###############################################################################
# Outer cluster: namespace, RBAC, BareMetalHosts
###############################################################################

apply_host_namespace() {
    kubectl apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: ${BMH_NAMESPACE}
  labels:
    ${INSTANCE_LABEL_KEY}: ${RUN_NAME}
EOF
    echo "Ensured namespace ${BMH_NAMESPACE} (${INSTANCE_LABEL_KEY}=${RUN_NAME})."
}

# In remote mode the BMF chart renders no BMH RBAC (it only has the BMC
# secret Role/RoleBinding inside the release namespace, for an in-cluster
# BMH namespace). The run's hosts live on the outer cluster, so the outer
# osac-remote-access service account needs the rules here: full BMH and
# HardwareData management (create/update/patch/delete plus the reads the
# reconcilers do) and BMC Secret management, the same verbs the chart's
# own bmc-secret-role.yaml grants.
apply_host_rbac() {
    kubectl apply -f - <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ${HOST_RBAC_NAME}
  namespace: ${BMH_NAMESPACE}
  labels:
    ${INSTANCE_LABEL_KEY}: ${RUN_NAME}
rules:
  - apiGroups: ["metal3.io"]
    resources: ["baremetalhosts", "hardwaredata"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
  - apiGroups: [""]
    resources: ["secrets"]
    verbs: ["get", "list", "watch", "create", "update", "patch", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ${HOST_RBAC_NAME}
  namespace: ${BMH_NAMESPACE}
  labels:
    ${INSTANCE_LABEL_KEY}: ${RUN_NAME}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: ${HOST_RBAC_NAME}
subjects:
  - kind: ServiceAccount
    name: ${REMOTE_ACCESS_SERVICE_ACCOUNT}
    namespace: ${REMOTE_ACCESS_NAMESPACE}
EOF
    echo "Granted ${REMOTE_ACCESS_NAMESPACE}:${REMOTE_ACCESS_SERVICE_ACCOUNT} BMH, HardwareData and secret management in ${BMH_NAMESPACE}."
}

# The raw inventory's group prefix is run-derived (not the tool's random
# one), so the teardown, the leftover scan and an operator all find the
# run's VMs by name. Writing the file before any host is added persists the
# prefix exactly like RawInventory.ensure_name_prefix does.
write_empty_inventory() {
    python3 - "${INVENTORY_FILE}" "${VM_NAME_PREFIX}" <<'PY'
import json
import sys

path, name_prefix = sys.argv[1], sys.argv[2]
with open(path, "w") as inventory_file:
    json.dump({"name_prefix": name_prefix, "hosts": []}, inventory_file, indent=2)
    inventory_file.write("\n")
PY
}

ensure_inventory_file() {
    if [[ -f "${INVENTORY_FILE}" ]]; then
        local existing_prefix
        existing_prefix="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("name_prefix", ""))' \
            "${INVENTORY_FILE}")" \
            || die "Cannot read the raw inventory ${INVENTORY_FILE}."
        [[ "${existing_prefix}" == "${VM_NAME_PREFIX}" ]] \
            || die "Raw inventory ${INVENTORY_FILE} holds group '${existing_prefix}', not '${VM_NAME_PREFIX}'; refusing to mix two VM groups."
        return
    fi
    write_empty_inventory
    echo "Wrote raw inventory ${INVENTORY_FILE} for group ${VM_NAME_PREFIX}."
}

inventory_host_count() {
    python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1])).get("hosts", [])))' \
        "${INVENTORY_FILE}"
}

start_redfish_services() {
    echo "==> Starting the run's Redfish infrastructure on ${NETWORK_GATEWAY} (sushy :${SUSHY_PORT}, cache :${SUSHY_CACHE_PORT})..."
    SUSHY_LISTEN_IP="${NETWORK_GATEWAY}" \
    STORAGE_POOL_NAME="${POOL_NAME}" \
    STORAGE_DIR="${VM_DISK_DIR}" \
    SUSHY_CONFIG_DIR="${SUSHY_CONFIG_DIR}" \
    SUSHY_CACHE_NAME="${SUSHY_CACHE_NAME}" \
    SUSHY_VMEDIA_TMP="${SUSHY_VMEDIA_TMP}" \
    SUSHY_PORT="${SUSHY_PORT}" \
    SUSHY_CACHE_PORT="${SUSHY_CACHE_PORT}" \
        bash "${TOOLS_DIR}/setup-sushy-tools.sh"
}

# The inventory file is a claim, not a fact. A teardown that removed the
# VMs but not the inventory (seen 2026-12-01: 12 BMHs pinned to dead
# Redfish UUIDs, "registering" forever) must not make the create path
# skip VM creation. libvirt is the truth: drop entries whose domains no
# longer exist.
prune_inventory_to_live_vms() {
    [[ -f "${INVENTORY_FILE}" ]] || return 0
    python3 - "${INVENTORY_FILE}" <<'PYPRUNE'
import json, subprocess, sys
path = sys.argv[1]
try:
    inv = json.load(open(path))
except Exception:
    sys.exit(0)
live = set(subprocess.run(
    ["virsh", "-c", "qemu:///system", "list", "--all", "--name"],
    capture_output=True, text=True).stdout.split())
hosts = inv.get("hosts", [])
kept = [h for h in hosts if h.get("name") in live]
if len(kept) != len(hosts):
    inv["hosts"] = kept
    json.dump(inv, open(path, "w"), indent=2)
    print(f"pruned {len(hosts) - len(kept)} stale inventory entries "
          f"(domains no longer in libvirt)")
PYPRUNE
}

# The inventory file is a claim, not a fact. A teardown that removed the
# VMs but not the inventory (seen 2026-12-01: 12 BMHs pinned to dead
# Redfish UUIDs, "registering" forever) must not make the create path
# skip VM creation. libvirt is the truth: drop entries whose domains no
# longer exist.
prune_inventory_to_live_vms() {
    [[ -f "${INVENTORY_FILE}" ]] || return 0
    python3 - "${INVENTORY_FILE}" <<'PYPRUNE'
import json, subprocess, sys
path = sys.argv[1]
try:
    inv = json.load(open(path))
except Exception:
    sys.exit(0)
live = set(subprocess.run(
    ["virsh", "-c", "qemu:///system", "list", "--all", "--name"],
    capture_output=True, text=True).stdout.split())
hosts = inv.get("hosts", [])
kept = [h for h in hosts if h.get("name") in live]
if len(kept) != len(hosts):
    inv["hosts"] = kept
    json.dump(inv, open(path, "w"), indent=2)
    print(f"pruned {len(hosts) - len(kept)} stale inventory entries "
          f"(domains no longer in libvirt)")
PYPRUNE
}

create_vm_group() {
    local existing_count needed
    prune_inventory_to_live_vms
    prune_inventory_to_live_vms
    existing_count="$(inventory_host_count)"
    if [[ "${existing_count}" -ge "${BMH_COUNT}" ]]; then
        echo "The run already holds ${existing_count} VM(s); not adding more (raise BMH_COUNT to grow the group)."
        return
    fi
    needed=$(( BMH_COUNT - existing_count ))
    echo "==> Creating ${needed} VM(s) for run ${RUN_NAME} on network ${NETWORK}..."
    python3 "${TOOLS_DIR}/manage-virtual-bmh-vms.py" create \
        --inventory-file "${INVENTORY_FILE}" \
        --network "${NETWORK}" \
        --disk-dir "${VM_DISK_DIR}" \
        --redfish-host "${NETWORK_GATEWAY}" \
        --redfish-port "${SUSHY_PORT}" \
        --count "${needed}" \
        --cpu "${BMH_CPU}" \
        --memory-mib "${BMH_MEMORY_MIB}" \
        --disk-size "${BMH_DISK_SIZE}"
}

reconcile_bmhs() {
    echo "==> Reconciling the run's BareMetalHosts in ${BMH_NAMESPACE} (inspection takes 3-5 minutes)..."
    python3 "${TOOLS_DIR}/reconcile-bmhs.py" \
        --inventory-file "${INVENTORY_FILE}" \
        --namespace "${BMH_NAMESPACE}"
}

print_created_summary() {
    local host_count
    host_count="$(inventory_host_count)"
    echo
    echo "Run ${RUN_NAME} has ${host_count} virtual BareMetalHosts in namespace ${BMH_NAMESPACE}."
    echo "Raw inventory: ${INVENTORY_FILE} (VM group ${VM_NAME_PREFIX}-*)"
    echo "Redfish: http://${NETWORK_GATEWAY}:${SUSHY_PORT}, virtual-media cache :${SUSHY_CACHE_PORT}"
    echo "Remove them again with: $0 ${RUN_NAME} --delete"
    echo
    echo "Run the suite with:"
    echo "  OSAC_BMH_NAMESPACE=${BMH_NAMESPACE}"
}

# The create's EXIT trap: a create that dies before it passed its
# preconditions created nothing, so the slot it took must go back to the
# pool. After the preconditions (PORT_RESERVATION_OWNED=true) the run's
# objects and host-side files exist, and only --delete releases the slot.
# It removes exactly the offset this process committed: an earlier
# attempt's reservation is not this process's to drop.
release_port_reservation_unless_owned() {
    [[ "${PORT_RESERVATION_OWNED}" == "true" ]] && return 0
    [[ -n "${PORT_RESERVATION_OFFSET}" ]] || return 0
    local file="${PORT_RESERVATION_DIR}/${PORT_RESERVATION_OFFSET}"
    if [[ "$(reservation_run_name "${file}")" == "${RUN_NAME}" ]]; then
        rm -f -- "${file}"
        echo "Released sushy port reservation for offset ${PORT_RESERVATION_OFFSET}: the create failed before the run owned it."
    fi
    return 0
}

create_run_bmhs() {
    check_suite_letter
    # The tools and the allocation come first: the port checks below need
    # the ports, and the allocation probes them with python3.
    require_create_commands
    # From here on, every early exit releases the slot it reserved.
    trap release_port_reservation_unless_owned EXIT
    allocate_port_offset
    SUSHY_PORT=$(( BMH_SUSHY_PORT_BASE + PORT_OFFSET * 2 ))
    SUSHY_CACHE_PORT=$(( SUSHY_PORT + 1 ))
    echo "Allocated sushy ports ${SUSHY_PORT}/${SUSHY_CACHE_PORT} (offset ${PORT_OFFSET})."
    check_preconditions
    # Everything that could reject this create has now passed; the run owns
    # the slot until --delete releases it.
    PORT_RESERVATION_OWNED="true"
    mkdir -p "${OUTPUT_DIR}"
    ensure_inventory_file
    apply_host_namespace
    apply_host_rbac
    start_redfish_services
    create_vm_group
    reconcile_bmhs
    print_created_summary
}

###############################################################################
# Teardown
###############################################################################

# Same identity guard as scripts/vcluster-run-teardown.sh: the PID file's
# process start time proves the PID still belongs to this run's emulator, so
# a reused PID is never killed.
sushy_process_matches() {
    local pid="$1" identity="$2"
    [[ -n "${pid}" && -n "${identity}" \
        && "$(ps -p "${pid}" -o lstart= 2>/dev/null)" == "${identity}" ]]
}

# Emulators still running against this run's config dir, as PIDs. The PID
# file is not the only map to a live emulator: a stop that cannot prove
# its process dead must not drop the pid/identity files (see
# stop_sushy_emulator), and an earlier botched teardown can have removed
# them while the process lived on. The process table is the authority.
# The pattern's trailing slash keeps run-name prefixes (sushy-ab1 vs
# sushy-ab11) from matching each other.
live_sushy_emulators() {
    pgrep -f "sushy-emulator --config ${SUSHY_CONFIG_DIR}/" || true
}

stop_sushy_emulator() {
    local pid_file="${SUSHY_CONFIG_DIR}/sushy.pid"
    local identity_file="${SUSHY_CONFIG_DIR}/sushy.identity"
    local pid="" identity="" attempt live
    # A run whose BMH step was deferred (or never ran) has no emulator and
    # no PID file. That is not a failure: a bare `|| return` here returned
    # status 1, and set -e then aborted the whole --delete path with no
    # message. A live emulator without a PID file, though, is exactly what
    # the process-table check below exists for, so only declare "nothing
    # to stop" when none is running.
    if [[ ! -f "${pid_file}" ]]; then
        if [[ -n "$(live_sushy_emulators)" ]]; then
            record_failure "a sushy-emulator still holds ${SUSHY_CONFIG_DIR} but there is no PID file to stop it by; keeping the directory and the port reservation. Stop it by hand: pkill -f 'sushy-emulator --config ${SUSHY_CONFIG_DIR}/'."
            return
        fi
        echo "No sushy-emulator PID file in ${SUSHY_CONFIG_DIR}; nothing to stop."
        return 0
    fi
    pid="$(cat "${pid_file}")"
    if [[ -f "${identity_file}" ]]; then
        identity="$(cat "${identity_file}")"
    fi
    if [[ -z "${identity}" ]] && [[ -n "$(ps -p "${pid}" -o pid= 2>/dev/null)" ]]; then
        record_failure "sushy-emulator PID ${pid} has no identity record in ${SUSHY_CONFIG_DIR}; leaving it and its config in place."
        return
    fi
    if sushy_process_matches "${pid}" "${identity}"; then
        echo "Stopping sushy-emulator (PID ${pid})..."
        kill "${pid}" 2>/dev/null || true
        for attempt in $(seq 1 10); do
            sushy_process_matches "${pid}" "${identity}" || break
            sleep 1
        done
        if sushy_process_matches "${pid}" "${identity}"; then
            echo "  SIGTERM did not stop sushy-emulator, sending SIGKILL..."
            kill -9 "${pid}" 2>/dev/null || true
            # SIGKILL needs its own grace period: a process caught
            # mid-death is still in the process table, and the
            # live-emulator check below would fail the stop over a
            # process that is already on its way out.
            for attempt in $(seq 1 10); do
                sushy_process_matches "${pid}" "${identity}" || break
                sleep 1
            done
        fi
    fi
    # Only drop the PID/identity files once no emulator holds the config
    # dir. They are the map the next teardown needs, and since the
    # emulator's SQLite state moved into the config dir
    # (SUSHY_EMULATOR_STATE_DIR in setup-sushy-tools.sh), deleting the
    # dir under a live holder removes its databases mid-flight -- the
    # "unable to open database file" HTTP 500s of 2026-12-04. Failing
    # here keeps the run's sushy port reservation too: main releases it
    # only after a fully verified teardown.
    live="$(live_sushy_emulators)"
    if [[ -n "${live}" ]]; then
        record_failure "a sushy-emulator (PID $(tr '\n' ' ' <<<"${live}")) still holds ${SUSHY_CONFIG_DIR} after the stop attempt; keeping ${SUSHY_CONFIG_DIR}, its pid/identity files and the port reservation. Stop it by hand: pkill -f 'sushy-emulator --config ${SUSHY_CONFIG_DIR}/'."
        return
    fi
    rm -f "${pid_file}" "${identity_file}"
}

remove_virtual_media_cache() {
    if ! command -v podman >/dev/null 2>&1; then
        # Not a failure yet: verify_delete turns "cannot check" into one, so
        # the report is not duplicated.
        echo "podman is not installed; the virtual-media cache container and volume ${SUSHY_CACHE_NAME} cannot be removed or checked here."
        return
    fi
    if podman container exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
        echo "Stopping nginx virtual-media cache ${SUSHY_CACHE_NAME}..."
        podman stop --time 10 "${SUSHY_CACHE_NAME}" >/dev/null 2>&1 || true
        podman rm --force "${SUSHY_CACHE_NAME}" >/dev/null 2>&1 || true
    fi
    if podman volume exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
        podman volume rm --force "${SUSHY_CACHE_NAME}" >/dev/null 2>&1 || true
    fi
}

# Remove every libvirt domain of the run's group. The names come from
# libvirt itself, not the inventory, so a VM created before the inventory
# was saved is removed too; the inventory is rewritten by the tool as it
# goes. manage-virtual-bmh-vms.py refuses names outside the group prefix.
delete_vm_group() {
    local listing vm_names=()
    if ! listing="$("${VIRSH[@]}" list --all --name 2>/dev/null)"; then
        record_failure "cannot list libvirt domains; the run's VMs could not be removed or verified."
        return
    fi
    mapfile -t vm_names < <(grep -E "^${VM_NAME_PREFIX}-[0-9a-f]{2}$" <<<"${listing}" || true)
    if [[ ${#vm_names[@]} -eq 0 ]]; then
        echo "No libvirt domains of group ${VM_NAME_PREFIX} remain."
        return
    fi
    ensure_inventory_file
    echo "==> Deleting ${#vm_names[@]} VM(s) of group ${VM_NAME_PREFIX}..."
    python3 "${TOOLS_DIR}/manage-virtual-bmh-vms.py" delete \
        --inventory-file "${INVENTORY_FILE}" \
        "${vm_names[@]}"
}

# The BMHs are deleted through reconcile-bmhs.py with an emptied inventory:
# implement exactly the pattern that tool already applies to hosts the
# inventory no longer lists -- delete without waiting, then strip the
# finalizers (the backing VMs are gone, so Ironic never finishes its own
# cleanup and the finalizers would otherwise hold the namespace forever).
delete_bmhs() {
    local output
    if ! output="$(kubectl get namespace "${BMH_NAMESPACE}" -o name 2>&1)"; then
        case "${output}" in
            *NotFound*)
                echo "Namespace ${BMH_NAMESPACE} does not exist; no BareMetalHosts to delete."
                return
                ;;
            *)
                record_failure "cannot read namespace ${BMH_NAMESPACE}: ${output}"
                return
                ;;
        esac
    fi
    # The reconciler drives oc (reconcile-bmhs.py), so oc is required by
    # this path only, never by a teardown that finds no namespace.
    require_command oc
    mkdir -p "${OUTPUT_DIR}"
    write_empty_inventory
    echo "==> Deleting the run's BareMetalHosts (emptied inventory, finalizers stripped)..."
    python3 "${TOOLS_DIR}/reconcile-bmhs.py" \
        --inventory-file "${INVENTORY_FILE}" \
        --namespace "${BMH_NAMESPACE}"
}

delete_host_rbac() {
    # Same trap as stop_sushy_emulator: `kubectl ... || return` returned 1
    # when the namespace was already gone, and set -e killed the teardown.
    if ! kubectl get namespace "${BMH_NAMESPACE}" -o name >/dev/null 2>&1; then
        echo "Namespace ${BMH_NAMESPACE} does not exist; no per-run BMH RBAC to delete."
        return 0
    fi
    kubectl --namespace "${BMH_NAMESPACE}" delete role "${HOST_RBAC_NAME}" --ignore-not-found
    kubectl --namespace "${BMH_NAMESPACE}" delete rolebinding "${HOST_RBAC_NAME}" --ignore-not-found
    echo "Deleted the per-run BMH RBAC in ${BMH_NAMESPACE}."
}

wait_for_namespace_absent() {
    local attempt output
    for attempt in $(seq 1 120); do
        if ! output="$(kubectl get namespace "${BMH_NAMESPACE}" -o name 2>&1)"; then
            case "${output}" in
                *NotFound*)
                    echo "Namespace ${BMH_NAMESPACE} is gone."
                    return
                    ;;
                *)
                    record_failure "cannot read namespace ${BMH_NAMESPACE}: ${output}"
                    return
                    ;;
            esac
        fi
        echo "  Waiting for namespace ${BMH_NAMESPACE} to disappear (attempt ${attempt}/120)..."
        sleep 5
    done
    record_failure "namespace ${BMH_NAMESPACE} did not disappear within 600s. Check what still holds it (finalizers, operator)."
}

delete_host_namespace() {
    kubectl delete namespace "${BMH_NAMESPACE}" --ignore-not-found
    wait_for_namespace_absent
}

destroy_storage_pool() {
    if ! "${VIRSH[@]}" pool-info "${POOL_NAME}" >/dev/null 2>&1; then
        echo "libvirt storage pool ${POOL_NAME} is already gone."
        return
    fi
    echo "Removing libvirt storage pool ${POOL_NAME}..."
    "${VIRSH[@]}" pool-destroy "${POOL_NAME}" 2>/dev/null || true
    "${VIRSH[@]}" pool-undefine "${POOL_NAME}" 2>/dev/null || true
}

remove_run_artifacts() {
    local path live
    # A live emulator must keep the config dir: its SQLite state lives
    # there now (SUSHY_EMULATOR_STATE_DIR in setup-sushy-tools.sh), so
    # deleting the dir under it removes the databases mid-flight -- the
    # "unable to open database file" HTTP 500s of 2026-12-04.
    # stop_sushy_emulator keeps the dir whenever it cannot prove the
    # emulator dead; this second look catches a holder the PID file
    # never named (an earlier botched teardown removed the file while
    # the process lived on). Keeping the dir fails verify_delete, which
    # keeps the run's sushy port reservation too.
    live="$(live_sushy_emulators)"
    for path in "${VM_DISK_DIR}" "${SUSHY_CONFIG_DIR}" "${SUSHY_VMEDIA_TMP}"; do
        # A preserved PID file means stop_sushy_emulator could not prove the
        # process was this run's, or a live emulator still holds the config;
        # the config dir is then the only map to it.
        if [[ "${path}" == "${SUSHY_CONFIG_DIR}" ]] \
            && { [[ -f "${SUSHY_CONFIG_DIR}/sushy.pid" ]] || [[ -n "${live}" ]]; }; then
            echo "Keeping ${SUSHY_CONFIG_DIR}: its sushy.pid was preserved or a live emulator holds it (see above)."
            continue
        fi
        if [[ -d "${path}" ]]; then
            rm -rf -- "${path}"
            echo "Deleted ${path}."
        fi
    done
    rm -f "${INVENTORY_FILE}"
}

verify_delete() {
    local listing failures=("${DELETE_FAILURES[@]}")

    if listing="$("${VIRSH[@]}" list --all --name 2>/dev/null)"; then
        if grep -qE "^${VM_NAME_PREFIX}-[0-9a-f]{2}$" <<<"${listing}"; then
            failures+=("libvirt domains of group ${VM_NAME_PREFIX}: $(grep -E "^${VM_NAME_PREFIX}-[0-9a-f]{2}$" <<<"${listing}" | tr '\n' ' ')")
        fi
    else
        failures+=("could not list libvirt domains")
    fi
    if "${VIRSH[@]}" pool-info "${POOL_NAME}" >/dev/null 2>&1; then
        failures+=("libvirt storage pool ${POOL_NAME}")
    fi
    if kubectl get namespace "${BMH_NAMESPACE}" -o name >/dev/null 2>&1; then
        failures+=("namespace ${BMH_NAMESPACE}")
    fi
    # The cache container and volume are only visible through podman; a
    # missing podman means the check could not run, which is a failure, not
    # a pass.
    if ! command -v podman >/dev/null 2>&1; then
        failures+=("podman is not installed, so the virtual-media cache container and volume ${SUSHY_CACHE_NAME} could not be checked")
    else
        if podman container exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
            failures+=("virtual-media cache container ${SUSHY_CACHE_NAME}")
        fi
        if podman volume exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
            failures+=("virtual-media cache volume ${SUSHY_CACHE_NAME}")
        fi
    fi
    if [[ -d "${VM_DISK_DIR}" || -d "${SUSHY_CONFIG_DIR}" || -d "${SUSHY_VMEDIA_TMP}" ]]; then
        failures+=("host-side artifact directories under ${VM_DISK_DIR}, ${SUSHY_CONFIG_DIR} or ${SUSHY_VMEDIA_TMP}")
    fi

    if [[ ${#failures[@]} -gt 0 ]]; then
        echo "ERROR: the virtual bare-metal hosts of run ${RUN_NAME} did not clean up completely:" >&2
        printf '  - %s\n' "${failures[@]}" >&2
        exit 1
    fi

    echo
    echo "Virtual BMH teardown complete: no namespace ${BMH_NAMESPACE}, no BMH or" \
        "HardwareData of run ${RUN_NAME}, no VMs, pool, sushy emulator or" \
        "virtual-media cache named after it."
}

# The teardown deletes namespace <run>-hosts whole, so it must never do so
# for a namespace that carries another run's instance label: the name is
# run-derived and the label is the authority on ownership.
check_delete_ownership() {
    local output
    if ! output="$(kubectl get namespace "${BMH_NAMESPACE}" \
        -o jsonpath="{.metadata.labels.${INSTANCE_LABEL_KEY//./\\.}}" 2>&1)"; then
        case "${output}" in
            *NotFound*) return 0 ;;
            *) record_failure "cannot read namespace ${BMH_NAMESPACE}: ${output}" ;;
        esac
        return 0
    fi
    if [[ -n "${output}" && "${output}" != "${RUN_NAME}" ]]; then
        die "Namespace ${BMH_NAMESPACE} carries ${INSTANCE_LABEL_KEY}=${output}, not ${RUN_NAME}; refusing to delete another run's hosts."
    fi
}

# Nothing of this run's exists, on either half, so there is nothing to
# delete and nothing to verify: a run whose hosts were never provisioned (a
# VMaaS run, or a b/c run that failed before the BMH step) must tear down on
# a machine with kubectl alone, not fail on a missing virsh or oc. The
# namespace is the cheap authority; the host-side directories are the only
# artifacts that survive it. A namespace that cannot be read is not
# "absent": the caller must then run the cleanup and verification, which
# fail loudly on the same read.
#
# Returns 0 when nothing exists, 1 when something exists or the state is
# unreadable, and 3 when nothing was found but the virtual-media cache
# container could not be checked because podman is missing: absence must
# not be claimed for something that was never inspected.
no_run_bmhs_exist() {
    local output
    if output="$(kubectl get namespace "${BMH_NAMESPACE}" -o name 2>&1)"; then
        return 1
    fi
    case "${output}" in
        *NotFound*) ;;
        *)
            record_failure "cannot read namespace ${BMH_NAMESPACE}: ${output}"
            return 1
            ;;
    esac
    [[ -d "${VM_DISK_DIR}" || -d "${SUSHY_CONFIG_DIR}" || -d "${SUSHY_VMEDIA_TMP}" ]] && return 1
    if ! command -v podman >/dev/null 2>&1; then
        return 3
    fi
    if podman container exists "${SUSHY_CACHE_NAME}" 2>/dev/null \
        || podman volume exists "${SUSHY_CACHE_NAME}" 2>/dev/null; then
        return 1
    fi
    return 0
}

delete_run_bmhs() {
    # Split per path: the report above needs kubectl, and the namespace is
    # what says whether the rest (virsh, python3, and oc for the BMH
    # reconciler) is needed at all. --delete used to require all of them up
    # front, which failed the whole run's teardown on a machine that has no
    # oc or virsh and nothing to clean.
    require_command kubectl
    check_outer_cluster
    check_delete_ownership
    local state=0
    no_run_bmhs_exist || state=$?
    if [[ "${state}" -eq 0 ]]; then
        echo "Run ${RUN_NAME} has no virtual bare-metal hosts on this machine or in namespace ${BMH_NAMESPACE}; nothing to delete."
        return 0
    fi
    if [[ "${state}" -eq 3 ]]; then
        echo "WARNING: run ${RUN_NAME} has no namespace ${BMH_NAMESPACE} and no host-side artifacts, but podman is not installed, so a leftover virtual-media cache container or volume ${SUSHY_CACHE_NAME} cannot be ruled out. Check it by hand if this run ever provisioned hosts." >&2
        return 0
    fi
    require_command virsh
    require_command python3
    mkdir -p "${OUTPUT_DIR}"

    stop_sushy_emulator
    remove_virtual_media_cache
    delete_vm_group
    delete_bmhs
    delete_host_rbac
    delete_host_namespace
    destroy_storage_pool
    remove_run_artifacts
    verify_delete
}

###############################################################################
# Main
###############################################################################

main() {
    local positional_args=()
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --network)
                [[ $# -ge 2 ]] || die "--network needs a value."
                NETWORK="$2"
                shift 2
                ;;
            --delete)
                DELETE="true"
                shift
                ;;
            --output-dir)
                [[ $# -ge 2 ]] || die "--output-dir needs a value."
                OUTPUT_DIR="$2"
                shift 2
                ;;
            --port-offset)
                [[ $# -ge 2 ]] || die "--port-offset needs a value."
                PORT_OFFSET="$2"
                shift 2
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
        || die "Exactly one run name is required. Usage: $0 RUN_NAME [--network NET] [--delete] [options]."
    RUN_NAME="${positional_args[0]}"
    [[ "${RUN_NAME}" =~ ^[a-z0-9]{1,12}$ ]] \
        || die "Run name '${RUN_NAME}' must be 1-12 lowercase letters and digits, with no '-'."

    # The same derivation as scripts/vcluster-run-setup.sh and
    # scripts/vcluster-run-teardown.sh; keep the three in step.
    OUTPUT_DIR="${OUTPUT_DIR:-${REPO_ROOT}/.vcluster-runs/${RUN_NAME}}"
    BMH_NAMESPACE="${RUN_NAME}-hosts"
    VM_NAME_PREFIX="bmh-${RUN_NAME}"
    POOL_NAME="bmh-${RUN_NAME}"
    SUSHY_CONFIG_DIR="${SUSHY_STATE_DIR%/}/sushy-${RUN_NAME}"
    SUSHY_CACHE_NAME="sushy-cache-${RUN_NAME}"
    SUSHY_VMEDIA_TMP="${SUSHY_STATE_DIR%/}/sushy-vmedia-tmp-${RUN_NAME}"
    INVENTORY_FILE="${OUTPUT_DIR}/virtual-bmh-inventory.json"

    VM_DISK_ROOT="${VM_DISK_DIR:-/tmp}"
    [[ "${VM_DISK_ROOT}" == /* ]] \
        || die "VM_DISK_DIR must be an absolute path."
    VM_DISK_DIR="${VM_DISK_ROOT%/}/virtual-bmh-disks-${RUN_NAME}"
    resolve_port_state_dir

    # The ports are allocated for create (below, once the tools are known to
    # exist); a pinned --port-offset is only range-checked here.
    PORT_OFFSET_REQUESTED=""
    if [[ -n "${PORT_OFFSET}" ]]; then
        [[ "${PORT_OFFSET}" =~ ^[0-9]+$ ]] && [[ "${PORT_OFFSET}" -lt "${BMH_PORT_SPAN}" ]] \
            || die "--port-offset must be an integer from 0 to $(( BMH_PORT_SPAN - 1 ))."
        PORT_OFFSET_REQUESTED="${PORT_OFFSET}"
        PORT_OFFSET=""
    fi

    if [[ "${DELETE}" == "true" ]]; then
        delete_run_bmhs
        # Only after the deletion and its verification succeeded: a run
        # that still has VMs or an emulator must keep its slot.
        release_port_reservation
        return
    fi
    create_run_bmhs
}

main "$@"
