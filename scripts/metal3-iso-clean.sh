#!/usr/bin/env bash
# metal3-iso-clean.sh -- bound the growth of ironic's virtual-media boot
# ISO cache on the outer cluster's metal3 node (OSAC-7085 hygiene).
#
# WHY THIS EXISTS (2026-12-04 incident): every BMH inspect/provide makes
# ironic build a ~1.4GB boot ISO under the metal3 pod's shared emptyDir
# (html/master_iso_images, hard-linked into html/redfish/boot-<uuid>.iso
# for virtual-media serving). Nothing garbage-collects them. With vcluster
# runs provisioning virtual BMHs continuously (~14 ISOs/hour, more while
# BMHs error-retry), the cache reached 335G in 17 hours, pushed the node
# into DiskPressure and cascaded into run failures (evictions, AAP hook
# timeouts, blocked preflights).
#
# WHAT IT DOES: deletes boot ISOs older than MAX_AGE_MIN (default 120)
# from the CURRENT metal3 pod's metal3-shared emptyDir. In-flight
# operations only need their ISO for the minutes between virtual-media
# insert and boot, so a 2h age threshold is comfortably safe while
# bounding the cache at roughly a day's worst-case churn.
#
# The pod UID is resolved fresh each run (the pod and its emptyDir are
# recreated on reschedule). Node access goes over ssh, directly to
# METAL3_SSH_NODE or through METAL3_SSH_JUMP when set.
#
# Idempotent; safe to run concurrently; nothing else on the node is
# touched. Scheduled by .github/workflows/outer-cluster-hygiene.yml.
#
# Environment:
#   KUBECONFIG      the outer cluster's kubeconfig (required)
#   METAL3_SSH_NODE ssh target of the metal3 node, e.g. core@192.168.161.10
#                   (required)
#   METAL3_SSH_JUMP optional ssh jump host to reach METAL3_SSH_NODE
#                   through, e.g. root@hypervisor.example.com
#   DRY_RUN         1 to only report what would be deleted (default: 0)
#   MAX_AGE_MIN     delete ISOs older than this many minutes (default: 120)

set -euo pipefail

DRY_RUN="${DRY_RUN:-0}"
MAX_AGE_MIN="${MAX_AGE_MIN:-120}"
KUBECONFIG="${KUBECONFIG:?KUBECONFIG is required: point it at the outer cluster kubeconfig}"
METAL3_SSH_NODE="${METAL3_SSH_NODE:?METAL3_SSH_NODE is required: the ssh target of the metal3 node, e.g. core@192.168.161.10}"
METAL3_SSH_JUMP="${METAL3_SSH_JUMP:-}"
export KUBECONFIG

NS="openshift-machine-api"

# Resolve the metal3 pod by name (label lookups match ironic-proxy too).
POD=$(timeout 30 kubectl get pods -n "${NS}" -o name 2>/dev/null \
        | grep -m1 '^pod/metal3-[0-9a-f]' | cut -d/ -f2)
[[ -n "${POD}" ]] || { echo "FATAL: no metal3 pod found in ${NS}" >&2; exit 1; }
UID_=$(timeout 30 kubectl get pod "${POD}" -n "${NS}" \
        -o jsonpath='{.metadata.uid}' 2>/dev/null)
[[ -n "${UID_}" ]] || { echo "FATAL: could not resolve uid of ${POD}" >&2; exit 1; }

SHARED="/var/lib/kubelet/pods/${UID_}/volumes/kubernetes.io~empty-dir/metal3-shared"
echo "metal3 pod: ${POD} (uid ${UID_:0:8}...)"
echo "shared dir: ${SHARED}"

# All work happens on the node; find prints the freed bytes either way.
# Fail fast: an ssh failure aborts with a nonzero exit -- the hygiene
# workflow treats this step as FAILED, never as a silent no-op.
# The remote script receives DRY/AGE/SHARED expanded locally; every other
# $ is escaped so the node's shell expands it.
if [[ -n "${METAL3_SSH_JUMP}" ]]; then
    SSH_CMD=(ssh -o BatchMode=yes -o ConnectTimeout=15 "${METAL3_SSH_JUMP}"
        "ssh -o ConnectTimeout=10 -o StrictHostKeyChecking=no ${METAL3_SSH_NODE} 'sudo bash -s'")
else
    SSH_CMD=(ssh -o BatchMode=yes -o ConnectTimeout=15 "${METAL3_SSH_NODE}" 'sudo bash -s')
fi

if ! "${SSH_CMD[@]}" <<REMOTE
set -uo pipefail
DRY=${DRY_RUN}
AGE=${MAX_AGE_MIN}
SHARED="${SHARED}"
[[ -d "\${SHARED}/html" ]] || { echo "shared html dir missing (pod moved on?) -- nothing to do"; exit 0; }
freed=0
for d in "\${SHARED}/html/master_iso_images" "\${SHARED}/html/redfish"; do
    [[ -d "\$d" ]] || continue
    if [[ "\${DRY}" == "1" ]]; then
        n=\$(find "\$d" -type f -mmin +\${AGE} | wc -l)
        sz=\$(find "\$d" -type f -mmin +\${AGE} -printf '%s\n' | awk '{s+=\$1} END{print s+0}')
        echo "  would delete \${n} file(s) (\$((sz/1024/1024/1024))G) older than \${AGE}m in \$d"
    else
        # master_iso_images: bare-UUID caches (ironic per-instance images),
        # hard-linked into html/redfish/boot-*.iso for virtual media. Both
        # sides must go for the space to free; age is the only safe filter
        # (never by name), so in-flight operations (minutes old) are kept.
        find "\$d" -type f -mmin +\${AGE} -delete 2>/dev/null
        echo "  cleaned \$d (files older than \${AGE}m)"
    fi
done
if [[ "\${DRY}" == "0" ]]; then
    df -h /var | tail -1
fi
REMOTE
then
    echo "FATAL: node unreachable or cleanup failed -- metal3-iso-clean did NOT run" >&2
    exit 1
fi
echo "metal3-iso-clean done (dry_run=${DRY_RUN}, max_age=${MAX_AGE_MIN}m)"
