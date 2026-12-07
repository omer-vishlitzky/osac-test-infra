#!/usr/bin/env bash
# ironic-node-sweep.sh -- delete ironic nodes orphaned by force-finalized
# BMH deletions (OSAC-7085 hygiene).
#
# WHY THIS EXISTS (2026-12-04 incident): a hosts namespace stuck
# Terminating gets its BMH finalizers stripped so the run can be torn
# down (the operator that owns them lives inside the run's vcluster and
# may already be gone). A finalizer-stripped BMH disappears from the
# cluster but its ironic node stays registered forever -- with its MAC
# and BMC port. The virtual-BMH MAC scheme (52:54:00:bb:cc:<vm-suffix>)
# derives its last byte from a random VM name suffix, so a later run can
# draw the same suffix and its BMH registration is rejected: "MAC address
# ... conflicts with existing node <old-run>~bmh-<old-run>-<suffix>".
# Nothing else cleans these: the baremetal-operator only manages nodes
# that still have a BMH object.
#
# WHAT IT DOES: an ironic node is deleted only when ALL of these hold:
#   1. no live BareMetalHost references its BMC host:port (BMH
#      spec.bmc.address is the source of truth for "someone owns this");
#   2. power_state is None (its BMC is unreachable -- the VM is gone);
#   3. provision_state is manageable/available/enroll/error (never
#      active work).
#   There is deliberately NO maintenance-flag condition: maintenance is
#   set by the baremetal-operator of the run that owned the node, and a
#   node orphaned by run teardown has no operator left to set it
#   (live-verified 2026-12-07: a b02 generation's error-state node and
#   two enroll-state nodes with maintenance unset survived the sweep and
#   blocked the next b02 incarnation's BMH registration for 40 minutes
#   -- same MAC-suffix collision as the 2026-12-04 incident). "No live
#   BMH references the endpoint" plus "BMC unreachable" is the orphan
#   definition; the error state is a failed deprovision, and a node
#   being actively worked on always has a live BMH referencing it.
# Ironic API credentials come from the metal3-ironic-password secret;
# requests run inside the metal3 pod's ironic container.
#
# Idempotent; safe to run concurrently with provisioning (a node being
# actively used by a live BMH is never matched, whatever its state).
# Scheduled by .github/workflows/outer-cluster-hygiene.yml.
#
# Environment:
#   KUBECONFIG  the outer cluster's kubeconfig (required)
#   DRY_RUN     1 to only report what would be deleted (default: 0)

set -euo pipefail

DRY_RUN="${DRY_RUN:-0}"
KUBECONFIG="${KUBECONFIG:?KUBECONFIG is required: point it at the outer cluster kubeconfig}"
export KUBECONFIG
NS="openshift-machine-api"

POD=$(timeout 30 kubectl get pods -n "${NS}" -o name | grep -m1 '^pod/metal3-[0-9a-f]' | cut -d/ -f2)
[[ -n "${POD}" ]] || { echo "FATAL: no metal3 pod" >&2; exit 1; }
USER_=$(timeout 30 kubectl get secret metal3-ironic-password -n "${NS}" -o jsonpath='{.data.username}' | base64 -d)
PASS_=$(timeout 30 kubectl get secret metal3-ironic-password -n "${NS}" -o jsonpath='{.data.password}' | base64 -d)
[[ -n "${USER_}" && -n "${PASS_}" ]] || { echo "FATAL: no ironic credentials" >&2; exit 1; }

# All work in one python process: fetch BMHs and ironic nodes, decide,
# delete. Credentials and pod name are passed via environment to keep
# them off the command line.
METAL3_POD="${POD}" IRONIC_USER="${USER_}" IRONIC_PASS="${PASS_}" DRY_RUN="${DRY_RUN}" python3 - <<'PYEOF'
import json
import os
import subprocess
import sys
import urllib.parse

pod = os.environ["METAL3_POD"]
user, pwd = os.environ["IRONIC_USER"], os.environ["IRONIC_PASS"]
dry = os.environ["DRY_RUN"] == "1"
ns = "openshift-machine-api"


def curl_ironic(path):
    """curl the ironic API from inside the metal3 pod's ironic container."""
    r = subprocess.run(
        ["kubectl", "exec", "-n", ns, pod, "-c", "metal3-ironic", "--",
         "curl", "-sk", "-m", "20", "-u", f"{user}:{pwd}",
         f"https://localhost:6385{path}"],
        capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError(f"ironic curl failed: {r.stderr[:200]}")
    return json.loads(r.stdout)


def endpoint_of(url):
    """host:port of a BMC URL; '' when unparseable. Handles both shapes:
    ironic driver_info.redfish_address ('http://192.168.161.1:8120') and
    BMH spec.bmc.address ('redfish-virtualmedia+http://...:8114/redfish/...')."""
    try:
        u = url.split("+", 1)[-1] if "://" not in url[:30] else url
        p = urllib.parse.urlparse(u if "://" in u else "http://" + u)
        if not p.hostname:
            return ""
        port = p.port or (443 if p.scheme == "https" else 80)
        return f"{p.hostname}:{port}"
    except Exception:
        return ""


# 1. Endpoints owned by live BMHs (any state) -- these are never touched.
bmhs = json.loads(subprocess.run(
    ["kubectl", "get", "bmh", "-A", "-o", "json"],
    capture_output=True, text=True, timeout=60).stdout)
live = set()
for b in bmhs.get("items", []):
    ep = endpoint_of((b.get("spec") or {}).get("bmc", {}).get("address", ""))
    if ep:
        live.add(ep)

# 2. Ironic nodes with their BMC endpoint, power, maintenance, state.
nodes = curl_ironic("/v1/nodes/detail?limit=1000").get("nodes", [])
stale, kept = [], []
for n in nodes:
    di = n.get("driver_info", {}) or {}
    ep = endpoint_of(di.get("redfish_address") or di.get("ipmi_address") or "")
    rec = (n["uuid"], ep, n.get("power_state"), n.get("maintenance"), n.get("provision_state"))
    referenced = ep and ep in live
    if (not referenced and n.get("power_state") is None
            and n.get("provision_state") in ("manageable", "available", "enroll", "error")):
        stale.append(rec)
    else:
        kept.append(rec)

print(f"ironic nodes: {len(nodes)} total, {len(live)} live BMH endpoint(s), "
      f"{len(stale)} stale")
for rec in kept:
    if rec[1] and rec[1] not in live:
        print(f"  kept (in use or active): {rec[0][:8]} {rec[1]} pwr={rec[2]} maint={rec[3]} prov={rec[4]}")

deleted = 0
failed = 0
for uuid, ep, _, _, _ in stale:
    print(f"  {'would delete' if dry else 'deleting'} {uuid[:8]} ({ep or 'no endpoint'})")
    if not dry:
        r = subprocess.run(
            ["kubectl", "exec", "-n", ns, pod, "-c", "metal3-ironic", "--",
             "curl", "-sk", "-m", "20", "-u", f"{user}:{pwd}", "-X", "DELETE",
             "-o", "/dev/null", "-w", "%{http_code}",
             f"https://localhost:6385/v1/nodes/{uuid}"],
            capture_output=True, text=True, timeout=60)
        code = r.stdout.strip()
        if code in ("204", "404"):
            deleted += 1
        else:
            failed += 1
            print(f"    DELETE http {code}: {r.stderr[:120]}", file=sys.stderr)
print(f"ironic-node-sweep done (dry_run={dry}): {deleted} deleted, {failed} failed")
if failed:
    sys.exit(1)
PYEOF
