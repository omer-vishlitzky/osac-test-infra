#!/usr/bin/env bash
# Tests the install-hook evidence in scripts/gather-osac-logs.sh with a stubbed oc.
#
# The apply-ca-bundle / configure-mce hooks and the AAP bootstrap Job die at
# their deadline and teardown destroys their pods, so the gather must write,
# under mgmt-cluster/install-hooks/:
#
#   jobs-all.txt                           every job, status at gather time
#   <ns>__<job>/job.yaml                   the hook job itself
#   <ns>__<job>/events.txt                 the namespace's events
#   <ns>__<job>/pod-<pod>.yaml             the job's pods (matched on UID)
#   <ns>__<job>/pod-<pod>-describe.txt     pod describe incl. Events section
#   <ns>__<job>/pod-<pod>__*__<c>.log      current and previous logs
#   multiclusterengine.txt                 wide snapshot
#   multiclusterengine-<name>.yaml         full object (CLUSTER-SCOPED: no -n)
#   rollout-deploys.txt + deploy-*_*.txt   the operators the hooks drive
#
# multiclusterengine is cluster-scoped: the fixture carries a null namespace,
# which once made the per-object capture vanish silently (the @tsv leading
# tab was stripped by IFS and the guard skipped the object). A password in a
# pod's describe output must also come out redacted.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
COLLECTOR="${SCRIPT_DIR}/../../scripts/gather-osac-logs.sh"

command -v jq >/dev/null || { echo "jq is required to run the collector"; exit 1; }

WORK="$(mktemp -d)"
trap 'rm -rf -- "${WORK}"' EXIT
mkdir -p "${WORK}/bin" "${WORK}/fixtures"
: > "${WORK}/kubeconfig"

cat > "${WORK}/fixtures/jobs.json" <<'JSON'
{"items": [
  {"metadata": {"name": "osac-infra-apply-ca-bundle", "namespace": "osac-infra",
                "uid": "11111111-1111-1111-1111-111111111111"},
   "status": {"failed": 1, "startTime": "2026-12-13T18:30:00Z"}},
  {"metadata": {"name": "osac-aap-bootstrap", "namespace": "ansible-aap",
                "uid": "22222222-2222-2222-2222-222222222222"},
   "status": {"startTime": "2026-12-13T20:04:00Z"}},
  {"metadata": {"name": "unrelated-job", "namespace": "default", "uid": "33333333"}}
]}
JSON

cat > "${WORK}/fixtures/pods-osac-infra.json" <<'JSON'
{"items": [
  {"metadata": {"name": "osac-infra-apply-ca-bundle-7grxb", "namespace": "osac-infra",
                "ownerReferences": [{"uid": "11111111-1111-1111-1111-111111111111"}]},
   "spec": {"initContainers": [{"name": "wait-for-trust-manager"}],
            "containers": [{"name": "apply-ca-bundle"}]}}
]}
JSON

cat > "${WORK}/fixtures/pods-ansible-aap.json" <<'JSON'
{"items": [
  {"metadata": {"name": "osac-aap-bootstrap-9xm5l", "namespace": "ansible-aap",
                "ownerReferences": [{"uid": "22222222-2222-2222-2222-222222222222"}]},
   "spec": {"containers": [{"name": "bootstrap"}]}}
]}
JSON

# Cluster-scoped: no namespace field at all.
cat > "${WORK}/fixtures/mce.json" <<'JSON'
{"items": [{"metadata": {"name": "multiclusterengine"}}]}
JSON

cat > "${WORK}/fixtures/deploys-wide.txt" <<'WIDE'
NAMESPACE      NAME              READY   UP-TO-DATE   AVAILABLE   AGE
keycloak       keycloak-service  0/1     1            0           46m
cert-manager   trust-manager     1/1     1            1           50m
openshift-cnv  unrelated         1/1     1            1           49m
WIDE

cat > "${WORK}/bin/oc" <<'STUB'
#!/usr/bin/env bash
case "$*" in
  *"get jobs -A -o wide"*) printf 'NAMESPACE NAME READY\n'; cat "${FIXTURES}/jobs.json" >/dev/null ;;
  *"get jobs -A -o json"*) cat "${FIXTURES}/jobs.json" ;;
  *"get job osac-infra-apply-ca-bundle -n osac-infra -o yaml"*) echo "job-yaml: osac-infra-apply-ca-bundle" ;;
  *"get job osac-aap-bootstrap -n ansible-aap -o yaml"*) echo "job-yaml: osac-aap-bootstrap" ;;
  *"get events -n osac-infra"*) printf 'LAST SEEN TYPE REASON MESSAGE\n5m Warning BackOff pod restarted\n' ;;
  *"get events -n ansible-aap"*) printf 'LAST SEEN TYPE REASON MESSAGE\n2m Warning Unhealthy readiness probe failed\n' ;;
  *"get pods -n osac-infra -o json"*) cat "${FIXTURES}/pods-osac-infra.json" ;;
  *"get pods -n ansible-aap -o json"*) cat "${FIXTURES}/pods-ansible-aap.json" ;;
  *"get pod osac-infra-apply-ca-bundle-7grxb -n osac-infra -o yaml"*) echo "pod-yaml: osac-infra-apply-ca-bundle-7grxb" ;;
  *"get pod osac-aap-bootstrap-9xm5l -n ansible-aap -o yaml"*) echo "pod-yaml: osac-aap-bootstrap-9xm5l" ;;
  *"describe pod osac-infra-apply-ca-bundle-7grxb -n osac-infra"*)
    printf 'Environment:\n  KEYCLOAK_ADMIN_PASSWORD: super-secret-123\nEvents:\n  Warning  BackOff  5m\n' ;;
  *"describe pod osac-aap-bootstrap-9xm5l -n ansible-aap"*)
    printf 'State: Running\nEvents:\n  Warning  Unhealthy  2m\n' ;;
  *"logs osac-infra-apply-ca-bundle-7grxb -n osac-infra -c apply-ca-bundle --timestamps --tail=500 --previous"*)
    printf 'previous: ERROR: timed out after 300s waiting for deployment/keycloak-service rollout\n' ;;
  *"logs osac-infra-apply-ca-bundle-7grxb -n osac-infra -c apply-ca-bundle --timestamps --tail=500"*)
    printf 'current: ERROR: timed out waiting for deploy/trust-manager\n' ;;
  *"logs osac-infra-apply-ca-bundle-7grxb -n osac-infra -c wait-for-trust-manager --timestamps --tail=500"*)
    printf 'current init: trust-manager ready\n' ;;
  *"logs osac-infra-apply-ca-bundle-7grxb -n osac-infra -c wait-for-trust-manager --timestamps --tail=500 --previous"*)
    printf 'previous init: waiting\n' ;;
  *"logs osac-aap-bootstrap-9xm5l -n ansible-aap -c bootstrap --timestamps --tail=500 --previous"*)
    printf 'previous bootstrap: stuck at controller wait\n' ;;
  *"logs osac-aap-bootstrap-9xm5l -n ansible-aap -c bootstrap --timestamps --tail=500"*)
    printf 'current bootstrap: still waiting\n' ;;
  *"get multiclusterengine -A -o wide"*) printf 'NAME AGE\nmulticlusterengine 50m\n' ;;
  *"get multiclusterengine -A -o json"*) cat "${FIXTURES}/mce.json" ;;
  *"get multiclusterengine multiclusterengine -o yaml"*) echo "mce-yaml: cluster-scoped full object" ;;
  *"get deploy -A -o wide"*) cat "${FIXTURES}/deploys-wide.txt" ;;
  *"describe deploy keycloak-service -n keycloak"*) echo "describe: keycloak-service 0/1" ;;
  *"describe deploy trust-manager -n cert-manager"*) echo "describe: trust-manager 1/1" ;;
esac
exit 0
STUB
chmod +x "${WORK}/bin/oc"

echo "collecting install-hook evidence"
if ! env -i \
  PATH="${WORK}/bin:/usr/local/bin:/usr/bin:/bin" \
  HOME="${WORK}" \
  KUBECONFIG="${WORK}/kubeconfig" \
  FIXTURES="${WORK}/fixtures" \
  OSAC_E2E_OUTPUT_DIR="${WORK}/no-e2e-output" \
  bash "${COLLECTOR}" "${WORK}/collected" > "${WORK}/collected.log" 2>&1; then
  echo "FAIL: the collector failed"
  tail -n 30 "${WORK}/collected.log"
  exit 1
fi

HOOKS="${WORK}/collected/mgmt-cluster/install-hooks"

for f in \
  "jobs-all.txt" \
  "osac-infra__osac-infra-apply-ca-bundle/job.yaml" \
  "osac-infra__osac-infra-apply-ca-bundle/events.txt" \
  "osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb.yaml" \
  "osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb-describe.txt" \
  "osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb__container__apply-ca-bundle__current.log" \
  "osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb__container__apply-ca-bundle__previous.log" \
  "osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb__init__wait-for-trust-manager__current.log" \
  "ansible-aap__osac-aap-bootstrap/job.yaml" \
  "ansible-aap__osac-aap-bootstrap/pod-osac-aap-bootstrap-9xm5l.yaml" \
  "ansible-aap__osac-aap-bootstrap/pod-osac-aap-bootstrap-9xm5l__container__bootstrap__current.log" \
  "ansible-aap__osac-aap-bootstrap/pod-osac-aap-bootstrap-9xm5l__container__bootstrap__previous.log" \
  "multiclusterengine.txt" \
  "rollout-deploys.txt" \
  "deploy-keycloak__keycloak-service.txt" \
  "deploy-cert-manager__trust-manager.txt" \
; do
  [[ -f "${HOOKS}/${f}" ]] || { echo "FAIL: install-hooks/${f} was not collected"; exit 1; }
done

# The cluster-scoped MCE object must be captured in full: the null-namespace
# case used to shift the TSV fields and skip every object.
grep -q "mce-yaml: cluster-scoped full object" "${HOOKS}/multiclusterengine-multiclusterengine.yaml" \
  || { echo "FAIL: the cluster-scoped multiclusterengine yaml was not captured"; exit 1; }

# Only the hook jobs are captured; the unrelated job is not.
[[ -d "${HOOKS}/default__unrelated-job" ]] \
  && { echo "FAIL: an unrelated job was captured"; exit 1; }

# The named operators are in the rollout snapshot.
grep -q "keycloak-service" "${HOOKS}/rollout-deploys.txt" \
  || { echo "FAIL: keycloak-service missing from rollout-deploys.txt"; exit 1; }
grep -q "trust-manager" "${HOOKS}/rollout-deploys.txt" \
  || { echo "FAIL: trust-manager missing from rollout-deploys.txt"; exit 1; }
grep -q "unrelated" "${HOOKS}/rollout-deploys.txt" \
  && { echo "FAIL: an unrelated deployment was kept in rollout-deploys.txt"; exit 1; }

# The hook pod's previous logs hold the deadline evidence.
grep -q "timed out after 300s" \
  "${HOOKS}/osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb__container__apply-ca-bundle__previous.log" \
  || { echo "FAIL: the previous-log deadline line was not collected"; exit 1; }

# The namespace events were captured next to the job.
grep -q "BackOff" "${HOOKS}/osac-infra__osac-infra-apply-ca-bundle/events.txt" \
  || { echo "FAIL: the hook namespace events were not collected"; exit 1; }

# The password in the pod describe output must come out redacted.
if grep -q "super-secret-123" -r "${WORK}/collected"; then
  echo "FAIL: the pod describe password survived redaction"
  exit 1
fi
grep -q "KEYCLOAK_ADMIN_PASSWORD: *REDACTED" \
  "${HOOKS}/osac-infra__osac-infra-apply-ca-bundle/pod-osac-infra-apply-ca-bundle-7grxb-describe.txt" \
  || { echo "FAIL: the password was not redacted in the describe file"; exit 1; }

echo "install-hook gather tests passed"
