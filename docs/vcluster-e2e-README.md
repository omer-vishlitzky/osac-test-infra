# OSAC tests on one shared cluster

## The idea

Today, every test run gets its own whole cluster. This design gives every test
run a small private cluster inside one shared cluster instead.

The runs cannot see each other. Many runs can live on the same big cluster at
the same time.

The big cluster is called the "outer cluster". The private cluster inside it
is called a "vcluster".

## What this repository can do today

The committed flow is:

1. Create a run: `scripts/vcluster-run-setup.sh` makes the run's namespace,
   its vcluster, its Keycloak realm, its Kafka users and its AAP organization.
2. Publish the run's routes before the install:
   `scripts/vcluster-publish-routes.sh RUN --before-install`.
3. Install OSAC into the run with the printed `make install-osac` command,
   then reconcile the routes against the services it created.
4. Finish the run's wiring: `scripts/vcluster-run-postinstall.sh RUN`.
5. Run a suite against the run with `scripts/vcluster-run-suite.sh`, pointing
   `OSAC_REPO` at the osac checkout.
6. Remove the run: `scripts/vcluster-run-teardown.sh`.

All of it needs the outer cluster's shared services already installed.
No run of this flow is recorded in this repository. See
[Results](#results) and [How to measure](#how-to-measure).

## Results

### Reproducible from this repository today

Nothing measured. No run of the committed flow is recorded, in this repository
or in the POC notes, and no committed script collects durations across N runs.
This section states no timing number rather than a wrong one.

When a run is collected with [How to measure](#how-to-measure), put its numbers
here and name the log directory they came from.

Suite results: VMaaS has a historical result only. BMaaS and CaaS have neither
a passing historical result nor a run through the committed flow.

### Historical observations (not reproducible from this repository)

All of these come from runs on the POC node, not from this repository. None is
reproducible from this repository. Keep them as history; do not quote them as
properties of the committed flow.

| Observation | Where it came from | Why it does not carry over |
| --- | --- | --- |
| VMaaS, one run: 126 of 134 tests passed (3 failed, 5 skipped) | `/tmp/opencode/poc/parallel-e2e/valv1-junit.xml` | The XML is outside this repo. The run used `/tmp/opencode/poc/create-run.sh`, an uncommitted copy that differs from `scripts/vcluster-timing/create-run.sh` (it adds `--skip-bmhs` and a longer API warm-up). |
| VMaaS, three runs at once: 378 of 402 collected tests passed (3 failed, 21 skipped) | `q1v1-junit.xml`, `q2v1-junit.xml`, `q3v1-junit.xml` in the same directory | Same POC driver. The three runs shared one node and one checkout. All three were VMaaS. |
| CaaS: 3 collected tests, 2 failed, 1 skipped | `valc1-junit.xml`: both failures are a worker or child BareMetalInstance that did not reach its state (about 390s) | The XML is outside this repo. No CaaS suite result exists through the committed flow. |
| BMaaS: 4 collected tests, all 4 errored in setup | `valb1-junit.xml`: `Tenant tenant1 did not reach ... DEFAULT_NETWORKING_READY` | The XML is outside this repo. No BMaaS suite result exists through the committed flow. |
| Nine runs at once, three per suite | Started on the POC node | No recorded result. The `f1v1/f1b1/f1c1`, `f2*` and `f3*` directories hold create and install logs only, with no suite result. Treat it as attempted, not proven. |

The images in those runs are pinned in `scripts/vcluster-timing/timed-run.sh`
(lines 32-39) to commits `f9b4fcc31`, `2e35492ea`, `c9cb7a2b5` and
`86b327e8d`. None of those commits exists in this repository's history, so the
images cannot be rebuilt from this branch. That is the second reason the
numbers do not carry over.

That script is a lab wrapper: it reads `/tmp/osac-impl` and `/tmp/ti-impl`,
writes under `/tmp/opencode/poc`, and hardcodes the POC domain. It is kept for
reference. Use the committed steps above instead.

## How to run one test

```bash
# Every step talks to the OUTER cluster through KUBECONFIG. The setup prints
# the vcluster kubeconfig it wrote; postinstall takes it as
# VCLUSTER_KUBECONFIG.
export KUBECONFIG=/path/to/outer-kubeconfig
export VCLUSTER_KUBECONFIG=.vcluster-runs/myrunv1/kubeconfig   # the path the setup prints

# Create the run. The name must end in v (VMaaS), b (BMaaS) or c (CaaS)
# before the attempt digit.
bash scripts/vcluster-run-setup.sh myrunv1 \
    --realm-json /path/to/osac/osac-installer/charts/osac-infra/files/realm.json

# Publish the routes before the install (a route may point at a service that
# does not exist yet).
bash scripts/vcluster-publish-routes.sh myrunv1 --before-install

# Run the install command the setup printed. It sets KUBECONFIG to the
# vcluster for that one command and takes REMOTE_KUBECONFIG, CLUSTER_DOMAIN
# and AAP_LICENSE_FILE. Then reconcile the routes against the services the
# install created, and finish the wiring.
bash scripts/vcluster-publish-routes.sh myrunv1
bash scripts/vcluster-run-postinstall.sh myrunv1

# Run the suite. OSAC_REPO is the osac checkout that holds tests/e2e/ and
# the .bin/osac CLI the suites use.
OSAC_REPO=/path/to/osac bash scripts/vcluster-run-suite.sh myrunv1 vmaas/sanity

# Remove the run. The outer cluster stays.
bash scripts/vcluster-run-teardown.sh myrunv1
```

`vcluster-run-suite.sh` takes the run name and an optional suite directory
(`vmaas/sanity` by default; `caas/sanity` and `bmaas/sanity` work too). It
reads the run's kubeconfig from `.vcluster-runs/<run>/kubeconfig` -- the file
the setup writes -- and derives the domain, the Keycloak credentials, the CI
certificate authority and the route hostnames from the outer cluster.
`OSAC_REPO` is required: it names the osac checkout whose `tests/e2e/` suites
run and whose `.bin/osac` is the CLI. Arguments after the suite directory go
to pytest. `docs/vcluster-run-setup.md` has the full variable table.

`scripts/vcluster-timing/` stays POC-only and is not part of the committed
flow: those scripts read `/tmp/ti-impl` and `/tmp/osac-impl`, write under
`/tmp/opencode/poc`, hardcode the POC domain and read `kubeconfig-local`, a
file only the POC's `create-run.sh` writes. Keep them for reference.

## How to measure

The script `scripts/vcluster-phase-report.py` reads timestamped logs of the
setup and install steps and prints one duration per phase and the p50/p95
across runs. Run the load levels 1, 3, 6 and 9, as separate sessions:

```bash
export KUBECONFIG=/path/to/outer-kubeconfig
REALM=/path/to/osac/osac-installer/charts/osac-infra/files/realm.json
RUN_DIR="runs/$(date -u +%Y-%m-%d)"
mkdir -p "${RUN_DIR}"

stamp() {
    while IFS= read -r line; do
        printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${line}"
    done
}
set -o pipefail

# One log per run per step. Keep the timestamp prefix.
bash scripts/vcluster-run-setup.sh myrunv1 --realm-json "${REALM}" \
    2>&1 | stamp > "${RUN_DIR}/myrunv1-setup.log"

# Run the install command the setup printed through the same filter:
#   <setup's make install-osac command> 2>&1 \
#       | stamp > "${RUN_DIR}/myrunv1-install.log"

python3 scripts/vcluster-phase-report.py "${RUN_DIR}"
```

`--json` prints the same data for a spreadsheet. `--markers` lists the exact
lines the report looks for and the script that prints each one. A phase whose
start or end line is missing from a run is reported as missing for that run,
never estimated.

`--kubeconfig` answers a question the logs cannot: how much of the install is
the AAP. The install log spans Helm's first and last lines, so the post-install
hooks and the rollout arrive as one number; on an upgrade Helm prints the
release line at the end, which makes `install: helm` read near zero. Point the
report at the run's vcluster instead and it reads the Helm hook Job objects in
the `osac` namespace with `kubectl`, reporting each Job's `status.startTime`,
`status.completionTime` (or now, while the Job is still running) and the
duration:

```bash
python3 scripts/vcluster-phase-report.py "${RUN_DIR}" \
    --kubeconfig .vcluster-runs/myrunv1/kubeconfig-local
```

Repeat `--kubeconfig` for each run, or pass a directory: either a directory of
kubeconfig files or a runs directory such as `.vcluster-runs`, which holds one
subdirectory per run. When a run directory has both `kubeconfig` (the
in-cluster address) and `kubeconfig-local` (127.0.0.1 and a port-forward), the
report takes `-local`; start the port-forward first.

Each hook Job appears as `hook: <job-name>`. `install: hooks total` spans the
earliest hook start to the latest hook completion, and `install: bootstrap` is
`osac-aap-bootstrap` on its own. `install: helm` is unchanged and contains the
hooks, so compare the two rather than adding them. If kubectl is missing or the
vcluster API does not answer, the report prints a warning and keeps the
log-based phases.

Record for every load level (1, 3, 6 and 9 concurrent runs):

- **Hook time.** `install: hooks total` and `install: bootstrap` from
  `--kubeconfig`, read before the run is torn down: the Jobs go with the
  vcluster.
- **Time to first test.** The first test's `timestamp` in the run's JUnit XML
  (pass `--junitxml PATH` to `vcluster-run-suite.sh`), minus the run's first
  setup line (`Checking outer cluster connectivity...`).
- **Total wall time.** Setup start to the last timestamped line of the suite
  log (stamp it the same way as the setup log).
- **Memory per run.** Sum of `containers[].usage.memory` for the pods in
  `vc-<run>`, from the metrics API
  (`/apis/metrics.k8s.io/v1beta1/namespaces/vc-<run>/pods`). This is the
  kubelet's usage figure, a proxy for working set; the summary API's
  `workingSet` number is not exposed by the metrics API. Take the sample
  during the suite run, and say when you took it.
- **Which log file each number came from.** Keep the logs; they are the
  evidence.

Put the summary in this section and the raw logs outside the repo (they carry
realm and route names).

## Limitations

- **The shared AAP sets the concurrency ceiling.** Three concurrent runs (all
  VMaaS) is the largest load this branch has carried to a suite result. In the
  POC's nine-run attempt, concurrent installs flooded the shared AAP and its
  bootstrap hooks missed their deadlines. Do not treat 9 as supported.
- **No CI job runs many suites at once.** The scripts are the start of one.
- **No nightly reset of the outer cluster.** Old runs and leftover AAP
  organizations stay until someone removes them.
- **The vcluster API has no route.** Runners start their own port-forward,
  which works but is a workaround.
- **The install needs the osac PR branch** (osac#2566). On osac main the
  `vcluster-ci` profile and the keys the overlay sets do not exist.
- **The teardown leaves the AAP organization** and the objects the tests create
  in the outer cluster. See `docs/vcluster-run-setup.md`, "Known gaps".
- **The measurement harness has no recorded run yet.** Until it has one, this
  README has no timing numbers.

## The three parts

1. **The osac repo** (PR #2566). It has the fixes that make OSAC itself work
   inside a vcluster. It also has the test changes that let the test suites
   talk to the right cluster.
2. **The osac-test-infra repo** (PR #854). It has the scripts that make and
   remove runs. It also has the AAP and Keycloak setup for each run.
3. **The outer cluster.** It holds the things every run shares: the AAP, the
   user login (Keycloak), the message bus (Kafka), the databases, the vault.
   For BMaaS it also has the bare metal parts (Ironic). For CaaS it also has
   the hosted cluster parts (MCE, HyperShift, assisted service) and the DNS
   server (BIND).

## Background: the bugs the POC found (all fixed)

1. **CaaS: cross-cluster ownerReferences.** The operator creates the InfraEnv
   on the outer cluster and marks it as owned by the ClusterOrder. But the
   ClusterOrder lives in the vcluster. The outer cluster does not know it, so
   its garbage collector deletes the InfraEnv every 30 seconds. No worker ever
   joins the hosted cluster because of this.
2. **CaaS: the guest ingress VIP range cannot be set.** The chart had no key
   for it, so the hosted cluster job failed at the external access step.
3. **BMaaS: tenant setup is not idempotent in the vault.** The tenant
   reconciler failed to store the break-glass credentials when the vault paths
   already existed. The error was swallowed as "vault operation failed". The
   tenant never finished, and the tests hung at setup.
4. **The vault setup ran twice and crashed.** The second pass saw "this locker
   is already taken" and gave up. It now treats that as done and shows the real
   error in the log.

## Where the commits are

- osac PR #2566, branch `vcluster-e2e`: the OSAC fixes, the suite changes,
  the DNS driver, the CaaS profile.
- osac-test-infra PR #854, branch `vcluster-e2e`: the run scripts, the
  teardown, the timing tools.

Every commit says what problem it fixes and what it changes. Read the commit
list top to bottom to see the whole story.
