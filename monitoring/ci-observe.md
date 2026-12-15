# ci-observe operator reference

This is the operator reference for ci-observe, the telemetry path that records OSAC E2E runs.
For an introduction, start with [ci-observe/README.md](ci-observe/README.md).
The dated status log is [ci-observe-changelog.md](ci-observe-changelog.md).

## Scope

ci-observe collects test phases, Go service requests and selected cluster evidence for E2E runs,
and it answers questions about the E2E and integration runs from its own stores.
A pytest plugin supplies test context, Beyla observes Go requests, and OpenTelemetry Collector Contrib collects and forwards the data
(see [Live telemetry push](#live-telemetry-push)).

The stores are ci-observe's own schemas. The workflow exporter
(`workflow-exporter.py`) keeps the 30-day job history in its SQLite database
and archives beside it `trends.db` — suite runs and their job timelines, test
results, the span rollup, error signatures, root-cause ids and the alert
record — and `prs.db`, the pull request history. The rollups write them —
hourly `ci_observe_trends.py`, `ci_observe_spans.py` and
`ci_observe_logs.py`, the minute-cadence `ci_observe_alerts.py`, and the
ten-minute pull request backfill `ci_observe_prs.py`. The exporter serves everything over its
JSON API (`/api/ci-observe/*`, the insight documents from
`ci_observe_insights.py` and the pull request documents from
`ci_observe_prs.py`); the Grafana pages and the MCP server read that API and
nothing else.

The central backend is Grafana's `otel-lgtm` image: Grafana with Tempo, Loki and Prometheus.
It runs on `osac-ci-1`, the single monitoring host, next to the Tempo 2.10 instance that holds the newer traces.
Retention, per store, is stated once in [`ci-observe/model.md`](ci-observe/model.md#data-limits) (Data limits): the suite-run archive and the pull request history keep 90 days, traces, cluster data and the GitHub artifact keep 30.

## Current validation

The supplied OpenShift cluster is reachable through `~/.kube/full.kubeconfig`.
It runs OSAC in `osac-e2e-ci`. Its RHEL CoreOS 5.14 kernel exposes readable BTF, tracefs and disabled lockdown.
Those checks establish prerequisites; only a successful Beyla attachment proves runtime collection.

The unmodified invalid-token E2E passes against that cluster.
It intentionally receives an unauthenticated RPC, so request errors and native test results must stay separate.

## Ownership and safety

Collectors use the dedicated `ci-observability-canary` namespace and their own service accounts.
They read selected workloads and never restart OSAC or alter node security settings.
Host process access is limited to the approved eBPF collector inside the OpenShift guest.
The bare-metal runner receives no privileged observer.

Local listeners bind to loopback. Raw captures and authentication material stay outside Git.
Application logs stay private until the approved redaction and scanning path accepts them for publication.
Exactly two long-lived secrets are scrubbed from telemetry (the registry pull secret and the
AAP license); raw parameter values, exception text and command lines are kept on purpose for
debuggability, per the user decision recorded in the collector config.

## Evidence rules

- GitHub owns job conclusions. A local capture has its own identity and no invented GitHub job.
- Native reports own test outcomes. An RPC error can be an expected assertion in a passing test.
- A capture groups an observation window. Trace context or explicit resource IDs establish causal links.
- Missing sources, interrupted intervals and refused exports are visible gaps.
- Shared fixture work is counted once. Overlapping phases are never added to wall-clock time.
- Human durations use fixed minutes with two decimals. JSON preserves unrounded values.
- An interrupted import remains partial. Restarting a backend does not justify silently importing everything twice.

## Cancellation semantics

A forwarded SIGINT or SIGTERM decides the observed run's exit code: 128 plus that signal,
even when the test command handled the signal and exited zero. CI therefore sees the
cancellation instead of a fake native success. The child's own signal mask and dispositions
stay untouched. A child still running past the escalation delay after the first forwarded
signal is killed with SIGKILL; descendants that ignore a forwarded signal while their
leader already exited are not reaped, and that gap is accepted.


## Live telemetry push

Every standard full-install E2E run records by default: VMaaS, BMaaS and
CaaS in both repositories, for pull request, merge queue, scheduled and
manual runs. Netris, stretched, agentless and full-regression workflows do
not have capture wired, so they cannot record yet. The workflow deploys the
collector gateway into the cluster it tests, and the gateway streams every signal
(pytest and Beyla traces, cluster logs, kubelet metrics, stamped with the
capture identity) live to the central backend while the test runs:

- The runners push to `https://osac-ci-1.redhat.com` (port 443): an HAProxy
  SNI route for that hostname forwards to Caddy, which terminates TLS with
  its internal CA and enforces HTTP basic auth, and proxies the host
  otelcol-router service on `127.0.0.1:14318`. The router
  (`otelcol-router.service`, a plain systemd system service running
  `otelcol-contrib` — not a container) splits the pushes by signal: traces
  to the Tempo 2.10 backend on `127.0.0.1:14418`, logs and metrics to the
  LGTM bundle's OTLP receiver on `127.0.0.1:4318`. It runs on the host on
  purpose: rootless podman (pasta) cross-container networking silently ate
  OTLP in earlier container-based router attempts, so the whole routing
  path stays on loopback TCP. Its files live in this repository
  (`monitoring/config/ci-observe/otelcol-router/`) and are deployed as root
  by `monitoring/scripts/deploy-otelcol-router.sh`; central Prometheus
  scrapes its self-metrics on `127.0.0.1:18888` so a dropped signal is
  visible. Collectors set `insecure_skip_verify` for the
  internal CA certificate; mounting the CA into the gateway pod for real
  verification is a follow-up.
- The credential (username `ci-observe`) lives in the
  `CI_OBSERVE_OTLP_PASSWORD` secret of the `osac` and `osac-test-infra`
  repositories; the callers pass it to the reusable workflows as
  `ci-observe-otlp-password`, and the capture action renders it into the
  gateway as a precomputed `Authorization` header. An empty password or
  endpoint degrades to running the test without telemetry — never an
  unauthenticated push. Every caller of the capture-wired full-install
  workflows passes the secret: the suite callers (full install, pull
  request and merge queue) and the named installs (`e2e-vmaas-prod-install-caller.yml`,
  `e2e-vmaas-staging-install-caller.yml`, `e2e-vmaas-chart-packaging-smoke-caller.yml`,
  `e2e-vmaas-ci-large-caller.yml`). A caller that omits it still runs the
  tests but records nothing, which reads as "Recorded: No" on the entry
  page.
- The capture action does not upload telemetry to GitHub. The separate failure
  gather step still uploads a redacted artifact. A telemetry failure never
  changes the test result.

Every captured signal carries run identity and test selection as `osac.ci.*`
resource attributes. The fields distinguish requested refs, resolved source
SHAs, deployment image refs, runtime image IDs and pytest selection:

| Attribute | Meaning |
| --- | --- |
| `test_ref` | The osac ref the caller requested. It can be a branch name (`main` on schedules) or a commit SHA; a moving ref can advance between dispatch and checkout, so this alone does not prove what ran. |
| `test_sha` | The exact commit the osac test source checkout resolved (the overlay step's `git rev-parse HEAD` after `checkout FETCH_HEAD`). A 40/64 lowercase hex SHA or `unknown`; never the requested ref. |
| `test_infra_ref` | The test-infra ref the caller requested. `unspecified` when the caller did not request one. |
| `test_infra_sha` | The workspace commit whose five harness files (the capture action, the capture supervisor and the three collector configs) are tracked at HEAD and byte-identical to the copies this job runs. `unknown` when any check fails. |
| `test_infra_workflow_sha` | `job.workflow_sha`: the commit of the reusable workflow file that defines the `e2e` job. |
| `test_suite` | The exact pytest path arguments the test command ran, e.g. `tests/e2e/vmaas/ tests/e2e/references/`; `tests/e2e/` when no suite was selected. `unknown` when the caller reported no selection. |
| `test_filter` | The exact pytest `-k` expression, or `none` when the run passed no filter. |
| `test_marker` | The exact pytest `-m` expression, or `none` when the run passed no marker. |
| `osac_images` | The Deployment spec image refs (including mutable tags) requested for the OSAC workloads. This existing attribute is unchanged. |
| `osac_image_ids` | Runtime IDs from the Running pods of the namespace's Deployments, plus `=unknown` entries for expected containers without enough IDs. A truncated list ends in `...[truncated]`. |
| `osac_image_ids_complete` | `true` only when every desired replica had an image ID and the list was not truncated. `false` marks missing IDs or truncation; `unknown` marks an unavailable query. |
| `workflow`, `run_attempt` | GitHub workflow name and attempt number. |

The source- and image-identity values answer different questions, and none
stands in for another:

| Value | Kind | What it proves | What it does not prove |
| --- | --- | --- | --- |
| `test_ref` | requested ref | What the caller asked to test | Which commit actually ran |
| `test_sha` | resolved SHA | Which osac commit the overlay checkout resolved and the tests ran from | Which test-infra harness wrapped the run |
| `test_infra_ref` | requested ref | Which harness ref the caller asked for (often `unspecified`) | Which harness commit ran |
| `test_infra_sha` | resolved SHA | The harness files this job runs are byte-identical to this commit's | That the whole checkout matches (the overlay replaces `tests/`); which workflow file called the action |
| `test_infra_workflow_sha` | resolved SHA | The commit of the reusable workflow file that defines this job | The checkout SHA of any repository |
| `osac_images` | image refs | What the Deployment specs asked the cluster to run | What image bytes the kubelet actually pulled |
| `osac_image_ids` | runtime IDs | What the kubelet reports running, per deployment container | That the spec refs were honored (a mutated tag can differ) |

GitHub defines [`job.workflow_sha`](https://docs.github.com/en/actions/reference/workflows-and-actions/contexts#job-context)
as the SHA of the workflow file that defines the current job. The same
documentation shows a reusable workflow using `job.workflow_sha` and
`job.workflow_repository` to check out its own source. These full-install
files define the `e2e` job and declare `workflow_call`, so this is the called
reusable workflow's SHA, not the caller's SHA. GitHub also documents that a
same-repository `./.github/workflows/...` call uses the caller's commit for
the called file. In this repo the checkout step uses `job.workflow_sha` as
its same-repository fallback. `github.workflow_sha` and `GITHUB_WORKFLOW_SHA`
describe the workflow run; `GITHUB_SHA` describes the triggering event. None
proves which alternate test-infra checkout ran.

The action records `git rev-parse HEAD` from the workspace its local
action and scripts run in, but only after `git cat-file -e HEAD:<path>`
proves every one of the five harness files is tracked at HEAD and `git
diff --quiet HEAD` proves the worktree copies are byte-identical: `git
diff` alone reports no difference for a path HEAD does not contain, which
would claim a commit that never had the running file. The overlay step's
`tests/` replacement never matters because only the five harness paths
are checked. Missing git, a dirty worktree or an untracked replacement
all keep the conservative `unknown`. (Precision note: `git update-index
--assume-unchanged` or `--skip-worktree` could make a modified harness file
look clean to `git diff`; the CI checkout never sets those flags, so the
proof holds there.) On scheduled runs the checkout
defaults to `job.workflow_sha`, so `test_infra_sha` and
`test_infra_workflow_sha` are expected to match there; on this repo's PR
flows the checkout is the test-infra PR head, and the two SHAs differ by
design.

`osac_images` and `osac_image_ids` answer different questions. The first
keeps the requested Deployment spec refs, including mutable tags. The second
reads `.status.containerStatuses[].imageID` only from Running pods owned by a
Deployment in the observed namespace, the same Deployments `osac_images`
lists. The namespace is the population because OSAC sets no label shared by
all of its Deployments: the fulfillment services carry `app=<name>`, the
operator workloads carry `app.kubernetes.io/instance=osac`, and the Ansible
Automation Platform workloads carry `app.kubernetes.io/name`. It compares
those IDs with every declared Deployment container and its desired replica
count. Init containers are not entries: they exit before the main containers
run, so their IDs describe a start step, not the workload. Missing IDs appear
as `deployment/container=unknown`; the completeness attribute is false. The
helper preserves underscores, rejects unsafe image ID characters and hostile
deployment names (degrading the
whole value to `unknown`) instead of rewriting them, sorts the mappings
and caps the value at 4 KiB. If the cap cuts the list, `...[truncated]`
marks the end and completeness stays false. A scaled-to-zero Deployment
records `=unknown` for its containers: it declares no running replica,
so no runtime image evidence exists. Kubernetes formats `imageID` by runtime; it is
often a pullable digest reference, but the attribute preserves the reported
ID rather than claiming every runtime returns a registry digest.

The suite, filter and marker stay unindexed resource attributes. The
recorded suite is the exact path list pytest received, computed in each
workflow's resolve step from the same effective suite and marker the test
steps read, including the `references/` addition a marker triggers for
vmaas, bmaas and the caas/caas-regression directories (the
`monitoring/tests` suite pins the recorded selection to the test steps'
own computation). Values are rendered as JSON-quoted YAML strings with
`$` defused, so a custom expression remains exact without changing the
test command. Suite values over 256 UTF-8 bytes and filters or markers
over 512 UTF-8 bytes become `unknown`; CI emits a warning. Empty filter
or marker values become `none` (the wired callers pass them only when
the command really ran without `-k`/`-m`); an empty suite selection
means no selection was reported and records `unknown`. Local captures
use `local` for the suite, `none` for filter and marker, and `unknown`
for `test_sha` and the workflow SHA: a local run wraps an arbitrary
command with no osac checkout to resolve.

The standard full-install flows record:

| Flow | `test_suite` | `test_filter` | `test_marker` |
| --- | --- | --- | --- |
| VMaaS PR, merge queue and schedule | `tests/e2e/vmaas/ tests/e2e/references/` | `none` | `not requires_caas and not requires_bmaas` |
| CaaS PR and merge queue | `tests/e2e/caas/sanity/` | `none` | `sanity` |
| CaaS schedule | `tests/e2e/caas/ tests/e2e/references/` | `none` | `sanity or regression or requires_caas or reference_common` |
| BMaaS PR and merge queue | `tests/e2e/bmaas/sanity/` | `not TestBmaasNetworking` | `none` |
| BMaaS schedule | `tests/e2e/bmaas/serial/` | `not TestBmaasNetworking` | `none` |

Workflow dispatch records the effective suite and exact filter and marker
inputs selected for that run. VMaaS records the resolved tier fallback, if a
requested tier contains no tests. If the coordinator cannot determine a
value, it uses a non-empty `unknown` or `none` value because the collector
rejects empty resource attributes. Invalid refs and SHAs become `unknown`
whole, never a mangled value.

These identity attributes are wired end to end, but only a live E2E run
checks the full path: workflow inputs, test checkout, workspace Git metadata,
and cluster queries. Standard VMaaS, BMaaS and CaaS full-install runs record
by default in every trigger. The E2E run page should show: `test_ref` equal to the requested ref, `test_sha`
matching the osac commit the run's overlay step logged, `test_infra_sha`
matching the merged test-infra commit (equal to
`test_infra_workflow_sha` on a scheduled run), `test_suite` naming every
path the pytest log collected, and `osac_image_ids` populated with
`osac_image_ids_complete=true`.

The `ci-observe-sync.yml` workflow is no longer scheduled: live pushes made
it unnecessary for new runs, and its 15-minute backend restart would drop
in-flight live-ingest batches. It remains dispatchable by hand to backfill
historical `ci-observe-capture-*` artifacts:

1. `ci-observe.py up` ensures the pinned LGTM stack is running.
2. `ci-observe.py sync` downloads new artifacts from `osac-project/osac` and
   `osac-project/osac-test-infra` through the authenticated `gh` CLI and
   imports them.
3. Each repository's sync report is posted to the job summary.

With the schedule gone, the backend's own config
(`monitoring/config/ci-observe/lgtm-overrides/`) had no deploy path left;
`ci-observe-backend.yml` fills that gap: on a push to main touching
`monitoring/config/ci-observe/**` (or a manual dispatch) it runs exactly the
sync workflow's vault-auth and `ci-observe.py up --quadlet` steps on the
monitoring-central runner, and nothing else. It deliberately has no
schedule, for the same batch-dropping reason.

The capture action verifies delivery after the test: it reads the gateway
collector's self-metrics through the same port-forward the deploy step
opened (one forward for `:4317` and `:8888`), and reports a warning when
telemetry was requested but never reached the central backend (deployment
failed, input was refused, batches could not be queued, or the exporter
queue was still busy when a bounded wait expired). Send failures are
information: the exporter retries them. Residue in the queue is reported as
in flight, not as a verdict. The step always exits 0 and has
`continue-on-error: true`, so it is loud but never gating: the job result
and the test's own exit code stay unchanged.

The action also posts one `osac_ci_capture_info` metric after deploy and
again during verify, but only when the gateway actually deployed: both
posts require `CI_OBSERVE_DEPLOYED=1` and no deploy-failure marker. A failed
deploy posts nothing, because the run is a no-telemetry run and a registry
capture with no data would read as a capture that lost its telemetry. The
payload is value 1, the capture id as the resource attribute, and the run
identity (`ci_run_id`, `ci_run_attempt`, `ci_suite`, `ci_pr`,
`ci_workflow`, the refs and SHAs, and the test selection) as datapoint
attributes. It posts to `https://osac-ci-1.redhat.com` on 443, the runner-reachable HAProxy route to the central ingest vhost; runners cannot reach the vhost's own port. Those identity attributes stay on this one series; the resource
processor never promotes them globally. A failed post is a warning. The
central registry then knows the capture exists even when its traces and
logs arrive late or not at all.

The backend uses the persistent state directory `~/monitoring/ci-observe` and
fixed loopback ports: UI 3300, OTLP 4318, Tempo 3200, Loki 3100 and Prometheus
9092. The other ports on that machine are taken: 3000 the deployed Grafana,
3443 Caddy (whose ci-observe OTLP ingest vhost listens on 4319), 9090 cockpit,
9091 central Prometheus, 9093 Alertmanager, 9100 node-exporter, 9102
org-runner-exporter, 9103 the workflow exporter, 9104 haproxy-exporter, 9105
the ci-observe MCP server, 14318 and 18888 the otelcol router (OTLP and
self-metrics), and 3210 with 14418 the Tempo 2.10 backend (API and OTLP). The
deployed Grafana runs with host networking, so its provisioned `CI Observe
Traces`, `CI Observe Logs` and `CI Observe Metrics` datasources reach those
ports directly.

Traces are the exception to that single-backend picture: since the
2026-11-01 cutover, new traces go to a separate Tempo 2.10 container
(`monitoring/quadlet/ci-observe-tempo210.container`, API on 3210, OTLP on
14418, deployed by `monitoring-setup.sh`), because Tempo 3.1.1 in the LGTM
bundle has a TraceQL search bug (grafana/tempo#8054) that returns only
about two thirds of the matching spans. The `CI Observe Traces` datasource
points at Tempo 2.10 (3210); the bundle's Tempo 3.1.1 keeps serving port
3200 as the read-only `CI Observe Traces Archive` datasource for traces
ingested before the cutover. The deployed Grafana must stay on v13 or
newer: v12's Tempo datasource plugin does not support backend TraceQL
search against Tempo 2.10, which the CI Observe dashboard's panels depend
on.

Sync failures fail the workflow. A silent broken sync is worse than a red
schedule. Cached artifact ZIPs and extracted captures older than 14 days are
pruned after each run: the data already lives in the backend, and the sync
window is 24 hours, so nothing a sync still matches is ever deleted.

## The MCP tools

The MCP server (`ci_observe_mcp.py`, loopback `:9105`, published through the
relay at `/mcp`) turns the exporter's documents into 22 typed questions. It
reads only the exporter's JSON API and writes nothing. Every answer carries
its rows (at most 20; an answer that was cut says so, the list tools hand a
`next_page` cursor, and `pull_request_detail` carries the whole attempt
list), `rows_total`, the question they answer — the
population and the window — the document's notes and about row,
`grafana_url`, the page that shows the same rows over the same window, and
`api_url`, the exporter request behind them.

The window is the pages' own contract, refused rather than clamped. The
population tools take `suite`, `trigger` and `repo` (each one value or
`all`, the value the across-runs pages open on) and `days` (1 to 90; 30 for
`list_runs`, whose job history keeps 30 days), plus an optional `end`: a UTC
date or time naming a past moment the window ends at, refused when it is in
the future or reaches past the store's retention. The question spells the
population out — a trigger answers as "pull requests (presubmit)", "the
merge queue" or "periodics (scheduled)", never as GitHub's enum word. Every
metric answer also carries `definitions`, one line per metric saying what
its numbers count. A caller mistake — an unknown tool, a missing or invalid
argument, a window the store cannot answer — returns an `error` field and
no rows; `not_answerable` stays reserved for the data itself: a question
asked properly whose rows the stores do not hold. In the table, an
optional argument wears a `?`.

| Tool | Arguments | Use it when |
|---|---|---|
| `suite_health` | suite, trigger, repo, days, end? | Is the CI healthy, and where should I look? Ask this first: per suite, runs, pass rate and its change, first-try pass rate, the rerun share, time to result, the runner wait, the top failure cause. |
| `failing_tests` | suite, trigger, repo, days, end? | Which tests fail most, with failure rate, flaky commits and the last error. |
| `flaky_tests` | suite, trigger, repo, days, end? | Which tests passed and failed on the same commit in the window. |
| `failure_causes` | suite, trigger, repo, days, end? | Why runs failed: the cause (the phase of the first failed step) with its counts, each row carrying its root-cause ids. |
| `failure_hosts` | suite, trigger, repo, days, end?, rc_id? | Did the failures cluster on particular machines? One row per host: failed runs, pass rate, per-cause counts, share of the window's failures. |
| `failure_signatures` | suite, trigger, repo, days, end? | What the failed runs' own logs said: error signatures ranked by failed share minus passing share, with the LogQL query for the raw lines. |
| `time_to_result` | suite, trigger, repo, days, end? | How long runs take: time to result (median, p90, mean), the runner wait, runner hours. |
| `slowest_tests` | suite, trigger, repo, days, end? | Which tests take the most time. |
| `time_phases` | suite, trigger, repo, days, end? | Where a run's time goes, phase by phase: each phase's median, mean and share of a run. |
| `waits` | suite, trigger, repo, days, end? | What the tests waited on the product for: each wait's resource kind, how often, how long in total and per run. |
| `test_history` | test, suite, trigger, repo, days, end? | One test over a window: failure rate, typical and slow duration, its recent runs, where its time goes. |
| `run_failed_tests` | capture_id | The failed tests of one recorded run, from its own junit.xml (the run page's key, e.g. `vmaas-pr2527-44613752917-a1`). |
| `list_runs` | suite, result, repo, days, end?, limit?, before? | Which runs ran in a window, newest first, one row per run's latest attempt; `before` pages through a long window. |
| `pull_request_stats` | repo, days, end? | The pull request numbers of a window: lead times, review and queue medians, ejections, reruns. |
| `pull_requests` | repo, days, state?, end?, before? | The pull requests of a window as rows, latest first — the change list behind a pass-rate move. |
| `pull_request_detail` | number, repo | One pull request: its stages, every queue attempt and how each ended, whoever merged it and how. |
| `runner_status` | — | The runner fleet right now: the online/offline/busy/idle totals, then one row per runner. |
| `runner_health` | — | The runner machines right now: up state, CPU, memory, load, uptime, the disks and the CI's systemd units, one row per host. |
| `ci_queue` | — | The queue right now: queued and in-progress runs org-wide and per repository, the zombies `queued` excludes, both GitHub rate limits, the runner totals. |
| `alerts_history` | days, end? | Did an alert fire in the window: the recorded episodes whose lifetime overlaps it, newest first, with per-alert-name counts first. |
| `root_causes` | suite, trigger, repo, days, end?, rc_id? | What is failing and since when: one row per distinct failure fingerprint, its evidence lines and the failing step's log URL. |
| `same_root_cause` | x, y, days?, end? | Do these two failures share a root cause? Answers same, different or partly; unknown names every run that holds no id. |

Setup, login and clients are in [`README.md`](README.md#the-ci-observe-mcp-server).

## The MCP's fleet tools

Three tools answer the fleet questions an investigation needs first, and
they take no arguments: each is one instant snapshot. `runner_status`
returns the online/offline/busy/idle totals followed by one row per
self-hosted runner; `runner_health` returns one row per machine the central
Prometheus scrapes with node-exporter (up state, CPU, memory, load, uptime,
the `/` and `/disk1` disks, and the systemd services the CI depends on,
keyed by their full unit names); `ci_queue` returns the queued and
in-progress runs org-wide and per repository, both GitHub API rate limits,
and the runner online/busy totals. The exporter serves them from
`/api/fleet/runners`, `/api/fleet/hosts` and `/api/fleet/queue`, reading
the central Prometheus (`CI_OBSERVE_PROMETHEUS_URL`, default
`http://127.0.0.1:9091`) with pinned instant queries cached for thirty
seconds. None of this data is in the ci-observe stores — it lives in the
central Prometheus. The tools are ci-observe's (they ship in its MCP
server), and their Grafana URLs open the CI Fleet pages, where the fleet's
own dashboards live. A Prometheus the exporter cannot read is a 200 whose
notes name every query that failed; the tools answer "not answerable" with
that reason, and a field the query did not answer is null, never zero.

## The alert record, and the windowed answer it exists for

Prometheus only answers what is firing *now*: its `/api/v1/alerts` holds
the pending and firing alerts and nothing else. During the December 9-12
CI storm, DiskAlmostFull fired three times on the monitoring host for
10-20 minute windows, and a later investigation querying the ALERTS series
with a one-hour step concluded "no alerts fired" — a sampling artifact:
the alerts were real, but nothing between the steps survived the query. So
the fleet's alerts are now recorded as they happen.

The recorder is `ci_observe_alerts.py`, run by the `ci-observe-alerts`
systemd timer about once a minute inside the workflow-exporter container
(the same arrangement the spans and logs rollups use). Each poll reads
`/api/v1/alerts` and writes one row per alert *episode* into trends.db's
`alerts_history`: an alert the next poll still sees refreshes its
episode's `seen_until` and `state`; a poll that stops seeing it closes the
episode by silence; a re-firing with a new `activeAt` opens a new one. The
honest semantics are in the table: `active_since` is Prometheus's own
`activeAt` — when the alert became active, not when the recorder first
saw it — and `seen_until` is the last poll that saw it alive, *not* the
resolve instant (a minutely recorder resolves an episode to within about a
minute; the row says what was observed, never a guess). The fingerprint is
the alertname plus the sorted labels that identify what fired (instance,
job, role, name, unit, store, org, kind, owner, severity, mountpoint); the
per-series noise (id, os, busy, status, fstype, device) is dropped. A poll
that could not read Prometheus writes nothing, exits non-zero and records
no pass — a failed poll must never read as a minute without alerts.

The read side is the exporter's `/api/ci-observe/alerts-history?days=<n>`
(with the `end` the other windows take), or `?from=<UTC time>&to=<UTC
time>` -- the CI Fleet pages' time range -- one row per episode whose
lifetime *overlaps* the window, plus the episode counts per alertname.
Episodes pruned after the ci-observe retention (90 days). A window the
record cannot answer as asked (days outside 1 to 90, an unreadable end, a
window starting before the 90 days, from not before to) is a 400 naming
why, never answered for another window. Otherwise the document is
always 200 and always says the recorder's health: a missing table is a
loud note ("the recorder has never written an episode"), a last poll older
than its minute cadence allows is a stale note, and a window with no
episode says since when the record holds episodes and when the recorder
last polled — so "no alerts fired here" stays distinguishable from "the
recorder is not running".

The MCP tool `alerts_history` (arguments: `days`, optional `end`) answers
the same record: the first row counts the episodes per alert name, the
rest are the episodes newest first. Alerts are fleet health, so the record
is on the CI Fleet Health Overview: its Alert episodes table reads the
document over the page's time range, beside the record's own notes, and
the tool's Grafana URL opens that page over the same window.

## Which hosts the failures lived on

The December 9-12 build failures lived on exactly six of the fifteen
runner hosts, and finding that took a day of log forensics. It is one
question now: the `failure_hosts` insight document
(`/api/ci-observe/failure_hosts`, one of the `CIObserveInsights.KINDS`,
so it takes the same Window, Suite, Started by and Repository filters as
the other insight windows) groups a window's finished suite runs by the
machine they ran on — the host is the part of a fleet runner name before
the literal `-runner-` (`osac-13-runner-02` is host `osac-13`); a name
that does not match stays verbatim, and a run with no runner recorded is
grouped under the empty host with a note saying how many, because missing
is shown as missing. One row per host: its failed runs, its runs, its
pass rate (the comparison that tells a broken host from a busy one), one
count column per failure cause — the same cause and area columns the
health page's cause table carries — and its share of the window's
failures, ordered by failing weight. A run whose jobs ran on several
machines (several comma-joined runner names) counts once on every host it
ran on, and the notes say when that makes the host rows sum past the
window's runs.

The facts the documents are built from now carry the runner name the runs
tables already held (`suite_run_fact.runner_name`); the per-window facts
cache is keyed by the window alone and lives inside one exporter process,
so the writer and the reader of the new field always deploy together.

The MCP tool `failure_hosts` takes the same required population as
`failure_causes` (suite, trigger, repository, days). Its first row totals
the window, then come the host rows, capped like every list. Why runs fail
shows the same rows in its Failures by host table, and the tool's Grafana
URL opens that page over the same population and window.

## Root-cause fingerprints: the same failure, the same id

The question is "do these two failures share the same root cause?", and the
answer must be checkable. Every failed suite run gets one root-cause id,
`rc-2.2-<16 hex>`, read from one source: the failed suite-leg job's log on
GitHub, as GitHub serves it (every line stamped, the workflow's errors
annotated `##[error]`, each step behind a `##[group]Run` header). The logs
pass finds the failing step -- the step holding the log's first error
annotation -- and reads its error classes from that step's own lines: the
last 40 output lines before the annotations and the specific annotations
themselves. A curated class wins when one matches (a missing Go module, no
cluster nodes, a missing namespace or resource, a failed AAP project
update); otherwise each error line becomes an auto class, the hash of its
scrubbed text, so a failure nobody has named yet still groups with itself.
The id is the hash of the failing step's phase, its name and the sorted
classes, and nothing else: GitHub's own exit messages name nothing, and the
facts beside the id (fast fail, install attempted, timeout, runner lost,
build cache served) are stored, counted true, false or unknown, and never
hashed. The log bundle is context, never the id: the registry shows the
signature most of an id's runs' bundles hold beside it.

A run whose failing step said nothing beyond GitHub's exit message, whose
log holds no error annotation, whose listing holds no failed job of its
suite leg, whose log passed the read bound, or whose stored facts name no
failed step holds no id, and a marker in `rc_lane_markers` says why. The
hourly logs pass reads at most 30 failed runs' job logs, newest first; the
transient outcomes are retried after a day, the final ones only by the
`--refingerprint` sweep, which reads every failed run of the window without
a current id. Rows of the earlier scheme (#962's bundle-first ids with their
tier-1 fallback) are replaced as the pass reaches their runs, and every id
a run held under it is aliased to the new one in `rc_aliases`, so an old id
still resolves.

The registry is the `root_causes` block of the failures document, the Root
causes table on Why runs fail: per id, the failing step, the classes, the
line the first class was read from with the failing step's log URL, counts
over the whole store and in the window, first and last seen over the whole
store, the hosts it failed on and what runs of the same commits did on the
other hosts ("6/15 hosts; its commit passed on another host", "...ran on 2
other host(s) and passed on none", "...ran on no other host, so not
compared"), the bundle context, an example run and the pull requests it
blocked. Root-cause coverage above it counts the window's failed runs with
an id, not read yet, read without an id and holding only an earlier
scheme's id; About these numbers names each reason. The E2E run page shows
the run's own root cause on its first screen.

same_root_cause resolves each side -- a run number, or a commit's failed
latest-attempt runs -- to the id each run holds or its reason, and answers
same, different or partly only when every run on both sides holds an id;
otherwise unknown, naming each run without one and why. Its answer lists
both sides' runs and the ids' registry rows, evidence lines included.

## Acceptance checkpoints

| Checkpoint | Required evidence |
| --- | --- |
| L0 | Approved namespace, exact privileges, pinned tools and recorded baseline. |
| L1 | Real serial and xdist Pytest processes preserve outcomes and report accurate supported intervals. |
| L2 | Actual Go service telemetry and cluster records replay locally with original timestamps. |
| L3 | An existing OSAC test links explicitly to its request and a resource where applicable. |
| L4 | A short runbook captures, opens and reopens evidence without changing a test. |

The implementation is incomplete until these boundaries have executed successfully.
Component checks against synthetic data do not establish deployed collection or the CI artifact path.
