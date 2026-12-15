# CI Observe model

CI Observe covers the VMaaS, CaaS and BMaaS E2E suites and the four
integration suites of the osac mono-repo's Tests workflow. Four pages look
across runs, three look at one thing; the alert episodes table answers from
the CI Fleet Health Overview page, which lives in the CI Fleet folder.

| Page | Unit | Question |
|---|---|---|
| **Overview** (entry page) | All suite runs in a window | Is E2E CI healthy, and where should I look? |
| **Where the time goes** | All suite runs in a window | Which phases, steps, tests and product waits take the time? What got slower? |
| **Why runs fail** | All failed suite runs in a window | Tests, build, install or CI infrastructure? Which tests fail or flake, and with what error? |
| **Test history** | One test over a window | How long does it take, is it getting slower, does it fail, what does it wait for? |
| **Pull requests** | All pull requests in a window, then one pull request | How long do review, approval and the merge queue take? Where does each pull request's time go? How often are pull requests rebased, re-reviewed and rerun? |
| **Runs** | Every run | Which runs ran, and which one do I open? |
| **E2E run** | One GitHub Actions run | Did it pass, what failed, and where did its time go? |
| **Alert episodes** (on the CI Fleet Health Overview, in the CI Fleet folder) | Alert episodes whose lifetime overlaps the window | Did an alert fire while this was failing? |

The principles, the gaps and the roadmap are in [`observability.md`](observability.md).

## Filters

The four across-runs pages share five filters, and keep them when you move between them:

| Filter | Values |
|---|---|
| Window | 7, 14, 30 or 90 days, or any whole number of days from 1 to 90 typed in. **vs before** compares with the same span before it, inside the 90-day archive. |
| Ends | Empty: the window ends now. A UTC date (2026-11-01) or time (2026-11-01T12:00:00Z): the window ends then, so a past window shows as it was. |
| Suite | All suites, VMaaS, CaaS, BMaaS, IT fulfillment, IT operator, IT BMF, IT CaaS. |
| Started by | Any trigger, pull requests, merge queue, scheduled (main), manual, pushes, flake detection. Any trigger leaves the flake-detection campaigns out; they are counted only when picked by name. |
| Repository | Both, `osac`, `osac-test-infra`: the repository whose CI started the run. |

A filter value the API cannot answer as asked -- an Ends that is not a date
or lies in the future, a window past the archive, an unknown suite or
trigger -- is refused on every panel with the reason (HTTP 400), never
answered for another window or population. A link between pages, and every
link an MCP answer gives, carries the window exactly, its end included.

The **Pull requests** page and its tools take the same strict window: days
1 to 90 and the optional end, refused rather than clamped in the same way,
and its Repository control is named `repo` and offers Both repositories,
`osac` and `osac-test-infra`.

A suite is its full-install workflows, its pull-request suite runs, its
merge-queue rows, or — for the four integration suites — its in-scope legs
of the osac mono-repo's Tests workflow:

| Suite | Workflows |
|---|---|
| VMaaS | E2E VMaaS, E2E VMaaS Full Install, E2E VMaaS PR suite, `E2E suite · vmaas · …` runs, E2E vmaas merge-queue rows |
| CaaS | E2E CaaS Full Install, E2E CaaS PR suite, `E2E suite · caas · …` runs, E2E caas merge-queue rows |
| BMaaS | E2E BMaaS Full Install, E2E BMaaS PR suite, `E2E suite · bmaas · …` runs, E2E bmaas merge-queue rows |
| IT fulfillment | `IT fulfillment (Tests)`: the Tests workflow's it-fulfillment-service leg; `IT fulfillment (Flake detection)`: the flake campaigns' repetitions of it |
| IT operator | `IT operator (Tests)`: the Tests workflow's it-osac-operator leg; `IT operator (Flake detection)`: the flake campaigns' repetitions of it |
| IT BMF | `IT BMF (Tests)`: the Tests workflow's it-bare-metal-fulfillment-operator leg; `IT BMF (Flake detection)`: the flake campaigns' repetitions of it |
| IT CaaS | `IT CaaS (Tests)`: the Tests workflow's it-caas leg; `IT CaaS (Flake detection)`: the flake campaigns' repetitions of it |

The Tests workflow's legs run from three callers: the Integration Tests
workflow (scheduled 2x/day, by hand, from the nightly build — every leg per
run), the CI workflow (every pull request and merge queue entry — the
legs its paths-filter plan picked, zero or more per run, the bulk of all
integration volume) and the Flake detection workflow (campaigns ~2x/week —
a repetition of every leg per repetition job, on one fixed commit), on
GitHub-hosted runners. The exporter stores one suite row per in-scope leg
job a run contains, with the leg's own conclusion, so the readers map it
like any other suite run. A campaign's rows wear the suite's
flake-detection name, and the Started by filter counts them only when
asked for by name: a campaign re-runs one fixed commit a hundred-plus
times, and counting those repetitions under Any trigger would swamp every
other number. A campaign's own numbers read the other way around from a
suite's health: 99 passes and one failure are a 99% pass rate, and the
observed failure rate — 1%, the share of repetitions that flaked — is the
signal the campaigns exist to measure. Every other leg of that workflow —
the unit tests, the contract checks, the installer, preflight and AAP
suites — is out of scope.

Netris, stretched, CaaS agentless-net, full regression and the named installs (**E2E VMaaS Production Install**, **E2E VMaaS Staging Install**, **E2E VMaaS Chart Packaging Smoke**, **OSAC CI Large**) test other scenarios and are never counted.

## Definitions

| Term | Definition |
|---|---|
| Pass rate | Passed ÷ (passed + failed). Cancelled runs are left out. GitHub's conclusion decides. |
| Time to result | First job created → last job completed, on passing runs. Includes the wait for a runner. Runs stored before job timelines were kept fall back to their stored duration. |
| Wait for a runner | The E2E job's `created_at` → `started_at`. Not measured for runs stored before job timelines were kept. |
| Phase | Every step of the in-scope workflows maps to one phase (`ci_observe_phases.py`, pinned by a test against the workflow files): queue, CI setup, cluster and hosts, build, install OSAC, tests, logs and teardown, other. The Tests workflow's integration legs name their own steps (checkout and toolchains, the Kind install and the environment make prepare builds, the ginkgo suite, the bundle upload) and map onto the same phases. |
| Cause | The phase of the first failed step decides; a blocked step (fork authorization, refused inputs) is **Blocked**; a timed-out conclusion or a cancelled step in a failed job is **Timed out**; no failed step at all is **Runner lost**. Causes roll up to five areas: Tests, Build, OSAC install, CI infrastructure, Blocked. |
| Flaky test | Passed and failed on the same commit in the window (the `flaky_tests` tool; the Why runs fail and Test history pages). |
| Flake rate | A workflow's successful runs that needed more than one attempt — a job that failed then passed on the same commit, a retry to green — over its successful runs. Served by `/api/flake-rate` on the CI Fleet pages, per workflow. Not the same as a flaky test: that is one test, this is a workflow's retries. |
| Runs re-run | Runs with more than one attempt, over the runs that ended in a result. The rerun share `suite_health` reports; GitHub's own re-run (`Re-run jobs`) is what adds an attempt. |
| A test's time | From the trace: setup minus its waits, all `poll_until` waits, the call phase minus its waits (test actions), teardown minus its waits. The four add up to setup + call + teardown. A session or module fixture is charged to the first test that sets it up. |
| Percentiles | Nearest rank over the raw per-run values of the window. |
| Rebased | At least one `head_ref_force_pushed` event on the pull request. |
| E2E reruns | E2E runs of a pull request beyond the first of each suite. Not measured when the stores start after the pull request was opened. |

## Overview

| Section | Contents |
|---|---|
| Numbers | Pass rate and its change, typical and slow (p90) time to result, typical wait for a runner, share of failures caused by CI, runs, failed runs, runner hours, share of hours on failed runs, flaky tests, tests with a failure. |
| Suite health | One row per suite and all of them together: runs, pass rate, time to result and its change, runner wait, the top failure cause, links to the suite's time and failure pages. |
| Two bars | The average passing run by phase, failed runs by area. |
| Two lines | Pass rate per day, time to result per day. |
| Tests | The tests that fail most and the tests that take the most time. |
| Latest failed runs | Cause, failed step, run time, link to the run. |
| Pull requests | The window's pull request numbers. |

The tests' time split and what they wait for in the product are on **Where the time goes**; the Overview links there for them.

## Where the time goes

| Section | Contents |
|---|---|
| Numbers | Time to result (median, p90, mean), the runner wait, runner hours, share of hours on failed runs. |
| Phases | The average passing run by phase per suite, the phase table, phase time per day, the runner wait per day. |
| Steps | Every step of a passing run: median, p90, share of a run, change. |
| Inside the tests | The tests' time split, waits by resource kind, every test by total time, every wait signature, shared fixtures. |

## Why runs fail

| Section | Contents |
|---|---|
| Numbers | Failed runs, failure rate, and the failed runs per area; cancelled runs apart. |
| Causes | Per day by area, the cause table with its change, per suite. |
| Steps that failed | The step, its cause, how often, which suites, the newest such run. |
| Root causes | How many failed runs carry a root-cause id and why the rest do not; one row per root cause: the failing step, its error classes and the line they were read from (a link to the failing step's log on GitHub), counts over the whole store and in the window, first and last seen, the hosts and what the same commits did elsewhere, what the log bundles also show, an example run. |
| Signatures and hosts | The signatures of the failed runs' log bundles; failures by runner host with pass rate and area. |
| Tests | Every failing test with fail rate, flaky commits and its last error; the flaky tests; error messages grouped after replacing names, ids and numbers. |
| Failed runs | Every failed run with its cause, failed step, first failed test and error. |

## Test history

| Section | Contents |
|---|---|
| Numbers | Runs, failure rate, typical and slow duration, change against the window before, flaky commits. |
| Charts | The duration of every run (green passed, red failed) with the daily median; passes and failures per day; where its time goes, on average and per day. |
| Tables | What it waits for, the fixtures it sets up, why it fails, every run. |

A test is keyed by its canonical name, `tests.e2e.vmaas.sanity.test_vm::TestVm::test_create`. The node id (`tests/e2e/vmaas/sanity/test_vm.py::TestVm::test_create`) and the JUnit id resolve to the same key.

## Pull requests

| Section | Contents |
|---|---|
| Filters | The window of the across-runs pages (days 1-90, optional end), the Repository control `repo` (Both repositories, `osac`, `osac-test-infra`), author, working groups to approve (any, none, 1, 2, 3 or more). |
| All pull requests | The window's medians (open to merge, wait for first review, ready to final approval, final approval to queue, in the queue), the share approved at the first review, ejected and re-queued attempts, the window's ejection events (by the queue, by hand), commits, rebases, force pushes, changes requested, review rounds, re-approvals, files, working groups, E2E runs, reruns and failed E2E runs; stage medians per week; every merged pull request as a dot; time to merge per week; where the time goes by working groups and by files; review rounds, queue entries and working groups per pull request; the 20 slowest pull requests stretch by stretch; every pull request. |
| One pull request | Identity line, the total and four long stages, the lifecycle bar, every event, its numbers, queue attempts with how each ended and why, every E2E run with the commit it tested, status. |

Authoring runs from opening to the first human review, review to the final approval, waiting to the merge queue, queue to the end of the last attempt. The final approval is the last human approval before the pull request first entered the merge queue, or before the merge (or the close) when it never queued; an approval a later push dismissed still counts. A pull request approved by the first person who reviews it, with no approval after that one, has a review stage of 0; **Approved at the first review** is the share whose first human review was an approval (a later approval, another working group's or a re-approval after a push, extends the stage to it), **Ready to final approval** the time from ready for review to the final approval. The author's own replies in review threads are not reviews, and neither are the reviews of bots, `[bot]` logins and the machine accounts `CI_OBSERVE_MACHINE_ACCOUNTS` names (`osac-ci-bot`, `redhat-chai-bot`, `openshift-ci-robot`, `openshift-cherrypick-robot` by default). The merge queue entry is GitHub's added-to-merge-queue time; a row stored before it was read uses the start of the first merge_group run.

The **lifecycle** says where a pull request was at every moment, from its events in order:

| State | From | Until |
|---|---|---|
| Draft | Opened as a draft, or converted to one | Ready for review |
| Waiting for a reviewer | Ready, or a push after review comments | A human review |
| With the author | Changes requested, or comments while it waited | The next push |
| Waiting for another WG | An approval while other working groups still have to approve | The last working group's approval |
| Approved, not queued | Every working group approved | Added to the merge queue |
| In the merge queue | GitHub's added event | Merged, or removed |
| Out of the queue | Removed for any reason but the merge (GitHub's reason is kept) | Added again |

A push after the approval sends the pull request back to Waiting for a reviewer when GitHub dismissed the approval, or when an approval follows before the next queue entry: that is a re-review. A change request holds it there until the same reviewer approves.

**Working groups to approve** are the code-owner teams GitHub reports: the teams each review was made on behalf of, plus the code-owner review requests still pending. GitHub keeps no list of a requirement once it is met, so it is read from who approved for whom, not computed from CODEOWNERS. `maintainers`, the parent of the `wg-*` teams, adds nothing next to a working group; alone it counts as one (any working group). A team review requested by hand reads the same as a code-owner request once that team reviewed. When GitHub does not show the token who approved for which team (the token needs the organization's Members permission, read-only), or reports no team at all, the teams GitHub asked for a review on the timeline stand in, and Waiting for another WG is not measured.

A **review round** is one version of the code that got a human review (a review records the commit it looked at, which survives a rebase). A **re-approval** is an approval by a reviewer, or for a team, that had approved an earlier version; it follows a rebase when a force push came between the two. Pushes come from the commits on the branch now and GitHub's force-push events: a rebase replaces the commits, so the pushes before the last rebase show only as that force push.

A queue attempt ends **ejected** when its own merge_group runs failed or timed out (explained by the GitHub comment when one exists), **re-queued** when it was cancelled or replaced by a later attempt (every entry behind a failing one is, and so is an entry whose pull request got a new push or was taken out by hand), and **passed** otherwise. The attempts are derived from the runs; the removals and their reasons in the event list are GitHub's own. An open pull request is read from GitHub when the page loads.

**Ejected in this window** counts GitHub's own removed-from-merge-queue events inside the window — the queue's own removal at merge time excluded — of every pull request with queue activity, however long ago it opened: **by the queue** when `github-merge-queue[bot]` removed it (failed checks, or with the batch that could not continue), **by hand** when a person did. The reason classes name why each entry left — **failed checks**, **timed out**, **cancelled batch**, **by hand**, **conflict**, **other** (the raw text kept, never a guess) — trusted in that order: who removed it, GitHub's reason text, then the entry's own runs. The ejected and re-queued attempt counts answer a different question: how the merged pull requests' whole queue history ended, however long ago those attempts ran.

An open pull request's queue attempts are read live from every merge-group run of its entries — the CI gate included, not the E2E rows alone — grouped and classified exactly as the backfill stores them.

## Runs

One table of runs with repository, suite and result filters and a filter on every column. **Cause** is the cause Why runs fail counts. A run with no recording opens GitHub.

## E2E run

| Section | Contents |
|---|---|
| Summary | Result, tests run, test time, where the run's time went (one bar per suite), time to result, wait for a runner, and the root cause of a failed run: the failing step, its error classes and the line they were read from, a link to the failing step's log, the root-cause id or why the run holds none. |
| Failures (open) | Failed tests, error messages, test time, the artifact: the JUnit file in the logs artifact of the capture's suite; a run that failed before its tests has no JUnit file, and the root cause says what failed. The error lines of the run's log bundle with the file each came from, and what the page could not read for this run. When the JUnit file cannot be read, the panel shows the error. |
| Jobs and steps | Every job and step with its duration. A job name opens its suite's Where the time goes. |
| Test list | Every test with its setup, waiting, actions and teardown. |
| Run info | Run, pull request, workflow, commit and test paths, as links. |
| Cluster | Pods, CPU and memory by pod, node CPU and memory. |
| Waits, fixtures and the step timeline | Every wait and fixture setup of the trace; every step with its start after the first job was created. |

## Keys

A run is keyed by its GitHub run id; a recording id adds the suite and rerun number. A pull request is keyed by repository and number. A test is keyed by its canonical name. A capture id joins a run to its trace, span rollup, logs and cluster metrics.

## Data limits

- The run archive (suite runs and their job timelines), the test results, the span rollup and the pull request history are kept for 90 days (`CI_OBSERVE_KEEP_DAYS`).
- The workflow exporter keeps its own job history for 30 days, and a gap check proves it complete once an hour: one count per repo per fully-past day against GitHub, a run-by-run verification only where the counts differ (`day_checks`, `github_actions_gap_check_*`). GitHub keeps the JUnit artifact for 30 days, so a run's tests are read within that window.
- The pull request backfill covers `osac` and `osac-test-infra` only, the two repositories the Repository filter names; no other repository of the organization is listed.
- An insight window may end at any past moment, not only at now: the `end` parameter takes a UTC date (`2026-11-01`) or a UTC second-precision time (`2026-11-01T12:00:00Z`). The pages' **Ends** box feeds it; the pull request window takes the same `end`.
- A run's logs artifact (with its JUnit file) is in one place, by the run's trigger: on the run for pull-request, merge-queue and push runs, in the private repository `osac-ci-artifacts` for scheduled and manual runs (since 2026-11-13). The Tests workflow's integration legs run from three callers — the CI workflow (pull requests and the merge queue; its bundles are on the run, several per suite: the sharded fulfillment legs upload `osac-logs-it-fulfillment-<run id>-group-N` and the BMF legs one bundle per inventory suite and attempt, all merged into the run's test rows) and the Integration Tests workflow (scheduled, manual, nightly, its bundles in `osac-ci-artifacts`), plus the Flake detection campaigns, whose repetitions each upload their own suffixed bundle to the campaign run and are read by none of the pages: campaign results are not in test history and a campaign's run page names no artifact place — flake-report.yml owns that data. Reading the first two places needs a token that can see that repository.
- The exporter fetches the job timeline (needed for the wait for a runner and for timeouts) of a run stored before timelines existed a few runs per poll, counted suite runs only, newest first.
- The exporter examines the integration legs of CI, Integration Tests and Flake detection runs stored before those legs became rows of their own a few runs per poll, newest first, and marks each examined run; rows ingested since already carry their legs.
- The exporter polls the newest completed runs and the runs it saw active, and every 30 minutes lists every completed run created in the last 48 hours to store what the polling missed or kept with an outdated result. A run missed while the exporter was down for longer than that is recovered by a one-off backfill (`BACKFILL_DAYS`).
- `ci_observe_audit.py` checks the pages against GitHub daily (`ci-observe-audit.timer`): every completed E2E run of the last 28 days is looked up in the job history, a sample of stored suite runs and of merged pull requests is compared field by field with GitHub's record, and the Overview's counts are recounted from the stored rows by the scope above. For tests, it checks that the token can read `osac-ci-artifacts`, that every suite run that ran its tests has test results, and, for the newest runs that failed in their test step, the run page's failed tests and the test history against the run's own JUnit file. It imports nothing from the code it checks. Its result is on every page, under **About these numbers**.
- Tempo keeps traces for 30 days; the span rollup reads a run once, 20 minutes after it finished.
- Prometheus and Loki keep cluster data for 30 days.

## Known gaps

No Kubernetes events, no per-test trace links, no service call summary, no CI SLO targets or alerts, no capture coverage target and no telemetry pipeline health. The product's own work is seen through the tests' waits, not from OSAC's controllers. [`observability.md`](observability.md) lists the impact and the planned order.

## Out of scope

The fleet tools (`runner_status`, `runner_health`, `ci_queue`) and `alerts_history` are ci-observe's — they ship in its MCP server — but their Grafana pages live in the **CI Fleet** folder, and the fleet's own data (runners, machines, queue infrastructure) is the central Prometheus's, not the ci-observe stores. Netris, stretched, full regression, the unit tests and every Tests-workflow leg outside the four integration suites are not ci-observe.
