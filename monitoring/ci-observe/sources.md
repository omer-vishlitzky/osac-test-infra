# Sources

Each question has one authoritative source.

| Question | Source | Kept |
|---|---|---|
| Did the run pass? | GitHub job conclusion in the workflow exporter, archived in `trends.db` (`suite_runs`) | 90 days |
| How long did it wait for a runner, and how long did each phase and step take? | GitHub job and step timestamps, stored by the workflow exporter (`timeline_json`) and archived in `trends.db` | 90 days |
| Why did it fail: tests, build, install or infrastructure? | The first failed step of the stored timeline, classified by `ci_observe_phases.py` | 90 days |
| Do two failures share a root cause? | The failed suite-leg job's log on GitHub: the failing step's error classes, read by the hourly logs pass into `trends.db` (`run_root_causes`, with the lines and the step's log URL; `rc_lane_markers` when a run holds no id) | 90 days |
| Which hosts did the failures live on? | The runner name of each stored run, grouped by host | 90 days |
| Did an alert fire in the window? | The alert recorder's minute-by-minute record of Prometheus's alerts, `trends.db` (`alerts_history`) | 90 days |
| Which tests failed, with what error, and how long did each test take? | JUnit artifact, read once per run into `trends.db` (`test_runs`) | 90 days |
| Is a test flaky? | `test_runs`: passed and failed on one commit | 90 days |
| Where does a test's own time go, and what does it wait for? | Tempo trace, rolled up once per run into `trends.db` (`test_spans`, `wait_spans`, `fixture_spans`) | 90 days |
| Which tests ran in one run, and their spans? | Tempo trace for the run | 30 days |
| How many pods, how much CPU and memory? | ci-observe Prometheus kubelet metrics | 30 days |
| Which run, pull request and commit is this? | Workflow exporter, joined by run id | 30 days |
| Which E2E runs did this pull request make? | Workflow exporter and the `trends.db` archive, joined by pull request number | 90 days |
| When was this pull request ready, reviewed, approved, queued, rebased? | `prs.db` (`pr_events`, and every event in `pr_timeline`), from GitHub's REST timeline, reviews and commits plus one GraphQL query; for an open pull request, GitHub read when the page loads | 90 days |
| Which working groups had to approve it, and how big is it? | The GraphQL query: the teams each review counted for (`onBehalfOf`), the pending code-owner requests (`asCodeOwner`), files and lines changed | 90 days |
| Why did this pull request leave the queue? | GitHub's removed-from-merge-queue event and its reason; each attempt's outcome from its merge_group runs plus the GitHub comment. An open pull request's attempts are read live from the job history's merge-group runs. | 90 days |
| How many were ejected in this window? | `prs.db` (`pr_timeline`'s removed-from-merge-queue events in the window, the merge's own removal excluded), split by who removed: the queue bot or a person | 90 days |
| What did the pod log? | GitHub artifact; Loki does not receive pod logs | 30 days |
| Which error lines did a failed run's log bundle hold? | The logs pass's index of the bundle in Loki, each line with its run, attempt, signature and bundle file as structured metadata | 30 days |

## Rules

1. GitHub owns pass or fail. A recording explains a result but never overrides it.
2. A test report that is missing is missing data, not a pass.
3. A pull request's queue entries and removals are GitHub's own events. How each attempt ended (ejected, re-queued, passed) is inferred from its merge_group runs and a GitHub comment.
4. Cluster graphs show the cluster under test, not the runner. A flat zero before the cluster is created is correct.
5. Every link is built from the stored repository, run id, pull request number or commit. Do not guess a URL from a workflow name.
6. A run is read once. The JUnit rollup and the span rollup record what they read, so an hourly pass costs only the new runs.
7. A root-cause id comes from one source, the failed job's own log, and from nothing else: a run whose log said nothing to compare holds no id, and says why.
