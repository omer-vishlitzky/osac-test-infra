# ci-observe changelog

The dated status log of the ci-observe stack, newest first: every entry speaks from its own date, and [`ci-observe.md`](ci-observe.md) is the current reference.

## Status at 2026-11-22, the second round

An agent working the install-failure incident through the MCP found the "why" layer degraded: the error-signature table unreadable, the run pages' failed tests answering 403, test results eleven hours stale, half the runs that ran their tests without stored results, the exporter timing out under a fan-out of thirteen questions, and `list_runs` showing 20 of 152 runs with no way to the rest. One fault drove most of it; all are fixed here, and each fix is pinned by a test.

- **The test-history rollup spent the whole GitHub budget every hour and stored nothing.** Reader version 3 (#849) asked for every run of the 29-day retention again, about 7,000 runs and 25,000 API calls, more than one pass can make. A pass that GitHub stopped stored nothing, so every hourly pass re-read the same runs from the start, spent the token's 5,000 calls, stored nothing and exited 1, from 2026-11-21 23:47 UTC on. The exporter, the run pages and the artifact-log rollup share that token, so they answered 403 for the rest of each hour. Now:
  - What a pass reads is stored whatever stops it.
  - It reads the most urgent runs first: no data before new fields, an artifact about to expire before a newer one.
  - It reads at most `CI_OBSERVE_TRENDS_MAX_READS` (800) runs, and stops when the budget falls to `CI_OBSERVE_TRENDS_GITHUB_RESERVE` (2,500, the gap check's floor) or GitHub says it is spent.
  - A pass that read anything records itself with the runs it left, which the pages show next to its time.
  - A lookup-only reader change no longer re-reads the runs it parsed (`PARSED_CURRENT_FROM`, `NO_DATA_CURRENT_FROM`), and a run whose artifact is gone is asked once per reader, not every hour.
  - A one-suite run asks the private repository for its own artifact only, one listing call instead of three.
  - The artifact-log rollup stops at its own reserve (`CI_OBSERVE_LOGS_GITHUB_RESERVE`, 1,000) the same way.
  - `CiObserveGitHubBudgetExhausted` fires when the budget stays spent for 15 minutes.
- **Every rate limit says so.** Only the private repository's listing said "rate limit"; a pull-request or merge-queue run's page said "HTTP 403". Both places and the download now say the budget is spent and when it resets.
- **The run page keeps its failed tests while GitHub cannot serve them.** When the budget is spent, GitHub refuses or the artifact has expired (GitHub keeps 30 days), the failed tests come from the test history's copy of the same JUnit file, read after the attempt ended, and the notes say so.
- **The error-signature table was unreadable for an hour after the #850 deploy.** The ranking selected `artifact_logs.attempt`, which only the artifact-log rollup adds when it next opens the store. It now reads a table without the column as the first attempt's, and an unreadable table names SQLite's reason.
- **The missing test results now add up.** The audit kept the three most common raw reasons, and a reason names its run, so 1,148 of 2,721 missing runs had none. Reasons are counted by class (numbers replaced), with "not read yet" and "read, but no test of this suite" named, and the counts sum to the missing runs.
- **A fan-out no longer times out the exporter.** Every document of one window parsed the same some 20,000 suite runs. Thirteen questions at once parsed them thirteen times under one interpreter lock, past the 120 s timeout. The parsed runs of a window are now shared for a minute, and each document filters its own population.
- **The MCP pages its lists.**
  - `list_runs` passes the exporter's keyset cursor (`next_page.before`) and takes a page size of up to 100. The old advice to move `end` back left the 30 days of job history.
  - `pull_requests` pages by (moment, number) inside the window asked for. Its old `end=<oldest>` advice repeated rows and moved the window.
  - `time_phases` (the time document's phases) and `waits` (the product waits) serve "where the time goes". No pushed revision ever had them, so the tools an agent saw before the deploy came from an unpushed build.
- **Smaller, from the review of #850's last commit:**
  - The setup script's MCP check ended the whole setup, silently, when a key or `.env` was missing (`set -euo pipefail` and a failing `grep`). It now warns and goes on, and reads the last assignment and either quote style, as systemd does.
  - The attempt sweep's fix for a failed fetch did nothing: the clean record after the loop overwrote the error.
  - A rejected run's signatures are pinned at the rollup level, and `--resign` repairs runs rejected before (it keeps them rejected).
  - The `bucket` label is the stamp's UTC day, as documented.
  - `--failures-only` reads newest first.
  - A login answer from GitHub that is not JSON says so, rather than "could not be reached".
  - `/token` accepts an exchange without `redirect_uri` and checks it when sent (OAuth 2.1 10.2); `client_id` stays required.

## Status at 2026-11-22

A review of the stack after #849 found faults in the MCP server's login, in the artifact-log rollup, in the deployment and in the alerts; all are fixed here.

- **The MCP login could be handed to another host.** `/authorize` checked the redirect URI with Python's URL parser, which reads `http://evil.example\@localhost/cb` as host `localhost`; a browser goes to `evil.example`. With the session cookie, one click by a signed-in Grafana user gave whoever registered such a client a 12-hour token for that user. A redirect URI must now be plain loopback (no user part, no backslash in any spelling, no fragment) and one the client registered (any port, as RFC 8252 asks for loopback). The client id carries its registered URIs, signed with `MCP_SESSION_SECRET`, so nothing is kept in memory and a restart forgets no client; `/token` refuses a code sent by another client or for another redirect URI. There is no session cookie any more: every login goes through GitHub, whose own session makes that one hop. **Every MCP client registered before this change holds an unsigned client id: log in again (most clients register again on `invalid_client`; otherwise clear the client's stored registration for the server).**
- **The Grafana gate admitted disabled users.** It accepted any entry of the org user list with the same login. A user must now be enabled and sign in with GitHub (`authLabels`); a Grafana that does not say either is an error, never an admission.
- **Unauthenticated callers could exhaust the MCP server.** The body was read before the 401 with no bound, registrations and logins in flight were kept without one, and a silent connection held its thread forever. A body is now at most 1 MiB (413 otherwise, unread), a chunked or unparseable length is refused, a connection silent for 30 s is dropped, at most 64 connections are served, and the logins and codes in flight are bounded (503 past the bound). The callback's GitHub code no longer reaches the log.
- **The MCP answers were cut without saying so.** Every tool cut its rows to 20 silently, and `pull_requests` cut newest first: "which pull requests merged before the drop" could leave out the culprit. Every answer now carries `rows_total` and a note when it was cut, and `pull_requests` says which `end` reaches the earlier ones and cuts its window at both ends. An `end` the API cannot read, one in the future and a window that starts before the store's retention are refused before any call (the API would have answered a different window). `pull_request_stats` returned the funnel without the headline numbers: the document's `kpis` is a list of one row, and only a dict was read.
- **The MCP container received the whole `.env`**, the org's `PRIVATE_GITHUB_TOKEN` included. systemd now reads the file and the container gets only the `MCP_*` keys (`--env NAME`).
- **The error-signature ranking put noise first.** A signature was one row per phase the failed runs stopped in, so passing runs (which have no phase) never counted against a failed run's row, and the rows were ranked by counts, so when most runs fail the noise every run logs led. The Why runs fail table sorted by failed runs on top of that. A signature is now one row, ranked by the share of the window's indexed failed runs that show it minus the share of its indexed passing runs (at least two failed runs first), and the table shows and sorts by both shares; the notes say how many of the window's runs have an indexed bundle.
- **The artifact-log rollup labeled every line with its run and signature** (one Loki stream per pair, which is why the stream limits were raised to 500,000). The stream labels are now `source`, `repo`, `suite` and `kind` (`error` or `summary`); run, attempt and signature are structured metadata, filtered after the selector: `{source="artifact"} | run_id="<id>"`. The same filter matches the older lines. A line's own timestamp is kept only inside the run (an hour of slack, never in the future), so a query over the run's span finds all its lines and Loki never refuses a stamp. The run page's Loki link, the failed-tests fallback and the signature rows' `logs_query` (with `logs_from` and `logs_to`) query this way.
- **One run Loki refused stopped the rollup every hour**, re-pushing what Loki had taken. A 400 for a run's own lines is now recorded as that run's `rejected` state and the pass goes on; a refusal of the service still stops it. A re-run's bundle is read again (the state keeps the attempt), only a run's latest attempt is read, a bundle still missing six hours after its run ended is recorded `unavailable`, and the Loki pushes no longer carry the GitHub token. The service read one day although its comments promised 30; it now reads 30 days, at most 60 runs a pass, so a machine that was down catches up instead of losing the runs.
- **A first `--central` install had no exporter**: it did not copy `ci_observe_logs.py`, which the exporter's container mounts, nor install the MCP container; `--update-central` never enabled the logs timer; the first install never started the audit timer. All four are fixed, and tests now pin that both modes copy every mounted script, install the same containers and enable every ci-observe timer, and that every container of the exporter image runs its own program.
- **Alerts that could not fire.** The freshness alerts compare a gauge's age; a store unreadable since the exporter started has no gauge. `CiObserveStoreUnknown` and `CiObserveAuditUnknown` alert on the absent gauge, the log rollup is a pinned store (`logs`, in `CiObserveHourlyStoreStale`), and `CiObserveGapCheckStalled` alerts when the gap check has not finished an answered pass in 3 hours (it waits while the shared GitHub budget is low). `tests/alert-rules.test.yml` holds promtool unit tests of these cases.
- **A run re-run days later kept its old result.** The gap check counts runs, not attempts. Each pass now also lists three (repo, day) pairs whole, the least recently swept first (each day about once a day), and stores again every run whose GitHub attempt is newer (`attempt_sweeps` table, `github_actions_gap_check_attempts_refreshed_total`).
- **Windows ending in the past.** A window that starts before the stored runs now says which part it covers, and its "vs before" note no longer names a date it will never reach.
- Smaller: "Approved at the first review" no longer claims a zero review stage for a pull request approved again later (the stage runs to the final approval); an unreadable `ci-observe-audit.json` reads "cannot be read", not "Not checked against GitHub yet"; a merged count the check could not compare reads "was not checked", not "differs"; the audit fails on an unreadable test history instead of reporting every run as missing its results.

A review round on this change (CodeRabbit's and a two-agent pass) found one data-loss path and several unhandled edges; all are fixed here and each is pinned by a test:

- **One stream per (repo, suite, kind) lost backfill runs older than 84 hours.** Loki refuses an entry that far behind its stream's newest one, and the rollup works through a backlog newest first: a fresh install or a machine that was down would have every run older than that rejected with a 400 -- and a rejected run's lines *and* signatures are never retried. The streams now carry a `bucket` label (the UTC day of the line's stamp), so a stream's entries are at most a day apart and thirty buckets a month per (repo, suite, kind) stay bounded; nothing changes for the queries (they filter after the selector). A run Loki still rejects (its own content) keeps its signatures: they are bundle facts, and the ranking counts them.
- **Five malformed requests crashed the handler thread** instead of the promised error answer: a 5000-digit `Content-Length` (isdigit passes it, int refuses), a non-ASCII bearer token, client id or code verifier (the digest comparisons raise TypeError on str), and a 1 MiB body of nested brackets (RecursionError escapes `except ValueError`). All answered now; the token and client-id signatures also run in separate HMAC domains, so a login literally named `client` cannot sign a client id.
- **A GitHub network blip mid-login dropped the connection** (a traceback out of the OAuth callback); `github_login` wraps its calls and answers `AuthError` naming GitHub.
- **A re-run's older attempt counted under its newer result** in the signature ranking until the next hourly pass read the new bundle; the indexed set now matches the stored attempt, and the run counts as not covered until then (the coverage note says so).
- **`--failures-only` filtered the SQL before the latest attempt was picked**, so a run whose re-run passed looked like its attempt-1 failure and its newest bundle was recorded under the old attempt; the filter now runs after the pick.
- The job-details fetch pins the listed attempt everywhere (a re-run completing between the listing and the fetch used to pair the listed attempt with the newer attempt's jobs); a sweep whose fetch failed no longer records the day as cleanly swept; an unstamped line of a run ended ahead of the local clock takes `now`, not the future; a `.env` key present but empty stops the MCP container instead of starting a 30-second restart loop; Grafana 13's `authLabels: null` reads as a local account (403), not a broken answer (502); the token exchange requires its client id and redirect URI (RFC 6749 4.1.3); a redirect URI ending in a bare `#` is refused; `promtool test rules` runs in CI (the unit tests had nowhere that ran them); the signatures table keeps the server's two-stage ranking (the Grafana sort on score alone floated one-run signatures above real causes).

## Status at 2026-11-21

A full check of the live stack (osac-ci-1) found one live fault and three data gaps; all are fixed here.

- **The pull request store had been frozen for five days.** Since 2026-11-16 12:09 UTC every hourly pass of `ci_observe_prs.py` stopped with "the pull request listing failed for osac-ci-artifacts; coverage did not advance". The pass lists every repository of the organization, and the token fix of 2026-11-16 (read access to the private artifact repository) made that repository visible to the listing while its pull requests stay refused (the token holds Actions: Read on it, nothing more). New pull requests were still stored each hour, but the coverage marker stood still and the page said data through Nov 16. The service now passes `--repo osac --repo osac-test-infra`, the two repositories the Pull requests page covers; nothing else is listed.
- **2072 runs of the last 30 days were stored as "no artifact" under the pre-2026-11-15 one-place reason and never read again.** The #821 reset only cleared the rows that named the private repository's 404; the rows from the same broken era that carry the old generic reason (mostly pull-request and merge-queue runs, whose artifacts are on the run and readable) stayed. The trends migration now deletes those rows too, and the hourly pass reads the runs again: one whose artifact is truly absent gets today's reason, which names the run and the place.
- **The daily audit crashed on 2026-11-21 03:36 UTC without writing its JSON** (GitHub was refusing requests around that hour; the audit fails fast by design). The file on disk stayed a day old and nothing alerted. The exporter now pins `ci_observe_store_last_success{store=...}` for every store (a finished poll cycle, the trends and spans rollups, the pull requests' covered window, the audit's check), and `CiObservePollStalled`, `CiObserveHourlyStoreStale` and `CiObserveAuditStale` alert on it.
- **The job history is now proven complete every hour over the whole 30-day retention.** The reconciliation re-lists only the last 48 hours; beyond that, only the daily audit checked. The gap check asks GitHub for the completed-run count of each fully-past day (one call per repo per day), compares it with the stored rows, and verifies a differing day run by run through the same storing path the backfill uses. It is instant while everything is there, spends calls only on a real gap, records `event="dynamic"` runs and day-edge runs as a verified day's adjustment, and writes a day that GitHub would not answer as an error, never as "no gap". `CiObserveJobHistoryGap` alerts on a gap that stays.

Two smaller repairs: the snapshot workflow `e2e-vmaas.yml` now uploads its artifact as `osac-logs-full-install-<run>`, the VMaaS suite's one name, so its JUnit reaches the test history (it had not run in 90 days, so nothing to re-read); and the insight documents take an `end` parameter (a UTC date or second-precision time), so a window can end anywhere in the past, not only at now.

The six runs whose Failed tests panel answers 502 "no artifact in run ..., where pr/merge_queue runs keep it" are runs cancelled mid-test: their gather and upload steps are skipped by design, so the artifact never existed. The panel is right, and it now says so: when the suite's stored steps include no upload step, the error adds that no artifact was ever uploaded. The audit counts them under its errors, which is also right.

Known and accepted: scheduled and manual runs from before 2026-11-13 stay unreadable; their on-run artifacts expired around 2026-12-13 — the date this entry named — so they never become readable. The tokens and the stores were otherwise healthy (checked 2026-11-21: audit `runs_missing: 0` for the job history, `private_readable: true`).

## Status at 2026-11-15

The E2E run page said **No failures.** for run 43552935524 (E2E VMaaS Production Install, 2026-11-14), whose test step had failed. Since 2026-11-13 scheduled and manual E2E runs publish their logs artifact (with the JUnit file) to the private repository `osac-project/osac-ci-artifacts`. The exporter's token could not read it, and every way that read could fail ended as an empty list, which the table prints as **No failures.**

The failed tests now have one path, and every way off it is an error:

- **Where the artifact is.** The run's trigger decides the one place: pull-request and merge-queue runs keep it on the run (they get no app key, on purpose: `e2e-pr-*.yml`, `e2e-queue.yml`); scheduled and manual runs publish it to `osac-ci-artifacts`. The capture's suite decides the one name: `osac-logs-full-install-<run id>` (VMaaS), `osac-logs-caas-full-install-<run id>`, `osac-logs-bmaas-full-install-<run id>`. No second place is looked in. A merge-queue run holds all three suites, and each suite's page reads its own artifact; before, every page read the VMaaS one.
- **Failed tests panel.** It reads `/api/ci-observe/failed-tests?capture_id=`: the JUnit file's failed tests, and **No failures.** only when the file lists none. Anything else is an HTTP 502 whose status line, which Grafana shows on the panel, says what failed, where and what to fix; the workflow exporter logs the same line at ERROR. That covers a GitHub refusal or error, no artifact at the place, expired, too large, no or unreadable `junit.xml`, a capture of an earlier attempt than the stored one (an artifact does not say which attempt uploaded it), and a test step that failed while `junit.xml` lists no failed test (pytest stopped before it reported one). The job-history panels read `/api/ci-observe/run`, which reads no artifact, so a failed read does not take them down.
- **Test history.** It reads each run's artifacts at the same one place. A run's own fact (no artifact there, expired, no `junit.xml`) is stored with that reason. GitHub refusing or failing to answer is the same for every run: the reads stop, what was read is stored, the pass logs the reason and exits 1, and the pages' **Data as of** shows the test results going stale (until 2026-11-22 a stopped pass stored nothing; see the status of that day). Runs stored as "no artifact" after a 404 from `osac-ci-artifacts`, the answer to a token that cannot see it, are read once more.
- **The credential.** The monitoring GitHub app (see the README) needs **Actions: Read-only** and an installation on `osac-project/osac-ci-artifacts`. A manual setup with `PRIVATE_GITHUB_TOKEN` needs the `repo` scope on a classic token, or that repository with **Actions: Read-only** on a fine-grained one.

The daily check against GitHub now covers the tests too: whether the token can read `osac-ci-artifacts`; that every suite run that ran its tests has test results; and, for the 10 newest runs that failed in their test step, the run page's failed tests and the test history against the run's own JUnit file, downloaded and parsed by the check. What it finds is under **Missing or partial data** on every E2E page.

To see what the run page answers for one run, on the central host:

```bash
curl -s -w '\n%{http_code}\n' 'http://127.0.0.1:9103/api/ci-observe/failed-tests?capture_id=vmaas-main-43552935524-a1'
```

## Status at 2026-11-14

A check against GitHub (`ci_observe_audit.py`) found the pages count what `ci-observe/model.md` says and store what GitHub says, with three faults, fixed here:

- **Missing runs.** The exporter reads the 50 newest completed runs per poll and follows the runs it saw active. A burst of more than 50 runs between two polls, a restart or a failed poll lost runs for good: 61 of 5,309 counted suite runs in 28 days. It now also lists every completed run created in the last 48 hours every 30 minutes and at start, and stores what it does not have (`RECONCILE_INTERVAL`, `RECONCILE_HOURS`, `RECONCILE_MIN_RATE_LIMIT`; `github_actions_reconciled_runs_total` counts what it stored). Runs older than 48 hours are recovered once by hand:

  ```bash
  podman exec -e BACKFILL_DAYS=30 workflow-exporter python3 /app/workflow-exporter.py
  ```
- **Outdated results.** A stored run was read again only when its attempt number grew; a run that waited for approval (`action_required`) and then ran kept its first result. A completed run whose conclusion changed under the same attempt is now stored again. A suite row of a re-run merge-queue or pull-request run keeps the attempt its own test job ran in, so a suite that did not run again stays a first-try result.
- **Machine accounts counted as people.** `osac-ci-bot` approvals and `redhat-chai-bot` reviews counted as human reviews. Bots, `[bot]` logins and the accounts `CI_OBSERVE_MACHINE_ACCOUNTS` names (`osac-ci-bot,redhat-chai-bot,openshift-ci-robot,openshift-cherrypick-robot` by default) are no longer reviewers or review requests.

The Pull requests page also changed:

- Review ends at the **final approval**: the last human approval before the pull request first entered the merge queue, or before the merge when it never queued. Waiting runs from the final approval to the queue. Most pull requests are approved by the first person who reviews them, so the review stage is 0 for them; **Approved at the first review** says how many, **Ready to final approval** how long getting approved takes. **Review to approval** and **First approval to queue** are gone; **Last approval to queue** is **Final approval to queue**.
- An **About these numbers** table, as the run pages have.
- Record format 4. A stored pull request no machine account reviewed is promoted in place; the others are read again, 100 per daily full pass. To read them now, run the catch-up below (`--refresh-old`).

`ci-observe-audit.timer` runs the check daily at 03:35 UTC and writes `ci-observe-audit.json` next to the stores. Every page shows what it compared and what differed under **Data as of** and **Missing or partial data** in **About these numbers**. By hand:

```bash
podman exec workflow-exporter python3 /app/ci_observe_audit.py --days 30
podman exec workflow-exporter python3 /app/ci_observe_audit.py --part prs --pr 2061 --sample 0
```

## Status at 2026-11-07

The ci-observe pages were redesigned around four across-runs pages. Built and checked against a seeded dataset; not yet deployed:

- **Overview** is the entry page: pass rate, time to result, the wait for a runner, failure causes, flaky and failing tests, the slowest tests, what the tests wait for, and the pull request numbers, per suite and over time.
- **Where the time goes**, **Why runs fail** and **Test history** replace **Trends**. They read `/api/ci-observe/health`, `time`, `failures`, `tests`, `test` and `waits` (`ci_observe_insights.py`), cached for two minutes.
- The workflow exporter stores each E2E job's timeline (runner wait, step start and end). `ci_observe_phases.py` maps every step to a phase and every failure to a cause.
- `ci-observe-trends.timer` runs hourly and reads only runs it has not read; it also archives the suite runs for 90 days. `ci-observe-spans.timer` rolls each recorded run's trace up once into per-test setup, waits, actions and teardown.
- **Pull requests** gained the window's medians, rebases, reviews, queue ejections and E2E reruns above the one-pull-request detail. `prs.db` keeps 90 days.
- **Pull requests** gained each pull request's lifecycle: every event (`pr_timeline`), the stretches it spent in each state, review rounds, re-approvals, files changed and the working groups that had to approve; Author and Working groups filters; and the across-pull-request views (every merged pull request as a dot, time to merge per week, where the time goes by working groups and by files, the slowest pull requests stretch by stretch). The backfill reads them with one GraphQL query per pull request on top of the REST calls; GraphQL has its own hourly budget, and the pass stops when fewer than 100 points remain. The working groups need a token that may read the organization's teams (classic: `read:org`; fine-grained: organization permission Members, read-only). Without that, the pass logs one warning, stores everything else, shows the working groups as not measured, and reads those pull requests again once the token can. The timer fires every ten minutes; rows stored before the current record format are read again 15 per repository per pass, straight from the database (an incremental listing cannot see them, and the full pass's 100-per-pass refetch budget is spent newest-first, which would starve the smaller repository for days). To read them all at once, run the one-time catch-up on the central host (re-run it if it stops on the rate limit; it resumes):

  ```bash
  podman exec workflow-exporter python3 /app/ci_observe_prs.py --days 90 --refresh-old
  ```
- **Runs** (the list; called **Start here** before this change) is filtered to the three suites; **E2E run** shows where the run's time went.
- `test_ci_observe_dashboard_contract.py` serves the exporter over the seed and resolves every panel query of every page.

## Status at 2026-11-06

The collector-first path is live. What works now, verified against the central backend on `osac-ci-1`:

- Live push is the delivery path. A recorded run streams pytest traces, cluster logs and kubelet metrics to the central backend while the test runs. The capture step uploads no telemetry. The separate failure gather still uploads a redacted artifact.
- Standard VMaaS, BMaaS and CaaS full-install runs record by default in both repositories, for pull request, merge queue, scheduled and manual runs. Netris, stretched, agentless and full-regression workflows have no capture action yet.
- Every store keeps 30 days: Tempo, Prometheus, Loki, the GitHub artifact, the workflow exporter, `prs.db` and `trends.db`.
- **Start here** (the page now called **Runs**) shows Run, Workflow, Repository, PR, Branch, Started by, Result, Recorded, Started and GitHub. Repository, Suite and Result filter the data; every column also has a filter. Every identifier is a link. A run with no recording opens GitHub.
- **E2E run** shows Result, Tests run and Test time, then collapsed Failures, Jobs and steps, Test list, Run info and Cluster rows. Result comes from GitHub. Run info links the run, PR and commit. Jobs and steps show where the time went outside the test itself. Cluster shows pods, CPU, memory and nodes for the run window. The page refreshes every minute.
- **Pull requests** starts from one pull request, chosen from the list or typed by number. Its identity line links the number, title, author and repository, and one date line says when it opened and merged or closed. Five numbers give the total and the four long stages (Authoring, Review, Waiting and Queue); a value the data cannot support says **not measured**, never 0. A stacked horizontal bar shows all five stages on a fitted duration axis, with a missing stage absent rather than zero. Queue attempts and E2E runs sit below it, newest run first; every identifier is a link. A bottom Status row is the only place a long explanation appears, such as why a pull request is missing or its history could not be read. The dropdown is the browser, so this page has no all-pull-request tables. The Repository control picks `osac` or `osac-test-infra`. A pull request that is still open is read from GitHub when the page loads; while it is still in the queue, queue time runs to now. **Trends** (the page the 2026-11-07 redesign above replaced with **Where the time goes**, **Why runs fail** and **Test history**) answers "is this test or this job failing more often or getting slower?" for one unit over 7 or 30 days: runs, pass rate, p50, p95, p99 and mean duration, a daily chart, a duration chart and the recent runs. A job is a repository and display name, so retries and suites aggregate. The E2E run page's Jobs table links each job to its history.
- Capture ids stay readable (`bmaas-main-<run-id>-a1`). Suite and PR are promoted to Loki and Prometheus labels.
- `monitoring-setup.sh --update-central` queues `ci-observe-trends.service` once after enabling its timer, so the schema migration and the 30-day re-roll start during the deploy. It returns without waiting for them: the backfill takes many minutes. The page keeps the previous rollup until this pass finishes, and the read path tolerates the old schema. A start that systemd cannot queue only warns, and the 04:15 timer retries.
- Batch-era session traces remain queryable through the archive datasource.

Known gaps:

- No run waterfall or task timeline for queue, provision, build, test and teardown.
- No attempts or flake view, no Kubernetes events, no waits table, no per-test trace and log links, no service call summary.
- No CI SLOs, capture coverage target or telemetry pipeline health.
- No outcome-based sampling and no long-term rollups.
- The **Trends** window's p99 and mean are not measured for days rolled up before raw per-run durations were stored; those days keep their counts and daily p50 and p95. **Trends** is the page the 2026-11-07 redesign above replaced.
- Telemetry still uses `osac.ci.*` names. OpenTelemetry CI/CD and test names are the planned shared vocabulary.

[`ci-observe/observability.md`](ci-observe/observability.md) explains the impact and the order of work.

Operational gaps that remain:

- The router keeps its sending queues in memory. A router restart while a backend is down discards already accepted batches. Persistent queue storage is a follow-up.
- Collectors use `insecure_skip_verify` for the internal CA. Mounting the CA into the gateway pod for real verification is a follow-up.
- Freshly flushed Tempo blocks are invisible to TraceQL search for up to 15 minutes. A just-finished run's spans appear with that delay. This is Tempo 2.10 behavior, not a bug.
- GitHub OAuth users may see a reduced sidebar without Explore. The admin account sees the full navigation.
