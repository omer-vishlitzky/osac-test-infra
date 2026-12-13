# ci-observe operator reference

This is the operator reference for ci-observe, the telemetry path that records OSAC E2E runs.
For an introduction, start with [ci-observe/README.md](ci-observe/README.md).

The application and the individual tests keep their current source and behavior.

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

Known and accepted: scheduled and manual runs from before 2026-11-13 stay unreadable until their on-run artifacts expire around 2026-12-13; the tokens and the stores are otherwise healthy (checked 2026-11-21: audit `runs_missing: 0` for the job history, `private_readable: true`).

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
- **Start here** is now **Runs** (the list), filtered to the three suites; **E2E run** shows where the run's time went.
- `test_ci_observe_dashboard_contract.py` serves the exporter over the seed and resolves every panel query of every page.

## Status at 2026-11-06

The collector-first path is live. What works now, verified against the central backend on `osac-ci-1`:

- Live push is the delivery path. A recorded run streams pytest traces, cluster logs and kubelet metrics to the central backend while the test runs. The capture step uploads no telemetry. The separate failure gather still uploads a redacted artifact.
- Standard VMaaS, BMaaS and CaaS full-install runs record by default in both repositories, for pull request, merge queue, scheduled and manual runs. Netris, stretched, agentless and full-regression workflows have no capture action yet.
- Every store keeps 30 days: Tempo, Prometheus, Loki, the GitHub artifact, the workflow exporter, `prs.db` and `trends.db`.
- **Start here** shows Run, Workflow, Repository, PR, Branch, Started by, Result, Recorded, Started and GitHub. Repository, Suite and Result filter the data; every column also has a filter. Every identifier is a link. A run with no recording opens GitHub.
- **E2E run** shows Result, Tests run and Test time, then collapsed Failures, Jobs and steps, Test list, Run info and Cluster rows. Result comes from GitHub. Run info links the run, PR and commit. Jobs and steps show where the time went outside the test itself. Cluster shows pods, CPU, memory and nodes for the run window. The page refreshes every minute.
- **Pull requests** starts from one pull request, chosen from the list or typed by number. Its identity line links the number, title, author and repository, and one date line says when it opened and merged or closed. Five numbers give the total and the four long stages (Authoring, Review, Waiting and Queue); a value the data cannot support says **not measured**, never 0. A stacked horizontal bar shows all five stages on a fitted duration axis, with a missing stage absent rather than zero. Queue attempts and E2E runs sit below it, newest run first; every identifier is a link. A bottom Status row is the only place a long explanation appears, such as why a pull request is missing or its history could not be read. The dropdown is the browser, so this page has no all-pull-request tables. The Repository control picks `osac` or `osac-test-infra`. A pull request that is still open is read from GitHub when the page loads; while it is still in the queue, queue time runs to now. **Trends** answers "is this test or this job failing more often or getting slower?" for one unit over 7 or 30 days: runs, pass rate, p50, p95, p99 and mean duration, a daily chart, a duration chart and the recent runs. A job is a repository and display name, so retries and suites aggregate. The E2E run page's Jobs table links each job to its history.
- Capture ids stay readable (`bmaas-main-<run-id>-a1`). Suite and PR are promoted to Loki and Prometheus labels.
- `monitoring-setup.sh --update-central` queues `ci-observe-trends.service` once after enabling its timer, so the schema migration and the 30-day re-roll start during the deploy. It returns without waiting for them: the backfill takes many minutes. The page keeps the previous rollup until this pass finishes, and the read path tolerates the old schema. A start that systemd cannot queue only warns, and the 04:15 timer retries.
- Batch-era session traces remain queryable through the archive datasource.

Known gaps:

- No run waterfall or task timeline for queue, provision, build, test and teardown.
- No attempts or flake view, no Kubernetes events, no waits table, no per-test trace and log links, no service call summary.
- No CI SLOs, capture coverage target or telemetry pipeline health.
- No outcome-based sampling and no long-term rollups.
- Trends window p99 and mean are not measured for days rolled up before raw per-run durations were stored; those days keep their counts and daily p50 and p95.
- Telemetry still uses `osac.ci.*` names. OpenTelemetry CI/CD and test names are the planned shared vocabulary.

[`ci-observe/observability.md`](ci-observe/observability.md) explains the impact and the order of work.

Operational gaps that remain:

- The router keeps its sending queues in memory. A router restart while a backend is down discards already accepted batches. Persistent queue storage is a follow-up.
- Collectors use `insecure_skip_verify` for the internal CA. Mounting the CA into the gateway pod for real verification is a follow-up.
- Freshly flushed Tempo blocks are invisible to TraceQL search for up to 15 minutes. A just-finished run's spans appear with that delay. This is Tempo 2.10 behavior, not a bug.
- GitHub OAuth users may see a reduced sidebar without Explore. The admin account sees the full navigation.

## Scope

ci-observe collects test phases, Go service requests and selected cluster evidence for E2E runs.
A pytest plugin supplies test context, Beyla observes Go requests, and OpenTelemetry Collector Contrib collects and forwards the data.
There is no new database schema, custom exporter or per-test registration.

The central backend is Grafana's `otel-lgtm` image: Grafana with Tempo, Loki and Prometheus.
It runs on `osac-ci-1`, next to the Tempo 2.10 instance that holds the newer traces.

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
9092. The other ports on that machine are taken (3000 deployed Grafana, 3443
Caddy, 9090 cockpit, 9091 central Prometheus, 9100-9104 exporters). The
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
seconds. None of this data is in the ci-observe stores — fleet health
belongs to the CI Fleet folder, and the tools' Grafana URLs open the CI
Fleet dashboards. A Prometheus the exporter cannot read is a 200 whose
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
