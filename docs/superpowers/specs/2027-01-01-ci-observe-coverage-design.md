# CI Observe coverage ledger and reconciler

Status: proposed
Date: 2027-01-01

## Intent

CI Observe must not show a fresh timestamp while data is missing. It must recover every record whose source still exists, retry failures without a person watching, and say exactly what cannot be recovered.

The reader should be able to trust this sentence:

> Data complete through 16:00 UTC, verified at 16:05 UTC.

That sentence must be false if any run that finished before 16:00 UTC is still missing data that exists.

## Goals

- Recover every test result, span, log signature and root cause whose source still exists in `osac`, `osac-test-infra` or `osac-ci-artifacts`.
- Re-read artifacts by inventory, not only by the names today's workflows use.
- Keep one coverage state for every in-scope run and store.
- Retry pending work automatically, within GitHub's rate limits.
- Publish watermarks only after an independent check proves them.
- Show pending work, terminal gaps and proof age in MCP and Grafana.
- Make deploys trigger catch-up work.

## Non-goals

- Recreate artifacts GitHub has deleted.
- Change GitHub's pass or fail result.
- Keep data past the configured 90-day archive or 30-day telemetry retention.
- Fix flaky tests.

## Anti-goals

- A watermark that advances past pending work.
- A terminal gap counted as data that is present.
- A retry loop that hides its backlog.
- A green service status with stale data.
- A deploy that kills a rollup and leaves it until the next timer.

## Constraints

- Python standard library and the existing monitoring test stack.
- SQLite stores and systemd user timers on `osac-ci-1`.
- GitHub artifacts and Tempo/Loki retention are 30 days.
- The archive keeps 90 days.
- GitHub API calls must stay above the configured reserve.
- No fallback that turns an unread source into zero or success.
- A missing source registry table is an error. A missing optional store table means no rows. A missing column in an existing table reads as an empty value, never a crash.
- No secrets in source, logs or fixtures.

## Approaches considered

### A. Harden each rollup

Add retries, drain modes, honest freshness, post-deploy catch-up and real alerts to the existing timers.

This is smaller and should be done, but it leaves several independent ideas of completeness. A new store can still drift without a shared check.

### B. Coverage ledger and reconciler

Derive one state per run and store, recover pending rows, and verify watermarks independently. Existing rollups become data producers. A reconciler checks their output against the source registry.

This gives one invariant and one place to look. It needs a schema, a reconciler and a verifier.

### C. A job queue

Enqueue every run and store, with workers, retries and dead letters.

This is a larger system than the problem needs. SQLite already holds the work, and the source registry already exists.

## Chosen design

Use B, with the hardening from A inside it.

### Source registry

The workflow exporter's `jobs` and `captures` tables are the run registry. Its hourly GitHub gap check proves that registry complete for the last 30 days. `suite_runs` is the 90-day archive and is authoritative for days 31-90.

The verifier lists GitHub's runs for the whole 90-day window before it lets a watermark approach the present. It sends `If-None-Match` per UTC day and reuses the cached run ids on a 304, so a late run is still seen without spending the hourly budget. A stale or failed registry proof stops publication; the exporter's gap check alone is not enough.

Pull requests use `pr_events` plus direct GitHub pull request reads. GitHub's search count is not authoritative because its index can omit a merged pull request.

### Coverage ledger

Add these tables to `trends.db`:

```sql
CREATE TABLE coverage_items (
    item_key TEXT NOT NULL,
    store TEXT NOT NULL,
    kind TEXT NOT NULL,          -- run or pull_request
    repo TEXT NOT NULL,
    run_id TEXT,
    suite TEXT,
    number INTEGER,
    finished_at TEXT,
    state TEXT NOT NULL,         -- pending, complete, terminal, not_applicable
    reason TEXT NOT NULL DEFAULT '',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_attempt_at TEXT,
    next_retry_at TEXT,
    updated_at TEXT NOT NULL,
    details TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (item_key, store)
);

CREATE TABLE coverage_watermarks (
    store TEXT PRIMARY KEY,
    data_complete_through TEXT,
    resolved_complete_through TEXT,
    verified_at TEXT,
    proof_ok INTEGER NOT NULL,
    proof TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE coverage_proofs (
    id INTEGER PRIMARY KEY,
    store TEXT NOT NULL,
    complete_through TEXT,
    checked_at TEXT NOT NULL,
    ok INTEGER NOT NULL,
    run_count INTEGER NOT NULL,
    pending_count INTEGER NOT NULL,
    terminal_count INTEGER NOT NULL,
    source_hash TEXT NOT NULL,
    details TEXT NOT NULL
);
```

`item_key` is `run:<repo>:<run_id>:<suite>` or `pr:<repo>:<number>`.

States:

- `pending`: the source may still exist. Retry it.
- `complete`: the expected data is present.
- `terminal`: the source is gone, unreadable or outside retention. Keep the reason.
- `not_applicable`: the run did not produce this kind of data.

A terminal item can reopen if a later inventory finds its source. A complete item can reopen if a new attempt appears or verification finds a mismatch. Re-derivation preserves the reconciler's `attempts`, `last_attempt_at`, `next_retry_at` and `details`; a new attempt replaces the state, never the backoff.

### Deriving state

The reconciler derives state from the real tables instead of trusting each writer:

- Test results: `run_fetches` and `test_runs`. Runs that never reached a test step are `not_applicable`.
- Spans: `span_runs`. Integration runs have no E2E capture, so they are `not_applicable`. An E2E capture missing inside 30 days is pending, then terminal.
- Log signatures: `artifact_logs` and `artifact_log_signatures`. A run with no artifact is pending inside 30 days and terminal after it.
- Root causes: `run_root_causes` and `rc_lane_markers`. Non-failed runs are `not_applicable`. A final lane marker is terminal; a transient marker or no row is pending.
- Pull requests: `pr_events` and direct GitHub reads. Open pull requests stay live and are not part of the closed-PR watermark.

This catches manual edits, old bugs and writers that stop reporting.

### Recovery

`ci_observe_recover.py` handles one store or all stores, with `--dry-run` and `--apply`.

For each run missing test results:

1. Try today's expected names in both artifact places.
2. List every artifact on the run in its own repository.
3. For runs still missing, scan the `osac-ci-artifacts` artifact pages and match the run id in the name. Cache that inventory for the pass.
4. Try every artifact that could hold JUnit, not only today's expected names.
5. Download and parse every `junit.xml` and `junit-*.xml` in the zip.
6. Merge the rows and mark the item complete.
7. If nothing usable exists, mark it terminal with the HTTP result, artifact names and reason.

For other stores:

- Spans: retry captures inside Tempo's 30 days. Older missing spans are terminal.
- Logs: retry runs inside the 30-day artifact window. Older missing rows are terminal.
- Root causes: retry failed runs while GitHub still serves the job log. A 404 or 410 is terminal. A 403, 429 or 5xx stays pending.
- Pull requests: run the full 90-day backfill. Verify count differences with direct pull request reads, not search alone.

The same recovery runs daily, so late-arriving artifacts are found.

### Watermarks

Each store gets two watermarks:

- `data_complete_through`: every item before this instant is `complete` or `not_applicable`. A terminal gap blocks it.
- `resolved_complete_through`: `terminal` also counts as resolved, and the terminal count is shown beside it.

The strict watermark answers the user's requirement. The resolved watermark shows operational progress without hiding terminal gaps.

A watermark is the greatest instant where the condition holds. If an unresolved item exists, the watermark is one second before that item's `finished_at`. If a late item arrives behind a watermark, the watermark moves back until that item resolves. A retraction is visible and alerts.

A watermark is published only after the independent verifier checks every item at or before it. `verified_at` is the proof time. If the proof is stale or fails, MCP and Grafana show `unverified`, not a fresh timestamp.

The overall watermark is the minimum across `test_results`, `spans`, `logs` and `root_causes`. A best-effort store cannot be dropped from the headline just because it is behind. Pull requests have their own watermark because they are a different population.

Coverage rows are pruned at the same 90-day boundary as the stores they describe. A terminal item can hold strict coverage only while it is inside retention. Once it ages out, it no longer blocks the watermark.

### Verifier

The artifact-log pass records `logs` and `root_causes` freshness separately. A refused job-log lane leaves root-cause freshness old, so the existing stale alert can fire even when bundle signatures were read.

`ci_observe_coverage_audit.py` runs every 15 minutes and:

1. Enumerates the source registry.
2. Checks actual store rows, not only ledger states.
3. Confirms every item at or before the candidate watermark is resolved.
4. Writes a proof with counts, a source hash and the first pending or terminal items.
5. Advances the watermark only when the proof passes.

A failed proof leaves the old watermark marked unverified. It never advances it.

### Reconciler

`ci_observe_coverage.py` runs every 15 minutes. It:

- Derives ledger states from the stores.
- Retries pending items whose `next_retry_at` has passed.
- Uses the GitHub budget reserve and a ten-minute work budget.
- Uses exponential backoff capped at one hour.
- Leaves a clear pending count when it stops.
- Never marks a failed read as complete or zero.

It processes until the pending set is empty or the budget stops it, rather than using a small fixed per-pass limit.

### Deploys

`monitoring-setup.sh` stops rollup services before restarting `workflow-exporter`, then starts the coverage service after the restart. A deploy cannot leave killed rollups waiting for the next timer.

### Alerts and notification

Add alerts for:

- Pending work older than 30 minutes for logs or spans, or two hours for test results.
- A proof older than 30 minutes or a failed proof.
- A watermark retraction.
- A reconciler that has not finished in 30 minutes.

Deployment must fail when `SLACK_WEBHOOK_URL` is missing instead of leaving the placeholder. Fix Alertmanager's data directory ownership so `nobody` can write its notification log.

### MCP and Grafana

Add a `coverage_status` MCP tool. Add the same fields to every tool's `about`:

- `data_complete_through`
- `resolved_complete_through`
- `verified_at`
- `proof_ok`
- `pending_count`
- `terminal_count`
- `oldest_pending`

Grafana's Overview gets a coverage row per store with both watermarks, proof age, pending count, terminal count and links to the affected runs.

## Rollout

1. Deploy the schema and reconciler in dry-run mode.
2. Build the initial ledger for the full 90-day archive, not only new runs.
3. Compare derived states with current store contents.
4. Enable writes and run recovery for the full 90 days.
5. Verify proofs and watermarks before changing the UI.
6. Switch MCP and Grafana to the new fields.
7. Keep the old source text as a fallback only when the proof is unverified, and label it unverified.

## Verification

- Unit tests for late arrivals, retractions, terminal states, proof failures and retry backoff.
- Integration tests with fake GitHub artifact listings and temporary stores.
- A live recovery report with before and after counts for every store.
- A proof row for every watermark shown.
- A deliberate pending item that blocks a watermark in a test.
- A failed proof that makes MCP and Grafana show `unverified`.

## Builder decisions

The builder may choose batch sizes, retry jitter and exact log wording. The builder must keep the watermark contract, the two watermark kinds, independent verification and terminal reasons.