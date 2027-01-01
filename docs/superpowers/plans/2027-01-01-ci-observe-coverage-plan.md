# CI Observe coverage implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Recover every CI Observe record whose source still exists, retry the rest without silent gaps, and publish watermarks that are proved before they are shown.

**Architecture:** A coverage ledger in `trends.db` records one state per run or pull request and store. A reconciler derives those states from the real stores and retries pending work. An independent verifier checks the source registry and store rows before it advances strict and resolved watermarks. MCP and Grafana read those verified watermarks.

**Tech Stack:** Python 3.12, SQLite, systemd user timers, pytest, Grafana Infinity, GitHub REST API.

**Spec:** `docs/superpowers/specs/2027-01-01-ci-observe-coverage-design.md`

**Prerequisites:** Merge #1097 (span query) and #1098 (artifact-log pruning) before the live recovery task.

## Global Constraints

- Archive retention is 90 days. Artifact, Tempo and Loki retention is 30 days.
- `CI_OBSERVE_KEEP_DAYS` defaults to 90.
- No new runtime dependency.
- No fallback that turns missing data into zero, success or a fresh timestamp.
- A missing source registry table is an error. A missing optional store table means no rows. A missing column reads as an empty value.
- GitHub calls must stop at the configured reserve.
- Tests run from `monitoring/tests` with `.venv/bin/pytest`.
- Every new behavior starts with a failing test.
- Commit each task with `git commit -s` and an `Assisted-by` trailer.

## Review Focus

- A late run arrives behind a watermark. The watermark must move back, and the retraction must be visible.
- A terminal artifact gap exists. Strict completeness must stop before it; resolved coverage may pass it with the terminal count shown.
- A proof fails or goes stale. MCP and Grafana must show `unverified`, never a fresh timestamp.
- GitHub returns 403, 429 or 5xx during recovery. Work stays pending with backoff and never becomes complete.
- A deploy restarts the exporter. Catch-up must start after the restart without waiting for the next timer.

---

### Task 1: Coverage schema and watermark math

**Files:**
- Create: `monitoring/scripts/ci_observe_coverage.py`
- Create: `monitoring/tests/coverage_helpers.py`
- Create: `monitoring/tests/test_ci_observe_coverage.py`

**Interfaces:**
- Produces: `STORES`, `CoverageItem`, `ensure_schema`, `upsert_item`, `items_for`, `watermarks_for`, `compute_watermarks`, `prune_coverage`.

- [ ] **Step 1: Write the failing tests**

```python
# coverage_helpers.py
NOW = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
NOW_TEXT = "2027-01-01T12:00:00Z"


def item(item_key, store, state, finished_at):
    return CoverageItem(item_key=item_key, store=store, kind="run", repo="osac",
                        run_id=item_key.split(":")[2], suite="vmaas",
                        finished_at=finished_at, state=state,
                        updated_at=NOW_TEXT)


def source_run(**overrides):
    ...


def run(run_id, **overrides):
    ...


def capture(**overrides):
    ...


def artifact(name, run_id, source="run"):
    ...


def zip_with_junit():
    ...


def case(name):
    ...


def merged(number):
    ...


def response(status, payload=None):
    ...


def jobs_payload():
    ...


def test_pending_item_blocks_both_watermarks(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"))
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "pending", "2027-01-01T11:00:00Z"))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] == "2027-01-01T10:59:59Z"
    assert marks["test_results"]["resolved_complete_through"] == "2027-01-01T10:59:59Z"


def test_terminal_item_blocks_only_strict_watermark(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", "2027-01-01T10:00:00Z"))
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "terminal", "2027-01-01T11:00:00Z"))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] == "2027-01-01T10:59:59Z"
    assert marks["test_results"]["resolved_complete_through"] == NOW_TEXT
    assert marks["test_results"]["terminal_count"] == 1


def test_late_item_retracts_a_watermark(conn):
    upsert_item(conn, item("run:osac:2:vmaas", "test_results", "complete", "2027-01-01T11:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == NOW_TEXT
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "pending", "2027-01-01T10:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == "2027-01-01T09:59:59Z"


def test_not_applicable_does_not_block(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "not_applicable", "2027-01-01T10:00:00Z"))
    assert compute_watermarks(conn, NOW)["test_results"]["data_complete_through"] == NOW_TEXT


def test_old_terminal_item_ages_out(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "terminal", "2026-09-01T10:00:00Z"))
    prune_coverage(conn, NOW)
    assert items_for(conn, "test_results") == []


def test_unknown_finish_time_blocks_the_watermark(conn):
    upsert_item(conn, item("run:osac:1:vmaas", "test_results", "complete", ""))
    marks = compute_watermarks(conn, NOW)
    assert marks["test_results"]["data_complete_through"] is None
    prune_coverage(conn, NOW)
    assert len(items_for(conn, "test_results")) == 1
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: FAIL because the module and functions do not exist.

- [ ] **Step 3: Implement the schema and watermark functions**

```python
STORES = ("test_results", "spans", "logs", "root_causes", "pull_requests")

@dataclass(frozen=True)
class CoverageItem:
    item_key: str
    store: str
    kind: str
    repo: str
    run_id: str = ""
    suite: str = ""
    number: int = 0
    finished_at: str = ""
    state: str = "pending"
    reason: str = ""
    attempts: int = 0
    last_attempt_at: str = ""
    next_retry_at: str = ""
    updated_at: str = ""
    details: dict = field(default_factory=dict)


def ensure_schema(conn: sqlite3.Connection) -> None: ...
# ensure_schema also creates coverage_registry_days(
#     day TEXT PRIMARY KEY, etag TEXT, run_ids TEXT NOT NULL, checked_at TEXT NOT NULL)
def upsert_item(conn: sqlite3.Connection, item: CoverageItem) -> None: ...
def items_for(conn: sqlite3.Connection, store: str, state: str | None = None) -> list[CoverageItem]: ...
def watermarks_for(items: list[CoverageItem], now: datetime) -> dict[str, dict]: ...
def compute_watermarks(conn: sqlite3.Connection, now: datetime) -> dict[str, dict]: ...
def prune_coverage(conn: sqlite3.Connection, now: datetime) -> int: ...
```

`watermarks_for` is pure and returns `data_complete_through`, `resolved_complete_through`, `pending_count`, `terminal_count` and `oldest_pending` for each store. `compute_watermarks` reads the ledger and calls it. An empty store has no watermark until its verifier proves one. The verifier in Task 3 calls `watermarks_for` with the items it observed itself.

`prune_coverage` deletes coverage rows whose `finished_at` is older than `CI_OBSERVE_KEEP_DAYS` and returns the count. `sync_coverage` calls it in Task 2.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_coverage.py monitoring/tests/coverage_helpers.py monitoring/tests/test_ci_observe_coverage.py
git commit -s -m "NO-ISSUE: add the coverage ledger and watermark math"
```

### Task 2: Source registry and state derivation

**Files:**
- Modify: `monitoring/scripts/ci_observe_coverage.py`
- Modify: `monitoring/tests/coverage_helpers.py`
- Modify: `monitoring/tests/test_ci_observe_coverage.py`

**Interfaces:**
- Consumes: `CoverageItem`, `ensure_schema`, `upsert_item`, `prune_coverage` from Task 1.
- Produces: `SourceRun`, `source_runs`, `ran_tests`, `derive_item`, `sync_coverage`.

- [ ] **Step 1: Write the failing tests**

Add `coverage_stores(tmp_path)` to `coverage_helpers.py`. It returns `(conn, exporter_db, trends_db)`, creates `trends.db` with `ci_observe_trends.open_trends_db`, inserts one `suite_runs` row for run 501, and creates an `exporter.db` with the `jobs` and `captures` tables. Its `suite` argument picks the workflow name, so `vmaas` becomes `E2E VMaaS Full Install`.

```python
def test_source_runs_expands_each_suite(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path, suite="vmaas")
    runs = source_runs(str(exporter_db), str(trends_db), NOW)
    assert [(r.run_id, r.suite) for r in runs] == [("501", "vmaas")]


def test_run_that_never_reached_tests_is_not_applicable(conn):
    run = source_run(steps_json='[{"name": "install osac"}]')
    assert ran_tests(run) is False
    assert derive_item(conn, run, "test_results").state == "not_applicable"


def test_missing_test_rows_are_pending(conn):
    run = source_run()
    assert derive_item(conn, run, "test_results").state == "pending"


def test_parsed_test_rows_are_complete(conn):
    run = source_run()
    insert_run_fetch(conn, run.run_id, state="parsed")
    insert_test_run(conn, run.run_id)
    assert derive_item(conn, run, "test_results").state == "complete"


def test_sync_coverage_writes_one_row_per_run_and_store(tmp_path):
    conn, exporter_db, trends_db = coverage_stores(tmp_path)
    counts = sync_coverage(conn, str(exporter_db), str(trends_db), NOW)
    assert counts["test_results"] == 1
    assert {i.store for i in items_for(conn, "test_results")} == {"test_results"}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: FAIL on the new names.

- [ ] **Step 3: Implement the registry and derivation**

```python
@dataclass(frozen=True)
class SourceRun:
    repo: str
    run_id: str
    suite: str
    finished_at: str
    trigger: str
    workflow: str
    steps_json: str
    attempt: str = "1"


def source_runs(exporter_db: str, trends_db: str, now: datetime, days: int = 90) -> list[SourceRun]: ...
def ran_tests(run: SourceRun) -> bool: ...
def derive_item(conn: sqlite3.Connection, run: SourceRun, store: str) -> CoverageItem: ...
def sync_coverage(conn: sqlite3.Connection, exporter_db: str, trends_db: str,
                  now: datetime, days: int = 90) -> dict[str, int]: ...
```

`source_runs` reads the 90-day `suite_runs` archive and expands each run to its suites. `suite_runs` is authoritative for days 31-90. It uses `updated_at` as `finished_at` and carries the latest attempt into root-cause derivation. `ran_tests` looks for the `e2e tests` or `integration tests` step in `steps_json`. `sync_coverage` prunes coverage rows older than `CI_OBSERVE_KEEP_DAYS` and preserves retry bookkeeping across re-derivation.

`derive_item` maps:

- `test_results`: `run_fetches.state=parsed` plus stored rows means complete; `no_data` means terminal with its reason; no row means pending; a run that never reached tests means `not_applicable`.
- `spans`: an integration run with no E2E capture means `not_applicable`. An E2E capture missing inside 30 days is pending, then terminal. `span_runs.complete=1` means complete; `too_large` means terminal; other incomplete rows mean pending.
- `logs`: `artifact_logs.state=indexed` means complete; `unavailable` means terminal; `missing` or `rejected` means pending. A run with no artifact is pending inside 30 days and terminal after it.
- `root_causes`: a non-failed run means `not_applicable`. A current `run_root_causes` row means complete; a final `rc_lane_markers` outcome means terminal; a transient marker or no row means pending.
- `pull_requests`: a current `pr_events` row means complete; a direct GitHub mismatch means pending. Open pull requests are not in the closed-PR watermark.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_coverage.py monitoring/tests/coverage_helpers.py monitoring/tests/test_ci_observe_coverage.py
git commit -s -m "NO-ISSUE: derive coverage from the real stores"
```

### Task 3: Independent verifier and proofs

**Files:**
- Create: `monitoring/scripts/ci_observe_coverage_audit.py`
- Create: `monitoring/tests/test_ci_observe_coverage_audit.py`

**Interfaces:**
- Consumes: `CoverageItem`, `ensure_schema`, `watermarks_for` from Task 1; `source_runs` from Task 2.
- Produces: `Proof`, `verify_store`, `verify_run_registry`, `verify_all`.

- [ ] **Step 1: Write the failing tests**

Reuse `coverage_stores`. Add a `watermark(conn, store)` helper that reads `coverage_watermarks`, and an `insert_pending_item(conn)` helper that adds a second `suite_runs` row with no test rows. The fake GitHub client's `list_runs(repo, since, until)` returns the runs it is given.

```python
def test_proof_advances_only_when_every_item_is_resolved(conn, stores):
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    proof = verify_store(conn, "test_results", NOW)
    assert proof.ok is True
    assert watermark(conn, "test_results")["proof_ok"] == 1
    insert_pending_item(conn)
    proof = verify_store(conn, "test_results", NOW)
    assert proof.ok is False
    assert watermark(conn, "test_results")["proof_ok"] == 0


def test_failed_proof_does_not_advance_watermark(conn, stores):
    insert_run_fetch(conn, "501", state="parsed")
    insert_test_run(conn, "501")
    verify_store(conn, "test_results", NOW)
    before = watermark(conn, "test_results")
    insert_pending_item(conn)
    verify_store(conn, "test_results", NOW)
    after = watermark(conn, "test_results")
    assert after["data_complete_through"] == before["data_complete_through"]
    assert after["resolved_complete_through"] == before["resolved_complete_through"]
    assert after["verified_at"] == before["verified_at"]
    assert after["proof_ok"] == 0


def test_registry_proof_finds_a_run_github_has_and_the_store_lacks(conn, fake_github):
    fake_github.runs = [
        {"id": 501, "workflow": "E2E VMaaS Full Install"},
        {"id": 502, "workflow": "E2E VMaaS Full Install"},
    ]
    proof = verify_run_registry(conn, fake_github, NOW)
    assert proof.ok is False
    assert "502" in proof.details["missing_runs"]


def test_failed_registry_proof_marks_watermarks_unverified(conn, stores, fake_github):
    fake_github.runs = [
        {"id": 501, "workflow": "E2E VMaaS Full Install"},
        {"id": 502, "workflow": "E2E VMaaS Full Install"},
    ]
    verify_all(conn, stores.exporter_db, stores.trends_db, fake_github, NOW)
    assert watermark(conn, "test_results")["proof_ok"] == 0


def test_registry_reuses_a_days_cached_ids_on_304(conn, fake_github):
    fake_github.responses = [(200, [{"id": 501, "workflow": "E2E VMaaS Full Install"}])]
    fake_github.responses += [(200, [])] * 89
    first = verify_run_registry(conn, fake_github, NOW)
    fake_github.responses = [(304, None)] * 90
    second = verify_run_registry(conn, fake_github, NOW)
    assert first.ok is True
    assert second.ok is True
    assert second.run_count == 1
    assert fake_github.calls == 180
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_coverage_audit.py -q --no-cov`
Expected: FAIL on the new module.

- [ ] **Step 3: Implement the verifier**

```python
@dataclass(frozen=True)
class Proof:
    store: str
    ok: bool
    data_complete_through: str | None
    resolved_complete_through: str | None
    run_count: int
    pending_count: int
    terminal_count: int
    source_hash: str
    details: dict


def verify_store(conn: sqlite3.Connection, store: str, now: datetime) -> Proof: ...
def verify_run_registry(conn: sqlite3.Connection, github, now: datetime, days: int = 90) -> Proof: ...
def verify_all(conn: sqlite3.Connection, exporter_db: str, trends_db: str,
               github, now: datetime) -> list[Proof]: ...
```

The verifier reads actual store tables with its own SQL. It must not call `derive_item`. It builds its own `CoverageItem` list and calls `watermarks_for`. `verify_run_registry` lists GitHub runs for the full 90-day window every pass, using `coverage_registry_days` and `If-None-Match`; a 304 reuses the cached run ids, and a 304 with no cached row is an error, never an empty day. It compares the result with `suite_runs`. A watermark may approach the present only when that registry proof is current. A proof stores a SHA-256 hash of the sorted item keys, states and reasons.

Task 3 covers the four run stores. Pull requests have a separate population and database, and Task 6 owns their verifier. `verify_all` must not read `pr_events` from `trends.db` or write pull-request proofs or watermarks. Task 7 calls `verify_pull_requests` against `prs.db` after `verify_all`.

A failed proof sets `proof_ok=0` and leaves the last successful watermark values untouched. `verified_at` remains the last successful proof time.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_coverage_audit.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_coverage_audit.py monitoring/tests/test_ci_observe_coverage_audit.py
git commit -s -m "NO-ISSUE: prove coverage before publishing watermarks"
```

### Task 4: Recover test results from every artifact

**Files:**
- Create: `monitoring/scripts/ci_observe_recover.py`
- Modify: `monitoring/scripts/ci_observe_trends.py`
- Create: `monitoring/tests/test_ci_observe_recover.py`
- Modify: `monitoring/tests/test_ci_observe_trends.py`

**Interfaces:**
- Consumes: `source_runs` from Task 2.
- Produces: `ArtifactRef`, `ArtifactClient`, `RecoveryReport`, `recover_test_results`, `store_cases`.

- [ ] **Step 1: Write the failing tests**

Add a `conn` fixture from `coverage_stores(tmp_path)[0]`. Add a `fake_artifacts` fixture with `refs`, `zips`, `run_artifacts`, `private_artifacts` and `download`. Build zips with `coverage_helpers.zip_with_junit`, which writes one passing test case. A `fake_fetcher` returns `(None, "no expected artifact")` so recovery reaches the inventory path.

```python
def test_unexpected_artifact_name_is_recovered(tmp_path, fake_artifacts, fake_fetcher):
    fake_artifacts.refs = [artifact("custom-junit.zip", run_id=501)]
    fake_artifacts.zips["custom-junit.zip"] = zip_with_junit()
    report = recover_test_results(conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher)
    assert report.recovered == 1
    assert test_runs_for(conn, 501)


def test_private_repo_artifact_is_recovered(tmp_path, fake_artifacts, fake_fetcher):
    fake_artifacts.refs = [artifact("osac-logs-full-install-501", run_id=501, source="private")]
    report = recover_test_results(conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher)
    assert report.recovered == 1


def test_missing_artifact_is_terminal_with_reason(conn, fake_artifacts, fake_fetcher):
    report = recover_test_results(conn, [run(501)], fake_artifacts, NOW, fetcher=fake_fetcher)
    assert report.terminal == 1
    assert "no artifact" in report.details["501"]


def test_store_cases_keeps_other_runs_rows(conn):
    store_cases(conn, run(501), cases=[case("a")], now=NOW)
    store_cases(conn, run(502), cases=[case("b")], now=NOW)
    assert {r["run_id"] for r in test_runs(conn)} == {501, 502}
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_trends.py -q --no-cov`
Expected: FAIL on the new names.

- [ ] **Step 3: Implement artifact inventory and recovery**

```python
@dataclass(frozen=True)
class ArtifactRef:
    repo: str
    run_id: str
    artifact_id: int
    name: str
    expired: bool
    size_in_bytes: int
    archive_download_url: str
    source: str  # run or private


@dataclass(frozen=True)
class RecoveryReport:
    store: str
    attempted: int
    recovered: int
    terminal: int
    pending: int
    details: dict


class ArtifactClient:
    def __init__(self, token=None, org=ORG, reserve=None): ...
    def run_artifacts(self, repo: str, run_id: str) -> list[ArtifactRef]: ...
    def private_artifacts(self) -> list[ArtifactRef]: ...
    def download(self, ref: ArtifactRef) -> bytes | None: ...


def recover_test_results(conn: sqlite3.Connection, runs: list[dict], client,
                         now: datetime, dry_run: bool = False, fetcher=None) -> RecoveryReport: ...
```

`recover_test_results` first calls `fetcher or ArtifactFetcher()`, which checks today's expected names in both places. Tests inject a fake fetcher. Only runs still missing use the exhaustive inventory. `ArtifactClient.private_artifacts` paginates the whole `osac-ci-artifacts` artifact listing and caches it for the pass. Recovery matches the run id in every artifact name, downloads every candidate zip, and extracts all JUnit files.

`store_cases` in `ci_observe_trends.py`:

```python
def store_cases(conn: sqlite3.Connection, run: dict, cases: list[dict], now: datetime) -> None: ...
```

It writes `run_fetches` and rebuilds only the affected day, preserving other runs' rows through `load_stored_cases` and `write_day`.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_trends.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_recover.py monitoring/scripts/ci_observe_trends.py monitoring/tests/test_ci_observe_recover.py monitoring/tests/test_ci_observe_trends.py
git commit -s -m "NO-ISSUE: recover test results from every artifact"
```

### Task 5: Recover spans, logs and root causes

**Files:**
- Modify: `monitoring/scripts/ci_observe_recover.py`
- Modify: `monitoring/scripts/ci_observe_logs.py`
- Modify: `monitoring/scripts/ci_observe_coverage.py`
- Modify: `monitoring/tests/test_ci_observe_recover.py`
- Modify: `monitoring/tests/test_ci_observe_logs.py`
- Modify: `monitoring/tests/test_ci_observe_coverage.py`

**Interfaces:**
- Consumes: `RecoveryReport` from Task 4.
- Produces: `recover_spans`, `recover_logs`, `recover_root_causes`, `request_with_retries`.

- [ ] **Step 1: Write the failing tests**

Add a `fake_tempo` fixture in `test_ci_observe_recover.py` whose trace read raises the configured error. Put the lane-freshness test in `test_ci_observe_logs.py`, where the `world` fixture lives.

```python
def test_span_recovery_marks_too_large_terminal(conn, fake_tempo):
    fake_tempo.error = "too_large"
    report = recover_spans(conn, [capture()], fake_tempo, NOW)
    assert report.terminal == 1


def test_log_recovery_marks_unavailable_terminal(conn, fake_artifacts):
    fake_artifacts.refs = []
    old = run(501, finished_at=NOW - timedelta(hours=logs.MISSING_RETRY_HOURS + 1))
    report = recover_logs(conn, [old], fake_artifacts, NOW)
    assert report.terminal == 1


def test_young_log_gap_stays_pending(conn, fake_artifacts):
    fake_artifacts.refs = []
    report = recover_logs(conn, [run(501)], fake_artifacts, NOW)
    assert report.pending == 1
    assert report.terminal == 0


def test_job_listing_retries_a_transient_502(monkeypatch):
    answers = [response(502), response(502), response(200, jobs_payload())]
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: answers.pop(0))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    jobs, complete = logs.list_suite_jobs(run(), {})
    assert complete is True


def test_job_listing_gives_up_after_the_retries(monkeypatch):
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: response(502))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    with pytest.raises(logs.GitHubRefused):
        logs.list_suite_jobs(run(), {})


def test_lane_refusal_does_not_stamp_root_causes_fresh(world, monkeypatch):
    monkeypatch.setattr(logs.requests, "get", lambda *a, **k: response(502))
    monkeypatch.setattr(logs.time, "sleep", lambda seconds: None)
    world.run(1, "501", "failure")
    assert logs.main(["--days", "30"]) == 1
    assert "root_causes" not in world.passes()
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_logs.py -q --no-cov`
Expected: FAIL on the new names and retry behavior.

- [ ] **Step 3: Implement recovery and transient retries**

```python
def recover_spans(conn: sqlite3.Connection, captures: list, tempo, now: datetime,
                  dry_run: bool = False, exporter_db: str | None = None) -> RecoveryReport: ...
def recover_logs(conn: sqlite3.Connection, runs: list[dict], artifacts, now: datetime,
                 dry_run: bool = False) -> RecoveryReport: ...
def recover_root_causes(conn: sqlite3.Connection, runs: list[dict], jobs, now: datetime,
                        dry_run: bool = False) -> RecoveryReport: ...
def request_with_retries(method, url: str, **kwargs):
    # Retries 429 and 5xx with Retry-After or exponential backoff.
    ...
```

`recover_spans`, `recover_logs` and `recover_root_causes` use only their injected clients, so the tests never touch the network. `recover_spans` accepts ledger `CoverageItem` rows and resolves their capture id, trace id and attempt from the exporter's `captures` table through `exporter_db`; Task 7 passes it. A span row is complete only when the parser state is `ok`, never merely because `complete=1`. `recover_logs` skips unfinished runs and keeps a missing bundle pending until `MISSING_RETRY_HOURS`, then records it terminal. `list_suite_jobs` and `fetch_job_log` use `request_with_retries`, which stops at the configured reserve. A 404 or 410 for a job log is terminal for that run. A 403, 429 or 5xx after the retries leaves it pending.

`ci_observe_logs.main` records the `logs` pass for bundle work, but records `root_causes` only when the job-log lane was not refused. A refused lane leaves root-cause freshness old, so the existing stale alert can fire.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_logs.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_recover.py monitoring/scripts/ci_observe_logs.py monitoring/tests/test_ci_observe_recover.py monitoring/tests/test_ci_observe_logs.py
git commit -s -m "NO-ISSUE: recover span, log and root-cause gaps"
```

### Task 6: Recover pull requests and verify counts

**Files:**
- Modify: `monitoring/scripts/ci_observe_recover.py`
- Modify: `monitoring/scripts/ci_observe_coverage_audit.py`
- Modify: `monitoring/tests/test_ci_observe_recover.py`
- Modify: `monitoring/tests/test_ci_observe_coverage_audit.py`

**Interfaces:**
- Consumes: `RecoveryReport` from Task 4 and `Proof` from Task 3.
- Produces: `recover_pull_requests`, `verify_pull_requests`.

- [ ] **Step 1: Write the failing tests**

Add a `fake_prs` that records `backfill` calls. Extend the fake GitHub client with `list_closed_pulls` and `direct_pull`. A `store_prs(conn, numbers)` helper inserts the corresponding `pr_events` rows.

```python
def test_full_pr_recovery_uses_the_whole_window(conn, fake_prs):
    report = recover_pull_requests(conn, fake_prs, days=90, now=NOW)
    assert fake_prs.calls == [("backfill", 90, "full")]


def test_search_omission_does_not_make_the_store_incomplete(conn, fake_github):
    fake_github.search_numbers = {1, 2}
    fake_github.pulls = {1: merged(1), 2: merged(2), 3: merged(3)}
    store_prs(conn, [1, 2, 3])
    proof = verify_pull_requests(conn, fake_github, NOW)
    assert proof.ok is True
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_coverage_audit.py -q --no-cov`
Expected: FAIL on the new names.

- [ ] **Step 3: Implement pull request recovery and verification**

```python
def recover_pull_requests(conn: sqlite3.Connection, prs, days: int, now: datetime,
                          dry_run: bool = False) -> RecoveryReport: ...
def verify_pull_requests(conn: sqlite3.Connection, github, now: datetime,
                        trends_conn: sqlite3.Connection | None = None) -> Proof: ...
```

`recover_pull_requests` calls `CIObservePRs.backfill(days=days, mode="full")`. `verify_pull_requests` receives a `prs.db` connection, lists closed pull requests through the pulls API, filters `merged_at` to the window, and direct-reads any store number missing from that list. It never uses GitHub's search count as the population. It builds the pull-request items from `prs.db`, and writes the proof and separate watermark to `trends_conn` when one is supplied; without it, it returns the proof without writing. Task 7 passes the trends connection.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_recover.py test_ci_observe_coverage_audit.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_recover.py monitoring/scripts/ci_observe_coverage_audit.py monitoring/tests/test_ci_observe_recover.py monitoring/tests/test_ci_observe_coverage_audit.py
git commit -s -m "NO-ISSUE: recover and verify pull request coverage"
```

### Task 7: Reconciler, recovery CLI and timers

**Files:**
- Modify: `monitoring/scripts/ci_observe_coverage.py`
- Modify: `monitoring/scripts/ci_observe_recover.py`
- Modify: `monitoring/scripts/ci_observe_prs.py`
- Create: `monitoring/systemd/ci-observe-coverage.service`
- Create: `monitoring/systemd/ci-observe-coverage.timer`
- Create: `monitoring/systemd/ci-observe-coverage-audit.service`
- Create: `monitoring/systemd/ci-observe-coverage-audit.timer`
- Create: `monitoring/systemd/ci-observe-recover.service`
- Create: `monitoring/systemd/ci-observe-recover.timer`
- Modify: `monitoring/tests/test_ci_observe_coverage.py`
- Modify: `monitoring/tests/test_ci_observe_prs.py`

**Interfaces:**
- Consumes: `sync_coverage` from Task 2, recovery functions from Tasks 4-6, `verify_all` from Task 3.
- Produces: `RecoveryContext`, `RECOVERERS`, `reconcile`, `main` in both CLIs.

`RecoveryContext` holds `conn`, `exporter_db`, `trends_db`, `prs_db`, `artifact_client`, `tempo`, `jobs`, `prs`, `github`, and `budget`. Each `RECOVERERS` value is an adapter with signature `(ctx, items, now, dry_run) -> RecoveryReport`, so the reconciler calls every store the same way.

- [ ] **Step 1: Write the failing tests**

Reuse `coverage_stores` and expose its paths as a `stores` fixture with `exporter_db`, `trends_db` and `prs_db`. A `context` fixture builds a `RecoveryContext` with fake clients. `report()` builds a `RecoveryReport`; `dump(conn)` serializes the coverage tables.

```python
def test_reconcile_retries_pending_work_and_verifies(conn, stores, context, monkeypatch):
    calls = []
    monkeypatch.setitem(RECOVERERS, "test_results", lambda *a, **k: calls.append("test_results") or report())
    result = reconcile(conn, stores.exporter_db, stores.trends_db, stores.prs_db, NOW,
                       context=context, stores=("test_results",), dry_run=False)
    assert calls == ["test_results"]
    assert result["verified"] is True


def test_rate_limit_leaves_pending_with_backoff(conn, stores, context, monkeypatch):
    def limited(*a, **k):
        raise GitHubRateLimited("spent")
    monkeypatch.setitem(RECOVERERS, "test_results", limited)
    result = reconcile(conn, stores.exporter_db, stores.trends_db, stores.prs_db, NOW,
                       context=context, stores=("test_results",), dry_run=False)
    item = items_for(conn, "test_results", "pending")[0]
    assert item.attempts == 1
    assert item.next_retry_at > iso(NOW)
    assert result["pending"] == 1


def test_dry_run_writes_nothing(conn, stores, context):
    before = dump(conn)
    reconcile(conn, stores.exporter_db, stores.trends_db, stores.prs_db, NOW,
              context=context, dry_run=True)
    assert dump(conn) == before
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: FAIL on `reconcile` and the CLIs.

- [ ] **Step 3: Implement the CLIs and units**

```python
@dataclass(frozen=True)
class RecoveryContext:
    conn: sqlite3.Connection
    exporter_db: str
    trends_db: str
    prs_db: str
    artifact_client: object
    tempo: object
    jobs: object
    prs: object
    github: object
    budget: object


RECOVERERS = {
    "test_results": lambda ctx, items, now, dry_run: recover_test_results(
        ctx.conn, items, ctx.artifact_client, now, dry_run),
    "spans": lambda ctx, items, now, dry_run: recover_spans(
        ctx.conn, items, ctx.tempo, now, dry_run, ctx.exporter_db),
    "logs": lambda ctx, items, now, dry_run: recover_logs(
        ctx.conn, items, ctx.artifact_client, now, dry_run),
    "root_causes": lambda ctx, items, now, dry_run: recover_root_causes(
        ctx.conn, items, ctx.jobs, now, dry_run),
    "pull_requests": lambda ctx, items, now, dry_run: recover_pull_requests(
        ctx.conn, ctx.prs, 90, now, dry_run),
}


def reconcile(conn: sqlite3.Connection, exporter_db: str, trends_db: str, prs_db: str,
              now: datetime, context: RecoveryContext | None = None,
              stores: tuple[str, ...] = STORES, dry_run: bool = False,
              time_budget_s: int = 600) -> dict: ...
```

`ci_observe_coverage.py --apply` runs `reconcile`, then `verify_all` for the run stores and `verify_pull_requests` against `prs.db` with the trends connection for its proof and watermark. `--dry-run` writes nothing. `ci_observe_recover.py --store all --days 90 --apply` runs recovery for every store. `--dry-run` reports what it would do. Every recovery lane, including the expected-name test-result fetcher and the pull-request backfill, stops at the configured coverage reserve.

Timers:

- Coverage reconciler: every 15 minutes.
- Coverage verifier: every 15 minutes, offset by 5 minutes.
- Full recovery: daily at 02:15 UTC.

- [ ] **Step 4: Run the tests and verify the units**

Run: `.venv/bin/pytest test_ci_observe_coverage.py -q --no-cov`
Expected: PASS.

Run: `systemd-analyze verify monitoring/systemd/ci-observe-coverage.service monitoring/systemd/ci-observe-coverage.timer monitoring/systemd/ci-observe-coverage-audit.service monitoring/systemd/ci-observe-coverage-audit.timer monitoring/systemd/ci-observe-recover.service monitoring/systemd/ci-observe-recover.timer`
Expected: no output and exit 0.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_coverage.py monitoring/scripts/ci_observe_recover.py monitoring/systemd/ci-observe-coverage* monitoring/systemd/ci-observe-recover* monitoring/tests/test_ci_observe_coverage.py
git commit -s -m "NO-ISSUE: run coverage reconciliation and recovery on timers"
```

### Task 8: Expose watermarks in MCP and Grafana

**Files:**
- Modify: `monitoring/scripts/ci_observe_coverage.py`
- Modify: `monitoring/scripts/ci_observe_insights.py`
- Modify: `monitoring/scripts/workflow-exporter.py`
- Modify: `monitoring/scripts/ci_observe_mcp.py`
- Modify: `monitoring/config/grafana/dashboards/ci-observe-home.json`
- Modify: `monitoring/tests/test_ci_observe_coverage.py`
- Modify: `monitoring/tests/test_ci_observe_insights.py`
- Modify: `monitoring/tests/test_ci_observe_mcp.py`
- Modify: `monitoring/tests/test_ci_observe_dashboard.py`

**Interfaces:**
- Consumes: `compute_watermarks` from Task 1 and `verify_all` from Task 3.
- Produces: `status_document`, `GET /api/ci-observe/coverage`, MCP `coverage_status`, `about.coverage`.

- [ ] **Step 1: Write the failing tests**

Use the existing `stores` fixture in `test_ci_observe_insights.py` for the two insight tests, and the `config` plus `web` fixtures in `test_ci_observe_mcp.py` for the MCP test. A `coverage_document()` helper returns the API document those tests serve.

```python
def test_status_document_has_both_watermarks(conn):
    doc = status_document(conn, NOW)
    assert doc["stores"]["test_results"]["data_complete_through"]
    assert "resolved_complete_through" in doc["stores"]["test_results"]
    assert doc["overall"]["proof_ok"] in (0, 1)


def test_insight_about_carries_coverage(stores):
    doc = stores.api().get_json("health", {"days": ["1"], "suite": ["all"], "trigger": ["all"], "repo": ["all"]})
    assert "coverage" in doc["about"][0]


def test_coverage_status_tool_answers_rows(config, web):
    web.add("http://exporter/api/ci-observe/coverage", coverage_document())
    answer = call_tool(config, "coverage_status", {})
    assert answer["rows"]
    assert answer["about"]["data_complete_through"]


def test_freshness_includes_the_root_cause_lane(stores):
    doc = stores.api().get_json("health", {"days": ["1"], "suite": ["all"], "trigger": ["all"], "repo": ["all"]})
    assert "Root causes" in doc["about"][0]["sources"]
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_ci_observe_coverage.py test_ci_observe_insights.py test_ci_observe_mcp.py test_ci_observe_dashboard.py -q --no-cov`
Expected: FAIL on the new endpoint, tool and panel.

- [ ] **Step 3: Implement the API, MCP tool and dashboard row**

```python
def status_document(conn: sqlite3.Connection, now: datetime) -> dict: ...
```

The document has `stores`, `overall`, `pending`, `terminal` and `generated_at`. Each store row has `data_complete_through`, `resolved_complete_through`, `verified_at`, `proof_ok`, `pending_count`, `terminal_count` and `oldest_pending`. The overall watermark is the minimum of `test_results`, `spans`, `logs` and `root_causes`. Pull requests have a separate overall row.

`workflow-exporter.py` serves `GET /api/ci-observe/coverage`. `ci_observe_insights.get_json` adds `about[0].coverage` from the same document. Its freshness list also includes the separate `root_causes` pass written in Task 5. `ci_observe_mcp.py` adds `coverage_status` with no required arguments and returns one row per store.

The Overview dashboard gets a Coverage row with both watermarks, proof age, pending and terminal counts, and links to the affected runs.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_ci_observe_coverage.py test_ci_observe_insights.py test_ci_observe_mcp.py test_ci_observe_dashboard.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/ci_observe_coverage.py monitoring/scripts/ci_observe_insights.py monitoring/scripts/workflow-exporter.py monitoring/scripts/ci_observe_mcp.py monitoring/config/grafana/dashboards/ci-observe-home.json monitoring/tests/test_ci_observe_coverage.py monitoring/tests/test_ci_observe_insights.py monitoring/tests/test_ci_observe_mcp.py monitoring/tests/test_ci_observe_dashboard.py
git commit -s -m "NO-ISSUE: show verified coverage watermarks"
```

### Task 9: Make deploys and alerts reliable

**Files:**
- Modify: `monitoring/scripts/monitoring-setup.sh`
- Modify: `monitoring/quadlet/workflow-exporter.container`
- Modify: `monitoring/scripts/workflow-exporter.py`
- Modify: `monitoring/config/alert-rules.yml`
- Modify: `monitoring/tests/test_monitoring_setup.py`
- Modify: `monitoring/tests/test_alert_rules.py`
- Modify: `monitoring/tests/test_exporter_queries.py`

**Interfaces:**
- Consumes: coverage units from Task 7.
- Produces: post-deploy catch-up, required Slack configuration, writable Alertmanager storage, coverage alerts.

- [ ] **Step 1: Write the failing tests**

```python
def test_missing_slack_webhook_fails_the_update(tmp_path, monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    result = run_update_central(tmp_path)
    assert result.returncode != 0
    assert "SLACK_WEBHOOK_URL" in result.stderr


def test_alertmanager_data_is_writable_by_the_container_user(tmp_path):
    if not podman_available():
        pytest.skip("podman is not available")
    prepare_alertmanager_dir(tmp_path)
    assert owner(tmp_path / "alertmanager") == 65534


def test_coverage_alerts_exist():
    assert "CiObserveCoveragePending" in rules()
    assert "CiObserveCoverageProofStale" in rules()
```

- [ ] **Step 2: Run the tests and confirm they fail**

Run: `.venv/bin/pytest test_monitoring_setup.py test_alert_rules.py -q --no-cov`
Expected: FAIL on the new behavior.

- [ ] **Step 3: Implement deploy and alert changes**

- [x] Copy the three new scripts to `${MONITORING_HOME}/scripts/` (done in Task 8).
- [x] Add read-only bind mounts for them in `workflow-exporter.container` (done in Task 8).
- Stop `ci-observe-trends.service`, `ci-observe-logs.service`, `ci-observe-spans.service`, `ci-observe-prs.service` and `ci-observe-prs-catchup.service` before restarting `workflow-exporter.service`.
- Start `ci-observe-coverage.service` after the restart.
- Install and enable the three new timers.
- Exit non-zero when `SLACK_WEBHOOK_URL` is empty during `--update-central`.
- Run `podman unshare chown -R 65534:65534` on the Alertmanager data directory before starting it.
- Export coverage gauges from the coverage tables for the alerts: pending count and oldest pending time per store, proof_ok and verified_at per store, and the two watermark timestamps. A retraction is a watermark moving backwards.
- Add `CiObserveCoveragePending`, `CiObserveCoverageProofStale` and `CiObserveCoverageRetracted` alerts.

- [ ] **Step 4: Run the tests and confirm they pass**

Run: `.venv/bin/pytest test_monitoring_setup.py test_alert_rules.py -q --no-cov`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/scripts/monitoring-setup.sh monitoring/quadlet/workflow-exporter.container monitoring/config/alert-rules.yml monitoring/tests/test_monitoring_setup.py monitoring/tests/test_alert_rules.py
git commit -s -m "NO-ISSUE: make deploys and coverage alerts reliable"
```

### Task 10: Run live recovery and prove the watermarks

**Files:**
- Create: `docs/superpowers/reports/2027-01-01-ci-observe-recovery.md`

This task runs on `osac-ci-1` after Tasks 1-9 are merged and deployed.

- [ ] **Step 1: Record the before state**

Run the coverage status endpoint and save per-store counts, pending counts, terminal counts and watermarks in the report.

- [ ] **Step 2: Run recovery**

```bash
ssh monitoring@osac-ci-1 'podman exec workflow-exporter python3 /app/ci_observe_recover.py --store all --days 90 --apply'
```

Expected: a JSON report with attempted, recovered, terminal and pending counts for every store.

- [ ] **Step 3: Run the verifier**

```bash
ssh monitoring@osac-ci-1 'podman exec workflow-exporter python3 /app/ci_observe_coverage_audit.py --days 90'
```

Expected: one proof per store. Every proof must be `ok=1` before the report calls coverage complete.

- [ ] **Step 4: Check the live watermarks**

Read `GET /api/ci-observe/coverage` and the MCP `coverage_status` tool. Confirm that every pending item is listed with a reason and a next retry time. Confirm that terminal items name the missing source.

- [ ] **Step 5: Write the report**

Record the actual before and after counts, proof rows, remaining terminal reasons and any watermark retractions. Do not write that coverage is complete unless every proof passed.

- [ ] **Step 6: Commit**

```bash
git add docs/superpowers/reports/2027-01-01-ci-observe-recovery.md
git commit -s -m "NO-ISSUE: record the coverage recovery evidence"
```

### Task 11: Document the contract

**Files:**
- Modify: `monitoring/ci-observe/model.md`
- Modify: `monitoring/ci-observe/observability.md`
- Modify: `monitoring/ci-observe.md`
- Modify: `/home/ovishlit/.dotfiles/.agents/skills/ci-observe-mcp/SKILL.md`

- [ ] **Step 1: Update the data limits**

Document the two watermarks, terminal states, recovery sources and the 15-minute reconciler.

- [ ] **Step 2: Remove the closed gaps**

Remove "No capture coverage target" and "No telemetry pipeline health" from the known-gaps list only after the live proofs pass.

- [ ] **Step 3: Update the skill**

Add `coverage_status`, the watermark meanings, the recovery command and the rule that an unverified watermark is not a fresh timestamp. Bump the skill version.

- [ ] **Step 4: Review the docs**

Run: `pre-commit run --files monitoring/ci-observe/model.md monitoring/ci-observe/observability.md monitoring/ci-observe.md`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add monitoring/ci-observe/model.md monitoring/ci-observe/observability.md monitoring/ci-observe.md
git commit -s -m "NO-ISSUE: document the coverage contract"
```

## Final review fix wave

The whole-branch review found cross-task defects. These rulings supersede earlier interface text where they differ:

- The independent verifier uses the same span rule as the ledger: only `state == "ok"` is complete, and a non-`ok` row becomes terminal after Tempo retention.
- Test-result completeness is per run and suite, not per run. A multi-suite run is complete only when every expected suite has rows.
- Fresh registry rows are completed runs only. Empty or unknown steps stay in scope and pending, not `not_applicable`.
- Recovery functions accept an optional `exporter_db`. When `suite_runs` has no row, `_as_run` reads the exporter `jobs` row for the run, suite and attempt, so fresh runs keep workflow, SHA, day, outcome and failed step.
- The daily full recovery includes terminal items still inside source retention, so a late source can reopen them. The 15-minute reconciler still retries pending items only.
- `verify_pull_requests` writes its items to the trends ledger, so PR pending and terminal counts and the reconciler's PR lane see them.
- Recovery functions accept an optional per-item deadline. The reconciler passes its work deadline and records the remaining backlog.
- Every recovery lane checks the configured reserve before each HTTP request, not only after a response or between units of work.
- A root-cause lane that stops early for budget or rate limits does not record a fresh `root_causes` pass. Recovery honors the existing lane-marker backoff.