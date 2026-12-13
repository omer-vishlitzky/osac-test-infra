"""The alert episode record (ci_observe_alerts.py) and its read side
(/api/ci-observe/alerts-history of workflow-exporter.py).

Why the record exists, pinned by the tests: during the December 9-12 CI
storm DiskAlmostFull fired three times on the monitoring host for 10-20
minute windows, and a later investigation querying Prometheus's ALERTS with
a one-hour step concluded "no alerts fired" -- a sampling artifact, because
Prometheus only answers what fires now. So the recorder must write what it
sees on its own minute cadence (nothing else), a failed poll must never
look like a quiet minute, and an answer must distinguish "no episodes in
this window" from "the recorder has never run".

The live shapes are verified against the central Prometheus on osac-ci-1
(2026-12-12): /api/v1/alerts answers {"status": "success", "data":
{"alerts": [{"labels": {...}, "annotations": {...}, "state": "firing",
"activeAt": "...-nanoseconds", "value": "..."}]}} and today's one active
alert (QueuedRunWaitingTooLong) carries the labels alertname, instance,
job, org and severity.
"""

from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
import threading
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
NOW = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)


def _load(name, filename):
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


alerts = _load("ci_observe_alerts", "ci_observe_alerts.py")
phases = _load("ci_observe_phases", "ci_observe_phases.py")


def iso(moment):
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def alert_payload(*entries):
    return {
        "status": "success",
        "data": {"alerts": [
            {"labels": labels, "annotations": {}, "state": state,
             "activeAt": active_at, "value": "1"}
            for labels, state, active_at in entries
        ]},
    }


DISK_ALERT = (
    {
        "__name__": "node_filesystem_avail_bytes", "alertname": "DiskAlmostFull",
        "device": "/dev/nvme0n1p1", "fstype": "xfs", "instance": "osac-1",
        "job": "node-exporter-remote", "mountpoint": "/", "role": "agent", "severity": "critical",
    },
    "firing",
    "2026-12-11T10:07:33.002292554Z",
)


class FakeAnswer:
    def __init__(self, status, document, text=""):
        self.status_code = status
        self.ok = 200 <= status < 300
        self._document = document
        self.text = text if text else (json.dumps(document) if isinstance(document, (dict, list)) else str(document))

    def json(self):
        if not isinstance(self._document, (dict, list)):
            raise ValueError("not json")
        return self._document


@pytest.fixture
def prom(monkeypatch):
    """A fake Prometheus for the recorder: routes keyed by URL, every call
    remembered. A route that serves raw text (document=False) answers a 200
    that is not JSON; a route with a non-2xx status answers that."""
    routes: dict[str, tuple[int, object]] = {}
    calls: list[str] = []
    outer = SimpleNamespace(routes=routes, calls=calls)

    def get(url, **kwargs):
        calls.append(url)
        route = routes.get(url)
        if route is None:
            return FakeAnswer(404, {"status": "error", "error": f"no canned answer for {url}"})
        return FakeAnswer(*route)

    monkeypatch.setattr(alerts.requests, "get", get)
    return outer


def poll(trends_db, prom, entries, now=NOW, url="http://prometheus"):
    """One recorder poll over the fake Prometheus. `entries` may be a list
    of (labels, state, activeAt) or a raw (status, document) answer."""
    target = f"{url}/api/v1/alerts"
    prom.routes[target] = (200, alert_payload(*entries)) if isinstance(entries, list) else entries
    return alerts.main(["--prometheus-url", url, "--trends-db", str(trends_db)], now=now)


def rows(trends_db):
    conn = sqlite3.connect(trends_db)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(
            "SELECT fingerprint, alertname, labels_json, state, active_since, seen_until"
            " FROM alerts_history ORDER BY active_since, fingerprint")]
    finally:
        conn.close()


# -- the recorder ----------------------------------------------------------------------


def test_the_first_poll_records_one_episode_per_alert(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    assert poll(trends_db, prom, [DISK_ALERT]) == 0
    recorded = rows(trends_db)
    assert len(recorded) == 1
    row = recorded[0]
    # The labels that identify what fired stay; the scrape's plumbing
    # (__name__, device, fstype) does not. activeAt is truncated to seconds.
    assert json.loads(row["labels_json"]) == {
        "alertname": "DiskAlmostFull", "instance": "osac-1", "job": "node-exporter-remote",
        "mountpoint": "/", "role": "agent", "severity": "critical"}
    assert row["fingerprint"] == ("DiskAlmostFull|alertname=DiskAlmostFull,instance=osac-1,"
                                  "job=node-exporter-remote,mountpoint=/,role=agent,severity=critical")
    assert (row["alertname"], row["state"], row["active_since"], row["seen_until"]) == \
        ("DiskAlmostFull", "firing", "2026-12-11T10:07:33Z", iso(NOW))


def test_a_series_noise_labels_is_dropped_and_one_without_a_name_is_skipped(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    offline = (
        {"alertname": "GitHubRunnerOffline", "busy": "false", "id": "401", "instance": "central",
         "job": "org-runner-exporter", "labels": "osac-ci", "name": "osac-2-runner-01",
         "os": "Linux", "severity": "critical", "status": "offline"},
        "firing",
        "2026-12-10T09:00:00Z",
    )
    nameless = ({"instance": "central", "job": "workflow-exporter"}, "firing", "2026-12-10T09:00:00Z")
    assert poll(trends_db, prom, [offline, nameless]) == 0
    recorded = rows(trends_db)
    assert len(recorded) == 1
    # busy, id, labels, os and status are per-series noise the exporter's
    # own runner rows also keep out of their identity: dropped here too.
    assert json.loads(recorded[0]["labels_json"]) == {
        "alertname": "GitHubRunnerOffline", "instance": "central", "job": "org-runner-exporter",
        "name": "osac-2-runner-01", "severity": "critical"}


def test_a_later_poll_refreshes_until_and_state_instead_of_opening_a_row(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    later = NOW + timedelta(minutes=1)
    poll(trends_db, prom, [DISK_ALERT])
    pending = (dict(DISK_ALERT[0]), "pending", DISK_ALERT[2])
    assert poll(trends_db, prom, [pending], now=later) == 0
    recorded = rows(trends_db)
    assert len(recorded) == 1
    # One episode, one row: the same activeAt keeps the episode, whatever
    # state it moved through; the row holds the state last observed.
    assert (recorded[0]["seen_until"], recorded[0]["state"]) == (iso(later), "pending")


def test_an_alert_a_poll_stops_seeing_stays_closed_not_deleted(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    middle = NOW + timedelta(minutes=1)
    after = NOW + timedelta(minutes=2)
    poll(trends_db, prom, [DISK_ALERT])
    poll(trends_db, prom, [], now=middle)
    poll(trends_db, prom, [], now=after)
    recorded = rows(trends_db)
    # seen_until stays at the last poll that saw it: "alive as of", never a
    # resolve instant no poll observed, and never rewritten by later polls.
    assert (recorded[0]["seen_until"], recorded[0]["active_since"]) == (iso(NOW), "2026-12-11T10:07:33Z")


def test_a_refiring_with_a_new_active_at_opens_a_new_episode(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    poll(trends_db, prom, [DISK_ALERT])
    poll(trends_db, prom, [])
    refired = (DISK_ALERT[0], "firing", "2026-12-11T18:44:00.5Z")
    poll(trends_db, prom, [refired], now=NOW + timedelta(minutes=2))
    recorded = rows(trends_db)
    assert [row["active_since"] for row in recorded] == ["2026-12-11T10:07:33Z", "2026-12-11T18:44:00Z"]


def test_an_alert_without_active_at_is_anchored_at_the_poll(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    entry = (dict(DISK_ALERT[0]), "firing", "")
    assert poll(trends_db, prom, [entry]) == 0
    recorded = rows(trends_db)
    assert recorded[0]["active_since"] == iso(NOW)


def test_a_successful_poll_records_a_pass_even_with_no_alerts(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    assert poll(trends_db, prom, []) == 0
    conn = sqlite3.connect(trends_db)
    try:
        passes = {row[0]: row[1] for row in conn.execute("SELECT job, finished_at FROM rollup_passes")}
    finally:
        conn.close()
    # The pass is how the read side tells "no alerts" from "not recording":
    # a quiet poll must count.
    assert passes["alerts"] == iso(NOW)


def test_prune_matches_the_ninety_day_retention(tmp_path, prom):
    trends_db = tmp_path / "trends.db"
    stale = iso(NOW - timedelta(days=91))
    fresh = iso(NOW - timedelta(days=5))
    seed_episode(str(trends_db), "Old", {"alertname": "Old"}, "firing", stale, stale,
                 fingerprint="Old|alertname=Old")
    seed_episode(str(trends_db), "New", {"alertname": "New"}, "firing", fresh, fresh,
                 fingerprint="New|alertname=New")
    assert poll(trends_db, prom, []) == 0
    # seen_until is the episode's end: an episode alive within the 90 days
    # stays whole, one not seen for 90 days goes.
    assert [(row["alertname"], row["seen_until"]) for row in rows(trends_db)] == [("New", fresh)]


@pytest.mark.parametrize(("answer", "reason"), [
    ((500, {"status": "error", "error": "boom"}), "HTTP 500"),
    ((200, "just text, not JSON"), "the answer is not JSON"),
    ((200, {"data": {"alerts": []}}), "the answer is not a successful alerts document"),
    ((200, {"status": "success", "data": {"alerts": "no"}}), "the answer is not a successful alerts document"),
])
def test_a_prometheus_that_cannot_be_read_writes_nothing_and_fails(tmp_path, prom, answer, reason):
    trends_db = tmp_path / "trends.db"
    prom.routes["http://prometheus/api/v1/alerts"] = answer
    code = alerts.main(["--prometheus-url", "http://prometheus", "--trends-db", str(trends_db)], now=NOW)
    # Nothing is written and no pass is recorded: a failed poll must never
    # read as a minute without alerts, and the process says it failed.
    assert code == 1
    assert not trends_db.exists()


def test_a_refused_prometheus_connection_writes_nothing_and_fails(tmp_path):
    code = alerts.main(["--prometheus-url", "http://127.0.0.1:1", "--trends-db",
                        str(tmp_path / "trends.db")], now=NOW)
    assert code == 1
    assert not (tmp_path / "trends.db").exists()


def test_concurrent_polls_write_one_episode(tmp_path, prom):
    """SQLite serializes the writers and every write keys on the
    (fingerprint, active_since) pair, so two overlapped passes leave one
    episode, not two."""
    trends_db = tmp_path / "trends.db"
    prom.routes["http://prometheus/api/v1/alerts"] = (200, alert_payload(DISK_ALERT))
    conn = alerts.open_db(str(trends_db))
    conn.close()
    outcomes = []

    def poller():
        outcomes.append(alerts.main(["--prometheus-url", "http://prometheus", "--trends-db",
                                      str(trends_db)], now=NOW))

    threads = [threading.Thread(target=poller) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert outcomes == [0, 0, 0, 0]
    assert len(rows(trends_db)) == 1


def test_a_migration_in_flight_cannot_kill_a_concurrent_pass(tmp_path):
    """A store older than the pending column, opened by two overlapped
    passes, holds the whole story of the flake that failed the merge-queue
    run of #959 (run 49021735772): record_pass checked the schema and then
    ran its ALTER TABLE as two loose statements, so the second opener of
    test_concurrent_polls_write_one_episode's four read the old schema,
    waited for the first's write lock, and died on "duplicate column name:
    pending" -- its whole pass lost. record_pass now reads the schema
    under the write lock it takes first, so this second opener waits for a
    migration in flight and then writes its pass, whatever the overlap."""
    trends_db = str(tmp_path / "trends.db")
    # A store from before the pending column: the state the migration is for.
    with sqlite3.connect(trends_db) as conn:
        conn.execute("CREATE TABLE rollup_passes (job TEXT PRIMARY KEY, finished_at TEXT NOT NULL,"
                     " summary TEXT NOT NULL DEFAULT '')")
    first = sqlite3.connect(trends_db, timeout=10)
    # The first opener is mid-migration: it holds the store's write lock
    # with its ALTER TABLE not yet committed, exactly where an overlapping
    # second pass finds the store.
    first.execute("BEGIN IMMEDIATE")
    first.execute("ALTER TABLE rollup_passes ADD COLUMN pending INTEGER NOT NULL DEFAULT 0")
    started = threading.Event()
    outcomes = []

    def second_pass():
        conn = sqlite3.connect(trends_db, timeout=10)
        started.set()
        try:
            phases.record_pass(conn, "alerts", NOW, "1 alert(s) active")
            outcomes.append(0)
        except Exception as error:
            # The thread's death belongs in the failure message, not only
            # in a pytest warning on the side.
            outcomes.append(error)
        finally:
            conn.close()

    thread = threading.Thread(target=second_pass)
    thread.start()
    assert started.wait(5), "the second pass never started"
    thread.join(0.3)  # it is now waiting for the write lock, mid-migration
    # The first pass's migration lands while the second one is in flight.
    first.commit()
    first.close()
    thread.join(5)
    assert outcomes == [0], f"the second pass died in the migration: {outcomes}"
    with sqlite3.connect(trends_db) as conn:
        assert list(conn.execute("SELECT job, finished_at, summary, pending FROM rollup_passes")) \
            == [("alerts", iso(NOW), "1 alert(s) active", 0)]


# -- the /api/ci-observe/alerts-history document ---------------------------------------


def real_now():
    """The endpoint windows by the real clock (it is not seeded); the
    freshness notes read the recorder's pass against it, so the seeds say
    'now', not the module's fixed NOW."""
    return datetime.now(UTC).replace(microsecond=0)


def minutes_ago(minutes):
    return real_now() - timedelta(minutes=minutes)


@pytest.fixture
def api_exporter(wfe, exporter, tmp_path):
    """The endpoint's target: a trends.db next to the exporter's DB (the
    conftest exporter fixture points CACHE_DIR at tmp_path)."""
    assert exporter._insights.stores.trends_db == str(tmp_path / "trends.db")
    return exporter


def seed_episode(trends_db, alertname, labels, state, active_since, seen_until, fingerprint=None):
    conn = alerts.open_db(trends_db)
    with conn:
        conn.execute(
            "INSERT INTO alerts_history (fingerprint, alertname, labels_json, state, active_since, seen_until)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (fingerprint or f"{alertname}|alertname={alertname},instance=osac-1,severity=critical",
             alertname, json.dumps(labels), state, active_since, seen_until))
    conn.close()


def seed_pass(trends_db, moment):
    conn = alerts.open_db(trends_db)
    phases.record_pass(conn, "alerts", moment, "1 alert(s) active")
    conn.close()


def get_document(exporter, **params):
    return exporter.get_ci_observe_alerts_history_json(
        {name: [str(value)] for name, value in params.items()})


def test_the_document_answers_the_window_with_counts_about_and_sources(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")
    fresh = real_now()
    # Two closed episodes of one alert, this morning and yesterday; their
    # stamps come from the clock so the window test cannot age.
    first_started, first_seen = iso(minutes_ago(30)), iso(minutes_ago(10))
    second_started = iso(real_now() - timedelta(hours=20))
    second_seen = iso(real_now() - timedelta(hours=19, minutes=30))
    seed_episode(trends_db, "DiskAlmostFull",
                 {"alertname": "DiskAlmostFull", "instance": "osac-1", "severity": "critical"},
                 "firing", first_started, first_seen)
    seed_episode(trends_db, "DiskAlmostFull",
                 {"alertname": "DiskAlmostFull", "instance": "osac-1", "severity": "critical"},
                 "firing", second_started, second_seen,
                 fingerprint="DiskAlmostFull|alertname=DiskAlmostFull,instance=osac-1,severity=critical,b")
    seed_pass(trends_db, fresh)
    document = get_document(api_exporter, days=7)
    # Newest active_since first, one row per episode, the human window text
    # as a person reads it (seen_until is the last poll that saw it).
    assert [(row["alertname"], row["active_since"], row["window"]) for row in document["episodes"]] == [
        ("DiskAlmostFull", first_started, f"fired {first_started} to {first_seen} (20m)"),
        ("DiskAlmostFull", second_started, f"fired {second_started} to {second_seen} (30m)"),
    ]
    assert document["episodes"][0]["labels"] == {"alertname": "DiskAlmostFull", "instance": "osac-1",
                                                 "severity": "critical"}
    assert document["counts"] == {"DiskAlmostFull": 2}
    assert document["notes"] == []
    about = document["about"][0]
    assert about["missing"] == "Nothing is missing in this window."
    assert about["sources"].startswith("trends.db's alerts_history table, written by the alert recorder")
    assert about["sources"].endswith(f"its last successful poll at {iso(fresh)}")
    assert document["window"][0]["days"] == 7 and document["window"][0]["end"] == ""


def test_corrupt_rows_answer_degraded_never_a_crash(api_exporter, tmp_path):
    """A corrupt row is the record's defect, not the reader's: an episode
    whose stamps nobody can read still answers, its window says so, and a
    labels_json that decodes to something that is not a label map is named
    with the note its undecodable sibling gets. Neither resets the
    connection."""
    trends_db = str(tmp_path / "trends.db")
    fresh = real_now()
    seed_pass(trends_db, fresh)
    seed_episode(trends_db, "RunnerDown", {"alertname": "RunnerDown"}, "firing",
                 iso(minutes_ago(30)), iso(minutes_ago(10)))
    with sqlite3.connect(trends_db) as conn:
        # A stamp the reader cannot parse but the window's lexicographic
        # overlap still selects -- the exact row that used to reset the
        # connection through the window text.
        conn.execute("UPDATE alerts_history SET active_since = '0000-00-00T00:00:00Z'"
                     " WHERE alertname = 'RunnerDown'")
    document = get_document(api_exporter, days=1)
    assert len(document["episodes"]) == 1
    row = document["episodes"][0]
    assert row["alertname"] == "RunnerDown"
    assert row["window"] == ("its stamps cannot be read (active '0000-00-00T00:00:00Z',"
                             f" seen {iso(minutes_ago(10))!r})")
    assert document["counts"] == {"RunnerDown": 1}

    seed_episode(trends_db, "HighQueueDepth", {"alertname": "HighQueueDepth"}, "firing",
                 iso(minutes_ago(9)), iso(minutes_ago(1)))
    with sqlite3.connect(trends_db) as conn:
        # Valid JSON that is not a label map: the sibling note, not silence.
        conn.execute("UPDATE alerts_history SET labels_json = '[1, 2]' WHERE alertname = 'HighQueueDepth'")
    document = get_document(api_exporter, days=1)
    other = next(row for row in document["episodes"] if row["alertname"] == "HighQueueDepth")
    assert other["labels"] is None, "labels nobody can read are missing, not an empty label map"
    assert any(
        note.startswith("episode") and "HighQueueDepth has labels that are not a label map (list)"
        in note
        for note in document["notes"]
    )


def test_the_window_overlaps_instead_of_containing(api_exporter, tmp_path):
    """An alert firing while the window's runs were failing belongs to the
    window even when it started before the window opened or outlived its
    end; one entirely outside does not."""
    trends_db = str(tmp_path / "trends.db")
    seed_pass(trends_db, real_now())
    seed_episode(trends_db, "SustainedQueueBacklog",
                 {"alertname": "SustainedQueueBacklog", "instance": "central", "severity": "warning"},
                 "firing", iso(real_now() - timedelta(days=10)), iso(minutes_ago(20)))
    seed_episode(trends_db, "RunnerDown",
                 {"alertname": "RunnerDown", "instance": "osac-3", "severity": "warning"},
                 "firing", iso(real_now() - timedelta(days=40)), iso(real_now() - timedelta(days=39)))
    # days=7 ending now opens a week back: the backlog episode reaches into
    # it, the runner-down one ended long before.
    document = get_document(api_exporter, days=7)
    assert [row["alertname"] for row in document["episodes"]] == ["SustainedQueueBacklog"]


def test_days_defaults_to_seven_and_a_window_the_record_cannot_answer_is_refused(tmp_path, wfe, exporter):
    """A default ask is the documented seven days. A garbage or
    out-of-bounds ask is refused with what it got and why -- before, it was
    answered for another window with a note at the bottom."""
    document = exporter.get_ci_observe_alerts_history_json({})
    assert document["window"][0]["days"] == 7
    for params, refusal in (({"days": ["400"]}, "days must be a whole number from 1 to 90"),
                            ({"days": ["0"]}, "days must be a whole number from 1 to 90"),
                            ({"days": ["about-a-week"]}, "got 'about-a-week'"),
                            ({"days": ["7"], "end": ["Dec 11"]}, "end 'Dec 11' is neither a date"),
                            ({"days": ["30"], "end": ["2020-01-01"]}, "before the 90 days the alert record keeps"),
                            ({"from": ["2026-12-01T00:00:00Z"]}, "from and to come together"),
                            ({"days": ["7"], "from": ["2026-12-01T00:00:00Z"], "to": ["2026-12-02T00:00:00Z"]},
                             "not both"),
                            ({"from": ["yesterday"], "to": ["2026-12-02T00:00:00Z"]}, "is not a UTC time"),
                            ({"from": ["2026-12-02T00:00:00Z"], "to": ["2026-12-01T00:00:00Z"]}, "is not before")):
        with pytest.raises(wfe.FilterRefused, match=refusal):
            exporter.get_ci_observe_alerts_history_json(params)


def test_the_ci_fleet_time_range_is_a_window_too(api_exporter, tmp_path):
    """The CI Fleet pages ask with Grafana's time range: from and to, the
    browser's ISO stamps with milliseconds. An end past the last poll is
    answered as asked: the list is exact, and the freshness says when the
    recorder last polled."""
    trends_db = str(tmp_path / "trends.db")
    seed_pass(trends_db, real_now())
    seed_episode(trends_db, "DiskAlmostFull", {"alertname": "DiskAlmostFull"}, "firing",
                 iso(minutes_ago(30)), iso(minutes_ago(10)))
    start = (real_now() - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.123Z")
    stop = (real_now() + timedelta(seconds=3)).strftime("%Y-%m-%dT%H:%M:%S.456Z")
    document = get_document(api_exporter, **{"from": start, "to": stop})
    assert [row["alertname"] for row in document["episodes"]] == ["DiskAlmostFull"]
    assert document["window"][0]["days"] is None
    assert document["notes"] == []


def test_an_unreadable_rollup_stamp_is_a_note_not_a_silence(api_exporter, tmp_path):
    """The recorder's last poll is the record's freshness. A stamp nobody
    can read is corruption, and the record says its freshness is unknown
    instead of quietly skipping the staleness note."""
    trends_db = str(tmp_path / "trends.db")
    fresh = real_now()
    seed_episode(trends_db, "RunnerDown", {"alertname": "RunnerDown"}, "firing",
                 iso(minutes_ago(10)), iso(fresh))
    seed_pass(trends_db, fresh)  # record_pass makes the tables exist first
    with sqlite3.connect(trends_db) as conn:
        conn.execute("UPDATE rollup_passes SET finished_at = 'not-a-timestamp'")
    document = get_document(api_exporter, days=1)
    assert document["episodes"], "the episode itself still answers"
    assert ("the rollup pass the recorder wrote ('not-a-timestamp') is not a timestamp"
            " anybody can read; the record's freshness is unknown") in document["notes"]


def test_an_open_episode_reads_firing_since(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")
    fresh = real_now()
    started = iso(minutes_ago(2))
    seed_episode(trends_db, "DiskAlmostFull", {"alertname": "DiskAlmostFull", "instance": "osac-1"},
                 "firing", started, iso(fresh))
    seed_pass(trends_db, fresh)
    document = get_document(api_exporter, days=1)
    row = document["episodes"][0]
    # seen_until equals the recorder's last successful poll: the episode is
    # alive as of that poll, and the row says so instead of "fired to".
    assert row["window"] == f"firing since {started}, alive as of {iso(fresh)} (2m)"


def test_the_empty_window_distinguishes_no_alerts_from_no_recorder(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")

    # A recorder that polled but never saw an alert.
    fresh = real_now()
    seed_pass(trends_db, fresh)
    document = get_document(api_exporter, days=7)
    assert document["episodes"] == [] and document["counts"] == {}
    assert document["notes"] == [f"the record holds no episode yet"
                                 f" (the alert recorder polled successfully at {iso(fresh)})"]

    # Episodes exist, just not in this window.
    seed_episode(trends_db, "RunnerDown", {"alertname": "RunnerDown"}, "firing",
                 "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z")
    document = get_document(api_exporter, days=7)
    assert document["episodes"] == []
    assert document["notes"] == [
        "no alert episode overlaps this window; the record holds episodes from 2026-11-01T00:00:00Z on"
        f" (the alert recorder polled successfully at {iso(fresh)})"
    ]


def test_a_missing_table_is_a_loud_note_never_an_empty_success(exporter):
    document = exporter.get_ci_observe_alerts_history_json({})
    assert document["episodes"] == [] and document["counts"] == {}
    assert len(document["notes"]) == 2
    assert document["notes"][0] == ("no alert recorder pass is recorded in trends.db: the recorder"
                                    " (ci_observe_alerts.py, the ci-observe-alerts timer) has never"
                                    " completed a poll Prometheus answered")
    assert "trends.db has no alerts_history table: the alert recorder has never written an episode" \
        in document["notes"][1]
    assert document["about"][0]["missing"].startswith("no alert recorder pass is recorded")


def test_a_stale_recorder_is_named_with_its_last_pass(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")
    old = minutes_ago(42)
    seed_episode(trends_db, "DiskAlmostFull", {"alertname": "DiskAlmostFull"}, "firing",
                 iso(minutes_ago(120)), iso(minutes_ago(60)))
    seed_pass(trends_db, old)
    document = get_document(api_exporter, days=1)
    assert document["notes"] == [
        f"the alert recorder's last successful poll finished at {iso(old)} (42 minutes ago), so the"
        " ci-observe-alerts timer is not recording: alerts after"
        f" {iso(old)} are missing from this record"
    ]
    # An episode whose seen_until is not the (stale) last pass still reads
    # as closed: the poll that saw it is not the freshest poll.
    assert document["episodes"][0]["window"].startswith("fired ")


def test_an_end_past_now_is_answered_as_asked(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")
    seed_episode(trends_db, "DiskAlmostFull", {"alertname": "DiskAlmostFull"}, "firing",
                 iso(minutes_ago(30)), iso(minutes_ago(10)))
    seed_pass(trends_db, real_now())
    tomorrow = (real_now() + timedelta(days=1)).strftime("%Y-%m-%d")
    document = get_document(api_exporter, days=7, end=tomorrow)
    assert document["window"][0]["end"] == f"{tomorrow}T00:00:00Z"
    assert [row["alertname"] for row in document["episodes"]] == ["DiskAlmostFull"]
    assert document["notes"] == []


def test_a_past_end_moves_the_window(api_exporter, tmp_path):
    trends_db = str(tmp_path / "trends.db")
    seed_episode(trends_db, "DiskAlmostFull", {"alertname": "DiskAlmostFull"}, "firing",
                 "2026-12-02T10:00:00Z", "2026-12-02T10:20:00Z")
    seed_pass(trends_db, real_now())
    document = get_document(api_exporter, days=3, end="2026-12-03")
    assert document["window"][0] == {"days": 3, "end": "2026-12-03T00:00:00Z",
                                     "window_from": "2026-11-30T00:00:00Z",
                                     "window_to": "2026-12-03T00:00:00Z"}
    assert [row["alertname"] for row in document["episodes"]] == ["DiskAlmostFull"]


# -- the route ---------------------------------------------------------------------------


def test_the_route_serves_the_document(wfe, api_exporter, monkeypatch, tmp_path):
    seed_pass(str(tmp_path / "trends.db"), real_now())
    monkeypatch.setattr(wfe.ExporterHandler, "exporter", api_exporter)
    server = ThreadingHTTPServer(("127.0.0.1", 0), wfe.ExporterHandler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    try:
        with urllib.request.urlopen(
                f"http://127.0.0.1:{server.server_address[1]}/api/ci-observe/alerts-history?days=7",
                timeout=10) as response:
            body = json.loads(response.read())
        assert response.status == 200
        assert body["episodes"] == []
        assert body["window"][0]["days"] == 7
        assert "about" in body and "notes" in body
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(f"http://127.0.0.1:{server.server_address[1]}/api/ci-observe/alerts-history"
                                   "?days=400", timeout=10)
        assert refused.value.code == 400
        assert "days must be a whole number from 1 to 90" in json.loads(refused.value.read())["error"]
    finally:
        server.shutdown()
        server.server_close()
