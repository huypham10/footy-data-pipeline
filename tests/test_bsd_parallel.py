"""BSD backfill: match-detail jobs in parallel (max_workers > 1), against a fake API that is safe
to call from several threads, and a fake clock: no network, no real token."""
import copy
import sqlite3
import threading
import time
from pathlib import Path

import pytest

from footy_data_pipeline.bronze import bsd
from footy_data_pipeline.bronze.bsd.client import BudgetReached, Gate, StopRun
from footy_data_pipeline.config import Config, load_config
from footy_data_pipeline.errors import PipelineError

from bsd_fakes import TOKEN, FakeApi, FakeClock, Interrupted, events, season

CONFIG = Path(__file__).resolve().parents[1] / "config" / "pipeline.toml"
KINDS = ("stats", "player_stats", "incidents")
ENV = ("BSD_MAX_REQUESTS_PER_DAY", "BSD_MIN_INTERVAL_SECONDS", "BSD_MAX_WORKERS")


def detail_data():
    """League 1: 2024 (20 played + 1 canceled). League 2: 2025 (15 played).
    Detail: 35 matches x 3 kinds = 105 requests, after 2 + 2 + 1 + 1 = 6 for stage 1."""
    seasons = {1: [season(12, 2024)], 2: [season(21, 2025)]}
    evs = {(1, 12): events(1, 12, 20, 2024) + events(1, 12, 1, 2024, status="canceled", first_id=129_000),
           (2, 21): events(2, 21, 15, 2025)}
    return {1: "League One", 2: "League Two"}, seasons, evs


STAGE1 = 6
N_DETAIL = 35 * len(KINDS)


def make_cfg(root, workers):
    raw = copy.deepcopy(load_config(CONFIG).raw)
    raw["bsd"].update(league_ids=[1, 2], page_size=200, min_interval_seconds=0, retry_backoff_seconds=0,
                      first_season=1992, detail_first_season=2015, max_workers=workers)
    return Config(raw=raw, root=root)


@pytest.fixture(autouse=True)
def env(monkeypatch):
    monkeypatch.setenv("BSD_API_KEY", TOKEN)
    for name in ENV:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def cfg(tmp_path):
    return make_cfg(tmp_path / "parallel", workers=4)


@pytest.fixture
def clock():
    return FakeClock()


def run(cfg, api, clock, **kw):
    return bsd.backfill(cfg, transport=api, sleep=clock.sleep, now=clock.now, monotonic=clock.monotonic, **kw)


def bronze(cfg):
    return cfg.path("bsd_bronze")


def jobs(cfg):
    con = sqlite3.connect(bronze(cfg) / "state.sqlite")
    rows = {(k, key): (s, r) for k, key, s, r in con.execute("SELECT kind, key, status, result FROM jobs")}
    con.close()
    return rows


def requests(cfg):
    con = sqlite3.connect(bronze(cfg) / "state.sqlite")
    rows = con.execute("SELECT r.url, j.kind, j.event_id FROM requests r LEFT JOIN jobs j USING (job_id) "
                       "ORDER BY request_id").fetchall()
    con.close()
    return rows


def files(cfg):
    root = bronze(cfg)
    return {str(p.relative_to(root)): p.read_bytes() for kind in KINDS for p in (root / kind).rglob("*.json")}


class Slow:
    """Wraps a fake API: each call takes a little real time, and the most calls in progress at
    once is recorded, to show that requests really overlap."""

    def __init__(self, api, seconds=0.01):
        self.api, self.seconds = api, seconds
        self.active = self.most = 0
        self._lock = threading.Lock()

    def __call__(self, url, headers, timeout):
        with self._lock:
            self.active += 1
            self.most = max(self.most, self.active)
        try:
            time.sleep(self.seconds)
            return self.api(url, headers, timeout)
        finally:
            with self._lock:
                self.active -= 1


# --- a parallel run does what a one-at-a-time run does ---

def test_a_parallel_run_saves_the_same_files_and_job_states_as_one_at_a_time(cfg, clock, tmp_path):
    r = run(cfg, FakeApi(*detail_data(), empty={210_003}), clock)
    one = make_cfg(tmp_path / "sequential", workers=1)
    run(one, FakeApi(*detail_data(), empty={210_003}), FakeClock())
    assert r.stopped is None and r.detail.failed == [] and r.detail.dead == []
    assert r.requests_made == STAGE1 + N_DETAIL
    assert files(cfg) == files(one) and len(files(cfg)) == N_DETAIL
    assert jobs(cfg) == jobs(one)
    assert r.detail.empty == {(2, k): 1 for k in KINDS}
    assert not list(bronze(cfg).rglob("*.tmp"))


def test_requests_overlap_but_never_more_than_max_workers(cfg, clock):
    api = Slow(FakeApi(*detail_data()))
    run(cfg, api, clock)
    assert api.most == 4


def test_every_request_is_recorded_once_with_its_own_job(cfg, clock):
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    rows = requests(cfg)
    assert sorted(u for u, _, _ in rows) == sorted(api.calls)
    detail = [(u, kind, event_id) for u, kind, event_id in rows if kind in KINDS]
    assert len(detail) == N_DETAIL
    endpoint = {"stats": "stats", "player_stats": "player-stats", "incidents": "incidents"}
    assert all(u.endswith(f"/api/v2/events/{event_id}/{endpoint[kind]}/") for u, kind, event_id in detail)


def test_a_failed_job_is_retried_and_a_dead_one_left_as_in_a_sequential_run(cfg, clock):
    api = FakeApi(*detail_data(), wrong_once={120_004},
                  fail=lambda url, n: 404 if "/api/v2/events/210001/incidents/" in url else None)
    r = run(cfg, api, clock)
    assert len(r.detail.failed) == 1 and "not 120004" in r.detail.failed[0]
    assert r.detail.dead == ['incidents 2/21/210001: HTTP 404: {"error": "simulated"}']
    states = jobs(cfg)
    assert states[("incidents", "2/21/210001")] == ("dead", None)
    assert sum(1 for s, _ in states.values() if s == "done") == len(states) - 1


def test_a_second_run_fetches_nothing(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.requests_made == 2 and api.detail_calls() == []


# --- shared limits ---

def test_the_daily_budget_is_never_exceeded_with_requests_in_flight(cfg, clock):
    cfg.raw["bsd"]["max_requests_per_day"] = STAGE1 + 10
    r = run(cfg, Slow(FakeApi(*detail_data())), clock)
    assert r.stopped and "budget is used up (16 of 16" in r.stopped
    assert r.requests_made == STAGE1 + 10 and sum(r.detail.done.values()) == 10
    assert len(requests(cfg)) == STAGE1 + 10
    assert not list(bronze(cfg).rglob("*.tmp"))


def test_max_requests_counts_stage_one_and_every_worker(cfg, clock):
    r = run(cfg, Slow(FakeApi(*detail_data())), clock, max_requests=STAGE1 + 7)
    assert r.stopped and "--max-requests" in r.stopped
    assert r.requests_made == STAGE1 + 7 and len(requests(cfg)) == STAGE1 + 7


def test_a_short_429_is_waited_out_and_the_job_completes(cfg, clock):
    seen = set()

    def fail(url, n):
        if "/api/v2/events/120003/stats/" in url and url not in seen:
            seen.add(url)
            return 429, {"retry-after": "30"}

    r = run(cfg, FakeApi(*detail_data(), fail=fail), clock)
    assert r.stopped is None and r.detail.failed == [] and r.requests_made == STAGE1 + N_DETAIL + 1
    assert any(s >= 29 for s in clock.slept)
    assert jobs(cfg)[("stats", "1/12/120003")] == ("done", "data")


def test_the_gate_spaces_request_starts_across_workers():
    clock = FakeClock()
    gate = Gate(settings(min_interval_seconds=0.5), Recorder(), sleep=clock.sleep, now=clock.now,
                monotonic=clock.monotonic)
    for _ in range(3):
        gate.acquire()
    assert clock.slept == [0.5, 0.5]                    # starts at 0, 0.5 and 1.0 s


def test_a_short_429_pauses_every_worker():
    clock = FakeClock()
    gate = Gate(settings(), Recorder(), sleep=clock.sleep, now=clock.now, monotonic=clock.monotonic)
    gate.pause(30)
    gate.acquire()                                      # any worker, not only the one that got the 429
    assert clock.slept == [30]
    gate.acquire()
    assert clock.slept == [30]


def test_the_gate_counts_requests_in_flight_against_the_budget():
    gate = Gate(settings(max_requests_per_day=2), Recorder(), sleep=lambda s: None)
    gate.acquire()
    gate.acquire()
    with pytest.raises(BudgetReached):
        gate.acquire()                                  # two in flight, none recorded yet
    gate.finish(None)                                   # one never completed: its slot is free again
    gate.acquire()


def test_a_closed_gate_refuses_further_requests():
    gate = Gate(settings(), Recorder(), sleep=lambda s: None)
    gate.close("the token was refused")
    with pytest.raises(StopRun, match="stopping: the token was refused"):
        gate.acquire()


# --- stopping ---

def test_a_bad_token_in_one_worker_stops_the_run_after_the_others_finish(cfg, clock):
    api = Slow(FakeApi(*detail_data(), fail=lambda url, n: 401 if "/api/v2/events/120010/" in url else None))
    with pytest.raises(PipelineError, match="check the token in \\$BSD_API_KEY"):
        run(cfg, api, clock)
    rows = requests(cfg)
    assert len(rows) == len(api.api.calls)              # the requests in flight were recorded
    assert len(api.api.calls) < STAGE1 + N_DETAIL       # and nothing more was handed out
    assert not list(bronze(cfg).rglob("*.tmp"))


def test_a_crash_in_one_worker_leaves_no_partial_files_and_the_next_run_finishes(cfg, clock):
    api = Slow(FakeApi(*detail_data(), fail=lambda url, n: Interrupted() if "/120005/player-stats/" in url else None))
    with pytest.raises(Interrupted):
        run(cfg, api, clock)
    assert not list(bronze(cfg).rglob("*.tmp"))
    done = sum(1 for (k, _), (s, _) in jobs(cfg).items() if k in KINDS and s == "done")
    r = run(cfg, FakeApi(*detail_data()), clock)
    assert r.stopped is None and sum(r.detail.done.values()) == N_DETAIL - done
    assert {s for (k, _), (s, _) in jobs(cfg).items() if k in KINDS} == {"done"}


# --- settings ---

def test_workers_and_pacing_come_from_config_unless_the_environment_overrides_them(cfg, monkeypatch):
    s = bsd.Settings.from_config(cfg)
    assert (s.max_workers, s.min_interval_seconds) == (4, 0)
    monkeypatch.setenv("BSD_MAX_WORKERS", "8")
    monkeypatch.setenv("BSD_MIN_INTERVAL_SECONDS", "0.1")
    s = bsd.Settings.from_config(cfg)
    assert (s.max_workers, s.min_interval_seconds) == (8, 0.1)


@pytest.mark.parametrize("name,value,message", [
    ("BSD_MAX_WORKERS", "0", "BSD_MAX_WORKERS must be a positive whole number, got '0'"),
    ("BSD_MAX_WORKERS", "four", "BSD_MAX_WORKERS must be a positive whole number, got 'four'"),
    ("BSD_MAX_WORKERS", "2.5", "BSD_MAX_WORKERS must be a positive whole number, got '2.5'"),
    ("BSD_MIN_INTERVAL_SECONDS", "-1", "BSD_MIN_INTERVAL_SECONDS must be a number of at least 0, got '-1'"),
    ("BSD_MIN_INTERVAL_SECONDS", "nan", "BSD_MIN_INTERVAL_SECONDS must be a number of at least 0, got 'nan'"),
    ("BSD_MIN_INTERVAL_SECONDS", "inf", "BSD_MIN_INTERVAL_SECONDS must be a number of at least 0, got 'inf'"),
])
def test_bad_values_in_the_environment_stop_with_a_clear_message(cfg, monkeypatch, name, value, message):
    monkeypatch.setenv(name, value)
    with pytest.raises(PipelineError, match=message):
        bsd.Settings.from_config(cfg)


# --- helpers for the gate tests ---

class Recorder:
    def log_request(self, *args):
        pass

    def requests_today(self, now):
        return 0


def settings(**overrides):
    raw = copy.deepcopy(load_config(CONFIG).raw)
    raw["bsd"].update({"min_interval_seconds": 0, **overrides})
    return bsd.Settings.from_config(Config(raw=raw, root=Path("/nonexistent")))
