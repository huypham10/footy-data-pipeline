"""BSD backfill, stage 2 (match detail: stats, player_stats, incidents), against a fake API and
a fake clock: no network, no real token."""
import copy
import json
import shutil
import sqlite3
from datetime import timedelta
from pathlib import Path

import pytest

from footy_data_pipeline.bronze import bsd
from footy_data_pipeline.bronze.bsd.matches import has_data
from footy_data_pipeline.config import Config, load_config
from footy_data_pipeline.errors import PipelineError

from bsd_fakes import TOKEN, FakeApi, FakeClock, detail_body, events, season

CONFIG = Path(__file__).resolve().parents[1] / "config" / "pipeline.toml"
KINDS = ("stats", "player_stats", "incidents")


def detail_data():
    """League 1: 2014 (before detail_first_season), 2024 (3 played + 1 canceled), 2026 current.
    League 2: 2025 (3 played). Detail from 2015: 6 matches x 3 kinds = 18 requests."""
    seasons = {1: [season(11, 2014), season(12, 2024), season(13, 2026, current=True, end="2027-05-30")],
               2: [season(21, 2025)]}
    evs = {
        (1, 11): events(1, 11, 2, 2014),
        (1, 12): events(1, 12, 3, 2024) + events(1, 12, 1, 2024, status="canceled", first_id=129_000),
        (1, 13): events(1, 13, 2, 2026),
        (2, 21): events(2, 21, 3, 2025),
    }
    return {1: "League One", 2: "League Two"}, seasons, evs


PLAYED = [120_000, 120_001, 120_002, 210_000, 210_001, 210_002]
STAGE1 = 2 + 2 + 1 + 1 + 1       # league records + season lists + one page each for 2014, 2024, 2025
FULL_RUN = STAGE1 + len(PLAYED) * len(KINDS)


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    monkeypatch.setenv("BSD_API_KEY", TOKEN)
    for name in ("BSD_MAX_REQUESTS_PER_DAY", "BSD_MIN_INTERVAL_SECONDS", "BSD_MAX_WORKERS"):
        monkeypatch.delenv(name, raising=False)                       # tests set these in config
    raw = copy.deepcopy(load_config(CONFIG).raw)
    raw["bsd"].update(league_ids=[1, 2], page_size=200, min_interval_seconds=0, retry_backoff_seconds=0,
                      first_season=1992, detail_first_season=2015)
    return Config(raw=raw, root=tmp_path)


@pytest.fixture
def clock():
    return FakeClock()


def run(cfg, api, clock, **kw):
    return bsd.backfill(cfg, transport=api, sleep=clock.sleep, now=clock.now, **kw)


def bronze(cfg):
    return cfg.path("bsd_bronze")


def detail_jobs(cfg):
    con = sqlite3.connect(bronze(cfg) / "state.sqlite")
    rows = {(k, key): (s, r) for k, key, s, r in
            con.execute("SELECT kind, key, status, result FROM jobs WHERE kind != 'season'")}
    con.close()
    return rows


def event_of(url):
    return int(url.split("/api/v2/events/")[1].split("/")[0])


def test_every_played_match_in_range_gets_each_kind(cfg, clock):
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.stopped is None and r.problems == [] and r.detail.dead == [] and r.detail.failed == []
    assert r.requests_made == FULL_RUN
    assert sorted({event_of(u) for u in api.detail_calls()}) == PLAYED     # not 2014, not canceled 129000
    root = bronze(cfg)
    for event_id in PLAYED:
        league, sid = (1, 12) if event_id < 200_000 else (2, 21)
        for kind in KINDS:
            saved = json.loads((root / kind / str(league) / str(sid) / f"{event_id}.json").read_bytes())
            assert saved["event_id"] == event_id
    assert set(detail_jobs(cfg).values()) == {("done", "data")}
    assert r.detail.done == {(1, k): 3 for k in KINDS} | {(2, k): 3 for k in KINDS}
    assert not list(root.rglob("*.tmp"))


def test_season_jobs_run_before_match_detail_and_newest_season_first(cfg, clock):
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    first_detail = next(i for i, u in enumerate(api.calls) if "/stats/" in u or "/player-stats/" in u or "/incidents/" in u)
    assert all("/api/v2/events/?" in u or "/leagues/" in u for u in api.calls[:first_detail])
    assert all("/api/v2/events/?" not in u for u in api.calls[first_detail:])
    order = [event_of(u) for u in api.detail_calls()]
    assert set(order[:9]) == {210_000, 210_001, 210_002}                   # 2025 before 2024


def test_second_run_plans_nothing_new_and_fetches_nothing(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.requests_made == 2 and api.detail_calls() == []
    assert sum(r.detail.new_jobs.values()) == 0
    assert r.missing == []


def test_empty_responses_are_done_and_counted_as_empty(cfg, clock):
    api = FakeApi(*detail_data(), empty={210_000})
    r = run(cfg, api, clock)
    assert r.detail.empty == {(2, k): 1 for k in KINDS}
    assert detail_jobs(cfg)[("stats", "2/21/210000")] == ("done", "empty")
    assert run(cfg, FakeApi(*detail_data()), clock).requests_made == 2    # never asked again
    two = bsd.status(cfg, now=clock.now).leagues[1]
    assert two.detail["stats"].done == 3 and two.detail["stats"].empty == 1


def test_a_response_for_the_wrong_match_is_retried(cfg, clock):
    api = FakeApi(*detail_data(), wrong_once={120_001})
    r = run(cfg, api, clock)
    assert len(r.detail.failed) == 1 and "not 120001" in r.detail.failed[0]  # the fake answers wrongly once
    assert set(detail_jobs(cfg).values()) == {("done", "data")}            # retried within the run
    assert r.requests_made == FULL_RUN + 1


def test_not_found_is_dead_and_the_rest_carries_on(cfg, clock):
    api = FakeApi(*detail_data(), fail=lambda url, n: 404 if "/api/v2/events/120002/incidents/" in url else None)
    r = run(cfg, api, clock)
    assert r.detail.dead == ["incidents 1/12/120002: HTTP 404: {\"error\": \"simulated\"}"]
    assert detail_jobs(cfg)[("incidents", "1/12/120002")] == ("dead", None)
    assert sum(r.detail.done.values()) == len(PLAYED) * len(KINDS) - 1


def test_losing_the_state_database_costs_no_detail_requests(cfg, clock):
    run(cfg, FakeApi(*detail_data(), empty={120_000}), clock)
    (bronze(cfg) / "state.sqlite").unlink()
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.requests_made == 2 and api.detail_calls() == []
    assert sum(r.detail.from_disk.values()) == len(PLAYED) * len(KINDS)
    assert detail_jobs(cfg)[("stats", "1/12/120000")] == ("done", "empty")     # judged again from the file


def test_a_damaged_detail_file_is_fetched_again(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    (bronze(cfg) / "state.sqlite").unlink()
    (bronze(cfg) / "stats/2/21/210001.json").write_text("{not json")
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    assert [event_of(u) for u in api.detail_calls()] == [210_001]


def test_a_done_job_whose_file_is_deleted_is_fetched_again(cfg, clock):
    run(cfg, FakeApi(*detail_data(), empty={120_000}), clock)
    (bronze(cfg) / "stats/2/21/210001.json").unlink()
    (bronze(cfg) / "incidents/1/12/120000.json").unlink()             # an empty response's file counts too
    api = FakeApi(*detail_data(), empty={120_000})
    r = run(cfg, api, clock)
    assert sorted(r.missing) == ["incidents 1/12/120000", "stats 2/21/210001"]
    assert sorted(api.detail_calls()) == sorted(u for u in api.calls if "/120000/incidents/" in u or "/210001/stats/" in u)
    assert len(api.detail_calls()) == 2 and r.requests_made == 2 + 2
    assert (bronze(cfg) / "stats/2/21/210001.json").is_file()
    assert detail_jobs(cfg)[("incidents", "1/12/120000")] == ("done", "empty")
    assert run(cfg, FakeApi(*detail_data()), clock).missing == []      # fixed: nothing missing next time


def test_a_deleted_season_folder_is_fetched_again_and_its_detail_left_alone(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    shutil.rmtree(bronze(cfg) / "events/1/12")
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.missing == ["season 1/12"]
    assert len(api.season_calls(12)) == 1 and api.detail_calls() == []   # one page; detail files are all there
    assert (bronze(cfg) / "events/1/12/page_0001.json").is_file()


def test_one_missing_page_makes_the_season_pending_again(cfg, clock):
    cfg.raw["bsd"]["page_size"] = 2                                    # season 12 has 4 events: 2 pages
    run(cfg, FakeApi(*detail_data()), clock)
    (bronze(cfg) / "events/1/12/page_0002.json").unlink()
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.missing == ["season 1/12"]
    assert len(api.season_calls(12)) == 2
    assert sorted(p.name for p in (bronze(cfg) / "events/1/12").iterdir()) == ["page_0001.json", "page_0002.json"]


def test_missing_files_outside_the_filters_wait_for_a_run_that_covers_them(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    (bronze(cfg) / "stats/2/21/210001.json").unlink()
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock, season_years=[2024])
    assert r.missing == ["stats 2/21/210001"] and api.detail_calls() == []
    assert detail_jobs(cfg)[("stats", "2/21/210001")] == ("pending", None)
    assert bsd.status(cfg, now=clock.now).leagues[1].detail["stats"].pending == 1
    api = FakeApi(*detail_data())
    r = run(cfg, api, clock)
    assert r.missing == [] and [event_of(u) for u in api.detail_calls()] == [210_001]


def test_the_budget_stops_match_detail_and_the_next_day_continues(cfg, clock):
    cfg.raw["bsd"]["max_requests_per_day"] = STAGE1 + 5
    r = run(cfg, FakeApi(*detail_data()), clock)
    assert r.stopped and sum(r.detail.done.values()) == 5
    assert not list(bronze(cfg).rglob("*.tmp"))
    clock.t += timedelta(days=1)                                       # 12 more: 2 season lists + 10
    r = run(cfg, FakeApi(*detail_data()), clock)
    assert r.stopped and sum(r.detail.done.values()) == 10
    clock.t += timedelta(days=1)
    r = run(cfg, FakeApi(*detail_data()), clock)
    assert r.stopped is None and sum(r.detail.done.values()) == len(PLAYED) * len(KINDS) - 15
    assert set(detail_jobs(cfg).values()) == {("done", "data")}


def test_season_filter_limits_match_detail(cfg, clock):
    api = FakeApi(*detail_data())
    run(cfg, api, clock, season_years=[2024])
    assert sorted({event_of(u) for u in api.detail_calls()}) == [120_000, 120_001, 120_002]


def test_config_chooses_the_kinds(cfg, clock):
    del cfg.raw["bsd"]["detail_endpoints"]["player_stats"]
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    assert not any("/player-stats/" in u for u in api.calls)
    assert {k for k, _ in detail_jobs(cfg)} == {"stats", "incidents"}


def test_per_league_detail_first_season(cfg, clock):
    cfg.raw["bsd"]["leagues"] = {"2": {"detail_first_season": 2030}}
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    assert sorted({event_of(u) for u in api.detail_calls()}) == [120_000, 120_001, 120_002]


def test_raising_detail_first_season_later_plans_the_older_seasons_then(cfg, clock):
    cfg.raw["bsd"]["detail_first_season"] = 2025
    run(cfg, FakeApi(*detail_data()), clock)
    cfg.raw["bsd"]["detail_first_season"] = 2015
    api = FakeApi(*detail_data())
    run(cfg, api, clock)
    assert sorted({event_of(u) for u in api.detail_calls()}) == [120_000, 120_001, 120_002]


def test_status_shows_match_detail_per_kind(cfg, clock):
    run(cfg, FakeApi(*detail_data(), empty={120_000},
                     fail=lambda url, n: 404 if "/api/v2/events/120002/stats/" in url else None), clock)
    one = bsd.status(cfg, now=clock.now).leagues[0]
    assert one.detail_from == "2015/16"
    assert one.detail["stats"] == bsd.backfill.__globals__["DetailStatus"](
        done=2, empty=1, pending=0, failed=0, dead=1, first_with_data="2024/25")
    assert one.detail["incidents"].done == 3


def test_the_token_is_never_written_with_match_detail(cfg, clock):
    run(cfg, FakeApi(*detail_data()), clock)
    for p in bronze(cfg).rglob("*"):
        if p.is_file():
            assert TOKEN.encode() not in p.read_bytes(), p


@pytest.mark.parametrize("endpoints,message", [
    ({"lineups": "/api/v2/events/{event_id}/lineups/"}, "unknown job kinds"),
    ({"stats": "/api/v2/events/stats/"}, "needs an {event_id} placeholder"),
])
def test_config_problems_in_detail_endpoints(cfg, endpoints, message):
    cfg.raw["bsd"]["detail_endpoints"] = endpoints
    with pytest.raises(PipelineError, match=message):
        bsd.Settings.from_config(cfg)


@pytest.mark.parametrize("kind,api_kind", [("stats", "stats"), ("player_stats", "player-stats"),
                                           ("incidents", "incidents")])
def test_has_data(kind, api_kind):
    assert has_data(kind, detail_body(api_kind, 1)) is True
    assert has_data(kind, detail_body(api_kind, 1, empty=True)) is False


def test_stats_with_only_estimated_flags_is_empty():
    body = detail_body("stats", 1, empty=True)
    body["stats"]["home"]["xg"]["estimated"] = True                    # a flag, not a number
    assert has_data("stats", body) is False
