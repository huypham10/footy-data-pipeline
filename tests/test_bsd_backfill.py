"""BSD backfill, stage 1 (season match lists), against a fake API and a fake clock: no
network, no real token."""
import copy
import fcntl
import json
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from footy_data_pipeline.bronze import bsd
from footy_data_pipeline.bronze.bsd import client as bsd_client
from footy_data_pipeline.bronze.bsd.seasons import check_pages, select_seasons
from footy_data_pipeline.config import Config, load_config
from footy_data_pipeline.errors import PipelineError

from bsd_fakes import TOKEN, FakeApi, FakeClock, Interrupted, events, season

CONFIG = Path(__file__).resolve().parents[1] / "config" / "pipeline.toml"


def league_data():
    """League 1: 1990 (before first_season), 1992 (462 matches, 3 pages) and 2024 (380, 2 pages)
    finished, 2026 in progress. League 2: one finished season (306, 2 pages)."""
    seasons = {
        1: [season(10, 1990), season(11, 1992), season(12, 2024), season(13, 2026, current=True, end="2027-05-30")],
        2: [season(21, 2025)],
    }
    evs = {
        (1, 10): events(1, 10, 3, 1990), (1, 11): events(1, 11, 462, 1992), (1, 12): events(1, 12, 380, 2024),
        (1, 13): events(1, 13, 130, 2026) + events(1, 13, 320, 2027, status="notstarted", first_id=13_000_000),
        (2, 21): events(2, 21, 300, 2025) + events(2, 21, 6, 2025, status="canceled", first_id=21_900_000),
    }
    return {1: "League One", 2: "League Two"}, seasons, evs


# Requests for a full first run: per league a league record and a season list, then pages:
# league 1: 3 (1992) + 2 (2024); league 2: 2 (2025). The current season and 1990 are left out.
FULL_RUN = 2 + 2 + 3 + 2 + 2


@pytest.fixture
def cfg(tmp_path, monkeypatch):
    monkeypatch.setenv("BSD_API_KEY", TOKEN)
    for name in ("BSD_MAX_REQUESTS_PER_DAY", "BSD_MIN_INTERVAL_SECONDS", "BSD_MAX_WORKERS"):
        monkeypatch.delenv(name, raising=False)                       # tests set these in config
    raw = copy.deepcopy(load_config(CONFIG).raw)
    raw["bsd"].update(league_ids=[1, 2], page_size=200, min_interval_seconds=0, retry_backoff_seconds=0,
                      first_season=1992, detail_first_season=3000)    # stage 1 only; stage 2 tests set it
    return Config(raw=raw, root=tmp_path)


@pytest.fixture
def clock():
    return FakeClock()


def run(cfg, api, clock, **kw):
    return bsd.backfill(cfg, transport=api, sleep=clock.sleep, now=clock.now, **kw)


def bronze(cfg):
    return cfg.path("bsd_bronze")


def jobs(cfg):
    con = sqlite3.connect(bronze(cfg) / "state.sqlite")
    rows = {k: (s, a) for k, s, a in con.execute("SELECT key, status, attempts FROM jobs")}
    con.close()
    return rows


def requests_logged(cfg):
    con = sqlite3.connect(bronze(cfg) / "state.sqlite")
    rows = con.execute("SELECT url, http_status, error FROM requests ORDER BY request_id").fetchall()
    con.close()
    return rows


# --- the normal path ---

def test_first_run_saves_every_finished_season_in_range(cfg, clock):
    api = FakeApi(*league_data())
    r = run(cfg, api, clock)
    assert r.problems == [] and r.stopped is None and r.dead == [] and r.failed == []
    assert sorted(r.done) == ["1/11", "1/12", "2/21"]                  # not 1990, not the current season
    root = bronze(cfg)
    assert sorted(p.name for p in (root / "events/1/11").iterdir()) == ["page_0001.json", "page_0002.json", "page_0003.json"]
    assert json.loads((root / "leagues/1.json").read_text())["name"] == "League One"
    assert (root / "seasons/2.json").exists()
    assert r.requests_made == len(api.calls) == FULL_RUN == r.requests_today
    assert len(requests_logged(cfg)) == FULL_RUN
    assert jobs(cfg) == {"1/11": ("done", 0), "1/12": ("done", 0), "2/21": ("done", 0)}
    assert not list(root.rglob("*.tmp"))


def test_newest_season_is_fetched_first(cfg, clock):
    api = FakeApi(*league_data())
    run(cfg, api, clock)
    first_page = [u for u in api.calls if "/events/" in u]
    assert "season_id=21" in first_page[0]                             # 2025 before 2024 before 1992
    assert "season_id=12" in first_page[2] and "season_id=11" in first_page[-1]


def test_second_run_fetches_only_the_season_lists(cfg, clock):
    run(cfg, FakeApi(*league_data()), clock)
    api = FakeApi(*league_data())
    r = run(cfg, api, clock)
    assert r.done == [] and r.requests_made == 2                       # league records are saved: lists only
    assert all("/seasons/" in u for u in api.calls)


def test_a_season_that_finishes_is_planned_on_a_later_run(cfg, clock):
    leagues, seasons, evs = league_data()
    run(cfg, FakeApi(leagues, seasons, evs), clock)
    seasons[1][3] = season(13, 2026, end="2026-12-01")                 # no longer current, end date passed
    evs[(1, 13)] = events(1, 13, 380, 2026)
    r = run(cfg, FakeApi(leagues, seasons, evs), clock)
    assert r.done == ["1/13"]


def test_filters_by_league_and_season(cfg, clock):
    api = FakeApi(*league_data())
    r = run(cfg, api, clock, league_ids=[1], season_years=[2024])
    assert r.done == ["1/12"] and list(jobs(cfg)) == ["1/12"]
    assert not any("league_id=2" in u or "/leagues/2/" in u for u in api.calls)
    with pytest.raises(PipelineError, match="not in config"):
        run(cfg, FakeApi(*league_data()), clock, league_ids=[99])


def test_last_season_override_per_league(cfg, clock):
    cfg.raw["bsd"]["leagues"] = {"1": {"last_season": 2000}}
    r = run(cfg, FakeApi(*league_data()), clock)
    assert sorted(r.done) == ["1/11", "2/21"]


# --- files already on disk ---

def test_losing_the_state_database_costs_no_season_requests(cfg, clock):
    run(cfg, FakeApi(*league_data()), clock)
    (bronze(cfg) / "state.sqlite").unlink()
    api = FakeApi(*league_data())
    r = run(cfg, api, clock)
    assert r.done == [] and r.from_disk == {1: 2, 2: 1}
    assert r.requests_made == 2 and all("/seasons/" in u for u in api.calls)
    assert {s for s, _ in jobs(cfg).values()} == {"done"}


def test_a_saved_season_that_fails_its_checks_is_fetched_again(cfg, clock):
    run(cfg, FakeApi(*league_data()), clock)
    (bronze(cfg) / "state.sqlite").unlink()
    (bronze(cfg) / "events/1/12/page_0002.json").unlink()              # half a season on disk
    r = run(cfg, FakeApi(*league_data()), clock)
    assert r.done == ["1/12"] and r.from_disk == {1: 1, 2: 1}


# --- failures ---

def fail_once(match, status):
    """A fail() that answers `status` the first time a URL containing `match` is requested."""
    seen = []

    def fail(url, n):
        if match in url and not seen:
            seen.append(n)
            return status
        return None
    return fail


def test_a_server_error_is_retried_later_in_the_same_run(cfg, clock):
    api = FakeApi(*league_data(), fail=fail_once("season_id=12", 503))
    r = run(cfg, api, clock)
    assert sorted(r.done) == ["1/11", "1/12", "2/21"] and r.failed == ["1/12: HTTP 503: {\"error\": \"simulated\"}"]
    assert jobs(cfg)["1/12"] == ("done", 0)
    assert any(s >= 60 for s in clock.slept)                           # waited for the 1-minute retry
    assert r.requests_made == FULL_RUN + 1 and r.failed_requests == 1


def test_a_season_that_keeps_failing_ends_dead_and_the_rest_carries_on(cfg, clock):
    cfg.raw["bsd"]["max_wait_seconds"] = 100_000                      # let the run wait out every retry
    api = FakeApi(*league_data(), fail=lambda url, n: OSError("connection reset") if "season_id=12" in url else None)
    r = run(cfg, api, clock)
    assert sorted(r.done) == ["1/11", "2/21"]
    assert jobs(cfg)["1/12"] == ("dead", 5) and len(api.season_calls(12)) == 5
    assert len(r.dead) == 1 and "network error: connection reset" in r.dead[0]
    # waits between attempts follow retry_delay_minutes: 1, 10, 60, 360 (+1 s each)
    assert [round(s / 60) for s in clock.slept] == [1, 10, 60, 360]


def test_failed_jobs_wait_for_a_later_run_when_the_retry_is_far_off(cfg, clock):
    cfg.raw["bsd"]["retry_delay_minutes"] = [30]                      # beyond max_wait_seconds (300)
    r = run(cfg, FakeApi(*league_data(), fail=fail_once("season_id=12", 500)), clock)
    assert jobs(cfg)["1/12"] == ("failed", 1) and "1/12" not in r.done
    clock.t += timedelta(minutes=10)
    assert run(cfg, FakeApi(*league_data()), clock).done == []         # not due yet
    clock.t += timedelta(minutes=30)
    assert run(cfg, FakeApi(*league_data()), clock).done == ["1/12"]


def test_not_found_is_dead_straight_away(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: 404 if "season_id=11" in url else None)
    r = run(cfg, api, clock)
    assert jobs(cfg)["1/11"] == ("dead", 1) and len(api.season_calls(11)) == 1
    assert sorted(r.done) == ["1/12", "2/21"]


def test_retry_dead_makes_them_pending_again(cfg, clock):
    run(cfg, FakeApi(*league_data(), fail=lambda url, n: 404 if "season_id=11" in url else None), clock)
    assert bsd.retry_dead(cfg, kind="season") == 1
    assert jobs(cfg)["1/11"] == ("pending", 0)
    assert run(cfg, FakeApi(*league_data()), clock).done == ["1/11"]


def test_unknown_status_in_a_finished_season_is_dead_with_a_clear_message(cfg, clock):
    leagues, seasons, evs = league_data()
    evs[(1, 12)][5]["status"] = "awarded"
    evs[(1, 12)][6]["status"] = "notstarted"
    api = FakeApi(leagues, seasons, evs)
    r = run(cfg, api, clock)
    assert jobs(cfg)["1/12"] == ("dead", 1) and len(api.season_calls(12)) == 2   # fetched once, not retried
    assert "awarded (1), notstarted (1)" in r.dead[0] and "[bsd.statuses]" in r.dead[0]
    assert not (bronze(cfg) / "events/1/12").exists()                 # not saved


def test_void_statuses_are_accepted(cfg, clock):
    r = run(cfg, FakeApi(*league_data()), clock)
    assert "2/21" in r.done                                            # holds 6 canceled matches
    report = bsd.status(cfg, now=clock.now)
    two = report.leagues[1]
    assert (two.n_matches, two.n_played, two.other_statuses) == (306, 300, {"canceled": 6})


def test_unstable_paging_is_retried_not_saved(cfg, clock):
    leagues, seasons, evs = league_data()
    evs[(1, 12)][300] = dict(evs[(1, 12)][0])                          # same id on both pages
    r = run(cfg, FakeApi(leagues, seasons, evs), clock)
    assert jobs(cfg)["1/12"][0] == "failed" and "repeated across pages" in r.failed[0]
    assert not (bronze(cfg) / "events/1/12").exists()


def test_check_pages_sorts_problems_into_transient_and_permanent(cfg):
    settings = bsd.Settings.from_config(cfg)
    page = lambda evs, count: {"count": count, "results": evs}
    good = check_pages([page(events(1, 5, 3, 2020), 3)], 1, 5, settings)
    assert good.ok and good.n_matches == 3 and good.statuses == {"finished": 3}
    changed = check_pages([page(events(1, 5, 2, 2020), 4), page(events(1, 5, 2, 2020, first_id=7), 5)], 1, 5, settings)
    assert changed.transient and not changed.permanent
    foreign = check_pages([page(events(1, 6, 3, 2020), 3)], 1, 5, settings)
    assert foreign.permanent and "another league or season" in foreign.permanent[0]
    empty = check_pages([page([], 0)], 1, 5, settings)
    assert empty.permanent == ["no matches, but the season is finished"]


# --- the planner's own requests ---

def test_a_wrong_league_id_stops_the_run_naming_it(cfg, clock):
    cfg.raw["bsd"]["league_ids"] = [1, 99]
    with pytest.raises(PipelineError, match="league 99: the API has no such league"):
        run(cfg, FakeApi(*league_data()), clock)


def test_a_league_whose_season_list_keeps_failing_is_skipped_and_reported(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: 502 if "/leagues/2/seasons/" in url else None)
    r = run(cfg, api, clock)
    assert sorted(r.done) == ["1/11", "1/12"]
    assert len(r.problems) == 1 and r.problems[0].startswith("league 2: skipped this run")
    assert sum("/leagues/2/seasons/" in u for u in api.calls) == 4    # 1 + max_retries


def test_the_league_record_is_fetched_once(cfg, clock):
    run(cfg, FakeApi(*league_data()), clock)
    api = FakeApi(*league_data())
    run(cfg, api, clock)
    assert not any(re.search(r"/leagues/\d+/$", u) for u in api.calls)


# --- stopping ---

def test_the_daily_budget_is_shared_across_runs_and_resets_at_midnight_utc(cfg, clock):
    cfg.raw["bsd"]["max_requests_per_day"] = 6
    r = run(cfg, FakeApi(*league_data()), clock)
    assert r.stopped and "today's request budget is used up (6 of 6" in r.stopped
    assert r.requests_made == 6
    api = FakeApi(*league_data())
    r = run(cfg, api, clock)                                           # same UTC day
    assert r.stopped and api.calls == []
    clock.t = clock.t.replace(hour=23, minute=59)
    assert run(cfg, FakeApi(*league_data()), clock).requests_made == 0
    clock.t += timedelta(minutes=2)                                    # past midnight UTC: 6 more
    r = run(cfg, FakeApi(*league_data()), clock)
    assert r.requests_made == 6 and r.done == ["1/12"]                 # 2 season lists + 2 pages; 1992 cut short
    clock.t += timedelta(days=1)
    r = run(cfg, FakeApi(*league_data()), clock)
    assert r.stopped is None and r.done == ["1/11"]
    assert {s for s, _ in jobs(cfg).values()} == {"done"}


def test_max_requests_caps_one_run(cfg, clock):
    r = run(cfg, FakeApi(*league_data()), clock, max_requests=5)
    assert r.stopped and "--max-requests" in r.stopped and r.requests_made == 5
    assert not list(bronze(cfg).rglob("*.tmp"))


def test_daily_quota_429_stops_cleanly_and_the_next_run_continues(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: 429 if n == 6 else None)   # 2nd page of 2024
    r = run(cfg, api, clock)
    assert r.stopped and "daily request allowance is used up" in r.stopped
    assert r.done == ["2/21"] and jobs(cfg)["1/12"] == ("pending", 0)
    assert not (bronze(cfg) / "events/1/12").exists() and not list(bronze(cfg).rglob("*.tmp"))
    assert sorted(run(cfg, FakeApi(*league_data()), clock).done) == ["1/11", "1/12"]


def test_short_429_retry_after_is_waited_out(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: (429, {"retry-after": "30"}) if n == 6 else None)
    r = run(cfg, api, clock)
    assert r.stopped is None and sorted(r.done) == ["1/11", "1/12", "2/21"]
    assert 30 in clock.slept and r.requests_made == FULL_RUN + 1


def test_long_429_retry_after_stops_the_run(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: (429, {"retry-after": "3600"}) if n == 6 else None)
    r = run(cfg, api, clock)
    assert r.stopped and 3600 not in clock.slept


def test_bad_token_stops_with_a_clear_message_that_never_shows_the_token(cfg, clock):
    with pytest.raises(PipelineError) as e:
        run(cfg, FakeApi(*league_data(), fail=lambda url, n: 401), clock)
    assert "BSD_API_KEY" in str(e.value) and TOKEN not in str(e.value)


def test_missing_token(cfg, clock, monkeypatch):
    monkeypatch.delenv("BSD_API_KEY")
    with pytest.raises(PipelineError, match="set the environment variable BSD_API_KEY"):
        run(cfg, FakeApi(*league_data()), clock)


def test_a_crash_mid_season_leaves_no_partial_files_and_the_next_run_redoes_only_that_season(cfg, clock):
    api = FakeApi(*league_data(), fail=lambda url, n: Interrupted() if n == 6 else None)
    with pytest.raises(Interrupted):
        run(cfg, api, clock)
    assert jobs(cfg) == {"1/11": ("pending", 0), "1/12": ("pending", 0), "2/21": ("done", 0)}
    assert not (bronze(cfg) / "events/1/12").exists() and not list(bronze(cfg).rglob("*.tmp"))
    api = FakeApi(*league_data())
    r = run(cfg, api, clock)                                           # the lock was released
    assert sorted(r.done) == ["1/11", "1/12"] and r.requests_made == 2 + 3 + 2


# --- the lock ---

def test_a_second_run_while_one_holds_the_lock_exits_with_a_message(cfg, clock):
    path = bronze(cfg) / "ingest.lock"
    path.parent.mkdir(parents=True)
    with open(path, "a+") as f:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(PipelineError, match="another ingest run is active"):
            run(cfg, FakeApi(*league_data()), clock)


def test_a_lock_file_left_behind_by_a_dead_run_does_not_block(cfg, clock):
    path = bronze(cfg) / "ingest.lock"
    path.parent.mkdir(parents=True)
    path.write_text("12345\n")                                         # nobody holds it
    assert len(run(cfg, FakeApi(*league_data()), clock).done) == 3


# --- the token and logging ---

def test_the_token_is_never_written_anywhere(cfg, clock, caplog):
    caplog.set_level("DEBUG", logger="footy_data_pipeline")
    run(cfg, FakeApi(*league_data(), fail=lambda url, n: 503 if n == 4 else None), clock)
    for p in bronze(cfg).rglob("*"):
        if p.is_file():
            assert TOKEN.encode() not in p.read_bytes(), p
    assert TOKEN not in caplog.text


def test_log_shows_progress_and_every_request(cfg, clock, caplog):
    caplog.set_level("DEBUG", logger="footy_data_pipeline")
    api = FakeApi(*league_data())
    run(cfg, api, clock)
    text = caplog.text
    assert "league 1 League One: 2 finished season(s) in range (1992/93 to 2024/25); 2 new job(s), 0 of them already on disk" in text
    assert "league 1 1992/93 (season 11): saved 462 matches in 3 page(s): finished 462" in text
    assert text.count("GET https://") == len(api.calls)


# --- status ---

def test_status_reports_seasons_gaps_matches_and_problem_jobs(cfg, clock):
    leagues, seasons, evs = league_data()
    seasons[1].insert(2, season(14, 1994))                             # 1993 missing from the API's list
    evs[(1, 14)] = events(1, 14, 10, 1994)
    run(cfg, FakeApi(leagues, seasons, evs, fail=lambda url, n: 404 if "season_id=14" in url else None), clock)
    report = bsd.status(cfg, now=clock.now)
    one = report.leagues[0]
    assert one.name == "League One" and one.jobs == {"done": 2, "pending": 0, "failed": 0, "dead": 1}
    assert (one.first, one.last) == ("1992/93", "2024/25")
    assert one.gaps[:2] == ["1993/94", "1995/96"] and "1994/95" not in one.gaps   # 1994 is listed, just dead
    assert (one.n_matches, one.n_played) == (842, 842)
    assert [j.key for j in report.problem_jobs] == ["1/14"] and report.requests_today == FULL_RUN + 1


def test_status_before_any_run(cfg):
    assert bsd.status(cfg) is None


# --- pieces ---

def test_select_seasons_reports_undated_ones_and_keeps_finished_in_range():
    data = {"count": 3, "seasons": [season(1, 2000), {"id": 2, "name": "?", "year": None, "start_date": None},
                                    season(3, 2026, current=True)]}
    chosen, problems = select_seasons(7, data, 1992, None, datetime(2026, 12, 10).date())
    assert [s["id"] for s in chosen] == [1]
    assert problems and "no year or start date" in problems[0]


@pytest.mark.parametrize("start,label", [(1992, "1992/93"), (1999, "1999/00"), (2000, "2000/01"), (2026, "2026/27")])
def test_season_label_uses_the_real_start_year(start, label):
    assert bsd.season_label(start) == label


def test_settings_reject_a_status_both_played_and_void(cfg):
    cfg.raw["bsd"]["statuses"] = {"played": ["finished"], "void": ["finished"]}
    with pytest.raises(PipelineError, match="both played and void"):
        bsd.Settings.from_config(cfg)


def test_the_daily_budget_comes_from_config_unless_the_environment_overrides_it(cfg, clock, monkeypatch):
    assert bsd.Settings.from_config(cfg).max_requests_per_day == cfg.raw["bsd"]["max_requests_per_day"]
    monkeypatch.setenv("BSD_MAX_REQUESTS_PER_DAY", " 6 ")
    assert bsd.Settings.from_config(cfg).max_requests_per_day == 6
    r = run(cfg, FakeApi(*league_data()), clock)
    assert r.stopped and "(6 of 6" in r.stopped and r.requests_made == 6


@pytest.mark.parametrize("value", ["lots", "0", "-5", "7.5"])
def test_a_bad_daily_budget_in_the_environment_stops_with_a_clear_message(cfg, monkeypatch, value):
    monkeypatch.setenv("BSD_MAX_REQUESTS_PER_DAY", value)
    with pytest.raises(PipelineError, match=f"environment variable BSD_MAX_REQUESTS_PER_DAY must be a positive "
                                            f"whole number, got '{value}'"):
        bsd.Settings.from_config(cfg)


def test_a_bad_daily_budget_in_config_stops_with_a_clear_message(cfg):
    cfg.raw["bsd"]["max_requests_per_day"] = 0
    with pytest.raises(PipelineError, match=r"\[bsd\].max_requests_per_day must be a positive whole number"):
        bsd.Settings.from_config(cfg)


@pytest.mark.parametrize("value,seconds", [("30", 30.0), (None, None), ("Wed, 21 Oct 2026 07:28:00 GMT", None)])
def test_retry_after(value, seconds):
    assert bsd_client.retry_after_seconds({"retry-after": value} if value else {}) == seconds
