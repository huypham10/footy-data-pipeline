"""Backfill of finished seasons: planner + runner over the job table.

Design: docs/design/bsd_bronze_backfill.md.

A run:
  take the lock
  plan stage 1: per league, fetch the league record (once) and the season list (every run);
                add a season job per finished season in range
  run due season jobs, newest season first
  plan stage 2: for each saved season from detail_first_season on, add a job per played match
                and match-detail kind ([bsd.detail_endpoints])
  run due match jobs, newest season first
  stop when nothing is due (waiting out a retry due within max_wait_seconds), or the budget is
  used up, or the API's daily quota is (429), or on a bad token (401/403)

A newly planned job whose file is already on disk and passes the job's checks is marked done
without a request, so losing state.sqlite costs nothing.

Bronze layout (`paths.bsd_bronze`), raw responses exactly as received:
  state.sqlite                                   jobs and requests (state.py)
  ingest.lock                                    held with an OS lock while a run is active
  leagues/<league>.json                          league record
  seasons/<league>.json                          season list (replaced every run)
  events/<league>/<season>/page_NNNN.json        a season's match list, page by page
  <kind>/<league>/<season>/<event_id>.json       one match's stats / player_stats / incidents

Logging (logger "footy_data_pipeline.bronze.bsd"): INFO for leagues planned, seasons saved and
match-detail progress, WARNING for failures, retries and stops, DEBUG for every request.

Data licence (sports.bzzoiro.com/docs/api-license/): storing and analysing the data and
publishing what is derived from it is allowed; redistributing the raw data is not. Keep these
files private.
"""
from __future__ import annotations

import json
import logging
import os
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Callable

from ...config import Config
from ...errors import PipelineError
from .client import (DETAIL_KINDS, Client, RequestFailed, Settings, StopRun, Transport, read_token,
                     urllib_transport, utc_now)
from .matches import DATA, EMPTY, check_saved_detail, fetch_detail
from .seasons import (check_saved_season, fetch_season, saved_events, season_label, select_seasons,
                      start_year)
from .state import DEAD, DONE, FAILED, PENDING, Job, State, run_lock

log = logging.getLogger("footy_data_pipeline.bronze.bsd")

STATE_FILE = "state.sqlite"
LOCK_FILE = "ingest.lock"
SEASON = "season"
PROGRESS_EVERY = 500          # log a match-detail progress line every this many jobs


def write_bytes_atomic(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def league_name(root: Path, league_id: int) -> str:
    try:
        return json.loads((root / "leagues" / f"{league_id}.json").read_bytes()).get("name") or "?"
    except (OSError, json.JSONDecodeError):
        return "?"


@dataclass
class DetailOutcome:
    """Match-detail jobs this run. Counters are keyed by (league_id, kind)."""
    new_jobs: Counter = field(default_factory=Counter)
    from_disk: Counter = field(default_factory=Counter)
    done: Counter = field(default_factory=Counter)               # fetched this run, data or empty
    empty: Counter = field(default_factory=Counter)              # of those, empty
    failed: list[str] = field(default_factory=list)              # "kind key: error", retried later
    dead: list[str] = field(default_factory=list)                # "kind key: error", needs a look


@dataclass
class BackfillResult:
    leagues: dict[int, str] = field(default_factory=dict)        # planned this run: id -> name
    new_jobs: Counter = field(default_factory=Counter)           # league -> season jobs added
    from_disk: Counter = field(default_factory=Counter)          # league -> of those, already on disk
    done: list[str] = field(default_factory=list)                # season job keys fetched this run
    failed: list[str] = field(default_factory=list)              # "key: error", retried later
    dead: list[str] = field(default_factory=list)                # "key: error", needs a look
    detail: DetailOutcome = field(default_factory=DetailOutcome)
    problems: list[str] = field(default_factory=list)            # planner problems (e.g. league skipped)
    stopped: str | None = None                                   # why the run stopped early
    requests_made: int = 0
    failed_requests: int = 0
    requests_today: int = 0


def check_filters(settings: Settings, league_ids, season_years) -> tuple[list[int], list[int]]:
    leagues = list(league_ids or settings.league_ids)
    unknown = sorted(set(leagues) - set(settings.league_ids))
    if unknown:
        raise PipelineError(f"league ids not in config [bsd].league_ids: {unknown}")
    return leagues, sorted(season_years or [])


def backfill(cfg: Config, league_ids: list[int] | None = None, season_years: list[int] | None = None,
             max_requests: int | None = None, transport: Transport = urllib_transport,
             sleep: Callable[[float], None] = time.sleep, now: Callable[[], datetime] = utc_now) -> BackfillResult:
    settings = Settings.from_config(cfg)
    token = read_token(settings)
    leagues, years = check_filters(settings, league_ids, season_years)
    root = cfg.path("bsd_bronze")
    result = BackfillResult()
    with run_lock(root / LOCK_FILE):
        state = State(root / STATE_FILE)
        client = Client(settings, token, state, transport=transport, sleep=sleep, now=now, max_requests=max_requests)
        log.info("backfill: leagues %s, seasons %s, match detail (%s) for those from %s on, budget %s requests a day%s, into %s",
                 leagues, ", ".join(season_label(y) for y in years) if years else f"from {season_label(settings.first_season)}",
                 ", ".join(settings.detail_endpoints) or "none", season_label(settings.detail_first_season),
                 f"{settings.max_requests_per_day:,}", f", at most {max_requests} this run" if max_requests else "", root)
        try:
            plan_seasons(client, state, settings, root, leagues, years, now, result)
            run_jobs(state, settings, (SEASON,), leagues, years, sleep, now,
                     lambda job: run_season_job(client, state, settings, root, job, now, result))
            if settings.detail_endpoints:
                plan_matches(state, settings, root, leagues, years, now, result)
                progress = Counter()
                run_jobs(state, settings, tuple(settings.detail_endpoints), leagues, years, sleep, now,
                         lambda job: run_match_job(client, state, settings, root, job, now, result, progress))
        except StopRun as e:
            result.stopped = str(e)
            log.warning("stopped early: %s", e)
        finally:
            result.requests_made, result.failed_requests = client.requests_made, client.failed_requests
            result.requests_today = state.requests_today(now())
            state.close()
            d = result.detail
            log.info("backfill finished: %d season(s) saved, %d match-detail file(s) saved (%d empty), "
                     "%d failed (retried later), %d dead, %d request(s) this run (%d failed), %d today",
                     len(result.done), sum(d.done.values()), sum(d.empty.values()),
                     len(result.failed) + len(d.failed), len(result.dead) + len(d.dead),
                     result.requests_made, result.failed_requests, result.requests_today)
    return result


# --- planner ---------------------------------------------------------------------------

def plan_seasons(client: Client, state: State, settings: Settings, root: Path, leagues: list[int],
                 years: list[int], now: Callable[[], datetime], result: BackfillResult) -> None:
    today = now().date()
    for league_id in leagues:
        try:
            league_file = root / "leagues" / f"{league_id}.json"
            if not league_file.exists():
                body, _ = client.get_json_retrying(f"/api/v2/leagues/{league_id}/")
                write_bytes_atomic(league_file, body)
            body, season_list = client.get_json_retrying(f"/api/v2/leagues/{league_id}/seasons/")
            write_bytes_atomic(root / "seasons" / f"{league_id}.json", body)
        except RequestFailed as e:
            if e.status == 404:
                raise PipelineError(f"league {league_id}: the API has no such league ({e}); "
                                    f"check [bsd].league_ids in config") from None
            problem = f"league {league_id}: skipped this run, its league record or season list failed: {e}"
            result.problems.append(problem)
            log.warning(problem)
            continue

        result.leagues[league_id] = name = league_name(root, league_id)
        seasons, problems = select_seasons(league_id, season_list, settings.first_season,
                                           settings.last_season_for(league_id), today)
        for p in problems:
            log.warning(p)
        result.problems += problems
        if years:
            seasons = [s for s in seasons if start_year(s) in years]
        for s in seasons:
            season_id = int(s["id"])
            job = state.add_job(SEASON, f"{league_id}/{season_id}", league_id, season_id, start_year(s))
            if job is None:
                continue
            result.new_jobs[league_id] += 1
            saved = check_saved_season(root, league_id, season_id, settings)
            if saved is not None and saved.ok:
                state.mark_done(job, saved.result_json(), now())
                result.from_disk[league_id] += 1
        span = f" ({season_label(start_year(seasons[0]))} to {season_label(start_year(seasons[-1]))})" if seasons else ""
        log.info("league %d %s: %d finished season(s) in range%s; %d new job(s), %d of them already on disk",
                 league_id, name, len(seasons), span, result.new_jobs[league_id], result.from_disk[league_id])


def plan_matches(state: State, settings: Settings, root: Path, leagues: list[int], years: list[int],
                 now: Callable[[], datetime], result: BackfillResult) -> None:
    """A job per played match and detail kind, for every saved season in the detail range.
    Reads only saved files; makes no requests."""
    kinds = tuple(settings.detail_endpoints)
    d = result.detail
    for league_id in leagues:
        first = settings.detail_first_season_for(league_id)
        seasons = [j for j in state.jobs(SEASON, league_id)
                   if j.status == DONE and j.season_year >= first and (not years or j.season_year in years)]
        planned = []
        for season in seasons:
            statuses = json.loads(season.result)["statuses"]
            n_played = sum(n for s, n in statuses.items() if s in settings.played_statuses)
            if state.count_jobs(kinds, league_id, season.season_id) >= n_played * len(kinds):
                continue                  # planned on an earlier run
            played = [e for e in saved_events(root, league_id, season.season_id)
                      if e.get("status") in settings.played_statuses]
            added = state.add_jobs([(kind, f"{league_id}/{season.season_id}/{e['id']}", league_id, season.season_id,
                                     season.season_year, int(e["id"])) for e in played for kind in kinds])
            on_disk = [(job, r) for job in added
                       if (r := check_saved_detail(root, job.kind, league_id, season.season_id, job.event_id))]
            state.mark_done_many(on_disk, now())
            if added:
                planned.append(season.season_year)
            for job in added:
                d.new_jobs[league_id, job.kind] += 1
            for job, _ in on_disk:
                d.from_disk[league_id, job.kind] += 1
        if planned:
            log.info("league %d: %d match-detail job(s) planned for %d season(s) (%s), %d of them already on disk",
                     league_id, sum(d.new_jobs[league_id, k] for k in kinds), len(planned),
                     ", ".join(season_label(y) for y in sorted(planned)),
                     sum(d.from_disk[league_id, k] for k in kinds))


# --- runner ----------------------------------------------------------------------------

def run_jobs(state: State, settings: Settings, kinds: tuple[str, ...], leagues: list[int], years: list[int],
             sleep: Callable[[float], None], now: Callable[[], datetime], execute: Callable[[Job], None]) -> None:
    """Run due jobs of these kinds until none is due, waiting for a retry due within
    max_wait_seconds instead of ending."""
    while True:
        job = state.next_due(kinds, now(), leagues, years)
        if job is None:
            retry_at = state.next_retry_at(kinds, leagues, years)
            wait = (retry_at - now()).total_seconds() if retry_at else None
            if wait is not None and wait <= settings.max_wait_seconds:
                log.info("waiting %.0fs for a failed job to be due again", max(wait, 0))
                sleep(max(wait, 0) + 1)
                continue
            return
        execute(job)


def run_season_job(client: Client, state: State, settings: Settings, root: Path, job: Job,
                   now: Callable[[], datetime], result: BackfillResult) -> None:
    label = f"league {job.league_id} {season_label(job.season_year)} (season {job.season_id})"
    client.job_id = job.job_id
    try:
        check = fetch_season(client, settings, root, job.league_id, job.season_id)
    except RequestFailed as e:
        record_failure(state, settings, job, label, e.reason, now, result.failed, result.dead, dead=not e.retryable)
        return
    finally:
        client.job_id = None
    if check.ok:
        state.mark_done(job, check.result_json(), now())
        result.done.append(job.key)
        log.info("  %s: saved %d matches in %d page(s): %s", label, check.n_matches, check.n_pages,
                 ", ".join(f"{s} {n}" for s, n in check.statuses.items()))
    else:
        record_failure(state, settings, job, label, "; ".join(check.permanent + check.transient), now,
                       result.failed, result.dead, dead=bool(check.permanent))


def run_match_job(client: Client, state: State, settings: Settings, root: Path, job: Job,
                  now: Callable[[], datetime], result: BackfillResult, progress: Counter) -> None:
    d = result.detail
    label = f"{job.kind} league {job.league_id} {season_label(job.season_year)} event {job.event_id}"
    client.job_id = job.job_id
    try:
        outcome = fetch_detail(client, settings, root, job.kind, job.league_id, job.season_id, job.event_id)
    except RequestFailed as e:
        record_failure(state, settings, job, label, e.reason, now, d.failed, d.dead, dead=not e.retryable,
                       prefix=f"{job.kind} ")
        return
    finally:
        client.job_id = None
    state.mark_done(job, outcome, now())
    d.done[job.league_id, job.kind] += 1
    if outcome == EMPTY:
        d.empty[job.league_id, job.kind] += 1
    progress["n"] += 1
    if progress["n"] % PROGRESS_EVERY == 0:
        log.info("  match detail: %d file(s) saved this run (%d empty); now at league %d %s",
                 progress["n"], sum(d.empty.values()), job.league_id, season_label(job.season_year))


def record_failure(state: State, settings: Settings, job: Job, label: str, error: str,
                   now: Callable[[], datetime], failed_out: list[str], dead_out: list[str], dead: bool,
                   prefix: str = "") -> None:
    """Mark a job failed (retried later) or dead, and list it in this run's result."""
    status = state.mark_failed(job, error, now(), settings.retry_delay_minutes, settings.max_attempts, dead=dead)
    if status == DEAD:
        dead_out.append(f"{prefix}{job.key}: {error}")
        log.warning("  %s: dead after %d attempt(s), not retried automatically: %s", label, job.attempts + 1, error)
    else:
        failed_out.append(f"{prefix}{job.key}: {error}")
        log.warning("  %s: failed (attempt %d of %d), retried later: %s", label, job.attempts + 1,
                    settings.max_attempts, error)


# --- status ----------------------------------------------------------------------------

@dataclass(frozen=True)
class DetailStatus:
    done: int                         # data + empty
    empty: int
    pending: int
    failed: int
    dead: int
    first_with_data: str | None       # label of the earliest season with a non-empty response


@dataclass(frozen=True)
class LeagueStatus:
    league_id: int
    name: str
    jobs: dict[str, int]              # season jobs by status
    first: str | None                 # label of the earliest saved season
    last: str | None
    gaps: list[str]                   # start years between first and last that the API doesn't list
    n_matches: int
    n_played: int
    other_statuses: dict[str, int]    # every non-played status, most first
    detail_from: str                  # label of detail_first_season for this league
    detail: dict[str, DetailStatus]   # per match-detail kind with any jobs


def league_status(state: State, root: Path, settings: Settings, league_id: int) -> LeagueStatus:
    jobs = state.jobs(SEASON, league_id)
    by_status = Counter(j.status for j in jobs)
    done = [j for j in jobs if j.status == DONE]
    statuses: Counter = Counter()
    for j in done:
        statuses.update(json.loads(j.result)["statuses"])
    years = sorted(j.season_year for j in done)
    listed = {j.season_year for j in jobs}
    played = sum(n for s, n in statuses.items() if s in settings.played_statuses)

    rows = state.detail_summary(league_id)
    detail = {}
    for kind in DETAIL_KINDS:
        mine = [r for r in rows if r["kind"] == kind]
        if not mine:
            continue
        n = lambda status, result=None: sum(r["n"] for r in mine if r["status"] == status
                                            and (result is None or r["result"] == result))
        with_data = [r["first_year"] for r in mine if r["status"] == DONE and r["result"] == DATA]
        detail[kind] = DetailStatus(done=n(DONE), empty=n(DONE, EMPTY), pending=n(PENDING), failed=n(FAILED),
                                    dead=n(DEAD), first_with_data=season_label(min(with_data)) if with_data else None)
    return LeagueStatus(
        league_id=league_id, name=league_name(root, league_id),
        jobs={s: by_status.get(s, 0) for s in (DONE, PENDING, FAILED, DEAD)},
        first=season_label(years[0]) if years else None,
        last=season_label(years[-1]) if years else None,
        gaps=[season_label(y) for y in range(years[0], years[-1] + 1) if y not in listed] if years else [],
        n_matches=sum(statuses.values()), n_played=played,
        other_statuses={s: n for s, n in sorted(statuses.items(), key=lambda kv: (-kv[1], kv[0]))
                        if s not in settings.played_statuses},
        detail_from=season_label(settings.detail_first_season_for(league_id)),
        detail=detail,
    )


@dataclass(frozen=True)
class StatusReport:
    leagues: list[LeagueStatus]
    requests_today: int
    max_requests_per_day: int
    problem_jobs: list[Job]           # failed and dead, with their last error


def status(cfg: Config, now: Callable[[], datetime] = utc_now) -> StatusReport | None:
    """What is on file and what is left, from the state database. None if nothing has run yet."""
    settings = Settings.from_config(cfg)
    root = cfg.path("bsd_bronze")
    if not (root / STATE_FILE).exists():
        return None
    state = State(root / STATE_FILE)
    try:
        return StatusReport(
            leagues=[league_status(state, root, settings, lid) for lid in settings.league_ids],
            requests_today=state.requests_today(now()),
            max_requests_per_day=settings.max_requests_per_day,
            problem_jobs=[j for j in state.jobs() if j.status in (FAILED, DEAD)],
        )
    finally:
        state.close()


def retry_dead(cfg: Config, kind: str | None = None) -> int:
    root = cfg.path("bsd_bronze")
    if not (root / STATE_FILE).exists():
        return 0
    with run_lock(root / LOCK_FILE):
        state = State(root / STATE_FILE)
        try:
            return state.retry_dead(kind)
        finally:
            state.close()
