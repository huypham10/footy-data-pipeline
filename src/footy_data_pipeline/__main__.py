"""Command line entry point: python -m footy_data_pipeline <stage> [--config PATH]"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from . import gold, silver
from .bronze import bsd
from .config import load_config
from .errors import PipelineError, examples


ENV_FILE = ".env"


def load_env_file(root: Path) -> bool:
    """Load <project root>/.env into the environment, if the file exists. Variables already
    set win (override=False), so a machine's real environment (e.g. production secrets) is
    never replaced by a file. Only the command line does this: library code and tests read
    os.environ and never depend on a local .env. Returns whether a file was loaded."""
    path = root / ENV_FILE
    return load_dotenv(path, override=False) if path.is_file() else False


LOG_FORMAT = "%(asctime)s %(levelname)-7s %(message)s"


def setup_logging(log_dir: Path, stage: str, verbose: bool = False) -> Path:
    """Log to the screen (INFO, or DEBUG with --verbose) and to a new file per run in log_dir
    (always DEBUG, i.e. every request). Returns the log file path."""
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"{stage}_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.log"
    root = logging.getLogger("footy_data_pipeline")
    root.setLevel(logging.DEBUG)
    root.handlers.clear()
    screen = logging.StreamHandler()
    screen.setLevel(logging.DEBUG if verbose else logging.INFO)
    screen.setFormatter(logging.Formatter("%(asctime)s %(message)s", "%H:%M:%S"))
    file = logging.FileHandler(path, encoding="utf-8")
    file.setLevel(logging.DEBUG)
    file.setFormatter(logging.Formatter(LOG_FORMAT))
    root.addHandler(screen)
    root.addHandler(file)
    return path


def _print_written(paths, cfg) -> None:
    print("written:")
    for p in paths.values():
        print(f"  {p.relative_to(cfg.root)}")


def run_silver(cfg, args) -> None:
    result = silver.build(cfg, full_refresh=args.full_refresh)
    paths = silver.write(result, cfg)

    print(f"sources parsed: {', '.join(result.parsed) or 'none'}"
          f" | reused unchanged: {', '.join(result.reused) or 'none'}\n")
    m = result.matches
    per_season = m.groupby("season_end_year").agg(
        matches=("status", "size"),
        played=("status", lambda x: int((x == silver.PLAYED).sum())),
        teams=("home_team_raw", "nunique"),
        first=("match_date", "min"),
        last=("match_date", "max"),
        source=("source_id", "first"),
    )
    print(f"silver: {len(m)} matches, {per_season.shape[0]} seasons "
          f"({per_season.index.min()}-{per_season.index.max()})")
    print(per_season.assign(first=per_season["first"].dt.date, last=per_season["last"].dt.date).to_string())

    print(f"\npoint adjustments: {len(result.adjustments)}")
    print(result.adjustments[["season_end_year", "team_raw", "points", "effective_date", "date_precision"]]
          .assign(effective_date=lambda d: d["effective_date"].dt.date).to_string(index=False))
    _print_written(paths, cfg)


def run_gold(cfg, args) -> None:
    result = gold.build(cfg)
    paths = gold.write(result, cfg)
    t = result.tables
    name_of = dict(zip(t["dim_team"]["team_id"], t["dim_team"]["canonical_name"]))

    a = result.aliases
    print(f"gold / team identity: {a['team_id'].nunique()} teams from {len(a)} raw names")
    multi = a.groupby("team_id").filter(lambda g: len(g) > 1)
    if not multi.empty:
        print("names merged into one team:")
        print(multi[["team_id", "canonical_name", "raw_name", "match_method", "matched_to"]].to_string(index=False))

    print("\ntables:")
    for name in gold.TABLE_ORDER:
        print(f"  {name:<24} {len(t[name]):>6} rows")

    s = t["dim_season"]
    by_rule = s[s["relegation_basis"] == gold.RULE]["label"].tolist()
    print(f"\nrelegation check: computed zone = teams missing next season in all "
          f"{(s['relegation_basis'] == gold.MEMBERSHIP).sum()} seasons that have a next season"
          + (f"; {', '.join(by_rule)} uses the configured bottom-N" if by_rule else ""))
    for r in s[~s["is_complete"]].itertuples():
        print(f"in progress: {r.label}, {r.n_matches_played} of {r.n_teams * (r.n_teams - 1)} matches played "
              f"(last {r.last_played_date.date()}); relegation unknown until it ends")

    adj = t["fact_points_adjustment"].rename(columns={"points": "adjustment"}).merge(
        t["fact_final_standing"][["season_id", "team_id", "position", "position_onpitch", "points_onpitch", "points"]],
        on=["season_id", "team_id"])
    print("\npoint adjustments:")
    print(adj.assign(team=adj["team_id"].map(name_of), effective_date=adj["effective_date"].dt.date)[
        ["season_id", "team", "adjustment", "effective_date", "applied_team_match_number",
         "points_onpitch", "points", "position_onpitch", "position"]
    ].to_string(index=False))
    _print_written(paths, cfg)


MAX_LISTED = 20       # failed/dead jobs listed on screen; the rest are counted


def _print_league(s: bsd.LeagueStatus) -> None:
    j = s.jobs
    total = sum(j.values())
    print(f"{s.name} (league id {s.league_id})")
    if not total:
        print("  seasons: none planned yet")
        return
    left = ", ".join(f"{n} {status}" for status, n in j.items() if status != "done" and n)
    span = f", {s.first} to {s.last}" if s.first else ""
    gaps = (f", gaps (not in the API's list): {', '.join(s.gaps)}" if s.gaps else ", no gaps") if s.first else ""
    print(f"  seasons: {j['done']} of {total} saved{span}{gaps}" + (f"; {left}" if left else ""))
    if s.n_matches:
        others = "; ".join(f"{n:,} {status}" for status, n in s.other_statuses.items())
        print(f"           {s.n_matches:,} matches: {s.n_played:,} played" + (f"; {others}" if others else ""))
    if s.detail:
        print(f"  match detail (seasons from {s.detail_from}):")
        for kind, d in s.detail.items():
            left = ", ".join(f"{n:,} {name}" for name, n in (("pending", d.pending), ("failed", d.failed),
                                                             ("dead", d.dead)) if n)
            data_from = f"; first data in {d.first_with_data}" if d.first_with_data else ""
            print(f"    {kind:<13} {d.done:,} saved ({d.empty:,} empty)" + (f", {left}" if left else "") + data_from)


def run_ingest_backfill(cfg, args) -> int:
    log_file = setup_logging(cfg.path("logs"), "ingest", verbose=args.verbose)
    r = bsd.backfill(cfg, league_ids=args.league, season_years=args.season, max_requests=args.max_requests)
    report = bsd.status(cfg)
    print()
    for s in report.leagues if report else []:
        if s.league_id not in (args.league or [s.league_id]):
            continue
        _print_league(s)
        mine = lambda keys: sum(k.split(" ")[-1].startswith(f"{s.league_id}/") for k in keys)
        print(f"  this run: seasons {mine(r.done)} fetched, {r.from_disk[s.league_id]} found on disk, "
              f"{mine(r.failed)} failed (retried later), {mine(r.dead)} dead")
        d = r.detail
        fetched = sum(n for (lid, _), n in d.done.items() if lid == s.league_id)
        on_disk = sum(n for (lid, _), n in d.from_disk.items() if lid == s.league_id)
        if fetched or on_disk or mine(d.failed) or mine(d.dead):
            empty = sum(n for (lid, _), n in d.empty.items() if lid == s.league_id)
            print(f"            match detail {fetched:,} fetched ({empty:,} empty), {on_disk:,} found on disk, "
                  f"{mine(d.failed):,} failed (retried later), {mine(d.dead):,} dead")
    print(f"API requests: {r.requests_made:,} this run, {r.requests_today:,} today "
          f"(budget {bsd.Settings.from_config(cfg).max_requests_per_day:,} a day), "
          + (f"{r.failed_requests} failed: see the log" if r.failed_requests else "none failed"))
    print(f"raw files: {cfg.path('bsd_bronze').relative_to(cfg.root)}/")
    print(f"log:       {log_file.relative_to(cfg.root)}")
    if r.stopped:
        print(f"\nstopped early: {r.stopped}")
    problems = r.problems + [f"dead: {d}" for d in r.dead]
    if r.missing:
        problems.append(f"{len(r.missing):,} done job(s) had files missing from disk and were made pending again "
                        f"(fetched again when due; the log lists each one): {examples(r.missing)}")
    if r.detail.dead:
        problems += [f"dead: {d}" for d in r.detail.dead[:MAX_LISTED]]
        if len(r.detail.dead) > MAX_LISTED:
            problems.append(f"... and {len(r.detail.dead) - MAX_LISTED:,} more dead match-detail job(s): "
                            f"`ingest status` lists them, the log has each one")
    if problems:
        raise PipelineError(["needs a look (everything else was saved):"] + [f"  - {p}" for p in problems])
    return 0


def run_ingest_status(cfg, args) -> int:
    report = bsd.status(cfg)
    if report is None:
        print("nothing ingested yet: run `ingest backfill`")
        return 0
    for s in report.leagues:
        _print_league(s)
    print(f"API requests today: {report.requests_today:,} (budget {report.max_requests_per_day:,} a day, UTC)")
    if report.problem_jobs:
        print(f"\nfailed or dead jobs ({len(report.problem_jobs):,}):")
        for job in report.problem_jobs[:MAX_LISTED]:
            when = f", next try {job.retry_at}" if job.retry_at else ""
            print(f"  {job.kind} {job.key} ({bsd.season_label(job.season_year)}): {job.status} after "
                  f"{job.attempts} attempt(s){when}: {job.last_error}")
        if len(report.problem_jobs) > MAX_LISTED:
            print(f"  ... and {len(report.problem_jobs) - MAX_LISTED:,} more (state.sqlite, table jobs)")
    return 0


def run_ingest_retry_dead(cfg, args) -> int:
    n = bsd.retry_dead(cfg, kind=args.kind)
    print(f"{n} dead job(s) made pending again; run `ingest backfill` to fetch them")
    return 0


INGEST_ACTIONS = {"backfill": run_ingest_backfill, "status": run_ingest_status, "retry-dead": run_ingest_retry_dead}


STAGES = {"silver": run_silver, "gold": run_gold}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="footy_data_pipeline")
    parser.add_argument("stage", choices=["ingest", *STAGES, "all"],
                        help="ingest = BSD API into bronze (not part of 'all')")
    parser.add_argument("action", nargs="?", choices=list(INGEST_ACTIONS),
                        help="ingest only: backfill (plan and fetch), status (what's saved and left), "
                             "retry-dead (make dead jobs pending again)")
    parser.add_argument("--config", default=None, help="path to pipeline.toml (default: config/pipeline.toml)")
    parser.add_argument("--full-refresh", action="store_true",
                        help="silver: re-parse every source, ignoring the cache of unchanged files")
    parser.add_argument("--league", type=int, action="append",
                        help="ingest backfill: only this league id (repeatable; default: all in config)")
    parser.add_argument("--season", type=int, action="append",
                        help="ingest backfill: only the season starting this year, e.g. 2024 (repeatable)")
    parser.add_argument("--max-requests", type=int, default=None,
                        help="ingest backfill: at most this many requests this run (the daily budget always applies)")
    parser.add_argument("--kind", default=None, help="ingest retry-dead: only jobs of this kind, e.g. season")
    parser.add_argument("--verbose", action="store_true",
                        help="ingest backfill: show every request on screen (the log file always has them)")
    args = parser.parse_args(argv)
    if (args.stage == "ingest") != (args.action is not None):
        parser.error("an action (backfill, status, retry-dead) goes with `ingest` and only with it")
    try:
        cfg = load_config(args.config)
        load_env_file(cfg.root)
        if args.stage == "ingest":
            return INGEST_ACTIONS[args.action](cfg, args)
        for name, stage in STAGES.items():
            if args.stage in (name, "all"):
                stage(cfg, args)
                print()
    except PipelineError as e:
        print(f"pipeline stopped:\n{e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
