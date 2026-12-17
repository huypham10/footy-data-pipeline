# Design: BSD API backfill (bronze)

Status: **approved 2026-12-13; built** (code in `src/footy_data_pipeline/bronze/bsd/`):
1. state, lock, planner, season jobs, budget and `status` (stage 1): built and run for real on
   2026-12-14 (7 leagues, 387 requests);
2. match-detail jobs (stage 2): built and tested against the fake API; not yet run for real.
   Which kinds to fetch is config (`[bsd.detail_endpoints]`).

## 1. Scope

**In scope: a one-off backfill of finished seasons**
- **Match lists:** every match of every finished season, for each league in config.
- **Match detail:** three requests per played match, for seasons in a configured range:
  - `/api/v2/events/{id}/stats/`: team stats per side and per half, shot map, xG, momentum,
    average positions;
  - `/api/v2/events/{id}/player-stats/`: one line per player in the matchday squad;
  - `/api/v2/events/{id}/incidents/`: goals with scorers and assists, cards, substitutions
    (minute, player in, player out), VAR decisions, missed penalties.

**Why incidents and not lineups.** Player stats alone can't tell starters from substitutes:
guessing from minutes fails after an early substitution or a red card. Together, incidents
and player stats give the whole picture:
- **substitutions** come from incidents;
- **starters** are players with minutes above 0, minus those who came on;
- **bench** is those who came on, plus those with 0 minutes.

Silver checks that each team has exactly 11 starters. `lineups` would add only the formation,
shirt order and unavailable players, so it's left out (section 12).

**Out of scope for now**
- The current season. It's added after the backfill is done (section 10).
- Other per-match endpoints: lineups, commentary, heatmaps.
- The silver and gold design for these leagues.

## 2. Overview

The work is split into **jobs**, one per unit that is saved as a whole. The **planner** decides
which jobs exist. The **runner** carries them out. Both keep their state in one SQLite file, so
a run can stop at any point and the next run carries on.

The backfill has two stages. Stage 2 needs stage 1's output, because the matches come from
the match lists.

| Stage | Planner creates | One job = | Requests | Time on the free tier |
|---|---|---|---|---|
| 1. Seasons | a season job per finished season in range | all pages of one season's match list (1–3 requests) | ~600 for 7 leagues | under a day |
| 2. Match detail | a `stats`, a `player_stats` and an `incidents` job per played match in the detail range | one request | ~12,500 per league for 11 seasons (2015/16 onwards); ~88,000 for 7 leagues | ~13 days (~6 days if detail starts in 2021/22) |

Estimates assume ~380 matches a season. Leagues with fewer teams cost less.

## 3. Settings (`config/pipeline.toml`)

```toml
[bsd]
league_ids = [1, 2, 3, 4, 5, 6, 7]
first_season = 1992             # start year of the earliest season for match lists
detail_first_season = 2015      # part 2: start year of the earliest season for match detail (see 12.1)
max_requests_per_day = 7500     # default = the free tier; the API's 429 is the real stop
max_requests_per_day_env = "BSD_MAX_REQUESTS_PER_DAY"   # env var that overrides it (depends on the API plan)
min_interval_seconds = 0.5      # at least this long between the starts of two requests, across all workers
min_interval_seconds_env = "BSD_MIN_INTERVAL_SECONDS"   # env var that overrides it (depends on the API plan)
max_workers = 1                 # match-detail requests in flight at once; 1 = one at a time (section 6)
max_workers_env = "BSD_MAX_WORKERS"   # env var that overrides it (depends on the API plan)
max_retries = 3                 # planner requests: in-run retries (section 5)
retry_backoff_seconds = 2       #   with backoff 2, 4, 8 s
max_attempts = 5                # jobs: failures before a job is dead
retry_delay_minutes = [1, 10, 60, 360]   # jobs: wait before attempt 2, 3, 4, 5
max_wait_seconds = 300          # longest wait within a run: a 429's Retry-After (section 7),
                                # or a failed job's next attempt (section 6)

[bsd.leagues.1]                 # optional per-league overrides
detail_first_season = 2015      # part 2
last_season = 2025              # optional; default: the latest finished season

[bsd.statuses]                  # every status the API may return, with its class
played = ["finished", "aet", "penalties"]
void   = ["canceled", "cancelled", "postponed", "abandoned", "unresolved"]
```

Base URL, page size, timeout and the token's environment variable stay as they are now.

**Config or environment.** Settings that change the data fetched (leagues, seasons, statuses)
and the failure policy (retries, attempts, delays) are config only. The three settings that
depend on what the account's API plan allows (daily budget, pacing, workers) have a default in
config that suits the free tier, and an environment variable, named in config, that overrides
it. A value that isn't a positive number (a positive whole number for budget and workers; zero
or more for pacing) stops the run with a message naming where it came from.
`unresolved` is void because the old config treated it as final but never as played.

## 4. Definitions

- **Finished season:** the season list marks it not current, and its end date has passed.
  This excludes 2026/27.
- **Played match:** its status is in `statuses.played`. Void matches (canceled, postponed) are
  kept in the match list but get no detail jobs. For example, the Premier League's 47 canceled
  and 9 postponed entries are the original slots of rescheduled matches.
- **Any other status in a finished season fails the season job.** That covers an unknown
  spelling or a match that is still `notstarted`. Nothing is guessed. The error names the
  season and the status, and you decide (usually by adding the spelling to config).

## 5. Planner

The planner only adds jobs; it never changes or removes existing ones. Each job has a unique
key, so planning twice creates nothing new.

**Stage 1 (seasons)**
1. For each league, fetch its league record (name, country) if it isn't saved yet, and its
   season list (every run). Save both.
2. For each finished season from `first_season` to `last_season`, add a season job unless one
   exists.

**The planner's own requests** (league records and season lists) aren't jobs:
- Retryable failures are retried within the run, with a short backoff (`max_retries`,
  `retry_backoff_seconds`), since there's no job row to schedule a later attempt on.
- If a league's request still fails, that league is skipped for this run and reported. The
  other leagues carry on.
- A 404 means a wrong league id in config, so the run stops with a message naming it.

**Files already on disk.** When the planner creates a job whose file already exists and passes
the job's checks, it marks the job done without a request. Two consequences:
- A lost or deleted `state.sqlite` is rebuilt for free on the next run, instead of costing a
  full download again.
- The 35 Premier League seasons already downloaded are picked up as they are.

**Files of done jobs** (added 2026-12-17). The reverse case: a job is done but its files are
gone (a folder deleted or moved, or files and `state.sqlite` restored from different times).
Without a check, the job would stay done, `ingest status` would report its files saved and
nothing would fetch them. So every run, before planning, checks that each done job's files
exist (`backfill.check_done_files`): a season job's `page_0001` to `page_<pages>` files (the
page count is in its result), a match job's `<kind>/<league>/<season>/<event_id>.json`. A job
whose files are gone is made pending again as if never fetched, with a warning, and the CLI
lists it among the things that need a look (exit code 1). Existence only: files aren't read,
so a damaged file isn't caught (files are moved into place only after their checks pass, so
that takes something outside the pipeline). It covers every done job, whatever `--league` /
`--season` say; jobs outside the filters are fetched by a later run. About a second for 60k
jobs.

**Stage 2 (match detail)**
1. For each season whose season job is done and whose start year is at least
   `detail_first_season`:
2. read its saved match list, and for each played match add a `stats`, a `player_stats` and an
   `incidents` job unless they exist.

Stage 2 planning reads saved files only and makes no requests.

## 6. Runner

```
take the lock (one run at a time)
plan stage 1
run due season jobs
plan stage 2
run due match jobs, newest season first
stop when no job is due, or today's budget is used up, or on 401/403 or the daily-quota 429
release the lock; print the summary
```

**The lock** is an operating-system lock (`fcntl.flock`) on `ingest.lock`, not the file's
existence. It's released automatically when the process ends, even after a crash, so a dead
run can never block later ones. A second run while one holds the lock exits with a message.

**Running order.** Season jobs always go before match jobs. Within each, due jobs run by
season, newest first; then by league id, lowest first; then in the order they were created.
When a job was planned plays no part: Premier League 2019/20 planned yesterday still waits
behind every league's 2020/21 planned today. A failed job whose retry time has passed rejoins
the queue in its usual place. `--league` and `--season` limit both planning and running, so
they are the way to finish one league or season first.

A job is **due** if it's pending, or failed and its retry time has passed. When nothing is due
but a failed job's retry falls within `max_wait_seconds`, the runner waits for it instead of
ending, so a one-minute retry happens in the same run.

**Season job**
1. Request page 0. Its `count` gives the other offsets (200, 400, …); request those.
2. Check the pages:
   - every page reports the same `count`;
   - match ids are unique and their total equals `count`;
   - every match belongs to the job's league and season;
   - every status is played or void (section 4).
3. Write the pages to a temporary folder, then replace `events/<league>/<season>/` in one move.
   A failed job leaves any earlier copy untouched.

**Match job**
1. One request.
2. Check that the body is JSON and that its `event_id` equals the requested one; otherwise the
   job fails.
3. Save the body as received to `<endpoint>/<league>/<season>/<event_id>.json` (temporary
   file, then move).
4. Record whether it carries data: `data` or `empty`. Examples of empty: `player_stats` with
   `count` 0, `stats` with no counters and no shots, or `incidents` with an empty list.
5. An empty response is still a **done** job, so it's never requested again. The count of
   empty jobs per season shows where coverage really starts.

**Parallel match jobs** (added 2026-12-15, after subscribing to a paid plan)

With `max_workers` above 1, match jobs run in a pool of that many threads. Season jobs and
planning stay one at a time: they're a few hundred requests, and a season's pages depend on
each other. With `max_workers = 1` the runner is the one-at-a-time loop above, unchanged.

- **Who does what.** The main thread hands out due jobs in the usual order, skipping jobs
  already in flight, and keeps at most `max_workers` in flight. A worker makes the request,
  checks the response and writes the file (temporary file, then move), as in the steps above.
  It returns the outcome; the main thread marks the job done or failed. So only the main thread
  changes jobs. The order is the usual one for handing out, but jobs can finish out of order.
- **Requests are still all recorded.** Each worker has its own client, so each request is stored
  with its own job id. The state database has one connection, guarded by a lock, so workers and
  the main thread never use it at the same time.
- **Shared limits.** All workers' clients share one gate:
  - pacing: at least `min_interval_seconds` between the starts of any two requests, so it caps
    total speed (0.1 s = at most 10 requests a second, however many workers);
  - budget: the daily count and `--max-requests` include requests in flight, so neither is
    ever exceeded;
  - a 429 with a short `Retry-After` pauses every worker until it has passed, not only the one
    that got it.
- **Stopping.** When a worker hits the budget, the daily quota, a 401/403 or any unexpected
  error, the main thread hands out no more jobs, lets the requests in flight finish and records
  their outcomes, then stops with the first such error, as the one-at-a-time runner would.
  Ctrl-C does the same without recording outcomes. A job whose outcome wasn't recorded is still
  pending or failed, so the next run requests it again: at most `max_workers` repeated requests.
- **How many workers** BSD accepts isn't documented. Start with 4 and watch the log for 429s.

**Pacing and budget**
- At least `min_interval_seconds` between the starts of two requests, across all workers.
- Before each request, the runner counts today's requests (UTC) in the `requests` table and
  stops at `max_requests_per_day`. Two runs on the same day share the budget.
- That count sees only this pipeline's requests, so it's set to the full free tier (7,500)
  and the API's 429 is the real stop: it also counts calls made elsewhere with the same
  token. A 429 without a short `Retry-After` stops the run cleanly; the next run continues.
  Cost: one refused request per run once the quota is used up.

## 7. Failure handling

| Outcome | Job becomes | Run |
|---|---|---|
| 200 and the checks pass | `done` | continues |
| A check fails that fetching again could fix (count changed between pages, ids repeated, total ≠ count, wrong `event_id`) | `failed`, error recorded | continues |
| A check fails that fetching again can't fix (unknown status, a match not finished, a match from another league or season, no matches) | `dead` straight away, with a message saying what to change | continues |
| Network error, timeout, 5xx, 200 that isn't JSON | `failed`; due again after the next `retry_delay_minutes` | continues |
| 404 or any other 4xx | `dead` straight away; a repeat can't succeed | continues |
| `max_attempts` failures | `dead` | continues |
| 401 / 403 | unchanged | **stops**: the token is wrong, nothing can succeed |
| 429 with a short `Retry-After` (up to `max_wait_seconds`, e.g. 300) | unchanged; the runner waits that long, then retries | continues |
| 429 otherwise (daily quota) | unchanged | **stops**. The next run tries again; if the quota is still used up, that costs one request |

How BSD signals each kind of 429 isn't documented. The first real one will show it, and the
rule may need adjusting then.

- Dead jobs are listed in every summary and by `ingest status`. `ingest retry-dead` makes them
  pending again, for example after fixing config.
- A failed season job blocks only that season's detail jobs. Everything else carries on.

## 8. State and storage

### State: `data/bronze/bsd/state.sqlite`

```sql
CREATE TABLE jobs (
    job_id      INTEGER PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('season', 'stats', 'player_stats', 'incidents')),
    key         TEXT NOT NULL,          -- '1/1058' (season) or '1/1058/4417305' (match)
    league_id   INTEGER NOT NULL,
    season_id   INTEGER NOT NULL,
    event_id    INTEGER,                -- match jobs only
    season_year INTEGER NOT NULL,       -- start year; orders the work newest first
    status      TEXT NOT NULL CHECK (status IN ('pending', 'done', 'failed', 'dead')),
    attempts    INTEGER NOT NULL DEFAULT 0,
    retry_at    TEXT,                   -- UTC; failed jobs only
    last_error  TEXT,
    done_at     TEXT,                   -- UTC
    result      TEXT,                   -- JSON; season jobs: matches, pages, count per status;
                                        -- match jobs: 'data' | 'empty'
    UNIQUE (kind, key)
);

CREATE TABLE requests (                 -- every HTTP attempt; the daily budget counts these
    request_id  INTEGER PRIMARY KEY,
    job_id      INTEGER REFERENCES jobs,   -- NULL for season-list requests
    url         TEXT NOT NULL,          -- never contains the token
    started_at  TEXT NOT NULL,          -- UTC
    seconds     REAL,
    http_status INTEGER,                -- NULL for a network error
    error       TEXT,
    bytes       INTEGER
);
```

- Request rows are committed as each request happens, so the daily count stays exact even if
  a run dies mid-job.
- A job's files are written to disk first, and the job is marked done afterwards.
- If the process dies between the two, the job is still pending and is fetched again; the file
  is simply overwritten.

### Raw files: `data/bronze/bsd/`

```
state.sqlite
ingest.lock                                    held with an OS lock while a run is active
leagues/<league>.json                          league record (fetched once)
seasons/<league>.json                          season list (replaced each stage 1 run)
events/<league>/<season>/page_NNNN.json        match list pages (as now)
stats/<league>/<season>/<event_id>.json        one file per match
player_stats/<league>/<season>/<event_id>.json
incidents/<league>/<season>/<event_id>.json
```

- Bodies are stored exactly as received.
- Finished seasons are fetched once, so nothing is overwritten in practice.
- Keep this folder private: the licence allows storing the data, not redistributing it.

## 9. Commands, logging, tests

| Command | Does |
|---|---|
| `ingest backfill [--league L] [--season YEAR] [--max-requests N]` | Plan and run both stages until done, or the budget or an error stops it. The everyday command. `--league` and `--season` limit the run, e.g. a trial on one season. |
| `ingest status` | Per league and season: season job state; detail jobs pending, done (data or empty), failed and dead. Requests used today. Latest errors. |
| `ingest retry-dead [--kind K]` | Make dead jobs pending again. |

- **Logging as now:** progress on screen, every request in `logs/ingest_<UTC>.log`.
- **The current download needs no migration.** Its pages are already in the new layout, so the
  planner picks them up as done (section 5). `manifest.json` is no longer used and can be
  deleted once the first run has verified the existing seasons.
- **Trial first.** Before the full match-detail backfill, run it for one Premier League
  season (`--league 1 --season 2024`, about 1,140 requests). That shows file sizes, the share
  of empty responses, and whether the checks hold.
- **Tests run against the fake API, as now:**
  - a 404 on one match leaves the rest fetched and that job dead;
  - a 5xx is retried after the configured delay, and the job is dead after `max_attempts`;
  - a crash before the commit refetches only that job;
  - planning twice creates nothing new;
  - two runs on one UTC day stay within the budget;
  - 401 and a daily-quota 429 stop the run; a 429 with a short `Retry-After` waits and
    carries on;
  - a run killed while holding the lock doesn't block the next run;
  - a job whose file already exists and passes its checks is marked done without a request,
    so deleting `state.sqlite` costs no requests;
  - a done job whose file is deleted (data or empty), a deleted season folder, or one missing
    page is made pending and fetched again, leaving everything else alone; outside `--league` /
    `--season` it stays pending until a run covers it;
  - a failing season list skips only that league; a 404 on it stops the run;
  - a match response with the wrong `event_id` fails the job;
  - an unknown status, or a match not started in a finished season, fails the season job;
  - void matches get no detail jobs;
  - empty responses are done and recorded as empty;
  - the token appears in no file, row or log.
- **Parallel match jobs, against a fake API that is safe to call from several threads:**
  - a run with several workers saves the same files and leaves the same job states as a run
    with one;
  - every request is recorded once, with the job it belongs to;
  - the daily budget and `--max-requests` are never exceeded, even with requests in flight;
  - a short 429 pauses every worker; pacing spaces request starts across workers;
  - a 401, the budget or a crash in one worker stops the run once the others' requests have
    finished, and no partial file is left;
  - invalid values for the three plan-dependent settings stop the run with a clear message.

## 10. Later: the current season

After the backfill, the same planner and runner can keep the current season up to date. Three
rules need adding:
1. **Plan every run, not once.** New seasons and newly played matches appear over time.
2. **Refetch an unfinished season** at most daily, replacing the saved copy.
3. **Only fetch detail after a grace period:** a match gets detail jobs a set time after full
   time, to allow for official corrections. A season fetched while in progress gets one final
   fetch after it ends.

## 11. Known limitations

- **Corrections after the fetch are missed.** A finished season's match detail is fetched
  once. A result changed later (an awarded match, a corrected scorer) isn't picked up. That's
  acceptable for a backfill. The current-season rules (section 10) handle the usual
  correction window.
- **Leagues 2–7 are unverified.** Only league 1 (Premier League) has been checked. How far
  back the others go, and when their detail starts, shows up in stage 1. If one is a cup, the
  season checks still hold, since they use only counts, ids and statuses.

## 12. Open questions

1. **`detail_first_season`.** The Premier League match lists carry xG only from partway through
   2021/22. Before that, `/stats` may be empty or may still hold basic counters (shots,
   corners, cards). Four sample requests settle it: `/availability/` for one 2016 match, plus
   `/stats/`, `/player-stats/` and `/incidents/` for one recent match. The recent match also
   shows whether incidents lists every substitution, which the starters rule in section 1
   depends on. Setting it from 2015/16 costs ~2,300 requests per league per endpoint for the
   earlier seasons.
2. **Lineups.** Left out, because incidents and player stats already give starters,
   substitutes and bench. Adding it costs ~29,000 more requests (~4 days) from 2015/16, for
   the formation, shirt order and unavailable players. Add it only if formations matter.
3. **Player reference data.** Player stats carry only `player_id`. Incidents and average
   positions carry names, but not date of birth, nationality or position. If silver needs
   those, bronze must fetch them from the players endpoints, as a new job kind (one per
   player, possibly thousands of requests, or a paged list if the API can filter it by team or
   league). Decide before building bronze, so it isn't added afterwards.
4. **Retry policy:** are 5 attempts with waits of 1, 10, 60 and 360 minutes right?
5. **Where it runs.** Proposed: this Mac, via launchd, several times a day.
   - Each run spends whatever is left of that day's budget.
   - `caffeinate -i` keeps the Mac awake during a run.
   - The project sits in `~/Documents`, which macOS blocks for background jobs. Either grant
     the venv's Python Full Disk Access, or move `data/` outside `~/Documents`.

## Appendix: options considered

| Option | Verdict |
|---|---|
| **A. Harden the current loop** (carry on after a failed season, count requests per day) | Smallest change, but failures aren't remembered between runs and there's no list of what's left. It doesn't hold up for tens of thousands of match requests. |
| **B. Planner and runner over a SQLite job table, built in-house** (this document) | **Chosen.** Meets the needs with no new dependencies. Cost: we own the retry and budget code (a few hundred lines plus tests). No web interface; `ingest status` and SQL instead. |
| **C. Dagster** | Good web interface, retries and backfills. But it's heavy, has no daily request quota, and tens of thousands of single-request jobs don't fit its partitions. Revisit if this moves to a server, gains more sources, or a web interface becomes worth it. |
| **D. dlt** | Little code for paged lists, but it loads tables instead of keeping raw responses, and has no quota or per-request failure tracking. |
