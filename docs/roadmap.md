# Roadmap: multi-league data from the BSD API

Adds match data for 7 leagues (BSD league ids 1–7) from the BSD API (sports.bzzoiro.com),
which will replace the Premier League CSVs as the pipeline's single source. Ingestion design:
[design/bsd_bronze_backfill.md](design/bsd_bronze_backfill.md). Silver design (draft):
[design/silver_data_model.md](design/silver_data_model.md).

## Where we are (2026-12-17)

| Step | State |
|---|---|
| 1. Bronze: backfill | **Built and run.** Match lists for all 7 leagues (2026-12-14); match detail from 2015/16 for leagues 1 and 3–6 only (every 2026-12-15 run was limited with `--league`; the last, parallel on the paid plan, made 43,066 requests), every planned job done. Liga Portugal (2) and Champions League (7) have no match detail yet. Not yet marked done: its review of seasons, gaps and dead jobs per league is still to do |
| Near term: back up bronze | **Started.** Quick file check at the start of each run built (2026-12-17); backups not set up |
| 2. Bronze: current-season update | **Not built.** Proposals not agreed. Needed before the CSVs can be retired |
| 3. Silver and gold | **Designing.** Agreed: BSD replaces the CSVs; two silver sub-levels with dbt; config split. Draft: the entity model, with 9 open questions (player names among them) |
| 4. Publish to a remote database | **Proposal.** Target not chosen |

**Next, in order:**
1. Back up bronze (the quick file check is built).
2. Settle step 3's open design points (agree the entity model; run the player-name checks; how
   staging tells an empty response), then build silver staging for finished seasons, with the
   Premier League reconciled against today's gold.
3. The current-season update (step 2), then retire the CSVs and move `footy-analysis` over.

## Why: from a standings pipeline to a football data pipeline

**Where it started.** The pipeline was built for one analysis: survival of relegation given
points accrued per match played, in the Premier League. That needs match results and point
deductions only, so its sources are CSVs: one file of results for 1992/93–2022/23, one file per
season since, and `point_deduction.csv`. The result is verified: gold reproduces the official
tables, relegations and deductions (the reconciliation checks in `gold.check_gold` and the spot
checks in `tests/test_real_data.py`).

**What the CSVs can't give:**
- one league only;
- results only: no shots, xG, team or player stats, lineups or incidents (goals, cards,
  substitutions);
- no stable ids: teams are names that vary between files, so gold has to decide which names are
  the same club, and players aren't there at all;
- each new season is a file added by hand, with its own layout to map in config.

**What BSD adds:** 7 leagues; match detail (team stats, shots with xG, player stats, incidents)
from 2015/16; stable ids for leagues, seasons, teams, matches and players; an API that can keep
the season in progress up to date (step 2).

**Why replace the CSVs rather than add BSD alongside them** (decided 2026-12-15): keeping both
would mean two sources for the same Premier League matches, reconciled on every run, and two
silver models. One source gives one model for every league, from results down to shots.

**What carries over from the CSV pipeline:**
- the verified gold, as the reference BSD must reproduce before `footy-analysis` relies on it
  (step 3's reconciliation);
- `point_deduction.csv`, since BSD has no point deductions;
- the rules and checks: points, tie-breakers and `standings.rank`, the league checks (each pair
  plays home and away once, 2 × (n − 1) games), the gold reconciliation checks, and the
  principles in `CLAUDE.md`;
- stable `team_id`s in gold, by mapping BSD team ids to the existing ones.

**What changes for `footy-analysis`:** nothing until the switch. After it, gold holds every
league, more seasons' detail and new tables, and the database name `pl.duckdb` no longer fits
(open question in the silver design).

## 1. Bronze: backfill

**Goal:** every finished season's match list, plus match detail (stats, player stats,
incidents) from a chosen first season, stored as raw API responses.

**Done when:**
- match lists for all 7 leagues are in bronze, with seasons and gaps reviewed per league;
- match detail is in bronze from the chosen first season;
- no job is left dead without an explanation.

**Includes:**
- Sample requests: decide the first season for match detail, and check that incidents lists
  every substitution.
- Planner and runner on a SQLite job table, replacing the current ingest loop.
- Match lists first (about 600 requests), then match detail (about 6–13 days at the free
  tier's daily limit).
- A scheduled daily run on this Mac, needed because the match-detail download takes days.

## 2. Bronze: current-season update

**Goal:** the season in progress kept up to date automatically.

**Done when:** a scheduled daily run adds new results and their match detail, with no manual
steps.

**Includes:**
- Planning on every run, so new seasons and newly played matches are picked up.
- Refetching the current season's match list daily.
- Fetching a match's detail once a grace period after full time has passed, to allow for
  official corrections.

**Proposals** (discussed 2026-12-15, not yet agreed):
- **Same pipeline, current season only.** Not a separate pipeline: each run updates only the
  season in progress, and finished seasons are frozen.
- **Replace the season, don't upsert rows.** "Incremental" means replacing the current season's
  data as a whole in each layer. A row-level upsert never removes rows that disappeared from the
  source, and BSD events do disappear (a rescheduled match leaves its original entry `canceled` /
  `postponed`, with `replaced_by` pointing to a new event).
- **Season rollover.** Define when a season stops being current: once BSD marks it finished, do a
  final fetch, check it's complete (every fixture played or void), then freeze it so
  current-season runs never touch it again.
- **Fetch metadata.** Refetching overwrites bronze files, so record when and from where each file
  was fetched (`fetched_at`, URL) alongside the data. The finished-season backfill doesn't need
  it; until then `state.sqlite`'s `requests` table is the only record of fetch times and URLs.
- **The runner.** Whatever machine runs the pipeline needs persistent storage for bronze, silver
  and gold (not a short-lived container's disk), and only one machine may run it at a time: the
  run lock (`fcntl.flock`) only prevents overlap on one machine.

## 3. Silver and gold design

**Goal:** the BSD data turned into clean, validated tables for analysis, as the Premier League
data already is.

**Done when:** a design is agreed, then built and tested, with BSD Premier League results
reconciled against the existing CSVs.

**Decided 2026-12-15:** BSD replaces the CSVs as the single source, including for the Premier
League (needs step 2 for the season in progress, and a reconciliation showing BSD reproduces
today's gold). Draft data model: [design/silver_data_model.md](design/silver_data_model.md).

**Agreed 2026-12-16:** silver in two sub-levels (staging = a cleaned parse per BSD response
type; entities = the conformed model), built with dbt (`dbt-duckdb`) through a build-then-swap
wrapper; the star schema stays in gold; rule values stay in `pipeline.toml`, passed to dbt by
the wrapper. Details in sections 1–3 of the design note.

**Includes:**
- **Reconciliation:** per-season counts and scores against the CSVs, the canceled and
  postponed entries, and 2005/06 showing 381 played matches.
- **Data quirks:**
  - missing player-stat counters come back as 0, not null;
  - some xG is BSD's own estimate (`xg_estimated`);
  - head-to-head and coach profiles describe today, not match day, so they're dropped or
    flagged;
  - the per-match coach fields describe today too (checked 2026-12-15: a May 2025 Brentford
    match lists the coach appointed that summer), so match-day managers need another source.
- **Lineups:**
  - starters are the players who played, minus those who came on (check: 11 per team);
  - own goals count toward no player's goals;
  - shots by players unknown to BSD have no player id.
- **Identity:** a league dimension, team identity across BSD and the CSVs, and player names
  (player stats carry only ids).
- **Database naming:** today it's `pl.duckdb`.

**Proposals** (discussed 2026-12-15, not yet agreed):
- **A silver schema that doesn't depend on BSD**, with a BSD → silver mapping. If the API goes
  away or another provider is added, only a new bronze module and mapping are needed; silver's
  shape, gold and `footy-analysis` stay the same.
- **Update scope for the current season.** Per-match facts change only for changed matches, but
  anything accumulated over a season (standings, `fact_team_season`, progression) is recomputed
  for the whole season. The previous season changes too when the new season's fixtures appear:
  its membership-based relegation replaces the rule-based fallback. So rebuild every gold table
  for the current season, plus the previous one when its membership changes.
- **A test that the current-season path equals a full rebuild.**
- **Player names** (discussed 2026-12-16/17; depends on the checks below):
  - **backfill:** page through `/api/v2/players/` once (200 per page: about 1,000 requests for
    about 200k players); silver keeps name, date of birth and nationality with an `as_of` date,
    never today's team or position as history;
  - **updates:** when a match-detail outcome is recorded, bronze reads the player ids in the file
    and adds a `player` job per id. `state.sqlite`'s `UNIQUE (kind, key)` ignores known ids, so
    only new players are fetched (`/players/{id}/`, tens of requests a week). Bronze reads ids the
    way it already reads event ids from match lists: link-following, not parsing for silver;
  - **silver:** a dbt test lists any `player_id` with no player row; a warning, not a stop (the
    row is kept with a null name, the job keeps retrying);
  - **checks first (about 3 requests, plus an offline count):** the list's fields, total count and
    whether it takes a stable sort; whether retired players (from 2015/16) are in it; whether
    team-season player stats rows carry names; how many names are already in bronze (incidents'
    `player.name`, stats' `average_positions`). If retired players aren't listed, the fallback is
    per-id fetches for the ids in our data (tens of thousands of requests);
  - **later, optional:** team-season player stats (`/teams/{id}/player-stats/?season_id=`, about
    1,250 requests), to reconcile summed appearances against BSD's season totals.
  - Referees and venues follow the same pattern, from the ids on match records.

## 4. Publish silver and gold to a remote database

**Proposal** (discussed 2026-12-15, not yet agreed; target not chosen).

**Goal:** silver and gold queryable from anywhere, not only from the machine that runs the
pipeline. Bronze isn't published.

**Includes:**
- **A `publish` step after gold's checks pass**, never part of the build: load into a fresh
  remote database or schema, compare with the runner's copy (row counts and a checksum per
  table), then swap it in, so readers never see a half-published state. DDL from
  `gold/schema.sql`, so the remote copy has the same constraints.
- **The runner's copy stays the source of truth.** The remote copy can always be republished in
  full from it; it never only accumulates changes. Start by republishing everything each run
  (gold rebuilds in about a second); publish only changed seasons later if runtime or upload size
  calls for it.
- **What's published:** gold, and silver's real tables (`matches`, `point_adjustments`,
  `source_manifest`), not the parse cache in `data/silver/sources/`.
- **Target:** MotherDuck (hosted DuckDB: smallest change, since gold is DuckDB and silver is
  Parquet; has a web SQL console) or a private bucket with Parquet plus the `.duckdb` file
  (cheaper, no vendor lock-in, no SQL endpoint). Check the free tier and whether constraints carry
  over before choosing.
- **Credentials** in the environment (tied to where the pipeline runs).
- **`footy-analysis`** switches with `FOOTY_GOLD_DB`; the local gold file keeps being built, so
  nothing breaks if the remote copy is down.
- **Licence:** gold is derived and may be published; BSD silver is close to raw, so keep it in a
  private database.

## Near term: back up bronze

**Proposal** (discussed 2026-12-15). `data/bronze/bsd/` is git-ignored and the only copy: if the
API goes away it can't be downloaded again, while silver and gold can always be rebuilt from it.
Back it up, including `state.sqlite` (the only record of fetch times and URLs), to private storage,
such as an encrypted drive or a private bucket, never a public repo (the licence forbids
redistributing raw data). Also check whether the API terms say anything about keeping stored
data after the service ends.

- **Back up the files and `state.sqlite` together, as one snapshot**, taken while no ingest is
  running (the run lock shows it), copying the database with SQLite's backup API
  (`sqlite3 state.sqlite ".backup ..."`) rather than as a plain file. Use storage that keeps
  old versions.
- **A quick file check at the start of every ingest run** (built 2026-12-17,
  `backfill.check_done_files`). Before it, a `done` job was never checked against disk again:
  only newly planned jobs looked for their file. So if files went missing while `state.sqlite`
  survived (a folder deleted or moved, or files and database restored from different times),
  the jobs still said `done`, `ingest status` reported everything saved and nothing was fetched
  again. The check: before planning, confirm each `done` job's files exist (0.8 seconds for
  59,664 jobs on 2026-12-17, none missing); any that are missing go back to `pending`, with a
  warning naming them, and the run exits with 1 so it gets noticed. Existence only: it doesn't parse files, so a damaged file isn't
  caught. That's rare, since files are moved into place only after their checks pass. A full
  `ingest verify` that parses every file and reruns the fetch-time checks (about 10–60
  seconds) is left until a restore needs it.
- **Silver catches gaps too:** a staging test that every played match from
  `detail_first_season` has a file for each detail kind. Empty responses are saved as files,
  so a missing file always means missing, never empty.

## Later, only when needed: staging and production

**Proposal** (discussed 2026-12-15). Build when the pipeline runs somewhere other than this Mac,
someone else depends on its output, or there's a second API key:
- A committed overlay per environment (`config/env/<name>.toml` on top of `pipeline.toml`), chosen
  by one environment variable. The overlay may change only an allowlist of keys (data root, scope,
  budget); pipeline rules such as points, tie-breakers, column maps and statuses can't differ, so
  staging tests the same logic as production.
- A configurable data root, so staging never writes into production's bronze, `state.sqlite` or
  gold. A separate API key for staging, or a small budget: with one key, BSD's quota is shared.
- Logs and outputs record which environment produced them.

## Not planned

- Lineups endpoint, needed only for formations.
- Premier League pipeline: stage 3 (`fact_team_progression`) and season-level incremental
  processing. Tracked in CLAUDE.md.
