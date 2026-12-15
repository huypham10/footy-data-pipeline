# Roadmap: multi-league data from the BSD API

Adds match data for 7 leagues (BSD league ids 1–7) from the BSD API (sports.bzzoiro.com),
alongside the Premier League pipeline. Ingestion design: [design/bsd_bronze_backfill.md](design/bsd_bronze_backfill.md).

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

**Includes:**
- **Reconciliation:** per-season counts and scores against the CSVs, the canceled and
  postponed entries, and 2005/06 showing 381 played matches.
- **Data quirks:**
  - missing player-stat counters come back as 0, not null;
  - some xG is BSD's own estimate (`xg_estimated`);
  - head-to-head and coach profiles describe today, not match day, so they're dropped or
    flagged.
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
