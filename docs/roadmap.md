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

## Not planned

- Lineups endpoint, needed only for formations.
- Premier League pipeline: stage 3 (`fact_team_progression`) and season-level incremental
  processing. Tracked in CLAUDE.md.
