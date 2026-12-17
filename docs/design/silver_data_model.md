# Design: silver data model for BSD league data (draft)

Status: **draft for review** (2026-12-15; layering, tooling and config split agreed
2026-12-16, sections 1–2). Roadmap step 3. Nothing here is built.
Scope: domestic leagues (BSD league ids 1–6). Cup competitions (Champions League, league 7)
come later: their stages, groups and two-legged ties change how matches relate to standings.

## 1. Decisions this draft rests on

- **BSD replaces the CSVs** as the single source, including for the Premier League (decided
  2026-12-15). Consequences:
  - the in-progress season needs BSD current-season ingestion (roadmap step 2) before the CSVs
    can be retired, or gold stops at the last finished season in the meantime;
  - the switch needs a reconciliation step: BSD must reproduce today's gold (results,
    standings, relegations, the spot checks in `tests/test_real_data.py`) before
    `footy-analysis` relies on it;
  - `point_deduction.csv` stays as a source: BSD has no point deductions.
- **Silver has two sub-levels; the star schema is gold** (agreed 2026-12-16, section 2). This
  follows the common reading of the medallion pattern, and dbt's standard layout:
  - **silver staging**: a cleaned parse of each BSD response type (section 3);
  - **silver entities**: the conformed model, one row per real-world thing (league, season,
    team, match, appearance, shot), keyed by BSD's stable ids (sections 4–5);
  - **gold**: tables shaped for analysis and dashboards (dimensions and facts, standings,
    per-match progression, the survival dataset), plus the remaining judgement calls.

  It keeps the reason behind the current rule ("judgement calls belong in gold"): with BSD,
  identity within the source is given by its ids, not decided by us. What stays a judgement
  call, and so stays in gold: mapping BSD team ids to the existing gold `team_id`s (so ids
  stay stable for `footy-analysis`), and anything computed by rules, such as standings.
- **Silver is built with dbt** (`dbt-duckdb`), run by a wrapper that builds into a temporary
  DuckDB file and swaps it into place only when every model and test passes (agreed
  2026-12-16, section 2). Python keeps bronze ingestion and gold's rule-based steps.
- **`pipeline.toml` stays the only home for rule values**, passed into dbt by the wrapper
  (agreed 2026-12-16, section 2.4).
- **The CSV silver is retired** once BSD passes the reconciliation: `silver/pipeline.py`, its
  parse cache, `[formats.*]` and `[[sources]]` (section 2.5).

## 2. Layers and tooling

### 2.1 Layers

| Layer | What it is | Examples | Its question |
|---|---|---|---|
| **Bronze** | raw responses, untouched | JSON files (dbt *sources*) | what did BSD send? |
| **Silver: staging** | a cleaned parse: one or more models per response type, flattened, typed, renamed to our names, statuses mapped, leakage fields dropped; no joins across responses | `stg_bsd__events`, `stg_bsd__team_stats`, `stg_bsd__shots`, `stg_bsd__player_stats`, `stg_bsd__incidents` | what does BSD say, in our shape? |
| **Silver: entities** | the conformed model: one row per real thing, relationships, checks across tables | `league`, `season`, `team`, `match`, `team_season`, `appearance`, `incident`, `shot`, `coach` | what's true about leagues, teams, matches, players? |
| **Gold** | star schema plus derived tables for analysis | `dim_team`, `dim_season`, `fact_match`, `fact_team_match`, standings, progression, survival dataset | what does the analysis need? |

### 2.2 Why two sub-levels, and no star schema in silver

- **Not only the cleaned parse:** every gold model would redo the same work (deduplicating
  teams seen on thousands of match records, linking appearances to matches, the league checks),
  and that logic would be copied or quietly differ between models.
- **Not only entities:** going from JSON straight to entities mixes parsing with modelling.
  With staging in between, "BSD's format changed" and "our modelling is wrong" fail in
  different models with different tests, and staging stays comparable line by line with bronze
  (the principle behind today's silver).
- **No star schema in silver:** a star schema is shaped around particular questions
  (denormalised dimensions, facts at the grain an analysis wants) and changes with them. Silver
  stays stable and reusable underneath. Today's gold is already a star schema (`dim_*`,
  `fact_*`), so this matches what exists.

Where the checks sit:
- **staging**: parse-level checks (section 3.3);
- **entities**: checks across tables: each pair plays home and away once, 2 × (n − 1) games,
  no team twice on a date, foreign keys, incident goals against the score (which of these stop
  the run is open question 5);
- **gold**: the reconciliation checks, as today (relegation zone = teams missing next season,
  wins = losses, goals for = goals against).

### 2.3 Tooling

- **dbt with the DuckDB adapter (`dbt-duckdb`) builds silver**, staging and entities. DuckDB
  reads the bronze JSON directly (`read_json` over a file pattern, with the file name available
  for league, season and event ids). dbt tests (`unique`, `not_null`, `relationships`,
  `accepted_values`, custom SQL tests) replace the silver validation gates.
- **The wrapper** (the user's own, from an earlier project) runs `dbt build` (models and tests
  together) into a temporary DuckDB file and moves it into place only when everything passes,
  so a failed run leaves the previous database untouched, as gold's load does today. It also
  passes config into dbt (section 2.4).
- **Python keeps:** bronze ingestion (`bronze/bsd/`); gold's rule-based steps: the ranking
  engine (`standings.rank`, called per match date for progression) and mapping BSD team ids to
  the existing `team_id`s (`gold/teams.py`). Whether gold's plain SQL tables (dims, facts)
  also move to dbt is not decided.
- **Materialisation: staging and entities are both DuckDB tables.** Bronze stays JSON files on
  disk; dbt never writes JSON. A staging model is a `SELECT` over `read_json(...)` of the bronze
  files, and dbt stores its result as a typed, columnar table in the silver database. Entity
  models select from the staging tables and are stored as tables too. Not views (dbt's default):
  a staging view would re-read ~60k JSON files every time an entity model or test used it.
  Where the database file lives is open question 7.
- **Explicit column lists:** no `SELECT *` from bronze. A field BSD adds doesn't appear in
  silver until a model selects it, and a field BSD removes fails the build.
- **Incremental builds later:** dbt's `delete+insert` strategy keyed on `season_id` fits the
  current-season plan (roadmap step 2). Start with full rebuilds, and keep them as the
  reference an incremental build must equal.

### 2.4 Config split

`pipeline.toml` stays the only source of rule values. Most of it is used by Python only:
- `[bsd]` (base URL, leagues, seasons, budget, workers, retries, `detail_endpoints`): bronze
  ingestion;
- `[rules]` (points per result, tie-breakers, relegation fallback): the ranking engine in gold;
- `[teams]` (name-matching rules): gold's identity step, now mainly BSD team ids → existing
  `team_id`s and the team names in `point_deduction.csv`.

A few settings are needed by both Python and dbt, the only place a rule could end up defined
twice:

| Setting | Python uses it for | dbt uses it for |
|---|---|---|
| `[bsd.statuses]` | bronze checks: every status known; which matches get detail jobs | staging's `status` column |
| `[rules]` points | ranking engine | any gold SQL table that computes points |
| `[deductions].default_day` | (today's CSV silver) | `point_adjustment` dates |
| `[paths]` | everything | where bronze is read from and the database is written to |

The wrapper passes them in on every run:
- simple values and lists as `--vars` (`default_day`, points, paths);
- mappings as generated seeds: the status mapping is written to `seeds/status_map.csv` before
  `dbt build`, and that file is never edited by hand.

Models call `var('default_day')` with **no default**, so a run that skips the wrapper fails
loudly instead of using a stale value.

`[bsd.statuses]` grows from bronze's played/void split into one mapping giving, for each BSD
value, our status and whether it counts as played (`canceled` → `cancelled`, `aet` →
`played`, `unresolved` → `unresolved`, ...). Bronze and silver read the same mapping; an
unknown value still stops the run.

**Principle 2 (no hard-coded strings or rule values in code), clarified for SQL models:**
JSON field → column mappings, column names and types in a dbt model are a declarative
transform definition, reviewed like config, so they live in the model. Rule values (points,
statuses, default day) still come only from `pipeline.toml`.

### 2.5 Retired with the CSVs

Once BSD passes the reconciliation (section 1): `silver/pipeline.py`, `silver/checks.py` (its
gates move to dbt tests), the per-source parse cache (`data/silver/sources/`),
`bronze/csv_reader.py`, `[formats.historical]`, `[formats.schedule]` and `[[sources]]`. In dbt
the model's SQL is the column map, so BSD needs no equivalent in config.
`point_deduction.csv` stays, read by its own staging model.

## 3. Staging models

### 3.1 Rules

Each staging model:
- reads one bronze response type, and joins nothing else (the status seed excepted);
- has one grain, and a key that is unique at that grain;
- flattens nested objects (`home_team.id` → `home_team_id`), casts types, renames to our names;
- maps statuses through the status seed, keeping BSD's value as `source_status`;
- drops leakage and dead fields (`head_to_head`; always-null or live-delivery fields such as
  `weather`, `live_websocket`), except the coach fields, which are kept and renamed
  `*_current` (section 6);
- takes league, season and event ids from the record, or from the file path where the record
  lacks them;
- makes no judgement calls and computes nothing across rows.

### 3.2 Models

| Model | Bronze source | Grain | Key |
|---|---|---|---|
| `stg_bsd__leagues` | `leagues/<id>.json` | league | `league_id` |
| `stg_bsd__seasons` | `seasons/<league>.json` | league season | `season_id` |
| `stg_bsd__events` | `events/<league>/<season>/page_*.json` | match record (fixture, including void entries) | `match_id` |
| `stg_bsd__team_stats` | `stats/<league>/<season>/<event>.json`, per-side stats | match × side | `match_id`, `is_home` |
| `stg_bsd__shots` | `stats/...`, `shotmap` | shot | `match_id`, `seq` |
| `stg_bsd__player_stats` | `player_stats/...` | player line in a match | `match_id`, `player_id` |
| `stg_bsd__incidents` | `incidents/...` | incident | `match_id`, `seq` |
| `stg_csv__point_deductions` | `point_deduction.csv` | deduction | team name, `effective_date` |

Columns are the entity tables' columns (section 5) before any cross-response work: team names
and coach objects stay on `stg_bsd__events`, one copy per match record, and become `team` and
`coach` rows in the entity layer. Columns marked **(to confirm)** there are to confirm here
too. The xG-per-minute and momentum series in `stats` get no staging model (section 4).

### 3.3 Checks

- key unique and not null, per model;
- every `source_status` in the status seed (`accepted_values`); unknown → the build fails;
- the event id in a detail file equals the event id in its file name (bronze checks this
  already; staging confirms nothing was lost in the parse);
- row counts: matches per season equal the counts bronze saved; exactly two
  `stg_bsd__team_stats` rows per match whose stats response has data (how staging tells an
  empty response is open question 9);
- types: scores and counters are non-negative integers, xG within [0, 1] per shot.

## 4. Entities

| Entity | Silver table | Grain | Source in bronze | First version? |
|---|---|---|---|---|
| League | `league` | one per competition | `leagues/<id>.json` | yes |
| Season | `season` | one per league and season (BSD seasons are per league) | `seasons/<league>.json` | yes |
| Team | `team` | one per club | team ids and names on match records | yes |
| Match | `match` | one per scheduled fixture, including void entries | `events/<league>/<season>/page_*.json` | yes |
| Team in a season | `team_season` | one per team per league season | derived from `match` | yes |
| Team in a match (stats) | `team_match_stats` | one per team per match with stats | `stats/...` | yes, from 2015/16 |
| Player | `player` | one per player | **not in bronze yet** (section 7) | ids only at first |
| Appearance | `appearance` | one per player per match | `player_stats/...` | yes, from 2015/16 |
| Incident | `incident` | one per incident (goal, card, substitution, VAR) | `incidents/...` | yes, from 2015/16 |
| Shot | `shot` | one per shot | `stats/...` (`shotmap`) | yes, from 2015/16 |
| Referee | `referee` | one per referee | **not in bronze** (`/referees/{id}/`) | id on `match` only |
| Venue | `venue` | one per ground | **not in bronze** (`/venues/{id}/`) | id on `match` only |
| Point adjustment | `point_adjustment` | one per deduction | `point_deduction.csv` | yes |
| Coach | `coach` | one per coach | coach objects on match records | yes, flagged: describes today, not match day (section 6) |

Not in silver: **standings** and **player–team spells** are derived (from matches, deductions
and tie-break rules; from appearances), so they belong in gold. Nor are the per-minute series in
the stats responses: **xG per minute** is expected to be derivable in gold from `shot` (checked
once first, section 7), and **momentum** is BSD's own metric, left in bronze until an analysis
needs it. Round and stage are columns on
`match`, not an entity, until cup competitions need stages, groups and legs.

## 5. Entity tables

Built from the staging models (section 3), never from bronze directly. Column names are our
own (provider-neutral); BSD's id fields are the keys. Types are DuckDB /
Parquet types. **(to confirm)** marks columns taken from responses not yet inspected.

### `league`
| Column | Type | Notes |
|---|---|---|
| `league_id` | INTEGER, PK | BSD league id |
| `name` | VARCHAR | |
| `country` | VARCHAR | |

### `season`
| Column | Type | Notes |
|---|---|---|
| `season_id` | INTEGER, PK | BSD season id |
| `league_id` | INTEGER, FK → `league` | |
| `name` | VARCHAR | e.g. "Premier League 24/25" |
| `start_year` | INTEGER | the season's real start year |
| `start_date`, `end_date` | DATE | as BSD lists them |
| `is_complete` | BOOLEAN | every fixture played or void; the latest season may be incomplete |

### `team`
| Column | Type | Notes |
|---|---|---|
| `team_id` | INTEGER, PK | BSD team id |
| `name` | VARCHAR | BSD's name, probably today's (e.g. "Wolverhampton"); gold keeps the display-name rule |

### `match`
| Column | Type | Notes |
|---|---|---|
| `match_id` | BIGINT, PK | BSD event id |
| `season_id` | INTEGER, FK → `season` | |
| `league_id` | INTEGER, FK → `league` | redundant with season, kept for filtering |
| `home_team_id`, `away_team_id` | INTEGER, FK → `team` | |
| `kickoff_utc` | TIMESTAMPTZ | BSD timestamps are always UTC |
| `round_number` | INTEGER | the scheduled round, as `scheduled_round` today: not play order |
| `stage` | VARCHAR | e.g. `regular-season` |
| `status` | VARCHAR | our vocabulary: `played`, `scheduled`, `postponed`, `cancelled`, `abandoned`, `unresolved` |
| `source_status` | VARCHAR | BSD's value as received (`finished`, `aet`, `canceled`, ...) |
| `home_goals`, `away_goals` | INTEGER | NULL unless played |
| `home_goals_ht`, `away_goals_ht` | INTEGER | half time; NULL for older seasons |
| `replaced_by_match_id` | BIGINT, FK → `match` | a postponed or cancelled entry pointing to its replacement |
| `referee_id` | INTEGER | FK to `referee` once that table exists |
| `venue_id` | INTEGER | FK to `venue` once that table exists |
| `is_neutral_ground` | BOOLEAN | |
| `has_xg` | BOOLEAN | |
| `has_stats`, `has_player_stats`, `has_incidents` | BOOLEAN | the match's detail response had data; empty responses give `false` (section 6; open question 9) |
| `home_coach_id_current`, `away_coach_id_current` | INTEGER, FK → `coach` | **not the match-day coach**: BSD's current coach of each team when the match list was fetched (section 6). Named so it can't be mistaken for the match-day manager |

Dropped from the match record: `head_to_head` (describes today, not match day), and fields that are always null or only about live delivery
(`weather`, `attendance`, `pitch_condition`, `live_websocket`, ...), unless review finds a use.

### `team_season`
| Column | Type | Notes |
|---|---|---|
| `season_id` | INTEGER, PK, FK → `season` | |
| `team_id` | INTEGER, PK, FK → `team` | |

Members of a season = teams in its fixtures, as today. Promotion and relegation in gold come
from it (a team in season S absent from S+1).

### `team_match_stats`
| Column | Type | Notes |
|---|---|---|
| `match_id` | BIGINT, PK, FK → `match` | |
| `team_id` | INTEGER, PK, FK → `team` | |
| `is_home` | BOOLEAN | |
| `xg` | DOUBLE | |
| `xg_is_estimated` | BOOLEAN | BSD's own estimate rather than a provider figure (`xg_estimated`) |
| counters | INTEGER | shots, shots on target, corners, possession, fouls, ... **(to confirm)** |

Team ↔ match isn't a free many-to-many: every match has exactly two teams, held as home and
away on `match`. This table is the per-team side of it, carrying the stats.

### `appearance`
| Column | Type | Notes |
|---|---|---|
| `match_id` | BIGINT, PK, FK → `match` | |
| `player_id` | INTEGER, PK, FK → `player` | |
| `team_id` | INTEGER, FK → `team` | **(to confirm)** that player stats carry it |
| `minutes_played` | INTEGER | |
| `started` | BOOLEAN | derived: played, and didn't come on as a substitute (`incident`); check 11 per team |
| stats | INTEGER / DOUBLE | goals, assists, passes, tackles, ... **(to confirm)** |

The player ↔ match relationship, carrying the player's stats for that match.

### `incident`
| Column | Type | Notes |
|---|---|---|
| `match_id` | BIGINT, PK, FK → `match` | |
| `seq` | INTEGER, PK | order within the match |
| `type` | VARCHAR | goal, own goal, penalty, card, substitution, VAR **(to confirm)** |
| `minute`, `added_minute` | INTEGER | **(to confirm)** |
| `team_id` | INTEGER, FK → `team` | |
| `player_id` | INTEGER, FK → `player` | NULL when unknown |
| `related_player_id` | INTEGER, FK → `player` | assist, or the player substituted **(to confirm)** |
| `detail` | VARCHAR | card colour, goal type **(to confirm)** |

### `shot`
| Column | Type | Notes |
|---|---|---|
| `match_id` | BIGINT, PK, FK → `match` | |
| `seq` | INTEGER, PK | order within the match |
| `minute` | INTEGER | |
| `team_id` | INTEGER, FK → `team` | **(to confirm)** |
| `player_id` | INTEGER, FK → `player` | NULL for players BSD doesn't know |
| `outcome` | VARCHAR | goal, saved, missed, blocked, woodwork **(to confirm)** |
| `xg` | DOUBLE | |
| `x`, `y`, situation, body part | | **(to confirm)** |

### `point_adjustment`
| Column | Type | Notes |
|---|---|---|
| `team_id` | INTEGER, FK → `team` | how the CSV's team names map to BSD ids is open (section 7) |
| `season_id` | INTEGER, FK → `season` | |
| `points` | INTEGER | signed, e.g. −3 |
| `effective_date` | DATE | month-only dates get the configured day, as today |

### `coach`
| Column | Type | Notes |
|---|---|---|
| `coach_id` | INTEGER, PK | BSD coach id |
| `name`, `short_name` | VARCHAR | |
| `country` | VARCHAR | |
| `tactical_profile`, `preferred_formation`, `defensive_line` | VARCHAR | BSD's profile **as of the fetch**, not of any match |
| `pressing_intensity` | DOUBLE | as of the fetch |
| `top_styles` | VARCHAR[] | as of the fetch |
| `as_of` | TIMESTAMPTZ | when the match list carrying this profile was fetched (from the `requests` table), so the profile's date is explicit |

Built from the coach objects on match records; one row per coach, from the most recently
fetched record. See section 6 before using it.

### `player`, `referee`, `venue` (when their sources exist)
`player_id` / `referee_id` / `venue_id` (INTEGER, PK), `name`, and what the endpoint offers
(nationality, position, date of birth; ground name, city). Until then, the ids on other tables
are kept without a foreign key.

## 6. Known data issues to handle in the silver design

- **Coaches describe today, not match day.** The per-match coach fields are filled in recent
  seasons but name the current coach: Wolves v Brentford on 25 May 2025 lists Keith Andrews for
  Brentford, who took over in summer 2025; Thomas Frank managed that match. The attached coach
  profile (tactical style, formation) is today's too. Silver keeps them, as a known issue:
  - the `coach` table, with an `as_of` date on the profile;
  - on `match`, as `home_coach_id_current` / `away_coach_id_current`, named so they can't be
    read as the match-day manager.

  Gold and analysis must not treat them as match-day facts: as match-day features they would
  leak the future (like `head_to_head`). They also change between fetches, so a later fetch can
  change these columns for finished matches. An analysis of managerial changes needs another
  source for match-day managers (open question).
- **Venue looked right** in the one recent record checked (reviewed 2026-12-15). `venue_id`
  happened to equal `home_team_id` there; if anything looks off later, a club that played away
  from its usual ground (Tottenham at Wembley in 2017/18) would show whether venues are recorded
  per match or are the home team's current ground.
- **Statuses:** both `canceled` and `cancelled` occur (Serie A, Ligue 1), though BSD's docs list
  only `cancelled`. Map every value in `[bsd.statuses]` explicitly; an unknown one stops the run.
- **Void entries:** a postponed or cancelled entry can point to its replacement
  (`replaced_by`). They stay in `match` with their status, but league checks and gold use
  played matches only.
- **Empty match detail:** a valid response with nothing in it (e.g. an awarded match). It gives
  no rows, and the match's `has_*` flag is false. Never zeros.
- **Counters and xG:** a missing counter comes back as 0, not null; some xG is BSD's estimate.
- **Unresolved matches** keep null scores (BSD's convention); never inferred.

## 7. Open questions

1. **Player names.** Proposed route in the roadmap (step 3, "Player names"): the players list
   once (about 1,000 requests), then a `player` job per new id that bronze reads from each new
   match-detail file, deduplicated by `state.sqlite`; a warning-level dbt test for ids without a
   player row. Open until the checks listed there are run: whether the list includes retired
   players and returns names, and how many names bronze already holds.
2. **Referee and venue names:** fetch `/referees/{id}/` and `/venues/{id}/` into bronze, or
   keep ids only for now.
3. **Point deductions:** `point_deduction.csv` names teams by name. Map names to BSD team ids in
   gold (as today), or add a BSD team id column to the CSV.
4. **Team ids in gold:** map BSD team ids to the existing `team_id`s so they stay stable for
   `footy-analysis`, and decide how new teams get ids.
5. **Validation gates:** which checks stop the run, as for the CSVs (each pair plays home and
   away once, 2 × (n − 1) games, no team twice on a date, unique ids), and which only report,
   since provider data may fail them (incident goals vs the score, shot goals vs the score,
   11 starters per team).
6. **xG per minute:** check once that summing `shot` xG by minute reproduces BSD's
   `xg_per_minute`; if it doesn't, the difference shows what the series carries that shots
   don't, and whether silver needs it after all.
7. **Database naming and layout:** gold is still `pl.duckdb` and will hold every league. Where
   silver lives: its own DuckDB file (staging and entities as schemas), or one file with
   `staging`, `silver` and `gold` schemas. `footy-analysis` reads gold only, so a separate gold
   file keeps its path stable.
8. **Match-day managers:** whether any source records them per match (or managerial spells with
   dates), if an analysis of managerial changes is wanted.
9. **Telling an empty detail response in staging:** bronze decides `data` / `empty` in Python
   (`matches.has_data`) and records it as the job's result in `state.sqlite`. Staging can read
   that result (DuckDB reads SQLite), or re-implement the rule in SQL, which defines it twice
   (then a test must show both agree). The same choice applies to the coach profile's `as_of`,
   which comes from the `requests` table until roadmap step 2 adds `fetched_at` metadata.

## 8. Diagrams

Split in three so lines don't cross: `match` is the entity they share. In 8.3, every table
also carries `team_id` → `team`; those links are left out to keep the diagram readable.

### 8.1 Leagues, seasons and results

```mermaid
erDiagram
    league ||--o{ season : has
    season ||--o{ team_season : "has members"
    team ||--o{ team_season : "plays in"
    season ||--o{ match : schedules
    team ||--o{ match : "home / away"
    season ||--o{ point_adjustment : ""
    team ||--o{ point_adjustment : ""
```

### 8.2 Match context (ids on `match`; referee and venue profiles not fetched yet)

```mermaid
erDiagram
    referee |o--o{ match : officiated
    venue |o--o{ match : hosted
    coach |o--o{ match : "current coach (not match day)"
```

### 8.3 Match detail (from 2015/16)

```mermaid
erDiagram
    match ||--o{ team_match_stats : "per team"
    match ||--o{ appearance : ""
    match ||--o{ incident : ""
    match ||--o{ shot : ""
    player ||--o{ appearance : ""
    player |o--o{ incident : ""
    player |o--o{ shot : "taken by"
```
