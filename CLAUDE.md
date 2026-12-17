# CLAUDE.md

Guidance for Claude Code when working in this repository.

## What this is

A medallion pipeline (bronze → silver → gold) that turns Premier League match results (1992/93 onwards) from several raw sources into a clean DuckDB database of teams, matches and standings, as the base for a survival analysis of relegation given points accrued per match played. BSD API data for 7 leagues is being backfilled into bronze (not yet in silver/gold).

**The analysis lives in the sibling project `../footy-analysis`** (split out 2026-12-15; its CLAUDE.md holds the agreed analysis definitions: point of no return, 50-50, coin flip). It reads `data/gold/pl.duckdb` read-only, by default at `../footy-data-pipeline/data/gold/pl.duckdb` (override: `FOOTY_GOLD_DB`). So a gold schema change, or moving/renaming the database, can break its notebooks: say so when making one. No notebooks or plotting dependencies here.

**Status:** stages 1–2 and 4 implemented and tested: bronze → silver; gold team identity, dims, facts and final standings in DuckDB; an in-progress latest season (2026/27). Stage 3 (per-match progression) not started. Build in stages (see "Build plan") and let the user review between stages.

## Commands

```bash
env/bin/python -m footy_data_pipeline ingest backfill   # BSD API → data/bronze/bsd (needs $BSD_API_KEY; not part of `all`)
env/bin/python -m footy_data_pipeline ingest backfill --league 1 --season 2024 --max-requests 50   # limit a run
env/bin/python -m footy_data_pipeline ingest status     # saved / left / failed per league, requests today (offline)
env/bin/python -m footy_data_pipeline ingest retry-dead [--kind season]   # dead jobs → pending
env/bin/python -m footy_data_pipeline silver     # bronze → silver (raw team names)
env/bin/python -m footy_data_pipeline gold       # silver → gold: team_aliases.csv + data/gold/pl.duckdb
env/bin/python -m footy_data_pipeline all        # both, in order
env/bin/python -m footy_data_pipeline silver --full-refresh   # re-parse every source, ignoring the cache
env/bin/python -m pytest -q              # unit tests + end-to-end checks on real data
env/bin/pip install -e ".[dev]"          # (re)install the package after adding modules
```

## Non-negotiable principles

1. **Never hand-adjust data.** No editing bronze files to fix values, no one-off patches in code for a specific team or match. Every correction must come from pipeline logic or from a documented bronze source (e.g. `point_deduction.csv`).
2. **No hard-coded strings or rule values in code.** Team names, file names, points per result, tie-breaker order, default deduction day and fallback relegation places live in `config/pipeline.toml` (or in generated, committed mapping files). Code reads them. For the planned dbt silver (agreed 2026-12-16): JSON field → column mappings, names and types in SQL models are transform definitions and live in the models; rule values still come only from `pipeline.toml`.
3. **Repeatable.** Re-running the pipeline on the same bronze input gives identical output, including stable `team_id`s.
4. **Fail loudly.** Validation gates stop the run with a clear message; never silently drop, guess or skip.

## Facts about the data (verified)

- `premier-league-matches.csv`: 1992/93–2022/23, columns `Season_End_Year, Wk, Date, Home, HomeGoals, AwayGoals, Away, FTR`.
- `pl_2324.csv`, `pl_2425.csv`, `pl_2526.csv`, `pl_2627.csv` (in progress: 130 matches to 2026-12-03): one season each, same newer layout (`Wk, Day, Date, Time, Home, Score, Away, Attendance, Venue, Referee, Match Report, Notes`). Blank separator rows between rounds; score uses an en-dash (`1–0`). No season column: derive it.
- **`Wk` is the scheduled round, not the play order.** Rescheduled matches keep their original `Wk` in every source. The time axis for analysis is each team's own match number ordered by date (`team_match_number`); keep `Wk` only as `scheduled_round`.
- 1992/93–1994/95 had 22 teams / 42 games; 1994/95 relegated 4. Never assume 20 teams, 38 games or 3 relegated: derive per season.
- Team-name variants across sources: `Newcastle Utd`/`Newcastle`, `Nott'ham Forest`/`Nottingham`, `Sheffield Utd`/`Sheffield United`. Names that co-occur in a season (Man City/Man Utd, Sheffield Utd/Weds) are distinct teams.
- `point_deduction.csv` (`team, points_deducted, effective_date` as `YYYY-MM`): Middlesbrough −3 (1997-01), Portsmouth −9 (2010-03), Everton −6 (2023-11) and −2 (2024-04), Nottingham −4 (2024-03). Official 2023/24 totals: Everton 40, Forest 32.

## Agreed design decisions

- **Season** comes from the source: the `Season_End_Year` column, or, for one-season-per-file formats, the calendar year of the file's first match + 1 (cross-checked against the file name pattern in config; "year of the last match" broke for a partial season). **Do not use a month cut-off**: 2019/20 ended on 26 July 2020 (COVID), so a July rule misassigns 66 matches. Validation: first match in end year − 1, last match in end year (or end year − 1 if the season is in progress), seasons don't overlap, no gaps, one source per season.
- **In-progress season (stage 4, built):** a row with a date but no score (or no goals) is `status = scheduled`, goals/result NULL. Only the latest season may be incomplete (`checks.season_completeness`); it skips the missing-fixture check but not duplicates; the date-clash check uses played matches only. Gold: `fact_match` keeps scheduled rows; `fact_team_match` and standings use played matches; members of a season = teams in its fixtures; incomplete latest season → `relegation_basis = 'unknown'`, `n_relegated` / `was_relegated` NULL (censored), `in_relegation_zone` from the config fallback, so the previous season becomes membership-based automatically. `check_gold` requires played = n_matchdays only for complete seasons. A deduction dated after the last listed fixture belongs to the open season.
- **Config file vs environment vs CLI** (agreed 2026-12-15): rules and scope, i.e. anything that changes the data produced (points, tie-breakers, column maps, sources, `league_ids`, `first_season`, `detail_first_season`, retry policy), live in committed `pipeline.toml` and are never overridable from the environment (reproducibility). The environment holds secrets and values tied to the credential, account or machine (`BSD_API_KEY`; `BSD_MAX_REQUESTS_PER_DAY`, `BSD_MAX_WORKERS`, `BSD_MIN_INTERVAL_SECONDS` follow the API plan; the user moved to a paid plan on 2026-12-15), with the variable's name in config (`<setting>_env`) and a free-tier-safe config default, read by `client.read_plan_setting` (bad value → config error). Per-run choices are CLI flags. Add an env override only when a second environment actually needs a different value. README "Configuration" section documents this.
- **Every CSV in bronze must be listed in config**; an unlisted file stops the run (catches a new season added without config).
- **Silver skips unchanged sources; gold is always rebuilt.** Each match source's parsed rows are cached in `data/silver/sources/<source_id>.parquet` with `index.json`, keyed by the file's SHA-256, its format definition (hashed config) and a fingerprint of `bronze/csv_reader.py` + `silver/pipeline.py`. Any change to one of them re-parses that source (so editing either module re-parses everything: deliberate, conservative). The cache is written only after the whole silver build validates; stale entries are removed. Cross-source checks always run on the combined data, and deductions are always re-read. Output is byte-identical with or without the cache (tested). Gold is rebuilt in full every run because one new result can change every team's position and tie-breaks; at this size it takes about a second. The user rejected a separate pipeline for in-progress seasons; the plan is to support them in this pipeline instead (see Build plan).
- **Pipeline granularity is the file.** The historical file holds 31 seasons, so it is cached or re-parsed as one unit.
- **Score** parsed by extracting the two integers either side of any separator, not by splitting on a literal character.
- **Team identity is resolved between silver and gold, never in silver** (agreed with the user; an earlier build ran it inside the silver stage and was corrected). Silver keeps raw team names (`home_team_raw`, `away_team_raw`) and has no `team_id`. Why:
  - Silver is a faithful, typed, validated copy of the sources with no judgement calls. Deciding that `Nott'ham Forest` and `Nottingham` are the same club is a modelling decision, and its output (the alias map / team dimension) is a gold table.
  - Changing the name-matching rules then never requires rebuilding silver, and silver stays comparable line by line with bronze.
  - Consequence: the check that each point deduction names a team that played that season also lives in gold (it needs team identity). Silver only checks the deduction's format and that its date falls in a season.
- **Team resolution** (`gold/teams.py`, run by `gold/pipeline.py`): normalise (lowercase, strip punctuation, token synonyms such as `utd` → `united`); equal normalised names are one team; names that co-occur in a season are never merged; otherwise merge when names differ only in generic words (`generic_words`) or the shorter name's distinctive words are in-order abbreviations of the longer's (`abbreviation`). Two candidates or a partial match → stop. Output `config/team_aliases.csv` (one row per raw name, with `match_method` ∈ seed / normalized / generic_words / abbreviation and `matched_to`). Later runs read it first: existing `team_id`s never change, new names are resolved against it, new teams get max id + 1. A brand-new club with no similar name simply becomes a new team. Editing that file is the sanctioned way to resolve an ambiguity; deleting it regenerates from scratch. Display name rule comes from config (`longest`).
- **Points:** 3/1/0 from config. **Tie-breakers** (config order): points → goal difference → goals scored → head-to-head points → head-to-head away goals. 3+ teams level → mini-league among them; if a head-to-head criterion splits the group only partly, the next criterion is computed within the smaller group. Still level → shared position (`shared_position`, `tiebreak_used` NULL). `tiebreak_used` = the criterion that separated the team. Implemented once in `standings.rank` (plain Python, not pandas, because stage 3 calls it per match date). Available criteria: points, goal_difference, goals_for, wins, h2h_points, h2h_goal_difference, h2h_goals_for, h2h_away_goals. Head-to-head has never been needed in PL history (goals scored decided 16 positions, i.e. 8 pairs).
- **`match_id`** = `yyyymmdd * 10^6 + home_team_id * 10^3 + away_team_id` (readable, sortable, unique because a team plays at most once a day). Team ids above 999 stop the run.
- **Gold is written to DuckDB from `src/footy_data_pipeline/gold/schema.sql`**, with primary keys, foreign keys and CHECK constraints enforced on load. Built in a temp file and moved into place, so a failed load leaves no half-written database. Schema changes go in `schema.sql` and the README schema section.
- **Point deductions:** month-only dates get day 15 (config). A deduction applies on the team's first match **after** the effective date; if none remains, it applies to the final standing only. Stored signed (−3).
- **Standings over time:** one ranking function is used for both the per-date league table and the final table. Rank is the table as of the end of each match date, all teams included, using official points (on-pitch + deductions so far).
- **Relegation outcome** = team in season S absent from season S+1. For the latest season (no S+1), fall back to bottom-N using the config value, and mark `relegation_basis = 'rule'`; if that season is in progress, `'unknown'` (NULL).
- **Mathematical safe/relegated** flags use the standard simplification (compare current points to others' maximum possible points, ignoring mutual remaining fixtures). Document this on the columns.

## BSD API backfill (`bronze/bsd/`; design `docs/design/bsd_bronze_backfill.md`, approved 2026-12-13; roadmap `docs/roadmap.md`)

- **Built: stage 1 (season match lists) and stage 2 (match detail: `stats`, `player_stats`, `incidents` jobs from `detail_first_season`, provisional 2015; kinds and paths in `[bsd.detail_endpoints]`).** Stage 1 ran for real on 2026-12-14; stage 2 ran for real on 2026-12-15 for leagues 1 and 3–6 only (runs limited with `--league`; the last, parallel on the paid plan, 43,066 requests), every planned job done; leagues 2 and 7 have no match-detail jobs yet. Status per step: top of `docs/roadmap.md`. Current season: later (roadmap step 2).
- Stage 1 real run (2026-12-14, 387 requests): leagues 1 Premier League, 2 Liga Portugal, 3 La Liga, 4 Serie A, 5 Bundesliga, 6 Ligue 1, 7 Champions League. 1992/93–2025/26 for 1, 3–6; Liga Portugal from 2002/03 with 2003/04–2006/07 absent from the API's list; Champions League 1992/93–1996/97 listed but with no matches (5 dead season jobs). Serie A and Ligue 1 also use the `cancelled` spelling.
- Stage 2: per saved season from `detail_first_season`, a job per played match and kind (planning skipped for a season once its job count = played × kinds). Response must be a JSON object echoing `event_id` (else failed, retried); saved to `<kind>/<league>/<season>/<event_id>.json`; result `data` or `empty` (`matches.has_data`: stats = any number in the per-side stats or any shot/momentum/xG bucket; player_stats = any line; incidents = any incident). Empty is done, never re-asked. Season jobs always run before match jobs in a run. Running order within each (`State.next_due`): season_year DESC, league_id, job_id; planning time plays no part; `--league` / `--season` filter both planning and running.
- Source: sports.bzzoiro.com, football API, free tier 7,500 requests/day (midnight UTC reset). Token in env var named by `[bsd].token_env` (`BSD_API_KEY`); sent only in the header, never written or printed (tested). The CLI (`__main__.load_env_file`) loads `<project root>/.env` if present, never overriding variables already set; library code and tests only read `os.environ`. Never read or print `.env`.
- **Parallel match jobs** (built 2026-12-15, design section 6): `max_workers` > 1 runs match-detail jobs in a thread pool (`backfill.run_jobs_parallel`); season jobs and planning stay sequential; `max_workers = 1` uses the unchanged sequential `run_jobs`. The main thread hands out due jobs (`State.next_due(exclude=in-flight ids)`) and records outcomes (`fetch_match_job` in workers returns data/empty or the RequestFailed; `record_match_outcome` in the main thread), so only the main thread changes jobs. One Client per worker thread, all sharing a `client.Gate`: global pacing (`min_interval_seconds` between request starts), budget and `--max-requests` counting in-flight requests, a short 429 pausing every worker, `close()` refusing further requests once stopping. A worker error (budget, quota, 401/403, crash) stops handing out jobs, lets in-flight ones finish and be recorded, then raises the first error. `State` holds one connection (`check_same_thread=False`) behind an RLock on every method. Tests: `tests/test_bsd_parallel.py` (fakes in `bsd_fakes.py` are thread-safe; `FakeClock.monotonic` drives the gate).
- Modules: `client.py` (Settings; Client = one attempt per call, every attempt logged to `requests`, budget checked before each; typed failures: RequestFailed(retryable), AuthFailed, QuotaExhausted, BudgetReached), `state.py` (SQLite `jobs` + `requests`, `PRAGMA user_version` = schema version; `run_lock` = `fcntl.flock`, released by the OS on crash), `seasons.py` (finished-season selection, `check_pages`, `fetch_season`, `check_saved_season`), `matches.py` (match-detail fetch/check/save, `has_data`), `backfill.py` (planner, runner, status, retry_dead).
- Run: lock → plan (per league: league record once, season list every run; a season job per finished season in `[first_season, last_season]`) → run due season jobs newest first → stop on nothing due / 429 without short Retry-After (the real daily stop: it counts requests made elsewhere too) / own budget (per UTC day across runs, from `requests`; sees only this pipeline's requests: env var named by `[bsd].max_requests_per_day_env` (`BSD_MAX_REQUESTS_PER_DAY`) if set, else `max_requests_per_day` = 7,500 = the free tier; deployment-specific, so overridable by env unlike pipeline rules; not a positive integer → config error) / 401-403 (raises).
- Finished season = not `is_current` and `end_date` < today. Every status must be in `[bsd.statuses]` played or void; anything else (e.g. `notstarted` in a finished season, a new spelling) → job **dead** with a message, not guessed.
- Failures: network/5xx/non-JSON/transient check (count changed, repeated ids, total ≠ count) → `failed`, retried after `retry_delay_minutes` (runner waits in-run if within `max_wait_seconds`); 4xx and permanent check failures → dead at once; dead after `max_attempts`. Planner requests retried in-run (`max_retries`); a league still failing is skipped and reported; 404 on it stops the run (wrong league id).
- **Files of done jobs** (built 2026-12-17): each run starts with `backfill.check_done_files`: every done job's files must exist (season: `page_0001`..`page_<pages>` from its result; match: `detail_path`), existence only (~0.8 s for 59,664 jobs); missing → `State.reset_to_pending` (as if never fetched), warning, listed in `BackfillResult.missing` and by the CLI as needing a look (exit 1). All done jobs, ignoring `--league` / `--season`.
- A newly planned job whose files already exist and pass the checks is marked done without a request: losing `state.sqlite` costs no downloads (but its `requests` table is the only record of when and from which URL each file was fetched, so back it up with bronze), and the existing Premier League download (same layout) is picked up. `manifest.json` from the old loop is unused; delete it once a run has verified the seasons.
- Bronze `data/bronze/bsd/`: `state.sqlite`, `ingest.lock`, `leagues/<id>.json`, `seasons/<id>.json`, `events/<league>/<season>/page_NNNN.json` (raw bytes; a season replaced only as a whole after its checks pass).
- CLI exit code: 0 when the run completed or stopped on the budget; 1 when something needs a look (dead job, skipped league), so a scheduled run is noticed.
- Logging: logger `footy_data_pipeline.bronze.bsd`; INFO = leagues planned, seasons saved; WARNING = failures, retries, stops; DEBUG = every request. Screen INFO (`--verbose` DEBUG), file DEBUG `logs/ingest_<UTC>.log`. URLs never contain the token (tested).
- Verified on the first real run of the old loop (league 1 = Premier League): 35 seasons 1992/93–2026/27, no gaps, 13,602 events, 76 requests. The data spells `canceled` (schema says `cancelled`). The 56 events beyond the CSV totals are exactly the 47 canceled + 9 postponed entries (likely the original slot of a rescheduled match; events have `replaced_by`): silver must handle them. Match lists carry `has_xg` (undocumented): Premier League xG from partway through 2021/22. `head_to_head` describes today, not match day (leakage: drop or flag in silver).
- Licence: storing/analysis/publishing derived outputs allowed; redistributing raw data is not. Keep `data/bronze/bsd` private. A missing stat counter comes back as 0, not null, and some xG is BSD's own estimate (`xg_estimated`): handle in silver.
- Silver/gold for these leagues not designed yet (roadmap step 3). **Decided 2026-12-15: BSD replaces the CSVs** as the single source, including the Premier League (needs current-season ingestion first, and a reconciliation that BSD reproduces today's gold before `footy-analysis` relies on it; `point_deduction.csv` stays). Draft silver data model: `docs/design/silver_data_model.md`. **Agreed 2026-12-16:** silver has two sub-levels, built with `dbt-duckdb` (staging `stg_bsd__*` = cleaned parse per response type, no cross-response joins, materialised as tables; entities = conformed model), the star schema stays gold; the user's own wrapper runs `dbt build` into a temp DuckDB file and swaps it in only when all models and tests pass; Python keeps bronze ingestion, `standings.rank` and BSD team id → `team_id` mapping; explicit column lists (no `SELECT *`); `pipeline.toml` stays the only source of rule values, shared settings passed by the wrapper as `--vars` or generated seeds (`seeds/status_map.csv`), `var()` with no default; `[bsd.statuses]` to become a full mapping (BSD value → our status, played or not); the CSV silver retired after reconciliation. Still draft (not agreed): the entity model keyed by BSD ids (league, season, team, match, team_season, team_match_stats, appearance, incident, shot, point_adjustment, coach (flagged); player/referee/venue ids only until fetched), gold = consumption tables plus judgement calls (BSD team id → existing `team_id`, standings). Checked in match records (2026-12-15): round/stage, half-time scores, referee and venue ids are filled in recent seasons; **per-match coach fields describe today, not match day**: kept as a known data issue in a `coach` table (profile with `as_of`) and on `match` as `home_coach_id_current` / `away_coach_id_current`, never to be used as match-day facts. `match_minute` dropped: xG per minute to be derived from `shot` (check once), momentum left in bronze.
- **Proposals in `docs/roadmap.md`, discussed 2026-12-15, not yet agreed** (don't treat them as decisions): current season = same pipeline, replacing the season in each layer rather than upserting rows, with a defined rollover/freeze, `fetched_at` metadata and one persistent runner (step 2); a silver schema that doesn't depend on BSD, gold update scope = current season + previous when membership changes (step 3); step 4, publish silver + gold to a remote database (MotherDuck or private bucket, not chosen) with an atomic swap, the runner's copy as source of truth and `footy-analysis` via `FOOTY_GOLD_DB`; back up `data/bronze/bsd/` + `state.sqlite`; later a staging/prod overlay with an allowlist and a configurable data root.

## Validation gates

Silver: each pair plays once home and once away; each team plays 2×(n−1); no team plays twice on a date; historical `FTR` agrees with goals; no missing seasons; derived season matches source season.

Gold (in `gold.check_gold`, built): every deduction's team played that season; each team played `n_matchdays`; per season wins = losses and goals for = goals against; computed relegation zone = teams missing next season for every season with a next season (passes only because deductions are applied: Middlesbrough 1996/97 finished 14th on the pitch); no shared position straddles the relegation line. To add in stage 3: final standing equals the last progression row.

Spot checks against known results (Everton 40 / 15th and Forest 32 / 17th in 2023/24, Boro 1997, Portsmouth 2010, Man City 2012 on goal difference, removing a deduction is caught) live in `tests/test_real_data.py`, **not** in pipeline code, because they name specific teams.

## Environment

- Use the project venv: `env/bin/python` (Python 3.12). Do **not** use the system `python3` (3.14, no packages).
- Installed: pandas 3, numpy, pyarrow, duckdb, pytest; the package itself is installed editable (`pyproject.toml`). Pinned versions in `requirements.txt`.
- pandas 3 has copy-on-write on by default: assign with `.loc` / `.assign`, never chained assignment.
- Git repository (nothing committed yet as of 2026-12-15). `.gitignore` keeps out `data/`, `env/`, `logs/`, `.env`, Python/pytest caches, `.DS_Store` and `.claude/settings.local.json`.

## Layout

```
config/pipeline.toml        sources, formats (column maps), rules, tie-breakers, defaults
config/team_aliases.csv     generated name → team_id mapping (commit it)
src/footy_data_pipeline/       (renamed from pl_pipeline; grouped by layer, outputs verified identical)
  __main__.py          python -m footy_data_pipeline [ingest backfill|status|retry-dead | silver|gold|all]
  config.py            load config/pipeline.toml
  errors.py            PipelineError (collects all problems); examples() for short lists in messages
  bronze/csv_reader.py generic CSV reader driven by a format's column map + manifest entry
  bronze/bsd/          BSD API backfill: client, state (SQLite jobs/requests, lock), seasons, matches, backfill
  silver/pipeline.py   parse/standardise matches and deductions, cache, build, write and read silver
  silver/checks.py     silver validation gates
  gold/pipeline.py     silver → gold: team identity, dims/facts, deductions, final standings, gold checks, DuckDB
                       (build = read silver + resolve teams; assemble = everything else, testable in memory)
  gold/teams.py        team identity resolution (name matching rules, alias file)
  gold/standings.py    ranking engine (Record accumulator, rank with configurable tie-breakers)
  gold/schema.sql      gold DDL with keys and constraints
  silver/__init__.py and gold/__init__.py re-export each stage's interface (silver.build/read/write,
  gold.build/assemble/write, ...), so callers write `from footy_data_pipeline import silver, gold`.
tests/          helpers.py builds synthetic round robins; test_real_data.py runs on bronze
docs/           roadmap.md; design/bsd_bronze_backfill.md
data/bronze/
data/silver/  matches, point_adjustments, source_manifest (.parquet); sources/ = per-source parse cache
data/gold/pl.duckdb
```

A new file layout needs only a new `[formats.x]` column map in config, not new code.

## Build plan

1. ✅ Bronze → silver; team resolution as the first gold step. User reviews `team_aliases.csv` and per-season row counts.
2. ✅ Gold dims, `fact_match`, `fact_team_match`, `fact_team_season`, `fact_points_adjustment`, final standings with deductions; reconciliation checks; DuckDB with constraints.
3. `fact_team_progression` (table after every match date, using `standings.rank`), safe/relegated flags, check that final standing = last progression row, tests.
Deferred (user: "revisit in the future"): **season-level incremental processing**, so new current-season results never reprocess finished seasons. Today silver reuses cached sources but still rewrites the combined `matches.parquet`, and the silver cache duplicates the match rows (`matches.parquet` + `sources/*.parquet`, plus `index.json` alongside `source_manifest.parquet`); gold recomputes every season. Agreed direction when revisited:
   - Silver: one Parquet file per source in `data/silver/matches/`, which is the table itself (no combined file, no duplicate cache). Change-detection keys move into `source_manifest.parquet`. Write changed files to a temp location and move them into place only after validation.
   - Gold: a season's standings depend only on that season. Recompute only seasons whose source changed, plus the previous season when its membership-based relegation changes. Delete and insert that season's rows in DuckDB.
   - Keep the full rebuild as fallback and reference, with a test that incremental output equals a full rebuild.

4. ✅ In-progress latest season (see "In-progress season" under design decisions). Tests in `test_silver.py` / `test_gold.py` (synthetic) and `test_real_data.py` (2026/27 partial, 2025/26 membership-based).

The gold schema is documented in `README.md`; keep the two files in sync when it changes.
