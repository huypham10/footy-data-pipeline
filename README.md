# Football data pipeline

A data pipeline that turns football match data into a clean database of teams, matches and standings. Gold currently covers the Premier League from 1992/93 onwards; match data for six more leagues is being downloaded into bronze from the BSD API (see "Other leagues" below).

The analyses built on it live in the sibling project [`footy-analysis`](../footy-analysis), which reads the gold database read-only. The first is a **survival analysis of Premier League relegation**: given the points a team has after each match played, how likely is it to stay up?

> **Status:** bronze → silver and the gold database (teams, seasons, matches, deductions, final standings) are built and tested, including a season still in progress (2026/27). Still to build: `fact_team_progression`, the match-by-match standings used by the survival analysis.

## Pipeline

```
bronze  →  silver  →  gold
raw files    one clean match table    DuckDB star schema
```

| Layer | Contents | Format |
|---|---|---|
| **Bronze** | Source files exactly as obtained. Never edited. | CSV in `data/bronze/` |
| **Silver** | All matches in one consistent structure: season, date, scheduled round, team names exactly as the source wrote them, home and away goals, result. Plus point deductions and a manifest of the source files. Validated. | Parquet in `data/silver/` (`matches`, `point_adjustments`, `source_manifest`) |
| **Gold** | Teams (one ID per club across all name variants), seasons, matches, match-by-match standings and final standings, with point deductions applied. | DuckDB at `data/gold/pl.duckdb`; team mapping in `config/team_aliases.csv` |

**Why team names are matched to teams on the way to gold, not in silver.** Silver is meant to be a faithful, cleaned copy of the sources with no judgement calls. Deciding that `Nott'ham Forest` and `Nottingham` are the same club is a modelling decision, and the resulting team mapping is itself a gold table. Keeping it out of silver also means the matching rules can change without rebuilding silver, and silver can still be compared line by line with the source files.

### Principles

- **No hand-adjusted data.** Corrections come from pipeline logic or from a documented bronze source, never from editing files or special-casing teams in code.
- **No hard-coded rules or names.** Points per result, tie-breakers, file lists and defaults live in `config/pipeline.toml`.
- **Repeatable.** Same input, same output, including stable team IDs.
- **Fail loudly.** Validation checks stop the run rather than drop or guess.

## Data sources (`data/bronze/`)

| File | Covers | Notes |
|---|---|---|
| `premier-league-matches.csv` | 1992/93–2022/23 | Separate home/away goal columns, `Season_End_Year`, result column (`FTR`). |
| `pl_2324.csv`, `pl_2425.csv`, `pl_2526.csv`, `pl_2627.csv` | 2023/24–2026/27 | One season each; 2026/27 is in progress. Score in one column (`1–0`), blank rows between rounds, no season column. Includes kickoff time, attendance, venue, referee. |
| `point_deduction.csv` | Point deductions | `team, points_deducted, effective_date` (month). |

Things to know about the data:

- **`Wk` is the scheduled round, not the order matches were played.** Postponed matches keep their original round. Analysis uses each team's own match number, ordered by date.
- **Season comes from the source, not from a calendar cut-off.** The 2019/20 season finished on 26 July 2020 because of COVID, so a rule like "July starts a new season" would misplace 66 matches. Instead the season is taken from the source's season column, or for the one-season files, as the year after the first match (so a season that has only reached December still gets the right season). Checks confirm every season starts in one year, ends in the next (unless it is still in progress), and doesn't overlap another.
- **The latest season may be in progress.** A row with a date but no score is a fixture not played yet (`status = scheduled`). Only the latest season may be incomplete; it must still have no fixture listed twice and no team playing twice on a date, but fixtures not yet listed are fine. Every earlier season must be a complete double round robin.
- **Early seasons were bigger.** 1992/93–1994/95 had 22 teams and 42 games, and 1994/95 relegated 4. Team counts, games and relegation places are derived per season.
- **Team names differ between sources**, e.g. `Nott'ham Forest` / `Nottingham`. The pipeline resolves them to one team ID (see below).

## Key logic

**Standings.** Win 3, draw 1, loss 0. Ties are broken by goal difference, then goals scored, then head-to-head points, then head-to-head away goals. If three or more teams are level, head-to-head uses only the matches among them. Teams still level share a position.

**Point deductions.** Month-only dates are treated as the 15th. A deduction takes effect on the team's first match after that date, so it shows up in the standings from then on, not just at season end.

**Relegation.** A team is relegated if it is not in the league the following season. For the latest season, where the next season isn't available yet, the bottom places by final position are used instead and marked as such (`relegation_basis = rule`). While the latest season is in progress its outcome is unknown: `was_relegated` and `n_relegated` are NULL (`relegation_basis = unknown`), which a survival analysis treats as censored, and the season before it is then judged by membership like every other season.

**Team identity.** Names are normalised (case, punctuation, `Utd` = `United`) and matched across sources. Two names that appear in the same season are never merged, so Manchester City and Manchester Utd stay separate. Otherwise names match if they differ only in generic words like "United" or "City" (`Newcastle Utd` / `Newcastle`) or one abbreviates the other (`Nott'ham Forest` / `Nottingham`). The mapping is written to `config/team_aliases.csv`, one row per raw name with how it was matched, and reused on later runs so IDs stay stable. A name that could match two teams, or only partly matches one, stops the run. A club with no similar name is added as a new team.

## Gold schema

The full definition, with keys and constraints, is in [`src/footy_data_pipeline/gold/schema.sql`](src/footy_data_pipeline/gold/schema.sql). DuckDB enforces the primary keys, foreign keys and checks when the data is loaded, so a load that breaks them fails.

**Dimensions**

| Table | One row per | Main columns |
|---|---|---|
| `dim_season` | season | `season_id` (end year), `label`, `start_date`, `end_date`, `last_played_date`, `n_teams`, `n_matchdays`, `n_matches` (fixtures listed), `n_matches_played`, `n_relegated` (NULL while in progress), `relegation_basis` (membership / rule / unknown), `is_complete` |
| `dim_team` | club | `team_id`, `canonical_name`, `first_season_id`, `last_season_id`, `n_seasons` |
| `map_team_alias` | raw name | `raw_name`, `team_id`, `match_method` (seed / normalized / generic_words / abbreviation), `matched_to` |
| `dim_source` | bronze file | `source_id`, `kind`, `format`, `file_name`, `sha256`, `rows_read`, `blank_rows_skipped` |

**Facts**

| Table | One row per | Main columns |
|---|---|---|
| `fact_match` | match | `match_id`, `season_id`, `match_date`, `kickoff_time`, `scheduled_round`, `home_team_id`, `away_team_id`, `status` (played / scheduled), `home_goals`, `away_goals`, `result` (NULL when scheduled), `attendance`, `venue`, `referee`, `source_id`, `source_row` |
| `fact_team_match` | team × played match | `match_id`, `team_id`, `season_id`, `opponent_team_id`, `is_home`, `match_date`, `team_match_number`, `goals_for`, `goals_against`, `result`, `points` |
| `fact_team_season` | team × season | `was_promoted`, `was_relegated`, `relegation_basis`, `points_adjustment` |
| `fact_points_adjustment` | deduction | `adjustment_id`, `season_id`, `team_id`, `points`, `effective_date`, `date_precision`, `applied_match_id`, `applied_team_match_number`, `source_id`, `source_row` |
| `fact_final_standing` | team × season | `position`, `position_onpitch`, played / W / D / L / GF / GA / GD, `points_onpitch`, `points_adjustment`, `points`, `tiebreak_used`, `shared_position`, `in_relegation_zone`, `was_relegated` |
| `fact_team_progression` *(to build)* | team × match number | cumulative played / W / D / L / GF / GA / GD, `cum_points_onpitch`, `points_adjustment`, `cum_points`, `rank_after_match`, `games_remaining`, `max_possible_points`, `points_gap_to_safety`, `is_mathematically_safe`, `is_mathematically_relegated` |

`match_id` is built as `yyyymmdd × 10⁶ + home team × 10³ + away team`, so `20240816010034` is Man Utd v Fulham on 16 August 2024. `tiebreak_used` records the criterion that separated a team from the team(s) it was level with. In `fact_final_standing`, `in_relegation_zone` comes from the table and `was_relegated` from the next season's membership. The pipeline stops if the two ever disagree. For a season in progress, `fact_final_standing` is the table as it stands, `in_relegation_zone` uses the configured bottom-N, and `was_relegated` is NULL.

`rank_after_match` is the full league table as of the end of that match date. The "mathematically safe / relegated" flags compare current points with every other team's maximum possible points. This is a standard simplification that ignores the fact that some remaining fixtures are between those same teams.

## Setup and usage

```bash
source env/bin/activate
pip install -r requirements.txt     # pandas, duckdb, pyarrow, pytest
pip install -e .                    # makes `python -m footy_data_pipeline` available

python -m footy_data_pipeline silver        # bronze → silver (prints a per-season summary)
python -m footy_data_pipeline gold          # silver → gold: config/team_aliases.csv + data/gold/pl.duckdb
python -m footy_data_pipeline all           # both, in order
python -m footy_data_pipeline silver --full-refresh   # re-parse every source file
pytest -q                           # tests, including end-to-end checks on the real data
```

**What gets reprocessed.** Silver only re-parses a source file if the file, its format in the config, or the parsing code has changed since the last run. Parsed sources are cached in `data/silver/sources/`, and each run reports which sources were parsed and which were reused. Checks across seasons always run on the combined data. Gold is rebuilt in full every run, because a single new result can change every team's position; that takes about a second. The output is identical whether or not the cache is used.

Silver can be queried directly:

```python
import duckdb
duckdb.sql("select * from 'data/silver/matches.parquet' where season_end_year = 2024").df()
```

Query gold from Python (the `footy-analysis` notebooks do the same):

```python
import duckdb
con = duckdb.connect("data/gold/pl.duckdb", read_only=True)
con.sql("select * from fact_final_standing where season_id = 2024 order by position").df()
```

## Configuration: config file, environment or command line

Where a setting lives depends on what it is:

| Kind of setting | Where | Examples |
|---|---|---|
| Rules and scope: anything that changes the data produced | `config/pipeline.toml`, committed | points per result, tie-breakers, column maps, sources, `league_ids`, `first_season`, retry policy |
| Secrets, and values tied to where the pipeline runs or which account it uses | Environment variables (or `.env` locally), with a default in config where there is one | `BSD_API_KEY`, `BSD_MAX_REQUESTS_PER_DAY`, `BSD_MAX_WORKERS`, `BSD_MIN_INTERVAL_SECONDS` |
| Choices for one run | Command-line flags | `--league`, `--season`, `--max-requests`, `--full-refresh` |

Rules never come from the environment: the output must depend only on the input and what's in git. An environment override is added only when a second environment actually needs a different value; the config file names each variable (e.g. `[bsd].token_env`), so no variable name is hard-coded.

## Other leagues: BSD API ingest

`python -m footy_data_pipeline ingest backfill` fetches, from the [BSD sports API](https://sports.bzzoiro.com), for the league ids in `[bsd]` of `config/pipeline.toml` (currently 1–7: Premier League, Liga Portugal, La Liga, Serie A, Bundesliga, Ligue 1, Champions League):

1. the match lists of every finished season from 1992 on;
2. match detail for every played match from `detail_first_season` on: team stats and shot map, player stats, and incidents (goals, cards, substitutions), one request each.

Design: [docs/design/bsd_bronze_backfill.md](docs/design/bsd_bronze_backfill.md). The current season comes later ([docs/roadmap.md](docs/roadmap.md)).

It needs a free API token in the environment variable `BSD_API_KEY`. Locally, put `BSD_API_KEY=...` in a `.env` file in the project root: the command loads it automatically, but a variable already set in the environment always takes precedence (use that on servers). Keep `.env` private.

The daily request budget defaults to `max_requests_per_day` in `[bsd]` (7,500, the free tier). It depends on the API plan, not on the pipeline's rules, so a deployment can override it with the environment variable `BSD_MAX_REQUESTS_PER_DAY` (in the environment or in `.env`); a value that isn't a positive whole number stops the run.

Match detail can be fetched several requests at a time. `max_workers` (default 1: one at a time) and `min_interval_seconds` (default 0.5: the least time between the starts of two requests, across all workers, so it caps total speed) also depend on the plan, and are overridden by `BSD_MAX_WORKERS` and `BSD_MIN_INTERVAL_SECONDS`. On a paid plan, for example `BSD_MAX_WORKERS=4` and `BSD_MIN_INTERVAL_SECONDS=0.1` (at most 10 requests a second). Season lists and planning always run one at a time. All workers share the daily budget (counting requests in flight, so it's never exceeded), and a short 429 pauses all of them. If one worker hits the budget, the quota or a refused token, the others finish their requests and the run stops. How many workers BSD accepts isn't documented: start with 4 and watch the log for 429s.

```bash
env/bin/python -m footy_data_pipeline ingest backfill                       # plan and fetch, within today's budget
env/bin/python -m footy_data_pipeline ingest backfill --league 1 --season 2024   # a trial: one league, one season
env/bin/python -m footy_data_pipeline ingest backfill --max-requests 50     # at most 50 requests this run
env/bin/python -m footy_data_pipeline ingest status                         # what's saved, what's left, failures
env/bin/python -m footy_data_pipeline ingest retry-dead                     # make dead jobs pending again
```

- Work is split into jobs (one per season's match list, then one per match and kind of detail), kept in `data/bronze/bsd/state.sqlite` with every request made. A run can stop at any point (budget, Ctrl-C, crash) and the next one carries on; only one runs at a time.
- Order: match lists before match detail; within each, newest season first, then lowest league id. When a job was planned doesn't matter, so to finish one league or season first, run with `--league` / `--season`. With several workers, match-detail jobs are handed out in this order but can finish slightly out of it.
- Raw responses are stored unchanged in `data/bronze/bsd/` (league records, season lists, match pages). If the state file is lost, the next run rebuilds the job list from those files without re-downloading them, but the request history (when and from which URL each file was fetched) exists only in the state file. The other way round, each run first checks that every saved job's files are still on disk (existence only, about a second): if any are gone, those jobs go back to pending, are fetched again when due, and the run's summary lists them and exits with an error.
- A season is saved only if its pages agree with each other and every match status is known (`[bsd.statuses]`). A failed season is retried later (after 1, 10, 60, 360 minutes); after 5 failures, or a failure that retrying can't fix (e.g. an unknown status), it is "dead": listed by `status` and in the run's summary, which exits with an error so a scheduled run gets noticed.
- The match list returns each match in full, 200 per page, so a season costs about two requests. The free allowance is 7,500 requests a day; the run stops when the API answers 429 (quota used up, including requests made outside this pipeline), or at the same 7,500 by its own count (per UTC day across runs), and continues on the next run.
- Progress is shown on screen as it runs, and every run writes a full log, including each request, to `logs/ingest_<UTC time>.log` (`--verbose` shows the requests on screen too).
- The data licence allows storing and analysing the data and publishing results derived from it, but not redistributing the raw data, so keep `data/bronze/bsd/` private.
- `data/bronze/bsd/` is git-ignored and the only copy: if the API goes away it can't be downloaded again. Back it up, including `state.sqlite`, to private storage.

The state file can be queried directly (read-only, so it can't change anything or get in the way of a running backfill):

```bash
sqlite3 -readonly -header -column data/bronze/bsd/state.sqlite \
  "SELECT kind, status, COUNT(*) AS n FROM jobs GROUP BY kind, status ORDER BY kind, status;"
```

`jobs` has one row per season list or match-detail fetch (status, attempts, last error, a JSON summary of what was saved); `requests` has every API call (UTC time, URL without the token, HTTP status, duration, bytes).

These matches are not yet in silver or gold.

## Adding a new season

1. Export the season in the same format as `pl_2526.csv` into `data/bronze/`, named `pl_YYYY.csv` with the two-digit start and end years (e.g. `pl_2728.csv`). A season in progress is fine: played matches with a score, unplayed fixtures with a blank score or left out. Overwrite the file as results come in.
2. Add the file to the source list in `config/pipeline.toml`. (The run stops if a file in bronze isn't listed.)
3. Run the pipeline. Only the new file is parsed; the other sources are reused. If a newly promoted team's name could match more than one team, or only partly matches one, the run stops and names it.
4. Add any new point deductions to `point_deduction.csv`.
