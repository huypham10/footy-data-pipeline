"""Silver -> gold.

Steps:
  1. Team identity: map every raw team name in silver to a stable team_id and write
     config/team_aliases.csv; check every point deduction names a team that played that season.
  2. Dimensions and facts: seasons, teams, matches, team-matches, point adjustments (with the
     match from which each counts), team-seasons (promotion / relegation) and final standings.
  3. (stage 3, to build) per-match progression.
Gold is written to DuckDB from schema.sql, whose keys and constraints are enforced on load.

Why team identity is resolved here and not in silver (agreed design):
  - Silver is a faithful, typed, validated copy of the sources with no judgement calls.
    Deciding that "Nott'ham Forest" and "Nottingham" are the same club is a modelling
    decision, and its output (the alias map / team dimension) is a gold table.
  - Keeping it out of silver means changing the name-matching rules never requires
    rebuilding silver, and silver stays comparable line by line with bronze.

Relegation outcome = the team is missing from the next season. For the latest season (no
next season yet) it falls back to the bottom N by final position, N from config; if the latest
season is still in progress the outcome is unknown (NULL, i.e. censored).

In-progress season: fact_match keeps its unplayed fixtures (status = scheduled, no goals);
fact_team_match and the standings use played matches only, so fact_final_standing holds the
table as it stands for that season.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from .. import silver
from ..config import Config
from ..errors import PipelineError, examples
from . import teams
from .standings import Record, StandingsRules, rank

SCHEMA_SQL = Path(__file__).with_name("schema.sql")
TABLE_ORDER = [
    "dim_source", "dim_season", "dim_team", "map_team_alias", "fact_match", "fact_team_match",
    "fact_team_season", "fact_points_adjustment", "fact_final_standing",
]
MAX_TEAM_ID = 999  # match_id packs two team ids into three digits each
MEMBERSHIP, RULE, UNKNOWN = "membership", "rule", "unknown"
PLAYED = silver.PLAYED


@dataclass
class TeamIdentity:
    aliases: pd.DataFrame


@dataclass
class GoldResult:
    aliases: pd.DataFrame
    tables: dict[str, pd.DataFrame]


# --- step 1: team identity -----------------------------------------------------------

def resolve_teams(matches: pd.DataFrame, adjustments: pd.DataFrame, cfg: Config,
                  existing: pd.DataFrame | None = None) -> TeamIdentity:
    aliases = teams.resolve(matches, cfg.teams, existing)
    PipelineError.raise_if(
        teams.check_adjustment_teams(adjustments, aliases, matches, cfg.teams),
        "point deduction validation failed:",
    )
    return TeamIdentity(aliases)


# --- step 2: dimensions and facts ----------------------------------------------------

def build_fact_match(matches: pd.DataFrame, team_of: dict[str, int]) -> pd.DataFrame:
    home = matches["home_team_raw"].map(team_of).astype("int64")
    away = matches["away_team_raw"].map(team_of).astype("int64")
    if max(home.max(), away.max()) > MAX_TEAM_ID:
        raise PipelineError(f"team_id above {MAX_TEAM_ID}: match_id encoding needs widening")
    match_id = matches["match_date"].dt.strftime("%Y%m%d").astype("int64") * 1_000_000 + home * 1_000 + away
    fm = matches.drop(columns=["home_team_raw", "away_team_raw"]).rename(columns={"season_end_year": "season_id"})
    fm.insert(0, "match_id", match_id)
    fm.insert(fm.columns.get_loc("home_goals"), "home_team_id", home)
    fm.insert(fm.columns.get_loc("home_goals"), "away_team_id", away)
    return fm.sort_values(["season_id", "match_date", "kickoff_time", "match_id"], na_position="first").reset_index(drop=True)


def build_fact_team_match(fact_match: pd.DataFrame, rules: StandingsRules) -> pd.DataFrame:
    """Two rows per played match. Unplayed fixtures have no result, so they are left out."""
    fact_match = fact_match[fact_match["status"] == PLAYED].astype({"home_goals": "int64", "away_goals": "int64"})
    common = ["match_id", "season_id", "match_date"]
    sides = []
    for is_home, team, opp, gf, ga in [
        (True, "home_team_id", "away_team_id", "home_goals", "away_goals"),
        (False, "away_team_id", "home_team_id", "away_goals", "home_goals"),
    ]:
        sides.append(fact_match[common + [team, opp, gf, ga]].set_axis(
            common + ["team_id", "opponent_team_id", "goals_for", "goals_against"], axis=1
        ).assign(is_home=is_home))
    tm = pd.concat(sides, ignore_index=True).sort_values(["season_id", "team_id", "match_date"]).reset_index(drop=True)
    tm["team_match_number"] = tm.groupby(["season_id", "team_id"]).cumcount() + 1
    win, draw = tm["goals_for"] > tm["goals_against"], tm["goals_for"] == tm["goals_against"]
    tm["result"] = np.select([win, draw], ["W", "D"], "L")
    tm["points"] = np.select([win, draw], [rules.points_win, rules.points_draw], rules.points_loss).astype("int64")
    return tm[["match_id", "team_id", "season_id", "opponent_team_id", "is_home", "match_date",
               "team_match_number", "goals_for", "goals_against", "result", "points"]]


def build_fact_points_adjustment(adjustments: pd.DataFrame, aliases: pd.DataFrame,
                                 team_match: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    """Each deduction counts from the team's first match on a date after its effective date."""
    rules = teams.NameRules.from_config(cfg.teams)
    rows = []
    ordered = adjustments.sort_values(["effective_date", "source_row"]).reset_index(drop=True)
    for i, a in enumerate(ordered.itertuples(), start=1):
        team_id, problem = teams.resolve_name(a.team_raw, aliases, rules)
        if problem:  # already checked in step 1; defensive
            raise PipelineError(problem)
        later = team_match[(team_match["season_id"] == a.season_end_year) & (team_match["team_id"] == team_id)
                           & (team_match["match_date"] > a.effective_date)]
        first = later.nsmallest(1, "team_match_number")
        rows.append({
            "adjustment_id": i,
            "season_id": a.season_end_year,
            "team_id": team_id,
            "points": a.points,
            "effective_date": a.effective_date,
            "date_precision": a.date_precision,
            "applied_match_id": first["match_id"].iloc[0] if len(first) else None,
            "applied_team_match_number": first["team_match_number"].iloc[0] if len(first) else None,
            "source_id": a.source_id,
            "source_row": a.source_row,
        })
    columns = ["adjustment_id", "season_id", "team_id", "points", "effective_date", "date_precision",
               "applied_match_id", "applied_team_match_number", "source_id", "source_row"]
    return pd.DataFrame(rows, columns=columns).astype({
        "adjustment_id": "int64", "season_id": "int64", "team_id": "int64", "points": "int64",
        "effective_date": "datetime64[ns]", "applied_match_id": "Int64", "applied_team_match_number": "Int64",
        "source_row": "int64",
    })


def season_records(fact_match: pd.DataFrame, adjustments: pd.DataFrame, season: int,
                   rules: StandingsRules) -> tuple[dict[int, Record], list[tuple[int, int, int, int]]]:
    """Every team listed in the season (played or scheduled fixtures), with its played results."""
    g = fact_match[fact_match["season_id"] == season]
    records: dict[int, Record] = {t: Record() for t in sorted(set(g["home_team_id"]) | set(g["away_team_id"]))}
    p = g[g["status"] == PLAYED]
    results = [(int(h), int(a), int(hg), int(ag))
               for h, a, hg, ag in zip(p["home_team_id"], p["away_team_id"], p["home_goals"], p["away_goals"])]
    for h, a, hg, ag in results:
        records[h].add_result(hg, ag, rules)
        records[a].add_result(ag, hg, rules)
    for a in adjustments[adjustments["season_id"] == season].itertuples():
        records[a.team_id].points_adjustment += a.points
    return records, results


def build_final_standings(fact_match: pd.DataFrame, adjustments: pd.DataFrame,
                          rules: StandingsRules) -> pd.DataFrame:
    rows = []
    for season in sorted(fact_match["season_id"].unique()):
        records, results = season_records(fact_match, adjustments, season, rules)
        official = rank(records, results, rules)
        onpitch = rank(records, results, rules, onpitch=True)
        for team_id, r in records.items():
            p = official[team_id]
            rows.append({
                "season_id": season, "team_id": team_id,
                "position": p.position, "position_onpitch": onpitch[team_id].position,
                "played": r.played, "won": r.won, "drawn": r.drawn, "lost": r.lost,
                "goals_for": r.goals_for, "goals_against": r.goals_against, "goal_difference": r.goal_difference,
                "points_onpitch": r.points_onpitch, "points_adjustment": r.points_adjustment, "points": r.points,
                "tiebreak_used": p.tiebreak_used, "shared_position": p.shared,
            })
    return pd.DataFrame(rows).sort_values(["season_id", "position", "team_id"]).reset_index(drop=True)


def build_seasons_and_outcomes(fact_match: pd.DataFrame, final: pd.DataFrame, adjustments: pd.DataFrame,
                               fallback_relegated: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """dim_season and fact_team_season. Members = teams listed in the season's fixtures.
    Relegated = missing next season; latest season bottom N by rule, or unknown while in progress."""
    members = (pd.concat([fact_match[["season_id", "home_team_id"]].set_axis(["season_id", "team_id"], axis=1),
                          fact_match[["season_id", "away_team_id"]].set_axis(["season_id", "team_id"], axis=1)])
               .groupby("season_id")["team_id"].agg(set).to_dict())
    adj_total = adjustments.groupby(["season_id", "team_id"])["points"].sum().to_dict()
    season_rows, team_rows = [], []
    for s in sorted(members):
        n = len(members[s])
        g = fact_match[fact_match["season_id"] == s]
        played = g[g["status"] == PLAYED]
        complete = len(played) == n * (n - 1)
        table = final[final["season_id"] == s]
        if s + 1 in members:
            relegated, basis = members[s] - members[s + 1], MEMBERSHIP
        elif complete:
            relegated, basis = set(table.loc[table["position"] > n - fallback_relegated, "team_id"]), RULE
        else:
            relegated, basis = None, UNKNOWN
        season_rows.append({
            "season_id": s, "label": f"{s - 1}/{s % 100:02d}",
            "start_date": g["match_date"].min(), "end_date": g["match_date"].max(),
            "last_played_date": played["match_date"].max(),
            "n_teams": n, "n_matchdays": 2 * (n - 1), "n_matches": len(g), "n_matches_played": len(played),
            "n_relegated": None if relegated is None else len(relegated), "relegation_basis": basis,
            "is_complete": complete,
        })
        for t in sorted(members[s]):
            team_rows.append({
                "season_id": s, "team_id": t,
                "was_promoted": (t not in members[s - 1]) if s - 1 in members else None,
                "was_relegated": None if relegated is None else t in relegated, "relegation_basis": basis,
                "points_adjustment": adj_total.get((s, t), 0),
            })
    dim_season = pd.DataFrame(season_rows).astype({"n_relegated": "Int64"})
    team_season = pd.DataFrame(team_rows).astype({"was_promoted": "boolean", "was_relegated": "boolean"})
    return dim_season, team_season


def build_dim_team(aliases: pd.DataFrame, team_season: pd.DataFrame) -> pd.DataFrame:
    span = team_season.groupby("team_id")["season_id"].agg(first_season_id="min", last_season_id="max", n_seasons="nunique")
    dim = aliases.groupby("team_id", as_index=False)["canonical_name"].first()
    dim = dim.join(span, on="team_id")
    return dim.astype({"first_season_id": "Int64", "last_season_id": "Int64"}).assign(
        n_seasons=dim["n_seasons"].fillna(0).astype("int64"))


def build_map_team_alias(aliases: pd.DataFrame) -> pd.DataFrame:
    m = aliases[["raw_name", "team_id", "match_method", "matched_to"]].copy()
    m["matched_to"] = m["matched_to"].replace("", pd.NA)
    return m


# --- gold validation gates -----------------------------------------------------------

def check_gold(tables: dict[str, pd.DataFrame]) -> list[str]:
    problems = []
    final, season, names = tables["fact_final_standing"], tables["dim_season"], tables["dim_team"]
    name_of = dict(zip(names["team_id"], names["canonical_name"]))
    s = final.merge(season[["season_id", "n_matchdays", "is_complete"]], on="season_id")

    # A complete season: every team played n_matchdays. In progress: nobody beyond it.
    wrong_played = s[(s["is_complete"] & (s["played"] != s["n_matchdays"])) | (s["played"] > s["n_matchdays"])]
    if not wrong_played.empty:
        problems.append(f"teams with the wrong number of matches: "
                        f"{examples(zip(wrong_played['season_id'], wrong_played['team_id'].map(name_of)))}")
    totals = final.groupby("season_id")[["won", "lost", "goals_for", "goals_against"]].sum()
    unbalanced = totals[(totals["won"] != totals["lost"]) | (totals["goals_for"] != totals["goals_against"])]
    if not unbalanced.empty:
        problems.append(f"seasons where wins/losses or goals for/against don't balance: {examples(unbalanced.index)}")

    # Computed relegation zone must equal the teams missing from the next season.
    for row in season[season["relegation_basis"] == MEMBERSHIP].itertuples():
        table = final[final["season_id"] == row.season_id]
        zone = set(table.loc[table["position"] > row.n_teams - row.n_relegated, "team_id"])
        actual = set(tables["fact_team_season"].query("season_id == @row.season_id and was_relegated")["team_id"])
        if zone != actual:
            problems.append(
                f"season {row.label}: computed relegation zone {sorted(map(name_of.get, zone))} but missing "
                f"next season {sorted(map(name_of.get, actual))}; a points deduction may be missing from "
                f"the deductions file, or the match data is wrong"
            )
    # Teams sharing a position must not sit on both sides of the relegation line (finished seasons).
    done = season[season["is_complete"]]
    line = dict(zip(done["season_id"], done["n_teams"] - done["n_relegated"]))
    shared = final[final["shared_position"]].groupby(["season_id", "position"]).size()
    straddling = [s_id for (s_id, pos), size in shared.items()
                  if s_id in line and pos <= line[s_id] < pos + size - 1]
    if straddling:
        problems.append(f"teams sharing a position straddle the relegation line in season(s) {examples(straddling)}")
    return problems


# --- build and write -----------------------------------------------------------------

def build(cfg: Config) -> GoldResult:
    s = silver.read(cfg)
    identity = resolve_teams(s.matches, s.adjustments, cfg, teams.read_aliases(cfg.path("team_aliases")))
    return assemble(s, identity.aliases, cfg)


def assemble(s: silver.SilverResult, aliases: pd.DataFrame, cfg: Config) -> GoldResult:
    """Build and validate every gold table from silver and the resolved team aliases."""
    rules = StandingsRules.from_config(cfg.rules)
    team_of = dict(zip(aliases["raw_name"], aliases["team_id"]))

    fact_match = build_fact_match(s.matches, team_of)
    fact_team_match = build_fact_team_match(fact_match, rules)
    fact_points_adjustment = build_fact_points_adjustment(s.adjustments, aliases, fact_team_match, cfg)
    final = build_final_standings(fact_match, fact_points_adjustment, rules)
    fallback = int(cfg.rules["relegation_places_fallback"])
    dim_season, fact_team_season = build_seasons_and_outcomes(fact_match, final, fact_points_adjustment, fallback)

    # Zone = bottom n_relegated; for a season in progress (n_relegated unknown), the configured fallback.
    places = dim_season["n_relegated"].fillna(fallback).astype("int64")
    zone_line = final["season_id"].map(dict(zip(dim_season["season_id"], dim_season["n_teams"] - places)))
    final["in_relegation_zone"] = final["position"] > zone_line
    final = final.merge(fact_team_season[["season_id", "team_id", "was_relegated"]], on=["season_id", "team_id"])

    tables = {
        "dim_source": s.manifest,
        "dim_season": dim_season,
        "dim_team": build_dim_team(aliases, fact_team_season),
        "map_team_alias": build_map_team_alias(aliases),
        "fact_match": fact_match,
        "fact_team_match": fact_team_match,
        "fact_team_season": fact_team_season,
        "fact_points_adjustment": fact_points_adjustment,
        "fact_final_standing": final,
    }
    PipelineError.raise_if(check_gold(tables), "gold validation failed:")
    return GoldResult(aliases, tables)


def write_duckdb(tables: dict[str, pd.DataFrame], db_path: Path) -> None:
    """Create the database from schema.sql and load the tables. Built in a temporary file
    and moved into place, so a failed load never leaves a half-written database."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = db_path.with_name(db_path.name + ".tmp")
    tmp.unlink(missing_ok=True)
    con = duckdb.connect(str(tmp))
    try:
        con.execute(SCHEMA_SQL.read_text())
        for name in TABLE_ORDER:
            con.register("incoming", tables[name])
            try:
                con.execute(f"INSERT INTO {name} BY NAME SELECT * FROM incoming")
            except duckdb.Error as e:
                raise PipelineError(f"loading {name} into DuckDB failed: {e}") from None
            con.unregister("incoming")
    finally:
        con.close()
    os.replace(tmp, db_path)


def write(result: GoldResult, cfg: Config) -> dict[str, Path]:
    p = {"team_aliases": cfg.path("team_aliases"), "database": cfg.path("gold_db")}
    teams.write_aliases(result.aliases, p["team_aliases"])
    write_duckdb(result.tables, p["database"])
    return p
