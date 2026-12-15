import numpy as np
import pandas as pd
import pytest

from footy_data_pipeline.errors import PipelineError
from footy_data_pipeline.gold.pipeline import (
    build_fact_team_match, build_final_standings, build_seasons_and_outcomes, write_duckdb,
)
from footy_data_pipeline.gold.standings import StandingsRules

RULES = StandingsRules(3, 1, 0, ("points", "goal_difference", "goals_for"))


def fact_match(rows):
    """rows: (season, date, home, away, home_goals, away_goals)"""
    df = pd.DataFrame(rows, columns=["season_id", "match_date", "home_team_id", "away_team_id", "home_goals", "away_goals"])
    df["match_date"] = pd.to_datetime(df["match_date"])
    df["match_id"] = range(1, len(df) + 1)
    df["status"] = np.where(df["home_goals"].isna(), "scheduled", "played")
    return df.astype({"home_goals": "Int64", "away_goals": "Int64"})


NO_ADJ = pd.DataFrame(columns=["season_id", "team_id", "points"])


def test_team_match_number_follows_dates_and_points_follow_rules():
    fm = fact_match([
        (2024, "2023-08-20", 1, 2, 2, 0),
        (2024, "2023-08-10", 2, 1, 1, 1),   # earlier date, listed later
    ])
    tm = build_fact_team_match(fm, RULES).set_index(["team_id", "match_id"])
    assert tm.loc[(1, 2), "team_match_number"] == 1 and tm.loc[(1, 1), "team_match_number"] == 2
    assert tm.loc[(1, 1), ["result", "points"]].tolist() == ["W", 3]
    assert tm.loc[(2, 2), ["result", "points", "is_home"]].tolist() == ["D", 1, True]


def two_season_league():
    # season 2023: teams 1, 2, 3 (3 finishes bottom); season 2024: 1, 2, 4.
    return fact_match([
        (2023, "2022-08-01", 1, 2, 1, 0), (2023, "2022-08-08", 2, 3, 2, 0), (2023, "2022-08-15", 3, 1, 0, 1),
        (2023, "2023-01-01", 2, 1, 1, 1), (2023, "2023-01-08", 3, 2, 0, 0), (2023, "2023-01-15", 1, 3, 3, 0),
        (2024, "2023-08-01", 1, 2, 0, 1), (2024, "2023-08-08", 2, 4, 1, 1), (2024, "2023-08-15", 4, 1, 2, 0),
        (2024, "2024-01-01", 2, 1, 0, 0), (2024, "2024-01-08", 4, 2, 0, 3), (2024, "2024-01-15", 1, 4, 1, 1),
    ])


def test_relegation_from_membership_and_fallback_for_latest_season():
    fm = two_season_league()
    final = build_final_standings(fm, NO_ADJ, RULES)
    seasons, team_season = build_seasons_and_outcomes(fm, final, NO_ADJ, fallback_relegated=1)
    s = seasons.set_index("season_id")
    assert s.loc[2023, ["n_relegated", "relegation_basis"]].tolist() == [1, "membership"]
    assert s.loc[2024, ["n_relegated", "relegation_basis", "label"]].tolist() == [1, "rule", "2023/24"]
    ts = team_season.set_index(["season_id", "team_id"])
    assert ts.loc[(2023, 3), "was_relegated"]
    assert pd.isna(ts.loc[(2023, 1), "was_promoted"])                  # first season: unknown
    assert ts.loc[(2024, 4), "was_promoted"] and not ts.loc[(2024, 1), "was_promoted"]
    bottom_2024 = final[(final["season_id"] == 2024)].nlargest(1, "position")["team_id"].item()
    assert ts.loc[(2024, bottom_2024), "was_relegated"]


def test_deduction_changes_official_position_only():
    fm = two_season_league()
    adj = pd.DataFrame({"season_id": [2023], "team_id": [1], "points": [-10]})
    final = build_final_standings(fm, adj, RULES).set_index(["season_id", "team_id"])
    assert final.loc[(2023, 1), "position_onpitch"] == 1
    assert final.loc[(2023, 1), "position"] == 3
    assert final.loc[(2023, 1), "points"] == final.loc[(2023, 1), "points_onpitch"] - 10


def test_database_constraints_reject_bad_data(tmp_path):
    tables = {name: pd.DataFrame() for name in [
        "dim_source", "dim_season", "dim_team", "map_team_alias", "fact_match", "fact_team_match",
        "fact_team_season", "fact_points_adjustment", "fact_final_standing"]}
    tables["dim_source"] = pd.DataFrame([
        {"source_id": "a", "kind": "matches", "format": "f", "file_name": "x", "sha256": "h", "rows_read": 1, "blank_rows_skipped": 0},
        {"source_id": "a", "kind": "matches", "format": "f", "file_name": "y", "sha256": "h", "rows_read": 1, "blank_rows_skipped": 0},
    ])
    db = tmp_path / "gold.duckdb"
    with pytest.raises(PipelineError, match="loading dim_source"):
        write_duckdb(tables, db)
    assert not db.exists()   # a failed load leaves no database behind


def test_season_in_progress_has_unknown_relegation_and_previous_season_uses_membership():
    fm = two_season_league()
    second_half = (fm["season_id"] == 2024) & (fm["match_date"] >= "2024-01-01")
    fm.loc[second_half, ["home_goals", "away_goals"]] = pd.NA
    fm.loc[second_half, "status"] = "scheduled"

    tm = build_fact_team_match(fm, RULES)
    assert len(tm) == 2 * (len(fm) - second_half.sum())             # scheduled fixtures left out
    final = build_final_standings(fm, NO_ADJ, RULES)
    assert set(final.loc[final["season_id"] == 2024, "played"]) == {2}
    seasons, team_season = build_seasons_and_outcomes(fm, final, NO_ADJ, fallback_relegated=1)
    s = seasons.set_index("season_id")
    assert s.loc[2023, "relegation_basis"] == "membership"
    assert s.loc[2024, ["relegation_basis", "is_complete", "n_matches", "n_matches_played"]].tolist() == [
        "unknown", False, 6, 3]
    assert pd.isna(s.loc[2024, "n_relegated"])
    assert team_season.loc[team_season["season_id"] == 2024, "was_relegated"].isna().all()


def test_team_with_no_match_played_yet_is_in_the_table():
    fm = fact_match([
        (2024, "2023-08-01", 1, 2, 1, 0),
        (2024, "2023-08-08", 3, 1, None, None),
    ])
    final = build_final_standings(fm, NO_ADJ, RULES).set_index("team_id")
    assert final.loc[3, ["played", "points", "position"]].tolist() == [0, 0, 2]   # level with team 2
