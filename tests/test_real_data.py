"""End-to-end checks on the real bronze data (skipped if the files are not present)."""
from pathlib import Path

import pytest

from footy_data_pipeline import gold, silver
from footy_data_pipeline.config import load_config
from footy_data_pipeline.errors import PipelineError

CONFIG = Path(__file__).resolve().parents[1] / "config" / "pipeline.toml"


@pytest.fixture(scope="module")
def cfg():
    cfg = load_config(CONFIG)
    if not (cfg.path("bronze") / "premier-league-matches.csv").exists():
        pytest.skip("bronze data not available")
    return cfg


@pytest.fixture(scope="module")
def result(cfg):
    return silver.build(cfg)


@pytest.fixture(scope="module")
def identity(cfg, result):
    # Resolved from scratch (ignoring the committed alias file) to test the rules themselves.
    return gold.resolve_teams(result.matches, result.adjustments, cfg, existing=None)


def test_silver_keeps_raw_names(result):
    names = set(result.matches["home_team_raw"]) | set(result.matches["away_team_raw"])
    assert {"Nott'ham Forest", "Nottingham", "Newcastle Utd", "Newcastle"} <= names
    assert "team_id" not in result.matches.columns


def test_all_seasons_present_and_complete(result):
    played = result.matches[result.matches["status"] == silver.PLAYED]
    per_season = played.groupby("season_end_year").size()
    assert per_season.index.tolist() == list(range(1993, 2028))
    assert (per_season.loc[1993:1995] == 462).all()
    assert (per_season.loc[1996:2026] == 380).all()
    assert 0 < per_season.loc[2027] < 380                       # 2026/27 in progress


def test_latest_season_in_progress(gold_tables):
    s = gold_tables["dim_season"].set_index("season_id")
    assert not s.loc[2027, "is_complete"] and s.loc[2027, "relegation_basis"] == "unknown"
    assert s.loc[:2026, "is_complete"].all()
    ts = gold_tables["fact_team_season"]
    assert ts.loc[ts["season_id"] == 2027, "was_relegated"].isna().all()


def test_covid_season_kept_together(result):
    s2020 = result.matches[result.matches["season_end_year"] == 2020]
    assert s2020["match_date"].max().strftime("%Y-%m-%d") == "2020-07-26"


def test_team_identity(identity):
    aliases = identity.aliases
    ids = dict(zip(aliases["raw_name"], aliases["team_id"]))
    assert ids["Nott'ham Forest"] == ids["Nottingham"]
    assert ids["Newcastle Utd"] == ids["Newcastle"]
    assert ids["Sheffield Utd"] == ids["Sheffield United"]
    assert ids["Manchester City"] != ids["Manchester Utd"]
    assert aliases["team_id"].nunique() == 51


@pytest.fixture(scope="module")
def gold_tables(cfg, result, identity):
    return gold.assemble(result, identity.aliases, cfg).tables


def standing(tables, season, team):
    t = tables["fact_final_standing"].merge(tables["dim_team"], on="team_id")
    return t[(t["season_id"] == season) & (t["canonical_name"] == team)].iloc[0]


@pytest.mark.parametrize("season,team,position,points", [
    (2024, "Everton", 15, 40),              # -8 in 2023/24
    (2024, "Nott'ham Forest", 17, 32),      # -4
    (1997, "Middlesbrough", 19, 39),        # -3, relegated because of it
    (2010, "Portsmouth", 20, 19),           # -9
    (2012, "Manchester City", 1, 89),       # champions on goal difference
    (2012, "Manchester Utd", 2, 89),
])
def test_known_final_standings(gold_tables, season, team, position, points):
    row = standing(gold_tables, season, team)
    assert (row["position"], row["points"]) == (position, points)


def test_middlesbrough_relegated_by_deduction(gold_tables):
    row = standing(gold_tables, 1997, "Middlesbrough")
    assert row["position_onpitch"] == 14 and row["was_relegated"] and row["in_relegation_zone"]


def test_missing_deduction_is_caught(cfg, result, identity):
    without_boro = silver.SilverResult(
        result.matches, result.adjustments[result.adjustments["team_raw"] != "Middlesbrough"], result.manifest)
    with pytest.raises(PipelineError, match=r"season 1996/97: computed relegation zone"):
        gold.assemble(without_boro, identity.aliases, cfg)


def test_gold_builds_with_no_deductions_but_flags_middlesbrough(cfg, result, identity):
    none = silver.SilverResult(result.matches, result.adjustments.iloc[0:0], result.manifest)
    with pytest.raises(PipelineError) as e:
        gold.assemble(none, identity.aliases, cfg)
    problems = "\n".join(e.value.problems)
    assert "1996/97" in problems and "2023/24" not in problems   # 2023/24 deductions didn't change who went down


def test_relegation_counts_follow_history(gold_tables):
    s = gold_tables["dim_season"].set_index("season_id")
    assert s.loc[1995, "n_relegated"] == 4                 # 22 -> 20 teams
    assert (s.loc[1996:2026, "n_relegated"] == 3).all()
    assert (s.loc[:2026, "relegation_basis"] == "membership").all()   # 2025/26 checked against 2026/27


def test_deductions(result):
    a = result.adjustments
    assert a.groupby(["season_end_year", "team_raw"])["points"].sum().to_dict() == {
        (1997, "Middlesbrough"): -3,
        (2010, "Portsmouth"): -9,
        (2024, "Everton"): -8,
        (2024, "Nottingham"): -4,
    }
