import pandas as pd
import pytest

from helpers import TEAM_CFG, round_robin
from footy_data_pipeline.errors import PipelineError
from footy_data_pipeline.gold.teams import NameRules, check_adjustment_teams, compare_names, normalize, resolve

RULES = NameRules.from_config(TEAM_CFG)

BASE = ["Manchester City", "Manchester Utd", "Sheffield Utd", "Sheffield Weds"]


def team_of(aliases):
    return dict(zip(aliases["raw_name"], aliases["team_id"]))


def test_normalize():
    assert normalize("Nott'ham Forest", RULES) == "nottham forest"
    assert normalize("Sheffield Utd", RULES) == normalize("Sheffield United", RULES)
    assert normalize("  Brighton & Hove  ", RULES) == "brighton hove"


@pytest.mark.parametrize("a,b,method", [
    ("Sheffield Utd", "Sheffield United", "normalized"),
    ("Newcastle Utd", "Newcastle", "generic_words"),
    ("Nott'ham Forest", "Nottingham", "abbreviation"),
    ("Hull City", "Huddersfield", None),
    ("Blackburn", "Blackpool", None),
    ("Leicester City", "Leeds United", None),
])
def test_compare_names(a, b, method):
    assert compare_names(a, b, RULES)[0] == method


def test_resolves_cross_source_variants_without_merging_distinct_clubs():
    m = round_robin({
        2023: BASE + ["Newcastle Utd", "Nott'ham Forest"],
        2024: ["Manchester City", "Manchester Utd", "Sheffield United", "Newcastle", "Nottingham", "Luton Town"],
    })
    ids = team_of(resolve(m, TEAM_CFG))
    assert ids["Sheffield Utd"] == ids["Sheffield United"]
    assert ids["Newcastle Utd"] == ids["Newcastle"]
    assert ids["Nott'ham Forest"] == ids["Nottingham"]
    # same distinctive word, but they play in the same season -> different clubs
    assert ids["Manchester City"] != ids["Manchester Utd"]
    assert ids["Sheffield Utd"] != ids["Sheffield Weds"]
    assert len(set(ids.values())) == 7


def test_ids_are_stable_when_new_seasons_and_names_arrive():
    first = resolve(round_robin({2023: BASE}), TEAM_CFG)
    m = round_robin({2023: BASE, 2024: ["Manchester City", "Manchester Utd", "Sheffield United", "Luton Town"]})
    second = resolve(m, TEAM_CFG, existing=first)
    before, after = team_of(first), team_of(second)
    assert all(after[n] == before[n] for n in before)
    assert after["Sheffield United"] == before["Sheffield Utd"]
    assert after["Luton Town"] == max(before.values()) + 1


def test_existing_mapping_is_authoritative():
    m = round_robin({2023: ["A Town", "B"], 2024: ["A Town", "B"]})
    existing = resolve(m, TEAM_CFG)
    existing.loc[existing["raw_name"] == "B", "team_id"] = 99
    assert team_of(resolve(m, TEAM_CFG, existing=existing))["B"] == 99


def test_name_matching_two_teams_is_ambiguous():
    # "Sheffield" could be Sheffield Utd or Sheffield Weds (neither shares a season with it)
    m = round_robin({2023: ["Sheffield Utd", "Sheffield Weds", "X"], 2024: ["Sheffield", "X", "Y"]})
    with pytest.raises(PipelineError, match="could be the same team as several others"):
        resolve(m, TEAM_CFG)


def test_partial_match_is_uncertain():
    m = round_robin({2023: ["West Ham", "X"], 2024: ["West Brom", "X"]})
    with pytest.raises(PipelineError, match="uncertain match between 'West Ham' and 'West Brom'"):
        resolve(m, TEAM_CFG)


def test_deduction_team_must_be_known_and_play_in_that_season():
    m = round_robin({2023: ["Nott'ham Forest", "B"], 2024: ["Nottingham", "C"]})
    aliases = resolve(m, TEAM_CFG)
    adj = pd.DataFrame({
        "season_end_year": 2024,
        "team_raw": ["Nott'ham Forest", "Nottingham", "Everton", "B"],
        "points": -4,
        "effective_date": pd.Timestamp("2024-03-15"),
        "source_row": [2, 3, 4, 5],
    })
    assert check_adjustment_teams(adj, aliases, m, TEAM_CFG) == [
        "line 4: team 'Everton' does not match any team in the match data",
        "line 5: 'B' did not play in season 2024 (deduction dated 2024-03-15)",
    ]
