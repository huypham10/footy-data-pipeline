import pandas as pd
import pytest

from helpers import round_robin
from footy_data_pipeline.silver.checks import check_one_match_per_team_per_date, check_round_robin, check_seasons
from footy_data_pipeline.silver.pipeline import parse_score, season_bounds, standardize_deductions, standardize_matches

SCHEDULE = {"filename_season": r"^pl_\d{2}(?P<end_yy>\d{2})\.csv$"}
HISTORICAL = {"result_codes": {"home_win": "H", "draw": "D", "away_win": "A"}}


def raw(rows, cols=("round", "date", "home", "away", "score")):
    df = pd.DataFrame(rows, columns=list(cols))
    df.insert(0, "source_id", "src")
    df["source_row"] = range(2, len(df) + 2)
    return df


@pytest.mark.parametrize("text,expected", [
    ("1–0", (1, 0)), ("2-1", (2, 1)), (" 10 : 3 ", (10, 3)), ("0—0", (0, 0)),
    ("", None), ("1–", None), ("(4) 1–1 (3)", None), ("a-b", None),
])
def test_parse_score(text, expected):
    assert parse_score(text) == expected


def test_schedule_file_season_ends_the_year_after_its_first_match():
    df = raw([["1", "2024-08-16", "A", "B", "1–0"], ["2", "2025-05-25", "B", "A", "0–2"]])
    out, problems = standardize_matches(df, SCHEDULE, "pl_2425.csv")
    assert problems == []
    assert set(out["season_end_year"]) == {2025}
    assert list(out["result"]) == ["H", "A"]
    assert list(out["home_goals"]) == [1, 0]


def test_file_name_disagreeing_with_data_fails():
    df = raw([["1", "2024-08-16", "A", "B", "1–0"], ["2", "2025-05-25", "B", "A", "0–2"]])
    _, problems = standardize_matches(df, SCHEDULE, "pl_2324.csv")
    assert any("file name says season ending '24'" in p for p in problems)


def test_unparseable_values_are_reported_with_line_numbers():
    df = raw([["1", "2024-08-16", "A", "B", "1–0"], ["x", "16/08/2024", "", "A", "?"]])
    _, problems = standardize_matches(df, SCHEDULE, "pl_2425.csv")
    text = "\n".join(problems)
    assert "date at line 3" in text and "round at line 3" in text
    assert "missing home team at line 3" in text and "unparseable score at line 3" in text


def test_result_column_must_agree_with_goals():
    cols = ("season", "round", "date", "home", "away", "home_goals", "away_goals", "result")
    df = raw([["2024", "1", "2023-08-12", "A", "B", "2", "1", "H"],
              ["2024", "2", "2024-05-12", "B", "A", "1", "1", "A"]], cols)
    _, problems = standardize_matches(df, HISTORICAL, "hist.csv")
    assert problems == ["hist.csv: result column disagrees with goals at line 3"]


def test_season_ending_in_july_passes():
    # 2019/20 finished on 26 July 2020: a month cut-off rule would misassign these matches.
    m = pd.DataFrame({
        "season_end_year": [2020, 2020, 2021, 2021],
        "match_date": pd.to_datetime(["2019-08-09", "2020-07-26", "2020-09-12", "2021-05-23"]),
        "source_id": "s", "home_team_raw": ["A", "B", "A", "B"], "away_team_raw": ["B", "A", "B", "A"],
        "status": "played",
    })
    assert check_seasons(m) == []


def test_missing_and_overlapping_seasons_fail():
    m = pd.DataFrame({
        "season_end_year": [2020, 2020, 2022, 2022, 2023, 2023],
        "match_date": pd.to_datetime(["2019-08-01", "2020-05-01", "2022-01-10", "2022-08-10", "2022-08-05", "2023-05-01"]),
        "source_id": ["a", "a", "a", "a", "b", "b"],
        "home_team_raw": ["A", "B"] * 3, "away_team_raw": ["B", "A"] * 3, "status": "played",
    })
    problems = check_seasons(m)
    assert "missing seasons: 2021" in problems
    assert any("season 2022: matches run" in p for p in problems)   # starts in 2022, not 2021
    assert "seasons 2022 and 2023 overlap in time" in problems


def test_round_robin_detects_missing_and_duplicate_fixtures():
    m = round_robin({2024: ["A", "B", "C"]})
    assert check_round_robin(m) == []
    broken = pd.concat([m.iloc[1:], m.iloc[[1]]])  # drop one fixture, duplicate another
    problems = check_round_robin(broken)
    assert any("listed more than once" in p for p in problems)
    assert any("1 fixtures missing" in p for p in problems)


def test_team_playing_twice_on_one_date_fails():
    m = round_robin({2024: ["A", "B", "C"]})
    m.loc[1, "match_date"] = m.loc[0, "match_date"]  # A plays two matches on the same day
    assert check_one_match_per_team_per_date(m)


def test_deductions_default_day_sign_and_season():
    bounds = season_bounds(round_robin({2023: ["A", "B"], 2024: ["A", "B"]}, start_month=8))
    bounds.loc[2023, "last"] = pd.Timestamp("2023-05-28")
    bounds.loc[2024, "last"] = pd.Timestamp("2024-05-19")
    df = pd.DataFrame({
        "source_id": "ded", "source_row": [2, 3],
        "team": ["A", "B"], "points": ["6", "2"], "date": ["2023-11", "2023-07-01"],
    })
    out, problems = standardize_deductions(df, 15, "d.csv", bounds)
    assert problems == []
    assert list(out["points"]) == [-6, -2]
    assert list(out["effective_date"]) == [pd.Timestamp("2023-11-15"), pd.Timestamp("2023-07-01")]
    assert list(out["date_precision"]) == ["month", "day"]
    assert list(out["season_end_year"]) == [2024, 2024]   # off-season date belongs to the coming season


@pytest.mark.parametrize("points,date,message", [
    ("0", "2023-11", "positive integer"),
    ("-3", "2023-11", "positive integer"),
    ("3", "Nov 2023", "YYYY-MM"),
    ("3", "2023-13", "invalid date"),
    ("3", "2030-01", "after the last season"),
])
def test_bad_deductions_fail(points, date, message):
    bounds = pd.DataFrame({"first": [pd.Timestamp("2023-08-11")], "last": [pd.Timestamp("2024-05-19")]}, index=[2024])
    df = pd.DataFrame({"source_id": ["ded"], "source_row": [2], "team": ["A"], "points": [points], "date": [date]})
    out, problems = standardize_deductions(df, 15, "d.csv", bounds)
    assert out is None and message in problems[0]


# --- a season in progress ------------------------------------------------------------

def test_fixture_without_score_is_scheduled():
    df = raw([["1", "2026-08-21", "A", "B", "2–1"], ["1", "2026-08-22", "C", "D", ""]])
    out, problems = standardize_matches(df, SCHEDULE, "pl_2627.csv")
    assert problems == []
    assert list(out["status"]) == ["played", "scheduled"]
    assert out["home_goals"].isna().tolist() == [False, True] and out["result"].isna().tolist() == [False, True]
    assert set(out["season_end_year"]) == {2027}   # partial file: all matches in 2026, season 2026/27


def test_historical_row_without_goals_is_scheduled():
    cols = ("season", "round", "date", "home", "away", "home_goals", "away_goals", "result")
    df = raw([["2024", "1", "2023-08-12", "A", "B", "2", "1", "H"],
              ["2024", "2", "2023-08-19", "B", "A", "", "", ""]], cols)
    out, problems = standardize_matches(df, HISTORICAL, "hist.csv")
    assert problems == [] and list(out["status"]) == ["played", "scheduled"]


def in_progress(m: pd.DataFrame, season: int, keep_played: int) -> pd.DataFrame:
    """Mark all but the first `keep_played` fixtures of a season as not played yet."""
    m = m.copy()
    idx = m.index[m["season_end_year"] == season][keep_played:]
    m.loc[idx, "status"] = "scheduled"
    return m


def two_seasons() -> pd.DataFrame:
    m = round_robin({2023: ["A", "B", "C"], 2024: ["A", "B", "C"]})
    last_2023 = m.index[m["season_end_year"] == 2023][-1]
    m.loc[last_2023, "match_date"] = pd.Timestamp("2023-05-01")   # a complete season ends in its end year
    return m


def test_only_the_latest_season_may_be_in_progress():
    m = two_seasons()
    assert check_seasons(in_progress(m, 2024, 2)) == []
    assert check_round_robin(in_progress(m, 2024, 2)) == []
    problems = check_seasons(in_progress(m, 2023, 2))
    assert any("season 2023: incomplete" in p and "only the latest season" in p for p in problems)


def test_season_in_progress_may_lack_fixtures_but_not_repeat_them():
    m = two_seasons()
    partial = m[(m["season_end_year"] == 2023) | (m.index < 8)]          # 2024: 2 of 6 fixtures listed
    assert check_seasons(partial) == [] and check_round_robin(partial) == []
    dup = pd.concat([partial, partial.iloc[[-1]]])
    assert any("season 2024: fixture listed more than once" in p for p in check_round_robin(dup))


def test_season_in_progress_ending_before_its_end_year_passes():
    m = round_robin({2024: ["A", "B", "C"]}, start_month=8)
    m = m[m.index < 3]                                                      # all in 2023
    assert m["match_date"].dt.year.unique().tolist() == [2023]
    assert check_seasons(m) == []


def test_deduction_after_the_last_match_belongs_to_the_season_in_progress():
    bounds = pd.DataFrame({"first": [pd.Timestamp("2025-08-15"), pd.Timestamp("2026-08-21")],
                           "last": [pd.Timestamp("2026-05-24"), pd.Timestamp("2026-12-03")]}, index=[2026, 2027])
    df = pd.DataFrame({"source_id": ["ded"], "source_row": [2], "team": ["A"], "points": ["3"], "date": ["2027-01"]})
    _, problems = standardize_deductions(df, 15, "d.csv", bounds)
    assert "after the last season" in problems[0]
    out, problems = standardize_deductions(df, 15, "d.csv", bounds, open_season=2027)
    assert problems == [] and list(out["season_end_year"]) == [2027]
