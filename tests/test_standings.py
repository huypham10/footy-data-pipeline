import pytest

from footy_data_pipeline.errors import PipelineError
from footy_data_pipeline.gold.standings import Record, StandingsRules, rank

RULES = StandingsRules(3, 1, 0, ("points", "goal_difference", "goals_for", "h2h_points", "h2h_away_goals"))


def table(results, adjustments=None):
    """Records from (home, away, home_goals, away_goals) results."""
    records = {}
    for h, a, hg, ag in results:
        records.setdefault(h, Record()).add_result(hg, ag, RULES)
        records.setdefault(a, Record()).add_result(ag, hg, RULES)
    for team, pts in (adjustments or {}).items():
        records[team].points_adjustment += pts
    return records


def positions(placings):
    return {t: p.position for t, p in placings.items()}


def test_record_accumulates():
    r = Record()
    for gf, ga in [(2, 0), (1, 1), (0, 3)]:
        r.add_result(gf, ga, RULES)
    assert (r.played, r.won, r.drawn, r.lost, r.points, r.goal_difference) == (3, 1, 1, 1, 4, -1)


def test_points_then_goal_difference_then_goals_for():
    # 1 and 2 level on points; 2 has the better goal difference. 3 and 4 level on points and GD; 3 scored more.
    records = {
        1: Record(played=4, won=2, goals_for=5, goals_against=4, points_onpitch=6),
        2: Record(played=4, won=2, goals_for=6, goals_against=2, points_onpitch=6),
        3: Record(played=4, won=1, goals_for=5, goals_against=5, points_onpitch=3),
        4: Record(played=4, won=1, goals_for=3, goals_against=3, points_onpitch=3),
    }
    p = rank(records, [], RULES)
    assert positions(p) == {2: 1, 1: 2, 3: 3, 4: 4}
    assert p[2].tiebreak_used == "goal_difference" and p[3].tiebreak_used == "goals_for"


def test_head_to_head_breaks_a_full_tie():
    # 1 and 2 identical on points, GD, goals for; 1 beat 2 at home and drew away.
    records = {
        1: Record(points_onpitch=10, goals_for=8, goals_against=5),
        2: Record(points_onpitch=10, goals_for=8, goals_against=5),
        3: Record(points_onpitch=1),
    }
    p = rank(records, [(1, 2, 2, 1), (2, 1, 1, 1)], RULES)
    assert positions(p) == {1: 1, 2: 2, 3: 3}
    assert p[1].tiebreak_used == "h2h_points"


def test_head_to_head_away_goals():
    records = {1: Record(points_onpitch=10, goals_for=8), 2: Record(points_onpitch=10, goals_for=8)}
    p = rank(records, [(1, 2, 1, 1), (2, 1, 2, 2)], RULES)   # 1 scored 2 away, 2 scored 1 away
    assert positions(p) == {1: 1, 2: 2}
    assert p[2].tiebreak_used == "h2h_away_goals"


def test_three_way_head_to_head_uses_only_matches_between_them():
    level = dict(points_onpitch=10, goals_for=8, goals_against=5)
    records = {t: Record(**level) for t in (1, 2, 3)} | {4: Record(points_onpitch=30)}
    matches = [
        (1, 2, 1, 0), (2, 3, 1, 0), (3, 1, 0, 0), (1, 3, 1, 0),   # mini-league: 1 = 7 pts, 2 = 3, 3 = 1
        (4, 3, 0, 9),                                             # ignored: 4 is not in the tie
    ]
    p = rank(records, matches, RULES)
    assert positions(p) == {4: 1, 1: 2, 2: 3, 3: 4}


def test_still_level_after_every_tiebreaker_shares_the_position():
    records = {1: Record(points_onpitch=5), 2: Record(points_onpitch=5), 3: Record(points_onpitch=1)}
    p = rank(records, [], RULES)
    assert positions(p) == {1: 1, 2: 1, 3: 3}
    assert p[1].shared and p[1].tiebreak_used is None and not p[3].shared


def test_adjustments_count_unless_onpitch():
    records = table([(1, 2, 1, 0), (2, 1, 0, 0)], adjustments={1: -3})   # 1: 4 pts - 3 = 1; 2: 1 pt
    assert positions(rank(records, [], RULES, onpitch=True)) == {1: 1, 2: 2}
    official = rank(records, [(1, 2, 1, 0), (2, 1, 0, 0)], RULES)
    assert records[1].points == 1 and records[2].points == 1
    assert positions(official) == {1: 1, 2: 2}                 # level on points; 1 has better GD
    assert official[1].tiebreak_used == "goal_difference"


def test_config_rejects_unknown_tiebreaker():
    with pytest.raises(PipelineError, match="unknown tie-breakers"):
        StandingsRules.from_config({"points_win": 3, "points_draw": 1, "points_loss": 0,
                                    "tiebreakers": ["points", "coin_toss"]})
