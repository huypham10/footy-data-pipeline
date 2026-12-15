"""League table ranking engine.

One function, `rank`, orders teams by the tie-breakers listed in config. It is used for
the final table and (stage 3) for the table after every match date, so the two can never
disagree.

Tie-breakers are applied in config order. Table criteria (points, goal_difference,
goals_for, wins) use each team's whole record. Head-to-head criteria (h2h_*) use only the
matches between the teams still level at that point, as a mini-table; if a head-to-head
criterion splits a group only partly, the next criterion is computed within the smaller
group. Teams still level after the last criterion share a position.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Callable, Iterable

from ..errors import PipelineError

# (home_team, away_team, home_goals, away_goals)
MatchResult = tuple[int, int, int, int]


@dataclass(frozen=True)
class StandingsRules:
    points_win: int
    points_draw: int
    points_loss: int
    tiebreakers: tuple[str, ...]

    @classmethod
    def from_config(cls, cfg: dict) -> "StandingsRules":
        tiebreakers = tuple(cfg["tiebreakers"])
        unknown = [t for t in tiebreakers if t not in TABLE_CRITERIA and t not in H2H_CRITERIA]
        if unknown:
            raise PipelineError(f"config: unknown tie-breakers {unknown}; "
                                f"known: {sorted(TABLE_CRITERIA) + sorted(H2H_CRITERIA)}")
        if not tiebreakers:
            raise PipelineError("config: rules.tiebreakers is empty")
        return cls(int(cfg["points_win"]), int(cfg["points_draw"]), int(cfg["points_loss"]), tiebreakers)

    def points(self, goals_for: int, goals_against: int) -> int:
        if goals_for > goals_against:
            return self.points_win
        return self.points_draw if goals_for == goals_against else self.points_loss


@dataclass
class Record:
    """A team's accumulated record. `points` includes adjustments; `points_onpitch` doesn't."""
    played: int = 0
    won: int = 0
    drawn: int = 0
    lost: int = 0
    goals_for: int = 0
    goals_against: int = 0
    points_onpitch: int = 0
    points_adjustment: int = 0

    @property
    def points(self) -> int:
        return self.points_onpitch + self.points_adjustment

    @property
    def goal_difference(self) -> int:
        return self.goals_for - self.goals_against

    def add_result(self, goals_for: int, goals_against: int, rules: StandingsRules) -> None:
        self.played += 1
        self.goals_for += goals_for
        self.goals_against += goals_against
        if goals_for > goals_against:
            self.won += 1
        elif goals_for == goals_against:
            self.drawn += 1
        else:
            self.lost += 1
        self.points_onpitch += rules.points(goals_for, goals_against)


@dataclass(frozen=True)
class Placing:
    position: int
    tiebreak_used: str | None  # criterion that separated the team; None if position is shared
    shared: bool


TABLE_CRITERIA: dict[str, Callable[[Record, bool], int]] = {
    "points": lambda r, onpitch: r.points_onpitch if onpitch else r.points,
    "goal_difference": lambda r, _: r.goal_difference,
    "goals_for": lambda r, _: r.goals_for,
    "wins": lambda r, _: r.won,
}
H2H_CRITERIA = ("h2h_points", "h2h_goal_difference", "h2h_goals_for", "h2h_away_goals")


def _h2h_values(group: list[int], matches: list[MatchResult], criterion: str,
                rules: StandingsRules) -> dict[int, int]:
    members = set(group)
    pts, gd, gf, away = (defaultdict(int) for _ in range(4))
    for h, a, hg, ag in matches:
        if h in members and a in members:
            pts[h] += rules.points(hg, ag)
            pts[a] += rules.points(ag, hg)
            gd[h] += hg - ag
            gd[a] += ag - hg
            gf[h] += hg
            gf[a] += ag
            away[a] += ag
    source = {"h2h_points": pts, "h2h_goal_difference": gd, "h2h_goals_for": gf, "h2h_away_goals": away}[criterion]
    return {t: source[t] for t in group}


def rank(records: dict[int, Record], matches: Iterable[MatchResult], rules: StandingsRules,
         onpitch: bool = False) -> dict[int, Placing]:
    """Rank teams. `matches` are the results counted in `records` (needed for head-to-head).
    With onpitch=True, points adjustments are ignored."""
    matches = list(matches)
    placings: dict[int, Placing] = {}
    next_position = 1

    def resolve(group: list[int], level: int) -> None:
        nonlocal next_position
        criterion = rules.tiebreakers[level]
        if criterion in TABLE_CRITERIA:
            key = TABLE_CRITERIA[criterion]
            values = {t: key(records[t], onpitch) for t in group}
        else:
            values = _h2h_values(group, matches, criterion, rules)
        for value in sorted(set(values.values()), reverse=True):
            bucket = sorted(t for t in group if values[t] == value)
            if len(bucket) == 1:
                placings[bucket[0]] = Placing(next_position, criterion, False)
                next_position += 1
            elif level + 1 < len(rules.tiebreakers):
                resolve(bucket, level + 1)
            else:
                for t in bucket:
                    placings[t] = Placing(next_position, None, True)
                next_position += len(bucket)

    if records:
        resolve(sorted(records), 0)
    return placings
