"""Validation gates. Each check returns a list of problems (empty = passed)."""
from __future__ import annotations

import pandas as pd

from ..errors import examples


def season_completeness(m: pd.DataFrame) -> pd.DataFrame:
    """Per season: teams, matches played, scheduled, expected; complete = full double round
    robin played. Teams are counted over played and scheduled fixtures."""
    rows = []
    for season, s in m.groupby("season_end_year"):
        n = len(set(s["home_team_raw"]) | set(s["away_team_raw"]))
        played = int((s["status"] == "played").sum())
        rows.append({"season": season, "n_teams": n, "played": played,
                     "scheduled": int((s["status"] == "scheduled").sum()),
                     "expected": n * (n - 1), "complete": played == n * (n - 1)})
    return pd.DataFrame(rows).set_index("season")


def check_seasons(m: pd.DataFrame) -> list[str]:
    """Each season: first match in (end year - 1); last match in end year (a season still in
    progress may not have reached it yet); single source; no overlap; no gaps; only the latest
    season may be incomplete."""
    problems = []
    g = m.groupby("season_end_year").agg(
        first=("match_date", "min"), last=("match_date", "max"), sources=("source_id", "unique")
    ).sort_index()
    completeness = season_completeness(m)
    latest = g.index.max()

    for season, row in g.iterrows():
        complete = completeness.loc[season, "complete"]
        last_ok = row["last"].year == season or (not complete and row["last"].year == season - 1)
        if row["first"].year != season - 1 or not last_ok:
            problems.append(
                f"season {season}: matches run {row['first'].date()} to {row['last'].date()}, "
                f"expected to start in {season - 1} and end in {season}"
            )
        if not complete and season != latest:
            c = completeness.loc[season]
            problems.append(
                f"season {season}: incomplete ({c['played']} of {c['expected']} matches played, "
                f"{c['scheduled']} without a score); only the latest season may be in progress"
            )
        if len(row["sources"]) > 1:
            problems.append(f"season {season}: found in more than one source ({examples(sorted(row['sources']))})")

    seasons = g.index.tolist()
    missing = sorted(set(range(seasons[0], seasons[-1] + 1)) - set(seasons))
    if missing:
        problems.append(f"missing seasons: {examples(missing)}")

    for prev, nxt in zip(seasons, seasons[1:]):
        if g.loc[prev, "last"] >= g.loc[nxt, "first"]:
            problems.append(f"seasons {prev} and {nxt} overlap in time")
    return problems


def check_round_robin(m: pd.DataFrame) -> list[str]:
    """Each season is a double round robin: every ordered (home, away) pair exactly once.
    The latest season, if still in progress, only needs no fixture to appear twice
    (played or scheduled); its missing fixtures are simply not played yet."""
    problems = []
    latest = m["season_end_year"].max()
    for season, s in m.groupby("season_end_year"):
        teams = sorted(set(s["home_team_raw"]) | set(s["away_team_raw"]))
        n = len(teams)
        pairs = s.groupby(["home_team_raw", "away_team_raw"]).size()
        dupes = pairs[pairs > 1]
        if not dupes.empty:
            problems.append(f"season {season}: fixture listed more than once: {examples(dupes.index)}")
        if season == latest and (s["status"] == "played").sum() < n * (n - 1):
            continue
        expected = {(h, a) for h in teams for a in teams if h != a}
        absent = sorted(expected - set(pairs.index))
        if absent:
            problems.append(
                f"season {season}: {n} teams but {len(absent)} fixtures missing: {examples(absent)}"
            )
    return problems


def check_one_match_per_team_per_date(m: pd.DataFrame) -> list[str]:
    """Played matches only: scheduled dates can be placeholders that move."""
    m = m[m["status"] == "played"]
    long = pd.concat([
        m[["season_end_year", "match_date", "home_team_raw"]].set_axis(["season", "date", "team"], axis=1),
        m[["season_end_year", "match_date", "away_team_raw"]].set_axis(["season", "date", "team"], axis=1),
    ])
    counts = long.groupby(["season", "date", "team"]).size()
    clashes = counts[counts > 1]
    if clashes.empty:
        return []
    return [f"team plays twice on the same date: {examples((t, str(d.date())) for _, d, t in clashes.index)}"]


def check_home_away_differ(m: pd.DataFrame) -> list[str]:
    same = m[m["home_team_raw"] == m["away_team_raw"]]
    if same.empty:
        return []
    return [f"home and away team are the same: {examples(zip(same['source_id'], same['source_row']))}"]


def silver_match_checks(m: pd.DataFrame) -> list[str]:
    return (
        check_home_away_differ(m)
        + check_seasons(m)
        + check_round_robin(m)
        + check_one_match_per_team_per_date(m)
    )
