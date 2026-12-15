from __future__ import annotations

from itertools import permutations

import pandas as pd


def round_robin(teams_by_season: dict[int, list[str]], start_month: int = 8, source_id: str = "test") -> pd.DataFrame:
    """A silver-shaped match table: every ordered pair once per season, one day apart."""
    rows = []
    for season, teams in teams_by_season.items():
        start = pd.Timestamp(season - 1, start_month, 1)
        for k, (h, a) in enumerate(permutations(teams, 2)):
            rows.append({
                "season_end_year": season,
                "match_date": start + pd.Timedelta(days=k),
                "home_team_raw": h,
                "away_team_raw": a,
                "status": "played",
                "home_goals": 1,
                "away_goals": 0,
                "result": "H",
                "source_id": source_id,
                "source_row": k + 2,
            })
    return pd.DataFrame(rows)


TEAM_CFG = {
    "token_synonyms": {"utd": "united"},
    "generic_tokens": ["united", "city", "town", "athletic", "fc"],
    "min_abbreviation_length": 3,
    "display_name": "longest",
}
