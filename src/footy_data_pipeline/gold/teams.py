"""Team identity resolution: map every raw team name to a stable integer team_id.

Rules, in order:
  1. Names that are equal after normalisation (lowercase, punctuation removed, token
     synonyms such as utd -> united) are the same team.
  2. Names that appear in the same season are always different teams.
  3. Otherwise two names are the same team if they differ only in generic words
     (e.g. "Newcastle Utd" / "Newcastle") or if every distinctive word of the shorter name
     is an abbreviation, in order, of a word in the longer one, starting with the first
     (e.g. "Nott'ham Forest" / "Nottingham").
  A name with two possible matches, or a partial match, stops the run.

The result is written to config/team_aliases.csv. On later runs that file is read first:
its team_ids never change, and only names not yet in it are resolved.
"""
from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, field
from itertools import combinations
from pathlib import Path

import pandas as pd

from ..errors import PipelineError, examples

ALIAS_COLUMNS = [
    "team_id", "canonical_name", "raw_name", "normalized_name", "match_method", "matched_to",
    "first_season", "last_season", "n_matches",
]
SEED, NORMALIZED, GENERIC_WORDS, ABBREVIATION, LINKED = (
    "seed", "normalized", "generic_words", "abbreviation", "linked",
)
METHOD_STRENGTH = {NORMALIZED: 3, GENERIC_WORDS: 2, ABBREVIATION: 1}
DISPLAY_RULES = ("longest", "most_recent", "earliest")


@dataclass(frozen=True)
class NameRules:
    synonyms: dict[str, str]
    generic: frozenset[str]
    min_abbreviation_length: int
    display_name: str

    @classmethod
    def from_config(cls, cfg: dict) -> "NameRules":
        display = cfg.get("display_name", "longest")
        if display not in DISPLAY_RULES:
            raise PipelineError(f"config: teams.display_name must be one of {DISPLAY_RULES}, got '{display}'")
        return cls(
            synonyms={k.lower(): v.lower() for k, v in cfg.get("token_synonyms", {}).items()},
            generic=frozenset(t.lower() for t in cfg.get("generic_tokens", [])),
            min_abbreviation_length=int(cfg.get("min_abbreviation_length", 3)),
            display_name=display,
        )


# --- name comparison -----------------------------------------------------------------

def normalize(name: str, rules: NameRules) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().lower()
    s = re.sub(r"['`]", "", s)               # Nott'ham -> nottham
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    return " ".join(rules.synonyms.get(t, t) for t in s.split())


def distinctive_tokens(normalized: str, rules: NameRules) -> list[str]:
    tokens = normalized.split()
    return [t for t in tokens if t not in rules.generic] or tokens


def _is_subsequence(short: str, long: str) -> bool:
    it = iter(long)
    return all(c in it for c in short)


def tokens_match(a: str, b: str, min_len: int) -> bool:
    if a == b:
        return True
    short, long = sorted((a, b), key=len)
    return len(short) >= min_len and short[0] == long[0] and _is_subsequence(short, long)


def token_similarity(a: list[str], b: list[str], min_len: int) -> float:
    """Share of the shorter token list matched, in order, by tokens of the longer one.
    0 if the first tokens don't match."""
    small, large = sorted((a, b), key=len)
    if not small or not tokens_match(small[0], large[0], min_len):
        return 0.0
    j = matched = 0
    for t in small:
        while j < len(large) and not tokens_match(t, large[j], min_len):
            j += 1
        if j == len(large):
            break
        matched += 1
        j += 1
    return matched / len(small)


def compare_names(a: str, b: str, rules: NameRules) -> tuple[str | None, float]:
    """(method, similarity): method is set when the names are a full match."""
    na, nb = normalize(a, rules), normalize(b, rules)
    if na == nb:
        return NORMALIZED, 1.0
    da, db = distinctive_tokens(na, rules), distinctive_tokens(nb, rules)
    if da == db:
        return GENERIC_WORDS, 1.0
    sim = token_similarity(da, db, rules.min_abbreviation_length)
    return (ABBREVIATION if sim == 1.0 else None), sim


# --- usage of names in the match data ------------------------------------------------

def name_usage(matches: pd.DataFrame) -> pd.DataFrame:
    long = pd.concat([
        matches[["season_end_year", "match_date", "home_team_raw"]].set_axis(["season", "date", "name"], axis=1),
        matches[["season_end_year", "match_date", "away_team_raw"]].set_axis(["season", "date", "name"], axis=1),
    ])
    g = long.groupby("name")
    return pd.DataFrame({
        "seasons": g["season"].agg(frozenset),
        "first_season": g["season"].min(),
        "last_season": g["season"].max(),
        "first_date": g["date"].min(),
        "n_matches": g.size(),
    })


@dataclass
class _Group:
    names: set[str]
    team_id: int | None = None
    seasons: set[int] = field(default_factory=set)

    @property
    def locked(self) -> bool:
        return self.team_id is not None


# --- alias file ----------------------------------------------------------------------

def read_aliases(path: Path) -> pd.DataFrame | None:
    if not path.exists():
        return None
    df = pd.read_csv(path, dtype={"team_id": "int64", "raw_name": "string"}, keep_default_na=False)
    missing = sorted(set(ALIAS_COLUMNS) - set(df.columns))
    PipelineError.raise_if([f"column '{c}' missing" for c in missing], f"{path.name}:")
    dupes = df.loc[df["raw_name"].duplicated(), "raw_name"].tolist()
    PipelineError.raise_if([f"raw name listed more than once: {examples(dupes)}"] if dupes else [], f"{path.name}:")
    return df


def write_aliases(aliases: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    aliases.to_csv(path, index=False)


# --- resolution ----------------------------------------------------------------------

def resolve(matches: pd.DataFrame, team_cfg: dict, existing: pd.DataFrame | None = None) -> pd.DataFrame:
    rules = NameRules.from_config(team_cfg)
    usage = name_usage(matches)
    seasons_of = {n: set(s) for n, s in usage["seasons"].items()}
    problems: list[str] = []

    # Teams already in the alias file keep their id and names.
    groups: list[_Group] = []
    existing_rows: dict[str, dict] = {}
    if existing is not None:
        existing_rows = {r["raw_name"]: r for r in existing.to_dict("records")}
        for team_id, rows in existing.groupby("team_id"):
            names = set(rows["raw_name"])
            groups.append(_Group(names, int(team_id), set().union(*(seasons_of.get(n, set()) for n in names))))

    def first_seen(name: str):
        return (usage["first_date"].get(name, pd.Timestamp.max), name)

    # 1. New names join a team with the same normalised name, else start their own group.
    new_names = sorted((n for n in usage.index if n not in existing_rows), key=first_seen)
    for name in new_names:
        norm = normalize(name, rules)
        targets = [g for g in groups if any(normalize(x, rules) == norm for x in g.names)]
        if len(targets) > 1:
            problems.append(f"'{name}' normalises to the same name as several teams: "
                            f"{examples(sorted(n for g in targets for n in g.names))}")
        elif targets:
            g = targets[0]
            clash = seasons_of[name] & g.seasons
            if clash:
                problems.append(f"'{name}' and {sorted(g.names)} normalise to the same name but both "
                                f"appear in season(s) {examples(sorted(clash))}")
            g.names.add(name)
            g.seasons |= seasons_of[name]
        else:
            groups.append(_Group({name}, None, set(seasons_of[name])))
    PipelineError.raise_if(problems, "team resolution failed:")

    # 2. Candidate merges between groups that never share a season.
    candidates: dict[int, list[int]] = defaultdict(list)
    for i, j in combinations(range(len(groups)), 2):
        a, b = groups[i], groups[j]
        if (a.locked and b.locked) or (a.seasons & b.seasons):
            continue
        comparisons = [(compare_names(x, y, rules), x, y) for x in sorted(a.names) for y in sorted(b.names)]
        full = [(x, y) for (method, _), x, y in comparisons if method]
        partial = [(x, y) for (method, sim), x, y in comparisons if not method and sim > 0]
        if full:
            candidates[i].append(j)
            candidates[j].append(i)
        elif partial:
            x, y = partial[0]
            problems.append(f"uncertain match between '{x}' and '{y}' (partly similar, never in the same season)")
    for i, js in candidates.items():
        if len(js) > 1:
            problems.append(f"{sorted(groups[i].names)} could be the same team as several others: "
                            f"{[sorted(groups[j].names) for j in js]}")
    PipelineError.raise_if(
        problems,
        "team resolution failed (resolve by adjusting [teams] rules in config, or by adding the "
        "mapping to config/team_aliases.csv):",
    )

    merged: list[_Group] = []
    done: set[int] = set()
    for i, g in enumerate(groups):
        if i in done:
            continue
        done.add(i)
        for j in candidates.get(i, []):
            other = groups[j]
            g = _Group(g.names | other.names, g.team_id if g.team_id is not None else other.team_id,
                       g.seasons | other.seasons)
            done.add(j)
        merged.append(g)

    # 3. Stable ids: existing teams keep theirs; new teams numbered by first appearance.
    next_id = max((g.team_id for g in merged if g.locked), default=0) + 1
    for g in sorted((g for g in merged if not g.locked), key=lambda g: min(first_seen(n) for n in g.names)):
        g.team_id = next_id
        next_id += 1

    rows = []
    for g in merged:
        ordered = sorted(g.names, key=first_seen)
        canonical = _canonical_name(ordered, usage, rules.display_name)
        for pos, name in enumerate(ordered):
            if name in existing_rows:
                method = existing_rows[name]["match_method"]
                matched_to = existing_rows[name]["matched_to"] or None
            else:
                method, matched_to = _explain(name, ordered[:pos], rules)
            u = usage.loc[name] if name in usage.index else None
            rows.append({
                "team_id": g.team_id,
                "canonical_name": canonical,
                "raw_name": name,
                "normalized_name": normalize(name, rules),
                "match_method": method,
                "matched_to": matched_to,
                "first_season": None if u is None else int(u["first_season"]),
                "last_season": None if u is None else int(u["last_season"]),
                "n_matches": None if u is None else int(u["n_matches"]),
            })

    aliases = pd.DataFrame(rows, columns=ALIAS_COLUMNS).astype({
        "team_id": "int64", "first_season": "Int64", "last_season": "Int64", "n_matches": "Int64",
    })
    aliases = aliases.sort_values(["team_id", "first_season", "raw_name"], na_position="last").reset_index(drop=True)
    PipelineError.raise_if(_check_one_name_per_team_season(matches, aliases), "team resolution failed:")
    return aliases


def _explain(name: str, others: list[str], rules: NameRules) -> tuple[str, str | None]:
    """How `name` relates to the earlier names of its team: the strongest match. The team's
    first name is its seed."""
    if not others:
        return SEED, None
    scored = [(METHOD_STRENGTH.get(compare_names(name, o, rules)[0], 0), o) for o in others]
    strength, best = max(scored, key=lambda t: t[0])
    if strength == 0:
        return LINKED, None
    method = next(m for m, s in METHOD_STRENGTH.items() if s == strength)
    return method, best


def _canonical_name(names: list[str], usage: pd.DataFrame, rule: str) -> str:
    def last(n):
        return usage["last_season"].get(n, -1)

    if rule == "longest":
        return max(names, key=lambda n: (len(n), last(n), n))
    if rule == "most_recent":
        return max(names, key=lambda n: (last(n), n))
    return names[0]  # earliest: names are ordered by first appearance


def _check_one_name_per_team_season(matches: pd.DataFrame, aliases: pd.DataFrame) -> list[str]:
    """Two raw names of one team must never appear in the same season."""
    team_of = dict(zip(aliases["raw_name"], aliases["team_id"]))
    unmapped = sorted((set(matches["home_team_raw"]) | set(matches["away_team_raw"])) - set(team_of))
    if unmapped:
        return [f"names without a team: {examples(unmapped)}"]
    long = pd.concat([
        matches[["season_end_year", "home_team_raw"]].set_axis(["season", "name"], axis=1),
        matches[["season_end_year", "away_team_raw"]].set_axis(["season", "name"], axis=1),
    ]).drop_duplicates()
    long["team_id"] = long["name"].map(team_of)
    n_names = long.groupby(["season", "team_id"])["name"].nunique()
    bad = n_names[n_names > 1]
    return [f"season {s}: team {t} appears under more than one name" for s, t in bad.index]


def resolve_name(raw: str, aliases: pd.DataFrame, rules: NameRules) -> tuple[int | None, str | None]:
    """team_id for a raw name from another source (e.g. deductions): exact raw name first,
    then the normalised name. Returns (team_id, problem)."""
    exact = aliases.loc[aliases["raw_name"] == raw, "team_id"]
    if not exact.empty:
        return int(exact.iloc[0]), None
    ids = sorted(set(aliases.loc[aliases["normalized_name"] == normalize(raw, rules), "team_id"]))
    if len(ids) == 1:
        return int(ids[0]), None
    if not ids:
        return None, f"team '{raw}' does not match any team in the match data"
    return None, f"team '{raw}' matches several teams: {ids}"


def check_adjustment_teams(adjustments: pd.DataFrame, aliases: pd.DataFrame, matches: pd.DataFrame,
                           team_cfg: dict) -> list[str]:
    """Every deduction names a known team that played in the deduction's season."""
    rules = NameRules.from_config(team_cfg)
    team_of = dict(zip(aliases["raw_name"], aliases["team_id"]))
    season_teams = (
        pd.concat([
            matches[["season_end_year", "home_team_raw"]].set_axis(["season", "name"], axis=1),
            matches[["season_end_year", "away_team_raw"]].set_axis(["season", "name"], axis=1),
        ])
        .assign(team_id=lambda d: d["name"].map(team_of))
        .groupby("season")["team_id"].agg(set)
    )
    problems = []
    for r in adjustments.itertuples():
        team_id, problem = resolve_name(r.team_raw, aliases, rules)
        where = f"line {r.source_row}"
        if problem:
            problems.append(f"{where}: {problem}")
        elif team_id not in season_teams.get(r.season_end_year, set()):
            problems.append(f"{where}: '{r.team_raw}' did not play in season {r.season_end_year} "
                            f"(deduction dated {r.effective_date.date()})")
    return problems
