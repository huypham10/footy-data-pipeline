"""Bronze -> silver: one validated match table, one point-adjustment table and a source
manifest.

Silver is a faithful, typed and validated copy of the sources: team names stay exactly as
the sources wrote them (`*_team_raw`). Deciding which names are the same club is done on
the way to gold (see gold.py), not here.

Unchanged sources are not re-parsed. Each match source's standardised rows are cached in
data/silver/sources/<source_id>.parquet, keyed by the file's SHA-256, its format definition
in config, and a fingerprint of the parsing code (bronze.py + silver.py). If any of the three
changes, the source is parsed again; `full_refresh` ignores the cache. The checks across
sources (seasons, round robins) always run on the combined data, and deductions are always
re-read (they depend on the seasons present).
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

from ..bronze import csv_reader
from ..bronze.csv_reader import MATCH_FIELDS, field_mapping, file_sha256, read_table, validate_match_format
from ..config import Config
from ..errors import PipelineError, examples
from .checks import season_completeness, silver_match_checks

# Silver vocabularies (part of the silver schema, not source-specific).
HOME_WIN, DRAW, AWAY_WIN = "H", "D", "A"
PLAYED, SCHEDULED = "played", "scheduled"

SCORE_RE = re.compile(r"^(\d+)\s*[^\d\s]+\s*(\d+)$")   # "1–0", "2-1", "10 : 3"
TIME_RE = re.compile(r"^\d{1,2}:\d{2}$")
DEDUCTION_DATE_RE = re.compile(r"^(?P<y>\d{4})-(?P<m>\d{2})(?:-(?P<d>\d{2}))?$")

MATCH_DTYPES = {
    "season_end_year": "int64", "match_date": "datetime64[ns]", "kickoff_time": "string",
    "scheduled_round": "int64", "home_team_raw": "string", "away_team_raw": "string",
    "status": "string", "home_goals": "Int64", "away_goals": "Int64", "result": "string", "attendance": "Int64",
    "venue": "string", "referee": "string", "notes": "string", "source_id": "string",
    "source_row": "int64",
}
MATCH_COLUMNS = list(MATCH_DTYPES)
CACHE_DIR = "sources"
CACHE_INDEX = "index.json"
ADJUSTMENT_COLUMNS = [
    "season_end_year", "team_raw", "points", "effective_date", "date_precision",
    "source_id", "source_row",
]


def parse_score(text: str) -> tuple[int, int] | None:
    m = SCORE_RE.match(text.strip())
    return (int(m.group(1)), int(m.group(2))) if m else None


def _to_int(s: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Parse integers (thousands separators allowed). Returns (values, bad) where bad marks
    non-empty strings that are not integers. Empty strings become <NA>."""
    cleaned = s.str.replace(",", "", regex=False)
    num = pd.to_numeric(cleaned, errors="coerce")
    bad = (s != "") & (num.isna() | (num % 1 != 0))
    return num.where(~bad).astype("Int64"), bad


def _text(s: pd.Series) -> pd.Series:
    return s.replace("", pd.NA).astype("string")


def standardize_matches(df: pd.DataFrame, fmt: dict, file_name: str) -> tuple[pd.DataFrame | None, list[str]]:
    """Turn one source's raw string columns into the silver match schema."""
    problems: list[str] = []

    def at(mask: pd.Series) -> str:
        return examples(f"line {r}" for r in df.loc[mask, "source_row"])

    dates = pd.to_datetime(df["date"], format="%Y-%m-%d", errors="coerce")
    if dates.isna().any():
        problems.append(f"{file_name}: missing or unparseable date at {at(dates.isna())}")

    rounds, bad = _to_int(df["round"])
    if (bad | rounds.isna()).any():
        problems.append(f"{file_name}: missing or non-integer round at {at(bad | rounds.isna())}")

    for side in ("home", "away"):
        if (df[side] == "").any():
            problems.append(f"{file_name}: missing {side} team at {at(df[side] == '')}")

    # A row with no score at all is a fixture not played yet (status 'scheduled'); whether
    # that is allowed (latest season only) is checked across sources in checks.py.
    if "score" in df.columns:
        scheduled = df["score"] == ""
        parsed = df["score"].map(parse_score)
        bad = parsed.isna() & ~scheduled
        if bad.any():
            problems.append(f"{file_name}: unparseable score at {at(bad)} (e.g. '{df.loc[bad, 'score'].iloc[0]}')")
        home_goals = pd.Series([p[0] if p else None for p in parsed], index=df.index, dtype="Int64")
        away_goals = pd.Series([p[1] if p else None for p in parsed], index=df.index, dtype="Int64")
    else:
        home_goals, bad_h = _to_int(df["home_goals"])
        away_goals, bad_a = _to_int(df["away_goals"])
        scheduled = (df["home_goals"] == "") & (df["away_goals"] == "")
        bad = bad_h | bad_a | ((home_goals.isna() | away_goals.isna()) & ~scheduled)
        if bad.any():
            problems.append(f"{file_name}: missing or non-integer goals at {at(bad)}")

    if problems:
        return None, problems

    played = ~scheduled
    result = pd.Series(pd.NA, index=df.index, dtype="string")
    hg, ag = home_goals[played].astype("int64"), away_goals[played].astype("int64")
    result[played] = np.select([hg > ag, hg == ag], [HOME_WIN, DRAW], AWAY_WIN)

    if "result" in df.columns:
        codes = fmt["result_codes"]
        to_silver = {codes["home_win"]: HOME_WIN, codes["draw"]: DRAW, codes["away_win"]: AWAY_WIN}
        source_result = df["result"].map(to_silver)
        disagree = played & (source_result != result).fillna(True)
        if disagree.any():
            problems.append(f"{file_name}: result column disagrees with goals at {at(disagree)}")

    if "season" in df.columns:
        season, bad = _to_int(df["season"])
        if (bad | season.isna()).any():
            problems.append(f"{file_name}: missing or non-integer season at {at(bad | season.isna())}")
            return None, problems
        season = season.astype("int64")
    else:
        # One season per file: a season ends in the calendar year after its first match. (Using
        # the last match would misname a season still in progress, e.g. one only played to December.)
        season = pd.Series(dates.min().year + 1, index=df.index, dtype="int64")

    pattern = fmt.get("filename_season")
    if pattern:
        found = re.match(pattern, file_name)
        file_seasons = sorted(season.unique())
        if not found:
            problems.append(f"{file_name}: file name does not match the expected pattern {pattern!r}")
        elif len(file_seasons) != 1 or file_seasons[0] % 100 != int(found["end_yy"]):
            problems.append(
                f"{file_name}: file name says season ending '{found['end_yy']}', "
                f"data says {examples(file_seasons)}"
            )

    if "time" in df.columns:
        bad = (df["time"] != "") & ~df["time"].str.match(TIME_RE)
        if bad.any():
            problems.append(f"{file_name}: unparseable kickoff time at {at(bad)}")
        kickoff = _text(df["time"])
    else:
        kickoff = pd.Series(pd.NA, index=df.index, dtype="string")

    if "attendance" in df.columns:
        attendance, bad = _to_int(df["attendance"])
        if bad.any():
            problems.append(f"{file_name}: non-integer attendance at {at(bad)}")
    else:
        attendance = pd.Series(pd.NA, index=df.index, dtype="Int64")

    def optional_text(field: str) -> pd.Series:
        return _text(df[field]) if field in df.columns else pd.Series(pd.NA, index=df.index, dtype="string")

    out = pd.DataFrame({
        "season_end_year": season,
        "match_date": dates,
        "kickoff_time": kickoff,
        "scheduled_round": rounds.astype("int64"),
        "home_team_raw": df["home"].astype("string"),
        "away_team_raw": df["away"].astype("string"),
        "status": pd.Series(np.where(scheduled, SCHEDULED, PLAYED), index=df.index),
        "home_goals": home_goals,
        "away_goals": away_goals,
        "result": result,
        "attendance": attendance,
        "venue": optional_text("venue"),
        "referee": optional_text("referee"),
        "notes": optional_text("notes"),
        "source_id": df["source_id"].astype("string"),
        "source_row": df["source_row"].astype("int64"),
    })
    return (None if problems else out.astype(MATCH_DTYPES)), problems


def season_bounds(matches: pd.DataFrame) -> pd.DataFrame:
    return matches.groupby("season_end_year")["match_date"].agg(first="min", last="max").sort_index()


def standardize_deductions(
    df: pd.DataFrame, default_day: int, file_name: str, bounds: pd.DataFrame,
    open_season: int | None = None,
) -> tuple[pd.DataFrame | None, list[str]]:
    """Signed point adjustments with a full effective date and the season they belong to.

    A month-only date gets `default_day`. The season is the first one whose last match is on
    or after the effective date (so an off-season deduction belongs to the coming season).
    A date after every match so far belongs to `open_season`, the season in progress, if any.
    """
    problems: list[str] = []
    rows = []
    for _, r in df.iterrows():
        where = f"{file_name} line {r['source_row']}"
        if r["team"] == "":
            problems.append(f"{where}: missing team")
        points, bad = _to_int(pd.Series([r["points"]]))
        if bad.iloc[0] or pd.isna(points.iloc[0]) or points.iloc[0] <= 0:
            problems.append(f"{where}: points deducted must be a positive integer, got '{r['points']}'")
            continue
        m = DEDUCTION_DATE_RE.match(r["date"])
        if not m:
            problems.append(f"{where}: date must be YYYY-MM or YYYY-MM-DD, got '{r['date']}'")
            continue
        precision = "day" if m["d"] else "month"
        try:
            date = pd.Timestamp(int(m["y"]), int(m["m"]), int(m["d"] or default_day))
        except ValueError:
            problems.append(f"{where}: invalid date '{r['date']}'")
            continue
        later = bounds.index[bounds["last"] >= date]
        if len(later):
            season = int(later[0])
        elif open_season is not None and date >= bounds.loc[open_season, "first"]:
            season = open_season
        else:
            problems.append(f"{where}: date {date.date()} is after the last season in the data")
            continue
        rows.append({
            "season_end_year": season,
            "team_raw": r["team"],
            "points": -int(points.iloc[0]),
            "effective_date": date,
            "date_precision": precision,
            "source_id": r["source_id"],
            "source_row": int(r["source_row"]),
        })
    if problems:
        return None, problems
    out = pd.DataFrame(rows, columns=ADJUSTMENT_COLUMNS)
    return out.astype({
        "season_end_year": "int64", "team_raw": "string", "points": "int64",
        "effective_date": "datetime64[ns]", "date_precision": "string",
        "source_id": "string", "source_row": "int64",
    }), []


@dataclass
class SilverResult:
    matches: pd.DataFrame
    adjustments: pd.DataFrame
    manifest: pd.DataFrame
    parsed: list[str] = field(default_factory=list)   # source ids parsed this run
    reused: list[str] = field(default_factory=list)   # source ids taken from the cache
    # source id -> (standardised matches, cache index entry); written to the cache by write()
    cache: dict[str, tuple[pd.DataFrame, dict]] = field(default_factory=dict)


def code_fingerprint() -> str:
    """Hash of the parsing code, so a code change invalidates every cached source."""
    h = hashlib.sha256()
    for module_file in (csv_reader.__file__, __file__):
        h.update(Path(module_file).read_bytes())
    return h.hexdigest()


def _hash_json(obj) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()


def _cache_dir(cfg: Config) -> Path:
    return cfg.path("silver") / CACHE_DIR


def _read_cache_index(cfg: Config) -> dict:
    path = _cache_dir(cfg) / CACHE_INDEX
    if not path.exists():
        return {}
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError:
        return {}   # a damaged index only costs a re-parse


def check_config_sources(cfg: Config) -> list[str]:
    problems = []
    ids = [s["id"] for s in cfg.sources] + [cfg.deductions["id"]]
    dupes = sorted({i for i in ids if ids.count(i) > 1})
    if dupes:
        problems.append(f"duplicate source ids in config: {examples(dupes)}")
    listed = {s["file"] for s in cfg.sources} | {cfg.deductions["file"]}
    unlisted = sorted(p.name for p in cfg.path("bronze").glob("*.csv") if p.name not in listed)
    if unlisted:
        problems.append(f"bronze files not listed in config: {examples(unlisted)}")
    return problems


def build(cfg: Config, full_refresh: bool = False) -> SilverResult:
    PipelineError.raise_if(check_config_sources(cfg), "config problems:")
    bronze_dir = cfg.path("bronze")
    index = {} if full_refresh else _read_cache_index(cfg)
    code_fp = code_fingerprint()

    frames, manifests, problems = [], [], []
    parsed, reused, cache = [], [], {}
    for src in cfg.sources:
        fmt = cfg.format(src["format"])
        validate_match_format(src["format"], fmt)
        path = bronze_dir / src["file"]
        if not path.exists():
            raise PipelineError(f"{src['file']}: file not found in bronze")
        key = {"sha256": file_sha256(path), "file_name": src["file"], "format_name": src["format"],
               "format": _hash_json(fmt), "code": code_fp}
        entry = index.get(src["id"])
        cache_file = _cache_dir(cfg) / f"{src['id']}.parquet"

        if entry and entry.get("key") == key and cache_file.exists():
            matches = pd.read_parquet(cache_file).astype(MATCH_DTYPES)
            manifest = entry["manifest"]
            reused.append(src["id"])
        else:
            df, manifest = read_table(path, field_mapping(fmt, MATCH_FIELDS), src["id"])
            manifest = {**manifest, "kind": "matches", "format": src["format"]}
            matches, errs = standardize_matches(df, fmt, src["file"])
            problems += errs
            parsed.append(src["id"])
        manifests.append(manifest)
        if matches is not None:
            frames.append(matches)
            cache[src["id"]] = (matches, {"key": key, "manifest": manifest})
    PipelineError.raise_if(problems, "bronze -> silver: could not parse match files:")

    matches = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["season_end_year", "match_date", "kickoff_time", "home_team_raw"], na_position="first")
        .reset_index(drop=True)[MATCH_COLUMNS]
    )
    PipelineError.raise_if(silver_match_checks(matches), "silver validation failed:")

    ded = cfg.deductions
    mapping = {"team": ded["team"], "points": ded["points"], "date": ded["date"]}
    df, manifest = read_table(bronze_dir / ded["file"], mapping, ded["id"], allow_no_rows=True)
    manifests.append({**manifest, "kind": "point_deductions", "format": "point_deductions"})
    completeness = season_completeness(matches)
    latest = completeness.index.max()
    open_season = None if completeness.loc[latest, "complete"] else int(latest)
    adjustments, errs = standardize_deductions(
        df, int(ded["default_day"]), ded["file"], season_bounds(matches), open_season)
    PipelineError.raise_if(errs, "bronze -> silver: could not parse point deductions:")

    manifest = pd.DataFrame(manifests)[
        ["source_id", "kind", "format", "file_name", "sha256", "rows_read", "blank_rows_skipped"]
    ]
    return SilverResult(matches, adjustments, manifest, parsed, reused, cache)


def paths(cfg: Config) -> dict[str, Path]:
    out_dir = cfg.path("silver")
    return {
        "matches": out_dir / "matches.parquet",
        "point_adjustments": out_dir / "point_adjustments.parquet",
        "source_manifest": out_dir / "source_manifest.parquet",
    }


def read(cfg: Config) -> SilverResult:
    """Load silver from disk, with dates as pandas timestamps."""
    p = paths(cfg)
    missing = [str(path.relative_to(cfg.root)) for path in p.values() if not path.exists()]
    PipelineError.raise_if(missing and [f"not found: {examples(missing)}"], "silver is missing; run the silver stage first:")
    matches = pd.read_parquet(p["matches"])
    adjustments = pd.read_parquet(p["point_adjustments"])
    return SilverResult(
        matches.assign(match_date=pd.to_datetime(matches["match_date"])),
        adjustments.assign(effective_date=pd.to_datetime(adjustments["effective_date"])),
        pd.read_parquet(p["source_manifest"]),
    )


def write(result: SilverResult, cfg: Config) -> dict[str, Path]:
    cfg.path("silver").mkdir(parents=True, exist_ok=True)

    def with_dates(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
        return df.assign(**{c: df[c].dt.date for c in cols})

    p = paths(cfg)
    with_dates(result.matches, ["match_date"]).to_parquet(p["matches"], index=False)
    with_dates(result.adjustments, ["effective_date"]).to_parquet(p["point_adjustments"], index=False)
    result.manifest.to_parquet(p["source_manifest"], index=False)
    _write_cache(result, cfg)
    return p


def _write_cache(result: SilverResult, cfg: Config) -> None:
    """Store newly parsed sources, rewrite the index, drop sources no longer in config.
    Called only after the whole silver build passed validation."""
    cache_dir = _cache_dir(cfg)
    cache_dir.mkdir(parents=True, exist_ok=True)
    for source_id in result.parsed:
        matches, _ = result.cache[source_id]
        matches.to_parquet(cache_dir / f"{source_id}.parquet", index=False)
    for stale in cache_dir.glob("*.parquet"):
        if stale.stem not in result.cache:
            stale.unlink()
    index = {source_id: entry for source_id, (_, entry) in sorted(result.cache.items())}
    (cache_dir / CACHE_INDEX).write_text(json.dumps(index, indent=2, sort_keys=True))
