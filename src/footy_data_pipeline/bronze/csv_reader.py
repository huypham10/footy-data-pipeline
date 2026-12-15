"""Read bronze files as-is into a standard set of string columns. No cleaning beyond
trimming whitespace and dropping fully blank rows (e.g. separator rows between rounds)."""
from __future__ import annotations

import hashlib
from pathlib import Path

import pandas as pd

from ..errors import PipelineError

# Standard field names a format may map to file columns.
MATCH_FIELDS = (
    "season", "round", "date", "time", "home", "away", "score", "home_goals", "away_goals",
    "result", "attendance", "venue", "referee", "notes",
)
REQUIRED_MATCH_FIELDS = ("round", "date", "home", "away")


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def field_mapping(fmt: dict, fields: tuple[str, ...]) -> dict[str, str]:
    """Standard field -> file column, for the fields this format provides."""
    return {f: fmt[f] for f in fields if isinstance(fmt.get(f), str)}


def validate_match_format(name: str, fmt: dict) -> None:
    mapping = field_mapping(fmt, MATCH_FIELDS)
    problems = [f"format '{name}' has no '{f}' column" for f in REQUIRED_MATCH_FIELDS if f not in mapping]
    has_score = "score" in mapping
    has_goals = {"home_goals", "away_goals"} <= mapping.keys()
    if has_score == has_goals:
        problems.append(f"format '{name}' must define either 'score' or both 'home_goals' and 'away_goals'")
    if "result" in mapping and "result_codes" not in fmt:
        problems.append(f"format '{name}' has a 'result' column but no 'result_codes'")
    PipelineError.raise_if(problems, "config problems:")


def read_table(path: Path, mapping: dict[str, str], source_id: str,
               allow_no_rows: bool = False) -> tuple[pd.DataFrame, dict]:
    """Read a CSV, keep the mapped columns renamed to standard fields, drop fully blank rows.

    Returns the frame (all values as trimmed strings, '' for empty) with `source_id` and
    `source_row` (1-based line number in the file, header = line 1), and a manifest entry.
    A file with a header but no data rows fails unless `allow_no_rows` (e.g. no deductions).
    """
    if not path.exists():
        raise PipelineError(f"{path.name}: file not found in bronze")
    try:
        raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    except pd.errors.EmptyDataError:
        raise PipelineError(f"{path.name}: file is empty") from None

    missing = sorted(set(mapping.values()) - set(raw.columns))
    PipelineError.raise_if([f"column '{c}' not found" for c in missing], f"{path.name}:")

    df = raw[list(mapping.values())].copy().astype(str)
    df.columns = list(mapping.keys())
    df = df.apply(lambda s: s.str.strip())
    df["source_row"] = raw.index + 2
    blank = (df[list(mapping.keys())] == "").all(axis=1)
    df = df.loc[~blank].reset_index(drop=True)
    df.insert(0, "source_id", source_id)

    if df.empty and not allow_no_rows:
        raise PipelineError(f"{path.name}: no data rows")
    manifest = {
        "source_id": source_id,
        "file_name": path.name,
        "sha256": file_sha256(path),
        "rows_read": len(df),
        "blank_rows_skipped": int(blank.sum()),
    }
    return df, manifest
