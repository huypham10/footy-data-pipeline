"""Silver re-parses only sources whose file, format definition or parsing code changed."""
from itertools import permutations

import pandas as pd
import pytest

from footy_data_pipeline import silver
from footy_data_pipeline.config import load_config
from footy_data_pipeline.errors import PipelineError

CONFIG = """
[paths]
bronze = "data/bronze"
silver = "data/silver"
gold_db = "data/gold/pl.duckdb"
team_aliases = "config/team_aliases.csv"

[formats.schedule]
round = "Wk"
date = "Date"
home = "Home"
away = "Away"
score = "Score"
filename_season = '^pl_\\d{{2}}(?P<end_yy>\\d{{2}})\\.csv$'

{sources}

[deductions]
id = "point_deduction"
file = "point_deduction.csv"
team = "team"
points = "points_deducted"
date = "effective_date"
default_day = 15
"""
SOURCE = '[[sources]]\nid = "{id}"\nfile = "{file}"\nformat = "schedule"\n'


def season_csv(end_year: int, teams=("A", "B", "C"), score="1–0") -> str:
    start = pd.Timestamp(end_year - 1, 8, 1)
    rows = ["Wk,Date,Home,Score,Away"]
    for k, (h, a) in enumerate(permutations(teams, 2)):
        rows.append(f"{k + 1},{(start + pd.Timedelta(days=60 * k)).date()},{h},{score},{a}")
    return "\n".join(rows) + "\n"


@pytest.fixture
def project(tmp_path):
    (tmp_path / "config").mkdir()
    bronze = tmp_path / "data" / "bronze"
    bronze.mkdir(parents=True)
    (bronze / "pl_2223.csv").write_text(season_csv(2023))
    (bronze / "pl_2324.csv").write_text(season_csv(2024))
    (bronze / "point_deduction.csv").write_text("team,points_deducted,effective_date\n")   # no deductions

    def configure(*files):
        sources = "\n".join(SOURCE.format(id=f"s{f[3:7]}", file=f) for f in files)
        (tmp_path / "config" / "pipeline.toml").write_text(CONFIG.format(sources=sources))
        return load_config(tmp_path / "config" / "pipeline.toml")

    return tmp_path, bronze, configure


def run(cfg, **kw):
    result = silver.build(cfg, **kw)
    silver.write(result, cfg)
    return result


def test_unchanged_sources_are_reused_and_output_is_identical(project):
    _, _, configure = project
    cfg = configure("pl_2223.csv", "pl_2324.csv")
    first = run(cfg)
    assert sorted(first.parsed) == ["s2223", "s2324"] and first.reused == []
    second = run(cfg)
    assert second.parsed == [] and sorted(second.reused) == ["s2223", "s2324"]
    full = run(cfg, full_refresh=True)
    assert sorted(full.parsed) == ["s2223", "s2324"]
    pd.testing.assert_frame_equal(second.matches, full.matches)
    pd.testing.assert_frame_equal(second.manifest, full.manifest)


def test_only_the_changed_file_is_parsed(project):
    _, bronze, configure = project
    cfg = configure("pl_2223.csv", "pl_2324.csv")
    run(cfg)
    (bronze / "pl_2324.csv").write_text(season_csv(2024, score="2–2"))
    result = run(cfg)
    assert result.parsed == ["s2324"] and result.reused == ["s2223"]
    assert set(result.matches.loc[result.matches["season_end_year"] == 2024, "result"]) == {"D"}


def test_format_change_invalidates_cache(project):
    root, _, configure = project
    cfg = configure("pl_2223.csv", "pl_2324.csv")
    run(cfg)
    toml = root / "config" / "pipeline.toml"
    toml.write_text(toml.read_text().replace('[formats.schedule]', '[formats.schedule]\nnotes = "Notes"', 1))
    with pytest.raises(PipelineError, match="column 'Notes' not found"):   # proves the source was re-read
        silver.build(load_config(toml))


def test_new_season_parsed_and_removed_source_dropped_from_cache(project):
    root, bronze, configure = project
    run(configure("pl_2223.csv", "pl_2324.csv"))
    (bronze / "pl_2425.csv").write_text(season_csv(2025))
    result = run(configure("pl_2223.csv", "pl_2324.csv", "pl_2425.csv"))
    assert result.parsed == ["s2425"] and sorted(result.reused) == ["s2223", "s2324"]

    (bronze / "pl_2223.csv").unlink()
    run(configure("pl_2324.csv", "pl_2425.csv"))
    cached = sorted(p.stem for p in (root / "data" / "silver" / "sources").glob("*.parquet"))
    assert cached == ["s2324", "s2425"]


def test_failed_build_writes_no_cache(project):
    root, bronze, configure = project
    (bronze / "pl_2324.csv").write_text(season_csv(2024).replace("1–0", "x", 1))
    with pytest.raises(PipelineError, match="unparseable score"):
        run(configure("pl_2223.csv", "pl_2324.csv"))
    assert not (root / "data" / "silver" / "sources").exists()


def test_empty_deductions_file_is_valid(project):
    _, _, configure = project
    result = run(configure("pl_2223.csv", "pl_2324.csv"))
    assert result.adjustments.empty
