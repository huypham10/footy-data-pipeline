import pytest

from footy_data_pipeline.bronze.csv_reader import read_table, validate_match_format
from footy_data_pipeline.errors import PipelineError

MAPPING = {"round": "Wk", "date": "Date", "home": "Home", "away": "Away", "score": "Score"}


def test_blank_separator_rows_are_dropped_and_lines_kept(tmp_path):
    f = tmp_path / "s.csv"
    f.write_text(
        "Wk,Date,Home,Score,Away,Extra\n"
        "1,2024-08-16,A,1–0,B,x\n"
        ",,,,,\n"
        "2,2024-08-23, B ,2–2,A,y\n"
    )
    df, manifest = read_table(f, MAPPING, "src")
    assert list(df["source_row"]) == [2, 4]
    assert list(df["home"]) == ["A", "B"]          # whitespace trimmed
    assert manifest["rows_read"] == 2 and manifest["blank_rows_skipped"] == 1
    assert "Extra" not in df.columns


def test_empty_file_fails(tmp_path):
    f = tmp_path / "empty.csv"
    f.write_text("")
    with pytest.raises(PipelineError, match="file is empty"):
        read_table(f, MAPPING, "src")


def test_missing_column_fails(tmp_path):
    f = tmp_path / "s.csv"
    f.write_text("Wk,Date,Home,Away\n1,2024-08-16,A,B\n")
    with pytest.raises(PipelineError, match="column 'Score' not found"):
        read_table(f, MAPPING, "src")


def test_format_needs_score_or_both_goal_columns():
    with pytest.raises(PipelineError, match="either 'score' or both"):
        validate_match_format("bad", {"round": "Wk", "date": "D", "home": "H", "away": "A", "home_goals": "HG"})
