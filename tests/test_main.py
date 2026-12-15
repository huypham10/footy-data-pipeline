"""Command-line helpers."""
from footy_data_pipeline.__main__ import load_env_file


def test_env_file_fills_missing_variables_but_never_overrides(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("FDP_TEST_FROM_FILE=file-value\nFDP_TEST_ALREADY_SET=file-value\n")
    monkeypatch.delenv("FDP_TEST_FROM_FILE", raising=False)
    monkeypatch.setenv("FDP_TEST_ALREADY_SET", "real-value")
    assert load_env_file(tmp_path)
    import os
    assert os.environ["FDP_TEST_FROM_FILE"] == "file-value"
    assert os.environ["FDP_TEST_ALREADY_SET"] == "real-value"      # the real environment wins
    monkeypatch.delenv("FDP_TEST_FROM_FILE")                         # don't leak into other tests


def test_missing_env_file_is_fine(tmp_path):
    assert load_env_file(tmp_path) is False


def test_setup_logging_writes_a_file_per_run(tmp_path):
    import logging
    from footy_data_pipeline.__main__ import setup_logging
    path = setup_logging(tmp_path / "logs", "ingest")
    logging.getLogger("footy_data_pipeline.bronze.bsd").debug("GET https://example/x -> 200")
    for h in logging.getLogger("footy_data_pipeline").handlers:
        h.flush()
    assert path.parent == tmp_path / "logs" and path.name.startswith("ingest_")
    assert "GET https://example/x -> 200" in path.read_text()            # DEBUG goes to the file
    logging.getLogger("footy_data_pipeline").handlers.clear()
