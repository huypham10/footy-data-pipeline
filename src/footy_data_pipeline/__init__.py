"""Football data pipeline: bronze (raw files and API responses) -> silver -> gold.

  bronze/   getting raw data in and reading it as-is: CSV reader, BSD API ingest
  silver/   one clean, typed, validated match table (no judgement calls)
  gold/     team identity, dimensions, facts and standings, written to DuckDB
"""
