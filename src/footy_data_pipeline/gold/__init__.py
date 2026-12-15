"""Gold: silver -> team identity, dimensions, facts and standings in DuckDB. The stage's
interface is re-exported here (gold.build / assemble / write); the code lives in pipeline.py."""
from .pipeline import (
    MEMBERSHIP, RULE, TABLE_ORDER, UNKNOWN, GoldResult, assemble, build, resolve_teams, write,
)

__all__ = ["MEMBERSHIP", "RULE", "TABLE_ORDER", "UNKNOWN", "GoldResult", "assemble", "build",
           "resolve_teams", "write"]
