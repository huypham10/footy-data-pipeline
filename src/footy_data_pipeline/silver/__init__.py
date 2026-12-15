"""Silver: bronze -> one clean, typed, validated match table. The stage's interface is
re-exported here (silver.build / read / write); the code lives in pipeline.py."""
from .pipeline import PLAYED, SCHEDULED, SilverResult, build, read, write

__all__ = ["PLAYED", "SCHEDULED", "SilverResult", "build", "read", "write"]
