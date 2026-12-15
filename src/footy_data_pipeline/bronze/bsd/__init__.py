"""BSD API (sports.bzzoiro.com) -> bronze: planner and runner over a SQLite job table.

  client.py    HTTP client and [bsd] settings: one attempt per call, every attempt recorded,
               daily budget, typed failures
  state.py     state database (jobs, requests) and the run lock
  seasons.py   which seasons to fetch; the season job (fetch, check, save a match list)
  backfill.py  planner, runner, status

Design: docs/design/bsd_bronze_backfill.md.
"""
from .backfill import BackfillResult, LeagueStatus, StatusReport, backfill, retry_dead, status
from .client import Settings
from .seasons import season_label

__all__ = ["BackfillResult", "LeagueStatus", "Settings", "StatusReport", "backfill", "retry_dead",
           "season_label", "status"]
