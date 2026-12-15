"""Match-detail jobs: one request per played match and kind (stats, player_stats, incidents).

Each response is checked (a JSON object whose `event_id` is the requested match), saved as
received to `<kind>/<league>/<season>/<event_id>.json`, and recorded as `data` or `empty`. An
empty response is a done job like any other: it's never requested again, and the share of empty
jobs per season shows where the API's coverage really starts.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

from .client import Client, RequestFailed, Settings

DATA, EMPTY = "data", "empty"


def detail_path(root: Path, kind: str, league_id: int, season_id: int, event_id: int) -> Path:
    return root / kind / str(league_id) / str(season_id) / f"{event_id}.json"


def _has_number(value) -> bool:
    """Any real number anywhere inside (booleans such as `estimated` flags don't count)."""
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return True
    if isinstance(value, dict):
        return any(_has_number(v) for v in value.values())
    if isinstance(value, list):
        return any(_has_number(v) for v in value)
    return False


def has_data(kind: str, data: dict) -> bool:
    """Whether a response carries anything, per kind:
      stats         any counter in the per-side stats, or any shot, momentum point or xG bucket
      player_stats  at least one player line
      incidents     at least one incident"""
    if kind == "stats":
        return (_has_number(data.get("stats")) or bool(data.get("shotmap")) or bool(data.get("momentum"))
                or bool(data.get("xg_per_minute")))
    if kind == "player_stats":
        return bool(data.get("player_stats"))
    if kind == "incidents":
        return bool(data.get("incidents"))
    raise ValueError(f"unknown match-detail kind {kind!r}")


def check_detail(kind: str, data: object, event_id: int) -> tuple[str | None, str | None]:
    """(result, problem): result is data/empty when the response is usable, else a problem."""
    if not isinstance(data, dict):
        return None, f"expected a JSON object, got {type(data).__name__}"
    if data.get("event_id") != event_id:
        return None, f"response is for event {data.get('event_id')!r}, not {event_id}"
    return (DATA if has_data(kind, data) else EMPTY), None


def check_saved_detail(root: Path, kind: str, league_id: int, season_id: int, event_id: int) -> str | None:
    """data/empty for a usable file already on disk, else None."""
    path = detail_path(root, kind, league_id, season_id, event_id)
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_bytes())
    except (json.JSONDecodeError, UnicodeDecodeError, OSError):
        return None
    result, problem = check_detail(kind, data, event_id)
    return None if problem else result


def fetch_detail(client: Client, settings: Settings, root: Path, kind: str, league_id: int,
                 season_id: int, event_id: int) -> str:
    """Fetch, check and save one match's detail of one kind; returns data/empty. Raises
    RequestFailed (retryable when the response is for the wrong match)."""
    path_template = settings.detail_endpoints[kind]
    url_path = path_template.format(event_id=event_id)
    body, data = client.get_json(url_path)
    result, problem = check_detail(kind, data, event_id)
    if problem:
        raise RequestFailed(client.url(url_path), problem, 200, retryable=True)
    path = detail_path(root, kind, league_id, season_id, event_id)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(body)
    os.replace(tmp, path)
    return result
