"""Seasons: which ones to fetch, and the season job (all pages of one season's match list).

A season is fetched as one unit: its pages go to a temporary folder, are checked, and only then
replace `events/<league>/<season>/`. A season that fails its checks is not saved; any earlier
copy stays.

Check failures come in two kinds:
  transient  the pages disagree with each other (count changed during paging, ids repeated,
             total differs from the count): fetching again later can fix it, so the job is retried
  permanent  the content itself is wrong for a finished season (a status that is neither played
             nor void, a match from another league or season, no matches at all): fetching again
             returns the same, so the job is dead until config or the API changes
"""
from __future__ import annotations

import json
import os
import shutil
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from ...errors import examples
from .client import Client, Settings

PAGE_FILE = "page_{:04d}.json"
PAGE_GLOB = "page_*.json"


def season_label(start: int) -> str:
    """1992 -> '1992/93'. The API's own names use two-digit years ('Premier League 92/93'),
    which neither sort nor read unambiguously."""
    return f"{start}/{(start + 1) % 100:02d}"


def start_year(season: dict) -> int | None:
    if season.get("year") is not None:
        return int(season["year"])
    if season.get("start_date"):
        return date.fromisoformat(season["start_date"][:10]).year
    return None


def is_finished(season: dict, today: date) -> bool:
    """Finished: the league no longer marks it current and its end date has passed."""
    end = season.get("end_date")
    return not season.get("is_current") and bool(end) and date.fromisoformat(end[:10]) < today


def select_seasons(league_id: int, data: dict, first: int, last: int | None,
                   today: date) -> tuple[list[dict], list[str]]:
    """Finished seasons starting from `first` to `last` (inclusive), oldest first, and problems
    for any season that can't be placed."""
    seasons, problems = data.get("seasons"), []
    if not isinstance(seasons, list):
        return [], [f"league {league_id}: season list has no 'seasons' array"]
    if data.get("count") is not None and data["count"] != len(seasons):
        problems.append(f"league {league_id}: season list says count {data['count']} but holds {len(seasons)}")
    undated = [s.get("name") or s.get("id") for s in seasons if start_year(s) is None]
    if undated:
        problems.append(f"league {league_id}: seasons with no year or start date, left out: {examples(undated)}")
    chosen = [s for s in seasons if start_year(s) is not None and first <= start_year(s) <= (last or 9999)
              and is_finished(s, today)]
    return sorted(chosen, key=lambda s: (start_year(s), s["id"])), problems


# --- checks ----------------------------------------------------------------------------

@dataclass
class SeasonCheck:
    n_pages: int = 0
    n_matches: int = 0
    statuses: dict[str, int] = field(default_factory=dict)
    transient: list[str] = field(default_factory=list)
    permanent: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.transient and not self.permanent

    def result_json(self) -> str:
        return json.dumps({"matches": self.n_matches, "pages": self.n_pages, "statuses": self.statuses},
                          sort_keys=True)


def check_pages(pages: list[dict], league_id: int, season_id: int, settings: Settings) -> SeasonCheck:
    """Check one season's pages, as parsed JSON, in order."""
    c = SeasonCheck(n_pages=len(pages))
    if not pages:
        c.transient.append("no pages")
        return c
    counts = {p.get("count") for p in pages}
    if any(not isinstance(p.get("results"), list) or p.get("count") is None for p in pages):
        c.transient.append("a page has no 'count' or 'results'")
        return c
    if len(counts) > 1:
        c.transient.append(f"the match count changed between pages ({sorted(counts)}): paging was not stable")
    events = [e for p in pages for e in p["results"]]
    count = pages[0]["count"]
    c.n_matches = len(events)
    c.statuses = dict(sorted(Counter(str(e.get("status")) for e in events).items()))
    if len(events) != count:
        c.transient.append(f"{len(events)} matches on the pages but the API's count is {count}")
    ids = [e.get("id") for e in events]
    if None in ids:
        c.transient.append("matches without an id")
    dupes = sorted(i for i, n in Counter(ids).items() if i is not None and n > 1)
    if dupes:
        c.transient.append(f"match ids repeated across pages (paging was not stable): {examples(dupes)}")

    if not events:
        c.permanent.append("no matches, but the season is finished")
    foreign = [e.get("id") for e in events if e.get("league_id") != league_id or e.get("season_id") != season_id]
    if foreign:
        c.permanent.append(f"matches from another league or season: {examples(foreign)}")
    known = settings.played_statuses | settings.void_statuses
    unknown = {s: n for s, n in c.statuses.items() if s not in known}
    if unknown:
        c.permanent.append(
            "statuses that are neither played nor void in a finished season: "
            + ", ".join(f"{s} ({n})" for s, n in unknown.items())
            + "; if it's a new spelling, add it to [bsd.statuses] and run `ingest retry-dead`")
    return c


def season_dir(root: Path, league_id: int, season_id: int) -> Path:
    return root / "events" / str(league_id) / str(season_id)


def saved_events(root: Path, league_id: int, season_id: int) -> list[dict]:
    """Every match in a saved season's pages (the season job checked them before saving)."""
    folder = season_dir(root, league_id, season_id)
    return [e for f in sorted(folder.glob(PAGE_GLOB)) for e in json.loads(f.read_bytes())["results"]]


def check_saved_season(root: Path, league_id: int, season_id: int, settings: Settings) -> SeasonCheck | None:
    """Check a season already on disk. None if there is none, or it can't be read."""
    folder = season_dir(root, league_id, season_id)
    files = sorted(folder.glob(PAGE_GLOB)) if folder.is_dir() else []
    if not files:
        return None
    try:
        pages = [json.loads(f.read_bytes()) for f in files]
    except (json.JSONDecodeError, UnicodeDecodeError, OSError):
        return None
    if not all(isinstance(p, dict) for p in pages):
        return None
    return check_pages(pages, league_id, season_id, settings)


# --- fetching --------------------------------------------------------------------------

def replace_dir(src: Path, dest: Path) -> None:
    """Move a fully written folder into place, replacing the previous copy."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    old = dest.with_name(dest.name + ".old")
    shutil.rmtree(old, ignore_errors=True)
    if dest.exists():
        os.replace(dest, old)
    os.replace(src, dest)
    shutil.rmtree(old, ignore_errors=True)


def fetch_season(client: Client, settings: Settings, root: Path, league_id: int, season_id: int) -> SeasonCheck:
    """Fetch every page of a season's match list, check, and save if the checks pass.
    Raises RequestFailed (and the client's stop exceptions) on a failed request; nothing is
    saved then."""
    dest = season_dir(root, league_id, season_id)
    tmp = dest.with_name(dest.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    try:
        bodies, pages, offset, count = [], [], 0, None
        while count is None or offset < count:
            body, data = client.get_json("/api/v2/events/", {
                "league_id": league_id, "season_id": season_id, "limit": settings.page_size, "offset": offset})
            bodies.append(body)
            pages.append(data)
            if not isinstance(data.get("count"), int) or not isinstance(data.get("results"), list):
                break                     # check_pages reports it
            count = data["count"] if count is None else count
            if not data["results"]:
                break                     # an empty page before the count is reached: reported as a short total
            offset += settings.page_size
        check = check_pages(pages, league_id, season_id, settings)
        if check.ok:
            for i, body in enumerate(bodies, start=1):
                (tmp / PAGE_FILE.format(i)).write_bytes(body)
            replace_dir(tmp, dest)
        return check
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
