"""A fake BSD API and a fake clock for the backfill tests: no network, no real token."""
import json
import re
import threading
import urllib.parse
from datetime import datetime, timedelta, timezone

TOKEN = "test-token-not-real-123"


class Interrupted(Exception):
    """Stands in for a crash or Ctrl-C mid-request (not an OSError, so nothing catches it)."""


def season(sid, year, current=False, end=None):
    return {"id": sid, "name": f"{year}/{year + 1}", "year": year, "is_current": current,
            "start_date": f"{year}-08-01", "end_date": end or f"{year + 1}-05-31", "stages": []}


def events(league, sid, n, year, status="finished", first_id=None):
    first_id = first_id or sid * 10_000
    return [{"id": first_id + i, "league_id": league, "season_id": sid, "status": status,
             "event_date": f"{year}-09-{1 + i % 28:02d}T15:00:00Z", "home_team": "A", "away_team": "B"}
            for i in range(n)]


class FakeClock:
    """UTC time that only moves when the code sleeps (or a test moves it). Safe to share
    between threads; monotonic() is the same time in seconds, for the parallel run's gate."""

    def __init__(self, start=datetime(2026, 12, 10, 6, 0, tzinfo=timezone.utc)):
        self.t = start
        self.slept: list[float] = []
        self._lock = threading.Lock()

    def now(self):
        with self._lock:
            return self.t

    def monotonic(self):
        with self._lock:
            return self.t.timestamp()

    def sleep(self, seconds):
        with self._lock:
            self.slept.append(seconds)
            self.t += timedelta(seconds=seconds)


DETAIL = re.compile(r"/api/v2/events/(\d+)/(stats|player-stats|incidents)/")


def detail_body(kind, event_id, empty=False):
    if kind == "stats":
        side = (lambda: {"total_shots": None, "corner_kicks": None, "xg": {"actual": None, "estimated": None}}) if empty \
            else (lambda: {"total_shots": 11, "corner_kicks": 4, "xg": {"actual": 1.3, "estimated": False}})
        return {"event_id": event_id, "stats": {"home": side(), "away": side()},
                "shotmap": [] if empty else [{"min": 12, "type": "goal", "xg": 0.4}],
                "momentum": [], "xg_per_minute": [], "average_positions": {},
                "xg_estimated": None if empty else False}
    if kind == "player-stats":
        lines = [] if empty else [{"player_id": 1, "minutes_played": 90}, {"player_id": 2, "minutes_played": 0}]
        return {"event_id": event_id, "count": len(lines), "player_stats": lines}
    return {"event_id": event_id, "incidents": [] if empty else [{"type": "goal", "minute": 12}]}


class FakeApi:
    """Leagues, season lists, paged events and per-match detail.

    fail(url, n) may return an HTTP status, a (status, headers) pair or an exception, to use
    instead of the normal answer for call n. Matches in `empty` get empty detail; matches in
    `wrong_once` get one answer for the wrong match first."""

    def __init__(self, leagues, seasons, events_by_season, fail=None, empty=(), wrong_once=()):
        self.leagues, self.seasons, self.events = leagues, seasons, events_by_season
        self.fail = fail or (lambda url, n: None)
        self.empty, self.wrong_once = set(empty), set(wrong_once)
        self.calls: list[str] = []
        self._lock = threading.Lock()              # safe to call from the parallel run's workers

    def __call__(self, url, headers, timeout):
        with self._lock:
            n = len(self.calls)
            self.calls.append(url)
        assert headers["Authorization"] == f"Token {TOKEN}"
        failure = self.fail(url, n)
        if isinstance(failure, Exception):
            raise failure
        if isinstance(failure, int):
            failure = (failure, {})
        if isinstance(failure, tuple):
            return failure[0], failure[1], b'{"error": "simulated"}'
        parts = urllib.parse.urlparse(url)
        q = dict(urllib.parse.parse_qsl(parts.query))
        if m := re.fullmatch(r"/api/v2/leagues/(\d+)/", parts.path):
            lid = int(m[1])
            if lid not in self.leagues:
                return 404, {}, b'{"detail": "Not found."}'
            return 200, {}, json.dumps({"id": lid, "name": self.leagues[lid], "country": "X"}).encode()
        if m := re.fullmatch(r"/api/v2/leagues/(\d+)/seasons/", parts.path):
            s = self.seasons[int(m[1])]
            return 200, {}, json.dumps({"league_id": int(m[1]), "count": len(s), "seasons": s}).encode()
        if parts.path == "/api/v2/events/":
            evs = self.events[(int(q["league_id"]), int(q["season_id"]))]
            offset, limit = int(q["offset"]), int(q["limit"])
            return 200, {}, json.dumps({"count": len(evs), "next": None, "previous": None,
                                        "results": evs[offset:offset + limit]}).encode()
        if m := DETAIL.fullmatch(parts.path):
            event_id, kind = int(m[1]), m[2]
            if not any(e["id"] == event_id for evs in self.events.values() for e in evs):
                return 404, {}, b'{"detail": "Not found."}'
            answered_id = event_id
            with self._lock:
                if event_id in self.wrong_once:
                    self.wrong_once.discard(event_id)
                    answered_id = event_id + 1
            return 200, {}, json.dumps(detail_body(kind, answered_id, empty=event_id in self.empty)).encode()
        return 404, {}, b'{"detail": "Not found."}'

    def season_calls(self, season_id):
        return [u for u in self.calls if f"season_id={season_id}&" in u or u.endswith(f"season_id={season_id}")]

    def detail_calls(self):
        return [u for u in self.calls if DETAIL.search(u)]
