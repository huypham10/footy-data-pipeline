"""Ingest state in SQLite (data/bronze/bsd/state.sqlite), and the run lock.

Two tables:
  jobs      one row per unit of work saved as a whole (a season's match list; later one
            match's stats, player stats or incidents), with its status and failure history
  requests  every HTTP attempt; today's rows are the daily budget

Request rows are committed as soon as they happen, so the budget stays exact even if the run
dies mid-job. A job's own update is one statement, made after its files are in place: if the
process dies in between, the job is still pending and is simply done again.

One connection, guarded by a lock: the parallel match-job runner's worker threads log their
requests and read the budget while the main thread updates jobs, and every method here holds the
lock for its whole transaction.

The raw files, not this database, are the data. Losing the database costs no requests: the
planner marks a new job done when its file is already on disk and passes the job's checks.
"""
from __future__ import annotations

import fcntl
import functools
import os
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Collection, Iterator

from ...errors import PipelineError

SCHEMA_VERSION = 1
PENDING, DONE, FAILED, DEAD = "pending", "done", "failed", "dead"
JOB_STATUSES = (PENDING, DONE, FAILED, DEAD)

SCHEMA = """
CREATE TABLE jobs (
    job_id      INTEGER PRIMARY KEY,
    kind        TEXT NOT NULL CHECK (kind IN ('season', 'stats', 'player_stats', 'incidents')),
    key         TEXT NOT NULL,          -- '1/1058' (season) or '1/1058/4417305' (match)
    league_id   INTEGER NOT NULL,
    season_id   INTEGER NOT NULL,
    event_id    INTEGER,                -- match jobs only
    season_year INTEGER NOT NULL,       -- start year; orders the work newest first
    status      TEXT NOT NULL CHECK (status IN ('pending', 'done', 'failed', 'dead')),
    attempts    INTEGER NOT NULL DEFAULT 0,
    retry_at    TEXT,                   -- UTC; failed jobs only
    last_error  TEXT,
    done_at     TEXT,                   -- UTC
    result      TEXT,                   -- JSON summary of what was saved
    UNIQUE (kind, key)
);
CREATE INDEX jobs_due ON jobs (kind, status, retry_at);

CREATE TABLE requests (
    request_id  INTEGER PRIMARY KEY,
    job_id      INTEGER REFERENCES jobs,   -- NULL for the planner's own requests
    url         TEXT NOT NULL,             -- never contains the token
    started_at  TEXT NOT NULL,             -- UTC
    seconds     REAL,
    http_status INTEGER,                   -- NULL for a network error
    error       TEXT,
    bytes       INTEGER
);
CREATE INDEX requests_started ON requests (started_at);
"""


def ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_ts(value: str) -> datetime:
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


@dataclass(frozen=True)
class Job:
    job_id: int
    kind: str
    key: str
    league_id: int
    season_id: int
    event_id: int | None
    season_year: int
    status: str
    attempts: int
    retry_at: str | None
    last_error: str | None
    done_at: str | None
    result: str | None


def _locked(method):
    """Hold the State's lock for the whole method, so threads never share a transaction."""
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return wrapper


class State:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self._lock = threading.RLock()            # re-entrant: some methods call others
        self.con = sqlite3.connect(path, check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        version = self.con.execute("PRAGMA user_version").fetchone()[0]
        if version == 0:
            with self.con:
                self.con.executescript(SCHEMA)
                self.con.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
        elif version != SCHEMA_VERSION:
            raise PipelineError(f"{path}: state schema version {version}, this code expects {SCHEMA_VERSION}")

    @_locked
    def close(self) -> None:
        self.con.close()

    # --- requests ---

    @_locked
    def log_request(self, job_id, url, started, seconds, status, error, n_bytes) -> None:
        with self.con:
            self.con.execute(
                "INSERT INTO requests (job_id, url, started_at, seconds, http_status, error, bytes) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)", (job_id, url, ts(started), seconds, status, error, n_bytes))

    @_locked
    def requests_today(self, now: datetime) -> int:
        midnight = now.astimezone(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        return self.con.execute("SELECT COUNT(*) FROM requests WHERE started_at >= ?", (ts(midnight),)).fetchone()[0]

    # --- jobs ---

    @_locked
    def add_job(self, kind: str, key: str, league_id: int, season_id: int, season_year: int,
                event_id: int | None = None) -> Job | None:
        """Add a pending job; returns it, or None if a job with this kind and key exists."""
        with self.con:
            cur = self.con.execute(
                "INSERT OR IGNORE INTO jobs (kind, key, league_id, season_id, event_id, season_year, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)", (kind, key, league_id, season_id, event_id, season_year, PENDING))
        return self.get(kind, key) if cur.rowcount == 1 else None

    @_locked
    def get(self, kind: str, key: str) -> Job | None:
        row = self.con.execute("SELECT * FROM jobs WHERE kind = ? AND key = ?", (kind, key)).fetchone()
        return Job(**dict(row)) if row else None

    def _filters(self, league_ids, season_years) -> tuple[str, list]:
        sql, args = "", []
        if league_ids:
            sql += f" AND league_id IN ({','.join('?' * len(league_ids))})"
            args += list(league_ids)
        if season_years:
            sql += f" AND season_year IN ({','.join('?' * len(season_years))})"
            args += list(season_years)
        return sql, args

    @_locked
    def add_jobs(self, rows: list[tuple]) -> list[Job]:
        """Add many pending jobs in one transaction: rows of (kind, key, league_id, season_id,
        season_year, event_id). Existing ones are left alone. Returns the jobs added."""
        added = []
        with self.con:
            for kind, key, league_id, season_id, season_year, event_id in rows:
                cur = self.con.execute(
                    "INSERT OR IGNORE INTO jobs (kind, key, league_id, season_id, event_id, season_year, status) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)", (kind, key, league_id, season_id, event_id, season_year, PENDING))
                if cur.rowcount == 1:
                    added.append((kind, key))
        return [self.get(kind, key) for kind, key in added]

    @_locked
    def count_jobs(self, kinds: tuple[str, ...], league_id: int, season_id: int) -> int:
        return self.con.execute(
            f"SELECT COUNT(*) FROM jobs WHERE league_id = ? AND season_id = ? AND kind IN ({','.join('?' * len(kinds))})",
            [league_id, season_id, *kinds]).fetchone()[0]

    @_locked
    def next_due(self, kinds: str | tuple[str, ...], now: datetime, league_ids=None, season_years=None,
                 exclude: Collection[int] = ()) -> Job | None:
        """The next job to run: pending, or failed with its retry time passed; newest season first.
        exclude: job ids to skip (jobs already in flight)."""
        kinds = (kinds,) if isinstance(kinds, str) else tuple(kinds)
        where, args = self._filters(league_ids, season_years)
        if exclude:
            where += f" AND job_id NOT IN ({','.join('?' * len(exclude))})"
            args += list(exclude)
        row = self.con.execute(
            f"SELECT * FROM jobs WHERE kind IN ({','.join('?' * len(kinds))}) "
            f"AND (status = ? OR (status = ? AND retry_at <= ?)){where} "
            f"ORDER BY season_year DESC, league_id, job_id LIMIT 1",
            [*kinds, PENDING, FAILED, ts(now), *args]).fetchone()
        return Job(**dict(row)) if row else None

    @_locked
    def next_retry_at(self, kinds: str | tuple[str, ...], league_ids=None, season_years=None) -> datetime | None:
        kinds = (kinds,) if isinstance(kinds, str) else tuple(kinds)
        where, args = self._filters(league_ids, season_years)
        value = self.con.execute(
            f"SELECT MIN(retry_at) FROM jobs WHERE kind IN ({','.join('?' * len(kinds))}) AND status = ?{where}",
            [*kinds, FAILED, *args]).fetchone()[0]
        return parse_ts(value) if value else None

    def mark_done(self, job: Job, result: str, now: datetime) -> None:
        self.mark_done_many([(job, result)], now)

    @_locked
    def mark_done_many(self, done: list[tuple[Job, str]], now: datetime) -> None:
        with self.con:
            self.con.executemany(
                "UPDATE jobs SET status = ?, attempts = 0, retry_at = NULL, last_error = NULL, done_at = ?, "
                "result = ? WHERE job_id = ?", [(DONE, ts(now), result, job.job_id) for job, result in done])

    @_locked
    def detail_summary(self, league_id: int) -> list[sqlite3.Row]:
        """Per match-detail kind: job counts by status and result, and the earliest season with data."""
        return self.con.execute(
            "SELECT kind, status, result, COUNT(*) AS n, MIN(season_year) AS first_year FROM jobs "
            "WHERE league_id = ? AND kind != 'season' GROUP BY kind, status, result", (league_id,)).fetchall()

    @_locked
    def mark_failed(self, job: Job, error: str, now: datetime, retry_delay_minutes: tuple[float, ...],
                    max_attempts: int, dead: bool = False) -> str:
        """Record a failure. Returns the new status: failed (due again after the next delay) or
        dead (a repeat can't succeed, or max_attempts reached)."""
        attempts = job.attempts + 1
        if dead or attempts >= max_attempts:
            status, retry_at = DEAD, None
        else:
            delay = retry_delay_minutes[min(attempts - 1, len(retry_delay_minutes) - 1)]
            status, retry_at = FAILED, ts(now + timedelta(minutes=delay))
        with self.con:
            self.con.execute("UPDATE jobs SET status = ?, attempts = ?, retry_at = ?, last_error = ? "
                             "WHERE job_id = ?", (status, attempts, retry_at, error, job.job_id))
        return status

    @_locked
    def retry_dead(self, kind: str | None = None) -> int:
        """Make dead jobs pending again, with a clean failure count."""
        sql, args = "UPDATE jobs SET status = ?, attempts = 0, retry_at = NULL WHERE status = ?", [PENDING, DEAD]
        if kind:
            sql, args = sql + " AND kind = ?", args + [kind]
        with self.con:
            return self.con.execute(sql, args).rowcount

    @_locked
    def reset_to_pending(self, jobs: list[Job]) -> None:
        """Make done jobs pending again, as if never fetched (their files are gone)."""
        with self.con:
            self.con.executemany(
                "UPDATE jobs SET status = ?, attempts = 0, retry_at = NULL, last_error = NULL, done_at = NULL, "
                "result = NULL WHERE job_id = ?", [(PENDING, job.job_id) for job in jobs])

    @_locked
    def jobs(self, kind: str | None = None, league_id: int | None = None, status: str | None = None) -> list[Job]:
        sql, args = "SELECT * FROM jobs WHERE 1 = 1", []
        if kind:
            sql, args = sql + " AND kind = ?", args + [kind]
        if status:
            sql, args = sql + " AND status = ?", args + [status]
        if league_id is not None:
            sql, args = sql + " AND league_id = ?", args + [league_id]
        return [Job(**dict(r)) for r in self.con.execute(sql + " ORDER BY league_id, season_year, job_id", args)]


@contextmanager
def run_lock(path: Path) -> Iterator[None]:
    """One run at a time. An OS lock (flock) on the file, not the file's existence: the OS
    releases it when the process ends, even after a crash, so a dead run never blocks the next."""
    path.parent.mkdir(parents=True, exist_ok=True)
    f = open(path, "a+")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        f.close()
        raise PipelineError(f"another ingest run is active (it holds the lock on {path}); "
                            f"wait for it to finish") from None
    try:
        f.seek(0)
        f.truncate()
        f.write(f"{os.getpid()}\n")
        f.flush()
        yield
    finally:
        fcntl.flock(f, fcntl.LOCK_UN)
        f.close()
