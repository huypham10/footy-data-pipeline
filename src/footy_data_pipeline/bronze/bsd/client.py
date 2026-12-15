"""HTTP client for the BSD API (sports.bzzoiro.com), and the [bsd] settings.

One call = one attempt. Every attempt is recorded (`Recorder.log_request`), and the daily budget
is checked before each one, counted per UTC day across runs from those records. Failures are
raised as typed exceptions, so the caller decides what they mean for its unit of work:

  network error, timeout, 5xx, a 200 that isn't JSON -> RequestFailed(retryable=True)
  404 and other 4xx                                  -> RequestFailed(retryable=False)
  401 / 403                                          -> AuthFailed (stops the run: nothing can succeed)
  429 with Retry-After <= max_wait_seconds           -> waited out, the same request is repeated
  429 otherwise (the daily quota)                    -> QuotaExhausted (stops the run cleanly)
  today's budget or the run's --max-requests reached -> BudgetReached (stops the run cleanly)

In a parallel run (max_workers > 1) each worker thread has its own Client, and all of them share
one Gate: pacing across all workers, a budget that counts requests in flight, and a pause after a
short 429 that holds every worker. Without a gate a Client paces and checks the budget itself.

The token is read from the environment variable named in config and sent only in the
Authorization header. URLs never contain it, so requests can be logged and stored by URL.
"""
from __future__ import annotations

import functools
import json
import logging
import math
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Protocol

from ...config import Config
from ...errors import PipelineError

log = logging.getLogger(__name__)

USER_AGENT = "footy-data-pipeline/0.2"
ERROR_BODY_CHARS = 300
# Match-detail job kinds the code knows how to check (matches.py); config picks which to fetch.
DETAIL_KINDS = ("stats", "player_stats", "incidents")

# transport(url, headers, timeout) -> (status, response headers with lower-case names, body).
# Raises OSError on a network failure.
Transport = Callable[[str, dict, float], tuple[int, dict, bytes]]


def urllib_transport(url: str, headers: dict, timeout: float) -> tuple[int, dict, bytes]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, {k.lower(): v for k, v in response.headers.items()}, response.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in (e.headers or {}).items()}, e.read()


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


# --- errors ----------------------------------------------------------------------------

class StopRun(PipelineError):
    """End the run cleanly: everything saved so far is kept, the next run carries on."""


class BudgetReached(StopRun):
    pass


class QuotaExhausted(StopRun):
    pass


class AuthFailed(PipelineError):
    pass


class RequestFailed(Exception):
    """One request failed. `retryable` says whether repeating it later could succeed."""

    def __init__(self, url: str, reason: str, status: int | None, retryable: bool):
        self.url, self.reason, self.status, self.retryable = url, reason, status, retryable
        super().__init__(f"{url}: {reason}")


# --- settings --------------------------------------------------------------------------

@dataclass(frozen=True)
class Settings:
    base_url: str
    token_env: str
    league_ids: tuple[int, ...]
    first_season: int
    last_season: int | None                  # None: up to the latest finished season
    league_last_season: dict[int, int]       # per-league overrides from [bsd.leagues.<id>]
    detail_first_season: int                 # match detail: start year of the earliest season
    league_detail_first_season: dict[int, int]
    detail_endpoints: dict[str, str]         # job kind -> path template with {event_id}
    page_size: int
    max_requests_per_day: int                # these three: from the environment variable named by
    min_interval_seconds: float              #   <setting>_env if set, else config (they depend on the
    max_workers: int                         #   API plan, not on the pipeline's rules)
    timeout_seconds: float
    max_retries: int                         # planner requests: in-run retries
    retry_backoff_seconds: float
    max_attempts: int                        # jobs: failures before a job is dead
    retry_delay_minutes: tuple[float, ...]   # jobs: wait before attempt 2, 3, ...
    max_wait_seconds: float                  # longest Retry-After waited out on a 429
    played_statuses: frozenset[str]
    void_statuses: frozenset[str]

    @classmethod
    def from_config(cls, cfg: Config) -> Settings:
        b = cfg.raw["bsd"]
        league_ids = tuple(int(i) for i in b["league_ids"])
        overrides = {int(k): v for k, v in b.get("leagues", {}).items()}
        problems = [f"[bsd.leagues.{k}]: league {k} is not in [bsd].league_ids"
                    for k in overrides if k not in league_ids]
        played, void = frozenset(b["statuses"]["played"]), frozenset(b["statuses"]["void"])
        if played & void:
            problems.append(f"[bsd.statuses]: listed as both played and void: {sorted(played & void)}")
        if not b["retry_delay_minutes"]:
            problems.append("[bsd].retry_delay_minutes is empty")
        endpoints = dict(b.get("detail_endpoints", {}))
        unknown = sorted(set(endpoints) - set(DETAIL_KINDS))
        if unknown:
            problems.append(f"[bsd.detail_endpoints]: unknown job kinds {unknown}; known: {list(DETAIL_KINDS)}")
        problems += [f"[bsd.detail_endpoints].{k}: the path needs an {{event_id}} placeholder"
                     for k, path in endpoints.items() if "{event_id}" not in path]
        max_requests_per_day = read_plan_setting(b, "max_requests_per_day", int, 1, problems)
        min_interval_seconds = read_plan_setting(b, "min_interval_seconds", float, 0, problems)
        max_workers = read_plan_setting(b, "max_workers", int, 1, problems)
        PipelineError.raise_if(problems, "config problems:")
        return cls(
            base_url=b["base_url"].rstrip("/"),
            token_env=b["token_env"],
            league_ids=league_ids,
            first_season=int(b["first_season"]),
            last_season=int(b["last_season"]) if b.get("last_season") is not None else None,
            league_last_season={k: int(v["last_season"]) for k, v in overrides.items() if "last_season" in v},
            detail_first_season=int(b["detail_first_season"]),
            league_detail_first_season={k: int(v["detail_first_season"]) for k, v in overrides.items()
                                        if "detail_first_season" in v},
            detail_endpoints={k: endpoints[k] for k in DETAIL_KINDS if k in endpoints},
            page_size=int(b["page_size"]),
            max_requests_per_day=max_requests_per_day,
            min_interval_seconds=min_interval_seconds,
            max_workers=max_workers,
            timeout_seconds=float(b["timeout_seconds"]),
            max_retries=int(b["max_retries"]),
            retry_backoff_seconds=float(b["retry_backoff_seconds"]),
            max_attempts=int(b["max_attempts"]),
            retry_delay_minutes=tuple(float(m) for m in b["retry_delay_minutes"]),
            max_wait_seconds=float(b["max_wait_seconds"]),
            played_statuses=played,
            void_statuses=void,
        )

    def last_season_for(self, league_id: int) -> int | None:
        return self.league_last_season.get(league_id, self.last_season)

    def detail_first_season_for(self, league_id: int) -> int:
        return self.league_detail_first_season.get(league_id, self.detail_first_season)


def read_plan_setting(b: dict, name: str, kind: type, minimum: float, problems: list[str]):
    """A setting that depends on the API plan: the environment variable named by [bsd].<name>_env
    when it is set, else [bsd].<name>. kind is int (a whole number) or float; the value must be
    at least minimum. A bad value is added to problems (and 0 returned)."""
    env = b[f"{name}_env"]
    value, source = os.environ.get(env, "").strip(), f"environment variable {env}"
    if not value:
        value, source = str(b[name]), f"[bsd].{name}"
    try:
        n = kind(value)
    except ValueError:
        n = None
    if n is None or not math.isfinite(n) or n < minimum:
        what = ("a positive whole number" if minimum == 1 else f"a whole number of at least {minimum:g}") \
            if kind is int else f"a number of at least {minimum:g}"
        problems.append(f"{source} must be {what}, got {value!r}")
        return kind(0)
    return n


def read_token(settings: Settings) -> str:
    token = os.environ.get(settings.token_env, "").strip()
    if not token:
        raise PipelineError(f"no API token: set the environment variable {settings.token_env}")
    return token


# --- client ----------------------------------------------------------------------------

class Recorder(Protocol):
    def log_request(self, job_id: int | None, url: str, started: datetime, seconds: float,
                    status: int | None, error: str | None, n_bytes: int | None) -> None: ...

    def requests_today(self, now: datetime) -> int: ...


def retry_after_seconds(headers: dict | None) -> float | None:
    """Retry-After as seconds, or None if absent or not a number (an HTTP date is treated as
    'not soon')."""
    value = (headers or {}).get("retry-after")
    try:
        return max(float(value), 0.0) if value is not None else None
    except ValueError:
        return None


class Gate:
    """Shared by the clients of a parallel run (one per worker thread)."""

    def __init__(self, settings: Settings, recorder: Recorder, max_requests: int | None = None,
                 already_made: int = 0, sleep: Callable[[float], None] = time.sleep,
                 now: Callable[[], datetime] = utc_now, monotonic: Callable[[], float] = time.monotonic):
        self.settings, self.recorder, self.max_requests = settings, recorder, max_requests
        self.sleep, self.now, self.monotonic = sleep, now, monotonic
        self.started = already_made              # requests started this run, for --max-requests
        self.in_flight = 0                       # started but not yet recorded
        self._next_start: float | None = None    # earliest start of the next request (monotonic)
        self._paused_until: float | None = None
        self._closed: str | None = None
        self._lock = threading.Lock()

    def acquire(self) -> None:
        """Before a request: check the budget, reserve the next start time, then wait for it.
        Raises BudgetReached, or StopRun once the run is stopping."""
        with self._lock:
            if self._closed:
                raise StopRun(f"stopping: {self._closed}")
            if self.max_requests is not None and self.started >= self.max_requests:
                raise BudgetReached(f"stopped after {self.started} requests (--max-requests); run again to continue")
            used = self.recorder.requests_today(self.now()) + self.in_flight
            if used >= self.settings.max_requests_per_day:
                raise BudgetReached(f"today's request budget is used up ({used:,} of "
                                    f"{self.settings.max_requests_per_day:,}, per UTC day); "
                                    f"run again after midnight UTC to continue")
            t = self.monotonic()
            start = max(t, self._next_start or t, self._paused_until or t)
            self._next_start = start + self.settings.min_interval_seconds
            self.started += 1
            self.in_flight += 1
        if start > t:
            self.sleep(start - t)

    def finish(self, record: Callable[[], None] | None) -> None:
        """After a request: record it (None if it never completed), then free its budget slot."""
        with self._lock:
            try:
                if record is not None:
                    record()
            finally:
                self.in_flight -= 1

    def pause(self, seconds: float) -> None:
        """A short 429: no worker starts a request until `seconds` from now."""
        with self._lock:
            until = self.monotonic() + seconds
            self._paused_until = max(self._paused_until or until, until)

    def close(self, reason: str) -> None:
        """The run is stopping: refuse every further request."""
        with self._lock:
            self._closed = reason


@dataclass
class Client:
    settings: Settings
    token: str
    recorder: Recorder
    transport: Transport = urllib_transport
    sleep: Callable[[float], None] = time.sleep
    now: Callable[[], datetime] = utc_now
    monotonic: Callable[[], float] = time.monotonic
    max_requests: int | None = None          # this run's cap (--max-requests); None: daily budget only
    job_id: int | None = None                # set by the runner, stored with each request
    gate: Gate | None = None                 # parallel runs: shared pacing, budget and 429 pause
    requests_made: int = 0
    failed_requests: int = 0
    _last_request: float | None = field(default=None, repr=False)

    def url(self, path: str, params: dict | None = None) -> str:
        query = f"?{urllib.parse.urlencode(sorted(params.items()))}" if params else ""
        return f"{self.settings.base_url}{path}{query}"

    def get(self, path: str, params: dict | None = None) -> bytes:
        """One GET; returns the body of a 200 response, otherwise raises (see module doc)."""
        url = self.url(path, params)
        headers = {"Authorization": f"Token {self.token}", "Accept": "application/json",
                   "User-Agent": USER_AGENT}
        waits = 0
        while True:
            if self.gate:
                self.gate.acquire()
            else:
                self._check_budget()
                self._pace()
            started, t0 = self.now(), self.monotonic()
            status, response_headers, body, error = None, {}, b"", None
            try:
                status, response_headers, body = self.transport(url, headers, self.settings.timeout_seconds)
            except OSError as e:          # connection refused, DNS, timeout (URLError is an OSError)
                error = f"network error: {e}"
            except BaseException:         # a crash or Ctrl-C mid-request: nothing to record
                if self.gate:
                    self.gate.finish(None)
                raise
            seconds = self.monotonic() - t0
            self.requests_made += 1
            if error is None and status != 200:
                error = f"HTTP {status}: {body[:ERROR_BODY_CHARS].decode('utf-8', 'replace')}"
            record = functools.partial(self.recorder.log_request, self.job_id, url, started, seconds, status,
                                       error, None if status is None else len(body))
            if self.gate:
                self.gate.finish(record)
            else:
                record()
            log.debug("GET %s -> %s, %.2fs (request %d this run)", url,
                      f"{status}, {len(body)} bytes" if error is None else error, seconds, self.requests_made)
            if error is None:
                return body

            self.failed_requests += 1
            if status is None or status >= 500:
                raise RequestFailed(url, error, status, retryable=True)
            if status == 429:
                wait = retry_after_seconds(response_headers)
                if wait is not None and wait <= self.settings.max_wait_seconds and waits < self.settings.max_retries:
                    waits += 1
                    log.warning("%s: rate limited (HTTP 429), waiting %.0fs as the API asks", path, wait)
                    if self.gate:
                        self.gate.pause(wait)         # every worker waits, not only this one
                    else:
                        self.sleep(wait)
                    continue
                raise QuotaExhausted(f"the API's daily request allowance is used up ({error}); "
                                     f"it resets at midnight UTC, run again then to continue")
            if status in (401, 403):
                raise AuthFailed(f"{path}: {error}; check the token in ${self.settings.token_env} "
                                 f"and what the plan allows")
            raise RequestFailed(url, error, status, retryable=False)

    def get_json(self, path: str, params: dict | None = None) -> tuple[bytes, dict]:
        body = self.get(path, params)
        try:
            data = json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError) as e:
            raise RequestFailed(self.url(path, params), f"response is not JSON ({e})", 200, retryable=True) from None
        if not isinstance(data, dict):
            raise RequestFailed(self.url(path, params), f"expected a JSON object, got {type(data).__name__}",
                                200, retryable=True)
        return body, data

    def get_json_retrying(self, path: str, params: dict | None = None) -> tuple[bytes, dict]:
        """For the planner's own requests, which aren't jobs: retryable failures are retried
        within the run, with a short exponential backoff."""
        for attempt in range(self.settings.max_retries + 1):
            try:
                return self.get_json(path, params)
            except RequestFailed as e:
                if not e.retryable or attempt == self.settings.max_retries:
                    raise
                wait = self.settings.retry_backoff_seconds * 2 ** attempt
                log.warning("%s: %s; retry %d of %d in %.0fs", path, e.reason, attempt + 1,
                            self.settings.max_retries, wait)
                self.sleep(wait)
        raise AssertionError("unreachable")

    def _check_budget(self) -> None:
        if self.max_requests is not None and self.requests_made >= self.max_requests:
            raise BudgetReached(f"stopped after {self.requests_made} requests (--max-requests); "
                                f"run again to continue")
        used = self.recorder.requests_today(self.now())
        if used >= self.settings.max_requests_per_day:
            raise BudgetReached(f"today's request budget is used up ({used:,} of "
                                f"{self.settings.max_requests_per_day:,}, per UTC day); "
                                f"run again after midnight UTC to continue")

    def _pace(self) -> None:
        if self._last_request is not None:
            wait = self.settings.min_interval_seconds - (self.monotonic() - self._last_request)
            if wait > 0:
                self.sleep(wait)
        self._last_request = self.monotonic()
