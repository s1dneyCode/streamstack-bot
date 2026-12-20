"""
The regional backfill (B5.11 · 0c): the eight countries' release dates and
certifications (tmdb.CURATED_REGIONS) for every title already in the catalog,
into public.media_release_dates and public.media_certifications.

From B5.11 · 0b on, the nightly (Steps 9 and 10), sync_changes' refresh and
the enrichment keep those tables current from the payloads they already
fetch; this script fills the rows of the titles none of them will touch soon.
It drains once, over several dispatches, and belongs to neither full
sequence.

THE WALK: the movies, then the shows, each in tmdb_id order, in keyset pages
of PAGE_SIZE rows of public.media (id, tmdb_id, media_type). One TMDb request
a title — TmdbClient.get_regional_payload: /movie/{id}/release_dates or
/tv/{id}/content_ratings — parsed and written by
supabase_client.write_regional_info (upsert on each table's primary key,
never a delete; a table with nothing to write is not called).

  - a title with nothing for the eight is `no_data`, and the walk goes on;
  - a 404 is `missing` (the title is gone from TMDb), and the walk goes on;
  - any other failure is an error: counted, named in one line (the first
    ERROR_LINES_MAX), and left behind once a later title lands. A transient
    database failure is retried first (three attempts, 2 s then 4 s).
    ERRORS_IN_A_ROW_MAX in a row stop the run red, with the cursor before
    the first of them: TMDb or the database is down.

THE WORKERS (B5.11.1): REGIONS_WORKERS threads (default 8, 1..16) under ONE
TmdbClient, so its one limiter (thread-safe since B5.11.1) paces every
thread's requests at TMDB_RATE_LIMIT in total; one SupabaseClient per thread
for the writes, made at the thread's first title by the factory main() hands
run; the page reads, the cursor and titles_left stay on the main thread's
client. Titles are submitted in tmdb_id order, at most `workers` in flight:
a sliding window, the next title submitted as the oldest is read, the
budget checked before each one. A spent budget therefore stops the walk
within one title per worker, as it stops the sequential walk within one
title (0b.1: chunks of workers × 4, submitted at once, let the check fire
once a chunk, so a run could overrun by four titles per worker in series).
The results are READ in tmdb_id order — the stats, the error lines, the
streak, the progress line and the cursor exactly as the sequential walk
reads them. A stop while reading (the streak, a 401, a missing table) ends
the reading there: a title still in flight finishes before the SUMMARY (its
rows may land) but is neither counted nor passed by the cursor, so the next
run asks it again; nothing past the window is asked. The cursor never passes
a title that was not tried. workers=1 is the sequential walk, step for step,
with no thread. The first dispatch, on 3/12, walked 4.1 titles a second
sequentially: round trips, not the limiter.

THE CURSOR: bot_state['backfill_regions_cursor'] = {"media_type", "after"},
the last title done in tmdb_id order, written at each page's end when it
moved, and at any stop — a 401 among them: TmdbClient._get answers TMDb
refusing the key with sys.exit(1), and the run writes its cursor and its
SUMMARY before that exit goes on (B5.11 · 0c.1). A value this script did
not write stops the run before any TMDb request. Once the shows are done the cursor stays on the last
one: a later dispatch reads an empty page and ends with titles_left=0. A
fresh walk from the first movie takes the key removed by hand.

THE BUDGET: REGIONS_TIME_BUDGET_MIN (default and ceiling 170, inside the
job's 180) is checked before every page and every title; when it is spent the
run writes its cursor, says how many titles it walked, prints the SUMMARY and
exits 0 — a plan, not a failure. Dispatch `regions` again while the SUMMARY's
titles_left is above zero.

THE FAIL-FAST: before the cursor or any TMDb request, one read of each table;
the server not having one (PGRST205 / 42P01) stops the run, naming
media_por_pais_20261203_2_migracion.sql. A table that disappears mid-run stops
it the same way at its first write, after the SUMMARY.

SUMMARY: processed, release_date_rows, certification_rows, no_data, missing,
errors, budget_hit, cursor (type:tmdb_id), titles_left (best-effort exact
count; `unknown` when it fails), titles_per_s, workers.

THE WALK'S ARGUMENTS (B5.12): what differs between this backfill and
backfill_translations.py is a Walk — the fetch, the write, the tables the
fail-fast reads and their migration, the cursor key, the row counts' names
(stats, take, the SUMMARY), the failure line, the write's name in a stop or a
retry line, the log prefix and the pool's thread name. run() takes one
(REGIONS_WALK by default), so one walker serves both; everything above holds
for either. Since B5.15 backfill_countries.py is the third, and a Walk also
names what the fail-fast selects from each table (`probe`, media_id unless a
walk says otherwise: the countries walk reads its two columns on media).

Requires TMDB_API_KEY, SUPABASE_URL and SUPABASE_KEY. It never writes media.

Run via (HUMANS ONLY — it writes to the production database):
    python -m bot.backfill_regions
"""

import os
import sys
import threading
import time
from collections import deque
from typing import Callable, NamedTuple
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

# The house's one definition of a transient RPC failure (B3.1, B5.1).
from .supabase_client import (CERTIFICATIONS_TABLE, REGIONS_MIGRATION, RELEASE_DATES_TABLE, SupabaseClient,
                              _TRANSIENT_RPC_CODES, _TRANSIENT_RPC_ERRORS, is_missing_table, regional_failure,
                              write_regional_info)
from .tmdb import TmdbClient

CURSOR_KEY = "backfill_regions_cursor"
TYPES = ("movie", "tv")
PAGE_SIZE = 1000                    # PostgREST's max-rows
DEFAULT_REGIONS_TIME_BUDGET_MIN = 170
MAX_REGIONS_TIME_BUDGET_MIN = 170   # inside the job's 180 minutes
ERRORS_IN_A_ROW_MAX = 50
ERROR_LINES_MAX = 50
PROGRESS_EVERY = 1000
_ATTEMPTS, _RETRY_DELAYS = 3, (2, 4)   # the house's transient retry (supabase_client)
DEFAULT_REGIONS_WORKERS = 8
MAX_REGIONS_WORKERS = 16


class Walk(NamedTuple):
    """What one backfill's walk names (B5.12): the regional backfill's
    machinery takes it as an argument, so one walker serves `regions` and
    `translations`."""
    prefix: str                     # the log prefix: "[REGIONS]"
    thread_name: str                # the pool's thread name prefix
    cursor_key: str                 # bot_state's key for the cursor
    tables: tuple[str, ...]         # the tables the fail-fast reads, in order
    migration: str                  # the migration a missing table names
    fetch: Callable                 # (tmdb, tmdb_id, media_type) -> payload: ONE TMDb request
    write: Callable                 # (db, media_id, media_type, payload, counts=) -> rows; raises on failure
    row_counts: tuple[str, ...]     # the names `write` counts under, as the SUMMARY prints them
    failure: Callable               # (exc) -> the failure line's text
    write_name: str                 # the write in a stop or a retry line: "the regional write"
    probe: str = "media_id"         # what the fail-fast selects from each table (B5.15: the
                                    # countries walk reads its columns on media, which has no media_id)


def _regional_payload(tmdb, tmdb_id: int, media_type: str):
    return tmdb.get_regional_payload(tmdb_id, media_type)


REGIONS_WALK = Walk(prefix="[REGIONS]", thread_name="regions", cursor_key=CURSOR_KEY,
                    tables=(RELEASE_DATES_TABLE, CERTIFICATIONS_TABLE), migration=REGIONS_MIGRATION,
                    fetch=_regional_payload, write=write_regional_info,
                    row_counts=("release_date_rows", "certification_rows"), failure=regional_failure,
                    write_name="the regional write")


class _Stop(Exception):
    """A failure that ends the run: `missing` when the server has no such table."""

    def __init__(self, what: str, exc: BaseException, missing: bool):
        super().__init__(what)
        self.what, self.exc, self.missing = what, exc, missing


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[REGIONS] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def _is_cursor(value) -> bool:
    """True for a value this script writes: a type it walks and a tmdb_id
    (a whole number, 0 before the type's first title)."""
    return (isinstance(value, dict) and set(value) == {"media_type", "after"} and value["media_type"] in TYPES
            and type(value["after"]) is int and value["after"] >= 0)


def _transient(exc: BaseException) -> bool:
    return isinstance(exc, _TRANSIENT_RPC_ERRORS) or str(getattr(exc, "code", None)) in _TRANSIENT_RPC_CODES


def _retrying(walk: Walk, what: str, attempt: int, exc: BaseException, sleep) -> None:
    delay = _RETRY_DELAYS[attempt - 1]
    print(f"{walk.prefix} {what} failed ({type(exc).__name__}, attempt {attempt} of {_ATTEMPTS}) — "
          f"retrying in {delay} s", flush=True)
    sleep(delay)


def _call(walk: Walk, what: str, fn, sleep):
    """One database call, with the house's retry of transient failures. A
    missing table is a _Stop marked missing; anything else that persists is a
    _Stop."""
    for attempt in range(1, _ATTEMPTS + 1):
        try:
            return fn()
        except Exception as exc:
            if is_missing_table(exc):
                raise _Stop(what, exc, missing=True) from None
            if not _transient(exc) or attempt >= _ATTEMPTS:
                raise _Stop(what, exc, missing=False) from None
            _retrying(walk, what, attempt, exc, sleep)


def _landed(before: dict, attempt: dict) -> dict:
    """Rows per table that landed: every attempt sends the same rows (an
    upsert), so a table's count is the most any attempt landed — once, never
    once per attempt, and never lost to a later attempt that failed first."""
    return {key: max(before.get(key, 0), attempt.get(key, 0)) for key in before.keys() | attempt.keys()}


def _write(walk: Walk, db, row: dict, media_type: str, payload, sleep) -> tuple[dict, BaseException | None]:
    """One title's write, retried while the failure is transient: the rows
    that landed over its attempts (_landed), and the last attempt's error
    (None when it landed). A missing table is a _Stop."""
    landed: dict = {}
    for attempt in range(1, _ATTEMPTS + 1):
        counts: dict = {}
        try:
            walk.write(db, row["id"], media_type, payload, counts=counts)
            return _landed(landed, counts), None
        except Exception as exc:
            landed = _landed(landed, counts)
            if is_missing_table(exc):
                raise _Stop(f"{walk.write_name} of {media_type}/{row['tmdb_id']}", exc, missing=True) from None
            if not _transient(exc) or attempt >= _ATTEMPTS:
                return landed, exc
            _retrying(walk, f"{walk.write_name} of {media_type}/{row['tmdb_id']}", attempt, exc, sleep)
    return {}, None   # unreachable: the last attempt returns


def _title(walk: Walk, tmdb, db, row: dict, media_type: str, sleep) -> dict:
    """One title: its TMDb payload, then its rows through *db*. The outcome
    the walk reads in tmdb_id order: `missing` (a 404), `written` (a payload
    came, so a write was tried), `counts` (the rows that landed) and `error`
    (None when it landed). A missing table (_Stop) and TMDb refusing the key
    (SystemExit, TmdbClient._get's 401) raise — in the sequential walk here,
    from a worker where the walk reads the title's result."""
    outcome = {"missing": False, "written": False, "counts": {}, "error": None}
    try:
        payload = walk.fetch(tmdb, int(row["tmdb_id"]), media_type)
    except requests.HTTPError as exc:
        response = getattr(exc, "response", None)
        if response is not None and response.status_code == 404:
            outcome["missing"] = True
        else:
            outcome["error"] = exc
        return outcome
    except Exception as exc:
        outcome["error"] = exc
        return outcome
    if payload is not None:
        outcome["written"] = True
        outcome["counts"], outcome["error"] = _write(walk, db, row, media_type, payload, sleep)
    return outcome


def _page(walk: Walk, db, media_type: str, after: int, sleep) -> list[dict]:
    response = _call(walk, "the read of media", lambda: (
        db.client.table("media").select("id, tmdb_id, media_type").eq("media_type", media_type)
        .gt("tmdb_id", after).order("tmdb_id").limit(PAGE_SIZE).execute()), sleep)
    return response.data or []


def _titles_left(walk: Walk, db, position: dict, sleep) -> str:
    """Titles after the cursor (best-effort; `unknown` when a count fails)."""
    try:
        left = 0
        for media_type in TYPES[TYPES.index(position["media_type"]):]:
            after = position["after"] if media_type == position["media_type"] else 0
            response = _call(walk, "the count of media", lambda: (
                db.client.table("media").select("id", count="exact").eq("media_type", media_type)
                .gt("tmdb_id", after).limit(1).execute()), sleep)
            left += response.count or 0
        return str(left)
    except _Stop as stop:
        print(f"{walk.prefix} {stop.what} failed — titles_left unknown ({walk.failure(stop.exc)})", flush=True)
        return "unknown"


def _say_stop(walk: Walk, stop: _Stop) -> None:
    if stop.missing:
        tables = " or ".join(f"public.{table}" for table in walk.tables)
        print(f"{walk.prefix} ERROR: {stop.what}: the server has no {tables} — apply {walk.migration}.", flush=True)
    else:
        print(f"{walk.prefix} ERROR: {stop.what} failed: {walk.failure(stop.exc)}", flush=True)


def run(db, tmdb, *, clock, sleep=time.sleep, budget_min: int = DEFAULT_REGIONS_TIME_BUDGET_MIN, workers: int = 1,
        make_db=None, walk: Walk = REGIONS_WALK) -> dict:
    """The walk. *clock* returns the current instant (aware UTC) and *sleep*
    stands in for time.sleep; both injected by tests. *workers* threads share
    *tmdb* (and its one limiter); each writes through its own client, made by
    *make_db* once per thread — required when *workers* is above 1. *walk*
    names what this backfill fetches, writes, checks and prints (B5.12;
    REGIONS_WALK by default). Returns the stats, with `failed` set (a reason)
    when the run is red."""
    if workers > 1 and make_db is None:
        raise ValueError("run: more than one worker takes make_db, a SupabaseClient per thread")
    started = clock()
    budget = timedelta(minutes=budget_min)
    stats = {"processed": 0, **dict.fromkeys(walk.row_counts, 0), "no_data": 0, "missing": 0,
             "errors": 0, "budget_hit": 0, "failed": None}

    # The fail-fast: the walk's tables, before the cursor and before any TMDb request.
    for table in walk.tables:
        try:
            _call(walk, f"the check of public.{table}",
                  lambda table=table: db.client.table(table).select(walk.probe).limit(1).execute(), sleep)
        except _Stop as stop:
            if stop.missing:
                print(f"{walk.prefix} ERROR: the server has no public.{table} — apply {walk.migration} "
                      f"before this backfill (nothing was asked of TMDb).", flush=True)
            else:
                _say_stop(walk, stop)
            stats["failed"] = stop.what
            return stats

    try:
        raw = _call(walk, "the read of the cursor", lambda: db.get_bot_state(walk.cursor_key), sleep)
    except _Stop as stop:
        _say_stop(walk, stop)
        stats["failed"] = stop.what
        return stats
    if raw is not None and not _is_cursor(raw):
        print(f"{walk.prefix} ERROR: bot_state['{walk.cursor_key}'] holds a value this script did not write: {raw!r} — "
              f"expected {{\"media_type\": \"movie\" or \"tv\", \"after\": a tmdb_id ≥ 0}}; stopping before any "
              f"TMDb request.", flush=True)
        stats["failed"] = "the cursor"
        return stats
    position = dict(raw) if raw is not None else {"media_type": TYPES[0], "after": 0}
    print(f"{walk.prefix} cursor: {position['media_type']}:{position['after']}"
          f"{'' if raw is not None else ' (none yet: from the first movie)'}; budget {budget_min} min; "
          f"workers {workers}", flush=True)

    committed = dict(position)          # the last title done that the cursor may pass
    saved = [dict(raw) if raw is not None else None]

    def save(value: dict) -> None:
        if value != saved[0]:
            _call(walk, "the write of the cursor", lambda: db.set_bot_state(walk.cursor_key, dict(value)), sleep)
            saved[0] = dict(value)

    streak, error_lines = 0, 0
    refused: SystemExit | None = None
    local = threading.local()

    def work(row: dict, media_type: str) -> dict:
        """A worker's title, written through its own thread's client (made at its first title)."""
        if getattr(local, "db", None) is None:
            local.db = make_db()
        return _title(walk, tmdb, local.db, row, media_type, sleep)

    def take(row: dict, media_type: str, outcome_of) -> bool:
        """One title, read in tmdb_id order as the sequential walk always read
        it: counted, then its outcome (*outcome_of*: the title's own call, or
        its worker's result — a 401 or a _Stop raises here), its stats, its
        error line, the streak, `committed` and the progress line. False when
        the streak stops the run."""
        nonlocal position, committed, streak, error_lines
        tmdb_id = int(row["tmdb_id"])
        stats["processed"] += 1
        outcome = outcome_of()
        error, counts = outcome["error"], outcome["counts"]
        stats["missing"] += outcome["missing"]
        for name in walk.row_counts:
            stats[name] += counts.get(name, 0)
        if outcome["written"] and error is None and not any(counts.get(name) for name in walk.row_counts):
            stats["no_data"] += 1
        position = {"media_type": media_type, "after": tmdb_id}
        if error is None:
            streak = 0
            committed = dict(position)
        else:
            stats["errors"] += 1
            streak += 1
            if error_lines < ERROR_LINES_MAX:
                error_lines += 1
                print(f"{walk.prefix} {media_type}/{tmdb_id}: {walk.failure(error)}", flush=True)
                if error_lines == ERROR_LINES_MAX:
                    print(f"{walk.prefix} {ERROR_LINES_MAX} error lines printed; further errors are "
                          f"counted, not named", flush=True)
            if streak >= ERRORS_IN_A_ROW_MAX:
                print(f"{walk.prefix} ERROR: {streak} titles failed in a row — TMDb or the database is "
                      f"down; stopping with the cursor before them "
                      f"({committed['media_type']}:{committed['after']}).", flush=True)
                stats["failed"] = "errors in a row"
                return False
        if stats["processed"] % PROGRESS_EVERY == 0:
            print(f"{walk.prefix} {stats['processed']} title(s) — at {media_type}:{tmdb_id}, "
                  f"{stats['errors']} error(s)", flush=True)
        return True

    pool = ThreadPoolExecutor(max_workers=workers, thread_name_prefix=walk.thread_name) if workers > 1 else None
    try:
        for media_type in TYPES[TYPES.index(position["media_type"]):]:
            if media_type != position["media_type"]:
                position = {"media_type": media_type, "after": 0}   # the cursor moves with the first show done
            while True:
                if clock() - started >= budget:
                    stats["budget_hit"] = 1
                    break
                rows = _page(walk, db, media_type, position["after"], sleep)
                if pool is None:                                    # one worker: the sequential walk
                    for row in rows:
                        if clock() - started >= budget:
                            stats["budget_hit"] = 1
                            break
                        if not take(row, media_type, lambda row=row: _title(walk, tmdb, db, row, media_type, sleep)):
                            break
                else:                                               # a sliding window of `workers` in flight
                    queue, window = iter(rows), deque()
                    try:
                        while True:
                            while len(window) < workers and not stats["budget_hit"]:
                                row = next(queue, None)
                                if row is None:
                                    break
                                if clock() - started >= budget:
                                    stats["budget_hit"] = 1
                                    break
                                window.append((row, pool.submit(work, row, media_type)))
                            if not window:
                                break
                            row, future = window.popleft()          # read in tmdb_id order, never as they finish
                            if not take(row, media_type, future.result):
                                break
                    finally:
                        for _, future in window:
                            future.cancel()                         # one not started yet is never asked
                if stats["budget_hit"] or stats["failed"]:
                    break
                save(committed)
                if len(rows) < PAGE_SIZE:
                    break
            if stats["budget_hit"] or stats["failed"]:
                break
    except _Stop as stop:
        _say_stop(walk, stop)
        stats["failed"] = stop.what
    except SystemExit as exc:       # TmdbClient._get's 401: TMDb refused TMDB_API_KEY; it exits after this run's cursor
        print(f"{walk.prefix} ERROR: TMDb refused the key (401) — stopping with the cursor at "
              f"{committed['media_type']}:{committed['after']}.", flush=True)
        stats["failed"] = "TMDb refused the key"
        refused = exc
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)           # the titles in flight finish before the SUMMARY

    if stats["budget_hit"]:
        print(f"{walk.prefix} time budget of {budget_min} min reached after {stats['processed']} title(s)", flush=True)
    try:
        save(committed)                 # at any stop: the budget, a red stop, or the walk's end
    except _Stop as stop:
        _say_stop(walk, stop)
        stats["failed"] = stats["failed"] or stop.what
    stats["cursor"] = f"{committed['media_type']}:{committed['after']}"
    stats["workers"] = workers
    stats["titles_left"] = _titles_left(walk, db, committed, sleep)
    elapsed = (clock() - started).total_seconds()
    per_s = f"{stats['processed'] / elapsed:.1f}" if stats["processed"] and elapsed > 0 else "-"
    rows = " ".join(f"{name}={stats[name]}" for name in walk.row_counts)
    print(f"{walk.prefix} SUMMARY processed={stats['processed']} {rows} "
          f"no_data={stats['no_data']} missing={stats['missing']} "
          f"errors={stats['errors']} budget_hit={stats['budget_hit']} cursor={stats['cursor']} "
          f"titles_left={stats['titles_left']} titles_per_s={per_s} workers={workers}", flush=True)
    if refused is not None:
        raise refused               # the 401's own exit (1), now that the cursor and the SUMMARY are out
    return stats


def _knob(name: str, default: int, low: int, high: int, prefix: str = "[REGIONS]") -> int:
    """An integer from the environment, refused (exit 1) outside [low, high];
    *prefix* is the log prefix of the line that says so."""
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        value = None
    if value is None or value < low or value > high:
        print(f"{prefix} ERROR: {name} must be between {low} and {high} (got {raw!r}).")
        sys.exit(1)
    return value


def main(clock=None, sleep=None) -> None:
    """*clock* returns the current instant (aware UTC) and *sleep* stands in
    for time.sleep; both injected by tests, the real ones otherwise."""
    print("[REGIONS] Starting the regional release dates and certifications backfill...")
    config = load_env()
    budget_min = _knob("REGIONS_TIME_BUDGET_MIN", DEFAULT_REGIONS_TIME_BUDGET_MIN, 1, MAX_REGIONS_TIME_BUDGET_MIN)
    workers = _knob("REGIONS_WORKERS", DEFAULT_REGIONS_WORKERS, 1, MAX_REGIONS_WORKERS)
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])              # ONE client, so one limiter for every thread
    stats = run(db, tmdb, clock=clock if clock is not None else (lambda: datetime.now(timezone.utc)),
                sleep=sleep if sleep is not None else time.sleep, budget_min=budget_min, workers=workers,
                make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]))
    if stats.get("failed"):
        sys.exit(1)  # said above: the run is red


if __name__ == "__main__":
    main()
