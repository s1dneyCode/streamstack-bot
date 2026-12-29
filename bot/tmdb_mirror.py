"""
The TMDb image mirror (B5.8): every image the app still loads from
image.tmdb.org, copied once to our own Storage with a one-year cache.

Why (decided 27/10): the app should read everything from our side and be
optimised from there. Three kinds of image still came from TMDb's CDN, each at
the one size the app asks for:
  - backdrops — media.backdrop_path, drawn at w1280;
  - title logos — media.title_logo_url, stored as TMDb's w500 URL;
  - cast and crew photos — media_credits.profile_path, drawn at w185.
Each file lands at media-images/tmdb/{size}/{file}, under TMDb's own file
name, so the app builds our address from what it already has. A TMDb file
name never changes its bytes (a new image is a new name), so a year of cache
is safe. The bytes are uploaded as TMDb served them — never re-encoded, never
resized — with the content type the CDN answered.

The ledger: public.tmdb_image_mirror (migration tmdb_image_mirror, Claude's)
holds one row per (size, file) copied ('ok', with its bytes) or answered 404
('missing', so it is not asked again).

WHAT A RUN ASKS (B5.27): ONE call, tmdb_mirror_pending(p_limit) (migration
tmdb_mirror_pending, Claude's), with the run's file cap as p_limit. It answers
at most three rows, one per size with something new: size ('w1280', 'w500',
'w185'), total (how many paths the ledger does not hold, also beyond p_limit)
and paths (the first p_limit of them, as they are stored: "/abc.jpg", or a
logo's whole URL). A logo at another size than w500 is always among the paths
of w500. No row: nothing new. The paths come as an array because PostgREST
returns at most 1,000 rows a call. The server counts every title, a title TMDb
no longer has included: its files are asked once, and a 404 goes to the ledger.
Until B5.27 every run walked the catalogue from its first page through
tmdb_mirror_titles and tmdb_mirror_missing (about 4,900 calls and 8.4 GB read
from disk), nearly always to find nothing: from 26/10 to 29/12 those two calls
read 1,390 GB, 78 % of all the database read from disk. They stay on the
server; this module never calls them.

The answer becomes (size, file) in SIZES' order, each once: a logo whose URL
is not TMDb's w500 is counted `skipped_size` and never fetched; a name the
ledger cannot hold is an error, never fetched. The files are fetched and
uploaded by a pool of workers (one Supabase client per worker thread: the
shared client builds its storage client lazily, without a lock), a chunk at a
time, the budget and the cap checked between chunks. The ledger rows are
upserted on (size, file) every LEDGER_CHUNK files and once at the end,
whatever ended the run (the budget, the cap, the breaker). The call and the
ledger stay on the main thread. A run that dies between an upload and its
ledger write uploads that file again next time — an upsert of the same bytes:
harmless. A failed file records nothing and comes back in the next run's
answer; a run never asks twice.

Outcomes per file (posters_hd.fetch_image, B5.3's split): OK → uploaded, then
ledgered 'ok'; MISSING (404) → ledgered 'missing', no upload; ERROR (a
timeout, a 5xx, anything else), a content type this mirror does not keep, or
a failed upload → nothing recorded, asked again next run.

A time budget (TMDB_MIRROR_TIME_BUDGET_MIN, default 25, at most 80) and a
file cap (TMDB_MIRROR_MAX_FILES, default 20,000, also the call's p_limit) end
a run with its SUMMARY; the next run's answer holds what this one left.

FAILS FAST if the server has no function or ledger yet (PGRST202, 42883,
42P01, PGRST205): one line naming the migration of what is missing —
tmdb_mirror_pending for the call, tmdb_image_mirror for the ledger — exit 1. A
missing function is met before any upload; a ledger table missing only at a
write stops after the uploads before it, which the next run uploads again. Any
other failure of the call or of the ledger write (after the house's retry of
the transient ones) stops the run with what landed: its line (the error's kind
and code), the SUMMARY, exit 1. So do ERRORS_IN_A_ROW_MAX failed files in a
row: the CDN or Storage is down.

The SUMMARY: pending (every path the server holds, also beyond p_limit),
copied, missing, errors, skipped_size, the copies per size, bytes_uploaded,
avg_kb, files_per_s, budget_hit and left (what this run did not attempt: the
paths beyond p_limit and the files the budget or the cap left). budget_hit is
1 whenever left is above 0, unless the breaker or a failed call ended the run.

It never writes media or media_credits (it reads them through the server's
function), and never deletes a file or a ledger row.

Logs: an error line of this module names the size and the error's kind or
HTTP status — never a file, a title, a person or a URL — at most
ERROR_LINES_MAX of them a run; there is no line per success. A failed upload
also prints the house upload_image's own line (the storage path, which names
the TMDb file, and the storage error), which this module does not cap; the
breaker above bounds them.

Run via:
    python -m bot.tmdb_mirror
"""

import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import NamedTuple

import requests

from .migrate_images import poster_basename
from .posters_hd import FETCH_MISSING, FETCH_OK, ONE_YEAR_CACHE_SECONDS, fetch_image
# The house's one definition of a transient RPC failure (B3.1, B5.1).
from .supabase_client import SupabaseClient, _TRANSIENT_RPC_CODES, _TRANSIENT_RPC_ERRORS

BUCKET = "media-images"
PREFIX = "tmdb"
CDN_BASE = "https://image.tmdb.org/t/p/"
BACKDROP_SIZE, LOGO_SIZE, PROFILE_SIZE = "w1280", "w500", "w185"
SIZES = (BACKDROP_SIZE, LOGO_SIZE, PROFILE_SIZE)
CONTENT_TYPES = frozenset({"image/jpeg", "image/png", "image/svg+xml", "image/webp"})
LEDGER_CHUNK = 500             # rows a ledger write holds: every 500 files at most, and once at the end
# Files handed to the pool between two budget checks, per worker. The last
# chunk in flight when the budget runs out is the overshoot: at worst every
# file a fetch timeout (posters_hd.FETCH_TIMEOUT_SECONDS, 30) and an upload
# timeout (storage3's default, UPLOAD_TIMEOUT_SECONDS) — 4 × 50 s ≈ 3.3 min,
# so 80 + 3.3 + ≈ 3 of setup stays inside the job's 90.
CHUNK_PER_WORKER = 4
UPLOAD_TIMEOUT_SECONDS = 20
ERROR_LINES_MAX = 20
# This many failed files in a row (every outcome but a copy or a 404) means
# the CDN or Storage is down: the run stops with what landed, red, instead of
# spending its budget — and a line from the house upload_image per failed
# upload, which no cap of this module reaches — on files that cannot land.
ERRORS_IN_A_ROW_MAX = 50
DEFAULT_TMDB_MIRROR_WORKERS = 6
MAX_TMDB_MIRROR_WORKERS = 16
DEFAULT_TMDB_MIRROR_TIME_BUDGET_MIN = 25
MAX_TMDB_MIRROR_TIME_BUDGET_MIN = 80   # inside the job's 90 minutes
DEFAULT_TMDB_MIRROR_MAX_FILES = 20000
PENDING_RPC = "tmdb_mirror_pending"
PENDING_MIGRATION = "tmdb_mirror_pending"   # the call's migration (B5.27)
MIRROR_MIGRATION = "tmdb_image_mirror"      # the ledger's
LEDGER_TABLE = "tmdb_image_mirror"
_RPC_ATTEMPTS, _RPC_RETRY_DELAYS = 3, (2, 4)   # the house's transient retry (supabase_client)
_MISSING_CODES = {"PGRST202", "42883", "42P01", "PGRST205"}

COPIED, MISSING, ERROR = "copied", "missing", "error"


class FileCopy(NamedTuple):
    """What became of one file: COPIED (with its bytes), MISSING, or ERROR
    (with a short reason: the kind or the status, never the URL)."""
    outcome: str
    size: str
    file: str
    nbytes: int = 0
    reason: str | None = None


class _Stop(Exception):
    """A failure that ends the run: `missing` when the migration is not applied."""

    def __init__(self, what: str, exc: BaseException, missing: bool):
        super().__init__(what)
        self.what, self.exc, self.missing = what, exc, missing


def load_env() -> dict[str, str]:
    required = ["SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[TMDB_MIRROR] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def file_of(value: str | None) -> str:
    """The TMDb file a bare path (/abc.jpg) or a URL names; '' for nothing."""
    return poster_basename((value or "").split("?", 1)[0])


def logo_file(url: str | None) -> tuple[str | None, str]:
    """(size, file) of a TMDb image URL (…/t/p/{size}/{file}); (None, file)
    when it carries no size segment."""
    path = (url or "").split("?", 1)[0]
    parts = path.rsplit("/", 2)
    if "/t/p/" in path and len(parts) == 3:
        return parts[1], parts[2]
    return None, file_of(path)


def storable(file: str) -> bool:
    """What the ledger accepts as a file: 5–120 characters, no '/' or '?'."""
    return 5 <= len(file) <= 120 and "/" not in file and "?" not in file


def pending_files(rows) -> tuple[int, int, list[tuple[str, str]], int, list[str]]:
    """tmdb_mirror_pending's answer as work: how many paths the server holds
    (also beyond p_limit) and how many it sent; the (size, file) to fetch, in
    SIZES' order, each once; how many logos are at another size than w500
    (never fetched); the size of each name the ledger cannot hold (never
    fetched)."""
    by_size = {row.get("size"): row for row in rows or [] if isinstance(row, dict)}
    pending = sent = skipped = 0
    todo: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    unstorable: list[str] = []
    for size in SIZES:
        row = by_size.get(size) or {}
        paths = row.get("paths") or []
        pending += int(row.get("total") or 0)
        sent += len(paths)
        for path in paths:
            if not path:
                continue   # today's rule: an empty value names no file, and is not counted
            if size == LOGO_SIZE:
                at, file = logo_file(path)
                if at != LOGO_SIZE:
                    skipped += 1
                    continue
            else:
                file = file_of(path)
            if not file or (size, file) in seen:
                continue
            seen.add((size, file))
            if storable(file):
                todo.append((size, file))
            else:
                unstorable.append(size)
    return pending, sent, todo, skipped, unstorable


def _call(what: str, fn, sleep):
    """One server call, with the house's retry of transient failures (three
    attempts, 2 s then 4 s apart). A missing RPC or table is a _Stop marked
    missing; anything else that persists is a _Stop."""
    for attempt in range(1, _RPC_ATTEMPTS + 1):
        try:
            return fn()
        except Exception as exc:
            code = str(getattr(exc, "code", None))
            if code in _MISSING_CODES:
                raise _Stop(what, exc, missing=True) from None
            transient = isinstance(exc, _TRANSIENT_RPC_ERRORS) or code in _TRANSIENT_RPC_CODES
            if not transient or attempt >= _RPC_ATTEMPTS:
                raise _Stop(what, exc, missing=False) from None
            delay = _RPC_RETRY_DELAYS[attempt - 1]
            print(f"[TMDB_MIRROR] {what} failed ({type(exc).__name__}, attempt {attempt} of {_RPC_ATTEMPTS}) — "
                  f"retrying in {delay} s", flush=True)
            sleep(delay)


def _content_type(raw: str | None) -> str:
    return (raw or "").split(";", 1)[0].strip().lower()


def copy_file(uploader, size: str, file: str, fetch) -> FileCopy:
    """One file: fetched once from TMDb's CDN and, when it is an image this
    mirror keeps, uploaded as served with a one-year cache."""
    got = fetch_image(f"{CDN_BASE}{size}/{file}", fetch)
    if got.outcome == FETCH_MISSING:
        return FileCopy(MISSING, size, file)
    if got.outcome != FETCH_OK:
        return FileCopy(ERROR, size, file, reason=f"fetch failed ({got.reason})")
    ctype = _content_type(got.content_type)
    if ctype not in CONTENT_TYPES:
        return FileCopy(ERROR, size, file, reason=f"content type {ctype or 'none'} is not an image this mirror keeps")
    url = uploader().upload_image(BUCKET, f"{PREFIX}/{size}/{file}", got.content, ctype,
                                  cache_seconds=ONE_YEAR_CACHE_SECONDS)
    if not url:
        return FileCopy(ERROR, size, file, reason="upload failed")
    return FileCopy(COPIED, size, file, nbytes=len(got.content))


def write_ledger(db, results: list[FileCopy], sleep) -> int:
    """The ledger rows of these copies and 404s, upserted on (size, file)
    in chunks of LEDGER_CHUNK. Errors are not recorded."""
    rows = [{"size": r.size, "file": r.file, "status": "ok" if r.outcome == COPIED else "missing",
             "bytes": r.nbytes if r.outcome == COPIED else None}
            for r in results if r.outcome in (COPIED, MISSING)]
    for i in range(0, len(rows), LEDGER_CHUNK):
        chunk = rows[i:i + LEDGER_CHUNK]
        _call(LEDGER_TABLE, lambda: db.client.table(LEDGER_TABLE).upsert(chunk, on_conflict="size,file").execute(),
              sleep)
    return len(rows)


def run(db, *, make_uploader, fetch=requests.get, clock, workers: int = DEFAULT_TMDB_MIRROR_WORKERS,
        budget_min: int = DEFAULT_TMDB_MIRROR_TIME_BUDGET_MIN, max_files: int = DEFAULT_TMDB_MIRROR_MAX_FILES,
        sleep=time.sleep) -> dict:
    """One run: ONE call to tmdb_mirror_pending for what is new (at most
    *max_files* paths a size), then those files copied until the time budget
    on *clock* (aware UTC) or *max_files* attempted. *make_uploader* builds the
    Supabase client a worker thread uploads with (one per thread)."""
    stats = {"pending": 0, COPIED: 0, MISSING: 0, "errors": 0, "skipped_size": 0, BACKDROP_SIZE: 0,
             LOGO_SIZE: 0, PROFILE_SIZE: 0, "bytes_uploaded": 0, "budget_hit": 0, "left": 0, "failed": None}
    started = clock()
    deadline = started.timestamp() + budget_min * 60
    attempted, printed, in_a_row = 0, 0, 0
    unsent, todo, unwritten = 0, [], []
    local = threading.local()

    def uploader():
        client = getattr(local, "client", None)
        if client is None:
            client = local.client = make_uploader()
        return client

    def out_of_budget() -> bool:
        return clock().timestamp() >= deadline or attempted >= max_files

    def error(reason: str, size: str) -> None:
        nonlocal printed
        stats["errors"] += 1
        printed += 1
        if printed <= ERROR_LINES_MAX:
            print(f"[TMDB_MIRROR] ERROR size={size}: {reason}", flush=True)
        elif printed == ERROR_LINES_MAX + 1:
            print("[TMDB_MIRROR] … more errors not printed (the SUMMARY counts them)", flush=True)

    print(f"[TMDB_MIRROR] Mirroring TMDb images ({BACKDROP_SIZE} backdrops, {LOGO_SIZE} logos, {PROFILE_SIZE} photos) "
          f"with {workers} worker(s), for at most {budget_min} min or {max_files} file(s)...", flush=True)
    try:
        rows = _call(PENDING_RPC, lambda: db.client.rpc(
            PENDING_RPC, {"p_limit": max_files}).execute().data or [], sleep)
        pending, sent, todo, skipped, unstorable = pending_files(rows)
        stats["pending"], stats["skipped_size"] = pending, skipped
        unsent = max(0, pending - sent)
        for size in unstorable:
            error("a file name the ledger cannot hold", size)
        if todo:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                step = max(1, workers * CHUNK_PER_WORKER)
                for i in range(0, len(todo), step):
                    if out_of_budget():
                        break
                    chunk = todo[i:i + min(step, max_files - attempted)]
                    attempted += len(chunk)
                    for r in list(pool.map(lambda sf: copy_file(uploader, sf[0], sf[1], fetch), chunk)):
                        in_a_row = in_a_row + 1 if r.outcome == ERROR else 0
                        if r.outcome == COPIED:
                            stats[COPIED] += 1
                            stats[r.size] += 1
                            stats["bytes_uploaded"] += r.nbytes
                            unwritten.append(r)
                        elif r.outcome == MISSING:
                            stats[MISSING] += 1
                            unwritten.append(r)
                        else:
                            error(r.reason, r.size)
                    while len(unwritten) >= LEDGER_CHUNK:
                        write_ledger(db, unwritten[:LEDGER_CHUNK], sleep)
                        del unwritten[:LEDGER_CHUNK]
                        print(f"[TMDB_MIRROR] progress: {attempted} of {len(todo)} file(s) attempted — "
                              f"copied {stats[COPIED]}, missing {stats[MISSING]}, errors {stats['errors']}", flush=True)
                    if in_a_row >= ERRORS_IN_A_ROW_MAX:
                        stats["failed"] = "files"   # the CDN or Storage is down: every file costs a timeout, and a line
                        print(f"[TMDB_MIRROR] ERROR: {ERRORS_IN_A_ROW_MAX} files in a row failed — the CDN or Storage "
                              "is down; stopping with what landed (the next run asks again)", flush=True)
                        break
        write_ledger(db, unwritten, sleep)   # the end, whatever ended the run: the budget, the cap, the breaker
        unwritten = []
    except _Stop as stop:
        if stop.missing:
            migration = PENDING_MIGRATION if stop.what == PENDING_RPC else MIRROR_MIGRATION
            print(f"[TMDB_MIRROR] ERROR: the server has no public.{stop.what} (or what it reads) — apply migration "
                  f"{migration} before this code runs.", flush=True)
            sys.exit(1)
        stats["failed"] = stop.what
        code = getattr(stop.exc, "code", None)
        kind = f"{type(stop.exc).__name__} {code}" if code else type(stop.exc).__name__
        print(f"[TMDB_MIRROR] ERROR: {stop.what} failed ({kind}); stopping with what landed", flush=True)
    stats["left"] = unsent + len(todo) - attempted
    if stats["left"] > 0 and not stats["failed"]:
        stats["budget_hit"] = 1
        print(f"[TMDB_MIRROR] budget reached ({budget_min} min or {max_files} file(s)) — stopping; "
              "the next run continues where the ledger says", flush=True)

    elapsed = (clock() - started).total_seconds()
    copied = stats[COPIED]
    avg_kb = f"{stats['bytes_uploaded'] / copied / 1024:.1f}" if copied else "-"
    per_s = f"{copied / elapsed:.1f}" if copied and elapsed > 0 else "-"
    print(
        f"[TMDB_MIRROR] SUMMARY pending={stats['pending']} copied={copied} missing={stats[MISSING]} "
        f"errors={stats['errors']} skipped_size={stats['skipped_size']} {BACKDROP_SIZE}={stats[BACKDROP_SIZE]} "
        f"{LOGO_SIZE}={stats[LOGO_SIZE]} {PROFILE_SIZE}={stats[PROFILE_SIZE]} bytes_uploaded={stats['bytes_uploaded']} "
        f"avg_kb={avg_kb} files_per_s={per_s} budget_hit={stats['budget_hit']} left={stats['left']}",
        flush=True,
    )
    return stats


def _knob(name: str, default: int, low: int, high: int | None) -> int:
    """An integer from the environment, refused (exit 1) outside [low, high]."""
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        value = None
    if value is None or value < low or (high is not None and value > high):
        bound = f"between {low} and {high}" if high is not None else f"at least {low}"
        print(f"[TMDB_MIRROR] ERROR: {name} must be {bound} (got {raw!r}).")
        sys.exit(1)
    return value


def main(clock=None, fetch=None) -> None:
    """*clock* returns the current instant (aware UTC) and *fetch* stands in
    for requests.get; both injected by tests, the real ones otherwise."""
    print("[TMDB_MIRROR] Starting the TMDb image mirror...")
    config = load_env()
    workers = _knob("TMDB_MIRROR_WORKERS", DEFAULT_TMDB_MIRROR_WORKERS, 1, MAX_TMDB_MIRROR_WORKERS)
    budget_min = _knob("TMDB_MIRROR_TIME_BUDGET_MIN", DEFAULT_TMDB_MIRROR_TIME_BUDGET_MIN, 1,
                       MAX_TMDB_MIRROR_TIME_BUDGET_MIN)
    max_files = _knob("TMDB_MIRROR_MAX_FILES", DEFAULT_TMDB_MIRROR_MAX_FILES, 1, None)
    clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))

    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    stats = run(db, make_uploader=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]),
                fetch=fetch if fetch is not None else requests.get, clock=clock, workers=workers,
                budget_min=budget_min, max_files=max_files)
    if stats.get("failed"):
        sys.exit(1)  # said above, after the SUMMARY: the run is red


if __name__ == "__main__":
    main()
