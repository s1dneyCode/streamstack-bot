"""
The titles' logos, trailers and photos (RUN B5.25 · 1): every title is asked
again around its release, so its logo, photos and trailer arrive; and its
trailers come in its own language when TMDB has no trailer in English. Since
B5.31 a new season brings its own trailer too (THE NEW SEASONS below).

WHY. The enrichment asks TMDB once per title, the day the queue serves it,
and never again. A title enters the catalogue weeks or months before it
opens, when TMDB often has no logo, no trailer and one or two photos; those
arrive around the release, and nothing went back for them. And a title
spoken in Spanish, Japanese or Korean often has its official trailer only in
that language, which the old rule (official YouTube trailers and teasers,
asked in the call's default language, English) never asked for.

WHO. The ids of public.media_catalogue (the service role reads it), read in
keyset pages by id and sorted here by popularity, highest first (a missing
popularity last, then by id). Then, 100 at a time, their media rows
(enriched_at not null, since the enrichment brings a new title's first set,
and tmdb_missing_at null) and the youtube_keys they hold. One implementation,
two callers:
  - the enrichment (bot/enrich_new_titles.py), after its titles and before
    its SUMMARY's count and the refresh: only the RECENT titles (released in
    the last RECENT_DAYS days, or still to come; 1,013 on 28/12), each asked
    every run, within NIGHTLY_BUDGET_MIN;
  - by hand (Backfills → title-media, `python -m bot.title_media`): the whole
    catalogue (48,521 on 28/12) within BY_HAND_BUDGET_MIN. A title that is not
    recent is asked only when it lacks its trailer, its logo or its photos; a
    complete one costs no request.
WORKERS threads share ONE TmdbClient, so its one limiter paces them all; each
thread writes through its own SupabaseClient (make_db), as tmdb_mirror's pool
does. The reads and the counts stay on the main thread, which reads the
results in the walk's order.

WHAT, per title, from ONE request: /{type}/{id} with
append_to_response=videos,images and include_video_language "en", or
"en,{original_language}" when the title is not in English. No language
parameter: TMDB then answers the images of every language. A 404 is quiet and
counted in missing.
  - The logo, only when the title has none: TmdbClient.choose_title_logo over
    the answer's images; its URL and its luminance in one update.
  - The trailers, for a recent title or one with none: get_videos with the
    title's language (official YouTube videos, the first of these that holds
    something: the English Trailers, the Trailers in the title's own
    language, the English Teasers, the Teasers in its own language; the
    newest three teasers at most), only the keys we do not hold, through
    upsert_trailers. A Teaser lands only in a title that holds no video at
    all (B5.30): TMDB lists a big release's TV spots as official Teasers, and
    a title asked every day would gain them every day (on 29/12 one walk
    added 1,288 to 420 titles that had a trailer). A new Trailer lands
    always. Nothing is deleted.
  - The photos, when the title has none: migrate_carousel with the answer's
    images (no second request).
  - The photos of a recent title with fewer than PHOTOS_MAX, when TMDB offers
    more than we hold: the whole new set, under NEW numbers.
  - backdrop_path (TMDB's relative path, as backfill_backdrops writes it), only
    for a recent title that has none.
No mark, no column, no cursor: the next run asks again.

THE NEW SEASONS (B5.31). TMDB keeps the trailers of a season from 2 on under
the season, not under the show, and the walk above asks only the show: on
30/12, of 955 seasons from 2 on, aired since June 2025, of the catalogue's
shows with popularity 5 or more, 26 had a video of that season, and Only
Murders in the Building opened on its 2021 trailer. So the enrichment, right
after fill_titles, runs a second walk, fill_season_trailers:
  - Who: media_seasons numbered above 1 with air_date from RECENT_DAYS days
    ago on, those to come included (air_date is text, so the comparison is
    on the ISO text; a season without a date is out), in keyset pages by id;
    only the shows of public.media_catalogue (read CHUNK ids at a time), the
    most popular first; then read_chunk as above (enriched, not gone from
    TMDB, the keys each holds), rows of type tv only. All of it is read
    before the first request: a failed read is one line and one error, and
    no season is asked.
  - What: one request per season, the newest season first,
    /tv/{id}/season/{n}/videos with include_video_language "en", or
    "en,{original_language}". A 404 is quiet and counted in missing; an
    answer whose results is not a list is an error, nothing written.
  - What lands: the rule above, one helper for both walks (new_trailers):
    get_videos with the show's language, only the keys the show does not
    hold, a Teaser only when it holds no video at all, counting what a newer
    season has just brought. Stored under the show (upsert_trailers);
    nothing is deleted.
  - A season that fails is that show's error, and its other seasons are
    still asked.
  - Limits: SEASONS_BUDGET_MIN, the same WORKERS, the same pool loop (_walk:
    one loop, two callers), MAX_FAILURES_IN_A_ROW failed shows in a row,
    TMDB's 401. Season 1 is not asked (its trailers come with the show), nor
    a season older than RECENT_DAYS, nor anything by hand.
  - Its line: one per show written or failed (the seasons, what landed or
    why not), then `[ENRICH] SEASON_TRAILERS shows= asked= trailers=
    missing= errors= left=`, right after TITLE_MEDIA (asked counts the
    requests, trailers the shows that got one, missing the seasons TMDB
    answered 404, errors the shows that failed, left the shows not reached).
    In the enrichment it keeps the title walk's guarantees (THE TRAPS).

THE TRAPS.
  - A photo's address is carousels/{tmdb_id}/{n}.jpg, and a group's banner may
    keep it. A larger set starts at the highest number the row holds plus one
    (never below the number of photos it holds), so no stored file is written
    over, and the old files stay.
  - A set never shrinks: migrate_carousel writes the row only when more photos
    landed than it holds. For a title with none, photos offered and none
    landed is that title's error.
  - An answer without videos.results or images.backdrops is that title's
    error, and nothing of it is written.
  - In the enrichment a failure never ends the run, never touches enriched_at
    and never goes into the SUMMARY's errors=. TMDB's 401 still ends it
    (SystemExit is not an Exception), also from a worker: the future hands it
    back to the main thread.

LIMITS. The time budget is checked before each title; the titles already in
flight finish and are counted (one per worker at most). MAX_FAILURES_IN_A_ROW
failed titles in a row (a failed request, a failed write, a failed read of
the titles) stop the walk; a 404 is no failure, and a complete title leaves
the count as it was. Both say how many titles are left.

LINES. One per title written or failed (the title, what landed, the trailers'
language, or why it failed), every exception through redact_query (a TMDB
error quotes the api_key). Then the caller prints
`<prefix> TITLE_MEDIA titles= asked= trailers= original_language= logos=
photos= wide= only_unofficial= missing= errors= left=` ([ENRICH] on its own
line after COUNTRIES; [TITLE_MEDIA] by hand). trailers counts the titles that
got a trailer, original_language those whose trailers came in their own
language, only_unofficial those left without a trailer where TMDB has only
unofficial ones. By hand it exits 1 only when the walk stopped itself on
failures or could not read the catalogue.

Run via:
    python -m bot.title_media
"""

import os
import re
import sys
import threading
import time
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, timedelta

import requests

from .logo_luminance import luminance_for_logo
from .migrate_images import migrate_carousel
from .supabase_client import SupabaseClient
from .tmdb import TmdbClient
from .utils import redact_query

PREFIX = "[TITLE_MEDIA]"
NIGHTLY_BUDGET_MIN = 20        # the enrichment's walk of the recent titles
BY_HAND_BUDGET_MIN = 170       # the Backfills job, inside its 180
MAX_FAILURES_IN_A_ROW = 25
CHUNK = 100                    # titles whose rows and trailers one read brings
RECENT_DAYS = 90               # released at most this many days ago, or still to come
WORKERS = 8
PHOTOS_MAX = 8                 # migrate_carousel's own cap
CATALOGUE_COLUMNS = "id, popularity, release_date"
MEDIA_COLUMNS = ("id, tmdb_id, title, media_type, original_language, release_date, title_logo_url, "
                 "carousel_images, backdrop_path, enriched_at")
STAT_KEYS = ("titles", "asked", "trailers", "original_language", "logos", "photos", "wide", "only_unofficial",
             "missing", "errors", "left")
SEASONS_BUDGET_MIN = 10        # the enrichment's walk of the new seasons (B5.31)
SEASON_COLUMNS = "id, media_id, season_number, air_date"
SEASON_KEYS = ("shows", "asked", "trailers", "missing", "errors", "left")
COUNTED = ("logos", "trailers", "original_language", "photos", "wide", "only_unofficial")


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"{PREFIX} ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def empty_stats() -> dict:
    stats = dict.fromkeys(STAT_KEYS, 0)
    stats["stopped"] = False       # the walk stopped itself on failures, or could not read the catalogue
    return stats


def title_media_line(prefix: str, stats: dict) -> str:
    """The walk's line: `<prefix> TITLE_MEDIA titles=N … left=N`."""
    return f"{prefix} TITLE_MEDIA " + " ".join(f"{key}={stats[key]}" for key in STAT_KEYS)


def empty_season_stats() -> dict:
    stats = dict.fromkeys(SEASON_KEYS, 0)
    stats["stopped"] = False
    return stats


def season_trailers_line(prefix: str, stats: dict) -> str:
    """The seasons' line: `<prefix> SEASON_TRAILERS shows=N … left=N`."""
    return f"{prefix} SEASON_TRAILERS " + " ".join(f"{key}={stats[key]}" for key in SEASON_KEYS)


def _said(exc: BaseException) -> str:
    return redact_query(str(exc)) or type(exc).__name__


def _day(value) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _is_recent(row: dict, today: date) -> bool:
    released = _day(row.get("release_date"))
    return released is not None and released >= today - timedelta(days=RECENT_DAYS)


def _video_language(language: str) -> str:
    return "en" if language == "en" else f"en,{language}"


def _next_number(stored: list, tmdb_id) -> int:
    """The first photo number of a larger set: above every number the row
    holds, and never below the number of photos it holds."""
    pattern = re.compile(rf"/carousels/{re.escape(str(tmdb_id))}/(\d+)\.jpg")
    numbers = [int(m.group(1)) for url in stored if (m := pattern.search(str(url or "")))]
    return max(max(numbers, default=-1) + 1, len(stored))


def _only_unofficial(videos: list) -> bool:
    """TMDB lists YouTube trailers or teasers for the title, and none is official."""
    trailers = [v for v in videos if isinstance(v, dict) and v.get("site") == "YouTube"
                and v.get("type") in ("Trailer", "Teaser")]
    return bool(trailers) and not any(v.get("official") for v in trailers)


def catalogue_order(db: SupabaseClient, since: str | None) -> list:
    """The ids of public.media_catalogue (released on or after *since* when it
    is given), the most popular first, a missing popularity last, then by id.
    Read in keyset pages by id (the view's unique index); a failed page raises."""
    narrow = (lambda query: query.gte("release_date", since)) if since else (lambda query: query)
    rows = db._pages_by_id("media_catalogue", CATALOGUE_COLUMNS, narrow)
    return [r["id"] for r in _most_popular_first(rows)]


def _most_popular_first(rows: list) -> list:
    """The rows by popularity, highest first, a missing popularity last, then by id."""
    return sorted(rows, key=lambda r: (r.get("popularity") is None, -float(r.get("popularity") or 0.0),
                                       str(r["id"])))


def read_chunk(db: SupabaseClient, ids: list) -> tuple[dict, dict]:
    """The media rows of *ids* that the walk serves (enriched, not gone from
    TMDB), by id, and the youtube_keys each holds. A failed read raises."""
    rows = (db.client.table("media").select(MEDIA_COLUMNS).in_("id", list(ids))
            .is_("tmdb_missing_at", "null").execute().data or [])
    by_id = {row["id"]: row for row in rows if row.get("enriched_at")}
    keys: dict = {}
    if by_id:
        trailers = db._pages_by_id("media_trailers", "id, media_id, youtube_key",
                                   lambda query: query.in_("media_id", list(by_id)))
        for trailer in trailers:
            keys.setdefault(trailer["media_id"], set()).add(trailer["youtube_key"])
    return by_id, keys


def new_trailers(chosen: list, keys: set) -> list:
    """B5.30's rule, one for both walks: of the videos get_videos chose,
    those whose key the title does not hold, each once; a Teaser only when
    the title holds no video at all (*keys* empty). A new Trailer always."""
    new, seen = [], set(keys)
    for video in chosen:
        key = video.get("key")
        if keys and video.get("type") == "Teaser":
            continue                    # a teaser lands only in a title that holds no video at all
        if key and key not in seen:
            seen.add(key)
            new.append(video)
    return new


def _failed(result: dict, prefix: str, name: str, error: str) -> dict:
    result.update(error=error, line=f"{prefix} {name}: error — {error}")
    return result


def fill_title(db: SupabaseClient, tmdb: TmdbClient, row: dict, keys: set, recent: bool,
               prefix: str = PREFIX) -> dict:
    """One title: its one request and what it lacks. Returns its result for
    the main thread (kind, the counts, its error, its line). Never raises but
    for TMDB's 401 (SystemExit)."""
    tmdb_id, media_type = row["tmdb_id"], row["media_type"]
    title = row.get("title") or ""
    name = f"«{title}» {media_type}/{tmdb_id}"
    language = str(row.get("original_language") or "").strip() or "en"
    result = dict.fromkeys(COUNTED, 0)
    result.update(kind="asked", error=None, line=None)
    try:
        answer = tmdb._get(f"/{media_type}/{tmdb_id}",
                           params={"append_to_response": "videos,images",
                                   "include_video_language": _video_language(language)},
                           quiet_statuses=frozenset({404}))
    except requests.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 404:
            result.update(kind="missing", line=f"{prefix} {name}: missing on TMDB (404).")
            return result
        return _failed(result, prefix, name, _said(exc))
    except Exception as exc:
        return _failed(result, prefix, name, _said(exc))

    answer = answer if isinstance(answer, dict) else {}
    videos_block, images = answer.get("videos"), answer.get("images")
    videos = videos_block.get("results") if isinstance(videos_block, dict) else None
    backdrops = images.get("backdrops") if isinstance(images, dict) else None
    if not isinstance(videos, list) or not isinstance(backdrops, list):
        return _failed(result, prefix, name,
                       "the answer carries no videos.results or no images.backdrops; nothing written")

    landed, errors = [], []

    if not row.get("title_logo_url"):
        try:
            url, luminance = tmdb.choose_title_logo(tmdb_id, media_type, data=images, measure=luminance_for_logo)
            if url:
                (db.client.table("media").update({"title_logo_url": url, "title_logo_luminance": luminance})
                 .eq("id", row["id"]).execute())
                result["logos"] = 1
                landed.append("logo")
        except Exception as exc:
            errors.append(f"logo: {_said(exc)}")

    if recent or not keys:
        try:
            chosen = tmdb.get_videos(tmdb_id, media_type, data=videos_block, original_language=language)
            new = new_trailers(chosen, keys)
            if new:
                db.upsert_trailers(media_id=row["id"], trailers=new)
                spoken = str(new[0].get("iso_639_1") or "?")
                result["trailers"] = 1
                result["original_language"] = int(spoken == language and language != "en")
                landed.append(f"{len(new)} trailer(s) {spoken}")
            elif not keys and _only_unofficial(videos):
                result["only_unofficial"] = 1
        except Exception as exc:
            errors.append(f"trailers: {_said(exc)}")

    stored = list(row.get("carousel_images") or [])
    if not stored:
        if backdrops:
            try:
                urls = migrate_carousel(db, tmdb, tmdb_id, title, media_type, data=images)
                if urls:
                    result["photos"] = 1
                    landed.append(f"{len(urls)} photo(s)")
                else:
                    errors.append(f"photos: {min(len(backdrops), PHOTOS_MAX)} offered, none landed")
            except Exception as exc:
                errors.append(f"photos: {_said(exc)}")
    elif recent and len(stored) < PHOTOS_MAX and len(backdrops) > len(stored):
        first = _next_number(stored, tmdb_id)
        try:
            urls = migrate_carousel(db, tmdb, tmdb_id, title, media_type, data=images,
                                    first_number=first, held=len(stored))
            if len(urls) > len(stored):
                result["photos"] = 1
                landed.append(f"{len(urls)} photo(s) from number {first} (held {len(stored)})")
        except Exception as exc:
            errors.append(f"photos: {_said(exc)}")

    if recent and not row.get("backdrop_path") and answer.get("backdrop_path"):
        try:
            (db.client.table("media").update({"backdrop_path": answer["backdrop_path"]})
             .eq("id", row["id"]).execute())
            result["wide"] = 1
            landed.append("wide image")
        except Exception as exc:
            errors.append(f"wide image: {_said(exc)}")

    if errors:
        result["error"] = "; ".join(errors)
    if landed or errors:
        line = f"{prefix} {name}: {', '.join(landed) if landed else 'nothing landed'}"
        result["line"] = line + (f"; error — {result['error']}" if errors else "")
    return result


def _count(stats: dict, result: dict):
    """Adds one title's result to the counts. Returns True for a failure,
    False for an answer, None when the count of failures in a row stays."""
    kind = result["kind"]
    if kind == "skip":
        return None
    stats["titles"] += 1
    if kind == "complete":
        return None
    if kind == "read_error":
        stats["errors"] += 1
        return True
    stats["asked"] += 1
    if kind == "missing":
        stats["missing"] += 1
        return False
    for key in COUNTED:
        stats[key] += result[key]
    if result["error"]:
        stats["errors"] += 1
        return True
    return False


def _walk(n: int, entry, count, stats: dict, *, started: float, budget_min: float, clock, workers: int,
          prefix: str, label: str, noun: str, thread_name: str) -> None:
    """The pool's loop, one for both walks. entry(pool, i) gives item i, in
    order: a Future it submitted to the pool, or a result already known; at
    most *workers* in flight and CHUNK in the window, the budget checked
    before each item. The main thread reads the results in that order,
    prints each one's line and counts it (count returns True for a failure,
    False for an answer, None when the count of failures in a row stays).
    MAX_FAILURES_IN_A_ROW failures in a row, or the budget, stop it, and
    stats' left says how many items are left. TMDB's 401 from a worker comes
    back here as SystemExit, and passes."""
    in_a_row, next_i, in_flight, budget_hit = 0, 0, 0, False
    window: deque = deque()
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix=thread_name) as pool:
        while True:
            while not budget_hit and next_i < n and in_flight < workers and len(window) < CHUNK:
                if clock() - started >= budget_min * 60:
                    budget_hit = True
                    break
                item = entry(pool, next_i)
                if isinstance(item, Future):
                    in_flight += 1
                window.append((next_i, item))
                next_i += 1
            if not window:
                break
            i, item = window.popleft()
            if isinstance(item, Future):
                in_flight -= 1
                result = item.result()       # TMDB's 401 from a worker comes back here as SystemExit
            else:
                result = item
            if result.get("line"):
                print(result["line"])
            failed = count(stats, result)
            if failed is True:
                in_a_row += 1
            elif failed is False:
                in_a_row = 0
            if in_a_row >= MAX_FAILURES_IN_A_ROW:
                stats["left"] = n - i - 1
                stats["stopped"] = True
                print(f"{prefix} {label}: {MAX_FAILURES_IN_A_ROW} failures in a row; stopping with "
                      f"{stats['left']} {noun} left.")
                break
    if budget_hit and not stats["stopped"]:
        stats["left"] = n - next_i
        print(f"{prefix} {label}: time budget of {budget_min} min reached; {stats['left']} {noun} left.")


def fill_titles(db: SupabaseClient, tmdb: TmdbClient, today: date, *, recent_only: bool, budget_min: float,
                clock, make_db, workers: int = WORKERS, prefix: str = PREFIX) -> dict:
    """The whole walk; returns its counts (STAT_KEYS, and `stopped`). Never
    raises but for TMDB's 401 (SystemExit): a failed read of the catalogue is
    one line and one error, and no title is asked."""
    stats = empty_stats()
    started = clock()
    since = (today - timedelta(days=RECENT_DAYS)).isoformat() if recent_only else None
    try:
        order = catalogue_order(db, since)
    except Exception as exc:
        stats["errors"] += 1
        stats["stopped"] = True
        print(f"{prefix} Title media: the catalogue could not be read — {_said(exc)}; no title asked.")
        return stats
    n = len(order)
    workers = max(1, int(workers))
    which = f"released since {since} or still to come" if recent_only else "in the catalogue"
    print(f"{prefix} Title media: {n} title(s) {which}, the most popular first; {workers} worker(s), "
          f"a budget of {budget_min} min.")

    local = threading.local()
    chunk: dict = {"number": None}

    def work(row, keys, recent):
        title_db = getattr(local, "db", None)
        if title_db is None:
            title_db = local.db = make_db()
        try:
            return fill_title(title_db, tmdb, row, keys, recent, prefix)
        except Exception as exc:     # a bug of ours is that title's error, never the walk's end
            result = dict.fromkeys(COUNTED, 0)
            result["kind"] = "asked"
            return _failed(result, prefix, f"«{row.get('title') or ''}» {row.get('media_type')}/"
                                           f"{row.get('tmdb_id')}", _said(exc))

    def entry(pool, i):
        number = i // CHUNK
        if chunk["number"] != number:
            try:
                rows, keys = read_chunk(db, order[number * CHUNK:(number + 1) * CHUNK])
                chunk.update(number=number, rows=rows, keys=keys, failed=None)
            except Exception as exc:
                chunk.update(number=number, rows=None, keys=None, failed=_said(exc))
        if chunk["failed"] is not None:
            line = None
            if i == number * CHUNK:
                line = (f"{prefix} Title media: the rows of titles {number * CHUNK + 1}-"
                        f"{min(n, (number + 1) * CHUNK)} could not be read — {chunk['failed']}; each is an error.")
            return {"kind": "read_error", "line": line}
        row = chunk["rows"].get(order[i])
        if row is None:
            return {"kind": "skip", "line": None}
        keys = chunk["keys"].get(row["id"], set())
        recent = _is_recent(row, today)
        if not recent and row.get("title_logo_url") and keys and row.get("carousel_images"):
            return {"kind": "complete", "line": None}
        return pool.submit(work, row, keys, recent)

    _walk(n, entry, _count, stats, started=started, budget_min=budget_min, clock=clock, workers=workers,
          prefix=prefix, label="Title media", noun="title(s)", thread_name="title-media")
    return stats


def recent_seasons(db: SupabaseClient, since: str) -> dict:
    """{media_id: its season numbers, the newest first} of the seasons from 2
    on aired on or after *since*: air_date is text, so the comparison is on
    the ISO text; a season to come is in, one without a date is not. Read in
    keyset pages by id; a failed page raises."""
    rows = db._pages_by_id("media_seasons", SEASON_COLUMNS,
                           lambda query: query.gt("season_number", 1).gte("air_date", since))
    numbers: dict = {}
    for row in rows:
        numbers.setdefault(row["media_id"], set()).add(int(row["season_number"]))
    return {media_id: sorted(found, reverse=True) for media_id, found in numbers.items()}


def shows_in_catalogue(db: SupabaseClient, ids) -> list:
    """Those of *ids* that public.media_catalogue holds, the most popular
    first (catalogue_order's order), read CHUNK ids at a time; a failed read
    raises."""
    ids, rows = sorted(ids), []
    for start in range(0, len(ids), CHUNK):
        part = ids[start:start + CHUNK]
        rows += db._pages_by_id("media_catalogue", CATALOGUE_COLUMNS,
                                lambda query, part=part: query.in_("id", part))
    return [r["id"] for r in _most_popular_first(rows)]


def fill_show_seasons(db: SupabaseClient, tmdb: TmdbClient, row: dict, numbers: list, keys: set,
                      prefix: str = PREFIX) -> dict:
    """One show: one request per season of *numbers* (the newest first) and
    the trailers each brings that the show lacks, stored under the show
    (B5.31). A season that fails is the show's error, and its other seasons
    are still asked. Returns its result for the main thread (asked, missing,
    trailers, its error, its line). Never raises but for TMDB's 401
    (SystemExit)."""
    tmdb_id = row["tmdb_id"]
    name = f"«{row.get('title') or ''}» tv/{tmdb_id}"
    language = str(row.get("original_language") or "").strip() or "en"
    held = set(keys)
    result = {"asked": 0, "missing": 0, "trailers": 0, "error": None, "line": None}
    notes, errors = [], []
    for number in numbers:
        result["asked"] += 1
        try:
            answer = tmdb._get(f"/tv/{tmdb_id}/season/{number}/videos",
                               params={"include_video_language": _video_language(language)},
                               quiet_statuses=frozenset({404}))
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                result["missing"] += 1
                notes.append(f"season {number} missing on TMDB (404)")
            else:
                errors.append(f"season {number}: {_said(exc)}")
            continue
        except Exception as exc:
            errors.append(f"season {number}: {_said(exc)}")
            continue
        if not isinstance(answer, dict) or not isinstance(answer.get("results"), list):
            errors.append(f"season {number}: the answer carries no results; nothing written")
            continue
        try:
            new = new_trailers(tmdb.get_videos(tmdb_id, "tv", data=answer, original_language=language), held)
            if new:
                db.upsert_trailers(media_id=row["id"], trailers=new)
                held.update(video["key"] for video in new)     # what a newer season brought counts
                result["trailers"] = 1
                notes.append(f"season {number}: {len(new)} trailer(s) {new[0].get('iso_639_1') or '?'}")
        except Exception as exc:
            errors.append(f"season {number}: {_said(exc)}")
    if errors:
        result["error"] = "; ".join(errors)
    if notes or errors:
        line = f"{prefix} {name}: {'; '.join(notes) if notes else 'nothing landed'}"
        result["line"] = line + (f"; error — {result['error']}" if errors else "")
    return result


def _count_show(stats: dict, result: dict) -> bool:
    """Adds one show's result to the counts. Returns True for a failure,
    False for an answer (a show whose seasons all answered 404 included)."""
    stats["shows"] += 1
    for key in ("asked", "missing", "trailers"):
        stats[key] += result[key]
    if result["error"]:
        stats["errors"] += 1
        return True
    return False


def fill_season_trailers(db: SupabaseClient, tmdb: TmdbClient, today: date, *, budget_min: float, clock, make_db,
                         workers: int = WORKERS, prefix: str = PREFIX) -> dict:
    """The new seasons' walk (B5.31); returns its counts (SEASON_KEYS, and
    `stopped`). Everything is read before the first request: a failed read
    is one line and one error, and no season is asked. Never raises but for
    TMDB's 401 (SystemExit)."""
    stats = empty_season_stats()
    started = clock()
    since = (today - timedelta(days=RECENT_DAYS)).isoformat()
    try:
        seasons = recent_seasons(db, since)
        order = shows_in_catalogue(db, list(seasons))
        shows = []
        for start in range(0, len(order), CHUNK):
            part = order[start:start + CHUNK]
            rows, keys = read_chunk(db, part)
            shows += [(rows[media_id], seasons[media_id], keys.get(media_id, set())) for media_id in part
                      if media_id in rows and rows[media_id].get("media_type") == "tv"]
    except Exception as exc:
        stats["errors"] += 1
        stats["stopped"] = True
        print(f"{prefix} Season trailers: the seasons, the catalogue or the shows could not be read — "
              f"{_said(exc)}; no season asked.")
        return stats
    n = len(shows)
    workers = max(1, int(workers))
    print(f"{prefix} Season trailers: {n} show(s) with a season from 2 on aired since {since} or still to come "
          f"({sum(len(numbers) for _, numbers, _ in shows)} season(s)), the most popular first; "
          f"{workers} worker(s), a budget of {budget_min} min.")

    local = threading.local()

    def work(row, numbers, keys):
        show_db = getattr(local, "db", None)
        if show_db is None:
            show_db = local.db = make_db()
        try:
            return fill_show_seasons(show_db, tmdb, row, numbers, keys, prefix)
        except Exception as exc:     # a bug of ours is that show's error, never the walk's end
            error = _said(exc)
            return {"asked": 0, "missing": 0, "trailers": 0, "error": error,
                    "line": f"{prefix} «{row.get('title') or ''}» tv/{row.get('tmdb_id')}: error — {error}"}

    _walk(n, lambda pool, i: pool.submit(work, *shows[i]), _count_show, stats, started=started,
          budget_min=budget_min, clock=clock, workers=workers, prefix=prefix, label="Season trailers",
          noun="show(s)", thread_name="season-trailers")
    return stats


def main(today: date | None = None, clock=None) -> None:
    config = load_env()
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])
    stats = fill_titles(db, tmdb, today or date.today(), recent_only=False, budget_min=BY_HAND_BUDGET_MIN,
                        clock=clock or time.monotonic,
                        make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]),
                        workers=WORKERS, prefix=PREFIX)
    print(title_media_line(PREFIX, stats))
    if stats["stopped"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
