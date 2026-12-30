"""
Enrichment bot: state-driven scan that populates all secondary fields for
any title that hasn't been enriched yet, regardless of when it was created.

Selection comes from the server: public.enrichment_queue(p_limit), migration
20261023170000 (fetch_queue below). Rows WHERE enriched_at IS NULL AND
tmdb_missing_at IS NULL that, since the catalogue's floor (15/12, migration
20261215041611), deserve the catalogue (media_deserves_catalogue) or that
somebody keeps (media_ids_in_use): 6,986 of the 43,749 such rows in the
floor's rehearsal.
The rest wait, not enriched, until one of the two is true. In the order of
what the app shows — in US theatres,
then inside a home-rail universe, then by popularity, then newest — capped at
--limit (or the ENRICH_LIMIT env var, default 500) titles per run. It used to
be a table select ordered newest created_at first, which never returned to the
rows a capped night left behind. That replaced the old created_at >= NOW() - Xh
time-window query — a title missed by one run (nightly ran long,
enrichment itself failed, etc.) is no longer orphaned forever; it just
stays NULL and stays in the queue, served in the order above. Bare rows from
bulk_import.py and sync_changes.py self-enrich the same way once the queue
serves them, no manual full-backfill needed.

A row's enriched_at is stamped only if every step below ran without
raising — an empty result (e.g. no trailer exists on TMDB) still counts as
a completed attempt. If any step raises, enriched_at is left NULL, the
failure is logged and counted, and the row is retried on a future run
(never retried within the same run — a poison row can't loop forever). The
one exception is a 404 on the base detail fetch (title removed from TMDB
entirely) — that sets tmdb_missing_at instead, so the row is never
retried again rather than looping forever on a title that can't succeed.

Every step except 6b, 6c and States is skipped when its target is already
populated, making the script idempotent — safe to re-run without wasting API
calls. 6b and 6c run on every pass and write what Step 0's payload holds (6b
makes one request of its own only when Step 0 failed; 6c none).

Steps per title (in order):
  0. Base detail    — existence check; a 404 here flags tmdb_missing_at and
                       skips the rest of the row (always runs). Its call appends
                       release_dates or content_ratings (B5.11) and, last,
                       translations (B5.12)
  1. Images         — upload poster + carousel (skipped if poster_url already set)
  2. Trailers       — fetch YouTube trailers from TMDB (skipped if media_trailers rows exist);
                       since B5.25 get_videos' language rule with Step 0's
                       original_language, since B5.30 the first that holds
                       something of: the English Trailers, the Trailers in the
                       title's own language, the English Teasers, the Teasers
                       in its own language (the newest three teasers at most);
                       a title not in English asks include_video_language
                       "en,{language}"
  3. Credits        — fetch cast, directors, writers, producers (skipped if media_credits rows exist)
  4. Seasons        — fetch seasons + episodes (TV only, skipped if media_seasons rows exist)
  5. Title logos    — fetch title logo URL + its luminance, one update (skipped if already set)
  6. Certifications — US certification (skipped if already set), read since
                       B5.11 from the payload Step 0 appended (no request of its own)
  6b. Regions       — the eight countries' release dates and certifications (B5.11),
                       from the same payload; ONE request for it when Step 0 failed.
                       Best-effort: a failure is one line and a count
                       (SUMMARY regional_errors), never the row's
  6c. Translations  — the Spanish title and synopsis (B5.12, public.media_translations),
                       from Step 0's answer; no request of its own, and nothing
                       when Step 0 failed. Best-effort: a failure is one line and
                       a count (SUMMARY translation_errors), never the row's; an
                       answer without the appended key counts
                       translation_payload_missing
  6d. Countries     — origin_country and production_countries (B5.15, two text[]
                       columns of public.media), top-level fields of Step 0's
                       answer; no request of its own, and nothing when Step 0
                       failed. Best-effort: a failure is one line and a count
                       (country_errors, on the COUNTRIES line after the
                       SUMMARY), never the row's
  7. Runtime       — fetch runtime minutes (movies only, skipped if already set)
  8. Genres         — fill genres array (skipped if already set)
  9. States         — update is_streamable_now (always runs, no API call): true when
                       the title has a streaming_availability row of any kind in
                       one of filters.DOOR_REGIONS, the countries the app shows
                       (B5.24; any country until then). Never writes
                       is_in_theatres since B3.1 — daily_verify.py owns it (this line used
                       to say "update is_in_theatres / is_streamable_now")

After the titles, since B5.25, comes the title media walk
(bot/title_media.py, fill_titles, the same walk Backfills → title-media runs
by hand over the whole catalogue): the catalogue's RECENT titles (released in
the last 90 days, or still to come), the most popular first, each asked again
every run with one request, so the logo, the photos, the trailer and the wide
image TMDB gets around a release reach them; a budget of 20 minutes. Its
failures never end the run, never touch enriched_at and never reach the
SUMMARY's errors=; TMDB's 401 still ends it. Its counts are the line
`[ENRICH] TITLE_MEDIA titles= asked= trailers= original_language= logos=
photos= wide= only_unofficial= missing= errors= left=`, on its own after the
COUNTRIES line.

Right after it, since B5.31, comes the new seasons' walk (title_media's
fill_season_trailers): TMDB keeps a season's trailers from season 2 on under
the season, so the seasons from 2 on aired in the last 90 days, or still to
come, of the catalogue's shows are asked, one request each
(/tv/{id}/season/{n}/videos), the most popular show first and its newest
season first, and the trailers they bring are stored under the show by the
same rule (a Teaser only in a show that holds no video at all); a budget of
10 minutes, in its own try, with the same guarantees. Its counts are the
line `[ENRICH] SEASON_TRAILERS shows= asked= trailers= missing= errors=
left=`, right after the TITLE_MEDIA line.

Then comes the SUMMARY. Its remaining_null is read by
count_remaining(): every row with enriched_at IS NULL AND tmdb_missing_at IS
NULL, those the queue does not serve since the floor included (36,763 in
that rehearsal), so an empty queue does not bring it to zero. It is the run's last
request to PostgREST, retried since
B5.13.1 on the queue's transient failures and with its waits (one helper,
_retry_transient, shared with fetch_queue; a count that still fails after
the third attempt ends the run red, with no SUMMARY and no refresh, as
before). Then, since B5.13, the nightly's own refresh_materialized_caches
(bot/main.py) runs once, also when the queue was empty, so the covers this
run gave reach the app's views without waiting for pg_cron's next tick. Its
lines keep their [BOT] prefix, its failure never fails the run, and it reads
DATABASE_URL, which both enrichment steps of nightly_enrichment.yml carry.

Run via:
    python -m bot.enrich_new_titles
    python -m bot.enrich_new_titles --limit=1000
"""

import os
import sys
import time
from datetime import date, datetime, timezone

import httpx  # supabase's own transport (installed with it): its errors are the dropped-connection class
import requests

from .tmdb import TmdbClient, has_translations, regional_append
from .filters import DOOR_REGIONS
from .supabase_client import (SupabaseClient, country_failure, regional_failure, translation_failure,
                              write_regional_info, write_title_countries, write_title_translations)
from .migrate_images import migrate_poster, migrate_carousel, download_image
from .logo_luminance import luminance_for_logo
from .image_cache_policy import cache_seconds_for
from .main import refresh_materialized_caches
from .title_media import (NIGHTLY_BUDGET_MIN, SEASONS_BUDGET_MIN, empty_season_stats, empty_stats,
                          fill_season_trailers, fill_titles, season_trailers_line, title_media_line)
from .utils import redact_query

POSTER_BASE = "https://image.tmdb.org/t/p/w500"
BUCKET      = "media-images"

DEFAULT_ENRICH_LIMIT = 500


def _full_image_url(path: str) -> str:
    """
    Build an absolute TMDB image URL from *path*.

    *path* is normally a relative TMDB path (e.g. "/abc123.jpg"), but some
    callers (e.g. media.poster_path, already normalized by tmdb.py's list
    endpoints) pass an already-absolute URL. Prepending POSTER_BASE in that
    case would produce a malformed double-prefixed URL, so this is a no-op
    when *path* is already absolute.
    """
    if not path:
        return ""
    if path.startswith("https://") or path.startswith("http://"):
        return path
    return f"{POSTER_BASE}{path}"


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[ENRICH] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


# The queue RPC's retry (B3.1): three attempts, 2 s then 4 s apart, on a
# transient failure only — see fetch_queue's docstring. '57014' since B5.5: a
# statement cancelled by PostgREST's 8 s statement_timeout, the server under
# load — transient in the related queue's retry since B5.1
# (supabase_client._TRANSIENT_RPC_CODES), and here now in the same shape.
_QUEUE_ATTEMPTS = 3
_QUEUE_RETRY_DELAYS = (2, 4)
_TRANSIENT_QUEUE_CODES = {"503", "520", "521", "522", "523", "524",
                          "PGRST000", "PGRST001", "PGRST002", "PGRST003", "57014"}
_TRANSIENT_QUEUE_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)


def _retry_transient(call, what: str, fail_fast=None):
    """call(), with the queue's retry (B3.1), shared since B5.13.1 with the SUMMARY's count read:
    up to _QUEUE_ATTEMPTS attempts, _QUEUE_RETRY_DELAYS apart, on a transient failure only
    (_TRANSIENT_QUEUE_ERRORS, or a code in _TRANSIENT_QUEUE_CODES), one log line per retry naming
    *what*; after the last attempt, or at once on any other failure, the error propagates.
    *fail_fast(code, message)*, when given, sees every failure first and may end the run
    (fetch_queue's missing function)."""
    for attempt in range(1, _QUEUE_ATTEMPTS + 1):
        try:
            return call()
        except Exception as exc:
            code = getattr(exc, "code", None)
            message = str(getattr(exc, "message", None) or exc)
            if fail_fast is not None:
                fail_fast(code, message)
            transient = isinstance(exc, _TRANSIENT_QUEUE_ERRORS) or str(code) in _TRANSIENT_QUEUE_CODES
            if not transient or attempt >= _QUEUE_ATTEMPTS:
                raise
            delay = _QUEUE_RETRY_DELAYS[attempt - 1]
            detail = f"{message[:200]} (code {code})" if code is not None else message[:200]
            print(
                f"[ENRICH] {what} failed (attempt {attempt} of {_QUEUE_ATTEMPTS}): "
                f"{type(exc).__name__}: {detail} — retrying in {delay} s"
            )
            time.sleep(delay)


def _fail_fast_without_the_queue(code, message: str) -> None:
    """fetch_queue's fail-fast: PGRST202 or "Could not find the function" means the server has no
    public.enrichment_queue; one line naming the migration, then exit 1."""
    if code == "PGRST202" or "Could not find the function" in message:
        print(
            "[ENRICH] ERROR: the server has no public.enrichment_queue — apply migration "
            "20261023170000_enrichment_queue_priority_b3.sql before this code runs."
        )
        sys.exit(1)


def fetch_queue(db, limit: int) -> list[dict]:
    """This run's titles, from the server, in the order of what the app shows.

    public.enrichment_queue(p_limit) — migration 20261023170000 — returns the
    same thirteen columns the old table select did, for rows with enriched_at
    IS NULL AND tmdb_missing_at IS NULL that, since the catalogue's floor
    (15/12, migration 20261215041611), deserve the catalogue
    (media_deserves_catalogue) or that somebody keeps (media_ids_in_use): in
    US theatres first, then inside a home-rail universe, then by popularity,
    then newest. A bare row that is neither is not served, and waits.
    PostgREST cannot order by membership in a materialized view, hence a
    function.

    FAILS FAST if the function is missing (PostgREST PGRST202, "Could not find
    the function"): one line naming the migration, exit 1 — the load_env()
    shape. No fallback to the table select: a silent fallback would hide a
    wrong deploy order behind a run that looks healthy.

    A TRANSIENT failure is retried here (B3.1): a 5xx from PostgREST or
    Cloudflare — 503 and 520–524, which postgrest reports as APIError.code
    when the body is not JSON, PostgREST's own PGRST000–PGRST003 for a
    connection or pool failure, and since B5.5 57014 (the statement timeout)
    — or a dropped or timed-out connection
    (httpx's TimeoutException, NetworkError, RemoteProtocolError). Three
    attempts in all, 2 s then 4 s apart, one log line per retry —
    "queue RPC failed (attempt N of 3): <class>: <message> (code C) —
    retrying in S s", the "(code C)" only when postgrest gives one, the
    message cut at 200 characters; after the third the error propagates. A retry is safe: enrichment_queue is STABLE
    and has no side effects. Anything else — a 4xx such as 42501 — propagates
    at once. (Until B3.1 this note said the RPC, a POST, is not retried by
    postgrest's client, which retries only GETs. That has not been checked
    against the client requirements.txt pins today, supabase 2.31.0; the
    retry lives here either way.)
    """
    return _retry_transient(
        lambda: db.client.rpc("enrichment_queue", {"p_limit": limit}).execute().data or [],
        "queue RPC",
        fail_fast=_fail_fast_without_the_queue,
    )


def count_remaining(db) -> int:
    """The SUMMARY's remaining_null: every title with enriched_at IS NULL AND tmdb_missing_at IS
    NULL, counted by the server, those the queue does not serve since the catalogue's floor
    (15/12, migration 20261215041611) included, so it is not the queue's length. The run's last
    request to PostgREST, read after every write and before the refresh. Retried (B5.13.1)
    through _retry_transient, on the queue's failures and with its waits; a count that still
    fails after the last attempt propagates, as it did before."""
    return _retry_transient(
        lambda: (
            db.client.table("media")
            .select("id", count="exact")
            .is_("enriched_at", "null")
            .is_("tmdb_missing_at", "null")
            .limit(1)
            .execute()
            .count or 0
        ),
        "remaining_null count",
    )


def enrich_title_logo(db, tmdb, row: dict, stats: dict) -> bool:
    """Step 5 for one row: choose the title logo and write it with its luminance.

    The logo is the chooser's (B4: choose_title_logo, the lightest at or above
    the app's line), its luminance measured once and handed back with it.
    Skipped when the row already has a logo. The URL and its luminance go in
    ONE update; the luminance is None (SQL NULL) when it could not be
    measured, so backfill_title_logo_luminance.py measures it later — a logo
    is never withheld for want of its number. Returns True when the step
    raised, which the caller turns into row_had_error, as the inline step did.
    """
    if row.get("title_logo_url"):
        return False
    try:
        logo_url, luminance = tmdb.choose_title_logo(tmdb_id=row["tmdb_id"], media_type=row["media_type"],
                                                     measure=luminance_for_logo)
        if logo_url:
            db.client.table("media").update(
                {"title_logo_url": logo_url, "title_logo_luminance": luminance}
            ).eq("id", row["id"]).execute()
            stats["logos"] += 1
            note = f"luminance {luminance:.2f}" if luminance is not None else "luminance pending"
            print(f"[ENRICH]   logo: ok · {note}")
    except Exception as exc:
        print(f"[ENRICH]   logo: failed — {exc}")
        stats["errors"] += 1
        return True
    return False


def main() -> None:
    print("[ENRICH] Starting enrichment bot...")

    limit = None
    for arg in sys.argv[1:]:
        if arg.startswith("--limit="):
            limit = int(arg.split("=")[1])
    if limit is None:
        limit = int(os.environ.get("ENRICH_LIMIT", DEFAULT_ENRICH_LIMIT))

    config = load_env()

    db   = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])

    print(
        f"[ENRICH] Scanning up to {limit} title(s) where enriched_at IS NULL "
        "(server order: in theatres → home rails → popular → newest)..."
    )

    new_titles = fetch_queue(db, limit)
    scanned = len(new_titles)
    print(f"[ENRICH] {scanned} title(s) to process this run.")

    stats = {
        "images":   0,
        "trailers": 0,
        "credits":  0,
        "seasons":  0,
        "logos":    0,
        "certs":    0,
        "runtimes": 0,
        "genres":   0,
        "states":   0,
        "errors":   0,
        "missing":  0,
        # B5.11: Step 6b's rows and failures (never in errors).
        "release_date_rows":  0,
        "certification_rows": 0,
        "regional_errors":    0,
        # B5.12: Step 6c's rows (and one count per locale), failures, and
        # details that answered without the appended translations (never in errors).
        "translation_rows":            0,
        "translation_errors":          0,
        "translation_payload_missing": 0,
        # B5.15: Step 6d's rows and failures (never in errors), on the
        # COUNTRIES line after the SUMMARY.
        "country_rows":   0,
        "country_errors": 0,
    }
    enriched_count = 0

    for i, row in enumerate(new_titles, start=1):
        media_id    = row["id"]
        tmdb_id     = row["tmdb_id"]
        title       = row["title"]
        media_type  = row["media_type"]
        poster_path = row.get("poster_path") or ""

        print(f"\n[ENRICH] {i}/{scanned}: {title} ({media_type})")

        # Tracks whether ANY step below raised for this row. Only a clean
        # sweep (no exceptions — an empty/not-found result is NOT an
        # exception) gets enriched_at stamped at the end.
        row_had_error = False

        # ── Step 0: Base detail — existence check ────────────────────────
        # A confirmed 404 means TMDB no longer has this title at all; every
        # other step below would 404 too, so flag it and move on instead of
        # burning the remaining API calls finding that out step by step.
        #
        # The payload is kept (not discarded) because it already carries
        # runtime and genres — Steps 7 and 8 reuse it instead of re-fetching
        # the identical endpoint. Initialized to {} before the try so it is
        # always defined: on a non-404 failure it stays {} and those steps
        # fall back to their own fetch, exactly as they did before.
        #
        # Since B5.11 this call — the one detail call every row gets — also
        # appends release_dates (a movie) or content_ratings (a show): the
        # payload Step 6 reads its certification from and Step 6b writes the
        # eight countries from. base_ok says it came back. Since B5.12 it also
        # appends `translations`, last: Step 6c writes the Spanish title and
        # synopsis from it.
        base_detail: dict = {}
        base_ok = False
        try:
            base_detail = tmdb._get(f"/{media_type}/{tmdb_id}",
                                    params={"append_to_response": f"{regional_append(media_type)},translations"})
            base_ok = True
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                db.set_tmdb_missing(media_id)
                stats["missing"] += 1
                print("[ENRICH]   base detail: 404 — gone from TMDB, flagged tmdb_missing_at (won't retry).")
                continue
            print(f"[ENRICH]   base detail: failed — {exc}")
            stats["errors"] += 1
            row_had_error = True
        except Exception as exc:
            print(f"[ENRICH]   base detail: failed — {exc}")
            stats["errors"] += 1
            row_had_error = True

        # ── Step 1: Images ──────────────────────────────────────────────
        if not row.get("poster_url"):
            try:
                poster_url    = None
                carousel_urls: list[str] = []
                if poster_path:
                    poster_url = migrate_poster(db, tmdb_id, title, _full_image_url(poster_path))
                carousel_urls = migrate_carousel(db, tmdb, tmdb_id, title, media_type)
                if poster_url or carousel_urls:
                    stats["images"] += 1
                print(
                    f"[ENRICH]   images: poster={'ok' if poster_url else 'skip'}, "
                    f"{len(carousel_urls)} carousel"
                )
            except Exception as exc:
                print(f"[ENRICH]   images: failed — {exc}")
                stats["errors"] += 1
                row_had_error = True
            time.sleep(0.25)

        # ── Step 2+3: Trailers & Credits (one combined detail call) ──────
        # Cheap DB-only existence checks first; only if at least one of the
        # two is missing do we hit TMDB, and then only once — videos and
        # credits (or aggregate_credits for TV) appended to the same
        # /movie|tv/{id} call instead of two separate requests.
        #
        # Since B5.25 the trailers follow get_videos' language rule with
        # Step 0's original_language (since B5.30: English Trailers, then the
        # title's own language's, then the English Teasers, then its own
        # language's, the newest three teasers at most), and a title not in English asks TMDB
        # for both languages (include_video_language), since the call's
        # default language answers only English videos. Step 0 failed: no
        # language, the rule of before.
        original_language = base_detail.get("original_language") if base_ok else None
        try:
            has_trailers = bool(
                db.client.table("media_trailers")
                .select("media_id").eq("media_id", media_id).limit(1).execute().data
            )
            has_credits = bool(
                db.client.table("media_credits")
                .select("media_id").eq("media_id", media_id).limit(1).execute().data
            )

            append_fields = []
            if not has_trailers:
                append_fields.append("videos")
            if not has_credits:
                append_fields.append("aggregate_credits" if media_type == "tv" else "credits")

            detail: dict = {}
            if append_fields:
                params = {"append_to_response": ",".join(append_fields)}
                if "videos" in append_fields and original_language and original_language != "en":
                    params["include_video_language"] = f"en,{original_language}"
                detail = tmdb._get(f"/{media_type}/{tmdb_id}", params=params)

            if not has_trailers:
                videos = tmdb.get_videos(tmdb_id=tmdb_id, media_type=media_type, data=detail.get("videos", {}),
                                         original_language=original_language)
                n = db.upsert_trailers(media_id=media_id, trailers=videos)
                stats["trailers"] += n
                print(f"[ENRICH]   trailers: {n}")

            if not has_credits:
                result = tmdb.get_credits(tmdb_id=tmdb_id, media_type=media_type, data=detail)
                db.upsert_credits(
                    media_id=media_id,
                    directors=result["directors"],
                    writers=result["writers"],
                    cast=result["cast"],
                    created_by=result["created_by"],
                    producers=result["producers"],
                )
                n = (
                    len(result["directors"]) + len(result["writers"])
                    + len(result["cast"]) + len(result["producers"])
                )
                if n:
                    stats["credits"] += 1
                print(f"[ENRICH]   credits: {n} rows")
        except Exception as exc:
            print(f"[ENRICH]   trailers/credits: failed — {exc}")
            stats["errors"] += 1
            row_had_error = True

        # ── Step 4: Seasons (TV only) ────────────────────────────────────
        if media_type == "tv":
            try:
                existing = (
                    db.client.table("media_seasons")
                    .select("media_id")
                    .eq("media_id", media_id)
                    .limit(1)
                    .execute()
                )
                if not existing.data:
                    seasons_raw = tmdb.get_seasons(tmdb_id=tmdb_id)
                    for s in seasons_raw:
                        sp = s.get("poster_path", "")
                        if sp:
                            img = download_image(_full_image_url(sp))
                            if img:
                                url = db.upload_image(
                                    BUCKET,
                                    (key := f"seasons/{tmdb_id}/{s['season_number']}.jpg"),
                                    img,
                                    cache_seconds=cache_seconds_for(key),
                                )
                                if url:
                                    s["poster_url"] = url

                    season_rows = db.upsert_seasons(media_id=media_id, seasons=seasons_raw)
                    season_map  = {r["season_number"]: r["id"] for r in season_rows}
                    ep_count    = 0
                    for s in seasons_raw:
                        sid = season_map.get(s["season_number"])
                        if not sid:
                            continue
                        _, episodes = tmdb.get_season_episodes(
                            tmdb_id=tmdb_id, season_number=s["season_number"]
                        )
                        ep_count += db.upsert_episodes(season_id=sid, episodes=episodes)
                    db.update_tv_runtime(media_id=media_id)
                    stats["seasons"] += len(season_rows)
                    print(f"[ENRICH]   seasons: {len(season_rows)} seasons, {ep_count} episodes")
            except Exception as exc:
                print(f"[ENRICH]   seasons: failed — {exc}")
                stats["errors"] += 1
                row_had_error = True
            time.sleep(0.25)

        # ── Step 5: Title logos ─────────────────────────────────────────
        if enrich_title_logo(db, tmdb, row, stats):
            row_had_error = True

        # ── Step 6: Certifications ──────────────────────────────────────
        # B5.11: the payload get_certification reads came appended to Step 0's
        # call; when Step 0 failed, ONE request brings it here. Step 6 reads it
        # (its own request is gone, its rule is the same) and Step 6b writes
        # the eight countries from it. A failed fetch leaves {} — no
        # certification this run, as when get_certification's own fetch failed.
        regional_data: dict = {}
        regional_fetch_error: Exception | None = None
        if base_ok:
            regional_data = base_detail.get(regional_append(media_type)) or {}
        else:
            try:
                regional_data = tmdb.get_regional_payload(tmdb_id=tmdb_id, media_type=media_type)
            except Exception as exc:
                regional_fetch_error = exc

        if not row.get("certification"):
            try:
                cert = tmdb.get_certification(tmdb_id=tmdb_id, media_type=media_type, data=regional_data)
                if cert:
                    db.client.table("media").update({"certification": cert}).eq("id", media_id).execute()
                    stats["certs"] += 1
                    print(f"[ENRICH]   cert: {cert}")
            except Exception as exc:
                print(f"[ENRICH]   cert: failed — {exc}")
                stats["errors"] += 1
                row_had_error = True

        # ── Step 6b: Regions (B5.11) ─────────────────────────────────────
        # The eight countries' release dates and certifications from that same
        # payload. Best-effort: a failure is one line and a count, and never
        # sets row_had_error — enriched_at does not wait for it.
        if regional_fetch_error is not None:
            stats["regional_errors"] += 1
            print(f"[ENRICH]   regions: fetch failed — {regional_failure(regional_fetch_error)}")
        else:
            try:
                dates, certifications = write_regional_info(db, media_id, media_type, regional_data, counts=stats)
                if dates or certifications:
                    print(f"[ENRICH]   regions: {dates} release date(s), {certifications} certification(s)")
            except Exception as exc:
                stats["regional_errors"] += 1
                print(f"[ENRICH]   regions: failed — {regional_failure(exc)}")

        # ── Step 6c: Translations (B5.12) ────────────────────────────────
        # The Spanish title and synopsis from Step 0's answer, `translations`
        # appended. When Step 0 failed there is no request of its own: the
        # next sync or the backfill brings them. Best-effort: a failure is one
        # line and a count, and never sets row_had_error.
        if base_ok:
            if not has_translations(base_detail):
                stats["translation_payload_missing"] += 1
            else:
                try:
                    n = write_title_translations(db, media_id, media_type, base_detail, counts=stats)
                    if n:
                        print(f"[ENRICH]   translations: {n} locale(s)")
                except Exception as exc:
                    stats["translation_errors"] += 1
                    print(f"[ENRICH]   translations: failed — {translation_failure(exc)}")

        # ── Step 6d: Countries (B5.15) ───────────────────────────────────
        # origin_country and production_countries, top-level fields of Step 0's
        # answer. When Step 0 failed there is no request of its own: the next
        # sync or the backfill brings them. Best-effort: a failure is one line
        # and a count, and never sets row_had_error.
        if base_ok:
            try:
                if write_title_countries(db, media_id, media_type, base_detail, counts=stats):
                    print("[ENRICH]   countries: written")
            except Exception as exc:
                stats["country_errors"] += 1
                print(f"[ENRICH]   countries: failed — {country_failure(exc)}")

        # ── Step 7: Runtime (movies only) ───────────────────────────────
        if media_type == "movie" and not row.get("runtime"):
            try:
                # Reuse Step 0's payload (same endpoint, already carries
                # runtime); only re-fetch if Step 0 failed.
                detail  = base_detail if base_detail else tmdb._get(f"/movie/{tmdb_id}")
                runtime = detail.get("runtime")
                if runtime:
                    db.client.table("media").update({"runtime": runtime}).eq("id", media_id).execute()
                    stats["runtimes"] += 1
                    print(f"[ENRICH]   runtime: {runtime} min")
            except Exception as exc:
                print(f"[ENRICH]   runtime: failed — {exc}")
                stats["errors"] += 1
                row_had_error = True

        # ── Step 8: Genres ──────────────────────────────────────────────
        if not row.get("genres"):
            try:
                # Reuse Step 0's payload (same endpoint, already carries
                # genres); only re-fetch if Step 0 failed.
                detail_data = base_detail if base_detail else tmdb._get(f"/{media_type}/{tmdb_id}")
                genres = [g["name"] for g in detail_data.get("genres", []) if g.get("name")]
                if genres:
                    db.client.table("media").update({"genres": genres}).eq("id", media_id).execute()
                    stats["genres"] += 1
                    print(f"[ENRICH]   genres: {genres}")
            except Exception as exc:
                print(f"[ENRICH]   genres: failed — {exc}")
                stats["errors"] += 1
                row_had_error = True

        # ── Step 9: States ───────────────────────────────────────────────
        try:
            sa = (
                db.client.table("streaming_availability")
                .select("media_id")
                .eq("media_id", media_id)
                .in_("region", list(DOOR_REGIONS))
                .limit(1)
                .execute()
            )
            has_providers = bool(sa.data)

            # is_in_theatres is never set here — daily_verify.py (TMDB
            # /movie/now_playing, runs daily at 8am UTC) is the only
            # source of truth for it. True since B3.1 (23/10): until then
            # this step wrote is_in_theatres=False whenever it wrote at all
            # (for any title with a provider row since de25032; on every
            # write since d396b4f, which also added this comment), throwing
            # an in-theatres title out of the New In Theatres rail until
            # daily_verify.py's next run.
            # The key is now absent from the payload, not rewritten.
            new_streamable = has_providers
            old_streamable = row.get("is_streamable_now", False)

            if new_streamable != old_streamable:
                db.client.table("media").update({
                    "is_streamable_now": new_streamable,
                }).eq("id", media_id).execute()
                stats["states"] += 1
                print(f"[ENRICH]   state: streamable={new_streamable}")
        except Exception as exc:
            print(f"[ENRICH]   states: failed — {exc}")
            stats["errors"] += 1
            row_had_error = True

        # ── Mark this row's enrichment attempt complete ───────────────────
        if row_had_error:
            print("[ENRICH]   not marking enriched — at least one step failed, will retry next run.")
        else:
            try:
                db.client.table("media").update(
                    {"enriched_at": datetime.now(timezone.utc).isoformat()}
                ).eq("id", media_id).execute()
                enriched_count += 1
            except Exception as exc:
                print(f"[ENRICH]   failed to stamp enriched_at: {exc}")
                stats["errors"] += 1

    # ── Per-field breakdown ─────────────────────────────────────────────
    if scanned:
        print(f"\n[ENRICH] ===== FIELD BREAKDOWN =====")
        print(f"[ENRICH] Images           : {stats['images']}")
        print(f"[ENRICH] Trailers         : {stats['trailers']}")
        print(f"[ENRICH] Credits (titles) : {stats['credits']}")
        print(f"[ENRICH] Seasons inserted : {stats['seasons']}")
        print(f"[ENRICH] Title logos      : {stats['logos']}")
        print(f"[ENRICH] Certifications   : {stats['certs']}")
        print(f"[ENRICH] Runtimes         : {stats['runtimes']}")
        print(f"[ENRICH] Genres           : {stats['genres']}")
        print(f"[ENRICH] States updated   : {stats['states']}")

    # ── Title media (B5.25) ─────────────────────────────────────────────
    # The recent titles (released in the last 90 days, or still to come) are
    # asked again every run, so the logo, the photos and the trailer TMDB
    # gets around a release reach them: bot/title_media.py, the same walk
    # Backfills → title-media runs by hand over the whole catalogue. Its
    # failures never end the run, never touch enriched_at and never reach the
    # SUMMARY's errors=; TMDB's 401 still ends it (SystemExit passes).
    try:
        media_stats = fill_titles(
            db, tmdb, date.today(), recent_only=True, budget_min=NIGHTLY_BUDGET_MIN, clock=time.monotonic,
            make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]),
            prefix="[ENRICH]",
        )
    except Exception as exc:
        print(f"[ENRICH] Title media: the walk failed — {redact_query(str(exc)) or type(exc).__name__}")
        media_stats = empty_stats()
        media_stats["errors"] = 1

    # ── Season trailers (B5.31) ──────────────────────────────────────────
    # TMDB keeps a season's trailers from season 2 on under the season, and
    # the walk above asks only the show: the seasons from 2 on aired in the
    # last 90 days, or still to come, are asked here, one request each, and
    # their trailers are stored under the show by the same rule. Its own try,
    # as the walk above: a failure never ends the run, never touches
    # enriched_at and never reaches the SUMMARY's errors=; TMDB's 401 still
    # ends it (SystemExit passes).
    try:
        season_stats = fill_season_trailers(
            db, tmdb, date.today(), budget_min=SEASONS_BUDGET_MIN, clock=time.monotonic,
            make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]),
            prefix="[ENRICH]",
        )
    except Exception as exc:
        print(f"[ENRICH] Season trailers: the walk failed — {redact_query(str(exc)) or type(exc).__name__}")
        season_stats = empty_season_stats()
        season_stats["errors"] = 1

    # ── Summary ──────────────────────────────────────────────────────────
    remaining_null = count_remaining(db)
    print(
        f"\n[ENRICH] SUMMARY scanned={scanned} enriched={enriched_count} "
        f"missing={stats['missing']} errors={stats['errors']} remaining_null={remaining_null} "
        f"release_date_rows={stats['release_date_rows']} certification_rows={stats['certification_rows']} "
        f"regional_errors={stats['regional_errors']} "
        f"translation_rows={stats['translation_rows']} translation_errors={stats['translation_errors']} "
        f"translation_payload_missing={stats['translation_payload_missing']}"
    )
    # B5.15: the countries' counts, on a line of their own, so that the SUMMARY
    # keeps the keys its tests pin.
    print(f"[ENRICH] COUNTRIES country_rows={stats['country_rows']} country_errors={stats['country_errors']}")
    # B5.25: the title media walk's counts, on a line of their own after COUNTRIES.
    print(title_media_line("[ENRICH]", media_stats))
    # B5.31: the new seasons' counts, on a line of their own after TITLE_MEDIA.
    print(season_trailers_line("[ENRICH]", season_stats))

    # B5.13: the work is done, so rebuild the app's views from it: the SAME
    # refresh the nightly bot runs (bot/main.py), whose failure never fails a
    # run. This run is what gives a title its cover, and without it no view
    # sees that cover before pg_cron's next tick. Its lines keep their [BOT]
    # prefix; it runs with an empty queue too.
    refresh_materialized_caches()


if __name__ == "__main__":
    main()
