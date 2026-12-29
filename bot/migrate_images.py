"""
One-time migration script that downloads posters and carousel images
from TMDB and uploads them to Supabase Storage bucket 'media-images'.
Updates poster_url and carousel_images columns in public.media.

Run via:
    python -m bot.migrate_images
"""

import os
import sys
import time

import requests

from .tmdb import TmdbClient
from .supabase_client import SupabaseClient
from .image_cache_policy import cache_seconds_for

BACKDROP_BASE = "https://image.tmdb.org/t/p/w780"
POSTER_BASE   = "https://image.tmdb.org/t/p/w500"
BUCKET = "media-images"


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[MIGRATE] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def download_image(url: str) -> bytes | None:
    try:
        response = requests.get(url, timeout=15)
        response.raise_for_status()
        return response.content
    except Exception as exc:
        print(f"[MIGRATE] Warning: failed to download {url}: {exc}")
        return None


def poster_basename(path: str) -> str:
    """
    Return just the TMDB image filename from either a full URL
    (https://image.tmdb.org/t/p/w500/abc.jpg) or a raw path (/abc.jpg).
    Empty string for falsy input.
    """
    if not path:
        return ""
    return path.rsplit("/", 1)[-1]


def _full_image_url(path: str) -> str:
    """
    Build an absolute TMDB image URL from *path*.

    *path* is normally a relative TMDB path (e.g. "/abc123.jpg"), but some
    callers (e.g. media.poster_path, already normalized by tmdb.py's list
    endpoints) pass an already-absolute URL. Prepending POSTER_BASE in that
    case would produce a malformed double-prefixed URL, so this is a no-op
    when *path* is already absolute.

    Duplicated from enrich_new_titles.py rather than imported — that module
    is left untouched so its own first-time-hosting behavior can't be
    affected by this refresh path. Since B5.14 migrate_poster builds its
    address with it too.
    """
    if not path:
        return ""
    if path.startswith("https://") or path.startswith("http://"):
        return path
    return f"{POSTER_BASE}{path}"


def refresh_poster(db: SupabaseClient, tmdb_id: int, media_id, fresh_tmdb_poster: str) -> str | None:
    """
    Re-host a title's poster at a versioned storage path when TMDB's
    primary poster has changed, so poster_url points at a new URL and the
    app's cached_network_image re-fetches automatically (same URL forever
    would just serve the stale cached image).

    *fresh_tmdb_poster* may be a raw TMDB path or an already-absolute URL.
    On any failure (download, upload, or DB write) returns None and never
    touches the DB — an existing poster_url is never nulled out just
    because a refresh attempt failed.

    On success, updates BOTH poster_url (new hosted URL) and poster_path
    (the normalized full TMDB URL) — storing the normalized form here means
    future poster_basename() comparisons stay stable regardless of how a
    given row's poster_path was originally populated (bare-row inserts from
    sync_changes.py/coverage_sweep.py store TMDB's raw relative path;
    main.py/bulk_import.py store an already-absolute URL).

    Uploads to posters/{tmdb_id}/{stem}.jpg (stem = poster_basename without
    its extension) rather than migrate_poster()'s flat posters/{tmdb_id}.jpg
    — a versioned path per TMDB filename, so a poster TMDB reverts to that
    we've already hosted re-uses the same object (upload_image always
    upserts) instead of colliding with whatever's currently live.
    """
    full_url = _full_image_url(fresh_tmdb_poster)
    if not full_url:
        return None

    image_bytes = download_image(full_url)
    if not image_bytes:
        return None

    stem = poster_basename(fresh_tmdb_poster).rsplit(".", 1)[0]
    if not stem:
        return None

    url = db.upload_image(BUCKET, (key := f"posters/{tmdb_id}/{stem}.jpg"), image_bytes,
                          cache_seconds=cache_seconds_for(key))
    if not url:
        return None

    try:
        db.client.table("media").update(
            {"poster_url": url, "poster_path": full_url}
        ).eq("id", media_id).execute()
    except Exception as exc:
        print(f"[MIGRATE] Warning: failed to update poster_url/poster_path for tmdb_id={tmdb_id}: {exc}")
        return None

    return url


def migrate_poster(db: SupabaseClient, tmdb_id: int, title: str, poster_path: str) -> str | None:
    """Download poster and upload to Supabase Storage. Returns public URL or None.

    *poster_path* may be TMDb's relative path (the entrances store "/abc.jpg")
    or an already-absolute URL: the address is built as refresh_poster builds
    it (_full_image_url), and a whole one stays as it is (B5.14). Until then
    the path was downloaded as it came, and a relative one never was.
    """
    full_url = _full_image_url(poster_path)
    if not full_url:
        return None

    image_bytes = download_image(full_url)
    if not image_bytes:
        return None

    url = db.upload_image(BUCKET, (key := f"posters/{tmdb_id}.jpg"), image_bytes,
                          cache_seconds=cache_seconds_for(key))
    if url:
        db.client.table("media").update({"poster_url": url}).eq("tmdb_id", tmdb_id).execute()
    return url


def migrate_carousel(db: SupabaseClient, tmdb: TmdbClient, tmdb_id: int, title: str, media_type: str,
                     data: dict | None = None, first_number: int = 0, held: int = 0) -> list[str]:
    """Fetch up to 8 backdrops from TMDB and upload to Supabase Storage. Returns list of public URLs.

    Pass a pre-fetched /movie|tv/{id}/images payload via *data* to avoid a
    second request when the caller already has one (B5.25: bot/title_media.py
    appends images to its detail call). Each photo lands at
    carousels/{tmdb_id}/{first_number + its place among the 8}.jpg: a larger
    set goes under NEW numbers (first_number above the ones the row holds), so
    a file a group's banner may keep is never written over. The row's
    carousel_images is written only when more photos landed than *held*, the
    number the row holds, so a set never shrinks; with the defaults (0, 0)
    that is any photo landed, as before.
    """
    if data is None:
        try:
            data = tmdb._get(f"/{media_type}/{tmdb_id}/images")
        except Exception as exc:
            print(f"[MIGRATE] Warning: failed to fetch images for '{title}': {exc}")
            return []

    backdrops = data.get("backdrops", [])[:8]
    urls: list[str] = []

    for index, backdrop in enumerate(backdrops):
        file_path = backdrop.get("file_path", "")
        if not file_path:
            continue

        image_bytes = download_image(f"{BACKDROP_BASE}{file_path}")
        if not image_bytes:
            continue

        url = db.upload_image(BUCKET, (key := f"carousels/{tmdb_id}/{first_number + index}.jpg"), image_bytes,
                              cache_seconds=cache_seconds_for(key))
        if url:
            urls.append(url)

    if len(urls) > held:
        db.client.table("media").update({"carousel_images": urls}).eq("tmdb_id", tmdb_id).execute()

    return urls


def main() -> None:
    print("[MIGRATE] Starting image migration...")
    config = load_env()

    db   = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])

    page_size = 1000
    offset = 0
    rows: list[dict] = []

    while True:
        response = (
            db.client.table("media")
            .select("id, tmdb_id, title, media_type, poster_path")
            .or_("poster_url.is.null,poster_url.like.https://image.tmdb.org%")
            .range(offset, offset + page_size - 1)
            .execute()
        )
        batch = response.data or []
        rows.extend(batch)
        if len(batch) < page_size:
            break
        offset += page_size

    total = len(rows)
    errors = 0
    print(f"[MIGRATE] {total} titles need migration.")

    for i, row in enumerate(rows, start=1):
        tmdb_id    = row["tmdb_id"]
        title      = row["title"]
        media_type = row["media_type"]
        poster_path = row.get("poster_path", "")

        try:
            poster_url    = migrate_poster(db, tmdb_id, title, poster_path)
            carousel_urls = migrate_carousel(db, tmdb, tmdb_id, title, media_type)
            n = len(carousel_urls)
            if poster_url is None:
                errors += 1
            print(f"[MIGRATE] {i}/{total} {title} — poster {'✓' if poster_url else '✗'}, {n} carousel images ✓")
        except Exception as exc:
            errors += 1
            print(f"[MIGRATE] {i}/{total} {title} — ERROR: {exc}")

        time.sleep(0.5)

    print(f"[MIGRATE] Done. {total} titles migrated, {errors} errors.")


if __name__ == "__main__":
    main()
