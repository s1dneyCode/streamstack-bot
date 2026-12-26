"""
Fix the 21 titles that carry another title's poster, cast, trailer or photos
(RUN B5.20). Launched once by hand; nothing runs it by itself.

What. A closed list in this file, a TMDB number and a type each, nothing
selected from the database:
  - 19 poster titles (POSTER_TITLES) show another title's poster in
    poster_path and poster_url: Everybody Hates Chris shows Willy Wonka,
    M*A*S*H shows 60 Minutes. Each gets the poster of its own type through
    migrate_images.refresh_poster (a new address per TMDB file, both poster
    columns by id, nothing touched on failure).
  - 2 content titles (CONTENT_TITLES) are shows that have carried a movie's
    data since the import of 11/6: SpongeBob SquarePants carries Das Boot's
    credits, trailer, photos and Rotten Tomatoes 98; Scene of the Crime
    (Tatort) carries Young Frankenstein's credits, photos, Rotten Tomatoes 95
    and the genre «Comedy». Their poster, overview, logo, platforms,
    translations and related titles are right and are not touched.

Why, once. A TMDB number can be a movie and a show at once. Until B5.5
(48bf1d4) some writes compared the number and not the type. That cause is
closed, but the old rows do not heal: sync_changes' refresh does not write
the poster, and the enrichment skips a title that already has credits.

How a title is fixed. Each one starts by reading its row by tmdb_id AND
media_type; with no row of that type it is "skipped" in one line and TMDB is
not asked. Every write after that goes by the row's id (migrate_carousel's
own update goes by tmdb_id, which media's UNIQUE (tmdb_id) makes that row).
  - A poster title: the detail of /{type}/{id}. The same file name as the
    row's poster_path is "already right" and writes nothing; an answer with
    no poster, or a refresh_poster that returns None, is that title's error,
    and the row stays as it was.
  - A content title: ONE detail call with videos and aggregate_credits (the
    enrichment's Steps 2+3), read through get_credits and get_videos. An
    answer without cast, or without videos.results, is that title's error,
    and nothing at all is written or deleted for it. Otherwise: the rows it
    has now in media_credits and media_trailers are read (id and key); the
    answer's credits and trailers are upserted; then only the rows read
    before whose key (name and role; youtube_key) is not in the answer are
    deleted, by their ids, one line each (the log is the record of what
    went); then migrate_carousel (an empty return is the title's error); then
    one update by id, rt_score and genre None (the server's trigger
    media_fill_genre_text fills genre again from genres).
    THE TRAP: the two upserts never delete, so writing alone would leave
    SpongeBob with both casts, and deleting first would leave it with none if
    the write failed. That is why the upserts come before the delete. TMDB
    answering with no official trailer is a valid answer, not an error: the
    wrong trailer still goes. The delete lives here, not in SupabaseClient,
    and only the two content titles reach it. No row of media is deleted, nor
    any file in Storage: the photos keep their addresses
    (carousels/{tmdb_id}/{n}.jpg, a 7-day cache), so a device that already
    opened one of the two shows may keep the old ones up to 7 days.

It can be launched again: a poster already right is left alone, and a content
title removes nothing the second time (it writes its credits, trailers,
photos and the two Nones again, the same values). A failed title is its line
and a count, and the run goes on; TMDB's 401 still ends the run (exit 1). No
line carries a URL query. The end:
    [MIXED] SUMMARY titles=21 fixed=N already=N skipped=N errors=N removed_credits=N removed_trailers=N
and exit 1 when errors is above 0, so the run shows red and is launched again.

Run via Actions → Backfills → job mixed-titles (once, by hand), or:
    python -m bot.fix_mixed_titles
Env: TMDB_API_KEY, SUPABASE_URL, SUPABASE_KEY. TMDb Mirror runs after
Backfills and copies the new cast photos.
"""

import os
import sys

from .migrate_images import migrate_carousel, poster_basename, refresh_poster
from .supabase_client import SupabaseClient
from .tmdb import TmdbClient
from .utils import redact_query

# The closed list, as Claude measured it on 26/12 (type, TMDB number).
POSTER_TITLES: tuple[tuple[str, int], ...] = (
    ("tv", 252), ("tv", 71578),
    ("movie", 651), ("movie", 874), ("movie", 1480), ("movie", 2527), ("movie", 8840),
    ("movie", 10536), ("movie", 10871), ("movie", 11890), ("movie", 12513), ("movie", 14447),
    ("movie", 27213), ("movie", 49847), ("movie", 62914), ("movie", 252105), ("movie", 258230),
    ("movie", 313068), ("movie", 333622),
)
CONTENT_TITLES: tuple[tuple[str, int], ...] = (("tv", 387), ("tv", 3034))
TITLES: tuple[tuple[str, int], ...] = POSTER_TITLES + CONTENT_TITLES

PREFIX = "[MIXED]"
# media_credits' roles, as upsert_credits writes them from get_credits' keys.
_CREDIT_ROLES = (("directors", "director"), ("writers", "writer"), ("cast", "cast"),
                 ("created_by", "created_by"), ("producers", "producer"))


class TitleError(Exception):
    """A title that cannot be fixed this run: its line and a count."""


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


def _stats() -> dict:
    return {"titles": len(TITLES), "fixed": 0, "already": 0, "skipped": 0, "errors": 0,
            "removed_credits": 0, "removed_trailers": 0}


def _read_row(db: SupabaseClient, media_type: str, tmdb_id: int) -> dict | None:
    """The title's row by tmdb_id AND media_type, or None when there is none of that type."""
    rows = (db.client.table("media").select("id, title, poster_path")
            .eq("tmdb_id", tmdb_id).eq("media_type", media_type).limit(1).execute().data or [])
    return rows[0] if rows else None


def fix_poster(db: SupabaseClient, tmdb: TmdbClient, row: dict, media_type: str, tmdb_id: int,
               stats: dict) -> tuple[str, str]:
    """("already" | "fixed", what to say). Raises TitleError when nothing could be written."""
    detail = tmdb._get(f"/{media_type}/{tmdb_id}")
    fresh = (detail or {}).get("poster_path")
    if not fresh:
        raise TitleError("TMDB's answer has no poster; the row stays as it was")
    stored = poster_basename(row.get("poster_path") or "")
    if poster_basename(fresh) == stored:
        return "already", f"already right ({stored})"
    if refresh_poster(db, tmdb_id, row["id"], fresh) is None:
        raise TitleError("refresh_poster wrote nothing; the row stays as it was")
    return "fixed", f"fixed: poster {stored or '(none)'} → {poster_basename(fresh)}"


def _credit_keys(credits: dict) -> set[tuple[str, str]]:
    """(name, role) of every credit the answer holds, exactly as upsert_credits keys the rows it writes."""
    return {(person.get("name"), role) for key, role in _CREDIT_ROLES for person in credits.get(key) or []}


def fix_content(db: SupabaseClient, tmdb: TmdbClient, row: dict, media_type: str, tmdb_id: int,
                stats: dict) -> tuple[str, str]:
    """A content title: the answer's credits and trailers in, then the rows read before whose key is not
    in the answer out (by id), its own photos, rt_score and genre None."""
    media_id = row["id"]
    append = "videos," + ("aggregate_credits" if media_type == "tv" else "credits")
    detail = tmdb._get(f"/{media_type}/{tmdb_id}", params={"append_to_response": append}) or {}

    # (a) An answer without cast, or without videos.results: nothing written or deleted.
    videos_payload = detail.get("videos")
    if not isinstance(videos_payload, dict) or not isinstance(videos_payload.get("results"), list):
        raise TitleError("TMDB's answer has no videos.results; nothing written or deleted")
    credits = tmdb.get_credits(tmdb_id=tmdb_id, media_type=media_type, data=detail)
    if not credits.get("cast"):
        raise TitleError("TMDB's answer has no cast; nothing written or deleted")
    videos = tmdb.get_videos(tmdb_id=tmdb_id, media_type=media_type, data=videos_payload)

    # (b) The rows it has now.
    credit_rows = (db.client.table("media_credits").select("id, name, role")
                   .eq("media_id", media_id).execute().data or [])
    trailer_rows = (db.client.table("media_trailers").select("id, youtube_key, name")
                    .eq("media_id", media_id).execute().data or [])

    # (c) The right ones in — before any delete (THE TRAP).
    written_credits = db.upsert_credits(media_id=media_id, directors=credits["directors"],
                                        writers=credits["writers"], cast=credits["cast"],
                                        created_by=credits["created_by"], producers=credits["producers"])
    written_trailers = db.upsert_trailers(media_id=media_id, trailers=videos)

    # (d) Only the rows read in (b) whose key is not in the answer, by their ids.
    keep_credits = _credit_keys(credits)
    keep_trailers = {v["key"] for v in videos if v.get("key")}
    stale_credits = [r for r in credit_rows if (r.get("name"), r.get("role")) not in keep_credits]
    stale_trailers = [r for r in trailer_rows if r.get("youtube_key") not in keep_trailers]
    if stale_credits:
        db.client.table("media_credits").delete().in_("id", [r["id"] for r in stale_credits]).execute()
        for r in stale_credits:
            print(f"{PREFIX}     {media_type}/{tmdb_id} removed credit: {r.get('name')} ({r.get('role')})")
        stats["removed_credits"] += len(stale_credits)
    if stale_trailers:
        db.client.table("media_trailers").delete().in_("id", [r["id"] for r in stale_trailers]).execute()
        for r in stale_trailers:
            print(f"{PREFIX}     {media_type}/{tmdb_id} removed trailer: {r.get('name') or '(no name)'} "
                  f"({r.get('youtube_key')})")
        stats["removed_trailers"] += len(stale_trailers)

    # (e) The photos of its own type.
    photos = migrate_carousel(db, tmdb, tmdb_id, row.get("title") or "", media_type)
    if not photos:
        raise TitleError(f"migrate_carousel wrote no photo (credits and trailers already fixed: "
                         f"{len(stale_credits)} credit(s) and {len(stale_trailers)} trailer(s) removed)")

    # (f) The other title's Rotten Tomatoes score and genre go; the trigger refills genre from genres.
    db.client.table("media").update({"rt_score": None, "genre": None}).eq("id", media_id).execute()
    return "fixed", (f"fixed: {written_credits} credit(s) and {written_trailers} trailer(s) written, "
                     f"{len(stale_credits)} credit(s) and {len(stale_trailers)} trailer(s) removed, "
                     f"{len(photos)} photo(s)")


def run(db: SupabaseClient, tmdb: TmdbClient) -> dict:
    stats = _stats()
    print(f"{PREFIX} Starting: {len(TITLES)} title(s) — {len(POSTER_TITLES)} poster(s), "
          f"{len(CONTENT_TITLES)} content.")
    jobs = [(fix_poster, t) for t in POSTER_TITLES] + [(fix_content, t) for t in CONTENT_TITLES]
    for fix, (media_type, tmdb_id) in jobs:
        label = f"{PREFIX} {media_type}/{tmdb_id}"
        try:
            row = _read_row(db, media_type, tmdb_id)
            if row is None:
                stats["skipped"] += 1
                print(f"{label} — skipped: no {media_type} row with tmdb_id {tmdb_id}; TMDB not asked")
                continue
            label = f"{label} «{row.get('title')}»"
            outcome, said = fix(db, tmdb, row, media_type, tmdb_id, stats)
            stats[outcome] += 1
            print(f"{label} — {said}")
        except Exception as exc:
            stats["errors"] += 1
            print(f"{label} — error: {redact_query(str(exc)) or type(exc).__name__}")
    return stats


def main() -> None:
    config = load_env()
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])
    stats = run(db, tmdb)
    print(f"{PREFIX} SUMMARY " + " ".join(f"{key}={stats[key]}" for key in _stats()))
    if stats["errors"] > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
