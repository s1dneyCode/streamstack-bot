"""
StreamStack Bot — entry point.

Orchestrates the nightly pipeline:
  1. Fetch currently playing / on-air titles from TMDB.
  2. Deduplicate against what is already stored in Supabase.
  3. Enrich NEW titles with TMDB detail data (status, genres, certifications,
     watch providers, etc.).
  4. Persist everything to Supabase.

Run locally (requires env vars to be set in the shell):
    python bot/main.py
    python bot/main.py --limit=1000   # cap Steps 10/11's re-verify set

In production this file is invoked by the GitHub Actions nightly workflow
(.github/workflows/nightly.yml) which injects secrets as environment variables.
"""

import os
import sys
import time
from datetime import date, datetime, timezone

import requests

from .tmdb import TmdbClient, has_translations, regional_append
from .omdb import OmdbClient
from .supabase_client import (SupabaseClient, compute_popularity_score, _PRE_RELEASE_STATUSES, ALLOWED_PROVIDERS,
                              regional_failure, translation_failure, write_regional_info,
                              write_title_translations, count_dropped_providers, dropped_providers_line,
                              country_failure, write_title_countries, EmptyProviders)
from .filters import ALLOWED_LANGUAGES
from .migrate_images import poster_basename, refresh_poster
from .logo_luminance import luminance_for_logo


def load_env() -> dict[str, str]:
    """
    Read required environment variables and exit early with a clear message if
    any are missing.  Failing fast here is preferable to an obscure error deep
    inside an API client.
    """
    required = ["TMDB_API_KEY", "OMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}

    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[BOT] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value

    return config


def extract_year(release_date: str | None) -> str | None:
    """
    Pull the 4-digit year from a YYYY-MM-DD release_date string.
    Returns None when release_date is absent — OMDb still works without it,
    just with slightly higher risk of matching a wrong-year remake.
    """
    if release_date and len(release_date) >= 4:
        return release_date[:4]
    return None


def step9_logo_fields(tmdb, tmdb_id, media_type, images_data, measure=luminance_for_logo) -> dict:
    """Step 9's logo and its luminance over black, for one new title.

    The logo is the chooser's (B4: choose_title_logo on the prefetched images
    payload, the lightest at or above the app's line), and its luminance comes
    back with it, measured once. Whoever writes title_logo_url writes the
    luminance in the same payload: a title without a logo gets None for both
    and nothing is fetched; a logo that cannot be measured gets None for the
    luminance, which backfill_title_logo_luminance.py measures later.
    """
    url, luminance = tmdb.choose_title_logo(tmdb_id=tmdb_id, media_type=media_type, data=images_data,
                                            measure=measure)
    return {"title_logo_url": url, "title_logo_luminance": luminance}


def main() -> None:
    # ------------------------------------------------------------------ #
    # Initialisation                                                       #
    # ------------------------------------------------------------------ #
    print("[BOT] Starting StreamStack nightly bot...")

    # Caps Steps 10/11's re-verify set; falls through to the
    # REVERIFY_LIMIT env var (then a hardcoded default) when not passed —
    # see SupabaseClient.get_titles_to_reverify().
    reverify_limit = None
    for arg in sys.argv[1:]:
        if arg.startswith("--limit="):
            reverify_limit = int(arg.split("=")[1])

    config = load_env()

    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])
    omdb = OmdbClient(api_key=config["OMDB_API_KEY"])
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])

    print("[BOT] Fetching genre maps from TMDB...")
    movie_genre_map = tmdb.get_genre_map('movie')
    tv_genre_map    = tmdb.get_genre_map('tv')

    # ------------------------------------------------------------------ #
    # Step 1 — Fetch now-playing movies from TMDB                         #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 1: Fetching now-playing movies from TMDB...")
    now_playing = tmdb.get_now_playing_movies(pages=3, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(now_playing)} now-playing movies.")

    # ------------------------------------------------------------------ #
    # Step 1b — Fetch trending movies this week from TMDB                 #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 1b: Fetching trending movies (week) from TMDB...")
    trending_movies = tmdb.get_trending_movies(pages=3, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(trending_movies)} trending movies.")

    # ------------------------------------------------------------------ #
    # Step 2 — Fetch on-air TV shows from TMDB                            #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 2: Fetching on-air TV shows from TMDB...")
    on_air = tmdb.get_on_air_tv(pages=3, genre_map=tv_genre_map)
    print(f"[BOT] Fetched {len(on_air)} on-air TV shows.")

    # ------------------------------------------------------------------ #
    # Step 2b — Fetch trending TV shows this week from TMDB               #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 2b: Fetching trending TV shows (week) from TMDB...")
    trending_tv = tmdb.get_trending_tv(pages=3, genre_map=tv_genre_map)
    print(f"[BOT] Fetched {len(trending_tv)} trending TV shows.")

    # ------------------------------------------------------------------ #
    # Step 3 — Fetch upcoming movies from TMDB                            #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 3: Fetching upcoming movies from TMDB...")
    upcoming = tmdb.get_upcoming_movies(pages=3, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(upcoming)} upcoming movies.")

    # ------------------------------------------------------------------ #
    # Step 4 — Fetch popular movies from TMDB                             #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 4: Fetching popular movies from TMDB...")
    popular_movies = tmdb.get_popular_movies(pages=3, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(popular_movies)} popular movies.")

    # ------------------------------------------------------------------ #
    # Step 5 — Fetch popular TV shows from TMDB                           #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 5: Fetching popular TV shows from TMDB...")
    popular_tv = tmdb.get_popular_tv(pages=3, genre_map=tv_genre_map)
    print(f"[BOT] Fetched {len(popular_tv)} popular TV shows.")

    # ------------------------------------------------------------------ #
    # Step 6 — Fetch top-rated movies from TMDB                           #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 6: Fetching top-rated movies from TMDB...")
    top_rated = tmdb.get_top_rated_movies(pages=15, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(top_rated)} top-rated movies.")

    # ------------------------------------------------------------------ #
    # Step 6b — Discover movies by revenue                                #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 6b: Fetching discover movies (revenue) from TMDB...")
    discover_movies_revenue = tmdb.get_discover_movies_by_revenue(pages=15, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(discover_movies_revenue)} discover movies (revenue).")

    # ------------------------------------------------------------------ #
    # Step 6c — Discover movies by vote count                             #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 6c: Fetching discover movies (vote count) from TMDB...")
    discover_movies_votes = tmdb.get_discover_movies_by_vote_count(pages=15, genre_map=movie_genre_map)
    print(f"[BOT] Fetched {len(discover_movies_votes)} discover movies (vote count).")

    # ------------------------------------------------------------------ #
    # Step 6d — Fetch top-rated TV shows from TMDB                        #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 6d: Fetching top-rated TV shows from TMDB...")
    top_rated_tv = tmdb.get_top_rated_tv(pages=15, genre_map=tv_genre_map)
    print(f"[BOT] Fetched {len(top_rated_tv)} top-rated TV shows.")

    # ------------------------------------------------------------------ #
    # Step 6e — Discover TV shows by vote count                           #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 6e: Fetching discover TV shows (vote count) from TMDB...")
    discover_tv_votes = tmdb.get_discover_tv_by_vote_count(pages=15, genre_map=tv_genre_map)
    print(f"[BOT] Fetched {len(discover_tv_votes)} discover TV shows (vote count).")

    # ------------------------------------------------------------------ #
    # Step 7 — Combine and deduplicate by tmdb_id                         #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 7: Combining and deduplicating results...")
    combined: list[dict] = []
    seen_types: dict[int, str] = {}
    # B5.5: public.media holds one row per number (UNIQUE tmdb_id) whatever
    # the type, while TMDb numbers movies and shows separately — so the
    # number-only dedup keeps whichever list comes first and drops a title of
    # the other type with the same number. Counted (SUMMARY dedup_cross_type),
    # not kept: the catalog cannot hold both.
    dedup_cross_type: set[int] = set()

    for item in (now_playing + trending_movies + on_air + trending_tv + upcoming
                 + popular_movies + popular_tv + top_rated
                 + discover_movies_revenue + discover_movies_votes + top_rated_tv + discover_tv_votes):
        tid = item["tmdb_id"]
        if tid not in seen_types:
            seen_types[tid] = item["media_type"]
            combined.append(item)
        elif seen_types[tid] != item["media_type"]:
            dedup_cross_type.add(tid)

    print(f"[BOT] {len(combined)} unique titles after deduplication.")

    # ------------------------------------------------------------------ #
    # Step 8 — Load existing tmdb_ids from Supabase                       #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 8: Loading existing tmdb_ids from Supabase...")
    existing_ids = db.get_existing_tmdb_ids()

    # Partition into new vs. already-stored titles
    new_items = [item for item in combined if item["tmdb_id"] not in existing_ids]
    skipped = len(combined) - len(new_items)
    print(f"[BOT] {len(new_items)} new titles to process, {skipped} already in DB.")

    # ------------------------------------------------------------------ #
    # Step 8b — Refresh posters for existing titles seen tonight          #
    # ------------------------------------------------------------------ #
    # Relies only on poster_path already present in `combined` (from the
    # list endpoints fetched in Steps 1-7) — no extra TMDB API calls.
    print("\n[BOT] Step 8b: Refreshing posters for existing titles seen tonight...")
    existing_items = [item for item in combined if item["tmdb_id"] in existing_ids]
    poster_state = db.get_media_poster_state_by_tmdb_ids([item["tmdb_id"] for item in existing_items])

    step8b_refreshed = 0
    step8b_errors    = 0
    # B5.5: a candidate whose number is stored as the OTHER type is never
    # refreshed — until then this wrote a show's poster onto the movie stored
    # under its number (or the reverse), and flipped it back the next night
    # the right one was seen. skipped_other_type counts every such candidate
    # Step 8 skipped (a title the catalog cannot hold today);
    # cross_type_collisions, those whose poster would have been written.
    skipped_other_type    = 0
    cross_type_collisions = 0
    for item in existing_items:
        tmdb_id = item["tmdb_id"]
        try:
            stored = poster_state.get(tmdb_id)
            if stored is None:
                continue
            fresh = item.get("poster_path")
            changed = bool(fresh) and poster_basename(fresh) != poster_basename(stored.get("poster_path"))
            if stored.get("media_type") != item["media_type"]:
                skipped_other_type += 1
                if changed:
                    cross_type_collisions += 1
                continue
            if changed:
                if refresh_poster(db, tmdb_id, stored["id"], fresh):
                    step8b_refreshed += 1
        except Exception as exc:
            step8b_errors += 1
            print(f"[BOT] Step 8b {tmdb_id}: failed — {exc}")

    print(
        f"[BOT] Step 8b: refreshed {step8b_refreshed} poster(s) of "
        f"{len(existing_items)} existing titles seen tonight "
        f"({cross_type_collisions} cross-type collisions skipped, {step8b_errors} errors)."
    )

    # ------------------------------------------------------------------ #
    # Step 9 — Enrich and persist each NEW title                          #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 9: Enriching and saving new titles...")
    total = len(new_items)
    step9_inserted = 0
    step9_failed   = 0
    # B5.11: the eight countries' release dates and certifications, written by
    # Steps 9 and 10 from the payload their own detail call brings. Best-effort:
    # counted in the SUMMARY (release_date_rows, certification_rows,
    # regional_errors), never in errors, never a title's failure.
    regional        = {"release_date_rows": 0, "certification_rows": 0}
    regional_errors = 0
    # B5.12: the Spanish title and synopsis (tmdb.TRANSLATION_LOCALES), written
    # by Steps 9 and 10 from the detail their own call brings, `translations`
    # appended last. Best-effort, counted in the SUMMARY: translation_rows,
    # translation_errors, and translation_payload_missing for a detail that
    # answered without the appended key. (write_title_translations also adds
    # one count per locale to this dict; the SUMMARY does not print them.)
    translation = {"translation_rows": 0, "translation_errors": 0, "translation_payload_missing": 0}
    # B5.15: the title's countries (origin_country, production_countries),
    # written by Steps 9 and 10 from the same detail — top-level fields, so no
    # append. Best-effort, counted on the COUNTRIES line after the SUMMARY.
    country = {"country_rows": 0, "country_errors": 0}
    # B5.14: every provider name Steps 9 and 10 leave out for not being in
    # ALLOWED_PROVIDERS, counted (count_dropped_providers); the DROPPED_PROVIDERS
    # line after the SUMMARY names the most dropped.
    dropped_providers: dict[str, int] = {}

    for index, item in enumerate(new_items, start=1):
        title      = item["title"]
        tmdb_id    = item["tmdb_id"]
        media_type = item["media_type"]

        # --- Fetch full detail from TMDB, sub-resources appended in one call
        is_limited_series = None
        status            = None
        runtime           = item.get("runtime")
        vote_count        = item.get("vote_count")
        original_language = item.get("original_language")
        is_documentary    = item.get("is_documentary", False)
        genres            = [g for g in item.get("genre", "").split(", ") if g]
        release_date      = item.get("release_date")
        us_release_date   = None

        # --- Language filter, pre-fetch ---------------------------------
        # The discovery row usually already carries original_language, so a
        # title we'd reject anyway doesn't need its detail call made first.
        # Only fires on a PRESENT, disallowed value: when discovery omits it
        # (None) the detail fetch may still reveal an allowed language, so
        # that case falls through to the post-detail filter below. Same
        # decision the post-detail filter would make for the same value, so
        # nothing that would have passed can be skipped here.
        if original_language is not None and original_language not in ALLOWED_LANGUAGES:
            print(f"[BOT] Skipping {title}: original_language={original_language} (language filter, pre-fetch)")
            continue

        # Fed to get_certification() below — for movies this is the same
        # /release_dates payload get_movie_release_dates() also parses; for
        # TV it's /content_ratings. Defaults to {} (not None) so a total
        # fetch failure still short-circuits the downstream helpers instead
        # of triggering a second, separately-failing request.
        certification_data   = {}
        images_data           = {}
        watch_providers_data  = {}
        # B5.12: the detail as it answered, for the translations — None until
        # the call answers, so a failed call (swallowed below, as before)
        # writes nothing and never another title's text.
        translations_detail   = None

        if media_type == "tv":
            try:
                detail = tmdb._get(
                    f"/tv/{tmdb_id}",
                    params={"append_to_response": "content_ratings,images,watch/providers,translations"},
                )
                translations_detail = detail
                is_limited_series = detail.get("type") == "Miniseries"
                status            = detail.get("status")
                vote_count        = detail.get("vote_count")
                original_language = detail.get("original_language")
                is_documentary    = 99 in [g["id"] for g in detail.get("genres", [])]
                genres            = [g["name"] for g in detail.get("genres", []) if g.get("name")]
                certification_data  = detail.get("content_ratings", {})
                images_data          = detail.get("images", {})
                watch_providers_data = detail.get("watch/providers", {})
            except Exception:
                pass
        else:
            try:
                detail = tmdb._get(
                    f"/movie/{tmdb_id}",
                    params={"append_to_response": "release_dates,images,watch/providers,translations"},
                )
                translations_detail = detail
                status            = detail.get("status")
                runtime           = detail.get("runtime")
                vote_count        = detail.get("vote_count")
                original_language = detail.get("original_language")
                is_documentary    = 99 in [g["id"] for g in detail.get("genres", [])]
                genres            = [g["name"] for g in detail.get("genres", []) if g.get("name")]
                certification_data  = detail.get("release_dates", {})
                images_data          = detail.get("images", {})
                watch_providers_data = detail.get("watch/providers", {})

                worldwide_date, us_release_date = tmdb.get_movie_release_dates(tmdb_id=tmdb_id, data=certification_data)
                if worldwide_date:
                    release_date = worldwide_date
            except Exception:
                pass

        # --- Runtime filter: skip short films ---------------------------
        if media_type == "movie" and runtime is not None and runtime < 40:
            print(f"[BOT] Skipping {title}: runtime={runtime}min (short film filter)")
            continue

        # --- Language filter ---------------------------------------------
        if original_language not in ALLOWED_LANGUAGES:
            print(f"[BOT] Skipping {title}: original_language={original_language} (language filter)")
            continue

        # --- Watch providers (from the appended detail payload above) ----
        watch_providers = tmdb.get_watch_providers(tmdb_id=tmdb_id, media_type=media_type, data=watch_providers_data)
        count_dropped_providers(watch_providers, dropped_providers)
        watch_providers = {
            region: {kind: [p for p in names if p in ALLOWED_PROVIDERS] for kind, names in kinds.items()}
            for region, kinds in watch_providers.items()
        }
        is_streamable_now = bool(watch_providers.get("US", {}).get("flatrate"))

        # --- Build and persist the media record -------------------------
        media_record = {
            "tmdb_id":      tmdb_id,
            "title":        title,
            "overview":     item.get("overview"),
            "poster_path":  item.get("poster_path"),
            "media_type":   media_type,
            "release_date":    release_date,
            "us_release_date": us_release_date,
            "is_in_theatres":    False,
            "is_streamable_now": is_streamable_now,
            "popularity":   item.get("popularity", 0.0),
            "imdb_id":      item.get("imdb_id"),
            "runtime":      runtime,
            **step9_logo_fields(tmdb, tmdb_id, media_type, images_data),
            "certification":  tmdb.get_certification(tmdb_id=tmdb_id, media_type=media_type, data=certification_data),
            "genres":         genres,
            "vote_count":     vote_count,
            "tmdb_score":     item.get("tmdb_score", 0),
            "status":         status,
            "original_language": original_language,
            "is_documentary":    is_documentary,
            "is_limited_series": is_limited_series,
        }

        media_id = db.upsert_media(media_record)
        if media_id:
            step9_inserted += 1
            if any(names for kinds in watch_providers.values() for names in kinds.values()):
                db.upsert_streaming_availability(media_id=media_id, providers=watch_providers)
            db.update_streaming_last_checked(media_id)
            # B5.11: the eight countries from certification_data — the payload the
            # detail call above appended (release_dates or content_ratings), so no
            # request of its own. A failure is one line and a count.
            try:
                write_regional_info(db, media_id, media_type, certification_data, counts=regional)
            except Exception as exc:
                regional_errors += 1
                print(f"[BOT] Step 9 {title}: regional release dates/certifications failed — "
                      f"{regional_failure(exc)}")
            # B5.12: the Spanish title and synopsis from the same detail, when
            # the call answered — on its own, whatever became of the regional
            # write; a failure is one line and a count.
            if translations_detail is not None:
                if not has_translations(translations_detail):
                    translation["translation_payload_missing"] += 1
                else:
                    try:
                        write_title_translations(db, media_id, media_type, translations_detail, counts=translation)
                    except Exception as exc:
                        translation["translation_errors"] += 1
                        print(f"[BOT] Step 9 {title}: translations failed — {translation_failure(exc)}")
            # B5.15: the title's countries from the same detail (translations_detail
            # is the detail as it answered, None when the call failed, which
            # writes nothing) — on its own; a failure is one line and a count.
            try:
                write_title_countries(db, media_id, media_type, translations_detail, counts=country)
            except Exception as exc:
                country["country_errors"] += 1
                print(f"[BOT] Step 9 {title}: countries failed — {country_failure(exc)}")
        else:
            step9_failed += 1
        print(f"[BOT] Step 9 {index}/{total}: {title} (status={status or 'unknown'})")

    # Load reverify list for Steps 10 and 11
    today = date.today()
    reverify_list = db.get_titles_to_reverify(today, limit=reverify_limit)
    print(f"\n[BOT] {len(reverify_list)} titles queued for periodic re-verification.")

    # ------------------------------------------------------------------ #
    # Step 10 — Re-verify streaming providers + refresh popularity/status #
    # for existing titles (one appended detail call per title, replacing #
    # the old separate Step 10 watch/providers call and Step 10b detail  #
    # call — halves this hot path's TMDB calls per title)                #
    # ------------------------------------------------------------------ #
    print(f"\n[BOT] Step 10: Re-verifying streaming providers and refreshing popularity/status for {len(reverify_list)} existing titles...")

    reverified      = 0
    step10_missing  = 0
    step10_errors   = 0
    missing_tmdb_ids: set[int] = set()
    # B5.16: a title TMDb has listed no platform for since 14 days ago loses its
    # rows (supabase_client.EmptyProviders, shared with sync_changes' refresh);
    # its counts go on the EMPTY_PROVIDERS line after the SUMMARY.
    empty_providers = EmptyProviders("BOT")
    now = datetime.now(timezone.utc)
    for item in reverify_list:
        media_id   = item["id"]
        tmdb_id    = item["tmdb_id"]
        title      = item["title"]
        media_type = item["media_type"]

        # Appended watch/providers on the base detail call — one request
        # covers both what Step 10 (providers) and the old Step 10b
        # (popularity/status/vote_count/tmdb_score/runtime) each fetched
        # separately. A 404 here means the title has been removed from
        # TMDB entirely. Since B5.11 it also appends release_dates (a movie) or
        # content_ratings (a show): the eight countries' release dates and
        # certifications, at no extra request; since B5.12 `translations`, last:
        # the Spanish title and synopsis.
        try:
            detail = tmdb._get(f"/{media_type}/{tmdb_id}",
                               params={"append_to_response":
                                       f"watch/providers,{regional_append(media_type)},translations"})
        except requests.HTTPError as exc:
            http_status = exc.response.status_code if exc.response is not None else None
            if http_status == 404:
                db.set_tmdb_missing(media_id)
                missing_tmdb_ids.add(tmdb_id)
                step10_missing += 1
                print(f"[BOT] Step 10 {title}: 404 — removed from TMDB, flagged tmdb_missing_at.")
                continue
            print(f"[BOT] Step 10 {title}: failed ({http_status}) — {exc}")
            step10_errors += 1
            continue
        except Exception as exc:
            print(f"[BOT] Step 10 {title}: failed — {exc}")
            step10_errors += 1
            continue

        try:
            raw_providers = detail.get("watch/providers") or {}
            providers = tmdb.get_watch_providers(tmdb_id=tmdb_id, media_type=media_type, data=raw_providers)
            count_dropped_providers(providers, dropped_providers)
            providers = {
                region: {kind: [p for p in names if p in ALLOWED_PROVIDERS] for kind, names in kinds.items()}
                for region, kinds in providers.items()
            }

            has_providers = any(names for kinds in providers.values() for names in kinds.values())
            if has_providers:
                is_streamable = bool(providers.get("US", {}).get("flatrate"))
                db.sync_streaming_providers(media_id=media_id, providers=providers)

            popularity   = detail.get("popularity", 0.0) or 0.0
            status       = detail.get("status")
            vote_count   = detail.get("vote_count")
            tmdb_score   = round((detail.get("vote_average") or 0) * 10)
            release_date = detail.get("release_date") or detail.get("first_air_date")
            runtime      = detail.get("runtime") if media_type == "movie" else None

            # rt_score isn't in the TMDB payload — still read fresh from
            # the DB row, everything else below comes straight from detail
            # instead of a stale re-read. Since B5.16 the same ONE read brings
            # what the 14-day rule needs (has_flatrate, has_rent_buy,
            # providers_empty_since).
            row = empty_providers.read(db, media_id)
            rt_score = row.get("rt_score")

            popularity_score = compute_popularity_score(
                popularity,
                tmdb_score,
                rt_score,
                vote_count,
                release_date=release_date,
            )

            # Sparse payload — only set a field when it actually has a
            # value, so this update can never clobber existing data with a
            # null just because TMDB's response happened to omit a field.
            media_update: dict = {
                "popularity": popularity,
                "popularity_score": popularity_score,
                "tmdb_score": tmdb_score,
            }
            if has_providers:
                media_update["is_streamable_now"] = is_streamable
            if status is not None:
                media_update["status"] = status
            if vote_count is not None:
                media_update["vote_count"] = vote_count
            if runtime is not None:
                media_update["runtime"] = runtime
            # B5.16: the mark, its clearing, or the expiry (its delete first; a
            # delete that raises is this title's error below: no update, no stamp).
            empty_note = empty_providers.apply(db, media_id, row, detail=detail, has_providers=has_providers,
                                               now=now, media_update=media_update,
                                               who=f"{title} ({media_type}/{tmdb_id})")

            db.client.table("media").update(media_update).eq("id", media_id).execute()
            db.update_streaming_last_checked(media_id)
            reverified += 1

            print(
                f"[BOT] Re-verified {title}: "
                f"{providers if has_providers else f'(no provider results — {empty_note})'} "
                f"| popularity={popularity} → score={popularity_score}"
            )
        except Exception as exc:
            print(f"[BOT] Step 10 {title}: failed — {exc}")
            step10_errors += 1

        # B5.11: the eight countries from the payload the same call appended —
        # on its own, whatever became of the writes above; a failure is one
        # line and a count, never the title's.
        try:
            write_regional_info(db, media_id, media_type, detail.get(regional_append(media_type)),
                                counts=regional)
        except Exception as exc:
            regional_errors += 1
            print(f"[BOT] Step 10 {title}: regional release dates/certifications failed — {regional_failure(exc)}")

        # B5.12: the Spanish title and synopsis from the same answer — on its
        # own, whatever became of the writes above; a failure is one line and
        # a count, never the title's.
        if not has_translations(detail):
            translation["translation_payload_missing"] += 1
        else:
            try:
                write_title_translations(db, media_id, media_type, detail, counts=translation)
            except Exception as exc:
                translation["translation_errors"] += 1
                print(f"[BOT] Step 10 {title}: translations failed — {translation_failure(exc)}")

        # B5.15: the title's countries from the same answer — on its own,
        # whatever became of the writes above; a failure is one line and a
        # count, never the title's.
        try:
            write_title_countries(db, media_id, media_type, detail, counts=country)
        except Exception as exc:
            country["country_errors"] += 1
            print(f"[BOT] Step 10 {title}: countries failed — {country_failure(exc)}")

    print(f"[BOT] Step 10 done. {reverified} titles re-verified (providers + popularity/status), {step10_missing} flagged missing, {step10_errors} errors.")

    if missing_tmdb_ids:
        reverify_list = [item for item in reverify_list if item["tmdb_id"] not in missing_tmdb_ids]
        print(f"[BOT] Excluded {len(missing_tmdb_ids)} newly-flagged-missing title(s) from Step 11.")

    # ------------------------------------------------------------------ #
    # Step 11 — Update RT scores for movies due for re-verification       #
    # ------------------------------------------------------------------ #
    movies_to_update = [
        item for item in reverify_list
        if item["media_type"] == "movie"
        and item.get("status") not in _PRE_RELEASE_STATUSES
    ]
    print(f"\n[BOT] Step 11: Updating RT scores for {len(movies_to_update)} movies...")

    rt_updated    = 0
    step11_errors = 0
    for item in movies_to_update:
        tmdb_id = item["tmdb_id"]
        title   = item["title"]
        year    = extract_year(item.get("release_date"))

        try:
            current = (
                db.client.table("media")
                .select("rt_score, imdb_id")
                .eq("tmdb_id", tmdb_id)
                .maybe_single()
                .execute()
            )
            current_score = current.data.get("rt_score") if current.data else None
            imdb_id = current.data.get("imdb_id") if current.data else None

            score = omdb.get_rt_score(title=title, year=year, imdb_id=imdb_id)

            # Once the quota guard trips, every further get_rt_score() is a
            # guaranteed None — stop rather than spending the rest of the
            # loop on calls that can't succeed.
            if omdb.quota_exhausted:
                print(f"[BOT] Step 11: OMDb quota exhausted — stopping after {title}.")
                break

            # A real OMDb attempt happened (the quota break above guarantees
            # it), so stamp the RT cursor unconditionally — found or not.
            # Step 11b calls get_movies_missing_rt_score AFTER this loop, so
            # this is what keeps a title just checked here from being looked
            # up a second time tonight on the same quota.
            db.update_rt_last_checked(item["id"])

            if score is not None and score != current_score:
                db.client.table("media").update({"rt_score": score}).eq("tmdb_id", tmdb_id).execute()
                print(f"[BOT] RT score {title}: {score}%")
                rt_updated += 1
        except Exception as exc:
            print(f"[BOT] Step 11 {title}: failed — {exc}")
            step11_errors += 1

    print(f"[BOT] Step 11 done. {rt_updated} RT scores updated, {step11_errors} errors.")

    # ------------------------------------------------------------------ #
    # Step 11b — Retry RT scores for released movies with no score        #
    # ------------------------------------------------------------------ #
    missing_rt = db.get_movies_missing_rt_score(today)
    print(f"\n[BOT] Step 11b: Retrying RT scores for {len(missing_rt)} released movies with no score...")

    rt_recovered   = 0
    step11b_errors = 0
    for item in missing_rt:
        tmdb_id = item["tmdb_id"]
        title   = item["title"]
        year    = extract_year(item.get("release_date"))
        imdb_id = item.get("imdb_id")

        try:
            score = omdb.get_rt_score(title=title, year=year, imdb_id=imdb_id)

            # Break BEFORE the stamp below. A None here caused by an
            # exhausted quota is not a genuine "not found", but the branches
            # below would still stamp rt_last_checked and defer this movie's
            # retry by the full re-check window. Leaving it un-stamped keeps
            # it eligible on the next run.
            if omdb.quota_exhausted:
                print(f"[BOT] Step 11b: OMDb quota exhausted — stopping at {title} (left un-stamped, retries next run).")
                break

            if score is not None:
                db.client.table("media").update({"rt_score": score}).eq("tmdb_id", tmdb_id).execute()
                db.update_rt_last_checked(item["id"])
                print(f"[BOT] Step 11b {title}: found {score}%")
                rt_recovered += 1
            else:
                db.update_rt_last_checked(item["id"])
                print(f"[BOT] Step 11b {title}: still not found")
        except Exception as exc:
            print(f"[BOT] Step 11b {title}: failed — {exc}")
            step11b_errors += 1

    print(f"[BOT] Step 11b done. {rt_recovered} new RT scores found, {step11b_errors} errors.")

    # ------------------------------------------------------------------ #
    # Step 12 — Summary                                                    #
    # ------------------------------------------------------------------ #
    print(f"\n[BOT] Done. {total} new titles added, {skipped} skipped (already exist).")

    # is_in_theatres is now managed by daily_verify.py (runs at 8am UTC)

    # Run-scoped memo for Steps 14/17/17b below. Deliberately NOT wrapped in
    # its own try/except: on failure the assignment never completes, so the
    # id stays absent from the cache, the exception propagates to the
    # calling step's existing per-show handler exactly as a bare
    # tmdb.get_seasons() would, and a later step re-attempts the fetch. A
    # successful empty list IS cached — that's the same value each step
    # would have gotten independently.
    season_cache: dict[int, list] = {}

    def get_seasons_once(tmdb_id: int) -> list:
        """Fetch a show's TMDB season list at most once per run. Steps 14/17/17b
        all need it; a Returning+streamable show otherwise hits /tv/{id} 3×."""
        if tmdb_id not in season_cache:
            season_cache[tmdb_id] = tmdb.get_seasons(tmdb_id=tmdb_id)
        return season_cache[tmdb_id]

    # ------------------------------------------------------------------ #
    # Step 14 — Check for new seasons on Returning Series                 #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 14: Checking for new seasons on Returning Series...")

    # Paginated (see get_returning_series) — a single .execute() here was
    # silently capped at PostgREST's ~1000-row limit, so every returning
    # series past the first 1000 never got checked for a new season.
    MAX_SEASON_CHECKS = int(os.environ.get("MAX_SEASON_CHECKS", "5000"))
    returning_for_seasons = db.get_returning_series(limit=MAX_SEASON_CHECKS)
    if len(returning_for_seasons) == MAX_SEASON_CHECKS:
        print(
            f"[BOT] Step 14: hit MAX_SEASON_CHECKS ceiling ({MAX_SEASON_CHECKS}) — "
            "there may be more returning series than were checked this run; "
            "raise MAX_SEASON_CHECKS if this persists."
        )

    step14_shows_updated = 0
    step14_new_seasons   = 0
    step14_new_episodes  = 0
    step14_errors        = 0

    for show in returning_for_seasons:
        media_id = show["id"]
        tmdb_id  = show["tmdb_id"]
        title    = show["title"]

        # Whole per-show body (fetch + writes) isolated — one show's
        # exception (e.g. a season TMDB no longer has) must not abort the
        # rest of the run.
        try:
            tmdb_seasons = get_seasons_once(tmdb_id)
            if not tmdb_seasons:
                continue

            tmdb_season_numbers = {s["season_number"] for s in tmdb_seasons}

            stored = (
                db.client.table("media_seasons")
                .select("season_number")
                .eq("media_id", media_id)
                .execute()
                .data or []
            )
            stored_season_numbers = {r["season_number"] for r in stored}
            new_season_numbers    = tmdb_season_numbers - stored_season_numbers

            if not new_season_numbers:
                continue

            new_seasons_data = [s for s in tmdb_seasons if s["season_number"] in new_season_numbers]
            season_rows      = db.upsert_seasons(media_id=media_id, seasons=new_seasons_data)
            season_map       = {r["season_number"]: r["id"] for r in season_rows}

            eps_inserted = 0
            for s in new_seasons_data:
                season_id = season_map.get(s["season_number"])
                if not season_id:
                    continue
                # Per-season isolation too — one bad season (e.g. a 404 on
                # its episode list) shouldn't skip this show's other new
                # seasons.
                try:
                    _, episodes = tmdb.get_season_episodes(tmdb_id=tmdb_id, season_number=s["season_number"])
                    eps_inserted += db.upsert_episodes(season_id=season_id, episodes=episodes)
                except Exception as exc:
                    print(f"[BOT] Step 14 {title} season {s['season_number']}: failed — {exc}")
                    step14_errors += 1

            step14_shows_updated += 1
            step14_new_seasons   += len(new_seasons_data)
            step14_new_episodes  += eps_inserted
            print(f"[BOT] Step 14 {title}: {len(new_seasons_data)} new season(s), {eps_inserted} episodes")
        except Exception as exc:
            print(f"[BOT] Step 14 {title}: failed — {exc}")
            step14_errors += 1

    print(
        f"[BOT] Step 14 done. {step14_shows_updated} shows updated, {step14_new_seasons} new seasons, "
        f"{step14_new_episodes} new episodes, {step14_errors} errors."
    )

    # ------------------------------------------------------------------ #
    # Step 17 — Refresh upcoming episode air dates for active series      #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 17: Refreshing episode air dates for active series...")

    # Fetch active TV shows: Returning Series + currently streamable (deduplicated)
    returning_series = (
        db.client.table("media")
        .select("id, tmdb_id, title")
        .eq("media_type", "tv")
        .eq("status", "Returning Series")
        .execute()
        .data or []
    )
    streamable_tv = (
        db.client.table("media")
        .select("id, tmdb_id, title")
        .eq("media_type", "tv")
        .eq("is_streamable_now", True)
        .execute()
        .data or []
    )

    seen_active: set[str] = set()
    active_series: list[dict] = []
    for show in returning_series + streamable_tv:
        if show["id"] not in seen_active:
            seen_active.add(show["id"])
            active_series.append(show)

    active_series = active_series[:50]
    print(f"[BOT] Step 17: {len(active_series)} active series queued.")

    step17_series   = 0
    step17_episodes = 0
    step17_errors   = 0

    for show in active_series:
        media_id = show["id"]
        tmdb_id  = show["tmdb_id"]
        title    = show["title"]

        # Whole per-show body (fetch + writes) isolated — one show's
        # exception must not abort the rest of the run.
        try:
            # Find the latest season stored in our DB for this show
            latest = (
                db.client.table("media_seasons")
                .select("id, season_number")
                .eq("media_id", media_id)
                .order("season_number", desc=True)
                .limit(1)
                .execute()
                .data
            )
            if not latest:
                continue

            season_id     = latest[0]["id"]
            season_number = latest[0]["season_number"]

            # Confirm this season still exists on TMDB before fetching its
            # episodes — our stored "latest" season number can go stale
            # (renumbered/removed seasons) and 404 on the season
            # sub-resource even though the show itself is still valid, per
            # TMDB's own current listing rather than blindly trusting what
            # we last stored.
            tmdb_seasons = get_seasons_once(tmdb_id)
            if not any(s["season_number"] == season_number for s in tmdb_seasons):
                continue

            # Index current episodes by episode_number for fast lookup
            current_eps: dict[int, dict] = {
                row["episode_number"]: row
                for row in (
                    db.client.table("media_episodes")
                    .select("id, episode_number, air_date")
                    .eq("season_id", season_id)
                    .execute()
                    .data or []
                )
            }

            _, fresh_eps = tmdb.get_season_episodes(tmdb_id=tmdb_id, season_number=season_number)

            updated = 0
            for ep in fresh_eps:
                ep_num   = ep.get("episode_number")
                new_date = ep.get("air_date")
                existing = current_eps.get(ep_num)

                if existing is None:
                    db.upsert_episodes(season_id=season_id, episodes=[ep])
                    updated += 1
                elif existing["air_date"] != new_date:
                    db.client.table("media_episodes").update({"air_date": new_date}).eq("id", existing["id"]).execute()
                    updated += 1

            step17_episodes += updated
            step17_series   += 1
            if updated:
                print(f"[BOT] Step 17 {title}: {updated} episode date(s) refreshed (season {season_number})")
        except Exception as exc:
            print(f"[BOT] Step 17 {title}: failed — {exc}")
            step17_errors += 1

    print(f"[BOT] Step 17 done. {step17_series} series processed, {step17_episodes} episode dates updated, {step17_errors} errors.")

    # ------------------------------------------------------------------ #
    # Step 17b — Insert new episodes for active series                    #
    # ------------------------------------------------------------------ #
    print("\n[BOT] Step 17b: Checking for new episodes on active series...")

    # Reuse active_series (Returning Series + streamable, deduped, capped at 50)
    step17b_checked  = 0
    step17b_episodes = 0
    step17b_errors   = 0

    for show in active_series:
        media_id = show["id"]
        tmdb_id  = show["tmdb_id"]
        title    = show["title"]

        # Whole per-show body (fetch + writes) isolated — one show's
        # exception must not abort the rest of the run.
        try:
            # Find the latest season stored in our DB for this show
            latest = (
                db.client.table("media_seasons")
                .select("id, season_number")
                .eq("media_id", media_id)
                .order("season_number", desc=True)
                .limit(1)
                .execute()
                .data
            )
            if not latest:
                continue

            season_id     = latest[0]["id"]
            season_number = latest[0]["season_number"]
            step17b_checked += 1

            tmdb_seasons = get_seasons_once(tmdb_id)
            tmdb_season = next((s for s in tmdb_seasons if s["season_number"] == season_number), None)
            if not tmdb_season:
                continue

            tmdb_episode_count = tmdb_season.get("episode_count") or 0

            stored_eps = (
                db.client.table("media_episodes")
                .select("episode_number")
                .eq("season_id", season_id)
                .execute()
                .data or []
            )

            if tmdb_episode_count <= len(stored_eps):
                continue

            _, fresh_eps = tmdb.get_season_episodes(tmdb_id=tmdb_id, season_number=season_number)

            existing_nums = {row["episode_number"] for row in stored_eps}
            new_eps = [ep for ep in fresh_eps if ep.get("episode_number") not in existing_nums]

            if new_eps:
                n = db.upsert_episodes(season_id=season_id, episodes=new_eps)
                step17b_episodes += n
                print(f"[BOT] Step 17b {title}: {n} new episode(s) inserted (season {season_number})")
        except Exception as exc:
            print(f"[BOT] Step 17b {title}: failed — {exc}")
            step17b_errors += 1

    print(f"[BOT] Step 17b done. {step17b_checked} series checked, {step17b_episodes} new episodes inserted, {step17b_errors} errors.")

    # Last write of the run: every media row above has landed, so the views
    # are rebuilt from a complete picture rather than a half-ingested one.
    refresh_materialized_caches()

    # ------------------------------------------------------------------ #
    # End-of-run summary — always reached: every per-item loop above      #
    # isolates its own exceptions rather than propagating them, so a      #
    # single bad title/show/season can never prevent this from printing. #
    # ------------------------------------------------------------------ #
    total_errors = (
        step9_failed + step10_errors + step11_errors
        + step11b_errors + step14_errors + step17_errors + step17b_errors
    )
    print(
        f"\n[BOT] SUMMARY discovered={len(combined)} new_inserted={step9_inserted} "
        f"reverified={reverified} enriched={rt_updated + rt_recovered} errors={total_errors} "
        f"dedup_cross_type={len(dedup_cross_type)} skipped_other_type={skipped_other_type} "
        f"cross_type_collisions={cross_type_collisions} "
        f"release_date_rows={regional['release_date_rows']} certification_rows={regional['certification_rows']} "
        f"regional_errors={regional_errors} "
        f"translation_rows={translation['translation_rows']} translation_errors={translation['translation_errors']} "
        f"translation_payload_missing={translation['translation_payload_missing']}"
    )
    # B5.14: on a line of its own, so that the SUMMARY keeps its keys.
    print(dropped_providers_line("BOT", dropped_providers))
    # B5.16: the 14-day rule's counts, on a line of their own for the same
    # reason. payload_missing should be near 0: a high count means TMDb is not
    # answering watch/providers as {"results": {...}} and the rule is inert.
    print(empty_providers.line())
    # B5.15: the countries' counts, on a line of their own for the same reason.
    print(f"[BOT] COUNTRIES country_rows={country['country_rows']} country_errors={country['country_errors']}")


# The end-of-run refresh, of the nightly bot and, since B5.13, of the
# enrichment (bot/enrich_new_titles.py): one step per DB function, run in
# this order.
#
# FUNCTIONS, NOT VIEWS. Which materialized views get rebuilt, and in what
# order, is owned by these SQL functions — the same ones pg_cron runs every
# 6 h. A new view goes inside one of them, not into this list.
_REFRESH_STEPS = (
    ("Explore + Popular", "select public.refresh_media_explore_universe()"),
    ("Home rails", "select public.refresh_home_rail_universes()"),
    # B5.13: the two functions pg_cron also runs since 14/12, after the first
    # two, in its order: the universe of Explore's platform chips, and the
    # alphabet's order with, since the catalogue's floor, media_catalogue (the
    # docstring below says who reads it).
    ("Platforms", "select public.refresh_media_platform_universe()"),
    ("Title order", "select public.refresh_media_title_order()"),
)


def refresh_materialized_caches() -> None:
    """Rebuild the app's read-path materialized views from this run's rows.

    THE ORDER LIVES IN THE DATABASE, NOT HERE. Four SQL functions own it,
    in _REFRESH_STEPS' order, which is pg_cron's:
      - public.refresh_media_explore_universe(): media_explore_universe, then
        media_popular_cache, which is built from it — refreshing the cache on
        its own would re-rank a stale universe.
      - public.refresh_home_rail_universes(): media_new_at_home_universe, then
        media_coming_soon_universe.
      - public.refresh_media_platform_universe() (B5.13):
        media_platform_universe, one row per title on any of Explore's
        platform chips, which get_media_on_platforms reads joined, since the
        catalogue's floor (15/12, migration 20261215041611), with
        media_catalogue.
      - public.refresh_media_title_order() (B5.13): media_title_order, the
        store of every title's place in the alphabet, then, since the floor,
        media_catalogue, which reads it: the titles that deserve the
        catalogue and have a cover. Three server functions read
        media_catalogue: get_media_by_title (A to Z), get_media_on_platforms
        (a platform chosen) and get_media_catalogue (date or score, no
        platform). A build of the app shows what they answer for the sorts
        it asks them for, and nothing here depends on which build that is.
        A new cover reaches what they answer only once this step has run.
    pg_cron runs all four every 6 h, at :17, :29, :41 and :53. Two callers
    run them too, so the app sees a run's rows now instead of at the next
    tick: the nightly bot, straight after its ingest, and since B5.13 the
    enrichment (bot/enrich_new_titles.py), after its SUMMARY, so the
    covers it gave reach the views.
    To add or reorder a view, change those functions: this list only names
    them, so the bot and pg_cron always rebuild the same views in the same
    order.

    CONCURRENTLY RUNS FINE INSIDE THEM. Unlike CREATE INDEX CONCURRENTLY,
    REFRESH MATERIALIZED VIEW CONCURRENTLY is allowed inside a transaction
    block, so a PL/pgSQL body can issue it. The two of B5.13 do, for each of
    their views (their migrations, 20261214163451 and 20261214225056, and the
    floor's for media_catalogue), and their pg_cron runs succeed. Readers are
    not blocked while a view rebuilds.

    WHY A DIRECT CONNECTION AND NOT db.client.rpc(). The functions are
    executable as postgres — the role DATABASE_URL connects as (the two of
    B5.13 are SECURITY DEFINER, owned by postgres, executable by postgres
    and service_role only, by their migrations). The
    PostgREST roles behind SUPABASE_KEY are not the path: EXECUTE on
    refresh_home_rail_universes is not granted to service_role, and PostgREST
    sessions carry an 8 s statement_timeout that a full refresh can exceed.
    Hence psycopg.

    OPTIONAL BY DESIGN. DATABASE_URL is not in load_env()'s required list. A
    deployment without the secret skips the refresh and says so, exactly like
    a failed one — the views keep their data until pg_cron's next run, which
    is harmless. Adding it to `required` would make every such deployment
    exit(1) before ingesting anything, trading a whole run for a cache.

    A FAILURE NEVER FAILS THE RUN. Everything above this point has already
    been written; refusing to finish over a stale cache would throw away a
    good ingest.
    """
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        print("[BOT] Materialized caches: DATABASE_URL not set — refresh skipped.")
        return

    try:
        import psycopg
    except Exception as exc:
        print(f"[BOT] Materialized caches: psycopg unavailable — {exc}. Skipped.")
        return

    try:
        # autocommit=True is load-bearing, not tidiness: each function call
        # commits on its own. Otherwise psycopg wraps every step in one
        # implicit transaction — a failed step would abort it and take
        # every later one down with it, which is exactly what the per-step
        # isolation below exists to prevent.
        #
        # ONE CONNECTION, EVERY STEP. Opening another would only add a
        # handshake; the steps are sequential either way.
        with psycopg.connect(dsn, autocommit=True) as conn:
            for label, statement in _REFRESH_STEPS:
                started = time.monotonic()
                try:
                    with conn.cursor() as cur:
                        # The statement is a module constant, never input.
                        cur.execute(statement)
                    elapsed = time.monotonic() - started
                    print(f"[BOT] {label} refreshed in {elapsed:.1f}s.")
                except Exception as exc:
                    # PER STEP, NOT PER RUN. One stale view must not cost the
                    # others their refresh — they are independent, and the
                    # failure modes that hit one (a lock, a bad definition) do
                    # not imply the others.
                    #
                    # str(exc) is safe here, unlike on connect below: the DSN
                    # was parsed and the connection is up, so the message is
                    # the server's error or a connection-state one ("server
                    # closed the connection unexpectedly") — neither quotes
                    # the conninfo.
                    elapsed = time.monotonic() - started
                    print(
                        f"[BOT] {label} refresh FAILED after "
                        f"{elapsed:.1f}s — {exc}. Previous data kept."
                    )
    except Exception as exc:
        # Connecting failed, so no step ran (or, rarely, closing the
        # connection failed after every step had).
        #
        # THE CLASS NAME ONLY, NEVER str(exc). On a malformed DSN psycopg
        # quotes the offending part of it back — password included — and this
        # repo's Actions logs are public. GitHub masks a secret's exact value,
        # not a fragment of it, so the message itself must never be printed.
        print(
            f"[BOT] Materialized caches: connection FAILED — "
            f"{type(exc).__name__}. Refresh skipped."
        )


if __name__ == "__main__":
    main()
