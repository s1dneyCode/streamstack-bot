"""
Daily /changes sync: catches new titles between nightly bot runs by walking
TMDB's /movie/changes and /tv/changes feeds — the same feed TMDB itself
recommends for staying in sync without re-crawling the whole catalog.

Window: since the last successful run (last_synced_at, persisted in
bot_state), defaulting to 24h if no prior run is recorded. If a run was
missed and more than TMDB's 14-day max has elapsed, the window is capped at
14 days — TMDB simply won't report changes further back than that.

Changed ids are batch-checked against the DB first, then split two ways:

  Ids NOT already in our DB — candidates for a bare-row insert, each asked
  with ONE detail call that carries append_to_response=watch/providers
  (B5.13), so the door below costs no request of its own:
  - 404 → never existed in our DB and already gone from TMDB. Nothing to do.
  - Admitted by the catalogue's door (bot/filters.py) → bare-row insert
    (enriched_at NULL; enrich_new_titles.py fills in the rest once its
    queue serves the row: since the catalogue's floor, 15/12, a row that
    deserves the catalogue or that somebody keeps), then, since B5.14, the
    title's providers from the same appended payload, admitted on an "ask"
    or not, with no request added: write_entrance_providers, through
    record_providers, the refresh's own write (the names in
    ALLOWED_PROVIDERS, the streaming_availability rows, is_streamable_now
    from the US flatrate list, then the stamp of the check). A write that
    fails is that title's line and a count on the ENTRANCE_PROVIDERS line,
    printed after the SUMMARY; the insert stands. The names the entrances
    and the refresh leave out are counted, and the DROPPED_PROVIDERS line
    after that one names the most dropped (B5.14). The door's first
    step reads the detail alone; only an "ask" reads the appended
    providers, and a provider counts only when the app carries it: its
    name, whole, in ALLOWED_PROVIDERS (B5.13.1).
  - Refused by the door → not inserted, counted in door_rejected.
  - A detail that answered without watch/providers, for a title that must
    ask → not inserted, counted in errors (never a rejection), and not
    fetched again.

  Ids we ALREADY have — refreshed in place from one appended detail call
  (append_to_response=watch/providers, plus since B5.11 release_dates for a
  movie or content_ratings for a show: the eight countries' release dates and
  certifications, written best-effort; and since B5.12 translations, last: the
  Spanish title and synopsis, written best-effort), capped at MAX_EXISTING_REFRESH
  (default 2000) per run. This is what keeps a title's mutable fields from
  freezing at whatever they were on the day it was first ingested:
  popularity/popularity_score, tmdb_score, vote_count, status, overview,
  genres (and the derived is_documentary), runtime (movies), plus its
  streaming providers and is_streamable_now. A 404 here soft-flags
  tmdb_missing_at.

  A successful refresh also stamps streaming_last_checked, so main.py's
  Step 10 doesn't re-fetch the same title within its window. Titles that
  404'd (already soft-flagged) or errored are left un-stamped. This is safe
  only because RT retry runs off its own rt_last_checked cursor — while the
  two shared one column, stamping here evicted titles from the RT-retry
  queue that this script has no OMDb client to serve.

  release_date is deliberately NOT touched: media.release_date is the
  earliest *worldwide* date derived from /movie/{id}/release_dates (see
  main.py Step 9), not the base detail payload's value — writing it through
  would revert it.

TMDB-side deletions are caught in several places: the refresh branch above,
main.py's Step 10 weekly provider re-verify, and enrich_new_titles.py's
Step 0 base detail check for anything not yet enriched that its queue
serves (since the catalogue's floor, 15/12, not every such row).

Run via:
    python -m bot.sync_changes
"""

import os
import sys
from datetime import datetime, timedelta, timezone
from itertools import zip_longest

import requests

from .tmdb import TmdbClient, has_translations, regional_append
from .supabase_client import (SupabaseClient, compute_popularity_score, ALLOWED_PROVIDERS, regional_failure,
                              translation_failure, write_regional_info, write_title_translations,
                              count_dropped_providers, dropped_providers_line, country_failure,
                              write_title_countries, EmptyProviders)
from .filters import DOOR_ADMIT, DOOR_ASK, DOOR_REJECT, build_bare_media_record, door_admits_on_providers, door_verdict

DEFAULT_WINDOW_HOURS = 24
MAX_WINDOW_DAYS = 14
DEFAULT_MAX_EXISTING_REFRESH = 2000


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[CHANGES] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def record_providers(db: SupabaseClient, media_id, providers: dict, dropped: dict) -> tuple[bool, bool]:
    """
    A title's providers, written as the refresh below writes them; since B5.14
    the two entrances (the new ids below, and coverage_sweep.py) write theirs
    through it too, so the two cannot drift apart.

    *providers* is TmdbClient.get_watch_providers' shape, {region: {kind:
    [name, ...]}}. The names kept are the ones in ALLOWED_PROVIDERS, whole;
    when any is kept, the title's streaming_availability rows are reconciled
    with them (sync_streaming_providers). Returns (has_providers,
    is_streamable): whether a name was kept, and whether one is under the US
    flatrate list, the rule is_streamable_now follows. The caller writes the
    flag and stamps the check; nothing here does. Since B5.14 every name left
    out is counted in *dropped* (count_dropped_providers), the run's
    DROPPED_PROVIDERS line.
    """
    count_dropped_providers(providers, dropped)
    providers = {
        region: {kind: [p for p in names if p in ALLOWED_PROVIDERS] for kind, names in kinds.items()}
        for region, kinds in providers.items()
    }

    has_providers = any(names for kinds in providers.values() for names in kinds.values())
    is_streamable = False
    if has_providers:
        is_streamable = bool(providers.get("US", {}).get("flatrate"))
        db.sync_streaming_providers(media_id=media_id, providers=providers)
    return has_providers, is_streamable


def write_entrance_providers(db: SupabaseClient, media_id, providers: dict, dropped: dict) -> bool:
    """
    An entrance's provider write (B5.14), for a title it has just inserted:
    record_providers, then is_streamable_now when a name was kept, then the
    stamp of the check (streaming_last_checked), in the refresh's order and
    with the refresh's rules. Returns whether a name was kept. A failure
    raises before the stamp; the caller counts it, and the insert stands.
    *dropped* is record_providers' count of the names left out.
    """
    has_providers, is_streamable = record_providers(db, media_id, providers, dropped)
    if has_providers:
        db.client.table("media").update({"is_streamable_now": is_streamable}).eq("id", media_id).execute()
    db.update_streaming_last_checked(media_id)
    return has_providers


def _compute_window(db: SupabaseClient, now: datetime) -> tuple[datetime, str, str]:
    """
    Return (window_start, start_date, end_date) — window_start is the precise
    timestamp used to persist last_synced_at; start_date/end_date are the
    YYYY-MM-DD strings TMDB's /changes endpoints require (date granularity
    only, so a run partway through window_start's day re-covers that whole
    day — harmless, since re-processing an id is idempotent).
    """
    try:
        last_synced_raw = db.get_bot_state("last_synced_at")
    except Exception as exc:
        print(f"[CHANGES] WARNING: failed to read last_synced_at ({exc}) — defaulting to {DEFAULT_WINDOW_HOURS}h window.")
        last_synced_raw = None

    last_synced = None
    if last_synced_raw:
        try:
            last_synced = datetime.fromisoformat(last_synced_raw)
        except ValueError:
            print(f"[CHANGES] WARNING: could not parse stored last_synced_at={last_synced_raw!r} — defaulting to {DEFAULT_WINDOW_HOURS}h window.")

    if last_synced is None:
        window_start = now - timedelta(hours=DEFAULT_WINDOW_HOURS)
        print(f"[CHANGES] No prior last_synced_at — using default {DEFAULT_WINDOW_HOURS}h window.")
    else:
        window_start = last_synced
        cap = now - timedelta(days=MAX_WINDOW_DAYS)
        if window_start < cap:
            missed_days = (now - window_start).days
            print(f"[CHANGES] Last sync was {missed_days} day(s) ago — widening window, capped at TMDB's {MAX_WINDOW_DAYS}-day max.")
            window_start = cap

    return window_start, window_start.date().isoformat(), now.date().isoformat()


def main() -> None:
    print("[CHANGES] Starting daily /changes sync...")
    config = load_env()

    db   = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])

    now = datetime.now(timezone.utc)
    window_start, start_date, end_date = _compute_window(db, now)
    print(f"[CHANGES] Window: {start_date} to {end_date} (start_date={window_start.isoformat()}).")

    try:
        movie_ids = tmdb.get_movie_changes(start_date, end_date)
    except Exception as exc:
        print(f"[CHANGES] ERROR: failed to fetch /movie/changes: {exc}")
        movie_ids = []

    try:
        tv_ids = tmdb.get_tv_changes(start_date, end_date)
    except Exception as exc:
        print(f"[CHANGES] ERROR: failed to fetch /tv/changes: {exc}")
        tv_ids = []

    changed = [(tmdb_id, "movie") for tmdb_id in movie_ids] + [(tmdb_id, "tv") for tmdb_id in tv_ids]
    checked = len(changed)
    print(f"[CHANGES] {len(movie_ids)} changed movie id(s), {len(tv_ids)} changed tv id(s) — {checked} total.")

    # get_catalog_tmdb_index (rather than get_media_ids_by_tmdb_ids) because
    # the refresh branch below needs each row's media_type as well as its id —
    # see the media_type guard there. The new-candidate partition only does a
    # key-membership test, so it behaves identically either way.
    existing_map = db.get_catalog_tmdb_index([tmdb_id for tmdb_id, _ in changed]) if changed else {}
    new_candidates = [(tmdb_id, media_type) for tmdb_id, media_type in changed if tmdb_id not in existing_map]
    existing_candidates = [(tmdb_id, mt) for (tmdb_id, mt) in changed if tmdb_id in existing_map]
    skipped_existing = checked - len(new_candidates)

    raw_cap = os.environ.get("MAX_EXISTING_REFRESH")
    try:
        max_existing_refresh = int(raw_cap) if raw_cap else DEFAULT_MAX_EXISTING_REFRESH
    except ValueError:
        print(f"[CHANGES] WARNING: MAX_EXISTING_REFRESH={raw_cap!r} is not an integer — using {DEFAULT_MAX_EXISTING_REFRESH}.")
        max_existing_refresh = DEFAULT_MAX_EXISTING_REFRESH
    if max_existing_refresh < 0:
        # A negative value would become a Python negative slice and refresh
        # nearly EVERYTHING — the opposite of a cap.
        print(f"[CHANGES] WARNING: MAX_EXISTING_REFRESH={max_existing_refresh} is negative — using {DEFAULT_MAX_EXISTING_REFRESH}.")
        max_existing_refresh = DEFAULT_MAX_EXISTING_REFRESH

    # `changed` is built movies-then-tv, so a plain head slice would drop
    # from the tv tail — deterministically, the same way every run, meaning
    # no tv title would EVER be refreshed once movie changes alone fill the
    # cap. Interleave the two so the cap samples both types proportionally.
    cap_dropped = 0
    if len(existing_candidates) > max_existing_refresh:
        movie_side = [c for c in existing_candidates if c[1] == "movie"]
        tv_side    = [c for c in existing_candidates if c[1] == "tv"]
        interleaved: list[tuple[int, str]] = []
        for a, b in zip_longest(movie_side, tv_side):
            if a is not None:
                interleaved.append(a)
            if b is not None:
                interleaved.append(b)
        cap_dropped = len(existing_candidates) - max_existing_refresh
        existing_candidates = interleaved[:max_existing_refresh]
        print(
            f"[CHANGES] {cap_dropped} existing changed title(s) over the "
            f"MAX_EXISTING_REFRESH={max_existing_refresh} cap — NOT refreshed this run "
            f"(movies/tv interleaved before slicing so neither type is starved); "
            f"main.py's Step 10 reaches one only when its re-check buckets "
            f"(get_titles_to_reverify) bring it due, and never rewrites its overview, "
            f"genres or is_documentary."
        )

    print(
        f"[CHANGES] {skipped_existing} already in DB ({len(existing_candidates)} to refresh). "
        f"{len(new_candidates)} new candidate(s) to check."
    )

    new_inserted  = 0
    door_rejected = 0
    errors        = 0
    # B5.14: the providers each inserted title gets (its ENTRANCE_PROVIDERS line).
    entrance_recorded       = 0
    entrance_with_platforms = 0
    entrance_errors         = 0
    # B5.14: the names the entrances and the refresh below leave out for not
    # being in ALLOWED_PROVIDERS (record_providers counts them; the
    # DROPPED_PROVIDERS line after the SUMMARY names the most dropped).
    dropped_providers: dict[str, int] = {}

    for tmdb_id, media_type in new_candidates:
        try:
            # B5.13: the ONE detail call carries watch/providers, so the door's
            # second step below costs no request of its own.
            detail = tmdb._get(f"/{media_type}/{tmdb_id}", params={"append_to_response": "watch/providers"})
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status == 404:
                # Never existed in our DB and already gone from TMDB — nothing to do.
                continue
            print(f"[CHANGES]   {media_type}/{tmdb_id}: fetch failed ({status}) — {exc}")
            errors += 1
            continue
        except Exception as exc:
            print(f"[CHANGES]   {media_type}/{tmdb_id}: fetch failed — {exc}")
            errors += 1
            continue

        try:
            # B5.13: the catalogue's door (bot/filters.py) in place of the
            # permissive bar: a new title enters only if the app would show it.
            # The first step reads the detail alone; an "ask" reads the
            # providers the same call appended. A detail that answered without
            # them is this title's error, never a rejection, and is not fetched
            # again.
            providers = None
            verdict = door_verdict(detail)
            if verdict == DOOR_ASK:
                raw_providers = detail.get("watch/providers")
                if not isinstance(raw_providers, dict):
                    print(f"[CHANGES]   {media_type}/{tmdb_id}: the detail answered without watch/providers; "
                          f"counted in errors, not as a rejection.")
                    errors += 1
                    continue
                providers = tmdb.get_watch_providers(tmdb_id=tmdb_id, media_type=media_type, data=raw_providers)
                verdict = DOOR_ADMIT if door_admits_on_providers(providers) else DOOR_REJECT
            if verdict != DOOR_ADMIT:
                door_rejected += 1
                continue

            title = detail.get("title") or detail.get("name")
            media_record = build_bare_media_record(
                tmdb_id=tmdb_id,
                media_type=media_type,
                title=title,
                overview=detail.get("overview"),
                poster_path=detail.get("poster_path"),
                release_date=detail.get("release_date") or detail.get("first_air_date"),
                original_language=detail.get("original_language"),
                vote_average=detail.get("vote_average"),
                vote_count=detail.get("vote_count"),
                popularity=detail.get("popularity"),
                genres=[g["name"] for g in detail.get("genres", []) if g.get("name")],
                imdb_id=detail.get("imdb_id"),
                status=detail.get("status"),
            )

            row_id = db.upsert_media(media_record)
            if row_id:
                new_inserted += 1
                print(f"[CHANGES]   {media_type}/{tmdb_id}: inserted bare row — {title!r}")
                # B5.14: every inserted title, admitted on an ask or not, gets
                # its providers from the payload this one detail call carried
                # (no request: `or {}` keeps get_watch_providers from asking),
                # through the refresh's own write. A failure is this title's
                # line and a count, and the insert stands.
                try:
                    if providers is None:
                        providers = tmdb.get_watch_providers(tmdb_id=tmdb_id, media_type=media_type,
                                                             data=detail.get("watch/providers") or {})
                    if write_entrance_providers(db, row_id, providers, dropped_providers):
                        entrance_with_platforms += 1
                    entrance_recorded += 1
                except Exception as exc:
                    entrance_errors += 1
                    print(f"[CHANGES]   {media_type}/{tmdb_id}: inserted, but its providers were not written — "
                          f"{type(exc).__name__}: {exc}")
            else:
                errors += 1
        except Exception as exc:
            print(f"[CHANGES]   {media_type}/{tmdb_id}: processing failed — {exc}")
            errors += 1

    # ------------------------------------------------------------------ #
    # Refresh existing changed titles                                     #
    # ------------------------------------------------------------------ #
    # One appended detail call per title covers both the mutable scalar
    # fields and watch/providers — the same shape main.py's merged Step 10
    # uses. Without this, everything below stays frozen at whatever it was
    # when the title was first ingested.
    print(f"\n[CHANGES] Refreshing {len(existing_candidates)} existing changed title(s)...")

    refreshed        = 0
    refresh_missing  = 0
    refresh_errors   = 0
    type_mismatches  = 0
    # B5.11: the eight countries' release dates and certifications, from the
    # payload the refresh's call appends — best-effort, counted in the SUMMARY.
    regional         = {"release_date_rows": 0, "certification_rows": 0}
    regional_errors  = 0
    # B5.12: the Spanish title and synopsis, from the same call (`translations`
    # appended last) — best-effort, counted in the SUMMARY.
    translation      = {"translation_rows": 0, "translation_errors": 0, "translation_payload_missing": 0}
    # B5.15: the title's countries, top-level fields of the same answer —
    # best-effort, counted on the COUNTRIES line after the SUMMARY.
    country          = {"country_rows": 0, "country_errors": 0}
    # B5.16: a title TMDb has listed no platform for since 14 days ago loses its
    # rows (supabase_client.EmptyProviders, shared with the nightly's Step 10);
    # its counts go on the EMPTY_PROVIDERS line after the SUMMARY.
    empty_providers  = EmptyProviders("CHANGES")

    for tmdb_id, media_type in existing_candidates:
        entry = existing_map[tmdb_id]
        media_id = entry["id"]

        # TMDB's movie and tv id spaces are independent, so a numeric
        # collision is possible and existing_map is keyed by tmdb_id alone.
        # Refuse to write a movie's payload onto a tv row (or vice versa)
        # rather than silently corrupting it — this branch WRITES, unlike
        # the new-candidate partition above which only reads the key.
        if entry["media_type"] != media_type:
            type_mismatches += 1
            continue

        try:
            detail = tmdb._get(f"/{media_type}/{tmdb_id}",
                               params={"append_to_response":
                                       f"watch/providers,{regional_append(media_type)},translations"})
        except requests.HTTPError as exc:
            http_status = exc.response.status_code if exc.response is not None else None
            if http_status == 404:
                db.set_tmdb_missing(media_id)
                refresh_missing += 1
                print(f"[CHANGES]   {media_type}/{tmdb_id}: 404 — removed from TMDB, flagged tmdb_missing_at.")
                continue
            print(f"[CHANGES]   {media_type}/{tmdb_id}: refresh fetch failed ({http_status}) — {exc}")
            refresh_errors += 1
            continue
        except Exception as exc:
            print(f"[CHANGES]   {media_type}/{tmdb_id}: refresh fetch failed — {exc}")
            refresh_errors += 1
            continue

        try:
            raw_providers = detail.get("watch/providers") or {}
            providers = tmdb.get_watch_providers(tmdb_id=tmdb_id, media_type=media_type, data=raw_providers)
            # The names kept, the rows and the flag's rule: record_providers,
            # the one write the entrances share since B5.14.
            has_providers, is_streamable = record_providers(db, media_id, providers, dropped_providers)

            popularity   = detail.get("popularity")
            tmdb_score   = round((detail.get("vote_average") or 0) * 10)
            vote_count   = detail.get("vote_count")
            status       = detail.get("status")
            overview     = detail.get("overview")
            genres       = [g["name"] for g in detail.get("genres", []) if g.get("name")]
            runtime      = detail.get("runtime") if media_type == "movie" else None

            # is_documentary is DERIVED from the genre ids, not stored by
            # TMDB — recompute it whenever genres are refreshed below, or
            # the two columns drift permanently out of sync (this branch is
            # the only thing that mutates genres on an existing row).
            is_documentary = 99 in [g.get("id") for g in detail.get("genres", [])]

            # Read-only here: fed to compute_popularity_score but NEVER
            # written back. media.release_date is the earliest *worldwide*
            # date the pipeline derives from /movie/{id}/release_dates (see
            # main.py Step 9's get_movie_release_dates call); the base
            # detail payload's release_date is a different, less-precise
            # value, so writing it through would silently revert that.
            # main.py's Step 10 omits it for exactly this reason.
            release_date = detail.get("release_date") or detail.get("first_air_date")

            # rt_score isn't in the TMDB payload — everything else fed to
            # compute_popularity_score comes fresh from *detail*. Since B5.16
            # the same ONE read brings what the 14-day rule needs.
            row = empty_providers.read(db, media_id)
            rt_score = row.get("rt_score")

            popularity_score = compute_popularity_score(
                popularity or 0.0,
                tmdb_score,
                rt_score,
                vote_count,
                release_date=release_date,
            )

            # Sparse payload. Numeric fields are gated on `is not None`;
            # overview/genres/status are gated on truthiness too, since
            # TMDB returning "" or [] for those means "nothing to say", not
            # "this title genuinely has no overview" — writing the empty
            # value through would erase good existing data.
            #
            # release_date is deliberately NOT written here — see above.
            media_update: dict = {"tmdb_score": tmdb_score}
            if has_providers:
                media_update["is_streamable_now"] = is_streamable
            # popularity and popularity_score move together or not at all —
            # writing a score derived from a fallback 0.0 while leaving the
            # popularity column at its old value would make the two columns
            # disagree about the same title.
            if popularity is not None:
                media_update["popularity"] = popularity
                media_update["popularity_score"] = popularity_score
            if vote_count is not None:
                media_update["vote_count"] = vote_count
            if runtime is not None:
                media_update["runtime"] = runtime
            if status:
                media_update["status"] = status
            if overview:
                media_update["overview"] = overview
            if genres:
                media_update["genres"] = genres
                media_update["is_documentary"] = is_documentary
            # B5.16: the mark, its clearing, or the expiry (its delete first, and
            # its own line; a delete that raises is this title's error below: no
            # update, no stamp).
            empty_providers.apply(db, media_id, row, detail=detail, has_providers=has_providers, now=now,
                                  media_update=media_update,
                                  who=f"{detail.get('title') or detail.get('name') or '?'} ({media_type}/{tmdb_id})")

            db.client.table("media").update(media_update).eq("id", media_id).execute()
            # A genuine provider re-check just happened, so stamp the
            # streaming cursor — this is what stops main.py's Step 10 from
            # re-fetching the same title again within its window. Safe now
            # that RT retry runs off its own rt_last_checked cursor; while
            # the two shared one column, stamping here evicted titles from
            # the RT-retry queue that this script has no OMDb client to
            # serve. Only reached on the success path: a 404 continues above
            # (already soft-flagged via set_tmdb_missing) and an error falls
            # to the except below, so neither gets stamped.
            db.update_streaming_last_checked(media_id)
            refreshed += 1
        except Exception as exc:
            print(f"[CHANGES]   {media_type}/{tmdb_id}: refresh failed — {exc}")
            refresh_errors += 1

        # B5.11: the eight countries from the payload the same call appended —
        # on its own, whatever became of the refresh above; a failure is one
        # line and a count, never the title's.
        try:
            write_regional_info(db, media_id, media_type, detail.get(regional_append(media_type)),
                                counts=regional)
        except Exception as exc:
            regional_errors += 1
            print(f"[CHANGES]   {media_type}/{tmdb_id}: regional release dates/certifications failed — "
                  f"{regional_failure(exc)}")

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
                print(f"[CHANGES]   {media_type}/{tmdb_id}: translations failed — {translation_failure(exc)}")

        # B5.15: the title's countries from the same answer — on its own,
        # whatever became of the writes above; a failure is one line and a
        # count, never the title's.
        try:
            write_title_countries(db, media_id, media_type, detail, counts=country)
        except Exception as exc:
            country["country_errors"] += 1
            print(f"[CHANGES]   {media_type}/{tmdb_id}: countries failed — {country_failure(exc)}")

    print(
        f"[CHANGES] Refresh done. {refreshed} refreshed, {refresh_missing} flagged missing, "
        f"{type_mismatches} skipped (media_type mismatch), {refresh_errors} errors."
    )

    try:
        db.set_bot_state("last_synced_at", now.isoformat())
    except Exception as exc:
        print(f"[CHANGES] WARNING: failed to persist last_synced_at — next run will re-widen the window: {exc}")

    print(
        f"\n[CHANGES] SUMMARY checked={checked} skipped_existing={skipped_existing} "
        f"new_inserted={new_inserted} door_rejected={door_rejected} errors={errors} "
        f"refreshed={refreshed} refresh_missing={refresh_missing} refresh_errors={refresh_errors} "
        f"refresh_type_mismatches={type_mismatches} refresh_cap_dropped={cap_dropped} "
        f"release_date_rows={regional['release_date_rows']} certification_rows={regional['certification_rows']} "
        f"regional_errors={regional_errors} "
        f"translation_rows={translation['translation_rows']} translation_errors={translation['translation_errors']} "
        f"translation_payload_missing={translation['translation_payload_missing']}"
    )
    # B5.14: the entrance's provider write, on a line of its own so that the
    # SUMMARY keeps its keys: titles written and stamped, those with a name kept,
    # and those whose write failed.
    print(f"[CHANGES] ENTRANCE_PROVIDERS recorded={entrance_recorded} with_platforms={entrance_with_platforms} "
          f"errors={entrance_errors}")
    print(dropped_providers_line("CHANGES", dropped_providers))
    # B5.16: the 14-day rule's counts, on a line of their own for the same
    # reason. payload_missing should be near 0: a high count means TMDb is not
    # answering watch/providers as {"results": {...}} and the rule is inert.
    print(empty_providers.line())
    # B5.15: the refresh's countries, on a line of their own for the same reason.
    print(f"[CHANGES] COUNTRIES country_rows={country['country_rows']} country_errors={country['country_errors']}")


if __name__ == "__main__":
    main()
