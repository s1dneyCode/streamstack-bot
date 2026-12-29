"""
Supabase persistence layer.

All database writes go through this module.  The rest of the bot treats it as
an opaque "save this thing" interface and never constructs raw SQL.

Expected schema (create once in the Supabase dashboard / migrations):

    public.media
        id              uuid    PRIMARY KEY DEFAULT gen_random_uuid()
                                      -- corrected 2026-08 — this column is uuid, not the
                                      -- bigint this docstring previously (and wrongly)
                                      -- documented; confirmed via the Flutter app's own
                                      -- FK declarations (media_id uuid references media(id))
        tmdb_id         bigint  UNIQUE NOT NULL
        title           text
        overview        text
        poster_path     text
        media_type      text          -- 'movie' | 'tv'
        release_date    date          -- earliest worldwide release date
        us_release_date date          -- earliest US theatrical/digital date (movies only)
        rt_score        smallint      -- 0-100 or NULL
        is_in_theatres  boolean       -- set True/False daily by daily_verify.py from TMDb's
                                      -- US now-playing list; the nightly's Step 9 and the
                                      -- bare inserts (bulk_import, sync_changes,
                                      -- coverage_sweep, and since B5.19 sync_trakt's
                                      -- awaited titles through insert_media_if_new)
                                      -- insert new titles with False;
                                      -- backfill_states.py writes False to every row unless
                                      -- run with --skip-theatres; never written by the
                                      -- enrichment (since B3.1). Used to say "always
                                      -- False for now", stale since daily_verify.py
        is_streamable_now boolean
        title_logo_url  text          -- TMDb w500 logo: the lightest English one (else any) at or above the
                                      -- app's line, logo_luminance.choose_logo (B4); NULL if TMDb has none
                                      -- (added 2026-10 — previously not listed here)
        title_logo_luminance real     -- 0..1, the logo's luminance over black, CHECK 0..1;
                                      -- bot/logo_luminance.py is the one definition;
                                      -- NULL = not measured. Every writer of title_logo_url
                                      -- writes it in the same payload; the luminance
                                      -- backfill fills it alone, later (added 2026-10
                                      -- with the column)
        enriched_at     timestamptz   -- NULL until enrich_new_titles.py completes a row
                                      -- with no step raising; drives its state scan
        tmdb_missing_at timestamptz   -- NULL normally; set (never cleared automatically)
                                      -- when TMDB 404s a tmdb_id — soft-flag, row is
                                      -- NEVER deleted. Excluded from reverify and the
                                      -- enrichment scan once set.
        trakt_watchers_week     int         -- NULL unless currently on a Trakt weekly-watched
                                             -- list; cleared (not the row) when it drops off:
                                             -- since B5.19 by Phase A's update, which carries
                                             -- None for a list the title is not in, while it
                                             -- is on another of the three; by the decay once
                                             -- it is on none. A list that came back empty
                                             -- clears nothing (its column is left out)
        trakt_trending_rank     int         -- NULL unless currently on Trakt's trending list;
                                             -- 1-based rank, cleared when it drops off, as
                                             -- trakt_watchers_week
        trakt_anticipated_score int         -- NULL until the title is on Trakt's anticipated
                                             -- list (list_count); cleared when it drops off,
                                             -- as trakt_watchers_week (a title leaves
                                             -- /anticipated when it premieres). Since B5.18
                                             -- public.trakt_title_signals keeps the highest
                                             -- value it had, beside watchers_day (Trakt's
                                             -- daily most-watched), network and first_aired
                                             -- (a show's): Phase A writes them through
                                             -- trakt_remember_signals (remember_trakt_signals;
                                             -- trakt_memoria_20261226_migracion.sql)
        trakt_rating            numeric(4,2) -- Trakt's all-time rating; NOT cleared on decay,
                                             -- nor by an update (B5.19): written when it
                                             -- comes — unlike the three fields above, this
                                             -- isn't a weekly-list membership signal
        trakt_vote_count        int         -- Trakt's all-time vote count; also not cleared
        trakt_synced_at         timestamptz -- last time any Trakt list write touched this row;
                                             -- sync_trakt.py Phase A decays the three list
                                             -- signals above on any row where this predates
                                             -- the current run (i.e. it is on none of the
                                             -- weekly-watched, trending and anticipated
                                             -- lists; the daily list stamps no row); its
                                             -- newest tv value with a signal is how old
                                             -- the lists are (latest_trakt_list_sync, B5.18)
        trakt_related_synced_at timestamptz -- NULL until sync_trakt.py Phase B populates this
                                             -- row's media_related rows; drives that phase's
                                             -- state scan, same pattern as enriched_at
        origin_country       text[]   -- B5.15: media_pais_origen_20261220_migracion.sql; both
        production_countries text[]   -- nullable. NULL = never read; {} = read, TMDb lists
                                      -- none. ISO 3166-1 codes in TMDb's order, parsed by
                                      -- tmdb.title_countries from any detail answer, written
                                      -- by update_title_countries through
                                      -- write_title_countries (one UPDATE by id, only the
                                      -- keys the detail carried)
        providers_empty_since timestamptz -- B5.16: media_plataformas_vacias_20261223_migracion.sql.
                                      -- NULL = the last valid answer kept a name, or nothing
                                      -- was stored; else when a re-check (Step 10, sync_changes'
                                      -- refresh) first found no carried name for a title with
                                      -- rows. 14 days on, the rows go (EmptyProviders)
        created_at      timestamptz   DEFAULT now()
        updated_at      timestamptz   DEFAULT now()

    public.streaming_availability
        id                bigint      PRIMARY KEY GENERATED ALWAYS AS IDENTITY
        media_id          uuid        REFERENCES media(id) ON DELETE CASCADE
        provider_name     text
        region            text
        monetization_type text        -- 'flatrate' | 'rent' | 'buy'
        first_seen_at     timestamptz DEFAULT now()  -- set once, never overwritten on update
        UNIQUE (media_id, provider_name, region, monetization_type)

    public.media_release_dates       -- B5.11: media_por_pais_20261203_2_migracion.sql
        media_id      uuid        NOT NULL REFERENCES media(id) ON DELETE CASCADE
        region        text        NOT NULL CHECK (region ~ '^[A-Z]{2}$')  -- one of tmdb.CURATED_REGIONS
        release_type  smallint    NOT NULL CHECK (release_type BETWEEN 1 AND 6)
                                  -- TMDb's: 1 premiere, 2 theatrical (limited), 3 theatrical,
                                  -- 4 digital, 5 physical, 6 TV
        release_date  date        NOT NULL      -- that country's and type's EARLIEST date
        updated_at    timestamptz NOT NULL DEFAULT now()  -- now on every write
        PRIMARY KEY (media_id, region, release_type)
        INDEX (region, release_type, release_date)

    public.media_certifications      -- B5.11: the same migration
        media_id      uuid        NOT NULL REFERENCES media(id) ON DELETE CASCADE
        region        text        NOT NULL CHECK (region ~ '^[A-Z]{2}$')
        certification text        NOT NULL CHECK (non-blank)
        updated_at    timestamptz NOT NULL DEFAULT now()  -- now on every write
        PRIMARY KEY (media_id, region)
        -- Both: RLS lets anon and authenticated SELECT; INSERT/UPDATE/DELETE
        -- are service_role's (the bot's key). Parsed by tmdb.py's
        -- regional_release_dates / regional_certifications, written by
        -- upsert_release_dates / upsert_certifications through
        -- write_regional_info: upsert only, on the primary key, never a
        -- delete — a release or a rating TMDb stops listing stays until a
        -- later decision. media.us_release_date and media.certification
        -- (US only) are written exactly as before.

    public.media_translations        -- B5.12: media_traducciones_20261209_2_migracion.sql
        media_id   uuid        NOT NULL REFERENCES media(id) ON DELETE CASCADE
        locale     text        NOT NULL CHECK (locale ~ '^[a-z]{2}-[A-Z]{2}$')  -- tmdb.TRANSLATION_LOCALES
        title      text        CHECK (NULL or non-blank)
        overview   text        CHECK (NULL or non-blank)
        updated_at timestamptz NOT NULL DEFAULT now()  -- now on every write
        PRIMARY KEY (media_id, locale)
        CHECK (title IS NOT NULL OR overview IS NOT NULL)
        -- RLS lets anon and authenticated SELECT; INSERT/UPDATE/DELETE are
        -- service_role's. Parsed by tmdb.py's title_translations from the
        -- detail answer with `translations` appended (a locale with no title
        -- of its own takes the original title when the title's original
        -- language is the locale's; one with its own title keeps it), written by
        -- upsert_translations through write_title_translations: upsert only,
        -- on the primary key, never a delete. media.title and media.overview
        -- stay English: they are the app's fallback.

    public.bot_state
        key        text  PRIMARY KEY
        value      jsonb
        updated_at timestamptz DEFAULT now()
        -- Generic key/value store for cross-run bot state. Known keys:
        --   last_synced_at   (sync_changes.py)    {"last_synced_at": "<iso ts>"}
        --   discover_cursor  (coverage_sweep.py)  {"media_type", "year", "page"}
        --                                         or {"done": true} once exhausted
        --   backfill_regions_cursor (backfill_regions.py)  {"media_type", "after"}:
        --                                         the last title done (B5.11)
        --   backfill_translations_cursor (backfill_translations.py)  the same shape,
        --                                         its own walk's (B5.12)

    public.media_related
        media_id           uuid        REFERENCES media(id)  -- the title these are related to
        related_tmdb_id    bigint      -- NOT a media(tmdb_id) FK — the related title may not
                                       -- be in our catalog at all
        related_media_type text        -- 'movie' | 'tv'
        rank               int         -- 1-based order as Trakt returned it
        source             text        -- always 'trakt' for now
        synced_at          timestamptz
        PRIMARY KEY (media_id, related_media_type, related_tmdb_id)
        -- Populated by sync_trakt.py Phase B, one full replace per title
        -- (see SupabaseClient.write_related: public.trakt_replace_related, the
        -- rows and the title's trakt_related_synced_at in one transaction —
        -- B5.1) — never a partial update.
"""

import json
import math
import os
import time
from datetime import date, datetime, timedelta, timezone

import httpx  # supabase's own transport (installed with it): its errors are the dropped-connection class

from supabase import create_client, Client

from .tmdb import (COUNTRY_KEYS, CURATED_REGIONS, regional_certifications, regional_release_dates, title_countries,
                   title_translations)

_BAYES_M = 500    # minimum votes threshold
_BAYES_C = 72.07  # global mean score

_DEFAULT_REVERIFY_LIMIT = 3000

# Cold lane (old, non-streamable catalog movies) reserved slice of the
# reverify budget — see get_titles_to_reverify's two-lane design.
_DEFAULT_REVERIFY_COLD_SLICE = 500

# The cold lane's first read takes the films with this many votes or more
# (B5.14): the catalogue's door's own number, filters.DOOR_MIN_VOTE_COUNT, the
# votes an old film that is not streamable is in the catalogue by. A copy,
# because filters imports this module and this module must not import filters;
# tests/test_cold_lane.py pins the two equal.
COLD_LANE_MIN_VOTE_COUNT = 50

# Page bound for the RT-retry pool. 1000 is a safe PostgREST page size and
# always exceeds the OMDb daily quota (~950), so quota — not this limit —
# is the real ceiling on how many titles Step 11b can actually score.
_RT_RETRY_LIMIT = int(os.environ.get("RT_RETRY_LIMIT", 1000))

_PRE_RELEASE_STATUSES = frozenset({'In Production', 'Post Production', 'Planned', 'Rumored'})

# B5.23: the shows bot/episodes.py follows (get_followed_shows). Every show with
# one of these statuses; and one with an ENDED status whose last season is
# recent: a season dated in the last ENDED_RECENT_DAYS days.
FOLLOWED_STATUSES = ("Returning Series", "In Production", "Planned", "Pilot")
ENDED_STATUSES = ("Ended", "Canceled")
ENDED_RECENT_DAYS = 180
FOLLOWED_SHOW_COLUMNS = "id, tmdb_id, title, status, popularity, enriched_at, runtime"

ALLOWED_PROVIDERS = frozenset({
    'Netflix', 'Netflix Standard with Ads',
    'Amazon Prime Video', 'Amazon Prime Video with Ads',
    'HBO Max', 'HBO Max Amazon Channel',
    'Disney Plus',
    'Hulu',
    'Paramount Plus Premium', 'Paramount Plus Essential',
    'Paramount+ Amazon Channel', 'Paramount+ Roku Premium Channel',
    'Paramount Plus Apple TV Channel',
    'Peacock Premium', 'Peacock Premium Plus',
    'Apple TV Plus',
    'Crunchyroll', 'Crunchyroll Amazon Channel',
    'AMC+', 'AMC+ Amazon Channel', 'AMC Plus Apple TV Channel',
    'MGM Plus', 'MGM Plus Roku Premium Channel', 'MGM+ Amazon Channel',
    'Amazon Video', 'Apple TV Store',
    'HiDive', 'Hidive Amazon Channel',
})


# B5.14: how many names a run's DROPPED_PROVIDERS line shows, the most dropped first.
DROPPED_PROVIDERS_SHOWN = 15


def count_dropped_providers(providers: dict, dropped: dict) -> None:
    """
    Count in *dropped* ({name: count}) every provider name a writer leaves out
    because ALLOWED_PROVIDERS does not carry it (B5.14). *providers* is
    TmdbClient.get_watch_providers' shape, {region: {kind: [name, ...]}}, as
    it stands BEFORE the writer's filter. A name counts once for each list it
    is left out of (one title, one country, one kind), so a count
    is the number of streaming_availability rows the name would have given had
    the set carried it. A name the set carries, whole, is never counted. Every
    writer calls it beside its own filter: the nightly's Steps 9 and 10,
    sync_changes.record_providers (the refresh and both entrances) and
    backfill_streaming; dropped_providers_line prints what it counted.
    """
    for kinds in providers.values():
        for names in kinds.values():
            for name in names:
                if name not in ALLOWED_PROVIDERS:
                    dropped[name] = dropped.get(name, 0) + 1


def dropped_providers_line(prefix: str, dropped: dict) -> str:
    """
    A run's DROPPED_PROVIDERS line (B5.14), printed after its SUMMARY: `distinct=`
    the number of names dropped, then the DROPPED_PROVIDERS_SHOWN most dropped,
    most dropped first and ties by name, each as its name in JSON quotes with
    ASCII escapes, '=' and its count, so the line stays one line whatever a name
    holds. With nothing dropped it is `distinct=0 none`.
    """
    if not dropped:
        return f"[{prefix}] DROPPED_PROVIDERS distinct=0 none"
    ranked = sorted(dropped.items(), key=lambda item: (-item[1], item[0]))[:DROPPED_PROVIDERS_SHOWN]
    shown = " ".join(f"{json.dumps(name)}={count}" for name, count in ranked)
    return f"[{prefix}] DROPPED_PROVIDERS distinct={len(dropped)} {shown}"


def compute_popularity_score(
    popularity: float,
    tmdb_score: int,
    rt_score: int | None,
    vote_count: int | None,
    release_date: str | None = None,
) -> float:
    normalized = min((popularity or 0.0) / 500 * 100, 100)

    if rt_score is None:
        # No RT score yet — redistribute its 5% weight to tmdb_score
        raw = (normalized * 0.3) + ((tmdb_score or 0) * 0.70)
    else:
        raw = (normalized * 0.3) + ((tmdb_score or 0) * 0.65) + (rt_score * 0.05)

    v = vote_count or 0
    if v == 0:
        bayesian = raw
    else:
        bayesian = (v / (v + _BAYES_M)) * raw + (_BAYES_M / (v + _BAYES_M)) * _BAYES_C

    days = None
    if release_date:
        try:
            rd = datetime.fromisoformat(release_date)
            days = (datetime.now() - rd).days
        except (ValueError, TypeError):
            pass

    if days is None:
        freshness = 0
    elif days <= 30:
        freshness = min((vote_count or 0) / 200.0, 1.0) if vote_count else 0
    else:
        freshness_scale = min((vote_count or 0) / 100.0, 1.0) if vote_count else 0
        freshness = math.exp(-days / 365) * freshness_scale

    return round(bayesian * (0.7 + 0.3 * freshness), 2)


def _dedupe_by_conflict_key(rows: list[dict], key_fields: tuple[str, ...]) -> list[dict]:
    """
    Keep only the first row per unique combination of *key_fields* values.

    Postgres rejects an upsert batch outright if it contains two rows with
    the same on_conflict key ("ON CONFLICT DO UPDATE cannot affect row a
    second time") — the whole batch is lost, not just the duplicate — so
    this must run before every upsert() call below that's keyed on
    caller-supplied data (TMDB's own lists aren't guaranteed unique).
    """
    seen: set[tuple] = set()
    deduped: list[dict] = []
    for row in rows:
        key = tuple(row[f] for f in key_fields)
        if key not in seen:
            seen.add(key)
            deduped.append(row)
    return deduped


def _dedupe_credit_rows(rows: list[dict]) -> list[dict]:
    """
    Same purpose as _dedupe_by_conflict_key, keyed on (media_id, name,
    role) — but when TMDB lists the same person twice for a title (dual
    cast roles, duplicate crew entries), keep whichever duplicate carries
    richer data instead of an arbitrary one: a defined `order` (lower
    wins) beats a missing one, then a non-empty `character` beats an
    empty one. Ties keep the first occurrence.
    """
    def _richness(row: dict) -> tuple:
        order = row.get("order")
        has_order = order is not None
        return (not has_order, order if has_order else 0, not bool(row.get("character")))

    best: dict[tuple, dict] = {}
    for row in rows:
        key = (row["media_id"], row["name"], row["role"])
        if key not in best or _richness(row) < _richness(best[key]):
            best[key] = row
    return list(best.values())


# The trakt_related_queue RPC's retry (B5, B3.1's rule for fetch_queue): three
# attempts, 2 s then 4 s apart, on a transient failure only — see
# get_titles_for_related_drain's docstring. One code more than B3.1's set:
# '57014', a statement cancelled by PostgREST's 8 s statement_timeout — the
# server under load (B5.1: both drains of 24–25/10 died on it).
_RPC_ATTEMPTS = 3
_RPC_RETRY_DELAYS = (2, 4)
_TRANSIENT_RPC_CODES = {"503", "520", "521", "522", "523", "524",
                        "PGRST000", "PGRST001", "PGRST002", "PGRST003", "57014"}
_TRANSIENT_RPC_ERRORS = (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError)

# Phase A's decay through public.trakt_decay_heat (B5.1): at most this many
# rows a call — one row of media costs ~18 ms cold (35 indexes), and 619 rows
# in one statement took 11 s, over PostgREST's 8 s — called again while a
# call returns the full page, at most TRAKT_DECAY_MAX_CALLS times.
TRAKT_DECAY_PAGE = 200
TRAKT_DECAY_MAX_CALLS = 50
# What Phase A remembers from Trakt's lists (B5.18): public.trakt_title_signals
# and its one door, public.trakt_remember_signals(p_rows, p_synced_at) — Claude's
# migration. A server without it: one line naming the file, and the run goes on.
TRAKT_MEMORY_MIGRATION = "trakt_memoria_20261226_migracion.sql"


def is_missing_function(exc: BaseException) -> bool:
    """True when PostgREST says the RPC does not exist (PGRST202, "Could not
    find the function"): the migration that creates it is not applied yet."""
    return getattr(exc, "code", None) == "PGRST202" or "Could not find the function" in str(
        getattr(exc, "message", None) or exc
    )


# The eight countries' release dates and certifications (B5.11): two tables,
# one migration (applied by Fran on 3/12).
REGIONS_MIGRATION = "media_por_pais_20261203_2_migracion.sql"
RELEASE_DATES_TABLE = "media_release_dates"
CERTIFICATIONS_TABLE = "media_certifications"
_MISSING_TABLE_CODES = {"PGRST205", "42P01"}


def is_missing_table(exc: BaseException) -> bool:
    """True when the server says a table does not exist: PostgREST's PGRST205
    ("Could not find the table ... in the schema cache") or Postgres's 42P01
    (relation does not exist) — tmdb_mirror's precedent (B5.8). A missing
    function (PGRST202) is is_missing_function's, not this."""
    return str(getattr(exc, "code", None)) in _MISSING_TABLE_CODES or "Could not find the table" in str(
        getattr(exc, "message", None) or exc
    )


def write_regional_info(db, media_id: str, media_type: str, payload: dict | None,
                        counts: dict | None = None,
                        regions: tuple[str, ...] = CURATED_REGIONS) -> tuple[int, int]:
    """
    One title's release dates and certifications for the countries of
    *regions* (B5.11; tmdb.CURATED_REGIONS unless a caller narrows it) — the
    one call of the four sites (the nightly's Steps 9 and 10, sync_changes'
    refresh, the enrichment), of backfill_regions.py and, since B5.22, of
    backfill_more_countries.py, which passes its ten new countries.

    *payload* is TMDb's release_dates (a movie) or content_ratings (a show),
    standalone or appended to a detail call: tmdb.regional_release_dates and
    tmdb.regional_certifications parse it, *db*'s upsert_release_dates and
    upsert_certifications write it. A table with nothing to write is not
    called, so a payload with nothing for those countries makes no request.
    *media_id* is media.id, the uuid (as text — the older writers' `int`
    hints notwithstanding). Returns (release-date rows, certification rows).
    A failed write raises: the caller prints one line (regional_failure) and
    counts it.

    *counts*, when given, gains each write's rows as it lands, under
    release_date_rows and certification_rows — so a SUMMARY counts the dates
    that landed before the certifications failed (B5.11 · 0b).
    """
    dates = regional_release_dates(payload, regions=regions)
    certifications = regional_certifications(payload, media_type, regions=regions)
    counts = counts if counts is not None else {}
    date_rows = db.upsert_release_dates(media_id, dates) if dates else 0
    counts["release_date_rows"] = counts.get("release_date_rows", 0) + date_rows
    certification_rows = db.upsert_certifications(media_id, certifications) if certifications else 0
    counts["certification_rows"] = counts.get("certification_rows", 0) + certification_rows
    return date_rows, certification_rows


def regional_failure(exc: BaseException) -> str:
    """What the one line of a failed regional write says: the migration to
    apply when a table is missing; otherwise the error's kind, its message
    (cut at 200 characters) and its code."""
    if is_missing_table(exc):
        return (f"the server has no public.{RELEASE_DATES_TABLE} or public.{CERTIFICATIONS_TABLE} — "
                f"apply {REGIONS_MIGRATION}")
    code = getattr(exc, "code", None)
    message = str(getattr(exc, "message", None) or exc)[:200]
    return f"{type(exc).__name__}: {message}" + (f" (code {code})" if code is not None else "")


# A title's Spanish title and synopsis (B5.12): one table, one migration
# (written and dry-run by Claude on 9/12, applied by Fran).
TRANSLATIONS_MIGRATION = "media_traducciones_20261209_2_migracion.sql"
TRANSLATIONS_TABLE = "media_translations"


def write_title_translations(db, media_id: str, media_type: str, detail, counts: dict | None = None) -> int:
    """
    One title's text per locale of TRANSLATION_LOCALES (B5.12) — the one call
    of the four sites (the nightly's Steps 9 and 10, sync_changes' refresh,
    the enrichment) and of backfill_translations.py, on write_regional_info's
    pattern.

    *detail* is TMDb's detail answer with `translations` appended:
    tmdb.title_translations parses it, *db*'s upsert_translations writes it.
    Nothing to write (no Spanish text, or no appended key) makes no request.
    *media_id* is media.id, the uuid. Returns the rows written. A failed write
    raises: the caller prints one line (translation_failure) and counts it.

    *counts*, when given, gains the rows once they land: translation_rows in
    total, and one per locale under the locale's own name («es-MX», «es-ES»).
    A write that raises adds nothing.
    """
    by_locale = title_translations(detail, media_type)
    counts = counts if counts is not None else {}
    rows = db.upsert_translations(media_id, by_locale) if by_locale else 0
    counts["translation_rows"] = counts.get("translation_rows", 0) + rows
    if rows:
        for locale in by_locale:
            counts[locale] = counts.get(locale, 0) + 1
    return rows


def translation_failure(exc: BaseException) -> str:
    """What the one line of a failed translation write says: the migration to
    apply when the table is missing; otherwise regional_failure's line (the
    error's kind, its message cut at 200 characters, and its code)."""
    if is_missing_table(exc):
        return f"the server has no public.{TRANSLATIONS_TABLE} — apply {TRANSLATIONS_MIGRATION}"
    return regional_failure(exc)


# A title's countries (B5.15): two nullable text[] columns of public.media, one
# migration (written by Claude on 20/12).
ORIGIN_MIGRATION = "media_pais_origen_20261220_migracion.sql"
_MISSING_COLUMN_CODES = {"PGRST204", "42703"}


def is_missing_column(exc: BaseException) -> bool:
    """True when the server says a column does not exist: PostgREST's PGRST204
    ("Could not find the '…' column of '…' in the schema cache") or Postgres's
    42703 (undefined column)."""
    return str(getattr(exc, "code", None)) in _MISSING_COLUMN_CODES


def write_title_countries(db, media_id: str, media_type: str, detail, counts: dict | None = None) -> int:
    """
    One title's countries (B5.15) — the one call of the four sites (the
    nightly's Steps 9 and 10, sync_changes' refresh, the enrichment), on
    write_title_translations' pattern, from the detail each already holds.

    *detail* is any TMDb movie or TV detail answer, whatever it has appended:
    tmdb.title_countries parses its origin_country and production_countries,
    *db*'s update_title_countries writes them, ONE UPDATE of public.media by
    id carrying only the keys the detail carried — a key TMDb did not send is
    never written as {}. Nothing to write (no detail, or neither key) makes no
    request. *media_type* is unused (both keys share one shape); it keeps the
    four sites' call the same as their other writes'. Returns the rows
    written, 0 or 1. A failed write raises: the caller prints one line
    (country_failure) and counts it.

    *counts*, when given, gains country_rows once the write lands; a write
    that raises adds nothing.
    """
    countries = title_countries(detail)
    counts = counts if counts is not None else {}
    rows = db.update_title_countries(media_id, countries) if countries else 0
    counts["country_rows"] = counts.get("country_rows", 0) + rows
    return rows


def country_failure(exc: BaseException) -> str:
    """What the one line of a failed countries write says: the migration to
    apply when public.media lacks the columns; otherwise regional_failure's
    line (the error's kind, its message cut at 200 characters, and its code)."""
    if is_missing_column(exc):
        return f"the server has no public.media.{' or '.join(COUNTRY_KEYS)} — apply {ORIGIN_MIGRATION}"
    return regional_failure(exc)


# B5.16: a title TMDb stops listing loses its old platforms after
# PROVIDERS_EMPTY_GRACE_DAYS. The two writers that re-check an existing title
# (the nightly's Step 10, sync_changes' refresh) reconcile its
# streaming_availability rows only when TMDb's answer keeps a name in
# ALLOWED_PROVIDERS; an answer that keeps none used to leave the rows, and
# is_streamable_now, as they were for good. public.media.providers_empty_since
# (Claude's migration of 23/12; NULL = the last valid answer kept a name, or
# nothing was stored) marks the first such answer, and the rows go once it is
# 14 days old. PROVIDERS_EXPIRY_CAP is how many titles one run may expire (the
# two jobs together saw 26 empty answers on 23/12).
PROVIDERS_EMPTY_GRACE_DAYS = 14
PROVIDERS_EXPIRY_CAP = 60
EMPTY_MIGRATION = "media_plataformas_vacias_20261223_migracion.sql"
# B5.16 · 2: for how many days from its mark get_titles_to_reverify serves a
# marked title ahead of the hot lane, every 4 days: before it expires and after.
PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS = 30
# The read each site already made for rt_score, widened: still one request.
# has_flatrate and has_rent_buy are kept by the server from the rows (the
# triggers on streaming_availability); one is true exactly when a row exists.
EMPTY_READ_COLUMNS = "rt_score, has_flatrate, has_rent_buy, providers_empty_since"
EMPTY_PROVIDERS_KEYS = ("marked", "waiting", "expired", "capped", "cleared", "payload_missing")
_EMPTY_COUNTED = {"mark": "marked", "wait": "waiting", "expire": "expired", "capped": "capped",
                  "clear": "cleared", "missing": "payload_missing"}
# What Step 10's per-title line says after "(no provider results — " when no name was kept.
_EMPTY_NOTES = {"mark": "marked", "expire": "EXPIRED", "capped": "capped", "missing": "payload missing",
                "none": "nothing stored", "clear": "cleared"}


def providers_payload_ok(detail) -> bool:
    """True when *detail* answered about providers: its appended
    detail["watch/providers"] is a dict whose "results" is a dict (TMDb answers
    {"results": {}} for a title it has no provider data for). Anything else (the
    key absent, None, a list, no "results") is not an answer about providers."""
    payload = detail.get("watch/providers") if isinstance(detail, dict) else None
    return isinstance(payload, dict) and isinstance(payload.get("results"), dict)


def empty_providers_action(*, payload_ok: bool, has_providers: bool, has_rows: bool,
                           empty_since: datetime | None, now: datetime, expired_this_run: int) -> str:
    """
    What a re-check does about a title's providers (B5.16). Pure: no clock, no
    request. *now* and *empty_since* are aware datetimes (*empty_since*, the
    title's providers_empty_since, may be None); *has_providers* is whether the
    answer kept a name in ALLOWED_PROVIDERS; *has_rows* whether the title has
    streaming_availability rows; *expired_this_run* how many titles this run
    has already expired.

      "missing"  the answer is not about providers (not *payload_ok*): touch nothing
      "clear"    a kept name, and a mark to drop
      "none"     a kept name and no mark; or no name kept and nothing stored
      "mark"     no name kept, rows, no mark yet: mark it now, keep the rows
      "wait"     no name kept, marked less than PROVIDERS_EMPTY_GRACE_DAYS ago
      "capped"   due to expire, but the run has expired PROVIDERS_EXPIRY_CAP titles
      "expire"   due: delete the rows, is_streamable_now false, keep the mark
    """
    if not payload_ok:
        return "missing"
    if has_providers:
        return "clear" if empty_since is not None else "none"
    if not has_rows:
        return "none"
    if empty_since is None:
        return "mark"
    if now - empty_since < timedelta(days=PROVIDERS_EMPTY_GRACE_DAYS):
        return "wait"
    if expired_this_run >= PROVIDERS_EXPIRY_CAP:
        return "capped"
    return "expire"


def _aware_stamp(value) -> datetime | None:
    """A timestamptz as PostgREST answers it, as an aware datetime (naive read as
    UTC); None for None or a value that does not parse."""
    if not value:
        return None
    try:
        stamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return stamp if stamp.tzinfo is not None else stamp.replace(tzinfo=timezone.utc)


class EmptyProviders:
    """
    The 14-day rule at one site for one run (B5.16): the nightly's Step 10 and
    sync_changes' refresh each hold one, so the two cannot drift (record_providers'
    precedent). *prefix* is the run's log prefix, "BOT" or "CHANGES".

    read() is the row the site reads for rt_score, widened; apply() adds what
    the rule decides to the media update the site is about to send (deleting
    the rows first for a title that expires); line() is the run's
    EMPTY_PROVIDERS line. A server without the column makes the rule inert for
    the rest of the run: one line naming EMPTY_MIGRATION, then the site reads
    rt_score alone and keeps every title's platforms, as before B5.16.
    """

    def __init__(self, prefix: str):
        self.prefix = prefix
        self.counts = dict.fromkeys(EMPTY_PROVIDERS_KEYS, 0)
        self.inert = False

    def read(self, db, media_id) -> dict:
        """The title's row: EMPTY_READ_COLUMNS in ONE request, or rt_score alone
        once the server is known to lack the column. A missing column (PGRST204
        or 42703) is said once, and this title is read again with rt_score alone,
        so it never costs the title its other writes; any other failure raises,
        as the rt_score read always did. The widened read is a plain execute()
        on the primary key, not maybe_single(): postgrest-py's maybe_single()
        swallows the server's error and raises its own "Missing response" (code
        204), which would hide the 42703."""
        if not self.inert:
            try:
                rows = db.client.table("media").select(EMPTY_READ_COLUMNS).eq("id", media_id).execute().data or []
                return rows[0] if rows else {}
            except Exception as exc:
                if not is_missing_column(exc):
                    raise
                self.inert = True
                print(f"[{self.prefix}] WARNING: the server has no public.media.providers_empty_since — apply "
                      f"{EMPTY_MIGRATION}; the 14-day rule is off for this run, which reads rt_score alone and "
                      f"keeps every title's platforms")
        return db.client.table("media").select("rt_score").eq("id", media_id).maybe_single().execute().data or {}

    def apply(self, db, media_id, row: dict, *, detail, has_providers: bool, now: datetime,
              media_update: dict, who: str) -> str:
        """
        Apply the rule to one title, from *row* (read()'s) and the site's
        *detail* and *has_providers*, into *media_update*, the update the site
        sends next: "mark" sets providers_empty_since to *now*, "clear" sets it
        to None, "expire" deletes the title's rows (expire_streaming_providers,
        which raises on failure: the site's except makes it the title's error,
        and the update, with the stamp, is never sent) and then sets
        is_streamable_now False, keeping the mark; "wait", "capped", "none" and
        "missing" write nothing about providers. An expired title gets a line of
        its own, naming *who* (the title and media_type/tmdb_id), the rows
        deleted and its mark's date: the Actions log is the only record of what
        was deleted. Counted as decided; an expiry once its delete lands.
        Returns the note for Step 10's per-title line when no name was kept.
        The one "none" that writes, since B5.16 · 3: a valid answer that keeps
        no name for a marked title with nothing stored sets is_streamable_now
        False and nothing else, so an expiry whose delete landed and whose
        update failed is corrected by the title's next check.
        """
        if self.inert:
            return "kept existing data"
        empty_since = _aware_stamp(row.get("providers_empty_since"))
        action = empty_providers_action(
            payload_ok=providers_payload_ok(detail), has_providers=has_providers,
            has_rows=bool(row.get("has_flatrate") or row.get("has_rent_buy")),
            empty_since=empty_since, now=now, expired_this_run=self.counts["expired"])
        if action == "mark":
            media_update["providers_empty_since"] = now.isoformat()
        elif action == "clear":
            media_update["providers_empty_since"] = None
        elif action == "expire":
            deleted = db.expire_streaming_providers(media_id)
            print(f"[{self.prefix}] EXPIRED {who}: deleted {deleted} streaming_availability row(s); "
                  f"TMDb has listed no platform since {empty_since.date().isoformat()}")
            media_update["is_streamable_now"] = False
        elif action == "none" and not has_providers and empty_since is not None:
            # No rows, yet marked: the flag goes with the rows (no delete, no request, the mark stays).
            media_update["is_streamable_now"] = False
        if action in _EMPTY_COUNTED:
            self.counts[_EMPTY_COUNTED[action]] += 1
        if action == "wait":
            return f"waiting (day {(now - empty_since).days} of {PROVIDERS_EMPTY_GRACE_DAYS})"
        return _EMPTY_NOTES[action]

    def line(self) -> str:
        """The run's EMPTY_PROVIDERS line, printed after DROPPED_PROVIDERS."""
        counts = " ".join(f"{key}={self.counts[key]}" for key in EMPTY_PROVIDERS_KEYS)
        return f"[{self.prefix}] EMPTY_PROVIDERS {counts}"


def _rpc_int(data) -> int:
    """The integer a scalar RPC answers (postgrest hands it back as `data`)."""
    return int(data) if isinstance(data, (int, float)) else 0


def _media_payload(media_dict: dict) -> dict:
    """The row upsert_media sends for *media_dict*, and insert_media_if_new
    too (B5.19): one helper, so the two writes cannot drift apart."""
    popularity   = media_dict.get("popularity", 0.0) or 0.0
    tmdb_score   = media_dict.get("tmdb_score", 0) or 0
    rt_score     = media_dict.get("rt_score")
    vote_count   = media_dict.get("vote_count")
    status       = media_dict.get("status")
    if status in _PRE_RELEASE_STATUSES:
        rt_score = None
    popularity_score = compute_popularity_score(
        popularity, tmdb_score, rt_score, vote_count,
        release_date=media_dict.get("release_date"),
    )

    upsert_payload = {**media_dict, "popularity": popularity, "tmdb_score": tmdb_score, "imdb_id": media_dict.get("imdb_id", None), "vote_count": vote_count, "status": status, "popularity_score": popularity_score}
    if status in _PRE_RELEASE_STATUSES:
        upsert_payload["rt_score"] = None
    if media_dict.get("media_type") == "movie":
        upsert_payload["runtime"] = media_dict.get("runtime")
    upsert_payload["title_logo_url"]    = media_dict.get("title_logo_url")
    upsert_payload["title_logo_luminance"] = media_dict.get("title_logo_luminance")
    upsert_payload["certification"]     = media_dict.get("certification")
    upsert_payload["genres"]            = media_dict.get("genres") or []
    upsert_payload["original_language"] = media_dict.get("original_language")
    upsert_payload["is_documentary"]    = media_dict.get("is_documentary")
    upsert_payload["is_limited_series"] = media_dict.get("is_limited_series")
    upsert_payload["us_release_date"]   = media_dict.get("us_release_date")
    return upsert_payload


class SupabaseClient:
    """Wraps the Supabase Python SDK for the bot's read/write operations."""

    def __init__(self, url: str, key: str) -> None:
        # create_client returns a synchronous client; the bot is single-threaded
        # so we don't need the async variant
        self.client: Client = create_client(url, key)

    # ------------------------------------------------------------------
    # Write operations
    # ------------------------------------------------------------------

    def upsert_media(self, media_dict: dict) -> int | None:
        """
        Insert or update a row in public.media.

        Uses tmdb_id as the conflict key so re-running the bot on the same day
        updates scores/providers rather than duplicating rows.

        Returns the internal `id` of the upserted row (needed by
        upsert_streaming_availability) or None on error.

        media_dict must contain:
            tmdb_id, title, overview, poster_path, media_type,
            release_date, rt_score, is_in_theatres, is_streamable_now

        title_logo_url and title_logo_luminance are always written from the
        dict, together: a caller that passes no logo writes NULL to both
        (bot/logo_luminance.py is the one definition of the luminance).
        """
        print(f"[Supabase] Upserting media: {media_dict.get('title')} (tmdb_id={media_dict.get('tmdb_id')})")

        try:
            upsert_payload = _media_payload(media_dict)
            self.client.table("media").upsert(upsert_payload, on_conflict="tmdb_id").execute()

            # Fetch the row id in a separate query — chaining .select() after
            # .upsert() is not supported in supabase-py 2.x
            result = (
                self.client.table("media")
                .select("id")
                .eq("tmdb_id", media_dict["tmdb_id"])
                .maybe_single()
                .execute()
            )

            row_id = result.data.get("id") if result.data else None
            print(f"[Supabase] media upsert OK → id={row_id}")
            return row_id

        except Exception as exc:
            print(f"[Supabase] Error upserting media '{media_dict.get('title')}': {exc}")
            return None

    def insert_media_if_new(self, media_dict: dict) -> str | None:
        """
        Insert *media_dict* as a NEW row of public.media and never touch one
        already there (B5.19): upsert_media's payload (_media_payload, the one
        helper), sent with on_conflict="tmdb_id" and ignore_duplicates=True,
        i.e. INSERT … ON CONFLICT (tmdb_id) DO NOTHING. Returns the new row's
        id, or None when the number was already there: PostgREST returns only
        the rows it inserted. It never updates a row, and errors propagate, so
        the caller tells a failure from "already there".

        For sync_trakt's awaited titles: get_catalog_tmdb_index prints and
        swallows a failed chunk, so a title we DO have can look missing, and
        upsert_media would overwrite its row.
        """
        response = (
            self.client.table("media")
            .upsert(_media_payload(media_dict), on_conflict="tmdb_id", ignore_duplicates=True)
            .execute()
        )
        rows = response.data or []
        return rows[0].get("id") if rows else None

    def upsert_streaming_availability(self, media_id: int, providers: dict[str, dict[str, list[str]]]) -> None:
        """
        Insert streaming availability rows for a given media record that
        don't already exist.

        Each (media_id, provider_name, region, monetization_type) tuple is
        upserted independently with ignore_duplicates=True: on conflict
        (row already exists) PostgREST does nothing and leaves the existing
        row — including first_seen_at — completely untouched. Only rows
        that don't already exist get a fresh INSERT.

        first_seen_at is also deliberately left out of the row payload. The
        column has a DB-level DEFAULT now(), so a true INSERT still gets
        stamped with the current time, but since ignore_duplicates=True
        means existing rows are never updated at all, first_seen_at always
        reflects when a title first appeared on that platform.

        Note: this method only ADDS rows — it never removes providers a
        title lost. Use sync_streaming_providers() when you need to also
        clean up stale rows.

        Parameters
        ----------
        media_id   Internal `id` from the media table (FK).
        providers  Dict as returned by TmdbClient.get_watch_providers(), e.g.
                   {'US': {'flatrate': ['Netflix'], 'rent': ['Apple TV'], 'buy': [...]},
                    'MX': {'flatrate': [...], 'rent': [...], 'buy': [...]}, ...}.
        """
        rows = [
            {"media_id": media_id, "provider_name": name, "region": region, "monetization_type": kind}
            for region, kinds in (providers or {}).items()
            for kind, names in kinds.items()
            for name in names
        ]

        if not rows:
            print(f"[Supabase] No streaming providers to upsert for media_id={media_id}.")
            return

        try:
            self.client.table("streaming_availability").upsert(
                rows,
                on_conflict="media_id,provider_name,region,monetization_type",
                ignore_duplicates=True,
            ).execute()
            print(f"[Supabase] Upserted {len(rows)} streaming row(s) for media_id={media_id}.")

        except Exception as exc:
            print(f"[Supabase] Error upserting streaming availability for media_id={media_id}: {exc}")

    def insert_streaming_rows(self, media_id: str, providers: dict[str, dict[str, list[str]]] | None) -> int:
        """
        Insert one title's streaming_availability rows that do not exist yet
        (B5.22, for backfill_more_countries.py): the rows
        upsert_streaming_availability builds from *providers*
        (TmdbClient.get_watch_providers' shape, already filtered by the
        caller), into the same table on the same conflict key with
        ignore_duplicates=True, so a row that exists — its first_seen_at
        included — is never touched, and first_seen_at is left to its DEFAULT.
        Never a delete, never an update.

        Returns the rows sent; with none it makes no request. Unlike
        upsert_streaming_availability it prints nothing and RAISES on failure,
        so a walk's cursor never passes a title whose rows did not land.
        """
        rows = [
            {"media_id": media_id, "provider_name": name, "region": region, "monetization_type": kind}
            for region, kinds in (providers or {}).items()
            for kind, names in (kinds or {}).items()
            for name in names
        ]
        if not rows:
            return 0
        self.client.table("streaming_availability").upsert(
            rows,
            on_conflict="media_id,provider_name,region,monetization_type",
            ignore_duplicates=True,
        ).execute()
        return len(rows)

    def sync_streaming_providers(self, media_id: int, providers: dict[str, dict[str, list[str]]]) -> None:
        """
        Reconcile streaming_availability for media_id with freshly fetched
        *providers*, without the delete-then-reinsert pattern that used to
        reset first_seen_at on every re-verification run.

        Stale rows — present in the DB but absent from *providers* (the
        title lost that platform) — are deleted individually by id. Rows
        that are still current are left completely untouched: new ones are
        inserted via upsert_streaming_availability()'s ignore_duplicates=True
        upsert, and ones that already exist are simply skipped on conflict,
        preserving their original first_seen_at.

        Parameters
        ----------
        media_id   Internal `id` from the media table (FK).
        providers  Dict as returned by TmdbClient.get_watch_providers(), e.g.
                   {'US': {'flatrate': ['Netflix'], 'rent': ['Apple TV'], 'buy': [...]},
                    'MX': {'flatrate': [...], 'rent': [...], 'buy': [...]}, ...}.
        """
        try:
            current = (
                self.client.table("streaming_availability")
                .select("id, provider_name, region, monetization_type")
                .eq("media_id", media_id)
                .execute()
                .data or []
            )
        except Exception as exc:
            print(f"[Supabase] Error fetching current streaming rows for media_id={media_id}: {exc}")
            current = []

        new_combos = {
            (name, region, kind)
            for region, kinds in (providers or {}).items()
            for kind, names in kinds.items()
            for name in names
        }

        stale_ids = [
            row["id"] for row in current
            if (row["provider_name"], row["region"], row["monetization_type"]) not in new_combos
        ]

        if stale_ids:
            try:
                self.client.table("streaming_availability").delete().in_("id", stale_ids).execute()
                print(f"[Supabase] Removed {len(stale_ids)} stale streaming row(s) for media_id={media_id}.")
            except Exception as exc:
                print(f"[Supabase] Error removing stale streaming rows for media_id={media_id}: {exc}")

        self.upsert_streaming_availability(media_id=media_id, providers=providers)

    def expire_streaming_providers(self, media_id) -> int:
        """
        ONE delete of *media_id*'s streaming_availability rows (B5.16: a title
        TMDb has listed no platform for since PROVIDERS_EMPTY_GRACE_DAYS ago).
        Returns how many rows went. It raises on failure and never swallows it:
        the caller makes it the title's error. Nothing else is ever deleted:
        never a media row, never another title's rows.
        """
        response = self.client.table("streaming_availability").delete().eq("media_id", media_id).execute()
        return len(response.data or [])

    def update_streaming_last_checked(self, media_id: int) -> None:
        """Stamp streaming_last_checked = now() on the media row."""
        now = datetime.now(timezone.utc).isoformat()
        try:
            self.client.table("media").update({"streaming_last_checked": now}).eq("id", media_id).execute()
        except Exception as exc:
            print(f"[Supabase] Error updating streaming_last_checked for media_id={media_id}: {exc}")

    def update_rt_last_checked(self, media_id: int) -> None:
        """Stamp rt_last_checked = now() on the media row (RT-retry cursor,
        kept separate from streaming_last_checked so a streaming re-check
        never evicts a title from the RT-retry queue and vice-versa)."""
        now = datetime.now(timezone.utc).isoformat()
        try:
            self.client.table("media").update(
                {"rt_last_checked": now}
            ).eq("id", media_id).execute()
        except Exception as exc:
            print(f"[Supabase] Error updating rt_last_checked for media_id={media_id}: {exc}")

    def upsert_seasons(self, media_id: str, seasons: list[dict]) -> list[dict]:
        """
        Upsert season rows into media_seasons.
        Conflict key: (media_id, season_number). Deduped by that key before
        upserting (see _dedupe_by_conflict_key) — low risk in practice
        since TMDB's own seasons array is one entry per season number, but
        cheap insurance against a data anomaly poisoning the whole batch.
        Returns the upserted rows (with id) for use by upsert_episodes.
        Raises on failure — never returns [] to mean "failed silently."
        """
        if not seasons:
            return []
        rows = [
            {
                "media_id":      media_id,
                "season_number": s["season_number"],
                "name":          s.get("name", ""),
                "episode_count": s.get("episode_count"),
                "air_date":      s.get("air_date") or None,
                "poster_url":    s.get("poster_url"),
                "vote_average":  s.get("vote_average"),
            }
            for s in seasons
        ]
        rows = _dedupe_by_conflict_key(rows, ("media_id", "season_number"))
        try:
            self.client.table("media_seasons").upsert(
                rows, on_conflict="media_id,season_number"
            ).execute()
            result = (
                self.client.table("media_seasons")
                .select("id, season_number")
                .eq("media_id", media_id)
                .execute()
            )
            print(f"[Supabase] Upserted {len(rows)} season(s) for media_id={media_id}.")
            return result.data or []
        except Exception as exc:
            print(f"[Supabase] Error upserting seasons for media_id={media_id}: {exc}")
            raise

    def upsert_episodes(self, season_id: str, episodes: list[dict]) -> int:
        """
        Upsert episode rows into media_episodes.
        Conflict key: (season_id, episode_number). Deduped by that key
        before upserting (see _dedupe_by_conflict_key) — low risk in
        practice since TMDB's own episodes array is one entry per episode
        number, but cheap insurance against a data anomaly poisoning the
        whole batch.
        Returns rows upserted. Raises on failure — never returns 0 to mean
        "failed silently."
        """
        if not episodes:
            return 0
        rows = [
            {
                "season_id":      season_id,
                "episode_number": ep["episode_number"],
                "name":           ep.get("name", ""),
                "runtime":        ep.get("runtime"),
                "air_date":       ep.get("air_date") or None,
            }
            for ep in episodes
            if ep.get("episode_number") is not None
        ]
        if not rows:
            return 0
        rows = _dedupe_by_conflict_key(rows, ("season_id", "episode_number"))
        try:
            self.client.table("media_episodes").upsert(
                rows, on_conflict="season_id,episode_number"
            ).execute()
            print(f"[Supabase] Upserted {len(rows)} episode(s) for season_id={season_id}.")
            return len(rows)
        except Exception as exc:
            print(f"[Supabase] Error upserting episodes for season_id={season_id}: {exc}")
            raise

    def update_tv_runtime(self, media_id: str) -> int | None:
        """
        Compute average runtime across all episodes for a TV show and update media.runtime.
        Skips null/0 values. Returns the computed average or None if no data.

        The average is computed server-side by the get_avg_episode_runtime
        RPC rather than by pulling every episode row across the wire. The
        old form selected media_episodes with a media_seasons!inner embed
        (an INNER JOIN LATERAL) just to reduce it to one integer in Python,
        once per show inside the per-title loops in backfill_seasons.py and
        enrich_new_titles.py — 15,980 calls averaging 219ms and peaking at
        7,932ms against an 8s statement_timeout, i.e. the single most
        expensive statement in the database and a real timeout risk.

        The RPC skips NULL and 0 runtimes, matching the `if r.get("runtime")`
        filter this used to do in Python, and returns NULL when a show has
        no usable runtimes — in which case media.runtime is left untouched
        and None is returned, exactly as the old empty-list path did.
        """
        try:
            avg = (
                self.client.rpc("get_avg_episode_runtime", {"p_media_id": media_id})
                .execute()
                .data
            )
            if avg is None:
                return None
            avg = int(avg)
            self.client.table("media").update({"runtime": avg}).eq("id", media_id).execute()
            return avg
        except Exception as exc:
            print(f"[Supabase] Error updating TV runtime for media_id={media_id}: {exc}")
            return None

    def upsert_credits(
        self,
        media_id: str,
        directors: list[dict],
        writers: list[dict],
        cast: list[dict],
        created_by: list[dict] | None = None,
        producers: list[dict] | None = None,
    ) -> int:
        """
        Upsert credit rows into media_credits.
        Roles: "director", "writer", "cast", "created_by", "producer".
        Conflict key: (media_id, name, role). TMDB sometimes lists the same
        person twice (dual cast roles, duplicate crew entries) — writers
        and producers are already deduped upstream in TmdbClient.get_credits,
        but directors/cast/created_by aren't, so this is deduped by conflict
        key here too (see _dedupe_credit_rows), keeping the richer duplicate.
        This is the confirmed root cause of ~40 titles losing ALL credits at
        once: Postgres rejects the whole upsert batch if it contains two
        rows with the same conflict key, not just the duplicate row.
        Returns total rows upserted. Raises on failure — never returns 0 to
        mean "failed silently."
        """
        # profile_path is carried for the roles TMDB actually gives headshots
        # for (cast, director, created_by); writers/producers are stored with
        # None. Since it's a plain value column and the conflict key stays
        # (media_id, name, role), re-upserting an existing person UPDATES
        # their profile_path rather than inserting a duplicate row.
        rows: list[dict] = []

        for p in directors:
            rows.append({"media_id": media_id, "name": p["name"], "role": "director", "order": None, "character": None, "profile_path": p.get("profile_path")})

        for i, p in enumerate(writers):
            rows.append({"media_id": media_id, "name": p["name"], "role": "writer", "order": p.get("order", i + 1), "character": None, "profile_path": None})

        for p in cast:
            rows.append({"media_id": media_id, "name": p["name"], "role": "cast", "order": p.get("order"), "character": p.get("character", ""), "profile_path": p.get("profile_path")})

        for p in (created_by or []):
            rows.append({"media_id": media_id, "name": p["name"], "role": "created_by", "order": None, "character": None, "profile_path": p.get("profile_path")})

        for p in (producers or []):
            rows.append({"media_id": media_id, "name": p["name"], "role": "producer", "order": None, "character": None, "profile_path": None})

        if not rows:
            return 0

        rows = _dedupe_credit_rows(rows)

        try:
            self.client.table("media_credits").upsert(
                rows,
                on_conflict="media_id,name,role",
            ).execute()
            print(f"[Supabase] Upserted {len(rows)} credit(s) for media_id={media_id}.")
            return len(rows)
        except Exception as exc:
            print(f"[Supabase] Error upserting credits for media_id={media_id}: {exc}")
            raise

    def upsert_trailers(self, media_id: int, trailers: list[dict]) -> int:
        """
        Upsert trailer rows into media_trailers for the given media row.
        Conflict key: (media_id, youtube_key). Deduped by that key before
        upserting (see _dedupe_by_conflict_key) — TMDB's /videos endpoint
        can plausibly list the same underlying video twice (duplicate
        entries with the same key), so this isn't just defensive.
        Returns the number of rows upserted. Raises on failure — never
        returns 0 to mean "failed silently."
        """
        if not trailers:
            return 0

        rows = [
            {
                "media_id":     media_id,
                "youtube_key":  v["key"],
                "name":         v.get("name", ""),
                "type":         v.get("type", ""),
                "published_at": v.get("published_at"),
            }
            for v in trailers
            if v.get("key")
        ]

        if not rows:
            return 0

        rows = _dedupe_by_conflict_key(rows, ("media_id", "youtube_key"))

        try:
            self.client.table("media_trailers").upsert(
                rows,
                on_conflict="media_id,youtube_key",
            ).execute()
            print(f"[Supabase] Upserted {len(rows)} trailer(s) for media_id={media_id}.")
            return len(rows)
        except Exception as exc:
            print(f"[Supabase] Error upserting trailers for media_id={media_id}: {exc}")
            raise

    def upsert_release_dates(self, media_id: str, by_region: dict[str, dict[int, str]] | None) -> int:
        """
        Upsert one title's release dates into public.media_release_dates
        (B5.11): one row per country and TMDb release type, from
        {region: {release_type: 'YYYY-MM-DD'}} as tmdb.regional_release_dates
        parses it. Conflict key: the primary key (media_id, region,
        release_type), deduped by it before upserting (see
        _dedupe_by_conflict_key). updated_at is now on every row: the column's
        DEFAULT fires on an INSERT only, and an upsert that updates must say
        when. Never a delete: a release TMDb stops listing stays.

        An empty dict writes nothing and makes no request. Returns the rows
        upserted. Raises on failure — never returns 0 to mean "failed
        silently."
        """
        now = datetime.now(timezone.utc).isoformat()
        rows = [
            {"media_id": media_id, "region": region, "release_type": kind, "release_date": day, "updated_at": now}
            for region, dates in (by_region or {}).items()
            for kind, day in (dates or {}).items()
        ]
        if not rows:
            return 0
        rows = _dedupe_by_conflict_key(rows, ("media_id", "region", "release_type"))
        self.client.table(RELEASE_DATES_TABLE).upsert(rows, on_conflict="media_id,region,release_type").execute()
        return len(rows)

    def upsert_certifications(self, media_id: str, by_region: dict[str, str] | None) -> int:
        """
        Upsert one title's certifications into public.media_certifications
        (B5.11): one row per country, from {region: certification} as
        tmdb.regional_certifications parses it (never blank: the server's
        CHECK refuses one). Conflict key: the primary key (media_id, region),
        deduped by it before upserting. updated_at is now on every row, as in
        upsert_release_dates. Never a delete: a rating TMDb stops listing
        stays.

        An empty dict writes nothing and makes no request. Returns the rows
        upserted. Raises on failure.
        """
        now = datetime.now(timezone.utc).isoformat()
        rows = [
            {"media_id": media_id, "region": region, "certification": certification, "updated_at": now}
            for region, certification in (by_region or {}).items()
        ]
        if not rows:
            return 0
        rows = _dedupe_by_conflict_key(rows, ("media_id", "region"))
        self.client.table(CERTIFICATIONS_TABLE).upsert(rows, on_conflict="media_id,region").execute()
        return len(rows)

    def upsert_translations(self, media_id: str, by_locale: dict[str, dict[str, str | None]] | None) -> int:
        """
        Upsert one title's text into public.media_translations (B5.12): one
        row per locale, from {locale: {"title", "overview"}} as
        tmdb.title_translations parses it (never a blank field, never a
        locale with neither: the server's CHECKs refuse both). Both fields go
        as parsed — one TMDb no longer has is sent as NULL. Conflict key: the
        primary key (media_id, locale), deduped by it before upserting.
        updated_at is now on every row, as in upsert_release_dates. Never a
        delete: a locale that now has neither is not sent, so its old row
        stays.

        An empty dict writes nothing and makes no request. Returns the rows
        upserted. Raises on failure.
        """
        now = datetime.now(timezone.utc).isoformat()
        rows = [
            {"media_id": media_id, "locale": locale, "title": (fields or {}).get("title"),
             "overview": (fields or {}).get("overview"), "updated_at": now}
            for locale, fields in (by_locale or {}).items()
        ]
        if not rows:
            return 0
        rows = _dedupe_by_conflict_key(rows, ("media_id", "locale"))
        self.client.table(TRANSLATIONS_TABLE).upsert(rows, on_conflict="media_id,locale").execute()
        return len(rows)

    def update_title_countries(self, media_id: str, countries: dict[str, list[str]] | None) -> int:
        """
        Write one title's countries into public.media (B5.15): ONE UPDATE by
        id of origin_country and production_countries as tmdb.title_countries
        parses them, carrying only the keys given — a key not given keeps its
        column as it is (NULL stays never read), and an empty list writes {}
        (read, TMDb lists none). A key that is not one of the two is never
        sent.

        Nothing to write makes no request and returns 0; otherwise returns 1
        once the UPDATE was sent without raising — like the other writers here,
        it counts what it sent: a PATCH whose id matches no row (the title
        deleted meanwhile) is not an error, and still counts 1. Raises on
        failure — never returns 0 to mean "failed silently."
        """
        payload = {key: list(codes) for key, codes in (countries or {}).items() if key in COUNTRY_KEYS}
        if not payload:
            return 0
        self.client.table("media").update(payload).eq("id", media_id).execute()
        return 1

    def upload_image(self, bucket: str, path: str, image_bytes: bytes, content_type: str = "image/jpeg",
                     cache_seconds: int | None = None) -> str | None:
        """Upload image_bytes to Supabase Storage and return the public URL, or None on failure.

        *cache_seconds* (B5.8) asks for that cache on the object: storage3
        sends it as the multipart cacheControl field — the one the server
        stores — and as `cache-control: max-age=…`. Without it the request is
        what it always was, and the server stores no-cache."""
        file_options = {"content-type": content_type, "upsert": "true"}
        if cache_seconds is not None:
            file_options["cache-control"] = str(cache_seconds)  # storage3 prefixes max-age= itself
        try:
            self.client.storage.from_(bucket).upload(
                path=path,
                file=image_bytes,
                file_options=file_options,
            )
            return self.get_public_url(bucket, path)
        except Exception as exc:
            print(f"[Supabase] Error uploading image to {bucket}/{path}: {exc}")
            return None

    def get_public_url(self, bucket: str, path: str) -> str:
        """Return the public URL for a file stored in Supabase Storage."""
        return self.client.storage.from_(bucket).get_public_url(path)

    def get_bot_state(self, key: str) -> dict | list | str | int | float | bool | None:
        """
        Return the jsonb value stored under *key* in bot_state, or None if
        the key genuinely has no stored value yet.

        Raises on a read failure (network, auth, etc.) instead of also
        returning None for that case — a caller that can't tell "no prior
        state" apart from "the read failed" risks silently resetting state
        it should have left untouched (e.g. a cursor) on a transient blip.
        Callers that want the old graceful-degrade-to-default behavior
        should catch this explicitly.

        Deliberately uses a plain .select() rather than .maybe_single() —
        in this supabase-py version, .execute() on a maybe_single() query
        returns None (not a response object) for zero matching rows, which
        turned the perfectly normal "key not set yet" case into an
        AttributeError on row.data that looked like a genuine failure to
        every caller. A plain .select() always returns a response object
        with a .data list, empty or not, so "zero rows" and "the request
        itself failed" stay distinguishable.
        """
        response = (
            self.client.table("bot_state")
            .select("value")
            .eq("key", key)
            .execute()
        )
        rows = response.data or []
        return rows[0]["value"] if rows else None

    def set_bot_state(self, key: str, value) -> None:
        """Upsert *value* (any JSON-serializable object) under *key* in bot_state."""
        try:
            self.client.table("bot_state").upsert(
                {"key": key, "value": value, "updated_at": datetime.now(timezone.utc).isoformat()},
                on_conflict="key",
            ).execute()
        except Exception as exc:
            print(f"[Supabase] Error writing bot_state[{key}]: {exc}")
            raise

    def get_media_ids_by_tmdb_ids(self, tmdb_ids: list[int]) -> dict[int, int]:
        """
        Return a {tmdb_id: internal id} map for whichever of *tmdb_ids*
        already exist in public.media. Used by sync_changes.py to tell
        which changed ids are new inserts vs. existing rows in one batch
        instead of a query per id.

        Chunked at 200 ids per request to stay well under PostgREST's URL
        length limit for `.in_()` filters.
        """
        mapping: dict[int, int] = {}
        chunk_size = 200
        for i in range(0, len(tmdb_ids), chunk_size):
            chunk = tmdb_ids[i:i + chunk_size]
            try:
                response = (
                    self.client.table("media")
                    .select("id, tmdb_id")
                    .in_("tmdb_id", chunk)
                    .execute()
                )
            except Exception as exc:
                print(f"[Supabase] Error looking up media ids for a chunk of tmdb_ids: {exc}")
                continue
            for row in response.data or []:
                mapping[row["tmdb_id"]] = row["id"]
        return mapping

    def get_media_poster_state_by_tmdb_ids(self, tmdb_ids: list[int]) -> dict[int, dict]:
        """
        Return {tmdb_id: {"id": media_id, "poster_path": stored_poster_path,
        "media_type": stored_media_type}} for whichever of *tmdb_ids* already
        exist in public.media. Used by main.py's Step 8b to detect when TMDB's
        primary poster has changed for a title already in the catalog, without
        a second per-title query.

        media_type since B5.5: tmdb_id is one UNIQUE column here, but TMDb
        numbers movies and shows separately, so the stored row under a
        candidate's number can be the other type — Step 8b must not write a
        show's poster onto a movie (or the reverse). One column more on the
        same read, rather than a second one through get_catalog_tmdb_index.

        Chunked at 200 ids per request, same as get_media_ids_by_tmdb_ids
        above — a 1000-id .in_() list produces an ~8 KB query URL, which can
        trip the Supabase gateway's header-size limit (414) well before
        PostgREST's own ~1000-row response cap even comes into play. 200
        keeps the URL comfortably small.
        """
        index: dict[int, dict] = {}
        chunk_size = 200
        for i in range(0, len(tmdb_ids), chunk_size):
            chunk = tmdb_ids[i:i + chunk_size]
            try:
                response = (
                    self.client.table("media")
                    .select("id, tmdb_id, poster_path, media_type")
                    .in_("tmdb_id", chunk)
                    .execute()
                )
            except Exception as exc:
                print(f"[Supabase] Error looking up poster state for a chunk of tmdb_ids: {exc}")
                continue
            for row in response.data or []:
                index[row["tmdb_id"]] = {"id": row["id"], "poster_path": row.get("poster_path"),
                                         "media_type": row.get("media_type")}
        return index

    def set_tmdb_missing(self, media_id: int) -> None:
        """
        Stamp tmdb_missing_at = now() on the media row — soft-flag a title
        TMDB 404s on. Never deletes the row, and tmdb_missing_at is never
        cleared automatically once set.
        """
        now = datetime.now(timezone.utc).isoformat()
        try:
            self.client.table("media").update({"tmdb_missing_at": now}).eq("id", media_id).execute()
        except Exception as exc:
            print(f"[Supabase] Error setting tmdb_missing_at for media_id={media_id}: {exc}")

    # ------------------------------------------------------------------
    # Trakt integration — sync_trakt.py (the app reads these columns; the
    # «shadow mode» label was dropped in B5.1, and here in B5.5)
    # ------------------------------------------------------------------

    def get_catalog_tmdb_index(self, tmdb_ids: list[int]) -> dict[int, dict]:
        """
        Return {tmdb_id: {"id": <uuid>, "media_type": <str>}} for whichever
        of *tmdb_ids* already exist in public.media. Used by sync_trakt.py
        to know which Trakt list items we actually have (and log the
        misses) before writing any trakt_* column, and to guard against
        writing a movie's Trakt signals onto a same-numbered tv row or vice
        versa (tmdb_id is unique per media_type at TMDB, not globally, but
        this table's tmdb_id column is a single UNIQUE constraint).

        Chunked at 200 ids per request, same as get_media_ids_by_tmdb_ids.
        """
        index: dict[int, dict] = {}
        chunk_size = 200
        for i in range(0, len(tmdb_ids), chunk_size):
            chunk = tmdb_ids[i:i + chunk_size]
            try:
                response = (
                    self.client.table("media")
                    .select("id, tmdb_id, media_type")
                    .in_("tmdb_id", chunk)
                    .execute()
                )
            except Exception as exc:
                print(f"[Supabase] Error looking up catalog index for a chunk of tmdb_ids: {exc}")
                continue
            for row in response.data or []:
                index[row["tmdb_id"]] = {"id": row["id"], "media_type": row["media_type"]}
        return index

    def update_trakt_list_signals(self, tmdb_id: int, fields: dict, synced_at_iso: str) -> None:
        """
        Narrow update of Trakt list-derived signal columns on an existing
        media row, keyed by tmdb_id — never touches any other column
        (unlike upsert_media, which would reset every field not present in
        its payload).

        *fields* may contain any subset of: trakt_watchers_week,
        trakt_trending_rank, trakt_anticipated_score, trakt_rating,
        trakt_vote_count. Always stamps trakt_synced_at = synced_at_iso so
        decay_trakt_heat() can later tell this row was refreshed this run.
        A None clears its column: since B5.19 sync_trakt sends None for a
        list the title is not in (and leaves out a list that came back
        empty), never for trakt_rating or trakt_vote_count.
        """
        payload = {**fields, "trakt_synced_at": synced_at_iso}
        try:
            self.client.table("media").update(payload).eq("tmdb_id", tmdb_id).execute()
        except Exception as exc:
            print(f"[Supabase] Error updating trakt list signals for tmdb_id={tmdb_id}: {exc}")

    def decay_trakt_heat(self, run_start_iso: str) -> tuple[int, int]:
        """
        Null out trakt_watchers_week, trakt_trending_rank, and
        trakt_anticipated_score on any row whose trakt_synced_at predates
        *run_start_iso* — i.e. it didn't appear this run on any of the three
        lists that update media (the daily list, B5.18, stamps no row), so
        its old heat numbers are stale. A row never synced (NULL) is left
        alone. Returns (rows decayed, calls made).

        Through public.trakt_decay_heat(p_before, p_limit) — migration
        20261025160000 — which touches only rows that still carry one of the
        three signals, at most p_limit of them a call, oldest stamp first.
        Called again while a call returns TRAKT_DECAY_PAGE; at most
        TRAKT_DECAY_MAX_CALLS calls (10,000 rows), a ceiling a day's lists
        cannot reach (six lists of 300) — never an endless loop. (It used to
        be one UPDATE over every row ever stamped, through a scan of media:
        over PostgREST's 8 s on every run since the table grew, so titles
        that fell off Trakt's lists kept their heat. B5.1 replaced it.)

        A missing function propagates — sync_trakt fails fast on it, Phase A
        fails loudly by design. Any other error is logged with what landed so
        far and ends the loop: Phase B must still run.

        trakt_rating/trakt_vote_count (Trakt's all-time rating, not a
        weekly list-membership signal) are deliberately left untouched —
        falling off the weekly watched/trending/anticipated lists doesn't
        mean the rating became stale.
        """
        decayed = calls = 0
        while calls < TRAKT_DECAY_MAX_CALLS:
            calls += 1
            try:
                n = _rpc_int(
                    self.client.rpc("trakt_decay_heat", {"p_before": run_start_iso, "p_limit": TRAKT_DECAY_PAGE})
                    .execute()
                    .data
                )
            except Exception as exc:
                if is_missing_function(exc):
                    raise
                print(
                    f"[Supabase] Error decaying stale trakt heat after {decayed} title(s) in {calls} call(s): {exc}"
                )
                break
            decayed += n
            if n < TRAKT_DECAY_PAGE:
                break
        return decayed, calls

    def remember_trakt_signals(self, rows: list[dict], synced_at_iso: str) -> int:
        """
        What Phase A learned from Trakt's lists, kept: ONE call to
        public.trakt_remember_signals(p_rows, p_synced_at) — migration
        TRAKT_MEMORY_MIGRATION (B5.18) — which writes public.trakt_title_signals,
        where the highest value stays, so a title keeps its anticipated score
        there after it premieres and leaves /anticipated, whatever Phase A
        does to media.trakt_anticipated_score (since B5.19 an update nulls it
        once the title leaves /anticipated, unless that list came back empty,
        and the decay once the title is on none of the three lists).

        *rows* items are {"media_id": <media.id>, ...} with only the keys that
        have a value among anticipated (list_count of /anticipated),
        watchers_day (watcher_count of /watched/daily), network and
        first_aired (a show's, from a list asked with extended=full). p_rows
        goes as a JSON array, never a string. Returns the integer the server
        answers.

        Not retried: any error propagates, PGRST202 included — sync_trakt
        says one line and the run goes on; nothing is kept for later, and the
        next run sends all that its own lists hold.
        """
        return _rpc_int(
            self.client.rpc("trakt_remember_signals", {"p_rows": list(rows), "p_synced_at": synced_at_iso})
            .execute()
            .data
        )

    def latest_trakt_list_sync(self) -> datetime | None:
        """
        How fresh Trakt's lists are, for Trakt Lists' hourly schedule (B5.18):
        the newest trakt_synced_at among tv rows that carry one of the three
        list signals (trakt_watchers_week, trakt_trending_rank,
        trakt_anticipated_score), as an aware datetime; None when no such row
        exists. tv because Phase A writes movies first: a run that died
        halfway does not count as fresh. ONE read — or_ of the three "not
        null", newest first, one row — the shape media_trakt_heat_live_idx
        serves in under 1 ms (measured by Claude). Any error propagates:
        sync_trakt says so and runs.
        """
        response = (
            self.client.table("media")
            .select("trakt_synced_at")
            .eq("media_type", "tv")
            .or_("trakt_watchers_week.not.is.null,trakt_trending_rank.not.is.null,"
                 "trakt_anticipated_score.not.is.null")
            .order("trakt_synced_at", desc=True)
            .limit(1)
            .execute()
        )
        rows = response.data or []
        return _aware_stamp(rows[0].get("trakt_synced_at")) if rows else None

    def get_titles_for_related_drain(self, limit: int, before_iso: str) -> list[dict]:
        """
        One slice of sync_trakt.py's related-drain queue, from the server:
        public.trakt_related_queue(p_limit, p_before) — migration
        20261024210000, recreated by 20261025160000 — six columns per row:
        id, tmdb_id, imdb_id (nullable; absent on a server still on B5's
        five-column form, so the caller reads it with .get), media_type,
        title, popularity. Titles with tmdb_missing_at IS NULL, never stamped
        OR stamped before *before_iso* (strict <; the fix date: every older
        stamp came from the wrong /related path), in the app's order — in US
        theatres, then inside a home-rail universe, then popularity, then
        newest; capped at 10,000 on the server. Since 20261025160000 the
        pending set is a partial index in that order: milliseconds a slice
        (179 ms cold in the rehearsal) instead of B5's seq scan and sort
        (2.5 s alone, past PostgREST's 8 s under the other jobs' load).

        One call is ONE slice. PostgREST trims every response to 1,000 rows,
        the RPC's included, so the caller asks for at most 1,000 and asks
        again after stamping — each call recomputes the queue, so the titles
        just stamped drop out.

        A transient failure is retried, B3.1's rule for fetch_queue: a 5xx
        from PostgREST or Cloudflare (503, 520–524 as APIError.code; PostgREST's
        own PGRST000–PGRST003), a statement cancelled by the 8 s timeout
        (57014), or a dropped/timed-out connection (httpx's TimeoutException,
        NetworkError, RemoteProtocolError) — three attempts, 2 s then 4 s
        apart. The function is STABLE and has no side effects, so a retry is
        safe. Anything else propagates at once, PGRST202 included: sync_trakt
        turns a missing function into its fail-fast.

        (This used to page the table itself with .range() in <=1000-row
        chunks — trakt_related_synced_at IS NULL, tmdb_missing_at IS NULL,
        popularity desc — which never returned to titles stamped by the wrong
        path, and drained in an order the app does not show. B5 replaced it.)
        """
        for attempt in range(1, _RPC_ATTEMPTS + 1):
            try:
                return (
                    self.client.rpc("trakt_related_queue", {"p_limit": limit, "p_before": before_iso})
                    .execute()
                    .data or []
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                transient = isinstance(exc, _TRANSIENT_RPC_ERRORS) or str(code) in _TRANSIENT_RPC_CODES
                if not transient or attempt >= _RPC_ATTEMPTS:
                    raise
                delay = _RPC_RETRY_DELAYS[attempt - 1]
                message = str(getattr(exc, "message", None) or exc)
                detail = f"{message[:200]} (code {code})" if code is not None else message[:200]
                print(
                    f"[Supabase] trakt_related_queue RPC failed (attempt {attempt} of {_RPC_ATTEMPTS}): "
                    f"{type(exc).__name__}: {detail} — retrying in {delay} s"
                )
                time.sleep(delay)

    def write_related(self, media_id_uuid: str, rows: list[dict], synced_at_iso: str) -> int:
        """
        One title of the related drain, written whole: ONE call to
        public.trakt_replace_related(p_media_id, p_rows, p_synced_at) —
        migration 20261025160000 — which deletes the title's media_related
        rows, inserts *rows* and stamps media.trakt_related_synced_at, in one
        transaction. The stamp can no longer land without its rows, nor the
        rows without the stamp (B5's DELETE + INSERT + PATCH could).

        *rows* items carry exactly related_tmdb_id, related_media_type and
        rank (the server adds source and synced_at); [] for a title with
        none, which still stamps it. p_rows goes as a JSON array. Returns the
        rows the server wrote — a title Trakt listed twice is one row.

        Not retried: any error propagates (22023 bad input, P0002 no such
        media row, a constraint's 23503/23514, PGRST202 when the function is
        missing), so the caller counts it and the title stays unstamped —
        the queue serves it again.
        """
        payload = [
            {"related_tmdb_id": r["related_tmdb_id"], "related_media_type": r["related_media_type"], "rank": r["rank"]}
            for r in rows
        ]
        return _rpc_int(
            self.client.rpc(
                "trakt_replace_related",
                {"p_media_id": media_id_uuid, "p_rows": payload, "p_synced_at": synced_at_iso},
            )
            .execute()
            .data
        )

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    def get_titles_to_reverify(self, today: date, limit: int | None = None) -> list[dict]:
        """
        Return titles whose streaming availability should be re-checked today,
        split into two budgeted lanes that sum to *limit*.

        HOT lane (hot_budget = limit - cold_slice) — anything with a live
        availability story:
          - Coming Soon          (release_date > today)              — every 7 days or never checked
          - In Theatres recent   (in theatres, released ≤ 60d ago)   — every 7 days
          - In Theatres old      (in theatres, released > 60d ago)   — every 7 days
          - Streamable           (is_streamable_now = true)          — every 7 days
          - Recent (90-365d ago) critical streaming window           — every 7 days or never checked
          - TV released ≤ 30 days ago, not streamable               — every 3 days
          - TV released 30-90 days ago, not streamable              — every 7 days
          - TV released > 90 days ago, not streamable               — every 7 days
        and, since B5.16, ahead of those buckets, one read of the MARKED titles
        (providers_empty_since within PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS, 30,
        days; last checked before three days ago) — every 4 days, the 3-day
        rule comparing dates. They head the list, the oldest-first cut never
        drops them, and they take places in hot_budget, never add one: the
        buckets fill what is left, deduped against them, and so is the cold
        lane. A hot_budget of 0 makes no such read; a server without the column
        gets one line naming EMPTY_MIGRATION and the lanes as before.

        COLD lane (cold_slice, default 500, env REVERIFY_COLD_SLICE) — the
        old non-streamable movie catalog:
          - movies, released > 365d ago, not streamable, not in theatres
            — every 90 days or never checked
        in two reads that together return at most cold_slice, both on that
        whole predicate (and tmdb_missing_at IS NULL), no title twice:
          1. since B5.14, the ones with COLD_LANE_MIN_VOTE_COUNT (50) votes
             or more, the never-checked first, then the oldest check, then
             by id;
          2. only when the first left places free, the rest of the pool by
             popularity_score DESC with NULLS LAST, then by id (the lane's
             one order until B5.14).

        Why the split: the cold catalog (coverage_sweep's historical
        backfill) enters with streaming_last_checked = NULL, so under the
        old single-queue design it sorted to the very front and flooded out
        hot content — thousands of obscure never-checked old titles
        crowding out the titles whose availability actually changes. The
        cold lane gets a reserved, bounded slice instead of the whole queue.

        Why the first read: an old film that is neither streamable nor in
        theatres is in the catalogue the app shows mostly by its votes (50 is
        the door's DOOR_MIN_VOTE_COUNT, filters.py; copied here because
        filters imports this module), so its providers are the ones a person
        sees, and the oldest check among them is the stalest answer on a
        screen. Until B5.14 the lane was ordered by popularity_score alone,
        to drain first "the old movies people might actually search for";
        compute_popularity_score does not rank them so: an old film with a
        handful of votes scores near the top (on 15/12, a 2015 film with one
        vote, TMDb 60 and popularity 0.5 scored 50.41; one with 10,000 votes,
        TMDb 85 and popularity 10 scored 42.47), so that order served the
        least-voted first. The second read
        keeps it for the places left. NULLS LAST is deliberate there:
        Postgres defaults DESC to NULLS FIRST, which would refill the lane
        with the never-scored rows.

        Restricting cold to movies loses no coverage — old non-streamable
        TV is already served by the third TV bucket in the hot lane.

        Every bucket also excludes tmdb_missing_at IS NOT NULL — a title
        TMDB no longer has (soft-flagged by sync_changes.py or the
        enrichment scan, never deleted) has no availability to re-verify.

        Each hot bucket is ordered by streaming_last_checked ascending
        (nulls/never-checked first) and capped at hot_budget server-side, so
        a bucket exceeding Supabase's page size can't silently drop its
        stalest rows in favor of arbitrary ones. The merged hot set is
        re-sorted the same way and truncated to hot_budget. There is
        deliberately NO global re-sort across hot+cold at the end: cold rows
        carry NULL/old streaming_last_checked, so any such sort would pull
        them straight back to the front and undo the entire split.
        """
        if limit is None:
            limit = int(os.environ.get("REVERIFY_LIMIT", _DEFAULT_REVERIFY_LIMIT))

        cold_slice = int(os.environ.get("REVERIFY_COLD_SLICE", _DEFAULT_REVERIFY_COLD_SLICE))
        hot_budget = max(0, limit - cold_slice)

        cols = "id, tmdb_id, title, media_type, release_date, is_in_theatres, status, streaming_last_checked, popularity_score"
        today_str        = today.isoformat()
        three_days_ago   = (today - timedelta(days=3)).isoformat()
        seven_days_ago   = (today - timedelta(days=7)).isoformat()
        thirty_days_ago  = (today - timedelta(days=30)).isoformat()
        sixty_days_ago   = (today - timedelta(days=60)).isoformat()
        ninety_days_ago  = (today - timedelta(days=90)).isoformat()
        one_year_ago     = (today - timedelta(days=365)).isoformat()

        hot_results: list[dict] = []
        cold_results: list[dict] = []
        seen: set[int] = set()

        # ── MARKED titles (B5.16) ───────────────────────────────────────
        # A title whose last valid answer kept no carried name
        # (providers_empty_since, EmptyProviders) is asked again every 4 days
        # (the 3-day rule compares dates) for PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS
        # from that answer: before the 14 days that expire its rows, and after,
        # so a title TMDb lists again gets them back in days. One read, before
        # the hot buckets; its rows head the list and the oldest-first cut below
        # never drops them. They take places in hot_budget, never add one: the
        # buckets fill what is left, and the cold lane is deduped against them.
        marked: list[dict] = []
        if hot_budget > 0:
            recheck_since = (today - timedelta(days=PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS)).isoformat()
            try:
                marked = (self.client.table("media").select(cols)
                    .gte("providers_empty_since", recheck_since)
                    .lt("streaming_last_checked", three_days_ago)
                    .is_("tmdb_missing_at", "null")
                    .order("streaming_last_checked", desc=False, nullsfirst=True)
                    .limit(hot_budget)
                    .execute()).data or []
            except Exception as exc:
                if is_missing_column(exc):
                    print(f"[Supabase] WARNING: the server has no public.media.providers_empty_since — apply "
                          f"{EMPTY_MIGRATION}; tonight's queue has no marked titles, the lanes as before.")
                else:
                    print(f"[Supabase] Error fetching the marked titles to reverify: {exc}")
                marked = []
            seen.update(row["id"] for row in marked)

        def _add(rows: list[dict]) -> None:
            for row in rows:
                if row["id"] not in seen:
                    seen.add(row["id"])
                    hot_results.append(row)

        try:
            # Coming Soon — null or stale after 7 days
            _add((self.client.table("media").select(cols)
                .gt("release_date", today_str)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{seven_days_ago}")
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # In Theatres, recent release — stale after 7 days
            _add((self.client.table("media").select(cols)
                .eq("is_in_theatres", True)
                .lte("release_date", today_str)
                .gte("release_date", sixty_days_ago)
                .lt("streaming_last_checked", seven_days_ago)
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # In Theatres, older release — stale after 7 days
            _add((self.client.table("media").select(cols)
                .eq("is_in_theatres", True)
                .lt("release_date", sixty_days_ago)
                .lt("streaming_last_checked", seven_days_ago)
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # Streamable titles — stale after 7 days
            _add((self.client.table("media").select(cols)
                .eq("is_streamable_now", True)
                .lt("streaming_last_checked", seven_days_ago)
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # Recent titles (90-365d ago) — critical streaming window, stale after 7 days
            _add((self.client.table("media").select(cols)
                .lt("release_date", ninety_days_ago)
                .gte("release_date", one_year_ago)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{seven_days_ago}")
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # NOTE: the old "Old titles (> 365d ago)" bucket used to sit here.
            # It is now the COLD lane below, with its own reserved budget —
            # in the hot lane it flooded the queue, since coverage_sweep's
            # historical backfill enters with streaming_last_checked = NULL
            # and therefore sorted ahead of everything that actually changes.

            # TV: released in last 30 days, not yet streamable — stale after 3 days
            _add((self.client.table("media").select(cols)
                .eq("media_type", "tv")
                .eq("is_streamable_now", False)
                .lte("release_date", today_str)
                .gte("release_date", thirty_days_ago)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{three_days_ago}")
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # TV: released 30-90 days ago, not yet streamable — stale after 7 days
            _add((self.client.table("media").select(cols)
                .eq("media_type", "tv")
                .eq("is_streamable_now", False)
                .lt("release_date", thirty_days_ago)
                .gte("release_date", ninety_days_ago)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{seven_days_ago}")
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

            # TV: older than 90 days, not yet streamable — stale after 7 days
            _add((self.client.table("media").select(cols)
                .eq("media_type", "tv")
                .eq("is_streamable_now", False)
                .lt("release_date", ninety_days_ago)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{seven_days_ago}")
                .is_("tmdb_missing_at", "null")
                .order("streaming_last_checked", desc=False, nullsfirst=True)
                .limit(hot_budget)
                .execute()).data or [])

        except Exception as exc:
            print(f"[Supabase] Error fetching titles to reverify: {exc}")

        # Re-sort the merged HOT set (each bucket was only locally sorted),
        # nulls/never-checked first, then cap to what the marked titles left of
        # hot_budget (all of it when none is marked) — the titles cut here are
        # simply the freshest-checked, which wait one more day. The marked
        # titles go in front, never cut.
        hot_results.sort(key=lambda r: r.get("streaming_last_checked") or "")
        room = hot_budget - len(marked)
        if len(hot_results) > room:
            print(f"[Supabase] {len(hot_results)} hot titles stale, capping to the {room} oldest-checked tonight.")
            hot_results = hot_results[:room]
        hot_results = marked + hot_results

        # ── COLD lane ────────────────────────────────────────────────────
        # Old non-streamable catalog movies, in two reads that together
        # return at most cold_slice (B5.14). Both carry the lane's whole
        # predicate (_cold_pool).
        def _cold_pool():
            return (self.client.table("media").select(cols)
                .eq("media_type", "movie")
                .lt("release_date", one_year_ago)
                .eq("is_streamable_now", False)
                .eq("is_in_theatres", False)
                .or_(f"streaming_last_checked.is.null,streaming_last_checked.lt.{ninety_days_ago}")
                .is_("tmdb_missing_at", "null"))

        if cold_slice > 0:
            # First: the films the catalogue shows, by the door's own number
            # of votes, the never-checked at the front, then the oldest check.
            try:
                cold_rows = (_cold_pool()
                    .gte("vote_count", COLD_LANE_MIN_VOTE_COUNT)
                    .order("streaming_last_checked", desc=False, nullsfirst=True)
                    .order("id")
                    .limit(cold_slice)
                    .execute()).data or []
            except Exception as exc:
                print(f"[Supabase] Error fetching the cold lane's voted titles to reverify: {exc}")
                cold_rows = []

            # Second, only for the places the first left free: the rest of
            # the pool in the lane's old order, popularity_score DESC with
            # NULLS LAST (nullsfirst=False; Postgres defaults DESC to NULLS
            # FIRST). It asks for the whole slice, not just the places left:
            # a short first read holds every voted film that is due, and at
            # most that many of them can sit among these rows, so after
            # skipping them there are still enough to fill the slice.
            if len(cold_rows) < cold_slice:
                try:
                    rest = (_cold_pool()
                        .order("popularity_score", desc=True, nullsfirst=False)
                        .order("id")
                        .limit(cold_slice)
                        .execute()).data or []
                except Exception as exc:
                    print(f"[Supabase] Error fetching the rest of the cold lane's titles to reverify: {exc}")
                    rest = []
                taken = {row["id"] for row in cold_rows}
                for row in rest:
                    if len(cold_rows) >= cold_slice:
                        break
                    if row["id"] not in taken:
                        taken.add(row["id"])
                        cold_rows.append(row)

            # Defensive dedup against the hot set. The lanes are disjoint by
            # construction (hot has no old-non-streamable-movie bucket), so
            # this should be a no-op — it exists so a future edit to either
            # lane's filters can't silently double-queue a title.
            for row in cold_rows:
                if row["id"] not in seen:
                    seen.add(row["id"])
                    cold_results.append(row)

        results = hot_results + cold_results

        # Deliberately NO global re-sort across hot+cold here. Cold rows
        # carry NULL/old streaming_last_checked, so sorting the combined
        # list by that column would pull them all back to the front and
        # undo the entire point of the split.
        print(f"[Supabase] Reverify queue: {len(hot_results)} hot + "
              f"{len(cold_results)} cold = {len(results)} titles.")
        return results

    def get_movies_missing_rt_score(self, today: date) -> list[dict]:
        """
        Return released movies with no RT score that are due for a retry.

        Conditions:
          - media_type = 'movie'
          - rt_score = 0 OR rt_score IS NULL
          - release_date <= today (already released)
          - rt_last_checked IS NULL OR < today - 7 days (retry cap)

        Gates on rt_last_checked, NOT streaming_last_checked: the two
        cadences are deliberately separate cursors, so a streaming
        re-verify (main.py Step 10, sync_changes.py's refresh loop) can
        never evict a title from this RT-retry pool, and vice-versa.

        Ordered rt_last_checked ascending (never-checked first) with a
        stable id tiebreak and bounded to _RT_RETRY_LIMIT — previously this
        ran a single unordered .execute(), so it returned an arbitrary
        ≤1000 rows and never rotated, meaning the same slice of the backlog
        was retried every night while the rest was never reached. The
        partial index idx_media_movie_rt_retry backs this exact scan.
        """
        today_str        = today.isoformat()
        seven_days_ago   = (today - timedelta(days=7)).isoformat()

        try:
            response = (
                self.client.table("media")
                .select("id, tmdb_id, title, release_date, imdb_id")
                .eq("media_type", "movie")
                .or_("rt_score.eq.0,rt_score.is.null")
                .lte("release_date", today_str)
                .or_(f"rt_last_checked.is.null,rt_last_checked.lt.{seven_days_ago}")
                .order("rt_last_checked", desc=False, nullsfirst=True)
                .order("id")
                .limit(_RT_RETRY_LIMIT)
                .execute()
            )
            rows = response.data or []
        except Exception as exc:
            print(f"[Supabase] Error fetching movies missing RT score: {exc}")
            rows = []

        print(f"[Supabase] {len(rows)} released movies with missing RT score queued for retry.")
        return rows

    def get_movies_without_imdb_id(self) -> list[dict]:
        """Return movies where imdb_id IS NULL, for backfilling.

        Since B5.5 also imdb_checked_at IS NULL and tmdb_missing_at IS NULL —
        backfill_imdb_ids.py's queue rule — so backfill_rt_scores.py's phase 1
        no longer re-asks TMDb, every run, for each movie already stamped NONE
        or MISSING, nor for a title TMDb no longer has. Read whole before
        phase 1 writes, so the offset pages do not shift under the stamps.
        """
        rows: list[dict] = []
        page_size = 1000
        offset = 0

        while True:
            try:
                response = (
                    self.client.table("media")
                    .select("id, tmdb_id, title")
                    .eq("media_type", "movie")
                    .is_("imdb_id", "null")
                    .is_("imdb_checked_at", "null")
                    .is_("tmdb_missing_at", "null")
                    .range(offset, offset + page_size - 1)
                    .execute()
                )
            except Exception as exc:
                print(f"[Supabase] Error fetching movies without imdb_id: {exc}")
                break

            batch = response.data or []
            rows.extend(batch)
            if len(batch) < page_size:
                break
            offset += page_size

        print(f"[Supabase] Found {len(rows)} movies without imdb_id.")
        return rows

    # ------------------------------------------------------------------
    # The shows bot/episodes.py follows (B5.23): who, their seasons, the
    # episodes of a season, and the one season update. Every read raises on
    # failure: a half-read set never passes for a whole one.
    # ------------------------------------------------------------------

    def _pages_by_id(self, table: str, columns: str, narrow, page_size: int = 1000) -> list[dict]:
        """
        Every row of *table* that *narrow* (a function of the query) keeps,
        read in keyset pages of *page_size* by id, never a slice: a set past
        PostgREST's max-rows is read whole. *columns* must hold id. A failed
        page raises.
        """
        rows: list[dict] = []
        after = None
        while True:
            query = narrow(self.client.table(table).select(columns))
            if after is not None:
                query = query.gt("id", after)
            batch = query.order("id").limit(page_size).execute().data or []
            rows.extend(batch)
            if len(batch) < page_size:
                return rows
            after = batch[-1]["id"]

    def get_followed_shows(self, today: date) -> list[dict]:
        """
        The shows bot/episodes.py follows, each once, the most popular first
        (popularity, highest first, then id): tv rows with tmdb_missing_at
        null whose status is one of FOLLOWED_STATUSES, and those whose status
        is one of ENDED_STATUSES with a season dated in the last
        ENDED_RECENT_DAYS days, from that many days before *today* to *today*
        (a miniseries ends before we complete it). Each row:
        FOLLOWED_SHOW_COLUMNS.

        Replaces get_returning_series (B5.23), which took the first 5,000
        Returning Series by id and left the rest unasked. The first set comes
        in keyset pages of 1,000, the recent seasons too, and the Ended or
        Canceled rows by id, 100 a read. Raises on any failed read.
        """
        shows: dict = {}
        for row in self._pages_by_id(
                "media", FOLLOWED_SHOW_COLUMNS,
                lambda q: q.eq("media_type", "tv").is_("tmdb_missing_at", "null").in_("status",
                                                                                     list(FOLLOWED_STATUSES))):
            shows[row["id"]] = row
        cutoff = (today - timedelta(days=ENDED_RECENT_DAYS)).isoformat()
        recent = {row["media_id"] for row in self._pages_by_id(
            "media_seasons", "id, media_id", lambda q: q.gte("air_date", cutoff).lte("air_date", today.isoformat()))}
        ended = sorted(recent - shows.keys())
        for start in range(0, len(ended), 100):
            rows = (self.client.table("media").select(FOLLOWED_SHOW_COLUMNS)
                    .in_("id", ended[start:start + 100]).eq("media_type", "tv")
                    .is_("tmdb_missing_at", "null").in_("status", list(ENDED_STATUSES))
                    .execute().data or [])
            for row in rows:
                shows[row["id"]] = row
        return sorted(shows.values(), key=lambda row: (-(row.get("popularity") or 0.0), row["id"]))

    def get_show_seasons(self, media_ids: list) -> dict:
        """
        {media_id: [season, ...]} for *media_ids* (every id a key, [] when it
        has none), each season id, media_id, season_number, name,
        episode_count, air_date and poster_url (B5.29: which season posters
        bot/episodes.py copies), in keyset pages. Raises on failure: a
        failed read must never pass for shows without seasons (B5.23).
        """
        seasons: dict = {media_id: [] for media_id in media_ids}
        for row in self._pages_by_id("media_seasons",
                                     "id, media_id, season_number, name, episode_count, air_date, poster_url",
                                     lambda q: q.in_("media_id", list(media_ids))):
            seasons.setdefault(row["media_id"], []).append(row)
        return seasons

    def get_stored_episodes(self, season_id: str) -> dict:
        """
        {episode_number: row} of one season's media_episodes rows (id,
        episode_number, name, runtime, air_date), in keyset pages. Raises on
        failure (B5.23).
        """
        return {row["episode_number"]: row
                for row in self._pages_by_id("media_episodes", "id, episode_number, name, runtime, air_date",
                                             lambda q: q.eq("season_id", season_id))}

    def update_season(self, season_id: str, fields: dict) -> None:
        """
        One UPDATE of a media_seasons row by id with *fields* (name, air_date
        and episode_count are the ones bot/episodes.py sends). Never
        upsert_seasons for a season we have: its payload carries poster_url
        and would empty it (B5.23). Raises on failure.
        """
        self.client.table("media_seasons").update(dict(fields)).eq("id", season_id).execute()

    def update_season_poster(self, media_id: str, season_number: int, poster_url: str) -> None:
        """
        One UPDATE of media_seasons.poster_url alone, by media_id AND
        season_number: the season poster bot/episodes.py copied (B5.29).
        Never upsert_seasons, which writes every column. Raises on failure.
        """
        (self.client.table("media_seasons").update({"poster_url": poster_url})
         .eq("media_id", media_id).eq("season_number", season_number).execute())

    def get_existing_tmdb_ids(self) -> set[int]:
        """
        Return the set of all tmdb_ids already present in public.media.

        Used in main.py to skip OMDb / provider lookups for titles we have
        already processed, preserving API quota on re-runs.

        Fetches in pages of 1 000 rows to handle large tables safely — the
        Supabase client's default page size is 1 000 and silently truncates
        larger result sets without a range header.
        """
        print("[Supabase] Loading existing tmdb_ids...")

        existing: set[int] = set()
        page_size = 1000
        offset = 0

        while True:
            try:
                response = (
                    self.client.table("media")
                    .select("tmdb_id")
                    .range(offset, offset + page_size - 1)
                    .execute()
                )
            except Exception as exc:
                print(f"[Supabase] Error fetching existing ids at offset {offset}: {exc}")
                break

            rows = response.data or []
            for row in rows:
                existing.add(row["tmdb_id"])

            # Stop when we receive fewer rows than the page size — last page
            if len(rows) < page_size:
                break

            offset += page_size

        print(f"[Supabase] Found {len(existing)} existing tmdb_ids in DB.")
        return existing
