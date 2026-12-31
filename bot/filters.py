"""
Shared title-quality filtering and bare-insert-building pieces used across
ingestion entry points (bulk_import.py, main.py, sync_changes.py,
coverage_sweep.py, and since B5.19 sync_trakt.py's awaited titles).
"""

import re
from datetime import date, timedelta

from .supabase_client import ALLOWED_PROVIDERS

# Single source of truth for which original languages the catalog accepts.
# Previously duplicated as bulk_import.py's function-local _ALLOWED_LANGUAGES
# and main.py's module-level copy of the same set — both now import this
# instead of maintaining their own copy.
ALLOWED_LANGUAGES = {'en', 'es', 'fr', 'de', 'ko', 'ja', 'pt', 'it', 'zh', 'tl'}

# The old bar: until B5.13, sync_changes.py's quality bar for the daily
# /changes feed (and coverage_sweep.py's). Deliberately
# much more permissive than bulk_import.py's tiered vote-count filter:
# /changes surfaces effectively every id TMDB touched that day — including
# a lot of low-quality/spam titles — not a curated discover list, so this
# only needs to keep out the obvious junk, not do fine-grained curation.
# Since B5.13 both entrances go through the catalogue's door below instead,
# and nothing in bot/ calls this bar (tests/test_door_entrances.py checks
# it); it stays, untouched, and tests/test_catalogue_door.py pins its text.
SYNC_MIN_VOTE_COUNT = 3
SYNC_MIN_POPULARITY = 2.0
SYNC_RECENCY_DAYS   = 730


def passes_sync_quality_filter(item: dict) -> bool:
    """
    Return True if a title payload clears the bar for a bare insert.

    Accepts either shape: a /movie or /tv detail payload (as returned by
    TmdbClient._get) used by sync_changes.py's daily /changes sync, or a
    raw /discover/{movie|tv} list-item used by coverage_sweep.py's
    historical sweep — both carry the same field names this checks
    (poster_path, original_language, adult, vote_count, popularity,
    release_date/first_air_date), so no per-caller branching is needed.

    Requires a poster, an allowed original_language, include_adult=false
    (movies only — TV payloads don't carry an `adult` field, so this check
    is a no-op for TV), and at least one of: vote_count >= 3,
    popularity >= 2.0, or released within the last 730 days.
    """
    if not item.get("poster_path"):
        return False
    if item.get("original_language") not in ALLOWED_LANGUAGES:
        return False
    if item.get("adult"):
        return False

    vote_count = item.get("vote_count") or 0
    popularity = item.get("popularity") or 0.0

    release_date_str = item.get("release_date") or item.get("first_air_date")
    is_recent = False
    if release_date_str:
        try:
            release_date_obj = date.fromisoformat(release_date_str[:10])
            is_recent = (date.today() - release_date_obj).days <= SYNC_RECENCY_DAYS
        except ValueError:
            pass

    return vote_count >= SYNC_MIN_VOTE_COUNT or popularity >= SYNC_MIN_POPULARITY or is_recent


# THE CATALOGUE'S DOOR (B5.13). A new title enters only if the app would show
# it. The bar above let in a title with three votes, a popularity of two, or
# any release date within 730 days, and that last clause was also true for
# every FUTURE date (the difference is negative), so a title "released" in
# 2099 with no votes went in. From August to 14/12 that bar let in 177,345
# titles, and of the 8,910 that came in the last month only 14 % were titles
# the app would show. The door is the app's floor, decided on 14/12:
#
#   REJECT from the item alone, whatever else is true: no poster_path, an
#     original_language outside ALLOWED_LANGUAGES, a truthy adult, or a title
#     (`title`, or a show's `name`) with the spam shape.
#   ADMIT from the item alone: DOOR_MIN_VOTE_COUNT votes or more; or a release
#     date AFTER today with popularity DOOR_AWAITED_MIN_POPULARITY or more; or a
#     release date from DOOR_RECENT_DAYS ago to today, both ends included, with
#     popularity DOOR_RECENT_MIN_POPULARITY or more.
#   Otherwise ASK THE PROVIDERS: admit when there is at least one name under
#     flatrate, rent or buy in at least one of DOOR_REGIONS that the app
#     carries; reject when there is none.
#
# A NAME COUNTS ONLY WHEN THE APP CARRIES IT (B5.13.1): the name, whole, is in
# supabase_client.ALLOWED_PROVIDERS, the one set the writers keep a provider
# by (main.py's Steps 9 and 10, backfill_streaming.py, sync_changes.py's
# refresh). The server counts a title as watchable from the rows those writers
# keep, so a title whose only providers are outside that set has nowhere the
# app can send anyone, and would enter the catalogue only to stay hidden.
# The set is imported, never copied.
#
# Two steps, so a caller pays for the providers only when the answer needs
# them: door_verdict() reads the item alone, and only its "ask" needs
# door_admits_on_providers(). The table that pins it is
# tests/catalogue_door_cases_20261215.json (the first one,
# tests/catalogue_door_cases_20261214.json, stays and is read by nothing).
# Pure: no I/O, and the clock only as the default of `today`, read at call
# time.
DOOR_MIN_VOTE_COUNT         = 50
DOOR_AWAITED_MIN_POPULARITY = 2.0
DOOR_RECENT_DAYS            = 120
DOOR_RECENT_MIN_POPULARITY  = 5.0

# The spam shape: three or more ASCII digits, then any run of characters that
# are not a space (it may be empty), then a dot, then one of the endings, in
# any letter case. Fifteen TMDb entries vandalised with a site's address in
# the title match it, and nothing else in the catalog did on 14/12. A gate of
# its own: two of the fifteen have a provider or 50 votes.
DOOR_SPAM_ENDINGS    = ("com", "net", "cc", "xyz", "top", "vip")
DOOR_SPAM_MIN_DIGITS = 3
_DOOR_SPAM_TITLE = re.compile(
    rf"[0-9]{{{DOOR_SPAM_MIN_DIGITS},}}[^ ]*\.(?:{'|'.join(DOOR_SPAM_ENDINGS)})",
    re.IGNORECASE | re.ASCII,
)

# The countries whose providers count: the ones the app shows, written out
# (B5.22) and never read from tmdb.CURATED_REGIONS, which also holds the
# countries the writers keep and the app does not show: a title known only in
# one of those would be a title nobody can look for. The eight of 14/12 were
# joined by the nine of version 68 in B5.26 (GB to AU); SA stays out, because
# the app does not offer it. This tuple, the server's catalogue floor
# (media_deserves_catalogue) and the app's kRegionOptions grow together.
# Since B5.24 it also decides what "streamable" counts: the enrichment's
# States step and backfill_states.py set is_streamable_now only from a
# streaming_availability row in one of these countries, so a row in a country
# the app does not show makes no title streamable. Both import this tuple;
# nothing copies it.
DOOR_REGIONS = ("US", "MX", "BR", "AR", "CL", "CO", "PE", "ES",
                "GB", "IE", "FR", "DE", "IT", "PT", "NL", "CA", "AU")

# The provider kinds that count: a subscription, a rental or a purchase.
DOOR_PROVIDER_KINDS = ("flatrate", "rent", "buy")

# door_verdict's three answers (the table's own words).
DOOR_ADMIT, DOOR_REJECT, DOOR_ASK = "admit", "reject", "ask"


def _door_release_date(item: dict) -> date | None:
    """release_date or first_air_date, as the old bar reads it; a missing or
    unparsable one is no date."""
    raw = item.get("release_date") or item.get("first_air_date")
    if not raw:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except (TypeError, ValueError):
        return None


def door_verdict(item: dict, today: date | None = None) -> str:
    """The door's first step, from the item alone: DOOR_REJECT, DOOR_ADMIT, or
    DOOR_ASK (the providers decide). *item* is a /movie|tv detail payload or a
    /discover list item: the same field names. *today* defaults to
    date.today(), read at each call."""
    if today is None:
        today = date.today()

    if not item.get("poster_path"):
        return DOOR_REJECT
    if item.get("original_language") not in ALLOWED_LANGUAGES:
        return DOOR_REJECT
    if item.get("adult"):
        return DOOR_REJECT
    title = item.get("title") or item.get("name")
    if isinstance(title, str) and _DOOR_SPAM_TITLE.search(title):
        return DOOR_REJECT

    vote_count = item.get("vote_count") or 0
    popularity = item.get("popularity") or 0.0
    if vote_count >= DOOR_MIN_VOTE_COUNT:
        return DOOR_ADMIT

    released = _door_release_date(item)
    if released is not None:
        if released > today and popularity >= DOOR_AWAITED_MIN_POPULARITY:
            return DOOR_ADMIT
        if (today - timedelta(days=DOOR_RECENT_DAYS) <= released <= today
                and popularity >= DOOR_RECENT_MIN_POPULARITY):
            return DOOR_ADMIT

    return DOOR_ASK


def door_admits_on_providers(providers: dict) -> bool:
    """The door's second step, for a DOOR_ASK: True when *providers* (the shape
    TmdbClient.get_watch_providers returns, {region: {kind: [name, ...]}}; a
    region or a kind not written counts as an empty list) has at least one
    name under flatrate, rent or buy in at least one of DOOR_REGIONS that
    the app carries: the name, whole, in ALLOWED_PROVIDERS, compared as the
    writers compare it. A country outside DOOR_REGIONS is never read, even
    when the writers keep it (B5.22)."""
    for region in DOOR_REGIONS:
        kinds = providers.get(region) or {}
        for kind in DOOR_PROVIDER_KINDS:
            if any(name in ALLOWED_PROVIDERS for name in kinds.get(kind) or ()):
                return True
    return False


def passes_catalogue_door(item: dict, providers, today: date | None = None) -> bool:
    """Both steps: the door's answer for *item*, reading *providers* only when
    the item alone says DOOR_ASK."""
    verdict = door_verdict(item, today=today)
    if verdict == DOOR_ASK:
        return door_admits_on_providers(providers)
    return verdict == DOOR_ADMIT


# THE AWAITED TITLES (B5.19). The door lets a future title in on popularity
# DOOR_AWAITED_MIN_POPULARITY or more and cannot see Trakt: F.A.S.T., Shiver
# and Haikyu!!, open in 2027 and on Trakt's anticipated lists, were missing
# from Coming Soon (26/12). The server's own floor, media_deserves_catalogue,
# already accepts a future date with Trakt anticipation. sync_trakt.py asks
# this for an anticipated title the catalogue lacks; door_verdict does not
# change. The cut is get_coming_soon's own (trakt_anticipated_score >= 1000).
DOOR_AWAITED_MIN_TRAKT_LISTS = 1000


def door_admits_awaited(item: dict, list_count, today: date | None = None) -> bool:
    """True only when *list_count* (Trakt's list_count for the title) reaches
    DOOR_AWAITED_MIN_TRAKT_LISTS, door_verdict(item) is not DOOR_REJECT (so
    the poster, language, adult and spam rules hold as they are), and the
    release or first air date is after today. *item* is a /movie|tv detail
    payload; *today* defaults to date.today(), read at each call."""
    if today is None:
        today = date.today()
    if not isinstance(list_count, (int, float)) or list_count < DOOR_AWAITED_MIN_TRAKT_LISTS:
        return False
    if door_verdict(item, today=today) == DOOR_REJECT:
        return False
    released = _door_release_date(item)
    return released is not None and released > today


def build_bare_media_record(
    tmdb_id: int,
    media_type: str,
    title: str,
    overview: str | None,
    poster_path: str | None,
    release_date: str | None,
    original_language: str | None,
    vote_average: float | None,
    vote_count: int | None,
    popularity: float | None,
    genres: list[str],
    imdb_id: str | None = None,
    status: str | None = None,
) -> dict:
    """
    Build the common bare-row payload for a brand-new title: enriched_at is
    left unset (NULL until enrich_new_titles.py's queue serves the row: since
    the catalogue's floor, 15/12, only a row that deserves the catalogue or
    that somebody keeps), is_in_theatres/is_streamable_now default False,
    the payload carries no provider, and everything else (images, credits,
    seasons, logos, certifications, runtime) is deferred to enrichment.

    Shared by sync_changes.py (fields extracted from a /movie|tv detail
    payload) and coverage_sweep.py (fields extracted from a /discover list
    item, genres resolved via a genre_id → name map since discover items
    only carry genre_ids) so the two bare-insert shapes can't drift apart;
    since B5.19 sync_trakt.py's awaited titles too (from a detail payload,
    with their Trakt fields added to the same insert).
    """
    return {
        "tmdb_id":           tmdb_id,
        "title":             title,
        "overview":          overview,
        "poster_path":       poster_path,
        "media_type":        media_type,
        "release_date":      release_date,
        "status":            status,
        "original_language": original_language,
        "tmdb_score":        round((vote_average or 0) * 10),
        "genres":            genres,
        "imdb_id":           imdb_id,
        "popularity":        popularity or 0.0,
        "vote_count":        vote_count or 0,
        "is_in_theatres":    False,
        "is_streamable_now": False,
    }
