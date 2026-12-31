"""
TMDB (The Movie Database) API client.

Handles all communication with api.themoviedb.org v3.  Each public method
returns plain Python dicts / lists so the rest of the bot stays decoupled from
the raw API response shape.

Reference: https://developer.themoviedb.org/reference/intro/getting-started
"""

import math
import re
import sys
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from typing import NamedTuple

import requests
from bot.utils import format_date, clean_text, redact_exception, redact_query
from bot.rate_limiter import RateLimiter
from bot.logo_luminance import choose_logo, luminance_for_logo

# Base URL for all TMDB v3 endpoints
TMDB_BASE = "https://api.themoviedb.org/3"

# Prefix used to build absolute poster URLs from TMDB's relative path strings
POSTER_BASE = "https://image.tmdb.org/t/p/w500"

# Conservative throttle — TMDB's documented limit is much higher (~50 req/s);
# this keeps us well clear of it without needing per-call time.sleep()s.
TMDB_RATE_LIMIT = 20.0  # requests/second

# A 429's wait when Retry-After is absent or not understood, and the bounds of
# any wait it asks for — bot/trakt.py's since B5.3 (B5.5: Retry-After may be
# seconds or an HTTP date, and float() on a date raised out of _get).
_RETRY_AFTER_DEFAULT_SECONDS = 2.0
_RETRY_AFTER_MIN_SECONDS = 1.0
_RETRY_AFTER_MAX_SECONDS = 300.0

# Regions get_watch_providers() returns by default. The /watch/providers
# response already contains every country in one call, so adding a region
# here costs zero extra API requests — it's just which of the already-fetched
# countries we bother to parse out.
CURATED_REGIONS = ("US", "MX", "BR", "AR", "CL", "CO", "PE", "ES",
                   "GB", "IE", "FR", "DE", "IT", "PT", "NL", "SA", "CA", "AU")
# Since B5.11 the same countries are the ones whose release dates and
# certifications are kept (regional_release_dates, regional_certifications):
# one constant, no second list. B5.22 added the last ten, GB to AU (testers
# asked for more countries): every site that writes providers, dates or
# ratings follows by itself, and bot/backfill_more_countries.py fills the ten
# for the titles already in the catalogue. A detail call asks nothing more for
# them; bot/refresh_renamed_providers.py, which walks a discover per country,
# walks ten more. The app shows them since version 68, all but SA. The
# catalogue's door does NOT read this constant: it keeps its own list, the
# countries the app shows (filters.DOOR_REGIONS, seventeen since B5.26), so a
# title known only in SA does not come in through it. Nor does the States rule
# (the enrichment's States step and backfill_states.py): since B5.24 a title is
# streamable only for a row in filters.DOOR_REGIONS.
# Readers that ignore the country (the server's has_flatrate and has_rent_buy)
# do count the ten's rows: backfill_more_countries.py's docstring says which.

# B5.21: the name the app knows for a provider TMDB renamed, by its
# provider_id. TMDB renamed Apple's subscription, id 350, from "Apple TV Plus"
# to "Apple TV"; ALLOWED_PROVIDERS and the published app know only the old
# name (the app has a logo for no other), so every writer dropped it.
# get_watch_providers gives this name to an entry with that id, whatever its
# provider_name says, so the writers and the catalogue's door read it alike.
# BY ID, NEVER BY NAME: "Apple TV" was the store's name (id 2, "Apple TV
# Store" now) before it was the subscription's, and mapping the name would
# turn a rental into a subscription. bot/refresh_renamed_providers.py, launched
# by hand, writes again the providers of the titles we have that TMDB lists
# under these ids.
# B5.22: id 531, Paramount's subscription, which TMDB lists as "Paramount
# Plus", a name neither ALLOWED_PROVIDERS nor the app has (the Nightly of 26/12
# dropped it 90 times in the eight countries of then). The app shows "Paramount
# Plus Premium" as "Paramount+".
PROVIDER_NAME_BY_ID = {350: "Apple TV Plus", 531: "Paramount Plus Premium"}

# B5.25: two Apple TV channels TMDB spells otherwise than ALLOWED_PROVIDERS
# ("Paramount Plus Apple TV channel"), so every writer dropped them. A name
# compared WHOLE, in lower case and stripped, gets ALLOWED_PROVIDERS' spelling;
# a name that only contains one of them keeps TMDB's. Only these two. Applied
# after PROVIDER_NAME_BY_ID, in get_watch_providers.
PROVIDER_SPELLING = {"paramount plus apple tv channel": "Paramount Plus Apple TV Channel",
                     "amc plus apple tv channel": "AMC Plus Apple TV Channel"}

# TMDb's release types, the ones public.media_release_dates keeps per country
# (B5.11; the server's CHECK is 1..6): 1 premiere, 2 theatrical (limited),
# 3 theatrical, 4 digital, 5 physical, 6 TV.
RELEASE_TYPES = (1, 2, 3, 4, 5, 6)
_REGION = re.compile(r"[A-Z]{2}")
_ISO_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")   # ASCII digits only

_PRODUCER_JOBS = {"Producer", "Executive Producer"}

# What TMDb said when asked for a title's IMDb id (lookup_imdb_id, B5.3):
# FOUND an id; NONE — it answered and has none (or nothing usable); MISSING —
# 404, the title is gone from TMDb; ERROR — anything else, after _get's retries.
IMDB_FOUND, IMDB_NONE, IMDB_MISSING, IMDB_ERROR = "found", "none", "missing", "error"
_IMDB_ID = re.compile(r"tt\d+")

# get_videos with a language (B5.30): when no trailer is there, at most this
# many teasers, the newest first. TMDB lists a big release's TV spots as
# official Teasers, dozens of them.
TEASERS_MAX = 3


def _published(video: dict) -> datetime | None:
    """A video's published_at as an aware datetime; None when it has none
    or it does not parse."""
    value = video.get("published_at")
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        moment = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


class ImdbLookup(NamedTuple):
    """lookup_imdb_id's answer: the outcome, the id when FOUND, and for an
    ERROR a short reason (the error's kind and status — never its message,
    which quotes the URL and with it the api_key)."""
    outcome: str
    imdb_id: str | None = None
    reason: str | None = None


def _extract_producers(crew: list[dict]) -> list[dict]:
    seen: set[str] = set()
    result: list[dict] = []
    for m in crew:
        if m.get("job") in _PRODUCER_JOBS and m.get("name") and m["name"] not in seen:
            seen.add(m["name"])
            result.append({"name": m["name"]})
    return result


def regional_append(media_type: str) -> str:
    """The sub-resource that carries a title's release dates and certifications
    (B5.11): release_dates for a movie, content_ratings for a show — what a
    detail call appends (append_to_response) and what get_regional_payload
    asks for alone."""
    return "release_dates" if media_type == "movie" else "content_ratings"


def _countries(data, regions) -> list[tuple[str, dict]]:
    """The payload's countries that are among *regions* — each two capital
    letters, so no row the server's CHECK refuses — in TMDb's order."""
    wanted = {r for r in regions if isinstance(r, str) and _REGION.fullmatch(r)}
    return [(country["iso_3166_1"], country) for country in ((data or {}).get("results") or [])
            if isinstance(country, dict) and isinstance(country.get("iso_3166_1"), str)
            and country["iso_3166_1"] in wanted]


def _iso_day(raw) -> str | None:
    """YYYY-MM-DD cut from TMDb's ISO timestamp (a bare date reads the same),
    or None when it is empty or not a real date."""
    if not isinstance(raw, str) or not _ISO_DAY.fullmatch(raw[:10]):
        return None
    try:
        date.fromisoformat(raw[:10])
    except ValueError:
        return None
    return raw[:10]


def regional_release_dates(data: dict | None,
                           regions: tuple[str, ...] = CURATED_REGIONS) -> dict[str, dict[int, str]]:
    """
    A title's release dates per country and per TMDb release type (B5.11),
    from TMDb's release_dates payload — /movie/{id}/release_dates, or the key
    a detail call appends: {region: {release_type: 'YYYY-MM-DD'}}.

    Only the countries of *regions* (CURATED_REGIONS by default) and the types
    of RELEASE_TYPES (1..6); per country and type the EARLIEST date, cut to
    YYYY-MM-DD from TMDb's timestamp, whatever TMDb's order (a country listed
    twice is one country). An entry of another type, with an empty date or
    one that is not a real date, is skipped; a country with nothing left is
    absent. Pure: no request. A show's content_ratings carries no release
    dates, so it answers {}.
    """
    found: dict[str, dict[int, str]] = {}
    for region, country in _countries(data, regions):
        for entry in country.get("release_dates") or []:
            if not isinstance(entry, dict):
                continue
            kind = entry.get("type")
            if type(kind) is not int or kind not in RELEASE_TYPES:   # a bool is not a TMDb type
                continue
            day = _iso_day(entry.get("release_date"))
            if day is None:
                continue
            dates = found.setdefault(region, {})
            if kind not in dates or day < dates[kind]:
                dates[kind] = day
    return found


def regional_certifications(data: dict | None, media_type: str,
                            regions: tuple[str, ...] = CURATED_REGIONS) -> dict[str, str]:
    """
    A title's certification per country (B5.11): {region: certification},
    each country by get_certification's own rule (_certification_for).

    A movie (release_dates): per country the first non-empty certification,
    stripped, in TMDb's order — a country listed twice is read on. A show
    (content_ratings, any media_type but 'movie', as get_certification has
    it): the country's rating, stripped, decided by the country's first block.
    A blank is never kept; only the countries of *regions* (two capital
    letters each). Pure: no request.

    For ANY payload its «US» is get_certification's answer — a malformed one
    too: where get_certification's walk raises and it answers None (a null
    certification met before a rating, an entry or a country that is not an
    object), the country gets no row (B5.11 · 0a.1).
    """
    found: dict[str, str] = {}
    for region in dict.fromkeys(r for r in regions if isinstance(r, str) and _REGION.fullmatch(r)):
        certification = _certification_for(data, media_type, region)
        if certification:
            found[region] = certification
    return found


def _certification_for(data, media_type: str, region: str) -> str | None:
    """get_certification's rule for one country, over a payload in hand —
    line for line, with *region* where it has "US", its failures included:
    whatever makes its walk raise answers None here, as its `except
    Exception` makes it answer for the US. get_certification itself is not
    touched (B5.11's decision); tests/test_regional_release_info.py's R6 and
    R6b hold the two to the same answer."""
    try:
        if media_type == "movie":
            for country in data.get("results", []):
                if country.get("iso_3166_1") == region:
                    for entry in country.get("release_dates", []):
                        cert = entry.get("certification", "").strip()
                        if cert:
                            return cert
        else:
            for country in data.get("results", []):
                if country.get("iso_3166_1") == region:
                    rating = country.get("rating", "").strip()
                    return rating if rating else None
    except Exception:
        return None
    return None


# The locales whose title and synopsis are kept (B5.12), in
# public.media_translations: Latin American Spanish and Spain's. One constant,
# no second list (Portuguese for BR is a later decision; the table takes it).
TRANSLATION_LOCALES = ("es-MX", "es-ES")
_LOCALE = re.compile(r"[a-z]{2}-[A-Z]{2}")   # the server's CHECK: '^[a-z]{2}-[A-Z]{2}$'


def has_translations(detail) -> bool:
    """True when *detail* carries the appended translations (B5.12): the
    detail call answered `append_to_response=translations` as
    {"translations": {"translations": [...]}} — a dict holding a list."""
    appended = detail.get("translations") if isinstance(detail, dict) else None
    return isinstance(appended, dict) and isinstance(appended.get("translations"), list)


def _text(value) -> str | None:
    """A text field stripped; None when it is not a string, or empty once stripped
    (the server's CHECK refuses a blank title or overview)."""
    if not isinstance(value, str):
        return None
    return value.strip() or None


def title_translations(detail, media_type: str,
                       locales: tuple[str, ...] = TRANSLATION_LOCALES) -> dict[str, dict[str, str | None]]:
    """
    A title's text per locale (B5.12): {locale: {"title", "overview"}}, from
    the DETAIL answer with `translations` appended — the one payload of the
    four sites and of backfill_translations.py. Pure: no request.

    Per wanted locale `xx-YY` (*locales*, TRANSLATION_LOCALES by default; one
    that is not `xx-YY` is never produced), the item is TMDb's FIRST one whose
    iso_639_1 is xx and whose iso_3166_1 is YY. `title` is its data.title (a
    movie) or data.name (a show) — never the item's own `name`, which is the
    LANGUAGE's name («Español») — and `overview` its data.overview; each
    stripped, and None when empty, blank or not a string.

    THE ORIGINAL-TITLE RULE: when the title is absent and the detail's
    original_language is xx, the title is the stripped original_title (a
    movie) or original_name (a show), with or without an item for the locale.
    TMDb leaves a translated title empty when it equals the original, so a
    Spanish-original title's Spanish title is its original title, which only
    the detail carries.

    A locale with neither a title nor an overview is absent. A detail without
    the appended key (has_translations) gives {}, whatever its language.
    Taglines, homepages and runtimes are not kept. Malformed input never
    raises: an item that is not an object is skipped, and a field that is not
    a string is absent.
    """
    if not has_translations(detail):
        return {}
    movie = media_type == "movie"
    items = [item for item in detail["translations"]["translations"] if isinstance(item, dict)]
    original = _text(detail.get("original_title" if movie else "original_name"))
    found: dict[str, dict[str, str | None]] = {}
    for locale in dict.fromkeys(l for l in locales if isinstance(l, str) and _LOCALE.fullmatch(l)):
        language, country = locale.split("-")
        item = next((i for i in items if i.get("iso_639_1") == language and i.get("iso_3166_1") == country), None)
        data = item.get("data") if item is not None else None
        data = data if isinstance(data, dict) else {}
        title = _text(data.get("title" if movie else "name"))
        overview = _text(data.get("overview"))
        if title is None and detail.get("original_language") == language:
            title = original
        if title is not None or overview is not None:
            found[locale] = {"title": title, "overview": overview}
    return found


# A title's countries (B5.15): the two keys of TMDb's movie and TV detail
# answers that name them, kept in public.media's two text[] columns of the same
# names (migration media_pais_origen_20261220_migracion.sql).
COUNTRY_KEYS = ("origin_country", "production_countries")


def _country_code(value) -> str | None:
    """A country code stripped and uppercased; None when it is not a string, or
    empty once stripped."""
    if not isinstance(value, str):
        return None
    return value.strip().upper() or None


def title_countries(detail) -> dict[str, list[str]]:
    """
    A title's countries (B5.15): {"origin_country": [...],
    "production_countries": [...]}, from a movie or TV DETAIL answer, whatever
    it has appended — both are top-level fields of the detail itself. Pure: no
    request.

    origin_country is TMDb's list of ISO 3166-1 codes; production_countries
    is its list of {iso_3166_1, name} objects, reduced to the codes. Each code
    is stripped and uppercased; a duplicate is dropped, TMDb's order kept.
    Nothing else is filtered: a historical code (SU, XC) stays. What is not a
    code at all (not a string, blank, an object without iso_3166_1) is
    skipped.

    ONLY the keys the detail carries: a key present with an empty list gives
    [] (read, TMDb lists none); a key absent, or not a list, gives no key —
    never [] for something TMDb was not asked. A None or non-dict detail gives
    {}.
    """
    if not isinstance(detail, dict):
        return {}
    found: dict[str, list[str]] = {}
    for key in COUNTRY_KEYS:
        values = detail.get(key)
        if not isinstance(values, list):
            continue
        if key == "production_countries":
            values = [v.get("iso_3166_1") if isinstance(v, dict) else None for v in values]
        found[key] = list(dict.fromkeys(c for c in map(_country_code, values) if c is not None))
    return found


class TmdbClient:
    """Thin wrapper around the TMDB REST API."""

    def __init__(self, api_key: str, clock=None) -> None:
        """*clock* returns the current instant (aware UTC), against which a
        429's Retry-After date is read; injected by tests, the real clock
        otherwise."""
        # The API key is passed as a query parameter on every request
        self.api_key = api_key
        self._genre_cache: dict[str, dict[int, str]] = {}
        self._limiter = RateLimiter(rate=TMDB_RATE_LIMIT)
        self._clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get(self, path: str, params: dict | None = None, retries: int = 3,
             quiet_statuses: frozenset[int] = frozenset()) -> dict:
        """
        Perform a GET request against *path* (relative to TMDB_BASE), merging
        *params* with the mandatory api_key parameter.

        Throttled to TMDB_RATE_LIMIT req/s via a shared token-bucket limiter
        (self._limiter) before every attempt, including retries.

        Retries up to *retries* times — but only for errors that can
        genuinely succeed on a later attempt: 429 (honoring the Retry-After
        header instead of the flat 2-second pause used elsewhere), 5xx
        server errors, and network/timeout errors. Non-429 4xx client
        errors (404 Not Found, 403 Forbidden, etc.) are raised
        immediately on the first attempt — a missing season will never
        succeed just by asking again, so retrying it is pure
        wasted time. Raises the final exception if all attempts are
        exhausted (or immediately, for a non-retryable 4xx).

        A 401 ends the run instead (B5.5): one line naming TMDB_API_KEY,
        then exit 1. A refused key fails every request alike, so raising it
        per title only let a run spend its whole budget on the same error.

        *quiet_statuses*: the 4xx statuses a caller expects and counts as an
        outcome, raised the same way but without the "not retrying" line
        (B5.4: lookup_imdb_id's 404, MISSING). Every other caller passes none.
        """
        url = f"{TMDB_BASE}{path}"
        merged_params = {"api_key": self.api_key, **(params or {})}

        last_exc: Exception | None = None
        for attempt in range(1, retries + 1):
            self._limiter.acquire()
            try:
                response = requests.get(url, params=merged_params, timeout=15)
                if response.status_code == 429:
                    wait = self._retry_after_seconds(response.headers.get("Retry-After"))
                    print(f"[TMDB] Rate limited (429, attempt {attempt}/{retries}) — waiting {wait}s...")
                    last_exc = requests.HTTPError(f"429 Too Many Requests: {url}")
                    if attempt < retries:
                        time.sleep(wait)
                    continue
                response.raise_for_status()
                return response.json()
            except requests.RequestException as exc:
                status = exc.response.status_code if isinstance(exc, requests.HTTPError) and exc.response is not None else None
                if status == 401:
                    # The URL carries no query here: the api_key is in merged_params.
                    print(f"[TMDB] ERROR: 401 Unauthorized for {url} — TMDb refused TMDB_API_KEY; "
                          "stopping the run (exit 1).")
                    sys.exit(1)
                if status is not None and 400 <= status < 500:
                    # Non-retryable client error — fail fast, no point burning
                    # the remaining attempts on a request that can't succeed.
                    if status not in quiet_statuses:
                        print(f"[TMDB] {status} for {url} — not retrying (client error).")
                    # Its message quotes the full URL, api_key included (B5.3).
                    raise redact_exception(exc) from None

                last_exc = exc
                print(
                    f"[TMDB] Request failed (attempt {attempt}/{retries}): {redact_query(str(exc))}"
                )
                if attempt < retries:
                    time.sleep(2)

        # Whoever catches it prints it, or Python's traceback does: no api_key in it.
        raise (redact_exception(last_exc) if isinstance(last_exc, requests.RequestException) else last_exc) from None

    def _retry_after_seconds(self, raw: str | None) -> float:
        """A 429's Retry-After as seconds — a number, or an HTTP date read
        against the injected clock — bounded to 1–300 s. Absent: the 2.0 s
        default. Not understood: the default and one line. The shape of
        TraktClient._retry_after_seconds (B5.3); until B5.5 this was
        float(Retry-After), and a date raised a ValueError out of _get."""
        if not raw:
            return _RETRY_AFTER_DEFAULT_SECONDS
        try:
            seconds = float(raw)
        except ValueError:
            try:
                when = parsedate_to_datetime(raw)
            except (TypeError, ValueError, IndexError):
                when = None
            if when is None:
                print(f"[TMDB] Retry-After {raw[:80]!r} not understood — waiting {_RETRY_AFTER_DEFAULT_SECONDS} s")
                return _RETRY_AFTER_DEFAULT_SECONDS
            if when.tzinfo is None:
                when = when.replace(tzinfo=timezone.utc)
            seconds = (when - self._clock()).total_seconds()
        if math.isnan(seconds):
            print(f"[TMDB] Retry-After {raw[:80]!r} not understood — waiting {_RETRY_AFTER_DEFAULT_SECONDS} s")
            return _RETRY_AFTER_DEFAULT_SECONDS
        return min(max(seconds, _RETRY_AFTER_MIN_SECONDS), _RETRY_AFTER_MAX_SECONDS)

    # ------------------------------------------------------------------
    # Public methods
    # ------------------------------------------------------------------

    def get_genre_map(self, media_type: str) -> dict[int, str]:
        """Return a genre_id → genre_name mapping for movie or tv. Cached per instance."""
        if media_type in self._genre_cache:
            return self._genre_cache[media_type]

        endpoint = "/genre/movie/list" if media_type == "movie" else "/genre/tv/list"
        try:
            data = self._get(endpoint, params={"language": "en-US"})
            genre_map = {g["id"]: g["name"] for g in data.get("genres", [])}
        except Exception as exc:
            print(f"[TMDB] Failed to fetch genre map for {media_type}: {exc}")
            genre_map = {}

        self._genre_cache[media_type] = genre_map
        print(f"[TMDB] Loaded {len(genre_map)} genres for {media_type}.")
        return genre_map

    def get_now_playing_movies(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """
        Fetch movies currently playing in US cinemas.

        Iterates over *pages* pages of the /movie/now_playing endpoint and
        deduplicates results by tmdb_id so that a title appearing on multiple
        pages is only represented once in the returned list.

        Returns a list of normalised dicts:
            tmdb_id       int
            title         str
            overview      str
            poster_path   str  (full URL or empty string)
            media_type    'movie'
            release_date  str (YYYY-MM-DD) or None
            vote_average  float
        """
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of now_playing...")
            data = self._get(
                "/movie/now_playing",
                params={"region": "US", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                # Build an absolute poster URL; use empty string when absent
                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique movies.")
        return results

    def get_on_air_tv(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """
        Fetch TV shows currently airing (within the next 7 days per TMDB).

        Same structure as get_now_playing_movies but uses the /tv/on_the_air
        endpoint.  Note that TV responses use `name` and `first_air_date`
        instead of `title` and `release_date`.

        Returns the same normalised dict shape with media_type='tv'.
        """
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of on_the_air...")
            data = self._get(
                "/tv/on_the_air",
                params={"language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique TV shows.")
        return results

    def get_upcoming_movies(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch movies with a US release date in the near future."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of upcoming movies...")
            data = self._get(
                "/movie/upcoming",
                params={"region": "US", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique upcoming movies.")
        return results

    def get_popular_movies(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch the most-viewed movies on TMDB right now."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of popular movies...")
            data = self._get(
                "/movie/popular",
                params={"region": "US", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique popular movies.")
        return results

    def get_popular_tv(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch the most-viewed TV shows on TMDB right now."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of popular TV...")
            data = self._get(
                "/tv/popular",
                params={"language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique popular TV shows.")
        return results

    def get_top_rated_movies(self, pages: int = 15, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch highest-rated movies on TMDB."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of top rated movies...")
            data = self._get(
                "/movie/top_rated",
                params={"region": "US", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique top rated movies.")
        return results

    def get_discover_movies_by_revenue(self, pages: int = 15, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch highest-grossing movies via /discover/movie sorted by revenue."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover movies (revenue)...")
            data = self._get(
                "/discover/movie",
                params={"sort_by": "revenue.desc", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover movies (revenue).")
        return results

    def get_discover_movies_by_vote_count(self, pages: int = 15, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch most-voted movies via /discover/movie sorted by vote_count."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover movies (vote count)...")
            data = self._get(
                "/discover/movie",
                params={"sort_by": "vote_count.desc", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover movies (vote count).")
        return results

    def get_top_rated_tv(self, pages: int = 15, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch highest-rated TV shows on TMDB."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of top rated TV...")
            data = self._get(
                "/tv/top_rated",
                params={"language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique top rated TV shows.")
        return results

    def get_discover_tv_by_vote_count(self, pages: int = 15, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch most-voted TV shows via /discover/tv sorted by vote_count."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover TV (vote count)...")
            data = self._get(
                "/discover/tv",
                params={"sort_by": "vote_count.desc", "language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover TV shows (vote count).")
        return results

    def get_discover_movies_by_genre(
        self,
        genre_id: int,
        genre_name: str,
        pages: int = 30,
        genre_map: dict[int, str] | None = None,
    ) -> list[dict]:
        """Fetch movies for a specific genre via /discover/movie sorted by popularity."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover movies (genre: {genre_name})...")
            data = self._get(
                "/discover/movie",
                params={
                    "sort_by": "popularity.desc",
                    "with_genres": genre_id,
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover movies (genre: {genre_name}).")
        return results

    def get_discover_tv_by_genre(
        self,
        genre_id: int,
        genre_name: str,
        pages: int = 30,
        genre_map: dict[int, str] | None = None,
        vote_count_gte: int | None = None,
        with_original_language: str | None = None,
    ) -> list[dict]:
        """Fetch TV shows for a specific genre via /discover/tv sorted by popularity."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover TV (genre: {genre_name})...")
            params = {
                "sort_by": "popularity.desc",
                "with_genres": genre_id,
                "language": "en-US",
                "page": page,
            }
            if vote_count_gte is not None:
                params["vote_count.gte"] = vote_count_gte
            if with_original_language is not None:
                params["with_original_language"] = with_original_language

            data = self._get("/discover/tv", params=params)

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover TV shows (genre: {genre_name}).")
        return results

    def get_discover_movies_by_year(
        self,
        year: int,
        pages: int = 30,
        genre_map: dict[int, str] | None = None,
    ) -> list[dict]:
        """Fetch movies for a specific release year via /discover/movie sorted by popularity."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover movies (year: {year})...")
            data = self._get(
                "/discover/movie",
                params={
                    "sort_by": "popularity.desc",
                    "primary_release_year": year,
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover movies (year: {year}).")
        return results

    def get_discover_tv_by_year(
        self,
        year: int,
        pages: int = 30,
        genre_map: dict[int, str] | None = None,
    ) -> list[dict]:
        """Fetch TV shows for a specific first-air year via /discover/tv sorted by popularity."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover TV (year: {year})...")
            data = self._get(
                "/discover/tv",
                params={
                    "sort_by": "popularity.desc",
                    "first_air_date_year": year,
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover TV shows (year: {year}).")
        return results

    def get_discover_tv_historical(
        self,
        date_gte: str,
        date_lte: str,
        with_original_language: str,
        pages: int = 50,
        genre_map: dict[int, str] | None = None,
    ) -> list[dict]:
        """
        Fetch high-quality TV shows first aired within [date_gte, date_lte]
        via /discover/tv, sorted by vote_count desc, restricted to
        *with_original_language* (a single TMDB language code, or a
        pipe-separated list of codes).

        Filters applied at the API level: vote_average >= 7.5, excludes
        Kids/Talk/Soap genres (10762/10767/10766). vote_count threshold is
        300 when with_original_language == 'ja' and 150 otherwise — anime
        accumulates TMDB votes more slowly than Western/Korean content, so
        a flat 150 floor let in too much noise for Japanese-only requests.
        Used by bulk_import.py's historical TV discover (Steps 6j/6k).
        """
        genre_map = genre_map or {}
        vote_count_gte = 300 if with_original_language == "ja" else 150
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(
                f"[TMDB] Fetching page {page}/{pages} of discover TV "
                f"({date_gte}..{date_lte}, lang={with_original_language})..."
            )
            data = self._get(
                "/discover/tv",
                params={
                    "sort_by": "vote_count.desc",
                    "first_air_date.gte": date_gte,
                    "first_air_date.lte": date_lte,
                    "vote_count.gte": vote_count_gte,
                    "vote_average.gte": 7.5,
                    "with_original_language": with_original_language,
                    "without_genres": "10762,10767,10766",
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(
            f"[TMDB] Collected {len(results)} unique discover TV shows "
            f"({date_gte}..{date_lte}, lang={with_original_language})."
        )
        return results

    def get_discover_by_provider(
        self,
        media_type: str,
        provider_id: int,
        pages: int = 50,
        genre_map: dict[int, str] | None = None,
        region: str = "US",
    ) -> list[dict]:
        """
        Fetch movies or TV shows available via a specific watch provider
        through /discover/{media_type}, sorted by popularity desc.

        Flatrate (subscription) only — no rent/buy — in *region*, the
        watch_region (US unless asked; B5.21's refresh_renamed_providers asks
        each of CURATED_REGIONS). *media_type* must be 'movie' or 'tv'. At
        most *pages* pages, and since B5.21 it stops after TMDB's total_pages:
        until then it asked every page up to *pages*, the ones past the end
        coming back empty.
        """
        genre_map = genre_map or {}
        endpoint = "/discover/movie" if media_type == "movie" else "/discover/tv"
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover {media_type} "
                  f"(provider={provider_id}, region={region})...")
            data = self._get(
                endpoint,
                params={
                    "with_watch_providers": provider_id,
                    "watch_region": region,
                    "watch_monetization_types": "flatrate",
                    "sort_by": "popularity.desc",
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                if media_type == "movie":
                    title = item.get("title", "")
                    release_date = format_date(item.get("release_date"))
                else:
                    title = item.get("name", "")
                    release_date = format_date(item.get("first_air_date"))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": title,
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": media_type,
                        "release_date": release_date,
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

            # B5.21: TMDB's last page is the last one asked.
            if page >= (data.get("total_pages") or 1):
                break

        print(f"[TMDB] Collected {len(results)} unique discover {media_type} "
              f"(provider={provider_id}, region={region}).")
        return results

    def get_discover_by_language(
        self,
        media_type: str,
        language: str,
        pages: int = 30,
        genre_map: dict[int, str] | None = None,
    ) -> list[dict]:
        """
        Fetch movies or TV shows with a specific original language via
        /discover/{media_type}, sorted by vote_count desc.

        Applies vote_average.gte=7.0 and vote_count.gte=100 as API-level
        pre-filters to reduce noise. *media_type* must be 'movie' or 'tv'.
        """
        genre_map = genre_map or {}
        endpoint = "/discover/movie" if media_type == "movie" else "/discover/tv"
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of discover {media_type} (language={language})...")
            data = self._get(
                endpoint,
                params={
                    "with_original_language": language,
                    "sort_by": "vote_count.desc",
                    "vote_average.gte": 7.0,
                    "vote_count.gte": 100,
                    "language": "en-US",
                    "page": page,
                },
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get("genre_ids", [])]
                genre_str = ", ".join(filter(None, genre_names))

                if media_type == "movie":
                    title = item.get("title", "")
                    release_date = format_date(item.get("release_date"))
                else:
                    title = item.get("name", "")
                    release_date = format_date(item.get("first_air_date"))

                results.append(
                    {
                        "tmdb_id":           tmdb_id,
                        "title":             title,
                        "overview":          clean_text(item.get("overview")),
                        "poster_path":       poster_url,
                        "media_type":        media_type,
                        "release_date":      release_date,
                        "vote_average":      item.get("vote_average", 0.0),
                        "tmdb_score":        round(item.get("vote_average", 0) * 10),
                        "genre":             genre_str,
                        "imdb_id":           item.get("imdb_id", None),
                        "popularity":        item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique discover {media_type} (language={language}).")
        return results

    def discover_page(self, media_type: str, year: int, page: int) -> tuple[list[dict], int]:
        """
        Fetch a single page of /discover/{movie|tv} for a release-year
        window, for coverage_sweep.py's slice-and-cursor historical walk.

        sort_by=popularity.desc, vote_count.gte=3, include_adult=false, and
        the year expressed as a full-year date range (primary_release_date
        for movies, first_air_date for TV). Deliberately no language
        param — the caller applies the catalogue's
        door (bot/filters.py, B5.13) in Python as the final gate instead.

        Returns (raw_results, total_pages) — raw TMDB result dicts, not the
        normalized shape the other get_discover_* helpers return, since the
        caller needs the discover item's own fields (poster_path,
        vote_count, popularity, genre_ids, ...) to run the door's first
        step and build a bare row without a second per-item detail fetch
        (only an item the door asks about costs one providers request).
        total_pages is capped at TMDB's hard 500-page limit for this
        endpoint.
        """
        endpoint = "/discover/movie" if media_type == "movie" else "/discover/tv"
        date_field = "primary_release_date" if media_type == "movie" else "first_air_date"

        data = self._get(
            endpoint,
            params={
                "sort_by": "popularity.desc",
                "vote_count.gte": 3,
                "include_adult": "false",
                f"{date_field}.gte": f"{year}-01-01",
                f"{date_field}.lte": f"{year}-12-31",
                "page": page,
            },
        )
        total_pages = min(data.get("total_pages") or 1, 500)
        return data.get("results", []), total_pages

    def get_trending_movies(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch trending movies this week via /trending/movie/week."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of trending movies (week)...")
            data = self._get(
                "/trending/movie/week",
                params={"language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("title", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "movie",
                        "release_date": format_date(item.get("release_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique trending movies.")
        return results

    def get_trending_tv(self, pages: int = 3, genre_map: dict[int, str] | None = None) -> list[dict]:
        """Fetch trending TV shows this week via /trending/tv/week."""
        genre_map = genre_map or {}
        seen_ids: set[int] = set()
        results: list[dict] = []

        for page in range(1, pages + 1):
            print(f"[TMDB] Fetching page {page}/{pages} of trending TV (week)...")
            data = self._get(
                "/trending/tv/week",
                params={"language": "en-US", "page": page},
            )

            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id in seen_ids:
                    continue
                seen_ids.add(tmdb_id)

                raw_poster = item.get("poster_path") or ""
                poster_url = f"{POSTER_BASE}{raw_poster}" if raw_poster else ""

                genre_names = [genre_map.get(gid, '') for gid in item.get('genre_ids', [])]
                genre_str = ', '.join(filter(None, genre_names))

                results.append(
                    {
                        "tmdb_id": tmdb_id,
                        "title": item.get("name", ""),
                        "overview": clean_text(item.get("overview")),
                        "poster_path": poster_url,
                        "media_type": "tv",
                        "release_date": format_date(item.get("first_air_date")),
                        "vote_average": item.get("vote_average", 0.0),
                        "tmdb_score": round(item.get("vote_average", 0) * 10),
                        "genre": genre_str,
                        "imdb_id": item.get("imdb_id", None),
                        "popularity": item.get("popularity", 0.0),
                        "vote_count":        item.get("vote_count"),
                        "status":            item.get("status"),
                        "original_language": item.get("original_language"),
                        "is_documentary":    99 in item.get("genre_ids", []),
                        "is_limited_series": None,
                    }
                )

        print(f"[TMDB] Collected {len(results)} unique trending TV shows.")
        return results

    def get_credits(self, tmdb_id: int, media_type: str, data: dict | None = None) -> dict:
        """
        Return credits for a title, split by media_type.

        Movies  → /movie/{id}/credits
                  directors (job==Director), writers (Writer/Screenplay/Story), cast (top-20)

        TV      → /tv/{id} (created_by) + /tv/{id}/aggregate_credits (cast top-20)
                  created_by from show detail, no writers, cast (top-20)

        Unlike this client's other get_*(data=...) helpers, *data* here is
        the *detail* payload (whatever /movie or /tv/{id} call the caller
        already made), not an isolated sub-resource response — because
        TV's created_by isn't a separate sub-resource, it's already a
        field on the base show detail, so there's no standalone
        "created_by endpoint" payload to hand in on its own:
          Movies  → detail with an appended "credits" key
                    (append_to_response=credits).
          TV      → detail with created_by (native on the base /tv/{id}
                    response) and an appended "aggregate_credits" key
                    (append_to_response=aggregate_credits).
        """
        if media_type == "movie":
            if data is not None:
                movie_credits = data.get("credits", {})
            else:
                try:
                    movie_credits = self._get(f"/movie/{tmdb_id}/credits")
                except Exception as exc:
                    print(f"[TMDB] Could not fetch credits for movie/{tmdb_id}: {exc}")
                    return {"directors": [], "writers": [], "cast": [], "created_by": [], "producers": []}

            crew = movie_credits.get("crew", [])

            directors = [
                {"name": m["name"], "profile_path": m.get("profile_path")}
                for m in crew
                if m.get("job") == "Director"
            ]

            writer_priority = {"Writer": 1, "Screenplay": 2, "Story": 2}
            writers_raw = [
                {"name": m["name"], "order": writer_priority[m["job"]]}
                for m in crew
                if m.get("job") in writer_priority
            ]
            seen_writer: set[str] = set()
            writers: list[dict] = []
            for w in sorted(writers_raw, key=lambda x: x["order"]):
                if w["name"] not in seen_writer:
                    seen_writer.add(w["name"])
                    writers.append(w)

            cast_raw = movie_credits.get("cast", [])
            cast = [
                {
                    "name": m.get("name", ""),
                    "character": m.get("character", ""),
                    "order": m.get("order"),
                    "profile_path": m.get("profile_path"),
                }
                for m in sorted(cast_raw, key=lambda x: x.get("order", 9999))
            ][:20]

            producers = _extract_producers(crew)
            return {"directors": directors, "writers": writers, "cast": cast, "created_by": [], "producers": producers}

        else:
            created_by: list[dict] = []
            agg: dict = {}

            if data is not None:
                created_by = [
                    {"name": p["name"], "profile_path": p.get("profile_path")}
                    for p in data.get("created_by", [])
                    if p.get("name")
                ]
                agg = data.get("aggregate_credits", {})
            else:
                # TV: fetch show detail for created_by, then aggregate_credits for cast + crew
                try:
                    detail = self._get(f"/tv/{tmdb_id}")
                    created_by = [
                        {"name": p["name"], "profile_path": p.get("profile_path")}
                        for p in detail.get("created_by", [])
                        if p.get("name")
                    ]
                except Exception as exc:
                    print(f"[TMDB] Could not fetch TV detail for {tmdb_id}: {exc}")

                try:
                    agg = self._get(f"/tv/{tmdb_id}/aggregate_credits")
                except Exception as exc:
                    print(f"[TMDB] Could not fetch aggregate_credits for tv/{tmdb_id}: {exc}")
                    agg = {}

            cast_raw = agg.get("cast", [])
            # aggregate_credits has no flat "character" — a person's roles
            # live in a `roles` array (one entry per character, each with an
            # episode_count), so take the primary role: the one they played
            # in the most episodes. max() returns the first maximal element,
            # so ties (or missing episode_counts) fall back to the first
            # role listed, and default={} covers an empty/absent array.
            cast = [
                {
                    "name": m.get("name", ""),
                    "character": max(
                        m.get("roles") or [],
                        key=lambda r: r.get("episode_count") or 0,
                        default={},
                    ).get("character", ""),
                    "order": m.get("order"),
                    "profile_path": m.get("profile_path"),
                }
                for m in sorted(cast_raw, key=lambda x: x.get("order", 9999))
            ][:20]
            producers = _extract_producers(agg.get("crew", []))

            return {"directors": [], "writers": [], "cast": cast, "created_by": created_by, "producers": producers}

    def get_seasons(self, tmdb_id: int) -> list[dict]:
        """Return seasons for a TV show, excluding season_number == 0 (Specials)."""
        try:
            data = self._get(f"/tv/{tmdb_id}")
        except Exception as exc:
            print(f"[TMDB] Could not fetch TV detail for {tmdb_id}: {exc}")
            return []
        return [s for s in data.get("seasons", []) if s.get("season_number", 0) != 0]

    def get_season_episodes(
        self, tmdb_id: int, season_number: int
    ) -> tuple[float | None, list[dict]]:
        """Return (vote_average, episodes) for a specific season.

        vote_average is the season-level rating from TMDB.
        episodes contain episode_number, name, runtime, air_date.
        """
        try:
            data = self._get(f"/tv/{tmdb_id}/season/{season_number}")
        except Exception as exc:
            print(f"[TMDB] Could not fetch season {season_number} for tv/{tmdb_id}: {exc}")
            return None, []
        episodes = [
            {
                "episode_number": ep.get("episode_number"),
                "name":           ep.get("name", ""),
                "runtime":        ep.get("runtime"),
                "air_date":       ep.get("air_date"),
            }
            for ep in data.get("episodes", [])
        ]
        return data.get("vote_average"), episodes

    def get_certification(self, tmdb_id: int, media_type: str, data: dict | None = None) -> str | None:
        """
        Return the US content certification for a title.

        Movies  → /movie/{id}/release_dates: find iso_3166_1=='US', take the
                  first release_date entry with a non-empty certification.
        TV      → /tv/{id}/content_ratings: find iso_3166_1=='US', take rating.

        Pass a pre-fetched payload via *data* to avoid a second request when
        the caller already has one — the movie's /release_dates response
        (see get_movie_release_dates) or the TV show's /content_ratings
        response, matching whichever endpoint *media_type* would hit.
        """
        try:
            if media_type == "movie":
                if data is None:
                    data = self._get(f"/movie/{tmdb_id}/release_dates")
                for country in data.get("results", []):
                    if country.get("iso_3166_1") == "US":
                        for entry in country.get("release_dates", []):
                            cert = entry.get("certification", "").strip()
                            if cert:
                                return cert
            else:
                if data is None:
                    data = self._get(f"/tv/{tmdb_id}/content_ratings")
                for country in data.get("results", []):
                    if country.get("iso_3166_1") == "US":
                        rating = country.get("rating", "").strip()
                        return rating if rating else None
        except Exception as exc:
            print(f"[TMDB] Could not fetch certification for {media_type}/{tmdb_id}: {exc}")
        return None

    def get_movie_release_dates(self, tmdb_id: int, data: dict | None = None) -> tuple[str | None, str | None]:
        """
        Return (release_date, us_release_date) for a movie from
        /movie/{id}/release_dates.

        release_date     → earliest release date across ALL regions/types
                            (worldwide premiere, used as the canonical date).
        us_release_date   → earliest US release date with type == 3
                            (Theatrical) or type == 4 (Digital).

        Pass a pre-fetched /movie/{id}/release_dates payload via *data* to
        avoid a second request when the caller already has one (see
        get_certification).
        """
        if data is None:
            try:
                data = self._get(f"/movie/{tmdb_id}/release_dates")
            except Exception as exc:
                print(f"[TMDB] Could not fetch release dates for movie/{tmdb_id}: {exc}")
                return None, None

        all_dates: list[str] = []
        us_dates: list[str] = []

        for country in data.get("results", []):
            for entry in country.get("release_dates", []):
                raw = entry.get("release_date")
                if not raw:
                    continue
                date_str = raw[:10]
                all_dates.append(date_str)
                if country.get("iso_3166_1") == "US" and entry.get("type") in (3, 4):
                    us_dates.append(date_str)

        release_date    = min(all_dates) if all_dates else None
        us_release_date = min(us_dates) if us_dates else None
        return release_date, us_release_date

    def get_regional_payload(self, tmdb_id: int, media_type: str) -> dict:
        """
        The one payload a title's release dates and certifications are parsed
        from (B5.11): /movie/{id}/release_dates for a movie,
        /tv/{id}/content_ratings for a show — ONE request, through _get (its
        limiter, its retries, its 401 rule). For backfill_regions.py, and for
        the enrichment when its Step 0 detail call (which appends the same
        sub-resource) failed. Its errors propagate, a 404 among them and quiet:
        the caller counts it (a title gone from TMDb).
        """
        kind = "movie" if media_type == "movie" else "tv"
        return self._get(f"/{kind}/{tmdb_id}/{regional_append(media_type)}", quiet_statuses=frozenset({404}))

    def get_translations_payload(self, tmdb_id: int, media_type: str) -> dict:
        """
        The detail answer with `translations` appended (B5.12) — the payload
        title_translations parses, original title at hand — for
        backfill_translations.py: ONE request, through _get (its limiter, its
        retries, its 401 rule). Its errors propagate, a 404 among them and
        quiet: the caller counts it (a title gone from TMDb). The four sites
        append `translations` to the detail call they already make instead.
        """
        kind = "movie" if media_type == "movie" else "tv"
        return self._get(f"/{kind}/{tmdb_id}", params={"append_to_response": "translations"},
                         quiet_statuses=frozenset({404}))

    def get_watch_providers(self, tmdb_id: int, media_type: str, data: dict | None = None,
                            regions: tuple[str, ...] = CURATED_REGIONS) -> dict[str, dict[str, list[str]]]:
        """
        Return watch providers per region: {region: {'flatrate': [...], 'rent': [...], 'buy': [...]}}.
        The /watch/providers response contains every country in one call, so N regions cost no extra requests.

        Each region maps to a dict with keys 'flatrate' (subscription),
        'rent', and 'buy', each a list of provider_name strings. A missing
        category or region in the API response returns an empty list for
        that key. Returns all-empty lists for every region when there is no
        data at all or on error.

        Pass a pre-fetched /movie|tv/{id}/watch/providers payload via *data*
        to avoid a second request when the caller already has one (e.g. via
        append_to_response=watch/providers on the detail call).

        Since B5.21 an entry whose provider_id is in PROVIDER_NAME_BY_ID gets
        that name, whatever its provider_name says (by id, never by name); any
        other entry keeps TMDB's name. Since B5.25 a name that is, whole, in
        lower case and stripped, one of PROVIDER_SPELLING's two (the Apple TV
        channels of Paramount and AMC) gets ALLOWED_PROVIDERS' spelling. Each
        list keeps TMDB's order and holds a name once.
        """
        if data is None:
            try:
                data = self._get(f"/{media_type}/{tmdb_id}/watch/providers")
            except Exception as exc:
                print(f"[TMDB] Could not fetch watch providers for {media_type}/{tmdb_id}: {exc}")
                return {region: {"flatrate": [], "rent": [], "buy": []} for region in regions}

        def names(entries) -> list[str]:
            kept: list[str] = []
            for p in entries:
                name = PROVIDER_NAME_BY_ID.get(p.get("provider_id")) or p.get("provider_name")
                if isinstance(name, str):
                    name = PROVIDER_SPELLING.get(name.strip().lower(), name)
                if name and name not in kept:
                    kept.append(name)
            return kept

        results = data.get("results", {})
        return {
            region: {
                kind: names((results.get(region) or {}).get(kind, []))
                for kind in ("flatrate", "rent", "buy")
            }
            for region in regions
        }

    def title_logo_candidates(self, tmdb_id: int, media_type: str, data: dict | None = None) -> list[str]:
        """
        The pool a title logo is chosen from, as full w500 URLs: the English
        logos in TMDb's order; when there is none, every logo in TMDb's order.
        A logo without a file_path is left out.

        Pass a pre-fetched /movie|tv/{id}/images payload via *data* to avoid
        a second request when the caller already has one (e.g. via
        append_to_response=images on the detail call). Otherwise one images
        call, through _get (its limiter, its retries, its 401 rule); its
        errors propagate — choose_title_logo turns them into no logo.
        """
        if data is None:
            data = self._get(f"/{media_type}/{tmdb_id}/images", quiet_statuses=frozenset({404}))
        logos = (data or {}).get("logos") or []
        pool = [l for l in logos if l.get("iso_639_1") == "en"] or logos
        return [f"{POSTER_BASE}{l['file_path']}" for l in pool if l.get("file_path")]

    def choose_title_logo(self, tmdb_id: int, media_type: str, data: dict | None = None,
                          measure=luminance_for_logo) -> tuple[str | None, float | None]:
        """
        The title logo every writer writes, with its luminance (B4): the
        lightest logo TMDb offers at or above the app's line, by
        logo_luminance.choose_logo over title_logo_candidates. Until B4 this
        was get_title_logo, the first English logo.

        A failed images fetch is no logo, (None, None) with one line, as it
        was: the writers count a title without a logo, not an error. A 401
        still ends the run (SystemExit is not an Exception).
        """
        try:
            candidates = self.title_logo_candidates(tmdb_id, media_type, data=data)
        except Exception as exc:
            print(f"[TMDB] Could not fetch images for {media_type}/{tmdb_id}: {exc}")
            return None, None
        return choose_logo(candidates, measure)

    def get_videos(self, tmdb_id: int, media_type: str, data: dict | None = None,
                   original_language: str | None = None) -> list[dict]:
        """
        Return official YouTube trailers and teasers for a title from TMDB.

        Pass a pre-fetched /movie|tv/{id}/videos payload via *data* to avoid
        a second request when the caller already has one (e.g. via
        append_to_response=videos on the detail call).

        With *original_language* (B5.25), the title's own language: among
        those, the first of these four that holds something, and only that
        one (B5.30): the English Trailers; the Trailers in the title's own
        language; the English Teasers; the Teasers in its own language. The
        Trailers all, in TMDB's order; the Teasers the newest TEASERS_MAX by
        published_at, one without a date last (TMDB lists a big release's TV
        spots as official Teasers). So a trailer in the title's own language
        wins over an English teaser. The caller asks TMDB for both languages
        (include_video_language "en,{language}"), since a call without it
        answers only the default language's videos. Without it, every
        official YouTube trailer and teaser in the payload, in TMDB's order,
        as before: backfill_trailers and fix_mixed_titles call it so, and
        fix_mixed_titles deletes the rows it does not answer.
        """
        if data is None:
            try:
                data = self._get(f"/{media_type}/{tmdb_id}/videos")
            except Exception as exc:
                print(f"[TMDB] Could not fetch videos for {media_type}/{tmdb_id}: {exc}")
                return []

        official = [
            v for v in data.get("results", [])
            if v.get("official")
            and v.get("site") == "YouTube"
            and v.get("type") in ("Trailer", "Teaser")
        ]
        if original_language is None:
            return official
        for kind, language in (("Trailer", "en"), ("Trailer", original_language),
                               ("Teaser", "en"), ("Teaser", original_language)):
            chosen = [v for v in official if v.get("type") == kind and v.get("iso_639_1") == language]
            if not chosen:
                continue
            if kind == "Trailer":
                return chosen
            dated = sorted((v for v in chosen if _published(v)), key=_published, reverse=True)
            return (dated + [v for v in chosen if not _published(v)])[:TEASERS_MAX]
        return []

    def lookup_imdb_id(self, tmdb_id: int, media_type: str) -> ImdbLookup:
        """
        The IMDb id of a TMDb title, with the outcome told apart (B5.3):
        FOUND (a well-formed `tt…` id), NONE (TMDb answered and has none, an
        empty field, or a value that is not an IMDb id), MISSING (404: the
        title is gone from TMDb) or ERROR (anything else, after _get's
        retries). get_imdb_id below folds all of them into None, which a
        backfill cannot use: a 404 and a timeout must not look the same.
        The 404 is an outcome its caller counts, so _get does not print it
        (B5.4); every other status still prints its line.
        """
        try:
            data = self._get(f"/{media_type}/{tmdb_id}/external_ids", quiet_statuses=frozenset({404}))
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status == 404:
                return ImdbLookup(IMDB_MISSING)
            return ImdbLookup(IMDB_ERROR, reason=f"HTTPError {status}" if status else "HTTPError")
        except Exception as exc:
            return ImdbLookup(IMDB_ERROR, reason=type(exc).__name__)
        imdb_id = (data or {}).get("imdb_id")
        if isinstance(imdb_id, str) and _IMDB_ID.fullmatch(imdb_id):
            return ImdbLookup(IMDB_FOUND, imdb_id)
        return ImdbLookup(IMDB_NONE)

    def get_imdb_id(self, tmdb_id: int, media_type: str) -> str | None:
        """Return the IMDb ID for a given TMDB title, or None if unavailable."""
        try:
            data = self._get(f"/{media_type}/{tmdb_id}/external_ids")
            return data.get("imdb_id") or None
        except Exception as exc:
            print(f"[TMDB] Could not fetch external_ids for {media_type}/{tmdb_id}: {exc}")
            return None

    def get_movie_changes(self, start_date: str, end_date: str) -> list[int]:
        """
        Return every distinct movie tmdb_id that changed between
        *start_date* and *end_date* (YYYY-MM-DD, inclusive) via
        /movie/changes, fully paginated. TMDB caps this range at 14 days.
        """
        return self._get_changed_ids("/movie/changes", start_date, end_date)

    def get_tv_changes(self, start_date: str, end_date: str) -> list[int]:
        """
        Return every distinct TV tmdb_id that changed between *start_date*
        and *end_date* (YYYY-MM-DD, inclusive) via /tv/changes, fully
        paginated. TMDB caps this range at 14 days.
        """
        return self._get_changed_ids("/tv/changes", start_date, end_date)

    def _get_changed_ids(self, endpoint: str, start_date: str, end_date: str) -> list[int]:
        ids: list[int] = []
        seen: set[int] = set()
        page = 1
        total_pages = 1
        while page <= total_pages:
            data = self._get(
                endpoint,
                params={"start_date": start_date, "end_date": end_date, "page": page},
            )
            for item in data.get("results", []):
                tmdb_id = item.get("id")
                if tmdb_id is not None and tmdb_id not in seen:
                    seen.add(tmdb_id)
                    ids.append(tmdb_id)
            total_pages = data.get("total_pages") or 1
            print(f"[TMDB] {endpoint}: page {page}/{total_pages} ({start_date} to {end_date}), {len(ids)} id(s) so far...")
            page += 1
        return ids
