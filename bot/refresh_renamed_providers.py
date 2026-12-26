"""
Write again the providers of the titles TMDB lists under a renamed provider
(RUN B5.21). Launched by hand; nothing runs it by itself.

What. TMDB renamed Apple's subscription: provider_id 350 was "Apple TV Plus"
and is "Apple TV" now. ALLOWED_PROVIDERS and the published app know only
"Apple TV Plus", so every writer dropped it: on 26/12 there was not one Apple
subscription row in the eight countries. Since B5.21 get_watch_providers gives
each id of tmdb.PROVIDER_NAME_BY_ID the name the app knows, so every check from
then on writes it again. That alone keeps Ted Lasso and Silo, marked empty since
24/12, from losing their rows to B5.16's expiry from 7/1: a marked title heads
Step 10's list every four days, and its next check keeps the name and clears
the mark. This script exists for the titles no check reaches soon (on 26/12
Slow Horses, Foundation and The Morning Show had no row at all); it rewrites
every title of ours the discover lists, whatever its last check.

How.
  a) For each id of PROVIDER_NAME_BY_ID, for movie and tv, in each of
     tmdb.CURATED_REGIONS: get_discover_by_provider (flatrate, up to 500
     pages, stopping at TMDB's last). One set of ids per type, so a title two
     countries list is asked once.
  b) The ones we already have: media read by tmdb_id AND media_type, in chunks
     of 200, with a read that raises (not get_catalog_tmdb_index, which
     swallows a failed chunk, and its titles would pass for "not in the
     catalogue"). A title we do not have is not added, and a row of the other
     type under the same number is not touched.
  c) For each one, ONE request, /{type}/{id}/watch/providers through
     TmdbClient._get (a 404 is quiet, counted in `missing`). An answer that is
     not about providers (providers_payload_ok) is that title's error. Then
     get_watch_providers with that payload, and
     sync_changes.write_entrance_providers, the entrances' write: when the
     answer keeps a name in ALLOWED_PROVIDERS, the title's
     streaming_availability rows become those names (a row TMDB no longer
     lists goes) and is_streamable_now follows the US flatrate list; then, in
     every case, the stamp of the check. An answer that keeps no such name
     writes only the stamp: its rows and is_streamable_now stay as they were,
     and nothing marks it (Step 10 and sync_changes' refresh would, B5.16).
  d) A failure in (a) or (b), or an id TMDB lists no title for in any of the
     countries, ends the run red in one line, before any write. A title's
     failure in (c) is its line and a count, and the run goes on; TMDB's 401
     still ends the run (exit 1). No line carries a URL query (a TMDB error
     quotes the api_key).
  e) The end:
         [RENAMED] SUMMARY found=N in_catalogue=N written=N kept_name=N missing=N errors=N
     then the DROPPED_PROVIDERS line, and exit 1 when errors is above 0.
     `found` is the ids the discover listed (both types), `in_catalogue` the
     ones we have, `written` the titles write_entrance_providers ran for
     without raising (their line says "stamped only" when the answer kept no
     carried name), and `kept_name` those whose answer gave a mapped name: it
     should be close to `written`. As for the entrances, a database failure
     inside the store's own writers (sync_streaming_providers,
     update_streaming_last_checked) is logged and swallowed there: it is
     their [Supabase] line, not `errors`. Only the is_streamable_now update
     raises out of the write.

It writes no mark: a title marked empty (providers_empty_since) keeps its mark
until its next check, whose answer now keeps the name and clears it. It can be
launched again: a title's rows come out the same, and nothing more goes.

Run via Actions → Backfills → job renamed-providers (by hand), or:
    python -m bot.refresh_renamed_providers
Env: TMDB_API_KEY, SUPABASE_URL, SUPABASE_KEY.
"""

import os
import sys

import requests

from .supabase_client import SupabaseClient, dropped_providers_line, providers_payload_ok
from .sync_changes import write_entrance_providers
from .tmdb import CURATED_REGIONS, PROVIDER_NAME_BY_ID, TmdbClient
from .utils import redact_query

PREFIX = "[RENAMED]"
MEDIA_TYPES = ("movie", "tv")
DISCOVER_PAGES = 500      # TMDB's own ceiling for /discover; the walk stops at its last page
CHUNK_SIZE = 200          # tmdb_ids per catalogue read
MAPPED_NAMES = frozenset(PROVIDER_NAME_BY_ID.values())


class RunError(Exception):
    """A failure that ends the run red before any write: one line."""


class TitleError(Exception):
    """A title that cannot be written this run: its line and a count."""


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
    return {"found": 0, "in_catalogue": 0, "written": 0, "kept_name": 0, "missing": 0, "errors": 0}


def discover_listed(tmdb: TmdbClient) -> dict[str, set[int]]:
    """(a) The ids TMDB lists under each renamed provider, one set per type.
    An id with no title in any country raises RunError."""
    found: dict[str, set[int]] = {media_type: set() for media_type in MEDIA_TYPES}
    for provider_id, name in PROVIDER_NAME_BY_ID.items():
        listed = 0
        for media_type in MEDIA_TYPES:
            for region in CURATED_REGIONS:
                try:
                    items = tmdb.get_discover_by_provider(media_type, provider_id, pages=DISCOVER_PAGES,
                                                          region=region)
                except Exception as exc:
                    raise RunError(f"the discover of {media_type} for provider {provider_id} in {region} failed: "
                                   f"{redact_query(str(exc)) or type(exc).__name__}") from None
                ids = {item["tmdb_id"] for item in items if item.get("tmdb_id") is not None}
                found[media_type] |= ids
                listed += len(ids)
        if not listed:
            raise RunError(f"TMDB lists no title for provider {provider_id} ({name}) in any of "
                           f"{', '.join(CURATED_REGIONS)}")
    return found


def read_catalogue(db: SupabaseClient, found: dict[str, set[int]]) -> list[tuple[str, dict]]:
    """(b) The rows we have among *found*, by tmdb_id AND media_type, in
    (type, tmdb_id) order. A failed read raises RunError."""
    titles: list[tuple[str, dict]] = []
    for media_type in MEDIA_TYPES:
        ids = sorted(found[media_type])
        for start in range(0, len(ids), CHUNK_SIZE):
            try:
                rows = (db.client.table("media").select("id, tmdb_id, title")
                        .in_("tmdb_id", ids[start:start + CHUNK_SIZE]).eq("media_type", media_type)
                        .execute().data or [])
            except Exception as exc:
                raise RunError(f"the read of the catalogue ({media_type}) failed: "
                               f"{redact_query(str(exc)) or type(exc).__name__}") from None
            titles.extend((media_type, row) for row in rows)
    titles.sort(key=lambda title: (MEDIA_TYPES.index(title[0]), title[1]["tmdb_id"]))
    return titles


def refresh_title(db: SupabaseClient, tmdb: TmdbClient, media_type: str, row: dict,
                  dropped: dict) -> tuple[str, bool, str]:
    """(c) One title: its providers asked once and written. Returns (outcome,
    whether the answer gave a mapped name, what its line says): `missing` for
    a 404, else `written`."""
    tmdb_id = row["tmdb_id"]
    try:
        payload = tmdb._get(f"/{media_type}/{tmdb_id}/watch/providers", quiet_statuses=frozenset({404}))
    except requests.HTTPError as exc:
        response = getattr(exc, "response", None)
        if response is not None and response.status_code == 404:
            return "missing", False, "missing: TMDB answered 404; nothing written"
        raise
    if not providers_payload_ok({"watch/providers": payload}):
        raise TitleError("TMDB's answer is not about providers (no results); nothing written")
    providers = tmdb.get_watch_providers(tmdb_id, media_type, data=payload)
    if not write_entrance_providers(db, row["id"], providers, dropped):
        return "written", False, "stamped only: TMDB's answer keeps no name the app carries; rows left as they were"
    kept = sorted({name for kinds in providers.values() for names in kinds.values() for name in names}
                  & MAPPED_NAMES)
    if kept:
        return "written", True, f"written; {', '.join(kept)} kept"
    return "written", False, f"written; no {', '.join(sorted(MAPPED_NAMES))} in TMDB's answer"


def run(db: SupabaseClient, tmdb: TmdbClient, dropped: dict) -> dict:
    """The whole run; RunError out of (a) or (b), before any write."""
    stats = _stats()
    print(f"{PREFIX} Starting: provider(s) "
          f"{', '.join(f'{pid} as {name!r}' for pid, name in PROVIDER_NAME_BY_ID.items())}, "
          f"{len(MEDIA_TYPES)} type(s), {len(CURATED_REGIONS)} countries.")
    found = discover_listed(tmdb)
    stats["found"] = sum(len(ids) for ids in found.values())
    titles = read_catalogue(db, found)
    stats["in_catalogue"] = len(titles)
    print(f"{PREFIX} TMDB lists {stats['found']} title(s); {stats['in_catalogue']} in the catalogue.")
    for media_type, row in titles:
        label = f"{PREFIX} {media_type}/{row['tmdb_id']} «{row.get('title')}»"
        try:
            outcome, kept_name, said = refresh_title(db, tmdb, media_type, row, dropped)
        except Exception as exc:
            stats["errors"] += 1
            print(f"{label} — error: {redact_query(str(exc)) or type(exc).__name__}")
            continue
        stats[outcome] += 1
        stats["kept_name"] += kept_name
        print(f"{label} — {said}")
    return stats


def main() -> None:
    config = load_env()
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])
    dropped: dict = {}
    try:
        stats = run(db, tmdb, dropped)
    except RunError as exc:
        print(f"{PREFIX} ERROR: {exc}; nothing written (exit 1).")
        sys.exit(1)
    print(f"{PREFIX} SUMMARY " + " ".join(f"{key}={stats[key]}" for key in _stats()))
    print(dropped_providers_line(PREFIX.strip("[]"), dropped))
    if stats["errors"] > 0:
        sys.exit(1)


if __name__ == "__main__":
    main()
