"""
The more-countries backfill (B5.22): the ten countries B5.22 added to
tmdb.CURATED_REGIONS (NEW_REGIONS: GB, IE, FR, DE, IT, PT, NL, SA, CA, AU),
with their platforms, release dates and certifications, for the titles already
in the catalog. They go into public.streaming_availability,
public.media_release_dates and public.media_certifications. It adds no
language and no title.

WHY: testers asked for more countries. Fran decided that the bot fills the ten
and that the app shows them later (version 68), once Fran has seen each
country's real numbers. From B5.22 on, every site that writes providers, dates
or ratings covers the eighteen countries by itself, with no extra request,
because TMDb already sends every country in the answers the bot asks for:
  - the nightly's Steps 9 and 10;
  - sync_changes' refresh and its two entrances;
  - the enrichment;
  - backfill_streaming.
This script fills the titles none of them will touch soon. It drains once,
and belongs to neither full sequence, for the reasons CLAUDE.md gives for
`regions`.

ONE WALKER: this is the regional backfill's walk (bot/backfill_regions.run)
with its own Walk, like backfill_translations.py and backfill_countries.py.
Everything backfill_regions.py's docstring says of the walk holds here:
  - the movies, then the shows, each in tmdb_id order, in keyset pages;
  - at most `workers` titles in flight under ONE TmdbClient (its one limiter
    paces every thread at TMDB_RATE_LIMIT in total), one SupabaseClient per
    thread for the writes, results read in tmdb_id order;
  - the transient retry of a write;
  - fifty errors in a row stop the run red with the cursor before them;
  - a 401 ends it red after the cursor and the SUMMARY.

ONE REQUEST A TITLE: the detail (/movie/{id} or /tv/{id}) with
append_to_response "watch/providers," plus tmdb.regional_append
(release_dates for a movie, content_ratings for a show). It goes through
TmdbClient._get (its limiter, its retries, its 401 rule), quiet on a 404.
  - A 404 is `missing` (the title is gone from TMDb), and the walk goes on.
  - An answer without a valid watch/providers (providers_payload_ok), or
    without the appended sub-resource's results list, is that title's ERROR
    (MoreCountriesMissing). It is never a write and never `no_data`: if TMDb
    ignored the append, the fifty-in-a-row rule stops the run red within fifty
    titles, instead of walking the catalog for nothing.
  - A valid answer with nothing for the ten writes nothing and is `no_data`.
  - Any other failure is an error, as in the regional walk.

WHAT IT WRITES, for the ten only (the eight have their own writers):
  - the providers: TmdbClient.get_watch_providers with regions=NEW_REGIONS,
    so the names of tmdb.PROVIDER_NAME_BY_ID apply, 531's "Paramount Plus
    Premium" among them. A name is kept only when ALLOWED_PROVIDERS carries
    it, and the rows go in through SupabaseClient.insert_streaming_rows;
  - the release dates and certifications: supabase_client.write_regional_info
    with regions=NEW_REGIONS, an upsert on each table's primary key.

INSERT ONLY: it never deletes a row, never writes is_streamable_now, and never
stamps streaming_last_checked.

WHAT READS THE ROWS: a row of the ten counts wherever a reader ignores the
country, as a row of the eight already does.
  - The provider writers set is_streamable_now from the US subscription only.
  - The enrichment's States step and backfill_states.py set it only from a row
    in one of filters.DOOR_REGIONS, the countries the app shows (B5.24; from
    any row, in any country, until then). Since B5.26 those countries are the
    ten but SA, beside the eight.
  - The server keeps has_flatrate and has_rent_buy from every row, and the
    catalogue's floor and the enrichment's queue read them. That half is the
    server's, not the bot's.
So a title whose only platform is in one of the ten does not become
streamable when its rows land, but at its next enrichment, and never for SA;
whether it reaches the floor is the server's half. The door
(filters.DOOR_REGIONS) decides which new titles come in.

THE TRAP: upsert_streaming_availability prints a failed write and goes on, so
the cursor would pass a title whose rows never landed. It also prints a line
for every title with nothing. insert_streaming_rows raises instead, prints
nothing, and makes no request when there is nothing to send.

THE CURSOR: bot_state['backfill_more_countries_cursor'] = {"media_type",
"after"}. It is this walk's own, and it never reads or writes another walk's
cursor. A fresh walk needs the key removed by hand.

THE BUDGET: MORE_COUNTRIES_TIME_BUDGET_MIN (default and ceiling 170, inside
the job's 180). When it is spent, the run writes its cursor, prints the
SUMMARY and exits 0. Dispatch `more-countries` again while the SUMMARY's
titles_left is above zero. For about 190,000 titles at the translations walk's
pace, expect two dispatches, and a third if titles_left is still above zero.
MORE_COUNTRIES_WORKERS (default 8, 1..16).

THE FAIL-FAST: before the cursor or any TMDb request, the walk reads each of
streaming_availability, media_release_dates and media_certifications once. A
missing one stops the run, naming media_por_pais_20261203_2_migracion.sql (the
migration of the two regional tables).

SUMMARY: processed, provider_rows, release_date_rows, certification_rows,
no_data, missing, errors, budget_hit, cursor, titles_left, titles_per_s,
workers.

Requires TMDB_API_KEY, SUPABASE_URL and SUPABASE_KEY. It never writes media.

Run via (HUMANS ONLY — it writes to the production database):
    python -m bot.backfill_more_countries
"""

import os
import sys
import time
from datetime import datetime, timezone

from .backfill_regions import Walk, _knob, run
from .supabase_client import (ALLOWED_PROVIDERS, CERTIFICATIONS_TABLE, REGIONS_MIGRATION, RELEASE_DATES_TABLE,
                              SupabaseClient, providers_payload_ok, regional_failure, write_regional_info)
from .tmdb import TmdbClient, regional_append

CURSOR_KEY = "backfill_more_countries_cursor"
PREFIX = "[MORE_COUNTRIES]"
# The ten countries B5.22 added to tmdb.CURATED_REGIONS, in its order: the only ones this walk writes.
NEW_REGIONS = ("GB", "IE", "FR", "DE", "IT", "PT", "NL", "SA", "CA", "AU")
STREAMING_TABLE = "streaming_availability"
DEFAULT_MORE_COUNTRIES_TIME_BUDGET_MIN = 170
MAX_MORE_COUNTRIES_TIME_BUDGET_MIN = 170   # inside the job's 180 minutes
DEFAULT_MORE_COUNTRIES_WORKERS = 8
MAX_MORE_COUNTRIES_WORKERS = 16


class MoreCountriesMissing(Exception):
    """TMDb answered without a valid watch/providers, or without the appended results list: that
    title's error, never a write."""


def _more_countries_detail(tmdb, tmdb_id: int, media_type: str) -> dict:
    """The walk's one request a title: the detail with watch/providers and the regional sub-resource
    appended, a 404 quiet (the walk counts it). It returns the providers of the ten, parsed by the
    REAL get_watch_providers, and the sub-resource; an answer lacking either raises
    MoreCountriesMissing."""
    kind = "movie" if media_type == "movie" else "tv"
    appended = regional_append(media_type)
    detail = tmdb._get(f"/{kind}/{tmdb_id}", params={"append_to_response": f"watch/providers,{appended}"},
                       quiet_statuses=frozenset({404}))
    if not providers_payload_ok(detail):
        raise MoreCountriesMissing(f"TMDb answered {kind}/{tmdb_id} without watch/providers")
    regional = detail.get(appended)
    if not isinstance(regional, dict) or not isinstance(regional.get("results"), list):
        raise MoreCountriesMissing(f"TMDb answered {kind}/{tmdb_id} without {appended}")
    providers = tmdb.get_watch_providers(tmdb_id, kind, data=detail["watch/providers"], regions=NEW_REGIONS)
    return {"providers": providers, "regional": regional}


def write_more_countries(db, media_id: str, media_type: str, payload: dict, counts: dict | None = None) -> int:
    """One title's rows for the ten: the providers ALLOWED_PROVIDERS carries (insert_streaming_rows),
    then the release dates and certifications (write_regional_info with regions=NEW_REGIONS). Each
    write raises on failure; *counts* gains provider_rows, release_date_rows and
    certification_rows as each lands. Returns the rows written."""
    counts = counts if counts is not None else {}
    kept = {region: {kind: [name for name in names if name in ALLOWED_PROVIDERS] for kind, names in kinds.items()}
            for region, kinds in payload["providers"].items() if region in NEW_REGIONS}
    provider_rows = db.insert_streaming_rows(media_id, kept)
    counts["provider_rows"] = counts.get("provider_rows", 0) + provider_rows
    date_rows, certification_rows = write_regional_info(db, media_id, media_type, payload["regional"],
                                                        counts=counts, regions=NEW_REGIONS)
    return provider_rows + date_rows + certification_rows


WALK = Walk(prefix=PREFIX, thread_name="more_countries", cursor_key=CURSOR_KEY,
            tables=(STREAMING_TABLE, RELEASE_DATES_TABLE, CERTIFICATIONS_TABLE), migration=REGIONS_MIGRATION,
            fetch=_more_countries_detail, write=write_more_countries,
            row_counts=("provider_rows", "release_date_rows", "certification_rows"), failure=regional_failure,
            write_name="the more countries write")


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[MORE_COUNTRIES] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def main(clock=None, sleep=None) -> None:
    """*clock* returns the current instant (aware UTC) and *sleep* stands in
    for time.sleep; both injected by tests, the real ones otherwise."""
    print("[MORE_COUNTRIES] Starting the ten more countries backfill...")
    config = load_env()
    budget_min = _knob("MORE_COUNTRIES_TIME_BUDGET_MIN", DEFAULT_MORE_COUNTRIES_TIME_BUDGET_MIN, 1,
                       MAX_MORE_COUNTRIES_TIME_BUDGET_MIN, prefix=PREFIX)
    workers = _knob("MORE_COUNTRIES_WORKERS", DEFAULT_MORE_COUNTRIES_WORKERS, 1, MAX_MORE_COUNTRIES_WORKERS,
                    prefix=PREFIX)
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])              # ONE client, so one limiter for every thread
    stats = run(db, tmdb, clock=clock if clock is not None else (lambda: datetime.now(timezone.utc)),
                sleep=sleep if sleep is not None else time.sleep, budget_min=budget_min, workers=workers,
                make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]), walk=WALK)
    if stats.get("failed"):
        sys.exit(1)  # said above: the run is red


if __name__ == "__main__":
    main()
