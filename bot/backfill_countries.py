"""
The countries backfill (B5.15 · 2): every title's TMDb countries —
origin_country and production_countries, ISO 3166-1 codes — for the titles
already in the catalog, into public.media's two text[] columns of the same
names (migration media_pais_origen_20261220_migracion.sql; NULL = never read,
{} = read, TMDb lists none).

From B5.15 · 1 on, the nightly (Steps 9 and 10), sync_changes' refresh and the
enrichment write them from the detail call they already make; this script
fills the titles none of them will touch soon. It drains once, over about two
dispatches, and belongs to neither full sequence — for the reasons CLAUDE.md
gives for `regions`.

ONE WALKER: this is the regional backfill's walk (bot/backfill_regions.run)
with its own Walk, as backfill_translations.py is. Everything
backfill_regions.py's docstring says of the walk holds here: the movies, then
the shows, each in tmdb_id order, in keyset pages; at most `workers` titles in
flight under ONE TmdbClient (its one limiter paces every thread at
TMDB_RATE_LIMIT in total), one SupabaseClient per thread for the writes,
results read in tmdb_id order; the transient retry of a write; fifty errors in
a row stop the run red with the cursor before them; a 401 ends it red after the
cursor and the SUMMARY.

ONE REQUEST A TITLE: the plain detail (/movie/{id} or /tv/{id}, nothing
appended — both keys are top-level fields of the detail), through
TmdbClient._get (its limiter, its retries, its 401 rule), quiet on a 404 as
get_translations_payload is; parsed by tmdb.title_countries and written by
supabase_client.write_title_countries (one UPDATE of media by id).

  - a 404 is `missing` (the title is gone from TMDb), and the walk goes on;
  - a detail that answers WITHOUT both keys as lists is that title's ERROR
    (CountriesMissing), never a write and never `no_data`: if TMDb named the
    fields otherwise, the fifty-in-a-row rule stops the run red within fifty
    titles — on the first page — instead of walking the catalog for nothing;
  - a title TMDb lists no country for is written {} (read, none), so it counts
    under country_rows: `no_data` stays 0 unless a write sends nothing;
  - any other failure is an error, as in the regional walk.

THE CURSOR: bot_state['backfill_countries_cursor'] = {"media_type", "after"},
its own — it never reads or writes the regional or the translations cursor. A
fresh walk takes the key removed by hand.

THE BUDGET: COUNTRIES_TIME_BUDGET_MIN (default and ceiling 170, inside the
job's 180); when it is spent the run writes its cursor, prints the SUMMARY and
exits 0. Dispatch `countries` again while the SUMMARY's titles_left is above
zero: ≈ 190,000 titles at the translations walk's pace is about two
dispatches, the first ending at its budget. COUNTRIES_WORKERS (default 8,
1..16).

THE FAIL-FAST: before the cursor or any TMDb request, one read of
public.media's two columns (Walk.probe); the server not having them (Postgres
42703) stops the run in one line naming
media_pais_origen_20261220_migracion.sql.

SUMMARY: processed, country_rows, no_data, missing, errors, budget_hit, cursor,
titles_left, titles_per_s, workers.

Requires TMDB_API_KEY, SUPABASE_URL and SUPABASE_KEY. It writes only media's
two country columns.

Run via (HUMANS ONLY — it writes to the production database):
    python -m bot.backfill_countries
"""

import os
import sys
import time
from datetime import datetime, timezone

from .backfill_regions import Walk, _knob, run
from .supabase_client import ORIGIN_MIGRATION, SupabaseClient, country_failure, write_title_countries
from .tmdb import COUNTRY_KEYS, TmdbClient

CURSOR_KEY = "backfill_countries_cursor"
PREFIX = "[COUNTRIES]"
DEFAULT_COUNTRIES_TIME_BUDGET_MIN = 170
MAX_COUNTRIES_TIME_BUDGET_MIN = 170   # inside the job's 180 minutes
DEFAULT_COUNTRIES_WORKERS = 8
MAX_COUNTRIES_WORKERS = 16


class CountriesMissing(Exception):
    """TMDb answered the detail without both country keys: that title's error, never a write."""


def _countries_detail(tmdb, tmdb_id: int, media_type: str) -> dict:
    """The walk's one request a title: the plain detail, a 404 quiet (the walk counts it). A detail
    that answered without both keys as lists raises CountriesMissing (the title's error)."""
    kind = "movie" if media_type == "movie" else "tv"
    detail = tmdb._get(f"/{kind}/{tmdb_id}", quiet_statuses=frozenset({404}))
    if not isinstance(detail, dict) or not all(isinstance(detail.get(key), list) for key in COUNTRY_KEYS):
        raise CountriesMissing(f"TMDb answered {kind}/{tmdb_id} without {' and '.join(COUNTRY_KEYS)}")
    return detail


WALK = Walk(prefix=PREFIX, thread_name="countries", cursor_key=CURSOR_KEY, tables=("media",),
            migration=ORIGIN_MIGRATION, fetch=_countries_detail, write=write_title_countries,
            row_counts=("country_rows",), failure=country_failure, write_name="the countries write",
            probe=",".join(COUNTRY_KEYS))


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[COUNTRIES] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def main(clock=None, sleep=None) -> None:
    """*clock* returns the current instant (aware UTC) and *sleep* stands in
    for time.sleep; both injected by tests, the real ones otherwise."""
    print("[COUNTRIES] Starting the titles' countries backfill...")
    config = load_env()
    budget_min = _knob("COUNTRIES_TIME_BUDGET_MIN", DEFAULT_COUNTRIES_TIME_BUDGET_MIN, 1,
                       MAX_COUNTRIES_TIME_BUDGET_MIN, prefix=PREFIX)
    workers = _knob("COUNTRIES_WORKERS", DEFAULT_COUNTRIES_WORKERS, 1, MAX_COUNTRIES_WORKERS, prefix=PREFIX)
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])              # ONE client, so one limiter for every thread
    stats = run(db, tmdb, clock=clock if clock is not None else (lambda: datetime.now(timezone.utc)),
                sleep=sleep if sleep is not None else time.sleep, budget_min=budget_min, workers=workers,
                make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]), walk=WALK)
    if stats.get("failed"):
        sys.exit(1)  # said above: the run is red


if __name__ == "__main__":
    main()
