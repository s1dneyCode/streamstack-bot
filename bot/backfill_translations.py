"""
The translations backfill (B5.12 · 0c): every title's Spanish title and synopsis
(tmdb.TRANSLATION_LOCALES: es-MX, es-ES) for the titles already in the
catalog, into public.media_translations.

From B5.12 · 0b on, the nightly (Steps 9 and 10), sync_changes' refresh and the
enrichment write them from the detail call they already make (`translations`
appended last); this script fills the titles none of them will touch soon. It
drains once, over two dispatches, and belongs to neither full sequence — for
the reasons CLAUDE.md gives for `regions`.

ONE WALKER: this is the regional backfill's walk (bot/backfill_regions.run)
with its own Walk — the fetch, the write, the table and its migration, the
cursor key, the row counts, the failure line, the log prefix and the thread
name. Everything backfill_regions.py's docstring says of the walk holds here:
the movies, then the shows, each in tmdb_id order, in keyset pages; at most
`workers` titles in flight under ONE TmdbClient (its one limiter paces every
thread at TMDB_RATE_LIMIT in total), one SupabaseClient per thread for the
writes, results read in tmdb_id order; the transient retry of a write; fifty
errors in a row stop the run red with the cursor before them; a 401 ends it red
after the cursor and the SUMMARY.

ONE REQUEST A TITLE: TmdbClient.get_translations_payload, the detail call with
`append_to_response=translations` (quiet on a 404), parsed and written by
supabase_client.write_title_translations (upsert on (media_id, locale), never a
delete; nothing to write makes no request).

  - a title with nothing in Spanish is `no_data`, and the walk goes on;
  - a 404 is `missing` (the title is gone from TMDb), and the walk goes on;
  - a detail that answers WITHOUT the appended key is that title's ERROR
    (TranslationsMissing), never `no_data`: if TMDb stopped honouring the
    append for a type, the fifty-in-a-row rule stops the run red within fifty
    titles instead of walking the catalog for nothing;
  - any other failure is an error, as in the regional walk.

THE CURSOR: bot_state['backfill_translations_cursor'] = {"media_type", "after"},
its own — it never reads or writes backfill_regions_cursor. A fresh walk takes
the key removed by hand.

THE BUDGET: TRANSLATIONS_TIME_BUDGET_MIN (default and ceiling 170, inside the
job's 180); when it is spent the run writes its cursor, prints the SUMMARY and
exits 0. Dispatch `translations` again while the SUMMARY's titles_left is above
zero: ≈ 184,000 titles at the regional backfill's ≈ 17.7 a second is two
dispatches, the first ending at its budget. TRANSLATIONS_WORKERS (default 8,
1..16).

THE FAIL-FAST: before the cursor or any TMDb request, one read of
public.media_translations; the server not having it stops the run, naming
media_traducciones_20261209_2_migracion.sql.

SUMMARY: processed, translation_rows, es-MX, es-ES (rows per locale, in
TRANSLATION_LOCALES' order), no_data, missing, errors, budget_hit, cursor,
titles_left, titles_per_s, workers.

Requires TMDB_API_KEY, SUPABASE_URL and SUPABASE_KEY. It never writes media:
media.title and media.overview stay English (the app's fallback).

Run via (HUMANS ONLY — it writes to the production database):
    python -m bot.backfill_translations
"""

import os
import sys
import time
from datetime import datetime, timezone

from .backfill_regions import Walk, _knob, run
from .supabase_client import (TRANSLATIONS_MIGRATION, TRANSLATIONS_TABLE, SupabaseClient, translation_failure,
                              write_title_translations)
from .tmdb import TRANSLATION_LOCALES, TmdbClient, has_translations

CURSOR_KEY = "backfill_translations_cursor"
PREFIX = "[TRANSLATIONS]"
DEFAULT_TRANSLATIONS_TIME_BUDGET_MIN = 170
MAX_TRANSLATIONS_TIME_BUDGET_MIN = 170   # inside the job's 180 minutes
DEFAULT_TRANSLATIONS_WORKERS = 8
MAX_TRANSLATIONS_WORKERS = 16


class TranslationsMissing(Exception):
    """TMDb answered the detail without the appended translations: that title's error, never no_data."""


def _translations_detail(tmdb, tmdb_id: int, media_type: str) -> dict:
    """The walk's one request a title: the detail with `translations` appended. A detail that
    answered without the key raises TranslationsMissing (the title's error)."""
    detail = tmdb.get_translations_payload(tmdb_id, media_type)
    if not has_translations(detail):
        raise TranslationsMissing(f"TMDb answered {media_type}/{tmdb_id} without the appended translations")
    return detail


WALK = Walk(prefix=PREFIX, thread_name="translations", cursor_key=CURSOR_KEY, tables=(TRANSLATIONS_TABLE,),
            migration=TRANSLATIONS_MIGRATION, fetch=_translations_detail, write=write_title_translations,
            row_counts=("translation_rows",) + TRANSLATION_LOCALES, failure=translation_failure,
            write_name="the translation write")


def load_env() -> dict[str, str]:
    required = ["TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY"]
    config: dict[str, str] = {}
    for key in required:
        value = os.environ.get(key)
        if not value:
            print(f"[TRANSLATIONS] ERROR: Required environment variable '{key}' is not set.")
            sys.exit(1)
        config[key] = value
    return config


def main(clock=None, sleep=None) -> None:
    """*clock* returns the current instant (aware UTC) and *sleep* stands in
    for time.sleep; both injected by tests, the real ones otherwise."""
    print("[TRANSLATIONS] Starting the Spanish titles and synopses backfill...")
    config = load_env()
    budget_min = _knob("TRANSLATIONS_TIME_BUDGET_MIN", DEFAULT_TRANSLATIONS_TIME_BUDGET_MIN, 1,
                       MAX_TRANSLATIONS_TIME_BUDGET_MIN, prefix=PREFIX)
    workers = _knob("TRANSLATIONS_WORKERS", DEFAULT_TRANSLATIONS_WORKERS, 1, MAX_TRANSLATIONS_WORKERS, prefix=PREFIX)
    db = SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"])
    tmdb = TmdbClient(api_key=config["TMDB_API_KEY"])              # ONE client, so one limiter for every thread
    stats = run(db, tmdb, clock=clock if clock is not None else (lambda: datetime.now(timezone.utc)),
                sleep=sleep if sleep is not None else time.sleep, budget_min=budget_min, workers=workers,
                make_db=lambda: SupabaseClient(url=config["SUPABASE_URL"], key=config["SUPABASE_KEY"]), walk=WALK)
    if stats.get("failed"):
        sys.exit(1)  # said above: the run is red


if __name__ == "__main__":
    main()
