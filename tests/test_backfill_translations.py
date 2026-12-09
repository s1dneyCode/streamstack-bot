"""
Unit tests for bot/backfill_translations.py (RUN B5.12 · 0c): every title's
Spanish title and synopsis (tmdb.TRANSLATION_LOCALES), for the titles already
in the catalog, into public.media_translations — on the regional backfill's ONE
walker (bot/backfill_regions.run), which takes as arguments what differs (a
Walk: the fetch, the write, the tables and their migration, the cursor key, the
row counts' names, the failure line, the log prefix, the thread name).

  B1 it resumes after its OWN cursor (backfill_translations_cursor) and never
     reads or writes backfill_regions_cursor; `regions` never touches its (control);
  B2 at the budget it writes the cursor, stops with exit 0, and the SUMMARY says
     how many titles are left;
  B3 a missing table fails fast, before the cursor and before any TMDb request,
     naming media_traducciones_20261209_2_migracion.sql;
  B4 a title with nothing in Spanish is no_data, a 404 is missing, and the walk goes on;
  B5 a detail that answers WITHOUT the appended key is that title's error, never
     no_data, and fifty in a row stop the run red with the cursor before them;
  B6 with workers, the rows written, the counts and the cursor equal the
     single-worker run's for the same catalog.
(B7 is the report's: the regional backfill's own test files pass unedited.
B8 is tests/test_workflow_backfill_translations.py.)

Fakes only: tests/test_backfill_regions.py's database and clock (and
tests/test_backfill_regions_workers.py's thread-safe ones), with the REAL
translations writer added, and a TMDb client that answers canned details. No
network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import inspect
import io
import os
import re
import threading
import unittest
from unittest import mock

from bot import backfill_regions, backfill_translations as mod
from bot.supabase_client import TRANSLATIONS_MIGRATION, SupabaseClient
from tests.test_backfill_regions import TITLES, _ApiError, _Clock, _Db, _http
from tests.test_backfill_regions import _Tmdb as _RegionsTmdb
from tests.test_backfill_regions_workers import _SafeDb, _Writer

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key", "TRANSLATIONS_WORKERS": "1"}
REGIONS_KEY, TRANSLATIONS_KEY = "backfill_regions_cursor", "backfill_translations_cursor"
ALL_ASKED = [(media_type, tmdb_id) for media_type, tmdb_id in TITLES]


def _item(country, **data):
    return {"iso_3166_1": country, "iso_639_1": "es", "name": "Español", "english_name": "Spanish", "data": data}


# A movie with both Spanish items (2 rows); a Spanish-original show with no Spanish item (its original
# name, both locales: 2 rows); a title with nothing in Spanish; a detail without the appended key.
MOVIE = {"original_language": "en", "original_title": "Dune",
         "translations": {"translations": [_item("MX", title="Dune: Parte uno", overview="Arrakis."),
                                           _item("ES", title="Dune", overview="")]}}
SHOW = {"original_language": "es", "original_name": "La casa de papel", "translations": {"translations": []}}
NOTHING_IN_SPANISH = {"original_language": "en", "original_title": "Dune",
                      "translations": {"translations": [{"iso_3166_1": "US", "iso_639_1": "en",
                                                         "data": {"title": "Dune", "overview": "Arrakis."}}]}}
KEYLESS = {"original_language": "es", "original_title": "El hoyo"}

SUMMARY_RE = re.compile(
    r"(?m)^\[TRANSLATIONS\] SUMMARY processed=(\d+) translation_rows=(\d+) es-MX=(\d+) es-ES=(\d+) no_data=(\d+) "
    r"missing=(\d+) errors=(\d+) budget_hit=(\d) cursor=(\S+) titles_left=(\S+) titles_per_s=(\S+) workers=(\d+)$")
KEYS = ("processed", "translation_rows", "es-MX", "es-ES", "no_data", "missing", "errors", "budget_hit", "cursor",
        "titles_left", "titles_per_s", "workers")


class _TDb(_Db):
    """B1–B4's regional database, with the REAL translations writer, bot_state keys recorded."""

    upsert_translations = SupabaseClient.upsert_translations

    def __init__(self, titles, state=None, **kwargs):
        super().__init__(titles, **kwargs)
        self.state = copy.deepcopy(state or {})
        self.keys_read, self.keys_written = [], []

    def get_bot_state(self, key):
        self.keys_read.append(key)
        return super().get_bot_state(key)

    def set_bot_state(self, key, value):
        self.keys_written.append(key)
        return super().set_bot_state(key, value)

    def rows(self):
        """Every media_translations row written, as (media_id, locale, title, overview)."""
        return {(r["media_id"], r["locale"], r["title"], r["overview"]) for name, rows, _ in self.upserts
                if name == "media_translations" for r in rows}


class _TWriter(_Writer):
    upsert_translations = SupabaseClient.upsert_translations


class _TSafeDb(_SafeDb):
    """The workers' database: _SafeDb's lock and per-thread writers, with the translations writer."""

    upsert_translations = SupabaseClient.upsert_translations

    def __init__(self, titles, **kwargs):
        super().__init__(titles, **kwargs)

    def factory(self):
        with self.lock:
            writer = _TWriter(self)
            self.writers.append(writer)
            return writer

    def rows(self):
        return _TDb.rows(self)


class _TTmdb:
    """get_translations_payload per title: canned details, raised errors, every request and its thread recorded."""

    def __init__(self, details=None, fail=None, clock=None, tick=0):
        self.details, self.fail, self.clock, self.tick = dict(details or {}), dict(fail or {}), clock, tick
        self.asked, self.thread_names, self.lock = [], set(), threading.Lock()

    def get_translations_payload(self, tmdb_id, media_type):
        with self.lock:
            self.asked.append((media_type, tmdb_id))
            self.thread_names.add(threading.current_thread().name)
            if self.clock is not None:
                self.clock.advance(self.tick)
        if (media_type, tmdb_id) in self.fail:
            raise self.fail[(media_type, tmdb_id)]
        default = MOVIE if media_type == "movie" else SHOW
        return copy.deepcopy(self.details.get((media_type, tmdb_id), default))

    def get_regional_payload(self, tmdb_id, media_type):
        raise AssertionError("the translations walk asked for a regional payload")


def _main(db, tmdb, env=None, clock=None):
    out, code = io.StringIO(), 0
    constructor = db.constructor if isinstance(db, _SafeDb) else (lambda **kw: db)
    with mock.patch.dict(os.environ, env if env is not None else ENV, clear=True), \
            mock.patch.object(mod, "SupabaseClient", constructor), \
            mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        try:
            mod.main(clock=clock or _Clock(), sleep=lambda s: None)
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, m.groups())) if m else None


def _field(out, key):
    """One field of the SUMMARY, or None when there is no SUMMARY line."""
    return (_summary(out) or {}).get(key)


# ── B1: its own cursor ────────────────────────────────────────────────────

class CursorTest(unittest.TestCase):

    def test_b1_it_resumes_after_its_own_cursor_and_never_touches_the_regions_cursor(self):
        regions_cursor = {"media_type": "tv", "after": 50}
        db = _TDb(TITLES, state={REGIONS_KEY: regions_cursor, TRANSLATIONS_KEY: {"media_type": "movie", "after": 200}})
        tmdb = _TTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        self.assertEqual(mod.CURSOR_KEY, TRANSLATIONS_KEY)
        self.assertEqual(tmdb.asked, [("movie", 300), ("movie", 400), ("tv", 50), ("tv", 60)])
        self.assertEqual(set(db.keys_read), {TRANSLATIONS_KEY})
        self.assertEqual(set(db.keys_written), {TRANSLATIONS_KEY})
        self.assertEqual(db.state[TRANSLATIONS_KEY], {"media_type": "tv", "after": 60})
        self.assertEqual(db.state[REGIONS_KEY], regions_cursor)                 # untouched
        self.assertIn("[TRANSLATIONS] cursor: movie:200; budget 170 min; workers 1", out)
        # With no cursor of its own it starts at the first movie, whatever the regions cursor says.
        db, tmdb = _TDb(TITLES, state={REGIONS_KEY: regions_cursor}), _TTmdb()
        _main(db, tmdb)
        self.assertEqual(tmdb.asked, ALL_ASKED)

    def test_b1_control_regions_never_touches_the_translations_cursor(self):
        translations_cursor = {"media_type": "movie", "after": 400}
        db = _TDb(TITLES, state={REGIONS_KEY: {"media_type": "movie", "after": 200},
                                 TRANSLATIONS_KEY: translations_cursor})
        tmdb = _RegionsTmdb()
        with contextlib.redirect_stdout(io.StringIO()):
            stats = backfill_regions.run(db, tmdb, clock=_Clock(), sleep=lambda s: None)

        self.assertIsNone(stats["failed"])
        self.assertEqual(tmdb.asked, [("movie", 300), ("movie", 400), ("tv", 50), ("tv", 60)])
        self.assertEqual((set(db.keys_read), set(db.keys_written)), ({REGIONS_KEY}, {REGIONS_KEY}))
        self.assertEqual(db.state[TRANSLATIONS_KEY], translations_cursor)        # untouched
        self.assertEqual(db.rows(), set())                                       # and no translation written


# ── B2: the time budget ───────────────────────────────────────────────────

class BudgetTest(unittest.TestCase):

    def test_b2_at_the_budget_it_writes_the_cursor_exits_0_and_says_how_many_are_left(self):
        clock = _Clock()
        db, tmdb = _TDb(TITLES), _TTmdb(clock=clock, tick=60)                 # a minute a title, two of budget
        out, code = _main(db, tmdb, env={**ENV, "TRANSLATIONS_TIME_BUDGET_MIN": "2"}, clock=clock)

        self.assertEqual(code, 0, out)
        self.assertEqual(tmdb.asked, [("movie", 100), ("movie", 200)])
        self.assertEqual(db.state.get(TRANSLATIONS_KEY), {"media_type": "movie", "after": 200})
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["processed"], summary["budget_hit"], summary["cursor"], summary["titles_left"]),
                         ("2", "1", "movie:200", "4"))
        self.assertIn("[TRANSLATIONS] time budget of 2 min reached after 2 title(s)", out)
        # Positive control: with the budget to spare, the walk ends with nothing left and no budget hit.
        clock = _Clock()
        db, tmdb = _TDb(TITLES), _TTmdb(clock=clock, tick=60)
        out, code = _main(db, tmdb, clock=clock)
        self.assertEqual((code, _field(out, "budget_hit"), _field(out, "titles_left")), (0, "0", "0"))
        self.assertEqual(db.state.get(TRANSLATIONS_KEY), {"media_type": "tv", "after": 60})

    def test_the_knobs_default_to_the_jobs_budget_and_eight_workers_and_are_refused_outside_their_range(self):
        self.assertEqual((mod.DEFAULT_TRANSLATIONS_TIME_BUDGET_MIN, mod.MAX_TRANSLATIONS_TIME_BUDGET_MIN), (170, 170))
        self.assertEqual((mod.DEFAULT_TRANSLATIONS_WORKERS, mod.MAX_TRANSLATIONS_WORKERS), (8, 16))
        for name, raw, bounds in (("TRANSLATIONS_TIME_BUDGET_MIN", "0", "1 and 170"),
                                  ("TRANSLATIONS_TIME_BUDGET_MIN", "171", "1 and 170"),
                                  ("TRANSLATIONS_WORKERS", "0", "1 and 16"), ("TRANSLATIONS_WORKERS", "17", "1 and 16"),
                                  ("TRANSLATIONS_WORKERS", "x", "1 and 16")):
            with self.subTest(name=name, raw=raw):
                db, tmdb = _TDb(TITLES), _TTmdb()
                out, code = _main(db, tmdb, env={**ENV, name: raw})
                self.assertEqual(code, 1)
                self.assertIn(f"[TRANSLATIONS] ERROR: {name} must be between {bounds} (got {raw!r}).", out)
                self.assertEqual((tmdb.asked, db.requests), ([], []))
        # Control: without the knobs, main() walks with eight workers (one TMDb client for all).
        db, tmdb = _TSafeDb(TITLES), _TTmdb()
        out, code = _main(db, tmdb, env={k: v for k, v in ENV.items() if k != "TRANSLATIONS_WORKERS"})
        self.assertEqual((code, _field(out, "workers")), (0, "8"))

    def test_the_environment_is_checked_first(self):
        db, tmdb = _TDb(TITLES), _TTmdb()
        out, code = _main(db, tmdb, env={k: v for k, v in ENV.items() if k != "TMDB_API_KEY"})
        self.assertEqual(code, 1)
        self.assertIn("[TRANSLATIONS] ERROR: Required environment variable 'TMDB_API_KEY' is not set.", out)
        self.assertEqual((tmdb.asked, db.requests), ([], []))


# ── B3: a missing table ───────────────────────────────────────────────────

class MissingTableTest(unittest.TestCase):

    def test_b3_a_missing_table_fails_fast_before_the_cursor_and_any_tmdb_request(self):
        gone = _ApiError("PGRST205", "Could not find the table 'public.media_translations' in the schema cache")
        db, tmdb = _TDb(TITLES, missing={"media_translations": gone}), _TTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 1)
        self.assertEqual(tmdb.asked, [])
        self.assertEqual(db.requests, ["media_translations"])                   # neither the cursor nor media
        self.assertEqual(db.keys_read, [])
        self.assertIn(f"[TRANSLATIONS] ERROR: the server has no public.media_translations — apply "
                      f"{TRANSLATIONS_MIGRATION} before this backfill (nothing was asked of TMDb).", out)
        self.assertEqual(TRANSLATIONS_MIGRATION, "media_traducciones_20261209_2_migracion.sql")
        # Control: with the table there, the check is that one table (never the regional ones) and TMDb is asked.
        db, tmdb = _TDb(TITLES), _TTmdb()
        _main(db, tmdb)
        self.assertEqual(db.requests[0], "media_translations")
        self.assertNotIn("media_release_dates", db.requests)
        self.assertNotIn("media_certifications", db.requests)
        self.assertEqual(tmdb.asked, ALL_ASKED)

    def test_a_table_gone_mid_walk_stops_it_red_naming_the_migration(self):
        gone = _ApiError("42P01", 'relation "public.media_translations" does not exist')
        db = _TDb(TITLES, plan={"media_translations": [None, gone]})            # the second title's write
        out, code = _main(db, _TTmdb())

        self.assertEqual(code, 1)
        self.assertIn(f"[TRANSLATIONS] ERROR: the translation write of movie/200: the server has no "
                      f"public.media_translations — apply {TRANSLATIONS_MIGRATION}.", out)
        self.assertEqual(db.state.get(TRANSLATIONS_KEY), {"media_type": "movie", "after": 100})
        self.assertIsNotNone(_summary(out), out)


# ── B4: no_data, missing, and the walk goes on ────────────────────────────

class OutcomesTest(unittest.TestCase):

    def test_b4_nothing_in_spanish_is_no_data_a_404_is_missing_and_the_walk_goes_on(self):
        db = _TDb(TITLES)
        tmdb = _TTmdb(details={("movie", 200): NOTHING_IN_SPANISH}, fail={("movie", 300): _http(404)})
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        self.assertEqual(tmdb.asked, ALL_ASKED)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: summary[k] for k in KEYS if k not in ("titles_per_s", "workers")},
                         {"processed": "6", "translation_rows": "8", "es-MX": "4", "es-ES": "4", "no_data": "1",
                          "missing": "1", "errors": "0", "budget_hit": "0", "cursor": "tv:60", "titles_left": "0"})
        # The rows are the parser's: a movie's own Spanish items; a Spanish-original show's original name.
        self.assertEqual(db.rows(), {
            ("uuid-movie-100", "es-MX", "Dune: Parte uno", "Arrakis."), ("uuid-movie-100", "es-ES", "Dune", None),
            ("uuid-movie-400", "es-MX", "Dune: Parte uno", "Arrakis."), ("uuid-movie-400", "es-ES", "Dune", None),
            ("uuid-tv-50", "es-MX", "La casa de papel", None), ("uuid-tv-50", "es-ES", "La casa de papel", None),
            ("uuid-tv-60", "es-MX", "La casa de papel", None), ("uuid-tv-60", "es-ES", "La casa de papel", None)})
        self.assertNotIn("[TRANSLATIONS] movie/", out)                          # no error line

    def test_it_never_deletes_and_never_writes_media(self):
        source = inspect.getsource(mod)
        self.assertNotIn(".delete(", source)
        self.assertNotIn(".update(", source)
        self.assertIn("write_title_translations", source)                       # positive control: the scan reads it
        db = _TDb(TITLES)
        _main(db, _TTmdb())
        self.assertEqual({name for name, _, _ in db.upserts}, {"media_translations"})


# ── B5: a keyless answer is an error ──────────────────────────────────────

class KeylessTest(unittest.TestCase):

    def test_b5_a_detail_without_the_appended_key_is_that_titles_error_never_no_data(self):
        db = _TDb(TITLES)
        out, code = _main(db, _TTmdb(details={("movie", 200): KEYLESS}))

        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["errors"], summary["no_data"], summary["processed"]), ("1", "0", "6"))
        self.assertIn("[TRANSLATIONS] movie/200: TranslationsMissing: TMDb answered movie/200 without the appended "
                      "translations", out)
        self.assertNotIn("uuid-movie-200", {media_id for media_id, _, _, _ in db.rows()})   # nothing written
        self.assertEqual(code, 0)                                                # one error: the walk went on
        self.assertEqual(db.state.get(TRANSLATIONS_KEY), {"media_type": "tv", "after": 60})

    def test_b5_fifty_keyless_answers_in_a_row_stop_the_run_red_with_the_cursor_before_them(self):
        titles = [("movie", n) for n in range(1, 61)]
        details = {("movie", n): KEYLESS for n in range(2, 52)}                  # 2..51: fifty in a row
        db, tmdb = _TDb(titles), _TTmdb(details=details)
        out, code = _main(db, tmdb)

        self.assertEqual(code, 1)
        self.assertEqual(tmdb.asked, [("movie", n) for n in range(1, 52)])      # nothing after the fiftieth
        self.assertIn("[TRANSLATIONS] ERROR: 50 titles failed in a row — TMDb or the database is down; stopping "
                      "with the cursor before them (movie:1).", out)
        self.assertEqual(db.state.get(TRANSLATIONS_KEY), {"media_type": "movie", "after": 1})
        self.assertEqual(_field(out, "errors"), "50")
        # Control: forty-nine in a row and a title that lands: the walk goes on to the end.
        details = {("movie", n): KEYLESS for n in range(2, 51)}
        db, tmdb = _TDb(titles), _TTmdb(details=details)
        out, code = _main(db, tmdb)
        self.assertEqual((code, len(tmdb.asked), _field(out, "errors")), (0, 60, "49"))


# ── B6: workers ───────────────────────────────────────────────────────────

CATALOG = ([("movie", n) for n in range(100, 1300, 100)] + [("tv", n) for n in range(10, 70, 10)])
VARIETY = {"details": {("movie", 300): NOTHING_IN_SPANISH, ("movie", 700): KEYLESS, ("tv", 30): NOTHING_IN_SPANISH},
           "fail": {("movie", 500): _http(404)}}


class WorkersTest(unittest.TestCase):

    def test_b6_with_workers_the_rows_counts_and_cursor_equal_the_single_worker_runs(self):
        runs = {}
        for workers in ("1", "4"):
            db, tmdb = _TSafeDb(CATALOG), _TTmdb(**VARIETY)
            out, code = _main(db, tmdb, env={**ENV, "TRANSLATIONS_WORKERS": workers})
            summary = _summary(out)
            self.assertIsNotNone(summary, out)
            runs[workers] = (code, db.rows(), {k: v for k, v in summary.items() if k not in ("titles_per_s", "workers")},
                             db.state.get(TRANSLATIONS_KEY), sorted(tmdb.asked), tmdb.thread_names, summary["workers"])

        self.assertEqual(runs["4"][:5], runs["1"][:5])
        self.assertEqual(runs["1"][2]["errors"], "1")                           # the keyless one
        self.assertEqual((runs["1"][2]["no_data"], runs["1"][2]["missing"]), ("2", "1"))
        self.assertEqual(runs["1"][3], {"media_type": "tv", "after": 60})
        self.assertEqual((runs["1"][6], runs["4"][6]), ("1", "4"))
        # The pool's threads carry the walk's own name; one worker is the sequential walk, on the main thread.
        self.assertTrue(runs["4"][5] and all(name.startswith("translations") for name in runs["4"][5]), runs["4"][5])
        self.assertEqual(runs["1"][5], {threading.main_thread().name})

    def test_control_the_regions_pool_keeps_its_own_thread_name(self):
        names, real = set(), _RegionsTmdb.get_regional_payload

        class _Named(_RegionsTmdb):
            def get_regional_payload(self, tmdb_id, media_type):
                names.add(threading.current_thread().name)
                return real(self, tmdb_id, media_type)

        db = _SafeDb(TITLES)
        with contextlib.redirect_stdout(io.StringIO()):
            backfill_regions.run(db, _Named(), clock=_Clock(), sleep=lambda s: None, workers=3, make_db=db.factory)
        self.assertTrue(names and all(name.startswith("regions") for name in names), names)


if __name__ == "__main__":
    unittest.main()
