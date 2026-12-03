"""
Unit tests for bot/backfill_regions.py (RUN B5.11 · 0c): the eight countries'
release dates and certifications for every title already in the catalog —
movies, then shows, each in tmdb_id order, one TMDb request a title
(get_regional_payload), written by supabase_client.write_regional_info.

Resumable through bot_state['backfill_regions_cursor'] = {media_type, after};
a time budget writes the cursor and stops, the SUMMARY saying how many titles
are left; a missing table fails fast before any TMDb request, naming
media_por_pais_20261203_2_migracion.sql; a title with nothing for the eight is
«no data» and the run goes on; a 404 is «missing»; any other failure is an
error, counted and named, and fifty in a row stop the run red with the cursor
before the first of them.

Fakes only: a Supabase client whose media table applies the filters, order,
limit and count the script sends (the REAL regional writers over fake tables),
a bot_state held in a dict, a TMDb client that answers canned payloads per
title, and a clock the test moves. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import io
import os
import re
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

import requests

from bot import backfill_regions as mod
from bot.supabase_client import REGIONS_MIGRATION, SupabaseClient

FAKE_ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
            "SUPABASE_KEY": "fake-supabase-key",
            "REGIONS_WORKERS": "1"}      # B5.11.1: main() defaults to 8; these runs are the sequential walk
T = "T00:00:00.000Z"
TITLES = [("movie", 100), ("movie", 200), ("movie", 300), ("movie", 400), ("tv", 50), ("tv", 60)]
ALL_ASKED = [(media_type, tmdb_id) for media_type, tmdb_id in TITLES]
MOVIE_US = {"results": [{"iso_3166_1": "US", "release_dates": [
    {"certification": "R", "release_date": "1999-10-15" + T, "type": 3}]}]}           # 1 date row, 1 certification
SHOW_US = {"results": [{"iso_3166_1": "US", "rating": "TV-MA"}]}                       # 1 certification
NOTHING_FOR_THE_EIGHT = {"results": [{"iso_3166_1": "FR", "release_dates": [
    {"certification": "12", "release_date": "2021-01-01" + T, "type": 3}]}]}

SUMMARY_RE = re.compile(
    r"(?m)^\[REGIONS\] SUMMARY processed=(\d+) release_date_rows=(\d+) certification_rows=(\d+) no_data=(\d+) "
    r"missing=(\d+) errors=(\d+) budget_hit=(\d) cursor=(\S+) titles_left=(\S+) titles_per_s=(\S+) "
    r"workers=1$")                       # B5.11.1: the SUMMARY names the workers; every run here is sequential
SUMMARY_KEYS = ("processed", "release_date_rows", "certification_rows", "no_data", "missing", "errors", "budget_hit",
                "cursor", "titles_left", "titles_per_s")


class _ApiError(Exception):
    def __init__(self, code, message="boom"):
        super().__init__(message)
        self.code, self.message = code, message


def _http(status):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(f"{status} Client Error for url: https://api.themoviedb.invalid/3/x", response=response)


class _Query:
    def __init__(self, db, table):
        self.db, self.table, self.ops = db, table, []

    def _op(self, name, *args, **kwargs):
        self.ops.append((name, args, kwargs))
        return self

    def select(self, *a, **kw): return self._op("select", *a, **kw)
    def eq(self, *a, **kw): return self._op("eq", *a, **kw)
    def gt(self, *a, **kw): return self._op("gt", *a, **kw)
    def order(self, *a, **kw): return self._op("order", *a, **kw)
    def limit(self, *a, **kw): return self._op("limit", *a, **kw)
    def upsert(self, *a, **kw): return self._op("upsert", *a, **kw)

    def first(self, name):
        return next((o for o in self.ops if o[0] == name), None)

    def execute(self):
        self.db.requests.append(self.table)
        if self.table in self.db.missing:
            raise self.db.missing[self.table]
        if self.db.transient:
            raise self.db.transient.pop(0)
        upsert = self.first("upsert")
        if upsert is not None and self.db.plan.get(self.table):
            outcome = self.db.plan[self.table].pop(0)                 # this table's next upsert: None lands
            if outcome is not None:
                raise outcome
        if upsert is not None:
            if self.table in self.db.fail_writes:
                raise _ApiError("23514", "new row violates check constraint")
            self.db.upserts.append((self.table, upsert[1][0], upsert[2]))
            return _ns(data=[])
        if self.table != "media":
            return _ns(data=[])                                   # a regional table, present and empty
        rows = list(self.db.media)
        for _, (column, value), _ in [o for o in self.ops if o[0] == "eq"]:
            rows = [r for r in rows if r.get(column) == value]
        for _, (column, value), _ in [o for o in self.ops if o[0] == "gt"]:
            rows = [r for r in rows if r.get(column) > value]
        if self.first("order") is not None:
            rows.sort(key=lambda r: r[self.first("order")[1][0]])
        counted = len(rows)
        if self.first("limit") is not None:
            rows = rows[:self.first("limit")[1][0]]
        select = self.first("select")
        return _ns(data=copy.deepcopy(rows), count=counted if select and select[2].get("count") == "exact" else None)


def _ns(**kw):
    import types
    return types.SimpleNamespace(**kw)


class _Db:
    """SupabaseClient stand-in: the REAL regional writers over fake tables, bot_state in a dict."""

    upsert_release_dates = SupabaseClient.upsert_release_dates
    upsert_certifications = SupabaseClient.upsert_certifications

    def __init__(self, titles, cursor=None, missing=None, fail_writes=(), transient=(), plan=None):
        self.client = self
        self.media = [{"id": f"uuid-{media_type}-{tmdb_id}", "tmdb_id": tmdb_id, "media_type": media_type}
                      for media_type, tmdb_id in titles]
        self.state = {} if cursor is None else {mod.CURSOR_KEY: copy.deepcopy(cursor)}
        self.state_writes, self.upserts, self.requests = [], [], []
        self.missing, self.fail_writes, self.transient = dict(missing or {}), set(fail_writes), list(transient)
        self.plan = {table: list(outcomes) for table, outcomes in (plan or {}).items()}

    def table(self, name):
        return _Query(self, name)

    def get_bot_state(self, key):
        self.requests.append("bot_state")
        return copy.deepcopy(self.state.get(key))

    def set_bot_state(self, key, value):
        self.requests.append("bot_state")
        self.state[key] = copy.deepcopy(value)
        self.state_writes.append(copy.deepcopy(value))

    def written_for(self):
        """Every media_id a regional row was written for."""
        return {row["media_id"] for _, rows, _ in self.upserts for row in rows}


class _Clock:
    def __init__(self):
        self.now = datetime(2026, 12, 3, 12, 0, tzinfo=timezone.utc)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


class _Tmdb:
    """get_regional_payload per title: canned payloads, raised errors, every request recorded."""

    def __init__(self, payloads=None, fail=None, clock=None, tick=0):
        self.payloads, self.fail, self.clock, self.tick = dict(payloads or {}), dict(fail or {}), clock, tick
        self.asked = []

    def get_regional_payload(self, tmdb_id, media_type):
        self.asked.append((media_type, tmdb_id))
        if self.clock is not None:
            self.clock.advance(self.tick)
        if (media_type, tmdb_id) in self.fail:
            raise self.fail[(media_type, tmdb_id)]
        default = MOVIE_US if media_type == "movie" else SHOW_US
        return copy.deepcopy(self.payloads.get((media_type, tmdb_id), default))


def _run(db, tmdb, clock=None, budget_min=170):
    out, sleeps = io.StringIO(), []
    with contextlib.redirect_stdout(out):
        stats = mod.run(db, tmdb, clock=clock or _Clock(), sleep=sleeps.append, budget_min=budget_min)
    return out.getvalue(), stats


def _main(db, tmdb, env=None, clock=None):
    out, code = io.StringIO(), 0
    with mock.patch.dict(os.environ, env if env is not None else FAKE_ENV, clear=True), \
            mock.patch.object(mod, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        try:
            mod.main(clock=clock or _Clock(), sleep=lambda s: None)
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(SUMMARY_KEYS, m.groups())) if m else None


# ── B1: the cursor ────────────────────────────────────────────────────────

class ResumeTest(unittest.TestCase):

    def test_b1_it_resumes_after_the_cursor(self):
        db, tmdb = _Db(TITLES, cursor={"media_type": "movie", "after": 200}), _Tmdb()
        out, stats = _run(db, tmdb)

        self.assertEqual(tmdb.asked, [("movie", 300), ("movie", 400), ("tv", 50), ("tv", 60)])
        self.assertEqual(db.written_for(), {"uuid-movie-300", "uuid-movie-400", "uuid-tv-50", "uuid-tv-60"})
        self.assertEqual(db.state[mod.CURSOR_KEY], {"media_type": "tv", "after": 60})
        self.assertIsNone(stats["failed"])
        # A cursor on the shows never goes back to the movies.
        db, tmdb = _Db(TITLES, cursor={"media_type": "tv", "after": 50}), _Tmdb()
        _run(db, tmdb)
        self.assertEqual(tmdb.asked, [("tv", 60)])
        # Positive control: with no cursor the walk starts at the first movie and takes every title once.
        db, tmdb = _Db(TITLES), _Tmdb()
        out, _ = _run(db, tmdb)
        self.assertEqual(tmdb.asked, ALL_ASKED)
        self.assertIsNotNone(_summary(out), out)
        self.assertEqual(_summary(out)["titles_left"], "0")

    def test_the_cursor_is_written_at_each_page_end_and_only_when_it_moved(self):
        db, tmdb = _Db(TITLES), _Tmdb()
        with mock.patch.object(mod, "PAGE_SIZE", 2):
            _run(db, tmdb)

        self.assertEqual(tmdb.asked, ALL_ASKED)                              # pages of two, in order
        self.assertEqual(db.state_writes, [{"media_type": "movie", "after": 200}, {"media_type": "movie", "after": 400},
                                           {"media_type": "tv", "after": 60}])

    def test_a_value_the_script_did_not_write_stops_the_run_before_tmdb(self):
        for value in ({"media_type": "film", "after": 1}, {"media_type": "movie", "after": "300"},
                      {"media_type": "movie", "after": True}, {"media_type": "movie", "after": -1},
                      {"media_type": "movie"}, "movie:300", [1]):
            with self.subTest(value=value):
                db, tmdb = _Db(TITLES, cursor=value), _Tmdb()
                out, stats = _run(db, tmdb)
                self.assertEqual(tmdb.asked, [])
                self.assertEqual(db.state_writes, [])
                self.assertIsNotNone(stats["failed"])
                self.assertIn(f"bot_state['{mod.CURSOR_KEY}'] holds a value this script did not write", out)
        # Positive control: a value it writes is read back.
        db, tmdb = _Db(TITLES, cursor={"media_type": "movie", "after": 400}), _Tmdb()
        _run(db, tmdb)
        self.assertEqual(tmdb.asked, [("tv", 50), ("tv", 60)])


# ── B2: the time budget ───────────────────────────────────────────────────

class BudgetTest(unittest.TestCase):

    def test_b2_at_the_budget_it_writes_the_cursor_stops_and_says_how_many_are_left(self):
        clock = _Clock()
        db, tmdb = _Db(TITLES), _Tmdb(clock=clock, tick=60)               # a minute a title, two minutes of budget
        out, stats = _run(db, tmdb, clock=clock, budget_min=2)

        self.assertEqual(tmdb.asked, [("movie", 100), ("movie", 200)])
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 200})
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["processed"], summary["budget_hit"], summary["cursor"], summary["titles_left"]),
                         ("2", "1", "movie:200", "4"))
        self.assertIn("[REGIONS] time budget of 2 min reached after 2 title(s)", out)
        self.assertIsNone(stats["failed"])                                   # a plan, not a failure: exit 0
        # Positive control: with the budget to spare, the walk ends with nothing left and no budget hit.
        clock = _Clock()
        db, tmdb = _Db(TITLES), _Tmdb(clock=clock, tick=60)
        out, _ = _run(db, tmdb, clock=clock, budget_min=170)
        self.assertEqual((_summary(out)["budget_hit"], _summary(out)["titles_left"]), ("0", "0"))
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "tv", "after": 60})

    def test_a_budget_stop_is_exit_0_and_the_knob_is_refused_outside_its_range(self):
        clock = _Clock()
        out, code = _main(_Db(TITLES), _Tmdb(clock=clock, tick=60), env={**FAKE_ENV, "REGIONS_TIME_BUDGET_MIN": "1"},
                          clock=clock)
        self.assertEqual(code, 0)
        self.assertIsNotNone(_summary(out), out)
        self.assertEqual(_summary(out)["budget_hit"], "1")
        for raw in ("0", "171", "abc", ""):
            with self.subTest(raw=raw):
                db, tmdb = _Db(TITLES), _Tmdb()
                out, code = _main(db, tmdb, env={**FAKE_ENV, "REGIONS_TIME_BUDGET_MIN": raw})
                self.assertEqual(code, 1)
                self.assertIn("REGIONS_TIME_BUDGET_MIN must be between 1 and 170", out)
                self.assertEqual((tmdb.asked, db.requests), ([], []))
        # Control: the default is the job's budget, inside its 180 minutes.
        self.assertEqual((mod.DEFAULT_REGIONS_TIME_BUDGET_MIN, mod.MAX_REGIONS_TIME_BUDGET_MIN), (170, 170))


# ── B3: a missing table ───────────────────────────────────────────────────

class MissingTableTest(unittest.TestCase):

    def test_b3_a_missing_table_fails_fast_before_any_tmdb_request_naming_the_migration(self):
        cases = (("media_release_dates", _ApiError("PGRST205", "Could not find the table "
                                                               "'public.media_release_dates' in the schema cache")),
                 ("media_certifications", _ApiError("42P01", 'relation "public.media_certifications" does not exist')))
        for table, exc in cases:
            with self.subTest(table=table):
                db, tmdb = _Db(TITLES, missing={table: exc}), _Tmdb()
                out, code = _main(db, tmdb)
                self.assertEqual(code, 1)
                self.assertIn(REGIONS_MIGRATION, out)
                self.assertIn(f"public.{table}", out)
                self.assertEqual(tmdb.asked, [])                             # before any TMDb request
                self.assertEqual((db.upserts, db.state_writes), ([], []))     # nothing written
                self.assertIsNone(_summary(out))                             # a fail-fast, like load_env
        # Positive control: with both tables there, the same run asks TMDb and ends green.
        db, tmdb = _Db(TITLES), _Tmdb()
        out, code = _main(db, tmdb)
        self.assertEqual((code, tmdb.asked), (0, ALL_ASKED))

    def test_a_transient_failure_of_the_check_is_retried(self):
        db, tmdb = _Db(TITLES, transient=[_ApiError("503", "Service Unavailable")]), _Tmdb()
        out, stats = _run(db, tmdb)
        self.assertIsNone(stats["failed"])
        self.assertEqual(tmdb.asked, ALL_ASKED)
        self.assertIn("retrying in 2 s", out)

    def test_the_environment_is_checked_first(self):
        db, tmdb = _Db(TITLES), _Tmdb()
        out, code = _main(db, tmdb, env={k: v for k, v in FAKE_ENV.items() if k != "TMDB_API_KEY"})
        self.assertEqual(code, 1)
        self.assertIn("[REGIONS] ERROR: Required environment variable 'TMDB_API_KEY' is not set.", out)
        self.assertEqual((tmdb.asked, db.requests), ([], []))


# ── B4: titles without data, missing titles, errors ───────────────────────

class OutcomesTest(unittest.TestCase):

    def test_b4_a_title_with_no_data_for_the_eight_is_no_data_and_the_run_goes_on(self):
        db = _Db(TITLES[:3])
        tmdb = _Tmdb(payloads={("movie", 200): NOTHING_FOR_THE_EIGHT})
        out, stats = _run(db, tmdb)

        self.assertEqual(tmdb.asked, [("movie", 100), ("movie", 200), ("movie", 300)])
        self.assertNotIn("uuid-movie-200", db.written_for())
        summary = _summary(out)
        self.assertEqual({k: summary[k] for k in ("processed", "no_data", "errors", "release_date_rows",
                                                  "certification_rows")},
                         {"processed": "3", "no_data": "1", "errors": "0", "release_date_rows": "2",
                          "certification_rows": "2"})
        # Positive control: the titles around it wrote their rows, and the cursor passed it.
        self.assertEqual(db.written_for(), {"uuid-movie-100", "uuid-movie-300"})
        self.assertEqual(db.state[mod.CURSOR_KEY], {"media_type": "movie", "after": 300})
        self.assertIsNone(stats["failed"])

    def test_a_404_is_missing_not_an_error(self):
        db, tmdb = _Db(TITLES[:3]), _Tmdb(fail={("movie", 200): _http(404)})
        out, stats = _run(db, tmdb)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["missing"], summary["errors"], summary["processed"]), ("1", "0", "3"))
        self.assertEqual(db.state[mod.CURSOR_KEY], {"media_type": "movie", "after": 300})
        # Control: another HTTP status is an error, named in one line.
        db, tmdb = _Db(TITLES[:3]), _Tmdb(fail={("movie", 200): _http(500)})
        out, _ = _run(db, tmdb)
        self.assertEqual((_summary(out)["missing"], _summary(out)["errors"]), ("0", "1"))
        self.assertIn("[REGIONS] movie/200: ", out)

    def test_an_error_is_counted_and_named_and_the_run_goes_on(self):
        db = _Db(TITLES[:2], fail_writes={"media_certifications"})
        out, stats = _run(db, _Tmdb())
        self.assertIsNotNone(_summary(out), out)
        self.assertEqual(_summary(out)["errors"], "2")
        self.assertIn("[REGIONS] movie/100: _ApiError: new row violates check constraint (code 23514)", out)
        self.assertIn("[REGIONS] movie/200: ", out)
        self.assertIsNone(stats["failed"])

    def test_fifty_errors_in_a_row_stop_the_run_red_with_the_cursor_before_them(self):
        fail = {("movie", 200): RuntimeError("down"), ("movie", 300): RuntimeError("down"),
                ("movie", 400): RuntimeError("down")}
        db, tmdb = _Db(TITLES), _Tmdb(fail=fail)
        with mock.patch.object(mod, "ERRORS_IN_A_ROW_MAX", 3):
            out, stats = _run(db, tmdb)
        self.assertEqual(tmdb.asked, [("movie", 100), ("movie", 200), ("movie", 300), ("movie", 400)])
        self.assertEqual(db.state[mod.CURSOR_KEY], {"media_type": "movie", "after": 100})
        self.assertIsNotNone(stats["failed"])
        self.assertIn("[REGIONS] ERROR: 3 titles failed in a row", out)
        self.assertIsNotNone(_summary(out))                                  # a red run's numbers are printed
        # Positive control: two in a row, then a title that lands, and the walk goes on past them.
        fail.pop(("movie", 400))
        db, tmdb = _Db(TITLES), _Tmdb(fail=fail)
        with mock.patch.object(mod, "ERRORS_IN_A_ROW_MAX", 3):
            out, stats = _run(db, tmdb)
        self.assertEqual(tmdb.asked, ALL_ASKED)
        self.assertIsNone(stats["failed"])
        self.assertEqual(db.state[mod.CURSOR_KEY], {"media_type": "tv", "after": 60})

    def test_a_refused_key_ends_the_run_red_after_the_cursor_and_the_summary(self):
        # TmdbClient._get answers a 401 with sys.exit(1): SystemExit, which no `except Exception` sees.
        db, tmdb = _Db(TITLES), _Tmdb(fail={("movie", 300): SystemExit(1)})
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as caught:
            mod.run(db, tmdb, clock=_Clock(), sleep=lambda s: None)
        self.assertEqual(caught.exception.code, 1)                           # still the 401's exit
        self.assertEqual(tmdb.asked, [("movie", 100), ("movie", 200), ("movie", 300)])   # nothing asked after it
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 200})
        summary = _summary(out.getvalue())
        self.assertIsNotNone(summary, out.getvalue())
        self.assertEqual((summary["cursor"], summary["titles_left"]), ("movie:200", "4"))
        self.assertIn("[REGIONS] ERROR: TMDb refused the key", out.getvalue())
        # Through main, the run exits 1.
        out, code = _main(_Db(TITLES), _Tmdb(fail={("movie", 300): SystemExit(1)}))
        self.assertEqual(code, 1)
        # Positive control: the same walk without the 401 reaches the last show.
        db = _Db(TITLES)
        _run(db, _Tmdb())
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "tv", "after": 60})

    def test_a_retried_write_counts_the_rows_that_landed_once(self):
        busy = _ApiError("503", "Service Unavailable")
        # Attempt 1: the dates land, the certifications fail; attempts 2 and 3: the dates fail. The dates are there.
        db = _Db(TITLES[:1], plan={"media_release_dates": [None, busy, busy], "media_certifications": [busy]})
        out, stats = _run(db, _Tmdb())
        self.assertEqual(sum(len(rows) for name, rows, _ in db.upserts if name == "media_release_dates"), 1)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["release_date_rows"], summary["certification_rows"], summary["errors"]),
                         ("1", "0", "1"))
        # Positive control: a write that lands on its retry counts its rows once, not once per attempt.
        db = _Db(TITLES[:1], plan={"media_certifications": [busy]})
        out, stats = _run(db, _Tmdb())
        self.assertEqual(sum(len(rows) for name, rows, _ in db.upserts if name == "media_release_dates"), 2)
        self.assertEqual((_summary(out)["release_date_rows"], _summary(out)["certification_rows"],
                          _summary(out)["errors"]), ("1", "1", "0"))

    def test_a_red_stop_exits_1(self):
        fail = {("movie", t): RuntimeError("down") for t in (100, 200, 300)}
        with mock.patch.object(mod, "ERRORS_IN_A_ROW_MAX", 3):
            out, code = _main(_Db(TITLES), _Tmdb(fail=fail))
        self.assertEqual(code, 1)
        # Control: the same run, healthy, exits 0.
        self.assertEqual(_main(_Db(TITLES), _Tmdb())[1], 0)


class SummaryTest(unittest.TestCase):

    def test_the_summary_line_counts_rows_per_table_and_titles_left(self):
        db = _Db(TITLES)
        out, _ = _run(db, _Tmdb())
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: v for k, v in summary.items() if k != "titles_per_s"},
                         {"processed": "6", "release_date_rows": "4", "certification_rows": "6", "no_data": "0",
                          "missing": "0", "errors": "0", "budget_hit": "0", "cursor": "tv:60", "titles_left": "0"})
        # The rows counted are the rows the server was sent.
        sent = {table: sum(len(rows) for name, rows, _ in db.upserts if name == table)
                for table in ("media_release_dates", "media_certifications")}
        self.assertEqual(sent, {"media_release_dates": 4, "media_certifications": 6})

    def test_it_never_deletes_and_never_writes_media(self):
        import inspect
        source = inspect.getsource(mod)
        self.assertNotIn(".delete(", source)
        self.assertNotIn(".update(", source)
        # Positive control: the scan reads the module (it does upsert, through write_regional_info).
        self.assertIn("write_regional_info", source)


if __name__ == "__main__":
    unittest.main()
