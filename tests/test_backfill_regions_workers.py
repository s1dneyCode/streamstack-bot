"""
The regional backfill walks with workers (RUN B5.11.1 · 0b): REGIONS_WORKERS
threads (default 8, 1..16) under ONE TmdbClient and its one limiter, one
SupabaseClient per thread for the writes (a factory main() hands run), and
the results read in tmdb_id order, so the stats, the error lines, the streak,
the progress line and the cursor mean what they meant in the sequential walk.
Titles are submitted in chunks of workers × CHUNK_PER_WORKER, the budget
checked before each one; a stop while reading (the streak, a 401) ends the
reading there, and a title finished beyond it is neither counted nor passed
by the cursor. workers=1 is the sequential walk, step for step.

The fakes are B1–B4's (tests/test_backfill_regions.py), subclassed with one
lock around every request, clock advance and append, since several threads
now share them; B1–B4's own fakes are unchanged. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import inspect
import io
import json
import os
import re
import threading
import time as real_time
import unittest
from datetime import timedelta
from unittest import mock

from bot import backfill_regions as mod
from bot.supabase_client import RELEASE_DATES_TABLE, SupabaseClient
from bot.tmdb import TmdbClient
from tests.test_backfill_regions import (MOVIE_US, NOTHING_FOR_THE_EIGHT, SHOW_US, SUMMARY_KEYS, TITLES, _Clock, _Db,
                                         _http, _Query, _Tmdb)

BASE_ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
            "SUPABASE_KEY": "fake-supabase-key"}
SUMMARY_RE = re.compile(
    r"(?m)^\[REGIONS\] SUMMARY processed=(\d+) release_date_rows=(\d+) certification_rows=(\d+) no_data=(\d+) "
    r"missing=(\d+) errors=(\d+) budget_hit=(\d) cursor=(\S+) titles_left=(\S+) titles_per_s=(\S+) workers=(\d+)$")
KEYS = SUMMARY_KEYS + ("workers",)
START_RE = re.compile(r"(?m)^\[REGIONS\] cursor: \S+.*; budget \d+ min; workers (\d+)$")


# ── thread-safe fakes over B1–B4's ────────────────────────────────────────

class _SafeQuery(_Query):
    def execute(self):
        with self.db.lock:
            return super().execute()


class _SafeDb(_Db):
    """The main thread's client: B1–B4's _Db behind one lock. `factory` makes a worker's client over the same
    tables; `constructor` stands in for SupabaseClient in main() (the first call is this client)."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock = threading.RLock()
        self.writers, self.main_tables, self.constructed = [], [], 0

    def table(self, name):
        with self.lock:
            self.main_tables.append(name)
        return _SafeQuery(self, name)

    def get_bot_state(self, key):
        with self.lock:
            return super().get_bot_state(key)

    def set_bot_state(self, key, value):
        with self.lock:
            return super().set_bot_state(key, value)

    def factory(self):
        with self.lock:
            writer = _Writer(self)
            self.writers.append(writer)
            return writer

    def constructor(self, **kwargs):
        with self.lock:
            self.constructed += 1
            first = self.constructed == 1
        return self if first else self.factory()


class _Writer:
    """A worker's SupabaseClient: the REAL regional writers over its db's tables, and the threads that used it."""

    upsert_release_dates = SupabaseClient.upsert_release_dates
    upsert_certifications = SupabaseClient.upsert_certifications

    def __init__(self, db):
        self.db, self.client, self.threads = db, self, set()

    def table(self, name):
        with self.db.lock:
            self.threads.add(threading.get_ident())
        return _SafeQuery(self.db, name)


class _SafeTmdb(_Tmdb):
    """B1–B4's _Tmdb behind one lock; `delays` holds a title back (real seconds, before the lock), and `done`
    records the order titles finished in, `threads` the threads that asked."""

    def __init__(self, *args, delays=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock, self.delays, self.done, self.threads = threading.Lock(), dict(delays or {}), [], set()

    def get_regional_payload(self, tmdb_id, media_type):
        real_time.sleep(self.delays.get((media_type, tmdb_id), 0))
        with self.lock:
            self.threads.add(threading.get_ident())
            try:
                return super().get_regional_payload(tmdb_id, media_type)
            finally:
                self.done.append((media_type, tmdb_id))


class _StepClock(_Clock):
    """A clock that moves *step* seconds at every read: only the main thread reads it."""

    def __init__(self, step):
        super().__init__()
        self.step = step

    def __call__(self):
        now = self.now
        self.advance(self.step)
        return now


def _run(db, tmdb, *, workers, clock=None, budget_min=170):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        stats = mod.run(db, tmdb, clock=clock or _Clock(), sleep=lambda s: None, budget_min=budget_min,
                        workers=workers, make_db=db.factory)
    return out.getvalue(), stats


def _main(db, tmdb, env, clock=None, tmdb_class=None):
    out, code = io.StringIO(), 0
    with mock.patch.dict(os.environ, env, clear=True), \
            mock.patch.object(mod, "SupabaseClient", db.constructor), \
            mock.patch.object(mod, "TmdbClient", tmdb_class or (lambda **kw: tmdb)), \
            contextlib.redirect_stdout(out):
        try:
            mod.main(clock=clock or _Clock(), sleep=lambda s: None)
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, m.groups())) if m else None


def _without_workers(out):
    """The output with the workers named nowhere: the start line's `; workers N` and the SUMMARY's ` workers=N`."""
    return re.sub(r"(?m) workers=\d+$", "", re.sub(r"(?m); workers \d+$", "", out))


def _rows(db):
    """Every upsert sent but its rows' updated_at (the wall clock's), in an order that does not depend on the
    threads."""
    return sorted(json.dumps([table, [{k: v for k, v in row.items() if k != "updated_at"} for row in rows], kwargs],
                             sort_keys=True) for table, rows, kwargs in db.upserts)


# ── W1: the same walk at four workers as at one ──────────────────────────

class SameWalkTest(unittest.TestCase):

    def _both(self, cursor=None):
        """B1/B4's catalogue — a title with nothing for the eight, a 404, a 500 — at one worker and at four; the
        first title is held back, so at four it finishes after the titles behind it."""
        runs = {}
        for workers in (1, 4):
            db = _SafeDb(TITLES, cursor=cursor)
            tmdb = _SafeTmdb(payloads={("movie", 200): NOTHING_FOR_THE_EIGHT},
                             fail={("movie", 300): _http(404), ("tv", 50): _http(500)},
                             delays={("movie", 100): 0.3, ("movie", 300): 0.1})
            with mock.patch.object(mod, "PROGRESS_EVERY", 2):
                out, stats = _run(db, tmdb, workers=workers)
            runs[workers] = (db, tmdb, out, stats)
        return runs

    def test_w1_four_workers_give_the_same_rows_stats_summary_and_cursor_as_one(self):
        for cursor in (None, {"media_type": "movie", "after": 100}):
            with self.subTest(cursor=cursor):
                runs = self._both(cursor)
                (db1, tmdb1, out1, stats1), (db4, tmdb4, out4, stats4) = runs[1], runs[4]
                s1, s4 = _summary(out1), _summary(out4)
                self.assertIsNotNone(s1, out1)
                self.assertIsNotNone(s4, out4)
                self.assertEqual((s1["workers"], s4["workers"]), ("1", "4"))
                self.assertEqual({k: v for k, v in s1.items() if k != "workers"},
                                 {k: v for k, v in s4.items() if k != "workers"})
                self.assertEqual({k: v for k, v in stats1.items() if k != "workers"},
                                 {k: v for k, v in stats4.items() if k != "workers"})
                self.assertEqual(_rows(db1), _rows(db4))
                self.assertEqual(db1.state_writes, db4.state_writes)
                self.assertEqual(db1.state[mod.CURSOR_KEY], db4.state[mod.CURSOR_KEY])
                self.assertEqual(sorted(tmdb1.asked), sorted(tmdb4.asked))
                # Every line in the same order — the error lines and the progress lines included — but the workers.
                self.assertEqual(_without_workers(out1), _without_workers(out4))
                self.assertEqual(START_RE.findall(out4), ["4"])
                self.assertIn("[REGIONS] tv/50: ", out4)
                self.assertIn("[REGIONS] 2 title(s) — at movie:", out4)
        # Positive controls: at four the titles finished out of order, more than one thread asked TMDb, and the
        # writes went through the workers' own clients, not the main one.
        runs = self._both()
        db4, tmdb4 = runs[4][0], runs[4][1]
        self.assertNotEqual(tmdb4.done, sorted(tmdb4.done, key=TITLES.index))
        self.assertGreaterEqual(len(tmdb4.threads), 2)
        self.assertGreaterEqual(len(db4.writers), 1)
        self.assertEqual(db4.main_tables.count(RELEASE_DATES_TABLE), 1)     # its one use: the fail-fast check


# ── W2: one TmdbClient, one limiter ───────────────────────────────────────

class _CountingLimiter:
    def __init__(self, inner):
        self.inner, self.lock, self.threads = inner, threading.Lock(), []

    def acquire(self):
        with self.lock:
            self.threads.append(threading.get_ident())
        self.inner.acquire()


class _Response:
    def __init__(self, payload):
        self.status_code, self.headers, self._payload = 200, {}, payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


class _Api:
    """requests.get as TmdbClient._get sees it: every request recorded with its thread; the first waits (up to
    2 s) for a second one, which only another thread can ask while it waits."""

    def __init__(self):
        self.lock, self.calls, self.second = threading.Lock(), [], threading.Event()

    def get(self, url, params=None, timeout=None):
        with self.lock:
            self.calls.append((threading.get_ident(), url))
            first = len(self.calls) == 1
        if first:
            self.second.wait(timeout=2)
        else:
            self.second.set()
        return _Response(copy.deepcopy(MOVIE_US if "/movie/" in url else SHOW_US))


class OneLimiterTest(unittest.TestCase):

    def test_w2_every_request_of_every_thread_goes_through_the_one_clients_limiter(self):
        instances = []

        class _RecordingTmdb(TmdbClient):
            def __init__(self, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self._limiter = _CountingLimiter(self._limiter)
                instances.append(self)

        api, db = _Api(), _SafeDb(TITLES)
        with mock.patch("bot.tmdb.requests.get", api.get):
            out, code = _main(db, None, env={**BASE_ENV, "REGIONS_WORKERS": "4"}, tmdb_class=_RecordingTmdb)

        self.assertEqual(code, 0, out)
        self.assertEqual(len(instances), 1)                               # one TmdbClient for every thread
        self.assertEqual(len(api.calls), len(TITLES))
        limiter = instances[0]._limiter
        self.assertEqual(len(limiter.threads), len(api.calls))            # every request acquired the one limiter
        self.assertEqual(set(limiter.threads), {thread for thread, _ in api.calls})
        # Positive control: the requests came from more than one thread.
        self.assertGreaterEqual(len({thread for thread, _ in api.calls}), 2)


# ── W3: one client per thread, never per title ────────────────────────────

class FactoryTest(unittest.TestCase):

    def test_w3_the_factory_is_called_at_most_workers_times_never_per_title(self):
        titles = [("movie", i) for i in range(1, 41)] + [("tv", i) for i in range(1, 11)]
        db = _SafeDb(titles)
        with mock.patch.object(mod, "PAGE_SIZE", 20):                     # three pages of movies, one of shows
            out, stats = _run(db, _SafeTmdb(), workers=2)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual(summary["processed"], "50")
        self.assertGreaterEqual(len(db.writers), 1)
        self.assertLessEqual(len(db.writers), 2)                          # at most one per worker, across the pages
        for writer in db.writers:
            self.assertEqual(len(writer.threads), 1)                      # each used by one thread
        self.assertNotIn(threading.get_ident(), {t for w in db.writers for t in w.threads})
        self.assertEqual(db.main_tables.count(RELEASE_DATES_TABLE), 1)    # the main client wrote nothing
        # Through main: one SupabaseClient for the main thread, at most one more per worker.
        db = _SafeDb(titles)
        out, code = _main(db, _SafeTmdb(), env={**BASE_ENV, "REGIONS_WORKERS": "3"})
        self.assertEqual(code, 0, out)
        self.assertGreaterEqual(db.constructed, 2)
        self.assertLessEqual(db.constructed, 1 + 3)
        # Positive control: at one worker the factory is never called, and the main client does the writes.
        db = _SafeDb(titles)
        _run(db, _SafeTmdb(), workers=1)
        self.assertEqual(db.writers, [])
        self.assertEqual(db.main_tables.count(RELEASE_DATES_TABLE), 1 + 40)


# ── W4: the budget mid-page ───────────────────────────────────────────────

class BudgetTest(unittest.TestCase):

    MOVIES = [("movie", t) for t in range(100, 900, 100)]

    def test_w4_the_budget_spent_mid_page_holds_the_cursor_on_the_last_success_submitted(self):
        # Ten seconds a clock read, a minute of budget: the start, the page, then titles 100..400 are submitted
        # and the check before 500 finds the minute spent. 400 fails, so the cursor stays on 300.
        for workers in (4, 1):
            with self.subTest(workers=workers):
                db = _SafeDb(self.MOVIES)
                tmdb = _SafeTmdb(fail={("movie", 400): RuntimeError("down")})
                out, stats = _run(db, tmdb, workers=workers, clock=_StepClock(10), budget_min=1)
                summary = _summary(out)
                self.assertIsNotNone(summary, out)
                self.assertEqual(sorted(tmdb.asked), [("movie", t) for t in (100, 200, 300, 400)])
                self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 300})
                self.assertEqual((summary["processed"], summary["errors"], summary["budget_hit"], summary["cursor"],
                                  summary["titles_left"]), ("4", "1", "1", "movie:300", "5"))
                self.assertIn("[REGIONS] time budget of 1 min reached after 4 title(s)", out)
                self.assertIsNone(stats["failed"])
        # Through main: exit 0.
        out, code = _main(_SafeDb(self.MOVIES), _SafeTmdb(), clock=_StepClock(10),
                          env={**BASE_ENV, "REGIONS_WORKERS": "4", "REGIONS_TIME_BUDGET_MIN": "1"})
        self.assertEqual(code, 0, out)
        self.assertIsNotNone(_summary(out), out)
        self.assertEqual(_summary(out)["budget_hit"], "1")
        # Positive control: with the budget to spare, the walk takes the eight and ends without a budget hit.
        db, tmdb = _SafeDb(self.MOVIES), _SafeTmdb()
        out, _ = _run(db, tmdb, workers=4, clock=_StepClock(10), budget_min=170)
        self.assertEqual(sorted(tmdb.asked), self.MOVIES)
        self.assertEqual(_summary(out)["budget_hit"], "0")
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 800})


# ── W5: a 401 in a worker ─────────────────────────────────────────────────

class RefusedKeyTest(unittest.TestCase):

    def test_w5_a_401_in_a_worker_counts_the_titles_before_it_and_holds_the_cursor_before_it(self):
        # 200 is held back, so 300 (the 401) and 400 finish while the walk still waits for 200.
        db = _SafeDb(TITLES)
        tmdb = _SafeTmdb(fail={("movie", 300): SystemExit(1)}, delays={("movie", 200): 0.3})
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as caught:
            mod.run(db, tmdb, clock=_Clock(), sleep=lambda s: None, workers=4, make_db=db.factory)
        out = out.getvalue()
        self.assertEqual(caught.exception.code, 1)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((summary["processed"], summary["errors"], summary["cursor"], summary["titles_left"],
                          summary["workers"]), ("3", "0", "movie:200", "4", "4"))
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 200})
        self.assertIn("[REGIONS] ERROR: TMDb refused the key (401) — stopping with the cursor at movie:200.", out)
        self.assertNotIn(("tv", 50), tmdb.asked)                           # nothing past the chunk is asked
        # Positive control: a title past the 401 did finish in its worker — asked and written — and was still
        # neither counted (processed=3) nor passed by the cursor.
        self.assertIn(("movie", 400), tmdb.asked)
        self.assertIn("uuid-movie-400", db.written_for())
        # Through main, the run exits 1.
        out, code = _main(_SafeDb(TITLES), _SafeTmdb(fail={("movie", 300): SystemExit(1)}),
                          env={**BASE_ENV, "REGIONS_WORKERS": "4"})
        self.assertEqual(code, 1)
        self.assertIsNotNone(_summary(out), out)


# ── W6: the streak, in order ──────────────────────────────────────────────

class StreakTest(unittest.TestCase):

    def test_w6_ten_successes_then_sixty_failures_stop_red_with_the_cursor_on_the_tenth(self):
        db = _SafeDb([("movie", t) for t in range(1, 71)])
        tmdb = _SafeTmdb(fail={("movie", t): RuntimeError("down") for t in range(11, 71)})
        out, stats = _run(db, tmdb, workers=4)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual(stats["failed"], "errors in a row")
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 10})
        self.assertEqual((summary["processed"], summary["errors"], summary["cursor"]), ("60", "50", "movie:10"))
        self.assertIn("[REGIONS] ERROR: 50 titles failed in a row — TMDb or the database is down; stopping with "
                      "the cursor before them (movie:10).", out)
        asked = {t for _, t in tmdb.asked}
        chunk = 4 * mod.CHUNK_PER_WORKER
        last_chunk_end = -(-60 // chunk) * chunk                            # the chunk the 60th title fell in
        self.assertLessEqual(max(asked), last_chunk_end)                    # no chunk submitted after the stop
        # Positive control: every title the walk read was asked.
        self.assertTrue(set(range(1, 61)) <= asked)


# ── W7: the knob ──────────────────────────────────────────────────────────

class KnobTest(unittest.TestCase):

    def test_w7_regions_workers_outside_1_to_16_is_refused_and_main_passes_8_when_unset(self):
        self.assertEqual((mod.DEFAULT_REGIONS_WORKERS, mod.MAX_REGIONS_WORKERS), (8, 16))
        for raw in ("0", "17", "abc", ""):
            with self.subTest(raw=raw):
                db, tmdb = _SafeDb(TITLES), _SafeTmdb()
                out, code = _main(db, tmdb, env={**BASE_ENV, "REGIONS_WORKERS": raw})
                self.assertEqual(code, 1)
                self.assertIn(f"[REGIONS] ERROR: REGIONS_WORKERS must be between 1 and 16 (got {raw!r}).", out)
                self.assertEqual((tmdb.asked, db.requests, db.constructed), ([], [], 0))
        for env, expected in ((BASE_ENV, 8), ({**BASE_ENV, "REGIONS_WORKERS": "16"}, 16),
                              ({**BASE_ENV, "REGIONS_WORKERS": "1"}, 1)):
            with self.subTest(expected=expected):
                calls, db = [], _SafeDb(TITLES)

                def fake_run(db, tmdb, **kw):
                    make_db = kw.get("make_db")       # called here, while SupabaseClient is still the fake's
                    calls.append((kw.get("workers"), make_db() if callable(make_db) else None))
                    return {"failed": None}

                with mock.patch.object(mod, "run", fake_run):
                    out, code = _main(db, _SafeTmdb(), env=env)
                self.assertEqual(code, 0, out)
                self.assertEqual(len(calls), 1)
                self.assertEqual(calls[0][0], expected)
                # The factory makes a new SupabaseClient each call: one per worker thread.
                self.assertIsInstance(calls[0][1], _Writer)
                self.assertEqual(db.constructed, 2)


# ── W8: B1–B4 unchanged, at one worker ────────────────────────────────────

class SequentialControlTest(unittest.TestCase):

    def test_w8_control_b1_to_b4_and_the_guards_stay_green_at_workers_1(self):
        from tests import test_backfill_regions as b
        workers = inspect.signature(mod.run).parameters.get("workers")
        self.assertIsNotNone(workers)
        self.assertEqual(workers.default, 1)                               # run's default is the sequential walk
        self.assertEqual(b.FAKE_ENV.get("REGIONS_WORKERS"), "1")           # and B1–B4's main() runs pin it
        seen, real = [], mod.run

        def recording(*args, **kwargs):
            seen.append(kwargs.get("workers", 1))
            return real(*args, **kwargs)

        suite = unittest.TestLoader().loadTestsFromModule(b)
        with mock.patch.object(mod, "run", recording):
            result = unittest.TextTestRunner(stream=io.StringIO(), verbosity=0).run(suite)
        self.assertTrue(result.wasSuccessful(), result.failures + result.errors)
        self.assertEqual(result.testsRun, suite.countTestCases())
        self.assertGreaterEqual(result.testsRun, 17)                       # B5.11's seventeen, all of them
        self.assertEqual(set(seen), {1})
        # Positive control: the recording saw their runs (33 on 3/12: several tests run more than one walk).
        self.assertGreaterEqual(len(seen), 17)


if __name__ == "__main__":
    unittest.main()
