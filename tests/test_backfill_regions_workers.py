"""
The regional backfill walks with workers (RUN B5.11.1 · 0b): REGIONS_WORKERS
threads (default 8, 1..16) under ONE TmdbClient and its one limiter, one
SupabaseClient per thread for the writes (a factory main() hands run), and
the results read in tmdb_id order, so the stats, the error lines, the streak,
the progress line and the cursor mean what they meant in the sequential walk.
At most `workers` titles are in flight (B5.11.1 · 0b.1: a sliding window,
the next title submitted as the oldest is read), the budget checked before
each one, so a spent budget stops the walk within one title per worker; a
stop while reading (the streak, a 401, a missing table) ends the reading
there, a title in flight beyond it finishes before the SUMMARY and is
neither counted nor passed by the cursor, and nothing past the window is
asked. workers=1 is the sequential walk, step for step.

The fakes are B1–B4's (tests/test_backfill_regions.py), subclassed with one
lock around every request, clock advance and append, since several threads
now share them; B1–B4's own fakes are unchanged. Where a control needs titles
to finish or be taken up in a given order, a gate in the fake makes that
order (0b.2, 0b.3), so no assertion on the walk rests on a timing margin.
Run from the repo root:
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
from bot.supabase_client import CERTIFICATIONS_TABLE, REGIONS_MIGRATION, RELEASE_DATES_TABLE, SupabaseClient
from bot.tmdb import TmdbClient
from tests.test_backfill_regions import (MOVIE_US, NOTHING_FOR_THE_EIGHT, SHOW_US, SUMMARY_KEYS, TITLES, _ApiError,
                                         _Clock, _Db, _http, _Query, _Tmdb)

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
    tables; `constructor` stands in for SupabaseClient in main() (the first call is this client). Every client
    of one _SafeDb builds its requests with `query_class`."""

    query_class = _SafeQuery

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock = threading.RLock()
        self.writers, self.main_tables, self.constructed = [], [], 0

    def table(self, name):
        with self.lock:
            self.main_tables.append(name)
        return self.query_class(self, name)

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
        return self.db.query_class(self.db, name)


GATE_TIMEOUT = 10      # seconds a gated title waits for its other titles before it goes on anyway


def _others(gate):
    """A gate's other titles: one title, or a list of them (0b.3)."""
    return gate if isinstance(gate, list) else [gate]


class _SafeTmdb(_Tmdb):
    """B1–B4's _Tmdb behind one lock; `delays` holds a title back (real seconds, before the lock), and `done`
    records the order titles finished in, `started` the order they were taken up, `threads` the threads that
    asked. A gate (0b.2) holds a title until another one — or each of a list (0b.3) — has finished (`after`) or
    has been taken up (`after_start`; a title taken up is running and can no longer be cancelled): an order an
    assertion needs, made by the fake instead of hoped for from the scheduler. A gate gives up after GATE_TIMEOUT
    seconds, so a walk that never takes the other title up fails its assertions instead of hanging."""

    def __init__(self, *args, delays=None, after=None, after_start=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.lock, self.delays, self.done, self.threads = threading.Lock(), dict(delays or {}), [], set()
        self.after, self.after_start, self.started = dict(after or {}), dict(after_start or {}), []
        self.changed = threading.Condition(self.lock)

    def get_regional_payload(self, tmdb_id, media_type):
        title = (media_type, tmdb_id)
        with self.changed:
            self.started.append(title)
            self.changed.notify_all()
            if title in self.after_start:
                self.changed.wait_for(lambda: all(o in self.started for o in _others(self.after_start[title])),
                                      timeout=GATE_TIMEOUT)
            if title in self.after:
                self.changed.wait_for(lambda: all(o in self.done for o in _others(self.after[title])),
                                      timeout=GATE_TIMEOUT)
        real_time.sleep(self.delays.get(title, 0))
        with self.lock:
            self.threads.add(threading.get_ident())
            try:
                return super().get_regional_payload(tmdb_id, media_type)
            finally:
                self.done.append(title)
                self.changed.notify_all()


class _StepClock(_Clock):
    """A clock that moves *step* seconds at every read: only the main thread reads it."""

    def __init__(self, step):
        super().__init__()
        self.step = step

    def __call__(self):
        now = self.now
        self.advance(self.step)
        return now


class _DoneClock(_Clock):
    """Wall time as the walk meets it: the budget is untouched until the first title finishes, and spent from
    then on (*spent_after* seconds). Only the main thread reads it."""

    def __init__(self, tmdb, spent_after):
        super().__init__()
        self.tmdb, self.start, self.spent_after = tmdb, self.now, spent_after

    def __call__(self):
        return self.start + timedelta(seconds=self.spent_after if self.tmdb.done else 0)


class _GoneQuery(_SafeQuery):
    """public.media_certifications is gone when `gone_for`'s rows are written: a table that disappears mid-walk."""

    def execute(self):
        upsert = self.first("upsert")
        if self.table == CERTIFICATIONS_TABLE and upsert is not None \
                and any(row["media_id"] == self.db.gone_for for row in upsert[1][0]):
            raise _ApiError("PGRST205", "Could not find the table 'public.media_certifications' in the schema cache")
        return super().execute()


class _GoneDb(_SafeDb):
    query_class = _GoneQuery
    gone_for = "uuid-movie-300"


class _Events:
    """One ordered record shared by the fake database's writes and the run's output."""

    def __init__(self):
        self.lock, self.items = threading.Lock(), []

    def add(self, item):
        with self.lock:
            self.items.append(item)


class _EventQuery(_SafeQuery):
    def execute(self):
        result = super().execute()
        upsert = self.first("upsert")
        if upsert is not None:
            self.db.events.add(("write", upsert[1][0][0]["media_id"]))
        return result


class _EventDb(_SafeDb):
    query_class = _EventQuery

    def __init__(self, *args, events, **kwargs):
        super().__init__(*args, **kwargs)
        self.events = events


class _EventOut(io.StringIO):
    """The run's stdout, with the SUMMARY's moment recorded among the writes."""

    def __init__(self, events):
        super().__init__()
        self.events = events

    def write(self, text):
        if text.startswith("[REGIONS] SUMMARY"):
            self.events.add(("summary",))
        return super().write(text)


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
        """B1/B4's catalogue — a title with nothing for the eight, a 404, a 500 — at one worker and at four. At
        four the first title waits until the second has finished (a gate, not a delay: 0b.2), so it finishes after
        a title behind it whatever the scheduler does."""
        runs = {}
        for workers in (1, 4):
            db = _SafeDb(TITLES, cursor=cursor)
            tmdb = _SafeTmdb(payloads={("movie", 200): NOTHING_FOR_THE_EIGHT},
                             fail={("movie", 300): _http(404), ("tv", 50): _http(500)},
                             delays={("movie", 300): 0.1},
                             after={("movie", 100): ("movie", 200)} if workers > 1 else None)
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
    """requests.get as TmdbClient._get sees it: every request recorded with its thread; the first waits (a gate,
    up to GATE_TIMEOUT seconds: 0b.2) for a second one, which only another thread can ask while it waits."""

    def __init__(self):
        self.lock, self.calls, self.second = threading.Lock(), [], threading.Event()

    def get(self, url, params=None, timeout=None):
        with self.lock:
            self.calls.append((threading.get_ident(), url))
            first = len(self.calls) == 1
        if first:
            self.second.wait(timeout=GATE_TIMEOUT)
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

    def test_w4b_a_budget_spent_while_titles_run_stops_within_one_title_per_worker(self):
        # B5.11.1 · 0b.1. In wall time the budget runs out WHILE titles run, not between two submissions: here it
        # is spent the moment the first title finishes. Each title takes 0.2 s.
        sixteen = [("movie", t) for t in range(1, 17)]
        slow = {title: 0.2 for title in sixteen}
        for workers, most in ((4, 4), (1, 1)):
            with self.subTest(workers=workers):
                db, tmdb = _SafeDb(sixteen), _SafeTmdb(delays=slow)
                out, stats = _run(db, tmdb, workers=workers, clock=_DoneClock(tmdb, 60), budget_min=1)
                summary = _summary(out)
                self.assertIsNotNone(summary, out)
                asked = sorted(t for _, t in tmdb.asked)
                self.assertGreaterEqual(len(asked), 1)
                self.assertLessEqual(len(asked), most)                     # one title per worker past the budget
                self.assertEqual(asked, list(range(1, len(asked) + 1)))     # in tmdb_id order, nothing skipped
                self.assertEqual((summary["processed"], summary["budget_hit"], summary["cursor"]),
                                 (str(len(asked)), "1", f"movie:{len(asked)}"))
                self.assertIsNone(stats["failed"])
        # Positive control: a budget that never runs out takes all sixteen.
        db, tmdb = _SafeDb(sixteen), _SafeTmdb()
        out, _ = _run(db, tmdb, workers=4, clock=_DoneClock(tmdb, 0), budget_min=1)
        self.assertEqual(len(tmdb.asked), 16)
        self.assertEqual(_summary(out)["budget_hit"], "0")


# ── W9: a missing table, met in a worker ─────────────────────────────────

class MissingTableTest(unittest.TestCase):

    def test_w9_a_table_gone_mid_walk_stops_the_run_red_with_the_cursor_before_it(self):
        for workers in (4, 1):
            with self.subTest(workers=workers):
                db, tmdb = _GoneDb(TITLES), _SafeTmdb()
                out, stats = _run(db, tmdb, workers=workers)
                summary = _summary(out)
                self.assertIsNotNone(summary, out)
                self.assertEqual(stats["failed"], "the regional write of movie/300")
                self.assertIn(f"[REGIONS] ERROR: the regional write of movie/300: the server has no "
                              f"public.media_release_dates or public.media_certifications — apply "
                              f"{REGIONS_MIGRATION}.", out)
                self.assertEqual((summary["processed"], summary["cursor"], summary["titles_left"]),
                                 ("3", "movie:200", "4"))
                self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "movie", "after": 200})
                self.assertNotIn(("tv", 50), tmdb.asked)                   # the shows are never reached
        out, code = _main(_GoneDb(TITLES), _SafeTmdb(), env={**BASE_ENV, "REGIONS_WORKERS": "4"})
        self.assertEqual(code, 1)
        # Positive control: with the table there, the same walk ends green on the last show.
        db = _SafeDb(TITLES)
        out, stats = _run(db, _SafeTmdb(), workers=4)
        self.assertIsNone(stats["failed"])
        self.assertEqual(db.state.get(mod.CURSOR_KEY), {"media_type": "tv", "after": 60})


# ── W10, W11: what a stop leaves behind ───────────────────────────────────

class StopPathTest(unittest.TestCase):

    def test_w10_a_stop_asks_nothing_past_the_window(self):
        # Sixteen titles, 0.2 s each, a 401 on the second, which waits until the third and the fourth are taken up
        # (0b.2, 0b.3): the walk asks the window around it, in order, and no further. Without the fourth in the
        # gate, a fourth still pending at the stop is cancelled — never asked, as the walk promises — while a
        # fifth, submitted once the first is read, may already run: [1, 2, 3, 5].
        sixteen = [("movie", t) for t in range(1, 17)]
        db = _SafeDb(sixteen)
        tmdb = _SafeTmdb(fail={("movie", 2): SystemExit(1)}, delays={title: 0.2 for title in sixteen},
                         after_start={("movie", 2): [("movie", 3), ("movie", 4)]})
        out = io.StringIO()
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            mod.run(db, tmdb, clock=_Clock(), sleep=lambda s: None, workers=4, make_db=db.factory)
        asked = sorted(t for _, t in tmdb.asked)
        self.assertLessEqual(max(asked), 2 + 4 - 1)                         # the 401's title and the window behind it
        self.assertEqual(asked, list(range(1, max(asked) + 1)))
        summary = _summary(out.getvalue())
        self.assertIsNotNone(summary, out.getvalue())
        self.assertEqual((summary["processed"], summary["cursor"]), ("2", "movie:1"))
        # Positive control: the window was full — titles behind the 401 were asked.
        self.assertGreater(max(asked), 2)

    def test_w11_the_summary_comes_after_the_titles_in_flight_land(self):
        # The first title's 401 waits until the second is taken up (0b.2), and is read while the second still runs
        # (0.3 s): the run waits for it.
        events = _Events()
        db = _EventDb(TITLES, events=events)
        tmdb = _SafeTmdb(fail={("movie", 100): SystemExit(1)}, delays={("movie", 200): 0.3},
                         after_start={("movie", 100): ("movie", 200)})
        out = _EventOut(events)
        with contextlib.redirect_stdout(out), self.assertRaises(SystemExit):
            mod.run(db, tmdb, clock=_Clock(), sleep=lambda s: None, workers=4, make_db=db.factory)
        items = list(events.items)
        self.assertIn(("summary",), items)
        self.assertIn(("write", "uuid-movie-200"), items)                  # it landed: it was in flight
        self.assertLess(items.index(("write", "uuid-movie-200")), items.index(("summary",)))
        summary = _summary(out.getvalue())
        self.assertIsNotNone(summary, out.getvalue())
        self.assertEqual((summary["processed"], summary["cursor"]), ("1", "movie:0"))   # and it was not counted


# ── W5: a 401 in a worker ─────────────────────────────────────────────────

class RefusedKeyTest(unittest.TestCase):

    def test_w5_a_401_in_a_worker_counts_the_titles_before_it_and_holds_the_cursor_before_it(self):
        # 200 waits until 400 has finished (a gate: 0b.2), so 400 is done while the walk still waits for 200, before
        # it reads 300's 401.
        db = _SafeDb(TITLES)
        tmdb = _SafeTmdb(fail={("movie", 300): SystemExit(1)}, after={("movie", 200): ("movie", 400)})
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
        self.assertNotIn(("tv", 50), tmdb.asked)                           # the shows' page is never read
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
        self.assertLessEqual(max(asked), 60 + 4 - 1)                        # the window: the 60th and three behind it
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
