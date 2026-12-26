"""
Unit tests for the phases on their own schedule (RUN B5.18 · 2): sync_trakt.main
reads TRAKT_PHASES — "both" (the default), "lists" (Phase A alone, the new
hourly Trakt Lists workflow) or "related" (Phase B alone, the daily Trakt Sync)
— and refuses anything else before any client is built. With "lists",
TRAKT_LISTS_MIN_AGE_HOURS above 0 first asks how old the lists are:
SupabaseClient.latest_trakt_list_sync(), the newest trakt_synced_at among tv
rows that carry a list signal (tv because Phase A writes movies first, so a run
that died halfway is not fresh). Younger than the minimum: one line, exit 0, no
Trakt request. No row, or a read that fails: it says so and runs.

Fakes only: main runs whole, with TraktClient and SupabaseClient swapped for
recorders, and latest_trakt_list_sync runs over a stand-in for PostgREST that
applies the filters it is sent. No network, no database; the clock is injected.
Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import types
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from bot import sync_trakt
from bot.supabase_client import SupabaseClient

NOW = datetime(2026, 12, 26, 9, 11, tzinfo=timezone.utc)
FAKE_ENV = {"TRAKT_CLIENT_ID": "fake-trakt-client-id", "SUPABASE_URL": "https://project.supabase.invalid",
            "SUPABASE_KEY": "fake-supabase-key"}
LIST_METHODS = {"get_most_watched", "get_trending", "get_anticipated"}
SIGNALS = ("trakt_watchers_week", "trakt_trending_rank", "trakt_anticipated_score")


def _stamp(hours_ago: float) -> str:
    return (NOW - timedelta(hours=hours_ago)).isoformat()


class _Trakt:
    """TraktClient: records every method asked; the lists are empty."""

    def __init__(self):
        self.calls = []

    def get_most_watched(self, media_type, period, page, limit):
        self.calls.append("get_most_watched")
        return [], 1

    def get_trending(self, media_type, page, limit):
        self.calls.append("get_trending")
        return [], 1

    def get_anticipated(self, media_type, page, limit):
        self.calls.append("get_anticipated")
        return [], 1

    def rate_limit_summary(self):
        return "trakt_limit=unknown trakt_pauses=0 trakt_429=0"


class _Query:
    """PostgREST's builder for one read of media: records what it is sent and
    applies it to the rows — eq, an or_ of "<col>.not.is.null" terms, order
    and limit."""

    def __init__(self, rows, log):
        self.rows, self.log, self.sent = rows, log, []

    def select(self, columns):
        self.sent.append(("select", columns))
        return self

    def eq(self, column, value):
        self.sent.append(("eq", column, value))
        return self

    def or_(self, filters):
        self.sent.append(("or", tuple(sorted(filters.split(",")))))
        return self

    def order(self, column, desc=False, nullsfirst=False):
        self.sent.append(("order", column, desc))
        return self

    def limit(self, n):
        self.sent.append(("limit", n))
        return self

    def execute(self):
        self.log.append(self.sent)
        rows = list(self.rows)
        for op in self.sent:
            if op[0] == "eq":
                rows = [r for r in rows if r.get(op[1]) == op[2]]
            elif op[0] == "or":
                columns = [term[: -len(".not.is.null")] for term in op[1] if term.endswith(".not.is.null")]
                if len(columns) != len(op[1]):
                    raise AssertionError(f"this stand-in reads only <col>.not.is.null terms: {op[1]}")
                rows = [r for r in rows if any(r.get(c) is not None for c in columns)]
            elif op[0] == "order":
                rows.sort(key=lambda r: datetime.fromisoformat(r[op[1]]), reverse=op[2])
            elif op[0] == "limit":
                rows = rows[: op[1]]
        columns = next(op[1] for op in self.sent if op[0] == "select").replace(" ", "").split(",")
        return types.SimpleNamespace(data=[{c: r.get(c) for c in columns} for r in rows])


class _Db(SupabaseClient):
    """main's db: every Phase A and Phase B door recorded by name; the age is
    the real latest_trakt_list_sync over _Query, unless a test sets one."""

    def __init__(self, media_rows=()):
        self.media_rows, self.calls, self.reads = list(media_rows), [], []
        self.client = types.SimpleNamespace(table=self._table)   # no create_client: nothing real is built

    def _table(self, name):
        assert name == "media", name
        return _Query(self.media_rows, self.reads)

    def get_catalog_tmdb_index(self, tmdb_ids):
        self.calls.append("get_catalog_tmdb_index")
        return {}

    def decay_trakt_heat(self, run_start_iso):
        self.calls.append("decay_trakt_heat")
        return 0, 1

    def get_titles_for_related_drain(self, limit, before_iso):
        self.calls.append("get_titles_for_related_drain")
        return []


def _db(media_rows=(), latest=None, raises=None):
    """A _Db; with *latest* or *raises*, latest_trakt_list_sync answers that
    (or raises it) and records each call in db.calls."""
    db = _Db(media_rows)
    if latest is not None or raises is not None:
        def answer():
            db.calls.append("latest_trakt_list_sync")
            if raises is not None:
                raise raises
            return latest
        db.latest_trakt_list_sync = answer
    return db


def _main(env: dict, db: _Db):
    """sync_trakt.main with the fakes; TRAKT_PHASES and
    TRAKT_LISTS_MIN_AGE_HOURS are unset unless *env* gives them.
    Returns (exit code or None, what was built, the trakt fake, the output)."""
    built, trakt, out, code = [], _Trakt(), io.StringIO(), None

    def make_trakt(**kw):
        built.append("TraktClient")
        return trakt

    def make_db(**kw):
        built.append("SupabaseClient")
        return db

    with mock.patch.dict(os.environ, {**FAKE_ENV, **env}), \
            mock.patch.object(sync_trakt, "TraktClient", make_trakt), \
            mock.patch.object(sync_trakt, "SupabaseClient", make_db), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        for key in ("TRAKT_PHASES", "TRAKT_LISTS_MIN_AGE_HOURS"):
            if key not in env:
                os.environ.pop(key, None)   # restored by patch.dict
        try:
            sync_trakt.main(clock=lambda: NOW)
        except SystemExit as exc:
            code = exc.code
    return code, built, trakt, out.getvalue()


def _summary(out: str) -> str:
    return next((l for l in out.splitlines() if "SUMMARY" in l), "")


class TraktPhasesTest(unittest.TestCase):

    def test_lists_never_touches_the_queue_and_related_never_asks_a_list(self):
        db = _db()
        code, _, trakt, out = _main({"TRAKT_PHASES": "lists"}, db)
        self.assertIsNone(code)
        self.assertTrue(LIST_METHODS <= set(trakt.calls))
        self.assertNotIn("get_titles_for_related_drain", db.calls)
        self.assertIn("decay_trakt_heat", db.calls)
        self.assertIn("related_scanned=0 ", _summary(out))
        self.assertIn(" phases=lists remembered=0 unmatched_anticipated_sample=[]", _summary(out))

        db = _db()
        code, _, trakt, out = _main({"TRAKT_PHASES": "related"}, db)
        self.assertIsNone(code)
        self.assertEqual(trakt.calls, [])
        self.assertIn("get_titles_for_related_drain", db.calls)
        self.assertNotIn("decay_trakt_heat", db.calls)
        self.assertIn("SUMMARY updated=0 ", _summary(out))
        self.assertIn(" phases=related remembered=0 ", _summary(out))

        # Control: unset, both phases run, as before this order.
        db = _db()
        code, _, trakt, out = _main({}, db)
        self.assertIsNone(code)
        self.assertTrue(LIST_METHODS <= set(trakt.calls))
        self.assertEqual([c for c in db.calls if c in ("decay_trakt_heat", "get_titles_for_related_drain")],
                         ["decay_trakt_heat", "get_titles_for_related_drain"])
        self.assertIn(" phases=both remembered=0 ", _summary(out))

    def test_an_unknown_value_exits_1_with_nothing_built(self):
        code, built, _, out = _main({"TRAKT_PHASES": "list"}, _db())

        self.assertEqual(code, 1)
        self.assertEqual(built, [])
        errors = [l for l in out.splitlines() if "ERROR" in l]
        self.assertEqual(len(errors), 1)
        self.assertIn("TRAKT_PHASES", errors[0])
        self.assertIn("'list'", errors[0])
        # Control: a value it knows builds both clients.
        code, built, _, _ = _main({"TRAKT_PHASES": "lists"}, _db())
        self.assertIsNone(code)
        self.assertEqual(sorted(built), ["SupabaseClient", "TraktClient"])

    def test_lists_younger_than_the_minimum_make_no_trakt_request(self):
        db = _db(latest=NOW - timedelta(hours=4, minutes=59))
        code, built, trakt, out = _main({"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "5"}, db)

        self.assertIn(code, (None, 0))
        self.assertEqual(trakt.calls, [])
        self.assertNotIn("TraktClient", built)
        self.assertEqual(db.calls, ["latest_trakt_list_sync"])
        self.assertEqual(len([l for l in out.splitlines() if "4 h 59 min" in l]), 1)

        # 5 h old: the run goes on.
        db = _db(latest=NOW - timedelta(hours=5))
        code, _, trakt, _ = _main({"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "5"}, db)
        self.assertIsNone(code)
        self.assertTrue(LIST_METHODS <= set(trakt.calls))
        self.assertIn("decay_trakt_heat", db.calls)

        # Controls: the minimum counts only with "lists", and only above 0.
        for env in ({"TRAKT_PHASES": "both", "TRAKT_LISTS_MIN_AGE_HOURS": "5"},
                    {"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "0"}):
            with self.subTest(env=env):
                db = _db(latest=NOW - timedelta(minutes=10))
                code, _, trakt, _ = _main(env, db)
                self.assertIsNone(code)
                self.assertTrue(LIST_METHODS <= set(trakt.calls))
                self.assertNotIn("latest_trakt_list_sync", db.calls)

    def test_the_age_is_the_newest_tv_row_with_a_list_signal(self):
        rows = [
            {"media_type": "movie", "trakt_synced_at": _stamp(1), "trakt_watchers_week": 900},   # newer, a movie
            {"media_type": "tv", "trakt_synced_at": _stamp(0.5)},                                 # no signal left
            {"media_type": "tv", "trakt_synced_at": _stamp(6), "trakt_trending_rank": 3},
            {"media_type": "tv", "trakt_synced_at": _stamp(9), "trakt_anticipated_score": 40},
        ]
        db = _db(rows)

        self.assertEqual(db.latest_trakt_list_sync(), NOW - timedelta(hours=6))
        sent = db.reads[0]
        self.assertIn(("eq", "media_type", "tv"), sent)
        self.assertIn(("or", tuple(sorted(f"{c}.not.is.null" for c in SIGNALS))), sent)
        self.assertIn(("order", "trakt_synced_at", True), sent)
        self.assertIn(("limit", 1), sent)
        # Through main: 6 h old against 5, so the run goes on.
        db = _db(rows)
        code, _, trakt, _ = _main({"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "5"}, db)
        self.assertIsNone(code)
        self.assertTrue(LIST_METHODS <= set(trakt.calls))
        # Control: had the movie row counted, the same run would have stopped.
        db = _db([{**rows[0], "media_type": "tv"}] + rows[1:])
        _, _, trakt, _ = _main({"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "5"}, db)
        self.assertEqual(trakt.calls, [])

    def test_no_row_or_a_failed_age_read_says_so_and_runs(self):
        for case, db, words in (("a failed read", _db(raises=RuntimeError("fake-boom")), "fake-boom"),
                                ("no row", _db([{"media_type": "movie", "trakt_synced_at": _stamp(1),
                                                 "trakt_watchers_week": 900}]), "no tv row")):
            with self.subTest(case=case):
                code, _, trakt, out = _main({"TRAKT_PHASES": "lists", "TRAKT_LISTS_MIN_AGE_HOURS": "5"}, db)
                self.assertIsNone(code)
                self.assertEqual(len([l for l in out.splitlines() if words in l]), 1, out)
                self.assertTrue(LIST_METHODS <= set(trakt.calls))
                self.assertIn("decay_trakt_heat", db.calls)


if __name__ == "__main__":
    unittest.main()
