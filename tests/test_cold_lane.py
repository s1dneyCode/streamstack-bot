"""
Unit tests for the cold lane's order (RUN B5.14 - 0c).

The cold lane of SupabaseClient.get_titles_to_reverify (old films, older than a
year, not streamable, not in theatres, not gone from TMDb, never checked or
checked more than 90 days ago) took its slice in ONE read by popularity_score,
descending, nulls last. compute_popularity_score puts an old film with a handful
of votes near the top of that order, so the lane kept serving those while the
films the catalogue shows (an old film that is not streamable is in it mostly by
its votes) waited; on 15/12 Claude measured 12,837 of them overdue. Now two
reads that together return at most the slice:

  first   the lane's predicate plus the door's own number of votes
          (vote_count >= DOOR_MIN_VOTE_COUNT, 50), oldest check first with the
          never-checked at the front, then by id;
  second  only for the places the first left free: the lane's predicate in
          today's order (popularity_score descending, nulls last, then id),
          no title twice.

  C1 the voted ones come first, the never-checked at the front, then the oldest
     check; a first read that fills the slice is the only cold read;
  C2 fewer voted rows than the slice: the rest fills in today's order, no title
     twice, never more than the slice;
  C3 both reads carry the lane's whole predicate;
  C4 a slice of 0 reads nothing;
  C5 control: the hot lane's requests are the ones it made.

The number is supabase_client.COLD_LANE_MIN_VOTE_COUNT, pinned equal to
filters.DOOR_MIN_VOTE_COUNT here: filters imports supabase_client, so
supabase_client cannot import filters.

The database is a small PostgREST stand-in over rows in memory: it records every
chain and applies eq, gt, gte, lt, lte, is_, or_, order (with nullsfirst) and
limit as the server does. No network, no database; `today` is passed in, never
read from the clock. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import functools
import io
import os
import types
import unittest
from datetime import date
from unittest import mock

from bot import filters, supabase_client
from bot.supabase_client import SupabaseClient

TODAY = date(2026, 12, 15)
ONE_YEAR_AGO, NINETY_DAYS_AGO = "2025-12-15", "2026-09-16"
SEVEN, THREE, THIRTY, SIXTY = "2026-12-08", "2026-12-12", "2026-11-15", "2026-10-16"
COLS = "id, tmdb_id, title, media_type, release_date, is_in_theatres, status, streaming_last_checked, popularity_score"
LANE_OR = f"streaming_last_checked.is.null,streaming_last_checked.lt.{NINETY_DAYS_AGO}"


def _ns(**kw):
    return types.SimpleNamespace(**kw)


def _matches(row, op, column, value):
    have = row.get(column)
    if op == "is":
        return have is None if value == "null" else have is value
    if have is None:
        return False
    return {"eq": have == value, "gt": have > value, "gte": have >= value,
            "lt": have < value, "lte": have <= value}[op]


class _Query:
    """One chain: recorded as (name, args, kwargs) and applied to the rows on execute."""

    def __init__(self, db, table):
        self.db, self.table, self.ops = db, table, []

    def _op(self, name, *args, **kwargs):
        self.ops.append((name, args, kwargs))
        return self

    def select(self, *a, **kw): return self._op("select", *a, **kw)
    def eq(self, *a, **kw): return self._op("eq", *a, **kw)
    def gt(self, *a, **kw): return self._op("gt", *a, **kw)
    def gte(self, *a, **kw): return self._op("gte", *a, **kw)
    def lt(self, *a, **kw): return self._op("lt", *a, **kw)
    def lte(self, *a, **kw): return self._op("lte", *a, **kw)
    def is_(self, *a, **kw): return self._op("is_", *a, **kw)
    def or_(self, *a, **kw): return self._op("or_", *a, **kw)
    def order(self, *a, **kw): return self._op("order", *a, **kw)
    def limit(self, *a, **kw): return self._op("limit", *a, **kw)

    def execute(self):
        self.db.requests.append(self.ops)
        rows = [r for r in self.db.rows if self._keeps(r)]
        orders = [(a[0], kw.get("desc", False), kw.get("nullsfirst")) for n, a, kw in self.ops if n == "order"]
        rows.sort(key=functools.cmp_to_key(lambda x, y: self._compare(x, y, orders)))
        for name, args, _ in self.ops:
            if name == "limit":
                rows = rows[:args[0]]
        cols = next(a[0] for n, a, _ in self.ops if n == "select").split(", ")
        return _ns(data=[{c: r.get(c) for c in cols} for r in rows])

    def _keeps(self, row):
        for name, args, _ in self.ops:
            if name in ("eq", "gt", "gte", "lt", "lte"):
                if not _matches(row, name, args[0], args[1]):
                    return False
            elif name == "is_":
                if not _matches(row, "is", args[0], args[1]):
                    return False
            elif name == "or_":
                terms = [t.split(".", 2) for t in args[0].split(",")]
                if not any(_matches(row, op, column, value) for column, op, value in terms):
                    return False
        return True

    @staticmethod
    def _compare(x, y, orders):
        for column, desc, nullsfirst in orders:
            if nullsfirst is None:
                nullsfirst = desc                       # PostgreSQL's default: nulls are the largest
            a, b = x.get(column), y.get(column)
            if a == b:
                continue
            if a is None:
                return -1 if nullsfirst else 1
            if b is None:
                return 1 if nullsfirst else -1
            result = -1 if a < b else 1
            return -result if desc else result
        return 0


class _Client:
    def __init__(self, rows):
        self.rows, self.requests = list(rows), []

    def table(self, name):
        return _Query(self, name)


def _film(row_id, votes, checked, score, **kw):
    """An old film in the cold lane's pool, overdue unless *checked* says otherwise."""
    row = {"id": row_id, "tmdb_id": 1000 + row_id, "title": f"Film {row_id}", "media_type": "movie",
           "release_date": "2010-05-01", "is_in_theatres": False, "is_streamable_now": False, "status": "Released",
           "streaming_last_checked": checked, "popularity_score": score, "vote_count": votes,
           "tmdb_missing_at": None}
    row.update(kw)
    return row


# The door's votes or more: V1 and V4 never checked, V2 checked longest ago, V3 at the bar itself.
V1 = _film(1, 500, None, 10.0)
V2 = _film(2, 80, "2026-01-01T00:00:00+00:00", 20.0)
V3 = _film(3, 50, "2026-06-01T00:00:00+00:00", 5.0)
V4 = _film(4, 1000, None, 95.0)                 # high in today's order too: the second read meets it again
# Under the door's votes, in today's order U1, U2, U4, then U3 (no score: last).
U1 = _film(11, 49, None, 90.0)
U2 = _film(12, 3, "2025-01-01T00:00:00+00:00", 80.0)
U3 = _film(13, None, None, None)
U4 = _film(14, 10, None, 70.0)
# Voted, but checked within 90 days: in neither read.
FRESH_VOTED = _film(5, 900, "2026-11-01T00:00:00+00:00", 99.0)
POOL = [U4, V3, U1, FRESH_VOTED, V2, U3, V4, U2, V1]

# Each breaks one part of the lane's predicate, and would come first in both reads if that part were
# missing: never checked, the most votes and the highest score.
OUTSIDE = {
    "a show":                 _film(21, 9999, None, 999.0, media_type="tv"),
    "released within a year": _film(22, 9999, None, 999.0, release_date="2026-06-01"),
    "streamable":             _film(23, 9999, None, 999.0, is_streamable_now=True),
    "in theatres":            _film(24, 9999, None, 999.0, is_in_theatres=True),
    "gone from TMDb":         _film(25, 9999, None, 999.0, tmdb_missing_at="2026-12-01T00:00:00+00:00"),
    "checked within 90 days": _film(26, 9999, "2026-11-20T00:00:00+00:00", 999.0),
}


def _lane(rows, cold_slice, limit=None):
    """(ids get_titles_to_reverify returns, every request it made). With limit equal to the slice the hot
    lane's budget is 0, so every row returned is the cold lane's."""
    client = _Client(rows)
    db = SupabaseClient.__new__(SupabaseClient)
    db.client = client
    with mock.patch.dict(os.environ, {"REVERIFY_COLD_SLICE": str(cold_slice)}), \
            contextlib.redirect_stdout(io.StringIO()):
        result = db.get_titles_to_reverify(TODAY, limit=cold_slice if limit is None else limit)
    return [r["id"] for r in result], client.requests


def _cold_requests(requests):
    """The requests after the hot lane's eight and, since B5.16, the marked read that heads them when the hot
    budget is above 0 (tests/test_marked_lane.py pins it)."""
    marked = 1 if requests and any(n == "gte" and a[0] == "providers_empty_since" for n, a, _ in requests[0]) else 0
    return requests[8 + marked:]


def _filters(chain):
    return {(name, args) for name, args, _ in chain if name in ("eq", "gt", "gte", "lt", "lte", "is_", "or_")}


def _orders(chain):
    return [(args[0], kw) for name, args, kw in chain if name == "order"]


LANE_PREDICATE = {("eq", ("media_type", "movie")), ("lt", ("release_date", ONE_YEAR_AGO)),
                  ("eq", ("is_streamable_now", False)), ("eq", ("is_in_theatres", False)),
                  ("or_", (LANE_OR,)), ("is_", ("tmdb_missing_at", "null"))}


class ColdLaneOrderTest(unittest.TestCase):

    def test_the_lanes_number_is_the_doors(self):
        self.assertEqual(getattr(supabase_client, "COLD_LANE_MIN_VOTE_COUNT", None), filters.DOOR_MIN_VOTE_COUNT)
        self.assertEqual(filters.DOOR_MIN_VOTE_COUNT, 50)

    def test_c1_the_voted_come_first_never_checked_at_the_front_then_the_oldest_check(self):
        ids, requests = _lane(POOL, cold_slice=6)
        self.assertEqual(ids, [1, 4, 2, 3, 11, 12])
        # Today's order alone would have served [4, 11, 12, 14, 2, 1]: the voted are not where it puts them.
        self.assertNotEqual(ids[:4], [4, 11, 12, 14])

    def test_c1_a_first_read_that_fills_the_slice_is_the_only_cold_read(self):
        ids, requests = _lane(POOL, cold_slice=3)
        self.assertEqual(ids, [1, 4, 2])
        self.assertEqual(len(_cold_requests(requests)), 1)
        # Positive control: one place more than the voted fill, and the second read is made.
        ids, requests = _lane(POOL, cold_slice=5)
        self.assertEqual(ids, [1, 4, 2, 3, 11])
        self.assertEqual(len(_cold_requests(requests)), 2)

    def test_c2_the_rest_fills_in_todays_order_with_no_title_twice_and_never_more_than_the_slice(self):
        ids, requests = _lane(POOL, cold_slice=6)
        self.assertEqual(ids[4:], [11, 12])               # U1 and U2: today's order, V4 (95.0) skipped as taken
        self.assertEqual(len(ids), len(set(ids)))
        self.assertLessEqual(len(ids), 6)
        # A slice larger than the pool: every overdue film once, the voted first, then today's order to the end.
        ids, requests = _lane(POOL, cold_slice=50)
        self.assertEqual(ids, [1, 4, 2, 3, 11, 12, 14, 13])
        self.assertNotIn(FRESH_VOTED["id"], ids)
        # No voted film at all: the lane is today's read.
        ids, requests = _lane([U4, U1, U3, U2], cold_slice=3)
        self.assertEqual(ids, [11, 12, 14])

    def test_c3_both_reads_carry_the_lanes_whole_predicate(self):
        ids, requests = _lane(POOL + list(OUTSIDE.values()), cold_slice=50)
        for name, row in OUTSIDE.items():
            self.assertNotIn(row["id"], ids, name)
        # Positive control: the pool is served, both reads made.
        self.assertEqual(ids, [1, 4, 2, 3, 11, 12, 14, 13])
        first, second = _cold_requests(requests)
        for chain in (first, second):
            self.assertTrue(LANE_PREDICATE <= _filters(chain), _filters(chain))
        # The first adds the door's votes and orders by the check; the second orders as the lane did.
        self.assertEqual(_filters(first) - LANE_PREDICATE, {("gte", ("vote_count", 50))})
        self.assertEqual(_filters(second) - LANE_PREDICATE, set())
        self.assertEqual(_orders(first), [("streaming_last_checked", {"desc": False, "nullsfirst": True}),
                                          ("id", {})])
        self.assertEqual(_orders(second), [("popularity_score", {"desc": True, "nullsfirst": False}), ("id", {})])

    def test_c4_a_slice_of_0_reads_nothing(self):
        ids, requests = _lane(POOL, cold_slice=0, limit=10)
        self.assertEqual(_cold_requests(requests), [])
        self.assertEqual(len(requests), 9)                # B5.16's marked read and the hot lane's eight, nothing else
        # Positive control: a slice of 1 reads the cold lane.
        ids, requests = _lane(POOL, cold_slice=1, limit=11)
        self.assertEqual(len(_cold_requests(requests)), 1)

    def test_c5_control_the_hot_lanes_requests_are_the_ones_it_made(self):
        ids, requests = _lane(POOL, cold_slice=0, limit=40)

        def chain(*filters_):
            return ([("select", (COLS,), {})] + [(n, a, {}) for n, a in filters_]
                    + [("is_", ("tmdb_missing_at", "null"), {}),
                       ("order", ("streaming_last_checked",), {"desc": False, "nullsfirst": True}),
                       ("limit", (40,), {})])

        def stale(day):
            return ("or_", (f"streaming_last_checked.is.null,streaming_last_checked.lt.{day}",))

        today = TODAY.isoformat()
        # After B5.16's marked read, which heads them (tests/test_marked_lane.py pins it).
        self.assertEqual(requests[1:], [
            chain(("gt", ("release_date", today)), stale(SEVEN)),
            chain(("eq", ("is_in_theatres", True)), ("lte", ("release_date", today)),
                  ("gte", ("release_date", SIXTY)), ("lt", ("streaming_last_checked", SEVEN))),
            chain(("eq", ("is_in_theatres", True)), ("lt", ("release_date", SIXTY)),
                  ("lt", ("streaming_last_checked", SEVEN))),
            chain(("eq", ("is_streamable_now", True)), ("lt", ("streaming_last_checked", SEVEN))),
            chain(("lt", ("release_date", NINETY_DAYS_AGO)), ("gte", ("release_date", ONE_YEAR_AGO)), stale(SEVEN)),
            chain(("eq", ("media_type", "tv")), ("eq", ("is_streamable_now", False)), ("lte", ("release_date", today)),
                  ("gte", ("release_date", THIRTY)), stale(THREE)),
            chain(("eq", ("media_type", "tv")), ("eq", ("is_streamable_now", False)),
                  ("lt", ("release_date", THIRTY)), ("gte", ("release_date", NINETY_DAYS_AGO)), stale(SEVEN)),
            chain(("eq", ("media_type", "tv")), ("eq", ("is_streamable_now", False)),
                  ("lt", ("release_date", NINETY_DAYS_AGO)), stale(SEVEN)),
        ])


if __name__ == "__main__":
    unittest.main()
