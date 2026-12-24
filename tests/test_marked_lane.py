"""
Unit tests for the marked titles' read of get_titles_to_reverify (RUN B5.16 · 2).

Piece 1 expires a title's rows when TMDb still answers empty 14 days after its
first empty answer (providers_empty_since), which needs the title asked again
inside those days. The hot lane takes the oldest check first and runs behind, so
since this piece one read comes BEFORE the hot buckets: providers_empty_since
within PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS (30) days, streaming_last_checked
before three days ago, tmdb_missing_at null, oldest check first, at most
hot_budget. Those rows head the list and the oldest-first cut never drops them;
the buckets fill what is left of hot_budget, deduped against them, and so is the
cold lane, so the list never exceeds limit. A hot_budget of 0 makes no such read,
and a server without the column gets one line naming EMPTY_MIGRATION and today's
lanes.

  M1 marked titles come first and survive the cut the buckets alone would fill;
  M2 never more than limit, no title twice (marked and streamable, marked and in
     the cold pool);
  M3 the read carries its whole predicate; a title marked 31 days ago is not
     taken; a hot_budget of 0 reads nothing;
  M4 control: with no marked title the list is today's and the only request
     added is the marked read; without the column, today's list and one line.

The database is tests/test_cold_lane.py's PostgREST stand-in over rows in
memory. No network, no database; `today` is passed in, never read from the
clock. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import unittest
from unittest import mock

from bot.supabase_client import EMPTY_MIGRATION, PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS, SupabaseClient
from tests.test_cold_lane import COLS, POOL, THIRTY, THREE, TODAY, _Client, _film, _filters, _orders, _Query


class _ApiError(Exception):
    def __init__(self, code, message="boom"):
        super().__init__(message)
        self.code, self.message = code, message


def _is_marked_read(chain):
    return any(name == "gte" and args[0] == "providers_empty_since" for name, args, _ in chain)


class _NoColumnQuery(_Query):
    """A server without public.media.providers_empty_since: a filter on it is a 42703."""

    def execute(self):
        if _is_marked_read(self.ops):
            self.db.requests.append(self.ops)
            raise _ApiError("42703", "column media.providers_empty_since does not exist")
        return super().execute()


class _NoColumnClient(_Client):
    def table(self, name):
        return _NoColumnQuery(self, name)


def _run(rows, cold_slice, limit, client_cls=_Client):
    """(ids returned, every request made, what it printed)."""
    client = client_cls(rows)
    db = SupabaseClient.__new__(SupabaseClient)
    db.client = client
    out = io.StringIO()
    with mock.patch.dict(os.environ, {"REVERIFY_COLD_SLICE": str(cold_slice)}), contextlib.redirect_stdout(out):
        result = db.get_titles_to_reverify(TODAY, limit=limit)
    return [r["id"] for r in result], client.requests, out.getvalue()


def _marked(row_id, since, checked, votes=10, score=1.0, **kw):
    """A title marked on *since*: by default an old film no other lane takes (not streamable, checked
    within 90 days)."""
    return _film(row_id, votes, checked, score, providers_empty_since=since, **kw)


def _streamable(row_id, checked):
    return _film(row_id, 500, checked, 50.0, is_streamable_now=True)


# Streamable and stale (checked before 2026-12-08): the streamable bucket's, oldest check first.
STREAMABLE = [_streamable(31, "2026-11-01T00:00:00+00:00"), _streamable(32, "2026-11-02T00:00:00+00:00"),
              _streamable(33, "2026-11-03T00:00:00+00:00"), _streamable(34, "2026-11-04T00:00:00+00:00")]


class MarkedLaneTest(unittest.TestCase):

    def test_m1_marked_titles_come_first_and_survive_the_cut_the_buckets_alone_would_fill(self):
        m41 = _marked(41, since="2026-12-01T06:00:00+00:00", checked="2026-12-11T06:00:00+00:00")
        m42 = _marked(42, since="2026-11-20T06:00:00+00:00", checked="2026-12-07T06:00:00+00:00")
        ids, requests, _ = _run(STREAMABLE + [m41, m42], cold_slice=0, limit=3)
        # The two marked, oldest check first, then the one place left: the stalest streamable.
        self.assertEqual(ids, [42, 41, 31])
        # Control: the same titles unmarked, and the streamable fill the budget as they did.
        unmarked = [dict(m, providers_empty_since=None) for m in (m41, m42)]
        ids, requests, _ = _run(STREAMABLE + unmarked, cold_slice=0, limit=3)
        self.assertEqual(ids, [31, 32, 33])

    def test_m2_never_more_than_the_limit_and_no_title_twice(self):
        # Marked, and streamable and stale: the streamable bucket takes it too.
        both = _marked(43, since="2026-12-05T06:00:00+00:00", checked="2026-12-06T06:00:00+00:00",
                       is_streamable_now=True)
        # Marked, and in the cold pool's first read (voted, checked before 90 days ago, before V2).
        cold_too = _marked(44, since="2026-12-09T06:00:00+00:00", checked="2025-06-01T00:00:00+00:00", votes=900)
        ids, requests, _ = _run(STREAMABLE + POOL + [both, cold_too], cold_slice=3, limit=6)

        self.assertEqual(ids, [44, 43, 31, 1, 4])          # marked, the place left, the cold lane without 44
        self.assertEqual(len(ids), len(set(ids)))
        self.assertLessEqual(len(ids), 6)
        # A limit the marked alone would pass: they take places, never add one.
        ids, requests, _ = _run(STREAMABLE + [both, cold_too], cold_slice=0, limit=1)
        self.assertEqual(ids, [44])

    def test_m3_the_read_carries_its_whole_predicate(self):
        self.assertEqual(PROVIDERS_EMPTY_RECHECK_WINDOW_DAYS, 30)
        # Each breaks one part of the predicate, and has the oldest check: it would come first without that part.
        outside = {
            "marked 31 days ago": _marked(51, since="2026-11-14T06:00:00+00:00", checked="2026-11-16T06:00:00+00:00"),
            "checked within 3 days": _marked(52, since="2026-12-01T06:00:00+00:00", checked="2026-12-12T06:00:00+00:00"),
            "gone from TMDb": _marked(53, since="2026-12-01T06:00:00+00:00", checked="2026-11-16T06:00:00+00:00",
                                      tmdb_missing_at="2026-12-10T00:00:00+00:00"),
        }
        inside = _marked(54, since="2026-11-15T06:00:00+00:00", checked="2026-12-01T06:00:00+00:00")   # day 30
        ids, requests, _ = _run(list(outside.values()) + [inside], cold_slice=0, limit=10)

        self.assertEqual(ids, [54])
        for name, row in outside.items():
            self.assertNotIn(row["id"], ids, name)
        first = requests[0]
        self.assertTrue(_is_marked_read(first), first)
        self.assertEqual(_filters(first), {("gte", ("providers_empty_since", THIRTY)),
                                           ("lt", ("streaming_last_checked", THREE)),
                                           ("is_", ("tmdb_missing_at", "null"))})
        self.assertEqual(_orders(first), [("streaming_last_checked", {"desc": False, "nullsfirst": True})])
        self.assertIn(("select", (COLS,), {}), first)
        self.assertIn(("limit", (10,), {}), first)
        # A hot budget of 0 makes no such read.
        ids, requests, _ = _run([inside], cold_slice=2, limit=2)
        self.assertFalse(any(_is_marked_read(chain) for chain in requests))

    def test_m4_control_without_marks_the_list_is_todays_and_only_the_marked_read_is_added(self):
        coming = _film(61, 0, None, 5.0, release_date="2027-03-01")          # Coming Soon, never checked
        rows = POOL + STREAMABLE + [coming]
        today = [61, 31, 32, 1, 4, 2]       # what the lanes returned before this piece: hot 3, cold 3
        ids, requests, _ = _run(rows, cold_slice=3, limit=6)
        self.assertEqual(ids, today)
        self.assertTrue(_is_marked_read(requests[0]), requests[0])
        self.assertEqual(len(requests), 1 + 8 + 1)      # the marked read, the hot lane's eight, one cold read
        self.assertFalse(any(_is_marked_read(chain) for chain in requests[1:]))
        # A server without the column: one line naming the migration, and today's lanes.
        ids, requests, out = _run(rows, cold_slice=3, limit=6, client_cls=_NoColumnClient)
        self.assertEqual(ids, today)
        lines = [line for line in out.splitlines() if EMPTY_MIGRATION in line]
        self.assertEqual(len(lines), 1, out)


if __name__ == "__main__":
    unittest.main()
