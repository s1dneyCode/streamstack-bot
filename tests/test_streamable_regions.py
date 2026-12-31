"""
"Streamable" reads the countries the app shows (RUN B5.24).

Since B5.22 the writers keep eighteen countries (tmdb.CURATED_REGIONS) while
the app shows fewer. The two readers that set is_streamable_now from ANY
streaming_availability row, the enrichment's States step and
backfill_states.py, now read only the rows of filters.DOOR_REGIONS (the eight,
and since B5.26 the seventeen of version 68), so a title whose only platform is
in Saudi Arabia, which the app does not show, is not marked streamable.

S1  The enrichment's States step: its probe carries the door's countries, and a
    title whose only row is in SA is not marked, while the same row in GB marks
    it.
S2  backfill_states.py: the same two titles, in one run.

Both fakes APPLY the filters the code sends (eq, in_, then limit or range, in
PostgREST's order: filters first), so the GB control proves the filter is the
one that turns SA away. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import sys
import types
import unittest
from unittest import mock

from bot import backfill_states, enrich_new_titles
from tests.test_enrich_states import FAKE_ENV, _FakeClient, _FakeQuery, _FakeTmdb, _row, _states_updated

# The countries the app shows, written out here on purpose: the test does not
# read the constant it checks.
SHOWN = ["US", "MX", "BR", "AR", "CL", "CO", "PE", "ES",
         "GB", "IE", "FR", "DE", "IT", "PT", "NL", "CA", "AU"]


def _filtered(rows, ops):
    """The rows a PostgREST read with these ops would answer: every eq and in_
    first, then limit or range."""
    rows = list(rows)
    for name, args, _ in ops:
        if name == "eq":
            column, value = args
            rows = [r for r in rows if r.get(column) == value]
        elif name == "in_":
            column, values = args
            rows = [r for r in rows if r.get(column) in values]
    for name, args, _ in ops:
        if name == "limit":
            rows = rows[:args[0]]
        elif name == "range":
            rows = rows[args[0]:args[1] + 1]
    return rows


class _FilterQuery(_FakeQuery):
    METHODS = _FakeQuery.METHODS | {"in_"}

    def execute(self):
        if self.table != "streaming_availability":
            return super().execute()
        self._client.executed.append(self)
        return types.SimpleNamespace(data=_filtered(self._client.tables[self.table], self.ops), count=0)


class _FilterClient(_FakeClient):
    def table(self, name):
        return _FilterQuery(self, name)


def _enrich(row: dict, sa_rows: list[dict]) -> tuple[_FilterClient, str]:
    """main() over one row, with these streaming_availability rows stored."""
    client = _FilterClient(
        queue=[row],
        tables={
            "media_trailers": [{"media_id": 0}],
            "media_credits": [{"media_id": 0}],
            "streaming_availability": sa_rows,
        },
    )
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(sys, "argv", ["enrich_new_titles"]), \
            mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: types.SimpleNamespace(client=client)), \
            mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: _FakeTmdb()), \
            mock.patch.object(enrich_new_titles.time, "sleep", lambda s: None), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        enrich_new_titles.main()
    return client, out.getvalue()


class _StatesQuery:
    METHODS = {"select", "in_", "eq", "update", "range"}

    def __init__(self, db: "_StatesDb", table: str):
        self._db = db
        self.table = table
        self.ops = []

    def __getattr__(self, name):
        if name not in self.METHODS:
            raise AttributeError(name)

        def record(*args, **kwargs):
            self.ops.append((name, args, kwargs))
            return self

        return record

    def execute(self):
        self._db.executed.append(self)
        update = next((o for o in self.ops if o[0] == "update"), None)
        if update:
            row_id = next(o[1][1] for o in self.ops if o[0] == "eq" and o[1][0] == "id")
            self._db.updates.append((self.table, row_id, update[1][0]))
            return types.SimpleNamespace(data=[])
        return types.SimpleNamespace(data=_filtered(self._db.tables[self.table], self.ops))


class _StatesDb:
    def __init__(self, tables):
        self.tables = tables
        self.executed = []
        self.updates = []

    def table(self, name):
        return _StatesQuery(self, name)


def _media(row_id: str, title: str) -> dict:
    return {"id": row_id, "tmdb_id": 1, "title": title, "media_type": "movie",
            "release_date": "2020-01-01", "is_in_theatres": False, "is_streamable_now": False}


class StreamableRegionsTest(unittest.TestCase):

    def test_s1_the_states_step_counts_only_the_countries_the_app_shows(self):
        # Saudi Arabia alone: the probe asks the door's countries, finds nothing, nothing is written.
        client, out = _enrich(_row(is_streamable_now=False),
                              [{"media_id": "row-1", "region": "SA", "monetization_type": "flatrate"}])

        probe = next(q for q in client.executed if q.table == "streaming_availability")
        self.assertIn(("in_", ("region", SHOWN), {}), probe.ops)
        self.assertEqual([p for p in client.media_payloads if "is_streamable_now" in p], [])
        self.assertEqual(_states_updated(out), 0)

        # Control: the same row in Britain marks it, on the same fake.
        client, out = _enrich(_row(is_streamable_now=False),
                              [{"media_id": "row-1", "region": "GB", "monetization_type": "flatrate"}])

        self.assertIn({"is_streamable_now": True}, client.media_payloads)
        self.assertEqual(_states_updated(out), 1)

    def test_s2_backfill_states_counts_only_the_countries_the_app_shows(self):
        db = _StatesDb({
            "streaming_availability": [
                {"media_id": "sa-only", "region": "SA"},
                {"media_id": "gb", "region": "GB"},
            ],
            "media": [_media("sa-only", "Only In Saudi Arabia"), _media("gb", "In Britain")],
        })
        out = io.StringIO()
        with mock.patch.dict(os.environ, {"SUPABASE_URL": "https://project.supabase.invalid",
                                          "SUPABASE_KEY": "fake-supabase-key"}, clear=True), \
                mock.patch.object(sys, "argv", ["backfill_states", "--skip-theatres"]), \
                mock.patch.object(backfill_states, "create_client", lambda url, key: db), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            backfill_states.main()

        reads = [q for q in db.executed if q.table == "streaming_availability"]
        self.assertTrue(reads)
        for read in reads:
            self.assertIn(("in_", ("region", SHOWN), {}), read.ops)
        # Britain's title is marked (the control), Saudi Arabia's is not.
        self.assertEqual(db.updates, [("media", "gb", {"is_streamable_now": True})])
        self.assertIn("[STATES] 1 titles have streaming providers.", out.getvalue())


if __name__ == "__main__":
    unittest.main()
