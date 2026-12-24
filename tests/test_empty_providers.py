"""
Unit tests for RUN B5.16 · 1: a title TMDb stops listing loses its old platforms
after PROVIDERS_EMPTY_GRACE_DAYS (14) days.

The two writers that re-check an existing title, the nightly's Step 10 and
sync_changes' refresh, widen the one read they already make for rt_score to
"rt_score, has_flatrate, has_rent_buy, providers_empty_since" and follow
supabase_client.empty_providers_action:

  a valid answer (watch/providers a dict whose results is a dict) that keeps no
  carried name, for a title with rows: the first marks it (providers_empty_since
  = now) and keeps its rows; the next ones wait; at 14 days ONE delete of that
  title's streaming_availability rows (expire_streaming_providers) and
  is_streamable_now False, the mark kept; at most PROVIDERS_EXPIRY_CAP titles a
  run, the rest counted capped. An answer that keeps a name clears the mark. An
  answer that is not about providers (payload missing) touches nothing. A delete
  that raises is the title's error: no stamp, rows and mark as they were. A
  server without the column: one line naming EMPTY_MIGRATION, and the run reads
  rt_score alone, as before. Each run prints an EMPTY_PROVIDERS line after
  DROPPED_PROVIDERS.

Fakes only: tests/test_regional_sites.py's, with a delete on its fake tables and
the REAL expire_streaming_providers over them; `now` is fixed by the test
(each module's datetime is patched). No network, no database, no clock. Run
from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import re
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

from bot import main as bot_main
from bot import supabase_client, sync_changes
from bot.supabase_client import (EMPTY_MIGRATION, PROVIDERS_EMPTY_GRACE_DAYS, PROVIDERS_EXPIRY_CAP, SupabaseClient,
                                 empty_providers_action, providers_payload_ok)
from tests.test_door_entrances import _providers
from tests.test_regional_sites import (CATALOG, OLD_MOVIE, OLD_SHOW, REVERIFY, _ApiError, _Db, _ns, _Query,
                                       _run_changes, _run_nightly, _Tmdb)

NOW = datetime(2026, 12, 24, 6, 0, tzinfo=timezone.utc)
WIDENED = "rt_score, has_flatrate, has_rent_buy, providers_empty_since"
KEYS = ("marked", "waiting", "expired", "capped", "cleared", "payload_missing")
NETFLIX = _providers(US=[("flatrate", "Netflix")])
BREAKING_BAD = {"id": "uuid-1396", "tmdb_id": 1396, "title": "Breaking Bad", "media_type": "tv", "status": "Ended"}


class _Now(datetime):
    """datetime whose now() is the tests' fixed NOW."""

    @classmethod
    def now(cls, tz=None):
        return NOW if tz is not None else NOW.replace(tzinfo=None)


def _ago(days, **kw):
    return NOW - timedelta(days=days, **kw)


class _EQuery(_Query):
    """test_regional_sites' chain, plus a delete on the fake tables and a server that may lack the column."""

    def delete(self, *a, **kw): return self._op("delete", *a, **kw)

    def execute(self):
        eqs = [o[1] for o in self.ops if o[0] == "eq"]
        if self.first("delete") is not None:
            self.db.deletes.append((self.table, eqs))
            if dict(eqs).get("media_id") in self.db.fail_delete:
                raise _ApiError("57014", "canceling statement due to statement timeout")
            kept, gone = [], []
            for row in self.db.tables.get(self.table, []):
                (gone if all(row.get(c) == v for c, v in eqs) else kept).append(row)
            self.db.tables[self.table] = kept
            return _ns(data=gone)
        select = self.first("select")
        if select is not None and self.table == "media" and "rt_score" in select[1][0]:   # the sites' read
            columns = select[1][0]
            self.db.media_reads.append(columns)
            if self.db.lacks_column and "providers_empty_since" in columns:
                # As postgrest-py does: maybe_single() swallows the server's error and raises its own
                # "Missing response" (code 204) instead, so only a plain execute() shows the 42703.
                if self.first("maybe_single") is not None:
                    raise _ApiError("204", "Missing response")
                raise _ApiError("42703", "column media.providers_empty_since does not exist")
        return super().execute()


class _EDb(_Db):
    """test_regional_sites' database, with the REAL expire_streaming_providers over its fake tables."""

    expire_streaming_providers = SupabaseClient.expire_streaming_providers

    def __init__(self, *, media=(), rows=(), fail_delete=(), lacks_column=False, **kw):
        super().__init__(tables={"media": [dict(r) for r in media],
                                 "streaming_availability": [dict(r) for r in rows]}, **kw)
        self.fail_delete, self.lacks_column = set(fail_delete), lacks_column
        self.deletes, self.media_reads = [], []

    def table(self, name):
        return _EQuery(self, name)

    def platform_rows(self, media_id):
        return [r["id"] for r in self.tables["streaming_availability"] if r["media_id"] == media_id]


def _media(media_id, *, flatrate=True, rent_buy=False, since=None):
    return {"id": media_id, "rt_score": None, "has_flatrate": flatrate, "has_rent_buy": rent_buy,
            "providers_empty_since": since.isoformat() if since else None}


def _platforms(media_id, *ids):
    return [{"id": i, "media_id": media_id, "provider_name": "Netflix", "region": "US",
             "monetization_type": "flatrate"} for i in ids]


def _nightly(db, payloads):
    with mock.patch.object(bot_main, "datetime", _Now, create=True):
        return _run_nightly(db, _Tmdb(payloads=payloads))


def _changes(db, payloads):
    changes = {"movie": [i for i in (550,) if f"/movie/{i}" in payloads],
               "tv": [i for i in (1399,) if f"/tv/{i}" in payloads]}
    with mock.patch.object(sync_changes, "datetime", _Now):
        return _run_changes(db, _Tmdb(payloads=payloads, changes=changes))


def _empty_line(out, prefix):
    """The EMPTY_PROVIDERS counts, as an ordered list of (key, value), or None."""
    m = re.search(rf"(?m)^\[{prefix}\] EMPTY_PROVIDERS (.*)$", out)
    return [(k, int(v)) for k, v in re.findall(r"(\w+)=(\d+)", m.group(1))] if m else None


def _counts(**kw):
    return [(k, kw.get(k, 0)) for k in KEYS]


def _note(out, title):
    """Step 10's per-title line for *title*."""
    (line,) = [l for l in out.splitlines() if l.startswith(f"[BOT] Re-verified {title}: ")]
    return line


class ActionTest(unittest.TestCase):

    def test_e1_the_action_table(self):
        self.assertEqual((PROVIDERS_EMPTY_GRACE_DAYS, PROVIDERS_EXPIRY_CAP), (14, 60))
        self.assertEqual(EMPTY_MIGRATION, "media_plataformas_vacias_20261223_migracion.sql")
        table = [
            # name, payload_ok, has_providers, has_rows, empty_since, expired_this_run, action
            ("not an answer, under a 30-day mark", False, False, True, _ago(30), 0, "missing"),
            ("not an answer, no mark", False, False, True, None, 0, "missing"),
            ("a kept name clears a mark", True, True, True, _ago(3), 0, "clear"),
            ("a kept name clears a mark, no rows", True, True, False, _ago(30), 0, "clear"),
            ("a kept name, no mark", True, True, True, None, 0, "none"),
            ("empty, nothing stored", True, False, False, None, 0, "none"),
            ("empty, nothing stored, an old mark", True, False, False, _ago(30), 0, "none"),
            ("empty, rows, first time", True, False, True, None, 0, "mark"),
            ("empty, day 0", True, False, True, _ago(0), 0, "wait"),
            ("empty, day 13", True, False, True, _ago(13), 0, "wait"),
            ("empty, one second short of day 14", True, False, True, _ago(14, seconds=-1), 0, "wait"),
            ("empty, day 14", True, False, True, _ago(14), 0, "expire"),
            ("empty, day 14, one under the cap", True, False, True, _ago(14), 59, "expire"),
            ("empty, day 14, the cap reached", True, False, True, _ago(14), 60, "capped"),
            ("empty, day 30, the cap reached", True, False, True, _ago(30), 61, "capped"),
        ]
        for name, payload_ok, has_providers, has_rows, empty_since, expired, action in table:
            with self.subTest(name):
                self.assertEqual(empty_providers_action(payload_ok=payload_ok, has_providers=has_providers,
                                                        has_rows=has_rows, empty_since=empty_since, now=NOW,
                                                        expired_this_run=expired), action)
        # payload_ok: watch/providers is a dict whose "results" is a dict; nothing else is an answer.
        for name, detail, ok in [("results empty", {"watch/providers": {"results": {}}}, True),
                                 ("results with a country", {"watch/providers": NETFLIX}, True),
                                 ("key absent", {"id": 550}, False),
                                 ("None", {"watch/providers": None}, False),
                                 ("a list", {"watch/providers": []}, False),
                                 ("no results", {"watch/providers": {"id": 550}}, False),
                                 ("results a list", {"watch/providers": {"results": []}}, False),
                                 ("results None", {"watch/providers": {"results": None}}, False),
                                 ("no detail", None, False)]:
            with self.subTest(payload=name):
                self.assertIs(providers_payload_ok(detail), ok)


class StepTenTest(unittest.TestCase):

    def test_e2_step_10_marks_a_title_with_rows_on_its_first_empty_answer(self):
        db = _EDb(reverify=REVERIFY, media=[_media("uuid-550"), _media("uuid-1399", flatrate=False)],
                  rows=_platforms("uuid-550", 1, 2))
        out = _nightly(db, {"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})

        (update,) = db.media_updates("uuid-550")
        self.assertEqual(update.get("providers_empty_since"), NOW.isoformat())
        self.assertNotIn("is_streamable_now", update)
        self.assertEqual(db.deletes, [])
        self.assertEqual(db.platform_rows("uuid-550"), [1, 2])
        self.assertIn(("last_checked", "uuid-550"), db.calls)
        self.assertIn("(no provider results — marked)", _note(out, "Fight Club"))
        # Control: a title with nothing stored never gets a mark.
        (show,) = db.media_updates("uuid-1399")
        self.assertNotIn("providers_empty_since", show)
        self.assertIn("popularity", show)
        # Still ONE read a title, widened.
        self.assertEqual(db.media_reads, [WIDENED, WIDENED])
        self.assertEqual(_empty_line(out, "BOT"), _counts(marked=1))
        self.assertRegex(out, r"(?m)^\[BOT\] DROPPED_PROVIDERS .*\n\[BOT\] EMPTY_PROVIDERS marked=1 ")

    def test_e3_step_10_expires_at_14_days_and_a_title_that_answers_a_name_loses_its_mark(self):
        db = _EDb(reverify=REVERIFY, media=[_media("uuid-550", since=_ago(14)), _media("uuid-1399", since=_ago(20))],
                  rows=_platforms("uuid-550", 1, 2) + _platforms("uuid-1399", 3))
        out = _nightly(db, {"/movie/550": OLD_MOVIE, "/tv/1399": dict(OLD_SHOW, **{"watch/providers": NETFLIX})})

        self.assertEqual(db.deletes, [("streaming_availability", [("media_id", "uuid-550")])])
        self.assertEqual(db.platform_rows("uuid-550"), [])
        (update,) = db.media_updates("uuid-550")
        self.assertIs(update.get("is_streamable_now"), False)
        self.assertNotIn("providers_empty_since", update)           # the mark stays: TMDb is still empty
        self.assertIn(("last_checked", "uuid-550"), db.calls)
        self.assertIn("(no provider results — EXPIRED)", _note(out, "Fight Club"))
        (expired,) = [l for l in out.splitlines() if "movie/550" in l]
        for part in ("[BOT] ", "EXPIRED", "Fight Club", "deleted 2 streaming_availability row(s)",
                     f"since {_ago(14).date().isoformat()}"):
            self.assertIn(part, expired)
        # Control: a title that answers a name is synced as today, and its old mark becomes None.
        self.assertIn(("streaming", "uuid-1399"), db.calls)
        (cleared,) = db.media_updates("uuid-1399")
        self.assertIn("providers_empty_since", cleared)
        self.assertIsNone(cleared["providers_empty_since"])
        self.assertIs(cleared["is_streamable_now"], True)
        self.assertEqual(db.platform_rows("uuid-1399"), [3])
        self.assertEqual(_empty_line(out, "BOT"), _counts(expired=1, cleared=1))

    def test_e6_one_run_expires_at_most_the_cap_and_counts_the_rest_capped(self):
        db = _EDb(reverify=REVERIFY + [BREAKING_BAD],
                  media=[_media("uuid-550", since=_ago(14)),
                         _media("uuid-1399", flatrate=False, rent_buy=True, since=_ago(15)),
                         _media("uuid-1396", since=_ago(40))],
                  rows=_platforms("uuid-550", 1) + _platforms("uuid-1399", 2) + _platforms("uuid-1396", 3))
        with mock.patch.object(supabase_client, "PROVIDERS_EXPIRY_CAP", 2):
            out = _nightly(db, {"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW, "/tv/1396": OLD_SHOW})

        self.assertEqual([eqs for _, eqs in db.deletes], [[("media_id", "uuid-550")], [("media_id", "uuid-1399")]])
        self.assertEqual((db.platform_rows("uuid-550"), db.platform_rows("uuid-1399")), ([], []))
        (third,) = db.media_updates("uuid-1396")
        self.assertNotIn("is_streamable_now", third)
        self.assertNotIn("providers_empty_since", third)
        self.assertEqual(db.platform_rows("uuid-1396"), [3])
        self.assertIn(("last_checked", "uuid-1396"), db.calls)
        self.assertIn("(no provider results — capped)", _note(out, "Breaking Bad"))
        self.assertEqual(_empty_line(out, "BOT"), _counts(expired=2, capped=1))

    def test_e7_a_delete_that_raises_is_the_titles_error_and_the_next_title_is_processed(self):
        db = _EDb(reverify=REVERIFY, media=[_media("uuid-550", since=_ago(14)), _media("uuid-1399", since=_ago(14))],
                  rows=_platforms("uuid-550", 1, 2) + _platforms("uuid-1399", 3), fail_delete={"uuid-550"})
        out = _nightly(db, {"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})

        self.assertEqual(db.platform_rows("uuid-550"), [1, 2])       # its rows stay
        self.assertEqual(db.media_updates("uuid-550"), [])            # its mark stays: no update went
        self.assertNotIn(("last_checked", "uuid-550"), db.calls)      # no stamp
        self.assertIn("[BOT] Step 10 Fight Club: failed — ", out)
        self.assertRegex(out, r"Step 10 done\. 1 titles re-verified \(providers \+ popularity/status\), "
                              r"0 flagged missing, 1 errors\.")
        # The next title is processed, and expired as the rule says.
        self.assertEqual(db.platform_rows("uuid-1399"), [])
        (update,) = db.media_updates("uuid-1399")
        self.assertIs(update["is_streamable_now"], False)
        self.assertIn(("last_checked", "uuid-1399"), db.calls)
        self.assertEqual(_empty_line(out, "BOT"), _counts(expired=1))


class RefreshTest(unittest.TestCase):

    def test_e4_the_refresh_expires_at_14_days_and_a_title_that_answers_a_name_loses_its_mark(self):
        db = _EDb(catalog=CATALOG, media=[_media("uuid-550", since=_ago(14)), _media("uuid-1399", since=_ago(20))],
                  rows=_platforms("uuid-550", 1, 2) + _platforms("uuid-1399", 3))
        out = _changes(db, {"/movie/550": dict(OLD_MOVIE, title="Fight Club"),
                            "/tv/1399": dict(OLD_SHOW, name="Game of Thrones", **{"watch/providers": NETFLIX})})

        self.assertEqual(db.deletes, [("streaming_availability", [("media_id", "uuid-550")])])
        self.assertEqual(db.platform_rows("uuid-550"), [])
        (update,) = db.media_updates("uuid-550")
        self.assertIs(update.get("is_streamable_now"), False)
        self.assertNotIn("providers_empty_since", update)
        self.assertIn(("last_checked", "uuid-550"), db.calls)
        (expired,) = [l for l in out.splitlines() if "movie/550" in l]
        for part in ("[CHANGES] ", "EXPIRED", "Fight Club", "deleted 2 streaming_availability row(s)",
                     f"since {_ago(14).date().isoformat()}"):
            self.assertIn(part, expired)
        # Control: the title that answers a name, synced as today, its old mark None.
        self.assertIn(("streaming", "uuid-1399"), db.calls)
        (cleared,) = db.media_updates("uuid-1399")
        self.assertIn("providers_empty_since", cleared)
        self.assertIsNone(cleared["providers_empty_since"])
        self.assertIs(cleared["is_streamable_now"], True)
        self.assertEqual(db.platform_rows("uuid-1399"), [3])
        self.assertEqual(db.media_reads, [WIDENED, WIDENED])
        self.assertEqual(_empty_line(out, "CHANGES"), _counts(expired=1, cleared=1))
        self.assertRegex(out, r"(?m)^\[CHANGES\] DROPPED_PROVIDERS .*\n\[CHANGES\] EMPTY_PROVIDERS marked=0 ")


class BothSitesTest(unittest.TestCase):

    def test_e5_an_answer_that_is_not_about_providers_touches_nothing_under_a_30_day_mark(self):
        movie = {k: v for k, v in OLD_MOVIE.items() if k != "watch/providers"}       # the key absent
        show = dict(OLD_SHOW, **{"watch/providers": {"id": 1399}})                    # no "results" dict
        for site, prefix, run in (("Step 10", "BOT", _nightly), ("the refresh", "CHANGES", _changes)):
            with self.subTest(site=site):
                db = _EDb(reverify=REVERIFY, catalog=CATALOG,
                          media=[_media("uuid-550", since=_ago(30)), _media("uuid-1399", since=_ago(30))],
                          rows=_platforms("uuid-550", 1) + _platforms("uuid-1399", 2))
                out = run(db, {"/movie/550": movie, "/tv/1399": show})

                self.assertEqual(db.deletes, [])
                for media_id in ("uuid-550", "uuid-1399"):
                    (update,) = db.media_updates(media_id)
                    self.assertNotIn("providers_empty_since", update)
                    self.assertNotIn("is_streamable_now", update)
                    self.assertIn("tmdb_score", update)                 # positive control: the site's update
                self.assertEqual((db.platform_rows("uuid-550"), db.platform_rows("uuid-1399")), ([1], [2]))
                self.assertEqual(_empty_line(out, prefix), _counts(payload_missing=2))
                if prefix == "BOT":
                    self.assertIn("(no provider results — payload missing)", _note(out, "Fight Club"))

    def test_e8_without_the_column_one_line_and_the_run_reads_rt_score_alone_as_before(self):
        for site, prefix, run in (("Step 10", "BOT", _nightly), ("the refresh", "CHANGES", _changes)):
            with self.subTest(site=site):
                db = _EDb(reverify=REVERIFY, catalog=CATALOG, lacks_column=True,
                          media=[_media("uuid-550", since=_ago(30)), _media("uuid-1399", since=_ago(30))],
                          rows=_platforms("uuid-550", 1) + _platforms("uuid-1399", 2))
                out = run(db, {"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})

                lines = [l for l in out.splitlines() if EMPTY_MIGRATION in l]
                self.assertEqual(len(lines), 1, lines)
                self.assertTrue(lines[0].startswith(f"[{prefix}] "), lines)
                self.assertEqual(db.media_reads, [WIDENED, "rt_score", "rt_score"])
                self.assertEqual(db.deletes, [])
                for media_id in ("uuid-550", "uuid-1399"):
                    (update,) = db.media_updates(media_id)          # the title kept its other writes
                    self.assertNotIn("providers_empty_since", update)
                    self.assertNotIn("is_streamable_now", update)
                    self.assertIn(("last_checked", media_id), db.calls)
                self.assertEqual((db.platform_rows("uuid-550"), db.platform_rows("uuid-1399")), ([1], [2]))
                self.assertEqual(_empty_line(out, prefix), _counts())
                if prefix == "BOT":
                    self.assertIn("(no provider results — kept existing data)", _note(out, "Fight Club"))

    def test_e9_a_marked_title_with_nothing_stored_is_never_left_streamable(self):
        # B5.16 · 3: an expiry whose delete landed and whose update failed leaves a marked title with no
        # rows; its next valid empty answer ("none": nothing stored) writes is_streamable_now False.
        movie_without_key = {k: v for k, v in OLD_MOVIE.items() if k != "watch/providers"}
        for site, prefix, run in (("Step 10", "BOT", _nightly), ("the refresh", "CHANGES", _changes)):
            with self.subTest(site=site):
                db = _EDb(reverify=REVERIFY, catalog=CATALOG,
                          media=[_media("uuid-550", flatrate=False, since=_ago(20)),
                                 _media("uuid-1399", flatrate=False)])        # nothing stored, no mark
                out = run(db, {"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})

                (update,) = db.media_updates("uuid-550")
                self.assertIs(update.get("is_streamable_now"), False)
                self.assertNotIn("providers_empty_since", update)              # the mark stays
                self.assertEqual(db.deletes, [])
                self.assertIn(("last_checked", "uuid-550"), db.calls)
                self.assertEqual(_empty_line(out, prefix), _counts())          # nothing counted
                if prefix == "BOT":
                    self.assertIn("(no provider results — nothing stored)", _note(out, "Fight Club"))
                # Control: nothing stored and no mark, untouched as before.
                (show,) = db.media_updates("uuid-1399")
                self.assertNotIn("is_streamable_now", show)
                self.assertIn("tmdb_score", show)                              # positive control: the site's update

                # Control: marked, nothing stored, an answer that is not about providers (the key absent).
                db = _EDb(reverify=REVERIFY[:1], catalog=CATALOG,
                          media=[_media("uuid-550", flatrate=False, since=_ago(20))])
                out = run(db, {"/movie/550": movie_without_key})

                (update,) = db.media_updates("uuid-550")
                self.assertNotIn("is_streamable_now", update)
                self.assertNotIn("providers_empty_since", update)
                self.assertIn("tmdb_score", update)
                self.assertEqual(db.deletes, [])
                self.assertEqual(_empty_line(out, prefix), _counts(payload_missing=1))


if __name__ == "__main__":
    unittest.main()
