"""
B5.14 (0d): the night names the provider names it dropped.

Every writer of provider rows keeps only the names in ALLOWED_PROVIDERS. Since
B5.14 each run counts the names it left out, once for each list a name is left
out of (one title, one country of the eight, one kind: the streaming_availability
rows it would have given), and prints one DROPPED_PROVIDERS line after its
SUMMARY (after the ENTRANCE_PROVIDERS line where the run has one): how many
names it dropped, then the fifteen most dropped, most dropped first, ties by
name, each name in JSON quotes. The places a name is dropped: the nightly's
Steps 9 and 10 (bot/main.py), sync_changes.record_providers (the refresh and
both entrances) and bot/backfill_streaming.py. The door reads names and writes
nothing, so a title it turns away drops nothing.

  S1 a name outside the set that a writer saw is in the run's line with its count.
  S2 a name the set carries never is.
  S3 more than fifteen: the fifteen most dropped, most dropped first, ties by name.
  S4 nothing dropped: the line says so, and is still one line.

Fakes only: the house fakes of tests/test_regional_sites.py,
tests/test_door_entrances.py and tests/test_entrance_providers.py, with the REAL
provider writers over the fake tables. No network, no database, no clock. Run
from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import io
import os
import unittest
from unittest import mock

from bot import backfill_streaming
from bot.supabase_client import ALLOWED_PROVIDERS, count_dropped_providers, dropped_providers_line
from tests.test_door_entrances import (ADMITTED, ASKING, ASKING_NOWHERE, KNOWN, NOT_CARRIED, QUIET, _providers,
                                       _run_sweep, _SweepTmdb)
from tests.test_entrance_providers import _EntranceDb, _EntranceSweepDb, _sweep, _sync
from tests.test_regional_sites import (FAKE_ENV, NEW_MOVIE, OLD_MOVIE, REVERIFY, _candidate, _run_nightly,
                                       _Tmdb)

# Names the app does not carry (NOT_CARRIED is "Claro video"), and names it does.
OTHER = "Globoplay"
CARRIED = ("Netflix", "Amazon Video")


def _lines(out: str, prefix: str) -> list[str]:
    """Every DROPPED_PROVIDERS line of a run."""
    return [line for line in out.splitlines() if line.startswith(f"[{prefix}] DROPPED_PROVIDERS")]


def _names_written(db, media_id) -> set[str]:
    return {name for name, _, _ in db.streaming_rows(media_id)}


def _nightly(new=None, old=None):
    """The nightly with one new title (Step 9, movie 700) and one existing title (Step 10, movie 550), each
    with the /watch/providers payload given; None leaves that step without a title."""
    payloads, lists = {}, {}
    if new is not None:
        payloads["/movie/700"] = dict(NEW_MOVIE, **{"watch/providers": new})
        lists["get_popular_movies"] = [_candidate(700, "movie", "Dune")]
    if old is not None:
        payloads["/movie/550"] = dict(OLD_MOVIE, **{"watch/providers": old})
    db = _EntranceDb(reverify=REVERIFY[:1] if old is not None else ())
    tmdb = _Tmdb(payloads=payloads, lists=lists)
    return db, tmdb, _run_nightly(db, tmdb)


def _run_backfill(db, tmdb, rows) -> str:
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(backfill_streaming, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(backfill_streaming, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(backfill_streaming, "fetch_all_media", lambda db: copy.deepcopy(rows)), \
            mock.patch.object(backfill_streaming.time, "sleep", lambda seconds: None), \
            contextlib.redirect_stdout(out):
        backfill_streaming.main()
    return out.getvalue()


def _backfill(providers):
    """backfill_streaming over existing titles {tmdb_id: /watch/providers payload}, movies, in that order."""
    rows = [{"id": f"uuid-{tmdb_id}", "tmdb_id": tmdb_id, "title": f"Film {tmdb_id}", "media_type": "movie"}
            for tmdb_id in providers]
    tmdb = _Tmdb(payloads={f"/movie/{tmdb_id}/watch/providers": body for tmdb_id, body in providers.items()})
    db = _EntranceDb()
    return db, tmdb, _run_backfill(db, tmdb, rows)


class TheNamesTest(unittest.TestCase):

    def test_the_names_are_what_the_tests_say_they_are(self):
        self.assertNotIn(NOT_CARRIED, ALLOWED_PROVIDERS)
        self.assertNotIn(OTHER, ALLOWED_PROVIDERS)
        self.assertTrue(set(CARRIED) <= ALLOWED_PROVIDERS)


class NightlyTest(unittest.TestCase):

    def test_s1_the_names_steps_9_and_10_dropped_are_on_the_line_with_their_counts(self):
        # Step 9: Globoplay once (the US subscription; France is not one of the eight), Claro video twice
        # (Mexico's rent and buy). Step 10: Claro video once more (Brazil).
        new = _providers(US=[("flatrate", "Netflix"), ("flatrate", OTHER)], MX=[("rent", NOT_CARRIED),
                         ("buy", NOT_CARRIED)], FR=[("flatrate", OTHER)])
        old = _providers(BR=[("flatrate", NOT_CARRIED)], US=[("buy", "Amazon Video")])
        db, tmdb, out = _nightly(new=new, old=old)

        self.assertEqual(_lines(out, "BOT"), ['[BOT] DROPPED_PROVIDERS distinct=2 "Claro video"=3 "Globoplay"=1'])
        # It follows the SUMMARY line, which keeps its keys.
        self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY .* translation_payload_missing=\d+\n\[BOT\] DROPPED_PROVIDERS ")
        # Positive control: both steps wrote what they kept.
        self.assertEqual(_names_written(db, "uuid-700"), {"Netflix"})
        self.assertEqual(_names_written(db, "uuid-550"), {"Amazon Video"})

    def test_s2_a_name_the_set_carries_is_never_on_the_line(self):
        # The carried names are listed far more often than the one dropped name.
        everywhere = [(kind, name) for kind in ("flatrate", "rent", "buy") for name in CARRIED]
        new = _providers(US=everywhere, MX=everywhere, BR=everywhere + [("rent", NOT_CARRIED)])
        old = _providers(US=everywhere, CL=everywhere, ES=everywhere)
        db, tmdb, out = _nightly(new=new, old=old)

        lines = _lines(out, "BOT")
        for name in CARRIED:
            self.assertFalse([line for line in lines if f'"{name}"' in line], lines)
        self.assertEqual(lines, ['[BOT] DROPPED_PROVIDERS distinct=1 "Claro video"=1'])
        # Positive control: the carried names were seen, kept and written by both steps.
        self.assertEqual(_names_written(db, "uuid-700"), set(CARRIED))
        self.assertEqual(_names_written(db, "uuid-550"), set(CARRIED))

    def test_s3_more_than_fifteen_shows_the_fifteen_most_dropped_most_first_ties_by_name(self):
        # Seventeen stores, listed in reverse order of name: each once in the US, B, P and Q once more in
        # Brazil, Q once more in Mexico. Q=3, then B=2 and P=2, then A, C, ..., O at 1; N and O are cut.
        stores = [f"Store {c}" for c in "QPONMLKJIHGFEDCBA"]
        old = _providers(US=[("flatrate", "Netflix")] + [("flatrate", s) for s in stores],
                         BR=[("flatrate", "Store Q"), ("flatrate", "Store P"), ("flatrate", "Store B")],
                         MX=[("rent", "Store Q")])
        db, tmdb, out = _nightly(old=old)

        shown = ['"Store Q"=3', '"Store B"=2', '"Store P"=2'] + [f'"Store {c}"=1' for c in "ACDEFGHIJKLM"]
        self.assertEqual(len(shown), 15)
        self.assertEqual(_lines(out, "BOT"), ["[BOT] DROPPED_PROVIDERS distinct=17 " + " ".join(shown)])
        # Positive control: the carried name in the same lists was written.
        self.assertEqual(_names_written(db, "uuid-550"), {"Netflix"})

    def test_s4_nothing_dropped_says_so_on_one_line(self):
        for name, new, old, written in (
                ("only carried names", _providers(US=[("flatrate", "Netflix")]),
                 _providers(MX=[("buy", "Amazon Video")]), ({"Netflix"}, {"Amazon Video"})),
                ("no names at all", {"results": {}}, {"results": {}}, (set(), set()))):
            with self.subTest(name):
                db, tmdb, out = _nightly(new=new, old=old)
                self.assertEqual(_lines(out, "BOT"), ["[BOT] DROPPED_PROVIDERS distinct=0 none"])
                self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY .*\n\[BOT\] DROPPED_PROVIDERS distinct=0 none$")
                # Positive control: the run walked both titles and wrote what it kept.
                self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY discovered=1 new_inserted=1 reverified=1 ")
                self.assertEqual((_names_written(db, "uuid-700"), _names_written(db, "uuid-550")), written)


class SyncChangesTest(unittest.TestCase):

    def test_s1_the_refresh_and_the_entrance_count_what_they_dropped_and_the_door_does_not(self):
        payloads = {
            # An existing title's refresh: Claro video in Brazil.
            "/movie/550": dict(OLD_MOVIE, **{"watch/providers": _providers(BR=[("flatrate", NOT_CARRIED)],
                                                                            US=[("flatrate", "Netflix")])}),
            # An entrance, admitted on its votes: Claro video in Chile, Globoplay in Brazil.
            "/movie/900": dict(KNOWN, **{"watch/providers": _providers(CL=[("flatrate", NOT_CARRIED)],
                                                                        BR=[("buy", OTHER)],
                                                                        US=[("flatrate", "Netflix")])}),
            # The door turns this one away (only a name the app does not carry): no writer saw its names.
            "/movie/903": dict(QUIET, **{"watch/providers": _providers(MX=[("flatrate", OTHER)])}),
        }
        db, tmdb, out = _sync(payloads, movies=[550, 900, 903], catalog={550: {"id": "uuid-550",
                                                                              "media_type": "movie"}})

        self.assertEqual(_lines(out, "CHANGES"),
                         ['[CHANGES] DROPPED_PROVIDERS distinct=2 "Claro video"=2 "Globoplay"=1'])
        self.assertRegex(out, r"(?m)^\[CHANGES\] ENTRANCE_PROVIDERS .*\n\[CHANGES\] DROPPED_PROVIDERS ")
        # Positive control: both writers kept and wrote Netflix, and the door did turn 903 away.
        self.assertEqual(_names_written(db, "uuid-550"), {"Netflix"})
        self.assertEqual(_names_written(db, "uuid-900"), {"Netflix"})
        self.assertNotIn(903, [r["tmdb_id"] for r in db.media])

    def test_s2_a_name_the_set_carries_is_never_on_the_line(self):
        many = [("flatrate", "Netflix"), ("rent", "Amazon Video"), ("buy", "Amazon Video")]
        payloads = {"/movie/550": dict(OLD_MOVIE, **{"watch/providers": _providers(US=many, MX=many)}),
                    "/movie/900": dict(QUIET, **{"watch/providers": _providers(US=many, CL=[("buy", NOT_CARRIED)])})}
        db, tmdb, out = _sync(payloads, movies=[550, 900], catalog={550: {"id": "uuid-550", "media_type": "movie"}})

        lines = _lines(out, "CHANGES")
        for name in CARRIED:
            self.assertFalse([line for line in lines if f'"{name}"' in line], lines)
        self.assertEqual(lines, ['[CHANGES] DROPPED_PROVIDERS distinct=1 "Claro video"=1'])
        self.assertEqual(_names_written(db, "uuid-550"), set(CARRIED))
        self.assertEqual(_names_written(db, "uuid-900"), set(CARRIED))

    def test_s4_nothing_dropped_says_so_on_one_line(self):
        payloads = {"/movie/900": dict(KNOWN, **{"watch/providers": _providers(US=[("flatrate", "Netflix")])})}
        db, tmdb, out = _sync(payloads, movies=[900])

        self.assertEqual(_lines(out, "CHANGES"), ["[CHANGES] DROPPED_PROVIDERS distinct=0 none"])
        self.assertEqual(_names_written(db, "uuid-900"), {"Netflix"})


class SweepTest(unittest.TestCase):

    def test_s1_a_title_admitted_on_an_ask_counts_what_its_entrance_dropped(self):
        providers = {903: _providers(US=[("flatrate", "Netflix")], CL=[("flatrate", NOT_CARRIED)],
                                     MX=[("rent", NOT_CARRIED)]),
                     # Turned away by the door: nothing written, nothing counted.
                     904: _providers(BR=[("flatrate", OTHER)])}
        db, tmdb, out = _sweep([ADMITTED, ASKING, ASKING_NOWHERE], providers=providers)

        self.assertEqual(_lines(out, "SWEEP"), ['[SWEEP] DROPPED_PROVIDERS distinct=1 "Claro video"=2'])
        self.assertRegex(out, r"(?m)^\[SWEEP\] ENTRANCE_PROVIDERS .*\n\[SWEEP\] DROPPED_PROVIDERS ")
        self.assertEqual(_names_written(db, "uuid-903"), {"Netflix"})
        self.assertNotIn(904, [r["tmdb_id"] for r in db.media])

    def test_s4_every_end_of_the_sweep_has_the_line(self):
        for name, db in (("cursor unreadable", _EntranceSweepDb(cursor_error=RuntimeError("bot_state unreachable"))),
                         ("sweep complete", _EntranceSweepDb(cursor={"done": True}))):
            with self.subTest(name):
                out = _run_sweep(db, _SweepTmdb())
                self.assertEqual(_lines(out, "SWEEP"), ["[SWEEP] DROPPED_PROVIDERS distinct=0 none"])
                self.assertRegex(out, r"(?m)^\[SWEEP\] ENTRANCE_PROVIDERS .*\n\[SWEEP\] DROPPED_PROVIDERS ")
        # And a sweep whose writers kept every name.
        db, tmdb, out = _sweep([ASKING], providers={903: _providers(US=[("flatrate", "Netflix")])})
        self.assertEqual(_lines(out, "SWEEP"), ["[SWEEP] DROPPED_PROVIDERS distinct=0 none"])
        self.assertEqual(_names_written(db, "uuid-903"), {"Netflix"})


class BackfillStreamingTest(unittest.TestCase):

    def test_s1_and_s2_the_backfill_counts_what_it_dropped_and_never_what_it_kept(self):
        db, tmdb, out = _backfill({
            550: _providers(US=[("flatrate", "Netflix"), ("flatrate", OTHER)], MX=[("buy", NOT_CARRIED)]),
            551: _providers(BR=[("rent", NOT_CARRIED)], US=[("buy", "Amazon Video")]),
        })

        self.assertEqual(_lines(out, "BACKFILL"),
                         ['[BACKFILL] DROPPED_PROVIDERS distinct=2 "Claro video"=2 "Globoplay"=1'])
        self.assertRegex(out, r"(?m)^\[BACKFILL\] Done\. .*\n\[BACKFILL\] DROPPED_PROVIDERS ")
        self.assertEqual(_names_written(db, "uuid-550"), {"Netflix"})
        self.assertEqual(_names_written(db, "uuid-551"), {"Amazon Video"})

    def test_s4_nothing_dropped_says_so_on_one_line(self):
        db, tmdb, out = _backfill({550: _providers(US=[("flatrate", "Netflix")])})

        self.assertEqual(_lines(out, "BACKFILL"), ["[BACKFILL] DROPPED_PROVIDERS distinct=0 none"])
        self.assertEqual(_names_written(db, "uuid-550"), {"Netflix"})


class TheLineTest(unittest.TestCase):

    def test_s4_the_line_is_one_line_whatever_a_name_holds(self):
        dropped = {}
        count_dropped_providers({"US": {"flatrate": ["Line\nBreak", 'Say "hi"', "Netflix"],
                                        "rent": ["Line\nBreak", "Para Sep"]}}, dropped)
        line = dropped_providers_line("BOT", dropped)

        self.assertEqual(line.splitlines(), [line])
        self.assertEqual(line, '[BOT] DROPPED_PROVIDERS distinct=3 "Line\\nBreak"=2 "Para\\u2028Sep"=1 '
                               '"Say \\"hi\\""=1')
        # Positive control: nothing dropped is the line's other shape, one line too.
        self.assertEqual(dropped_providers_line("BOT", {}), "[BOT] DROPPED_PROVIDERS distinct=0 none")


if __name__ == "__main__":
    unittest.main()
