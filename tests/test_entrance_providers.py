"""
Unit tests for the entrances' provider write (RUN B5.14 - 0a).

The two entrances, sync_changes.py and coverage_sweep.py, insert a bare row for
a title the catalogue's door admits. Until B5.14 neither wrote that title's
providers, so a title the door admitted on its providers alone entered with
has_flatrate, has_rent_buy and is_streamable_now false, and the server's floor
did not count it on them. Now:

  sync_changes   - EVERY inserted title, admitted on an ask or without one,
                   gets its providers written from the payload its ONE detail
                   call already carried (append_to_response=watch/providers):
                   no request is added;
  coverage_sweep - a title admitted on an ask gets the providers that one
                   request returned; a title admitted without asking gets none,
                   and no request is added for it.

Both write through the SAME path an existing title's refresh uses in
sync_changes.py: the names kept are the ones in ALLOWED_PROVIDERS, the rows go
through sync_streaming_providers, is_streamable_now is the US flatrate list
when any name is kept, and streaming_last_checked is stamped last. A write that
fails is that title's error line and a count on the run's ENTRANCE_PROVIDERS
line (printed right after the SUMMARY line, which keeps its keys); it never
undoes the insert.

  W1 sync_changes, admitted on an ask: rows (carried names only), the flag, the
     stamp, in that order after the insert; ONE request.
  W2 sync_changes, admitted on its votes: the same, from the same payload.
  W3 the sweep, asked and admitted: written, with exactly the ask's request.
  W4 the sweep, admitted without asking: nothing written, no request.
  W5 a rejected title writes nothing, in either entrance.
  W6 the write fails: the title stays inserted, one error line names it, and
     the run's counts say so.
  W7 control: an existing title's refresh writes exactly what it wrote before.

Fakes only: tests/test_regional_sites.py's and tests/test_door_entrances.py's,
with the REAL SupabaseClient.sync_streaming_providers and
upsert_streaming_availability over the fake tables, and one ordered log of the
writes. No network, no database, no clock. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import re
import unittest

from bot.supabase_client import ALLOWED_PROVIDERS, SupabaseClient
from tests.test_door_entrances import (ADMITTED, ASKING, ASKING_NOWHERE, IN_CHILE, KNOWN, NOT_CARRIED, QUIET,
                                       REJECTED, START, _counts, _providers, _run_sweep, _SweepDb, _SweepTmdb)
from tests.test_regional_sites import OLD_MOVIE, _ApiError, _Db, _Query, _run_changes, _Tmdb

# Carried names in the US (a subscription) and Mexico (a purchase), a name the app does not carry in
# Chile, and a country outside the curated regions. What an entrance must keep of it: the two carried names.
MIXED = _providers(US=[("flatrate", "Netflix")], CL=[("flatrate", NOT_CARRIED)],
                   MX=[("buy", "Amazon Video")], JP=[("flatrate", "Netflix")])
MIXED_ROWS = {("Netflix", "US", "flatrate"), ("Amazon Video", "MX", "buy")}
# A carried name in Chile only: kept, and not streamable (no US flatrate).
CHILE_ROWS = {("Netflix", "CL", "flatrate")}
TIMEOUT = _ApiError("57014", "canceling statement due to statement timeout")
ENTRANCE_KEYS = ["recorded", "with_platforms", "errors"]


class _OrderedQuery(_Query):
    """The house query, logging every write to the database's one ordered list; a media update can be made to fail."""

    def execute(self):
        upsert, update = self.first("upsert"), self.first("update")
        if update is not None and self.table == "media" and self.db.fail_media_update is not None:
            raise self.db.fail_media_update
        result = super().execute()
        if upsert is not None:
            self.db.events.append(("upsert", self.table))
        elif update is not None:
            row_id = dict(o[1] for o in self.ops if o[0] == "eq").get("id")
            self.db.events.append(("update", self.table, update[1][0], row_id))
        return result


class _Recording:
    """The REAL provider writers over the fake tables, and one ordered log: insert, upserts, updates, stamp."""

    sync_streaming_providers = SupabaseClient.sync_streaming_providers
    upsert_streaming_availability = SupabaseClient.upsert_streaming_availability

    def __init__(self, *, fail_media_update=None, **kw):
        super().__init__(**kw)
        self.events, self.fail_media_update = [], fail_media_update

    def table(self, name):
        return _OrderedQuery(self, name)

    def upsert_media(self, record):
        self.events.append(("insert", record["tmdb_id"]))
        return super().upsert_media(record)

    def update_streaming_last_checked(self, media_id):
        self.events.append(("stamp", media_id))
        super().update_streaming_last_checked(media_id)

    def streaming_rows(self, media_id):
        """Every (provider_name, region, monetization_type) upserted for *media_id*."""
        return {(r["provider_name"], r["region"], r["monetization_type"])
                for table, rows, _ in self.upserts if table == "streaming_availability"
                for r in rows if r["media_id"] == media_id}

    def provider_events(self):
        """The log without the regional and translation upserts the refresh also makes."""
        return [e for e in self.events if e[0] in ("insert", "stamp")
                or e[1] in ("streaming_availability", "media")]


class _EntranceDb(_Recording, _Db):
    pass


class _EntranceSweepDb(_Recording, _SweepDb):
    pass


def _entrance(out: str, prefix: str):
    """The ENTRANCE_PROVIDERS line's key=value pairs, in order, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] ENTRANCE_PROVIDERS (.*)$", out)
    return re.findall(r"(\S+?)=(\S+)", m.group(1)) if m else None


def _sync(payloads, movies=(), tv=(), catalog=None, **kw):
    db = _EntranceDb(catalog=catalog or {}, **kw)
    tmdb = _Tmdb(payloads=payloads, changes={"movie": list(movies), "tv": list(tv)})
    return db, tmdb, _run_changes(db, tmdb)


def _sweep(results, providers=None, media_type="movie", **kw):
    payloads = {f"/{media_type}/{tmdb_id}/watch/providers": body for tmdb_id, body in (providers or {}).items()}
    tmdb = _SweepTmdb(pages={(media_type, 2017, 55): (results, 56)}, genres={18: "Drama"}, payloads=payloads)
    db = _EntranceSweepDb(cursor=dict(START, media_type=media_type), **kw)
    return db, tmdb, _run_sweep(db, tmdb)


def _written(media_id, streamable):
    """The writes an entrance makes for a title with carried names: rows, then the flag, then the stamp."""
    return [("upsert", "streaming_availability"), ("update", "media", {"is_streamable_now": streamable}, media_id),
            ("stamp", media_id)]


class SyncChangesEntranceTest(unittest.TestCase):

    def test_w1_a_title_admitted_on_an_ask_gets_its_providers_from_the_one_detail_call(self):
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": MIXED})}, movies=[900])

        self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])     # ONE request for it
        self.assertEqual(db.streaming_rows("uuid-900"), MIXED_ROWS)
        self.assertTrue({name for name, _, _ in MIXED_ROWS} <= ALLOWED_PROVIDERS)
        self.assertNotIn(NOT_CARRIED, {name for name, _, _ in db.streaming_rows("uuid-900")})
        self.assertEqual(db.provider_events(), [("insert", 900)] + _written("uuid-900", True))
        self.assertEqual(_entrance(out, "CHANGES"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))

    def test_w1_a_carried_name_outside_the_us_is_written_and_the_title_is_not_streamable(self):
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": IN_CHILE})}, movies=[900])

        self.assertEqual(db.streaming_rows("uuid-900"), CHILE_ROWS)
        self.assertEqual(db.provider_events(), [("insert", 900)] + _written("uuid-900", False))

    def test_w2_a_title_admitted_on_its_votes_gets_its_providers_from_the_same_payload(self):
        db, tmdb, out = _sync({"/movie/900": dict(KNOWN, **{"watch/providers": MIXED})}, movies=[900])

        self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])     # the same ONE request
        self.assertEqual(db.streaming_rows("uuid-900"), MIXED_ROWS)
        self.assertEqual(db.provider_events(), [("insert", 900)] + _written("uuid-900", True))
        self.assertEqual(_entrance(out, "CHANGES"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])

    def test_w2_a_title_admitted_on_its_votes_with_nowhere_to_watch_is_stamped_and_writes_no_row(self):
        db, tmdb, out = _sync({"/movie/900": dict(KNOWN, **{"watch/providers": {"results": {}}})}, movies=[900])

        self.assertEqual(db.streaming_rows("uuid-900"), set())
        # As the refresh does: no name kept, so no rows and no flag, and the check is stamped.
        self.assertEqual(db.provider_events(), [("insert", 900), ("stamp", "uuid-900")])
        self.assertEqual(_entrance(out, "CHANGES"), [("recorded", "1"), ("with_platforms", "0"), ("errors", "0")])

    def test_w5_a_rejected_title_writes_nothing(self):
        payloads = {"/movie/901": dict(QUIET, **{"watch/providers": _providers(JP=[("flatrate", "Netflix")])}),
                    "/movie/902": dict(KNOWN, poster_path=None, **{"watch/providers": MIXED}),
                    "/movie/903": dict(QUIET, **{"watch/providers": _providers(CL=[("flatrate", NOT_CARRIED)])}),
                    "/movie/900": dict(KNOWN, **{"watch/providers": MIXED})}
        db, tmdb, out = _sync(payloads, movies=[901, 902, 903, 900])

        for media_id in ("uuid-901", "uuid-902", "uuid-903"):
            self.assertEqual(db.streaming_rows(media_id), set())
            self.assertFalse([e for e in db.events if media_id in e])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected"), ("1", "3"))
        # Positive control: the one admitted in the same run is written.
        self.assertEqual(db.provider_events(), [("insert", 900)] + _written("uuid-900", True))

    def test_w6_a_failed_write_is_the_titles_error_line_and_never_undoes_its_insert(self):
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": MIXED})}, movies=[900],
                              fail_media_update=TIMEOUT)

        self.assertEqual([r["tmdb_id"] for r in db.media], [900])               # still inserted
        lines = [line for line in out.splitlines() if "providers were not written" in line]
        self.assertEqual(lines, ["[CHANGES]   movie/900: inserted, but its providers were not written "
                                 f"{chr(0x2014)} _ApiError: canceling statement due to statement timeout"])
        self.assertEqual(_entrance(out, "CHANGES"), [("recorded", "0"), ("with_platforms", "0"), ("errors", "1")])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "errors"), ("1", "0"))
        self.assertNotIn(("stamp", "uuid-900"), db.events)                     # a failed write is not stamped
        # Control: the same title with nothing failing is recorded, and no error line.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": MIXED})}, movies=[900])
        self.assertNotIn("providers were not written", out)
        self.assertEqual(_entrance(out, "CHANGES"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])

    def test_w7_control_the_refresh_of_an_existing_title_writes_what_it_wrote_before(self):
        catalog = {550: {"id": "uuid-550", "media_type": "movie"}}
        db, tmdb, out = _sync({"/movie/550": dict(OLD_MOVIE, **{"watch/providers": MIXED})}, movies=[550],
                              catalog=catalog)

        self.assertEqual(tmdb.gets, [("/movie/550", "watch/providers,release_dates,translations")])
        self.assertEqual(db.streaming_rows("uuid-550"), MIXED_ROWS)
        events = db.provider_events()
        self.assertEqual([e[:2] for e in events], [("upsert", "streaming_availability"), ("update", "media"),
                                                   ("stamp", "uuid-550")])
        self.assertEqual(events[1][3], "uuid-550")
        update = dict(events[1][2])
        self.assertIsInstance(update.pop("popularity_score"), float)          # its value reads the clock
        self.assertEqual(update, {"tmdb_score": 84, "is_streamable_now": True, "popularity": 40.0,
                                  "vote_count": 30000, "runtime": 139, "status": "Released"})
        self.assertEqual(_counts(out, "CHANGES", "refreshed", "refresh_errors", "new_inserted"), ("1", "0", "0"))


class SweepEntranceTest(unittest.TestCase):

    def test_w3_a_title_admitted_on_an_ask_gets_what_that_one_request_returned(self):
        db, tmdb, out = _sweep([ASKING], providers={903: MIXED})

        self.assertEqual(tmdb.gets, [("/movie/903/watch/providers", None)])  # the ask's request, and no other
        self.assertEqual(db.streaming_rows("uuid-903"), MIXED_ROWS)
        self.assertEqual(db.provider_events(), [("insert", 903)] + _written("uuid-903", True))
        self.assertEqual(_entrance(out, "SWEEP"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_asked", "errors"), ("1", "1", "0"))

    def test_w3_a_show_admitted_on_an_ask_is_written_from_its_own_request(self):
        show = {"id": 907, "name": "Quiet Show", "overview": "About Quiet Show.", "poster_path": "/907.jpg",
                "original_language": "en", "vote_count": 10, "vote_average": 6.5, "popularity": 1.0,
                "first_air_date": "2017-03-01", "genre_ids": [18]}
        db, tmdb, out = _sweep([show], providers={907: IN_CHILE}, media_type="tv")

        self.assertEqual(tmdb.gets, [("/tv/907/watch/providers", None)])
        self.assertEqual(db.streaming_rows("uuid-907"), CHILE_ROWS)
        self.assertEqual(db.provider_events(), [("insert", 907)] + _written("uuid-907", False))

    def test_w4_a_title_admitted_without_asking_gets_nothing_and_costs_no_request(self):
        db, tmdb, out = _sweep([ADMITTED, ASKING], providers={903: MIXED})

        self.assertEqual(db.streaming_rows("uuid-901"), set())
        self.assertFalse([e for e in db.events if "uuid-901" in e])            # no rows, no flag, no stamp
        self.assertIn(("insert", 901), db.events)                              # but it was inserted
        # Positive control: the asking one in the same run is written, and its request is the only one.
        self.assertEqual(tmdb.gets, [("/movie/903/watch/providers", None)])
        self.assertEqual(db.streaming_rows("uuid-903"), MIXED_ROWS)
        self.assertEqual(_entrance(out, "SWEEP"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_asked"), ("2", "1"))

    def test_w5_a_rejected_title_writes_nothing(self):
        db, tmdb, out = _sweep([REJECTED, ASKING_NOWHERE, ASKING], providers={904: {"results": {}}, 903: MIXED})

        for media_id in ("uuid-902", "uuid-904"):
            self.assertEqual(db.streaming_rows(media_id), set())
            self.assertFalse([e for e in db.events if media_id in e])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected"), ("1", "2"))
        # Positive control: the one admitted in the same run is written.
        self.assertEqual(db.provider_events(), [("insert", 903)] + _written("uuid-903", True))

    def test_w6_a_failed_write_is_the_titles_error_line_and_never_undoes_its_insert(self):
        db, tmdb, out = _sweep([ASKING], providers={903: MIXED}, fail_media_update=TIMEOUT)

        self.assertEqual([r["tmdb_id"] for r in db.media], [903])
        lines = [line for line in out.splitlines() if "providers were not written" in line]
        self.assertEqual(lines, ["[SWEEP]   movie/903: inserted, but its providers were not written "
                                 f"{chr(0x2014)} _ApiError: canceling statement due to statement timeout"])
        self.assertEqual(_entrance(out, "SWEEP"), [("recorded", "0"), ("with_platforms", "0"), ("errors", "1")])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "errors"), ("1", "0"))
        self.assertNotIn(("stamp", "uuid-903"), db.events)
        # Control: nothing failing, nothing named.
        db, tmdb, out = _sweep([ASKING], providers={903: MIXED})
        self.assertNotIn("providers were not written", out)
        self.assertEqual(_entrance(out, "SWEEP"), [("recorded", "1"), ("with_platforms", "1"), ("errors", "0")])

    def test_the_line_closes_every_end_of_the_sweep(self):
        for name, db in (("cursor unreadable", _EntranceSweepDb(cursor_error=RuntimeError("bot_state unreachable"))),
                         ("sweep complete", _EntranceSweepDb(cursor={"done": True}))):
            with self.subTest(name):
                out = _run_sweep(db, _SweepTmdb())
                self.assertEqual(_entrance(out, "SWEEP"), [("recorded", "0"), ("with_platforms", "0"),
                                                           ("errors", "0")])
                # Positive control: it follows the SUMMARY line, which keeps its keys.
                self.assertRegex(out, r"(?m)^\[SWEEP\] SUMMARY .*\n\[SWEEP\] ENTRANCE_PROVIDERS ")


if __name__ == "__main__":
    unittest.main()
