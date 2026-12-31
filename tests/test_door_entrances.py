"""
Unit tests for the two entrances that ask the catalogue's door (RUN B5.13 - 0b):

  sync_changes   - a new id from the changes feed: its ONE detail call carries
                   append_to_response=watch/providers, so the door's second step
                   costs no request; a detail that answered WITHOUT the appended
                   key, for a title that must ask, is that title's error
                   (errors), never a rejection;
  coverage_sweep - a discover item: the door's first step on the item itself;
                   only an "ask" costs a request, exactly one
                   (/{media_type}/{id}/watch/providers through tmdb._get, so a
                   failure is the candidate's error, never a rejection).

Both SUMMARY lines say what the door did, right after new_inserted=:
door_rejected in both, door_asked after it in the sweep's three. The refresh of
existing titles in sync_changes, the bare row, and the sweep's cursor are as at
HEAD (55d5d47), written out literally below.

Since B5.13.1 the door counts a provider only when the app carries it (its
name, whole, in supabase_client.ALLOWED_PROVIDERS). The entrances do not change:
they ask the door. Each has one case for it (E2): an asking title whose only
name in Chile is one the app does not carry is a rejection, not an error. And
E9 (B5.13.1 - 0c) runs the sweep across the movie/show boundary in one run, with
the sweep's and the door's `date` swapped for a fixed one: an asking item on
each side, each providers request on its own item's path. E7 also sends a
discover item with no genre_ids key: it enters with no genres, never as an
error (from the sixth read-only review of B5.13.1: item["genre_ids"] in place
of its default passed all 777 tests on b9ffe14).

Fakes only: tests/test_regional_sites.py's (a TMDb client that answers canned
payloads by path and records every _get as (path, append_to_response), the
REAL get_watch_providers over them; a database that records every write),
with the two methods the sweep needs added here. Every main() runs end to end.
No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import ast
import contextlib
import copy
import io
import os
import pathlib
import re
import unittest
from datetime import date
from unittest import mock

from bot import coverage_sweep, filters, sync_changes
from bot.filters import DOOR_ASK, door_verdict
from bot.supabase_client import ALLOWED_PROVIDERS
from tests.test_regional_sites import CATALOG, FAKE_ENV, OLD_MOVIE, _Db, _run_changes, _Tmdb

BOT_DIR = pathlib.Path(__file__).resolve().parent.parent / "bot"
OLD_BAR = ("passes_sync_quality_filter", "SYNC_MIN_VOTE_COUNT", "SYNC_MIN_POPULARITY", "SYNC_RECENCY_DAYS")


def _providers(**regions):
    """A /watch/providers payload: region=[(kind, name), ...]."""
    results = {}
    for region, entries in regions.items():
        for kind, name in entries:
            results.setdefault(region, {}).setdefault(kind, []).append({"provider_name": name, "provider_id": 8})
    return {"results": results}


# Detail payloads (sync_changes). KNOWN is admitted on its votes; QUIET has to ask (10 votes,
# popularity 1, released in 2010: no clause of the first step whatever today is).
KNOWN = {"title": "Known Film", "overview": "An overview.", "poster_path": "/k.jpg", "original_language": "en",
         "vote_count": 60, "vote_average": 7.1, "popularity": 1.0, "release_date": "2010-05-01",
         "status": "Released", "imdb_id": "tt0000900", "genres": [{"id": 18, "name": "Drama"}]}
QUIET = {"title": "Quiet Film", "overview": "Quiet.", "poster_path": "/q.jpg", "original_language": "en",
         "vote_count": 10, "vote_average": 6.0, "popularity": 1.0, "release_date": "2010-05-01",
         "status": "Released", "imdb_id": "tt0000902", "genres": []}
# A show that has to ask, as TMDb's /tv detail sends it (its title under `name`, its date under first_air_date).
QUIET_SHOW = {"name": "Quiet Show", "overview": "Quiet.", "poster_path": "/qs.jpg", "original_language": "en",
              "vote_count": 10, "vote_average": 6.0, "popularity": 1.0, "first_air_date": "2010-05-01",
              "status": "Returning Series", "genres": []}
IN_CHILE = _providers(CL=[("flatrate", "Netflix")])
IN_SAUDI_ARABIA = _providers(SA=[("flatrate", "Netflix")])
# B5.13.1: a name counts only when the app carries it (supabase_client.ALLOWED_PROVIDERS). A store in
# Chile the app does not carry, and nothing else anywhere.
NOT_CARRIED = "Claro video"
ELSEWHERE_IN_CHILE = _providers(CL=[("flatrate", NOT_CARRIED)])

# What HEAD (55d5d47) hands upsert_media for KNOWN as new id 900, field for field.
KNOWN_ROW = {"tmdb_id": 900, "title": "Known Film", "overview": "An overview.", "poster_path": "/k.jpg",
             "media_type": "movie", "release_date": "2010-05-01", "status": "Released",
             "original_language": "en", "tmdb_score": 71, "genres": ["Drama"], "imdb_id": "tt0000900",
             "popularity": 1.0, "vote_count": 60, "is_in_theatres": False, "is_streamable_now": False}

CHANGES_KEYS = ["checked", "skipped_existing", "new_inserted", "door_rejected", "errors", "refreshed",
                "refresh_missing", "refresh_errors", "refresh_type_mismatches", "refresh_cap_dropped",
                "release_date_rows", "certification_rows", "regional_errors", "translation_rows",
                "translation_errors", "translation_payload_missing"]
SWEEP_KEYS = ["cursor", "checked", "skipped_existing", "new_inserted", "door_rejected", "door_asked", "errors",
              "slices_remaining"]


def _summary(out: str, prefix: str):
    """The SUMMARY line's key=value pairs, in order, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] SUMMARY (.*)$", out)
    return re.findall(r"(\S+?)=(\S+)", m.group(1)) if m else None


def _counts(out: str, prefix: str, *keys):
    pairs = dict(_summary(out, prefix) or [])
    return tuple(pairs.get(k) for k in keys)


# -- sync_changes ------------------------------------------------------------

def _sync(payloads, movies=(), tv=(), catalog=None):
    db = _Db(catalog=catalog or {})
    tmdb = _Tmdb(payloads=payloads, changes={"movie": list(movies), "tv": list(tv)})
    return db, tmdb, _run_changes(db, tmdb)


class SyncChangesDoorTest(unittest.TestCase):

    def test_e1_a_new_id_costs_one_request_with_watch_providers_appended(self):
        for name, payload in (("admitted on the item", dict(KNOWN, **{"watch/providers": {"results": {}}})),
                              ("asks and has a provider", dict(QUIET, **{"watch/providers": IN_CHILE})),
                              ("asks without the key", QUIET)):
            with self.subTest(name):
                db, tmdb, out = _sync({"/movie/900": payload}, movies=[900])
                self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])

    def test_e1_a_new_show_costs_one_request_on_its_own_path(self):
        db, tmdb, out = _sync({"/tv/900": dict(QUIET_SHOW, **{"watch/providers": IN_CHILE})}, tv=[900])
        self.assertEqual(tmdb.gets, [("/tv/900", "watch/providers")])      # never the movie path
        # Positive control: the show asked, was admitted on Chile and went in as a show.
        self.assertEqual([(r["tmdb_id"], r["media_type"], r["title"]) for r in db.media], [(900, "tv", "Quiet Show")])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))

    def test_e2_a_null_watch_providers_is_an_error_and_an_empty_answer_a_rejection(self):
        # The key with a null: not an answer, so the title's error, and no second fetch.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": None})}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "0", "1"))
        self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])
        self.assertIn("[CHANGES]   movie/900: the detail answered without watch/providers; "
                      "counted in errors, not as a rejection.", out)
        # Control: TMDb's own answer for nowhere to watch is an answer, so a rejection, still one request.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": {"results": {}}})}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "1", "0"))
        self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])

    def test_e2_a_title_that_must_ask_is_admitted_on_a_provider_in_the_doors_countries_only(self):
        # Inserted: a subscription in Chile.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": IN_CHILE})}, movies=[900])
        self.assertEqual([r["tmdb_id"] for r in db.media], [900])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))
        # Not inserted: the same title, its only provider in a country the app does not show.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": IN_SAUDI_ARABIA})}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "1", "0"))
        # A detail without the appended key, for that title: an error, not a rejection, and no second fetch.
        db, tmdb, out = _sync({"/movie/900": QUIET}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "0", "1"))
        self.assertEqual(len(tmdb.gets), 1)
        # Control: a title admitted on the item alone needs no key at all.
        db, tmdb, out = _sync({"/movie/900": KNOWN}, movies=[900])
        self.assertEqual([r["tmdb_id"] for r in db.media], [900])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))

    def test_e2_a_title_that_must_ask_is_not_admitted_on_a_name_the_app_does_not_carry(self):
        self.assertNotIn(NOT_CARRIED, ALLOWED_PROVIDERS)
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": ELSEWHERE_IN_CHILE})}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "1", "0"))
        self.assertEqual(tmdb.gets, [("/movie/900", "watch/providers")])  # still one request
        # Control: the same title with a name the app carries, in the same country, goes in.
        db, tmdb, out = _sync({"/movie/900": dict(QUIET, **{"watch/providers": IN_CHILE})}, movies=[900])
        self.assertEqual([r["tmdb_id"] for r in db.media], [900])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))

    def test_e2_the_first_step_rejects_before_any_provider(self):
        no_poster = dict(KNOWN, poster_path=None, **{"watch/providers": IN_CHILE})
        db, tmdb, out = _sync({"/movie/900": no_poster}, movies=[900])
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "CHANGES", "new_inserted", "door_rejected", "errors"), ("0", "1", "0"))

    def test_e3_an_existing_id_is_refreshed_with_the_same_requests_as_before(self):
        db, tmdb, out = _sync({"/movie/550": OLD_MOVIE}, movies=[550], catalog=CATALOG)
        self.assertEqual(tmdb.gets, [("/movie/550", "watch/providers,release_dates,translations")])
        self.assertEqual(len(db.media_updates("uuid-550")), 1)
        self.assertIn(("last_checked", "uuid-550"), db.calls)
        self.assertEqual(db.media, [])                                      # no bare insert for it
        self.assertEqual(_counts(out, "CHANGES", "refreshed", "door_rejected"), ("1", "0"))

    def test_e7_the_bare_row_is_the_one_head_builds(self):
        db, tmdb, out = _sync({"/movie/900": dict(KNOWN, **{"watch/providers": IN_CHILE})}, movies=[900])
        self.assertEqual(db.media, [KNOWN_ROW])
        self.assertIn(f"[CHANGES]   movie/900: inserted bare row {chr(0x2014)} 'Known Film'", out)


# -- coverage_sweep ----------------------------------------------------------

class _SweepTmdb(_Tmdb):
    """The house TMDb fake plus discover_page: pages by (media_type, year, page) -> (results, total_pages)."""

    def __init__(self, pages=None, genres=None, **kw):
        super().__init__(**kw)
        self.pages = dict(pages or {})
        self.genres = dict(genres or {})
        self.discovered, self.genre_calls = [], []

    def discover_page(self, media_type, year, page):
        self.discovered.append((media_type, year, page))
        results, total = self.pages.get((media_type, year, page), ([], 1))
        return copy.deepcopy(results), total

    def get_genre_map(self, media_type):
        self.genre_calls.append(media_type)
        return dict(self.genres)


class _SweepDb(_Db):
    """The house database fake plus the sweep's cursor and its existence check."""

    def __init__(self, cursor=None, cursor_error=None, existing=(), **kw):
        super().__init__(**kw)
        self.cursor, self.cursor_error, self.existing = cursor, cursor_error, set(existing)
        self.cursors_written = []

    def get_bot_state(self, key):
        if self.cursor_error is not None:
            raise self.cursor_error
        return copy.deepcopy(self.cursor)

    def set_bot_state(self, key, value):
        self.cursors_written.append((key, copy.deepcopy(value)))

    def get_media_ids_by_tmdb_ids(self, tmdb_ids):
        return {i: f"uuid-{i}" for i in tmdb_ids if i in self.existing}


def _run_sweep(db, tmdb, pages=1) -> str:
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(coverage_sweep.sys, "argv", ["coverage_sweep", f"--pages={pages}"]), \
            mock.patch.object(coverage_sweep, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(coverage_sweep, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        coverage_sweep.main()
    return out.getvalue()


def _discover(tmdb_id, title, **kw):
    item = {"id": tmdb_id, "title": title, "overview": f"About {title}.", "poster_path": f"/{tmdb_id}.jpg",
            "original_language": "en", "vote_count": 10, "vote_average": 6.5, "popularity": 1.0,
            "release_date": "2017-03-01", "genre_ids": [18], "adult": False}
    item.update(kw)
    return item


ADMITTED = _discover(901, "Known Sweep", vote_count=60)       # admitted on its votes
REJECTED = _discover(902, "No Poster", poster_path=None, vote_count=500)
ASKING = _discover(903, "Quiet Sweep")                         # 10 votes, popularity 1, 2017: asks
ASKING_NOWHERE = _discover(904, "Quiet Nowhere")
EXISTING = _discover(950, "Already Here", vote_count=999)
START = {"media_type": "movie", "year": 2017, "page": 55}

# What HEAD (55d5d47) hands upsert_media for ADMITTED and ASKING, field for field.
ADMITTED_ROW = {"tmdb_id": 901, "title": "Known Sweep", "overview": "About Known Sweep.", "poster_path": "/901.jpg",
                "media_type": "movie", "release_date": "2017-03-01", "status": None, "original_language": "en",
                "tmdb_score": 65, "genres": ["Drama"], "imdb_id": None, "popularity": 1.0, "vote_count": 60,
                "is_in_theatres": False, "is_streamable_now": False}
ASKING_ROW = dict(ADMITTED_ROW, tmdb_id=903, title="Quiet Sweep", overview="About Quiet Sweep.",
                  poster_path="/903.jpg", vote_count=10)


def _sweep(results, providers=None, fail=(), existing=(), total_pages=56):
    payloads = {f"/movie/{tmdb_id}/watch/providers": body for tmdb_id, body in (providers or {}).items()}
    tmdb = _SweepTmdb(pages={("movie", 2017, 55): (results, total_pages)}, genres={18: "Drama"},
                      payloads=payloads, fail=set(fail))
    db = _SweepDb(cursor=START, existing=existing)
    return db, tmdb, _run_sweep(db, tmdb)


class CoverageSweepDoorTest(unittest.TestCase):

    def test_e4_only_an_asking_item_costs_a_request_and_exactly_one(self):
        db, tmdb, out = _sweep([ADMITTED, REJECTED, ASKING], providers={903: IN_CHILE})
        self.assertEqual(tmdb.gets, [("/movie/903/watch/providers", None)])
        self.assertEqual(sorted(r["tmdb_id"] for r in db.media), [901, 903])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("2", "1", "1", "0"))
        # Control: a page of items the first step decides costs no request at all.
        db, tmdb, out = _sweep([ADMITTED, REJECTED])
        self.assertEqual(tmdb.gets, [])
        self.assertEqual(_counts(out, "SWEEP", "door_asked"), ("0",))

    def test_e4_a_show_that_asks_costs_one_request_on_its_own_path(self):
        show = {"id": 907, "name": "Quiet Show", "overview": "About Quiet Show.", "poster_path": "/907.jpg",
                "original_language": "en", "vote_count": 10, "vote_average": 6.5, "popularity": 1.0,
                "first_air_date": "2017-03-01", "genre_ids": [18]}
        tmdb = _SweepTmdb(pages={("tv", 2017, 55): ([show], 56)}, genres={18: "Drama"},
                          payloads={"/tv/907/watch/providers": IN_CHILE})
        db = _SweepDb(cursor={"media_type": "tv", "year": 2017, "page": 55})
        out = _run_sweep(db, tmdb)
        self.assertEqual(tmdb.gets, [("/tv/907/watch/providers", None)])    # never the movie path
        # Positive control: the show asked, was admitted on Chile and went in as a show.
        self.assertEqual([(r["tmdb_id"], r["media_type"], r["title"]) for r in db.media], [(907, "tv", "Quiet Show")])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("1", "0", "1", "0"))

    def test_e5_a_failed_providers_fetch_is_an_error_never_a_rejection(self):
        db, tmdb, out = _sweep([ASKING], fail={"/movie/903/watch/providers"})
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("0", "0", "1", "1"))
        self.assertIn("[SWEEP]   movie/903: processing failed", out)
        # Controls: the same item whose fetch answers nowhere-to-watch is a rejection, and with Chile an insert.
        db, tmdb, out = _sweep([ASKING], providers={903: {"results": {}}})
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "errors"), ("0", "1", "0"))
        db, tmdb, out = _sweep([ASKING], providers={903: IN_CHILE})
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "errors"), ("1", "0", "0"))

    def test_e2_an_asking_item_is_not_admitted_on_a_name_the_app_does_not_carry(self):
        self.assertNotIn(NOT_CARRIED, ALLOWED_PROVIDERS)
        db, tmdb, out = _sweep([ASKING], providers={903: ELSEWHERE_IN_CHILE})
        self.assertEqual(db.media, [])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("0", "1", "1", "0"))
        self.assertEqual(tmdb.gets, [("/movie/903/watch/providers", None)])  # one request, as any ask
        # Control: the same item with a name the app carries, in the same country, goes in.
        db, tmdb, out = _sweep([ASKING], providers={903: IN_CHILE})
        self.assertEqual([r["tmdb_id"] for r in db.media], [903])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("1", "0", "1", "0"))

    def test_e6_the_cursor_written_at_the_end_is_the_one_head_writes(self):
        pages = {("movie", 2017, 55): ([ADMITTED, REJECTED, ASKING, ASKING_NOWHERE], 56),
                 ("movie", 2017, 56): ([_discover(905, "Last Page")], 56),
                 ("movie", 2016, 1): ([_discover(906, "Year Before", vote_count=70)], 1)}
        tmdb = _SweepTmdb(pages=pages, genres={18: "Drama"},
                          payloads={"/movie/903/watch/providers": IN_CHILE}, fail={"/movie/904/watch/providers"})
        db = _SweepDb(cursor=START)
        out = _run_sweep(db, tmdb, pages=3)
        self.assertEqual(tmdb.discovered, [("movie", 2017, 55), ("movie", 2017, 56), ("movie", 2016, 1)])
        self.assertEqual(db.cursors_written, [("discover_cursor", {"media_type": "movie", "year": 2015, "page": 1})])
        self.assertRegex(out, r"(?m)^\[SWEEP\] SUMMARY cursor=movie/2015/1 checked=6 skipped_existing=0 ")

    def test_e7_the_bare_row_is_the_one_head_builds(self):
        db, tmdb, out = _sweep([ADMITTED, ASKING], providers={903: IN_CHILE})
        self.assertEqual(db.media, [ADMITTED_ROW, ASKING_ROW])

    def test_e7_an_item_without_genre_ids_enters_with_no_genres(self):
        bare = {key: value for key, value in ADMITTED.items() if key != "genre_ids"}
        db, tmdb, out = _sweep([bare])
        self.assertEqual(db.media, [dict(ADMITTED_ROW, genres=[])])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "errors"), ("1", "0"))
        # Control: the same item with its genre_ids enters with their names.
        self.assertIn("genre_ids", ADMITTED)
        db, tmdb, out = _sweep([ADMITTED])
        self.assertEqual(db.media, [ADMITTED_ROW])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "errors"), ("1", "0"))


def _fixed_date(day: date):
    """A `date` whose today() is *day*: swapped into a module so that a test never reads the clock."""
    class _Fixed(date):
        @classmethod
        def today(cls):
            return cls(day.year, day.month, day.day)
    return _Fixed


class _TypedGenresTmdb(_SweepTmdb):
    """The sweep's fake with TMDb's two genre lists, one per type: TMDb numbers them apart (28 is a movie's
    Action, 10759 a show's Action & Adventure), so a map read for the wrong type names nothing."""

    def __init__(self, genres_by_type, **kw):
        super().__init__(**kw)
        self.genres_by_type = genres_by_type

    def get_genre_map(self, media_type):
        self.genre_calls.append(media_type)
        return dict(self.genres_by_type[media_type])


class SweepCrossingTest(unittest.TestCase):
    """B5.13.1 - 0c: one run that walks the last movie page and then the first show page. The candidates are
    asked after the walk, when the walk's own media type is already "tv": each providers request must still
    go to its own item's path, and (0c.2, from the read-only review) each item's genres must still be read
    from its own type's list; (0c.3, from the second review) each item also carries an id of the other
    type, which names nothing in its own list and is dropped; (0c.4, from the third) the movie's foreign id
    comes first and its own follow, so the walk over the ids goes on past an id it drops and keeps every one
    it knows; (0c.5, from the fourth) the movie's own three are in neither name nor id order, so a walk that
    sorts them, or keeps only two, is told apart; (0c.6, from the fifth) in neither direction of either, so
    a walk that sorts them backwards, or reverses them, is told apart too."""

    TODAY = date(2026, 12, 15)

    def test_e9_a_run_that_crosses_from_movies_to_shows_asks_each_item_on_its_own_path(self):
        movie = _discover(908, "Quiet Silent Film", release_date="1900-06-01", genre_ids=[10759, 18, 10749, 28])
        show = {"id": 909, "name": "Quiet New Show", "overview": "About Quiet New Show.", "poster_path": "/909.jpg",
                "original_language": "en", "vote_count": 10, "vote_average": 6.5, "popularity": 1.0,
                "first_air_date": "2026-03-01", "genre_ids": [10759, 28]}
        pages = {("movie", coverage_sweep.MIN_YEAR, 1): ([movie], 1),       # the last movie page there is
                 ("tv", self.TODAY.year, 1): ([show], 5)}
        tmdb = _TypedGenresTmdb(genres_by_type={"movie": {28: "Action", 18: "Drama", 10749: "Romance"},
                                                "tv": {10759: "Action & Adventure"}},
                                pages=pages,
                                payloads={"/movie/908/watch/providers": IN_CHILE, "/tv/909/watch/providers": IN_CHILE})
        db = _SweepDb(cursor={"media_type": "movie", "year": coverage_sweep.MIN_YEAR, "page": 1})
        fixed = _fixed_date(self.TODAY)
        with mock.patch.object(coverage_sweep, "date", fixed), mock.patch.object(filters, "date", fixed):
            # Both items ask: the door's first step decides neither.
            self.assertEqual((door_verdict(movie), door_verdict(show)), (DOOR_ASK, DOOR_ASK))
            out = _run_sweep(db, tmdb, pages=2)

        # The walk crossed: the last movie page, then the first show page of the fixed year.
        self.assertEqual(tmdb.discovered, [("movie", coverage_sweep.MIN_YEAR, 1), ("tv", 2026, 1)])
        self.assertEqual(db.cursors_written, [("discover_cursor", {"media_type": "tv", "year": 2026, "page": 2})])
        # Each providers request went to its own item's path, the movie's included.
        self.assertEqual(tmdb.gets, [("/movie/908/watch/providers", None), ("/tv/909/watch/providers", None)])
        # Positive control: both were admitted on Chile and went in, each as its own type.
        self.assertEqual([(r["tmdb_id"], r["media_type"], r["title"]) for r in db.media],
                         [(908, "movie", "Quiet Silent Film"), (909, "tv", "Quiet New Show")])
        self.assertEqual(_counts(out, "SWEEP", "new_inserted", "door_rejected", "door_asked", "errors"),
                         ("2", "0", "2", "0"))
        # Each item's genres come from its own type's list: the other type's id it carries names nothing there
        # and is dropped, never written as a null, wherever it sits, and every id the list knows is kept, in
        # the item's order. Each type's list is asked for, movie then tv (the run's memo of the two is not
        # pinned here: one item a type asks the same either way).
        self.assertEqual([(r["tmdb_id"], r["genres"]) for r in db.media],
                         [(908, ["Drama", "Romance", "Action"]), (909, ["Action & Adventure"])])
        self.assertEqual(tmdb.genre_calls, ["movie", "tv"])
        # Premise of the fixture, not a check of the code: the two lists share no id; the movie's first id is
        # the show list's and three of its own follow, in neither name nor id order, forwards or backwards; the
        # show's own id comes first and the movie list's last.
        movie_ids, tv_ids = set(tmdb.genres_by_type["movie"]), set(tmdb.genres_by_type["tv"])
        self.assertEqual(movie_ids & tv_ids, set())
        self.assertEqual([g in tv_ids for g in movie["genre_ids"]], [True, False, False, False])
        self.assertEqual([g in movie_ids for g in movie["genre_ids"]], [False, True, True, True])
        own = [g for g in movie["genre_ids"] if g in movie_ids]
        own_names = [tmdb.genres_by_type["movie"][g] for g in own]
        for reverse in (False, True):
            self.assertNotEqual(own, sorted(own, reverse=reverse))
            self.assertNotEqual(own_names, sorted(own_names, reverse=reverse))
            self.assertNotEqual(own_names, [tmdb.genres_by_type["movie"][g] for g in sorted(own, reverse=reverse)])
        self.assertNotEqual(own_names, own_names[::-1])
        self.assertEqual([g in tv_ids for g in show["genre_ids"]], [True, False])
        self.assertEqual([g in movie_ids for g in show["genre_ids"]], [False, True])


# -- E8: the SUMMARY lines ---------------------------------------------------

class SummaryTest(unittest.TestCase):

    def test_e8_sync_changes_summary_carries_door_rejected_right_after_new_inserted(self):
        payloads = {"/movie/900": KNOWN, "/movie/902": dict(QUIET, **{"watch/providers": IN_SAUDI_ARABIA}),
                    "/movie/550": OLD_MOVIE}
        db, tmdb, out = _sync(payloads, movies=[900, 902, 550], catalog=CATALOG)
        pairs = _summary(out, "CHANGES")
        self.assertIsNotNone(pairs, out)
        self.assertEqual([k for k, _ in pairs], CHANGES_KEYS)
        self.assertEqual(dict(pairs)["new_inserted"], "1")
        self.assertEqual(dict(pairs)["door_rejected"], "1")
        self.assertEqual(dict(pairs)["refreshed"], "1")                      # control: the refresh's count

    def test_e8_the_sweeps_three_summary_lines_carry_door_rejected_and_door_asked(self):
        # The normal end of a run.
        db, tmdb, out = _sweep([ADMITTED, REJECTED, ASKING, ASKING_NOWHERE, EXISTING],
                               providers={903: IN_CHILE, 904: {"results": {}}}, existing={950})
        pairs = _summary(out, "SWEEP")
        self.assertIsNotNone(pairs, out)
        self.assertEqual([k for k, _ in pairs], SWEEP_KEYS)
        self.assertEqual(dict(pairs), dict(dict(pairs), cursor="movie/2017/56", checked="5", skipped_existing="1",
                                           new_inserted="2", door_rejected="2", door_asked="2", errors="0"))
        # A cursor that cannot be read.
        out = _run_sweep(_SweepDb(cursor_error=RuntimeError("bot_state unreachable")), _SweepTmdb())
        self.assertIn("[SWEEP] SUMMARY cursor=unknown checked=0 skipped_existing=0 new_inserted=0 door_rejected=0 "
                      "door_asked=0 errors=1 slices_remaining=unknown\n", out)
        # A sweep already complete.
        out = _run_sweep(_SweepDb(cursor={"done": True}), _SweepTmdb())
        self.assertIn("[SWEEP] SUMMARY cursor=done checked=0 skipped_existing=0 new_inserted=0 door_rejected=0 "
                      "door_asked=0 errors=0 slices_remaining=0\n", out)


# -- the old bar: kept, and called by nothing in bot/ -------------------------

def _old_bar_references(path: pathlib.Path) -> list[str]:
    """Every code reference (a name, an attribute, an import) to the old bar or its constants; strings are not code."""
    found = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Name) and node.id in OLD_BAR:
            found.append(f"{path.name}:{node.lineno}:{node.id}")
        elif isinstance(node, ast.Attribute) and node.attr in OLD_BAR:
            found.append(f"{path.name}:{node.lineno}:{node.attr}")
        elif isinstance(node, ast.ImportFrom):
            found += [f"{path.name}:{node.lineno}:import {a.name}" for a in node.names if a.name in OLD_BAR]
        elif isinstance(node, ast.FunctionDef) and node.name in OLD_BAR:
            found.append(f"{path.name}:{node.lineno}:def {node.name}")
    return found


class OldBarTest(unittest.TestCase):

    def test_nothing_in_bot_calls_the_old_bar_or_its_constants(self):
        outside = [ref for path in sorted(BOT_DIR.glob("*.py")) if path.name != "filters.py"
                   for ref in _old_bar_references(path)]
        self.assertEqual(outside, [])
        # Positive control: the scan sees the old bar where it still lives.
        inside = _old_bar_references(BOT_DIR / "filters.py")
        self.assertTrue(any(ref.endswith(":def passes_sync_quality_filter") for ref in inside), inside)
        self.assertTrue(all(any(ref.endswith(name) for ref in inside) for name in OLD_BAR), inside)


if __name__ == "__main__":
    unittest.main()
