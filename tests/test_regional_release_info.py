"""
Unit tests for the eight countries' release dates and certifications (RUN B5.11 · 0a).

bot/tmdb.py parses them from a payload the bot already fetches, with two pure
functions over TMDb's release_dates (a movie) or content_ratings (a show):
  regional_release_dates  — per country of CURATED_REGIONS and per TMDb release
                            type 1..6, the EARLIEST date, YYYY-MM-DD cut from the
                            ISO timestamp; any other type, an empty or unparsable
                            date is skipped, and a country with nothing left is absent;
  regional_certifications — a movie's first non-empty certification per country, in
                            TMDb's order, stripped; a show's rating, stripped and
                            non-empty: get_certification's own rule, so the parsed
                            «US» equals its answer for the same payload.
It also fetches the payload for one title (get_regional_payload, one request).

bot/supabase_client.py writes them: upsert_release_dates and upsert_certifications
(rows deduped by the table's key, updated_at now, on_conflict its primary key,
never a delete; an empty dict writes nothing and makes no request), and
write_regional_info, the one call the four sites make.

Fakes only: a client that records every table call. No network, no database.
Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import inspect
import types
import unittest
from datetime import datetime, timezone
from unittest import mock

from bot import supabase_client
from bot.supabase_client import (CERTIFICATIONS_TABLE, REGIONS_MIGRATION, RELEASE_DATES_TABLE, SupabaseClient,
                                 is_missing_table, regional_failure, write_regional_info)
from bot.tmdb import (CURATED_REGIONS, RELEASE_TYPES, TmdbClient, regional_append, regional_certifications,
                      regional_release_dates)

T = "T00:00:00.000Z"   # TMDb's ISO timestamps carry a time; the date is the first ten characters


def _country(region, *entries) -> dict:
    """One country of /movie/{id}/release_dates, as TMDb sends it."""
    return {"iso_3166_1": region, "release_dates": list(entries)}


def _release(kind, when, certification="") -> dict:
    return {"certification": certification, "descriptors": [], "iso_639_1": "", "note": "",
            "release_date": when, "type": kind}


def _rating(region, rating) -> dict:
    """One country of /tv/{id}/content_ratings, as TMDb sends it."""
    return {"descriptors": [], "iso_3166_1": region, "rating": rating}


def _movie(*countries) -> dict:
    return {"id": 550, "results": list(countries)}


def _show(*ratings) -> dict:
    return {"id": 1399, "results": list(ratings)}


class _ApiError(Exception):
    """What postgrest raises: a code and a message."""

    def __init__(self, code, message="boom"):
        super().__init__(message)
        self.code, self.message = code, message


class _Table:
    def __init__(self, client, name):
        self.client, self.name = client, name

    def upsert(self, rows, **kwargs):
        self.client.calls.append((self.name, "upsert", rows, kwargs))
        return self

    def delete(self):
        self.client.calls.append((self.name, "delete", None, {}))
        return self

    def execute(self):
        if self.client.error is not None:
            raise self.client.error
        return types.SimpleNamespace(data=[])


class _Client:
    """The raw supabase client: every table() it is asked for, every write sent."""

    def __init__(self, error=None):
        self.calls, self.tables, self.error = [], [], error

    def table(self, name):
        self.tables.append(name)
        return _Table(self, name)


def _db(error=None) -> SupabaseClient:
    db = SupabaseClient.__new__(SupabaseClient)   # no create_client: nothing real is built
    db.client = _Client(error)
    return db


# ── regional_release_dates ────────────────────────────────────────────────

class ReleaseDatesTest(unittest.TestCase):

    def test_r1_two_theatrical_dates_in_one_country_keep_the_earlier(self):
        later_first = _movie(_country("MX", _release(3, "2021-10-28" + T), _release(3, "2021-10-21" + T)))
        self.assertEqual(regional_release_dates(later_first), {"MX": {3: "2021-10-21"}})
        # TMDb's order does not decide: the earlier listed first is kept too.
        earlier_first = _movie(_country("MX", _release(3, "2021-10-21" + T), _release(3, "2021-10-28" + T)))
        self.assertEqual(regional_release_dates(earlier_first), {"MX": {3: "2021-10-21"}})
        # Control: each type keeps its own earliest, and a country listed twice is one country.
        two_types = _movie(_country("MX", _release(4, "2022-01-05" + T), _release(3, "2021-10-28" + T)),
                           _country("MX", _release(4, "2021-12-30" + T)))
        self.assertEqual(regional_release_dates(two_types), {"MX": {3: "2021-10-28", 4: "2021-12-30"}})

    def test_r2_types_outside_1_to_6_and_empty_or_malformed_dates_are_skipped(self):
        payload = _movie(_country(
            "US",
            _release(0, "2020-01-01" + T), _release(7, "2020-01-02" + T),       # types outside 1..6
            _release("3", "2020-01-03" + T), _release(True, "2020-01-04" + T),  # not a TMDb type at all
            _release(None, "2020-01-05" + T),
            _release(3, ""), _release(2, None),                                  # empty dates
            _release(5, "not a date"), _release(6, "2021-13-40" + T), _release(1, "21-06-01"),  # malformed
            _release(4, "2021-06-01" + T),                                       # the one good entry
        ))
        self.assertEqual(regional_release_dates(payload), {"US": {4: "2021-06-01"}})
        # Positive control: every type 1..6 is kept, and a bare date is read as well as a timestamp.
        every_type = _movie(_country("BR", *[_release(k, f"2021-0{k}-15" + T) for k in range(1, 6)],
                                     _release(6, "2021-06-15")))
        self.assertEqual(regional_release_dates(every_type), {"BR": {k: f"2021-0{k}-15" for k in range(1, 7)}})
        self.assertEqual(RELEASE_TYPES, (1, 2, 3, 4, 5, 6))

    def test_r3_a_country_outside_the_eight_is_ignored_and_one_without_entries_is_absent(self):
        payload = _movie(
            _country("JP", _release(3, "2021-01-01" + T)),
            _country("KR", _release(3, "2021-01-02" + T)),
            _country("BR"),                                   # no entries
            _country("AR", _release(9, "2021-01-03" + T)),    # only entries that are skipped
            _country("es", _release(3, "2021-01-05" + T)),    # never one of the eight: lowercase,
            _country("ESP", _release(3, "2021-01-06" + T)),   # three letters,
            _country(None, _release(3, "2021-01-07" + T)),    # or none
            _country("ES", _release(3, "2021-01-04" + T)),
        )
        self.assertEqual(regional_release_dates(payload), {"ES": {3: "2021-01-04"}})
        # Positive control: the eighteen are the curated regions, and a narrower tuple narrows the answer.
        self.assertEqual(CURATED_REGIONS, ("US", "MX", "BR", "AR", "CL", "CO", "PE", "ES",
                                           "GB", "IE", "FR", "DE", "IT", "PT", "NL", "SA", "CA", "AU"))
        both = _movie(_country("US", _release(3, "2021-01-01" + T)), _country("ES", _release(3, "2021-01-04" + T)))
        self.assertEqual(regional_release_dates(both, regions=("US",)), {"US": {3: "2021-01-01"}})
        # An empty or absent payload is nothing; so is a show's content_ratings (no release dates in it).
        for empty in (None, {}, {"results": []}, {"results": None}, _show(_rating("US", "TV-MA"))):
            with self.subTest(empty=empty):
                self.assertEqual(regional_release_dates(empty), {})


# ── regional_certifications ───────────────────────────────────────────────

class CertificationsTest(unittest.TestCase):

    def test_r4_a_movies_first_non_empty_certification_per_country_a_blank_skipped(self):
        payload = _movie(
            _country("US", _release(1, "2021-09-03" + T, ""), _release(3, "2021-10-22" + T, " PG-13 "),
                     _release(4, "2021-11-01" + T, "R")),
            _country("ES", _release(3, "2021-09-17" + T, "   ")),   # blank only: absent
            _country("MX", _release(3, "2021-10-21" + T, "B")),
            _country("JP", _release(3, "2021-09-15" + T, "12")),    # not a curated region
        )
        self.assertEqual(regional_certifications(payload, "movie"), {"US": "PG-13", "MX": "B"})
        # A country listed twice is read on: the first non-empty of all its entries, in TMDb's order.
        twice = _movie(_country("BR", _release(3, "2021-10-21" + T, "")), _country("BR", _release(4, "x", "14")))
        self.assertEqual(regional_certifications(twice, "movie"), {"BR": "14"})

    def test_r5_a_shows_rating_per_country(self):
        payload = _show(_rating("US", "TV-MA"), _rating("BR", " 16 "), _rating("AR", ""), _rating("CL", "   "),
                        _rating("NZ", "16"))
        self.assertEqual(regional_certifications(payload, "tv"), {"US": "TV-MA", "BR": "16"})
        # Control: the same payload read as a movie has no release_dates entries, so no certification.
        self.assertEqual(regional_certifications(payload, "movie"), {})
        for empty in (None, {}, {"results": None}):
            with self.subTest(empty=empty):
                self.assertEqual(regional_certifications(empty, "tv"), {})

    def test_r6_control_the_parsed_us_equals_get_certification(self):
        tmdb = TmdbClient(api_key="fake-tmdb-key")
        movies = [
            _movie(_country("US", _release(1, "a", ""), _release(3, "b", " PG-13 "), _release(4, "c", "R"))),
            _movie(_country("US", _release(3, "b", "")), _country("US", _release(4, "c", "R"))),
            _movie(_country("US", _release(3, "b", "  "))),
            _movie(_country("MX", _release(3, "b", "B"))),
            {},
        ]
        shows = [
            _show(_rating("US", " TV-14 ")),
            _show(_rating("US", ""), _rating("US", "TV-MA")),   # get_certification decides on a country's first block
            _show(_rating("BR", "16")),
            {},
        ]
        # The guard records instead of raising: get_certification's own `except Exception` would swallow a raise.
        with mock.patch.object(tmdb, "_get") as get:
            for payload in movies:
                with self.subTest(movie=payload):
                    self.assertEqual(regional_certifications(payload, "movie").get("US"),
                                     tmdb.get_certification(tmdb_id=550, media_type="movie", data=payload))
            for payload in shows:
                with self.subTest(show=payload):
                    self.assertEqual(regional_certifications(payload, "tv").get("US"),
                                     tmdb.get_certification(tmdb_id=1399, media_type="tv", data=payload))
            # Positive control: the cases are not all None on both sides.
            self.assertEqual(tmdb.get_certification(tmdb_id=550, media_type="movie", data=movies[0]), "PG-13")
            self.assertEqual(tmdb.get_certification(tmdb_id=550, media_type="movie", data=movies[1]), "R")
            self.assertEqual(tmdb.get_certification(tmdb_id=1399, media_type="tv", data=shows[0]), "TV-14")
        get.assert_not_called()                                  # a payload in hand makes no request
        # Positive control for the guard: without a payload, get_certification's request is recorded.
        with mock.patch.object(tmdb, "_get", return_value={}) as get:
            tmdb.get_certification(tmdb_id=550, media_type="movie")
        get.assert_called_once_with("/movie/550/release_dates")

    def test_r6b_control_a_malformed_payload_answers_like_get_certification(self):
        # get_certification answers None for the US whenever its walk raises (its `except Exception`): a null
        # or non-text certification met before a non-empty one, an entry or a country that is not an object, a
        # null list. The parser applies the same rule to every country, so for ANY payload its «US» is that
        # answer — never a rating the US column does not hold.
        tmdb = TmdbClient(api_key="fake-tmdb-key")
        null_cert = {"certification": None, "release_date": "a", "type": 3}
        number_cert = {"certification": 12, "release_date": "a", "type": 3}
        movies = [
            _movie(_country("US", null_cert, _release(4, "c", "PG-13"))),        # null before a rating
            _movie(_country("US", number_cert, _release(4, "c", "PG-13"))),      # a number before a rating
            _movie(_country("US", "junk", _release(4, "c", "R"))),               # an entry that is not an object
            {"results": ["junk", _country("US", _release(3, "b", "R"))]},        # a country that is not an object
            {"results": [{"iso_3166_1": "US", "release_dates": None}, _country("US", _release(3, "b", "R"))]},
            _movie(_country("US", _release(3, "b", "PG-13"), null_cert)),        # control: rating first, then null
            _movie(_country("US", {"release_date": "a", "type": 3}, _release(4, "c", "R"))),   # no key: "" read on
        ]
        shows = [
            _show({"iso_3166_1": "US", "rating": None}),
            {"results": ["junk", _rating("US", "TV-MA")]},
            _show(_rating("BR", "16"), {"iso_3166_1": "US"}),                    # no key: "" → None
            _show(_rating("US", "TV-MA"), "junk"),                               # control: decided before the junk
        ]
        with mock.patch.object(tmdb, "_get") as get:
            for payload in movies:
                with self.subTest(movie=payload):
                    self.assertEqual(regional_certifications(payload, "movie").get("US"),
                                     tmdb.get_certification(tmdb_id=550, media_type="movie", data=payload))
            for payload in shows:
                with self.subTest(show=payload):
                    self.assertEqual(regional_certifications(payload, "tv").get("US"),
                                     tmdb.get_certification(tmdb_id=1399, media_type="tv", data=payload))
            # Positive controls: the rule still answers where get_certification does.
            self.assertEqual(tmdb.get_certification(tmdb_id=550, media_type="movie", data=movies[5]), "PG-13")
            self.assertEqual(regional_certifications(movies[6], "movie"), {"US": "R"})
            self.assertEqual(regional_certifications(shows[3], "tv"), {"US": "TV-MA"})
        get.assert_not_called()
        # The rule holds per country: a null in MX's block leaves MX without a row, not the US.
        mixed = _movie(_country("MX", null_cert, _release(4, "c", "B")), _country("US", _release(3, "b", "R")))
        self.assertEqual(regional_certifications(mixed, "movie"), {"US": "R"})


# ── the fetcher ───────────────────────────────────────────────────────────

class FetcherTest(unittest.TestCase):

    def test_one_request_for_the_payload_of_a_title(self):
        tmdb = TmdbClient(api_key="fake-tmdb-key")
        payload = _movie(_country("US", _release(3, "2021-10-22" + T, "PG-13")))
        with mock.patch.object(tmdb, "_get", return_value=payload) as get:
            self.assertIs(tmdb.get_regional_payload(tmdb_id=550, media_type="movie"), payload)
            tmdb.get_regional_payload(tmdb_id=1399, media_type="tv")
        self.assertEqual([c.args for c in get.call_args_list], [("/movie/550/release_dates",),
                                                                 ("/tv/1399/content_ratings",)])
        # A 404 is the caller's outcome to count (a title gone from TMDb), not a line of _get's.
        self.assertEqual([c.kwargs for c in get.call_args_list],
                         [{"quiet_statuses": frozenset({404})}, {"quiet_statuses": frozenset({404})}])

    def test_the_sub_resource_a_detail_call_appends(self):
        self.assertEqual(regional_append("movie"), "release_dates")
        self.assertEqual(regional_append("tv"), "content_ratings")


# ── the writers ───────────────────────────────────────────────────────────

_real_dedupe = supabase_client._dedupe_by_conflict_key   # taken before any test patches it


class _Spy:
    """_dedupe_by_conflict_key, recorded; keeps only `keep` rows when given."""

    def __init__(self, keep=None):
        self.keys, self.keep = [], keep

    def __call__(self, rows, key_fields):
        self.keys.append(key_fields)
        kept = _real_dedupe(rows, key_fields)
        return kept[:self.keep] if self.keep is not None else kept


def _stamp_window(test, rows, before, after):
    stamps = {row["updated_at"] for row in rows}
    test.assertEqual(len(stamps), 1, stamps)                             # one write, one instant
    stamp = datetime.fromisoformat(stamps.pop())
    test.assertIsNotNone(stamp.tzinfo)
    test.assertTrue(before <= stamp <= after, (before, stamp, after))


class WritersTest(unittest.TestCase):

    def test_r7_release_date_rows_their_keys_updated_at_the_dedupe_and_on_conflict(self):
        db, spy = _db(), _Spy()
        before = datetime.now(timezone.utc)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_release_dates("uuid-1", {"US": {3: "2021-10-22", 4: "2021-11-01"}, "MX": {3: "2021-10-21"}})
        after = datetime.now(timezone.utc)

        self.assertEqual(len(db.client.calls), 1, db.client.calls)          # one request
        (table, verb, rows, kwargs), = db.client.calls
        self.assertEqual((table, verb), (RELEASE_DATES_TABLE, "upsert"))
        self.assertEqual(table, "media_release_dates")
        self.assertEqual(kwargs, {"on_conflict": "media_id,region,release_type"})
        self.assertEqual(sorted((r["media_id"], r["region"], r["release_type"], r["release_date"]) for r in rows),
                         [("uuid-1", "MX", 3, "2021-10-21"), ("uuid-1", "US", 3, "2021-10-22"),
                          ("uuid-1", "US", 4, "2021-11-01")])
        self.assertEqual({frozenset(r) for r in rows},
                         {frozenset({"media_id", "region", "release_type", "release_date", "updated_at"})})
        _stamp_window(self, rows, before, after)
        self.assertEqual(spy.keys, [("media_id", "region", "release_type")])
        self.assertEqual(n, 3)
        # The upsert sends what the dedupe kept, and counts it.
        db, spy = _db(), _Spy(keep=1)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_release_dates("uuid-1", {"US": {3: "2021-10-22", 4: "2021-11-01"}})
        self.assertEqual((len(db.client.calls[0][2]), n), (1, 1))

    def test_r7_certification_rows_their_keys_updated_at_the_dedupe_and_on_conflict(self):
        db, spy = _db(), _Spy()
        before = datetime.now(timezone.utc)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_certifications("uuid-1", {"US": "PG-13", "MX": "B"})
        after = datetime.now(timezone.utc)

        self.assertEqual(len(db.client.calls), 1, db.client.calls)          # one request
        (table, verb, rows, kwargs), = db.client.calls
        self.assertEqual((table, verb), (CERTIFICATIONS_TABLE, "upsert"))
        self.assertEqual(table, "media_certifications")
        self.assertEqual(kwargs, {"on_conflict": "media_id,region"})
        self.assertEqual(sorted((r["media_id"], r["region"], r["certification"]) for r in rows),
                         [("uuid-1", "MX", "B"), ("uuid-1", "US", "PG-13")])
        self.assertEqual({frozenset(r) for r in rows}, {frozenset({"media_id", "region", "certification", "updated_at"})})
        _stamp_window(self, rows, before, after)
        self.assertEqual(spy.keys, [("media_id", "region")])
        self.assertEqual(n, 2)
        db, spy = _db(), _Spy(keep=1)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_certifications("uuid-1", {"US": "PG-13", "MX": "B"})
        self.assertEqual((len(db.client.calls[0][2]), n), (1, 1))

    def test_r8_an_empty_dict_writes_nothing_and_makes_no_request(self):
        for empty in ({}, None, {"US": {}}):
            with self.subTest(dates=empty):
                db = _db()
                self.assertEqual(db.upsert_release_dates("uuid-1", empty), 0)
                self.assertEqual(db.client.tables, [])
        for empty in ({}, None):
            with self.subTest(certifications=empty):
                db = _db()
                self.assertEqual(db.upsert_certifications("uuid-1", empty), 0)
                self.assertEqual(db.client.tables, [])
        # Positive control: one entry is one request, to its table.
        db = _db()
        db.upsert_release_dates("uuid-1", {"US": {3: "2021-10-22"}})
        db.upsert_certifications("uuid-1", {"US": "PG-13"})
        self.assertEqual(db.client.tables, ["media_release_dates", "media_certifications"])

    def test_r9_the_two_writers_never_delete(self):
        for writer in (SupabaseClient.upsert_release_dates, SupabaseClient.upsert_certifications, write_regional_info):
            with self.subTest(writer=writer.__name__):
                self.assertNotIn(".delete(", inspect.getsource(writer))
        # Positive control: the scan sees the delete where there is one.
        self.assertIn(".delete(", inspect.getsource(SupabaseClient.sync_streaming_providers))
        # And in use: a write is upserts only.
        db = _db()
        db.upsert_release_dates("uuid-1", {"US": {3: "2021-10-22"}})
        db.upsert_certifications("uuid-1", {"US": "PG-13"})
        self.assertEqual([verb for _, verb, _, _ in db.client.calls], ["upsert", "upsert"])

    def test_a_failed_write_raises(self):
        for write in (lambda db: db.upsert_release_dates("uuid-1", {"US": {3: "2021-10-22"}}),
                      lambda db: db.upsert_certifications("uuid-1", {"US": "PG-13"})):
            with self.assertRaises(_ApiError):
                write(_db(_ApiError("23514")))
        # Control: the same writes on a healthy client return their rows.
        self.assertEqual(_db().upsert_certifications("uuid-1", {"US": "PG-13"}), 1)


# ── write_regional_info: the one call of the four sites ───────────────────

class WriteRegionalInfoTest(unittest.TestCase):

    def test_a_movie_payload_writes_both_tables(self):
        db = _db()
        payload = _movie(_country("US", _release(3, "2021-10-22" + T, "PG-13"), _release(4, "2021-11-01" + T)),
                         _country("JP", _release(3, "2021-09-15" + T, "12")))
        self.assertEqual(write_regional_info(db, "uuid-1", "movie", payload), (2, 1))
        self.assertEqual(db.client.tables, ["media_release_dates", "media_certifications"])
        rows = {name: rows for name, _, rows, _ in db.client.calls}
        self.assertEqual(sorted((r["region"], r["release_type"], r["release_date"]) for r in rows["media_release_dates"]),
                         [("US", 3, "2021-10-22"), ("US", 4, "2021-11-01")])
        self.assertEqual([(r["region"], r["certification"]) for r in rows["media_certifications"]], [("US", "PG-13")])

    def test_a_show_payload_writes_certifications_only(self):
        db = _db()
        self.assertEqual(write_regional_info(db, "uuid-2", "tv", _show(_rating("US", "TV-MA"), _rating("MX", "B15"))),
                         (0, 2))
        self.assertEqual(db.client.tables, ["media_certifications"])

    def test_nothing_for_the_eight_makes_no_request(self):
        for payload in ({}, None, _movie(_country("JP", _release(3, "2021-09-15" + T, "12")))):
            with self.subTest(payload=payload):
                db = _db()
                self.assertEqual(write_regional_info(db, "uuid-1", "movie", payload), (0, 0))
                self.assertEqual(db.client.tables, [])
        # Control: one country of the eight is a write.
        db = _db()
        self.assertEqual(write_regional_info(db, "uuid-1", "movie", _movie(_country("PE", _release(3, "2021-10-28" + T)))),
                         (1, 0))

    def test_a_failed_write_propagates_to_the_caller(self):
        with self.assertRaises(_ApiError):
            write_regional_info(_db(_ApiError("503")), "uuid-1", "tv", _show(_rating("US", "TV-MA")))


# ── a missing table, and the line a failure prints ────────────────────────

class MissingTableTest(unittest.TestCase):

    def test_postgrest_and_postgres_say_a_table_is_missing(self):
        self.assertTrue(is_missing_table(_ApiError("PGRST205", "Could not find the table 'public.media_certifications' "
                                                               "in the schema cache")))
        self.assertTrue(is_missing_table(_ApiError("42P01", 'relation "public.media_release_dates" does not exist')))
        # Positive control: a missing FUNCTION, a constraint, an outage or a plain error is not a missing table.
        for exc in (_ApiError("PGRST202", "Could not find the function"), _ApiError("23514"), _ApiError("503"),
                    ValueError("boom")):
            with self.subTest(exc=exc):
                self.assertFalse(is_missing_table(exc))

    def test_the_failure_line_names_the_migration_for_a_missing_table(self):
        self.assertEqual(REGIONS_MIGRATION, "media_por_pais_20261203_2_migracion.sql")
        line = regional_failure(_ApiError("PGRST205", "Could not find the table 'public.media_certifications'"))
        self.assertIn(REGIONS_MIGRATION, line)
        # Control: any other failure says its kind and code, and names no migration.
        other = regional_failure(_ApiError("23514", "new row violates check constraint"))
        self.assertNotIn(REGIONS_MIGRATION, other)
        self.assertIn("_ApiError", other)
        self.assertIn("23514", other)
        self.assertIn("violates check constraint", other)


class SchemaDocTest(unittest.TestCase):

    def test_the_module_docstring_documents_both_tables(self):
        doc = supabase_client.__doc__
        for text in ("public.media_release_dates", "PRIMARY KEY (media_id, region, release_type)",
                     "public.media_certifications", "PRIMARY KEY (media_id, region)", REGIONS_MIGRATION):
            with self.subTest(text=text):
                self.assertIn(text, doc)
        # Positive control: the block it sits in is the one that documents media.
        self.assertIn("public.media\n", doc)


if __name__ == "__main__":
    unittest.main()
