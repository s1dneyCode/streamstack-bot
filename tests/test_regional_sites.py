"""
Unit tests for the four sites that write the eight countries' release dates and
certifications (RUN B5.11 · 0b), through supabase_client.write_regional_info:

  the nightly's Step 9  — new titles: from the payload its detail call already
                          brings (release_dates or content_ratings appended);
  the nightly's Step 10 — titles due for a re-check: release_dates (a movie) or
                          content_ratings (a show) appended to its ONE detail call;
  sync_changes' refresh — the same;
  the enrichment        — appended to Step 0's detail call, the one it always
                          makes; ONE request for the payload when Step 0 failed;
                          Step 6's certification served from that same payload.

Zero extra TMDb requests wherever a detail call happens. The regional write is
best-effort: a failure prints one line and counts in the run's SUMMARY
(regional_errors); it never fails the title, its other writes, or the run.
media.certification and media.us_release_date are written exactly as before.

Fakes only: each main() runs end to end on a TMDb client that answers canned
payloads by path and records every request (the real parsers over them), and a
Supabase client whose tables record every write (the real regional writers over
them). No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import io
import os
import re
import sys
import types
import unittest
from unittest import mock

from bot import enrich_new_titles, sync_changes
from bot import main as bot_main
from bot.supabase_client import REGIONS_MIGRATION, SupabaseClient
from bot.tmdb import TmdbClient

FAKE_ENV = {"TMDB_API_KEY": "fake-tmdb-key", "OMDB_API_KEY": "fake-omdb-key",
            "SUPABASE_URL": "https://project.supabase.invalid", "SUPABASE_KEY": "fake-supabase-key"}
T = "T00:00:00.000Z"

# A movie's /release_dates: the eight keep US 1, US 3, US 4 and MX 3 (four date rows)
# and US PG-13, MX B (two certifications); FR is not one of the eight.
MOVIE_DATES = {"results": [
    {"iso_3166_1": "US", "release_dates": [
        {"certification": "", "release_date": "2021-09-03" + T, "type": 1},
        {"certification": "PG-13", "release_date": "2021-10-22" + T, "type": 3},
        {"certification": "PG-13", "release_date": "2021-10-22" + T, "type": 4}]},
    {"iso_3166_1": "MX", "release_dates": [{"certification": "B", "release_date": "2021-10-21" + T, "type": 3}]},
    {"iso_3166_1": "FR", "release_dates": [{"certification": "12", "release_date": "2021-09-15" + T, "type": 3}]},
]}
MOVIE_DATE_ROWS = {("US", 1, "2021-09-03"), ("US", 3, "2021-10-22"), ("US", 4, "2021-10-22"), ("MX", 3, "2021-10-21")}
MOVIE_CERT_ROWS = {("US", "PG-13"), ("MX", "B")}
# A show's /content_ratings: two certifications, no release dates; DE is not one of the eight.
SHOW_RATINGS = {"results": [{"iso_3166_1": "US", "rating": "TV-MA"}, {"iso_3166_1": "BR", "rating": "16"},
                            {"iso_3166_1": "DE", "rating": "16"}]}
SHOW_CERT_ROWS = {("US", "TV-MA"), ("BR", "16")}

LISTS = ("get_now_playing_movies", "get_trending_movies", "get_on_air_tv", "get_trending_tv",
         "get_upcoming_movies", "get_popular_movies", "get_popular_tv", "get_top_rated_movies",
         "get_discover_movies_by_revenue", "get_discover_movies_by_vote_count", "get_top_rated_tv",
         "get_discover_tv_by_vote_count")
FAILED_LINE = "regional release dates/certifications failed — "


def _ns(**kw):
    return types.SimpleNamespace(**kw)


class _ApiError(Exception):
    def __init__(self, code, message="boom"):
        super().__init__(message)
        self.code, self.message = code, message


class _Query:
    """One PostgREST chain on a fake table: reads filter by eq; upserts and updates are recorded."""

    def __init__(self, db, table):
        self.db, self.table, self.ops = db, table, []

    def _op(self, name, *args, **kwargs):
        self.ops.append((name, args, kwargs))
        return self

    def select(self, *a, **kw): return self._op("select", *a, **kw)
    def eq(self, *a, **kw): return self._op("eq", *a, **kw)
    def in_(self, *a, **kw): return self._op("in_", *a, **kw)
    def is_(self, *a, **kw): return self._op("is_", *a, **kw)
    def order(self, *a, **kw): return self._op("order", *a, **kw)
    def limit(self, *a, **kw): return self._op("limit", *a, **kw)
    def maybe_single(self, *a, **kw): return self._op("maybe_single", *a, **kw)
    def update(self, *a, **kw): return self._op("update", *a, **kw)
    def upsert(self, *a, **kw): return self._op("upsert", *a, **kw)

    def first(self, name):
        return next((o for o in self.ops if o[0] == name), None)

    def execute(self):
        upsert, update = self.first("upsert"), self.first("update")
        if upsert is not None:
            if self.table in self.db.fail_tables:
                raise self.db.fail_with
            self.db.upserts.append((self.table, upsert[1][0], upsert[2]))
            return _ns(data=[])
        if update is not None:
            self.db.updates.append((self.table, update[1][0], [o[1] for o in self.ops if o[0] == "eq"]))
            return _ns(data=[])
        rows = list(self.db.tables.get(self.table, []))
        for _, (column, value), _ in [o for o in self.ops if o[0] == "eq"]:
            rows = [r for r in rows if r.get(column) == value]
        if self.first("maybe_single") is not None:
            return _ns(data=rows[0] if rows else None)
        return _ns(data=rows, count=len(rows))


class _Db:
    """SupabaseClient stand-in: the REAL regional writers over fake tables; the rest canned or recorded."""

    upsert_release_dates = SupabaseClient.upsert_release_dates
    upsert_certifications = SupabaseClient.upsert_certifications

    def __init__(self, *, reverify=(), catalog=None, queue=(), tables=None, fail_tables=(),
                 fail_with=None):
        self.client = self
        self.reverify, self.catalog, self.queue = list(reverify), dict(catalog or {}), list(queue)
        self.tables = dict(tables or {})
        self.fail_tables = set(fail_tables)
        self.fail_with = fail_with or _ApiError("23514", "new row violates check constraint")
        self.upserts, self.updates, self.calls, self.media = [], [], [], []

    def table(self, name):
        return _Query(self, name)

    def rpc(self, name, params):
        return _ns(execute=lambda: _ns(data=copy.deepcopy(self.queue)))

    # main.py
    def get_existing_tmdb_ids(self): return set()
    def get_media_poster_state_by_tmdb_ids(self, tmdb_ids): return {}
    def get_titles_to_reverify(self, today, limit=None): return copy.deepcopy(self.reverify)
    def get_movies_missing_rt_score(self, today): return []
    def get_returning_series(self, limit=None): return []

    def upsert_media(self, record):
        self.media.append(record)
        return f"uuid-{record['tmdb_id']}"

    def upsert_streaming_availability(self, media_id, providers): self.calls.append(("streaming", media_id))
    def sync_streaming_providers(self, media_id, providers): self.calls.append(("streaming", media_id))
    def update_streaming_last_checked(self, media_id): self.calls.append(("last_checked", media_id))
    def set_tmdb_missing(self, media_id): self.calls.append(("missing", media_id))

    # sync_changes.py
    def get_bot_state(self, key): return None
    def set_bot_state(self, key, value): self.calls.append(("bot_state", key))
    def get_catalog_tmdb_index(self, tmdb_ids): return {i: self.catalog[i] for i in tmdb_ids if i in self.catalog}

    def regional(self, table, media_id):
        """The rows one title got in *table*, as tuples without media_id and updated_at."""
        cols = ("region", "release_type", "release_date") if table == "media_release_dates" else ("region",
                                                                                                    "certification")
        return {tuple(row[c] for c in cols) for name, rows, _ in self.upserts if name == table
                for row in rows if row["media_id"] == media_id}

    def media_updates(self, media_id):
        return [payload for table, payload, eqs in self.updates if table == "media" and ("id", media_id) in eqs]


class _Tmdb:
    """TMDb stand-in: canned payloads by path, every _get recorded as (path, append_to_response);
    the REAL parsers and the REAL fetcher over them."""

    get_certification = TmdbClient.get_certification
    get_movie_release_dates = TmdbClient.get_movie_release_dates
    get_watch_providers = TmdbClient.get_watch_providers
    get_regional_payload = TmdbClient.get_regional_payload

    def __init__(self, payloads=None, lists=None, changes=None, fail=()):
        self.payloads, self.lists, self.changes, self.fail = dict(payloads or {}), dict(lists or {}), changes or {}, set(fail)
        self.gets = []

    def __getattr__(self, name):
        if name in LISTS:
            return lambda **kw: copy.deepcopy(self.lists.get(name, []))
        raise AttributeError(name)

    def get_genre_map(self, media_type): return {}
    def get_movie_changes(self, start, end): return list(self.changes.get("movie", []))
    def get_tv_changes(self, start, end): return list(self.changes.get("tv", []))
    def choose_title_logo(self, **kwargs): return None, None

    def _get(self, path, params=None, **kwargs):
        self.gets.append((path, (params or {}).get("append_to_response")))
        if path in self.fail:
            raise RuntimeError(f"TMDb failed for {path}")
        return copy.deepcopy(self.payloads.get(path, {}))

    def appends(self, path):
        """The append_to_response of every request for *path*, each as a set."""
        return [set(a.split(",")) if a else set() for p, a in self.gets if p == path]


class _Omdb:
    quota_exhausted = False


def _regional_summary(out: str, prefix: str):
    """(release_date_rows, certification_rows, regional_errors) of a SUMMARY line, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] SUMMARY .* release_date_rows=(\d+) certification_rows=(\d+) "
                  rf"regional_errors=(\d+) translation_rows=\d+ translation_errors=\d+ translation_payload_missing=\d+$", out)
    return tuple(map(int, m.groups())) if m else None


def _failed_lines(out: str) -> list[str]:
    return [line for line in out.splitlines() if FAILED_LINE in line or "regions: failed" in line
            or "regions: fetch failed" in line]


# ── the nightly ───────────────────────────────────────────────────────────

def _run_nightly(db, tmdb) -> str:
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(bot_main.sys, "argv", ["main"]), \
            mock.patch.object(bot_main, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(bot_main, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(bot_main, "OmdbClient", lambda **kw: _Omdb()), \
            mock.patch.object(bot_main, "refresh_materialized_caches", lambda: None), \
            contextlib.redirect_stdout(out):
        bot_main.main()
    return out.getvalue()


def _candidate(tmdb_id, media_type, title):
    return {"tmdb_id": tmdb_id, "media_type": media_type, "title": title, "original_language": "en",
            "poster_path": f"https://image.tmdb.org/t/p/w500/{tmdb_id}.jpg", "popularity": 50.0, "genre": ""}


NEW_MOVIE = {"status": "Released", "runtime": 155, "vote_count": 1000, "original_language": "en",
             "genres": [{"id": 878, "name": "Science Fiction"}], "release_dates": MOVIE_DATES, "images": {},
             "watch/providers": {"results": {}}}
NEW_SHOW = {"type": "Scripted", "status": "Ended", "vote_count": 2000, "original_language": "en", "genres": [],
            "content_ratings": SHOW_RATINGS, "images": {}, "watch/providers": {"results": {}}}


def _step9_tmdb(**kw):
    return _Tmdb(payloads={"/movie/700": NEW_MOVIE, "/tv/1399": NEW_SHOW},
                 lists={"get_popular_movies": [_candidate(700, "movie", "Dune")],
                        "get_on_air_tv": [_candidate(1399, "tv", "Game of Thrones")]}, **kw)


class StepNineTest(unittest.TestCase):

    def test_s1_step_9_writes_both_tables_from_its_payload_with_the_same_requests(self):
        db, tmdb = _Db(), _step9_tmdb()
        out = _run_nightly(db, tmdb)

        self.assertEqual(db.regional("media_release_dates", "uuid-700"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-700"), MOVIE_CERT_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        self.assertEqual(db.regional("media_release_dates", "uuid-1399"), set())   # a show has no release dates
        self.assertEqual(_regional_summary(out, "BOT"), (4, 4, 0))
        # Control: the requests are the ones Step 9 made before B5.11 — one detail call a title, appends unchanged
        # but for B5.12's `translations`, appended last.
        self.assertEqual(sorted(tmdb.gets), [("/movie/700", "release_dates,images,watch/providers,translations"),
                                             ("/tv/1399", "content_ratings,images,watch/providers,translations")])

    def test_s6_control_step_9_writes_certification_and_us_release_date_as_before(self):
        db, tmdb = _Db(), _step9_tmdb()
        _run_nightly(db, tmdb)

        records = {r["tmdb_id"]: r for r in db.media}
        self.assertEqual((records[700]["certification"], records[700]["us_release_date"], records[700]["release_date"]),
                         ("PG-13", "2021-10-22", "2021-09-03"))
        self.assertEqual((records[1399]["certification"], records[1399]["us_release_date"]), ("TV-MA", None))

    def test_s5_a_regional_write_that_raises_is_one_line_and_a_count_and_the_title_stands(self):
        db = _Db(fail_tables={"media_certifications"})
        tmdb = _Tmdb(payloads={"/movie/700": NEW_MOVIE}, lists={"get_popular_movies": [_candidate(700, "movie", "Dune")]})
        out = _run_nightly(db, tmdb)

        self.assertEqual(_failed_lines(out), [f"[BOT] Step 9 Dune: {FAILED_LINE}"
                                              "_ApiError: new row violates check constraint (code 23514)"])
        self.assertEqual(_regional_summary(out, "BOT"), (4, 0, 1))      # the dates landed before the failure
        # The title's other writes happened, and the run reached its SUMMARY with the title inserted.
        self.assertEqual([r["tmdb_id"] for r in db.media], [700])
        self.assertIn(("last_checked", "uuid-700"), db.calls)
        self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY discovered=1 new_inserted=1 ")


REVERIFY = [{"id": "uuid-550", "tmdb_id": 550, "title": "Fight Club", "media_type": "movie", "status": "Rumored"},
            {"id": "uuid-1399", "tmdb_id": 1399, "title": "Game of Thrones", "media_type": "tv", "status": "Ended"}]
OLD_MOVIE = {"popularity": 40.0, "status": "Released", "vote_count": 30000, "vote_average": 8.4,
             "release_date": "1999-10-15", "runtime": 139, "watch/providers": {"results": {}},
             "release_dates": MOVIE_DATES}
OLD_SHOW = {"popularity": 90.0, "status": "Ended", "vote_count": 25000, "vote_average": 8.5,
            "first_air_date": "2011-04-17", "watch/providers": {"results": {}}, "content_ratings": SHOW_RATINGS}


class StepTenTest(unittest.TestCase):

    def test_s2_step_10_makes_one_detail_call_that_appends_the_payload_and_writes(self):
        db, tmdb = _Db(reverify=REVERIFY), _Tmdb(payloads={"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})
        out = _run_nightly(db, tmdb)

        self.assertEqual([p for p, _ in tmdb.gets], ["/movie/550", "/tv/1399"])   # ONE request a title
        self.assertEqual(tmdb.appends("/movie/550"), [{"watch/providers", "release_dates", "translations"}])
        self.assertEqual(tmdb.appends("/tv/1399"), [{"watch/providers", "content_ratings", "translations"}])
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-550"), MOVIE_CERT_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        self.assertEqual(_regional_summary(out, "BOT"), (4, 4, 0))

    def test_s6_control_step_10_still_writes_neither_certification_nor_us_release_date(self):
        db, tmdb = _Db(reverify=REVERIFY), _Tmdb(payloads={"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW})
        _run_nightly(db, tmdb)

        for media_id in ("uuid-550", "uuid-1399"):
            with self.subTest(media_id=media_id):
                (update,) = db.media_updates(media_id)
                self.assertNotIn("certification", update)
                self.assertNotIn("us_release_date", update)
                self.assertIn("popularity", update)                  # positive control: it is Step 10's update

    def test_s5_a_regional_write_that_raises_leaves_step_10s_other_writes(self):
        db = _Db(reverify=REVERIFY[:1], fail_tables={"media_release_dates", "media_certifications"},
                 fail_with=_ApiError("PGRST205", "Could not find the table 'public.media_release_dates'"))
        out = _run_nightly(db, _Tmdb(payloads={"/movie/550": OLD_MOVIE}))

        lines = _failed_lines(out)
        self.assertEqual(len(lines), 1, lines)                       # one line for the one title
        line = lines[0]
        self.assertTrue(line.startswith(f"[BOT] Step 10 Fight Club: {FAILED_LINE}"), line)
        self.assertIn(REGIONS_MIGRATION, line)                       # a missing table names its migration
        self.assertEqual(_regional_summary(out, "BOT"), (0, 0, 1))
        self.assertEqual(len(db.media_updates("uuid-550")), 1)        # the media update landed
        self.assertIn(("last_checked", "uuid-550"), db.calls)        # and so did the stamp
        self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY .* reverified=1 enriched=0 errors=0 ")


# ── sync_changes ──────────────────────────────────────────────────────────

def _run_changes(db, tmdb) -> str:
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(sync_changes, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(sync_changes, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        sync_changes.main()
    return out.getvalue()


CATALOG = {550: {"id": "uuid-550", "media_type": "movie"}, 1399: {"id": "uuid-1399", "media_type": "tv"}}


class SyncChangesTest(unittest.TestCase):

    def test_s3_the_refresh_makes_one_detail_call_that_appends_the_payload_and_writes(self):
        db = _Db(catalog=CATALOG)
        tmdb = _Tmdb(payloads={"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW}, changes={"movie": [550], "tv": [1399]})
        out = _run_changes(db, tmdb)

        self.assertEqual([p for p, _ in tmdb.gets], ["/movie/550", "/tv/1399"])
        self.assertEqual(tmdb.appends("/movie/550"), [{"watch/providers", "release_dates", "translations"}])
        self.assertEqual(tmdb.appends("/tv/1399"), [{"watch/providers", "content_ratings", "translations"}])
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-550"), MOVIE_CERT_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        self.assertEqual(_regional_summary(out, "CHANGES"), (4, 4, 0))
        # Control (S6): the refresh still writes neither certification nor us_release_date.
        update = db.media_updates("uuid-550")[0]
        self.assertFalse({"certification", "us_release_date"} & set(update))
        self.assertIn("tmdb_score", update)

    def test_s5_a_regional_write_that_raises_leaves_the_refresh(self):
        db = _Db(catalog=CATALOG, fail_tables={"media_certifications"})
        tmdb = _Tmdb(payloads={"/tv/1399": OLD_SHOW}, changes={"tv": [1399]})
        out = _run_changes(db, tmdb)

        self.assertEqual(_failed_lines(out), [f"[CHANGES]   tv/1399: {FAILED_LINE}"
                                              "_ApiError: new row violates check constraint (code 23514)"])
        self.assertEqual(_regional_summary(out, "CHANGES"), (0, 0, 1))
        self.assertEqual(len(db.media_updates("uuid-1399")), 1)
        self.assertIn(("last_checked", "uuid-1399"), db.calls)
        self.assertRegex(out, r"(?m)^\[CHANGES\] SUMMARY .* refreshed=1 refresh_missing=0 refresh_errors=0 ")


# ── the enrichment ────────────────────────────────────────────────────────

def _queue_row(media_id, tmdb_id, media_type, title):
    """A row that skips every step but Step 0, Step 6 (no certification yet) and States."""
    return {"id": media_id, "tmdb_id": tmdb_id, "title": title, "media_type": media_type,
            "poster_path": "/p.jpg", "poster_url": "https://cdn.invalid/p.jpg", "is_streamable_now": False,
            "title_logo_url": "https://image.tmdb.invalid/t/p/w500/l.png", "certification": None,
            "genres": ["Drama"], "runtime": 120}


def _enrich_db(rows, **kw):
    have = [{"media_id": r["id"]} for r in rows]
    return _Db(queue=rows, tables={"media_trailers": have, "media_credits": have, "media_seasons": have}, **kw)


def _run_enrich(db, tmdb) -> str:
    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(sys, "argv", ["enrich_new_titles"]), \
            mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(enrich_new_titles.time, "sleep", lambda s: None), \
            contextlib.redirect_stdout(out):
        enrich_new_titles.main()
    return out.getvalue()


MOVIE_ROW = _queue_row("uuid-101", 101, "movie", "Dune")
SHOW_ROW = _queue_row("uuid-102", 1399, "tv", "Game of Thrones")


class EnrichmentTest(unittest.TestCase):

    def test_s4_with_step_0s_detail_call_the_payload_is_appended_and_no_request_is_added(self):
        db = _enrich_db([MOVIE_ROW, SHOW_ROW])
        tmdb = _Tmdb(payloads={"/movie/101": {"runtime": 155, "release_dates": MOVIE_DATES},
                               "/tv/1399": {"content_ratings": SHOW_RATINGS}})
        out = _run_enrich(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations"), ("/tv/1399", "content_ratings,translations")])
        self.assertEqual(db.regional("media_release_dates", "uuid-101"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-101"), MOVIE_CERT_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-102"), SHOW_CERT_ROWS)
        self.assertEqual(_regional_summary(out, "ENRICH"), (4, 4, 0))
        # S6: Step 6 writes the certification as before (get_certification's rule), now from the same payload.
        self.assertIn({"certification": "PG-13"}, db.media_updates("uuid-101"))
        self.assertIn({"certification": "TV-MA"}, db.media_updates("uuid-102"))
        self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # the row completed

    def test_s4_without_a_detail_call_one_request_brings_the_payload(self):
        db = _enrich_db([MOVIE_ROW])
        tmdb = _Tmdb(payloads={"/movie/101/release_dates": MOVIE_DATES}, fail={"/movie/101"})
        out = _run_enrich(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations"), ("/movie/101/release_dates", None)])
        self.assertEqual(db.regional("media_release_dates", "uuid-101"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-101"), MOVIE_CERT_ROWS)
        self.assertEqual(_regional_summary(out, "ENRICH"), (4, 2, 0))
        # Step 6 reads that one payload too (no request of its own), and the rule is the same.
        self.assertIn({"certification": "PG-13"}, db.media_updates("uuid-101"))
        # Control: Step 0 failed, so the row is not stamped — as before B5.11.
        self.assertFalse(any("enriched_at" in u for u in db.media_updates("uuid-101")))

    def test_s5_a_regional_write_that_raises_never_fails_the_row(self):
        db = _enrich_db([MOVIE_ROW], fail_tables={"media_release_dates", "media_certifications"})
        tmdb = _Tmdb(payloads={"/movie/101": {"release_dates": MOVIE_DATES}})
        out = _run_enrich(db, tmdb)

        self.assertEqual(_failed_lines(out), ["[ENRICH]   regions: failed — "
                                              "_ApiError: new row violates check constraint (code 23514)"])
        self.assertEqual(_regional_summary(out, "ENRICH"), (0, 0, 1))
        self.assertIn({"certification": "PG-13"}, db.media_updates("uuid-101"))          # Step 6 still wrote
        self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # the row completed
        self.assertRegex(out, r"(?m)^\[ENRICH\] SUMMARY scanned=1 enriched=1 missing=0 errors=0 ")

    def test_a_failed_fetch_of_the_payload_is_one_line_and_a_count(self):
        db = _enrich_db([MOVIE_ROW])
        tmdb = _Tmdb(fail={"/movie/101", "/movie/101/release_dates"})
        out = _run_enrich(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations"), ("/movie/101/release_dates", None)])
        self.assertEqual(len(_failed_lines(out)), 1, out)
        self.assertEqual(_regional_summary(out, "ENRICH"), (0, 0, 1))
        self.assertEqual(db.upserts, [])                             # nothing written, nothing asked twice


if __name__ == "__main__":
    unittest.main()
