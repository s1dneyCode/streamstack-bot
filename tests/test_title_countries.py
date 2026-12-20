"""
Unit tests for a title's TMDb countries (RUN B5.15 · 1).

tmdb.title_countries reads origin_country (ISO 3166-1 codes) and
production_countries ({iso_3166_1, name} objects) from a detail answer, and
supabase_client.write_title_countries writes them to public.media
(origin_country, production_countries: text[]; NULL = never read, {} = read and
TMDb lists none) with one UPDATE by id. The four sites of the translations —
the nightly's Steps 9 and 10, sync_changes' refresh, the enrichment's Step 0 —
write them from the detail each already holds, with ZERO extra TMDb requests,
best-effort as the translations are.

What they guard is the data Popular will read: a key TMDb did not send never
becomes {} (which would hide the title's country for good), and a failed write
is one line and a count, never the site's run.

Fakes only: tests/test_regional_sites.py's, with the REAL update_title_countries
over its recording client. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import re
import unittest

from bot.supabase_client import (ORIGIN_MIGRATION, SupabaseClient, country_failure, regional_failure,
                                 write_title_countries)
from bot.tmdb import title_countries
from tests.test_regional_sites import (CATALOG, MOVIE_CERT_ROWS, MOVIE_DATES, MOVIE_ROW, NEW_MOVIE, OLD_MOVIE, OLD_SHOW,
                                       REVERIFY, _ApiError, _candidate, _Db, _run_changes, _run_enrich, _run_nightly,
                                       _Tmdb)

# A detail's two keys as TMDb answers them, and what the UPDATE carries.
COUNTRIES = {"origin_country": ["US"],
             "production_countries": [{"iso_3166_1": "US", "name": "United States of America"},
                                      {"iso_3166_1": "DE", "name": "Germany"}]}
WRITTEN = {"origin_country": ["US"], "production_countries": ["US", "DE"]}


class _CDb(_Db):
    """test_regional_sites' database, with the REAL countries writer over its recording client."""

    update_title_countries = SupabaseClient.update_title_countries


class _FailingDb(_Db):
    """A database whose countries write raises as PostgREST does when public.media lacks the column,
    after recording what it was asked to write: (media_id, countries)."""

    def __init__(self, **kw):
        super().__init__(**kw)
        self.country_calls = []

    def update_title_countries(self, media_id, countries):
        self.country_calls.append((media_id, countries))
        raise _ApiError("PGRST204", "Could not find the 'origin_country' column of 'media' in the schema cache")


def _with_queue(cls, rows):
    """The enrichment's database (test_regional_sites._enrich_db) as *cls*."""
    have = [{"media_id": r["id"]} for r in rows]
    return cls(queue=rows, tables={"media_trailers": have, "media_credits": have, "media_seasons": have})


def _countries(out: str, prefix: str):
    """(country_rows, country_errors) of the run's COUNTRIES line, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] COUNTRIES country_rows=(\d+) country_errors=(\d+)$", out)
    return tuple(map(int, m.groups())) if m else None


def _failed(out: str) -> list[str]:
    """The countries failure lines: the nightly's and sync_changes' `countries failed — `, the
    enrichment's `countries: failed — ` (its own steps' form)."""
    return [line for line in out.splitlines() if "countries failed — " in line or "countries: failed — " in line]


class TheParserTest(unittest.TestCase):

    def test_c1_a_key_the_detail_does_not_carry_gives_no_key_and_no_request(self):
        self.assertEqual(title_countries({"origin_country": ["US"], "title": "Dune"}), {"origin_country": ["US"]})
        self.assertEqual(title_countries({"production_countries": [{"iso_3166_1": "GB", "name": "United Kingdom"}]}),
                         {"production_countries": ["GB"]})
        for detail in ({"title": "Dune"}, {}, None, ["US"]):
            with self.subTest(detail=detail):
                self.assertEqual(title_countries(detail), {})
                db, counts = _CDb(), {}
                self.assertEqual(write_title_countries(db, "uuid-1", "movie", detail, counts=counts), 0)
                self.assertEqual(db.updates, [])                                   # no request
                self.assertEqual(counts.get("country_rows", 0), 0)
        # Positive control: a detail that carries one key is one UPDATE by id, of that key alone.
        db, counts = _CDb(), {}
        self.assertEqual(write_title_countries(db, "uuid-1", "movie", {"origin_country": ["US"]}, counts=counts), 1)
        self.assertEqual(db.media_updates("uuid-1"), [{"origin_country": ["US"]}])
        self.assertEqual(counts["country_rows"], 1)

    def test_c2_a_key_present_with_an_empty_list_gives_an_empty_list(self):
        detail = {"origin_country": [], "production_countries": []}
        self.assertEqual(title_countries(detail), {"origin_country": [], "production_countries": []})
        db = _CDb()
        self.assertEqual(write_title_countries(db, "uuid-1", "tv", detail), 1)
        self.assertEqual(db.media_updates("uuid-1"), [{"origin_country": [], "production_countries": []}])

    def test_c3_codes_are_stripped_uppercased_and_deduplicated_in_tmdbs_order(self):
        detail = {"origin_country": [" us", "GB ", "US", 7, None, "", "su", "XC", "gb"]}
        # Historical codes (SU, XC) stay: nothing is filtered but what is not a code at all.
        self.assertEqual(title_countries(detail), {"origin_country": ["US", "GB", "SU", "XC"]})

    def test_c4_production_countries_are_reduced_to_their_codes(self):
        detail = {"production_countries": [{"iso_3166_1": "FR", "name": "France"},
                                           {"iso_3166_1": "us", "name": "United States of America"},
                                           {"iso_3166_1": "FR", "name": "France"},
                                           {"name": "Nowhere"}, "DE"]}
        self.assertEqual(title_countries(detail), {"production_countries": ["FR", "US"]})


class TheSitesTest(unittest.TestCase):

    def test_c5_step_10_writes_the_countries_from_the_detail_it_already_holds(self):
        db = _CDb(reverify=REVERIFY)
        tmdb = _Tmdb(payloads={"/movie/550": dict(OLD_MOVIE, **COUNTRIES), "/tv/1399": dict(OLD_SHOW, origin_country=["US"])})
        out = _run_nightly(db, tmdb)

        # One request a title, the one Step 10 already made: no request of its own.
        self.assertEqual(tmdb.gets, [("/movie/550", "watch/providers,release_dates,translations"),
                                     ("/tv/1399", "watch/providers,content_ratings,translations")])
        self.assertIn(WRITTEN, db.media_updates("uuid-550"))
        # The show's answer carries no production_countries, so the UPDATE carries no such key — and no
        # UPDATE of the show writes one (the movie's, above, is the positive control).
        self.assertIn({"origin_country": ["US"]}, db.media_updates("uuid-1399"))
        self.assertEqual([u for u in db.media_updates("uuid-1399") if "production_countries" in u], [])
        self.assertEqual(_countries(out, "BOT"), (2, 0))

    def test_c6_a_failed_write_is_one_line_and_a_count_and_each_site_goes_on(self):
        with self.subTest(site="the nightly's Steps 9 and 10"):
            db = _FailingDb(reverify=REVERIFY[:1])
            tmdb = _Tmdb(payloads={"/movie/700": dict(NEW_MOVIE, **COUNTRIES), "/movie/550": dict(OLD_MOVIE, **COUNTRIES)},
                         lists={"get_popular_movies": [_candidate(700, "movie", "Dune"), _candidate(701, "movie", "Arrival")]},
                         fail={"/movie/701"})
            out = _run_nightly(db, tmdb)

            # Control: Dune answered first, then Arrival's detail call failed (swallowed: the title still inserts).
            self.assertEqual([p for p, _ in tmdb.gets], ["/movie/700", "/movie/701", "/movie/550"])
            self.assertEqual([r["tmdb_id"] for r in db.media], [700, 701])
            # Each write went to its own title's row with its own detail's codes — never Dune's to Arrival.
            self.assertEqual(db.country_calls, [("uuid-700", WRITTEN), ("uuid-550", WRITTEN)])
            lines = _failed(out)
            self.assertEqual([line.split(":")[0] for line in lines], ["[BOT] Step 9 Dune", "[BOT] Step 10 Fight Club"])
            self.assertTrue(all(ORIGIN_MIGRATION in line for line in lines), lines)   # a missing column names its migration
            self.assertEqual(_countries(out, "BOT"), (0, 2))
            self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY discovered=2 new_inserted=2 reverified=1 enriched=0 errors=0 ")
            self.assertEqual(db.regional("media_certifications", "uuid-550"), MOVIE_CERT_ROWS)   # its other writes stand

        with self.subTest(site="sync_changes' refresh"):
            db = _FailingDb(catalog=CATALOG)
            tmdb = _Tmdb(payloads={"/movie/550": dict(OLD_MOVIE, **COUNTRIES)}, changes={"movie": [550]})
            out = _run_changes(db, tmdb)

            self.assertEqual(db.country_calls, [("uuid-550", WRITTEN)])
            lines = _failed(out)
            self.assertEqual([line.split(":")[0] for line in lines], ["[CHANGES]   movie/550"])
            self.assertTrue(all(ORIGIN_MIGRATION in line for line in lines), lines)
            self.assertEqual(_countries(out, "CHANGES"), (0, 1))
            self.assertRegex(out, r"(?m)^\[CHANGES\] SUMMARY .* refreshed=1 refresh_missing=0 refresh_errors=0 ")

        with self.subTest(site="the enrichment"):
            db = _with_queue(_FailingDb, [MOVIE_ROW])
            tmdb = _Tmdb(payloads={"/movie/101": dict({"runtime": 155, "release_dates": MOVIE_DATES}, **COUNTRIES)})
            out = _run_enrich(db, tmdb)

            self.assertEqual(db.country_calls, [("uuid-101", WRITTEN)])
            lines = _failed(out)
            self.assertEqual(len(lines), 1, lines)
            self.assertTrue(lines[0].startswith("[ENRICH]   countries: failed — "), lines)
            self.assertIn(ORIGIN_MIGRATION, lines[0])
            self.assertEqual(_countries(out, "ENRICH"), (0, 1))
            self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # the row completed

        with self.subTest(site="the failure line"):
            # Postgres's undefined column names the migration too; any other failure is regional_failure's line.
            self.assertIn(ORIGIN_MIGRATION, country_failure(_ApiError("42703", "column media.origin_country does not exist")))
            timeout = _ApiError("57014", "canceling statement due to statement timeout")
            self.assertNotIn(ORIGIN_MIGRATION, country_failure(timeout))
            self.assertEqual(country_failure(timeout), regional_failure(timeout))


if __name__ == "__main__":
    unittest.main()
