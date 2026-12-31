"""
Unit tests for bot/backfill_more_countries.py (RUN B5.22): the ten new
countries' platforms, release dates and certifications for the titles already
in the catalog, on the regional backfill's ONE walker (bot/backfill_regions.run)
with its own Walk — and the catalogue's door, which keeps its own list.

  M1 one title, one request (the detail with watch/providers and its regional
     sub-resource appended, a 404 quiet): rows in the three tables for the ten
     new countries only; id 531 lands as "Paramount Plus Premium"; a name
     outside ALLOWED_PROVIDERS is left out; nothing is deleted or updated,
     though the title holds rows the answer no longer lists (the nightly's
     reconciling writer and its stamp, over the same fake, are seen — the
     controls); the fail-fast reads the three tables; the default regional
     write, the four sites', keeps the eighteen;
  M2 a refused provider insert is that title's error, and the cursor stays
     before it when it is the last one; the old upsert_streaming_availability
     swallows the same refusal, which is why the walk has its own insert;
  M3 a detail without a valid watch/providers, or without the appended
     results list, is that title's error, never no_data; a valid answer with
     nothing for the ten is no_data and sends no write;
  M4 the door reads its own list (filters.DOOR_REGIONS, the countries the app
     shows): a title that must ask, whose only provider is in SA, stays out;
     the same provider in CL, or in GB (B5.26), lets it in;
  M5 backfills.yml carries more-countries once, just above episodes, and its job
     runs python -m bot.backfill_more_countries with the three secrets on that
     step only; the knobs default to 170 minutes and eight workers.

Fakes only: tests/test_backfill_regions.py's database and clock (the REAL
regional writers and the REAL insert_streaming_rows over its recording
client), and a TmdbClient whose _get answers canned details while its REAL
get_watch_providers parses them. No network, no database. Run from the repo
root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import importlib.util
import io
import os
import re
import unittest
from datetime import date
from unittest import mock

from bot import backfill_more_countries as mod
from bot import backfill_regions, filters
from bot.supabase_client import ALLOWED_PROVIDERS, SupabaseClient, write_regional_info
from bot.tmdb import CURATED_REGIONS, PROVIDER_NAME_BY_ID, TmdbClient
from tests.test_backfill_dark_logos import _job
from tests.test_backfill_regions import _ApiError, _Clock, _Db, _http, _ns, _Query
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key", "MORE_COUNTRIES_WORKERS": "1"}
RUN_LINE = "python -m bot.backfill_more_countries"
QUIET_404 = frozenset({404})
T = "T00:00:00.000Z"
THE_EIGHT = ("US", "MX", "BR", "AR", "CL", "CO", "PE", "ES")
THE_TEN = ("GB", "IE", "FR", "DE", "IT", "PT", "NL", "SA", "CA", "AU")
STREAMING = "streaming_availability"
CONFLICT = {"on_conflict": "media_id,provider_name,region,monetization_type", "ignore_duplicates": True}


def _entry(provider_id, name):
    return {"provider_id": provider_id, "provider_name": name, "logo_path": "/x.jpg", "display_priority": 1}


# A movie's detail: the US (one of the eight: not this walk's), three of the ten, and Japan (outside the
# eighteen). GB lists Paramount's subscription under TMDB's own name, id 531; FR a name the app does not carry.
MOVIE = {
    "id": 100, "title": "Dune",
    "watch/providers": {"results": {
        "US": {"flatrate": [_entry(8, "Netflix")]},
        "GB": {"flatrate": [_entry(531, "Paramount Plus"), _entry(8, "Netflix")], "buy": [_entry(2, "Apple TV Store")]},
        "FR": {"flatrate": [_entry(381, "Canal+")]},
        "AU": {"rent": [_entry(10, "Amazon Video")]},
        "JP": {"flatrate": [_entry(8, "Netflix")]},
    }},
    "release_dates": {"results": [
        {"iso_3166_1": "US", "release_dates": [{"certification": "PG-13", "release_date": "2021-10-22" + T, "type": 3}]},
        {"iso_3166_1": "GB", "release_dates": [{"certification": "12A", "release_date": "2021-10-21" + T, "type": 3}]},
        {"iso_3166_1": "DE", "release_dates": [{"certification": "12", "release_date": "2021-09-16" + T, "type": 3}]},
        {"iso_3166_1": "JP", "release_dates": [{"certification": "G", "release_date": "2021-10-15" + T, "type": 3}]},
    ]},
}
MOVIE_PROVIDERS = {("Paramount Plus Premium", "GB", "flatrate"), ("Netflix", "GB", "flatrate"),
                   ("Apple TV Store", "GB", "buy"), ("Amazon Video", "AU", "rent")}
MOVIE_DATES = {("GB", 3, "2021-10-21"), ("DE", 3, "2021-09-16")}
MOVIE_CERTS = {("GB", "12A"), ("DE", "12")}
# A show's detail: Canada and Mexico on Netflix; an Australian and a Brazilian rating; no release dates.
SHOW = {
    "id": 50, "name": "Squid Game",
    "watch/providers": {"results": {"CA": {"flatrate": [_entry(8, "Netflix")]},
                                    "MX": {"flatrate": [_entry(8, "Netflix")]}}},
    "content_ratings": {"results": [{"iso_3166_1": "AU", "rating": "MA 15+"}, {"iso_3166_1": "BR", "rating": "16"}]},
}
# A valid answer with nothing for the ten: the eight only.
ONLY_THE_EIGHT = {
    "id": 400, "title": "Heat",
    "watch/providers": {"results": {"US": {"flatrate": [_entry(8, "Netflix")]}}},
    "release_dates": {"results": [
        {"iso_3166_1": "US", "release_dates": [{"certification": "R", "release_date": "1995-12-15" + T, "type": 3}]}]},
}

SUMMARY_RE = re.compile(
    r"(?m)^\[MORE_COUNTRIES\] SUMMARY processed=(\d+) provider_rows=(\d+) release_date_rows=(\d+) "
    r"certification_rows=(\d+) no_data=(\d+) missing=(\d+) errors=(\d+) budget_hit=(\d) cursor=(\S+) "
    r"titles_left=(\S+) titles_per_s=(\S+) workers=(\d+)$")
KEYS = ("processed", "provider_rows", "release_date_rows", "certification_rows", "no_data", "missing", "errors",
        "budget_hit", "cursor", "titles_left", "titles_per_s", "workers")


class _MQuery(_Query):
    """test_backfill_regions' query, with a delete or an UPDATE recorded (never applied), and the
    stored streaming rows answered to a select of their table."""

    def delete(self, *a, **kw): return self._op("delete", *a, **kw)
    def update(self, *a, **kw): return self._op("update", *a, **kw)
    def in_(self, *a, **kw): return self._op("in_", *a, **kw)

    def execute(self):
        change = self.first("delete") or self.first("update")
        if change is not None:
            self.db.requests.append(self.table)
            self.db.changes.append((change[0], self.table, change[1]))
            return _ns(data=[])
        if self.table == STREAMING and self.first("upsert") is None:
            self.db.requests.append(self.table)
            if self.table in self.db.missing:
                raise self.db.missing[self.table]
            if self.db.transient:
                raise self.db.transient.pop(0)
            rows = list(self.db.stored)
            for _, (column, value), _ in [o for o in self.ops if o[0] == "eq"]:
                rows = [r for r in rows if r.get(column) == value]
            return _ns(data=copy.deepcopy(rows))
        return super().execute()


class _MDb(_Db):
    """test_backfill_regions' database, with the REAL streaming writers, the REAL expiry delete and the
    REAL streaming_last_checked stamp over its recording client: a delete or an UPDATE any of them sent
    would be recorded."""

    insert_streaming_rows = SupabaseClient.insert_streaming_rows
    upsert_streaming_availability = SupabaseClient.upsert_streaming_availability
    sync_streaming_providers = SupabaseClient.sync_streaming_providers
    expire_streaming_providers = SupabaseClient.expire_streaming_providers
    update_streaming_last_checked = SupabaseClient.update_streaming_last_checked

    def __init__(self, titles, stored=(), **kwargs):
        super().__init__(titles, **kwargs)
        self.stored, self.changes = [dict(r) for r in stored], []

    def table(self, name):
        return _MQuery(self, name)

    def rows(self, table):
        return [row for name, rows, _ in self.upserts if name == table for row in rows]

    def providers(self, media_id=None):
        return {(r["provider_name"], r["region"], r["monetization_type"]) for r in self.rows(STREAMING)
                if media_id is None or r["media_id"] == media_id}


class _MTmdb(TmdbClient):
    """TmdbClient's REAL get_watch_providers; _get answers canned details by path, raises the
    failures asked for, and records every request."""

    def __init__(self, details=None, fail=None):
        self.details, self.fail, self.asked = dict(details or {}), dict(fail or {}), []

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        self.asked.append((path, params, quiet_statuses))
        if path in self.fail:
            raise self.fail[path]
        return copy.deepcopy(self.details.get(path, MOVIE if path.startswith("/movie/") else SHOW))


def _main(db, tmdb, env=None):
    out, code = io.StringIO(), 0
    with mock.patch.dict(os.environ, env if env is not None else ENV, clear=True), \
            mock.patch.object(mod, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        try:
            mod.main(clock=_Clock(), sleep=lambda s: None)
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, m.groups())) if m else None


class TheWalkTest(unittest.TestCase):

    def test_m1_one_request_a_title_and_rows_in_the_three_tables_for_the_ten_only(self):
        self.assertEqual(CURATED_REGIONS, THE_EIGHT + THE_TEN)
        self.assertEqual(mod.NEW_REGIONS, THE_TEN)
        # 531 is Paramount's subscription under the name the app knows; TMDB's own name is carried by neither.
        self.assertEqual(PROVIDER_NAME_BY_ID, {350: "Apple TV Plus", 531: "Paramount Plus Premium"})
        self.assertNotIn("Paramount Plus", ALLOWED_PROVIDERS)
        self.assertIn("Paramount Plus Premium", ALLOWED_PROVIDERS)
        self.assertNotIn("Canal+", ALLOWED_PROVIDERS)

        # The movie already holds two rows TMDB's answer no longer lists, one of the eight and one of the ten.
        stale = [{"id": "s-us", "media_id": "uuid-movie-100", "provider_name": "Hulu", "region": "US",
                  "monetization_type": "flatrate"},
                 {"id": "s-gb", "media_id": "uuid-movie-100", "provider_name": "Hulu", "region": "GB",
                  "monetization_type": "flatrate"}]
        db, tmdb = _MDb([("movie", 100), ("tv", 50)], stored=stale), _MTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        # The fail-fast reads the three tables, in order, before the cursor.
        self.assertEqual(db.requests[:4], [STREAMING, "media_release_dates", "media_certifications", "bot_state"])
        # ONE request a title: the detail with watch/providers and its regional sub-resource, a 404 quiet.
        self.assertEqual(tmdb.asked, [("/movie/100", {"append_to_response": "watch/providers,release_dates"}, QUIET_404),
                                      ("/tv/50", {"append_to_response": "watch/providers,content_ratings"}, QUIET_404)])
        # The ten only: not the US, Mexico or Brazil (the eight's writers keep those), not Japan; a carried name only.
        self.assertEqual(db.providers("uuid-movie-100"), MOVIE_PROVIDERS)
        self.assertEqual(db.providers("uuid-tv-50"), {("Netflix", "CA", "flatrate")})
        self.assertEqual({(r["region"], r["release_type"], r["release_date"]) for r in db.rows("media_release_dates")},
                         MOVIE_DATES)
        self.assertEqual({(r["media_id"], r["region"], r["certification"]) for r in db.rows("media_certifications")},
                         {("uuid-movie-100", region, c) for region, c in MOVIE_CERTS} | {("uuid-tv-50", "AU", "MA 15+")})
        # An insert, as upsert_streaming_availability sends it: first_seen_at left to the server, duplicates ignored.
        self.assertTrue(all(set(r) == {"media_id", "provider_name", "region", "monetization_type"}
                            for r in db.rows(STREAMING)))
        self.assertEqual([kw for name, _, kw in db.upserts if name == STREAMING], [CONFLICT, CONFLICT])
        self.assertEqual({name for name, _, _ in db.upserts}, {STREAMING, "media_release_dates", "media_certifications"})
        # Nothing deleted, nothing updated: no old row (both stale rows stay), no media row (is_streamable_now,
        # streaming_last_checked).
        self.assertEqual(db.changes, [])
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: summary[k] for k in KEYS[:8]},
                         {"processed": "2", "provider_rows": "5", "release_date_rows": "2", "certification_rows": "3",
                          "no_data": "0", "missing": "0", "errors": "0", "budget_hit": "0"})
        # Its OWN cursor: never the regional, translations or countries one.
        self.assertEqual(db.state, {"backfill_more_countries_cursor": {"media_type": "tv", "after": 50}})

        # Controls, on the same fake after the walk: the nightly's reconciling writer deletes the rows the answer
        # lacks, and its stamp is an UPDATE of media; both are seen.
        with contextlib.redirect_stdout(io.StringIO()):
            db.sync_streaming_providers("uuid-movie-100", {"GB": {"flatrate": ["Netflix"]}})
            db.update_streaming_last_checked("uuid-movie-100")
        self.assertEqual([(kind, table) for kind, table, _ in db.changes], [("delete", STREAMING), ("update", "media")])

        # The four sites call write_regional_info without regions: the default keeps the eighteen (the US and
        # the ten), never Japan; the walk passes its ten.
        sites = _MDb([])
        self.assertEqual(write_regional_info(sites, "uuid-1", "movie", MOVIE["release_dates"]), (3, 3))
        self.assertEqual({(r["region"], r["certification"]) for r in sites.rows("media_certifications")},
                         {("US", "PG-13")} | MOVIE_CERTS)

    def test_m2_a_refused_provider_insert_is_the_titles_error_and_the_cursor_stays_before_it(self):
        refused = _ApiError("23514", "new row violates check constraint")
        db, tmdb = _MDb([("movie", 100), ("movie", 200)], plan={STREAMING: [None, refused]}), _MTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: summary[k] for k in ("processed", "provider_rows", "errors", "cursor")},
                         {"processed": "2", "provider_rows": "4", "errors": "1", "cursor": "movie:100"})
        self.assertIn("[MORE_COUNTRIES] movie/200: _ApiError: new row violates check constraint (code 23514)", out)
        self.assertEqual(db.state["backfill_more_countries_cursor"], {"media_type": "movie", "after": 100})
        # Control: with nothing refused, the same walk passes the last title.
        db, tmdb = _MDb([("movie", 100), ("movie", 200)]), _MTmdb()
        out, code = _main(db, tmdb)
        self.assertEqual((code, db.state["backfill_more_countries_cursor"]), (0, {"media_type": "movie", "after": 200}))

        # Why its own insert: the old writer swallows the same refusal; the new one raises it.
        kept = {"GB": {"flatrate": ["Netflix"], "rent": [], "buy": []}}
        db = _MDb([], fail_writes={STREAMING})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertIsNone(db.upsert_streaming_availability("uuid-1", kept))
        with self.assertRaises(_ApiError):
            db.insert_streaming_rows("uuid-1", kept)
        # It returns the rows sent, and makes no request when there are none.
        db = _MDb([])
        self.assertEqual(db.insert_streaming_rows("uuid-1", kept), 1)
        self.assertEqual(db.insert_streaming_rows("uuid-1", {"GB": {"flatrate": [], "rent": [], "buy": []}}), 0)
        self.assertEqual(db.requests, [STREAMING])

    def test_m3_an_answer_without_providers_or_its_appended_list_is_an_error_and_nothing_for_the_ten_is_no_data(self):
        details = {
            "/movie/100": {k: v for k, v in MOVIE.items() if k != "watch/providers"},       # no providers
            "/movie/200": {k: v for k, v in MOVIE.items() if k != "release_dates"},         # no appended list
            "/movie/300": dict(MOVIE, **{"watch/providers": {"results": []}}),               # not an answer about providers
            "/movie/400": ONLY_THE_EIGHT,                                                     # nothing for the ten
            "/tv/50": dict(SHOW, content_ratings={"results": None}),                         # no list under it
        }
        titles = [("movie", 100), ("movie", 200), ("movie", 300), ("movie", 400), ("tv", 50), ("tv", 60)]
        db, tmdb = _MDb(titles), _MTmdb(details, fail={"/tv/60": _http(404)})
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: summary[k] for k in KEYS[:7]},
                         {"processed": "6", "provider_rows": "0", "release_date_rows": "0", "certification_rows": "0",
                          "no_data": "1", "missing": "1", "errors": "4"})
        self.assertEqual([line.split(":")[0] for line in out.splitlines() if "MoreCountriesMissing" in line],
                         ["[MORE_COUNTRIES] movie/100", "[MORE_COUNTRIES] movie/200", "[MORE_COUNTRIES] movie/300",
                          "[MORE_COUNTRIES] tv/50"])
        # Nothing was written for any of them, and nothing for the eight of the valid one.
        self.assertEqual(db.upserts, [])
        self.assertEqual(len(tmdb.asked), len(titles))


class TheDoorTest(unittest.TestCase):

    def test_m4_the_door_reads_the_countries_the_app_shows(self):
        # B5.26: every country the writers keep but SA, which the app does not show.
        self.assertEqual(filters.DOOR_REGIONS, tuple(r for r in CURATED_REGIONS if r != "SA"))
        self.assertIn("SA", CURATED_REGIONS)
        asking = {"title": "Quiet", "poster_path": "/q.jpg", "original_language": "en", "adult": False,
                  "vote_count": 10, "popularity": 1.0, "release_date": "2001-01-01"}
        today = date(2026, 12, 28)
        self.assertEqual(filters.door_verdict(asking, today=today), filters.DOOR_ASK)
        tmdb = _MTmdb()

        def only_in(region):
            return tmdb.get_watch_providers(1, "movie", data={"results": {region: {"flatrate": [_entry(8, "Netflix")]}}})
        # The writers' parse carries Saudi Arabia...
        self.assertEqual(only_in("SA")["SA"]["flatrate"], ["Netflix"])
        # ...and the door does not read it: the title stays out.
        self.assertFalse(filters.passes_catalogue_door(asking, only_in("SA"), today=today))
        # Controls: the same provider in a country the app shows lets it in, one it always showed or a new one.
        for region in ("CL", "GB"):
            with self.subTest(region=region):
                self.assertTrue(filters.passes_catalogue_door(asking, only_in(region), today=today))


class MoreCountriesJobTest(unittest.TestCase):

    def test_m5_backfills_yml_carries_more_countries_once_and_its_job_runs_the_script(self):
        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("more-countries"), 1)
        self.assertEqual(options.index("more-countries") + 1, options.index("episodes"))
        self.assertEqual(options[-3:], ["episodes", "renamed-providers", "mixed-titles"])

        job = _job(text, "backfill-more-countries")
        self.assertIn("    if: github.event.inputs.job == 'more-countries'\n", job)
        self.assertRegex(job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", job), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        # The three secrets on the script's step, and on no other.
        job_steps = steps(job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual([(secrets_named(s), step_env(s)) for s in job_steps if s not in script], [([], [])] * 3)
        # In neither full sequence, and no schedule.
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            self.assertNotIn("bot.backfill_more_countries", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("\n  schedule:", text)
        # The knobs: 170 minutes (inside the job's 180) and eight workers, read under their own names.
        self.assertEqual((mod.DEFAULT_MORE_COUNTRIES_TIME_BUDGET_MIN, mod.MAX_MORE_COUNTRIES_TIME_BUDGET_MIN), (170, 170))
        self.assertEqual((mod.DEFAULT_MORE_COUNTRIES_WORKERS, mod.MAX_MORE_COUNTRIES_WORKERS), (8, 16))
        for name, raw, bounds in (("MORE_COUNTRIES_TIME_BUDGET_MIN", "171", "1 and 170"),
                                  ("MORE_COUNTRIES_WORKERS", "17", "1 and 16")):
            with self.subTest(name=name):
                db, tmdb = _MDb([("movie", 100)]), _MTmdb()
                out, code = _main(db, tmdb, env={**ENV, name: raw})
                self.assertEqual(code, 1)
                self.assertIn(f"[MORE_COUNTRIES] ERROR: {name} must be between {bounds} (got {raw!r}).", out)
                self.assertEqual((tmdb.asked, db.requests), ([], []))
        # Control: inside their ranges the same run walks.
        db, tmdb = _MDb([("movie", 100)]), _MTmdb()
        out, code = _main(db, tmdb, env={**ENV, "MORE_COUNTRIES_TIME_BUDGET_MIN": "170"})
        self.assertEqual((code, len(tmdb.asked)), (0, 1))


if __name__ == "__main__":
    unittest.main()
