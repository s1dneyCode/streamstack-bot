"""
Unit tests for bot/backfill_countries.py (RUN B5.15 · 2): every title's TMDb
countries (origin_country, production_countries) into public.media, once — on
the regional backfill's ONE walker (bot/backfill_regions.run) with its own Walk.

  K1 the walk writes both columns through write_title_countries, from ONE plain
     detail request a title (no append, a 404 quiet), under its OWN cursor;
  K2 a detail without both keys is that title's error, never a write and never
     no_data; a 404 is missing; fifty keyless details in a row stop the run red
     with the cursor before them — how a wrong field name shows on the first
     page instead of after the whole catalog;
  K3 the fail-fast probes public.media for both columns (regions and
     translations still probe media_id on their own tables), and a missing
     column stops the run before the cursor and before any TMDb request, in one
     line naming media_pais_origen_20261220_migracion.sql;
  K4 backfills.yml carries `countries` once, and its job runs the script as the
     translations job runs its own;
  K5 the knobs default to 170 minutes and eight workers (the pace "about two
     dispatches" rests on), are read under their own names, and are refused
     outside their ranges before any request.

Fakes only: tests/test_backfill_regions.py's database and clock, with every
select and UPDATE recorded and the REAL countries writer, and a TMDb client
whose _get answers canned details. No network, no database. Run from the repo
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
from unittest import mock

from bot import backfill_countries as mod
from bot import backfill_regions, backfill_translations
from bot.supabase_client import ORIGIN_MIGRATION, SupabaseClient
from tests.test_backfill_dark_logos import _job
from tests.test_backfill_regions import TITLES, _Clock, _Db, _http, _ns, _Query
from tests.test_backfill_regions import _ApiError
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps
from tests.test_workflow_tmdb_mirror import IMAGE_WRITERS

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key", "COUNTRIES_WORKERS": "1"}
RUN_LINE = "python -m bot.backfill_countries"
QUIET_404 = frozenset({404})
PROBE = ("media", ("origin_country,production_countries",))

# A movie's and a show's details as TMDb answers them, and what each UPDATE carries.
MOVIE = {"title": "Dune", "origin_country": ["us"],
         "production_countries": [{"iso_3166_1": "US", "name": "United States of America"},
                                  {"iso_3166_1": "GB", "name": "United Kingdom"}]}
SHOW = {"name": "Squid Game", "origin_country": ["KR"], "production_countries": []}
MOVIE_ROW = {"origin_country": ["US"], "production_countries": ["US", "GB"]}
SHOW_ROW = {"origin_country": ["KR"], "production_countries": []}

SUMMARY_RE = re.compile(
    r"(?m)^\[COUNTRIES\] SUMMARY processed=(\d+) country_rows=(\d+) no_data=(\d+) missing=(\d+) errors=(\d+) "
    r"budget_hit=(\d) cursor=(\S+) titles_left=(\S+) titles_per_s=(\S+) workers=(\d+)$")
KEYS = ("processed", "country_rows", "no_data", "missing", "errors", "budget_hit", "cursor", "titles_left",
        "titles_per_s", "workers")


class _CQuery(_Query):
    """test_backfill_regions' query, with every select recorded and an UPDATE recorded (not applied)."""

    def select(self, *a, **kw):
        self.db.selects.append((self.table, a))
        return super().select(*a, **kw)

    def update(self, *a, **kw):
        return self._op("update", *a, **kw)

    def execute(self):
        update = self.first("update")
        if update is None:
            return super().execute()
        self.db.requests.append(self.table)
        if self.table in self.db.missing:
            raise self.db.missing[self.table]
        self.db.updates.append((self.table, update[1][0], [o[1] for o in self.ops if o[0] == "eq"]))
        return _ns(data=[])


class _CDb(_Db):
    """test_backfill_regions' database, with the REAL countries writer over its recording client."""

    update_title_countries = SupabaseClient.update_title_countries

    def __init__(self, titles, **kwargs):
        super().__init__(titles, **kwargs)
        self.selects, self.updates = [], []

    def table(self, name):
        return _CQuery(self, name)

    def written(self):
        """Each title's UPDATE of media, by media_id."""
        return {eqs[0][1]: payload for table, payload, eqs in self.updates if table == "media"}


class _CTmdb:
    """TmdbClient._get per title: canned details by path, raised errors, every request recorded."""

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


def _run(db, tmdb):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        stats = backfill_regions.run(db, tmdb, clock=_Clock(), sleep=lambda s: None, walk=mod.WALK)
    return out.getvalue(), stats


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, m.groups())) if m else None


class TheWalkTest(unittest.TestCase):

    def test_k1_the_walk_writes_both_columns_from_one_plain_detail_request_a_title(self):
        db, tmdb = _CDb(TITLES), _CTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 0, out)
        # ONE request a title, the plain detail: no append, a 404 quiet (counted, not shouted).
        self.assertEqual(tmdb.asked, [(f"/{media_type}/{tmdb_id}", None, QUIET_404) for media_type, tmdb_id in TITLES])
        self.assertEqual(db.written(), {f"uuid-{media_type}-{tmdb_id}": MOVIE_ROW if media_type == "movie" else SHOW_ROW
                                        for media_type, tmdb_id in TITLES})
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual({k: summary[k] for k in ("processed", "country_rows", "no_data", "missing", "errors", "cursor")},
                         {"processed": "6", "country_rows": "6", "no_data": "0", "missing": "0", "errors": "0",
                          "cursor": "tv:60"})
        # Its OWN cursor: never the regional one, never the translations one.
        self.assertEqual(db.state, {"backfill_countries_cursor": {"media_type": "tv", "after": 60}})

    def test_k2_a_detail_without_both_keys_is_an_error_never_a_write(self):
        details = {"/movie/200": {"title": "Arrival", "origin_country": ["US"]},     # production_countries absent
                   "/movie/300": {"title": "Heat"}}                                  # neither
        db, tmdb = _CDb(TITLES), _CTmdb(details, fail={"/movie/400": _http(404)})
        out, stats = _run(db, tmdb)

        self.assertIsNone(stats["failed"], out)
        self.assertEqual(set(db.written()), {"uuid-movie-100", "uuid-tv-50", "uuid-tv-60"})   # the others were written
        summary = _summary(out)
        self.assertEqual({k: summary[k] for k in ("country_rows", "no_data", "missing", "errors")},
                         {"country_rows": "3", "no_data": "0", "missing": "1", "errors": "2"})
        self.assertEqual([line.split(":")[0] for line in out.splitlines() if "CountriesMissing" in line],
                         ["[COUNTRIES] movie/200", "[COUNTRIES] movie/300"])

        # Fifty keyless details in a row stop the run red, with the cursor before them.
        many = [("movie", 1000 + n) for n in range(backfill_regions.ERRORS_IN_A_ROW_MAX + 5)]
        db = _CDb(many)
        tmdb = _CTmdb({f"/movie/{tmdb_id}": {"title": "Keyless"} for _, tmdb_id in many[1:]})
        out, stats = _run(db, tmdb)

        self.assertEqual(stats["failed"], "errors in a row")
        self.assertEqual(stats["processed"], 1 + backfill_regions.ERRORS_IN_A_ROW_MAX)
        self.assertEqual(set(db.written()), {"uuid-movie-1000"})
        self.assertEqual(db.state["backfill_countries_cursor"], {"media_type": "movie", "after": 1000})

    def test_k3_the_probe_reads_both_columns_on_media_and_a_missing_one_stops_before_tmdb(self):
        db = _CDb(TITLES, missing={"media": _ApiError("42703", "column media.origin_country does not exist")})
        tmdb = _CTmdb()
        out, code = _main(db, tmdb)

        self.assertEqual(code, 1, out)
        lines = [line for line in out.splitlines() if ORIGIN_MIGRATION in line]
        self.assertEqual(len(lines), 1, out)
        self.assertTrue(lines[0].startswith("[COUNTRIES] ERROR: "), lines)
        self.assertEqual(tmdb.asked, [])                         # before any TMDb request
        self.assertEqual((db.requests, db.selects), (["media"], [PROBE]))   # the probe alone: no cursor, no write
        self.assertIsNone(_summary(out))
        # Positive control: with the columns there, the same probe passes and the walk asks TMDb.
        db, tmdb = _CDb(TITLES), _CTmdb()
        out, code = _main(db, tmdb)
        self.assertEqual((code, len(tmdb.asked), db.selects[0]), (0, len(TITLES), PROBE))
        # The regional and translations walks still probe media_id on their own tables.
        self.assertEqual((backfill_regions.REGIONS_WALK.probe, backfill_translations.WALK.probe), ("media_id", "media_id"))

    def test_k5_the_knobs_default_to_the_jobs_budget_and_eight_workers_and_are_refused_outside_their_range(self):
        self.assertEqual((mod.DEFAULT_COUNTRIES_TIME_BUDGET_MIN, mod.MAX_COUNTRIES_TIME_BUDGET_MIN), (170, 170))
        self.assertEqual((mod.DEFAULT_COUNTRIES_WORKERS, mod.MAX_COUNTRIES_WORKERS), (8, 16))
        # Each knob is read under its own name: a value outside its range is refused before any request.
        for name, raw, bounds in (("COUNTRIES_TIME_BUDGET_MIN", "0", "1 and 170"),
                                  ("COUNTRIES_TIME_BUDGET_MIN", "171", "1 and 170"),
                                  ("COUNTRIES_WORKERS", "0", "1 and 16"), ("COUNTRIES_WORKERS", "17", "1 and 16"),
                                  ("COUNTRIES_WORKERS", "x", "1 and 16")):
            with self.subTest(name=name, raw=raw):
                db, tmdb = _CDb(TITLES), _CTmdb()
                out, code = _main(db, tmdb, env={**ENV, name: raw})
                self.assertEqual(code, 1)
                self.assertIn(f"[COUNTRIES] ERROR: {name} must be between {bounds} (got {raw!r}).", out)
                self.assertEqual((tmdb.asked, db.requests), ([], []))
        # Control: without the knobs, main() walks every title with eight workers (one TMDb client for all) —
        # the pace the "about two dispatches" rests on.
        db, tmdb = _CDb(TITLES), _CTmdb()
        out, code = _main(db, tmdb, env={k: v for k, v in ENV.items() if k != "COUNTRIES_WORKERS"})
        summary = _summary(out)
        self.assertIsNotNone(summary, out)
        self.assertEqual((code, summary["workers"], summary["processed"], len(tmdb.asked)), (0, "8", "6", len(TITLES)))


class CountriesJobTest(unittest.TestCase):

    def test_k4_backfills_yml_carries_countries_once_and_its_job_runs_the_script(self):
        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("countries"), 1)
        self.assertEqual(options.count("translations"), 1)       # control: the scan reads the dropdown

        job = _job(text, "backfill-countries")
        self.assertIn("    if: github.event.inputs.job == 'countries'\n", job)
        self.assertRegex(job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", job), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        self.assertLessEqual(mod.MAX_COUNTRIES_TIME_BUDGET_MIN + 10, 180)
        # The three secrets on the script's step, and on no other.
        job_steps = steps(job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual([(secrets_named(s), step_env(s)) for s in job_steps if s not in script], [([], [])] * 3)
        self.assertEqual(secrets_named(job), SECRETS)
        # In neither full sequence, and no image writer.
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            self.assertNotIn("bot.backfill_countries", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("backfill_countries", IMAGE_WRITERS)


if __name__ == "__main__":
    unittest.main()
