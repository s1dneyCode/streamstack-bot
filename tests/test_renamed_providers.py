"""
Unit tests for the renamed provider (RUN B5.21): TMDB renamed Apple's
subscription, provider_id 350, from "Apple TV Plus" to "Apple TV", and the app
knows only the old name, so every writer dropped it.

  R1 get_watch_providers gives id 350 the name the app knows, whatever TMDB
     calls it; id 2 named "Apple TV" (the store, under buy) keeps TMDB's name;
     the mapped name appears once in its list; record_providers writes its row
     and answers streamable only when it is under the US flatrate list;
  R2 bot/refresh_renamed_providers.py, with two countries listing the same
     show: one request for it, its rows written, its stale row gone,
     is_streamable_now true, another title's rows untouched, a movie with the
     same number as a listed show not touched, a title we do not have not
     added; the SUMMARY, then the DROPPED_PROVIDERS line; launched again it
     removes nothing;
  R3 one title failing (a request that raises, an answer not about providers)
     is errors=1 and exit 1, the next title is still written, and no line
     carries the api_key; a 404 is `missing`, not an error;
  R4 the discover failing, the catalogue read failing, and an id TMDB lists no
     title for: exit 1 in one line, before any write and any providers request;
  R5 get_discover_by_provider sends the region asked for ("US" when none is) and
     stops at TMDB's total_pages; backfills.yml carries `renamed-providers` once,
     just above `mixed-titles`, and its job runs the script with the three
     secrets on that step only;
  R6 (B5.25 · 2) the two Apple TV channels TMDB spells otherwise, "Paramount
     Plus Apple TV channel" and "AMC Plus Apple TV Channel", compared whole, in
     lower case and stripped, get ALLOWED_PROVIDERS' spelling, so the writers
     keep them; a name that only contains one of them keeps TMDB's.

Fakes only: tests/test_fix_mixed_titles.py's database (tables as lists, every
operation recorded, a select answering only the columns it asks for) under the
REAL SupabaseClient.sync_streaming_providers, and a TmdbClient whose _get
answers canned payloads (the REAL get_discover_by_provider and
get_watch_providers read them). No network, no database. Run from the repo root:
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

import requests

from bot import refresh_renamed_providers as mod
from bot.supabase_client import ALLOWED_PROVIDERS
from bot.sync_changes import record_providers
from bot.tmdb import CURATED_REGIONS, TmdbClient
from tests.test_backfill_dark_logos import _job
from tests.test_fix_mixed_titles import ENV, _Client, _Db, _Query, _Store
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps

RUN_LINE = "python -m bot.refresh_renamed_providers"
SUMMARY_RE = re.compile(r"(?m)^\[RENAMED\] SUMMARY found=(\d+) in_catalogue=(\d+) written=(\d+) "
                        r"kept_name=(\d+) missing=(\d+) errors=(\d+)$")
KEYS = ("found", "in_catalogue", "written", "kept_name", "missing", "errors")


def _entry(provider_id, name):
    return {"provider_id": provider_id, "provider_name": name, "logo_path": "/x.jpg", "display_priority": 1}


def _http_error(status, url):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(f"{status} Error for url: {url}", response=response)


# ── TMDB ──────────────────────────────────────────────────────────────────────

class _Tmdb(TmdbClient):
    """TmdbClient's REAL get_discover_by_provider and get_watch_providers; _get
    answers canned payloads. *discover*: {(media_type, provider_id, region):
    [ids of page 1, ids of page 2, ...]}; an absent key is one empty page."""

    def __init__(self, discover=None, providers=None, fail=None):
        self.discover, self.providers, self.fail, self.asked = discover or {}, providers or {}, fail or {}, []
        self.quiet = {}

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        params = dict(params or {})
        self.asked.append((path, params))
        self.quiet[path] = quiet_statuses
        if path in self.fail:
            raise self.fail[path]
        if path.startswith("/discover/"):
            media_type = path.rsplit("/", 1)[1]
            pages = self.discover.get((media_type, params["with_watch_providers"], params["watch_region"]), [[]])
            page = params["page"]
            ids = pages[page - 1] if page <= len(pages) else []
            return {"page": page, "results": [{"id": i, "name": f"#{i}", "title": f"#{i}"} for i in ids],
                    "total_pages": len(pages), "total_results": sum(map(len, pages))}
        return copy.deepcopy(self.providers[path])

    def provider_requests(self):
        return [path for path, _ in self.asked if path.endswith("/watch/providers")]


# ── the scene ─────────────────────────────────────────────────────────────────

TED, SILO, SEVERANCE, SHOW_555, CODA = 97546, 125988, 95396, 555, 776503
MEDIA = [
    {"id": "m-ted", "tmdb_id": TED, "media_type": "tv", "title": "Ted Lasso", "is_streamable_now": False},
    {"id": "m-silo", "tmdb_id": SILO, "media_type": "tv", "title": "Silo", "is_streamable_now": False},
    {"id": "m-sev", "tmdb_id": SEVERANCE, "media_type": "tv", "title": "Severance", "is_streamable_now": False},
    # The same number as a show TMDB lists: a movie, never touched.
    {"id": "m-555", "tmdb_id": SHOW_555, "media_type": "movie", "title": "A Movie Numbered 555"},
    {"id": "m-other", "tmdb_id": 42, "media_type": "movie", "title": "Another Title"},
]
STREAMING = [
    {"id": "s-ted-old", "media_id": "m-ted", "provider_name": "Amazon Prime Video", "region": "BR",
     "monetization_type": "flatrate"},
    {"id": "s-other", "media_id": "m-other", "provider_name": "Netflix", "region": "US",
     "monetization_type": "flatrate"},
    {"id": "s-555", "media_id": "m-555", "provider_name": "Hulu", "region": "US", "monetization_type": "flatrate"},
]
# Ted Lasso listed by two countries; Silo, Severance and a show numbered 555 by one; CODA, a movie
# we do not have, by the US. The US show list runs to a second page.
DISCOVER = {
    ("tv", 350, "US"): [[TED, SILO], [SHOW_555]],
    ("tv", 350, "MX"): [[TED]],
    ("tv", 350, "BR"): [[SEVERANCE]],
    ("movie", 350, "US"): [[CODA]],
}
PROVIDERS = {
    f"/tv/{TED}/watch/providers": {"id": TED, "results": {
        "US": {"flatrate": [_entry(350, "Apple TV")], "buy": [_entry(2, "Apple TV Store")]},
        "MX": {"flatrate": [_entry(350, "Apple TV")]}}},
    f"/tv/{SILO}/watch/providers": {"id": SILO, "results": {
        "US": {"flatrate": [_entry(350, "Apple TV"), _entry(2243, "Apple TV Amazon Channel")]}}},
    # Listed by the discover, and its providers page no longer names Apple's subscription.
    f"/tv/{SEVERANCE}/watch/providers": {"id": SEVERANCE, "results": {
        "BR": {"flatrate": [_entry(119, "Amazon Prime Video")]}}},
    # Only a name the app does not carry: the check is stamped and nothing else is written (R4).
    "/movie/42/watch/providers": {"id": 42, "results": {
        "US": {"flatrate": [_entry(2243, "Apple TV Amazon Channel")]}}},
}
TED_ROWS = {("Apple TV Plus", "US", "flatrate"), ("Apple TV Store", "US", "buy"), ("Apple TV Plus", "MX", "flatrate")}


def _scene(fail=None, providers=None, discover=None):
    store = _Store(MEDIA)
    store.tables["streaming_availability"] = [dict(r) for r in STREAMING]
    tmdb = _Tmdb(discover=DISCOVER if discover is None else discover,
                 providers={**PROVIDERS, **(providers or {})}, fail=fail)
    return store, tmdb


def _rows(store, media_id):
    return {(r["provider_name"], r["region"], r["monetization_type"])
            for r in store.tables["streaming_availability"] if r["media_id"] == media_id}


def _media(store, media_id):
    return next(r for r in store.tables["media"] if r["id"] == media_id)


def _writes(store, since=0):
    return [e for e in store.log[since:] if e[0] in ("upsert", "update", "delete")]


def _main(store, tmdb, db=None):
    db, out, code = db or _Db(store), io.StringIO(), 0
    # B5.22: the script asks every id of PROVIDER_NAME_BY_ID, and this fake TMDB lists nothing under 531.
    with mock.patch.dict(os.environ, ENV, clear=True), \
            mock.patch.object(mod, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(mod, "PROVIDER_NAME_BY_ID", {350: "Apple TV Plus"}), \
            contextlib.redirect_stdout(out):
        try:
            mod.main()
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code or 0


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, (int(g) for g in m.groups()))) if m else None


# ── R1: the name, by id ───────────────────────────────────────────────────────

class NameByIdTest(unittest.TestCase):

    def test_r1_id_350_is_kept_as_apple_tv_plus_and_the_store_keeps_its_name(self):
        payload = {"id": TED, "results": {
            "US": {"flatrate": [_entry(8, "Netflix"), _entry(350, "Apple TV"), _entry(350, "Apple TV Plus")],
                   "rent": [_entry(3, "Google Play Movies"), _entry(350, "Apple TV")],
                   "buy": [_entry(2, "Apple TV")]},
            "MX": {"flatrate": [_entry(350, "Apple TV+")]}}}
        providers = TmdbClient(api_key="fake-tmdb-key").get_watch_providers(TED, "tv", data=payload)
        # The subscription under the name the app knows, under any kind, once, in TMDB's order; any other
        # entry keeps TMDB's name, and the store's old name is not turned into a subscription.
        self.assertEqual(providers["US"], {"flatrate": ["Netflix", "Apple TV Plus"],
                                           "rent": ["Google Play Movies", "Apple TV Plus"], "buy": ["Apple TV"]})
        self.assertEqual(providers["MX"], {"flatrate": ["Apple TV Plus"], "rent": [], "buy": []})
        self.assertEqual(providers["BR"], {"flatrate": [], "rent": [], "buy": []})
        self.assertEqual(list(providers), list(CURATED_REGIONS))

        # record_providers keeps the mapped name: its rows, and streamable from the US flatrate list.
        store = _Store(MEDIA)
        dropped = {}
        self.assertEqual(record_providers(_Db(store), "m-ted", providers, dropped), (True, True))
        self.assertEqual(_rows(store, "m-ted"), {("Apple TV Plus", "US", "flatrate"), ("Netflix", "US", "flatrate"),
                                                 ("Apple TV Plus", "US", "rent"), ("Apple TV Plus", "MX", "flatrate")})
        self.assertEqual(dropped, {"Google Play Movies": 1, "Apple TV": 1})

        # Control: the mapped name outside the US writes its row and is not streamable.
        store, dropped = _Store(MEDIA), {}
        mexico = TmdbClient(api_key="fake-tmdb-key").get_watch_providers(
            TED, "tv", data={"results": {"MX": {"flatrate": [_entry(350, "Apple TV")]}}})
        self.assertEqual(record_providers(_Db(store), "m-ted", mexico, dropped), (True, False))
        self.assertEqual(_rows(store, "m-ted"), {("Apple TV Plus", "MX", "flatrate")})
        self.assertEqual(dropped, {})

    def test_r6_the_two_apple_tv_channels_get_the_spelling_the_app_knows(self):
        payload = {"results": {
            "US": {"flatrate": [_entry(1853, "Paramount Plus Apple TV channel"),
                                _entry(1854, " amc plus apple tv channel "),
                                _entry(1855, "AMC Plus Apple TV Channel"),          # already right: once
                                _entry(1856, "Paramount Plus Apple TV channel 4K")]},  # not the whole name
            "MX": {"rent": [_entry(1853, "PARAMOUNT PLUS APPLE TV CHANNEL")]}}}
        providers = TmdbClient(api_key="fake-tmdb-key").get_watch_providers(TED, "tv", data=payload)
        self.assertEqual(providers["US"]["flatrate"], ["Paramount Plus Apple TV Channel", "AMC Plus Apple TV Channel",
                                                       "Paramount Plus Apple TV channel 4K"])
        self.assertEqual(providers["MX"], {"flatrate": [], "rent": ["Paramount Plus Apple TV Channel"], "buy": []})
        self.assertLessEqual({"Paramount Plus Apple TV Channel", "AMC Plus Apple TV Channel"}, ALLOWED_PROVIDERS)

        # The writers keep both; only the name that is not one of the two is dropped.
        store, dropped = _Store(MEDIA), {}
        self.assertEqual(record_providers(_Db(store), "m-ted", providers, dropped), (True, True))
        self.assertEqual(_rows(store, "m-ted"), {("Paramount Plus Apple TV Channel", "US", "flatrate"),
                                                 ("AMC Plus Apple TV Channel", "US", "flatrate"),
                                                 ("Paramount Plus Apple TV Channel", "MX", "rent")})
        self.assertEqual(dropped, {"Paramount Plus Apple TV channel 4K": 1})


# ── R2-R4: the script ─────────────────────────────────────────────────────────

class RefreshScriptTest(unittest.TestCase):

    def test_r2_the_listed_titles_we_have_get_their_providers_written_once(self):
        store, tmdb = _scene()
        with mock.patch.object(mod, "CHUNK_SIZE", 2):       # four shows: the catalogue read in two chunks
            out, code = _main(store, tmdb)
        self.assertEqual(code, 0, out)
        self.assertEqual(len([e for e in store.log if e[:2] == ("select", "media")]), 3)   # 1 movie + 2 tv chunks
        self.assertIn("[TMDB] Fetching page 1/500 of discover tv (provider=350, region=US)...", out)
        self.assertEqual(_summary(out), {"found": 5, "in_catalogue": 3, "written": 3, "kept_name": 2,
                                         "missing": 0, "errors": 0}, out)
        # The DROPPED_PROVIDERS line right after the SUMMARY, with the names left out.
        lines = out.splitlines()
        at = next(i for i, line in enumerate(lines) if line.startswith("[RENAMED] SUMMARY "))
        self.assertEqual(lines[at + 1], '[RENAMED] DROPPED_PROVIDERS distinct=1 "Apple TV Amazon Channel"=1')

        # Every country of CURATED_REGIONS asked, for both types, under provider 350.
        asked = {(path, p["with_watch_providers"], p["watch_region"]) for path, p in tmdb.asked
                 if path.startswith("/discover/")}
        self.assertEqual(asked, {(f"/discover/{t}", 350, r) for t in ("movie", "tv") for r in CURATED_REGIONS})
        # One providers request per title we have, Ted Lasso once though two countries list it; none for the
        # movie we do not have, nor for the show numbered 555 (our 555 is a movie).
        self.assertEqual(tmdb.provider_requests(), [f"/tv/{SEVERANCE}/watch/providers", f"/tv/{TED}/watch/providers",
                                                    f"/tv/{SILO}/watch/providers"])

        # Ted Lasso: TMDB's answer, the subscription under its known name, the stale row gone, streamable, stamped.
        self.assertEqual(_rows(store, "m-ted"), TED_ROWS)
        self.assertNotIn("s-ted-old", [r["id"] for r in store.tables["streaming_availability"]])
        self.assertIs(_media(store, "m-ted")["is_streamable_now"], True)
        self.assertIn("streaming_last_checked", _media(store, "m-ted"))
        self.assertEqual(_rows(store, "m-silo"), {("Apple TV Plus", "US", "flatrate")})
        self.assertIs(_media(store, "m-silo")["is_streamable_now"], True)
        # Severance: written, not streamable (no US flatrate), and not counted in kept_name.
        self.assertEqual(_rows(store, "m-sev"), {("Amazon Prime Video", "BR", "flatrate")})
        self.assertIs(_media(store, "m-sev")["is_streamable_now"], False)
        # Another title's rows, and the movie numbered 555, untouched; CODA not added.
        self.assertEqual([r["id"] for r in store.tables["streaming_availability"] if r["media_id"] in ("m-other", "m-555")],
                         ["s-other", "s-555"])
        touched = {f[2] for e in _writes(store) if e[1] == "media" for f in e[3]}
        self.assertEqual(touched, {"m-ted", "m-silo", "m-sev"})
        self.assertNotIn(CODA, [r["tmdb_id"] for r in store.tables["media"]])
        self.assertIn(f"[RENAMED] tv/{TED} «Ted Lasso» — written", out)

        # Launched again: the same rows, nothing removed.
        since = len(store.log)
        out, code = _main(store, _scene()[1])
        self.assertEqual((code, _summary(out)["written"], _summary(out)["errors"]), (0, 3, 0), out)
        self.assertEqual(_rows(store, "m-ted"), TED_ROWS)
        self.assertEqual([e for e in _writes(store, since) if e[0] == "delete"], [])

    def test_r3_one_title_failing_is_its_line_and_a_count_and_the_next_is_written(self):
        leak = f"https://api.themoviedb.org/3/tv/{TED}/watch/providers?api_key=fake-tmdb-key"
        cases = {
            "the request raises": ({"fail": {f"/tv/{TED}/watch/providers": requests.HTTPError(
                f"500 Server Error: Internal Server Error for url: {leak}")}}, "500 Server Error"),
            "an answer not about providers": ({"providers": {f"/tv/{TED}/watch/providers": {"id": TED}}},
                                              "not about providers"),
        }
        for name, (kwargs, said) in cases.items():
            with self.subTest(name):
                store, tmdb = _scene(**kwargs)
                out, code = _main(store, tmdb)
                self.assertEqual(code, 1, out)
                self.assertEqual(_summary(out), {"found": 5, "in_catalogue": 3, "written": 2, "kept_name": 1,
                                                 "missing": 0, "errors": 1}, out)
                error_line = next(line for line in out.splitlines() if line.startswith(f"[RENAMED] tv/{TED} "))
                self.assertIn("— error: ", error_line)
                self.assertIn(said, error_line)
                self.assertNotIn("fake-tmdb-key", out)
                self.assertNotIn("api_key", out)
                # Ted Lasso as it was; Silo, after it, written.
                self.assertEqual(_rows(store, "m-ted"), {("Amazon Prime Video", "BR", "flatrate")})
                self.assertNotIn("streaming_last_checked", _media(store, "m-ted"))
                self.assertEqual(_rows(store, "m-silo"), {("Apple TV Plus", "US", "flatrate")})

        with self.subTest("a 404 is missing"):
            store, tmdb = _scene(fail={f"/tv/{TED}/watch/providers": _http_error(404, leak)})
            out, code = _main(store, tmdb)
            self.assertEqual(code, 0, out)
            self.assertEqual(_summary(out), {"found": 5, "in_catalogue": 3, "written": 2, "kept_name": 1,
                                             "missing": 1, "errors": 0}, out)
            self.assertEqual(_rows(store, "m-ted"), {("Amazon Prime Video", "BR", "flatrate")})
            self.assertEqual(_rows(store, "m-silo"), {("Apple TV Plus", "US", "flatrate")})
            self.assertNotIn("api_key", out)
            # Every providers request is asked with its 404 quiet.
            self.assertEqual({tmdb.quiet[path] for path in tmdb.provider_requests()}, {frozenset({404})})

        with self.subTest("TMDB refusing the key still ends the run"):
            # TmdbClient._get's 401 exits; the per-title catch must not turn it into one error per title.
            store, tmdb = _scene(fail={f"/tv/{TED}/watch/providers": SystemExit(1)})
            out, code = _main(store, tmdb)
            self.assertEqual(code, 1, out)
            self.assertIsNone(_summary(out))
            self.assertEqual(tmdb.provider_requests(), [f"/tv/{SEVERANCE}/watch/providers",
                                                        f"/tv/{TED}/watch/providers"])     # Silo never asked

    def test_r4_a_failed_discover_or_catalogue_read_or_an_empty_id_ends_red_before_any_write(self):
        class _BrokenTvReadClient(_Client):
            """The catalogue read of shows fails; the read of movies answers."""
            def table(self, name):
                query = _Query(self.store, name)
                if name == "media":
                    answer = query.execute

                    def execute():
                        if ("media_type", "eq", "tv") in query.filters:
                            raise RuntimeError("canceling statement due to statement timeout for url: "
                                               "https://project.supabase.invalid/rest/v1/media?apikey=fake-supabase-key")
                        return answer()
                    query.execute = execute
                return query

        def broken_db(store):
            db = _Db(store)
            db.client = _BrokenTvReadClient(store)
            return db

        # A movie we have listed first, so a run that wrote one type before asking the next would write it.
        movie_first = {**DISCOVER, ("movie", 350, "US"): [[CODA, 42]]}
        leak = "https://api.themoviedb.org/3/discover/tv?api_key=fake-tmdb-key&page=1"
        cases = {
            "the discover fails": (dict(discover=movie_first, fail={"/discover/tv": requests.HTTPError(
                f"502 Bad Gateway for url: {leak}")}), None, "502 Bad Gateway"),
            "the catalogue read fails": (dict(discover=movie_first), broken_db, "statement timeout"),
            "TMDB lists no title for 350": (dict(discover={}), None, "350"),
        }
        for name, (kwargs, make_db, said) in cases.items():
            with self.subTest(name):
                store, tmdb = _scene(**kwargs)
                out, code = _main(store, tmdb, db=make_db(store) if make_db else None)
                self.assertEqual(code, 1, out)
                errors = [line for line in out.splitlines() if line.startswith("[RENAMED] ERROR")]
                self.assertEqual(len(errors), 1, out)
                self.assertIn(said, errors[0])
                self.assertNotIn("api_key", out)
                self.assertNotIn("fake-supabase-key", out)
                self.assertIsNone(_summary(out))
                self.assertEqual(_writes(store), [])
                self.assertEqual(tmdb.provider_requests(), [])
        # Controls: the movie listed first is written when nothing is broken, and a provider that TMDB
        # lists for one type only is not an empty id.
        store, tmdb = _scene(discover=movie_first)
        out, code = _main(store, tmdb)
        self.assertEqual((code, _summary(out)["written"]), (0, 4), out)
        self.assertEqual(_rows(store, "m-other"), {("Netflix", "US", "flatrate")})
        self.assertIn("[RENAMED] movie/42 «Another Title» — stamped only", out)
        store, tmdb = _scene(discover={("tv", 350, "US"): [[TED]]})
        out, code = _main(store, tmdb)
        self.assertEqual((code, _summary(out)), (0, {"found": 1, "in_catalogue": 1, "written": 1, "kept_name": 1,
                                                     "missing": 0, "errors": 0}), out)
        self.assertEqual(_rows(store, "m-ted"), TED_ROWS)


# ── R5: the discover, and the workflow ────────────────────────────────────────

class DiscoverAndJobTest(unittest.TestCase):

    def test_r5_the_discover_sends_its_region_and_stops_at_total_pages_and_the_job_runs_the_script(self):
        tmdb = _Tmdb(discover={("movie", 350, "US"): [[1, 2], [3]], ("movie", 350, "MX"): [[4]]})
        found = tmdb.get_discover_by_provider("movie", 350, pages=50)
        self.assertEqual([item["tmdb_id"] for item in found], [1, 2, 3])
        self.assertEqual([(p["watch_region"], p["page"]) for _, p in tmdb.asked], [("US", 1), ("US", 2)])
        self.assertEqual({(p["with_watch_providers"], p["watch_monetization_types"]) for _, p in tmdb.asked},
                         {(350, "flatrate")})
        tmdb.asked.clear()
        self.assertEqual([item["tmdb_id"] for item in tmdb.get_discover_by_provider("movie", 350, pages=50,
                                                                                   region="MX")], [4])
        self.assertEqual([(p["watch_region"], p["page"]) for _, p in tmdb.asked], [("MX", 1)])

        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("renamed-providers"), 1)
        self.assertEqual(options[-2:], ["renamed-providers", "mixed-titles"])
        job = _job(text, "refresh-renamed-providers")
        self.assertIn("    if: github.event.inputs.job == 'renamed-providers'\n", job)
        self.assertRegex(job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", job), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        job_steps = steps(job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual([(secrets_named(s), step_env(s)) for s in job_steps if s not in script], [([], [])] * 3)
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            self.assertNotIn("bot.refresh_renamed_providers", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("\n  schedule:", text)


if __name__ == "__main__":
    unittest.main()
