"""
Unit tests for bot/title_media.py (RUN B5.25 · 1): every title is asked again
around its release, so its logo, photos and trailer arrive; and trailers in
the title's own language.

  T1 Proxies (movie/1623160, Spanish, released 18 days ago, none of the
     three): ONE request, the detail with videos and images appended and
     include_video_language "en,es", no language parameter; its logo with its
     luminance in one update, its Spanish trailer, four photos and its wide
     image land; a second run asks again and writes nothing;
  T2 a trailer in the title's own language wins over an English teaser
     (B5.30); an unofficial trailer never lands, and a title left without one
     is counted in only_unofficial; an English title asks
     include_video_language "en"; get_videos without a language keeps today's
     rule;
  T3 one photo stored, four offered: the four go to numbers 1 to 4 and number
     0 is not touched; three stored and one landed: the row stays; a title
     with none whose photos were offered and none landed is that title's
     error;
  T4 who, on both sides of the 90 days: recent only (90 days ago and to come,
     never 91 days, nor no date, nor a title not enriched, gone or outside
     the catalogue), the most popular first; the whole catalogue (a complete
     old title costs no request, an old one gets no wide image, no larger set
     and no trailer when it has one); 2,501 titles, none left out, the most
     popular first;
  T5 25 failures in a row stop the walk (a success between them does not),
     the time budget, a 404 (missing, quiet), an answer without its images, a
     failed read of the titles and of the catalogue, all with the right
     left=; TMDB's 401 from a worker ends the run; by hand, exit 1 only when
     it stopped itself or could not read the catalogue, and a budget of 170
     minutes; no line carries a key;
  T6 the enrichment's main: the walk after the titles and before the
     SUMMARY's count and the refresh, its line right after COUNTRIES; then
     the new seasons' walk (B5.31), ten minutes, its line right after
     TITLE_MEDIA; either walk failing never fails the run, never reaches the
     SUMMARY's errors= and never holds back enriched_at, and the 401 of
     either still ends the run; Steps 2+3 send include_video_language only
     for a title not in English, and keep the trailer of the title's own
     language when there is no English one;
  T7 backfills.yml carries `title-media` once, just above more-countries, and
     its job runs python -m bot.title_media with the three secrets on that
     step only; the module's numbers;
  T8 a title that has a trailer gets no more teasers (B5.30): four recent
     titles whose answer carries four spots of different dates, not in order:
     two trailers offered and nothing held, the two trailers and no teaser;
     spots only and nothing held, the newest three; spots only and a video
     held, nothing; a trailer offered and a teaser held, the trailer lands;
     a teaser with no date goes last; for a title not in English, English
     first within each kind (an English trailer over one in its own
     language, an English teaser over one in its own language);
  T9 a new season brings its own trailer (B5.31): only the seasons from 2
     on aired in the last 90 days or to come (91 days, season 1, the
     specials and a season without a date out), of the shows in the
     catalogue, enriched and not gone (nor a movie's row); the exact
     requests, the most popular show first and its newest season first, in
     the show's own language; what lands is B5.30's rule, under the show (an
     unofficial video never, a teaser only in a show that holds nothing, not
     after another season brought a trailer); a 404 is missing; a second run
     writes nothing; 250 shows, none left out, all read before the first
     request;
  T10 its limits: 25 failures in a row, the budget, one season failing
     beside a good one, an answer without results, a failed read of each
     table, TMDB's 401 from a worker, and no key in any line.

Fakes only: tests/test_episodes.py's database (tables as lists, every
operation recorded, a select answering only the columns it asks for, in no
order unless one is asked) under the REAL SupabaseClient methods, Storage
recorded; a TmdbClient whose _get answers canned payloads (the REAL get_videos
and choose_title_logo read them); the logo's luminance and the photos'
downloads stubbed. The date and the clock are passed in, on a day far from
any real run. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import importlib.util
import io
import os
import sys
import threading
import unittest
from datetime import date, timedelta
from types import SimpleNamespace
from unittest import mock

import requests

from bot import enrich_new_titles, migrate_images
from bot import title_media as mod
from bot.tmdb import TmdbClient
from tests.test_backfill_dark_logos import _job
from tests.test_enrich_states import FAKE_ENV, _FakeClient
from tests.test_enrich_states import _row as _enrich_row
from tests.test_episodes import _Clock, _season, _Store
from tests.test_episodes import _Db as _EpisodesDb
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key"}
RUN_LINE = "python -m bot.title_media"
TODAY = date(2031, 5, 4)    # far from any real run: code that reads date.today() fails
CDN = "https://project.supabase.invalid/storage/v1/object/public/media-images/"
LOGO_BASE = "https://image.tmdb.org/t/p/w500"
HAVE_LOGO = LOGO_BASE + "/have.png"
KEYS = ("titles", "asked", "trailers", "original_language", "logos", "photos", "wide", "only_unofficial",
        "missing", "errors", "left")


def day(offset: int) -> str:
    return (TODAY + timedelta(days=offset)).isoformat()


def _counts(**kw) -> dict:
    base = dict.fromkeys(KEYS, 0)
    base.update(kw)
    return base


def _pick(stats: dict) -> dict:
    return {key: stats[key] for key in KEYS}


# ── the database ──────────────────────────────────────────────────────────────

class _Db(_EpisodesDb):
    """The REAL SupabaseClient over the fake tables; Storage recorded."""

    def __init__(self, store):
        super().__init__(store)
        self.store = store

    def upload_image(self, bucket, path, image_bytes, content_type="image/jpeg", cache_seconds=None):
        self.store.uploads.append((bucket, path, cache_seconds))
        self.store.log.append(("upload", path))
        return CDN + path


def _store(media=(), catalogue=None, trailers=()):
    """The tables: media, media_catalogue (by default one row for each media
    row, with the columns the view has) and media_trailers."""
    store = _Store(media)
    rows = media if catalogue is None else catalogue
    store.tables["media_catalogue"] = [{"id": r["id"], "release_date": r.get("release_date"),
                                        "popularity": r.get("popularity"), "media_type": r["media_type"],
                                        "original_language": r.get("original_language")} for r in rows]
    store.tables["media_trailers"] = [dict(t) for t in trailers]
    store.uploads = []
    return store


def _writes(store) -> list:
    return [entry for entry in store.log if entry[0] in ("upsert", "update", "upload", "rpc")]


def _media(media_id, tmdb_id, title, media_type="movie", language="en", release=None, popularity=1.0,
           logo=None, photos=None, wide=None, enriched=True, missing=False):
    return {"id": media_id, "tmdb_id": tmdb_id, "title": title, "media_type": media_type,
            "original_language": language, "release_date": release, "popularity": popularity,
            "title_logo_url": logo, "title_logo_luminance": None, "carousel_images": photos, "backdrop_path": wide,
            "enriched_at": "2026-10-16T00:00:00+00:00" if enriched else None,
            "tmdb_missing_at": "2026-12-01T00:00:00+00:00" if missing else None}


def _photos(tmdb_id, numbers) -> list[str]:
    return [CDN + f"carousels/{tmdb_id}/{n}.jpg" for n in numbers]


def _trailer(media_id, key):
    return {"id": f"t-{media_id}-{key}", "media_id": media_id, "youtube_key": key, "name": key, "type": "Trailer"}


# ── TMDB ──────────────────────────────────────────────────────────────────────

def _video(key, language, official=True, kind="Trailer", site="YouTube"):
    return {"key": key, "iso_639_1": language, "official": official, "type": kind, "site": site, "name": key,
            "published_at": "2031-04-01T00:00:00.000Z"}


def _answer(videos=(), backdrops=0, logos=(), wide=None, language="en", tag="x"):
    return {"original_language": language, "backdrop_path": wide,
            "videos": {"results": list(videos)},
            "images": {"backdrops": [{"file_path": f"/{tag}-b{i}.jpg"} for i in range(1, backdrops + 1)],
                       "logos": [{"file_path": path, "iso_639_1": lang} for path, lang in logos]}}


class _Tmdb(TmdbClient):
    """TmdbClient's REAL get_videos and choose_title_logo; _get answers canned
    details by tmdb_id (an empty answer when none is given) and records every
    request with its parameters."""

    def __init__(self, answers=None, missing=(), fail=(), exit_on=(), on_ask=None):
        self.answers, self.missing, self.fail, self.exit_on = dict(answers or {}), set(missing), set(fail), set(exit_on)
        self.on_ask, self.asked, self.quiet, self._lock = on_ask, [], {}, threading.Lock()

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        with self._lock:
            self.asked.append((path, dict(params or {})))
            self.quiet[path] = frozenset(quiet_statuses)
        tmdb_id = int(path.strip("/").split("/")[1])
        if self.on_ask is not None:
            self.on_ask(tmdb_id)
        url = f"https://api.themoviedb.org/3{path}?api_key=fake-tmdb-key"
        if tmdb_id in self.exit_on:
            print(f"[TMDB] ERROR: 401 Unauthorized for https://api.themoviedb.org/3{path} — TMDb refused "
                  "TMDB_API_KEY; stopping the run (exit 1).")
            raise SystemExit(1)
        if tmdb_id in self.fail:
            raise requests.HTTPError(f"500 Server Error: Internal Server Error for url: {url}",
                                     response=SimpleNamespace(status_code=500))
        if tmdb_id in self.missing:
            raise requests.HTTPError(f"404 Client Error: Not Found for url: {url}",
                                     response=SimpleNamespace(status_code=404))
        return copy.deepcopy(self.answers.get(tmdb_id, _answer()))

    def ids(self) -> list[int]:
        return [int(path.strip("/").split("/")[1]) for path, _ in self.asked]


def _downloads(broken=()):
    return lambda url: None if any(url.endswith(b) for b in broken) else b"jpeg-bytes"


def _fill(store, tmdb, recent_only=True, budget_min=20, clock=None, workers=1, prefix="[TITLE_MEDIA]",
          broken=()):
    out = io.StringIO()
    with mock.patch.object(mod, "luminance_for_logo", lambda url: 0.62), \
            mock.patch.object(migrate_images, "download_image", _downloads(broken)), \
            contextlib.redirect_stdout(out):
        stats = mod.fill_titles(_Db(store), tmdb, TODAY, recent_only=recent_only, budget_min=budget_min,
                                clock=clock or (lambda: 0.0), make_db=lambda: _Db(store), workers=workers,
                                prefix=prefix)
    return stats, out.getvalue()


def _main(store, tmdb, clock=None):
    """main() with one worker: the fake clock ticks inside a request, so with
    eight the budget's count would depend on the threads' race (T1 and the
    401 walk with eight)."""
    out, code = io.StringIO(), 0
    with mock.patch.dict(os.environ, ENV, clear=True), \
            mock.patch.object(mod, "WORKERS", 1), \
            mock.patch.object(mod, "SupabaseClient", lambda url, key: _Db(store)), \
            mock.patch.object(mod, "TmdbClient", lambda api_key: tmdb), \
            mock.patch.object(mod, "luminance_for_logo", lambda url: 0.62), \
            mock.patch.object(migrate_images, "download_image", _downloads()), \
            contextlib.redirect_stdout(out):
        try:
            mod.main(today=TODAY, clock=clock or (lambda: 0.0))
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _recent(count, base_tmdb=900, prefix="Title"):
    """*count* recent titles, the most popular first in list order, each
    complete (logo, a photo, a trailer), so only their request matters."""
    rows = [_media(f"m-{base_tmdb + i}", base_tmdb + i, f"{prefix} {i}", release=day(-1), popularity=1000.0 - i,
                   logo=HAVE_LOGO, photos=_photos(base_tmdb + i, [0])) for i in range(count)]
    return rows, [_trailer(r["id"], f"k{r['tmdb_id']}") for r in rows]


# ── T1 ────────────────────────────────────────────────────────────────────────

class ProxiesTest(unittest.TestCase):

    def test_t1_proxies_gets_its_logo_trailer_photos_and_wide_image_from_one_request(self):
        proxies = _media("m-proxies", 1623160, "Proxies", language="es", release=day(-18), popularity=80.0)
        store = _store([proxies])
        tmdb = _Tmdb({1623160: _answer(
            videos=[_video("esOfficial", "es"), _video("esFan", "es", official=False),
                    _video("esClip", "es", kind="Clip")],
            backdrops=4, logos=[("/proxies-logo.png", "es")], wide="/proxies-wide.jpg", language="es", tag="px")})

        stats, out = _fill(store, tmdb, workers=8)

        # ONE request: the detail, videos and images appended, English and Spanish videos, no language.
        self.assertEqual(tmdb.asked, [("/movie/1623160", {"append_to_response": "videos,images",
                                                          "include_video_language": "en,es"})])
        self.assertIn(404, tmdb.quiet["/movie/1623160"])
        row = store.rows("media", id="m-proxies")[0]
        logo = {"title_logo_url": LOGO_BASE + "/proxies-logo.png", "title_logo_luminance": 0.62}
        self.assertEqual({k: row[k] for k in logo}, logo)
        self.assertIn(("update", "media", logo, (("id", "eq", "m-proxies"),)), store.log)    # one update, both keys
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", media_id="m-proxies")],
                         ["esOfficial"])
        self.assertEqual(row["carousel_images"], _photos(1623160, range(4)))
        self.assertEqual(sorted(path for _, path, _ in store.uploads), [f"carousels/1623160/{n}.jpg" for n in range(4)])
        self.assertEqual({seconds for _, _, seconds in store.uploads}, {604800})
        self.assertEqual(row["backdrop_path"], "/proxies-wide.jpg")
        self.assertEqual(_pick(stats), _counts(titles=1, asked=1, trailers=1, original_language=1, logos=1,
                                               photos=1, wide=1))
        lines = [line for line in out.splitlines() if "«Proxies» movie/1623160" in line]
        self.assertEqual(len(lines), 1, out)
        self.assertIn(" es", lines[0])     # the trailer's language

        # A second run asks again (a recent title, every run) and writes nothing.
        before = len(_writes(store))
        stats, out = _fill(store, tmdb, workers=8)
        self.assertEqual(len(tmdb.asked), 2)
        self.assertEqual(_writes(store)[before:], [])
        self.assertEqual(_pick(stats), _counts(titles=1, asked=1))
        self.assertNotIn("«Proxies»", out)


# ── T2 ────────────────────────────────────────────────────────────────────────

class TrailerLanguageTest(unittest.TestCase):

    def test_t2_a_trailer_in_its_own_language_wins_an_unofficial_one_never_lands_and_is_counted(self):
        anime = _media("m-anime", 700, "Anime", media_type="tv", language="ja", release=day(-10), popularity=9.0,
                       logo=HAVE_LOGO, photos=_photos(700, [0]))
        plain = _media("m-plain", 701, "Plain", language="en", release=day(-10), popularity=8.0,
                       logo=HAVE_LOGO, photos=_photos(701, [0]))
        store = _store([anime, plain])
        tmdb = _Tmdb({700: _answer(videos=[_video("jaTrailer", "ja"), _video("enTeaser", "en", kind="Teaser"),
                                           _video("enClip", "en", kind="Clip"), _video("enVimeo", "en", site="Vimeo")],
                                   language="ja"),
                      701: _answer(videos=[_video("enFan", "en", official=False),
                                           _video("enFan2", "en", official=False, kind="Teaser")])})

        stats, out = _fill(store, tmdb)

        self.assertEqual(dict(tmdb.asked), {"/tv/700": {"append_to_response": "videos,images",
                                                        "include_video_language": "en,ja"},
                                            "/movie/701": {"append_to_response": "videos,images",
                                                           "include_video_language": "en"}})
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", media_id="m-anime")], ["jaTrailer"])
        self.assertEqual(store.rows("media_trailers", media_id="m-plain"), [])
        self.assertEqual(_pick(stats), _counts(titles=2, asked=2, trailers=1, original_language=1, only_unofficial=1))

        # get_videos itself: a trailer in the title's own language wins over an English teaser (B5.30), and
        # without a language the rule of today (every official YouTube Trailer or Teaser, TMDB's order).
        client = TmdbClient(api_key="fake-tmdb-key")
        both = {"results": [_video("jaTrailer", "ja"), _video("enTeaser", "en", kind="Teaser"),
                            _video("deTrailer", "de"), _video("enFan", "en", official=False)]}
        own = {"results": [_video("jaTrailer", "ja"), _video("jaFan", "ja", official=False), _video("deTrailer", "de")]}
        keys = lambda videos: [v["key"] for v in videos]
        self.assertEqual(keys(client.get_videos(1, "tv", data=both, original_language="ja")), ["jaTrailer"])
        self.assertEqual(keys(client.get_videos(1, "tv", data=own, original_language="ja")), ["jaTrailer"])
        self.assertEqual(keys(client.get_videos(1, "tv", data=own, original_language="en")), [])
        self.assertEqual(keys(client.get_videos(1, "tv", data=both)), ["jaTrailer", "enTeaser", "deTrailer"])


# ── T3 ────────────────────────────────────────────────────────────────────────

class PhotosTest(unittest.TestCase):

    def test_t3_a_larger_set_goes_under_new_numbers_and_a_set_never_shrinks(self):
        one = _media("m-one", 300, "One Photo", media_type="tv", release=day(-3), popularity=5.0, logo=HAVE_LOGO,
                     photos=_photos(300, [0]))
        three = _media("m-three", 400, "Three Photos", release=day(-3), popularity=4.0, logo=HAVE_LOGO,
                       photos=_photos(400, [0, 1, 2]))
        none = _media("m-none", 500, "No Photo", release=day(-3), popularity=3.0, logo=HAVE_LOGO)
        store = _store([one, three, none], trailers=[_trailer(m, "k") for m in ("m-one", "m-three", "m-none")])
        tmdb = _Tmdb({300: _answer(backdrops=4, tag="t300"), 400: _answer(backdrops=5, tag="t400"),
                      500: _answer(backdrops=2, tag="t500")})
        broken = [f"/t400-b{i}.jpg" for i in range(2, 6)] + ["/t500-b1.jpg", "/t500-b2.jpg"]

        stats, out = _fill(store, tmdb, broken=broken)

        uploaded = sorted(path for _, path, _ in store.uploads)
        # One stored, four offered: numbers 1 to 4, and number 0 is never written over.
        self.assertEqual(store.rows("media", id="m-one")[0]["carousel_images"], _photos(300, [1, 2, 3, 4]))
        self.assertEqual([p for p in uploaded if p.startswith("carousels/300/")],
                         [f"carousels/300/{n}.jpg" for n in (1, 2, 3, 4)])
        # Three stored, five offered, one landed (number 3): the row stays as it was.
        self.assertEqual([p for p in uploaded if p.startswith("carousels/400/")], ["carousels/400/3.jpg"])
        self.assertEqual(store.rows("media", id="m-three")[0]["carousel_images"], _photos(400, [0, 1, 2]))
        self.assertEqual([e for e in store.log if e[0] == "update" and "carousel_images" in e[2]
                          and ("tmdb_id", "eq", 400) in e[3]], [])
        # None stored, two offered, none landed: that title's error, and its row as it was.
        self.assertIsNone(store.rows("media", id="m-none")[0]["carousel_images"])
        self.assertEqual(len([line for line in out.splitlines() if "«No Photo»" in line and "error" in line]), 1)
        self.assertEqual(_pick(stats), _counts(titles=3, asked=3, photos=1, errors=1))


# ── T4 ────────────────────────────────────────────────────────────────────────

class WhoTest(unittest.TestCase):

    def test_t4_recent_only_and_the_whole_catalogue_the_most_popular_first(self):
        complete = dict(logo=HAVE_LOGO)
        r1 = _media("m-r1", 11, "Ninety Days", release=day(-90), popularity=10.0, photos=_photos(11, [0]), **complete)
        r2 = _media("m-r2", 12, "Ninety-One Days", release=day(-91), popularity=99.0, photos=_photos(12, [0]),
                    **complete)
        r3 = _media("m-r3", 13, "To Come", release=day(30), popularity=50.0, photos=_photos(13, [0]), **complete)
        r4 = _media("m-r4", 14, "No Date", release=None, popularity=70.0, photos=_photos(14, [0]), **complete)
        r5 = _media("m-r5", 15, "Not Enriched", release=day(-5), popularity=30.0, enriched=False)
        r6 = _media("m-r6", 16, "Gone", release=day(-5), popularity=40.0, missing=True)
        r7 = _media("m-r7", 17, "Outside The Catalogue", release=day(-5), popularity=90.0)
        rows = [r1, r2, r3, r4, r5, r6, r7]
        trailers = [_trailer(r["id"], f"k{r['tmdb_id']}") for r in (r1, r2, r3, r4)]

        # Recent only: 90 days ago and to come; never 91 days, no date, not enriched, gone, outside the catalogue.
        store = _store(rows, catalogue=rows[:6], trailers=trailers)
        tmdb = _Tmdb()
        stats, _ = _fill(store, tmdb)
        self.assertEqual(tmdb.ids(), [13, 11])
        self.assertEqual(_pick(stats), _counts(titles=2, asked=2))

        # The whole catalogue: a complete old title costs no request; an old one is asked for what it lacks,
        # and gets no wide image, no larger set and no trailer when it has one.
        o1 = _media("m-o1", 21, "Old Complete", release=day(-400), popularity=60.0, photos=_photos(21, [0]),
                    **complete)
        o2 = _media("m-o2", 22, "Old Without Logo", release=day(-400), popularity=55.0, photos=_photos(22, [0]))
        o3 = _media("m-o3", 23, "Old Without Trailer", release=day(-400), popularity=20.0, photos=_photos(23, [0]),
                    **complete)
        rows = [o1, o2, o3, r3]
        store = _store(rows, trailers=[_trailer("m-o1", "o1old"), _trailer("m-o2", "o2old"), _trailer("m-r3", "k13")])
        tmdb = _Tmdb({22: _answer(videos=[_video("o2new", "en")], backdrops=5, logos=[("/o2.png", "en")],
                                  wide="/o2-wide.jpg", tag="t22"),
                      23: _answer(videos=[_video("o3t", "en")])})
        stats, _ = _fill(store, tmdb, recent_only=False)
        self.assertEqual(tmdb.ids(), [22, 13, 23])
        o2_row = store.rows("media", id="m-o2")[0]
        self.assertEqual(o2_row["title_logo_url"], LOGO_BASE + "/o2.png")
        self.assertIsNone(o2_row["backdrop_path"])
        self.assertEqual(o2_row["carousel_images"], _photos(22, [0]))
        self.assertEqual([p for _, p, _ in store.uploads], [])
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", media_id="m-o2")], ["o2old"])
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", media_id="m-o3")], ["o3t"])
        self.assertEqual(_pick(stats), _counts(titles=4, asked=3, logos=1, trailers=1))

        # 2,501 titles, none left out, the most popular first (the fake answers in no order unless asked).
        def popularity(i):
            return float((i * 7919) % 2501) + 0.5
        many = [_media(f"m-{i:05d}", 100000 + i, f"Title {i}", release=day(-400), popularity=popularity(i))
                for i in range(2501)]
        store = _store(many)
        tmdb = _Tmdb()
        stats, _ = _fill(store, tmdb, recent_only=False, budget_min=170)
        self.assertEqual(tmdb.ids(), [100000 + i for i in sorted(range(2501), key=lambda i: -popularity(i))])
        self.assertEqual(_pick(stats), _counts(titles=2501, asked=2501))


# ── T5 ────────────────────────────────────────────────────────────────────────

class LimitsTest(unittest.TestCase):

    def test_t5_failures_the_budget_a_404_a_failed_read_and_the_401(self):
        printed = []

        # 25 failures in a row stop the walk, with the titles not reached left.
        rows, trailers = _recent(30)
        tmdb = _Tmdb(fail={900 + i for i in range(25)})
        stats, out = _fill(_store(rows, trailers=trailers), tmdb)
        printed.append(out)
        self.assertEqual((stats["asked"], stats["errors"], stats["left"], stats["stopped"]), (25, 25, 5, True))
        self.assertIn("25 failures in a row", out)
        self.assertIn("5 title(s) left", out)
        # Control: one success between 24 and 24 failures does not stop it.
        rows, trailers = _recent(49)
        tmdb = _Tmdb(fail={900 + i for i in range(49)} - {924})
        stats, out = _fill(_store(rows, trailers=trailers), tmdb)
        printed.append(out)
        self.assertEqual((stats["asked"], stats["errors"], stats["left"], stats["stopped"]), (49, 48, 0, False))

        # The time budget, checked before each title.
        rows, trailers = _recent(5)
        clock = _Clock(minutes_per_show=1)
        tmdb = _Tmdb(on_ask=clock.tick)
        stats, out = _fill(_store(rows, trailers=trailers), tmdb, budget_min=2, clock=clock)
        printed.append(out)
        self.assertEqual((stats["asked"], stats["left"], stats["stopped"]), (2, 3, False))
        self.assertIn("time budget of 2 min reached; 3 title(s) left", out)

        # A 404 is missing, quiet, and no failure; an answer without its images is an error, nothing written.
        rows, trailers = _recent(3, base_tmdb=950)
        store = _store(rows, trailers=trailers)
        tmdb = _Tmdb({951: {"videos": {"results": [_video("x951", "en")]}, "backdrop_path": "/w.jpg"},
                      952: _answer(videos=[_video("x952", "en")])}, missing={950})
        before = len(_writes(store))
        stats, out = _fill(store, tmdb)
        printed.append(out)
        self.assertEqual(_pick(stats), _counts(titles=3, asked=3, missing=1, errors=1, trailers=1))
        self.assertIn(404, tmdb.quiet["/movie/950"])
        self.assertEqual([e for e in _writes(store)[before:] if "m-951" in repr(e) or "951" in repr(e)], [])
        self.assertTrue([line for line in out.splitlines() if "movie/950" in line and "missing" in line])

        # A failed read of the titles: every title of that read is an error, never a title without anything.
        rows, trailers = _recent(30)
        store = _store(rows, trailers=trailers)
        store.refuse = lambda op, table, filters: op == "select" and table == "media"
        tmdb = _Tmdb()
        stats, out = _fill(store, tmdb)
        printed.append(out)
        self.assertEqual((stats["asked"], stats["errors"], stats["left"], stats["stopped"]), (0, 25, 5, True))
        self.assertEqual(_writes(store), [])
        # A failed read of the catalogue: one error, no title asked.
        store = _store(rows, trailers=trailers)
        store.refuse = lambda op, table, filters: table == "media_catalogue"
        stats, out = _fill(store, tmdb)
        printed.append(out)
        self.assertEqual(_pick(stats), _counts(errors=1))
        self.assertTrue(stats["stopped"])
        self.assertIn("could not be read", out)

        # TMDB's 401, from a worker, ends the run.
        rows, trailers = _recent(10)
        with self.assertRaises(SystemExit):
            _fill(_store(rows, trailers=trailers), _Tmdb(exit_on={905}), workers=8)

        # By hand: exit 1 only when it stopped itself or could not read the catalogue; 170 minutes.
        store = _store(rows, trailers=trailers)
        store.refuse = lambda op, table, filters: table == "media_catalogue"
        out, code = _main(store, _Tmdb())
        printed.append(out)
        self.assertEqual(code, 1)
        self.assertEqual(out.splitlines()[-1], "[TITLE_MEDIA] TITLE_MEDIA titles=0 asked=0 trailers=0 "
                         "original_language=0 logos=0 photos=0 wide=0 only_unofficial=0 missing=0 errors=1 left=0")
        rows, trailers = _recent(30)
        out, code = _main(_store(rows, trailers=trailers), _Tmdb(fail={900 + i for i in range(25)}))
        printed.append(out)
        self.assertEqual(code, 1)
        out, code = _main(_store(rows, trailers=trailers), _Tmdb(fail={903}))
        printed.append(out)
        self.assertEqual(code, 0)                       # one error, the walk went on: not red
        self.assertIn(" errors=1 left=0", out.splitlines()[-1])
        clock = _Clock(minutes_per_show=60)
        out, code = _main(_store(rows, trailers=trailers), _Tmdb(on_ask=clock.tick), clock=clock)
        printed.append(out)
        self.assertEqual(code, 0)                       # the budget is a plan, not a failure
        self.assertIn(" asked=3 ", out.splitlines()[-1])
        self.assertIn(" left=27", out.splitlines()[-1])

        # No line carries a key (the fakes' errors quote both).
        everything = "\n".join(printed)
        self.assertIn("movie/900", everything)
        self.assertNotIn("fake-tmdb-key", everything)
        self.assertNotIn("fake-supabase-key", everything)


# ── T6 ────────────────────────────────────────────────────────────────────────

class _EnrichTmdb:
    """The enrichment's TMDB: Step 0 answers the title's language; a call that
    appends videos answers *videos*. The REAL get_videos reads them."""

    get_videos = TmdbClient.get_videos

    def __init__(self, language, videos=()):
        self.language, self.videos, self.asked = language, list(videos), []

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        params = dict(params or {})
        self.asked.append((path, params))
        if "videos" in params.get("append_to_response", "").split(","):
            return {"videos": {"results": copy.deepcopy(self.videos)}}
        return {"id": 101, "original_language": self.language}

    def choose_title_logo(self, **kwargs):
        return None, None


def _enrich_main(tmdb, walk=None, seasons=None):
    client = _FakeClient(queue=[_enrich_row()], tables={"media_trailers": [], "media_credits": [{"media_id": 0}],
                                                       "streaming_availability": []})
    upserted, calls = [], []
    db = SimpleNamespace(client=client, upserted=upserted,
                         upsert_trailers=lambda media_id, trailers: upserted.append(
                             (media_id, [v["key"] for v in trailers])) or len(trailers))

    def fake_walk(*args, **kwargs):
        calls.append(("walk", args, kwargs))
        if walk is not None:
            return walk(*args, **kwargs)
        return mod.empty_stats()

    def fake_seasons(*args, **kwargs):
        calls.append(("seasons", args, kwargs))
        if seasons is not None:
            return seasons(*args, **kwargs)
        return mod.empty_season_stats()

    out = io.StringIO()
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(sys, "argv", ["enrich_new_titles"]), \
            mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(enrich_new_titles.time, "sleep", lambda s: None), \
            mock.patch.object(enrich_new_titles, "fill_titles", fake_walk), \
            mock.patch.object(enrich_new_titles, "fill_season_trailers", fake_seasons), \
            mock.patch.object(enrich_new_titles, "count_remaining", lambda d: calls.append(("count",)) or 0), \
            mock.patch.object(enrich_new_titles, "refresh_materialized_caches", lambda: calls.append(("refresh",))), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        enrich_new_titles.main()
    return calls, db, client, out.getvalue()


ZERO_LINE = ("[ENRICH] TITLE_MEDIA titles=0 asked=0 trailers=0 original_language=0 logos=0 photos=0 wide=0 "
             "only_unofficial=0 missing=0 errors=0 left=0")
SEASONS_ZERO_LINE = "[ENRICH] SEASON_TRAILERS shows=0 asked=0 trailers=0 missing=0 errors=0 left=0"


class EnrichmentTest(unittest.TestCase):

    def test_t6_the_enrichment_walks_the_recent_titles_last_and_steps_2_3_read_the_language(self):
        # A Spanish title with no English trailer: Steps 2+3 ask English and Spanish, and keep the Spanish one.
        tmdb = _EnrichTmdb("es", [_video("esOfficial", "es"), _video("esFan", "es", official=False)])
        calls, db, client, out = _enrich_main(tmdb)
        self.assertEqual(tmdb.asked[1], ("/movie/101", {"append_to_response": "videos",
                                                        "include_video_language": "en,es"}))
        self.assertEqual(db.upserted, [("row-1", ["esOfficial"])])
        # The walk after the titles, before the SUMMARY's count and the refresh; recent only, 20 minutes.
        # Then the new seasons' walk (B5.31), ten minutes, its line right after TITLE_MEDIA.
        self.assertEqual([c[0] for c in calls], ["walk", "seasons", "count", "refresh"])
        _, args, kwargs = calls[0]
        self.assertEqual(args[:2], (db, tmdb))
        self.assertIsInstance(args[2], date)
        self.assertEqual((kwargs["recent_only"], kwargs["budget_min"], kwargs["prefix"]), (True, 20, "[ENRICH]"))
        _, args, kwargs = calls[1]
        self.assertEqual(args[:2], (db, tmdb))
        self.assertIsInstance(args[2], date)
        self.assertEqual((kwargs["budget_min"], kwargs["prefix"]), (10, "[ENRICH]"))
        lines = out.splitlines()
        countries = next(i for i, line in enumerate(lines) if line.startswith("[ENRICH] COUNTRIES "))
        self.assertEqual(lines[countries + 1:countries + 3], [ZERO_LINE, SEASONS_ZERO_LINE])

        # An English title: no language parameter, and the English trailer.
        tmdb = _EnrichTmdb("en", [_video("enTeaser", "en", kind="Teaser"), _video("deTrailer", "de")])
        calls, db, client, out = _enrich_main(tmdb)
        self.assertEqual(tmdb.asked[1], ("/movie/101", {"append_to_response": "videos"}))
        self.assertEqual(db.upserted, [("row-1", ["enTeaser"])])

        # A walk that fails never fails the run, never reaches errors=, never holds back enriched_at.
        def broken(*args, **kwargs):
            raise RuntimeError("TMDB down for url: https://api.themoviedb.org/3/movie/1?api_key=fake-tmdb-key")
        calls, db, client, out = _enrich_main(_EnrichTmdb("en"), walk=broken)
        self.assertEqual([c[0] for c in calls], ["walk", "seasons", "count", "refresh"])
        summary = next(line for line in out.splitlines() if line.startswith("[ENRICH] SUMMARY "))
        self.assertIn(" errors=0 ", summary)
        self.assertIn(" enriched=1 ", summary)
        self.assertTrue([p for p in client.media_payloads if "enriched_at" in p])
        self.assertIn(ZERO_LINE.replace("errors=0", "errors=1"), out.splitlines())
        self.assertNotIn("fake-tmdb-key", out)

        # TMDB's 401 from the walk still ends the run, before the refresh.
        def refused(*args, **kwargs):
            raise SystemExit(1)
        with self.assertRaises(SystemExit):
            _enrich_main(_EnrichTmdb("en"), walk=refused)

        # The seasons' walk failing never fails the run either; its line says errors=1.
        def broken_seasons(*args, **kwargs):
            raise RuntimeError("TMDB down for url: https://api.themoviedb.org/3/tv/1/season/2/videos"
                               "?api_key=fake-tmdb-key")
        calls, db, client, out = _enrich_main(_EnrichTmdb("en"), seasons=broken_seasons)
        self.assertEqual([c[0] for c in calls], ["walk", "seasons", "count", "refresh"])
        summary = next(line for line in out.splitlines() if line.startswith("[ENRICH] SUMMARY "))
        self.assertIn(" errors=0 ", summary)
        self.assertIn(" enriched=1 ", summary)
        self.assertTrue([p for p in client.media_payloads if "enriched_at" in p])
        self.assertIn(ZERO_LINE, out.splitlines())
        self.assertIn(SEASONS_ZERO_LINE.replace("errors=0", "errors=1"), out.splitlines())
        self.assertNotIn("fake-tmdb-key", out)

        # Its 401 still ends the run.
        with self.assertRaises(SystemExit):
            _enrich_main(_EnrichTmdb("en"), seasons=refused)


# ── T7 ────────────────────────────────────────────────────────────────────────

class JobTest(unittest.TestCase):

    def test_t7_backfills_yml_carries_title_media_once_and_its_job_runs_the_module(self):
        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("title-media"), 1)
        self.assertEqual(options.index("title-media") + 1, options.index("more-countries"))

        job = _job(text, "fill-title-media")
        self.assertIn("    if: github.event.inputs.job == 'title-media'\n", job)
        self.assertRegex(job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(job, r"(?m)^          python-version: '3\.11'$")
        import re
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", job), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        job_steps = steps(job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual([(secrets_named(s), step_env(s)) for s in job_steps if s not in script], [([], [])] * 3)
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            self.assertNotIn("bot.title_media", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("\n  schedule:", text)
        # The numbers: 20 minutes a night, 170 by hand (inside the job's 180), 25 in a row, 90 days, 8 workers.
        self.assertEqual((mod.NIGHTLY_BUDGET_MIN, mod.BY_HAND_BUDGET_MIN, mod.MAX_FAILURES_IN_A_ROW, mod.RECENT_DAYS,
                          mod.WORKERS), (20, 170, 25, 90, 8))



# ── T8 ────────────────────────────────────────────────────────────────────────

class TeasersTest(unittest.TestCase):

    def test_t8_a_title_with_a_trailer_gets_no_more_teasers(self):
        def spot(key, published):
            return dict(_video(key, "en", kind="Teaser"), published_at=published)

        spots = [spot("spotApr10", "2031-04-10T16:00:00.000Z"), spot("spotApr28", "2031-04-28T16:00:00.000Z"),
                 spot("spotMar02", "2031-03-02T16:00:00.000Z"), spot("spotApr20", "2031-04-20T16:00:00.000Z")]
        rows = [_media(f"m-{tmdb_id}", tmdb_id, name, release=day(-5), popularity=100.0 - tmdb_id % 10,
                       logo=HAVE_LOGO, photos=_photos(tmdb_id, [0]))
                for tmdb_id, name in ((801, "Two Trailers"), (802, "Spots Only"), (803, "Spots And A Video"),
                                      (804, "A Trailer And A Teaser"))]
        held_teaser = dict(_trailer("m-804", "heldTeaser"), type="Teaser")
        store = _store(rows, trailers=[_trailer("m-803", "heldVideo"), held_teaser])
        tmdb = _Tmdb({801: _answer(videos=spots[:2] + [_video("trailerOne", "en")] + spots[2:]
                                   + [_video("trailerTwo", "en")]),
                      802: _answer(videos=spots),
                      803: _answer(videos=spots),
                      804: _answer(videos=spots + [_video("newTrailer", "en")])})

        stats, out = _fill(store, tmdb)

        held = lambda media_id: [r["youtube_key"] for r in store.rows("media_trailers", media_id=media_id)]
        self.assertEqual(held("m-801"), ["trailerOne", "trailerTwo"], out)
        self.assertEqual(held("m-802"), ["spotApr28", "spotApr20", "spotApr10"])
        self.assertEqual(held("m-803"), ["heldVideo"])
        self.assertEqual(held("m-804"), ["heldTeaser", "newTrailer"])
        upserted = [r["media_id"] for e in store.log if e[:2] == ("upsert", "media_trailers") for r in e[2]]
        self.assertNotIn("m-803", upserted)
        self.assertEqual(sorted(set(upserted)), ["m-801", "m-802", "m-804"])     # positive control
        self.assertEqual(_pick(stats), _counts(titles=4, asked=4, trailers=3))

        # get_videos itself: a teaser with no date goes last, behind the newest dated ones.
        client = TmdbClient(api_key="fake-tmdb-key")
        undated = dict(_video("spotUndated", "en", kind="Teaser"), published_at=None)
        chosen = client.get_videos(1, "movie", data={"results": [undated] + spots}, original_language="en")
        self.assertEqual([v["key"] for v in chosen], ["spotApr28", "spotApr20", "spotApr10"])
        chosen = client.get_videos(1, "movie", data={"results": [undated, spots[2], spots[0]]}, original_language="en")
        self.assertEqual([v["key"] for v in chosen], ["spotApr10", "spotMar02", "spotUndated"])

        # For a title not in English, English first within each kind.
        trailers = {"results": [_video("jaTrailer", "ja"), _video("enTrailer", "en")]}
        teasers = {"results": [_video("jaTeaser", "ja", kind="Teaser"), spots[0]]}
        self.assertEqual([v["key"] for v in client.get_videos(1, "tv", data=trailers, original_language="ja")],
                         ["enTrailer"])
        self.assertEqual([v["key"] for v in client.get_videos(1, "tv", data=teasers, original_language="ja")],
                         ["spotApr10"])


# ── T9, T10: the new seasons' trailers (B5.31) ────────────────────────────────

SEASON_COUNT_KEYS = ("shows", "asked", "trailers", "missing", "errors", "left")


def _season_counts(**kw) -> dict:
    base = dict.fromkeys(SEASON_COUNT_KEYS, 0)
    base.update(kw)
    return base


def _season_pick(stats: dict) -> dict:
    return {key: stats[key] for key in SEASON_COUNT_KEYS}


class _SeasonTmdb(_Tmdb):
    """Canned /tv/{id}/season/{n}/videos answers by (tmdb_id, n), no video
    when none is given; missing, fail and exit_on take a tmdb_id or a
    (tmdb_id, n); every request recorded with its parameters."""

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        with self._lock:
            self.asked.append((path, dict(params or {})))
            self.quiet[path] = frozenset(quiet_statuses)
        parts = path.strip("/").split("/")
        tmdb_id, number = int(parts[1]), int(parts[3])
        if self.on_ask is not None:
            self.on_ask(tmdb_id)
        url = f"https://api.themoviedb.org/3{path}?api_key=fake-tmdb-key"

        def hit(where):
            return tmdb_id in where or (tmdb_id, number) in where

        if hit(self.exit_on):
            print(f"[TMDB] ERROR: 401 Unauthorized for https://api.themoviedb.org/3{path} — TMDb refused "
                  "TMDB_API_KEY; stopping the run (exit 1).")
            raise SystemExit(1)
        if hit(self.fail):
            raise requests.HTTPError(f"500 Server Error: Internal Server Error for url: {url}",
                                     response=SimpleNamespace(status_code=500))
        if hit(self.missing):
            raise requests.HTTPError(f"404 Client Error: Not Found for url: {url}",
                                     response=SimpleNamespace(status_code=404))
        return copy.deepcopy(self.answers.get((tmdb_id, number), {"id": number, "results": []}))


def _tv(media_id, tmdb_id, title, language="en", popularity=1.0, **kw):
    """A show that first aired long ago, with its logo and a photo."""
    return _media(media_id, tmdb_id, title, media_type="tv", language=language, release=day(-2000),
                  popularity=popularity, logo=HAVE_LOGO, photos=_photos(tmdb_id, [0]), **kw)


def _season_store(shows, seasons, catalogue=None, trailers=()):
    store = _store(shows, catalogue=catalogue, trailers=trailers)
    store.tables["media_seasons"] = [dict(s) for s in seasons]
    return store


def _fill_seasons(store, tmdb, budget_min=10, clock=None, workers=1, prefix="[ENRICH]"):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        stats = mod.fill_season_trailers(_Db(store), tmdb, TODAY, budget_min=budget_min,
                                         clock=clock or (lambda: 0.0), make_db=lambda: _Db(store),
                                         workers=workers, prefix=prefix)
    return stats, out.getvalue()


def _videos_path(tmdb_id, number) -> str:
    return f"/tv/{tmdb_id}/season/{number}/videos"


def _spot(key, published):
    return dict(_video(key, "en", kind="Teaser"), published_at=published)


class SeasonTrailersTest(unittest.TestCase):

    def test_t9_a_new_season_brings_its_own_trailer(self):
        murders = _tv("m-murders", 1001, "Murders", popularity=90.0)
        anime = _tv("m-anime", 1002, "Anime Show", language="ja", popularity=80.0)
        teasers = _tv("m-teasers", 1003, "Teasers Only", popularity=70.0)
        holder = _tv("m-holder", 1004, "Holds A Video", popularity=60.0)
        lost = _tv("m-lost", 1008, "Season Not On TMDB", popularity=50.0)
        outside = _tv("m-outside", 1005, "Outside The Catalogue", popularity=99.0)
        gone = _tv("m-gone", 1006, "Gone", popularity=98.0, missing=True)
        raw = _tv("m-raw", 1007, "Not Enriched", popularity=97.0, enriched=False)
        film = _media("m-film", 1009, "A Movie", release=day(-5), popularity=96.0, logo=HAVE_LOGO,
                      photos=_photos(1009, [0]))
        shows = [murders, anime, teasers, holder, lost, outside, gone, raw, film]
        seasons = [
            _season("s-m0", "m-murders", 0, 3, day(-5)),       # the specials: out
            _season("s-m1", "m-murders", 1, 8, day(-5)),       # season 1: out (its trailers come with the show)
            _season("s-m4", "m-murders", 4, 8, day(-91)),      # 91 days ago: out
            _season("s-m5", "m-murders", 5, 8, day(-90)),      # 90 days ago: in
            _season("s-m6", "m-murders", 6, 8, day(30)),       # to come: in
            _season("s-m7", "m-murders", 7, 0, None),          # no date: out
            _season("s-a2", "m-anime", 2, 12, day(-20)),
            _season("s-t3", "m-teasers", 3, 10, day(-3)),
            _season("s-h2", "m-holder", 2, 10, day(-3)),
            _season("s-l2", "m-lost", 2, 10, day(-1)),
            _season("s-o2", "m-outside", 2, 10, day(-1)),
            _season("s-g2", "m-gone", 2, 10, day(-1)),
            _season("s-r2", "m-raw", 2, 10, day(-1)),
            _season("s-f2", "m-film", 2, 10, day(-1)),
        ]
        store = _season_store(shows, seasons, catalogue=[s for s in shows if s is not outside],
                              trailers=[_trailer("m-holder", "heldVideo")])
        tmdb = _SeasonTmdb({
            (1001, 6): {"id": 6, "results": [_spot("s6Teaser", "2031-04-20T00:00:00.000Z"), _video("s6Trailer", "en")]},
            (1001, 5): {"id": 5, "results": [_video("s5Fan", "en", official=False),
                                             _spot("s5Teaser", "2031-01-02T00:00:00.000Z")]},
            (1002, 2): {"id": 2, "results": [_video("jaTrailer", "ja"), _video("enFan", "en", official=False)]},
            (1003, 3): {"id": 3, "results": [_spot("t3Old", "2031-03-01T00:00:00.000Z"),
                                             _spot("t3New", "2031-04-01T00:00:00.000Z")]},
            (1004, 2): {"id": 2, "results": [_video("heldVideo", "en"), _spot("h2Teaser", "2031-04-01T00:00:00.000Z")]},
        }, missing={(1008, 2)})

        stats, out = _fill_seasons(store, tmdb)

        # The exact requests: the most popular show first, its newest season first, in the show's own language.
        en, ja = {"include_video_language": "en"}, {"include_video_language": "en,ja"}
        self.assertEqual(tmdb.asked, [(_videos_path(1001, 6), en), (_videos_path(1001, 5), en),
                                      (_videos_path(1002, 2), ja), (_videos_path(1003, 3), en),
                                      (_videos_path(1004, 2), en), (_videos_path(1008, 2), en)])
        self.assertEqual([path for path, quiet in tmdb.quiet.items() if 404 in quiet], [p for p, _ in tmdb.asked])
        held = lambda media_id: [r["youtube_key"] for r in store.rows("media_trailers", media_id=media_id)]
        # Season 6's trailer lands under the show; season 5's teaser does not, since season 6 has just brought a
        # trailer; an unofficial video never lands.
        self.assertEqual(held("m-murders"), ["s6Trailer"], out)
        self.assertEqual(held("m-anime"), ["jaTrailer"])               # the show's own language
        self.assertEqual(held("m-teasers"), ["t3New", "t3Old"])        # a show that holds nothing: its teasers
        self.assertEqual(held("m-holder"), ["heldVideo"])              # it holds a video: no teaser, no key twice
        for media_id in ("m-lost", "m-outside", "m-gone", "m-raw", "m-film"):
            self.assertEqual(held(media_id), [], media_id)
        upserted = {r["media_id"] for e in store.log if e[:2] == ("upsert", "media_trailers") for r in e[2]}
        self.assertEqual(upserted, {"m-murders", "m-anime", "m-teasers"})     # positive control
        self.assertEqual(_season_pick(stats), _season_counts(shows=5, asked=6, trailers=3, missing=1))
        self.assertTrue([line for line in out.splitlines() if "tv/1008" in line and "missing" in line], out)

        # A second run asks the same and writes nothing.
        before = len(_writes(store))
        stats, out = _fill_seasons(store, tmdb)
        self.assertEqual(tmdb.asked[6:], tmdb.asked[:6])
        self.assertEqual(_writes(store)[before:], [])
        self.assertEqual(_season_pick(stats), _season_counts(shows=5, asked=6, missing=1))

        # 250 shows, none left out, the most popular first; everything is read before the first request.
        def popularity(i):
            return float((i * 7919) % 250) + 0.5
        many = [_tv(f"m-{i:05d}", 200000 + i, f"Show {i}", popularity=popularity(i)) for i in range(250)]
        store = _season_store(many, [_season(f"s-{i:05d}", f"m-{i:05d}", 2, 8, day(-1)) for i in range(250)])
        selects = lambda: sum(1 for entry in store.log if entry[0] == "select")
        seen = []
        tmdb = _SeasonTmdb(on_ask=lambda _: seen.append(selects()))
        stats, _ = _fill_seasons(store, tmdb)
        self.assertEqual(tmdb.ids(), [200000 + i for i in sorted(range(250), key=lambda i: -popularity(i))])
        self.assertEqual(_season_pick(stats), _season_counts(shows=250, asked=250))
        self.assertEqual(set(seen), {selects()})

    def test_t10_failures_the_budget_a_failed_season_a_failed_read_and_the_401(self):
        printed = []

        def shows(count, base=1100):
            rows = [_tv(f"m-{base + i}", base + i, f"Show {i}", popularity=1000.0 - i) for i in range(count)]
            return rows, [_season(f"s-{base + i}", f"m-{base + i}", 2, 8, day(-1)) for i in range(count)]

        # 25 failures in a row stop the walk, with the shows not reached left.
        rows, seasons = shows(30)
        stats, out = _fill_seasons(_season_store(rows, seasons), _SeasonTmdb(fail={1100 + i for i in range(25)}))
        printed.append(out)
        self.assertEqual((stats["asked"], stats["errors"], stats["left"], stats["stopped"]), (25, 25, 5, True))
        self.assertIn("25 failures in a row", out)
        self.assertIn("5 show(s) left", out)

        # The time budget, checked before each show.
        rows, seasons = shows(5)
        clock = _Clock(minutes_per_show=1)
        stats, out = _fill_seasons(_season_store(rows, seasons), _SeasonTmdb(on_ask=clock.tick), budget_min=2,
                                   clock=clock)
        printed.append(out)
        self.assertEqual((stats["asked"], stats["left"], stats["stopped"]), (2, 3, False))
        self.assertIn("time budget of 2 min reached; 3 show(s) left", out)

        # One season failing beside a good one: that show's error, and its other season is still asked and
        # written; an answer without results is an error, and nothing is written.
        both = _tv("m-both", 1200, "Two Seasons", popularity=9.0)
        bare = _tv("m-bare", 1201, "No Results", popularity=8.0)
        store = _season_store([both, bare], [_season("s-b3", "m-both", 3, 8, day(-2)),
                                             _season("s-b2", "m-both", 2, 8, day(-60)),
                                             _season("s-n2", "m-bare", 2, 8, day(-2))])
        tmdb = _SeasonTmdb({(1200, 2): {"id": 2, "results": [_video("b2Trailer", "en")]},
                            (1201, 2): {"id": 2}}, fail={(1200, 3)})
        stats, out = _fill_seasons(store, tmdb)
        printed.append(out)
        self.assertEqual([path for path, _ in tmdb.asked],
                         [_videos_path(1200, 3), _videos_path(1200, 2), _videos_path(1201, 2)])
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", media_id="m-both")], ["b2Trailer"])
        self.assertEqual(store.rows("media_trailers", media_id="m-bare"), [])
        self.assertEqual(_season_pick(stats), _season_counts(shows=2, asked=3, trailers=1, errors=2))
        lines = out.splitlines()
        self.assertEqual(len([l for l in lines if "tv/1200" in l and "season 3" in l and "error" in l]), 1, out)
        self.assertEqual(len([l for l in lines if "tv/1201" in l and "error" in l]), 1, out)

        # A failed read of each table: one line, one error, no season asked, nothing written.
        rows, seasons = shows(3)
        for table in ("media_seasons", "media_catalogue", "media", "media_trailers"):
            store = _season_store(rows, seasons, trailers=[_trailer("m-1100", "k")])
            store.refuse = lambda op, name, filters, table=table: op == "select" and name == table
            tmdb = _SeasonTmdb()
            stats, out = _fill_seasons(store, tmdb)
            printed.append(out)
            self.assertEqual(_season_pick(stats), _season_counts(errors=1), table)
            self.assertEqual(tmdb.asked, [], table)
            self.assertEqual(_writes(store), [], table)
            self.assertEqual(len([l for l in out.splitlines() if "could not be read" in l]), 1, (table, out))

        # TMDB's 401, from a worker, ends the run.
        rows, seasons = shows(10)
        with self.assertRaises(SystemExit):
            _fill_seasons(_season_store(rows, seasons), _SeasonTmdb(exit_on={1105}), workers=8)

        # No line carries a key (the fakes' errors quote both).
        everything = "\n".join(printed)
        self.assertIn("tv/1100", everything)
        self.assertNotIn("fake-tmdb-key", everything)
        self.assertNotIn("fake-supabase-key", everything)


if __name__ == "__main__":
    unittest.main()
