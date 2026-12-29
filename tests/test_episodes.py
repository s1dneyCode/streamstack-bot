"""
Unit tests for bot/episodes.py (RUN B5.23): the shows' new episodes and dates
reach the database every night.

  E1 Harry Potter: one stored "Episode 1", TMDB with eight. One run writes the
     eight with their names and dates, the first row keeping its id, then the
     season's episode_count 8 (after the episodes, in its own update), its
     poster untouched, the show's runtime once; season 0 is never asked; a
     second run writes nothing;
  E2 the episode write fails: the count stays old and the next run completes
     it; the same for a season we did not have and that is not on air (it went
     in with 0);
  E3 a date moved on a season on air, with the same count, is written (the
     last episode 14 days old, the next one 60 days away), and it is the
     season of that episode that is read, not the latest listed; one 15 days
     old and 61 away is not read; a season whose own date moved gets that
     date, its name and poster kept when TMDB gives no name;
  E4 who is followed and in what order: the four statuses, an Ended or
     Canceled show with a season dated in the last 180 days, never a show gone
     from TMDB, a movie, an older Ended one, a Canceled one whose only season
     is to come, a show with no status, nor a show with no season the
     enrichment has not reached; most popular first, each once, one request
     for a show where nothing moved, a 404 quiet and counted; 2,501 shows,
     none left out (the fake answers in no order unless asked, so a keyset
     page without its order loses rows);
  E5 an empty name or runtime keeps ours, a withdrawn date goes, an episode
     TMDB no longer lists stays; the mark is the answer's count, not the
     detail's; a season name TMDB changes is written, a date it omits kept;
  E6 a failed read of the shows is one error; a failed read of our seasons, or
     of a season's episodes, writes nothing; 25 failures in a row (a TMDB 5xx,
     a failed season, a failed read of our seasons) and the time budget stop
     the run with the right left=, and a success between them does not;
     TMDB's 401 is never swallowed; by hand, exit 1 when errors is above 0 and
     a budget of 170 minutes; in the nightly the errors go into the SUMMARY's
     errors= and the EPISODES line follows it; no line carries the api_key;
  E7 backfills.yml carries `episodes` once, just above renamed-providers, and
     its job runs python -m bot.episodes with the three secrets on that step
     only;
  E8 the season posters (RUN B5.29): one show with a season of each kind (31
     August, 1 September, no date, season 0, no poster on TMDB, one of the other
     writers', one of ours with the same file, one of ours with another file, a
     new season): exactly the right ones are downloaded, under their key and a
     year of cache, with no request added; every other column of every season
     is untouched; the stored addresses end in '?'; a second run downloads and
     writes nothing;
  E9 every detail is asked before the first poster; a failed download, upload
     and UPDATE each leave the season as it was, with errors=0, and the next
     poster is copied; ten in a row stop the posters; the budget and the 25
     failures copy none; a season whose insert failed gets none; no line
     carries a key.

Fakes only: a database whose tables are lists (every select, upsert, update
and rpc recorded in order; a select answers only the columns it asks for, as
PostgREST does) under the REAL SupabaseClient methods, and a TmdbClient
stand-in whose _get answers canned payloads by path and records every request.
The date and the clock are passed in (the nightly's are pinned), on a day far
from any real run. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import importlib.util
import io
import os
import re
import unittest
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest import mock

import requests

from bot import episodes as mod
from bot import migrate_images
from bot.supabase_client import SupabaseClient
from tests import test_regional_sites as nightly
from tests.test_backfill_dark_logos import _job
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key"}
RUN_LINE = "python -m bot.episodes"
TODAY = date(2031, 5, 4)    # far from any real run: code that reads date.today() fails
POSTER = "https://project.supabase.invalid/storage/v1/object/public/media-images/seasons/224377/1.jpg"


def day(offset: int) -> str:
    return (TODAY + timedelta(days=offset)).isoformat()


# ── the database ──────────────────────────────────────────────────────────────

class _Store:
    """The tables as lists of rows, and every operation in the order it ran."""

    def __init__(self, media=(), seasons=(), episodes=()):
        self.tables = {"media": [dict(r) for r in media], "media_seasons": [dict(r) for r in seasons],
                       "media_episodes": [dict(r) for r in episodes]}
        self.log, self.fail_upserts, self.minted = [], {}, 0
        self.refuse = lambda op, table, filters: False

    def writes(self):
        return [entry for entry in self.log if entry[0] in ("upsert", "update", "rpc")]

    def rows(self, table, **match):
        return [r for r in self.tables[table] if all(r.get(k) == v for k, v in match.items())]

    def episodes(self, season_id):
        return sorted((r["episode_number"], r.get("name"), r.get("air_date"), r.get("runtime"))
                      for r in self.rows("media_episodes", season_id=season_id))


class _Query:
    def __init__(self, store, table):
        self.store, self.table = store, table
        self.op, self.payload, self.conflict = "select", None, ""
        self.columns, self.filters, self.order_by, self.cap = ["*"], [], None, None

    def select(self, columns="*", *_, **__):
        self.op, self.columns = "select", [c.strip() for c in columns.split(",")]
        return self

    def eq(self, column, value):
        self.filters.append((column, "eq", value))
        return self

    def in_(self, column, values):
        self.filters.append((column, "in", tuple(values)))
        return self

    def is_(self, column, value):
        assert value == "null", value
        self.filters.append((column, "is", None))
        return self

    def gt(self, column, value):
        self.filters.append((column, "gt", value))
        return self

    def gte(self, column, value):
        self.filters.append((column, "gte", value))
        return self

    def lte(self, column, value):
        self.filters.append((column, "lte", value))
        return self

    def order(self, column, desc=False, **_):
        self.order_by = (column, desc)
        return self

    def limit(self, n, **_):
        self.cap = n
        return self

    def update(self, payload):
        self.op, self.payload = "update", dict(payload)
        return self

    def upsert(self, rows, on_conflict="", **_):
        self.op, self.payload, self.conflict = "upsert", [dict(r) for r in rows], on_conflict
        return self

    def _match(self, row):
        for column, how, value in self.filters:
            have = row.get(column)
            if how == "eq" and have != value:
                return False
            if how == "in" and have not in value:
                return False
            if how == "is" and have is not None:
                return False
            if how == "gt" and not (have is not None and have > value):
                return False
            if how == "gte" and not (have is not None and have >= value):
                return False
            if how == "lte" and not (have is not None and have <= value):
                return False
        return True

    def execute(self):
        store, rows = self.store, self.store.tables[self.table]
        if store.refuse(self.op, self.table, self.filters):
            raise RuntimeError(f"{self.op} on {self.table} refused for url: "
                               f"https://project.supabase.invalid/rest/v1/{self.table}?apikey=fake-supabase-key")
        if self.op == "select":
            store.log.append(("select", self.table, tuple(self.filters), self.cap))
            found = [r for r in rows if self._match(r)]
            if self.order_by is not None:
                found.sort(key=lambda r: r[self.order_by[0]], reverse=self.order_by[1])
            else:
                found.reverse()        # no order asked: any order, as PostgREST answers
            if self.cap is not None:
                found = found[:self.cap]
            return SimpleNamespace(data=[dict(r) if self.columns == ["*"] else {c: r.get(c) for c in self.columns}
                                         for r in found])
        if self.op == "update":
            store.log.append(("update", self.table, self.payload, tuple(self.filters)))
            for row in rows:
                if self._match(row):
                    row.update(self.payload)
            return SimpleNamespace(data=[])
        left = store.fail_upserts.get(self.table, 0)
        if left:
            store.fail_upserts[self.table] = left - 1
            raise RuntimeError(f"upsert on {self.table} refused by the fake")
        keys = self.conflict.split(",")
        store.log.append(("upsert", self.table, [dict(r) for r in self.payload]))
        for new in self.payload:
            same = next((r for r in rows if all(r.get(k) == new.get(k) for k in keys)), None)
            if same is not None:
                same.update(new)
            else:
                store.minted += 1
                rows.append({"id": f"{self.table}-new-{store.minted}", **new})
        return SimpleNamespace(data=[])


class _Client:
    def __init__(self, store):
        self.store = store

    def table(self, name):
        return _Query(self.store, name)

    def rpc(self, name, params):
        store = self.store

        def execute():
            store.log.append(("rpc", name, dict(params)))
            assert name == "get_avg_episode_runtime", name
            seasons = {s["id"] for s in store.rows("media_seasons", media_id=params["p_media_id"])}
            runtimes = [e["runtime"] for e in store.tables["media_episodes"]
                        if e["season_id"] in seasons and e.get("runtime")]
            return SimpleNamespace(data=sum(runtimes) // len(runtimes) if runtimes else None)

        return SimpleNamespace(execute=execute)


class _Db(SupabaseClient):
    """The REAL SupabaseClient over the fake tables."""

    def __init__(self, store):
        self.client = _Client(store)


# ── TMDB ──────────────────────────────────────────────────────────────────────

class _Tmdb:
    """Canned /tv/{id} and /tv/{id}/season/{n} answers; every request recorded."""

    def __init__(self, details=None, seasons=None, missing=(), fail=(), fail_paths=(), on_detail=None):
        self.details, self.seasons = dict(details or {}), dict(seasons or {})
        self.missing, self.fail, self.fail_paths, self.on_detail = set(missing), set(fail), set(fail_paths), on_detail
        self.asked, self.quiet = [], {}

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        self.asked.append(path)
        self.quiet[path] = frozenset(quiet_statuses)
        parts = path.strip("/").split("/")
        tmdb_id = int(parts[1])
        if len(parts) == 2 and self.on_detail is not None:
            self.on_detail(tmdb_id)
        url = f"https://api.themoviedb.org/3{path}?api_key=fake-tmdb-key"
        if tmdb_id in self.fail or path in self.fail_paths:
            raise requests.HTTPError(f"500 Server Error: Internal Server Error for url: {url}",
                                     response=SimpleNamespace(status_code=500))
        if tmdb_id in self.missing:
            raise requests.HTTPError(f"404 Client Error: Not Found for url: {url}",
                                     response=SimpleNamespace(status_code=404))
        if len(parts) == 2:
            return copy.deepcopy(self.details[tmdb_id])
        return copy.deepcopy(self.seasons[(tmdb_id, int(parts[3]))])

    def details_asked(self):
        return [p for p in self.asked if p.count("/") == 2]


# ── rows and answers ──────────────────────────────────────────────────────────

def _show(media_id, tmdb_id, title, status="Returning Series", popularity=1.0, enriched=True, runtime=None,
          media_type="tv", missing=False):
    return {"id": media_id, "tmdb_id": tmdb_id, "title": title, "media_type": media_type, "status": status,
            "popularity": popularity, "runtime": runtime,
            "enriched_at": "2026-08-20T00:00:00+00:00" if enriched else None,
            "tmdb_missing_at": "2026-12-01T00:00:00+00:00" if missing else None}


def _season(season_id, media_id, number, count, air, name=None, poster=None):
    return {"id": season_id, "media_id": media_id, "season_number": number,
            "name": f"Season {number}" if name is None else name, "episode_count": count, "air_date": air,
            "poster_url": poster, "vote_average": None}


def _episode(episode_id, season_id, number, name, air, runtime=None):
    return {"id": episode_id, "season_id": season_id, "episode_number": number, "name": name, "air_date": air,
            "runtime": runtime}


def _detail(seasons, last=None, nxt=None):
    return {"seasons": [{"season_number": n, "episode_count": c, "air_date": a, "name": f"Season {n}"}
                        for n, c, a in seasons],
            "last_episode_to_air": last, "next_episode_to_air": nxt}


def _on_air(number, air):
    return {"season_number": number, "episode_number": 1, "air_date": air}


def _answer(number, air, episodes, name=None):
    return {"season_number": number, "name": f"Season {number}" if name is None else name, "air_date": air,
            "episodes": [{"episode_number": e, "name": n, "air_date": a, "runtime": r} for e, n, a, r in episodes]}


def _run(db, tmdb, budget_min=60, clock=None, prefix="[BOT]"):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        stats = mod.follow_shows(db, tmdb, TODAY, budget_min=budget_min, clock=clock or (lambda: 0.0),
                                 prefix=prefix)
    return stats, out.getvalue()


def _counts(**kw):
    base = dict.fromkeys(("shows", "seasons_read", "new_seasons", "new_episodes", "changed_episodes", "missing",
                          "errors", "left"), 0)
    base.update(kw)
    return base


class _Clock:
    """Minutes that pass only when a show's detail is asked."""

    def __init__(self, minutes_per_show):
        self.now, self.step = 0.0, minutes_per_show * 60

    def __call__(self):
        return self.now

    def tick(self, _tmdb_id):
        self.now += self.step


# ── the season posters (RUN B5.29) ────────────────────────────────────────────

CDN = "https://project.supabase.invalid/storage/v1/object/public/media-images/"
W500 = "https://image.tmdb.org/t/p/w500/"
YEAR = 31536000


class _PosterDb(_Db):
    """The REAL SupabaseClient over the fake tables; Storage recorded, its
    address ending in '?' as the stored ones do."""

    def __init__(self, store, events, refused_uploads=()):
        super().__init__(store)
        self.events, self.refused_uploads, self.uploads = events, set(refused_uploads), []

    def upload_image(self, bucket, path, image_bytes, content_type="image/jpeg", cache_seconds=None):
        self.uploads.append((bucket, path, image_bytes, cache_seconds))
        self.events.append(("upload", path))
        return None if path in self.refused_uploads else CDN + path + "?"


def _pdetail(seasons):
    """A /tv/{id} answer whose seasons carry their poster_path: (number, count, air, poster_path)."""
    return {"seasons": [{"season_number": n, "episode_count": c, "air_date": a, "name": f"Season {n}",
                         "poster_path": p} for n, c, a, p in seasons],
            "last_episode_to_air": None, "next_episode_to_air": None}


def _poster_show(media_id, tmdb_id, title, popularity, seasons):
    """A show, its stored seasons (none with a poster, none to read) and its detail: (number, air, file)."""
    return (_show(media_id, tmdb_id, title, popularity=popularity, runtime=30),
            [_season(f"s-{media_id}-{n}", media_id, n, 8, air) for n, air, _ in seasons],
            _pdetail([(n, 8, air, file) for n, air, file in seasons]))


def _poster_run(db, tmdb, events, broken=(), budget_min=60, clock=None, prefix="[BOT]"):
    def download(url):
        events.append(("download", url))
        return None if url in broken else b"jpeg-" + url.rsplit("/", 1)[-1].encode()

    with mock.patch.object(migrate_images, "download_image", download):
        return _run(db, tmdb, budget_min=budget_min, clock=clock, prefix=prefix)


# ── the cases ─────────────────────────────────────────────────────────────────

HP_EPISODES = ([(1, "The Boy Who Lived", day(-7), 58), (2, "The Vanishing Glass", day(0), 55)]
               + [(n, f"Chapter {n}", day(7 * (n - 2)), None) for n in range(3, 9)])


class EpisodesTest(unittest.TestCase):

    def test_e1_harry_potter_gets_its_eight_episodes_and_a_second_run_writes_nothing(self):
        store = _Store(media=[_show("m-hp", 224377, "Harry Potter", popularity=900.0)],
                       seasons=[_season("s-hp-1", "m-hp", 1, 1, day(-7), poster=POSTER)],
                       episodes=[_episode("e-hp-1", "s-hp-1", 1, "Episode 1", day(-7))])
        tmdb = _Tmdb(details={224377: _detail([(0, 2, "2026-11-01"), (1, 8, day(-7))],
                                              last=_on_air(1, day(0)), nxt=_on_air(1, day(7)))},
                     seasons={(224377, 1): _answer(1, day(-7), HP_EPISODES)})
        db = _Db(store)

        stats, out = _run(db, tmdb)

        self.assertEqual(stats, _counts(shows=1, seasons_read=1, new_episodes=7, changed_episodes=1), out)
        self.assertEqual(store.episodes("s-hp-1"), sorted(HP_EPISODES))
        self.assertEqual([r["id"] for r in store.rows("media_episodes", episode_number=1)], ["e-hp-1"])
        season = store.rows("media_seasons", id="s-hp-1")[0]
        self.assertEqual((season["episode_count"], season["poster_url"], season["name"], season["air_date"]),
                         (8, POSTER, "Season 1", day(-7)))
        self.assertEqual(len(store.rows("media_seasons", media_id="m-hp")), 1)
        writes = store.writes()
        kinds = [(w[0], w[1]) for w in writes]
        self.assertNotIn(("upsert", "media_seasons"), kinds)
        self.assertEqual(kinds.count(("upsert", "media_episodes")), 1)
        self.assertLess(kinds.index(("upsert", "media_episodes")), kinds.index(("update", "media_seasons")))
        self.assertEqual([w[2] for w in writes if w[:2] == ("update", "media_seasons")], [{"episode_count": 8}])
        self.assertEqual([w[2]["p_media_id"] for w in writes if w[0] == "rpc"], ["m-hp"])
        self.assertEqual(store.rows("media", id="m-hp")[0]["runtime"], 56)
        self.assertEqual(tmdb.asked, ["/tv/224377", "/tv/224377/season/1"])
        self.assertEqual(tmdb.quiet["/tv/224377"], frozenset({404}))
        self.assertIn("«Harry Potter» tv/224377 season 1 — 7 new, 1 changed", out)
        self.assertEqual(mod.episodes_line("[BOT]", stats),
                         "[BOT] EPISODES shows=1 seasons_read=1 new_seasons=0 new_episodes=7 changed_episodes=1 "
                         "missing=0 errors=0 left=0")

        store.log.clear()
        tmdb.asked.clear()
        again, out = _run(db, tmdb)

        self.assertEqual(store.writes(), [], out)
        self.assertEqual(again, _counts(shows=1, seasons_read=1))
        self.assertEqual(tmdb.asked, ["/tv/224377", "/tv/224377/season/1"])
        self.assertEqual(store.episodes("s-hp-1"), sorted(HP_EPISODES))

    def test_e2_a_failed_episode_write_leaves_the_count_and_the_next_run_completes_it(self):
        store = _Store(media=[_show("m-a", 100, "Arrival", runtime=40)],
                       seasons=[_season("s-a-1", "m-a", 1, 1, day(-14))],
                       episodes=[_episode("e-a-1", "s-a-1", 1, "Pilot", day(-14), 40)])
        one = [(1, "Pilot", day(-14), 40), (2, "Two", day(-7), 41), (3, "Three", day(0), 42)]
        two = [(n, f"Later {n}", "2027-06-01", None) for n in range(1, 5)]
        tmdb = _Tmdb(details={100: _detail([(1, 3, day(-14)), (2, 4, "2027-06-01")], last=_on_air(1, day(0)))},
                     seasons={(100, 1): _answer(1, day(-14), one), (100, 2): _answer(2, "2027-06-01", two)})
        store.fail_upserts["media_episodes"] = 2
        db = _Db(store)

        stats, out = _run(db, tmdb)

        self.assertEqual(stats, _counts(shows=1, seasons_read=2, new_seasons=1, errors=2), out)
        self.assertEqual(store.rows("media_seasons", id="s-a-1")[0]["episode_count"], 1)
        self.assertEqual(store.episodes("s-a-1"), [(1, "Pilot", day(-14), 40)])
        new_season = store.rows("media_seasons", media_id="m-a", season_number=2)
        self.assertEqual([r["episode_count"] for r in new_season], [0])
        self.assertEqual(store.episodes(new_season[0]["id"]), [])
        self.assertEqual([r["episode_count"] for w in store.writes() if w[:2] == ("upsert", "media_seasons")
                          for r in w[2]], [0])
        self.assertNotIn("update", [w[0] for w in store.writes() if w[1] == "media_seasons"])

        again, out = _run(db, tmdb)

        self.assertEqual(again, _counts(shows=1, seasons_read=2, new_episodes=6), out)
        self.assertEqual(store.rows("media_seasons", id="s-a-1")[0]["episode_count"], 3)
        self.assertEqual(store.episodes("s-a-1"), one)
        self.assertEqual(store.rows("media_seasons", id=new_season[0]["id"])[0]["episode_count"], 4)
        self.assertEqual(store.episodes(new_season[0]["id"]), two)

    def test_e3_a_date_moved_on_a_season_on_air_is_written_with_the_same_count(self):
        def stored(media_id, tmdb_id, title, popularity):
            sid = f"s-{media_id}"
            return ([_show(media_id, tmdb_id, title, popularity=popularity, runtime=30)],
                    [_season(sid, media_id, 1, 3, day(-20))],
                    [_episode(f"{sid}-{n}", sid, n, f"Part {n}", air, 30)
                     for n, air in ((1, day(-20)), (2, day(-13)), (3, day(53)))])

        media, seasons, episodes = [], [], []
        for media_id, tmdb_id, title, popularity in (("b", 200, "Next In Sixty", 30.0), ("c", 300, "Too Far", 20.0),
                                                     ("d", 400, "Last In Fourteen", 10.0)):
            m, s, e = stored(media_id, tmdb_id, title, popularity)
            media += m
            seasons += s
            episodes += e
        media.append(_show("e", 500, "Book", popularity=5.0, runtime=30))
        seasons.append(_season("s-e", "e", 1, 2, day(20), name="Book One", poster=POSTER))
        episodes += [_episode("s-e-1", "s-e", 1, "Opening", day(20), 30), _episode("s-e-2", "s-e", 2, "Close",
                                                                                     day(27), 30)]
        seasons.append(_season("s-d2", "d", 2, 0, day(200)))      # announced while season 1 airs
        store = _Store(media=media, seasons=seasons, episodes=episodes)
        moved3 = [(1, "Part 1", day(-20), 30), (2, "Part 2", day(-13), 30), (3, "Part 3", day(60), 30)]
        moved2 = [(1, "Part 1", day(-20), 30), (2, "Part 2", day(-12), 30), (3, "Part 3", day(53), 30)]
        tmdb = _Tmdb(details={200: _detail([(1, 3, day(-20))], nxt=_on_air(1, day(60))),
                              300: _detail([(1, 3, day(-20))], last=_on_air(1, day(-15)), nxt=_on_air(1, day(61))),
                              400: _detail([(1, 3, day(-20)), (2, 0, day(200))], last=_on_air(1, day(-14))),
                              500: _detail([(1, 2, day(34))])},
                     seasons={(200, 1): _answer(1, day(-20), moved3), (300, 1): _answer(1, day(-20), moved3),
                              (400, 1): _answer(1, day(-20), moved2),
                              (500, 1): _answer(1, day(34), [(1, "Opening", day(20), 30), (2, "Close", day(27), 30)],
                                                name="")})

        stats, out = _run(_Db(store), tmdb)

        self.assertEqual(stats, _counts(shows=4, seasons_read=3, changed_episodes=2), out)
        self.assertEqual(tmdb.asked, ["/tv/200", "/tv/200/season/1", "/tv/300", "/tv/400", "/tv/400/season/1",
                                      "/tv/500", "/tv/500/season/1"])
        self.assertEqual(store.episodes("s-b"), moved3)
        self.assertEqual(store.episodes("s-d"), moved2)
        self.assertEqual([r[2] for r in store.episodes("s-c")], [day(-20), day(-13), day(53)])
        self.assertEqual([r["episode_count"] for r in store.rows("media_seasons")], [3, 3, 3, 2, 0])
        self.assertEqual([w[2] for w in store.writes() if w[:2] == ("update", "media_seasons")],
                         [{"air_date": day(34)}])
        book = store.rows("media_seasons", id="s-e")[0]
        self.assertEqual((book["air_date"], book["name"], book["poster_url"]), (day(34), "Book One", POSTER))
        self.assertNotIn(("upsert", "media_seasons"), [(w[0], w[1]) for w in store.writes()])

    def test_e4_who_is_followed_most_popular_first_each_once_and_none_left_out(self):
        media = [_show("m-r", 10, "R", popularity=10.0), _show("m-ip", 11, "IP", "In Production", 50.0),
                 _show("m-pl", 12, "PL", "Planned", 5.0), _show("m-pi", 13, "PI", "Pilot", 1.0),
                 _show("m-er", 14, "ER", "Ended", 30.0), _show("m-ee", 15, "EE", "Ended", 20.0),
                 _show("m-eb", 16, "EB", "Ended", 99.0), _show("m-cf", 17, "CF", "Canceled", 40.0),
                 _show("m-xm", 18, "XM", popularity=70.0, missing=True),
                 _show("m-xe", 24, "XE", "Ended", 65.0, missing=True),
                 _show("m-cx", 26, "CX", "Canceled", 45.0), _show("m-ns", 25, "NS", None, 85.0),
                 _show("m-mv", 19, "MV", popularity=80.0, media_type="movie"),
                 _show("m-ue", 20, "UE", popularity=60.0, enriched=False),
                 _show("m-us", 21, "US", popularity=3.0, enriched=False),
                 _show("m-en", 22, "EN", popularity=2.0), _show("m-404", 23, "Gone", popularity=4.0)]
        layout = {"m-r": (10, 2, day(-10)), "m-ip": (11, 0, day(90)), "m-pl": (12, 0, None),
                  "m-pi": (13, 1, day(-400)), "m-er": (14, 8, day(-100)), "m-ee": (15, 6, day(-180)),
                  "m-eb": (16, 6, day(-181)), "m-cf": (17, 10, day(-30)), "m-xm": (18, 3, day(-5)),
                  "m-cx": (26, 5, day(30)), "m-ns": (25, 3, day(-5)),
                  "m-xe": (24, 3, day(-5)), "m-us": (21, 4, day(-300)), "m-404": (23, 1, day(-500))}
        seasons = [_season(f"s-{mid}", mid, 2 if mid == "m-cf" else 1, count, air)
                   for mid, (_, count, air) in layout.items()]
        details = {tmdb_id: _detail([(2 if mid == "m-cf" else 1, count, air)])
                   for mid, (tmdb_id, count, air) in layout.items()}
        details[22] = _detail([(1, 2, day(-50))])
        store = _Store(media=media, seasons=seasons)
        tmdb = _Tmdb(details=details, missing={23},
                     seasons={(22, 1): _answer(1, day(-50), [(1, "One", day(-50), 30), (2, "Two", day(-43), 30)])})

        stats, out = _run(_Db(store), tmdb)

        self.assertEqual(tmdb.asked, ["/tv/11", "/tv/17", "/tv/14", "/tv/15", "/tv/10", "/tv/12", "/tv/23",
                                      "/tv/21", "/tv/22", "/tv/22/season/1", "/tv/13"], out)
        self.assertEqual(stats, _counts(shows=10, seasons_read=1, new_seasons=1, new_episodes=2, missing=1))
        self.assertEqual(tmdb.quiet["/tv/23"], frozenset({404}))
        self.assertEqual([r["episode_count"] for r in store.rows("media_seasons", media_id="m-en")], [2])
        self.assertEqual({w[:2] for w in store.writes()},
                         {("upsert", "media_seasons"), ("upsert", "media_episodes"), ("update", "media_seasons"),
                          ("rpc", "get_avg_episode_runtime"), ("update", "media")})

        many = [_show(f"m-{i:04d}", 5000 + i, f"Show {i}", popularity=float(i)) for i in range(2501)]
        store = _Store(media=many, seasons=[_season(f"s-{i:04d}", f"m-{i:04d}", 1, 1, day(-1000))
                                            for i in range(2501)])
        tmdb = _Tmdb(details={5000 + i: _detail([(1, 1, day(-1000))]) for i in range(2501)})

        stats, out = _run(_Db(store), tmdb)

        self.assertEqual(stats, _counts(shows=2501), out)
        self.assertEqual(sorted(tmdb.asked), sorted(f"/tv/{5000 + i}" for i in range(2501)))
        self.assertEqual(tmdb.asked[:2], ["/tv/7500", "/tv/7499"])
        season_reads = [e for e in store.log if e[:2] == ("select", "media_seasons")
                        and any(f[0] == "media_id" for f in e[2])]
        self.assertEqual(len(season_reads), 26)
        self.assertTrue(all(len(f[2]) <= 100 for e in season_reads for f in e[2] if f[0] == "media_id"))
        self.assertEqual([e[3] for e in store.log if e[:2] == ("select", "media")], [1000, 1000, 1000])
        self.assertEqual(store.writes(), [])

    def test_e5_an_empty_name_or_runtime_keeps_ours_a_withdrawn_date_goes_and_nothing_is_deleted(self):
        store = _Store(media=[_show("m-f", 600, "Fields", runtime=45)],
                       seasons=[_season("s-f", "m-f", 1, 4, day(-40))],
                       episodes=[_episode("e-1", "s-f", 1, "Pilot", day(-40), 50),
                                 _episode("e-2", "s-f", 2, "The Second", day(-33), 48),
                                 _episode("e-3", "s-f", 3, "Third", day(-26), 47),
                                 _episode("e-4", "s-f", 4, "Fourth", day(-19), 46)])
        tmdb = _Tmdb(details={600: _detail([(1, 5, day(-40))])},
                     seasons={(600, 1): _answer(1, None, [(1, "", day(-40), None), (2, "  ", None, 0),
                                                          (3, "Third (Extended)", day(-26), None)],
                                                name="Fields, Part One")})

        stats, out = _run(_Db(store), tmdb)

        self.assertEqual(stats, _counts(shows=1, seasons_read=1, changed_episodes=2), out)
        self.assertEqual(store.episodes("s-f"), [(1, "Pilot", day(-40), 50), (2, "The Second", None, 48),
                                                 (3, "Third (Extended)", day(-26), 47),
                                                 (4, "Fourth", day(-19), 46)])
        self.assertEqual(sorted(r["id"] for r in store.rows("media_episodes")), ["e-1", "e-2", "e-3", "e-4"])
        upserts = [w[2] for w in store.writes() if w[:2] == ("upsert", "media_episodes")]
        self.assertEqual([[row["episode_number"] for row in rows] for rows in upserts], [[2, 3]])
        season = store.rows("media_seasons", id="s-f")[0]
        self.assertEqual((season["episode_count"], season["name"], season["air_date"]),
                         (3, "Fields, Part One", day(-40)))
        self.assertEqual([w[2] for w in store.writes() if w[:2] == ("update", "media_seasons")],
                         [{"name": "Fields, Part One", "episode_count": 3}])
        self.assertNotIn("rpc", [w[0] for w in store.writes()])

    def test_e6_failures_stop_or_count_and_no_line_carries_the_api_key(self):
        def shows(n, start=1000, count=1):
            media = [_show(f"m-{i}", start + i, f"Show {i}", popularity=float(n - i), runtime=30) for i in range(n)]
            seasons = [_season(f"s-{i}", f"m-{i}", 1, count, day(-1000)) for i in range(n)]
            details = {start + i: _detail([(1, 1, day(-1000))]) for i in range(n)}
            return media, seasons, details

        # a failed read of the shows: one error, nothing asked
        media, seasons, details = shows(3)
        store = _Store(media=media, seasons=seasons)
        store.refuse = lambda op, table, filters: op == "select" and table == "media"
        tmdb = _Tmdb(details=details)
        stats, out = _run(_Db(store), tmdb)
        self.assertEqual(stats, _counts(errors=1), out)
        self.assertEqual((tmdb.asked, store.writes()), ([], []))
        self.assertIn("the shows to follow could not be read", out)
        self.assertNotIn("fake-supabase-key", out)

        # a failed read of our seasons is an error for each of its shows, never "no seasons":
        # nothing is asked or written, and the 25th in a row stops the walk
        media, seasons, details = shows(30)
        store = _Store(media=media, seasons=seasons)
        store.refuse = lambda op, table, filters: (op == "select" and table == "media_seasons"
                                                   and any(f[0] == "media_id" for f in filters))
        tmdb = _Tmdb(details=details)
        stats, out = _run(_Db(store), tmdb)
        self.assertEqual(stats, _counts(errors=25, left=5), out)
        self.assertEqual((tmdb.asked, store.writes()), ([], []))
        self.assertNotIn("fake-supabase-key", out)

        # a failed read of a season's episodes is that season's error: nothing written over ours
        media, seasons, details = shows(1, count=3)
        store = _Store(media=media, seasons=seasons,
                       episodes=[_episode("e-1", "s-0", 1, "Kept", day(-1000), 30)])
        store.refuse = lambda op, table, filters: op == "select" and table == "media_episodes"
        tmdb = _Tmdb(details=details, seasons={(1000, 1): _answer(1, day(-1000), [(1, "", day(-1000), None)])})
        stats, out = _run(_Db(store), tmdb)
        self.assertEqual(stats, _counts(shows=1, seasons_read=1, errors=1), out)
        self.assertEqual(store.writes(), [])
        self.assertEqual(store.episodes("s-0"), [(1, "Kept", day(-1000), 30)])

        # 25 failures in a row stop the run (a TMDB 5xx is an error, never missing); a success between them does not
        media, seasons, details = shows(30)
        tmdb = _Tmdb(details=details, fail=set(details))
        stats, out = _run(_Db(_Store(media=media, seasons=seasons)), tmdb)
        self.assertEqual(stats, _counts(shows=25, errors=25, left=5), out)
        self.assertEqual(len(tmdb.asked), 25)
        self.assertIn("25 failures in a row", out)
        self.assertIn("5 show(s) left", out)
        self.assertIn("500 Server Error: Internal Server Error for url: https://api.themoviedb.org/3/tv/1000", out)
        self.assertNotIn("fake-tmdb-key", out)
        self.assertNotIn("api_key", out)

        media, seasons, details = shows(49)
        tmdb = _Tmdb(details=details, fail=set(details) - {1024})
        stats, out = _run(_Db(_Store(media=media, seasons=seasons)), tmdb)
        self.assertEqual(stats, _counts(shows=49, errors=48), out)

        # a show whose season failed is a failure in the row too
        media, seasons, details = shows(26, count=3)
        tmdb = _Tmdb(details=details, fail_paths={f"/tv/{1000 + i}/season/1" for i in range(26)})
        stats, out = _run(_Db(_Store(media=media, seasons=seasons)), tmdb)
        self.assertEqual(stats, _counts(shows=25, seasons_read=25, errors=25, left=1), out)
        self.assertIn("season 1 — error: 500 Server Error: Internal Server Error for url: "
                      "https://api.themoviedb.org/3/tv/1000/season/1", out)
        self.assertNotIn("api_key", out)

        # TMDB's 401 ends the run (TmdbClient._get exits): never swallowed
        class _Refused(_Tmdb):
            def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
                if path == "/tv/1001":
                    self.asked.append(path)
                    raise SystemExit(1)
                return super()._get(path, params, retries, quiet_statuses)

        media, seasons, details = shows(3)
        tmdb = _Refused(details=details)
        with self.assertRaises(SystemExit):
            _run(_Db(_Store(media=media, seasons=seasons)), tmdb)
        self.assertEqual(tmdb.asked, ["/tv/1000", "/tv/1001"])

        # the time budget, checked before each show
        media, seasons, details = shows(5)
        clock = _Clock(25)
        tmdb = _Tmdb(details=details, on_detail=clock.tick)
        stats, out = _run(_Db(_Store(media=media, seasons=seasons)), tmdb, budget_min=60, clock=clock)
        self.assertEqual(stats, _counts(shows=3, left=2), out)
        self.assertIn("time budget of 60 min reached; 2 show(s) left", out)

        # by hand: 170 minutes, exit 1 when errors is above 0
        def by_hand(store, tmdb, clock):
            out = io.StringIO()
            with mock.patch.dict(os.environ, ENV, clear=True), \
                    mock.patch.object(mod, "SupabaseClient", lambda **kw: _Db(store)), \
                    mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
                    contextlib.redirect_stdout(out):
                try:
                    mod.main(today=TODAY, clock=clock)
                except SystemExit as exc:
                    return exc.code, out.getvalue()
            return None, out.getvalue()

        media, seasons, details = shows(10)
        clock = _Clock(25)
        code, out = by_hand(_Store(media=media, seasons=seasons), _Tmdb(details=details, on_detail=clock.tick), clock)
        self.assertIsNone(code, out)
        self.assertIn("[EPISODES] EPISODES shows=7 seasons_read=0 new_seasons=0 new_episodes=0 "
                      "changed_episodes=0 missing=0 errors=0 left=3", out.splitlines())

        media, seasons, details = shows(30)
        code, out = by_hand(_Store(media=media, seasons=seasons), _Tmdb(details=details, fail=set(details)),
                            lambda: 0.0)
        self.assertEqual(code, 1, out)
        self.assertIn("[EPISODES] EPISODES shows=25 seasons_read=0 new_seasons=0 new_episodes=0 "
                      "changed_episodes=0 missing=0 errors=25 left=5", out.splitlines())
        self.assertNotIn("api_key", out)

        # the nightly: its errors go into the SUMMARY, and the run goes on to its end
        class _NightlyDb(nightly._Db):
            def get_followed_shows(self, today):
                return [_show("m-77", 77, "Broken Show", runtime=30)]

            def get_show_seasons(self, media_ids):
                return {"m-77": [_season("s-77", "m-77", 1, 1, "2020-01-01")]}

        class _Today(date):
            @classmethod
            def today(cls):
                return TODAY

        class _Now(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime(TODAY.year, TODAY.month, TODAY.day, 6, 0, tzinfo=tz)

        with mock.patch.object(nightly.bot_main, "date", _Today), \
                mock.patch.object(nightly.bot_main, "datetime", _Now), \
                mock.patch.object(nightly.bot_main, "time", SimpleNamespace(monotonic=lambda: 0.0)):
            out = nightly._run_nightly(_NightlyDb(), nightly._Tmdb(fail={"/tv/77"}))
        lines = out.splitlines()
        summary = [i for i, line in enumerate(lines) if line.startswith("[BOT] SUMMARY ")]
        self.assertEqual(len(summary), 1, out)
        self.assertRegex(lines[summary[0]], r" errors=1 ")
        line = ("[BOT] EPISODES shows=1 seasons_read=0 new_seasons=0 new_episodes=0 changed_episodes=0 "
                "missing=0 errors=1 left=0")
        self.assertIn(line, lines)
        self.assertGreater(lines.index(line), summary[0])
        self.assertIn("[BOT] COUNTRIES country_rows=0 country_errors=0", lines)

    def test_e7_backfills_carries_episodes_once_and_its_job_runs_the_script(self):
        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("episodes"), 1)
        self.assertEqual(options.index("episodes") + 1, options.index("renamed-providers"))
        job = _job(text, "follow-episodes")
        self.assertIn("    if: github.event.inputs.job == 'episodes'\n", job)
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
            self.assertNotIn("bot.episodes", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("\n  schedule:", text)

    def test_e8_a_new_season_gets_its_poster_and_only_the_right_ones_are_copied(self):
        held = CDN + "seasons/1399/"
        store = _Store(media=[_show("m-p", 1399, "Posters", popularity=50.0, runtime=50)],
                       seasons=[_season("s-0", "m-p", 0, 2, "2026-10-01"),                       # season 0
                                _season("s-1", "m-p", 1, 8, "2026-08-31"),                       # 31 August
                                _season("s-2", "m-p", 2, 8, "2026-09-01"),                       # 1 September
                                _season("s-3", "m-p", 3, 0, None),                               # no date
                                _season("s-4", "m-p", 4, 8, "2026-10-01"),                       # no poster on TMDB
                                _season("s-5", "m-p", 5, 8, "2026-10-15", poster=held + "5.jpg?"),   # the other writers'
                                _season("s-6", "m-p", 6, 8, "2026-11-01", poster=held + "6-sixth.jpg?"),   # ours, same file
                                _season("s-7", "m-p", 7, 8, "2026-11-15", poster=held + "7-oldseventh.jpg?")])  # another
        tmdb = _Tmdb(details={1399: _pdetail([(0, 2, "2026-10-01", "/zero.jpg"), (1, 8, "2026-08-31", "/first.jpg"),
                                              (2, 8, "2026-09-01", "/second.jpg"), (3, 0, None, "/third.jpg"),
                                              (4, 8, "2026-10-01", None), (5, 8, "2026-10-15", "/fifth.jpg"),
                                              (6, 8, "2026-11-01", "/sixth.jpg"),
                                              (7, 8, "2026-11-15", "/newseventh.jpg"),
                                              (8, 2, day(30), "/eighth.jpg")])},           # a new season, to come
                     seasons={(1399, 8): _answer(8, day(30), [(1, "One", day(30), None), (2, "Two", day(37), None)])})
        before = copy.deepcopy(store.tables["media_seasons"])
        events = []
        db = _PosterDb(store, events)

        stats, out = _poster_run(db, tmdb, events)

        self.assertEqual(stats, _counts(shows=1, seasons_read=1, new_seasons=1, new_episodes=2), out)
        self.assertEqual(tmdb.asked, ["/tv/1399", "/tv/1399/season/8"])
        self.assertEqual([e for e in events if e[0] == "download"],
                         [("download", W500 + "second.jpg"), ("download", W500 + "newseventh.jpg"),
                          ("download", W500 + "eighth.jpg")])
        self.assertEqual(db.uploads, [("media-images", "seasons/1399/2-second.jpg", b"jpeg-second.jpg", YEAR),
                                      ("media-images", "seasons/1399/7-newseventh.jpg", b"jpeg-newseventh.jpg", YEAR),
                                      ("media-images", "seasons/1399/8-eighth.jpg", b"jpeg-eighth.jpg", YEAR)])
        expected = copy.deepcopy(before)
        expected[2]["poster_url"] = CDN + "seasons/1399/2-second.jpg?"
        expected[7]["poster_url"] = CDN + "seasons/1399/7-newseventh.jpg?"
        self.assertEqual(store.tables["media_seasons"][:8], expected)
        self.assertEqual(store.tables["media_seasons"][8:],
                         [{"id": "media_seasons-new-1", "media_id": "m-p", "season_number": 8, "name": "Season 8",
                           "episode_count": 2, "air_date": day(30),
                           "poster_url": CDN + "seasons/1399/8-eighth.jpg?", "vote_average": None}])
        self.assertEqual([(w[2], w[3]) for w in store.writes() if w[:2] == ("update", "media_seasons")
                          and "poster_url" in w[2]],
                         [({"poster_url": CDN + f"seasons/1399/{key}.jpg?"},
                           (("media_id", "eq", "m-p"), ("season_number", "eq", number)))
                          for number, key in ((2, "2-second"), (7, "7-newseventh"), (8, "8-eighth"))])
        lines = out.splitlines()
        self.assertIn("[BOT] SEASON_POSTERS wanted=3 written=3 failed=0 left=0", lines)
        self.assertEqual(sum(line.startswith("[BOT] SEASON_POSTERS ") for line in lines), 1)
        self.assertEqual(mod.STAT_KEYS, ("shows", "seasons_read", "new_seasons", "new_episodes", "changed_episodes",
                                         "missing", "errors", "left"))

        store.log.clear()
        events.clear()
        db.uploads.clear()
        tmdb.asked.clear()
        again, out = _poster_run(db, tmdb, events)

        self.assertEqual(again, _counts(shows=1), out)
        self.assertEqual((events, db.uploads, store.writes()), ([], [], []))
        self.assertEqual(tmdb.asked, ["/tv/1399"])
        self.assertIn("[BOT] SEASON_POSTERS wanted=0 written=0 failed=0 left=0", out.splitlines())

    def test_e9_the_posters_come_after_the_walk_and_never_fail_it(self):
        def keyless(out):
            for key in ("fake-supabase-key", "fake-tmdb-key", "apikey", "api_key"):
                self.assertNotIn(key, out)

        def stored(*shows):
            media, seasons, details = [], [], {}
            for m, s, d in shows:
                media.append(m)
                seasons += s
                details[m["tmdb_id"]] = d
            return media, seasons, details

        # every detail first, then the posters, the most popular show first; a failed download, upload and
        # UPDATE each leave the season as it was, never an error, and the next poster is copied
        media, seasons, details = stored(
            _poster_show("m-a", 501, "Alpha", 30.0, [(1, "2026-10-01", "/a1.jpg"), (2, "2026-11-01", "/a2.jpg")]),
            _poster_show("m-b", 502, "Bravo", 20.0, [(1, "2026-10-01", "/b1.jpg")]),
            _poster_show("m-c", 503, "Charlie", 10.0, [(1, "2026-12-01", "/c1.jpg")]))
        store = _Store(media=media, seasons=seasons)
        store.refuse = lambda op, table, filters: (op == "update" and table == "media_seasons"
                                                   and ("media_id", "eq", "m-b") in filters)
        before = copy.deepcopy(store.tables["media_seasons"])
        events = []
        tmdb = _Tmdb(details=details, on_detail=lambda tmdb_id: events.append(("detail", tmdb_id)))
        db = _PosterDb(store, events, refused_uploads={"seasons/501/2-a2.jpg"})

        stats, out = _poster_run(db, tmdb, events, broken={W500 + "a1.jpg"})

        self.assertEqual(stats, _counts(shows=3), out)
        self.assertEqual(events, [("detail", 501), ("detail", 502), ("detail", 503),
                                  ("download", W500 + "a1.jpg"),
                                  ("download", W500 + "a2.jpg"), ("upload", "seasons/501/2-a2.jpg"),
                                  ("download", W500 + "b1.jpg"), ("upload", "seasons/502/1-b1.jpg"),
                                  ("download", W500 + "c1.jpg"), ("upload", "seasons/503/1-c1.jpg")])
        expected = copy.deepcopy(before)
        expected[3]["poster_url"] = CDN + "seasons/503/1-c1.jpg?"
        self.assertEqual(store.tables["media_seasons"], expected)
        self.assertIn("[BOT] SEASON_POSTERS wanted=4 written=1 failed=3 left=0", out.splitlines())
        for label in ("«Alpha» tv/501 season 1", "«Alpha» tv/501 season 2", "«Bravo» tv/502 season 1"):
            self.assertEqual(sum(label in line and "poster" in line for line in out.splitlines()), 1, out)
        keyless(out)

        # ten failures in a row stop the posters; a success between them starts the count again
        media, seasons, details = stored(_poster_show("m-t", 600, "Twenty-One", 5.0,
                                                      [(n, "2026-10-01", f"/t{n}.jpg") for n in range(1, 22)]))
        store = _Store(media=media, seasons=seasons)
        events = []
        db = _PosterDb(store, events)
        stats, out = _poster_run(db, _Tmdb(details=details), events,
                                 broken={W500 + f"t{n}.jpg" for n in range(1, 21) if n != 10})
        self.assertEqual(stats, _counts(shows=1), out)
        self.assertEqual([e[1] for e in events if e[0] == "download"], [W500 + f"t{n}.jpg" for n in range(1, 21)])
        self.assertEqual([path for _, path, _, _ in db.uploads], ["seasons/600/10-t10.jpg"])
        self.assertIn("[BOT] SEASON_POSTERS wanted=21 written=1 failed=19 left=1", out.splitlines())
        self.assertIn("10 failures in a row", out)
        keyless(out)

        # the walk's budget covers the posters: a walk that spent it copies none
        media, seasons, details = stored(*(_poster_show(f"m-{i}", 700 + i, f"Show {i}", 50.0 - i,
                                                        [(1, "2026-10-01", f"/s{i}.jpg")]) for i in range(5)))
        clock = _Clock(25)
        events = []
        db = _PosterDb(_Store(media=media, seasons=seasons), events)
        stats, out = _poster_run(db, _Tmdb(details=details, on_detail=clock.tick), events, budget_min=60,
                                 clock=clock)
        self.assertEqual(stats, _counts(shows=3, left=2), out)
        self.assertEqual((events, db.uploads), ([], []))
        self.assertIn("[BOT] SEASON_POSTERS wanted=3 written=0 failed=0 left=3", out.splitlines())

        # a walk stopped by its 25 failures copies none
        media, seasons, details = stored(*(_poster_show(f"m-{i}", 800 + i, f"Show {i}", 50.0 - i,
                                                        [(1, "2026-10-01", f"/f{i}.jpg")]) for i in range(26)))
        events = []
        db = _PosterDb(_Store(media=media, seasons=seasons), events)
        stats, out = _poster_run(db, _Tmdb(details=details, fail={801 + i for i in range(25)}), events)
        self.assertEqual(stats, _counts(shows=26, errors=25), out)
        self.assertIn("25 failures in a row", out)
        self.assertEqual((events, db.uploads), ([], []))
        self.assertIn("[BOT] SEASON_POSTERS wanted=1 written=0 failed=0 left=1", out.splitlines())
        keyless(out)

        # a season whose insert failed gets no poster; the stored one beside it does
        media, seasons, details = stored(_poster_show("m-n", 900, "November", 5.0, [(1, "2026-10-01", "/n1.jpg")]))
        details[900]["seasons"].append({"season_number": 2, "episode_count": 1, "air_date": "2026-11-01",
                                        "name": "Season 2", "poster_path": "/n2.jpg"})
        store = _Store(media=media, seasons=seasons)
        store.fail_upserts["media_seasons"] = 1
        events = []
        db = _PosterDb(store, events)
        tmdb = _Tmdb(details=details, seasons={(900, 2): _answer(2, "2026-11-01", [(1, "One", "2026-11-01", 30)])})
        stats, out = _poster_run(db, tmdb, events, prefix="[EPISODES]")
        self.assertEqual(stats, _counts(shows=1, seasons_read=1, errors=1), out)
        self.assertEqual(store.rows("media_seasons", season_number=2), [])
        self.assertEqual([e for e in events if e[0] == "download"], [("download", W500 + "n1.jpg")])
        self.assertEqual([path for _, path, _, _ in db.uploads], ["seasons/900/1-n1.jpg"])
        self.assertIn("[EPISODES] SEASON_POSTERS wanted=1 written=1 failed=0 left=0", out.splitlines())
        keyless(out)



if __name__ == "__main__":
    unittest.main()
