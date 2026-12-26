"""
Unit tests for bot/fix_mixed_titles.py (RUN B5.20): the 21 titles that carry
another title's poster, cast, trailer or photos, fixed once by hand.

  F1 a poster title gets the poster of its own type, written by the row's id;
     the second run writes nothing; a row of the other type is skipped and
     TMDB is not asked;
  F2 a content title ends with exactly the answer's credits and trailers (a
     stored row goes when its KEY, name and role, is not in the answer), the
     upsert before the delete, rt_score and genre None, and another title's
     rows untouched; an answer with no official trailer, or an empty
     videos.results, still removes the wrong one; the second run removes
     nothing;
  F3 an answer without cast, or without videos.results (the key absent, or
     there without them), writes and deletes nothing for that title: errors=1,
     exit 1, and the next title still runs; a failed request's line carries
     no URL query; an answer with no poster, a refresh_poster that returns
     None and an empty migrate_carousel are each that title's error;
  F4 upsert_credits raising deletes nothing;
  F5 backfills.yml carries `mixed-titles` once, last, and its job runs the
     script with the three secrets on that step only.

Fakes only: a database whose tables are lists (every select, upsert, delete
and update recorded in order, a select answering only the columns it asks
for, as PostgREST does, the REAL upsert_credits and upsert_trailers over it)
and a TmdbClient whose _get answers canned payloads (the REAL get_credits and
get_videos read them). download_image is swapped for a stand-in. No
network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import copy
import importlib.util
import io
import os
import re
import unittest
from types import SimpleNamespace
from unittest import mock

import requests

from bot import fix_mixed_titles as mod
from bot import migrate_images
from bot.supabase_client import SupabaseClient
from bot.tmdb import TmdbClient
from tests.test_backfill_dark_logos import _job
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps
from tests.test_workflow_tmdb_mirror import IMAGE_WRITERS

ENV = {"TMDB_API_KEY": "fake-tmdb-key", "SUPABASE_URL": "https://project.supabase.invalid",
       "SUPABASE_KEY": "fake-supabase-key"}
RUN_LINE = "python -m bot.fix_mixed_titles"
W500 = "https://image.tmdb.org/t/p/w500"
SUMMARY_RE = re.compile(
    r"(?m)^\[MIXED\] SUMMARY titles=(\d+) fixed=(\d+) already=(\d+) skipped=(\d+) errors=(\d+) "
    r"removed_credits=(\d+) removed_trailers=(\d+)$")
KEYS = ("titles", "fixed", "already", "skipped", "errors", "removed_credits", "removed_trailers")


# ── the database ──────────────────────────────────────────────────────────────

class _Store:
    """The tables as lists of rows, and every operation in the order it ran."""

    def __init__(self, media, credits=(), trailers=(), fail_upsert_for=()):
        self.tables = {"media": [dict(r) for r in media], "media_credits": [dict(r) for r in credits],
                       "media_trailers": [dict(r) for r in trailers]}
        self.log, self.fail_upsert_for, self.minted = [], set(fail_upsert_for), 0

    def rows(self, table, media_id):
        return [r for r in self.tables[table] if r.get("media_id") == media_id]

    def ops(self, kind, table=None):
        return [entry for entry in self.log if entry[0] == kind and (table is None or entry[1] == table)]


class _Query:
    def __init__(self, store, table):
        self.store, self.table, self.op, self.payload, self.filters, self.conflict = store, table, "select", None, [], ""
        self.columns = ["*"]

    def select(self, columns="*", *_):
        # Only the columns asked for come back, as PostgREST answers.
        self.op, self.columns = "select", [c.strip() for c in columns.split(",")]
        return self

    def eq(self, column, value):
        self.filters.append((column, "eq", value))
        return self

    def in_(self, column, values):
        self.filters.append((column, "in", list(values)))
        return self

    def limit(self, *_):
        return self

    def update(self, payload):
        self.op, self.payload = "update", dict(payload)
        return self

    def delete(self):
        self.op = "delete"
        return self

    def upsert(self, rows, on_conflict="", **_):
        self.op, self.payload, self.conflict = "upsert", [dict(r) for r in rows], on_conflict
        return self

    def _match(self, row):
        return all(row.get(c) == v if how == "eq" else row.get(c) in v for c, how, v in self.filters)

    def execute(self):
        store, rows = self.store, self.store.tables.setdefault(self.table, [])
        if self.op == "select":
            store.log.append(("select", self.table, tuple(map(tuple, ((c, h, tuple(v) if h == "in" else v)
                                                                       for c, h, v in self.filters)))))
            return SimpleNamespace(data=[dict(r) if self.columns == ["*"] else {c: r.get(c) for c in self.columns}
                                         for r in rows if self._match(r)])
        if self.op == "update":
            store.log.append(("update", self.table, self.payload, tuple(self.filters)))
            for row in rows:
                if self._match(row):
                    row.update(self.payload)
            return SimpleNamespace(data=[])
        if self.op == "delete":
            store.log.append(("delete", self.table, tuple((c, h, tuple(v)) for c, h, v in self.filters)))
            store.tables[self.table] = [r for r in rows if not self._match(r)]
            return SimpleNamespace(data=[])
        media_ids = sorted({r.get("media_id") for r in self.payload})
        store.log.append(("upsert", self.table, tuple(media_ids)))
        if store.fail_upsert_for & set(media_ids) and self.table == "media_credits":
            raise RuntimeError("upsert refused by the fake")
        keys = self.conflict.split(",")
        for new in self.payload:
            same = next((r for r in rows if all(r.get(k) == new.get(k) for k in keys)), None)
            if same is not None:
                same.update(new)
            else:
                store.minted += 1
                rows.append({"id": f"new-{store.minted}", **new})
        return SimpleNamespace(data=[])


class _Client:
    def __init__(self, store):
        self.store = store

    def table(self, name):
        return _Query(self.store, name)


class _Db(SupabaseClient):
    """SupabaseClient's REAL writers over the fake client; uploads recorded."""

    def __init__(self, store):
        self.client, self.store = _Client(store), store

    def upload_image(self, bucket, path, image_bytes, content_type="image/jpeg", cache_seconds=None):
        self.store.log.append(("upload", path))
        return f"https://storage.invalid/{bucket}/{path}"


# ── TMDB ──────────────────────────────────────────────────────────────────────

class _Tmdb(TmdbClient):
    """TmdbClient's REAL get_credits and get_videos; _get answers canned payloads."""

    def __init__(self, answers, fail=None):
        self.answers, self.fail, self.asked = answers, dict(fail or {}), []

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        self.asked.append((path, params))
        if path in self.fail:
            raise self.fail[path]
        if path.endswith("/images"):
            return {"backdrops": [{"file_path": "/b1.jpg"}, {"file_path": "/b2.jpg"}]}
        return copy.deepcopy(self.answers[path])


def _main(store, tmdb, env=None, download=None):
    db, out, code = _Db(store), io.StringIO(), 0
    with mock.patch.dict(os.environ, env if env is not None else ENV, clear=True), \
            mock.patch.object(mod, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(mod, "TmdbClient", lambda **kw: tmdb), \
            mock.patch.object(migrate_images, "download_image", download or (lambda url: b"jpeg bytes")), \
            contextlib.redirect_stdout(out):
        try:
            mod.main()
        except SystemExit as exc:
            code = exc.code
    return out.getvalue(), code


def _summary(out):
    m = SUMMARY_RE.search(out)
    return dict(zip(KEYS, (int(g) for g in m.groups()))) if m else None


def _line(out, media_type, tmdb_id):
    """The title's own line (not the store's or the writers' lines)."""
    lines = [l for l in out.splitlines() if l.startswith(f"[MIXED] {media_type}/{tmdb_id} ")]
    return lines[0] if len(lines) == 1 else f"<{len(lines)} lines for {media_type}/{tmdb_id}>"


# ── the two shows that carry a movie's data ───────────────────────────────────

SPONGEBOB = {"id": "uuid-tv-387", "tmdb_id": 387, "media_type": "tv", "title": "SpongeBob SquarePants",
             "rt_score": 98, "genre": "Drama, War"}
TATORT = {"id": "uuid-tv-3034", "tmdb_id": 3034, "media_type": "tv", "title": "Tatort",
          "rt_score": 95, "genre": "Comedy"}
CREDITS = [
    {"id": "c1", "media_id": "uuid-tv-387", "name": "Jürgen Prochnow", "role": "cast"},
    {"id": "c2", "media_id": "uuid-tv-387", "name": "Wolfgang Petersen", "role": "director"},
    {"id": "c3", "media_id": "uuid-tv-387", "name": "Tom Kenny", "role": "cast"},      # right already
    {"id": "c5", "media_id": "uuid-tv-387", "name": "Tom Kenny", "role": "director"},  # a name in the answer, not its key
    {"id": "c4", "media_id": "uuid-tv-3034", "name": "Gene Wilder", "role": "cast"},
    {"id": "c9", "media_id": "uuid-other", "name": "Jürgen Prochnow", "role": "cast"},  # another title
]
TRAILERS = [
    {"id": "t1", "media_id": "uuid-tv-387", "youtube_key": "dasboot1", "name": "Das Boot - Trailer"},
    {"id": "t2", "media_id": "uuid-tv-3034", "youtube_key": "frank1", "name": "Young Frankenstein - Trailer"},
    {"id": "t9", "media_id": "uuid-other", "youtube_key": "dasboot1", "name": "Das Boot - Trailer"},
]
SPONGE_ANSWER = {
    "name": "SpongeBob SquarePants",
    "created_by": [{"name": "Stephen Hillenburg", "profile_path": "/sh.jpg"}],
    "aggregate_credits": {"cast": [
        {"name": "Tom Kenny", "order": 0, "profile_path": "/tk.jpg",
         "roles": [{"character": "SpongeBob SquarePants", "episode_count": 300}]},
        {"name": "Bill Fagerbakke", "order": 1, "profile_path": "/bf.jpg",
         "roles": [{"character": "Patrick Star", "episode_count": 290}]}], "crew": []},
    # A video, but no OFFICIAL trailer: a valid answer, and the wrong trailer still goes.
    "videos": {"results": [{"key": "fanclip", "site": "YouTube", "type": "Clip", "official": False,
                            "name": "A fan clip"}]},
}
TATORT_ANSWER = {
    "name": "Tatort", "created_by": [],
    "aggregate_credits": {"cast": [{"name": "Axel Prahl", "order": 0, "profile_path": "/ap.jpg",
                                    "roles": [{"character": "Frank Thiel", "episode_count": 40}]}], "crew": []},
    "videos": {"results": [{"key": "tatort1", "site": "YouTube", "type": "Trailer", "official": True,
                            "name": "Tatort - Trailer", "published_at": "2020-01-01T00:00:00.000Z"}]},
}


def _content_store(**kwargs):
    return _Store([SPONGEBOB, TATORT], CREDITS, TRAILERS, **kwargs)


def _content_answers(sponge=None, tatort=None):
    return {"/tv/387": sponge if sponge is not None else SPONGE_ANSWER,
            "/tv/3034": tatort if tatort is not None else TATORT_ANSWER}


def _writes_for(store, media_id, tmdb_id):
    """Every write that touched this title: an upsert carrying it, a delete of one of
    its rows, an update of its media row (by id or by tmdb_id), an upload under its number."""
    own = {r["id"] for t in ("media_credits", "media_trailers") for r in
           [r for r in CREDITS + TRAILERS if r["media_id"] == media_id]}
    found = []
    for entry in store.log:
        kind = entry[0]
        if kind == "upsert" and media_id in entry[2]:
            found.append(entry)
        elif kind == "delete" and own & set(entry[2][0][2]):
            found.append(entry)
        elif kind == "update" and (("id", "eq", media_id) in entry[3] or ("tmdb_id", "eq", tmdb_id) in entry[3]):
            found.append(entry)
        elif kind == "upload" and f"/{tmdb_id}/" in entry[1]:
            found.append(entry)
    return found


class PosterTitleTest(unittest.TestCase):

    def test_f1_a_poster_title_gets_its_own_poster_by_id_once_and_the_other_type_is_skipped(self):
        chris = {"id": "uuid-tv-252", "tmdb_id": 252, "media_type": "tv", "title": "Everybody Hates Chris",
                 "poster_path": f"{W500}/wonka.jpg", "poster_url": "https://storage.invalid/media-images/posters/252.jpg"}
        # 71578 is a show on the list; the catalogue holds a MOVIE under that number.
        other = {"id": "uuid-movie-71578", "tmdb_id": 71578, "media_type": "movie", "title": "A movie",
                 "poster_path": "/movie.jpg"}
        store = _Store([chris, other])
        tmdb = _Tmdb({"/tv/252": {"name": "Everybody Hates Chris", "poster_path": "/chris.jpg"}})
        out, code = _main(store, tmdb)

        self.assertEqual(code, 0, out)
        self.assertEqual([path for path, _ in tmdb.asked], ["/tv/252"])          # 71578 never asked, nor the rest
        self.assertEqual(store.ops("update", "media"), [
            ("update", "media", {"poster_url": "https://storage.invalid/media-images/posters/252/chris.jpg",
                                 "poster_path": f"{W500}/chris.jpg"}, (("id", "eq", "uuid-tv-252"),))])
        self.assertEqual(store.ops("upload"), [("upload", "posters/252/chris.jpg")])
        # Every title starts by reading its row by tmdb_id AND media_type.
        self.assertIn(("select", "media", (("tmdb_id", "eq", 252), ("media_type", "eq", "tv"))), store.log)
        self.assertIn(("select", "media", (("tmdb_id", "eq", 71578), ("media_type", "eq", "tv"))), store.log)
        self.assertEqual(store.tables["media"][1]["poster_path"], "/movie.jpg")   # the movie untouched
        self.assertIn("skipped", _line(out, "tv", 71578))
        self.assertIn("fixed", _line(out, "tv", 252))
        self.assertEqual(_summary(out), {"titles": 21, "fixed": 1, "already": 0, "skipped": 20, "errors": 0,
                                         "removed_credits": 0, "removed_trailers": 0})

        # The second run: the poster is already right, nothing is written.
        before = len(store.log)
        out, code = _main(store, _Tmdb({"/tv/252": {"name": "Everybody Hates Chris", "poster_path": "/chris.jpg"}}))
        self.assertEqual(code, 0, out)
        self.assertEqual([e for e in store.log[before:] if e[0] in ("update", "upload", "upsert", "delete")], [])
        self.assertIn("already right", _line(out, "tv", 252))
        self.assertEqual(_summary(out)["already"], 1)
        self.assertEqual(_summary(out)["fixed"], 0)


class ContentTitleTest(unittest.TestCase):

    def test_f2_a_content_title_ends_with_exactly_the_answers_credits_and_trailers(self):
        store, tmdb = _content_store(), _Tmdb(_content_answers())
        out, code = _main(store, tmdb)

        self.assertEqual(code, 0, out)
        # ONE detail call a title with videos and aggregate_credits (then migrate_carousel's images).
        self.assertIn(("/tv/387", {"append_to_response": "videos,aggregate_credits"}), tmdb.asked)
        self.assertEqual([p for p, _ in tmdb.asked if p.startswith("/tv/387")], ["/tv/387", "/tv/387/images"])
        # Exactly the answer's credits and trailers; a row already right keeps its id.
        self.assertEqual({(r["name"], r["role"]) for r in store.rows("media_credits", "uuid-tv-387")},
                         {("Tom Kenny", "cast"), ("Bill Fagerbakke", "cast"), ("Stephen Hillenburg", "created_by")})
        self.assertIn("c3", {r["id"] for r in store.rows("media_credits", "uuid-tv-387")})
        self.assertEqual({(r["name"], r["role"]) for r in store.rows("media_credits", "uuid-tv-3034")},
                         {("Axel Prahl", "cast")})
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", "uuid-tv-387")], [])   # no official one
        self.assertEqual([r["youtube_key"] for r in store.rows("media_trailers", "uuid-tv-3034")], ["tatort1"])
        # Another title's rows untouched.
        self.assertEqual([r["id"] for r in store.rows("media_credits", "uuid-other")], ["c9"])
        self.assertEqual([r["id"] for r in store.rows("media_trailers", "uuid-other")], ["t9"])
        # The deletes go by id, only the rows read before whose KEY (name and role) is not in the
        # answer — Tom Kenny as a director goes, Tom Kenny in the cast stays; each after its table's upsert.
        self.assertEqual(store.ops("delete"), [
            ("delete", "media_credits", (("id", "in", ("c1", "c2", "c5")),)),
            ("delete", "media_trailers", (("id", "in", ("t1",)),)),
            ("delete", "media_credits", (("id", "in", ("c4",)),)),
            ("delete", "media_trailers", (("id", "in", ("t2",)),))])
        log = store.log
        self.assertLess(log.index(("upsert", "media_credits", ("uuid-tv-387",))),
                        log.index(("delete", "media_credits", (("id", "in", ("c1", "c2", "c5")),))))
        self.assertLess(log.index(("upsert", "media_trailers", ("uuid-tv-3034",))),
                        log.index(("delete", "media_trailers", (("id", "in", ("t2",)),))))
        # One line for each row removed: the log is the record of what went.
        for text in ("removed credit: Jürgen Prochnow (cast)", "removed credit: Wolfgang Petersen (director)",
                     "removed credit: Tom Kenny (director)", "removed trailer: Das Boot - Trailer",
                     "removed credit: Gene Wilder (cast)", "removed trailer: Young Frankenstein - Trailer"):
            self.assertEqual(sum(text in l for l in out.splitlines()), 1, text)
        # rt_score and genre None, by id; the photos written.
        for media_id in ("uuid-tv-387", "uuid-tv-3034"):
            self.assertIn(("update", "media", {"rt_score": None, "genre": None}, (("id", "eq", media_id),)), log)
        self.assertEqual({(r["rt_score"], r["genre"]) for r in store.tables["media"]}, {(None, None)})
        self.assertIn(("upload", "carousels/387/0.jpg"), log)
        self.assertEqual(_summary(out), {"titles": 21, "fixed": 2, "already": 0, "skipped": 19, "errors": 0,
                                         "removed_credits": 4, "removed_trailers": 2})

        # The second run removes nothing.
        before = len(store.log)
        out, code = _main(store, _Tmdb(_content_answers()))
        self.assertEqual(code, 0, out)
        self.assertEqual([e for e in store.log[before:] if e[0] == "delete"], [])
        self.assertEqual((_summary(out)["removed_credits"], _summary(out)["removed_trailers"]), (0, 0))

        # An EMPTY videos.results is a valid answer too, not an error: the wrong trailer still goes.
        store = _content_store()
        out, code = _main(store, _Tmdb(_content_answers(sponge={**SPONGE_ANSWER, "videos": {"results": []}})))
        self.assertEqual(code, 0, out)
        self.assertIn("fixed", _line(out, "tv", 387))
        self.assertEqual(store.rows("media_trailers", "uuid-tv-387"), [])
        self.assertEqual(sum("removed trailer: Das Boot - Trailer" in l for l in out.splitlines()), 1)
        self.assertEqual(_summary(out)["errors"], 0)


class FailureTest(unittest.TestCase):

    def test_f3_an_answer_without_cast_or_videos_writes_nothing_and_the_next_title_runs(self):
        no_cast = {k: v for k, v in SPONGE_ANSWER.items() if k != "aggregate_credits"}
        no_videos = {k: v for k, v in SPONGE_ANSWER.items() if k != "videos"}
        empty_cast = {**SPONGE_ANSWER, "aggregate_credits": {"cast": [], "crew": []}}   # the key there, no cast
        videos_without_results = {**SPONGE_ANSWER, "videos": {}}                          # the key there, no results
        for name, answer, why in (("no cast", no_cast, "cast"), ("no videos", no_videos, "videos.results"),
                                  ("empty cast", empty_cast, "cast"),
                                  ("videos without results", videos_without_results, "videos.results")):
            with self.subTest(name):
                store, tmdb = _content_store(), _Tmdb(_content_answers(sponge=answer))
                out, code = _main(store, tmdb)

                self.assertEqual(code, 1, out)
                self.assertEqual(_writes_for(store, "uuid-tv-387", 387), [])         # nothing written or deleted
                self.assertEqual({r["id"] for r in store.rows("media_credits", "uuid-tv-387")},
                                 {"c1", "c2", "c3", "c5"})
                self.assertEqual({r["id"] for r in store.rows("media_trailers", "uuid-tv-387")}, {"t1"})
                self.assertNotIn("/tv/387/images", [p for p, _ in tmdb.asked])
                self.assertIn("error", _line(out, "tv", 387))
                self.assertIn(why, _line(out, "tv", 387))
                # The next title still runs (positive control: this fake does record writes).
                self.assertIn("fixed", _line(out, "tv", 3034))
                self.assertNotEqual(_writes_for(store, "uuid-tv-3034", 3034), [])
                summary = _summary(out)
                self.assertEqual((summary["errors"], summary["fixed"]), (1, 1))

        # A failed request is its line and a count, with no URL query in any line.
        chris = {"id": "uuid-tv-252", "tmdb_id": 252, "media_type": "tv", "title": "Everybody Hates Chris",
                 "poster_path": f"{W500}/wonka.jpg"}
        boom = requests.HTTPError("500 Server Error for url: https://api.themoviedb.org/3/tv/252?api_key=fake-tmdb-key")
        store = _Store([chris, SPONGEBOB, TATORT], CREDITS, TRAILERS)
        out, code = _main(store, _Tmdb(_content_answers(), fail={"/tv/252": boom}))
        self.assertEqual(code, 1, out)
        self.assertIn("error", _line(out, "tv", 252))
        self.assertNotIn("fake-tmdb-key", out)
        self.assertNotIn("?api_key", out)
        self.assertEqual(store.tables["media"][0]["poster_path"], f"{W500}/wonka.jpg")   # the row stays as it was
        self.assertEqual((_summary(out)["errors"], _summary(out)["fixed"]), (1, 2))

        # The other errors the order names, each its line and a count, the run going on:
        # an answer with no poster, a refresh_poster that returns None (its download fails),
        # and a migrate_carousel that returns nothing (the images request fails).
        mash = {"id": "uuid-tv-71578", "tmdb_id": 71578, "media_type": "tv", "title": "M*A*S*H",
                "poster_path": f"{W500}/sixty.jpg"}
        store = _Store([chris, mash, SPONGEBOB, TATORT], CREDITS, TRAILERS)
        answers = {**_content_answers(), "/tv/252": {"name": "Everybody Hates Chris", "poster_path": None},
                   "/tv/71578": {"name": "M*A*S*H", "poster_path": "/mash.jpg"}}
        tmdb = _Tmdb(answers, fail={"/tv/3034/images": RuntimeError("images down")})
        out, code = _main(store, tmdb, download=lambda url: None if url.endswith("/mash.jpg") else b"jpeg bytes")
        self.assertEqual(code, 1, out)
        for media_type, tmdb_id, why in (("tv", 252, "no poster"), ("tv", 71578, "refresh_poster"),
                                         ("tv", 3034, "migrate_carousel")):
            with self.subTest(f"{media_type}/{tmdb_id}"):
                self.assertIn("error", _line(out, media_type, tmdb_id))
                self.assertIn(why, _line(out, media_type, tmdb_id))
        self.assertEqual([(r["poster_path"], r.get("poster_url")) for r in store.tables["media"][:2]],
                         [(f"{W500}/wonka.jpg", None), (f"{W500}/sixty.jpg", None)])   # both rows as they were
        self.assertEqual([e for e in store.ops("update", "media") if ("id", "eq", "uuid-tv-252") in e[3]
                          or ("id", "eq", "uuid-tv-71578") in e[3]], [])
        self.assertEqual(store.tables["media"][3]["rt_score"], 95)          # Tatort stopped at (e), before (f)
        self.assertIn("fixed", _line(out, "tv", 387))                         # control: the run went on
        self.assertEqual((_summary(out)["errors"], _summary(out)["fixed"]), (3, 1))

    def test_f4_upsert_credits_raising_deletes_nothing(self):
        store = _content_store(fail_upsert_for={"uuid-tv-387"})
        out, code = _main(store, _Tmdb(_content_answers()))

        self.assertEqual(code, 1, out)
        self.assertEqual({r["id"] for r in store.rows("media_credits", "uuid-tv-387")}, {"c1", "c2", "c3", "c5"})
        self.assertEqual({r["id"] for r in store.rows("media_trailers", "uuid-tv-387")}, {"t1"})
        self.assertEqual([e for e in _writes_for(store, "uuid-tv-387", 387) if e[0] != "upsert"], [])
        self.assertIn("error", _line(out, "tv", 387))
        # Positive control: the next title's stale rows do go in the same run.
        self.assertIn(("delete", "media_credits", (("id", "in", ("c4",)),)), store.log)
        self.assertEqual(_summary(out)["errors"], 1)


class MixedTitlesJobTest(unittest.TestCase):

    def test_f5_backfills_yml_carries_mixed_titles_once_and_its_job_runs_the_script(self):
        text = BACKFILLS.read_text(encoding="utf-8")
        options = _options(text)
        self.assertEqual(options.count("mixed-titles"), 1)
        self.assertEqual(options[-1], "mixed-titles")
        self.assertEqual(options.count("countries"), 1)          # control: the scan reads the dropdown

        job = _job(text, "fix-mixed-titles")
        self.assertIn("    if: github.event.inputs.job == 'mixed-titles'\n", job)
        self.assertRegex(job, r"(?m)^    timeout-minutes: 15$")
        self.assertRegex(job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", job), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        # The three secrets on the script's step, and on no other.
        job_steps = steps(job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual([(secrets_named(s), step_env(s)) for s in job_steps if s not in script], [([], [])] * 3)
        self.assertEqual(secrets_named(job), SECRETS)
        # In neither full sequence, no schedule; it writes profile_path, so TMDb Mirror's census takes it.
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            self.assertNotIn("bot.fix_mixed_titles", (WORKFLOWS / name).read_text(encoding="utf-8"))
        self.assertNotIn("\n  schedule:", text)
        self.assertIn("fix_mixed_titles", IMAGE_WRITERS)
        # The closed list: 19 posters and 2 content titles, nothing selected from the database.
        self.assertEqual((len(mod.POSTER_TITLES), len(mod.CONTENT_TITLES), len(mod.TITLES)), (19, 2, 21))


if __name__ == "__main__":
    unittest.main()
