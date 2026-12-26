"""
Unit tests for the awaited titles (RUN B5.19 · 1): the first Trakt Lists run
(26/12, 04:44 UTC) saw 35 titles in Trakt's anticipated lists that public.media
does not have, and of the ten it named F.A.S.T., Shiver and Haikyu!! open in
2027 and were missing from Coming Soon. The catalogue's door lets a future
title in on popularity 2 or more and cannot see Trakt. So after Phase A
(never with TRAKT_PHASES=related), main takes the missing anticipated titles
with 1,000 lists or more (get_coming_soon's own cut), asks TMDB for each one's
detail, and lets in, as a bare row carrying its Trakt fields and
trakt_synced_at in the same insert, the ones filters.door_admits_awaited
admits: the door's rejections (poster, language, adult, spam) hold, and the
date is after today.

THE TRAP: get_catalog_tmdb_index prints and swallows a failed chunk, so a title
we DO have can look missing; the insert is SupabaseClient.insert_media_if_new,
upsert_media's payload with ignore_duplicates, which never updates a row; and
more than 40 titles over the cut in one run is one WARNING line, none asked.

Fakes only: main runs whole, with TraktClient, SupabaseClient and TmdbClient
swapped for recorders sharing one list of events; insert_media_if_new and
upsert_media are the real ones, over a stand-in for supabase's client. No
network, no database; the clock is injected, and filters' own date.today()
is swapped for a wrong day, so only the injected clock can decide the date
rule. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import types
import unittest
from datetime import date, datetime, timezone
from unittest import mock

import requests

from bot import filters, sync_trakt
from bot.filters import build_bare_media_record
from bot.supabase_client import SupabaseClient

NOW = datetime(2026, 12, 26, 9, 11, tzinfo=timezone.utc)
RUN = NOW.isoformat()
FAKE_ENV = {"TRAKT_CLIENT_ID": "fake-trakt-client-id", "SUPABASE_URL": "https://project.supabase.invalid",
            "SUPABASE_KEY": "fake-supabase-key", "TMDB_API_KEY": "fake-tmdb-key", "TRAKT_PHASES": "lists"}

# Our catalogue: tmdb_id -> (media.id, media_type). 1416 is a show here.
CATALOG = {550: ("m-550", "movie"), 1416: ("t-1416", "tv")}


class _WrongToday(date):
    """filters' date, with a today() long after every fixture date: a door
    that fell back to it instead of the injected clock would refuse them all."""

    @classmethod
    def today(cls):
        return cls(2031, 1, 1)


def _trakt_title(tmdb_id, title, **extra):
    return {"title": title, "year": 2027, "ids": {"trakt": tmdb_id + 7, "tmdb": tmdb_id},
            "rating": 7.1, "votes": 30, **extra}


def _awaited(tmdb_id, title, lists, kind="movie"):
    """One /anticipated item."""
    return {"list_count": lists, ("movie" if kind == "movie" else "show"): _trakt_title(tmdb_id, title)}


def _detail(kind, title, date, language="en", poster="/poster.jpg"):
    """A TMDB detail answer; popularity 1.2, so the door alone would only ask."""
    detail = {"overview": f"About {title}.", "poster_path": poster, "original_language": language,
              "vote_average": 0.0, "vote_count": 0, "popularity": 1.2, "status": "Planned",
              "genres": [{"id": 28, "name": "Action"}]}
    if kind == "movie":
        detail.update(title=title, release_date=date, adult=False, imdb_id=None)
    else:
        detail.update(name=title, first_air_date=date)
    return detail


WEEKLY = [{"watcher_count": 100, "movie": _trakt_title(550, "Fight Club")}]

LISTS = {
    ("weekly", "movie"): WEEKLY,
    ("anticipated", "movie"): [_awaited(1300001, "F.A.S.T.", 1000), _awaited(1300002, "Shiver", 999)],
    ("anticipated", "tv"): [_awaited(2400001, "Haikyu!!", 1500, kind="tv")],
}
DETAILS = {
    "/movie/1300001": _detail("movie", "F.A.S.T.", "2027-03-05"),
    "/tv/2400001": _detail("tv", "Haikyu!!", "2027-02-01", language="ja"),
}


class _Trakt:
    """TraktClient: each list from *lists* by (list, media_type), one page."""

    def __init__(self, events, lists):
        self.events, self.lists = events, lists

    def _answer(self, name, media_type):
        self.events.append(("trakt", name, media_type))
        return list(self.lists.get((name, media_type), [])), 1

    def get_most_watched(self, media_type, period, page, limit):
        return self._answer(period, media_type)

    def get_trending(self, media_type, page, limit):
        return self._answer("trending", media_type)

    def get_anticipated(self, media_type, page, limit):
        return self._answer("anticipated", media_type)

    def rate_limit_summary(self):
        return "trakt_limit=unknown trakt_pauses=0 trakt_429=0"


class _Tmdb:
    """TmdbClient: _get answers a detail by path (or raises it); a path not
    in *answers* gets *default*'s detail."""

    def __init__(self, events, answers, default):
        self.events, self.answers, self.default = events, answers, default

    def _get(self, path, params=None, retries=3, quiet_statuses=frozenset()):
        self.events.append(("tmdb", path))
        answer = self.answers.get(path)
        if answer is None and self.default is not None:
            answer = self.default(path)
        if isinstance(answer, BaseException):
            raise answer
        if answer is None:
            raise AssertionError(f"no TMDB answer for {path}")
        return dict(answer)


class _MediaQuery:
    """One PostgREST request on public.media: upsert, update, select … eq …
    maybe_single — recorded as one event at execute(), applied to rows."""

    def __init__(self, store):
        self.store, self.op, self.filters = store, None, {}

    def upsert(self, payload, *, on_conflict="", ignore_duplicates=False, **kwargs):
        self.op = ("upsert", dict(payload), on_conflict, ignore_duplicates)
        return self

    def update(self, payload):
        self.op = ("update", dict(payload))
        return self

    def select(self, columns):
        self.op = self.op or ("select", columns)
        return self

    def eq(self, column, value):
        self.filters[column] = value
        return self

    def maybe_single(self):
        return self

    def execute(self):
        rows, kind = self.store.rows, self.op[0]
        self.store.events.append(self.op + (dict(self.filters),))
        if kind == "upsert":
            payload, ignore = self.op[1], self.op[3]
            if payload["tmdb_id"] in rows and ignore:
                return types.SimpleNamespace(data=[])       # ON CONFLICT DO NOTHING: nothing returned
            row = {"id": f"new-{payload['tmdb_id']}", **rows.get(payload["tmdb_id"], {}), **payload}
            rows[payload["tmdb_id"]] = row
            return types.SimpleNamespace(data=[dict(row)])
        if kind == "update":
            for row in rows.values():
                if all(row.get(k) == v for k, v in self.filters.items()):
                    row.update(self.op[1])
            return types.SimpleNamespace(data=[])
        row = rows.get(self.filters.get("tmdb_id"))
        return types.SimpleNamespace(data={"id": row["id"]} if row else None)


class _Media:
    """supabase's client, for table("media") only; *rows* by tmdb_id."""

    def __init__(self, events, rows):
        self.events, self.rows = events, rows

    def table(self, name):
        assert name == "media", name
        return _MediaQuery(self)


class _Db(SupabaseClient):
    """main's db: the real insert_media_if_new and upsert_media over _Media;
    Phase A's doors recorded by name."""

    def __init__(self, events, catalog=CATALOG, rows=None):
        self.events, self.catalog = events, catalog
        self.client = _Media(events, dict(rows or {}))   # no create_client: nothing real is built

    def get_catalog_tmdb_index(self, tmdb_ids):
        self.events.append(("index", sorted(tmdb_ids)))
        return {t: {"id": self.catalog[t][0], "media_type": self.catalog[t][1]}
                for t in tmdb_ids if t in self.catalog}

    def update_trakt_list_signals(self, tmdb_id, fields, synced_at_iso):
        self.events.append(("signals", tmdb_id))

    def remember_trakt_signals(self, rows, synced_at_iso):
        self.events.append(("remember", len(rows)))
        return len(rows)

    def decay_trakt_heat(self, run_start_iso):
        self.events.append(("decay",))
        return 0, 1


def _run(lists=LISTS, answers=DETAILS, catalog=CATALOG, rows=None, env=None, default=None):
    """sync_trakt.main with the fakes. *env* entries override FAKE_ENV; a
    None value unsets the variable."""
    events, built, out, code = [], [], io.StringIO(), None
    db = _Db(events, catalog, rows)
    trakt = _Trakt(events, lists)
    tmdb = _Tmdb(events, answers, default)

    def make_tmdb(*args, **kwargs):
        built.append(("TmdbClient", kwargs.get("api_key", args[0] if args else None)))
        return tmdb

    environ = {k: v for k, v in {**FAKE_ENV, **(env or {})}.items() if v is not None}
    with mock.patch.dict(os.environ, environ), \
            mock.patch.object(sync_trakt, "TraktClient", lambda **kw: trakt), \
            mock.patch.object(sync_trakt, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(sync_trakt, "TmdbClient", make_tmdb), \
            mock.patch.object(filters, "date", _WrongToday), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        for key in ("TRAKT_LISTS_MIN_AGE_HOURS", "TMDB_API_KEY"):
            if key not in environ:
                os.environ.pop(key, None)   # restored by patch.dict
        try:
            sync_trakt.main(clock=lambda: NOW)
        except SystemExit as exc:
            code = exc.code
    return types.SimpleNamespace(code=code, events=events, built=built, out=out.getvalue(), db=db)


def _inserts(run):
    return [e for e in run.events if e[0] == "upsert"]


def _lines(run, words):
    return [line for line in run.out.splitlines() if words in line]


def _awaited_line(run):
    """The AWAITED line, checked to follow the SUMMARY line ('' if absent)."""
    lines = run.out.splitlines()
    at = next((i for i, line in enumerate(lines) if "SUMMARY" in line), None)
    return lines[at + 1] if at is not None and at + 1 < len(lines) and "AWAITED" in lines[at + 1] else ""


def _upsert_media_payload(media_dict):
    """What the real upsert_media sends for *media_dict* (its upsert's payload)."""
    events = []
    with contextlib.redirect_stdout(io.StringIO()):
        _Db(events).upsert_media(media_dict)
    return next(e[1] for e in events if e[0] == "upsert")


def _expected_record(kind, tmdb_id, detail, lists):
    """The bare row the order asks for, built here from its parts."""
    record = build_bare_media_record(
        tmdb_id=tmdb_id, media_type=kind, title=detail.get("title") or detail.get("name"),
        overview=detail.get("overview"), poster_path=detail.get("poster_path"),
        release_date=detail.get("release_date") or detail.get("first_air_date"),
        original_language=detail.get("original_language"), vote_average=detail.get("vote_average"),
        vote_count=detail.get("vote_count"), popularity=detail.get("popularity"),
        genres=[g["name"] for g in detail.get("genres", []) if g.get("name")],
        imdb_id=detail.get("imdb_id"), status=detail.get("status"))
    return {**record, "trakt_anticipated_score": lists, "trakt_rating": 7.1, "trakt_vote_count": 30,
            "trakt_synced_at": RUN}


class TraktAwaitedTest(unittest.TestCase):

    def test_a_title_with_1000_lists_a_poster_a_language_and_a_future_date_goes_in_with_its_trakt_fields(self):
        run = _run()

        self.assertIsNone(run.code)
        inserts = _inserts(run)
        self.assertEqual([(e[1]["media_type"], e[1]["tmdb_id"]) for e in inserts],
                         [("movie", 1300001), ("tv", 2400001)])
        for event, (kind, tmdb_id, lists) in zip(inserts, (("movie", 1300001, 1000), ("tv", 2400001, 1500))):
            with self.subTest(title=f"{kind}/{tmdb_id}"):
                _, payload, on_conflict, ignore_duplicates, _ = event
                self.assertEqual((on_conflict, ignore_duplicates), ("tmdb_id", True))
                # upsert_media's own payload, with the Trakt fields and the stamp in the same insert.
                want = _upsert_media_payload(_expected_record(kind, tmdb_id, DETAILS[f"/{kind}/{tmdb_id}"], lists))
                self.assertEqual(payload, want)
                self.assertEqual((payload["trakt_anticipated_score"], payload["trakt_synced_at"]), (lists, RUN))
        self.assertEqual(inserts[1][1]["title"], "Haikyu!!")
        self.assertEqual(inserts[1][1]["release_date"], "2027-02-01")
        # One insert each and nothing else written to media: no read-back, no update.
        self.assertEqual([e[0] for e in run.events if e[0] in ("upsert", "update", "select")], ["upsert", "upsert"])
        self.assertEqual(len(_lines(run, "movie/1300001")), 1)
        self.assertIn("added", _lines(run, "movie/1300001")[0])
        self.assertIn("«F.A.S.T.»", _lines(run, "movie/1300001")[0])
        self.assertIn("1,000 lists", _lines(run, "movie/1300001")[0])
        self.assertEqual(run.built, [("TmdbClient", "fake-tmdb-key")])
        self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=3 asked=2 added=2 refused=0 errors=0")
        # First, how many are missing and how many reach the cut — before any title is asked.
        lines = run.out.splitlines()
        opening = "[TRAKT SYNC] Awaited: 3 anticipated title(s) not in the catalogue, 2 with 1,000 lists or more."
        self.assertEqual(lines.count(opening), 1, run.out)
        self.assertLess(lines.index(opening), lines.index(_lines(run, "movie/1300001")[0]))

    def test_999_lists_is_never_asked(self):
        run = _run()
        self.assertEqual([e[1] for e in run.events if e[0] == "tmdb"], ["/movie/1300001", "/tv/2400001"])
        self.assertEqual(_lines(run, "movie/1300002"), [])

        # Only a title under the cut: no TMDB client at all, and the counts say why.
        run = _run(lists={**LISTS, ("anticipated", "movie"): [_awaited(1300002, "Shiver", 999)],
                          ("anticipated", "tv"): []})
        self.assertIsNone(run.code)
        self.assertEqual(run.built, [])
        self.assertEqual(_inserts(run), [])
        self.assertIn("[TRAKT SYNC] Awaited: 1 anticipated title(s) not in the catalogue, 0 with 1,000 lists or more.",
                      run.out.splitlines())   # one missing, none at the cut
        self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=1 asked=0 added=0 refused=0 errors=0")

    def test_another_language_no_poster_no_date_and_a_past_date_are_each_refused_with_their_line(self):
        lists = {**LISTS, ("anticipated", "movie"): [
            _awaited(1300011, "Elsewhere", 1200), _awaited(1300012, "Faceless", 1200),
            _awaited(1300013, "Someday", 1200), _awaited(1300014, "Last Month", 1200),
            _awaited(1300001, "F.A.S.T.", 1000)]}
        answers = {**DETAILS,
                   "/movie/1300011": _detail("movie", "Elsewhere", "2027-05-01", language="hi"),
                   "/movie/1300012": _detail("movie", "Faceless", "2027-05-01", poster=None),
                   "/movie/1300013": _detail("movie", "Someday", ""),
                   "/movie/1300014": _detail("movie", "Last Month", "2026-12-01")}
        run = _run(lists, answers)

        self.assertIsNone(run.code)
        for tmdb_id, why in ((1300011, "'hi'"), (1300012, "poster"), (1300013, "no date"), (1300014, "2026-12-01")):
            with self.subTest(tmdb_id=tmdb_id):
                said = _lines(run, f"movie/{tmdb_id}")
                self.assertEqual(len(said), 1, run.out)
                self.assertIn("refused", said[0])
                self.assertIn(why, said[0])
        self.assertEqual([e[1]["tmdb_id"] for e in _inserts(run)], [1300001, 2400001])   # control: these go in
        self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=6 asked=6 added=2 refused=4 errors=0")

    def test_a_number_already_in_the_table_is_not_written_over_and_more_than_40_inserts_nothing(self):
        with self.subTest(case="already there"):
            # 1300001 is in media, but the catalogue lookup missed it (a failed chunk).
            kept = {"id": "m-kept", "tmdb_id": 1300001, "title": "Kept as it was", "media_type": "movie"}
            lists = {**LISTS, ("anticipated", "movie"): [_awaited(1300001, "F.A.S.T.", 1000),
                                                         _awaited(1416, "A Movie Numbered Like A Show", 1100)]}
            run = _run(lists, rows={1300001: dict(kept)})
            self.assertIsNone(run.code)
            self.assertEqual(run.db.client.rows[1300001], kept)                  # not written over
            sent = [e for e in _inserts(run) if e[1]["tmdb_id"] == 1300001]
            self.assertEqual([(e[2], e[3]) for e in sent], [("tmdb_id", True)])
            self.assertEqual([e for e in run.events if e[0] == "update"], [])
            self.assertNotIn(("signals", 1300001), run.events)                   # nor through Phase A's door
            self.assertIn(("signals", 550), run.events)                          # control: it updates a catalogue title
            said = _lines(run, "movie/1300001")
            self.assertEqual(len(said), 1)
            self.assertIn("already there", said[0])
            # A same-numbered title of the other type: never asked, and one line naming it.
            mismatch = _lines(run, "movie/1416")
            self.assertEqual(len(mismatch), 1, run.out)
            self.assertIn("«A Movie Numbered Like A Show»", mismatch[0])
            self.assertIn("tv", mismatch[0].split("«A Movie Numbered Like A Show»", 1)[1])
            self.assertNotIn(("tmdb", "/movie/1416"), run.events)
            self.assertIn("type_mismatches=1 ", next(l for l in run.out.splitlines() if "SUMMARY" in l))
            self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=2 asked=2 added=1 refused=1 errors=0")

        def many(n, under=0):
            """n missing titles over the cut, and *under* more missing at 999 lists."""
            return {**LISTS, ("anticipated", "movie"): [_awaited(1500000 + i, f"Awaited {i}", 1000 + i)
                                                        for i in range(n)]
                    + [_awaited(1600000 + i, f"Under {i}", 999) for i in range(under)], ("anticipated", "tv"): []}

        def future(path):
            return _detail("movie", f"Title at {path}", "2027-06-01")

        with self.subTest(case="41 over the cut"):
            run = _run(many(41), default=future)
            self.assertIsNone(run.code)
            self.assertEqual(len([l for l in run.out.splitlines() if "WARNING" in l and "41" in l]), 1, run.out)
            self.assertEqual(run.built, [])
            self.assertEqual([e for e in run.events if e[0] == "tmdb"], [])
            self.assertEqual(_inserts(run), [])
            self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=41 asked=0 added=0 refused=0 errors=0")

        with self.subTest(case="40 over the cut among 45 missing, the control"):
            run = _run(many(40, under=5), default=future)
            self.assertEqual(len(_inserts(run)), 40)                             # the cap counts the cut, not the missing
            self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=45 asked=40 added=40 refused=0 errors=0")

    def test_a_failed_tmdb_call_or_no_key_leaves_the_run_at_exit_0_with_the_lists_already_saved(self):
        with self.subTest(case="a failed TMDB call"):
            boom = requests.HTTPError("500 Server Error: Internal Server Error for url: "
                                      "https://api.themoviedb.invalid/3/movie/1300001?api_key=fake-tmdb-key")
            run = _run(answers={**DETAILS, "/movie/1300001": boom})
            self.assertIsNone(run.code)
            said = _lines(run, "movie/1300001")
            self.assertEqual(len(said), 1, run.out)
            self.assertIn("500", said[0])
            self.assertNotIn("fake-tmdb-key", run.out)
            self.assertNotIn("?api_key", run.out)
            self.assertEqual([e[1]["tmdb_id"] for e in _inserts(run)], [2400001])     # the next title still goes in
            first_tmdb = next(i for i, e in enumerate(run.events) if e[0] == "tmdb")
            kinds = [e[0] for e in run.events[:first_tmdb]]
            self.assertIn("signals", kinds)                                          # the lists, saved before
            self.assertIn("decay", kinds)
            self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=3 asked=2 added=1 refused=0 errors=1")

        with self.subTest(case="no TMDB_API_KEY"):
            run = _run(env={"TMDB_API_KEY": None})
            self.assertIsNone(run.code)
            self.assertEqual(run.built, [])
            self.assertEqual(_inserts(run), [])
            self.assertEqual(len(_lines(run, "TMDB_API_KEY")), 1, run.out)
            self.assertIn("signals", [e[0] for e in run.events])
            self.assertIn("decay", [e[0] for e in run.events])
            self.assertEqual(_awaited_line(run), "[TRAKT SYNC] AWAITED missing=3 asked=0 added=0 refused=0 errors=0")


if __name__ == "__main__":
    unittest.main()
