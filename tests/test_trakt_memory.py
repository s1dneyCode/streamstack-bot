"""
Unit tests for what Phase A remembers (RUN B5.18 · 1): Trakt's lists already
say things the bot used to drop. The decay nulls trakt_anticipated_score once
a title is on none of the three lists that update media (weekly most-watched,
trending, anticipated), a title leaves /anticipated when it premieres, and the
app's New at Home row needs that score for the 30 days after; /anticipated and
/watched, asked with extended=full, carry each show's network and first_aired.
So Phase A asks one more list per type, /watched/daily, and sends what it
learned to public.trakt_remember_signals(p_rows, p_synced_at) (migration
trakt_memoria_20261226_migracion.sql), ONE call after both types and before
the decay, with only the titles in our catalogue under the same media_type.

THE TRAP: a title that is only in the daily list is remembered but gets no
media update — an update stamps trakt_synced_at, and trakt_decay_heat clears
only rows with an older stamp, so stamping it would keep its stale heat alive.
The media updates carry the same titles and the same fields as before.

The first tests of Phase A with items in its lists. The real TraktClient runs,
with requests.get swapped for a router that records every URL and header and
answers in memory (tests/test_trakt_related's); the database is a fake whose
rpc() records what it is sent. No network, no database, no clock. Run from the
repo root:
    python -m unittest discover -s tests -t . -v
"""

import types
import unittest

from postgrest.exceptions import APIError

from bot import sync_trakt
from bot.supabase_client import SupabaseClient
from tests.test_fail_fast_401 import _outcome
from tests.test_trakt_related import _Router, _client

RUN = "2026-12-26T09:11:00+00:00"
MIGRATION = "trakt_memoria_20261226_migracion.sql"
USER_AGENT = "MovieRealmBot/1.0"

# Our catalogue: tmdb_id -> (media.id, media_type). 1416 is a show here.
CATALOG = {550: ("m-550", "movie"), 348: ("m-348", "movie"), 1170608: ("m-1170608", "movie"),
           777: ("m-777", "movie"), 1416: ("t-1416", "tv"), 1396: ("t-1396", "tv"),
           94997: ("t-94997", "tv")}


def _movie(tmdb_id, title, **extra):
    return {"title": title, "year": 2026, "ids": {"trakt": tmdb_id + 1, "tmdb": tmdb_id}, **extra}


def _show(tmdb_id, title, **extra):
    return {"title": title, "year": 2026, "ids": {"trakt": tmdb_id + 1, "tmdb": tmdb_id}, **extra}


ROUTES = {
    "/movies/watched/weekly": (200, [
        {"watcher_count": 100, "play_count": 300, "movie": _movie(550, "Fight Club", rating=8.4321, votes=2000)},
        {"watcher_count": 80, "play_count": 90, "movie": _movie(348, "Alien", rating=8.1, votes=900)},
    ]),
    "/movies/trending": (200, [{"watchers": 30, "movie": _movie(550, "Fight Club")}]),
    "/movies/anticipated": (200, [
        {"list_count": 4210, "movie": _movie(1170608, "Dune: Part Three", rating=6.5, votes=120)},
        {"list_count": 5000, "movie": _movie(999, "Not In Our Catalogue", rating=0, votes=0)},
    ]),
    "/movies/watched/daily": (200, [
        {"watcher_count": 12, "play_count": 15, "movie": _movie(550, "Fight Club", rating=9.9, votes=5)},
        {"watcher_count": 40, "play_count": 41, "movie": _movie(777, "Only Today", rating=7.0, votes=50)},
        {"watcher_count": 9, "play_count": 9, "movie": _movie(1416, "A Movie Numbered Like A Show")},
    ]),
    "/shows/watched/weekly": (200, [
        {"watcher_count": 500, "play_count": 4000,
         "show": _show(1396, "Breaking Bad", rating=9.3, votes=30000, network="",
                       first_aired="2008-01-21T02:00:00.000Z")},
    ]),
    "/shows/trending": (200, [{"watchers": 60, "show": _show(1396, "Breaking Bad")}]),
    "/shows/anticipated": (200, [
        {"list_count": 50, "show": _show(94997, "House of the Dragon", rating=8.2, votes=1000, network="HBO",
                                         first_aired="2026-06-21T01:00:00.000Z")},
    ]),
    "/shows/watched/daily": (200, [
        {"watcher_count": 25, "play_count": 30,
         "show": _show(94997, "House of the Dragon", rating=8.9, votes=10, network="HBO",
                       first_aired="2026-06-21T01:00:00.000Z")},
    ]),
}

# What trakt_remember_signals must receive for ROUTES, sorted by media_id.
REMEMBERED = [
    {"media_id": "m-1170608", "anticipated": 4210},
    {"media_id": "m-550", "watchers_day": 12},
    {"media_id": "m-777", "watchers_day": 40},
    {"media_id": "t-1396", "first_aired": "2008-01-21T02:00:00.000Z"},
    {"media_id": "t-94997", "anticipated": 50, "watchers_day": 25, "network": "HBO",
     "first_aired": "2026-06-21T01:00:00.000Z"},
]

# The media updates Phase A made before this order, for ROUTES, in order —
# since B5.19 · 2 each also carrying None for a list the title is not in.
UPDATES = [
    (550, {"trakt_watchers_week": 100, "trakt_rating": 8.43, "trakt_vote_count": 2000, "trakt_trending_rank": 1,
           "trakt_anticipated_score": None}),
    (348, {"trakt_watchers_week": 80, "trakt_rating": 8.1, "trakt_vote_count": 900,
           "trakt_trending_rank": None, "trakt_anticipated_score": None}),
    (1170608, {"trakt_anticipated_score": 4210, "trakt_rating": 6.5, "trakt_vote_count": 120,
               "trakt_watchers_week": None, "trakt_trending_rank": None}),
    (1396, {"trakt_watchers_week": 500, "trakt_rating": 9.3, "trakt_vote_count": 30000, "trakt_trending_rank": 1,
            "trakt_anticipated_score": None}),
    (94997, {"trakt_anticipated_score": 50, "trakt_rating": 8.2, "trakt_vote_count": 1000,
             "trakt_watchers_week": None, "trakt_trending_rank": None}),
]


class _HeaderRouter(_Router):
    """test_trakt_related's router, recording each request's headers too."""

    def __init__(self, routes):
        super().__init__(routes)
        self.headers = []

    def __call__(self, url, headers=None, params=None, timeout=None):
        self.headers.append(dict(headers or {}))
        return super().__call__(url, headers=headers, params=params, timeout=timeout)


class _Rpc:
    """supabase's client, for rpc() only: records (name, params as sent) in the
    db's one list of events and answers *answer* (or raises it)."""

    def __init__(self, events, answer):
        self.events, self.answer = events, answer

    def rpc(self, name, params):
        self.events.append(("rpc", name, params))

        def execute():
            if isinstance(self.answer, BaseException):
                raise self.answer
            return types.SimpleNamespace(data=self.answer)

        return types.SimpleNamespace(execute=execute)


class _MemoryDb(SupabaseClient):
    """Phase A's db: the real SupabaseClient's RPC doors over _Rpc, the rest
    faked — every call one event, in order."""

    def __init__(self, answer=3):   # not the 5 rows ROUTES sends: remembered is the server's answer
        self.events = []
        self.client = _Rpc(self.events, answer)   # no create_client: nothing real is built

    def get_catalog_tmdb_index(self, tmdb_ids):
        self.events.append(("index", sorted(tmdb_ids)))
        return {t: {"id": CATALOG[t][0], "media_type": CATALOG[t][1]} for t in tmdb_ids if t in CATALOG}

    def update_trakt_list_signals(self, tmdb_id, fields, synced_at_iso):
        self.events.append(("update", tmdb_id, dict(fields), synced_at_iso))

    def decay_trakt_heat(self, run_start_iso):
        self.events.append(("decay", run_start_iso))
        return 0, 1

    def kinds(self):
        return [e[0] for e in self.events]

    def rpcs(self):
        return [e for e in self.events if e[0] == "rpc"]

    def updates(self):
        return [(e[1], e[2]) for e in self.events if e[0] == "update"]


def _phase_a(routes=ROUTES, answer=3):
    router = _HeaderRouter(dict(routes))
    db = _MemoryDb(answer)
    with _client(router) as client:
        result = _outcome(lambda: sync_trakt._run_phase_a(client, db, RUN, 300))
    return result, db, router, client.out.getvalue()


def _sent(db):
    """The rows of the first trakt_remember_signals call, sorted by media_id
    ([] when there was none, so a missing call fails as an assertion)."""
    rows = db.rpcs()[0][2]["p_rows"] if db.rpcs() else []
    return sorted(rows, key=lambda r: r["media_id"])


class TraktMemoryTest(unittest.TestCase):

    def test_one_rpc_after_both_types_with_the_exact_rows(self):
        stats, db, _, _ = _phase_a()

        self.assertIsInstance(stats, dict)
        self.assertEqual([(name, sorted(params)) for _, name, params in db.rpcs()],
                         [("trakt_remember_signals", ["p_rows", "p_synced_at"])])
        params = db.rpcs()[0][2]
        self.assertIsInstance(params["p_rows"], list)                    # a JSON array, never a string
        self.assertEqual(params["p_synced_at"], RUN)
        self.assertEqual(_sent(db), REMEMBERED)                          # the show with network and first_aired,
        # the movies without them; remembered is what the server answered (3), not the 5 rows sent.
        self.assertEqual(stats.get("remembered"), 3)
        # After both types (two catalogue lookups and every update), before the decay.
        self.assertEqual(db.kinds()[-2:], ["rpc", "decay"])
        self.assertEqual(db.kinds().count("index"), 2)
        self.assertEqual(db.kinds().index("rpc"), len(db.kinds()) - 2)

    def test_a_title_only_in_the_daily_list_is_remembered_and_never_updated(self):
        _, db, _, _ = _phase_a()

        self.assertIn({"media_id": "m-777", "watchers_day": 40}, _sent(db))
        self.assertNotIn(777, [tmdb_id for tmdb_id, _ in db.updates()])
        # The catalogue lookup covers it, still one call for the movies.
        movie_lookup = [e[1] for e in db.events if e[0] == "index"][0]
        self.assertIn(777, movie_lookup)
        # Control: a title in the weekly list too is updated, with the weekly count, not the daily one.
        self.assertIn((550, UPDATES[0][1]), db.updates())

    def test_a_title_outside_the_catalogue_or_under_the_other_type_is_not_sent(self):
        stats, db, _, _ = _phase_a()

        sent_ids = [row["media_id"] for row in _sent(db)]
        self.assertFalse([m for m in sent_ids if m.endswith("-999")])    # anticipated, not in the catalogue
        self.assertNotIn("t-1416", sent_ids)                             # a movie on Trakt, a show here
        self.assertEqual(stats["unmatched_anticipated_ids"], [999])      # logged as before
        # Control: the catalogue's titles under their own type are sent.
        self.assertIn("m-777", sent_ids)
        self.assertIn("t-94997", sent_ids)

    def test_the_media_updates_are_the_same_titles_and_fields_as_before(self):
        _, db, _, _ = _phase_a()

        self.assertEqual(db.updates(), UPDATES)
        self.assertEqual({e[3] for e in db.events if e[0] == "update"}, {RUN})

    def test_each_failure_is_one_line_and_the_decay_still_runs_while_a_403_ends_the_run(self):
        missing = APIError({"code": "PGRST202", "hint": None, "details": None,
                            "message": "Could not find the function public.trakt_remember_signals(p_rows, "
                                       "p_synced_at) in the schema cache"})
        timeout = APIError({"code": "57014", "message": "canceling statement due to statement timeout",
                            "hint": None, "details": None})

        with self.subTest(case="PGRST202"):
            stats, db, _, out = _phase_a(answer=missing)
            self.assertIsInstance(stats, dict)
            self.assertEqual(stats.get("remembered"), 0)
            self.assertEqual(len([l for l in out.splitlines() if MIGRATION in l]), 1)
            self.assertEqual(db.kinds()[-2:], ["rpc", "decay"])

        with self.subTest(case="any other RPC error"):
            stats, db, _, out = _phase_a(answer=timeout)
            self.assertIsInstance(stats, dict)
            self.assertEqual(stats.get("remembered"), 0)
            self.assertEqual(len([l for l in out.splitlines() if "canceling statement due to statement timeout" in l]),
                             1)
            self.assertNotIn(MIGRATION, out)
            self.assertEqual(db.kinds()[-2:], ["rpc", "decay"])

        with self.subTest(case="a failed daily list"):
            routes = {**ROUTES, "/movies/watched/daily": (502, {"error": "bad gateway"})}
            stats, db, _, out = _phase_a(routes)
            self.assertIsInstance(stats, dict)
            said = [l for l in out.splitlines() if l.startswith("[TRAKT SYNC]") and "daily" in l and "fail" in l]
            self.assertEqual(len(said), 1, out)
            self.assertEqual(db.updates(), UPDATES)                      # the other lists as before
            self.assertNotIn("m-777", [row["media_id"] for row in _sent(db)])   # treated as empty
            self.assertIn("t-94997", [row["media_id"] for row in _sent(db)])
            self.assertEqual(db.kinds()[-1], "decay")

        with self.subTest(case="a 403 on the daily list"):
            routes = {**ROUTES, "/shows/watched/daily": (403, {"error": "forbidden"})}
            stats, db, _, out = _phase_a(routes)
            self.assertIsInstance(stats, SystemExit)
            self.assertEqual(stats.code, 1)
            self.assertIn("[TRAKT] ERROR: 403 Forbidden", out)
            self.assertNotIn("decay", db.kinds())
            self.assertEqual(db.rpcs(), [])

    def test_every_request_carries_the_user_agent(self):
        router = _HeaderRouter(dict(ROUTES, **{"/movies/tt0137523/related": (200, [])}))
        db = _MemoryDb()
        with _client(router) as client:
            _outcome(lambda: sync_trakt._run_phase_a(client, db, RUN, 300))
            client.get_related("movie", "tt0137523", limit=20)

        self.assertEqual({h.get("User-Agent") for h in router.headers}, {USER_AGENT})
        # The four lists of each type, the daily one asked like the weekly one, then /related.
        self.assertEqual(router.paths(), ["/movies/watched/weekly", "/movies/trending", "/movies/anticipated",
                                          "/movies/watched/daily", "/shows/watched/weekly", "/shows/trending",
                                          "/shows/anticipated", "/shows/watched/daily",
                                          "/movies/tt0137523/related"])
        self.assertEqual(router.calls[3][1], {"extended": "full", "page": 1, "limit": 100})
        # Control: the auth headers are still there beside it.
        self.assertEqual({(h.get("trakt-api-key"), h.get("trakt-api-version")) for h in router.headers},
                         {("fake-trakt-client-id", "2")})


if __name__ == "__main__":
    unittest.main()
