"""
Unit tests for the old values a title kept for a list it left (RUN B5.19 · 2):
Phase A wrote only the fields of the lists a title appeared in, and
trakt_decay_heat clears a title only when it appeared in none, so after the
first Trakt Lists run (26/12) 318 movies carried one of only 287 trending ranks
and 329 shows one of 289 — a live list never repeats a rank, so at least 71
titles showed «N watching» with a rank they no longer had. Now every media
update carries the three list columns (trakt_watchers_week,
trakt_trending_rank, trakt_anticipated_score), None for a list the title is
not in; trakt_rating and trakt_vote_count are written when they come and
never nulled. A list that came back empty clears nothing: its column is left
out of that type's updates, with one line saying so — an empty answer from
Trakt is not news about 300 titles.

Phase A runs as in tests/test_trakt_memory, whose stand-ins this file reuses:
the real TraktClient over a router that answers in memory, and a database
fake that records every update. No network, no database, no clock. Run from
the repo root:
    python -m unittest discover -s tests -t . -v
"""

import unittest

from tests.test_trakt_memory import ROUTES, _movie, _phase_a

LIST_COLUMNS = ("trakt_watchers_week", "trakt_trending_rank", "trakt_anticipated_score")


def _update(db, tmdb_id):
    """The fields of *tmdb_id*'s one media update ({} when there is none)."""
    found = [fields for t, fields in db.updates() if t == tmdb_id]
    return found[0] if len(found) == 1 else {}


class TraktStaleListsTest(unittest.TestCase):

    def test_a_title_in_trending_alone_gets_its_rank_and_none_in_the_other_two(self):
        routes = {**ROUTES, "/movies/trending": (200, [{"watchers": 30, "movie": _movie(550, "Fight Club")},
                                                       {"watchers": 12, "movie": _movie(777, "Only Today")}])}
        _, db, _, _ = _phase_a(routes)

        self.assertEqual(_update(db, 777), {"trakt_trending_rank": 2, "trakt_watchers_week": None,
                                            "trakt_anticipated_score": None})
        # trakt_rating and trakt_vote_count: written when they come, never nulled.
        self.assertEqual(_update(db, 348), {"trakt_watchers_week": 80, "trakt_rating": 8.1, "trakt_vote_count": 900,
                                            "trakt_trending_rank": None, "trakt_anticipated_score": None})
        self.assertNotIn("trakt_rating", _update(db, 777))

    def test_a_title_in_the_three_keeps_its_three_values(self):
        routes = {**ROUTES, "/movies/anticipated": (200, [
            {"list_count": 3000, "movie": _movie(550, "Fight Club", rating=8.4321, votes=2000)},
            {"list_count": 4210, "movie": _movie(1170608, "Dune: Part Three", rating=6.5, votes=120)},
            {"movie": _movie(348, "Alien")},                     # in the list, its list_count missing
        ])}
        _, db, _, _ = _phase_a(routes)

        self.assertEqual(_update(db, 550), {"trakt_watchers_week": 100, "trakt_rating": 8.43, "trakt_vote_count": 2000,
                                            "trakt_trending_rank": 1, "trakt_anticipated_score": 3000})
        # A title IN a list is never sent None for it, even when its item came without the count: left as it is.
        self.assertEqual(_update(db, 348), {"trakt_watchers_week": 80, "trakt_rating": 8.1, "trakt_vote_count": 900,
                                            "trakt_trending_rank": None})
        # Control: a title in one list only gets None in the two it is not in.
        self.assertEqual(_update(db, 1170608), {"trakt_anticipated_score": 4210, "trakt_rating": 6.5,
                                                "trakt_vote_count": 120, "trakt_watchers_week": None,
                                                "trakt_trending_rank": None})

    def test_an_empty_anticipated_list_leaves_that_column_out_of_every_update_of_that_type_and_says_so(self):
        _, db, _, out = _phase_a({**ROUTES, "/movies/anticipated": (200, [])})

        movies = [fields for tmdb_id, fields in db.updates() if tmdb_id in (550, 348)]
        self.assertEqual(len(movies), 2)
        for fields in movies:
            self.assertNotIn("trakt_anticipated_score", fields)
        self.assertEqual(_update(db, 348), {"trakt_watchers_week": 80, "trakt_rating": 8.1, "trakt_vote_count": 900,
                                            "trakt_trending_rank": None})
        said = [line for line in out.splitlines() if "trakt_anticipated_score" in line and "empty" in line]
        self.assertEqual(len(said), 1, out)
        self.assertIn("movie", said[0])
        # Control: the shows' anticipated list came back, so their updates carry the column.
        self.assertEqual({c: _update(db, 1396).get(c, "absent") for c in LIST_COLUMNS},
                         {"trakt_watchers_week": 500, "trakt_trending_rank": 1, "trakt_anticipated_score": None})
        self.assertEqual({c: _update(db, 94997).get(c, "absent") for c in LIST_COLUMNS},
                         {"trakt_watchers_week": None, "trakt_trending_rank": None, "trakt_anticipated_score": 50})


if __name__ == "__main__":
    unittest.main()
