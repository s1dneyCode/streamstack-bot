"""
Unit tests for the four sites that write a title's Spanish title and synopsis
(RUN B5.12 · 0b), through supabase_client.write_title_translations:

  the nightly's Step 9  — new titles: `translations` appended LAST to the detail
                          call it already makes (content_ratings,images,
                          watch/providers,translations for a show;
                          release_dates,images,watch/providers,translations for
                          a movie); written only when that call answered;
  the nightly's Step 10 — watch/providers,{regional_append},translations;
  sync_changes' refresh — the same;
  the enrichment        — Step 0's {regional_append},translations.

ZERO extra TMDb requests. The write is best-effort, beside the regional write
and independent of it: a failure prints one line and counts translation_errors;
a detail that answered without the appended key counts
translation_payload_missing, writes nothing and makes no request; a detail call
that failed counts nothing and makes no request. The three SUMMARY lines end
with translation_rows, translation_errors and translation_payload_missing.
media.title, media.overview and the regional rows are written as before.

Fakes only: tests/test_regional_sites.py's, with the REAL translations writer
added to its database (each main() runs end to end on a TMDb client that answers
canned payloads by path and records every request). No network, no database.
Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import copy
import re
import unittest

from bot.supabase_client import TRANSLATIONS_MIGRATION, SupabaseClient
from tests.test_regional_sites import (CATALOG, MOVIE_CERT_ROWS, MOVIE_DATE_ROWS, MOVIE_ROW, NEW_MOVIE, NEW_SHOW, OLD_MOVIE,
                                       OLD_SHOW, REVERIFY, SHOW_CERT_ROWS, SHOW_ROW, _ApiError, _candidate, _Db,
                                       _run_changes, _run_enrich, _run_nightly, _Tmdb)

FAILED = "translations failed — "
CHECK = "_ApiError: new row violates check constraint (code 23514)"


def _item(country, **data):
    return {"iso_3166_1": country, "iso_639_1": "es", "name": "Español", "english_name": "Spanish", "data": data}


# A movie's two Spanish items, a show's one; an English item the parser ignores.
MOVIE_TR = {"translations": [_item("MX", title="Dune: Parte uno", overview="Paul viaja a Arrakis.", tagline="x"),
                             {"iso_3166_1": "US", "iso_639_1": "en", "name": "English", "data": {"title": "Dune"}},
                             _item("ES", title="Dune", overview="Paul llega a Arrakis.")]}
MOVIE_TR_ROWS = {("es-MX", "Dune: Parte uno", "Paul viaja a Arrakis."), ("es-ES", "Dune", "Paul llega a Arrakis.")}
SHOW_TR = {"translations": [_item("MX", name="Juego de tronos", overview="Nueve familias luchan por el trono.")]}
SHOW_TR_ROWS = {("es-MX", "Juego de tronos", "Nueve familias luchan por el trono.")}

STEP9_MOVIE = "release_dates,images,watch/providers,translations"
STEP9_SHOW = "content_ratings,images,watch/providers,translations"
STEP10_MOVIE = "watch/providers,release_dates,translations"
STEP10_SHOW = "watch/providers,content_ratings,translations"

BOT_KEYS = ["discovered", "new_inserted", "reverified", "enriched", "errors", "dedup_cross_type", "skipped_other_type",
            "cross_type_collisions", "release_date_rows", "certification_rows", "regional_errors"]
CHANGES_KEYS = ["checked", "skipped_existing", "new_inserted", "door_rejected", "errors", "refreshed", "refresh_missing", "refresh_errors",
                "refresh_type_mismatches", "refresh_cap_dropped", "release_date_rows", "certification_rows",
                "regional_errors"]
ENRICH_KEYS = ["scanned", "enriched", "missing", "errors", "remaining_null", "release_date_rows", "certification_rows",
               "regional_errors"]
NEW_KEYS = ["translation_rows", "translation_errors", "translation_payload_missing"]


class _TDb(_Db):
    """test_regional_sites' database, with the REAL translations writer over its fake tables."""

    upsert_translations = SupabaseClient.upsert_translations

    def translations(self, media_id):
        """The rows one title got in media_translations, as (locale, title, overview)."""
        return {(row["locale"], row["title"], row["overview"]) for name, rows, _ in self.upserts
                if name == "media_translations" for row in rows if row["media_id"] == media_id}

    def translation_upserts(self):
        return [rows for name, rows, _ in self.upserts if name == "media_translations"]


def _summary_pairs(out: str, prefix: str):
    """The SUMMARY line's key=value pairs, in order, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] SUMMARY (.*)$", out)
    return re.findall(r"(\S+?)=(\S+)", m.group(1)) if m else None


def _counts(out: str, prefix: str):
    """(translation_rows, translation_errors, translation_payload_missing) of a SUMMARY line, or None."""
    m = re.search(rf"(?m)^\[{prefix}\] SUMMARY .* translation_rows=(\d+) translation_errors=(\d+) "
                  rf"translation_payload_missing=(\d+)$", out)
    return tuple(map(int, m.groups())) if m else None


def _failed(out: str) -> list[str]:
    """The translation failure lines: the nightly's and sync_changes' `translations failed — `, the
    enrichment's `translations: failed — ` (its own steps' form, as `regions: failed — `)."""
    return [line for line in out.splitlines() if FAILED in line or "translations: failed — " in line]


# ── the nightly's Step 9 ──────────────────────────────────────────────────

def _cand(tmdb_id, media_type, title):
    return dict(_candidate(tmdb_id, media_type, title), overview=f"The English overview of {title}.")


def _step9(payloads, movies=(700,), shows=(1399,), **kw):
    titles = {700: "Dune", 701: "Arrival", 1399: "Game of Thrones"}
    return _Tmdb(payloads=payloads,
                 lists={"get_popular_movies": [_cand(i, "movie", titles[i]) for i in movies],
                        "get_on_air_tv": [_cand(i, "tv", titles[i]) for i in shows]}, **kw)


NEW_MOVIE_T = dict(NEW_MOVIE, original_title="Dune", translations=MOVIE_TR)
NEW_SHOW_T = dict(NEW_SHOW, original_name="Game of Thrones", translations=SHOW_TR)


class StepNineTest(unittest.TestCase):

    def test_s1_step_9_writes_the_translations_from_its_detail_with_the_same_requests(self):
        db, tmdb = _TDb(), _step9({"/movie/700": NEW_MOVIE_T, "/tv/1399": NEW_SHOW_T})
        out = _run_nightly(db, tmdb)

        self.assertEqual(db.translations("uuid-700"), MOVIE_TR_ROWS)
        self.assertEqual(db.translations("uuid-1399"), SHOW_TR_ROWS)
        self.assertEqual(_counts(out, "BOT"), (3, 0, 0))
        # One detail call a title, as before, with `translations` appended LAST.
        self.assertEqual(sorted(tmdb.gets), [("/movie/700", STEP9_MOVIE), ("/tv/1399", STEP9_SHOW)])

    def test_s5_a_translation_write_that_raises_is_one_line_and_a_count_and_the_title_stands(self):
        db = _TDb(fail_tables={"media_translations"})
        out = _run_nightly(db, _step9({"/movie/700": NEW_MOVIE_T}, shows=()))

        self.assertEqual(_failed(out), [f"[BOT] Step 9 Dune: {FAILED}{CHECK}"])
        self.assertEqual(_counts(out, "BOT"), (0, 1, 0))
        # The title's other writes happened, the regional ones included, and the run reached its SUMMARY.
        self.assertEqual([r["tmdb_id"] for r in db.media], [700])
        self.assertEqual(db.regional("media_release_dates", "uuid-700"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-700"), MOVIE_CERT_ROWS)
        self.assertIn(("last_checked", "uuid-700"), db.calls)
        self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY discovered=1 new_inserted=1 ")

    def test_s5_a_regional_write_that_raises_does_not_stop_the_translation_write(self):
        db = _TDb(fail_tables={"media_release_dates", "media_certifications"})
        out = _run_nightly(db, _step9({"/movie/700": NEW_MOVIE_T}, shows=()))

        self.assertEqual(db.translations("uuid-700"), MOVIE_TR_ROWS)
        self.assertEqual(_counts(out, "BOT"), (2, 0, 0))
        self.assertEqual(len([line for line in out.splitlines() if "regional release dates" in line]), 1)
        self.assertEqual(_failed(out), [])

    def test_s6_a_detail_without_the_key_counts_payload_missing_and_writes_nothing(self):
        db, tmdb = _TDb(), _step9({"/movie/700": NEW_MOVIE, "/tv/1399": NEW_SHOW})
        out = _run_nightly(db, tmdb)

        self.assertEqual(_counts(out, "BOT"), (0, 0, 2))
        self.assertEqual(db.translation_upserts(), [])
        self.assertEqual(len(tmdb.gets), 2)                                  # no request of its own
        # Positive control: the regional rows of the same two details landed.
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)

    def test_s6_a_failed_detail_call_counts_nothing_and_never_writes_another_titles_text(self):
        db = _TDb()
        tmdb = _step9({"/movie/700": NEW_MOVIE_T}, movies=(700, 701), shows=(), fail={"/movie/701"})
        out = _run_nightly(db, tmdb)

        # Control: Dune answered first, then Arrival's call failed (swallowed, as before: the title still inserts).
        self.assertEqual([p for p, _ in tmdb.gets], ["/movie/700", "/movie/701"])
        self.assertEqual([r["tmdb_id"] for r in db.media], [700, 701])
        self.assertEqual(db.translations("uuid-700"), MOVIE_TR_ROWS)
        self.assertEqual(db.translations("uuid-701"), set())                 # never Dune's text
        self.assertEqual(_counts(out, "BOT"), (2, 0, 0))                     # nothing counted for Arrival

    def test_s8_control_step_9_writes_the_english_title_and_overview_and_the_regional_rows_as_before(self):
        db = _TDb()
        _run_nightly(db, _step9({"/movie/700": NEW_MOVIE_T, "/tv/1399": NEW_SHOW_T}))

        records = {r["tmdb_id"]: r for r in db.media}
        self.assertEqual((records[700]["title"], records[700]["overview"]),
                         ("Dune", "The English overview of Dune."))
        self.assertEqual((records[1399]["title"], records[1399]["overview"]),
                         ("Game of Thrones", "The English overview of Game of Thrones."))
        self.assertEqual(db.regional("media_release_dates", "uuid-700"), MOVIE_DATE_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-700"), MOVIE_CERT_ROWS)
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        # Positive control: the Spanish text went to media_translations.
        self.assertEqual(db.translations("uuid-700"), MOVIE_TR_ROWS)


# ── the nightly's Step 10 ─────────────────────────────────────────────────

OLD_MOVIE_T = dict(OLD_MOVIE, translations=MOVIE_TR, overview="An English overview.")
OLD_SHOW_T = dict(OLD_SHOW, translations=SHOW_TR)


class StepTenTest(unittest.TestCase):

    def test_s2_step_10_makes_one_detail_call_with_the_decided_append_and_writes(self):
        db, tmdb = _TDb(reverify=REVERIFY), _Tmdb(payloads={"/movie/550": OLD_MOVIE_T, "/tv/1399": OLD_SHOW_T})
        out = _run_nightly(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/550", STEP10_MOVIE), ("/tv/1399", STEP10_SHOW)])   # ONE a title
        self.assertEqual(db.translations("uuid-550"), MOVIE_TR_ROWS)
        self.assertEqual(db.translations("uuid-1399"), SHOW_TR_ROWS)
        self.assertEqual(_counts(out, "BOT"), (3, 0, 0))

    def test_s5_a_translation_write_that_raises_leaves_step_10s_other_writes(self):
        db = _TDb(reverify=REVERIFY[:1], fail_tables={"media_translations"},
                  fail_with=_ApiError("PGRST205", "Could not find the table 'public.media_translations'"))
        out = _run_nightly(db, _Tmdb(payloads={"/movie/550": OLD_MOVIE_T}))

        lines = _failed(out)
        self.assertEqual(len(lines), 1, lines)
        self.assertTrue(lines[0].startswith(f"[BOT] Step 10 Fight Club: {FAILED}"), lines[0])
        self.assertIn(TRANSLATIONS_MIGRATION, lines[0])                      # a missing table names its migration
        self.assertEqual(_counts(out, "BOT"), (0, 1, 0))
        self.assertEqual(len(db.media_updates("uuid-550")), 1)               # the media update landed
        self.assertIn(("last_checked", "uuid-550"), db.calls)
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)   # and the regional rows
        self.assertRegex(out, r"(?m)^\[BOT\] SUMMARY .* reverified=1 enriched=0 errors=0 ")

    def test_s5_a_regional_write_that_raises_does_not_stop_the_translation_write(self):
        db = _TDb(reverify=REVERIFY[:1], fail_tables={"media_release_dates", "media_certifications"})
        out = _run_nightly(db, _Tmdb(payloads={"/movie/550": OLD_MOVIE_T}))

        self.assertEqual(db.translations("uuid-550"), MOVIE_TR_ROWS)
        self.assertEqual(_counts(out, "BOT"), (2, 0, 0))

    def test_s6_without_the_key_payload_missing_and_a_failed_call_counts_nothing(self):
        db = _TDb(reverify=REVERIFY)
        tmdb = _Tmdb(payloads={"/movie/550": OLD_MOVIE}, fail={"/tv/1399"})
        out = _run_nightly(db, tmdb)

        self.assertEqual(_counts(out, "BOT"), (0, 0, 1))                     # the movie answered keyless; the show failed
        self.assertEqual(db.translation_upserts(), [])
        self.assertEqual([p for p, _ in tmdb.gets], ["/movie/550", "/tv/1399"])   # no request of its own
        # Positive control: the movie's regional rows came from the same answer.
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)

    def test_s8_control_step_10_writes_no_title_or_overview_to_media(self):
        db = _TDb(reverify=REVERIFY)
        _run_nightly(db, _Tmdb(payloads={"/movie/550": OLD_MOVIE_T, "/tv/1399": OLD_SHOW_T}))

        for media_id in ("uuid-550", "uuid-1399"):
            with self.subTest(media_id=media_id):
                (update,) = db.media_updates(media_id)
                self.assertFalse({"title", "overview"} & set(update), update)
                self.assertIn("popularity", update)                          # positive control: Step 10's update
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        self.assertEqual(db.translations("uuid-1399"), SHOW_TR_ROWS)         # the Spanish text went to its table


# ── sync_changes' refresh ─────────────────────────────────────────────────

class SyncChangesTest(unittest.TestCase):

    def test_s3_the_refresh_makes_one_detail_call_with_the_decided_append_and_writes(self):
        db = _TDb(catalog=CATALOG)
        tmdb = _Tmdb(payloads={"/movie/550": OLD_MOVIE_T, "/tv/1399": OLD_SHOW_T},
                     changes={"movie": [550], "tv": [1399]})
        out = _run_changes(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/550", STEP10_MOVIE), ("/tv/1399", STEP10_SHOW)])
        self.assertEqual(db.translations("uuid-550"), MOVIE_TR_ROWS)
        self.assertEqual(db.translations("uuid-1399"), SHOW_TR_ROWS)
        self.assertEqual(_counts(out, "CHANGES"), (3, 0, 0))

    def test_s5_a_translation_write_that_raises_leaves_the_refresh_and_the_reverse(self):
        db = _TDb(catalog=CATALOG, fail_tables={"media_translations"})
        out = _run_changes(db, _Tmdb(payloads={"/tv/1399": OLD_SHOW_T}, changes={"tv": [1399]}))

        self.assertEqual(_failed(out), [f"[CHANGES]   tv/1399: {FAILED}{CHECK}"])
        self.assertEqual(_counts(out, "CHANGES"), (0, 1, 0))
        self.assertEqual(len(db.media_updates("uuid-1399")), 1)
        self.assertIn(("last_checked", "uuid-1399"), db.calls)
        self.assertEqual(db.regional("media_certifications", "uuid-1399"), SHOW_CERT_ROWS)
        self.assertRegex(out, r"(?m)^\[CHANGES\] SUMMARY .* refreshed=1 refresh_missing=0 refresh_errors=0 ")
        # The reverse: a regional write that raises does not stop the translation write.
        db = _TDb(catalog=CATALOG, fail_tables={"media_certifications"})
        out = _run_changes(db, _Tmdb(payloads={"/tv/1399": OLD_SHOW_T}, changes={"tv": [1399]}))
        self.assertEqual(db.translations("uuid-1399"), SHOW_TR_ROWS)
        self.assertEqual(_counts(out, "CHANGES"), (1, 0, 0))

    def test_s6_without_the_key_payload_missing_and_a_failed_call_counts_nothing(self):
        db = _TDb(catalog=CATALOG)
        tmdb = _Tmdb(payloads={"/movie/550": OLD_MOVIE}, changes={"movie": [550], "tv": [1399]}, fail={"/tv/1399"})
        out = _run_changes(db, tmdb)

        self.assertEqual(_counts(out, "CHANGES"), (0, 0, 1))
        self.assertEqual(db.translation_upserts(), [])
        self.assertEqual([p for p, _ in tmdb.gets], ["/movie/550", "/tv/1399"])
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)   # positive control

    def test_s8_control_the_refresh_writes_the_english_overview_and_no_title(self):
        db = _TDb(catalog=CATALOG)
        _run_changes(db, _Tmdb(payloads={"/movie/550": OLD_MOVIE_T}, changes={"movie": [550]}))

        (update,) = db.media_updates("uuid-550")
        self.assertEqual(update.get("overview"), "An English overview.")    # as before: the detail's own overview
        self.assertNotIn("title", update)
        self.assertEqual(db.regional("media_release_dates", "uuid-550"), MOVIE_DATE_ROWS)
        self.assertEqual(db.translations("uuid-550"), MOVIE_TR_ROWS)         # the Spanish text went to its table


# ── the enrichment ────────────────────────────────────────────────────────

def _enrich_tdb(rows, **kw):
    have = [{"media_id": r["id"]} for r in rows]
    return _TDb(queue=rows, tables={"media_trailers": have, "media_credits": have, "media_seasons": have}, **kw)


ENRICH_MOVIE = {"runtime": 155, "release_dates": copy.deepcopy(NEW_MOVIE["release_dates"]), "translations": MOVIE_TR}
ENRICH_SHOW = {"content_ratings": copy.deepcopy(NEW_SHOW["content_ratings"]), "translations": SHOW_TR}


class EnrichmentTest(unittest.TestCase):

    def test_s4_step_0s_call_carries_the_decided_append_and_the_translations_are_written(self):
        db = _enrich_tdb([MOVIE_ROW, SHOW_ROW])
        tmdb = _Tmdb(payloads={"/movie/101": ENRICH_MOVIE, "/tv/1399": ENRICH_SHOW})
        out = _run_enrich(db, tmdb)

        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations"),
                                     ("/tv/1399", "content_ratings,translations")])
        self.assertEqual(db.translations("uuid-101"), MOVIE_TR_ROWS)
        self.assertEqual(db.translations("uuid-102"), SHOW_TR_ROWS)
        self.assertEqual(_counts(out, "ENRICH"), (3, 0, 0))
        self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # the row completed

    def test_s4_when_step_0_failed_no_translations_request_and_nothing_written(self):
        db = _enrich_tdb([MOVIE_ROW])
        tmdb = _Tmdb(payloads={"/movie/101/release_dates": NEW_MOVIE["release_dates"]}, fail={"/movie/101"})
        out = _run_enrich(db, tmdb)

        # Control: the regional single request still happens; nothing asks for the translations.
        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations"), ("/movie/101/release_dates", None)])
        self.assertEqual(db.regional("media_release_dates", "uuid-101"), MOVIE_DATE_ROWS)
        self.assertEqual(db.translation_upserts(), [])
        self.assertEqual(_counts(out, "ENRICH"), (0, 0, 0))                  # a failed call counts nothing

    def test_s5_a_translation_write_that_raises_never_fails_the_row_and_the_reverse(self):
        db = _enrich_tdb([MOVIE_ROW], fail_tables={"media_translations"})
        out = _run_enrich(db, _Tmdb(payloads={"/movie/101": ENRICH_MOVIE}))

        self.assertEqual(_failed(out), [f"[ENRICH]   translations: failed — {CHECK}"])
        self.assertEqual(_counts(out, "ENRICH"), (0, 1, 0))
        self.assertEqual(db.regional("media_release_dates", "uuid-101"), MOVIE_DATE_ROWS)
        self.assertIn({"certification": "PG-13"}, db.media_updates("uuid-101"))          # Step 6 still wrote
        self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # the row completed
        self.assertRegex(out, r"(?m)^\[ENRICH\] SUMMARY scanned=1 enriched=1 missing=0 errors=0 ")
        # The reverse: a regional write that raises does not stop the translation write.
        db = _enrich_tdb([MOVIE_ROW], fail_tables={"media_release_dates", "media_certifications"})
        out = _run_enrich(db, _Tmdb(payloads={"/movie/101": ENRICH_MOVIE}))
        self.assertEqual(db.translations("uuid-101"), MOVIE_TR_ROWS)
        self.assertEqual(_counts(out, "ENRICH"), (2, 0, 0))

    def test_s6_a_detail_without_the_key_counts_payload_missing_and_makes_no_request(self):
        db = _enrich_tdb([MOVIE_ROW])
        tmdb = _Tmdb(payloads={"/movie/101": {"release_dates": NEW_MOVIE["release_dates"]}})
        out = _run_enrich(db, tmdb)

        self.assertEqual(_counts(out, "ENRICH"), (0, 0, 1))
        self.assertEqual(db.translation_upserts(), [])
        self.assertEqual(tmdb.gets, [("/movie/101", "release_dates,translations")])
        self.assertTrue(any("enriched_at" in u for u in db.media_updates("uuid-101")))   # never the row's failure

    def test_s8_control_the_enrichment_writes_no_title_or_overview_to_media(self):
        db = _enrich_tdb([MOVIE_ROW, SHOW_ROW])
        _run_enrich(db, _Tmdb(payloads={"/movie/101": ENRICH_MOVIE, "/tv/1399": ENRICH_SHOW}))

        for media_id in ("uuid-101", "uuid-102"):
            with self.subTest(media_id=media_id):
                for update in db.media_updates(media_id):
                    self.assertFalse({"title", "overview"} & set(update), update)
        self.assertEqual(db.regional("media_certifications", "uuid-101"), MOVIE_CERT_ROWS)
        self.assertEqual(db.translations("uuid-101"), MOVIE_TR_ROWS)         # the Spanish text went to its table


# ── S7: the three SUMMARY lines ───────────────────────────────────────────

class SummaryTest(unittest.TestCase):

    def test_s7_each_summary_ends_with_the_three_counts_after_everything_it_printed_before(self):
        nightly = _run_nightly(_TDb(), _step9({"/movie/700": NEW_MOVIE_T, "/tv/1399": NEW_SHOW_T}))
        changes = _run_changes(_TDb(catalog=CATALOG), _Tmdb(payloads={"/movie/550": OLD_MOVIE_T},
                                                            changes={"movie": [550]}))
        enrich = _run_enrich(_enrich_tdb([MOVIE_ROW]), _Tmdb(payloads={"/movie/101": ENRICH_MOVIE}))
        for prefix, out, keys in (("BOT", nightly, BOT_KEYS), ("CHANGES", changes, CHANGES_KEYS),
                                  ("ENRICH", enrich, ENRICH_KEYS)):
            with self.subTest(summary=prefix):
                pairs = _summary_pairs(out, prefix)
                self.assertIsNotNone(pairs, out)
                self.assertEqual([k for k, _ in pairs], keys + NEW_KEYS)
                self.assertTrue(all(v.isdigit() for k, v in pairs if k in NEW_KEYS), pairs)
        self.assertEqual(_counts(nightly, "BOT"), (3, 0, 0))
        self.assertEqual(_counts(changes, "CHANGES"), (2, 0, 0))
        self.assertEqual(_counts(enrich, "ENRICH"), (2, 0, 0))


if __name__ == "__main__":
    unittest.main()
