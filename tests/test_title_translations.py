"""
Unit tests for a title's Spanish title and synopsis (RUN B5.12 · 0a).

bot/tmdb.py parses them from the DETAIL answer with `translations` appended
(append_to_response), with one pure function, title_translations: per wanted
locale `xx-YY` of TRANSLATION_LOCALES («es-MX», «es-ES»), TMDb's FIRST item
whose iso_639_1 is xx and whose iso_3166_1 is YY; its stripped data.title (a
movie) or data.name (a show) — never the item's own `name`, which is the
LANGUAGE's name — and its stripped data.overview; an empty one is None. THE
ORIGINAL-TITLE RULE: when the title is absent and the detail's
original_language is xx, the title is the stripped original_title (a movie)
or original_name (a show), with or without an item for that locale. A locale
with neither is absent; a detail without the appended key gives nothing.
has_translations says whether the key came back; get_translations_payload is
the backfill's one request.

bot/supabase_client.py writes them: upsert_translations (rows deduped by the
primary key, updated_at now, on_conflict media_id,locale, never a delete; an
empty dict writes nothing and makes no request) and write_title_translations,
the one call of the four sites and of the backfill.

Fakes only: tests/test_regional_release_info.py's client, which records every
table call. No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import inspect
import unittest
from datetime import datetime, timezone
from unittest import mock

from bot import supabase_client
from bot.supabase_client import (TRANSLATIONS_MIGRATION, TRANSLATIONS_TABLE, SupabaseClient, translation_failure,
                                 write_title_translations)
from bot.tmdb import TRANSLATION_LOCALES, TmdbClient, has_translations, title_translations
from tests.test_regional_release_info import _ApiError, _db, _Spy, _stamp_window

LANGUAGE_NAMES = {"es": ("Español", "Spanish"), "pt": ("Português", "Portuguese"), "en": ("English", "English"),
                  "fr": ("Français", "French"), "ca": ("Català", "Catalan")}


def _item(language, country, **data):
    """One item of TMDb's translations list: the item's own `name` is the LANGUAGE's."""
    name, english_name = LANGUAGE_NAMES[language]
    return {"iso_3166_1": country, "iso_639_1": language, "name": name, "english_name": english_name, "data": data}


def _movie(*items, original_language="en", original_title="Dune", appended=True):
    detail = {"id": 438631, "title": "Dune", "original_language": original_language, "original_title": original_title,
              "overview": "An English overview.", "runtime": 155}
    if appended:
        detail["translations"] = {"translations": list(items)}
    return detail


def _show(*items, original_language="en", original_name="Game of Thrones", appended=True):
    detail = {"id": 1399, "name": "Game of Thrones", "original_language": original_language,
              "original_name": original_name, "overview": "An English overview."}
    if appended:
        detail["translations"] = {"translations": list(items)}
    return detail


def _es_mx(**data):
    return _item("es", "MX", **data)


def _es_es(**data):
    return _item("es", "ES", **data)


# ── the parser ────────────────────────────────────────────────────────────

class ParserTest(unittest.TestCase):

    def test_the_locales_are_latin_american_and_spains_spanish(self):
        self.assertEqual(TRANSLATION_LOCALES, ("es-MX", "es-ES"))

    def test_t1_a_movies_two_spanish_items_give_both_locales(self):
        detail = _movie(_es_mx(title="Dune: Parte uno", overview="Paul Atreides viaja a Arrakis.", tagline="Más allá",
                               homepage="https://dune.invalid/mx", runtime=155),
                        _es_es(title="Dune", overview="Paul Atreides llega a Arrakis.", tagline="", homepage="",
                               runtime=0))
        self.assertEqual(title_translations(detail, "movie"),
                         {"es-MX": {"title": "Dune: Parte uno", "overview": "Paul Atreides viaja a Arrakis."},
                          "es-ES": {"title": "Dune", "overview": "Paul Atreides llega a Arrakis."}})
        # Taglines, homepages and runtimes are not kept: each locale holds exactly the two fields.
        for fields in title_translations(detail, "movie").values():
            self.assertEqual(set(fields), {"title", "overview"})

    def test_t2_a_shows_title_comes_from_data_name_never_from_the_items_name(self):
        detail = _show(_es_mx(name="Juego de tronos", overview="Nueve familias nobles luchan."),
                       _es_es(name="", overview="Siete reinos."))
        found = title_translations(detail, "tv")
        # The control: both items' own `name` is «Español»; the title is data.name.
        self.assertEqual([i["name"] for i in detail["translations"]["translations"]], ["Español", "Español"])
        self.assertEqual(found.get("es-MX"), {"title": "Juego de tronos", "overview": "Nueve familias nobles luchan."})
        self.assertEqual(found.get("es-ES"), {"title": None, "overview": "Siete reinos."})
        self.assertNotIn("Español", [fields["title"] for fields in found.values()])
        # A movie reads data.title, not data.name; a show reads data.name, not data.title.
        self.assertEqual(title_translations(_movie(_es_mx(name="Otra", title="Dune", overview="x")), "movie"),
                         {"es-MX": {"title": "Dune", "overview": "x"}})
        self.assertEqual(title_translations(_show(_es_mx(title="Otra", name="Juego de tronos", overview="x")), "tv"),
                         {"es-MX": {"title": "Juego de tronos", "overview": "x"}})

    def test_t3_an_empty_or_blank_title_is_none_and_a_locale_with_neither_is_absent(self):
        for blank in ("", "   ", "\n\t ", " "):
            with self.subTest(blank=blank):
                detail = _movie(_es_mx(title=blank, overview="Sinopsis en español."),
                                _es_es(title=blank, overview=blank))
                self.assertEqual(title_translations(detail, "movie"),
                                 {"es-MX": {"title": None, "overview": "Sinopsis en español."}})
        # Positive control: the same items with text keep it.
        detail = _movie(_es_mx(title="Título", overview="Sinopsis."), _es_es(title="Otro", overview="Otra."))
        self.assertEqual(set(title_translations(detail, "movie")), {"es-MX", "es-ES"})
        # An overview that is blank is None too, and the title stays.
        self.assertEqual(title_translations(_movie(_es_es(title="Dune", overview="  ")), "movie"),
                         {"es-ES": {"title": "Dune", "overview": None}})

    def test_t4_other_spanish_countries_and_other_languages_are_ignored(self):
        others = (_item("es", "AR", title="Dune AR", overview="Argentina."),
                  _item("pt", "BR", title="Duna", overview="Brasil."),
                  _item("en", "US", title="Dune", overview="English."),
                  _item("ca", "ES", title="Duna CA", overview="Català."),       # a language of Spain, not Spanish
                  _item("es", "US", title="Dune US", overview="Español de EE. UU."))
        self.assertEqual(title_translations(_movie(*others), "movie"), {})
        # Positive control: an es-MX listed AFTER them is the one es-MX takes.
        found = title_translations(_movie(*others, _es_mx(title="Dune MX", overview="México.")), "movie")
        self.assertEqual(found, {"es-MX": {"title": "Dune MX", "overview": "México."}})

    def test_t5_strings_are_stripped_and_a_repeated_locale_keeps_the_first(self):
        detail = _movie(_es_mx(title="  Primero \n", overview="\tuno  "), _es_mx(title="Segundo", overview="dos"))
        self.assertEqual(title_translations(detail, "movie"), {"es-MX": {"title": "Primero", "overview": "uno"}})
        # The first item is the one, even when it is the emptier one.
        detail = _movie(_es_mx(title="", overview="uno"), _es_mx(title="Segundo", overview="dos"))
        self.assertEqual(title_translations(detail, "movie"), {"es-MX": {"title": None, "overview": "uno"}})
        # A wanted locale named twice is one locale; a locale that is not xx-YY is never produced.
        both = _movie(_es_mx(title="M", overview="m"), _es_es(title="E", overview="e"))
        self.assertEqual(title_translations(both, "movie", locales=("es-MX", "es-MX")),
                         {"es-MX": {"title": "M", "overview": "m"}})
        self.assertEqual(title_translations(both, "movie", locales=("es_MX", "ES-es", "es-mx", "spa-MX", "es", None)),
                         {})
        # Positive control: the default locales are TRANSLATION_LOCALES, in their order.
        self.assertEqual(list(title_translations(both, "movie")), list(TRANSLATION_LOCALES))

    def test_t6_malformed_input_never_raises(self):
        for detail in (None, {}, "detail", [], 3, {"translations": []}, {"translations": None},
                       {"translations": {"translations": None}}, {"translations": {"translations": "x"}},
                       {"translations": {"translations": {"es": "x"}}}):
            with self.subTest(detail=detail):
                self.assertEqual(title_translations(detail, "movie"), {})
        # Items that are not objects, an item without data, data that is not an object, a field that is
        # not a string: that item, or that field, is absent — and a good item beside them is still read.
        detail = _movie(None, "es-MX", 3, ["es", "MX"],
                        {"iso_3166_1": "MX", "iso_639_1": "es", "name": "Español"},
                        {"iso_3166_1": "MX", "iso_639_1": "es", "data": "Dune"},
                        _es_es(title=3, overview="Sinopsis."))
        self.assertEqual(title_translations(detail, "movie"), {"es-ES": {"title": None, "overview": "Sinopsis."}})
        self.assertEqual(title_translations(_movie(_es_mx(title="Dune", overview=["x"])), "movie"),
                         {"es-MX": {"title": "Dune", "overview": None}})
        self.assertEqual(title_translations(_movie(_es_mx(title=None, overview=None)), "movie"), {})
        # The first matching item is the one, malformed or not: its data being no object leaves es-MX empty.
        self.assertEqual(title_translations(_movie({"iso_3166_1": "MX", "iso_639_1": "es", "data": None},
                                                   _es_mx(title="Dune", overview="x")), "movie"), {})


class OriginalTitleTest(unittest.TestCase):

    def test_o1_a_spanish_original_movies_empty_titles_take_the_original_title(self):
        detail = _movie(_es_mx(title="", overview="En 1944, Ofelia llega al molino."),
                        _es_es(title="", overview="España, 1944."),
                        original_language="es", original_title="El laberinto del fauno")
        self.assertEqual(title_translations(detail, "movie"),
                         {"es-MX": {"title": "El laberinto del fauno", "overview": "En 1944, Ofelia llega al molino."},
                          "es-ES": {"title": "El laberinto del fauno", "overview": "España, 1944."}})

    def test_o2_a_locales_own_title_wins_over_the_original(self):
        detail = _movie(_es_mx(title="El laberinto del fauno (México)", overview="Uno."),
                        _es_es(title="", overview="Dos."),
                        original_language="es", original_title="  El laberinto del fauno ")
        self.assertEqual(title_translations(detail, "movie"),
                         {"es-MX": {"title": "El laberinto del fauno (México)", "overview": "Uno."},
                          "es-ES": {"title": "El laberinto del fauno", "overview": "Dos."}})

    def test_o3_control_a_french_original_keeps_no_title(self):
        detail = _movie(_es_mx(title="", overview="Amélie cambia la vida de los demás."),
                        original_language="fr", original_title="Le Fabuleux Destin d'Amélie Poulain")
        self.assertEqual(title_translations(detail, "movie"),
                         {"es-MX": {"title": None, "overview": "Amélie cambia la vida de los demás."}})
        # Positive control: the same detail, Spanish in its original language, takes its original title.
        detail["original_language"] = "es"
        self.assertEqual(title_translations(detail, "movie").get("es-MX", {}).get("title"),
                         "Le Fabuleux Destin d'Amélie Poulain")

    def test_o4_a_spanish_original_with_no_spanish_item_takes_its_original_title(self):
        detail = _movie(_item("en", "US", title="The Platform", overview="A vertical prison."),
                        original_language="es", original_title="El hoyo")
        self.assertEqual(title_translations(detail, "movie"),
                         {"es-MX": {"title": "El hoyo", "overview": None},
                          "es-ES": {"title": "El hoyo", "overview": None}})
        # The same detail WITHOUT the appended key gives nothing, whatever its language.
        del detail["translations"]
        self.assertEqual(title_translations(detail, "movie"), {})

    def test_o5_a_show_uses_original_name_and_a_blank_original_gives_nothing(self):
        detail = _show(_es_mx(name="", overview="Ocho ladrones toman la Fábrica."),
                       original_language="es", original_name="La casa de papel")
        detail["original_title"] = "Money Heist"                            # a show never reads original_title
        self.assertEqual(title_translations(detail, "tv"),
                         {"es-MX": {"title": "La casa de papel", "overview": "Ocho ladrones toman la Fábrica."},
                          "es-ES": {"title": "La casa de papel", "overview": None}})
        for blank in ("", "  ", None, 7):
            with self.subTest(original_name=blank):
                self.assertEqual(title_translations(_show(original_language="es", original_name=blank), "tv"), {})
        # A movie never reads original_name.
        movie = _movie(original_language="es", original_title="")
        movie["original_name"] = "La casa de papel"
        self.assertEqual(title_translations(movie, "movie"), {})


class HasTranslationsTest(unittest.TestCase):

    def test_h1_the_appended_key_is_a_dict_holding_a_list(self):
        self.assertTrue(has_translations({"translations": {"translations": []}}))
        self.assertTrue(has_translations(_show(_es_mx(name="x"))))
        for detail in (None, {}, [], "x", {"translations": []}, {"translations": None}, {"translations": {}},
                       {"translations": {"translations": None}}, {"translations": {"translations": {}}},
                       {"translations": {"translations": "x"}}, _movie(appended=False)):
            with self.subTest(detail=detail):
                self.assertFalse(has_translations(detail))


# ── the fetcher ───────────────────────────────────────────────────────────

class FetcherTest(unittest.TestCase):

    def test_one_detail_request_with_translations_appended_quiet_on_a_404(self):
        tmdb = TmdbClient(api_key="fake-tmdb-key")
        detail = _movie(_es_mx(title="Dune", overview="x"))
        with mock.patch.object(tmdb, "_get", return_value=detail) as get:
            self.assertIs(tmdb.get_translations_payload(tmdb_id=438631, media_type="movie"), detail)
            tmdb.get_translations_payload(tmdb_id=1399, media_type="tv")
        self.assertEqual([c.args for c in get.call_args_list], [("/movie/438631",), ("/tv/1399",)])
        self.assertEqual([c.kwargs for c in get.call_args_list],
                         [{"params": {"append_to_response": "translations"}, "quiet_statuses": frozenset({404})}] * 2)


# ── the writers ───────────────────────────────────────────────────────────

class UpsertTranslationsTest(unittest.TestCase):

    def test_w1_the_rows_their_keys_both_fields_updated_at_the_dedupe_and_on_conflict(self):
        db, spy = _db(), _Spy()
        before = datetime.now(timezone.utc)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_translations("uuid-1", {"es-MX": {"title": "Dune", "overview": "Sinopsis."},
                                                  "es-ES": {"title": None, "overview": "Otra."}})
        after = datetime.now(timezone.utc)

        self.assertEqual(len(db.client.calls), 1, db.client.calls)          # one request
        (table, verb, rows, kwargs), = db.client.calls
        self.assertEqual((table, verb), (TRANSLATIONS_TABLE, "upsert"))
        self.assertEqual(table, "media_translations")
        self.assertEqual(kwargs, {"on_conflict": "media_id,locale"})
        self.assertEqual(sorted((r["media_id"], r["locale"], r["title"], r["overview"]) for r in rows),
                         [("uuid-1", "es-ES", None, "Otra."), ("uuid-1", "es-MX", "Dune", "Sinopsis.")])
        self.assertEqual({frozenset(r) for r in rows},
                         {frozenset({"media_id", "locale", "title", "overview", "updated_at"})})
        _stamp_window(self, rows, before, after)
        self.assertEqual(spy.keys, [("media_id", "locale")])
        self.assertEqual(n, 2)
        # An absent field is sent as None (TMDb no longer has it), not left out.
        db = _db()
        db.upsert_translations("uuid-1", {"es-MX": {"overview": "Sinopsis."}})
        self.assertEqual(db.client.calls[0][2][0]["title"], None)
        self.assertIn("title", db.client.calls[0][2][0])
        # The upsert sends what the dedupe kept, and counts it.
        db, spy = _db(), _Spy(keep=1)
        with mock.patch.object(supabase_client, "_dedupe_by_conflict_key", spy):
            n = db.upsert_translations("uuid-1", {"es-MX": {"title": "A", "overview": None},
                                                  "es-ES": {"title": "B", "overview": None}})
        self.assertEqual((len(db.client.calls[0][2]), n), (1, 1))

    def test_w2_an_empty_dict_writes_nothing_and_makes_no_request(self):
        for empty in ({}, None):
            with self.subTest(by_locale=empty):
                db = _db()
                self.assertEqual(db.upsert_translations("uuid-1", empty), 0)
                self.assertEqual(db.client.tables, [])
        # Positive control: one locale is one request, to its table.
        db = _db()
        self.assertEqual(db.upsert_translations("uuid-1", {"es-MX": {"title": "Dune", "overview": None}}), 1)
        self.assertEqual(db.client.tables, ["media_translations"])

    def test_a_failed_upsert_raises(self):
        with self.assertRaises(_ApiError):
            _db(_ApiError("23514")).upsert_translations("uuid-1", {"es-MX": {"title": "Dune", "overview": None}})
        # Control: the same write on a healthy client returns its row.
        self.assertEqual(_db().upsert_translations("uuid-1", {"es-MX": {"title": "Dune", "overview": None}}), 1)


class WriteTitleTranslationsTest(unittest.TestCase):

    def test_w3_it_writes_what_it_parses_and_counts_it_in_total_and_per_locale(self):
        db, counts = _db(), {"translation_rows": 2, "es-MX": 1, "es-ES": 1, "other": 9}
        detail = _movie(_es_mx(title="", overview="Uno."), _es_es(title="", overview="Dos."),
                        original_language="es", original_title="El hoyo")
        self.assertEqual(write_title_translations(db, "uuid-1", "movie", detail, counts=counts), 2)
        self.assertEqual(counts, {"translation_rows": 4, "es-MX": 2, "es-ES": 2, "other": 9})
        (table, verb, rows, _), = db.client.calls
        self.assertEqual((table, verb), ("media_translations", "upsert"))
        self.assertEqual(sorted((r["locale"], r["title"], r["overview"]) for r in rows),
                         [("es-ES", "El hoyo", "Dos."), ("es-MX", "El hoyo", "Uno.")])
        # One locale only: one row, counted under that locale alone.
        db, counts = _db(), {}
        self.assertEqual(write_title_translations(db, "uuid-2", "tv", _show(_es_es(name="Juego de tronos")),
                                                  counts=counts), 1)
        self.assertEqual(counts.get("translation_rows"), 1)
        self.assertEqual((counts.get("es-ES"), counts.get("es-MX", 0)), (1, 0))
        # Without counts it still writes and answers its rows.
        self.assertEqual(write_title_translations(_db(), "uuid-3", "movie", _movie(_es_mx(title="Dune"))), 1)

    def test_w3_nothing_to_write_makes_no_request(self):
        for detail in (_movie(appended=False), _movie(), _movie(_item("en", "US", title="Dune", overview="x")),
                       None, _movie(_es_mx(title=" ", overview=""))):
            with self.subTest(detail=detail):
                db, counts = _db(), {}
                self.assertEqual(write_title_translations(db, "uuid-1", "movie", detail, counts=counts), 0)
                self.assertEqual(db.client.tables, [])
                self.assertEqual(counts.get("translation_rows", 0), 0)
        # Positive control: one Spanish item is a request.
        db = _db()
        write_title_translations(db, "uuid-1", "movie", _movie(_es_mx(title="Dune")))
        self.assertEqual(db.client.tables, ["media_translations"])

    def test_w3_a_failed_upsert_raises_and_counts_nothing(self):
        counts = {"translation_rows": 3}
        with self.assertRaises(_ApiError):
            write_title_translations(_db(_ApiError("503")), "uuid-1", "movie", _movie(_es_mx(title="Dune")),
                                     counts=counts)
        self.assertEqual(counts, {"translation_rows": 3})
        # Control: the same write on a healthy client counts its row.
        write_title_translations(_db(), "uuid-1", "movie", _movie(_es_mx(title="Dune")), counts=counts)
        self.assertEqual(counts["translation_rows"], 4)

    def test_w4_the_writers_never_delete(self):
        for writer in (SupabaseClient.upsert_translations, write_title_translations):
            with self.subTest(writer=writer.__name__):
                self.assertNotIn(".delete(", inspect.getsource(writer))
        # Positive control: the scan sees the delete where there is one.
        self.assertIn(".delete(", inspect.getsource(SupabaseClient.sync_streaming_providers))
        # And in use: a write is an upsert, only.
        db = _db()
        write_title_translations(db, "uuid-1", "movie", _movie(_es_mx(title="Dune"), _es_es(title="Dune")))
        self.assertEqual([verb for _, verb, _, _ in db.client.calls], ["upsert"])


# ── a missing table, and the line a failure prints ────────────────────────

class FailureLineTest(unittest.TestCase):

    def test_the_failure_line_names_the_migration_for_a_missing_table(self):
        self.assertEqual(TRANSLATIONS_MIGRATION, "media_traducciones_20261209_2_migracion.sql")
        self.assertEqual(TRANSLATIONS_TABLE, "media_translations")
        for exc in (_ApiError("PGRST205", "Could not find the table 'public.media_translations' in the schema cache"),
                    _ApiError("42P01", 'relation "public.media_translations" does not exist')):
            with self.subTest(code=exc.code):
                line = translation_failure(exc)
                self.assertIn(TRANSLATIONS_MIGRATION, line)
                self.assertIn("public.media_translations", line)
                self.assertNotIn("media_por_pais", line)                 # not the regional migration
        # Control: any other failure says its kind, message and code, and names no migration.
        other = translation_failure(_ApiError("23514", "new row violates check constraint"))
        self.assertNotIn(TRANSLATIONS_MIGRATION, other)
        self.assertIn("_ApiError", other)
        self.assertIn("23514", other)
        self.assertIn("violates check constraint", other)


class SchemaDocTest(unittest.TestCase):

    def test_the_module_docstring_documents_the_table(self):
        doc = supabase_client.__doc__
        for text in ("public.media_translations", "PRIMARY KEY (media_id, locale)", TRANSLATIONS_MIGRATION,
                     "locale ~ '^[a-z]{2}-[A-Z]{2}$'", "title IS NOT NULL OR overview IS NOT NULL"):
            with self.subTest(text=text):
                self.assertIn(text, doc)
        # Positive control: the block it sits in is the one that documents the regional tables.
        self.assertIn("public.media_certifications", doc)


if __name__ == "__main__":
    unittest.main()
