"""
Unit tests for the catalogue's door (RUN B5.13 - 0a; B5.13.1 - 0a): ONE pure
door in bot/filters.py that a new title must pass to enter the catalogue,
pinned by a table of cases written by Claude on 15/12:

    tests/catalogue_door_cases_20261215.json   (39 rows; copied byte for byte)

It replaces tests/catalogue_door_cases_20261214.json (34 rows), which stays in
tests/ untouched and is read by nothing: rows K4, K5 and A5 now name a store the
app carries, rows P1 to P5 are new, and the rule block gains
`providers_counted`, the name of the one set the door counts a provider by.

The door answers in two steps, so a caller pays for the providers only when the
answer needs them:
  door_verdict(item, today)            -> "reject" | "admit" | "ask", from the item alone;
  door_admits_on_providers(providers)  -> the answer of an "ask", with the providers in hand:
                                          a name counts only when the app carries it, that
                                          is, when it is, whole, in supabase_client's
                                          ALLOWED_PROVIDERS, the set the writers keep;
  passes_catalogue_door(item, providers, today) -> both steps, reading the
                                          providers only for an "ask".

How a row is read (the table's own header): `release_in_days` counts from the
test's own `today` (a movie's date under `release_date`, a show's under
`first_air_date`); `providers` is sparse, in the shape
TmdbClient.get_watch_providers returns, and reaches the door as the row writes
it, completed with the eight countries (row P5 writes one outside them);
`from_the_item_alone` is the first step's answer and `expect` the door's. A
show's title goes under `name`, as TMDb sends it.

NO TEST READS THE CLOCK: `today` is a fixed date in every call, and every test
runs with bot.filters' `date` swapped for one whose today() raises; the two
tests that need a today() (the old bar in D4, the default in D6) swap in a fixed
one. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import ast
import hashlib
import inspect
import json
import pathlib
import unittest
from datetime import date, timedelta
from unittest import mock

from bot import filters, supabase_client
from bot.filters import (DOOR_ADMIT, DOOR_ASK, DOOR_REJECT, door_admits_on_providers, door_verdict,
                         passes_catalogue_door, passes_sync_quality_filter)
from bot.tmdb import CURATED_REGIONS

TABLE = pathlib.Path(__file__).resolve().parent / "catalogue_door_cases_20261215.json"
TABLE_SHA256 = "53116f63b37c60ff51807bc26decd9f9d9a498fd2f8c550fb60547c997a2fbf4"
TODAY = date(2026, 12, 14)

DOC = json.loads(TABLE.read_text(encoding="utf-8"))
RULE, CASES = DOC["rule"], DOC["cases"]
BY_ID = {case["id"]: case for case in CASES}


def _item(case: dict, today: date = TODAY) -> dict:
    """The row's item as TMDb sends it: the date from `release_in_days`, a show's title under `name`."""
    src = case["item"]
    is_show = src["media_type"] == "tv"
    item = {k: v for k, v in src.items() if k not in ("media_type", "title", "release_in_days")}
    item["name" if is_show else "title"] = src["title"]
    days = src["release_in_days"]
    if days is not None:
        item["first_air_date" if is_show else "release_date"] = (today + timedelta(days=days)).isoformat()
    return item


def _providers(case: dict) -> dict:
    """The row's providers as the row writes them, completed to the FULL shape get_watch_providers
    returns: every kind of every one of the eight countries, and a country the row writes outside the
    eight (P5) kept with what the row puts under it."""
    sparse = case["providers"]
    regions = list(RULE["regions"]) + [region for region in sparse if region not in RULE["regions"]]
    full = {}
    for region in regions:
        written = sparse.get(region) or {}
        full[region] = {kind: list(written.get(kind, [])) for kind in RULE["kinds"]}
        full[region].update({kind: list(names) for kind, names in written.items()})
    return full


class _NoClock(date):
    """bot.filters' `date` in every test: reading the clock is a failure."""

    @classmethod
    def today(cls):
        raise AssertionError("a test read the clock")


def _fixed_clock(day: date):
    class _Fixed(date):
        @classmethod
        def today(cls):
            return cls(day.year, day.month, day.day)
    return _Fixed


class _Untouchable:
    """Providers that must never be read: any access raises."""

    def __getattribute__(self, name):
        raise AssertionError(f"the providers were read ({name})")

    def __getitem__(self, key):
        raise AssertionError("the providers were read ([])")

    def __iter__(self):
        raise AssertionError("the providers were read (iter)")

    def __contains__(self, key):
        raise AssertionError("the providers were read (in)")

    def __len__(self):
        raise AssertionError("the providers were read (len)")

    def __bool__(self):
        raise AssertionError("the providers were read (bool)")


class _Recording(dict):
    """Providers that say whether they were read."""

    def __init__(self, data):
        super().__init__(data)
        self.reads = 0

    def get(self, *args, **kwargs):
        self.reads += 1
        return super().get(*args, **kwargs)

    def __getitem__(self, key):
        self.reads += 1
        return super().__getitem__(key)

    def items(self):
        self.reads += 1
        return super().items()

    def values(self):
        self.reads += 1
        return super().values()

    def keys(self):
        self.reads += 1
        return super().keys()

    def __iter__(self):
        self.reads += 1
        return super().__iter__()


class _DoorTestCase(unittest.TestCase):

    def setUp(self):
        patcher = mock.patch.object(filters, "date", _NoClock)
        patcher.start()
        self.addCleanup(patcher.stop)


class TableTest(_DoorTestCase):

    def test_d7_the_table_is_the_one_claude_wrote(self):
        raw = TABLE.read_bytes()
        self.assertEqual(hashlib.sha256(raw.replace(b"\r", b"")).hexdigest(), TABLE_SHA256)
        # Positive control: the rows the brief counts.
        self.assertEqual(len(CASES), 39)
        self.assertEqual(sum(case["from_the_item_alone"] == DOOR_ASK for case in CASES), 25)
        self.assertEqual(len(BY_ID), 39)                                   # the ids are unique

    def test_d0_the_set_the_door_counts_by_is_the_writers_one_object(self):
        name = RULE["providers_counted"]
        self.assertEqual(name, "ALLOWED_PROVIDERS")
        # The door's second step reads that name...
        tree = ast.parse(inspect.getsource(door_admits_on_providers))
        self.assertIn(name, {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)})
        # ...and the object behind it is supabase_client's own, not an equal copy.
        self.assertIs(door_admits_on_providers.__globals__.get(name), supabase_client.ALLOWED_PROVIDERS)
        # Positive control: the writers' set is there, and it is not empty.
        self.assertIsInstance(supabase_client.ALLOWED_PROVIDERS, frozenset)
        self.assertGreater(len(supabase_client.ALLOWED_PROVIDERS), 0)

    def test_d0_the_tables_rule_is_the_codes(self):
        self.assertEqual(RULE["known_votes"], filters.DOOR_MIN_VOTE_COUNT)
        self.assertEqual(RULE["awaited_popularity"], filters.DOOR_AWAITED_MIN_POPULARITY)
        self.assertEqual(RULE["recent_days"], filters.DOOR_RECENT_DAYS)
        self.assertEqual(RULE["recent_popularity"], filters.DOOR_RECENT_MIN_POPULARITY)
        self.assertEqual(tuple(RULE["regions"]), CURATED_REGIONS)
        self.assertEqual(tuple(RULE["kinds"]), filters.DOOR_PROVIDER_KINDS)
        self.assertEqual(tuple(RULE["spam_endings"]), filters.DOOR_SPAM_ENDINGS)
        self.assertEqual(RULE["spam_min_digits"], filters.DOOR_SPAM_MIN_DIGITS)
        # The four numbers, as decided.
        self.assertEqual((filters.DOOR_MIN_VOTE_COUNT, filters.DOOR_AWAITED_MIN_POPULARITY,
                          filters.DOOR_RECENT_DAYS, filters.DOOR_RECENT_MIN_POPULARITY), (50, 2.0, 120, 5.0))


class DoorTest(_DoorTestCase):

    def test_d1_every_row_gives_its_expect(self):
        for case in CASES:
            with self.subTest(case["id"]):
                want = case["expect"] == DOOR_ADMIT
                self.assertEqual(passes_catalogue_door(_item(case), _providers(case), today=TODAY), want, case["why"])
                # The sparse form reads the same: a region or a kind not written is an empty list.
                self.assertEqual(passes_catalogue_door(_item(case), case["providers"], today=TODAY), want, case["why"])
        # Positive control: both answers occur.
        self.assertEqual({case["expect"] for case in CASES}, {DOOR_ADMIT, DOOR_REJECT})

    def test_d1_p5_reaches_the_door_with_its_own_country(self):
        p5 = BY_ID["P5"]
        providers = _providers(p5)
        # The row's country outside the eight reaches the door as the row writes it...
        self.assertEqual(providers["GB"]["flatrate"], ["Netflix"])
        self.assertNotIn("GB", CURATED_REGIONS)
        self.assertFalse(passes_catalogue_door(_item(p5), providers, today=TODAY))
        # ...and the country is what refuses it: the same providers under one of the eight admit it.
        self.assertTrue(passes_catalogue_door(_item(p5), {"CL": providers["GB"]}, today=TODAY))

    def test_d2_every_row_gives_its_first_step_answer_from_the_item_alone(self):
        for case in CASES:
            with self.subTest(case["id"]):
                self.assertEqual(door_verdict(_item(case), today=TODAY), case["from_the_item_alone"], case["why"])
        # The first step takes no providers at all.
        self.assertEqual(list(inspect.signature(door_verdict).parameters), ["item", "today"])
        self.assertEqual({case["from_the_item_alone"] for case in CASES}, {DOOR_ADMIT, DOOR_REJECT, DOOR_ASK})

    def test_d3_a_row_that_does_not_ask_never_touches_the_providers(self):
        asked = untouched = 0
        for case in CASES:
            with self.subTest(case["id"]):
                want = case["expect"] == DOOR_ADMIT
                if case["from_the_item_alone"] != DOOR_ASK:
                    self.assertEqual(passes_catalogue_door(_item(case), _Untouchable(), today=TODAY), want)
                    untouched += 1
                else:
                    # The control: a row that asks DOES read them.
                    with self.assertRaises(AssertionError):
                        passes_catalogue_door(_item(case), _Untouchable(), today=TODAY)
                    recording = _Recording(_providers(case))
                    self.assertEqual(passes_catalogue_door(_item(case), recording, today=TODAY), want)
                    self.assertGreater(recording.reads, 0)
                    asked += 1
        self.assertEqual((asked, untouched), (25, 14))

    def test_d3_the_second_step_reads_the_eight_countries_and_the_three_kinds_only(self):
        one = {"flatrate": ["Netflix"], "rent": [], "buy": []}
        for region in CURATED_REGIONS:
            with self.subTest(region=region):
                self.assertTrue(door_admits_on_providers({region: one}))
        for kind in ("flatrate", "rent", "buy"):
            with self.subTest(kind=kind):
                self.assertTrue(door_admits_on_providers({"MX": {kind: ["Amazon Video"]}}))
        # Negatives, each beside the positives above: another country, another kind, nothing.
        self.assertFalse(door_admits_on_providers({"FR": one, "DE": one}))
        self.assertFalse(door_admits_on_providers({"CL": {"ads": ["Netflix"], "free": ["Amazon Video"]}}))
        self.assertFalse(door_admits_on_providers({}))
        self.assertFalse(door_admits_on_providers({region: {"flatrate": [], "rent": [], "buy": []}
                                                   for region in CURATED_REGIONS}))

    def test_d8_every_name_the_app_carries_admits_and_a_name_it_does_not_never_does(self):
        asking = _item(BY_ID["K2"])                                         # 49 votes, old, quiet: it asks
        self.assertEqual(door_verdict(asking, today=TODAY), DOOR_ASK)
        self.assertFalse(passes_catalogue_door(asking, {}, today=TODAY))   # and nowhere to watch is a no
        carried = sorted(supabase_client.ALLOWED_PROVIDERS)
        self.assertGreater(len(carried), 0)
        for name in carried:
            with self.subTest(carried=name):
                self.assertTrue(passes_catalogue_door(asking, {"CL": {"flatrate": [name]}}, today=TODAY))
        # Three names the app does not carry, as rows P1, P2 and P4 write them.
        outside = [name for case_id in ("P1", "P2", "P4") for kinds in BY_ID[case_id]["providers"].values()
                   for names in kinds.values() for name in names]
        self.assertEqual(outside, ["Rakuten TV", "Globoplay", "Netflix Kids"])
        for name in outside:
            with self.subTest(outside=name):
                self.assertNotIn(name, supabase_client.ALLOWED_PROVIDERS)
                self.assertFalse(passes_catalogue_door(asking, {"CL": {"flatrate": [name]}}, today=TODAY))
                # Control: beside a name the app carries, the same list admits.
                self.assertTrue(passes_catalogue_door(asking, {"CL": {"flatrate": [name, "Netflix"]}},
                                                      today=TODAY))

    def test_d9_a_name_counts_whole_and_exact_in_every_country_and_kind(self):
        # B5.13.1 - 0a.1, from the read-only review: names the app does not carry, of four shapes (0a.2,
        # from the second review: a carried name with white space around it), each alone in every list of every
        # one of the eight countries. A name counts as the writers compare it (`p in ALLOWED_PROVIDERS`):
        # whole, letter case and white space included.
        asking = _item(BY_ID["K2"])
        carried = supabase_client.ALLOWED_PROVIDERS
        table_names = ["Rakuten TV", "Globoplay", "Netflix Kids"]                      # rows P1, P2, P4
        case_variants = ["netflix", "NETFLIX", "HIDIVE", "apple tv store"]
        part_names = ["Peacock", "Paramount Plus", "Max", "Apple TV", "Amazon", "Netflix Standard"]
        padded_names = ["Netflix ", " Netflix", " Amazon Video ", "Disney Plus\t"]
        outside = table_names + case_variants + part_names + padded_names
        # Controls on the names themselves: none is carried; each case variant is a carried name in
        # another letter case; each part name is inside a carried one; each padded name is a carried one
        # with white space around it.
        for name in outside:
            self.assertNotIn(name, carried)
        folded = {name.casefold() for name in carried}
        for name in case_variants:
            self.assertIn(name.casefold(), folded)
        for name in part_names:
            self.assertTrue(any(name in other for other in carried), name)
        for name in padded_names:
            self.assertIn(name.strip(), carried)
        for region in CURATED_REGIONS:
            for kind in filters.DOOR_PROVIDER_KINDS:
                for name in outside:
                    with self.subTest(region=region, kind=kind, outside=name):
                        self.assertFalse(passes_catalogue_door(asking, {region: {kind: [name]}}, today=TODAY))
                # Positive control in the same cell: a name the app carries admits.
                with self.subTest(region=region, kind=kind, carried="Netflix"):
                    self.assertTrue(passes_catalogue_door(asking, {region: {kind: ["Netflix"]}}, today=TODAY))

    def test_d9_a_carried_name_admits_wherever_it_sits_beside_names_that_are_not(self):
        # B5.13.1 - 0a.1: the carried name in another kind, or another country, than the names the app does
        # not carry. The door reads every list of every one of the eight, not the first one that has names.
        asking = _item(BY_ID["K2"])
        last = CURATED_REGIONS[-1]
        cases = {
            "another kind": {"BR": {"flatrate": ["Globoplay"], "rent": ["Amazon Video"]}},
            "the last kind": {"ES": {"flatrate": ["Rakuten TV"], "rent": ["Rakuten TV"], "buy": ["Apple TV Store"]}},
            "another country": {"US": {"flatrate": ["Claro video"]}, "CL": {"flatrate": ["Netflix"]}},
            "the last country": dict({region: {"flatrate": ["Globoplay"]} for region in CURATED_REGIONS[:-1]},
                                     **{last: {"buy": ["Amazon Video"]}}),
        }
        for name, providers in cases.items():
            with self.subTest(name):
                self.assertTrue(passes_catalogue_door(asking, providers, today=TODAY))
            # Control: the same providers without the carried name are a no.
            stripped = {region: {kind: [n for n in names if n not in supabase_client.ALLOWED_PROVIDERS]
                                 for kind, names in kinds.items()}
                        for region, kinds in providers.items()}
            with self.subTest(name, without_the_carried_name=True):
                self.assertTrue(any(names for kinds in stripped.values() for names in kinds.values()))
                self.assertFalse(passes_catalogue_door(asking, stripped, today=TODAY))

    def test_d4_the_old_bars_fault_a_future_date_was_recent(self):
        a4 = BY_ID["A4"]
        item = _item(a4)
        self.assertGreater(date.fromisoformat(item["release_date"]), TODAY)
        with mock.patch.object(filters, "date", _fixed_clock(TODAY)):
            self.assertTrue(passes_sync_quality_filter(item))              # the OLD bar admits it
            # Control: the same item dated 4000 days back, the old bar refuses it: the future date did it.
            past = dict(item, release_date=(TODAY - timedelta(days=4000)).isoformat())
            self.assertFalse(passes_sync_quality_filter(past))
        self.assertFalse(passes_catalogue_door(item, _providers(a4), today=TODAY))   # the door does not
        self.assertEqual(door_verdict(item, today=TODAY), DOOR_ASK)

    def test_d5_the_120_day_ends(self):
        r2, r3 = _item(BY_ID["R2"]), _item(BY_ID["R3"])
        # One day is all that separates them.
        self.assertEqual(date.fromisoformat(r2["release_date"]) - date.fromisoformat(r3["release_date"]),
                         timedelta(days=1))
        self.assertEqual({k: v for k, v in r2.items() if k not in ("title", "release_date")},
                         {k: v for k, v in r3.items() if k not in ("title", "release_date")})
        self.assertEqual(date.fromisoformat(r2["release_date"]), TODAY - timedelta(days=120))
        self.assertTrue(passes_catalogue_door(r2, _providers(BY_ID["R2"]), today=TODAY))
        self.assertFalse(passes_catalogue_door(r3, _providers(BY_ID["R3"]), today=TODAY))
        self.assertEqual((door_verdict(r2, today=TODAY), door_verdict(r3, today=TODAY)), (DOOR_ADMIT, DOOR_ASK))
        # The other end: released today (R1) is inside.
        self.assertEqual(door_verdict(_item(BY_ID["R1"]), today=TODAY), DOOR_ADMIT)

    def test_d6_the_default_today_exists_and_is_read_at_call_time(self):
        d2 = _item(BY_ID["D2"])                                             # no date: needs no today
        self.assertNotIn("release_date", d2)
        with mock.patch.object(filters, "date", _fixed_clock(TODAY)):
            self.assertEqual(door_verdict(d2), DOOR_ADMIT)
            self.assertTrue(passes_catalogue_door(d2, _Untouchable()))
        # The default is today() at call time, not a date frozen at import: an item out tomorrow with
        # popularity two is awaited today, and on its own release day it has to ask.
        tomorrow = _item(BY_ID["A1"])
        with mock.patch.object(filters, "date", _fixed_clock(TODAY)):
            self.assertEqual(door_verdict(tomorrow), DOOR_ADMIT)
        with mock.patch.object(filters, "date", _fixed_clock(TODAY + timedelta(days=1))):
            self.assertEqual(door_verdict(tomorrow), DOOR_ASK)
        self.assertIsNone(inspect.signature(door_verdict).parameters["today"].default)

    def test_d6_every_call_in_this_module_passes_a_fixed_today(self):
        # Read this file's own source: every call of the door that is not the default test passes today=.
        tree = ast.parse(pathlib.Path(__file__).read_text(encoding="utf-8"))
        default_test = next(node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)
                            and node.name == "test_d6_the_default_today_exists_and_is_read_at_call_time")
        inside_default = {id(n) for n in ast.walk(default_test)}
        calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
                 and isinstance(node.func, ast.Name) and node.func.id in ("door_verdict", "passes_catalogue_door")]
        self.assertGreater(len(calls), 10)
        without = [node.lineno for node in calls if id(node) not in inside_default
                   and not any(kw.arg == "today" for kw in node.keywords)]
        self.assertEqual(without, [])


class SpamAndGatesTest(_DoorTestCase):

    def test_the_rejects_hold_whatever_else_is_true(self):
        for case_id in ("X1", "X2", "X3", "X4", "S1", "S2", "S3"):
            with self.subTest(case_id):
                case = BY_ID[case_id]
                self.assertEqual(door_verdict(_item(case), today=TODAY), DOOR_REJECT)
                self.assertGreaterEqual(case["item"]["vote_count"], 50)     # it would be admitted on its votes
                self.assertTrue(case["providers"])                          # and on its providers

    def test_the_spam_shape_reads_the_title_and_a_shows_name(self):
        s1 = BY_ID["S1"]
        title = s1["item"]["title"]
        movie = _item(s1)
        show = dict(movie)
        show["name"] = show.pop("title")
        self.assertEqual(door_verdict(movie, today=TODAY), DOOR_REJECT)
        self.assertEqual(door_verdict(show, today=TODAY), DOOR_REJECT)
        # Control: the same item with a clean title is admitted on its votes.
        self.assertEqual(door_verdict(dict(movie, title="Free films tonight"), today=TODAY), DOOR_ADMIT)
        # S1's digits are six ASCII ones followed by a character outside ASCII: the shape counts ASCII digits.
        self.assertTrue(any(ord(ch) > 127 for ch in title))
        lone = chr(0x1D7F5) * 6 + ".com"                                    # six non-ASCII digits only
        self.assertEqual(door_verdict(dict(movie, title=lone), today=TODAY), DOOR_ADMIT)


# sha256 of inspect.getsource(passes_sync_quality_filter), carriage returns removed: the def
# block exactly as 55d5d47 (before B5.13) has it, 36 lines from its def line to its return.
OLD_BAR_SHA256 = "6b6c1ce5aa94f4df2894de093a7098e31102bec5212e013c6107204dd8578ad6"


class OldBarTest(_DoorTestCase):

    def test_the_old_bar_and_its_constants_stay_untouched(self):
        self.assertEqual((filters.SYNC_MIN_VOTE_COUNT, filters.SYNC_MIN_POPULARITY, filters.SYNC_RECENCY_DAYS),
                         (3, 2.0, 730))
        self.assertTrue(callable(passes_sync_quality_filter))

    def test_the_old_bars_text_is_the_one_55d5d47_had(self):
        # The values above do not pin the body: a clause dropped or a >= turned into > would keep
        # them, and D4's one item. The text does.
        source = inspect.getsource(passes_sync_quality_filter).replace("\r", "")
        # Positive control: the text hashed is the old bar's whole def block, not another one.
        self.assertTrue(source.startswith("def passes_sync_quality_filter(item: dict) -> bool:\n"), source[:80])
        self.assertIn("SYNC_RECENCY_DAYS", source)
        self.assertEqual(len(source.splitlines()), 36)
        self.assertEqual(hashlib.sha256(source.encode("utf-8")).hexdigest(), OLD_BAR_SHA256)


if __name__ == "__main__":
    unittest.main()
