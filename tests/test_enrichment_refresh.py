"""
The enrichment refreshes the app's views when its work is done (RUN B5.13 - 0c):
the SAME bot.main.refresh_materialized_caches the nightly bot runs, called once
by enrich_new_titles.main after its last write (and after its SUMMARY, so the
log ends with the refresh's lines), also when its queue was empty. The 09:00
enrichment is what gives a title its cover; without this, no view sees that
cover before pg_cron's next tick.

R3 the call: once, after the last write, also with an empty queue.
R4 a failure of the refresh (no connection, every step failing, no
   DATABASE_URL) leaves the enrichment's exit as it was: main() returns.
R5 the workflow: both enrichment steps carry the env line the nightly's bot
   step has for the key the refresh reads, spelled as that line spells it. The
   key is read from the refresh's own source, and the workflows by key names.

Fakes only: tests/test_regional_sites.py's database and TMDb client, and
tests/test_refresh_materialized_caches.py's psycopg stand-in (a DSN that can
never resolve, fake-... values). No network, no database. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import inspect
import io
import os
import pathlib
import re
import sys
import unittest
from unittest import mock

from bot import enrich_new_titles
from bot import main as bot_main
from tests.test_refresh_materialized_caches import FAKE_DSN, OperationalError, _FakePsycopg
from tests.test_regional_sites import FAKE_ENV, MOVIE_ROW, SHOW_ROW, _enrich_db, _Tmdb
from tests.test_workflow_enrichment_limit import _steps

WORKFLOWS = pathlib.Path(__file__).resolve().parent.parent / ".github" / "workflows"
EM_DASH = chr(0x2014)
LABELS = ("Explore + Popular", "Home rails", "Platforms", "Title order")
PAYLOADS = {"/movie/101": {"runtime": 155}, "/tv/1399": {}}


def _run(db, tmdb, refresh=None, env=None, psycopg=None):
    """enrich_new_titles.main() on fakes. *refresh* replaces the refresh when given; otherwise the REAL one
    runs, with *psycopg* as its driver. Returns (what main raised or None, everything printed)."""
    out = io.StringIO()
    raised = None
    patches = [mock.patch.dict(os.environ, {**FAKE_ENV, **(env or {})}, clear=True),
               mock.patch.object(sys, "argv", ["enrich_new_titles"]),
               mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: db),
               mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: tmdb),
               mock.patch.object(enrich_new_titles.time, "sleep", lambda s: None),
               mock.patch.dict(sys.modules, {"psycopg": (psycopg or _FakePsycopg()).module()})]
    if refresh is not None:
        patches.append(mock.patch.object(enrich_new_titles, "refresh_materialized_caches", refresh))
    with contextlib.ExitStack() as stack:
        for p in patches:
            stack.enter_context(p)
        stack.enter_context(contextlib.redirect_stdout(out))
        stack.enter_context(contextlib.redirect_stderr(out))
        try:
            enrich_new_titles.main()
        except BaseException as exc:                                        # SystemExit included
            raised = exc
    return raised, out.getvalue()


class _Recorder:
    """A refresh that records, at each call, how many writes had landed and what had been printed."""

    def __init__(self, db, out_box):
        self.db, self.out_box, self.calls = db, out_box, []

    def __call__(self):
        self.calls.append((len(self.db.updates), len(self.db.upserts), self.out_box[0].getvalue()))


class EnrichmentCallsTheRefreshTest(unittest.TestCase):

    def _run_recorded(self, rows):
        db = _enrich_db(rows)
        out = io.StringIO()
        box = [out]
        recorder = _Recorder(db, box)
        with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
                mock.patch.object(sys, "argv", ["enrich_new_titles"]), \
                mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: db), \
                mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: _Tmdb(payloads=PAYLOADS)), \
                mock.patch.object(enrich_new_titles.time, "sleep", lambda s: None), \
                mock.patch.object(enrich_new_titles, "refresh_materialized_caches", recorder), \
                contextlib.redirect_stdout(out):
            enrich_new_titles.main()
        return db, recorder, out.getvalue()

    def test_r3_the_refresh_runs_once_after_the_last_write(self):
        db, recorder, out = self._run_recorded([MOVIE_ROW, SHOW_ROW])
        self.assertEqual(len(recorder.calls), 1)
        updates, upserts, printed = recorder.calls[0]
        # Positive control: the run wrote (the rows were stamped).
        self.assertTrue(any("enriched_at" in payload for _, payload, _ in db.updates))
        # Nothing was written after the refresh.
        self.assertEqual((updates, upserts), (len(db.updates), len(db.upserts)))
        # And it came after the SUMMARY: the log ends with the refresh.
        self.assertRegex(printed, r"(?m)^\[ENRICH\] SUMMARY scanned=2 ")

    def test_r3_also_when_the_queue_was_empty(self):
        db, recorder, out = self._run_recorded([])
        self.assertEqual(len(recorder.calls), 1)
        self.assertEqual((db.updates, db.upserts), ([], []))
        self.assertRegex(recorder.calls[0][2], r"(?m)^\[ENRICH\] SUMMARY scanned=0 ")

    def test_r3_it_is_the_one_implementation_the_nightly_runs(self):
        self.assertIs(enrich_new_titles.refresh_materialized_caches, bot_main.refresh_materialized_caches)


class RefreshFailureTest(unittest.TestCase):

    def test_r4_a_failing_refresh_leaves_the_exit_as_it_was(self):
        every_step = {f"select public.{fn}()" for fn in ("refresh_media_explore_universe",
                                                         "refresh_home_rail_universes",
                                                         "refresh_media_platform_universe",
                                                         "refresh_media_title_order")}
        cases = {
            "no connection": (_FakePsycopg(connect_error=OperationalError("simulated connect failure")),
                              {"DATABASE_URL": FAKE_DSN},
                              f"[BOT] Materialized caches: connection FAILED {EM_DASH} OperationalError. "
                              "Refresh skipped."),
            "every step fails": (_FakePsycopg(fail_on=every_step), {"DATABASE_URL": FAKE_DSN},
                                 "[BOT] Title order refresh FAILED after"),
            "no DATABASE_URL": (_FakePsycopg(), {},
                                f"[BOT] Materialized caches: DATABASE_URL not set {EM_DASH} refresh skipped."),
        }
        for name, (psycopg, env, line) in cases.items():
            with self.subTest(name):
                raised, out = _run(_enrich_db([MOVIE_ROW]), _Tmdb(payloads=PAYLOADS), env=env, psycopg=psycopg)
                self.assertIsNone(raised, out)                               # main() returned: exit 0
                self.assertIn(line, out)                                     # the refresh ran, and failed
                self.assertLess(out.index("[ENRICH] SUMMARY"), out.index(line))

    def test_r4_control_a_refresh_that_works_ends_the_log_with_four_lines(self):
        psycopg = _FakePsycopg()
        raised, out = _run(_enrich_db([MOVIE_ROW]), _Tmdb(payloads=PAYLOADS), env={"DATABASE_URL": FAKE_DSN},
                           psycopg=psycopg)
        self.assertIsNone(raised, out)
        self.assertEqual(len(psycopg.executed), 4)
        tail = [re.sub(r"\d+\.\ds", "Ns", line) for line in out.splitlines()[-4:]]
        self.assertEqual(tail, [f"[BOT] {label} refreshed in Ns." for label in LABELS])


class WorkflowTest(unittest.TestCase):

    def test_r5_both_enrichment_steps_carry_the_nightlys_env_line_for_the_refresh(self):
        # The key the refresh reads, from its own source.
        keys = re.findall(r'os\.environ\.get\("([A-Z_]+)"\)', inspect.getsource(bot_main.refresh_materialized_caches))
        self.assertEqual(len(keys), 1, keys)
        key = keys[0]
        # The nightly bot step's env line for that key, found by key name.
        nightly = _steps((WORKFLOWS / "nightly.yml").read_text(encoding="utf-8"))
        bot_step = next(s for s in nightly if s.get("run") == "python -m bot.main")
        line = next(l for l in bot_step["lines"] if l.split(":", 1)[0] == key)
        # Both enrichment steps carry it, spelled the same.
        enrichment = _steps((WORKFLOWS / "nightly_enrichment.yml").read_text(encoding="utf-8"))
        enrich_steps = [s for s in enrichment if "bot.enrich_new_titles" in s.get("run", "")]
        self.assertEqual(len(enrich_steps), 2)
        for step in enrich_steps:
            with self.subTest(step=step.get("name")):
                self.assertIn(line, step["lines"])
                # Control: the three keys it had are still there.
                env_keys = {l.split(":", 1)[0] for l in step["lines"] if re.match(r"^[A-Z][A-Z0-9_]*:", l)}
                self.assertTrue({"TMDB_API_KEY", "SUPABASE_URL", "SUPABASE_KEY", key} <= env_keys, env_keys)


if __name__ == "__main__":
    unittest.main()
