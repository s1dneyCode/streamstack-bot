"""
The enrichment's SUMMARY count read is retried (RUN B5.13.1 - 0b): the read of
remaining_null (a GET on media with count=exact, the last request of a run) is
retried on the same transient failures, with the same three attempts and the
same 2 s and 4 s waits, as fetch_queue's call of public.enrichment_queue: one
helper, two callers. On 15/12 that read took 5.6 s with no retry behind it; the
night it crosses PostgREST's 8 s statement timeout (57014), main() would end red
after all its work, and without the refresh B5.13 placed after the SUMMARY.

Q1 a count read that fails once with 57014 and then answers gives the same
   SUMMARY line as a clean run, with one retry line before it, and the refresh
   still runs once after the SUMMARY.
Q2 a count read that fails every attempt ends the run as it did before the
   retry: the last error propagates out of main() (so `python -m
   bot.enrich_new_titles` prints its traceback and exits 1), with no SUMMARY and
   no refresh; only now after three attempts.
Q3 a failure outside the retried classes (a 4xx such as 42501, or any other
   exception) propagates at once: one attempt, no wait, no retry line.
Q4 the queue's own retry is untouched: tests/test_enrichment_queue_retry.py
   passes without an edit, and that is the control.
Q5 one helper, two callers: fetch_queue and the count read each go through it.

Fakes only: tests/test_regional_sites.py's database and TMDb client, with the
count read scripted; time.sleep and the refresh are recorders. No network, no
database, no clock. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import ast
import contextlib
import inspect
import io
import os
import sys
import unittest
from unittest import mock

from bot import enrich_new_titles
from tests.test_enrichment_queue_retry import STATEMENT_TIMEOUT, _postgrest
from tests.test_regional_sites import FAKE_ENV, MOVIE_ROW, _enrich_db, _ns, _Query, _Tmdb

EM_DASH = chr(0x2014)
PAYLOADS = {"/movie/101": {"runtime": 155}}
REMAINING = 7


def _retry_line(attempt: int, delay: int) -> str:
    return (f"[ENRICH] remaining_null count failed (attempt {attempt} of 3): APIError: {STATEMENT_TIMEOUT} "
            f"(code 57014) {EM_DASH} retrying in {delay} s")


class _CountQuery(_Query):
    """The house query, except the count read on media: each one takes the next scripted outcome."""

    def execute(self):
        select = self.first("select")
        if self.table == "media" and select is not None and select[2].get("count") == "exact":
            self.db.count_reads.append([op[0] for op in self.ops])
            outcome = self.db.count_outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return _ns(data=[], count=outcome)
        return super().execute()


def _count_db(rows, outcomes):
    db = _enrich_db(rows)
    db.count_outcomes, db.count_reads = list(outcomes), []
    db.table = lambda name: _CountQuery(db, name)
    return db


def _run(db):
    """enrich_new_titles.main() on fakes. Returns (what main raised or None, everything printed, the sleeps,
    the log as it stood at each call of the refresh)."""
    out, sleeps, refreshes = io.StringIO(), [], []
    raised = None
    with mock.patch.dict(os.environ, FAKE_ENV, clear=True), \
            mock.patch.object(sys, "argv", ["enrich_new_titles"]), \
            mock.patch.object(enrich_new_titles, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(enrich_new_titles, "TmdbClient", lambda **kw: _Tmdb(payloads=PAYLOADS)), \
            mock.patch.object(enrich_new_titles.time, "sleep", sleeps.append), \
            mock.patch.object(enrich_new_titles, "refresh_materialized_caches",
                              lambda: refreshes.append(out.getvalue())), \
            contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
        try:
            enrich_new_titles.main()
        except BaseException as exc:                                        # SystemExit included
            raised = exc
    return raised, out.getvalue(), sleeps, refreshes


def _summary_line(out: str):
    return next((line for line in out.splitlines() if line.startswith("[ENRICH] SUMMARY ")), None)


class _CountRetryTestCase(unittest.TestCase):

    def setUp(self):
        # The clean run every test compares with: one count read, answered at once.
        self.clean_db = _count_db([MOVIE_ROW], [REMAINING])
        raised, self.clean_out, self.clean_sleeps, self.clean_refreshes = _run(self.clean_db)
        self.assertIsNone(raised, self.clean_out)
        self.clean_summary = _summary_line(self.clean_out)
        # Positive controls: the count reached the SUMMARY, the row was worked, the refresh ran once.
        self.assertIn(f" remaining_null={REMAINING} ", self.clean_summary)
        self.assertTrue(any("enriched_at" in payload for _, payload, _ in self.clean_db.updates))
        self.assertEqual(len(self.clean_db.count_reads), 1)
        self.assertEqual(len(self.clean_refreshes), 1)


class CountRetryTest(_CountRetryTestCase):

    def test_q1_one_statement_timeout_then_the_same_summary_with_one_retry_line_before_it(self):
        db = _count_db([MOVIE_ROW], [_postgrest("57014", STATEMENT_TIMEOUT), REMAINING])
        raised, out, sleeps, refreshes = _run(db)

        self.assertIsNone(raised, out)
        self.assertEqual(_summary_line(out), self.clean_summary)
        # The whole log is the clean one with one line added, right before the SUMMARY (whose print
        # opens with a blank line).
        clean_lines = self.clean_out.splitlines()
        at = clean_lines.index(self.clean_summary) - 1
        self.assertEqual(clean_lines[at], "")
        self.assertEqual(out.splitlines(), clean_lines[:at] + [_retry_line(1, 2)] + clean_lines[at:])
        self.assertEqual(sleeps, self.clean_sleeps + [2])
        self.assertEqual(len(db.count_reads), 2)
        self.assertEqual(db.count_reads[0], db.count_reads[1])              # the same read, asked again
        # The refresh still runs, once, after the SUMMARY.
        self.assertEqual(len(refreshes), 1)
        self.assertIn(self.clean_summary, refreshes[0])

    def test_q2_a_count_that_fails_every_attempt_ends_the_run_as_before(self):
        third = _postgrest("57014", STATEMENT_TIMEOUT)
        db = _count_db([MOVIE_ROW], [_postgrest("57014", STATEMENT_TIMEOUT), _postgrest("57014", STATEMENT_TIMEOUT),
                                     third])
        raised, out, sleeps, refreshes = _run(db)

        # The last error propagates out of main(), as the one error did before the retry.
        self.assertIs(raised, third)
        self.assertIsNone(_summary_line(out))
        self.assertEqual(refreshes, [])
        self.assertEqual(len(db.count_reads), 3)
        self.assertEqual(sleeps, self.clean_sleeps + [2, 4])                # no wait after the last attempt
        self.assertEqual([line for line in out.splitlines() if "remaining_null count failed" in line],
                         [_retry_line(1, 2), _retry_line(2, 4)])
        # Positive control: the work landed before the count was read.
        self.assertTrue(any("enriched_at" in payload for _, payload, _ in db.updates))

    def test_q3_a_failure_outside_the_retried_classes_propagates_at_once(self):
        for error in (_postgrest("42501", "permission denied for table media"), ValueError("not a count")):
            with self.subTest(error=type(error).__name__):
                db = _count_db([MOVIE_ROW], [error, REMAINING])
                raised, out, sleeps, refreshes = _run(db)

                self.assertIs(raised, error)
                self.assertEqual(len(db.count_reads), 1)
                self.assertEqual(sleeps, self.clean_sleeps)
                self.assertNotIn("remaining_null count failed", out)
                self.assertIsNone(_summary_line(out))
                self.assertEqual(refreshes, [])
        # Control beside it: a 57014 on the same read IS asked again.
        db = _count_db([MOVIE_ROW], [_postgrest("57014", STATEMENT_TIMEOUT), REMAINING])
        raised, out, sleeps, refreshes = _run(db)
        self.assertIsNone(raised, out)
        self.assertEqual(len(db.count_reads), 2)


class OneHelperTest(unittest.TestCase):

    @staticmethod
    def _calls(fn) -> list[str]:
        tree = ast.parse(inspect.getsource(fn))
        return [node.func.id for node in ast.walk(tree)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)]

    def test_q5_one_helper_two_callers(self):
        helper = getattr(enrich_new_titles, "_retry_transient", None)
        count = getattr(enrich_new_titles, "count_remaining", None)
        self.assertTrue(callable(helper), "enrich_new_titles._retry_transient")
        self.assertTrue(callable(count), "enrich_new_titles.count_remaining")
        self.assertEqual(self._calls(enrich_new_titles.fetch_queue).count("_retry_transient"), 1)
        self.assertEqual(self._calls(count).count("_retry_transient"), 1)
        # main() reads the count through it, and builds no count read of its own.
        self.assertIn("count_remaining", self._calls(enrich_new_titles.main))
        self.assertNotIn('count="exact"', inspect.getsource(enrich_new_titles.main))
        # Control: the helper is what holds the retry (the loop and the wait), not its callers.
        self.assertIn("time.sleep(", inspect.getsource(helper))
        self.assertNotIn("time.sleep(", inspect.getsource(enrich_new_titles.fetch_queue))


if __name__ == "__main__":
    unittest.main()
