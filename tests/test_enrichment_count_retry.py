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
Q6 the count read is the one it was: select("id", count="exact") on media, the
   two filters enriched_at IS NULL and tmdb_missing_at IS NULL, limit(1), and
   nothing else, on every attempt.
Q7 fetch_queue's fail-fast sees every attempt, not only the first: a missing
   function met after a transient failure (the server restarting into a schema
   without it) still ends the run with exit 1 and the migration line, after the
   retry line, and never propagates as an APIError.
Q8 the fail-fast's second test is the message: "Could not find the function"
   under another code (42883, or none) ends the run the same way, at once.
Q9 the count read has no fail-fast: a PGRST202, or that message, on the count
   propagates as itself, with no migration line (the migration names the queue,
   which the run has already read).

(Q6 to Q9 from the read-only review of B5.13.1: each closes a mutation that
passed the whole suite on 06300d9.)

Q8b the fail-fast's first test is the code: a PGRST202 whose message lacks
    "Could not find the function" (here the text PostgREST puts in the answer's
    details field, "Searched for the function ...") ends the run the same way,
    at once.
Q8c a missing function under a transient code ends the run at once, with no
    wait and no retry line.
Q10 the helper hands every failure to fail_fast before it decides to retry:
    two 57014s, then rows, are two calls of fail_fast, each with the code and
    the message and each before that attempt's wait, and the rows.
Q11 a count the server leaves out (postgrest's APIResponse.count is None) is
    remaining_null=0, as before the retry.
Q12 each retry line is printed before the wait it announces, so a job
    cancelled during a wait has already logged why it waits.

(Q8b, Q10 and Q11 from the second read-only review: each closes a mutation
that passed the whole suite on e70ae7f. Q8c and Q10's order from the third:
fail_fast called only before a raise and after each wait passed the whole
suite on 1674272. Q12 from the fourth: the wait moved above its line passed
the whole suite on cae8b0c.)

Fakes only: tests/test_regional_sites.py's database and TMDb client, with the
count read scripted; time.sleep and the refresh are recorders. No network, no
database. The clock is read and never asserted: main() stamps enriched_at with
datetime.now() for the row it works. Run from the repo root:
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
from tests.test_enrichment_queue_retry import MISSING_FUNCTION, ROWS, STATEMENT_TIMEOUT, _fetch, _postgrest
from tests.test_regional_sites import FAKE_ENV, MOVIE_ROW, _enrich_db, _ns, _Query, _Tmdb

EM_DASH = chr(0x2014)
PAYLOADS = {"/movie/101": {"runtime": 155}}
REMAINING = 7


def _retry_line(attempt: int, delay: int, what: str = "remaining_null count") -> str:
    return (f"[ENRICH] {what} failed (attempt {attempt} of 3): APIError: {STATEMENT_TIMEOUT} "
            f"(code 57014) {EM_DASH} retrying in {delay} s")


# The count read as main() has always asked it (its chain before B5.13.1, in bot/enrich_new_titles.py).
COUNT_CHAIN = [
    ("select", ("id",), {"count": "exact"}),
    ("is_", ("enriched_at", "null"), {}),
    ("is_", ("tmdb_missing_at", "null"), {}),
    ("limit", (1,), {}),
]
MIGRATION_LINE = (f"[ENRICH] ERROR: the server has no public.enrichment_queue {EM_DASH} apply migration "
                  "20261023170000_enrichment_queue_priority_b3.sql before this code runs.")
NOT_FOUND = "Could not find the function public.enrichment_queue(p_limit) in the schema cache"
# What PostgREST puts in a PGRST202 answer's details field (tests/test_enrichment_queue.py's MISSING_FUNCTION);
# the fail-fast reads only the message, so here it stands for a message without "Could not find the function".
NOT_FOUND_DETAILS = ("Searched for the function public.enrichment_queue with parameter p_limit, "
                     "but no matches were found in the schema cache.")


class _CountQuery(_Query):
    """The house query, except the count read on media: each one takes the next scripted outcome."""

    def execute(self):
        select = self.first("select")
        if self.table == "media" and select is not None and select[2].get("count") == "exact":
            self.db.count_reads.append([op[0] for op in self.ops])
            self.db.count_chains.append(list(self.ops))
            outcome = self.db.count_outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return _ns(data=[], count=outcome)
        return super().execute()


def _count_db(rows, outcomes):
    db = _enrich_db(rows)
    db.count_outcomes, db.count_reads, db.count_chains = list(outcomes), [], []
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


class CountReadShapeTest(_CountRetryTestCase):

    def _assert_the_count_read(self, chain):
        # The select and the limit, exactly; the filters as a set (their order is not the contract).
        self.assertEqual(chain[0], COUNT_CHAIN[0])
        self.assertEqual(chain[-1], COUNT_CHAIN[-1])
        self.assertEqual(sorted(chain[1:-1]), sorted(COUNT_CHAIN[1:-1]))
        # Nothing but those four: no other filter, no order, no second select.
        self.assertEqual(len(chain), len(COUNT_CHAIN))

    def test_q6_the_count_read_is_the_one_it_was_on_every_attempt(self):
        self.assertEqual(len(self.clean_db.count_chains), 1)
        self._assert_the_count_read(self.clean_db.count_chains[0])
        db = _count_db([MOVIE_ROW], [_postgrest("57014", STATEMENT_TIMEOUT), _postgrest("57014", STATEMENT_TIMEOUT),
                                     REMAINING])
        raised, out, sleeps, refreshes = _run(db)
        self.assertIsNone(raised, out)
        self.assertEqual(len(db.count_chains), 3)
        for chain in db.count_chains:
            self._assert_the_count_read(chain)
        # Controls: the recorder sees a filter's arguments, and the check refuses a chain that drops a
        # filter, changes one, or adds one.
        self.assertIn(("is_", ("tmdb_missing_at", "null"), {}), db.count_chains[0])
        for wrong in (COUNT_CHAIN[:2] + COUNT_CHAIN[3:],
                      COUNT_CHAIN[:2] + [("is_", ("tmdb_missing_at", "not.null"), {})] + COUNT_CHAIN[3:],
                      COUNT_CHAIN[:3] + [("eq", ("media_type", "movie"), {})] + COUNT_CHAIN[3:]):
            with self.assertRaises(AssertionError):
                self._assert_the_count_read(wrong)


class QueueFailFastTest(unittest.TestCase):

    def test_q7_a_missing_function_after_a_transient_failure_still_fails_fast(self):
        for transients in (1, 2):
            with self.subTest(transients=transients):
                outcomes = [_postgrest("57014", STATEMENT_TIMEOUT) for _ in range(transients)]
                result, client, sleeps, out = _fetch(outcomes + [MISSING_FUNCTION, ROWS])

                self.assertIsInstance(result, SystemExit)
                self.assertEqual(result.code, 1)
                self.assertEqual(len(client.rpc_calls), transients + 1)
                self.assertEqual(sleeps, [2, 4][:transients])
                self.assertEqual(out.splitlines(),
                                 [_retry_line(n, d, "queue RPC") for n, d in ((1, 2), (2, 4))][:transients]
                                 + [MIGRATION_LINE])
        # Control: the same transient failures, then rows, are rows.
        result, client, sleeps, out = _fetch([_postgrest("57014", STATEMENT_TIMEOUT), ROWS])
        self.assertEqual(result, ROWS)
        self.assertNotIn("20261023170000", out)

    def test_q8_the_message_alone_fails_fast_under_another_code(self):
        for error in (_postgrest("42883", NOT_FOUND), RuntimeError(NOT_FOUND)):
            with self.subTest(error=f"{type(error).__name__} {getattr(error, 'code', '')}"):
                result, client, sleeps, out = _fetch([error, ROWS])

                self.assertIsInstance(result, SystemExit)
                self.assertEqual(result.code, 1)
                self.assertEqual(len(client.rpc_calls), 1)
                self.assertEqual(sleeps, [])
                self.assertEqual(out.splitlines(), [MIGRATION_LINE])
        # Control: the same code with another message is an ordinary error, propagated at once.
        other = _postgrest("42883", "operator does not exist: integer = text")
        result, client, sleeps, out = _fetch([other, ROWS])
        self.assertIs(result, other)
        self.assertEqual(out, "")

    def test_q8b_the_code_alone_fails_fast_under_another_wording(self):
        self.assertNotIn("Could not find the function", NOT_FOUND_DETAILS)
        result, client, sleeps, out = _fetch([_postgrest("PGRST202", NOT_FOUND_DETAILS), ROWS])

        self.assertIsInstance(result, SystemExit)
        self.assertEqual(result.code, 1)
        self.assertEqual(len(client.rpc_calls), 1)
        self.assertEqual(sleeps, [])
        self.assertEqual(out.splitlines(), [MIGRATION_LINE])
        # Control: the same wording under another code is an ordinary error, propagated at once.
        other = _postgrest("42883", NOT_FOUND_DETAILS)
        result, client, sleeps, out = _fetch([other, ROWS])
        self.assertIs(result, other)
        self.assertEqual(out, "")

    def test_q8c_a_missing_function_under_a_transient_code_fails_fast_without_waiting(self):
        result, client, sleeps, out = _fetch([_postgrest("57014", NOT_FOUND), ROWS])

        self.assertIsInstance(result, SystemExit)
        self.assertEqual(result.code, 1)
        self.assertEqual(len(client.rpc_calls), 1)
        self.assertEqual(sleeps, [])
        self.assertEqual(out.splitlines(), [MIGRATION_LINE])
        # Control: the same code with the statement timeout's message is retried, after a wait.
        result, client, sleeps, out = _fetch([_postgrest("57014", STATEMENT_TIMEOUT), ROWS])
        self.assertEqual(result, ROWS)
        self.assertEqual(sleeps, [2])
        self.assertEqual(out.splitlines(), [_retry_line(1, 2, "queue RPC")])


class HelperFailFastTest(unittest.TestCase):

    def test_q10_fail_fast_sees_every_failure_before_the_retry_is_decided(self):
        def run(outcomes):
            outcomes, seen, sleeps = list(outcomes), [], []

            def call():
                outcome = outcomes.pop(0)
                if isinstance(outcome, BaseException):
                    raise outcome
                return outcome

            with mock.patch.object(enrich_new_titles.time, "sleep", sleeps.append), \
                    contextlib.redirect_stdout(io.StringIO()):
                # Each call of fail_fast records how many waits came before it.
                result = enrich_new_titles._retry_transient(
                    call, "probe", fail_fast=lambda code, message: seen.append((code, message, len(sleeps))))
            return result, seen, sleeps

        result, seen, sleeps = run([_postgrest("57014", STATEMENT_TIMEOUT), _postgrest("57014", STATEMENT_TIMEOUT),
                                    ROWS])
        self.assertEqual(result, ROWS)
        # Two failures, each seen before its own wait: the first before any, the second after one.
        self.assertEqual(seen, [("57014", STATEMENT_TIMEOUT, 0), ("57014", STATEMENT_TIMEOUT, 1)])
        self.assertEqual(sleeps, [2, 4])
        # Control: a call that answers at once is no failure, and fail_fast sees nothing.
        result, seen, sleeps = run([ROWS])
        self.assertEqual((result, seen, sleeps), (ROWS, [], []))


class RetryLineTest(unittest.TestCase):

    def test_q12_each_retry_line_is_printed_before_its_wait(self):
        outcomes = [_postgrest("57014", STATEMENT_TIMEOUT), _postgrest("57014", STATEMENT_TIMEOUT), ROWS]
        out, waits = io.StringIO(), []

        def call():
            outcome = outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        # Each wait records its delay and everything printed when it began.
        with mock.patch.object(enrich_new_titles.time, "sleep", lambda delay: waits.append((delay, out.getvalue()))), \
                contextlib.redirect_stdout(out):
            result = enrich_new_titles._retry_transient(call, "probe")

        first, second = _retry_line(1, 2, "probe"), _retry_line(2, 4, "probe")
        self.assertEqual(result, ROWS)
        self.assertEqual(waits, [(2, first + "\n"), (4, first + "\n" + second + "\n")])
        # Control: the run printed these two lines and nothing else, so a wait that began with fewer printed
        # began before its own line.
        self.assertEqual(out.getvalue().splitlines(), [first, second])


class CountLeftOutTest(_CountRetryTestCase):

    def test_q11_a_count_the_server_leaves_out_is_zero(self):
        db = _count_db([MOVIE_ROW], [None])
        raised, out, sleeps, refreshes = _run(db)

        self.assertIsNone(raised, out)
        self.assertEqual(_summary_line(out),
                         self.clean_summary.replace(f" remaining_null={REMAINING} ", " remaining_null=0 "))
        # Control: the clean run's SUMMARY carries the count the server gave, so the line above changed.
        self.assertIn(f" remaining_null={REMAINING} ", self.clean_summary)
        self.assertNotEqual(_summary_line(out), self.clean_summary)
        self.assertEqual(len(refreshes), 1)


class CountHasNoFailFastTest(_CountRetryTestCase):

    def test_q9_a_missing_function_on_the_count_propagates_as_itself(self):
        for error in (_postgrest("PGRST202", NOT_FOUND), _postgrest("42883", NOT_FOUND)):
            with self.subTest(code=error.code):
                db = _count_db([MOVIE_ROW], [error, REMAINING])
                raised, out, sleeps, refreshes = _run(db)

                self.assertIs(raised, error)
                self.assertEqual(len(db.count_reads), 1)
                self.assertEqual(sleeps, self.clean_sleeps)
                self.assertNotIn("20261023170000", out)
                self.assertNotIn(MIGRATION_LINE, out)
                self.assertIsNone(_summary_line(out))
                self.assertEqual(refreshes, [])
        # Control: the very same error on the queue is the fail-fast, line and exit.
        result, client, sleeps, out = _fetch([_postgrest("PGRST202", NOT_FOUND)])
        self.assertIsInstance(result, SystemExit)
        self.assertEqual(out.splitlines(), [MIGRATION_LINE])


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
