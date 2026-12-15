"""
The test runners that call enrich_new_titles.main() never reach a database (RUN B5.13.1 - 0c.1).

Since B5.13 every enrich_new_titles.main() ends in the REAL bot.main.refresh_materialized_caches(),
which reads DATABASE_URL and connects with psycopg. A runner that merges FAKE_ENV into the process
environment (mock.patch.dict without clear=True) lets a DATABASE_URL exported in the developer's shell
through, and the unit suite would connect to that database and run the four refresh functions on it.

This pins the EFFECT, not the spelling: with a sentinel DATABASE_URL in the process environment and a
fake psycopg in sys.modules whose connect records, one test of each of the three runners
(tests/test_enrich_states.py's _run, tests/test_enrichment_queue.py's _main and the step-5 test of
tests/test_title_logo_writers.py) runs and passes without a single connect. Control: the same fake
records a connect when the refresh itself is called with that environment.

The sentinel is tests/test_refresh_materialized_caches.py's FAKE_DSN (a fake password and an .invalid
host), so even a real driver could reach nothing. No network. The clock is read and never asserted:
main() stamps enriched_at with datetime.now(), and the control's refresh times its steps with
time.monotonic(). Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import sys
import unittest
from unittest import mock

from bot import main as bot_main
from tests.test_refresh_materialized_caches import FAKE_DSN, _FakePsycopg

SENTINEL_DSN = FAKE_DSN

# One test per runner that calls enrich_new_titles.main(), each reaching the end of main().
RUNNER_TESTS = (
    "tests.test_enrich_states.StatesStreamableTest.test_a_provider_row_flips_streamable_to_true_and_is_counted",
    "tests.test_enrichment_queue.MainSelectionTest.test_the_canned_rows_reach_the_per_title_loop",
    "tests.test_title_logo_writers.EnrichStep5Test.test_main_runs_step_5_through_the_handler_with_its_error_semantics",
)


@contextlib.contextmanager
def _a_shell_with_database_url(fake: _FakePsycopg):
    """The process environment of a developer who exported DATABASE_URL, with *fake* as psycopg."""
    with mock.patch.dict(os.environ, {"DATABASE_URL": SENTINEL_DSN}), \
            mock.patch.dict(sys.modules, {"psycopg": fake.module()}):
        yield


class RunnersNeverConnectTest(unittest.TestCase):

    def test_each_runner_finishes_without_a_single_connect(self):
        for name in RUNNER_TESTS:
            with self.subTest(name.rsplit(".", 1)[-1]):
                fake = _FakePsycopg()
                suite = unittest.defaultTestLoader.loadTestsFromName(name)
                result = unittest.TestResult()
                with _a_shell_with_database_url(fake):
                    suite.run(result)
                self.assertEqual(fake.connect_calls, [])
                # Positive controls: the runner's test really ran, end to end, and passed.
                self.assertEqual(result.testsRun, 1)
                self.assertEqual((result.failures, result.errors, result.skipped), ([], [], []))

    def test_control_the_refresh_with_that_environment_does_connect(self):
        fake = _FakePsycopg()
        with _a_shell_with_database_url(fake), contextlib.redirect_stdout(io.StringIO()):
            bot_main.refresh_materialized_caches()
        self.assertEqual(fake.connect_calls, [(SENTINEL_DSN, {"autocommit": True})])


if __name__ == "__main__":
    unittest.main()
