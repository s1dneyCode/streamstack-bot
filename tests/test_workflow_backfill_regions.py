"""
Pins for the `regions` job of «Backfills» (RUN B5.11 · 0c): the dispatch
dropdown carries `regions`; its job runs `python -m bot.backfill_regions` on
Python 3.11 inside 180 minutes (the script's budget is 170); TMDB_API_KEY,
SUPABASE_URL and SUPABASE_KEY sit on the step that runs the script and on no
other step; and it is in neither full sequence — the backfill drains once,
over several dispatches, while the nightly, sync_changes and enrichment keep
the eight countries current from the payloads they already fetch.

The pins are exact, not substrings: an extra secret, an extra step or a
`|| true` must fail them. The workflow is read as TEXT: the CI tests job
installs only requirements.txt, which carries no YAML library. Run from the
repo root:
    python -m unittest discover -s tests -t . -v
"""

import pathlib
import re
import unittest

from bot import backfill_regions
from tests.test_backfill_dark_logos import _job
from tests.test_workflow_posters_hd import secrets_named, step_env, steps
from tests.test_workflow_tmdb_mirror import IMAGE_WRITERS

WORKFLOWS = pathlib.Path(__file__).resolve().parent.parent / ".github" / "workflows"
BACKFILLS = WORKFLOWS / "backfills.yml"
RUN_LINE = "python -m bot.backfill_regions"
SECRETS = ["SUPABASE_KEY", "SUPABASE_URL", "TMDB_API_KEY"]


def _options(text: str) -> list[str]:
    """The `job` dropdown's options, in order."""
    return re.findall(r"(?m)^          - ([a-z-]+)$", text.split("\n      role:", 1)[0])


class RegionsJobTest(unittest.TestCase):

    def setUp(self):
        self.text = BACKFILLS.read_text(encoding="utf-8")
        self.job = _job(self.text, "backfill-regions")

    def test_the_choice_carries_regions(self):
        options = _options(self.text)
        self.assertIn("regions", options)
        self.assertEqual(options.count("regions"), 1)
        # Positive control: its neighbours are read by the same scan.
        self.assertIn("release-dates", options)
        self.assertIn("credits-order", options)

    def test_the_job_runs_the_script_on_python_311_inside_180_minutes(self):
        self.assertIn("    if: github.event.inputs.job == 'regions'\n", self.job)
        self.assertRegex(self.job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(self.job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", self.job),
                         ["pip install -r requirements.txt", RUN_LINE])
        # The script's budget ends inside the job's timeout, with ten minutes for setup and the last title.
        self.assertLessEqual(backfill_regions.MAX_REGIONS_TIME_BUDGET_MIN + 10, 180)
        # Positive control: the sibling job is parsed the same way.
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", _job(self.text, "backfill-release-dates")),
                         ["pip install -r requirements.txt", "python -m bot.backfill_release_dates"])

    def test_the_three_secrets_sit_on_the_script_step_only(self):
        job_steps = steps(self.job)
        script = [s for s in job_steps if f"run: {RUN_LINE}" in s]
        others = [s for s in job_steps if f"run: {RUN_LINE}" not in s]
        self.assertEqual(len(script), 1, job_steps)
        self.assertEqual(sorted(step_env(script[0])), SECRETS)
        self.assertEqual(secrets_named(script[0]), SECRETS)
        self.assertEqual(len(others), 3, others)                     # checkout, setup-python, install
        for step in others:
            self.assertEqual((secrets_named(step), step_env(step)), ([], []), step)
        self.assertEqual(secrets_named(self.job), SECRETS)            # and nowhere else in the job
        # Positive control: the scan finds a secret on a sibling's script step.
        sibling = [s for s in steps(_job(self.text, "backfill-release-dates")) if "bot.backfill_release_dates" in s]
        self.assertEqual(secrets_named(sibling[0]), SECRETS)

    def test_it_is_in_neither_full_sequence(self):
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            with self.subTest(workflow=name):
                self.assertNotIn("bot.backfill_regions", (WORKFLOWS / name).read_text(encoding="utf-8"))
        # Positive control: the scan reads the sequences (release-dates runs in the update one).
        self.assertIn("python -m bot.backfill_release_dates",
                      (WORKFLOWS / "full_backfill_update.yml").read_text(encoding="utf-8"))
        # It writes no image field, so TMDb Mirror's census does not take it.
        self.assertNotIn("backfill_regions", IMAGE_WRITERS)
        self.assertIn("backfill_dark_logos", IMAGE_WRITERS)


if __name__ == "__main__":
    unittest.main()
