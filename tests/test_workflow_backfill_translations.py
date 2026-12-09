"""
Pins for the `translations` job of «Backfills» (RUN B5.12 · 0c, B8): the
dispatch dropdown carries `translations`; its job runs
`python -m bot.backfill_translations` on Python 3.11 inside 180 minutes (the
script's budget is 170); TMDB_API_KEY, SUPABASE_URL and SUPABASE_KEY sit on the
step that runs the script and on no other step; and it is in neither full
sequence — the backfill drains once, over two dispatches, while the nightly,
sync_changes and the enrichment keep the Spanish text current from the detail
calls they already make. tests/test_workflow_backfill_regions.py is the
precedent, and its helpers are reused.

The pins are exact, not substrings: an extra secret, an extra step, a `|| true`
or a misspelled module must fail them. The workflow is read as TEXT: the CI
tests job installs only requirements.txt, which carries no YAML library. Run
from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import importlib.util
import re
import unittest

from bot import backfill_translations
from tests.test_backfill_dark_logos import _job
from tests.test_workflow_backfill_regions import BACKFILLS, SECRETS, WORKFLOWS, _options
from tests.test_workflow_posters_hd import secrets_named, step_env, steps
from tests.test_workflow_tmdb_mirror import IMAGE_WRITERS

RUN_LINE = "python -m bot.backfill_translations"


class TranslationsJobTest(unittest.TestCase):

    def setUp(self):
        self.text = BACKFILLS.read_text(encoding="utf-8")
        self.job = _job(self.text, "backfill-translations")

    def test_the_choice_carries_translations(self):
        options = _options(self.text)
        self.assertIn("translations", options)
        self.assertEqual(options.count("translations"), 1)
        # Positive control: its neighbour, and the regional one, are read by the same scan.
        self.assertIn("regions", options)
        self.assertEqual(options.count("regions"), 1)

    def test_the_job_runs_the_script_on_python_311_inside_180_minutes(self):
        self.assertIn("    if: github.event.inputs.job == 'translations'\n", self.job)
        self.assertRegex(self.job, r"(?m)^    timeout-minutes: 180$")
        self.assertRegex(self.job, r"(?m)^          python-version: '3\.11'$")
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", self.job), ["pip install -r requirements.txt", RUN_LINE])
        # The module the job names is the one in the repo.
        self.assertIsNotNone(importlib.util.find_spec(RUN_LINE.split(" -m ", 1)[1]))
        # The script's budget ends inside the job's timeout, with ten minutes for setup and the last titles.
        self.assertLessEqual(backfill_translations.MAX_TRANSLATIONS_TIME_BUDGET_MIN + 10, 180)
        # Positive control: the regional job is parsed the same way.
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+)$", _job(self.text, "backfill-regions")),
                         ["pip install -r requirements.txt", "python -m bot.backfill_regions"])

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
        # Positive control: the scan finds a secret on the regional job's script step.
        sibling = [s for s in steps(_job(self.text, "backfill-regions")) if "bot.backfill_regions" in s]
        self.assertEqual(secrets_named(sibling[0]), SECRETS)

    def test_it_is_in_neither_full_sequence(self):
        for name in ("full_backfill_update.yml", "full_backfill_new.yml", "full_backfill_after_bulkimport.yml"):
            with self.subTest(workflow=name):
                self.assertNotIn("bot.backfill_translations", (WORKFLOWS / name).read_text(encoding="utf-8"))
        # Positive control: the scan reads the sequences (release-dates runs in the update one).
        self.assertIn("python -m bot.backfill_release_dates",
                      (WORKFLOWS / "full_backfill_update.yml").read_text(encoding="utf-8"))
        # It writes no image field, so TMDb Mirror's census does not take it.
        self.assertNotIn("backfill_translations", IMAGE_WRITERS)
        self.assertIn("backfill_dark_logos", IMAGE_WRITERS)


if __name__ == "__main__":
    unittest.main()
