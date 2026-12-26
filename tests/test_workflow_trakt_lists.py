"""
Unit tests for the «Trakt Lists» workflow (RUN B5.18 · 2): Home's Trending, New
in Theatres and Coming Soon read the trakt_* columns that Phase A writes, and
Phase A ran once a day — the 02:17 schedule really started between 07:59 and
09:07 UTC from 17 to 25/12. An hourly GitHub schedule fired 23 times in six
days (Posters HD, 20 to 25/12), so this one is hourly at :11 and the script
decides: on the schedule, TRAKT_LISTS_MIN_AGE_HOURS 5 makes it do nothing while
the lists are younger than that; a run by hand passes 0 and always runs.
TRAKT_PHASES lists runs Phase A alone. One run at a time, a 20-minute job,
Python 3.11, unbuffered; the three secrets Trakt Sync already uses, and since
B5.19 TMDB_API_KEY (the awaited titles' detail call), by reference, on the
step that runs the script and nowhere else.

The pins are exact, posters_hd's style: the workflow is the whole of what the
job is handed, so an extra secret, an extra step or input, or a commented-out
block must fail them.

The workflow is read as TEXT: the CI tests job installs only requirements.txt,
which carries no YAML library. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import pathlib
import re
import unittest

from tests.test_workflow_posters_hd import active_crons, secrets_named, step_env, steps

WORKFLOW = pathlib.Path(__file__).resolve().parent.parent / ".github" / "workflows" / "trakt_lists.yml"
RUN_LINE = "python -m bot.sync_trakt"
SECRETS = ["SUPABASE_KEY", "SUPABASE_URL", "TMDB_API_KEY", "TRAKT_CLIENT_ID"]


def _text() -> str:
    """The workflow's text, or '' while it does not exist (so a missing file
    fails these pins as assertions, not as an error)."""
    return WORKFLOW.read_text(encoding="utf-8") if WORKFLOW.exists() else ""


def _triggers(text: str) -> list[str]:
    """The keys of the `on:` block, up to the concurrency block."""
    block = text.split("\non:\n", 1)[1].split("\nconcurrency:", 1)[0] if "\non:\n" in text else ""
    return re.findall(r"(?m)^  ([a-z_]+):", block)


class TraktListsWorkflowTest(unittest.TestCase):

    def setUp(self):
        self.text = _text()
        self.run_step = next((s for s in steps(self.text) if f"run: {RUN_LINE}" in s), "")

    def test_it_runs_hourly_at_11_and_on_dispatch_without_inputs(self):
        self.assertIn("\nname: Trakt Lists\n", self.text)
        self.assertEqual(active_crons(self.text), ["11 * * * *"])
        self.assertEqual(sorted(_triggers(self.text)), ["schedule", "workflow_dispatch"])
        self.assertRegex(self.text, r"(?m)^  workflow_dispatch:\s*$")
        self.assertNotIn("inputs:", self.text)
        # Positive control: a push trigger beside the dispatch is seen.
        with_push = "on:\n  push:\n  workflow_dispatch:\n    inputs:\n      x:\nconcurrency:\n"
        self.assertEqual(_triggers("name: x\n" + with_push), ["push", "workflow_dispatch"])

    def test_the_exact_env_with_its_four_secrets_on_the_scripts_step_only(self):
        self.assertEqual(secrets_named(self.text), SECRETS)
        self.assertEqual(secrets_named(self.run_step), SECRETS)
        self.assertEqual(self.text.count("secrets."), self.run_step.count("secrets."))
        self.assertEqual(sorted(step_env(self.run_step)),
                         ["PYTHONUNBUFFERED", "SUPABASE_KEY", "SUPABASE_URL", "TMDB_API_KEY", "TRAKT_CLIENT_ID",
                          "TRAKT_LISTS_MIN_AGE_HOURS", "TRAKT_PHASES"])
        for line in ("PYTHONUNBUFFERED: '1'",
                     "TRAKT_PHASES: lists",
                     "TRAKT_LISTS_MIN_AGE_HOURS: ${{ github.event_name == 'schedule' && '5' || '0' }}"):
            with self.subTest(line=line):
                self.assertRegex(self.run_step, r"(?m)^\s+" + re.escape(line) + r"\s*$")
        for key in SECRETS:
            with self.subTest(key=key):
                self.assertIn(f"{key}: ${{{{ secrets.{key} }}}}", self.run_step)   # positive control
        # One env block in the whole file: no job-level or flow-style env beside it.
        self.assertEqual(len(re.findall(r"(?m)^\s*env:", self.text)), 1)

    def test_one_run_at_a_time_inside_its_timeout(self):
        block = r"(?m)^concurrency:\n  group: \$\{\{ github\.workflow \}\}\n  cancel-in-progress: false$"
        self.assertRegex(self.text, block)
        # One timeout, on the job (four spaces in): a step's would leave the job at GitHub's 360.
        self.assertEqual(re.findall(r"(?m)^(\s*)timeout-minutes:\s*(\d+)\s*$", self.text), [("    ", "20")])
        # Exactly two commands: the install and the script, with nothing after it.
        self.assertEqual(re.findall(r"(?m)^\s+run: (.+?)\s*$", self.text), ["pip install -r requirements.txt", RUN_LINE])
        self.assertIn("python-version: '3.11'", self.text)
        # Positive control: the same block per ref does not count.
        self.assertNotRegex("concurrency:\n  group: ${{ github.workflow }}-${{ github.ref }}\n  cancel-in-progress: false",
                            block)


if __name__ == "__main__":
    unittest.main()
