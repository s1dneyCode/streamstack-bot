"""
sync_changes' cap line says what is true (RUN B5.11.1 · 0c): the existing
changed titles over MAX_EXISTING_REFRESH are not refreshed this run, and
main.py's Step 10 reaches one only when its re-check buckets
(get_titles_to_reverify) bring it due — not every title, so not «picked up
by main.py's Step 10» — and even then never rewrites its overview, genres or
is_documentary: main.py's media_update writes none of them (0c.1). The line
says nothing about other writers, and this test claims nothing about them
(0c.2). Log text only.

Fakes only (tests/test_regional_sites.py's): main() runs end to end with the
cap at 1 and two existing titles changed. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import contextlib
import io
import os
import re
import unittest
from unittest import mock

from bot import sync_changes
from tests.test_regional_sites import CATALOG, FAKE_ENV, OLD_MOVIE, OLD_SHOW, _Db, _Tmdb

CAP_LINE_RE = re.compile(r"(?m)^\[CHANGES\] (\d+) existing changed title\(s\) over the "
                         r"MAX_EXISTING_REFRESH=(\d+) cap — NOT refreshed this run.*$")


def _run_capped(cap: str) -> str:
    db = _Db(catalog=CATALOG)
    tmdb = _Tmdb(payloads={"/movie/550": OLD_MOVIE, "/tv/1399": OLD_SHOW}, changes={"movie": [550], "tv": [1399]})
    out = io.StringIO()
    with mock.patch.dict(os.environ, {**FAKE_ENV, "MAX_EXISTING_REFRESH": cap}, clear=True), \
            mock.patch.object(sync_changes, "SupabaseClient", lambda **kw: db), \
            mock.patch.object(sync_changes, "TmdbClient", lambda **kw: tmdb), \
            contextlib.redirect_stdout(out):
        sync_changes.main()
    return out.getvalue()


class CapLineTest(unittest.TestCase):

    def test_c1_the_cap_line_names_the_recheck_buckets_not_a_promise_of_step_10(self):
        out = _run_capped("1")
        m = CAP_LINE_RE.search(out)
        self.assertIsNotNone(m, out)
        line = m.group(0)
        self.assertNotIn("picked up by main.py's Step 10", line)
        self.assertIn("re-check buckets", line)
        self.assertIn("get_titles_to_reverify", line)
        self.assertIn("bring it due", line)
        # 0c.1: Step 10 is no catch-up for these three: main.py's media_update writes none of them.
        self.assertIn("never rewrites its overview, genres or is_documentary", line)
        # Positive control: the line's other numbers — one title over a cap of one — and the line after it.
        self.assertEqual(m.groups(), ("1", "1"))
        self.assertIn("[CHANGES] 2 already in DB (1 to refresh).", out)
        # Control: under the cap there is no such line.
        self.assertIsNone(CAP_LINE_RE.search(_run_capped("2")))


if __name__ == "__main__":
    unittest.main()
