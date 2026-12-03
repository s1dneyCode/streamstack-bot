"""
RateLimiter under threads (RUN B5.11.1 · 0a): the regional backfill walks
with eight threads under ONE TMDb limiter, so acquire()'s read-modify-write
holds one lock, with the sleep inside it, and the bucket keeps its pace in
total: never more than burst + rate × elapsed tokens spent at any instant.

`time` is patched in bot.rate_limiter by one virtual clock shared by every
thread: monotonic() reads it, sleep(s) moves it by s. Each call yields the
GIL for real, so a limiter without its lock lets another thread in between
its read and its write. Run from the repo root:
    python -m unittest discover -s tests -t . -v
"""

import inspect
import threading
import time as real_time
import unittest
from unittest import mock

from bot import rate_limiter
from bot.rate_limiter import RateLimiter

EPS = 1e-6          # the virtual clock sums floats: 380 × 0.05 is 19 within a rounding


class _VirtualTime:
    """bot.rate_limiter's `time` for every thread at once."""

    def __init__(self):
        self._lock = threading.Lock()
        self.now = 0.0
        self.sleeps = []
        self.last_read = {}         # thread → the last instant it read: a grant's instant, once acquire() returns

    def monotonic(self):
        real_time.sleep(0)          # yield: another thread may run between a read and a write
        with self._lock:
            self.last_read[threading.get_ident()] = self.now
            return self.now

    def sleep(self, seconds):
        with self._lock:
            self.now += seconds
            self.sleeps.append(seconds)
        real_time.sleep(0.001)      # another thread runs while this one sleeps


def _overspent(grants, rate, burst):
    """The grants that found more tokens spent than burst + rate × elapsed (elapsed from the limiter's birth, 0)."""
    grants = sorted(grants)
    return [(spent, t) for spent, t in enumerate(grants, start=1) if spent > burst + rate * t + EPS]


def _acquire_all(vt, limiter, threads, each):
    grants, lock = [], threading.Lock()

    def worker():
        for _ in range(each):
            limiter.acquire()
            with lock:
                grants.append(vt.last_read[threading.get_ident()])

    pool = [threading.Thread(target=worker) for _ in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join(timeout=60)
    return grants


class ThreadsTest(unittest.TestCase):

    def test_l1_eight_threads_share_one_bucket_at_its_pace(self):
        vt = _VirtualTime()
        with mock.patch.object(rate_limiter, "time", vt):
            limiter = RateLimiter(rate=20, burst=20)
            grants = _acquire_all(vt, limiter, threads=8, each=50)

        self.assertEqual(len(grants), 400)
        # 400 tokens at 20 a second, 20 of them up front: the clock ends at 19 s or later.
        self.assertGreaterEqual(vt.now, (400 - 20) / 20 - EPS)
        # And at no instant were more spent than burst + rate × elapsed.
        self.assertEqual(_overspent(grants, rate=20, burst=20), [])
        # Positive control: the check sees an overspend — one more grant at the last instant is one too many.
        self.assertNotEqual(_overspent(grants + [max(grants)], rate=20, burst=20), [])

    def test_l2_control_one_thread_keeps_the_pace_it_had(self):
        vt = _VirtualTime()
        with mock.patch.object(rate_limiter, "time", vt):
            limiter = RateLimiter(rate=20, burst=20)
            grants = _acquire_all(vt, limiter, threads=1, each=50)
            # 20 up front, then one token every 0.05 s.
            self.assertEqual(len(vt.sleeps), 30)
            for seconds in vt.sleeps:
                self.assertAlmostEqual(seconds, 0.05)
            self.assertAlmostEqual(vt.now, 1.5)
            self.assertEqual(_overspent(grants, rate=20, burst=20), [])
            # Half a second idle refills ten tokens: ten immediate grants, then the eleventh waits 0.05 s.
            vt.now += 0.5
            for _ in range(10):
                limiter.acquire()
            self.assertEqual(len(vt.sleeps), 30)
            limiter.acquire()
            self.assertEqual(len(vt.sleeps), 31)
            self.assertAlmostEqual(vt.sleeps[-1], 0.05)

    def test_l3_the_docstring_no_longer_says_not_thread_safe(self):
        source = inspect.getsource(rate_limiter).lower()
        self.assertNotIn("not thread-safe", source)
        doc = (RateLimiter.__doc__ or "").lower()
        self.assertIn("thread-safe", doc)
        self.assertIn("lock", doc)
        # Positive control: the scan reads the module.
        self.assertIn("token-bucket limiter", source)


if __name__ == "__main__":
    unittest.main()
