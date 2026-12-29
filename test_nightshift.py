import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from demo import scenario
from nightshift import LeaseLost, Queue


class QueueTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "tasks.db"
        self.now = 100
        self.queue = Queue(self.path, clock=lambda: self.now)

    def test_schedule_fifo_and_persistence(self):
        first = self.queue.enqueue("later", {}, delay=4)
        second = self.queue.enqueue("now", {})
        third = self.queue.enqueue("also-now", {})
        recovered = Queue(self.path, clock=lambda: self.now)
        self.assertEqual(recovered.claim("a").job_id, second)
        self.assertEqual(recovered.claim("b").job_id, third)
        self.assertIsNone(self.queue.claim("c"))
        self.now += 4
        self.assertEqual(recovered.claim("c").job_id, first)

    def test_conflicting_duplicate(self):
        key = self.queue.enqueue("render", {"a": 1, "b": 2})
        self.assertEqual(self.queue.enqueue("render", {"b": 2, "a": 1}), key)
        with self.assertRaises(ValueError):
            self.queue.enqueue("render", {"a": 7})
        self.assertEqual(len(self.queue.snapshot(key)["events"]), 1)

    def test_eight_competing_writers_get_one_claim(self):
        start = Barrier(8)

        def compete(i):
            start.wait(timeout=5)
            key = self.queue.enqueue("shared", {"a": 1})
            return key, self.queue.claim(str(i))

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(compete, range(8)))
        self.assertEqual(len(set(k for k, _ in results)), 1)
        self.assertEqual(sum(c is not None for _, c in results), 1)
        self.assertEqual(len(self.queue.snapshot(results[0][0])["events"]), 2)

    def test_old_claim_cannot_settle_even_with_same_worker_name(self):
        self.queue.enqueue("a", {})
        first = self.queue.claim("Koi", lease=4)
        self.now += 4
        with self.assertRaises(LeaseLost):
            self.queue.complete(first)
        next_claim = self.queue.claim("Koi")
        with self.assertRaises(LeaseLost):
            self.queue.fail(first, "late")
        with self.assertRaises(LeaseLost):
            self.queue.extend(first)
        self.queue.complete(next_claim)
        with self.assertRaises(LeaseLost):
            self.queue.complete(next_claim)

    def test_crash_exhausts_budget(self):
        job = self.queue.enqueue("a", {}, max_attempts=1)
        self.queue.claim("Koi", lease=10)
        self.now += 10
        self.assertEqual(self.queue.reap(), 1)
        self.assertIsNone(self.queue.claim("Lynx"))
        self.assertEqual(self.queue.snapshot(job)["state"], "dead")
        self.assertEqual(self.queue.reap(), 0)

    def test_backoff_caps_at_five_minutes(self):
        job = self.queue.enqueue("a", {}, max_attempts=13)
        for attempt in range(1, 13):
            claim = self.queue.claim("alpha")
            self.queue.fail(claim, "busy")
            self.assertIsNone(self.queue.claim("alpha"))
            self.now += min(2 ** (attempt - 1), 300)
        self.queue.fail(self.queue.claim("alpha"), "last failure")
        self.assertEqual(self.queue.snapshot(job)["state"], "dead")

    def test_failed_event_write_rolls_back_claim(self):
        job = self.queue.enqueue("a", {})
        db = sqlite3.connect(self.path)
        self.addCleanup(db.close)
        db.executescript("""CREATE TRIGGER stop_event BEFORE INSERT ON events
                            BEGIN SELECT RAISE(ABORT, 'full'); END;""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.queue.claim("Koi")
        row = self.queue.snapshot(job)
        self.assertEqual((row["state"], row["attempts"]), ("ready", 0))

    def test_demos(self):
        for mode, expected in [("recovery","done"),("retry","dead"),("renew","done")]:
            self.assertEqual(scenario(mode)[-1]["state"], expected)

    def test_rejects_invalid_duration_key_and_limit(self):
        for delay in [-1, float("nan"), float("inf")]:
            with self.assertRaises(ValueError):
                self.queue.enqueue("a", {}, delay=delay)
        with self.assertRaises(ValueError):
            self.queue.enqueue("", {})
        with self.assertRaises(ValueError):
            self.queue.enqueue("a", {}, max_attempts=0)


if __name__ == "__main__":
    unittest.main()
