import sqlite3
import tempfile
import unittest
from pathlib import Path

from edgestream.sink import open_sink
from edgestream.takeover import budget, persist, trial, verify


class CommitTests(unittest.TestCase):
    def test_control_arms(self):
        self.assertEqual([budget(p, 1000, 0) for p in ("sync","batch","adaptive")], [1,64,128])

    def test_tail(self):
        self.assertEqual(budget("adaptive", 64, 0), 16)
        self.assertEqual(budget("adaptive", 65, 0), 32)

    def test_pressure(self):
        self.assertEqual(budget("adaptive", 512, 24.9), 128)
        self.assertEqual(budget("adaptive", 512, 25), 16)

    def test_cap(self):
        for mode in ("sync","batch","adaptive"):
            for remaining in range(1, 1025):
                self.assertTrue(1 <= budget(mode, remaining, 0) <= min(128, remaining))

    def test_invalid(self):
        for remaining, delay in [(0,0),(1,-1)]:
            with self.assertRaises(ValueError):
                budget("adaptive", remaining, delay)

    def test_invalid_experiment(self):
        for count, cutoff in [(3,1), (12,6), (8,0)]:
            with self.assertRaises(ValueError):
                trial("", None, "adaptive", cutoff, count)

    def test_missing_partition(self):
        with self.assertRaisesRegex(ValueError, "Incomplete offsets"):
            verify(None, 4, {0:1,1:1,2:1})


class AuditTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = open_sink(Path(folder.name) / "sink.db")
        self.addCleanup(self.db.close)

    def test_takeover(self):
        persist(self.db, [(0,0,0),(1,1,0)], 0)
        persist(self.db, [(1,1,0),(4,0,1)], 1)
        self.assertEqual(self.db.execute("SELECT worker,applied FROM attempts ORDER BY seq").fetchall(),
                         [(0,1),(0,1),(1,0),(1,1)])

    def test_invalid_partition(self):
        for row in [(4,4,0),(-1,-1,0),(-4,0,-1),(1,0,0)]:
            with self.assertRaises(ValueError):
                persist(self.db,[row],0)

    def test_bad_tail_rolls_back_effect_and_audit(self):
        with self.assertRaises(ValueError):
            persist(self.db, [(1,1,0),(2,0,0)], 0)
        for table in ("attempts","effects"):
            self.assertEqual(self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0)

    def test_corrupt_identity(self):
        persist(self.db, [(1,1,0)], 0)
        with self.db:
            self.db.execute("UPDATE effects SET partition=2")
        with self.assertRaises(ValueError):
            persist(self.db, [(1,1,0)], 1)

    def test_audit_failure(self):
        with self.assertRaises(sqlite3.IntegrityError):
            persist(self.db, [(1,1,0)], None)
        self.assertIsNone(self.db.execute("SELECT 1 FROM effects").fetchone())
