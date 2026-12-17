import tempfile
import unittest
from pathlib import Path
from edgestream.frontier import advance, prepare, resume
from edgestream.sink import open_sink
from edgestream.takeover import persist


class FrontierTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.db = open_sink(Path(folder.name) / "sink.db")
        self.addCleanup(self.db.close)
        prepare(self.db)
        persist(self.db, [(0, 0, 0), (1, 1, 0), (4, 0, 1)], 0, "run")

    def test_interleaved(self):
        self.assertEqual(resume(self.db, "run", {0: 1, 1: 0, 2: 0}, 3), {0: 2, 1: 1, 2: 0})

    def test_wrong_topic(self):
        with self.assertRaises(ValueError):
            resume(self.db, "wrong", {0: 1}, 3)

    def test_missing_effect(self):
        self.db.execute("DELETE FROM effects WHERE event_id=0")
        with self.assertRaises(ValueError):
            resume(self.db, "run", {0: 0}, 3)

    def test_offsets_outside_ledger(self):
        for base, end in [(3, 4), (-1, 4), (1, 1)]:
            with self.assertRaises(ValueError):
                resume(self.db, "run", {0: base}, end)

    def test_requires_transaction(self):
        with self.assertRaises(RuntimeError):
            advance(self.db, "run", [(8, 0, 2)])

    def test_atomic_rollback(self):
        for rows in [[(8, 0, 2), (1, 1, 0)], [(8, 0, 2), (16, 0, 4)], [(6, 2, 1)]]:
            with self.assertRaises(ValueError):
                persist(self.db, rows, 1, "run")
            for table in ("attempts", "effects"):
                self.assertEqual(self.db.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 3)
            self.assertEqual(resume(self.db, "run", {0: 0}, 4), {0: 2})

    def test_limit(self):
        self.db.execute("UPDATE frontier SET next_offset=129")
        with self.assertRaises(ValueError):
            resume(self.db, "run", {0: 0}, 300)

    def test_continuation(self):
        persist(self.db, [(8, 0, 2)], 1, "run")
        self.assertEqual(resume(self.db, "run", {0: 2}, 3), {0: 3})
