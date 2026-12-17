import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from edgestream.sink import open_sink, read_rows, record


class DurableSinkTest(unittest.TestCase):
    def test_only_matching_replay_is_suppressed(self):
        original = (5, "post_created", "community-1", 0, 5, 123, 456, .001)
        replay = (*original[:6], 789, .002)
        conflict = (5, "notification_queued", *replay[2:])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sink.sqlite3"
            with closing(open_sink(path)) as db:
                record(db, original, 1)
            with closing(open_sink(path)) as db:
                record(db, replay, 2)
                with self.assertRaisesRegex(ValueError, "Conflicting record"):
                    record(db, conflict, 2)
            self.assertEqual(len(read_rows(path, "effects")), 1)
            self.assertEqual([row["applied"] for row in read_rows(path, "attempts")], [1, 0])
