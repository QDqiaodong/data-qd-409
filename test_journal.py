from pathlib import Path
import tempfile
import unittest

from demo import main
from journal import Conflict, Sink


class RelayTests(unittest.TestCase):
    def test_real_transport_cutover(self):
        main()

    def test_replay_conflict_gap_and_exact_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            sink = Sink(Path(tmp) / 'sink')
            self.assertEqual(sink.accept('a', 0, [[1, 'one']]), {'head': 1})
            self.assertEqual(sink.accept('a', 0, [[1, 'one'], [2, 'two']]), {'head': 2})
            with self.assertRaises(Conflict):
                sink.accept('a', 0, [[2, 'altered'], [3, 'three']])
            with self.assertRaises(Conflict):
                sink.accept('a', 0, [[4, 'gap']])
            self.assertEqual(sink.page(0), [[1, 'one'], [2, 'two']])

    def test_reopen_persists_epoch_and_cursor(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'sink'
            sink = Sink(path)
            sink.accept('a', 0, [[1, 'one']])
            sink.switch(0, 'b')
            sink = Sink(path)
            self.assertEqual(sink.checkpoint(), {'relay': 'b', 'epoch': 1, 'head': 1})
            with self.assertRaises(Conflict):
                sink.accept('a', 0, [[2, 'old']])
            self.assertEqual(sink.accept('b', 1, [[2, 'two']]), {'head': 2})
