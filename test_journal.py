from pathlib import Path
import tempfile
import unittest

from demo import main, reserve_demo
from journal import Conflict, PAGE, Sink

ROWS = [[n, f'e{n}'] for n in range(33, 51)]


class RelayTests(unittest.TestCase):
    def test_real_transport_cutover(self):
        main()

    def test_reserved_handoff_demo(self):
        reserve_demo()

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


class ReserveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.sink = Sink(Path(self.tmp.name) / 'sink')

    def tearDown(self):
        self.tmp.cleanup()

    def advance(self, count):
        for at in range(1, count + 1, PAGE):
            rows = [[n, f'e{n}'] for n in range(at, min(at + PAGE, count + 1))]
            self.sink.accept('a', 0, rows)

    def test_reservation_gates_switch_and_survives_reopen(self):
        sink = self.sink
        sink.reserve('b', 0, 32, 50, ROWS)
        self.assertEqual(sink.reserve('b', 0, 32, 50, ROWS),
                         {'expected': 0, 'after': 32, 'through': 50})
        with self.assertRaises(Conflict):
            sink.reserve('b', 0, 33, 50, ROWS[1:])
        with self.assertRaises(Conflict):
            sink.reserve('a', 0, 32, 50, ROWS)
        with self.assertRaises(ValueError):
            sink.reserve('b', 0, 32, 32, [])
        self.advance(16)
        with self.assertRaises(Conflict):
            sink.switch(0, 'b', reserved=True)
        self.assertEqual(sink.checkpoint(), {'relay': 'a', 'epoch': 0, 'head': 16})
        self.advance(32)
        sink = Sink(Path(self.tmp.name) / 'sink')
        self.assertEqual(sink.switch(0, 'b', reserved=True), {'relay': 'b', 'epoch': 1, 'head': 32})
        held = sink.inspect('b')
        self.assertEqual((held['head'], held['reservation']['through']), (32, 50))
        with self.assertRaises(Conflict):
            sink.accept('a', 0, [[33, 'e33']])

    def test_reserved_switch_only_advances_epoch_and_keeps_standby(self):
        sink = self.sink
        sink.reserve('b', 0, 0, 2, [[1, 'e1'], [2, 'e2']])
        # Switching to the relay that already owns delivery is a no-op.
        self.assertEqual(sink.switch(0, 'a'), {'relay': 'a', 'epoch': 0, 'head': 0})
        self.assertEqual(sink.switch(0, 'b', reserved=True),
                         {'relay': 'b', 'epoch': 1, 'head': 0})
        # The reservation is kept but nothing is acknowledged by the switch.
        self.assertEqual(sink.inspect('b')['reservation']['through'], 2)
        self.assertEqual(sink.checkpoint(), {'relay': 'b', 'epoch': 1, 'head': 0})
        self.assertEqual(sink.accept('b', 1, [[1, 'e1'], [2, 'e2']]), {'head': 2})
        self.assertEqual(sink.page(0), [[1, 'e1'], [2, 'e2']])
        # The old primary becomes a standby for the new generation.
        self.assertEqual(sink.reserve('a', 1, 2, 4, [[3, 'e3'], [4, 'e4']]),
                         {'expected': 1, 'after': 2, 'through': 4})

    def test_stale_generation_and_switch_clear_other_standbys(self):
        sink = self.sink
        sink.reserve('b', 0, 0, 1, [[1, 'e1']])
        self.assertIsNotNone(sink.inspect('b')['reservation'])
        with self.assertRaises(Conflict):
            sink.reserve('b', 1, 0, 1, [[1, 'e1']])
        sink.switch(0, 'b')
        self.assertIsNone(sink.inspect('b')['reservation'])
        self.assertIsNone(sink.inspect('a')['reservation'])
        with self.assertRaises(Conflict):
            sink.reserve('a', 0, 0, 1, [[1, 'e1']])
        self.assertEqual(sink.reserve('a', 1, 0, 1, [[1, 'e1']]),
                         {'expected': 1, 'after': 0, 'through': 1})

    def test_failed_switch_leaves_reservation_and_checkpoint_untouched(self):
        sink = self.sink
        sink.reserve('b', 0, 2, 4, [[3, 'e3'], [4, 'e4']])
        with self.assertRaises(Conflict):
            sink.switch(0, 'b', reserved=True)
        self.assertEqual(sink.checkpoint(), {'relay': 'a', 'epoch': 0, 'head': 0})
        self.assertEqual(sink.inspect('b')['reservation']['through'], 4)
        with self.assertRaises(Conflict):
            sink.switch(9, 'b', reserved=True)
        self.assertEqual(sink.inspect('b')['reservation']['after'], 2)
