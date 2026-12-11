"""Acceptance tests for audit claims and history compaction."""

from contextlib import ExitStack, closing
from pathlib import Path
from threading import Thread
import json
import tempfile
import time
import unittest

from journal import PAGE, Conflict, FloorConflict, NotFound, Sink
from service import Handler, Relay, request
from demo import compaction_demo, http_error, local, wait


def http_body(call):
    try:
        call()
    except Exception as error:
        with error:
            return json.load(error)
    raise AssertionError('request unexpectedly succeeded')


LONG = 'x' * 124
TOTAL = 8192
RETAINED = 768


def text(n):
    return f'{LONG}{n:04d}'


def load(sink, count=TOTAL):
    for at in range(1, count + 1, PAGE):
        high = min(at + PAGE, count + 1)
        sink.accept('a', 0, [[n, text(n)] for n in range(at, high)])


def directory_bytes(path):
    total = 0
    for entry in Path(path).parent.iterdir():
        if entry.name.startswith(Path(path).name):
            try:
                total += entry.stat().st_size
            except FileNotFoundError:
                pass
    return total


class Sampler:
    def __init__(self, path):
        self.path = path
        self.peak = directory_bytes(path)
        self.stop = False
        self.thread = Thread(target=self.run)

    def run(self):
        while not self.stop:
            self.peak = max(self.peak, directory_bytes(self.path))
            time.sleep(.001)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.stop = True
        self.thread.join()


class ClaimUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'sink'
        self.sink = Sink(self.path)
        load(self.sink)

    def tearDown(self):
        self.tmp.cleanup()

    def test_claim_limit_and_overlap(self):
        first = self.sink.open_claim(1000, 1064)['id']
        second = self.sink.open_claim(1032, 1096)['id']
        self.assertNotEqual(first, second)
        with self.assertRaises(Conflict):
            self.sink.open_claim(0, 16)
        self.assertEqual(len(self.sink.audit_page(first, 1000)), PAGE)
        self.assertEqual(len(self.sink.audit_page(second, 1032)), PAGE)
        self.sink.close_claim(first)
        third = self.sink.open_claim(0, 16)['id']
        self.assertEqual(self.sink.audit_page(third, 0)[0][0], 1)
        with self.assertRaises(NotFound):
            self.sink.close_claim(first)
        with self.assertRaises(NotFound):
            self.sink.audit_page(first)

    def test_claim_bounds(self):
        with self.assertRaises(ValueError):
            self.sink.open_claim(0, 65)
        with self.assertRaises(ValueError):
            self.sink.open_claim(5, 5)
        with self.assertRaises(Conflict):
            self.sink.open_claim(TOTAL - 10, TOTAL + 10)
        claim = self.sink.open_claim(10, 20)['id']
        with self.assertRaises(ValueError):
            self.sink.audit_page(claim, 5)
        with self.assertRaises(ValueError):
            self.sink.audit_page(claim, 25)
        with self.assertRaises(ValueError):
            self.sink.audit_page(None)

    def test_closing_claim_reclaims_its_compacted_bodies(self):
        claim = self.sink.open_claim(1000, 1064)['id']
        self.sink.compact(4096)
        self.assertEqual(self.sink.audit_page(claim, 1000)[0][0], 1001)
        # Bodies below the floor behind the claim survive compaction.
        self.assertIsNotNone(self.row(1050))
        self.sink.close_claim(claim)
        # Once released they are reclaimed without another compaction.
        self.assertIsNone(self.row(1050))

    def row(self, seq):
        with closing(self.sink.connect()) as db:
            return db.execute('SELECT value FROM events WHERE seq=?', (seq,)).fetchone()

    def test_compact_twice_is_idempotent(self):
        self.assertEqual(self.sink.compact(4000), {'floor': 4000})
        self.assertEqual(self.sink.compact(4000), {'floor': 4000})
        self.assertEqual(self.sink.compact(100), {'floor': 4000})
        with self.assertRaises(Conflict):
            self.sink.compact(TOTAL + 1)
        with self.assertRaises(FloorConflict) as caught:
            self.sink.page(10)
        self.assertEqual(caught.exception.floor, 4000)
        self.assertEqual(self.sink.page(4000)[0][0], 4001)

    def test_compact_keeps_open_claims_and_floor_survives_reopen(self):
        claim = self.sink.open_claim(1000, 1064)['id']
        self.sink.compact(4000)
        rows, at = [], 1000
        while True:
            page = self.sink.audit_page(claim, at)
            if not page:
                break
            rows.extend(page)
            at = page[-1][0]
        self.assertEqual([row[0] for row in rows], list(range(1001, 1065)))
        self.assertEqual(rows[0][1], text(1001))
        sink = Sink(self.path)
        self.assertEqual(sink.compact(4000), {'floor': 4000})
        with self.assertRaises(FloorConflict):
            sink.page(0)
        self.assertEqual(sink.audit_page(claim, 1060)[0][0], 1061)

    def test_replay_retention_rules(self):
        self.sink.compact(8000)
        # Events above the floor keep the old exact-replay rule.
        self.assertEqual(self.sink.accept('a', 0, [[8001, text(8001)]])['head'], TOTAL)
        with self.assertRaises(Conflict):
            self.sink.accept('a', 0, [[8001, 'wrong']])
        # Compacted sequences outside the retained head tail cannot replay.
        with self.assertRaises(Conflict):
            self.sink.accept('a', 0, [[7000, text(7000)]])
        # The last 16 acknowledged events replay exactly, even below the floor.
        self.assertEqual(self.sink.accept('a', 0, [[TOTAL - 4, text(TOTAL - 4)]])['head'], TOTAL)
        with self.assertRaises(Conflict):
            self.sink.accept('a', 0, [[TOTAL - 4, 'wrong']])
        # A batch mixing an unretained sequence with a valid replay is rejected whole.
        with self.assertRaises(Conflict):
            self.sink.accept('a', 0, [[7000, text(7000)], [7001, text(7001)]])
        self.assertEqual(self.sink.page(8000)[0][0], 8001)
        # Appending the next event continues from head.
        self.assertEqual(self.sink.accept('a', 0, [[TOTAL + 1, 'next']])['head'], TOTAL + 1)


class AcceptanceTests(unittest.TestCase):
    def test_real_transport_compaction_demo(self):
        compaction_demo()

    def test_full_compaction_lifecycle(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / 'sink'
            sink = Sink(path)
            load(sink)
            first = sink.open_claim(1000, 1064)['id']
            second = sink.open_claim(1032, 1096)['id']

            # Read a prefix of each claim to simulate an auditor partway through.
            self.assertEqual(sink.audit_page(first, 1000)[0][0], 1001)
            self.assertEqual(sink.audit_page(second, 1096), [])
            sink.audit_page(first, 1032)
            sink.audit_page(second, 1056)

            pre = directory_bytes(path)
            with Sampler(path) as sampler:
                self.assertEqual(sink.compact(4096), {'floor': 4096})
            self.assertLessEqual(sampler.peak - pre, 768 * 1024)
            end = directory_bytes(path)
            retained = 4096 + 64  # statements through 4096 plus the active claim tail
            self.assertLessEqual(end, 512 * 1024 + RETAINED * retained)

            with self.assertRaises(FloorConflict) as caught:
                sink.page(0)
            self.assertEqual(caught.exception.floor, 4096)
            self.assertEqual(sink.page(4096)[0][0], 4097)

            # Both claims still deliver every retained body.
            def drain(claim, at):
                rows = []
                while True:
                    page = sink.audit_page(claim, at)
                    if not page:
                        return rows
                    rows.extend(page)
                    at = page[-1][0]

            self.assertEqual([r[0] for r in drain(first, 1000)], list(range(1001, 1065)))
            self.assertEqual([r[0] for r in drain(second, 1032)], list(range(1033, 1097)))
            self.assertEqual(drain(first, 1000)[0], [1001, text(1001)])

            # Compact the rest and restore from disk in a new process.
            pre = directory_bytes(path)
            with Sampler(path) as sampler:
                self.assertEqual(sink.compact(TOTAL), {'floor': TOTAL})
            self.assertLessEqual(sampler.peak - pre, 768 * 1024)
            end = directory_bytes(path)
            self.assertLessEqual(end, 512 * 1024 + RETAINED * 64)
            sink = Sink(path)
            with self.assertRaises(Conflict):
                sink.open_claim(0, 16)

            # Closing one claim leaves the other readable from its position.
            sink.close_claim(first)
            with self.assertRaises(NotFound):
                sink.audit_page(first, 1032)
            self.assertEqual(sink.audit_page(second, 1056)[0][0], 1057)

            # Exact replay of the last event then append the next.
            self.assertEqual(sink.accept('a', 0, [[TOTAL, text(TOTAL)]])['head'], TOTAL)
            self.assertEqual(sink.accept('a', 0, [[TOTAL + 1, f'new']])['head'], TOTAL + 1)
            self.assertEqual(sink.page(TOTAL)[0], [TOTAL + 1, 'new'])


class ServiceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_http_audit_and_compact(self):
        with ExitStack() as stack:
            sink = stack.enter_context(local(Sink(self.root / 'sink')))
            load(Sink(self.root / 'sink'))
            wait(sink)
            first = request(sink, '/audit/open', {'after': 32, 'through': 96})['id']
            second = request(sink, '/audit/open', {'after': 64, 'through': 128})['id']
            self.assertNotEqual(first, second)
            self.assertEqual(http_error(lambda: request(
                sink, '/audit/open', {'after': 0, 'through': 8})), 409)
            self.assertEqual(http_error(lambda: request(
                sink, '/audit/open', {'after': 0, 'through': 65})), 400)
            page = request(sink, f'/audit/page?id={first}&after=32')
            self.assertEqual([row[0] for row in page], list(range(33, 49)))
            self.assertEqual(request(sink, f'/audit/page?id={second}&after=128'), [])
            self.assertEqual(http_error(lambda: request(
                sink, f'/audit/page?id={first}&after=20')), 400)
            self.assertEqual(http_error(lambda: request(
                sink, f'/audit/page?id=nope&after=0')), 404)

            self.assertEqual(request(sink, '/compact', {'through': 64}), {'floor': 64})
            self.assertEqual(request(sink, '/compact', {'through': 64}), {'floor': 64})
            self.assertEqual(http_error(lambda: request(
                sink, '/compact', {'through': TOTAL + 1})), 409)
            error = http_body(lambda: request(sink, '/page?after=0'))
            self.assertEqual(error, {'error': 'history compacted', 'floor': 64})
            self.assertEqual(http_error(lambda: request(sink, '/page?after=32')), 409)
            self.assertEqual(request(sink, '/audit/page?id=' + second + '&after=64')[0][0], 65)

            self.assertEqual(request(sink, '/audit/close', {'id': first}), {'closed': first})
            self.assertEqual(http_error(lambda: request(
                sink, '/audit/close', {'id': first})), 404)
            self.assertEqual(http_error(lambda: request(
                sink, '/audit/page?id=' + first + '&after=32')), 404)
            self.assertEqual(request(sink, f'/audit/page?id={second}&after=64')[0][0], 65)


if __name__ == '__main__':
    unittest.main()
