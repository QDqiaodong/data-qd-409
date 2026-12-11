"""Acceptance tests for offline-archive reconciliation."""

import io
import json
import os
import struct
import sys
import tempfile
import threading
import zlib
from pathlib import Path
import unittest

from journal import (ARCHIVE_BODY, ARCHIVE_MAX_SEQ, Conflict, PAGE,
                     RECONCILE_MAX, Sink)

MAGIC = b'QD4\x01'


# --- archive construction -------------------------------------------------

def record(value):
    raw = value.encode('utf-8')
    return struct.pack('>H', len(raw)) + raw


def block(first, values, crc=None):
    area = b''.join(record(value) for value in values)
    sum_ = zlib.crc32(area) & 0xffffffff if crc is None else crc
    return (struct.pack('>QHI', first, len(values), len(area)) + area
            + struct.pack('>I', sum_))


def archive(*blocks):
    return MAGIC + b''.join(blocks)


def stream(data):
    return io.BytesIO(data)


class ShortReads:
    """A forward-only stream that never returns more than ``step`` bytes."""

    def __init__(self, data, step=3):
        self.data, self.at, self.step = data, 0, step

    def read(self, size):
        if self.at >= len(self.data):
            return b''
        take = min(size, self.step, len(self.data) - self.at)
        chunk = self.data[self.at:self.at + take]
        self.at += take
        return chunk


# --- fixtures -------------------------------------------------------------

def fill(sink, count, make=lambda n: f'v{n}', relay='a', epoch=0):
    at = 1
    while at <= count:
        high = min(at + PAGE, count + 1)
        sink.accept(relay, epoch, [[n, make(n)] for n in range(at, high)])
        at = high


def bulk_fill(sink, count, make=lambda n: f'v{n}'):
    """Load many bodies straight into the sink tables (test speed only)."""
    from contextlib import closing
    with closing(sink.connect()) as db, db:
        db.executemany('INSERT INTO events(seq,value) VALUES(?,?)',
                       ((n, make(n)) for n in range(1, count + 1)))
        db.execute("UPDATE meta SET value=? WHERE key='pub_head'", (count,))


def load_and_reclaim(tmp, count=50, floor=30):
    sink = Sink(Path(tmp) / 'sink')
    fill(sink, count)
    sink.compact(floor)
    return sink


def golden(count):
    return [[n, f'v{n}'] for n in range(1, count + 1)]


def parse(output):
    return [json.loads(line) for line in output.getvalue().decode('utf-8').splitlines()]


# --- tests ----------------------------------------------------------------

class ReconcileBasics(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_compacted_region_is_rebuilt_from_archive(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        before = sink.checkpoint()
        output = io.BytesIO()
        result = sink.reconcile(
            stream(archive(block(1, [f'v{n}' for n in range(1, 31)]),
                           block(31, [f'v{n}' for n in range(31, 51)]))),
            0, 50, output)
        self.assertEqual(result, {'rows': 50, 'head': 50, 'floor': 30})
        self.assertEqual(parse(output), golden(50))
        # Reconciliation never moves progress, paging or the floor.
        self.assertEqual(sink.checkpoint(), before)
        self.assertEqual(sink.compact(30), {'floor': 30})

    def test_archive_may_omit_ordinary_sequences(self):
        # Above the floor the receipt is authoritative; the archive is optional.
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        output = io.BytesIO()
        result = sink.reconcile(
            stream(archive(block(1, [f'v{n}' for n in range(1, 31)]))),
            0, 50, output)
        self.assertEqual(result['rows'], 50)
        self.assertEqual(parse(output), golden(50))

    def test_archive_bodies_never_required_above_floor(self):
        sink = Sink(Path(self.tmp.name) / 'fresh')
        fill(sink, 20)
        output = io.BytesIO()
        result = sink.reconcile(stream(archive()), 0, 20, output)
        self.assertEqual(result, {'rows': 20, 'head': 20, 'floor': 0})
        self.assertEqual(parse(output), golden(20))

    def test_sub_range_and_above_floor_value_agreement(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        output = io.BytesIO()
        # (20, 35]: 21..30 are reclaimed (archive required), 31..35 are ordinary.
        # A matching overlap above the floor is fine.
        result = sink.reconcile(stream(archive(block(21, [f'v{n}' for n in range(21, 36)]))),
                                20, 35, output)
        self.assertEqual(result['rows'], 15)
        self.assertEqual(parse(output), [[n, f'v{n}'] for n in range(21, 36)])

    def test_missing_reclaimed_sequence(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        output = io.BytesIO()
        # Archive starts at 2, so the reclaimed sequence 1 is missing.
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(block(2, [f'v{n}' for n in range(2, 51)]))),
                           0, 50, output)
        self.assertEqual(str(caught.exception), 'missing:1')
        self.assertEqual(output.getvalue(), b'')

    def test_smallest_error_wins(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        vals = [f'v{n}' for n in range(1, 51)]
        bad = list(vals)
        bad[4] = 'bad-5'
        bad2 = list(vals)
        bad2[1] = 'bad-2'
        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(block(1, bad), block(1, bad2))), 0, 50, output)
        self.assertEqual(str(caught.exception), 'mismatch:2')
        self.assertEqual(output.getvalue(), b'')

    def test_unconfirmed_is_checked_before_reading_archive(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)

        class Explodes:
            def read(self, size):
                raise AssertionError('archive was read')

        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(Explodes(), 0, 51, output)
        self.assertEqual(str(caught.exception), 'unconfirmed')
        self.assertEqual(output.getvalue(), b'')


class ReconcileArchiveRules(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_bad_crc_overlap_is_ignored_and_later_good_block_completes(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        truth = [f'v{n}' for n in range(1, 51)]
        opposite = list(truth)
        opposite[-1] = 'opposite-50'
        output = io.BytesIO()
        # A CRC-damaged block asserts a contradictory last body; it cannot
        # testify.  A later good block covers the reclaimed region fully.
        result = sink.reconcile(
            stream(archive(block(1, opposite, crc=0xDEADBEEF),
                           block(1, truth[:30]),
                           block(1, truth[:30]))),
            0, 50, output)
        self.assertEqual(result['rows'], 50)
        self.assertEqual(parse(output)[-1], [50, 'v50'])

    def test_crc_correct_conflict_at_last_row_rejects_with_no_output(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        truth = [f'v{n}' for n in range(1, 31)]
        opposite = list(truth)
        opposite[-1] = 'contradiction-50'  # conflict on the final interval row
        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(block(1, truth), block(1, opposite))),
                           0, 50, output)
        self.assertEqual(str(caught.exception), 'mismatch:30')
        self.assertEqual(output.getvalue(), b'')

    def test_conflict_above_floor_rejects(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        tampered = [f'v{n}' for n in range(31, 51)]
        tampered[0] = 'different'
        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(
                stream(archive(block(1, [f'v{n}' for n in range(1, 31)]),
                               block(31, tampered))),
                0, 50, output)
        self.assertEqual(str(caught.exception), 'mismatch:31')
        self.assertEqual(output.getvalue(), b'')

    def test_out_of_order_and_overlapping_blocks(self):
        sink = load_and_reclaim(self.tmp.name, 60, 40)
        values = [f'v{n}' for n in range(1, 61)]
        output = io.BytesIO()
        result = sink.reconcile(
            stream(archive(block(41, values[40:]),
                           block(1, values[:20]),
                           block(1, values[:30]),
                           block(21, values[20:50]))),
            0, 60, output)
        self.assertEqual(result['rows'], 60)
        self.assertEqual(parse(output), [[n, f'v{n}'] for n in range(1, 61)])

    def test_blocks_outside_the_interval_are_ignored(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        output = io.BytesIO()
        result = sink.reconcile(
            stream(archive(block(1, ['x'] * 20),           # wholly before interval
                           block(51, ['y'] * 10),          # wholly after through
                           block(1, [f'v{n}' for n in range(1, 51)]))),
            20, 50, output)
        self.assertEqual(result['rows'], 30)
        self.assertEqual(parse(output), [[n, f'v{n}'] for n in range(21, 51)])

    def test_record_level_fault_disqualifies_block_only(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        # Declared two records but the area holds one: the block cannot testify.
        area = record('v1')
        malformed = (struct.pack('>QHI', 1, 2, len(area)) + area
                     + struct.pack('>I', zlib.crc32(area) & 0xffffffff))
        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(malformed)), 0, 50, output)
        self.assertEqual(str(caught.exception), 'missing:1')

    def test_invalid_utf8_disqualifies_block(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        area = struct.pack('>H', 1) + b'\xff'
        malformed = (struct.pack('>QHI', 1, 1, len(area)) + area
                     + struct.pack('>I', zlib.crc32(area) & 0xffffffff))
        output = io.BytesIO()
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(malformed)), 0, 50, output)
        self.assertEqual(str(caught.exception), 'missing:1')

    def test_short_reads_are_tolerated(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        data = archive(block(1, [f'v{n}' for n in range(1, 31)]),
                       block(31, [f'v{n}' for n in range(31, 51)]))
        output = io.BytesIO()
        result = sink.reconcile(ShortReads(data, step=1), 0, 50, output)
        self.assertEqual(result['rows'], 50)

    def test_range_bounds(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        for after, through in [(0, 0), (5, 5), (0, RECONCILE_MAX + 1),
                               (-1, 10), (0, 'x')]:
            with self.assertRaises(ValueError):
                sink.reconcile(stream(archive()), after, through, io.BytesIO())

    def test_structural_faults_raise_value_error(self):
        sink = load_and_reclaim(self.tmp.name, 50, 30)
        good = block(1, [f'v{n}' for n in range(1, 51)])
        cases = {
            'magic': b'BAD!' + good,
            'empty': b'',
            'short magic': b'QD4',
            'partial header': MAGIC + struct.pack('>QH', 1, 1),
            'zero count': MAGIC + struct.pack('>QHI', 1, 0, 0),
            'count too large': MAGIC + struct.pack('>QHI', 1, 1025, 0),
            'body too large': MAGIC + struct.pack('>QHI', 1, 1, ARCHIVE_BODY + 1),
            'zero first': MAGIC + struct.pack('>QHI', 0, 1, 0),
            'overflow': MAGIC + struct.pack('>QHI', ARCHIVE_MAX_SEQ, 2, 0),
            'truncated body': MAGIC + struct.pack('>QHI', 1, 1, 10) + b'ab',
            'truncated crc': MAGIC + struct.pack('>QHI', 1, 1, 2) + b'\x00\x01' + b'\x00',
            'too many blocks': MAGIC + b''.join(block(1, ['x']) for _ in range(129)),
        }
        for name, data in cases.items():
            output = io.BytesIO()
            with self.assertRaises(ValueError, msg=name) as caught:
                sink.reconcile(stream(data), 0, 50, output)
            self.assertNotIsInstance(caught.exception, Conflict, name), \
                self.assertEqual(output.getvalue(), b'')


class ReconcileConcurrency(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_archive_delay_does_not_block_new_confirmations_or_shift_snapshot(self):
        sink = load_and_reclaim(self.tmp.name, 10, 0)
        before = sink.checkpoint()
        release = threading.Event()
        entered = threading.Event()

        class Gated:
            def __init__(self, data):
                self.inner = io.BytesIO(data)
                self.first = True

            def read(self, size):
                if self.first:
                    self.first = False
                    entered.set()
                    assert release.wait(5), 'archive gate never released'
                return self.inner.read(size)

        data = archive(block(1, [f'v{n}' for n in range(1, 11)]))
        outcome = {}

        def run():
            output = io.BytesIO()
            try:
                outcome['result'] = sink.reconcile(Gated(data), 0, 10, output)
                outcome['rows'] = parse(output)
            except BaseException as error:  # pragma: no cover - surfaced below
                outcome['error'] = error

        worker = threading.Thread(target=run)
        worker.start()
        self.assertTrue(entered.wait(5), 'reconcile never began reading')
        # A new event is confirmed normally while the archive is stalled.
        self.assertEqual(sink.accept('a', 0, [[11, 'v11']]), {'head': 11})
        self.assertEqual(sink.checkpoint(), {'relay': 'a', 'epoch': 0, 'head': 11})
        release.set()
        worker.join(5)
        self.assertNotIn('error', outcome, outcome.get('error'))
        # The snapshot stays at the state captured before the first read.
        self.assertEqual(outcome['result'], {'rows': 10, 'head': 10, 'floor': 0})
        self.assertEqual(outcome['rows'], golden(10))
        self.assertNotEqual(before['head'], 11)


class ReconcileRetention(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_retained_audit_copy_is_not_evidence(self):
        # Claims and the replay tail keep compacted bodies on the sink, but
        # reconciliation must ignore them: only the archive may testify below
        # the floor.  A claim keeps 25..35 and the newest 16 survive the
        # replay tail, all physically present yet out of bounds for evidence.
        sink = Sink(Path(self.tmp.name) / 'sink')
        fill(sink, 50)
        claim = sink.open_claim(25, 35)['id']
        sink.compact(40)
        # Below the floor, a conflicting archive body is authoritative even
        # though the retained copy says otherwise.
        archived = [('archived-30' if n == 30 else f'v{n}') for n in range(21, 41)]
        output = io.BytesIO()
        result = sink.reconcile(stream(archive(block(21, archived))), 20, 40, output)
        self.assertEqual(result, {'rows': 20, 'head': 50, 'floor': 40})
        self.assertEqual(parse(output), [[n, archived[n - 21]] for n in range(21, 41)])
        self.assertEqual(parse(output)[9], [30, 'archived-30'])
        # The retained audit copy still reads its original body.
        self.assertEqual(sink.audit_page(claim, 29)[0], [30, 'v30'])
        # And a missing reclaimed body is missing, not backfilled from the copy.
        with self.assertRaises(Conflict) as caught:
            sink.reconcile(stream(archive(block(36, [f'v{n}' for n in range(36, 41)]))),
                           20, 40, io.BytesIO())
        self.assertEqual(str(caught.exception), 'missing:21')


class ReconcileScale(unittest.TestCase):
    """Interval bodies exceed 30 MiB; output and peak RSS are checked."""

    def test_thirty_mib_shuffled_overlap_and_peak_rss(self):
        if not sys.platform.startswith('linux'):
            self.skipTest('peak RSS is measured via /proc')
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)

        # 4-byte UTF-8 characters: 128 characters = 512 raw bytes per body.
        unit = '\U0001F600'
        def body(n):
            return f'{n:05d}' + unit * (128 - 5)

        count = 65536
        sink = Sink(root / 'sink')
        bulk_fill(sink, count, make=body)
        sink.compact(count)

        # Build the archive on disk, block by block, in a shuffled order with
        # duplicated overlapping blocks.  Bodies are regenerated, never held.
        records_per_block = 1024
        path = root / 'archive.bin'
        starts = list(range(1, count + 1, records_per_block))
        order = starts[::2] + starts[1::2]
        order = order[1::2] + order[::2]          # shuffled
        order = order + order[:4]                  # overlapping duplicates
        with open(path, 'wb') as handle:
            handle.write(MAGIC)
            for first in order:
                values = [body(n) for n in range(first, min(first + records_per_block,
                                                            count + 1))]
                area = b''.join(record(v) for v in values)
                handle.write(struct.pack('>QHI', first, len(values), len(area)))
                handle.write(area)
                handle.write(struct.pack('>I', zlib.crc32(area) & 0xffffffff))
        self.assertGreater(path.stat().st_size, 30 * 1024 * 1024)

        def vm_hwm():
            with open('/proc/self/status') as status:
                for line in status:
                    if line.startswith('VmHWM:'):
                        return int(line.split()[1]) * 1024
            return 0

        baseline = vm_hwm()
        out_path = root / 'out.jsonl'
        with open(path, 'rb') as source, open(out_path, 'wb') as output:
            result = sink.reconcile(source, 0, count, output)
        growth = vm_hwm() - baseline
        self.assertLessEqual(growth, 24 * 1024 * 1024)

        self.assertEqual(result, {'rows': count, 'head': count, 'floor': count})
        with open(out_path, 'rb') as produced:
            seen = 0
            for line in produced:
                seq, value = json.loads(line)
                seen += 1
                self.assertEqual(value, body(seq))
            self.assertEqual(seen, count)


if __name__ == '__main__':
    unittest.main()
