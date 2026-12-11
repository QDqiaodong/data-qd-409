"""Tests for online source-database migration (``--move-to`` / source-move API)."""

import http.client
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
from urllib.error import HTTPError

from journal import Conflict, Source, SourceMove
from service import request
from demo import local


def wait_original_ready(address, timeout=15):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        last = request(address, '/source-move')
        if last == {'active': 'original', 'ready': True}:
            return
        time.sleep(0.02)
    raise AssertionError(f'migration never became ready: {last}')


def http_status(call):
    try:
        call()
    except HTTPError as error:
        return error.code
    raise AssertionError('request unexpectedly succeeded')


class SourceMoveReplicationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.orig_path = self.root / 'original.sqlite'
        self.target_path = self.root / 'target.sqlite'
        self.original = Source(self.orig_path)
        self.values = [f'move-sample-{n:02d}-' + ('q' * 8) for n in range(35)]
        self.range1 = self.original.scan('round-one', self.values)
        self.range2 = self.original.scan(
            'round-two', [f'second-{n}' for n in range(17)])
        for n in range(64):
            self.original.append(f'legacy-{n:03d}')
        self.original.acknowledge('verifier', 0, [[1, self.values[0]]])
        self.original.acknowledge('verifier', 0, [[3, self.values[2]]])

    def tearDown(self):
        self.tmp.cleanup()

    def test_initial_migration_copies_every_serving_table(self):
        move = SourceMove(self.orig_path, self.target_path)
        try:
            wait_ready = None
            end = time.monotonic() + 15
            while time.monotonic() < end:
                if move.move_status() == {'active': 'original', 'ready': True}:
                    break
                time.sleep(0.02)
            else:
                raise AssertionError('migration never became ready')
            self.assertEqual(move.move_status(),
                             {'active': 'original', 'ready': True})
            target = Source(self.target_path)
            with closing(target.connect()) as db:
                events = db.execute('SELECT count(*), coalesce(max(seq),0) '
                                   'FROM events').fetchone()
                scans = db.execute('SELECT count(*) FROM scans').fetchone()[0]
                acks = db.execute('SELECT count(*) FROM scan_acks').fetchone()[0]
            self.assertEqual(events, (35 + 17 + 64, 116))
            self.assertEqual(scans, 2)
            self.assertEqual(acks, 2)
            # The ack filter semantics survive in the replica: both acked
            # sequences (1 and 3) are suppressed and seq 2 keeps its body.
            page = target.page(0, relay='verifier', epoch=0)
            page_seqs = [row[0] for row in page]
            self.assertNotIn(1, page_seqs)
            self.assertNotIn(3, page_seqs)
            self.assertEqual(page[0], [2, self.values[1]])
        finally:
            move.close()

    def test_missing_ack_blocks_completeness_even_with_identical_events(self):
        replica = Source(self.target_path)
        with closing(self.original.connect()) as src, closing(replica.connect()) as dst:
            dst.executemany('INSERT INTO events(seq,value) VALUES(?,?)',
                           src.execute('SELECT seq,value FROM events ORDER BY seq').fetchall())
            dst.executemany('INSERT INTO scans(scan_id,first,last,payload) VALUES(?,?,?,?)',
                            src.execute('SELECT scan_id,first,last,payload FROM scans').fetchall())
            dst.commit()
        move = SourceMove.__new__(SourceMove)
        move.original = self.original
        self.assertFalse(move._verify_complete(replica))
        with closing(replica.connect()) as dst:
            self.assertEqual(dst.execute('SELECT count(*) FROM scan_acks').fetchone()[0], 0)
        with closing(self.original.connect()) as src, closing(replica.connect()) as dst:
            dst.executemany('INSERT OR IGNORE INTO scan_acks(relay,epoch,seq) VALUES(?,?,?)',
                            src.execute('SELECT relay,epoch,seq FROM scan_acks').fetchall())
            dst.commit()
        self.assertTrue(move._verify_complete(replica))

    def test_activate_cutover_is_idempotent_and_continues_numbering(self):
        move = SourceMove(self.orig_path, self.target_path)
        try:
            end = time.monotonic() + 15
            while time.monotonic() < end:
                if move.move_status()['ready']:
                    break
                time.sleep(0.02)
            self.assertEqual(move.activate_move(),
                             {'active': 'target', 'ready': True})
            self.assertEqual(move.activate_move(),
                             {'active': 'target', 'ready': True})
            self.assertEqual(move.move_status(),
                             {'active': 'target', 'ready': True})
            seq = move.append('after-cutover')
            self.assertEqual(seq, 117)
            self.assertEqual(move.page(116), [[117, 'after-cutover']])
            # Original round retry/conflict semantics now run against target.
            self.assertEqual(move.scan('round-one', list(self.values)), self.range1)
            changed = list(self.values)
            changed[4] = changed[4] + '!'
            with self.assertRaises(Conflict):
                move.scan('round-one', changed)
        finally:
            move.close()

    def test_same_pair_reopen_resumes_and_then_follows_marker(self):
        move = SourceMove(self.orig_path, self.target_path)
        try:
            end = time.monotonic() + 15
            while time.monotonic() < end:
                if move.move_status()['ready']:
                    break
                time.sleep(0.02)
            move.append('written-before-close')
            end = time.monotonic() + 15
            while time.monotonic() < end:
                if move.move_status()['ready']:
                    break
                time.sleep(0.02)
        finally:
            move.close()
        # Reopen before any activation: still original and migration resumes.
        move2 = SourceMove(self.orig_path, self.target_path)
        try:
            self.assertEqual(move2.active, 'original')
            end = time.monotonic() + 15
            while time.monotonic() < end:
                if move2.move_status() == {'active': 'original', 'ready': True}:
                    break
                time.sleep(0.02)
            self.assertEqual(move2.page(116)[0],
                             [117, 'written-before-close'])
            self.assertEqual(move2.activate_move(),
                             {'active': 'target', 'ready': True})
        finally:
            move2.close()
        # Reopen the same pair after the committed cutover: target is active.
        move3 = SourceMove(self.orig_path, self.target_path)
        try:
            self.assertEqual(move3.active, 'target')
            self.assertEqual(move3.move_status(),
                             {'active': 'target', 'ready': True})
            self.assertEqual(move3.page(116)[0],
                             [117, 'written-before-close'])
            self.assertEqual(move3.append('another'), 118)
        finally:
            move3.close()
        # A plain Source opened on the target path alone is fully functional.
        only = Source(self.target_path)
        self.assertEqual(only.page(117), [[118, 'another']])
        self.assertEqual(only.scan('round-one', list(self.values)), self.range1)

    def test_same_path_rejected(self):
        with self.assertRaises(ValueError):
            SourceMove(self.orig_path, self.orig_path)


class SourceMoveHttpTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.orig_path = self.root / 'source.sqlite'
        self.target_dir = self.root / 'target'
        self.target_path = self.target_dir / 'target.sqlite'
        self.target_dir.mkdir()
        self.stack = ExitStack()
        self.address = self.stack.enter_context(
            local(SourceMove(self.orig_path, self.target_path)))

    def tearDown(self):
        self.stack.close()
        for path in (self.target_path, self.target_dir):
            try:
                os.chmod(path, 0o755)
            except OSError:
                pass
        self.tmp.cleanup()

    def raw_post(self, path, body, headers=None):
        host, port = self.address.split(':')
        conn = http.client.HTTPConnection(host, int(port), timeout=10)
        try:
            conn.request('POST', path, body=body,
                         headers=headers or {'Content-Type': 'application/json'})
            response = conn.getresponse()
            data = response.read()
            try:
                return response.status, json.loads(data)
            except json.JSONDecodeError:
                return response.status, data.decode()
        finally:
            conn.close()

    def test_status_activate_and_serving_surface(self):
        # The fresh pair has no events yet, so the empty replica is complete.
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'original', 'ready': True})
        self.assertEqual(request(self.address, '/append', {'value': 'one'})['seq'], 1)
        wait_original_ready(self.address)
        self.assertEqual(request(self.address, '/source-move/activate', {}),
                         {'active': 'target', 'ready': True})
        self.assertEqual(request(self.address, '/source-move/activate', {}),
                         {'active': 'target', 'ready': True})
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'target', 'ready': True})
        self.assertEqual(request(self.address, '/append', {'value': 'two'})['seq'], 2)
        self.assertEqual(request(self.address, '/page?after=0'),
                         [[1, 'one'], [2, 'two']])
        # Scan and ack interfaces keep working through the move backend.
        values = [f'http-round-{n}' for n in range(17)]
        self.assertEqual(request(self.address, '/scan',
                                 {'scanId': 'http-round', 'values': values}),
                         {'first': 3, 'last': 19})
        self.assertEqual(request(self.address, '/scan/ack',
                                 {'relay': 'r', 'epoch': 0,
                                  'rows': [[3, values[0]]]}), {'acked': 1})
        # Seq 3 is suppressed for (r, 0); with after=2 the first row is seq 4.
        self.assertEqual(request(self.address,
                                '/page?after=2&relay=r&epoch=0')[0],
                         [4, values[1]])
        # A different generation still sees the acked round body.
        self.assertEqual(request(self.address,
                                '/page?after=2&relay=r&epoch=1')[0],
                         [3, values[0]])

    def test_invalid_activate_bodies_are_400(self):
        for body in ['{bad', '[]', 'null', '42', '"x"']:
            status, data = self.raw_post('/source-move/activate', body)
            self.assertEqual(status, 400, (body, status, data))
        status, data = self.raw_post('/source-move/activate', b'',
                                     headers={'Content-Length': '0'})
        self.assertEqual(status, 400, (status, data))
        # No switch happened.
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'original', 'ready': True})

    @unittest.skipIf(os.geteuid() == 0, 'permission fault injection needs an unprivileged user')
    def test_unwritable_target_returns_409_but_traffic_stays_fast(self):
        request(self.address, '/append', {'value': 'before-fault'})  # seq 1
        scan_values = [f'fault-round-{n:02d}' for n in range(17)]
        scan_range = request(self.address, '/scan',
                             {'scanId': 'fault-round', 'values': scan_values})
        self.assertEqual(scan_range, {'first': 2, 'last': 18})
        wait_original_ready(self.address)
        subprocess.run(['chmod', '-R', 'a-w', str(self.target_dir)], check=True)
        # tearDown restores directory/file modes before removing the temp tree.
        # Confirm one sample of the round (seq 3 = scan_values[1]); the new
        # receipt cannot reach the frozen replica.
        self.assertEqual(request(self.address, '/scan/ack',
                                 {'relay': 'fault-relay', 'epoch': 0,
                                  'rows': [[3, scan_values[1]]]}),
                         {'acked': 1})
        end = time.monotonic() + 5
        while time.monotonic() < end:
            if request(self.address, '/source-move')['ready'] is False:
                break
            time.sleep(0.02)
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'original', 'ready': False})
        self.assertEqual(http_status(lambda: request(
            self.address, '/source-move/activate', {})), 409)
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'original', 'ready': False})
        # Four concurrent normal requests each succeed promptly.
        def append_one(n):
            started = time.monotonic()
            seq = request(self.address, '/append', {'value': f'fault-{n}'})['seq']
            return seq, time.monotonic() - started
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = [pool.submit(append_one, n).result(timeout=10)
                       for n in range(4)]
        self.assertEqual(len({seq for seq, _ in results}), 4)
        self.assertLess(max(elapsed for _, elapsed in results), 2.0)
        # Restore the volume; the migration drains and activation succeeds.
        subprocess.run(['chmod', '-R', 'u+w', str(self.target_dir)], check=True)
        end = time.monotonic() + 15
        while time.monotonic() < end:
            if request(self.address, '/source-move') == \
                    {'active': 'original', 'ready': True}:
                break
            time.sleep(0.05)
        self.assertEqual(request(self.address, '/source-move'),
                         {'active': 'original', 'ready': True})
        self.assertEqual(request(self.address, '/source-move/activate', {}),
                         {'active': 'target', 'ready': True})
        # The acked scan sample is filtered for the same generation only; the
        # neighbouring sample and the ordinary event keep their bodies.
        page = []
        after = 0
        while True:
            batch = request(self.address,
                            f'/page?after={after}&relay=fault-relay&epoch=0')
            if not batch:
                break
            page.extend(batch)
            after = batch[-1][0]
        self.assertNotIn(3, [row[0] for row in page])
        body_by_seq = dict(page)
        self.assertEqual(body_by_seq[1], 'before-fault')
        self.assertEqual(body_by_seq[4], scan_values[2])
        other_gen = request(self.address,
                            '/page?after=2&relay=fault-relay&epoch=1')[0]
        self.assertEqual(other_gen, [3, scan_values[1]])

    def test_concurrent_writes_during_activate_no_collisions(self):
        for n in range(200):
            request(self.address, '/append', {'value': f'seed-{n:04d}'})
        end = time.monotonic() + 10
        while request(self.address, '/source-move')['ready'] is not True \
                and time.monotonic() < end:
            time.sleep(0.02)
        barrier = threading.Barrier(5)

        def writer(index):
            barrier.wait(timeout=10)
            return [request(self.address, '/append',
                            {'value': f'race-{index}-{n}'})['seq']
                    for n in range(10)]

        def switcher():
            barrier.wait(timeout=10)
            return request(self.address, '/source-move/activate', {})

        with ThreadPoolExecutor(max_workers=5) as pool:
            writers = [pool.submit(writer, i) for i in range(4)]
            switch = pool.submit(switcher)
            self.assertEqual(switch.result(timeout=30),
                             {'active': 'target', 'ready': True})
            all_seqs = [seq for future in writers for seq in future.result(timeout=30)]
        self.assertEqual(len(set(all_seqs)), 40)
        pages = []
        after = 0
        while True:
            page = request(self.address, f'/page?after={after}')
            if not page:
                break
            pages.extend(page)
            after = page[-1][0]
        seq_set = {seq for seq, _ in pages}
        for seq in all_seqs:
            self.assertIn(seq, seq_set)
        self.assertEqual(len(pages), len(seq_set))


if __name__ == '__main__':
    unittest.main()
