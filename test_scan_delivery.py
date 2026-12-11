"""Tests for whole-round (scan) atomic delivery and public-prefix gating."""

import http.client
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from pathlib import Path
import tempfile
import unittest
from urllib.error import HTTPError

from journal import (PAGE, SCAN_LIMIT, SCAN_MAX, SCAN_MIN, Conflict, Sink, Source)
from service import Handler, request
from demo import http_error, local, scan_demo, scan_harness


def http_status(call):
    try:
        call()
    except HTTPError as error:
        return error.code
    raise AssertionError('request unexpectedly succeeded')


class SourceScanUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.source = Source(Path(self.tmp.name) / 'source.sqlite')

    def tearDown(self):
        self.tmp.cleanup()

    def values(self, count=SCAN_MIN, prefix='s'):
        return [f'{prefix}-{n:02d}-body' for n in range(count)]

    def test_range_is_contiguous_and_pages_in_order(self):
        values = self.values()
        self.assertEqual(self.source.scan('round-1', values), {'first': 1, 'last': 17})
        self.assertEqual(self.source.page(0),
                         [[n, v] for n, v in enumerate(values[:16], 1)])
        self.assertEqual(self.source.page(16), [[17, values[-1]]])
        self.assertEqual(self.source.append('after'), 18)
        self.assertEqual(self.source.page(16)[0], [17, values[-1]])
        self.assertEqual(self.source.page(17), [[18, 'after']])

    def test_value_count_bounds(self):
        with self.assertRaises(ValueError):
            self.source.scan('too-few', self.values(SCAN_MIN - 1))
        with self.assertRaises(ValueError):
            self.source.scan('too-many', self.values(SCAN_MAX + 1))
        low = self.source.scan('min-round', self.values(SCAN_MIN, 'min'))
        self.assertEqual(low['last'] - low['first'] + 1, SCAN_MIN)
        high = self.source.scan('max-round', self.values(SCAN_MAX, 'max'))
        self.assertEqual(high['last'] - high['first'] + 1, SCAN_MAX)

    def test_scan_id_rules(self):
        valid = ['a', 'A', '0', 'hello.world', 'a_b-c', 'A' * 48, '._-']
        for scan_id in valid:
            self.source.scan(scan_id, self.values(prefix=scan_id[:8] or 'x'))
        for scan_id in ['', 'A' * 49, 'bad/id', 'bad id', 'bad:id', 'café', 'a/b', 'x' * 60]:
            with self.assertRaises(ValueError, msg=scan_id):
                self.source.scan(scan_id, self.values())

    def test_body_rules_and_failed_scan_adds_no_events(self):
        good = self.values()
        with closing(self.source.connect()) as db:
            before = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        malformed_bodies = [good[:-1] + [''], good[:-1] + ['x' * 129],
                             good[:-1] + [123], good[:-1] + [None]]
        malformed_shapes = [good[:16], good + ['extra'] * 48, 'not-a-list', None, 42]
        for bad_values in malformed_bodies + malformed_shapes:
            with self.assertRaises(ValueError):
                self.source.scan('bad-input', bad_values)
        with closing(self.source.connect()) as db:
            after = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        self.assertEqual(before, after)
        # A valid scan afterwards still starts at the same sequence frontier.
        self.assertEqual(self.source.scan('valid-after-failures', good),
                         {'first': before + 1, 'last': before + len(good)})

    def test_idempotent_retry_and_conflict_survive_reopen(self):
        values = self.values(35, 'reopen')
        self.assertEqual(self.source.scan('persist-round', values), {'first': 1, 'last': 35})
        self.source = Source(Path(self.tmp.name) / 'source.sqlite')
        self.assertEqual(self.source.scan('persist-round', list(values)),
                         {'first': 1, 'last': 35})
        changed = list(values)
        changed[3] = changed[3] + '!'
        with self.assertRaises(Conflict):
            self.source.scan('persist-round', changed)
        # The conflict added no events and the original range is still intact.
        self.assertEqual(self.source.page(34), [[35, values[-1]]])
        self.assertEqual(self.source.page(35), [])

    def test_limit_rejects_only_new_identifiers(self):
        values = self.values()
        self.source.scan('existing', values)
        with closing(self.source.connect()) as db:
            for i in range(SCAN_LIMIT - 1):
                db.execute('INSERT INTO scans(scan_id,first,last,payload) VALUES(?,?,?,?)',
                           (f'filler-{i}', 100000 + i, 100000 + i, '[]'))
            db.commit()
        with self.assertRaises(Conflict):
            self.source.scan('brand-new-id', values)
        # Retrying an existing identifier still returns its range ...
        self.assertEqual(self.source.scan('existing', values), {'first': 1, 'last': 17})
        # ... while changed content on it remains a conflict.
        with self.assertRaises(Conflict):
            self.source.scan('existing', values[:-1] + ['changed-body'])

    def test_concurrent_scans_and_appends_never_interleave(self):
        scans = {f'concurrent-{i:02d}': self.values(20 + i, f'c{i}') for i in range(8)}

        def submit_scan(item):
            scan_id, vals = item
            return scan_id, vals, self.source.scan(scan_id, vals)

        def append_one(n):
            return self.source.append(f'plain-{n}')

        with ThreadPoolExecutor(max_workers=12) as pool:
            scan_futures = [pool.submit(submit_scan, item) for item in scans.items()]
            append_futures = [pool.submit(append_one, n) for n in range(12)]
            results = [f.result(timeout=30) for f in scan_futures]
            append_seqs = [f.result(timeout=30) for f in append_futures]
        with closing(self.source.connect()) as db:
            total = db.execute('SELECT count(*) FROM events').fetchone()[0]
            self.assertEqual(total, sum(len(v) for v in scans.values()) + 12)
            for scan_id, vals, result in results:
                rows = db.execute(
                    'SELECT value FROM events WHERE seq BETWEEN ? AND ? ORDER BY seq',
                    (result['first'], result['last'])).fetchall()
                self.assertEqual([row[0] for row in rows], vals, scan_id)
                self.assertEqual(result['last'] - result['first'] + 1, len(vals))
            # Ordinary appends produced distinct sequences outside scan blocks.
            self.assertEqual(len(set(append_seqs)), 12)


class SourceHttpScanTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.stack = ExitStack()
        self.source = self.stack.enter_context(
            local(Source(Path(self.tmp.name) / 'source.sqlite')))

    def tearDown(self):
        self.stack.close()
        self.tmp.cleanup()

    def raw_post(self, body, content_type='application/json'):
        host, port = self.source.split(':')
        conn = http.client.HTTPConnection(host, int(port), timeout=10)
        try:
            conn.request('POST', '/scan', body=body,
                         headers={'Content-Type': content_type})
            response = conn.getresponse()
            data = response.read()
            return response.status, json.loads(data)
        finally:
            conn.close()

    def test_http_scan_lifecycle_and_validation(self):
        values = [f'http-{n}' for n in range(17)]
        self.assertEqual(request(self.source, '/scan',
                                {'scanId': 'http-round', 'values': values}),
                         {'first': 1, 'last': 17})
        self.assertEqual(request(self.source, '/scan',
                                {'scanId': 'http-round', 'values': values}),
                         {'first': 1, 'last': 17})
        self.assertEqual(http_status(lambda: request(
            self.source, '/scan', {'scanId': 'http-round',
                                   'values': values[:-1] + ['tampered']})), 409)
        for body in [
            {'scanId': 'bad id', 'values': values},
            {'scanId': 'x' * 49, 'values': values},
            {'scanId': 'ok', 'values': values[:16]},
            {'scanId': 'ok', 'values': values + ['extra'] * 48},
            {'scanId': 'ok', 'values': [''] + values[1:]},
            {'scanId': 123, 'values': values},
        ]:
            self.assertEqual(http_status(lambda b=body: request(self.source, '/scan', b)),
                             400, body)
        status, data = self.raw_post('{not valid json')
        self.assertEqual(status, 400)
        self.assertIn('error', data)

    def test_http_request_body_limit_is_128_kib(self):
        # Each value is legal on its own but the encoded request exceeds 128 KiB.
        oversized = json.dumps({'scanId': 'big', 'values': ['x' * 200000]})
        self.assertGreater(len(oversized.encode('utf-8')), 128 * 1024)
        status, data = self.raw_post(oversized)
        self.assertEqual(status, 400)
        self.assertIn('error', data)
        # No event was created by the rejected oversized request.
        self.assertEqual(request(self.source, '/page?after=0'), [])


class SinkScanGateUnitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'sink.sqlite'
        self.sink = Sink(self.path)
        self.ordinary = 'ordinary-seq-1'
        self.sink.accept('a', 0, [[1, self.ordinary]])
        self.sink.switch(0, 'b')
        self.values = [f'round-value-{n:02d}' for n in range(35)]
        self.scan = [{'scanId': 'round-A', 'first': 2, 'last': 36}]

    def tearDown(self):
        self.tmp.cleanup()

    def send(self, rows, scans=None):
        return self.sink.accept('b', 1, rows, self.scan if scans is None else scans)

    def test_partial_round_is_invisible_and_claims_gated(self):
        first_batch = [[2 + i, self.values[i]] for i in range(16)]  # seq 2..17
        self.assertEqual(self.send(first_batch), {'head': 1})
        self.assertEqual(self.sink.checkpoint(), {'relay': 'b', 'epoch': 1, 'head': 1})
        self.assertEqual(self.sink.page(0), [[1, self.ordinary]])
        self.assertEqual(self.sink.page(1), [])
        with self.assertRaises(Conflict):
            self.sink.open_claim(1, 2)
        with self.assertRaises(Conflict):
            self.sink.open_claim(0, 18)
        # The already public ordinary event remains claimable.
        claim = self.sink.open_claim(0, 1)['id']
        self.assertEqual(self.sink.audit_page(claim, 0), [[1, self.ordinary]])
        # The stale generation is still fenced even for a round row.
        with self.assertRaises(Conflict):
            self.sink.accept('a', 0, [[2, self.values[0]]])
        # Exact replay of the hidden fragment is accepted and keeps head public.
        self.assertEqual(self.send(first_batch), {'head': 1})
        with self.assertRaises(Conflict):
            self.send([[2, 'tampered']] + first_batch[1:])

    def test_round_becomes_public_in_one_jump(self):
        self.send([[2 + i, self.values[i]] for i in range(16)])  # 2..17
        self.assertEqual(self.send([[18 + i, self.values[16 + i]] for i in range(16)]),
                         {'head': 1})  # 18..33
        final = [[34, self.values[32]], [35, self.values[33]],
                 [36, self.values[34]], [37, 'after-round-ordinary']]
        self.assertEqual(self.send(final), {'head': 37})
        expected = [[1, self.ordinary]] + [[2 + i, self.values[i]] for i in range(35)] + \
            [[37, 'after-round-ordinary']]
        seen = []
        at = 0
        while True:
            page = self.sink.page(at)
            if not page:
                break
            seen.extend(page)
            at = page[-1][0]
        self.assertEqual(seen, expected)
        claim = self.sink.open_claim(1, 2)['id']
        self.assertEqual(self.sink.audit_page(claim, 1), [[2, self.values[0]]])
        full = self.sink.open_claim(1, 36)['id']
        drained, at = [], 1
        while True:
            page = self.sink.audit_page(full, at)
            if not page:
                break
            drained.extend(page)
            at = page[-1][0]
        self.assertEqual(drained, [[2 + i, self.values[i]] for i in range(35)])

    def test_completion_without_trailing_event_jumps_to_round_end(self):
        sink = Sink(Path(self.tmp.name) / 'sink2.sqlite')
        sink.accept('a', 0, [[1, 'prior']])
        sink.switch(0, 'b')
        values = [f'solo-{i}' for i in range(17)]  # scan occupies seq 2..18
        desc = [{'scanId': 'solo', 'first': 2, 'last': 18}]
        self.assertEqual(sink.accept('b', 1, [[2 + i, values[i]] for i in range(16)], desc),
                         {'head': 1})
        self.assertEqual(sink.accept('b', 1, [[18, values[16]]], desc), {'head': 18})
        self.assertEqual(sink.checkpoint()['head'], 18)
        self.assertEqual(sink.page(17), [[18, values[16]]])

    def test_reserve_rejects_round_ranges_but_keeps_plain_reserve(self):
        self.send([[2 + i, self.values[i]] for i in range(16)])
        round_rows = [[2 + i, self.values[i]] for i in range(15)]  # (1,16]
        with self.assertRaises(Conflict):
            self.sink.reserve('a', 1, 1, 16, round_rows,
                              scans=[{'scanId': 'round-A', 'first': 2, 'last': 36}])
        # A plain range on the already-public first event reserves fine even
        # though the sink knows the neighbouring round interval.
        self.assertEqual(self.sink.reserve('a', 1, 0, 1, [[1, self.ordinary]], scans=[]),
                         {'expected': 1, 'after': 0, 'through': 1})
        self.assertIsNotNone(self.sink.inspect('a')['reservation'])
        # A plain switch clears the standby reservation as before.
        self.assertEqual(self.sink.switch(1, 'a'),
                         {'relay': 'a', 'epoch': 2, 'head': 1})
        self.assertIsNone(self.sink.inspect('a')['reservation'])

    def test_public_head_survives_reopen(self):
        self.send([[2 + i, self.values[i]] for i in range(16)])
        reopened = Sink(self.path)
        self.assertEqual(reopened.checkpoint(), {'relay': 'b', 'epoch': 1, 'head': 1})
        self.assertEqual(reopened.page(0), [[1, self.ordinary]])
        # The hidden fragment is still durably present for exact replay.
        self.assertEqual(reopened.accept('b', 1,
                                         [[2 + i, self.values[i]] for i in range(16)],
                                         self.scan), {'head': 1})


class ScanAcceptanceHttpTests(unittest.TestCase):
    def test_full_prose_acceptance_demo(self):
        scan_demo()

    def test_harness_restart_callback(self):
        with tempfile.TemporaryDirectory() as directory:
            with scan_harness(Path(directory)) as harness:
                # The harness exposes all four addresses and a restart that
                # swaps in freshly opened durable backends.
                self.assertTrue(all(harness[k].startswith('127.0.0.1:')
                                    for k in ('source', 'sink', 'first', 'second')))
                request(harness['source'], '/health')
                harness['restart']()
                request(harness['sink'], '/health')
                request(harness['second'], '/health')

    def test_plain_switch_mid_round_new_primary_resumes_from_public_prefix(self):
        with tempfile.TemporaryDirectory() as directory:
            with scan_harness(Path(directory)) as h:
                source, sink, first, second = (h['source'], h['sink'],
                                               h['first'], h['second'])
                ordinary = 'mid-switch-ordinary'
                self.assertEqual(request(source, '/append', {'value': ordinary})['seq'], 1)
                self.assertEqual(request(first, '/stage', {}), {'staged': 1})
                self.assertEqual(request(first, '/send', {}), {'head': 1})
                self.assertEqual(request(sink, '/switch', {'expected': 0, 'relay': 'b'}),
                                 {'relay': 'b', 'epoch': 1, 'head': 1})
                values = [f'mid-{n:02d}-round' for n in range(35)]
                self.assertEqual(request(source, '/scan',
                                         {'scanId': 'mid-round', 'values': values}),
                                 {'first': 2, 'last': 36})
                self.assertEqual(request(second, '/stage', {}), {'staged': 16})
                self.assertEqual(request(second, '/send', {}), {'head': 1})

                # Plain switch back to relay a while the round is incomplete.
                self.assertEqual(request(sink, '/switch', {'expected': 1, 'relay': 'a'}),
                                 {'relay': 'a', 'epoch': 2, 'head': 1})
                heads = []
                while True:
                    if request(first, '/stage', {})['staged'] == 0:
                        break
                    heads.append(request(first, '/send', {})['head'])
                # Replayed 2..17 and 18..33 keep the public head at 1; the
                # final 3 rows complete the round and jump public progress.
                self.assertEqual(heads, [1, 1, 36])
                self.assertEqual(request(sink, '/checkpoint'),
                                 {'relay': 'a', 'epoch': 2, 'head': 36})
                pages = []
                for offset in range(0, 36, PAGE):
                    pages.extend(request(sink, f'/page?after={offset}'))
                self.assertEqual(pages,
                                 [[1, ordinary]] + [[2 + i, values[i]] for i in range(35)])
                # The new generation's source suppression covers the round too.
                self.assertEqual(request(source, '/page?after=1&relay=a&epoch=2'), [])


if __name__ == '__main__':
    unittest.main()
