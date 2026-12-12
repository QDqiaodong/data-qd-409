from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import http.client
import io
import json
from pathlib import Path
import sys
import tempfile
from threading import Barrier, Event, Thread
import time
from urllib.error import HTTPError, URLError

from journal import PAGE, Conflict, Sink, Source
from service import Handler, Relay, request


def wait(address):
    deadline = time.monotonic() + 7
    while True:
        try:
            request(address, '/health')
            return
        except (URLError, TimeoutError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(.05)


def scenario(source, sink, first, second):
    for address in (source, sink, first, second):
        wait(address)

    def emit(value):
        return request(source, '/append', {'value': value})['seq'], value

    sent = dict(emit(f'prior-{n}') for n in range(20))
    assert request(first, '/stage', {}) == {'staged': 16}
    assert request(first, '/send', {}) == {'head': 16}
    assert request(first, '/stage', {}) == {'staged': 4}
    start = Barrier(5, timeout=6)

    def collect(name):
        start.wait()
        return [emit(f'{name}-{n}') for n in range(8)]

    with ThreadPoolExecutor(max_workers=4) as pool:
        writes = [pool.submit(collect, name) for name in ('a', 'b', 'c', 'd')]
        start.wait()
        assert request(sink, '/switch', {'expected': 0, 'relay': 'b'}) == {'epoch': 1, 'relay': 'b', 'head': 16}
        try:
            request(first, '/send', {})
        except HTTPError as error:
            with error:
                assert error.code == 409
        else:
            raise AssertionError('stale relay was accepted')
        while request(second, '/stage', {})['staged']:
            request(second, '/send', {})
        for writer in writes:
            sent.update(writer.result(timeout=10))
    while request(second, '/stage', {})['staged']:
        request(second, '/send', {})
    events = []
    for offset in range(0, 52, 16):
        events.extend(request(sink, f'/page?after={offset}'))
    assert len(sent) == 52 and events == [[n, sent[n]] for n in range(1, 53)]
    print('Relay a rejected after handoff at 16; relay b delivered all 52 ordered events exactly once')


@contextmanager
def local(backend):
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        server.backend = backend
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02})
        thread.start()
        try:
            yield f'127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def http_error(call):
    try:
        call()
    except HTTPError as error:
        return error.code
    raise AssertionError('request unexpectedly succeeded')


def reserve_scenario(source, sink, first, second, restarted):
    for address in (source, sink, first, second):
        wait(address)

    def emit(value):
        return request(source, '/append', {'value': value})['seq'], value

    sent = dict(emit(f'prior-{n}') for n in range(1, 51))
    assert request(first, '/stage', {}) == {'staged': 16}
    assert request(first, '/send', {}) == {'head': 16}
    assert request(second, '/reserve', {'expected': 0, 'after': 32, 'through': 50}) == {
        'expected': 0, 'after': 32, 'through': 50}
    assert request(second, '/reserve', {'expected': 0, 'after': 32, 'through': 50}) == {
        'expected': 0, 'after': 32, 'through': 50}

    # The standby now loses its route to the source before the gap is filled.
    assert http_error(lambda: request(sink, '/switch', {'expected': 0, 'relay': 'b', 'reserved': True})) == 409
    assert request(sink, '/checkpoint') == {'relay': 'a', 'epoch': 0, 'head': 16}
    assert request(first, '/stage', {}) == {'staged': 16}
    assert request(first, '/send', {}) == {'head': 32}
    assert request(first, '/stage', {}) == {'staged': 16}
    assert request(sink, '/switch', {'expected': 0, 'relay': 'b', 'reserved': True}) == {
        'relay': 'b', 'epoch': 1, 'head': 32}
    assert http_error(lambda: request(first, '/send', {})) == 409

    # Reopen the new primary on the sink's durable reservation alone.
    isolated = restarted('b')
    assert request(isolated, '/stage', {}) == {'staged': 16}
    assert request(isolated, '/send', {}) == {'head': 48}
    assert request(isolated, '/stage', {}) == {'staged': 2}
    assert request(isolated, '/send', {}) == {'head': 50}
    assert http_error(lambda: request(isolated, '/stage', {})) == 503
    assert request(sink, '/checkpoint') == {'relay': 'b', 'epoch': 1, 'head': 50}

    # Reconnected, a restarted primary resumes at the source after the reservation.
    connected = restarted('b', source)
    assert request(connected, '/stage', {}) == {'staged': 0}
    extra = dict(emit(f'after-{n}') for n in range(4))
    sent.update(extra)
    assert request(connected, '/stage', {}) == {'staged': 4}
    assert request(connected, '/send', {}) == {'head': 54}
    events = []
    for offset in range(0, 54, 16):
        events.extend(request(sink, f'/page?after={offset}'))
    assert events == [[n, sent[n]] for n in range(1, 55)]
    print('Reserved handoff stayed deliverable through 50 with the source cut, then resumed at the source')


def main(addresses=()):
    if len(addresses) == 4:
        scenario(*addresses)
    elif not addresses:
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            root = Path(directory)
            source = stack.enter_context(local(Source(root / 'source.sqlite')))
            sink = stack.enter_context(local(Sink(root / 'sink.sqlite')))
            relays = [stack.enter_context(local(Relay(name, source, sink))) for name in ('a', 'b')]
            scenario(source, sink, *relays)
    else:
        raise SystemExit('usage: demo.py [SOURCE SINK FIRST_RELAY SECOND_RELAY]')


def reserve_demo():
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        source = stack.enter_context(local(Source(root / 'source.sqlite')))
        sink = stack.enter_context(local(Sink(root / 'sink.sqlite')))
        first = stack.enter_context(local(Relay('a', source, sink)))
        second = stack.enter_context(local(Relay('b', source, sink)))

        def restarted(name, target='127.0.0.1:1'):
            # A fresh process keeps only its configuration; durable state is in the sink.
            return stack.enter_context(local(Relay(name, target, sink)))

        reserve_scenario(source, sink, first, second, restarted)


def compaction_scenario(source, sink, restarted):
    wait(sink)

    def emit(value):
        return request(source, '/append', {'value': value})['seq'], value

    sent = dict(emit(f'audit-{n}') for n in range(1, 8193))
    relay = restarted('a', source)
    while request(relay, '/stage', {})['staged']:
        request(relay, '/send', {})
    assert request(sink, '/checkpoint')['head'] == 8192

    first = request(sink, '/audit/open', {'after': 1000, 'through': 1064})['id']
    second = request(sink, '/audit/open', {'after': 1032, 'through': 1096})['id']
    assert request(sink, f'/audit/page?id={first}&after=1000')[0][0] == 1001
    assert request(sink, f'/audit/page?id={second}&after=1090')[0][0] == 1091
    assert request(sink, '/compact', {'through': 4096}) == {'floor': 4096}
    assert http_error(lambda: request(sink, '/page?after=0')) == 409

    def drain(claim, at):
        rows = []
        while True:
            page = request(sink, f'/audit/page?id={claim}&after={at}')
            if not page:
                return rows
            rows.extend(page)
            at = page[-1][0]

    assert [r[0] for r in drain(first, 1000)] == list(range(1001, 1065))
    assert [r[0] for r in drain(second, 1032)] == list(range(1033, 1097))
    assert request(sink, '/compact', {'through': 8192}) == {'floor': 8192}
    assert http_error(lambda: request(sink, '/page?after=8191')) == 409

    # A fresh sink process reads the same floor, claims and delivery cursor.
    reopened = restarted('sink')
    assert http_error(lambda: request(reopened, '/page?after=8191')) == 409
    assert request(reopened, '/audit/close', {'id': first}) == {'closed': first}
    assert http_error(lambda: request(reopened, f'/audit/page?id={first}&after=1000')) == 404
    assert request(reopened, f'/audit/page?id={second}&after=1090')[0][0] == 1091
    # Only the newest 16 acknowledged events may replay after compaction.
    assert request(reopened, '/accept', {'relay': 'a', 'epoch': 0,
                                         'rows': [[8192, sent[8192]]]}) == {'head': 8192}
    assert request(reopened, '/accept', {'relay': 'a', 'epoch': 0,
                                         'rows': [[8193, 'audit-8193']]}) == {'head': 8193}
    assert request(reopened, '/page?after=8192') == [[8193, 'audit-8193']]
    print('Compaction reclaimed acknowledged history while two overlapping claims stayed readable')


def compaction_demo():
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        path = root / 'sink.sqlite'
        source = stack.enter_context(local(Source(root / 'source.sqlite')))
        sink = stack.enter_context(local(Sink(path)))
        first = stack.enter_context(local(Relay('a', source, sink)))

        def restarted(name, target='127.0.0.1:1'):
            if name == 'sink':
                return stack.enter_context(local(Sink(path)))
            return stack.enter_context(local(Relay(name, target, sink)))

        compaction_scenario(source, sink, restarted)


def scan_scenario(source, sink, first, second, restart):
    """Whole-round delivery: a 35-event scan stays hidden until complete.

    ``first`` is relay a (the generation-0 primary), ``second`` is relay b
    (the generation-1 primary after a plain switch). ``restart`` simulates
    the sink and the b relay exiting abnormally and reopening their durable
    state at the same addresses.
    """
    for address in (source, sink, first, second):
        wait(address)

    def status_of(call):
        try:
            call()
        except HTTPError as error:
            return error.code
        raise AssertionError('request unexpectedly succeeded')

    ordinary = 'ordinary-before-round'
    assert request(source, '/append', {'value': ordinary})['seq'] == 1
    assert request(first, '/stage', {}) == {'staged': 1}
    assert request(first, '/send', {}) == {'head': 1}
    assert request(sink, '/checkpoint') == {'relay': 'a', 'epoch': 0, 'head': 1}

    # A plain switch leaves relay a on the stale generation 0.
    assert request(sink, '/switch', {'expected': 0, 'relay': 'b'}) == {
        'relay': 'b', 'epoch': 1, 'head': 1}
    assert status_of(lambda: request(sink, '/accept',
                                      {'relay': 'a', 'epoch': 0,
                                       'rows': [[1, ordinary]]})) == 409

    # Submit one 35-value round; retries are idempotent or conflict.
    scan_id = 'scan-demo-round-0001'
    values = [f'sample-{n:02d}-' + ('z' * 20) for n in range(35)]
    assert request(source, '/scan', {'scanId': scan_id, 'values': values}) == {
        'first': 2, 'last': 36}
    assert request(source, '/scan', {'scanId': scan_id, 'values': values}) == {
        'first': 2, 'last': 36}
    changed = list(values)
    changed[7] = changed[7] + '-changed'
    assert status_of(lambda: request(source, '/scan',
                                      {'scanId': scan_id, 'values': changed})) == 409

    # The first 16 round rows (sequences 2–17) are accepted but not public.
    assert request(second, '/stage', {}) == {'staged': 16}
    assert request(second, '/send', {}) == {'head': 1}

    assert request(sink, '/checkpoint') == {'relay': 'b', 'epoch': 1, 'head': 1}
    assert request(sink, '/page?after=0') == [[1, ordinary]]
    assert request(sink, '/page?after=1') == []
    assert status_of(lambda: request(sink, '/audit/open',
                                      {'after': 1, 'through': 2})) == 409
    assert status_of(lambda: request(sink, '/audit/open',
                                      {'after': 0, 'through': 18})) == 409
    assert status_of(lambda: request(sink, '/accept',
                                      {'relay': 'a', 'epoch': 0,
                                       'rows': [[2, values[0]]]})) == 409
    assert status_of(lambda: request(first, '/send', {})) == 409
    # A standby reservation that reaches into the round is refused.
    assert status_of(lambda: request(first, '/reserve',
                                      {'expected': 1, 'after': 1, 'through': 16})) == 409

    # Crash sink and primary relay; append one ordinary event at the source;
    # reopen both from their persistent data.
    extra = 'ordinary-after-crash'
    assert request(source, '/append', {'value': extra})['seq'] == 37
    restart()

    # The resumed primary skips the confirmed 16 and drains the rest.
    assert request(second, '/stage', {}) == {'staged': 16}
    assert request(second, '/send', {}) == {'head': 1}
    assert request(second, '/stage', {}) == {'staged': 4}
    assert request(second, '/send', {}) == {'head': 37}
    assert request(second, '/stage', {}) == {'staged': 0}

    assert request(sink, '/checkpoint') == {'relay': 'b', 'epoch': 1, 'head': 37}
    pages = []
    for offset in range(0, 37, PAGE):
        pages.extend(request(sink, f'/page?after={offset}'))
    expected = [[1, ordinary]] + [[2 + i, values[i]] for i in range(35)] + [[37, extra]]
    assert pages == expected, 'round bodies or ordering mismatch'

    # The previously invisible sequence 2 is now claimable, and the whole
    # round is readable through audit paging.
    claim = request(sink, '/audit/open', {'after': 1, 'through': 2})['id']
    assert request(sink, f'/audit/page?id={claim}&after=1') == [[2, values[0]]]
    request(sink, '/audit/close', {'id': claim})
    claim = request(sink, '/audit/open', {'after': 1, 'through': 36})['id']
    drained, at = [], 1
    while True:
        page = request(sink, f'/audit/page?id={claim}&after={at}')
        if not page:
            break
        drained.extend(page)
        at = page[-1][0]
    assert drained == [[2 + i, values[i]] for i in range(35)]

    # Identity-scoped source paging suppressed exactly the confirmed round
    # sequences for the resumed (b, epoch 1) scope; the old scope is untouched.
    assert request(source, '/page?after=1&relay=b&epoch=1') == [[37, extra]]
    assert request(source, '/page?after=1&relay=a&epoch=0')[0] == [2, values[0]]
    print('Whole round stayed hidden until complete; all 35 samples and the '
          'post-crash event arrived in order, and confirmed fragments were not re-paged')


@contextmanager
def scan_harness(root):
    """Real HTTP servers with backend swaps that mimic process restarts."""
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    stack = ExitStack()
    sink_server = second_server = None
    try:
        source = stack.enter_context(local(Source(root / 'source.sqlite')))
        sink_server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        sink_server.backend = Sink(root / 'sink.sqlite')
        sink_thread = Thread(target=sink_server.serve_forever,
                             kwargs={'poll_interval': .02}, daemon=True)
        sink_thread.start()
        sink = f'127.0.0.1:{sink_server.server_address[1]}'
        first = stack.enter_context(local(Relay('a', source, sink)))
        second_server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        second_server.backend = Relay('b', source, sink)
        second_thread = Thread(target=second_server.serve_forever,
                               kwargs={'poll_interval': .02}, daemon=True)
        second_thread.start()
        second = f'127.0.0.1:{second_server.server_address[1]}'

        def restart():
            # Drop in-memory relay state and reopen the sink database file,
            # exactly as fresh processes configured with the same identity.
            sink_server.backend = Sink(root / 'sink.sqlite')
            second_server.backend = Relay('b', source, sink)

        yield {'source': source, 'sink': sink, 'first': first, 'second': second,
               'restart': restart}
    finally:
        if sink_server is not None:
            sink_server.shutdown()
            sink_server.server_close()
        if second_server is not None:
            second_server.shutdown()
            second_server.server_close()
        stack.close()


def scan_demo():
    with tempfile.TemporaryDirectory() as directory:
        with scan_harness(Path(directory)) as harness:
            scan_scenario(harness['source'], harness['sink'], harness['first'],
                          harness['second'], harness['restart'])


# ---------------------------------------------------------------------------
# Withdrawal acceptance: a voided partial round is revoked and delivery moves
# past it, with explicit faults that distinguish "final batch never arrived"
# from "final batch went public but its reply was lost".
# ---------------------------------------------------------------------------

class ProxyHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def _forward(self):
        proxy = self.server.proxy
        length = int(self.headers.get('Content-Length', '0') or 0)
        body = self.rfile.read(length) if length else None
        if self.command == 'POST' and self.path.split('?', 1)[0] == '/scan/withdraw':
            proxy.seen.set()
        if proxy.mode == 'drop-request':
            # The request never reaches the upstream receiver; closing without
            # a reply makes the relay's /send surface a transport 503.
            self.close_connection = True
            return
        host, port = proxy.upstream
        upstream = http.client.HTTPConnection(host, port, timeout=10)
        try:
            headers = {}
            if self.headers.get('Content-Type'):
                headers['Content-Type'] = self.headers['Content-Type']
            upstream.request(self.command, self.path, body=body, headers=headers)
            response = upstream.getresponse()
            data = response.read()
            status, content_type = response.status, response.getheader('Content-Type')
        finally:
            upstream.close()
        if proxy.mode == 'drop-response':
            # The upstream has fully processed the request (the final batch
            # committed); only the client-facing reply is destroyed.
            self.close_connection = True
            return
        if proxy.mode == 'hold-response' and self.path.split('?', 1)[0] == '/scan/withdraw':
            proxy.gate.wait(10)
        self.send_response(status)
        if content_type:
            self.send_header('Content-Type', content_type)
        self.send_header('Content-Length', str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = _forward
    do_POST = _forward


class FaultProxy:
    """A forwarding proxy with controllable request/reply delivery faults."""

    def __init__(self, upstream):
        host, port = upstream.split(':')
        self.upstream = (host, int(port))
        self.mode = 'ok'
        self.gate = Event()
        self.seen = Event()
        self.server = ThreadingHTTPServer(('127.0.0.1', 0), ProxyHandler)
        self.server.proxy = self
        self.thread = Thread(target=self.server.serve_forever,
                             kwargs={'poll_interval': .02}, daemon=True)
        self.thread.start()
        self.address = f'127.0.0.1:{self.server.server_address[1]}'

    def release(self):
        self.gate.set()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


@contextmanager
def server_on(backend):
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.backend = backend
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': .02},
                    daemon=True)
    thread.start()
    try:
        yield server, f'127.0.0.1:{server.server_address[1]}'
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def error_payload(call):
    try:
        call()
    except HTTPError as error:
        with error:
            return error.code, json.load(error)
    raise AssertionError('request unexpectedly succeeded')


def drain_address(address):
    rows, at = [], 0
    while True:
        page = request(address, f'/page?after={at}')
        if not page:
            return rows
        rows.extend(page)
        at = page[-1][0]


def drain_claim(address, claim, after):
    rows = []
    while True:
        page = request(address, f'/audit/page?id={claim}&after={after}')
        if not page:
            return rows
        rows.extend(page)
        after = page[-1][0]


def prepare_blocked_withdraw_round(source, relay, scan_id='wd-round', count=35):
    """Public event 1, a withdrawable round with two sent 16-row batches and
    a staged final batch (round tail plus the ordinary event right after it)."""
    ordinary = 'ordinary-before-void'
    assert request(source, '/append', {'value': ordinary})['seq'] == 1
    assert request(relay, '/stage', {}) == {'staged': 1}
    assert request(relay, '/send', {}) == {'head': 1}
    values = [f'sample-{n:02d}-' + ('z' * 20) for n in range(count)]
    rng = request(source, '/scan',
                  {'scanId': scan_id, 'values': values, 'withdrawable': True})
    assert rng == {'first': 2, 'last': count + 1}, rng
    assert request(relay, '/stage', {}) == {'staged': 16}
    assert request(relay, '/send', {}) == {'head': 1}
    assert request(relay, '/stage', {}) == {'staged': 16}
    assert request(relay, '/send', {}) == {'head': 1}
    extra = 'ordinary-after-round'
    assert request(source, '/append', {'value': extra})['seq'] == count + 2
    assert request(relay, '/stage', {}) == {'staged': 4}
    return ordinary, values, extra


def withdraw_case_final_batch_missing():
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        sink_server, sink = stack.enter_context(server_on(Sink(root / 'sink.sqlite')))
        source_server, source = stack.enter_context(server_on(
            Source(root / 'source.sqlite', sink_address=sink)))
        relay_proxy = FaultProxy(sink)
        stack.callback(relay_proxy.close)
        _relay_server, relay = stack.enter_context(
            server_on(Relay('a', source, relay_proxy.address)))
        scan_id = 'wd-missing'
        ordinary, values, extra = prepare_blocked_withdraw_round(source, relay, scan_id)

        # Fault A: the staged final batch is dropped before reaching the sink.
        relay_proxy.mode = 'drop-request'
        started = time.monotonic()
        code = http_error(lambda: request(relay, '/send', {}))
        assert code == 503, code
        assert time.monotonic() - started < 3.0
        assert request(sink, '/checkpoint') == {'relay': 'a', 'epoch': 0, 'head': 1}

        # The withdrawal decision reaches the sink but its reply is destroyed.
        lost = FaultProxy(sink)
        stack.callback(lost.close)
        lost.mode = 'drop-response'
        source_server.backend = Source(root / 'source.sqlite',
                                        sink_address=lost.address)
        assert http_error(lambda: request(source, '/scan/withdraw',
                                          {'scanId': scan_id})) == 503
        # The receiver nevertheless committed the withdrawal and crossed [2,36].
        assert request(sink, '/checkpoint')['head'] == 36

        # Force-reopen source and sink from their durable SQLite files.
        lost.close()
        sink_server.backend = Sink(root / 'sink.sqlite')
        source_server.backend = Source(root / 'source.sqlite', sink_address=sink)
        interval = {'scanId': scan_id, 'first': 2, 'last': 36}
        assert request(source, '/scan/withdraw', {'scanId': scan_id}) == interval
        assert request(source, '/scan/withdraw', {'scanId': scan_id}) == interval

        # The withdrawn id's identical scan retry is Gone; any rewrite conflicts.
        assert http_error(lambda: request(source, '/scan', {
            'scanId': scan_id, 'values': values, 'withdrawable': True})) == 410
        assert http_error(lambda: request(source, '/scan', {
            'scanId': scan_id, 'values': values, 'withdrawable': False})) == 409
        changed = list(values)
        changed[0] = changed[0] + '!'
        assert http_error(lambda: request(source, '/scan', {
            'scanId': scan_id, 'values': changed, 'withdrawable': True})) == 409

        # Release the stale late final batch: the whole batch is rejected.
        relay_proxy.mode = 'ok'
        code, body = error_payload(lambda: request(relay, '/send', {}))
        assert code == 409, (code, body)
        assert 'withdrawn' in body.get('error', '')

        # The trailing normal event is re-staged alone and delivered in order.
        assert request(relay, '/stage', {}) == {'staged': 1}
        assert request(relay, '/send', {}) == {'head': 37}
        assert request(sink, '/checkpoint') == {'relay': 'a', 'epoch': 0, 'head': 37}
        assert drain_address(sink) == [[1, ordinary], [37, extra]]

        # Audit can never claim the void interval; the good tail stays claimable.
        assert http_error(lambda: request(sink, '/audit/open',
                                          {'after': 1, 'through': 36})) == 409
        assert http_error(lambda: request(sink, '/audit/open',
                                          {'after': 1, 'through': 2})) == 409
        claim = request(sink, '/audit/open', {'after': 0, 'through': 1})['id']
        assert request(sink, f'/audit/page?id={claim}&after=0') == [[1, ordinary]]
        request(sink, '/audit/close', {'id': claim})
        tail = request(sink, '/audit/open', {'after': 36, 'through': 37})['id']
        assert request(sink, f'/audit/page?id={tail}&after=36') == [[37, extra]]
        request(sink, '/audit/close', {'id': tail})

        # Offline reconciliation rejects the intersecting range before reading.
        output = io.BytesIO()

        class NeverRead:
            def read(self, size=-1):
                raise AssertionError('archive stream must not be read')

        try:
            sink_server.backend.reconcile(NeverRead(), 1, 36, output)
        except Conflict as error:
            assert str(error) == 'withdrawn', str(error)
        else:
            raise AssertionError('withdrawn reconcile did not raise')
        assert output.getvalue() == b''

        # The source's identity-less page preserves the original round forever.
        assert drain_address(source) == (
            [[1, ordinary]] + [[2 + i, values[i]] for i in range(35)] + [[37, extra]])

        # A second forced reopen preserves both the source marker and sink tombstone.
        sink_server.backend = Sink(root / 'sink.sqlite')
        source_server.backend = Source(root / 'source.sqlite', sink_address=sink)
        assert request(source, '/scan/withdraw', {'scanId': scan_id}) == interval
        assert drain_address(sink) == [[1, ordinary], [37, extra]]

    print('Withdraw case A: missing final batch -> withdrawal durable across '
          'restart, late batch rejected whole, event 37 delivered, void hidden '
          'from paging/audit/reconcile while source keeps the originals')


def withdraw_case_public_but_reply_lost():
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        sink_server, sink = stack.enter_context(server_on(Sink(root / 'sink.sqlite')))
        source_server, source = stack.enter_context(server_on(
            Source(root / 'source.sqlite', sink_address=sink)))
        relay_proxy = FaultProxy(sink)
        stack.callback(relay_proxy.close)
        _relay_server, relay = stack.enter_context(
            server_on(Relay('a', source, relay_proxy.address)))
        scan_id = 'wd-public'
        ordinary, values, extra = prepare_blocked_withdraw_round(source, relay, scan_id)
        expected = [[1, ordinary]] + [[2 + i, values[i]] for i in range(35)] + [[37, extra]]

        # Fault B: the final batch commits at the sink, but the /send reply is lost.
        relay_proxy.mode = 'drop-response'
        assert http_error(lambda: request(relay, '/send', {})) == 503
        assert request(sink, '/checkpoint') == {'relay': 'a', 'epoch': 0, 'head': 37}
        assert drain_address(sink) == expected

        # Withdrawal must lose the race and preserve the complete round.
        code, body = error_payload(
            lambda: request(source, '/scan/withdraw', {'scanId': scan_id}))
        assert code == 409, (code, body)
        assert http_error(lambda: request(source, '/scan/withdraw',
                                          {'scanId': scan_id})) == 409
        # The round was never withdrawn, so identical scan retries stay 200.
        assert request(source, '/scan',
                       {'scanId': scan_id, 'values': values,
                        'withdrawable': True}) == {'first': 2, 'last': 36}
        assert http_error(lambda: request(source, '/scan', {
            'scanId': scan_id, 'values': values, 'withdrawable': False})) == 409
        changed = list(values)
        changed[9] = changed[9] + '!'
        assert http_error(lambda: request(source, '/scan', {
            'scanId': scan_id, 'values': changed, 'withdrawable': True})) == 409

        # The whole round remains auditable.
        claim = request(sink, '/audit/open', {'after': 1, 'through': 36})['id']
        assert drain_claim(sink, claim, 1) == [[2 + i, values[i]] for i in range(35)]
        request(sink, '/audit/close', {'id': claim})

        # A valid archive reconciles the public round from sink receipts.
        output = io.BytesIO()
        result = sink_server.backend.reconcile(io.BytesIO(b'QD4\x01'), 1, 36, output)
        assert result['rows'] == 35
        assert [json.loads(line) for line in output.getvalue().splitlines()] == \
            [[2 + i, values[i]] for i in range(35)]

        # The public result survives force-reopening both processes.
        sink_server.backend = Sink(root / 'sink.sqlite')
        source_server.backend = Source(root / 'source.sqlite', sink_address=sink)
        assert request(sink, '/checkpoint')['head'] == 37
        assert drain_address(sink) == expected
        claim = request(sink, '/audit/open', {'after': 0, 'through': 37})['id']
        assert drain_claim(sink, claim, 0) == expected

    print('Withdraw case B: completed round with a lost reply rejected withdrawal; '
          'the full round stayed pageable, claimable and reconcilable')


def withdraw_timing_scenario():
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        root = Path(directory)
        _sink_server, sink = stack.enter_context(server_on(Sink(root / 'sink.sqlite')))
        gate = FaultProxy(sink)
        stack.callback(gate.close)
        gate.mode = 'hold-response'
        _source_server, source = stack.enter_context(server_on(
            Source(root / 'source.sqlite', sink_address=gate.address)))
        _relay_server, relay = stack.enter_context(
            server_on(Relay('a', source, sink)))

        assert request(source, '/append', {'value': 'public-1'})['seq'] == 1
        assert request(relay, '/stage', {}) == {'staged': 1}
        assert request(relay, '/send', {}) == {'head': 1}
        values = [f'timing-sample-{n:02d}' + ('q' * 12) for n in range(17)]
        assert request(source, '/scan',
                       {'scanId': 'timing-round', 'values': values,
                        'withdrawable': True}) == {'first': 2, 'last': 18}
        assert request(relay, '/stage', {}) == {'staged': 16}
        assert request(relay, '/send', {}) == {'head': 1}

        pool = ThreadPoolExecutor(max_workers=3)
        withdraw_future = pool.submit(
            request, source, '/scan/withdraw', {'scanId': 'timing-round'})
        assert gate.seen.wait(5), 'withdrawal request never reached the proxy'

        def append_check():
            started = time.monotonic()
            seq = request(source, '/append', {'value': 'timing-append'})['seq']
            return seq, time.monotonic() - started

        def page_check():
            started = time.monotonic()
            rows = request(sink, '/page?after=0')
            return rows, time.monotonic() - started

        append_future = pool.submit(append_check)
        page_future = pool.submit(page_check)
        seq, append_elapsed = append_future.result(timeout=5)
        rows, page_elapsed = page_future.result(timeout=5)
        assert seq == 19, seq
        assert append_elapsed < 2.0, append_elapsed
        assert page_elapsed < 2.0, page_elapsed
        assert rows == [[1, 'public-1']], rows

        gate.release()
        outcome = withdraw_future.result(timeout=10)
        assert outcome == {'scanId': 'timing-round', 'first': 2, 'last': 18}, outcome
        pool.shutdown()
        assert request(source, '/page?after=18') == [[19, 'timing-append']]

    print('Withdraw timing: source /append and sink public /page returned correct '
          'results within 2s while the withdrawal reply was held')


def withdraw_demo():
    withdraw_case_final_batch_missing()
    withdraw_case_public_but_reply_lost()
    withdraw_timing_scenario()
    print('Withdrawal acceptance passed: both 503 races, restart idempotency, '
          'whole-batch rejection, skip-paging/audit/reconcile and live latency')


if __name__ == '__main__':
    if sys.argv[1:] == ['scan']:
        scan_demo()
    elif sys.argv[1:] == ['withdraw']:
        withdraw_demo()
    else:
        main(sys.argv[1:])
