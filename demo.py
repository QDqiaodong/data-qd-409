from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from http.server import ThreadingHTTPServer
from pathlib import Path
import sys
import tempfile
from threading import Barrier, Thread
import time
from urllib.error import HTTPError, URLError

from journal import Sink, Source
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


if __name__ == '__main__':
    main(sys.argv[1:])
