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


if __name__ == '__main__':
    main(sys.argv[1:])
