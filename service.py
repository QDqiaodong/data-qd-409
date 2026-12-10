"""Run the source, sink and two independent relay endpoints."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from journal import Conflict, RELAYS, Sink, Source


def request(address, path, obj=None):
    payload = None if obj is None else json.dumps(obj).encode()
    with urlopen(Request(f'http://{address}{path}', data=payload), timeout=5) as response:
        return json.load(response)


class Relay:
    def __init__(self, name, source, sink):
        self.name, self.source, self.sink = name, source, sink
        self.pending = None
        self.lock = Lock()

    def stage(self):
        with self.lock:
            state = request(self.sink, '/checkpoint')
            if state['relay'] != self.name:
                raise Conflict('standby relay cannot stage delivery')
            rows = request(self.source, f"/page?after={state['head']}")
            self.pending = {'relay': self.name, 'epoch': state['epoch'], 'rows': rows} if rows else None
            return {'staged': len(rows)}

    def send(self):
        with self.lock:
            if self.pending is None:
                raise Conflict('no staged batch')
            delivered = request(self.sink, '/accept', self.pending)
            self.pending = None
            return delivered


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.respond()

    def do_POST(self):
        self.respond()

    def respond(self):
        try:
            data, status = self.route(), 200
        except KeyError:
            data, status = {'error': 'unknown endpoint'}, 404
        except Conflict as error:
            data, status = {'error': str(error)}, 409
        except (ValueError, RecursionError) as error:
            data, status = {'error': str(error)}, 400
        except HTTPError as error:
            with error:
                data, status = json.load(error), error.code
        except (URLError, TimeoutError):
            data, status = {'error': 'upstream unavailable'}, 503
        raw = json.dumps(data).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def payload(self):
        size = int(self.headers.get('Content-Length', '0'))
        if not 1 <= size <= 32768:
            raise ValueError('invalid request size')
        value = json.loads(self.rfile.read(size))
        if not isinstance(value, dict):
            raise ValueError('expected request object')
        return value

    def route(self):
        role = self.server.backend
        url = urlsplit(self.path)
        action = self.command, url.path
        if action == ('GET', '/health'):
            return {'ready': True}
        if action == ('GET', '/page') and isinstance(role, (Source, Sink)):
            return role.page(int(parse_qs(url.query).get('after', ['0'])[0]))
        if isinstance(role, Source) and action == ('POST', '/append'):
            return {'seq': role.append(self.payload().get('value'))}
        if isinstance(role, Sink):
            if action == ('GET', '/checkpoint'):
                return role.checkpoint()
            if action == ('POST', '/switch'):
                body = self.payload()
                return role.switch(body.get('expected'), body.get('relay'))
            if action == ('POST', '/accept'):
                body = self.payload()
                return role.accept(body.get('relay'), body.get('epoch'), body.get('rows'))
        if isinstance(role, Relay):
            if action == ('POST', '/stage'):
                return role.stage()
            if action == ('POST', '/send'):
                return role.send()
        raise KeyError(url.path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('role', choices=('source', 'sink', *RELAYS))
    parser.add_argument('target')
    parser.add_argument('--sink')
    parser.add_argument('--bind', default='127.0.0.1')
    args = parser.parse_args()
    if args.role in RELAYS and not args.sink:
        parser.error('relays require --sink')
    if args.role in RELAYS:
        backend = Relay(args.role, args.target, args.sink)
    else:
        backend = (Source if args.role == 'source' else Sink)(args.target)
    with ThreadingHTTPServer((args.bind, 8080), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
