"""Run the source, sink and two independent relay endpoints."""

import argparse
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from journal import (Conflict, FloorConflict, NotFound, PAGE, RELAYS,
                     Sink, Source, reserved_range)


def request(address, path, obj=None):
    payload = None if obj is None else json.dumps(obj).encode()
    with urlopen(Request(f'http://{address}{path}', data=payload), timeout=5) as response:
        return json.load(response)


class Relay:
    def __init__(self, name, source, sink):
        self.name, self.source, self.sink = name, source, sink
        self.pending = None
        self.lock = Lock()

    def view(self):
        """Persisted delivery state plus this relay's reservation, if any."""
        return request(self.sink, f'/reserved?relay={self.name}')

    def suffix(self, state):
        """Events this relay may still deliver from an activated reservation."""
        held = state.get('reservation')
        if not held or not held['active'] or state['relay'] != self.name:
            return None
        if held['expected'] + 1 != state['epoch']:
            return None
        return [row for row in held['rows'] if row[0] > state['head']]

    def stage(self):
        with self.lock:
            state = self.view()
            if state['relay'] != self.name:
                raise Conflict('standby relay cannot stage delivery')
            rows = self.suffix(state)
            if not rows:
                rows = request(self.source, f"/page?after={state['head']}")
            rows = rows[:PAGE]
            self.pending = {'relay': self.name, 'epoch': state['epoch'], 'rows': rows} if rows else None
            return {'staged': len(rows)}

    def send(self):
        with self.lock:
            if self.pending is None:
                raise Conflict('no staged batch')
            delivered = request(self.sink, '/accept', self.pending)
            self.pending = None
            return delivered

    def reserve(self, expected, after, through):
        expected, after, through = reserved_range(expected, after, through)
        with self.lock:
            state = self.view()
            held = state['reservation']
            if held is not None and held['expected'] == expected:
                if (held['after'], held['through']) != (after, through):
                    raise Conflict('reservation already held for this generation')
                if state['epoch'] != expected:
                    raise Conflict('stale reservation generation')
                return {'expected': expected, 'after': after, 'through': through}
            if state['epoch'] != expected:
                raise Conflict('stale reservation generation')
            if state['relay'] == self.name:
                raise Conflict('primary relay cannot reserve')
            rows = self.fetch_range(after, through)
            return request(self.sink, '/reserve', {'relay': self.name, 'expected': expected,
                                                   'after': after, 'through': through, 'rows': rows})

    def fetch_range(self, after, through):
        rows, at = [], after
        while at < through:
            page = request(self.source, f'/page?after={at}')
            for row in page:
                if row[0] != at + 1:
                    raise Conflict('source has not confirmed the full range')
                rows.append(row)
                at += 1
                if at == through:
                    return rows
            if len(page) < PAGE:
                break
        raise Conflict('source has not confirmed the full range')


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
        except NotFound as error:
            data, status = {'error': str(error)}, 404
        except FloorConflict as error:
            data, status = {'error': str(error), 'floor': error.floor}, 409
        except Conflict as error:
            data, status = {'error': str(error)}, 409
        except (ValueError, RecursionError) as error:
            data, status = {'error': str(error)}, 400
        except HTTPError as error:
            with error:
                data, status = json.load(error), error.code
        except (URLError, TimeoutError, HTTPException):
            data, status = {'error': 'upstream unavailable'}, 503
        raw = json.dumps(data).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def payload(self, limit=32768):
        size = int(self.headers.get('Content-Length', '0'))
        if not 1 <= size <= limit:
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
            if action == ('GET', '/reserved'):
                return role.inspect(parse_qs(url.query).get('relay', [None])[0])
            if action == ('POST', '/switch'):
                body = self.payload()
                reserved = body.get('reserved', False)
                if not isinstance(reserved, bool):
                    raise ValueError('invalid reserved flag')
                return role.switch(body.get('expected'), body.get('relay'), reserved)
            if action == ('POST', '/reserve'):
                body = self.payload(limit=1 << 20)
                return role.reserve(body.get('relay'), body.get('expected'), body.get('after'),
                                    body.get('through'), body.get('rows'))
            if action == ('POST', '/accept'):
                body = self.payload()
                return role.accept(body.get('relay'), body.get('epoch'), body.get('rows'))
            if action == ('POST', '/audit/open'):
                body = self.payload()
                return role.open_claim(body.get('after'), body.get('through'))
            if action == ('GET', '/audit/page'):
                query = parse_qs(url.query)
                after = query['after'][0] if 'after' in query else None
                return role.audit_page(query.get('id', [None])[0],
                                       None if after is None else int(after))
            if action == ('POST', '/audit/close'):
                return role.close_claim(self.payload().get('id'))
            if action == ('POST', '/compact'):
                return role.compact(self.payload().get('through'))
        if isinstance(role, Relay):
            if action == ('POST', '/stage'):
                return role.stage()
            if action == ('POST', '/send'):
                return role.send()
            if action == ('POST', '/reserve'):
                body = self.payload()
                return role.reserve(body.get('expected'), body.get('after'), body.get('through'))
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
