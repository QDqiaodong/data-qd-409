"""Run the source, sink and two independent relay endpoints."""

import argparse
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Lock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from urllib.request import Request, urlopen

from journal import (Conflict, FloorConflict, Gone, NotFound, PAGE, RELAYS,
                     SCAN_REQUEST_LIMIT, Sink, Source, SourceMove,
                     WithdrawUncertain, reserved_range)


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

    def scan_ranges(self, low, high):
        return request(self.source, f'/scan/ranges?from={low}&to={high}')

    def stage(self):
        with self.lock:
            state = self.view()
            if state['relay'] != self.name:
                raise Conflict('standby relay cannot stage delivery')
            rows = self.suffix(state)
            scans = []
            if not rows:
                rows = request(self.source,
                               f"/page?after={state['head']}&relay={self.name}"
                               f"&epoch={state['epoch']}")
                if rows:
                    scans = self.scan_ranges(rows[0][0], rows[-1][0])
            rows = rows[:PAGE]
            self.pending = ({'relay': self.name, 'epoch': state['epoch'],
                             'rows': rows, 'scans': scans} if rows else None)
            return {'staged': len(rows)}

    def send(self):
        with self.lock:
            if self.pending is None:
                raise Conflict('no staged batch')
            pending = self.pending
            delivered = request(self.sink, '/accept', pending)
            self.pending = None
            if pending.get('scans'):
                # Tell the source which round bodies this generation has
                # confirmed, so a restarted same identity/generation pages
                # only the fragments still missing. The sink receipt is the
                # durable delivery guarantee; a lost acknowledgement heals
                # through exact replay and the next acknowledgement.
                try:
                    request(self.source, '/scan/ack', {
                        'relay': pending['relay'], 'epoch': pending['epoch'],
                        'rows': pending['rows']})
                except (HTTPError, URLError, TimeoutError, HTTPException, OSError):
                    pass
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
            scans = self.scan_ranges(after + 1, through)
            return request(self.sink, '/reserve', {'relay': self.name, 'expected': expected,
                                                   'after': after, 'through': through,
                                                   'rows': rows, 'scans': scans})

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
        except Gone as error:
            data, status = {'error': str(error)}, 410
        except FloorConflict as error:
            data, status = {'error': str(error), 'floor': error.floor}, 409
        except Conflict as error:
            data, status = {'error': str(error)}, 409
        except WithdrawUncertain as error:
            data, status = {'error': str(error)}, 503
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
        if isinstance(role, SourceMove):
            if action == ('GET', '/source-move'):
                return role.move_status()
            if action == ('POST', '/source-move/activate'):
                # The request carries no parameters; a JSON object is the only
                # accepted shape and every malformed body is a 400.
                self.payload()
                return role.activate_move()
        if action == ('GET', '/page') and isinstance(role, (Source, Sink, SourceMove)):
            query = parse_qs(url.query)
            after = int(query.get('after', ['0'])[0])
            if isinstance(role, (Source, SourceMove)):
                relay = query.get('relay', [None])[0]
                epoch_raw = query.get('epoch', [None])[0]
                epoch = None if epoch_raw is None else int(epoch_raw)
                return role.page(after, relay=relay, epoch=epoch)
            return role.page(after)
        if isinstance(role, (Source, SourceMove)) and action == ('POST', '/append'):
            return {'seq': role.append(self.payload().get('value'))}
        if isinstance(role, (Source, SourceMove)) and action == ('POST', '/scan'):
            body = self.payload(limit=SCAN_REQUEST_LIMIT)
            withdrawable = body.get('withdrawable', False)
            if not isinstance(withdrawable, bool):
                raise ValueError('withdrawable must be a boolean')
            return role.scan(body.get('scanId'), body.get('values'), withdrawable)
        if isinstance(role, (Source, SourceMove)) and action == ('POST', '/scan/withdraw'):
            return role.withdraw(self.payload().get('scanId'))
        if isinstance(role, (Source, SourceMove)) and action == ('GET', '/scan/ranges'):
            query = parse_qs(url.query)
            try:
                low = int(query['from'][0])
                high = int(query['to'][0])
            except (KeyError, IndexError, ValueError):
                raise ValueError('scan range requires from and to')
            return role.scan_ranges(low, high)
        if isinstance(role, (Source, SourceMove)) and action == ('POST', '/scan/ack'):
            body = self.payload()
            return role.acknowledge(body.get('relay'), body.get('epoch'), body.get('rows'))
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
                                    body.get('through'), body.get('rows'), body.get('scans'))
            if action == ('POST', '/accept'):
                body = self.payload()
                return role.accept(body.get('relay'), body.get('epoch'), body.get('rows'),
                                   body.get('scans'))
            if action == ('POST', '/scan/withdraw'):
                return role.withdraw(self.payload().get('scanId'))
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
    parser.add_argument('--sink',
                        help='receiver address (HOST:PORT); sources use it to '
                             'coordinate POST /scan/withdraw')
    parser.add_argument('--move-to', dest='move_to', default=None,
                        help='replicate the source into this target database '
                             'and migrate it via /source-move/activate')
    parser.add_argument('--bind', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    if args.role in RELAYS and not args.sink:
        parser.error('relays require --sink')
    if args.move_to is not None and args.role != 'source':
        parser.error('--move-to is only supported by the source role')
    if args.role in RELAYS:
        backend = Relay(args.role, args.target, args.sink)
    elif args.role == 'source':
        backend = (SourceMove(args.target, args.move_to, sink_address=args.sink)
                   if args.move_to
                   else Source(args.target, sink_address=args.sink))
    else:
        backend = Sink(args.target)
    with ThreadingHTTPServer((args.bind, args.port), Handler) as server:
        server.backend = backend
        server.serve_forever()


if __name__ == '__main__':
    main()
