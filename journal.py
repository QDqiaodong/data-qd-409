"""A durable source journal and a fenced downstream ingestion cursor."""

from contextlib import closing, contextmanager
import json
import sqlite3

PAGE = 16
RESERVE = 64
MAX_ID = (1 << 63) - 1
RELAYS = ('a', 'b')


class Conflict(ValueError):
    pass


def cursor(value):
    if type(value) is not int or not 0 <= value <= MAX_ID:
        raise ValueError('invalid sequence or generation')
    return value


def body(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128:
        raise ValueError('expected 1–128 characters')
    value.encode('utf-8')
    return value


def reserved_range(expected, after, through):
    cursor(expected)
    cursor(after)
    cursor(through)
    if not 1 <= through - after <= RESERVE:
        raise ValueError('reservation must cover 1–64 events')
    return expected, after, through


class Journal:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('journal requires WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS relay(id INTEGER PRIMARY KEY CHECK(id=1), name TEXT, epoch INTEGER);
                CREATE TABLE IF NOT EXISTS reserve(
                    relay TEXT PRIMARY KEY,
                    expected INTEGER NOT NULL,
                    after INTEGER NOT NULL,
                    through INTEGER NOT NULL,
                    rows TEXT NOT NULL,
                    active INTEGER NOT NULL DEFAULT 0);
                INSERT OR IGNORE INTO relay VALUES(1,'a',0);
            ''')

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.execute('PRAGMA synchronous=FULL')
        return db

    @contextmanager
    def transaction(self, write=False):
        with closing(self.connect()) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def page(self, after):
        with self.transaction() as db:
            return [list(entry) for entry in db.execute('SELECT seq,value FROM events WHERE seq>? ORDER BY seq LIMIT ?',
                                                        (cursor(after), PAGE))]


class Source(Journal):
    def append(self, value):
        with self.transaction(write=True) as db:
            return db.execute('INSERT INTO events(value) VALUES(?)', (body(value),)).lastrowid


class Sink(Journal):
    @staticmethod
    def status(db):
        name, epoch = db.execute('SELECT name,epoch FROM relay').fetchone()
        (head,) = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()
        return {'relay': name, 'epoch': epoch, 'head': head}

    def checkpoint(self):
        with self.transaction() as db:
            return self.status(db)

    def switch(self, expected, relay, reserved=False):
        cursor(expected)
        if relay not in RELAYS:
            raise ValueError('unknown relay')
        with self.transaction(write=True) as db:
            current = self.status(db)
            if current['epoch'] != expected:
                raise Conflict('stale takeover')
            if reserved:
                row = db.execute('SELECT expected,after FROM reserve WHERE relay=?',
                                 (relay,)).fetchone()
                if row is None or row[0] != expected:
                    raise Conflict('target relay holds no reservation for this generation')
                if current['head'] < row[1]:
                    raise Conflict('sink has not reached the reserved start')
                db.execute('UPDATE reserve SET active=1 WHERE relay=?', (relay,))
            if current['relay'] != relay:
                db.execute('DELETE FROM reserve WHERE relay<>?', (relay,))
                if not reserved:
                    db.execute('DELETE FROM reserve WHERE relay=?', (relay,))
                db.execute('UPDATE relay SET name=?,epoch=?', (relay, cursor(expected + 1)))
            return self.status(db)

    def inspect(self, relay):
        if relay not in RELAYS:
            raise ValueError('unknown relay')
        with self.transaction() as db:
            state = self.status(db)
            row = db.execute('SELECT expected,after,through,rows,active FROM reserve WHERE relay=?',
                             (relay,)).fetchone()
            held = None
            if row is not None:
                expected, after, through, rows, active = row
                held = {'expected': expected, 'after': after, 'through': through,
                        'rows': json.loads(rows), 'active': bool(active)}
            return {**state, 'reservation': held}

    def reserve(self, relay, expected, after, through, rows):
        expected, after, through = reserved_range(expected, after, through)
        if relay not in RELAYS:
            raise ValueError('unknown relay')
        if not isinstance(rows, list) or len(rows) != through - after:
            raise ValueError('reservation rows do not match range')
        previous = after
        for row in rows:
            if not isinstance(row, list) or len(row) != 2:
                raise ValueError('invalid event')
            seq = cursor(row[0])
            body(row[1])
            if seq != previous + 1:
                raise ValueError('reservation is not contiguous')
            previous = seq
        with self.transaction(write=True) as db:
            state = self.status(db)
            if state['relay'] == relay:
                raise Conflict('primary relay cannot reserve')
            if state['epoch'] != expected:
                raise Conflict('stale reservation generation')
            prior = db.execute('SELECT expected,after,through FROM reserve WHERE relay=?', (relay,)).fetchone()
            if prior is not None and prior[0] == expected:
                if (prior[1], prior[2]) != (after, through):
                    raise Conflict('reservation already held for this generation')
                return {'expected': expected, 'after': after, 'through': through}
            db.execute('DELETE FROM reserve WHERE relay=?', (relay,))
            db.execute('INSERT INTO reserve(relay,expected,after,through,rows,active) VALUES(?,?,?,?,?,0)',
                       (relay, expected, after, through, json.dumps(rows)))
            return {'expected': expected, 'after': after, 'through': through}

    def accept(self, relay, epoch, rows):
        cursor(epoch)
        if not isinstance(rows, list) or not 1 <= len(rows) <= PAGE:
            raise ValueError('invalid batch size')
        previous = None
        for row in rows:
            if not isinstance(row, list) or len(row) != 2:
                raise ValueError('invalid event')
            seq = cursor(row[0])
            body(row[1])
            if not seq or (previous is not None and seq != previous + 1):
                raise ValueError('batch is not contiguous')
            previous = seq
        with self.transaction(write=True) as db:
            state = self.status(db)
            if (state['relay'], state['epoch']) != (relay, epoch):
                raise Conflict('relay no longer owns delivery')
            head = state['head']
            for seq, value in rows:
                if seq <= head:
                    prior = db.execute('SELECT value FROM events WHERE seq=?', (seq,)).fetchone()
                    if prior != (value,):
                        raise Conflict('replayed sequence differs from receipt')
                elif seq == head + 1:
                    db.execute('INSERT INTO events VALUES(?,?)', (seq, value))
                    head = seq
                else:
                    raise Conflict('delivery would skip an event')
            return {'head': head}
