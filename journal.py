"""A durable source journal and a fenced downstream ingestion cursor."""

from contextlib import closing, contextmanager
import sqlite3

PAGE = 16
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


class Journal:
    def __init__(self, path):
        self.path = path
        with closing(self.connect()) as db:
            if db.execute('PRAGMA journal_mode=WAL').fetchone()[0] != 'wal':
                raise RuntimeError('journal requires WAL')
            db.executescript('''
                CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS relay(id INTEGER PRIMARY KEY CHECK(id=1), name TEXT, epoch INTEGER);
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

    def switch(self, expected, relay):
        cursor(expected)
        if relay not in RELAYS:
            raise ValueError('unknown relay')
        with self.transaction(write=True) as db:
            current = self.status(db)
            if current['epoch'] != expected:
                raise Conflict('stale takeover')
            if current['relay'] != relay:
                db.execute('UPDATE relay SET name=?,epoch=?', (relay, cursor(expected + 1)))
            return self.status(db)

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
