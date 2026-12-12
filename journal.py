"""A durable source journal and a fenced downstream ingestion cursor."""

from array import array
from contextlib import closing, contextmanager
import http.client
import json
import os
import re
import sqlite3
import tempfile
import time
import uuid
import zlib
from threading import Event, Lock, Thread
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen, pathname2url

PAGE = 16
RESERVE = 64
MAX_ID = (1 << 63) - 1
RELAYS = ('a', 'b')
COMPACT_CHUNK = 64
CLAIMS = 2

ARCHIVE_MAGIC = b'QD4\x01'
ARCHIVE_BLOCKS = 128
ARCHIVE_RECORDS = 1024
ARCHIVE_BODY = 526336
ARCHIVE_MAX_SEQ = (1 << 64) - 1
RECONCILE_MAX = 65536
RECONCILE_BUFFER = 65536

SCAN_MIN = 17
SCAN_MAX = 64
SCAN_ID_MAX = 48
SCAN_LIMIT = 4096
SCAN_REQUEST_LIMIT = 128 * 1024
SCAN_ID_RE = re.compile(r'[A-Za-z0-9._-]{1,48}\Z')

MOVE_BATCH = 512
MOVE_IDLE_POLL = 0.02
MOVE_FAULT_BACKOFF = 0.2
MOVE_CUTOVER_DEADLINE = 3.0
MOVE_STATE_TABLE = 'source_move'

WITHDRAW_TIMEOUT = 10.0


class Conflict(ValueError):
    pass


class FloorConflict(Conflict):
    """Ordinary pagination tried to read history below the retained floor."""

    def __init__(self, floor):
        super().__init__('history compacted')
        self.floor = floor


class NotFound(LookupError):
    pass


class Gone(Exception):
    """A round that was successfully withdrawn: an identical scan retry is 410."""


class WithdrawUncertain(Exception):
    """The withdrawal outcome could not be determined; retry the same request."""


def post_json(address, path, obj, timeout=WITHDRAW_TIMEOUT):
    """POST a JSON object to a trusted local service and parse its JSON reply."""
    payload = json.dumps(obj).encode('utf-8')
    request = Request(f'http://{address}{path}', data=payload,
                     headers={'Content-Type': 'application/json'})
    with urlopen(request, timeout=timeout) as response:
        return json.load(response)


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


def _read_exact(stream, size):
    """Read up to ``size`` bytes from a forward-only stream.

    Short reads are not EOF; only an empty read ends the stream.  A short
    result therefore means the stream ended in the middle of a field.  The
    buffer is grown in place so a stream that dribbles a byte at a time cannot
    blow up the reader's memory.
    """
    buf = bytearray()
    while len(buf) < size:
        chunk = stream.read(size - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def scan_descriptors(value):
    """Validate relay-supplied scan range metadata."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError('invalid scan descriptors')
    intervals = []
    for item in value:
        if not isinstance(item, dict):
            raise ValueError('invalid scan descriptor')
        scan_id = item.get('scanId')
        if not isinstance(scan_id, str) or SCAN_ID_RE.fullmatch(scan_id) is None:
            raise ValueError('invalid scanId')
        first, last = cursor(item.get('first')), cursor(item.get('last'))
        if first < 1 or last < first:
            raise ValueError('invalid scan range')
        intervals.append((scan_id, first, last))
    return intervals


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
    def __init__(self, path, sink_address=None):
        super().__init__(path)
        # When configured with the receiver address this source serves the
        # operator-facing POST /scan/withdraw coordination endpoint.
        self.sink_address = sink_address
        self._withdraw_lock = Lock()
        with closing(self.connect()) as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS scans(
                    scan_id TEXT PRIMARY KEY,
                    first INTEGER NOT NULL,
                    last INTEGER NOT NULL,
                    payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS scan_acks(
                    relay TEXT NOT NULL,
                    epoch INTEGER NOT NULL,
                    seq INTEGER NOT NULL,
                    PRIMARY KEY (relay, epoch, seq)) WITHOUT ROWID;
                CREATE TABLE IF NOT EXISTS scan_withdrawals(
                    scan_id TEXT PRIMARY KEY,
                    first INTEGER NOT NULL,
                    last INTEGER NOT NULL,
                    created REAL NOT NULL);
            ''')
            # Migrate databases written before the withdrawable marker existed.
            columns = {row[1] for row in db.execute('PRAGMA table_info(scans)')}
            if 'withdrawable' not in columns:
                db.execute('ALTER TABLE scans ADD COLUMN withdrawable '
                           'INTEGER NOT NULL DEFAULT 0')
            db.commit()

    def page(self, after, relay=None, epoch=None):
        after = cursor(after)
        with self.transaction() as db:
            # A resumed primary with the same identity and generation must not
            # be re-served scan bodies its earlier /send already confirmed.
            if relay is not None and epoch is not None:
                epoch = cursor(epoch)
                return [list(entry) for entry in db.execute(
                    '''SELECT e.seq, e.value FROM events e
                       WHERE e.seq > ?
                         AND NOT EXISTS (SELECT 1 FROM scan_acks k
                                         WHERE k.relay = ? AND k.epoch = ?
                                           AND k.seq = e.seq)
                       ORDER BY e.seq LIMIT ?''',
                    (after, relay, epoch, PAGE))]
            return [list(entry) for entry in db.execute(
                'SELECT seq,value FROM events WHERE seq>? ORDER BY seq LIMIT ?',
                (after, PAGE))]

    def scan(self, scan_id, values, withdrawable=False):
        if not isinstance(scan_id, str) or SCAN_ID_RE.fullmatch(scan_id) is None:
            raise ValueError('scanId must be 1–48 of A–Z a–z 0–9 . _ -')
        if not isinstance(withdrawable, bool):
            raise ValueError('withdrawable must be a boolean')
        if not isinstance(values, list) or not SCAN_MIN <= len(values) <= SCAN_MAX:
            raise ValueError('scan must provide 17–64 values')
        bodies = [body(value) for value in values]
        encoded = json.dumps(bodies, ensure_ascii=False)
        with self.transaction(write=True) as db:
            prior = db.execute('SELECT first,last,payload,withdrawable '
                               'FROM scans WHERE scan_id=?',
                               (scan_id,)).fetchone()
            if prior is not None:
                first, last, stored, stored_flag = prior
                # The withdrawable marker is confirmed with the scanId exactly
                # like the payload: a retry may not rewrite either one.
                if json.loads(stored) != bodies or bool(stored_flag) != withdrawable:
                    raise Conflict('scanId already used with different content')
                withdrawn = db.execute(
                    'SELECT 1 FROM scan_withdrawals WHERE scan_id=?',
                    (scan_id,)).fetchone()
                if withdrawn is not None:
                    raise Gone('scan round was withdrawn')
                return {'first': first, 'last': last}
            count = db.execute('SELECT count(*) FROM scans').fetchone()[0]
            if count >= SCAN_LIMIT:
                raise Conflict('scan limit reached')
            first = db.execute('INSERT INTO events(value) VALUES(?)', (bodies[0],)).lastrowid
            for value in bodies[1:]:
                db.execute('INSERT INTO events(value) VALUES(?)', (value,))
            last = first + len(bodies) - 1
            db.execute('INSERT INTO scans(scan_id,first,last,payload,withdrawable) '
                       'VALUES(?,?,?,?,?)',
                       (scan_id, first, last, encoded, 1 if withdrawable else 0))
            return {'first': first, 'last': last}

    def withdraw(self, scan_id):
        """Operator withdrawal of one voided, partially delivered round.

        The receiver makes the atomic decision against a concurrently
        committing final batch; this source persists the same interval so a
        lost reply or a force-restart still yields it on the identical retry.
        """
        if not isinstance(scan_id, str) or SCAN_ID_RE.fullmatch(scan_id) is None:
            raise ValueError('scanId must be 1–48 of A–Z a–z 0–9 . _ -')
        with self._withdraw_lock:
            with self.transaction() as db:
                row = db.execute(
                    '''SELECT s.first, s.last, s.withdrawable, w.first
                       FROM scans s
                       LEFT JOIN scan_withdrawals w ON w.scan_id = s.scan_id
                       WHERE s.scan_id=?''', (scan_id,)).fetchone()
            if row is None:
                raise NotFound('unknown scanId')
            first, last, withdrawable, marker_first = row
            if marker_first is not None:
                # The source-side decision is durable: answer from local state
                # even if the receiver is currently unreachable.
                return {'scanId': scan_id, 'first': first, 'last': last}
            if not bool(withdrawable):
                raise Conflict('scan round is not marked withdrawable')
            if not self.sink_address:
                raise WithdrawUncertain('source has no sink address configured')
            try:
                outcome = post_json(self.sink_address, '/scan/withdraw',
                                    {'scanId': scan_id})
            except HTTPError as error:
                try:
                    with error:
                        detail = json.load(error).get('error')
                except Exception:
                    detail = None
                if error.code == 409:
                    raise Conflict(detail or 'scan round cannot be withdrawn')
                if error.code == 404:
                    # The receiver never registered the round: it has not
                    # partially arrived, so the withdrawal condition fails.
                    raise Conflict('scan round has not partially reached the sink')
                if error.code == 400:
                    raise ValueError(detail or 'invalid scanId')
                raise WithdrawUncertain('sink withdrawal result is unknown')
            except (URLError, http.client.HTTPException, OSError) as error:
                raise WithdrawUncertain(f'sink withdrawal unavailable: {error}')
            try:
                with self.transaction(write=True) as db:
                    db.execute(
                        'INSERT OR IGNORE INTO scan_withdrawals'
                        '(scan_id,first,last,created) VALUES(?,?,?,?)',
                        (scan_id, outcome['first'], outcome['last'], time.time()))
            except sqlite3.Error as error:
                # The sink already decided; the identical retry reconciles the
                # local marker instead of reporting a hard failure.
                raise WithdrawUncertain(f'withdrawal marker could not be persisted: {error}')
            return {'scanId': scan_id, 'first': outcome['first'],
                    'last': outcome['last']}

    def scan_ranges(self, low, high):
        """Scan descriptors whose contiguous range intersects inclusive [low, high]."""
        low, high = cursor(low), cursor(high)
        if low > high:
            raise ValueError('invalid scan range bounds')
        with self.transaction() as db:
            return [{'scanId': scan_id, 'first': first, 'last': last}
                    for scan_id, first, last in db.execute(
                        '''SELECT scan_id,first,last FROM scans
                           WHERE first <= ? AND last >= ? ORDER BY first''',
                        (high, low))]

    def acknowledge(self, relay, epoch, rows):
        """Record that a relay/generation successfully delivered scan rows."""
        if not isinstance(relay, str) or not 1 <= len(relay) <= 64:
            raise ValueError('invalid relay identity')
        epoch = cursor(epoch)
        if not isinstance(rows, list) or not rows:
            raise ValueError('invalid acknowledgement batch')
        recorded = 0
        with self.transaction(write=True) as db:
            for row in rows:
                if not isinstance(row, list) or len(row) != 2:
                    raise ValueError('invalid event')
                seq = cursor(row[0])
                value = body(row[1])
                scan = db.execute('SELECT 1 FROM scans WHERE first<=? AND last>=?',
                                   (seq, seq)).fetchone()
                if scan is None:
                    continue
                stored = db.execute('SELECT value FROM events WHERE seq=?', (seq,)).fetchone()
                if stored is None or stored[0] != value:
                    raise Conflict('acknowledged row differs from source')
                db.execute('INSERT OR IGNORE INTO scan_acks(relay,epoch,seq) VALUES(?,?,?)',
                           (relay, epoch, seq))
                recorded += 1
        return {'acked': recorded}

    def append(self, value):
        with self.transaction(write=True) as db:
            return db.execute('INSERT INTO events(value) VALUES(?)', (body(value),)).lastrowid


class SourceMove:
    """Online migration of a :class:`Source` journal onto one target database.

    The original database keeps serving every request until
    :meth:`activate_move` commits the cutover.  A background replicator mirrors
    the events, scan-round records and per-relay/generation acknowledgements
    into the target.  Request paths never touch the target, so a temporarily
    unwritable target cannot add latency or failures to instrument traffic.

    Cutover ordering:

    * every mutating call (``append``/``scan``/``acknowledge``) takes
      ``_write_gate`` around its commit and dispatch;
    * activation pauses the background replicator, drains the target and,
      inside the same gate, re-drains, compares all replicated tables exactly
      and writes the ``active=target`` marker into the target before flipping
      the serving pointer;
    * a write that acquired the gate before the flip is therefore fully
      replicated and verified; a write acquiring it afterwards is served by the
      target directly.  No successful write can collide or be lost.

    The active location is recorded durably in the target, so reopening the
    same pair after a kill reports the real location and either resumes the
    migration (``original``) or serves the target (``target``).
    """

    def __init__(self, original_path, target_path, sink_address=None):
        self.original_path = os.fspath(original_path)
        self.target_path = os.fspath(target_path)
        self.sink_address = sink_address
        if os.path.abspath(self.original_path) == os.path.abspath(self.target_path):
            raise ValueError('move target must be a different database path')
        self.original = Source(self.original_path, sink_address=sink_address)
        self._ensure_state_table(self.original)
        self._target = None
        self._target_lock = Lock()
        self._sync_lock = Lock()
        self._write_gate = Lock()
        self._activate_gate = Lock()
        self._stop = Event()
        self._pause = Event()
        self._thread = None
        self.active = 'original'
        self.serving = self.original
        if self._read_marker(self.target_path) == 'target':
            # The pair was reopened after a committed cutover: the target is
            # the effective source and the old member is no longer written.
            self.active = 'target'
            self.serving = self._open_target()
        else:
            self._thread = Thread(target=self._replicate_loop,
                                  name='source-move-replicator', daemon=True)
            self._thread.start()

    # -- durable move state -------------------------------------------------

    @staticmethod
    def _ensure_state_table(source):
        with closing(source.connect()) as db:
            db.execute(f'CREATE TABLE IF NOT EXISTS {MOVE_STATE_TABLE}'
                       '(key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            db.commit()

    @staticmethod
    def _read_marker(path):
        """Read the cutover marker without creating or writing the database."""
        try:
            uri = 'file:' + pathname2url(os.path.abspath(path)) + '?mode=ro'
            conn = sqlite3.connect(uri, uri=True, timeout=1)
        except sqlite3.Error:
            return None
        try:
            row = conn.execute(
                f'SELECT value FROM {MOVE_STATE_TABLE} WHERE key=?',
                ('active',)).fetchone()
            return row[0] if row is not None else None
        except sqlite3.Error:
            return None
        finally:
            conn.close()

    def _open_target(self):
        with self._target_lock:
            if self._target is None:
                target = Source(self.target_path, sink_address=self.sink_address)
                self._ensure_state_table(target)
                self._target = target
            return self._target

    def close(self):
        self._stop.set()
        self._pause.clear()
        if self._thread is not None:
            self._thread.join(timeout=2)

    # -- replication --------------------------------------------------------

    def _copy_event_batch(self, src, dst):
        # Events are copied in seq order and every batch commits atomically,
        # so the target's event table is always a contiguous prefix.
        with dst.transaction() as db:
            have = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
        with src.transaction() as db:
            rows = db.execute(
                'SELECT seq,value FROM events WHERE seq>? ORDER BY seq LIMIT ?',
                (have, MOVE_BATCH)).fetchall()
        if not rows:
            return 0
        with dst.transaction(write=True) as db:
            db.executemany('INSERT INTO events(seq,value) VALUES(?,?)', rows)
        return len(rows)

    def _sync_events(self, src, dst):
        copied = 0
        while True:
            batch = self._copy_event_batch(src, dst)
            copied += batch
            if batch < MOVE_BATCH:
                return copied

    def _sync_scans(self, src, dst):
        # Scan identifiers are immutable (a changed payload or withdrawable
        # marker is rejected at the source), so only newly seen rounds need
        # copying; their stored payload and marker are copied verbatim to
        # preserve retry/conflict/410 semantics.
        with src.transaction() as db:
            rows = db.execute(
                'SELECT scan_id,first,last,payload,withdrawable FROM scans').fetchall()
        with dst.transaction() as db:
            known = {row[0] for row in db.execute('SELECT scan_id FROM scans')}
        missing = [row for row in rows if row[0] not in known]
        for start in range(0, len(missing), MOVE_BATCH):
            chunk = missing[start:start + MOVE_BATCH]
            with dst.transaction(write=True) as db:
                db.executemany(
                    'INSERT OR IGNORE INTO scans'
                    '(scan_id,first,last,payload,withdrawable) VALUES(?,?,?,?,?)', chunk)
        return len(missing)

    def _sync_withdrawals(self, src, dst):
        # Durable withdrawal markers are part of the served source state and
        # must reach the target before it may take over.
        with src.transaction() as db:
            rows = db.execute(
                'SELECT scan_id,first,last,created FROM scan_withdrawals').fetchall()
        with dst.transaction() as db:
            known = {row[0] for row in db.execute('SELECT scan_id FROM scan_withdrawals')}
        missing = [row for row in rows if row[0] not in known]
        for start in range(0, len(missing), MOVE_BATCH):
            chunk = missing[start:start + MOVE_BATCH]
            with dst.transaction(write=True) as db:
                db.executemany(
                    'INSERT OR IGNORE INTO scan_withdrawals'
                    '(scan_id,first,last,created) VALUES(?,?,?,?)', chunk)
        return len(missing)

    def _sync_acks(self, src, dst):
        # The per-relay/generation filter receipts are part of the confirmed
        # source state and must reach the target before it may take over.
        with src.transaction() as db:
            rows = db.execute(
                'SELECT relay,epoch,seq FROM scan_acks').fetchall()
        with dst.transaction() as db:
            known = set(db.execute('SELECT relay,epoch,seq FROM scan_acks'))
        missing = [row for row in rows if tuple(row) not in known]
        for start in range(0, len(missing), MOVE_BATCH):
            chunk = missing[start:start + MOVE_BATCH]
            with dst.transaction(write=True) as db:
                db.executemany(
                    'INSERT OR IGNORE INTO scan_acks(relay,epoch,seq) '
                    'VALUES(?,?,?)', chunk)
        return len(missing)

    def _sync_all(self, target):
        self._sync_events(self.original, target)
        self._sync_scans(self.original, target)
        self._sync_acks(self.original, target)
        self._sync_withdrawals(self.original, target)

    def _verify_complete(self, target):
        """Exact row-set equality for every table the source serves from."""
        statements = (
            'SELECT seq,value FROM events ORDER BY seq',
            'SELECT scan_id,first,last,payload,withdrawable FROM scans ORDER BY scan_id',
            'SELECT relay,epoch,seq FROM scan_acks ORDER BY relay,epoch,seq',
            'SELECT scan_id,first,last,created FROM scan_withdrawals ORDER BY scan_id',
        )
        for statement in statements:
            with self.original.transaction() as source_db, \
                    target.transaction() as target_db:
                source_rows = source_db.execute(statement).fetchall()
                target_rows = target_db.execute(statement).fetchall()
            if source_rows != target_rows:
                return False
        return True

    def _replicate_loop(self):
        while not self._stop.is_set():
            if self._pause.is_set():
                self._stop.wait(MOVE_IDLE_POLL)
                continue
            try:
                target = self._open_target()
                # Serialize against an activation-driven drain so two threads
                # never apply the same batch to the target at once.
                with self._sync_lock:
                    copied = (self._sync_events(self.original, target)
                              + self._sync_scans(self.original, target)
                              + self._sync_acks(self.original, target)
                              + self._sync_withdrawals(self.original, target))
            except Exception:
                # Read-only or unavailable target volume: keep serving the
                # original and retry; no exception ever reaches request threads.
                self._stop.wait(MOVE_FAULT_BACKOFF)
                continue
            self._stop.wait(MOVE_IDLE_POLL if copied == 0 else 0)

    # -- operator API -------------------------------------------------------

    def move_status(self):
        if self.active == 'target':
            return {'active': 'target', 'ready': True}
        try:
            target = self._target if self._target is not None else self._open_target()
            ready = self._verify_complete(target)
        except Exception:
            ready = False
        return {'active': 'original', 'ready': ready}

    def _commit_cutover(self, target):
        # The target marker is the durable linearization point: once this
        # transaction commits the target is the effective source, even if the
        # activating HTTP response is lost to a kill.
        with target.transaction(write=True) as db:
            db.execute(f'CREATE TABLE IF NOT EXISTS {MOVE_STATE_TABLE}'
                        '(key TEXT PRIMARY KEY, value TEXT NOT NULL)')
            db.execute(f'INSERT OR REPLACE INTO {MOVE_STATE_TABLE}(key,value) '
                       "VALUES('active','target')")
            db.execute(f'INSERT OR REPLACE INTO {MOVE_STATE_TABLE}(key,value) '
                       "VALUES('cutover_at',?)", (repr(time.time()),))
        self.active = 'target'
        self.serving = target
        # Record the decision on the old member too, best effort; the target
        # marker above is authoritative if this write cannot land.
        try:
            self._ensure_state_table(self.original)
            with self.original.transaction(write=True) as db:
                db.execute(f'INSERT OR REPLACE INTO {MOVE_STATE_TABLE}(key,value) '
                           "VALUES('active','target')")
        except sqlite3.Error:
            pass
        self._stop.set()

    def activate_move(self):
        """Switch serving to the target once it can stand alone.

        A target that is missing any confirmed event, round record or ack
        (or cannot be written) raises :class:`Conflict` -> HTTP 409 and the
        original keeps serving.  Repeating the call after a committed cutover
        is idempotent.
        """
        with self._activate_gate:
            if self.active == 'target':
                return {'active': 'target', 'ready': True}
            self._pause.set()
            try:
                try:
                    target = self._open_target()
                except Exception as exc:
                    raise Conflict('move target database is unavailable') from exc
                # The sync lock excludes the background replicator for the whole
                # drain; the write gate excludes serving mutations at the
                # barrier.  Together they make the verify->marker->flip sequence
                # a single linearization point.
                with self._sync_lock:
                    deadline = time.monotonic() + MOVE_CUTOVER_DEADLINE
                    while True:
                        try:
                            with self._write_gate:
                                # No serving mutation can commit while this
                                # block runs; copy everything committed up to
                                # the barrier and verify the exact replica.
                                self._sync_all(target)
                                if self._verify_complete(target):
                                    self._commit_cutover(target)
                                    return {'active': 'target', 'ready': True}
                        except sqlite3.Error as exc:
                            raise Conflict(
                                f'move target cannot independently take over: {exc}') from exc
                        if time.monotonic() >= deadline:
                            raise Conflict(
                                'move target has not replicated the confirmed source state')
                        time.sleep(0.01)
            finally:
                if self.active != 'target':
                    self._pause.clear()

    # -- Source-compatible serving surface ----------------------------------

    def page(self, after, relay=None, epoch=None):
        return self.serving.page(after, relay=relay, epoch=epoch)

    def append(self, value):
        with self._write_gate:
            return self.serving.append(value)

    def scan(self, scan_id, values, withdrawable=False):
        if withdrawable:
            # Online migration serves databases without withdrawable rounds;
            # the marker and its coordination are not part of the move surface.
            raise Conflict('withdrawable scans are unavailable while migrating')
        with self._write_gate:
            return self.serving.scan(scan_id, values, withdrawable=False)

    def withdraw(self, scan_id):
        return self.serving.withdraw(scan_id)

    def scan_ranges(self, low, high):
        return self.serving.scan_ranges(low, high)

    def acknowledge(self, relay, epoch, rows):
        with self._write_gate:
            return self.serving.acknowledge(relay, epoch, rows)


def _archive_records(blob, count):
    """Split one block's body area into raw record bodies.

    Returns ``None`` when the record count, a length prefix, the UTF-8, the
    leftover bytes or an ``/append`` body rule is invalid: the block itself is
    then unusable, but the rest of the archive may still testify.
    """
    records = []
    pos, size = 0, len(blob)
    for _ in range(count):
        if pos + 2 > size:
            return None
        length = (blob[pos] << 8) | blob[pos + 1]
        pos += 2
        if pos + length > size:
            return None
        raw = blob[pos:pos + length]
        pos += length
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError:
            return None
        if not 1 <= len(text) <= 128:
            return None
        records.append(raw)
    if pos != size:
        return None
    return records


class Sink(Journal):
    def __init__(self, path):
        super().__init__(path)
        self.lock = Lock()
        with closing(self.connect()) as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS claims(
                    id TEXT PRIMARY KEY,
                    after INTEGER NOT NULL,
                    through INTEGER NOT NULL,
                    open INTEGER NOT NULL DEFAULT 1);
                CREATE TABLE IF NOT EXISTS scan_rounds(
                    scan_id TEXT PRIMARY KEY,
                    first INTEGER NOT NULL,
                    last INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS withdrawn(
                    scan_id TEXT PRIMARY KEY,
                    first INTEGER NOT NULL,
                    last INTEGER NOT NULL,
                    created REAL NOT NULL);
                INSERT OR IGNORE INTO meta VALUES('floor',0);
            ''')
            # Migrate databases from before whole-round delivery: every event
            # already stored was part of the public contiguous prefix.
            if db.execute("SELECT 1 FROM meta WHERE key='pub_head'").fetchone() is None:
                frontier = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
                db.execute('INSERT INTO meta VALUES(?,?)', ('pub_head', frontier))
                db.commit()
            # FULL auto-vacuum lets compaction hand free pages back to the
            # filesystem without a whole-database VACUUM on every request.
            migrate = db.execute('PRAGMA auto_vacuum').fetchone()[0] != 1
            if migrate:
                db.execute('PRAGMA auto_vacuum=FULL')
                db.execute('VACUUM')
        if migrate:
            self._checkpoint()

    @staticmethod
    def status(db):
        name, epoch = db.execute('SELECT name,epoch FROM relay').fetchone()
        return {'relay': name, 'epoch': epoch, 'head': Sink.public_head(db)}

    @staticmethod
    def floor(db):
        return db.execute("SELECT value FROM meta WHERE key='floor'").fetchone()[0]

    @staticmethod
    def public_head(db):
        """The durable end of the publicly visible contiguous prefix."""
        row = db.execute("SELECT value FROM meta WHERE key='pub_head'").fetchone()
        return 0 if row is None else row[0]

    @staticmethod
    def advance_public(db):
        """Extend the public prefix across completed whole rounds.

        Scan fragments are stored at their real sequences as soon as the
        current generation accepts them, but they stay outside the public
        prefix until every sequence of their round is present.  A withdrawn
        interval is a permanent hole: the frontier crosses its whole range
        without ever exposing a void body.
        """
        head = Sink.public_head(db)
        intervals = Sink.withdrawn_intervals(db)
        while True:
            nxt = head + 1
            void = Sink.withdrawn_at(intervals, nxt)
            if void is not None:
                head = void[1]
                continue
            if db.execute('SELECT 1 FROM events WHERE seq=?', (nxt,)).fetchone() is None:
                break
            scan = db.execute('SELECT first,last FROM scan_rounds WHERE first<=? AND last>=?',
                              (nxt, nxt)).fetchone()
            if scan is not None:
                first, last = scan
                present = db.execute(
                    'SELECT count(*) FROM events WHERE seq BETWEEN ? AND ?',
                    (first, last)).fetchone()[0]
                if present < last - first + 1:
                    break
            head += 1
        db.execute("UPDATE meta SET value=? WHERE key='pub_head'", (head,))
        return head

    @staticmethod
    def withdrawn_intervals(db):
        return [(first, last) for first, last in db.execute(
            'SELECT first,last FROM withdrawn ORDER BY first')]

    @staticmethod
    def withdrawn_at(intervals, seq):
        for first, last in intervals:
            if first <= seq <= last:
                return first, last
        return None

    @staticmethod
    def withdrawn_overlap(db, after, through):
        """Whether the ``(after, through]`` query range touches a void round."""
        return db.execute(
            'SELECT 1 FROM withdrawn WHERE first <= ? AND last > ? LIMIT 1',
            (through, after)).fetchone() is not None

    @staticmethod
    def gap_covered_by_withdrawals(intervals, low, high):
        """Whether every sequence strictly between ``low`` and ``high`` is void.

        The row at ``high`` is the new delivery itself (already checked not to
        lie in a withdrawn interval); only the missing sequences
        ``low+1 .. high-1`` have to be covered by tombstones.
        """
        if high <= low + 1:
            return True
        cursor = low + 1
        end = high - 1
        for first, last in intervals:
            if last < cursor:
                continue
            if first > cursor:
                return False
            cursor = max(cursor, last + 1)
            if cursor > end:
                return True
        return cursor > end

    @staticmethod
    def scan_overlap(db, after, through, descriptors=()):
        """Return a conflicting scan interval covering (after, through]."""
        intervals = [(first, last) for _scan_id, first, last in descriptors]
        intervals.extend(db.execute('SELECT first,last FROM scan_rounds').fetchall())
        for first, last in intervals:
            if first <= through and last > after:
                return first, last
        return None

    @staticmethod
    def protected(db):
        """Events compaction must not remove: open claims and the replay tail."""
        return ('SELECT 1 FROM claims c WHERE c.open=1 '
                'AND events.seq>c.after AND events.seq<=c.through')

    def checkpoint(self):
        with self.transaction() as db:
            return self.status(db)

    def page(self, after):
        after = cursor(after)
        with self.transaction() as db:
            floor = self.floor(db)
            if after < floor:
                raise FloorConflict(floor)
            public = self.public_head(db)
            return [list(entry) for entry in db.execute(
                '''SELECT e.seq, e.value FROM events e
                   WHERE e.seq>? AND e.seq<=?
                     AND NOT EXISTS (SELECT 1 FROM withdrawn w
                                     WHERE e.seq BETWEEN w.first AND w.last)
                   ORDER BY e.seq LIMIT ?''',
                (after, public, PAGE))]

    def withdraw(self, scan_id):
        """Atomically decide the fate of one round at the receiver.

        This is the linearization point against a concurrently committing
        final ``/accept`` batch.  A round whose final fragments already made
        the public prefix cross it is rejected (the round is preserved); a
        partially arrived round that still sits at the public frontier is
        marked void and the head crosses its whole interval.  The decision is
        durable and idempotent across restarts and lost replies.
        """
        if not isinstance(scan_id, str) or SCAN_ID_RE.fullmatch(scan_id) is None:
            raise ValueError('invalid scanId')
        with self.transaction(write=True) as db:
            existing = db.execute('SELECT first,last FROM withdrawn WHERE scan_id=?',
                                  (scan_id,)).fetchone()
            if existing is not None:
                return {'scanId': scan_id, 'first': existing[0], 'last': existing[1]}
            round_row = db.execute('SELECT first,last FROM scan_rounds WHERE scan_id=?',
                                   (scan_id,)).fetchone()
            if round_row is None:
                # No descriptor (hence no fragment batch) has ever arrived.
                raise NotFound('scan round has not reached the sink')
            first, last = round_row
            head = self.public_head(db)
            if head >= last:
                # The final batch committed and advance_public crossed the
                # complete round (possibly plus trailing events): the round
                # is already public and must be preserved.
                raise Conflict('scan round is already public')
            if head + 1 != first:
                # Something earlier still blocks the prefix, or the frontier
                # is inside the interval: this round is not the blocker.
                raise Conflict('scan round does not block public progress')
            present = db.execute(
                'SELECT count(*) FROM events WHERE seq BETWEEN ? AND ?',
                (first, last)).fetchone()[0]
            if present >= last - first + 1:
                # Defensive: every fragment is stored but the frontier has not
                # crossed it.  Completing accepts advance in the same txn.
                raise Conflict('scan round is already public')
            db.execute('INSERT INTO withdrawn(scan_id,first,last,created) '
                       'VALUES(?,?,?,?)', (scan_id, first, last, time.time()))
            self.advance_public(db)
            return {'scanId': scan_id, 'first': first, 'last': last}

    def _checkpoint(self):
        for attempt in range(50):
            with closing(self.connect()) as db:
                try:
                    if db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0] == 0:
                        return
                except sqlite3.OperationalError:
                    pass
            time.sleep(.002)

    def open_claim(self, after, through):
        after, through = cursor(after), cursor(through)
        if not 1 <= through - after <= RESERVE:
            raise ValueError('claim must cover 1–64 events')
        with self.transaction(write=True) as db:
            state = self.status(db)
            floor = self.floor(db)
            if after < floor:
                raise Conflict('claim range was compacted')
            if through > state['head']:
                raise Conflict('claim range is not fully acknowledged')
            if self.withdrawn_overlap(db, after, through):
                raise Conflict('claim range intersects a withdrawn round')
            (held,) = db.execute('SELECT count(*) FROM claims WHERE open=1').fetchone()
            if held >= CLAIMS:
                raise Conflict('claim limit reached')
            claim = uuid.uuid4().hex
            db.execute('INSERT INTO claims VALUES(?,?,?,1)', (claim, after, through))
            return {'id': claim}

    def audit_page(self, claim, after=None):
        if not isinstance(claim, str):
            raise ValueError('claim id is required')
        with self.transaction() as db:
            row = db.execute('SELECT after,through FROM claims WHERE id=? AND open=1',
                             (claim,)).fetchone()
            if row is None:
                raise NotFound('unknown claim')
            start, through = row
            after = start if after is None else cursor(after)
            if not start <= after <= through:
                raise ValueError('outside claim range')
            return [list(entry) for entry in db.execute(
                '''SELECT e.seq, e.value FROM events e
                   WHERE e.seq>? AND e.seq<=?
                     AND NOT EXISTS (SELECT 1 FROM withdrawn w
                                     WHERE e.seq BETWEEN w.first AND w.last)
                   ORDER BY e.seq LIMIT ?''',
                (after, through, PAGE))]

    def close_claim(self, claim):
        if not isinstance(claim, str):
            raise ValueError('claim id is required')
        with self.transaction(write=True) as db:
            row = db.execute('SELECT after,through FROM claims WHERE id=? AND open=1',
                             (claim,)).fetchone()
            if row is None:
                raise NotFound('unknown claim')
            db.execute('DELETE FROM claims WHERE id=?', (claim,))
            # Compaction may have crossed this claim's range while it was open.
            # Reclaim any of its bodies that are now below the floor and no
            # longer covered by another open claim.
            floor = self.floor(db)
            db.execute(
                f'DELETE FROM events WHERE seq>? AND seq<=? AND seq<=? '
                f'AND NOT EXISTS ({self.protected(db)})', (row[0], row[1], floor))
        self._checkpoint()
        return {'closed': claim}

    def compact(self, through):
        through = cursor(through)
        with self.lock:
            with self.transaction(write=True) as db:
                head = self.status(db)['head']
                if through > head:
                    raise Conflict('compaction exceeds acknowledged progress')
                floor = self.floor(db)
                if through <= floor:
                    return {'floor': floor}
            at = floor
            while at < through:
                high = min(at + COMPACT_CHUNK, through)
                with self.transaction(write=True) as db:
                    head = self.status(db)['head']
                    # Retain the newest 16 acknowledged events so the current
                    # relay can still replay them exactly after compaction.
                    db.execute(
                        f'DELETE FROM events WHERE seq>? AND seq<=? AND seq<=? '
                        f'AND NOT EXISTS ({self.protected(db)})',
                        (at, high, head - PAGE))
                    db.execute("UPDATE meta SET value=? WHERE key='floor' AND value<?", (high, high))
                self._checkpoint()
                at = high
            self._checkpoint()
            with closing(self.connect()) as db:
                return {'floor': self.floor(db)}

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

    def reserve(self, relay, expected, after, through, rows, scans=None):
        expected, after, through = reserved_range(expected, after, through)
        descriptors = scan_descriptors(scans)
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
            if self.scan_overlap(db, after, through, descriptors) is not None:
                raise Conflict('reservation range contains a scan round')
            prior = db.execute('SELECT expected,after,through FROM reserve WHERE relay=?', (relay,)).fetchone()
            if prior is not None and prior[0] == expected:
                if (prior[1], prior[2]) != (after, through):
                    raise Conflict('reservation already held for this generation')
                return {'expected': expected, 'after': after, 'through': through}
            db.execute('DELETE FROM reserve WHERE relay=?', (relay,))
            db.execute('INSERT INTO reserve(relay,expected,after,through,rows,active) VALUES(?,?,?,?,?,0)',
                       (relay, expected, after, through, json.dumps(rows)))
            return {'expected': expected, 'after': after, 'through': through}

    def accept(self, relay, epoch, rows, scans=None):
        cursor(epoch)
        descriptors = scan_descriptors(scans)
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
            floor = self.floor(db)
            intervals = self.withdrawn_intervals(db)
            # A late or replayed batch that touches any voided sequence is
            # rejected whole: none of its rows (including trailing normal
            # events) is committed; the good rows can be re-staged afterwards.
            for seq, _value in rows:
                if self.withdrawn_at(intervals, seq) is not None:
                    raise Conflict('batch includes sequences of a withdrawn round')
            # The delivery frontier includes scan fragments already stored
            # behind the public prefix; the returned head stays public.
            frontier = db.execute('SELECT coalesce(max(seq),0) FROM events').fetchone()[0]
            for scan_id, first, last in descriptors:
                existing = db.execute('SELECT first,last FROM scan_rounds WHERE scan_id=?',
                                     (scan_id,)).fetchone()
                if existing is not None and tuple(existing) != (first, last):
                    raise Conflict('scanId registered with a different range')
                if existing is None:
                    db.execute('INSERT INTO scan_rounds(scan_id,first,last) VALUES(?,?,?)',
                               (scan_id, first, last))
            for seq, value in rows:
                if seq <= frontier:
                    if seq <= floor and seq <= frontier - PAGE:
                        raise Conflict('replay is no longer retained')
                    prior = db.execute('SELECT value FROM events WHERE seq=?', (seq,)).fetchone()
                    if prior != (value,):
                        raise Conflict('replayed sequence differs from receipt')
                elif seq == frontier + 1 or self.gap_covered_by_withdrawals(
                        intervals, frontier, seq):
                    # The gap between the stored frontier and this row consists
                    # solely of withdrawn rounds, which will never be delivered.
                    db.execute('INSERT INTO events VALUES(?,?)', (seq, value))
                    frontier = seq
                else:
                    raise Conflict('delivery would skip an event')
            return {'head': self.advance_public(db)}

    def reconcile(self, archive, after, through, output):
        """Verify an offline archive against the sink's public receipts.

        ``(after, through]`` covers up to 65536 existing sequences.  The range
        is checked against the public state captured *before* the first archive
        read, so events confirmed while the archive is still arriving neither
        extend the range nor change the reported head.  Nothing is written to
        ``output`` unless the entire archive is structurally sound and every
        sequence in the range reconciles; a failure reports the smallest bad
        sequence as ``Conflict("missing:<seq>")`` or ``Conflict("mismatch:<seq>")``.
        """
        after, through = cursor(after), cursor(through)
        if not 1 <= through - after <= RECONCILE_MAX:
            raise ValueError('reconcile range must cover 1–65536 events')

        # Capture the public frontier before the archive is read.  The stream
        # can block indefinitely, so no transaction is held across a read.
        with self.transaction() as db:
            floor = self.floor(db)
            head = self.public_head(db)
        if through > head:
            raise Conflict('unconfirmed')
        # A range touching a withdrawn round has no reconciliation standing:
        # refuse before the first archive byte is read and leave output empty.
        with self.transaction() as db:
            if self.withdrawn_overlap(db, after, through):
                raise Conflict('withdrawn')

        size = through - after
        # Reconcile bodies are variable length, so they are spooled to an
        # anonymous temp file and only per-sequence metadata stays resident.
        status = bytearray(size)                 # 0 absent, 1 present, 2 conflict
        offsets = array('q', bytes(8 * size))
        lengths = array('H', bytes(2 * size))
        spool = tempfile.TemporaryFile()
        end = 0

        def stored(seq):
            index = seq - after - 1
            spool.seek(offsets[index])
            return spool.read(lengths[index])

        def remember(seq, raw):
            nonlocal end
            index = seq - after - 1
            state = status[index]
            if state == 0:
                spool.seek(end)
                spool.write(raw)
                offsets[index] = end
                lengths[index] = len(raw)
                status[index] = 1
                end += len(raw)
            elif state == 1 and stored(seq) != raw:
                status[index] = 2

        try:
            if _read_exact(archive, len(ARCHIVE_MAGIC)) != ARCHIVE_MAGIC:
                raise ValueError('invalid archive magic')
            # Parse every block before deciding anything: a structural fault
            # anywhere makes the whole archive invalid, even if the bad block
            # falls outside (after, through].
            blocks = 0
            while True:
                header = _read_exact(archive, 14)
                if not header:
                    break
                if len(header) < 14:
                    raise ValueError('truncated archive block header')
                first = int.from_bytes(header[0:8], 'big')
                count = int.from_bytes(header[8:10], 'big')
                nbytes = int.from_bytes(header[10:14], 'big')
                if not 1 <= count <= ARCHIVE_RECORDS:
                    raise ValueError('invalid archive record count')
                if nbytes > ARCHIVE_BODY:
                    raise ValueError('invalid archive body size')
                if first < 1 or first + count - 1 > ARCHIVE_MAX_SEQ:
                    raise ValueError('invalid archive sequence range')
                blocks += 1
                if blocks > ARCHIVE_BLOCKS:
                    raise ValueError('too many archive blocks')
                area = _read_exact(archive, nbytes)
                if len(area) < nbytes:
                    raise ValueError('truncated archive block body')
                checksum = _read_exact(archive, 4)
                if len(checksum) < 4:
                    raise ValueError('truncated archive block checksum')
                # A complete block with a bad CRC cannot testify, but its
                # neighbours still can.
                if zlib.crc32(area) & 0xffffffff != int.from_bytes(checksum, 'big'):
                    continue
                # Blocks entirely outside the requested interval can never
                # testify, so avoid splitting their bodies record by record.
                if first > through or first + count - 1 <= after:
                    continue
                records = _archive_records(area, count)
                if records is None:
                    continue
                for offset, raw in enumerate(records):
                    seq = first + offset
                    if after < seq <= through:
                        remember(seq, raw)

            error = None

            def note(seq, kind):
                nonlocal error
                if error is None or seq < error[0]:
                    error = (seq, kind)

            emitted = 0
            with tempfile.TemporaryFile() as rows:
                def emit(seq, value):
                    nonlocal emitted
                    line = json.dumps([seq, value], ensure_ascii=False)
                    rows.write(line.encode('utf-8') + b'\n')
                    emitted += 1

                # Sequences at or below the floor are gone from ordinary
                # storage; the archive alone must supply them.  Any retained
                # audit-claim or replay-tail copy is intentionally ignored.
                split = min(through, floor)
                for seq in range(after + 1, split + 1):
                    state = status[seq - after - 1]
                    if state == 0:
                        note(seq, 'missing')
                    elif state == 2:
                        note(seq, 'mismatch')
                    else:
                        emit(seq, stored(seq).decode('utf-8'))

                # Sequences above the floor use the sink receipt as truth;
                # the archive may be absent, but a differing valid body is a
                # mismatch.  One read transaction gives a consistent view of
                # the receipt while the (already-captured) head is reported.
                at = max(after, split)
                with self.transaction() as db:
                    while at < through:
                        batch = db.execute(
                            'SELECT seq,value FROM events WHERE seq>? AND seq<=? '
                            'ORDER BY seq LIMIT 256', (at, through)).fetchall()
                        if not batch:
                            for seq in range(at + 1, through + 1):
                                note(seq, 'missing')
                            break
                        for seq, value in batch:
                            for gap in range(at + 1, seq):
                                note(gap, 'missing')
                            state = status[seq - after - 1]
                            if state == 2:
                                note(seq, 'mismatch')
                            elif state == 1 and stored(seq) != value.encode('utf-8'):
                                note(seq, 'mismatch')
                            else:
                                emit(seq, value)
                            at = seq

                if error is not None:
                    raise Conflict(f'{error[1]}:{error[0]}')

                rows.seek(0)
                while True:
                    chunk = rows.read(RECONCILE_BUFFER)
                    if not chunk:
                        break
                    output.write(chunk)
            return {'rows': emitted, 'head': head, 'floor': floor}
        finally:
            spool.close()


# Alternative direct-call name for the receiver-side atomic withdrawal.
Sink.withdraw_scan = Sink.withdraw
