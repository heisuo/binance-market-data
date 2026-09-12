"""Single-process SQLite ledger. Every published payload is immutable history."""
import json
import os
from pathlib import Path
import shutil
import sqlite3
import threading
import time
import zlib

from .bars import SYMBOLS, VALUE_FIELDS, same_values, validate

EVENT_FIELDS = (*VALUE_FIELDS, 'event_time_ms', 'received_at_ms', 'persisted_at_ms',
                'source', 'revision', 'quality', 'first_received_at_ms')


def _encode(kind, bar):
    # Schema-versioned positional fields avoid repeating long JSON keys per second.
    return zlib.compress(json.dumps([kind, [bar[k] for k in EVENT_FIELDS]], separators=(',', ':')).encode())


def _decode(payload):
    kind, values = json.loads(zlib.decompress(payload))
    return {'kind': kind, 'bar': dict(zip(EVENT_FIELDS, values, strict=True))}


class CapacityError(RuntimeError):
    pass


class CursorError(ValueError):
    pass


def now_ms():
    return time.time_ns() // 1_000_000


class Store:
    def __init__(self, path, max_bytes=536870912, retention_days=7):
        self.path = str(Path(path).resolve())
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.max_bytes = max_bytes
        self.retention_days = retention_days
        self.lock = threading.RLock()
        self.state_lock = threading.RLock()
        self.errors = []
        self.status = dict(ws_connected=False, backfilling=True, synchronized=False,
                           fresh_symbols=[], fresh_received_at_ms={}, clock_offset_ms=None)
        self.db = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
        try:
            version = self.db.execute('PRAGMA user_version').fetchone()[0]
            tables = self.db.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            if version not in (0, 1) or (version == 0 and tables):
                raise ValueError('unsupported database schema')
            self.db.execute('PRAGMA auto_vacuum=INCREMENTAL')
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA wal_autocheckpoint=256')
            self.db.executescript('''
                CREATE TABLE IF NOT EXISTS bars (
                    symbol TEXT NOT NULL, t INTEGER NOT NULL, payload INTEGER NOT NULL,
                    quality TEXT NOT NULL, PRIMARY KEY(symbol,t));
                CREATE TABLE IF NOT EXISTS events (
                    cursor INTEGER PRIMARY KEY AUTOINCREMENT, t INTEGER NOT NULL, payload BLOB NOT NULL);
                CREATE INDEX IF NOT EXISTS events_time ON events(t);
                CREATE INDEX IF NOT EXISTS bars_event ON bars(payload);
                CREATE TABLE IF NOT EXISTS gaps (
                    symbol TEXT NOT NULL, start INTEGER NOT NULL, end INTEGER NOT NULL,
                    PRIMARY KEY(symbol,start));
                CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                INSERT OR IGNORE INTO metadata VALUES ('expired_cursor',0);
                PRAGMA user_version=1;
            ''')
            if self.db.execute('PRAGMA quick_check').fetchone()[0] != 'ok':
                raise ValueError('database integrity check failed')
            for table, fields in {'bars': {'symbol', 't', 'payload', 'quality'},
                                  'events': {'cursor', 't', 'payload'},
                                  'gaps': {'symbol', 'start', 'end'}}.items():
                if {r[1] for r in self.db.execute(f'PRAGMA table_info({table})')} != fields:
                    raise ValueError('unsupported database schema')
        except BaseException:
            self.db.close()
            raise

    def set_status(self, **values):
        with self.state_lock:
            self.status.update(values)

    def record_error(self, message):
        with self.state_lock:
            if message not in self.errors:
                self.errors = (self.errors + [message])[-20:]

    def size_bytes(self):
        return sum(os.path.getsize(self.path+s) for s in ('', '-wal', '-shm') if os.path.exists(self.path+s))

    def _guard(self):
        if self.size_bytes() >= self.max_bytes:
            raise CapacityError('database capacity exceeded')
        if shutil.disk_usage(Path(self.path).parent).free < 256*1024**2:
            raise CapacityError('disk free below 256 MiB')

    def _cursor(self):
        row = self.db.execute("SELECT seq FROM sqlite_sequence WHERE name='events'").fetchone()
        return row[0] if row else 0

    def _gaps_insert(self, symbol, t):
        self.db.execute('DELETE FROM gaps WHERE symbol=? AND start<=? AND end>?', (symbol, t, t))
        previous = self.db.execute('SELECT MAX(t) FROM bars WHERE symbol=? AND t<?', (symbol, t)).fetchone()[0]
        following = self.db.execute('SELECT MIN(t) FROM bars WHERE symbol=? AND t>?', (symbol, t)).fetchone()[0]
        for start, end in ((None if previous is None else previous+1000, t), (t+1000, following)):
            if start is not None and end is not None and start < end:
                self.db.execute('INSERT OR REPLACE INTO gaps VALUES (?,?,?)', (symbol, start, end))

    def put(self, bar, *, missing_only=False, expected_revision=None) -> dict | None:
        bar = dict(validate(dict(bar)))
        if (missing_only or expected_revision is not None) and bar['source'] != 'rest_backfill':
            raise ValueError('conditional repair requires REST provenance')
        if expected_revision is not None and (missing_only or type(expected_revision) is not int or expected_revision < 1):
            raise ValueError('invalid reconciliation revision')
        with self.lock:
            try:
                with self.db:
                    self.db.execute('BEGIN IMMEDIATE')
                    old = self.db.execute('SELECT events.payload FROM bars JOIN events ON events.cursor=bars.payload WHERE symbol=? AND bars.t=?',
                                          (bar['symbol'], bar['open_time_ms'])).fetchone()
                    old = _decode(old[0])['bar'] if old else None
                    if missing_only and old is not None:
                        return None
                    if expected_revision is not None and (old is None or old['quality'] != 'conflict' or old['revision'] != expected_revision):
                        return None
                    kind = 'bar'
                    if old:
                        if same_values(old, bar) and expected_revision is None:
                            return None
                        kind = 'correction'
                        bar['revision'] = old['revision'] + 1
                        bar['first_received_at_ms'] = old.get('first_received_at_ms', old['received_at_ms'])
                        bar['quality'] = 'ok' if expected_revision is not None else 'conflict'
                    else:
                        first = bar.get('first_received_at_ms', bar['received_at_ms'])
                        if type(first) is not int or not 0 <= first <= bar['received_at_ms']:
                            raise ValueError('invalid first observation timestamp')
                        bar['first_received_at_ms'] = first
                    self._guard()
                    bar['persisted_at_ms'] = now_ms()
                    cursor = self.db.execute('INSERT INTO events(t,payload) VALUES (?,?)',
                        (bar['open_time_ms'], _encode(kind, bar))).lastrowid
                    self.db.execute('INSERT OR REPLACE INTO bars VALUES (?,?,?,?)',
                                    (bar['symbol'], bar['open_time_ms'], cursor, bar['quality']))
                    self._gaps_insert(bar['symbol'], bar['open_time_ms'])
                    # Include pending WAL pages: a transaction cannot cross the configured budget.
                    pages = self.db.execute('PRAGMA page_count').fetchone()[0]
                    page_size = self.db.execute('PRAGMA page_size').fetchone()[0]
                    if max(pages*page_size, self.size_bytes()) + 65536 > self.max_bytes:
                        raise CapacityError('database capacity reserve exhausted')
                return {'cursor': cursor, 'kind': kind, 'bar': bar}
            except (sqlite3.Error, OSError, CapacityError) as exc:
                self.record_error(f'persistence: {exc}')
                raise

    @staticmethod
    def _limit(limit, maximum=10000):
        if type(limit) is not int or not 1 <= limit <= maximum:
            raise ValueError(f'limit must be 1..{maximum}')

    def _read_bars(self, symbol, start_ms, end_ms, limit):
        where, params = ['symbol=?'], [symbol]
        if start_ms is not None:
            where.append('bars.t>=?')
            params.append(start_ms)
        if end_ms is not None:
            where.append('bars.t<?')
            params.append(end_ms)
        order = 'DESC' if start_ms is None else 'ASC'
        rows = self.db.execute(f'SELECT events.payload FROM bars JOIN events ON events.cursor=bars.payload WHERE {" AND ".join(where)} ORDER BY bars.t {order} LIMIT ?', (*params, limit+1)).fetchall()
        more = len(rows) > limit
        result = [_decode(r[0])['bar'] for r in rows[:limit]]
        if order == 'DESC':
            result.reverse()
        return result, more

    def bars(self, symbol, start_ms=None, end_ms=None, limit=10000):
        self._limit(limit)
        if symbol not in SYMBOLS:
            raise ValueError('unsupported symbol')
        if any(v is not None and (type(v) is not int or v < 0 or v % 1000) for v in (start_ms, end_ms)):
            raise ValueError('range must be aligned nonnegative milliseconds')
        if start_ms is not None and end_ms is not None and start_ms >= end_ms:
            raise ValueError('inverted range')
        with self.lock:
            self.db.execute('BEGIN')
            try:
                rows, more = self._read_bars(symbol, start_ms, end_ms, limit)
                complete = bool(rows) and all(b['quality'] == 'ok' for b in rows) and all(b['open_time_ms']-a['open_time_ms'] == 1000 for a, b in zip(rows, rows[1:]))
                if start_ms is not None:
                    complete = complete and rows[0]['open_time_ms'] == start_ms and not more
                if end_ms is not None:
                    complete = complete and rows[-1]['available_at_ms'] == end_ms
                return dict(bars=rows, complete=complete, cursor=self._cursor(),
                            next_start_ms=rows[-1]['available_at_ms'] if more and start_ms is not None else None)
            finally:
                self.db.rollback()

    def _snapshot(self, limit):
        latest = [self.db.execute('SELECT MAX(t) FROM bars WHERE symbol=?', (s,)).fetchone()[0] for s in SYMBOLS]
        end = min(latest)+1000 if all(t is not None for t in latest) else 0
        start = end-limit*1000
        paired = {s: self._read_bars(s, max(0, start), end, limit)[0] for s in SYMBOLS}
        complete = end > 0 and all(len(rows) == limit and all(b['quality'] == 'ok' and b['open_time_ms'] == start+i*1000 for i, b in enumerate(rows)) for rows in paired.values())
        return dict(bars=paired, available_at_ms=end, cursor=self._cursor(), complete=complete)

    def _window_state(self, limit=3000):
        latest = [self.db.execute('SELECT MAX(t) FROM bars WHERE symbol=?', (s,)).fetchone()[0] for s in SYMBOLS]
        end = min(latest)+1000 if all(t is not None for t in latest) else 0
        counts = [self.db.execute("SELECT COUNT(*),SUM(quality!='ok') FROM bars WHERE symbol=? AND t>=? AND t<?",
                                 (s, end-limit*1000, end)).fetchone() for s in SYMBOLS]
        return dict(available_at_ms=end, complete=end > 0 and all(count == limit and bad == 0 for count, bad in counts))

    def _ready(self, snapshot, timestamp):
        offset = self.status['clock_offset_ms']
        return bool(snapshot['complete'] and not self.errors and self.status['ws_connected']
                    and self.status['synchronized'] and not self.status['backfilling']
                    and set(self.status['fresh_symbols']) >= set(SYMBOLS)
                    and all(0 <= timestamp-self.status['fresh_received_at_ms'].get(s, -10**20) <= 2500 for s in SYMBOLS)
                    and offset is not None and abs(offset) <= 500
                    and 0 <= timestamp-snapshot['available_at_ms'] <= 2500
                    and shutil.disk_usage(Path(self.path).parent).free >= 1024**3
                    and self.size_bytes() < self.max_bytes)

    def snapshot(self, limit=3000):
        self._limit(limit)
        with self.lock:
            self.db.execute('BEGIN')
            try:
                snapshot = self._snapshot(limit)
                snapshot['ready'] = self._ready(snapshot if limit == 3000 else self._window_state(), now_ms())
                return snapshot
            finally:
                self.db.rollback()

    def events_after(self, cursor, limit=1000):
        self._limit(limit)
        with self.lock:
            expired = self.db.execute("SELECT value FROM metadata WHERE key='expired_cursor'").fetchone()[0]
            if type(cursor) is not int or cursor < expired or cursor > self._cursor():
                raise CursorError('resync-required: expired or ahead cursor')
            return [dict(cursor=r[0], **_decode(r[1])) for r in self.db.execute(
                'SELECT cursor,payload FROM events WHERE cursor>? ORDER BY cursor LIMIT ?', (cursor, limit))]

    def conflicts(self):
        with self.lock:
            return self.db.execute("SELECT symbol,t FROM bars WHERE quality='conflict' ORDER BY t LIMIT 1000").fetchall()

    def conflict_revisions(self):
        with self.lock:
            rows = self.db.execute("SELECT symbol,bars.t,events.payload FROM bars JOIN events ON events.cursor=bars.payload WHERE quality='conflict' ORDER BY bars.t LIMIT 1000").fetchall()
            return [(symbol, t, _decode(payload)['bar']['revision']) for symbol, t, payload in rows]

    def missing_ranges(self, symbol, start, end):
        """Bounded indexed gap queries; do not decode thousands of price rows."""
        if symbol not in SYMBOLS or start < 0 or start >= end or start % 1000 or end % 1000:
            raise ValueError('invalid missing-range query')
        with self.lock:
            first, last = self.db.execute('SELECT MIN(t),MAX(t) FROM bars WHERE symbol=? AND t>=? AND t<?', (symbol, start, end)).fetchone()
            if first is None:
                return [(start, end)]
            ranges = [(start, first)] if first > start else []
            ranges.extend((max(start, a), min(end, b)) for a, b in self.db.execute(
                'SELECT start,end FROM gaps WHERE symbol=? AND end>? AND start<? ORDER BY start LIMIT 998', (symbol, start, end)))
            if last+1000 < end:
                ranges.append((last+1000, end))
            return ranges

    def health(self, now_ms):
        with self.lock:
            snapshot = self._window_state()
            symbols = {}
            for symbol in SYMBOLS:
                last = self.db.execute('SELECT events.payload FROM bars JOIN events ON events.cursor=bars.payload WHERE symbol=? ORDER BY bars.t DESC LIMIT 1', (symbol,)).fetchone()
                last = _decode(last[0])['bar'] if last else {}
                window_start = snapshot['available_at_ms']-3000000
                recent = self.db.execute('SELECT start,end FROM gaps WHERE symbol=? AND end>? ORDER BY start LIMIT 1000', (symbol, window_start)).fetchall()
                historical = self.db.execute('SELECT start,end FROM gaps WHERE symbol=? AND end<=? ORDER BY start LIMIT 1000', (symbol, window_start)).fetchall()
                available = last.get('available_at_ms')
                symbols[symbol] = dict(last_available_at_ms=available,
                    last_received_at_ms=last.get('received_at_ms'), lag_ms=None if available is None else now_ms-available,
                    gaps=[list(g) for g in recent], historical_gaps=[list(g) for g in historical])
            return dict(ready=self._ready(snapshot, now_ms), now_ms=now_ms, symbols=symbols,
                        **self.status, database_bytes=self.size_bytes(),
                        disk_free_bytes=shutil.disk_usage(Path(self.path).parent).free, errors=list(self.errors))

    def maintenance(self, now_ms):
        cutoff = now_ms-self.retention_days*86400000
        with self.lock:
            try:
                with self.db:
                    # Bounded batches release the writer between maintenance iterations.
                    self.db.execute('DELETE FROM bars WHERE rowid IN (SELECT rowid FROM bars WHERE t<? LIMIT 2000)', (cutoff,))
                    expired = self.db.execute('SELECT MAX(cursor) FROM (SELECT cursor FROM events WHERE t<? AND NOT EXISTS (SELECT 1 FROM bars WHERE bars.payload=events.cursor) ORDER BY cursor LIMIT 2000)', (cutoff,)).fetchone()[0]
                    if expired is not None:
                        self.db.execute("UPDATE metadata SET value=MAX(value,?) WHERE key='expired_cursor'", (expired,))
                        self.db.execute('DELETE FROM events WHERE cursor IN (SELECT cursor FROM events WHERE t<? AND NOT EXISTS (SELECT 1 FROM bars WHERE bars.payload=events.cursor) ORDER BY cursor LIMIT 2000)', (cutoff,))
                    self.db.execute('DELETE FROM gaps WHERE end<=?', (cutoff,))
                self.db.execute('PRAGMA wal_checkpoint(PASSIVE)')
                self.db.execute('PRAGMA incremental_vacuum(128)')
            except (sqlite3.Error, OSError) as exc:
                self.record_error(f'maintenance: {exc}')
                raise

    def close(self):
        with self.lock:
            self.db.close()
