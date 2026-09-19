"""Independent durable index observations with immutable receipt provenance."""
import json,sqlite3,time
from pathlib import Path

def now_ms(): return time.time_ns()//1000000

class QuoteStore:
    def __init__(self,path,max_bytes=512*1024*1024):
        self.path=Path(path); self.path.parent.mkdir(parents=True,exist_ok=True)
        self.max_bytes=max_bytes
        self.db=sqlite3.connect(self.path,timeout=.2)
        self.db.row_factory=sqlite3.Row
        self.db.executescript('''PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            PRAGMA wal_autocheckpoint=128;
            CREATE TABLE IF NOT EXISTS sessions(id INTEGER PRIMARY KEY,start INTEGER,seen INTEGER,end INTEGER);
            CREATE TABLE IF NOT EXISTS quotes(session INTEGER,symbol TEXT,at INTEGER,received INTEGER,price TEXT,
                PRIMARY KEY(session,symbol,at));
            CREATE INDEX IF NOT EXISTS quotes_at ON quotes(symbol,at);
            CREATE INDEX IF NOT EXISTS quotes_retention ON quotes(at);
            CREATE TABLE IF NOT EXISTS status(id INTEGER PRIMARY KEY,body TEXT);
            UPDATE sessions SET end=seen WHERE end IS NULL;''')
        self.db.execute('PRAGMA max_page_count='+str(max_bytes//4096-1024)); self.db.commit()
    def begin(self,at):
        with self.db:
            return self.db.execute('INSERT INTO sessions(start,seen) VALUES(?,?)',(at,at)).lastrowid
    def end(self,session,at):
        with self.db: self.db.execute('UPDATE sessions SET end=? WHERE id=?',(at,session))
    def put(self,session,q):
        if self.size()>self.max_bytes: raise RuntimeError('storage_limit')
        with self.db:
            row=self.db.execute('SELECT price FROM quotes WHERE session=? AND symbol=? AND at=?',
                (session,q['symbol'],q['at_ms'])).fetchone()
            if row and row['price']!=q['price']: raise ValueError('conflicting_duplicate')
            self.db.execute('INSERT OR IGNORE INTO quotes VALUES(?,?,?,?,?)',
                (session,q['symbol'],q['at_ms'],q['received_ms'],q['price']))
            self.db.execute('UPDATE sessions SET seen=max(seen,?) WHERE id=?',(q['received_ms'],session))
    def lookup(self,symbol,target):
        if symbol not in ('BTCUSDT','ETHUSDT') or type(target) is not int or target<0:
            raise ValueError('invalid_quote_query')
        r=self.db.execute('''SELECT q.*,s.start FROM quotes q JOIN sessions s ON s.id=q.session
            WHERE symbol=? AND at BETWEEN ? AND ? AND received<=?
            AND s.start<=? AND s.seen>=? AND (s.end IS NULL OR s.end>=?)
            ORDER BY at DESC,received ASC LIMIT 1''',
            (symbol,target-2000,target,target+2000,target,target,target)).fetchone()
        if r is None: return dict(available=False,reason='missing_or_stale')
        return dict(available=True,exchange='hibt',market='perpetual',price_type='index',
            symbol=symbol,at_ms=r['at'],received_ms=r['received'],price=r['price'],session=r['session'])
    def status(self,body=None):
        if body is not None:
            with self.db: self.db.execute('INSERT OR REPLACE INTO status VALUES(1,?)',(json.dumps(body),))
        r=self.db.execute('SELECT body FROM status WHERE id=1').fetchone()
        return json.loads(r[0]) if r else dict(ready=False)
    def size(self):
        return sum(p.stat().st_size for p in (self.path,Path(str(self.path)+'-wal'),Path(str(self.path)+'-shm')) if p.exists())
    def maintain(self,at):
        cutoff=at-7*86400000
        with self.db:
            self.db.execute('DELETE FROM quotes WHERE at<?',(cutoff,))
            self.db.execute('DELETE FROM sessions WHERE end<? AND id NOT IN (SELECT DISTINCT session FROM quotes)',(cutoff,))
        self.db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    def close(self): self.db.close()
