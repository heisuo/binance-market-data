# Shared Binance spot market data

Python 3.12, `pip install -r requirements-market-data.txt`. This package has no
model, account, API-key, webhook or order dependency. Only BTCUSDT and ETHUSDT
closed one-second spot klines are accepted.

Example configuration (save outside the checkout as a service-owned config):

```json
{
  "db_path": "/var/lib/quant-market-data/market.db",
  "log_path": "/var/lib/quant-market-data/logs/market-data.log",
  "host": "127.0.0.1",
  "port": 8765,
  "symbols": ["BTCUSDT", "ETHUSDT"],
  "max_bytes": 536870912,
  "retention_days": 7
}
```

```sh
python -m market_data --config /etc/quant-market-data/config.json
curl -fsS http://127.0.0.1:8765/v1/health
curl -fsS 'http://127.0.0.1:8765/v1/bars?symbol=BTCUSDT&limit=10'
curl -fsS 'http://127.0.0.1:8765/v1/snapshot?limit=3000'
```

The default exchange endpoints are `https://data-api.binance.vision` and
`wss://data-stream.binance.vision:443/stream?streams=btcusdt@kline_1s/ethusdt@kline_1s`.
`rest_url` and `ws_url` support local integration exchanges; unencrypted URLs
are accepted only for literal loopback IPs. Bind hosts must also be literal
loopback IPs; wildcard/DNS/public bind hosts are rejected. Unknown JSON keys
are errors. The symbol allowlist must contain exactly the two supported pairs.

Additional bounded settings: `queue_size=8192`, `stream_backlog=1000`,
`stream_send_timeout=5`, `rest_retries=5`, `retry_base_seconds=0.5`,
`repair_interval_seconds=1`, `clock_interval_seconds=30`,
`rotation_seconds=82800`. Rotation is under 24 hours; reconnection duplicates
are deduplicated. HTTP rate limits honor bounded Retry-After with jittered
backoff; an exhausted attempt remains unready and later repair retries.

REST repair first confirms `/api/v3/time` and rounds that returned exchange
timestamp down to a closed-second cutoff. It never advances the cutoff using
the local clock or the midpoint offset. Clock samples older than five seconds,
round trips above one second, and wall-clock discontinuities above 500 ms
require a fresh trustworthy sample; failed clock confirmation blocks REST
repair. Each repair pass refreshes the sample, and each REST page rechecks it.

REST publication has a separate maturity policy: named constants
`REST_PUBLICATION_GRACE_MS=2000` and `REST_CONFIRMATION_SECONDS=0.250`.
Every bootstrap/gap/reconciliation page ends at least two seconds behind the
confirmed exchange clock, and needs two consecutive numerically equal
normalized reads at least 250 ms apart. At most `max(2, rest_retries)` successful
page reads are attempted; each HTTP request retains its existing bounded
`rest_retries` policy. Disagreement exhaustion or invalid responses leave the
hole/quarantine unresolved. These are conservative operational checks, **not
a Binance publication-finality SLA**; repeated agreement cannot prove finality.
The newest closed WS seconds remain eligible immediately under existing rules.

## Consumer contract

`GET /v1/bars` accepts `symbol`, optional aligned millisecond `start_ms`
(inclusive) / `end_ms` (exclusive), and `limit` from 1 to 10000. With no start,
it returns newest rows in ascending order. Response: `bars`, `complete`,
`cursor`, `next_start_ms`. Explicit forward ranges paginate with `next_start_ms`;
`complete=false` identifies holes, conflicts, missing range edges or pagination.

`GET /v1/snapshot?limit=3000` reads both symbols and cursor in one transaction.
Response: `bars` keyed by symbol, common `available_at_ms`, durable `cursor`,
`ready`, and additive `complete`. An incomplete pair returns HTTP 503 with the
actual rows, never silently shortens the requested window. A complete but stale
or unsynchronized pair can return HTTP 200 with `ready=false`.

Start from an atomic snapshot, then subscribe after its cursor:

```python
import aiohttp
import asyncio

async def consume():
    async with aiohttp.ClientSession() as session:
        async with session.get('http://127.0.0.1:8765/v1/snapshot?limit=3000') as r:
            snapshot = await r.json()
            if not snapshot['complete']:
                return  # retry after the collector fills its window
        cursor = snapshot['cursor']
        async with session.ws_connect(f'http://127.0.0.1:8765/v1/stream?after={cursor}') as ws:
            async for message in ws:
                if message.type == aiohttp.WSMsgType.TEXT:
                    event = message.json()
                    if event.get('error') == 'resync-required':
                        break  # obtain a new snapshot
                    if event['cursor'] > cursor:
                        cursor = event['cursor']
                        print(event['kind'], event['bar'])

asyncio.run(consume())
```

The stream reads the durable event ledger for replay and live delivery, so no
in-memory handoff can lose events. Events contain `cursor`, `kind` (`bar` or
`correction`), and `bar`. Consumers deduplicate at least once delivery. Expired,
ahead, or already excessive cursor backlogs return HTTP 409
`{"error":"resync-required"}` before upgrade. Growing backlog or send timeout
after upgrade sends the same error where possible and closes with code 1013.
No POST/PUT/DELETE routes exist.

Decimal strings preserve exchange precision. `available_at_ms` is theoretical
close time, `received_at_ms` is actual observation of this version, and
`persisted_at_ms` is the database write timestamp. For a new REST-filled key,
`first_received_at_ms` records the first actual candidate HTTP receipt and
`received_at_ms` records the confirming HTTP receipt; backward observation
timestamps are rejected. Existing first receipts are retained across corrections.
REST repair always keeps
`source=rest_backfill` and `event_time_ms=null`; replay is never proof of live
observation. Equality compares Decimal values, so trailing-zero duplicates
do not create revisions. Differing ordinary observations create a quarantined
correction; a REST source alone never grants permission to clear it.
Gap fills check atomically at writer commit that the key remains missing. An
intervening existing row wins: the superseded fill changes no value, provenance,
revision, quality or event cursor. Explicit mature REST reconciliation carries
the observed conflict revision and creates an `ok` correction only if that
exact revision remains current and quarantined. A stale verification result is
discarded and must be obtained again against the new revision.
Consumers must invalidate affected input windows when corrections arrive.

Readiness requires 3000 continuous common seconds, fresh data <=2500 ms,
clock skew <=500 ms, sufficient disk, successful synchronization and fresh
WS observation for each symbol after synchronization. Stale data and stale
per-symbol WS observation block readiness. Startup opens WS first, then fills
missing portions of at least 3600 mature historical seconds through REST while
WS supplies newer seconds. Readiness follows the actual complete common window,
not the deliberately older REST cutoff. Startup/disconnection bridge holes stay
missing until mature verified repair; there is no forward filling.
Buffered WS messages retain their actual receipt time. Reconnect/overflow
clears readiness until catch-up and a new WS observation. A stalled symbol
does not prevent queries or persistence for the other symbol.

## Persistence and operation

SQLite WAL uses synchronous FULL. One writer commits the current bar reference,
immutable compressed event and gap bookkeeping together. Current rows reference
events rather than storing a second JSON copy. Schema version and quick integrity
checks run at startup. A process file lock prevents a second service instance
for the same resolved database path. Address-in-use fails startup.

The 512 MiB budget accounts for database, WAL and SHM, including physical
allocated/free-list pages. Old bars/events are reclaimed in bounded maintenance
batches after seven days, with passive checkpoint/incremental vacuum; DELETE
counts are not described as freed disk space. Recent data exceeding the budget
causes a fatal persistence failure, never shortened retention. A reserve guards
transaction growth. Real-fixture sizing is tested; corrections and different
market activity can increase size, so health reports actual bytes continuously.

Free disk below 1 GiB blocks readiness. Below 256 MiB or a persistence failure,
writes stop and the process exits nonzero through its fatal task signal. Review
the log and database before restarting. Historical gaps outside the current
window are exposed separately and do not poison a current complete window.

Logs rotate across five files of up to 10 MiB each. No per-second access log is
written. SIGINT/SIGTERM stop exchange tasks, WS clients and the API before
closing SQLite. Runtime failures preserve the database and lock file (the OS
lock is released); do not delete them as a recovery shortcut. These instructions
create no production service or server state by themselves.

Core public signatures: `bars.from_ws(payload, received_at_ms)`,
`bars.from_rest(row, symbol, received_at_ms)`, `storage.Store(path,
max_bytes=536870912, retention_days=7)`, and its `put`, `bars`, `snapshot`,
`events_after`, `health`, `maintenance`, `close` methods. The additive storage
signature `put(bar, *, missing_only=False, expected_revision=None)` supports
conditional REST writes; `conflict_revisions()` returns `(symbol, open_time_ms,
revision)` tuples for explicit reconciliation. These are internal Python
operations; HTTP/WS remain read-only and their contracts are unchanged.

The short public probe also requires final receipts for both symbols no older
than 2500 ms and a final unmatched watermark tail of at most one second; a
complete initial pair followed by silence cannot pass. The longer acceptance
verifier remains a separate check.

Run local regressions
with `python -B -m unittest tests.test_market_data_bars
tests.test_market_data_storage tests.test_market_data_service -v`.
