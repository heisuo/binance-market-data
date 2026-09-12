"""Bounded exchange reader, single durable writer, and independent REST repair."""
import asyncio
import json
import logging
import random
import time
from time import monotonic
from aiohttp import ClientSession, ClientTimeout, WSMsgType

from .bars import from_rest, from_ws, same_values
from .storage import now_ms

log = logging.getLogger(__name__)
REST_PUBLICATION_GRACE_MS = 2000
REST_CONFIRMATION_SECONDS = .250
HARD_REPAIR_EXCEPTIONS = frozenset(('TypeError','AttributeError','NameError','KeyError',
    'AssertionError','PermissionError','MemoryError','ImportError','SyntaxError',
    'DatabaseError','IntegrityError'))


def _log_repair_provenance(error, location):
    # Ordinary retry diagnostics keep their existing format and frequency.
    name = type(error).__name__
    if name in HARD_REPAIR_EXCEPTIONS:
        log.warning('%s', json.dumps(dict(schema_version=1, component='collector',
            event='repair_error', exception_type=name, location=location)))


class Collector:
    def __init__(self, store, config):
        self.store, self.config = store, config
        self.queue = asyncio.Queue(config.queue_size)
        self.connected = asyncio.Event()
        self.needs_sync = asyncio.Event()
        self.needs_sync.set()
        self.fatal = asyncio.Event()
        self.tasks = []
        self.session = None
        self.synchronized = False
        self.fresh = set()
        self.fresh_received = {}
        self.sync_at = 0
        self.generation = 0
        self.queue_overflows = 0
        self.clock_sample = None
        self.clock_lock = asyncio.Lock()

    def invalidate(self, reason):
        self.synchronized = False
        self.fresh.clear()
        self.fresh_received.clear()
        self.generation += 1
        self.needs_sync.set()
        self.store.set_status(synchronized=False, backfilling=True, fresh_symbols=[], fresh_received_at_ms={}, sync_reason=reason)

    async def start(self):
        self.session = ClientSession(timeout=ClientTimeout(total=15))
        for function in (self._reader, self._writer, self._repair, self._clock, self._maintenance):
            task = asyncio.create_task(function(), name='market-data:'+function.__name__)
            task.add_done_callback(self._task_done)
            self.tasks.append(task)

    def _task_done(self, task):
        if not task.cancelled() and task.exception() is not None:
            self.store.record_error(f'{task.get_name()}: {task.exception()}')
            self.invalidate('fatal task failure')
            self.fatal.set()
            log.error('%s failed: %s', task.get_name(), task.exception())

    async def stop(self):
        self.store.set_status(ws_connected=False, synchronized=False, backfilling=True)
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        if self.session is not None:
            await self.session.close()

    async def rest(self, path, params=None):
        last = None
        for attempt in range(self.config.rest_retries):
            delay = min(30, self.config.retry_base_seconds*2**attempt)*(1+random.random()*.2)
            try:
                async with self.session.get(self.config.rest_url.rstrip('/')+path, params=params) as response:
                    if response.status in (418, 429):
                        try:
                            delay = min(60, max(delay, float(response.headers.get('Retry-After', 0))))
                        except ValueError:
                            pass
                        raise RuntimeError(f'REST rate limit {response.status}')
                    response.raise_for_status()
                    return await response.json()
            except (OSError, TimeoutError, RuntimeError) as exc:
                last = exc
            except Exception as exc:
                # aiohttp HTTP/client errors are bounded in the same way as timeouts.
                last = exc
            if attempt+1 < self.config.rest_retries:
                await asyncio.sleep(delay)
        raise RuntimeError(f'REST retries exhausted: {last}')

    async def _reader(self):
        attempt = 0
        while True:
            try:
                async with self.session.ws_connect(self.config.ws_url, autoping=True,
                            heartbeat=20, max_msg_size=65536) as ws:
                    self.connected.set()
                    self.store.set_status(ws_connected=True)
                    self.invalidate('connection established')
                    attempt = 0
                    deadline = time.monotonic()+self.config.rotation_seconds
                    while time.monotonic() < deadline:
                        message = await asyncio.wait_for(ws.receive(), min(30, max(.01, deadline-time.monotonic())))
                        if message.type == WSMsgType.TEXT:
                            try:
                                payload = message.json()
                                if payload.get('e') == 'serverShutdown' or payload.get('data', {}).get('e') == 'serverShutdown':
                                    break
                                bar = from_ws(payload, now_ms())
                                if bar is not None:
                                    self.queue.put_nowait((bar, None))
                            except asyncio.QueueFull:
                                self.queue_overflows += 1
                                self.store.set_status(queue_overflows=self.queue_overflows)
                                self.invalidate('queue overflow')
                                break
                            except ValueError as exc:
                                self.invalidate(f'invalid WS data: {exc}')
                        elif message.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.ERROR):
                            break
            except Exception as exc:
                log.warning('WS reconnect: %s', type(exc).__name__)
            finally:
                self.connected.clear()
                self.store.set_status(ws_connected=False)
                self.invalidate('connection lost or rotated')
            await asyncio.sleep(min(30, self.config.retry_base_seconds*2**min(attempt, 8))*(1+random.random()*.2))
            attempt += 1

    async def _writer(self):
        while True:
            item = await self.queue.get()
            bar, done = item[:2]
            expected_revision = item[2] if len(item) == 3 else None
            try:
                if bar['source'] == 'rest_backfill':
                    event = await asyncio.to_thread(self.store.put, bar,
                        missing_only=expected_revision is None, expected_revision=expected_revision)
                else:
                    event = await asyncio.to_thread(self.store.put, bar)
                if event and event['bar']['quality'] == 'conflict':
                    self.invalidate('conflicting market data')
                if event and bar['source'] == 'ws' and self.synchronized and bar['received_at_ms'] > self.sync_at and now_ms()-bar['available_at_ms'] <= 2500:
                    self.fresh.add(bar['symbol'])
                    self.fresh_received[bar['symbol']] = bar['received_at_ms']
                    self.store.set_status(fresh_symbols=sorted(self.fresh), fresh_received_at_ms=dict(self.fresh_received))
                if done is not None and not done.done():
                    done.set_result(event)
            except BaseException as exc:
                if done is not None and not done.done():
                    done.set_exception(exc)
                raise
            finally:
                self.queue.task_done()

    async def _put_rest(self, bar, expected_revision=None):
        done = asyncio.get_running_loop().create_future()
        await self.queue.put((bar, done, expected_revision))
        await done

    async def _verified_page(self, symbol, start, end):
        previous, previous_mono, first_received = None, None, None
        for _ in range(max(2, self.config.rest_retries)):
            if previous_mono is not None:
                await asyncio.sleep(max(0, REST_CONFIRMATION_SECONDS-(monotonic()-previous_mono)))
            if end > await self._mature_cutoff():
                raise RuntimeError('REST maturity cutoff regressed during confirmation')
            rows = await self.rest('/api/v3/klines', dict(symbol=symbol, interval='1s',
                                  startTime=start, endTime=end-1, limit=(end-start)//1000))
            received, received_mono = now_ms(), monotonic()
            if not isinstance(rows, list) or not rows:
                raise RuntimeError(f'empty REST range {symbol} {start}:{end}')
            if first_received is None:
                first_received = received
            if previous and received < previous[0]['received_at_ms']:
                raise RuntimeError('REST observation clock moved backwards')
            normalized = []
            expected = start
            for row in rows:
                bar = from_rest(row, symbol, received)
                if bar['open_time_ms'] != expected or bar['available_at_ms'] > end:
                    raise ValueError('REST returned incomplete/out-of-range interval')
                normalized.append(bar)
                expected += 1000
            if expected != end:
                raise RuntimeError(f'incomplete REST range {symbol} {start}:{end}')
            if previous and all(same_values(a, b) for a, b in zip(previous, normalized, strict=True)):
                for bar in normalized:
                    bar['first_received_at_ms'] = first_received
                return normalized
            previous, previous_mono = normalized, received_mono
        raise RuntimeError('REST publication did not stabilize within the bounded read budget')

    async def _fill(self, symbol, start, end, *, expected_revision=None):
        if expected_revision is not None and end != start+1000:
            raise ValueError('reconciliation must target one observed conflict revision')
        while start < end:
            end = min(end, await self._mature_cutoff())
            if start >= end:
                return
            page_end = min(end, start+1000000)
            for bar in await self._verified_page(symbol, start, page_end):
                await self._put_rest(bar, expected_revision)
            start = page_end

    async def _repair(self):
        while True:
            await self.connected.wait()
            generation = self.generation
            try:
                end = await self._mature_cutoff(refresh=True)
                # Each symbol has its own repair task so a slow REST symbol cannot stall the other.
                results = await asyncio.gather(*(self._repair_symbol(s, end) for s in self.config.symbols), return_exceptions=True)
                if any(isinstance(r, BaseException) for r in results):
                    # Preserve class/location before aggregation flattens exceptions.
                    # This additional record contains no exception text or payload.
                    for error in results:
                        if isinstance(error, BaseException):
                            _log_repair_provenance(error, 'repair_symbol')
                    raise RuntimeError('; '.join(str(r) for r in results if isinstance(r, BaseException)))
                for symbol, timestamp, revision in await asyncio.to_thread(self.store.conflict_revisions):
                    await self._fill(symbol, timestamp, timestamp+1000, expected_revision=revision)
                snapshot = await asyncio.to_thread(self.store.snapshot)
                if generation == self.generation and snapshot['complete'] and now_ms()-snapshot['available_at_ms'] <= 2500 and self.connected.is_set():
                    if not self.synchronized:
                        self.sync_at = now_ms()
                        self.fresh.clear()
                    self.synchronized = True
                    self.needs_sync.clear()
                    self.store.set_status(synchronized=True, backfilling=False, fresh_symbols=sorted(self.fresh), sync_reason=None)
            except Exception as exc:
                self.invalidate(f'REST repair: {exc}')
                _log_repair_provenance(exc, 'repair')
                log.warning('REST repair incomplete: %s', exc)
            await asyncio.sleep(self.config.repair_interval_seconds)

    async def _repair_symbol(self, symbol, end):
        health = await asyncio.to_thread(self.store.health, now_ms())
        state = health['symbols'][symbol]
        cutoff = max(0, end-self.config.retention_days*86400000)
        start = max(cutoff, min(end-3600000, state['last_available_at_ms'] or end))
        ranges = await asyncio.to_thread(self.store.missing_ranges, symbol, start, end)
        # Resume older interrupted repairs inside the promised retention period too.
        ranges += [(max(cutoff, a), min(end, b)) for a, b in state['historical_gaps']+state['gaps'] if b > cutoff and a < end]
        merged = []
        for a, b in sorted(ranges):
            if merged and a <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(b, merged[-1][1]))
            else:
                merged.append((a, b))
        for a, b in merged:
            await self._fill(symbol, a, b)

    async def _sample_clock(self):
        async with self.clock_lock:
            start = now_ms()
            sent = monotonic()
            try:
                data = await self.rest('/api/v3/time')
                end = now_ms()
                received = monotonic()
                rtt_ms = (received-sent)*1000
                if (type(data['serverTime']) is not int or data['serverTime'] < 0
                        or not 0 <= rtt_ms <= 1000
                        or abs((end-start)-rtt_ms) > 500):
                    raise RuntimeError('uncertain exchange clock sample')
                offset = data['serverTime']-(start+end)//2
                self.clock_sample = (data['serverTime'], received, end)
                self.store.set_status(clock_offset_ms=offset)
            except Exception:
                self.clock_sample = None
                self.store.set_status(clock_offset_ms=None)
                raise

    async def _closed_cutoff(self, refresh=False):
        if self.clock_sample is not None:
            age = monotonic()-self.clock_sample[1]
            refresh = (refresh or not 0 <= age <= 5
                       or abs(now_ms()-self.clock_sample[2]-age*1000) > 500)
        if refresh or self.clock_sample is None:
            await self._sample_clock()
        # The received serverTime is already confirmed, even with asymmetric
        # latency. Never advance it using a midpoint offset or local elapsed time.
        return self.clock_sample[0]//1000*1000

    async def _mature_cutoff(self, refresh=False):
        # Publication grace and repeated reads are empirical checks, not an SLA.
        return max(0, await self._closed_cutoff(refresh)-REST_PUBLICATION_GRACE_MS)

    async def _clock(self):
        while True:
            try:
                await self._sample_clock()
            except Exception:
                pass
            await asyncio.sleep(self.config.clock_interval_seconds)

    async def _maintenance(self):
        while True:
            await asyncio.to_thread(self.store.maintenance, now_ms())
            self.store.set_status(queue_depth=self.queue.qsize())
            await asyncio.sleep(30)
