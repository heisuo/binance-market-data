"""Exercise service boundaries through a real ephemeral HTTP/WS exchange."""
import asyncio
import json
import os
import tempfile
import unittest
from contextlib import asynccontextmanager
from time import monotonic
from unittest.mock import patch
from aiohttp import ClientSession, web

from market_data.api import create_app
from market_data.collector import Collector
from market_data.config import Config
from market_data.runtime import InstanceLock
from market_data.storage import Store, now_ms
from tests.test_market_data_bars import closed
from tests.test_market_data_storage import bar, publication_cases


async def serve(app):
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, '127.0.0.1', 0)
    await site.start()
    return runner, 'http://127.0.0.1:' + str(site._server.sockets[0].getsockname()[1])


async def eventually(predicate, timeout=90):
    async with asyncio.timeout(timeout):
        while not await predicate():
            await asyncio.sleep(.05)


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.store = Store(os.path.join(self.temp.name, 'market.db'))
        self.api_runner, self.api = await serve(create_app(self.store, stream_backlog=5))
        self.client = ClientSession()

    async def asyncTearDown(self):
        await self.client.close()
        await self.api_runner.cleanup()
        self.store.close()
        self.temp.cleanup()

    @asynccontextmanager
    async def publication_exchange(self, ws_bar, responses, exchange_now, retries=3):
        state = dict(responses=list(responses), exchange_now=exchange_now, requests=[], response_times=[],
                     requested=asyncio.Event(), release=None)
        async def clock(request):
            return web.json_response({'serverTime': state['exchange_now']})
        async def klines(request):
            state['requests'].append((dict(request.query), monotonic()))
            state['requested'].set()
            if state['release'] is not None:
                await state['release'].wait()
            candidate = state['responses'][0]
            if len(state['responses']) > 1:
                state['responses'].pop(0)
            state['response_times'].append(now_ms())
            return web.json_response([[candidate['open_time_ms'], candidate['open'], candidate['high'],
                candidate['low'], candidate['close'], candidate['volume'], candidate['close_time_ms'],
                candidate['quote_volume'], candidate['trades'], candidate['taker_buy_volume'],
                candidate['taker_buy_quote_volume'], '0']])
        app = web.Application()
        app.router.add_get('/api/v3/time', clock)
        app.router.add_get('/api/v3/klines', klines)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url, rest_retries=retries))
        collector.session = self.client
        writer = asyncio.create_task(collector._writer())
        try:
            yield collector, state
        finally:
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            await runner.cleanup()

    async def test_immature_repeated_rest_is_not_published_then_mature_pair_is(self):
        ws, partial = publication_cases()[3]
        async with self.publication_exchange(ws, [partial, partial], ws['available_at_ms']+1999) as (collector, state):
            for _ in range(2):
                await collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'])
            self.assertEqual(state['requests'], [])
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
            state['exchange_now'] = ws['available_at_ms']+2000
            state['responses'] = [ws, ws]
            await collector._sample_clock()
            await collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'])
            self.assertEqual(len(state['requests']), 2)
            self.assertGreaterEqual(state['requests'][1][1]-state['requests'][0][1], .25)
            stored = (await asyncio.to_thread(self.store.events_after, 0))[0]['bar']
            self.assertEqual((stored['volume'], stored['trades'], stored['source'], stored['event_time_ms']), ('0.06737000', 40, 'rest_backfill', None))
            self.assertLessEqual(state['response_times'][0], stored['first_received_at_ms'])
            self.assertLess(stored['first_received_at_ms'], state['response_times'][1])
            self.assertLessEqual(state['response_times'][1], stored['received_at_ms'])
            self.assertLessEqual(stored['received_at_ms'], stored['persisted_at_ms'])

    async def test_disagreeing_mature_reads_are_bounded_and_eventual_agreement_repairs(self):
        ws, partial = publication_cases()[1]
        async with self.publication_exchange(ws, [partial, ws, partial], ws['available_at_ms']+3000) as (collector, state):
            with self.assertRaisesRegex(RuntimeError, 'stabilize'):
                await collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'])
            self.assertEqual(len(state['requests']), 3)
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
            self.assertFalse((await asyncio.to_thread(self.store.health, now_ms()))['ready'])
            state['responses'] = [ws, ws]
            await collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'])
            events = await asyncio.to_thread(self.store.events_after, 0)
            self.assertEqual(len(events), 1)
            self.assertEqual((events[0]['bar']['high'], events[0]['bar']['trades']), ('76895.90000000', 94))

    async def test_inflight_missing_fill_cannot_overwrite_committed_ws(self):
        ws, partial = publication_cases()[1]
        async with self.publication_exchange(ws, [partial, partial], ws['available_at_ms']+3000) as (collector, state):
            state['release'] = asyncio.Event()
            fill = asyncio.create_task(collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms']))
            try:
                await asyncio.wait_for(state['requested'].wait(), 2)
                await collector.queue.put((ws, None))
                await collector.queue.join()
                original = await asyncio.to_thread(self.store.events_after, 0)
                state['release'].set()
                await asyncio.wait_for(fill, 3)
                self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), original)
                stored = (await asyncio.to_thread(self.store.bars, ws['symbol']))['bars'][0]
                self.assertEqual(stored, original[0]['bar'])
            finally:
                state['release'].set()
                fill.cancel()
                await asyncio.gather(fill, return_exceptions=True)

    async def test_reconciliation_inflight_cannot_clear_newer_conflict(self):
        ws, partial = publication_cases()[0]
        await asyncio.to_thread(self.store.put, partial)
        conflict = await asyncio.to_thread(self.store.put, ws)
        async with self.publication_exchange(ws, [ws, ws], ws['available_at_ms']+3000) as (collector, state):
            state['release'] = asyncio.Event()
            fill = asyncio.create_task(collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'], expected_revision=2))
            try:
                await asyncio.wait_for(state['requested'].wait(), 2)
                newer = await asyncio.to_thread(self.store.put, ws | {'volume': '0.12300000'})
                state['release'].set()
                await asyncio.wait_for(fill, 3)
                self.assertEqual(await asyncio.to_thread(self.store.events_after, newer['cursor']), [])
                self.assertEqual(await asyncio.to_thread(self.store.conflict_revisions), [(ws['symbol'], ws['open_time_ms'], 3)])
                await collector._fill(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'], expected_revision=3)
                event = (await asyncio.to_thread(self.store.events_after, newer['cursor']))[0]
                self.assertEqual((event['kind'], event['bar']['revision'], event['bar']['quality']), ('correction', 4, 'ok'))
                self.assertIn(conflict, await asyncio.to_thread(self.store.events_after, 0))
            finally:
                state['release'].set()
                fill.cancel()
                await asyncio.gather(fill, return_exceptions=True)

    async def test_api_snapshot_bridge_invalid_cursor_and_read_only_routes(self):
        self.store.put(bar())
        response = await self.client.get(self.api+'/v1/snapshot?limit=1')
        self.assertEqual(response.status, 503)
        self.store.put(bar(symbol='ETHUSDT'))
        snapshot = await (await self.client.get(self.api+'/v1/snapshot?limit=1')).json()
        self.assertEqual(snapshot['cursor'], 2)
        self.store.put(bar(2000))
        ws = await self.client.ws_connect(self.api+'/v1/stream?after=2')
        event = await ws.receive_json(timeout=2)
        self.assertEqual((event['cursor'], event['bar']['open_time_ms']), (3, 2000))
        self.assertEqual((await asyncio.to_thread(self.store.events_after, 2))[0], event)
        await ws.close()
        self.assertEqual((await self.client.get(self.api+'/v1/stream?after=99')).status, 409)
        self.assertEqual((await self.client.post(self.api+'/v1/bars')).status, 405)
        self.assertEqual((await self.client.get(self.api+'/v1/bars?symbol=BTCUSDT&limit=10001')).status, 400)
        for t in range(3000, 9000, 1000):
            self.store.put(bar(t))
        self.assertEqual((await self.client.get(self.api+'/v1/stream?after=0')).status, 409)

    async def test_expired_cursor_requires_resync(self):
        self.store.put(bar())
        self.store.maintenance(8*86400000)
        response = await self.client.get(self.api+'/v1/stream?after=0')
        self.assertEqual(response.status, 409)
        self.assertEqual((await response.json())['error'], 'resync-required')

    async def test_connected_slow_client_is_told_to_resynchronize(self):
        ws = await self.client.ws_connect(self.api+'/v1/stream?after=0')
        try:
            for t in range(1000, 8000, 1000):
                self.store.put(bar(t))
            message = await ws.receive_json(timeout=2)
            self.assertEqual(message['error'], 'resync-required')
        finally:
            await ws.close()

    async def test_writer_failure_reaches_fatal_health_state(self):
        self.store.max_bytes = 1
        collector = Collector(self.store, Config(db_path=self.store.path))
        task = asyncio.create_task(collector._writer())
        task.add_done_callback(collector._task_done)
        with self.assertLogs('market_data.collector', level='ERROR'):
            await collector.queue.put((bar(), None))
            await asyncio.wait_for(collector.fatal.wait(), 2)
        health = await asyncio.to_thread(self.store.health, now_ms())
        self.assertFalse(health['ready'])
        self.assertIn('capacity', str(health['errors']))

    async def test_public_binding_and_duplicate_instance_rejected(self):
        with self.assertRaises(ValueError):
            Config(db_path=self.store.path, host='0.0.0.0')
        path = os.path.join(self.temp.name, 'instance.lock')
        with InstanceLock(path):
            with self.assertRaises(RuntimeError):
                with InstanceLock(path):
                    pass

    async def test_exchange_warmup_reconnect_skew_and_stalled_symbol(self):
        sockets = set()
        requests = []
        skew = [0]
        stalled = [False]
        fail_requests = [1]
        flood = [False]
        skipped_eth = [None]
        empty_fault = [False]

        async def clock(request):
            return web.json_response({'serverTime': now_ms()+skew[0]})

        async def klines(request):
            requests.append(dict(request.query) | {'observed_ms': now_ms()})
            if empty_fault[0]:
                return web.json_response([])
            if fail_requests[0]:
                fail_requests[0] -= 1
                return web.json_response({'code': -1003, 'msg': 'limited'}, status=429, headers={'Retry-After': '0.01'})
            start = int(request.query['startTime'])
            end = min(int(request.query['endTime']), now_ms()//1000*1000-1)
            rows = [[t, '100.00', '101.00', '99.00', '100.01', '2', t+999, '200', 3, '1', '100', '0']
                    for t in range(start, min(end+1, start+int(request.query['limit'])*1000), 1000)]
            return web.json_response(rows)

        async def stream(request):
            ws = web.WebSocketResponse()
            await ws.prepare(request)
            sockets.add(ws)
            async def publish():
                while not ws.closed:
                    if flood[0]:
                        flood[0] = False
                        for _ in range(200):
                            await ws.send_json(closed('BTCUSDT', now_ms()//1000*1000-1000))
                    for symbol in ('BTCUSDT', 'ETHUSDT'):
                        if symbol == 'ETHUSDT' and stalled[0]:
                            continue
                        opening = now_ms()//1000*1000-1000
                        if symbol == 'ETHUSDT' and opening == skipped_eth[0]:
                            continue
                        await ws.send_json({'stream': symbol.lower()+'@kline_1s', 'data': closed(symbol, opening)})
                    await asyncio.sleep(.1)
            producer = asyncio.create_task(publish())
            try:
                async for _ in ws:
                    pass
            except (ConnectionError, asyncio.CancelledError):
                pass
            finally:
                producer.cancel()
                await asyncio.gather(producer, return_exceptions=True)
                sockets.discard(ws)
            return ws

        exchange = web.Application()
        exchange.router.add_get('/api/v3/time', clock)
        exchange.router.add_get('/api/v3/klines', klines)
        exchange.router.add_get('/stream', stream)
        runner, endpoint = await serve(exchange)
        config = Config(db_path=self.store.path, rest_url=endpoint,
                        ws_url=endpoint.replace('http:', 'ws:')+'/stream',
                        retry_base_seconds=.01, repair_interval_seconds=.1, clock_interval_seconds=.2, queue_size=32)
        collector = Collector(self.store, config)
        await collector.start()
        async def ready():
            return (await asyncio.to_thread(self.store.health, now_ms()))['ready']
        try:
            try:
                await eventually(ready)
            except TimeoutError:
                self.fail(str(await asyncio.to_thread(self.store.health, now_ms())))
            snapshot = await asyncio.to_thread(self.store.snapshot)
            self.assertEqual(len(snapshot['bars']['BTCUSDT']), 3000)
            self.assertTrue(any(b['source'] == 'rest_backfill' for b in snapshot['bars']['BTCUSDT']))
            self.assertTrue(all(int(r['limit']) <= 1000 and r['interval'] == '1s' for r in requests))
            self.assertTrue(all(int(r['endTime']) < r['observed_ms']-2000 for r in requests))
            self.assertGreater(snapshot['available_at_ms'], await collector._mature_cutoff())
            self.assertTrue(all(snapshot['bars'][s][-1]['source'] == 'ws' for s in ('BTCUSDT', 'ETHUSDT')))
            self.assertGreaterEqual(len((await asyncio.to_thread(self.store.bars, 'ETHUSDT'))['bars']), 3600)
            flood[0] = True
            async def overflow_seen():
                return (await asyncio.to_thread(self.store.health, now_ms())).get('queue_overflows', 0) > 0
            await eventually(overflow_seen, 5)
            try:
                await eventually(ready, 10)
            except TimeoutError:
                self.fail(str(await asyncio.to_thread(self.store.health, now_ms())))
            for ws in list(sockets):
                await ws.close()
            await eventually(ready)
            skipped_eth[0] = now_ms()//1000*1000
            async def hole_seen():
                health = await asyncio.to_thread(self.store.health, now_ms())
                return any(a <= skipped_eth[0] < b for a, b in health['symbols']['ETHUSDT']['gaps'])
            await eventually(hole_seen, 4)
            self.assertFalse(await ready())
            self.assertLess(await collector._mature_cutoff(), skipped_eth[0]+1000)
            missing = await asyncio.to_thread(self.store.bars, 'ETHUSDT', skipped_eth[0], skipped_eth[0]+1000)
            self.assertEqual(missing['bars'], [])
            await eventually(ready, 8)
            repaired = await asyncio.to_thread(self.store.bars, 'ETHUSDT', skipped_eth[0], skipped_eth[0]+1000)
            self.assertEqual(repaired['bars'][0]['source'], 'rest_backfill')
            async def skew_blocked():
                h = await asyncio.to_thread(self.store.health, now_ms())
                return h['clock_offset_ms'] is not None and h['clock_offset_ms'] > 500 and not h['ready']
            async def empty_diagnosed():
                health = await asyncio.to_thread(self.store.health, now_ms())
                return 'empty REST range' in (health.get('sync_reason') or '')
            with self.assertLogs('market_data.collector', level='WARNING') as diagnostic:
                skew[0], stalled[0], empty_fault[0] = 1500, True, True
                await eventually(skew_blocked, 5)
                await eventually(empty_diagnosed, 5)
                skew[0], empty_fault[0] = 0, False
            self.assertTrue(all(record.getMessage().startswith('REST repair incomplete: empty REST range ') for record in diagnostic.records), diagnostic.output)
            old = (await asyncio.to_thread(self.store.health, now_ms()))['symbols']['BTCUSDT']['last_available_at_ms']
            async def btc_progress():
                return (await asyncio.to_thread(self.store.health, now_ms()))['symbols']['BTCUSDT']['last_available_at_ms'] > old
            await eventually(btc_progress, 5)
            async def stalled_blocked():
                health = await asyncio.to_thread(self.store.health, now_ms())
                return health['clock_offset_ms'] is not None and abs(health['clock_offset_ms']) < 500 and not health['ready']
            await eventually(stalled_blocked, 5)
        finally:
            await collector.stop()
            for ws in list(sockets):
                await ws.close()
            await runner.cleanup()

    async def test_rest_rate_limit_retries_are_bounded(self):
        attempts = []
        async def limited(request):
            attempts.append(request.path)
            return web.json_response({'code': -1003, 'msg': 'limited'}, status=429, headers={'Retry-After': '0'})
        app = web.Application()
        app.router.add_get('/api/v3/time', limited)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url, retry_base_seconds=.001, rest_retries=2))
        try:
            async with ClientSession() as session:
                collector.session = session
                async with asyncio.timeout(2):
                    with self.assertRaises(RuntimeError):
                        await collector.rest('/api/v3/time')
                self.assertEqual(len(attempts), 2)
        finally:
            await runner.cleanup()

    async def test_local_ahead_clock_rejects_unfinished_rest_response(self):
        # Binance's 10000ms candle is unfinished at serverTime=10650 even
        # though local time=11050 and the allowed midpoint skew is -400ms.
        requests = []
        async def clock(request):
            requests.append(request.path)
            return web.json_response({'serverTime': 10650})
        async def klines(request):
            requests.append(dict(request.query))
            return web.json_response([
                [7000, '100.00', '101.00', '99.00', '100.01', '2', 7999, '200', 3, '1', '100', '0'],
                [8000, '100.00', '101.00', '99.00', '100.02', '2', 8999, '200', 3, '1', '100', '0']])
        app = web.Application()
        app.router.add_get('/api/v3/time', clock)
        app.router.add_get('/api/v3/klines', klines)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url))
        collector.session = self.client
        writer = asyncio.create_task(collector._writer())
        try:
            with patch('market_data.collector.now_ms', return_value=11050):
                with self.assertRaises(ValueError):
                    await collector._fill('BTCUSDT', 7000, 11000)
            self.assertEqual(requests[0], '/api/v3/time')
            self.assertEqual(requests[1]['endTime'], '7999')
            self.assertEqual((await asyncio.to_thread(self.store.health, 11050))['clock_offset_ms'], -400)
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
        finally:
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            await runner.cleanup()

    async def test_unknown_exchange_clock_blocks_rest_until_confirmed(self):
        klines_requested = []
        async def clock(request):
            raise web.HTTPServiceUnavailable()
        async def klines(request):
            klines_requested.append(dict(request.query))
            return web.json_response([[9000, '100.00', '101.00', '99.00', '100.01', '2', 9999, '200', 3, '1', '100', '0']])
        app = web.Application()
        app.router.add_get('/api/v3/time', clock)
        app.router.add_get('/api/v3/klines', klines)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url, rest_retries=1))
        collector.session = self.client
        writer = asyncio.create_task(collector._writer())
        try:
            with self.assertRaises(RuntimeError):
                await collector._fill('BTCUSDT', 9000, 10000)
            self.assertEqual(klines_requested, [])
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
        finally:
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            await runner.cleanup()

    async def test_stale_or_wall_clock_shifted_sample_must_be_refreshed(self):
        unavailable = [False]
        klines_requested = []
        async def clock(request):
            if unavailable[0]:
                raise web.HTTPServiceUnavailable()
            return web.json_response({'serverTime': 11000})
        async def klines(request):
            start = int(request.query['startTime'])
            klines_requested.append(start)
            return web.json_response([[start, '100.00', '101.00', '99.00', '100.01', '2', start+999, '200', 3, '1', '100', '0']])
        app = web.Application()
        app.router.add_get('/api/v3/time', clock)
        app.router.add_get('/api/v3/klines', klines)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url, rest_retries=1))
        collector.session = self.client
        writer = asyncio.create_task(collector._writer())
        try:
            for local_now, monotonic_now in ((101050, 100.0), (21050, 10.1)):
                with self.subTest(local_now=local_now, monotonic_now=monotonic_now):
                    unavailable[0] = False
                    with patch('market_data.collector.now_ms', return_value=11050), patch('market_data.collector.monotonic', return_value=10.0):
                        await collector._sample_clock()
                    unavailable[0] = True
                    with patch('market_data.collector.now_ms', return_value=local_now), patch('market_data.collector.monotonic', return_value=monotonic_now):
                        with self.assertRaises(RuntimeError):
                            await collector._fill('BTCUSDT', 10000, 11000)
            self.assertEqual(klines_requested, [])
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
        finally:
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            await runner.cleanup()

    async def test_uncertain_clock_response_does_not_authorize_rest(self):
        async def clock(request):
            return web.json_response({'serverTime': 11000})
        app = web.Application()
        app.router.add_get('/api/v3/time', clock)
        runner, url = await serve(app)
        collector = Collector(self.store, Config(db_path=self.store.path, rest_url=url))
        collector.session = self.client
        try:
            with patch('market_data.collector.now_ms', side_effect=[11050, 12150]), patch('market_data.collector.monotonic', side_effect=[10.0, 11.1]):
                with self.assertRaisesRegex(RuntimeError, 'uncertain'):
                    await collector._fill('BTCUSDT', 10000, 11000)
            self.assertEqual(await asyncio.to_thread(self.store.events_after, 0), [])
            self.assertIsNone((await asyncio.to_thread(self.store.health, 12150))['clock_offset_ms'])
        finally:
            await runner.cleanup()


if __name__ == '__main__':
    unittest.main()
