"""Read-only HTTP and durable-cursor WS, independent of exchange connectivity."""
import asyncio
from aiohttp import web

from .storage import CursorError, now_ms


def create_app(store, stream_backlog=1000, stream_send_timeout=5):
    @web.middleware
    async def errors(request, handler):
        try:
            return await handler(request)
        except CursorError as exc:
            return web.json_response({'error': 'resync-required', 'detail': str(exc)}, status=409)
        except ValueError as exc:
            return web.json_response({'error': str(exc)}, status=400)

    app = web.Application(middlewares=[errors])
    sockets = set()

    async def health(request):
        return web.json_response(await asyncio.to_thread(store.health, now_ms()))

    async def bars(request):
        q = request.query
        for key, value in (('exchange', 'binance'), ('market', 'spot'), ('interval', '1s')):
            if q.get(key, value) != value:
                raise ValueError(f'unsupported {key}')
        data = await asyncio.to_thread(store.bars, q.get('symbol', ''),
                    int(q['start_ms']) if 'start_ms' in q else None,
                    int(q['end_ms']) if 'end_ms' in q else None, int(q.get('limit', 10000)))
        return web.json_response(data)

    async def snapshot(request):
        result = await asyncio.to_thread(store.snapshot, int(request.query.get('limit', 3000)))
        return web.json_response(result, status=200 if result['complete'] else 503)

    async def stream(request):
        cursor = int(request.query.get('after', '0'))
        initial = await asyncio.to_thread(store.events_after, cursor, stream_backlog+1)
        if len(initial) > stream_backlog:
            raise CursorError('resync-required: client backlog exceeded')
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=4096)
        await ws.prepare(request)
        sockets.add(ws)
        try:
            while not ws.closed:
                try:
                    events = initial if initial is not None else await asyncio.to_thread(store.events_after, cursor, stream_backlog+1)
                    initial = None
                    if len(events) > stream_backlog:
                        raise CursorError('client backlog exceeded')
                    for event in events:
                        await asyncio.wait_for(ws.send_json(event), stream_send_timeout)
                        cursor = event['cursor']
                    # Reading the peer also processes pongs/close frames; it cannot submit writes.
                    try:
                        message = await asyncio.wait_for(ws.receive(), .05)
                        if message.type in (web.WSMsgType.CLOSE, web.WSMsgType.CLOSED, web.WSMsgType.ERROR):
                            break
                    except TimeoutError:
                        pass
                except (CursorError, TimeoutError) as exc:
                    try:
                        await asyncio.wait_for(ws.send_json({'error': 'resync-required', 'detail': str(exc)}), 1)
                    except (TimeoutError, ConnectionError):
                        pass
                    await ws.close(code=1013, message=b'resync-required')
                    break
        except ConnectionError:
            pass
        finally:
            sockets.discard(ws)
            await ws.close()
        return ws

    async def shutdown(app):
        await asyncio.gather(*(ws.close(code=1001, message=b'shutdown') for ws in list(sockets)))

    app.on_shutdown.append(shutdown)
    app.router.add_get('/v1/health', health)
    app.router.add_get('/v1/bars', bars)
    app.router.add_get('/v1/snapshot', snapshot)
    app.router.add_get('/v1/stream', stream)
    return app
