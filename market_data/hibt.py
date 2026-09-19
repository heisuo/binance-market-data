"""Isolated public HIBT index collector. No account credentials or trading API."""
import argparse,asyncio,json,logging,time,sqlite3
from aiohttp import web,ClientSession,ClientTimeout,WSMsgType,ClientError
from .hibt_protocol import parse_quote,SYMBOLS
from .hibt_store import QuoteStore,now_ms

WS_URL='wss://fapi.hibt0.com/v2/ws'
LOG=logging.getLogger('hibt')

class Collector:
    def __init__(self,store):
        self.store=store; self.connected=False; self.last={}; self.error=None
        self.started=now_ms(); self.last_maintenance=0; self.task=None
        self.last_hard_error=self.store.status().get('last_hard_error')
    def health(self):
        at=now_ms()
        if self.task is not None and self.task.done(): self.error='storage_failure'; self.connected=False
        fresh=all(s in self.last and -1000<=at-self.last[s]<=5000 for s in ('BTCUSDT','ETHUSDT'))
        return dict(component='hibt',exchange='hibt',price_type='index',ready=self.connected and fresh and not self.error,
            connected=self.connected,started_at_ms=self.started,heartbeat_at_ms=at,
            last_quotes=self.last,error=self.error,last_hard_error=self.last_hard_error,database_bytes=self.store.size())
    async def run(self):
        while True:
            connection=None
            try:
                self.store.maintain(now_ms())
                async with ClientSession(trust_env=False,timeout=ClientTimeout(total=10)) as client:
                    async with client.ws_connect(WS_URL,heartbeat=15,max_msg_size=65536) as ws:
                        connection=self.store.begin(now_ms()); self.last={}; self.connected=True; self.error=None
                        for s in SYMBOLS: await ws.send_json(dict(event='sub',topic=s+'.index'))
                        while True:
                            message=await asyncio.wait_for(ws.receive(),5)
                            if message.type!=WSMsgType.TEXT: raise ConnectionError('websocket_closed')
                            value=json.loads(message.data)
                            if isinstance(value,dict) and value.get('type')=='ping':
                                await ws.send_json(dict(event='pong')); continue
                            q=parse_quote(value,now_ms())
                            if q:
                                self.store.put(connection,q)
                                self.last[q['symbol']]=q['at_ms']
                            at=now_ms()
                            if at-self.last_maintenance>=60000:
                                self.store.maintain(at); self.last_maintenance=at
                            self.store.status(self.health())
            except asyncio.CancelledError: raise
            except Exception as exc:
                self.error=('storage_failure' if isinstance(exc,(sqlite3.Error,RuntimeError)) else
                    'invalid_index' if isinstance(exc,(ValueError,TypeError,KeyError)) else
                    'connection_unavailable' if isinstance(exc,(ClientError,TimeoutError,ConnectionError)) else 'program_error')
                if self.error!='connection_unavailable':
                    self.last_hard_error=dict(at_ms=now_ms(),kind=self.error)
                LOG.warning('hibt unavailable: %s',self.error)
            finally:
                self.connected=False
                if connection is not None: self.store.end(connection,now_ms())
                self.store.status(self.health())
            await asyncio.sleep(2)

def create_app(collector):
    app=web.Application()
    async def health(request): return web.json_response(collector.health())
    async def quote(request):
        try:
            at=int(request.query['at_ms'])
            if not 0<=at<=now_ms(): raise ValueError
            return web.json_response(collector.store.lookup(request.query['symbol'],at))
        except (KeyError,ValueError): return web.json_response(dict(error='invalid_query'),status=400)
    async def context(app):
        task=asyncio.create_task(collector.run()); collector.task=task
        try: yield
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
            collector.store.close()
    app.router.add_get('/v1/health',health); app.router.add_get('/v1/quote',quote)
    app.cleanup_ctx.append(context)
    return app

def main():
    p=argparse.ArgumentParser(); p.add_argument('--db',required=True); p.add_argument('--port',type=int,default=8766)
    a=p.parse_args(); logging.basicConfig(level=logging.WARNING)
    web.run_app(create_app(Collector(QuoteStore(a.db))),host='127.0.0.1',port=a.port,access_log=None,print=None)

if __name__=='__main__': main()
