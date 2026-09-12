"""Process lock, bounded logs, loopback binding and graceful lifecycle."""
import asyncio
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import signal
from aiohttp import web

from .api import create_app
from .collector import Collector
from .storage import Store


class InstanceLock:
    def __init__(self, path):
        self.path, self.handle = path, None

    def __enter__(self):
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self.handle = open(self.path, 'a+b')
        try:
            if os.name == 'nt':
                import msvcrt
                self.handle.seek(0)
                if os.path.getsize(self.path) == 0:
                    self.handle.write(b'0')
                    self.handle.flush()
                    self.handle.seek(0)
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.handle.close()
            self.handle = None
            raise RuntimeError('collector already running for this database') from exc
        return self

    def __exit__(self, *args):
        if self.handle:
            self.handle.close()
            self.handle = None


def configure_logging(path):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    handler = RotatingFileHandler(path, maxBytes=10*1024**2, backupCount=4, encoding='utf-8')
    handler.setFormatter(logging.Formatter('%(asctime)s %(levelname)s %(name)s %(message)s'))
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


async def run(config):
    configure_logging(config.log_path)
    with InstanceLock(str(Path(config.db_path).resolve())+'.lock'):
        store = Store(config.db_path, config.max_bytes, config.retention_days)
        collector = Collector(store, config)
        runner = web.AppRunner(create_app(store, config.stream_backlog, config.stream_send_timeout), access_log=None)
        stopped = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stopped.set)
            except NotImplementedError:
                signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stopped.set))
        waiters = []
        try:
            await runner.setup()
            await web.TCPSite(runner, config.host, config.port).start()
            await collector.start()
            waiters = [asyncio.create_task(stopped.wait()), asyncio.create_task(collector.fatal.wait())]
            await asyncio.wait(waiters, return_when=asyncio.FIRST_COMPLETED)
            if collector.fatal.is_set():
                raise RuntimeError('collector task failed; inspect bounded log and database before restart')
        finally:
            for task in waiters:
                task.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)
            await collector.stop()
            await runner.cleanup()
            store.close()
