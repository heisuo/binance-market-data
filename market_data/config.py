"""Explicit JSON configuration; public listening addresses are forbidden."""
from dataclasses import dataclass, fields
import ipaddress
import json
from urllib.parse import urlsplit

from .bars import SYMBOLS


@dataclass
class Config:
    db_path: str
    host: str = '127.0.0.1'
    port: int = 8765
    log_path: str = 'logs/market-data.log'
    symbols: tuple = SYMBOLS
    rest_url: str = 'https://data-api.binance.vision'
    ws_url: str = 'wss://data-stream.binance.vision:443/stream?streams=btcusdt@kline_1s/ethusdt@kline_1s'
    max_bytes: int = 536870912
    retention_days: int = 7
    queue_size: int = 8192
    stream_backlog: int = 1000
    stream_send_timeout: float = 5
    rest_retries: int = 5
    retry_base_seconds: float = .5
    repair_interval_seconds: float = 1
    clock_interval_seconds: float = 30
    rotation_seconds: float = 23*3600

    def __post_init__(self):
        try:
            if not ipaddress.ip_address(self.host).is_loopback:
                raise ValueError('bind host must be a loopback IP')
        except ValueError as exc:
            raise ValueError('bind host must be a loopback IP') from exc
        self.symbols = tuple(self.symbols)
        if set(self.symbols) != set(SYMBOLS) or len(self.symbols) != 2:
            raise ValueError('this service requires BTCUSDT and ETHUSDT')
        if not 0 <= self.port <= 65535:
            raise ValueError('invalid port')
        for name in ('queue_size', 'stream_backlog', 'rest_retries', 'max_bytes', 'retention_days'):
            if type(getattr(self, name)) is not int or getattr(self, name) <= 0:
                raise ValueError(f'invalid {name}')
        if self.stream_backlog > 9999 or self.queue_size > 100000:
            raise ValueError('queue limit too large')
        for name in ('stream_send_timeout', 'retry_base_seconds', 'repair_interval_seconds', 'clock_interval_seconds', 'rotation_seconds'):
            if not 0 < getattr(self, name) <= 82800:
                raise ValueError(f'invalid {name}')
        for url, schemes in ((self.rest_url, ('https', 'http')), (self.ws_url, ('wss', 'ws'))):
            parsed = urlsplit(url)
            if parsed.scheme not in schemes or not parsed.hostname or parsed.username or parsed.password:
                raise ValueError('invalid public market-data URL')
            if parsed.scheme in ('http', 'ws'):
                try:
                    local = ipaddress.ip_address(parsed.hostname).is_loopback
                except ValueError:
                    local = False
                if not local:
                    raise ValueError('unencrypted endpoints are allowed only on loopback')

    @classmethod
    def load(cls, path):
        with open(path, encoding='utf-8') as handle:
            values = json.load(handle)
        unknown = set(values)-{f.name for f in fields(cls)}
        if unknown:
            raise ValueError(f'unknown configuration fields: {sorted(unknown)}')
        return cls(**values)
