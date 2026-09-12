"""Bounded public Binance WS connectivity probe; never opens a service database."""
import argparse
import asyncio
import ipaddress
import json
import math
from pathlib import Path
import sys
import time
from urllib.parse import urlsplit

import aiohttp

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from market_data.bars import from_ws, SYMBOLS
from market_data.config import Config

REST_URL = Config.__dataclass_fields__['rest_url'].default
WS_URL = Config.__dataclass_fields__['ws_url'].default


def allowed_url(value, public):
    parsed = urlsplit(value)
    if value == public:
        return
    if parsed.username or parsed.password or not ipaddress.ip_address(parsed.hostname or '').is_loopback:
        raise ValueError('Probe uses only fixed public Binance endpoints or isolated loopback test endpoints')
    if parsed.scheme not in ('http', 'ws'):
        raise ValueError('Loopback probe URL must be HTTP or WS')


async def probe(duration_seconds=30, rest_url=REST_URL, ws_url=WS_URL):
    result = dict(passed=False, closed_counts={s:0 for s in SYMBOLS}, failures=[], samples=[])
    try:
        if not math.isfinite(duration_seconds) or not 0 < duration_seconds <= 300:
            raise ValueError('Probe duration must be >0 and <=300 seconds')
        allowed_url(rest_url, REST_URL)
        allowed_url(ws_url, WS_URL)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10), trust_env=False) as session:
            started = time.time_ns()//1_000_000
            async with session.get(rest_url+'/api/v3/time', allow_redirects=False) as response:
                response.raise_for_status()
                exchange_time = (await response.json())['serverTime']
            received = time.time_ns()//1_000_000
            result['clock_offset_ms'] = exchange_time-(started+received)/2
            result['rest_rtt_ms'] = received-started
            if abs(result['clock_offset_ms']) > 500 or result['rest_rtt_ms'] > 1000:
                result['failures'].append('Clock sample outside 500ms skew / 1000ms RTT bounds')
            last = {}
            last_received = {}
            seen = {s:set() for s in SYMBOLS}
            async with session.ws_connect(ws_url, heartbeat=20, max_msg_size=65536) as ws:
                until = time.monotonic()+duration_seconds
                result['started_at_ms'] = time.time_ns()//1_000_000
                while time.monotonic() < until:
                    try:
                        message = await asyncio.wait_for(ws.receive(), timeout=max(.001, until-time.monotonic()))
                    except asyncio.TimeoutError:
                        break
                    if message.type != aiohttp.WSMsgType.TEXT:
                        result['failures'].append('WebSocket closed or errored before observation ended')
                        break
                    bar = from_ws(json.loads(message.data), time.time_ns()//1_000_000)
                    if bar is None:
                        continue
                    symbol, at = bar['symbol'], bar['available_at_ms']
                    previous = last.get(symbol)
                    if at == previous:
                        continue
                    if previous is not None and at != previous+1000:
                        result['failures'].append(symbol+' noncontiguous or unordered closed seconds')
                    last[symbol] = at
                    last_received[symbol] = bar['received_at_ms']
                    seen[symbol].add(at)
                    result['closed_counts'][symbol] += 1
                    result['samples'].append(dict(symbol=symbol, available_at_ms=at,
                        event_time_ms=bar['event_time_ms'], received_at_ms=bar['received_at_ms'],
                        receipt_ms=bar['received_at_ms']-at))
                result['finished_at_ms'] = time.time_ns()//1_000_000
            if any(count == 0 for count in result['closed_counts'].values()):
                result['failures'].append('Both symbols require closed WS observations')
            result['paired_seconds'] = len(seen[SYMBOLS[0]] & seen[SYMBOLS[1]])
            if not result['paired_seconds']:
                result['failures'].append('No aligned closed pair was observed')
            result['final_available_at_ms'] = dict(last)
            result['final_receipt_age_ms'] = {s: result['finished_at_ms']-last_received[s]
                if s in last_received else None for s in SYMBOLS}
            for symbol, age in result['final_receipt_age_ms'].items():
                if age is None or not 0 <= age <= 2500:
                    result['failures'].append(symbol+' final receipt outside 2500ms freshness bound')
            result['unmatched_tail_ms'] = abs(last[SYMBOLS[0]]-last[SYMBOLS[1]]) if len(last) == 2 else None
            if result['unmatched_tail_ms'] is not None and result['unmatched_tail_ms'] > 1000:
                result['failures'].append('Final unmatched tail exceeds one closed second')
            result['passed'] = not result['failures']
    except (OSError, ValueError, KeyError, aiohttp.ClientError, asyncio.TimeoutError) as exc:
        result['failures'].append(str(exc))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--duration-seconds', type=int, default=30)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    with args.output.open('x', encoding='utf-8') as output:
        result = asyncio.run(probe(args.duration_seconds))
        json.dump(result, output, indent=2, allow_nan=False)
        output.write('\n')
    print(json.dumps(dict(passed=result['passed'], closed_counts=result['closed_counts'], failures=result['failures'])))
    return 0 if result['passed'] else 1


if __name__ == '__main__':
    sys.exit(main())
