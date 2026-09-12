"""Normalize closed exchange bars without losing decimal precision."""
from decimal import Decimal, InvalidOperation

SYMBOLS = ('BTCUSDT', 'ETHUSDT')
NUMERIC = ('open', 'high', 'low', 'close', 'volume', 'quote_volume',
           'taker_buy_volume', 'taker_buy_quote_volume')
VALUE_FIELDS = ('exchange', 'market', 'symbol', 'interval', 'open_time_ms',
                'close_time_ms', 'available_at_ms', *NUMERIC, 'trades')


def same_values(left, right):
    return all((Decimal(left[k]) == Decimal(right[k]) if k in NUMERIC else left[k] == right[k]) for k in VALUE_FIELDS)


def validate(bar):
    try:
        if (bar['symbol'] not in SYMBOLS or bar['exchange'] != 'binance'
                or bar['market'] != 'spot' or bar['interval'] != '1s'):
            raise ValueError('unsupported market/symbol/interval')
        t = bar['open_time_ms']
        if type(t) is not int or t < 0 or t % 1000 or bar['close_time_ms'] != t+999 or bar['available_at_ms'] != t+1000:
            raise ValueError('invalid bar timestamps')
        if any(not isinstance(bar[key], str) for key in NUMERIC):
            raise ValueError('prices and volumes must be exchange decimal strings')
        values = {key: Decimal(bar[key]) for key in NUMERIC}
        if any(not v.is_finite() for v in values.values()):
            raise ValueError('nonfinite decimal')
        if any(values[k] <= 0 for k in NUMERIC[:4]) or any(values[k] < 0 for k in NUMERIC[4:]):
            raise ValueError('invalid price or volume')
        if not (values['low'] <= min(values['open'], values['close']) <= max(values['open'], values['close']) <= values['high']):
            raise ValueError('inverted OHLC')
        if type(bar['trades']) is not int or bar['trades'] < 0:
            raise ValueError('invalid trades')
        if bar['source'] not in ('ws', 'rest_backfill'):
            raise ValueError('invalid source')
        event_time = bar['event_time_ms']
        if (event_time is None and bar['source'] == 'ws') or (event_time is not None and (type(event_time) is not int or event_time < 0)):
            raise ValueError('invalid exchange event timestamp')
        if type(bar['received_at_ms']) is not int or bar['received_at_ms'] < 0:
            raise ValueError('invalid receive time')
    except (KeyError, TypeError, InvalidOperation) as exc:
        raise ValueError('malformed bar') from exc
    return bar


def _make(symbol, t, end, values, trades, event, received, source):
    bar = dict(exchange='binance', market='spot', symbol=symbol, interval='1s',
               open_time_ms=t, available_at_ms=t+1000, close_time_ms=end,
               trades=trades, event_time_ms=event, received_at_ms=received,
               persisted_at_ms=0, source=source, revision=1, quality='ok')
    bar.update(zip(NUMERIC, values))
    return validate(bar)


def from_ws(payload: dict, received_at_ms: int) -> dict | None:
    try:
        data = payload.get('data', payload)
        k = data['k']
        if k['x'] is False:
            return None
        if k['x'] is not True or data['e'] != 'kline' or k['i'] != '1s' or data['s'] != k['s']:
            raise ValueError('invalid closed kline')
        return _make(k['s'], k['t'], k['T'],
                     [k[key] for key in ('o', 'h', 'l', 'c', 'v', 'q', 'V', 'Q')],
                     k['n'], data['E'], received_at_ms, 'ws')
    except (KeyError, TypeError) as exc:
        raise ValueError('malformed WS payload') from exc


def from_rest(row: list, symbol: str, received_at_ms: int) -> dict:
    try:
        return _make(symbol, row[0], row[6],
                     [row[i] for i in (1, 2, 3, 4, 5, 7, 9, 10)],
                     row[8], None, received_at_ms, 'rest_backfill')
    except (IndexError, TypeError) as exc:
        raise ValueError('malformed REST row') from exc
