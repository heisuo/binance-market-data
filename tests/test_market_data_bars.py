"""Breaks caught: accepting provisional/invalid bars or inventing receive times."""
import copy
import unittest

from market_data.bars import from_rest, from_ws


def closed(symbol='BTCUSDT', time=1000):
    return {'e': 'kline', 'E': time+1005, 's': symbol, 'k': {
        't': time, 'T': time+999, 's': symbol, 'i': '1s', 'o': '100.00',
        'h': '101.00', 'l': '99.00', 'c': '100.01', 'v': '2', 'q': '200',
        'n': 3, 'V': '1', 'Q': '100', 'x': True, 'f': 0, 'L': 2}}


class NormalizationTests(unittest.TestCase):
    def test_closed_contract_and_combined_stream(self):
        bar = from_ws({'stream': 'btcusdt@kline_1s', 'data': closed()}, 2010)
        self.assertEqual(bar, {'exchange': 'binance', 'market': 'spot',
            'symbol': 'BTCUSDT', 'interval': '1s', 'open_time_ms': 1000,
            'available_at_ms': 2000, 'close_time_ms': 1999, 'open': '100.00',
            'high': '101.00', 'low': '99.00', 'close': '100.01', 'volume': '2',
            'quote_volume': '200', 'taker_buy_volume': '1', 'taker_buy_quote_volume': '100',
            'trades': 3, 'event_time_ms': 2005, 'received_at_ms': 2010,
            'persisted_at_ms': 0, 'source': 'ws', 'revision': 1, 'quality': 'ok'})

    def test_provisional_discarded(self):
        payload = closed()
        payload['k']['x'] = False
        self.assertIsNone(from_ws(payload, 2010))

    def test_ws_event_timestamp_requires_nonnegative_integer(self):
        for value in ('2005', {}, [], -1, True, False, None):
            with self.subTest(value=value):
                payload = closed()
                payload['E'] = value
                with self.assertRaises(ValueError):
                    from_ws(payload, 2010)
        payload = closed()
        payload['E'] = 0
        self.assertEqual(from_ws(payload, 2010)['event_time_ms'], 0)

    def test_reject_invalid_values(self):
        for field, value in [('s', 'DOGEUSDT'), ('i', '1m'), ('v', '-1'),
                ('c', 'NaN'), ('q', 'Infinity'), ('h', '99'), ('t', 1001),
                ('T', 2000), ('n', -1), ('o', '0'), ('x', 'true'), ('c', 100.01)]:
            with self.subTest(field=field, value=value):
                payload = copy.deepcopy(closed())
                payload['k'][field] = value
                with self.assertRaises(ValueError):
                    from_ws(payload, 2010)

    def test_rest_metadata_is_truthful(self):
        row = [1000, '100.00', '101.00', '99.00', '100.01', '2', 1999,
               '200', 3, '1', '100', '0']
        bar = from_rest(row, 'ETHUSDT', 9000)
        self.assertEqual((bar['available_at_ms'], bar['received_at_ms'],
                          bar['event_time_ms'], bar['source']), (2000, 9000, None, 'rest_backfill'))


if __name__ == '__main__':
    unittest.main()
