"""Real SQLite regression tests for durable cursors, audit and bounded queries."""
import os
import gzip
import json
from concurrent.futures import ThreadPoolExecutor
import tempfile
import unittest

from market_data.bars import from_rest, from_ws
from market_data.storage import CapacityError, CursorError, Store
from tests.test_market_data_bars import closed


def bar(t=1000, symbol='BTCUSDT'):
    return from_ws(closed(symbol, t), t+1010)


def publication_cases():
    """Literal values from the five controller-observed publication races."""
    cases = [
        ('BTCUSDT', 1789119716000,
         ['76892.99000000', '76892.99000000', '76892.98000000', '76892.98000000', '0.12269000', '9434.00088450', 5, '0.11683000', '8983.40802170'],
         ['76892.99000000', '76892.99000000', '76892.98000000', '76892.98000000', '0.12241000', '9412.47085010', 4, '0.11683000', '8983.40802170']),
        ('BTCUSDT', 1789119717000,
         ['76892.98000000', '76895.90000000', '76892.98000000', '76895.90000000', '3.45713000', '265829.06495830', 94, '3.40863000', '262099.75542830'],
         ['76892.98000000', '76892.99000000', '76892.98000000', '76892.99000000', '0.04885000', '3756.22207650', 4, '0.00035000', '26.91254650']),
        ('ETHUSDT', 1789119739000,
         ['2464.53000000', '2464.53000000', '2464.53000000', '2464.53000000', '0.30930000', '762.27912900', 2, '0.00000000', '0.00000000'],
         ['2464.54000000', '2464.54000000', '2464.54000000', '2464.54000000', '0.00000000', '0.00000000', 0, '0.00000000', '0.00000000']),
        ('BTCUSDT', 1789119749000,
         ['76958.37000000', '76958.37000000', '76958.36000000', '76958.37000000', '0.06737000', '5184.68537150', 40, '0.06583000', '5066.16949710'],
         ['76958.37000000', '76958.37000000', '76958.37000000', '76958.37000000', '0.00007000', '5.38708590', 2, '0.00007000', '5.38708590']),
        ('BTCUSDT', 1789119844000,
         ['76943.47000000', '76943.47000000', '76943.47000000', '76943.47000000', '0.00081000', '62.32421070', 2, '0.00081000', '62.32421070'],
         ['76943.47000000', '76943.47000000', '76943.47000000', '76943.47000000', '0.00071000', '54.62986370', 1, '0.00071000', '54.62986370'])]
    result = []
    for symbol, t, final, partial in cases:
        payload = closed(symbol, t)
        payload['k'].update(dict(zip(('o', 'h', 'l', 'c', 'v', 'q', 'n', 'V', 'Q'), final)))
        ws = from_ws(payload, t+1012)
        row = [t, *partial[:5], t+999, *partial[5:], '0']
        result.append((ws, from_rest(row, symbol, t+1017)))
    return result


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.temp.name, 'market.db')
        self.store = Store(self.path)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_duplicate_restart_and_decimal_equivalence(self):
        self.assertEqual(self.store.put(bar())['cursor'], 1)
        duplicate = bar()
        duplicate['close'] = '100.0100'
        self.assertIsNone(self.store.put(duplicate))
        self.store.close()
        self.store = Store(self.path)
        self.assertEqual(self.store.put(bar(2000))['cursor'], 2)
        self.assertEqual(len(self.store.events_after(0)), 2)

    def test_gap_and_repair_preserve_actual_receipt(self):
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            self.store.put(bar(1000, symbol))
            self.store.put(bar(3000, symbol))
        self.assertFalse(self.store.snapshot(3)['complete'])
        self.assertEqual(self.store.health(4010)['symbols']['BTCUSDT']['gaps'], [[2000, 3000]])
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            repair = bar(2000, symbol)
            repair.update(source='rest_backfill', received_at_ms=9000)
            self.store.put(repair)
        snapshot = self.store.snapshot(3)
        self.assertTrue(snapshot['complete'])
        self.assertEqual(snapshot['cursor'], 6)
        self.assertEqual(snapshot['available_at_ms'], 4000)
        self.assertEqual(snapshot['bars']['BTCUSDT'][1]['received_at_ms'], 9000)

    def test_missing_ranges_include_retained_historical_holes_and_edges(self):
        for t in (1000, 3000, 4000, 7000):
            self.store.put(bar(t))
        self.assertEqual(self.store.missing_ranges('BTCUSDT', 0, 9000), [(0, 1000), (2000, 3000), (5000, 7000), (8000, 9000)])
        self.assertEqual(self.store.missing_ranges('ETHUSDT', 0, 9000), [(0, 9000)])

    def test_conflict_quarantine_and_immutable_correction_audit(self):
        original = self.store.put(bar())
        changed = bar()
        changed['close'] = '100.02'
        event = self.store.put(changed)
        self.assertEqual((event['kind'], event['bar']['quality']), ('correction', 'conflict'))
        self.assertEqual(self.store.conflicts(), [('BTCUSDT', 1000)])
        changed.update(source='rest_backfill', received_at_ms=10000)
        repair = self.store.put(changed, expected_revision=2)
        self.assertEqual((repair['kind'], repair['bar']['revision'], repair['bar']['quality']), ('correction', 3, 'ok'))
        self.assertEqual(self.store.events_after(0)[0], original)
        self.assertEqual(self.store.bars('BTCUSDT')['bars'][0]['first_received_at_ms'], 2010)
        self.assertEqual(self.store.conflicts(), [])

    def test_literal_ordinary_rest_never_authorizes_a_correction(self):
        for ws, partial in publication_cases():
            with self.subTest(symbol=ws['symbol'], t=ws['open_time_ms']):
                original = self.store.put(ws)
                event = self.store.put(partial)
                self.assertEqual(event['bar']['quality'], 'conflict')
                self.assertIsNone(self.store.put(partial), 'repeating REST must not clear quarantine')
                self.assertIn(original, self.store.events_after(0))

    def test_insert_only_fill_cannot_replace_intervening_ws_or_conflict(self):
        for ws, partial in publication_cases():
            original = self.store.put(ws)
            before = self.store.events_after(0)
            self.assertIsNone(self.store.put(partial, missing_only=True))
            self.assertEqual(self.store.events_after(0), before)
            self.assertEqual(self.store.bars(ws['symbol'], ws['open_time_ms'], ws['available_at_ms'])['bars'][0], original['bar'])
            conflict = self.store.put(partial)
            self.assertIsNone(self.store.put(ws | {'source': 'rest_backfill', 'event_time_ms': None}, missing_only=True))
            self.assertEqual(self.store.events_after(conflict['cursor']), [])

    def test_rest_first_conflict_requires_exact_revision_reconciliation(self):
        for ws, partial in publication_cases():
            original = self.store.put(partial)
            conflicted = self.store.put(ws)
            self.assertEqual(conflicted['bar']['quality'], 'conflict')
            verification = ws | {'source': 'rest_backfill', 'event_time_ms': None, 'received_at_ms': ws['available_at_ms']+3000}
            newer = self.store.put(partial)
            self.assertIsNone(self.store.put(verification, expected_revision=conflicted['bar']['revision']))
            self.assertEqual(self.store.events_after(newer['cursor']), [])
            fixed = self.store.put(verification, expected_revision=newer['bar']['revision'])
            self.assertEqual(fixed['bar']['quality'], 'ok')
            self.assertEqual(fixed['bar']['close'], ws['close'])
            self.assertEqual(fixed['bar']['first_received_at_ms'], original['bar']['received_at_ms'])
            self.assertIsNone(self.store.put(partial, expected_revision=newer['bar']['revision']))
            self.assertIn(original, self.store.events_after(0))

    def test_pagination_is_exclusive_and_limits_are_bounded(self):
        for t in (1000, 2000, 3000):
            self.store.put(bar(t))
        result = self.store.bars('BTCUSDT', 1000, 4000, 2)
        self.assertEqual([b['open_time_ms'] for b in result['bars']], [1000, 2000])
        self.assertEqual(result['next_start_ms'], 3000)
        self.assertFalse(result['complete'])
        self.assertEqual(self.store.bars('BTCUSDT', limit=2)['bars'][0]['open_time_ms'], 2000)
        for bad in (0, -1, 10001):
            with self.assertRaises(ValueError):
                self.store.bars('BTCUSDT', limit=bad)
        with self.assertRaises(CursorError):
            self.store.events_after(100)

    def test_retention_expires_cursor_and_accounts_files(self):
        self.store.put(bar())
        self.store.maintenance(8*86400000)
        with self.assertRaises(CursorError):
            self.store.events_after(0)
        self.assertEqual(self.store.put(bar(8*86400000))['cursor'], 2)
        actual = sum(os.path.getsize(self.path+s) for s in ('', '-wal', '-shm') if os.path.exists(self.path+s))
        self.assertEqual(self.store.health(8*86400000)['database_bytes'], actual)

    def test_capacity_write_failure_is_visible(self):
        self.store.max_bytes = 1
        with self.assertRaises(CapacityError):
            self.store.put(bar())
        self.assertFalse(self.store.health(2010)['ready'])
        self.assertIn('capacity', str(self.store.health(2010)['errors']))

    def test_snapshot_and_cursor_are_one_read_transaction(self):
        other = Store(self.path)
        def write():
            for t in range(1000, 101000, 1000):
                for symbol in ('BTCUSDT', 'ETHUSDT'):
                    other.put(bar(t, symbol))
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(write)
                for _ in range(200):
                    snapshot = self.store.snapshot(2)
                    if snapshot['cursor'] >= 2:
                        self.assertEqual(snapshot['available_at_ms'], (snapshot['cursor']//2+1)*1000)
                future.result()
        finally:
            other.close()

    def test_small_snapshot_cannot_claim_3000_second_readiness(self):
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            self.store.put(bar(1000, symbol))
        self.store.set_status(ws_connected=True, backfilling=False, synchronized=True,
                              fresh_symbols=['BTCUSDT', 'ETHUSDT'], clock_offset_ms=0)
        self.assertFalse(self.store.snapshot(1)['ready'])

    def test_old_gap_does_not_poison_current_window(self):
        self.store.put(bar(1000))
        for symbol in ('BTCUSDT', 'ETHUSDT'):
            for t in range(10000, 3010000, 1000):
                self.store.put(bar(t, symbol))
        self.store.set_status(ws_connected=True, backfilling=False,
                              synchronized=True, fresh_symbols=['BTCUSDT', 'ETHUSDT'], clock_offset_ms=0,
                              fresh_received_at_ms={'BTCUSDT': 3010010, 'ETHUSDT': 3010010})
        health = self.store.health(3010010)
        self.assertTrue(health['ready'])
        self.assertEqual(health['symbols']['BTCUSDT']['gaps'], [])
        self.assertEqual(health['symbols']['BTCUSDT']['historical_gaps'], [[2000, 10000]])
        self.store.maintenance(3010010)
        projected = os.path.getsize(self.path)/6001 * 1209600 + 2*1024**2
        self.assertLess(projected, 512*1024**2, 'seven-day row storage plus WAL exceeds budget')
        self.store.set_status(fresh_received_at_ms={'BTCUSDT': 3010010, 'ETHUSDT': 3007000})
        self.assertFalse(self.store.health(3010010)['ready'], 'REST catch-up must not conceal stalled ETH WS')

    def test_real_fixture_storage_budget(self):
        fixture = os.environ.get('B3_PARITY_FIXTURE', 'C:/heisuo/project/AI_design/outputs/b3_live_deployment_20260911/parity-fixtures.json.gz')
        if not os.path.exists(fixture):
            self.skipTest('controller historical parity fixture unavailable')
        with gzip.open(fixture, 'rt') as handle:
            raw = json.load(handle)['cases'][0]['raw']
        for symbol, rows in raw.items():
            for row in rows:
                sample = bar(row['timestamp_ms'], symbol)
                for key in ('open', 'high', 'low', 'close', 'volume', 'quote_volume', 'taker_buy_volume', 'taker_buy_quote_volume'):
                    sample[key] = format(row[key], '.8f')
                sample['trades'] = row['trades']
                self.store.put(sample)
        self.store.maintenance(max(r['timestamp_ms'] for rows in raw.values() for r in rows)+1000)
        projected = os.path.getsize(self.path)/6000*1209600 + 2*1024**2
        print(f'\nmarket-data sizing: rows=6000 db={os.path.getsize(self.path)} all_files={self.store.size_bytes()} projected_7d_mib={projected/1024**2:.2f}')
        self.assertLess(projected, 512*1024**2, f'realistic seven-day projection={projected/1024**2:.1f} MiB')


if __name__ == '__main__':
    unittest.main()
