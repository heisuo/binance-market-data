import tempfile,unittest
from pathlib import Path
from market_data.hibt_protocol import parse_quote
from market_data.hibt_store import QuoteStore

def msg(at=9000,price='81331.704'):
    return dict(type='btc_usdt.index',ts=at+10,data=dict(symbol='btc_usdt',price=price,time=at))

class ProtocolTests(unittest.TestCase):
    def test_real_index_shape_and_exact_price(self):
        q=parse_quote(msg(),9030)
        self.assertEqual(q,dict(symbol='BTCUSDT',at_ms=9000,received_ms=9030,price='81331.704'))
        self.assertIsNone(parse_quote(dict(type='hello',data='success'),9030))
    def test_invalid_index_and_wrong_source(self):
        for data in (msg(price='NaN'),msg(price='0'),msg(price=1.2),msg(at=True),
                     dict(type='btc_usdt.index',data=dict(symbol='eth_usdt',price='2',time=9000)),
                     msg(at=11000)):
            with self.subTest(data=data), self.assertRaises(ValueError): parse_quote(data,9030)
        self.assertIsNone(parse_quote(dict(type='btc_usdt.trade',data=[]),9030))

class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'quotes.db'
        self.s=QuoteStore(self.path); self.addCleanup(lambda:self.s.close())
        self.conn=self.s.begin(8000)
    def put(self,at,received=None,price='100'):
        self.s.put(self.conn,dict(symbol='BTCUSDT',at_ms=at,received_ms=received or at+20,price=price))
    def test_lookup_has_no_future_or_late_lookahead(self):
        self.put(9000); self.put(10001); self.put(10000,12001)
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['price'],'100')
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['at_ms'],9000)
        self.assertEqual(self.s.lookup('BTCUSDT',12002)['reason'],'missing_or_stale')
    def test_disconnection_prevents_carry_across_gap(self):
        self.put(9000); self.s.end(self.conn,9500)
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['reason'],'missing_or_stale')
        self.conn=self.s.begin(10500); self.put(11000)
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['reason'],'missing_or_stale')
    def test_exact_age_and_duplicate_conflict(self):
        self.put(8000); self.put(10001)
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['at_ms'],8000)
        self.assertEqual(self.s.lookup('BTCUSDT',10000+1)['at_ms'],10001)
        self.put(10001)
        with self.assertRaises(ValueError): self.put(10001,price='101')
    def test_restart_closes_uncertain_session_and_retention(self):
        self.put(9000); self.s.close(); self.s=QuoteStore(self.path)
        self.assertEqual(self.s.lookup('BTCUSDT',10000)['reason'],'missing_or_stale')
        self.s.maintain(9000+8*86400000)
        self.assertEqual(self.s.db.execute('select count(*) from quotes').fetchone()[0],0)

if __name__=='__main__': unittest.main()
