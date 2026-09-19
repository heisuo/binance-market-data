"""Strict HIBT public index adapter, not trade/mark/ticker substitution."""
from decimal import Decimal,InvalidOperation

SYMBOLS={'btc_usdt':'BTCUSDT','eth_usdt':'ETHUSDT'}

def parse_quote(message,received_ms):
    if not isinstance(message,dict): raise ValueError('malformed_message')
    topic=message.get('type','')
    if topic not in {s+'.index' for s in SYMBOLS}: return None
    data=message.get('data')
    if not isinstance(data,dict): raise ValueError('malformed_index')
    symbol=topic.split('.')[0]; at=data.get('time'); price=data.get('price')
    if (data.get('symbol')!=symbol or type(at) is not int or at<=0
            or type(received_ms) is not int or at>received_ms+1000
            or not isinstance(price,str) or not 0<len(price)<=48):
        raise ValueError('invalid_index_fields')
    try: value=Decimal(price)
    except InvalidOperation: raise ValueError('invalid_index_price') from None
    if not value.is_finite() or not 0<value<Decimal('1e12'):
        raise ValueError('invalid_index_price')
    return dict(symbol=SYMBOLS[symbol],at_ms=at,received_ms=received_ms,price=price)
