from dataclasses import replace
import pytest
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.streaming.l2_fit import L2Fitter
from realtime.tests.streaming.test_l2_book import _raw

def test_float_encodings_share_an_integer_level_without_changing_native_quantity():
    from realtime.split_runtime.l2_price_grid import PriceGrid,encode_event
    grid=PriceGrid('0.01');f=L2Fitter(max_depth=10,checkpoint_writes_enabled=False)
    q=L2BookEvent(100,'quote',bids=(PriceLevel(29.810000000000002,100),),asks=(PriceLevel(30,100),))
    raw=_raw(1,1,FeedKind.L2_QUOTE,q);original=raw.raw_payload
    f.apply(replace(raw,l2_book_event=encode_event(q,grid)))
    order=L2BookEvent(200,'order',order_id='B',direction=1,order_type=1,price=29.81,quantity=20)
    p=f.apply(replace(_raw(2,1,FeedKind.L2_ORDER,order),l2_book_event=encode_event(order,grid)))
    assert p['bids'][0]['price']==2981 and p['bids'][0]['quantity']==120
    assert grid.price(2981)==29.81 and raw.raw_payload==original and q.bids[0].quantity==100

def test_distinct_legal_ticks_and_three_decimal_contract_stay_distinct():
    from realtime.split_runtime.l2_price_grid import PriceGrid
    g=PriceGrid('0.001')
    assert g.key(10.001)!=g.key(10.002)
    assert g.price(g.key(10.001))==10.001

@pytest.mark.parametrize('value',[True,-1,0,float('nan'),float('inf'),29.815,1e30])
def test_invalid_or_off_grid_price_cannot_be_silently_rounded(value):
    from realtime.split_runtime.l2_price_grid import PriceGrid,PriceGridError
    with pytest.raises(PriceGridError):PriceGrid('0.01').key(value)

def test_normalized_snapshot_duplicate_is_rejected_before_state_mutation():
    from realtime.split_runtime.l2_price_grid import PriceGrid,PriceGridError,encode_event
    q=L2BookEvent(100,'quote',bids=(PriceLevel(29.810000000000002,100),PriceLevel(29.81,20)))
    with pytest.raises(PriceGridError,match='duplicate'):encode_event(q,PriceGrid('0.01'))
    assert len(q.bids)==2 and q.bids[0].quantity==100

def test_zero_is_only_preserved_for_explicit_reference_events_and_cache_is_bounded():
    from realtime.split_runtime.l2_price_grid import PriceGrid,encode_event
    g=PriceGrid('0.01')
    cancel=L2BookEvent(100,'transaction',price=0,quantity=100,buy_order_id='B',trade_flag=3,trade_type=0)
    assert encode_event(cancel,g).price==0
    for key in range(1,5001):g.price(key)
    assert g.cached_prices<=4096
