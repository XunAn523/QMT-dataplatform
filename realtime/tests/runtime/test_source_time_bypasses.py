"""ST07: reference trigger, maintenance and L2 adapters cannot reintroduce wall rules."""
from realtime.intraday_quote_bars.minute_trigger import MinuteTrigger
from realtime.split_runtime.protocol import timestamp
from realtime.split_runtime.gateway import GatewayPool
from realtime.tests.runtime.test_l1_source_gateway import state,SYMBOL,DAY


def test_reference_trigger_ignores_clock_ticks_and_receipt_skew():
    end=timestamp(DAY,13,5);trigger=MinuteTrigger(end_ns=end)
    assert trigger.on_clock(now_ns=timestamp('2026-11-20',16)) is None
    assert trigger.on_fact(source_ns=end,received_ns=timestamp('2026-11-18',8))=='NEXT_MINUTE_TICK'
    last=MinuteTrigger(end_ns=timestamp(DAY,15))
    assert last.on_fact(source_ns=timestamp(DAY,15),received_ns=timestamp('2026-11-20',16)) is None
    assert last.on_source_progress(source_ns=timestamp(DAY,15,0,3))=='CLOSE_TIMEOUT'


def test_explicit_daily_cleanup_cannot_be_undone_by_old_l1_ipc():
    pool=GatewayPool();pool.status('l1',True,source_timeline=state(timestamp(DAY,13)))
    pool.clean(reason='DAILY_CLEANUP')
    pool.status('l1',True,source_timeline=state(timestamp(DAY,13,1)))
    assert pool.l1_session_state()['reason']=='SESSION_CLEANED'
    assert not pool.publish('bars',dict(symbol=SYMBOL,period='1m',label_ns=timestamp(DAY,13),close=37))
    assert pool.publish('l1_tick',dict(symbol=SYMBOL,source_time_ns=timestamp(DAY,13),lastPrice=37))
    next_day='2026-11-20'
    pool.status('l1',True,source_timeline=state(timestamp(next_day,9,30)))
    assert pool.l1_session_state()['available']


def test_explicit_daily_cleanup_cannot_be_undone_by_old_book_ipc():
    from realtime.tests.runtime.test_book_update_wakeup import book
    pool=GatewayPool();old=dict(book(1),source_time_ns=timestamp(DAY,14),trigger_source_time_ns=timestamp(DAY,14))
    pool.publish('l2_book',old);pool.status('l2',True)
    pool.clean(reason='DAILY_CLEANUP')
    assert not pool.publish('l2_book',dict(old,book_sequence=2))
    assert pool.book_session_reason()=='SESSION_CLEANED'
    new=dict(old,source_time_ns=timestamp('2026-11-20',9,30),trigger_source_time_ns=timestamp('2026-11-20',9,30))
    assert pool.publish('l2_book',new)
    assert pool.book_session_reason() is None


def test_empty_pool_cleanup_cannot_be_undone_by_first_l1_status():
    pool=GatewayPool();pool.clean(reason='DAILY_CLEANUP')
    pool.status('l1',True,source_timeline=state(timestamp(DAY,13)))
    assert pool.l1_session_state()['reason']=='SESSION_CLEANED'
    assert not pool.publish('bars',dict(symbol=SYMBOL,period='1m',label_ns=timestamp(DAY,13),close=37))
    assert pool.publish('l1_tick',dict(symbol=SYMBOL,source_time_ns=timestamp(DAY,13),lastPrice=37))
    # Only an explicit new cache-generation reset releases an unknown-day cleanup.
    pool.clean(reason='CACHE_RESET')
    pool.status('l1',True,source_timeline=state(timestamp('2026-11-20',9,30)))
    assert pool.l1_session_state()['available']


def test_empty_pool_cleanup_cannot_be_undone_by_first_l2_status_or_book():
    from realtime.split_runtime.l2_source_clock import L2SourceClock
    from realtime.tests.runtime.test_book_update_wakeup import book
    pool=GatewayPool();pool.clean(reason='DAILY_CLEANUP')
    c=L2SourceClock(DAY);c.observe(timestamp(DAY,15,0,3))
    pool.status('l2',True,source_timeline=c.snapshot())
    assert pool.book_session_reason()=='SESSION_CLEANED'
    old=dict(book(1),source_time_ns=timestamp(DAY,14),trigger_source_time_ns=timestamp(DAY,14))
    assert not pool.publish('l2_book',old)
    pool.clean(reason='CACHE_RESET')
    assert pool.publish('l2_book',old)


def test_l2_business_adapter_cannot_receive_processing_clock():
    from realtime.tests.runtime.test_l2_noon_grace import setup,fact
    from realtime.streaming.contracts import FeedKind,L2BookEvent
    lane,logs,_=setup()
    class SourceOnlyGate:
        def accept(self,*,source_time_ns):return True
    lane.admission=SourceOnlyGate()
    before=lane.stats['fitted'];source=timestamp(lane.day,13)
    raw=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=source,
        kind='order',order_id='source-only-adapter',direction=1,order_type=1,price=10,quantity=10),source)
    lane.ingest(raw,timestamp('2026-11-20',16))
    assert lane.stats['fitted']==before+1
