from dataclasses import replace
from realtime.tests.runtime.test_l2_noon_grace import setup,END,fact
from realtime.streaming.contracts import FeedKind,L2BookEvent


def test_first_partial_reason_has_event_identity_and_repeats_do_not_flood():
    lane,logs,emitted=setup(quality_diagnostics=True,verified_contract=False)
    rows=[r for r in logs if r[0]=='BOOK_QUALITY_TRANSITION']
    assert rows
    for code,symbol,details in rows:
        assert details['source_session_id'] and details['source_generation']>0
        assert len(details['raw_payload_sha256'])==64
        assert details['book_sequence']>0 and details['reasons_added']
    initial_count=sum(len(v) for v in lane._quality_seen.values())
    assert lane.quality_reason_totals['UNIT_UNVERIFIED']>=1
    assert initial_count<=len(lane.symbols)*16


def test_new_quality_reason_keeps_previous_book_locator_without_changing_public_contract():
    lane,logs,emitted=setup(quality_diagnostics=True)
    cancel=fact(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=END-100_000_000,kind='order',
        order_id='missing',direction=3,order_type=1,price=10,quantity=1000),END-90_000_000)
    lane.ingest(cancel,END-80_000_000)
    book=lane.books['600000.SH']
    assert 'raw_payload_sha256' not in book and 'source_sequence' not in book
    rows=[r[2] for r in logs if r[0]=='BOOK_QUALITY_TRANSITION']
    assert any(r['previous_book_sequence'] is not None for r in rows)
    assert all(len(r['reasons_added'])<=16 for r in rows)
