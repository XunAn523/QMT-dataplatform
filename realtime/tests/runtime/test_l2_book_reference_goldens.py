"""Independent small arithmetic goldens, never a claim of market truth."""
from dataclasses import replace
import pytest
from realtime.split_runtime.book_reference import assess_reference_window,reason_class
from realtime.streaming.contracts import FeedKind,L2BookEvent,PriceLevel
from realtime.streaming.l2_fit import L2Fitter
from realtime.streaming.public_book_projection import project_book
from realtime.tests.streaming.test_l2_book import _raw
from realtime.split_runtime.protocol import timestamp


@pytest.mark.parametrize('symbol,exchange',[('600900.SH','SSE'),('000858.SZ','SZSE')])
def test_quote_order_trade_cancel_arithmetic_native_units_and_snapshot_cut(symbol,exchange):
    base=timestamp('2026-11-05',10)
    fitter=L2Fitter(max_depth=10,checkpoint_writes_enabled=False)
    def apply(seq,feedseq,feed,event):
        raw=replace(_raw(seq,feedseq,feed,event),symbol=symbol,exchange=exchange,
                    received_at_utc_ns=base+seq)
        return fitter.apply(raw)
    def quote(n):
        return L2BookEvent(event_time_ns=base+n,kind='quote',
            bids=tuple(PriceLevel(10-i*.01,100) for i in range(10)),
            asks=tuple(PriceLevel(11+i*.01,100) for i in range(10)))
    first=apply(1,1,FeedKind.L2_QUOTE,quote(1))
    assert len(first['bids'])==len(first['asks'])==10
    apply(2,1,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=base+2,kind='order',
        order_id='B',direction=1,order_type=1,price=10,quantity=30))
    apply(3,2,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=base+3,kind='order',
        order_id='S',direction=2,order_type=1,price=11,quantity=40))
    trade=apply(4,1,FeedKind.L2_TRANSACTION,L2BookEvent(event_time_ns=base+4,kind='transaction',
        buy_order_id='B',sell_order_id='S',price=11,quantity=10,trade_flag=1,trade_type=0))
    assert trade['bids'][0]['quantity']==120 and trade['asks'][0]['quantity']==130
    cancel=(apply(5,3,FeedKind.L2_ORDER,L2BookEvent(event_time_ns=base+5,kind='order',
        order_id='B',direction=3,order_type=1,price=10,quantity=5)) if exchange=='SSE' else
        apply(5,2,FeedKind.L2_TRANSACTION,L2BookEvent(event_time_ns=base+5,kind='transaction',
            buy_order_id='B',price=0,quantity=5,trade_flag=3,trade_type=0)))
    assert cancel['bids'][0]['quantity']==115 and cancel['asks'][0]['quantity']==130
    final=apply(6,2,FeedKind.L2_QUOTE,quote(6))
    assert final['bids']==first['bids'] and final['asks']==first['asks']
    assert 'order_reference_reconciliation_unverified' in final['quality_reasons']
    public=project_book(final,units_verified=False,book_source_time_ns=base+6,book_sdk_received_time_ns=base+6)
    assert public['bids'][0]['quantity']==100 and 'UNIT_UNVERIFIED' in public['quality_reasons']
    assert public['book_sequence']==6


def test_missing_true_initial_state_cannot_be_signed_by_matching_final_numbers():
    book=dict(symbol='600900.SH',source_session_id='s',source_generation=1,book_sequence=1,
              bids=[dict(level=1,price=10,quantity=100)],asks=[dict(level=1,price=11,quantity=100)])
    assert assess_reference_window([book],[book],{})['status']=='UNVERIFIED'
    proof=dict(complete_input_sequence=True,initial_quote_verified=True,cut_verified=True,
               native_units_verified=True,input_manifest_sha256='a'*64,reference_origin='SYNTHETIC_GOLDEN')
    result=assess_reference_window([book],[book],proof)
    assert result['status']=='PASS' and result['market_correctness']=='UNVERIFIED'
    wrong=dict(book,bids=[dict(level=1,price=10,quantity=10000)])
    assert assess_reference_window([wrong],[book],proof)['status']=='FAIL'


def test_quality_classification_describes_missing_evidence_without_invented_root():
    assert reason_class('UNIT_UNVERIFIED')=='CONTRACT_UNVERIFIED'
    assert reason_class('snapshot_cut_unproven')=='SNAPSHOT_ALIGNMENT_UNVERIFIED'
    assert reason_class('book_level_underflow')=='NUMERICAL_SYMPTOM_UNATTRIBUTED'
    assert reason_class('new_vendor_condition')=='UNCLASSIFIED'
