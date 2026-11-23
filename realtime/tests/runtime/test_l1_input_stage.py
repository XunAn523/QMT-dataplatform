from dataclasses import replace

import pytest

from realtime.intraday_quote_bars.l1_input_stage import L1InputStage, L1InputStageError, decode_buffered_l1
from realtime.intraday_quote_bars.qmt_l1_projection import L1ProjectionError
from realtime.intraday_quote_bars.two_minute_buffer import MINUTE_NS, TwoMinuteBuffer
from realtime.streaming.contracts import FeedKind, RawGap
from realtime.tests.runtime.test_l1_snapshot_projection import source_fact


def stage_for(raw):
    buffer = TwoMinuteBuffer(max_items=8, max_bytes=100_000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol, '000333.SZ'),
                         session_id=raw.source_session_id, generation=raw.source_generation)
    stage.advance(1793168393551000000 // MINUTE_NS)
    return stage, buffer


def test_raw_fact_round_trips_with_receipt_and_lineage_intact():
    raw = source_fact(received_at_utc_ns=1793168393551986000)
    stage, buffer = stage_for(raw)
    assert stage.ingest(raw) is True
    records = buffer.facts(raw.symbol, 1793168393551000000 // MINUTE_NS)
    assert len(records) == 1 and decode_buffered_l1(records[0]) == raw
    assert stage.known_loss(raw.symbol) == ()
    with pytest.raises(L1InputStageError, match='time'):
        decode_buffered_l1(replace(records[0], source_time_ns=records[0].source_time_ns + 1))


def test_l1_gap_is_not_hidden_and_wrong_epoch_is_rejected():
    raw = source_fact()
    stage, _ = stage_for(raw)
    gap = RawGap(source_id='qmt', source_session_id=raw.source_session_id,
                 source_generation=raw.source_generation, feed_kind=FeedKind.L1_TICK,
                 symbol=None, source_sequence_start=1, source_sequence_end=1,
                 sequence_start=1, sequence_end=1, reason='source_disconnect', detected_at_utc_ns=1)
    stage.ingest(gap)
    assert 'SOURCE_GAP' in stage.known_loss(raw.symbol)
    assert 'SOURCE_GAP' in stage.known_loss('000333.SZ')
    with pytest.raises(L1InputStageError, match='epoch'):
        stage.ingest(replace(raw, source_session_id='other'))


def test_invalid_input_and_skipped_feed_sequence_remain_visible():
    raw = source_fact()
    stage, _ = stage_for(raw)
    assert stage.ingest(raw)
    with pytest.raises(L1ProjectionError):
        stage.ingest(replace(raw, feed_sequence=raw.feed_sequence + 2,
                             source_sequence=raw.source_sequence + 2, raw_payload=b'{}'))
    assert set(stage.known_loss(raw.symbol)) == {'FEED_SEQUENCE_GAP', 'INVALID_INPUT'}


def test_capacity_eviction_is_visible_for_affected_symbol():
    raw = source_fact()
    buffer = TwoMinuteBuffer(max_items=1, max_bytes=100_000, generation=raw.source_generation)
    stage = L1InputStage(buffer=buffer, symbols=(raw.symbol,), session_id=raw.source_session_id,
                         generation=raw.source_generation)
    stage.advance(1793168393551000000 // MINUTE_NS)
    assert stage.ingest(raw)
    assert stage.ingest(replace(raw, feed_sequence=raw.feed_sequence + 1,
                                source_sequence=raw.source_sequence + 1))
    assert 'BUFFER_GAP' in stage.known_loss(raw.symbol)
