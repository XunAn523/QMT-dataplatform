"""Stage validated L1 facts into the bounded in-memory two-minute buffer.

This is not a durable WAL. Known-loss flags are conservative process-local
evidence, not a complete anomaly log or proof that other data was received.
The caller must serialize calls and persist/report loss independently.
"""
from struct import Struct

from realtime.intraday_quote_bars.qmt_l1_projection import L1ProjectionError, project_l1_snapshot
from realtime.intraday_quote_bars.two_minute_buffer import L1Fact, TwoMinuteBuffer
from realtime.runtime.fact_codec import decode_live_fact, encode_live_fact
from realtime.streaming.contracts import FeedKind, RawGap, RawInput


class L1InputStageError(RuntimeError):
    pass


_PREFIX = Struct('>4sI')


def decode_buffered_l1(record: L1Fact, *, unit_contract='UNVERIFIED') -> RawInput:
    if not isinstance(record, L1Fact) or len(record.payload) < _PREFIX.size:
        raise L1InputStageError('invalid buffered L1 record')
    magic, header_length = _PREFIX.unpack(record.payload[:_PREFIX.size])
    split = _PREFIX.size + header_length
    if magic != b'L1W1' or header_length <= 0 or split > len(record.payload):
        raise L1InputStageError('invalid buffered L1 framing')
    raw = decode_live_fact(record.payload[_PREFIX.size:split], record.payload[split:])
    if (not isinstance(raw, RawInput) or raw.feed_kind is not FeedKind.L1_TICK
            or (raw.symbol, raw.source_generation, raw.feed_sequence)
            != (record.symbol, record.generation, record.sequence)):
        raise L1InputStageError('buffered L1 identity mismatch')
    if project_l1_snapshot(raw,unit_contract=unit_contract).fact.event_time_ns != record.source_time_ns:
        raise L1InputStageError('buffered L1 source time mismatch')
    return raw


class L1InputStage:
    def __init__(self, *, buffer: TwoMinuteBuffer, symbols: tuple[str, ...],
                 session_id: str, generation: int):
        if (not isinstance(buffer, TwoMinuteBuffer) or not isinstance(symbols, tuple)
                or not symbols or len(symbols) > 10_000 or len(set(symbols)) != len(symbols)
                or any(not isinstance(s, str) or not s for s in symbols)
                or not isinstance(session_id, str) or not session_id
                or type(generation) is not int or generation <= 0 or generation != buffer.generation):
            raise L1InputStageError('invalid L1 input configuration')
        self._buffer, self._symbols = buffer, frozenset(symbols)
        self._session_id, self._generation = session_id, generation
        self._sequences: dict[str, int] = {}
        self._loss = {symbol: set() for symbol in symbols}

    def advance(self, minute: int) -> None:
        self._buffer.advance(minute)

    def ingest(self, raw: RawInput | RawGap) -> bool:
        if (not isinstance(raw, (RawInput, RawGap)) or raw.source_id != 'qmt'
                or raw.feed_kind is not FeedKind.L1_TICK):
            raise L1InputStageError('not a QMT L1 source fact')
        if (raw.source_session_id, raw.source_generation) != (self._session_id, self._generation):
            raise L1InputStageError('source epoch mismatch')
        if isinstance(raw, RawGap):
            targets = self._symbols if raw.symbol is None else (raw.symbol,)
            if any(symbol not in self._symbols for symbol in targets):
                raise L1InputStageError('gap symbol not configured')
            for symbol in targets:
                self._loss[symbol].add('SOURCE_GAP')
            return False
        if raw.symbol not in self._symbols:
            raise L1InputStageError('symbol not configured')
        previous = self._sequences.get(raw.symbol)
        if previous is not None and raw.feed_sequence != previous + 1:
            self._loss[raw.symbol].add('FEED_SEQUENCE_GAP')
            if raw.feed_sequence <= previous:
                raise L1InputStageError('feed sequence did not advance')
        self._sequences[raw.symbol] = raw.feed_sequence
        try:
            projected = project_l1_snapshot(raw)
        except L1ProjectionError:
            self._loss[raw.symbol].add('INVALID_INPUT')
            raise
        header, payload = encode_live_fact(raw)
        record = L1Fact(symbol=raw.symbol, generation=raw.source_generation,
                        sequence=raw.feed_sequence, source_time_ns=projected.fact.event_time_ns,
                        payload=_PREFIX.pack(b'L1W1', len(header)) + header + payload)
        try:
            accepted = self._buffer.offer(record)
        except Exception:
            self._loss[raw.symbol].add('BUFFER_REJECTED')
            raise
        if not accepted:
            self._loss[raw.symbol].add('BUFFER_REJECTED')
        return accepted

    def known_loss(self, symbol: str) -> tuple[str, ...]:
        if symbol not in self._symbols:
            raise L1InputStageError('symbol not configured')
        reasons = set(self._loss[symbol])
        if any(gap.symbol == symbol for gap in self._buffer.gaps()):
            reasons.add('BUFFER_GAP')
        if self._buffer.unrecorded_gap_events:
            reasons.add('GAP_EVIDENCE_INCOMPLETE')
        return tuple(sorted(reasons))
