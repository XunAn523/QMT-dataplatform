"""Versioned internal/public latest-value messages and raw callback assembly."""
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

from realtime.split_runtime.infra import encode
from realtime.intraday_quote_bars.qmt_l1_units import bar_unit_metadata
from realtime.intraday_quote_bars.rollup import CARRY_FORWARD_SCOPE, CARRY_FORWARD_POLICY
from realtime.streaming.contracts import RawInput

NS = 1_000_000_000
MINUTE = 60 * NS
ZONE = ZoneInfo('Asia/Shanghai')


def timestamp(day, hour, minute=0, second=0):
    return int(datetime.fromisoformat(f'{day}T{hour:02d}:{minute:02d}:{second:02d}').replace(tzinfo=ZONE).timestamp()) * NS


def day_of(ns):
    return datetime.fromtimestamp(ns // NS, ZONE).date().isoformat()


def labels(day):
    return (timestamp(day, 9, 30),) + tuple(
        start + index * MINUTE for start, count in
        ((timestamp(day, 9, 30), 120), (timestamp(day, 13), 120)) for index in range(1, count + 1))


def due_periods(label):
    local = datetime.fromtimestamp(label // NS, ZONE)
    minute = local.hour * 60 + local.minute
    start = 570 if 570 < minute <= 690 else 780 if 780 < minute <= 900 else None
    return tuple(p for p in (5, 15, 30, 60) if start is not None and (minute - start) % p == 0)


def bar_document(bar, period):
    label = getattr(bar, 'label_ns', None) or bar.end_ns
    symbol = bar.symbol
    def numeric(value):
        return None if value is None else int(value) if value == value.to_integral_value() else float(value)
    return dict(market=symbol[-2:], code=symbol[:6], symbol=symbol,
        date=int(datetime.fromtimestamp(label // NS, ZONE).strftime('%Y%m%d%H%M')),
        label_ns=label, bar_label_ns=label, bar_end_ns=label, period=period,
        source_id='qmt', status='FINAL', open=numeric(bar.open), high=numeric(bar.high),
        low=numeric(bar.low), close=numeric(bar.close), amount=numeric(bar.amount), volume=numeric(bar.volume),
        source=bar.source, source_generation=bar.generation,
        quality=getattr(bar, 'quality', 'COMPLETE'), quality_scope=bar.quality_scope,
        contains_carry_forward=bar.quality_scope==CARRY_FORWARD_SCOPE,
        fill_policy=CARRY_FORWARD_POLICY if bar.quality_scope==CARRY_FORWARD_SCOPE else None,
        revision=getattr(bar, 'revision', 1), final=True,
        **bar_unit_metadata(bar.unit_contract),
        child_labels=list(getattr(bar, 'child_labels', ())),
        child_revisions=list(getattr(bar, 'child_revisions', ())),
        exact_decimal={name: None if getattr(bar, name) is None else format(getattr(bar, name), 'f')
                       for name in ('open', 'high', 'low', 'close', 'amount', 'volume')})


def envelope(stream, payload, now_ns):
    return dict(event_type={'bars': 'bar.final', 'l2_book': 'l2.book'}.get(stream, 'raw.latest'),
                source_id='qmt', stream='l2-book' if stream == 'l2_book' else stream, published_at_utc_ns=now_ns,
                event_id=sha256(encode(payload)).hexdigest(), payload=payload,
                contract_revision='split-realtime.v1')


class RawLatest:
    """Assemble complete callbacks, select last record, compare real source time."""
    def __init__(self, symbols, *, max_bytes=8 * 1024 * 1024, max_records=65536):
        self.symbols, self.max_bytes, self.max_records = frozenset(symbols), max_bytes, max_records
        self.pending, self.bytes = {}, 0
        self._latest_body, self._latest_order, self.latest_bytes = {}, {}, 0
        self.epoch = None

    @property
    def latest(self):
        # Inspection owns its decoded copies. Callers cannot mutate the byte
        # ledger through either accept()'s result or a nested dictionary here.
        return {key: json.loads(body) for key, body in self._latest_body.items()}

    def accept(self, raw: RawInput, *, _document=None):
        try:
            return self._accept(raw,_document=_document)
        except Exception:
            previous = self.pending.pop((raw.symbol, raw.feed_kind.value), None)
            if previous is not None:
                self.bytes -= previous[4]
            raise

    def _accept(self, raw: RawInput, *, _document=None):
        if raw.symbol not in self.symbols:
            raise ValueError('unconfigured raw symbol')
        epoch = (raw.source_session_id, raw.source_generation)
        if self.epoch != epoch:
            self.pending.clear()
            self.bytes = 0
            self.epoch = epoch
        document = json.loads(raw.raw_payload) if _document is None else _document
        vendor = document['vendor_payload']
        records = vendor if isinstance(vendor, list) else [vendor]
        if not records or any(not isinstance(row, dict) for row in records):
            raise ValueError('invalid callback records')
        metadata = raw.metadata
        count = metadata.get('native_batch_record_count', len(records))
        index = metadata.get('native_batch_record_index', 0)
        callback = metadata.get('native_callback_seq', raw.source_sequence)
        if (type(count) is not int or type(index) is not int or not 0 < count <= self.max_records
                or not 0 <= index < count):
            raise ValueError('callback bounds')
        key = (raw.symbol, raw.feed_kind.value)
        if index == 0:
            if key in self.pending:
                raise ValueError('incomplete callback replaced')
            self.pending[key] = (callback, count, 0, None, 0)
        previous, expected, observed, last, size = self.pending[key]
        if previous != callback or expected != count or observed != index or observed + len(records) > count:
            raise ValueError('callback fragment gap')
        added = len(raw.raw_payload)
        if self.bytes + added > self.max_bytes:
            raise ValueError('callback byte budget')
        self.bytes += added
        observed += len(records)
        self.pending[key] = (callback, count, observed, records[-1], size + added)
        if observed != count:
            return None
        self.bytes -= self.pending.pop(key)[4]
        last = records[-1]
        value = last.get('time')
        if type(value) is not int or value <= 0:
            raise ValueError('raw source time missing')
        source_ns = value if value >= 10**17 else value * 1_000_000
        candidate = dict(symbol=raw.symbol, feed_kind=raw.feed_kind.value, source_session_id=raw.source_session_id,
            source_generation=raw.source_generation, source_time_ns=source_ns,
            sdk_received_time_ns=raw.received_at_utc_ns or None, callback_sequence=callback,
            original_batch_size=count, records=[last], contract_scope='LATEST_SINGLE_RECORD')
        candidate.update(period={'l1_tick': 'tick', 'l2_quote': 'l2quote', 'l2_order': 'l2order',
                                  'l2_transaction': 'l2transaction'}[raw.feed_kind.value],
                         producer_epoch=raw.source_session_id, native_callback_seq=callback,
                         symbol_period_seq=raw.feed_sequence,
                         qmt_callback_received_ts_ns=str(raw.received_at_utc_ns) if raw.received_at_utc_ns else None)
        if raw.feed_kind.value == 'l1_tick':
            from realtime.legacy_compat.l1_quote_projection import project_l1_quote
            candidate.update(project_l1_quote(symbol=raw.symbol, record=last, producer_epoch=raw.source_session_id,
                event_seq=raw.feed_sequence, sdk_callback_received_ns=raw.received_at_utc_ns or None))
        previous = self._latest_body.get(key)
        order = (candidate['source_time_ns'], candidate['source_generation'], candidate['callback_sequence'])
        if previous is not None:
            if order < self._latest_order[key]:
                return None
            if order == self._latest_order[key]:
                if candidate != json.loads(previous):
                    raise ValueError('conflicting raw identity')
                return None
        body = encode(candidate)
        used = self.latest_bytes - (len(previous) if previous is not None else 0) + len(body)
        if used > self.max_bytes:
            raise ValueError('latest raw byte budget')
        self._latest_body[key] = body
        self._latest_order[key] = order
        self.latest_bytes = used
        return candidate

    def clear(self):
        self.pending.clear()
        self._latest_body.clear()
        self._latest_order.clear()
        self.latest_bytes = 0
        self.bytes = 0
