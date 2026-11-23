"""Bounded L1 source progress. Host clocks are deliberately absent."""
from datetime import date
import json

from realtime.split_runtime.protocol import day_of, timestamp
from realtime.streaming.contracts import FeedKind
from realtime.intraday_quote_bars.qmt_l1_projection import _no_duplicate_keys, _reject_constant

SCHEMA = 'l1-source-timeline.v1'
POLICY = 'l1-source-time-only.v1'
STATE_KEY = 'l1-source-timeline'


def raw_source_time_ns(raw):
    """Read a bounded, internally consistent QMT source timestamp, not receipt time."""
    try:
        if (raw.source_id != 'qmt' or raw.feed_kind is not FeedKind.L1_TICK
                or raw.payload_encoding != 'qmt-json-lossless'
                or not 0 < len(raw.raw_payload) <= 1_048_576):
            return None
        body = json.loads(raw.raw_payload, object_pairs_hook=_no_duplicate_keys,
                          parse_constant=_reject_constant)
        if not isinstance(body, dict) or body.get('feed_kind') != 'l1_tick':
            return None
        source, vendor = body.get('event_time_ns'), body.get('vendor_payload')
        vendor_time = vendor.get('time') if isinstance(vendor, dict) else None
        if type(source) is not int or source <= 0 or type(vendor_time) is not int or vendor_time < 0:
            return None
        if source != (vendor_time if vendor_time >= 10**17 else vendor_time * 1_000_000):
            return None
        day_of(source)
        return source
    except (AttributeError, ValueError, TypeError, OverflowError, OSError):
        return None


class L1SourceClock:
    def __init__(self, *, source_identity, symbols, day=None):
        identity = tuple(source_identity)
        if (len(identity) != 2 or not isinstance(identity[0], str) or not identity[0]
                or type(identity[1]) is not int or identity[1] <= 0):
            raise ValueError('explicit L1 source identity required')
        symbols = tuple(symbols)
        if (not 0 < len(symbols) <= 4096 or len(set(symbols)) != len(symbols)
                or any(not isinstance(s, str) or not s or len(s) > 32 for s in symbols)):
            raise ValueError('bounded explicit L1 symbol set required')
        if day is not None and date.fromisoformat(day).isoformat() != day:
            raise ValueError('invalid source day')
        self.source_identity, self.symbols, self.day = identity, symbols, day
        self.max_source_time_ns = None
        self._symbols = dict.fromkeys(symbols)
        self.processed_serial = 0

    @property
    def closed(self):
        return (self.max_source_time_ns is not None
                and self.max_source_time_ns >= timestamp(self.day, 15, 0, 3))

    @property
    def phase(self):
        value = self.max_source_time_ns
        if value is None: return 'WAITING_SOURCE_TIME'
        if self.closed: return 'CLOSED'
        for end, phase in ((timestamp(self.day,9,15),'PREOPEN'),
                           (timestamp(self.day,9,30),'AUCTION'),
                           (timestamp(self.day,11,30,3)+1,'AM'),
                           (timestamp(self.day,13),'LUNCH'),
                           (timestamp(self.day,15)+1,'PM')):
            if value < end: return phase
        return 'CLOSING'

    def symbol_time(self, symbol):
        return self._symbols[symbol]

    def observe(self, value, symbol, *, serial=None):
        if symbol not in self._symbols or type(value) is not int or value <= 0:
            return False
        try: incoming_day = day_of(value)
        except (ValueError, OverflowError, OSError): return False
        if self.day is not None and incoming_day < self.day: return False
        serial = self.processed_serial + 1 if serial is None else serial
        if type(serial) is not int or serial <= self.processed_serial:
            raise ValueError('source processing serial must advance')
        if incoming_day != self.day:
            self.day = incoming_day
            self.max_source_time_ns = None
            self._symbols = dict.fromkeys(self.symbols)
        self.max_source_time_ns = max(self.max_source_time_ns or value, value)
        self._symbols[symbol] = max(self._symbols[symbol] or value, value)
        self.processed_serial = serial
        return True

    def snapshot(self):
        return dict(schema=SCHEMA, policy_revision=POLICY,
            source_identity=list(self.source_identity), day=self.day,
            max_source_time_ns=self.max_source_time_ns,
            symbol_source_time_ns=dict(self._symbols), processed_serial=self.processed_serial,
            closed=self.closed, phase=self.phase)

    def restore(self, value):
        try:
            expected = set(self.snapshot())
            if (not isinstance(value, dict) or set(value) != expected
                    or value['schema'] != SCHEMA or value['policy_revision'] != POLICY
                    or tuple(value['source_identity']) != self.source_identity
                    or set(value['symbol_source_time_ns']) != set(self.symbols)
                    or type(value['processed_serial']) is not int or value['processed_serial'] < 0):
                raise ValueError('invalid L1 source timeline identity')
            candidate = L1SourceClock(source_identity=self.source_identity, symbols=self.symbols, day=value['day'])
            times = value['symbol_source_time_ns']
            for symbol, source in times.items():
                if source is not None:
                    if type(source) is not int or source <= 0 or day_of(source) != value['day']:
                        raise ValueError('invalid source timestamp')
                    candidate._symbols[symbol] = source
            values = [t for t in times.values() if t is not None]
            candidate.max_source_time_ns = max(values) if values else None
            candidate.processed_serial = value['processed_serial']
            if (type(value['closed']) is not bool or candidate.snapshot() != value
                    or bool(values) != bool(candidate.processed_serial)):
                raise ValueError('source timeline contradicts its progress')
            if (self.day is not None and candidate.day is not None and candidate.day < self.day
                    or candidate.processed_serial < self.processed_serial
                    or self.max_source_time_ns is not None and
                    (candidate.max_source_time_ns is None or candidate.max_source_time_ns < self.max_source_time_ns)):
                raise ValueError('source timeline cannot regress')
            if self.day == candidate.day and any(t is not None and
                    (candidate._symbols[s] is None or candidate._symbols[s] < t) for s,t in self._symbols.items()):
                raise ValueError('symbol source progress cannot regress')
            self.day, self.max_source_time_ns = candidate.day, candidate.max_source_time_ns
            self._symbols, self.processed_serial = candidate._symbols, candidate.processed_serial
        except (KeyError, TypeError, OverflowError, OSError) as error:
            raise ValueError('invalid L1 source timeline') from error
