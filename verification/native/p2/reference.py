"""Frozen Python oracle and lossless, state-complete P2 observation adapter.

Only this process imports legacy business code. The candidate is a separate C++
executable receiving typed facts; no candidate decision is supplied by this file.
"""
import base64
from collections import deque
from dataclasses import asdict, fields, is_dataclass
import enum
import hashlib
import json
from pathlib import Path
import struct
import sys
import subprocess

ROOT = Path(__file__).resolve().parents[3]
BASELINE = '9c3c6548c51f20b4a4bb97e730b0687c313955b2'
REFERENCE = ROOT / 'build/reference' / BASELINE
if not REFERENCE.is_dir():
    raise RuntimeError('Prepare the pinned reference tree before P2 acceptance')
# Verify against Git objects before Python can import an altered or current
# implementation as the oracle. Do not rewrite historical P0 evidence here.
_entries=subprocess.check_output(['git','ls-tree','-rz',BASELINE],cwd=ROOT).split(b'\0')
for _entry in _entries:
    if not _entry: continue
    _meta,_name=_entry.split(b'\t',1);_name=_name.decode('utf-8')
    if _name.endswith(('.py','.toml','.json','.txt')):
        _body=(REFERENCE/_name).read_bytes()
        _blob=hashlib.sha1(b'blob '+str(len(_body)).encode()+b'\0'+_body).hexdigest()
        if _blob!=_meta.split()[2].decode():raise RuntimeError('Frozen reference changed: '+_name)
sys.path.insert(0, str(REFERENCE))

from realtime.streaming.contracts import RawInput, RawGap, L2BookEvent, L2Update, PriceLevel, FeedKind
from realtime.streaming.raw_journal import raw_fact_event_id
from realtime.split_runtime.safe_l2_fitter import SafeL2Fitter
from realtime.split_runtime.l2_book_policy import L2BookPolicy
from realtime.streaming.public_book_projection import project_book
from realtime.split_runtime.l2 import L2Lane
from realtime.split_runtime.protocol import timestamp
from realtime.streaming.l2_session_admission import L2SessionAdmission
from realtime.providers.qmt import normalize_qmt_raw


def canonical(value):
    if isinstance(value, enum.Enum):
        return value.value
    if type(value) is float:
        return {'$float64': struct.pack('>d', value).hex()}
    if type(value) is int and not -(2**63) <= value < 2**63:
        return {'$integer': str(value)}
    if value is None or type(value) in (str, bool, int):
        return value
    if is_dataclass(value):
        return {f.name: canonical(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, (list, tuple, deque)):
        return [canonical(x) for x in value]
    if isinstance(value, (set, frozenset)):
        return [canonical(x) for x in sorted(value)]
    if isinstance(value, dict):
        return {k.value if isinstance(k, enum.Enum) else k: canonical(v) for k, v in value.items()}
    raise TypeError(type(value))


def decode(value):
    if isinstance(value, dict):
        if set(value) == {'$float64'}:
            return struct.unpack('>d', bytes.fromhex(value['$float64']))[0]
        if set(value) == {'$integer'}:
            return int(value['$integer'])
        return {k: decode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [decode(v) for v in value]
    return value


def policy_wire(policy):
    return dict(schema=policy.schema, symbols=list(policy.symbols), quantity_units=dict(policy.quantity_units),
                units_verified=policy.units_verified, semantics_verified=policy.semantics_verified,
                snapshot_verified=policy.snapshot_verified, snapshot_profile=policy.snapshot_profile,
                quantity_scales=dict(policy.quantity_scales), price_ticks=dict(policy.price_ticks),
                evidence_origin=policy.evidence_origin, sha256=policy.sha256,
                execution_mode=policy.execution_mode, execution_contract_sha256=policy.execution_contract_sha256)


def policy_from_wire(p):
    return L2BookPolicy(tuple(p['symbols']), tuple(sorted(p['quantity_units'].items())), p['units_verified'],
                        p['semantics_verified'], p['snapshot_profile'], tuple(sorted(p['price_ticks'].items())),
                        'P2 frozen synthetic observation', p['evidence_origin'], p['sha256'], schema=p['schema'],
                        quantity_scales=tuple(sorted(p['quantity_scales'].items())),
                        book_quantity_unit='SHARE' if p['schema'].endswith('v2') else None,
                        snapshot_verified=p['snapshot_verified'], execution_mode=p['execution_mode'],
                        execution_contract_sha256=p['execution_contract_sha256'])


def raw_wire(raw):
    normalized, gap = normalize_qmt_raw(raw)
    core = normalized
    event = core.l2_book_event
    if event is None and core.l2_update is not None and core.l2_update.operation == 'snapshot':
        event = L2BookEvent(core.l2_update.event_time_ns, 'quote', bids=core.l2_update.bids, asks=core.l2_update.asks)
    names = ['source_id', 'source_session_id', 'source_generation', 'source_sequence', 'feed_sequence', 'symbol',
             'exchange', 'received_at_utc_ns', 'payload_encoding', 'source_sdk_release', 'source_field_schema_revision']
    result = {name: getattr(core, name) for name in names}
    result.update(feed_kind=core.feed_kind.value, event=canonical(event), event_id=raw_fact_event_id(core),
                  payload_hash=hashlib.sha256(core.raw_payload).hexdigest(),
                  legacy_update_time=core.l2_update.event_time_ns if core.l2_update is not None and event is None else None)
    # Preserve original callback material for the independent legacy adapter.
    result['oracle_raw'] = {name: getattr(raw, name) for name in names}
    result['oracle_raw'].update(feed_kind=raw.feed_kind.value, raw_payload=base64.b64encode(raw.raw_payload).decode(),
                                metadata=canonical(dict(raw.metadata)), l2_book_event=canonical(raw.l2_book_event),
                                l2_update=canonical(raw.l2_update))
    return result, 'failed' if gap else 'ok'


def raw_from_wire(value):
    v = decode(value['oracle_raw'])
    v['feed_kind'] = FeedKind(v['feed_kind'])
    v['raw_payload'] = base64.b64decode(v['raw_payload'])
    for key, cls in [('l2_book_event', L2BookEvent), ('l2_update', L2Update)]:
        if v[key] is not None:
            d = v[key]
            d['bids'] = tuple(PriceLevel(**r) for r in d['bids'])
            d['asks'] = tuple(PriceLevel(**r) for r in d['asks'])
            v[key] = cls(**d)
    return RawInput(**v)


def engine_state(engine):
    rows = []
    for key in sorted(engine._states):
        state = engine._states[key]
        value = {}
        for name, item in vars(state).items():
            if name in ('bids', 'asks'):
                value[name] = [[canonical(p), canonical(q)] for p, q in sorted(item.items())]
            else:
                value[name] = canonical(item)
        rows.append(value)
    floors=[[symbol,*value] for symbol,value in sorted(engine._publication_sequence_floors.items())]
    return dict(states=rows, evicted_generation_total=engine._evicted_generation_total,publication_sequence_floors=canonical(floors))


class Oracle:
    def __init__(self):
        self.config = None
        self.engine = None
        self.lane = None

    def state(self):
        result = engine_state(self.engine) if self.engine else {}
        if self.lane:
            lane = self.lane
            seen = [[symbol, feed.value, seq, digest] for (symbol, feed), (seq, digest) in lane.seen.items()]
            seen.sort(key=lambda x: json.dumps(x, ensure_ascii=True, separators=(',', ':')))
            result.update(books=canonical(lane.books), seen=seen, epoch=canonical(lane.epoch), cleaned=lane.cleaned,
                          source_progress=lane.source_clock.max_source_time_ns, closed=lane.unavailable())
        return result

    def step(self, request):
        value = public = error = None
        op = request['op']
        try:
            if op in ('configure', 'restart'):
                if op == 'configure':
                    self.config = request
                c = self.config
                self.policy = policy_from_wire(c['policy'])
                limits = dict(c['limits'])
                self.messages = []; self.incidents = []
                if c['mode'] == 'lane':
                    from datetime import date
                    from types import SimpleNamespace
                    from tests.test_l2_session_admission import calendar
                    admission = (SimpleNamespace(accept=lambda **_: True) if c.get('accept_all') else
                                 L2SessionAdmission(day=date.fromisoformat(c['day']), calendar=calendar()))
                    self.lane = L2Lane(day=c['day'], symbols=self.policy.symbols, quality_policy=self.policy,
                                       admission=admission, publish_raw_latest=False, public_quality_scope=c['quality_scope'],
                                       emit=lambda stream, payload: self.messages.append(payload) or True,
                                       incident=lambda *args: self.incidents.append(args),
                                       max_orders=limits.get('max_orders', 100000), max_recent_events=limits.get('max_recent_events', 1024))
                    self.lane.book_epoch = c['book_epoch']
                    self.engine = self.lane.fitter
                else:
                    self.lane = None
                    self.engine = SafeL2Fitter(policy=self.policy, checkpoint_writes_enabled=False, **limits)
                value = True
            elif op == 'apply':
                raw, gap = normalize_qmt_raw(raw_from_wire(request['input']))
                assert gap is None
                value = self.engine.apply(raw)
                if value is not None:
                    public = project_book(value, units_verified=self.policy.quantity_compatible,
                                          book_source_time_ns=value['book_source_time_ns'],
                                          book_sdk_received_time_ns=value['book_sdk_received_time_ns'],
                                          quality_scope=self.config['quality_scope'])
            elif op in ('ingest', 'gap') and self.lane:
                self.messages.clear(); self.incidents.clear()
                before = {k: v for k, v in self.lane.stats.items() if k.startswith('admission_')}
                if op == 'ingest':
                    self.lane.ingest(raw_from_wire(request['input']), request['now'])
                    outcome = self.lane._outcome
                else:
                    self.lane.gap(request.get('symbol'), request['reason'], request['now'])
                    outcome = 'gap'
                changed = [k[len('admission_'):-len('_total')].upper() for k in before if self.lane.stats[k] != before[k]]
                value = dict(outcome=outcome, admission=changed[0] if changed else None, outputs=list(self.messages),
                             incidents=[dict(reason=reason, symbol=symbol, processing_time_ns=request['now'])
                                        for reason, symbol, _ in self.incidents])
            elif op == 'gap':
                raw = raw_from_wire(request['input'])
                gap = RawGap(source_id=raw.source_id, source_session_id=raw.source_session_id,
                             source_generation=raw.source_generation, feed_kind=raw.feed_kind,
                             symbol=None if request.get('all_symbols') else raw.symbol,
                             source_sequence_start=request['end'], source_sequence_end=request['end'],
                             sequence_start=1, sequence_end=1, reason=request['reason'], detected_at_utc_ns=raw.received_at_utc_ns)
                value = list(self.engine.apply_gap(gap))
                value.sort(key=lambda x: (x['source_id'], x['symbol'], x['source_generation']))
            elif op == 'invalidate':
                self.engine.invalidate(symbols=tuple(request['symbols']), reason=request['reason'])
            elif op == 'excluded':
                self.engine.observe_excluded(raw_from_wire(request['input']))
            elif op == 'seed':
                value = self.engine.seed_public_sequence(dict(symbol=request['symbol'], source_session_id=request['session'],
                                                            source_generation=request['generation'], book_sequence=request['sequence']))
            elif op == 'clear':
                if self.lane:
                    self.lane.clear(); self.engine = self.lane.fitter
                else:
                    self.engine = SafeL2Fitter(policy=self.policy, checkpoint_writes_enabled=False, **self.config['limits'])
            elif op == 'recover':
                from realtime.split_runtime.l2 import prepare_recovered_book
                value = prepare_recovered_book(request.get('stored_book', {}))
            elif op == 'current':
                value = [self.engine._snapshot(self.engine._states[k]) for k in sorted(self.engine._states)]
            else:
                raise ValueError('unknown replay operation')
        except Exception as exc:
            error = str(exc)
        return dict(result=canonical(value), public=canonical(public), error=error, state=self.state())
