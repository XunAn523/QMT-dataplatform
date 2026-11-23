"""Constant-size, session-local evidence for received zero-counter callbacks.

These callbacks contain no usable price. They can bridge sequence coverage
only from a proven zero-counter noon anchor to the first valid PM price.
No raw history or growing list is retained; session cleanup removes this key.
"""
from hashlib import sha256

from realtime.split_runtime.infra import encode

PREFIX = 'l1-pm-zero-bridge:'
SCHEMA = 'l1-pm-zero-bridge.v1'


def anchor_hash(anchor):
    return sha256(encode(anchor)).hexdigest()


def observe(state, proof, anchor, *, identity, unit_contract, pm_start):
    if (anchor is None or anchor.get('quality') != 'COMPLETE'
            or anchor.get('source_identity') != list(identity)
            or anchor.get('unit_contract') != unit_contract):
        return
    fact = anchor['fact']
    from decimal import Decimal
    if (fact['symbol'] != proof['symbol'] or fact['generation'] != proof['generation']
            or proof['source_session_id'] != identity[0]
            or fact['event_time_ns'] >= pm_start
            or Decimal(fact['cumulative_volume']) != 0 or Decimal(fact['cumulative_amount']) != 0):
        return
    key, digest = PREFIX + proof['symbol'], anchor_hash(anchor)
    saved = state.get(key)
    if (proof['sequence'] == fact['sequence'] + 1
            and (not isinstance(saved, dict) or saved.get('anchor_sha256') != digest)):
        saved = dict(schema=SCHEMA, source_identity=list(identity), anchor_sha256=digest,
                     first_sequence=proof['sequence'], last_sequence=fact['sequence'],
                     last_source_time_ns=pm_start, zero_count=0, chain_sha256=digest,
                     first_pm_sequence=None, first_pm_event_id=None)
    if (not isinstance(saved, dict) or saved.get('schema') != SCHEMA
            or saved.get('source_identity') != list(identity) or saved.get('anchor_sha256') != digest
            or saved.get('first_pm_sequence') is not None
            or proof['sequence'] != saved.get('last_sequence', -2) + 1
            or proof['event_time_ns'] < saved.get('last_source_time_ns', pm_start)):
        return
    saved.update(last_sequence=proof['sequence'], last_source_time_ns=proof['event_time_ns'],
                 zero_count=saved['zero_count'] + 1,
                 chain_sha256=sha256(bytes.fromhex(saved['chain_sha256'])
                                     + bytes.fromhex(proof['raw_sha256'])).hexdigest())
    state.put(key, saved)


def freeze_first(state, fact):
    key = PREFIX + fact.symbol
    saved = state.get(key)
    if (isinstance(saved, dict) and saved.get('schema') == SCHEMA
            and saved.get('first_pm_sequence') is None
            and fact.sequence == saved.get('last_sequence', -2) + 1
            and fact.event_time_ns >= saved.get('last_source_time_ns', fact.event_time_ns + 1)):
        state.put(key, dict(saved, first_pm_sequence=fact.sequence, first_pm_event_id=fact.event_id))


def covers(state, symbol, anchor, first, *, identity):
    saved = state.get(PREFIX + symbol)
    if not isinstance(saved, dict):
        return False
    count = saved.get('zero_count')
    return (saved.get('schema') == SCHEMA and saved.get('source_identity') == list(identity)
            and saved.get('anchor_sha256') == anchor_hash(anchor)
            and saved.get('first_sequence') == anchor['fact']['sequence'] + 1
            and saved.get('last_sequence') == first.sequence - 1
            and type(count) is int and count > 0
            and count == first.sequence - anchor['fact']['sequence'] - 1
            and saved.get('first_pm_sequence') == first.sequence
            and saved.get('first_pm_event_id') == first.event_id
            and first.event_time_ns >= saved.get('last_source_time_ns', first.event_time_ns + 1))
