"""Versioned proof for one drained L1 restart entirely inside the lunch break.

It never authorizes a source epoch change, an actual gap, or a market-time
restart. The first PM sequence/counters still pass the ordinary Bar checks.
"""
from hashlib import sha256
import os

from realtime.split_runtime.hotpath import BOOT_ID
from realtime.split_runtime.infra import encode
from realtime.split_runtime.protocol import NS, timestamp
from realtime.split_runtime.l1_source_clock import L1SourceClock
from realtime.intraday_quote_bars.qmt_l1_units import QMT_L1_UNIT_CONTRACTS

SCHEMA = 'l1-lunch-resume.v2'
PREFIX = 'l1-lunch-resume:'


def digest(value):
    return sha256(encode(value)).hexdigest()


def checkpoint(*, day, symbol, source_identity, unit_contract, proof, last_gap,
               next_cursor, expected_cursor, last_sequence, stopped_at_ns, drained, source_timeline=None):
    if drained is not True or not isinstance(source_timeline,dict):
        return None
    try:
        clock=L1SourceClock(source_identity=source_identity,symbols=tuple(source_timeline['symbol_source_time_ns']))
        clock.restore(source_timeline)
        source=clock.max_source_time_ns
        if clock.day!=day or source is None or not timestamp(day,11,30,3)<=source<timestamp(day,13):
            return None
        fact = proof['fact']
        if (proof['quality'] != 'COMPLETE' or proof['unit_contract'] != unit_contract
                or unit_contract not in QMT_L1_UNIT_CONTRACTS
                or tuple(proof['source_identity']) != tuple(source_identity)
                or fact['generation'] != source_identity[1] or fact['symbol'] != symbol
                or not timestamp(day, 9, 15) <= fact['event_time_ns'] <= timestamp(day, 11, 30, 3)
                or type(fact['sequence']) is not int or fact['sequence'] < 0
                or last_sequence != fact['sequence'] or next_cursor != expected_cursor):
            return None
        if (last_gap is not None and (not isinstance(last_gap, dict)
                or tuple(last_gap['source_identity']) == tuple(source_identity)
                and (last_gap['at_ns'] is None or last_gap['at_ns'] >= fact['event_time_ns']))):
            return None
        value = dict(schema=SCHEMA, day=day, symbol=symbol, source_identity=list(source_identity),
            unit_contract=unit_contract, stopped_at_ns=stopped_at_ns, next_cursor=next_cursor,
            expected_first_sequence=fact['sequence'] + 1, noon_sha256=digest(proof),
            source_timeline=source_timeline,
            prior_gap_sha256=digest(last_gap), boot_id=BOOT_ID, owner_pid=os.getpid(),
            owner_release=os.environ.get('DATA_PLATFORM_RELEASE', 'UNVERIFIED'), consumed_at_ns=None)
        return value if len(encode(value)) <= 8192 else None
    except (KeyError, TypeError, ValueError):
        return None


def recover(value, *, day, symbol, source_identity, unit_contract, proof, last_gap,
            next_cursor, expected_cursor, process_started_at_ns, now_ns):
    if not isinstance(value, dict):
        return None, 'NO_CHECKPOINT'
    try:
        if value['schema'] != SCHEMA or value['consumed_at_ns'] is not None:
            return None, 'UNKNOWN_OR_CONSUMED_CHECKPOINT'
        stopped = value['stopped_at_ns']  # Observation only; never a business eligibility window.
        rebuilt = checkpoint(day=day, symbol=symbol, source_identity=source_identity,
            unit_contract=unit_contract, proof=proof, last_gap=last_gap, next_cursor=next_cursor,
            expected_cursor=expected_cursor, last_sequence=proof['fact']['sequence'],
            stopped_at_ns=stopped, drained=True,source_timeline=value['source_timeline'])
        if (rebuilt is None or value['boot_id'] != BOOT_ID
                or any(value[k] != rebuilt[k] for k in ('day', 'symbol', 'source_identity',
                    'unit_contract', 'next_cursor', 'expected_first_sequence', 'noon_sha256', 'prior_gap_sha256',
                    'source_timeline'))):
            return None, 'RESUME_PROOF_MISMATCH'
        return value, 'VERIFIED_CLEAN_LUNCH_CHECKPOINT'
    except (KeyError, TypeError, ValueError):
        return None, 'INVALID_CHECKPOINT'
