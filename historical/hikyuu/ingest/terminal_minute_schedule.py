"""Frozen holdings schedule and monotonic per-chunk state transitions."""
from datetime import datetime, timedelta
import hashlib
import json
import re

from historical.hikyuu.ingest.terminal_minute_ack import validate_ack


def digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def make_plan(metadata):
    if (metadata.get('status') != 'TERMINAL_INSTRUMENT_METADATA_CAPTURED_NO_DOWNLOAD'
            or metadata.get('market_data_downloaded') is not False):
        raise ValueError('Terminal instrument inventory is not verified')
    rows = metadata['symbols']
    symbols = [item['code'] for item in rows]
    if (len(symbols) != 26 or len(set(symbols)) != len(symbols)
            or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code) for code in symbols)
            or any(item.get('status') != 'OBSERVED' or item.get('identity_matches') is not True for item in rows)):
        raise ValueError('Expected 26 distinct verified terminal identities')
    day = datetime.strptime('20240306', '%Y%m%d').date()
    start = datetime.strptime('20200101', '%Y%m%d').date()
    windows = []
    while day >= start:
        month_start = max(start, day.replace(day=1))
        windows.append(dict(start=month_start.strftime('%Y%m%d'), end=day.strftime('%Y%m%d')))
        day = month_start - timedelta(days=1)
    return dict(schema='terminal-holdings-minute-plan-v1', period='1m', adjustment='none',
        fill_data=False, metadata_sha256=digest(metadata), symbols=symbols, windows=windows,
        ordering='symbol_then_reverse_month', start='20200101', end='20240306',
        no_source_policy='UNRESOLVED_NOT_SUSPENSION', existing_conflict_policy='PRESERVE_AND_REVIEW')


def task_id(code, window):
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid task symbol')
    if set(window) != {'start', 'end'} or any(not re.fullmatch(r'[0-9]{8}', window[k]) for k in window):
        raise ValueError('Invalid task window')
    return code.replace('.', '_') + '_' + window['start'] + '_' + window['end']


def acknowledge(task, envelope):
    if task.get('status') not in ('DELIVERED', 'ACK_VERIFIED'):
        raise ValueError('Only delivered chunks may be acknowledged')
    body = validate_ack(envelope, task['bundle_sha256'], task['code'], task['start'],
                        task['end'], task['source_rows'])
    return dict(task, status='ACK_VERIFIED', server_ack=body,
                cache_deleted=False, ack_sha256=digest(envelope))


def totals(tasks):
    statuses = ('PENDING', 'COLLECTING', 'SEALED', 'DELIVERED', 'ACK_VERIFIED',
                'EMPTY_UNRESOLVED', 'REVIEW_REQUIRED')
    counts = {s: 0 for s in statuses}
    for task in tasks:
        status = task.get('status')
        if status not in counts:
            raise ValueError('Unknown task state')
        counts[status] += 1
    return counts
