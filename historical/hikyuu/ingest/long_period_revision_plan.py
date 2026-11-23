"""Read-only classification for future long-period daily revisions.

This module emits plans, not SQL and not permission to write. A controller
must establish receipt provenance, locks, database state and client acceptance.
"""
from datetime import date
import hashlib
import json
import re

FIELDS = ('market', 'code', 'date', 'open', 'high', 'low', 'close', 'amount', 'volume')
TABLES = frozenset(('week_k', 'month_k', 'quarter_k', 'halfyear_k', 'year_k'))


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def validate_row(row):
    if not isinstance(row, dict) or set(row) != set(FIELDS):
        raise ValueError('Unexpected long-period row fields')
    if row['market'] not in ('SH', 'SZ', 'BJ') or not isinstance(row['code'], str) or not re.fullmatch(r'[0-9]{6}', row['code']):
        raise ValueError('Invalid security identity')
    for field in ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'):
        limit = 2**32 if field in ('date', 'open', 'high', 'low', 'close') else 2**64
        if type(row[field]) is not int or not 0 <= row[field] < limit:
            raise ValueError('Invalid encoded field: ' + field)
    if not (0 < row['low'] <= row['open'] <= row['high'] and row['low'] <= row['close'] <= row['high']):
        raise ValueError('Invalid OHLC')
    return row


def checked_date(value):
    if not isinstance(value, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', value):
        raise ValueError('Expected ISO date')
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError('Invalid ISO date')
    return parsed


def check_receipt(receipt, table, candidate):
    if not isinstance(receipt, dict) or set(receipt) != {'data', 'sha256'}:
        raise ValueError('Unexpected prior receipt envelope')
    body = receipt['data']
    if not isinstance(body, dict) or receipt['sha256'] != digest(body):
        raise ValueError('Prior receipt integrity differs')
    if (body.get('schema') != 'terminal-daily-owned-period-receipt-v1'
            or body.get('status') != 'VERIFIED' or body.get('table') != table
            or not isinstance(body.get('snapshot_sha256'), str)
            or not re.fullmatch(r'[0-9a-f]{64}', body['snapshot_sha256'])):
        raise ValueError('Invalid prior receipt metadata')
    row = validate_row(body.get('row'))
    if tuple(row[k] for k in ('market', 'code', 'date')) != tuple(candidate[k] for k in ('market', 'code', 'date')):
        raise ValueError('Prior receipt is for a different key')
    checked_date(body.get('as_of'))
    return body


def plan_revision(table, candidate, target_rows, *, as_of, snapshot_sha256, prior_receipt=None):
    """Classify one candidate; never infer ownership from equal values alone."""
    if table not in TABLES:
        raise ValueError('Not an approved long-period planning target')
    validate_row(candidate)
    run_date = checked_date(as_of)
    if not isinstance(snapshot_sha256, str) or not re.fullmatch(r'[0-9a-f]{64}', snapshot_sha256):
        raise ValueError('Invalid immutable source-snapshot hash')
    if not isinstance(target_rows, list):
        raise ValueError('Target snapshot must be a list')
    for row in target_rows:
        validate_row(row)
        if tuple(row[k] for k in ('market', 'code', 'date')) != tuple(candidate[k] for k in ('market', 'code', 'date')):
            raise ValueError('Target snapshot contains another key')
    prior = check_receipt(prior_receipt, table, candidate) if prior_receipt is not None else None
    base = dict(table=table, as_of=as_of, snapshot_sha256=snapshot_sha256,
                key={k:candidate[k] for k in ('market','code','date')}, production_writes=False,
                import_approved=False)
    if len(target_rows) > 1:
        return dict(base, status='DUPLICATE_TARGET_REVIEW')
    if prior is not None and checked_date(prior['as_of']) > run_date:
        return dict(base, status='STALE_SOURCE_REVIEW')
    if not target_rows:
        return dict(base, status='MISSING_OWNED_ROW_REVIEW' if prior else 'INSERT_CANDIDATE')
    target = target_rows[0]
    if prior is not None and target != prior['row']:
        return dict(base, status='OWNED_ROW_CHANGED_REVIEW')
    if target == candidate:
        return dict(base, status='UNCHANGED_OWNED' if prior else 'UNCHANGED_OWNERSHIP_UNKNOWN')
    if prior is None:
        return dict(base, status='UNOWNED_CONFLICT_REVIEW')
    return dict(base, status='GUARDED_REVISION_CANDIDATE', before=target, after=candidate)


def assess_interrupted_revision(plan, target_rows, mutation_state):
    """Classify a reported mutation state; caller must prove state provenance.

    This never retries a mutation or publishes a receipt. In particular, a
    matching target alone does not prove which writer changed it.
    """
    if (not isinstance(plan, dict) or plan.get('status') != 'GUARDED_REVISION_CANDIDATE'
            or plan.get('table') not in TABLES or plan.get('production_writes') is not False
            or plan.get('import_approved') is not False):
        raise ValueError('Unexpected revision plan')
    before, after = validate_row(plan.get('before')), validate_row(plan.get('after'))
    if before == after or any(before[k] != after[k] for k in ('market','code','date')):
        raise ValueError('Revision must change values at the same key')
    if plan.get('key') != {k:before[k] for k in ('market','code','date')}:
        raise ValueError('Revision key differs')
    if not isinstance(target_rows, list):
        raise ValueError('Target snapshot must be a list')
    for row in target_rows:
        validate_row(row)
        if any(row[k] != before[k] for k in ('market','code','date')):
            raise ValueError('Target snapshot contains another key')
    if mutation_state not in ('PENDING', 'SUCCEEDED_SETTLED', 'FAILED', 'UNKNOWN'):
        raise ValueError('Unknown mutation evidence state')
    if len(target_rows) != 1:
        status = 'TARGET_CARDINALITY_REVIEW'
    elif mutation_state == 'PENDING':
        status = 'WAIT_FOR_MUTATION'
    elif mutation_state == 'SUCCEEDED_SETTLED' and target_rows[0] == after:
        status = 'RECONCILED_CANDIDATE_REQUIRES_PROVENANCE_CHECK'
    else:
        status = 'AMBIGUOUS_OR_FAILED_REVIEW'
    return dict(status=status, mutation_state=mutation_state, production_writes=False,
                retry_authorized=False, receipt_authorized=False)
