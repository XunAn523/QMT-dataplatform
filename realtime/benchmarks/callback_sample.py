"""Cold-path audit of captured SDK callback boundaries; never infers missing IDs."""
from collections import Counter


def _integer(value, minimum=0):
    return isinstance(value, int) and not isinstance(value, bool) and value >= minimum


def audit_callback_sample(payloads):
    """Audit per-symbol fragments AND membership of multi-symbol callbacks.

    Missing fields, duplicate fragments, inconsistent declarations and truncated
    edges fail closed. Widen/re-capture the window, never silently discard a gap.
    Input is already checksum-validated WAL payloads, not unverified JSON bytes.
    """
    errors = Counter()
    groups, callbacks = {}, {}
    records = 0
    for payload in payloads:
        records += 1
        metadata = payload.get('metadata', {})
        names = ('native_callback_seq', 'native_batch_record_index', 'native_batch_record_count',
                 'native_callback_symbol_index', 'native_callback_symbol_count')
        if not isinstance(metadata, dict) or any(name not in metadata for name in names):
            errors['missing_boundary_metadata_records'] += 1
            continue
        seq, index, count, symbol_index, symbol_count = (metadata[name] for name in names)
        if (not _integer(seq, 1) or not _integer(index) or not _integer(count, 1)
                or not _integer(symbol_index) or not _integer(symbol_count, 1)
                or index >= count or symbol_index >= symbol_count
                or count > 65536 or symbol_count > 10000):
            errors['invalid_boundary_metadata_records'] += 1
            continue
        session, generation, feed, symbol = (payload.get(k) for k in
            ('source_session_id', 'source_generation', 'feed_kind', 'symbol'))
        if not all(isinstance(v, str) and v for v in (session, feed, symbol)) or not _integer(generation, 1):
            errors['invalid_identity_records'] += 1
            continue
        callback_key = (session, generation, seq)
        callback = callbacks.setdefault(callback_key, {'count': symbol_count, 'feed': feed, 'symbols': {}})
        if callback['count'] != symbol_count or callback['feed'] != feed:
            errors['inconsistent_callback_declarations'] += 1
        old_symbol = callback['symbols'].setdefault(symbol_index, symbol)
        if old_symbol != symbol:
            errors['duplicate_symbol_index'] += 1
        key = callback_key + (symbol,)
        group = groups.setdefault(key, {'count': count, 'symbol_index': symbol_index, 'indices': set(), 'last_index': -1})
        if group['count'] != count or group['symbol_index'] != symbol_index:
            errors['inconsistent_fragment_declarations'] += 1
        if index in group['indices']:
            errors['duplicate_fragments'] += 1
        if index != group['last_index'] + 1:
            errors['fragment_order_or_gap'] += 1
        group['indices'].add(index)
        group['last_index'] = index
    for group in groups.values():
        if len(group['indices']) != group['count']:
            errors['incomplete_symbol_batches'] += 1
    for callback in callbacks.values():
        if len(callback['symbols']) != callback['count']:
            errors['incomplete_callbacks'] += 1
    if not records:
        errors['empty_sample'] += 1
    return {'version': 'native_callback_sample_audit.v1', 'records': records,
            'callbacks': len(callbacks), 'symbol_batches': len(groups),
            'errors': dict(errors), 'passed': not errors,
            'scope': 'captured IDs/counts/indices only; missing or boundary-truncated batches fail; no inferred grouping'}
