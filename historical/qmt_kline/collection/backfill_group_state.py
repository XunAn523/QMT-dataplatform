#coding:gbk
"""Group ACK identity checks; standard library only, QMT Python 3.6."""
import re


def validate_group_ack(payload):
    from . import backfill_flow_state as flow
    if payload.get('kind') is not None:
        raise ValueError('group ACK cannot use another delivery kind')
    descriptor = payload['group_descriptor']
    members = descriptor['members']
    if (descriptor.get('contract') != 'backfill_group_candidate_v1' or
            descriptor.get('plan_sha256') != payload.get('plan_sha256') or
            not isinstance(members, list) or not 2 <= len(members) <= 10):
        raise ValueError('invalid group descriptor')
    symbols = [m['symbol'] for m in members]
    if symbols != sorted(set(symbols)) or any(m['date'] != payload['date'] for m in members):
        raise ValueError('invalid group membership')
    for member in members:
        if not re.match(r'^[0-9]{6}\.(SH|SZ|BJ)$', member['symbol']):
            raise ValueError('invalid group symbol')
        if not re.match(r'^backfill_[0-9]{8}_[a-f0-9]{16}$', member['run_id']):
            raise ValueError('invalid group member run')
        for field in ('report_sha256', 'manifest_sha256'):
            if not re.match(r'^[a-f0-9]{64}$', member[field]):
                raise ValueError('invalid group member evidence')
    digest = flow.canonical(descriptor)
    if (payload.get('group_descriptor_sha256') != digest or
            payload.get('group_run_id') != 'backfill_' + payload['date'] + '_' + digest[:16] or
            not re.match(r'^[a-f0-9]{64}$', payload.get('group_manifest_sha256', ''))):
        raise ValueError('group identity mismatch')
    matches = [m for m in members if m['symbol'] == payload['symbol']]
    if len(matches) != 1 or any(matches[0][k] != payload.get(k) for k in
                              ('date', 'symbol', 'report_sha256', 'manifest_sha256', 'run_id')):
        raise ValueError('group ACK member mismatch')
    if payload.get('database_written') is False:
        raise ValueError('group ACK cannot claim an empty delivery')
    return descriptor
