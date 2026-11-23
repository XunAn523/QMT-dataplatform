#coding:gbk
"""Day delivery ACK identity validation (standard library, Python 3.6)."""
import re


def validate_day_ack(payload):
    from . import backfill_flow_state as flow
    descriptor = payload.get('day_descriptor', {})
    members = descriptor.get('members')
    if (descriptor.get('contract') != 'backfill_day_delivery_v1' or
            descriptor.get('task_id') != payload.get('task_id') or
            descriptor.get('plan_sha256') != payload.get('plan_sha256') or
            descriptor.get('date') != payload.get('date') or
            not isinstance(members, list) or not members):
        raise ValueError('invalid day descriptor')
    symbols = [member.get('symbol') for member in members]
    if symbols != sorted(set(symbols)) or any(member.get('date') != payload['date']
                                               for member in members):
        raise ValueError('invalid day membership')
    for member in members:
        if (not re.match(r'^[0-9]{6}\.(SH|SZ|BJ)$', member.get('symbol', '')) or
                not re.match(r'^[a-f0-9]{64}$', member.get('report_sha256', '')) or
                not isinstance(member.get('collection_completed_at'), str)):
            raise ValueError('invalid day member evidence')
    digest = flow.canonical(descriptor)
    if (payload.get('day_descriptor_sha256') != digest or
            payload.get('day_run_id') != 'backfill_' + payload['date'] + '_' + digest[:16] or
            payload.get('run_id') != payload.get('day_run_id') or
            payload.get('manifest_sha256') != payload.get('day_manifest_sha256') or
            not re.match(r'^[a-f0-9]{64}$', payload.get('day_manifest_sha256', ''))):
        raise ValueError('day ACK identity mismatch')
    matches = [member for member in members if member['symbol'] == payload.get('symbol')]
    if len(matches) != 1 or matches[0]['report_sha256'] != payload.get('report_sha256'):
        raise ValueError('day ACK member mismatch')
    if payload.get('database_written') is False:
        raise ValueError('day ACK cannot claim empty delivery')
    return descriptor
