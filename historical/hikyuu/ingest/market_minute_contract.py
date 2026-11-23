"""Shared, side-effect-free contract for the pinned 2022-2024 market plan."""
from datetime import datetime, timedelta
import hashlib
import json
import posixpath
import re

KINDS = {'stock': {1, 3, 8, 9, 11}, 'etf': {5}, 'index': {2}}


def expected_windows():
    current = datetime.strptime('20240306', '%Y%m%d').date()
    first = datetime.strptime('20220101', '%Y%m%d').date()
    result = []
    while current >= first:
        start = max(first, current.replace(day=1))
        result.append(dict(start=start.strftime('%Y%m%d'), end=current.strftime('%Y%m%d')))
        current = start - timedelta(days=1)
    return result


def expected_quarters():
    current = datetime.strptime('20240306', '%Y%m%d').date()
    first = datetime.strptime('20220101', '%Y%m%d').date()
    result = []
    while current >= first:
        quarter_month = ((current.month - 1) // 3) * 3 + 1
        start = max(first, current.replace(month=quarter_month, day=1))
        result.append(dict(start=start.strftime('%Y%m%d'), end=current.strftime('%Y%m%d')))
        current = start - timedelta(days=1)
    return result


def expected_older_quarters():
    """The two complete years immediately before the prior frozen plan."""
    result = []
    current = datetime.strptime('20211231', '%Y%m%d').date()
    first = datetime.strptime('20200101', '%Y%m%d').date()
    while current >= first:
        quarter_month = ((current.month - 1) // 3) * 3 + 1
        start = current.replace(month=quarter_month, day=1)
        result.append(dict(start=start.strftime('%Y%m%d'), end=current.strftime('%Y%m%d')))
        current = start - timedelta(days=1)
    return result


def load_plan(raw, expected_sha256, expected_count=8250):
    if not re.fullmatch(r'[0-9a-f]{64}', expected_sha256) or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError('Frozen plan hash mismatch')
    plan = json.loads(raw)
    if (plan.get('schema') != 'terminal-market-minute-plan-v1' or plan.get('status') != 'FROZEN_PLAN_NOT_STARTED'
            or plan.get('production_writes') is not False or plan.get('market_data_downloaded') is not False
            or plan.get('period') != '1m' or plan.get('adjustment') != 'none'
            or plan.get('fill_data') is not False or plan.get('volume_policy') != 'SOURCE_UNCHANGED'
            or (plan.get('start'), plan.get('end')) != ('20220101', '20240306')
            or plan.get('windows') != expected_windows()):
        raise ValueError('Frozen plan contract differs')
    securities = plan.get('securities', [])
    if len(securities) != expected_count or plan.get('provisional_task_count') != len(securities) * len(plan['windows']):
        raise ValueError('Frozen plan count differs')
    symbols = []
    for row in securities:
        code, category = row['symbol'], row['category']
        if (not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code) or category not in KINDS
                or int(row['type']) not in KINDS[category] or int(row['valid']) not in (0, 1)):
            raise ValueError('Frozen plan identity invalid')
        symbols.append(code)
    if symbols != sorted(set(symbols)):
        raise ValueError('Frozen symbols must be sorted and unique')
    policies = plan.get('policies', {})
    if (policies.get('index_volume') != 'SOURCE_UNCHANGED'
            or policies.get('terminal_cache') != 'DELETE_ONLY_AFTER_FULL_FILE_ACK'
            or policies.get('beijing_pre_exchange_history') != 'DO_NOT_MERGE_PRE_LISTING_HISTORY'
            or policies.get('existing_keys') != 'PRESERVE_IDENTICAL_OR_REVIEW_CONFLICT'
            or policies.get('empty_source') != 'RECORD_UNRESOLVED'
            or policies.get('conversion_loss') != 'RECORD_FOR_REVIEW'):
        raise ValueError('Frozen plan protections differ')
    return plan


def load_quarter_plan(raw, expected_sha256, expected_count=8250):
    if not re.fullmatch(r'[0-9a-f]{64}', expected_sha256) or hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError('Quarter plan hash mismatch')
    plan = json.loads(raw)
    if (plan.get('schema') != 'terminal-market-quarter-plan-v1'
            or plan.get('status') != 'QUARTER_PLAN_PREPARED_NOT_STARTED'
            or plan.get('production_writes') is not False or plan.get('market_data_downloaded') is not False
            or plan.get('period') != '1m' or plan.get('adjustment') != 'none' or plan.get('fill_data') is not False
            or plan.get('volume_policy') != 'SOURCE_UNCHANGED' or plan.get('window_policy') != 'MARKET_QUARTER_92_V1'
            or plan.get('cache_group_size') != 2 or plan.get('windows') not in (expected_quarters(), expected_older_quarters())
            or not re.fullmatch(r'[0-9a-f]{64}', str(plan.get('parent_plan_sha256', '')))
            or not re.fullmatch(r'[0-9a-f]{64}', str(plan.get('terminal_metadata_sha256', '')))):
        raise ValueError('Quarter plan contract differs')
    securities = plan.get('securities', [])
    if len(securities) != expected_count or plan.get('provisional_tasks') != len(securities) * len(plan['windows']):
        raise ValueError('Quarter plan identity count differs')
    symbols = []
    for row in securities:
        symbol, category = row['symbol'], row['category']
        if (not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol) or category not in KINDS
                or int(row['type']) not in KINDS[category] or int(row['valid']) not in (0, 1)):
            raise ValueError('Quarter plan identity invalid')
        symbols.append(symbol)
    if symbols != sorted(set(symbols)):
        raise ValueError('Quarter plan identities are not sorted and unique')
    policies = plan.get('policies', {})
    if (policies.get('index_volume') != 'SOURCE_UNCHANGED'
            or policies.get('terminal_cache') != 'DELETE_ONLY_AFTER_FULL_FILE_ACK'
            or policies.get('beijing_pre_exchange_history') != 'DO_NOT_MERGE_PRE_LISTING_HISTORY'
            or policies.get('existing_keys') != 'PRESERVE_IDENTICAL_OR_REVIEW_CONFLICT'
            or policies.get('empty_source') != 'RECORD_UNRESOLVED'
            or policies.get('conversion_loss') != 'RECORD_FOR_REVIEW'):
        raise ValueError('Quarter plan protections differ')
    return plan


def beijing_floor(row):
    """Return a matched exchange start; hold BJ stocks without dual evidence."""
    if not (row['symbol'].endswith('.BJ') and row['category'] == 'stock'):
        return None
    opened = row.get('terminal_open_date')
    if (row.get('terminal_status') != 'OBSERVED' or not isinstance(opened, str)
            or not re.fullmatch(r'[0-9]{8}', opened) or str(row.get('recorded_start')) != opened):
        raise ValueError('Beijing exchange-listing boundary requires review')
    parsed = datetime.strptime(opened, '%Y%m%d')
    if parsed.strftime('%Y%m%d') != opened or not 19900101 <= int(opened) <= 20991231:
        raise ValueError('Invalid Beijing exchange-listing date')
    return opened


def market_batches(plan, size=100):
    if type(size) is not int or not 1 <= size <= 100:
        raise ValueError('Invalid batch size')
    usable, held, floors = [], [], {}
    for item in plan['securities']:
        try:
            floor = beijing_floor(item)
        except ValueError:
            held.append(dict(code=item['symbol'], reason='BEIJING_LISTING_BOUNDARY_REVIEW'))
            continue
        usable.append(item['symbol'])
        if floor is not None:
            floors[item['symbol']] = floor
    canaries = ['600519.SH', '510300.SH', '000001.SH', '920339.BJ']
    if any(code not in usable for code in canaries):
        raise ValueError('Previously tested canary identity is unavailable')
    ordered = canaries + [code for code in usable if code not in canaries]
    return [ordered[i:i + size] for i in range(0, len(ordered), size)], held, floors


def market_batch_root(legacy_root, plan_sha, batch):
    if (posixpath.basename(legacy_root) != 'qmt_kline' or not re.fullmatch(r'[0-9a-f]{64}', plan_sha)
            or type(batch) is not int or not 0 <= batch < 10000):
        raise ValueError('Invalid market delivery namespace')
    return posixpath.join(posixpath.dirname(legacy_root), 'hikyuu_terminal_samples',
                          'market-run-' + plan_sha, 'batch-' + str(batch).zfill(4), 'qmt_kline')
