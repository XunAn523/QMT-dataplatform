"""Strict opt-in deployment manifest for the replacement runtime."""
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

from realtime.runtime.business_source_service import _local_ipc
from realtime.streaming.trading_calendar import load_trading_calendar_manifest


def load_config(path):
    path = Path(path)
    body = path.read_bytes()
    if len(body) > 65536:
        raise ValueError('split manifest too large')
    value = json.loads(body)
    required = {'schema', 'root', 'calendar_path', 'calendar_sha256', 'market_key', 'clickhouse_config',
        'database', 'raw_endpoint', 'control_endpoint', 'l1_output', 'l2_output', 'l1_symbols', 'l2_symbols',
        'unit_contract', 'auction_confirmed', 'baseline_zero_verified', 'cross_session_verified',
        'l2_units_verified', 'max_connections', 'gateway_port'}
    required |= {'source_manifest_path', 'source_manifest_sha256'}
    if not isinstance(value, dict) or set(value) != required or value['schema'] != 'split-runtime.v1':
        raise ValueError('invalid split manifest schema')
    root = Path(value['root'])
    if not root.is_absolute() or root.name != 'realtime-split':
        raise ValueError('split root must be a dedicated absolute realtime-split directory')
    endpoints = [value[key] for key in ('raw_endpoint', 'control_endpoint', 'l1_output', 'l2_output')]
    if not all(_local_ipc(endpoint) for endpoint in endpoints) or len(set(endpoints)) != 4:
        raise ValueError('four distinct local IPC endpoints required')
    for lane in ('l1_symbols', 'l2_symbols'):
        symbols = value[lane]
        if (not isinstance(symbols, list) or not 1 <= len(symbols) <= 100
                or len(set(symbols)) != len(symbols)
                or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', symbol) for symbol in symbols)):
            raise ValueError('invalid bounded subscription list')
        value[lane] = tuple(symbols)
    # L1 and L2 are independently approved scopes. Exact authorization is
    # checked against each SDK lane below; L2 does not implicitly subscribe L1.
    if (type(value['max_connections']) is not int or not 1 <= value['max_connections'] <= 50
            or type(value['gateway_port']) is not int or not 1024 <= value['gateway_port'] <= 65535):
        raise ValueError('invalid gateway bounds')
    for key in ('auction_confirmed', 'baseline_zero_verified', 'cross_session_verified', 'l2_units_verified'):
        if type(value[key]) is not bool:
            raise ValueError('evidence switches must be explicit booleans')
    if not isinstance(value['unit_contract'], str) or not 1 <= len(value['unit_contract']) <= 128:
        raise ValueError('unit contract required or explicitly UNVERIFIED')
    from realtime.intraday_quote_bars.qmt_l1_units import validate_l1_unit_contract
    validate_l1_unit_contract(value['unit_contract'])
    if not re.fullmatch(r'[0-9a-f]{64}', value['calendar_sha256']):
        raise ValueError('pinned calendar required')
    from realtime.intraday_quote_bars.clickhouse_schema import validate_database
    validate_database(value['database'])
    from realtime.poller_owner.replay_callback_adapter import load_subscription_parity_manifest
    source_path = Path(value['source_manifest_path'])
    if sha256(source_path.read_bytes()).hexdigest() != value['source_manifest_sha256']:
        raise ValueError('SDK subscription manifest hash mismatch')
    source = load_subscription_parity_manifest(source_path)
    lanes = {item['lane']: tuple(item['symbols']) for item in source['subscriptions']}
    if (set(lanes.get('l1tick', ())) != set(value['l1_symbols'])
            or any(set(lanes.get(lane, ())) != set(value['l2_symbols'])
                   for lane in ('l2quote', 'l2order', 'l2transaction'))):
        raise ValueError('runtime and SDK subscription lists differ')
    value['calendar'] = load_trading_calendar_manifest(Path(value['calendar_path']),
        expected_market_key=value['market_key'], expected_manifest_sha256=value['calendar_sha256'])
    value['manifest_sha256'] = sha256(body).hexdigest()
    return value
