"""Independent feed scopes must retain exact per-lane SDK authorization."""
from hashlib import sha256
import json
from pathlib import Path

import pytest

from deploy.realtime.linux.subscription_watchlist_20261118 import TARGET_L1, make_manifest, prepare_manifest


def documents(tmp_path):
    from realtime.tests.streaming.test_trading_calendar_manifest import manifest, write_manifest
    root = Path(__file__).resolve().parents[3]
    previous = json.loads((root/'realtime/tests/fixtures/replay/sealed/subscription_parity_manifest.json').read_bytes())
    candidate = make_manifest(previous, approved_at_utc='2026-11-18T09:30:00Z')
    source = tmp_path/'source.json'; source.write_bytes(candidate)
    calendar, digest = manifest(); path = tmp_path/'calendar.json'; write_manifest(path, calendar)
    profile = json.loads((root/'deploy/realtime/split/split-runtime.example.json').read_bytes())
    profile.update(l1_symbols=list(TARGET_L1), l2_symbols=['688525.SH'],
        clickhouse_config=str(tmp_path/'clickhouse.json'),
        source_manifest_path=str(source), source_manifest_sha256=sha256(candidate).hexdigest(),
        calendar_path=str(path), calendar_sha256=digest, root=str(tmp_path/'realtime-split'))
    return previous, candidate, profile


def test_exact_l1_list_preserves_all_l2_fields_and_rejects_manifest_drift(tmp_path):
    previous, candidate, profile = documents(tmp_path)
    assert len(TARGET_L1) == len(set(TARGET_L1)) == 31
    assert sum(s.endswith('.BJ') for s in TARGET_L1) == 16
    assert not {'600900.SH', '603601.SH', '300342.SZ'} & set(TARGET_L1)
    assert json.loads(candidate)['subscriptions'][1:] == previous['subscriptions'][1:]
    assert previous['subscriptions'][0]['symbols'] == ['688525.SH']
    with pytest.raises(ValueError, match='baseline'):
        prepare_manifest(candidate, approved_at_utc='2026-11-18T09:30:00Z')


@pytest.mark.parametrize('kind', ['runtime', 'raw-l1', 'raw-l2', 'function-l1', 'function-l2'])
def test_independent_scopes_start_without_adding_l1_for_l2(tmp_path, kind):
    previous, candidate, profile = documents(tmp_path)
    if kind == 'runtime':
        from realtime.split_runtime.config import load_config
        config = profile
    elif kind.startswith('raw'):
        from realtime.original_public_gateway import make_config, load_config
        role = kind.split('-')[1]
        config = make_config(profile, role=role)
        config['state_root'] = str(tmp_path/('original-public-gateway-'+role))
    else:
        from realtime.function_public_gateway import make_config, load_config
        role = kind.split('-')[1]+'_features'
        config = make_config(profile, role=role, max_connections=10)
        config['state_root'] = str(tmp_path/('function-public-gateway-'+role))
    path = tmp_path/'config.json'; path.write_text(json.dumps(config))
    loaded = load_config(path)
    assert loaded['l1_symbols'] == TARGET_L1
    assert loaded['l2_symbols'] == ('688525.SH',)
    if kind in ('runtime', 'raw-l1', 'raw-l2'):
        config['l2_symbols'] = ['000333.SZ']
        path.write_text(json.dumps(config))
        with pytest.raises(ValueError, match='lists differ|cannot add'):
            load_config(path)


@pytest.mark.parametrize('kind', ['runtime', 'raw-l1', 'function-l2'])
def test_independent_scope_still_rejects_duplicates(tmp_path, kind):
    previous, candidate, profile = documents(tmp_path)
    if kind == 'runtime':
        from realtime.split_runtime.config import load_config
        config = profile
    elif kind.startswith('raw'):
        from realtime.original_public_gateway import make_config, load_config
        config = make_config(profile, role='l1')
    else:
        from realtime.function_public_gateway import make_config, load_config
        config = make_config(profile, role='l2_features', max_connections=10)
    config['l2_symbols'].append(config['l2_symbols'][0])
    path = tmp_path/'bad.json'; path.write_text(json.dumps(config))
    with pytest.raises(ValueError, match='bounded|subscription'):
        load_config(path)


def test_trading_day_observer_accepts_independent_feed_scopes():
    from scripts.verify.monitor_split_trading_day import validate_profile, GIB
    from realtime.deployment.cold_retirement import ACTIVE_UNITS
    l2 = ['600900.SH', '603601.SH', '688126.SH', '688449.SH', '688981.SH',
        '600519.SH', '600938.SH', '600941.SH', '601088.SH', '300342.SZ',
        '000333.SZ', '000538.SZ', '000651.SZ', '000858.SZ', '002032.SZ']
    profile = dict(schema='split-market-acceptance.v1', timezone='Asia/Shanghai',
        production_commit='a'*40, runtime_config_sha256='b'*64, trade_date='2026-11-18',
        approval_reference='exact-l1-replacement', calendar_sha256='c'*64,
        subscriptions=dict(l1=list(TARGET_L1), l2=l2), probe_symbol='600900.SH',
        deployment_mode='HOT_ONLY', components={u:'a'*40 for u in ACTIVE_UNITS},
        limits=dict(max_connections=4, max_bytes=4*GIB, min_free_bytes=5*GIB,
            shard_bytes=64*1024**2, shard_seconds=300, reconnects=3))
    assert validate_profile(profile)['subscriptions']['l2'] == l2
