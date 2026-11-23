import pytest

from realtime.split_runtime.release import patch_ingress, adapt_stable_ingress, ROUTES
from pathlib import Path
import json
from hashlib import sha256


@pytest.mark.parametrize('unit_contract', ['UNVERIFIED', 'qmt-l1-native-lots-cny.v1'])
def test_source_candidate_only_adds_301551_to_l1_and_config_checks_exact_manifest(tmp_path, unit_contract):
    from realtime.split_runtime.release import make_source_plan
    from realtime.split_runtime.config import load_config
    from realtime.poller_owner.replay_callback_adapter import subscription_config_hash, validate_subscription_parity_manifest
    from realtime.tests.streaming.test_trading_calendar_manifest import manifest, write_manifest
    root = Path(__file__).resolve().parents[3]
    profile = json.loads((root / 'deploy/realtime/split/split-runtime.example.json').read_text())
    profile['unit_contract'] = unit_contract
    previous = json.loads((root / 'realtime/tests/fixtures/replay/sealed/subscription_parity_manifest.json').read_text())
    for entry in previous['subscriptions']:
        entry['symbols'] = [symbol for symbol in profile['l1_symbols'] if symbol != '301551.SZ'] if entry['lane'] == 'l1tick' else profile['l2_symbols']
        entry['markets'] = sorted({symbol[-2:] for symbol in entry['symbols']})
        entry['period'] = 'tick' if entry['lane'] == 'l1tick' else entry['lane']
    previous['subscription_config_hash'] = subscription_config_hash(previous)
    candidate = make_source_plan(previous, profile)
    document = json.loads(candidate)
    assert not validate_subscription_parity_manifest(document)
    assert document['subscriptions'][0]['symbols'][-1] == '301551.SZ'
    assert document['subscriptions'][1:] == previous['subscriptions'][1:]
    source_path = tmp_path / 'source.json'
    source_path.write_bytes(candidate)
    calendar, digest = manifest()
    calendar_path = tmp_path / 'calendar.json'
    write_manifest(calendar_path, calendar)
    profile.update(source_manifest_path=str(source_path), source_manifest_sha256=sha256(candidate).hexdigest(),
                   calendar_path=str(calendar_path), calendar_sha256=digest, root=str(tmp_path / 'realtime-split'))
    config_path = tmp_path / 'runtime.json'
    config_path.write_text(json.dumps(profile))
    assert len(load_config(config_path)['l1_symbols']) == 21
    profile['l1_symbols'].remove('301551.SZ')
    config_path.write_text(json.dumps(profile))
    with pytest.raises(ValueError, match='lists differ'):
        load_config(config_path)


def test_ingress_patch_preserves_auth_headers_and_unrelated_routes():
    original = '\n'.join(f'location = {route} {{\n  allow 192.168.0.0/16;\n  deny all;\n  proxy_set_header X-Auth $http_authorization;\n  proxy_pass http://old_backend;\n}}' for route in ROUTES)
    original += '\nlocation = /api/other { proxy_pass http://unrelated; }\n'
    updated = patch_ingress(original, port=26290)
    assert updated.count('proxy_pass http://127.0.0.1:26290;') == len(ROUTES)
    assert updated.count('deny all;') == len(ROUTES)
    assert '/api/other { proxy_pass http://unrelated;' in updated
    with pytest.raises(ValueError):
        patch_ingress(original.replace('location = /ws/quote', 'location /ws/quote'), port=26290)


def test_service_instances_own_separate_runtime_directories():
    root = Path(__file__).resolve().parents[3]
    template = (root / 'deploy/realtime/split/data-platform-realtime-split@.service.in').read_text()
    profile = json.loads((root / 'deploy/realtime/split/split-runtime.example.json').read_text())
    assert 'RuntimeDirectory=data-platform-realtime-split/%i' in template
    for lane in ('l1', 'l2'):
        assert profile[lane + '_output'] == f'ipc:///run/data-platform-realtime-split/{lane}/output.ipc'


def test_source_cutover_replaces_inline_old_exec_environment():
    root = Path(__file__).resolve().parents[3]
    template = (root / 'deploy/realtime/split/source-control.conf.in').read_text()
    assert '\nExecStart=\n' in template
    assert 'ExecStart=/opt/data-platform/venv-realtime-qmt/bin/python -m realtime.runtime.linux_l2_source\n' in template
    assert 'EnvironmentFile=/etc/data-platform/realtime/split-source-@SHA@.env' in template


def test_reviewed_stable_ingress_adds_exact_http_routes_without_changing_raw_history_or_auth():
    headers = ['= ' + route for route in (*ROUTES[:6], '/ws/raw', '/ws/factor')]
    headers += ['~ ^/api/v1/realtime/(raw/(replay|locate)|bars/history)$', '/']
    original = 'server {\n' + '\n'.join('    location ' + header + ' {\n'
        '        auth_request /auth;\n        proxy_set_header Authorization $http_authorization;\n'
        '        proxy_pass http://existing;\n    }\n' for header in headers) + '}\n'
    digest = sha256(original.encode()).hexdigest()
    updated = adapt_stable_ingress(original, port=26290, expected_sha256=digest)
    assert updated.count('proxy_pass http://127.0.0.1:26290;') == 10
    for route in ROUTES:
        assert 'location = ' + route + ' {' in updated
    combined = original[original.index('    location ~'):original.index('    location / {')]
    assert combined in updated
    assert updated.count('auth_request /auth;') == 14
    assert updated.count('proxy_set_header Authorization $http_authorization;') == 14
    with pytest.raises(ValueError, match='snapshot changed'):
        adapt_stable_ingress(original + '\n', port=26290, expected_sha256=digest)
    unexpected = original.replace('    location / {', '    location ~ /api/ {')
    with pytest.raises(ValueError, match='unreviewed'):
        adapt_stable_ingress(unexpected, port=26290, expected_sha256=sha256(unexpected.encode()).hexdigest())
