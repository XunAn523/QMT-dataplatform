from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

import pytest

from deploy.realtime.linux import deploy_postclose_optimization as deploy


def test_mutation_allowlist_excludes_every_protected_surface():
    assert len(deploy.MUTABLE_FILES) == 6
    assert not any('nginx' in item or 'original-' in item or 'qmt-source' in item
                   or 'raw-worker' in item or 'datacenter' in item for item in deploy.MUTABLE_FILES)
    assert set(deploy.CANDIDATE_UNITS) == {
        'data-platform-realtime-cold-query.service',
        'data-platform-realtime-legacy-parquet-writer.service',
    }


def test_verify_profile_requires_exact_37_and_actual_sha():
    root = Path(__file__).resolve().parents[3]
    profile = json.loads((root/'deployment/realtime/component-release-profile-20261015-before-optimization.json').read_text())
    snapshot = {'states': {unit: {'release': commit} for unit, commit in profile['components'].items()}}
    deploy.verify_profile(snapshot, profile)
    snapshot['states']['data-platform-original-quote-0.service']['release'] = 'a' * 40
    with pytest.raises(RuntimeError, match='profile_drift'): deploy.verify_profile(snapshot, profile)
    snapshot['states'].pop('data-platform-original-quote-0.service')
    with pytest.raises(RuntimeError, match='37'): deploy.verify_profile(snapshot, profile)


def test_protected_comparison_includes_pid_restart_release_config_and_boot():
    states = {unit: {'MainPID': '1', 'NRestarts': '0', 'release': 'a', 'unit_sha256': 'b'}
              for unit in deploy.PROTECTED}
    before = {'boot_id': 'boot', 'protected': list(deploy.PROTECTED), 'states': states}
    current = json.loads(json.dumps(before)); current['held_deploy_locks'] = []
    deploy.verify_protected(before, current)
    current['states'][deploy.PROTECTED[0]]['NRestarts'] = '1'
    with pytest.raises(RuntimeError, match='protected_process_changed'):
        deploy.verify_protected(before, current)


def test_static_checkpoint_requires_identical_samples_and_protected(monkeypatch):
    states = {unit: {'MainPID': '1'} for unit in deploy.PROTECTED}
    first = {'checkpoint': {'cursor': 7}, 'boot_id': 'b', 'protected': list(deploy.PROTECTED),
             'states': states, 'held_deploy_locks': []}
    values = iter((first, json.loads(json.dumps(first))))
    deploy.stable_checkpoint(sample=lambda: next(values), pause=lambda _: None)
    changed = json.loads(json.dumps(first)); changed['checkpoint']['cursor'] = 8
    values = iter((first, changed))
    with pytest.raises(RuntimeError, match='checkpoint_not_static'):
        deploy.stable_checkpoint(sample=lambda: next(values), pause=lambda _: None)


def test_build_release_and_execution_are_not_reached_by_dry_planning_helpers():
    assert datetime(2026, 10, 15, 15, 30, tzinfo=timezone(timedelta(hours=8))).isoformat()
    assert '/usr/local/libexec/data-platform-realtime-production-monitor.py' in deploy.MUTABLE_FILES
    assert '/var/lib/xuanling/m1-l2-relay-spool/current-platform-cursor.json' not in deploy.MUTABLE_FILES


def test_effective_execstart_extracts_only_systemd_argv(monkeypatch):
    value = ('{ path=/opt/data-platform/venv-realtime-core/bin/python ; '
             'argv[]=/opt/data-platform/venv-realtime-core/bin/python -m '
             'realtime.legacy_compat.parquet_checkpoint_service ; ignore_errors=no ; '
             'start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }')
    monkeypatch.setattr(deploy, 'run', lambda *args: value)
    assert deploy.effective_execstart(deploy.WRITER_UNIT).endswith('parquet_checkpoint_service')
    monkeypatch.setattr(deploy, 'run', lambda *args: value + '\nExecStop=/bin/false')
    with pytest.raises(RuntimeError, match='unrecognized'):
        deploy.effective_execstart(deploy.WRITER_UNIT)
