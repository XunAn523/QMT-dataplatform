import pytest
from realtime.deployment.scoped_release import drain, replace_commit, worker_start
from scripts.verify.monitor_realtime_production import HOT_ROLE_UNITS, validate_hot_role_releases
from scripts.verify.monitor_realtime_production import HTTP_COMPAT_UNITS, validate_http_compat_releases


def test_http_compat_manifest_cannot_relax_original_or_partial_release_checks():
    value = {u: "b" * 40 for u in HTTP_COMPAT_UNITS}
    assert validate_http_compat_releases(value) == value
    for invalid in ({}, {**value, "data-platform-original-quote-0.service": "b" * 40},
                    {u: "short" for u in HTTP_COMPAT_UNITS}):
        with pytest.raises(ValueError): validate_http_compat_releases(invalid)


def test_drain_only_one_member():
    text = 'server 127.0.0.1:28801 max_fails=1;\nserver 127.0.0.1:28802 max_fails=1;'
    assert drain(text, 28801) == text.replace('28801 max_fails=1;', '28801 max_fails=1 down;')
    with pytest.raises(ValueError): drain(text, 28803)
    with pytest.raises(ValueError): drain(text + text, 28801)


def test_exact_commit_replacement():
    assert replace_commit('release/'+'a'*40, 'a'*40, 'b'*40) == 'release/'+'b'*40
    with pytest.raises(ValueError): replace_commit('none', 'a'*40, 'b'*40)
    with pytest.raises(ValueError): replace_commit('a', 'a', 'b'*40)


def test_worker_command_preserves_role_and_cannot_nest_old_env():
    original = '/opt/data-platform/venv-realtime-core/bin/python -m realtime.runtime.role_service --role l2-worker'
    rendered = worker_start(original, 'a'*40)
    last = rendered.split('ExecStart=')[-1].strip()
    assert worker_start(last, 'b'*40) == worker_start(original, 'b'*40)
    replica = '/usr/bin/env DATA_PLATFORM_REALTIME_REPLICA_INDEX=1 '+original
    assert replica in worker_start(replica, 'b'*40)
    with pytest.raises(ValueError): worker_start(original+' --unknown', 'b'*40)
    with pytest.raises(ValueError): worker_start(original.replace('l2-worker','qmt-source'), 'b'*40)


def test_hot_role_manifest_is_exact_not_generic_allowlist():
    value = {u: 'b'*40 for u in HOT_ROLE_UNITS}
    assert validate_hot_role_releases(value) == value
    for invalid in ({}, {**value, 'nginx.service':'b'*40}, {**value, next(iter(value)):'short'}, []):
        with pytest.raises(ValueError): validate_hot_role_releases(invalid)
