from pathlib import Path


ROOT = Path(__file__).resolve().parents[3]


def _read(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def test_plain_switch_is_git_fenced_reversible_and_does_not_restart_workers() -> None:
    switch = _read("deploy/realtime/linux/switch_ingress_26001_plain.sh")
    rollback = _read("deploy/realtime/linux/rollback_ingress_26001_plain.sh")
    assert 'rev-parse origin/dev' in switch
    assert 'status --short' in switch
    assert '.data-platform-release-commit' in switch
    assert 'flock -n 9' in switch and 'flock -n 9' in rollback
    assert 'trap rollback ERR' in switch
    assert 'cp --preserve=mode,ownership,timestamps "${stable_conf}"' in switch
    assert 'cp --preserve=mode,ownership,timestamps "${backup}/stable.conf"' in rollback
    assert 'systemctl reload nginx.service' in switch
    assert 'attempt<=30' in switch and '[[ ${plain_ready} -eq 1 ]]' in switch
    assert '[[ ${probe_ready} -eq 1 ]]' in switch
    assert 'systemctl restart nginx.service' not in switch
    assert 'systemctl restart data-platform-realtime-' not in switch
    for unit in (
        'data-platform-realtime-qmt-source.service',
        'data-platform-realtime-raw-worker.service',
        'data-platform-realtime-l2-worker.service',
        'data-platform-realtime-bar-worker.service',
        'data-platform-realtime-ws-gateway.service',
    ):
        assert unit in switch
    assert 'probe_plain_26001.py' in switch
    assert 'http://192.168.251.1:26001/ready' in switch
    assert 'https://192.168.251.1:26001/ready' in rollback


def test_plain_probe_requires_no_client_credential() -> None:
    probe = _read("scripts/verify/probe_plain_26001.py")
    assert 'http://{HOST}' in probe
    assert 'ws://{HOST}' in probe
    for path in ('/ws/raw', '/ws/l2-book', '/ws/bars', '/ws/poller/l2/quote',
                 '/ws/poller/l2/order', '/ws/poller/l2/transaction'):
        assert path in probe
    assert 'Authorization' not in probe
    assert 'ssl_context' not in probe
    assert 'client-cert' not in probe
