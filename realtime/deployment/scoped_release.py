"""Pure, fail-closed rendering for an existing isolated realtime deployment."""
import re


def replace_commit(text, previous, commit):
    if not all(re.fullmatch('[0-9a-f]{40}', c) for c in (previous, commit)):
        raise ValueError('full commits required')
    if previous not in text:
        raise ValueError('previous deployed commit absent from configuration')
    return text.replace(previous, commit)


def drain(text, port):
    pattern = rf'(server 127\.0\.0\.1:{int(port)}\b[^;]*);'
    if len(re.findall(pattern, text)) != 1:
        raise ValueError('exactly one upstream member required')
    return re.sub(pattern, r'\1 down;', text)


def worker_start(previous, commit):
    if not re.fullmatch('[0-9a-f]{40}', commit):
        raise ValueError('full commit required')
    previous = re.sub(r'^/usr/bin/env PYTHONPATH=/opt/data-platform/releases/[0-9a-f]{40} '
                      r'DATA_PLATFORM_REALTIME_RELEASE_COMMIT=[0-9a-f]{40} ', '', previous)
    if not re.fullmatch(r'(?:/usr/bin/env DATA_PLATFORM_REALTIME_REPLICA_INDEX=1 )?'
                        r'/opt/data-platform/venv-realtime-core/bin/python -m realtime.runtime.role_service '
                        r'--role (l2-worker|bar-worker|raw-worker)', previous):
        raise ValueError('unexpected effective worker command; inspect before rollout')
    return (f'[Service]\nExecStart=\nExecStart=/usr/bin/env PYTHONPATH=/opt/data-platform/releases/{commit} '
            f'DATA_PLATFORM_REALTIME_RELEASE_COMMIT={commit} {previous}\n')
