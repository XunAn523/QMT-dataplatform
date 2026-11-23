"""Fail-closed pressure admission. Never installed in the production hot path."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import stat
import subprocess
import threading
from zoneinfo import ZoneInfo

POLICY = Path('/etc/data-platform/realtime/pressure-policy.json')
INPUT = Path('/var/lib/data-platform/pressure-input')
UNIT = 'data-platform-pressure-sandbox.service'


class PressureDenied(RuntimeError):
    pass


def window_check(policy, now):
    local = now.astimezone(ZoneInfo('Asia/Shanghai'))
    minute = local.hour * 60 + local.minute
    # Deliberately includes weekends/holidays: no calendar dependency or override.
    if 9 * 60 <= minute < 15 * 60 + 35:
        raise PressureDenied('09:00-15:35 Asia/Shanghai: preparation and replay prohibited')
    expiry = datetime.fromisoformat(policy['expires_at'])
    if expiry.tzinfo is None or not 0 < (expiry - now).total_seconds() <= 86400:
        raise PressureDenied('isolated-host authorization expired or exceeds 24 hours')


def policy_check(policy, machine_id, now):
    if policy.get('mode') != 'isolated-test-host':
        raise PressureDenied('production host: sample preparation and replay disabled')
    if (not policy.get('production_machine_id') or
            machine_id == policy['production_machine_id'] or
            machine_id != policy.get('test_machine_id')):
        raise PressureDenied('independent test host identity not proven')
    window_check(policy, now)


def root_owned(path):
    # Check parents too, so a writable directory cannot replace a trusted policy.
    for item in (path, *path.parents):
        s = item.lstat()
        if stat.S_ISLNK(s.st_mode) or s.st_uid != 0 or s.st_mode & 0o022:
            raise PressureDenied('pressure policy must be root-owned and non-writable')


def resource_check(values):
    def finite(key, maximum):
        try:
            value = int(values[key])
        except (KeyError, ValueError):
            raise PressureDenied('missing finite resource limit: ' + key) from None
        if not 0 < value <= maximum:
            raise PressureDenied('unsafe resource limit: ' + key)
    for key, maximum in [('MemoryMax', 8 * 1024**3), ('TasksMax', 256),
                         ('CPUWeight', 10), ('IOWeight', 10)]:
        finite(key, maximum)
    if values.get('MemorySwapMax') != '0':
        raise PressureDenied('swap must be disabled')
    if values.get('KillMode') != 'control-group' or values.get('Restart') != 'no':
        raise PressureDenied('test cgroup must terminate completely without restart')
    if values.get('PrivateNetwork') != 'yes' or values.get('ProtectSystem') != 'strict':
        raise PressureDenied('private network and read-only filesystem required')
    if values.get('RuntimeMaxUSec') != '20min':
        raise PressureDenied('20-minute systemd hard runtime limit required')


def admission(archive_root):
    if os.name != 'posix' or not Path('/proc/self/cgroup').exists():
        raise PressureDenied('pressure execution requires an approved Linux sandbox')
    root_owned(POLICY)
    policy = json.loads(POLICY.read_text())
    policy_check(policy, Path('/etc/machine-id').read_text().strip(), datetime.now(timezone.utc))
    if os.geteuid() == 0:
        raise PressureDenied('replay must not run as root')
    cgroup = Path('/proc/self/cgroup').read_text().strip()
    if not cgroup.startswith('0::/') or not cgroup.endswith('/' + UNIT):
        raise PressureDenied('dedicated cgroup v2 sandbox service required')
    group = Path('/sys/fs/cgroup') / cgroup[3:].lstrip('/')
    quota, period = (group / 'cpu.max').read_text().split()
    if quota == 'max' or not 0 < int(quota) / int(period) <= 8:
        raise PressureDenied('CPU quota must not exceed eight CPUs')
    values = dict(line.split('=', 1) for line in subprocess.check_output(
        ['systemctl', 'show', UNIT, '--property=MemoryMax,MemorySwapMax,TasksMax,CPUWeight,IOWeight,KillMode,Restart,PrivateNetwork,ProtectSystem,RuntimeMaxUSec'],
        text=True, timeout=2).splitlines() if '=' in line)
    resource_check(values)
    if os.stat('/proc/self/ns/net').st_ino == os.stat('/proc/1/ns/net').st_ino:
        raise PressureDenied('host network namespace is forbidden')
    root = archive_root.resolve(strict=True)
    if not root.is_relative_to(INPUT) or not os.statvfs(root).f_flag & os.ST_RDONLY:
        raise PressureDenied('input must be an offline copy in the read-only pressure-input mount')
    return policy


class PressureGuard:
    """Watchdog failure exits MainPID; mandatory KillMode kills only test children.

    Production admission is always denied, even after close. This watchdog is
    defense in depth on the independent test host, NOT a zero-impact claim for
    co-located stress. It never queries or modifies production services.
    """
    def __init__(self, archive_root, *, abort=None):
        self.archive_root = archive_root
        self.abort = abort or (lambda: os._exit(78))
        self.stop = threading.Event()
        self.thread = None

    def __enter__(self):
        admission(self.archive_root)
        self.thread = threading.Thread(target=self.watch, daemon=True)
        self.thread.start()
        return self

    def watch(self):
        while not self.stop.wait(1):
            try:
                admission(self.archive_root)
            except Exception:
                # No exception payload: paths/config must not leak secrets.
                os.write(2, b'PRESSURE_ABORT: safety admission revoked; stopping test cgroup\n')
                self.abort()
                return

    def __exit__(self, *_):
        self.stop.set()
        if self.thread is not None:
            self.thread.join(timeout=4)
