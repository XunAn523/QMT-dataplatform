"""Create a daily handoff directory owned by the delivery-root owner."""
import os
from pathlib import Path
import re
import stat
import subprocess


def prepare_handoff(root, plan_sha256):
    """Prepare a new run before exposing its reference; never change old ownership."""
    root = Path(root)
    if not re.fullmatch(r'[0-9a-f]{64}', plan_sha256):
        raise ValueError('Invalid daily plan identity')
    if root.is_symlink() or not root.is_dir() or root.resolve(strict=True) != root:
        raise ValueError('Invalid daily delivery root')
    parent = root.stat()
    if parent.st_uid == 0:
        raise ValueError('Daily delivery root has no non-root owner')
    run = root / ('run_' + plan_sha256)
    if not run.exists() and not run.is_symlink():
        import pwd
        account = pwd.getpwuid(parent.st_uid)
        groups = os.getgrouplist(account.pw_name, parent.st_gid)
        # Create as the delivery user, avoiding a root-owned interval visible
        # to an already running producer and never chowning an existing path.
        result = subprocess.run(['/usr/bin/mkdir', '-m', '750', '--', str(run)],
                                user=parent.st_uid, group=parent.st_gid, extra_groups=groups,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=15)
        if result.returncode and not run.exists() and not run.is_symlink():
            raise ValueError('Could not create daily handoff directory')
    info = run.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != parent.st_uid
            or stat.S_IMODE(info.st_mode) & 0o700 != 0o700):
        raise ValueError('Daily handoff directory requires operator review')
    return run
