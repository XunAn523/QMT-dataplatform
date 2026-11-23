"""A source unit's old WorkingDirectory must not shadow the new guard."""
import os
from pathlib import Path
import shlex
import subprocess
import sys
import pytest


def test_guard_import_is_pinned_even_from_an_older_source_release(tmp_path):
    from realtime.deployment.cold_retirement import render_module_wrapper
    old = tmp_path/'old-source-release';(old/'realtime').mkdir(parents=True)
    (old/'realtime/__init__.py').write_text('')
    (old/'realtime/deployment').mkdir()
    (old/'realtime/deployment/__init__.py').write_text('')
    root = Path(__file__).resolve().parents[3]
    env = dict(os.environ, PYTHONPATH=str(root), PYTHONNOUSERSITE='1')
    code = 'import realtime.deployment.cold_retirement'
    # Reproduce the production ExecStartPre failure with an old package in cwd.
    failed = subprocess.run([sys.executable,'-S','-c',code],cwd=old,env=env,capture_output=True,text=True)
    assert failed.returncode != 0 and 'cold_retirement' in failed.stderr
    wrapper = render_module_wrapper('a'*40, 'scripts.verify.guard_hot_only')
    args = shlex.split(wrapper.splitlines()[-1])
    pos = args.index('/opt/data-platform/venv-realtime-core/bin/python')
    flags = args[pos+1:args.index('-m')]
    succeeded = subprocess.run([sys.executable,'-S',*flags,'-c',code],cwd=old,env=env,capture_output=True,text=True)
    assert succeeded.returncode == 0, succeeded.stderr


def test_only_fixed_release_and_known_maintenance_modules_are_rendered():
    from realtime.deployment.cold_retirement import render_module_wrapper
    assert '--execute' in render_module_wrapper('a'*40,'realtime.maintenance.daily_qmt_backend')
    assert '--execute' not in render_module_wrapper('a'*40,'scripts.verify.guard_hot_only')
    for commit,module in [('dev','scripts.verify.guard_hot_only'),('a'*40,'other.module')]:
        with pytest.raises(ValueError):render_module_wrapper(commit,module)
