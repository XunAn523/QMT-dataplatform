from copy import deepcopy
from pathlib import Path
import os
from types import SimpleNamespace
import pytest

from deploy.realtime.linux import install_daily_qmt_memory as installer
from realtime.maintenance.daily_qmt_backend import release_of
from realtime.maintenance.daily_qmt_memory import DailyRecycleBlocked,SOURCE,DATACENTER

ROOT=Path(__file__).resolve().parents[3]


def test_policy_preserves_snapshot_and_binds_all_40_components(monkeypatch):
    states={unit:dict(MainPID=str(i+1),NRestarts='0',ExecMainStartTimestampMonotonic='123',
        ActiveState='active',release=None,pythonpath='/opt/data-platform/releases/'+'a'*40,unit_sha256='b'*64)
        for i,unit in enumerate([SOURCE,DATACENTER]+['retained-'+str(i) for i in range(38)])}
    snapshot=dict(states=states,split_states={},boot_id='boot',calendar_file_sha256='c'*64,
        split_config_sha256='d'*64,subscriptions=dict(l1=['600900.SH'],l2=['600900.SH']))
    original=deepcopy(snapshot)
    monkeypatch.setattr(installer,'read',lambda *args:b'{}')
    monkeypatch.setattr(installer,'configuration_hashes',lambda config:{k:'e'*64 for k in ('qmt_env_sha256','core_env_sha256','source_manifest_sha256','split_source_manifest_sha256')})
    policy=installer.prepare_policy(snapshot,'explicit user approval')
    assert snapshot==original and len(policy['bindings'])==40
    assert policy['bindings'][SOURCE]['release']=='a'*40 and policy['sdk_port']==58620
    assert policy['initial_generation'][DATACENTER]['MainPID']=='2'


def test_conflicting_loaded_release_is_never_approved():
    assert release_of(dict(release='a'*40,pythonpath='/opt/data-platform/releases/'+'b'*40)) is None
    assert release_of(dict(pythonpath='/opt/data-platform/releases/'+'a'*40))=='a'*40


def test_install_plan_contains_only_new_timer_wrapper_and_policy(monkeypatch):
    def read(path,limit=512*1024):
        return (ROOT/'deployment/systemd'/Path(path).name).read_bytes()
    monkeypatch.setattr(installer,'read',read)
    monkeypatch.setattr(installer,'run',lambda *a,**kw:pytest.fail('read-only plan must not run systemctl'))
    plan=installer.install(Path('/opt/data-platform/releases')/('a'*40),{'schema':'daily-qmt-memory.v1'})
    assert plan['mode']=='READ_ONLY_PLAN' and plan['source_or_datacenter_started'] is False
    assert len(plan['file_sha256'])==4
    assert not any('/'+unit in path for path in plan['file_sha256'] for unit in (SOURCE,DATACENTER))


@pytest.mark.skipif(os.name!='posix',reason='Linux root file ownership, O_NOFOLLOW and systemd installer adapter')
def test_failed_timer_install_restores_only_its_own_files_and_enablement(tmp_path,monkeypatch):
    paths={name:tmp_path/name for name in ('service','timer','wrapper','policy')}
    for key,path in paths.items():path.write_bytes(('old-'+key).encode())
    state=tmp_path/'state';state.mkdir(mode=0o700);(state/'installed.json').write_text('{}')
    monkeypatch.setattr(installer,'ROOT',state)
    monkeypatch.setattr(installer,'SERVICE',paths['service']);monkeypatch.setattr(installer,'TIMER',paths['timer'])
    monkeypatch.setattr(installer,'WRAPPER',paths['wrapper']);monkeypatch.setattr(installer,'POLICY',paths['policy'])
    monkeypatch.setattr(installer.os,'geteuid',lambda:0)
    monkeypatch.setattr(installer,'render_files',lambda *a:{p:('new-'+k).encode() for k,p in paths.items()})
    class Clock:
        @staticmethod
        def now(tz):
            from datetime import datetime
            return datetime.fromisoformat('2026-11-06T12:00:00+08:00')
    monkeypatch.setattr(installer,'datetime',Clock)
    calls=[]
    def command(*args,**kw):
        calls.append(args)
        if args[0]=='systemd-analyze':raise DailyRecycleBlocked('verification_failed')
        return ''
    monkeypatch.setattr(installer,'run',command)
    monkeypatch.setattr(installer.subprocess,'run',lambda args,**kw:SimpleNamespace(stdout=b'enabled\n' if 'is-enabled' in args else b'active\n',returncode=0))
    with pytest.raises(DailyRecycleBlocked,match='verification_failed'):
        installer.install(Path('/opt/data-platform/releases')/('a'*40),{},execute=True)
    assert all(path.read_bytes()==('old-'+key).encode() for key,path in paths.items())
    assert ('systemctl','enable',installer.UNIT+'.timer') in calls
    assert ('systemctl','start',installer.UNIT+'.timer') in calls
    assert not any(unit in args for args in calls for unit in (SOURCE,DATACENTER))
