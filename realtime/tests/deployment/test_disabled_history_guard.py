from pathlib import Path
import json
from types import SimpleNamespace
import pytest

from scripts.verify import verify_legacy_platform_guard as guard
from scripts.release import migrate_disabled_history_timers as migration


def setup(tmp_path,monkeypatch,targets=migration.TARGETS):
    paths=[tmp_path/str(i) for i in range(5)]
    for path in paths:path.write_text('keep')
    spec=tmp_path/'spec.json';baseline=tmp_path/'baseline.json'
    spec.write_text(json.dumps(dict(version=guard.VERSION,
        protected_paths=[dict(path=str(path),kind='file',sha256=True) for path in paths],
        units=['keep.service']+[dict(name=unit,comparison='timer-active') for unit in sorted(targets)],
        tcp_ports=[8086],health_urls=[])))
    state=dict(disabled=False,config='same',legacy_active=True)
    def run(args):
        if args[:2]==('systemctl','cat'):
            return SimpleNamespace(returncode=0,stdout='[Unit]\n'+args[2]+state['config'],stderr='')
        if args[0]=='systemctl':
            target=args[2] in targets
            active=not state['disabled'] if target else state['legacy_active']
            body=dict(LoadState='loaded',ActiveState='active' if active else 'inactive',
                SubState='waiting' if active and target else 'running' if active else 'dead',
                UnitFileState='disabled' if target and state['disabled'] else 'enabled',
                MainPID='0' if target else '42',NRestarts='0',FragmentPath='/etc/systemd/system/'+args[2],
                ExecMainStartTimestampMonotonic='100',Result='success')
            if target and state.get('pid_omitted'):
                body.pop('MainPID');body.pop('NRestarts')
            return SimpleNamespace(returncode=0,stdout='\n'.join(k+'='+v for k,v in body.items()),stderr='')
        if args[:3]==('ss','-H','-lntp'):
            return SimpleNamespace(returncode=0,stdout='LISTEN 0 128 127.0.0.1:8086 0.0.0.0:* users:(("keep",pid=42,fd=3))',stderr='')
        return SimpleNamespace(returncode=0,stdout='',stderr='')
    guard._write_evidence(baseline,guard.capture(spec,run=run))
    state['disabled']=True
    monkeypatch.setattr(migration.os,'geteuid',lambda:0,raising=False)
    monkeypatch.setattr(migration.os,'chown',lambda *a:None,raising=False)
    return spec,baseline,state,run,paths


def test_disabled_timers_migrate_narrowly_without_starting_history_tasks(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch)
    original=(spec.read_bytes(),baseline.read_bytes())
    assert migration.migrate(spec,baseline,tmp_path/'backup',dry_run=True,run=run,allowed=frozenset()) is None
    assert (spec.read_bytes(),baseline.read_bytes())==original and not (tmp_path/'backup').exists()
    backup=migration.migrate(spec,baseline,tmp_path/'backup',dry_run=False,run=run,allowed=frozenset())
    assert backup and (backup/'spec.json').read_bytes()==original[0]
    current=guard.verify(spec,baseline,run=run)
    assert all(v['comparison']=='timer-disabled' for v in current['units'] if v['name'] in migration.TARGETS)
    assert all(path.read_text()=='keep' for path in paths)
    assert migration.migrate(spec,baseline,tmp_path/'backup',dry_run=False,run=run,allowed=frozenset()) is None
    state['disabled']=False
    with pytest.raises(guard.LegacyPlatformGuardError,match='disabled'):guard.verify(spec,baseline,run=run)


def test_no_unrelated_drift_is_rebaselined(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch)
    original=baseline.read_bytes();paths[0].write_text('changed')
    with pytest.raises(RuntimeError,match='beyond'):
        migration.migrate(spec,baseline,tmp_path/'backup',dry_run=True,run=run,allowed=frozenset())
    assert baseline.read_bytes()==original and not (tmp_path/'backup').exists()


def test_disabled_unit_and_trigger_definitions_still_have_fingerprints(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch)
    migration.migrate(spec,baseline,tmp_path/'backup',dry_run=False,run=run,allowed=frozenset())
    state['config']='changed'
    with pytest.raises(guard.LegacyPlatformGuardError,match='differs'):guard.verify(spec,baseline,run=run)


def test_real_timer_can_omit_service_only_mainpid_and_nrestarts_properties(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch)
    state['pid_omitted']=True
    migration.migrate(spec,baseline,tmp_path/'backup',dry_run=False,run=run,allowed=frozenset())
    current=guard.verify(spec,baseline,run=run)
    assert all(v['MainPID']=='' for v in current['units'] if v['name'] in migration.TARGETS)


def test_cannot_apply_disabled_contract_to_any_source_or_other_timer():
    for name in ('qmt-trade-records.service','data-platform-realtime-qmt-source.service','other.timer'):
        with pytest.raises(guard.LegacyPlatformGuardError,match='disabled'):
            guard._unit_contract(dict(name=name,comparison='timer-disabled'))


@pytest.mark.parametrize('targets',[migration.TARGETS,frozenset(('qmt-daily-pipeline.timer',))])
def test_failed_postmigration_verification_restores_exact_originals(tmp_path,monkeypatch,targets):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch,targets)
    sidecar=baseline.with_suffix('.json.sha256')
    original=[p.read_bytes() for p in (spec,baseline,sidecar)]
    verify=guard.verify
    def fail_real(spec_path,*args,**kwargs):
        if spec_path==spec:raise RuntimeError('forced postcheck failure')
        return verify(spec_path,*args,**kwargs)
    monkeypatch.setattr(guard,'verify',fail_real)
    with pytest.raises(RuntimeError,match='forced'):
        migration.migrate(spec,baseline,tmp_path/'backup',dry_run=False,run=run,allowed=frozenset(),targets=targets)
    assert original==[p.read_bytes() for p in (spec,baseline,sidecar)]


PIPELINE=frozenset(('qmt-daily-pipeline.timer',))


def test_disabled_daily_pipeline_migrates_only_its_contract_and_never_starts_history(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch,PIPELINE)
    original=(spec.read_bytes(),baseline.read_bytes())
    commands=[]
    def observed(args):
        commands.append(args)
        return run(args)
    assert migration.migrate(spec,baseline,tmp_path/'backup',targets=PIPELINE,
        dry_run=True,run=observed,allowed=frozenset()) is None
    assert (spec.read_bytes(),baseline.read_bytes())==original
    backup=migration.migrate(spec,baseline,tmp_path/'backup',targets=PIPELINE,
        dry_run=False,run=observed,allowed=frozenset())
    assert backup and (backup/'baseline.json').read_bytes()==original[1]
    current=guard.verify(spec,baseline,run=observed)
    timer=next(v for v in current['units'] if v['name']=='qmt-daily-pipeline.timer')
    assert timer['comparison']=='timer-disabled'
    assert set(timer['definition_sha256'])=={'qmt-daily-pipeline.timer','qmt-daily-pipeline.service'}
    assert all(command[1] in ('show','cat') for command in commands if command[0]=='systemctl')
    assert all(path.read_text()=='keep' for path in paths)
    state['disabled']=False
    with pytest.raises(guard.LegacyPlatformGuardError,match='disabled'):
        guard.verify(spec,baseline,run=observed)


def test_daily_pipeline_guard_does_not_approve_other_drift_or_arbitrary_targets(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch,PIPELINE)
    original=baseline.read_bytes();paths[0].write_text('unapproved')
    with pytest.raises(RuntimeError,match='beyond'):
        migration.migrate(spec,baseline,tmp_path/'backup',targets=PIPELINE,
            dry_run=False,run=run,allowed=frozenset())
    assert baseline.read_bytes()==original and not (tmp_path/'backup').exists()
    with pytest.raises(RuntimeError,match='target'):
        migration.migrate(spec,baseline,tmp_path/'backup',targets=frozenset(('other.timer',)),
            run=run,allowed=frozenset())


def test_pipeline_contract_still_detects_timer_or_trigger_definition_changes(tmp_path,monkeypatch):
    spec,baseline,state,run,paths=setup(tmp_path,monkeypatch,PIPELINE)
    migration.migrate(spec,baseline,tmp_path/'backup',targets=PIPELINE,dry_run=False,run=run,allowed=frozenset())
    state['config']='changed'
    with pytest.raises(guard.LegacyPlatformGuardError,match='differs'):
        guard.verify(spec,baseline,run=run)
