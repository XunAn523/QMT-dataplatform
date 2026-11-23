from copy import deepcopy
from types import SimpleNamespace
import pytest
from scripts.verify import verify_legacy_platform_guard as guard


def document():
    return dict(version=guard.VERSION,spec_sha256='a'*64,protected_paths=[dict(path='/legacy/config',kind='file',
        device=1,inode=20,uid=0,gid=0,mode=0o644,sha256='b'*64,size=10,filesystem_uuid='uuid-1234')],
        units=[],listeners={},health=[])


def test_uuid_comparison_ignores_kernel_device_number_only():
    before=document();after=deepcopy(before);after['protected_paths'][0]['device']=2
    paths=frozenset({'/legacy/config'})
    assert guard._comparable(before,filesystem_paths=paths)==guard._comparable(after,filesystem_paths=paths)
    assert guard._comparable(before)!=guard._comparable(after)  # legacy exact remains strict
    for field,value in (('inode',21),('sha256','c'*64),('uid',1),('mode',0o777),('filesystem_uuid','other-uuid')):
        changed=deepcopy(after);changed['protected_paths'][0][field]=value
        assert guard._comparable(before,filesystem_paths=paths)!=guard._comparable(changed,filesystem_paths=paths)


def test_uuid_mode_requires_content_or_git_identity_and_nonempty_uuid(tmp_path):
    path=tmp_path/'config';path.write_text('stable')
    calls=[]
    def run(command):
        calls.append(command);return SimpleNamespace(returncode=0,stdout='uuid-1234\n')
    entry=dict(path=str(path),kind='file',sha256=True,identity='filesystem-uuid')
    value=guard._protected_path(entry,run)
    assert value['filesystem_uuid']=='uuid-1234' and value['inode']==path.stat().st_ino
    assert calls[0][0]=='findmnt'
    with pytest.raises(guard.LegacyPlatformGuardError):guard._protected_path(dict(entry,sha256=False),run)
    with pytest.raises(guard.LegacyPlatformGuardError):guard._protected_path(entry,lambda _:SimpleNamespace(returncode=0,stdout='\n'))


def test_baseline_without_uuid_cannot_silently_adopt_new_device():
    before=document();after=deepcopy(before);del before['protected_paths'][0]['filesystem_uuid']
    after['protected_paths'][0]['device']=2
    paths=frozenset({'/legacy/config'})
    assert guard._comparable(before,filesystem_paths=paths)!=guard._comparable(after,filesystem_paths=paths)


def test_explicit_migration_accepts_only_device_uuid_and_spec_identity():
    from realtime.maintenance.hot_only_recovery import validate_filesystem_migration
    before=document();del before['protected_paths'][0]['filesystem_uuid']
    after=document();after['protected_paths'][0]['device']=2;after['spec_sha256']='c'*64
    validate_filesystem_migration(before,after,{'/legacy/config'})
    for key,value in (('inode',21),('sha256','d'*64),('mode',0o777)):
        changed=deepcopy(after);changed['protected_paths'][0][key]=value
        with pytest.raises(RuntimeError):validate_filesystem_migration(before,changed,{'/legacy/config'})
    changed=deepcopy(after);changed['health']=[dict(status=503)]
    with pytest.raises(RuntimeError):validate_filesystem_migration(before,changed,{'/legacy/config'})
    with pytest.raises(RuntimeError):validate_filesystem_migration(before,after,{'/other/path'})
