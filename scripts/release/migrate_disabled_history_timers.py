"""Narrow, rollbackable migration of an approved disabled history-timer group.

No timer/service is stopped, started, enabled or disabled here. All unrelated
sealed fingerprints must match; no whole-platform baseline refresh is allowed.
"""
from copy import deepcopy
from datetime import datetime,timezone
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile

from scripts.verify import verify_legacy_platform_guard as guard
from scripts.release.migrate_transient_legacy_guard import _allowed_inactive

TARGETS=frozenset(('qmt-trade-records-watchdog.timer','qmt-trade-records.timer'))
DAILY_PIPELINE=frozenset(('qmt-daily-pipeline.timer',))


def stable(document,volatile,targets=TARGETS):
    value=guard._comparable(document,volatile_paths=volatile)
    value.pop('spec_sha256')
    value['units']=[u for u in value['units'] if u['name'] not in targets]
    return value


def replace(path,payload,details):
    with tempfile.NamedTemporaryFile(dir=path.parent,delete=False) as stream:
        stream.write(payload);stream.flush();os.fsync(stream.fileno());temporary=Path(stream.name)
    try:
        os.chown(temporary,details.st_uid,details.st_gid)
        os.chmod(temporary,stat.S_IMODE(details.st_mode));os.replace(temporary,path)
        if os.name=='posix':
            fd=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(fd)
            finally:os.close(fd)
    finally:temporary.unlink(missing_ok=True)


def migrate(spec_path,baseline_path,backup_root,*,dry_run=True,run=guard._default_run,allowed=None,on_preview=None,targets=TARGETS):
    if targets not in (TARGETS,DAILY_PIPELINE):raise RuntimeError('unapproved historical timer target group')
    if os.geteuid()!=0:raise RuntimeError('guard migration requires root')
    for path in (spec_path,baseline_path,backup_root):
        if path.is_symlink() or any(p.is_symlink() for p in path.parents):raise RuntimeError('symlink rejected')
    guard._verify_sidecar(baseline_path)
    sidecar=baseline_path.with_suffix(baseline_path.suffix+'.sha256')
    originals=[p.read_bytes() for p in (spec_path,baseline_path,sidecar)]
    spec=guard._load_spec(spec_path);baseline=json.loads(originals[1])
    if baseline['spec_sha256']!=sha256(originals[0]).hexdigest():raise RuntimeError('unsealed spec change')
    entries=[e for e in spec['units'] if isinstance(e,dict) and e.get('name') in targets]
    old=[u for u in baseline['units'] if u.get('name') in targets]
    if len(entries)!=len(targets) or {e['name'] for e in entries}!=targets or len(old)!=len(targets):
        raise RuntimeError('exact approved historical timer targets required')
    allowed=_allowed_inactive() if allowed is None else allowed
    if all(e['comparison']=='timer-disabled' for e in entries):
        guard.verify(spec_path,baseline_path,run=run,allow_inactive_units=tuple(sorted(allowed)))
        return None
    if not all(e['comparison']=='timer-active' for e in entries) or not all(u.get('comparison')=='timer-active' for u in old):
        raise RuntimeError('mixed or unsupported historical contracts')
    next_spec=deepcopy(spec)
    for entry in next_spec['units']:
        if isinstance(entry,dict) and entry.get('name') in targets:entry['comparison']='timer-disabled'
    volatile=frozenset(str(e['path']) for e in spec['protected_paths'] if isinstance(e,dict) and e.get('identity')=='volatile')
    with tempfile.TemporaryDirectory(prefix='daily-memory-guard-review-') as directory:
        shadow_spec=Path(directory)/spec_path.name
        shadow_spec.write_text(json.dumps(next_spec,ensure_ascii=False,indent=2,sort_keys=True)+'\n',encoding='utf8')
        candidate=guard.capture(shadow_spec,run=run,allowed_inactive_units=allowed)
        if stable(baseline,volatile,targets)!=stable(candidate,volatile,targets):
            raise RuntimeError('retained platform changed beyond the approved historical timers')
        # Preserve every old object byte-for-byte in the logical baseline except
        # these two timer entries and the corresponding spec content digest.
        next_baseline=deepcopy(baseline);next_baseline['spec_sha256']=candidate['spec_sha256']
        target_values={u['name']:u for u in candidate['units'] if u['name'] in targets}
        next_baseline['units']=[target_values.get(u['name'],u) for u in next_baseline['units']]
        shadow_baseline=Path(directory)/baseline_path.name
        guard._write_evidence(shadow_baseline,next_baseline)
        guard.verify(shadow_spec,shadow_baseline,run=run,allow_inactive_units=tuple(sorted(allowed)))
        if on_preview is not None:on_preview(dict(spec=shadow_spec.read_bytes(),baseline=shadow_baseline.read_bytes(),
            sidecar=(sha256(shadow_baseline.read_bytes()).hexdigest()+'  '+baseline_path.name+'\n').encode()))
        if dry_run:return None
        backup_root.mkdir(parents=True,exist_ok=True,mode=0o700)
        backup=backup_root/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S.%fZ')
        backup.mkdir(mode=0o700)
        paths=(spec_path,baseline_path,sidecar);metadata=[p.stat() for p in paths]
        for p,name in zip(paths,('spec.json','baseline.json','baseline.json.sha256')):shutil.copy2(p,backup/name)
        next_payloads=[shadow_spec.read_bytes(),shadow_baseline.read_bytes(),
            (sha256(shadow_baseline.read_bytes()).hexdigest()+'  '+baseline_path.name+'\n').encode()]
        try:
            for p,body,details in zip(paths,next_payloads,metadata):replace(p,body,details)
            guard.verify(spec_path,baseline_path,run=run,allow_inactive_units=tuple(sorted(allowed)))
        except BaseException:
            for p,body,details in zip(paths,originals,metadata):replace(p,body,details)
            raise
        return backup


def main(argv=None):
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--execute',action='store_true')
    parser.add_argument('--daily-pipeline-only',action='store_true',help='Only migrate the already-disabled qmt-daily-pipeline.timer contract')
    args=parser.parse_args(argv)
    backup=migrate(Path('/etc/data-platform/realtime/legacy-platform.json'),
        Path('/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json'),
        Path('/var/lib/data-platform/realtime/deployment/legacy-guard-baseline-history'),dry_run=not args.execute,
        targets=DAILY_PIPELINE if args.daily_pipeline_only else TARGETS)
    print(json.dumps(dict(status='PASS',mode='APPLIED' if args.execute else 'DRY_RUN',backup=str(backup) if backup else None)))


if __name__=='__main__':main()
