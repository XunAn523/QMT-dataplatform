from realtime.maintenance.wal_reclamation_progress import progress
import json,hashlib,os,sys
from pathlib import Path
from types import SimpleNamespace
import pytest


def test_newly_eligible_never_inherits_ledger_mtime():
    row=progress({'a':{'bytes':4}},None,mono_ns=73019_000_000_000,boot_id='boot')
    assert row['oldest_wait_seconds']==0 and row['observation_initialized']


def test_same_segment_stalls_after_900_seconds_even_when_new_one_arrives():
    first=progress({'a':{'bytes':4}},None,mono_ns=1,boot_id='boot')
    later=progress({'a':{'bytes':4},'b':{'bytes':5}},first,mono_ns=901_000_000_001,boot_id='boot')
    assert later['oldest_wait_seconds']==901 and later['pending_bytes']==9


def test_partial_progress_preserves_other_segment_wait():
    first=progress({'a':{'bytes':4},'b':{'bytes':5}},None,mono_ns=1,boot_id='boot')
    later=progress({'b':{'bytes':5}},first,mono_ns=901_000_000_001,boot_id='boot')
    assert later['oldest_wait_seconds']==901 and later['progressed_segments']==1


def test_boot_change_old_schema_and_empty_candidate_are_explicit():
    first=progress({'a':{'bytes':4}},{'boot_id':'old'},mono_ns=1,boot_id='new')
    assert first['observation_initialized']
    assert progress({},first,mono_ns=2,boot_id='new')['oldest_wait_seconds']==0


def test_regressed_clock_reinitializes_only_invalid_window():
    first=progress({'a':{'bytes':4}},None,mono_ns=100,boot_id='boot')
    assert progress({'a':{'bytes':4}},first,mono_ns=99,boot_id='boot')['oldest_wait_seconds']==0


@pytest.mark.parametrize('covered,valid_manifest',[(True,True),(False,True),(True,False)])
def test_real_snapshot_new_seal_does_not_reuse_old_ledger_age(tmp_path,monkeypatch,covered,valid_manifest):
    from scripts.verify import monitor_realtime_production as m
    if os.name=='nt':monkeypatch.setitem(sys.modules,'fcntl',SimpleNamespace(flock=lambda *a:None,LOCK_SH=1,LOCK_UN=2))
    original=Path.read_text
    monkeypatch.setattr(Path,'read_text',lambda self,*a,**kw:'boot' if str(self).replace('\\','/')=='/proc/sys/kernel/random/boot_id' else original(self,*a,**kw))
    wal=tmp_path/'wal';archive=tmp_path/'archive';offset=tmp_path/'offset'
    wal.mkdir();archive.mkdir();offset.mkdir();(wal/'.reclamation.lock').touch()
    ledger=wal/'reclaimed-segments.json';ledger.write_text(json.dumps(dict(segments=[])))
    os.utime(ledger,(1,1))
    segment=wal/'s1'/'quote'/'raw.wal.jsonl';segment.parent.mkdir(parents=True)
    segment.write_text(json.dumps(dict(journal_sequence=1))+'\n')
    (segment.parent.parent/'.identity-sealed.json').write_text('{}')
    (archive/'archive-watermark.json').write_text(json.dumps(dict(contiguous_journal_sequence=1 if covered else 0)))
    (offset/'derived-offset.json').write_text(json.dumps(dict(journal_sequence=1)))
    relative=segment.relative_to(wal).as_posix();key=hashlib.sha256(relative.encode()).hexdigest()
    directory=archive/'segments'/key;directory.mkdir(parents=True)
    body=dict(archive_id=key,wal_relative_path=relative,journal_sequences=[1],record_count=1)
    checksum=hashlib.sha256(json.dumps(body,sort_keys=True,separators=(',',':')).encode()).hexdigest()
    (directory/'manifest.json').write_text(json.dumps(dict(body,manifest_sha256=checksum if valid_manifest else 'bad')))
    now=[1];monkeypatch.setattr(m.time,'monotonic_ns',lambda:now[0])
    first=m._wal_snapshot(wal,archive,offset)
    assert first['reclamation_age_seconds']==0 and first['legacy_ledger_age_seconds']>900
    assert first['reclaimable_segments']==int(covered and valid_manifest)
    assert first['reclamation_unverified_segments']==int(covered and not valid_manifest)
    now[0]=901_000_000_001
    second=m._wal_snapshot(wal,archive,offset,previous=first['reclamation_window'])
    assert second['reclamation_age_seconds']==(901 if covered and valid_manifest else 0)
