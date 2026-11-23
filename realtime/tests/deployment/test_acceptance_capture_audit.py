import hashlib
import json

import pytest

from scripts.verify import audit_acceptance_capture as tool


def package(tmp_path,frames):
    capture=tmp_path/'capture';capture.mkdir()
    wire=bytearray();rows=[]
    for run_id,payload in frames:
        data=json.dumps(payload).encode()
        rows.append(dict(run_id=run_id,route='l2-book',recv_at='2026-10-12T14:00:00+08:00',
                         wire_type='text',wire_length_bytes=len(data),wire_sha256=hashlib.sha256(data).hexdigest(),
                         wire_ref=dict(shard='wire_l2-book-001.bin',offset=len(wire),length=len(data))))
        wire.extend(data)
    (capture/'wire_l2-book-001.bin').write_bytes(wire)
    (capture/'index_l2-book-001.jsonl').write_text(''.join(json.dumps(r)+'\n' for r in rows))
    return tmp_path


def l2(seq=1,price=10):
    return dict(event_type='l2.book',payload=dict(source_id='qmt',symbol='688008.SH',
        source_session_id='s',source_generation=169,trigger_event_id='t',
        input_feed_sequences={'l2_quote':3,'l2_order':4,'l2_transaction':5},
        book_sequence=seq,quality='PARTIAL',bids=[[price,100]]))


def test_mixed_runs_fail_aggregate_but_retain_separate_statistics(tmp_path):
    p=package(tmp_path,[('morning',l2()),('afternoon',l2(173))])
    r=tool.audit(p)
    assert r['integrity']=='PASS' and not r['aggregate_usable']
    assert r['reason']=='mixed_run_ids' and r['market_acceptance']=='UNVERIFIED'
    assert all(v['frames']==1 for v in r['runs'].values())


def test_local_counter_only_duplicates_removed_by_normalization(tmp_path):
    r=tool.audit(package(tmp_path,[('r',l2()),('r',l2(173))]))['runs']['r']
    assert r['l2_unique_after_sequence_normalization']==1
    assert r['l2_repeated_trigger_groups']==1
    assert r['l2_repeated_trigger_state_conflicts']==0


def test_real_state_conflict_is_not_deduplicated(tmp_path):
    r=tool.audit(package(tmp_path,[('r',l2()),('r',l2(173,11))]))['runs']['r']
    assert r['l2_unique_after_sequence_normalization']==2
    assert r['l2_repeated_trigger_state_conflicts']==1


def test_final_due_is_not_arrival_sla(tmp_path):
    frame=dict(event_type='bar.final',published_at_utc_ns=131,payload=dict(
        bar_end_ns=100,allowed_lateness_ns=30,lineage_sequence_end=5,
        lineage_current_generation_sequence_end=5,lineage_generation_end=169))
    r=tool.audit(package(tmp_path,[('r',frame)]))['runs']['r']
    assert r['final_delay_ns_range']==[31,31]
    assert r['final_after_due_ns_range']==[1,1]
    assert r['bar_lineage_present']==1


def test_wire_corruption_fails_closed(tmp_path):
    p=package(tmp_path,[('r',l2())]);(p/'capture/wire_l2-book-001.bin').write_bytes(b'broken')
    with pytest.raises(tool.EvidenceError,match='wire_hash_mismatch'):tool.audit(p)


@pytest.mark.parametrize('name',['../secret','/tmp/secret','C:/secret','wire_../x.bin'])
def test_shard_paths_cannot_escape(tmp_path,name):
    with pytest.raises(tool.EvidenceError):tool.safe_shard(tmp_path,name)


def test_explicit_row_budget(tmp_path,monkeypatch):
    p=package(tmp_path,[('r',l2()),('r',l2())]);monkeypatch.setattr(tool,'MAX_ROWS',1)
    with pytest.raises(tool.EvidenceError,match='index_budget_exceeded'):tool.audit(p)


def test_missing_feed_identity_not_fabricated(tmp_path):
    frame=l2();frame['payload'].pop('input_feed_sequences')
    r=tool.audit(package(tmp_path,[('r',frame)]))['runs']['r']
    assert r['l2_identity_missing']==1
    assert r['l2_unique_after_sequence_normalization']==0
