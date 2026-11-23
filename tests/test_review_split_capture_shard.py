"""Sealed-shard classification must preserve evidence and remain offline."""
import base64
import gzip
import hashlib
import json

import pytest

from scripts.verify import review_split_capture_shard as reviewer


LIMITS = ['PRICE_GRID_UNVERIFIED', 'UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED',
          'increment_contract_unverified', 'snapshot_cut_unproven']


def package(tmp_path, *, bad_wire_hash=False, control=False):
    root = tmp_path/'capture-run'
    root.mkdir()
    symbols = [f'{600001+i:06d}.SH' for i in range(15)]
    p = dict(schema='split-market-acceptance.v1', timezone='Asia/Shanghai', trade_date='2026-11-19',
        production_commit='a'*40, runtime_config_sha256='b'*64, calendar_sha256='c'*64,
        approval_reference='offline fixture only', subscriptions=dict(l1=symbols, l2=symbols),
        probe_symbol=symbols[0], components={f'unit-{i}.service':'a'*40 for i in range(40)},
        limits=dict(max_connections=4, max_bytes=4*1024**3, min_free_bytes=5*1024**3,
                    shard_bytes=64*1024**2, shard_seconds=300, reconnects=3))
    profile = tmp_path/'profile.json'
    body = json.dumps(p).encode()
    profile.write_bytes(body)
    (root/'started.json').write_text(json.dumps(dict(run_id=root.name,
        profile_sha256=hashlib.sha256(body).hexdigest())), encoding='utf8')
    events = [dict(event_type='l2.book', payload=dict(symbol=symbols[0], quality='PARTIAL',
        quality_reasons=LIMITS+extra, bids=[], asks=[], source_time_ns=when,
        source_session_id='session',source_generation=1,book_sequence=1,sdk_received_time_ns=None,
        trigger_sdk_received_time_ns=1795051801000000000,
        trigger_source_time_ns=1795051800000000000)) for when, extra in (
            (None, ['BOOK_SOURCE_TIME_UNVERIFIED']), (1795051800000000000, []))]
    if control:
        events[0]=dict(event_type='control.resync_required',payload=dict(reason='consumer_queue_full'))
    rows = []
    for index, event in enumerate(events):
        wire = json.dumps(event).encode()
        rows.append(dict(kind='frame', capture_shard=1, byte_offset=index*100, index=index,
            route='/ws/l2-book', recv_wall_ns=1795051801000000000+index,
            wire_type='text', wire_length=len(wire), frame_b64=base64.b64encode(wire).decode(),
            sha256='0'*64 if bad_wire_hash else hashlib.sha256(wire).hexdigest()))
    logical = b''.join(json.dumps(row).encode()+b'\n' for row in rows)
    capture = gzip.compress(logical, mtime=0)
    (root/'capture-0001.jsonl.gz').write_bytes(capture)
    (root/'manifest.jsonl').write_text(json.dumps(dict(shard=1, bytes=len(capture),
        logical_bytes=len(logical), compression='gzip', sha256=hashlib.sha256(capture).hexdigest()))+'\n', encoding='utf8')
    return root, profile


def test_verified_sealed_shard_separates_time_unknown_and_partial_proof_limits(tmp_path):
    root, profile = package(tmp_path)
    before = {path.name:path.read_bytes() for path in root.iterdir()}
    result = reviewer.review_shard(root, profile, 1)
    assert result['integrity'] == 'HASHES_VERIFIED'
    assert result['counts'] == {'/ws/l2-book:time_unverified_business':1, '/ws/l2-book:business':1}
    assert result['book_quality'] == {'PARTIAL':2}
    assert result['book_assessments'] == {'MIXED_LIMITATIONS':1, 'CONTRACT_LIMITED':1}
    assert result['quality_reasons']['snapshot_cut_unproven'] == 2
    assert result['quality_reasons']['BOOK_SOURCE_TIME_UNVERIFIED'] == 1
    assert result['market_acceptance'] == 'UNVERIFIED' and result['g00_unlocked'] is False
    assert result['book_generation']=={'PASS':2}
    assert result['book_generation_acceptance']=='PASS'
    assert result['book_market_verification_required'] is False
    assert result['l2_acceptance']=='PENDING_LATENCY'
    assert result['example_locations']['MIXED_LIMITATIONS']['frame_index'] == 0
    assert before == {path.name:path.read_bytes() for path in root.iterdir()}


@pytest.mark.parametrize('tamper', ['wire', 'shard', 'profile', 'run', 'unsealed', 'logical'])
def test_integrity_and_same_run_profile_are_required(tmp_path, tamper):
    root, profile = package(tmp_path, bad_wire_hash=tamper=='wire')
    if tamper == 'shard':
        with (root/'capture-0001.jsonl.gz').open('ab') as stream:
            stream.write(b'x')
    elif tamper == 'profile':
        profile.write_bytes(profile.read_bytes()+b' ')
    elif tamper == 'run':
        path = root/'started.json'; value=json.loads(path.read_bytes())
        value['run_id']='another-run'; path.write_text(json.dumps(value), encoding='utf8')
    elif tamper == 'unsealed':
        (root/'manifest.jsonl').write_text('', encoding='utf8')
    elif tamper == 'logical':
        path=root/'manifest.jsonl';value=json.loads(path.read_bytes())
        value['logical_bytes']+=1;path.write_text(json.dumps(value)+'\n', encoding='utf8')
    with pytest.raises(reviewer.EvidenceError):
        reviewer.review_shard(root, profile, 1)


def test_expanded_data_is_bounded_even_when_compressed_bytes_are_small(tmp_path, monkeypatch):
    root, profile = package(tmp_path)
    monkeypatch.setattr(reviewer, 'MAX_LOGICAL', 1)
    with pytest.raises(reviewer.EvidenceError, match='expanded_shard_budget'):
        reviewer.review_shard(root, profile, 1)


def test_server_control_is_retained_as_a_contract_failure_instead_of_aborting_review(tmp_path):
    root, profile = package(tmp_path, control=True)
    result=reviewer.review_shard(root,profile,1)
    assert result['contract_failure_frames']==1
    assert result['counts']['/ws/l2-book:contract_failure']==1
    assert result['book_generation_acceptance']=='FAIL'


@pytest.mark.parametrize('name', ['started.json', 'manifest.jsonl'])
def test_non_object_metadata_is_a_reported_integrity_failure(tmp_path, name):
    root, profile = package(tmp_path)
    (root/name).write_text('[]\n', encoding='utf8')
    args=['--capture-root',str(root),'--profile',str(profile),'--shard','1',
          '--output',str(tmp_path/'failed-review.json')]
    assert reviewer.main(args) == 2
    assert not (tmp_path/'failed-review.json').exists()


def test_cli_creates_a_separate_report_and_refuses_to_replace_it(tmp_path):
    root, profile = package(tmp_path)
    output=tmp_path/'review.json'
    args=['--capture-root',str(root),'--profile',str(profile),'--shard','1','--output',str(output)]
    assert reviewer.main(args) == 0
    body=output.read_bytes()
    assert reviewer.main(args) == 2
    assert output.read_bytes() == body
    args[-1]=str(root/'review.json')
    assert reviewer.main(args) == 2
    assert not (root/'review.json').exists()
