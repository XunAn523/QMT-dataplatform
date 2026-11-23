import base64,json
from realtime.split_runtime.aux_snapshot import pack,render,unpack


def test_aux_snapshot_serialization_never_formats_json_in_parent(monkeypatch):
    original=json.dumps
    monkeypatch.setattr(json,'dumps',lambda *a,**k:(_ for _ in ()).throw(AssertionError('parent JSON encoding')))
    data=dict(pid=1,aggregate=dict(first_details=dict(raw_payload_bytes=b'original'),last_details=dict(raw_payload_bytes=b'last')))
    body=pack(data)
    assert unpack(body)['aggregate']['first_details']['raw_payload_bytes']==b'original'
    monkeypatch.setattr(json,'dumps',original)
    rendered=json.loads(render(body))
    assert base64.b64decode(rendered['aggregate']['first_details']['raw_payload_base64'])==b'original'
    assert 'raw_payload_bytes' in data['aggregate']['first_details']


def test_tail_encoded_records_are_immutable_and_joined_outside_hot_process():
    value=dict(pid=3,_encoded_tail_records=((b'{"source_sequence":1}',),(b'{"wall_ns":100}',)))
    body=pack(value);value['pid']=4
    rendered=json.loads(render(body))
    assert rendered==dict(pid=3,records=[dict(source_sequence=1)],record_maxima=[dict(wall_ns=100)])


def test_slow_audit_disk_budget_survives_restart_and_does_not_delete_prior_evidence(tmp_path):
    from realtime.split_runtime.slow_audit_budget import reserve
    assert reserve(tmp_path,'2026-11-18',8,max_bytes=10,max_records=2)
    assert not reserve(tmp_path,'2026-11-18',3,max_bytes=10,max_records=2)
    assert reserve(tmp_path,'2026-11-18',2,max_bytes=10,max_records=2)
    assert not reserve(tmp_path,'2026-11-18',0,max_bytes=10,max_records=2)
    row=json.loads((tmp_path/'l2-slow-budget-2026-11-18.json').read_bytes())
    assert row['reserved_bytes']==10 and row['reserved_records']==2 and row['rejected_records']==2
    assert reserve(tmp_path,'2026-11-19',1,max_bytes=10,max_records=2)
    assert (tmp_path/'l2-slow-budget-2026-11-18.json').is_file()
