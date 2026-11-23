import shutil
from pathlib import Path

import pytest

from ..collection import backfill_flow_state as flow
from ..delivery.backfill_group_delivery import prepare_group
from ..delivery.backfill_group_protocol import pin_group, publish_group, confirm_member
from ..importer.linux_backfill_import_cli import run_one
from .test_backfill_group_delivery import group_fixture
from .test_backfill_current_state_adapter import ScopedFake


def test_group_ack_resume(tmp_path, monkeypatch):
    plan, originals, env = group_fixture(tmp_path)
    group = prepare_group(originals, tmp_path/'g', frozen_plan=plan)
    local, remote = tmp_path/'w', tmp_path/'r'
    request = pin_group(local, plan, group)
    assert pin_group(local, plan, group) == request
    fake = ScopedFake()
    def importer(*args, **kwargs):
        kwargs.update(transport_factory=lambda _: fake, health=lambda *_: None, cleanup_intermediates=False)
        return run_one(*args, **kwargs)
    original_save = flow.save
    last_name = flow.key(request['descriptor']['members'][-1])+'.json'
    def crash(path, value):
        if path.parent.name == 'acks' and path.name == last_name:
            raise OSError('ACK interruption')
        original_save(path, value)
    with monkeypatch.context() as patch:
        patch.setattr(flow, 'save', crash)
        with pytest.raises(OSError, match='ACK interruption'):
            publish_group(remote, plan, request, group, env, importer=importer)
    assert len(list((remote/'acks').glob('*.json'))) == 1
    publications = fake.replace_count
    def no_import(*args, **kwargs): pytest.fail('verified group must not be imported again')
    assert publish_group(remote, plan, request, group, env, importer=no_import)['members'] == 2
    assert fake.replace_count == publications
    for index, member in enumerate(request['descriptor']['members']):
        source = local/'source'/str(index)
        shutil.copytree(tmp_path/str(index)/'probe', source)
        shutil.copytree(originals[index], local/'delivery'/'ready'/member['run_id'])
        task = {'date': member['date'], 'symbol': member['symbol']}
        record = dict(task, report_path=str(source/'report.json'), report_sha256=member['report_sha256'])
        flow.save(local/'pending'/(flow.key(task)+'.json'), task)
        ack = flow.read(remote/'acks'/(flow.key(task)+'.json'))
        if index == 0:
            original_unlink = Path.unlink
            def interrupt_cleanup(path, *args, **kwargs):
                if path.suffix == '.csv':
                    raise OSError('cleanup interruption')
                return original_unlink(path, *args, **kwargs)
            with monkeypatch.context() as patch:
                patch.setattr(Path, 'unlink', interrupt_cleanup)
                with pytest.raises(OSError, match='cleanup interruption'):
                    confirm_member(local, plan, task, record, ack)
            assert (local/'confirmed'/(flow.key(task)+'.json')).exists()
        confirm_member(local, plan, task, record, ack)
        confirm_member(local, plan, task, record, ack)
        assert not list(source.glob('*.csv'))
        assert (source/'report.json').exists()
        assert not (local/'pending'/(flow.key(task)+'.json')).exists()
    assert len(list((local/'confirmed').glob('*.json'))) == 2


def test_group_proof_denied(tmp_path):
    plan, originals, env = group_fixture(tmp_path)
    group = prepare_group(originals, tmp_path/'g', frozen_plan=plan)
    request = pin_group(tmp_path/'w', plan, group)
    from ..delivery.backfill_group_protocol import member_payload
    member = request['descriptor']['members'][0]
    payload = member_payload(request, member, 'a'*64)
    payload['manifest_sha256'] = 'b'*64
    with pytest.raises(ValueError, match='member mismatch'):
        flow.validate_ack({'payload': payload, 'sha256': flow.canonical(payload)},
                          flow.identity(plan, member, member['report_sha256']))
    def waiting(*args, **kwargs): return {'status': 'WAITING_FOR_DAILY'}
    result = publish_group(tmp_path/'r', plan, request, group, env, importer=waiting)
    assert result['status'] == 'WAITING_FOR_DAILY'
    assert not (tmp_path/'r'/'acks').exists()
    assert not (tmp_path/'r'/'group_verified').exists()
