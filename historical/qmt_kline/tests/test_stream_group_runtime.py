import shutil
from pathlib import Path

import pytest

from ..collection import backfill_flow_state as flow
from ..delivery import stream_backfill_pipeline as stream
from ..importer.linux_backfill_import_cli import run_one
from .test_backfill_group_delivery import group_fixture
from .test_backfill_current_state_adapter import ScopedFake
from .test_stream_backfill import Sftp


def fixture(tmp_path):
    plan, _, env = group_fixture(tmp_path)
    local, remote = tmp_path/'w', tmp_path/'r'
    flow.save(local/'plan.json', plan)
    flow.save(local/'plan.json.seal', {'sha256': flow.digest(local/'plan.json')})
    flow.save(local/'collector_status.json', {'runtime': flow.RUNTIME_VERSION})
    for i, task in enumerate(plan['tasks'][:2]):
        source = local/'source'/str(i)
        shutil.copytree(tmp_path/str(i)/'probe', source)
        record = dict(task, status='COLLECTED', report_path=str(source/'report.json'),
                      report_sha256=flow.digest(source/'report.json'))
        flow.save(local/'tasks'/(flow.key(task)+'.json'), record)
        flow.save(local/'pending'/(flow.key(task)+'.json'), task)
    return plan, local, remote, env


def test_stream_group(tmp_path):
    plan, local, remote, env = fixture(tmp_path)
    wp = stream.StreamProgress(local, plan, 'windows')
    lp = stream.StreamProgress(remote, plan, 'linux')
    def windows(size=2):
        return stream.windows_cycle(local, Sftp(), remote.as_posix(), None, progress=wp, group_size=size)
    first = windows()
    assert first['status'] == 'WAITING_FOR_GROUP_ACK' and first['members'] == 2
    assert not list((remote/'requests').glob('*.json'))
    # Restart with a different configured group size must retain membership.
    assert windows(5)['run_id'] == first['run_id']
    fake = ScopedFake()
    def importer(*args, **kwargs):
        kwargs.update(transport_factory=lambda _: fake, health=lambda *_: None, cleanup_intermediates=False)
        return run_one(*args, **kwargs)
    # An interrupted upload of the commit marker must not start an import.
    (remote/'group_requests'/(first['run_id']+'.json')).unlink()
    assert stream.linux_cycle(remote, local/'plan.json', env, importer, lp)['status'] == 'WAITING_FOR_GROUP_REQUEST'
    assert not fake.ledger
    assert windows()['status'] == 'WAITING_FOR_GROUP_ACK'
    assert stream.linux_cycle(remote, local/'plan.json', env, importer, lp)['status'] == 'GROUP_ACKS_PUBLISHED'
    count = fake.replace_count
    assert windows()['status'] == 'GROUP_DELIVERY_CONFIRMED'
    assert windows()['status'] == 'WAITING_FOR_COLLECTOR'
    assert not list((local/'source').rglob('*.csv'))
    assert not list((local/'delivery').rglob('*.parquet'))
    assert len(list((local/'confirmed').glob('*.json'))) == 2
    assert not list((local/'pending').glob('*.json'))
    assert stream.linux_cycle(remote, local/'plan.json', env, importer, lp)['status'] == 'WAITING_FOR_DELIVERY'
    assert fake.replace_count == count
    # Rebuild progress from ACKs after cleanup, with the default single mode.
    assert stream.windows_cycle(local, Sftp(), remote.as_posix(), None)['status'] == 'WAITING_FOR_COLLECTOR'


@pytest.mark.parametrize('cross_day', [False, True])
def test_tail_single(tmp_path, cross_day):
    plan, local, remote, env = fixture(tmp_path)
    (local/'tasks'/(flow.key(plan['tasks'][1])+'.json')).unlink()
    if cross_day:
        plan['listed_dates'][plan['symbols'][1]] = '20260904'
        plan['tasks'].pop(1)
        flow.save(local/'plan.json', plan)
        flow.save(local/'plan.json.seal', {'sha256': flow.digest(local/'plan.json')})
    result = stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)
    assert result['status'] == 'WAITING_FOR_ACK'
    assert not (local/'group_members').exists()


def test_old_collector(tmp_path):
    plan, local, remote, env = fixture(tmp_path)
    flow.save(local/'collector_status.json', {'runtime': 'stream_runtime_v2'})
    result = stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)
    assert result['reason'] == 'GROUP_COLLECTOR_NOT_READY'
    assert not (local/'group_selections').exists()


def test_selection_resume(tmp_path, monkeypatch):
    from ..delivery import stream_group_runtime as groups
    plan, local, remote, env = fixture(tmp_path)
    original = groups.prepare_group
    def crash(*args, **kwargs): raise OSError('construction interruption')
    monkeypatch.setattr(groups, 'prepare_group', crash)
    with pytest.raises(OSError, match='construction interruption'):
        stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)
    selection = flow.read(local/'group_selections'/(flow.key(plan['tasks'][0])+'.json'))
    monkeypatch.setattr(groups, 'prepare_group', original)
    # The persisted selection is authoritative even when the configured size changes.
    result = stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=1)
    assert result['status'] == 'WAITING_FOR_GROUP_ACK' and result['members'] == len(selection['members'])


def test_group_cleanup_resume(tmp_path, monkeypatch):
    plan, local, remote, env = fixture(tmp_path)
    assert stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)['status'] == 'WAITING_FOR_GROUP_ACK'
    fake = ScopedFake()
    def importer(*args, **kwargs):
        kwargs.update(transport_factory=lambda _: fake, health=lambda *_: None, cleanup_intermediates=False)
        return run_one(*args, **kwargs)
    stream.linux_cycle(remote, local/'plan.json', env, importer)
    original = Path.unlink
    def crash(path, *args, **kwargs):
        if 'grouped' in path.parts and path.suffix == '.parquet':
            raise OSError('group cleanup interruption')
        return original(path, *args, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(Path, 'unlink', crash)
        with pytest.raises(OSError, match='group cleanup interruption'):
            stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)
    assert len(list((local/'confirmed').glob('*.json'))) == 2
    assert stream.windows_cycle(local, Sftp(), remote.as_posix(), None)['status'] == 'WAITING_FOR_COLLECTOR'
    assert not list((local/'delivery').rglob('*.parquet'))


def test_group_review(tmp_path):
    plan, local, remote, env = fixture(tmp_path)
    marker = local/'tasks'/(flow.key(plan['tasks'][0])+'.json')
    record = flow.read(marker)
    flow.save(marker, dict(record, status='EMPTY_REQUIRES_REVIEW'))
    assert stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)['status'] == 'TASK_QUARANTINED'
    assert stream.windows_cycle(local, Sftp(), remote.as_posix(), None, group_size=2)['status'] == 'WAITING_FOR_ACK'
    assert not (local/'group_members').exists()
