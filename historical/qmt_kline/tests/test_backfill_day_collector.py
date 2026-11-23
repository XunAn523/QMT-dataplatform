import ast
from pathlib import Path

import pytest

from ..collection import backfill_day_collector as collector
from ..collection import backfill_day_state as day
from ..collection import backfill_flow_state as flow
from .test_backfill_day_batch import run
from .test_backfill_day_state import ack


def test_collect_day_skips_verified_old_task_and_resumes(tmp_path):
    args, downloads = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    ack(root, plan, tasks[0])
    result = collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, downloader, check)
    assert result['status'] == 'DAY_COLLECTED'
    assert len(result['members']) == 2
    assert len(downloads) == 3 and len(C.reads) == 18
    assert all(read[0] == [tasks[1]['symbol']] for read in C.reads)
    assert flow.read(root / 'tasks' / (flow.key(tasks[1]) + '.json'))[
        'status'] == 'COLLECTED'
    assert collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, downloader, check) == result
    assert len(downloads) == 3 and len(C.reads) == 18
    assert not (root / 'day_confirmed').exists()


def test_interrupted_task_publication_keeps_batch_membership(tmp_path, monkeypatch):
    args, downloads = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    original = day._immutable
    crashed = [False]

    def crash(path, value):
        if Path(path).parent.name == 'tasks' and value['symbol'] == tasks[1]['symbol'] and not crashed[0]:
            crashed[0] = True
            raise RuntimeError('publication interrupted')
        return original(path, value)

    monkeypatch.setattr(day, '_immutable', crash)
    with pytest.raises(RuntimeError, match='publication interrupted'):
        collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, downloader, check)
    assert not (root / 'day_collected').exists()
    first = flow.read(root / 'tasks' / (flow.key(tasks[0]) + '.json'))
    result = collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector, downloader, check)
    assert result['status'] == 'DAY_COLLECTED'
    assert len(downloads) == 6 and len(C.reads) == 18
    assert flow.read(root / 'tasks' / (flow.key(tasks[0]) + '.json')) == first


def test_python36_ascii():
    ast.parse(Path(collector.__file__).read_bytes().decode('ascii'), feature_version=(3, 6))


def test_admission_pauses_between_fixed_chunks(tmp_path):
    args, downloads = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    result = collector.collect_day(C, root, plan, tasks[0]['date'], helpers,
                                   inspector, downloader, check,
                                   admit=lambda: 'BACKLOG_BYTES')
    assert result == {'status': 'PAUSED', 'reason': 'BACKLOG_BYTES',
                      'date': tasks[0]['date'], 'next_chunk': 0}
    assert not downloads and not C.reads


def test_collection_reports_start_chunk_and_completion(tmp_path):
    args, _ = run(tmp_path)
    C, plan, tasks, _, helpers, inspector, downloader, check = args
    root = tmp_path / 'stream'
    day.pin_window(root, plan)
    events = []
    collector.collect_day(C, root, plan, tasks[0]['date'], helpers, inspector,
                          downloader, check, progress=events.append)
    names = [event['event'] for event in events]
    assert names[0] == 'DAY_COLLECTION_START'
    assert 'DAY_CHUNK_COMPLETE' in names
    assert names[-1] == 'DAY_COLLECTION_COMPLETE'
    chunk = next(event for event in events
                 if event['event'] == 'DAY_CHUNK_COMPLETE')
    assert chunk['completed_tasks'] == chunk['total_tasks'] == 2
