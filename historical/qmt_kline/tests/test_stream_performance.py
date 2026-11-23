import json

from ..collection import backfill_flow_state as flow
from ..delivery import stream_timing as timing
from ..operations.stream_performance import summarize
from .test_stream_backfill import seal, plan


def test_legacy_is_not_estimated(tmp_path):
    seal(tmp_path)
    result = summarize(tmp_path, 1, 2)
    assert result['elapsed_seconds'] is None
    assert result['timing_status'] == 'UNAVAILABLE_LEGACY_OR_INCOMPLETE'


def test_metrics_window(tmp_path, monkeypatch):
    seal(tmp_path)
    p = plan()
    monkeypatch.setattr(flow, 'confirmed', lambda *args: True)
    for i, task in enumerate(p['tasks']):
        name = flow.key(task)+'.json'
        flow.save(tmp_path/'tasks'/name, dict(task, collection_started_epoch=100+i,
                                           collection_elapsed_seconds=2))
        flow.save(tmp_path/'cleanup'/name, {'status': 'CLEANED', 'cleaned_epoch': 110+i})
    with timing.session(tmp_path, 'windows', flow.canonical(p), 5):
        timing.emit({'kind': 'stage', 'stage': 'group_upload', 'end_epoch': 105, 'elapsed_seconds': 3})
        timing.emit({'kind': 'stage', 'stage': 'group_upload', 'end_epoch': 200, 'elapsed_seconds': 999})
    result = summarize(tmp_path, 1, 2)
    assert result['elapsed_seconds'] == 11
    assert result['collection_active_seconds'] == 4
    assert result['windows_stage_seconds'] == {'group_upload': 3}
    assert result['tasks_per_minute'] == 120/11


def test_timing_failure_does_not_hide_operation_error(tmp_path):
    with timing.session(tmp_path, 'windows', 'a'*64, 5):
        try:
            with timing.stage('conversion'):
                raise ValueError('original')
        except ValueError as exc:
            assert str(exc) == 'original'
    record = json.loads(next((tmp_path/'metrics').glob('*.jsonl')).read_text())
    assert not record['success'] and record['elapsed_seconds'] >= 0
