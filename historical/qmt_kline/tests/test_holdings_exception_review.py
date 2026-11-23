import pytest

from ..contracts.common import atomic_json, read_json, sha256_file
from ..operations import holdings_exception_review as subject
from .test_backfill_pipeline import source_probe


def completed(tmp_path):
    receipt = tmp_path/'receipt.json'
    atomic_json(receipt, {'status': 'BACKFILL_VERIFIED'})
    exceptions = [dict(symbol='688126.SH', date=d, status='EMPTY_REQUIRES_REVIEW')
                  for d in sorted(subject.SUSPENSION_DATES)]
    exceptions += [dict(symbol='600584.SH', date=str(i), status='CONFIRMED_SUSPENSION') for i in range(11)]
    exceptions += [dict(symbol='300990.SZ', date=str(i), status='QUALITY_REQUIRES_REVIEW') for i in range(28)]
    control = tmp_path/'control.json'
    atomic_json(control, dict(exceptions=exceptions, deliveries=[{'run_id': str(i)} for i in range(3638)]))
    state = tmp_path/'state.json'
    atomic_json(state, dict(task_id=subject.TASK_ID, status='FINISHED_WITH_REVIEW',
        control_sha256=sha256_file(control), failed={}, exceptions=exceptions,
        verified={str(i): dict(receipt_path=str(receipt), receipt_sha256=sha256_file(receipt))
                  for i in range(3638)}))
    return state, control, receipt


def test_resolution_is_separate_and_only_covers_ten_known_dates(tmp_path):
    state, control, receipt = completed(tmp_path)
    before = [p.read_bytes() for p in (state, control, receipt)]
    output = tmp_path/'review.json'
    result = subject.review(state, control, output)
    assert result['confirmed_suspension_count'] == 21
    assert result['remaining_review_count'] == 28
    assert len(read_json(output)['resolved']) == 10
    assert [p.read_bytes() for p in (state, control, receipt)] == before


@pytest.mark.parametrize('change', ['receipt', 'scope'])
def test_review_rejects_changed_receipt_or_unreviewed_empty_date(tmp_path, change):
    state, control, receipt = completed(tmp_path)
    if change == 'receipt':
        atomic_json(receipt, {'changed': True})
    else:
        c = read_json(control)
        c['exceptions'][0]['date'] = '20250221'
        atomic_json(control, c)
        s = read_json(state)
        s.update(exceptions=c['exceptions'], control_sha256=sha256_file(control))
        atomic_json(state, s)
    with pytest.raises(ValueError):
        subject.review(state, control, tmp_path/'review.json')
    assert not (tmp_path/'review.json').exists()


def test_csv_diagnostics_extracts_opening_without_changing_source_and_rejects_incomplete_scope(tmp_path, monkeypatch):
    report = source_probe(tmp_path)
    root = tmp_path/'state'
    atomic_json(root/'plan.json', {'task_id': subject.TASK_ID})
    atomic_json(root/'plan.json.seal', {'sha256': sha256_file(root/'plan.json')})
    atomic_json(root/'tasks/one.json', dict(status='QUALITY_REQUIRES_REVIEW',
        report_path=str(report), report_sha256=sha256_file(report), symbol='600584.SH', date='20260828'))
    captured = []
    original = subject.review_day
    def capture(data, *args):
        captured.extend(data['routes'])
        return original(data, *args)
    monkeypatch.setattr(subject, 'review_day', capture)
    before = {p: p.read_bytes() for p in report.parent.glob('*')}
    with pytest.raises(ValueError, match='exactly 28'):
        subject.diagnose(root, tmp_path/'diagnostics.json')
    minute = next(r for r in captured if r['route'] == '1m_none')
    assert minute['opening_0930'][0]['volume'] == 0
    assert minute['first_positive'][0]['qmt_index'] == '20260828093100'
    assert minute['volume_without_0930'] == 240
    assert minute['activity_without_0930']['rows'] == 240
    assert minute['activity_without_0930']['volume'] == 240
    assert all(p.read_bytes() == content for p, content in before.items())
    (report.parent/'1m_none.csv').write_text('changed')
    with pytest.raises(ValueError, match='CSV changed'):
        subject.diagnose(root, tmp_path/'diagnostics.json')
