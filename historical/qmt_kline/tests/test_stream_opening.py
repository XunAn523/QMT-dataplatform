import pandas as pd
import pytest

from ..collection import backfill_flow_state as flow
from ..operations.opening_comparison import strict_opening_activity
from ..delivery import stream_backfill_pipeline as stream
from .test_backfill_pipeline import source_probe
from .test_stream_backfill import plan, seal, Sftp


def frame():
    return pd.DataFrame([
        dict(qmt_index='20240307093000', open=37.88, high=37.88, low=37.88,
             close=37.88, preClose=37.88, volume=0, amount=0),
        dict(qmt_index='20240307093100', open=38.45, high=38.45, low=37.8,
             close=37.91, preClose=37.88, volume=52, amount=196261)])


def test_strict_open_only_preserves_source_and_other_aggregates():
    f = frame()
    before = f.copy(deep=True)
    result = strict_opening_activity(f, '1m')
    assert result['open'] == 38.45
    assert result['comparison_raw_open'] == 37.88
    assert result['volume'] == 52 and result['amount'] == 196261
    assert result['low'] == 37.8 and result['high'] == 38.45
    pd.testing.assert_frame_equal(f, before)


@pytest.mark.parametrize('column,value,index', [
    ('volume', 1, 0), ('amount', 1, 0), ('high', 39, 0), ('preClose', 37, 0),
    ('qmt_index', '20240307093200', 1), ('volume', 0, 1), ('amount', 0, 1)])
def test_strict_does_not_hide_other_openings(column, value, index):
    f = frame()
    f.loc[index, column] = value
    assert strict_opening_activity(f, '1m')['open'] == 37.88


@pytest.mark.parametrize('zero_prefix', [1, 2, 4])
def test_old_quality_checkpoint_rechecked_then_sent_without_rewriting(tmp_path, zero_prefix):
    report_path = source_probe(tmp_path)
    report = flow.read(report_path)
    for route in report['routes']:
        if route['route'].startswith('1m_'):
            path = report_path.parent / route['file']
            f = pd.read_csv(path)
            # A flat zero-volume previous-close opening inside the day's range.
            opening = float(f.loc[0, 'low'])
            f.loc[:zero_prefix-1, ['open', 'high', 'low', 'close', 'preClose']] = opening
            removed_volume = f.loc[:zero_prefix-1, 'volume'].sum()
            removed_amount = f.loc[:zero_prefix-1, 'amount'].sum()
            f.loc[:zero_prefix-1, ['volume', 'amount']] = 0
            f.loc[zero_prefix, 'volume'] += removed_volume
            f.loc[zero_prefix, 'amount'] += removed_amount
            f.to_csv(path, index=False)
            route['sha256'] = flow.digest(path)
    flow.save(report_path, report)
    root = tmp_path/'stream'
    seal(root)
    source = root/'source'/'probe'
    source.parent.mkdir()
    report_path.parent.rename(source)
    report_path = source/'report.json'
    task = plan()['tasks'][0]
    record = dict(task, status='QUALITY_REQUIRES_REVIEW', report_path=str(report_path),
                  report_sha256=flow.digest(report_path))
    marker = root/'tasks'/(flow.key(task)+'.json')
    flow.save(marker, record)
    before = {p.name: p.read_bytes() for p in source.iterdir()}
    result = stream.windows_cycle(root, Sftp(), (tmp_path/'remote').as_posix(), None)
    assert result['status'] == 'WAITING_FOR_ACK'
    assert flow.read(marker) == record
    assert before == {p.name: p.read_bytes() for p in source.iterdir()}
    evidence = flow.read(next((root/'delivery'/'comparison_reviews').glob('*.json')))
    assert evidence['comparison']['needs_review'] is False
    assert len(evidence['reviews']) == 18
    assert sum('comparison_policy' in r['activity'] for r in evidence['reviews']) == 3
    ready = next((root/'delivery'/'ready').iterdir())
    raw = pd.read_csv(source/'1m_none.csv')
    converted = pd.read_parquet(ready/'1m_none_part_00001.parquet')
    assert len(converted) == 241
    assert converted.iloc[0]['open'] == raw.iloc[0]['open']


@pytest.mark.parametrize('prefix', [2, 4])
@pytest.mark.parametrize('previous,opening', [(36.41, 36.23), (34.010000000000005, 33.830000000000005),
                                           (86.72151999999998, 86.34855999999999)])
def test_contiguous_zero_prefix(prefix, previous, opening):
    rows = [dict(qmt_index='2024030709%02d00' % (30+i), open=previous,
                 high=previous, low=previous, close=previous, preClose=previous, volume=0, amount=0)
            for i in range(prefix)]
    rows.append(dict(rows[-1], qmt_index='2024030709%02d00' % (30+prefix),
                     open=opening, high=max(previous, opening), low=min(previous, opening),
                     close=opening, volume=26, amount=94285))
    f = pd.DataFrame(rows)
    before = f.copy(deep=True)
    result = strict_opening_activity(f, '1m')
    assert result['open'] == opening
    assert result['comparison_zero_prefix_count'] == prefix
    pd.testing.assert_frame_equal(f, before)


@pytest.mark.parametrize('change', ['gap', 'price', 'partial_amount', 'nonflat', 'duplicate', 'no_trade'])
def test_invalid_prefix_not_skipped(change):
    f = frame()
    f = pd.concat([f.iloc[:1], f.iloc[:1], f.iloc[1:]], ignore_index=True)
    f['qmt_index'] = ['20240307093000', '20240307093100', '20240307093200']
    if change == 'gap': f.loc[1, 'qmt_index'] = '20240307093030'
    if change == 'price': f.loc[1, ['open','high','low','close','preClose']] = 38
    if change == 'partial_amount': f.loc[1, 'amount'] = 1
    if change == 'nonflat': f.loc[1, 'high'] = 39
    if change == 'duplicate': f.loc[1, 'qmt_index'] = f.loc[0, 'qmt_index']
    if change == 'no_trade': f = f.iloc[:2]
    assert strict_opening_activity(f, '1m')['open'] == 37.88


def test_strict_zero_opening_excludes_untraded_high_low_from_comparison():
    f = frame()
    f.loc[0, ['open', 'high', 'low', 'close', 'preClose']] = 40
    before = f.copy(deep=True)
    result = strict_opening_activity(f, '1m')
    assert result['open'] == 38.45
    assert result['high'] == 38.45
    assert result['low'] == 37.8
    assert result['comparison_raw_high'] == 40
    pd.testing.assert_frame_equal(f, before)


def test_strict_five_minute_zero_opening_uses_first_traded_bar():
    f = pd.DataFrame([
        dict(qmt_index='20240307093500', open=37.98, high=37.98, low=37.98,
             close=37.98, preClose=37.98, volume=0, amount=0),
        dict(qmt_index='20240307094000', open=38.22, high=38.35, low=37.63,
             close=38.32, preClose=37.98, volume=43, amount=162490),
        dict(qmt_index='20240307094500', open=38.29, high=38.29, low=38.13,
             close=38.13, preClose=38.32, volume=23, amount=88112),
    ])
    before = f.copy(deep=True)
    result = strict_opening_activity(f, '5m')
    assert result['open'] == 38.22
    assert result['high'] == 38.35
    assert result['comparison_raw_open'] == 37.98
    assert result['comparison_open_from'] == '20240307094000'
    pd.testing.assert_frame_equal(f, before)


def test_strict_five_minute_does_not_hide_traded_opening():
    f = pd.DataFrame([
        dict(qmt_index='20240307093500', open=37.98, high=40, low=37.98,
             close=39, preClose=37.98, volume=1, amount=39),
        dict(qmt_index='20240307094000', open=38.22, high=38.35, low=37.63,
             close=38.32, preClose=39, volume=43, amount=162490),
    ])
    assert strict_opening_activity(f, '5m')['high'] == 40


@pytest.mark.parametrize('period,first_index,traded_index', [
    ('15m', '20240307094500', '20240307100000'),
    ('30m', '20240307100000', '20240307103000'),
    ('1h', '20240307103000', '20240307113000'),
])
def test_strict_other_intraday_zero_opening_schedules(period, first_index, traded_index):
    f = pd.DataFrame([
        dict(qmt_index=first_index, open=10, high=10, low=10, close=10,
             preClose=10, volume=0, amount=0),
        dict(qmt_index=traded_index, open=11, high=12, low=9, close=11.5,
             preClose=10, volume=2, amount=22),
    ])
    result = strict_opening_activity(f, period)
    assert (result['open'], result['high'], result['low']) == (11, 12, 9)


def test_genuine_open_mismatch_still_rejected(tmp_path):
    from ..delivery.backfill_delivery_cli import prepare
    report_path = source_probe(tmp_path)
    report = flow.read(report_path)
    for route in report['routes']:
        if route['route'] == '1m_none':
            path = report_path.parent/route['file']
            f = pd.read_csv(path)
            f.loc[0, ['open', 'high', 'low', 'close', 'preClose']] = 999
            f.loc[0, ['volume', 'amount']] = 1
            f.to_csv(path, index=False)
            route['sha256'] = flow.digest(path)
    flow.save(report_path, report)
    with pytest.raises(ValueError, match='daily comparison'):
        prepare(report_path, tmp_path/'rejected', strict_opening=True)
    assert not (tmp_path/'rejected'/'ready').exists()
