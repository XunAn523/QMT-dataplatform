import ast
import json
import pytest
from pathlib import Path

from ..collection import other_backfill_inventory as inventory


class Context:
    def __init__(self):
        self.details = []

    def get_stock_list_in_sector(self, name):
        if name == inventory.SECTOR_NAMES[0]:
            return ['688001.SH', '688525.SH', '600000.SH', '301001.SZ']
        return ['920001.BJ', '920181.BJ']

    def get_instrumentdetail(self, symbol):
        self.details.append(symbol)
        dates = {'688001.SH': '20240102', '600000.SH': '19991110',
                 '301001.SZ': '20260905', '920001.BJ': 'bad'}
        return {'OpenDate': dates.get(symbol, '20200101'), 'InstrumentID': symbol[:6]}


def test_inventory_freezes_star_first_and_excludes_completed(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, 'COMPLETED_SYMBOLS', ('688525.SH', '920181.BJ'))
    result = inventory.build_inventory(Context(), str(tmp_path))

    assert result['status'] == 'INVENTORY_REQUIRES_REVIEW'
    assert result['phase_counts'] == {'star': 1, 'remaining': 1}
    assert result['phases']['star'] == [{'symbol': '688001.SH', 'listed_date': '20240102'}]
    assert result['phases']['remaining'] == [{'symbol': '600000.SH', 'listed_date': '19991110'}]
    assert result['after_range'] == [{'symbol': '301001.SZ', 'listed_date': '20260905'}]
    assert [item['symbol'] for item in result['unresolved_metadata']] == ['920001.BJ']


def test_inventory_resume_uses_sealed_universe_and_metadata(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, 'COMPLETED_SYMBOLS', ('688525.SH', '920181.BJ'))
    first = Context()
    inventory.build_inventory(first, str(tmp_path))
    second = Context()
    second.get_stock_list_in_sector = lambda name: (_ for _ in ()).throw(AssertionError('sector recalled'))
    second.get_instrumentdetail = lambda symbol: (_ for _ in ()).throw(AssertionError('detail recalled'))

    assert inventory.build_inventory(second, str(tmp_path))['universe_sha256']


def test_inventory_refuses_changed_seal(tmp_path):
    context = Context()
    inventory._freeze_universe(context, str(tmp_path))
    path = tmp_path / 'universe.json'
    value = json.loads(path.read_text(encoding='utf-8'))
    value['symbols'].append('688999.SH')
    path.write_text(json.dumps(value), encoding='utf-8')

    try:
        inventory._freeze_universe(context, str(tmp_path))
    except ValueError as exc:
        assert 'seal changed' in str(exc)
    else:
        raise AssertionError('changed frozen universe was accepted')


def test_qmt_inventory_remains_ascii_python36():
    text = Path(inventory.__file__).read_bytes().decode('ascii')
    ast.parse(text, feature_version=(3, 6))


def test_invalid_date_preserves_metadata():
    context = Context()
    context.get_instrumentdetail = lambda symbol: {'OpenDate': 19700101, 'CreateDate': 20260910}
    result = inventory._instrument_record(context, '301686.SZ')
    assert result['status'] == 'REQUIRES_REVIEW'
    assert result['metadata']['OpenDate'] == '19700101'
    assert result['metadata']['CreateDate'] == '20260910'
    assert 'listed_date' not in result


def test_legacy_failure_enrichment_preserves_frozen_files(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, 'COMPLETED_SYMBOLS', ('688525.SH', '920181.BJ'))
    inventory.build_inventory(Context(), str(tmp_path))
    marker = tmp_path / 'instruments' / '920001.BJ.json'
    old = json.loads(marker.read_text())
    old.pop('metadata')
    marker.write_text(json.dumps(old))
    report = tmp_path / 'report.json'
    result = json.loads(report.read_text())
    result['unresolved_metadata'] = [old]
    report.write_text(json.dumps(result))
    before = (marker.read_bytes(), report.read_bytes())
    context = Context()
    inventory.build_inventory(context, str(tmp_path))
    assert context.details == ['920001.BJ']
    assert before == (marker.read_bytes(), report.read_bytes())
    evidence = tmp_path / 'review_evidence' / '920001.BJ.json'
    assert json.loads(evidence.read_text())['observation']['metadata']['OpenDate'] == 'bad'
    again = Context()
    inventory.build_inventory(again, str(tmp_path))
    assert again.details == []


def test_phase_review_blocks_only_affected_phase(tmp_path, monkeypatch):
    monkeypatch.setattr(inventory, 'COMPLETED_SYMBOLS', ('688525.SH', '920181.BJ'))
    result = inventory.build_inventory(Context(), str(tmp_path))
    inventory.require_phase_ready(result, 'star')
    with pytest.raises(ValueError, match='unresolved metadata'):
        inventory.require_phase_ready(result, 'remaining')
    result['missing_completed_symbols'] = ['688525.SH']
    with pytest.raises(ValueError, match='holdings missing'):
        inventory.require_phase_ready(result, 'star')


def test_market_review_blocks_only_selected_remaining_market():
    result = {
        'status': 'INVENTORY_REQUIRES_REVIEW',
        'missing_completed_symbols': [],
        'unresolved_metadata': [
            {'symbol': '301686.SZ', 'status': 'REQUIRES_REVIEW'}],
        'phases': {'remaining': [
            {'symbol': '600000.SH', 'listed_date': '20200101'},
            {'symbol': '920001.BJ', 'listed_date': '20200101'}]},
    }

    inventory.require_phase_ready(result, 'remaining', ('BJ',))
    with pytest.raises(ValueError, match='unresolved metadata'):
        inventory.require_phase_ready(result, 'remaining', ('SZ',))


@pytest.mark.parametrize('symbol', ['688001.SH', 'invalid'])
def test_phase_review_rejects_own_or_unclassifiable_failure(symbol):
    result = {'status': 'INVENTORY_REQUIRES_REVIEW',
              'unresolved_metadata': [{'symbol': symbol}]}
    with pytest.raises(ValueError, match='unresolved metadata'):
        inventory.require_phase_ready(result, 'star')
