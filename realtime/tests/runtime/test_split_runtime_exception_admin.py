import json

import pytest

from realtime.split_runtime import service
from realtime.split_runtime.exception_admin import review_one
from realtime.split_runtime.infra import ProcessOwner
from realtime.split_runtime.storage import ExceptionLog


@pytest.mark.parametrize('aggregate', [False, True])
def test_review_clear_requires_exclusive_stopped_lane_and_keeps_audit(tmp_path, monkeypatch, aggregate):
    root = tmp_path / 'realtime-split'
    config = dict(root=str(root))
    owner = ProcessOwner(root, 'l1')
    log = ExceptionLog(owner, aggregate=aggregate)
    row = log.record('2026-11-02', 'TEST', symbol='600900.SH')
    with pytest.raises(OSError):
        review_one(config, lane='l1', incident_id=row['incident_id'], reviewer='operator', clear=True)
    log.close()
    owner.close()
    class Backend:
        _database = 'data_platform_realtime'
        row = None
        def read_hashes(self, key): raise AssertionError('admin must not read Bar data')
        def insert_minute(self, row): raise AssertionError('admin must not write Bar data')
        def _query(self, sql, parameters=None):
            if sql.startswith('INSERT'):
                self.row = json.loads(sql.split('\n', 1)[1])
                return ''
            if sql.startswith('ALTER'):
                assert parameters['param_id'] == row['incident_id']
                self.row = None
                return ''
            if 'count()' in sql:
                return '0\n' if self.row is None else '1\n'
            return json.dumps(self.row) + '\n' if self.row else ''
    backend = Backend()
    monkeypatch.setattr(service, 'backend', lambda config: backend)
    result = review_one(config, lane='l1', incident_id=row['incident_id'], reviewer='operator', clear=True)
    assert result['cleared']
    owner = ProcessOwner(root, 'l1')
    log = ExceptionLog(owner, aggregate=aggregate)
    assert log.is_cleared(row['incident_id']) and not log.pending()
    assert log.db.execute('SELECT count() FROM reviews').fetchone()[0] == 2
    log.close()
    owner.close()
