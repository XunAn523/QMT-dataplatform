import json

import pytest

from realtime.intraday_quote_bars.clickhouse_exception_backend import ClickHouseL1ExceptionBackend
from realtime.intraday_quote_bars.clickhouse_minute_backend import ClickHouseBackendError
from realtime.intraday_quote_bars.l1_exception_sync import exception_row
from realtime.intraday_quote_bars.l1_minute_wal import WalLoss
from realtime.tests.runtime.test_l1_loss_spool import open_spool, records


def test_exception_backend_checks_entire_readback_and_binds_key(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    row = exception_row(spool.pending(limit=1)[0], source_identity=spool.source_identity)
    class Stub(ClickHouseL1ExceptionBackend):
        def _query(self, sql, parameters=None):
            self.sql, self.parameters = sql, parameters
            return json.dumps(row)
    backend = Stub(endpoint='http://127.0.0.1:8123', database='data_platform_realtime',
                   credentials=lambda: ('u', 'p'), timeout_seconds=1)
    key = {name: row[name] for name in ('trading_date', 'incident_id', 'incident_state')}
    assert backend.read_hashes(key) == (row['content_sha256'],)
    assert backend.parameters['param_incident_id'] == row['incident_id']
    row['details'] = 'tampered'
    with pytest.raises(ClickHouseBackendError): backend.read_hashes(key)
    spool.close()
