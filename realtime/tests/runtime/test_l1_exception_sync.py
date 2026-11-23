from realtime.intraday_quote_bars.l1_exception_sync import L1ExceptionSynchronizer
from realtime.intraday_quote_bars.l1_minute_wal import WalLoss
from realtime.tests.runtime.test_l1_loss_spool import open_spool, records


class Backend:
    def __init__(self): self.rows, self.failure = [], False
    def read_hashes(self, key):
        if self.failure: raise TimeoutError()
        return tuple(row['content_sha256'] for row in self.rows
                     if all(row[k] == v for k, v in key.items()))
    def insert_exception(self, row):
        self.rows.append(dict(row))
        return True


def test_planned_and_applied_states_sync_without_deleting_local_incident(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    loss = WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED')
    spool.record(loss)
    backend = Backend()
    sync = L1ExceptionSynchronizer(spool, backend)
    assert sync.run_once(limit=10).confirmed == 1
    assert not spool.unsynced(limit=10)
    incident = spool.pending(limit=10)[0]
    spool.mark_applied(incident.incident_id)
    assert sync.run_once(limit=10).confirmed == 1
    assert {row['incident_state'] for row in backend.rows} == {'PLANNED', 'APPLIED'}
    assert len(spool.pending(limit=10)) == 1
    spool.close()


def test_read_failure_never_acknowledges_or_discards_incident(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    backend = Backend(); backend.failure = True
    result = L1ExceptionSynchronizer(spool, backend).run_once(limit=10)
    assert result.uncertain == 1 and not backend.rows
    assert len(spool.unsynced(limit=10)) == 1
    spool.close()


def test_state_change_during_send_is_not_acknowledged_as_current(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    class RacingBackend(Backend):
        def insert_exception(self, row):
            result = super().insert_exception(row)
            spool.mark_applied(row['incident_id'])
            return result
    backend = RacingBackend()
    result = L1ExceptionSynchronizer(spool, backend).run_once(limit=10)
    assert result.changed == 1 and spool.unsynced(limit=10)[0].state == 'APPLIED'
    spool.close()


def test_timeout_after_exception_insert_is_confirmed_by_retry_readback(tmp_path):
    raw, minute, _ = records(1)
    spool = open_spool(tmp_path / 'l1-exception-spool-test', raw)
    spool.record(WalLoss(raw.symbol, minute, 1, 1, 1, 'WINDOW_EXPIRED'))
    class TimeoutAfterInsert(Backend):
        def insert_exception(self, row):
            super().insert_exception(row)
            raise TimeoutError()
    backend = TimeoutAfterInsert()
    sync = L1ExceptionSynchronizer(spool, backend)
    assert sync.run_once(limit=10).uncertain == 1
    assert sync.run_once(limit=10).confirmed == 1
    assert len(backend.rows) == 1 and not spool.unsynced(limit=10)
    spool.close()
