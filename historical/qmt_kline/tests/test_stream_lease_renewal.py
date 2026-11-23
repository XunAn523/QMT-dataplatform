import threading

import pytest

from ..collection import backfill_flow_state as flow
from ..importer.backfill_current_state_adapter import DailyWorkPending
from .test_stream_runtime import heartbeat_fixture


def test_valid_lease_survives_repeated_network_refresh(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.tick()
    connector = h.connector
    observations = []
    def connect():
        h.check()  # Same gate used by the sender between files.
        observations.append(flow.read(tmp_path/'permit.json')['updated_epoch'])
        return connector()
    h.connector = connect
    for _ in range(8):
        previous = flow.read(tmp_path/'permit.json')['updated_epoch']
        h.tick()
        assert observations[-1] == previous  # No premature extension either.


@pytest.mark.parametrize('reason', ['DAILY_PENDING', 'DAILY_PROTECTED_WINDOW', 'CALENDAR_STALE'])
def test_policy_denies_locally_before_network_connect(tmp_path, reason):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.tick()
    reasons[0] = reason
    connector = h.connector
    def connect():
        assert flow.read(tmp_path/'permit.json')['reason'] == reason
        with pytest.raises(DailyWorkPending, match=reason): h.check()
        return connector()
    h.connector = connect
    h.tick()
    assert remote['/stream/permit.json']['reason'] == reason


def test_expired_lease_never_extended_before_remote_success(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    flow.save(tmp_path/'permit.json', dict(h.payload(None), updated_epoch=0))
    connector = h.connector
    def connect():
        assert not flow.read(tmp_path/'permit.json')['allowed']
        with pytest.raises(DailyWorkPending): h.check()
        return connector()
    h.connector = connect
    h.tick()
    h.check()


def test_network_failure_revokes_previously_valid_local_lease(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.tick()
    def broken(): raise TimeoutError('offline')
    h.connector = broken
    with pytest.raises(TimeoutError): h.tick()
    assert flow.read(tmp_path/'permit.json')['reason'] == 'COORDINATION_UNAVAILABLE'
    with pytest.raises(DailyWorkPending): h.check()


def test_policy_change_during_remote_publication_never_grants_locally(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    publish = h.remote_json
    def changed(sftp, path, value, immutable=False):
        publish(sftp, path, value, immutable)
        reasons[0] = 'DAILY_PENDING'
    h.remote_json = changed
    h.tick()
    assert flow.read(tmp_path/'permit.json')['reason'] == 'DAILY_PENDING'
    assert remote['/stream/permit.json']['reason'] == 'DAILY_PENDING'


def test_sender_and_collector_can_progress_while_renewal_is_blocked(tmp_path):
    h, remote, reasons = heartbeat_fixture(tmp_path)
    h.tick()
    connector = h.connector
    entered, release = threading.Event(), threading.Event()
    errors = []
    def connect():
        entered.set()
        assert release.wait(5)
        return connector()
    h.connector = connect
    def renew():
        try: h.tick()
        except Exception as exc: errors.append(exc)
    thread = threading.Thread(target=renew)
    thread.start()
    try:
        assert entered.wait(2)
        for _ in range(10):
            h.check()
            assert flow.admission(str(tmp_path), h.plan, str(tmp_path), min_free_bytes=0) is None
        reasons[0] = 'DAILY_PENDING'
        with pytest.raises(DailyWorkPending, match='DAILY_PENDING'): h.check()
    finally:
        release.set()
        thread.join(5)
    assert not thread.is_alive() and not errors
    assert remote['/stream/permit.json']['reason'] == 'DAILY_PENDING'
