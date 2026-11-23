import os
import threading

import pytest

from ..collection import backfill_flow_state as flow
from .test_stream_runtime import heartbeat_fixture


@pytest.mark.skipif(os.name != 'nt', reason='Windows sharing semantics')
def test_atomic_save_waits_for_real_windows_reader(tmp_path):
    path = tmp_path/'permit.json'
    flow.save(path, {'allowed': False})
    reader = path.open('r', encoding='utf-8')
    released = threading.Event()
    def release():
        reader.close()
        released.set()
    timer = threading.Timer(.15, release)
    timer.start()
    try:
        flow.save(path, {'allowed': True})
        assert released.is_set()
        assert flow.read(path) == {'allowed': True}
        assert not list(tmp_path.glob('*.partial'))
    finally:
        timer.join()
        reader.close()


def test_permanent_replace_denial_is_bounded_and_preserves_original(tmp_path, monkeypatch):
    path = tmp_path/'permit.json'
    flow.save(path, {'allowed': False})
    attempts = []
    def denied(*args):
        attempts.append(args)
        exc = PermissionError('denied')
        exc.winerror = 5
        raise exc
    monkeypatch.setattr(flow.os, 'replace', denied)
    monkeypatch.setattr(flow.time, 'sleep', lambda _: None)
    with pytest.raises(PermissionError):
        flow.save(path, {'allowed': True})
    assert 1 <= len(attempts) <= flow.WINDOWS_REPLACE_ATTEMPTS
    assert flow.read(path) == {'allowed': False}
    assert not list(tmp_path.glob('*.partial'))


def test_atomic_save_survives_more_than_ten_windows_sharing_denials(
        tmp_path, monkeypatch):
    path = tmp_path/'permit.json'
    flow.save(path, {'allowed': False})
    original = flow.os.replace
    attempts = []

    def temporarily_denied(source, target):
        attempts.append((source, target))
        if len(attempts) <= 10:
            error = PermissionError('busy')
            error.winerror = 32
            raise error
        return original(source, target)

    monkeypatch.setattr(flow.os, 'replace', temporarily_denied)
    monkeypatch.setattr(flow.time, 'sleep', lambda _: None)
    flow.save(path, {'allowed': True})

    assert len(attempts) == 11
    assert flow.read(path) == {'allowed': True}
    assert not list(tmp_path.glob('*.partial'))


def test_heartbeat_reports_error_even_when_failure_marker_cannot_be_written(tmp_path, monkeypatch):
    heartbeat, _, _ = heartbeat_fixture(tmp_path)
    def denied(*args):
        raise PermissionError('permit locked')
    monkeypatch.setattr(flow, 'save', denied)
    heartbeat.run()
    with pytest.raises(PermissionError, match='permit locked'):
        heartbeat.check()


def test_shutdown_write_failure_does_not_mask_original_error(tmp_path, monkeypatch):
    heartbeat, _, _ = heartbeat_fixture(tmp_path)
    joined = []
    class Thread:
        def join(self, timeout): joined.append(timeout)
    heartbeat.thread = Thread()
    def denied(*args): raise PermissionError('shutdown locked')
    monkeypatch.setattr(flow, 'save', denied)
    heartbeat.__exit__(ValueError, ValueError('original'), None)
    assert joined and heartbeat.stop_event.is_set()
