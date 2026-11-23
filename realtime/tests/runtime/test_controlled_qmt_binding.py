from __future__ import annotations

from threading import Event, Thread
from types import SimpleNamespace
import sys

import pytest

from realtime.runtime.role_service import (
    RoleServiceError,
    _run_controlled_qmt_binding,
)
from realtime.streaming.contracts import SourceActivationReason


class Controller:
    def __init__(
        self,
        *,
        acquired: bool = True,
        renews: bool = True,
        renewal_error: BaseException | None = None,
    ) -> None:
        self.lease_duration_ns = 300_000_000
        self._acquired = acquired
        self._renews = renews
        self._renewal_error = renewal_error
        self.lease = None
        self.session = None
        self.renew_total = 0
        self.ended = False
        self.released = False
        self.fenced = False

    def acquire(self, *, now_utc_ns: int) -> bool:
        if not self._acquired:
            return False
        self.lease = object()
        return True

    def start_session(self, **_: object):
        self.session = SimpleNamespace(
            source_profile_ref="profile-ref:qmt",
            source_session_id="session-1",
            source_generation=7,
            source_sdk_release="approved-sdk",
            source_field_schema_revision="qmt-callback-envelope-v1",
            activation_reason=SourceActivationReason.SDK_CONNECT,
        )
        return self.session

    def renew(self, *, now_utc_ns: int) -> bool:
        self.renew_total += 1
        if self._renewal_error is not None:
            raise self._renewal_error
        if self._renews:
            return True
        self.session = None
        self.lease = None
        return False

    def end_session(self, **_: object) -> None:
        self.ended = True
        self.session = None

    def fence_publication(self) -> None:
        self.fenced = True

    def release(self, **_: object) -> bool:
        self.released = True
        self.lease = None
        return True


def _environment(monkeypatch) -> None:
    monkeypatch.setenv(
        "DATA_PLATFORM_QMT_BINDING_MODULE", "realtime.providers.qmt.real_binding"
    )
    monkeypatch.setenv("DATA_PLATFORM_QMT_SUBSCRIPTION_MANIFEST_SHA256", "a" * 64)
    monkeypatch.setenv("DATA_PLATFORM_QMT_SDK_RELEASE", "approved-sdk")
    monkeypatch.setenv(
        "DATA_PLATFORM_QMT_FIELD_REVISION", "qmt-callback-envelope-v1"
    )


def test_binding_module_is_not_loaded_when_owner_lease_is_unavailable(
    monkeypatch,
) -> None:
    _environment(monkeypatch)
    loaded = False

    def load(_: str):
        nonlocal loaded
        loaded = True
        return object()

    with pytest.raises(RoleServiceError, match="held by another"):
        _run_controlled_qmt_binding(
            object(), Event(), controller=Controller(acquired=False), module_loader=load  # type: ignore[arg-type]
        )
    assert not loaded


def test_binding_receives_fenced_activation_and_publication_gate(monkeypatch) -> None:
    _environment(monkeypatch)
    controller = Controller()
    captured = {}

    class Binding:
        def run(self, *, stop_event: Event) -> None:
            assert not stop_event.is_set()

    def factory(output, *, activation, publication_gate):
        captured.update(
            output=output,
            activation=activation,
            publication_gate=publication_gate,
        )
        return Binding()

    _run_controlled_qmt_binding(
        "output",
        Event(),
        controller=controller,  # type: ignore[arg-type]
        module_loader=lambda _: SimpleNamespace(create_binding=factory),
    )

    assert captured["output"] == "output"
    assert captured["activation"].source_generation == 7
    assert captured["publication_gate"] is controller
    assert controller.ended
    assert controller.released


def test_lease_loss_sets_binding_stop_event(monkeypatch) -> None:
    _environment(monkeypatch)
    controller = Controller(renews=False)
    stop_event = Event()

    class Binding:
        def run(self, *, stop_event: Event) -> None:
            assert stop_event.wait(1)

    with pytest.raises(RoleServiceError, match="failed closed"):
        _run_controlled_qmt_binding(
            object(),
            stop_event,
            controller=controller,  # type: ignore[arg-type]
            module_loader=lambda _: SimpleNamespace(
                create_binding=lambda *_, **__: Binding()
            ),
        )
    assert controller.renew_total == 1
    assert stop_event.is_set()
    assert controller.fenced


def test_opt_in_source_control_waits_for_binding_readiness(monkeypatch) -> None:
    _environment(monkeypatch)
    monkeypatch.setenv('DATA_PLATFORM_QMT_CONTROL_ENDPOINT', 'ipc:///tmp/qmt-control-test')
    control_started, control_finished = Event(), Event()
    seen = {}
    def fake_runner(**kwargs):
        seen['runner'] = kwargs
        assert kwargs['ready'].wait(1)
        control_started.set()
        assert kwargs['stop'].wait(1)
        control_finished.set()
    monkeypatch.setattr('realtime.runtime.role_service.run_source_control', fake_runner)
    class Binding:
        def set_ready_callback(self, callback): self.ready_callback = callback
        def run(self, *, stop_event):
            assert not control_started.is_set()
            self.ready_callback()
            assert control_started.wait(1)
    _run_controlled_qmt_binding(object(), Event(), controller=Controller(),
        module_loader=lambda _: SimpleNamespace(create_binding=lambda *_, **__: Binding()))
    assert control_finished.is_set()
    assert seen['runner']['activation'].source_generation == 7


def test_control_endpoint_rejects_nonlocal_network(monkeypatch) -> None:
    _environment(monkeypatch)
    monkeypatch.setenv('DATA_PLATFORM_QMT_CONTROL_ENDPOINT', 'tcp://0.0.0.0:9999')
    with pytest.raises(RoleServiceError, match='control endpoint'):
        _run_controlled_qmt_binding(object(), Event(), controller=Controller(),
            module_loader=lambda _: SimpleNamespace(create_binding=lambda *_, **__: object()))


@pytest.mark.skipif(sys.platform == 'win32', reason='Unix IPC endpoint requires Linux')
def test_opt_in_owner_emits_control_after_ready_over_local_ipc(monkeypatch, tmp_path) -> None:
    from realtime.runtime.zmq_live_bus import ZmqLiveSubscriber
    _environment(monkeypatch)
    endpoint = f'ipc://{tmp_path}/control.sock'
    monkeypatch.setenv('DATA_PLATFORM_QMT_CONTROL_ENDPOINT', endpoint)
    stop, binding_ready = Event(), Event()
    errors = []
    class LeaseController(Controller):
        def guarded_control_send(self, send, **kwargs): return send()
    class Binding:
        def set_ready_callback(self, callback): self.ready = callback
        def run(self, *, stop_event):
            self.ready()
            binding_ready.set()
            assert stop_event.wait(5)
    def run():
        try:
            _run_controlled_qmt_binding(object(), stop, controller=LeaseController(),
                module_loader=lambda _: SimpleNamespace(create_binding=lambda *_, **__: Binding()))
        except Exception as exc:
            errors.append(exc)
    with ZmqLiveSubscriber((endpoint,), topics=('control.qmt.source.v1',), high_watermark=16) as sub:
        thread = Thread(target=run)
        thread.start()
        try:
            assert binding_ready.wait(2)
            messages = sub.poll(max_messages=1, timeout_ms=3500)
            assert len(messages) == 1
            assert messages[0].payload['kind'] == 'heartbeat'
            assert messages[0].payload['generation'] == 7
        finally:
            stop.set()
            thread.join(5)
        assert not thread.is_alive()
        assert not errors


def test_control_plane_exception_stops_binding_and_exits_failed(monkeypatch) -> None:
    _environment(monkeypatch)
    controller = Controller(renewal_error=ConnectionError("database unavailable"))
    stop_event = Event()

    class Binding:
        def run(self, *, stop_event: Event) -> None:
            assert stop_event.wait(1)

    with pytest.raises(RoleServiceError, match="failed closed"):
        _run_controlled_qmt_binding(
            object(),
            stop_event,
            controller=controller,  # type: ignore[arg-type]
            module_loader=lambda _: SimpleNamespace(
                create_binding=lambda *_, **__: Binding()
            ),
        )
    assert controller.renew_total == 1
    assert stop_event.is_set()
    assert controller.fenced
