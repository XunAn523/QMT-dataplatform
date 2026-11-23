from threading import Event, Thread
from types import SimpleNamespace

from realtime.runtime.source_control_runner import run_source_control


class Publisher:
    def __init__(self):
        self.events = []
        self.first = Event()
    def __enter__(self): return self
    def __exit__(self, *args): pass
    def try_publish(self, topic, *, sequence, payload):
        self.events.append(payload['kind'])
        self.first.set()
        return True


def test_no_heartbeat_before_ready_and_disconnect_when_stopping():
    ready, stop = Event(), Event()
    publisher = Publisher()
    activation = SimpleNamespace(source_session_id='s1', source_generation=1)
    thread = Thread(target=run_source_control, kwargs=dict(
        publisher_factory=lambda: publisher, activation=activation, ready=ready,
        stop=stop, guarded_send=lambda send: send(), period_seconds=0.01))
    thread.start()
    assert not publisher.first.wait(0.05)
    ready.set()
    assert publisher.first.wait(1)
    stop.set()
    thread.join(1)
    assert not thread.is_alive()
    assert publisher.events[0] == 'heartbeat'
    assert publisher.events[-1] == 'disconnected'


def test_lost_lease_prohibits_further_control_messages():
    ready, stop = Event(), Event()
    publisher = Publisher()
    activation = SimpleNamespace(source_session_id='s1', source_generation=1)
    ready.set()
    run_source_control(publisher_factory=lambda: publisher, activation=activation,
                       ready=ready, stop=stop, guarded_send=lambda send: False,
                       period_seconds=0.01)
    assert publisher.events == []


def test_stop_before_ready_never_binds_control_endpoint():
    ready, stop = Event(), Event()
    stop.set()
    called = []
    run_source_control(publisher_factory=lambda: called.append(True),
                       activation=SimpleNamespace(source_session_id='s1', source_generation=1),
                       ready=ready, stop=stop, guarded_send=lambda send: send(),
                       period_seconds=0.01)
    assert not called
