"""Run an optional source control socket on its owning thread.

SDK readiness and owner-lease checks are supplied by the caller. This loop
does not detect vendor delivery failures and is not wired to production yet.
"""
import math

from realtime.runtime.shared_source_control import SharedSourceControlPublisher


def run_source_control(*, publisher_factory, activation, ready, stop, guarded_send,
                       period_seconds: float, subscription_manifest_sha256=None) -> None:
    if (isinstance(period_seconds, bool) or not isinstance(period_seconds, (int, float))
            or not math.isfinite(period_seconds) or not 0 < period_seconds <= 60):
        raise ValueError('invalid source control heartbeat interval')
    while not ready.is_set():
        if stop.wait(min(period_seconds, 0.05)):
            return
    if stop.is_set():
        return
    with publisher_factory() as publisher:
        control = SharedSourceControlPublisher(publisher, session_id=activation.source_session_id,
                                               generation=activation.source_generation,
                                               subscription_manifest_sha256=subscription_manifest_sha256)
        while not stop.is_set():
            if not guarded_send(control.heartbeat):
                return
            if stop.wait(period_seconds):
                break
        if stop.is_set():
            guarded_send(control.disconnected)
