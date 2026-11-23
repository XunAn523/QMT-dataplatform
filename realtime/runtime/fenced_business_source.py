"""Candidate business-source pump combining control and data subscriptions.

This component neither starts an SDK nor proves vendor health. Deployment still
requires a verified control publisher, lifecycle wiring, downstream invalidation
and recovery of any messages lost before or during startup.
"""
from realtime.runtime.business_source_relay import BusinessSourceRelay
from realtime.runtime.ipc_stages import StagePumpResult
from realtime.runtime.shared_source_control import SharedSourceControlConsumer
from realtime.runtime.source_epoch_fence import SourceEpochFence


class FencedBusinessSourceError(RuntimeError):
    pass


class FencedBusinessSource:
    def __init__(self, *, lane, raw_subscriber, control_subscriber, publisher,
                 fence: SourceEpochFence, clock, shard_count=1,
                 expected_replica='qmt-source-control'):
        if not isinstance(fence, SourceEpochFence) or not callable(clock):
            raise FencedBusinessSourceError('invalid source fence or monotonic clock')
        self._fence, self._clock = fence, clock
        self._control = SharedSourceControlConsumer(control_subscriber, fence=fence,
                                                    expected_replica=expected_replica)
        self._relay = BusinessSourceRelay(lane=lane, subscriber=raw_subscriber,
                                          publisher=publisher, shard_count=shard_count,
                                          authorize=self._allow)
        self._was_active = False
        self._failed = False

    @property
    def observed_control(self) -> bool:
        """A control heartbeat was observed; it is not market-data readiness."""
        return self._was_active

    def _allow(self, fact):
        return (self._fence.allows_symbol(fact.symbol)
                and self._fence.allows_epoch(session_id=fact.source_session_id,
                                              generation=fact.source_generation,
                                              now_ns=self._clock()))

    def pump(self, *, max_messages: int, timeout_ms: int = 0) -> StagePumpResult:
        if self._failed:
            raise FencedBusinessSourceError('business source failed')
        try:
            self._control.pump(now_ns=self._clock(), max_messages=max_messages, timeout_ms=0)
            if not self._fence.transport_available(now_ns=self._clock()):
                if self._was_active:
                    raise FencedBusinessSourceError('shared source control unavailable')
                return StagePumpResult(0, 0)
            self._was_active = True
            return self._relay.pump(max_messages=max_messages, timeout_ms=timeout_ms)
        except Exception as exc:
            self._failed = True
            raise FencedBusinessSourceError(str(exc)) from exc
