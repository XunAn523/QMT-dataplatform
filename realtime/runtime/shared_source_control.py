"""Candidate bounded control messages for a single shared SDK owner.

The sender must run on the socket-owning thread and only while the SDK owner
lease is valid. Receiver access to this stream must be restricted to trusted
local endpoints; replica identifiers are not cryptographic authentication.
Control liveness does not assert that a vendor delivers market data. Neither
side is wired to production by this module.
"""

from __future__ import annotations

from realtime.runtime.source_epoch_fence import SourceEpochFence
import re
import time

TOPIC = 'control.qmt.source.v1'
SCHEMA = 'shared-source-control.v1'


class SourceControlError(RuntimeError):
    """The shared source control stream is unsafe to continue."""


def _valid_session(session_id, generation):
    return (isinstance(session_id, str) and bool(session_id) and len(session_id) <= 128
            and type(generation) is int and generation > 0)


class SharedSourceControlPublisher:
    def __init__(self, publisher, *, session_id: str, generation: int, subscription_manifest_sha256=None):
        if not _valid_session(session_id, generation):
            raise SourceControlError('invalid source epoch')
        self._publisher, self._session, self._generation = publisher, session_id, generation
        self._sequence = 0
        self._failed = False
        if subscription_manifest_sha256 is not None and (not isinstance(subscription_manifest_sha256, str)
                or not re.fullmatch(r'[0-9a-f]{64}', subscription_manifest_sha256)):
            raise SourceControlError('invalid subscription manifest hash')
        self._manifest = subscription_manifest_sha256

    def _send(self, kind):
        if self._failed:
            raise SourceControlError('source control publisher failed or closed')
        self._sequence += 1
        payload = {'schema': SCHEMA, 'kind': kind,
                   'session_id': self._session, 'generation': self._generation}
        if self._manifest is not None:
            payload.update(schema='shared-source-control.v2', subscription_manifest_sha256=self._manifest)
        try:
            accepted = self._publisher.try_publish(TOPIC, sequence=self._sequence, payload=payload)
        except Exception:
            self._failed = True
            raise
        if accepted is not True or kind == 'disconnected':
            self._failed = True
        return accepted is True

    def heartbeat(self):
        return self._send('heartbeat')

    def disconnected(self):
        return self._send('disconnected')


class SharedSourceControlConsumer:
    def __init__(self, subscriber, *, fence: SourceEpochFence, expected_replica: str,
                 expected_manifest_sha256=None):
        if not isinstance(fence, SourceEpochFence) or not isinstance(expected_replica, str) or not expected_replica:
            raise SourceControlError('invalid control consumer')
        self._subscriber, self._fence, self._expected = subscriber, fence, expected_replica
        self._generation = 0
        self._boot_epoch: str | None = None
        self._failed = False
        self.invalidations = 0
        if expected_manifest_sha256 is not None and (not isinstance(expected_manifest_sha256, str)
                or not re.fullmatch(r'[0-9a-f]{64}', expected_manifest_sha256)):
            raise SourceControlError('invalid expected subscription manifest')
        self._expected_manifest = expected_manifest_sha256
        self.manifest_verified = False
        self.last_pump_ns = None
        self.pump_gap_max_ns = 0
        self.pump_duration_max_ns = 0
        self.messages_total = 0

    def pump(self, *, now_ns: int, max_messages: int, timeout_ms: int = 0) -> int:
        if self._failed:
            raise SourceControlError('source control consumer failed')
        if type(max_messages) is not int or max_messages <= 0:
            raise SourceControlError('invalid control batch size')
        consumed = 0
        started = time.monotonic_ns()
        if self.last_pump_ns is not None:
            self.pump_gap_max_ns = max(self.pump_gap_max_ns, now_ns - self.last_pump_ns)
        self.last_pump_ns = now_ns
        try:
            for message in self._subscriber.poll(max_messages=max_messages, timeout_ms=timeout_ms):
                if message.producer_replica_id != self._expected:
                    raise SourceControlError('unexpected control producer')
                payload = message.payload
                v2 = isinstance(payload, dict) and payload.get('schema') == 'shared-source-control.v2'
                fields = {'schema', 'kind', 'session_id', 'generation'}
                if v2:
                    fields.add('subscription_manifest_sha256')
                if (message.topic != TOPIC or not isinstance(payload, dict)
                        or set(payload) != fields
                        or payload['schema'] not in {SCHEMA, 'shared-source-control.v2'}
                        or payload['kind'] not in {'heartbeat', 'disconnected'}
                        or not _valid_session(payload['session_id'], payload['generation'])
                        or not isinstance(message.producer_boot_epoch, str)
                        or not message.producer_boot_epoch):
                    raise SourceControlError('invalid control message')
                supplied_manifest = payload.get('subscription_manifest_sha256')
                if v2 and (not isinstance(supplied_manifest, str) or not re.fullmatch(r'[0-9a-f]{64}', supplied_manifest)):
                    raise SourceControlError('invalid control subscription manifest')
                if self._expected_manifest is not None and supplied_manifest != self._expected_manifest:
                    raise SourceControlError('source subscription manifest does not match consumer')
                self.manifest_verified = v2 and supplied_manifest == self._expected_manifest
                generation = payload['generation']
                if generation == self._generation and message.producer_boot_epoch != self._boot_epoch:
                    raise SourceControlError('source control boot epoch changed without generation')
                if message.gap_start is not None or message.gap_end is not None:
                    # Any lost control transition may hide a disconnect; a new
                    # heartbeat can only re-establish transport availability.
                    self._fence.disconnected(now_ns=now_ns)
                    self.invalidations += 1
                if self._generation and generation > self._generation:
                    self.invalidations += 1
                self._fence.heartbeat(session_id=payload['session_id'], generation=generation,
                                      sequence=message.sequence, now_ns=now_ns)
                if payload['kind'] == 'disconnected':
                    self._fence.disconnected(now_ns=now_ns)
                    self.invalidations += 1
                    self.manifest_verified = False
                self._generation, self._boot_epoch = generation, message.producer_boot_epoch
                consumed += 1
                self.messages_total += 1
        except Exception:
            self._failed = True
            self.invalidations += 1
            self.manifest_verified = False
            self._fence.disconnected(now_ns=now_ns)
            raise
        finally:
            self.pump_duration_max_ns = max(self.pump_duration_max_ns, time.monotonic_ns() - started)
        return consumed

    def diagnostics(self):
        return dict(last_pump_mono_ns=self.last_pump_ns, pump_gap_max_ns=self.pump_gap_max_ns,
                    pump_duration_max_ns=self.pump_duration_max_ns, messages_total=self.messages_total,
                    invalidations=self.invalidations, manifest_verified=self.manifest_verified)
