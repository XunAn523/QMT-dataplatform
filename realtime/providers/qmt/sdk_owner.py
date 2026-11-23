"""Production-only QMT owner call path; no vendor SDK package is imported here."""

from __future__ import annotations

from dataclasses import dataclass

from realtime.providers.callback_adapter import ProviderAdapterError
from realtime.providers.qmt.adapter import QmtCallbackAdapter
from realtime.providers.sdk_client import SdkSessionDescriptor, SdkSubscription, SourceSdkClient
from realtime.streaming.contracts import SourceActivationReason


@dataclass(frozen=True)
class QmtOwnerActivation:
    source_profile_ref: str
    source_session_id: str
    source_generation: int
    source_sdk_release: str
    source_field_schema_revision: str
    activation_reason: SourceActivationReason


class QmtSdkOwner:
    """Invoke only the retained real SDK connect/subscribe/unsubscribe/close surface."""

    def __init__(self, *, client: SourceSdkClient, adapter: QmtCallbackAdapter) -> None:
        if client.source_id != "qmt" or adapter.source_id != "qmt":
            raise ProviderAdapterError("QMT owner requires fixed source_id=qmt")
        self._client = client
        self._adapter = adapter
        self._session: SdkSessionDescriptor | None = None
        self._subscription: SdkSubscription | None = None
        self._source_session_id: str | None = None

    @property
    def active(self) -> bool:
        return self._session is not None

    def start(
        self,
        *,
        activation: QmtOwnerActivation,
        subscription: SdkSubscription,
    ) -> SdkSessionDescriptor:
        """Connect the real client, activate callback identity, then subscribe once."""
        if self.active:
            raise ProviderAdapterError("QMT SDK owner already has an active session")
        descriptor = self._client.connect(source_profile_ref=activation.source_profile_ref)
        if not descriptor.sdk_session_ref or not descriptor.sdk_release:
            self._client.close(descriptor)
            raise ProviderAdapterError("QMT SDK returned an invalid session descriptor")
        if (
            descriptor.sdk_release != activation.source_sdk_release
            or descriptor.field_schema_revision
            != activation.source_field_schema_revision
        ):
            self._client.close(descriptor)
            raise ProviderAdapterError(
                "QMT SDK release or field revision does not match approved activation"
            )
        try:
            self._adapter.activate_session(
                source_session_id=activation.source_session_id,
                source_generation=activation.source_generation,
                source_sdk_release=activation.source_sdk_release,
                source_field_schema_revision=activation.source_field_schema_revision,
                activation_reason=activation.activation_reason,
            )
            self._client.subscribe(descriptor, subscription)
        except Exception:
            try:
                self._client.close(descriptor)
            finally:
                if self._adapter.session is not None:
                    self._adapter.deactivate_session(
                        source_session_id=activation.source_session_id
                    )
            raise
        self._session = descriptor
        self._subscription = subscription
        self._source_session_id = activation.source_session_id
        return descriptor

    def stop(self) -> None:
        """Unsubscribe and close the exact active real SDK session."""
        if self._session is None or self._subscription is None or self._source_session_id is None:
            raise ProviderAdapterError("QMT SDK owner has no active session")
        session = self._session
        subscription = self._subscription
        source_session_id = self._source_session_id
        try:
            self._client.unsubscribe(session, subscription)
        finally:
            try:
                self._client.close(session)
            finally:
                self._adapter.deactivate_session(source_session_id=source_session_id)
                self._session = None
                self._subscription = None
                self._source_session_id = None


__all__ = ["QmtOwnerActivation", "QmtSdkOwner"]
