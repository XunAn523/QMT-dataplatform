"""Only source adapters belong here; downstream real-time modules stay SDK-free."""

from realtime.providers.base import BoundSourceAdapter, SourceRawAdapter
from realtime.providers.callback_adapter import (
    ActiveProviderSession,
    ProviderAdapterError,
    ProviderCallback,
    ProviderCallbackAdapter,
    PublicationGate,
)
from realtime.providers.emt import EmtCallbackAdapter
from realtime.providers.qmt import (
    QMT_CALLBACK_ENCODING,
    QMT_CALLBACK_FIELD_REVISION,
    QmtCallbackAdapter,
    QmtNormalizationError,
    QmtNormalizationOutcome,
    QmtNormalizedEvent,
    QmtRawFactBridge,
    QmtRawFactBridgeError,
    QmtOwnerActivation,
    QmtSdkOwner,
    qmt_gap_to_frozen,
    qmt_raw_to_inbound_batch,
    normalize_qmt_callback,
    normalize_qmt_raw,
)
from realtime.providers.sdk_client import SdkSessionDescriptor, SdkSubscription, SourceSdkClient
from realtime.providers.ws_test_source import WsTestSourceError, WsTestSourceRegistry

__all__ = [
    "ActiveProviderSession",
    "BoundSourceAdapter",
    "EmtCallbackAdapter",
    "ProviderAdapterError",
    "ProviderCallback",
    "ProviderCallbackAdapter",
    "PublicationGate",
    "QmtCallbackAdapter",
    "QmtNormalizationError",
    "QmtNormalizationOutcome",
    "QmtNormalizedEvent",
    "QMT_CALLBACK_ENCODING",
    "QMT_CALLBACK_FIELD_REVISION",
    "QmtRawFactBridge",
    "QmtRawFactBridgeError",
    "QmtOwnerActivation",
    "QmtSdkOwner",
    "SdkSessionDescriptor",
    "SdkSubscription",
    "SourceSdkClient",
    "SourceRawAdapter",
    "WsTestSourceError",
    "WsTestSourceRegistry",
    "qmt_gap_to_frozen",
    "qmt_raw_to_inbound_batch",
    "normalize_qmt_callback",
    "normalize_qmt_raw",
]
