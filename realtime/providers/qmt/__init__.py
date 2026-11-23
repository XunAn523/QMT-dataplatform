"""SDK-free QMT callback adapter contract; the Linux SDK binding is a later step."""

from realtime.providers.qmt.adapter import QmtCallbackAdapter, QmtNormalizationOutcome
from realtime.providers.qmt.normalizer import (
    QMT_CALLBACK_ENCODING,
    QMT_CALLBACK_FIELD_REVISION,
    QmtNormalizationError,
    QmtNormalizedEvent,
    normalize_qmt_callback,
    normalize_qmt_raw,
)
from realtime.providers.qmt.raw_fact_bridge import (
    QmtRawFactBridge,
    QmtRawFactBridgeError,
    qmt_gap_to_frozen,
    qmt_raw_to_inbound_batch,
)
from realtime.providers.qmt.sdk_owner import QmtOwnerActivation, QmtSdkOwner

__all__ = [
    "QmtCallbackAdapter",
    "QmtNormalizationOutcome",
    "QMT_CALLBACK_ENCODING",
    "QMT_CALLBACK_FIELD_REVISION",
    "QmtNormalizationError",
    "QmtNormalizedEvent",
    "QmtRawFactBridge",
    "QmtRawFactBridgeError",
    "QmtOwnerActivation",
    "QmtSdkOwner",
    "qmt_gap_to_frozen",
    "qmt_raw_to_inbound_batch",
    "normalize_qmt_callback",
    "normalize_qmt_raw",
]
