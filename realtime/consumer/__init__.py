"""Reference decoders and helpers for realtime data-platform consumers."""

from realtime.consumer.auth import ConsumerAuthenticationError, MtlsTokenProvider

from realtime.consumer.raw_binary import (
    RAW_BINARY_CONTRACT,
    RawBinaryFrame,
    RawBinaryFrameError,
    decode_raw_binary_frame,
    encode_raw_binary_frame,
)
from realtime.consumer.session import (
    BoundedEventBuffer,
    CoalescingJsonResumeStore,
    ConsumerBackpressureError,
    ConsumerMessage,
    ConsumerProtocolError,
    ConsumerResyncRequired,
    checkpoint_processed,
    decode_realtime_message,
    read_session,
)

__all__ = [
    "ConsumerAuthenticationError",
    "MtlsTokenProvider",
    "RAW_BINARY_CONTRACT",
    "RawBinaryFrame",
    "RawBinaryFrameError",
    "decode_raw_binary_frame",
    "encode_raw_binary_frame",
    "BoundedEventBuffer",
    "CoalescingJsonResumeStore",
    "ConsumerBackpressureError",
    "ConsumerMessage",
    "ConsumerProtocolError",
    "ConsumerResyncRequired",
    "checkpoint_processed",
    "decode_realtime_message",
    "read_session",
]
