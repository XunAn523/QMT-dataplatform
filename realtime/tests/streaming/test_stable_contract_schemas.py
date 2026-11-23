from __future__ import annotations

import json
from pathlib import Path

from jsonschema import Draft202012Validator


CONTRACT_ROOT = Path(__file__).resolve().parents[3] / "contracts" / "realtime"


SAMPLES = {
    "raw_frame.schema.json": {
        "source_session_id": "qmt-session",
        "source_generation": 1,
        "source_sequence": 1,
        "feed_sequence": 1,
        "feed_kind": "l2_quote",
        "symbol": "688525.SH",
        "exchange": "SH",
        "received_at_utc_ns": 1,
        "payload_encoding": "qmt-json-lossless",
        "raw_payload_base64": "e30=",
        "payload_hash_sha256": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
        "source_sdk_release": "fixture",
        "source_field_schema_revision": "fixture",
        "metadata": {},
    },
    "raw_gap.schema.json": {
        "source_session_id": "qmt-session",
        "source_generation": 1,
        "feed_kind": "l2_quote",
        "symbol": "688525.SH",
        "source_sequence_start": 3,
        "source_sequence_end": 3,
        "sequence_start": 1,
        "sequence_end": 2,
        "reason": "source_disconnect",
        "detected_at_utc_ns": 1,
    },
    "source_subscription_manifest.schema.json": {
        "source_id": "qmt",
        "feeds": ["l2_quote"],
        "markets": ["SH"],
        "depth": 10,
        "field_schema_revision": "fixture",
        "configuration_hash": "a" * 64,
    },
    "realtime_ws_envelope.schema.json": {
        "event_type": "raw.frame",
        "event_id": "evt-1",
        "source_id": "qmt",
        "stream": "raw",
        "published_at_utc_ns": 1,
        "payload": {},
        "resume_token": "signed-token",
    },
    "l2_snapshot.schema.json": {
        "source_id": "qmt",
        "source_session_id": "qmt-session",
        "symbol": "688525.SH",
        "exchange": "SH",
        "source_generation": 1,
        "depth": 10,
        "fit_revision": "book-state",
        "field_schema_revision": "fixture",
        "quality_state": "READY",
        "quality": "COMPLETE",
        "quality_reasons": [],
        "event_time_ns": 1,
        "received_at_utc_ns": 1,
        "input_sequence": 1,
        "source_sequence": 1,
        "book_sequence": 1,
        "trigger_feed": "l2_quote",
        "trigger_event_id": "raw-1",
        "calibrated_by_quote": True,
        "input_feed_sequences": {"l2_quote": 1},
        "quality_reason": None,
        "bids": [
            {"level": level, "price": 10.0 if level == 1 else 0.0, "quantity": 1.0 if level == 1 else 0.0}
            for level in range(1, 11)
        ],
        "asks": [
            {"level": level, "price": 10.1 if level == 1 else 0.0, "quantity": 1.0 if level == 1 else 0.0}
            for level in range(1, 11)
        ],
        "lineage_sequence_start": 1,
        "lineage_sequence_end": 1,
    },
    "realtime_bar.schema.json": {
        "source_id": "qmt",
        "source_session_id": "qmt-session",
        "symbol": "688525.SH",
        "exchange": "SH",
        "source_generation": 1,
        "input_feed_kind": "l1_tick",
        "period": "1m",
        "trading_date": "2026-09-11",
        "session_name": "continuous_am",
        "calendar_revision": "cn-a-session-template-v1",
        "allowed_lateness_ns": 30000000000,
        "bar_start_ns": 0,
        "bar_end_ns": 60_000_000_000,
        "bar_label_ns": 60_000_000_000,
        "open": 10.0,
        "high": 10.1,
        "low": 10.0,
        "close": 10.1,
        "volume": 2.0,
        "amount": 20.1,
        "status": "FORMING",
        "quality": "COMPLETE",
        "quality_reasons": [],
        "revision": 1,
        "bar_algorithm_revision": "trade-aggregate",
        "lineage_sequence_start": 1,
        "lineage_sequence_end": 1,
        "lineage_generation_start": 1,
        "lineage_generation_end": 1,
        "lineage_current_generation_sequence_end": 1,
    },
    "realtime_bar_quarantined.schema.json": {
        "source_id": "qmt",
        "source_session_id": "qmt-session",
        "symbol": "688525.SH",
        "exchange": "SH",
        "source_generation": 1,
        "status": "QUARANTINED",
        "reason": "input_feed_not_approved",
        "input_feed_kind": "l2_order",
        "approved_input_feed_kind": "l1_tick",
        "event_time_ns": 1,
        "received_at_utc_ns": 1,
        "calendar_revision": "cn-a-session-template-v1",
        "lineage_sequence_start": 1,
        "lineage_sequence_end": 1,
    },
    "raw_ws_binary_header.schema.json": {
        "binary_contract": "realtime_raw_ws_binary.v1",
        "event_type": "raw.frame",
        "event_id": "raw-event",
        "subscription_id": "sub-1",
        "source_id": "qmt",
        "stream": "raw",
        "published_at_utc_ns": 1,
        "payload": {
            "source_session_id": "qmt-session",
            "source_generation": 1,
            "source_sequence": 1,
            "feed_sequence": 1,
            "feed_kind": "l2_quote",
            "symbol": "688525.SH",
            "exchange": "SH",
            "received_at_utc_ns": 1,
            "payload_encoding": "qmt-json-lossless",
            "raw_payload_length": 2,
            "payload_hash_sha256": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a",
            "source_sdk_release": "fixture",
            "source_field_schema_revision": "fixture",
            "metadata": {},
        },
    },
}


def test_stable_contract_schemas_validate_and_keep_version_out_of_public_identifiers() -> None:
    for filename, sample in SAMPLES.items():
        schema = json.loads((CONTRACT_ROOT / filename).read_text(encoding="utf-8"))
        Draft202012Validator.check_schema(schema)
        Draft202012Validator(schema).validate(sample)
        assert ".v" not in schema["$id"]
        assert "/v" not in schema["$id"]
