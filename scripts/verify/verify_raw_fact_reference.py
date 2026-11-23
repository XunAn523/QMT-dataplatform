#!/usr/bin/env python3
"""Compare replayed raw frames with their sealed callback evidence exactly."""

from __future__ import annotations

import base64
from collections.abc import Iterable, Mapping

from realtime.fast_ingress.python.callback_freezer import FrozenRawFrame, FrozenRawGap
from realtime.poller_owner.replay_callback_adapter import InboundCallbackBatch
from scripts.verify.verify_raw_contract import validate_document


def verify_raw_fact_reference(
    batches: Iterable[InboundCallbackBatch],
    frames: Iterable[FrozenRawFrame],
    gaps: Iterable[FrozenRawGap] = (),
) -> list[str]:
    """Return differences in payload, hash, callback batch, and recorded ordering proof."""
    expected: dict[tuple[int, int, int], Mapping[str, object]] = {}
    batch_timestamp: dict[tuple[int, int], tuple[int, int]] = {}
    for batch in batches:
        key = (batch.generation, batch.callback_seq)
        source_documents = tuple(record.raw_frame for record in batch.records)
        batch_timestamp[key] = (
            min(int(document["received_at_mono_ns"]) for document in source_documents),
            min(int(document["received_at_utc_ns"]) for document in source_documents),
        )
        for record in batch.records:
            expected[(batch.generation, batch.callback_seq, record.record_index)] = record.raw_frame

    actual = tuple(frames)
    errors: list[str] = []
    observed: set[tuple[int, int, int]] = set()
    for frame in actual:
        document = frame.to_contract_document()
        errors.extend(f"frame: {error}" for error in validate_document("raw_frame", document))
        metadata = document["source_metadata"]
        recorded_callback = metadata.get("recorded_callback_seq")
        identity = (frame.generation, int(recorded_callback or -1), int(document["record_index"]))
        source = expected.get(identity)
        if source is None:
            errors.append(f"unexpected replay frame {identity}")
            continue
        if identity in observed:
            errors.append(f"duplicate replay frame {identity}")
            continue
        observed.add(identity)
        comparison_fields = (
            "contract_version", "lane", "generation", "callback_seq", "lane_seq", "record_index",
            "callback_batch_size", "trade_date", "market_key", "symbol", "exchange", "subscription_id",
            "subscription_config_hash", "payload_encoding", "raw_payload_base64", "payload_hash_blake3",
        )
        for field in comparison_fields:
            if document[field] != source[field]:
                errors.append(f"{identity}: {field} differs from sealed reference")
        if frame.raw_payload != base64.b64decode(str(source["raw_payload_base64"]), validate=True):
            errors.append(f"{identity}: decoded raw payload differs from sealed reference")
        if metadata.get("recorded_lane_seq") != source["lane_seq"]:
            errors.append(f"{identity}: recorded_lane_seq differs from sealed reference")
        timestamp = batch_timestamp[(frame.generation, frame.callback_seq)]
        if (document["received_at_mono_ns"], document["received_at_utc_ns"]) != timestamp:
            errors.append(f"{identity}: callback t0 does not match the recorded batch boundary")
    explained_missing: set[tuple[int, int, int]] = set()
    for gap in gaps:
        document = gap.to_contract_document()
        if document.get("reason") != "ingress_full":
            continue
        generation = int(document["generation"])
        callback_start = int(document["callback_seq_start"])
        callback_end = int(document["callback_seq_end"])
        lane_start = int(document["lane_seq_start"])
        lane_end = int(document["lane_seq_end"])
        lane = document["lane"]
        for identity, source in expected.items():
            if (
                identity[0] == generation
                and callback_start <= identity[1] <= callback_end
                and lane_start <= int(source["lane_seq"]) <= lane_end
                and source["lane"] == lane
            ):
                explained_missing.add(identity)
    missing = sorted(set(expected) - observed - explained_missing)
    errors.extend(f"missing replay frame {identity}" for identity in missing)
    return errors


if __name__ == "__main__":
    raise SystemExit("verify_raw_fact_reference is a library verifier; invoke it from replay acceptance tests")
