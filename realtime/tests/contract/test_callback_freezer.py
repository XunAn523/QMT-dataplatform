from __future__ import annotations

import base64
import copy
import sys
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.fast_ingress.python.callback_freezer import (  # noqa: E402
    LANES,
    CallbackFreezeError,
    FreezeTimestamp,
    FourLaneIngress,
    FrozenRawCallbackPort,
    FrozenRawGap,
    FrozenRawFrame,
    PublishDisposition,
    SequenceAssignmentMode,
)
from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    InboundCallbackBatch,
    InboundCallbackRecord,
    ReplayCallbackAdapter,
)
from scripts.replay.build_raw_replay_manifest import (  # noqa: E402
    build_manifest_document,
    write_immutable_manifest,
)
from scripts.verify.verify_raw_contract import validate_document  # noqa: E402


FIXTURE_ROOT = REPOSITORY_ROOT / "realtime" / "tests" / "fixtures" / "replay" / "sealed"
PARITY_PATH = FIXTURE_ROOT / "subscription_parity_manifest.json"
INPUT_SPECS = {
    "l1tick": "l1tick.jsonl",
    "l2quote": "l2quote.jsonl",
    "l2order": "l2order.jsonl",
    "l2transaction": "l2transaction.jsonl",
}


class QueueTimestamps:
    def __init__(self) -> None:
        self.calls = 0

    def capture(self) -> FreezeTimestamp:
        self.calls += 1
        return FreezeTimestamp(mono_ns=self.calls * 1_000, utc_ns=self.calls * 10_000)


class ScriptedLane:
    def __init__(self, outcomes: list[PublishDisposition] | None = None) -> None:
        self._outcomes = outcomes or []
        self.attempts: list[FrozenRawFrame] = []

    def try_publish(self, frame: FrozenRawFrame) -> PublishDisposition:
        self.attempts.append(frame)
        if self._outcomes:
            return self._outcomes.pop(0)
        return PublishDisposition.PUBLISHED


class ScriptedGapPublisher:
    def __init__(self, outcomes: list[PublishDisposition] | None = None) -> None:
        self._outcomes = outcomes or []
        self.attempts: list[FrozenRawGap] = []

    def try_publish_gap(self, gap: FrozenRawGap) -> PublishDisposition:
        self.attempts.append(gap)
        if self._outcomes:
            return self._outcomes.pop(0)
        return PublishDisposition.PUBLISHED


def build_adapter() -> ReplayCallbackAdapter:
    with tempfile.TemporaryDirectory(prefix="data-platform-step06-") as temporary_directory:
        manifest_path = Path(temporary_directory) / "manifest.json"
        document = build_manifest_document(
            input_root=FIXTURE_ROOT,
            subscription_parity_manifest_path=PARITY_PATH,
            trade_date="2026-08-21",
            manifest_id="step06-replay-fixture",
            created_at_utc="2026-08-21T00:00:00Z",
            input_specs=INPUT_SPECS,
        )
        write_immutable_manifest(document, manifest_path, FIXTURE_ROOT)
        return ReplayCallbackAdapter(
            replay_manifest_path=manifest_path,
            subscription_parity_manifest_path=PARITY_PATH,
            input_root=FIXTURE_ROOT,
        )


class CallbackFreezerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.lanes = {lane: ScriptedLane() for lane in LANES}
        self.timestamps = QueueTimestamps()
        self.gaps = ScriptedGapPublisher()
        self.port = FrozenRawCallbackPort(
            ingress=FourLaneIngress(self.lanes),
            gap_publisher=self.gaps,
            timestamps=self.timestamps,
            max_records_per_callback=4,
            max_payload_bytes=1_024,
        )

    def test_replay_freezes_payloads_and_preserves_callback_lane_record_evidence(self) -> None:
        adapter = build_adapter()
        for batch in adapter.batches:
            self.port.accept_inbound_batch(batch)
        self.assertEqual(4, self.timestamps.calls)
        self.assertEqual((1,), tuple(frame.callback_seq for frame in self.lanes["l1tick"].attempts))
        self.assertEqual((2, 2), tuple(frame.callback_seq for frame in self.lanes["l2quote"].attempts))
        self.assertEqual((0, 1), tuple(frame.document["record_index"] for frame in self.lanes["l2quote"].attempts))
        self.assertEqual((1, 2), tuple(frame.lane_seq for frame in self.lanes["l2quote"].attempts))
        for batch in adapter.batches:
            for source_record in batch.records:
                target = next(
                    frame
                    for frame in self.lanes[source_record.lane].attempts
                    if frame.document["source_metadata"]["recorded_callback_seq"] == batch.callback_seq
                    and frame.document["record_index"] == source_record.record_index
                )
                expected_payload = base64.b64decode(source_record.raw_frame["raw_payload_base64"])
                self.assertEqual(expected_payload, target.raw_payload)
                self.assertEqual(source_record.raw_frame["payload_hash_blake3"], target.document["payload_hash_blake3"])
                self.assertEqual(source_record.raw_frame["lane_seq"], target.document["source_metadata"]["recorded_lane_seq"])
                self.assertEqual([], validate_document("raw_frame", target.to_contract_document()))
        self.assertEqual((), tuple(self.gaps.attempts))

    def test_full_lane_emits_an_exact_gap_without_retrying_or_blocking_other_lanes(self) -> None:
        self.lanes["l2quote"] = ScriptedLane([PublishDisposition.FULL, PublishDisposition.FULL])
        self.port = FrozenRawCallbackPort(
            ingress=FourLaneIngress(self.lanes),
            gap_publisher=self.gaps,
            timestamps=self.timestamps,
            max_records_per_callback=4,
            max_payload_bytes=1_024,
        )
        adapter = build_adapter()
        for batch in adapter.batches[:2]:
            self.port.accept_inbound_batch(batch)
        result = self.port.last_result
        assert result is not None
        self.assertEqual(1, len(self.lanes["l1tick"].attempts))
        self.assertEqual(2, len(self.lanes["l2quote"].attempts))
        self.assertEqual(0, len(self.lanes["l2order"].attempts))
        self.assertEqual(0, len(self.lanes["l2transaction"].attempts))
        self.assertEqual(2, len(self.gaps.attempts))
        self.assertEqual(2, result.ingress_full_count)
        self.assertEqual(2, result.published_gap_count)
        self.assertEqual(0, result.unreported_gap_count)
        self.assertEqual((1, 2), tuple(gap.document["lane_seq_start"] for gap in self.gaps.attempts))
        for gap in self.gaps.attempts:
            self.assertEqual([], validate_document("raw_gap", gap.to_contract_document()))
        for batch in adapter.batches[2:]:
            self.port.accept_inbound_batch(batch)
        self.assertEqual(1, len(self.lanes["l2order"].attempts))
        self.assertEqual(1, len(self.lanes["l2transaction"].attempts))

    def test_full_gap_sink_is_counted_without_an_inline_retry(self) -> None:
        self.lanes["l1tick"] = ScriptedLane([PublishDisposition.FULL])
        self.gaps = ScriptedGapPublisher([PublishDisposition.FULL])
        self.port = FrozenRawCallbackPort(
            ingress=FourLaneIngress(self.lanes),
            gap_publisher=self.gaps,
            timestamps=self.timestamps,
            max_records_per_callback=4,
            max_payload_bytes=1_024,
        )
        self.port.accept_inbound_batch(build_adapter().batches[0])
        result = self.port.last_result
        assert result is not None
        self.assertEqual(1, len(self.lanes["l1tick"].attempts))
        self.assertEqual(1, len(self.gaps.attempts))
        self.assertEqual(1, result.unreported_gap_count)

    def test_invalid_payload_rejects_entire_batch_before_any_publish(self) -> None:
        batch = build_adapter().batches[0]
        altered = copy.deepcopy(dict(batch.records[0].raw_frame))
        altered["payload_hash_blake3"] = "0" * 64
        invalid_record = InboundCallbackRecord(
            lane=batch.records[0].lane,
            record_index=0,
            raw_frame=MappingProxyType(altered),
        )
        invalid_batch = replace(batch, records=(invalid_record,))
        with self.assertRaisesRegex(CallbackFreezeError, "payload hash"):
            self.port.accept_inbound_batch(invalid_batch)
        self.assertEqual(0, sum(len(lane.attempts) for lane in self.lanes.values()))
        self.assertEqual(0, len(self.gaps.attempts))

    def test_mismatched_lane_or_routing_evidence_is_rejected_before_any_publish(self) -> None:
        batch = build_adapter().batches[0]
        mismatched_lane = InboundCallbackRecord(
            lane="l2quote",
            record_index=0,
            raw_frame=batch.records[0].raw_frame,
        )
        with self.assertRaisesRegex(CallbackFreezeError, "lane does not match"):
            self.port.accept_inbound_batch(replace(batch, records=(mismatched_lane,)))
        altered = copy.deepcopy(dict(batch.records[0].raw_frame))
        altered["subscription_config_hash"] = "0" * 64
        mismatched_routing = InboundCallbackRecord(
            lane="l1tick",
            record_index=0,
            raw_frame=MappingProxyType(altered),
        )
        with self.assertRaisesRegex(CallbackFreezeError, "routing evidence"):
            self.port.accept_inbound_batch(replace(batch, records=(mismatched_routing,)))
        self.assertEqual(0, sum(len(lane.attempts) for lane in self.lanes.values()))

    def test_generation_change_starts_a_new_lane_sequence_domain(self) -> None:
        first_batch = build_adapter().batches[0]
        self.port.accept_inbound_batch(first_batch)
        source = dict(first_batch.records[0].raw_frame)
        source["generation"] = 8
        source["callback_seq"] = 1
        source["lane_seq"] = 1
        next_record = InboundCallbackRecord(
            lane="l1tick",
            record_index=0,
            raw_frame=MappingProxyType(source),
        )
        next_batch = InboundCallbackBatch(
            callback_seq=1,
            generation=8,
            trade_date=first_batch.trade_date,
            subscription_config_hash=first_batch.subscription_config_hash,
            recorded_at_mono_ns=first_batch.recorded_at_mono_ns + 1,
            records=(next_record,),
        )
        self.port.accept_inbound_batch(next_batch)
        frames = self.lanes["l1tick"].attempts
        self.assertEqual((7, 8), tuple(frame.generation for frame in frames))
        self.assertEqual((1, 1), tuple(frame.lane_seq for frame in frames))

    def test_recorded_sequence_mode_preserves_sealed_replay_sequence_values(self) -> None:
        port = FrozenRawCallbackPort(
            ingress=FourLaneIngress(self.lanes),
            gap_publisher=self.gaps,
            timestamps=self.timestamps,
            max_records_per_callback=4,
            max_payload_bytes=1_024,
            sequence_assignment_mode=SequenceAssignmentMode.REPLAY_RECORDED,
        )
        for batch in build_adapter().batches:
            port.accept_inbound_batch(batch)
        self.assertEqual((10,), tuple(frame.callback_seq for frame in self.lanes["l1tick"].attempts))
        self.assertEqual((20, 20), tuple(frame.callback_seq for frame in self.lanes["l2quote"].attempts))


if __name__ == "__main__":
    unittest.main()
