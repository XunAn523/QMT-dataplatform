from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.raw_callback_port import RecordingRawCallbackPort  # noqa: E402
from realtime.poller_owner.replay_callback_adapter import ReplayCallbackAdapter  # noqa: E402
from scripts.replay.build_raw_replay_manifest import (  # noqa: E402
    build_manifest_document,
    write_immutable_manifest,
)


FIXTURE_ROOT = REPOSITORY_ROOT / "realtime" / "tests" / "fixtures" / "replay" / "sealed"
PARITY_PATH = FIXTURE_ROOT / "subscription_parity_manifest.json"
INPUT_SPECS = {
    "l1tick": "l1tick.jsonl",
    "l2quote": "l2quote.jsonl",
    "l2order": "l2order.jsonl",
    "l2transaction": "l2transaction.jsonl",
}


class RawCallbackPortTest(unittest.TestCase):
    def test_replay_uses_the_port_boundary_without_adapter_specific_callback(self) -> None:
        manifest = build_manifest_document(
            input_root=FIXTURE_ROOT,
            subscription_parity_manifest_path=PARITY_PATH,
            trade_date="2026-08-21",
            manifest_id="step-three-port-fixture",
            created_at_utc="2026-08-21T00:00:00Z",
            input_specs=INPUT_SPECS,
        )
        with tempfile.TemporaryDirectory(prefix="data-platform-step03-") as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            write_immutable_manifest(manifest, manifest_path, FIXTURE_ROOT)
            adapter = ReplayCallbackAdapter(
                replay_manifest_path=manifest_path,
                subscription_parity_manifest_path=PARITY_PATH,
                input_root=FIXTURE_ROOT,
            )
            port = RecordingRawCallbackPort()
            adapter.replay_to(port, "burst")
        self.assertEqual([10, 20, 30, 40], [batch.callback_seq for batch in port.accepted_batches])
        self.assertEqual([1, 2, 1, 1], [len(batch.records) for batch in port.accepted_batches])


if __name__ == "__main__":
    unittest.main()
