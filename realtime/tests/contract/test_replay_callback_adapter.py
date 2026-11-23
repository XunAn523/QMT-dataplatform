from __future__ import annotations

import copy
import sys
import tempfile
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    ReplayCallbackAdapter,
    ReplayValidationError,
    _load_jsonl,
    _validate_complete_callback_batches,
    sha256_file,
)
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


def build_fixture_manifest() -> dict[str, object]:
    return build_manifest_document(
        input_root=FIXTURE_ROOT,
        subscription_parity_manifest_path=PARITY_PATH,
        trade_date="2026-08-21",
        manifest_id="sealed-fixture-replay-0001",
        created_at_utc="2026-08-21T00:00:00Z",
        input_specs=INPUT_SPECS,
    )


class ReplayCallbackAdapterTest(unittest.TestCase):
    def test_reconstructs_callback_batches_and_pacing(self) -> None:
        with tempfile.TemporaryDirectory(prefix="data-platform-step02-") as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            write_immutable_manifest(build_fixture_manifest(), manifest_path, FIXTURE_ROOT)
            adapter = ReplayCallbackAdapter(
                replay_manifest_path=manifest_path,
                subscription_parity_manifest_path=PARITY_PATH,
                input_root=FIXTURE_ROOT,
            )
            self.assertEqual((10, 20, 30, 40), tuple(batch.callback_seq for batch in adapter.batches))
            self.assertEqual((0, 1), tuple(record.record_index for record in adapter.batches[1].records))
            self.assertEqual(
                (0, 100, 300, 500),
                tuple(emission.delay_before_ns for emission in adapter.iter_emissions("as-recorded")),
            )
            self.assertEqual(
                (0, 0, 0, 0),
                tuple(emission.delay_before_ns for emission in adapter.iter_emissions("burst")),
            )
            self.assertEqual(
                (0, 100, 250, 250),
                tuple(
                    emission.delay_before_ns
                    for emission in adapter.iter_emissions("peak", peak_interval_ns=250)
                ),
            )
            delivered: list[int] = []
            adapter.replay(lambda batch: delivered.append(batch.callback_seq), "burst")
            self.assertEqual([10, 20, 30, 40], delivered)

    def test_sealed_inputs_remain_unchanged_and_output_is_immutable(self) -> None:
        sealed_paths = tuple(FIXTURE_ROOT / relative_path for relative_path in INPUT_SPECS.values())
        hashes_before = {path.name: sha256_file(path) for path in sealed_paths}
        with tempfile.TemporaryDirectory(prefix="data-platform-step02-") as temporary_directory:
            manifest_path = Path(temporary_directory) / "manifest.json"
            manifest = build_fixture_manifest()
            write_immutable_manifest(manifest, manifest_path, FIXTURE_ROOT)
            with self.assertRaises(FileExistsError):
                write_immutable_manifest(manifest, manifest_path, FIXTURE_ROOT)
            ReplayCallbackAdapter(
                replay_manifest_path=manifest_path,
                subscription_parity_manifest_path=PARITY_PATH,
                input_root=FIXTURE_ROOT,
            )
        hashes_after = {path.name: sha256_file(path) for path in sealed_paths}
        self.assertEqual(hashes_before, hashes_after)

    def test_rejects_missing_lane_path_escape_hash_and_trade_date_mismatch(self) -> None:
        with self.assertRaisesRegex(ReplayValidationError, "exactly one explicit input"):
            build_manifest_document(
                input_root=FIXTURE_ROOT,
                subscription_parity_manifest_path=PARITY_PATH,
                trade_date="2026-08-21",
                manifest_id="missing-lane",
                created_at_utc="2026-08-21T00:00:00Z",
                input_specs={key: value for key, value in INPUT_SPECS.items() if key != "l2order"},
            )
        with self.assertRaisesRegex(ReplayValidationError, "unsafe replay relative path"):
            escaped = dict(INPUT_SPECS)
            escaped["l2order"] = "../l2order.jsonl"
            build_manifest_document(
                input_root=FIXTURE_ROOT,
                subscription_parity_manifest_path=PARITY_PATH,
                trade_date="2026-08-21",
                manifest_id="escaped-path",
                created_at_utc="2026-08-21T00:00:00Z",
                input_specs=escaped,
            )
        manifest = build_fixture_manifest()
        with tempfile.TemporaryDirectory(prefix="data-platform-step02-") as temporary_directory:
            output_root = Path(temporary_directory)
            cases = (
                ("bad-source-hash", "source_file_sha256", "0" * 64, "source_file_sha256"),
                (
                    "bad-parity-hash",
                    "subscription_parity_manifest_sha256",
                    "0" * 64,
                    "parity manifest SHA-256",
                ),
                ("bad-trade-date", "trade_date", "2026-08-20", "trade_date does not match"),
            )
            for name, field, value, expected_error in cases:
                altered = copy.deepcopy(manifest)
                if field == "source_file_sha256":
                    altered["inputs"][0][field] = value
                else:
                    altered[field] = value
                manifest_path = output_root / f"{name}.json"
                write_immutable_manifest(altered, manifest_path, FIXTURE_ROOT)
                with self.assertRaisesRegex(ReplayValidationError, expected_error):
                    ReplayCallbackAdapter(
                        replay_manifest_path=manifest_path,
                        subscription_parity_manifest_path=PARITY_PATH,
                        input_root=FIXTURE_ROOT,
                    )

    def test_incomplete_callback_evidence_is_rejected(self) -> None:
        records = _load_jsonl(FIXTURE_ROOT / "l2quote.jsonl")
        with self.assertRaisesRegex(ReplayValidationError, "incomplete callback evidence"):
            _validate_complete_callback_batches(records[:1])

    def test_step_one_manifest_contract_cannot_enter_step_two_adapter(self) -> None:
        legacy_manifest = (
            REPOSITORY_ROOT
            / "realtime"
            / "tests"
            / "fixtures"
            / "raw_contract"
            / "valid"
            / "raw_replay_manifest.json"
        )
        with self.assertRaisesRegex(ReplayValidationError, "raw_replay_manifest.v2"):
            ReplayCallbackAdapter(
                replay_manifest_path=legacy_manifest,
                subscription_parity_manifest_path=PARITY_PATH,
                input_root=FIXTURE_ROOT,
            )


if __name__ == "__main__":
    unittest.main()
