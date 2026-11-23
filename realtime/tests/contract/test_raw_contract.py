from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_raw_contract.py"
SPEC = importlib.util.spec_from_file_location("verify_raw_contract", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class RawContractTest(unittest.TestCase):
    def test_golden_fixture_suite(self) -> None:
        self.assertEqual([], VERIFIER.run_fixture_suite(VERIFIER.DEFAULT_FIXTURE_ROOT))

    def test_inverted_gap_range_is_rejected(self) -> None:
        fixture = VERIFIER.load_json(
            VERIFIER.DEFAULT_FIXTURE_ROOT / "invalid" / "raw_gap_bad_range.json"
        )
        self.assertTrue(VERIFIER.validate_document("raw_gap", fixture))

    def test_payload_hash_is_checked(self) -> None:
        fixture = VERIFIER.load_json(
            VERIFIER.DEFAULT_FIXTURE_ROOT / "invalid" / "raw_frame_bad_hash.json"
        )
        self.assertIn(
            "payload_hash_blake3 does not match decoded raw payload",
            VERIFIER.validate_document("raw_frame", fixture),
        )


if __name__ == "__main__":
    unittest.main()
