from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_step06_callback_boundary.py"
SPEC = importlib.util.spec_from_file_location("verify_step06_callback_boundary", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class StepSixCallbackBoundaryTest(unittest.TestCase):
    def test_callback_freezer_has_no_blocking_or_external_side_effect_apis(self) -> None:
        self.assertEqual([], VERIFIER.verify_callback_boundary())


if __name__ == "__main__":
    unittest.main()
