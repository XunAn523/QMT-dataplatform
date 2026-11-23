from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_step02_qmt_free.py"
SPEC = importlib.util.spec_from_file_location("verify_step02_qmt_free", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class StepTwoQmtFreeTest(unittest.TestCase):
    def test_second_step_is_qmt_free_and_does_not_scan_input_roots(self) -> None:
        self.assertEqual([], VERIFIER.verify_step_two_sources())


if __name__ == "__main__":
    unittest.main()
