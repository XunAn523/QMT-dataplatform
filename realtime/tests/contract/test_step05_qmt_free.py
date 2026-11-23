from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_step05_qmt_free.py"
SPEC = importlib.util.spec_from_file_location("verify_step05_qmt_free", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class StepFiveQmtFreeTest(unittest.TestCase):
    def test_lifecycle_and_notifier_are_qmt_network_and_task_free(self) -> None:
        self.assertEqual([], VERIFIER.verify_step_five_sources())


if __name__ == "__main__":
    unittest.main()
