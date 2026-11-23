from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_runtime_isolation.py"
SPEC = importlib.util.spec_from_file_location("verify_runtime_isolation", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class RuntimeIsolationTest(unittest.TestCase):
    def test_non_owner_has_no_qmt_sdk_and_guard_has_no_control_action(self) -> None:
        self.assertEqual([], VERIFIER.verify_runtime_isolation())


if __name__ == "__main__":
    unittest.main()
