from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFIER_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_step07_registry_isolation.py"
SPEC = importlib.util.spec_from_file_location("verify_step07_registry_isolation", VERIFIER_PATH)
assert SPEC is not None and SPEC.loader is not None
VERIFIER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(VERIFIER)


class StepSevenRegistryIsolationTest(unittest.TestCase):
    def test_registry_cannot_load_qmt_or_control_pollers_or_open_a_listener(self) -> None:
        self.assertEqual([], VERIFIER.verify_registry_isolation())


if __name__ == "__main__":
    unittest.main()
