from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
VERIFY_PATH = REPOSITORY_ROOT / "scripts" / "verify" / "verify_step10_runtime_resources.py"


class Step10RuntimeResourcesTest(unittest.TestCase):
    def test_runtime_templates_are_one_way_and_read_only(self) -> None:
        spec = importlib.util.spec_from_file_location("step10_runtime_verifier", VERIFY_PATH)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.assertEqual([], module.verify_step10_runtime_resources())


if __name__ == "__main__":
    unittest.main()
