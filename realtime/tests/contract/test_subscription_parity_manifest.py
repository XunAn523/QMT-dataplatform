from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.replay_callback_adapter import (  # noqa: E402
    _load_json,
    validate_subscription_parity_manifest,
)


PARITY_FIXTURE = (
    REPOSITORY_ROOT
    / "realtime"
    / "tests"
    / "fixtures"
    / "replay"
    / "sealed"
    / "subscription_parity_manifest.json"
)


class SubscriptionParityManifestTest(unittest.TestCase):
    def test_approved_fixture_is_valid(self) -> None:
        self.assertEqual([], validate_subscription_parity_manifest(_load_json(PARITY_FIXTURE)))

    def test_subscription_scope_change_requires_new_hash(self) -> None:
        document = copy.deepcopy(_load_json(PARITY_FIXTURE))
        document["subscriptions"][1]["options"]["depth"] = 5
        errors = validate_subscription_parity_manifest(document)
        self.assertIn("subscription_config_hash does not match canonical subscription scope", errors)

    def test_lane_coverage_is_exact(self) -> None:
        document = copy.deepcopy(_load_json(PARITY_FIXTURE))
        document["subscriptions"][3]["lane"] = "l2quote"
        self.assertTrue(validate_subscription_parity_manifest(document))


if __name__ == "__main__":
    unittest.main()
