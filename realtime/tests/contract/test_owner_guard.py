from __future__ import annotations

import sys
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.owner_guard import (  # noqa: E402
    OwnerGuardState,
    OwnerObservation,
    evaluate_owner_guard,
)


def clean_observation() -> OwnerObservation:
    return OwnerObservation(
        owner_lock_present=False,
        qmt_child_pids=(),
        sdk_fd_pids=(),
        legacy_cgroup_present=False,
        active_account_references=(),
    )


class OwnerGuardTest(unittest.TestCase):
    def test_clean_observation_is_permitted(self) -> None:
        result = evaluate_owner_guard(clean_observation(), requested_account_reference="approved-account")
        self.assertIs(OwnerGuardState.READY, result.state)
        self.assertTrue(result.start_permitted)
        self.assertFalse(result.process_should_exit)
        self.assertEqual((), result.findings)

    def test_each_singleton_conflict_blocks_without_requesting_exit(self) -> None:
        cases = {
            "owner_lock_present": OwnerObservation(True, (), (), False, ()),
            "qmt_child_present": OwnerObservation(False, (101,), (), False, ()),
            "sdk_fd_present": OwnerObservation(False, (), (102,), False, ()),
            "legacy_cgroup_present": OwnerObservation(False, (), (), True, ()),
            "account_reference_conflict": OwnerObservation(
                False,
                (),
                (),
                False,
                ("approved-account",),
            ),
        }
        for expected_finding, observation in cases.items():
            with self.subTest(expected_finding=expected_finding):
                result = evaluate_owner_guard(
                    observation,
                    requested_account_reference="approved-account",
                )
                self.assertIs(OwnerGuardState.BLOCKED_SINGLETON_CONFLICT, result.state)
                self.assertFalse(result.start_permitted)
                self.assertFalse(result.process_should_exit)
                self.assertIn(expected_finding, result.findings)


if __name__ == "__main__":
    unittest.main()
