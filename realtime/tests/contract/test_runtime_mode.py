from __future__ import annotations

import sys
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.runtime_mode import (  # noqa: E402
    RuntimeMode,
    RuntimeModeViolation,
    StartRequest,
    parse_runtime_mode,
    validate_start_request,
)


class RuntimeModeTest(unittest.TestCase):
    def test_missing_mode_defaults_to_disabled(self) -> None:
        self.assertIs(RuntimeMode.DISABLED, parse_runtime_mode({}))

    def test_only_three_modes_are_accepted(self) -> None:
        self.assertIs(RuntimeMode.REPLAY, parse_runtime_mode({"DATA_PLATFORM_RUNTIME_MODE": "replay"}))
        self.assertIs(
            RuntimeMode.PRODUCTION,
            parse_runtime_mode({"DATA_PLATFORM_RUNTIME_MODE": "production"}),
        )
        with self.assertRaisesRegex(RuntimeModeViolation, "invalid runtime mode"):
            parse_runtime_mode({"DATA_PLATFORM_RUNTIME_MODE": "shadow"})

    def test_disabled_and_replay_reject_all_production_capabilities(self) -> None:
        for mode in (RuntimeMode.DISABLED, RuntimeMode.REPLAY):
            with self.subTest(mode=mode):
                with self.assertRaisesRegex(RuntimeModeViolation, "forbids"):
                    validate_start_request(
                        StartRequest(
                            mode=mode,
                            requests_qmt_sdk=True,
                            requests_production_listener=True,
                            requests_production_cold_write=True,
                        )
                    )

    def test_production_requires_passing_guard(self) -> None:
        with self.assertRaisesRegex(RuntimeModeViolation, "requires a passing owner guard"):
            validate_start_request(StartRequest(mode=RuntimeMode.PRODUCTION))
        capabilities = validate_start_request(
            StartRequest(
                mode=RuntimeMode.PRODUCTION,
                requests_qmt_sdk=True,
                requests_production_listener=True,
                requests_production_cold_write=True,
                owner_guard_passed=True,
            )
        )
        self.assertTrue(capabilities.qmt_sdk_allowed)
        self.assertTrue(capabilities.production_listener_allowed)
        self.assertTrue(capabilities.production_cold_write_allowed)
        self.assertFalse(capabilities.test_source_ws_allowed)

    def test_only_replay_mode_allows_test_source_websocket(self) -> None:
        capabilities = validate_start_request(
            StartRequest(mode=RuntimeMode.REPLAY, requests_test_source_ws=True)
        )
        self.assertTrue(capabilities.test_source_ws_allowed)
        for mode in (RuntimeMode.DISABLED, RuntimeMode.PRODUCTION):
            with self.subTest(mode=mode):
                with self.assertRaisesRegex(RuntimeModeViolation, "test source WebSocket"):
                    validate_start_request(
                        StartRequest(
                            mode=mode,
                            requests_test_source_ws=True,
                            owner_guard_passed=mode is RuntimeMode.PRODUCTION,
                        )
                    )


if __name__ == "__main__":
    unittest.main()
