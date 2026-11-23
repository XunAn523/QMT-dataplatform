from __future__ import annotations

import sys
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from realtime.poller_owner.owner_observer import OwnerProbeConfig, observe_owner  # noqa: E402


class FakeReadOnlyPlatform:
    def __init__(self) -> None:
        self.files: dict[str, str] = {}
        self.directories: set[str] = set()
        self.links: dict[str, str] = {}

    def is_file(self, path: str) -> bool:
        return path in self.files

    def is_dir(self, path: str) -> bool:
        return path in self.directories

    def read_text(self, path: str) -> str:
        if path not in self.files:
            raise FileNotFoundError(path)
        return self.files[path]

    def list_dir(self, path: str) -> tuple[str, ...]:
        if path not in self.directories:
            raise FileNotFoundError(path)
        prefix = f"{path.rstrip('/')}/"
        return tuple(sorted(link for link in self.links if link.startswith(prefix)))

    def read_link(self, path: str) -> str:
        if path not in self.links:
            raise FileNotFoundError(path)
        return self.links[path]


def probe_config() -> OwnerProbeConfig:
    return OwnerProbeConfig(
        owner_lock_path="/run/data-platform/owner.lock",
        legacy_cgroup_path="/sys/fs/cgroup/legacy-owner",
        candidate_pids=(7,),
        active_account_references=("approved-account",),
    )


class OwnerObserverTest(unittest.TestCase):
    def test_only_explicit_candidates_and_known_cgroup_are_observed(self) -> None:
        platform = FakeReadOnlyPlatform()
        platform.files["/run/data-platform/owner.lock"] = "metadata"
        platform.directories.add("/sys/fs/cgroup/legacy-owner")
        platform.files["/sys/fs/cgroup/legacy-owner/cgroup.procs"] = "42\n"
        platform.files["/proc/7/comm"] = "unrelated-worker"
        platform.files["/proc/42/cmdline"] = "xtquant-child"
        platform.directories.add("/proc/42/fd")
        platform.links["/proc/42/fd/9"] = "anon_inode:[xtdata_sdk]"
        observation = observe_owner(probe_config(), platform)
        self.assertTrue(observation.owner_lock_present)
        self.assertEqual((42,), observation.qmt_child_pids)
        self.assertEqual((42,), observation.sdk_fd_pids)
        self.assertTrue(observation.legacy_cgroup_present)
        self.assertEqual(("approved-account",), observation.active_account_references)

    def test_missing_proc_entries_are_not_treated_as_a_control_failure(self) -> None:
        observation = observe_owner(probe_config(), FakeReadOnlyPlatform())
        self.assertFalse(observation.owner_lock_present)
        self.assertEqual((), observation.qmt_child_pids)
        self.assertEqual((), observation.sdk_fd_pids)
        self.assertFalse(observation.legacy_cgroup_present)


if __name__ == "__main__":
    unittest.main()
