from __future__ import annotations

from pathlib import Path

import pytest

from realtime.control_plane import SourceStatus, WsVisibility
from scripts.release.prepare_linux_l2_control_plane import (
    LinuxL2ControlPlaneError,
    build_snapshot,
)


def _manifest() -> Path:
    return (
        Path(__file__).parents[1]
        / "fixtures"
        / "replay"
        / "sealed"
        / "subscription_parity_manifest.json"
    )


def test_linux_l2_release_catalog_is_full_feed_internal_and_commit_bound() -> None:
    snapshot, digest = build_snapshot(
        manifest_path=_manifest(),
        expected_commit="a" * 40,
        source_profile_ref="qmt-linux-production",
        sdk_release="1.2.3",
        field_revision="qmt-callback-envelope-v1",
        revision=7,
        approval_ref="change-42",
    )
    source = snapshot.source("qmt")
    assert source.status is SourceStatus.ENABLED
    assert source.ws_visibility is WsVisibility.INTERNAL
    assert source.adapter_release == "a" * 40
    assert len(source.scope.feeds) == 4
    assert source.scope.allowed_symbols == frozenset({"688525.SH"})
    assert len(digest) == 64


def test_linux_l2_release_catalog_rejects_unbound_commit() -> None:
    with pytest.raises(LinuxL2ControlPlaneError, match="commit"):
        build_snapshot(
            manifest_path=_manifest(),
            expected_commit="dev",
            source_profile_ref="qmt-linux-production",
            sdk_release="1.2.3",
            field_revision="qmt-callback-envelope-v1",
            revision=7,
            approval_ref="change-42",
        )
