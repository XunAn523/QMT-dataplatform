from __future__ import annotations

import platform
import os
import subprocess
from pathlib import Path

import pytest

from realtime.fast_ingress.python.native_ring import NativeObjectRing
from realtime.streaming.contracts import FeedKind, SourceActivationReason


ROOT = Path(__file__).resolve().parents[3]
CRATE = ROOT / "realtime/fast_ingress/native"


@pytest.fixture(scope="module")
def native_library(tmp_path_factory: pytest.TempPathFactory) -> Path:
    target = tmp_path_factory.mktemp("native-ingress-cargo-target")
    environment = dict(os.environ)
    environment["CARGO_TARGET_DIR"] = str(target)
    subprocess.run(
        ["cargo", "build", "--release", "--locked"],
        cwd=CRATE,
        check=True,
        env=environment,
    )
    name = {
        "Linux": "libdata_platform_fast_ingress.so",
        "Windows": "data_platform_fast_ingress.dll",
        "Darwin": "libdata_platform_fast_ingress.dylib",
    }[platform.system()]
    return (target / "release" / name).resolve()


def test_production_python_binding_uses_native_fifo_and_bounded_overflow(
    native_library: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY", str(native_library))
    ring = NativeObjectRing[str](2)
    ring.put_nowait("first")
    ring.put_nowait("second")
    import queue
    with pytest.raises(queue.Full):
        ring.put_nowait("third")
    assert ring.get_nowait() == "first"
    assert ring.get_nowait() == "second"
    with pytest.raises(queue.Empty):
        ring.get_nowait()
    ring.close()


def test_real_binding_constructor_requires_native_artifact_in_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DATA_PLATFORM_QMT_NATIVE_INGRESS_LIBRARY", raising=False)
    from realtime.providers.qmt import real_binding
    activation = real_binding.QmtOwnerActivation(
        source_profile_ref="qmt", source_session_id="s", source_generation=1,
        source_sdk_release="sdk", source_field_schema_revision="qmt-callback-envelope-v1",
        activation_reason=SourceActivationReason.SDK_CONNECT,
    )
    target = real_binding._SubscriptionTarget("id", "600000.SH", FeedKind.L2_QUOTE, 10)
    plan = real_binding._ApprovedPlan(
        "a" * 64,
        real_binding.SdkSubscription("a" * 64, ("600000.SH",), (FeedKind.L2_QUOTE,), 10),
        (target,),
    )
    with pytest.raises(Exception, match="NATIVE_INGRESS_LIBRARY"):
        real_binding.XtQuantMarketDataClient(
            adapter=object(), activation=activation, plan=plan, queue_capacity=2, native_ingress=True
        )
