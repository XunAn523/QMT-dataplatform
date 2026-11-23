from __future__ import annotations

import realtime.runtime.hot_path_gc as hot_path_gc
from realtime.runtime.hot_path_gc import HotPathGcGuard


def test_guard_collects_once_before_disabling_and_restores_gc(monkeypatch) -> None:
    enabled = True
    calls: list[str] = []

    monkeypatch.setattr(hot_path_gc.gc, "isenabled", lambda: enabled)

    def collect() -> int:
        calls.append("collect")
        return 7

    def disable() -> None:
        nonlocal enabled
        calls.append("disable")
        enabled = False

    def enable() -> None:
        nonlocal enabled
        calls.append("enable")
        enabled = True

    monkeypatch.setattr(hot_path_gc.gc, "collect", collect)
    monkeypatch.setattr(hot_path_gc.gc, "disable", disable)
    monkeypatch.setattr(hot_path_gc.gc, "enable", enable)
    monkeypatch.setattr(hot_path_gc.gc, "get_count", lambda: (3, 2, 1))
    monkeypatch.setattr(
        hot_path_gc.gc,
        "get_stats",
        lambda: [
            {"collections": 10, "collected": 11, "uncollectable": 0},
            {"collections": 4, "collected": 5, "uncollectable": 0},
            {"collections": 1, "collected": 2, "uncollectable": 0},
        ],
    )
    monkeypatch.setattr(hot_path_gc.gc, "garbage", [])

    with HotPathGcGuard() as guard:
        assert calls == ["collect", "disable"]
        assert guard.snapshot() == {
            "gc_guard_active": 1,
            "gc_automatic_enabled": 0,
            "gc_startup_collected_total": 7,
            "gc_uncollectable_total": 0,
            "gc_generation_0_allocation_count": 3,
            "gc_generation_1_allocation_count": 2,
            "gc_generation_2_allocation_count": 1,
            "gc_generation_0_collections_total": 10,
            "gc_generation_0_collected_total": 11,
            "gc_generation_0_uncollectable_total": 0,
            "gc_generation_1_collections_total": 4,
            "gc_generation_1_collected_total": 5,
            "gc_generation_1_uncollectable_total": 0,
            "gc_generation_2_collections_total": 1,
            "gc_generation_2_collected_total": 2,
            "gc_generation_2_uncollectable_total": 0,
        }
        assert calls == ["collect", "disable"]

    assert calls == ["collect", "disable", "enable"]


def test_guard_preserves_an_already_disabled_process(monkeypatch) -> None:
    monkeypatch.setattr(hot_path_gc.gc, "isenabled", lambda: False)
    monkeypatch.setattr(
        hot_path_gc.gc,
        "collect",
        lambda: (_ for _ in ()).throw(AssertionError("must not collect")),
    )
    monkeypatch.setattr(
        hot_path_gc.gc,
        "disable",
        lambda: (_ for _ in ()).throw(AssertionError("must not disable twice")),
    )
    monkeypatch.setattr(
        hot_path_gc.gc,
        "enable",
        lambda: (_ for _ in ()).throw(AssertionError("must not enable")),
    )

    with HotPathGcGuard():
        pass


def test_guard_rejects_nested_entry(monkeypatch) -> None:
    monkeypatch.setattr(hot_path_gc.gc, "isenabled", lambda: False)
    guard = HotPathGcGuard()
    with guard:
        try:
            guard.__enter__()
        except RuntimeError as error:
            assert "cannot be entered twice" in str(error)
        else:
            raise AssertionError("nested hot-path GC guard must fail")
