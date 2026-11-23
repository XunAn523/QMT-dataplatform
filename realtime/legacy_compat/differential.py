"""Machine-readable route and frame differential for the retained public surface."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping


@dataclass(frozen=True)
class LegacyRouteDifference:
    missing_http: tuple[tuple[str, str], ...]
    missing_websocket: tuple[str, ...]
    added_websocket: tuple[str, ...]

    @property
    def compatible(self) -> bool:
        return not self.missing_http and not self.missing_websocket


def compare_routes(app: object, inventory: Mapping[str, Any]) -> LegacyRouteDifference:
    actual_http: set[tuple[str, str]] = set()
    actual_ws: set[str] = set()
    for route in getattr(app, "routes", ()):
        path = getattr(route, "path", "")
        methods = getattr(route, "methods", None)
        if methods:
            actual_http.update((method, path) for method in methods)
        elif isinstance(path, str) and path.startswith("/ws/"):
            actual_ws.add(path)
    expected_http = {
        (str(item["method"]), str(item["path"]))
        for item in inventory["http_routes"]
    }
    expected_ws = {str(item["path"]) for item in inventory["websocket_routes"]}
    return LegacyRouteDifference(
        missing_http=tuple(sorted(expected_http - actual_http)),
        missing_websocket=tuple(sorted(expected_ws - actual_ws)),
        added_websocket=tuple(sorted(actual_ws - expected_ws)),
    )


def frame_differences(expected: object, actual: object, path: str = "$") -> tuple[str, ...]:
    """Return every key/type/value difference without coercing legacy JSON types."""
    differences: list[str] = []
    if type(expected) is not type(actual):
        return (f"{path}:type:{type(expected).__name__}!={type(actual).__name__}",)
    if isinstance(expected, dict):
        expected_keys = set(expected)
        actual_keys = set(actual)
        for key in sorted(expected_keys - actual_keys):
            differences.append(f"{path}.{key}:missing")
        for key in sorted(actual_keys - expected_keys):
            differences.append(f"{path}.{key}:unexpected")
        for key in sorted(expected_keys & actual_keys):
            differences.extend(frame_differences(expected[key], actual[key], f"{path}.{key}"))
    elif isinstance(expected, list):
        if len(expected) != len(actual):
            differences.append(f"{path}:length:{len(expected)}!={len(actual)}")
        for index, (left, right) in enumerate(zip(expected, actual)):
            differences.extend(frame_differences(left, right, f"{path}[{index}]"))
    elif expected != actual:
        differences.append(f"{path}:value:{expected!r}!={actual!r}")
    return tuple(differences)


__all__ = ["LegacyRouteDifference", "compare_routes", "frame_differences"]
