"""Low-cardinality metric value objects shared by offline runtime reporting."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType


_METRIC_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_ALLOWED_LABELS = frozenset({"lane", "generation", "service", "state"})


class MetricValidationError(ValueError):
    """A metric name, value, or label could make status reporting unsafe or unbounded."""


@dataclass(frozen=True)
class MetricSample:
    """One immutable numeric metric with only explicitly approved low-cardinality labels."""

    name: str
    value: int | float
    labels: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def __post_init__(self) -> None:
        if not _METRIC_NAME.fullmatch(self.name):
            raise MetricValidationError("metric name must be lowercase snake case")
        if isinstance(self.value, bool) or not isinstance(self.value, int | float):
            raise MetricValidationError("metric value must be numeric")
        normalized = {str(key): str(value) for key, value in self.labels.items()}
        if set(normalized) - _ALLOWED_LABELS:
            raise MetricValidationError("metric labels contain a forbidden or high-cardinality key")
        if any(not value or len(value) > 64 for value in normalized.values()):
            raise MetricValidationError("metric label value is empty or too long")
        object.__setattr__(self, "labels", MappingProxyType(normalized))

    def to_prometheus_line(self) -> str:
        """Render one deterministic exposition line without payload or filesystem information."""
        if not self.labels:
            return f"{self.name} {self.value}"
        labels = ",".join(f'{key}="{self.labels[key]}"' for key in sorted(self.labels))
        return f"{self.name}{{{labels}}} {self.value}"
