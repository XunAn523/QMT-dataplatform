"""Fail-closed realtime deployment contracts."""

from realtime.deployment.blue_green import (
    BlueGreenCandidate,
    BlueGreenError,
    evaluate_candidate,
    load_candidate,
)

__all__ = [
    "BlueGreenCandidate",
    "BlueGreenError",
    "evaluate_candidate",
    "load_candidate",
]
