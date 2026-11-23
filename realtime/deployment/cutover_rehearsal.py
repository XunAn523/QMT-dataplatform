"""Deterministic source-owner/front cutover and rollback rehearsal."""

from __future__ import annotations

from dataclasses import dataclass, field


class CutoverRehearsalError(RuntimeError):
    pass


@dataclass
class CutoverRehearsal:
    owner: str | None = "legacy"
    public_front: str = "legacy"
    candidate_ready: bool = False
    candidate_observed: bool = False
    maximum_owner_count: int = 1
    events: list[str] = field(default_factory=list)

    def prepare_candidate(self) -> None:
        if self.owner != "legacy" or self.candidate_ready:
            raise CutoverRehearsalError("candidate preparation order is invalid")
        self.candidate_ready = True
        self.events.append("candidate_ready_without_source")

    def release_legacy_owner(self) -> None:
        if not self.candidate_ready or self.owner != "legacy":
            raise CutoverRehearsalError("legacy owner cannot be released yet")
        self.owner = None
        self.events.append("legacy_owner_released")

    def acquire_candidate_owner(self) -> None:
        if not self.candidate_ready or self.owner is not None:
            self.maximum_owner_count = 2
            raise CutoverRehearsalError("candidate would create two source owners")
        self.owner = "candidate"
        self.events.append("candidate_owner_acquired")

    def observe_candidate(self, *, seconds: int, callbacks: int) -> None:
        if self.owner != "candidate" or seconds < 180 or callbacks < 100:
            raise CutoverRehearsalError("candidate observation gate did not pass")
        self.candidate_observed = True
        self.events.append(f"candidate_observed:{seconds}s:{callbacks}callbacks")

    def switch_public_front(self) -> None:
        if not self.candidate_observed or self.owner != "candidate":
            raise CutoverRehearsalError("public front cannot switch before source evidence")
        self.public_front = "candidate"
        self.events.append("public_front_candidate")

    def rollback(self) -> None:
        if self.public_front != "candidate" or self.owner != "candidate":
            raise CutoverRehearsalError("rollback requires an active candidate")
        self.public_front = "legacy"
        self.events.append("public_front_legacy")
        self.owner = None
        self.events.append("candidate_owner_released")
        self.owner = "legacy"
        self.events.append("legacy_owner_restored")

    def report(self) -> dict[str, object]:
        expected = [
            "candidate_ready_without_source",
            "legacy_owner_released",
            "candidate_owner_acquired",
            "candidate_observed:180s:100callbacks",
            "public_front_candidate",
            "public_front_legacy",
            "candidate_owner_released",
            "legacy_owner_restored",
        ]
        return {
            "passed": (
                self.events == expected
                and self.owner == "legacy"
                and self.public_front == "legacy"
                and self.maximum_owner_count == 1
            ),
            "events": list(self.events),
            "final_owner": self.owner,
            "final_public_front": self.public_front,
            "maximum_owner_count": self.maximum_owner_count,
        }


def run_three_cutover_rehearsals() -> dict[str, object]:
    cycles: list[dict[str, object]] = []
    for _ in range(3):
        rehearsal = CutoverRehearsal()
        rehearsal.prepare_candidate()
        rehearsal.release_legacy_owner()
        rehearsal.acquire_candidate_owner()
        rehearsal.observe_candidate(seconds=180, callbacks=100)
        rehearsal.switch_public_front()
        rehearsal.rollback()
        cycles.append(rehearsal.report())
    return {
        "acceptance": "qmt-cutover-rollback-rehearsal.v1",
        "passed": len(cycles) == 3 and all(item["passed"] for item in cycles),
        "cycles": cycles,
    }


__all__ = [
    "CutoverRehearsal",
    "CutoverRehearsalError",
    "run_three_cutover_rehearsals",
]
