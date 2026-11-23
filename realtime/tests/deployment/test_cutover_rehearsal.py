from __future__ import annotations

import pytest

from realtime.deployment.cutover_rehearsal import (
    CutoverRehearsal,
    CutoverRehearsalError,
    run_three_cutover_rehearsals,
)


def test_three_cutover_and_rollback_rehearsals_pass_in_order() -> None:
    report = run_three_cutover_rehearsals()
    assert report["passed"] is True
    assert len(report["cycles"]) == 3
    assert all(item["maximum_owner_count"] == 1 for item in report["cycles"])
    assert all(item["final_owner"] == "legacy" for item in report["cycles"])
    assert all(item["final_public_front"] == "legacy" for item in report["cycles"])


def test_candidate_cannot_acquire_until_legacy_owner_releases() -> None:
    rehearsal = CutoverRehearsal()
    rehearsal.prepare_candidate()
    with pytest.raises(CutoverRehearsalError, match="two source owners"):
        rehearsal.acquire_candidate_owner()
    assert rehearsal.maximum_owner_count == 2


@pytest.mark.parametrize(
    ("seconds", "callbacks"),
    ((179, 100), (180, 99)),
)
def test_public_front_requires_full_real_callback_observation(
    seconds: int, callbacks: int
) -> None:
    rehearsal = CutoverRehearsal()
    rehearsal.prepare_candidate()
    rehearsal.release_legacy_owner()
    rehearsal.acquire_candidate_owner()
    with pytest.raises(CutoverRehearsalError, match="observation gate"):
        rehearsal.observe_candidate(seconds=seconds, callbacks=callbacks)
