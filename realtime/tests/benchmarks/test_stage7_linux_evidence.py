from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path

from realtime.benchmarks.long_run_acceptance import (
    _validated_gray_days,
    _validated_multiprocess_evidence,
)


ROOT = Path(__file__).resolve().parents[3]


def test_linux_multiprocess_evidence_requires_hash_commit_hours_and_plateau(
    tmp_path: Path,
) -> None:
    commit = subprocess.run(
        [
            "git",
            "-c",
            f"safe.directory={ROOT.as_posix()}",
            "-C",
            str(ROOT),
            "rev-parse",
            "HEAD",
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    path = tmp_path / "linux-24h.json"
    payload = json.dumps(
        {
            "acceptance": "qmt-stage7-linux-multiprocess-ws-replacement",
            "passed": True,
            "sdk_invoked": False,
            "platform": "Linux-acceptance-host",
            "commit": commit,
            "measured_continuous_hours": 24.01,
            "resources": {"plateau": {"passed": True}},
        },
        sort_keys=True,
    ).encode()
    path.write_bytes(payload)
    path.with_suffix(".json.sha256").write_text(
        hashlib.sha256(payload).hexdigest() + "  linux-24h.json\n",
        encoding="ascii",
    )

    assert _validated_multiprocess_evidence(path)["passed"] is True
    assert _validated_multiprocess_evidence(
        path, expected_commit=commit
    )["passed"] is True
    assert _validated_multiprocess_evidence(
        path, expected_commit="f" * 40
    )["passed"] is False
    path.write_bytes(payload + b"\n")
    assert _validated_multiprocess_evidence(path)["passed"] is False


def test_gray_days_must_be_iso_dates_from_the_same_commit(tmp_path: Path) -> None:
    runner = tmp_path / "runner.json"
    runner_payload = json.dumps(
        {
            "acceptance": "qmt-stage7-linux-multiprocess-ws-replacement",
            "passed": True,
            "sdk_invoked": False,
            "commit": "a" * 40,
        },
        sort_keys=True,
    ).encode()
    runner.write_bytes(runner_payload)
    runner_sha = hashlib.sha256(runner_payload).hexdigest()
    runner.with_suffix(".json.sha256").write_text(
        runner_sha + "  runner.json\n", encoding="ascii"
    )
    for index, trading_date in enumerate(
        ("2026-09-14", "2026-09-15", "2026-09-16", "not-a-date")
    ):
        path = tmp_path / f"day-{index}.json"
        payload = json.dumps(
            {
                "acceptance": "qmt-stage7-gray-day-ws-replacement",
                "source_id": "qmt",
                "transport": "ws-replacement",
                "sdk_invoked": False,
                "trading_date": trading_date,
                "commit": "a" * 40,
                "passed": True,
                "runner_report_path": str(runner),
                "evidence_sha256": runner_sha,
            },
            sort_keys=True,
        ).encode()
        path.write_bytes(payload)
        path.with_suffix(".json.sha256").write_text(
            hashlib.sha256(payload).hexdigest() + f"  {path.name}\n",
            encoding="ascii",
        )
    wrong = tmp_path / "wrong-commit.json"
    wrong_payload = json.dumps(
        {
            "acceptance": "qmt-stage7-gray-day-ws-replacement",
            "source_id": "qmt",
            "transport": "ws-replacement",
            "sdk_invoked": False,
            "trading_date": "2026-09-17",
            "commit": "b" * 40,
            "passed": True,
            "runner_report_path": str(runner),
            "evidence_sha256": runner_sha,
        },
        sort_keys=True,
    ).encode()
    wrong.write_bytes(wrong_payload)
    wrong.with_suffix(".json.sha256").write_text(
        hashlib.sha256(wrong_payload).hexdigest() + "  wrong-commit.json\n",
        encoding="ascii",
    )
    assert _validated_gray_days(tmp_path, expected_commit="a" * 40) == (
        "2026-09-14",
        "2026-09-15",
        "2026-09-16",
    )


def test_gray_day_rejects_tampered_daily_or_runner_evidence(tmp_path: Path) -> None:
    runner = tmp_path / "runner.json"
    runner_payload = json.dumps(
        {
            "acceptance": "qmt-stage7-linux-multiprocess-ws-replacement",
            "passed": True,
            "sdk_invoked": False,
            "commit": "a" * 40,
        },
        sort_keys=True,
    ).encode()
    runner.write_bytes(runner_payload)
    runner_sha = hashlib.sha256(runner_payload).hexdigest()
    runner.with_suffix(".json.sha256").write_text(
        runner_sha + "  runner.json\n", encoding="ascii"
    )
    gray = tmp_path / "day.json"
    gray_payload = json.dumps(
        {
            "acceptance": "qmt-stage7-gray-day-ws-replacement",
            "source_id": "qmt",
            "transport": "ws-replacement",
            "sdk_invoked": False,
            "trading_date": "2026-09-14",
            "commit": "a" * 40,
            "passed": True,
            "runner_report_path": str(runner),
            "evidence_sha256": runner_sha,
        },
        sort_keys=True,
    ).encode()
    gray.write_bytes(gray_payload)
    gray.with_suffix(".json.sha256").write_text(
        hashlib.sha256(gray_payload).hexdigest() + "  day.json\n",
        encoding="ascii",
    )
    assert _validated_gray_days(tmp_path, expected_commit="a" * 40) == (
        "2026-09-14",
    )
    runner.write_bytes(runner_payload + b"\n")
    assert _validated_gray_days(tmp_path, expected_commit="a" * 40) == ()
