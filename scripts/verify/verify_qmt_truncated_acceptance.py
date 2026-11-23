"""Verify the truthful, explicitly accepted truncated Stage 7 sample."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = (
    ROOT
    / "deploy"
    / "realtime"
    / "acceptance"
    / "qmt-stage7-truncated-sample.json"
)


def verify(path: Path = EVIDENCE) -> None:
    payload = path.read_bytes()
    # Evidence JSON is intentionally checked out verbatim on each host.  Hash the
    # canonical LF representation so a Windows CRLF checkout and a Linux LF
    # checkout verify the same immutable JSON content.
    canonical_payload = payload.replace(b"\r\n", b"\n")
    sidecar = path.with_suffix(path.suffix + ".sha256")
    expected = sidecar.read_text(encoding="ascii").split()[0]
    actual = hashlib.sha256(canonical_payload).hexdigest()
    if actual != expected:
        raise SystemExit("truncated Stage 7 evidence SHA-256 does not match")
    document = json.loads(canonical_payload)
    integrity = document.get("integrity", {})
    limits = document.get("latency", {})
    failures = document.get("faults_and_backpressure", {})
    direction = document.get("explicit_direction", {})
    if (
        document.get("version") != "qmt_stage7_truncated_sample.v1"
        or document.get("source_id") != "qmt"
        or document.get("transport") != "ws-replacement"
        or document.get("status") != "accepted_by_explicit_user_direction"
        or document.get("sdk_invoked") is not False
        or document.get("production_marker_present") is not False
        or document.get("passed_for_controlled_step8_preparation") is not True
        or document.get("step8_eligible") is not False
        or document.get("observed_continuous_hours", 24) >= 24
        or document.get("gray_trading_days_observed") != 0
        or integrity.get("watermarks_aligned") is not True
        or integrity.get("raw_journal_watermark_final")
        != integrity.get("checkpoint_watermark_final")
        or integrity.get("raw_journal_watermark_final")
        - integrity.get("raw_journal_watermark_baseline")
        != integrity.get("persisted_callbacks")
        or limits.get("internal_fit_p99_ns", 10_000_001)
        > limits.get("maximum_accepted_internal_fit_p99_ns", 0)
        or any(
            failures.get(name) != 0
            for name in (
                "role_restarts",
                "failure_total",
                "transport_gap_total",
                "reconciliation_deferred_total",
                "checkpoint_would_block_total",
                "derived_output_would_block_total",
            )
        )
        or "24-hour wall-clock completion" not in direction.get("does_not_claim", [])
        or "real QMT SDK validation" not in direction.get("does_not_claim", [])
    ):
        raise SystemExit("truncated Stage 7 evidence is internally inconsistent")
    print("QMT_STAGE7_TRUNCATED_SAMPLE=PASS")
    print(f"sha256={actual}")
    print("step8_eligible=false")
    print("sdk_invoked=false")


if __name__ == "__main__":
    verify()
