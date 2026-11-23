#!/usr/bin/env python3
"""Verify callback outcomes retain one-shot publishing and exact overflow GAPs."""

from __future__ import annotations

from collections.abc import Iterable

from realtime.fast_ingress.python.callback_freezer import CallbackPublishResult
from scripts.verify.verify_raw_contract import validate_document


def verify_nonblocking_callback(results: Iterable[CallbackPublishResult]) -> list[str]:
    """Return violations visible from bounded callback result evidence alone."""
    errors: list[str] = []
    for result in results:
        frame_count = len(result.frozen_frames)
        if frame_count != result.published_frame_count + result.ingress_full_count:
            errors.append(f"callback {result.callback_seq}: publish outcome count does not match frozen frames")
        if result.ingress_full_count != len(result.emitted_gaps):
            errors.append(f"callback {result.callback_seq}: ingress-full count does not match emitted gaps")
        if result.published_gap_count + result.unreported_gap_count != len(result.emitted_gaps):
            errors.append(f"callback {result.callback_seq}: gap outcome count is inconsistent")
        for gap in result.emitted_gaps:
            document = gap.to_contract_document()
            errors.extend(f"callback {result.callback_seq}: {error}" for error in validate_document("raw_gap", document))
            if document.get("reason") != "ingress_full" or document.get("detection_location") != "callback":
                errors.append(f"callback {result.callback_seq}: overflow gap is not an exact callback ingress_full fact")
            if document["lane_seq_start"] != document["lane_seq_end"] or document["lost_record_upper_bound"] != 1:
                errors.append(f"callback {result.callback_seq}: overflow gap does not describe exactly one rejected frame")
    return errors


if __name__ == "__main__":
    raise SystemExit("verify_nonblocking_callback is a library verifier; invoke it from replay acceptance tests")
