"""Independently recompute QPC percentiles and reject missing/out-of-order records."""
import csv
import math


def inspect(path, report, symbols, rate, seconds, warmup, *, sequence_offset=0):
    total = rate * (seconds + warmup)
    if report["status"] != "PASS" or report["symbols"] != symbols or report["rate"] != rate:
        raise ValueError("unexpected sample identity")
    if any(report[k] != total for k in ("offered", "processed", "published", "received")):
        raise ValueError("sample count mismatch")
    if report["input_rejected"] or report["output_full_retries"]:
        raise ValueError("normal run backpressure")
    frequency = report["clock_frequency"]
    if type(frequency) is not int or frequency <= 0:
        raise ValueError("clock frequency")
    values = {"delivery_us": [], "formed_to_view_us": []}
    count = 0
    with path.open(newline="") as stream:
        for count, row in enumerate(csv.DictReader(stream), 1):
            seq, formed, ready, received = (int(row[k]) for k in ("sequence", "formed_ticks", "ready_ticks", "received_ticks"))
            if seq != count + sequence_offset or not 0 < formed <= ready <= received:
                raise ValueError("sample order or timestamp")
            if count > rate * warmup:
                values["delivery_us"].append((received - ready) * 1e6 / frequency)
                values["formed_to_view_us"].append((received - formed) * 1e6 / frequency)
    if count != total:
        raise ValueError("raw sample loss")
    for key, values in values.items():
        values.sort()
        if report[key]["samples"] != len(values) or not values:
            raise ValueError("metric count mismatch")
        for name, q in (("p50", .5), ("p99", .99), ("p999", .999), ("maximum", 1)):
            actual, expected = report[key][name], values[math.ceil(q*len(values))-1]
            if not math.isfinite(actual) or not math.isclose(actual, expected, rel_tol=1e-12, abs_tol=1e-9):
                raise ValueError("reported percentile differs from raw data")
    return {"raw_records": count, "measured": rate * seconds, "status": "PASS"}
