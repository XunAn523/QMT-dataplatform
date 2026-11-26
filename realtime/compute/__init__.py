"""Stateless selection of the Python or C++ calculation backend.

Selection is fixed at process startup. Service orchestration and market state
remain in their existing realtime owners, never in this shared module.
"""

import os
from importlib import import_module

REQUESTED_BACKEND = os.environ.get("DATA_PLATFORM_COMPUTE_BACKEND", "auto")
if REQUESTED_BACKEND not in {"auto", "python", "cpp"}:
    raise RuntimeError("DATA_PLATFORM_COMPUTE_BACKEND must be auto, python or cpp")

_extension = None
if REQUESTED_BACKEND != "python":
    try:
        _extension = import_module("realtime.compute._native")
    except ModuleNotFoundError as exc:
        # A missing extension is expected in a portable source checkout. An
        # installed but broken binary/ABI must surface instead of being hidden.
        if exc.name != "realtime.compute._native":
            raise
        if REQUESTED_BACKEND == "cpp":
            raise RuntimeError("C++ compute backend is required; build the extension first") from exc

if _extension is not None and (getattr(_extension, "ABI_REVISION", None) != 1 or
        any(not callable(getattr(_extension, name, None)) for name in
            ("build_price_book", "top_price_levels", "project_levels", "reduce_rollup",
             "encode_price_levels", "normalize_quantity_levels"))):
    raise RuntimeError("incompatible C++ compute ABI revision; rebuild the extension")

if _extension is not None and getattr(_extension, "CXX_STANDARD", None) != 20:
    raise RuntimeError("C++20 compute backend is required; rebuild the extension")

BACKEND = "cpp" if _extension is not None else "python"


def backend_info():
    return {"requested": REQUESTED_BACKEND, "active": BACKEND,
            "abi_revision": getattr(_extension, "ABI_REVISION", None),
            "cxx_standard": getattr(_extension, "CXX_STANDARD", None),
            "cxx_version": getattr(_extension, "CXX_VERSION", None)}


def reduce_rollup(bars):
    """Reduce validated bars in the caller's Decimal context, without floats."""
    if _extension is not None:
        return _extension.reduce_rollup(bars)
    from decimal import Decimal
    return (max(x.high for x in bars), min(x.low for x in bars),
            sum((x.volume for x in bars), Decimal(0)),
            sum((x.amount for x in bars), Decimal(0)))


def project_levels(bids, asks, depth):
    if _extension is not None and depth <= 4096:
        return _extension.project_levels(bids, asks, depth)
    def side(rows):
        result = [{"level": i, "price": p, "quantity": q}
                  for i, (p, q) in enumerate(rows, 1)]
        while len(result) < depth:
            result.append({"level": len(result)+1, "price": 0.0, "quantity": 0.0})
        return result
    return side(bids), side(asks)
