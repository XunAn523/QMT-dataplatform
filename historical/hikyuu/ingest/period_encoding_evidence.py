"""Describe encoding differences; no rounding or production approval."""
from decimal import Decimal, InvalidOperation
import math


def classify_losses(source_row, losses):
    """Classify tiny deviations compatible with a Float64 ULP as evidence.

    The classification cannot prove how the source produced its number and
    does not make an otherwise lossy conversion exact or approved.
    """
    details = {}
    for field, raw_loss in losses.items():
        try:
            source = Decimal(str(source_row[field]))
            loss = Decimal(str(raw_loss))
            floating = float(source)
            if not source.is_finite() or not loss.is_finite() or not math.isfinite(floating):
                raise ValueError('Non-finite source or loss')
        except (KeyError, InvalidOperation, TypeError, OverflowError) as exc:
            raise ValueError('Malformed encoding evidence') from exc
        if loss == 0:
            continue
        threshold = Decimal.from_float(math.ulp(floating)) * 2
        compatible = abs(loss) <= threshold
        details[field] = dict(loss=str(loss), classification='FLOAT64_ULP_COMPATIBLE_RESIDUE' if compatible
                              else 'OTHER_PRECISION_LOSS', ulp_bound=str(threshold))
    return details
