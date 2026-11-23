"""Auction-session policy for the native quote gateway, not frozen legacy code.

Age-based fallback starts at 09:30 Shanghai time. During opening auction and
the following pre-open wait, today's valid book can remain selected without a
trade price. Missing facts, permissions and source gaps are never waived.
"""
from dataclasses import replace
from datetime import datetime
from time import time_ns
from zoneinfo import ZoneInfo

from quant.shared.market_data.quote_selection import (
    QuoteSourceSelector,
    normalize_selected_quote as _normalize_selected_quote,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
AUCTION_PHASES = frozenset({"OPENING_AUCTION", "PRE_OPEN", "CLOSING_AUCTION"})


def quote_market_phase(now_ms):
    local = datetime.fromtimestamp(now_ms / 1000, SHANGHAI)
    minute = local.hour * 60 + local.minute
    if 555 <= minute < 565:
        return "OPENING_AUCTION"
    if 565 <= minute < 570:
        return "PRE_OPEN"
    if 897 <= minute < 900:
        return "CLOSING_AUCTION"
    return "OPEN" if (570 <= minute < 690 or 780 <= minute < 897) else "CLOSED"


def _same_day(source_ms, now_ms):
    return bool(source_ms) and (
        datetime.fromtimestamp(source_ms / 1000, SHANGHAI).date()
        == datetime.fromtimestamp(now_ms / 1000, SHANGHAI).date()
    )


class NativeQuoteSourceSelector(QuoteSourceSelector):
    def _context(self, context):
        context = dict(context or {})
        now_ms = int(context.get("now_ms") or self._clock_ms())
        context.update(now_ms=now_ms, market_phase=quote_market_phase(now_ms))
        return context

    def _auction_evaluation(self, evaluation, payload, context, *, l2=False):
        if context["market_phase"] == "OPEN":
            return evaluation
        # Skipping a TTL must not make yesterday's cached facts today's book.
        if evaluation.source_ts_ms and not _same_day(evaluation.source_ts_ms, context["now_ms"]):
            return replace(evaluation, valid=False, fresh=False, status="STALE",
                           reason="l2_stale" if l2 else "l1_stale")
        # Frozen legacy policy counts closing auction as live. Override only
        # an age failure on an otherwise valid same-day fact, never a gap or
        # explicit stale/permission/structural failure.
        if evaluation.valid and evaluation.reason in {"l2_stale", "l1_stale"}:
            return replace(evaluation, fresh=True, status="FRESH", reason=None)
        # QMT publishes lastPrice=0 before the opening match. Keep the real
        # book, but do not invent a price from its midpoint or yesterday's L1.
        raw_price = payload.get("lastPrice", payload.get("last_price")) if payload else None
        if (context["market_phase"] in AUCTION_PHASES
                and l2 and evaluation.reason == "l2_invalid" and evaluation.source_ts_ms > 0
                and isinstance(raw_price, (int, float)) and not isinstance(raw_price, bool)
                and raw_price == 0 and not payload.get("stale")
                and evaluation.last_price is None
                and (evaluation.bids or evaluation.asks)
                and payload.get("symbol", evaluation.symbol) == evaluation.symbol
                and str(payload.get("subscription_status") or payload.get("status") or "")
                    .strip().lower().replace("_", "-")
                    not in {"not-entitled", "not-subscribed", "circuit-open"}):
            return replace(evaluation, valid=True, fresh=True, status="FRESH", reason=None)
        return evaluation

    def evaluate_l2(self, symbol, payload, context=None):
        context = self._context(context)
        return self._auction_evaluation(
            super().evaluate_l2(symbol, payload, context), payload, context, l2=True)

    def evaluate_l1(self, symbol, payload, context=None):
        context = self._context(context)
        return self._auction_evaluation(
            super().evaluate_l1(symbol, payload, context), payload, context)

    def select(self, symbol, l2_evaluation, l1_payload_or_none, context=None):
        value = super().select(symbol, l2_evaluation, l1_payload_or_none, self._context(context))
        if value.last_price is None:
            value = replace(value, price_fresh=False, price_source_ts_ms=None)
        return value


def normalize_selected_quote(payload, symbol, *, now_ms=None):
    now_ms = int(now_ms or time_ns() // 1_000_000)
    if isinstance(payload, dict):
        payload = dict(payload)
        # Recompute at send time too: a cached auction DTO must expire at
        # 09:30 even if no callback has arrived to run the selector again.
        phase = quote_market_phase(now_ms)
        payload["market_phase"] = phase
        if phase != "OPEN" and not _same_day(payload.get("source_ts_ms"), now_ms):
            payload.update(selected_source_fresh=False, price_fresh=False,
                           book_fresh=False, stale=True)
        # The frozen normalizer treats CLOSING_AUCTION as TTL-active. Reuse its
        # non-live validation without changing frozen legacy or shared globals.
        if phase == "CLOSING_AUCTION":
            payload["market_phase"] = "PRE_OPEN"
            result = _normalize_selected_quote(payload, symbol, now_ms=now_ms)
            if result.get("market_phase") == "PRE_OPEN":
                result["market_phase"] = phase
            return result
    return _normalize_selected_quote(payload, symbol, now_ms=now_ms)
