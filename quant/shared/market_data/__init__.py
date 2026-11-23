"""Shared market-data contracts and pure selection logic."""

from .quote_selection import (
    QuoteFallbackReason,
    QuoteSelectionConfig,
    QuoteSource,
    QuoteSourceSelector,
    QuoteSourceState,
    SelectedQuote,
    SourceEvaluation,
    normalize_selected_quote,
    selector_unavailable_quote,
)

__all__ = [
    "QuoteFallbackReason",
    "QuoteSelectionConfig",
    "QuoteSource",
    "QuoteSourceSelector",
    "QuoteSourceState",
    "SelectedQuote",
    "SourceEvaluation",
    "normalize_selected_quote",
    "selector_unavailable_quote",
]
