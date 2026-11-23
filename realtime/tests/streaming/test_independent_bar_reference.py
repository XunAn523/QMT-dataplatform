from datetime import date
import pytest
from realtime.streaming import FeedKind
from realtime.streaming.bars import BarBuilder
from realtime.tests.streaming.test_bar_calendar import raw, shanghai_ns
from scripts.verify.independent_bar_reference import reconstruct


def test_independent_ohlcv_matches_all_periods_and_closing_boundary():
    builder = BarBuilder()
    inputs = []
    latest = {}
    for seq, (h, m, s, price) in enumerate([(9,25,0,10), (9,30,0,11), (9,30,1,9),
            (9,31,0,12), (10,30,0,13), (11,30,0,14), (13,0,0,15),
            (14,57,0,16), (15,0,0,17), (15,0,1,18)], 1):
        timestamp = shanghai_ns(h,m,s)
        trade = raw(seq, event_time_ns=timestamp, price=price, quantity=seq)
        inputs.append(dict(event_id=str(seq), source_id="qmt", symbol=trade.symbol,
            event_time_ns=timestamp, sequence=seq, price=price, quantity=seq, amount=price*seq))
        for output in builder.apply(trade, approved_input_feed=FeedKind.L1_TICK):
            if "period" in output:
                latest[(output["symbol"],output["period"],output["bar_label_ns"])] = output
    report = reconstruct(inputs, trade_date=date(2026,9,11))
    assert report["quarantined_count"] == 1
    for row in report["bars"]:
        actual = latest[(row["symbol"], row["period"], row["bar_label_ns"])]
        for field in ("open","high","low","close","volume","amount"):
            assert actual[field] == float(row[field])
    assert len(report["bars"]) == len(latest)


def test_reference_deduplicates_identity_not_price_and_rejects_conflict():
    x = dict(event_id="1", source_id="qmt", symbol="x", event_time_ns=shanghai_ns(9,31),
             sequence=1, price="196.92", quantity="1", amount="196.92")
    report = reconstruct([x,x], trade_date=date(2026,9,11))
    assert report["duplicate_count"] == 1
    assert report["bars"][0]["volume"] == "1"
    with pytest.raises(ValueError, match="identity conflict"):
        reconstruct([x,dict(x,price="197")],trade_date=date(2026,9,11))


def test_reference_never_extrapolates_holidays_or_wrong_day():
    x = dict(event_id="1", source_id="qmt", symbol="x", event_time_ns=shanghai_ns(9,31),
             sequence=1, price=10, quantity=1, amount=10)
    with pytest.raises(ValueError,match="outside"):
        reconstruct([x], trade_date=date(2026,9,10))
    with pytest.raises(ValueError,match="finite"):
        reconstruct([dict(x,price="NaN")],trade_date=date(2026,9,11))
