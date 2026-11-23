"""Offline bounded OHLCV oracle, independent of production BarBuilder/calendar.

Input is a JSON list of normalized, deduplicatable traded prints, never cancels.
Caller must approve the trading day and normalize volume/amount units explicitly.
This template implements end-inclusive A-share sessions and opening auction
isolation. It does not claim official holiday coverage or reconstruct revision,
quality, missing trades or FINAL timing from a post-hoc trade list.
"""
import argparse
from datetime import date, datetime, time
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

SECOND = 1_000_000_000
PERIODS = (1, 5, 15, 30, 60)


def reconstruct(trades, *, trade_date: date, max_trades=100_000):
    if not isinstance(trades,list) or len(trades) > max_trades:
        raise ValueError("approved offline sample bound exceeded")
    tz = ZoneInfo("Asia/Shanghai")
    def at(h, m):
        return int(datetime.combine(trade_date, time(h,m), tz).timestamp()) * SECOND
    auction, am, noon, pm, close = at(9,25), at(9,30), at(11,30), at(13,0), at(15,0)
    day_start, day_end = at(0,0), at(0,0) + 86400*SECOND
    seen, buckets = {}, {}
    duplicate, quarantine = 0, 0
    for trade in trades:
        identity = (trade["source_id"],trade["event_id"])
        digest = hashlib.sha256(json.dumps(trade, sort_keys=True, allow_nan=False).encode()).hexdigest()
        if identity in seen:
            if seen[identity] != digest:
                raise ValueError("trade identity conflict")
            duplicate += 1
            continue
        seen[identity] = digest
        t = trade["event_time_ns"]
        if type(t) is not int or not day_start <= t < day_end:
            raise ValueError("trade outside approved day")
        sequence = trade["sequence"]
        if type(sequence) is not int or sequence <= 0:
            raise ValueError("positive trade order required")
        price, volume = Decimal(str(trade["price"])), Decimal(str(trade["quantity"]))
        amount = Decimal(str(trade["amount"])) if trade.get("amount") is not None else price*volume
        if not all(x.is_finite() for x in (price,volume,amount)) or min(price,volume) <= 0 or amount < 0:
            raise ValueError("positive finite traded print required")
        if auction <= t <= am:
            minute_label, session_start = am, am
        elif am < t <= noon or pm <= t <= close:
            session_start = am if t <= noon else pm
            elapsed = t-session_start
            # ceil(elapsed / minute), with the session's first bucket at start.
            minute_label = session_start + max(1,(elapsed+60*SECOND-1)//(60*SECOND))*60*SECOND
        else:
            quarantine += 1
            continue
        for minutes in PERIODS:
            if minutes == 1:
                label = minute_label
            else:
                width = minutes*60*SECOND
                label = session_start + max(1,(minute_label-session_start+width-1)//width)*width
            key = (trade["source_id"],trade["symbol"],f"{minutes}m",label)
            buckets.setdefault(key,[]).append((t,sequence,price,volume,amount))
    rows = []
    for key, values in sorted(buckets.items()):
        values.sort(key=lambda x:(x[0],x[1]))
        rows.append(dict(source_id=key[0],symbol=key[1],period=key[2],bar_label_ns=key[3],
            open=str(values[0][2]),high=str(max(x[2] for x in values)),
            low=str(min(x[2] for x in values)),close=str(values[-1][2]),
            volume=str(sum((x[3] for x in values),Decimal(0))),
            amount=str(sum((x[4] for x in values),Decimal(0)))))
    return dict(reference="independent-decimal-end-label-v1",trade_date=trade_date.isoformat(),
        bars=rows,duplicate_count=duplicate,quarantined_count=quarantine,
        external_consistency="UNVERIFIED",finality_revision_quality="REQUIRES_ORDERED_RUNTIME_TRACE")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input",type=Path,required=True)
    parser.add_argument("--approved-trade-date",type=date.fromisoformat,required=True)
    args=parser.parse_args()
    with args.input.open("rb") as handle:
        raw=handle.read(32*1024*1024+1)
    if len(raw)>32*1024*1024:
        parser.error("offline sample exceeds 32 MiB")
    result=reconstruct(json.loads(raw),trade_date=args.approved_trade_date)
    result["input_sha256"]=hashlib.sha256(raw).hexdigest()
    print(json.dumps(result,ensure_ascii=False,sort_keys=True,indent=2))


if __name__ == "__main__":
    main()
