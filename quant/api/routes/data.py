"""数据 API 路由 — 数据查询 + 管理端点。"""

import logging
import os
from datetime import date, datetime

from fastapi import APIRouter, HTTPException, Query

from quant.api.deps import get_client, get_ifind, get_redis

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/v1/data", tags=["data"])


@router.get("/bars")
def get_bars(
    symbols: str = Query(..., description="股票代码，逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    interval: str = Query("1d", description="周期 1d/1m/5m"),
):
    try:
        params = {"symbols": symbols, "start": start, "end": end}
        if interval != "1d":
            params["freq"] = interval
        resp = get_ifind().get("/minute_bars" if interval != "1d" else "/daily_bars", params=params)
        resp.raise_for_status()
        data = resp.json()
        if data:
            return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_bars iFinD 失败: %s", e)

    # iFinD 无数据 → 回退 ClickHouse market_bars 表
    try:
        sym_list = [s.strip() for s in symbols.split(",") if s.strip()]
        syms = ", ".join(f"'{s}'" for s in sym_list)
        # market_bars 列: symbol, date, open, high, low, close, volume, amount, turnover
        sql = (
            f"SELECT symbol, toString(date) AS date, NULL AS pre_close, "
            f"open, high, low, close, volume, amount, "
            f"NULL AS vwap, 0 AS chg, 0 AS pct_chg, turnover, NULL AS swing "
            f"FROM market_bars "
            f"WHERE symbol IN ({syms}) AND date BETWEEN '{start}' AND '{end}' "
            f"AND interval = '{interval}' "
            f"ORDER BY date, symbol"
        )
        ch = get_client().ch
        result = ch.query(sql)
        data = [dict(zip(result.column_names, row)) for row in result.result_rows]
        logger.info("get_bars CH 回退: %d 条", len(data))
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_bars ClickHouse 回退失败: %s", e)

    # 两边都没数据
    return {"count": 0, "data": []}


@router.get("/symbols")
def get_symbols():
    try:
        resp = get_ifind().get("/instruments")
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_symbols 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/calendar")
def get_calendar(
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    try:
        resp = get_ifind().get("/calendar", params={"start": start, "end": end})
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_calendar 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/bars/latest")
def get_latest_bar(
    symbol: str = Query(..., description="股票代码"),
    interval: str = Query("1d", description="周期"),
):
    client = get_client()
    try:
        bar = client.get_latest_bar(symbol, interval)
        return {"symbol": symbol, "interval": interval, "bar": bar}
    except Exception as e:
        logger.warning("get_latest_bar 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        client.close()


# ── 管理端点（Airflow DAG curl 调用）──

admin_router = APIRouter(prefix="/api/v1/admin", tags=["admin"])


@admin_router.post("/ingest")
def trigger_ingest():
    """触发 iFinD → Kafka 数据接入。从 iFinD 服务拉数据，直连 Kafka 写入。"""
    import json
    try:
        resp = get_ifind().get("/daily_bars", params={
            "symbols": "000001.SZ,600519.SH",
            "start": date.today().isoformat(),
            "end": date.today().isoformat(),
        })
        resp.raise_for_status()
        bars = resp.json()

        if not bars:
            return {"status": "ok", "bars_sent": 0, "date": date.today().isoformat()}

        from quant.shared.config import get_config
        config = get_config(config_dir=os.getenv("QUANT_CONFIG_DIR") or None)
        from kafka import KafkaProducer
        p = KafkaProducer(
            bootstrap_servers=config.kafka.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            acks=1,
        )
        topic = f"{config.kafka.topic_prefix or ''}market.bar.1d"
        for row in bars:
            row["interval"] = "1d"
            p.send(topic, value=row)
        p.flush()
        p.close()
        return {
            "status": "ok",
            "bars_sent": len(bars),
            "date": date.today().isoformat(),
            "environment": config.environment,
            "topic": topic,
        }
    except Exception as e:
        logger.warning("ingest 失败: %s", e)
        return {"status": "error", "detail": str(e)}


@admin_router.get("/verify")
def verify_data():
    """全链路数据验证：CH 今日数据 + Redis 快照。"""
    client = get_client()
    try:
        bars = client.get_bars(
            symbols=["000001.SZ"], start_date=date.today(), end_date=date.today()
        )
        bar = client.get_latest_bar("000001.SZ", "1d")
        return {
            "clickhouse_bars_today": len(bars),
            "redis_latest_bar": bool(bar),
            "status": "ok",
        }
    except Exception as e:
        return {"status": "error", "detail": str(e)}
    finally:
        client.close()


# ── 数据端点续：基本面 ──


@router.get("/fundamentals")
def get_fundamentals(
    symbols: str = Query(..., description="逗号分隔"),
    report_date: str = Query(None, description="报告期 YYYY-MM-DD"),
):
    try:
        params = {"symbols": symbols}
        if report_date:
            params["report_date"] = report_date
        resp = get_ifind().get("/fundamentals", params=params)
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_fundamentals 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/divid")
def get_divid(symbol: str = Query(..., description="股票代码")):
    """除权除息 — HTTP only（日频数据，Poller 每日更新到 Redis）。"""
    import json
    rd = get_redis()
    raw = rd.get(f"divid:{symbol}")
    if raw:
        return {"symbol": symbol, "data": json.loads(raw)}
    return {"symbol": symbol, "data": None, "error": "no data"}


# ── T3 资金面端点 ──


@router.get("/northbound")
def get_northbound(
    symbols: str = Query(""),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """北向资金流向（沪深港通）。symbols 为空时返回市场级数据。"""
    try:
        params = {"start": start, "end": end}
        if symbols:
            params["symbols"] = symbols
        resp = get_ifind().get("/northbound", params=params)
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_northbound 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/margin")
def get_margin(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """融资融券明细。"""
    try:
        resp = get_ifind().get("/margin", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_margin 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/dragon_tiger")
def get_dragon_tiger(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """龙虎榜（上榜原因 + 前五席位明细）。"""
    try:
        resp = get_ifind().get("/dragon_tiger", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_dragon_tiger 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/block_trade")
def get_block_trade(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """大宗交易明细。"""
    try:
        resp = get_ifind().get("/block_trade", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_block_trade 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/insider_trade")
def get_insider_trade(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """股东增减持。"""
    try:
        resp = get_ifind().get("/insider_trade", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_insider_trade 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── T4/T5 参考 + 事件端点 ──


@router.get("/industry")
def get_industry(symbols: str = Query(..., description="逗号分隔")):
    """行业分类（申万一级/二级 + 中信一级 + GICS）。"""
    try:
        resp = get_ifind().get("/industry", params={"symbols": symbols})
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_industry 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/performance_forecast")
def get_performance_forecast(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """业绩预告（预增/预减/扭亏等 + 净利润区间 + 变动幅度）。"""
    try:
        resp = get_ifind().get("/performance_forecast", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_performance_forecast 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/dividend_plan")
def get_dividend_plan(
    symbols: str = Query(..., description="逗号分隔"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """分红方案（每10股派息/送股/转增 + 除权日/登记日/实施状态）。"""
    try:
        resp = get_ifind().get("/dividend_plan", params={
            "symbols": symbols, "start": start, "end": end,
        })
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_dividend_plan 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/ipo")
def get_ipo(
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
):
    """IPO 信息（发行价/市盈率/发行量/中签率/首日表现）。"""
    try:
        resp = get_ifind().get("/ipo", params={"start": start, "end": end})
        resp.raise_for_status()
        data = resp.json()
        return {"count": len(data), "data": data}
    except Exception as e:
        logger.warning("get_ipo 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── tick 级K线（从 iFinD THS_SS 快照聚合 → CH market_ticks）──

_TICK_VIEWS = {
    "3s":  "market_ticks",
    "15s": "bars_15s",
    "30s": "bars_30s",
    "1m":  "bars_1m",
    "5m":  "bars_5m",
}


@router.get("/tick_bars")
def get_tick_bars(
    symbol: str = Query(..., description="单只股票代码"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    interval: str = Query("1m", description="3s/15s/30s/1m/5m"),
):
    """tick 级K线。数据来源：iFinD THS_SS 快照 → CH market_ticks。"""
    client = get_client()
    try:
        view = _TICK_VIEWS.get(interval)
        if not view:
            raise HTTPException(status_code=400, detail=f"不支持的 interval: {interval}")

        database = client.config.clickhouse.database
        if interval == "3s":
            sql = f"""
                SELECT trade_time AS bar_time, latest AS open, latest AS high,
                       latest AS low, latest AS close, volume, amount, 1 AS tick_count
                FROM {database}.market_ticks
                WHERE symbol='{symbol}' AND trade_date BETWEEN '{start}' AND '{end}'
                ORDER BY trade_time
            """
        else:
            sql = f"""
                SELECT bar_time, open, high, low, close, volume, amount, tick_count
                FROM {database}.{view}
                WHERE symbol='{symbol}' AND trade_date BETWEEN '{start}' AND '{end}'
                ORDER BY bar_time
            """

        result = client.ch.query(sql)
        data = [dict(r) for r in result.named_results()]
        return {"symbol": symbol, "interval": interval, "count": len(data), "data": data}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    finally:
        client.close()
