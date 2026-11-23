"""FastAPI 数据接口服务入口。

启动:
  uvicorn quant.api.app:app --host 0.0.0.0 --port 26001 --reload
"""

from contextlib import asynccontextmanager
from datetime import datetime, time as clock_time
import os
from pathlib import Path
import time
from zoneinfo import ZoneInfo

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from quant.api.watchdog import data_api_health
from quant.api.quote_latest_hub import quote_latest_hub
from quant.api.qmt_l2_event_hub import qmt_l2_event_hub


@asynccontextmanager
async def lifespan(app: FastAPI):
    await qmt_l2_event_hub.start()
    await quote_latest_hub.start()
    await data_api_health.start()
    try:
        yield
    finally:
        await data_api_health.stop()
        await quote_latest_hub.stop()
        await qmt_l2_event_hub.stop()


app = FastAPI(
    title="XuanLingQuantDinger Data API",
    version="0.1.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

from quant.api.routes import data
app.include_router(data.router)
app.include_router(data.admin_router)

from quant.api.routes import quote
app.include_router(quote.router)

from quant.api.routes import factor
app.include_router(factor.router)

from quant.api.routes import signal
app.include_router(signal.router)

from quant.api.routes import ai
app.include_router(ai.router)

from fastapi.responses import FileResponse

from quant.api.websocket import (
    ws_dashboard,
    ws_factor,
    ws_intraday,
    ws_quote,
    ws_poller_l2_order,
    ws_poller_l2_quote,
    ws_poller_l2_transaction,
)


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_REQUIRED_L2_PERIODS = ("l2quote", "l2order", "l2transaction")


def _market_data_expected(now: datetime | None = None) -> bool:
    """Return whether intraday L2 freshness must gate readiness."""
    current = now.astimezone(_SHANGHAI) if now else datetime.now(_SHANGHAI)
    if current.weekday() >= 5:
        return False
    value = current.timetz().replace(tzinfo=None)
    return (
        clock_time(9, 15) <= value <= clock_time(11, 30)
        or clock_time(12, 55) <= value <= clock_time(15, 5)
    )




def _apply_qmt_data_readiness(snapshot: dict, poller_l2: dict) -> dict:
    """Separate API process liveness from real-time QMT data readiness."""
    snapshot["poller_l2"] = poller_l2
    process_ready = bool(snapshot.get("process_ready", snapshot.get("ready")))
    expected = _market_data_expected()
    max_age = float(os.getenv("QMT_DATA_READY_L2_MAX_AGE_SECONDS", "15"))
    periods = poller_l2.get("periods") if isinstance(poller_l2, dict) else {}
    period_health: dict[str, dict] = {}
    for period in _REQUIRED_L2_PERIODS:
        raw = periods.get(period) if isinstance(periods, dict) else None
        raw = raw if isinstance(raw, dict) else {}
        age = raw.get("last_received_age_seconds")
        fresh = (
            bool(raw.get("receiver_ready"))
            and isinstance(age, (int, float))
            and age <= max_age
        )
        period_health[period] = {
            "ready": fresh,
            "last_received_age_seconds": age,
        }
    quote_ready = bool(
        snapshot.get("capabilities", {})
        .get("l2_realtime", {})
        .get("ready")
    )
    components = {
        "poller_l2": bool(poller_l2.get("ready")) if isinstance(poller_l2, dict) else False,
        "periods": all(item["ready"] for item in period_health.values()),
        "quote": quote_ready,
    }
    realtime_ready = not expected or all(components.values())
    realtime_reason = None
    if expected and not realtime_ready:
        realtime_reason = "realtime components unavailable: " + ", ".join(
            name for name, ready in components.items() if not ready
        )
    snapshot["process_ready"] = process_ready
    snapshot["data_expected"] = expected
    # ``data_ready`` remains as a compatibility alias for realtime readiness.
    # Cold storage is deliberately not a prerequisite for QMT or WS readiness.
    snapshot["data_ready"] = realtime_ready
    snapshot["realtime_ready"] = realtime_ready
    snapshot["realtime_reason"] = realtime_reason
    snapshot["qmt_realtime"] = {
        "components": components,
        "periods": period_health,
    }
    snapshot["ready"] = process_ready and realtime_ready
    snapshot["status"] = "ready" if snapshot["ready"] else "not_ready"
    return snapshot
from fastapi.routing import APIWebSocketRoute
app.router.routes.append(APIWebSocketRoute("/ws/dashboard", ws_dashboard))
app.router.routes.append(APIWebSocketRoute("/ws/quote", ws_quote))
app.router.routes.append(
    APIWebSocketRoute("/ws/poller/l2/quote", ws_poller_l2_quote)
)
app.router.routes.append(
    APIWebSocketRoute("/ws/poller/l2/order", ws_poller_l2_order)
)
app.router.routes.append(
    APIWebSocketRoute("/ws/poller/l2/transaction", ws_poller_l2_transaction)
)
app.router.routes.append(APIWebSocketRoute("/ws/intraday", ws_intraday))
app.router.routes.append(APIWebSocketRoute("/ws/factor", ws_factor))


@app.get("/health")
def health():
    """Backward-compatible health endpoint backed by real readiness state."""
    snapshot = _apply_qmt_data_readiness(
        data_api_health.snapshot(), qmt_l2_event_hub.health_snapshot()
    )
    snapshot["readiness_status"] = snapshot["status"]
    snapshot["status"] = "ok"
    return snapshot


@app.get("/live")
def live():
    return {"status": "live"}


@app.get("/ready")
def ready():
    snapshot = _apply_qmt_data_readiness(
        data_api_health.snapshot(), qmt_l2_event_hub.health_snapshot()
    )
    return JSONResponse(snapshot, status_code=200 if snapshot["ready"] else 503)


@app.get("/health/details")
def health_details():
    snapshot = _apply_qmt_data_readiness(
        data_api_health.snapshot(), qmt_l2_event_hub.health_snapshot()
    )
    snapshot["latest_frame"] = quote_latest_hub.health_snapshot()
    return snapshot


@app.get("/lab")
def factor_lab():
    """因子实验室前端页面。"""
    from pathlib import Path
    html_path = Path(__file__).resolve().parent.parent.parent / "frontend" / "factor-lab.html"
    return FileResponse(str(html_path), media_type="text/html; charset=utf-8")


@app.get("/lab/{_:path}")
def factor_lab_static(_: str):
    """因子实验室静态资源（预留）。"""
    return {"status": "ok"}
