"""M9 大模型中台 — REST API 端点。

提供给前端 AI 研究助手调用。

端点:
    POST /api/v1/ai/ask          — 自由对话
    POST /api/v1/ai/analyze      — 技术面分析
    POST /api/v1/ai/sentiment    — 情绪分析
    GET  /api/v1/ai/health       — AI 服务状态
"""

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/v1/ai", tags=["AI 大模型"])

# ── 请求模型 ──


class AskRequest(BaseModel):
    prompt: str = Field(..., description="问题")
    temperature: float = Field(0.3, ge=0.0, le=1.0, description="温度")


class AnalyzeRequest(BaseModel):
    symbol: str = Field(..., description="股票代码 如 000001.SZ")
    lookback_days: int = Field(60, ge=5, le=252, description="回看天数")


class SentimentRequest(BaseModel):
    text: str = Field(..., description="待分析的新闻/公告文本")


# ── 响应模型 ──


class AskResponse(BaseModel):
    answer: str
    model: str = "qwen3-32b-lora"


class AnalyzeResponse(BaseModel):
    symbol: str
    trend: str
    support: float
    resistance: float
    recommendation: str


class SentimentResponse(BaseModel):
    score: float
    category: str
    reason: str


class HealthResponse(BaseModel):
    status: str
    model: str


# ── 端点 ──


@router.get("/health", response_model=HealthResponse)
def ai_health():
    """AI 推理服务状态检查。"""
    from quant.ai_platform.client import get_client
    client = get_client()
    ok = client.check_health()
    return HealthResponse(
        status="ok" if ok else "unavailable",
        model="qwen3-32b-lora",
    )


@router.post("/ask", response_model=AskResponse)
def ai_ask(req: AskRequest):
    """自由对话。"""
    from quant.ai_platform.client import get_client
    client = get_client()
    answer = client.ask(req.prompt, temperature=req.temperature)
    if not answer:
        raise HTTPException(503, "AI 推理服务不可用")
    return AskResponse(answer=answer)


@router.post("/analyze", response_model=AnalyzeResponse)
def ai_analyze(req: AnalyzeRequest):
    """单只股票技术面 AI 分析。"""
    from quant.ai_platform.analysis import AIAnalyst
    analyst = AIAnalyst()
    result = analyst.technical_analysis(req.symbol, req.lookback_days)
    return AnalyzeResponse(
        symbol=result.symbol,
        trend=result.trend,
        support=result.support,
        resistance=result.resistance,
        recommendation=result.recommendation,
    )


@router.post("/sentiment", response_model=SentimentResponse)
def ai_sentiment(req: SentimentRequest):
    """新闻/公告情绪分析。"""
    from quant.ai_platform.nlp import FinancialNLP
    nlp = FinancialNLP()
    result = nlp.analyze_sentiment(req.text)
    return SentimentResponse(
        score=result.score,
        category=result.category,
        reason=result.reason,
    )


@router.post("/nlp/announcement")
def ai_extract_announcement(
    symbol: str = Query(...),
    text: str = Query(...),
    title: str = Query(""),
):
    """公告结构化提取。"""
    from quant.ai_platform.nlp import FinancialNLP
    nlp = FinancialNLP()
    result = nlp.extract_announcement(symbol, text, title)
    if not result:
        raise HTTPException(500, "提取失败")
    return {
        "symbol": result.symbol,
        "company": result.company,
        "report_period": result.report_period,
        "revenue_yoy": result.revenue_yoy,
        "profit_yoy": result.profit_yoy,
        "sentiment": result.sentiment,
        "highlights": result.highlights,
    }


# ── 盘中分析查询（前端初始加载 / 轮询降级） ──

@router.get("/intraday/latest")
async def get_intraday_latest(symbols: str = Query("")):
    """获取最新盘中 AI 分析结果（从 Redis 读取）。

    用法:
      GET /api/v1/ai/intraday/latest                   → 全部 9 只观察池
      GET /api/v1/ai/intraday/latest?symbols=688981.SH,002747.SZ  → 指定股票
    """
    from quant.api.deps import get_redis
    import json as _json

    rd = get_redis()
    if symbols:
        syms = [s.strip() for s in symbols.split(",")]
    else:
        syms = [
            "688981.SH", "688449.SH", "688798.SH", "688469.SH", "688536.SH",
            "688396.SH", "688126.SH", "002747.SZ", "605358.SH",
        ]

    results = {}
    for s in syms:
        raw = rd.get(f"m9:latest:{s}")
        if raw:
            try:
                results[s] = _json.loads(raw)
            except _json.JSONDecodeError:
                pass

    return {"count": len(results), "stocks": results}
