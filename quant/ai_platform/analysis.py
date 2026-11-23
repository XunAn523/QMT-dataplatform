"""M9 大模型中台 — AI 量化分析。

K线技术分析 + 回测绩效归因 + 因子评估报告。

用法:
    from quant.ai_platform.analysis import AIAnalyst
    analyst = AIAnalyst()
    result = analyst.technical_analysis("000001.SZ")
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

import polars as pl

logger = logging.getLogger(__name__)


@dataclass
class TechnicalReport:
    """技术分析报告。"""
    symbol: str
    analysis_date: str
    trend: str = "震荡"       # 多头/空头/震荡
    support: float = 0.0
    resistance: float = 0.0
    volume_signal: str = ""    # 放量/缩量/正常
    recommendation: str = ""   # AI 建议
    confidence: float = 0.5    # 置信度


class AIAnalyst:
    """AI 量化分析师 — 技术面/基本面/风控分析。"""

    def __init__(self, client=None):
        self._client = client

    @property
    def client(self):
        if self._client is None:
            from quant.ai_platform.client import get_client
            self._client = get_client()
        return self._client

    # ═══════════════════════════════════════════════════════════════
    # 技术面分析
    # ═══════════════════════════════════════════════════════════════

    def technical_analysis(
        self, symbol: str, lookback_days: int = 60, env: str = "dev"
    ) -> TechnicalReport:
        """对单只股票做技术面 AI 分析。"""
        bars = self._get_bars(symbol, lookback_days, env)
        if bars.is_empty():
            return TechnicalReport(symbol=symbol, analysis_date=str(date.today()))

        summary = self._bars_to_summary(symbol, bars)
        raw = self.client.analyze_technicals(symbol, summary)

        # 解析 LLM 输出
        trend = "震荡"
        support = resistance = 0.0
        if "多头" in raw or "上涨" in raw:
            trend = "多头"
        elif "空头" in raw or "下跌" in raw:
            trend = "空头"

        # 尝试提取价格
        import re
        prices = re.findall(r"(\d+\.?\d*)", raw)
        if len(prices) >= 2:
            try:
                support = float(prices[0])
                resistance = float(prices[1])
            except ValueError:
                pass

        return TechnicalReport(
            symbol=symbol,
            analysis_date=str(date.today()),
            trend=trend,
            support=support,
            resistance=resistance,
            volume_signal="放量" if "放量" in raw else "缩量" if "缩量" in raw else "正常",
            recommendation=raw[:200],
            confidence=0.6 if trend != "震荡" else 0.3,
        )

    def batch_technical_analysis(
        self, symbols: List[str], lookback_days: int = 60, env: str = "dev"
    ) -> List[TechnicalReport]:
        """批量技术分析。"""
        return [self.technical_analysis(s, lookback_days, env) for s in symbols]

    # ═══════════════════════════════════════════════════════════════
    # 回测绩效归因
    # ═══════════════════════════════════════════════════════════════

    def performance_attribution(
        self,
        equity_curve: List[float],
        trades: List[dict],
        benchmark: str = "000300.SH",
    ) -> str:
        """AI 对回测结果做绩效归因分析。"""
        if not equity_curve or not trades:
            return "无数据"

        import statistics
        total_return = (equity_curve[-1] / equity_curve[0] - 1) * 100 if equity_curve[0] > 0 else 0
        win_trades = [t for t in trades if float(t.get("pnl", 0)) > 0]
        loss_trades = [t for t in trades if float(t.get("pnl", 0)) <= 0]
        win_rate = len(win_trades) / len(trades) * 100 if trades else 0

        summary = (
            f"总收益率: {total_return:.1f}%, "
            f"交易次数: {len(trades)}, "
            f"胜率: {win_rate:.1f}%, "
            f"盈利交易: {len(win_trades)}, "
            f"亏损交易: {len(loss_trades)}, "
            f"基准: {benchmark}"
        )

        return self.client.ask(
            f"分析以下回测绩效并给出改进建议：\n{summary}",
            system="你是量化策略分析师。请用中文分析策略表现并给出3条改进建议。",
            temperature=0.3,
            max_tokens=256,
        )

    # ═══════════════════════════════════════════════════════════════
    # 因子评估报告
    # ═══════════════════════════════════════════════════════════════

    def factor_evaluation_report(
        self, factor_name: str, ic_stats: Dict[str, Any]
    ) -> str:
        """AI 生成因子评估报告。"""
        summary = json.dumps(ic_stats, ensure_ascii=False, indent=2)
        return self.client.ask(
            f"分析以下因子 '{factor_name}' 的IC评估数据，给出改进建议：\n{summary}",
            system="你是量化因子研究员。简洁分析因子表现并给出优化方向。",
            temperature=0.3,
            max_tokens=256,
        )

    # ═══════════════════════════════════════════════════════════════
    # 市场总览
    # ═══════════════════════════════════════════════════════════════

    def market_brief(self, env: str = "dev") -> str:
        """AI 生成每日市场简报。"""
        from quant.data_platform.client import DataClient
        from quant.shared.config import get_config

        config = get_config(env, config_dir="/opt/quant-platform/config")
        client = DataClient(config)

        today = date.today()
        try:
            # 取沪深300日K
            idx_bars = client.get_index_bars(["000300.SH"], today - timedelta(days=5), today)
            if idx_bars.is_empty():
                client.close()
                return "数据不足"

            last_5 = idx_bars.sort("date", descending=True).head(5)
            summary = ""
            for row in last_5.iter_rows(named=True):
                chg = (float(row["close"]) / float(row["open"]) - 1) * 100
                summary += f"{row['date']}: O={row['open']:.0f} C={row['close']:.0f} ({chg:+.1f}%), "

            client.close()

            return self.client.ask(
                f"沪深300近5日走势：{summary}\n请写50字市场简报。",
                temperature=0.3, max_tokens=128,
            )
        finally:
            client.close()

    # ═══════════════════════════════════════════════════════════════
    # 辅助
    # ═══════════════════════════════════════════════════════════════

    def _get_bars(self, symbol: str, lookback: int, env: str) -> pl.DataFrame:
        from quant.data_platform.client import DataClient
        from quant.shared.config import get_config

        config = get_config(env, config_dir="/opt/quant-platform/config")
        client = DataClient(config)
        try:
            end = date.today()
            start = end - timedelta(days=lookback + 5)
            return client.get_bars([symbol], start, end)
        finally:
            client.close()

    def _bars_to_summary(self, symbol: str, bars: pl.DataFrame) -> str:
        if bars.is_empty():
            return f"{symbol}: 无数据"

        closes = bars["close"].to_list()
        volumes = bars["volume"].to_list()
        latest = closes[-1]

        ma5 = sum(closes[-5:]) / min(5, len(closes[-5:]))
        ma20 = sum(closes[-20:]) / min(20, len(closes[-20:]))
        high_20 = max(closes[-20:]) if len(closes) >= 20 else max(closes)
        low_20 = min(closes[-20:]) if len(closes) >= 20 else min(closes)

        vol_latest = volumes[-1] if volumes else 0
        vol_avg = sum(volumes[-20:]) / min(20, len(volumes[-20:]))

        return (
            f"{symbol}: 最新价={latest:.2f}, "
            f"MA5={ma5:.2f}, MA20={ma20:.2f}, "
            f"20日最高={high_20:.2f}, 20日最低={low_20:.2f}, "
            f"当日成交量={vol_latest:,.0f}, 20日均量={vol_avg:,.0f}, "
            f"近5日涨跌幅={((closes[-1]/closes[-5]-1)*100) if len(closes)>=5 else 0:.1f}%"
        )
