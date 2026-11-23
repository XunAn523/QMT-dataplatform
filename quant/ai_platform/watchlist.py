"""M9 大模型中台 — 观察池分析器。

每日自动分析观察池所有股票 → JSON 报告 → 持久化 PG。

用法:
    from quant.ai_platform.watchlist import WatchlistAnalyzer
    wa = WatchlistAnalyzer()
    results = wa.analyze_watchlist()
"""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

_SYSTEM_PROMPT = """你是A股量化分析师。请基于提供的股票数据做专业分析。

规则:
1. 技术面结合基本面综合判断
2. 给出明确的趋势判断（多头/空头/震荡）
3. 标注关键支撑和压力位
4. 识别风险因素
5. 只输出JSON, 不要其他文字"""


class WatchlistAnalyzer:
    """观察池 AI 分析器。"""

    def __init__(self, env: str = "dev", config_dir: str = "/opt/quant-platform/config"):
        from quant.shared.config import get_config
        self.config = get_config(env, config_dir)
        self.env = env

    @property
    def kb(self):
        from quant.ai_platform.knowledge import StockKB
        return StockKB(self.env)

    @property
    def context_builder(self):
        from quant.ai_platform.context import ContextBuilder
        return ContextBuilder(self.env)

    @property
    def llm(self):
        from quant.ai_platform.client import get_client
        return get_client()

    # ═══════════════════════════════════════════════════════════════
    # 单只股票分析
    # ═══════════════════════════════════════════════════════════════

    def analyze_stock(
        self, symbol: str, lookback_days: int = 60, save: bool = True
    ) -> Optional[Dict[str, Any]]:
        """对单只股票做完整 AI 分析。"""
        # 构建上下文 Prompt
        prompt = self.context_builder.build_analysis_prompt(symbol, lookback_days)

        # LLM 推理
        raw = self.llm.ask(prompt, system=_SYSTEM_PROMPT, temperature=0.3, max_tokens=1024)
        if not raw:
            return None

        # 解析 JSON
        analysis = self._parse_json(raw)
        if not analysis:
            return None

        analysis["symbol"] = symbol
        analysis["analysis_date"] = str(date.today())

        # 保存
        if save:
            self.kb.save_analysis(symbol, analysis, raw)
            # 索引为知识文档
            self.kb.index_document(
                symbol, "ai_analysis",
                f"{symbol} AI分析 {date.today()}",
                raw, str(date.today()),
            )

        return analysis

    # ═══════════════════════════════════════════════════════════════
    # 盘中实时分析（Redis L1/L2）
    # ═══════════════════════════════════════════════════════════════

    def analyze_intraday(
        self, symbol: str, save: bool = True, fast: bool = True
    ) -> Optional[Dict[str, Any]]:
        """盘中实时分析——基于 Redis L1/L2 数据。

        fast=True: 快模式 max_tokens=384 (~20s), 正常模式 512 (~28s)
        """
        prompt = self.context_builder.build_intraday_prompt(symbol)

        system = (
            "你是A股量化交易团队，包含三个角色：技术分析师、资金分析师、风控官。"
            "请从三个角度分析即时走势，最终由交易员综合决策。"
            "简洁扼要，每个角色2-3句话。只输出JSON，不要markdown代码块。"
        )

        tokens = 384 if fast else 512
        raw = self.llm.ask(prompt, system=system, temperature=0.3, max_tokens=tokens)
        if not raw:
            return None

        analysis = self._parse_json(raw)
        if not analysis:
            return None

        analysis["symbol"] = symbol
        analysis["analysis_date"] = str(date.today())
        analysis["type"] = "intraday"

        if save:
            self.kb.save_analysis(symbol, analysis, raw)

        return analysis

    def batch_analyze_intraday(
        self, limit: int = 5, save: bool = True
    ) -> List[Dict[str, Any]]:
        """批量盘中分析观察池股票。"""
        watchlist = self.kb.get_watchlist()
        if not watchlist:
            logger.warning("观察池为空")
            return []

        symbols = [w["symbol"] for w in watchlist[:limit]]
        logger.info("盘中批量分析: %d 只股票", len(symbols))

        results = []
        for sym in symbols:
            logger.info("盘中分析: %s", sym)
            r = self.analyze_intraday(sym, save)
            if r:
                results.append(r)
                logger.info("  → %s 置信度: %.0f%%", r.get("direction", "?"), r.get("confidence", 0) * 100)

        results.sort(key=lambda x: x.get("confidence", 0), reverse=True)
        return results

    # ═══════════════════════════════════════════════════════════════
    # 批量分析
    # ═══════════════════════════════════════════════════════════════

    def analyze_watchlist(
        self, lookback_days: int = 60, limit: int = 10, save: bool = True
    ) -> List[Dict[str, Any]]:
        """批量分析观察池股票。"""
        watchlist = self.kb.get_watchlist()
        if not watchlist:
            logger.warning("观察池为空，请先添加股票")
            return []

        symbols = [w["symbol"] for w in watchlist[:limit]]
        logger.info("开始分析观察池: %d 只股票", len(symbols))

        results = []
        for sym in symbols:
            logger.info("分析中: %s", sym)
            analysis = self.analyze_stock(sym, lookback_days, save)
            if analysis:
                results.append(analysis)
                logger.info("  → %s (置信度: %.2f)", analysis.get("trend", "?"), analysis.get("confidence", 0))
            else:
                logger.warning("  → 分析失败")

        # 汇总排序
        results.sort(key=lambda x: x.get("confidence", 0), reverse=True)
        return results

    # ═══════════════════════════════════════════════════════════════
    # 异动检测
    # ═══════════════════════════════════════════════════════════════

    def detect_anomalies(
        self, symbol: str, threshold: float = 0.03
    ) -> List[Dict[str, Any]]:
        """检测股票异动（与近N日行为模式不同）。"""
        client = self.context_builder._get_client()
        alerts = []

        try:
            bars = client.get_bars(
                [symbol], date.today() - timedelta(days=30), date.today()
            )
            if bars.is_empty():
                return alerts

            closes = bars["close"].to_list()
            volumes = bars["volume"].to_list()

            if len(closes) < 5:
                return alerts

            # 价格异动
            today_chg = abs(closes[-1] / closes[-2] - 1)
            avg_chg = sum(abs(closes[i] / closes[i - 1] - 1) for i in range(1, len(closes))) / (len(closes) - 1)
            if today_chg > avg_chg * 3 and today_chg > threshold:
                alerts.append({
                    "type": "price_spike", "symbol": symbol,
                    "change_pct": round(today_chg * 100, 2),
                    "message": f"价格异常波动 {today_chg*100:.1f}% (均 {avg_chg*100:.1f}%)",
                })

            # 量能异动
            vol_today = volumes[-1]
            vol_avg = sum(volumes[:-1]) / (len(volumes) - 1) if len(volumes) > 1 else 1
            if vol_avg > 0 and vol_today / vol_avg > 3:
                alerts.append({
                    "type": "volume_spike", "symbol": symbol,
                    "volume_ratio": round(vol_today / vol_avg, 1),
                    "message": f"放量异常 {vol_today/vol_avg:.1f}x 均量",
                })

        finally:
            client.close()

        return alerts

    def detect_watchlist_anomalies(self) -> List[Dict[str, Any]]:
        """批量异动检测。"""
        watchlist = self.kb.get_watchlist()
        all_alerts = []
        for w in watchlist[:20]:
            alerts = self.detect_anomalies(w["symbol"])
            all_alerts.extend(alerts)
        return all_alerts

    # ═══════════════════════════════════════════════════════════════
    # 报告生成
    # ═══════════════════════════════════════════════════════════════

    def generate_daily_report(self, results: List[Dict[str, Any]]) -> str:
        """生成 Markdown 日报。"""
        if not results:
            return "# AI 观察池日报\n\n无分析结果"

        md = f"# AI 观察池日报 — {date.today()}\n\n"
        md += f"分析股票: {len(results)} 只 | 模型: Qwen3-32B-LoRA\n\n"

        # 按趋势分组
        bulls = [r for r in results if r.get("trend") == "多头"]
        bears = [r for r in results if r.get("trend") == "空头"]
        shakes = [r for r in results if r.get("trend") == "震荡"]

        md += f"## 汇总\n"
        md += f"- 多头: {len(bulls)} | 空头: {len(bears)} | 震荡: {len(shakes)}\n\n"

        for r in results:
            md += f"### {r['symbol']} — {r.get('trend', '?')} (置信度: {r.get('confidence', 0):.0%})\n"
            md += f"- 支撑: {r.get('support_price', 'N/A')} | 压力: {r.get('resistance_price', 'N/A')}\n"
            factors = r.get("key_factors", [])
            if factors:
                md += f"- 关键因子: {', '.join(factors[:5])}\n"
            risks = r.get("risk_flags", [])
            if risks:
                md += f"- ⚠️ 风险: {', '.join(risks)}\n"
            md += f"- 建议: {r.get('recommendation', '无')}\n\n"

        return md

    # ═══════════════════════════════════════════════════════════════
    # 辅助
    # ═══════════════════════════════════════════════════════════════

    @staticmethod
    def _parse_json(raw: str) -> Optional[Dict]:
        """增强 JSON 解析：处理 markdown 代码块、尾部逗号等常见 LLM 输出格式。"""
        text = raw.strip()

        # 1. 剥离 markdown 代码块 ```json ... ```
        if "```" in text:
            # 取第一个代码块的内容
            parts = text.split("```")
            for p in parts:
                p = p.strip()
                if p.startswith("json"):
                    p = p[4:].strip()
                if p.startswith("{") or p.startswith("["):
                    text = p
                    break

        # 2. 提取最外层 JSON 对象
        start = text.find("{")
        end = text.rfind("}") + 1
        if start < 0 or end <= start:
            return None
        candidate = text[start:end]

        # 3. 尝试直接解析
        try:
            return json.loads(candidate)
        except json.JSONDecodeError:
            pass

        # 4. 清理尾部逗号后重试
        import re
        cleaned = re.sub(r',\s*}', '}', candidate)
        cleaned = re.sub(r',\s*]', ']', cleaned)
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            pass

        logger.debug("JSON 解析失败，原始输出前200字: %s", raw[:200])
        return None
