"""M9 大模型中台 — 财经 NLP 模块。

公告/研报/新闻 → LLM 结构化提取 → 情绪因子/事件标签。

用法:
    from quant.ai_platform.nlp import FinancialNLP
    nlp = FinancialNLP()
    result = nlp.extract_announcement(announcement_text)
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


@dataclass
class AnnouncementResult:
    """公告解析结果。"""
    symbol: str
    title: str = ""
    announce_date: str = ""
    company: str = ""
    report_period: str = ""
    revenue_yoy: Optional[float] = None
    profit_yoy: Optional[float] = None
    eps: Optional[float] = None
    dividend: str = ""
    highlights: List[str] = field(default_factory=list)
    sentiment: str = "neutral"
    key_risks: List[str] = field(default_factory=list)
    raw_text_snippet: str = ""


@dataclass
class SentimentResult:
    """情绪分析结果。"""
    score: float = 0.0        # -1 到 1
    category: str = "neutral"  # positive / negative / neutral
    reason: str = ""
    source_text: str = ""


class FinancialNLP:
    """财经 NLP 引擎 — 公告解析 + 情绪分析 + 关键信息提取。"""

    def __init__(self, client=None):
        """
        Args:
            client: AIClient 实例（None 则 lazy init）
        """
        self._client = client

    @property
    def client(self):
        if self._client is None:
            from quant.ai_platform.client import get_client
            self._client = get_client()
        return self._client

    # ═══════════════════════════════════════════════════════════════
    # 公告解析
    # ═══════════════════════════════════════════════════════════════

    def extract_announcement(
        self, symbol: str, text: str, title: str = "", announce_date: str = ""
    ) -> Optional[AnnouncementResult]:
        """从公告文本中提取结构化信息。"""
        raw = self.client.extract_financials(text)
        if not raw:
            return None

        try:
            return AnnouncementResult(
                symbol=symbol,
                title=title,
                announce_date=announce_date,
                company=raw.get("company", ""),
                report_period=raw.get("report_period", ""),
                revenue_yoy=self._parse_pct(raw.get("revenue_yoy", "")),
                profit_yoy=self._parse_pct(raw.get("profit_yoy", "")),
                eps=self._parse_float(raw.get("eps", "")),
                dividend=raw.get("dividend", ""),
                highlights=raw.get("highlights", []) or [],
                sentiment=raw.get("sentiment", "neutral"),
                key_risks=raw.get("key_risks", []) or [],
                raw_text_snippet=text[:500],
            )
        except Exception as e:
            logger.warning("公告结果解析失败: %s", e)
            return None

    def batch_extract_from_db(
        self, symbols: List[str], days: int = 7, env: str = "dev"
    ) -> List[AnnouncementResult]:
        """从 PG announcements 表批量提取公告。"""
        from quant.data_platform.client import DataClient
        from quant.shared.config import get_config

        config = get_config(env, config_dir="/opt/quant-platform/config")
        dc = DataClient(config)

        results = []
        try:
            for sym in symbols:
                df = dc.get_announcements(symbols=[sym])
                if df.is_empty():
                    continue
                for row in df.iter_rows(named=True):
                    text = str(row.get("content", row.get("summary", "")))
                    if len(text) < 50:
                        continue
                    result = self.extract_announcement(
                        sym, text,
                        title=str(row.get("title", "")),
                    )
                    if result:
                        results.append(result)
        finally:
            dc.close()

        return results

    # ═══════════════════════════════════════════════════════════════
    # 情绪分析
    # ═══════════════════════════════════════════════════════════════

    def analyze_sentiment(self, text: str) -> SentimentResult:
        """对单条新闻/研报做情绪分析。"""
        raw = self.client.score_sentiment(text)
        return SentimentResult(
            score=float(raw.get("score", 0)),
            category=raw.get("category", "neutral"),
            reason=raw.get("reason", ""),
            source_text=text[:500],
        )

    def batch_sentiment(self, texts: List[str]) -> List[SentimentResult]:
        """批量情绪分析。"""
        return [self.analyze_sentiment(t) for t in texts]

    # ═══════════════════════════════════════════════════════════════
    # 关键信息提取
    # ═══════════════════════════════════════════════════════════════

    def extract_key_metrics(self, text: str) -> Dict[str, Any]:
        """从任意财经文本中提取关键指标。"""
        result = self.client.ask_json(
            f"从以下文本提取关键财务指标：\n\n{text[:3000]}\n\n"
            '输出 JSON：{{\n'
            '  "revenue": "营收(亿元)",\n'
            '  "net_profit": "净利润(亿元)",\n'
            '  "pe": "市盈率",\n'
            '  "roe": "ROE%",\n'
            '  "debt_ratio": "负债率%",\n'
            '  "events": ["重大事件1","事件2"],\n'
            '  "outlook": "管理层展望"\n'
            '}}',
            temperature=0.1,
        )
        return result or {}

    def summarize_report(self, text: str) -> str:
        """长文本研报摘要。"""
        return self.client.ask(
            f"用100字摘要以下研报要点：\n\n{text[:5000]}",
            system="你是金融研究助理。简洁准确地摘要研报要点。",
            temperature=0.3,
            max_tokens=256,
        )

    # ═══════════════════════════════════════════════════════════════
    # 辅助
    # ═══════════════════════════════════════════════════════════════

    @staticmethod
    def _parse_pct(val) -> Optional[float]:
        """将百分比字符串转为 float。"""
        if val is None:
            return None
        s = str(val).replace("%", "").replace("+", "").strip()
        try:
            return float(s)
        except (ValueError, TypeError):
            return None

    @staticmethod
    def _parse_float(val) -> Optional[float]:
        try:
            return float(val) if val else None
        except (ValueError, TypeError):
            return None
