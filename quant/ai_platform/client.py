"""M9 大模型中台 — LLM 客户端。

封装 Qwen3-32B LoRA 推理服务（OpenAI 兼容 API）。

用法:
    from quant.ai_platform.client import AIClient
    client = AIClient()
    answer = client.ask("分析000001.SZ当前走势")
"""

from __future__ import annotations

import json
import logging
import os
import time
from typing import Any, Dict, List, Optional

import requests

logger = logging.getLogger(__name__)

_BASE_URL = os.getenv("AI_SERVICE_URL", "http://192.168.251.1:8867/v1")
_DEFAULT_MODEL = "qwen3-32b-lora"
_DEFAULT_TIMEOUT = 120
_DEFAULT_MAX_TOKENS = 512
_DEFAULT_TEMPERATURE = 0.3


class AIClient:
    """大模型推理客户端（OpenAI 兼容 API）。"""

    def __init__(
        self,
        base_url: str = _BASE_URL,
        model: str = _DEFAULT_MODEL,
        timeout: int = _DEFAULT_TIMEOUT,
    ):
        self.base_url = base_url
        self.model = model
        self.timeout = timeout

    # ═══════════════════════════════════════════════════════════════
    # 基础推理
    # ═══════════════════════════════════════════════════════════════

    def ask(
        self,
        prompt: str,
        system: str = "",
        temperature: float = _DEFAULT_TEMPERATURE,
        max_tokens: int = _DEFAULT_MAX_TOKENS,
        stream: bool = False,
    ) -> str:
        """单轮对话。"""
        messages = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})

        t0 = time.monotonic()
        try:
            resp = requests.post(
                f"{self.base_url}/chat/completions",
                json={
                    "model": self.model,
                    "messages": messages,
                    "max_tokens": max_tokens,
                    "temperature": temperature,
                    "stream": stream,
                },
                timeout=self.timeout,
            )
            resp.raise_for_status()
            body = resp.json()
            content = body["choices"][0]["message"]["content"]
            elapsed = time.monotonic() - t0
            logger.info("LLM 推理完成: %d chars, %.1fs", len(content), elapsed)
            return content
        except requests.Timeout:
            logger.error("LLM 推理超时 (%.1fs)", self.timeout)
            return ""
        except Exception as e:
            logger.error("LLM 推理失败: %s", e)
            return ""

    def ask_json(
        self,
        prompt: str,
        system: str = "请以 JSON 格式回答。",
        temperature: float = 0.1,
        max_tokens: int = 1024,
    ) -> Optional[Dict[str, Any]]:
        """请求 JSON 结构化输出。"""
        raw = self.ask(prompt, system=system, temperature=temperature, max_tokens=max_tokens)
        if not raw:
            return None
        try:
            # 提取 JSON 块
            start = raw.find("{")
            end = raw.rfind("}") + 1
            if start >= 0 and end > start:
                return json.loads(raw[start:end])
            return None
        except json.JSONDecodeError:
            logger.warning("LLM JSON 解析失败: %s", raw[:200])
            return None

    def check_health(self) -> bool:
        """检查推理服务连通性。"""
        try:
            resp = requests.get(f"{self.base_url.replace('/v1', '')}/health", timeout=5)
            return resp.status_code == 200
        except Exception:
            return False

    # ═══════════════════════════════════════════════════════════════
    # 量化专用方法
    # ═══════════════════════════════════════════════════════════════

    def analyze_technicals(
        self,
        symbol: str,
        bars_summary: str,
        temperature: float = 0.3,
    ) -> str:
        """技术面分析。"""
        system = "你是A股量化分析师。请基于提供的K线数据做技术面分析，简洁专业。"
        prompt = f"""分析 {symbol} 的当前走势：

{bars_summary}

请从以下角度分析（200字内）：
1. 趋势判断（多头/空头/震荡）
2. 关键技术位（支撑/压力）
3. 量价配合情况
4. 短期操作建议"""
        return self.ask(prompt, system=system, temperature=temperature, max_tokens=256)

    def extract_financials(
        self,
        text: str,
        temperature: float = 0.1,
    ) -> Optional[Dict]:
        """从公告/研报文本中提取结构化财务数据。"""
        system = "你是财务数据提取专家。请以 JSON 格式输出提取结果。只输出 JSON，不要其他文字。"
        prompt = f"""从以下公告中提取关键财务数据：

{text[:3000]}

输出 JSON 格式：
{{
  "company": "公司简称",
  "report_period": "2026Q1",
  "revenue_yoy": "营收同比%",
  "profit_yoy": "净利润同比%",
  "eps": "每股收益",
  "dividend": "分红方案",
  "highlights": ["重要事项1", "重要事项2"],
  "sentiment": "positive/neutral/negative",
  "key_risks": ["风险1", "风险2"]
}}"""
        return self.ask_json(prompt, system=system, temperature=temperature, max_tokens=1024)

    def score_sentiment(
        self,
        text: str,
        temperature: float = 0.1,
    ) -> Dict[str, Any]:
        """新闻/研报情绪打分。"""
        result = self.ask_json(
            f"给以下财经新闻做情绪分析：\n\n{text[:2000]}\n\n"
            '输出 JSON: {{"score": <float -1到1>, "category": "<利好/利空/中性>", "reason": "<一句话理由>"}}',
            temperature=temperature,
        )
        return result or {"score": 0, "category": "中性", "reason": "解析失败"}

    def generate_code(
        self,
        task: str,
        temperature: float = 0.2,
    ) -> str:
        """生成 Polars 量化代码。"""
        system = "你是量化Python专家，用polars写代码。只输出代码，不解释。"
        return self.ask(
            f"用polars编写以下代码：\n{task}",
            system=system,
            temperature=temperature,
            max_tokens=1024,
        )

    def risk_assessment(
        self,
        portfolio_summary: str,
        market_context: str = "",
        temperature: float = 0.3,
    ) -> str:
        """风控建议。"""
        system = "你是量化风控专家。基于持仓和市场情况给出风控建议。"
        prompt = f"""当前持仓：{portfolio_summary}
市场环境：{market_context or '未提供'}

请给出风控建议（200字内）：
1. 仓位建议
2. 风险敞口
3. 止损/止盈调整建议"""
        return self.ask(prompt, system=system, temperature=temperature, max_tokens=256)


# ── 模块级单例 ──

_client: Optional[AIClient] = None


def get_client() -> AIClient:
    """获取全局 AIClient 实例。"""
    global _client
    if _client is None:
        _client = AIClient()
        if _client.check_health():
            logger.info("AI 推理服务已连接")
        else:
            logger.warning("AI 推理服务不可达")
    return _client
