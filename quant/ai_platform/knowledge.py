"""M9 大模型中台 — 股票知识库。

M9 原始设计定位为纯 AI 处理引擎，不拥有自己的数据库。
观察池管理通过 M1 配置文件，分析结果通过 DataClient 写入 ClickHouse / Iceberg。

这里的 StockKB 是轻量工具类：
- 从 DataClient 构建公司档案
- 向 PG ai_watchlist / ai_analysis_history 做可选持久化（兼容已有表）
- 文档索引使用纯 SQL 关键词搜索，无需 pgvector

用法:
    from quant.ai_platform.knowledge import StockKB
    kb = StockKB()
    profile = kb.build_company_profile("688981.SH")
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

import polars as pl

logger = logging.getLogger(__name__)


@dataclass
class CompanyProfile:
    """公司档案。"""
    symbol: str
    name_cn: str = ""
    industry: str = ""
    list_date: str = ""
    market_cap: Optional[float] = None
    pe_ttm: Optional[float] = None
    pb: Optional[float] = None
    roe: Optional[float] = None
    revenue_yoy: Optional[float] = None
    business_scope: str = ""
    updated_at: str = ""


@dataclass
class KnowledgeDoc:
    """知识文档。"""
    symbol: str
    doc_type: str
    title: str
    content: str
    doc_date: str
    score: float = 0.0


class StockKB:
    """股票知识库 — 轻量工具类，数据进出均通过 M1 DataClient。"""

    def __init__(self, env: str = "dev", config_dir: str = "/opt/quant-platform/config"):
        from quant.shared.config import get_config
        self.config = get_config(env, config_dir)
        self.pg = self.config.postgres
        self._init_tables()

    def _pg_execute(self, sql: str, *params) -> int:
        """同步执行 PG 写操作。"""
        import asyncio, asyncpg

        async def _exec():
            conn = await asyncpg.connect(
                host=self.pg.host, port=self.pg.port,
                user=self.pg.user, password=self.pg.password,
                database=self.pg.database,
            )
            try:
                return await conn.execute(sql, *params)
            finally:
                await conn.close()
        result = asyncio.run(_exec())
        # asyncpg 返回命令标签如 "CREATE TABLE" / "INSERT 0 1"
        try:
            return int(result.split()[-1])
        except (ValueError, IndexError):
            return 0

    def _pg_query(self, sql: str, *params) -> List[Dict]:
        """同步执行 PG 查询。"""
        import asyncio, asyncpg

        async def _query():
            conn = await asyncpg.connect(
                host=self.pg.host, port=self.pg.port,
                user=self.pg.user, password=self.pg.password,
                database=self.pg.database,
            )
            try:
                rows = await conn.fetch(sql, *params)
                return [dict(r) for r in rows]
            finally:
                await conn.close()
        return asyncio.run(_query())

    def _init_tables(self):
        """初始化知识库表（纯 PG 原生类型，无 pgvector 依赖）。"""
        self._pg_execute("""
            CREATE TABLE IF NOT EXISTS ai_watchlist (
                id SERIAL PRIMARY KEY,
                symbol VARCHAR(16) NOT NULL UNIQUE,
                added_at TIMESTAMP DEFAULT NOW(),
                notes TEXT,
                priority INT DEFAULT 0,
                active BOOLEAN DEFAULT true
            )
        """)
        self._pg_execute("""
            CREATE TABLE IF NOT EXISTS ai_analysis_history (
                id SERIAL PRIMARY KEY,
                symbol VARCHAR(16) NOT NULL,
                analysis_date DATE NOT NULL,
                trend VARCHAR(16),
                confidence FLOAT,
                key_factors JSONB,
                full_report TEXT,
                created_at TIMESTAMP DEFAULT NOW(),
                UNIQUE(symbol, analysis_date)
            )
        """)
        self._pg_execute("""
            CREATE TABLE IF NOT EXISTS ai_doc_embeddings (
                id SERIAL PRIMARY KEY,
                symbol VARCHAR(16),
                doc_type VARCHAR(32),
                title TEXT,
                content TEXT,
                doc_date DATE,
                created_at TIMESTAMP DEFAULT NOW()
            )
        """)

    # ═══════════════════════════════════════════════════════════════
    # 公司档案
    # ═══════════════════════════════════════════════════════════════

    def build_company_profile(self, symbol: str) -> CompanyProfile:
        """从 PG 直查公司档案 + ClickHouse 查基本面（避免嵌套事件循环）。"""
        from quant.data_platform.client import DataClient

        profile = CompanyProfile(symbol=symbol)

        # 1. 公司名称、上市日期 —— 直连 PG（避免通过 DataClient 嵌套事件循环）
        try:
            rows = self._pg_query(
                "SELECT sec_short_name_cn, listed_date, listed_board_name "
                "FROM ls_sec_basic_info WHERE thscode = $1",
                symbol,
            )
            if rows:
                r = rows[0]
                profile.name_cn = r.get("sec_short_name_cn", "") or ""
                profile.list_date = str(r.get("listed_date", "")) if r.get("listed_date") else ""
                profile.business_scope = r.get("listed_board_name", "") or ""
        except Exception as e:
            logger.debug("公司档案 PG 查询失败: %s", e)

        # 2. 基本面数据 —— 走 DataClient ClickHouse（HTTP 连接，无事件循环冲突）
        try:
            client = DataClient(self.config)
            try:
                fund = client.get_fundamentals([symbol])
                if not fund.is_empty():
                    f = fund.to_dicts()[0]
                    profile.pe_ttm = float(f.get("pe_ttm", 0) or 0)
                    profile.pb = float(f.get("pb", 0) or 0)
                    profile.roe = float(f.get("roe", 0) or 0)
                    profile.revenue_yoy = float(f.get("revenue_yoy", 0) or 0)
                    mkt_cap = f.get("market_cap", 0) or 0
                    try:
                        profile.market_cap = float(mkt_cap)
                    except (ValueError, TypeError):
                        pass
            finally:
                client.close()
        except Exception as e:
            logger.debug("基本面 CH 查询失败: %s", e)

        profile.updated_at = datetime.now().isoformat()
        return profile

    # ═══════════════════════════════════════════════════════════════
    # 观察池管理（可选持久化到 PG，主数据源为 M1 配置文件）
    # ═══════════════════════════════════════════════════════════════

    def add_to_watchlist(self, symbol: str, notes: str = "", priority: int = 0) -> bool:
        """加入观察池（PG 备份）。"""
        try:
            self._pg_execute(
                "INSERT INTO ai_watchlist (symbol, notes, priority) VALUES ($1,$2,$3) "
                "ON CONFLICT(symbol) DO UPDATE SET notes=$2, priority=$3, active=true",
                symbol, notes, priority,
            )
            return True
        except Exception as e:
            logger.warning("加入观察池失败: %s", e)
            return False

    def remove_from_watchlist(self, symbol: str) -> bool:
        try:
            self._pg_execute("UPDATE ai_watchlist SET active=false WHERE symbol=$1", symbol)
            return True
        except Exception:
            return False

    def get_watchlist(self) -> List[Dict]:
        """获取活跃观察池列表。"""
        return self._pg_query(
            "SELECT symbol, notes, priority, added_at FROM ai_watchlist WHERE active=true ORDER BY priority DESC"
        )

    # ═══════════════════════════════════════════════════════════════
    # 文档索引（纯 SQL 关键词搜索，无向量/无 pgvector）
    # ═══════════════════════════════════════════════════════════════

    def index_document(
        self, symbol: str, doc_type: str, title: str, content: str, doc_date: str = ""
    ):
        """索引一份文档（公告/研报/AI 分析结果）。"""
        # 字符串日期 → Python date（asyncpg DATE 列需要 date 对象）
        pg_date = None
        if doc_date:
            try:
                pg_date = date.fromisoformat(doc_date)
            except ValueError:
                pass

        self._pg_execute(
            "INSERT INTO ai_doc_embeddings (symbol, doc_type, title, content, doc_date) "
            "VALUES ($1,$2,$3,$4,$5)",
            symbol, doc_type, title, content[:10000], pg_date,
        )

    def search_documents(
        self, query: str, symbol: str = "", doc_type: str = "", top_k: int = 5
    ) -> List[KnowledgeDoc]:
        """关键词搜索文档（ILIKE 全文匹配）。"""
        conditions = []
        params: List[Any] = []
        idx = 1

        if symbol:
            conditions.append(f"symbol = ${idx}")
            params.append(symbol)
            idx += 1

        if doc_type:
            conditions.append(f"doc_type = ${idx}")
            params.append(doc_type)
            idx += 1

        if query:
            conditions.append(f"(title ILIKE ${idx} OR content ILIKE ${idx})")
            params.append(f"%{query}%")
            idx += 1

        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        sql = (
            f"SELECT symbol, doc_type, title, content, doc_date "
            f"FROM ai_doc_embeddings {where} "
            f"ORDER BY doc_date DESC LIMIT {top_k}"
        )
        rows = self._pg_query(sql, *params)

        return [
            KnowledgeDoc(
                symbol=r["symbol"], doc_type=r["doc_type"],
                title=r["title"], content=r["content"][:500],
                doc_date=str(r.get("doc_date", "")),
            )
            for r in rows
        ]

    # ═══════════════════════════════════════════════════════════════
    # 分析历史
    # ═══════════════════════════════════════════════════════════════

    def save_analysis(self, symbol: str, analysis: Dict, report: str) -> bool:
        """保存分析结果到 PG。"""
        try:
            # 解析日期：字符串 → date 对象（asyncpg DATE 列需要）
            raw_date = analysis.get("analysis_date", str(date.today()))
            if isinstance(raw_date, str):
                try:
                    analysis_date = date.fromisoformat(raw_date)
                except ValueError:
                    analysis_date = date.today()
            else:
                analysis_date = raw_date

            # 确保 confidence 是 float
            confidence = float(analysis.get("confidence", 0.5))

            self._pg_execute(
                "INSERT INTO ai_analysis_history (symbol, analysis_date, trend, confidence, key_factors, full_report) "
                "VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(symbol, analysis_date) DO UPDATE SET "
                "trend=$3, confidence=$4, key_factors=$5, full_report=$6",
                symbol, analysis_date,
                analysis.get("trend", ""), confidence,
                json.dumps(analysis.get("key_factors", [])),
                report,
            )
            return True
        except Exception as e:
            logger.warning("保存分析失败: %s", e)
            return False

    def get_analysis_history(self, symbol: str, days: int = 30) -> List[Dict]:
        """获取股票近 N 日分析历史。"""
        since = date.today() - timedelta(days=days)
        return self._pg_query(
            "SELECT * FROM ai_analysis_history WHERE symbol=$1 AND analysis_date >= $2 ORDER BY analysis_date DESC",
            symbol, since,
        )
