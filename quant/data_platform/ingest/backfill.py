"""全量历史数据回填脚本。

从 iFinD 拉取历史日K线 → 分批写入 ClickHouse。

用法:
    python -m quant.data_platform.ingest.backfill --env dev --start 2021-01-01
    python -m quant.data_platform.ingest.backfill --env dev --symbols 000001.SZ,000002.SZ
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime

import polars as pl
from pathlib import Path

from quant.data_platform.client import DataClient
from quant.data_platform.sources.factory import DataSourceFactory
from quant.shared.config import get_config

logger = logging.getLogger(__name__)


def run_backfill(
    env: str,
    start_date: date,
    end_date: date,
    symbols: list[str] | None = None,
    config_dir: str | None = None,
) -> int:
    """执行全量历史数据回填。

    Returns:
        写入的总记录数
    """
    # 1. 加载配置
    config = get_config(env, config_dir)
    logger.info("环境: %s | 目标库: %s", config.environment, config.clickhouse.database)

    # 2. 创建数据源 + 客户端
    source = DataSourceFactory.create(config.data_source)
    client = DataClient(config)

    # 3. 获取股票列表
    if symbols is None:
        logger.info("正在获取全市场股票列表...")
        instruments = source.get_instrument_list()
        if instruments.is_empty():
            logger.error("无法获取股票列表，请检查数据源连通性")
            return 0
        symbols = instruments["symbol"].to_list()
        logger.info("获取到 %d 只股票", len(symbols))

    # 4. 分批拉取 + 写入
    batch_size = 50
    total_written = 0
    total_batches = (len(symbols) + batch_size - 1) // batch_size

    for batch_idx in range(0, len(symbols), batch_size):
        batch_num = batch_idx // batch_size + 1
        batch = symbols[batch_idx : batch_idx + batch_size]

        for attempt in range(1, 4):
            try:
                df = source.get_daily_bars(
                    symbols=batch,
                    start_date=start_date,
                    end_date=end_date,
                )
                if df.is_empty():
                    logger.warning("[%d/%d] %s... 返回空数据",
                                 batch_num, total_batches, ",".join(batch[:3]))
                    break  # 空数据不是错误，跳过该批次

                # 只保留 market_bars 表中存在的列
                keep_cols = ["symbol", "date", "open", "high", "low", "close",
                             "volume", "amount", "turnover", "interval"]
                drop_cols = [c for c in keep_cols if c not in df.columns]
                avail_cols = [c for c in df.columns if c in keep_cols]
                df = df.select(avail_cols)
                for c in drop_cols:
                    if c == "interval":
                        df = df.with_columns(pl.lit("1d").alias("interval"))

                written = client.write_bars(df)
                total_written += written
                logger.info("[%d/%d] %s...%s → 写入 %d 条 (累计 %d)",
                           batch_num, total_batches, batch[0], batch[-1],
                           written, total_written)
                break  # 成功

            except Exception:
                if attempt < 3:
                    logger.warning("[%d/%d] 第 %d 次失败，重试中...",
                                   batch_num, total_batches, attempt, exc_info=True)
                    import time
                    time.sleep(5 * attempt)
                else:
                    logger.exception("[%d/%d] 批次最终失败: %s...",
                                   batch_num, total_batches, ",".join(batch[:3]))

    # 5. 验证
    try:
        result = client.ch.query(
            f"SELECT COUNT(*) AS cnt FROM {config.clickhouse.database}.market_bars"
        )
        db_count = result.first_row[0] if result.first_row else 0
        logger.info("回填完成。ClickHouse 中 market_bars 总记录数: %d", db_count)
    except Exception:
        logger.warning("无法验证 ClickHouse 记录数", exc_info=True)

    client.close()
    return total_written


def main():
    parser = argparse.ArgumentParser(
        description="全量历史数据回填 — 从 iFinD 拉取日K线写入 ClickHouse"
    )
    parser.add_argument("--env", default="dev", choices=["dev", "prod"],
                       help="目标环境 (默认: dev)")
    parser.add_argument("--start", required=True,
                       help="起始日期 YYYY-MM-DD")
    parser.add_argument("--end", default=None,
                       help="结束日期 YYYY-MM-DD (默认: 今天)")
    parser.add_argument("--symbols", default=None,
                       help="股票代码列表，逗号分隔 (默认: 全市场)")
    parser.add_argument("--config-dir", default=None,
                       help="配置文件目录 (默认: 自动查找)")

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    start_date = datetime.strptime(args.start, "%Y-%m-%d").date()
    end_date = (
        datetime.strptime(args.end, "%Y-%m-%d").date()
        if args.end
        else date.today()
    )
    symbols = args.symbols.split(",") if args.symbols else None

    if end_date < start_date:
        logger.error("结束日期不能早于起始日期")
        sys.exit(1)

    try:
        total = run_backfill(args.env, start_date, end_date, symbols, args.config_dir)
        logger.info("回填成功，共写入 %d 条记录", total)
    except FileNotFoundError as e:
        logger.error(str(e))
        sys.exit(1)
    except Exception:
        logger.exception("回填过程中出现未预期错误")
        sys.exit(1)


if __name__ == "__main__":
    main()
