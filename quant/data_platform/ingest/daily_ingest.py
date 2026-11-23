"""每日增量数据接入脚本。

基于 backfill.py 改造，每日定时增量拉取当日数据 → ClickHouse。
支持幂等写入、断点续传、错误重试。

用法:
    python -m quant.data_platform.ingest.daily_ingest --env dev
    python -m quant.data_platform.ingest.daily_ingest --env dev --date 2026-06-10 --verify

Airflow 集成:
    BashOperator(
        task_id="ingest_daily_bars",
        bash_command="cd /opt/projects/quant/dev && source .venv/bin/activate && "
                     "python -m quant.data_platform.ingest.daily_ingest --env dev"
    )
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from datetime import date, datetime, timedelta
from typing import List, Optional

import polars as pl

from quant.data_platform.client import DataClient
from quant.data_platform.sources.factory import DataSourceFactory
from quant.shared.alerting.redaction import safe_exception
from quant.shared.config import get_config
from quant.shared.watchdog import ManagedJobGuard, WatchdogReporter

logger = logging.getLogger(__name__)

_BATCH_SIZE = 50       # 每批拉取的股票数
_RETRY_MAX = 3         # 单批次最多重试次数
_RETRY_DELAY = 5       # 重试间隔秒


def _run_daily_ingest_impl(
    env: str = "dev",
    target_date: Optional[date] = None,
    symbols: Optional[List[str]] = None,
    interval: str = "1d",
    verify: bool = False,
    config_dir: Optional[str] = None,
    watchdog_job: ManagedJobGuard | None = None,
) -> dict:
    """执行每日增量接入。

    流程:
        1. 获取股票列表（如未指定）
        2. 分批从 iFinD 拉取日K/分钟K
        3. 幂等写入 ClickHouse
        4. 可选: 数据质量校验

    Returns:
        {"date": str, "symbols_total": int, "bars_written": int, "errors": int, "verify_passed": bool}
    """
    target = target_date or date.today()
    config = get_config(env, config_dir)
    source = DataSourceFactory.create(config.data_source)
    client = DataClient(config)

    # 1. 获取股票列表
    if symbols is None:
        logger.info("正在获取全市场股票列表...")
        instruments = client.get_instrument_list()
        if instruments.is_empty():
            logger.error("无法获取股票列表")
            client.close()
            return {"date": str(target), "symbols_total": 0, "bars_written": 0, "errors": 1, "verify_passed": False}
        symbols = instruments["symbol"].to_list()
        logger.info("获取到 %d 只股票", len(symbols))

    total = len(symbols)
    total_written = 0
    total_errors = 0
    t0 = time.monotonic()

    # 2. 分批拉取 + 写入
    for batch_idx in range(0, total, _BATCH_SIZE):
        batch = symbols[batch_idx:batch_idx + _BATCH_SIZE]
        batch_num = batch_idx // _BATCH_SIZE + 1
        total_batches = (total + _BATCH_SIZE - 1) // _BATCH_SIZE

        for attempt in range(1, _RETRY_MAX + 1):
            try:
                if interval == "1d":
                    df = source.get_daily_bars(batch, target, target)
                else:
                    df = source.get_minute_bars(batch, target, target, interval)

                if df.is_empty():
                    logger.warning("[%d/%d] 批次空数据: %s...", batch_num, total_batches, ",".join(batch[:3]))
                    break

                written = client.write_bars(df)
                total_written += written
                logger.info(
                    "[%d/%d] %s...%s → %d 条 (累计 %d, 错误 %d)",
                    batch_num, total_batches, batch[0], batch[-1],
                    written, total_written, total_errors,
                )
                break

            except Exception as e:
                if attempt < _RETRY_MAX:
                    logger.warning("[%d/%d] 第 %d 次失败: %s，%ds 后重试",
                                   batch_num, total_batches, attempt, e, _RETRY_DELAY)
                    time.sleep(_RETRY_DELAY)
                else:
                    logger.error("[%d/%d] 最终失败: %s", batch_num, total_batches, e)
                    total_errors += 1

        if watchdog_job is not None:
            watchdog_job.progress(
                batch=batch_num,
                total_batches=total_batches,
                bars_written=total_written,
                errors=total_errors,
            )

    elapsed = time.monotonic() - t0
    logger.info("增量接入完成: %d 条, %d 错误, 耗时 %.1fs", total_written, total_errors, elapsed)

    # 3. 可选校验
    verify_passed = False
    if verify:
        try:
            from quant.data_platform.validate.quality_checks import QualityChecker
            checker = QualityChecker(client)
            report = checker.check_all(target, expected_symbols=total)
            verify_passed = report.failed == 0
            logger.info("质量校验: %s", "通过" if verify_passed else "未通过")
        except Exception as e:
            logger.warning("质量校验失败: %s", e)

    client.close()
    return {
        "date": str(target),
        "symbols_total": total,
        "interval": interval,
        "bars_written": total_written,
        "errors": total_errors,
        "verify_passed": verify_passed,
        "elapsed_seconds": round(elapsed, 1),
    }


def _watchdog_transition(reporter: WatchdogReporter, **kwargs) -> bool:
    try:
        return reporter.transition(wecom_route="data", **kwargs) is not None
    except Exception:
        logger.warning("Daily ingest watchdog transition failed", exc_info=True)
        return False


def _daily_ingest_deadline() -> datetime:
    """Return today's configured completion deadline in local server time."""

    try:
        hour = min(23, max(0, int(os.getenv("DAILY_INGEST_DEADLINE_HOUR", "18"))))
        minute = min(59, max(0, int(os.getenv("DAILY_INGEST_DEADLINE_MINUTE", "0"))))
    except ValueError:
        hour, minute = 18, 0
    return datetime.now().replace(hour=hour, minute=minute, second=0, microsecond=0)


def run_daily_ingest(
    env: str = "dev",
    target_date: Optional[date] = None,
    symbols: Optional[List[str]] = None,
    interval: str = "1d",
    verify: bool = False,
    config_dir: Optional[str] = None,
    *,
    watchdog_reporter: WatchdogReporter | None = None,
) -> dict:
    """Execute the finite ingest job under a deadline-aware watchdog guard."""

    target = target_date or date.today()
    reporter = watchdog_reporter or WatchdogReporter(
        component_id="m1.daily_ingest",
        environment=env,
        owner="M1 Data Platform",
        runbook_url=os.getenv("DAILY_INGEST_WATCHDOG_RUNBOOK_URL", ""),
    )
    owns_reporter = watchdog_reporter is None
    deadline = _daily_ingest_deadline()
    try:
        timeout_seconds = max(
            1.0, float(os.getenv("DAILY_INGEST_WATCHDOG_TIMEOUT_SECONDS", "7200"))
        )
    except ValueError:
        timeout_seconds = 7200.0
    scope = {"dataset": "market_bars", "date": str(target), "interval": interval}

    try:
        with reporter.managed_job(
            "m1.daily_ingest.failed",
            deadline=deadline,
            timeout_seconds=timeout_seconds,
            severity="error",
            summary="Daily market-bar ingest failed after retries",
            scope=scope,
            impact="The target date's market bars may be incomplete",
            wecom_route="data",
        ) as job:
            result = _run_daily_ingest_impl(
                env=env,
                target_date=target,
                symbols=symbols,
                interval=interval,
                verify=verify,
                config_dir=config_dir,
                watchdog_job=job,
            )
            evidence = {
                "symbols_total": result["symbols_total"],
                "bars_written": result["bars_written"],
                "failed_batches": result["errors"],
                "verify_requested": verify,
                "verify_passed": result["verify_passed"],
            }
            timed_out = time.time() - job.started_at > timeout_seconds
            evidence["timed_out"] = timed_out
            if result["errors"] or timed_out:
                job.fail(evidence)
            else:
                job.complete(evidence)

            if verify:
                _watchdog_transition(
                    reporter,
                    event_code="m1.daily_ingest.quality_failed",
                    firing=not result["verify_passed"],
                    severity="error",
                    summary=(
                        "Daily ingest quality verification failed"
                        if not result["verify_passed"]
                        else "Daily ingest quality verification recovered"
                    ),
                    scope=scope,
                    evidence=evidence,
                    impact="Downstream consumers may observe incomplete or invalid bars",
                )

            missed_deadline = time.time() > deadline.timestamp()
            job_succeeded = not result["errors"] and not timed_out and (
                not verify or result["verify_passed"]
            )
            if missed_deadline:
                _watchdog_transition(
                    reporter,
                    event_code="m1.daily_ingest.sla_missed",
                    firing=True,
                    severity="error",
                    summary="Daily ingest completed after its SLA deadline",
                    scope=scope,
                    evidence={
                        **evidence,
                        "deadline": deadline.isoformat(),
                        "completed_at": datetime.now().isoformat(),
                    },
                    impact="Downstream daily jobs may start with stale data",
                )
            if job_succeeded:
                _watchdog_transition(
                    reporter,
                    event_code="m1.daily_ingest.sla_missed",
                    firing=False,
                    severity="error",
                    summary=(
                        "Daily ingest completed after a missed SLA"
                        if missed_deadline
                        else "Daily ingest completed successfully within its SLA deadline"
                    ),
                    scope=scope,
                    evidence={
                        **evidence,
                        "deadline": deadline.isoformat(),
                        "completed_at": datetime.now().isoformat(),
                        "late_completion": missed_deadline,
                    },
                )
            return result
    except Exception as exc:
        logger.error("Daily ingest aborted: %s", safe_exception(exc))
        raise
    finally:
        if owns_reporter:
            try:
                reporter.close()
            except Exception:
                logger.warning("Daily ingest watchdog shutdown failed", exc_info=True)


def _run_fundamentals_ingest_impl(
    env: str = "dev",
    report_date: Optional[date] = None,
    symbols: Optional[List[str]] = None,
    config_dir: Optional[str] = None,
    watchdog_job: ManagedJobGuard | None = None,
) -> dict:
    """每日基本面数据增量接入。

    从 iFinD EDB 拉取最新报告期基本面指标 → ClickHouse fundamental_daily。
    """
    target = report_date or date.today()
    config = get_config(env, config_dir)
    source = DataSourceFactory.create(config.data_source)
    client = DataClient(config)

    if symbols is None:
        instruments = client.get_instrument_list()
        if instruments.is_empty():
            client.close()
            return {"written": 0, "errors": 1, "symbols_total": 0}
        symbols = instruments["symbol"].to_list()

    total_written = 0
    total_errors = 0
    total_batches = (len(symbols) + _BATCH_SIZE - 1) // _BATCH_SIZE
    for batch_idx in range(0, len(symbols), _BATCH_SIZE):
        batch = symbols[batch_idx:batch_idx + _BATCH_SIZE]
        for attempt in range(1, _RETRY_MAX + 1):
            try:
                df = source.get_fundamentals(batch, target)
                if df.is_empty():
                    break
                ch_db = config.clickhouse.database
                client.ch.insert_arrow(
                    table="fundamental_daily",
                    arrow_table=df.to_arrow(),
                    database=ch_db,
                )
                total_written += len(df)
                break
            except Exception as e:
                if attempt >= _RETRY_MAX:
                    logger.error("基本面批次失败: %s", e)
                    total_errors += 1
        if watchdog_job is not None:
            watchdog_job.progress(
                batch=batch_idx // _BATCH_SIZE + 1,
                total_batches=total_batches,
                rows_written=total_written,
                errors=total_errors,
            )

    client.close()
    logger.info("基本面接入完成: %d 条", total_written)
    return {
        "written": total_written,
        "errors": total_errors,
        "symbols_total": len(symbols),
    }


def run_fundamentals_ingest(
    env: str = "dev",
    report_date: Optional[date] = None,
    symbols: Optional[List[str]] = None,
    config_dir: Optional[str] = None,
    *,
    watchdog_reporter: WatchdogReporter | None = None,
) -> int:
    """Execute the finite fundamentals ingest with retries and job evidence."""

    target = report_date or date.today()
    reporter = watchdog_reporter or WatchdogReporter(
        component_id="m1.fundamentals_ingest",
        environment=env,
        owner="M1 Data Platform",
        runbook_url=os.getenv("DAILY_INGEST_WATCHDOG_RUNBOOK_URL", ""),
    )
    owns_reporter = watchdog_reporter is None
    scope = {"dataset": "fundamental_daily", "date": str(target)}
    deadline = _daily_ingest_deadline()
    try:
        timeout_seconds = max(
            1.0, float(os.getenv("DAILY_INGEST_WATCHDOG_TIMEOUT_SECONDS", "7200"))
        )
    except ValueError:
        timeout_seconds = 7200.0
    try:
        with reporter.managed_job(
            "m1.daily_ingest.failed",
            deadline=deadline,
            timeout_seconds=timeout_seconds,
            severity="error",
            summary="Daily fundamentals ingest failed after retries",
            scope=scope,
            impact="The target report-date fundamentals may be incomplete",
            wecom_route="data",
        ) as job:
            result = _run_fundamentals_ingest_impl(
                env=env,
                report_date=target,
                symbols=symbols,
                config_dir=config_dir,
                watchdog_job=job,
            )
            evidence = {
                "symbols_total": result["symbols_total"],
                "rows_written": result["written"],
                "failed_batches": result["errors"],
            }
            timed_out = time.time() - job.started_at > timeout_seconds
            evidence["timed_out"] = timed_out
            if result["errors"] or timed_out:
                job.fail(evidence)
            else:
                job.complete(evidence)
            missed_deadline = time.time() > deadline.timestamp()
            job_succeeded = not result["errors"] and not timed_out
            if missed_deadline:
                _watchdog_transition(
                    reporter,
                    event_code="m1.daily_ingest.sla_missed",
                    firing=True,
                    severity="error",
                    summary="Daily fundamentals ingest completed after its SLA deadline",
                    scope=scope,
                    evidence={
                        **evidence,
                        "deadline": deadline.isoformat(),
                        "completed_at": datetime.now().isoformat(),
                    },
                    impact="Downstream daily jobs may start with stale fundamentals",
                )
            if job_succeeded:
                _watchdog_transition(
                    reporter,
                    event_code="m1.daily_ingest.sla_missed",
                    firing=False,
                    severity="error",
                    summary=(
                        "Daily fundamentals ingest completed after a missed SLA"
                        if missed_deadline
                        else "Daily fundamentals ingest completed successfully within its SLA deadline"
                    ),
                    scope=scope,
                    evidence={
                        **evidence,
                        "deadline": deadline.isoformat(),
                        "completed_at": datetime.now().isoformat(),
                        "late_completion": missed_deadline,
                    },
                )
            return int(result["written"])
    finally:
        if owns_reporter:
            try:
                reporter.close()
            except Exception:
                logger.warning("Fundamentals ingest watchdog shutdown failed", exc_info=True)


def main():
    parser = argparse.ArgumentParser(description="每日增量数据接入")
    parser.add_argument("--env", default="dev", choices=["dev", "prod"])
    parser.add_argument("--date", default=None, help="目标日期 YYYY-MM-DD (默认今天)")
    parser.add_argument("--symbols", default=None, help="股票列表, 逗号分隔 (默认全市场)")
    parser.add_argument("--interval", default="1d", help="K线周期 (1d/5m/1m)")
    parser.add_argument("--verify", action="store_true", help="写入后执行质量校验")
    parser.add_argument("--fundamentals", action="store_true", help="同时接入基本面数据")
    parser.add_argument("--config-dir", default=None, help="配置文件目录")

    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    target = date.fromisoformat(args.date) if args.date else date.today()
    symbols = args.symbols.split(",") if args.symbols else None

    result = run_daily_ingest(
        env=args.env,
        target_date=target,
        symbols=symbols,
        interval=args.interval,
        verify=args.verify,
        config_dir=args.config_dir,
    )

    if args.fundamentals:
        run_fundamentals_ingest(
            env=args.env,
            report_date=target,
            symbols=symbols,
            config_dir=args.config_dir,
        )

    print(f"\n{'='*50}")
    print(f"  每日增量接入 — {result['date']}")
    print(f"  股票总数: {result['symbols_total']}")
    print(f"  写入条数: {result['bars_written']}")
    print(f"  错误批次: {result['errors']}")
    print(f"  质量校验: {'✓ 通过' if result['verify_passed'] else '✗ 未通过' if args.verify else '跳过'}")
    print(f"  耗时:     {result['elapsed_seconds']}s")
    print(f"{'='*50}")

    return 1 if result["errors"] > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
