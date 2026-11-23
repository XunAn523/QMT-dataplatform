"""因子 API 路由 — M2 因子实验室 REST 端点。

read-only endpoints（从数据中台获取因子）:
  GET /api/v1/factors           — 因子列表（分页/搜索/分类筛选）
  GET /api/v1/factors/{name}    — 因子详情（元信息 + 评估摘要）
  GET /api/v1/factors/{name}/ic — IC 时序数据
  GET /api/v1/factor/values     — 因子值查询（透传 ClickHouse）

write endpoints（延后）:
  POST /api/v1/factors           — 创建因子
  POST /api/v1/factors/{name}/compute — 触发计算
  PUT  /api/v1/factors/{name}    — 更新状态
  DELETE /api/v1/factors/{name}  — 删除因子
"""

import logging
from datetime import date, datetime

import polars as pl
from fastapi import APIRouter, HTTPException, Query

from quant.api.deps import get_client
from quant.factor_platform.catalog import FactorCatalog

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1", tags=["factors"])


# ═══════════════════════════════════════════════════════════════
# M1 统一因子端点（对齐《数据中台接口使用手册 v3.0》）
# ═══════════════════════════════════════════════════════════════

# ── /factor/list — 因子列表（M1 标准端点） ──

@router.get("/factor/list")
def factor_list(
    category: str | None = Query(None, description="按分类筛选"),
    status: str = Query("active", description="状态过滤，默认 active"),
    search: str | None = Query(None, description="按名称/中文名/描述模糊搜索"),
    page: int = Query(1, ge=1, description="页码"),
    size: int = Query(20, ge=1, le=100, description="每页条数"),
):
    """因子列表（M1 标准端点，对齐接口手册 v3.0）。

    纯内存操作 — 从 FactorCatalog 读取，无 ClickHouse 依赖。
    """
    try:
        metas = FactorCatalog.list_all()

        if category:
            metas = [m for m in metas if m.category == category]
        metas = [m for m in metas if m.status == status]

        if search:
            q = search.lower()
            metas = [
                m for m in metas
                if q in m.name.lower() or q in m.display_name.lower() or q in m.description.lower()
            ]

        total = len(metas)
        start = (page - 1) * size
        paged = metas[start : start + size]

        return {
            "total": total,
            "page": page,
            "size": size,
            "categories": FactorCatalog.categories(),
            "factors": [
                {
                    "name": m.name,
                    "category": m.category,
                    "display_name": m.display_name,
                    "description": m.description,
                    "academic_ref": m.academic_ref,
                    "version": m.version,
                    "status": m.status,
                    "min_periods": m.min_periods,
                }
                for m in paged
            ],
        }
    except Exception as e:
        logger.warning("factor_list 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── /factor/categories — 因子分类列表（M1 标准端点） ──

@router.get("/factor/categories")
def factor_categories():
    """因子分类列表（M1 标准端点）。"""
    try:
        cats = FactorCatalog.categories()
        counts = {c: len(FactorCatalog.list_by_category(c)) for c in cats}
        return {
            "categories": cats,
            "counts": counts,
        }
    except Exception as e:
        logger.warning("factor_categories 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── /factor/latest — 最新因子值（M1 标准端点） ──

@router.get("/factor/latest")
def factor_latest(
    factor_names: str = Query(..., description="因子名，逗号分隔"),
    symbols: str = Query(None, description="股票代码，逗号分隔"),
    source: str = Query("db", description="数据源: db / http / mock"),
):
    """最新因子值查询（M1 标准端点，对齐接口手册 v3.0）。

    返回每个 symbol 在每个 factor_name 上的最新值。
    """
    try:
        from datetime import date as _date
        today = _date.today()

        factor_list = [n.strip() for n in factor_names.split(",") if n.strip()]
        symbol_list = [s.strip() for s in symbols.split(",") if s.strip()] if symbols else None

        client = None
        try:
            if source == "mock":
                from quant.factor_platform.testing import MockDataClient
                client = MockDataClient(n_symbols=len(symbol_list) if symbol_list else 50)
            elif source == "http":
                from quant.factor_platform.m1_http import M1HttpClient
                client = M1HttpClient()
            else:
                client = get_client()

            # 查最近 10 天，取最新非空值
            from datetime import timedelta
            start = today - timedelta(days=30)
            df = client.get_factors(factor_names=factor_list, start_date=start, end_date=today)
            if df.is_empty():
                return {"factors": {}}

            if symbol_list and "symbol" in df.columns:
                df = df.filter(pl.col("symbol").cast(pl.Utf8).is_in(symbol_list))

            # 每个 (symbol, factor_name) 取最新 date
            latest = df.sort("date", descending=True).unique(
                subset=["symbol", "factor_name"], keep="first"
            )

            result: dict[str, dict[str, float]] = {}
            for row in latest.iter_rows(named=True):
                sym = row["symbol"]
                fn = row["factor_name"]
                fv = row["factor_value"]
                if sym not in result:
                    result[sym] = {}
                result[sym][fn] = fv

            return {"factors": result}
        finally:
            if client is not None:
                client.close()
    except Exception as e:
        logger.warning("factor_latest 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ═══════════════════════════════════════════════════════════════
# M2 增强端点（因子实验室专用，不与 M1 冲突）
# ═══════════════════════════════════════════════════════════════

# ── 端点 1：因子列表（M2 增强版，含分页/搜索，向后兼容旧路径 /factors） ──

@router.get("/factors")
def list_factors(
    category: str | None = Query(None, description="按分类筛选"),
    status: str = Query("active", description="状态过滤，默认 active"),
    search: str | None = Query(None, description="按名称/中文名/描述模糊搜索"),
    page: int = Query(1, ge=1, description="页码"),
    size: int = Query(20, ge=1, le=100, description="每页条数"),
):
    """因子列表（分页/搜索/分类筛选）。

    纯内存操作 — 从 FactorCatalog 读取，无 ClickHouse 依赖。
    评估字段（rank_ic/icir）返回 null — 实时 IC 数据请用 /factors/{name}/ic 端点。
    """
    try:
        metas = FactorCatalog.list_all()

        # 分类筛选
        if category:
            metas = [m for m in metas if m.category == category]

        # 状态筛选
        metas = [m for m in metas if m.status == status]

        # 模糊搜索
        if search:
            q = search.lower()
            metas = [
                m
                for m in metas
                if q in m.name.lower()
                or q in m.display_name.lower()
                or q in m.description.lower()
            ]

        total = len(metas)

        # 分页
        start = (page - 1) * size
        paged = metas[start : start + size]

        factors = [
            {
                "name": m.name,
                "category": m.category,
                "display_name": m.display_name,
                "description": m.description,
                "academic_ref": m.academic_ref,
                "version": m.version,
                "status": m.status,
                "rank_ic": None,
                "icir": None,
                "created_at": None,
                "updated_at": None,
            }
            for m in paged
        ]

        return {
            "total": total,
            "page": page,
            "size": size,
            "categories": FactorCatalog.categories(),
            "factors": factors,
        }
    except Exception as e:
        logger.warning("list_factors 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── 端点 3：因子详情 ──

@router.get("/factors/{name}")
def get_factor_detail(
    name: str,
    eval_start: str | None = Query(None, description="评估开始日期 YYYY-MM-DD，不传则评估字段为零值"),
    eval_end: str | None = Query(None, description="评估结束日期 YYYY-MM-DD"),
    source: str = Query("db", description="数据源: db / http / mock"),
):
    """因子详情（元信息 + 可选评估摘要）。

    传 eval_start + eval_end 时运行 FactorEvaluator 返回真实 IC 数据。
    不传则快速返回元信息（评估字段为零值占位）。
    source=mock 本地演示时用模拟数据。
    """
    try:
        meta = FactorCatalog.get(name)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail={"error": "NOT_FOUND", "message": f"因子 '{name}' 不存在"},
        )

    try:
        evaluation = {
            "ic_mean": 0.0, "ic_std": 0.0, "icir": 0.0,
            "rank_ic_mean": 0.0, "rank_icir": 0.0,
            "ic_positive_ratio": 0.0,
            "long_ann_return": 0.0, "short_ann_return": 0.0,
            "spread_ann_return": 0.0, "max_drawdown": 0.0,
            "coverage_mean": 0.0, "eval_period": None,
        }

        if eval_start and eval_end:
            try:
                start_date = date.fromisoformat(eval_start)
                end_date = date.fromisoformat(eval_end)
            except ValueError as e:
                raise HTTPException(
                    status_code=400,
                    detail={"error": "INVALID_DATE", "message": f"日期格式错误: {e}"},
                )

            client = None
            try:
                if source == "mock":
                    from quant.factor_platform.testing import MockDataClient
                    client = MockDataClient(n_symbols=50, n_days=252)
                elif source == "http":
                    from quant.factor_platform.m1_http import M1HttpClient
                    client = M1HttpClient()
                else:
                    client = get_client()

                from quant.factor_platform.evaluation.engine import FactorEvaluator
                evaluator = FactorEvaluator(client)
                result = evaluator.evaluate(
                    factor_name=name,
                    start_date=start_date,
                    end_date=end_date,
                )
                evaluation = {
                    "ic_mean": result.ic_mean,
                    "ic_std": result.ic_std,
                    "icir": result.icir,
                    "rank_ic_mean": result.rank_ic_mean,
                    "rank_icir": result.rank_icir,
                    "ic_positive_ratio": result.ic_positive_ratio,
                    "long_ann_return": result.long_ann_return,
                    "short_ann_return": result.short_ann_return,
                    "spread_ann_return": result.spread_ann_return,
                    "max_drawdown": result.max_drawdown,
                    "coverage_mean": result.coverage_mean,
                    "eval_period": f"{eval_start} ~ {eval_end}",
                }
            except ValueError:
                pass  # 无数据时保持零值
            finally:
                if client is not None:
                    client.close()

        return {
            "name": meta.name,
            "category": meta.category,
            "display_name": meta.display_name,
            "description": meta.description,
            "academic_ref": meta.academic_ref,
            "version": meta.version,
            "status": meta.status,
            "min_periods": meta.min_periods,
            "created_at": None,
            "updated_at": None,
            "evaluation": evaluation,
            "latest_ic": None,
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.warning("get_factor_detail 失败: %s", e)
        raise HTTPException(status_code=500, detail=str(e))


# ── 端点 4：更新因子状态 ──


@router.put("/factors/{name}")
def update_factor(
    name: str,
    status: str = Query(..., description="新状态: active / deprecated / retired"),
):
    """更新因子状态（内存 + PostgreSQL 双写）。

    status 合法值: active, deprecated, retired
    """
    valid_statuses = {"active", "deprecated", "retired"}
    if status not in valid_statuses:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_STATUS",
                    "message": f"状态必须为: {', '.join(sorted(valid_statuses))}"},
        )

    try:
        meta = FactorCatalog.get(name)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail={"error": "NOT_FOUND", "message": f"因子 '{name}' 不存在"},
        )

    # 更新内存目录
    from quant.factor_platform.catalog import FactorMeta
    updated = FactorMeta(
        name=meta.name,
        category=meta.category,
        display_name=meta.display_name,
        description=meta.description,
        academic_ref=meta.academic_ref,
        version=meta.version,
        status=status,
        min_periods=meta.min_periods,
        eval_params=meta.eval_params,
    )
    FactorCatalog.register(updated)

    # 尝试同步到 PG
    pg_synced = False
    try:
        client = get_client()
        from quant.factor_platform.catalog_pg import FactorCatalogPG
        pg_synced = FactorCatalogPG.upsert_factor(client, updated)
        client.close()
    except Exception:
        pass

    return {
        "name": name,
        "status": status,
        "pg_synced": pg_synced,
    }


# ── 端点 5：IC 时序 ──

@router.get("/factors/{name}/ic")
def get_factor_ic(
    name: str,
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    mock: bool = Query(False, description="本地演示模式（用模拟数据）"),
    source: str = Query("db", description="数据源: db (DataClient) / http (M1HttpClient CH直连) / mock"),
):
    """IC 时序数据 — 运行完整 FactorEvaluator。

    逐日计算截面的 Pearson IC 和 Spearman Rank IC。
    耗时取决于日期范围内的交易日数（~500 天约 15-60s）。

    source=db: DataClient 直连（需 CH native 协议端口 9000）
    source=http: M1HttpClient CH HTTP 直连（端口 8123，需 CH_PASSWORD 环境变量）
    source=mock: 本地模拟数据
    """
    # 验证因子存在
    try:
        FactorCatalog.get(name)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail={"error": "NOT_FOUND", "message": f"因子 '{name}' 不存在"},
        )

    # 解析日期
    try:
        start_date = date.fromisoformat(start)
        end_date = date.fromisoformat(end)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": f"日期格式错误，需为 YYYY-MM-DD: {e}"},
        )

    if start_date >= end_date:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": "start 必须早于 end"},
        )

    import polars as pl
    from quant.factor_platform.evaluation.engine import FactorEvaluator

    client = None
    if mock or source == "mock":
        from quant.factor_platform.testing import MockDataClient
        client = MockDataClient(n_symbols=50, n_days=252)
        evaluator = FactorEvaluator(client)
        demo = True
    elif source == "http":
        from quant.factor_platform.m1_http import M1HttpClient
        client = M1HttpClient()
        evaluator = FactorEvaluator(client)
        demo = False
    else:
        try:
            client = get_client()
        except Exception:
            raise HTTPException(
                status_code=500,
                detail={"error": "DATA_PLATFORM_ERROR",
                        "message": "DataClient 不可用（ClickHouse 未连接）。用 ?source=http 或 ?mock=true"},
            )
        evaluator = FactorEvaluator(client)
        demo = False

    try:
        result = evaluator.evaluate(
            factor_name=name,
            start_date=start_date,
            end_date=end_date,
        )

        return {
            "factor_name": result.factor_name,
            "demo": demo,
            "summary": {
                "ic_mean": result.ic_mean,
                "ic_std": result.ic_std,
                "icir": result.icir,
                "rank_ic_mean": result.rank_ic_mean,
                "rank_icir": result.rank_icir,
                "ic_positive_ratio": result.ic_positive_ratio,
                "long_ann_return": result.long_ann_return,
                "short_ann_return": result.short_ann_return,
                "spread_ann_return": result.spread_ann_return,
                "max_drawdown": result.max_drawdown,
            },
            "ic_series": result.ic_series,
            "layer_nav": result.layer_nav,
            "decay_series": result.decay_series,
            "period": {
                "start": start,
                "end": end,
                "trading_days": len(result.ic_series),
            },
        }
    except ValueError as e:
        # 因子在指定范围内无数据 — 返回空序列 + 零值
        logger.warning("FactorEvaluator 无数据: %s", e)
        return {
            "factor_name": name,
            "summary": {
                "ic_mean": 0.0, "ic_std": 0.0, "icir": 0.0,
                "rank_ic_mean": 0.0, "rank_icir": 0.0,
                "ic_positive_ratio": 0.0,
                "long_ann_return": 0.0, "short_ann_return": 0.0,
                "spread_ann_return": 0.0, "max_drawdown": 0.0,
            },
            "ic_series": [],
            "layer_nav": [],
            "decay_series": [],
            "period": {"start": start, "end": end, "trading_days": 0},
        }
    except Exception as e:
        logger.warning("get_factor_ic 失败: %s", e)
        raise HTTPException(
            status_code=500,
            detail={"error": "DATA_PLATFORM_ERROR", "message": str(e)},
        )
    finally:
        if client is not None:
            client.close()


# ── 端点 8：因子值查询 ──

@router.get("/factor/values")
def get_factor_values(
    symbols: str | None = Query(None, description="股票代码，逗号分隔"),
    factor_names: str | None = Query(None, alias="names", description="因子名，逗号分隔（兼容 names 旧参数）"),
    start: str = Query(..., description="开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="结束日期 YYYY-MM-DD"),
    mock: bool = Query(False, description="本地演示模式（用模拟数据）"),
    source: str = Query("db", description="数据源: db (DataClient直连) / http (M1远程API) / mock"),
):
    """因子值查询（M1 标准端点，对齐接口手册 v3.0）。

    source=db: DataClient 直连 ClickHouse（需服务器环境）
    source=http: M1HttpClient HTTP API 远程获取
    source=mock: 本地 MockDataClient 模拟数据
    """
    # 解析日期
    try:
        start_date = date.fromisoformat(start)
        end_date = date.fromisoformat(end)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": f"日期格式错误，需为 YYYY-MM-DD: {e}"},
        )

    if start_date >= end_date:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": "start 必须早于 end"},
        )

    fn_list = [n.strip() for n in factor_names.split(",") if n.strip()] if factor_names else None
    symbol_list = [s.strip() for s in symbols.split(",") if s.strip()] if symbols else None

    client = None
    if mock or source == "mock":
        from quant.factor_platform.testing import MockDataClient
        client = MockDataClient(n_symbols=50)
    elif source == "http":
        from quant.factor_platform.m1_http import M1HttpClient
        client = M1HttpClient()
    else:
        try:
            client = get_client()
        except Exception:
            raise HTTPException(
                status_code=500,
                detail={"error": "DATA_PLATFORM_ERROR",
                        "message": "DataClient 不可用（ClickHouse 未连接）。用 ?source=mock 或 ?source=http"},
            )

    try:
        # 日期范围查询 — 一次调用获取全区间因子值
        df = client.get_factors(
            factor_names=fn_list,
            start_date=start_date,
            end_date=end_date,
        )

        if df.is_empty():
            return {"count": 0, "data": []}

        # 日历过滤：只保留交易日
        cal = client.get_trading_calendar(start_date, end_date)
        if not cal.is_empty() and "date" in df.columns:
            trade_dates_raw = cal.filter(
                pl.col("is_trading_day").cast(pl.Boolean)
            )["date"].to_list()
            from datetime import date as _date
            trade_dates = [
                _date.fromisoformat(d) if isinstance(d, str) else d
                for d in trade_dates_raw
            ]
            df = df.with_columns(pl.col("date").cast(pl.Date))
            df = df.filter(pl.col("date").is_in(trade_dates))

        if df.is_empty():
            return {"count": 0, "data": []}

        if len(df["date"].unique()) > 60:
            logger.warning(
                "因子值查询日期跨度 %d 天，建议缩小范围以减少延迟",
                len(df["date"].unique()),
            )

        # 按 symbols 过滤
        if symbol_list and "symbol" in df.columns:
            df = df.filter(pl.col("symbol").cast(pl.Utf8).is_in(symbol_list))

        data = df.to_dicts()
        return {"count": len(data), "data": data}

    except Exception as e:
        logger.warning("get_factor_values 失败: %s", e)
        raise HTTPException(
            status_code=500,
            detail={"error": "DATA_PLATFORM_ERROR", "message": str(e)},
        )
    finally:
        if client is not None:
            client.close()


# ── 因子截面相关性 ──


@router.get("/factors/{name}/correlation")
def get_factor_correlations(
    name: str,
    date_val: str = Query(..., alias="date", description="截面日期 YYYY-MM-DD"),
    method: str = Query("spearman", description="spearman 或 pearson"),
    mock: bool = Query(False, description="本地演示模式（用模拟数据）"),
    source: str = Query("db", description="数据源: db / http / mock"),
):
    """单因子与其他所有活跃因子的截面相关性。

    用于前端因子详情页的相关性热力图。
    """
    try:
        FactorCatalog.get(name)
    except KeyError:
        raise HTTPException(
            status_code=404,
            detail={"error": "NOT_FOUND", "message": f"因子 '{name}' 不存在"},
        )

    try:
        d = date.fromisoformat(date_val)
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": "日期格式需为 YYYY-MM-DD"},
        )

    all_names = [m.name for m in FactorCatalog.list_active() if m.name != name]
    if not all_names:
        return {"factor_name": name, "date": date_val, "correlations": []}

    all_names.insert(0, name)

    from quant.factor_platform.evaluation.correlation import factor_correlation_matrix

    client = None
    try:
        if mock or source == "mock":
            from quant.factor_platform.testing import MockDataClient
            client = MockDataClient(n_symbols=50)
        elif source == "http":
            from quant.factor_platform.m1_http import M1HttpClient
            client = M1HttpClient()
        else:
            client = get_client()

        result = factor_correlation_matrix(client, d, all_names, method=method)
        # 返回完整上三角矩阵，前端自行渲染对称矩阵
        return {
            "factor_name": name,
            "date": date_val,
            "method": method,
            "matrix": result.get("matrix", []),
            "factors": all_names,
        }
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail={"error": "CORRELATION_ERROR", "message": str(e)},
        )
    finally:
        if client is not None:
            client.close()


# ── 因子筛选 ──


@router.post("/factors/select")
def select_factors(
    min_icir: float = Query(0.3, ge=0, description="最低 ICIR 阈值"),
    max_vif: float = Query(5.0, ge=1, description="最大 VIF 阈值"),
    start: str = Query(..., description="评估开始日期 YYYY-MM-DD"),
    end: str = Query(..., description="评估结束日期 YYYY-MM-DD"),
    mock: bool = Query(False, description="本地演示模式（用模拟数据）"),
    source: str = Query("db", description="数据源: db / http / mock"),
):
    """因子筛选 — ICIR 过滤 + VIF 去冗余。

    对所有活跃因子运行 FactorEvaluator，然后 FactorSelector.select() 串联筛选。
    """
    from quant.factor_platform.evaluation.engine import FactorEvaluator
    from quant.factor_platform.selection.selector import FactorSelector

    try:
        start_date = date.fromisoformat(start)
        end_date = date.fromisoformat(end)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": f"日期格式错误: {e}"},
        )

    client = None
    try:
        if mock or source == "mock":
            from quant.factor_platform.testing import MockDataClient
            client = MockDataClient(n_symbols=50, n_days=252)
        elif source == "http":
            from quant.factor_platform.m1_http import M1HttpClient
            client = M1HttpClient()
        else:
            client = get_client()

        evaluator = FactorEvaluator(client)
        active_metas = FactorCatalog.list_active()
        if not active_metas:
            return {"status": "empty", "message": "无活跃因子"}

        factor_names = [m.name for m in active_metas]
        eval_results = []
        icir_failed: list[str] = []
        for name in factor_names:
            try:
                r = evaluator.evaluate(
                    factor_name=name,
                    start_date=start_date,
                    end_date=end_date,
                )
                eval_results.append(r)
            except ValueError:
                icir_failed.append(name)

        selector_result = FactorSelector.select(
            client, end_date, eval_results, factor_names,
            min_icir=min_icir, max_vif=max_vif,
        )

        return {
            "status": "ok",
            "params": {"min_icir": min_icir, "max_vif": max_vif},
            "period": {"start": start, "end": end},
            "icir_passed": selector_result["icir_passed"],
            "icir_failed": selector_result["icir_failed"] + icir_failed,
            "vif_passed": selector_result["vif_passed"],
            "vif_removed": selector_result["vif_removed"],
            "selected": selector_result["selected"],
        }
    except Exception as e:
        logger.warning("select_factors 失败: %s", e)
        raise HTTPException(
            status_code=500,
            detail={"error": "SELECTOR_ERROR", "message": str(e)},
        )
    finally:
        if client is not None:
            client.close()


# ── 因子计算触发 ──

@router.post("/factors/compute")
def compute_factors(
    symbols: str = Query("688981.SH,688449.SH,688798.SH,688469.SH,688536.SH,000001.SZ,000002.SZ,000859.SZ",
                         description="股票代码，逗号分隔（8只观察池）"),
    start: str = Query("2023-01-03", description="开始日期 YYYY-MM-DD"),
    end: str = Query("2026-06-04", description="结束日期 YYYY-MM-DD"),
    report_date: str = Query("2026-03-31", description="基本面报告期 YYYY-MM-DD"),
    mock: bool = Query(False, description="本地演示模式（用模拟数据）"),
    data_source: str = Query("http", description="数据源: http (M1远程API) / mock (本地模拟)"),
    persist: bool = Query(False, description="是否持久化写入 ClickHouse（HTTP 模式默认不写）"),
):
    """触发因子计算 — 读取原始数据 → 计算因子 → 返回结果。

    data_source=http: 通过 M1 HTTP API (tick_bars) 获取真实数据（无需服务器部署）
    data_source=mock: 本地 MockDataClient 模拟数据
    persist=true: HTTP 模式下通过 M1HttpClient.write_factors() 写 CH
    """
    try:
        start_date = date.fromisoformat(start)
        end_date = date.fromisoformat(end)
        rd = date.fromisoformat(report_date)
    except ValueError as e:
        raise HTTPException(
            status_code=400,
            detail={"error": "INVALID_DATE", "message": f"日期格式错误: {e}"},
        )

    symbol_list = [s.strip() for s in symbols.split(",") if s.strip()]

    from quant.factor_platform.compute import compute_all_factors
    from quant.factor_platform.catalog_data import init_catalog
    init_catalog()

    client = None
    try:
        logger.warning("compute_factors: mock=%s data_source=%s", mock, data_source)
        if mock or data_source == "mock":
            from quant.factor_platform.testing import MockDataClient
            client = MockDataClient(n_symbols=len(symbol_list), n_days=252)
        elif data_source == "http":
            from quant.factor_platform.m1_http import M1HttpClient
            client = M1HttpClient()
        else:
            client = get_client()

        df = compute_all_factors(client, symbol_list, start_date, end_date, report_date=rd)

        if df.is_empty():
            return {"status": "empty", "message": "无数据", "factors": {}}

        factor_counts = {}
        for name in sorted(df["factor_name"].unique().to_list()):
            factor_counts[name] = df.filter(pl.col("factor_name") == name).height

        written = 0
        write_mode = "none"
        if mock or data_source == "mock":
            pass  # mock 模式不写
        elif data_source == "http":
            if persist:
                # M1HttpClient.write_factors() 写入 CH + 内存缓存
                written = client.write_factors(df)
                write_mode = "clickhouse"
                logger.info("HTTP 持久化写入 factor_values: %d 行", written)
        else:
            written = client.write_factors(df)
            write_mode = "clickhouse"
            logger.info("写入 factor_values: %d 行", written)
        return {
            "status": "ok",
            "data_source": data_source,
            "total_rows": len(df),
            "written": written,
            "write_mode": write_mode,
            "factors": factor_counts,
            "symbols": symbol_list,
            "period": {"start": start, "end": end},
        }

    except ValueError as e:
        raise HTTPException(status_code=400, detail={"error": "COMPUTE_ERROR", "message": str(e)})
    except Exception as e:
        logger.warning("compute_factors 失败: %s", e)
        raise HTTPException(
            status_code=500,
            detail={"error": "DATA_PLATFORM_ERROR", "message": str(e)},
        )
    finally:
        if client is not None:
            client.close()
