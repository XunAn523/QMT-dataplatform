"""M2 因子中台 — 因子评估、筛选、目录管理、报告生成。

组件说明:
  catalog.py        — FactorMeta 不可变元信息 + FactorCatalog 静态目录
  catalog_data.py   — 25 因子 × 7 分类初始化数据（M1 新增因子后在此追加）
  catalog_pg.py     — FactorCatalogPG（PostgreSQL 持久化 + 双向同步）
  compute.py        — 从 M1 原始数据（market_bars / fundamental_daily）计算因子值
  evaluation/       — FactorEvaluator 评估引擎 + 截面相关矩阵 + 统计工具
  selection/        — FactorSelector（ICIR 筛选 + VIF 去冗余）
  calendar.py       — FactorCalendar（IPO/ST/停牌/财报日过滤）
  report.py         — generate_report（HTML/MD）
  testing.py        — MockDataClient（本地演示 + 单元测试共享）

架构约束:
  - 因子值由 compute.py 从 M1 原始数据（market_bars / fundamental_daily）用 polars 计算
  - 计算结果通过 DataClient.write_factors() 写入 ClickHouse factor_values
  - FactorEvaluator 通过 DataClient.get_factors() 读取因子值进行评估
  - M1 和 M2 通过因子名（如 "momentum_20d"）形成契约
  - 因子名在 catalog_data.py 的 _CATALOG_ENTRIES 中定义
  - 服务器启动时通过 catalog_pg.load_catalog_from_pg(client) 从 PG 加载目录

Usage:
  import quant.factor_platform   # 自动加载因子目录（幂等）

  from quant.factor_platform.catalog import FactorCatalog
  print(FactorCatalog.count())   # 25
  print(FactorCatalog.list_names())  # ['avg_turnover_20d', ...]

  # 服务器启动（PG 优先，硬编码兜底）:
  from quant.factor_platform.catalog_pg import load_catalog_from_pg
  load_catalog_from_pg(client)
"""

# import quant.factor_platform 时自动注册已知因子到内存目录
# init_catalog() 幂等，重复调用不会产生重复条目
from quant.factor_platform.catalog_data import init_catalog

init_catalog()

# 同步到 FactorRegistry — 兼容 00_总体任务.md 接口约定
from quant.factor_platform.registry import init_registry  # noqa: E402

init_registry()
