"""全平台统一的轻量运行时类型。

MatchingEngine、Account、BacktestEngine 共享这些类型。
M5 trading_platform 的 PG 模型是这些类型的超集（多了 DB 字段），不耦合。

Usage:
    from quant.shared.types import BarData, Order, Fill, Signal
"""

from dataclasses import dataclass, field
from datetime import datetime


# ── 行情类型 ─────────────────────────────────────────────

@dataclass
class BarData:
    """Bar 行情数据。撮合引擎和回测引擎的输入。

    日K 和多分钟 K 复用此结构。日K 时 time 为空字符串。
    """
    symbol: str
    date: str                 # "2026-06-05"
    time: str = ""            # "09:31:00" (分钟Bar) 或 "" (日Bar)
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    close: float = 0.0
    volume: int = 0
    amount: float = 0.0
    turnover: float = 0.0      # 换手率
    pre_close: float = 0.0     # 昨收价
    limit_up: float = 0.0      # 涨停价
    limit_down: float = 0.0    # 跌停价


# ── 交易类型 ─────────────────────────────────────────────

@dataclass
class Order:
    """标准订单。回测和实盘共用。

    状态派生规则（与 QUANTAXIS 对齐）：
        pending = quantity - filled_quantity - canceled_quantity
        pending == quantity  → NEW
        pending < quantity ∧ filled > 0 ∧ pending > 0 → PARTIAL_FILLED
        pending == 0 ∧ canceled == 0 → FILLED
        pending == 0 ∧ canceled > 0 → CANCELLED
    """
    order_id: str
    symbol: str
    side: str                 # BUY / SELL
    price: float              # 委托价，0 = 市价单
    quantity: int             # 委托数量（股）
    order_type: str           # LIMIT / MARKET
    strategy_id: str
    created_at: datetime = field(default_factory=datetime.now)
    filled_quantity: int = 0
    canceled_quantity: int = 0

    @property
    def pending_quantity(self) -> int:
        return self.quantity - self.filled_quantity - self.canceled_quantity

    @property
    def status(self) -> str:
        """派生状态，值: NEW / PARTIAL_FILLED / FILLED / CANCELLED。

        M5 trading_platform 的 OrderStatus 枚举有额外状态(submitting/submitted/rejected)。
        M5 继承 shared.Order 时需做映射: shared.NEW→M5.submitted, 新增 submitting/rejected。
        """
        p = self.pending_quantity
        if p == self.quantity:
            return "NEW"
        if p > 0 and self.filled_quantity > 0:
            return "PARTIAL_FILLED"
        if p == 0 and self.canceled_quantity == 0:
            return "FILLED"
        return "CANCELLED"


@dataclass
class Fill:
    """成交回报。撮合引擎的输出。"""
    order_id: str
    symbol: str
    side: str
    fill_price: float
    fill_quantity: int
    commission: float = 0.0    # 佣金
    stamp_tax: float = 0.0     # 印花税（仅卖出）
    transfer_fee: float = 0.0  # 过户费（仅沪市）
    fill_time: datetime = field(default_factory=datetime.now)
    slippage: float = 0.0      # 滑点 = fill_price - 预期价格


@dataclass
class Signal:
    """交易信号 — 策略中台、回测中台、交易中台统一格式。

    两种填写模式:
        权重模式（自动化策略）: 填 target_weight + signal_strength
        数量模式（手动交易）:   填 price + quantity + order_type
        两边互不冲突，都在同一个 Signal 里。

    字段归属:
        框架自动填充: signal_id / strategy_id / strategy_name / created_at
        策略研究员填: symbol / direction / target_weight / signal_strength
        交易员填:     price / quantity / order_type
    """
    # ── 必填 ──
    signal_id: str
    strategy_id: str
    symbol: str                # 股票代码 "000001.SZ"
    direction: str             # BUY / SELL / CLOSE

    # ── 可选（有默认值）──
    strategy_name: str = ""

    # ── 权重模式（自动化策略用）──
    target_weight: float = 0.0    # 目标仓位权重 [0,1]
    signal_strength: float = 0.5  # 信号信心 [0,1]，SignalAggregator 冲突裁决用

    # ── 数量模式（手动交易用）──
    price: float = 0.0            # 委托价，0 = 市价单
    quantity: int = 0             # 委托股数
    order_type: str = "LIMIT"     # LIMIT / MARKET

    # ── 可选 ──
    ttl_ms: int = 0               # 信号有效期（毫秒），0 = 不限。交易中台做过期判断
    reason: str = ""              # 信号原因（审计用）

    created_at: datetime = field(default_factory=datetime.now)


# ── 账户快照类型 ─────────────────────────────────────────

@dataclass
class DailySnapshot:
    """日终快照。用于净值曲线和绩效计算。"""
    date: str
    cash: float
    frozen_cash: float
    market_value: float
    total_asset: float
    total_pnl: float
    positions: dict          # symbol → {volume, avg_cost, last_price, market_value}


@dataclass
class CashFlow:
    """资金流水。"""
    flow_id: str
    account_id: str
    flow_type: str           # BUY / SELL / COMMISSION / STAMP_TAX / TRANSFER_FEE / CANCEL
    amount: float            # 正数=入金，负数=出金
    order_id: str = ""
    symbol: str = ""
    fill_price: float = 0.0
    fill_quantity: int = 0
    created_at: datetime = field(default_factory=datetime.now)
