"""账户资金口径词汇表 —— 语义唯一权威（funds caliber authority）.

> 权威设计: docs/账户资金口径_权威化长期方案_20260819.md
> 接口权威在 ``fund_query.py::FundQueryProvider``（authority_sources.md），
> 本模块是**语义**权威：每个字段名的含义、公式、来源约束、派生标记在此
> 唯一裁决。同名字段的历史分裂（cash ≥4 义 / equity 5 口径 / margin 3 说法）
> 由 XTA round1 审计（#3651）挖出，本表即根治登记。

组成:
  - ``SYNONYM_MAP``  同义词 → 规范名（机器可读，是 grep 普查的替代）
  - ``COUNTERPARTY_RAW_KEYS``  柜台 wire 原始键 —— 只允许出现在 converter
    白名单模块内（scripts/caliber_lint.py 模式 A 机械强制）
  - ``FundsSnapshot``  canonical 跨层快照（字段即规范名，附 derived 标记）
  - ``normalize_timestamp_ns``  秒/毫秒/纳秒归一（DQ-XTA-1 前置）

消费约定: 跨层语义一律引用规范名；converter（各通道 fund_query.py）负责把
柜台结构翻译为 canonical，其余模块禁止自写柜台字段拼装。
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass

logger = logging.getLogger(__name__)


def _finite_or(value: float, field: str, default: float = 0.0) -> float:
    """AC-01（本审计 2026-09-15）：canonical 漏斗层非有限值兜底.

    ``balance_to_snapshot`` 是所有通道 canonical 快照的唯一漏斗（含 Mock 路径）；
    通道出口清洗（xtquant ``_dirty`` / 华鑫 ``_safe_fund_float``）为主责，但
    pnl 三字段（total_pnl/profit/float_profit）不在任一出口过滤内——单条脏 NaN
    经 ``x or 0.0``（NaN truthy 穿透）直达 FundsSnapshot 并污染 EOD 对账。
    此处最后一道 isfinite 兜底（脏值按 default 计入 + warning 留痕，
    同 XA-G4-01 消费端处置哲学）。
    """
    if math.isfinite(value):
        return value
    logger.warning(
        "[funds_caliber] balance_to_snapshot 拦截非有限值 %s=%r（按 %.1f 计入留痕）",
        field,
        value,
        default,
    )
    return default


# ─────────────────────────────────────────────────────────────────────
# 同义词 → 规范名
# ─────────────────────────────────────────────────────────────────────

SYNONYM_MAP: dict[str, str] = {
    # cash 族 —— 最大歧义点: 裸 "cash" 在 xtquant 柜台语境恒指「可用」
    "cash": "cash_available",
    "useful_money": "cash_available",
    "enable_balance": "cash_available",
    "available_fund": "cash_available",
    "free": "cash_available",
    "frozen": "cash_frozen",
    "frozen_cash": "cash_frozen",
    "frozen_fund": "cash_frozen",
    "pre_balance": "cash_frozen",
    # NT AccountBalance.locked 在 A 股现货语境 = 冻结现金（非保证金）
    "locked": "cash_frozen",
    # NT AccountBalance.total = 总现金（不含市值）
    "total": "cash_total",
    "total_cash": "cash_total",
    # 市值 / 总资产族
    "market_value": "position_market_value",
    "mv": "position_market_value",
    "total_asset": "equity_total",
    "total_equity": "equity_total",
    "nav_total": "equity_total",
    "equity": "equity_total",
    "total_fund": "equity_total",
    # 可取 / 保证金
    "fetch_balance": "withdrawable",
    "fetch_limit": "withdrawable",
    "margin_init": "margin_used",
    "margin_used": "margin_used",
    # 盈亏族
    "total_pnl": "pnl_cum",
    "profit": "pnl_daily",
    "float_profit": "pnl_float",
    "position_profit": "pnl_float",
    "close_pnl": "pnl_realized_daily",
    # 时间
    "timestamp": "as_of_ns",
}

# 柜台 wire 原始键 —— converter/通道域白名单外出现即违例（caliber_lint 模式 A）。
# 收录原则: 只收「柜台协议资金字段键」，不收 DTO 属性名（后者由类型系统约束）。
# 持仓/订单域 raw 键 (security_id/open_pos_cost/current_position/exchange_char 等)
# 不在本战役域，挂账另行收口（方案 §7.1 尾注）。
COUNTERPARTY_RAW_KEYS: frozenset[str] = frozenset(
    {
        # 华鑫 ReqQryTradingAccount 资金字段
        "useful_money",
        "frozen_cash",
        "fetch_limit",
        "pre_deposit",
        # 华鑫 FFI 通用别名
        "enable_balance",
    }
)


# ─────────────────────────────────────────────────────────────────────
# canonical 快照
# ─────────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class FundsSnapshot:
    """canonical 账户资金快照 —— 字段即词汇表规范名，金额单位 CNY.

    派生字段恒登记进 ``derived_fields``（本地推导 vs 柜台直报的区分是
    DQ-XTA-5 的收口）；``as_of_ns`` 恒纳秒（DQ-XTA-1 前置）。
    """

    as_of_ns: int = 0
    """快照时间戳（纳秒）。0 表示无数据。"""

    account_id: str = ""
    """关联账户 ID。"""

    cash_available: float = 0.0
    """可用资金 —— 可下单立即再用的现金（柜台直报）。"""

    cash_frozen: float = 0.0
    """冻结资金 —— 挂单/交收占用（柜台直报）。"""

    cash_total: float = 0.0
    """总现金 = cash_available + cash_frozen（派生）。"""

    position_market_value: float = 0.0
    """持仓总市值 = ∑ 数量 × 最新价（派生）。"""

    equity_total: float = 0.0
    """总资产/净值 = cash_total + position_market_value，**含市值**
    （2026-08-19 裁决，与柜台对账口径一致）；柜台直报优先，本地推导置 derived。"""

    withdrawable: float | None = None
    """可提现余额（T+1 交收后），≤ cash_available；None = 柜台未提供该口径
    （DQ-XTA-5: 禁止用 cash_available 冒充可取，出金上限高估 BUG-XTA-205）。"""

    margin_used: float = 0.0
    """保证金占用 —— A 股现货恒 0（2026-08-19 裁决），两融才非 0。"""

    pnl_cum: float = 0.0
    """累计盈亏（派生；华鑫通道现状实为浮动盈亏，修正挂账见方案 §7.1-③）。"""

    pnl_daily: float = 0.0
    """当日盈亏 = 当日已实现 + 当前浮动（2026-08-19 裁决，与本地 NT
    realized+unrealized 对齐）。"""

    pnl_float: float = 0.0
    """当前浮动盈亏（柜台持仓字段汇总口径，若有）。"""

    derived_fields: frozenset[str] = frozenset()
    """本次快照中为本地推导（非柜台直报）的字段名集合。"""

    def is_derived(self, name: str) -> bool:
        return name in self.derived_fields

    def as_dict(self) -> dict[str, float | int | str | None]:
        return {
            "as_of_ns": self.as_of_ns,
            "account_id": self.account_id,
            "cash_available": self.cash_available,
            "cash_frozen": self.cash_frozen,
            "cash_total": self.cash_total,
            "position_market_value": self.position_market_value,
            "equity_total": self.equity_total,
            "withdrawable": self.withdrawable,
            "margin_used": self.margin_used,
            "pnl_cum": self.pnl_cum,
            "pnl_daily": self.pnl_daily,
            "pnl_float": self.pnl_float,
        }


def normalize_timestamp_ns(ts: float | int | None) -> int:
    """把秒/毫秒/纳秒三态时间戳归一到纳秒（OBS-XTA-2 单位漂移收口）.

    callback 历史写秒（time.time ~1.7e9）、provider 写纳秒（wall_ns ~1.7e18）、
    毫秒 ~1.7e12。阈值 1e14 / 1e11 分档；0 / None / 负值返回 0（无数据）。
    """
    if ts is None:
        return 0
    v = float(ts)
    if not math.isfinite(v) or v <= 0:
        return 0
    if v >= 1e14:
        return int(v)
    if v >= 1e11:
        return int(v * 1_000_000)
    return int(v * 1_000_000_000)


_WITHDRAWABLE_UNSET = object()


def balance_to_snapshot(
    balance: object,
    *,
    derived: frozenset[str] = frozenset(),
    withdrawable: float | None | object = _WITHDRAWABLE_UNSET,
    pnl_daily: float = 0.0,
    pnl_float: float = 0.0,
) -> FundsSnapshot:
    """把 duck-type 资金余额对象（HuaxinFundBalance / _XtFundSnapshot）翻译为
    canonical 快照。

    Parameters
    ----------
    derived : 显式登记的派生字段（如华鑫 total_asset 系本地拼装 → "equity_total"）
    withdrawable : 覆写可提现口径；缺省时读 balance.fetch_balance，
        显式 None 表示柜台未提供（xtquant 侧禁止用现金冒充可取）。
    """
    # P1-21（2026-10-18）：三参 getattr 的假值默认收敛为「默认 None + 消费方显式兜底」。
    # ``or 0.0`` 是显式 None 判读（缺失/None → 0.0），与历史假值默认逐字节等价；
    # 资金字段 None 不再穿透到快照。
    available = _finite_or(float(getattr(balance, "available_fund", None) or 0.0), "available_fund")
    frozen = _finite_or(float(getattr(balance, "frozen_fund", None) or 0.0), "frozen_fund")
    market_value = _finite_or(float(getattr(balance, "market_value", None) or 0.0), "market_value")
    equity_total = _finite_or(float(getattr(balance, "total_asset", None) or 0.0), "total_asset")
    if equity_total <= 0:
        equity_total = _finite_or(float(getattr(balance, "total_fund", 0.0) or 0.0), "total_fund")
    if equity_total <= 0:
        equity_total = available + frozen + market_value
        derived = derived | frozenset({"equity_total"})

    cash_total = available + frozen
    derived = derived | frozenset({"cash_total", "position_market_value"})

    # AC-02（本审计 2026-09-15）：可取 0 元是合法资金值（资金全部冻结/已取尽），
    # 不得被 ``or None`` 吞成「柜台未提供」（DQ-XTA-5 的 None 语义）。
    # 键缺席 / None / 非数值 → None；显式覆写 None（xtquant）→ None 不变。
    if withdrawable is _WITHDRAWABLE_UNSET:
        withdrawable = getattr(balance, "fetch_balance", None)
    if isinstance(withdrawable, (int, float)) and not isinstance(withdrawable, bool):
        withdrawable = float(withdrawable) if math.isfinite(float(withdrawable)) else None
    else:
        withdrawable = None

    as_of_ns = normalize_timestamp_ns(getattr(balance, "timestamp", 0))

    return FundsSnapshot(
        as_of_ns=as_of_ns,
        account_id=str(getattr(balance, "account_id", "") or ""),
        cash_available=available,
        cash_frozen=frozen,
        cash_total=cash_total,
        position_market_value=market_value,
        equity_total=equity_total,
        withdrawable=withdrawable,
        margin_used=0.0,
        pnl_cum=_finite_or(float(getattr(balance, "total_pnl", None) or 0.0), "total_pnl"),
        pnl_daily=_finite_or(pnl_daily, "pnl_daily"),
        pnl_float=_finite_or(pnl_float, "pnl_float"),
        derived_fields=derived,
    )


__all__ = [
    "COUNTERPARTY_RAW_KEYS",
    "FundsSnapshot",
    "SYNONYM_MAP",
    "balance_to_snapshot",
    "normalize_timestamp_ns",
]
