# A-09 架构收敛（2026-05-08）：从 ``execution_shared.py`` 抽出.
"""华鑫交易数据类型 — 跨 market / execution 共享的纯数据 dataclass.

本模块是 market 与 execution 两个子系统的**共享类型层**，
不依赖 ``execution.py`` / ``execution_shared.py`` / ``execution_cond.py``
等交易侧模块，也不依赖 ``market/`` 子目录的任何模块。

模块级常量只依赖标准库 ``dataclasses`` / ``logging``。运行期
``_resolve_trading_phase`` 延迟导入 ``my_trader_pkg.configs.get_config``
读 ``huaxin.phase4_halted``（B4 / L3 用 ``get_bool_live``，禁止缓存），
不在 import 时形成 types ↔ configs 环。

A-09 反向依赖修复：
``HuaxinOrderRequest`` / ``HuaxinOrderReport`` / ``HuaxinTradeReport``
原定义在 ``execution_shared.py``，导致 ``market/tick_converter.py``
必须延迟导入 ``execution`` 模块（market → execution 反向依赖）。
将纯数据类型上提至本模块后，market 与 execution 均单向依赖 types，
消除反向依赖。

B-04 / B-07 收敛 (2026-05-09)：
``TRADING_PHASE_TRADABLE`` / ``TRADING_PHASE_HALTED`` /
``is_trading_phase_tradable`` 由 ``execution_shared.py`` 上提至本模块,
同时移除 ``conditional_orders.py`` / 其它模块的本地副本.

R-30 (2026-05-10): ``execution_types.py`` 删除 — 14 行重导出文件,
原 12 个调用点已全部改为 ``from my_trader_pkg.adapters.common.types import ...`` 直接导入.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

_logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
# 交易阶段常量 (B-04 / B-07 收敛: 单源)
# ═══════════════════════════════════════════════════════════════
# 华鑫柜台 trading_phase_code 取值:
#   "0" 启动 / "1" 开盘前 / "2" 开盘集合竞价 / "3" 暂停
#   "4" 连续竞价 / "5" 收盘集合竞价 / "6" 收盘
#
# A-P0-1 修复（2026-06-11）：
# "4"(连续竞价)在交易所语义下是可交易状态，应归入 TRADABLE。
# 华鑫柜台实测中部分柜台 "4" 阶段拒单，原因是柜台内部状态机
# 与交易所阶段不同步。若遇到此情况，设环境变量
# HUAXIN_PHASE4_HALTED=1 可回退到旧行为（"4" 视为停牌）。
# B4 收敛 (2026-07-14): HUAXIN_PHASE4_HALTED 直读迁 ConfigManager schema 单源
# (key=huaxin.phase4_halted). 模块级求值时机问题——types.py 在 import 早期被加载,
# ConfigManager 可能未初始化——改为延迟求值: 模块级保留默认常量定义, 运行期
# is_trading_phase_tradable() / _resolve_trading_phase() 内调 ConfigManager.
# L3 复发防护 (2026-07-25): 走 get_bool_live 而非 get_bool, 避免 load_all 缓存
# 导致运行期 env 变更 (HUAXIN_PHASE4_HALTED=1) 不生效、phase "4" 误放行.
TRADING_PHASE_TRADABLE = {"0", "1", "2", "4", "6"}
TRADING_PHASE_HALTED = {"3", "5"}

# phase4 halted 兼容模式下的集合 (运行期由 _resolve_trading_phase 按需返回)
_TRADING_PHASE_TRADABLE_HALTED4 = {"0", "1", "2", "6"}
_TRADING_PHASE_HALTED4 = {"3", "4", "5"}


def _resolve_trading_phase() -> tuple[set[str], set[str]]:
    """运行期解析交易阶段集合, 走 ConfigManager schema 单源.

    返回 ``(tradable_set, halted_set)``. ConfigManager 不可用或
    ``huaxin.phase4_halted=False`` 时返回默认集合 (phase "4" = TRADABLE);
    ``huaxin.phase4_halted=True`` 时返回兼容集合 (phase "4" = HALTED).
    """
    try:
        from my_trader_pkg.configs import get_config

        if get_config().get_bool_live("huaxin.phase4_halted", False):
            return (_TRADING_PHASE_TRADABLE_HALTED4, _TRADING_PHASE_HALTED4)
    except Exception:
        _logger.debug("交易阶段配置读取失败按默认集合: %r", TRADING_PHASE_TRADABLE, exc_info=True)
        pass
    return (TRADING_PHASE_TRADABLE, TRADING_PHASE_HALTED)


def is_trading_phase_tradable(phase_code: str) -> bool:
    """判断 phase_code 是否允许下单 (fail-close: 空/未知一律拒)."""
    if not phase_code:
        _logger.warning("交易阶段代码为空，默认拒绝交易（fail-close）")
        return False
    tradable_set, halted_set = _resolve_trading_phase()
    tradable = phase_code in tradable_set
    if not tradable and phase_code not in halted_set:
        _logger.warning(f"未知的交易阶段代码: {phase_code!r}，默认视为停牌")
        return False
    return tradable


@dataclass
class HuaxinOrderRequest:
    """华鑫下单请求中间结构

    用于封装 NautilusTrader Order 到华鑫柜台下单请求的转换.
    必须包含华鑫柜台所需的所有字段.
    """

    instrument_id: str
    exchange: str
    price: float
    quantity: float
    side: str
    order_type: str
    client_order_id: str
    strategy_id: str
    account_id: str

    security_id: str
    market_id: str
    price_type: str
    time_condition: str
    volume_condition: str

    entry_time_ns: int = 0

    nt_time_in_force: str = "DAY"
    min_volume: int = 0

    # P1H-012: 允许本笔卖单包含不足一手的零股（不做整手向下取整）。
    # 华鑫 tora 规则：仅「最后一笔/清仓卖单」可含零股（卖出量 == 全部可用持仓），
    # 由 close_position 在确认 qty==avail（清仓）时置 True；其余路径默认 False、
    # 维持整手取整（A 股买入须整手、非清仓卖单零股不可单独申报）。
    allow_odd_lot: bool = False


# ── H1 契约修复（2026-09-18）──────────────────────────────────────────
# ``from_raw()`` 从柜台原始回报（OnRtnOrder 的 ``rpt``）取值的**必填原始键**集合。
# 逐字 = 本 dataclass 的必填字段（17 个）在柜台侧的来源键；缺一即 fail-close。
# 契约漂移（键名或必填集合变化）会在此处与测试侧往返钉子**立即转红**。
_HX_ORDER_REPORT_RAW_KEYS: tuple[str, ...] = (
    "client_order_id",
    "order_sys_id",
    "order_status",
    "limit_price",
    "volume_total_original",
    "volume_traded",
    "ts_ns",
    "security_id",
    "exchange_char",
    "order_local_id",
    "session_id",
    "front_id",
)


@dataclass
class HuaxinOrderReport:
    """华鑫订单状态回报中间结构

    对应华鑫柜台 OnRtnOrder 回调中的数据结构.
    必须提供到 NautilusTrader OrderEvent 的转换方法.
    """

    client_order_id: str
    venue_order_id: str
    instrument_id: str
    exchange: str
    status: str
    price: float
    quantity: float
    filled_quantity: float
    avg_fill_price: float
    side: str
    timestamp_ns: int

    security_id: str
    market_id: str
    order_sys_id: str
    order_local_id: str
    session_id: int
    front_id: int
    order_type: str = ""
    error_msg: str = ""
    strategy_id: str = ""
    order_ref: int = 0

    @classmethod
    def from_raw(
        cls,
        raw: Mapping[str, Any],
        *,
        side: str,
        exchange: str,
        instrument_id: str,
        avg_fill_price: float,
        strategy_id: str = "",
        order_ref: int = 0,
    ) -> HuaxinOrderReport:
        """从柜台原始回报（OnRtnOrder 的 ``rpt``）构造订单回报.

        H1 契约修复（2026-09-18）：原用例以**零参构造**探测「回报 → NT 事件」
        转换，而必填字段无默认值 ⇒ 恒抛 ``TypeError`` ⇒ 断言恒假（零有效性证据）。
        本工厂是「柜台原始回报 → 契约字段」映射的**测试侧构造入口**：生产装配
        在 huaxin 冻结层逐字段直构，与本工厂目前无机械关联（G3 审计 P2-2，
        2026-09-28 收口措辞；华鑫解冻后应把生产装配收敛到本工厂并同步改写此处）：

        - ``raw`` 键名 = 柜台原始字段名（``order_sys_id`` / ``order_status`` …），
          完整集合见 ``_HX_ORDER_REPORT_RAW_KEYS``；
        - **派生字段**（``side`` / ``exchange`` / ``instrument_id`` /
          ``avg_fill_price``）由调用方在 huaxin 层解析后**按契约字段名**以关键字
          传入 —— 本模块 **不 import huaxin 侧解析器**，以维持
          ``adapters.common`` 的单向依赖（见模块 docstring A-09 / R-30）；
        - 缺任一必填原始键（或值为 ``None``）⇒ ``ValueError``（fail-close），
          **禁止**静默补默认值 —— 「必填即契约」。G3 审计 P2-1（2026-09-28）：
          ``exchange`` / ``instrument_id`` / ``avg_fill_price`` 与 dataclass
          必填字段同源，**不再有默认值**（漏传即 ``TypeError``）—— 此前的
          ``=""`` / ``=0.0`` 静默默认会把「漏传」伪装成合法空值，打穿本条
          fail-close 宣称。

        Args:
            raw: 柜台原始回报映射（键名见 ``_HX_ORDER_REPORT_RAW_KEYS``）。
            side: 已解析的买卖方向（``"BUY"`` / ``"SELL"``）。
            exchange: 已解析的柜台交易所长名（如 ``"SSE"``）。
            instrument_id: 已解析的 NT 合约 ID（如 ``"600000.SH"``）。
            avg_fill_price: 已解析的成交均价（无成交时显式传 ``0.0``）。
            strategy_id: 策略 ID（可空）。
            order_ref: 柜台报单引用（可空）。

        Returns:
            填满全部必填字段的 :class:`HuaxinOrderReport`。

        Raises:
            ValueError: ``raw`` 缺少任一必填原始键（或该键值为 ``None``）。
            TypeError: 漏传任一必填派生参数（``side`` / ``exchange`` /
                ``instrument_id`` / ``avg_fill_price``）。
        """
        missing = [k for k in _HX_ORDER_REPORT_RAW_KEYS if raw.get(k) is None]
        if missing:
            raise ValueError(f"HuaxinOrderReport.from_raw 缺少必填原始字段: {', '.join(missing)}")
        return cls(
            client_order_id=str(raw["client_order_id"]),
            venue_order_id=raw["order_sys_id"] or "",
            instrument_id=instrument_id,
            exchange=exchange,
            status=raw["order_status"],
            price=float(raw["limit_price"]),
            quantity=float(raw["volume_total_original"]),
            filled_quantity=float(raw["volume_traded"]),
            avg_fill_price=float(avg_fill_price),
            side=side,
            timestamp_ns=int(raw["ts_ns"]),
            security_id=str(raw["security_id"]),
            market_id=str(raw["exchange_char"]),
            order_sys_id=str(raw["order_sys_id"]),
            order_local_id=str(raw["order_local_id"]),
            session_id=int(raw["session_id"]),
            front_id=int(raw["front_id"]),
            order_type=str(raw.get("order_type", "")),
            error_msg=str(raw.get("status_msg", "")),
            strategy_id=str(strategy_id),
            order_ref=int(order_ref),
        )


# ── H1 契约修复（2026-09-18）──────────────────────────────────────────
# ``HuaxinTradeReport.from_raw()`` 的必填原始键集合（逐字 = 13 个必填字段的柜台来源键）。
_MT_TRADE_REPORT_RAW_KEYS: tuple[str, ...] = (
    "client_order_id",
    "order_sys_id",
    "trade_id",
    "price",
    "volume",
    "ts_ns",
    "security_id",
    "exchange_char",
    "trade_time",
)


@dataclass
class HuaxinTradeReport:
    """华鑫成交回报中间结构

    对应华鑫柜台 OnRtnTrade 回调中的数据结构.
    必须提供到 NautilusTrader OrderFilled 的转换方法.
    """

    client_order_id: str
    venue_order_id: str
    instrument_id: str
    exchange: str
    trade_id: str
    price: float
    quantity: float
    side: str
    timestamp_ns: int

    security_id: str
    market_id: str
    trade_time: str
    order_sys_id: str
    order_type: str = ""
    commission: float = 0.0
    raw_commission: float = 0.0
    order_local_id: str = ""
    liquidity_side: str = ""
    cumulative_quantity: float = 0.0

    @classmethod
    def from_raw(
        cls,
        raw: Mapping[str, Any],
        *,
        side: str,
        exchange: str,
        instrument_id: str,
        order_type: str = "",
        commission: float = 0.0,
        raw_commission: float = 0.0,
    ) -> HuaxinTradeReport:
        """从柜台原始回报（OnRtnTrade 的 ``rpt``）构造成交回报.

        H1 契约修复（2026-09-18）：与 :meth:`HuaxinOrderReport.from_raw` 同源，
        处置「零参构造 ⇒ 恒抛 ``TypeError`` ⇒ 断言恒假」的契约漂移。同款
        G3 审计收口（2026-09-28）：本工厂是**测试侧构造入口**（生产装配在
        huaxin 冻结层直构，解冻后应收敛到本工厂）。

        - ``raw`` 键名 = 柜台原始字段名，完整集合见 ``_MT_TRADE_REPORT_RAW_KEYS``；
        - **派生字段**（``side`` / ``exchange`` / ``instrument_id`` /
          ``commission`` / ``raw_commission`` / ``order_type``）由调用方在 huaxin
          层解析后按契约字段名传入 —— 本模块不 import huaxin 侧解析器，以维持
          ``adapters.common`` 单向依赖（模块 docstring A-09 / R-30）；
        - 缺任一必填原始键（或值为 ``None``）⇒ ``ValueError``（fail-close）。
          G3 审计 P2-1（2026-09-28）：``exchange`` / ``instrument_id`` 与
          dataclass 必填字段同源，**不再有默认值**（漏传即 ``TypeError``）——
          此前的 ``=""`` 静默默认会把「漏传」伪装成合法空值，打穿 fail-close。

        Args:
            raw: 柜台原始回报映射（键名见 ``_MT_TRADE_REPORT_RAW_KEYS``）。
            side: 已解析的买卖方向（``"BUY"`` / ``"SELL"``）。
            exchange: 已解析的柜台交易所长名（如 ``"SSE"``）。
            instrument_id: 已解析的 NT 合约 ID（如 ``"600000.SH"``）。
            order_type: 订单类型（可空，柜台侧缺失时生产按 ``"LIMIT"`` 兜底）。
            commission: 已估算的总费用。
            raw_commission: 柜台回报的原始费用。

        Returns:
            填满全部必填字段的 :class:`HuaxinTradeReport`。

        Raises:
            ValueError: ``raw`` 缺少任一必填原始键（或该键值为 ``None``）。
            TypeError: 漏传任一必填派生参数（``side`` / ``exchange`` /
                ``instrument_id``）。
        """
        missing = [k for k in _MT_TRADE_REPORT_RAW_KEYS if raw.get(k) is None]
        if missing:
            raise ValueError(f"HuaxinTradeReport.from_raw 缺少必填原始字段: {', '.join(missing)}")
        return cls(
            client_order_id=str(raw["client_order_id"]),
            venue_order_id=raw["order_sys_id"] or "",
            instrument_id=instrument_id,
            exchange=exchange,
            trade_id=raw["trade_id"] or f"T{raw['ts_ns']}",
            price=float(raw["price"]),
            quantity=float(raw["volume"]),
            side=side,
            timestamp_ns=int(raw["ts_ns"]),
            security_id=str(raw["security_id"]),
            market_id=str(raw["exchange_char"]),
            trade_time=str(raw["trade_time"]),
            order_sys_id=str(raw["order_sys_id"]),
            order_type=order_type,
            commission=float(commission),
            raw_commission=float(raw_commission),
        )
