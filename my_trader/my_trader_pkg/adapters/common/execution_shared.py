"""华鑫交易执行层共享工具 + 数据类型模块.

从 ``execution.py`` 提取的纯工具函数、常量和计数器，
供 ``execution.py``、``execution_cond.py``、``execution_sender.py``、
``execution_reporter.py`` 等模块共享，消除模块间的循环导入.

A6 架构收敛（2026-05-07）：``HuaxinOrderRequest`` /
``HuaxinOrderReport`` / ``HuaxinTradeReport`` dataclass + 交易阶段常量
+ 工具函数已上提至 ``types.py``，消除 150 行微型模块.

R-30 (2026-05-10): ``execution_types.py`` 删除 — 原重导出已全部迁移到
``from my_trader_pkg.adapters.common.types import ...`` 直接导入.

A-09 反向依赖修复（2026-05-08）：
``HuaxinOrderRequest`` / ``HuaxinOrderReport`` / ``HuaxinTradeReport``
dataclass 已上提至 ``types.py``（独立类型层），本模块改为从 types 重导出，
消除 market → execution 反向依赖。

P04 重构（2026-05-07）：
- ``_shared_price_cache`` / ``_shared_quantity_cache`` → 统一使用 ``common.cache.TtlCache``
- 消除约 60 行重复的 TTL 淘汰/容量限制逻辑
- ``_cached_price_from_str`` / ``_cached_quantity_from_str`` 改为委托 TtlCache.get_or_compute

本模块不依赖 ``execution.py`` 或 ``execution_cond.py``.
"""

from __future__ import annotations

import itertools
import logging
import math
from typing import Any, NamedTuple

from my_trader_pkg.common.cache import TtlCache

# rc7 为硬依赖（``nt_fallback`` 双栈垫片已在非冻结侧删净）：直接导入，无 NT 缺失回退分支。
# 保留 ``NAUTILUS_AVAILABLE`` 模块属性：既有调用方 / 测试以 patch 该标志验证降级路径。
NAUTILUS_AVAILABLE = True

from nautilus_trader.model import (
    Currency,
    InstrumentId,
    OrderSide,
    OrderStatus,
    OrderType,
    Price,
    Quantity,
)


# rc7 将 1.231 model.functions 的两个解析函数收进枚举类（OrderSide/OrderType.from_str）。
def order_side_from_str(value: str) -> OrderSide:
    """按 rc7 枚举类解析方向（NT 硬依赖，无字符串回退）。

    rc7 stub 把 ``OrderSide.from_str`` 标成 ``OrderSide | None``（生成物过宽：
    运行时非法值直接抛 ``ValueError``）。此处按真实语义显式窄化并 fail-closed，
    不让 ``None`` 分支扩散给调用方。
    """
    side = OrderSide.from_str(value)
    if side is None:  # pragma: no cover - rc7 运行时非法值抛 ValueError
        raise ValueError(f"无法解析订单方向: {value!r}")
    return side


def order_type_from_str(value: str) -> OrderType:
    """按 rc7 枚举类解析订单类型（NT 硬依赖，无字符串回退）。"""
    return OrderType.from_str(value)


from my_trader_pkg.adapters.common.constants import (
    EXCHANGE_SUFFIX_TO_FULL,
    EXCHANGE_TO_MARKET_ID,
    MARKET_ID_TO_EXCHANGE,
    MARKET_ID_TO_SUFFIX,
)

# H10（ED-A13，2026-09-22）：AUCTION_NO_CANCEL_* 在本模块内零使用，是
# tests/test_execution_shared_killers.py 以 es.AUCTION_NO_CANCEL_* 消费的
# 兼容再导出面（对齐下方 types.py 重导出先例），不再是沉默死 import。
# 值单源自 constants；禁撤窗口决策权威 = market/trading_session.can_cancel_now
# （全口径 9:20-9:25 / 9:25-9:30 / 14:57-15:00，详见 constants.py 同名分节）；
# 禁止以字面量另立副本（tripwire：tests/audit_regression/test_exec_debt_a13_common_20260922.py）。
from my_trader_pkg.adapters.common.constants import (
    AUCTION_NO_CANCEL_END,
    AUCTION_NO_CANCEL_START,
)
from my_trader_pkg.adapters.common.constants import (
    classify_instrument as _classify_instrument,
)
from my_trader_pkg.adapters.common.types import (  # A-09: 从独立类型层导入
    TRADING_PHASE_HALTED,
    # B-04 / B-07 收敛 (2026-05-09): 交易阶段常量上提至 types.py 单源,
    # 此处重导出以保持现有调用方 (execution.py / order_events.py /
    # client_lifecycle.py / crash_recovery.py / tests) 兼容.
    TRADING_PHASE_TRADABLE,
    HuaxinOrderReport,
    HuaxinOrderRequest,
    HuaxinTradeReport,
    is_trading_phase_tradable,
)

logger = logging.getLogger(__name__)


class _PendingMetadataSnapshot(NamedTuple):
    """G-5 第六刀 (2026-06-27): 从 execution.py 移入共享类型层.

    ``_register_pending_metadata_locked`` 完成 ``_data_lock`` 临界区写入后,
    打包返回 5 个字段供后续锁外清理 / 自成交校验使用.
    """

    needs_forced_cleanup: bool
    needs_periodic_cleanup: bool
    same_direction_pending: int
    cross_direction_pending: int
    opposite_pending_orders: list[dict[str, Any]]


# ═══════════════════════════════════════════════════════════════
# 全局计数器
# ═══════════════════════════════════════════════════════════════

_next_request_id = itertools.count(9001)
_next_action_ref = itertools.count(1)

_SHARED_CACHE_TTL = 3600.0
_SHARED_CACHE_MAXSIZE = 4096

_price_cache: TtlCache[Price | float] = TtlCache(
    maxsize=_SHARED_CACHE_MAXSIZE, ttl=_SHARED_CACHE_TTL
)
_quantity_cache: TtlCache[Quantity | float] = TtlCache(
    maxsize=_SHARED_CACHE_MAXSIZE, ttl=_SHARED_CACHE_TTL
)


# ═══════════════════════════════════════════════════════════════
# 数据类型定义 — A-09: 已上提至 types.py，本模块重导出以保持向后兼容
# ═══════════════════════════════════════════════════════════════
# HuaxinOrderRequest / HuaxinOrderReport / HuaxinTradeReport
# 现在从 .types 导入（见上方 import 块），此处不再重复定义。


# B-04 / B-07 收敛 (2026-05-09):
# TRADING_PHASE_TRADABLE / TRADING_PHASE_HALTED / is_trading_phase_tradable
# 已上提到 types.py 单源，本模块通过上方 import 链重导出保持兼容.


# B-09 收敛 (2026-05-09):
# _EXCHANGE_CHAR_TO_FULL / _exchange_char_to_full 已删除;
# 权威源为 constants.MARKET_ID_TO_EXCHANGE.


# ═══════════════════════════════════════════════════════════════
# 缓存工具
# ═══════════════════════════════════════════════════════════════


def _make_price(s: str) -> Price | float:
    return Price.from_str(s) if NAUTILUS_AVAILABLE else float(s)


def _make_quantity(s: str) -> Quantity | float:
    return Quantity.from_str(s) if NAUTILUS_AVAILABLE else float(s)


def _cached_price_from_str(s: str) -> Price | float:
    return _price_cache.get_or_compute(s, lambda: _make_price(s))


def _cached_quantity_from_str(s: str) -> Quantity | float:
    return _quantity_cache.get_or_compute(s, lambda: _make_quantity(s))


# G-5 拆分 (2026-06-19): InstrumentId 缓存自 execution.py 迁入，与上方
# _cached_price_from_str / _cached_quantity_from_str 并列为同款 TtlCache 兄弟
# （execution.py P04 注释早已点明三者同源去重）。execution.py 仍 re-export 这些
# 名字，保持公共 API 与调用方 / 测试反射零改动。行为不变：TTL 仍 24h、maxsize 仍 4096。
_INSTRUMENT_ID_CACHE_TTL = 24 * 3600
_instrument_id_cache: TtlCache[InstrumentId | str] = TtlCache(
    maxsize=4096, ttl=_INSTRUMENT_ID_CACHE_TTL
)


def _make_instrument_id(s: str) -> InstrumentId | str:
    return InstrumentId.from_str(s) if NAUTILUS_AVAILABLE else s


def _cached_instrument_id_from_str(s: str) -> InstrumentId | str:
    """带 TTL 的 InstrumentId 缓存，使用 TtlCache 统一实现."""
    return _instrument_id_cache.get_or_compute(s, lambda: _make_instrument_id(s))


def _prune_instrument_cache(keep_count: int = 2048) -> int:
    """清理过期/多余的 instrument ID 缓存条目（TtlCache 内部已自动淘汰）."""
    return 0


def infer_base_price_precision(security_id: str, instrument: Any = None) -> int:
    """R-03 收敛 (2026-05-09): 单源行情显示精度推断 (基础位数, 不含成交均价 +2).

    返回 A 股市场最小价格变动单位对应的小数位数:
      - 股票 (主板/科创/创业/北交所): 0.01 → 2
      - 债券 (11/12/13 开头): 0.001 → 3
      - ETF / LOF / REITs (5x/15/16/18/50/51/56/58/588 开头): 0.001 → 3
      - 沪市 B 股 (9 开头；含 6 位 900xxx 如 900901): 0.001 → 3
      - 股票期权 (10/90 开头，且不是 6 位 900xxx): 0.0001 → 4

    用途分流:
      - **行情侧** (``market.quote_tick._resolve_precisions``): 直接用本函数返回值,
        因为行情显示的是市场报价精度.
      - **交易侧** (``infer_price_precision`` / ``execution_sender``): 在本函数返回值
        基础上 +2, 给加权平均成交均价留小数位, 避免 NT ``Price.from_str`` 截断.

    入参约定: ``security_id`` 是纯证券代码 (无 ``.SH``/``.SZ`` 后缀), 调用方负责拆分.
    非法入参返回 2 (按主板股票兜底), 不抛异常 — 行情侧需要 best-effort fallback.

    2026-08-18 共享层迁移: 自 ``adapters/huaxin/_resolvers.py`` 迁入（权威源
    单点化，``_resolvers`` 改为 re-export），消除 common→huaxin 反向依赖。

    N-01 (2026-08-22): ``instrument`` 可得时读 ``price_precision`` 作行情位数;
    无 instrument 走代码段表. 本函数**不含**交易侧 +2.
    生产包装已接线传 ``instrument``；无合约仍走代码段表.
    """
    prec = getattr(instrument, "price_precision", None) if instrument is not None else None
    if isinstance(prec, bool):
        prec = None
    # NT 精度合法区间 0..16; 负值 / 超大会让 Price.from_str / format 崩.
    if isinstance(prec, int) and 0 <= prec <= 16:
        return prec
    if isinstance(prec, str) and prec.isdigit():
        val = int(prec)
        if 0 <= val <= 16:
            return val
    if not security_id or not isinstance(security_id, str):
        return 2
    sid = security_id.split(".")[0] if "." in security_id else security_id
    if not sid or not sid.isdigit():
        return 2
    if sid.startswith(("11", "12", "13")):
        return 3
    if sid.startswith(("15", "16", "18", "5")):
        return 3
    # 沪 B 股 900xxx（6 位，如 900901 真空B）必须先于 90 期权前缀。
    # 沪市期权是 8 位 1000xxxx / 9000xxxx；6 位 900xxx 不是期权。
    if sid.startswith("900") and len(sid) == 6:
        return 3
    if sid.startswith(("10", "90")):
        return 4
    if sid.startswith("9"):
        return 3
    return 2


def infer_price_precision(
    security_id: str, exchange_suffix: str = "", instrument: Any = None
) -> int:
    """C-06：根据证券代码和交易所推断 NT 内部价格精度（行情精度 + 2 位）.

    返回值 = ``infer_base_price_precision(security_id, instrument)`` + 2.
    +2 **禁止**用 ``instrument.price_precision`` 整函数替换 (成交均价防截断).

    +2 给加权平均成交均价留小数位（成交均价因加权平均可能产生额外小数位），
    避免 NT ``Price.from_str`` 截断.

    H-09 修复（2026-05-08）：旧实现 ``security_id`` 为空 / 非 str 时 logger.warning
    + 默认返回 4，下游（execution_reporter / execution_sender）静默用错误精度
    构造 NT Price，造成债券/ETF 成交对账每笔差 0.0001 元 + tick 比较误判. 新策略
    fail-fast：非法 security_id 直接 ValueError，让上层早期发现配置漂移。

    Notes
    -----
    ``execution_sender`` 在调用本函数前会优先尝试从 NT ``InstrumentProvider``
    获取真实精度（A-04 修复）；本函数仅作为 InstrumentProvider 不可用时的
    降级 fallback.

    R-03 收敛 (2026-05-09)：精度规则已统一到 ``infer_base_price_precision``,
    行情侧 ``market.quote_tick._resolve_precisions`` 也复用同一份单源.
    """
    if not security_id or not isinstance(security_id, str):
        raise ValueError(
            f"infer_price_precision: 非法 security_id={security_id!r}（H-09 fail-fast）"
        )
    return infer_base_price_precision(security_id, instrument=instrument) + 2


def lookup_instrument(client: Any, iid: Any) -> Any | None:
    """从 client.instrument_provider 取合约；失败返回 None，调用方降级代码段表.

    只读公开属性，避免 ``_instrument_provider`` 顶 ``private_getattr`` 棘轮。
    N-01 接线：生产包装把返回值传给 ``infer_*`` / ``_format_fill_px_by_precision``。
    """
    provider = getattr(client, "instrument_provider", None)
    if provider is None or iid is None or iid == "":
        return None
    try:
        from nautilus_trader.model import InstrumentId

        key = iid if getattr(iid, "value", None) is not None else InstrumentId.from_str(str(iid))
        return provider.find(key)
    except Exception:
        return None


def _format_fill_px_by_precision(
    iid: Any, fill_px_value: float, instrument: Any = None
) -> str | None:
    """按合约精度把成交价格式化为定长字符串，再供 ``Price.from_str`` 使用.

    ``instrument`` 可得时行情位数走 ``price_precision``，再 +2；否则代码段表.

    G-01 对齐（2026-06-16，参照 ``execution_reporter.py`` 的 H-09/G-01 处理）：
    对账 / 崩溃恢复补发成交时，券商均价 = ``turnover / volume`` 经浮点除法可能产生
    最短 ``repr`` 小数位 >9（如 1000/3 = 333.3333333333333）。直接
    ``_cached_price_from_str(str(px))`` 会让 NT ``Price.from_str`` 推断精度超上限抛
    ``ValueError`` —— 在重连 / 定期对账路径会中断整轮对账，在崩溃恢复路径会把成交丢进
    DLQ 未喂进 NT 持仓模型。本函数先按合约精度四舍五入定长，与主成交回报路径
    (已 G-01 修复)口径一致。

    精度委托唯一权威源 ``execution_shared.infer_price_precision``（``client._infer_price_precision``
    亦是它的薄包装，见 ``execution.py``），不另开实现。``security_id`` 取自 ``iid`` 的代码段，
    与相邻 ``_estimate_total_fees`` 的 ``str(iid).split(".")[0]`` 口径一致。

    返回 ``None`` 表示精度无法推断（``security_id`` 缺失，H-09 fail-fast）或价格
    非有限 / 非正 / 定长后变为 0（负价、0、nan/inf、亚 tick 舍入成全 0
    不得喂 ``Price.from_str``），调用方应跳过本笔补发并触发对账兜底，
    而非静默用错误精度或 ``"0"`` 补发成交。
    """
    security_id = str(iid).split(".")[0] if iid else ""
    try:
        precision = infer_price_precision(security_id, instrument=instrument)
    except ValueError:
        return None
    try:
        px = float(fill_px_value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(px) or px <= 0:
        return None
    try:
        formatted = format(px, f".{precision}f")
    except (ValueError, OverflowError):
        return None
    # 亚 tick 正价四舍五入后可变成 "0.0000"；不得喂 Price.from_str 补发 0 价成交。
    try:
        if float(formatted) <= 0:
            return None
    except (TypeError, ValueError):
        return None
    return formatted


_CNY_CURRENCY: Currency | str | None = None


def _cny_currency() -> Currency | str:
    global _CNY_CURRENCY
    if _CNY_CURRENCY is None:
        _CNY_CURRENCY = Currency.from_str("CNY") if NAUTILUS_AVAILABLE else "CNY"
    return _CNY_CURRENCY


# ═══════════════════════════════════════════════════════════════
# 费用估算
# ═══════════════════════════════════════════════════════════════


def _estimate_commission(
    last_qty: float, last_px: float, security_id: str = "", market_id: str = ""
) -> float:
    from my_trader_pkg.configs.commission import get_commission_manager

    mgr = get_commission_manager()
    inst_class = _classify_instrument(security_id, market_id)
    return mgr.estimate_commission(last_qty * last_px, inst_class)


def _estimate_total_fees(
    last_qty: float, last_px: float, side: str, security_id: str = "", market_id: str = ""
) -> float:
    from my_trader_pkg.configs.commission import get_commission_manager

    mgr = get_commission_manager()
    turnover = last_qty * last_px
    inst_class = _classify_instrument(security_id, market_id)
    return mgr.estimate_total(turnover, side, inst_class, market_id)


def _get_commission_deviation_thresholds() -> tuple[float, float]:
    try:
        from my_trader_pkg.configs import get_config

        pct = get_config().get_float("execution.commission_deviation_pct_threshold", 0.01)
        abs_val = get_config().get_float("execution.commission_deviation_abs_threshold", 1.0)
        return pct, abs_val
    except (ImportError, RuntimeError):
        return 0.01, 1.0


def check_commission_deviation(
    estimated: float,
    actual: float,
    trade_id: str = "",
    coid: str = "",
) -> bool:
    if actual == 0:
        return False
    abs_diff = abs(estimated - actual)
    pct_diff = abs_diff / abs(actual)
    pct_threshold, abs_threshold = _get_commission_deviation_thresholds()
    if abs_diff > abs_threshold and pct_diff > pct_threshold:
        logger.warning(
            "佣金估算偏差超标: trade_id=%s coid=%s 估算=%.4f 柜台=%.4f abs_diff=%.4f pct_diff=%.2f%%",
            trade_id,
            coid,
            estimated,
            actual,
            abs_diff,
            pct_diff * 100,
        )
        return True
    return False


# ═══════════════════════════════════════════════════════════════
# OrderSide / OrderType 映射
# ═══════════════════════════════════════════════════════════════

if NAUTILUS_AVAILABLE:
    _HUAXIN_SIDE_TO_NAUTILUS: dict[str, Any] = {
        "BUY": OrderSide.BUY,
        "SELL": OrderSide.SELL,
        "0": OrderSide.BUY,
        "1": OrderSide.SELL,
        # N-02: 柜台码 i/j 经 .upper() 变成 I/J; 不保留小写死键.
        "I": OrderSide.BUY,
        "J": OrderSide.SELL,
    }
    _HUAXIN_ORDER_TYPE_TO_NAUTILUS: dict[str, Any] = {
        "LIMIT": OrderType.LIMIT,
        "MARKET": OrderType.MARKET,
        "1": OrderType.MARKET,
        "2": OrderType.LIMIT,
    }
else:
    _HUAXIN_SIDE_TO_NAUTILUS: dict[str, Any] = {  # type: ignore[no-redef]
        "BUY": OrderSide("BUY"),
        "SELL": OrderSide("SELL"),
        "0": OrderSide("BUY"),
        "1": OrderSide("SELL"),
        "I": OrderSide("BUY"),
        "J": OrderSide("SELL"),
    }
    _HUAXIN_ORDER_TYPE_TO_NAUTILUS: dict[str, Any] = {  # type: ignore[no-redef]
        "LIMIT": OrderType("LIMIT"),
        "MARKET": OrderType("MARKET"),
        "1": OrderType("MARKET"),
        "2": OrderType("LIMIT"),
    }


def _parse_order_side(raw: str) -> Any:
    s = raw.upper().strip()
    # N-02: 字母枚举委托 NT *_from_str; 柜台码 0/1/I/J 留 venue 表.
    if s in ("BUY", "SELL") and NAUTILUS_AVAILABLE:
        return OrderSide.from_str(s)
    if s in _HUAXIN_SIDE_TO_NAUTILUS:
        return _HUAXIN_SIDE_TO_NAUTILUS[s]
    raise ValueError(f"未知的华鑫 OrderSide: {raw!r}，无法映射到 NautilusTrader")


def _parse_order_type(raw: str) -> Any:
    s = raw.upper().strip()
    if s in ("LIMIT", "MARKET") and NAUTILUS_AVAILABLE:
        return OrderType.from_str(s)
    if s in _HUAXIN_ORDER_TYPE_TO_NAUTILUS:
        return _HUAXIN_ORDER_TYPE_TO_NAUTILUS[s]
    raise ValueError(f"未知的华鑫 OrderType: {raw!r}，无法映射到 NautilusTrader")


def _instrument_id_to_market_id(instrument_id: Any) -> str:
    from my_trader_pkg.adapters.common.exchange_resolver import ExchangeResolver

    try:
        return ExchangeResolver.from_instrument_id(instrument_id).market_id
    except ValueError as e:
        logger.error("[C-05] %s", e)
        raise ValueError(f"无法映射交易所 instrument_id={instrument_id!r}：{e}") from e


def get_order_metadata(client: Any, coid: str) -> dict[str, Any]:
    """Arch-01 P0-04 (2026-05-10): 安全读取 client._order_metadata.

    替代 _resolvers.py / execution_cond.py 等子模块中直接 ``client._order_metadata.get(...)``
    的跨层私有访问。内部分走 client.with_data_lock() 保证线程安全。
    """
    with client.with_data_lock():
        return dict(client._order_metadata.get(coid, {}))


def ensure_nt_order_accepted_before_fill(
    client: Any,
    *,
    strategy_id: Any,
    instrument_id: Any,
    client_order_id: Any,
    venue_order_id: Any,
    ts_event: int,
) -> bool:
    """补发 OrderFilled 前，若 NT 订单仍停在 INITIALIZED 则先补发 OrderAccepted。

    华鑫 adapter 全程不调用 ``generate_order_submitted``（仅 sim 回测路径有），订单提交后
    在 NautilusTrader 侧一直停在 ``INITIALIZED``，直到柜台 ACCEPTED 回报才
    ``generate_order_accepted``。NT 状态机**禁止** ``INITIALIZED → FILLED /
    PARTIALLY_FILLED``：``ExecutionEngine._apply_event_to_order`` 捕获
    ``InvalidStateTrigger`` 后仅记 WARN、``return True`` 继续 —— 无异常、不入 DLQ、
    不重试，导致柜台真实成交在 NT 侧**静默丢失**、持仓 / PnL 失真。

    本 helper 按 **NT 订单实际 FSM 态**判定（而非项目持久化 / HuaxinOrderFSM 态——二者可能
    漂移，如 OrderAccepted 的 NT 发射曾入 DLQ）：仅当 cache 内订单确为 ``INITIALIZED`` 时补
    ACCEPTED，使 ``INITIALIZED → ACCEPTED → FILLED`` 链路合法。补 ACCEPTED 幂等安全——订单
    已 ACCEPTED 时 ``(ACCEPTED, ACCEPTED)`` 不在 NT 状态表，被 ExecEngine 特判降级为 DEBUG、
    不改状态、无副作用。

    与 ``crash_recovery._handle_order_found``（#360）同一治本思路，统一收敛到此 helper，供
    live 主路径（``execution_reporter._emit_order_filled_event``）与对账旁路
    （``execution_cond``）复用。

    返回 True 表示订单已非 INITIALIZED 或补发成功；False 表示补发失败。
    本函数**永不抛出**（``generate_order_accepted`` 失败仅记日志并返回 False），不阻断后续补 fill。
    """
    from my_trader_pkg.common.sanitization import sanitize_client_order_id as _sanitize_coid

    try:
        nt_order = client._cache.order(client_order_id)
    except Exception as e:
        # AC-15（本审计 2026-09-15）：cache 异常是「结果未知」第三态，返回 True
        # 放行 fill 的语义保留（killers 钉死），但不得零留痕——docstring 契约里
        # True 只含「已非 INITIALIZED 或补发成功」，未知态伪装成功须可观测
        # （对照 generate 失败分支的 logger.error）。
        logger.warning(
            "[nt-accept-before-fill] cache 查询异常，按未知态放行（不阻塞 fill）: coid=%s: %s",
            _sanitize_coid(str(client_order_id)),
            e,
        )
        return True
    if nt_order is None or nt_order.status != OrderStatus.INITIALIZED:
        return True
    try:
        client.generate_order_accepted(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=ts_event,
        )
        logger.info(
            "[nt-accept-before-fill] NT 订单停在 INITIALIZED，补发 OrderAccepted: coid=%s",
            _sanitize_coid(str(client_order_id)),
        )
        return True
    except Exception as e:
        logger.error(
            "[nt-accept-before-fill] generate_order_accepted 失败 coid=%s: %s",
            _sanitize_coid(str(client_order_id)),
            e,
        )
        return False
