"""订单校验器集合

从 execution.py 的 _submit_order 方法中提取的独立校验逻辑，
每个校验器返回 (passed: bool, reason: str) 元组.

设计原则
--------
- **纯函数**：校验器不修改任何外部状态，仅根据输入返回校验结果（validate_* 系列）
- **客户端适配函数**：少量需要访问 client 状态的校验（is_price_cache_stale /
  validate_client_slippage / validate_client_order_price），以 client 为首参
- **独立可测**：每个校验器可单独编写单元测试，无需 mock 整个 ExecutionClient
- **统一签名**：所有纯校验器返回 ``tuple[bool, str]``，通过返回 (True, "")，
  不通过返回 (False, "reason")
- **无副作用**：纯校验器不写日志、不发事件、不修改状态（极少数 B2/R4-3 分支打 WARNING 日志，不改变返回语义）；调用方决定如何处理失败

R-33 合并 (2026-05-10): price_gate.py 的 3 个 client-aware 函数并入本模块，
消除薄 wrapper 文件层.

与 execution.py 的关系
---------------------
execution.py 的 _submit_order 方法原本内联了所有校验逻辑（约 360 行），
导致方法过长且难以独立测试.提取后：

1. execution.py 调用校验器获取 (passed, reason)
2. 若 passed=False，execution.py 负责生成 order_rejected 事件和日志
3. 校验器本身不依赖 NautilusTrader 类型，便于在非 NT 环境复用

F-02 收敛 (2026-05-08)
-----------------------
权威风控编排入口为 ``risk_pipeline.RiskPipeline.evaluate(ctx)``（便捷入口
``risk_pipeline.pre_trade_risk_check(client, ...)``）。pipeline 内由闭包直调
guard 本体，本模块的六包装（validate_daily_loss / validate_position_guard /
validate_net_exposure / validate_fat_finger / validate_compliance_limits /
validate_liquidity_risk / validate_risk_rules）保留为公共 API / 测试面，
与闭包构成漂移面（对照表见 huaxin_risk_round3_sediment 审计台账）。
validate_circuit_breaker 不在 pipeline 内（由 _submit_order Phase 0 单独处理）。

pipeline 注册顺序（risk_pipeline.build_default_risk_pipeline）：
1. Quantity → 2. Tradable → 3. Price → 4. MarketSlippage → 5. LimitBoard →
6. SelfTrade → 7. ClientOrderId → 8. Connection → 9. TradingSession →
10. FatFingerGuard → 11. EnginePositionGuard → 12. DailyLossGuard →
13. NetExposureGuard → 14. ComplianceLimits → 15. [LiquidityRiskMonitor] →
16. RiskRules → 17. SectorExposureGuard → 18. InvestmentRestrictions →
19. RestrictedList
"""

from __future__ import annotations

import logging
import re
from math import isfinite
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.risk.compliance_limits import ComplianceLimitManager
    from my_trader_pkg.risk.daily_loss_guard import DailyLossGuard
    from my_trader_pkg.risk.engine_position_guard import EnginePositionGuard
    from my_trader_pkg.risk.fat_finger_guard import FatFingerGuard
    from my_trader_pkg.risk.liquidity_risk_monitor import LiquidityRiskMonitor
    from nautilus_trader.model import InstrumentId
    from nautilus_trader.model import Quantity
    from typing import Any as Order
    from my_trader_pkg.risk.net_exposure_guard import NetExposureGuard
    from my_trader_pkg.risk.risk_rule_engine import RiskRuleContext, RiskRuleEngine

    from my_trader_pkg.adapters.common.circuit_breaker import CircuitBreaker

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.quote_utils import is_valid_price
from my_trader_pkg.market.trading_session import (
    SessionPhase,
    can_cancel_now,
    can_submit_now,
    current_phase,
    is_trading_day,
)

from my_trader_pkg.adapters.common import extract_order_type_str as _extract_order_type_str
from my_trader_pkg.adapters.common.constants import is_market_order_type

# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: risk.guard_strict_mode).
from my_trader_pkg.configs import get_config as _get_config

logger = logging.getLogger(__name__)

# 与 execution.py 中的常量保持一致
_MAX_CLIENT_ORDER_ID_LENGTH = 64
_CLIENT_ORDER_ID_PATTERN = re.compile(r"^[a-zA-Z0-9_-]+$")

# strict mode: 默认 ON —— 任一关键 guard import 失败即启动期 ``RuntimeError``；
# dev/test 环境可通过 ``MT_RISK_GUARD_STRICT_MODE=0`` 关闭.
# 生产部署脚本应显式 export MT_RISK_GUARD_STRICT_MODE=1 作为双重保障.
# L3 复发防护 (2026-07-25): 禁止 import 期 ``get_bool`` 固化 —— load_all 缓存
# 导致运行期 env 变更 (MT_RISK_GUARD_STRICT_MODE / MT_RISK_PRICE_GUARD_STRICT_MODE)
# 不生效; 改走 ``_guard_strict_mode()`` / ``_price_guard_strict_mode()``
# → ``ConfigManager.get_bool_live`` 在校验路径重读 env (与 risk_pipeline
# ``_pipeline_strict_mode`` 同形).
# P3-02 (2026-05-12): 价格风控 quote/bid/ask/mid 缺失 fail-close.
# 默认 ON. 关 (0) 时退化到旧的 silent fail-open，仅供 dry-run/dev.
# 分级语义见 architecture_decisions.md P3-01 硬性约束 #8：
#   B1（市价单 quote 强依赖）: validate_market_slippage / validate_limit_board
#                              的 quote/bid/ask/mid 缺失 → strict ON 时拒单
#   B2（限价单元数据补充）  : validate_price 限价单 upper/lower=None →
#                              即使 strict ON 也仅打 WARNING 后放行（避免破坏
#                              开盘前预埋 / 新股 / 盘后挂单等正常业务）.
# 日志从 import-time 移到首次校验时一次性输出，避免 reload / 重复 import 噪音。
_STRICT_MODES_LOGGED = False


def _guard_strict_mode() -> bool:
    """运行期读取 risk.guard_strict_mode (MT_RISK_GUARD_STRICT_MODE)."""
    return _get_config().get_bool_live("risk.guard_strict_mode", True)


def _price_guard_strict_mode() -> bool:
    """运行期读取 risk.price_guard_strict_mode (MT_RISK_PRICE_GUARD_STRICT_MODE)."""
    return _get_config().get_bool_live("risk.price_guard_strict_mode", True)


def _log_strict_modes_once() -> None:
    global _STRICT_MODES_LOGGED
    if _STRICT_MODES_LOGGED:
        return
    _STRICT_MODES_LOGGED = True
    guard_strict = _guard_strict_mode()
    price_strict = _price_guard_strict_mode()
    logger.info(
        "[validator] MT_RISK_GUARD_STRICT_MODE=%s (fail-closed=%s) — guard 未注入时%s直接拒单",
        "1" if guard_strict else "0",
        guard_strict,
        "" if guard_strict else "仅警告不",
    )
    logger.info(
        "[validator] MT_RISK_PRICE_GUARD_STRICT_MODE=%s (fail-closed=%s) — "
        "市价单 quote 缺失时%s拒单；限价单涨跌停元数据缺失始终 WARNING + 放行",
        "1" if price_strict else "0",
        price_strict,
        "" if price_strict else "不",
    )


def _missing_price_data(field_name: str, instrument_hint: str = "") -> tuple[bool, str]:
    """B1 helper：市价单 quote/bid/ask/mid 缺失时的统一处理.

    strict (默认) → 拒单 + critical 日志 + reason；
    非 strict → 放行 + warning 日志（不再 silent）.
    """
    where = f" instrument={instrument_hint}" if instrument_hint else ""
    _log_strict_modes_once()
    if _price_guard_strict_mode():
        reason = (
            f"价格风控 {field_name} 缺失，拒单（fail-close，MT_RISK_PRICE_GUARD_STRICT_MODE=1）"
        )
        logger.critical("[price_guard] %s%s", reason, where)
        return False, reason
    logger.warning(
        "[price_guard] %s 缺失，MT_RISK_PRICE_GUARD_STRICT_MODE=0 软放过%s；生产环境应 strict=1（默认）",
        field_name,
        where,
    )
    return True, ""


def _missing_guard(guard_name: str) -> tuple[bool, str]:
    """N-04：guard 未注入的统一处理.

    生产模式 fail-closed；非生产模式 logger.critical 软放过.

    L-05 修复（2026-05-08）：软放过路径日志级别从 ``warning`` 提级到 ``critical``.
    旧实现 warning 容易被 INFO/WARN 日志洪流淹没，运维难以察觉风控失效；
    critical 强制走告警通道（PagerDuty / Slack 等），保证 strict=0 异常状态被立即捕获.
    """
    _log_strict_modes_once()
    if not _guard_strict_mode():
        logger.critical(
            "[L-05] guard %r 未注入，MT_RISK_GUARD_STRICT_MODE=0（显式关闭）软放过；"
            "生产环境必须 strict=1，当前风控形同虚设",
            guard_name,
        )
        return True, ""
    logger.critical(
        "[validator] guard %r 未注入，strict 模式 fail-closed 拒单 (N-04)",
        guard_name,
    )
    return False, f"{guard_name} 未注入，安全拒单（fail-closed, N-04）"


def validate_circuit_breaker(circuit_breaker: CircuitBreaker | None) -> tuple[bool, str]:
    """熔断器检查.

    HX-RISK-09（2026-08-16 文案纠偏）：熔断器 OPEN 时拒绝；HALF_OPEN 时
    ``try_acquire()`` 在试探配额内放行（非一刀切拒绝）.
    本函数内部执行 try_acquire；调用方已在 Phase 0 获取过配额的路径须走 skip_circuit_breaker（risk_pipeline.pre_trade_risk_check）以避 HX-RISK-02 双扣.

    Parameters
    ----------
    circuit_breaker : CircuitBreaker
        具备 ``try_acquire()`` 和 ``state`` 属性的熔断器实例.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示被拦截.

    Examples
    --------
    >>> from circuit_breaker import CircuitBreaker
    >>> cb = CircuitBreaker()
    >>> validate_circuit_breaker(cb)
    (True, '')
    """
    if circuit_breaker is None:
        return _missing_guard("circuit_breaker")
    if not circuit_breaker.try_acquire():
        return False, f"熔断器开启(state={circuit_breaker.state})，拒绝下单"
    return True, ""


def validate_daily_loss(
    daily_loss_guard: DailyLossGuard | None,
    instrument_id: str,
    side: str,
    quantity: int,
    price: float | None = None,
) -> tuple[bool, str]:
    """日内亏损硬限制检查.

    当日累计亏损达到上限后，所有新开仓/加仓被拒绝.

    S-13 修复（2026-05）：新增 ``price`` 参数以启用 worst_loss 前向预判.
    缺省时退回 budget 二元判定（向后兼容）.

    Parameters
    ----------
    daily_loss_guard : DailyLossGuard | None
        日内亏损守卫实例，需具备 ``check_can_trade()`` 方法.
        为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码，如 "600519.SH".
    side : str
        买卖方向，"BUY" 或 "SELL".
    quantity : int
        订单数量，用于前向预判 TOCTOU 防护.
    price : Decimal | float | None
        订单价格，与 ``instrument_id``/``side`` 配合做 worst_loss 估算.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示被拦截.

    """
    if daily_loss_guard is None:
        return _missing_guard("daily_loss_guard")
    allowed, reason = daily_loss_guard.check_can_trade(
        quantity,
        instrument_id=instrument_id,
        side=side,
        price=price,
    )
    if not allowed:
        return False, reason
    return True, ""


def validate_position_guard(
    position_guard: EnginePositionGuard | None,
    instrument_id: str,
    side: str,
    quantity: int,
) -> tuple[bool, str]:
    """仓位硬限制检查.

    Engine 级跨策略总仓位上限，在 ExecutionClient 层强制执行.

    Parameters
    ----------
    position_guard : EnginePositionGuard | None
        仓位守卫实例，需具备 ``check_can_open(instrument_id, side, qty)`` 方法.
        为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码，如 "600519.SH".
    side : str
        买卖方向，"BUY" 或 "SELL".
    quantity : int
        订单数量.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示被拦截.

    """
    if position_guard is None:
        return _missing_guard("position_guard")
    allowed, reason = position_guard.check_can_open(instrument_id, side, quantity)
    if not allowed:
        return False, reason
    return True, ""


def validate_net_exposure(
    net_exposure_guard: NetExposureGuard | None,
    instrument_id: str,
    side: str,
    quantity: int,
    price: float | None = None,
) -> tuple[bool, str]:
    """组合层净敞口 / 总敞口 / 最大回撤 / 行业集中度硬限制检查.

    与 ``validate_position_guard`` 的区别：
    - position_guard 是 Engine 级"单标的仓位上限"
    - net_exposure_guard 是组合级"净敞口 / 总敞口 / 回撤 / 行业集中度"

    Parameters
    ----------
    net_exposure_guard : NetExposureGuard | None
        组合风控守卫实例，需具备 ``check_can_trade(instrument_id, side, qty, price)`` 方法.
        为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码，如 "600519.SH".
    side : str
        买卖方向，"BUY" 或 "SELL".
    quantity : int
        订单数量.
    price : Decimal | float | None
        订单价格；None 时由 guard 内部从 MarketDataView 取.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示被拦截.
    """
    if net_exposure_guard is None:
        return _missing_guard("net_exposure_guard")
    allowed, reason = net_exposure_guard.check_can_trade(instrument_id, side, quantity, price)  # type: ignore[arg-type]
    if not allowed:
        return False, reason
    return True, ""


def validate_client_order_id(client_order_id: object) -> tuple[bool, str]:
    """ClientOrderId 格式校验.

    校验规则：
    - 非空字符串
    - 长度不超过 64 字符
    - 仅允许字母、数字、下划线、连字符

    Parameters
    ----------
    client_order_id : object
        客户端订单 ID —— 入口为 RiskOrderContext 原值 (Any), 类型判定
        由本函数 isinstance 前置守卫完成 (BUG-HX-204), 注解按运行时现实放宽.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示格式非法.

    Examples
    --------
    >>> validate_client_order_id("order-123_abc")
    (True, '')
    >>> validate_client_order_id("")
    (False, 'ClientOrderId 超长或含非法字符(len=0)')
    >>> validate_client_order_id("a" * 65)
    (False, 'ClientOrderId 超长或含非法字符(len=65)')
    >>> validate_client_order_id("bad@id")
    (False, 'ClientOrderId 超长或含非法字符(len=6)')
    """
    # BUG-HX-204（2026-08-17 第三轮审计）：None/非 str 经 str() 强转后
    # 会以 "None"/"123" 匹配白名单正则静默放行，显式拒绝.
    if not isinstance(client_order_id, str):
        return False, f"ClientOrderId 必须为字符串，当前类型={type(client_order_id).__name__}"
    coid_str = client_order_id
    if (
        len(coid_str) == 0
        or len(coid_str) > _MAX_CLIENT_ORDER_ID_LENGTH
        or not _CLIENT_ORDER_ID_PATTERN.fullmatch(coid_str)
    ):
        return False, f"ClientOrderId 超长或含非法字符(len={len(coid_str)})"
    return True, ""


def validate_quantity(quantity: Quantity | float | None) -> tuple[bool, str]:
    """订单数量校验.

    D-04 收敛（2026-05-10）：precision / min_quantity / max_quantity /
    effective_quantity 已委托 NT RiskEngine（``_check_order_quantity`` +
    ``_check_orders_risk_for_account``）.
    但当前 HxRiskEngineConfig 未配置 min_quantity，NT 不会拒绝零/负数数量；
    因此本函数保留最基本的 ``quantity > 0`` 守护，作为 defense-in-depth.

    Parameters
    ----------
    quantity : Quantity | float | int | None
        订单数量.

    Returns
    -------
    tuple[bool, str]
        (True, "") 通过；(False, reason) 拒绝.
    """
    if quantity is None:
        return False, "quantity 为 None"
    try:
        # HX-RISK-10b：三态归一（与原 pipeline 闭包同形，收敛为单源）——
        # as_double 为 bound method 则调用、为普通属性则直用、缺失则对本体 float()
        raw = getattr(quantity, "as_double", quantity)
        val = float(raw() if callable(raw) else raw)
    except (TypeError, ValueError):
        # HX-RISK-05/BUG-HX-205（2026-08-17 第三轮审计）：非数值字符串
        # 按模块契约返回 (False, reason)，不再抛 ValueError 冒泡.
        try:
            val = float(quantity)
        except (TypeError, ValueError):
            return False, f"数量必须为数值，当前 {quantity!r}"
    # HX-RISK-04（2026-08-16 预审）：NaN 对 `val <= 0` 恒 False 会被放行，
    # 下游 int(quantity) 崩成「评估异常」拒因含糊 —— 此处显式拒绝非有限值.
    if not isfinite(val):
        return False, f"数量必须为有限正数，当前 {val}"
    if val <= 0:
        return False, f"数量必须 > 0，当前 {val}"
    return True, ""


def validate_self_trade(
    pending_count: int,
    max_pending: int,
    instrument_id: str,
    cross_pending_count: int = 0,
    max_cross_pending: int = 5,
    *,
    side: str = "",
    order_price: float | None = None,
    opposite_pending_orders: list | None = None,
    max_price_cross_iterations: int = 200,
) -> tuple[bool, str]:
    """自成交防护检查.

    G-08 修复（2026-05）：识别"价交叉"型自成交.

    旧实现仅做"同向 pending 计数上限"，无法识别 CSRC 真正禁止的自成交模式：
    买价 ≥ 反向卖价（同账户），即同账户挂出的 BUY/SELL 订单价格交叉，
    柜台撮合即构成自成交.

    新逻辑：
    1. **同策略同向计数** + **跨策略同向计数**（旧逻辑保留）
    2. **价交叉检查**（新增）：若提供 ``side`` + ``order_price`` + ``opposite_pending_orders``：
       - 当前 BUY 价 ≥ 任意活跃 SELL 价  → 拒绝
       - 当前 SELL 价 ≤ 任意活跃 BUY 价  → 拒绝

    Parameters
    ----------
    pending_count : int
        当前同策略同标的同方向的未决订单数.
    max_pending : int
        同策略允许的最大未决订单数（环境变量 ``MT_EXECUTION_MAX_SELF_TRADE_PENDING``，默认 3）.
    instrument_id : str
        标的代码，用于错误信息.
    cross_pending_count : int
        跨策略同标的同方向的未决订单总数（可选，默认 0 即不检查）.
    max_cross_pending : int
        跨策略允许的最大未决订单数（环境变量 ``MT_EXECUTION_MAX_CROSS_SELF_TRADE_PENDING``，默认 5）.
    side : str
        当前订单方向（``BUY`` 或 ``SELL``），用于价交叉检查.
    order_price : float or None
        当前订单价格，为 None 时跳过价交叉检查.
    opposite_pending_orders : list or None
        反向未决订单列表，为 None 或空列表时跳过价交叉检查.
    max_price_cross_iterations : int
        价交叉检查的最大迭代次数（默认 200），防御反向订单列表过大的性能风险；
        超过上限时截断检查（视为无价交叉，不阻塞下单）.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示可能自成交.

    Examples
    --------
    >>> validate_self_trade(2, 3, "600519.SH")
    (True, '')
    >>> validate_self_trade(4, 3, "600519.SH")
    (False, '自成交防护: 同策略同标的同方向未决订单数(4)超过上限(3)')
    >>> validate_self_trade(2, 3, "600519.SH", cross_pending_count=6, max_cross_pending=5)
    (False, '跨策略自成交防护: 跨策略同标的同方向未决订单总数(6)超过上限(5)')
    """
    if pending_count > max_pending:
        return False, (
            f"自成交防护: 同策略同标的同方向未决订单数({pending_count})超过上限({max_pending})"
        )
    if cross_pending_count > max_cross_pending:
        return False, (
            f"跨策略自成交防护: 跨策略同标的同方向未决订单总数({cross_pending_count})"
            f"超过上限({max_cross_pending})"
        )
    # G-08：价交叉自成交识别
    if side and order_price is not None and opposite_pending_orders:
        side_up = str(side).upper().rsplit(".", 1)[-1]
        try:
            px = float(order_price)
        except (TypeError, ValueError):
            px = 0.0
        if px > 0:
            _iter = 0
            for opp in opposite_pending_orders:
                _iter += 1
                if _iter > max_price_cross_iterations:
                    break
                try:
                    opp_px = (
                        float(opp.get("price", 0))
                        if isinstance(opp, dict)
                        else float(getattr(opp, "price", 0))
                    )
                    opp_side = (
                        (opp.get("side", "") if isinstance(opp, dict) else getattr(opp, "side", ""))
                        .upper()
                        .rsplit(".", 1)[-1]
                    )
                except Exception:
                    logger.debug(
                        "自成交价交叉检查跳过不可解析挂单: instrument=%r",
                        instrument_id,
                        exc_info=True,
                    )
                    continue
                if opp_px <= 0:
                    continue
                # BUY ≥ 任意 SELL → 自成交
                if side_up == "BUY" and opp_side == "SELL" and px >= opp_px:
                    return False, (
                        f"自成交防护(价交叉): 本单 BUY@{px} ≥ 已挂 SELL@{opp_px}, "
                        f"instrument={instrument_id}"
                    )
                # SELL ≤ 任意 BUY → 自成交
                if side_up == "SELL" and opp_side == "BUY" and px <= opp_px:
                    return False, (
                        f"自成交防护(价交叉): 本单 SELL@{px} ≤ 已挂 BUY@{opp_px}, "
                        f"instrument={instrument_id}"
                    )
    # P1H-014 修复：市价单的 fail-close 自成交防护.
    # 市价单无限价（order_price 为 None），上面 G-08 价交叉检查需要价格、对市价单整段
    # 跳过 → 同账户挂有反向限价单时市价单可直触自成交（市价单按对手价即时成交，对手价
    # 可能正是同账户的反向挂单；TORA 柜台不在客户端层拦 IBO 内部撮合）。市价单无法做
    # 价交叉判定，故 fail-close：存在任一**反向**活跃挂单即拒该市价单（自成交是 CSRC
    # 监管红线，宁可拒单；可能偶尔拒掉"其实不会自成交"的市价单，属有意权衡）。
    if side and order_price is None and opposite_pending_orders:
        side_up = str(side).upper().rsplit(".", 1)[-1]
        want_opp = "SELL" if side_up == "BUY" else "BUY" if side_up == "SELL" else ""
        if want_opp:
            _iter = 0
            for opp in opposite_pending_orders:
                _iter += 1
                if _iter > max_price_cross_iterations:
                    break
                try:
                    opp_side = (
                        (opp.get("side", "") if isinstance(opp, dict) else getattr(opp, "side", ""))
                        .upper()
                        .rsplit(".", 1)[-1]
                    )
                except Exception:
                    logger.debug(
                        "市价 fail-close 检查跳过不可解析挂单: instrument=%r",
                        instrument_id,
                        exc_info=True,
                    )
                    continue
                if opp_side == want_opp:
                    return False, (
                        f"自成交防护(市价单 fail-close): 本单 {side_up} 市价单存在同账户"
                        f"反向活跃挂单({opp_side})，市价单按对手价即时成交、无法做价交叉判定，"
                        f"拒单, instrument={instrument_id}"
                    )
    return True, ""


def validate_connection(connected: bool) -> tuple[bool, str]:
    """连接状态检查.

    确保与华鑫柜台的连接处于活跃状态，未连接时拒绝下单.

    Parameters
    ----------
    connected : bool
        当前连接状态，True 表示已连接.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示已连接，(False, reason) 表示未连接.

    Examples
    --------
    >>> validate_connection(True)
    (True, '')
    >>> validate_connection(False)
    (False, '未连接到华鑫柜台')
    """
    if not connected:
        return False, "未连接到华鑫柜台"
    return True, ""


def validate_trading_session() -> tuple[bool, str]:
    """交易时段校验：检查当前是否处于可下单的交易时段.

    依赖 trading_session 模块判断当前交易阶段，在非交易时段
    （如休市、中午休市、盘前/盘后）拦截订单.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示当前可以下单，
        (False, reason) 表示当前不可下单及原因.
    """
    phase = current_phase()
    # 日期闸(NFR-03 修复): current_phase/can_submit_now 仅按 time-of-day, 不看日期
    # (周六 10:00 仍判 continuous→可下单), 非交易日(周末/节假日)此前 fail-open 仅靠
    # 券商兜底。叠加交易日历判定, 非交易日直接拒单; 日历不可用则降级为不阻断(见
    # is_trading_day docstring), 绝不比现状更松。
    if not is_trading_day():
        return False, "非交易日不可下单（周末/节假日，含调休）"
    if not can_submit_now():
        return False, f"当前交易时段不可下单: {phase.value}"
    return True, ""


def validate_cancel_session() -> tuple[bool, str]:
    """撤单时段校验：检查当前是否处于可撤单的交易时段.

    禁撤窗口（债-25，2026-09-14，权威=trading_session.can_cancel_now，本函数薄委托）：
    9:20-9:25（开盘集合竞价冻结）/ 9:25-9:30（开盘集合竞价撮合）/ 14:57-15:00
    （沪深收盘集合竞价，只接申报不受理撤单）。旧 docstring 只写 9:20-9:25 系
    陈旧口径（AC-06 文档修正；#5545 SUSPECT#3 交接项核实=主链已闭环）。

    BUG-XTC-402（XTC 一轮，2026-08-18）：补交易日日期闸 —— 下单路径有
    ``is_trading_day()`` 闸（NFR-03）而撤单路径只查 time-of-day，周六
    10:00 phase 判 CONTINUOUS → 可撤。非交易日撤单请求应与下单同口径
    拒绝；日历不可用降级不阻断（fail-open 同 ``is_trading_day``
    docstring 语义，绝不比现状更严）。

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示当前可以撤单，
        (False, reason) 表示当前不可撤单及原因.
    """
    if not is_trading_day():
        return False, "非交易日不可撤单（周末/节假日，含调休）"
    if not can_cancel_now():
        phase = current_phase()
        detail = (
            "集合竞价不可撤单时段"
            if phase == SessionPhase.OPEN_FREEZE
            else f"当前交易阶段不可撤单: {phase.value}"
        )
        return False, detail
    return True, ""


def validate_price(
    order_price: float | None,
    quote: Any,
    upper_limit: float | None,
    lower_limit: float | None,
    order_type: str,
    side: str = "",
) -> tuple[bool, str]:
    """价格校验（涨跌停）.

    校验订单价格是否在涨跌停范围内.市价单和限价单有不同的校验逻辑：

    - **市价单** (MARKET/MOC/MOO)：检查行情数据可用性、ask/bid 价格合法性、
      是否已触及涨跌停板
    - **限价单**：检查订单价格是否在 [lower_limit, upper_limit] 范围内

    Parameters
    ----------
    order_price : float | None
        订单价格.市价单可为 None.
    quote : object | None
        行情数据对象，需具备 bid_price, ask_price, upper_limit, lower_limit 属性.
        市价单：为 None 时 fail-close（拒绝订单）.
        限价单：为 None 且 upper_limit/lower_limit 均为 None 时 fail-close；
                若调用方手动提供了 limits，仍走正常校验路径.
    upper_limit : float | None
        涨停价.从 quote.upper_limit 传入.
        市价单：缺失时跳过该方向封板校验并 WARNING 放行（对手价单边缺失的
                一字板场景，测试钉死语义；AC-06 补留痕），非 fail-close.
        限价单：单独缺失时 strict 模式 WARNING 放行（B2，为开盘前预埋等场景保留）；
                与 quote=None 同时缺失时 fail-close.
    lower_limit : float | None
        跌停价.从 quote.lower_limit 传入. 语义同 upper_limit.
    order_type : str
        订单类型，如 "LIMIT", "MARKET", "MOC", "MOO".

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示价格非法.

    Examples
    --------
    >>> class Q:
    ...     bid_price = 10.0
    ...     ask_price = 10.1
    ...     upper_limit = 11.0
    ...     lower_limit = 9.0
    >>> validate_price(10.5, Q(), 11.0, 9.0, "LIMIT")
    (True, '')
    >>> validate_price(12.0, Q(), 11.0, 9.0, "LIMIT")
    (False, '订单价格超过涨停板: 12.0 > 11.0')
    """
    # AC-05（本审计 2026-09-15）：市价分类单源化 —— 旧字面量元组缺 MARKET_TO_LIMIT
    # （华鑫 A 股五档剩转限核心类型，ipc/strategy_protocol 已支持），与权威
    # constants.is_market_order_type（F-04）漂移：五档市价语义单被按限价分支
    # 误因拒单（order_price=None →「订单价格为 None」）或静默跳过市价侧检查。
    is_market_order = is_market_order_type(order_type)

    if is_market_order:
        # 市价单：不需要 order_price，但需要行情数据
        if quote is None:
            return False, "市价单未找到标的行情数据，拒绝订单（fail-close）"

        # 检查 ask/bid 合法性（市价单依赖对手价成交）
        ask_price = getattr(quote, "ask_price", None)
        bid_price = getattr(quote, "bid_price", None)

        # G-09 修复（2026-05）：市价单按 side 区分检查方向，避免对反向交易过严.
        # 旧实现 BUY/SELL 均执行 ask 涨停 + bid 跌停校验，
        # 例如 SELL 市价单也会因 ask>=upper_limit 被拒——但 SELL 不依赖 ask，
        # 只关心 bid。
        # 新策略：side 缺省时退回旧严格检查（fail-close），明确 side 时只查相关方向。
        side_upper = (side or "").upper().rsplit(".", 1)[-1]
        # BUG-HX-203（2026-08-17 第三轮审计）：数值 side 映射方向 —— 旧实现
        # 对 "1"/"2" 既不查 BUY 也不查 SELL（双向跳过，fail-open）。
        side_upper = {"1": "BUY", "2": "SELL"}.get(side_upper, side_upper)

        # 买入方向：依赖对手 ask，校验 ask 合法 + 未触涨停板 (A-03: 委托 is_valid_price)
        if side_upper in ("", "BUY") and ask_price is not None and upper_limit is not None:
            if not is_valid_price(ask_price):
                return False, f"市价买入拒绝：ask_price异常({ask_price})"
            if not is_valid_price(upper_limit):
                return False, f"市价买入拒绝：涨停价无效({upper_limit})，fail-close"
            if ask_price >= upper_limit:
                return False, (
                    f"市价买入拒绝：标的已涨停或超涨停 ask={ask_price} upper_limit={upper_limit}"
                )

        # 卖出方向：依赖对手 bid，校验 bid 合法 + 未触跌停板 (A-03: 委托 is_valid_price)
        if side_upper in ("", "SELL") and bid_price is not None and lower_limit is not None:
            if not is_valid_price(bid_price):
                return False, f"市价卖出拒绝：bid_price异常({bid_price})"
            if not is_valid_price(lower_limit):
                return False, f"市价卖出拒绝：跌停价无效({lower_limit})，fail-close"
            if bid_price <= lower_limit:
                return False, (
                    f"市价卖出拒绝：标的已跌停或跌破跌停 bid={bid_price} lower_limit={lower_limit}"
                )

        # AC-06（本审计 2026-09-15）：「对手价/涨跌停缺失静默跳过」是测试钉死语义
        # （test_order_validators_branches 四个 _skipped 用例），但对齐限价分支 B2
        # 补 WARNING 留痕——默认配置下（max_slippage/spread_bps=0 禁用）滑点闸恒
        # 早退，此处是「quote 在但对手价单边缺」（如涨停一字无卖盘）的唯一观测点。
        if side_upper in ("", "BUY") and (ask_price is None or upper_limit is None):
            logger.warning(
                "[price_guard] 市价买入行情字段缺失(ask=%s upper=%s) 跳过封板校验放行；side=%s",
                ask_price,
                upper_limit,
                side,
            )
        if side_upper in ("", "SELL") and (bid_price is None or lower_limit is None):
            logger.warning(
                "[price_guard] 市价卖出行情字段缺失(bid=%s lower=%s) 跳过封板校验放行；side=%s",
                bid_price,
                lower_limit,
                side,
            )
        return True, ""

    # 限价单：必须有订单价格
    if order_price is None:
        return False, "订单价格为 None，无法校验"

    price = float(order_price)
    # 保留 is_valid_price 作为防御纵深（NaN/Inf/<=0），提供比 NT Price 构造
    # 更清晰的错误信息
    if not is_valid_price(price):
        return False, f"订单价格非法（<=0/NaN/Inf）: {price}"

    # 动态审计 2026-06-21 修复：quote=None 且 limits 全缺失时限价单 fail-closed.
    # 旧实现 B2 在 strict 模式下仅打 WARNING 但放行，导致 MarketDataView
    # 不可用时涨跌停校验被完全跳过（fail-open），任何价格都能通过。
    # 市价单在相同场景下正确地 fail-close 拒绝了，限价单应保持一致语义。
    # 仅当 quote=None 且 upper_limit/lower_limit 均为 None 时才 fail-closed，
    # 若调用方手动提供了 limits（如测试桩），仍走正常校验路径。
    if quote is None and upper_limit is None and lower_limit is None and _price_guard_strict_mode():
        return False, "限价单无行情数据且无涨跌停价格，拒绝订单（fail-close）"

    # 涨停价校验 (A-03: 委托 is_valid_price)
    if upper_limit is not None:
        if not is_valid_price(upper_limit):
            return False, f"涨停价无效 ({upper_limit})，拒绝订单（fail-close）"
        if price > upper_limit:
            return False, f"订单价格超过涨停板: {price} > {upper_limit}"
    elif _price_guard_strict_mode():
        # B2: strict 模式下 upper_limit 缺失打 WARNING 但放行（开盘前预埋 / 新股 /
        # 盘后挂单等业务正常场景会触发；不一刀切拒单避免破坏业务，但留痕便于审计）.
        logger.warning(
            "[price_guard] 限价单涨停价缺失 (upper_limit=None) 跳过涨停校验放行；"
            "price=%s order_type=LIMIT side=%s",
            price,
            side,
        )

    # 跌停价校验 (A-03: 委托 is_valid_price)
    if lower_limit is not None:
        if not is_valid_price(lower_limit):
            return False, f"跌停价无效 ({lower_limit})，拒绝订单（fail-close）"
        if price < lower_limit:
            return False, f"订单价格低于跌停板: {price} < {lower_limit}"
    elif _price_guard_strict_mode():
        # B2: 同上.
        logger.warning(
            "[price_guard] 限价单跌停价缺失 (lower_limit=None) 跳过跌停校验放行；"
            "price=%s order_type=LIMIT side=%s",
            price,
            side,
        )

    return True, ""


def validate_market_slippage(
    order_side: str,
    quote: Any,
    max_slippage_bps: float,
    max_spread_bps: float,
) -> tuple[bool, str]:
    """市价单滑点校验.

    与 validate_price 是独立 concern：
    - validate_price 校验"价格本身的合法性"（NaN/Inf/涨跌停范围）
    - 本方法保护"成交时不会被低流动性扯到远离 mid"

    仅市价单需要（限价单用户已声明可接受价格）.

    阈值：
    - ``max_spread_bps``：bid/ask 价差上限（bps）
    - ``max_slippage_bps``：(side BUY: ask vs mid; side SELL: mid vs bid) 偏离上限（bps）

    P3-02 (2026-05-12): quote/bid/ask/mid 缺失改为受 ``MT_RISK_PRICE_GUARD_STRICT_MODE``
    控制（默认 ON 拒单）. 关闭时退化到旧的 silent fail-open（但带 WARNING
    日志），仅供 dry-run/dev 用.

    Parameters
    ----------
    order_side : str
        买卖方向，"BUY" 或 "SELL".
    quote : object | None
        行情数据对象，需具备 bid_price, ask_price 属性.
    max_slippage_bps : float
        最大允许滑点（bps），0 或负值表示不检查.
    max_spread_bps : float
        最大允许价差（bps），0 或负值表示不检查.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示滑点超限.

    Examples
    --------
    >>> class Q:
    ...     bid_price = 10.0
    ...     ask_price = 10.05
    >>> validate_market_slippage("BUY", Q(), 50.0, 200.0)
    (True, '')
    """
    # 用户显式 disable 检查（合法配置，不是 fail-open）
    if max_slippage_bps <= 0 and max_spread_bps <= 0:
        return True, ""

    # B1：quote 缺失 → strict ON 时拒单
    if quote is None:
        return _missing_price_data("quote (validate_market_slippage)")

    bid_price = getattr(quote, "bid_price", 0.0)
    ask_price = getattr(quote, "ask_price", 0.0)
    # quote.bid_price/ask_price 可能为 None（华鑫尚未推送对手价或缺一边）.
    # 旧实现 (None + ask_price) / 2.0 会 TypeError 把热路径打挂.
    if bid_price is None or ask_price is None:
        return _missing_price_data("bid/ask (validate_market_slippage)")
    try:
        bid_price = float(bid_price)
        ask_price = float(ask_price)
    except (TypeError, ValueError):
        return _missing_price_data("bid/ask non-numeric (validate_market_slippage)")
    mid_price = (bid_price + ask_price) / 2.0

    if not is_valid_price(mid_price):
        return _missing_price_data("mid_price NaN/Inf/<=0 (validate_market_slippage)")

    # 价差检查
    if max_spread_bps > 0:
        spread_bps = abs(ask_price - bid_price) / mid_price * 10000.0
        if spread_bps > max_spread_bps:
            return False, (
                f"市价单拒绝：买卖价差过大 spread={spread_bps:.1f}bps "
                f"(max={max_spread_bps:.1f}bps) "
                f"bid={bid_price} ask={ask_price}"
            )

    # 滑点检查
    if max_slippage_bps > 0 and order_side:
        side_str = order_side.upper()
        if side_str == "BUY":
            slippage_bps = (ask_price - mid_price) / mid_price * 10000.0
        else:
            slippage_bps = (mid_price - bid_price) / mid_price * 10000.0
        if slippage_bps > max_slippage_bps:
            return False, (
                f"市价单拒绝：滑点超限 slippage={slippage_bps:.1f}bps "
                f"(max={max_slippage_bps:.1f}bps) "
                f"side={side_str} mid={mid_price}"
            )

    return True, ""


def validate_limit_board(
    quote: Any,
    side: str,
    upper_limit: float | None,
    lower_limit: float | None,
) -> tuple[bool, str]:
    """涨跌停封板检查.

    当标的处于涨停封板时拒绝买入，处于跌停封板时拒绝卖出.
    这与 validate_price 中的涨跌停范围检查不同：
    - validate_price 检查"订单价格是否在涨跌停范围内"
    - 本方法检查"对手价是否已触及涨跌停板"（封板状态）

    Parameters
    ----------
    quote : object | None
        行情数据对象，需具备 bid_price, ask_price 属性.
    side : str
        买卖方向，"BUY" 或 "SELL".
    upper_limit : float | None
        涨停价.
    lower_limit : float | None
        跌停价.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示通过，(False, reason) 表示封板拒绝.

    Examples
    --------
    >>> class Q:
    ...     bid_price = 11.0
    ...     ask_price = 11.0
    >>> validate_limit_board(Q(), "BUY", 11.0, 9.0)
    (False, '涨停封板，拒绝买入: ask=11.0 >= upper_limit=11.0')
    """
    # B1：quote 缺失 → strict ON 时拒单（封板检查依赖对手价，无 quote 无法判定）
    if quote is None:
        return _missing_price_data("quote (validate_limit_board)")

    ask_price = getattr(quote, "ask_price", None)
    bid_price = getattr(quote, "bid_price", None)

    # BUG-HX-203（2026-08-17 第三轮审计）：side 归一 —— 旧精确比较对小写/
    # 数值 side 静默跳过封板检查（fail-open）。数值形态 ("1"/"2") 是
    # _check_epg 承认的合法输入，映射到方向；未知 side 保持既有跳过语义
    # （test_unknown_side_passes 契约）。
    side_upper = (side or "").upper().rsplit(".", 1)[-1]
    side_upper = {"1": "BUY", "2": "SELL"}.get(side_upper, side_upper)

    if side_upper == "BUY":
        if upper_limit is not None and ask_price is not None:
            if ask_price >= upper_limit:
                return False, (f"涨停封板，拒绝买入: ask={ask_price} >= upper_limit={upper_limit}")
        elif upper_limit is None:
            # R4-3 修复 (round4 audit): 涨停价缺失时跳过封板检查放行, 补 WARNING 对齐
            # validate_price 可观测性. 市价单的 validate_price 市价分支在 limit 缺失时
            # 同样静默跳过(不像限价分支会 WARN), 故此处补 WARNING 是覆盖市价单的盲区,
            # 让运维能看到"涨停封板保护本单未生效"(旧实现完全静默).
            logger.warning(
                "[limit_board] 买入跳过涨停封板检查: upper_limit 缺失(None), 无法判定是否封板; ask=%s",
                ask_price,
            )
    elif side_upper == "SELL":
        if lower_limit is not None and bid_price is not None:
            if bid_price <= lower_limit:
                return False, (f"跌停封板，拒绝卖出: bid={bid_price} <= lower_limit={lower_limit}")
        elif lower_limit is None:
            logger.warning(
                "[limit_board] 卖出跳过跌停封板检查: lower_limit 缺失(None), 无法判定是否封板; bid=%s",
                bid_price,
            )

    return True, ""


def validate_tradable(is_tradable: bool, instrument_id: str) -> tuple[bool, str]:
    """停牌检查.

    当标的处于停牌状态时拒绝下单.

    Parameters
    ----------
    is_tradable : bool
        标的是否可交易，True 表示可交易.
    instrument_id : str
        标的代码，用于错误信息.

    Returns
    -------
    tuple[bool, str]
        (True, "") 表示可交易，(False, reason) 表示停牌.

    Examples
    --------
    >>> validate_tradable(True, "600519.SH")
    (True, '')
    >>> validate_tradable(False, "600519.SH")
    (False, '标的 600519.SH 处于停牌状态')
    """
    if not is_tradable:
        return False, f"标的 {instrument_id} 处于停牌状态"
    return True, ""


def validate_fat_finger(
    fat_finger_guard: FatFingerGuard | None,
    instrument_id: str,
    quantity: int,
    price: float | None,
    nav: float | None = None,
) -> tuple[bool, str]:
    """Fat-finger 数量/名义金额异常检测.

    当订单数量显著偏离历史正常水平（如 > 10x 中位数）或名义金额超限时，
    触发防护拦截.

    Parameters
    ----------
    fat_finger_guard : FatFingerGuard | None
        为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码.
    quantity : int
        订单数量.
    price : float | None
        订单价格，用于名义金额/净值比例检查.
    nav : float | None
        当前净值，用于净值比例检查.

    Returns
    -------
    tuple[bool, str]
    """
    if fat_finger_guard is None:
        return _missing_guard("fat_finger_guard")
    if quantity <= 0:
        return True, ""
    ok, reason = fat_finger_guard.check(
        instrument_id, float(quantity), price=price, nav=nav
    ).to_tuple()
    if not ok:
        return False, f"Fat-finger 防护: {reason}"
    return True, ""


def validate_compliance_limits(
    compliance_manager: ComplianceLimitManager | None,
    instrument_id: str,
    market_value: float,
    total_value: float | None = None,
    *,
    industry: str = "",
    issuer: str = "",
    is_liquid: bool = True,
) -> tuple[bool, str]:
    """合规限额事前拦截检查.

    Parameters
    ----------
    compliance_manager : ComplianceLimitManager | None
        合规限额管理器实例；为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码.
    market_value : float
        本次开仓市值.
    total_value : float | None
        组合总市值，用于计算流动性比例.
    industry : str
        行业分类.
    issuer : str
        发行人.
    is_liquid : bool
        是否为高流动性资产.

    Returns
    -------
    tuple[bool, str]
    """
    if compliance_manager is None:
        return _missing_guard("compliance_manager")
    result = compliance_manager.check_can_open(
        instrument_id,
        market_value,
        total_value,
        industry=industry,
        issuer=issuer,
        is_liquid=is_liquid,
    )
    if not result.allowed:
        violations = result.details.get("violations", []) if result.details else []
        reasons = "; ".join(violations) if violations else result.reason
        return False, f"合规限额拦截: {reasons}"
    return True, ""


def validate_risk_rules(
    risk_engine: RiskRuleEngine | None,
    context: RiskRuleContext,
) -> tuple[bool, str]:
    """风控规则引擎事前检查.

    Parameters
    ----------
    risk_engine : RiskRuleEngine | None
        风控规则引擎实例；为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    context : RiskRuleContext
        风控上下文对象.

    Returns
    -------
    tuple[bool, str]
    """
    if risk_engine is None:
        return _missing_guard("risk_engine")
    result = risk_engine.evaluate(context)
    # R6-04（2026-09-21 第六轮缺口）：规则请求的自动处置（halt/emergency_stop）在此
    # 落地到权威执行器。决策层只记录请求，apply_remediation 是决策→执行桥；
    # fail-safe（内部吞执行器异常）。默认无规则配置这些动作时零行为变化。
    # getattr 防御：兼容不带处置字段的 result-like 对象（鸭子类型消费方）。
    if getattr(result, "halt_requested", False) or getattr(
        result, "emergency_stop_requested", False
    ):
        from my_trader_pkg.risk.risk_rule_engine import apply_remediation

        apply_remediation(result)
    if result.rejected:
        rules = "; ".join(result.triggered_rules)
        return False, f"规则引擎拦截: {rules}"
    return True, ""


def validate_liquidity_risk(
    liquidity_monitor: LiquidityRiskMonitor | None,
    instrument_id: str,
    market_value: float,
    total_value: float | None = None,
) -> tuple[bool, str]:
    """流动性风险事前检查.

    Parameters
    ----------
    liquidity_monitor : LiquidityRiskMonitor | None
        流动性风险监控器实例；为 None 时按 MT_RISK_GUARD_STRICT_MODE fail-closed 拒单（strict 默认开）.
    instrument_id : str
        标的代码.
    market_value : float
        本次开仓市值.
    total_value : float | None
        组合总市值，用于计算流动性比例.

    Returns
    -------
    tuple[bool, str]
    """
    if liquidity_monitor is None:
        return _missing_guard("liquidity_monitor")
    result = liquidity_monitor.check_can_open(instrument_id, market_value, total_value=total_value)
    if not result.allowed:
        reasons = "; ".join(result.violations)
        return False, f"流动性风险拦截: {reasons}"
    return True, ""


# ─────────────────────────────────────────────────────────────────────────────
# Client-aware 价格守门函数 (R-33 从 price_gate.py 合并, 2026-05-10)
# ─────────────────────────────────────────────────────────────────────────────


def is_price_cache_stale(
    client: Any,
    quote_ts: float | None,
    instrument_id: InstrumentId | None = None,
) -> bool:
    """检查行情缓存是否过期.

    取两个时间戳中**较旧**的一个驱动判定（fail-safe）:
      1. ``quote_ts``: 行情对象的 ``timestamp_ns / 1e9``（交易所原生时间戳）。
      2. ``client._quote_cache_timestamps[instrument_id]``: 本地"接收时刻"。

    任一字段陈旧即拒绝；这样既能兜住"交易所时间戳跳跃但本地刚收到"的
    边缘情形，也能兜住"本地缓存陈旧但 SDK 推了带过期时间戳的旧 tick"。

    返回 ``True`` 表示缓存已过期，应拒绝订单（fail-close）.
    """
    candidates: list[float] = []
    if quote_ts is not None:
        candidates.append(quote_ts)
    if instrument_id is not None:
        try:
            local_ts = client.get_quote_timestamp(instrument_id)
        except Exception:
            local_ts = None
        if local_ts is not None:
            candidates.append(local_ts)
    if not candidates:
        return False
    eff_ts = min(candidates)
    age = clock.wall_sec() - eff_ts
    return age > client._PRICE_PROTECTION_MAX_QUOTE_AGE


def validate_client_slippage(
    client: Any,
    order: Order,
) -> bool:
    """市价单的 spread / slippage 护栏（client-aware 版本）.

    从 price_gate.py 合并（R-33, 2026-05-10）. 仅市价单需要（限价单用户
    已声明可接受价格）. 返回 ``True`` 表示通过.

    阈值（来自 client 实例字段）：
    - ``client._max_spread_bps``：bid/ask 价差上限（bps）
    - ``client._max_slippage_bps``：（BUY: ask vs mid; SELL: mid vs bid）偏离上限（bps）

    HX-RISK-09（2026-08-16 文案纠偏）：缺行情 / bid/ask 缺失 / mid 非法时经
    :func:`validate_market_slippage` 受 ``MT_RISK_PRICE_GUARD_STRICT_MODE`` 控制
    （默认 ON → 拒绝返回 False）；仅显式关严格模式才放行。旧文案写的
    「缺行情时通过（fail-open）」是 P3-02 改造前的行为，已过时.
    """
    from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

    instrument_id = order.instrument_id
    quote = _get_mdv().get_rich_quote(instrument_id)

    side_str = str(order.side).upper() if order.side is not None else ""
    ok, reason = validate_market_slippage(
        side_str,
        quote,
        client._max_slippage_bps,
        client._max_spread_bps,
    )
    if not ok:
        client._slippage_reject_count += 1
        logger.error("%s: %s", reason, instrument_id)
        return False
    return True


def validate_client_order_price(
    client: Any,
    order: Order,
) -> bool:
    """订单价格合法性校验（client-aware 版本, 限价单 + 市价单统一入口）.

    从 price_gate.py 合并（R-33, 2026-05-10）.

    限价单：检查 price > 0 / 非 NaN/Inf / 在涨跌停范围内.
    市价单：检查行情存在 / 缓存未过期 / 标的未涨/跌停封死.

    所有路径在缺行情或时间戳过期时 **fail-close（返回 False）**.
    """
    instrument_id = order.instrument_id

    order_type_str = _extract_order_type_str(order) if hasattr(order, "order_type") else ""
    # AC-05：同 validate_price —— 市价分类单源 is_market_order_type（含 MARKET_TO_LIMIT）
    is_market_order = is_market_order_type(order_type_str)
    if is_market_order:
        order_qty = order.quantity
        if (
            order_qty is None
            or (hasattr(order_qty, "as_double") and order_qty.as_double() <= 0)
            or float(order_qty) <= 0
        ):
            logger.error(f"市价单数量非法: {instrument_id}")
            return False
        from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

        quote = _get_mdv().get_rich_quote(instrument_id)
        if not quote:
            logger.error(f"市价单未找到标的行情数据: {instrument_id}，拒绝订单（fail-close）")
            return False
        _quote_ts = quote.timestamp_ns / 1e9 if quote.timestamp_ns else None
        if is_price_cache_stale(client, _quote_ts, instrument_id):
            age = clock.wall_sec() - (_quote_ts or 0.0)
            logger.error(f"市价单行情数据过期({age:.1f}s): {instrument_id}，拒绝订单（fail-close）")
            return False
        side_str = str(order.side).upper() if order.side is not None else ""
        ok, reason = validate_price(
            order_price=None,
            quote=quote,
            upper_limit=getattr(quote, "upper_limit", None),
            lower_limit=getattr(quote, "lower_limit", None),
            order_type=order_type_str,
            side=side_str,
        )
        if not ok:
            logger.error(f"{reason}: {instrument_id}")
            return False
        return True

    if not hasattr(order, "price") or order.price is None:
        logger.error(f"订单价格为 None，无法校验: {instrument_id}")
        return False

    from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

    quote = _get_mdv().get_rich_quote(instrument_id)
    if not quote:
        logger.error(f"未找到标的行情数据: {instrument_id}，拒绝订单（fail-close）")
        return False
    _quote_ts = quote.timestamp_ns / 1e9 if quote.timestamp_ns else None
    if is_price_cache_stale(client, _quote_ts, instrument_id):
        age = clock.wall_sec() - (_quote_ts or 0.0)
        logger.error(f"限价单行情数据过期({age:.1f}s): {instrument_id}，拒绝订单（fail-close）")
        return False

    price = order.price.as_double() if hasattr(order.price, "as_double") else float(order.price)
    ok, reason = validate_price(
        order_price=price,
        quote=quote,
        upper_limit=getattr(quote, "upper_limit", None),
        lower_limit=getattr(quote, "lower_limit", None),
        order_type="LIMIT",
        side=str(order.side).upper() if order.side is not None else "",
    )
    if not ok:
        logger.error(f"{reason}: {instrument_id}")
        return False
    return True


# ---------------------------------------------------------------------------
# R5-11 (2026-09-20): 连续竞价价格笼子本地预检
# ---------------------------------------------------------------------------


def check_price_cage(
    price: float,
    side: str,
    bid: float | None,
    ask: float | None,
    *,
    ratio: float = 0.02,
    min_abs: float = 0.1,
) -> tuple[bool, str]:
    """连续竞价价格笼子预检（注册制统一口径：主板/科创/创业 2% 与 0.1 元孰高）.

    基准价：买入取即时最优卖价（ask），卖出取即时最优买价（bid）；
    笼子上/下限 = 基准 ± max(基准 × ratio, min_abs)。
    基准缺失/<=0 时无法判定 → (True, "") 放行并记 note（柜台/交易所兜底，
    不把预检变成新的 fail-close 源）。

    Parameters
    ----------
    price : float
        委托价（市价单由调用方换算后传入或不调用本函数）.
    side : str
        ``BUY`` / ``SELL``（大小写不敏感）.
    bid / ask : float | None
        即时买一/卖一价.

    Returns
    -------
    tuple[bool, str]
        (是否通过, 未通过原因).
    """
    side_u = (side or "").upper()
    base = ask if side_u == "BUY" else bid
    if base is None or base <= 0:
        return True, ""
    cage = max(base * ratio, min_abs)
    if side_u == "BUY" and price > base + cage:
        return (
            False,
            f"买入价 {price:.3f} 超笼子上限 {base + cage:.3f} (基准 {base:.3f} + {cage:.3f})",
        )
    if side_u == "SELL" and price < base - cage:
        return (
            False,
            f"卖出价 {price:.3f} 破笼子下限 {base - cage:.3f} (基准 {base:.3f} - {cage:.3f})",
        )
    return True, ""


__all__ = [
    "is_price_cache_stale",
    "validate_cancel_session",
    "validate_circuit_breaker",
    "validate_client_order_id",
    "validate_client_order_price",
    "validate_client_slippage",
    "validate_compliance_limits",
    "validate_connection",
    "validate_daily_loss",
    "validate_fat_finger",
    "validate_limit_board",
    "validate_liquidity_risk",
    "validate_market_slippage",
    "validate_net_exposure",
    "validate_position_guard",
    "validate_price",
    "validate_quantity",
    "validate_risk_rules",
    "validate_self_trade",
    "validate_tradable",
    "validate_trading_session",
    # F-03 收敛 (2026-05-08): RiskCheckConfig / RISK_CHECK_CONFIG_* / run_risk_check_chain
    # / run_all_validators 已从本文件移除。RiskCheckConfig 及三预设 2026-08-17 起整体移除
    # （生产零消费方，风控聚合唯一入口为 RiskPipeline.evaluate）。
]
