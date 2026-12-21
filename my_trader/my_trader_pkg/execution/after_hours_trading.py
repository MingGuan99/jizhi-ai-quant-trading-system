"""盘后固定价格交易模块

支持 A 股科创板/创业板盘后固定价格交易：
  - 交易时间：15:05 ~ 15:30
  - 成交价 = 当日收盘价（限价申报，按时间优先逐笔连续撮合）
  - 买入限价不得低于收盘价、卖出限价不得高于收盘价（违反则申报无效，
    BUG-J2-3 修复：上交所《科创板股票盘后固定价格交易指引》第六条 /
    深交所《创业板股票盘后定价交易细则》）
  - 科创板单笔申报不低于 200 股、超过部分可按 1 股递增，创业板为 100 股
    整数倍（BUG-J2-6 / BUG-J2-6R）

核心功能：
  - 自动获取收盘价作为成交价
  - 盘后交易时间窗口检查
  - 批量盘后下单
  - 盘后委托查询与撤单
  - 与现有交易接口无缝集成

适用板块：
  - 科创板（688xxx.SH）
  - 创业板（30xxxx.SZ）

使用方式
--------
::

    from my_trader_pkg.execution.after_hours_trading import AfterHoursTradingManager

    manager = AfterHoursTradingManager(execution_client=client)

    # 单笔盘后买入
    result = await manager.submit_order(
        instrument_id="688981.SH",
        side="BUY",
        quantity=100,
    )

    # 批量盘后下单
    results = await manager.submit_batch([
        {"instrument_id": "688981.SH", "side": "BUY", "quantity": 100},
        {"instrument_id": "300750.SZ", "side": "SELL", "quantity": 200},
    ])
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
import types
from dataclasses import dataclass, field
from datetime import time as dt_time
from typing import Any

from my_trader_pkg.adapters.common.a_share_market_rules import (
    classify_board,
    is_sse_star_instrument,
    max_submit_qty,
    split_code_exchange,
)
from my_trader_pkg.market.trading_session import is_trading_day_strict
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("hx.after_hours")

# BUG-06: 按账户的 manager 注册表 —— 引擎装配(wire_after_hours_trading)注册,
# 成功回调路径(xttrader_callback.on_stock_trade)经 notify_after_hours_fill 路由。
_ACCOUNT_MANAGERS: dict[str, AfterHoursTradingManager] = {}


def register_after_hours_manager(account_id: str, manager: AfterHoursTradingManager) -> None:
    """引擎装配线注册按账户 manager(重复注册后者覆盖前者)."""
    _ACCOUNT_MANAGERS[account_id] = manager


def reset_after_hours_registry_for_tests() -> None:
    _ACCOUNT_MANAGERS.clear()


def notify_after_hours_fill(
    account_id: str | None, order_id: str | None, instrument_id: str, quantity: float
) -> bool:
    """成交回报通知入口(适配器回调侧调用, 全 try 包裹不反噬回调链).

    Parameters
    ----------
    account_id : str | None
        成交所属账户; None 时广播所有已注册 manager(唯一命中即记账)。
    order_id : str | None
        柜台委托号; 空则按标的匹配。
    """
    try:
        if account_id:
            mgr = _ACCOUNT_MANAGERS.get(account_id)
            return mgr.record_fill(order_id, instrument_id, quantity) if mgr else False
        return any(
            mgr.record_fill(order_id, instrument_id, quantity) for mgr in _ACCOUNT_MANAGERS.values()
        )
    except Exception:  # 回调链保护, 记账失败不影响成交主流程
        logger.exception("after_hours fill 记账异常(已吞, 不反噬回调): %s", instrument_id)
        return False


_AFTER_HOURS_START: dt_time = dt_time(15, 5)
_AFTER_HOURS_END: dt_time = dt_time(15, 30)


def _client_accepts_order_kind(client: Any) -> bool:
    """目标 client 的 submit_limit_order 是否接受 ``order_kind`` 形参.

    xtquant 便捷链（XtQuantLiveExecClient.submit_limit_order）已扩展该形参；
    华鑫通道与其余替身未扩展 —— 按签名探测，探测失败按不支持处理（4 参
    调用向后兼容，盘后上限改由柜台终审）。
    """
    import inspect

    # 探测失败兜底形态先定型：MappingProxyType 与 dict 同为参数表形态，
    # 统一窄化为值视图消费（下方只读 .values()），避免 except 分支类型冲突
    params: dict[str, inspect.Parameter] = {}
    try:
        func = getattr(client, "submit_limit_order", None)
        if func is None:
            return False
        if isinstance(func, types.MethodType):
            params = dict(inspect.signature(func.__func__).parameters)
        else:
            params = dict(inspect.signature(func).parameters)
    except (TypeError, ValueError):
        # 探测失败按不支持处理: 空 params 使下方两处判定均落 False
        params = {}
    if any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()):
        return True
    return "order_kind" in params


@dataclass
class AfterHoursOrder:
    """盘后固定价格委托记录."""

    instrument_id: str
    side: str
    quantity: int
    price: float
    status: str = "PENDING"
    order_id: str = ""
    filled_quantity: int = 0
    error: str = ""


@dataclass
class AfterHoursSession:
    """盘后交易会话."""

    trade_date: str = ""
    close_prices: dict[str, float] = field(default_factory=dict)
    orders: list[AfterHoursOrder] = field(default_factory=list)
    total_submitted: int = 0
    total_filled: int = 0
    total_rejected: int = 0

    def __post_init__(self) -> None:
        # C3 (2026-09-15): trade_date 旧实现恒空串 —— 构造时赋当日, 会话可按日对账;
        # 显式传入非空值时尊重调用方(clear_cache 跨日重建同样生效)。
        if not self.trade_date:
            self.trade_date = now_cn().date().isoformat()


class AfterHoursTradingManager:
    """盘后固定价格交易管理器.

    Parameters
    ----------
    execution_client : object
        交易执行客户端，需提供 ``submit_limit_order`` 方法.
    get_close_price_cb : callable, optional
        收盘价查询回调，签名：
        ``async def get_close_price_cb(instrument_id: str) -> float | None``
        若不提供，则使用 execution_client 上的 ``get_close_price`` 方法.
    """

    def __init__(
        self,
        execution_client: Any,
        get_close_price_cb: Any | None = None,
    ) -> None:
        if execution_client is None:
            raise ValueError("execution_client 不能为 None")
        self._client = execution_client
        self._get_close_price_cb = get_close_price_cb
        self._session: AfterHoursSession = AfterHoursSession()
        self._fill_lock = threading.Lock()  # BUG-06: record_fill 并发防护
        # F-001 修复 (2026-08-16): 值为 (交易日 isoformat, 收盘价) —— 跨日命中
        # 失效, 防止长驻进程 D2 盘后取价被 D1 条目遮蔽 (与 trading_session.
        # _CB_LISTING_DAY_CACHE 同款「条目带日期」模式)。
        self._close_price_cache: dict[str, tuple[str, float]] = {}

        logger.info("AfterHoursTradingManager 已就绪")

    @staticmethod
    def is_eligible(instrument_id: str) -> bool:
        """检查标的是否支持盘后固定价格交易.

        仅科创板（688xxx.SH 股票 + 689xxx.SH 存托凭证）和创业板（深市 30xxxx）支持。
        D5（申报数量契约差集审计 2026-09-28）：科创板资格委托唯一权威
        ``is_sse_star_instrument``（688+689 同口径，2026-08-23 用户裁定）——
        旧实现仅认 ``688`` 前缀，689 存托凭证被整体误拒为「不支持」。

        R4-3（第四批独立审计 2026-09-29）：旧实现另加**裸后缀比较**
        （``suffix == "SH"`` / ``suffix == "SZ"``），与它自称委托的权威在别名上
        结论相反 —— ``689009.XSHG``/``.SS``/``.SSE`` 权威判 True 而此处判 False；
        而 REST 入口正则**接受** ``.SSE/.SZSE``，于是同一请求出现「层 1 按 STAR
        归一到数量规则、层 2 判不支持盘后标的」的两级相反结论。现两级判定都收敛
        到 ``split_code_exchange`` 归一后的权威：科创 = 沪市后缀 + 权威 STAR 判定；
        创业板 = 深市后缀 + ``classify_board`` 的 CHINEXT 档（不再手写 ``startswith("30")``）。

        **未知路由（无已知交易所后缀的裸码/未知后缀）一律 False** —— 与 SPEC §5.1
        T09「错误或未知路由不得因前缀直接获得 STAR 例外」及既有钉子
        ``test_is_eligible_no_dot_returns_false`` 一致；注意此时比
        ``is_sse_star_instrument``（裸码按前缀判 True）**更严**，这是有意的：
        权威回答「是不是科创板证券」，本方法回答「这个路由能不能下盘后单」。
        """
        raw = str(instrument_id or "").strip().upper()
        if not raw:
            return False
        _code, exch = split_code_exchange(raw)
        if exch is None:
            return False
        if exch == "SH" and is_sse_star_instrument(raw):
            return True
        return exch == "SZ" and classify_board(raw) == "CHINEXT"

    @staticmethod
    def is_trading_day() -> bool:
        """检查今天是否为 A 股交易日.

        L11 INTERNAL-DUP 收敛 (2026-07-14): 委托 ``trading_session.is_trading_day_strict``
        (exchange_calendars XSHG 权威源, 含调休补交易日判定). 原实现直接调
        ``exchange_calendars.xc.get_calendar("XSHG").is_session()`` 并自带 weekday/配置文件
        ``trading_session.json``/内置硬编码节假日多级降级, 与 ``trading_session.is_trading_day``
        构成同语义双实现; 现统一委托.

        选用 strict 版本(fail-closed 降级): 盘后固定价格交易为实盘下单路径, exchange_calendars
        不可用时宁可拒触发也不误下非交易日盘后单, 与原多级降级"宁可错杀"方向一致(strict 降级更简化
        为直接返回 ``False``, 不再走 weekday/配置/硬编码多级, 但主路径完全等价).

        显式传入 ``now_cn()`` 而非在 trading_session 内部取当前时间, 使本模块
        ``now_cn`` 的测试桩(``patch("after_hours_trading.now_cn", ...)``)与
        ``MT_TEST_NOW_CN`` 环境变量能在盘后交易日判定中生效。
        """
        return is_trading_day_strict(now_cn())

    @staticmethod
    def is_trading_hours() -> bool:
        """检查当前是否在盘后交易时间（15:05-15:30）且为交易日."""
        if not AfterHoursTradingManager.is_trading_day():
            return False
        now = now_cn()
        # R4-10-PY 修复 + 二次审计修补(2026-06-12): 第一次修复只截断
        # microsecond 不改 `<=`, 实际等于无操作 (15:30:00.000001 截到
        # 15:30:00 仍 <=). 真正修复: `<= _AFTER_HOURS_END` 改 `<` + 截断
        # microsecond. 这样:
        #   - 15:30:00.000001 → 截到 15:30:00, `<` 排除
        #   - 15:29:59 → 仍 `<` 包含 (合法盘后)
        #   - 15:30:00 整点 → 截后不变, `<` 排除 (收市后)
        # 同时防御 dt_time 比较的 dt(15,30) == 23:59:59.999999 的奇怪语义
        # (dt_time 没有自动四舍五入, 注释中"14:59:59.999999 判到 15:00:00"
        # 是事实错误, 删掉).
        current_time = now.time().replace(microsecond=0)
        return _AFTER_HOURS_START <= current_time < _AFTER_HOURS_END

    async def get_close_price(self, instrument_id: str) -> float | None:
        """获取标的当日收盘价.

        优先使用缓存，避免重复查询. 缓存条目带交易日标签 (F-001, 2026-08-16)：
        仅同日命中生效，跨日自动失效重查 —— manager 自 J-1 接线后为长驻实例，
        此前无标签的条目会让 D2 盘后取价命中 D1 收盘价（clear_cache 零生产
        调用方，跨日无人清理）。
        """
        today = now_cn().date().isoformat()
        cached = self._close_price_cache.get(instrument_id)
        if cached is not None and cached[0] == today:
            return cached[1]

        close_price: float | None = None

        if self._get_close_price_cb is not None:
            try:
                result = self._get_close_price_cb(instrument_id)
                if asyncio.iscoroutine(result):
                    result = await result
                if result is not None:
                    close_price = float(result)
            except Exception as e:
                logger.debug("get_close_price_cb(%s) 失败: %s", instrument_id, e)

        if close_price is None:
            get_fn = getattr(self._client, "get_close_price", None)
            if get_fn is not None:
                try:
                    result = get_fn(instrument_id)
                    if asyncio.iscoroutine(result):
                        result = await result
                    if result is not None:
                        close_price = float(result)
                except Exception as e:
                    logger.debug("execution_client.get_close_price(%s) 失败: %s", instrument_id, e)

        if close_price is not None and math.isfinite(close_price) and close_price > 0:
            self._close_price_cache[instrument_id] = (today, close_price)
            return close_price

        return None

    async def submit_order(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: float | None = None,
    ) -> dict[str, Any]:
        """提交盘后固定价格委托.

        Parameters
        ----------
        instrument_id : str
            标的代码，格式 "688981.SH".
        side : str
            交易方向："BUY" 或 "SELL".
        quantity : int
            委托数量（股）：科创板不低于 200 股、超过部分可按 1 股递增；
            创业板为 100 的整数倍.
        price : float | None
            委托限价.为 None 时自动使用收盘价.盘后固定价格交易为限价申报、
            成交价统一为当日收盘价：买入限价不得低于收盘价，卖出限价不得
            高于收盘价（违反则申报无效，本方法 fail-closed 拒绝）.

        Returns
        -------
        dict
            委托结果.
        """
        if not self.is_eligible(instrument_id):
            msg = f"{instrument_id} 不支持盘后固定价格交易（仅科创板/创业板）"
            logger.warning(msg)
            return {"success": False, "error": msg}

        if not self.is_trading_hours():
            msg = "当前不在盘后交易时间（15:05-15:30）"
            logger.warning(msg)
            return {"success": False, "error": msg}

        if quantity <= 0:
            msg = f"委托数量 {quantity} 必须为正整数"
            logger.warning(msg)
            return {"success": False, "error": msg}

        side_upper = side.upper()
        if side_upper not in ("BUY", "SELL"):
            msg = f"交易方向 {side} 无效，必须为 BUY 或 SELL"
            return {"success": False, "error": msg}

        # BUG-J2-6 / BUG-J2-6R (J 组审计 2026-08-17): 板块申报数量校验分口径 ——
        # 科创板盘后固定价格交易单笔不低于 200 股、超过部分可按 1 股递增
        # （201/250 股为合法申报，上交所指引与交易规则）；创业板为 100 股整数倍。
        # J2-6 前无 200 下限（688 申报 100 股放行柜台必拒）；J2-6R 前仍对全部
        # 标的一律 %100 —— 科创板 250 股合法申报被本地误拒。
        # D5（2026-09-28）：科创资格委托 ``is_sse_star_instrument``（含 689 存托
        # 凭证，单位「份」），不再手写 ``688`` 前缀。is_eligible 已保证标的为
        # 688/689.SH / 30xxxx.SZ，数量校验在此收敛。
        #
        # O3 撤回（第四批独立审计 2026-09-29，R4-1/R4-2，P2）：
        # 第二批曾按上交所 §6.7 第三款「卖出时，余额不足 200 股的部分，应当
        # 一次性申报卖出」把本闸放宽为 ``quantity < 200 and side != "SELL"``。
        # 该实现**无条件放行一切 SELL**，与 SPEC §1.1 第 35 行「卖出例外不能
        # 解释成『SELL 永远不验数量』」直接冲突，且本模块拿不到持仓/可用余额，
        # 无法判定「余额不足 200」。实测证据（2026-09-29，E3/E4）：
        #   ① 本方法 SELL 1（余额远大于 200 的账户语义）→ success=True，
        #      便捷链 order_stock 被真实调用（order_volume=1）；
        #   ② 真 IPC `on_after_hours_place` 全链 → success=True 且审计记为成功
        #      （假成功窗口）；
        #   ③ 风控层唯一数量判据是 `quantity > sellable`（1 不触发），EPG 零消费
        #      本规则 → 无第二层兜底。
        # 且该放宽**只在 Engine 层**生效：REST `_validate_after_hours_order`、
        # AI 工具单笔/批量、前端 `afterHoursQtyError` 三处仍无条件拒 —— 同一请求
        # 四层判定相反（入口不一致，SPEC §2.2 第 5 条）。
        # 处置：按 SPEC「证据不足时保留为规则待确认，不凭字段名补造规则」，
        # 本地闸收回到 fail-closed（BUY/SELL 同口径 ≥200），四层一致；精确豁免
        # （数量==可卖余额且余额<200）需持仓通道透出 sellable，移交台账 O15。
        if is_sse_star_instrument(instrument_id):
            if quantity < 200:
                msg = f"委托数量 {quantity} 低于盘后申报下限 200 股/份（{instrument_id}）"
                logger.warning(msg)
                return {"success": False, "error": msg}
        elif quantity % 100 != 0:
            msg = f"委托数量 {quantity} 必须为 100 的整数倍（{instrument_id}）"
            logger.warning(msg)
            return {"success": False, "error": msg}
        # D4（申报数量契约差集审计 2026-09-28）：盘后收盘定价单笔申报上限
        # ≤1,000,000（科创档；创业板盘后上限本地不设，柜台兜底）。
        _after_hours_cap = max_submit_qty(instrument_id, "after_hours")
        if _after_hours_cap is not None and quantity > _after_hours_cap:
            msg = (
                f"委托数量 {quantity} 超盘后定价单笔申报上限 {_after_hours_cap} 股"
                f"（{instrument_id}）"
            )
            logger.warning(msg)
            return {"success": False, "error": msg}

        close_price = await self.get_close_price(instrument_id)
        if close_price is None or close_price <= 0:
            msg = f"无法获取 {instrument_id} 的收盘价"
            logger.warning(msg)
            return {"success": False, "error": msg}

        order_price = price if price is not None else close_price

        # 非有限价（NaN/inf）任何比较恒 False —— 必须显式 fail-closed 拒绝，
        # 否则脏价格会静默放行到柜台（I-P1-4 只挡了 Engine 侧二次校验，
        # 直接调用 submit_order 的路径仍裸露）。
        if not math.isfinite(order_price) or order_price <= 0:
            msg = f"委托价格 {order_price} 必须为正有限数值"
            logger.warning(msg)
            return {"success": False, "error": msg, "instrument_id": instrument_id}

        # BUG-J2-3 (J 组二轮审计 2026-08-17): 盘后固定价格交易为限价申报、
        # 成交价统一为当日收盘价。买入限价低于收盘价 / 卖出限价高于收盘价的
        # 申报无效（上交所指引第六条 / 深交所创业板盘后定价细则）。旧实现方向
        # 相反（买入≤收盘/卖出≥收盘）——放行交易所必拒的单、拒绝合法单。
        if side_upper == "BUY" and order_price < close_price:
            msg = (
                f"买入限价 {order_price:.2f} 低于收盘价 {close_price:.2f}，"
                f"盘后定价申报无效（买入限价须≥收盘价）"
            )
            logger.warning(msg)
            return {"success": False, "error": msg, "instrument_id": instrument_id}

        if side_upper == "SELL" and order_price > close_price:
            msg = (
                f"卖出限价 {order_price:.2f} 高于收盘价 {close_price:.2f}，"
                f"盘后定价申报无效（卖出限价须≤收盘价）"
            )
            logger.warning(msg)
            return {"success": False, "error": msg, "instrument_id": instrument_id}

        order = AfterHoursOrder(
            instrument_id=instrument_id,
            side=side_upper,
            quantity=quantity,
            price=order_price,
        )

        # C4 (2026-09-15): 先入会话再提交 —— 提交超时但柜台实际已收单时, 该笔委托
        # 仍留在 session.orders 中可对账、可被成交回报 record_fill 匹配(order_id 路径
        # 不查状态); 旧实现异常路径不 append, 回调无处匹配、会话统计漏记。
        self._session.orders.append(order)
        self._session.total_submitted += 1

        try:
            # D4（2026-09-28）：本链路是盘后收盘定价申报 —— 便捷限价入口的
            # 单笔上限须取 "after_hours" 档（1,000,000），不得套用竞价限价
            # 100,000 档错拒合法盘后大单。
            # R1（盲审 2026-09-28）：order_kind 按客户端能力传参 —— 引擎装配
            # 对全部账户（含华鑫/沙箱替身）逐户挂 Manager，华鑫 submit_limit_order
            # 无该形参，恒传会 TypeError 把华鑫通道盘后单整体错拒。无能力时退
            # 4 参调用（该通道盘后上限交柜台终审）。
            if _client_accepts_order_kind(self._client):
                result = self._client.submit_limit_order(
                    symbol=instrument_id,
                    side=side_upper,
                    quantity=quantity,
                    price=order_price,
                    order_kind="after_hours",
                )
            else:
                result = self._client.submit_limit_order(
                    symbol=instrument_id,
                    side=side_upper,
                    quantity=quantity,
                    price=order_price,
                )
            if asyncio.iscoroutine(result):
                result = await result

            if isinstance(result, dict):
                order.order_id = str(result.get("order_id", ""))
                # B1 (2026-09-15): dict 缺 success 键旧默认判成功(fail-open) —— 收紧为
                # 缺键/falsy 判 REJECTED(algo_executor B-16 先例同口径; 生产便捷面
                # submit_limit_order success 恒带键, 无兼容风险)。非 dict 非 None 分支
                # (下方)保持「字符串=成功标识」既有语义。
                ok = bool(result.get("success", False))
                order.status = "SUBMITTED" if ok else "REJECTED"
                if not ok:
                    order.error = result.get("error", "未知错误")
            elif result is None:
                # client 返回 None：约定为下单失败，不能默认乐观判 SUBMITTED 而掩盖错误
                order.status = "REJECTED"
                order.error = "submit_limit_order 返回 None"
            else:
                # 非 dict 非 None：可能是 venue_order_id 字符串等成功标识
                order.order_id = str(result)
                order.status = "SUBMITTED"

        except Exception as e:
            msg = f"盘后下单异常: {e}"
            logger.exception(msg)
            order.status = "REJECTED"
            order.error = msg
            # C4: 异常路径同样计入拒绝统计(委托已计入 total_submitted)
            self._session.total_rejected += 1
            return {
                "success": False,
                "instrument_id": instrument_id,
                "error": msg,
            }

        if order.status == "REJECTED":
            self._session.total_rejected += 1
        # BUG-06 (R8 G4 裁决修复 2026-09-08): R4-09-PY(2026-06-12) 曾按
        # "申报即视为成交" 把 SUBMITTED 也计入 total_filled —— 高估成交笔数。
        # 现恢复真实口径: total_filled **只**由 record_fill(真实成交回报,
        # 经 notify_after_hours_fill 由成交回调路由)递增; 申报成功只计
        # total_submitted。

        logger.info(
            "盘后委托: %s %s qty=%d price=%.2f status=%s",
            instrument_id,
            side_upper,
            quantity,
            order_price,
            order.status,
        )

        return {
            "success": order.status != "REJECTED",
            "instrument_id": instrument_id,
            "side": side_upper,
            "quantity": quantity,
            "price": order_price,
            "close_price": close_price,
            "order_id": order.order_id,
            "status": order.status,
            "error": order.error if order.status == "REJECTED" else None,
        }

    async def submit_batch(
        self,
        orders: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """批量提交盘后固定价格委托.

        Parameters
        ----------
        orders : list[dict]
            委托列表，每项包含 instrument_id / side / quantity / price(可选).

        Returns
        -------
        list[dict]
            每笔委托的结果列表.
        """
        results: list[dict[str, Any]] = []
        for item in orders:
            try:
                result = await self.submit_order(
                    instrument_id=item.get("instrument_id", ""),
                    side=item.get("side", "BUY"),
                    quantity=int(item.get("quantity", 0)),
                    price=item.get("price"),
                )
                results.append(result)
            except Exception as e:
                logger.exception("批量盘后下单异常: %s", e)
                results.append(
                    {
                        "success": False,
                        "instrument_id": item.get("instrument_id", ""),
                        "error": str(e),
                    }
                )

        success_count = sum(1 for r in results if r.get("success"))
        logger.info(
            "批量盘后下单完成: 总计=%d 成功=%d 失败=%d",
            len(results),
            success_count,
            len(results) - success_count,
        )
        return results

    def clear_cache(self) -> None:
        """清空收盘价缓存（通常在跨日时调用）."""
        self._close_price_cache.clear()
        self._session = AfterHoursSession()

    def record_fill(self, order_id: str | None, instrument_id: str, quantity: float) -> bool:
        """BUG-06: 真实成交回报记账 —— 由成交回调经 notify_after_hours_fill 路由.

        仅当 ``order_id`` 命中本会话委托(或 order_id 为空时按 instrument_id
        匹配仍是 SUBMITTED 的委托)才计数, 防止把日间成交误记入盘后会话。
        计数口径 = **成交事件数**(部分成交的多笔回报各计一次); order_id
        路径不查状态(同一委托可多笔回报), 标的兜底路径只消费未成交委托。

        Returns
        -------
        bool
            是否命中本会话委托并完成记账.
        """
        with self._fill_lock:
            matched = None
            if order_id:
                matched = next((o for o in self._session.orders if o.order_id == order_id), None)
            # order_id 为空的回调按标的匹配首笔未成交委托(SUBMITTED→FILLED
            # 转移后自动退出匹配池, 多笔回调按序消耗)。
            if matched is None and not order_id and instrument_id:
                matched = next(
                    (
                        o
                        for o in self._session.orders
                        if o.instrument_id == instrument_id and o.status == "SUBMITTED"
                    ),
                    None,
                )
            if matched is None:
                return False
            # 24h 审计 20260908 午间轮: 部分成交不得直置 FILLED (统计面失真) ——
            # 按累计成交量对账, 未达委托量置 PARTIALLY_FILLED, 达标转 FILLED;
            # total_filled 计数口径仍为成交事件数 (docstring 既有口径不变).
            if quantity > 0:
                matched.filled_quantity += int(quantity)
            matched.status = (
                "FILLED" if matched.filled_quantity >= matched.quantity else "PARTIALLY_FILLED"
            )
            self._session.total_filled += 1
            logger.info(
                "盘后成交记账: %s qty=%s (filled=%d)",
                instrument_id,
                quantity,
                self._session.total_filled,
            )
            return True

    def get_session(self) -> AfterHoursSession:
        """获取当前盘后交易会话信息."""
        return self._session


__all__ = [
    "AfterHoursOrder",
    "AfterHoursSession",
    "AfterHoursTradingManager",
]
