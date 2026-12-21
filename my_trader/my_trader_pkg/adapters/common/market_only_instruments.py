"""运行期「只供行情」合约登记表（2026-11-24 用户裁决：只给行情，不放开下单）。

桌面引擎启动时只注册 ``--symbols`` 标的；前端关注其他股票时，引擎在运行期补注册
合成合约，目的只是让行情订阅成立。用户裁决：补注册**不得放开下单面**。

补注册放开的是**依赖 NT cache 合约的构单面**：策略订单意图、算法母单/子单、条件单
（NT 标准下单路径）在补注册前因「instrument 未注册」构不出单，补注册后会变得可构单，
且 NT ``max_notional_per_order`` 只在启动时按 ``--symbols`` 建键、覆盖不到它们。
xtquant 便捷通道（平仓 / 反手 / 一键全平 / 盘后 / 申购等）从不依赖 NT cache，补注册
前后行为不变 —— **不在此拦截**，否则会把被关注持仓的离场通道一并封死。

写入方：合成合约客户端的运行期注册（``engine/live_node_compat``；启动标的不登记；
只在无华鑫执行栈（``node_builder._xtquant_only_mode``）时接入，见
``run_hft_engine._register_a_share_instrument_source``）。
读取方（拒单，买卖双向，只覆盖上述构单面）：
- 策略桥接 ``StrategyBridgeActor`` 的订单意图与算法母单入口；
- xtquant NT 标准下单出口 ``xttrader_submit.submit_order_impl``（Gate 1.5：实盘路由下的
  策略单、条件单、算法子单都经此）；
- 条件单桥 ``NTConditionalBridgeActor`` 出腿（与执行路由无关，覆盖 paper 旁路 Sandbox）；
- paper 原生守卫 ``paper_native_guard``（``run_paper_portfolio`` 的进程内策略；该入口当前
  不接运行期构造器、登记表恒空，属防御性兜底，接入时即生效）。

读取方（行情额度，不拒单，2026-12-04）：
- 行情桥接 ``ipc/uds_connector``：只看行情标的按「同时在看」计并发额度，无关注方即退订归还；
- xtdata 全推白名单 ``adapters/xtquant/xtdata_client``：只看行情标的末位退订即移出白名单，
  整刷时不经 cache 回流。

已知边界：``run_hft_engine`` paper 旁路路由下，进程内策略直连 NT 下单进 Sandbox 模拟撮合，
没有统一的 Python 关口（rc8 Sandbox 为原生客户端），不在此拦截；只涉及模拟撮合、不涉真金。

标的键按 ``split_code_exchange`` 归一为 ``代码.交易所``（兼容 ``.SZSE`` 等别名）；
无法识别交易所的写法（如 ``.XTQUANT`` 双注册副本）按 6 位代码匹配。
只登记、不移除：单次引擎生命周期内一经补注册即恒为只供行情，重启引擎清空。
"""

from __future__ import annotations

import threading

from my_trader_pkg.adapters.common.a_share_market_rules import split_code_exchange

_LOCK = threading.Lock()
_KEYS: set[str] = set()
_CODES: set[str] = set()


def mark_market_only(instrument_id: str) -> None:
    """登记一个运行期补注册的标的为只供行情（交易所不可识别的写法不登记）。"""
    code, exchange = split_code_exchange(str(instrument_id))
    if exchange is None or not code:
        return
    with _LOCK:
        _KEYS.add(f"{code}.{exchange}")
        _CODES.add(code)


def is_market_only(instrument_id: str) -> bool:
    """该标的是否为只供行情（不可下单）。"""
    code, exchange = split_code_exchange(str(instrument_id))
    if not code:
        return False
    with _LOCK:
        if exchange is None:
            return code in _CODES
        return f"{code}.{exchange}" in _KEYS


def market_only_reject_reason(instrument_id: str) -> str:
    """统一拒单文案（守卫链与策略桥接共用）。"""
    return (
        f"{instrument_id} 为前端关注触发的运行期补注册合约，只供行情、不可下单；"
        "如需交易请将其加入引擎启动标的后重启"
    )


def guard_market_only_order[T](order: T) -> T:
    """订单所属标的只供行情则抛 ``RuntimeError``，否则原样返回（供出腿处内联包一层）。"""
    instrument_id = str(getattr(order, "instrument_id", "") or "")
    if instrument_id and is_market_only(instrument_id):
        raise RuntimeError(market_only_reject_reason(instrument_id))
    return order


__all__ = [
    "guard_market_only_order",
    "is_market_only",
    "mark_market_only",
    "market_only_reject_reason",
]
