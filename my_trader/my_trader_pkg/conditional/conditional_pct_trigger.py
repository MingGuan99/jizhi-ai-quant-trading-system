"""涨跌幅 % 触发换算（R11 ⚖B-5b，2026-09-24 裁决）。

裁决口径
--------
「较昨收跌 5% 触发」是**口语级需求** ⇒ 在条件单**创建时**把百分比换算为**绝对价**，
再交给**既有**触发求值链路（引擎只看到 ``PRICE_ABOVE`` / ``PRICE_BELOW`` 的
``trigger_price``）。**不新增第二套 eval** —— 本模块只做「方向 × 昨收 × 舍入」的
一次性换算，运行期触发判定仍由既有 ``conditional_order_eval`` / NT 工厂完成。

判据（裁决原文点名）
--------------------
**昨收缓存陈旧 ⇒ 拒绝创建**，给出明确报错文案，**不得静默用旧值**。昨收取自行情
适配器每 tick 写入的 ``adapters.quote_extras_cache``（``pre_close`` +
``timestamp_ns``）；取不到 / 无效 / 过旧一律 fail-closed 拒建。

换算口径（写清 + 单测锁定）
--------------------------
- **方向**：``PCT_ABOVE`` = 涨（``昨收 × (1 + pct/100)``）；``PCT_BELOW`` = 跌
  （``昨收 × (1 - pct/100)``）。
- **基准**：昨收（``pre_close``），非最新成交价 —— 与「较昨收跌 X%」语义一致。
- **舍入**：A 股最小价位 0.01 元 ⇒ 四舍五入到分（``ROUND_HALF_UP``）。**刻意不用**
  Python 内置 ``round()`` 的银行家舍入（``round(0.125, 2) == 0.12``），价格分档必须
  半进位（``0.125 → 0.13``），否则同一百分比在不同昨收上会出现非对称偏差。
- **边界**：结果价必须 > 0（``pct`` 过大导致「跌破 0」时拒建）；``pct`` 限
  ``(0, 100]``（单日涨跌幅不可能超过 ±100%）。

与旧绝对价路径的关系
--------------------
本模块**只在** ``trigger_type`` 为 ``PCT_ABOVE`` / ``PCT_BELOW`` 时介入；既有
``PRICE_ABOVE`` / ``PRICE_BELOW`` / ``TIME_AT`` 路径**零改动**（handler 侧短路跳过）。
"""

from __future__ import annotations

import logging
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

from my_trader_pkg.common.clock import clock

logger = logging.getLogger(__name__)

#: 涨跌方向（对昨收的百分比触发）。显式方向而非「正负号」，避免歧义。
PCT_ABOVE = "PCT_ABOVE"
PCT_BELOW = "PCT_BELOW"
VALID_PCT_TRIGGERS = frozenset({PCT_ABOVE, PCT_BELOW})

#: 百分比触发 → 既有绝对价触发类型（换算后交给既有求值链路的键）。
PCT_TO_PRICE_TRIGGER: dict[str, str] = {
    PCT_ABOVE: "PRICE_ABOVE",
    PCT_BELOW: "PRICE_BELOW",
}

#: A 股最小价位（元）。换算结果按此档位舍入。
_PRICE_TICK = Decimal("0.01")

#: 单日涨跌幅上限（%）。A 股实际 ±10/20/30%，此处给足余量、只做防呆。
_MAX_PCT = 100.0

#: 昨收缓存最大允许年龄（秒）。超过即判「陈旧」⇒ 拒建。
#: 30 分钟：足够覆盖正常全推/订阅 tick 间隔，又能挡住跨日残留与断流标的。
DEFAULT_PRE_CLOSE_MAX_AGE_SEC = 1800.0


class PctTriggerRejected(ValueError):
    """涨跌幅触发换算被拒（缺昨收 / 昨收无效 / 昨收陈旧 / 参数越界）。

    文案面向客户，须可读、可定位（handler 会原样透出到 web 400 detail）。
    """


def round_to_a_share_tick(price: float) -> float:
    """A 股价格档舍入单源：四舍五入到 0.01 元（``ROUND_HALF_UP``）。

    EXEC-A 审计（2026-09-28）：百分比推导价（回测条件单 ``trigger_price_from`` /
    ``order_percentage`` 限价腿）**必须**经本函数落到 0.01 档，否则 ``Price.from_str``
    按字面推断出 4 位精度，被 NT 对 instrument 精度（2）校验拒单
    （实证：``OrderDenied: trigger price 9.8098 invalid (precision 4 > 2)``）。
    刻意不用内置 ``round()`` 的银行家舍入（同 :func:`pct_to_absolute_price` 口径）。
    """
    return float(Decimal(str(price)).quantize(_PRICE_TICK, rounding=ROUND_HALF_UP))


def pct_to_absolute_price(pre_close: float, pct: float, trigger_type: str) -> float:
    """纯换算：昨收 + 百分比 → 绝对触发价（A 股 0.01 元档，四舍五入）。

    Parameters
    ----------
    pre_close : float
        昨收价（必须 > 0、有限）。
    pct : float
        涨跌幅百分比幅值（正数，``(0, 100]``）。
    trigger_type : str
        ``PCT_ABOVE``（涨）或 ``PCT_BELOW``（跌）。

    Returns
    -------
    float
        舍入到 0.01 元的绝对触发价（> 0）。

    Raises
    ------
    PctTriggerRejected
        参数越界 / 昨收无效 / 换算结果非正。
    """
    if trigger_type not in VALID_PCT_TRIGGERS:
        raise PctTriggerRejected(
            f"涨跌幅触发方向非法：{trigger_type!r}，合法值 {sorted(VALID_PCT_TRIGGERS)}"
        )
    try:
        base = Decimal(str(pre_close))
        ratio = Decimal(str(pct))
    except (InvalidOperation, ValueError) as e:  # pragma: no cover - 类型已在调用方收口
        raise PctTriggerRejected(f"昨收/涨跌幅非数值：pre_close={pre_close!r} pct={pct!r}") from e

    if not base.is_finite() or base <= 0:
        raise PctTriggerRejected(f"昨收无效（须为正有限数）：{pre_close!r}")
    if not ratio.is_finite() or ratio <= 0 or ratio > Decimal(str(_MAX_PCT)):
        raise PctTriggerRejected(f"涨跌幅须在 (0, {_MAX_PCT}]% 内：{pct!r}")

    factor = Decimal("1") + ratio / Decimal("100")
    if trigger_type == PCT_BELOW:
        factor = Decimal("1") - ratio / Decimal("100")

    raw = base * factor
    if raw <= 0:
        raise PctTriggerRejected(
            f"换算结果非正（昨收 {pre_close!r} × {trigger_type} {pct!r}% ⇒ {raw}）"
        )
    # ROUND_HALF_UP：价格分档半进位（不用银行家舍入）。
    price = raw.quantize(_PRICE_TICK, rounding=ROUND_HALF_UP)
    if price <= 0:
        raise PctTriggerRejected(
            f"换算结果舍入后非正（昨收 {pre_close!r} × {trigger_type} {pct!r}%）：{price}"
        )
    return float(price)


def resolve_pct_trigger(
    instrument_id: str,
    trigger_type: str,
    pct: float,
    *,
    now_sec: float | None = None,
    max_age_sec: float | None = None,
) -> tuple[str, float]:
    """读昨收缓存 → 校验陈旧/有效性 → 换算 → 返回 ``(price_trigger_type, price)``。

    Returns
    -------
    tuple[str, float]
        ``("PRICE_ABOVE" | "PRICE_BELOW", 绝对触发价)`` —— 直接喂既有
        ``CMD_SIMPLE_CONDITIONAL_CREATE`` 的 ``trigger_type`` / ``trigger_price``。

    Raises
    ------
    PctTriggerRejected
        无昨收缓存 / 昨收无效 / 昨收陈旧 / 换算越界。**永不静默回退旧值**。
    """
    # 延迟 import：避免 conditional 包在 import 期就拉入 adapters 层（防环）。
    from my_trader_pkg.adapters.quote_extras_cache import get_extras

    snap = get_extras(instrument_id)
    if snap is None:
        raise PctTriggerRejected(
            f"无法获取 {instrument_id} 的昨收：行情缓存无该标的。"
            "涨跌幅触发依赖昨收，请确认该标的行情已订阅后再建单。"
        )

    # 标 `Any`：行情缓存字典的取值类型为 `Any | None`，直接 `float()` 会被 mypy 判
    # arg-type；`None` 仍照旧落入下方 `except (TypeError, ...)` 抛 PctTriggerRejected。
    raw_pre_close: Any = snap.get("pre_close")
    try:
        pre_close = float(raw_pre_close)
    except (TypeError, ValueError) as e:
        raise PctTriggerRejected(
            f"{instrument_id} 的昨收无效（pre_close={raw_pre_close!r}）"
        ) from e
    if not (pre_close > 0):
        raise PctTriggerRejected(
            f"{instrument_id} 的昨收无效（pre_close={pre_close!r}）⇒ 拒绝创建涨跌幅条件单"
        )

    # 陈旧判据：缓存快照的时间戳必须新鲜，否则拒建（不得用旧昨收换算）。
    try:
        ts_ns = int(snap.get("timestamp_ns") or 0)
    except (TypeError, ValueError):
        ts_ns = 0
    if ts_ns <= 0:
        raise PctTriggerRejected(
            f"{instrument_id} 的行情快照无有效时间戳 ⇒ 无法判定昨收是否陈旧，拒绝创建涨跌幅条件单。"
        )
    now = clock.wall_sec() if now_sec is None else float(now_sec)
    max_age = DEFAULT_PRE_CLOSE_MAX_AGE_SEC if max_age_sec is None else float(max_age_sec)
    age_sec = max(0.0, now - ts_ns / 1_000_000_000)
    if max_age > 0 and age_sec > max_age:
        raise PctTriggerRejected(
            f"{instrument_id} 的昨收缓存陈旧（最近行情 {age_sec:.0f} 秒前，"
            f"阈值 {max_age:.0f} 秒）⇒ 拒绝创建涨跌幅条件单，避免用过旧昨收换算出错误触发价。"
        )

    price = pct_to_absolute_price(pre_close, pct, trigger_type)
    mapped = PCT_TO_PRICE_TRIGGER[trigger_type]
    logger.info(
        "涨跌幅触发换算：%s %s %.4f%% × 昨收 %.4f ⇒ %s %.4f（快照 %.0f 秒前）",
        instrument_id,
        trigger_type,
        pct,
        pre_close,
        mapped,
        price,
        age_sec,
    )
    return mapped, price


__all__ = [
    "DEFAULT_PRE_CLOSE_MAX_AGE_SEC",
    "PCT_ABOVE",
    "PCT_BELOW",
    "PCT_TO_PRICE_TRIGGER",
    "PctTriggerRejected",
    "VALID_PCT_TRIGGERS",
    "pct_to_absolute_price",
    "resolve_pct_trigger",
    "round_to_a_share_tick",
]
