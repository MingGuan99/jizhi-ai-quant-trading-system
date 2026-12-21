"""LT 诊断产物统一字段契约 + 硬隔离断言 (R2-03, 2026-09-17).

【唯一字段权威】LT 泳道的**非 NT 回测产物**（前向收益诊断 + 自建日历事件循环
撮合对照）一律携带本模块产出的诊断字段；字段取值以 ``returns_bridge`` 已落值
为准，``matching_bridge`` 与 ``returns_bridge`` **都从本模块取字段**，全仓保持
**单一来源**（禁在多处各写一份字面量）。

【为什么需要本契约】审计 R2-03 实测确认：
- ``returns_bridge`` 已诚实声明 ``valuation_kind="diagnostic_forward_return"`` /
  ``tradable_nav_available=False``；
- 但 ``matching_bridge.bridge_lt_matching()`` 的 ``caveats`` 曾明写「净值……可当
  可交易净值解读」，而其 ``_run_layer`` 是**自建日历事件循环 + 现金账本**
  （``cash + shares*last_close``），**未调用 NT ``BacktestEngine.run()``**
  （NT 唯一回测口径）。该「可当可交易净值」说法**无任何机器可验证标注支撑**；
- 且 ``valuation_kind`` / ``tradable_nav_available`` 全仓只存在于 ``returns_bridge``，
  **从未**进入撮合桥产物，文字 caveat 与函数名不足以实现「机器可验证的口径隔离」。

【本轮目标】诚实标注 + 硬隔离（与仓库 R2-08「诚实禁用」同思路）：
产物层落可机器判读的诊断字段；真实消费方（CLI / 未来排行·晋级入口）以
``assert_not_tradable()`` 守卫，**禁止**非 NT 诊断产物冒充可交易净值进入
策略排名 / 晋级 / 可交易净值比较。

【明确不在范围】把自建事件循环重写成 NT ``BacktestEngine.run()`` —— 属独立大工程，
另立项，本模块**不做**、也**不掩盖**该事实（``nt_engine_run=False`` 即明示）。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)

# 收益口径: 诊断用前向收益 (与 returns_bridge 既有落值一致)。
DIAGNOSTIC_VALUATION_KIND = "diagnostic_forward_return"
# 引擎口径: **不适用** —— 明示「非 NT BacktestEngine.run() 产出」。
# 全仓必须**只有一个**取值: 与 returns_bridge.py:236 一致；
# 禁止改用 "self_built_event_loop" 等描述性取值 (那会造成第二个取值来源)。
DIAGNOSTIC_ENGINE_KIND = "not_applicable"

__all__ = [
    "DIAGNOSTIC_VALUATION_KIND",
    "DIAGNOSTIC_ENGINE_KIND",
    "diagnostic_fields",
    "assert_not_tradable",
]


def diagnostic_fields(*, valuation_kind: str = DIAGNOSTIC_VALUATION_KIND) -> dict[str, Any]:
    """返回诊断产物必须携带的字段（唯一权威来源）。

    调用方以 ``**diagnostic_fields(...)`` 合入自身产物 dict, 勿自行书写字面量。

    Parameters
    ----------
    valuation_kind:
        收益口径标识; 缺省 ``DIAGNOSTIC_VALUATION_KIND``。允许覆写仅为显式标注
        不同诊断口径, **不得**用于把诊断产物伪装成可交易净值。

    Returns
    -------
    dict[str, Any]
        含 5 个诊断字段: ``valuation_kind`` / ``engine_kind`` /
        ``tradable_nav_available=False`` / ``diagnostic_only=True`` /
        ``nt_engine_run=False``。
    """
    return {
        # 收益口径: 诊断用前向收益
        "valuation_kind": valuation_kind,
        # 与 returns_bridge 一致: 引擎口径「不适用」(非 NT 回测)
        "engine_kind": DIAGNOSTIC_ENGINE_KIND,
        # 不可当可交易净值解读
        "tradable_nav_available": False,
        # 本产物仅用于诊断/对照
        "diagnostic_only": True,
        # 明示「未经 NT BacktestEngine.run()」
        "nt_engine_run": False,
    }


def assert_not_tradable(artifact: dict[str, Any]) -> None:
    """硬隔离断言: 诊断产物**不得**冒充可交易净值。

    作为真实消费方（策略排名 / 晋级 / 可交易净值比较入口）的守卫: 任一违规即
    raise, 使「非 NT 诊断产物被当可交易净值消费」在运行期**不可静默通过**。

    Parameters
    ----------
    artifact:
        待校验的 LT 产物 dict。

    Raises
    ------
    ValueError
        若 ``tradable_nav_available`` 为真、或 ``nt_engine_run`` 为真、
        或 ``valuation_kind`` 缺失/不等于 ``DIAGNOSTIC_VALUATION_KIND``、
        或 ``diagnostic_only`` 不为 True、或 ``engine_kind`` 不等于
        ``DIAGNOSTIC_ENGINE_KIND``。错误消息为中文并指明违规字段。
    """
    if not isinstance(artifact, dict):
        raise ValueError(f"诊断隔离断言失败: 产物必须是 dict, 实际类型 {type(artifact).__name__}")

    if artifact.get("tradable_nav_available"):
        raise ValueError(
            "诊断隔离断言失败: 字段 tradable_nav_available 为真 —— 非 NT 诊断产物不得自称可交易净值"
        )

    if artifact.get("nt_engine_run"):
        raise ValueError(
            "诊断隔离断言失败: 字段 nt_engine_run 为真 —— "
            "本产物未经 NT BacktestEngine.run(), 不得声称已跑 NT 回测"
        )

    kind = artifact.get("valuation_kind")
    if kind != DIAGNOSTIC_VALUATION_KIND:
        raise ValueError(
            "诊断隔离断言失败: 字段 valuation_kind 缺失或取值非法 "
            f"(期望 {DIAGNOSTIC_VALUATION_KIND!r}, 实际 {kind!r})"
        )

    if artifact.get("diagnostic_only") is not True:
        raise ValueError(
            "诊断隔离断言失败: 字段 diagnostic_only 必须为 True "
            f"(实际 {artifact.get('diagnostic_only')!r})"
        )

    engine_kind = artifact.get("engine_kind")
    if engine_kind != DIAGNOSTIC_ENGINE_KIND:
        raise ValueError(
            "诊断隔离断言失败: 字段 engine_kind 取值非法 "
            f"(期望 {DIAGNOSTIC_ENGINE_KIND!r}, 实际 {engine_kind!r})"
        )
