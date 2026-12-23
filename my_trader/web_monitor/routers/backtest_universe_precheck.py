"""回测预检的标的池全成员覆盖（AUD-20261218-pool-replay-backtest-audit U-03）.

旧预检在标的池模式下只抽查主标的，另给一条黄灯「仅预检主标的」。本模块把预检扩到
**全部成员**：

- 预定义 / 行业 / 概念 / 自定义：经回测运行期同一解析入口
  ``market.universes.resolve_universe_detailed`` 展开成员（含同一上限截断）；
- 股票池：经 K-02a ``resolve_pool_replay`` 取逐日成员表（K-01 读口），并集即全部成员，
  另报成员日、缺口日与历史回补日；解析被拒即红灯（与提交期同一校验）。

逐只成员复用主标的同一套 catalog 日期查询（``historical.list_dates`` + 候选代码），
不加载行情。缺数据成员在 bar 模式只给黄灯（运行期仍可能走本地 xtdata），其余数据类型
红灯——与主标的口径一致。纯同步函数，路由经 ``asyncio.to_thread`` 调用。
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)

#: 告警里列出的缺数据成员样例上限（完整计数照报）。
_SAMPLE = 10


def _member_dates(
    symbol: str,
    list_dates: Callable[[str], list[str]],
    candidates: Callable[[str], list[str]],
) -> list[str]:
    for cand in candidates(symbol):
        try:
            dates = list_dates(cand)
        except ValueError:
            logger.debug(
                "成员 %s 候选代码 %r 日期列表解析失败，改试下一候选", symbol, cand, exc_info=True
            )
            continue
        if dates:
            return dates
    return []


def _resolve_members(
    universe: dict[str, Any], start_date: str, end_date: str
) -> tuple[list[str], list[dict[str, Any]]]:
    """返回 (全部成员, 解析期检查项)；解析失败时成员为空并带红/黄灯。"""
    from my_trader_pkg.adapters.backtest_pool_source import (
        PoolSourceRejected,
        is_pool_universe,
        resolve_pool_replay,
    )

    if is_pool_universe(universe):
        rejection: PoolSourceRejected | None = None
        try:
            plan = resolve_pool_replay(universe, start_date, end_date)
        except PoolSourceRejected as exc:
            rejection = exc
        if rejection is not None:
            return [], [{"level": "red", "code": "POOL_SOURCE_REJECTED", "message": str(rejection)}]
        degraded = bool(plan.gaps or plan.backfill_days)
        return list(plan.union), [
            {
                "level": "yellow" if degraded else "green",
                "code": "POOL_SERIES",
                "message": (
                    f"股票池 {plan.pool_id}：成员日 {len(plan.schedule)} 日、缺口 {len(plan.gaps)} 日、"
                    f"历史回补 {len(plan.backfill_days)} 日（不可晋级），区间成员并集 {len(plan.union)} 只"
                ),
            }
        ]
    from my_trader_pkg.market.universes import UniverseSpec, resolve_universe_detailed

    value = universe.get("value")
    if universe.get("type") == "custom" and isinstance(value, str):
        # 向导预检直接带草稿里的逗号分隔串；运行期提交体是 {symbols: [...]}，两者同一解析。
        value = {"symbols": [code for code in re.split(r"[,，\s]+", value) if code]}
    spec = UniverseSpec(
        type=str(universe.get("type", "")),
        value=value,
        max_size=universe.get("max_size"),
    )
    failure: Exception | None = None
    try:
        symbols, source, is_mock = resolve_universe_detailed(spec)
    except (ValueError, RuntimeError, OSError) as exc:
        failure = exc
    if failure is not None:
        return [], [
            {
                "level": "yellow",
                "code": "UNIVERSE_RESOLVE_FAILED",
                "message": f"标的池成员解析失败，无法逐只预检（以运行期为准）：{failure}",
            }
        ]
    checks: list[dict[str, Any]] = []
    if is_mock:
        checks.append(
            {
                "level": "yellow",
                "code": "UNIVERSE_MOCK",
                "message": f"标的池成员来自模拟数据源（{source}），回测结果不可信",
            }
        )
    return list(symbols), checks


def universe_member_checks(
    universe: Any,
    *,
    start_date: str,
    end_date: str,
    data_type: str,
    list_dates: Callable[[str], list[str]],
    candidates: Callable[[str], list[str]],
) -> list[dict[str, Any]]:
    """标的池全部成员的预检项；无标的池返回空列表。"""
    if not isinstance(universe, dict) or not universe.get("type"):
        return []
    resolved, checks = _resolve_members(universe, start_date, end_date)
    members = list(dict.fromkeys(resolved))
    if not members:
        return checks
    missing = [
        code
        for code in members
        if not any(start_date <= d <= end_date for d in _member_dates(code, list_dates, candidates))
    ]
    if not missing:
        checks.append(
            {
                "level": "green",
                "code": "UNIVERSE_MEMBERS_OK",
                "message": f"全部 {len(members)} 只成员已逐只预检，区间内均有 catalog 数据",
            }
        )
        return checks
    sample = "、".join(missing[:_SAMPLE]) + ("等" if len(missing) > _SAMPLE else "")
    bar = data_type == "bar"
    checks.append(
        {
            "level": "yellow" if bar else "red",
            "code": "UNIVERSE_MEMBERS_MISSING",
            "message": (
                f"全部 {len(members)} 只成员已逐只预检：{len(missing)} 只区间内无 catalog 数据"
                f"（{sample}）"
                + ("；bar 模式运行期仍可能走本地 xtdata，缺真实日线的成员不可交易" if bar else "")
            ),
        }
    )
    return checks
