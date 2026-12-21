"""BigQMT 柜台持仓 → PortfolioAccess 展示快照投影.

缺陷背景（2026-12-02 实盘）: 大QMT 执行域只通过 Redis RPC 桥查询
``query_stock_positions``, 没有 MiniQMT 直连的 ``on_stock_position`` 推送。
此前 PA 直销快照只由 NT mass status 内的
``_generate_position_status_reports`` 逐条写入; mass status 先做委托/成交报告,
任一阶段失败即整轮中止, 持仓阶段根本到不了 —— 终端「在册持仓 / 持仓市值 /
浮动盈亏」恒为 0, 而资金（心跳 ``query_stock_asset``）正常。

本模块把一次**成功**的柜台持仓查询按 MiniQMT 直连路径同一字段口径
（数量 / 可用数量 / 成本价 / 市值, 与 ``update_position_snapshot`` 的槽位一致）
投影为 PA 快照, 并显式区分三种查询结果:

- 查询异常 / 超时 / 返回 ``None`` → 结果未知, **保留旧快照**;
- 查询成功且返回空列表 → 柜台确认无持仓, **清空快照**;
- 查询成功但有脏行 → 丢弃脏行并留痕, 其余行照常投影;
  全部行皆脏时**保留旧快照**（不得把解析失败伪装成空仓）。

PA 持仓槽位本身不含时间戳字段（与 MiniQMT 直连路径一致）, 新鲜度由调用方的
刷新节奏保证（BigQMT 连接建立时 + 30s 周期对账）; ``PositionProjection.as_of_ns``
记录本次投影的 epoch 纳秒, 仅用于诊断日志, 不写入槽位。
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from my_trader_pkg.adapters.common.safe_parse import safe_float, safe_int

logger = logging.getLogger(__name__)

# 数量解析失败哨兵: 0 是合法值（已平仓/净额为 0 的行）, 不能与脏值共用默认值。
_INVALID_VOLUME = -1
# 查询结果未知哨兵: 与「查询成功返回 None」区分, 二者都不替换旧快照。
_UNKNOWN_RESULT = object()


@dataclass(frozen=True, slots=True)
class PositionProjection:
    """一次柜台持仓查询的投影结果（纯数据, 不触碰 PA）。"""

    slots: dict[str, dict[str, Any]]
    dropped: int = 0
    flat: int = 0
    as_of_ns: int = 0


def _row_value(row: Any, *names: str) -> Any:
    """按字段名读取柜台行（同时兼容 DTO 属性与 bridge 原始映射）。"""
    for name in names:
        if isinstance(row, Mapping):
            value = row.get(name)
            if value is not None:
                return value
            continue
        value = getattr(row, name, None)
        if value is not None:
            return value
    return None


def _nonnegative_finite(value: Any) -> float | None:
    """非负有限浮点；缺失/非数字/NaN/Inf/负值一律返回 ``None``（由调用方丢弃该行）。"""
    parsed = safe_float(
        value,
        float("nan"),
        reject_bool=True,
        reject_negative=False,
        reject_nonfinite=False,
    )
    if not math.isfinite(parsed) or parsed < 0:
        return None
    return parsed


def project_position_rows(
    rows: Iterable[Any],
    *,
    now_ns: Callable[[], int] = time.time_ns,
) -> PositionProjection:
    """把柜台持仓行归一为 PA 槽位（不写 PA）。

    字段口径与 MiniQMT 直连 ``_on_position_safe`` 一致：``qty`` / ``market_value`` /
    ``avg_price`` / ``can_use``。与直连路径的差异只在脏值处置：非有限或负的市值/
    均价、负数量、不可映射的代码会**丢弃整行并留痕**, 而不是静默写 0（避免把上游
    坏值伪装成真实持仓）。数量为 0 的行按已平仓处理, 不计入快照。
    """
    from my_trader_pkg.adapters.xtquant import xt_stock_code_to_nt_exchange_iid

    slots: dict[str, dict[str, Any]] = {}
    dropped = 0
    flat = 0
    as_of_ns = int(now_ns())
    for row in rows:
        raw_symbol = _row_value(row, "symbol", "stock_code")
        symbol = str(raw_symbol).strip() if raw_symbol is not None else ""
        instrument_id = xt_stock_code_to_nt_exchange_iid(symbol) if symbol else ""
        raw_volume = _row_value(row, "volume")
        volume = safe_int(raw_volume, _INVALID_VOLUME, reject_bool=True)
        if not instrument_id or volume < 0:
            dropped += 1
            logger.warning(
                "BigQMT 持仓行脏值丢弃: symbol=%r volume=%r (代码不可映射或数量非法)",
                raw_symbol,
                raw_volume,
            )
            continue
        if volume == 0:
            # 柜台会返回已平仓/当日净额为 0 的行; 与 update_position_snapshot 的
            # qty=0 删除语义一致, 不进入快照。
            flat += 1
            continue
        raw_market_value = _row_value(row, "market_value")
        raw_open_price = _row_value(row, "open_price", "avg_price")
        market_value = _nonnegative_finite(raw_market_value)
        avg_price = _nonnegative_finite(raw_open_price)
        if market_value is None or avg_price is None:
            dropped += 1
            logger.warning(
                "BigQMT 持仓行脏值丢弃: %s market_value=%r open_price=%r",
                instrument_id,
                raw_market_value,
                raw_open_price,
            )
            continue
        can_use = max(
            0,
            safe_int(_row_value(row, "can_use_volume"), 0, reject_bool=True),
        )
        slots[instrument_id] = {
            "qty": int(volume),
            "market_value": float(market_value),
            "avg_price": float(avg_price),
            "can_use": int(can_use),
        }
    return PositionProjection(
        slots=slots,
        dropped=dropped,
        flat=flat,
        as_of_ns=as_of_ns,
    )


def _portfolio_access() -> Any:
    from my_trader_pkg.position.portfolio_access import PortfolioAccess

    return PortfolioAccess.get_instance()


def apply_position_rows(rows: Iterable[Any], *, pa: Any | None = None) -> bool:
    """把一次**成功**查询返回的行原子替换进 PA 快照.

    返回 ``True`` 表示已替换（含「查询成功且确实为空」的显式清空）;
    ``False`` 表示全部行都是脏值/不可映射, 旧快照保持不变（不静默清空）。
    """
    row_list = list(rows)
    projection = project_position_rows(row_list)
    if row_list and not projection.slots and projection.dropped == len(row_list):
        logger.warning(
            "BigQMT 持仓查询 %d 行全部脏值/不可映射，保留旧快照（不静默清空）",
            len(row_list),
        )
        return False
    target = pa if pa is not None else _portfolio_access()
    target.replace_position_snapshot(projection.slots)
    logger.debug(
        "BigQMT 持仓快照已投影: rows=%d slots=%d dropped=%d flat=%d as_of_ns=%d",
        len(row_list),
        len(projection.slots),
        projection.dropped,
        projection.flat,
        projection.as_of_ns,
    )
    return True


async def refresh_position_snapshot(
    query: Callable[[], Any],
    *,
    executor: Any = None,
    timeout_s: float = 5.0,
    pa: Any | None = None,
) -> bool:
    """查询一次柜台持仓并投影到 PA；查询失败/结果未知时保留旧快照.

    ``query`` 是同步柜台查询（``_query_stock_positions_sync``）, 在 ``executor``
    线程池中执行并有界等待, 不阻塞事件循环。返回 ``True`` 表示快照已按本次成功
    查询替换（含显式空）, ``False`` 表示未取得可信结果、旧快照未动。
    """
    rows: Any = _UNKNOWN_RESULT
    try:
        loop = asyncio.get_running_loop()
        rows = await asyncio.wait_for(
            loop.run_in_executor(executor, query),
            timeout=timeout_s,
        )
    except Exception as exc:
        # 不在 except 内直接 return（fail-open 棘轮口径）: 与「查询返回 None」
        # 共用下方 unknown 收口, 二者都不替换旧快照。
        logger.warning("BigQMT 持仓查询失败/超时，保留旧快照: %s", exc)
    if rows is _UNKNOWN_RESULT:
        return False
    if rows is None:
        logger.warning("BigQMT 持仓查询返回 None（结果未知），保留旧快照")
        return False
    if not isinstance(rows, (list, tuple)):
        logger.warning(
            "BigQMT 持仓查询返回类型非法 (%s)，保留旧快照",
            type(rows).__name__,
        )
        return False
    return apply_position_rows(rows, pa=pa)


__all__ = [
    "PositionProjection",
    "apply_position_rows",
    "project_position_rows",
    "refresh_position_snapshot",
]
