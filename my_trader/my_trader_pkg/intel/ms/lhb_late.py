"""MS-06 龙虎榜晚到的「当日有界 D 后补」(扫描批 Flow 维数据面).

用户裁决 (2026-11-29): 龙虎榜口径选 **当日有界 D 后补** —— 业务日 D 的榜单在
``ms_scan`` (16:25, 早于 ``lhb_refresh`` 17:20) 尚未入库时, 允许在**下一交易日
10:00 前**对 D 做一次有界补采; 补采仍缺则本批 ``lhb_status='not_collected'``,
Flow 维按缺测处理 (不记 0、不参与任何确认), 不用 D−1 旧榜冒充当日。

复用边界: 补采只调既有窄入口 ``intel.backfill.run_backfill(cfg, 'lhb', D, D)``
(与 17:20 ``lhb_refresh`` 的 ``today-cn-heal1`` 同一入口), 本模块只判定「该不该
补 / 是否已补过 / 补后是否真拿到」; 不新造采集链或自愈链, 不改阈值与生产排程。
「一次」的记账复用 ``source_health(run_kind='backfill', source_id='lhb')`` 既有
收据, 不新增状态库。

状态词表 (两个状态供产物/心跳消费):
- ``collected``: 已取得 D 日榜 (默认口径与 ``catalyst.lhb_day_available`` 同源:
  ``store.lhb_rows(D)`` 非空), Flow 子因子可参与评分;
- ``not_collected``: 未取得 D 日榜 —— Flow 子因子缺席 (诚实降级, 不记 0), 与
  MS-V2-P3-03 采集收据三态中的同名状态同义。

为什么不用 D−1: 工单 MS-06 反例为「16:25 扫描请求 D 日榜, 17:20 才有 D 榜 →
当日永远缺龙虎榜分」; 用 D−1 旧榜冒充 D 会让 Flow 维读错业务日 (MS-N14 同型),
故只在 D 日榜语境下补采/缺测。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any, Callable

from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("intel.ms.lhb_late")

LHB_BACKFILL_SOURCE = "lhb"
LHB_STATUS_COLLECTED = "collected"
LHB_STATUS_NOT_COLLECTED = "not_collected"
#: 「10:00 前」的有界点: 下一交易日 10:00 (北京时). 此后 D 日榜不再补采,
#: 已属新的业务日窗口 (扫描批下一轮处理的是新的 D)。
LHB_LATE_CUTOFF = _dt.time(10, 0)


def lhb_late_cutoff(biz_date: _dt.date) -> _dt.datetime:
    """``biz_date`` 的补采窗口终点 = 下一交易日 10:00 (北京时, aware)."""
    from my_trader_pkg.common.tz_utils import CN_TZ
    from my_trader_pkg.market.trading_session import next_trading_day

    return _dt.datetime.combine(next_trading_day(biz_date), LHB_LATE_CUTOFF, tzinfo=CN_TZ)


def lhb_late_window_open(biz_date: _dt.date, *, now: _dt.datetime | None = None) -> bool:
    """D 日榜的当日有界后补窗口是否仍开放 (D 日 起 至 下一交易日 10:00)."""
    from my_trader_pkg.common.tz_utils import CN_TZ, now_cn

    current = now or now_cn()
    if current.tzinfo is None:  # 测试桩/调用方给裸时间时按北京时理解
        current = current.replace(tzinfo=CN_TZ)
    if current.date() < biz_date:  # 业务日尚未到, 不存在「晚到」
        return False
    return current < lhb_late_cutoff(biz_date)


def lhb_backfill_attempted(st: Any, biz_date: _dt.date) -> bool | Unknown:
    """该业务日是否已有 lhb 回补收据 (``run_kind='backfill'``) —— 「一次」的判据.

    复用既有 ``source_health`` 收据: ``run_backfill`` 每次回补都会落一行
    ``source_id='lhb'`` / ``run_kind='backfill'``; 有行即代表本轮之前已尝试过
    (成功或失败), 不再发起第二次。读取面异常按「未尝试」处理并留痕, 不静默改
    结论 (调用方仍会走补采, 由 ``run_backfill`` 自己记账)。
    """
    reader = getattr(st, "source_health_for", None)
    if not callable(reader):
        return False
    try:
        rows = reader(biz_date) or ()
    except Exception as e:
        logger.warning("龙虎榜补采收据读取异常 (%s): %s", biz_date, str(e)[:120])
        return Unknown(f"lhb backfill receipt unreadable: {e}")
    return any(
        str(row.get("source_id") or "") == LHB_BACKFILL_SOURCE
        and str(row.get("run_kind") or "") == "backfill"
        for row in rows
        if isinstance(row, dict)
    )


def lhb_day_collected(st: Any, biz_date: _dt.date) -> bool | Unknown:
    """D 日龙虎榜是否已入库 —— 判据与 ``catalyst.lhb_day_available`` 逐字同源."""
    try:
        rows = st.lhb_rows(biz_date)
    except Exception as e:  # 读取异常 ≠ 拿到: 返回未知, 由消费点显式降级并留痕
        logger.warning("龙虎榜可得性读取异常 (%s): %s", biz_date, str(e)[:120])
        return Unknown(f"lhb rows unreadable: {e}")
    return isinstance(rows, (list, tuple)) and bool(rows)


def _quality_fields(
    collected: bool,
    backfill: str,
    *,
    ok: bool | None = None,
    message: str = "",
) -> dict[str, Any]:
    return {
        "lhb_available": collected,
        "lhb_status": LHB_STATUS_COLLECTED if collected else LHB_STATUS_NOT_COLLECTED,
        "lhb_backfill": backfill,
        "lhb_backfill_ok": ok,
        "lhb_backfill_message": message,
    }


def lhb_day_quality(
    st: Any,
    cfg: Any,
    biz_date: _dt.date,
    *,
    now: _dt.datetime | None = None,
    backfill: Callable[[Any, str, _dt.date, _dt.date], Any] | None = None,
) -> dict[str, Any]:
    """扫描批产物侧的 lhb 可得性 + 一次有界补采 (MS-06).

    判定顺序:
    1. ``store.lhb_rows(D)`` 非空 → ``collected/not_needed`` (正常当日榜不受影响,
       不发起任何补采);
    2. 窗口已过 (>= 下一交易日 10:00 或业务日未到) → ``not_collected/skipped_window``;
    3. 已有 ``run_kind='backfill'`` 收据 → ``not_collected/skipped_duplicate``
       (每业务日至多补采一次);
    4. 其余 → 调既有窄入口补采一次, 补后**重新读取**判 ``succeeded``/``failed``
       (以库内真实行数为准, 不轻信回补返回的 ok)。

    ``backfill`` 为测试注入点 (签名 ``(cfg, source_id, since, until)``); 缺省走
    ``intel.backfill.run_backfill(..., store=st)`` —— 同一连接落库, 与 17:20
    后置补采共用幂等键与收据, 不新造第二套。返回键固定五个, 供产物/心跳稳定消费。
    """
    collected_state = lhb_day_collected(st, biz_date)
    if is_unknown(collected_state):
        # 读面未知 ≠ 确认未采集: 不轻信, 仍按未采集降级并留痕 (不记 0、不参与确认).
        logger.warning("龙虎榜可得性未知 (%s), 按未采集降级", biz_date)
    elif collected_state:
        return _quality_fields(True, "not_needed")
    if not lhb_late_window_open(biz_date, now=now):
        return _quality_fields(False, "skipped_window")
    attempted_state = lhb_backfill_attempted(st, biz_date)
    if is_unknown(attempted_state):
        # 收据读不回时无法证明「本日已补过」: 保守按未尝试处理, 由 run_backfill 幂等键兜底.
        logger.warning("龙虎榜补采收据未知 (%s), 按未尝试处理", biz_date)
    elif attempted_state:
        return _quality_fields(False, "skipped_duplicate")
    ok = False
    message = ""
    try:
        if backfill is not None:
            result = backfill(cfg, LHB_BACKFILL_SOURCE, biz_date, biz_date)
        else:
            from my_trader_pkg.intel.backfill import run_backfill

            result = run_backfill(cfg, LHB_BACKFILL_SOURCE, biz_date, biz_date, store=st)
        ok = bool(getattr(result, "ok", False))
        message = str(getattr(result, "message", "") or "")[:200]
    except Exception as e:  # 补采异常 = 补采失败 (不冒泡击穿扫描批), 记成 failed
        message = f"{type(e).__name__}: {e}"[:200]
        logger.warning("龙虎榜晚到补采失败 (%s): %s", biz_date, message)
    collected_final = lhb_day_collected(st, biz_date)
    collected = collected_final is True
    if is_unknown(collected_final):
        logger.warning("补采后龙虎榜可得性未知 (%s), 按未采集记账", biz_date)
    return _quality_fields(
        collected, "succeeded" if collected else "failed", ok=ok, message=message
    )


__all__ = [
    "LHB_BACKFILL_SOURCE",
    "LHB_LATE_CUTOFF",
    "LHB_STATUS_COLLECTED",
    "LHB_STATUS_NOT_COLLECTED",
    "lhb_backfill_attempted",
    "lhb_day_collected",
    "lhb_day_quality",
    "lhb_late_cutoff",
    "lhb_late_window_open",
]
