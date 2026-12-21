"""XSHG 交易日历的受控数据补丁（holiday overlay）.

## 为什么需要

``exchange_calendars`` 的 XSHG 日历用**预计算节假日表**（``precomputed_shanghai_holidays``），
覆盖期止于表内最后一年：4.13.2 / 4.13.3 与上游 master 的最后一条均为 ``2026-10-07``，
于是 ``last_session = 2026-12-31``。越界后本仓的判定语义是：

- ``is_trading_day``：越界期按工作日近似（fail-open，交券商兜底）；
- ``is_trading_day_strict``：越界期恒 ``False``（fail-closed）；
- ``project_scheduler.strict_trading_day``：越界直接 ``ValueError`` ⇒ 任务记
  ``blocked: 严格日历不可得``。

2026-11-19 股票池每日产出链路审计（F3）实测：2027-01-04 起全部 ``strict_trading``
任务会被 blocked，池链整体停摆。上游补 2027 数据的时间不在本仓手里（历史上 2026
数据是 2026-01-07 才合入），因此按 ``dependency_governance.md`` 的「受控补丁」路径
在本仓补齐数据，**不改任何判定语义**：覆盖期恢复后 strict 闸照旧 fail-closed。

## 数据来源与边界

- 2027 年放假安排：**国办发明电〔2026〕10 号**（2026-11-05 发布）。
- A 股（上交所/深交所）周末一律休市，调休上班日**不开市** ⇒ 只需登记「落在工作日的
  休市日」，周末与调休上班日无需列。
- 上交所 2027 年休市公告尚未发布；发布后须逐条复核 ``XSHG_OVERLAY_HOLIDAYS``，
  有差异即改本表（strict 闸方向：多列 = 误杀一个交易日，漏列 = 误放一个节假日）。

## 撤销条件

``exchange_calendars`` 上游发布含 2027 XSHG 数据的版本后，删除本模块与
``tests/test_xshg_calendar_overlay_20261119.py``，并把三个调用点改回
``exchange_calendars.get_calendar("XSHG")``。本模块用**并集**叠加，上游补同日期
不会冲突，可先行升级再删补丁。
"""

from __future__ import annotations

from datetime import date
from typing import Any

#: 2027 年 A 股休市日（**仅工作日**；周末与调休上班日不入表）。
#: 来源：国办发明电〔2026〕10 号（2026-11-05）。逐条对应：
#: 元旦 1/1；春节 2/5、2/8~2/12（2/6、2/7 为周末）；清明 4/5（4/3、4/4 为周末）；
#: 劳动 5/3~5/5（5/1、5/2 为周末）；端午 6/9；中秋 9/15；国庆 10/1、10/4~10/7
#: （10/2、10/3 为周末）。
XSHG_OVERLAY_HOLIDAYS: tuple[date, ...] = (
    date(2027, 1, 1),
    date(2027, 2, 5),
    date(2027, 2, 8),
    date(2027, 2, 9),
    date(2027, 2, 10),
    date(2027, 2, 11),
    date(2027, 2, 12),
    date(2027, 4, 5),
    date(2027, 5, 3),
    date(2027, 5, 4),
    date(2027, 5, 5),
    date(2027, 6, 9),
    date(2027, 9, 15),
    date(2027, 10, 1),
    date(2027, 10, 4),
    date(2027, 10, 5),
    date(2027, 10, 6),
    date(2027, 10, 7),
)

#: 补丁生效时构造日历时请求的覆盖终点。用显式 end 而非 ``end=None``：默认 end 是
#: ``min(now + 1 年, bound_max)``，11 月构造时只能到「次年同日」，与本补丁「补到年末」
#: 的意图不符；显式给年末让 ``last_session`` 稳定可断言。
XSHG_OVERLAY_END = date(2027, 12, 31)

#: 补丁覆盖的最后一个交易日（覆盖期判据与文档口径共用）。
XSHG_OVERLAY_LAST_SESSION = XSHG_OVERLAY_END


def _overlay_calendar_class() -> tuple[type, type] | None:
    """惰性取真实 XSHG 类与补丁子类；依赖缺失时返回 None（调用方原样放行）。"""
    base_cls: type | None = None  # 哨兵：依赖缺失时保持 None，由下方统一判空
    try:
        from exchange_calendars.exchange_calendar_xshg import XSHGExchangeCalendar
    except ImportError:  # 依赖缺失按「无补丁」走，判定语义不变
        base_cls = None
    else:
        base_cls = XSHGExchangeCalendar
    if base_cls is None:
        return None

    class _XSHGWithOverlay(XSHGExchangeCalendar):
        """在预计算节假日表上并集本仓补丁（不改判定逻辑）。"""

        @classmethod
        def precomputed_holidays(cls) -> Any:
            import pandas as pd

            base = super().precomputed_holidays()
            if not XSHG_OVERLAY_HOLIDAYS:
                return base
            merged: Any = None  # 哨兵：类型不符时保持 None，退回上游表
            try:
                extra = pd.DatetimeIndex([pd.Timestamp(d) for d in XSHG_OVERLAY_HOLIDAYS])
                merged = base.union(extra)
            except (AttributeError, TypeError, ValueError):
                merged = None
            if merged is None:
                return base
            return merged

    return base_cls, _XSHGWithOverlay


def get_xshg_calendar() -> Any:
    """返回**生效的** XSHG 日历（上游数据足够时原样返回，不够时加补丁）。

    兼容性契约：``exchange_calendars`` 不可用、或 ``get_calendar("XSHG")`` 返回的
    不是真实 ``XSHGExchangeCalendar`` 实例（测试替身、第三方日历）时，**原样返回**
    ``get_calendar`` 的结果，绝不接管 —— 越界降级/替身行为与改动前完全一致。
    """
    import exchange_calendars as xc

    cal = xc.get_calendar("XSHG")
    classes = _overlay_calendar_class()
    if classes is None:
        return cal
    base_cls, overlay_cls = classes
    if not isinstance(cal, base_cls):
        return cal
    last: date | None = None  # 哨兵：边界不可读时保持 None，不做补丁
    # isinstance 收窄后静态类型只剩 object（base_cls 是运行时 type），
    # 这里显式标注为 Any 再取 last_session，避免把第三方日历代数硬编进本模块。
    typed: Any = cal
    try:
        last = typed.last_session.date()
    except (AttributeError, TypeError, ValueError):
        last = None
    if last is None:
        return cal
    if last >= XSHG_OVERLAY_LAST_SESSION:
        return cal
    return overlay_cls(end=XSHG_OVERLAY_END)
