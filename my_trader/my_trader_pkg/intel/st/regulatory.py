"""监管/减持解禁信号 (SPEC 20260909 v1.1 §12 P3, st_signals.regulatory).

权威口径收敛 (禁另写同语义双实现):
- 复用 rules.py 事件分类表 (documents.event_kind/direction 落库字段单一权威)
  —— 「立案处罚」(立案调查/警示函/行政处罚/监管措施/问询函) / 「减持」 /
  「质押」三类利空事件;
- 停牌核查/重点监控无 rules 词表 (雷区⑧), P3 机械口径不覆盖, 由 P4 DSH
  六维排雷维人工核验 (诚实边界, 不编造匹配).

PIT 纪律: 只取 publish_date ≤ biz_date 的文档 (收盘后生效, 防前视);
窗口下界取「D-2 日历日」与「前一交易日」中更早者 —— 周末/长假后首日若只按
日历日回看, 前一交易日的公告全部落在窗口外 (B02 审计 A-B02-2 实证: 周一查
周五公告 0 命中, 逻辑闸 fail-open)。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any

from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.st.regulatory")

# rules.py 事件分类表利空三族 (§7.2 受控枚举映射 regulatory 信号)
_REG_KINDS = ("立案处罚", "减持", "质押")
_WINDOW_DAYS = 2  # 窗口下界 [D-2, D] (日历日, 隔日公告即覆盖)


def _window_start(biz_date: _dt.date) -> _dt.date:
    """窗口下界: min(D-2 日历日, 前一交易日) —— 保证覆盖前一交易日."""
    return min(biz_date - _dt.timedelta(days=_WINDOW_DAYS), previous_trading_day(biz_date))


def published_not_after(row: dict[str, Any], as_of: _dt.datetime) -> bool:
    """PIT 时点截止：原文发布时刻 ≤ ``as_of`` 才可见（一次性事后补评用，2026-11-27）。

    ``published_at`` 缺失、只有日期、零点占位或不可解析时只认 ``publish_date`` 严格早于
    ``as_of`` 当日 —— 同日无时刻的公告无法证明发生在截止前，保守排除（防前视）。
    """
    raw = str(row.get("published_at") or "").strip()
    if raw:
        try:
            published = _dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            published = None
        if published is not None:
            if published.tzinfo is None:
                published = published.replace(tzinfo=as_of.tzinfo)
            local = published.astimezone(as_of.tzinfo)
            # 只有日期（入库默认回填 publish_date）或换算到北京恰为零点 = 无可信时刻
            if local.time() != _dt.time(0):
                return local <= as_of
            return local.date() < as_of.date()
    return str(row.get("publish_date") or "") < as_of.date().isoformat()


def regulatory_hits(
    st: Any,
    biz_date: _dt.date,
    codes: set[str],
    *,
    as_of: _dt.datetime | None = None,
) -> list[dict[str, Any]]:
    """候选码在 [D-2, D] 窗口内的监管/减持解禁利空事件.

    返回 [{code, kind, title, publish_date}]; 文档缺失/损坏诚实跳过 (留痕不静默).
    ``as_of`` 给定时（一次性事后补评）再按原文发布时刻截止（见 ``published_not_after``），
    并附 ``published_at`` / ``doc_id`` 留痕；不给时行为与输出与既有生产口径逐字一致。
    """
    if not codes:
        return []
    start = _window_start(biz_date).isoformat()
    # B07/C 轨 2026-09-12: SQL 收敛到 store 读访问器；symbols 解析与失败留痕
    # 仍在域内（「文档损坏诚实跳过、不静默」语义不变）。
    if as_of is None:
        rows = st.documents_by_event_kinds(
            "利空", ("立案处罚", "减持", "质押"), start, biz_date.isoformat()
        )
    else:
        rows = st.documents_by_event_kinds(
            "利空",
            ("立案处罚", "减持", "质押"),
            start,
            biz_date.isoformat(),
            with_published_at=True,
        )
    out: list[dict[str, Any]] = []
    for r in rows:
        if as_of is not None and not published_not_after(r, as_of):
            continue
        try:
            syms = json.loads(r["symbols"] or "[]")
        except (json.JSONDecodeError, TypeError) as e:
            logger.debug("监管文档 symbols 解析失败, 跳过 %s: %r", r["doc_id"], e)
            continue
        for s in syms:
            code = str(s).split(".")[0]
            if code in codes:
                out.append(
                    {
                        "code": code,
                        "kind": str(r["event_kind"] or ""),
                        "title": str(r["title"] or "")[:80],
                        "publish_date": str(r["publish_date"] or ""),
                        # PIT 留痕键只在给 as_of 时附加：生产口径输出逐字不变
                        **(
                            {
                                "published_at": str(r.get("published_at") or ""),
                                "doc_id": str(r.get("doc_id") or ""),
                            }
                            if as_of is not None
                            else {}
                        ),
                    }
                )
    return out


__all__ = ["published_not_after", "regulatory_hits"]
