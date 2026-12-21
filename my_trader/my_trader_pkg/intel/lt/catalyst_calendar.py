"""长线池催化日历与证伪提醒 (SPEC 20260908 §5.2 / §12 P3; 审计 REQ-L-031).

把主链情报 (documents 表: 快讯/公告/研报标题 + 显式 symbols 映射) 映射到
lt 假设的催化剂 / 证伪条件, 命中即产出复核提醒 —— 此前只有假设与赛道上的
静态 ``catalysts`` 字段, 没有任何主链事件消费者。

文档须通过 symbols 精确映射标的，才能触发个股催化或证伪复核。
标题中的短语与利空方向用于确定已映射文档的证据类型。
未映射标的的短语匹配单独留作主题线索。

产物: ``cfg.lt_dir/catalyst_calendar_YYYYMMDD.json`` (含逐条证据链引用);
无命中/无假设一律诚实空态, 不产出占位条目。
"""

from __future__ import annotations

import datetime as _dt
import logging
import re
from typing import Any

from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.intel.lt.evidence import (
    STRENGTH_DATA,
    build_dim_evidence,
    make_data_evidence_id,
    record_evidence,
)
from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.lt.catalyst_calendar")

_SPLIT_RE = re.compile(r"[\s,，;；、/|·:：()（）\[\]【】“”\"'!！?？。.]+")
_TAG_RE = re.compile(r"<[^>]{1,20}>")
_MIN_SEG_LEN = 2
_DIRECTION_BEARISH = "利空"


def _segments(text: Any) -> list[str]:
    """短语 → 匹配段 (去标签/按标点切分, 段长 ≥2; 保序去重)."""
    plain = _TAG_RE.sub("", str(text or ""))
    out: list[str] = []
    for seg in _SPLIT_RE.split(plain):
        seg = seg.strip()
        if len(seg) >= _MIN_SEG_LEN and seg not in out:
            out.append(seg)
    return out


def _match_doc(
    *,
    code: str,
    routed_symbol: str,
    title: str,
    symbols: set[str],
    direction: str | None,
    catalysts: list[str],
    falsify: list[str],
) -> dict[str, Any] | None:
    """按标的归属及标题短语判定单条候选证据。"""
    if symbols and code not in symbols and routed_symbol not in symbols:
        return None
    hit_falsify = [s for s in _segments_of(falsify) if s in title]
    hit_catalyst = [s for s in _segments_of(catalysts) if s in title]
    if not symbols:
        matched = list(dict.fromkeys(hit_falsify + hit_catalyst))
        if not matched:
            return None
        return {"kind": "topic", "matched": matched, "why": "未映射标的的标题短语匹配"}
    if hit_falsify:
        kind, matched, why = "falsify", hit_falsify, "证伪短语命中"
    elif str(direction or "") == _DIRECTION_BEARISH:
        kind, matched, why = "falsify", hit_catalyst, "利空文档命中标的/催化短语"
    elif hit_catalyst:
        kind, matched, why = "catalyst", hit_catalyst, "催化短语命中"
    else:
        kind, matched, why = "catalyst", [], "文档显式映射标的"
    return {"kind": kind, "matched": matched, "why": why}


def _segments_of(items: Any) -> list[str]:
    out: list[str] = []
    for item in items or []:
        for seg in _segments(item):
            if seg not in out:
                out.append(seg)
    return out


def monthly_window_days(biz_date: _dt.date) -> int:
    """月度批的回看窗口 = 距上一个同月日批的天数 (含当日)。

    固定 30 天在 31 天月份会漏掉 1 天：10-01 批覆盖 09-02..10-01、11-01 批覆盖
    10-03..11-01 ⇒ 2026-10-02 的主链事件永不进催化日历 (2026-12-09 长线池专项
    审计 L-04)。按「上一次月批日」推导窗口，三种月份长度都恰好覆盖且不重叠。
    """
    month = biz_date.month - 1
    year = biz_date.year
    if month == 0:
        year, month = year - 1, 12
    day = biz_date.day
    while True:
        try:
            previous = _dt.date(year, month, day)
            break
        except ValueError:  # 上月没有这一天 (如 3-31 → 2-28/29), 逐日回退到月末
            day -= 1
    return max(1, (biz_date - previous).days)


def build_catalyst_calendar(
    cfg: Any,
    today: _dt.date | None = None,
    *,
    store: Any = None,
    window_days: int = 3,
) -> dict[str, Any]:
    """主链事件 → lt 假设催化/证伪命中 + 复核提醒.

    ``window_days`` = 回看自然日数 (含当日)。只读 documents / lt_hypotheses,
    不写池状态; 命中不可解析日期/脏行按跳过并留痕 (不炸批)。
    """
    from my_trader_pkg.intel.store import IntelStore

    biz_date = business_day(today)
    own = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        hyps = st.lt_hypotheses_list(status="active")
        by_code: dict[str, dict[str, Any]] = {}
        for h in hyps:
            code = str(h.get("code") or "")
            if code:
                by_code.setdefault(code, h)
        routed_symbols = {code: route_plain_to_xt_symbol(code) or code for code in by_code}

        hits: list[dict[str, Any]] = []
        topic_matches: list[dict[str, Any]] = []
        docs_seen = 0
        dates: list[str] = []
        for back in range(max(1, int(window_days))):
            d = biz_date - _dt.timedelta(days=back)
            docs = st.documents_on(d)
            docs_seen += len(docs)
            dates.append(d.isoformat())
            # 证据引用: 真实数据源读取 (源 + 参数摘要 + 业务日可复算)
            ref = record_evidence(
                make_data_evidence_id(source="intel.store.documents_on", args_digest=d.isoformat()),
                dim="sentiment",
                tool="intel.store.documents_on",
                source="data",
                claim=f"{d.isoformat()} 读取 {len(docs)} 条文档",
                trace=f"publish_date={d.isoformat()}",
                strength=STRENGTH_DATA,
            )
            for doc in docs:
                # 噪音文档不进催化判定 (2026-09-15 二轮审计 B5): 分类面判噪音 /
                # 数据面直插 (fund_hold/cninfo_rating 等, event_kind=噪音) 的文档
                # 只带标的映射不带事件语义，按标的匹配会为每码合成「文档显式
                # 映射标的」假催化命中 (fund_hold 一码一期 6 行)。
                if str(doc.get("event_kind") or "") == "噪音":
                    continue
                title = _TAG_RE.sub("", str(doc.get("title") or ""))
                if not title:
                    continue
                symbols = {str(s).strip().upper() for s in (doc.get("symbols") or [])}
                for code, hyp in by_code.items():
                    m = _match_doc(
                        code=code,
                        routed_symbol=routed_symbols[code],
                        title=title,
                        symbols=symbols,
                        direction=doc.get("direction"),
                        catalysts=hyp.get("catalysts") or [],
                        falsify=hyp.get("falsify") or [],
                    )
                    if m is None:
                        continue
                    evidence_rows = topic_matches if m["kind"] == "topic" else hits
                    evidence_rows.append(
                        {
                            "code": code,
                            "hypothesis_id": hyp.get("hypothesis_id"),
                            "date": d.isoformat(),
                            "kind": m["kind"],
                            "event_kind": doc.get("event_kind"),
                            "direction": doc.get("direction"),
                            "title": title[:160],
                            "matched": m["matched"],
                            "why": m["why"],
                            "evidence": [ref["evidence_id"]],
                        }
                    )

        reminders: list[dict[str, Any]] = []
        for code in sorted({h["code"] for h in hits}):
            code_hits = [h for h in hits if h["code"] == code]
            falsify_n = sum(1 for h in code_hits if h["kind"] == "falsify")
            # 证伪命中 → 逻辑复核入口 (§8.3 logic_broken 五查); 催化命中 → 确认入口
            action = "logic_review" if falsify_n else "catalyst_confirm"
            reminders.append(
                {
                    "code": code,
                    "hypothesis_id": code_hits[0].get("hypothesis_id"),
                    "action": action,
                    "hits_n": len(code_hits),
                    "falsify_n": falsify_n,
                }
            )

        # 证据链自检: 命中条目必须挂数据源证据 (无证据的提醒不得落盘)
        by_dim, strength = build_dim_evidence(
            [
                record_evidence(
                    make_data_evidence_id(source="intel.store.documents_on", args_digest=d),
                    dim="sentiment",
                    tool="intel.store.documents_on",
                    source="data",
                    claim=f"{d} 文档扫描",
                    trace=f"publish_date={d}",
                    strength=STRENGTH_DATA,
                )
                for d in dates
            ]
        )
        degraded = bool(hyps) and not hits
        report = {
            "date": biz_date.strftime("%Y%m%d"),
            "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "window_days": max(1, int(window_days)),
            "window": dates,
            "hypotheses_n": len(by_code),
            "docs_scanned_n": docs_seen,
            "hits_n": len(hits),
            "falsify_n": sum(1 for h in hits if h["kind"] == "falsify"),
            "hits": hits,
            "topic_matches": topic_matches,
            "reminders": reminders,
            "evidence_by_dim": by_dim,
            "evidence_strength": strength,
            "conclusion": "insufficient_data" if not hyps else ("no_hit" if not hits else "ok"),
        }
        cfg.lt_dir.mkdir(parents=True, exist_ok=True)
        path = cfg.lt_dir / f"catalyst_calendar_{biz_date.strftime('%Y%m%d')}.json"
        atomic_write_json(path, report)
        return {
            "ok": True,
            "degraded": degraded,
            "message": (
                f"催化日历: 活跃假设 {len(by_code)} 个 × 文档 {docs_seen} 条 "
                f"({dates[-1]}~{dates[0]}) → 命中 {len(hits)} 条 "
                f"(证伪 {report['falsify_n']}), 复核提醒 {len(reminders)} 条 → {path}"
            ),
            "stats": {
                "path": str(path),
                "hypotheses_n": len(by_code),
                "docs_scanned_n": docs_seen,
                "hits_n": len(hits),
                "falsify_n": report["falsify_n"],
                "conclusion": report["conclusion"],
            },
            "report": report,
        }
    finally:
        if own:
            st.close()


__all__ = ["build_catalyst_calendar"]
