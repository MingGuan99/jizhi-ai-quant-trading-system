"""空窗缺口探测与黄金源对账/漏采时效校准 (信息源扩容 SPEC §8.3/§8.4, B3/B4).

1. probe_gaps: 每快讯源最近 24h publish 直方图, 信息时段 (07:00-23:00)
   内 > gap_probe_minutes 的空洞 → **独立承载面** ``coverage_gap_probes``
   留痕 (每源每业务日一行) + WARNING 告警 (带 ``coverage_gap`` 标记) + 报告清单;
   缺口区间自动发起 L2 回补建议 (回补执行走 backfill CLI, 本模块只探测与留痕,
   不静默吞).

   为什么不再记 source_health (2026-10-06 普查 C-②): 旧实现写
   ``source_health(source, 'gap', …, ok=False, note='gaps:…')`` —— 覆盖空洞与
   「源采集失败」同面, 而它既不是采集 run 也不是源故障 (源在跑, 只是这段时间没有
   可发内容/抓取窗有洞), 且无处置路径 (``source_status`` 恒 0 行) ⇒ 生产实测
   62/62 行全 ``ok=0`` = 观测面 100% 恒红噪声。移出后 ``ok``/达标率/红黄牌三面
   均不再受染, 空洞本身照旧可查 (``IntelStore.coverage_gap_sources``) 可告警。
   **真故障面一字不动**: fetcher/run_batch 的 ``record_source_health`` 照常记红。

2. golden_source_report: 金标准源对账报告 (既有 CLI ``--golden`` 的兼容入口)。
   **2026-10-15 漏采/时效校准**: 改为**窗口化** + **五类互斥分类** —— 旧实现 SQL
   没有任何报表日期过滤 (``WHERE source_id IN (?,?,?) AND published_at!=''`` 全表),
   2025 年样本会进入 2026 年单日报表 (已隔离验证, 见契约 §0)。现在:
   - 统计窗 ``W = [start, end)`` 半开 CN (``collect_expected.window_bounds``), 正文
     逐字回显 start/end (可核性);
   - ``- 金标准条目: N`` 的 N = **窗内自身源入库条目数** (按 ``publish_date`` 落
     窗内自然日), 不再等于全表行数 (旧实现 2026-09-09 报表会数出全表 3 条);
   - 窗内应采条目按五类互斥分类 (契约 §4): 漏采 / 交叉覆盖 / 时间未知 / 迟采 / 准点。
   - 哨兵 ``"金标准源暂无条目"`` 当且仅当**本报表主体源** (``cfg.golden_source_ids``)
     在窗内既无应采条目、也无入库条目 (空窗不落盘, 与既有测试口径一致)。
   仍是兼容产物: 文件名 ``reports/golden_source_<biz_date>.md``、首行
   ``# 黄金源对账报告 <biz_date>`` 不变。

3. expected_items_report / calibration_report: 应采条目清单与漏采时效校准总表
   (契约 §5)。分类口径 = 契约 §4 (五类互斥, 优先级自上而下取第一个命中):
   漏采 → 交叉覆盖 → 时间未知 → 迟采 → 准点; 「迟采/准点」按时间精度分列
   (minute 走 ``calib_late_minutes`` 分钟判据, day **只判日粒度且不进延迟分布**)。

   降级模式 (``count_expected_items()==0`` 或窗内 0 条应采记录) 只给**窗口化后的
   入库事实面**, 显式写不可判原因 + 窗回显; **不给比率指标、不给延迟分布**
   (``documents.published_at`` 口径不保证为源侧发布时刻, 如 ``xinhua_roll`` 为采集
   时刻), 也不得读成「无漏采」。「全表 0 行 (未接线)」与「全表 >0 但窗内 0 行」是
   **两个不同**哨兵, 不得混同。

   口径权威: ``.task-private/intel-calib-20261015/CONTRACT.md`` §2/§4/§5。

4. calib_daily_reports (``--calib-daily``): **一次跑齐三份报表**, 共用一个 ``biz_date``
   (默认今日 CN 业务日), 供计划任务 ``mynautilustrader_intel_calib_report`` 日循环调用。
   四个单模式 (``--gaps/--golden/--expected/--calibration``) 的行为与产物路径**逐字不变**
   —— 本入口只是把三份报表在同一进程、同一业务日下串起来 (旧实现四个模式同属一个互斥组,
   一次调用只出一份 ⇒ 三份日报不成日均, 且三次分别取「今日」在跨零点时会落到两日)。
   失败语义: 任一份抛异常 ⇒ 打印失败原因 + 继续跑完其余份 (部分产物仍落盘, 便于当日归因)
   ⇒ 退出码 1 (非零, 绝不静默); 三份全部成功 ⇒ 0, 每份打印写出路径的**绝对路径**。
   空窗/未接线哨兵 (如 ``金标准源暂无条目``) 是**合法终态**(该报表本就不落盘, 与既有单模式
   口径一致): 打印 ``[SENTINEL]`` 行 + 汇总 ``[WARN]`` 行 (不静默), 但不算失败。

CLI: python -m my_trader_pkg.intel.gap_probe
     [--gaps|--golden|--expected|--calibration|--calib-daily] [--date] [--data-dir]
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import logging
import os
import sys
import tempfile
from datetime import date, timedelta
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

from my_trader_pkg.intel.collect_expected import (
    PRECISION_MINUTE,
    PRECISION_NONE,
    window_bounds,
)
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.common.tz_utils import CN_TZ

logger = logging.getLogger("intel.gap_probe")

# 快讯类源 (有 published_at 分钟级 PIT 的源)
#
# 2026-10-06 决策 1 同步 (documents.source_id 归属变更): ``gov_flash`` 不再是四路
# 合并的**唯一**承载面 —— URL 归属落进 :func:`sources_catalog.sid_from_url` 后,
# 新浪与华尔街见闻两路各自成为独立 ``source_id``。若本表不补, 那两路在探测面
# **完全消失** (旧实现靠 gov_flash 一行兜住)。
# 本表**保留 gov_flash**: 它仍是「判不出 URL」的**残余桶** (e.g. 合成
# ``gov-flash://<title>`` 键), 残余行同样是真快讯流, 不是空桶。
_FLASH_SOURCES = (
    "gov_flash",
    "jin10",
    "sina",
    "sina_roll",
    "em_724",
    "ths_flash",
    "wscn",
    "xinhua_roll",
)

# ---- 五类互斥分类 (契约 §4; 元组顺序 = 优先级自上而下, 报表按此顺序回显) ----
MISSED = "漏采"
CROSS_COVERED = "交叉覆盖"
TIME_UNKNOWN = "时间未知"
LATE = "迟采"
ON_TIME = "准点"
CLASSES = (MISSED, CROSS_COVERED, TIME_UNKNOWN, LATE, ON_TIME)

#: 黄金源空窗早退哨兵 (既有测试与外部消费方按字面核, 不得改字)
SENTINEL_GOLDEN_EMPTY = "金标准源暂无条目"

#: 应采清单未接线哨兵 (``count_expected_items() == 0``)
SENTINEL_NOT_WIRED = "应采清单未接线(全局 0 行)"
#: 窗内无应采记录哨兵 (全表 >0 行, 但窗内 0 行)
#:
#: 2026-10-15 Lead 收口: 原 ``calibration_report`` 另有一个「应采清单为空」串 —— 它
#: 单看字面**无法区分**「未接线」与「窗内无记录」两态 (都是"空"), 与
#: ``expected_items_report`` 的判读口径不同源。现统一为**两态两串**, 全模块只用本
#: 两条常量; 两者都不得读成「无漏采」。
SENTINEL_NO_WINDOW_RECORDS = "窗口内无应采记录"


def probe_gaps(st: IntelStore, cfg: IntelConfig, now: _dt.datetime) -> dict[str, Any]:
    """最近 24h 快讯 publish 空洞探测. 返回 {source: [gap_start,...]}.

    空洞只落**独立承载面** (``coverage_gap_probes`` + WARNING), 不写
    ``source_health`` —— 覆盖空洞不是源失败 (2026-10-06 普查 C-②, 见模块 docstring);
    真故障仍由 fetcher 侧的 ``record_source_health`` 记红。
    """
    start = (now - timedelta(hours=24)).astimezone(CN_TZ)
    result: dict[str, Any] = {}
    notes: dict[str, str] = {}
    info_start = _dt.time.fromisoformat(cfg.info_start)
    info_end = _dt.time.fromisoformat(cfg.info_end)
    probed_at = now.astimezone(CN_TZ).isoformat(timespec="seconds")
    for source in _FLASH_SOURCES:
        rows = st.query_rows(
            "SELECT published_at FROM documents WHERE source_id=? AND published_at>=? "
            "AND published_at!='' ORDER BY published_at",
            (source, start.isoformat()),
        )
        stamps = sorted(
            {
                _dt.datetime.fromisoformat(str(r["published_at"])).astimezone(CN_TZ)
                for r in rows
                if str(r["published_at"])
            }
        )
        gaps: list[str] = []
        prev = start
        for ts in stamps:
            gap_min = (ts - prev).total_seconds() / 60.0
            # 只判信息时段内的洞 (夜间 23:00-07:00 属设计真空, 不告警)
            mid = prev + (ts - prev) / 2
            if gap_min > cfg.gap_probe_minutes and info_start <= mid.time() <= info_end:
                gaps.append(
                    f"{prev.isoformat(timespec='minutes')} ~ {ts.isoformat(timespec='minutes')} ({gap_min:.0f}min)"
                )
            prev = ts
        tail = (now.astimezone(CN_TZ) - prev).total_seconds() / 60.0
        if stamps and tail > cfg.gap_probe_minutes and info_start <= prev.time() <= info_end:
            gaps.append(f"{prev.isoformat(timespec='minutes')} ~ now ({tail:.0f}min)")
        # 2026-10-06 决策 1 同步: 「窗口内 0 行」与「窗口内有行且无洞」**不是同一结论**。
        # 旧行为对两者都留 ``gap_count=0`` —— 源被清空 / 归属漂移时看起来与「健康」
        # 完全一样, 是**假绿** (审计指出的风险面)。此处把前者显式化为 note, 从留痕
        # 与告警两侧都可区分 (``coverage_gap_probes`` 有 gap_note 列)。
        if not stamps:
            notes[source] = (
                f"window_empty: 近 24h 该 source_id 无任何 published_at 行 "
                f"(起始 {start.isoformat(timespec='minutes')}) —— 不可判为无洞, 见决策 1 口径"
            )
            logger.warning("覆盖空洞不可判 (window_empty) %s: %s", source, notes[source])
        result[source] = gaps
        st.record_coverage_probe(
            source, now.date(), gaps, probed_at=probed_at, note=notes.get(source, "")
        )
        if gaps:
            logger.warning(
                "覆盖空洞(coverage_gap) %s: %s (已记 coverage_gap_probes, 不计源失败)",
                source,
                "; ".join(gaps[:3]),
            )
    return result


# ============================================================================
# 统计窗与应采条目分类 (契约 §2/§4)
# ============================================================================


def _window(cfg: IntelConfig, biz_date: date) -> tuple[str, str]:
    """统计窗 ``[start, end)`` (契约 §2); 天数取 ``cfg.calib_window_days``."""
    days = int(getattr(cfg, "calib_window_days", 1) or 1)
    return window_bounds(biz_date, days=days)


def _prefix_chars(cfg: IntelConfig) -> int:
    return int(getattr(cfg, "calib_title_prefix_chars", 20) or 20)


def _parse_cn(value: str) -> _dt.datetime | None:
    """ISO 串 → CN 时区 datetime; 空/不可解析 ⇒ None (调用方按不可判处理).

    解析实现复用时间语义唯一权威 ``common.tz_utils.parse_iso_cn``
    （``authority_sources.md``：外部时间串一律过该入口），不再自持
    ``fromisoformat`` + ``except ValueError: return None`` 的 fail-open 副本。
    """
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    text = str(value or "").strip()
    if not text:
        return None
    return parse_iso_cn(text)


def _self_hits(st: IntelStore, item: dict[str, Any], prefix_chars: int) -> list[dict[str, Any]]:
    """条目**自身源**命中行 (契约 §4.1)。

    ``item_key`` 以 ``http`` 开头 ⇒ 比 ``documents.url``; 否则比标题前
    ``prefix_chars`` 字。**刻意不加窗口谓词**: 条目在窗内被再次暴露但此前已入库
    属「已采」(延迟 ≤ 0 ⇒ 准点), 不得因入库日不在窗内就判成漏采。
    按 ``ingested_at`` 升序 ⇒ 取首行即**最早入库**时刻。
    """
    source_id = str(item.get("source_id") or "")
    item_key = str(item.get("item_key") or "")
    if item_key.startswith("http"):
        return st.query_rows(
            "SELECT doc_id,title,url,ingested_at FROM documents "
            "WHERE source_id=? AND url=? ORDER BY ingested_at",
            (source_id, item_key),
        )
    title = str(item.get("title") or "")
    return st.query_rows(
        "SELECT doc_id,title,url,ingested_at FROM documents "
        "WHERE source_id=? AND substr(title,1,?)=substr(?,1,?) ORDER BY ingested_at",
        (source_id, prefix_chars, title, prefix_chars),
    )


def _has_cross_cover(
    st: IntelStore, item: dict[str, Any], prefix_chars: int, start: str, cross_end: str
) -> bool:
    """是否存在**其它 source_id** 的同题窗内入库 (契约 §4.3 交叉覆盖)."""
    prefix = str(item.get("title") or "")[:prefix_chars]
    if not prefix:
        # 标题前缀为空 ⇒ 无法构成「同题」判据 (契约要求前缀非空)
        return False
    rows = st.query_rows(
        "SELECT doc_id FROM documents WHERE source_id!=? AND substr(title,1,?)=? "
        "AND ingested_at>=? AND ingested_at<? LIMIT 1",
        (str(item.get("source_id") or ""), prefix_chars, prefix, start, cross_end),
    )
    return bool(rows)


def _classify_window(
    st: IntelStore, cfg: IntelConfig, items: list[dict[str, Any]], start: str, end: str
) -> dict[str, Any]:
    """逐条分类 (契约 §4; 五类互斥 + 非互斥补充计数)."""
    prefix_chars = _prefix_chars(cfg)
    late_minutes = float(getattr(cfg, "calib_late_minutes", 60) or 60)
    recall_hours = int(getattr(cfg, "golden_recall_hours", 24) or 24)
    cross_end = (_dt.datetime.fromisoformat(end) + timedelta(hours=recall_hours)).isoformat()
    counts = {name: 0 for name in CLASSES}
    late_minute = late_day = ontime_minute = ontime_day = 0
    non_minute = 0
    backfilled = 0
    delays: list[float] = []
    records: list[dict[str, Any]] = []
    for item in items:
        precision = str(item.get("time_precision") or PRECISION_NONE)
        listed = str(item.get("listed_at") or "")
        if precision != PRECISION_MINUTE:
            non_minute += 1
        hits = _self_hits(st, item, prefix_chars)
        hit = hits[0] if hits else None
        delay_min: float | None = None
        if hit is None:
            # 优先级 1/2: 无自身命中 → 交叉覆盖 或 漏采
            if _has_cross_cover(st, item, prefix_chars, start, cross_end):
                cls = CROSS_COVERED
                evidence = f"其它源同题入库, ingested_at ∈ [{start}, {cross_end})"
            else:
                cls = MISSED
                evidence = "无自身入库命中, 且无其它源同题窗内入库"
        else:
            ingested = str(hit.get("ingested_at") or "")
            # 窗后回补仍算「已采」(契约 §4.1), 只另计非互斥观测
            if ingested and ingested >= end:
                backfilled += 1
            if precision == PRECISION_NONE or not listed:
                # 优先级 3: 有自身命中但无可用源侧时间 ⇒ 时效不可判 (禁反推)
                cls = TIME_UNKNOWN
                evidence = "无可用源侧时间 (listed_at 空 / precision=none), 时效不可判"
            elif precision == PRECISION_MINUTE:
                ingested_dt = _parse_cn(ingested)
                listed_dt = _parse_cn(listed)
                if ingested_dt is None or listed_dt is None:
                    cls = TIME_UNKNOWN
                    evidence = "时间不可解析 (ingested_at/listed_at), 时效不可判"
                else:
                    delay_min = (ingested_dt - listed_dt).total_seconds() / 60.0
                    delays.append(delay_min)
                    if delay_min > late_minutes:
                        cls = LATE
                        late_minute += 1
                    else:
                        cls = ON_TIME
                        ontime_minute += 1
                    evidence = f"delay_min={delay_min:.0f} (判据 {late_minutes:.0f}min)"
            else:
                # 优先级 4/5: day 档**只判日粒度**, 禁把该日起点代入分钟公式
                listed_date = listed[:10]
                ingested_date = ingested[:10]
                if ingested_date > listed_date:
                    cls = LATE
                    late_day += 1
                else:
                    cls = ON_TIME
                    ontime_day += 1
                evidence = f"日粒度: listed_date={listed_date} ingested_date={ingested_date}"
        counts[cls] += 1
        records.append({"item": item, "cls": cls, "evidence": evidence, "delay_min": delay_min})
    delays.sort()
    return {
        "records": records,
        "counts": counts,
        "total": len(items),
        "late_minute": late_minute,
        "late_day": late_day,
        "ontime_minute": ontime_minute,
        "ontime_day": ontime_day,
        "non_minute": non_minute,
        "backfilled": backfilled,
        "delays": delays,
        "cross_end": cross_end,
    }


def _unpaired_window_docs(
    st: IntelStore, cfg: IntelConfig, items: list[dict[str, Any]], start: str, end: str
) -> int:
    """「窗内入库但不在应采清单」条数 (契约 §4.4 非互斥观测面)。

    **自身源** = ``cfg.golden_source_ids`` ∪ 窗内应采条目出现过的 source_id (前者保证
    「增源已生效但清单未覆盖」也被计入); documents 按 ``publish_date`` 落窗内自然日。
    配对判据与自身命中同源: url 键比 ``documents.url``, 否则比标题前缀。
    """
    prefix_chars = _prefix_chars(cfg)
    by_source: dict[str, list[dict[str, Any]]] = {
        str(src): [] for src in getattr(cfg, "golden_source_ids", ()) or ()
    }
    for item in items:
        by_source.setdefault(str(item.get("source_id") or ""), []).append(item)
    source_ids = sorted(by_source)
    if not source_ids:
        return 0
    placeholders = ",".join("?" * len(source_ids))
    # 先落变量再传参: 调用点不出现 string-based query construction; 值全部走参数元组,
    # SQL 文本里注入的只是 "?" 占位符 ⇒ 非拼接注入 (同 scripts/repair_theme_member_dual_form.py 先例)。
    sql = (
        "SELECT doc_id,source_id,url,title FROM documents "
        f"WHERE source_id IN ({placeholders}) AND publish_date>=? AND publish_date<?"  # nosec B608
    )
    rows = st.query_rows(sql, (*source_ids, start[:10], end[:10]))
    unpaired = 0
    for row in rows:
        candidates = by_source.get(str(row.get("source_id") or ""), ())
        matched = False
        for item in candidates:
            key = str(item.get("item_key") or "")
            if key.startswith("http"):
                if str(row.get("url") or "") == key:
                    matched = True
                    break
            elif (
                str(row.get("title") or "")[:prefix_chars]
                == str(item.get("title") or "")[:prefix_chars]
            ):
                matched = True
                break
        if not matched:
            unpaired += 1
    return unpaired


def _classify(
    st: IntelStore, cfg: IntelConfig, items: list[dict[str, Any]], start: str, end: str
) -> dict[str, Any]:
    """分类 + 补充计数 (契约 §4 全量口径)."""
    result = _classify_window(st, cfg, items, start, end)
    result["unpaired"] = _unpaired_window_docs(st, cfg, items, start, end)
    return result


# ============================================================================
# 窗口化 documents 事实面 (降级模式 / 计数)
# ============================================================================


def _window_doc_counts(
    st: IntelStore, source_ids: Iterable[str], start: str, end: str
) -> list[dict[str, Any]]:
    ids = [str(s) for s in source_ids]
    if not ids:
        return []
    placeholders = ",".join("?" * len(ids))
    # 同 _unpaired_window_docs: f-string 只注入 "?" 占位符, 值走参数元组 (非拼接注入)。
    sql = (
        "SELECT source_id,COUNT(*) c FROM documents "
        f"WHERE source_id IN ({placeholders}) AND publish_date>=? AND publish_date<? "  # nosec B608
        "GROUP BY source_id ORDER BY source_id"
    )
    return st.query_rows(sql, (*ids, start[:10], end[:10]))


def _window_docs_total(st: IntelStore, source_ids: Iterable[str], start: str, end: str) -> int:
    return sum(int(row["c"]) for row in _window_doc_counts(st, source_ids, start, end))


def _window_doc_detail(
    st: IntelStore, source_ids: Iterable[str], start: str, end: str, *, limit: int = 50
) -> list[dict[str, Any]]:
    ids = [str(s) for s in source_ids]
    if not ids:
        return []
    placeholders = ",".join("?" * len(ids))
    # 同 _window_doc_counts: 先落变量, 值走参数元组 (含末尾 LIMIT ?)。
    sql = (
        "SELECT doc_id,source_id,publish_date,title FROM documents "
        f"WHERE source_id IN ({placeholders}) AND publish_date>=? AND publish_date<? "  # nosec B608
        "ORDER BY publish_date, doc_id LIMIT ?"
    )
    return st.query_rows(sql, (*ids, start[:10], end[:10], limit))


# ============================================================================
# 产物渲染 (契约 §5)
# ============================================================================


def _write_report(cfg: IntelConfig, filename: str, lines: list[str]) -> str:
    """原子落盘并返回路径.

    临时名必须短：旧实现给 <filename>.tmp.<19 位 ns>，在门禁更深一层的 run 目录下
    会把路径顶过 Windows MAX_PATH(260) ⇒ write_text 抛 FileNotFoundError
    （2026-10-22 L3 批量跑实测 261 字符复现；隔离跑路径较短故偶绿）。
    mkstemp 的 8 字符随机名把临时路径压回安全区，且仍保证唯一与原子替换。
    """
    report_dir = cfg.report_dir
    report_dir.mkdir(parents=True, exist_ok=True)
    path = report_dir / filename
    fd, tmp_name = tempfile.mkstemp(prefix=".rpt_", dir=str(report_dir))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write("\n".join(lines))
        os.replace(tmp_name, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise
    return str(path)


def _window_line(cfg: IntelConfig, start: str, end: str) -> str:
    days = int(getattr(cfg, "calib_window_days", 1) or 1)
    return f"- 统计窗: [{start}, {end}) (days={days}, 半开 CN)"


def _counts_line(counts: dict[str, int]) -> str:
    return " ".join(f"{name}={counts[name]}" for name in CLASSES)


def _eligibility_suffix(item: dict[str, Any]) -> str:
    """``eligible=False`` 条目的成因后缀 (契约 §4.4): 延后采集 vs 从未看见必须可分辨.

    ``eligible`` 只作观测标注、**不参与**五类判据 (窗口内暴露但未入库即漏采); 该后缀
    让「预算/已知/越窗挡掉」这类**延后采集**在清单里一眼可见。
    """
    if bool(item.get("eligible", 1)):
        return ""
    note = str(item.get("note") or "")
    # 用 " ; " 而非 " | " 作分隔: 应采清单行是 ``... | 条目 | 证据`` 的 4 段格式,
    # 追加 " | " 会把行切成 5 段、破坏按段解析 (tests 的 _item_lines)。
    return f" ; eligible=False note={note}" if note else " ; eligible=False"


def _missed_not_fetched(result: dict[str, Any]) -> int:
    """漏采中「本轮未进入详情抓取」(``eligible=False``) 的条数 (契约 §4.4)."""
    return sum(
        1
        for rec in result["records"]
        if rec["cls"] == MISSED and not bool(rec["item"].get("eligible", 1))
    )


def _supplement_line(result: dict[str, Any]) -> str:
    return (
        f"- 补充计数: 迟采(分钟级)={result['late_minute']} 迟采(日粒度)={result['late_day']} "
        f"准点(分钟级)={result['ontime_minute']} 准点(日粒度)={result['ontime_day']} "
        f"时间精度非分钟级={result['non_minute']} 窗后回补={result['backfilled']} "
        f"漏采(未进入本轮抓取)={_missed_not_fetched(result)} "
        f"窗内入库但不在应采清单={result['unpaired']}"
    )


def _delay_line(result: dict[str, Any]) -> str:
    """延迟分布 —— **仅 minute 精度样本**; day/none 样本不得混入 (契约 §4.2/§5⑤)."""
    delays = result["delays"]
    if not delays:
        return "- 延迟分布 (仅 minute 精度样本): 无可判样本"
    n = len(delays)
    p50 = delays[n // 2]
    p95 = delays[min(n - 1, int(n * 0.95))]
    return (
        f"- 延迟分布 (仅 minute 精度样本, n={n}): p50={p50:.0f} p95={p95:.0f} max={delays[-1]:.0f}"
    )


def _fact_surface_lines(
    st: IntelStore, source_ids: Iterable[str], start: str, end: str
) -> list[str]:
    """降级模式唯一允许给的面: 窗口化后的入库事实面 (契约 §5⑦)."""
    lines = ["- 窗口化入库事实面 (自身源 documents 按 publish_date 落窗内自然日):"]
    rows = _window_doc_counts(st, source_ids, start, end)
    if not rows:
        lines.append("  - (窗内 0 条)")
        return lines
    for row in rows:
        lines.append(f"  - {row['source_id']}: {int(row['c'])} 条")
    return lines


def _degraded_lines(
    st: IntelStore,
    cfg: IntelConfig,
    biz_date: date,
    start: str,
    end: str,
    *,
    total_expected: int,
    source_ids: Iterable[str],
) -> list[str]:
    """降级模式正文 (禁比率/禁延迟分布/显式不可判原因; 契约 §5⑦)."""
    lines = [f"# 漏采与时效校准报告 {biz_date.isoformat()}", "", _window_line(cfg, start, end)]
    if total_expected == 0:
        lines.append(f"- 应采清单未接线(全局 0 行): {start} ~ {end}")
        lines.append(
            "- 不可判原因: expected_items 全表 0 行 ⇒ 无「应采」事实面可比对, "
            "漏采/交叉覆盖/时效(迟采/准点)一律不可判"
        )
    else:
        lines.append(f"- 窗口内无应采记录: {start} ~ {end} (全表 {total_expected} 行)")
        lines.append("- 不可判原因: 窗内应采条目 0 条 ⇒ 漏采/交叉覆盖/时效(迟采/准点)一律不可判")
    lines.append(
        "- 禁则: 本报告不给任何比率指标, 也不给延迟分布 "
        "(documents.published_at 口径不保证为源侧发布时刻, 如 xinhua_roll 为采集时刻); "
        "上述「不可判」**不得**读成「已达标/无漏采」"
    )
    lines += _fact_surface_lines(st, source_ids, start, end)
    return lines


def _item_label(item: dict[str, Any]) -> str:
    return str(item.get("title") or item.get("item_key") or "")


def expected_items_report(st: IntelStore, cfg: IntelConfig, biz_date: date) -> str:
    """应采条目清单 → ``reports/expected_items_<biz_date>.md`` (契约 §5).

    逐条一行 (源 / 定位时间(+精度) / 条目 / 分类 / 命中证据)。窗内 0 条**不落盘**,
    返回显式哨兵; **全表 0 行**与**窗内 0 行**是两个不同哨兵 (都不得读成「无漏采」)。
    """
    start, end = _window(cfg, biz_date)
    total_expected = st.count_expected_items()
    items = st.expected_items_in_window(start=start, end=end)
    if not items:
        if total_expected == 0:
            return f"{SENTINEL_NOT_WIRED}: {start} ~ {end}"
        return f"{SENTINEL_NO_WINDOW_RECORDS}: {start} ~ {end}"
    result = _classify(st, cfg, items, start, end)
    lines = [
        f"# 应采条目清单 {biz_date.isoformat()}",
        "",
        _window_line(cfg, start, end),
        f"- 应采条目: {len(items)} (窗内; 全表 {total_expected} 行)",
        f"- 五类互斥: {_counts_line(result['counts'])}",
        "",
    ]
    for rec in result["records"]:
        item = rec["item"]
        lines.append(
            f"- [{rec['cls']}] {item['source_id']} | {item['window_time']} "
            f"({item['time_precision']}) | {_item_label(item)} | {rec['evidence']}"
            f"{_eligibility_suffix(item)}"
        )
    return _write_report(cfg, f"expected_items_{biz_date.isoformat()}.md", lines)


def calibration_report(st: IntelStore, cfg: IntelConfig, biz_date: date) -> str:
    """漏采与时效校准总表 → ``reports/calibration_<biz_date>.md`` (契约 §5).

    正常模式含: 窗回显 / 五类互斥计数 / 召回=((应采-漏采)/应采) / 按源分表 /
    延迟分布 (仅 minute 精度样本) / 补充计数 (两档分列) / 漏采与交叉覆盖清单。
    降级模式 (全表 0 行, 或窗内 0 条应采记录) 只给窗口化入库事实面 + 不可判原因。
    """
    start, end = _window(cfg, biz_date)
    golden_ids = tuple(str(s) for s in cfg.golden_source_ids)
    total_expected = st.count_expected_items()
    items = st.expected_items_in_window(start=start, end=end)
    if not items:
        if _window_docs_total(st, golden_ids, start, end) == 0:
            # 两态两串 (2026-10-15 Lead 收口): 不再返回含义含混的「应采清单为空」，
            # 与 expected_items_report 走同一对常量。
            if total_expected == 0:
                return f"{SENTINEL_NOT_WIRED}: {start} ~ {end}"
            return f"{SENTINEL_NO_WINDOW_RECORDS}: {start} ~ {end}"
        lines = _degraded_lines(
            st, cfg, biz_date, start, end, total_expected=total_expected, source_ids=golden_ids
        )
        return _write_report(cfg, f"calibration_{biz_date.isoformat()}.md", lines)

    result = _classify(st, cfg, items, start, end)
    counts = result["counts"]
    recall = (result["total"] - counts[MISSED]) / result["total"]
    lines = [
        f"# 漏采与时效校准报告 {biz_date.isoformat()}",
        "",
        _window_line(cfg, start, end),
        f"- 应采条目: {result['total']} (窗内; 全表 {total_expected} 行)",
        f"- 五类互斥: {_counts_line(counts)}",
        f"- 召回: {recall:.1%} (=(应采-漏采)/应采)",
        "- 按源分表:",
        "| 源 | 应采 | 漏采 | 交叉覆盖 | 时间未知 | 迟采 | 准点 | 召回 |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    per_source: dict[str, dict[str, int]] = {}
    for rec in result["records"]:
        src = str(rec["item"].get("source_id") or "")
        bucket = per_source.setdefault(src, {name: 0 for name in CLASSES})
        bucket[rec["cls"]] += 1
    for src in sorted(per_source):
        bucket = per_source[src]
        src_total = sum(bucket.values())
        src_recall = (src_total - bucket[MISSED]) / src_total
        lines.append(
            f"| {src} | {src_total} | {bucket[MISSED]} | {bucket[CROSS_COVERED]} | "
            f"{bucket[TIME_UNKNOWN]} | {bucket[LATE]} | {bucket[ON_TIME]} | {src_recall:.1%} |"
        )
    lines.append(_delay_line(result))
    lines.append(_supplement_line(result))
    for cls in (MISSED, CROSS_COVERED):
        group = [rec for rec in result["records"] if rec["cls"] == cls]
        lines.append(f"- {cls}清单 ({len(group)} 条):")
        if not group:
            lines.append("  - (无)")
        for rec in group:
            item = rec["item"]
            lines.append(
                f"  - {item['source_id']} | {item['window_time']} | {_item_label(item)}"
                f"{_eligibility_suffix(item)}"
            )
    return _write_report(cfg, f"calibration_{biz_date.isoformat()}.md", lines)


def golden_source_report(st: IntelStore, cfg: IntelConfig, biz_date: date) -> str:
    """金标准源对账报告 (窗口化 + 五类互斥) → ``reports/golden_source_<biz_date>.md``.

    兼容入口 (既有 CLI ``--golden`` 与既有断言): 产物文件名 / 首行标题 / 空窗哨兵
    ``"金标准源暂无条目"`` 不破。``- 金标准条目: N`` 的 N = **窗内自身源入库条目数**
    (按 ``publish_date`` 落窗内自然日), 窗内应采条目按契约 §4 五类互斥分类。

    哨兵判据按本报表主体口径: 窗内 ``cfg.golden_source_ids`` 既无应采条目、也无入库
    条目 ⇒ 不落盘返回哨兵 (空窗不落空报告)。清单未接线时只给窗口化入库事实面。
    """
    start, end = _window(cfg, biz_date)
    golden_ids = tuple(str(s) for s in cfg.golden_source_ids)
    items = st.expected_items_in_window(source_ids=golden_ids, start=start, end=end)
    n_docs = _window_docs_total(st, golden_ids, start, end)
    if not items and n_docs == 0:
        return SENTINEL_GOLDEN_EMPTY
    total_expected = st.count_expected_items()
    lines = [
        f"# 黄金源对账报告 {biz_date.isoformat()}",
        "",
        _window_line(cfg, start, end),
        f"- 金标准条目: {n_docs}",
    ]
    if not items:
        if total_expected == 0:
            lines.append("- 应采清单未接线(全局 0 行): 漏采/交叉覆盖/时效不可判")
        else:
            lines.append(f"- 窗口内无应采记录: 漏采/交叉覆盖/时效不可判 (全表 {total_expected} 行)")
        lines.append(
            "- 不可判原因: 窗内无应采条目可比对; documents.published_at 口径不保证为源侧"
            "发布时刻 (如 xinhua_roll 为采集时刻) ⇒ 不给比率指标与延迟分布"
        )
        lines.append("- 窗内金标准源入库明细:")
        detail = _window_doc_detail(st, golden_ids, start, end)
        if not detail:
            lines.append("  - (窗内 0 条)")
        for row in detail:
            lines.append(
                f"  - {row['source_id']} | {row['publish_date']} | {str(row['title'])[:60]}"
            )
    else:
        result = _classify(st, cfg, items, start, end)
        lines.append(f"- 窗内应采条目: {result['total']}")
        lines.append(f"- 五类互斥: {_counts_line(result['counts'])}")
        lines.append(_supplement_line(result))
        for cls in (MISSED, CROSS_COVERED):
            group = [rec for rec in result["records"] if rec["cls"] == cls]
            lines.append(f"- {cls}清单 ({len(group)} 条):")
            if not group:
                lines.append("  - (无)")
            for rec in group:
                item = rec["item"]
                lines.append(
                    f"  - {item['source_id']} | {item['window_time']} | {_item_label(item)}"
                )
    return _write_report(cfg, f"golden_source_{biz_date.isoformat()}.md", lines)


#: ``--calib-daily`` 的三份报表执行顺序 (黄金源对账 → 应采清单 → 漏采时效校准)。
#: 顺序只影响打印与失败记账顺序; 三份**共用同一** ``biz_date`` 与同一 IntelStore 连接。
CALIB_DAILY_STEPS: tuple[str, ...] = ("golden", "expected", "calibration")

#: 报表 kind → 单模式函数 (与四个 CLI 模式**同源**: 不复制报表实现, 只做编排)。
_CALIB_DAILY_REPORTERS = {
    "golden": golden_source_report,
    "expected": expected_items_report,
    "calibration": calibration_report,
}


def calib_daily_reports(st: IntelStore, cfg: IntelConfig, biz_date: date) -> int:
    """一次跑齐三份报表 (同一 ``biz_date``); 任一失败返回 1 (非零, 不静默).

    供计划任务 ``mynautilustrader_intel_calib_report`` 日循环调用 (SPEC 20261015)。
    与四个单模式**并存且不改其行为**: 本函数只串联既有 :func:`golden_source_report` /
    :func:`expected_items_report` / :func:`calibration_report`, 产物文件名与路径逐字不变。

    返回码契约 (本入口自有; 四个单模式仍是「成功/哨兵都返 0」):

    - ``0`` = 三份报表全部跑完 —— 落盘或**合法哨兵**(空窗/未接线, 该份本就不落盘);
    - ``1`` = 至少一份抛异常 (打印 ``[FAIL]`` + 异常类型/正文, 并**继续**跑完其余份,
      使部分产物仍落盘便于当日归因)。

    不静默: 每份都打印一行 —— 落盘打 ``[OK] ... <绝对路径>``, 哨兵打
    ``[SENTINEL]``, 末行按哨兵份数打 ``[WARN] 未落盘 n/3`` 汇总; 同时走 logger
    (pythonw 下 stdout 不可见, 日志文件是计划任务的实际观测面)。
    """
    failed: list[str] = []
    sentinels: list[str] = []
    for kind in CALIB_DAILY_STEPS:
        try:
            result = str(_CALIB_DAILY_REPORTERS[kind](st, cfg, biz_date))
        except Exception as exc:  # 单份失败必须记账后继续其余份
            failed.append(kind)
            logger.exception("校准日报 %s 生成失败", kind)
            print(f"[FAIL] calib-daily {kind}: {type(exc).__name__}: {exc}", file=sys.stderr)
            continue
        if result.endswith(".md"):
            # 计划任务侧要绝对路径 (bat 的 CWD 不是数据根, 相对路径无法直接核产物)
            path = str(Path(result).resolve())
            logger.info("校准日报 %s: %s", kind, path)
            print(f"[OK] calib-daily {kind}: {path}")
        else:
            sentinels.append(kind)
            logger.info("校准日报 %s 未落盘 (合法哨兵态): %s", kind, result)
            print(f"[SENTINEL] calib-daily {kind}: {result}")
    if sentinels:
        # 哨兵不是失败, 但「三份都没落盘」必须一眼可见 (防被读成「今日无漏采」)
        print(
            f"[WARN] calib-daily 未落盘 {len(sentinels)}/{len(CALIB_DAILY_STEPS)} 份 (行情/清单空窗)"
        )
    if failed:
        print(
            f"[FAIL] calib-daily 失败 {len(failed)}/{len(CALIB_DAILY_STEPS)} 份: "
            f"{'/'.join(failed)}",
            file=sys.stderr,
        )
        return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 空窗缺口探测/黄金源对账/漏采时效校准")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--gaps", action="store_true", help="缺口探测 (默认)")
    mode.add_argument("--golden", action="store_true", help="黄金源对账报告 (窗口化+五类)")
    mode.add_argument("--expected", action="store_true", help="应采条目清单")
    mode.add_argument("--calibration", action="store_true", help="漏采与时效校准总表")
    mode.add_argument(
        "--calib-daily",
        action="store_true",
        help="一次跑齐三份报表 (同一业务日; 任一失败非零退出)",
    )
    parser.add_argument("--date", default="", help="业务日 YYYY-MM-DD (默认今日)")
    parser.add_argument("--data-dir", default="")
    args = parser.parse_args(argv)

    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging()
    from my_trader_pkg.env_utils import scoped_env
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.store import IntelStore

    def _body() -> int:
        cfg = IntelConfig.from_env()
        st = IntelStore(cfg.db_path)
        try:
            if args.calib_daily:
                from my_trader_pkg.common.tz_utils import now_cn

                biz = date.fromisoformat(args.date) if args.date else business_day(now=now_cn())
                return calib_daily_reports(st, cfg, biz)
            if args.golden or args.expected or args.calibration:
                from my_trader_pkg.common.tz_utils import now_cn

                biz = date.fromisoformat(args.date) if args.date else business_day(now=now_cn())
                if args.golden:
                    logger.info("黄金源对账: %s", golden_source_report(st, cfg, biz))
                elif args.expected:
                    logger.info("应采条目清单: %s", expected_items_report(st, cfg, biz))
                else:
                    logger.info("漏采与时效校准: %s", calibration_report(st, cfg, biz))
            else:
                r = probe_gaps(st, cfg, _dt.datetime.now(tz=CN_TZ))
                total = sum(len(g) for g in r.values())
                logger.info("缺口探测: %s 源 %d 个洞", len(r), total)
        finally:
            st.close()
        return 0

    if args.data_dir:
        with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
            return _body()
    return _body()


if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "CALIB_DAILY_STEPS",
    "CLASSES",
    "CROSS_COVERED",
    "LATE",
    "MISSED",
    "ON_TIME",
    "SENTINEL_GOLDEN_EMPTY",
    "SENTINEL_NOT_WIRED",
    "SENTINEL_NO_WINDOW_RECORDS",
    "TIME_UNKNOWN",
    "calib_daily_reports",
    "calibration_report",
    "expected_items_report",
    "golden_source_report",
    "main",
    "probe_gaps",
]
