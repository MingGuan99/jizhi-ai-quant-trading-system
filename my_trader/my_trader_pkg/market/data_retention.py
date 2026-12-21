"""R6-07：数据保留治理（quotes K线池保留 + K线缺口巡检 + 启用 fail-visible 闸）。

**2026-10-06 用户裁决后 quotes 整日分区删除已关停** —— 裁决原文：「信息系统采集的历史
数据不能删除，需要长期保留，方便回测策略使用，所有的模块必须遵守这个裁决。」
``data/quotes`` 的 ``symbol=*/date=*`` 整日 hive 分区正是 K 线**回测底座**，属该裁决
直接命中的采集历史 ⇒ :func:`sweep_quotes_retention` **不再执行任何 ``shutil.rmtree``**
（旧实现按 ``keep_days`` 删超期 date 分区，删除点已整体移除；静态守卫见
``tests/test_market_quotes_history_no_delete_20261006.py``）。``keep_days`` 随之收窄为
**观测窗口**：仍按原判据（``date < today - keep_days``）扫描并统计「若不关停会删什么」，
留痕形状复用 ``common.retention_trace.sweep_summary``，关停理由单源复用
``common.retention_trace.HISTORY_DELETE_DISABLED_REASON``（同一裁决不另立第二份常量；
token 下沉共享层 common ⇒ market 侧**不再依赖 intel**）。

背景（第六轮缺口复核 R6-07）
-------------------------------------------------
- ``data/quotes`` K 线 parquet hive（``MT_RECORD_QUOTES=1`` 时 ``Level2Recorder`` 落
  ``symbol=*/date=*/part-*.parquet``）此前**无任何保留/清理/归档**，开启即逐日只进不出；
- lakehouse 五表零 ``expire_snapshots``/compaction（当前 ``enabled:false``，属"启用即踩"）；
- K 线缺口检测此前仅"查询时被动 WARNING"，无主动巡检原语。

本模块提供**纯函数为主、可测**的治理原语 + fail-visible 启用闸（不改录制/写入热路径）：

- :func:`plan_quotes_retention`：按保留窗口算出**命中**的 date 分区（纯函数；关停后该
  清单只表达「若不关停会删什么」，已无任何执行方）。
- :func:`sweep_quotes_retention`：扫 ``symbol=*/date=*`` hive，**只统计不删**（见上）。
- :func:`detect_missing_kline_dates`：可用日期 vs 应有交易日 → 缺口清单（纯函数）。
- :func:`retention_guard_warnings`：quotes 录制 / lakehouse 启用但未配保留策略时返回告警
  （把"启用即踩"变成"启用即 fail-visible"；关停后告警文案随裁决改写为「长期保留」）。
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

from my_trader_pkg.common.retention_scope import filter_in_scope

logger = logging.getLogger("hx.market.data_retention")

_DATE_PART_RE = re.compile(r"^date=(\d{4})-?(\d{2})-?(\d{2})$")


def _parse_date_partition(name: str) -> date | None:
    m = _DATE_PART_RE.match(name)
    if not m:
        return None
    parsed: date | None = None
    try:
        parsed = date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        logger.debug("date 分区名非法（跳过）: %s", name)
    return parsed


def plan_quotes_retention(
    date_partitions: Iterable[date],
    keep_days: int,
    today: date,
) -> list[date]:
    """按保留窗口算出**命中**的 date 分区（纯函数，不碰磁盘）。

    保留 ``today - keep_days`` 之后（含边界）的分区；更早的列入命中清单。
    ``keep_days <= 0`` 视为"零观测窗口"（全部命中）——调用方应显式确认，此处按语义执行。

    **2026-10-06 用户裁决后语义收窄**：返回清单不再驱动任何删除（见
    :func:`sweep_quotes_retention` 的关停说明），只表达「若不关停会删什么」。
    判据本身（``< cutoff`` 而非 ``<=``、去重、排序）保持不变。
    """
    if keep_days <= 0:
        return sorted(set(date_partitions))
    cutoff = date.fromordinal(today.toordinal() - keep_days)
    return sorted({d for d in date_partitions if d < cutoff})


def detect_missing_kline_dates(
    available: Iterable[date],
    expected: Iterable[date],
) -> list[date]:
    """可用日期 vs 应有交易日 → 缺口清单（纯函数）。主动巡检的判定核心。"""
    have = set(available)
    return sorted(d for d in set(expected) if d not in have)


def sweep_quotes_retention(
    quotes_root: str | Path,
    keep_days: int,
    today: date,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """扫 ``quotes_root/symbol=*/date=*`` hive 并按保留窗口统计 —— **一律不删**。

    **已关停 (2026-10-06 用户裁决)**: 用户裁决原文「信息系统采集的历史数据不能删除,
    需要长期保留, 方便回测策略使用, 所有的模块必须遵守这个裁决。」整日 ``date=`` hive
    分区是 K 线**回测底座** ⇒ 本函数**不再执行任何 ``shutil.rmtree``**（旧实现的
    ``shutil.rmtree(part)`` 已整体移除）; ``keep_days`` 收窄为**观测窗口**: 命中只报告
    「若不关停会删哪些/多少」, 不改变磁盘。

    扫描面与判据不变: ``symbol=*/date=*`` 两级目录, 非 ``date=YYYY-MM-DD`` 命名的目录
    不进判定; 判据走 :func:`plan_quotes_retention`（``date < today - keep_days`` 命中）。

    Returns
    -------
    dict
        ``{"scanned_symbols", "scanned_partitions", "planned", "would_delete",
        "would_delete_bytes", "deleted", "errors", "dry_run", "root", "disabled",
        "reason", "keep_days"}``。
        ``planned`` = 命中（若不关停将删）的 (symbol, date) 分区数 —— 键名保留,
        语义由「计划删除数」变为「命中数」; ``would_delete`` 与之同值（显式别名,
        对齐 intel 侧 ``would_delete_n`` 口径）; ``deleted`` **恒 0**。
        ``dry_run`` 保留为调用兼容键（关停后实跑与 dry_run 无差别）。
        ``errors`` 保留为形状兼容（关停后无删除动作 ⇒ 恒空）。
        fail-safe：root 缺失按 ``skipped`` 直返, 不抛。

    留痕 (2026-10-06): root 存在即写一行 ``logger.info``（策略/判据/扫描与命中计数与
    字节/命中样本/耗时/关停标记）, 形状由 ``common.retention_trace.sweep_summary`` 单源
    定义 —— 关停后「为什么没删」与「本来会删什么」都可从日志与返回值直接追溯。

    作用域包含性 (2026-10-06, junction 穿透隐患修复): 声明作用域根 = ``quotes_root``,
    待删候选 ``symbol=*/date=*`` 分区逐个经
    :func:`my_trader_pkg.common.retention_scope.filter_in_scope` 校验 —— ``Path.resolve()``
    后仍在 ``quotes_root`` 之下才进候选面 (计 ``scanned_partitions``/判龄/命中)。
    ``symbol=<junction>/date=<YYYY-MM-DD>`` 这类**文本在域内、真实落点在域外**的分区一律
    跳过并记一行 WARNING (不判不计数, 也不静默; 旧实现会对它 ``shutil.rmtree`` 真删域外
    数据 —— 实测整棵域外分区目录被删); 域内候选的判据/计数/留痕文案逐字不变。
    """
    import time

    from my_trader_pkg.common.retention_trace import (
        HISTORY_DELETE_DISABLED_REASON,
        sweep_summary,
    )

    started = time.monotonic()
    root = Path(quotes_root)
    out: dict[str, Any] = {
        "scanned_symbols": 0,
        "scanned_partitions": 0,
        "planned": 0,
        "would_delete": 0,
        "would_delete_bytes": 0,
        "deleted": 0,
        "errors": [],
        "dry_run": dry_run,
        "root": str(root),
        "disabled": True,
        "reason": HISTORY_DELETE_DISABLED_REASON,
        "keep_days": keep_days,
    }
    if not root.exists():
        out["skipped"] = "root_not_found"
        return out
    matched_bytes = 0
    matched_samples: list[str] = []
    kept = 0
    for sym_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        out["scanned_symbols"] += 1
        date_dirs = []
        # 作用域包含性: 待删候选 (date 分区) 逐个 resolve() 校验, 越界 (junction/symlink
        # 穿透到 quotes_root 之外的树) 跳过 + 留痕, 不判不计数
        for part in filter_in_scope(
            (p for p in sym_dir.iterdir() if p.is_dir()),
            root,
            strategy="market.data_retention.sweep_quotes_retention",
            log=logger,
        ):
            d = _parse_date_partition(part.name)
            if d is not None:
                date_dirs.append((d, part))
        out["scanned_partitions"] += len(date_dirs)
        to_delete = plan_quotes_retention([d for d, _ in date_dirs], keep_days, today)
        del_set = set(to_delete)
        for d, part in date_dirs:
            if d not in del_set:
                kept += 1
                continue
            out["planned"] += 1
            try:
                size = sum(f.stat().st_size for f in part.rglob("*") if f.is_file())
            except OSError:
                size = 0  # 取不到大小不阻断留痕 (降级为 0 字节)
            matched_bytes += size
            matched_samples.append(str(part))
            # 2026-10-06 用户裁决: 此处**不得** rmtree —— 命中只报告, 不落刀
    out["would_delete"] = out["planned"]
    out["would_delete_bytes"] = matched_bytes
    logger.info(
        "%s",
        sweep_summary(
            strategy="market.data_retention.sweep_quotes_retention",
            basis=(
                f"date 分区 < {today.isoformat()} - keep_days({keep_days}); "
                f"面={root}/symbol=*/date=*"
            ),
            scanned=out["scanned_partitions"],
            matched=out["planned"],
            matched_bytes=matched_bytes,
            deleted=0,
            deleted_bytes=0,
            samples=matched_samples,
            elapsed_sec=time.monotonic() - started,
            extra=(
                f"保留={kept}; symbols={out['scanned_symbols']}; "
                f"dry_run={dry_run}; 关停后实跑与 dry_run 无差别"
            ),
            disabled_reason=HISTORY_DELETE_DISABLED_REASON,
        ),
    )
    return out


def retention_guard_warnings(
    *,
    quotes_recording: bool,
    quotes_keep_days: int | None,
    lakehouse_enabled: bool,
    lakehouse_retention_configured: bool,
) -> list[str]:
    """启用 fail-visible 闸：录制/lakehouse 开启但未配保留策略时返回告警串。

    把 R6-07 的"启用即踩"（无上限累积撑盘）变成"启用即告警"，让运维在开启前
    就被提示必须先配保留窗口。无告警返回空列表。

    2026-10-06 用户裁决（采集历史数据不得删除）后 quotes 侧**告警语义随之收窄**：
    触发条件不变（录制开着但没配窗口），但窗口现在只决定观测/留痕判据，不再触发任何
    删除（见 :func:`sweep_quotes_retention`）—— 故文案不得再暗示"配了窗口就会清盘"。
    lakehouse 侧（快照过期/compaction）不在本裁决的整日分区删除面上，文案不变。
    """
    warns: list[str] = []
    if quotes_recording and not (quotes_keep_days and quotes_keep_days > 0):
        warns.append(
            "MT_RECORD_QUOTES=1 但未配 quotes 观测窗口（MT_LAKEHOUSE_QUOTES_KEEP_DAYS）——"
            "data/quotes parquet hive 按 2026-10-06 用户裁决长期保留（整日 date 分区不再删除），"
            "该窗口现在只决定 sweep_quotes_retention 报告「若不关停会删什么」的判据"
        )
    if lakehouse_enabled and not lakehouse_retention_configured:
        warns.append(
            "lakehouse enabled 但未配保留/compaction（expire_snapshots/rewrite_data_files）——"
            "quotes 全市场快照级 parquet + 每次 flush 一个小文件将无治理出口，启用前必须先落地保留策略"
        )
    return warns


__all__ = [
    "detect_missing_kline_dates",
    "plan_quotes_retention",
    "retention_guard_warnings",
    "sweep_quotes_retention",
]
