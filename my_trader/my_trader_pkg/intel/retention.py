"""决策产物 / 盘中快照保留策略 —— **2026-10-06 用户裁决后已关停删除, 只留观测**.

裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
所有的模块必须遵守这个裁决。」本模块原先的两套 90 日滚动删除 (决策产物 + 盘中
快照) 是该裁决直接命中的采集历史产物 ⇒ 两函数**不再执行任何 unlink**:
``keep_days`` 降级为「观测窗口」, 只报告「若不关停会删什么」(见各函数 docstring
的返回契约); 留痕由 ``retention_trace.sweep_summary`` 单源定义, 行内带
``已禁用[用户裁决 2026-10-06…]`` 标记。静态守卫 (AST) 见
tests/test_intel_history_no_delete_20261006.py —— 本模块再出现任何破坏性调用即红。

覆盖目录 (扫描面, 口径不变): mid_pool/ high_pool/ horizon_pools/ signals/
primary_pool/ call_auction/
**与四泳道 lt_pools/ mt_pools/ ms_pools/ st_pools/ 及 mid_pool_deep/** (后者自带
reviews/validation/monitor/catalyst/coverage 等二级子目录, 故按 **rglob** 递归扫),
以及根下 auction_watch_*.
按文件名中的 YYYYMMDD 判龄 (与 raw 归档一致); 当日产物永不删;
无日期模式的文件不动 (deployed/archive 等另有归属); **区间命名** (文件名含两个
YYYYMMDD, 如 ``lt_pools/pit/lt_pit_<start>_<end>.json``) 属研究资产/回放底座, 不按
首段日期判龄 → 一律跳过 (审计 F-03, 2026-09-12)。挂 afterclose 批尾 (run_batch,
与 cleanup_raw 相邻)。

call_auction/ 自 2026-09-07 集合竞价管线 (#4803, SPEC 20260907 §8 文件落点) 纳入:
其产物 (call_auction_primary/mid/high_YYYYMMDD.json + gate_report_*) 与 mid_pool/
high_pool/ 同类, 不纳入则目录无界增长。

四泳道 + mid_pool_deep 自 2026-09-12 (股票池全域逐行精读审计 F-03) 纳入:
``lt_primary_YYYYMMDD.json`` / ``mt_core_*`` / ``ms_env_*`` / ``st_primary_*`` /
``gate_report_deep_*`` / ``mid_pool_deep_*`` 均为按日落盘的决策产物 (各泳道
2026-08/09 上线后新增), 原清单只覆盖老六目录 → 五目录无界增长 (事故模式 M-17
同型复发; 2026-09-08 只补了 call_auction)。钉子:
tests/test_intel_retention_lanes_20260912.py。

**禁止**把 auction/ 与 auction_full/ 加进 _DIRS: 二者是竞价行情**逐日积累的历史资产**
(auction/ = 9:15-9:26 每 3 秒快照, 层 B 6 个月积累时钟; auction_full/ = 09:25 全市场
快照, R2 LLM 重算输入底座, 本地无历史存量、缺一天晚一天), 不是决策产物。
精确口径: 现状 _scan 只 glob "*.json", 而该二目录只落 *.parquet, 故**今日误加不会删到数据**;
本禁令是防御性的 —— 一旦扫描面扩到 parquet, 或该二目录出现 .json 旁件(清单/边车/临时件),
误加即静默毁掉逐日积累底座。钉子: tests/test_intel_retention_call_auction_20260908.py。
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any

from my_trader_pkg.common.retention_scope import filter_in_scope, rglob_in_scope
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("hx.intel.retention")

# 保留期观测窗口 (附录 B #8 原裁决 90 日; raw 归档同口径)。2026-10-06 用户裁决后
# **只用于判「若不关停会删什么」**, 不触发任何删除 (见两处 cleanup 函数)。
_KEEP_DAYS = 90
_DATE_RE = re.compile(r"(20\d{6})")

_DIRS = (
    "mid_pool",
    "high_pool",
    "horizon_pools",
    "signals",
    "primary_pool",
    "call_auction",
    # 泳道化后的决策产物目录 (审计 F-03, 2026-09-12) —— 同型按日落 *_YYYYMMDD.json
    "lt_pools",
    "mt_pools",
    "ms_pools",
    "st_pools",
    "mid_pool_deep",
)
_ROOT_GLOB = "auction_watch_*.json"


def cleanup_decision_artifacts(cfg: IntelConfig, *, keep_days: int = _KEEP_DAYS) -> dict[str, Any]:
    """**已关停 (2026-10-06 用户裁决)**: 只扫描与统计, 一律不删; 返回结构化结果.

    用户裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
    所有的模块必须遵守这个裁决。」本函数覆盖的目录全是**逐日决策记录** (六目录 +
    四泳道 + ``mid_pool_deep`` + 根下 ``auction_watch_*``), 是回测/复盘的历史底座
    ⇒ 不再执行任何 unlink (旧实现按 ``keep_days`` 删过期产物, 删除点已整体移除,
    静态守卫见 tests/test_intel_history_no_delete_20261006.py)。

    ``keep_days`` 语义随之收窄为**观测窗口**: 仍按文件名 YYYYMMDD 判龄, 但命中只计入
    ``would_delete_n``/``by_dir`` 并写一行 ``logger.info`` 留痕 (「若不关停会删什么」),
    不改变磁盘。返回:

    ``{"deleted_n": 0, "would_delete_n": <命中数>, "would_delete_bytes": <命中字节>,
    "kept_n": <未命中数>, "by_dir": {目录: 命中数}, "scanned": <扫描数>,
    "disabled": True, "reason": <关停理由>, "keep_days": <窗口>}``

    ``by_dir`` 口径由「已删分目录计数」改为「命中(若不关停将删)分目录计数」—— 关停后
    已删恒 0, 按命中计才有观测价值。

    留痕 (2026-10-06): 命中 >0 时写一行 ``logger.info`` (策略/判据/扫描与命中计数与
    字节/命中样本/耗时/``by_dir``/关停标记), 形状由 ``retention_trace.sweep_summary`` 单源定义。

    作用域包含性 (2026-10-06, junction 穿透隐患修复): 声明作用域根 = 每个候选所属的
    **扫描根本身** (``_DIRS`` 各项目录 / 根面为 ``data_dir``), 候选经
    :func:`my_trader_pkg.common.retention_scope.rglob_in_scope`(递归面, 目录级剪枝) 与
    :func:`...filter_in_scope`(根面) 校验 —— ``Path.resolve()`` 后仍在作用域根之下才进
    候选面。``lt_pools/<junction>/X.json`` 这类**文本在域内、真实落点在域外**的候选一律
    跳过并记一行 WARNING (不删不判不计数, 也不静默); 域内候选的判据/计数/留痕文案逐字不变。
    """
    import time

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.retention_trace import (
        HISTORY_DELETE_DISABLED_REASON,
        sweep_summary,
    )

    started = time.monotonic()
    today = business_day(now=now_cn())
    cutoff_compact = today.strftime("%Y%m%d")
    cutoff = today.toordinal() - keep_days
    kept = 0
    scanned = 0
    matched = 0
    matched_bytes = 0
    samples: list[str] = []
    by_dir: dict[str, int] = {}

    def _scan(files: list[Path], label: str) -> None:
        nonlocal kept, scanned, matched, matched_bytes
        for p in files:
            scanned += 1
            stamps = _DATE_RE.findall(p.name)
            if not stamps:
                continue  # 无日期模式不动 (deployed/归档等另有归属)
            if len(stamps) > 1:
                # 区间命名 (start_end) = 研究资产/回放底座 (如 lt_pools/pit/
                # lt_pit_20260101_20260911.json): 首段日期恒旧, 按首段判龄即误删
                logger.debug("区间命名产物不参与滚动清理: %s", p)
                continue
            stamp = stamps[0]
            if stamp >= cutoff_compact:
                kept += 1
                continue
            try:
                file_day = _ordinal_of(stamp)
            except ValueError as e:
                logger.debug("文件名日期非法, 保留清理跳过: %s (%s)", p.name, e)
                continue
            if file_day >= cutoff:
                kept += 1
                continue
            matched += 1
            try:
                size = p.stat().st_size
            except OSError:
                size = 0  # 取不到大小不阻断留痕 (降级为 0 字节)
            matched_bytes += size
            samples.append(str(p))
            by_dir[label] = by_dir.get(label, 0) + 1
            # 2026-10-06 用户裁决: 此处**不得** unlink —— 命中只报告, 不落刀

    for d in _DIRS:
        root = cfg.data_dir / d
        # rglob: 泳道目录的二级子目录 (reviews/validation/monitor/catalyst/coverage)
        # 同样按日落盘, 非递归 glob 会漏 (审计 F-03, 2026-09-12)
        # 作用域包含性: 候选逐个 resolve() 校验, 越界 (junction/symlink 穿透) 跳过 + 留痕
        _scan(
            (
                rglob_in_scope(
                    root,
                    "*.json",
                    scope_root=root,
                    strategy="retention.cleanup_decision_artifacts",
                    log=logger,
                )
                if root.exists()
                else []
            ),
            d,
        )
    _scan(
        list(
            filter_in_scope(
                sorted(cfg.data_dir.glob(_ROOT_GLOB)),
                cfg.data_dir,
                strategy="retention.cleanup_decision_artifacts",
                log=logger,
            )
        ),
        "auction_watch(root)",
    )
    result: dict[str, Any] = {
        "deleted_n": 0,
        "would_delete_n": matched,
        "would_delete_bytes": matched_bytes,
        "kept_n": kept,
        "by_dir": by_dir,
        "scanned": scanned,
        "disabled": True,
        "reason": HISTORY_DELETE_DISABLED_REASON,
        "keep_days": keep_days,
    }
    if matched:
        logger.info(
            "%s",
            sweep_summary(
                strategy="retention.cleanup_decision_artifacts",
                basis=(
                    f"文件名 YYYYMMDD < {cutoff_compact} (keep_days={keep_days}; "
                    f"面={len(_DIRS)} 目录 rglob *.json + data_dir/{_ROOT_GLOB})"
                ),
                scanned=scanned,
                matched=matched,
                matched_bytes=matched_bytes,
                deleted=0,
                deleted_bytes=0,
                samples=samples,
                elapsed_sec=time.monotonic() - started,
                extra=f"保留={kept}; by_dir={by_dir}",
                disabled_reason=HISTORY_DELETE_DISABLED_REASON,
            ),
        )
    return result


def _ordinal_of(stamp: str) -> int:
    import datetime as _dt

    return _dt.date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:])).toordinal()


_INTRA_SNAP_RE = re.compile(r"^thermo_intra_(20\d{6})_\d{4}\.json$")


def cleanup_intraday_snapshots(cfg: IntelConfig, *, keep_days: int = _KEEP_DAYS) -> dict[str, Any]:
    """**已关停 (2026-10-06 用户裁决)**: 只扫描与统计, 一律不删; 返回结构化结果.

    用户裁决原文: 「信息系统采集的历史数据不能删除, 需要长期保留, 方便回测策略使用,
    所有的模块必须遵守这个裁决。」盘中温度计快照是**逐日落盘的历史数据**, 属该裁决
    ⇒ 不再执行任何 unlink (旧实现按 ``keep_days`` 删过期快照, 删除点已整体移除,
    静态守卫见 tests/test_intel_history_no_delete_20261006.py)。

    扫描面与保留判据不变: 只按日命名快照判龄 (``thermo_intra_YYYYMMDD_HHMM.json``,
    前 8 位 = 落盘日); ``baseline/`` / ``cache/`` / ``events/`` 等非按日命名资产不扫
    (baseline 是标定底座), 根下 ``evidence_*.json`` (研究证据) 不在扫描面; 失败不炸批
    (旁路口径, 与 cleanup_raw 同, 挂 afterclose 批尾)。``keep_days`` 收窄为**观测窗口**:
    命中只计入 ``would_delete_n`` 并写一行留痕, 不改变磁盘。返回:

    ``{"deleted_n": 0, "would_delete_n": <命中数>, "would_delete_bytes": <命中字节>,
    "kept_n": <未命中数>, "scanned": <扫描数>, "disabled": True,
    "reason": <关停理由>, "keep_days": <窗口>}``

    留痕 (2026-10-06): 命中 >0 时写一行 ``logger.info`` (策略/判据/扫描与命中计数与
    字节/命中样本/耗时/关停标记), 形状由 ``retention_trace.sweep_summary`` 单源定义。

    作用域包含性 (2026-10-06, junction 穿透隐患修复): 声明作用域根 = ``thermo_intra_dir``,
    非递归候选 ``thermo_intra_*.json`` 逐个经
    :func:`my_trader_pkg.common.retention_scope.filter_in_scope` 校验 —— ``Path.resolve()``
    后仍在作用域根之下才进候选面 (计 ``scanned``/判龄/命中)。命名命中的**目录联接**
    (如 ``thermo_intra_20200101_0930.json`` 实为指向域外的 junction) 一律跳过并记一行
    WARNING (不判不计数, 也不静默); 域内候选的判据/计数/留痕文案逐字不变。
    """
    import time
    from datetime import timedelta as _timedelta

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.retention_trace import (
        HISTORY_DELETE_DISABLED_REASON,
        sweep_summary,
    )

    started = time.monotonic()
    intra_dir = cfg.thermo_intra_dir
    result: dict[str, Any] = {
        "deleted_n": 0,
        "would_delete_n": 0,
        "would_delete_bytes": 0,
        "kept_n": 0,
        "scanned": 0,
        "disabled": True,
        "reason": HISTORY_DELETE_DISABLED_REASON,
        "keep_days": keep_days,
    }
    if not intra_dir.exists():
        return result
    today = business_day(now=now_cn())
    cutoff_day = today - _timedelta(days=keep_days)
    cutoff = today.toordinal() - keep_days
    kept = 0
    scanned = 0
    matched = 0
    matched_bytes = 0
    samples: list[str] = []
    for p in filter_in_scope(
        sorted(intra_dir.glob("thermo_intra_*.json")),
        intra_dir,
        strategy="retention.cleanup_intraday_snapshots",
        log=logger,
    ):
        scanned += 1
        m = _INTRA_SNAP_RE.match(p.name)
        if not m:
            kept += 1  # 非受控命名 (历史残留/边车): 不扫
            continue
        try:
            file_day = _ordinal_of(m.group(1))
        except ValueError as e:
            logger.debug("盘中快照文件名日期非法, 保留清理跳过: %s (%s)", p.name, e)
            continue
        if file_day >= cutoff:
            kept += 1
            continue
        matched += 1
        try:
            size = p.stat().st_size
        except OSError:
            size = 0  # 取不到大小不阻断留痕 (降级为 0 字节)
        matched_bytes += size
        samples.append(str(p))
        # 2026-10-06 用户裁决: 此处**不得** unlink —— 命中只报告, 不落刀
    if matched:
        logger.info(
            "%s",
            sweep_summary(
                strategy="retention.cleanup_intraday_snapshots",
                basis=(
                    f"文件名日期 < {cutoff_day.isoformat()} (keep_days={keep_days}; "
                    "面=thermometer_intra/thermo_intra_*.json 受控命名)"
                ),
                scanned=scanned,
                matched=matched,
                matched_bytes=matched_bytes,
                deleted=0,
                deleted_bytes=0,
                samples=samples,
                elapsed_sec=time.monotonic() - started,
                extra=f"保留={kept}",
                disabled_reason=HISTORY_DELETE_DISABLED_REASON,
            ),
        )
    result["would_delete_n"] = matched
    result["would_delete_bytes"] = matched_bytes
    result["scanned"] = scanned
    result["kept_n"] = kept
    return result


__all__ = ["cleanup_decision_artifacts", "cleanup_intraday_snapshots"]
