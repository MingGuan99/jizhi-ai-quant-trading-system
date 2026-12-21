"""R6 源健康诊断师 — 机械半边 (Agent SPEC §7.6/§9.1, A3).

读 source_health 当日聚合 + 运行时降级状态, 产出黄红牌诊断建议 JSON
(晨报健康度段「源诊断」小节数据源)。调用链 (G6 接线 2026-09-08):
run_batch.run_afterclose 批尾 (健康度落库齐后, 旁路容错失败不炸批) →
report.render 源诊断小节 (缺失诚实跳过, 读侧 `_latest_doctor_report`)。
诊断建议是「提议」——人工确认后才执行降级/复位
(三段式, SPEC §14.1)。本模块不含 LLM (建议由 R6 flash 档在晨报触发生成,
机械规则版为兜底, 原则 4)。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any

from my_trader_pkg.intel.config import IntelConfig

logger = logging.getLogger("intel.source_doctor")

# 连续失败日阈值: 黄牌观察 / 红牌停用建议 (采集 SPEC §11.2 口径)
_YELLOW_DAYS = 2
_RED_DAYS = 5

_ACTION_YELLOW = "observe"
_ACTION_RED = "degrade_advice"
_ACTION_OK = "none"

#: Intel 数据盘空闲**预警**水位 (GB) —— 低于此值在诊断报告与日志中按 WARNING 暴露。
#:
#: 定数依据 (2026-10-06 普查 #13 实测): ``data/intel`` 现占 12.7 GiB / 5250 文件,
#: mtime 跨度 48 天 ⇒ 约 **270 MiB/日** (≈8 GB/月) 的自然增长; 最大的三项是
#: ``backups`` 6.0 GiB + ``raw`` 3.9 GiB + ``thermometer_intra`` 1.9 GiB。
#: 20 GB 给 **≈76 天**增长余量, 同时远大于任何单批峰值写入 ⇒ 越线时人工仍有
#: 充足处置时间。
#:
#: **与 ``host_resources.MT_DISK_MIN_FREE_GB`` (默认 2 GB) 不是同一判据**: 后者是
#: 「SQLite 写失败 / 熔断器误判」红线 (引擎 ``resource_guard_loop`` 用), 越线即已
#: 无余量; 本阈值是**提前预警线**。故不复用其数值、也不改动它的默认 (改默认会
#: 同时改引擎行为)。
DATA_DISK_MIN_FREE_GB = 20.0


def data_disk_watermark(cfg: IntelConfig) -> dict[str, Any]:
    """数据盘空闲水位 (复用 ``common.host_resources.sample_disk`` 采样单源)。

    为什么落在本模块: ``data/intel`` 只增不减 (raw 归档 + 决策产物 + 盘中快照按日
    落盘, 靠 90 日滚动清理回收), 而三条保留策略的窗口从未在存量数据上触发过 ⇒
    「盘快满了」此前无任何观测面。本模块是 intel 既有的健康巡检面 (afterclose 批尾
    落 ``reports/source_doctor_<date>.json``, 晨报消费), 故在此暴露 **单一** 采样点,
    与 ``heartbeat`` 的 ``stats`` 面同源 —— **不新建告警通道** (告警口径有既有裁决)。

    采样失败 / 路径不可达 ⇒ ``free_gb=None`` 且 ``low=None`` (未知), 绝不用未知值
    冒充「达标」或「告警」(与 host_resources 同口径)。
    """
    from my_trader_pkg.common.host_resources import sample_disk

    base: dict[str, Any] = {
        "min_free_gb": DATA_DISK_MIN_FREE_GB,
        "path": str(cfg.data_dir),
        "free_gb": None,
        "pct_free": None,
        "low": None,
    }
    try:
        samples = sample_disk({"Intel 数据盘": cfg.data_dir})
    except Exception as e:  # 采样是展示/预警面, 不得炸主报告
        logger.warning("数据盘水位采样失败 (本段按未知降级): %s", e)
        return base
    if not samples:
        return base
    s = samples[0]
    base["path"] = s.path
    if s.free_gb is None:
        logger.warning("数据盘水位不可得 (路径不可达/权限), 本段按未知处理: %s", s.path)
        return base
    low = s.free_gb < DATA_DISK_MIN_FREE_GB
    base["free_gb"] = round(s.free_gb, 2)
    base["pct_free"] = None if s.pct_free is None else round(s.pct_free, 1)
    base["low"] = low
    if low:
        logger.warning(
            "Intel 数据盘空闲 %.1f GB 低于预警水位 %.1f GB → %s "
            "(backups/raw/盘中快照按日增长; 回收只走受控脚本, 勿手工删)",
            s.free_gb,
            DATA_DISK_MIN_FREE_GB,
            s.path,
        )
    return base


def _rule_diagnose(
    aggregate: list[dict[str, Any]], degraded: set[str], *, min_days: int
) -> list[dict[str, Any]]:
    """黄红牌规则预判 (机械兜底): 连续失败日 → 观察/降级建议。"""
    out: list[dict[str, Any]] = []
    for row in aggregate:
        source_id = str(row.get("source_id") or "")
        runs = int(row.get("runs") or 0)
        ok_runs = int(row.get("ok_runs") or 0)
        if runs == 0:
            continue
        fail_days = int(row.get("fail_days") or 0)
        if fail_days >= _RED_DAYS:
            action = _ACTION_RED
        elif fail_days >= _YELLOW_DAYS:
            action = _ACTION_YELLOW
        else:
            action = _ACTION_OK
        out.append(
            {
                "source_id": source_id,
                "runs": runs,
                "ok_runs": ok_runs,
                "fail_days": fail_days,
                "action": action,
                "already_degraded": source_id in degraded,
                "advice": (
                    "连续失败达红牌线, 建议停用并人工确认切换备通道"
                    if action == _ACTION_RED
                    else ("连续失败, 建议观察并人工复核备通道" if action == _ACTION_YELLOW else "")
                ),
            }
        )
    return out


def run_source_doctor(cfg: IntelConfig, biz_date: _dt.date) -> dict[str, Any]:
    """黄红牌诊断建议 (纯规则, 无 LLM): 落 data/intel/reports/source_doctor_<date>.json。

    下游: 晨报健康度段读取 + R6 flash 复核 (可选)。建议不自动生效——
    降级/复位走 source_status 状态机人工确认。
    """
    from my_trader_pkg.intel.store import IntelStore

    st = IntelStore(cfg.db_path)
    try:
        aggregate = st.source_health_aggregate(biz_date)
        degraded = st.degraded_sources()
        # 失败窗口双档: 黄牌线(≥2 失败日)与红牌线(≥5 失败日)各查一次,
        # 每行 = (source_id, failed_days); fail_days 取两档最大值。
        red_window = st.failed_source_window(biz_date, min_days=_RED_DAYS)
        yellow_window = st.failed_source_window(biz_date, min_days=_YELLOW_DAYS)
        fail_days: dict[str, int] = {}
        for w in red_window:
            fail_days[str(w["source_id"])] = int(w["failed_days"] or 0)
        for w in yellow_window:
            sid = str(w["source_id"])
            fail_days[sid] = max(fail_days.get(sid, 0), int(w["failed_days"] or 0))
        for row in aggregate:
            row["fail_days"] = fail_days.get(str(row["source_id"]), 0)
        # 静默空跑观测 (B2 审计 L2): fetcher 吞异常契约下 ok=1 且 0 行连续 3 日
        # = 疑似挂死但健康度恒绿 —— 只报告不降级 (契约重构另行裁决);
        # 观测段自身降级, 无能力炸主报告
        try:
            silent_empty = st.zero_row_sources(biz_date)
        except Exception:
            silent_empty = []
            logger.warning("静默空跑观测查询失败 (本段降级)", exc_info=True)
    finally:
        st.close()
    items = _rule_diagnose(aggregate, degraded, min_days=_RED_DAYS)
    yellow = [i for i in items if i["action"] == _ACTION_YELLOW]
    red = [i for i in items if i["action"] == _ACTION_RED]
    payload = {
        "date": biz_date.isoformat(),
        "n_sources": len(aggregate),
        "yellow_n": len(yellow),
        "red_n": len(red),
        "silent_empty_n": len(silent_empty),
        "silent_empty": silent_empty,
        # 数据盘水位 (普查 #13 处置 A, 2026-10-06): 采样单源复用 host_resources
        "resources": data_disk_watermark(cfg),
        "items": items,
        "note": "规则版预判 (机械兜底); 降级/复位须人工确认, 本模块不自动执行;"
        " silent_empty = ok 且连续 3 日 0 行的疑似挂死源 (仅观测);"
        " resources = Intel 数据盘空闲水位 (free_gb=None 表示采样不可得, 非达标)",
    }
    out_dir = cfg.data_dir / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"source_doctor_{biz_date.strftime('%Y%m%d')}.json"
    # 原子落盘 (G6 接线 2026-09-08): 晨报读侧把半写 JSON 当「无诊断」处理,
    # tmp+replace 保证读者要么读到完整版要么读不到 (与 cohort/validate 同实现)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(out_path, payload)
    return {**payload, "path": str(out_path)}


__all__ = ["DATA_DISK_MIN_FREE_GB", "data_disk_watermark", "run_source_doctor"]
