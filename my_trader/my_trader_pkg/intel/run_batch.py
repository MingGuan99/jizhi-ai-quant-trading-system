"""intel 批处理入口 — v11 §6 五批次调度契约 (Windows 计划任务挂这里).

用法（工作目录 my_trader/，自动加载 .env）::

    python -m my_trader_pkg.intel.run_batch --batch afterclose --live
    python -m my_trader_pkg.intel.run_batch --batch preopen

批次:
- afterclose 15:45  公告+纪要采集 → L0 规则筛 → L2 LLM 分流(热插) → 知识库
  映射 → 四问打分 → 入池/续期
- preopen    07:30  政策新闻(联播/快讯)+T0当日凌晨公告补采 → 衰减结算 →
  出池 → 快照 → 晨报落盘
- preauction 09:15  竞价前增量: 金十快讯(important字段) → 政策新闻通道
  入池 → 重写 auction_watch (补 preopen 07:30 后发布的盘前头条)
- gate0910   09:10  增量闸门: 昨日/当日利空命中池内标的 → 除名 (v8 P1-3)
- overnight / reconcile: Phase 2 桩 (exit 0 + 日志, 不炸计划任务)

三件套纪律 (background_jobs.md): 本 CLI 即短命批进程; 心跳文件写
data/intel/heartbeat/<batch>.json (supervisor/watcher 后续接); 退出码
0=ok / 1=源降级但完成 / 2=致命. live 门控沿用 knowledge 的
MT_KNOWLEDGE_LIVE env 或 --live (默认 fixture 离线模式).
"""

from __future__ import annotations

import argparse
import ast
import datetime as _dt
import inspect
import json
import logging
import os
import sqlite3
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:  # 类型专用导入（运行时保持 knowledge 层惰性导入，CLI 启动成本零增量）
    from collections.abc import Sequence

    from my_trader_pkg.knowledge.ingestion.base import Document

if __package__ in (None, ""):  # `python my_trader_pkg/intel/run_batch.py` 直跑
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from my_trader_pkg.common.logging_setup import BeijingFormatter
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.runtime_paths import (
    assert_code_root_matches_runtime_env,
    log_dir as runtime_log_dir,
)
from my_trader_pkg.env_utils import scoped_env
from my_trader_pkg.intel import capacity as cap_mod
from my_trader_pkg.intel import llm as intel_llm
from my_trader_pkg.intel import pool as pool_mod
from my_trader_pkg.intel import raw_archive, retention, ths_fetch, ths_flow_fetch
from my_trader_pkg.intel import trading_day_gate as td_gate
from my_trader_pkg.intel.chain_map import ChainMap, norm_code
from my_trader_pkg.intel.batch_registry import (
    BATCH_REGISTRY,
    BatchContext,
    BatchResult,
    dispatch,
)
from my_trader_pkg.intel.collect_expected import (
    PRECISION_NONE,
    expected_rows_from_listing,
    item_key_from_url,
    make_expected_item,
)
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.heartbeat import heartbeat_dir, write_heartbeat
from my_trader_pkg.intel.ingest_minutes import iter_minute_documents
from my_trader_pkg.intel.report import render as render_report
from my_trader_pkg.intel.report import write_report
from my_trader_pkg.intel.store import IntelStore

logger = logging.getLogger("intel.run_batch")

#: 模块导入后的观测起点（2026-10-01 埋点）。批尾记录 started_at + elapsed_s，
#: 区间不含完整启动、退出和子进程树开销，不等于 runtime wrapper 的全生命周期。
#: 样本仅供候选时长分析；timeout_s 仍须继承或人工批准，不由此观测自动授权。
_PROC_STARTED_MONOTONIC = time.monotonic()
_PROC_STARTED_AT = _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")

# 本模块挂到 root logger 的批日志 handler 台账 (路径 → handler), 供 _detach 摘除。
# 见 _attach_batch_file_log / _detach_batch_file_log 的 2026-09-18 注释。
_BATCH_LOG_HANDLERS: dict[str, logging.FileHandler] = {}

_BATCHES = (
    "afterclose",
    "overnight",
    "preopen",
    # 盘前股票池刷新 (PR-2, 09:10 前): handler 内部 D=previous_trading_day(now) 重跑
    # 既有 st→bc→ms lane scan (周一追加 lt/mt 周频池), 复用各 lane 写闸/归档/新 generation。
    "preopen_pool_refresh",
    "gate0910",
    "preauction",
    "reconcile",
    "attribution_reconcile",  # 归因对账+缺口探测+事件研究标定 (信息源扩容 SPEC §8.3/§9.5)
    "validate",
    "calibrate",
    "intensity",  # 题材日频强度快照 (题材库 SPEC G2, 17:50); 前置概念成分→成员名册日更 (#11085)
    "weekly_validate",  # 周度验证闭环 (题材库 SPEC G4, 周五盘后)
    "irm_full",
    # 股票池建设 SPEC 20260824 (U1/U3/U5): 可投域快照 (盘后 16:10) /
    # 淘汰 cohort 周批 / 分层验证周报 (周五盘后)
    "universe",
    # 温度计 v2 日频读数 (施工总表 P4.6 机械半边, 16:15; 本地 1d 只读)
    "thermometer",
    "cohort",
    "layer_validate",
    "pool_series",  # 池序列重建 (回测总装 SPEC Z-6, 盘后 16:35, 供给校准/晋级闭环)
    "promotion_feed",  # 晋级喂数评估 (回测总装 SPEC Z-4, 周五盘后, 只评估不晋级)
    "census",  # 现役策略普查周批 (策略库 SPEC §8-2 S5-3, 周五盘后, 只读不改 registry)
    "lt_scan",
    "lt_sector",
    "lt_review",
    "lt_core",
    # 长线池验证周批 (长线 SPEC §10.1 / REQ-L-038, 周五 17:35): 分层 cohort /
    # 随机基线 / 五维 IC / 翻倍兑现率 / 分型抽检 (样本不足诚实标记)
    "lt_validate",
    # 长线池月度晋级批 (SPEC 20260908 §8.1: lt.primary → lt.watch 月度,
    # DSH 六维快审 + 双签, 每月 1 日 19:05): 月度回看窗口覆盖整月初筛候选,
    # 无签/无假设诚实拒绝留痕, LLM 不可用降级不判 (与 CLI lt promote 同入口)
    "lt_promote",
    # 中线股票池 SPEC 20260908: 初筛 (周五盘后, P1/P2 数据面+动量模型) /
    # 催化剂信号日批 (P3) / 月度六维深度研究 (P4) / 核心池月度重评建议 (P5) /
    # 验证周批 (P5)
    "mt_scan",
    "mt_catalyst",
    "mt_review",
    "mt_core",
    "mt_validate",
    # 泳道月度晋级评审批 (pool_contract C14, 2026-09-14): st 19:25 /
    # bc 19:45 / ms 20:05 —— 只出 C14 证据不晋级 (人裁决), 报告落 reports/
    "st_monthly_review",
    "ms_monthly_review",
    "bc_monthly_review",
    # 中短线股票池 SPEC 20260909: 初筛日批 (盘后, P1 数据面 —— 涨停序列
    # + 涨停溢价三指标 + 情绪环境闸 → ms.scan 落盘, 五维评分 P2 落地)
    "ms_scan",
    # 引擎 B 趋势加速周批 (P2) / DSH 五维快评周批 (P3) / 验证周批 (P4)
    "ms_trend",
    "ms_review",
    "ms_validate",
    # 短线股票池 SPEC 20260909 v1.1: 涨停生态初筛日批 (盘后 16:30, P1 数据面)
    "st_scan",
    # 短线池深度研究批 (SPEC 20260909 v1.1 §7.3, P4): 每日盘后 19:36
    "st_review",
    # 短线池盘前作战清单 (P5, 次日 08:30) / 验证周批 (P5, 周五 17:55)
    "st_core",
    "st_validate",
    # 短线池周期档历史回放 (SPEC §12 P3 验收; 手工/研究语义, **不注册调度**):
    # 2026-09-12 B08 G9 遗留②——原 run_st_backfill 无任何入口 (仅测试调用),
    # 接 run_batch 批入口后可跑: --batch st_backfill (缺 --date 即拒绝空跑)。
    # 2026-11-19 M-2: 历史业务日不再接受本入口 —— `--date 历史日` 由
    # `_HISTORICAL_DATE_REJECTED_BATCHES` 闸拒收, 改走显式入口
    # `my_trader_pkg.intel.st.historical_backfill`。
    "st_backfill",
    # 爱在冰川股票池 SPEC 20260912 §7 (三批错峰注册): 初筛日批 (盘后 16:35,
    # 错峰 st_scan 16:30 / ms_scan 16:25, 与 pool_series 16:35 同分钟 —— 两批
    # 皆为盘后只读批, 互不依赖产物) / 验证周批 (周五 17:10) / 盘前作战清单
    # (交易日 08:20, 读昨日 bc 产物)
    "bc_scan",
    "bc_validate",
    "bc_review",
    # 爱在冰川深度研究观察批 (SPEC 20261130 §8.8): 交易日 17:40 主批 + 19:10
    # 重试, 读当日 bc.scan 产物 → 六维研究/双签 → bc.watch 落库
    "bc_research",
    # 市场状态自适应系统日频批 (MSAS SPEC 20260910 §12 M1, 16:45): 状态中枢
    # 快照 (五面+R+混沌+四层注记), 晚于 thermometer 16:15 / ms_scan 16:25 /
    # st_scan 16:30 聚合当日全部产物; 影子期只落盘+注记, 零行为消费
    "market_state",
    # 盘后行情增量同步 (C-B01-1, 2026-09-11): 1d/1m 增量下载 + 覆盖率校验,
    # 15:40 主 + 16:05 重试 (当日 1d bar 就绪时刻实测 > 15:39)。intel 数据面
    # 共享基础设施 (非 st 专属), 供 universe/thermometer/ms_scan/st_scan 等在
    # 16:10+ 消费到当日行情。
    "market_data_sync",
    # 政务官网巡检独立批 (2026-09-12 从 live 轮内拆出, 用户裁决): 原在
    # live_scan 里 minute%30==0 触发、串行阻塞 S 级快讯轮 1-5 分钟/次
    # (生产实测 3.7h 仅完成 4 轮 + 触发漂移静默跳过); 拆为独立批后按
    # schtasks 30 分钟节拍跑 (:05/:35 错峰, 避开 preopen 07:30 腿),
    # live 轮恢复分钟节拍。落库/归因沿用本批 _process_news 全链。
    "gov_watch",
)
_PHASE2_STUBS = ("overnight",)
_MARKET_INPUT_LANE_BATCHES = frozenset({"universe", "st_scan", "thermometer"})

# 计划任务的股票池入口只接受显式 MarketInputPack；函数级入口保留注入参数，
# 供隔离测试和历史重算使用，但真实编排不能回到旧 loader。
# bc_validate（BC-12，2026-11-24 用户裁决）同列：排程与人工命令行都必须给包，直连
# xtdata 过渡路径已删除；与 caller.PACK_BATCHES 由测试钉成相等。
_MARKET_INPUT_PACK_BATCHES = frozenset(
    {"lt_scan", "lt_core", "mt_scan", "ms_scan", "bc_scan", "bc_validate"}
)
_MARKET_INPUT_PACK_NAMES = "/".join(sorted(_MARKET_INPUT_PACK_BATCHES))

#: M-2（2026-11-19）: **不接受显式历史 ``--date``** 的批。这些批按 ``--date`` 写的是
#: **生产规范产物**（``bc_primary_D.json`` / ``st_primary_D.json`` / ``st_env`` /
#: ``pool_admission_log``），而 C14 只剔 ``*.historical.json`` 与
#: ``historical_backfill=true``（``monthly_review``）⇒ 用 run_batch 补历史会被算成
#: **观测日**（虚计 C14 观测天数）。历史回补只走既有显式入口
#: ``my_trader_pkg.intel.st.historical_backfill`` / ``...bc.historical_backfill``。
#:
#: 2026-11-19 独立审计 P2-1 补登 ``st_core`` / ``bc_review``：两批同样按 ``--date`` 写
#: ``pool_admission_log`` 历史行（``st.portfolio.run_st_core`` / ``bc.review.run_bc_review``）。
#: 闸只在**严格早于北京今日**时触发 ⇒ 两批的当日路径（08:30 / 08:20）行为不变。
_HISTORICAL_DATE_REJECTED_BATCHES = frozenset(
    {
        "st_scan",
        "bc_scan",
        "ms_scan",
        "st_backfill",
        "st_core",
        "bc_review",
        "bc_research",
        # 2026-12-07 长中线池专项审计 B-01：mt_core 按 --date 写的是当前核心段
        # （mt_pool_entries 当前段 + mt_pool_exit/upsert），历史重跑会把重跑日之后
        # 才入池的成员按历史日写 exited_at（退出早于入池），或把当前段改写为历史
        # 入池时点。mt_core 无专用回补入口，先纳入 fail-closed 闸；补专用沙箱后再放行。
        "mt_core",
    }
)

#: 历史 ``--date`` 被拒后指向的**真实**显式回补入口（P2-5：不再四批共用一个通用 hint）。
#: ``{day}`` 由闸填入被拒业务日；列举的参数是该入口 argparse 的**必填**项
#: （``market_data.historical_backfill`` 只收 ``--state-root``，没有 ``--data-dir``，
#: 故其提示在闸的 universe 分支单独维护，不并入本表）。
_ST_HISTORICAL_CLI = (
    "python -m my_trader_pkg.intel.st.historical_backfill --state-root <状态根>"
    " --data-dir <data/intel> --date {day} --operator <署名> --reason <原因>"
)
_BC_HISTORICAL_CLI = (
    "python -m my_trader_pkg.intel.bc.historical_backfill --state-root <状态根>"
    " --data-dir <data/intel> --date {day}"
)
_HISTORICAL_BACKFILL_HINTS: dict[str, str] = {
    "st_scan": _ST_HISTORICAL_CLI,
    "st_core": _ST_HISTORICAL_CLI,
    "st_backfill": _ST_HISTORICAL_CLI,
    "bc_scan": _BC_HISTORICAL_CLI,
    "bc_review": _BC_HISTORICAL_CLI,
}
#: ``bc_research`` 没有通用历史回补入口：只允许受控迟到补跑，且仅限上一交易日。
_BC_RESEARCH_LATE_CATCHUP_HINT = (
    "bc_research 的历史补跑只能走 --late-catchup --reason，且仅限上一交易日"
)
#: 受控迟到补跑（2026-12-01 用户裁决）唯一适用批。
_LATE_CATCHUP_BATCH = "bc_research"
#: ``ms_scan`` 没有历史入口：MS 历史语义未裁决前，不得指向 st/bc 入口冒充可用回补路径。
_MS_HISTORICAL_NO_ENTRY = (
    "MS 历史语义未裁决，暂不提供回补入口，需先裁决（不得用 st/bc 入口冒充 MS 历史回补）"
)
#: mt_core 没有历史入口：按历史日重跑会改写当前核心段（B-01），不得复用 MS/st/bc 文案。
_MT_CORE_HISTORICAL_REJECT = (
    "该批按历史日改写当前核心段（成员面读当前段，退出/入池按历史日写），"
    "历史重评估不得写生产池；暂无回补入口，请在独立沙箱用函数级入口"
)


def carry_over_authorized(batch: str, requested_day: date, run_today: date) -> bool:
    """业务日 D 的池批在下一交易日 09:15 前、由原槽认领驱动时按当日正常产物放行。

    2026-11-30 用户裁决：D 的池产物只要在 ``next_trading_day(D)`` 09:15 前完成即属正常。
    这里只放行**同一业务日槽位**的受调度调用（完整 ``MT_PROJECT_*`` 身份且账本能核到本轮
    running 认领）；无派发身份的裸跑仍按历史 ``--date`` 拒绝，避免虚计 C14 观测日。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.market.trading_session import carry_over_deadline, next_trading_day

    if next_trading_day(requested_day) != run_today:
        return False
    if now_cn() >= carry_over_deadline(requested_day):
        return False
    identity = [
        env_str_raw("MT_PROJECT_" + key, "").strip() for key in ("INVOCATION_ID", "TASK_ID", "SLOT")
    ]
    if not all(identity):
        return False
    if identity[2][:10] != requested_day.isoformat():
        return False
    return _validate_project_entry()


def _write_bc_catchup_receipt(
    cfg: Any,
    requested_day: date,
    business_day: date,
    reason: str,
    primary_scan_id: str,
    outcome: str,
    *,
    primary_degraded: bool = False,
) -> Path:
    """写 bc_research 受控迟到补跑收据（先写后放行；写失败由调用方整批拒绝）。"""
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.env_utils import env_str_raw

    path = Path(cfg.bc_dir) / f"bc_research_catchup_{requested_day:%Y%m%d}.json"
    atomic_write_json(
        path,
        {
            "schema_version": "bc_research_catchup.v1",
            "requested_date": requested_day.isoformat(),
            "business_day": business_day.isoformat(),
            "reason": reason,
            "primary_scan_id": primary_scan_id,
            "primary_degraded": primary_degraded,
            "operator": env_str_raw("USERNAME", ""),
            "requested_at": now_cn().isoformat(),
            "outcome": outcome,
        },
    )
    return path


def _bc_final_outcome(result: BatchResult) -> str:
    """bc_research 受控运行（迟到补跑 / 强制重研）批结束后的终态串，供收据追加。"""
    reason = str((result.stats or {}).get("reason") or "")
    if not result.ok:
        return f"{'rejected' if (result.stats or {}).get('blocked') else 'failed'}:{reason}"
    return f"degraded:{reason}" if result.degraded else "ok"


def _finish_bc_catchup(cfg: Any, requested_day: date, result: BatchResult) -> None:
    """D-03：迟到补跑在批结束后把终态追加进收据（``final_outcome``）。

    迟到补跑的结局属于上一业务日，**不写**运行日心跳 ``heartbeat/bc_research.json``：
    运行日（如 12-02 凌晨）尚无同日成功心跳时，``_same_day_ok_heartbeat_exists`` 的保护
    不生效，ok=false 会让看门狗整日误报「批次失败」，ok=true 又会冒充运行日已跑。
    终态只经本收据、退出码与批日志外露。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.tz_utils import now_cn

    path = Path(cfg.bc_dir) / f"bc_research_catchup_{requested_day:%Y%m%d}.json"
    try:
        receipt = json.loads(path.read_text("utf-8"))
        receipt.update(final_outcome=_bc_final_outcome(result), finished_at=now_cn().isoformat())
        receipt["final_message"] = result.message
        atomic_write_json(path, receipt)
    except (OSError, ValueError, AttributeError) as exc:
        logger.error("bc_research 补跑收据追加终态失败（%s）: %r", path, exc)


def _late_catchup(
    cfg: Any,
    batch: str,
    requested_day: date,
    business_day: date,
    *,
    enabled: bool,
    reason: str,
) -> tuple[bool, str]:
    """受控迟到补跑（2026-12-01 用户裁决）：只对 ``bc_research``、只补上一交易日。

    返回 ``(是否放行, 说明)``：未启用返回 ``(False, "")`` 让调用方走默认拒绝路径；
    启用时先写收据再放行，资格不符或收据写失败一律不放行（fail-closed）。
    """
    if not enabled:
        return False, ""
    if batch != _LATE_CATCHUP_BATCH:
        logger.warning("--late-catchup 仅服务 %s，批 %s 忽略该开关", _LATE_CATCHUP_BATCH, batch)
        return False, "--late-catchup 仅服务 bc_research"
    from my_trader_pkg.intel.bc.research_guard import ScanNotPublished, scan_publication_proof
    from my_trader_pkg.market.trading_session import previous_trading_day

    reason = (reason or "").strip()
    scan_id, detail, degraded = "", "", False
    if not reason:
        outcome = "rejected:missing_reason"
    elif requested_day != previous_trading_day(business_day):
        outcome = "rejected:not_previous_trading_day"
    else:
        # D-01（2026-12-03）：与派发证据同一份「已发布证明」（降级扫描放行，研究批走
        # source_degraded：写报告 + 退出复盘，不写新 watch），收据记 primary_degraded；
        # 撤回守卫标记、身份/摘要/窗口不符一律拒绝（outcome 带受控短码）。
        try:
            proof = scan_publication_proof(cfg, requested_day)
            scan_id, degraded, outcome = str(proof["scan_id"]), proof["degraded"] is True, "ok"
        except ScanNotPublished as exc:
            outcome, detail = f"rejected:{exc.reason}", str(exc)
        except (OSError, sqlite3.Error) as exc:
            outcome, detail = "rejected:primary_unreadable", repr(exc)
    try:
        _write_bc_catchup_receipt(
            cfg,
            requested_day,
            business_day,
            reason,
            scan_id,
            outcome,
            primary_degraded=degraded,
        )
    except OSError as exc:
        logger.error("%s 补跑收据写入失败，整批拒绝: %r", batch, exc)
        return False, f"补跑收据写入失败（rejected:receipt_write_failed）: {exc}"
    if outcome != "ok":
        return False, f"补跑拒绝（{outcome}）" + (f": {detail}" if detail else "")
    logger.info("bc_research 受控迟到补跑放行: %s (%s)", requested_day.isoformat(), reason)
    return True, ""


#: 强制重研每业务日上限（D-05，2026-12-03 用户裁决 R9）；超限拒绝并留痕。
_BC_FORCE_DAILY_CAP = 2


def _bc_force_receipt_path(cfg: Any, day: date) -> Path:
    # 不用 bc_research_* 前缀：batch_outputs 以该通配判研究产出，收据不得冒充产出。
    return Path(cfg.bc_dir) / f"bc_force_rerun_{day:%Y%m%d}.json"


def _bc_report_identity(cfg: Any, day: date) -> dict[str, Any] | None:
    """当前研究主报告的版本身份（rev / report_id / report_sha256）；无报告返回 None。

    报告存在但不可读不折叠成「无报告」：返回 ``{"unreadable": 原因}`` 留痕。
    """
    from my_trader_pkg.intel.bc import research_report as rr

    path = rr.report_path(cfg, day)
    if not path.exists():
        return None
    try:
        doc = json.loads(path.read_text("utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("强制重研收据读报告版本失败（%s）: %r", path, exc)
        return {"unreadable": repr(exc)}
    if not isinstance(doc, dict):
        return {"unreadable": "report_not_object"}
    return {key: doc.get(key) for key in ("rev", "report_id", "report_sha256", "research_status")}


def _bc_force_counts(item: Any) -> bool:
    """计入当日上限的尝试：已放行且未被人工签等受控拒绝挡下（被挡下的不消耗名额）。"""
    return (
        isinstance(item, dict)
        and item.get("admitted") is True
        and not str(item.get("final_outcome") or "").startswith("rejected:")
    )


def _bc_force_gate(cfg: Any, day: date, reason: str) -> tuple[int | None, str]:
    """强制重研受控入口（D-05）：核当日上限 → 先写收据（操作者/理由/前版本/代码版本）再放行。

    返回 ``(本次 seq, 说明)``；拒绝返回 ``(None, 原因)``。读-计-写在收据旁的跨进程独占锁内
    完成（审计 Y5：并发两次只能有一次拿到最后名额）。超限或收据读写失败一律不放行
    （fail-closed）；拒绝不写心跳（不覆盖当日批次心跳），只经退出码 2、错误日志与收据外露。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.intel.bc.code_version import bc_code_version

    path = _bc_force_receipt_path(cfg, day)
    try:
        with exclusive_file_lock(path.with_suffix(".lock")):
            doc = json.loads(path.read_text("utf-8")) if path.exists() else {}
            attempts = list(doc.get("attempts") or [])
            admitted = sum(1 for item in attempts if _bc_force_counts(item)) < _BC_FORCE_DAILY_CAP
            seq = len(attempts) + 1
            attempts.append(
                {
                    "seq": seq,
                    "admitted": admitted,
                    "outcome": "admitted" if admitted else "rejected:daily_cap_exceeded",
                    "operator": env_str_raw("USERNAME", ""),
                    "reason": reason,
                    "requested_at": now_cn().isoformat(),
                    "before": _bc_report_identity(cfg, day),
                    "code_version": bc_code_version(),
                }
            )
            atomic_write_json(
                path,
                {
                    "schema_version": "bc_force_rerun.v1",
                    "business_day": day.isoformat(),
                    "daily_cap": _BC_FORCE_DAILY_CAP,
                    "attempts": attempts,
                },
            )
    except (OSError, ValueError, AttributeError) as exc:
        return None, f"强制重研收据读写失败（rejected:receipt_io）: {exc!r}"
    if not admitted:
        return None, f"强制重研超出每业务日上限 {_BC_FORCE_DAILY_CAP} 次（rejected:daily_cap）"
    return seq, ""


def _finish_bc_force(cfg: Any, day: date, seq: int, result: BatchResult) -> None:
    """强制重研批结束：按本次 ``seq`` 回写后版本与终态（``final_outcome``），锁内读改写。"""
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.tz_utils import now_cn

    path = _bc_force_receipt_path(cfg, day)
    try:
        with exclusive_file_lock(path.with_suffix(".lock")):
            doc = json.loads(path.read_text("utf-8"))
            mine = next(item for item in doc["attempts"] if item.get("seq") == seq)
            mine.update(
                after=_bc_report_identity(cfg, day),
                final_outcome=_bc_final_outcome(result),
                finished_at=now_cn().isoformat(),
            )
            atomic_write_json(path, doc)
    except (OSError, ValueError, KeyError, StopIteration, AttributeError, TypeError) as exc:
        logger.error("强制重研收据追加终态失败（%s seq=%s）: %r", path, seq, exc)


# gov-watch 政务官网站点 (源健康度接线率闸判据 = 「source_id 字面须出现在采集执行面」,
# 采集 SPEC §14.3)。站点清单权威 = configs/gov_watch_sites.toml (gov_watch.fetch_gov_watch
# 读取); 本常量只用于「已收 URL」过滤, 与站点清单同源同义, 不构成第二权威。
# 2026-10-16 扩源 (+gov_ndrc/gov_mof): 与 toml 站点清单、注册表 source_id 三者同值,
# 由 tests/test_intel_gov_sites_expand_20261015.py 按 toml 逐站钉恒等。
_GOV_WATCH_SITES: tuple[str, ...] = ("gov_ncac", "gov_central", "gov_ndrc", "gov_mof")


# ════════════════════════════════════════════════════════════════════════════
# 应采条目观测面 (漏采/时效校准 SPEC 20261015; 契约 §2/§3.1/§6)
# ════════════════════════════════════════════════════════════════════════════
# ``documents`` 只承载「已入库」条目, 没入库的在其中根本不存在 ⇒ 只看 documents 无法
# 度量漏采。本段把采集链**实际观测到**的上游条目 (gov_watch 列表页 / xinhua_roll 首页)
# 以 collect_expected §3.1 dict 落 ``expected_items``, 与 documents 相减即得漏采/迟采
# 分类的事实底座。硬约束: 记录失败只 warning + ``stats[..._error]``, **绝不**影响采集
# 主链; 但也不得静默 —— 观测面缺失必须在 stats 上可见。


def _seal_pool_or_log(
    st: Any, today: date, as_of: str, batch: str, stats: dict[str, Any] | None
) -> bool:
    """封存池快照并把判定状态显式暴露 (2026-10-29 事故: 盘后批只写日志不表态)。

    非 sealed/exists_ok 一律 ERROR 留痕, 有 stats 时记入 stats["pool_seal"][batch];
    拒绝时 snapshot_pool 已写 snapshot_seal_audit, 这里让批次结果也可直接看到。
    """
    sealed_rows = st.snapshot_pool(today, as_of=as_of)
    status = dict(getattr(st, "last_seal_status", None) or {})
    if stats is not None:
        stats.setdefault("pool_seal", {})[batch] = status
    if status.get("status") not in ("sealed", "exists_ok"):
        logger.error("[%s] 池快照未封存 (status=%s): %s", batch, status.get("status"), status)
    return status.get("status") in ("sealed", "exists_ok")


def _source_receipt_gate(
    st: Any,
    biz_date: date,
    run_kind: str,
    *,
    required_sources: tuple[str, ...] = (),
) -> tuple[bool, dict[str, Any]]:
    """封存前核对本批源健康/业务日收据，失败时 fail-closed。

    ``source_health_aggregate`` 只用于晨报展示，不能证明某一批已经拿到当日
    收据；这里按 ``(biz_date, run_kind)`` 精确核对，避免空结果把旧池封成新的
    成功截面。调用方在 gate 失败时不得继续 snapshot/report。
    """
    rows = [
        row for row in st.source_health_for(biz_date) if str(row.get("run_kind") or "") == run_kind
    ]
    by_source = {str(row.get("source_id") or ""): row for row in rows}
    missing = [source for source in required_sources if source not in by_source]
    failed = sorted(
        source
        for source in required_sources
        if source in by_source and not bool(by_source[source].get("ok"))
    )
    ok = bool(rows) and not missing and not failed
    evidence = {
        "biz_date": biz_date.isoformat(),
        "run_kind": run_kind,
        "receipt_sources": sorted(by_source),
        "missing_sources": missing,
        "failed_sources": failed,
    }
    return ok, evidence


_L3_REPLAY_SKIP = "L3 源无历史截面, 回放跳过"
_THS_REPLAY_SKIP = "仅当日截面源无历史, 回放跳过"
#: 千股千评盘后批预期缺席 (冰川池审计 B-03)。上游 RPT_DMSK_TS_STOCKNEW 只保留**最新
#: 一日快照**, 盘后批要取的「上一已结束交易日」在批次运行时已被覆盖: 生产库 11-23/
#: 11-24/11-27/12-01 四次盘后采集全部回「返回数据为空（该日已过期或尚未更新）」,
#: 无一成功。批内触网只会每天产出同一条失败并把 afterclose 恒拖成降级; 采集须
#: 挪到上游快照与目标日一致的时点 (次日盘前或 16:35 后的独立小批, 需排程裁决)。
_TS_COMMENT_AFTERCLOSE_ABSENT = "预期缺席: 千股千评上游仅留最新一日快照, 盘后批时点取不到目标日"
_AFTERCLOSE_EXPECTED_ABSENT: dict[str, str] = {"ts_comment": _TS_COMMENT_AFTERCLOSE_ABSENT}
_EXPECTED_SOURCE_SKIP_NOTES = frozenset(
    ("degraded_skip", _L3_REPLAY_SKIP, _THS_REPLAY_SKIP, _TS_COMMENT_AFTERCLOSE_ABSENT)
)
#: 计入盘后批逐文档处理累计预算的 phase2 源 (公告段在 run_afterclose 另计, B-01)。
_DOC_BUDGET_PHASE2_SOURCES = frozenset(("irm",))
#: 预算源 → 其水位键 (截断即不推进的那条水位)。
_DOC_BUDGET_WATERMARK_KEYS: dict[str, str] = {"cninfo": "announcement", "irm": "irm"}
#: 连续截断天数的回溯上限 (自然日); 超出按上限计, 只为告警, 不需精确到更远。
_TRUNCATION_STREAK_LOOKBACK_DAYS = 60


def _annotate_truncation_streak(st: Any, today: date, receipt: dict[str, Any]) -> None:
    """给截断收据逐源补 ``consecutive_days``: 水位末次推进日之后到本批 (含) 的交易日数.

    截断 ⇒ 水位不推进, 故「水位停在哪天」就是该源最后一次完整处理的日子; 无需另存
    状态。水位缺失 (从未完整处理) 记 None。供告警读取, 不参与批判据。
    """
    from my_trader_pkg.market.trading_session import is_trading_day

    for source_id, entry in receipt.get("sources", {}).items():
        key = _DOC_BUDGET_WATERMARK_KEYS.get(source_id, source_id)
        last = st.get_watermark(key)
        if last is None:
            entry["consecutive_days"] = None
            continue
        start = max(last, today - timedelta(days=_TRUNCATION_STREAK_LOOKBACK_DAYS))
        days = 0
        day = start + timedelta(days=1)
        while day <= today:
            if is_trading_day(_dt.datetime.combine(day, _dt.time(12, 0))):
                days += 1
            day += timedelta(days=1)
        entry["consecutive_days"] = days


def _failed_batch_sources(st: Any, biz_date: date, run_kind: str) -> list[str]:
    """返回本批明确失败的源，供批结果降级判据复用。

    ``source_receipt_gate`` 只校验必需源，不能覆盖 phase2/gov/market 的可选源。
    批尾把实际采集失败传播到 ``BatchResult.degraded``。红牌复现、历史回放与
    非交易日截面的主动跳过仍保留健康账本记录，沿用各自的调度契约。
    """
    failed: set[str] = set()
    source_health_for = getattr(st, "source_health_for", None)
    if not callable(source_health_for):
        return []
    for row in source_health_for(biz_date):
        if str(row.get("run_kind") or "") != run_kind:
            continue
        note = str(row.get("note") or "")
        source_id = str(row.get("source_id") or "").strip()
        if bool(row.get("ok")):
            # ETF 两市可独立成功；只将有原始行但全无法解析的面投影到批质量。
            if source_id == "etf_share" and note.startswith("facet_degraded "):
                facets = note.split(";", 1)[0].removeprefix("facet_degraded ").split(",")
                for facet in facets:
                    _, _, counts = facet.partition("=")
                    valid, sep, raw = counts.partition("/")
                    if sep and valid == "0" and raw.isdecimal() and int(raw) > 0:
                        failed.add(source_id)
                        break
            continue
        if note in _EXPECTED_SOURCE_SKIP_NOTES:
            continue
        if source_id and (
            not note or note != td_gate.cross_section_skip_reason(source_id, biz_date)
        ):
            failed.add(source_id)
    return sorted(failed)


def _record_expected_rows(
    st: IntelStore,
    stats: dict[str, Any],
    rows_factory: Callable[[], list[dict[str, Any]]],
    *,
    count_key: str,
    batch: str,
) -> int | Unknown:
    """构造并落库一轮应采条目 (容错边界: 构造与写入的异常都只降级, 不炸批).

    - ``count_key`` = 本轮**观测到**的条目数 (与写入成败无关, 恒留痕; 失败时记 0);
    - ``count_key + "_error"`` 仅失败时出现 (构造/写入失败的事实面);
    - ``run_kind`` 由本处按批次戳上 —— gov_watch 侧只负责观测事实, 批次语境由本
      统一入口补 (fetch_gov_watch 签名不含 batch, 不给它造第二份批次来源);
    - 返回值 = 实际写入条数; 失败时不返回 ``0`` 这一「确定空值」(棘轮
      ``code_debt_fail_open_returns`` 靶面 —— 调用方会把 0 读成「确认零条」),
      改返回三态 :data:`~my_trader_pkg.common.unknown.Unknown`, 与「确实零条」可区分。
    """
    try:
        rows = rows_factory()
        if batch:
            for row in rows:
                row["run_kind"] = batch
        stats[count_key] = len(rows)
        return int(st.record_expected_items(rows))
    except Exception as e:
        logger.warning("应采条目记录失败 (%s): %s", count_key, e)
        stats[count_key] = 0
        stats[f"{count_key}_error"] = f"{e!r}"[:200]
        return Unknown(f"expected items record failed: {count_key}: {e!r}")


def _xinhua_expected_rows(xh: list[dict[str, Any]], today: date) -> list[dict[str, Any]]:
    """xinhua_roll 首页条目 → 应采记录 (契约 §6).

    xinhua 首页**无时分**; URL 里的日期是站方地址证据而**不是**源侧发布时刻 ——
    ``fetchers_xinhua`` 的 ``published_at`` 口径就是**采集时刻** (模块 docstring).
    故 ``listed_at`` 一律留空 + ``time_precision=none``, 由 ``observed_at``
    (本批记录时刻, CN ISO) 定位入窗; URL 日期只进 ``extra_json`` 作证据, **禁**
    当 ``listed_at`` (契约 §4 禁则: 采集时刻不得冒充源侧发布时刻)。

    ``observed_at`` 取**墙钟** —— 与 ``fetchers_xinhua`` 的 ``published_at``
    (采集时刻) 同口径, 也与 ``raw_archive`` 的落盘时刻一致; 观测时刻是「何时看的」
    这一事实, 不由业务日推算、不被测试冻结钟改写 (禁伪造观测面)。
    """
    observed_at = _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")
    return [
        make_expected_item(
            biz_date=today,
            source_id="xinhua_roll",
            item_key=item_key_from_url(str(raw.get("url") or "")),
            title=str(raw.get("title") or ""),
            listed_at="",
            time_precision=PRECISION_NONE,
            observed_at=observed_at,
            extra={
                "url_publish_date": str(raw.get("publish_date") or ""),
                "fetcher_published_at": str(raw.get("published_at") or ""),
            },
        )
        for raw in xh
    ]


def _record_expected_from_listing(
    st: IntelStore,
    stats: dict[str, Any],
    sink: list[dict[str, Any]],
    *,
    source_id: str,
    biz_date: date,
    batch: str,
    default_note: str = "",
    known_keys: set[str] | None = None,
) -> None:
    """把某源 fetcher 暴露的「列表页条目」sink 转成应采行并落库 (契约 §3.1/§6).

    2026-10-15 覆盖扩源的单点接线: 各源只负责在 fetcher 侧 append 事实
    (``collect_expected.listing_entry`` 形状), 键生成/时间档/observed_at/run_kind
    全在 ``expected_rows_from_listing`` 一处完成 —— 禁逐源复制粘贴转换逻辑。

    容错边界与 ``_record_expected_rows`` 完全一致 (构造与写入异常都只降级到本源自己的
    ``expected_<source_id>`` / ``_error`` 计数, 采集主链不受影响)。``observed_at`` 取
    **本批记录墙钟** (CN ISO): 它只声明「我们何时看的」, 对 ``listed_at`` 为空的行是
    唯一的窗口定位值, 但**不得**被当作源侧发布时间 (契约 §4 禁则)。

    **有意不返回** ``_record_expected_rows`` 的返回值: 该函数的写失败语义正由并发会话
    收敛为三态 (``int | Unknown``; ``Unknown`` = 失败/不可判, **不是**「确认零条」),
    而本接线点的调用方只读 ``stats`` (计数键 + ``_error`` 键) —— 不做二态消费即没有
    「把 Unknown 当 0」的误读面, 也不与那次签名收敛耦合。

    ``known_keys`` 非 None 时先按条目键过滤已登记行 (高频 live 轮询用: ``record_expected_items``
    本身按主键幂等 upsert, 过滤只是省掉每轮重复写; 计数键随之表示**本轮新登记**条数,
    全量扫描条数由调用方另记)。落库仍是单事务 upsert, 语义不变。
    """
    observed_at = _dt.datetime.now(tz=CN_TZ).isoformat(timespec="seconds")

    def build() -> list[dict[str, Any]]:
        rows = expected_rows_from_listing(
            sink,
            source_id=source_id,
            biz_date=biz_date,
            observed_at=observed_at,
            run_kind=batch,
            default_note=default_note,
        )
        if known_keys:
            rows = [row for row in rows if row["item_key"] not in known_keys]
        return rows

    _record_expected_rows(
        st,
        stats,
        build,
        count_key=f"expected_{source_id}",
        batch=batch,
    )


def _call_with_expected_sink(
    fetch_fn: Callable[..., Any],
    *args: Any,
    expected_sink: list[dict[str, Any]] | None,
    **kwargs: Any,
) -> Any:
    """调用 fetcher 并在其**可接受**时透传 ``expected_sink`` (兼容既有测试替身).

    契约签名含 ``expected_sink``, 但仓内多处测试替身只声明原形参 (``lambda until=None``
    等) —— 故仅在目标可接受 (显式形参或 ``**kwargs``) 时透传, 否则按原形参调用
    (观测面在这些替身上为 0 行; 生产真实函数恒接受)。探形参与
    ``engine_assembly`` / ``after_hours_trading`` 的同类可选形参处理同法。
    """
    try:
        params = dict(inspect.signature(fetch_fn).parameters)
    except (TypeError, ValueError):
        params = {}
    accepts = "expected_sink" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    if accepts:
        return fetch_fn(*args, expected_sink=expected_sink, **kwargs)
    return fetch_fn(*args, **kwargs)


def _call_with_source_health(
    fetch_fn: Callable[..., Any], *args: Any, source_health: dict[str, str]
) -> Any:
    """调用 fetcher 并在其**可接受**时透传 source_health 健康收据字典.

    与 _call_with_expected_sink 同因: 仓内多处测试替身只声明原形参
    (如 fetch_etf_share 的 lambda day: []), 无条件下透传会 TypeError 打断批;
    生产真实 fetcher (fetch_etf_share / fetch_zt_lhb 同款 source_health 通道)
    恒接受该关键字。探形参与 _call_with_expected_sink 同法, 不新开旁路。
    """
    try:
        params = dict(inspect.signature(fetch_fn).parameters)
    except (TypeError, ValueError):
        params = {}
    accepts = "source_health" in params or any(
        p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
    )
    if accepts:
        return fetch_fn(*args, source_health=source_health)
    return fetch_fn(*args)


def _call_fetch_gov_watch(
    fetch_fn: Callable[..., Any],
    cfg: IntelConfig,
    known_urls: set[str],
    today: date,
    expected_sink: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, bool]]:
    """调用 gov_watch 抓取并透传应采 sink (兼容既有 3 形参 ``fetch_gov_watch`` 替身)."""
    return _call_with_expected_sink(fetch_fn, cfg, known_urls, today, expected_sink=expected_sink)


def _collect_gov_watch(
    st: IntelStore,
    cfg: IntelConfig,
    today: date,
    stats: dict[str, Any],
    *,
    batch: str,
) -> tuple[list[dict[str, Any]], dict[str, bool]]:
    """gov-watch 政务官网巡检采集 (SPEC §7.1, A1): 列表差分 + 详情 + PDF.

    两个入口共用本函数 —— preopen 批 (每日 07:30 一次) 与 gov_watch 独立批
    (每 30 分钟, ``run_gov_watch``); 靠 seen 备忘录跨轮去重, 同一实现。
    返回 (文档列表, {site_id: ok}); 采集异常只降级不炸批 (查 stats
    ``gov_watch_error``), 与 preopen 批历史语义一致。

    2026-10-15: 列表页**暴露的每条条目**经 ``expected_sink`` 记入应采条目清单
    (统计键 ``expected_gov_watch``); 记录失败只降级 (``expected_gov_watch_error``),
    采集主链判据/阈值一字未改。
    """
    stats["src_gov_watch"] = 0
    stats["expected_gov_watch"] = 0
    gw: list[dict[str, Any]] = []
    gw_health: dict[str, bool] = {}
    expected_sink: list[dict[str, Any]] = []
    # 可重放源但同套窗口门控: 离线 fixture 测试零触网, 生产近两日窗口巡检
    if today < _cn_today() - timedelta(days=1):
        return gw, gw_health
    _gw_t0 = time.perf_counter()
    try:
        from my_trader_pkg.intel.gov_watch import fetch_gov_watch

        known_urls = {
            r["url"]
            for r in st.query_rows(
                # 站点清单经 json_each 单参展开, 不做占位符拼接: 绑定参数个数
                # 恒为 1, 与清单长度解耦, 站点增删不再抛 "Incorrect number of
                # bindings" (2026-10-16 扩源实测命中, 该异常被下方 except 吞成
                # gov_watch_error —— 表现是「巡检失败」而非「SQL 少一个占位符」,
                # 排查面极差)。SQL 文本是相邻字面量拼成的常量, 无运行时字符串
                # 拼接面 (原 + ", ".join(...) 写法命中 bandit B608 动态 SQL)。
                "SELECT url FROM documents WHERE source_id IN (SELECT value FROM json_each(?))",
                (json.dumps(list(_GOV_WATCH_SITES), ensure_ascii=False, allow_nan=False),),
            )
        }
        gw, gw_health = _call_fetch_gov_watch(
            fetch_gov_watch, cfg, known_urls, today, expected_sink
        )
        for site_id, ok in gw_health.items():
            n_rows = sum(1 for d in gw if d.get("site_id") == site_id)
            # R2-B2: t0 keyword-only 必填 (master #4895 漏传 → 巡检记账恒 TypeError
            # 被 try 吞成静默失败)
            _record_fetch_health(st, site_id, batch, today, ok, t0=_gw_t0, n_rows=n_rows)
        archive_receipt = raw_archive.archive_raws_receipt(cfg, "gov_watch", today, gw)
        if archive_receipt.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
            gw = []
            for site_id in list(gw_health):
                gw_health[site_id] = False
                _record_fetch_health(
                    st,
                    site_id,
                    batch,
                    today,
                    False,
                    t0=_gw_t0,
                    n_rows=0,
                    note=f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}",
                )
    except Exception as e:
        logger.warning("gov-watch 巡检失败: %s", e)
        stats["gov_watch_error"] = f"{e!r}"[:200]
        gw, gw_health = [], {}
    # 应采条目记录在采集 try 之外 (独立容错边界): 记录失败绝不污染 gov_watch_error
    # (那是「采集失败」的面, 混入会让批次误判致命)
    _record_expected_rows(
        st,
        stats,
        lambda: expected_sink,
        count_key="expected_gov_watch",
        batch=batch,
    )
    stats["src_gov_watch"] = len(gw)
    return gw, gw_health


def _land_gov_watch(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    gw: list[dict[str, Any]],
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
) -> None:
    """gov-watch 文档落库 + 归因 (preopen 批与 gov_watch 独立批同一落库链)."""
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, raw_to_document

    for raw in sorted_docs(gw):
        site_id = str(raw.pop("site_id", "") or "gov_ncac")
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id=site_id)


def _run_gov_sources(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
    *,
    batch: str = "preopen",
    degraded_sources: set[str] | None = None,
    replay: bool = False,
) -> None:
    """政策新闻通道: 联播文字稿 (历史可回溯) + 部委快讯滚动流.

    - cctv: 拉 [since, today-1] —— 当日批次运行时今晚联播未播, 只取
      昨日及以前; 周末窗口 (周一消费周五/六/日) 由 watermark 回看覆盖;
    - flash: THS/新浪滚动流 (无历史), 按 publish_date ≤ today 过滤;
      历史回放 (today 距今 >1 天) 直接跳过, 滚动流无法回补且防未来泄漏.
    """
    from my_trader_pkg.intel import fetchers_gov as fg
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, raw_to_document

    # 启动段埋点 (2026-09-19): 该函数首个外部 HTTP 之前是 preopen 零日志静默期的
    # 主要嫌疑区 (09-17 的 84m55s 空白止于本函数内 ths 首个请求完成时)。
    # 实测这四个 import 仅 0.27s, 故埋点用于把「进入通道」与「首请求」切开。
    _log_startup_stage(f"进入政策新闻通道 (batch={batch}, replay={replay})")

    # P1-1 审计收口: 回放判定走显式 replay 参数 (生产批会合并运行时红牌,
    # degraded_sources 恒为集合, 不能再以 is not None 判回放)
    is_replay = replay
    degraded_sources = degraded_sources or set()
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()
    until = today - timedelta(days=1)
    wm = st.get_watermark("gov_cctv")
    since = (wm or until - timedelta(days=cfg.news_cctv_lookback_days)) - timedelta(
        days=cfg.watermark_backtrack_days
    )
    since = max(since, until - timedelta(days=cfg.news_cctv_lookback_days))
    cctv_watermark: date | None = None
    if "cctv" in degraded_sources:
        cctv: list[dict[str, Any]] = []
        cctv_ok = False
        logger.info("cctv 源降级复现 (回放): 跳过")
    else:
        t0 = time.perf_counter()
        try:
            fetched_cctv = retry_call(SOURCES["cctv"], lambda: fg.fetch_cctv(since, until))
            cctv = fetched_cctv
            cctv_covered = fetched_cctv.complete
            if cctv_covered:
                cctv_watermark = fetched_cctv.covered_days[-1]
            archive_receipt = raw_archive.archive_raws_receipt(cfg, "cctv", today, cctv)
            archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
            cctv_ok = bool(cctv_covered and archive_ok)
            if not archive_ok:
                cctv = []
            _record_fetch_health(
                st,
                "cctv",
                batch,
                today,
                cctv_ok,
                t0=t0,
                n_rows=len(cctv),
                note=(
                    f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    if not archive_ok
                    else ";".join(fetched_cctv.errors)
                    or ("" if cctv_covered else "coverage_incomplete")
                ),
            )
        except Exception as e:
            cctv = []
            _record_fetch_health(st, "cctv", batch, today, False, t0=t0, note=f"{e!r}"[:200])
            cctv_ok = False
    stats["src_gov_cctv"] = len(cctv)
    flash: list[dict[str, Any]] = []
    flash_ok = False
    if today >= _cn_today() - timedelta(days=1):
        if "gov_flash" in degraded_sources:
            logger.info("gov_flash 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                flash = retry_call(SOURCES["gov_flash"], lambda: fg.fetch_gov_flash(until=today))
                archive_receipt = raw_archive.archive_raws_receipt(cfg, "gov_flash", today, flash)
                archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                flash_ok = bool(archive_ok)
                if not archive_ok:
                    flash = []
                _record_fetch_health(
                    st,
                    "gov_flash",
                    batch,
                    today,
                    flash_ok,
                    t0=t0,
                    n_rows=len(flash),
                    note=(
                        ""
                        if archive_ok
                        else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    ),
                )
            except Exception as e:
                flash = []
                _record_fetch_health(
                    st, "gov_flash", batch, today, False, t0=t0, note=f"{e!r}"[:200]
                )
    stats["src_gov_flash"] = len(flash)
    # 新浪财经滚动 (C4 扩充): 仅 preopen 批, snapshot_full 无游标独立记账,
    # 与 gov_flash 四路合并通道不同轨。滚动流无历史 —— 与 gov_flash /
    # xinhua_roll 同款历史日门: 历史回放 (today 距今 >1 天) 直接不抓。窗口过滤
    # 只能事后丢弃, 白抓一次外网且给历史日留 ok=1 假绿行 (2026-09-12 审计:
    # 本条与 em_724 漏装同款门, 同函数内 xinhua_roll 已立先例)。
    sina: list[dict[str, Any]] = []
    if batch == "preopen" and today >= _cn_today() - timedelta(days=1):
        if "sina_roll" in degraded_sources:
            logger.info("sina_roll 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                sina = retry_call(SOURCES["sina_roll"], lambda: fg.fetch_sina_roll(until=today))
                archive_receipt = raw_archive.archive_raws_receipt(cfg, "sina_roll", today, sina)
                archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                if not archive_ok:
                    sina = []
                _record_fetch_health(
                    st,
                    "sina_roll",
                    batch,
                    today,
                    archive_ok,
                    t0=t0,
                    n_rows=len(sina),
                    note=(
                        ""
                        if archive_ok
                        else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    ),
                )
            except Exception as e:
                sina = []
                _record_fetch_health(
                    st, "sina_roll", batch, today, False, t0=t0, note=f"{e!r}"[:200]
                )
    stats["src_sina_roll"] = len(sina)
    # 东财 7x24 (C5 扩充): 仅 preopen 批, snapshot_full 独立记账 (同 sina_roll 轨)。
    # 滚动流无历史 —— 同 sina_roll 补装历史日门 (2026-09-12 审计同型余项)。
    em: list[dict[str, Any]] = []
    if batch == "preopen" and today >= _cn_today() - timedelta(days=1):
        if "em_724" in degraded_sources:
            logger.info("em_724 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                em = retry_call(SOURCES["em_724"], lambda: fg.fetch_em_flash(until=today))
                archive_receipt = raw_archive.archive_raws_receipt(cfg, "em_724", today, em)
                archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                if not archive_ok:
                    em = []
                _record_fetch_health(
                    st,
                    "em_724",
                    batch,
                    today,
                    archive_ok,
                    t0=t0,
                    n_rows=len(em),
                    note=(
                        ""
                        if archive_ok
                        else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    ),
                )
            except Exception as e:
                em = []
                _record_fetch_health(st, "em_724", batch, today, False, t0=t0, note=f"{e!r}"[:200])
    stats["src_em_724"] = len(em)
    # 新华社电稿通道 (信息源扩容 SPEC §7.2, A2): preopen 批独立记账, 首发源 T0.
    # 滚动流无历史 (与 flash 同款窗口门控): 历史回放 (today 距今 >1 天) 跳过,
    # 防未来泄漏且离线 fixture 测试零触网
    xh: list[dict[str, Any]] = []
    if batch == "preopen" and today >= _cn_today() - timedelta(days=1):
        if "xinhua_roll" in degraded_sources:
            logger.info("xinhua_roll 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                from my_trader_pkg.intel.fetchers_xinhua import fetch_xinhua_roll

                xh = retry_call(SOURCES["xinhua_roll"], lambda: fetch_xinhua_roll(until=today))
                archive_receipt = raw_archive.archive_raws_receipt(cfg, "xinhua_roll", today, xh)
                archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                if not archive_ok:
                    xh = []
                _record_fetch_health(
                    st,
                    "xinhua_roll",
                    batch,
                    today,
                    archive_ok,
                    t0=t0,
                    n_rows=len(xh),
                    note=(
                        ""
                        if archive_ok
                        else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    ),
                )
            except Exception as e:
                xh = []
                _record_fetch_health(
                    st, "xinhua_roll", batch, today, False, t0=t0, note=f"{e!r}"[:200]
                )
    stats["src_xinhua_roll"] = len(xh)
    # 应采条目记录 (2026-10-15 漏采/时效校准契约 §6): xh **全量**记为应采 (含未入库/
    # 后被窗口或去重挡掉的), 与 documents 相减才能度量漏采; listed_at='' +
    # precision=none + observed_at=本批记录时刻 —— URL 里的日期只进 extra_json 作证据,
    # 禁当源侧发布时刻 (契约 §4 禁则)。记录失败只 warning + stats, 不炸批。
    _record_expected_rows(
        st,
        stats,
        lambda: _xinhua_expected_rows(xh, today),
        count_key="expected_xinhua_roll",
        batch=batch,
    )
    # 中国证券报 (2026-09-14 接入, 信息源扩容 SPEC §7 A 线): preopen 批独立记账。
    # 数据面 = 站方 mi4rss 结构化数组, published_at 取真实发布时刻 (分钟级 PIT,
    # 优于同族滚动流的「采集时刻充发布时刻」)。滚动窗口无历史 —— 同
    # xinhua_roll/sina_roll 历史日门: 历史回放 (today 距今 >1 天) 跳过, 防未来
    # 泄漏且离线 fixture 测试零触网。shadow 闸由 _process_news 内置 (注册表
    # shadow_until=2026-09-16), 期内只记健康度不进下游。
    cs: list[dict[str, Any]] = []
    # 应采 sink (2026-10-15 覆盖扩源): fetcher 侧 append 列表页条目, 下方单点落库;
    # 无论抓取成功/降级/异常都照常记录 (降级时 sink 为空 ⇒ 计数 0, 不伪造观测面)
    cs_expected: list[dict[str, Any]] = []
    if batch == "preopen" and today >= _cn_today() - timedelta(days=1):
        if "cs_news" in degraded_sources:
            logger.info("cs_news 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                from my_trader_pkg.intel.fetchers_cs import fetch_cs_news

                cs = retry_call(
                    SOURCES["cs_news"],
                    lambda: _call_with_expected_sink(
                        fetch_cs_news, today, expected_sink=cs_expected
                    ),
                )
                archive_receipt = raw_archive.archive_raws_receipt(cfg, "cs_news", today, cs)
                archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                if not archive_ok:
                    cs = []
                _record_fetch_health(
                    st,
                    "cs_news",
                    batch,
                    today,
                    archive_ok,
                    t0=t0,
                    n_rows=len(cs),
                    note=(
                        ""
                        if archive_ok
                        else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                    ),
                )
            except Exception as e:
                cs = []
                _record_fetch_health(st, "cs_news", batch, today, False, t0=t0, note=f"{e!r}"[:200])
    stats["src_cs_news"] = len(cs)
    # 时间语义: 站方 pubDate 真实发布时刻 ⇒ minute; 缺 pubDate 的条目记 none (禁冒充)
    _record_expected_from_listing(
        st, stats, cs_expected, source_id="cs_news", biz_date=today, batch=batch
    )
    # 证券时报电子报 (2026-09-14 接入, 信息源扩容 SPEC §7 A 线·第二批): preopen 批独立记账。
    # 数据面 = 日期化版面页, 单次 1 请求即得当日全量列表 (每个 node 页内嵌同一份);
    # **已按标题特征排除公告类** (当日列表 93% 是「信息披露」版, 已由 cninfo 覆盖;
    # 过滤口径经业主裁决 2026-09-14「按标题特征排除」)。
    # 电子报按日期寻址 ⇒ 回放传历史日即重抓该日刊, 天然无未来泄漏 —— **故不设**
    # cs_news/xinhua_roll 那条「历史回放跳过」门: 该门是为滚动流(无历史)设的,
    # 对日期寻址源属多余且会误伤回放(回放本该能重抓历史日)。
    # shadow 闸由 _process_news 内置 (注册表 shadow_until=2026-09-16)。
    stcn: list[dict[str, Any]] = []
    stcn_expected: list[dict[str, Any]] = []
    if batch == "preopen":
        if "stcn_news" in degraded_sources:
            logger.info("stcn_news 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                from my_trader_pkg.intel.fetchers_stcn import fetch_stcn_news

                stcn = retry_call(
                    SOURCES["stcn_news"],
                    lambda: _call_with_expected_sink(
                        fetch_stcn_news, today, expected_sink=stcn_expected
                    ),
                )
                _record_fetch_health(st, "stcn_news", batch, today, True, t0=t0, n_rows=len(stcn))
                # stcn/zqrb 为日期寻址电子报可按日重抓（建设方案 §8.4 可再生口径），
                # 不归档——白名单不含，调用为死接线，20261003 审计 F-27 清理
            except Exception as e:
                stcn = []
                _record_fetch_health(
                    st, "stcn_news", batch, today, False, t0=t0, note=f"{e!r}"[:200]
                )
    stats["src_stcn_news"] = len(stcn)
    # 时间语义: 日刊只有刊期日 (正文 00:00 是占位) ⇒ day 档, listed_at 归该日 00:00+08:00;
    # 该档只作窗口定位, 不得据此算分钟级延迟 (契约 §4), 故不进延迟分布
    _record_expected_from_listing(
        st, stats, stcn_expected, source_id="stcn_news", biz_date=today, batch=batch
    )
    # 证券日报电子报 (2026-09-14 接入, SPEC §7 A 线·**第三批**): 同 stcn_news 形态 ——
    # 日期化版面页 node_1 (当日超集, 单次 1 请求即得全量), 已按标题特征排除公告类
    # (88–89% 是信息披露版, 已由 cninfo 覆盖), 过滤件与 stcn_news 共用
    # epaper_common.is_announcement_title。同样按日期寻址 ⇒ 不设「历史回放跳过」门。
    # shadow 闸由 _process_news 内置 (注册表 shadow_until=2026-09-16)。
    zqrb: list[dict[str, Any]] = []
    zqrb_expected: list[dict[str, Any]] = []
    if batch == "preopen":
        if "zqrb_news" in degraded_sources:
            logger.info("zqrb_news 源降级复现 (回放): 跳过")
        else:
            t0 = time.perf_counter()
            try:
                from my_trader_pkg.intel.fetchers_zqrb import fetch_zqrb_news

                zqrb = retry_call(
                    SOURCES["zqrb_news"],
                    lambda: _call_with_expected_sink(
                        fetch_zqrb_news, today, expected_sink=zqrb_expected
                    ),
                )
                _record_fetch_health(st, "zqrb_news", batch, today, True, t0=t0, n_rows=len(zqrb))
                # stcn/zqrb 为日期寻址电子报可按日重抓（建设方案 §8.4 可再生口径），
                # 不归档——白名单不含，调用为死接线，20261003 审计 F-27 清理
            except Exception as e:
                zqrb = []
                _record_fetch_health(
                    st, "zqrb_news", batch, today, False, t0=t0, note=f"{e!r}"[:200]
                )
    stats["src_zqrb_news"] = len(zqrb)
    # 时间语义与 stcn_news 同 (刊期日 ⇒ day 档; 只作窗口定位, 不进延迟分布)
    _record_expected_from_listing(
        st, stats, zqrb_expected, source_id="zqrb_news", biz_date=today, batch=batch
    )
    # gov-watch 政务官网 (SPEC §7.1, A1): preopen 批是每日一次的入口, 采集与
    # 落库走与 gov_watch 独立批共用的 _collect_gov_watch / _land_gov_watch
    # (2026-09-12 拆自 live 轮内); afterclose 批历史语义不采 gov。
    gw: list[dict[str, Any]] = []
    if batch == "preopen":
        gw, _ = _collect_gov_watch(st, cfg, today, stats, batch=batch)
    else:
        stats["src_gov_watch"] = 0
    if is_replay:
        cctv = _filter_raws_window(cctv, batch, today)
        flash = _filter_raws_window(flash, batch, today)
        sina = _filter_raws_window(sina, batch, today)
        em = _filter_raws_window(em, batch, today)
        xh = _filter_raws_window(xh, batch, today)
        cs = _filter_raws_window(cs, batch, today)
        # stcn 不加窗口过滤: 电子报整刊发布日期 = 刊期日, 无跨窗条目
        gw = _filter_raws_window(gw, batch, today)
    for raw in sorted_docs([*cctv, *flash]):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active)
    for raw in sorted_docs(sina):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="sina_roll")
    for raw in sorted_docs(em):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="em_724")
    for raw in sorted_docs(xh):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(
            st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="xinhua_roll"
        )
    for raw in sorted_docs(cs):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="cs_news")
    for raw in sorted_docs(stcn):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="stcn_news")
    for raw in sorted_docs(zqrb):
        doc = raw_to_document(SOURCE_NEWS, raw)
        stats["docs_seen"] += 1
        _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="zqrb_news")
    _land_gov_watch(st, cfg, cm, gw, today, stats, negatives, llm_active)
    # 2026-10-06 普查 #6: 空抓不推水位 (cctv 的 `since` 受 news_cctv_lookback_days
    # 封顶, 空抓推进会让窗口被 lookback 夹死后漏掉窗内迟到的联播稿)
    if cctv_watermark is not None:
        _advance_watermark(st, "gov_cctv", cctv_watermark, ok=cctv_ok, n_rows=len(cctv))
    _advance_watermark(st, "gov_flash", today, ok=flash_ok, n_rows=len(flash))


def _insert_market_doc(
    st: IntelStore,
    cfg: IntelConfig,
    doc: Document,
    source_id: str,
    today: date,
    stats: dict[str, Any],
) -> None:
    """市场级汇总文档直插 documents 留痕 (不走池): 两融/ETF 等无标的源."""
    from my_trader_pkg.intel.source_registry import SOURCES, authority_for, extra_json_for

    spec = SOURCES[source_id]
    doc_authority = authority_for(
        str(getattr(doc, "author", "") or ""), spec.authority if spec else 0.5
    )
    if not st.insert_document(
        {
            "doc_id": doc.doc_id,
            "source": doc.source,
            "url": doc.url,
            "title": doc.title,
            "content": doc.content,
            "publish_date": doc.publish_date.isoformat(),
            "published_at": _doc_published_at(doc),
            "symbols": list(doc.symbols),
            "event_kind": "市场数据",
            "direction": "中性",
            "source_id": source_id,
            "doc_type": spec.doc_type,
            "authority": doc_authority,
            "author": getattr(doc, "author", "") or "",
            "extra_json": extra_json_for(spec, getattr(doc, "extra", None) or {}),
        }
    ):
        return  # 幂等: 同日重跑不重复处理
    stats["docs_new"] += 1


def _collect_market_source(
    st: IntelStore,
    cfg: IntelConfig,
    source_id: str,
    fetch_fn: Callable[[], list[dict[str, Any]]],
    today: date,
    stats: dict[str, Any],
    *,
    run_kind: str,
    replay: bool,
    degraded_sources: set[str],
    source_health: dict[str, str],
) -> tuple[int, bool] | None:
    """市场级单源一次采集: 降级/回放 L3/非交易日闸 → 取数 → raw 归档 → 健康记账 → 落库.

    自 ``_run_market_sources`` 循环体原样抽出 (B-02 步骤 3: 人气榜快批与 afterclose 兜底共用
    同一采集体, 禁第二实现)。``run_kind`` 即健康行的 run_kind。返回 ``(行数, ok)`` 交调用方推进
    水位; 跳过 (降级/回放 L3/非交易日) 或 shadow 期返回 ``None``, 不推水位。
    """
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    if source_id in degraded_sources:
        logger.info("%s 源降级复现 (回放): 跳过", source_id)
        return None
    spec = SOURCES[source_id]
    if replay and str(spec.backfill or "").upper() == "L3":
        # L3 源 = 仅当日截面、历史不可回溯 (hot_rank: 榜单接口无日期参数) ——
        # 回放抓取会把「今日实时截面」以历史日 publish_date 盖进回放库 = 伪造
        # PIT 序列 (SPEC 20260912 §5.5/§6.9-27 禁代理伪造; 与 backfill.py 的
        # L3 拒绝同口径)。记 ok=0 留痕后跳过, 不触碰实时接口 (2026-09-12 24h 审计)。
        t0 = time.perf_counter()
        _record_fetch_health(st, source_id, run_kind, today, False, t0=t0, note=_L3_REPLAY_SKIP)
        stats[f"src_{source_id}"] = 0
        return None
    # 非交易日截面闸 (2026-10-06 普查 #3, 高: 数据正确性): 无日期参数源 hot_rank /
    # lhb_yybph 接口**无日期参数** (截面恒为「当前时点」), fetcher 把传入业务日写进
    # url/publish_date ⇒ 长假每天都生成新 doc_id, 把同一份截面盖成 10-01/10-02/10-05
    # (实证: lhb_yybph 815+796+719 行标题 100% 命中 09-30)。回放链的 L3 门只覆盖
    # replay=True —— 生产端假日跑走的是同一条伪造 PIT 边, 故此处按同一判据收口。
    # 失败可见性: 记 ok=0 + note 留痕 (与上方回放门同款), 不静默跳过。
    cross_note = td_gate.cross_section_skip_reason(source_id, today)
    if cross_note:
        t0 = time.perf_counter()
        _record_fetch_health(st, source_id, run_kind, today, False, t0=t0, note=cross_note)
        stats[f"src_{source_id}"] = 0
        stats.setdefault("non_trading_day_skipped", []).append(source_id)
        logger.warning("%s 非交易日跳过 (不得跨日盖章): %s", source_id, cross_note)
        return None
    t0 = time.perf_counter()
    try:
        raws = retry_call(SOURCES[source_id], fetch_fn)
        archive_receipt = raw_archive.archive_raws_receipt(cfg, source_id, today, raws)
        archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
        ok = bool(archive_ok)
        if not archive_ok:
            raws = []
        src_note = source_health.get(source_id, "")
        if archive_ok:
            # 两面皆零 = 本源整面零有效行: 只有 fetcher 真的写了降级收据才升级
            # 为失败; 离线替身不写收据 ⇒ 仍走既有 ok=1 + silent_empty 口径,
            # 不改旧行为面 (存量测试与历史回补的判据不变)。
            if source_id == "etf_share" and src_note and not raws:
                ok = False
            _record_fetch_health(
                st, source_id, run_kind, today, ok, t0=t0, n_rows=len(raws), note=src_note
            )
        else:
            _record_fetch_health(
                st,
                source_id,
                run_kind,
                today,
                False,
                t0=t0,
                note=f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                + (f"; {src_note}" if src_note else ""),
            )
    except FetchCoverageError as e:
        raws = []
        ok = False
        note = f"{e!r}"
        if source_id == "margin":
            diagnostic = raw_archive.archive_fetch_coverage_failure(
                cfg, source_id, today, e.partial_rows, e.coverage
            )
            stats[f"src_{source_id}_coverage_failure"] = diagnostic
            note = diagnostic["note"]
        _record_fetch_health(st, source_id, run_kind, today, False, t0=t0, note=note)
    except Exception as e:
        raws = []
        _record_fetch_health(st, source_id, run_kind, today, False, t0=t0, note=f"{e!r}"[:200])
        ok = False
    stats[f"src_{source_id}"] = len(raws)
    # R2-B1: shadow 门从 fetch 前移到 fetch+记账后 —— §14.1 语义是「期内
    # 只记 source_health 不进下游」, 门序前置会让观察期零健康度行 (观察期
    # 无任何产出); 下游与水位在 shadow 期一并跳过 (本源水位无取数消费方,
    # 与 std_entries 的处理入口内门不同位, 独立审计 NP-1 核实无功能后果)
    if _shadow_gate(source_id, cfg, today, stats):
        return None
    for raw in sorted_docs(raws):
        doc = raw_to_document(SOURCE_RESEARCH, raw)
        _insert_market_doc(st, cfg, doc, source_id, today, stats)
    return len(raws), ok


#: 人气榜独立快批的 run_kind (B-02 步骤 3)。与任务短名同值: 采集状态页按
#: ``PREFIX + run_kind`` 把生产健康行关联到计划任务 (web_monitor.collection_status)。
HOT_RANK_REFRESH_RUN_KIND = "hot_rank_refresh"
#: 人气榜库旁锁的最长等待 (秒)。afterclose 兜底须等过快批单槽 300+60 秒, 免得快批正采时
#: afterclose 抢不到锁就记失败; 快批自身短等, 拿不到锁即返回失败留给下一槽重试。
HOT_RANK_LOCK_WAIT_S_AFTERCLOSE = 360.0
HOT_RANK_LOCK_WAIT_S_REFRESH = 60.0
#: 锁忙时 afterclose 健康行 (ok=0) 的备注。
HOT_RANK_LOCK_BUSY_NOTE = "hot_rank_lock_busy"
_HOT_RANK_LOCK_POLL_S = 0.5


def _hot_rank_collected(st: IntelStore, today: date) -> list[str]:
    """当日人气榜已采的健康行来源 (run_kind); 未采返回空列表。

    已采 = 某条 hot_rank ``ok=1`` 健康行 (run_kind 不限) 且库内当日人气榜文档数 ≥ 该行
    ``n_rows`` (且至少 1 条) —— 只有文档没有成功行 (部分写入)、``ok=1`` 零文档 (空截面)、
    ``ok=1`` 但文档残缺 (少于该行取到的行数) 都不算已采。
    """
    n_docs = len(st.hot_rank_rows(today))
    if not n_docs:
        return []
    return sorted(
        {
            str(row.get("run_kind") or "")
            for row in st.source_health_for(today)
            if str(row.get("source_id")) == "hot_rank"
            and bool(row.get("ok"))
            and n_docs >= int(row.get("n_rows") or 0)
        }
    )


def _mark_hot_rank_already_collected(
    st: IntelStore, today: date, stats: dict[str, Any], sources: list[str]
) -> None:
    """「已采即跳过」留痕: 记已采来源, 并从文档 ``extra.observed_at`` 回填首采观测时刻。"""
    stats["hot_rank_already_collected"] = sources
    first_observed = st.hot_rank_observed_at(today)
    if first_observed:
        stats["hot_rank_observed_at"] = first_observed


def _try_hot_rank_lock(stack: ExitStack, lock_path: Path, wait_s: float) -> bool:
    """在 ``wait_s`` 秒内非阻塞轮询人气榜库旁锁; 取得即挂入 ``stack`` 返回 True, 超时返回 False。

    不用 ``exclusive_file_lock`` 的阻塞兜底: Windows ``LK_LOCK`` 约 10 秒后抛 OSError, 会从
    批体裸冒出 (afterclose 整批中途中断, 快批不写心跳)。获取失败一律在此收口为 False。
    """
    from my_trader_pkg.common.audit import exclusive_file_lock

    deadline = time.monotonic() + max(wait_s, 0.0)
    while True:
        try:
            stack.enter_context(exclusive_file_lock(lock_path, blocking=False))
        except OSError as exc:
            if time.monotonic() >= deadline:
                logger.warning("人气榜锁 %s 在 %.0f 秒内未取得: %r", lock_path, wait_s, exc)
                return False
            time.sleep(_HOT_RANK_LOCK_POLL_S)
        else:
            return True


def _hot_rank_lock_busy(
    st: IntelStore, today: date, stats: dict[str, Any], *, run_kind: str
) -> str:
    """锁等不到时的收口: 持锁方已采完 → 已采; 快批 → ``failed`` (退出码 1, 下一槽重试);
    afterclose → 记 ``ok=0`` + ``hot_rank_lock_busy`` 健康行后 ``skipped``, 批内其余源照常。"""
    stats["hot_rank_lock_busy"] = True
    sources = _hot_rank_collected(st, today)
    if sources:
        _mark_hot_rank_already_collected(st, today, stats, sources)
        return "already_collected"
    if run_kind == HOT_RANK_REFRESH_RUN_KIND:
        return "failed"
    _record_fetch_health(
        st, "hot_rank", run_kind, today, False, t0=time.perf_counter(), note=HOT_RANK_LOCK_BUSY_NOTE
    )
    stats["src_hot_rank"] = 0
    return "skipped"


def _collect_hot_rank_snapshot(
    st: IntelStore,
    cfg: IntelConfig,
    today: date,
    stats: dict[str, Any],
    *,
    run_kind: str,
    replay: bool = False,
    degraded_sources: set[str] | None = None,
) -> str:
    """人气榜当日截面的唯一写入口 (B-02 步骤 3, 按 R14 建议裁决 (已由用户采纳))。

    主采集 = 15:50 独立快批 ``hot_rank_refresh`` (16:05/16:20 两槽已采即跳过); afterclose
    只在快批当日未采到时兜底补采, 不重复采 —— 榜单无日期参数、截面随时点变化, 两个时点
    各写一份会在同一 publish_date 下混出两份截面 (同码同 doc_id 取先写者, 新进榜的码再追加,
    名次重复、总数超 100)。故「核已采 → 取数 → 落库」整段在库旁独占锁内串行: 先到者写,
    后到者见已采即跳过 (不写健康行, 不覆盖先到者的成功行)。

    来源观测时刻: 每条文档 ``extra.observed_at`` (由 ``hot_rank_fetch.to_raws`` 写入) 与
    ``stats["hot_rank_observed_at"]`` 记本次取数时刻, 健康行 run_kind 记采集来源。

    返回 ``already_collected`` / ``ok`` / ``failed`` / ``skipped`` (降级、回放 L3、非交易日或
    shadow 期; 后三者由采集体照旧记 ok=0 留痕)。

    锁等不到 (见 ``_try_hot_rank_lock`` / ``_hot_rank_lock_busy``) 绝不向批体抛异常: 快批返回
    ``failed`` 留给下一槽; afterclose 记 ``ok=0`` + ``hot_rank_lock_busy`` 后返回 ``skipped``。
    """
    from my_trader_pkg.intel import hot_rank_fetch

    if "hot_rank" in (degraded_sources or ()):
        # 源已降级: 与 _collect_market_source 的降级闸同口径直接跳过, 不取库旁锁、不读库
        # (锁路径由 cfg.db_path 推导, 降级时无须触达)。
        logger.info("hot_rank 源降级: 跳过 (%s)", run_kind)
        return "skipped"

    observed: list[str] = []

    def _fetch() -> list[dict[str, Any]]:
        rows = hot_rank_fetch.fetch_hot_rank()
        observed.extend(str(row.get("ts") or "") for row in rows[:1])
        return hot_rank_fetch.to_raws(rows, today)

    def _collect() -> str:
        if not replay:
            sources = _hot_rank_collected(st, today)
            if sources:
                _mark_hot_rank_already_collected(st, today, stats, sources)
                logger.info("人气榜 %s 已由 %s 采集, 本次 (%s) 跳过", today, sources, run_kind)
                return "already_collected"
        outcome = _collect_market_source(
            st,
            cfg,
            "hot_rank",
            _fetch,
            today,
            stats,
            run_kind=run_kind,
            replay=replay,
            degraded_sources=set(degraded_sources or ()),
            source_health={},
        )
        if observed:
            stats["hot_rank_observed_at"] = observed[0]
        if outcome is None:
            return "skipped"
        n_rows, ok = outcome
        _advance_watermark(st, "hot_rank", today, ok=ok, n_rows=n_rows)
        return "ok" if ok and n_rows > 0 else "failed"

    if replay:
        return _collect()
    db_path = Path(cfg.db_path).resolve()
    lock_path = db_path.with_name(f".{db_path.name}.hot_rank.lock")
    wait_s = (
        HOT_RANK_LOCK_WAIT_S_REFRESH
        if run_kind == HOT_RANK_REFRESH_RUN_KIND
        else HOT_RANK_LOCK_WAIT_S_AFTERCLOSE
    )
    with ExitStack() as stack:
        if _try_hot_rank_lock(stack, lock_path, wait_s):
            return _collect()
    return _hot_rank_lock_busy(st, today, stats, run_kind=run_kind)


def _run_hot_rank_refresh(cfg: IntelConfig, today: date) -> BatchResult:
    """人气榜独立快批 (``--snapshot-source hot_rank``): 当日已采即跳过, 否则采一次当日截面。

    健康行 run_kind=``hot_rank_refresh`` (生产行, 计入达标率; 不冒充 afterclose 行), 心跳另写
    ``heartbeat/snapshot_hot_rank.json``, 不写 afterclose 心跳。退出码: 已采/采到 → 0;
    取数失败/空截面/降级跳过/锁忙 → 1 (账本记降级完成, 同日后续槽即重试路径); 心跳照写。
    """
    stats: dict[str, Any] = {"docs_new": 0}
    with IntelStore(cfg.db_path) as st:
        status = _collect_hot_rank_snapshot(
            st,
            cfg,
            today,
            stats,
            run_kind=HOT_RANK_REFRESH_RUN_KIND,
            degraded_sources=st.degraded_sources(),
        )
    stats["today"] = status
    ok = status in {"ok", "already_collected"}
    observed = stats.get("hot_rank_observed_at") or "-"
    return BatchResult(
        "snapshot_hot_rank",
        ok=ok,
        message=f"人气榜快批 {today}: {status} (观测时刻 {observed}, 新增 {stats['docs_new']} 条)",
        stats=stats,
    )


def _run_market_sources(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
    *,
    degraded_sources: set[str] | None = None,
    replay: bool = False,
) -> None:
    """C4 市场级源循环 (afterclose, 调用方已过 live 门控).

    - margin / etf_share: 市场级汇总 → documents 直插留痕 (不走池);
    - hot_rank: 东财个股人气榜当日截面 → per-stock documents 留痕 (bc 人气因子前瞻积累,
      SPEC 20260912 §5.5/§14-3; 落法与 margin 同路径, 不另立表)。B-02 步骤 3 起主采集在
      15:50 独立快批, 本批只在快批当日未采到时兜底 (见 ``_collect_hot_rank_snapshot``);
    - lhb_yybph: 龙虎榜营业部质量排行当日截面 → documents 直插留痕 (bc 名册
      「活跃→知名」升级数据面, 只落盘不消费; L3 源回放由下方 L3 门跳过);
    - pbc_omo: 央行公开市场公告 → 政策新闻通道 (_process_news).
    各源独立 watermark / 健康度 / raw 归档, 单源失败只降级不炸批.
    """
    from my_trader_pkg.intel import fetchers_c4 as fc4
    from my_trader_pkg.intel import fetchers_phase2 as fp
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, raw_to_document

    batch = "afterclose"
    is_replay = replay
    degraded_sources = degraded_sources or set()
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()

    def _backtrack(key: str) -> date:
        # 与 _run_phase2_sources._backtrack 同公式: watermark 前推防御性回看。
        # margin 两融 T 日数据发布晚于采集时点 (17:28), 窗口回溯 + 幂等
        # doc_id 使次日批次自动补前日缺口 (2026-09-13 实证: 单日形态下
        # 09-05 起生产库断档且 watermark 照进, 缺口永不回填)。
        # getattr 守卫: 测试替身 store/cfg 不带这两成员 (replay_l3 钉等),
        # 缺成员时窗口退化为 [今日-1, 今日], 语义不变形
        wm = getattr(st, "get_watermark", lambda _k: None)(key)
        return (wm or today - timedelta(days=1)) - timedelta(
            days=getattr(cfg, "watermark_backtrack_days", 0)
        )

    margin_day = today

    def _fetch_margin() -> list[dict[str, Any]]:
        nonlocal margin_day
        margin_day = _ended_trading_day(today, replay=is_replay)
        rows = fc4.fetch_margin(min(_backtrack("margin"), margin_day), day=margin_day)
        if not rows and not is_replay:
            raise ValueError(f"两融汇总已结束交易日返回空: {margin_day}")
        return rows

    # 分面降级收据 (2026-11-20 WO-32): etf_share 沪/深两面独立取数, 单面零有效
    # 行时经既有 source_health 收据通道把 facet_degraded/parse_bad 计数带进本批
    # 健康行 note (与 fetch_zt_lhb 同款通道, 不新开旁路); 两面皆零由下方记账块
    # 按同一收据升级为 ok=0 (整面零有效行 = 该源失败, upstream_parse_zero_guard §4)。
    market_source_health: dict[str, str] = {}
    for source_id, fetch_fn in (
        ("margin", _fetch_margin),
        (
            "etf_share",
            lambda: _call_with_source_health(
                fc4.fetch_etf_share, today, source_health=market_source_health
            ),
        ),
        # 人气榜 (B-02 步骤 3): 主采集已移到 15:50 独立快批 hot_rank_refresh; 本批只在
        # 快批当日未采到时兜底补采 (同一单写入口 _collect_hot_rank_snapshot, 见其 docstring)。
        ("hot_rank", None),
        # 龙虎榜营业部质量排行 (bc 名册「活跃 → 知名」升级数据面第一步,
        # SPEC 20260912 §6.1/§14-2 注记; 2026-09-14 探针: 接口无日期参数
        # 仅当日截面 → L3, 回放由下方 L3 门跳过; 只落盘不消费, 不判知名)
        ("lhb_yybph", lambda: fp.fetch_lhb_yybph(today)),
    ):
        if fetch_fn is None:
            _collect_hot_rank_snapshot(
                st,
                cfg,
                today,
                stats,
                run_kind=batch,
                replay=is_replay,
                degraded_sources=degraded_sources,
            )
            continue
        outcome = _collect_market_source(
            st,
            cfg,
            source_id,
            fetch_fn,
            today,
            stats,
            run_kind=batch,
            replay=is_replay,
            degraded_sources=degraded_sources,
            source_health=market_source_health,
        )
        if outcome is None:
            continue
        n_rows, ok = outcome
        if source_id == "margin":
            _advance_ended_day_watermark(st, source_id, margin_day, ok=ok, n_rows=n_rows)
        else:
            _advance_watermark(st, source_id, today, ok=ok, n_rows=n_rows)
    # pbc_omo: 政策公告走 _process_news (无标的, 权威度×涉及面打分)
    # 空抓不推 (普查 #6) 需要读行数 ⇒ 三条「未取数」分支 (降级/回放/非交易日)
    # 也必须显式绑定零行, 否则下方 len(pbc) 是 UnboundLocalError。
    pbc: list[dict[str, Any]] = []
    pbc_ok = False
    if "pbc_omo" in degraded_sources:
        logger.info("pbc_omo 源降级复现 (回放): 跳过")
    elif is_replay:
        # pbc_omo 是 L3 (无历史截面), 且 fetcher 有「无日期锚点则钉成传入 day」的
        # 回落路径 (fetchers_c4: `d = d or day`, 而 `d < floor` 兜不住回落值) ⇒
        # 回放存在伪造 PIT 边。主路径虽取页面日期, 口径仍应与其余 L3 源统一
        # (2026-09-12 审计: 7 个 L3 源中它是唯一「回放仍实抓」的非良性源)。
        t0 = time.perf_counter()
        _record_fetch_health(st, "pbc_omo", batch, today, False, t0=t0, note=_L3_REPLAY_SKIP)
        stats["src_pbc_omo"] = 0
    elif pbc_cross_note := td_gate.cross_section_skip_reason("pbc_omo", today):
        # 非交易日截面闸 (2026-10-06 普查 #3): pbc_omo 同为「无日期参数列表
        # 滚动」的 L3 源, 回放门只覆盖 replay=True。实证: 同一份「公开市场业务
        # 交易公告 [2026]第192号」被盖章 09-30/10-01/10-02/10-05 四行 (url 尾
        # 哈希 429a5b04 逐行相同, 仅日期段不同) ⇒ 非交易日不得再盖章。
        t0 = time.perf_counter()
        _record_fetch_health(st, "pbc_omo", batch, today, False, t0=t0, note=pbc_cross_note)
        stats["src_pbc_omo"] = 0
        stats.setdefault("non_trading_day_skipped", []).append("pbc_omo")
        logger.warning("pbc_omo 非交易日跳过 (不得跨日盖章): %s", pbc_cross_note)
    else:
        t0 = time.perf_counter()
        try:
            pbc = retry_call(SOURCES["pbc_omo"], lambda: fc4.fetch_pbc_omo(today))
            archive_receipt = raw_archive.archive_raws_receipt(cfg, "pbc_omo", today, pbc)
            archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
            pbc_ok = bool(archive_ok)
            if not archive_ok:
                pbc = []
            _record_fetch_health(
                st,
                "pbc_omo",
                batch,
                today,
                pbc_ok,
                t0=t0,
                n_rows=len(pbc),
                note=(
                    ""
                    if archive_ok
                    else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                ),
            )
        except Exception as e:
            pbc = []
            _record_fetch_health(st, "pbc_omo", batch, today, False, t0=t0, note=f"{e!r}"[:200])
        stats["src_pbc_omo"] = len(pbc)
        for raw in sorted_docs(pbc):
            doc = raw_to_document(SOURCE_NEWS, raw)
            stats["docs_seen"] += 1
            _process_news(
                st, cfg, cm, doc, today, stats, negatives, llm_active, source_id="pbc_omo"
            )
    _advance_watermark(st, "pbc_omo", today, ok=pbc_ok, n_rows=len(pbc))


def _load_us_watch(cfg: IntelConfig) -> dict[str, Any] | Unknown:
    """加载美股关注清单; 文件**不存在** → ``{}`` (海外源自动降级指数事实)。

    读值三态 (2026-10-15 fail-open 清偿): 文件存在但读不动 / 不是合法 JSON ⇒
    :data:`~my_trader_pkg.common.unknown.Unknown`(出声), **不再**折叠成 ``{}`` ——
    旧实现让「关注清单损坏」与「还没建清单」不可区分, 美股源会静默退化成只看
    指数事实而无任何信号。调用方必须显式判未知。
    """
    import json

    try:
        raw = cfg.us_watch_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        logger.info("us_watch.json 不存在 (尚未建立清单), 美股源降级指数事实")
        raw = None
    except OSError as e:
        logger.warning("us_watch.json 读取失败 (读值未知): %s", e)
        return Unknown(f"us_watch unreadable: {e}")
    if raw is None:
        return {}
    try:
        return json.loads(raw)
    except ValueError as e:
        logger.warning("us_watch.json 不可解析 (读值未知): %s", e)
        return Unknown(f"us_watch unparsable: {e}")


def _period_prefix_watermark(periods: list[date], fetched_n: dict[date, int]) -> date | None:
    """期前缀水位: 自最早期起连续非空 (≥1 行) 前缀的末位; 前缀为空 → None.

    独立审计复核 should-fix 收口: 旧实现多期取 max, 「早期失败 + 晚期成功」
    会把失败期永久推出 report_periods_to_fetch 窗口 (B1 零行不推只对单期/
    全失败形态成立)。前缀语义下失败期次日在窗, 晚期成功期行照常入库。
    """
    best: date | None = None
    for p in sorted(periods):
        if fetched_n.get(p, 0) <= 0:
            break
        best = p
    return best


def _run_phase2_sources(
    st: IntelStore,
    cfg: IntelConfig,
    cm: ChainMap,
    today: date,
    stats: dict[str, Any],
    negatives: list[str],
    llm_active: bool,
    *,
    degraded_sources: set[str] | None = None,
    replay: bool = False,
    doc_budget: DocProcessingBudget | None = None,
) -> None:
    """1B-⑤ 信息采集补齐循环 (采集 SPEC C1/C3).

    ``doc_budget`` (冰川池审计 B-01 步骤 3) 给定时互动易逐文档处理计入该累计预算,
    截断即不推进 irm 水位。

    **源清单不是注册表派生的**（2026-10-05 评估 P0-1 更正失实声明）: 注册表
    (``source_registry.SOURCES``) 是源**元数据**唯一权威 (frequency/retry/
    backfill/extra_fields/doc_type), 但"注册表 → 本循环取数清单"的派生在本轮
    之前**从未实现**——本函数的 ``std_entries`` 是按源手写的字面量元组, 与
    注册表之间只靠 ``SOURCES[source_id]`` 回读元数据, 没有任何一致性校验。
    后果: 新增源若不同步本元组即**静默漏采**, 且失实 docstring 让该缺口长期
    绿灯。现由 ``tests/test_intel_collection_wiring_20261005.py`` 机械钉住
    「注册表 intel_events 活跃源」与「采集执行面实际取数源」双向集合相等,
    新增源未接线即红。

    各源独立 watermark; 涨停池/龙虎榜通过子源诊断区分部分失败与真实零行;
    每源每 run 记 source_health (失败可见性契约), retry 按注册表策略.
    """
    from my_trader_pkg.intel import fetchers_c3 as fc
    from my_trader_pkg.intel import fetchers_c4 as fc4
    from my_trader_pkg.intel import fetchers_c5 as fc5
    from my_trader_pkg.intel import fetchers_north as fn
    from my_trader_pkg.intel import fetchers_phase2 as fp
    from my_trader_pkg.intel import fetchers_tscomment as fts
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.intel.fetchers_lhb_backup import (
        NOTE_PREFIX as _LHB_BACKUP_NOTE_PREFIX,
        backup_batch_stats,
    )
    from my_trader_pkg.intel.lhb_postmove_refresh import refresh_lhb_postmove
    from my_trader_pkg.intel.source_registry import SOURCES, retry_call
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    batch = "afterclose"
    # P1-1 审计收口: 回放判定走显式 replay 参数 (生产批会合并运行时红牌)
    is_replay = replay
    degraded_sources = degraded_sources or set()
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()

    def _fetch(
        source_id: str,
        fetch_fn: Callable[..., Any],
        watermark_key: str = "",
        *,
        record: bool = True,
    ) -> tuple[bool, list[dict[str, Any]], int, str]:
        """返回 (ok, raws, latency_ms, fail_note): ok=False 时不推进水位
        (SPEC §9.2 成功才推进)。

        record=True 时健康度在函数内记账; zt_pool/lhb 共用一抓需要按
        doc_type 拆分记账的调用方传 record=False, 拿 latency_ms/fail_note
        自行记两行 —— 防拆分记账 REPLACE 抹掉首记的 latency/watermark/note
        (#4075 合并后审计修复)。
        """
        spec = SOURCES[source_id]
        if source_id in degraded_sources:
            logger.info("%s 源降级复现 (回放): 跳过", source_id)
            return False, [], 0, ""
        if is_replay and str(spec.backfill or "").upper() == "L3":
            # L3 = 历史不可回溯 (与 backfill.py 的 L3 拒绝同口径): 回放抓取会把
            # 「今日实时截面」以历史日 publish_date 盖进回放库 = 伪造 PIT
            # (SPEC 20260912 §5.5/§6.9-27 禁代理伪造)。2026-09-12 独立审计实证:
            # disclosure_calendar 落库行 publish_date=回放日 而 url 内嵌真实今日
            # 日期 (同行自相矛盾), 且该 doc_type 全仓零消费者 —— 跳过无缺数据风险。
            # 记 ok=0 留痕后跳过, 不触碰实时接口 (与 _run_market_sources 同款守卫)。
            t0 = time.perf_counter()
            if record:
                _record_fetch_health(
                    st, source_id, batch, today, False, t0=t0, note=_L3_REPLAY_SKIP
                )
            return False, [], 0, ""
        t0 = time.perf_counter()
        try:
            raws = retry_call(spec, fetch_fn)
            if source_id == "margin_detail":
                archive_receipt = raw_archive.archive_raws_receipt(
                    cfg, source_id, today, list(raws), daily_collection=True
                )
                archived = int(archive_receipt.get("written", 0))
                stats["src_margin_detail_raw_archived"] = archived
                if archive_receipt.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
                    raise RuntimeError(
                        f"两融明细原始归档不完整: {archived}/{len(raws)} "
                        f"({archive_receipt.get('error', 'evidence_missing')})"
                    )
        except FetchCoverageError as e:
            latency_ms = int((time.perf_counter() - t0) * 1000)
            fail_note = f"{e!r}"
            # 覆盖不完整的源把「已取得的部分事实 + 逐腿收据」转存诊断归档, 供
            # 故障复核与重跑补齐; ok=False ⇒ 水位不推进 (完整覆盖才推进)。
            if source_id in {"margin_detail", "forecast", "fund_hold"}:
                diagnostic = raw_archive.archive_fetch_coverage_failure(
                    cfg, source_id, today, e.partial_rows, e.coverage
                )
                stats[f"src_{source_id}_coverage_failure"] = diagnostic
                fail_note = diagnostic["note"]
            if record:
                _record_fetch_health(st, source_id, batch, today, False, t0=t0, note=fail_note)
            return False, [], latency_ms, fail_note[:200]
        except Exception as e:
            latency_ms = int((time.perf_counter() - t0) * 1000)
            fail_note = f"{e!r}"[:200]
            if record:
                _record_fetch_health(st, source_id, batch, today, False, t0=t0, note=fail_note)
            return False, [], latency_ms, fail_note
        if source_id != "margin_detail":
            archive_receipt = raw_archive.archive_raws_receipt(cfg, source_id, today, list(raws))
            if archive_receipt.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
                latency_ms = int((time.perf_counter() - t0) * 1000)
                fail_note = (
                    f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                )
                if record:
                    _record_fetch_health(st, source_id, batch, today, False, t0=t0, note=fail_note)
                return False, [], latency_ms, fail_note[:200]
        latency_ms = int((time.perf_counter() - t0) * 1000)
        if record:
            _record_fetch_health(
                st,
                source_id,
                batch,
                today,
                True,
                t0=t0,
                n_rows=len(raws),
                watermark=watermark_key,
                # 金额口径成功侧留痕 (2026-11-20 用户裁决): 北向 summary 的 raw 带
                # turnover/net_buy_amount; north_top10 恒带 turnover（成交金额口径）;
                # 其余源空串 ⇒ 列默认值, 零行为变更。
                caliber=_raws_caliber(raws),
            )
        return True, list(raws), latency_ms, ""

    def _backtrack(key: str) -> date:
        return (st.get_watermark(key) or today - timedelta(days=1)) - timedelta(
            days=cfg.watermark_backtrack_days
        )

    # 报告期源的本轮水位落值 (存**报告期末日**而非抓取日; 2026-09-15 审计修复
    # A2): 写抓取日会使次日闸恒命中 (抓取日 >= 报告期末日恒成立) → 首抓后
    # 永久停更且 source_health 全绿 (完全静默)。
    period_watermarks: dict[str, date] = {}

    def _period_gated(source_id: str, fetch_fn: Callable[..., Any]) -> list[dict[str, Any]]:
        """报告期类源自闸 (C5): 已入库报告期不触网 (返回空列表).

        fund_hold/gdhs 为季度级更新 (报告期维度), 日频调用只会重复拉同一报告期;
        本闸以 watermark (**已入库报告期末日**) 为基准, 经
        fetchers_c5.report_periods_to_fetch 补齐全部新可得报告期 (法定披露截止
        日口径防前视; Q4 年报与次年 Q1 同日可得时双期补齐, 防 latest-only
        结构性漏年报)。

        水位推进语义 = **#5491 (B1 空抓不推) ∩ #5508 (A2 报告期末日)** 的合成
        (2026-09-15 master 两裁决打架清偿): 仅当某期**抓到 ≥1 行且覆盖证完整**才把该源
        水位记到该期; 整期空抓 (零行) 不记 —— 循环尾部对无记录的 period 源不写水位,
        次日重试同一报告期。A2 的「写抓取日致永久停更」由「写报告期末日」解决, 与 B1 正交。
        **覆盖未证完整** (fund_hold 分页缺页/元数据缺失/触顶未读完等) 由 fetcher 抛
        ``FetchCoverageError`` 上抛本闸 (2026-10-15 修复: 旧实现「部分/未知仍返部分行」
        会被当 ≥1 行推水位) —— ``_fetch`` 记 ``ok=0`` 并转存覆盖诊断归档, 本闸不再为
        后续期续抓, 全部期次日幂等重抓 (doc_id 幂等只防重复不省请求)。
        **前缀推进** (IF-02 残留收口, 2026-09-15 独立审计复核 should-fix):
        水位只推到「自最早期起连续非空前缀」的末位 —— 多期同窗时晚期成功不救
        早期失败 (取 max 会把失败期永久推出抓取窗口, 与「次日幂等重抓」不变式相悖)。
        """
        periods = fc5.report_periods_to_fetch(st.get_watermark(source_id), today)
        if not periods:
            return []
        out: list[dict[str, Any]] = []
        fetched_n: dict[date, int] = {}
        for period in periods:
            rows = fetch_fn(day=today, period=period)
            fetched_n[period] = len(rows)
            out.extend(rows)
        wm = _period_prefix_watermark(periods, fetched_n)
        if wm is not None:
            period_watermarks[source_id] = max(wm, period_watermarks.get(source_id, wm))
        return out

    margin_detail_day = today

    def _fetch_margin_detail() -> list[dict[str, Any]]:
        nonlocal margin_detail_day
        margin_detail_day = _ended_trading_day(today, replay=is_replay)
        rows = fc5.fetch_margin_detail(
            min(_backtrack("margin_detail"), margin_detail_day), day=margin_detail_day
        )
        if not rows and not is_replay:
            raise ValueError(f"两融明细已结束交易日返回空: {margin_detail_day}")
        return rows

    # 千股千评: 上游 16:30 才更新当日快照（同族 REPORT_NAME=STOCK_MARKET_FOCUS 的
    # UPDATE_DATE 实测 2026-11-20 16:30:00），盘后批 15:45 起跑 ⇒ 只能取上一已结束
    # 交易日（与两融同款）。水位按实际采集日推进, 不谎报 today。
    ts_comment_day = today

    def _fetch_ts_comment() -> list[dict[str, Any]]:
        nonlocal ts_comment_day
        ts_comment_day = _ended_trading_day(today, replay=is_replay)
        return fts.fetch_ts_comment(ts_comment_day)

    shared_source_health: dict[str, str] = {}
    std_entries = (
        (
            "irm",
            "irm",
            lambda: fp.fetch_irm(_backtrack("irm"), code_list=cm.core_codes(("核心",)), day=today),
        ),
        ("jgdy", "jgdy", lambda: fp.fetch_jgdy(_backtrack("jgdy"), day=today)),
        (
            "zt_lhb",
            "zt_pool",
            lambda: fp.fetch_zt_lhb(
                _backtrack("zt_lhb"), day=today, source_health=shared_source_health
            ),
        ),
        (
            "jgdy_detail",
            "jgdy_detail",
            lambda: fc.fetch_jgdy_detail(_backtrack("jgdy_detail"), day=today),
        ),
        (
            "restricted_release",
            "restricted_release",
            lambda: fc.fetch_restricted_release(today),
        ),
        # C4 扩充 (2026-08-26): 业绩预告/大宗交易/披露日历 per-stock 走标准管线
        ("forecast", "forecast", lambda: fc4.fetch_forecast(_backtrack("forecast"), day=today)),
        (
            "block_trade",
            "block_trade",
            lambda: fc4.fetch_block_trade(_backtrack("block_trade"), day=today),
        ),
        (
            "disclosure_calendar",
            "disclosure_calendar",
            lambda: fc4.fetch_disclosure_calendar(day=today),
        ),
        # C5 持仓/预期面 (2026-09-14 用户裁决接入): 前两源按日窗口,
        # 后两源按报告期自闸 (季度级数据日频调用纯属空转; 幂等 doc_id 只防重复不省请求)。
        # 四源均为数据面 (只落盘不消费, 见 _DATA_PLANE_SOURCES) —— 原注释宣称
        # 「shadow 至 09-16」但 shadow 门从未接入本循环且注册表无条目, 属失实;
        # 2026-09-14 起以数据面跳过取代 (永久语义, 非观察期)。
        (
            "cninfo_rating",
            "cninfo_rating",
            lambda: fc5.fetch_cninfo_rating(_backtrack("cninfo_rating"), day=today),
        ),
        (
            "margin_detail",
            "margin_detail",
            _fetch_margin_detail,
        ),
        ("fund_hold", "fund_hold", lambda: _period_gated("fund_hold", fc5.fetch_fund_hold)),
        ("gdhs", "gdhs", lambda: _period_gated("gdhs", fc5.fetch_gdhs)),
        # north_top10 (2026-11-20 复活, 成交金额口径): 东财数据中心 RPT_MUTUAL_TOP10DEAL
        # 每日仍有北向 20 行（沪 10 + 深 10）, 按交易日窗口回补; 数据面档（见
        # _DATA_PLANE_SOURCES）只记健康度 + 水位, 不写 documents。净买额上游停披 ⇒
        # raw 落 None + 原因, 绝不填 0; 接口不可达/success=false/0 行/非 20 行一律
        # 抛 NorthFetcherError（水位不推进, 下轮窗口自动重试）。
        (
            "north_top10",
            "north_top10",
            lambda: fn.fetch_north_top10(_backtrack("north_top10"), day=today),
        ),
        # 全市场情绪截面（2026-11-20 接入）: 数据面 raw-only + L3 单日快照, 按上一已结束
        # 交易日取（上游 16:30 更新, 盘后批 15:45 拿不到当日）, 见 fetchers_tscomment。
        ("ts_comment", "ts_comment", _fetch_ts_comment),
        # north_summary 仍判 blocked_on_upstream（不进本循环）: 唯一有意义的金额字段
        # （北向净买额）自 2024-08-19 停止披露, 上游配额表以 0 占位（2026-11-20 实测
        # 北向 3 列金额恒 0.0, 同日南向有真实值）, 按 upstream_parse_zero_guard 不得当
        # 真实值落库 ⇒ 判失败而不是每日写 ok=0 噪声。fetcher 保留完整失败面。
    )
    # 后验面板用自己的交易日刷新计划和实际行写入回执，独立于当日龙虎榜。
    if "lhb_postmove" not in degraded_sources:
        postmove = refresh_lhb_postmove(st, cfg, today)
        stats["lhb_postmove_receipt"] = postmove
        stats["src_lhb_postmove"] = postmove["fetched"]
        stats["lhb_postmove_rows_written"] = postmove["written"]
        stats["lhb_postmove_rows_rejected"] = postmove["rejected"]
        stats["data_plane_skipped"] = stats.get("data_plane_skipped", 0) + postmove["fetched"]
    for watermark_key, source_id, fetch_fn in std_entries:
        # zt_pool/lhb 共用一抓: 按 doc_type 拆分记账 (失败日双源各记 0),
        # latency/watermark/fail_note 随拆分行完整带上 (防 REPLACE 抹字段)
        is_shared_fetch = watermark_key == "zt_lhb"
        if (
            source_id in _AFTERCLOSE_EXPECTED_ABSENT
            and not is_replay
            and source_id not in degraded_sources
        ):
            # 冰川池审计 B-03: 盘后批时点结构上取不到 (见常量注释), 记预期缺席行而非
            # 触网后记失败; 回放仍走 _fetch 的 L3 回放跳过口径, 降级源仍走既有跳过口径。
            st.record_source_health(
                source_id,
                batch,
                today,
                False,
                n_rows=0,
                note=_AFTERCLOSE_EXPECTED_ABSENT[source_id],
            )
            stats[f"src_{watermark_key}"] = 0
            continue
        # zt_pool 深度门 (2026-09-15 增量审计 IE-2, jin10 #5310 裁决家族): zt_pool
        # 源为 L2 (~21 自然日可达, ZT_POOL_REACH_DAYS 探针实测); 回放越界日
        # stock_zt_pool_em 返回空表不抛错, 照记健康度 = ok=True + n_rows=0 假绿 +
        # 回放库数据面静默缺失。越界日共享抓照跑 (lhb 腿可达深度更长, 不陪绑),
        # 但 zt_pool 拆分健康行不写 —— 与 jin10 回放门「不写健康行」同款。
        zt_pool_in_reach = today > _cn_today() - timedelta(days=fp.ZT_POOL_REACH_DAYS)
        ok, raws, latency_ms, fail_note = _fetch(
            source_id, fetch_fn, watermark_key=watermark_key, record=not is_shared_fetch
        )
        if is_shared_fetch and source_id not in degraded_sources:
            zt_n = sum(1 for r in raws if (r.get("extra") or {}).get("doc_type") == "zt_pool")
            lhb_n = sum(
                1
                for r in raws
                if (r.get("extra") or {}).get("doc_type") == "lhb"
                and r.get("publish_date") == today.isoformat()
            )
            # 六缺口⑤(b) 补赋值点: 共享抓成功但某腿 0 行 (空表回执不抛错的假绿
            # 形态) 必须可见; ok 表达式先绑局部, 供 ok 与 silent_empty 同源, 取值不变。
            zt_ok = ok and not shared_source_health.get("zt_pool")
            lhb_note = shared_source_health.get(f"lhb:{today}", shared_source_health.get("lhb", ""))
            # 备源降级行 (2026-11-29 用户裁决): note 带 lhb_backup 前缀 = 主源不可得但备源
            # 已供数 (字段降级), 属「已采到」不是失败腿; 备源/主源皆无 note 仍按真失败计。
            lhb_ok = ok and (not lhb_note or lhb_note.startswith(_LHB_BACKUP_NOTE_PREFIX))
            # 备源口径统计 (条数差/净买额差/降级字段): 备源无净买额 ⇒ 净买额差为 None + 原因,
            # 只观察不自动切换口径; 主源成功时无备源行 ⇒ 空 dict, stats 零变化。
            backup_stats = backup_batch_stats(raws, today)
            if backup_stats:
                stats.update(backup_stats)
            if zt_pool_in_reach:
                st.record_source_health(
                    "zt_pool",
                    batch,
                    today,
                    zt_ok,
                    latency_ms=latency_ms,
                    n_rows=zt_n,
                    watermark=watermark_key,
                    note=shared_source_health.get("zt_pool") or fail_note,
                    silent_empty=zt_ok and zt_n == 0,
                )
            else:
                logger.info(
                    "zt_pool 目标日超出可达深度 (today=%s 距今 ≥%d 天, 含边界): 不记健康行",
                    today,
                    fp.ZT_POOL_REACH_DAYS,
                )
                stats["zt_pool_depth_skipped"] = stats.get("zt_pool_depth_skipped", 0) + 1
            st.record_source_health(
                "lhb",
                batch,
                today,
                lhb_ok,
                latency_ms=latency_ms,
                n_rows=lhb_n,
                watermark=watermark_key,
                note=fail_note or lhb_note,
                silent_empty=lhb_ok and lhb_n == 0,
            )
            # 部分成功仍入库；共享水位不得掩盖失败腿，恢复后允许补抓。
            # 备源前缀 note 属「已采到(字段降级)」, 不拖累整抓 ok (否则备源日水位不推进)。
            ok = ok and not any(
                bool(value) and not value.startswith(_LHB_BACKUP_NOTE_PREFIX)
                for value in shared_source_health.values()
            )
        stats[f"src_{watermark_key}"] = len(raws)
        if source_id in _DATA_PLANE_SOURCES or _shadow_gate(source_id, cfg, today, stats):
            # 数据面源只落盘 (raw 归档已在 _fetch 完成) / shadow 期源只记健康度:
            # 两者都不进事件/池管线 —— 有 documents 侧读者的数据面源除外
            # (2026-09-15 审计修复 A4: documents 直插但不分类不聚簇不入池)。
            stats["data_plane_skipped"] = stats.get("data_plane_skipped", 0) + len(raws)
            if source_id in _DATA_PLANE_DOC_SOURCES:
                _insert_data_plane_docs(
                    st, source_id, list(raws), today, stats, is_replay=is_replay, batch=batch
                )
            if source_id == "margin_detail":
                _advance_ended_day_watermark(
                    st, watermark_key, margin_detail_day, ok=ok, n_rows=len(raws)
                )
            elif source_id == "ts_comment":
                # 水位 = 实际采到的快照日（T-1）; 空抓/失败不推进（_advance_* 统一判据）。
                _advance_ended_day_watermark(
                    st, watermark_key, ts_comment_day, ok=ok, n_rows=len(raws)
                )
            elif ok and (
                watermark_key not in _PERIOD_SOURCES or watermark_key in period_watermarks
            ):
                # period 源零行不推 (B1); 其余按 period 期末日/抓取日推进 (A2)
                # 2026-10-06 普查 #6: 非 period 源同样「空抓不推」(统一判据)
                _advance_watermark(
                    st,
                    watermark_key,
                    period_watermarks.get(watermark_key, today),
                    ok=ok,
                    n_rows=len(raws),
                )
            continue
        doc_raws = sorted_docs(_filter_raws_window(raws, batch, today) if is_replay else raws)
        src_budget = doc_budget if source_id in _DOC_BUDGET_PHASE2_SOURCES else None
        for raw in src_budget.iterate(source_id, doc_raws) if src_budget is not None else doc_raws:
            doc = raw_to_document(SOURCE_RESEARCH, raw)
            stats["docs_seen"] += 1
            _process_doc(st, cfg, cm, doc, today, stats, negatives, llm_active)
            # lhb 席位级表接线 (lhb 席位表执行方案 SPEC 2026-09-14): 文档入链后
            # 同批 upsert 席位明细 (doc_type='lhb' 的 extra.营业部席位); PK 幂等,
            # 回放/补算同路径安全, 无席位键历史日诚实 0 行。
            _extra = raw.get("extra") or {}
            if _extra.get("doc_type") == "lhb":
                _syms = raw.get("symbols") or []
                st.upsert_lhb_seats(
                    raw.get("publish_date") or today,
                    str(_syms[0]) if _syms else "",
                    _extra.get("营业部席位"),
                )
        # 2026-10-06 普查 #6: 空抓不推 (统一入口)。本分支不走 period 闸是因为
        # ``_PERIOD_SOURCES ⊆ _DATA_PLANE_SOURCES`` —— 报告期源一律在上方数据面
        # 分支就被 ``period_watermarks`` 判过, 此处只可能是非报告期源。
        # B-01: 预算截断 ⇒ 有文档未处理, 水位不推进 (下一批回看窗口仍含它们)。
        if src_budget is not None and src_budget.is_truncated(source_id):
            ok = False
        _advance_watermark(
            st,
            watermark_key,
            period_watermarks.get(watermark_key, today),
            ok=ok,
            n_rows=len(raws),
        )
    # 研报：显式业务窗口的原覆盖与白名单文档分开消费，写入后才确认水位。
    if "research" in degraded_sources:
        logger.info("research 源降级复现 (回放): 跳过")
    else:
        t0 = time.perf_counter()
        research_docs = []
        try:
            research_result = retry_call(
                SOURCES["research"], lambda: fc.fetch_research(_backtrack("research"), day=today)
            )
            stats["research_coverage"] = research_result.coverage.as_receipt()
            research_docs = list(research_result.documents)
            if is_replay:
                research_docs = list(_filter_docs_window(research_docs, batch, today))
            if _shadow_gate("research", cfg, today, stats):
                research_docs = []  # 原 shadow 门不落文档；不得借已抓条数推进水位。
            if raw_archive.archive_docs(cfg, "research", today, research_docs) != len(
                research_docs
            ):
                raise RuntimeError("研报原始归档未完整落盘，拒绝水位推进")
            pit_before = st.pit_rejected_docs
            for doc in sorted_docs(research_docs):
                stats["docs_seen"] += 1
                _process_doc(st, cfg, cm, doc, today, stats, negatives, llm_active)
            if st.pit_rejected_docs != pit_before:
                raise RuntimeError("研报文档被原生 PIT 拒收，拒绝水位推进")
            _record_fetch_health(
                st, "research", batch, today, True, t0=t0, n_rows=len(research_docs)
            )
            _advance_watermark(st, "research", today, ok=True, n_rows=len(research_docs))
        except Exception as e:
            if isinstance(e, fc.ResearchCoverageError) and e.coverage is not None:
                stats["research_coverage"] = e.coverage.as_receipt()
            _record_fetch_health(
                st,
                "research",
                batch,
                today,
                False,
                t0=t0,
                n_rows=len(research_docs),
                note=f"{e!r}"[:200],
            )
        stats["src_research"] = len(research_docs)
    # 美股隔夜: 关注清单 (us_watch.json 题材×龙头对应表) → 题材映射链
    since = _backtrack("overseas_us")
    # 关注清单读值三态: 读值未知不冒充「还没建清单」—— 显式记 stats 事实面并降级
    # 指数事实 (与「文件不存在」同一降级方向, 但故障在批次事实里可见)。
    us_watch_raw = _load_us_watch(cfg)
    if is_unknown(us_watch_raw):
        stats["us_watch_error"] = str(us_watch_raw)[:200]
        us_watch: dict[str, Any] = {}
    else:
        us_watch = us_watch_raw
    overseas_ok = False
    if "overseas_us" in degraded_sources:
        overseas: list[dict[str, Any]] = []
        logger.info("overseas_us 源降级复现 (回放): 跳过")
    elif is_replay:
        # overseas_us 是 L3 (fetcher 的 `since` 形参函数体零引用, 数据 = 指数最新
        # 一行 + 实时报价, publish_date = `day or cn_trading_day()`) ⇒ 回放实抓会把
        # 「当日实时值」以回放日戳落库 = 伪造 PIT (与 hot_rank 同型)。本块不经
        # `_fetch`, 故须就地守卫; 记 ok=0 留痕后跳过 (2026-09-13 审计同族补口)。
        overseas = []
        t0 = time.perf_counter()
        _record_fetch_health(st, "overseas_us", batch, today, False, t0=t0, note=_L3_REPLAY_SKIP)
    else:
        t0 = time.perf_counter()
        try:
            overseas = retry_call(
                SOURCES["overseas_us"],
                lambda: fp.fetch_overseas_us(since, watch=us_watch, day=today),
            )
            archive_receipt = raw_archive.archive_raws_receipt(cfg, "overseas_us", today, overseas)
            archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
            overseas_ok = bool(archive_ok)
            if not archive_ok:
                overseas = []
            _record_fetch_health(
                st,
                "overseas_us",
                batch,
                today,
                overseas_ok,
                t0=t0,
                n_rows=len(overseas),
                note=(
                    ""
                    if archive_ok
                    else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                ),
            )
        except Exception as e:
            overseas = []
            _record_fetch_health(st, "overseas_us", batch, today, False, t0=t0, note=f"{e!r}"[:200])
    stats["src_overseas_us"] = len(overseas)
    for raw in sorted_docs(_filter_raws_window(overseas, batch, today) if is_replay else overseas):
        doc = raw_to_document(SOURCE_RESEARCH, raw)
        stats["docs_seen"] += 1
        _process_overseas(st, cfg, cm, doc, today, stats, negatives)
    if overseas_ok:
        _advance_watermark(st, "overseas_us", today, ok=True, n_rows=len(overseas))


def _sync_entity_baseline_quiet(st: IntelStore, stats: dict[str, Any]) -> None:
    """L1 词典全市场简称基线灌入 (SPEC §9.2) —— **与日期无关, 回放也要跑**.

    ``entity_alias`` 表无日期列 (PK = alias/code/kind), 灌的是「当前简称」全局
    词典而非按日截面 ⇒ 不构成 PIT 伪造。反过来, 回放跳过它会让 NER 零命中
    ⇒ 文档 ``symbols`` 空 ⇒ ``no_code`` 不入池, 回放库比生产「更笨」(2026-09-13
    独立审计实测: 回放库 entity_alias 10 条 → 0 条; 回放链不从生产同步该表,
    仓内手工种子仅 13 条 ⇒ 无兜底)。失败只告警不炸批 (增强层)。
    """
    try:
        from my_trader_pkg.intel.concept_sync import sync_entity_baseline

        r = sync_entity_baseline(st)
        stats["entity_baseline_added"] = r.get("added", 0)
    except Exception as e:
        logger.warning("词典基线同步失败: %s", e)


def _collect_ths(
    st: IntelStore,
    today: date,
    stats: dict[str, Any],
    *,
    replay: bool = False,
    collected: dict[str, list[Any]] | None = None,
) -> bool:
    """THS 分类采集 (v11 §2.6): 概念列表周更守卫 + 概念/行业汇总盘后增量.

    返回 degraded (任一接口失败只降级不炸批)。仅 live 模式调用 ——
    fixture 离线模式不触网 (对齐 _run_phase2_sources 的 live 门控,
    24h 审计 F1: 此前不受 live 门控, 离线测试/CI 硬依赖 THS 外网可用性).

    ``replay=True`` (回放链) 只跳过**按日截面**的写入面: THS 概念/行业/资金流接口
    只给当日截面 (无历史), 以传入日 ``d`` 落库即「今日实时值 + 历史日戳」= 伪造
    PIT; ``ths_concept_list`` 的 ``updated_at`` 写真实墙钟会使周更守卫在回放库
    口径失真。2026-09-12 独立审计实测: d=回放日 而值=今日实时。
    **与日期无关的 L1 词典不在此列**(见 ``_sync_entity_baseline_quiet``,
    回放保留 —— 早退若连带跳过它, 回放库 NER 零命中 → 文档不入池,
    2026-09-13 审计 P2-1)。概念成分快照 (concept_members) 由 QMT 板块成分
    日更批独立维护 (见 docs/QMT板块成分日更_建设方案_SPEC_20260915.md),
    不经过本函数, 回放守卫也不涉它。
    """
    # 只捕获本轮成功写入的原参数；失败面保留空集，不能回读旧行冒充本轮。
    if collected is not None:
        collected.update(
            {
                key: []
                for key in (
                    "ths_industry_summary",
                    "ths_flow_concept",
                    "ths_flow_industry",
                    "ths_concept_summary",
                )
            }
        )
    ths_degraded = False
    if replay:
        # 口径性跳过 ≠ 降级 (批次不因回放记 degraded), 但必须留痕不静默
        t0 = time.perf_counter()
        for _sid in ("ths_concept", "ths_flow"):
            _record_fetch_health(
                st,
                _sid,
                "afterclose",
                today,
                False,
                t0=t0,
                note=_THS_REPLAY_SKIP,
            )
            stats[f"src_{_sid}"] = 0
        _sync_entity_baseline_quiet(st, stats)
        return False
    # UF-4 (2026-09-28 上游异常传播审计): 红牌粒度按源 —— ths_concept 红牌只
    # 跳过本源两面 (概念列表/汇总), 不再 early-return 连带阻断独立备源 ths_flow、
    # 别名归一与 L1 词典 (旧口径一次红牌令三类无关面全停)。
    # UF-5: ths_concept 每日合并一条健康行 (列表刷新 + 概念汇总两半边) —— 旧口径
    # 仅周更日有行, 概念汇总失败 (非刷新日) 零记账, 违反 store 自述
    # 「每 run 每源至少一条」, 红黄牌窗口对 ths_concept 持续故障不可见。
    red_sources = st.degraded_sources()
    # 采集闸用 fail-open 口径（日历不可用 ⇒ 照跑），不用 strict 的 fail-closed ——
    # strict 是「实盘条件单拒触发」语义（日历故障/越界 ⇒ False），用在采集闸上
    # 方向反转：真实交易日的 THS 截面被静默跳过且健康行记 ok=True 假绿
    # （n_rows=0 + note-only，红黄牌/达标率按 ok 计全不可见）。与同域写入侧
    # theme_intensity 批的 is_trading_day（「日历不可用降级照跑」）口径对齐
    # （2026-09-28 24h 审计修复）。
    from my_trader_pkg.market.trading_session import is_trading_day

    market_open = is_trading_day(today)
    concept_notes: list[str] = []
    concept_ok = True
    concept_rows = 0
    # 概念面起表 (非红牌路径在概念汇总前再取一次, 原有 t0 语义不变)
    t0 = time.perf_counter()
    if "ths_concept" in red_sources:
        stats["source_red"] = sorted(set(stats.get("source_red", [])) | {"ths_concept"})
        logger.info("ths_concept 源红牌降级, 跳过概念列表/汇总采集 (备源与词典不受连带)")
        _record_fetch_health(
            st,
            "ths_concept",
            "afterclose",
            today,
            False,
            t0=time.perf_counter(),
            note="degraded_skip",
        )
        ths_degraded = True
    else:
        try:
            fresh = st.ths_concept_list_fresh_days(today)
            if fresh is None or fresh >= 7:
                t0 = time.perf_counter()
                try:
                    cl = ths_fetch.fetch_concept_list()
                    if cl:
                        st.replace_ths_concept_list(cl)
                        stats["ths_concepts"] = len(cl)
                    else:
                        # R2-B1: 空返回 ≠ 全量快照真相 (反爬/接口变更常回空 200)。
                        # 拒清非空表 (fail-closed) + 记账降级 —— 清表且记
                        # ok=1 是健康度假绿, 概念映射会静默丢失 (R2-B1 审计 F1)
                        ths_degraded = True
                        concept_ok = False
                        stats["ths_concepts"] = 0
                        concept_notes.append("空概念列表 (拒清表, 疑反爬/接口变更)")
                        logger.warning("THS 概念列表空返回: 拒清表降级 (fail-closed)")
                except Exception as e:
                    ths_degraded = True
                    concept_ok = False
                    concept_notes.append(f"概念列表失败 {e!r}"[:120])
                    logger.warning("THS 概念列表采集失败: %s", e)
        except Exception as e:
            ths_degraded = True
            concept_ok = False
            logger.warning("THS 概念列表守卫失败: %s", e)
        t0 = time.perf_counter()
        try:
            cs = ths_fetch.fetch_concept_summary()
            stats["ths_concept_summary"] = st.upsert_ths_concept_summary(today, cs)
            if collected is not None:
                collected["ths_concept_summary"] = cs
            concept_rows = len(cs)
        except Exception as e:
            ths_degraded = True
            concept_ok = False
            concept_notes.append(f"概念汇总失败 {e!r}"[:120])
            logger.warning("THS 概念汇总采集失败: %s", e)
    # ---- 行情端行业汇总 (ths_concept 同源第 3 个 fetcher, v11 §2.6) ----
    # 2026-10-15 扩面 (upstream_parse_zero_guard.md 登记的 ``_row_float`` 残留下沉):
    # 坏行剔除 + 原因计数并入本源健康行 —— 「原始有行但全部无效」与「真实空批」
    # 由此可区分 (raw_rows>0 且 valid=0 vs raw_rows=0); 无效行不再以 (0,0) 冒充
    # 合法行情行落库, 也就不再抢占合法备源 (消费侧按行缺席走既有三源回退)。
    # 红牌日: 本源已逐字记 degraded_skip, 不复写该行 (UF-4 按源粒度不变)。
    if market_open:
        try:
            ins = ths_fetch.fetch_industry_summary()
            ind_sum_n = len(ins)
            ind_sum_bad = int(getattr(ins, "bad", 0) or 0)
            ind_sum_raw = int(getattr(ins, "raw_rows", ind_sum_n) or 0)
            stats["ths_industry_summary"] = st.upsert_ths_industry_summary(today, ins)
            if collected is not None:
                collected["ths_industry_summary"] = ins
            stats["ths_industry_summary_raw"] = ind_sum_raw
            if ind_sum_bad:
                stats["ths_industry_summary_bad"] = ind_sum_bad
                _reasons = getattr(ins, "bad_reasons", None) or {}
                _rtxt = ",".join(
                    f"{k}={v}" for k, v in sorted(_reasons.items(), key=lambda kv: -int(kv[1]))[:3]
                )
                concept_notes.append(
                    f"行业汇总 parse_bad {ind_sum_bad}/{ind_sum_raw}"
                    + (f" ({_rtxt})" if _rtxt else "")
                )
            if ind_sum_raw > 0 and ind_sum_n == 0:
                ths_degraded = True  # 整面零有效行 (缺列/全坏值) = 该面不可用
                concept_ok = False
        except Exception as e:
            ths_degraded = True
            concept_ok = False
            concept_notes.append(f"行业汇总失败 {e!r}"[:120])
            logger.warning("THS 行业汇总采集失败: %s", e)
    if "ths_concept" not in red_sources:
        # t0 覆盖概念汇总 + 行情端行业汇总两腿 (本源同一条合并健康行);
        # n_rows 口径仍为概念汇总行数, 不改既有权威 (SPEC §2.1)。
        _record_fetch_health(
            st,
            "ths_concept",
            "afterclose",
            today,
            concept_ok,
            t0=t0,
            n_rows=concept_rows,
            note="; ".join(concept_notes)[:200],
        )
    t0 = time.perf_counter()
    # UF-3/UF-6 (2026-09-28 审计): 解析质检计数 (ths_flow_fetch.FlowRows) 进
    # stats + 健康 note —— 「fetch 成功但数据无效」(缺列/坏值/非有限) 旧口径在
    # 健康面全绿 (基线 S3-M: 缺净额列 ok=1 note 空), 消费侧被冒充为合法零。
    ind_ok = con_ok = True
    ind_exc = con_exc = False
    ind_n = ind_bad = ind_raw = 0
    con_n = con_bad = con_raw = 0
    # UF-4: ths_flow 红牌按源跳过资金流采集 (旧口径红牌 no-op —— 照常外呼,
    # 红牌形同虚设); 跳过日记 degraded_skip (窗口中性, live_scan 同配方)。
    # 行情端行业汇总 (fetch_industry_summary) 属 ths_concept 源面, 不受 ths_flow
    # 红牌连带 (其采集与记账在上方本源块内完成)。
    flow_red = "ths_flow" in red_sources
    if not market_open:
        stats["ths_market_skipped"] = "non_trading_day"
        logger.info("THS 行情截面跳过非交易日 %s，概念词典与新闻摘要仍正常维护", today)
    else:
        ind_ok = con_ok = False
        if flow_red:
            stats["source_red"] = sorted(set(stats.get("source_red", [])) | {"ths_flow"})
            logger.info("ths_flow 源红牌降级, 本批跳过资金流采集")
            _record_fetch_health(
                st, "ths_flow", "afterclose", today, False, t0=t0, n_rows=0, note="degraded_skip"
            )
            ths_degraded = True
        else:
            # 双通道备源 (2026-09-05 双源裁决): 同花顺数据中心资金流
            # (data.10jqka.com.cn) —— 行情端 (q.10jqka.com.cn) DNS 抖动/反爬时
            # 独立可用; 板块口径同, 强度消费侧按「行情端优先、数据中心填缺」回退。
            try:
                ind_flow = ths_flow_fetch.fetch_industry_flow()
                # getattr 鸭子兼容: 替身/旧夹具常给纯 list (无质检计数) —— 计数缺省 0
                ind_n = len(ind_flow)
                ind_bad = int(getattr(ind_flow, "bad", 0) or 0)
                ind_raw = int(getattr(ind_flow, "raw_rows", ind_n) or 0)
                stats["ths_flow_industry"] = st.upsert_ths_flow_summary(today, "industry", ind_flow)
                if collected is not None:
                    collected["ths_flow_industry"] = ind_flow
                if ind_bad:
                    stats["ths_flow_industry_bad"] = ind_bad
                if ind_raw > 0 and ind_n == 0:
                    ths_degraded = True  # 整面零有效行 (缺列/全坏值) = 该面不可用
                ind_ok = ind_n > 0 or ind_raw == 0
            except Exception as e:
                ind_exc = True
                ths_degraded = True
                logger.warning("THS 数据中心行业资金流采集失败: %s", e)
            try:
                con_flow = ths_flow_fetch.fetch_concept_flow()
                con_n = len(con_flow)
                con_bad = int(getattr(con_flow, "bad", 0) or 0)
                con_raw = int(getattr(con_flow, "raw_rows", con_n) or 0)
                stats["ths_flow_concept"] = st.upsert_ths_flow_summary(today, "concept", con_flow)
                if collected is not None:
                    collected["ths_flow_concept"] = con_flow
                if con_bad:
                    stats["ths_flow_concept_bad"] = con_bad
                if con_raw > 0 and con_n == 0:
                    ths_degraded = True
                con_ok = con_n > 0 or con_raw == 0
            except Exception as e:
                con_exc = True
                ths_degraded = True
                logger.warning("THS 数据中心概念资金流采集失败: %s", e)
    # UP-N13：同次抓取内同键异值的行已在解析层整体剔除；该行缺席必须计入降级并可见，
    # 不得当成 0 或被别的值填补（下游按行缺席走既有回退）。
    if collected is not None:
        from my_trader_pkg.intel.ths_fetch import duplicate_conflict_count

        conflicts = {
            key: duplicate_conflict_count(rows)
            for key, rows in collected.items()
            if duplicate_conflict_count(rows)
        }
        if conflicts:
            ths_degraded = True
            stats["ths_duplicate_conflict"] = conflicts
            logger.warning("THS 同次抓取内同名异值行已剔除 (计入降级): %s", conflicts)
    # 概念成分同步 (东财 EM, 信息源扩容 SPEC §9.3 C2.1) 2026-09-15 退役 ——
    # 接线后 6 个交易日 × ~10 次尝试零成功 (502/断连实证), 表由 09-08 一次性补员
    # 快照冻结, 且 latest_date() 的 provider='em' 过滤令守卫恒放行、消费侧恒空。
    # 继任 = QMT 板块成分日更 (挂 market_data_sync 批, 见
    # docs/QMT板块成分日更_建设方案_SPEC_20260915.md); 勿在此复挂网络同步。
    # 别名归一 (SPEC §7.3, G3 归一批): ths_concept_list → theme_aliases, 幂等且
    # 自带自动源收敛。2026-09-14 接线 —— 此前 `import_aliases` 只有 CLI 入口、
    # 无生产调用方, 别名表因此是**一次性灌的静态集、永不生长**: 实测 100 个题材
    # 里 37 个无板块命中 (对应概念板其实都在), 生成器一跑即 63→90/100。
    # 位置在 THS 采集之后 (读当次刷新过的 ths_concept_list); 归因增强层, 失败
    # 只告警不反噬主批健康。
    try:
        from my_trader_pkg.intel.theme_screen import import_aliases

        stats["theme_aliases"] = import_aliases(st)
    except Exception as e:
        logger.warning("题材别名归一批失败: %s", e)
    # L1 词典全市场简称基线 (SPEC §9.2): akshare {code: 现简称} 幂等灌入
    # (审计 P1-5: 无此接线词典仅手工种子, L1 覆盖≈0)。与日期无关 ⇒ 回放同样跑,
    # 单一实现见 _sync_entity_baseline_quiet (含回放保留的理由)。
    _sync_entity_baseline_quiet(st, stats)
    # 长尾概念自动入观察池 (SPEC §9.3-3, D4): 当日 driver_event 非空且无别名
    # 映射的概念 → observed 观察题材 (结构闸/转正走周度人工 promote)
    try:
        from my_trader_pkg.intel.obs_pool import add_theme
        from my_trader_pkg.intel.theme_screen import auto_theme_id

        summary = st.query_rows(
            "SELECT name, driver_event FROM ths_concept_summary WHERE d=? AND driver_event!=''",
            (today.isoformat(),),
        )
        aliases = {str(a["alias"]) for a in st.list_aliases()}
        observed_ids = {str(t["theme_id"]) for t in st.theme_dicts(status="observed")}
        active_ids = {str(t["theme_id"]) for t in st.theme_dicts(status="active")}
        # 已归档/休眠等终态题材由状态机裁决，自动观察不得覆写；先跳过，避免 add_theme
        # 抛 [REFUSE] 中断整轮循环（2026-10-15 起每日被 archived 题材打断，审计 20261120 H4）。
        locked_ids = {
            str(t["theme_id"])
            for t in st.get_themes(status=None)
            if str(t.get("status") or "") not in ("observed", "candidate", "")
        }
        added = 0
        for row in summary:
            name = str(row["name"])
            if name in aliases:
                continue
            # 稳定幂等 theme_id 与分钟级题材雷达同源 (theme_screen.auto_theme_id)
            tid = auto_theme_id(name)
            if tid in observed_ids or tid in active_ids or tid in locked_ids:
                continue
            add_theme(
                st,
                tid,
                name,
                [name],
                [],
                note=f"ths_concept 自动观察 (driver): {str(row['driver_event'])[:60]}",
            )
            added += 1
        stats["obs_auto_added"] = added
    except Exception as e:
        logger.warning("观察池自动入池失败: %s", e)
    # R2-B2: 双半边合并一条健康度行 (PK 日级 REPLACE) —— 概念半边失败原零
    # 记账, source_doctor/红黄牌/达标率对 concept 持续故障全不可见 (假绿)。
    # UF-3 (2026-09-28): parse_bad 计数与「整面零有效行」并入 note, 缺列/坏值
    # 等静默数据缺陷在健康面可见; UF-4: 红牌跳过日已单独记 degraded_skip
    # (note 须逐字命中窗口排除谓词), 不经合并行覆写。
    if flow_red and market_open:
        return ths_degraded
    _flow_notes = [] if market_open else ["非交易日，行情截面跳过"]
    if not ind_ok:
        _flow_notes.append("industry_flow 失败" if ind_exc else "industry_flow 全行无效")
    if not con_ok:
        _flow_notes.append("concept_flow 失败" if con_exc else "concept_flow 全行无效")
    if market_open and (ind_bad or con_bad):
        _flow_notes.append(f"parse_bad ind={ind_bad}/{ind_raw},con={con_bad}/{con_raw}")
    # UF-8 (2026-09-29 合并后独立审计): **单面空返回**须在健康面留痕。合并行
    # ``n_rows`` 是行业面口径 (SPEC §2.1 明定, 不改), 故概念面空返回时 n_rows>0
    # ⇒ ``zero_row_sources`` 静默空跑观测失效, 而 per-face 计数原只在 bad>0 时
    # 写入 ⇒ 「概念面整面消失 (反爬空 200)」与「概念面正常」在全部健康观测面
    # 逐字相同 (contracts.json 声明的「空 DataFrame → zero_row_sources 观测 3 日」
    # 仅对两面同空成立)。记账口径不变 (EXPECTED_EMPTY 仍 ok=1), 只补可见性;
    # 抛错面 (ind_exc/con_exc) 已由上面的「_flow 失败」短语覆盖, 不重复标记。
    if market_open:
        _empty_faces = [
            tag
            for tag, raw, exc in (("ind", ind_raw, ind_exc), ("con", con_raw, con_exc))
            if not exc and raw == 0
        ]
        if _empty_faces:
            _flow_notes.append("空返回面 " + "/".join(_empty_faces))
    _record_fetch_health(
        st,
        "ths_flow",
        "afterclose",
        today,
        bool(ind_ok and con_ok),
        t0=t0,
        n_rows=ind_n,
        note="; ".join(_flow_notes),
    )
    return ths_degraded


def _prepare_network_env(timeout: float = 30.0) -> None:
    """批处理入口统一网络环境准备 (ths_fetch docstring 契约的兑现, 24h 审计 F3).

    - 清代理 env: 本机代理常挂, akshare 尊重 http(s)_proxy env,
      死代理会让全部外呼走代理超时降级 (llm.py 已用 trust_env=False 自护);
    - **禁代理回落 (2026-09-18, 池序列超时定性 P0-2)**: 仅 pop env 代理**不够** ——
      ``urllib.request.getproxies()`` 在 env 缺失时会回落到 **Windows 注册表**代理
      (本机实测: env ``127.0.0.1:56356`` → 注册表 ``127.0.0.1:7897``), 于是「清代理」
      反而把外呼切换到另一个(可能已死的)代理上, 成为无界挂死的来源 ——
      实测栈里出现 ``urllib3.connectionpool._prepare_proxy``。设 ``no_proxy=*``
      显式声明「一律不走代理」, 令 requests 的 ``should_bypass_proxies`` 提前放行,
      与本节「清代理」的意图一致, 且不再依赖平台注册表状态。
    - socket 默认超时: akshare 内部 requests 不带 timeout 且无法注入,
      不设兜底则单接口挂死可无限阻塞计划任务挂载的批进程.
    仅在 CLI 入口 main() 调用 (短命批进程, 进程级副作用可接受), 不在
    run_* 函数内调用以免影响测试与库态复用方.
    """
    import socket

    for key in (
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
    ):
        os.environ.pop(key, None)
    # 进程级网络环境写入（**写**而非读配置）: 显式声明「一律不走代理」。
    # 形态用 update（同 env_utils.scoped_env 的原子映射操作）—— 权威登记
    # authority_sources.md「环境变量访问权威入口」: 进程级 env 覆盖走
    # pop/update, 不经 ConfigManager 也不属「绕过权威源读业务配置」的债务语义。
    # 与启动器 register_common.py 生成的 `set NO_PROXY=*` 同口径（双保险:
    # 直跑/开发态绕开 .bat 时仍需 Python 侧自护）。
    os.environ.update({"no_proxy": "*", "NO_PROXY": "*"})
    socket.setdefaulttimeout(timeout)


def _filter_docs_window(docs: Sequence[Document], batch: str, biz_date: date) -> list[Document]:
    """Document 对象 → 批次窗口过滤 (公告/纪要类, date-only 天级兜底)."""
    from my_trader_pkg.intel.time_axis import filter_by_window

    raws = []
    for d in docs:
        raw: dict[str, Any] = {
            "publish_date": d.publish_date.isoformat(),
            "doc_id": d.doc_id,
        }
        pub_at = (getattr(d, "extra", None) or {}).get("published_at")
        if pub_at:
            raw["published_at"] = str(pub_at)
        raws.append(raw)
    ids = {r["doc_id"] for r in filter_by_window(raws, batch, biz_date)}
    return [d for d in docs if d.doc_id in ids]


def run_afterclose(
    cfg: IntelConfig,
    *,
    live: bool = False,
    ingestor: Any = None,  # 可注入测试替身 / AnnouncementIngestor（duck-typed 协议，Any 含 None）
    chainmap: ChainMap | None = None,
    store: IntelStore | None = None,
    today: date | None = None,
    llm_enabled: bool | None = None,
    include_minutes: bool = True,
    degraded_sources: set[str] | None = None,
) -> BatchResult:
    """盘后批: 公告 + 纪要 → 规则筛 → L2 分流(热插) → 映射 → 打分 → 池.

    degraded_sources: 回放降级复现 (读生产库当日 source_health, 失败的源
    按失败复现, 避免回放比真实系统更聪明); 生产调用恒 None.
    """
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE
    from my_trader_pkg.intel.time_axis import sorted_docs

    started_at = _now_ts()
    today = today or _cn_today()
    is_replay = degraded_sources is not None
    degraded_sources = degraded_sources or set()
    cfg.ensure_dirs()
    llm_active = intel_llm.is_available() if llm_enabled is None else llm_enabled
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    # 运行时降级状态 (SPEC §11.2): 生产批自动跳过红牌源 (回放不叠加)
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()
    if chainmap is None:
        cfg.ensure_knowledge_seeds(st)  # 生产路径: 干净 clone/发行包首跑自愈
    cm = chainmap if chainmap is not None else ChainMap.from_store(st)
    ingestor_built = ingestor is None
    ing, fetcher = (None, None)
    if ingestor_built:
        ing, fetcher = _build_announcement_ingestor(live)
    else:
        ing = ingestor
    stats: dict[str, Any] = {
        "docs_seen": 0,
        "docs_new": 0,
        "noise": 0,
        "no_code": 0,
        "grade_c_rejected": 0,
        "negatives": 0,
        "added": 0,
        "renewed": 0,
        "llm": "on" if llm_active else "off",
    }
    negatives: list[str] = []
    try:
        since = (st.get_watermark("announcement") or today - timedelta(days=7)) - timedelta(
            days=cfg.watermark_backtrack_days
        )
        ann_ok = False
        if "cninfo" in degraded_sources:
            logger.info("cninfo 源降级复现 (回放): 跳过")
            ann_docs: list[Any] = []
        else:
            t0 = time.perf_counter()
            try:
                ann_docs = list(ing.fetch_since(since))
            except Exception as e:
                ann_docs = []
                _record_fetch_health(
                    st, "cninfo", "afterclose", today, False, t0=t0, note=f"{e!r}"[:200]
                )
            else:
                # 2026-10-15 完整性消费点: 主源分页覆盖收据决定健康度与水位的真实
                # 状态 —— 部分/失败/未知完整性不推进完整 announcement 水位; 已抓到
                # 的真实公告照常入库 (保留数据 + 保留重试能力, 靠 doc_id 幂等补齐,
                # 不靠清空结果或加页上限)。
                ann_ok, ann_note = _announcement_window_state(ing, since, len(ann_docs))
                coverage = getattr(ing, "last_coverage", None)
                if coverage is not None:
                    stats["announcement_coverage"] = coverage.as_receipt()
                _record_fetch_health(
                    st,
                    "cninfo",
                    "afterclose",
                    today,
                    ann_ok,
                    t0=t0,
                    n_rows=len(ann_docs),
                    note=ann_note,
                )
                raw_archive.archive_docs(cfg, "cninfo", today, ann_docs)
        if is_replay:
            ann_docs = _filter_docs_window(ann_docs, "afterclose", today)
        # 冰川池审计 B-01 步骤 3：公告 + 互动易逐文档处理累计预算（回放不设预算：回放须可复现）。
        # 显式顺序与互动易一致（sorted_docs: 发布时戳升序, doc_id 次序）：先处理回看窗口里
        # 较早的文档（含上批留待的存量），被预算截下的是最新的一段，下一批接着处理。
        ann_docs = sorted_docs(ann_docs)
        doc_budget = None if is_replay else DocProcessingBudget()
        for doc in doc_budget.iterate("cninfo", ann_docs) if doc_budget is not None else ann_docs:
            stats["docs_seen"] += 1
            _process_doc(st, cfg, cm, doc, today, stats, negatives, llm_active)
        if include_minutes:
            # 纪要 watch 目录 (人工投喂, v4 唯一合规渠道); 幂等由 doc_id 天然保证
            # 生产不套窗口过滤: 纪要 publish_date 常早于投喂日 (P1-3 审计收口)
            minute_docs = list(
                iter_minute_documents(cfg.minutes_inbox_dir, since=today - timedelta(days=7))
            )
            stats["minutes_seen"] = len(minute_docs)
            # 六缺口⑤(b) 补赋值点: 本调用 ok 恒 True (inbox 扫描无失败面), 零行
            # (无新纪要投喂) 与「正常投喂」在库里原本不可分 —— 按 (ok, n_rows)
            # 自洽声明 silent_empty, note 语义不变 (note 恒空)。
            st.record_source_health(
                "minutes",
                "afterclose",
                today,
                True,
                n_rows=len(minute_docs),
                silent_empty=len(minute_docs) == 0,
            )
            raw_archive.archive_docs(cfg, "minutes", today, minute_docs)
            if is_replay:
                minute_docs = _filter_docs_window(minute_docs, "afterclose", today)
            for doc in minute_docs:
                stats["docs_seen"] += 1
                _process_doc(st, cfg, cm, doc, today, stats, negatives, llm_active)
        if live:
            # 1B-⑤ 信息采集补齐: 互动易/机构调研/龙虎榜涨停池/美股隔夜 + 研报/解禁
            # (live 才跑, fixture 离线测试不触网; 单源失败只降级不炸批)
            _run_phase2_sources(
                st,
                cfg,
                cm,
                today,
                stats,
                negatives,
                llm_active,
                degraded_sources=degraded_sources,
                replay=is_replay,
                doc_budget=doc_budget,
            )
            # 政策新闻通道: 联播文字稿 + 部委快讯 (权威度×涉及面打分)
            _run_gov_sources(
                st,
                cfg,
                cm,
                today,
                stats,
                negatives,
                llm_active,
                batch="afterclose",
                degraded_sources=degraded_sources,
                replay=is_replay,
            )
            # C4 市场级源: 两融/ETF 份额直插留痕 + 央行公开市场公告政策通道
            _run_market_sources(
                st,
                cfg,
                cm,
                today,
                stats,
                negatives,
                llm_active,
                degraded_sources=degraded_sources,
                replay=is_replay,
            )
        doc_truncation = doc_budget.receipt() if doc_budget is not None else None
        if doc_truncation is not None:
            _annotate_truncation_streak(st, today, doc_truncation)
            stats["doc_processing_truncated"] = doc_truncation
        receipt_ok, receipt = _source_receipt_gate(
            st,
            today,
            "afterclose",
            required_sources=("cninfo", "minutes") if include_minutes else ("cninfo",),
        )
        stats["source_receipt"] = receipt
        if not receipt_ok:
            stats.update(
                {
                    "blocked": True,
                    "blocked_reason": "afterclose_source_receipt_missing_or_failed",
                    "preserve_previous": True,
                    "executable_set": [],
                    "source_health": st.source_health_aggregate(today),
                    "pool_size": len(st.load_active_pool()),
                }
            )
            return BatchResult(
                "afterclose",
                ok=False,
                degraded=True,
                message=f"盘后批阻塞: 当日源收据缺失或失败，保留上一池 ({receipt})",
                stats=stats,
            )
        # 规模纪律 (股票池 SPEC §8.1/§10.1): ① 硬上限截断 (按综合分降序)
        # ② 单题材占比护栏 (超阈值题材最低 composite 先出) —— 溢出均留痕
        active = st.load_active_pool()
        _, overflow = pool_mod.enforce_cap(active, cfg)
        for oe in overflow:
            st.update_entry_state(oe.event_key, oe.freshness, _now(), "pool_cap_overflow")
            st.log_admissions(
                [(today.isoformat(), "primary", oe.code, "rejected", "pool_cap_overflow", "{}")]
            )
        active = st.load_active_pool()
        _, theme_overflow = cap_mod.enforce_theme_share(active, cfg)
        for te in theme_overflow:
            st.update_entry_state(te.event_key, te.freshness, _now(), "theme_share_cap")
            st.log_admissions(
                [(today.isoformat(), "primary", te.code, "rejected", "theme_share_cap", "{}")]
            )
        # 预算截断的公告本批未处理 ⇒ 不推进 announcement 水位, 下一批回看窗口仍含它们
        # (已处理的靠 doc_id 幂等跳过); 抓取侧健康行与覆盖收据只陈述抓取完整性, 不改。
        ann_truncated = doc_budget is not None and doc_budget.is_truncated("cninfo")
        if ann_ok and not ann_truncated:
            _advance_watermark(st, "announcement", today, ok=True, n_rows=len(ann_docs))
        seal_ok = _seal_pool_or_log(st, today, BATCH_EFFECTIVE["afterclose"], "afterclose", stats)

        stats["pool_size"] = len(st.load_active_pool())
        # THS 分类采集: 仅 live (fixture 离线不触网, 见 _collect_ths); 回放链
        # 传 replay=is_replay ⇒ 记 ok=0 留痕后跳过 (接口只给当日截面, 回放即伪造)
        ths_collected: dict[str, list[Any]] = {}
        ths_degraded = (
            _collect_ths(st, today, stats, replay=is_replay, collected=ths_collected)
            if live
            else False
        )
        # 2026-11-30 现场（ST-N06 方案 C）：题材来源封存原先只在**批尾**执行（raw 清理 /
        # 保留策略 / source_doctor / 成员自检之后）。15:45 那轮在 phase2 源采集段被宿主
        # 重启中断（批日志停在 15:51:31、终态心跳缺失），既没采 THS 也没走到批尾 ⇒ 当日
        # theme.afterclose 永久缺失，_intensity_readiness 只能 waiting。THS 一旦落库，
        # 来源封存所需材料已齐（collected 就是本轮 upsert 原参）：就地封存，后续旁路/
        # 自检再失败也不连带丢掉当日发布证明。
        if live and not is_replay and today == started_at.date():
            # 此收据仅承诺本轮 THS 集合；primary 池封存和全表成员体检仍影响
            # 整批结果，但不能代替真实 collected/来源身份/质量的独立校验。
            stats["theme_source"] = _publish_theme_source_completion(
                cfg, st, "afterclose", today, started_at, ths_collected
            )
        # raw 归档保留策略 (§8.4): 2026-10-06 用户裁决「采集历史数据不得删除」后
        # **已关停删除** —— 仍按 90 日窗口统计「若不关停会删什么」并写留痕, 不落刀;
        # 旁路, 失败不炸批 (回放库不参与: 历史日刚归档即删属白写; 回放亦不评估红牌、
        # 不写生产状态)
        if not is_replay:
            stats["raw_cleanup"] = raw_archive.cleanup_raw(cfg)
            # 决策产物保留策略 (Agent SPEC §13.5): 六目录+根下 auction_watch,
            # 同 raw 口径**已关停删除**(只报告命中/保留数); 旁路失败不炸批 (回放库不参与)
            stats["decision_retention"] = retention.cleanup_decision_artifacts(cfg)
            # 盘中温度计快照保留策略 (架构收敛 C-21, 2026-09-13): 扫描面仍只含按日命名
            # thermo_intra_*.json (baseline/cache/events/evidence 不扫), 但已关停删除;
            # 同旁路口径
            stats["intraday_retention"] = retention.cleanup_intraday_snapshots(cfg)
            # 黄红牌评估 (§11.2): 健康度落库齐后评估, 红牌源下次批起自动跳过
            _evaluate_source_status(st, today, stats)
            # R6 源诊断建议 (§11.2「进晨报与 heartbeat」, G6 接线 2026-09-08):
            # 黄红牌建议 JSON 落 reports/, 次日晨报「源诊断」段读取; 旁路容错
            # (D12 台账容错契约): 失败只告警不炸批; 回放不写 (同 retention 口径)
            try:
                from my_trader_pkg.intel.source_doctor import run_source_doctor

                doc = run_source_doctor(cfg, today)
                # 数据盘水位上心跳 stats 面 (普查 #13 处置 A): 采样与阈值判定单源在
                # source_doctor.data_disk_watermark (复用 host_resources 采样),
                # 此处只透出, 不复制第二份判据; 未知 (None) 与达标 (False) 可分。
                res = doc.get("resources") or {}
                stats["source_doctor"] = {
                    "yellow_n": doc["yellow_n"],
                    "red_n": doc["red_n"],
                    "path": doc["path"],
                    "disk_free_gb": res.get("free_gb"),
                    "disk_low": res.get("low"),
                }
            except Exception:
                logger.warning("source_doctor 源诊断旁路失败 (不炸批)", exc_info=True)
        _sync_doc_pit_stats(st, stats)
        # 题材成员表健康自检 (2026-09-15, SPEC QMT板块成分日更 §6.3): 只读检测器,
        # 命中即把本批标记 degraded 并在批结果留 note —— 写侧守卫对仓外脚本恒不可达,
        # 检测器是唯一可达面; 2026-10-29 起不再「ERROR 后仍 ok=True 冒充健康」。
        try:
            member_degraded, member_note = _member_guard(st, stats)
        except Exception as exc:
            stats["member_guard_error"] = repr(exc)[:500]
            logger.warning("题材成员表自检旁路失败 (不炸批)", exc_info=True)
            member_degraded, member_note = False, ""
        failed_sources = _failed_batch_sources(st, today, "afterclose")
        if failed_sources:
            stats["failed_sources"] = failed_sources
        degraded = (
            bool(fetcher is not None and getattr(fetcher, "last_degraded", False))
            or ths_degraded
            or member_degraded
            or not seal_ok
            or bool(failed_sources)
            or doc_truncation is not None
        )
        stats["source_health"] = st.source_health_aggregate(today)
        member_guard_failed = bool(stats.get("member_guard_error"))
        message = f"盘后批完成: {stats}"
        if member_note:
            message = f"{message} | {member_note}"
        return BatchResult(
            "afterclose",
            ok=seal_ok and not member_guard_failed,
            degraded=degraded or member_guard_failed,
            message=message,
            stats=stats,
        )
    finally:
        if ingestor_built and ing is not None:
            closer = getattr(ing, "close", None)
            if callable(closer):
                closer()
        if own_store:
            st.close()


def run_gate0910(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
) -> BatchResult:
    """9:10 增量闸门 (v8 P1-3): 昨日/当日利空命中池内标的 → 除名.

    全市场级利空 (文档数达阈值) 只提示人工确认, 不自动冻结全池 ——
    保守失败 (v11 §6.1 降级语义: 扫描失败不自动冻结).
    """
    today = today or _cn_today()
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        # R3-22 修复 (2026-09-14, 三轮审计 S3): 利空窗口原用**自然日** ``today-1``
        # —— 周一/节后首日运行时窗口落在「周日 + 周一」, 上一交易日(周五)15:45
        # 之后发布的利空整段漏扫 → 池内同码条目不除名、不写冷却。
        # 改走全仓既有交易日权威 previous_trading_day(与 pools_ui 同源单实现)。
        from my_trader_pkg.market.trading_session import previous_trading_day

        prev_day = previous_trading_day(today)
        neg_docs = st.documents_on(prev_day, direction="利空")
        neg_docs += st.documents_on(today, direction="利空")
        codes = {norm_code(r["symbols"][0]) for r in neg_docs if r["symbols"]}
        active = st.load_active_pool()
        removed = [e for e in active if e.code in codes]
        now = _now()
        today_iso = today.isoformat()
        for e in removed:
            st.update_entry_state(e.event_key, e.freshness, now, "gate0910_negative")
            # 再入冷却 (SPEC §8.2): 利空除名 → cooldown_gate0910 交易日禁再入
            # 写侧与读侧 (_enter_event) 同源锚批 today —— 真墙钟会让跨零点
            # 批的 reenterable_at 锚到 T+1, 冷却多拦一天 (2026-09-07 写侧清偿)
            ra = pool_mod.reenterable_at("gate0910_negative", today_iso, cfg)
            if ra:
                st.record_reentry(e.code, e.theme_id or "", "gate0910_negative", today_iso, ra)
            st.log_admissions(
                [(today_iso, "gate0910", e.code, "rejected", "gate0910_negative", "{}")]
            )
        market_wide = len(neg_docs) >= cfg.gate_market_wide_threshold
        message = f"9:10 闸门: 利空文档 {len(neg_docs)}, 池内除名 {len(removed)}"
        if market_wide:
            message += "; ⚠ 疑似全市场级利空, 请人工确认是否冻结全池 (v8 P1-3)"
        return BatchResult(
            "gate0910",
            ok=True,
            message=message,
            stats={"negatives": len(neg_docs), "removed": len(removed), "market_wide": market_wide},
        )
    finally:
        if own_store:
            st.close()


def run_preauction(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
    live: bool = False,
    llm_enabled: bool | None = None,
    degraded_sources: set[str] | None = None,
) -> BatchResult:
    """竞价前增量批 (09:15): 金十快讯 → 政策新闻通道 → 池 → auction_watch.

    填补 07:30 preopen 与 09:25 竞价之间的新闻窗口 (8-19 复盘缺口①):
    07:49 朱雀三号回收这类盘前头条在 preopen 之后发布, 本批捕获并按
    金十 important 字段 + 权威度打分映射题材入池, 再重写竞价监控清单
    (9:14 起竞价快照 worker 已按旧清单采集, 重写只影响清单内容;
    D1 决策 09:25 消费最新清单). 快讯 doc_id 幂等, 重复跑不重复入池.
    """
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE, SOURCES, retry_call
    from my_trader_pkg.intel.time_axis import sorted_docs

    today = today or _cn_today()
    is_replay = degraded_sources is not None
    degraded_sources = degraded_sources or set()
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    # 运行时降级状态 (SPEC §11.2): 生产批自动跳过红牌源 (回放不叠加)
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()
    stats: dict[str, Any] = {
        "docs_seen": 0,
        "docs_new": 0,
        "noise": 0,
        "negatives": 0,
        "added": 0,
        "renewed": 0,
        "grade_c_rejected": 0,
    }
    negatives: list[str] = []
    try:
        if live:
            from my_trader_pkg.intel import fetchers_jin10 as fj
            from my_trader_pkg.knowledge.ingestion.base import SOURCE_NEWS, raw_to_document

            cm = ChainMap.from_store(st)
            llm_active = intel_llm.is_available() if llm_enabled is None else llm_enabled
            since = _dt.datetime.combine(today, _dt.time(cfg.preauction_since_hour))
            if "jin10" in degraded_sources:
                logger.info("jin10 源降级复现 (回放): 跳过")
                raws: list[dict[str, Any]] = []
            elif today <= _cn_today() - timedelta(days=fj.REACH_DAYS):
                # 目标日超出 jin10 的**翻页可达深度**（`max_time` 游标实测 ~38 页/日 ×
                # `_MAX_PAGES=120` ≈ 3.1 天；2026-09-13 探针：2 天前完整可取、4 天前 75 页即断）
                # ⇒ 取 `REACH_DAYS`=4 为界并**含边界日**（`<=`：age==4 那天实测已够不着）。
                # 越界时实抓只会「白抓一轮 + 给历史日留 ok=1 假绿行 + 把今日 raw 归档进历史日
                # 目录（归档在窗口过滤之前）」⇒ 记一行日志后跳过（不写健康行、不归档）。
                # 注意这不是「无历史」：注册表档位仍是 L2「部分可回溯」，本门只拦**够不着**的日子。
                logger.info(
                    "jin10 目标日超出翻页深度 (today=%s 距今 >=%d 天): 跳过", today, fj.REACH_DAYS
                )
                raws = []
            else:
                t0 = time.perf_counter()
                try:
                    raws = retry_call(SOURCES["jin10"], lambda: fj.fetch_flash(since))
                    archive_receipt = raw_archive.archive_raws_receipt(cfg, "jin10", today, raws)
                    archive_ok = archive_receipt.get("status") in {"PROVEN", "NOT_APPLICABLE"}
                    if not archive_ok:
                        raws = []
                    _record_fetch_health(
                        st,
                        "jin10",
                        "preauction",
                        today,
                        archive_ok,
                        t0=t0,
                        n_rows=len(raws),
                        note=(
                            ""
                            if archive_ok
                            else f"evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
                        ),
                    )
                except Exception as e:
                    raws = []
                    _record_fetch_health(
                        st, "jin10", "preauction", today, False, t0=t0, note=f"{e!r}"[:200]
                    )
            stats["src_jin10"] = len(raws)
            if is_replay:
                raws = _filter_raws_window(raws, "preauction", today)
            for raw in sorted_docs(raws):
                doc = raw_to_document(SOURCE_NEWS, raw)
                stats["docs_seen"] += 1
                _process_news(st, cfg, cm, doc, today, stats, negatives, llm_active)
        # 规模纪律: 与 afterclose 同款双护栏 (硬上限 + 单题材占比, SPEC §10.1)
        active = st.load_active_pool()
        _, overflow = pool_mod.enforce_cap(active, cfg)
        for oe in overflow:
            st.update_entry_state(oe.event_key, oe.freshness, _now(), "pool_cap_overflow")
            st.log_admissions(
                [(today.isoformat(), "primary", oe.code, "rejected", "pool_cap_overflow", "{}")]
            )
        active = st.load_active_pool()
        _, theme_overflow = cap_mod.enforce_theme_share(active, cfg)
        for te in theme_overflow:
            st.update_entry_state(te.event_key, te.freshness, _now(), "theme_share_cap")
            st.log_admissions(
                [(today.isoformat(), "primary", te.code, "rejected", "theme_share_cap", "{}")]
            )

        curr = st.load_active_pool()
        seal_ok = _seal_pool_or_log(st, today, BATCH_EFFECTIVE["preauction"], "preauction", stats)
        _write_auction_watch(cfg, st, today, curr, as_of=BATCH_EFFECTIVE["preauction"])
        _sync_doc_pit_stats(st, stats)
        stats["source_health"] = st.source_health_aggregate(today)
        return BatchResult(
            "preauction",
            ok=seal_ok,
            degraded=not seal_ok,
            message=f"竞价前增量批完成: {stats}",
            stats=stats,
        )
    finally:
        if own_store:
            st.close()


def run_preopen(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
    negatives: list[str] | None = None,
    live: bool = False,
    llm_enabled: bool | None = None,
    degraded_sources: set[str] | None = None,
) -> BatchResult:
    """盘前批: 政策新闻+T0公告补采 → 衰减结算 → 出池 → 快照 → 晨报.

    live 时先跑政策新闻通道 (周末窗口语义: 周一 07:30 消费周五/六/日
    联播 → 开盘前入池) 与 T+0 公告盘前抓取 (当日凌晨公告提前入池),
    再衰减结算; 新闻采集失败只降级不炸批.
    """
    from my_trader_pkg.intel.source_registry import BATCH_EFFECTIVE

    today = today or _cn_today()
    is_replay = degraded_sources is not None
    degraded_sources = degraded_sources or set()
    # 启动段可观测性 (2026-09-19): ① 埋点 —— 见 _log_startup_stage docstring;
    # ② 存活心跳 —— 批级心跳原本**只在批结束**写 (_write_heartbeat(cfg, batch, result)),
    # 执行期无心跳 ⇒ watcher 判活失明 (与零日志静默期同源缺口)。此处先写一条
    # mode="startup" 心跳, 批尾由 _write_heartbeat 覆盖为终态; watchdog 仅对
    # mode=="skip" 特殊放过 (intel_batch_watchdog.py:533), 其余一律按 ts 新鲜度判,
    # 故本心跳不改变终态语义, 只把执行期纳入可判活面。
    # ts 一律省略 ⇒ write_heartbeat 自取**写入时刻** (XP-019 契约); 启动时刻另存
    # started_at 供排障区分「慢轮」与「挂死」。
    _log_startup_stage(f"preopen 进入 (live={live})")
    try:
        write_heartbeat(
            "preopen",
            data_dir=cfg.data_dir,
            date=today,
            mode="startup",
            started_at=_now(),
        )
    except Exception as e:  # 心跳写失败不得炸批 (与批尾同宽容度; BLE001 已全局 ignore)
        logger.warning("[startup] preopen 启动心跳写入失败 (不影响批执行): %r", e)
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    # 运行时降级状态 (SPEC §11.2): 生产批自动跳过红牌源 (回放不叠加)
    if not is_replay:
        degraded_sources = degraded_sources | st.degraded_sources()
    try:
        news_stats: dict[str, Any] = {
            "docs_seen": 0,
            "docs_new": 0,
            "noise": 0,
            "negatives": 0,
            "added": 0,
            "renewed": 0,
            "grade_c_rejected": 0,
            "renew_skipped_dup": 0,  # SPEC 20260907 B3: 重复宣导免计 (证据性质)
        }
        news_negatives: list[str] = []
        if live:
            cm = ChainMap.from_store(st)
            llm_active = intel_llm.is_available() if llm_enabled is None else llm_enabled
            _run_gov_sources(
                st,
                cfg,
                cm,
                today,
                news_stats,
                news_negatives,
                llm_active,
                batch="preopen",
                degraded_sources=degraded_sources,
                replay=is_replay,
            )
            # T+0 公告盘前抓取 (8-19 复盘缺口③): 当日凌晨已发的要约收购/
            # 权益变动/半年报分红类公告, 等 afterclose 15:45 入库就赶不上
            # 当天竞价了 —— 这里提前入库入池 (doc_id 幂等, afterclose 重采
            # 不重复). 窗口回看 3 天: 周一盘前同时补收周五/六/日公告
            # (周末窗口语义, 与政策新闻通道一致).
            t0_stats: dict[str, Any] = {
                "docs_seen": 0,
                "docs_new": 0,
                "noise": 0,
                "negatives": 0,
                "added": 0,
                "renewed": 0,
                "grade_c_rejected": 0,
                # R2-B1: _process_doc 脏码利好会裸 += no_code (缺键 KeyError
                # 炸整个 preopen 批: 无晨报/无 07:30 快照), 对齐 afterclose 键集
                "no_code": 0,
            }
            ing, fetcher = _build_announcement_ingestor(live)
            try:
                if "cninfo" in degraded_sources:
                    logger.info("cninfo 源降级复现 (回放): 跳过 T+0 公告补采")
                else:
                    t0 = time.perf_counter()
                    try:
                        t0_docs = list(ing.fetch_since(today - timedelta(days=3)))
                    except Exception as e:
                        # 与 afterclose 的 cninfo 同款降级: 失败记健康度 +
                        # 跳过补采, 不炸整个 preopen 批 (每源每 run 一条,
                        # #4075 合并后审计修复)
                        _record_fetch_health(
                            st,
                            "cninfo",
                            "preopen",
                            today,
                            False,
                            t0=t0,
                            note=f"{e!r}"[:200],
                        )
                        logger.warning("T+0 公告补采失败 (降级跳过): %s", e)
                        t0_docs = []
                    else:
                        # 2026-10-15 完整性消费点 (T+0 补采): 与 afterclose 同一判据,
                        # 主源分页未走完则健康度记真实不完整状态 (本条无水位推进面)。
                        t0_ok, t0_note = _announcement_window_state(
                            ing, today - timedelta(days=3), len(t0_docs)
                        )
                        _record_fetch_health(
                            st,
                            "cninfo",
                            "preopen",
                            today,
                            t0_ok,
                            t0=t0,
                            n_rows=len(t0_docs),
                            note=t0_note,
                        )
                        raw_archive.archive_docs(cfg, "cninfo", today, t0_docs)
                    if is_replay:
                        t0_docs = _filter_docs_window(t0_docs, "preopen", today)
                    # T+0 公告可能一次返回数千条。此前只在批尾写终态心跳，
                    # 处理阶段超过 watcher 周期时会被误判为挂死；按固定批量
                    # 回写 running 心跳和日志，让值守区分“仍在处理”和“已中断”。
                    _t0_started = time.monotonic()
                    for _t0_index, doc in enumerate(t0_docs, 1):
                        t0_stats["docs_seen"] += 1
                        _process_doc(st, cfg, cm, doc, today, t0_stats, news_negatives, llm_active)
                        if _t0_index % 100 == 0 or time.monotonic() - _t0_started >= 30:
                            _progress: dict[str, Any] = {
                                "mode": "running",
                                "started_at": _PROC_STARTED_AT,
                                "docs_seen": _t0_index,
                                "docs_total": len(t0_docs),
                                "progress": round(_t0_index / len(t0_docs), 4) if t0_docs else 1.0,
                                "message": "preopen T+0 公告处理中",
                            }
                            try:
                                write_heartbeat(
                                    "preopen",
                                    data_dir=cfg.data_dir,
                                    date=today,
                                    pid=os.getpid(),
                                    batch="preopen",
                                    **_progress,
                                )
                            except Exception as e:  # 心跳失败不得中断业务处理
                                logger.warning("[progress] preopen 心跳写入失败: %r", e)
                            logger.info(
                                "[progress] preopen T+0 公告处理 %d/%d",
                                _t0_index,
                                len(t0_docs),
                            )
                            # 以本次心跳为新的时间基准，避免达到 30 秒后每条
                            # 公告都触发一次磁盘写入。
                            _t0_started = time.monotonic()
            finally:
                closer = getattr(ing, "close", None)
                if callable(closer):
                    closer()
            news_stats["t0_docs_new"] = t0_stats["docs_new"]
            news_stats["t0_added"] = t0_stats["added"]
        if live:
            current_ok, current_receipt = _source_receipt_gate(
                st, today, "preopen", required_sources=("cninfo",)
            )
            from my_trader_pkg.market.trading_session import (
                previous_trading_day as _previous_trading_day,
            )

            upstream_day = _previous_trading_day(today)
            upstream_ok, upstream_receipt = _source_receipt_gate(
                st, upstream_day, "afterclose", required_sources=("cninfo",)
            )
            stats_receipt = {
                "current": current_receipt,
                "upstream_afterclose": upstream_receipt,
            }
            if not current_ok or not upstream_ok:
                news_stats.update(
                    {
                        "blocked": True,
                        "blocked_reason": "preopen_source_receipt_missing_or_failed",
                        "preserve_previous": True,
                        "executable_set": [],
                        "source_receipt": stats_receipt,
                    }
                )
                news_stats["source_health"] = st.source_health_aggregate(today)
                return BatchResult(
                    "preopen",
                    ok=False,
                    degraded=True,
                    message=f"盘前批阻塞: 当日/上游源收据缺失或失败，保留上一池 ({stats_receipt})",
                    stats=news_stats,
                )
        prev = st.load_active_pool()
        exited = 0
        # G-O-4 (2026-09-16 幂等演练): 同日重跑命中时 exited 恒 0、prev/curr 皆为
        # 重跑后池 —— 不写标记的话晨报「出池 0」与 stats 会被读成「当日真实周转」。
        decay_skipped = False
        from my_trader_pkg.market.trading_session import is_trading_day  # 债-24 局部 import

        # 债-24 (2026-09-14): 衰减按「交易日」结算而非「运行次数」 —— 旧实现
        # preopen 07:30 每日跑(含周末/节假日), 乘性衰减系数(情绪池 0.7/次)在
        # 长假 7 个工作日历后整池 0.7^7≈0.082 < 0.3 被误判 freshness_exhausted
        # 出池。周末窗口语义(周一 07:30 消费周五/六/日联播)属新闻采集, 衰减
        # 只应在交易日执行。用交易日历(调休补交易周六仍衰减), 禁 weekday 近似。
        if is_trading_day(_dt.datetime.combine(today, _dt.time(10))):
            # 幂等闸 (2026-09-16 动态演练 IP-1, SPEC 幂等重放 §6): 债-24 只修了
            # 「非交易日不衰减」, 同日重跑(计划任务重试 / watchdog 重拉 / 人工补跑)
            # 仍会把 freshness 再乘一次 0.7 (实证 1.0→0.7→0.49, 钉子
            # tests/audit_regression/test_idempotency_drill_20260916.py)。水印
            # claim-first (先占位后结算): 崩溃中断宁可少衰一次(freshness 偏高,
            # 可人工回补), 不得重复衰减(误触 freshness_exhausted 出池, 池成员面
            # 不可逆损伤)。回放/回补历史日走独立回放库, 不在本闸射程。
            # 判 `>= today` 而非 `==`: set_watermark 非单调, 对生产库程序化回补
            # 历史日会把 last_date 拉回旧日期, `==` 会让闸重新武装 (IP-1 复发);
            # 水印只会被写为 `today`, 越过今日的脏值不存在, `>=` 无副作用。
            if (st.get_watermark("preopen_decay") or _dt.date.min) >= today:
                logger.info("preopen 衰减结算同日幂等命中 (%s): 跳过重复衰减/出池", today)
                decay_skipped = True
            else:
                st.set_watermark("preopen_decay", today)
                for entry, freshness in pool_mod.decay(prev, cfg):
                    reason = pool_mod.should_exit(entry, freshness, cfg, today=today)
                    if reason:
                        st.update_entry_state(entry.event_key, freshness, _now(), reason)
                        exited += 1
                    else:
                        st.update_entry_state(entry.event_key, freshness)
        curr = st.load_active_pool()
        seal_ok = _seal_pool_or_log(st, today, BATCH_EFFECTIVE["preopen"], "preopen", None)
        _write_auction_watch(cfg, st, today, curr, as_of=BATCH_EFFECTIVE["preopen"])
        # R3-22 修复 (2026-09-14, 三轮审计 S3): 晨报利空段与源健康度同款自然日
        # ``today-1`` 缺陷(本体在 run_gate0910) —— 周一取到周日行, 漏上一交易日
        # 盘后发布面。改走已有交易日权威 previous_trading_day。
        from my_trader_pkg.market.trading_session import previous_trading_day

        prev_day = previous_trading_day(today)
        neg = (
            negatives
            if negatives is not None
            else [
                f"{r['symbols']} {r['event_kind']}: {r['title'][:50]}"
                for r in st.documents_on(prev_day, direction="利空")
            ]
        )
        if news_negatives:
            neg = list(news_negatives) + neg
        l2 = st.cost_summary_on(today - timedelta(days=1), "L2")
        acc = st.rolling_accuracy(today - timedelta(days=1))
        # 存量条目来源回填 (幂等; 新条目已随 _enter_event 写入 source_url)
        st.backfill_source_urls()
        # 可投域新鲜度 (股票池 SPEC §7.1): 快照缺失 → 当日准入层降级
        # (降级线单源 = cfg.universe_detail_coverage_floor, 审计 F-15, 2026-09-12)
        uni = st.universe_summary(today, detail_coverage_floor=cfg.universe_detail_coverage_floor)
        # SPEC 20260907 B3: 池周转与老化指标 (每天全量更新的健康度量)
        tenures = []
        old_n = 0
        for pe in curr:
            entered = pool_mod.as_date(pe.entered_at)
            if entered is not None:
                d = pool_mod._trading_days_between(entered, today)
                tenures.append(d)
                if d >= 7:
                    old_n += 1
        avg_tenure = round(sum(tenures) / len(tenures), 1) if tenures else 0.0
        old_ratio = old_n / len(curr) if curr else 0.0
        health = {
            "池规模": f"{len(curr)} (软{cfg.pool_soft_cap}/硬{cfg.pool_hard_cap})",
            "池周转": (
                f"新入 {news_stats.get('added', 0)} / 续期 {news_stats.get('renewed', 0)}"
                f" (重复免计 {news_stats.get('renew_skipped_dup', 0)}) / 出池 {exited}"
                + (" [衰减结算已跳过(同日重跑)]" if decay_skipped else "")
            ),
            "池老化": f"平均驻留 {avg_tenure} 交易日 · ≥7 日老票 {old_ratio:.0%}",
            "token 实耗": f"L2 调用 {l2['calls']} 次 / 输出 {l2['out_tokens']} tok",
            "LLM": "已配置" if intel_llm.is_available() else "未接入 (规则版)",
            "needs_review": str(sum(1 for e in curr if e.needs_review)),
            "滚动映射准确率": "无样本" if acc < 0 else f"{acc:.0%}",
        }
        if uni.get("available"):
            ex = " ".join(f"{k}×{v}" for k, v in (uni.get("excluded") or {}).items()) or "无"
            health["可投域"] = (
                f"可投 {uni['investable_n']}/{uni['total']} · 排除 {ex} · "
                f"覆盖率 {uni.get('coverage', 1.0):.0%}"
            )
            if uni.get("degraded"):
                health["可投域"] += " ⚠覆盖率<80% 当日准入层降级"
        else:
            health["可投域"] = "缺失 (当日准入层降级, SPEC §7.1)"
        # 源健康度 (采集 SPEC §11): 上一交易日各源成功率与失败清单
        agg = st.source_health_aggregate(prev_day)
        failed = [a["source_id"] for a in agg if a["ok_runs"] < a["runs"]]
        health["源健康度"] = (
            f"{sum(1 for a in agg if a['ok_runs'] == a['runs'])}/{len(agg)} 源正常"
            + (f"; 异常: {', '.join(failed)}" if failed else "")
        )
        red_now = {
            r["source_id"]: r["reason"] for r in st.source_statuses() if r["status"] == "degraded"
        }
        if red_now:
            detail = "; ".join(f"{sid}: {reason}" for sid, reason in sorted(red_now.items()))
            health["源红牌"] = f"{detail} (复位: --reset-source)"
        yellow_now = {
            r["source_id"]: int(r["failed_days"])
            for r in st.failed_source_window(today, min_days=2)
            if r["source_id"] not in red_now
        }
        if yellow_now:
            health["源黄牌"] = (
                "连续失败预警: "
                + ", ".join(f"{sid}({d}日)" for sid, d in sorted(yellow_now.items()))
                + " (红牌自动降级线 5 日; n_rows 异常判据未实施)"
            )
        # 单题材占比软警示 (股票池 SPEC §10.1): 超 warn 阈值进晨报, 不截断
        share = cap_mod.theme_share_warn(curr, cfg)
        if share["max_share"] > cfg.theme_share_warn:
            health["题材集中度"] = (
                f"最大题材占比 {share['max_share']:.0%} (超 {cfg.theme_share_warn:.0%} 警示线, "
                f"硬护栏 {cfg.theme_share_hard:.0%})"
            )

        if news_stats:
            health["政策新闻"] = (
                f"联播 {news_stats.get('src_gov_cctv', 0)} 条 / "
                f"快讯 {news_stats.get('src_gov_flash', 0)} 条 / "
                f"T+0公告 {news_stats.get('t0_docs_new', 0)} 条 / "
                f"入池 {news_stats.get('added', 0) + news_stats.get('t0_added', 0)}"
            )
        # 题材强度 Top (题材库 SPEC G2): 昨日收盘快照 (PIT 严格早于当日)
        # 纯展示面: 补算/重建截面照常输出, 但逐行带 promotion_eligible 标记
        # (intensity_on_or_before 已附 lineage_reason), 让读者看出数据来源。
        theme_rows = [r for r in st.intensity_on_or_before(today) if r["grade"] in ("S", "A")]
        theme_rows.sort(key=lambda r: -r["composite"])
        names = {t["theme_id"]: t["name"] for t in st.get_themes()}
        themes_top = [
            {**r, "name": names.get(r["theme_id"], r["theme_id"])} for r in theme_rows[:5]
        ]
        blocked_theme_sections = sum(1 for r in theme_rows if not r.get("promotion_eligible", True))
        if blocked_theme_sections:
            health["题材血缘"] = (
                f"补算/重建截面 {blocked_theme_sections} 个 (promotion_eligible=false, "
                "不参与研究/回测/晋级)"
            )
        md = render_report(
            today,
            prev,
            curr,
            negatives=neg,
            health=health,
            themes_top=themes_top,
            universe=uni,
            cohort=_latest_cohort_report(cfg),
            doctor=_latest_doctor_report(cfg, today),
        )
        path = write_report(md, cfg.report_dir, today)
        # 前夜信息时段缺口探测 (SPEC §8.3): 盘前批对最近 24h 快讯 publish
        # 直方图探测空洞 (仅 live 生产路径; 离线/回放零触网)
        if live:
            try:
                from my_trader_pkg.common.tz_utils import CN_TZ
                from my_trader_pkg.intel.gap_probe import probe_gaps

                probe_gaps(st, cfg, _dt.datetime.now(tz=CN_TZ))
            except Exception as e:
                logger.warning("缺口探测失败: %s", e)
        preopen_stats: dict[str, Any] = {
            "prev": len(prev),
            "curr": len(curr),
            "exited": exited,
            # G-O-4: True 时 exited/新入为重跑前口径, 消费方不得当当日真实周转读
            "decay_skipped": decay_skipped,
            "report": str(path),
            "news": news_stats,
            "source_health": st.source_health_aggregate(today),
            "pool_seal": dict(getattr(st, "last_seal_status", None) or {}),
            # 血缘可见性: 缺血缘行按可用放行但计数, 补算/重建截面另计 (不静默)
            "theme_blocked_sections": blocked_theme_sections,
            "theme_lineage_unknown": st.lineage_unknown_n,
        }
        failed_sources = _failed_batch_sources(st, today, "preopen")
        if failed_sources:
            preopen_stats["failed_sources"] = failed_sources
        # 本批 message 不内嵌 stats (资源落盘路径), PIT 拒收须显式入消息才可见
        pit_rejected = _sync_doc_pit_stats(st, preopen_stats)
        preopen_msg = f"晨报已落盘: {path}"
        if pit_rejected:
            preopen_msg += f"; ⚠ PIT 未来时戳拒收 {pit_rejected} 条 (源侧时戳质量待查)"
        return BatchResult(
            "preopen",
            ok=seal_ok,
            degraded=not seal_ok or bool(failed_sources),
            message=preopen_msg,
            stats=preopen_stats,
        )
    finally:
        if own_store:
            st.close()


def run_gov_watch(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
    live: bool = False,
    llm_enabled: bool | None = None,
) -> BatchResult:
    """政务官网巡检独立批 (SPEC §7.1 A1; 2026-09-12 拆自 live 轮内 / preopen 批).

    每 30 分钟节拍 (:05/:35, 避开 preopen 07:30 腿) 只做政务官网列表差分巡检
    + 落库 + 归因, **不走** preopen 的衰减结算/出池/快照/晨报 —— 那些是每日
    一次性批的职责 (若复用 preopen 全链, 30 分钟重跑会把晨报与快照反复重写)。

    退出码语义: 采集异常 (traceback 级) → ok=False 致命; 站点部分/全部失败 →
    degraded (源降级但完成, 与「源失败只降级不炸批」历史语义一致)。
    """
    today = today or _cn_today()
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        stats: dict[str, Any] = {
            "docs_seen": 0,
            "docs_new": 0,
            "noise": 0,
            "negatives": 0,
            "added": 0,
            "renewed": 0,
            "grade_c_rejected": 0,
            "renew_skipped_dup": 0,
        }
        negatives: list[str] = []
        gw: list[dict[str, Any]] = []
        gw_health: dict[str, bool] = {}
        if live:
            gw, gw_health = _collect_gov_watch(st, cfg, today, stats, batch="gov_watch")
            if gw:
                cm = ChainMap.from_store(st)
                llm_active = intel_llm.is_available() if llm_enabled is None else llm_enabled
                _land_gov_watch(st, cfg, cm, gw, today, stats, negatives, llm_active)
        else:
            stats["src_gov_watch"] = 0
        n_sites = len(gw_health)
        n_ok = sum(1 for ok in gw_health.values() if ok)
        err = str(stats.get("gov_watch_error") or "")
        if err:
            result = BatchResult(
                "gov_watch", ok=False, message=f"政务官网巡检异常: {err}", stats=stats
            )
        else:
            result = BatchResult(
                "gov_watch",
                ok=True,
                degraded=live and n_ok < n_sites,
                message=(
                    f"政务官网巡检: 新增文档 {len(gw)}, 站点 {n_ok}/{n_sites} 正常"
                    if live
                    else "未启用 live, 跳过巡检"
                ),
                stats=stats,
            )
        return result
    finally:
        if own_store:
            st.close()


def _all_market_codes() -> list[str]:
    """全市场沪深 A 股 6 位裸码清单 (irm_full 覆盖域; xtquant 不可用降级空跑).

    xtquant 缺失（非 Windows / 未装 SDK）是**已裁决的降级面**：记 warning 后按空
    清单降级（irm_full 空跑），档位与退出码由批次事实与哨兵承担。降级出参走具名
    变量而非 ``return []`` 字面量 —— 后者是棘轮 ``code_debt_fail_open_returns``
    的「except 内 return 确定空值」形态，会让「清单取不到」与「确实零条」同形。
    """
    empty_codes: list[str] = []
    try:
        from xtquant import xtdata

        codes = xtdata.get_stock_list_in_sector("沪深A股")
        market_codes = [str(c).split(".")[0] for c in codes if c]
    except Exception as e:
        logger.warning("全市场清单获取失败 (irm_full 降级空跑): %s", e)
        return empty_codes
    return market_codes


# 进度心跳节流 (2026-09-15): 全市场实测 ~172 批/3.7h, 每批都写盘过密;
# 每 20 批 (约 8 分钟, 实测中位 24s/批) 刷一次 —— 明显早于 watchdog 的
# 30 分钟轮询节拍与「当日未运行」grace, 又能反映真实推进。
_IRM_FULL_PROGRESS_EVERY = 20

# 池序列重建 subprocess 超时预算 (秒, 2026-09-17 重设: 1800 → 2850)。
# 128 个交易日实测: 正常 ~11min 跑完; 网络退化时每步撞 30s 网络兜底 ×2 = 63s/步,
# 16 步段即 ~17min ⇒ 1800s 在慢分支下**必然超时**, 且超时点恰在回放链落库前
# ⇒ 每次白跑 (2026-09-16 连续两日实证: 批超时、MAX(trade_date) 停 09-15、
# 策略消费层断供两日、watchdog 零告警)。预算须覆盖最坏已实测分支并留 0.5 成余量,
# 使慢跑能自然落库; 同时与 task_health_sentinel 的挂死线留出差距,
# 保证"超时返回"先于"被收尸"发生 (可归因, 而非被杀)。
_POOL_SERIES_TIMEOUT_S = 2850
#: 子进程前置探针的快速失败标记（scripts/rebuild_pool_series.py 打印到 stderr）：
#: 连接失败不应等满 2850s，批结果须点名原因并标 degraded（2026-11-25/26/12-01 现场）。
POOL_SERIES_XTDATA_UNREACHABLE = "pool_series_xtdata_unreachable"


def _member_guard(st: Any, stats: dict[str, Any]) -> tuple[bool, str]:
    """题材成员表健康自检 → (degraded, note); 命中即降级留痕, 不再吞成 ok=True.

    只读检测器 (写侧对仓外裸 SQL 恒不可达); 命中时附带归一预览 (apply=False,
    只统计不写库), 供人工决定是否执行 normalize_member_code_forms(apply=True)。
    """
    guards: dict[str, Any] = {}
    forms = st.check_member_code_forms()
    if not forms["ok"]:
        guards["member_form"] = forms
        stats["member_form_repair_preview"] = st.normalize_member_code_forms(apply=False)
    bulk = st.check_member_bulk_rewrite(acknowledged=_member_bulk_acknowledged())
    if not bulk["ok"]:
        guards["member_bulk_rewrite"] = bulk
    if not guards:
        return False, ""
    stats["member_guard"] = guards
    note = "题材成员表自检异常→degraded: " + ",".join(sorted(guards))
    logger.error("%s | %s", note, guards)
    return True, note


def _member_bulk_acknowledged() -> frozenset[str]:
    """已确认的题材成员表批量重写事件 (权威清单 = 仓内 configs 基线, 只增不删)。

    读取失败/文件缺失一律返回空集 —— 判据退化为「报全部」而非「不报」
    (护栏宁可多报不可静默; 与「守卫不得因子系统故障而关闭」同族)。
    """
    path = Path(__file__).resolve().parents[2] / "configs" / "member_bulk_rewrite_baseline.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        ack = payload.get("acknowledged") or {}
        return frozenset(str(k) for k in ack)
    except Exception as e:
        logger.debug("批量重写基线读取失败 (按无基线处理): %s", e)
        return frozenset()


def _irm_full_progress(cfg: IntelConfig, today: date) -> Callable[[int, int], None]:
    """irm_full 采集进度心跳回调 (SPEC 2026-09-15 §心跳可见性).

    背景: 本批全市场逐股拉取耗时数小时, 旧实现期间**零落盘** —— 心跳文件停在上
    一成功日 ⇒ watchdog 按「当日未运行 (心跳日期 ...)」每 30 分钟误报, 哨兵按
    默认 120min 判定挂死并收尸 (2026-09-08~15 连续 8 日零完成行实证)。
    进度心跳让长跑批的「活着」与「推进到哪」可见; 终态心跳仍由主流程尾部
    的 ``_write_heartbeat`` 覆盖写 (ok/degraded 语义以终态为准), 故本条不是
    「写心跳掩盖失败」—— 进度心跳只报 ok=True 的进行中态, 且哨兵阈值已同步
    上调至覆盖真实时长 (见 task_health_sentinel._HANG_MAX_RUN_MIN)。
    """
    odometer = {"n": 0}

    def _cb(done: int, total: int) -> None:
        odometer["n"] = done
        if done % _IRM_FULL_PROGRESS_EVERY and done != total:
            return
        try:
            _irm_full_beat(cfg, f"irm_full 进行中: {done}/{total} 批")
        except Exception as e:  # 心跳写失败不反噬采集 (旁路)
            logger.debug("irm_full 进度心跳写入失败: %s", e)

    return _cb


def _irm_full_beat(cfg: IntelConfig, message: str) -> None:
    """irm_full 进行中心跳 (ok=True 进行中态; 终态由批尾 _write_heartbeat 覆盖)."""
    import platform

    write_heartbeat(
        "irm_full",
        data_dir=cfg.data_dir,
        ts=_now_ts(),
        pid=os.getpid(),
        host=platform.node(),
        batch="irm_full",
        ok=True,
        degraded=False,
        message=message,
    )


def run_irm_full(
    cfg: IntelConfig,
    *,
    store: IntelStore | None = None,
    today: date | None = None,
    live: bool = False,
) -> BatchResult:
    """互动易全量批 (16:05, 独立盘后任务): 全市场清单逐股分页 → 事件链.

    与 afterclose 主批分离 (请求量 ×10-40, 不挤占 15:45 主批窗口);
    限速分批与重试策略在 fetchers_c3.fetch_irm_full 内 (注册表 retry);
    doc_id 幂等, 重跑不重复入池; 本批不落池快照 (15:45 快照已定稿,
    次日 07:30 快照自然覆盖, PIT 语义正确).
    """
    from my_trader_pkg.intel import irm_full_doc_stage as doc_stage
    from my_trader_pkg.intel.fetch_coverage import FetchCoverageError
    from my_trader_pkg.intel.run_batch_doc_pipeline import DocProcessingBudget
    from my_trader_pkg.intel.time_axis import sorted_docs
    from my_trader_pkg.knowledge.ingestion.base import SOURCE_RESEARCH, raw_to_document

    today = today or _cn_today()
    cfg.ensure_dirs()
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    stats: dict[str, Any] = {
        "docs_seen": 0,
        "docs_new": 0,
        "noise": 0,
        "no_code": 0,
        "negatives": 0,
        "grade_c_rejected": 0,
        "added": 0,
        "renewed": 0,
    }
    negatives: list[str] = []
    try:
        if not live:
            return BatchResult("irm_full", ok=True, message="irm_full 离线跳过", stats=stats)
        if "irm_full" in st.degraded_sources():
            stats["source_red"] = ["irm_full"]
            return BatchResult(
                "irm_full",
                ok=False,
                degraded=True,
                message="irm_full 源红牌降级, 本批跳过",
                stats=stats,
            )
        from my_trader_pkg.intel import fetchers_c3 as fc

        cm = ChainMap.from_store(st)
        llm_active = intel_llm.is_available()
        t0 = time.perf_counter()
        collection_ok = True
        fetch_note = ""
        stats["history_coverage"] = "UNKNOWN"  # 上游未交付历史分页收据，非请求健康结论。
        try:
            codes = _all_market_codes()
            # 每批内部已有注册表重试；完整性异常不得触发全市场整轮重复采集。
            raws = fc.fetch_irm_full(codes, progress_fn=_irm_full_progress(cfg, today))
            stats["request_ok"] = True
        except FetchCoverageError as e:
            collection_ok = False
            raws = e.partial_rows
            stats["request_ok"] = e.coverage.get("request_ok", False)
            # 覆盖事实进入既有批次收据，部分 raw 仍经下方正式归档通道保存。
            stats["coverage_failure"] = e.coverage
            fetch_note = "coverage_incomplete: " + str(e)
        except Exception as e:
            collection_ok = False
            stats["request_ok"] = False
            fetch_note = f"{e!r}"[:200]
            raws = []
        archive_receipt = raw_archive.archive_raws_receipt(cfg, "irm_full", today, raws)
        stats["raw_archive"] = archive_receipt
        if archive_receipt.get("status") not in {"PROVEN", "NOT_APPLICABLE"}:
            collection_ok = False
            fetch_note += (
                f" evidence_missing:{archive_receipt.get('error', 'raw archive incomplete')}"
            )
            raws = []
        stats["request_scope_complete"] = collection_ok
        _record_fetch_health(
            st,
            "irm_full",
            "irm_full",
            today,
            collection_ok,
            t0=t0,
            n_rows=len(raws),
            note=fetch_note,
        )
        stats["src_irm_full"] = len(raws)
        # 逐文档阶段: 批级预算 + 进度日志/心跳 (2026-12-01~04 停在模型加载后零输出数小时)
        budget = DocProcessingBudget(
            doc_stage.doc_stage_limit_s(time.perf_counter() - t0), floors={}
        )
        progress = doc_stage.DocStageProgress(len(raws), lambda msg: _irm_full_beat(cfg, msg))
        for done, raw in enumerate(budget.iterate("irm_full", sorted_docs(raws)), start=1):
            doc = raw_to_document(SOURCE_RESEARCH, raw)
            stats["docs_seen"] += 1
            _process_doc(
                st,
                cfg,
                cm,
                doc,
                today,
                stats,
                negatives,
                llm_active,
                source_id="irm_full",
                doc_type="irm",
            )
            progress.tick(done, stats)
        budget_note = ""
        budget_receipt = budget.receipt()
        if budget_receipt is not None:
            stats["doc_budget"] = budget_receipt
            stats["degraded_reason"] = doc_stage.REASON_DOC_BUDGET_EXHAUSTED
            budget_note = doc_stage.budget_degraded_note(budget_receipt) + "; "
        index_stats = st.cluster_index_stats()
        if index_stats is not None:
            stats["cluster_index"] = index_stats
        _sync_doc_pit_stats(st, stats)
        stats["source_health"] = st.source_health_aggregate(today)
        return BatchResult(
            "irm_full",
            ok=collection_ok,
            degraded=not collection_ok or budget_receipt is not None,
            message=(
                f"互动易名单采集{'完成' if collection_ok else '未完整闭合'}: {budget_note}{stats}"
            ),
            stats=stats,
        )
    finally:
        if own_store:
            st.close()


def _latest_cohort_report(cfg: IntelConfig) -> dict[str, Any] | None:
    """最近一期 cohort 周报 (晨报第 ⑧ 段数据源); 尚无报告/读不动 → None (诚实缺段).

    失败出参走具名变量而非 ``except: return None`` 字面量 (棘轮
    ``code_debt_fail_open_returns`` 靶面), 并补一次 warning 留痕: 「目录里没有
    cohort_*.json」与「最新一份读不动」同形返回 None 是有意的晨报降级语义,
    但两者必须在日志面可分。
    """
    absent: dict[str, Any] | None = None
    if not cfg.report_dir.exists():
        return absent
    files = sorted(cfg.report_dir.glob("cohort_*.json"))
    if not files:
        return absent
    try:
        return json.loads(files[-1].read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("cohort 周报读取失败 (晨报第 ⑧ 段诚实缺段): %s: %s", files[-1], e)
        return absent


def _latest_doctor_report(cfg: IntelConfig, today: date) -> dict[str, Any] | None:
    """最近一期源诊断 payload (晨报「源诊断」段数据源, G6 接线 2026-09-08).

    source_doctor 由 afterclose 批尾产出 (15:45), 晨报在次日盘前渲染 ——
    取 today 之前 4 个自然日内最新一份 (覆盖周末空档); 更旧视为缺失 → None
    (诚实跳过); 坏 JSON 同样 None (半写/手改不当诊断渲染), 但补 warning 留痕。
    """
    absent: dict[str, Any] | None = None
    if not cfg.report_dir.exists():
        return absent
    best: Path | None = None
    for back in range(1, 5):
        p = (
            cfg.report_dir
            / f"source_doctor_{(today - timedelta(days=back)).strftime('%Y%m%d')}.json"
        )
        if p.exists():
            best = p
            break  # back 递增即日期递减, 首个命中即最新
    if best is None:
        return absent
    try:
        payload = json.loads(best.read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.warning("源诊断报告读取失败 (晨报诚实跳过该段): %s: %s", best, e)
        return absent
    return payload if isinstance(payload, dict) else None


def _is_business_day(cfg: IntelConfig, day: date) -> bool:
    """按权威交易日历判定业务日，不能被上游数据是否落库反向决定。

    ``theme_intensity.business_dates`` 是回补输入集合：它只能说明某些上游
    数据已就绪，不能拿来决定当天是不是交易日。否则 events/summary 断链时，
    真交易日会被误判成节假日，批次以 ``ok=True`` 静默跳过。池序列子进程
    继续负责输入就绪/新鲜度校验，缺数据时应返回失败或降级结果。
    """
    del cfg  # 保留调用契约；业务日判定不读取数据集合。
    from my_trader_pkg.market.trading_session import is_trading_day

    noon = _dt.datetime(day.year, day.month, day.day, 12, 0, tzinfo=CN_TZ)
    return bool(is_trading_day(noon))


def _pool_series_output_degraded(lines: list[str]) -> bool:
    """识别重建 CLI 的可见降级结果，避免把回退成功冒充全绿。

    ``rebuild_pool_series.py`` 在 ``auto`` 回退路径成功时仍返回进程码 0，
    但会在结果字典写入非空 ``degraded_from``。该字段属于输入就绪/新鲜度
    观测面，不能改变交易日判定；这里只把它映射为批结果 ``degraded``，由
    主入口按既有契约返回 rc=1。
    """
    for line in lines:
        if "degraded_from" not in line:
            continue
        start = line.find("{")
        if start < 0:
            return True
        try:
            payload = ast.literal_eval(line[start:])
        except (SyntaxError, ValueError):
            # 结果不可解析但已明确出现降级字段，宁可降级留痕，不冒充成功。
            return True
        if isinstance(payload, dict):
            return bool(payload.get("degraded_from"))
        return True
    return False


def _default_promotion_candidates() -> list[str]:
    """Z-4 批缺省候选 = registry 全量 pool-driven 策略（策略库 SPEC §8「池过滤增益为正」语义）。

    惰性 import：strategies.registry 会拉起 strategies 包（NT 依赖），批外路径不触发。

    失败语义（2026-10-15 fail-open 清偿）：候选**枚举失败**不再降级为空候选 ——
    旧实现 ``except Exception: return []`` 让「枚举失败」与「registry 确实无
    pool-driven 条目」不可区分，调用方据此回 ``ok=True / 无候选策略`` 的**成功**
    批结果，静默吞掉枚举故障（棘轮 ``code_debt_fail_open_returns`` 靶面）；
    现改为一律上抛，由批入口按异常留痕（哨兵盯退出码），不冒充「无候选」。
    """
    from strategies.registry import get_registry

    return sorted(k for k, v in get_registry().items() if "POOL_DRIVEN" in str(v.pool_binding))


def _pool_series_cli_path() -> Path:
    """池序列重建 CLI 脚本的绝对路径 (code root/scripts/rebuild_pool_series.py).

    必须**脚本直调**而非 ``-m``: 发行版用 embeddable Python, ``python._pth`` 直接
    替换 ``sys.path`` 且不注入 cwd/code root, 故 ``-m scripts.rebuild_pool_series``
    必失败 ``ModuleNotFoundError: No module named 'scripts'`` —— 2026-11-04 生产批
    rc=9 / child_exit=2 实锤。脚本直调后 ``rebuild_pool_series.py`` 自身把 code root
    插入 ``sys.path``, 不依赖 cwd / PYTHONPATH。
    """
    return Path(__file__).resolve().parents[2] / "scripts" / "rebuild_pool_series.py"


def _pool_series_runtime_paths(cfg: IntelConfig) -> tuple[Path, Path, Path]:
    """解析池序列子进程的生产库、回放根和序列库路径。

    发行态代码位于 ``resources/app``，``IntelConfig.from_env()`` 在未注入
    ``MT_INTEL_DATA_DIR`` 时会把默认库解析到该只读目录。生产批次的权威落点
    是 STATE 根；因此生产环境优先按 ``MT_TASK_STATE_ROOT`` 解析，其次使用计划
    任务注入的 ``MT_STRATEGY_DATA_DIR``，再保留显式 ``MT_INTEL_DATA_DIR``，绝不把
    安装目录默认值传给重建脚本。
    开发/测试环境继续使用显式 ``IntelConfig.data_dir``，保持隔离夹具语义。
    """
    from my_trader_pkg.env_utils import env_str_raw

    environment = env_str_raw("MT_ENV").strip().lower()
    if environment in {"prod", "production"}:
        state_raw = env_str_raw("MT_TASK_STATE_ROOT").strip()
        if state_raw:
            from my_trader_pkg.common.runtime_paths import runtime_data_dirs, terminal_state_root

            state_intel = runtime_data_dirs(terminal_state_root(Path(state_raw)))["intel"]
            declared_intel = env_str_raw("MT_INTEL_DATA_DIR").strip()
            # ``--data-dir`` 通过 scoped MT_INTEL_DATA_DIR 注入时，必须保留显式覆盖；
            # 计划任务的 runtime_data_env 会把该键设为 STATE 派生值，故仅在两者
            # 明确不同时才视为 CLI/调用方覆盖，避免宿主残留值抢占调度根。
            if (
                declared_intel
                and Path(declared_intel).is_absolute()
                and cfg.data_dir.resolve() == Path(declared_intel).resolve()
                and cfg.data_dir.resolve() != state_intel.resolve()
            ):
                intel_data = cfg.data_dir
            else:
                intel_data = state_intel
        else:
            declared_data = env_str_raw("MT_STRATEGY_DATA_DIR").strip()
            if declared_data and Path(declared_data).is_absolute():
                intel_data = Path(declared_data) / "intel"
            else:
                declared_intel = env_str_raw("MT_INTEL_DATA_DIR").strip()
                if declared_intel and Path(declared_intel).is_absolute():
                    intel_data = Path(declared_intel)
                else:
                    from my_trader_pkg.common.runtime_paths import runtime_data_dirs

                    intel_data = runtime_data_dirs()["intel"]
    else:
        intel_data = cfg.data_dir

    intel_data = intel_data.resolve()
    replay_root = (intel_data.parent / "intel_replay").resolve()
    return intel_data / "intel.sqlite", replay_root, replay_root / "pool_series.sqlite"


def _pool_series_startup_cfg(cfg: IntelConfig) -> IntelConfig:
    """让池序列批在建目录前就切换到生产运行时数据根。"""

    prod_db, _, _ = _pool_series_runtime_paths(cfg)
    data_dir = prod_db.parent.resolve()
    if data_dir == cfg.data_dir.resolve():
        return cfg
    return IntelConfig(data_dir=data_dir)


_POOL_SERIES_UPSTREAM_LAG = "pool_series_upstream_lag"


def _upstream_settlement_hint(data_dir: Path, batch: str, day: date) -> str:
    """「上游今日槽位已被结清」的归因补语；无相关记录返回空串。

    2026-12-03 现场：`afterclose` 15:45 起跑，16:04 被 1.0.90 覆盖安装打断，槽位按
    ``unknown_execution`` 结清（``returncode=124``、``tree_evidence.status=UNKNOWN``）。
    心跳因此停在前一业务日，下游只看到「业务日滞后」——真正的死因（安装覆盖杀掉在跑批）
    无从得知。这里读 ``data/project_schedule_settlements.jsonl`` 的同日记录，把结清结论
    拼进降级消息，让运维一眼看到根因。

    纯只读观测：文件缺失/格式异常/无匹配一律返回空串（不让归因失败改变批次结论）。
    """
    path = data_dir.parent / "project_schedule_settlements.jsonl"
    task = f"mynautilustrader_intel_{batch}"
    prefix = day.isoformat()
    hint = ""
    lines: list[str] = []
    try:
        with path.open(encoding="utf-8") as handle:
            lines = handle.readlines()
    except OSError:
        # 归因补语是可选增强：读不到结清台账时留痕并省略（不改变批次结论）。
        logger.debug("结清台账读取失败（省略上游归因补语）: %s", path)
        lines = []
    for raw in lines:
        try:
            entry = json.loads(raw)
        except (TypeError, ValueError):
            logger.debug("结清台账行不可解析（跳过该行）: %s", raw[:120])
            continue
        if not isinstance(entry, dict) or entry.get("task") != task:
            continue
        slot = entry.get("slot")
        if not isinstance(slot, str) or not slot.startswith(prefix):
            continue
        evidence = entry.get("evidence")
        rc = evidence.get("returncode") if isinstance(evidence, dict) else None
        hint = (
            f"；今日槽位已按 {entry.get('kind') or 'unknown'} 结清"
            f"(decision={entry.get('decision')}, rc={rc}): {entry.get('reason') or ''}"
        )
    return hint


def _pool_series_upstream_not_ready(cfg: IntelConfig, day: date) -> str:
    """池序列重建前的上游就绪预检；就绪返回空串。

    2026-12-03 现场：`pool_series` 在 `afterclose`/`universe` 业务日滞后时仍整批跑满
    ``_POOL_SERIES_TIMEOUT_S``（2850s）才以「超时」收场，日志里除了末段一条 tqdm
    进度外没有任何归因信息。上游未就绪时重建出的序列本来就是跨日错配的，空跑只会
    烧掉窗口并掩盖真实原因。这里复用写入侧同一份观测（`batch_key_fields`），只判
    ``expected_day == "same"`` 的上游边：同业务日且未失败才算就绪；否则给出可读原因，
    由调用方**立即**返回降级结果。

    纯观测：`batch_key_fields` 自身吞异常，本函数也不抛（缺失即视为未就绪）。
    """
    from my_trader_pkg.intel import source_registry

    fields: Any = {}
    problem = ""
    try:
        fields = source_registry.batch_key_fields("pool_series", cfg.data_dir, today=day)
    except Exception as exc:
        # 预检不允许把观测异常变成批次异常：留痕后按「未就绪」处理（handler 外统一返回）。
        logger.warning("池序列上游预检观测失败（按未就绪处理）: %s", exc)
        problem = f"上游观测不可用({exc.__class__.__name__})"
    if problem:
        return problem
    upstreams = fields.get("upstreams") if isinstance(fields, dict) else None
    if not isinstance(upstreams, list) or not upstreams:
        return ""
    for item in upstreams:
        if not isinstance(item, dict) or item.get("expected_day") != "same":
            continue
        relation = item.get("relation")
        failed = item.get("ok") is False
        if relation == "same_day" and not failed:
            continue
        batch_name = str(item.get("batch"))
        return (
            f"{batch_name} 上游未就绪"
            f"(relation={relation}, ok={item.get('ok')}, date={item.get('date')})"
            + _upstream_settlement_hint(cfg.data_dir, batch_name, day)
        )
    return ""


def run_pool_series_rebuild(cfg: IntelConfig, day: date) -> BatchResult:
    """池序列重建批 (回测总装 SPEC Z-6): subprocess 调 scripts/rebuild_pool_series.py.

    选择 subprocess 而非直接 import: 重建编排与回放链权威实现落在 scripts/
    (维持 my_trader_pkg → scripts 单向依赖); 三级降级 (replay_chain →
    admission_replay → universe_backfill) 与幂等重跑语义都在 CLI 内, 批只做
    业务日判定、调用与结果转述。

    子进程以**脚本绝对路径**调用 (路径见 ``_pool_series_cli_path``), ``-B`` 抑制
    ``__pycache__`` 写入发行目录; 不再使用 ``-m scripts.*`` (embeddable Python
    下必失败, 见该函数 docstring)。
    """
    prod_db, replay_root, series_db = _pool_series_runtime_paths(cfg)
    business_cfg = (
        cfg if prod_db.parent == cfg.data_dir.resolve() else IntelConfig(data_dir=prod_db.parent)
    )
    if not _is_business_day(business_cfg, day):
        return BatchResult(
            "pool_series", ok=True, message=f"{day} 非业务日, 跳过池序列重建", stats={}
        )
    not_ready = _pool_series_upstream_not_ready(business_cfg, day)
    if not_ready:
        return BatchResult(
            "pool_series",
            ok=False,
            degraded=True,
            message=f"池序列上游未就绪，跳过重建（不再空跑至超时）: {not_ready}",
            stats={"day": day.isoformat(), "reason_code": _POOL_SERIES_UPSTREAM_LAG},
        )
    code_root = Path(__file__).resolve().parents[2]
    cmd = [
        sys.executable,
        "-B",
        str(_pool_series_cli_path()),
        "--day",
        day.strftime("%Y%m%d"),
        "--method",
        "auto",
    ]
    from my_trader_pkg.env_utils import env_str_raw

    declared_data = env_str_raw("MT_STRATEGY_DATA_DIR").strip()
    if declared_data and env_str_raw("MT_ENV").strip() == "dev":
        data_root = Path(declared_data)
        if not data_root.is_absolute() or prod_db.parent != (data_root / "intel").resolve():
            return BatchResult(
                "pool_series", ok=False, message="开发回放 STATE 与 intel 数据目录冲突", stats={}
            )
    # 子进程从代码目录启动，显式传入运行数据路径，避免使用安装树内的默认库。
    cmd.extend(
        [
            "--prod-db",
            str(prod_db),
            "--replay-root",
            str(replay_root),
            "--series-db",
            str(series_db),
        ]
    )
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(code_root),
            capture_output=True,
            check=False,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=_POOL_SERIES_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired as e:
        # 超时也必须可见子进程末段输出 (2026-09-11): 旧版直接丢弃 capture 结果,
        # 池序列重建连续两日超时无人能归因 (子进程进度只写 stdout/stderr, 全丢)。
        # typeshed 里 TimeoutExpired.stdout/stderr 注解为 bytes|str|None, 统一转
        # str 再拼 (text=True 下实为 str, 双保险兜 bytes)。
        out = e.stdout or ""
        err = e.stderr or ""
        if isinstance(out, bytes):
            out = out.decode(errors="replace")
        if isinstance(err, bytes):
            err = err.decode(errors="replace")
        tail = [line for line in (out + err).strip().splitlines() if line][-3:]
        msg = f"池序列重建超时 ({_POOL_SERIES_TIMEOUT_S}s)"
        if tail:
            msg += " | 末段输出: " + " ; ".join(t.strip()[:200] for t in tail)
        # 超时本身就是降级：不能只报 ok=False 而让 degraded 保持「健康」。
        return BatchResult(
            "pool_series",
            ok=False,
            degraded=True,
            message=msg,
            stats={"day": day.isoformat(), "reason_code": "pool_series_timeout"},
        )
    if proc.returncode != 0:
        output = proc.stderr or proc.stdout or ""
        tail = [line for line in output.strip().splitlines() if line][-3:]
        if POOL_SERIES_XTDATA_UNREACHABLE in output:
            return BatchResult(
                "pool_series",
                ok=False,
                degraded=True,
                message="池序列重建前置探针失败: xtquant 服务不可达，已快速失败不重试"
                + (" | 末段输出: " + " ; ".join(t.strip()[:200] for t in tail) if tail else ""),
                stats={
                    "day": day.isoformat(),
                    "reason_code": POOL_SERIES_XTDATA_UNREACHABLE,
                },
            )
        return BatchResult(
            "pool_series",
            ok=False,
            message="池序列重建失败: " + ("; ".join(tail) or f"exit={proc.returncode}"),
            stats={"day": day.isoformat()},
        )
    lines = [line for line in (proc.stdout or "").strip().splitlines() if line]
    degraded = _pool_series_output_degraded(lines)
    return BatchResult(
        "pool_series",
        ok=True,
        degraded=degraded,
        message=lines[-1] if lines else f"{day} 池序列重建完成",
        stats={"day": day.isoformat()},
    )


def _batch_key_fields(batch: str, data_dir: Path, *, today: date | None = None) -> dict[str, Any]:
    """批业务键的**写入 + 读取观测**留痕（SPEC §8.1：唯一生成者标识 + 上游记录留痕）。

    写出规范批键（`YYYYMMDD:<slot>:<batch>`）与生成者标识，并读回声明上游各批
    最后一次落盘的记录，把其业务日关系及自报健康一并落进心跳。

    - **不按每次启动时间各造 ID**：键里只有业务日 + 时段槽 + 批名，同一天同一批恒等；
    - **读取侧只是观测**：`upstream_recorded_day_relation.relation` ∈
      {`same_day`, `other_day`, `no_record`} —— **不是**「上游已提交批次与我的 epoch 对齐」
      的判定（心跳是终态覆盖写、无水位；真正的 epoch 消费在 `pool_universe_provider`
      的同日池文件）。拦截面（「缺上游已提交批次**不静默取最新输入**」）属**行为变更**，
      需域裁决 + 真实周期验证后另行立项。
    """
    from my_trader_pkg.intel.source_registry import batch_key_fields

    # 写入侧字段的**唯一实现**在 source_registry.batch_key_fields（本函数只是薄封装，
    # 供 run_batch 既有调用点与钉子继续用同名入口）。
    return batch_key_fields(batch, data_dir, today=today)


def _append_elapsed_sample(
    data_dir: Any,
    batch: str,
    elapsed_s: float,
    ok: bool,
    *,
    cold_start: bool = False,
    high_load: bool = False,
    pressure: bool = False,
    max_replay: bool = False,
    workload_digest: str | None = None,
    input_manifest_digest: str | None = None,
    phase_timing: dict[str, Any] | None = None,
) -> None:
    """把本次运行的时长样本**追加**到共享台账 ``heartbeat/elapsed_s.jsonl``。

    为什么需要台账：批心跳是**终态覆盖写** ⇒ 心跳里的 ``elapsed_s`` 只留**最后一次**，
    拿不到分布；而 ``timeout_s`` 预算要的是**实测分布**（SPEC §8.2「超时继承原批准预算」）。
    故每批每次运行追加一行，供工具 ``scripts/runtime_timeout_budget.py`` 分析候选时长，
    不自动批准 wrapper 的全生命周期超时预算。

    同目录 elapsed_s.lock 复用公共跨进程锁，保护完整追加及关闭；该文件归合同
    intel_data_dir 写域，避免多个批进程在 Windows 上交叠追加时丢样本。
    ⚠ **绝不改退出码**：任何异常（盘满/权限/并发）一律吞掉 —— 观测不得成为批失败来源。
    """
    try:
        from my_trader_pkg.common.audit import exclusive_file_lock

        ledger_dir = heartbeat_dir(data_dir)
        ledger_dir.mkdir(parents=True, exist_ok=True)
        now = _now_ts()
        payload: dict[str, Any] = {
            # `_now_ts()` 是 datetime（write_heartbeat 收 datetime）；台账要 ISO 串。
            "ts": now.isoformat(timespec="seconds"),
            "date": now.date().isoformat(),
            "batch": batch,
            "elapsed_s": elapsed_s,
            "ok": bool(ok),
            "pid": os.getpid(),
            "cold_start": bool(cold_start),
            "high_load": bool(high_load),
            "pressure": bool(pressure),
            "max_replay": bool(max_replay),
        }
        if workload_digest is not None:
            payload["workload_digest"] = workload_digest
        if input_manifest_digest is not None:
            payload["input_manifest_digest"] = input_manifest_digest
        if phase_timing is not None:
            payload["phase_timing"] = phase_timing
        line = json.dumps(
            payload,
            ensure_ascii=False,
            allow_nan=False,
        )
        with (
            exclusive_file_lock(ledger_dir / "elapsed_s.lock"),
            (ledger_dir / "elapsed_s.jsonl").open("a", encoding="utf-8") as fh,
        ):
            fh.write(line + "\n")
            fh.flush()
    except Exception as e:  # 观测绝不炸批（留痕在 debug）
        logger.debug("时长样本台账追加失败（non-fatal）: %s", e)


# 心跳透传白名单（真实单池观察闭环 2026-10-15）：批内已算出的输入身份与行情覆盖率
# 收据字段。字段名与 market_data_sync.py 的 stats 及 st_scan 批的 daily_market_input
# 一致，不存在跨批撞名；None 不落盘。此前这些字段只进 result.stats 不进心跳 ——
# 输入身份无法追溯、#7596 的 minute 字段运行期永不出现（审计 G-A / S3-2 死胡同）。
_HEARTBEAT_IDENTITY_STAT_KEYS = (
    # 预检失败时显式落空集合，禁止下游把“未执行”误读成可执行批次。
    "executable_set",
    # 行情包降级发布（2026-11-16 P1-1）：PASS+degraded 不再置批 degraded（rc 仍 0，
    # 否则它会触发整批重跑），缩水改由这两个键进心跳，watchdog 单独告警。
    "market_input_pack_degraded",
    # 财务补件终态（2026-11-24 UP-03）：非 PASS 时 ok/degraded 不变（不触发整批重跑），
    # 由该键进心跳、watchdog 单独告警，避免「财务 MISSED、bc/lt 被阻断」静默。
    "financial_supplement_status",
    # 基础设施错误（2026-11-23）：发布失败里 OSError 家族（I/O/权限/磁盘/
    # Windows MAX_PATH）与业务拒绝分流后必须独立进心跳，否则 watchdog 只能看到
    # degraded=true 的「批次降级」，路径故障继续被读成夹具污染。
    "market_input_pack_infra_error",
    "market_input_pack_error",
    "degraded_batches",
    # 冰川池审计 A-05（按 R3 建议裁决（已由用户采纳））：扫描降级类别与研究批本次结局进心跳，
    # 供派发器执行证明判定重试槽是否重跑（transient_upstream 可重跑，deterministic 不重跑）。
    "degrade_kind",
    # C-05 残留：熔断可判定标志进心跳（样本不足时 fusing_state 为沿用值，不能读成 normal）。
    "fusing_evaluable",
    "fusing_state",
    "research_outcome",
    "blocked",
    "preserve_previous",
    # 历史 --date 拒绝（2026-11-19 P2-3）：被拒事实与被拒业务日必须真正进心跳（此前
    # 两键只留在 result.stats ⇒ 心跳侧为 null，审计只能从 message 反解）。
    "rejected",
    "requested_date",
    "daily_market_input",
    "market_input",
    "market_input_first_publication",
    "market_input_financial",
    "market_input_evidence",
    # bc_validate 取数口径（BC-12）：pack / 注入 / 缺包阻断，心跳可区分实际取数来源。
    "market_input_mode",
    "bc_validate_report_sha256",
    "theme_source",
    "theme_input",
    "theme_intensity_output",
    # ST-N06C 消费侧题材新鲜度（2026-11-30）：整轮题材维陈旧/低覆盖时 ok/degraded 不变
    # （不污染收盘结论可读性），由这四个扁平字段进心跳，watchdog 既有告警通道单独报。
    "theme_source_date",
    "theme_trade_day_age",
    "theme_coverage_pct",
    "theme_degraded_reason",
    "degraded_sources",
    "pack_id",
    "provider_id",
    "source_kind",
    "provider_instance_id",
    "producer_run_id",
    "quality_receipt_id",
    "manifest_hash",
    "business_day",
    "as_of",
    "cutoff_id",
    "run_id",
    "minute_sync",
    "phase_timing",
    "sector_sync",
    "minute_target_n",
    "minute_coverage_n",
    "minute_coverage_pct",
    "minute_feed_day",
    "index_minute_target_n",
    "index_minute_coverage_n",
    "index_minute_coverage_pct",
    "index_minute_feed_day",
    # 行情同步起跑前置探针（2026-11-19）：不可达时 ok=false + 机器可读原因码，
    # 成功时带耗时，供 watchdog/排障区分「服务未就绪」与「抓数逻辑失败」。
    "reason_code",
    "probe_ms",
)


def _same_day_ok_heartbeat_exists(cfg: IntelConfig, batch: str, run_today: date) -> bool:
    """该批**当日**是否已有 ``ok=True`` 心跳（有则历史拒绝不得覆盖）。

    2026-11-19 P2-3：``run_batch --batch st_scan --date <历史日>`` 不是「今日批次的
    结局」，把 ok=True 改成 ok=False 会让 watchdog 对当日真实成功的一次运行误报。
    与 ``momentum_entry`` 的 F-13 同口径：历史语义请求只落自己的事实，不覆写运营
    观测面（当日已有成功心跳时，拒绝只经 rc=2 与错误日志外露）。

    ``date`` 字段由 ``write_heartbeat`` 从真实 ``ts`` 派生，故它同日即「当日运行」；
    缺失/不可解析/写侧异常一律当「没有可保护的成功心跳」处理（fail-open 到写入侧，
    宁可留下拒绝留痕，也不静默吞掉整次拒绝）。
    """
    path = heartbeat_dir(cfg.data_dir) / f"{batch}.json"
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    if not isinstance(payload, dict) or payload.get("ok") is not True:
        return False
    # 业务日优先取心跳自带的批键日期（写入侧按**该次运行**的语义日生成，读取侧不
    # 依赖自己再取一次钟）；批键缺失时才回退到 write_heartbeat 由 ts 派生的 date。
    batch_key = payload.get("batch_key")
    if isinstance(batch_key, str) and batch_key:
        return batch_key.split(":", 1)[0] == f"{run_today:%Y%m%d}"
    return str(payload.get("date") or "") == run_today.isoformat()


def _write_heartbeat(
    cfg: IntelConfig, batch: str, result: BatchResult, *, today: date | None = None
) -> None:
    import platform

    # date 字段 (24h 审计 20260825): watchdog 日更批靠它做「当日未运行」
    # 校验; universe 批 run_universe 先写带 date 的心跳, 本公共尾随后
    # 覆盖同一路径文件 —— 不带 date 会把该校验抹死, 只剩 24h age 兜底
    # (晚一天才报)。统一在公共尾补上, 后写者不再抹掉 date。
    # member_guard (2026-09-15): 题材成员表自检异常经心跳桥给 watchdog
    # 告警; 只在确有发现时携带 (其余批次/无异常时不污染载荷)。
    extra: dict[str, Any] = {}
    # 只关联唯一派发调用，不能把身份字段当作质量或执行成功证明。
    from my_trader_pkg.env_utils import env_str_raw

    for identity_field in ("project_invocation_id", "project_task_id", "project_slot"):
        identity = env_str_raw("MT_" + identity_field.upper()).strip()
        if identity:
            extra[identity_field] = identity
    if result.stats.get("member_guard"):
        extra["member_guard"] = result.stats["member_guard"]
    if result.stats.get("member_guard_error"):
        extra["member_guard_error"] = result.stats["member_guard_error"]
    # 题材名册日更/休眠周报 (#11085): 两个新阶段的终态必须进心跳, 否则
    # 「名册停更/周报未产出」只能靠日志 grep。字段缺失不写, 老批心跳形状不变。
    for _theme_ops_key in ("theme_members_sync", "theme_dormant_report"):
        if result.stats.get(_theme_ops_key) is not None:
            extra[_theme_ops_key] = result.stats[_theme_ops_key]
    if result.stats.get("lhb_postmove_receipt"):
        extra["lhb_postmove_receipt"] = result.stats["lhb_postmove_receipt"]
    if result.stats.get("pool_seal"):
        extra["pool_seal"] = result.stats["pool_seal"]
    # embedding 可用性（2026-11-20 静默降级收口）：聚簇不可用时此前只有
    # stats.clustered=0，心跳无任何字段 ⇒ 「19 万文档 0 聚簇」可连续多日无人发现。
    # doc 管线在首次降级时写入 stats["embedder"]/["embedder_unavailable"]，这里经
    # 既有心跳通道透传（不另造健康账本）；字段缺失不写，老批心跳形状不变。
    for _embed_key in ("embedder", "embedder_unavailable", "clustered"):
        if result.stats.get(_embed_key) is not None:
            extra[_embed_key] = result.stats[_embed_key]
    # 批业务键写入侧留痕（SPEC §8.1；2026-09-30 R1）：唯一生成者产出，可审计、与启动时刻无关。
    extra.update(_batch_key_fields(batch, cfg.data_dir, today=today))
    if result.stats.get("run_kind") == "maintenance":
        extra.update(
            {
                key: result.stats[key]
                for key in (
                    "run_kind",
                    "source_id",
                    "requested_day",
                    "origin",
                    "coverage",
                    "coverage_receipt",
                    "expected_articles",
                    "dependency_version",
                    "fetcher_code_sha256",
                )
                if key in result.stats
            }
        )
    # 输入身份/行情收据透传（真实单池观察闭环 2026-10-15）：把白名单字段从
    # result.stats 透传进心跳（write_heartbeat 的 kw 原样并入载荷），使「这份扫描
    # 用了哪份固定日线 / 分钟线覆盖多少」可从心跳追溯（审计 G-A / S3-2 死胡同）。
    for _k in _HEARTBEAT_IDENTITY_STAT_KEYS:
        if _k in result.stats and result.stats[_k] is not None:
            extra[_k] = result.stats[_k]
    # 心跳与 CLI 退出码保持同一终态；异常批必须可由 watcher 直接识别为 rc=2，
    # 同时透传保留上一结论的 fail-closed 标记。
    extra["rc"] = 0 if result.ok and not result.degraded else 1 if result.ok else 2
    if result.stats.get("preserve_previous") is not None:
        extra["preserve_previous"] = bool(result.stats["preserve_previous"])
    if batch in ("ms_scan", "lt_scan", "mt_scan"):
        for key in (
            "pool_scan_output",
            "missing_file_dimensions",
            # MS-03 可选缺失维留痕 / MS-06 当日龙虎榜可得性 (只 ms_scan 产出)
            "optional_missing_dimensions",
            "lhb_available",
            "publication",
        ):
            if key in result.stats:
                extra[key] = result.stats[key]
    if batch == "snapshot_hot_rank":
        # B-02 步骤 3：人气榜快批的结果档与来源观测时刻须可从心跳直接读出。
        for key in (
            "today",
            "hot_rank_observed_at",
            "hot_rank_already_collected",
            "hot_rank_lock_busy",
        ):
            if key in result.stats:
                extra[key] = result.stats[key]
    # 批内自闸 skip 语义透传（2026-11-13 空跑事故，P0 可见性）：日期闸自退结果
    # 此前只留在 result.stats，心跳无 mode ⇒ watchdog 只认 mode=="skip" 的分支
    # 永不命中，空跑与「跑成功」不可分。只透传**显式提供**的键（缺失不写，老批
    # 心跳形状不变）：trading_day=False 表示非交易日正确自退（watchdog 不告警）；
    # trade_day=True + mode=skip 才是「交易日应跑却跳过」。
    for _skip_key in ("mode", "skip_reason", "trading_day"):
        if result.stats.get(_skip_key) is not None:
            extra[_skip_key] = result.stats[_skip_key]
    _elapsed_s = round(time.monotonic() - _PROC_STARTED_MONOTONIC, 3)
    stats = result.stats
    # 每次批运行生成独立 run_id；pack/provider/producer 身份由统一输入链透传。
    # 旧批次尚未接入 MarketInputPack 时保留 null，监控侧据此识别迁移状态。
    extra.setdefault(
        "run_id",
        f"{batch}-{os.getpid()}-{_PROC_STARTED_AT.replace(':', '').replace('-', '')}",
    )
    for _lineage_key in ("pack_id", "provider_instance_id", "producer_run_id"):
        extra.setdefault(_lineage_key, stats.get(_lineage_key))
    _append_elapsed_sample(
        cfg.data_dir,
        batch,
        _elapsed_s,
        result.ok,
        cold_start=bool(stats.get("cold_start", False)),
        high_load=bool(stats.get("high_load", False)),
        pressure=bool(stats.get("pressure", False)),
        max_replay=bool(stats.get("max_replay", False)),
        workload_digest=stats.get("workload_digest"),
        input_manifest_digest=stats.get("input_manifest_digest"),
        phase_timing=stats.get("phase_timing"),
    )
    write_heartbeat(
        batch,
        data_dir=cfg.data_dir,
        # 不传 ``date``（**锁定现状不变量**，非本轮修复）：``write_heartbeat`` 由
        # ``ts`` 派生 CN 运行日，业务日只经 extra 的 ``business_day`` 透传，手工
        # ``--date 过去`` 重跑才不会把历史业务日印到当日心跳上。基线一直如此，
        # 本条注释只为防止后来者改成 ``date=业务日``（那会让 watchdog 误报
        # 「当日未运行」并覆盖当日健康心跳）。显式传 date 的是 preopen 两处，
        # 不属本批。
        ts=_now_ts(),
        pid=os.getpid(),
        host=platform.node(),
        batch=batch,
        ok=result.ok,
        degraded=result.degraded,
        message=result.message[:500],
        source_health=result.stats.get("source_health", []),
        # timeout_s 的进程内观测样本：模块导入后到批尾，不含完整启动、退出和子进程树开销。
        # 该样本不等于 wrapper 全生命周期预算，不能据此自动批准候选超时。
        started_at=_PROC_STARTED_AT,
        elapsed_s=round(time.monotonic() - _PROC_STARTED_MONOTONIC, 3),
        **extra,
    )


def _market_input_evidence_from_pack(pack: Any, batch: str) -> dict[str, Any]:
    from my_trader_pkg.intel.market_data import market_input_evidence

    return market_input_evidence(pack, batch)


def _attach_market_input_stats(result: BatchResult, evidence: dict[str, Any]) -> None:
    """把行情输入血缘统一放入结果统计，供所有心跳出口透传。"""

    if not evidence:
        return
    result.stats["market_input_evidence"] = evidence
    result.stats["market_input"] = evidence
    inputs = evidence.get("inputs") or {}
    first_input = next((item for item in inputs.values() if isinstance(item, dict)), {})
    lineage = evidence.get("lineage") or {}
    values = {
        "pack_id": evidence.get("pack_id"),
        "provider_id": first_input.get("provider_id") or first_input.get("producer_id"),
        "source_kind": first_input.get("source_kind"),
        "producer_run_id": first_input.get("producer_run_id"),
        "quality_receipt_id": (
            first_input.get("quality_receipt_id")
            or next(iter(lineage.get("quality_receipt_ids") or []), None)
        ),
        "manifest_hash": (
            first_input.get("manifest_hash")
            or next(iter(lineage.get("manifest_hashes") or []), None)
        ),
        "business_day": evidence.get("business_day"),
        "as_of": evidence.get("as_of"),
        "cutoff_id": evidence.get("cutoff_id"),
    }
    for key, value in values.items():
        if result.stats.get(key) in (None, "") and value not in (None, ""):
            result.stats[key] = value


def _liquidity_note_of(stats: dict[str, Any]) -> str:
    """liquidity 回填的批心跳留痕段（**必须写明数据日期**）。

    2026-09-29 合并后独立审计的残余风险收口：``enrich_theme_members`` 取的是**最新一期
    universe 快照**的 ``adv_20d``（非交易日不会有新快照 ⇒ 用的是上一交易日数据），
    且默认 ``refresh=False`` 只给 ``liquidity IS NULL`` 的**新成分**补值、不动已有权重。
    留痕只写「回填 N 行」会让读者把「假日回填」误读成「用了当日数据」⇒ 本函数把
    **数据来源日**钉进可观测面（``stats['universe_date']`` 由 ``enrich_theme_members``
    返回；缺失时如实写「数据日期未知」，不编日期、不省略来源口径）。

    无回填（``filled`` 为 0/缺省）⇒ 返回空串（既有语义不变）。
    """
    filled = stats.get("filled", 0)
    if not filled:
        return ""
    day = str(stats.get("universe_date") or "").strip()
    if day:
        return f" · liquidity 回填 {filled} 行（取自 {day} adv_20d）"
    return f" · liquidity 回填 {filled} 行（数据日期未知）"


def _roster_note_of(stats: dict[str, Any]) -> str:
    """题材成员名册派生阶段的批心跳留痕段（#11085 设计性缺口）.

    - 跳过：写明稳定原因码（non_trading_day / snapshot_missing / retire_guard /
      non_current_date / research_backfill），不把「未执行」写成「零变更」；
    - 失败：写明 reason（快照缺失/退役闸），使 degraded 可归因；
    - 成功：新增/复活/退役三项计数 + 既有对数，便于核「名册是否真的在动」；
    - 概念快照恢复：缺失时的 sector_sync 恢复结果单列（成功/跳过/失败都可归因）。
    """
    if not stats:
        return ""
    note = ""
    recovery = stats.get("snapshot_recovery")
    if isinstance(recovery, dict):
        if recovery.get("ok") and not recovery.get("skipped"):
            note = (
                f" · 概念快照恢复({int(recovery.get('boards') or 0)} 板"
                f"/{int(recovery.get('rows') or 0)} 行)"
            )
        elif recovery.get("skipped") == "busy_lock":
            note = " · 概念快照恢复跳过(行情同步锁在跑)"
        else:
            note = (
                " · 概念快照恢复失败("
                f"{str(recovery.get('reason') or recovery.get('skipped') or 'unknown')[:80]})"
            )
    skipped = str(stats.get("skipped") or "")
    if stats.get("ok") is False:
        return (
            note + f" · 名册失败({skipped or 'stage_error'}: {str(stats.get('reason') or '')[:80]})"
        )
    if skipped:
        return note + f" · 名册跳过({skipped})"
    unmapped = len(stats.get("unmapped_auto_themes") or ())
    return note + (
        f" · 名册 +{int(stats.get('inserted', 0))} 新"
        f" / +{int(stats.get('revived', 0))} 复活"
        f" / -{int(stats.get('retired', 0))} 退役"
        f"（{int(stats.get('kept', 0))} 对已存在）"
        + (
            f" · 退役暂缓({stats['retire_gate']}: {int(stats.get('retire_suppressed', 0))} 行)"
            if stats.get("retire_gate")
            else ""
        )
        + (
            f" · 单题退役暂缓({int(stats.get('theme_retire_suppressed', 0))} 行"
            f"/{len(stats.get('theme_retire_suppressed_themes') or ())} 题)"
            if stats.get("theme_retire_suppressed")
            else ""
        )
        + (f" · {unmapped} 个题材无当日映射" if unmapped else "")
    )


def _sync_theme_roster_with_recovery(
    cfg: IntelConfig, day: date, *, today: date
) -> tuple[dict[str, Any], bool]:
    """当日题材名册派生；概念快照缺失时先走 sector_sync 恢复（2026-12-01 P1）.

    生产证据（2026-11-30 heartbeat/intensity.json）：当日 ``xtdata_sector`` 概念快照
    缺失（market_data_sync 未落库）→ 名册派发 ``skipped='snapshot_missing'`` →
    当日 chain_map 切片未落，强度批仍产出 100 行，只在 message 里带降级原因。

    本函数把「概念快照生成/恢复」前移到强度批自身：缺失时复用 ``sector_sync`` 的
    采集面补齐（与 market_data_sync 尾部**同一实现**、同一互斥锁与当日幂等闸），
    再重跑名册派生，使当日 chain 链条（概念快照 → 名册 → 切片）完整。

    返回 ``(roster_stats, chain_blocked)``。恢复后当日快照仍不存在 ⇒
    ``chain_blocked=True``，调用方必须显式阻断当日强度截面 —— 不得把缺链产物
    当作正常完成。恢复被 ``busy_lock`` 跳过时视为「另一实例正在采集」，不在
    此刻阻断（由重跑名册的最终结果决定）。
    """
    from my_trader_pkg.intel import sector_sync
    from my_trader_pkg.intel.theme_members_sync import run_theme_members_sync

    st = IntelStore(cfg.db_path)
    try:
        stats = run_theme_members_sync(st, biz_date=day, today=today)
        if stats.get("skipped") != "snapshot_missing":
            return stats, False
        try:
            recovery = sector_sync.run_sector_sync(st, cfg, day)
        except Exception as exc:  # 恢复失败不反噬批, 但必须留痕并可阻断
            logger.warning("题材概念快照恢复异常: %s", exc, exc_info=True)
            recovery = {
                "ok": False,
                "skipped": "recovery_error",
                "reason": f"{type(exc).__name__}: {exc}",
            }
        stats = run_theme_members_sync(st, biz_date=day, today=today)
        stats["snapshot_recovery"] = recovery
        chain_blocked = (
            stats.get("skipped") == "snapshot_missing" and recovery.get("skipped") != "busy_lock"
        )
        return stats, chain_blocked
    finally:
        st.close()


def _theme_chain_blocked_result(
    cfg: IntelConfig,
    roster_stats: dict[str, Any],
    day: date,
    today: date,
    heartbeat_day: date,
) -> BatchResult | None:
    """概念链缺失且 THS 已就绪时构造显式阻断结果（2026-12-01 P1）.

    上游 THS 就绪闸保持既有优先权：当日 THS 三源全空时返回 None，交由强度批自身
    返回 ``ths_board_rows_missing``（既有 fail-closed 契约与测试），本处不抢先改判。
    概念链阻断只在 THS 已就绪、仅「快照 → 名册 → 切片」链条缺失时生效。
    """
    from my_trader_pkg.intel.theme_intensity import ths_board_source_rows

    probe = IntelStore(cfg.db_path)
    try:
        ths_rows = ths_board_source_rows(probe, today)
    finally:
        probe.close()
    if not any(ths_rows.values()):
        return None
    recovery = roster_stats.get("snapshot_recovery") or {}
    reason = str(recovery.get("reason") or recovery.get("skipped") or "unknown")
    result = BatchResult(
        "intensity",
        ok=False,
        degraded=True,
        message=(
            "intensity 概念快照缺失, 阻断当日强度截面 (fail-closed, "
            f"blocked=theme_snapshot_missing): {day.isoformat()} "
            f"xtdata_sector 快照不存在且恢复失败({reason}) —— "
            "名册/chain_map 链条不完整, 不写缺链强度截面; "
            "待上游就绪后重跑本批即恢复"
        ),
        stats={
            "blocked": "theme_snapshot_missing",
            "theme_members_sync": roster_stats,
            "dates": [],
            "dates_n": 0,
            "rows_written": 0,
            "rows": 0,
            "ths_source_rows": ths_rows,
        },
    )
    _write_heartbeat(cfg, "intensity", result, today=heartbeat_day)
    logger.error("%s", result.message)
    return result


def _now_ts() -> _dt.datetime:
    from my_trader_pkg.common.tz_utils import CN_TZ

    return _dt.datetime.now(tz=CN_TZ)


def _now() -> str:
    # CN 本地时区对齐 store._now_iso (24h 审计 F6): exited_at/heartbeat 与
    # 同库其余时间戳混用两个时区会造成快照/审计歧义
    return _now_ts().isoformat(timespec="seconds")


def _attach_batch_file_log(tag: str, log_dir: Path | None = None) -> Path | None:
    """批级日志落盘 (2026-09-07): pythonw 隐藏运行无 stderr, afterclose 挂死
    7.8h 无日志可查 —— 根 logger 追加 logs/run_batch_<tag>_<YYYYMMDD>.log
    (a 模式, 同日多批共存). 目录不可写时静默降级返回 None, 不炸批.

    2026-09-18 幂等 (池序列超时定性 P0-3): 同 tag 同路径只挂 **一个** handler。
    旧版每次调用都新挂一个 —— 同进程重复调用会把每条日志写 N 份, 放大批日志。
    """
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT

    safe = "".join(c if (c.isalnum() or c in "_-") else "-" for c in tag) or "batch"
    root_dir = (
        log_dir
        if log_dir is not None
        else runtime_log_dir(root=Path(__file__).resolve().parents[2])
    )
    try:
        root_dir.mkdir(parents=True, exist_ok=True)
        path = root_dir / f"run_batch_{safe}_{_now_ts().date():%Y%m%d}.log"
        if str(path) in _BATCH_LOG_HANDLERS:
            return path  # 幂等: 已挂过同一路径, 不重复挂
        fh = logging.FileHandler(path, mode="a", encoding="utf-8")
        fh.setFormatter(BeijingFormatter(_INTEL_BATCH_LOG_FORMAT))
        logging.getLogger().addHandler(fh)
        _BATCH_LOG_HANDLERS[str(path)] = fh
        return path
    except Exception:
        logger.warning("批级日志落盘失败 (tag=%s), 降级为仅 stderr", safe)
    return None


def _detach_batch_file_log(path: Path | None = None) -> int:
    """摘除本模块挂到 root logger 的批日志 handler, 返回摘除数 (2026-09-18).

    为什么必需: handler 挂在 **root logger** 上, 短命批进程靠进程退出释放没问题,
    但**长驻进程 / pytest 会话**里只要真实调过一次批 ``main()``, 该进程**后续全部
    日志**都会被追加进批日志文件 —— 实证 ``run_batch_market_data_sync_20260915.log``
    **354MB**、``run_batch_pool_series_20260915.log`` **80MB**, 而两者批自身内容仅
    ~2.4KB / ~1.2KB (差额 99.999% 是 pytest 会话日志与单测临时路径)。
    旧版无任何摘除入口 ⇒ 该污染不可逆、只能靠人工删文件。

    ``path=None`` 摘除本模块挂过的全部; 传入路径则只摘该路径。幂等。
    """
    removed = 0
    root = logging.getLogger()
    targets = [str(path)] if path is not None else list(_BATCH_LOG_HANDLERS)
    for key in targets:
        fh = _BATCH_LOG_HANDLERS.pop(key, None)
        if fh is None:
            continue
        root.removeHandler(fh)
        fh.close()
        removed += 1
    return removed


def _run_census_batch(cfg: IntelConfig, *, data_dir: Path | None = None) -> BatchResult:
    """现役策略普查周批（CAS-1, 2026-09-18）—— **计算 + 落盘**。

    缺陷史（本函数存在的理由）：原分支只把 ``run_strategy_census()`` 的返回值拿去
    拼 message/stats, **从不落盘**；而全仓唯一写点在 ``scripts/run_strategy_census.py``
    —— 计划任务走的却是 ``run_batch --batch census``（见 ``intel_tasks/intel_census.bat``）
    ⇒ 周批每周跑、``LastTaskResult=0``、心跳 ok、日志正常完成，产物却停在 2026-08-26
    （实测三周，2026-09-18 由产出哨兵抓到）。读者 ``intel.promotion_feed`` 取目录里
    最新文件并视为有效 ⇒ **长期吃陈旧普查**。两侧判据都看不见，只有产出维度能抓。

    落盘走 ``strategy_lifecycle.write_strategy_census``（唯一写方，SB1-F3 原子写），
    两个入口共用，不再各自实现。
    """
    from my_trader_pkg.strategy_support.strategy_lifecycle import (
        run_strategy_census,
        write_strategy_census,
    )

    target = data_dir or cfg.data_dir
    census = run_strategy_census(target)
    artifact = write_strategy_census(target, census)
    return BatchResult(
        "census",
        ok=True,
        message=(
            f"策略普查 {census.get('strategies_n')} 策略, "
            f"观察名单 {len(census.get('observation_list') or [])} 条 "
            f"(只读不改 registry) → {artifact.name}"
        ),
        stats={
            "strategies": census.get("strategies_n"),
            "active": census.get("active_n"),
            "observation": len(census.get("observation_list") or []),
            "artifact": str(artifact),
        },
    )


def _validate_project_entry(
    market_schedule: dict[str, Any] | None = None, *, market_component: str | None = None
) -> bool:
    """项目动作在真实业务入口重验原槽；残缺身份不能伪装成人工调用。"""
    from my_trader_pkg.env_utils import env_str_raw

    identities = {
        key: env_str_raw("MT_PROJECT_" + key.upper()).strip()
        for key in ("invocation_id", "task_id", "slot")
    }
    if not any(identities.values()) and market_component is None:
        return True
    if not all(identities.values()):
        logger.error("项目派发身份残缺，拒绝业务入口")
        return False
    from sqlite3 import Error as SqliteError

    rejected = False
    try:
        from my_trader_pkg.common.project_schedule import validate_invocation_start
        from my_trader_pkg.common.tz_utils import now_cn

        now = now_cn()
        window = validate_invocation_start(
            identities["task_id"],
            identities["slot"],
            now,
            invocation_id=identities["invocation_id"],
        )
        if market_schedule is not None and market_component is not None:
            from my_trader_pkg.intel.market_data.phase_resume import (
                require_recorded_market_component_resume,
            )

            market_schedule.update(
                permit=require_recorded_market_component_resume(
                    market_component, **identities, observed_at=now, window=window
                ),
                invocation_id=identities["invocation_id"],
                execution_deadline=window.execution_deadline,
            )
        elif market_schedule is not None and identities["task_id"] in {
            "mynautilustrader_intel_market_data_sync",
            "mynautilustrader_intel_market_data_sync_retry",
        }:
            market_schedule.update(
                invocation_id=identities["invocation_id"],
                execution_deadline=window.execution_deadline,
            )
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, SqliteError) as exc:
        # 校验失败 = 本项目调用不可核；统一在函数出口拒绝，不在 except 内折叠返回值
        logger.error("项目动作实际业务启动被拒绝: %s", exc)
        rejected = True
    return not rejected


def run_afterclose_with_maintenance(
    cfg: IntelConfig,
    *,
    live: bool,
    skip_maintenance: bool,
    today: date | None = None,
) -> BatchResult:
    result = run_afterclose(cfg, live=live, today=today or _injected_business_day("afterclose"))
    _run_afterclose_maintenance(cfg, skip=skip_maintenance)
    return result


def _run_market_financial_component(schedule: dict[str, Any]) -> int:
    """财务专用终态不覆盖既有原行情批的监控心跳。"""
    from my_trader_pkg.intel.market_data_sync import run_market_financial_resume

    business_day = date.fromisoformat(schedule["permit"]["approved_daily"]["business_day"])
    cfg = IntelConfig.from_env()
    data = run_market_financial_resume(cfg, business_day, **schedule)
    batch = "market_data_sync_financial"
    result = BatchResult(batch, ok=data["ok"], message=data["message"], stats=data["stats"])
    _write_heartbeat(cfg, batch, result, today=business_day)
    logger.info("%s", result.message)
    return 0 if result.ok else 2


def _run_afterclose_maintenance(cfg: IntelConfig, *, skip: bool = False) -> None:
    """Optional storage maintenance, separate from research data production."""
    if skip:
        logger.info("afterclose storage maintenance explicitly skipped")
        return
    # R6-06（2026-09-21 第六轮缺口）：afterclose 批尾对六泳道决策权威库
    # intel.sqlite 做物理生命周期治理（备份 + integrity 巡检 + 可选 VACUUM）。
    # 此前该库无自动备份/巡检、不被 DatabaseMaintenance（只管 hx_state.db）覆盖。
    # fail-safe：治理异常不得改变批结果（旁路口径，与文件型 retention 一致）。
    try:
        from my_trader_pkg.intel.db_lifecycle import run_intel_db_lifecycle

        _db_lc = run_intel_db_lifecycle(cfg.db_path)
        logger.info(
            "[afterclose] intel.sqlite 生命周期: backup=%s integrity_ok=%s",
            _db_lc.get("backup"),
            (_db_lc.get("integrity") or {}).get("ok"),
        )
    except Exception:  # 生命周期治理失败不得掀翻批结果
        logger.warning("[afterclose] intel.sqlite 生命周期治理异常 (non-fatal)", exc_info=True)
    # 湖仓重设计 A3（D-6 接线）: 写侧日终治理 —— retention sweep +
    # hive 近期分区 compaction + Iceberg 快照过期; 写侧总开关
    # lakehouse.enabled（R-2: 只管写侧, 读侧不读它）; fail-safe 同上。
    try:
        from my_trader_pkg.lakehouse.compaction import run_daily_governance

        _gov = run_daily_governance()
        logger.info(
            "[afterclose] 湖仓治理: enabled=%s compaction=%s retention=%s",
            _gov.get("enabled"),
            _gov.get("compaction"),
            {
                k: v
                for k, v in (_gov.get("retention") or {}).items()
                if k in ("deleted", "planned", "skipped")
            },
        )
    except Exception:  # 治理异常不得掀翻批结果
        logger.warning("[afterclose] 湖仓治理异常 (non-fatal)", exc_info=True)


def _runtime_root_matches_task_env() -> bool:
    """H-4（2026-11-18）: 客户态运行根自证闸 —— 跨树执行一律拒绝（退出码 2）。

    客户态 bat 由 ``register_common.bat_head`` 下发 ``MT_TASK_RUNTIME_ROOT``；
    人工恢复/手工批若用另一棵树（常见：开发主树）执行客户态任务，本闸在任何业务
    写入前拒绝，避免错误版本代码读写生产状态。``MT_TASK_RUNTIME_ROOT`` 未设时
    直接放行 —— 开发态行为零变化。
    """
    matched = True
    try:
        assert_code_root_matches_runtime_env()
    except (RuntimeError, OSError, ValueError) as exc:
        logger.error("%s", exc)
        matched = False
    return matched


#: ``--backfill-day`` 的相对日词 (2026-11-20, 龙虎榜 15:45 后置补采 WO-31)。
#: 计划任务的 argv 是**静态**的 (清单/注册器/bat 三处同源), 而 ``--backfill-since``
#: 强制 ISO 日期 ⇒ 静态 argv 无法表达「今天」。复用 ``scripts/market_input_preflight.py``
#: 既有的 ``--business-day today-cn`` 词形, 不新造第二套相对日词汇。
_BACKFILL_DAY_TODAY = "today-cn"


def _resolve_backfill_day(value: str) -> date:
    """把 ``--backfill-day`` 归一成业务日: ``today-cn`` = 北京当日, 否则 ``YYYY-MM-DD``。

    业务日的**唯一生成者**是 ``source_registry.business_day`` (与批键/心跳同日历口径,
    含 ``MT_TEST_NOW_CN`` 等测试钩子), 此处不自行读机器钟; 显式日期只为人工复算方便,
    与 ``--backfill-since/--backfill-until`` 表达同一件事的单日形态 (不是第二套语义)。
    """
    if value in (_BACKFILL_DAY_TODAY, _BACKFILL_DAY_TODAY_HEAL):
        from my_trader_pkg.intel.source_registry import business_day

        return business_day()
    return date.fromisoformat(value)


#: ``--backfill-day`` 的自愈相对日词 (2026-11-27, LHB-R1)。``today-cn`` 语义不变
#: (只补北京当日); 本词 = 先按 ``today-cn`` 补当日, 剩余预算足够时再补近
#: ``_HEAL_LOOKBACK_TRADING_DAYS`` 个交易日 (不含当日) 中**最早 1 个**缺口日。
#: 反例 (11-24): afterclose 15:5x 早于东财发布而失败, 当晚 17:20 补采与次日
#: afterclose 因派发器停摆都未跑, 次日前一交易日腿只回看 1 天 ⇒ 当日龙虎榜永久缺失。
_BACKFILL_DAY_TODAY_HEAL = "today-cn-heal1"
_HEAL_LOOKBACK_TRADING_DAYS = 5
#: 与清单 ``timeout_s`` (600) 同值, 不含退出宽限 ``grace_s`` (宽限只留给收尾, 不能被
#: 自愈腿吃掉; 2026-12-03 #11682 审计返工); 改清单预算须同步本常量。
_HEAL_TOTAL_BUDGET_S = 600.0
#: 补一个真缺失日的耗时上界 (生产 11-26 新写入 165 条实测 408.6s, 逐只抓营业部席位)。
#: ``run_backfill`` 不可中途抢占, 故只在开始前判定: 当日腿用时 + 本上界 ≤ 总预算才补。
_HEAL_DAY_BUDGET_S = 450.0


def _lhb_heal_missing_day(store: Any, today: date) -> date | None:
    """近 N 个交易日 (不含当日) 中最早的龙虎榜缺口日; 无缺口返回 None。

    缺口 = 该日库内无 lhb 文档 **且** source_health 无任一 lhb ``ok=1`` 行。只看
    source_health 不够: 次日 afterclose 前一交易日腿补回的榜单记在次日名下 (11-25 实例)。
    """
    from my_trader_pkg.market.trading_session import previous_trading_day

    days: list[date] = []
    day = today
    for _ in range(_HEAL_LOOKBACK_TRADING_DAYS):
        day = previous_trading_day(day)
        days.append(day)
    for day in reversed(days):
        if store.lhb_rows(day):
            continue
        rows = store.source_health_for(day)
        if any(str(r.get("source_id")) == "lhb" and bool(r.get("ok")) for r in rows):
            continue
        return day
    return None


def _run_lhb_backfill_with_heal(
    cfg: IntelConfig,
    today: date,
    *,
    run_backfill: Any,
    store: Any,
    clock: Any = time.monotonic,
) -> BatchResult:
    """``today-cn-heal1``: 当日腿恒先跑; 预算够时至多再补 1 个最早缺口日。"""
    started = clock()
    result: BatchResult = run_backfill(cfg, "lhb", today, today)
    elapsed = clock() - started
    missing = _lhb_heal_missing_day(store, today)
    heal: dict[str, Any] = {
        "lookback_trading_days": _HEAL_LOOKBACK_TRADING_DAYS,
        "today_elapsed_s": round(elapsed, 1),
        "missing_day": missing.isoformat() if missing else "",
    }
    if missing is None:
        heal["status"] = "none_missing"
    elif elapsed + _HEAL_DAY_BUDGET_S > _HEAL_TOTAL_BUDGET_S:
        heal["status"] = "skipped_budget"
    else:
        healed: BatchResult = run_backfill(cfg, "lhb", missing, missing)
        heal["status"] = "ok" if healed.ok else "failed"
        heal["message"] = healed.message
        if not healed.ok:
            result.degraded = True
    result.stats["heal"] = heal
    result.message = f"{result.message}; 缺口自愈 {heal['status']}" + (
        f" ({heal['missing_day']})" if missing else ""
    )
    return result


#: 涨停池同型自愈 (冰川池审计 B-02, 2026-12-03 用户裁决 R14): ``today-cn-heal1`` 放开到
#: ``zt_pool``。与清单 zt_pool_refresh 的 ``timeout_s`` (300) 同值, 不含退出宽限
#: ``grace_s`` (与龙虎榜同口径, 2026-12-03 #11682 审计返工)。
_ZT_HEAL_TOTAL_BUDGET_S = 300.0
#: 单日涨停池回补只是一次接口调用 (无逐只明细), 取 120 秒上界。
_ZT_HEAL_DAY_BUDGET_S = 120.0
#: 支持 ``today-cn-heal1`` 的回补源。
_HEAL_SOURCES = ("lhb", "zt_pool")


def _zt_pool_heal_missing_day(store: Any, today: date) -> date | None:
    """近 N 个交易日 (不含当日) 中最早的涨停池缺口日; 可达深度外的日子不选。

    缺口口径与龙虎榜同: 库内无涨停池文档 **且** 无 zt_pool ``ok=1`` 健康行。
    ``stock_zt_pool_em`` 只回溯约 ``ZT_POOL_REACH_DAYS`` 自然日, 更早的日子回补必被拒,
    选它只会每轮必败并挡住深度内的缺口。
    """
    from my_trader_pkg.intel import fetchers_phase2 as fp
    from my_trader_pkg.intel.zt_pool_readiness import zt_pool_readiness_facts
    from my_trader_pkg.market.trading_session import previous_trading_day

    reach_start = today - timedelta(days=int(fp.ZT_POOL_REACH_DAYS))
    days: list[date] = []
    day = today
    for _ in range(_HEAL_LOOKBACK_TRADING_DAYS):
        day = previous_trading_day(day)
        days.append(day)
    for day in reversed(days):
        if day < reach_start:
            continue
        facts = zt_pool_readiness_facts(store, day)
        if facts["document_n"] or facts["ok_run_kinds"]:
            continue
        return day
    return None


def _run_zt_pool_backfill_with_heal(
    cfg: IntelConfig,
    today: date,
    *,
    run_backfill: Any,
    store: Any,
    clock: Any = time.monotonic,
) -> BatchResult:
    """涨停池 ``today-cn-heal1``: 当日腿 (已采则跳过) 后, 预算够时至多补 1 个最早缺口日。

    同日 15:50/16:05/16:20 三槽各自派发: 当日已有涨停池文档且有 ok=1 健康行时跳过当日腿,
    后续槽不重复抓取, 也不会以一次失败的回补行覆盖已成功的健康行; 16:05/16:20 以「已采
    即跳过」实现等效重试。17:20 是专用自愈槽: 同一入口, 当日已采时只做缺口补采。
    """
    from my_trader_pkg.intel.zt_pool_readiness import zt_pool_ready

    started = clock()
    # 「已采」与扫描批派发就绪同一判据 (B-02 步骤 4, 唯一实现见 zt_pool_readiness)。
    if zt_pool_ready(store, today):
        result = BatchResult(
            "zt_pool", ok=True, message=f"zt_pool {today} 已有涨停池文档与健康行, 当日腿跳过"
        )
        today_status = "already_collected"
    else:
        result = run_backfill(cfg, "zt_pool", today, today)
        today_status = "ok" if result.ok else "failed"
    elapsed = clock() - started
    missing = _zt_pool_heal_missing_day(store, today)
    heal: dict[str, Any] = {
        "lookback_trading_days": _HEAL_LOOKBACK_TRADING_DAYS,
        "today_elapsed_s": round(elapsed, 1),
        "missing_day": missing.isoformat() if missing else "",
    }
    if missing is None:
        heal["status"] = "none_missing"
    elif elapsed + _ZT_HEAL_DAY_BUDGET_S > _ZT_HEAL_TOTAL_BUDGET_S:
        heal["status"] = "skipped_budget"
    else:
        healed: BatchResult = run_backfill(cfg, "zt_pool", missing, missing)
        heal["status"] = "ok" if healed.ok else "failed"
        heal["message"] = healed.message
        if not healed.ok:
            result.degraded = True
    result.stats["today"] = today_status
    result.stats["heal"] = heal
    result.message = f"{result.message}; 缺口自愈 {heal['status']}" + (
        f" ({heal['missing_day']})" if missing else ""
    )
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 初级利好池批处理")
    # 人工维护走独立提前入口，不注册为正常周期批或计划任务。
    parser.add_argument("--batch", required=True, choices=_BATCHES + ("maintenance",))
    parser.add_argument("--market-component", choices=("financial",))
    parser.add_argument(
        "--live",
        action="store_true",
        help="真实抓取 (默认 fixture 离线; 亦可用 MT_KNOWLEDGE_LIVE=1)",
    )
    parser.add_argument("--data-dir", default="", help="覆盖数据目录 (默认 env MT_INTEL_DATA_DIR)")
    # 三泳道统一行情输入；旧 daily-market 参数只保留隐藏解析位，以便旧脚本得到
    # 明确拒绝，而不是误落入默认湖仓候选链。股票池泳道复用同一 SHA 字段校验。
    # 两个名字指同一物（入口统一）：三泳道与股票池泳道都收 --market-input-pack，
    # 三泳道把它**归一**到 args.market_input（下方闸），下游读取面零改动。
    parser.add_argument(
        "--market-input",
        default="",
        help="统一行情 MarketInputPack JSON（universe/st_scan/thermometer；等价 --market-input-pack）",
    )
    parser.add_argument(
        "--market-input-pack",
        default="",
        help=(
            "统一行情输入包 JSON（lt_scan/lt_core/mt_scan/ms_scan/bc_scan/bc_validate；"
            "universe/st_scan/thermometer 亦接受，等价 --market-input）"
        ),
    )
    parser.add_argument("--market-input-sha256", default="", help="MarketInputPack 规范化 SHA256")
    parser.add_argument(
        "--quality-root",
        default="",
        help="历史日质量原件根（只允许指向包自带 quality 目录；缺省读共享状态根）",
    )
    parser.add_argument("--theme-input", default="", help="题材强度不可变派生输入收据 JSON")
    parser.add_argument("--theme-input-sha256", default="", help="题材输入收据文件 SHA256")
    parser.add_argument("--daily-market-input", default="", help=argparse.SUPPRESS)
    parser.add_argument("--daily-market-sha256", default="", help=argparse.SUPPRESS)
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="intensity 批历史回补 (全部有数据的历史业务日; 幂等)",
    )
    parser.add_argument(
        "--maintenance-source", choices=("cctv", "margin", "margin_detail", "research"), default=""
    )
    parser.add_argument("--maintenance-day", default="", help="人工单源恢复日 YYYY-MM-DD")
    parser.add_argument("--maintenance-origin", default="", help="人工维护依据，不冒充计划任务")
    parser.add_argument("--maintenance-timeout", type=int, default=120, help="操作硬顶秒数，1～120")
    parser.add_argument("--backfill-source", default="", help="历史回补源 (source_id, §10)")
    parser.add_argument("--backfill-since", default="", help="回补起点 YYYY-MM-DD (L1/L2)")
    parser.add_argument("--backfill-until", default="", help="回补终点 YYYY-MM-DD (可选)")
    parser.add_argument(
        "--backfill-day",
        default="",
        help=(
            "单日窄回补日: today-cn (北京当日) 或 YYYY-MM-DD;"
            " 等价于 since=until=该日, 与 --backfill-since/--backfill-until 互斥;"
            " today-cn-heal1 (仅 lhb/zt_pool) = 当日后再补近 5 个交易日最早 1 个缺口日"
        ),
    )
    parser.add_argument(
        "--snapshot-source",
        choices=("hot_rank",),
        default="",
        help=(
            "当日截面源独立快批 (仅 --batch afterclose): hot_rank = 人气榜 15:50 快批,"
            " 当日已采即跳过; 心跳另写 snapshot_<源>.json, 不写 afterclose 心跳"
        ),
    )
    parser.add_argument(
        "--rebuild",
        action="store_true",
        help="强度批历史截面强制重算 (仅 --batch intensity; 绕过历史日防覆盖守卫, 见 theme_intensity)",
    )
    parser.add_argument("--reset-source", default="", help="人工复位红牌源 (source_id, §11.2)")
    parser.add_argument(
        "--date",
        default="",
        help=(
            "YYYYMMDD (universe/cohort/layer_validate/thermometer/intensity 可指定历史日; 默认今日)"
        ),
    )
    parser.add_argument(
        "--late-catchup",
        action="store_true",
        help="bc_research 受控迟到补跑：只补上一交易日，且必须同时给 --reason",
    )
    parser.add_argument(
        "--reason", default="", help="受控运行原因（--late-catchup / --force 必填，写入收据）"
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "bc_research 强制重研（必须同时给 --reason；每业务日至多 "
            f"{_BC_FORCE_DAILY_CAP} 次；仅无人工签时；旧报告归档、rev+1）"
        ),
    )
    parser.add_argument(
        "--strategy",
        default="",
        help="promotion_feed 批: 逗号分隔策略 ID 清单 (缺省 = registry 全量 pool-driven 候选)",
    )

    parser.add_argument(
        "--skip-maintenance",
        action="store_true",
        help="afterclose only: produce data without database/lakehouse maintenance",
    )
    parser.add_argument(
        "--publish-theme-source",
        action="store_true",
        help=(
            "afterclose only: 只补采当日 THS 截面并封存 theme.afterclose-<D>"
            "（幂等；仅同业务日 15:00 后；afterclose 批中断时的补发布入口）"
        ),
    )
    args = parser.parse_args(argv)
    # H-4（2026-11-18）: 客户态 bat 下发 MT_TASK_RUNTIME_ROOT，本进程实际代码根与之
    # 不符 ⇒ 人工恢复/手工批正用另一棵树执行客户态任务（2026-11-17 实证：开发主树
    # 代码加载了客户态任务状态）。在任何业务分支（含 maintenance / market-component）
    # 与 ``_load_dotenv`` 之前拒绝，退出码 2（批契约致命码）；未设变量时原行为不变。
    if not _runtime_root_matches_task_env():
        return 2
    if args.market_component:
        if (
            args.batch != "market_data_sync"
            or args.date
            or args.data_dir
            or any(
                (
                    args.backfill,
                    args.backfill_source,
                    args.reset_source,
                    args.skip_maintenance,
                )
            )
        ):
            parser.error("财务续办仅接受原登记的行情批入口与业务日")
        schedule: dict[str, Any] = {}
        if not _validate_project_entry(schedule, market_component=args.market_component):
            return 2
        return _run_market_financial_component(schedule)
    if args.skip_maintenance and args.batch != "afterclose":
        parser.error("--skip-maintenance is only valid for --batch afterclose")
    if args.publish_theme_source and args.batch != "afterclose":
        parser.error("--publish-theme-source is only valid for --batch afterclose")
    if args.publish_theme_source and (args.backfill or args.backfill_source or args.reset_source):
        parser.error("--publish-theme-source 不能与回补/复位参数同时使用")
    if not _validate_project_entry():
        return 2
    if bool(args.theme_input) != bool(args.theme_input_sha256):
        parser.error("--theme-input 与 --theme-input-sha256 必须同时提供")
    if (args.theme_input or args.theme_input_sha256) and args.batch != "intensity":
        parser.error("题材派生输入收据仅用于 intensity")
    if args.batch in _MARKET_INPUT_LANE_BATCHES:
        if args.daily_market_input or args.daily_market_sha256:
            parser.error(
                "universe/st_scan/thermometer 已停用 --daily-market-input，请改用 --market-input"
            )
        # P3（2026-11-19）: 三泳道此前只认 --market-input，生产者产出的 pack.json 名叫
        # market-input-pack ⇒ 操作者照抄股票池命令必被拒。别名在此归一（不改变既有语义）：
        # 同一输入给两份引用仍按歧义拒绝，下游继续只读 args.market_input。
        if args.market_input_pack:
            if args.market_input:
                parser.error(
                    "--market-input 与 --market-input-pack 等价，二选一提供（同时给出即歧义）"
                )
            args.market_input = args.market_input_pack
        if bool(args.market_input) != bool(args.market_input_sha256):
            parser.error("--market-input/--market-input-pack 与 --market-input-sha256 必须同时提供")
        # dev 环境允许从 lakehouse 日线状态目录自动绑定供给（见下方
        # daily_market_inputs_from_state 分支）；若不在此放行，那条 dev 自动绑定
        # 路径会被 parse 阶段永久挡死成死代码（2026-11 实测：dev 批全线 exit 2）。
        from my_trader_pkg.env_utils import env_str_raw

        _dev_auto_binding = env_str_raw("MT_ENV").strip() == "dev"
        if not args.market_input and not _dev_auto_binding:
            parser.error(
                "universe/st_scan/thermometer 必须显式提供 --market-input/--market-input-sha256"
                "（等价的 --market-input-pack/--market-input-sha256 亦可）"
            )
    elif args.batch in _MARKET_INPUT_PACK_BATCHES:
        if args.market_input:
            parser.error(
                f"{_MARKET_INPUT_PACK_NAMES} 使用 --market-input-pack，不使用 --market-input"
            )
        if not args.market_input_pack:
            parser.error(
                f"{_MARKET_INPUT_PACK_NAMES} 必须显式提供 --market-input-pack/--market-input-sha256"
            )
        if bool(args.market_input_pack) != bool(args.market_input_sha256):
            parser.error("--market-input-pack 与 --market-input-sha256 必须同时提供")
    elif args.market_input or args.market_input_pack or args.market_input_sha256:
        parser.error(
            f"统一行情输入只用于 universe/st_scan/thermometer 或 {_MARKET_INPUT_PACK_NAMES}"
        )
    if getattr(args, "quality_root", ""):
        # --quality-root 是回补专用入口：只允许显式 purpose=backfill 的历史包。
        # 当日生产路径固定用共享质量根，禁止借该参数另指质量来源绕开选择逻辑。
        declared_quality: dict[str, Any] = {}
        if args.market_input:
            try:
                raw_quality = json.loads(Path(args.market_input).read_text(encoding="utf-8"))
            except (OSError, ValueError):
                raw_quality = {}
            if isinstance(raw_quality, dict):
                declared_quality = raw_quality
        if (
            args.batch not in {"universe", "thermometer"}
            or declared_quality.get("purpose") != "backfill"
        ):
            parser.error(
                "--quality-root 仅用于 universe/thermometer 的 purpose=backfill 历史回补包；"
                "生产当日路径固定使用共享质量根"
            )
    if (
        args.daily_market_input or args.daily_market_sha256
    ) and args.batch not in _MARKET_INPUT_LANE_BATCHES:
        parser.error("旧固定日线输入仅可用于迁移拒绝提示")

    # P1 修复 (24h 审计 20260908): pythonw 无控制台批进程 std 流守卫 —— intel 批
    # 唯一入口 (intel_tasks/*.bat 均经 pythonw -m ...run_batch), akshare 系 tqdm
    # 写 None stdout 崩溃被各 fetcher except 吞掉 → cctv/irm/lhb/jgdy 等源静默
    # 零落库数周 (09-07 单批崩溃 13253+ 次实证)。#4834 只护住 ths_fetch._call,
    # 本接线覆盖进程内全部 fetcher (进程级, 幂等, 有控制台零介入)。
    from my_trader_pkg.intel.headless_stdio import ensure_headless_stdio

    ensure_headless_stdio()

    if args.batch == "maintenance":
        if not (
            args.maintenance_source
            and args.maintenance_day
            and args.maintenance_origin.strip()
            and args.data_dir
            and args.live
        ):
            parser.error("maintenance 须显式 source/day/origin/data-dir/--live")
        if any(
            (
                args.backfill,
                args.backfill_source,
                args.backfill_since,
                args.backfill_until,
                args.backfill_day,
                args.reset_source,
                args.date,
                args.rebuild,
                args.strategy,
            )
        ):
            parser.error("maintenance 不可混用整批、回补、复位或池参数")
        if not 1 <= args.maintenance_timeout <= 120:
            parser.error("maintenance-timeout 须为 1～120 秒操作硬顶")
        from my_trader_pkg.intel.source_recovery import maintenance_main

        return maintenance_main(args)
    if any((args.maintenance_source, args.maintenance_day, args.maintenance_origin)):
        parser.error("maintenance 参数仅用于 --batch maintenance")

    if args.backfill and args.date:
        parser.error("--backfill 与 --date 互斥 (全历史研究回补 vs 生产补算单日)")
    # WO-31 (2026-11-20): --backfill-day 是 --backfill-source 的**单日形态** (静态 argv
    # 表达「今天」的唯一途径)。与区间参数互斥、且不得脱离回补源单独出现 —— 否则它
    # 会被静默忽略, 计划任务看着「配了日期」实则什么都没约束。
    if args.backfill_day:
        if not args.backfill_source:
            parser.error("--backfill-day 仅用于 --backfill-source 单日窄回补")
        if args.backfill_since or args.backfill_until:
            parser.error("--backfill-day 与 --backfill-since/--backfill-until 互斥 (单日 vs 区间)")
    # B-02 步骤 3 (2026-12-04): 截面快批只采当日一个源, 不得与整批/回补/复位/历史日混用。
    if args.snapshot_source and (
        args.batch != "afterclose"
        or any(
            (
                args.backfill,
                args.backfill_source,
                args.reset_source,
                args.date,
                args.publish_theme_source,
                args.skip_maintenance,
            )
        )
    ):
        parser.error("--snapshot-source 仅随 --batch afterclose 单独使用 (当日截面快批)")
    if args.rebuild and args.batch != "intensity":
        parser.error("--rebuild 仅服务 intensity 批 (历史截面重算, 见 theme_intensity)")
    if args.reason and not (args.late_catchup or args.force):
        parser.error("--reason 仅随 --late-catchup 或 --force 使用")
    if args.force and args.batch != "bc_research":
        parser.error("--force 仅服务 bc_research（强制重研）")
    if args.force and not args.reason.strip():
        parser.error("--force 必须同时给 --reason（强制重研理由写入收据）")

    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    if args.batch:
        # pythonw 无 stderr, 批级日志须落盘才可追溯 (2026-09-07 挂死无日志防复发)
        _attach_batch_file_log(args.batch)
    # PYTHONUTF8 是**进程级口径覆盖**, 权威入口 = env_utils.scoped_env
    # (.trae/rules/authority_sources.md §环境变量)。原写法 os.environ.setdefault
    # 只在缺失时写入却**永不还原**: 测试/宿主在 pytest 长驻进程内直调 main()
    # (如 tests/test_intel_phase0_sources.py::test_main_direct_script_bootstrap)
    # 会把 UTF-8 模式永久留在宿主 env, 而宿主解释器启动早于本行、locale 仍是
    # cp936 ⇒ 后续 subprocess.run(..., text=True) 由父进程按 GBK 解子进程
    # UTF-8 输出 ⇒ reader 线程 UnicodeDecodeError ⇒ result.stderr=None
    # (2026-09-30 S16 定位: pytest-5p 分片顺序/批量态假红的触发源; 同源登记见
    # tests/test_launcher_runtime_data_env_r10.py:239)。
    with scoped_env("PYTHONUTF8", "1"):
        _prepare_network_env()
        _load_dotenv()
        if args.data_dir:
            # 进程级 env 覆盖只对本次 main 生效, 退出即还原 (env_utils 权威源)
            # —— 防 --data-dir 直跑 (测试/宿主进程) 污染 MT_INTEL_DATA_DIR,
            # 影响后续 IntelConfig.from_env 与 watchdog/auction_worker 等
            # env 感知读 (2026-08-21 审计交互面).
            with scoped_env("MT_INTEL_DATA_DIR", args.data_dir):
                return _run_main_with_cfg(args)
        return _run_main_with_cfg(args)


def _log_startup_stage(label: str, t0: float | None = None) -> float:
    """启动阶段耗时埋点 (2026-09-19, preopen 零日志静默期防复发).

    背景: 2026-09-17 preopen 在 ``_load_dotenv()`` 与首个外部 HTTP 之间出现
    **84 分 55 秒零日志空白** (``logs/run_batch_preopen_20260917.log`` 只剩首末两行),
    09-18 同位置 4 分 21 秒, 09-16 仅数秒 —— 同一代码路径耗时差 20 倍,
    却**无法区分「慢」与「进程被挂起/挂死」**, 判活与排障双双失明 (S3 同族)。
    实测 (2026-09-19) 该段静态代码仅 ~2s (config/store/chain_map/llm 1.68s +
    gov 前置 import 0.27s), 且 HTTP 超时 12s ⇒ 84 分钟**不符合任何代码路径**,
    更可能是系统级挂起 (休眠 / CPU 饥饿 / IO 阻塞); 恰恰因此**必须靠埋点分段** ——
    下次再出现空白, 相邻两条 ``[startup]`` 即可锁定步骤与耗时。

    每段一行; ``t0`` 传入时额外打印本段耗时。返回本段时刻以便链式复用。
    """
    now = time.perf_counter()
    if t0 is None:
        logger.info("[startup] %s", label)
    else:
        logger.info("[startup] %s 完成 (%.2fs)", label, now - t0)
    return now


def _resolve_market_input_lane(
    args: argparse.Namespace,
    batch: str,
    *,
    now: _dt.datetime,
    expected_business_day: date | str | None = None,
    expected_cutoff_id: str | None = None,
) -> Any:
    """读取三泳道统一输入包并验证行情生产者证据。

    各泳道只消费自己声明的显式 adapter；不能把 pack 引用路径冒充
    ``daily_market``，也不能偷偷回退到 xtquant/湖仓候选链。
    """

    from my_trader_pkg.intel.market_data import (
        MarketInputError,
        resolve_lane_input,
        validate_production_input_source,
    )
    from my_trader_pkg.intel.market_data.input_compat import resolve_market_input_reference

    reference = resolve_market_input_reference(
        market_input=getattr(args, "market_input", ""),
        market_input_sha256=getattr(args, "market_input_sha256", ""),
        daily_market_input=getattr(args, "daily_market_input", ""),
        daily_market_sha256=getattr(args, "daily_market_sha256", ""),
        allow_legacy=False,
    )
    if reference is None:
        raise MarketInputError(f"{batch} 缺少统一行情输入引用")
    resolution = resolve_lane_input(
        reference.path,
        batch,
        expected_sha256=reference.sha256,
        verify_references=True,
        now=now,
        expected_business_day=expected_business_day,
        expected_cutoff_id=expected_cutoff_id,
    )
    resolved_pack = getattr(resolution, "pack", None)
    resolved_payload = getattr(resolved_pack, "payload", {})
    for dataset in resolution.required:
        item = resolution.input_item(dataset)
        if resolved_pack is None:
            provider = str(item.get("provider_id") or "").strip().lower()
            source = str(item.get("source_kind") or "").strip().lower()
            if (provider, source) != ("miniquote_xtdata_history", "miniquote_xtdata_history"):
                raise MarketInputError(f"{batch} 输入 {dataset} 必须使用 MiniQMT/xtdata provider")
            continue
        # 类型由已验证 pack 的分区判定；ArtifactRef 的真实 producer_root
        # 已在批次共用强闸复核，不补造 dataset 的 provider_id/fill_data。
        if dataset in resolved_payload.get("artifacts", {}):
            continue
        # pack 强闸已核实际主备及来源血缘；这里只复核 dataset profile，
        # 不把物理 artifact_store 标签重新分类成 dataset。
        try:
            validate_production_input_source(item, dataset=dataset in resolved_payload["datasets"])
        except Exception as exc:
            raise MarketInputError(
                f"{batch} 输入 {dataset} 必须使用 MiniQMT/xtdata 历史 provider: {exc}"
            ) from exc
    production = resolved_payload.get("purpose") == "production"
    if production or _quality_receipt_required_for_live(bool(getattr(args, "live", False))):
        _validate_market_input_pack_for_batch(
            resolved_pack, batch, require_quality_receipt=True, now=now
        )
    return resolution


def _batch_exception_payload(batch: str, exc: Exception) -> dict[str, Any]:
    logger.exception("%s 异常", batch)
    return {
        "ok": False,
        "degraded": True,
        "message": f"{batch} 异常 (保留旧结论不撤回): {exc!r}",
        "stats": {"error": repr(exc)[:500], "preserve_previous": True, "executable_set": []},
    }


def _blocked_market_input_result(
    cfg: IntelConfig,
    batch: str,
    *,
    today: date,
    message: str,
    stats: dict[str, Any] | None = None,
) -> int:
    """统一写入 BLOCKED 心跳并保留旧池，返回致命退出码。"""

    blocked_stats = {
        "blocked": True,
        "preserve_previous": True,
        "executable_set": [],
        **(stats or {}),
    }
    # 即便调用方带入错误的候选集合，预检失败也必须保持空集合。
    blocked_stats["executable_set"] = []
    blocked_stats["preserve_previous"] = True
    result = BatchResult(
        batch,
        ok=False,
        degraded=False,
        message=f"BLOCKED: {message}",
        stats=blocked_stats,
    )
    _write_heartbeat(cfg, batch, result, today=today)
    logger.error("%s", result.message)
    return 2


def _backfill_historical_date(pack: Any, day: date | None) -> date | None:
    """``purpose=backfill`` 包 → 该批显式历史日；生产当日包一律 ``None``。

    历史日只能由包身份触发（不得凭 ``--date`` 把生产包当历史包），故这里以
    ``payload.purpose`` 为唯一判据；``day`` 缺省（未给 ``--date``）时返回 ``None``，
    由包合同自己 fail-closed（缺显式历史日）。
    """
    payload = getattr(pack, "payload", None)
    if isinstance(payload, dict) and payload.get("purpose") == "backfill":
        return day
    return None


def _validate_market_input_pack_for_batch(
    pack: Any,
    batch: str,
    *,
    require_quality_receipt: bool,
    now: _dt.datetime | None = None,
    historical_date: date | None = None,
) -> dict[str, Any]:
    """在 run_batch 边界统一校验 pack 与真实质量收据。

    泳道内部仍可做业务字段校验；这里负责把所有 pack 批次先钉到同一
    ``MarketInputPack.validate_for_batch`` 合同。真实 live 批次还必须重新读取
    ``QualityRunStore`` 收据，离线 fixture 不伪造质量收据。

    ``historical_date`` 只对 ``purpose=backfill`` 包由入口显式下传（历史日语义）；
    缺省 ``None`` 时**不向**校验器传该关键字，生产当日调用面逐字不变。
    """

    validator = getattr(pack, "validate_for_batch", None)
    if not callable(validator):
        raise ValueError("对象不是可按 batch 校验的 MarketInputPack")
    kwargs: dict[str, Any] = {"verify_references": True}
    if historical_date is not None:
        kwargs["historical_date"] = historical_date
    payload = validator(batch, **kwargs)
    if not isinstance(payload, dict):
        raise ValueError("MarketInputPack.validate_for_batch 未返回对象")
    if require_quality_receipt and payload.get("purpose") != "production":
        raise ValueError("live 批次只接受 purpose=production 的行情包")
    from my_trader_pkg.intel.market_data.provider import validate_production_input_source
    from my_trader_pkg.intel.market_data.registry import get_batch_requirement

    for name in get_batch_requirement(batch).required:
        is_dataset = name in payload["datasets"]
        item = payload["datasets"][name] if is_dataset else payload["artifacts"][name]
        validate_production_input_source(item, dataset=is_dataset)
    if require_quality_receipt or payload.get("purpose") == "production":
        quality_validator = getattr(pack, "validate_quality_for_batch", None)
        if not callable(quality_validator):
            raise ValueError("live pack 缺少 QualityRunStore 质量收据校验入口")
        from my_trader_pkg.env_utils import env_str_raw

        state_root = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
        store = _market_input_quality_store()
        quality_validator(
            batch,
            quality_store=store,
            verify_references=True,
            daily_snapshot_cadence=bool(state_root),
            now=now,
            allow_warnings=False,
        )
    return payload


def _market_input_quality_store() -> Any:
    """行情及题材派生输入共用已裁决的真实质量原件根。"""
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.market.data_quality import QualityRunStore

    state_root = env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip()
    if state_root and not Path(state_root).is_absolute():
        raise ValueError("MT_LAKEHOUSE_DAILY_STATE_DIR 必须显式指定绝对目录")
    return QualityRunStore(
        Path(state_root).resolve() / "market-input-quality" if state_root else None
    )


def _publish_theme_source_completion(
    cfg: IntelConfig,
    store: IntelStore,
    source: str,
    business_day: date,
    started_at: _dt.datetime,
    collected: dict[str, list[Any]],
    *,
    upstream_quality: Any = None,
    source_cutoff_day: date | None = None,
) -> dict[str, Any]:
    """封存真实完成来源；派生证据失败留红，不改变原采集批结论。

    无任何派发身份的人工补跑以 manual 身份发布（UP-06），强度契约降级接受；
    派发身份残缺或被拒仍 BLOCKED，不得退化成人工发布。
    """
    from my_trader_pkg.intel.theme_input_contract import (
        manual_producer_run_id,
        publish_theme_source,
    )
    from my_trader_pkg.env_utils import env_str_raw

    identity = tuple(
        env_str_raw(key, "").strip()
        for key in ("MT_PROJECT_INVOCATION_ID", "MT_PROJECT_TASK_ID", "MT_PROJECT_SLOT")
    )
    if not any(identity):
        if not env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR", "").strip():
            return {"status": "BLOCKED", "reason": "manual_source_quality_root_missing"}
        producer_run_id, producer_kind = manual_producer_run_id(), "manual"
    elif not all(identity):
        return {"status": "BLOCKED", "reason": "registered_source_invocation_missing"}
    elif not _validate_project_entry():
        return {"status": "BLOCKED", "reason": "registered_source_invocation_rejected"}
    else:
        producer_run_id, producer_kind = identity[0], "scheduled"
    try:
        receipt = publish_theme_source(
            cfg.data_dir / "theme-inputs",
            source=source,
            store=store,
            business_day=business_day,
            producer_run_id=producer_run_id,
            started_at=started_at,
            completed_at=_now_ts(),
            collected=collected,
            quality_store=_market_input_quality_store(),
            upstream_quality=upstream_quality,
            source_cutoff_day=source_cutoff_day,
        )
        return {"status": "PASS", "receipt": receipt, "producer_kind": producer_kind}
    except Exception as exc:
        logger.warning("题材来源 %s 未发布: %s", source, exc)
        return {"status": "BLOCKED", "reason": str(exc)}


def _published_theme_afterclose(cfg: IntelConfig, day: date) -> dict[str, Any] | None:
    """已通过不可变收据字节校验的当日 ``theme.afterclose`` 发布引用。

    缺失、指针不可解析或收据 SHA256 不符一律返回 ``None``（视为未发布，允许重新发布
    覆盖指针）；本函数只读，不修改任何发布物。
    """
    from my_trader_pkg.intel.theme_input_contract import (
        read_theme_publication,
        theme_publication_path,
    )

    root = cfg.data_dir / "theme-inputs"
    path = theme_publication_path(root, artifact_type="theme.afterclose", business_day=day)
    if not path.is_file():
        return None
    try:
        return read_theme_publication(root, artifact_type="theme.afterclose", business_day=day)
    except (OSError, ValueError, KeyError, TypeError):
        return None


def run_theme_source(
    cfg: IntelConfig,
    *,
    today: date | None = None,
    store: IntelStore | None = None,
    live: bool = True,
) -> BatchResult:
    """题材来源补发布：只采当日 THS 截面并封存 ``theme.afterclose-<D>``。

    2026-11-30 现场（ST-N06 方案 C）：afterclose 主批把题材来源封存放在**批尾**，
    15:45 那轮在 phase2 源采集段被宿主重启中断（批日志停在 15:51:31，终态心跳缺失），
    既没采 THS 也没到封存点 ⇒ ``theme-inputs/published`` 缺 ``theme.afterclose-20261130``，
    ``_intensity_readiness`` 一直 waiting、intensity 整条链等下一交易日。

    本入口只做两件事：``_collect_ths`` 采当日 THS 截面落库 + 走与 afterclose 批尾
    **同一个** ``publish_theme_source`` 合同封存；不跑公告/LLM/池封存/维护，也不放宽
    任何来源判据。幂等：当日已有可验证发布时直接跳过，不重复采集。

    安全性（不伪造历史）：只接受**北京当日**且当前已过 15:00 的交易日；跨业务日/盘前/
    非交易日调用在采集**之前**拒绝 —— THS 无日期参数只返回当前截面，跨日或盘前盖章
    即伪造 PIT（与 ``_window`` 的「同业务日 15:00 后」口径同源）。
    """
    now = _now_ts()
    day = today or _cn_today()
    if day != now.date():
        return BatchResult(
            "theme_source",
            ok=False,
            message=(
                f"题材来源补发布拒收跨业务日: 目标 {day.isoformat()} ≠ 北京当日 "
                f"{now.date().isoformat()}（THS 无日期参数只给当前截面，跨日盖章即伪造 PIT）"
            ),
        )
    if now.time() < _dt.time(15, 0):
        return BatchResult(
            "theme_source",
            ok=False,
            message=(
                f"题材来源补发布仅在收盘后执行: 当前 {now.isoformat()} 早于同日 15:00 "
                "（盘前截面不能冒充盘后来源）"
            ),
        )
    from my_trader_pkg.market.trading_session import is_trading_day

    if not is_trading_day(day):
        return BatchResult(
            "theme_source",
            ok=False,
            message=(
                f"题材来源补发布拒收非交易日 {day.isoformat()}: 非交易日无当日截面，"
                "盖章即伪造 PIT（trading_session.is_trading_day）"
            ),
        )
    cfg.ensure_dirs()
    published = _published_theme_afterclose(cfg, day)
    if published is not None:
        return BatchResult(
            "theme_source",
            ok=True,
            message=f"题材来源 theme.afterclose-{day:%Y%m%d} 已发布且可验证, 幂等跳过",
            stats={
                "theme_source": {
                    "status": "PASS",
                    "skipped": "already_published",
                    "receipt": published.get("receipt"),
                }
            },
        )
    if not live:
        return BatchResult(
            "theme_source",
            ok=False,
            message="题材来源补发布需要 live 采集 (离线不伪造当日 THS 截面)",
        )
    own_store = store is None
    st = store or IntelStore(cfg.db_path)
    try:
        collector_stats: dict[str, Any] = {}
        collected: dict[str, list[Any]] = {}
        ths_degraded = _collect_ths(st, day, collector_stats, collected=collected)
        published = _publish_theme_source_completion(cfg, st, "afterclose", day, now, collected)
        ok = published.get("status") == "PASS"
        detail = published.get("reason") or ""
        return BatchResult(
            "theme_source",
            ok=ok,
            degraded=ok and ths_degraded,
            message=(
                f"题材来源 theme.afterclose-{day:%Y%m%d} 补发布: {published.get('status')}"
                f"{' ' + detail if detail else ''}"
            ),
            stats={"theme_source": published, "collector": collector_stats},
        )
    finally:
        if own_store:
            st.close()


def _theme_input_arguments(args: argparse.Namespace) -> dict[str, Any]:
    """显式固定收据字节；实际 SQLite/质量复验由强度消费端完成。"""
    from my_trader_pkg.env_utils import env_str_raw
    from my_trader_pkg.intel.theme_input_contract import read_fixed_theme_receipt

    target = str(getattr(args, "theme_input", "") or "")
    digest = str(getattr(args, "theme_input_sha256", "") or "")
    if not target and not digest:
        if any(
            env_str_raw(key)
            for key in ("MT_PROJECT_INVOCATION_ID", "MT_PROJECT_TASK_ID", "MT_PROJECT_SLOT")
        ):
            raise ValueError("计划 intensity 必须显式提供已发布题材输入收据")
        return {}
    if not target or not digest:
        raise ValueError("题材输入收据路径或 SHA256 不一致")
    receipt = read_fixed_theme_receipt(Path(target), digest.lower())
    return {"theme_input_receipt": receipt, "theme_quality_store": _market_input_quality_store()}


def _quality_receipt_required_for_live(cli_live: bool) -> bool:
    """统一 CLI 与 ``MT_KNOWLEDGE_LIVE`` 的真实质量收据门控。"""

    if cli_live:
        return True
    from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

    return bool(live_mode_enabled())


#: 跨业务日（业务日 D 的槽在 D+1 09:15 前）可由带原槽认领的批复重跑的安全批。
#: 独立审计 M-1：market_data_sync 跨日语义未逐一核验（1m 全市场下载可达 26–39 分钟，
#: 08:00 窗口内容易越过 09:15），暂不入跨日白名单；当日补跑不受影响。
_CROSS_DAY_SCHEDULED_BATCHES = frozenset(
    {
        "afterclose",
        "thermometer",
        "ms_scan",
        "st_scan",
        "bc_scan",
        "market_state",
        "pool_series",
    }
)


def _injected_business_day(batch: str) -> date | None:
    """runner 注入的跨日业务日（早于北京今日且在白名单批内）；否则 None。"""

    from my_trader_pkg.env_utils import env_str_raw

    raw = env_str_raw("MT_PROJECT_BUSINESS_DAY", "").strip()
    if not raw:
        return None
    try:
        day: date | None = date.fromisoformat(raw)
    except ValueError:
        logger.warning("MT_PROJECT_BUSINESS_DAY 非法，忽略跨日重跑: %r", raw)
        day = None
    if day is None:
        return None
    from my_trader_pkg.intel.source_registry import business_day

    if day >= business_day():
        return None
    if batch not in _CROSS_DAY_SCHEDULED_BATCHES:
        logger.warning("批 %s 不支持跨日重写，忽略业务日 %s", batch, day)
        return None
    return day


def _scheduled_cross_day(args: argparse.Namespace) -> date | None:
    """runner 注入的业务日早于北京今日且未显式 --date 时，返回该业务日。"""
    if args.date:
        return None
    return _injected_business_day(str(args.batch))


def _run_main_with_cfg(args: argparse.Namespace) -> int:
    cross_day = _scheduled_cross_day(args)
    if cross_day is not None:
        args.date = f"{cross_day:%Y%m%d}"
        logger.info("跨日批复重跑：业务日 %s（原 slot 认领）", cross_day)
    # 程序化直调（脚本/测试/未来入口）同受跨树闸约束；main 已先拦一次，这里保证
    # 业务写入前再核（幂等、只读 env）。
    if not _runtime_root_matches_task_env():
        return 2
    if not _validate_project_entry():
        return 2
    cfg = IntelConfig.from_env()
    from my_trader_pkg.env_utils import env_str_raw

    if args.batch == "pool_series":
        cfg = _pool_series_startup_cfg(cfg)
    cfg.ensure_dirs()
    _log_startup_stage(f"配置就绪 (data_dir={cfg.data_dir})")
    # 安装路径含中文时 xtdatacenter 读不了连接配置，直连 xtdata 的批次一律
    # 「无法连接xtquant服务」(2026-11-19 对照实验实证)；入口修补一次，全进程生效。
    pack_batch = args.batch
    if not (pack_batch in _MARKET_INPUT_PACK_BATCHES and args.market_input_pack):
        from my_trader_pkg.adapters.xtquant import ensure_xtdata_ini

        ensure_xtdata_ini()

    if args.batch in _MARKET_INPUT_LANE_BATCHES and getattr(args, "market_input", False):
        # 这里只分派用途；独立回补入口会重新验外部 SHA、原件、日期与质量。
        # 在交易日跳过/生产心跳之前分派，失败也不得污染当前生产状态。
        try:
            declared_input = json.loads(Path(args.market_input).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            declared_input = {}
        if isinstance(declared_input, dict) and declared_input.get("purpose") == "backfill":
            from my_trader_pkg.intel.market_data.universe_backfill import consume_universe_backfill

            return consume_universe_backfill(cfg, args)

    # R2-B1: CLI 日期参数入口级校验 (7 处 strptime/fromisoformat 此前全在
    # try 外) —— 裸冒 ValueError 会让 pythonw 无 stderr 落 traceback、退出码
    # 缺省 1 (哨兵误判「源降级」)、心跳缺失; 与 intensity 批 R12 收口同契约
    bad_param = ""
    if args.date:
        try:
            _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ)
        except ValueError:
            bad_param = f"--date {args.date} (须 YYYYMMDD)"
    for _flag in ("backfill_since", "backfill_until"):
        _val = getattr(args, _flag, None)
        if _val and not bad_param:
            try:
                date.fromisoformat(_val)
            except ValueError:
                bad_param = f"--{_flag.replace('_', '-')} {_val} (须 YYYY-MM-DD)"
    # WO-31: --backfill-day 接受相对日词 today-cn 或显式 YYYY-MM-DD; 非法值同属
    # 参数格式错 (rc=2 + 心跳), 不得留到业务分支里裸抛 ValueError。
    _day_alias = getattr(args, "backfill_day", None)
    if (
        _day_alias == _BACKFILL_DAY_TODAY_HEAL
        and getattr(args, "backfill_source", "") not in _HEAL_SOURCES
    ):
        bad_param = f"--backfill-day {_day_alias} (仅用于 --backfill-source lhb/zt_pool)"
    elif (
        _day_alias
        and not bad_param
        and _day_alias
        not in (
            _BACKFILL_DAY_TODAY,
            _BACKFILL_DAY_TODAY_HEAL,
        )
    ):
        try:
            date.fromisoformat(_day_alias)
        except ValueError:
            bad_param = f"--backfill-day {_day_alias} (须 today-cn 或 YYYY-MM-DD)"
    if bad_param:
        result = BatchResult(args.batch, ok=False, message=f"参数格式拒绝: {bad_param}")
        _write_heartbeat(cfg, args.batch, result)
        logger.error("%s", result.message)
        return 2

    from my_trader_pkg.intel.source_registry import business_day

    # 批开始时确定运行键日期，完成跨午夜不得改标；mt 默认产物日仍由其自身数据口径决定。
    heartbeat_today = business_day(
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else None
    )

    # ---- M-2（2026-11-19）历史 --date 单点 fail-closed 闸 ----
    # 生产语义批（_HISTORICAL_DATE_REJECTED_BATCHES）拿到**严格早于北京今日**的显式
    # --date 时，在写任何池文件/准入账本前拒绝：它们按该日写的是生产规范产物，而 C14
    # 只剔 *.historical.json 与 historical_backfill=true ⇒ 用 run_batch 补历史会被算成
    # 观测日（虚计 C14）。历史回补导向既有显式入口。
    # universe 同属此闸但理由另一条：跨日闸只对「未显式 --date」生效，历史 --date 会
    # 短路它 ⇒ 普通 universe 路径会拿当日输入对历史 biz_date 做 INSERT OR REPLACE，
    # 可能覆盖已封存的次日规范快照；显式回补只认上方已分派到
    # ``consume_universe_backfill`` 的 ``purpose=backfill`` 封存包。
    # 今日口径 = business_day()（与 heartbeat_today 同一个 now_cn 测试钩子，不写死 now）：
    # 当日运行、--date 今日，以及名单外的历史日批（cohort/layer_validate/thermometer/
    # intensity）均不受影响。
    #
    # 2026-11-19 P2-3：拒绝心跳必须带**真实运行日**（`run_today` 与闸的比较同源），
    # 被拒日只进 message 与 stats["requested_date"] —— 此前 `today=heartbeat_today`
    # 让心跳写出 `batch_key=历史日:slot:batch` / `business_day=历史日`，覆盖当日
    # 16:30 的 ok=True 心跳，watchdog 因「业务日不是今天」误报「当日未运行」。
    late_catchup_day: date | None = None  # 受控迟到补跑放行的业务日（D-03 批尾追加收据终态）
    if args.date:
        requested_day = _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        run_today = business_day()
        if requested_day < run_today:
            day_text = f"{requested_day:%Y%m%d}"
            rejected = ""
            message = ""
            if args.batch in _HISTORICAL_DATE_REJECTED_BATCHES:
                if carry_over_authorized(args.batch, requested_day, run_today):
                    logger.info(
                        "批 %s 业务日 %s 在下一交易日 09:15 前完成，按正常产物放行",
                        args.batch,
                        day_text,
                    )
                else:
                    allowed, catchup_note = _late_catchup(
                        cfg,
                        args.batch,
                        requested_day,
                        run_today,
                        enabled=getattr(args, "late_catchup", False),
                        reason=getattr(args, "reason", ""),
                    )
                    if allowed:
                        late_catchup_day = requested_day
                        logger.info("批 %s 业务日 %s 受控迟到补跑放行", args.batch, day_text)
                    else:
                        rejected = "historical_date"
                        hint_template = _HISTORICAL_BACKFILL_HINTS.get(args.batch)
                        note = f" {catchup_note}" if catchup_note else ""
                        head = (
                            f"{args.batch} 拒绝历史 --date {day_text}: run_batch 不接受历史业务日"
                            "写生产规范产物，避免虚计 C14 观测日。"
                        )
                        if args.batch == _LATE_CATCHUP_BATCH:
                            message = f"{head}{_BC_RESEARCH_LATE_CATCHUP_HINT}。{note}"
                        elif hint_template:  # st / bc 家族：指向各自显式入口 + 真实必填参数
                            message = (
                                f"{head}历史回补请走显式历史入口: "
                                f"{hint_template.format(day=day_text)}{note}"
                            )
                        elif args.batch == "mt_core":
                            message = (
                                f"mt_core 拒绝历史 --date {day_text}: "
                                f"{_MT_CORE_HISTORICAL_REJECT}{note}"
                            )
                        else:  # ms_scan：无历史入口，不得拿 st/bc 入口冒充
                            message = f"{head}{_MS_HISTORICAL_NO_ENTRY}{note}"
            elif args.batch == "universe":
                rejected = "historical_date_without_backfill_input"
                message = (
                    f"universe 拒绝历史 --date {day_text}: run_batch 不接受用普通当日输入"
                    "对历史业务日做 INSERT OR REPLACE（可能覆盖次日规范快照）。"
                    "历史可投域回补请走显式历史入口先封存 backfill pack: "
                    "python -m my_trader_pkg.intel.market_data.historical_backfill "
                    f"--date {day_text}，再以 --market-input <封存包> "
                    f"--market-input-sha256 <sha> --date {day_text} 运行"
                    "（封存包须声明 purpose=backfill）。"
                )
            elif args.batch == "ms_trend":
                # MS-N10: 只拒「覆盖已存在的同日规范产物」；目标日缺失的补写照常放行。
                from my_trader_pkg.intel.ms.backfill import historical_trend_overwrite_block

                block = historical_trend_overwrite_block(cfg, requested_day)
                if block:
                    rejected = "historical_ms_trend_overwrite"
                    message = f"ms_trend 拒绝历史 --date {day_text}: {block}，不得覆盖。"
            if rejected:
                result = BatchResult(
                    args.batch,
                    ok=False,
                    message=message,
                    stats={
                        "blocked": True,
                        "preserve_previous": True,
                        "executable_set": [],
                        "rejected": rejected,
                        # 白名单透传：被拒业务日与真实运行日都进心跳，审计不必从 message 反解。
                        "requested_date": requested_day.isoformat(),
                        "business_day": run_today.isoformat(),
                    },
                )
                logger.error("%s", result.message)
                # 当日已有成功心跳：拒绝不是今日批次的结局，不得把它改写成 ok=False
                # （F-13 同口径）。拒绝事实经 rc=2 与上一行错误日志外露。
                if not _same_day_ok_heartbeat_exists(cfg, args.batch, run_today):
                    _write_heartbeat(cfg, args.batch, result, today=run_today)
                return 2

    market_input_pack: Any = None
    market_input_evidence: dict[str, Any] = {}
    if pack_batch in _MARKET_INPUT_PACK_BATCHES and args.market_input_pack:
        try:
            from my_trader_pkg.intel.market_data import (
                MarketInputPack,
                market_input_evidence as extract_market_input_evidence,
            )

            market_input_pack = MarketInputPack.read(
                args.market_input_pack,
                expected_sha256=args.market_input_sha256,
                verify_references=True,
            )
            # 历史日只由包身份触发：``purpose=backfill`` 包显式下传 ``--date`` 日，
            # 生产当日包传 None。缺失 --date 时历史包会在包合同处 fail-closed。
            _validate_market_input_pack_for_batch(
                market_input_pack,
                pack_batch,
                require_quality_receipt=_quality_receipt_required_for_live(args.live),
                historical_date=_backfill_historical_date(market_input_pack, heartbeat_today),
            )
            market_input_evidence = extract_market_input_evidence(market_input_pack, pack_batch)
            # MT 正式预检可能跨北京日界后才进入批次，须在普通交易日跳过闸前验日。
            if (
                pack_batch == "mt_scan"
                and not args.date
                and market_input_evidence["purpose"] == "production"
                and market_input_evidence["business_day"] != heartbeat_today.isoformat()
            ):
                raise ValueError(
                    f"mt_scan 行情包业务日 {market_input_evidence['business_day']} "
                    f"与批启动日 {heartbeat_today} 不符"
                )
        except (OSError, TypeError, ValueError, KeyError) as exc:
            result = BatchResult(
                args.batch,
                ok=False,
                degraded=False,
                message=f"统一行情输入包拒绝: {exc}",
                stats={
                    "market_input_pack": "blocked",
                    "market_input_pack_error": str(exc),
                    "preserve_previous": True,
                    "executable_set": [],
                },
            )
            _write_heartbeat(cfg, args.batch, result, today=heartbeat_today)
            logger.error("%s", result.message)
            return 2

    if args.reset_source:
        st = IntelStore(cfg.db_path)
        try:
            ok_reset = st.reset_source_status(args.reset_source)
        finally:
            st.close()
        result = BatchResult(
            "reset_source",
            ok=ok_reset,
            message=(
                f"源 {args.reset_source} 已复位 active"
                if ok_reset
                else f"源 {args.reset_source} 无 degraded 状态可复位"
            ),
        )
        _write_heartbeat(cfg, "reset_source", result)
        logger.info("%s", result.message)
        return 0 if ok_reset else 1

    if getattr(args, "snapshot_source", ""):
        # B-02 步骤 3: 人气榜独立快批; 业务日与回补当日腿同源 (source_registry.business_day)。
        result = _run_hot_rank_refresh(cfg, heartbeat_today)
        _write_heartbeat(cfg, f"snapshot_{args.snapshot_source}", result, today=heartbeat_today)
        logger.info("%s", result.message)
        return 0 if result.ok else 1

    if args.backfill_source:
        from my_trader_pkg.intel.backfill import run_backfill

        # WO-31: 单日形态优先 (--backfill-day); 否则沿用区间形态。getattr 取值是为
        # 兼容直调 _run_main_with_cfg 的既有测试 (Namespace 未必带新字段)。
        _backfill_day = getattr(args, "backfill_day", "") or ""
        since_d: date
        until_d: date | None
        if _backfill_day == _BACKFILL_DAY_TODAY_HEAL:
            # B-02 (2026-12-03): 自愈日词按源分派; 参数闸已把其他源拒在 rc=2。
            heal_run = (
                _run_zt_pool_backfill_with_heal
                if args.backfill_source == "zt_pool"
                else _run_lhb_backfill_with_heal
            )
            with IntelStore(cfg.db_path) as heal_store:
                result = heal_run(
                    cfg,
                    _resolve_backfill_day(_backfill_day),
                    run_backfill=run_backfill,
                    store=heal_store,
                )
            _write_heartbeat(cfg, f"backfill_{args.backfill_source}", result)
            logger.info("%s", result.message)
            return 0 if result.ok else 1
        if _backfill_day:
            since_d = _resolve_backfill_day(_backfill_day)
            until_d = since_d
        elif not args.backfill_since:
            result = BatchResult(
                f"backfill_{args.backfill_source}",
                ok=False,
                message=(
                    "回补缺少 --backfill-since (YYYY-MM-DD) 或 --backfill-day "
                    "(today-cn/YYYY-MM-DD), 拒绝执行"
                ),
            )
            _write_heartbeat(cfg, f"backfill_{args.backfill_source}", result)
            logger.error("%s", result.message)
            return 1
        else:
            since_d = date.fromisoformat(args.backfill_since)
            until_d = date.fromisoformat(args.backfill_until) if args.backfill_until else None
        result = run_backfill(cfg, args.backfill_source, since_d, until_d)
        _write_heartbeat(cfg, f"backfill_{args.backfill_source}", result)
        logger.info("%s", result.message)
        return 0 if result.ok else 1

    if args.batch in _PHASE2_STUBS:
        logger.info("批次 %s 为 Phase 2 桩, 本次跳过", args.batch)
        _write_heartbeat(cfg, args.batch, BatchResult(args.batch, message="Phase 2 stub"))
        return 0

    # ---- 批级交易日闸 (2026-10-06 普查 #2, 高: 数据正确性) ----
    # schtasks 的 intel 批一律 days=MON..FRI ⇒ **周中法定节假日照触发脚本**
    # (2026-10-01/02/05 国庆休市实证), 闸必须在脚本内、不能只靠排程。
    # 交易日权威 = trading_session.is_trading_day 单源 (策略/分类见
    # my_trader_pkg/intel/trading_day_gate.py 模块 docstring A/B/C/D 判据);
    # 显式 --date / --backfill 属**研究/回补语义**, 绕过本闸 (operator 已表态目标日)。
    # 跳过**必写心跳** (留痕, 不静默): 否则 watchdog 按「当日未运行」误报 ——
    # 假日「跑过并判定不适用」与「当天根本没跑」必须可分。心跳 message 带既有
    # 机器可读标记 ``non_trading_day`` (与 theme_intensity 的 skipped 同词, 下游
    # 判读不需要新增词汇表)。
    # 显式绕过闸: 显式 --date 或 --backfill 时**不判**非交易日 (回补/历史重算不受影响)。
    # 用 ``getattr`` 取值而非 ``args.backfill``: 部分调用方 (测试/其它入口) 构造的
    # Namespace 可能不含该字段 —— 属性缺失曾导致 AttributeError 打断派发
    # (2026-10-06 master 红: test_gov_watch_dispatch_routes_to_narrow_batch)。
    # 缺省 None 与「未显式指定」语义一致 ⇒ 不改变生产行为。
    if not (args.date or getattr(args, "backfill", None)):
        _gate_skip = td_gate.batch_skip_reason(args.batch, heartbeat_today)
        if _gate_skip:
            result = BatchResult(
                args.batch,
                ok=True,
                message=(
                    f"{args.batch} 非交易日跳过 (skipped=non_trading_day): "
                    f"{heartbeat_today.isoformat()} — {_gate_skip}"
                ),
                stats={
                    "skipped": "non_trading_day",
                    "trading_day": False,
                    "gate_day": heartbeat_today.isoformat(),
                },
            )
            _write_heartbeat(cfg, args.batch, result, today=heartbeat_today)
            logger.warning("%s", result.message)
            return 0

    if getattr(args, "publish_theme_source", False):
        # 2026-11-30: afterclose 主批被中断（宿主重启/进程崩溃）时，当日
        # theme.afterclose 只能靠独立补发布入口补回。该入口只采 THS 当日截面
        # + 走同一 publish 合同，不重跑公告/LLM/池封存；幂等、不伪造跨日。
        from my_trader_pkg.knowledge.ingestion.fetchers import live_mode_enabled

        theme_result = run_theme_source(
            cfg, today=heartbeat_today, live=args.live or live_mode_enabled()
        )
        # 独立心跳：不覆盖 afterclose 主批终态（watchdog/派发账本按 afterclose 判活）。
        _write_heartbeat(cfg, "theme_source", theme_result, today=heartbeat_today)
        logger.info("%s", theme_result.message)
        if not theme_result.ok:
            return 2
        return 1 if theme_result.degraded else 0

    if args.batch in _MARKET_INPUT_LANE_BATCHES:
        try:
            resolution = _resolve_market_input_lane(
                args,
                args.batch,
                now=_dt.datetime.now(tz=CN_TZ),
                expected_business_day=heartbeat_today,
                expected_cutoff_id="afterclose",
            )
            _validate_market_input_pack_for_batch(
                resolution.pack,
                args.batch,
                require_quality_receipt=_quality_receipt_required_for_live(args.live),
            )
        except Exception as exc:
            return _blocked_market_input_result(
                cfg,
                args.batch,
                today=heartbeat_today,
                message=f"统一行情输入拒绝: {exc}",
            )
        # 将已验签 pack 继续传入泳道；泳道自身要求显式 provider adapter。
        # adapter 尚未注册时由泳道返回 BLOCKED，禁止把 pack 引用冒充 xtdata。
        market_input_pack = resolution.pack
        market_input_evidence = dict(resolution.evidence)

    daily_market = None
    if args.batch in {"universe", "st_scan", "thermometer"} and market_input_pack is None:
        from my_trader_pkg.env_utils import env_str_raw
        from my_trader_pkg.intel.lakehouse_market import (
            daily_market_inputs,
            daily_market_inputs_from_state,
        )

        try:
            input_path = getattr(args, "daily_market_input", "")
            input_sha = getattr(args, "daily_market_sha256", "")
            if not (input_path or input_sha) and env_str_raw("MT_ENV").strip() == "dev":
                daily_market = daily_market_inputs_from_state(
                    env_str_raw("MT_LAKEHOUSE_DAILY_STATE_DIR").strip(), today=heartbeat_today
                )
            else:
                daily_market = daily_market_inputs(input_path, input_sha, today=heartbeat_today)
        except (ValueError, OSError, KeyError, TypeError, ImportError) as exc:
            result = BatchResult(args.batch, ok=False, message=f"日线输入拒绝: {exc}")
            _write_heartbeat(cfg, args.batch, result, today=heartbeat_today)
            logger.error("%s", result.message)
            return 2

    daily_market_evidence = market_input_evidence
    if args.batch in {"universe", "st_scan", "thermometer"} and market_input_pack is None:
        if daily_market is None:
            return _blocked_market_input_result(
                cfg,
                args.batch,
                today=heartbeat_today,
                message="缺少有效行情输入，保留旧结论",
            )
        daily_market_evidence = daily_market.evidence

    # 固定 pack/质量读取可能耗时；进入真实业务分派前必须再取系统钟。
    market_schedule: dict[str, Any] = {}
    project_entry = (
        _validate_project_entry(market_schedule)
        if args.batch == "market_data_sync"
        else _validate_project_entry()
    )
    if not project_entry:
        return 2
    force_day = late_catchup_day or heartbeat_today  # 被重研报告所属业务日
    force_seq: int | None = None
    if getattr(args, "force", False) and args.batch == _LATE_CATCHUP_BATCH:
        # D-05 强制重研受控入口：上限 + 收据先于分发；拒绝不写心跳（不覆盖当日批次心跳）。
        force_seq, force_note = _bc_force_gate(cfg, force_day, args.reason.strip())
        if force_seq is None:
            logger.error("bc_research 强制重研拒绝: %s", force_note)
            return 2
    ctx = BatchContext(
        batch=args.batch,
        cfg=cfg,
        args=args,
        heartbeat_today=heartbeat_today,
        market_input_pack=market_input_pack,
        market_input_evidence=market_input_evidence,
        daily_market=daily_market,
        daily_market_evidence=daily_market_evidence,
        market_schedule=market_schedule,
    )
    # 统一注册表分发：每个注册名共用同一异常边界（未处理异常 → 致命批结果），
    # 公共尾照旧落业务日心跳并按 ok/degraded 映射 0/1/2。universe 等自带心跳
    # 出口的批返回 int（已落盘），此处直接透传，不得重复写心跳。
    dispatched = dispatch(ctx)
    if isinstance(dispatched, int):
        return dispatched
    result = dispatched
    # 互斥锁占用导致的跳过**不刷心跳**（2026-09-13 24h 审计）: 主批与重试批复用
    # 同一 bat/批名（见 register_intel_scheduled_tasks 注释「同一批双触发点」）,
    # 故共享 ``heartbeat/market_data_sync.json``。原实现下重试批在等满
    # ``_BUSY_WAIT_MAX_S``(40min) 后写一条 ``ok=true / degraded=false / date=今日``
    # 的新鲜心跳 ⇒ watchdog 对 ``market_data_sync`` 的五条判据（date != 今日 /
    # mode == "skip" / ok is False / degraded is True / age > 24h）**全部不命中**
    # ⇒ 15:40 主批挂死时自 17:05 起零告警（丢到哨兵 120min 挂死线才可见）。
    # 跳过**未产出任何新状态**, 该心跳文件归主批所有: 不写 ⇒ 主批挂死时其心跳
    # 停在上一成功日,「当日未运行」与「心跳停滞 >24h」两条判据自然生效。
    # 仅抑制 busy_lock 一类; 日期闸自退（非交易日/未收盘）的 skip 留痕照旧。
    _attach_market_input_stats(result, market_input_evidence)
    if force_seq is not None:
        _finish_bc_force(cfg, force_day, force_seq, result)
    if late_catchup_day is not None:
        # D-03：迟到补跑终态只追加进收据，不写运行日心跳（理由见 _finish_bc_catchup）。
        _finish_bc_catchup(cfg, late_catchup_day, result)
    elif (
        args.batch == _LATE_CATCHUP_BATCH
        and (result.stats or {}).get("blocked")
        and _same_day_ok_heartbeat_exists(cfg, args.batch, heartbeat_today)
    ):
        # 强制重研遇人工签被拒不是当日批次结局：当日已有成功心跳不覆盖（F-13 同口径）。
        logger.error("%s 受控运行被拒，保留当日成功心跳: %s", args.batch, result.message)
    elif (result.stats or {}).get("skipped") == "busy_lock":
        logger.warning("%s 因互斥锁被存活实例持有而跳过, 不刷心跳 (该心跳归主批所有)", args.batch)
    else:
        _write_heartbeat(cfg, args.batch, result, today=heartbeat_today)
    logger.info("%s", result.message)
    # 退出码契约 (模块 docstring): 0=ok / 1=源降级但完成 / 2=致命。
    # thermometer (1d 覆盖<500) 与 pool_series (重建失败) 的 ok=False 须与
    # 各自 CLI 入口同码 (thermometer.main 同为 2), 否则哨兵告警分级失真。
    if not result.ok:
        return 2
    return 1 if result.degraded else 0


def _load_dotenv() -> None:
    """加载 my_trader/.env (GLM_API_KEY 等), 与仓库各入口同款 (env_utils)."""
    try:
        from my_trader_pkg.env_utils import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    except Exception:  # 兜底: 无 .env 时 os.environ 已有值照样工作
        logger.debug("load_dotenv 失败 (忽略)", exc_info=True)


# --- P2-17 拆分首刀 R1 (2026-10-24): K1 摄取支撑段（水位/健康度/窗口/日历/黄红牌/
# shadow 门/数据面常量）迁至 run_batch_ingest_support, 唯一消费入口仍是本壳。
# 反向依赖（source_recovery / scripts/backfill_zt_pool_corpus / 测试面）与
# ``_cn_today`` 等 setattr 缝经本命名空间 re-export 解析, 语义逐字不变。
# 位置约束: 必须位于 __main__ 块之前 —— 直跑场景 ``sys.exit(main())`` 抛
# SystemExit 中断模块顶层执行, 其后的导入不会运行。
from my_trader_pkg.intel.run_batch_ingest_support import (
    _DATA_PLANE_DOC_SOURCES,
    _DATA_PLANE_SOURCES,
    _PERIOD_SOURCES,
    _advance_ended_day_watermark,
    _advance_watermark,
    _announcement_window_state,
    _biz_ts,
    _build_announcement_ingestor,
    _cn_today,
    _doc_published_at,
    _doc_source_meta,
    _ended_trading_day,
    _evaluate_source_status,
    _filter_raws_window,
    _raws_caliber,
    _record_fetch_health,
    _shadow_gate,
    _sync_doc_pit_stats,
)


# --- P2-17 拆分第二刀 R2 (2026-10-25): K2 文档-评分管线 + K3 事件/海外/新闻段迁至
# run_batch_doc_pipeline（两段强耦合 ``_process_doc → _enter_event → _l3_enrich``、
# ``_process_news → _enter_event``, 同刀不设刀间缝）。唯一消费入口仍是本壳;
# attribution 反向依赖（``_month_cost_yuan``）与 ``_process_doc``/``_get_attr_engine``
# 等 setattr 缝经本命名空间 re-export 解析, 语义逐字不变; ``classify``/``score_news``
# 同理 —— test_intel_r2_b1 利空键集用例与 test_intel_source_recovery / maintenance
# 防误触守卫（``for name in (..., "classify", "score_news"): setattr(run_batch, name,
# forbidden)`` 循环形态）patch 本命名空间, 生产调用点（子模块内）经壳取现值。
# 位置约束同 R1 块: 必须位于 __main__ 块之前 —— 直跑场景 ``sys.exit(main())`` 抛
# SystemExit 中断模块顶层执行, 其后的导入不会运行。
from my_trader_pkg.intel.run_batch_doc_pipeline import (
    _ASSOC_DOC_TYPES,
    _ATTR_ENGINES,
    DocProcessingBudget,
    _doc_rec,
    _enter_event,
    _falsify_downgrade,
    _get_attr_engine,
    _insert_data_plane_docs,
    _l3_enrich,
    _llm_escalate,
    _month_cost_yuan,
    _process_doc,
    _process_news,
    _process_overseas,
    _verdict_from_l2,
    _write_auction_watch,
    insert_document_deduped,
)
from my_trader_pkg.intel.news_impact import score_news  # setattr 缝命名空间落点（见上）
from my_trader_pkg.intel.rules import classify  # setattr 缝命名空间落点（见上）

if __name__ == "__main__":
    sys.exit(main())


__all__ = [
    "BATCH_REGISTRY",
    "BatchResult",
    "main",
    "run_afterclose",
    "run_gate0910",
    "run_irm_full",
    "run_pool_series_rebuild",
    "run_preauction",
    "run_preopen",
]
