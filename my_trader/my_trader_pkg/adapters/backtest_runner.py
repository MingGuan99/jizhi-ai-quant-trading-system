"""回测执行器 —— Engine 侧接收 Web 回测命令，驱动 NautilusTrader BacktestEngine.

职责：
1. 接收 CommandDispatcher 分发的 ``backtest_run`` / ``backtest_cancel`` 回调
2. 根据 strategy_id 从统一注册表加载策略类和配置类
3. 支持生成合成历史数据、从 CSV 加载、从 Parquet 加载真实数据
4. 在独立线程中运行 BacktestEngine，通过 threading.Event 支持取消
5. 通过 EventBridge.publish_backtest_update() 推送进度 → 结果 → Web 前端
6. 回测结果持久化到磁盘（JSON + 可选 Parquet）

数据约定（与 web_monitor/routers/extras.py 对齐）：
- 输入 job dict: {job_id, strategy_id, symbol, start_date, end_date,
                   initial_capital, parameters, data_source, ...}
- 输出 event:   {job_id, status, progress, equity_curve, trades, metrics, error}
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time as time_mod

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_type_hints

from my_trader_pkg.strategy_support._backtest_helpers import (
    FILL_PRICE_MODES,
    add_venues_and_instruments,
    apply_slippage_fill_models,
    collect_results,
    drain_data_load_warnings,
    infer_price_ref,
    load_data,
    make_bar_type,
    make_imbalance_actor,
    make_instrument,
    parse_per_venue_slippage,
    resolve_time_range,
    summarize_data_quality,
    try_load_bars_from_xtquant_cache,
    try_load_ticks_from_xtquant_cache,
    _nt_id_to_xt_id,
)
from my_trader_pkg.strategy_support.backtest_cb_rules import classify_instrument_for_backtest
from my_trader_pkg.env_utils import (
    _FALSE_SET,
    _TRUE_SET,
    env_bool,
    env_int,
    env_positive_float,
    scoped_env_pop,
)
from my_trader_pkg.common.tracing import new_run_trace_id, use_trace_id
from .backtest_config import (
    RESEARCH_BACKTEST_INITIAL_CASH,
    backtest_trader_id,
    build_backtest_cache_config,
    validate_file_ts_label,
)
from .backtest_reproducibility import (
    attach_job_manifest,
    build_data_snapshot,
    build_job_manifest,
    stable_hash,
    validate_job_manifest,
)

logger = logging.getLogger(__name__)

# ED-F11 (2026-09-22): 回测结果目录收敛单源 —— 解析/建目录唯一实现移至
# my_trader_pkg.backtest_results_paths (三口径 env>缺省 收敛 + 相对值锚定仓库根;
# cwd == my_trader 起跑形态下与旧缺省值恒等)。枚举过滤亦同源 (见 get_saved_results)。
from my_trader_pkg.backtest_results_paths import (
    ensure_results_dir,
    iter_result_files,
    read_saved_results,
    resolve_results_dir,
)
from nautilus_trader.common import LogLevel

# 2026-11-19 L3 修复: 导入期建结果目录改为**尽力而为**。此前裸调
# ``ensure_results_dir()`` 让「只读/受限 checkout 或坏 MT_BACKTEST_RESULTS_DIR」
# 直接抛 PermissionError 打断整个模块导入（L3 实测 .gate-master 受限工作树根
# 不可写 ⇒ patch 本模块 create_backtest_callbacks 的装配测试在 import 期即崩，
# 与回测逻辑无关）。目录解析仍保持单源；不可建时降级为解析路径并告警，
# 真正落盘仍会 fail-loud，不再牵连无关导入方。
try:
    _RESULTS_DIR = ensure_results_dir()
except OSError as _results_dir_err:
    _RESULTS_DIR = resolve_results_dir()
    logger.warning(
        "回测结果目录不可建, 已降级为解析路径 (落盘时仍会失败): %s: %s",
        _RESULTS_DIR,
        _results_dir_err,
    )

# P1-B1 (2026-07-20): job_id 直接拼到 _RESULTS_DIR / f"{job_id}.json" 等路径, 含
# ../ 或 / 或反斜杠 会穿越到 _RESULTS_DIR 之外读写任意文件 (信息泄露 / 文件覆盖).
# 虽当前 web 路径上 job_id 均为服务端 uuid 生成 (backtest_run / backtest_batch), 但
# defense-in-depth 要求底层 _save_results / get_result_by_job_id 自带校验, 防未来新
# 调用方 (IPC handler / AI tool / 脚本) 传入用户可控 job_id 时立即变 P0. 字符集与
# backtest_jobs.py 的 backtest_cancel/pause/resume path param 校验一致.
_JOB_ID_SAFE_RE = re.compile(r"\A[a-zA-Z0-9._-]{1,64}\Z")


def _is_safe_job_id(job_id: str) -> bool:
    """P1-B1: job_id 是否安全 (防路径穿越)."""
    return isinstance(job_id, str) and bool(_JOB_ID_SAFE_RE.match(job_id))


def _validate_job_id_safe(job_id: str) -> None:
    """P1-B1: 校验 job_id, 不安全则抛 ValueError (防路径穿越读写任意文件)."""
    if not _is_safe_job_id(job_id):
        raise ValueError(
            f"Invalid job_id (path traversal defense): {job_id!r} "
            f"(must match {_JOB_ID_SAFE_RE.pattern})"
        )


def _get_registry() -> Any:
    from strategies.registry import get_backtestable_entries

    return get_backtestable_entries()


# D2 防御 (2026-08-06): NT StrategyId 的 Rust 层对空值/非法分段直接 panic
# (crates/model/src/identifiers/strategy_id.rs: name part (before '-') cannot be
# empty), panic 不可被 Python 捕获 —— 子进程当场崩溃且无结果文件。编排层在
# 构造任何 StrategyId 前先做分段校验, 拒绝时招 ValueError (worker 顶层捕获 →
# FAILED + error_code/error_hint, 而非裸 exit 1)。
_NT_SAFE_SID_SEGMENT_RE = re.compile(r"^[a-zA-Z0-9_]+(?:-[a-zA-Z0-9_]+)*$")


def _assert_nt_safe_strategy_id(sid: Any) -> None:
    """守卫: strategy_id 非空且每个 '-' 分段都非空, 否则招 ValueError.

    与 web_monitor backtest_common._is_nt_safe_strategy_id 同语义 (编排层
    不依赖 web_monitor, 故各自实现一份; 字符集由上游路由负责, 这里只管
    分段非空 —— Rust panic 的直接触发条件)。
    """
    s = str(sid or "").strip()
    if not s or not _NT_SAFE_SID_SEGMENT_RE.match(s):
        raise ValueError(
            f"strategy_id 为空或含非法分段 (不得为空/以连字符开头结尾/含连续连字符): "
            f"{sid!r}. NT StrategyId 对非法分段会触发 Rust panic, 已拒绝进入引擎"
        )


def _plugin_strategy(
    strategy_id: str,
    strategy_cls: Any,
    config_cls: Any,
    uses_actor: bool = False,
    data_type: str = "bar",
) -> None:
    from strategies.registry import StrategyCategory, register_strategy

    register_strategy(
        strategy_id,
        strategy_cls,
        config_cls,
        data_type=data_type,
        uses_actor=uses_actor,
        category=StrategyCategory.CUSTOM,
        # 插件可在同进程内重复加载,依赖覆盖语义(S-P1-08 改 raise 后必须显式声明)
        allow_overwrite=True,
    )


_CANCEL_EVENTS: dict[str, threading.Event] = {}
_THREADS: dict[str, threading.Thread] = {}
_JOBS_LOCK = threading.Lock()
# L-28 修复 (2026-07-21): 运行中的 BacktestEngine 实例注册表 (job_id -> engine).
# cancel_backtest 时从此处取出 engine 调 engine.stop(), 让 NT 内部事件循环尽快退出,
# 避免 engine.run() 同步阻塞导致取消请求只能等到回测跑完才生效.
# 注: NautilusTrader BacktestEngine.run() 内部会检查 stop_flag 在事件之间退出;
# 不同版本 stop() 方法签名略有差异, 用 try/except 守护所有可能的属性名.
_RUNNING_ENGINES: dict[str, Any] = {}


def _resolve_listing_metadata(instrument_id: str) -> dict[str, Any]:
    """读取回测标的上市/退市日期，供首日规则和幸存者偏差闸使用。"""
    result: dict[str, Any] = {
        "instrument_id": str(instrument_id),
        "listing_date": None,
        "delisting_date": None,
        "source": "unavailable",
        "status": "missing",
    }
    try:
        from my_trader_pkg.adapters.xtquant import xtdata_available

        if not xtdata_available():
            return result
        from xtquant import xtdata

        detail = xtdata.get_instrument_detail(_nt_id_to_xt_id(str(instrument_id))) or {}
        raw_listing = detail.get("OpenDate") or detail.get("ListedDate")
        raw_delisting = detail.get("ExpireDate") or detail.get("DelistedDate")

        def _date(value: Any) -> str | None:
            raw = str(value or "").replace("T", " ").split(" ")[0]
            if len(raw) == 8 and raw.isdigit():
                return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
            return raw or None

        result.update(
            listing_date=_date(raw_listing),
            delisting_date=_date(raw_delisting),
            source="xtquant.get_instrument_detail",
        )
        result["status"] = "available" if result["listing_date"] else "missing_listing_date"
    except Exception as exc:
        result["error"] = type(exc).__name__
        logger.warning("回测上市日期元数据读取失败 instrument=%s: %s", instrument_id, exc)
    if result["status"] != "available" and env_bool("MT_BACKTEST_REQUIRE_PIT", False):
        raise ValueError(f"回测要求 PIT 上市日期，但标的 {instrument_id} 元数据不可用")
    return result


def _interrupt_engine_run(job_id: str) -> bool:
    """L-28: 尽力调用 NT BacktestEngine.stop() 让 run() 尽快返回.

    不同 NT 版本可能提供 ``stop`` / ``cancel`` / ``dispose`` 方法之一;
    本函数 best-effort 尝试, 任一方法抛异常都视为部分中断 (返回 True).
    返回 True 表示至少调用了一次 stop 类方法; False 表示无 engine 注册.
    """
    with _JOBS_LOCK:
        engine = _RUNNING_ENGINES.get(job_id)
    if engine is None:
        return False
    interrupted = False
    for method_name in ("stop", "cancel"):
        method = getattr(engine, method_name, None)
        if callable(method):
            try:
                method()
                interrupted = True
                logger.info(
                    "L-28: engine.%s() called for job_id=%s, run() should exit soon",
                    method_name,
                    job_id,
                )
            except Exception as e:
                logger.warning(
                    "L-28: engine.%s() failed for job_id=%s: %s",
                    method_name,
                    job_id,
                    e,
                )
    return interrupted


# BE-01 修复 (2026-07-21): 子进程管理, 支持运行中真正中断 NT BacktestEngine.
# 当 MT_BACKTEST_SUBPROCESS=1 时, 回测在独立子进程中运行, cancel 可发送 SIGTERM
# 终止子进程 (而不仅是等 run() 返回后检查 cancel_event).
_SUBPROCESSES: dict[str, subprocess.Popen] = {}
_BACKTEST_USE_SUBPROCESS = env_bool("MT_BACKTEST_SUBPROCESS", default=True)


# ---------------------------------------------------------------------------
# 任务 #1 修复 (2026-08-04): 并发准入上限 + 单 job 总超时配置解析.
# ---------------------------------------------------------------------------
# BT-BE-111 (审计 2026-08-18): 删除 _env_int_or_default / _ADMISSION_SEM /
# _BACKTEST_MAX_CONCURRENT 双实现 —— 同一 env (MT_BACKTEST_MAX_CONCURRENT) 被
# 两个独立信号量各自解析持有, 而 _run_with_admission 生产路径不走 (注释自认
# "保留供直接单测使用"), 属同语义双实现沉积。执行槽位统一由 _BACKTEST_SEMAPHORE
# (见下方 _MAX_CONCURRENT_BACKTESTS) 单一权威源管理, _run_with_admission 同用
# 该信号量保留 F5 排队取消语义的直接单测能力。


# 单 job 总超时默认值 (秒): env MT_BACKTEST_JOB_TIMEOUT 可调,
# job dict 的 timeout_sec (数值且 >0) 优先级更高.
_DEFAULT_JOB_TIMEOUT_SEC = 3600.0


# ---------------------------------------------------------------------------
# 回测全链路关联标识 run_trace_id (2026-08-05):
# scheduler / Web 提交时生成稳定 id, 沿 runner 排队执行 → worker 结果产出
# → ipc_bridge 回传全链路写入日志键与事件载荷, 让一次回测的完整生命周期
# (提交/排队/获槽/执行/产出/回推/收割) 可在日志聚合里靠同一 id 重建.
# ---------------------------------------------------------------------------
def _new_run_trace_id() -> str:
    """生成新的 run_trace_id (runner 侧兜底；权威工厂 ``tracing.new_run_trace_id``)."""
    return new_run_trace_id()


def _normalize_run_trace_id(value: Any) -> str:
    """复用提交方已生成的 run_trace_id (字符集校验同 job_id), 非法/缺失则新生成.

    校验防注入: run_trace_id 会进入日志行与 IPC 载荷, 用户可控入口
    (Web 提交 / 持久化任务) 传入的畸形值不得原样信任.
    """
    s = str(value or "").strip()
    if s and _is_safe_job_id(s):
        return s
    return _new_run_trace_id()


class _TraceInjectingBridge:
    """装饰层: 给每条回测进度/结果事件注入同一 run_trace_id.

    覆盖两种执行模式 (线程/子进程) 内全部 ``publish_backtest_update`` 调用点,
    无需逐点改造; 事件已含 run_trace_id 时以原值为准 (setdefault).
    其余属性透传内层 bridge (如 _FakeBridge / EventBridge).
    """

    def __init__(self, inner: Any, run_trace_id: str, job: dict[str, Any]) -> None:
        self._inner = inner
        self._run_trace_id = run_trace_id
        self._job = job
        self._pending_manifest = build_job_manifest(
            job,
            engine="nt",
            semantic_mode="execution_fidelity",
            evidence_status="pending",
        )

    def publish_backtest_update(self, event: dict[str, Any]) -> None:
        if isinstance(event, dict):
            event.setdefault("run_trace_id", self._run_trace_id)
            if str(event.get("job_id") or "") != self._pending_manifest["run_id"]:
                raise ValueError("回测事件与执行上下文身份不一致")
            if event.get("status") not in _TERMINAL_STATUSES:
                event.setdefault("job_manifest", self._pending_manifest)
            elif not event.get("result_truncated"):
                # 终态失败/取消事件也必须携带同一运行封套；队满拒绝等
                # admission 分支没有机会经过 worker 的结果封装，不能让
                # schema1 校验在 IPC 边界因缺字段失败。
                event.setdefault("job_manifest", self._pending_manifest)
                validate_job_manifest(event.get("job_manifest"), result=event)
        self._inner.publish_backtest_update(event)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _resolve_job_timeout_sec(job: dict[str, Any]) -> float:
    """解析单 job 总超时 (秒): env MT_BACKTEST_JOB_TIMEOUT 默认 3600,
    job["timeout_sec"] 为正数时覆盖; 非法值一律回落默认.

    C-03 收敛 (2026-08-08): env 解析委托权威源 env_utils.env_positive_float
    (解析 + NaN/inf/<=0 拒绝 + 告警 + ConfigManager 回退均已实现),
    消除手搓 os.environ.get 双实现 (C-M01 问题类).
    """
    timeout_sec = env_positive_float("MT_BACKTEST_JOB_TIMEOUT", _DEFAULT_JOB_TIMEOUT_SEC)
    job_timeout = job.get("timeout_sec")
    if (
        isinstance(job_timeout, (int, float))
        and not isinstance(job_timeout, bool)
        and job_timeout > 0
    ):
        timeout_sec = float(job_timeout)
    return timeout_sec


def _publish_admission_cancelled(job_id: str, bridge: Any, reason: str) -> None:
    """F5 修复 (2026-08-05): 排队/获槽后取消的 CANCELLED 终态事件推送.

    字段口径与既有取消分支一致 (status/error/error_code 结构);
    终态帧走 F7 统一发布入口 _publish_terminal_result (超帧降级重发);
    推送失败不阻断取消流程.
    """
    try:
        context = bridge._job if isinstance(bridge, _TraceInjectingBridge) else {"job_id": job_id}
        cancelled = attach_job_manifest(
            {
                "job_id": job_id,
                "status": "CANCELLED",
                "progress": 0.0,
                "error": reason,
                "error_code": "CANCELLED",
            },
            context,
        )
        _publish_terminal_result(bridge, cancelled)
    except (json.JSONDecodeError, OSError, TypeError, ValueError):
        logger.debug("排队取消终态事件推送失败 job=%s (忽略)", job_id)


def _cleanup_admission_registry(job_id: str) -> None:
    """F5 修复 (2026-08-05): 排队取消路径的注册表清理.

    取消时执行线程不会启动, 其 finally 内的注册表摘除不会触发,
    需在本处主动 pop _CANCEL_EVENTS/_THREADS, 否则 cancel 已完成 job
    会误命中残留项 (与 L-28/HIGH-02 的对称清理口径对齐).
    """
    with _JOBS_LOCK:
        _CANCEL_EVENTS.pop(job_id, None)
        _THREADS.pop(job_id, None)


def _run_with_admission(
    target: Any,
    job: dict[str, Any],
    bridge: Any,
    cancel_event: threading.Event | None = None,
) -> None:
    """任务 #1 修复 (2026-08-04): 并发准入包装.

    工作线程入口先推送 queued 进度事件, 再阻塞等待执行槽位;
    acquire 成功后推送 stage 恢复 (loading_data 前), 并在最外层
    try/finally 释放信号量 — 保证 target 异常路径也释放, 不泄漏槽位.

    注 (2026-08-05): 生产路径执行槽位已由 _BACKTEST_SEMAPHORE 单一权威源
    管理 (见 run_backtest/_queue_consumer_loop), 本函数保留供直接单测使用,
    同步携带 F5 排队取消语义. BT-BE-111 (审计 2026-08-18): 原独立
    _ADMISSION_SEM 已删, 本函数改用同一 _BACKTEST_SEMAPHORE, 消除同 env
    双信号量.

    F5 修复 (2026-08-05): 排队取消打通 — 旧实现 acquire() 无超时阻塞,
    排队中点取消后 job 拿到槽位仍会 spawn 子进程跑起来. 现改为:
    1) acquire 改为带 cancel 检查的可中断等待 (循环 acquire(timeout));
    2) acquire 成功后、调 target 前补一次 cancel 预检
       (对齐线程模式 _run_backtest_sync run() 前的 cancel 检查);
    3) 命中取消则推 CANCELLED 终态事件 + 清理注册表后直接 return,
       不进入 target; 未 acquire 到槽位的取消路径不 release, 不泄漏/不超发槽位.
    """
    job_id = job.get("job_id", "")
    # run_trace_id 贯穿: 入口归一 (提交方未生成时此处兜底), 写回 job dict
    # 使子进程 job 文件 / 线程模式下游均可读取; ContextVar 同步绑定, 让
    # TraceIdLogFilter 给排队/执行段全部日志自动附 trace_id 键.
    run_trace_id = _normalize_run_trace_id(job.get("run_trace_id"))
    job["run_trace_id"] = run_trace_id
    traced_bridge = _TraceInjectingBridge(bridge, run_trace_id, job)
    with use_trace_id(run_trace_id):
        try:
            traced_bridge.publish_backtest_update(
                {
                    "job_id": job_id,
                    "status": "RUNNING",
                    "progress": 0.0,
                    "stage": "queued",
                    "stage_message": "等待执行槽位",
                }
            )
        except (json.JSONDecodeError, OSError, TypeError, ValueError):
            # 进度事件推送失败不阻断排队流程; 收窄到序列化/IO 类具体异常,
            # 与下方 BE-01 子进程进度解析分支 (line ~873) 的捕获口径一致
            logger.debug("准入排队事件推送失败 job=%s (忽略)", job_id)
        logger.info(
            "回测准入排队 job=%s run_trace_id=%s (等待执行槽位)",
            job_id,
            run_trace_id,
        )
        # F5: 可中断等待槽位 — 每轮短超时 acquire, 间隙检查 cancel_event.
        while True:
            if cancel_event is not None and cancel_event.is_set():
                # 排队中被取消: 尚未持有槽位, 不 release; 推 CANCELLED 终态后直接退出
                logger.info("F5: job=%s 排队中已取消, 不进入执行", job_id)
                _publish_admission_cancelled(job_id, traced_bridge, "排队中已取消")
                _cleanup_admission_registry(job_id)
                return
            if _BACKTEST_SEMAPHORE.acquire(timeout=0.25):
                break
        try:
            # F5: acquire 后、调 target 前预检 — 覆盖等待期间到达的取消请求,
            # 避免子进程模式仍 spawn 出回测子进程. 命中同样不进入 target.
            if cancel_event is not None and cancel_event.is_set():
                logger.info("F5: job=%s 获槽后已取消, 释放槽位不进入执行", job_id)
                _publish_admission_cancelled(
                    job_id, traced_bridge, "已获得槽位但已取消, 不启动回测"
                )
                _cleanup_admission_registry(job_id)
                return
            logger.info(
                "回测获得执行槽位 job=%s run_trace_id=%s",
                job_id,
                run_trace_id,
            )
            try:
                traced_bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "RUNNING",
                        "progress": 0.0,
                        "stage": "loading_data",
                        "stage_message": "已获得执行槽位, 准备启动回测",
                    }
                )
            except (json.JSONDecodeError, OSError, TypeError, ValueError):
                # 同上: 槽位事件推送失败仅降级为 debug, 不影响回测执行
                logger.debug("槽位获得事件推送失败 job=%s (忽略)", job_id)
            target(job, traced_bridge)
        finally:
            # 注意: 上方 acquire 后取消 return 路径也经此 finally 释放 (try 已入),
            # 槽位不泄漏; 排队中取消路径未进 try, 不会误 release 超发槽位.
            _BACKTEST_SEMAPHORE.release()


# 2026-08-04 datadir 改造: job.data_period 白名单（与 xtdata 周期串对齐,
# 也是 _backtest_helpers._PERIOD_BAR_SPEC 的键集）.
_XT_PERIODS = frozenset({"1m", "5m", "15m", "30m", "60m", "1d", "1w", "1M"})

# ── 执行有界化 (2026-08-04 审计 PR-2+3) ────────────────────────────────────
# 2.1: 单次回测任务级超时 (秒) — 到期后子进程模式复用既有 SIGTERM→5s 宽限→
# SIGKILL 路径, 线程模式由看门狗线程调 engine.stop(); 两者均发布 FAILED +
# error_code=BACKTEST_TIMEOUT. 评审更正 (2026-08-04): 覆盖面如实描述 —
# grid/定时任务的每个 trial 经 run_backtest_from_config 进入 _run_backtest_sync,
# 同样安装本看门狗并受此约束; 仅 walkforward 试验由 hyperopt._run_single_trial
# 直驱 engine (不经本路径), 未装逐 trial 看门狗, 改由 job 级 wait_for
# (GAP-2 timeout_sec) 兜底.
_BACKTEST_TIMEOUT_SEC = env_int("MT_BACKTEST_TIMEOUT_SEC", 3600)
if _BACKTEST_TIMEOUT_SEC <= 0:
    # B5 修复 (审计 2026-09-15): 下界防护告警 — env 置 0/负值不再被
    # ``min(_BACKTEST_TIMEOUT_SEC, timeout_sec)=0`` 秒杀所有回测,
    # 语义对齐 D4 (MT_BACKTEST_TIMEOUT_S <=0 关闭): 不参与取严。
    logger.warning(
        "MT_BACKTEST_TIMEOUT_SEC=%s (<=0) 视为关闭 2.1 全局上限 (不参与超时取严), "
        "如需限制请设置正值",
        _BACKTEST_TIMEOUT_SEC,
    )


def _effective_v21_timeout_sec() -> float:
    """B5 修复 (审计 2026-09-15): 2.1 全局上限的有效秒数.

    原值 <=0 视为「关闭」, 返回 ``inf`` (参与 min() 取严时恒不约束, 由
    per-job timeout_sec / D4 上限兜底); 正值原样返回。旧实现 deadline
    直接 ``min(0, timeout_sec)=0`` → 所有子进程回测秒杀为 BACKTEST_TIMEOUT。
    """
    v = float(_BACKTEST_TIMEOUT_SEC)
    return v if v > 0 else float("inf")


# 2.2: 普通单次回测并发上限 — 模块级信号量, 饱和后进内存等待队列并发布 QUEUED;
# walkforward/grid 有独立并发管理 (Optuna 串行 / _grid_semaphore), 不受此约束.
_MAX_CONCURRENT_BACKTESTS = max(1, env_int("MT_BACKTEST_MAX_CONCURRENT", 2))
_BACKTEST_SEMAPHORE = threading.Semaphore(_MAX_CONCURRENT_BACKTESTS)
# 等待队列上限; 队满直接拒绝 (FAILED + error_code=CONCURRENCY_LIMIT)
_WAIT_QUEUE_MAX = env_int("MT_BACKTEST_WAIT_QUEUE_MAX", 8)
_WAIT_QUEUE: list[dict[str, Any]] = []
_QUEUE_CONSUMER_STARTED = False
# 2.1: 线程模式超时标记 (job_id -> 是否超时) — 看门狗到点置位并在 run() 返回后
# 由主路径优先读取 (先于 cancel_event 判断), 避免超时被误判为 CANCELLED.
_TIMEOUT_FLAGS: dict[str, bool] = {}

# 2.6: 结果目录保留策略常量 — 保留最近 _PRUNE_KEEP_JOBS 个 job 文件组, 或
# 最近 _PRUNE_KEEP_DAYS 天内有更新的文件组 (两者取宽); 每 _PRUNE_EVERY 次
# _save_results 触发一次清理, Engine 启动 (模块导入) 时再执行一次.
_PRUNE_KEEP_JOBS = env_int("MT_BACKTEST_KEEP_JOBS", 200)
_PRUNE_KEEP_DAYS = env_int("MT_BACKTEST_KEEP_DAYS", 30)
_PRUNE_EVERY = env_int("MT_BACKTEST_PRUNE_EVERY", 50)
_SAVE_COUNT = 0


def _active_job_id_set() -> set[str]:
    """BR-04 (审计 2026-09-15): 本进程视角的活动 job_id 集合 (在飞保护用)."""
    with _JOBS_LOCK:
        return set(_SUBPROCESSES) | set(_CANCEL_EVENTS) | set(_RUNNING_ENGINES)


def _prune_results_dir(keep_jobs: int | None = None, keep_days: int | None = None) -> int:
    """2.6 (2026-08-04): 结果目录保留策略 — 按 job_id 聚合 ``{job_id}*`` 文件组,
    保留最近 ``keep_jobs`` 个 job 组或最近 ``keep_days`` 天内更新的组 (两者取宽),
    删除其余. 返回删除的 job 组数.

    安全约束: 只识别 runner 产出的命名模式 ({job_id}.json / {job_id}_trades.csv /
    {job_id}_report.md / {job_id}_report.json / {job_id}.worker.log / _bt_job_* 临时
    文件), 且 job_id 段必须通过 _JOB_ID_SAFE_RE 白名单; 模式之外的文件绝不触碰,
    防止误删非回测文件.

    BR-04 (审计 2026-09-15): 在飞 job 的文件组 (含 ``_bt_job_*`` 派生组) 一律跳过 —
    收紧保留策略 (KEEP_JOBS/KEEP_DAYS 调小) 时, 长跑任务的 job/result/progress
    临时文件可能因 mtime 变旧被误删, 结果文件丢失后成功回测会被误判
    CANCELLED/ENGINE_CRASH.
    """
    keep_jobs = _PRUNE_KEEP_JOBS if keep_jobs is None else keep_jobs
    keep_days = _PRUNE_KEEP_DAYS if keep_days is None else keep_days
    # BR-04: 活动保护集 — 活动 job 的结果组名 + 子进程临时文件派生组名
    protected: set[str] = set()
    for _ajid in _active_job_id_set():
        protected.add(_ajid)
        protected.add(f"_bt_job_{_ajid}")
        protected.add(f"_bt_job_{_ajid}.json.result")
        protected.add(f"_bt_job_{_ajid}.json.progress")
    # 命名后缀白名单 (长后缀在前, 保证 _trades.csv 不被误当 .csv 处理)
    _suffixes = (
        ".worker.log",
        "_trades.csv",
        "_trades.tmp",
        "_report.md",
        "_report.json",
        ".tmp",
        ".json",
    )
    try:
        groups: dict[str, dict[str, Any]] = {}
        for p in _RESULTS_DIR.iterdir():
            if not p.is_file():
                continue
            name = p.name
            jid: str | None = None
            for suf in _suffixes:
                if name.endswith(suf):
                    jid = name[: -len(suf)]
                    break
            if not jid or not _is_safe_job_id(jid):
                continue  # 非回测结果文件, 绝不误删
            if jid in protected:
                continue  # BR-04: 在飞 job 的文件组, 不参与保留策略计算与删除
            try:
                mtime = p.stat().st_mtime
            except OSError:
                logger.debug("结果文件 stat 失败，跳过该文件: %r", p, exc_info=True)
                continue
            g = groups.setdefault(jid, {"mtime": mtime, "files": []})
            g["files"].append(p)
            g["mtime"] = max(g["mtime"], mtime)
        if not groups:
            return 0
        cutoff = time_mod.time() - keep_days * 86400
        ordered = sorted(groups.items(), key=lambda kv: kv[1]["mtime"], reverse=True)
        removed = 0
        for idx, (_jid, g) in enumerate(ordered):
            if idx < keep_jobs or g["mtime"] >= cutoff:
                continue  # 两者取宽: 最近 keep_jobs 个 job 或 keep_days 天内一律保留
            for f in g["files"]:
                with contextlib.suppress(OSError):
                    f.unlink()
            removed += 1
        if removed:
            logger.info(
                f"2.6 结果目录清理完成: 删除 {removed} 个过期 job 文件组 "
                f"(保留策略: 最近 {keep_jobs} 个 job 或 {keep_days} 天内, 取宽)"
            )
        return removed
    except Exception as e:  # 清理失败不得影响回测主流程
        logger.warning(f"2.6 结果目录清理失败: {e}")
        return 0


# 2.6: Engine 启动 (模块导入) 时执行一次, 防结果目录无限增长.
# BR-04 (审计 2026-09-15): worker 子进程 import 本模块时同样触发该副作用 —
# worker 进程内活动注册表为空, 父进程在飞 job 的文件对它不可见, 收紧保留
# 策略时会被跨进程误删。父进程 spawn worker 时打 MT_BACKTEST_WORKER_CHILD=1
# 标记 (见 _build_worker_env), 见标即跳过 import 期清理。
if not env_bool("MT_BACKTEST_WORKER_CHILD", default=False):
    _prune_results_dir()


def _atomic_write_text(path: Path, text: str) -> None:
    """BR-05 (审计 2026-09-15): tmp+replace 原子写文本 — 报告文件收口.

    与 _save_results / worker 结果文件的既有原子口径一致 (AUDIT-2026-07-17 B-06
    同型); 旧实现 write_text 直写, 进程崩溃留半截报告文件, 前端按 URL 直取时
    拿到损坏 JSON。失败时清理 tmp 残留后重抛, 由调用方既有 except 降级。
    """
    tmp = Path(str(path) + ".tmp")
    try:
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink(missing_ok=True)
        raise


def _replace_with_permission_retry(src: Path, dst: Path, *, max_retries: int = 5) -> None:
    """OLD1 修复 (审计 2026-09-15): os.replace 遇 PermissionError 短重试.

    Windows 上杀毒/索引器可能短暂锁定目标文件, replace 报 [WinError 5]
    拒绝访问; 与 ``execution/trade_channel._save_to_disk`` 同型指数退避
    (0.01*2^n 秒)。重试耗尽仍失败则重抛, 由调用方既有 except 降级。
    """
    attempts = max_retries if sys.platform == "win32" else 1
    for attempt in range(attempts):
        try:
            src.replace(dst)
            return
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time_mod.sleep(0.01 * (2**attempt))


def _save_results(job_id: str, result: dict[str, Any]) -> str | None:
    result.pop("_saved_manifest_confirmation", None)
    try:
        _validate_job_id_safe(job_id)  # P1-B1: 防路径穿越写文件
        attach_job_manifest(result, {**result, "job_id": job_id})
        save_path = _RESULTS_DIR / f"{job_id}.json"
        serializable = {
            "job_id": result.get("job_id", job_id),
            "status": result.get("status", "UNKNOWN"),
            # 2.1 (2026-08-04): 失败诊断字段随结果持久化 — 旧白名单丢弃
            # error/error_code/error_hint, 超时/取消等 FAILED 终态重启后无法诊断.
            "error": result.get("error"),
            "error_code": result.get("error_code"),
            "error_hint": result.get("error_hint"),
            "metrics": result.get("metrics", {}),
            "equity_curve": result.get("equity_curve", []),
            "trades": result.get("trades", []),
            "order_events": result.get("order_events", []),
            "strategy_id": result.get("strategy_id", ""),
            "symbol": result.get("symbol", ""),
            # G2 (2026-08-26): 资金口径与身份披露持久化 (账户管理 SPEC §4.5)
            "initial_capital": result.get("initial_capital"),
            "trader_id": result.get("trader_id"),
            "parameters": result.get("parameters", {}),
            "venue_config": result.get("venue_config", {}),
            "fill_model": result.get("fill_model"),
            "latency_model": result.get("latency_model"),
            "data_type": result.get("data_type"),
            "query_snapshot_hash": result.get("query_snapshot_hash"),
            "content_snapshot_hash": result.get("content_snapshot_hash"),
            "manifest_hash": result.get("manifest_hash"),
            "data_snapshot": result.get("data_snapshot"),
            # P0-06 回放合同：订单/成交/持仓/现金/权益终态与已平仓盈亏序列
            # 必须随结果封套交付，否则回放无法比较状态层，只能落到 BLOCKED。
            "terminal_state": result.get("terminal_state"),
            "realized_pnls": result.get("realized_pnls", []),
            "job_manifest": result["job_manifest"],
            "engine_kind": result.get("engine_kind"),
            "valuation_kind": result.get("valuation_kind"),
            "nt_engine_run": result.get("nt_engine_run"),
            "risk_engine_bypass": result.get("risk_engine_bypass"),
            "research_only": result.get("research_only"),
            "diagnostic_only": result.get("diagnostic_only"),
            "tradable_nav_available": result.get("tradable_nav_available"),
            "promotion_allowed": result.get("promotion_allowed"),
            "promotion_requires": result.get("promotion_requires"),
            "reproducibility_status": result.get("reproducibility_status"),
            # 合并说明 (2026-08-06): D4 与 2.1 双方各自将 error/error_code/error_hint
            # 纳入白名单, 去重后保留上方 2.1 块 (内容一致)。
            "message": result.get("message"),
            "detail": result.get("detail"),
            # B3: 复权模式 (引擎取价口径) 持久化
            "adjust_mode": result.get("adjust_mode"),
            # B2: 成交价假设 (fill 价格基准) 持久化
            "fill_price_mode": result.get("fill_price_mode"),
            # V2.9.1: 多策略并发
            "strategies": result.get("strategies", []),
            "by_strategy": result.get("by_strategy", {}),
            "by_instrument": result.get("by_instrument", {}),
            # V2.10
            "per_venue_configs": result.get("per_venue_configs", {}),
            "exec_algorithms": result.get("exec_algorithms", []),
            # BE-03: 回测性能监控摘要 (CPU/内存/IO)
            "perf_monitor": result.get("perf_monitor", {}),
            # P1 (2026-08-28): universe 数据源质量持久化 (假码回测机械可辨)
            "universe_meta": result.get("universe_meta"),
            "universe_is_mock": result.get("universe_is_mock", False),
            # P0 修复 (2026-08-04): 数据来源质量标识与数据周期持久化,
            # 前端据此展示"合成数据"警示与回测周期口径.
            "data_quality": result.get("data_quality", {"origin": "real", "warnings": []}),
            "data_period": result.get("data_period"),
            "data_warnings": result.get("data_warnings", []),
            # B4 修复 (审计 2026-09-15): universe 与 run_trace_id 此前被白名单
            # 丢弃 (WS 终态帧有而持久化无) — universe 丢则存档无法复现股票池
            # 回测口径, run_trace_id 丢则 trace 全链路关联断链。
            "universe": result.get("universe"),
            "run_trace_id": result.get("run_trace_id"),
        }
        # AUDIT-2026-07-17 B-06 修复: JSON 走 tmp+replace 原子写, 与下方 CSV 路径
        # 口径一致. 旧实现 ``save_path.write_text(...)`` 直写非原子: 进程崩溃会留
        # 半截损坏 JSON, 后续读取解析失败.
        json_tmp = save_path.with_suffix(".tmp")
        try:
            json_tmp.write_text(
                json.dumps(serializable, ensure_ascii=False, indent=2, allow_nan=False),
                encoding="utf-8",
            )
            # OLD1 修复 (审计 2026-09-15): PermissionError (WinError 5) 短重试 —
            # 旧实现 replace 一次失败即整体放弃, JSON 未落盘且 DB 旁路被跳过,
            # job 已发 DONE 但磁盘/DB 两手皆空。
            _replace_with_permission_retry(json_tmp, save_path)
        except Exception:
            if json_tmp.exists():
                json_tmp.unlink(missing_ok=True)
            raise

        trades = result.get("trades", [])
        if trades and len(trades) > 0:
            csv_path = _RESULTS_DIR / f"{job_id}_trades.csv"
            csv_tmp = csv_path.with_suffix(".tmp")
            import csv

            # B3 修复 (审计 2026-09-15): fieldnames 取全行键并集 (首现序保持) —
            # 旧实现 trades[0].keys() 在行间键集不一致时抛 ValueError
            # ("dict contains fields not in fieldnames") 中断整个保存,
            # JSON 已落盘但 CSV 与 DB 旁路双双被跳过。
            fieldnames = list(dict.fromkeys(k for t in trades if isinstance(t, dict) for k in t))
            try:
                with open(csv_tmp, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=fieldnames)
                    writer.writeheader()
                    writer.writerows(trades)
                _replace_with_permission_retry(csv_tmp, csv_path)
            except Exception:
                if csv_tmp.exists():
                    csv_tmp.unlink(missing_ok=True)
                raise

        # 2.6 (2026-08-04): 每 _PRUNE_EVERY 次保存触发一次结果目录保留策略清理
        global _SAVE_COUNT
        _SAVE_COUNT += 1
        if _SAVE_COUNT % _PRUNE_EVERY == 0:
            _prune_results_dir()

        # F7 修复 (2026-08-05): DB 旁路交付 — 结果落盘 JSON 的同时, 把全量 result
        # (与磁盘文件同口径的 serializable 投影) 写入共享 SQLite 的
        # backtest_jobs.result 列 (Engine/Web 同库). Web 侧
        # GET /api/backtest/result/{job_id} 已有 DB fallback (backtest_jobs.py),
        # 终态帧因超帧限被降级 (result_truncated=true) 时前端仍能取回完整
        # equity_curve/trades. 写库失败仅 warning 不阻断 (主链路已落盘文件).
        try:
            from my_trader_pkg.engine.persistence import BacktestJobRepo

            BacktestJobRepo.upsert_result(job_id, serializable)
        except (OSError, sqlite3.Error, TypeError, ValueError, RuntimeError) as e:
            # 旁路失败不得破坏主链路 (主链路已落盘文件). 宽容捕获 RuntimeError
            # 等通用异常 (例: 测试中 monkeypatch 抛 RuntimeError 模拟 DB 锁;
            # 真实场景 DB 客户端内部也可能抛 RuntimeError 而不是 sqlite3.Error).
            logger.warning(f"F7 DB 旁路写入失败 job={job_id}: {e}")

        result["_saved_manifest_confirmation"] = {
            "job_id": job_id,
            "status": result.get("status"),
            "sha256": stable_hash(result["job_manifest"]),
        }
        logger.info(f"回测结果已保存 job={job_id} path={save_path}")
        return str(save_path)
    except Exception as e:
        logger.warning(f"回测结果保存失败 job={job_id}: {e}")
        return None


# ----------------------------------------------------------------------
# F7 修复 (2026-08-05): 终态事件防丢 — 终态帧超帧限降级重发
# ----------------------------------------------------------------------
#
# 缺陷链: 完整 result (equity_curve+trades+metrics) 整体走 IPC 事件
# EVT_BACKTEST_UPDATE; encode_frame 超 MAX_FRAME_SIZE 抛 ValueError, 而
# engine_server._enqueue_event 捕获后仅 warning 直接 return (不入 EventBuffer,
# 重连重放也补不回). 且编码发生在事件循环线程 (publish_event 只做
# call_soon_threadsafe), 调用方拿不到任何异常 → 必须“发送前预估大小”
# 主动降级, 不能依赖异常捕获.

# 终态集合: 仅这些帧承载完整结果, 是降级重发的目标; 中间进度帧不动.
_TERMINAL_STATUSES = frozenset({"DONE", "FAILED", "CANCELLED"})

# 预估安全边际: 为信封 (type/seq) 与 JSON 转义开销预留 10% 余量.
# MAX_FRAME_SIZE 可经 env/ConfigManager 调整 (ipc.messages 模块级变量),
# 必须运行时动态读取, 不得在 import 期缓存.
_FRAME_BUDGET_RATIO = 0.9

# 终态帧大字段分级裁剪顺序: 先去 trades, 再裁 equity_curve,
# 最后才动其余可由结果文件重建的派生字段.
_LARGE_RESULT_FIELDS = ("trades", "equity_curve", "order_events", "by_strategy", "by_instrument")

# 极端兜底最小终态字段集: 全部大字段裁完仍超预算时只保留这些.
_MINIMAL_TERMINAL_FIELDS = (
    "job_id",
    "status",
    "metrics",
    "error",
    "error_code",
    "error_hint",
    "data_quality",
    "data_period",
    "data_warnings",
    "query_snapshot_hash",
    "content_snapshot_hash",
    "manifest_hash",
    "job_manifest",
    "job_manifest_sha256",
    "result_truncated",
    "engine_kind",
    "valuation_kind",
    "nt_engine_run",
    "risk_engine_bypass",
    "research_only",
    "diagnostic_only",
    "tradable_nav_available",
    "promotion_allowed",
    "promotion_requires",
    "data_snapshot",
    "reproducibility_status",
    "strategy_id",
    "symbol",
)


def _estimate_payload_bytes(payload: dict[str, Any]) -> int:
    """F7: 预估 payload 的 JSON 序列化长度 (保守上界).

    IPC 编码走 JSON 或 MsgPack: MsgPack 编码严格不大于 JSON, 故用 JSON
    长度做预算是保守上界 (最坏只是提前一点降级, 不会超限). 不可序列化
    时返回 -1, 由调用方退回原样发布 (encode 端自有错误口径).
    """
    try:
        return len(json.dumps(payload, ensure_ascii=False, default=str, allow_nan=False))
    except (TypeError, ValueError):
        return -1


def _shrink_terminal_result(result: dict[str, Any], budget: int) -> dict[str, Any]:
    """F7: 分级裁剪终态 result 直至预估大小落入 budget, 返回副本不改原 dict.

    裁剪顺序见 :data:`_LARGE_RESULT_FIELDS`; 裁剪后必带契约字段
    ``result_truncated: true`` (与前端约定: 见之则走 DB 旁路取完整结果).
    """
    validate_job_manifest(result.get("job_manifest"), result=result)
    source = {k: v for k, v in result.items() if k != "_saved_manifest_confirmation"}
    source["job_manifest_sha256"] = stable_hash(result["job_manifest"])
    source["result_truncated"] = True
    shrunk = dict(source)
    for field in _LARGE_RESULT_FIELDS:
        est = _estimate_payload_bytes(shrunk)
        if 0 <= est <= budget:
            break
        shrunk.pop(field, None)
    # 极端兜底: 大字段裁完仍超预算 → 只保留最小终态字段集;
    # 若最小集仍超 (如 metrics 自身巨大) 则从最大字段继续裁,
    # 仅保留 job_id/status — 终态帧必达是第一目标 (防 job 卡 RUNNING).
    est = _estimate_payload_bytes(shrunk)
    if est < 0 or est > budget:
        shrunk = {k: source[k] for k in _MINIMAL_TERMINAL_FIELDS if source.get(k) is not None}
        for k in sorted(
            shrunk, key=lambda x: _estimate_payload_bytes({"v": shrunk[x]}), reverse=True
        ):
            if _estimate_payload_bytes(shrunk) <= budget:
                break
            if k in ("job_id", "status", "job_manifest_sha256", "result_truncated"):
                continue  # 身份、原封套摘要及截断声明不可裁
            shrunk.pop(k, None)
    if _estimate_payload_bytes(shrunk) > budget:
        raise ValueError("终态预算不足以容纳不可裁身份与封套摘要")
    return shrunk


def _publish_terminal_result(bridge: Any, result: dict[str, Any]) -> None:
    """F7: 终态帧统一发布入口 (DONE/FAILED/CANCELLED).

    1. 预估大小 ≤ MAX_FRAME_SIZE×0.9 → 原样发布完整 result;
    2. 超预算 → 降级为精简终态帧重发 (先去 trades 再裁 equity_curve),
       带 ``result_truncated: true``; 完整 result 已由 :func:`_save_results`
       的 DB 旁路写入, Web 侧可通过 /api/backtest/result/{job_id} 的
       DB fallback 取回, job 状态不再永久卡 RUNNING.

    非终态帧 (防御性调用) 原样发布, 不裁剪.
    """
    status = result.get("status")
    if status not in _TERMINAL_STATUSES:
        bridge.publish_backtest_update(result)
        return

    from my_trader_pkg.ipc import messages  # 惰性 import: 运行时读取可调的 MAX_FRAME_SIZE

    budget = int(messages.MAX_FRAME_SIZE * _FRAME_BUDGET_RATIO)
    manifest = result.get("job_manifest")
    # 异常/超时路径可能直接由 runner 构造最小 FAILED 结果，尚未经过
    # worker 的封套注入；若桥接装饰层已有本次运行的 pending manifest，
    # 在统一终态校验前补回同一身份，仍由 validate_job_manifest fail-closed。
    if not isinstance(manifest, dict):
        pending_manifest = (
            bridge._pending_manifest if isinstance(bridge, _TraceInjectingBridge) else None
        )
        if isinstance(pending_manifest, dict) and str(pending_manifest.get("run_id") or "") == str(
            result.get("job_id") or ""
        ):
            result["job_manifest"] = pending_manifest
            manifest = pending_manifest
    validate_job_manifest(manifest, result=result)
    if not isinstance(manifest, dict):
        raise ValueError("任务封套必须为对象")
    digest = stable_hash(manifest)
    confirmation = {"job_id": str(result.get("job_id") or ""), "status": status, "sha256": digest}
    if (
        result.get("_saved_manifest_confirmation") != confirmation
        and _save_results(confirmation["job_id"], result) is None
    ):
        from .backtest_errors import make_failed_result

        failed = make_failed_result(
            confirmation["job_id"], RuntimeError("回测结果未完整持久化，拒绝发布成功终态")
        )
        failed["job_manifest"] = build_job_manifest(
            {
                "job_id": confirmation["job_id"],
                "strategy_id": manifest["strategy_id"],
                "_execution_provenance": manifest["provenance"],
            },
            engine=manifest["engine"],
            semantic_mode=manifest["semantic_mode"],
            evidence_status="unverified",
        )
        failed["job_manifest_sha256"] = stable_hash(failed["job_manifest"])
        bridge.publish_backtest_update(failed)
        return
    payload = {k: v for k, v in result.items() if k != "_saved_manifest_confirmation"}
    payload["job_manifest_sha256"] = digest
    est = _estimate_payload_bytes(payload)
    if 0 <= est <= budget:
        bridge.publish_backtest_update(payload)
        return

    logger.warning(
        f"F7 终态帧超预算降级重发 job={result.get('job_id')} status={status} "
        f"est={est}B budget={budget}B (完整结果已走 DB 旁路)"
    )
    bridge.publish_backtest_update(_shrink_terminal_result(payload, budget))


def _build_exec_algorithm(algo_name: str) -> Any:
    """V2.10.2: 由 algo_name 构造 NT ExecAlgorithm 实例.

    内置支持:
    - ``TWAP`` (Time-Weighted Average Price) — 仓内 ``my_trader_pkg.execution.twap_exec``
      （复用 A 股切片算法 ``AShareExecAlgo`` 的薄子类）

    rc8 wheel 不随包提供 ``nautilus_trader.examples``，禁止再从该包导入（结构性红）；
    TWAP 缺省切片参数与回测价源由子类补齐，实盘 ``ASHARE_EXEC`` 显式参数路径不变。

    其他算法 (VWAP / Iceberg / POV) 暂未接入回测装配, 用户需自己实现并扩展此函数.
    """
    name = (algo_name or "").upper()
    if name == "TWAP":
        from my_trader_pkg.execution.twap_exec import TWAPExecAlgorithm

        return TWAPExecAlgorithm()
    logger.warning(f"未知执行算法: {algo_name!r}, 跳过 (内置仅支持 TWAP)")
    return None


def _expand_universe(job: dict[str, Any]) -> list[str] | None:
    """V2.12: 解析 job["universe"] 为 instrument_id list.

    Universe spec 格式:
    ``{"type": "predefined|industry|concept|custom", "value": ..., "max_size"?: int}``

    返回:
    - 解析成功: list[str] (1+ symbols)
    - 无 universe 字段: None (让调用方走单/多策略路径)
    - 解析失败: 空 list + warning (避免影响主流程)
    """
    universe = job.get("universe")
    if not universe or not isinstance(universe, dict):
        return None
    try:
        from my_trader_pkg.market.universes import UniverseSpec, resolve_universe_detailed

        spec = UniverseSpec(
            type=str(universe.get("type", "")),
            value=universe.get("value"),
            max_size=universe.get("max_size"),
        )
        syms, source, is_mock = resolve_universe_detailed(spec)
        # universe 数据源元信息写回 job (下划线前缀, 不进 job schema 校验面):
        # 假码回测必须机械可辨, 结果与报告据此标注可信度 (2026-08-28 审计裁决)
        job["_universe_meta"] = {
            "source": source,
            "is_mock": is_mock,
            "symbols_n": len(syms),
        }
        logger.info(
            f"[universe] {spec.type}={spec.value!r} 展开为 {len(syms)} 个 symbol "
            f"(source={source} is_mock={is_mock} max_size={spec.max_size})"
        )
        return syms
    except Exception as e:
        logger.warning(f"[universe] 展开失败 {universe}: {e}")
        return []


def _normalize_strategies(job: dict[str, Any]) -> list[dict[str, Any]]:
    """V2.9.1: 标准化 job 中的策略规格.

    支持三种输入 (按优先级):
    1. V2.12 新字段 universe + strategy_id: 把 strategy 应用到 universe 内所有 symbol
    2. V2.9.1 多策略 list: job.strategies = [{strategy_id, instrument_id, parameters}]
    3. 旧字段 (单策略): job.strategy_id + job.symbol + job.parameters

    返回 normalized list[StrategySpec].
    """
    # V2.12 优先: universe + base strategy → 展开为 N 个 spec
    universe_syms = _expand_universe(job)
    # AUDIT-2026-07-17 B-11 修复: 区分 None (无 universe 字段, 合法回退旧路径) 与
    # [] (展开失败, 应 fail-fast). 旧实现 `if universe_syms:` 把 [] 当 falsy 静默
    # 回退到单策略路径, 掩盖 universe 解析错误 (如自定义标的全部非法/展开异常).
    if universe_syms == [] and job.get("universe"):
        raise ValueError(
            f"universe 展开失败返回空列表, 拒绝静默回退单策略路径: universe={job.get('universe')!r}"
        )
    if universe_syms:
        base_sid = str(job.get("strategy_id") or "").strip()
        base_params = job.get("parameters") or {}
        if not isinstance(base_params, dict):
            base_params = {}
        # 多策略 list 给定时, 用其首项作为模板; 否则用旧字段
        specs_raw = job.get("strategies")
        if specs_raw and isinstance(specs_raw, list) and specs_raw:
            template = specs_raw[0]
            if isinstance(template, dict):
                base_sid = str(template.get("strategy_id") or base_sid)
                base_params = template.get("parameters") or base_params
        if not base_sid:
            logger.warning("[universe] universe 给定但 strategy_id 缺失, 退回旧路径")
        else:
            return [
                {"strategy_id": base_sid, "instrument_id": sym, "parameters": dict(base_params)}
                for sym in universe_syms
            ]

    specs_raw = job.get("strategies")
    if specs_raw and isinstance(specs_raw, list) and len(specs_raw) > 0:
        out = []
        for raw in specs_raw:
            if not isinstance(raw, dict):
                continue
            sid = str(raw.get("strategy_id") or "").strip()
            inst = str(raw.get("instrument_id") or raw.get("symbol") or "").strip()
            params = raw.get("parameters") or {}
            if not isinstance(params, dict):
                params = {}
            if sid and inst:
                out.append({"strategy_id": sid, "instrument_id": inst, "parameters": params})
        if out:
            return out

    # 回退到旧字段
    sid = str(job.get("strategy_id") or "").strip()
    inst = str(job.get("symbol") or "").strip() or "600000.XSHG"
    params = job.get("parameters") or {}
    if not isinstance(params, dict):
        params = {}
    if sid:
        return [{"strategy_id": sid, "instrument_id": inst, "parameters": params}]
    return []


def _build_strategy_from_spec(
    spec: dict[str, Any],
    data_type_override: str | None,
    order_id_tag: str | None = None,
    bar_period: str | None = None,
    trade_date: str | None = None,
    sizing_quantity: int | None = None,
) -> Any:
    """V2.9.1: 由 spec dict 构造 (entry, instrument, data_type, bar_type, config_instance, strategy_instance).

    抽离自旧 _run_backtest_sync 的单策略构造段, 便于多策略循环复用.

    H-08 修复 (2026-07-16): ``order_id_tag`` 用于多策略并发时给每个 strategy 注入
    唯一 tag, 避免 NT trader 内部 partition 冲突.

    C-M03 修复 (2026-07-16): ``parameters`` 合并前走 schema 白名单校验,
    仅允许 config_cls 已声明字段进入 ``config_kwargs``, 拒绝未知 key 防止绕过
    schema 校验引入污染字段.
    """
    from strategies.backtest_entries import ensure_backtest_registered
    from strategies.registry import get_entry

    sid = spec["strategy_id"]
    inst_id_str = spec["instrument_id"]
    parameters = spec["parameters"]

    # D2 防御 (2026-08-06): 构造 StrategyId 前的空值守卫 ——
    # 1) strategy_id 分段非法直接拒绝 (防 Rust panic);
    # 2) parameters 中的空串/null 值拒绝 (向导默认表单会把全部 schema 字段
    #    以空串提交, 如 strategy_id=""/order_id_tag="" —— 这些空值一旦进入
    #    config 构造会触发 NT Rust panic 或策略配置异常)。合法值 (非空字符串/
    #    0/False) 一律保留, 语义不变。
    _assert_nt_safe_strategy_id(sid)
    if isinstance(parameters, dict):
        _empty_keys = sorted(
            k for k, v in parameters.items() if v is None or (isinstance(v, str) and not v.strip())
        )
        if _empty_keys:
            raise ValueError(
                f"策略参数含空值字段 {_empty_keys}: 空串/null 参数不允许进入回测 "
                f"(会触发 NT StrategyId Rust panic 或策略配置异常), "
                f"请移除空字段或填写有效值后重试"
            )

    # R-BT-01 修复 (2026-07-26): 回测条目按需懒注册 —— strategies/__init__._register_all()
    # 只写入实盘工厂壳 (strategy_cls/config_cls=None, data_type="signal")，
    # 此前直接 get_entry 会撞壳 (get_type_hints(None) → worker exit 1, 回测 100% 失败)。
    ensure_backtest_registered(sid)
    entry = get_entry(sid)
    if entry is None:
        raise ValueError(f"未知策略: {sid}. 可用: {list(_get_registry().keys())}")

    strategy_cls = entry.strategy_cls
    config_cls = entry.config_cls
    data_type = data_type_override or entry.data_type

    instrument = make_instrument(inst_id_str)
    # 2026-08-04 datadir 改造: bar_period 非空时 BarType 与实际数据周期对齐;
    # 缺省维持单参调用（1-MINUTE 历史默认, legacy 路径行为不变）.
    # tick 级回测: bar_type 仅用于满足策略 config 的必填字段（tick 数据不产 bar,
    # 订阅 bar 的策略不会收到数据, 但 config 构造不得因缺参失败）.
    if data_type in ("bar", "tick"):
        bar_type = (
            make_bar_type(instrument.id, bar_period) if bar_period else make_bar_type(instrument.id)
        )
    else:
        bar_type = None

    config_kwargs: dict[str, Any] = {}
    hints = get_type_hints(config_cls)
    if "instrument_id" in hints:
        config_kwargs["instrument_id"] = instrument.id
    if "bar_type" in hints and bar_type is not None:
        config_kwargs["bar_type"] = bar_type

    pit_metadata = _resolve_listing_metadata(str(instrument.id))
    normalized_trade_date = str(trade_date or "").replace("-", "") or None
    listing_date = str(pit_metadata.get("listing_date") or "").replace("-", "") or None
    if listing_date and normalized_trade_date:
        cb_rules = classify_instrument_for_backtest(
            str(instrument.id), listing_date=listing_date, trade_date=normalized_trade_date
        )
    else:
        cb_rules = classify_instrument_for_backtest(str(instrument.id))
    if cb_rules.is_cb:
        config_kwargs.setdefault("price_precision", cb_rules.price_precision)
        config_kwargs.setdefault("price_increment", float(cb_rules.price_tick))
        if "lot_size" in hints:
            config_kwargs.setdefault("lot_size", cb_rules.lot_size)
        logger.info(
            f"回测可转债规则: symbol={inst_id_str} tick={cb_rules.price_tick} "
            f"t+0={cb_rules.t_plus_0} commission={cb_rules.commission_rate:.4f}"
        )

    # R-BT-01 修复 (2026-07-26): 回测默认参数（registry entry.default_params，如
    # trade_size 等必填项的兜底值）按 hints 白名单先行注入；用户 parameters 优先级
    # 更高（下方 update 覆盖）。此前 default_params 注册表有字段但构建路径从不消费。
    for k, v in (getattr(entry, "default_params", None) or {}).items():
        if k in hints:
            config_kwargs.setdefault(k, v)

    # C-M03 修复: parameters 走 schema 白名单校验, 仅允许 config_cls 已声明字段进入 config_kwargs.
    # configs/schema.py 的 ConfigSchema.VALIDATORS 是风控参数值域校验器, 不覆盖策略参数;
    # 策略参数 schema 由 config_cls 自身 type hints 定义, 故以 hints 为白名单权威源.
    if parameters:
        allowed_keys = set(hints.keys())
        filtered_params: dict[str, Any] = {}
        rejected_keys: list[str] = []
        for k, v in parameters.items():
            if k in allowed_keys:
                filtered_params[k] = v
            else:
                rejected_keys.append(k)
        if rejected_keys:
            logger.warning(
                f"参数 {rejected_keys} 不在 config_cls={config_cls.__name__} 字段集合内, "
                f"已拒绝合并 (避免绕过 schema 校验); spec={spec}"
            )
        config_kwargs.update(filtered_params)

    # GAP-08：sizing 在构造 immutable NT StrategyConfig 前落入策略的真实下单字段，
    # 随后由原有 order_factory 进入 BacktestEngine；不通过改写 NT 对象或旁路风控。
    if sizing_quantity is not None:
        if "trade_size" in hints:
            from decimal import Decimal

            config_kwargs["trade_size"] = Decimal(str(sizing_quantity))
        elif "order_quantity" in hints:
            config_kwargs["order_quantity"] = int(sizing_quantity)
        else:
            raise ValueError(
                f"sizing_method 已请求，但策略 {sid!r} 没有可接线的 trade_size/order_quantity 字段"
            )

    # H-08 修复: 多策略并发时给每个 strategy 注入唯一 order_id_tag,
    # 避免 NT trader 内部 partition 'BT-<job>-IDX' 冲突. 单策略时也接受显式 tag.
    # order_id_tag 在 parameters 之后注入, 优先级高于 parameters 防止覆盖.
    if order_id_tag is not None and "order_id_tag" in hints:
        config_kwargs["order_id_tag"] = order_id_tag

    strategy_config = config_cls(**config_kwargs)
    strategy_instance = strategy_cls(config=strategy_config)
    return entry, instrument, data_type, bar_type, strategy_instance


# BE-03 修复 (2026-07-21): 回测性能监控, 收集 CPU/内存/IO 使用指标.
# 在子进程模式下监控子进程资源, 线程模式下监控当前进程资源.
class _BacktestPerfMonitor:
    """回测性能监控器, 定时采集 CPU/内存/IO 指标."""

    def __init__(self, job_id: str, pid: int | None = None, interval: float = 1.0):
        self._job_id = job_id
        self._pid = pid
        self._interval = interval
        self._stop_event = threading.Event()
        self._samples: list[dict[str, Any]] = []
        self._thread: threading.Thread | None = None
        self._started_at: float = 0.0
        self._finished_at: float = 0.0

    @property
    def samples(self) -> list[dict[str, Any]]:
        return list(self._samples)

    def start(self) -> None:
        self._started_at = time_mod.time()
        self._thread = threading.Thread(target=self._collect_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()
        self._finished_at = time_mod.time()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def summary(self) -> dict[str, Any]:
        if not self._samples:
            return {
                "cpu_percent_avg": 0.0,
                "cpu_percent_max": 0.0,
                "memory_rss_mb_avg": 0.0,
                "memory_rss_mb_max": 0.0,
                "memory_percent_avg": 0.0,
                "memory_percent_max": 0.0,
                "duration_seconds": max(0.0, self._finished_at - self._started_at),
                "sample_count": 0,
            }
        cpu_vals = [s.get("cpu_percent", 0.0) for s in self._samples]
        rss_vals = [s.get("memory_rss_mb", 0.0) for s in self._samples]
        mem_pct_vals = [s.get("memory_percent", 0.0) for s in self._samples]

        def _safe_avg(vals: list[float]) -> float:
            return round(sum(vals) / len(vals), 2) if vals else 0.0

        return {
            "cpu_percent_avg": _safe_avg(cpu_vals),
            "cpu_percent_max": round(max(cpu_vals), 2) if cpu_vals else 0.0,
            "memory_rss_mb_avg": _safe_avg(rss_vals),
            "memory_rss_mb_max": round(max(rss_vals), 2) if rss_vals else 0.0,
            "memory_percent_avg": _safe_avg(mem_pct_vals),
            "memory_percent_max": round(max(mem_pct_vals), 2) if mem_pct_vals else 0.0,
            "duration_seconds": round(max(0.0, self._finished_at - self._started_at), 2),
            "sample_count": len(self._samples),
        }

    def _collect_loop(self) -> None:
        try:
            import psutil
        except ImportError:
            logger.debug(f"BE-03 perf monitor job={self._job_id}: psutil 未安装, 跳过")
            return

        try:
            if self._pid is not None:
                proc = psutil.Process(self._pid)
            else:
                proc = psutil.Process(os.getpid())
        except (psutil.NoSuchProcess, psutil.Error) as e:
            logger.debug(f"BE-03 perf monitor job={self._job_id}: 无法获取进程: {e}")
            return

        while not self._stop_event.is_set():
            try:
                cpu = proc.cpu_percent(interval=None)
                mem = proc.memory_info()
                mem_pct = proc.memory_percent()
                io_counters = None
                with contextlib.suppress(AttributeError, psutil.Error):
                    io_counters = proc.io_counters()  # Linux only

                sample: dict[str, Any] = {
                    "timestamp": time_mod.time(),
                    "cpu_percent": round(cpu, 2),
                    "memory_rss_mb": round(mem.rss / 1024 / 1024, 2),
                    "memory_vms_mb": round(mem.vms / 1024 / 1024, 2),
                    "memory_percent": round(mem_pct, 2),
                }
                if io_counters is not None:
                    sample["io_read_mb"] = round(io_counters.read_bytes / 1024 / 1024, 2)
                    sample["io_write_mb"] = round(io_counters.write_bytes / 1024 / 1024, 2)

                self._samples.append(sample)
            except (psutil.NoSuchProcess, psutil.Error):
                break
            except Exception as e:
                # C6 修复 (审计 2026-09-15): 兜底分支不再纯 pass 静默吞 —
                # 持续采样失败 (如权限/内核计数器异常) 至少 debug 留痕可诊断。
                logger.debug(f"BE-03 perf 采样失败 job={self._job_id}: {e}")

            self._stop_event.wait(self._interval)


# AC-20260725-03 收敛: worker 解释器选择走 ConfigManager 权威源 (schema 键
# backtest.python_exe, env 映射 MT_BACKTEST_PYTHON_EXE), 替代 os.environ 直读——
# 直读时 ConfigManager 看不到该配置, yaml/runtime 覆盖静默失效 (同 C-M01 问题类)。
def _derive_venv_python_exe() -> str | None:
    """从 sys.prefix 推导 venv 内解释器, 推导失败返回 None.

    2026-08-04 ENGINE_CRASH 修复: uv venv / Windows launcher 场景下
    ``sys.executable`` 可能解析为裸 uv 解释器 (…\\uv\\python\\cpython-x\\python.exe),
    该路径没有 venv site-packages → worker 子进程立即 ``ModuleNotFoundError:
    nautilus_trader``、0.5s 退出码 1。真在 venv 里 (sys.prefix != sys.base_prefix)
    时优先用 sys.prefix 下的 python.exe。
    """
    if sys.prefix == sys.base_prefix:
        return None  # 不在 venv 内, 不推导
    prefix = Path(sys.prefix)
    # Windows venv: Scripts/python.exe; POSIX venv: bin/python
    for candidate in (prefix / "Scripts" / "python.exe", prefix / "bin" / "python"):
        if candidate.exists():
            return str(candidate)
    return None


def _resolve_worker_python_exe() -> str:
    """确定回测 worker 子进程解释器.

    取值顺序: ``ConfigManager.get_str("backtest.python_exe")`` (env MT_BACKTEST_PYTHON_EXE
    经 schema 注册映射) → 从 sys.prefix 推导 venv 内 python (2026-08-04 修复,
    避免裸回退 sys.executable 落到无 site-packages 的 uv 裸解释器) → 推导失败
    才回退 ``sys.executable`` 并打显著 warning 提醒显式配置。
    """
    try:
        from my_trader_pkg.configs import get_config

        exe = (get_config().get_str("backtest.python_exe", "") or "").strip()
        if exe:
            return exe
    except ImportError:
        logger.debug("ConfigManager 不可用，解释器回退 sys.prefix: %r", sys.prefix, exc_info=True)
        pass
    derived = _derive_venv_python_exe()
    if derived:
        return derived
    logger.warning(
        "回测 worker 解释器: 无法从 sys.prefix 推导 venv 内 python (sys.prefix=%s), "
        "回退 sys.executable=%s —— 若它是裸 uv/launcher 解释器, worker 子进程将因 "
        "缺少 nautilus_trader 直接崩溃; 建议显式配置 backtest.python_exe / MT_BACKTEST_PYTHON_EXE",
        sys.prefix,
        sys.executable,
    )
    return sys.executable


# D4 修复 (2026-08-05): 单次回测子进程总超时权威源 = schema 键
# backtest.timeout_s (env 映射 MT_BACKTEST_TIMEOUT_S, 默认 1800s), 与
# _resolve_worker_python_exe 同一 ConfigManager 收敛模式 (yaml/runtime 覆盖可见)。
def _resolve_backtest_timeout_s() -> int:
    """解析单次回测子进程总超时 (秒).

    ``<=0`` 表示不设超时 (保留旧的无限等待行为, 仅供显式配置场景);
    正值时 poll 循环到期后走现有 SIGTERM→SIGKILL 升级路径终止子进程,
    任务置 FAILED (error_code=TIMEOUT), 防止 worker/xtquant 挂死导致
    任务永久 RUNNING。
    """
    return env_int("MT_BACKTEST_TIMEOUT_S", 1800)


def _probe_worker_interpreter(python_exe: str) -> str | None:
    """spawn 前探测目标解释器能否 import nautilus_trader.

    成功返回 None; 失败返回可直接落结果的中文错误信息 (fail-fast)——
    不等子进程 0.5s 崩溃后才拿到不透明的 ENGINE_CRASH。
    """
    try:
        cp = subprocess.run(
            [python_exe, "-c", "import nautilus_trader"],
            capture_output=True,
            check=False,
            timeout=60,
        )
    except Exception as e:
        return f"回测 worker 解释器探测失败 ({python_exe}): {e}"
    if cp.returncode == 0:
        return None
    tail = (cp.stderr or b"")[-800:].decode("utf-8", errors="replace")
    return (
        f"回测 worker 解释器无法导入 nautilus_trader ({python_exe}), "
        f"请确认该解释器安装了项目 venv 依赖 (或显式配置 backtest.python_exe)。"
        f"stderr 尾部: {tail}"
    )


def _build_worker_env() -> dict[str, str]:
    """构造 worker 子进程环境: PYTHONPATH 只含 my_trader/ 仓库根。

    已有 PYTHONPATH 排在前面，便于测试用影子包覆盖；仓库根垫底保证
    ``import my_trader_pkg`` 可解析。禁止再插入 my_trader_pkg/ 或 adapters/。

    BR-04 (审计 2026-09-15): 打 ``MT_BACKTEST_WORKER_CHILD=1`` 标记 — worker
    import backtest_runner 时的模块级 prune 见标即跳, 防跨进程误删父进程在飞
    job 的结果/临时文件。
    """
    repo_root = str(Path(__file__).resolve().parent.parent.parent)
    env = dict(os.environ)
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{existing}{os.pathsep}{repo_root}" if existing else repo_root
    env["MT_BACKTEST_WORKER_CHILD"] = "1"
    return env


# OLD3 修复 (审计 2026-09-15): worker 自举引导代码 — 先把仓库根插入
# sys.path 再用 runpy 以 __main__ 加载 worker 模块。旧实现 ``-m`` 依赖
# PYTHONPATH (注入时机在解释器启动期); 打包终端用 python-embed 带 ._pth
# (isolated 模式) 时 PYTHONPATH 被忽略 (见统一规则库
# ci_gate_wiring_pitfalls.md G-2), ``-m my_trader_pkg...`` 在导入期即
# ModuleNotFoundError, worker 模块内的 _ensure_sys_path 无从自举。
# -c 引导的 sys.path.insert 是运行期注入, isolated 模式同样生效。
_WORKER_BOOTSTRAP_CODE = (
    "import sys, runpy; "
    "sys.argv.pop(0); "  # 去掉 python -c 的 argv[0] ('-c'), 否则残留会被 argparse 当未知参数
    "sys.path.insert(0, sys.argv[0]); "  # argv[0]=仓库根, 只读不 pop (防求值顺序回插)
    "runpy.run_module(sys.argv.pop(1), run_name='__main__')"  # 弹出模块名, 剩余透传 worker 参数
)


def _worker_command(python_exe: str, job_file: Path, parent_pid: int | None = None) -> list[str]:
    """BR-03 (审计 2026-09-15): worker 子进程命令行构造 (抽出便于钉子覆盖).

    ``parent_pid`` 非空时透传 — worker 侧父存活看门狗据此在 Engine 进程
    崩溃后自行退出, 不留孤儿进程烧 CPU。
    OLD3 (审计 2026-09-15): 命令形态改为 ``-c 引导 + runpy`` — argv[0] 为
    仓库根 (sys.path 自举), argv[1] 为 worker 模块名, 其后透传 worker 参数。
    """
    repo_root = str(Path(__file__).resolve().parent.parent.parent)
    cmd = [
        python_exe,
        "-c",
        _WORKER_BOOTSTRAP_CODE,
        repo_root,
        "my_trader_pkg.adapters._backtest_worker",
        "--job-file",
        str(job_file),
    ]
    if parent_pid is not None:
        cmd += ["--parent-pid", str(parent_pid)]
    return cmd


def _venue_bool(value: Any) -> bool:
    """C4 修复 (审计 2026-09-15): venue_config 布尔字段的防御性解析.

    核实结论: Web 主路径经 IPC JSON 传参, 真 bool 类型原样保留, ``bool()``
    恒等; 但手工构造的 job/直调路径可能带字符串 (如 "false") — 旧实现
    ``bool("false")`` 恒 True 静默反转语义。字符串按 env_bool 同词汇表
    (复用 env_utils._TRUE_SET/_FALSE_SET 单一权威) 解析, 其余类型维持
    旧 ``bool()`` 口径不变。
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        v = value.strip().lower()
        if v in _FALSE_SET:
            return False
        if v in _TRUE_SET:
            return True
    return bool(value)


def _open_worker_log(path: Path) -> Any:
    """C7 修复 (审计 2026-09-15): worker.log 以截断模式打开.

    旧实现 ``"ab"`` 追加 — 同 job_id 重试 (UUID 碰撞/测试 fixture 复用/
    桌面端重试) 时新旧两轮日志拼接, 退出后取尾诊断读到上一轮内容误导
    排障。改为 ``"wb"`` 每轮重写; 无缓冲口径不变 (stdout 重定向直写)。
    """
    return open(path, "wb", buffering=0)


def _cleanup_subprocess_tmp_files(
    job_file: Path,
    result_file: Path,
    progress_file: Path,
    worker_log_path: Path,
    final_status: str | None,
) -> None:
    """清理子进程临时文件。

    worker.log 仅 DONE (成功) 任务清理; FAILED/CANCELLED 保留供诊断
    (2026-08-04 修复: 原无条件 unlink 导致失败任务丢失唯一诊断证据)。
    result_file 的 .tmp 属 worker 原子写半成品残留 (写后 replace 前被杀
    场景, 任务 #1), 任何状态都清理。
    """
    files: list[Path] = [job_file, result_file, progress_file, result_file.with_suffix(".tmp")]
    if final_status == "DONE":
        files.append(worker_log_path)
    for f in files:
        try:
            if f.exists():
                f.unlink()
        except OSError:
            logger.debug("子进程临时文件清理失败，保留残留继续: %r", f, exc_info=True)
            pass


def _annotate_failed_result_with_log(result: dict[str, Any], worker_log_path: Path) -> None:
    """失败结果 error_hint 附上保留的 worker.log 路径 (仅 FAILED 且日志存在时)。"""
    if result.get("status") != "FAILED":
        return
    try:
        if not worker_log_path.exists():
            return
    except OSError:
        return
    hint = str(result.get("error_hint") or "")
    result["error_hint"] = (hint + f"\n诊断日志已保留: {worker_log_path}").strip()


# BE-01 修复 (2026-07-21): 子进程回测执行, 支持运行中真正中断.
def _run_backtest_subprocess(job: dict[str, Any], bridge: Any) -> None:
    """在子进程中运行回测, 支持 cancel 时 SIGTERM/SIGKILL 真正中断.

    与 _run_backtest_sync 的差异:
    - 回测在独立子进程执行, NT engine.run() 阻塞只影响子进程
    - 父进程可随时终止子进程, 实现真正的运行中取消
    - 结果通过临时 JSON 文件传递
    - 性能监控通过 psutil 采集子进程 CPU/内存/IO
    """
    job_id = job["job_id"]
    cancel_event = _CANCEL_EVENTS.get(job_id)
    # run_trace_id 贯穿: _run_with_admission 已归一写回 job dict (含兜底生成).
    run_trace_id = str(job.get("run_trace_id") or "")
    if not isinstance(bridge, _TraceInjectingBridge):
        bridge = _TraceInjectingBridge(bridge, run_trace_id, job)

    bridge.publish_backtest_update({"job_id": job_id, "status": "RUNNING", "progress": 0.0})
    logger.info(f"BE-01 子进程回测开始 job={job_id} run_trace_id={run_trace_id}")

    # 确定 Python 解释器路径（AC-20260725-03: 走 ConfigManager, schema backtest.python_exe）
    # 2026-08-04: 解释器探测提前到写 job 文件之前 —— 探测失败直接 fail-fast
    # 带清晰中文错误, 不留孤儿临时文件。
    python_exe = _resolve_worker_python_exe()
    _probe_err = _probe_worker_interpreter(python_exe)
    if _probe_err is not None:
        logger.error(f"BE-01 worker 解释器探测失败 job={job_id}: {_probe_err}")
        from .backtest_errors import make_failed_result

        # BR-01 (审计 2026-09-15): 探测失败终态同样落盘 + 走 F7 统一入口 —
        # 旧实现只 publish 帧不落盘不走 F7, Engine 重启后该 job 无任何磁盘/DB
        # 旁路痕迹, 解释器错配问题只能翻日志诊断。
        _failed_probe = make_failed_result(job_id, RuntimeError(_probe_err))
        if run_trace_id:
            _failed_probe.setdefault("run_trace_id", run_trace_id)
        _save_results(job_id, _failed_probe)
        _publish_terminal_result(bridge, _failed_probe)
        # S-1 (独立审计复核 2026-09-15): 早退分支先于大 try/finally, 注册表条目
        # (_CANCEL_EVENTS/_THREADS) 须在此主动摘除, 否则内存缓慢增长且
        # cancel_backtest 对已完成 job 误报「正在终止」。
        _cleanup_admission_registry(job_id)
        return

    # 写入 job 到临时文件
    job_file = _RESULTS_DIR / f"_bt_job_{job_id}.json"
    result_file = Path(str(job_file) + ".result.json")
    progress_file = Path(str(job_file) + ".progress.json")
    # worker.log 路径提到 try 之前定义: finally 清理要用, 避免早期异常时未定义
    worker_log_path = _RESULTS_DIR / f"{job_id}.worker.log"
    # 最终状态追踪: finally 据此决定是否保留 worker.log (仅 DONE 清理)
    _final_status: str | None = None
    try:
        _validate_job_id_safe(job_id)
        job_file.write_text(
            json.dumps(job, ensure_ascii=False, default=str, allow_nan=False), encoding="utf-8"
        )
    except Exception as e:
        logger.exception(f"BE-01 写入 job 文件失败 job={job_id}")
        from .backtest_errors import make_failed_result

        failed = make_failed_result(job_id, e)
        # BR-01 (审计 2026-09-15): 落盘与 F7 统一入口对齐 (与探测失败分支同口径)
        if run_trace_id:
            failed.setdefault("run_trace_id", run_trace_id)
        _save_results(job_id, failed)
        # F7: FAILED 终态帧统一走降级重发入口 (小帧时行为不变)
        _publish_terminal_result(bridge, failed)
        # S-1 (独立审计复核 2026-09-15): 同探测失败分支 — 早退须摘注册表
        _cleanup_admission_registry(job_id)
        return

    proc: subprocess.Popen | None = None
    perf_monitor: _BacktestPerfMonitor | None = None

    try:
        # R-BT-04 修复 (2026-07-26 实测): worker stdout/stderr 不再走 PIPE。
        # 旧实现 stdout/stderr=PIPE 且父进程只在子进程退出后才 read ——
        # Windows 匿名管道 ~64KB 缓冲，worker 打满配置/逐 bar 日志远超此量，
        # 子进程写端一旦堵死、父进程又在等退出 → 双端死锁，任务永远 RUNNING。
        # 改为写入 per-job 日志文件（无缓冲上限），退出后从文件取尾做诊断。
        # 文件句柄在 Popen 时被子进程继承复制，父进程 spawn 后即可关闭写端
        with _open_worker_log(worker_log_path) as worker_log:
            # 启动子进程 (PYTHONPATH 含仓库根, 与 worker 自注入口径统一)
            # BR-03 (审计 2026-09-15): 透传 --parent-pid, worker 父存活看门狗
            # 在 Engine 崩溃后自行退出, 不留孤儿进程。
            proc = subprocess.Popen(
                _worker_command(python_exe, job_file, parent_pid=os.getpid()),
                stdout=worker_log,
                stderr=subprocess.STDOUT,
                text=False,
                env=_build_worker_env(),
            )
        with _JOBS_LOCK:
            _SUBPROCESSES[job_id] = proc

        # BE-03: 启动性能监控 (监控子进程 PID)
        perf_monitor = _BacktestPerfMonitor(job_id, pid=proc.pid, interval=1.0)
        perf_monitor.start()

        bridge.publish_backtest_update(
            {
                "job_id": job_id,
                "status": "RUNNING",
                "progress": 0.05,
                "stage": "loading_data",
                "stage_message": "加载数据",
            }
        )

        # 观察项登记 (2026-08-04 回测运行时审计): Windows 平台 Popen.terminate() 实际即
        # TerminateProcess 硬杀, 无信号语义, worker 的 SIGTERM handler 不会触发,
        # 5 秒宽限期在 Windows 上为空转; POSIX 上宽限语义正常。属平台语义事实,
        # 功能可用 (取消能生效), 仅文档化不改行为。
        # 轮询子进程状态, 同时检查 cancel_event + B4 progress 旁路
        poll_interval = 0.5
        sigterm_sent = False
        timeout_hit = False
        sigkill_deadline: float | None = None
        _SIGTERM_GRACE_SEC = 5.0
        last_progress_sig: tuple[Any, ...] = ()
        # 合并解冲突 (2026-08-04): 两套超时 deadline 同源统一 —
        # 2.1 全局上限 _BACKTEST_TIMEOUT_SEC (MT_BACKTEST_TIMEOUT_SEC) 与
        # 任务 #1 per-job 解析 _resolve_job_timeout_sec (env MT_BACKTEST_JOB_TIMEOUT
        # 默认 3600, job["timeout_sec"] 正数覆盖) 取严 (较小值) 作为唯一 deadline.
        # timed_out_v21 记录触发来源: 分类阶段据此区分 error_code
        # (BACKTEST_TIMEOUT vs TIMEOUT), 两套契约各自保持.
        timeout_sec = _resolve_job_timeout_sec(job)
        # B5 修复 (审计 2026-09-15): 2.1 上限经 _effective_v21_timeout_sec 取有效值
        # (<=0 视为关闭 → inf, 不参与取严) — 旧实现 min(0, timeout_sec)=0 把
        # 所有子进程回测秒杀为 BACKTEST_TIMEOUT。
        timeout_deadline = time_mod.time() + min(_effective_v21_timeout_sec(), timeout_sec)
        timed_out = False
        timed_out_v21 = False

        # D4 修复 (2026-08-05): 单次回测子进程总超时守卫。
        # 旧 poll 循环 ``while proc.poll() is None`` 无 deadline, worker/xtquant
        # 挂死时任务永久 RUNNING (walkforward/grid 有 30min 超时, 单跑没有)。
        # 现引入可配置总超时 (schema backtest.timeout_s / env
        # MT_BACKTEST_TIMEOUT_S, 默认 1800s, <=0 关闭); 超时复用现有
        # SIGTERM 5s→SIGKILL 升级路径终止子进程, 退出后结果置 FAILED
        # (error_code=TIMEOUT, 与用户取消的 CANCELLED 区分)。
        timeout_s = _resolve_backtest_timeout_s()
        run_deadline: float | None = (
            time_mod.time() + float(timeout_s) if timeout_s and timeout_s > 0 else None
        )

        while proc.poll() is None:
            _now = time_mod.time()
            # D4: 总超时检查 —— 先于 cancel 与其它超时处理 (默认 1800s, 比
            # 2.1/任务#1 的 3600s 更严), 超时后不再接受 cancel 语义
            # (timeout_hit 标记使后续升级与终态都走 FAILED/TIMEOUT 而非 CANCELLED)。
            if run_deadline is not None and not timeout_hit and _now > run_deadline:
                logger.warning(
                    f"D4 回测 job={job_id} 超过总超时 {timeout_s}s, 发送 SIGTERM (pid={proc.pid})"
                )
                proc.terminate()
                sigterm_sent = True
                timeout_hit = True
                sigkill_deadline = _now + _SIGTERM_GRACE_SEC
                bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "FAILED",
                        "progress": 0.99,
                        "error": f"回测超过总超时 {timeout_s}s, 正在终止子进程",
                        "error_code": "TIMEOUT",
                    }
                )
            elif not timed_out and not sigterm_sent and _now > timeout_deadline:
                # 2.1: 任务级超时触发 — 走与取消相同的 terminate/kill 路径.
                # 归因: deadline 取 min(全局, per-job), 触发时刻无法区分来源,
                # 按 binding 上限归约 — 全局上限更严 (或相等) 归 2.1 契约
                # (BACKTEST_TIMEOUT), per-job timeout_sec 更严归任务 #1 (TIMEOUT).
                timed_out = True
                # B5: 2.1 关闭 (<=0) 时不得归因 BACKTEST_TIMEOUT (走 per-job TIMEOUT)
                timed_out_v21 = 0 < float(_BACKTEST_TIMEOUT_SEC) <= timeout_sec
                sigterm_sent = True
                sigkill_deadline = _now + _SIGTERM_GRACE_SEC
                logger.warning(
                    f"2.1 回测超时 job={job_id}: 超过 {_BACKTEST_TIMEOUT_SEC}s "
                    f"(MT_BACKTEST_TIMEOUT_SEC 可配), 发送 SIGTERM (pid={proc.pid})"
                )
                proc.terminate()
                bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "FAILED",
                        "progress": 0.95,
                        "error": (f"回测执行超时 (超过 {_BACKTEST_TIMEOUT_SEC}s), 正在终止子进程"),
                        "error_code": "BACKTEST_TIMEOUT",
                    }
                )
            elif (
                not timed_out
                and not timeout_hit
                and cancel_event
                and cancel_event.is_set()
                and not sigterm_sent
            ):
                logger.warning(f"BE-01 取消回测 job={job_id}: 发送 SIGTERM (pid={proc.pid})")
                proc.terminate()
                sigterm_sent = True
                sigkill_deadline = _now + _SIGTERM_GRACE_SEC
                bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "CANCELLED",
                        "progress": 0.5,
                        "error": "正在取消 (SIGTERM 已发送, 等待子进程退出)",
                        "error_code": "CANCELLED",
                    }
                )
            elif sigterm_sent and sigkill_deadline is not None and _now > sigkill_deadline:
                # SIGTERM 宽限期已过 (超时触发或取消触发) → 强杀
                logger.warning(
                    f"BE-01 回测 job={job_id}: SIGTERM 超时, 发送 SIGKILL (pid={proc.pid})"
                )
                proc.kill()
                sigkill_deadline = None  # 不再重复 kill
                # 超时触发的强杀不再补 CANCELLED 帧 (首帧已带 FAILED/TIMEOUT 或
                # BACKTEST_TIMEOUT 归因); 仅用户取消路径补 SIGKILL 进度帧。
                if not timed_out and not timeout_hit:
                    bridge.publish_backtest_update(
                        {
                            "job_id": job_id,
                            "status": "CANCELLED",
                            "progress": 0.8,
                            "error": "正在强制终止 (SIGKILL)",
                            "error_code": "CANCELLED",
                        }
                    )
            # SED-H2-01 (2026-08-17): 删除两段死代码分支 —— ①任务#1 deadline 分支
            # (deadline==timeout_deadline 与 2.1 分支同源且 2.1 在 elif 链更靠前,
            # 条件恒被 2.1 抢先); ②timed_out 专属 SIGKILL 升级分支 (timed_out=True
            # 必伴随 sigterm_sent=True, 通用 sigkill 升级分支在其之前恒先命中).
            # 保留 2.1 分支 (D4 关闭时仍可达, 归因 BACKTEST_TIMEOUT) 与通用升级分支.
            # B4: 读 worker 旁路 progress，变化时推送 stage
            if progress_file.exists() and not sigterm_sent:
                try:
                    prog = json.loads(progress_file.read_text(encoding="utf-8"))
                    sig = (
                        prog.get("stage"),
                        round(float(prog.get("progress") or 0), 3),
                        prog.get("message"),
                    )
                    if sig != last_progress_sig:
                        last_progress_sig = sig
                        _prog_event: dict[str, Any] = {
                            "job_id": job_id,
                            "status": "RUNNING",
                            "progress": float(prog.get("progress") or 0.05),
                            "stage": prog.get("stage") or "loading_data",
                            "stage_message": prog.get("message") or "",
                        }
                        # P0 补充 (2026-08-04): worker 数据加载阶段产生的警示
                        # 随进度事件立即下发 WS, 前端无需等 DONE 即可展示警示条.
                        _prog_warns = prog.get("data_warnings")
                        if _prog_warns:
                            _prog_event["data_warnings"] = _prog_warns
                        bridge.publish_backtest_update(_prog_event)
                except (json.JSONDecodeError, OSError, TypeError, ValueError):
                    logger.debug("进度文件解析失败，本轮进度事件跳过: %r", job_id, exc_info=True)
                    pass
            time_mod.sleep(poll_interval)

        # 子进程已退出（写端句柄已于 spawn 后关闭）
        returncode = proc.returncode
        # R-BT-04: 退出后从 worker 日志文件取尾做诊断（替代旧 PIPE 的 stdout/stderr.read）
        try:
            log_bytes = worker_log_path.read_bytes() if worker_log_path.exists() else b""
            stderr_text = log_bytes[-4096:].decode("utf-8", errors="replace")
        except Exception as e:
            logger.debug(f"R-BT-04 读取 worker 日志失败 job={job_id}: {e}")
            stderr_text = ""

        perf_monitor.stop()
        perf_summary = perf_monitor.summary()

        from .backtest_errors import (
            CANCELLED,
            ERROR_HINTS,
            TIMEOUT,
            enrich_failed_result,
            make_failed_from_exit,
            make_failed_result,
        )

        # 读取结果文件（优先结构化失败；路径已与 worker 对齐）
        # H-R1 修复 (2026-08-15): 记录「worker 是否真实写出结果文件」—— 取消路径
        # worker 被杀 (Windows terminate 硬杀 / POSIX SIGKILL 升级) 时 result.json
        # 必然缺位, 下方降级构造的 FAILED+ENGINE_CRASH 是父进程的**猜测身份**,
        # 不是 worker 自身写出的真实失败, 终态裁决时不应被信任 (见下方覆盖分支)。
        had_result_file = result_file.exists()
        # F-006 修复 (审计 2026-08-16): 区分「文件存在」与「文件有效」—— 解码
        # 失败 (磁盘损坏/外部篡改) 时降级构造的 FAILED 是**读取失败身份**, 同样
        # 不是 worker 真实写出的失败, 取消分支不应信任 (与无文件的猜测身份同型)。
        result_file_valid = False
        if had_result_file:
            try:
                result = json.loads(result_file.read_text(encoding="utf-8"))
                result_file_valid = True
            except (json.JSONDecodeError, OSError) as e:
                logger.error(f"BE-01 读取结果文件失败 job={job_id}: {e}")
                result = make_failed_result(job_id, e)
        else:
            # 子进程异常退出, 无结果文件 → 仍带 error_code
            result = make_failed_from_exit(
                job_id,
                int(returncode) if returncode is not None else 1,
                stderr_tail=(stderr_text or "")[-2000:],
            )

        result = enrich_failed_result(result)

        # run_trace_id 贯穿: 结果 dict 写入磁盘前补关联标识 (worker 正常产出
        # 时已携带, setdefault 不覆盖; 无结果文件的失败路径由此补齐).
        if run_trace_id:
            result.setdefault("run_trace_id", run_trace_id)

        # BE-03: 附加性能监控摘要到结果
        result["perf_monitor"] = perf_summary

        # D4: 总超时优先级最高 —— 置 FAILED + TIMEOUT (与用户取消的 CANCELLED 区分;
        # 超时属异常终止, 即使 worker 已写出部分结果文件也不能当 DONE/CANCELLED)。
        if timeout_hit:
            result["status"] = "FAILED"
            result["error_code"] = TIMEOUT
            result["error_hint"] = ERROR_HINTS[TIMEOUT]
            result["error"] = (
                f"回测超过总超时 {timeout_s}s 被终止 "
                f"(SIGTERM {_SIGTERM_GRACE_SEC}s 优雅期后升级 SIGKILL)"
            )
            result.setdefault("message", result["error"])
            result.setdefault("detail", ERROR_HINTS[TIMEOUT])
        # 合并解冲突 (2026-08-04): 超时分类双契约并存, 按触发来源分支 —
        # 2.1 (timed_out_v21=True): FAILED + BACKTEST_TIMEOUT + worker 日志尾部
        # (MT_BACKTEST_TIMEOUT_SEC 口径); 任务 #1 (False): FAILED + TIMEOUT
        # (timeout_sec 口径). cancel 优先: 非超时终止走 CANCELLED 分支.
        elif timed_out and timed_out_v21:
            _log_tail = (stderr_text or "").strip()[-500:]
            result["status"] = "FAILED"
            result["error_code"] = "BACKTEST_TIMEOUT"
            result["error"] = (
                f"回测执行超时 (超过 {_BACKTEST_TIMEOUT_SEC}s, 上限可由 "
                f"MT_BACKTEST_TIMEOUT_SEC 配置), 子进程已被强制终止. "
                f"worker 日志尾部: {_log_tail or '(无)'}"
            )
            result["message"] = result["error"]
            result["error_hint"] = "缩小回测区间、改用更粗数据周期或调大 MT_BACKTEST_TIMEOUT_SEC"
        # 如果子进程被取消, 确保状态为 CANCELLED (cancel 优先于超时;
        # timed_out / timeout_hit 触发的终止不走本分支, 不可混淆)。
        # H-R1 修复 (2026-08-15): 无结果文件时降级构造的 FAILED+ENGINE_CRASH
        # 身份会把自己挡在旧条件 ``result.get("status") != "FAILED"`` 门外 ——
        # 取消的回测终态误报「引擎异常退出」, 与已推送的 CANCELLED 中间帧自相
        # 矛盾。仅当**有结果文件**且 worker 明确写出 FAILED (真实策略失败 +
        # 取消竞态) 时才保留 FAILED 身份; 无结果文件的 FAILED 是猜测, 不被信任。
        # F-006 (审计 2026-08-16): 文件存在但解码失败的 FAILED 同属读取失败
        # 身份 (非 worker 真实失败), 一并不被信任。
        elif (
            sigterm_sent
            and not timed_out
            and not timeout_hit
            and (not had_result_file or not result_file_valid or result.get("status") != "FAILED")
        ):
            result["status"] = "CANCELLED"
            if had_result_file:
                result["error"] = result.get("error") or "Canceled"
            else:
                # 降级构造的 error 是「子进程异常退出」语义, 与取消事实矛盾,
                # 原文案留在 error_detail 供诊断
                result["error_detail"] = result.get("error", "")
                result["error"] = "回测已取消 (SIGTERM 已发送, 子进程在退出宽限期内被终止)"
            result["error_code"] = CANCELLED
            result["error_hint"] = ERROR_HINTS[CANCELLED]

        # 任务 #1 修复 (2026-08-04): deadline 超时被杀 → 标 FAILED + TIMEOUT.
        # 无结果文件时 make_failed_from_exit 产出的是笼统 ENGINE_CRASH,
        # 超时杀进程是权威死因, 此处统一细化为 TIMEOUT (仅 cancel 优先豁免;
        # 2.1 分支已按自身契约分类, 不覆盖).
        elif timed_out and result.get("status") != "CANCELLED":
            result["status"] = "FAILED"
            result["error"] = f"回测执行超时（超过 {timeout_sec:g} 秒）"
            result["message"] = result["error"]
            result["error_code"] = TIMEOUT
            result["error_hint"] = ERROR_HINTS[TIMEOUT]

        # 2026-08-04 (评审修正): 失败任务保留 worker.log 供诊断, error_hint 附日志路径。
        # 必须位于超时/取消分类链之后 —— 三条覆盖分支整体替换 error_hint,
        # 在此之前标注会被抹掉; _final_status 也须捕获分类后的最终状态,
        # 否则 DONE→CANCELLED 覆盖边界下 finally 会按 DONE 语义误删 worker.log。
        _final_status = str(result.get("status") or "")
        _annotate_failed_result_with_log(result, worker_log_path)

        # 保存结果并推送
        _save_results(job_id, result)

        # 生成报告
        if _is_safe_job_id(job_id):
            from .backtest_report import generate_json_report, generate_report

            try:
                report_md = generate_report(result, result.get("strategy_id", ""))
                report_path = _RESULTS_DIR / f"{job_id}_report.md"
                _atomic_write_text(report_path, report_md)
                logger.info(f"回测报告已生成 job={job_id} path={report_path}")
            except Exception as e:
                logger.warning(f"回测报告生成失败 job={job_id}: {e}")

            try:
                json_report = generate_json_report(result, result.get("strategy_id", ""))
                json_path = _RESULTS_DIR / f"{job_id}_report.json"
                _atomic_write_text(
                    json_path,
                    json.dumps(json_report, ensure_ascii=False, indent=2, allow_nan=False),
                )
            except Exception as e:
                logger.warning(f"JSON 报告生成失败 job={job_id}: {e}")

        # F7: DONE/CANCELLED/FAILED 终态帧统一走降级重发入口 (超帧限时
        # 自动精简重发, 完整结果已由 _save_results 落盘 + DB 旁路交付)
        _publish_terminal_result(bridge, result)
        logger.info(
            f"BE-01 子进程回测完成 job={job_id} run_trace_id={run_trace_id} "
            f"status={result.get('status')} returncode={returncode} perf={perf_summary}"
        )

    except Exception as e:
        logger.exception(f"BE-01 子进程回测异常 job={job_id}")
        _final_status = "FAILED"  # 异常路径也保留 worker.log 供诊断
        if perf_monitor is not None:
            perf_monitor.stop()
        from .backtest_errors import make_failed_result

        # BR-01 (审计 2026-09-15): 异常终态同样落盘 (job_id 非法时 _save_results
        # 内部校验拒写并 warning, 不再向外抛) + F7 统一入口。
        _failed_exc = make_failed_result(job_id, e)
        if run_trace_id:
            _failed_exc.setdefault("run_trace_id", run_trace_id)
        _save_results(job_id, _failed_exc)
        # F7: 异常路径的 FAILED 终态帧同样走降级重发入口
        _publish_terminal_result(bridge, _failed_exc)
    finally:
        # 清理
        with _JOBS_LOCK:
            _SUBPROCESSES.pop(job_id, None)
            # 任务 #1 修复 (2026-08-04, P0 注册表泄漏): 与线程模式
            # _run_backtest_sync 的 finally 对称清理 — 旧实现只 pop
            # _SUBPROCESSES, _CANCEL_EVENTS/_THREADS 永久残留, 导致内存
            # 无界增长且已完成 job 的 cancel 误返回 success.
            _CANCEL_EVENTS.pop(job_id, None)
            _THREADS.pop(job_id, None)
        if proc is not None and proc.poll() is None:
            try:
                proc.kill()
                proc.wait(timeout=3)
            except Exception:
                logger.debug("遗留子进程 kill/wait 失败，继续收尾: %r", job_id, exc_info=True)
                pass
        # 清理临时文件（含 B4 progress 旁路；worker.log 仅成功任务清理,
        # 失败/取消保留供诊断; 含 worker 原子写的 .tmp 残留——任务 #1
        # (写后 replace 前被杀场景), .tmp 属半成品残留任何状态都清）
        _cleanup_subprocess_tmp_files(
            job_file, result_file, progress_file, worker_log_path, _final_status
        )


def _run_backtest_sync(
    job: dict[str, Any], bridge: Any
) -> Any:  # C-L01 修复 (2026-07-16): 回测进程绝不应继承生产 env MT_LIVE_TRADING_ALLOW,
    # 否则会触发 WORM / SQLite 加密 / daily_loss 等真实资金副作用. 在函数入口
    # 主动 pop, 保证回测进程内即使继承了生产 env 也不会被误判为实盘环境.
    #
    # HIGH-02 修复 (2026-07-16): 此前直接 os.environ.pop 进程级修改, 在线程上下文
    # 中会污染主线程和并发回测线程的 env 视图 (主线程若依赖 MT_LIVE_TRADING_ALLOW
    # 判定实盘模式会被误清). 原为入口记录原值 + try 块内 pop + finally 恢复的自建
    # 三段式, I-P2-06 同型收敛 (R8 P3) 改走 env_utils.scoped_env_pop 授权形态:
    # enter 时 pop / close 时自动还原原值或保持原缺失, 副作用限定在 try-finally
    # 执行窗口内. enter 放在 try 块首行, 保证 try 前的 import / job 校验 / specs
    # 为空时提前 return 路径不触发 pop, 而 finally 不执行时不会出现 env 泄漏.
    from .backtest_reproducibility import compute_query_snapshot_hash, execution_provenance

    if not isinstance(job.get("_execution_provenance"), dict):
        job["_execution_provenance"] = execution_provenance()
    # P0 查询身份收口（执行边兜底，2026-11-02）：Web 请求边界与提交入口
    # （backtest_common / backtest_run / run_backtest_from_config）已显式生成；
    # 非 Web 生产者（research/experiment_adapters 的 bars 回测、直调本执行边的
    # 夹具）不带该字段 —— 缺失即由规范化 job 生成，勿让 KeyError 被下方
    # catch-all 转成 FAILED。显式指纹（回放 manifest 绑定）优先，不就地重算
    # 覆盖；运行态仍只接受专属 query_snapshot_hash，不回退旧 data_snapshot_hash。
    if not job.get("query_snapshot_hash"):
        job["query_snapshot_hash"] = compute_query_snapshot_hash(job)
    if not isinstance(bridge, _TraceInjectingBridge):
        bridge = _TraceInjectingBridge(bridge, str(job.get("run_trace_id") or ""), job)
    _env_keys_to_pop = ("MT_LIVE_TRADING_ALLOW",)

    # B1 修复 (审计 2026-09-15): try 块之前的解析代码 (NT import / job 字段解析 /
    # _normalize_strategies 规格化) 同受终态契约保护 — 旧实现异常直接逃出执行
    # 线程: 无 FAILED 终态帧、无落盘, 主 try 的 finally 不执行导致
    # _CANCEL_EVENTS/_THREADS 注册表泄漏, job 永久卡 RUNNING。
    try:
        file_ts_label = validate_file_ts_label(job.get("file_ts_label", "open"))
        cache_config = build_backtest_cache_config(job.get("cache_bar_capacity"))
        from nautilus_trader.config import LoggerConfig as LoggingConfig
        from nautilus_trader.model import TraderId

        from .nt_engine_factory import create_nt_backtest_engine

        job_id = job["job_id"]
        end_date = job.get("end_date", "")
        initial_capital = float(job.get("initial_capital", RESEARCH_BACKTEST_INITIAL_CASH))
        data_source = job.get("data_source") or None
        # D4/冒烟配套 (2026-08-05): job 显式声明 allow_synthetic=True 时直接走合成
        # 数据旁路 (跳过 xtquant/datadir 取数链路, 测试确定性); 与 worker 同语义。
        allow_synthetic_requested = bool(job.get("allow_synthetic") or False)
        cancel_event = _CANCEL_EVENTS.get(job_id)
        # run_trace_id 贯穿: _run_with_admission 已归一写回 job dict (含兜底生成).
        run_trace_id = str(job.get("run_trace_id") or "")

        # V2.8: 解析高级 venue / fill_model / latency_model 配置
        venue_config = job.get("venue_config") or {}
        fill_model_cfg = job.get("fill_model") or None
        latency_model_cfg = job.get("latency_model") or None
        if not isinstance(venue_config, dict):
            venue_config = {}
        venue_config.setdefault("starting_balance", initial_capital)
        data_type_override = str(job.get("data_type") or "").strip().lower() or None

        # B3: 复权模式 — none(默认,原始价) / front(前复权) / back(后复权),
        # 引擎按复权口径取价 (load_data 加载 CSV/Parquet 时对 OHLC 与成交量做比例调整).
        # 仅作用于数据加载, 不改变引擎撮合/费用语义.
        adjust_mode = str(job.get("adjust_mode") or "none").strip().lower()
        if adjust_mode not in ("none", "front", "back"):
            logger.warning(f"backtest job={job_id} 未知 adjust_mode={adjust_mode!r}, 回退 none")
            adjust_mode = "none"

        # B2 (2026-07-19): 成交价假设显式化 — close(默认,当根收盘) / next_open(次日开盘).
        # 透传到 load_data 在数据层平移 bar 序列, 仅作用于 bar 级数据加载,
        # 不改变引擎撮合/费用语义; tick 级数据 (QuoteTick bid/ask) 不适用.
        fill_price_mode = str(job.get("fill_price_mode") or "close").strip().lower()
        if fill_price_mode not in FILL_PRICE_MODES:
            logger.warning(
                f"backtest job={job_id} 未知 fill_price_mode={fill_price_mode!r}, 回退 close"
            )
            fill_price_mode = "close"

        # 2026-08-04 datadir 改造: 数据周期显式化 — data_period ∈
        # {1m,5m,15m,30m,60m,1d,1w,1M}. 非空时 BarType 与 xtquant 取数周期对齐;
        # 缺省 (None) 维持 legacy 行为（BarType 1-MINUTE + 日线数据）.
        data_period_raw = job.get("data_period")
        data_period: str | None = None
        if data_period_raw:
            _dp = str(data_period_raw).strip()
            if _dp in _XT_PERIODS:
                data_period = _dp
            else:
                logger.warning(
                    f"backtest job={job_id} 未知 data_period={data_period_raw!r}, 回退默认 (日线)"
                )

        # V2.10.1: 多账户 - per-venue 配置覆盖
        per_venue_configs = job.get("per_venue_configs") or {}
        if not isinstance(per_venue_configs, dict):
            per_venue_configs = {}

        # V2.10.2: 执行算法注册 - 接受 ["TWAP"] / ["TWAP", "VWAP"] 等
        exec_algorithms_req = job.get("exec_algorithms") or []
        if not isinstance(exec_algorithms_req, list):
            exec_algorithms_req = []

        # V2.9.1: 标准化为 strategies list (兼容旧 strategy_id/symbol/parameters 字段)
        specs = _normalize_strategies(job)
        if not specs:
            # BT-BE-106 (审计 2026-08-18): 对齐 worker 同分支口径 —— 结构化错误码
            # (make_failed_result) + F7 统一终态入口 + 结果落盘, 此前裸 dict 帧
            # 无 error_code 不落盘, 前端 JobFailureCard 只能走文本启发式。
            from .backtest_errors import make_failed_result

            _early_failed = make_failed_result(job_id, ValueError("缺少 strategy_id/strategies"))
            _save_results(job_id, _early_failed)
            _publish_terminal_result(bridge, _early_failed)
            return
        if job.get("conditional_orders") not in (None, "", [], {}) and len(specs) != 1:
            raise ValueError("conditional_orders 当前只支持单策略单标的回测")

        is_multi = len(specs) > 1
        primary_spec = specs[0]
        strategy_id = primary_spec["strategy_id"]  # 主策略 (用于结果元信息 / 旧前端兼容)
        symbol = primary_spec["instrument_id"]
        parameters = primary_spec["parameters"]

        bridge.publish_backtest_update({"job_id": job_id, "status": "RUNNING", "progress": 0.0})
        logger.info(
            f"回测开始 job={job_id} run_trace_id={run_trace_id} multi={is_multi} primary={strategy_id} "
            f"specs={len(specs)} data_source={data_source}"
        )
    except Exception as e:
        # B1: 与主 try 的异常分支 (BR-01) 同口径 —— 结构化 FAILED + 落盘 +
        # F7 统一入口 + 注册表清理 (主 finally 不可达, 须在此手动收口)。
        _b1_job_id = str(job.get("job_id") or "")
        logger.exception(f"回测启动前解析失败 job={_b1_job_id}")
        from .backtest_errors import make_failed_result

        _pre_failed = make_failed_result(_b1_job_id, e)
        _b1_trace = str(job.get("run_trace_id") or "")
        if _b1_trace:
            _pre_failed.setdefault("run_trace_id", _b1_trace)
        _save_results(_b1_job_id, _pre_failed)
        with _JOBS_LOCK:
            _CANCEL_EVENTS.pop(_b1_job_id, None)
            _THREADS.pop(_b1_job_id, None)
        _publish_terminal_result(bridge, _pre_failed)
        return

    # H-02 修复 (2026-07-16): engine 实例在 try 块外预声明为 None,
    # finally 块统一 dispose, 避免 try 内 return / 异常路径跳过 dispose 资源泄漏.
    engine: Any = None
    # env 摘除作用域: try 首行 enter, finally 末尾 close (原值/缺失自动还原).
    _env_scope = contextlib.ExitStack()
    try:
        # HIGH-02 修复 (2026-07-16): pop 放进 try 块首行, 确保 try 前的 import / job
        # 校验 / specs 为空 (L387) 提前 return 路径不触发 pop, 而对应 finally 不执行
        # 时不会出现 env 泄漏; 同时副作用被严格限定在 try-finally 执行窗口内.
        _env_scope.enter_context(scoped_env_pop(*_env_keys_to_pop))

        start_ts, days = resolve_time_range(
            start_date=job.get("start_date", ""),
            end_date=end_date,
        )

        from my_trader_pkg.adapters.backtest_sizing import plan_from_job

        sizing_plan = plan_from_job(job)
        sizing_meta: dict[str, Any] | None = None
        if sizing_plan is not None:
            sizing_meta = {
                "method": sizing_plan.method,
                "reference_price": sizing_plan.reference_price,
                "fraction": sizing_plan.fraction(),
                "quantity": sizing_plan.quantity(None),
            }

        # 1. 构造所有 strategy_instance + 收集 (instrument, data_type, bar_type, uses_actor)
        built: list[dict[str, Any]] = []
        seen_inst_ids: set[str] = set()
        all_instruments: list[Any] = []
        for idx, spec in enumerate(specs):
            # H-08 修复: 多策略并发时给每个 strategy 注入唯一 order_id_tag (用 spec 序号),
            # 单策略 (is_multi=False) 不注入 tag (保持 NT 默认行为).
            tag = f"BT-{idx}" if is_multi else None
            try:
                entry, instrument, dt, bar_type, strategy_instance = _build_strategy_from_spec(
                    spec,
                    data_type_override,
                    order_id_tag=tag,
                    bar_period=data_period,
                    trade_date=job.get("start_date", ""),
                    sizing_quantity=sizing_plan.quantity(None) if sizing_plan else None,
                )
            except TypeError as exc:
                # 兼容外部/测试注入的旧构造器签名；真实实现始终走带 trade_date 的路径。
                if "unexpected keyword argument 'trade_date'" not in str(exc):
                    raise
                entry, instrument, dt, bar_type, strategy_instance = _build_strategy_from_spec(
                    spec,
                    data_type_override,
                    order_id_tag=tag,
                    bar_period=data_period,
                    sizing_quantity=sizing_plan.quantity(None) if sizing_plan else None,
                )
            built.append(
                {
                    "spec": spec,
                    "entry": entry,
                    "instrument": instrument,
                    "data_type": dt,
                    "bar_type": bar_type,
                    "strategy_instance": strategy_instance,
                }
            )
            iid = str(instrument.id)
            if iid not in seen_inst_ids:
                seen_inst_ids.add(iid)
                all_instruments.append(instrument)

        bridge.publish_backtest_update({"job_id": job_id, "status": "RUNNING", "progress": 0.05})
        # M-06 修复 (2026-07-16): 取消检查 —— NT BacktestEngine.run() 一旦启动无法中断,
        # 但 run() 前可主动 raise CancelledError 阻止启动. dispose 交由 finally 块统一处理
        # (engine 此时仍为 None, 无需 dispose).
        # MED-07 修复 (2026-07-16): cancel 走 CANCELLED 第 5 态而非 FAILED, 让前端 UI
        # 能区分「用户主动取消」与「回测真实失败」.
        # BR-01 (审计 2026-09-15): 取消终态同样落盘 + F7 统一入口 —
        # run_backtest_from_config / scheduler 消费 get_result_by_job_id, 不落盘则
        # 超时/取消的定时 trial 只剩裸 FAILED dict, 失败诊断全丢 (BUG-BT-401 只做了
        # scheduler 侧剥 job_id 绕行, 根因在此收口)。
        if cancel_event and cancel_event.is_set():
            from .backtest_errors import CANCELLED, ERROR_HINTS

            _cancelled_early = {
                "job_id": job_id,
                "status": "CANCELLED",
                "progress": 1.0,
                "error": "Canceled",
                "error_code": CANCELLED,
                "error_hint": ERROR_HINTS[CANCELLED],
                "message": "Canceled",
                "detail": ERROR_HINTS[CANCELLED],
                "strategy_id": strategy_id,
                "symbol": symbol,
                "parameters": parameters,
            }
            if run_trace_id:
                _cancelled_early.setdefault("run_trace_id", run_trace_id)
            _save_results(job_id, _cancelled_early)
            _publish_terminal_result(bridge, _cancelled_early)
            return

        # 2. 构造 BacktestEngine + venue + 所有 instrument
        from nautilus_trader.config import RiskEngineConfig

        engine, engine_provenance = create_nt_backtest_engine(
            trader_id=TraderId(backtest_trader_id(job_id)),
            logging=LoggingConfig(stdout_level=LogLevel.from_str("WARNING")),
            cache=cache_config,
            risk_engine=RiskEngineConfig(bypass=False),
        )
        job["_execution_provenance"] = engine_provenance
        native_stamp_tax_rates = add_venues_and_instruments(
            engine,
            all_instruments,
            oms_type=str(venue_config.get("oms_type", "NETTING")),
            account_type=str(venue_config.get("account_type", "CASH")),
            base_currency=str(venue_config.get("base_currency", "CNY")),
            starting_balance=float(venue_config.get("starting_balance", initial_capital)),
            book_type=str(venue_config.get("book_type", "L1_MBP")),
            default_leverage=float(venue_config.get("default_leverage", 1.0)),
            fill_model=fill_model_cfg if isinstance(fill_model_cfg, dict) else None,
            latency_model=latency_model_cfg if isinstance(latency_model_cfg, dict) else None,
            # C4 修复 (审计 2026-09-15): 布尔字段走 _venue_bool 防御解析
            # ("false"/"0"/"no"/"off" 字符串不再被 bool() 当 True)。
            bar_execution=_venue_bool(venue_config.get("bar_execution", True)),
            trade_execution=_venue_bool(venue_config.get("trade_execution", True)),
            reject_stop_orders=_venue_bool(venue_config.get("reject_stop_orders", True)),
            per_venue_configs=per_venue_configs,
            # P0-1 修复 (2026-07-20): 透传 venue_config 的费率字段到
            # add_venues_and_instruments, 让 commission_rate 真正进入 NT instrument
            # (maker_fee/taker_fee)。slippage 不在此传 —— venue 装配先于数据加载,
            # 换算参考价 (首根数据价) 此刻不可得, 传入只会触发「无法换算」误导
            # WARNING; 由数据加载后的 apply_slippage_fill_models 回补生效 (H-F1)。
            commission_rate=float(venue_config.get("commission_rate") or 0.0) or None,
            stamp_tax=float(venue_config.get("stamp_tax") or 0.0) or None,
            extra_venues=job.get("extra_venues") or [],
        )

        # V2.10.2: 注册 NT 内置/自定义执行算法 (TWAP / VWAP / ...) 到 engine.
        # 策略需用 submit_order(..., exec_algorithm_id=ExecAlgorithmId("TWAP"))
        # 才能真正走该算法; 此处只把算法实例挂到 BacktestEngine 让其可用.
        registered_algos: list[str] = []
        for algo_name in exec_algorithms_req:
            try:
                algo = _build_exec_algorithm(str(algo_name))
                if algo is not None:
                    engine.add_exec_algorithm(algo)
                    registered_algos.append(str(algo_name))
                    logger.info(f"backtest job={job_id} 已注册执行算法: {algo_name}")
            except Exception as e:
                logger.warning(f"执行算法 {algo_name!r} 注册失败: {e}")

        # 3. 为每个 unique instrument 加载并 add_data
        added_inst_ids: set[str] = set()
        # P0 修复 (2026-08-04): 数据来源跟踪 — xtquant 真实→real / 文件→file /
        # 合成回退→synthetic; 多标的取最差来源汇总进 result["data_quality"].
        data_origins: list[str] = []
        data_quality_warnings: list[str] = []
        loaded_datasets: list[dict[str, Any]] = []
        # 提示3 修复 (评审 2026-08-04): 进程内同步路径复用进程, 每 job 数据
        # 加载循环开始前先清场, 防上一任务残留警示被本任务 drain 带走 (跨任务污染).
        drain_data_load_warnings()
        # H-F1 (2026-08-15): instrument_id → slippage 换算参考价 (首根数据价)
        slippage_price_refs: dict[str, float] = {}
        for b in built:
            inst = b["instrument"]
            iid = str(inst.id)
            if iid in added_inst_ids:
                continue
            added_inst_ids.add(iid)
            # B3: 按复权口径取价 — adjust_mode 透传到 load_data,
            # 加载 CSV/Parquet 时按复权因子对价格/数量做比例调整.
            # B2: fill_price_mode 同层透传 — next_open 时数据层平移 bar OHLC,
            # 市价单撮合落价由「当根收盘」切换为「次日开盘」口径.
            # P0-4 修复 (2026-07-20): data_source=None 时先尝试 xtquant 缓存取真实
            # bar, 失败才显式 allow_synthetic=True opt-in 合成数据 (避免静默回退).
            # 2026-08-04 datadir 改造: 本地 datadir 优先 + 缺失区间实时回补;
            # data_period 驱动取数周期（默认日线）, fq 透传复权口径,
            # bar_type 与策略订阅同源.
            if data_source is None and allow_synthetic_requested:
                # 显式合成旁路: 不碰 xtquant/datadir (与 worker 同语义)
                logger.info(
                    f"backtest job={job_id} instrument={iid} job 显式 allow_synthetic=True, "
                    f"直接走合成数据 (metrics 不可信, 仅算法 sanity check)"
                )
                data = load_data(
                    inst,
                    b["data_type"],
                    data_source,
                    start_ts,
                    days,
                    adjust_mode=adjust_mode,
                    fill_price_mode=fill_price_mode,
                    allow_synthetic=True,
                )
                data_origins.append("synthetic")
            elif data_source is None and b["data_type"] == "bar":
                data = try_load_bars_from_xtquant_cache(
                    inst,
                    start_ts,
                    days,
                    period=data_period or "1d",
                    fq=adjust_mode,
                    bar_type=b["bar_type"],
                )
                # P0 补充 (2026-08-04): 抽走数据加载阶段警示 (截断/覆盖度) 汇入 data_warnings.
                data_quality_warnings.extend(drain_data_load_warnings())
                if data:
                    logger.info(
                        f"backtest job={job_id} instrument={iid} 从 xtquant 缓存加载 "
                        f"{len(data)} 条真实 bar (period={data_period or '1d'}, "
                        f"data_source=None fallback)"
                    )
                    data_origins.append("real")
                else:
                    logger.warning(
                        f"backtest job={job_id} instrument={iid} data_source=None 且 "
                        f"xtquant 缓存无可用数据, 显式 opt-in 合成数据 "
                        f"(metrics 不可信, 仅算法 sanity check)"
                    )
                    data_origins.append("synthetic")
                    data_quality_warnings.append(
                        "真实 K 线数据不可用, 已回退合成数据, 回测指标仅供参考"
                    )
                    data = load_data(
                        inst,
                        b["data_type"],
                        data_source,
                        start_ts,
                        days,
                        adjust_mode=adjust_mode,
                        fill_price_mode=fill_price_mode,
                        allow_synthetic=True,
                        bar_period=data_period,
                    )
            elif data_source is None and b["data_type"] == "tick":
                # 2026-08-04 datadir 改造: tick 级真实数据通道 ——
                # 本地 datadir 按日 tick 分片优先, 缺失日经 miniqmt 实时回补.
                data = try_load_ticks_from_xtquant_cache(inst, start_ts, days)
                # P0 补充 (2026-08-04): 抽走数据加载阶段警示汇入 data_warnings.
                data_quality_warnings.extend(drain_data_load_warnings())
                if data:
                    logger.info(
                        f"backtest job={job_id} instrument={iid} 从 xtquant 缓存加载 "
                        f"{len(data)} 条真实 tick (data_source=None fallback)"
                    )
                    data_origins.append("real")
                else:
                    logger.warning(
                        f"backtest job={job_id} instrument={iid} data_source=None 且 "
                        f"xtquant 无可用 tick 数据, 显式 opt-in 合成数据 "
                        f"(metrics 不可信, 仅算法 sanity check)"
                    )
                    data_origins.append("synthetic")
                    data_quality_warnings.append(
                        "真实 tick 数据不可用, 已回退合成数据, 回测指标仅供参考"
                    )
                    data = load_data(
                        inst,
                        b["data_type"],
                        data_source,
                        start_ts,
                        days,
                        adjust_mode=adjust_mode,
                        fill_price_mode=fill_price_mode,
                        allow_synthetic=True,
                        bar_period=data_period,
                    )
            elif data_source is None:
                logger.warning(
                    f"backtest job={job_id} instrument={iid} data_source=None 且 "
                    f"data_type={b['data_type']} (非 bar/tick), xtquant fallback 不支持, "
                    f"显式 opt-in 合成数据 (metrics 不可信)"
                )
                data_origins.append("synthetic")
                data_quality_warnings.append(
                    "该数据类型无真实数据通道, 已回退合成数据, 回测指标仅供参考"
                )
                data = load_data(
                    inst,
                    b["data_type"],
                    data_source,
                    start_ts,
                    days,
                    adjust_mode=adjust_mode,
                    fill_price_mode=fill_price_mode,
                    allow_synthetic=True,
                    bar_period=data_period,
                )
            else:
                data_origins.append("file")
                data = load_data(
                    inst,
                    b["data_type"],
                    data_source,
                    start_ts,
                    days,
                    adjust_mode=adjust_mode,
                    fill_price_mode=fill_price_mode,
                    bar_period=data_period,
                    file_ts_label=file_ts_label,
                )
            # 2026-10-15（NT 研究链源级身份）：``data_source=None`` 的 real 路径
            # （xtquant/datadir 缓存）此前 ``source_locator=None`` ⇒
            # ``source_content_hash`` 也为 None，真实回测**没有源级输入身份**，
            # 「同输入重放」只能靠记录级 ``content_hash``，无法回答「读到的是同一份源」。
            # 这里补一个**确定性的查询身份**（instrument/type/period/fq/fill/窗口）；
            # 真实记录本身仍由 ``content_hash`` 绑定，本串只标「源是什么」。
            # 合成路径不冒充真实源，继续留 None。
            if isinstance(data_source, str):
                source_locator = data_source
            elif (data_origins[-1] if data_origins else "") == "real":
                source_locator = (
                    f"xtquant-cache://{iid}/{b['data_type']}"
                    f"/period={data_period or '1d'}"
                    f"/fq={adjust_mode}"
                    f"/fill={fill_price_mode}"
                    f"/start={int(start_ts)}"
                    f"/days={int(days)}"
                )
            else:
                source_locator = None
            loaded_datasets.append(
                {
                    "instrument_id": iid,
                    "data_type": b["data_type"],
                    "origin": data_origins[-1] if data_origins else "unknown",
                    "records": data,
                    "source_locator": source_locator,
                }
            )
            if b["entry"].uses_actor and b["data_type"] == "bar":
                signals = [(int(len(data) * 0.3), 0.5), (int(len(data) * 0.6), -0.5)]
                actor = make_imbalance_actor(inst, b["bar_type"], signals)
                engine.add_actor(actor)
                logger.debug(f"backtest job={job_id} 添加 _SignalActor for {iid}")
            engine.add_data(data)
            # H-F1 (2026-08-15): 收集 slippage 换算参考价 (首根数据价)
            ref = infer_price_ref(data)
            if ref is not None:
                slippage_price_refs[iid] = ref

        # H-F1 修复 (2026-08-15): venue_config.slippage 主路径换补 —— venue 装配
        # (第 2 步) 先于数据加载 (第 3 步), price_ref 此刻才可得; 公共函数按 venue
        # 分组回写 FillModel (显式 job.fill_model.prob_slippage 优先不覆盖)。
        _slippage_cfg = float(venue_config.get("slippage") or 0.0)
        _applied_venues = apply_slippage_fill_models(
            engine,
            all_instruments,
            slippage=_slippage_cfg or None,
            price_refs=slippage_price_refs,
            explicit_fill_cfg=fill_model_cfg if isinstance(fill_model_cfg, dict) else None,
            per_venue_slippage=parse_per_venue_slippage(per_venue_configs) or None,
        )
        if _applied_venues:
            logger.info(
                f"backtest job={job_id} H-F1: slippage={_slippage_cfg} 已按 "
                f"{_applied_venues} 个 venue 回补 FillModel.prob_slippage"
            )

        # 4. 添加所有策略 (NT add_strategies 接受 list, 内部会自动分配 strategy_id)
        strategies_list = [b["strategy_instance"] for b in built]
        engine.add_strategies(strategies_list)

        # GAP-08：sizing 已在 immutable NT StrategyConfig 构造前装配；此处保留结果元数据。
        # 业务回测守卫接入（backtest_validation_sop.md §六「A 股业务回测三大缺口」）:
        # D1 修复 (2026-08-05): 权威默认值 = 开启 (schema backtest.business_guard=True,
        # P0-3 审计意图)。此前 runner default=True / worker default=False / schema False
        # 三处口径漂移, 且 env_bool 中 schema 值恒压 default 参数 → 实际生效恒为 False,
        # 守卫在所有路径都不实例化。现统一 schema 权威默认 True, 此处 default=True 仅作
        # ConfigManager 不可用兜底; 需关闭时设 MT_BACKTEST_BUSINESS_GUARD=0。
        # (与 master 2026-08-04 统一默认值修复同目标; _backtest_worker / backtest_api /
        # configs.schema 三处口径对齐).
        # 为每个策略实例挂一个 BacktestBusinessGuard, 策略在 on_bar/on_order_filled/
        # submit_order 前调用它做 pre-submit 校验 (涨停一字板拒买 / 跌停一字板拒卖 /
        # T+1 卖出限制)。策略侧使用契约: getattr(self, "_backtest_business_guard", None)
        # 取守卫, 不存在则跳过(保持兼容); 方法签名见
        # backtest_business_guard.BacktestBusinessGuard。
        #
        # H-06/H-07 修复 (2026-07-16): 守卫本身保持 opt-in graceful 放行设计
        # (无 limits 时 check_submit 返回 True 不阻断), 但在 runner 侧补提示:
        # - job 含 instrument_limits → 注入守卫并传入 limits (封板拒单生效);
        # - job 无 instrument_limits → 注入守卫但 warning 提示涨跌停保护未生效,
        #   避免用户误以为启用了守卫就有涨跌停保护 (guard 会 graceful 放行所有订单).
        #
        # C-H02 修复 (2026-07-16): 消费 job["cb_rules"] 配置传给 BacktestBusinessGuard.
        # cb_rules 控制 T+1 开关: 可转债 (t_plus_0=True) 时关闭 T+1 校验 (允许当日回转),
        # 股票保持 T+1 默认开. cb_rules.limit_up_pct / limit_down_pct 是比例 (如 0.10),
        # 实际涨跌停价仍由 instrument_limits 显式提供 (调用方从 pre_close × 比例计算).
        business_guard_enabled = env_bool("MT_BACKTEST_BUSINESS_GUARD", default=True)
        if business_guard_enabled:
            # D1 配套修复 (2026-08-05): 守卫类导入走 guard_injection 统一入口
            # (BT-BE-108 收敛: 包内名优先 / 顶层名回退的三装配点同构块合一)。
            from .backtest_guard_injection import load_business_guard_cls

            BacktestBusinessGuard = load_business_guard_cls()

            # job 可选传 instrument_limits: {iid: (upper, lower)}; 否则守卫 graceful 放行
            job_limits = job.get("instrument_limits") or {}
            guard_kwargs: dict[str, Any] = {}
            if isinstance(job_limits, dict) and job_limits:
                guard_kwargs["instrument_limits"] = {
                    str(k): (float(v[0]), float(v[1]))
                    for k, v in job_limits.items()
                    if isinstance(v, (list, tuple)) and len(v) == 2
                }

            # C-H02: 消费 cb_rules 配置, 控制 T+1 开关.
            job_cb_rules = job.get("cb_rules") or {}
            cb_meta: dict[str, Any] = {}
            if isinstance(job_cb_rules, dict) and job_cb_rules:
                cb_meta = {
                    "is_cb": bool(job_cb_rules.get("is_cb", False)),
                    "t_plus_0": bool(job_cb_rules.get("t_plus_0", False)),
                    "limit_up_pct": job_cb_rules.get("limit_up_pct"),
                    "limit_down_pct": job_cb_rules.get("limit_down_pct"),
                }
                # 可转债 T+0 品种关闭 T+1 校验, 允许当日回转卖出
                if job_cb_rules.get("t_plus_0") is True:
                    guard_kwargs["t_plus_1_enabled"] = False

            # H-07: job 无 instrument_limits 时 warning 提示涨跌停保护未生效
            if not guard_kwargs.get("instrument_limits"):
                logger.warning(
                    f"backtest job={job_id} 已启用业务回测守卫但未提供 instrument_limits, "
                    f"涨跌停锁板保护未生效 (guard 将 graceful 放行所有订单). "
                    f"请在 job 中传入 instrument_limits={{iid: (upper, lower)}} 以启用封板拒单."
                )

            from .backtest_guard_injection import attach_business_guard

            wrapped_count = 0
            for strat in strategies_list:
                # H-G1 修复 (2026-08-15): 只挂属性不够 —— 31 个注册策略中仅
                # my_ema_cross (EMACrossBase) 主动消费守卫, 其余策略涨跌停/T+1
                # 约束裸奔。统一注入器对未自喂策略包装 on_bar/on_order_filled/
                # submit_order, 策略零改动即被覆盖。
                if attach_business_guard(strat, BacktestBusinessGuard(**guard_kwargs)):
                    wrapped_count += 1
            logger.info(
                f"backtest job={job_id} 已启用业务回测守卫(涨跌停封板+T+1+在途卖单扣减), "
                f"策略数={len(strategies_list)}, 注入器包装={wrapped_count}, "
                f"涨跌停价标的数={len(guard_kwargs.get('instrument_limits', {}))}, "
                f"t_plus_1_enabled={guard_kwargs.get('t_plus_1_enabled', True)}, "
                f"cb_rules={cb_meta}"
            )
        else:
            # H-07: env 未启用守卫时, 若 job 显式传了 instrument_limits 也提示用户
            # 守卫未启用, 避免误以为传了 limits 就有涨跌停保护.
            job_limits_off = job.get("instrument_limits") or {}
            if isinstance(job_limits_off, dict) and job_limits_off:
                logger.warning(
                    f"backtest job={job_id} 传入 instrument_limits 但 "
                    f"MT_BACKTEST_BUSINESS_GUARD 未启用, 涨跌停锁板保护未生效."
                )

        # R2-08/T04 (2026-09-19): 条件单注入（与 _backtest_worker 同口径）。
        # §8 实测裁决：柜台侧触发（NO_TRIGGER）；不注册 OrderEmulator（kernel 自带）。
        # runner 自己执行回测（add_strategies/engine.run 都在本函数内），故必须在此
        # 消费 —— 否则 job dict 带了字段却不生效，等于静默忽略。
        from my_trader_pkg.conditional.backtest_conditional_binder import (
            attach_conditional_orders,
        )
        from my_trader_pkg.conditional.backtest_conditional_plan import (
            ConditionalOrderRejection,
            parse_conditional_orders,
        )

        conditional_trackers: list[Any] = []
        try:
            conditional_plan = parse_conditional_orders(
                job.get("conditional_orders"), symbol=symbol
            )
        except ConditionalOrderRejection as e:
            raise ValueError(f"{e.code}: {e.detail}") from e
        if conditional_plan:
            for strat in strategies_list:
                conditional_trackers.append(attach_conditional_orders(strat, conditional_plan))

        # 主策略实例 (旧字段兼容, single backtest 等价于过去的 strategy_instance)
        strategy_instance = strategies_list[0]
        # 主策略首个 data_type 用作结果元信息
        data_type = built[0]["data_type"]

        # P0 补充 (2026-08-04): 数据加载已完成, 警示随进度事件立即下发 WS.
        bridge.publish_backtest_update(
            {
                "job_id": job_id,
                "status": "RUNNING",
                "progress": 0.1,
                "data_warnings": list(data_quality_warnings),
            }
        )

        # BE-03: 启动性能监控 (线程模式下监控当前进程)
        perf_monitor = _BacktestPerfMonitor(job_id, pid=None, interval=1.0)
        perf_monitor.start()

        # L-28 修复 (2026-07-21): 注册 engine 实例供 cancel_backtest 调 stop() 中断.
        # NT BacktestEngine.run() 是同步阻塞调用, cancel_event 只在 run() 前后检查;
        # 这里把 engine 暴露给 _RUNNING_ENGINES, cancel 路径可调 engine.stop() 让
        # run() 内部事件循环尽快退出 (NT 在事件之间检查 stop_flag).
        with _JOBS_LOCK:
            _RUNNING_ENGINES[job_id] = engine
        # 2.1 (2026-08-04): 线程模式超时看门狗 — 辅助线程等 deadline, 到点置超时标记并
        # 调 engine.stop() 让 run() 尽快返回. 与 cancel_event 路径不打架: 看门狗只调
        # stop 不改 cancel_event; run() 返回后先判超时标记 (FAILED+BACKTEST_TIMEOUT),
        # 再判 cancel_event (CANCELLED), 超时语义优先.
        _wd_stop = threading.Event()
        _TIMEOUT_FLAGS[job_id] = False
        # BUG-H2-202 (2026-08-17): 看门狗此前只看全局 _BACKTEST_TIMEOUT_SEC,
        # per-job timeout_sec (job["timeout_sec"] / MT_BACKTEST_JOB_TIMEOUT) 在线程
        # 模式不生效 —— 与子进程模式「合并取严」口径分叉. 此处取 min 对齐.
        # BT-BE-105 (审计 2026-08-18): 纳入 D4 总超时 (_resolve_backtest_timeout_s,
        # schema backtest.timeout_s / env MT_BACKTEST_TIMEOUT_S, 默认 1800s) ——
        # 此前该上限只装在子进程 poll 循环, 线程模式 (grid/定时 trial 经
        # run_backtest_from_config 进入本函数) 同一 job 可跑 1800-3600s 不超时,
        # 两模式超时口径分叉。三上限取严对齐; D4 的 <=0 显式关闭语义保留
        # (关闭时不参与取严, 否则会把看门狗钳到 0 误判全部超时)。
        _job_timeout_sec = float(_resolve_job_timeout_sec(job))
        # B5 修复 (审计 2026-09-15): 2.1 上限经有效值参与取严 (<=0 关闭 → inf
        # 恒不约束, 由 per-job/D4 兜底), 看门狗不再被 0/负值钳到秒杀。
        _wd_candidates = [_effective_v21_timeout_sec(), _job_timeout_sec]
        _d4_timeout_s = float(_resolve_backtest_timeout_s())
        if _d4_timeout_s > 0:
            _wd_candidates.append(_d4_timeout_s)
        _wd_timeout_s = min(_wd_candidates)

        def _watchdog() -> None:
            if _wd_stop.wait(_wd_timeout_s):
                return  # run() 先返回, 无需超时处理
            _TIMEOUT_FLAGS[job_id] = True
            logger.warning(
                f"2.1 回测超时 job={job_id}: 超过 {_wd_timeout_s:g}s "
                f"(MT_BACKTEST_TIMEOUT_SEC 可配), 调 engine.stop() 中断 run()"
            )
            _interrupt_engine_run(job_id)

        _wd_thread = threading.Thread(target=_watchdog, daemon=True, name=f"bt-watchdog-{job_id}")
        _wd_thread.start()
        try:
            engine.run()
        finally:
            # 先停看门狗再摘 engine 注册, 防其误调已 dispose 引擎的 stop()
            _wd_stop.set()
            # run() 返回后立即摘除, 防止 cancel 误调已 dispose 的 engine
            with _JOBS_LOCK:
                _RUNNING_ENGINES.pop(job_id, None)
        if _TIMEOUT_FLAGS.pop(job_id, False):
            # 2.1: 超时终态 — FAILED (优先于 cancel 判定)
            # BR-01/BR-02 (审计 2026-09-15): 终态落盘 + F7 统一入口; 错误码与耗时
            # 按 binding 源归因, 与子进程模式契约对齐 (D4/per-job → TIMEOUT,
            # 2.1 → BACKTEST_TIMEOUT) — 旧实现恒报 BACKTEST_TIMEOUT + 恒用 2.1 的
            # 秒数, 用户设 job.timeout_sec=300 时误报「超过 3600s」, 调参方向被误导。
            from .backtest_errors import ERROR_HINTS, TIMEOUT

            if _d4_timeout_s > 0 and _wd_timeout_s >= _d4_timeout_s - 1e-9:
                _to_code, _to_secs, _to_src = (
                    TIMEOUT,
                    _d4_timeout_s,
                    "总超时 MT_BACKTEST_TIMEOUT_S",
                )
            elif _wd_timeout_s >= _job_timeout_sec - 1e-9:
                _to_code, _to_secs, _to_src = (
                    TIMEOUT,
                    _job_timeout_sec,
                    "job timeout_sec/MT_BACKTEST_JOB_TIMEOUT",
                )
            else:
                _to_code, _to_secs, _to_src = (
                    "BACKTEST_TIMEOUT",
                    float(_BACKTEST_TIMEOUT_SEC),
                    "MT_BACKTEST_TIMEOUT_SEC",
                )
            # N-2 (独立审计复核 2026-09-15): 2.1 触发时 hint 随归因切换为子进程
            # 模式同款专属提示 (指向可调的 MT_BACKTEST_TIMEOUT_SEC), 不再统一
            # 用 TIMEOUT 通用文案。
            _to_hint = (
                "缩小回测区间、改用更粗数据周期或调大 MT_BACKTEST_TIMEOUT_SEC"
                if _to_code == "BACKTEST_TIMEOUT"
                else ERROR_HINTS[TIMEOUT]
            )
            _timeout_result = {
                "job_id": job_id,
                "status": "FAILED",
                "progress": 1.0,
                "error": f"回测执行超时 (超过 {_to_secs:g} 秒, 触发上限: {_to_src}), 已强制中断",
                "error_code": _to_code,
                "error_hint": _to_hint,
                "message": f"回测执行超时 (超过 {_to_secs:g} 秒)",
                "detail": _to_hint,
                "strategy_id": strategy_id,
                "symbol": symbol,
                "parameters": parameters,
            }
            if run_trace_id:
                _timeout_result.setdefault("run_trace_id", run_trace_id)
            perf_monitor.stop()
            _save_results(job_id, _timeout_result)
            _publish_terminal_result(bridge, _timeout_result)
            return
        if cancel_event and cancel_event.is_set():
            # BR-01 (审计 2026-09-15): run() 返回后的取消终态同样落盘 + F7 统一入口
            from .backtest_errors import CANCELLED, ERROR_HINTS

            _cancelled_post = {
                "job_id": job_id,
                "status": "CANCELLED",
                "progress": 1.0,
                "error": "Canceled",
                "error_code": CANCELLED,
                "error_hint": ERROR_HINTS[CANCELLED],
                "message": "Canceled",
                "detail": ERROR_HINTS[CANCELLED],
                "strategy_id": strategy_id,
                "symbol": symbol,
                "parameters": parameters,
            }
            if run_trace_id:
                _cancelled_post.setdefault("run_trace_id", run_trace_id)
            perf_monitor.stop()
            _save_results(job_id, _cancelled_post)
            _publish_terminal_result(bridge, _cancelled_post)
            return

        perf_monitor.stop()
        perf_summary = perf_monitor.summary()

        bridge.publish_backtest_update(
            {
                "job_id": job_id,
                "status": "RUNNING",
                "progress": 0.9,
                "data_warnings": list(data_quality_warnings),
            }
        )
        # V2.9.1: 传入 strategy_specs 让 collect_results 输出 by_strategy 兜底
        result = collect_results(
            engine,
            strategy_instance,
            strategy_specs=specs,
            native_stamp_tax_rates=native_stamp_tax_rates,
        )
        result["job_id"] = job_id
        result["status"] = "DONE"
        result["progress"] = 1.0
        result["strategy_id"] = strategy_id
        result["symbol"] = symbol
        result["parameters"] = parameters
        result["strategies"] = specs  # V2.9.1: 完整策略 spec 列表回写
        # V2.8: 把执行时的高级配置一并回写到结果, 方便前端可视化/复现
        result["venue_config"] = venue_config
        result["fill_model"] = fill_model_cfg
        result["latency_model"] = latency_model_cfg
        result["data_type"] = data_type
        # V2.10: 多账户 + 执行算法配置也回写
        result["per_venue_configs"] = per_venue_configs
        result["extra_venues"] = job.get("extra_venues") or []
        result["exec_algorithms"] = registered_algos
        result["sizing"] = sizing_meta
        # V2.12: universe 也回写, 方便前端复现/展示
        result["universe"] = job.get("universe")
        # R2-08/T04 (2026-09-19): 条件单实际生效明细（§1.7 用例 4 + §8.6）。
        # 无入场成交 ⇒ 逐条 ANCHOR_UNDEFINED；构建失败/被拒同样登记，绝不静默消失。
        for _tracker in conditional_trackers:
            _tracker.mark_anchor_undefined()
        result["conditional_orders_applied"] = [
            rec.to_dict() for _tracker in conditional_trackers for rec in _tracker.applied
        ]
        # P1 (2026-08-28): universe 数据源质量回写 —— 假码回测机械可辨
        if job.get("_universe_meta"):
            result["universe_meta"] = job["_universe_meta"]
            if job["_universe_meta"].get("is_mock"):
                result["universe_is_mock"] = True
        # B3: 复权模式回写, 前端可区分权益曲线的取价口径
        result["adjust_mode"] = adjust_mode
        # B2: 成交价假设回写, 前端/结果消费方可区分 fill 价格基准 (close/next_open)
        result["fill_price_mode"] = fill_price_mode
        # P0 修复 (2026-08-04): 数据来源质量标识 + 数据周期回写 —
        # 前端/消费方可区分 real/file/synthetic, 避免合成回测被误当真实结论.
        result["data_quality"] = summarize_data_quality(data_origins, data_quality_warnings)
        result["data_period"] = data_period
        # P0 补充 (2026-08-04): 中文用户可读数据警示列表 (合成回退/覆盖度不足等),
        # 持久化进结果 JSON, 前端据此展示警示条 (与 _backtest_worker 双侧一致).
        result["data_warnings"] = list(data_quality_warnings)
        # 24h 审计清偿（2026-09-22，F-C-03）：线程模式此前自建复权块（仅本地因子
        # 库判定），与 worker 模式的 ``build_adjustment_block`` 口径分叉 —— 同一
        # real+front/back 任务两模式给相反判定（worker ready / 线程 blocked）。
        # ``build_adjustment_block`` docstring 早已宣称「worker 与线程模式共用的
        # 唯一实现」，此处兑现：删自建、复用唯一实现（含 tick 分流）。
        from my_trader_pkg.adapters.backtest_reproducibility import build_adjustment_block

        adjustment_block = build_adjustment_block(
            [str(instrument.id) for instrument in all_instruments],
            adjust_mode,
            data_origins=data_origins,
            data_type=str(job.get("data_type") or ""),
        )
        data_snapshot = build_data_snapshot(
            job=job,
            # P0 查询身份收口：运行态只接受专属 query_snapshot_hash；旧
            # 历史旧字段仅保留在只读归档面，不能参与执行。该键由本函数入口
            # 的「缺失即生成」兜底保证存在（见函数开头的规范化指纹块）。
            query_snapshot_hash=job["query_snapshot_hash"],
            datasets=loaded_datasets,
            resolved_instrument_ids=[str(instrument.id) for instrument in all_instruments],
            adjustment=adjustment_block,
            execution={
                "venue_config": venue_config,
                "fill_model": fill_model_cfg,
                "latency_model": latency_model_cfg,
                "per_venue_configs": per_venue_configs,
                "exec_algorithms": registered_algos,
                "fill_price_mode": fill_price_mode,
                "file_ts_label": file_ts_label,
                "cache_bar_capacity": cache_config.bar_capacity,
                "business_guard_enabled": business_guard_enabled,
                "risk_engine_bypass": False,
                "instrument_limits": job.get("instrument_limits") or {},
                "cb_rules": job.get("cb_rules") or {},
                "initial_capital": initial_capital,
                # 9960-SECOND-01: 实际生效策略参数随执行配置原件封存, 比较资格只认
                # 封套绑定的原件, 不依赖 IPC/顶层字段是否被消费方完整保留。
                "parameters": parameters,
            },
        )
        result["query_snapshot_hash"] = job["query_snapshot_hash"]
        result["content_snapshot_hash"] = data_snapshot["content_snapshot_hash"]
        result["manifest_hash"] = data_snapshot["manifest_hash"]
        result["data_snapshot"] = data_snapshot
        result["reproducibility_status"] = data_snapshot["reproducibility_status"]
        # run_trace_id 贯穿: 结果 dict 回写关联标识 (与 _backtest_worker 双侧一致).
        if run_trace_id:
            result["run_trace_id"] = run_trace_id
        # R2-05 (2026-09-16): 证据链/隔离自检字段透传 —— 子进程 worker 已在
        # 其产物写入 trace_chain / isolation (校验失败显式 blocked)。此处仅
        # 保证线程/子进程两条路径的最终结果 dict 字段口径一致: 字段缺失时
        # 显式补 blocked 占位, **不得**静默省略 (省略会让消费方误判「无此风险」)。
        if "trace_chain" not in result:
            result["trace_chain"] = {
                "valid": False,
                "blocked": True,
                "block_reason": "trace_chain_not_recorded",
                "errors": ["trace_chain_not_recorded"],
                "events": [],
            }
        if "isolation" not in result:
            result["isolation"] = {
                "isolated": False,
                "records": 0,
                "composite_keys": 0,
                "errors": ["NO_RECORDS"],
            }
        # G2 (2026-08-26): 资金口径与身份披露 (账户管理 SPEC §4.5) —— 结果 json
        # 必含 initial_capital 与 trader_id, 任何回测产物可反查资金口径与引擎身份.
        result["initial_capital"] = initial_capital
        result["trader_id"] = backtest_trader_id(job_id)
        # BE-03: 性能监控摘要
        result["perf_monitor"] = perf_summary

        # H-02 修复 (2026-07-16): engine.dispose() 移至 finally 块统一处理,
        # 此处不再调用, 避免 _save_results / 报告生成抛异常时跳过 dispose 资源泄漏.

        attach_job_manifest(result, job)
        _save_results(job_id, result)

        # P1-B1: report 生成前校验 job_id (与 _save_results 同校验, 防路径穿越写报告)
        if _is_safe_job_id(job_id):
            from .backtest_report import generate_json_report, generate_report

            try:
                report_md = generate_report(result, strategy_id)
                report_path = _RESULTS_DIR / f"{job_id}_report.md"
                _atomic_write_text(report_path, report_md)
                logger.info(f"回测报告已生成 job={job_id} path={report_path}")
            except Exception as e:
                logger.warning(f"回测报告生成失败 job={job_id}: {e}")

            try:
                json_report = generate_json_report(result, strategy_id)
                json_path = _RESULTS_DIR / f"{job_id}_report.json"
                _atomic_write_text(
                    json_path,
                    json.dumps(json_report, ensure_ascii=False, indent=2, allow_nan=False),
                )
            except Exception as e:
                logger.warning(f"JSON 报告生成失败 job={job_id}: {e}")
        else:
            logger.warning(f"P1-B1: job_id 非法, 跳过报告生成: {job_id!r}")

        # F7: DONE 终态帧统一走降级重发入口 (超帧限时自动精简重发,
        # 完整结果已由 _save_results 落盘 + DB 旁路交付)
        _publish_terminal_result(bridge, result)
        logger.info(
            f"回测完成 job={job_id} run_trace_id={run_trace_id} iterations={engine.iteration} "
            f"metrics={result.get('metrics', {})}"
        )

    except Exception as e:
        logger.exception(f"回测失败 job={job_id}")
        # BR-01 (审计 2026-09-15): 异常终态落盘 (结构化 error_code) + F7 统一入口 —
        # run_backtest_from_config 消费方 (scheduler/grid trial) 此前只能拿到
        # 裸 FAILED dict, 失败原因全丢。
        from .backtest_errors import make_failed_result

        _failed_sync = make_failed_result(job_id, e)
        if run_trace_id:
            _failed_sync.setdefault("run_trace_id", run_trace_id)
        _save_results(job_id, _failed_sync)
        # F7: 异常路径的 FAILED 终态帧同样走降级重发入口
        _publish_terminal_result(bridge, _failed_sync)
    finally:
        # H-02 修复 (2026-07-16): engine.dispose() 统一在 finally 块执行,
        # 覆盖 try 内正常路径 / 异常 / 取消 return 三种出口, 加 None 守卫
        # (取消路径在 engine 构造前 return 时 engine 仍为 None). dispose 失败
        # 不掩盖原异常, 仅 warning 记录.
        if engine is not None:
            try:
                engine.dispose()
            except Exception as dispose_err:  # 销毁失败不阻断主流程
                logger.warning(f"engine.dispose 失败 job={job_id}: {dispose_err}")
        with _JOBS_LOCK:
            _CANCEL_EVENTS.pop(job_id, None)
            _THREADS.pop(job_id, None)
            # L-28 修复 (2026-07-21): finally 兜底摘除 _RUNNING_ENGINES 注册,
            # 防止 engine.run() 抛异常后 cancel_backtest 仍能拿到已 dispose 的 engine.
            _RUNNING_ENGINES.pop(job_id, None)
            # 2.1: 兜底清理超时标记 (异常路径下 run() 后的 pop 可能未执行)
            _TIMEOUT_FLAGS.pop(job_id, None)
        # HIGH-02 修复 (2026-07-16): 恢复入口处 pop 的 env, 把副作用限定在本函数
        # 执行窗口内, 避免线程级污染主线程/并发回测线程的 env 视图.
        # scoped_env_pop 的 close: 原值非 None → 还原, 原缺失 → 保持缺失.
        # try 前 return 的路径 _env_scope 尚未 enter, close 幂等无副作用.
        _env_scope.close()


def _spawn_backtest_thread(job: dict[str, Any], bridge: Any) -> threading.Thread:
    """2.2 (2026-08-04): 启动回测执行线程 (子进程/线程模式), 退出时释放并发信号量.

    调用方必须已持有 _BACKTEST_SEMAPHORE 一个槽位; 执行无论成败, finally 释放,
    保证等待队列消费能持续推进. 释放逻辑包在执行线程内部 (而非调用方),
    避免长时回测占用槽位提前释放.
    """
    job_id = job["job_id"]
    runner = _run_backtest_subprocess if _BACKTEST_USE_SUBPROCESS else _run_backtest_sync
    # run_trace_id 贯穿 (2026-08-05): 入口归一写回 job dict (提交方缺省时兜底),
    # 执行线程内绑定 ContextVar, 让排队/执行段全部日志自动附 trace_id 键.
    run_trace_id = _normalize_run_trace_id(job.get("run_trace_id"))
    job["run_trace_id"] = run_trace_id

    def _guarded() -> None:
        with use_trace_id(run_trace_id):
            try:
                runner(job, bridge)
            finally:
                _BACKTEST_SEMAPHORE.release()

    thread = threading.Thread(target=_guarded, daemon=True, name=f"bt-run-{job_id}")
    with _JOBS_LOCK:
        _THREADS[job_id] = thread
    thread.start()
    return thread


def _queue_consumer_loop() -> None:
    """2.2 (2026-08-04): 守护线程 — 按序从等待队列取 job, 阻塞等信号量空位后触发执行."""
    while True:
        entry = None
        with _JOBS_LOCK:
            if _WAIT_QUEUE:
                entry = _WAIT_QUEUE.pop(0)
        if entry is None:
            time_mod.sleep(0.1)
            continue
        job = entry["job"]
        bridge = entry["bridge"]
        job_id = job.get("job_id", "")
        # F5 修复 (2026-08-05): 排队取消打通 — 旧实现裸 acquire() 阻塞等空位,
        # 排队中点取消后 job 拿到槽位仍会 spawn 线程/子进程跑起来.
        # 现改为循环 acquire(timeout) 的可中断等待, 每轮检查 cancel_event;
        # 命中取消则推 CANCELLED 终态 + 清理注册表后释放槽位, 不进入执行.
        cancelled_while_waiting = False
        acquired = False
        while True:
            cancel_event = _CANCEL_EVENTS.get(str(job_id))
            if cancel_event is not None and cancel_event.is_set():
                cancelled_while_waiting = True
                break
            if _BACKTEST_SEMAPHORE.acquire(timeout=0.25):
                acquired = True
                break
        spawned = False
        try:
            if cancelled_while_waiting:
                # 排队期间已被取消: 发布 CANCELLED 终态 (走 F7 统一入口),
                # 清理注册表, 不浪费执行槽位也不进入执行
                logger.info("F5: job=%s 排队中已取消, 不进入执行", job_id)
                _publish_admission_cancelled(job_id, bridge, "排队中已取消")
                _cleanup_admission_registry(str(job_id))
            elif cancel_event is not None and cancel_event.is_set():
                # F5: acquire 后、spawn 前预检 — 覆盖等待期间到达的取消请求
                logger.info("F5: job=%s 获槽后已取消, 释放槽位不进入执行", job_id)
                _publish_admission_cancelled(job_id, bridge, "已获得槽位但已取消, 不启动回测")
                _cleanup_admission_registry(str(job_id))
            else:
                _spawn_backtest_thread(job, bridge)
                spawned = True
        except Exception as e:  # 队列消费不得崩溃退出
            logger.exception("2.2 队列消费启动回测失败 job=%s", job_id)
            with contextlib.suppress(Exception):
                bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "FAILED",
                        "error": f"排队任务启动失败: {e}",
                    }
                )
        finally:
            # 仅当确实持有槽位且未 spawn 时才归还: 排队中取消路径未 acquire
            # (acquired=False), 若误 release 会超发槽位导致并发上限失效.
            if acquired and not spawned:
                _BACKTEST_SEMAPHORE.release()


def _try_enqueue(job: dict[str, Any], bridge: Any) -> tuple[bool, int]:
    """C5 修复 (审计 2026-09-15): 等待队列容量检查与入队同锁原子完成.

    旧实现「计数检查」与「入队」分处两段锁, 并发提交可在两段之间都通过
    容量检查, 各超发 1 条突破 _WAIT_QUEUE_MAX。返回 (是否入队, 位次[1 起,
    拒绝时 -1]); 位次 = 入队后的队列长度, 供 QUEUED 帧展示。
    """
    with _JOBS_LOCK:
        if len(_WAIT_QUEUE) >= _WAIT_QUEUE_MAX:
            return False, -1
        _WAIT_QUEUE.append({"job": job, "bridge": bridge})
        return True, len(_WAIT_QUEUE)


def _start_queue_consumer() -> None:
    """2.2: 幂等启动队列消费守护线程 (全进程单实例)."""
    global _QUEUE_CONSUMER_STARTED
    with _JOBS_LOCK:
        if _QUEUE_CONSUMER_STARTED:
            return
        _QUEUE_CONSUMER_STARTED = True
    threading.Thread(target=_queue_consumer_loop, daemon=True, name="bt-queue-consumer").start()


async def run_backtest(
    job_id: str,
    strategy_id: str,
    symbol: str,
    start_date: str,
    end_date: str,
    initial_capital: float,
    parameters: dict[str, Any] | None = None,
    data_source: str | None = None,
    venue_config: dict[str, Any] | None = None,
    fill_model: dict[str, Any] | None = None,
    latency_model: dict[str, Any] | None = None,
    data_type: str | None = None,
    strategies: list[dict[str, Any]] | None = None,
    per_venue_configs: dict[str, dict[str, Any]] | None = None,
    exec_algorithms: list[str] | None = None,
    adjust_mode: str = "none",
    data_period: str | None = None,
    # BUG-BT-601 (审计 2026-08-19): B2/V2.12 字段此前未入签名, 经 **kwargs
    # 静默丢弃 —— Web 主路径 (IPC 提交) 的 fill_price_mode 恒回退 close、
    # universe 恒 None (股票池回测退化为单标的), 装配段 1697/740 读不到值。
    fill_price_mode: str = "close",
    universe: dict[str, Any] | None = None,
    # R2-08/T04 (2026-09-19): 条件单**必须显式入签名** —— 与 BUG-BT-601 同型：
    # 只经 **kwargs 会被静默丢弃，装配段读不到 ⇒ 用户以为生效、实际没挂单。
    conditional_orders: list[dict[str, Any]] | None = None,
    sizing_method: str | None = None,
    sizing_params: dict[str, Any] | None = None,
    extra_venues: list[dict[str, Any]] | None = None,
    query_snapshot_hash: str | None = None,
    **kwargs: Any,
) -> dict[str, Any]:
    if parameters is None:
        parameters = {}

    # run_trace_id 贯穿 (2026-08-05): 提交方 (Web 路由 / scheduler) 已生成则
    # 复用, 否则在提交入口兜底生成; 随 job dict 透传至排队/执行/worker/回推全链路.
    run_trace_id = _normalize_run_trace_id(kwargs.get("run_trace_id"))

    from .backtest_reproducibility import compute_query_snapshot_hash

    job = {
        "job_id": job_id,
        "run_trace_id": run_trace_id,
        "strategy_id": strategy_id,
        "symbol": symbol,
        "start_date": start_date,
        "end_date": end_date,
        "initial_capital": initial_capital,
        "parameters": parameters,
        "data_source": data_source,
        "venue_config": venue_config or {},
        "fill_model": fill_model,
        "latency_model": latency_model,
        "data_type": data_type,
        "strategies": strategies,
        "per_venue_configs": per_venue_configs or {},
        "exec_algorithms": exec_algorithms or [],
        # B3: 复权模式 (none/front/back), 引擎按复权口径取价
        "adjust_mode": adjust_mode,
        # 2026-08-04 datadir 改造: 数据周期 (1m/5m/15m/30m/60m/1d/1w/1M),
        # 非空时 BarType 与 xtquant 取数周期对齐; 缺省维持 legacy 行为.
        "data_period": data_period,
        # BUG-BT-601: B2 成交价假设 + V2.12 universe 进 job dict (装配段消费)。
        "fill_price_mode": fill_price_mode,
        "universe": universe,
        # R2-08/T04 (2026-09-19): 条件单（Web 边界已校验过一次，Engine 侧再解析一次）
        "conditional_orders": conditional_orders,
        "sizing_method": sizing_method,
        "sizing_params": sizing_params or {},
        "extra_venues": extra_venues or [],
        "query_snapshot_hash": query_snapshot_hash,
    }
    if not job["query_snapshot_hash"]:
        job["query_snapshot_hash"] = compute_query_snapshot_hash(job)

    bridge = kwargs.get("_bridge")
    if bridge is None:
        logger.error("backtest_run 缺少 bridge 引用，无法推送进度")
        return {"success": False, "error": "bridge not available"}
    # run_trace_id 贯穿: 装饰层统一给后续全部进度/结果事件注入关联标识
    # (事件已含 run_trace_id 时以原值为准), 免逐点改造.
    bridge = _TraceInjectingBridge(bridge, run_trace_id, job)
    logger.info(
        "回测提交 job=%s run_trace_id=%s strategy=%s symbol=%s",
        job_id,
        run_trace_id,
        strategy_id,
        symbol,
    )

    cancel_event = threading.Event()
    with _JOBS_LOCK:
        # LOW-02 修复 (2026-07-16): 同 job_id 复用时 (理论上 job_id 应唯一, 但 UUID
        # 碰撞 / 测试 fixture 复用 / 桌面端重试均可能触发), 直接覆盖会让旧 job 的
        # cancel_event 永远无法被 set, 旧回测线程失去取消能力. 覆盖前先 set 旧 event,
        # 让旧 cancel 立即生效 (旧回测若仍在 run() 中, 会在 run() 返回后立刻走 CANCELLED).
        old_event = _CANCEL_EVENTS.get(job_id)
        if old_event is not None and old_event is not cancel_event:
            old_event.set()
            logger.warning(
                "backtest job_id=%s 复用: 旧 cancel_event 已强制 set, 旧回测将在 run() 完成后取消",
                job_id,
            )
        _CANCEL_EVENTS[job_id] = cancel_event

    try:
        # 2.2 (2026-08-04): 并发限流 — 非阻塞 acquire; 成功立即执行, 失败进内存
        # 等待队列并发布 QUEUED 进度事件; 队满直接 FAILED + CONCURRENCY_LIMIT.
        # BE-01 修复 (2026-07-21): 子进程模式, 支持运行中真正中断.
        # 合并解冲突 (2026-08-04): 保留 2.2 有界队列准入 (含队满拒绝/消费推进/
        # 启动失败归还槽位), 并补发任务 #1 契约的 stage=queued 事件 —
        # 立即路径在启动前补发, 排队路径 QUEUED 事件已带 stage=queued;
        # _run_with_admission 保留供直接单测使用, 执行槽位由 _BACKTEST_SEMAPHORE
        # 单一权威源管理 (避免双信号量嵌套 acquire 死锁风险).
        if _BACKTEST_SEMAPHORE.acquire(blocking=False):
            try:
                bridge.publish_backtest_update(
                    {
                        "job_id": job_id,
                        "status": "RUNNING",
                        "progress": 0.0,
                        "stage": "queued",
                        "stage_message": "已获得执行槽位, 准备启动回测",
                    }
                )
            except Exception:  # 进度事件失败不阻断启动
                logger.debug("queued 阶段事件推送失败 job=%s (忽略)", job_id)
            try:
                _spawn_backtest_thread(job, bridge)
            except Exception:
                # 2.2 护栏: 线程创建/启动失败时异常会向外重抛, 必须归还信号量槽位,
                # 否则每次启动失败永久损失一个执行槽位, 并发容量逐步枯竭.
                _BACKTEST_SEMAPHORE.release()
                raise
        else:
            # C5 修复 (审计 2026-09-15): 容量检查与入队收口到 _try_enqueue
            # 同一把锁内原子完成 — 旧实现两段锁之间并发提交可各自通过容量
            # 检查, 每次竞态各超发 1 条突破 _WAIT_QUEUE_MAX。
            _enqueued, _queue_pos = _try_enqueue(job, bridge)
            if not _enqueued:
                with _JOBS_LOCK:
                    _CANCEL_EVENTS.pop(job_id, None)
                logger.warning(
                    "2.2 回测等待队列已满, 拒绝 job=%s (队列上限=%s, 并发上限=%s)",
                    job_id,
                    _WAIT_QUEUE_MAX,
                    _MAX_CONCURRENT_BACKTESTS,
                )
                _publish_terminal_result(
                    bridge,
                    {
                        "job_id": job_id,
                        "status": "FAILED",
                        "progress": 0.0,
                        "error": (
                            f"回测并发已满且等待队列已达上限 {_WAIT_QUEUE_MAX}, "
                            "请待已有任务完成后再提交"
                        ),
                        "error_code": "CONCURRENCY_LIMIT",
                        # 队列拒绝也是终态，必须沿用统一的 schema1 封套；
                        # _TraceInjectingBridge 会为真实入口预构造 pending manifest。
                        "job_manifest": (
                            bridge._pending_manifest
                            if isinstance(bridge, _TraceInjectingBridge)
                            else None
                        ),
                    },
                )
                return {
                    "success": False,
                    "job_id": job_id,
                    "error_code": "CONCURRENCY_LIMIT",
                    "error": "backtest wait queue full",
                }
            _start_queue_consumer()
            logger.info(
                "2.2 回测 job=%s run_trace_id=%s 进入等待队列 (位次=%s, 并发上限=%s)",
                job_id,
                run_trace_id,
                _queue_pos,
                _MAX_CONCURRENT_BACKTESTS,
            )
            bridge.publish_backtest_update(
                {
                    "job_id": job_id,
                    "status": "QUEUED",
                    "progress": 0.0,
                    "stage": "queued",
                    "stage_message": (f"回测并发已满, 排队等待中 (位次 {_queue_pos})"),
                }
            )
        return {"success": True, "job_id": job_id, "run_trace_id": run_trace_id}
    except Exception:
        # BUG-H2-201 (2026-08-17): QUEUED 帧推送失败时 _WAIT_QUEUE 已入队且
        # cancel_event 被摘除 —— 消费线程稍后仍会 spawn 该 job, 形成不可取消的
        # 僵尸任务. 异常回滚须对称摘除队列条目 (已入队的 job 才可能匹配, 无害).
        with _JOBS_LOCK:
            _CANCEL_EVENTS.pop(job_id, None)
            _WAIT_QUEUE[:] = [
                entry
                for entry in _WAIT_QUEUE
                if not (isinstance(entry, dict) and entry.get("job", {}).get("job_id") == job_id)
            ]
        raise


async def cancel_backtest(job_id: str, **kwargs: Any) -> dict[str, Any]:
    # BE-01 修复 (2026-07-21): 子进程模式下, cancel 可直接终止子进程.
    with _JOBS_LOCK:
        event = _CANCEL_EVENTS.get(job_id)
        subproc = _SUBPROCESSES.get(job_id)

    if event is None and subproc is None:
        return {"success": False, "error": f"job {job_id} not found or already completed"}

    if event is not None:
        event.set()

    if subproc is not None:
        # 子进程模式: 直接终止子进程
        # 观察项登记 (2026-08-04 回测运行时审计): Windows 上该 terminate 即 TerminateProcess
        # 硬杀, 无 SIGTERM 信号语义 (同上方轮询路径)。
        logger.warning(
            "BE-01 cancel job %s: 子进程模式, 直接发送 SIGTERM (pid=%s)",
            job_id,
            subproc.pid,
        )
        try:
            subproc.terminate()
        except Exception as e:
            logger.warning(f"BE-01 cancel job={job_id}: SIGTERM 失败: {e}")
        return {
            "success": True,
            "job_id": job_id,
            "warning": "子进程已收到 SIGTERM, 正在终止",
        }

    # 线程模式: L-28 修复 (2026-07-21) 主动调用 BacktestEngine.stop() 让 run() 尽快退出.
    # 旧实现 (HIGH-03 修复) 仅 set cancel_event, 但 cancel_event 只在 run() 前后检查,
    # 一旦 run() 启动则必须等当前回测跑完才能生效. 现在通过 _RUNNING_ENGINES 注册表
    # 拿到 engine 实例调 stop() — NT BacktestEngine.run() 内部会在事件之间检查
    # stop_flag 提前退出, 实现即时取消 (best-effort, 依赖 NT 版本支持 stop()).
    engine_interrupted = _interrupt_engine_run(job_id)
    if engine_interrupted:
        logger.info(
            "L-28: cancel_backtest job=%s 已调用 engine.stop() 中断 run()",
            job_id,
        )
        warning = None  # engine.stop() 已触发即时中断, 不需要 warning
    else:
        # 无 engine 注册 (job 未进入 run() 阶段 / 已结束 / NT 版本不支持 stop)
        logger.warning(
            "Cancel requested for job %s; will take effect after current engine.run() "
            "completes (NT 同步阻塞)",
            job_id,
        )
        warning = "Cancel will take effect after current backtest completes"
    logger.info(f"回测取消请求 job={job_id}")
    return {
        "success": True,
        "job_id": job_id,
        "engine_interrupted": engine_interrupted,
        "warning": warning,
    }


def get_available_strategies() -> list[dict[str, Any]]:
    """返回回测可用策略清单（B3 + F-P2-2：含 schema.fields 供前端动态参数表单）。"""
    from strategies.registry import _config_field_names, get_backtestable_entries

    def _describe(entry: Any, strategy_id: str) -> str:
        cls = getattr(entry, "strategy_cls", None)
        doc = (getattr(cls, "__doc__", None) or "").strip()
        if doc:
            first = doc.splitlines()[0].strip()
            if first:
                return first[:160]
        return strategy_id

    def _schema_from_entry(entry: Any) -> dict[str, Any] | None:
        """序列化可配字段为前端 StrategyConfigSchema；失败返回 None（JSON 回退）。"""
        cfg = getattr(entry, "config_cls", None)
        if cfg is None:
            return None
        skip = {"instrument_id", "bar_type"}
        try:
            names = _config_field_names(cfg) - skip
        except Exception:
            return None
        if not names:
            return None

        # BUG-BT-611 (审计 2026-08-19): optional 字段 (无默认值) 的类型按
        # config_cls 字段注解推断 —— 旧实现只看默认值类型, default=None 时
        # 一律降级 "string", 前端动态参数表单对数值参数渲染文本框,
        # 提交 "5" 字符串直达策略校验。注解名匹配: bool → float → int 顺序
        # (str(float) 不含 "int" 子串; Optional[int]/int | None 均含 "int")。
        def _annotation_type_map() -> dict[str, str]:
            out: dict[str, str] = {}
            try:
                import msgspec

                for f in msgspec.structs.fields(cfg):
                    s = str(f.type)
                    if "bool" in s:
                        out[f.name] = "bool"
                    elif "float" in s:
                        out[f.name] = "float"
                    elif "int" in s:
                        out[f.name] = "int"
            except Exception as e:  # SAST B110: 非 msgspec Struct 探测失败属预期, 留痕不静默
                logger.debug("[backtest] msgspec 注解提取跳过 (%s): %s", type(cfg).__name__, e)
            try:
                from dataclasses import fields as _dc_fields

                for df in _dc_fields(cfg):
                    s = str(df.type)
                    if df.name in out:
                        continue
                    if "bool" in s:
                        out[df.name] = "bool"
                    elif "float" in s:
                        out[df.name] = "float"
                    elif "int" in s:
                        out[df.name] = "int"
            except Exception as e:  # SAST B110: 非 dataclass 探测失败属预期, 留痕不静默
                logger.debug("[backtest] dataclass 注解提取跳过 (%s): %s", type(cfg).__name__, e)
            return out

        ann_types = _annotation_type_map()
        defaults = dict(getattr(entry, "default_params", None) or {})
        fields: list[dict[str, Any]] = []
        for name in sorted(names):
            default = defaults.get(name)
            if isinstance(default, bool):
                ftype = "bool"
            elif isinstance(default, int) and not isinstance(default, bool):
                ftype = "int"
            elif isinstance(default, float):
                ftype = "float"
            elif default is None:
                # optional 字段: 注解优先 (数值参数不得降级 string), 无注解回退 string
                ftype = ann_types.get(name, "string")
                default = ""
            else:
                ftype = "string"
            fields.append(
                {
                    "name": name,
                    "type": ftype,
                    "default": default,
                    "optional": name not in defaults,
                }
            )
        return {"fields": fields}

    def _has_schema(entry: Any) -> bool:
        return _schema_from_entry(entry) is not None

    # R-BT-01: 清单侧同源懒注册（独立审计必修——此前仅执行侧接线，清单仍走 fallback 壳）
    from strategies.backtest_entries import ensure_all_backtest_registered

    ensure_all_backtest_registered()
    entries = get_backtestable_entries()
    if entries:
        out: list[dict[str, Any]] = []
        for k, entry in entries.items():
            cat = getattr(entry, "category", None)
            cat_val = getattr(cat, "value", None) or (str(cat) if cat else "自定义")
            schema = _schema_from_entry(entry)
            item: dict[str, Any] = {
                "id": k,
                "name": k,
                "category": cat_val,
                "description": _describe(entry, k),
                "has_schema": schema is not None,
                "recommended_data_type": getattr(entry, "data_type", "bar") or "bar",
            }
            if schema is not None:
                item["schema"] = schema
            out.append(item)
        return out
    # registry._REGISTRY 为空时 fallback 到 __init__._REGISTRY（由 _register() 填充）
    from strategies import STRATEGY_REGISTRY

    return [
        {
            "id": k,
            "name": k,
            "category": "自定义",
            "description": k,
            "has_schema": False,
            "recommended_data_type": "bar",
        }
        for k in STRATEGY_REGISTRY
    ]


def get_saved_results(limit: int = 50) -> list[dict[str, Any]]:
    return read_saved_results(
        _RESULTS_DIR,
        limit,
        enumerate_files=iter_result_files,
        log=logger,
        format_saved_at=lambda mtime: datetime.fromtimestamp(mtime, UTC).isoformat(),
    )


def get_result_by_job_id(job_id: str) -> dict[str, Any] | None:
    # P1-B1: 防路径穿越读文件 (job_id 含 ../ 会读到 _RESULTS_DIR 之外)
    if not _is_safe_job_id(job_id):
        logger.warning(f"P1-B1: get_result_by_job_id 拒绝非法 job_id: {job_id!r}")
        return None
    try:
        path = _RESULTS_DIR / f"{job_id}.json"
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning(f"读取回测结果失败 job_id={job_id}: {e}")
    return None


def create_backtest_callbacks(bridge: Any) -> dict[str, Any]:
    async def _run(**kwargs: Any) -> dict[str, Any]:
        kwargs["_bridge"] = bridge
        return await run_backtest(**kwargs)

    async def _cancel(**kwargs: Any) -> dict[str, Any]:
        return await cancel_backtest(**kwargs)

    return {"backtest_run": _run, "backtest_cancel": _cancel}


def run_backtest_from_config(config: Any, run_trace_id: str | None = None) -> dict[str, Any]:
    """从标准化 ``BacktestConfig`` 运行一次回测（同步桥接）.

    参数
    ----------
    config : BacktestConfig
        来自 ``adapters.backtest_config`` 的标准化配置.
    run_trace_id : str | None
        全链路关联标识; 提交方 (如 backtest_scheduler) 生成后传入,
        缺省时本入口兜底生成.

    返回
    -------
    dict
        包含 status / metrics / equity_curve / trades 的结果 dict.
    """
    from .backtest_config import BacktestConfig

    if not isinstance(config, BacktestConfig):
        raise TypeError(f"需要 BacktestConfig，实际: {type(config).__name__}")

    from my_trader_pkg.common import uuid_hex

    job_id = config.job_id or f"bt-{uuid_hex()[:12]}"
    # run_trace_id 贯穿: 提交方未生成时兜底, 随 job dict 进入执行链路.
    run_trace_id = _normalize_run_trace_id(run_trace_id)
    job = {
        "job_id": job_id,
        "parent_run_id": config.parent_run_id,
        "run_trace_id": run_trace_id,
        "strategy_id": config.strategy_id,
        "symbol": config.symbol,
        "start_date": config.start_date,
        "end_date": config.end_date,
        "initial_capital": config.initial_capital,
        "parameters": config.parameters,
        "data_source": config.data_source,
        "file_ts_label": config.file_ts_label,
        "cache_bar_capacity": config.cache_bar_capacity,
        "strategy_commit_sha": config.strategy_commit_sha,
        "query_snapshot_hash": getattr(config, "query_snapshot_hash", None),
        # M-07 修复 (2026-07-16): 透传高级配置, 让 run_single_backtest /
        # _run_backtest_sync 能拿到 venue_config / fill_model / latency_model /
        # 业务守卫 (instrument_limits / cb_rules), 消除"标准化配置入口无法
        # 进入高级 venue/撮合模型/涨跌停守卫"的缺口. 缺省值与 BacktestConfig 默认一致.
        "data_type": config.data_type,
        "venue_config": dict(config.venue_config) if config.venue_config else {},
        "fill_model": config.fill_model,
        "latency_model": config.latency_model,
        "instrument_limits": (dict(config.instrument_limits) if config.instrument_limits else {}),
        "cb_rules": dict(config.cb_rules) if config.cb_rules else None,
        # B3: 复权模式透传 (标准化配置 → 引擎取价口径)
        "adjust_mode": getattr(config, "adjust_mode", "none") or "none",
        # B2: 成交价假设透传 (标准化配置 → 数据层 fill 价格基准)
        "fill_price_mode": getattr(config, "fill_price_mode", "close") or "close",
        # 2.5 (2026-08-04): 数据周期透传 (寻优/网格/定时路径经 BacktestConfig 进入
        # runner); None 时维持 legacy 行为.
        "data_period": getattr(config, "data_period", None),
        # R2-08/T04 (2026-09-19): 条件单透传（寻优/网格/定时路径经 BacktestConfig 进入
        # runner；缺省 None ⇒ 行为与接线前完全一致）。
        "conditional_orders": getattr(config, "conditional_orders", None),
        "sizing_method": getattr(config, "sizing_method", None),
        "sizing_params": dict(getattr(config, "sizing_params", {}) or {}),
        "extra_venues": [dict(x) for x in (getattr(config, "extra_venues", []) or [])],
        # 2026-10-15（输入身份统一）：湖仓封存日线输入的声明身份，透传给
        # build_data_snapshot 记进 manifest，使回测与 intel 链引用同一份身份。
        "daily_market_input": getattr(config, "daily_market_input", None),
        "daily_market_sha256": getattr(config, "daily_market_sha256", None),
    }
    from .backtest_reproducibility import compute_query_snapshot_hash

    # NT replay 合同：显式传入的查询指纹（manifest 绑定）优先；缺失时才由
    # 规范化 job 生成唯一查询口径指纹，避免回放口径被就地重算覆盖。
    if not job["query_snapshot_hash"]:
        job["query_snapshot_hash"] = compute_query_snapshot_hash(job)

    class _FakeBridge:
        def publish_backtest_update(self: Any, event: Any) -> None:
            logger.debug(f"backtest event: {event.get('status', '?')}")

    # 未经 _run_with_admission 的直调路径: 同样绑定 ContextVar + 事件注入,
    # 保证日志键与事件载荷携带 run_trace_id.
    with use_trace_id(run_trace_id):
        logger.info(
            "回测启动 (config 入口) job=%s run_trace_id=%s strategy=%s",
            job_id,
            run_trace_id,
            config.strategy_id,
        )
        _run_backtest_sync(job, _TraceInjectingBridge(_FakeBridge(), run_trace_id, job))

    result = get_result_by_job_id(job_id)
    if result is None:
        return {
            "job_id": job_id,
            "run_trace_id": run_trace_id,
            "status": "FAILED",
            "metrics": {},
            "equity_curve": [],
            "trades": [],
        }
    # R5-06 (2026-09-20): 参与率约束 + √冲击成本结果层折算（缺省关闭，零回归）。
    # 配置入口 ``config.impact_model``/``job["impact_model"]``：
    #   {"enabled": true, "max_participation": 0.1, "sigma": 0.01,
    #    "curve": "sqrt|linear", "volume_by_inst_day": {(inst, day): vol}}
    # 注意：NT Rust FillModel 无成交量钩子，本折算为结果层成本修正（收益扣减），
    # 不改变引擎撮合语义；volume 缺失时诚实跳过并写 impact_model_note。
    _impact_cfg = getattr(config, "impact_model", None)
    if isinstance(_impact_cfg, dict) and _impact_cfg.get("enabled"):
        result = _apply_impact_model_to_result(result, _impact_cfg)
    # R5-15 (2026-09-20): 回测产物钉住数据集版本（重跑可回溯比对）。
    # 采样指纹此入口不可得（bars 在执行链深处）→ 降级标识 + 显式标注；
    # 完整指纹由数据加载链路上浮后另接（见 dataset_version.py 注释）。
    from my_trader_pkg.adapters.dataset_version import compute_dataset_version

    _symbols = [config.symbol] if isinstance(config.symbol, str) else list(config.symbol or [])
    result["dataset"] = compute_dataset_version(
        data_source=str(config.data_source or "unknown"),
        symbols=_symbols,
        start_date=str(config.start_date),
        end_date=str(config.end_date),
        fingerprint=None,
    )
    return result


def _apply_impact_model_to_result(result: dict[str, Any], cfg: dict[str, Any]) -> dict[str, Any]:
    """R5-06: 把参与率/冲击成本折算应用到回测结果（trades → 调整后字段）."""
    from my_trader_pkg.strategy_support._backtest_helpers import apply_participation_impact

    volume_map = cfg.get("volume_by_inst_day") or {}
    if not volume_map:
        result["impact_model_note"] = "volume_by_inst_day 缺失，冲击成本折算跳过（fail-visible）"
        result["impact_cost_bps_total"] = None
        return result
    fills: list[dict[str, Any]] = []
    for t in result.get("trades") or []:
        if not isinstance(t, dict):
            continue
        day = str(t.get("day") or t.get("date") or str(t.get("timestamp", ""))[:10])
        fills.append(
            {
                "instrument_id": t.get("instrument_id") or t.get("symbol") or "",
                "qty": t.get("qty") or t.get("quantity") or 0.0,
                "price": t.get("price") or t.get("avg_price") or 0.0,
                "side": t.get("side") or "BUY",
                "day": day,
            }
        )
    applied = apply_participation_impact(
        fills,
        {(str(k[0]), str(k[1])): float(v) for k, v in volume_map.items()} if volume_map else {},
        max_participation=float(cfg.get("max_participation", 0.10)),
        sigma=float(cfg.get("sigma", 0.01)),
        curve=str(cfg.get("curve", "sqrt")),
    )
    result["impact_cost_bps_total"] = applied["impact_cost_bps_total"]
    result["impact_cost_value"] = applied["impact_cost_value"]
    result["truncated_qty_total"] = applied["truncated_qty_total"]
    result["trades_impact_adjusted"] = applied["fills"]
    if applied["warnings"]:
        result["impact_model_note"] = "volume 缺失明细: " + ",".join(applied["warnings"][:20])
    return result


def run_sync_backtest(
    strategy_id: str,
    symbol: str = "600000.XSHG",
    initial_capital: float = RESEARCH_BACKTEST_INITIAL_CASH,
    parameters: dict[str, Any] | None = None,
    data_source: str | None = None,
    lookback_days: int = 180,
) -> dict[str, Any]:
    """便捷同步回测函数（使用标准化配置桥接）.

    参数
    ----------
    strategy_id : str
        策略ID.
    symbol : str
        标的代码.
    initial_capital : float
        初始资金.
    parameters : dict | None
        策略参数覆盖.
    data_source : str | None
        数据源路径.
    lookback_days : int
        回看天数.

    返回
    -------
    dict
        回测结果 dict.
    """
    from .backtest_config import BacktestConfig

    config = BacktestConfig(
        strategy_id=strategy_id,
        symbol=symbol,
        initial_capital=initial_capital,
        parameters=parameters or {},
        data_source=data_source,
        lookback_days=lookback_days,
    )
    return run_backtest_from_config(config)
