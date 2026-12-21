"""回测子进程 worker —— BE-01 修复 (2026-07-21).

NT BacktestEngine.run() 是同步阻塞调用无法中断, 本模块将回测执行放入独立子进程,
父进程可通过 SIGTERM/SIGKILL 真正中断运行中的回测.

通信协议:
- 输入: 从 ``--job-file <path>`` 读取 JSON job dict
- 输出: 将结果写入 ``{job_file}.result.json``（``Path(str(job_file)+".result.json")``）, 退出码 0
- 异常: 将结构化错误写入同路径 result 文件 (status=FAILED + error_code), 退出码 1
- 进度: 旁路写入 ``{job_file}.progress.json``（stage / progress / message）
- 取消: 收到 SIGTERM 后优雅退出, SIGKILL 强制终止

使用方式:
    python -m my_trader_pkg.adapters._backtest_worker --job-file /tmp/bt_job_xxx.json
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import signal
import sys
import threading
import time

from pathlib import Path
from typing import Any

from my_trader_pkg.adapters.backtest_config import (
    build_backtest_cache_config,
    validate_file_ts_label,
)
from nautilus_trader.common import LogLevel

logger = logging.getLogger(__name__)

# 取消标志 (由 SIGTERM handler 设置)
_cancel_requested = False
# 进度旁路文件（由 main 注入，供阶段上报）
_progress_file: Path | None = None

# BR-03 (审计 2026-09-15): 父进程 (Engine) 崩溃后 worker 的自退出口径 —
# 父亡后 result 文件无人消费, 硬退出无损; 73 为专保留退出码, 供日志归因。
_WORKER_PARENT_GONE_EXIT = 73


def _on_sigterm(signum: int, frame: Any) -> None:
    global _cancel_requested
    _cancel_requested = True
    logger.warning("收到 SIGTERM, 回测将在当前 iteration 完成后退出")


def _hard_exit_parent_gone() -> None:
    os._exit(_WORKER_PARENT_GONE_EXIT)


def _watch_parent_liveness(
    parent_pid: int,
    poll_interval: float = 5.0,
    on_parent_gone: Any = None,
) -> threading.Thread:
    """BR-03 (审计 2026-09-15): 父进程存活看门狗.

    Engine 进程崩溃后 Windows 下 worker 子进程继续存活 (无 Job Object 联动),
    Web 侧 reaper 只改 DB 状态不杀 OS 进程 — 孤儿 worker 持续烧 CPU 直至自然
    跑完, 挂死则永久驻留。守护线程按 ``poll_interval`` 轮询父 pid (psutil,
    best-effort: Windows pid 复用可能误判存活, 不误杀), 父亡即调
    ``on_parent_gone`` (缺省硬退出, 退出码 73)。
    """
    callback = on_parent_gone or _hard_exit_parent_gone

    def _poll() -> None:
        while True:
            try:
                import psutil

                if not psutil.pid_exists(parent_pid):
                    logger.warning(
                        "worker 父进程已退出 (pid=%s), worker 自行终止 (exit=%d)",
                        parent_pid,
                        _WORKER_PARENT_GONE_EXIT,
                    )
                    callback()
                    return
            except ImportError:
                logger.debug("psutil 不可用, 父存活看门狗退出 (best-effort)")
                return
            except Exception as poll_err:  # 轮询失败不致命, 下一轮再试
                logger.debug("父存活轮询失败 (pid=%s): %s", parent_pid, poll_err)
            time.sleep(poll_interval)

    t = threading.Thread(target=_poll, daemon=True, name="worker-parent-watchdog")
    t.start()
    return t


def _ensure_sys_path() -> list[str]:
    """确保 my_trader/ 仓库根在 sys.path，供正式包 my_trader_pkg 解析。

    禁止再把 my_trader_pkg/ 或 adapters/ 当导入根插入（会复活裸名）。
    """
    repo_root = str(Path(__file__).resolve().parent.parent.parent)
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    return [repo_root]


def _write_progress(
    stage: str, progress: float, message: str = "", warnings: list[str] | None = None
) -> None:
    """B4: 写阶段进度旁路文件，供父进程轮询推送 WS。

    P0 补充 (2026-08-04): ``warnings`` 非空时随进度事件下发 data_warnings,
    前端无需等 DONE 即可展示数据警示条.
    """
    if _progress_file is None:
        return
    try:
        from my_trader_pkg.adapters.backtest_errors import STAGE_LABELS

        payload = {
            "stage": stage,
            "progress": float(progress),
            "message": message or STAGE_LABELS.get(stage, stage),
        }
        if warnings:
            payload["data_warnings"] = [str(w) for w in warnings]
        # F4 修复 (2026-08-05): progress 旁路文件改为 tmp + os.replace 原子写.
        # 父进程 0.5s 轮询读该文件, 旧实现 write_text 直写非原子 — 读取窗口落在
        # 写入中途会看到半截 JSON (Windows 下写读竞争更频繁), 表现为进度抖动/丢失.
        # 口径与同文件 result.json 的既有原子写一致;
        # 注意 Windows 上 os.replace 可原子覆盖已存在的目标文件.
        tmp_path = Path(str(_progress_file) + ".tmp")
        try:
            tmp_path.write_text(
                json.dumps(payload, ensure_ascii=False, allow_nan=False),
                encoding="utf-8",
            )
            os.replace(tmp_path, _progress_file)
        except OSError:
            # 写失败时清理 tmp 残留, 避免残留半截文件干扰后续读取
            with contextlib.suppress(OSError):
                tmp_path.unlink(missing_ok=True)
            raise
    except OSError as e:
        logger.debug("写 progress 文件失败: %s", e)


def _start_run_heartbeat(job_id: str, interval: float = 30.0) -> threading.Event:
    """C9 修复 (审计 2026-09-15): engine.run() 进行中日志心跳.

    长回测期间前端进度恒 0.45 无法区分正常长跑与挂死; 心跳线程按周期输出
    ``engine.run()`` 进行中日志 (WARNING 级, 生产可见), stop 后立即停。
    """
    stop = threading.Event()

    def _beat() -> None:
        n = 0
        while not stop.wait(interval):
            n += 1
            logger.warning(
                "job=%s engine.run() 进行中: 已运行 %d 个心跳周期 (%.0fs)",
                job_id,
                n,
                n * interval,
            )

    threading.Thread(target=_beat, daemon=True, name=f"bt-run-heartbeat-{job_id}").start()
    return stop


def _run_backtest_in_subprocess(job: dict[str, Any]) -> dict[str, Any]:
    """在子进程中执行回测, 返回结果 dict."""
    from my_trader_pkg.adapters.backtest_reproducibility import (
        attach_job_manifest,
        compute_query_snapshot_hash,
        execution_provenance,
    )

    job["_execution_provenance"] = execution_provenance()
    # P0 查询身份收口（执行边兜底，2026-11-02）：Web 请求边界与提交入口已显式
    # 生成 query_snapshot_hash；本 worker 也被非 Web 生产者（research 实验链、
    # 直调 worker 的夹具、job.json 直跑）使用，缺该字段时 build_data_snapshot
    # 硬取会 KeyError 并被 catch-all 转 FAILED。缺失即由规范化 job 生成；
    # 显式指纹（回放 manifest 绑定）优先，不回退旧 data_snapshot_hash。
    if not job.get("query_snapshot_hash"):
        job["query_snapshot_hash"] = compute_query_snapshot_hash(job)
    # 在加载行情或构造引擎前拒绝非法文件时间口径。
    try:
        file_ts_label = validate_file_ts_label(job.get("file_ts_label", "open"))
        cache_config = build_backtest_cache_config(job.get("cache_bar_capacity"))
    except ValueError as exc:
        from my_trader_pkg.adapters.backtest_errors import make_failed_result

        return attach_job_manifest(
            make_failed_result(str(job.get("job_id") or "unknown"), exc), job
        )

    # 强制禁用实盘环境变量 (与 _run_backtest_sync 一致)
    for env_key in ("MT_LIVE_TRADING_ALLOW",):
        os.environ.pop(env_key, None)

    from my_trader_pkg.strategy_support._backtest_helpers import (
        add_venues_and_instruments,
        apply_slippage_fill_models,
        collect_results,
        drain_data_load_warnings,
        infer_price_ref,
        load_data,
        parse_per_venue_slippage,
        resolve_time_range,
        summarize_data_quality,
        try_load_bars_from_xtquant_cache,
        try_load_ticks_from_xtquant_cache,
    )
    from nautilus_trader.config import LoggerConfig as LoggingConfig
    from nautilus_trader.model import TraderId

    from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine

    from my_trader_pkg.adapters.backtest_errors import (
        STAGE_AGGREGATING,
        STAGE_LOADING_DATA,
        STAGE_RUNNING,
        STAGE_WARMUP,
        make_failed_result,
    )
    from my_trader_pkg.adapters.backtest_config import (
        RESEARCH_BACKTEST_INITIAL_CASH,
        backtest_trader_id,
    )

    # R2-05 (2026-09-16): 跨域交易链证据录制 —— 该能力此前零生产调用方
    # (「能力有、接线无」)。此处是本进程唯一生产出口: 回测产物侧最小可行
    # 五阶段映射 (非跨进程事件总线, 见 trace_chain_recorder docstring)。
    from my_trader_pkg.common.trace_chain_recorder import TraceChainRecorder

    job_id = job["job_id"]
    end_date = job.get("end_date", "")
    initial_capital = float(job.get("initial_capital", RESEARCH_BACKTEST_INITIAL_CASH))
    data_source = job.get("data_source") or None
    venue_config = job.get("venue_config") or {}
    if not isinstance(venue_config, dict):
        venue_config = {}
    venue_config.setdefault("starting_balance", initial_capital)
    data_type_override = str(job.get("data_type") or "").strip().lower() or None
    adjust_mode = str(job.get("adjust_mode") or "none").strip().lower()
    fill_price_mode = str(job.get("fill_price_mode") or "close").strip().lower()
    per_venue_configs = job.get("per_venue_configs") or {}
    exec_algorithms_req = job.get("exec_algorithms") or []
    # D4/冒烟配套 (2026-08-05): job 显式声明 allow_synthetic=True 时直接走合成
    # 数据, 跳过 xtquant/datadir 取数链路 (测试/无行情环境确定性); 未声明时保持
    # 现有「xtquant 缓存优先 → 显式 opt-in 合成回退」行为, 生产零变更。
    allow_synthetic_requested = bool(job.get("allow_synthetic") or False)

    from my_trader_pkg.adapters.backtest_runner import (
        _XT_PERIODS,
        _build_exec_algorithm,
        _build_strategy_from_spec,
        _normalize_strategies,
    )

    # 2026-08-04 datadir 改造: data_period 白名单校验（与 runner 同语义）.
    data_period_raw = job.get("data_period")
    data_period: str | None = None
    if data_period_raw:
        _dp = str(data_period_raw).strip()
        if _dp in _XT_PERIODS:
            data_period = _dp

    specs = _normalize_strategies(job)
    if not specs:
        return make_failed_result(job_id, ValueError("缺少 strategy_id"))
    if job.get("conditional_orders") not in (None, "", [], {}) and len(specs) != 1:
        raise ValueError("conditional_orders 当前只支持单策略单标的回测")

    is_multi = len(specs) > 1
    primary_spec = specs[0]
    strategy_id = primary_spec["strategy_id"]
    symbol = primary_spec["instrument_id"]
    parameters = primary_spec["parameters"]

    start_ts, days = resolve_time_range(
        start_date=job.get("start_date", ""),
        end_date=end_date,
    )

    _write_progress(STAGE_LOADING_DATA, 0.05, "解析策略与标的")

    # R2-05 (2026-09-16): 证据链录制器 —— 与首个进度钩子同点启动。
    # account_id/pool_id/code_sha/config_hash 由提交方经 job 提供; **不伪造**:
    # 缺失即留空串, 由 finalize() 判 blocked (fail-closed, 见产物 trace_chain)。
    trace_recorder = TraceChainRecorder(
        account_id=str(job.get("account_id") or ""),
        pool_id=str(job.get("pool_id") or ""),
        code_sha=str(job.get("code_sha") or ""),
        config_hash=str(job.get("config_hash") or ""),
        trace_id=str(job.get("run_trace_id") or ""),
    )
    trace_recorder.record("research", memo="解析策略与标的")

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

    # 构造所有 strategy_instance
    built: list[dict[str, Any]] = []
    seen_inst_ids: set[str] = set()
    all_instruments: list[Any] = []
    for idx, spec in enumerate(specs):
        tag = f"BT-{idx}" if is_multi else None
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

    engine: Any = None
    try:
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
            fill_model=job.get("fill_model") if isinstance(job.get("fill_model"), dict) else None,
            latency_model=job.get("latency_model")
            if isinstance(job.get("latency_model"), dict)
            else None,
            bar_execution=bool(venue_config.get("bar_execution", True)),
            trade_execution=bool(venue_config.get("trade_execution", True)),
            reject_stop_orders=bool(venue_config.get("reject_stop_orders", True)),
            per_venue_configs=per_venue_configs,
            # P0-1 修复 (2026-07-20): commission_rate 在 venue 装配时进入 NT
            # instrument (maker_fee/taker_fee)。slippage 不在此传 —— venue 装配
            # 先于数据加载, 换算参考价此刻不可得; 由数据加载后的
            # apply_slippage_fill_models 回补生效 (H-F1, F-001: worker 是 web
            # 提交的默认路径, 与 runner 同口径)。
            commission_rate=float(venue_config.get("commission_rate") or 0.0) or None,
            stamp_tax=float(venue_config.get("stamp_tax") or 0.0) or None,
            extra_venues=job.get("extra_venues") or [],
        )

        # 注册执行算法 (BT-BE-101, 审计 2026-08-18: 对齐 runner 同段语义 ——
        # 注册失败留 warning 而非静默吞, 结果回写实际注册成功的算法列表,
        # 不再把请求列表原样回写谎报已生效)
        registered_algos: list[str] = []
        for algo_name in exec_algorithms_req:
            try:
                algo = _build_exec_algorithm(str(algo_name))
                if algo is not None:
                    engine.add_exec_algorithm(algo)
                    registered_algos.append(str(algo_name))
                    logger.info(f"job={job_id} 已注册执行算法: {algo_name}")
            except Exception as e:
                logger.warning(f"job={job_id} 执行算法 {algo_name!r} 注册失败: {e}")

        # 加载数据
        _write_progress(STAGE_LOADING_DATA, 0.15, "加载历史行情")
        # R2-05: research (:325) —— 仍属取数/研究准备段, 与 :250 同 phase, 独立事件。
        trace_recorder.record("research", memo="加载历史行情")
        added_inst_ids: set[str] = set()
        # P0 修复 (2026-08-04): 数据来源跟踪 (与 backtest_runner 双侧一致):
        # xtquant 真实→real / 文件→file / 合成回退→synthetic, 汇总进
        # result["data_quality"] (共用 _backtest_helpers.summarize_data_quality).
        data_origins: list[str] = []
        data_quality_warnings: list[str] = []
        # R8-A-4 修复 (2026-09-21): 逐标的保留数据集 records —— 复现清单
        # content_hash 的唯一依据 (与线程模式 loaded_datasets 同口径,
        # runner:2360-2368)。旧实现只留 ``[{"origin": o}]`` 摘要, records /
        # data_type / instrument_id 全丢 ⇒ 数据段恒「无记录」被判不可复现。
        loaded_datasets: list[dict[str, Any]] = []
        # 提示3 修复 (评审 2026-08-04): 每 job 数据加载循环开始前先清场,
        # 防上一任务残留警示被本 job drain 带走 (与 runner 双侧一致).
        drain_data_load_warnings()
        # H-F1 (F-001, 2026-08-15): instrument_id → slippage 换算参考价 (首根数据价)
        slippage_price_refs: dict[str, float] = {}
        for b in built:
            inst = b["instrument"]
            iid = str(inst.id)
            if iid in added_inst_ids:
                continue
            added_inst_ids.add(iid)
            if data_source is None and allow_synthetic_requested:
                # 显式合成旁路: 不碰 xtquant/datadir (避免测试环境网络依赖),
                # 与 load_data P0-4 守卫一致——此处即显式 allow_synthetic=True。
                # R8-A-4 修复 (2026-09-21): 补记 origin —— 旧实现此分支不漏
                # ``data_origins.append("synthetic")`` (runner:2254 有) 导致
                # origins 为空: ``data_quality.origin`` 谎报 real, 且复现清单
                # 数据段一列都没有 ⇒ 合成回测反而判 ready (假绿)。
                data_origins.append("synthetic")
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
            elif data_source is None and b["data_type"] == "bar":
                # 2026-08-04 datadir 改造: 本地 datadir 优先 + 缺失区间实时回补,
                # data_period 驱动取数周期, fq 透传复权口径, bar_type 与策略订阅同源.
                data = try_load_bars_from_xtquant_cache(
                    inst,
                    start_ts,
                    days,
                    period=data_period or "1d",
                    fq=adjust_mode,
                    bar_type=b["bar_type"],
                )
                # P0 补充 (2026-08-04): 抽走数据加载阶段警示汇入 data_warnings (与 runner 双侧一致).
                data_quality_warnings.extend(drain_data_load_warnings())
                if not data:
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
                else:
                    data_origins.append("real")
            elif data_source is None and b["data_type"] == "tick":
                # 2026-08-04 datadir 改造: tick 级真实数据通道.
                data = try_load_ticks_from_xtquant_cache(inst, start_ts, days)
                # P0 补充 (2026-08-04): 抽走数据加载阶段警示汇入 data_warnings.
                data_quality_warnings.extend(drain_data_load_warnings())
                if not data:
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
                else:
                    data_origins.append("real")
            elif data_source is None:
                # 非 bar/tick 类型: 显式 opt-in 合成数据 (P0-4 守卫, 避免 raise).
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
            loaded_datasets.append(
                {
                    "instrument_id": iid,
                    "data_type": b["data_type"],
                    "origin": data_origins[-1] if data_origins else "unknown",
                    "records": data,
                    "source_locator": data_source if isinstance(data_source, str) else None,
                }
            )
            if b["entry"].uses_actor and b["data_type"] == "bar":
                from my_trader_pkg.strategy_support._backtest_helpers import make_imbalance_actor

                signals = [(int(len(data) * 0.3), 0.5), (int(len(data) * 0.6), -0.5)]
                actor = make_imbalance_actor(inst, b["bar_type"], signals)
                engine.add_actor(actor)
            engine.add_data(data)
            # H-F1 (F-001, 2026-08-15): 收集 slippage 换算参考价 (首根数据价)
            ref = infer_price_ref(data)
            if ref is not None:
                slippage_price_refs[iid] = ref

        # H-F1 (F-001, 2026-08-15): worker (web 提交默认路径) slippage 回补 ——
        # 与 runner 同一公共函数, 消除三路径口径分叉; 显式 fill_model.prob_slippage
        # 优先不覆盖。
        _slippage_cfg = float(venue_config.get("slippage") or 0.0)
        _applied_venues = apply_slippage_fill_models(
            engine,
            all_instruments,
            slippage=_slippage_cfg or None,
            price_refs=slippage_price_refs,
            explicit_fill_cfg=job.get("fill_model")
            if isinstance(job.get("fill_model"), dict)
            else None,
            per_venue_slippage=parse_per_venue_slippage(per_venue_configs) or None,
        )
        if _applied_venues:
            logger.info(
                f"job={job_id} H-F1: slippage={_slippage_cfg} 已按 "
                f"{_applied_venues} 个 venue 回补 FillModel.prob_slippage"
            )

        # 添加策略
        # P0 补充 (2026-08-04): 数据加载阶段产生的警示随本次进度事件立即下发.
        _write_progress(STAGE_WARMUP, 0.35, "注册策略与守卫", warnings=data_quality_warnings)
        # R2-05: signal (:473) —— 策略/守卫装配完成, 进入可产信号态。
        trace_recorder.record("signal", memo="注册策略与守卫")
        strategies_list = [b["strategy_instance"] for b in built]
        engine.add_strategies(strategies_list)

        # GAP-08：sizing 已在 immutable NT StrategyConfig 构造前装配；此处保留结果元数据。
        # 业务回测守卫（D1 修复 2026-08-05: 口径与 schema 权威默认对齐 = 默认开启）。
        # 唯一权威默认值在 configs/schema.py ``backtest.business_guard`` (True);
        # env_bool 优先级 os.environ > ConfigManager(schema) > default 参数, 此处
        # default=True 仅作 ConfigManager 不可用时的兜底, 与 runner/backtest_api
        # 完全同口径 (此前 default=False 与 schema False 叠加导致守卫恒不实例化)。
        from my_trader_pkg.env_utils import env_bool

        business_guard_enabled = env_bool("MT_BACKTEST_BUSINESS_GUARD", default=True)
        if business_guard_enabled:
            # D1 配套修复 (2026-08-05): 守卫类导入走 guard_injection 统一入口
            # (BT-BE-108 收敛: 三装配点同构块合一)。
            from my_trader_pkg.adapters.backtest_guard_injection import load_business_guard_cls

            BacktestBusinessGuard = load_business_guard_cls()

            job_limits = job.get("instrument_limits") or {}
            guard_kwargs: dict[str, Any] = {}
            if isinstance(job_limits, dict) and job_limits:
                guard_kwargs["instrument_limits"] = {
                    str(k): (float(v[0]), float(v[1]))
                    for k, v in job_limits.items()
                    if isinstance(v, (list, tuple)) and len(v) == 2
                }
            job_cb_rules = job.get("cb_rules") or {}
            if isinstance(job_cb_rules, dict) and job_cb_rules.get("t_plus_0") is True:
                guard_kwargs["t_plus_1_enabled"] = False
            from my_trader_pkg.adapters.backtest_guard_injection import attach_business_guard

            for strat in strategies_list:
                # H-G1 修复 (2026-08-15): 统一注入器包装未自喂策略的生命周期方法,
                # 覆盖不主动消费守卫的 30/31 个注册策略 (与 runner/backtest_api 同口径)。
                attach_business_guard(strat, BacktestBusinessGuard(**guard_kwargs))

        # R2-08/T04 (2026-09-19): 条件单注入。
        # §8 实测裁决：一律柜台侧触发（NO_TRIGGER），本地 OrderEmulator 在
        # bar-only 回测下实测永不触发；不注册 OrderEmulator（kernel 自带）。
        # 本处**再解析一次**（IPC 边界已校验过一次，此处不信任上游）；
        # 未挂出/构建失败/被拒的条目一律如实进结果，绝不静默消失。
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

        # 执行回测 (同步阻塞)
        _write_progress(STAGE_RUNNING, 0.45, "运行回测引擎")
        # R2-05: order (:510) —— 引擎开跑, 进入下单/撮合段。
        trace_recorder.record("order", memo="运行回测引擎")
        # C9 修复 (审计 2026-09-15): engine.run() 期间心跳 (长回测挂死可见).
        _hb_stop = _start_run_heartbeat(job_id)
        try:
            engine.run()
        finally:
            _hb_stop.set()

        if _cancel_requested:
            from my_trader_pkg.adapters.backtest_errors import CANCELLED, ERROR_HINTS

            return {
                "job_id": job_id,
                "status": "CANCELLED",
                "error": "Canceled by signal",
                "error_code": CANCELLED,
                "error_hint": ERROR_HINTS[CANCELLED],
                "message": "Canceled by signal",
                "detail": ERROR_HINTS[CANCELLED],
            }

        _write_progress(STAGE_AGGREGATING, 0.9, "汇总权益与成交", warnings=data_quality_warnings)
        # R2-05: fill (:531) + nav (:531 同段) —— 回测进程内只有 4 个真实进度
        # 钩子, fill/nav 无独立出口; 用两个不同 event_id 保持父链严格前进
        # (不做跨进程事件总线的伪区分)。
        trace_recorder.record("fill", memo="汇总成交")
        trace_recorder.record("nav", memo="汇总权益与成交")
        strategy_instance = strategies_list[0]
        data_type = built[0]["data_type"]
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
        result["strategies"] = specs
        result["venue_config"] = venue_config
        result["fill_model"] = job.get("fill_model")
        result["latency_model"] = job.get("latency_model")
        result["data_type"] = data_type
        result["per_venue_configs"] = per_venue_configs
        result["extra_venues"] = job.get("extra_venues") or []
        # BT-BE-101: 回写实际注册成功的算法列表 (与 runner 线程模式同口径)
        result["exec_algorithms"] = registered_algos
        result["sizing"] = sizing_meta
        result["adjust_mode"] = adjust_mode
        result["fill_price_mode"] = fill_price_mode
        result["universe"] = job.get("universe")
        # R2-08/T04 (2026-09-19): 条件单**实际生效明细**（§1.7 用例 4 + §8.6）。
        # 全程无入场成交 ⇒ 逐条 ANCHOR_UNDEFINED（不猜锚点）；构建失败/被拒同样登记。
        for _tracker in conditional_trackers:
            _tracker.mark_anchor_undefined()
        result["conditional_orders_applied"] = [
            rec.to_dict() for _tracker in conditional_trackers for rec in _tracker.applied
        ]
        # P1 (2026-08-28): universe 数据源质量回写 (与 runner 双侧一致)
        if job.get("_universe_meta"):
            result["universe_meta"] = job["_universe_meta"]
            if job["_universe_meta"].get("is_mock"):
                result["universe_is_mock"] = True
        # P0 修复 (2026-08-04): 数据来源质量标识 + 数据周期回写 (与 runner 双侧一致).
        result["data_quality"] = summarize_data_quality(data_origins, data_quality_warnings)
        result["data_period"] = data_period
        # P0 补充 (2026-08-04): 中文用户可读数据警示列表持久化 (与 runner 双侧一致).
        result["data_warnings"] = list(data_quality_warnings)

        # B7 修复 (审计 2026-09-15): 可复现性快照字段 —— 与线程模式
        # (backtest_runner 2592-2633) 同口径; datasets 用加载期保留的
        # loaded_datasets (records 齐全, 与 runner:2360-2368 同构)。
        # R8-A-4 修复 (2026-09-21): 复权块不再硬编码 —— 旧实现写死
        # ``effective_mode=adjust_mode / factor_source=None / factors=[]``, 判据
        # (backtest_reproducibility.py build_data_snapshot 复权段) 认作「宣称已按
        # front/back 复权却拿不出因子」⇒ web 提交的 front/back 回测清单**恒 blocked**
        # (恒红淹没真 blocked)。现复用**唯一**实现 build_adjustment_block: 按数据
        # 路径分流 —— real 数据经 xtquant ``dividend_type=fq`` 服务端已真实复权
        # (adapters/xtquant/xtdata_history.py), 登记 factor_source 为 xtdata 来源;
        # file/合成路径维持本地因子库判定, 拿不到因子诚实回落 none (口径不弱化)。
        from my_trader_pkg.adapters.backtest_reproducibility import build_adjustment_block
        from my_trader_pkg.adapters.backtest_runner import build_data_snapshot

        adjustment_block = build_adjustment_block(
            [str(i.id) for i in all_instruments],
            adjust_mode,
            data_origins=data_origins,
            # 24h 审计清偿（2026-09-22）：tick 通道没有 fq 参数，不能宣称服务端
            # 已复权 —— data_type 交给唯一实现分流（bar 维持 R8-A-4 口径）。
            # 取 job 级（本段在 ``for b in built`` 循环之后，不能用循环变量 b）。
            data_type=str(job.get("data_type") or ""),
        )
        data_snapshot = build_data_snapshot(
            job=job,
            # 该键由本函数入口的「缺失即生成」兜底保证存在（见开头指纹块）；
            # 运行态只接受专属 query_snapshot_hash，不回退旧字段。
            query_snapshot_hash=job["query_snapshot_hash"],
            datasets=loaded_datasets,
            resolved_instrument_ids=[str(i.id) for i in all_instruments],
            adjustment=adjustment_block,
            execution={
                "venue_config": venue_config,
                "fill_model": job.get("fill_model"),
                "latency_model": job.get("latency_model"),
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
                # 9960-SECOND-01: 与线程模式同口径, 实际生效策略参数随执行配置原件封存。
                "parameters": parameters,
            },
        )
        result["query_snapshot_hash"] = job["query_snapshot_hash"]
        result["content_snapshot_hash"] = data_snapshot.get("content_snapshot_hash")
        result["manifest_hash"] = data_snapshot.get("manifest_hash")
        result["data_snapshot"] = data_snapshot
        result["reproducibility_status"] = data_snapshot.get("reproducibility_status")
        # B6 修复 (审计 2026-09-15): 资金口径与身份披露 (G2 账户管理 SPEC §4.5)
        # —— 与线程模式 (runner 2640-2642) 同口径, 任何回测产物可反查
        # 资金口径与引擎身份 (旧 worker 结果这两字段恒缺 → null).
        result["initial_capital"] = initial_capital
        result["trader_id"] = backtest_trader_id(job_id)

        # R2-05 (2026-09-16): 证据链产物落盘 —— 校验不通过**显式标 blocked**,
        # 绝不吞掉错误假装通过 (valid 与 blocked 互斥, 由 finalize 保证)。
        from my_trader_pkg.common.account_pool_isolation import (
            validate_account_pool_isolation,
        )

        verdict = trace_recorder.finalize(strict=True)
        # GAP-10: 隔离自检 —— 记录范围 (account/pool) 缺一即 fail-closed,
        # 与本产物同处落盘, 便于发布前反查是否存在跨账户/池串链。
        result["isolation"] = validate_account_pool_isolation(trace_recorder.isolation_records())
        result["trace_chain"] = verdict
        if verdict["blocked"]:
            logger.error(
                "job=%s R2-05 证据链自检未通过, 已标 blocked: %s",
                job_id,
                verdict["errors"],
            )

        from my_trader_pkg.adapters.backtest_reproducibility import attach_job_manifest

        return attach_job_manifest(result, job)

    except Exception as e:
        logger.exception(f"子进程回测失败 job={job_id}")
        from my_trader_pkg.adapters.backtest_reproducibility import attach_job_manifest

        return attach_job_manifest(make_failed_result(job_id, e), job)
    finally:
        if engine is not None:
            with contextlib.suppress(Exception):
                engine.dispose()


def main() -> int:
    global _progress_file

    parser = argparse.ArgumentParser(description="Backtest worker subprocess")
    parser.add_argument("--job-file", required=True, help="Path to JSON job file")
    # BR-03 (审计 2026-09-15): 父进程 pid — Engine 崩溃后 worker 自行退出防孤儿
    parser.add_argument(
        "--parent-pid",
        type=int,
        default=None,
        help="Parent (Engine) process pid; worker exits when it dies",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.WARNING,
        # run_trace_id 贯穿 (2026-08-05): 日志格式携带 trace_id 键,
        # TraceIdLogFilter 未绑定时填占位 "--------".
        format="%(asctime)s [%(levelname)s] [%(trace_id)s] %(name)s: %(message)s",
    )
    _ensure_sys_path()
    try:
        from my_trader_pkg.common.tracing import install_log_filter

        install_log_filter()
    except ImportError:
        logger.debug("tracing 日志过滤器不可用，继续无 trace_id 日志: %r", __name__, exc_info=True)
        pass

    # 注册 SIGTERM handler
    signal.signal(signal.SIGTERM, _on_sigterm)

    # BR-03 (审计 2026-09-15): 父存活看门狗 — Engine 崩溃后本 worker 自行退出
    if args.parent_pid:
        _watch_parent_liveness(int(args.parent_pid))

    job_file = Path(args.job_file)
    # 与 runner 对齐：``{job_file}.result.json``（勿用 with_suffix，会吃掉 .json）
    result_file = Path(str(job_file) + ".result.json")
    _progress_file = Path(str(job_file) + ".progress.json")

    if not job_file.exists():
        logger.error(f"Job file not found: {job_file}")
        return 1

    try:
        job = json.loads(job_file.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as e:
        logger.error(f"Failed to read job file: {e}")
        return 1

    # C8 修复 (审计 2026-09-15): job 文件顶层非 dict (如 list) 时旧实现
    # 后续 ``job.get(...)`` 抛裸 AttributeError, 父进程只得笼统 ENGINE_CRASH;
    # 结构化退出 return 1, 无结果文件, 父进程按「子进程退出码 1」留痕。
    if not isinstance(job, dict):
        logger.error(
            "Job file 顶层非 dict (实际 %s), 拒绝执行: %s",
            type(job).__name__,
            job_file,
        )
        return 1

    _ensure_sys_path()

    # run_trace_id 贯穿 (2026-08-05): 从 job 文件读提交方生成的关联标识,
    # 绑定 ContextVar 让本进程全部日志自动附 trace_id 键; 结果产出段
    # 在写盘前把 id 回写 result dict, 供父进程回推 ipc_bridge 时透传.
    run_trace_id = str(job.get("run_trace_id") or "")
    if run_trace_id:
        try:
            from my_trader_pkg.common.tracing import set_trace_id

            # 进程生命周期内保持绑定, 无需 reset (子进程退出即释放)
            set_trace_id(run_trace_id)
        except ImportError:
            logger.debug("trace_id 绑定失败，本 job 无关联标识: %r", run_trace_id, exc_info=True)
            pass
    logger.warning(
        "worker 启动 job=%s run_trace_id=%s job_file=%s",
        job.get("job_id", ""),
        run_trace_id,
        job_file,
    )

    try:
        result = _run_backtest_in_subprocess(job)
    except Exception as e:
        # D2 防御 (2026-08-06): 顶层捕获 —— 策略构造/参数校验等异常
        # (如空串参数守卫拒绝) 必须经 make_failed_result 落结构化失败
        # (error_code/error_hint/traceback_tail), 而非裸 exit 1 无结果文件
        # (旧行为 runner 侧只能看到 "子进程退出码 1, 无结果文件" 无从回溯)。
        # 注: NT Rust panic 无法被 Python 捕获, 由 backtest_runner 编排层的
        # StrategyId 空值守卫在构造前拦截。
        from my_trader_pkg.adapters.backtest_errors import make_failed_result

        logger.error(f"回测 worker 异常终止 job={job.get('job_id')}: {e}")
        result = make_failed_result(str(job.get("job_id") or "unknown"), e)

    # run_trace_id 贯穿: 无论成功/失败/取消, 结果 dict 均携带关联标识
    # (setdefault 不覆盖上游已写入的值).
    if run_trace_id and isinstance(result, dict):
        result.setdefault("run_trace_id", run_trace_id)

    # 任务 #1 修复 (2026-08-04): 结果文件原子写 — 先写同目录临时文件再
    # os.replace 原子替换, 与父进程 _save_results 的 tmp+replace 口径一致.
    # 旧实现 write_text 直写非原子: 子进程被 SIGKILL / 磁盘写失败会留
    # 半截损坏 JSON, 父进程读到后解析失败误报 FAILED.
    tmp_file = result_file.with_suffix(".tmp")
    try:
        tmp_file.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str, allow_nan=False),
            encoding="utf-8",
        )
        os.replace(tmp_file, result_file)
    except OSError as e:
        # 异常时清理临时文件, 不留半文件/残留
        with contextlib.suppress(OSError):
            if tmp_file.exists():
                tmp_file.unlink()
        logger.error(f"Failed to write result file: {e}")
        return 1

    if result.get("status") == "FAILED":
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
