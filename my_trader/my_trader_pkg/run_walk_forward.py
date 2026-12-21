"""Walk-forward 回测工具 (P2-17).

CLI 工具：把一段历史按"训练窗口 → 测试窗口"滚动切片，每段独立跑回测，
输出每段 metrics + 整体聚合统计.

设计取舍
--------
本工具同时支持固定参数验证和训练段寻优。默认保持固定参数模式（参数由
``--params`` 传入）；传入 ``--optimize`` 时，每个滚动窗口先在训练段调用
``adapters.hyperopt.optimize_strategy`` 寻优，再只用训练段最优参数跑 OOS。

DQ-BT-501 物理收敛 (2026-08-19): 滚动切片（train/test 边界、步进、尾段截断）
不再本文件内联实现，统一消费共享切片引擎 ``adapters/walk_forward_core``
（唯一权威源；``hyperopt.walk_forward_optimize`` 的等分切片同样出自该引擎）.

复用 ``adapters/backtest_runner`` 的：
  - ``_STRATEGY_REGISTRY`` 策略注册表
  - ``_make_instrument`` / ``_make_bar_type`` / ``_load_data``
  - 指标计算逻辑（sharpe / max_drawdown / win_rate）

使用
----
::

    # 仅工具自检（合成数据 + 默认 ema_cross）
    .venv/Scripts/python.exe python/run_walk_forward.py --selfcheck

    # 真实使用：90 天训练 + 30 天测试，每 30 天滚动一次
    .venv/Scripts/python.exe python/run_walk_forward.py \\
        --strategy ema_cross --instrument 600000.SH \\
        --start 2024-01-01 --end 2026-04-01 \\
        --train-window 90 --test-window 30 --step 30 \\
        --params '{"fast_period": 10, "slow_period": 20}' \\
        --out reports/walkforward/ema_600000.json

    # 训练段寻优后验证 OOS
    .venv/Scripts/python.exe python/run_walk_forward.py \\
        --strategy ema_cross --instrument 600000.SH --start 2024-01-01 --end 2026-04-01 \\
        --train-window 90 --test-window 30 --step 30 --optimize \\
        --optimization-trials 30 --objective sharpe_ratio

输出
----
JSON 结构：

::

    {
      "config": {strategy, instrument, start, end, train_window, test_window, step, params},
      "segments": [
        {"idx": 0, "train_start": "...", "test_start": "...", "test_end": "...",
         "metrics": {"sharpe_ratio": ..., "annualized_return_pct": ..., ...}},
        ...
      ],
      "aggregate": {
        "n_segments": int,
        "n_failed": int,
        "failure_rate": float | null,           # MED-09: 全段失败时 null
        "avg_sharpe": float | null,             # MED-09: 空时 null
        "median_sharpe": float | null,          # MED-09: 空时 null
        "consistency": float | null (成功率, successful/total),  # LOW-14
        "avg_return_pct": float | null (成功段的平均收益),        # LOW-14
        "worst_drawdown_pct": float | null      # MED-09: 空时 null
      }
    }
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, get_type_hints

try:
    from nautilus_trader.common import LogLevel as _NTLogLevel
except ImportError:  # NT1.231 exposes log levels as strings.

    def _log_level_from_str(value: str) -> Any:
        return str(value)

else:

    def _log_level_from_str(value: str) -> Any:
        return _NTLogLevel.from_str(value)


def _build_logging_config(logging_config: Any, level: str) -> Any:
    """构造 NT1/NT2 均可接受的日志配置。"""

    try:
        return logging_config(stdout_level=_log_level_from_str(level))
    except (TypeError, ValueError):
        return logging_config(log_level=level)


_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent  # my_trader/，让 strategies.* 可 import
for _p in (_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))
from my_trader_pkg.research.runtime_context import CoreLedgerRuntimeContext

# L14 收敛 (NT_REUSE_REDUNDANCY_AUDIT_2026-06-26): 委托 logging_setup.ensure_basic_logging,
# 与 6 个进程入口统一格式 (补 %(msecs)03d 毫秒 + %H:%M:%S). import 失败回退等价 basicConfig.
try:
    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging()
except Exception:  # pragma: no cover - 防御性回退, logging_setup 为核心模块极少失败
    # BUG-SS-20260915: 旧回退调用 try 内导入的同一名字 —— import 失败时该名
    # 未绑定, except 分支抛 NameError (回退路径自身崩溃). 改为真 basicConfig 兜底.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s.%(msecs)03d %(levelname)s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )
logger = logging.getLogger("walk_forward")


def _quality_bridge_kwargs(context: Mapping[str, Any] | None) -> dict[str, Any]:
    """透传真实质量 bridge 上下文；缺失时保持 evidence-only 降级。"""

    if context is None:
        return {}
    if not isinstance(context, Mapping):
        raise TypeError("quality_context 必须是 mapping")
    return {
        key: context[key]
        for key in ("quality_evidence_ref", "platform_run_id", "quality_receipt_id", "bridge")
        if key in context
    }


def _quality_context_kw(context: Mapping[str, Any] | None) -> dict[str, Any]:
    """仅在显式提供上下文时向兼容调用方增加关键字。"""

    return {"quality_context": context} if context is not None else {}


def _resolve_runtime_quality_context(
    quality_context: Mapping[str, Any] | None,
    runtime_context: CoreLedgerRuntimeContext | None,
) -> Mapping[str, Any] | None:
    if runtime_context is None:
        return quality_context
    runtime_context.validate_running()
    return runtime_context.quality_context()


def _load_quality_context(path: str | Path | None) -> Mapping[str, Any] | None:
    """从 CLI 指定的 JSON 读取上游质量上下文，不生成默认运行身份。"""

    if path is None:
        return None
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError("quality_context 文件必须是 JSON 对象")
    return dict(payload)


def _load_runtime_context(path: str | Path | None) -> CoreLedgerRuntimeContext | None:
    payload = _load_quality_context(path)
    return CoreLedgerRuntimeContext.from_descriptor(payload) if payload is not None else None


def _run_one_segment(
    strategy_id: str,
    symbol: str,
    start_date: str,
    days: int,
    params: dict,
    data_source: str | None = None,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    optimize: bool = False,
    n_trials: int = 30,
    objective: str = "sharpe_ratio",
    optimization_timeout: int = 600,
    run_id: str | None = None,
    parent_run_id: str | None = None,
    quality_context: Mapping[str, Any] | None = None,
    runtime_context: CoreLedgerRuntimeContext | None = None,
) -> dict:
    """跑一段回测，返回 {equity_curve, trades, metrics}."""
    quality_context = _resolve_runtime_quality_context(quality_context, runtime_context)
    from my_trader_pkg.strategy_support._backtest_helpers import (
        add_venue_and_instrument,
        calc_daily_returns,
        load_data,
        make_bar_type,
        make_imbalance_actor,
        make_instrument,
    )
    from my_trader_pkg.adapters.backtest_runner import _get_registry
    from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine
    from nautilus_trader.config import LoggerConfig as LoggingConfig
    from nautilus_trader.model import TraderId

    registry = _get_registry()
    entry = registry.get(strategy_id)
    if entry is None:
        raise ValueError(f"未知策略 {strategy_id}，可用：{list(registry.keys())}")
    # AUDIT-2026-07-17 B-01 修复: registry 已重构为 StrategyEntry dataclass (不可迭代),
    # 改属性访问, 与 adapters/hyperopt._run_single_trial / backtest_runner 口径一致.
    # 旧 `strategy_cls, config_cls, uses_actor, data_type = entry` 4 元组解包会抛
    # TypeError: cannot unpack non-iterable StrategyEntry, 导致 walk-forward CLI 不可用.
    strategy_cls = entry.strategy_cls
    config_cls = entry.config_cls
    uses_actor = entry.uses_actor
    data_type = entry.data_type

    instrument = make_instrument(symbol)
    # MED-06 修复 (2026-07-16): 用 UTC 显式 tzinfo, 与 _backtest_helpers.resolve_time_range
    # 的 UTC 语义一致. 此前 naive datetime .timestamp() 依赖本地时区, UTC+8 下 start_ts
    # 比常规回测偏早 8 小时, load_data 多包含前一交易日尾部数据, 段 metrics 不可比.
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=UTC)
    start_ts = int(start_dt.timestamp() * 1_000_000_000)
    # P0-4 修复 (2026-07-20): data_source=None 时显式 allow_synthetic=True opt-in
    # (向后兼容), 避免静默回退合成数据污染 walk-forward 指标.
    # BUG-BT-503 (2026-08-19): 传 origin_out 采集数据来源 —— 合成回退在段
    # metrics 显式标注 data_origin（对齐 backtest_api 的 H-L1 模式）。
    _origin_box: list[str] = []
    data = load_data(
        instrument,
        data_type,
        data_source,
        start_ts,
        days,
        allow_synthetic=(data_source is None),
        origin_out=_origin_box,
    )

    bar_type = make_bar_type(instrument.id) if data_type == "bar" else None
    config_kwargs: dict = {}
    # P2-13 修复 (2026-06-17): 用 get_type_hints 替代 __annotations__, 包含继承字段.
    try:
        _hints = get_type_hints(config_cls)
    except Exception:
        _hints = {}
    if "instrument_id" in _hints:
        config_kwargs["instrument_id"] = instrument.id
    if "bar_type" in _hints and bar_type is not None:
        config_kwargs["bar_type"] = bar_type
    config_kwargs.update(params)
    # 把 trade_size 等 Decimal 字段从 str/int/float 转 Decimal（msgspec 严格类型不自动转）
    if "trade_size" in config_kwargs and not isinstance(config_kwargs["trade_size"], Decimal):
        from decimal import Decimal as _D

        config_kwargs["trade_size"] = _D(str(config_kwargs["trade_size"]))

    strategy_config = config_cls(**config_kwargs)
    strategy_instance = strategy_cls(config=strategy_config)

    from nautilus_trader.config import RiskEngineConfig

    engine, engine_provenance = create_nt_backtest_engine(
        trader_id=TraderId(f"WF-{strategy_id[:6]}"),
        logging=_build_logging_config(LoggingConfig, "ERROR"),
        risk_engine=RiskEngineConfig(bypass=False),
    )
    # HIGH-04 修复 (2026-07-16): try/finally 包裹 engine 生命周期, 无论段回测成功/异常
    # 都释放 BacktestEngine Rust 资源 (cache/actor 订阅/数据句柄), 与
    # backtest_runner._run_backtest_sync 的 finally: engine.dispose() 保持一致.
    # 此前 walk-forward 多段回测每段创建 engine 不释放, 长跑后内存/句柄膨胀 OOM.
    try:
        # MED-05 修复 (2026-07-16): 透传 fill_model/latency_model, 与
        # backtest_runner._run_backtest_sync 对齐. 此前 walk-forward 走 NT 默认理想撮合
        # (限价单 100% 成交/无滑点/无延迟), 段 metrics 系统性偏乐观.
        add_venue_and_instrument(
            engine, instrument, fill_model=fill_model, latency_model=latency_model
        )

        if uses_actor and data_type == "bar":
            signals = [(int(len(data) * 0.3), 0.5), (int(len(data) * 0.6), -0.5)]
            engine.add_actor(make_imbalance_actor(instrument, bar_type, signals))

        engine.add_data(data)
        engine.add_strategy(strategy_instance)
        engine.run()

        # 提取指标 —— NT 复用收敛 (2026-08-21): 旧实现调废弃的
        # ``trader.generate_account_report(engine.run_state_id)`` (1.231 签名已变,
        # try/except 静默吞掉 → 段 metrics 恒为空), 且手算初始/期末/年化/回撤。
        # 改复用 _backtest_helpers.collect_results 的 NT 权威权益曲线
        # (rc7: cache.account_for_venue/portfolio.equity 账户事件重建), 指标口径与 backtest_runner/api 三处统一。
        from my_trader_pkg.strategy_support._backtest_helpers import collect_results

        _res = collect_results(engine, strategy_instance)
        equity_curve = _res.get("equity_curve") or []
        metrics: dict = {"iteration_count": engine.iteration}
        if len(equity_curve) >= 2:
            import math

            from my_trader_pkg.common.portfolio_stats import calc_sharpe_ratio

            initial = float(equity_curve[0]["value"])
            final = float(equity_curve[-1]["value"])
            metrics["initial_balance"] = round(initial, 2)
            metrics["final_balance"] = round(final, 2)
            metrics["total_return_pct"] = (
                round((final - initial) / initial * 100, 4) if initial > 0 else 0.0
            )

            daily_returns = calc_daily_returns(equity_curve)
            if daily_returns:
                ann_return = sum(daily_returns) / len(daily_returns) * 252
                if len(daily_returns) > 1:
                    mean = sum(daily_returns) / len(daily_returns)
                    var = sum((r - mean) ** 2 for r in daily_returns) / (len(daily_returns) - 1)
                    ann_vol = math.sqrt(var) * math.sqrt(252)
                else:
                    ann_vol = 0.0
                # sharpe 委托 portfolio_stats.calc_sharpe_ratio (NT 权威源 + 统一 rf)
                sharpe = calc_sharpe_ratio(daily_returns)
                metrics["annualized_return_pct"] = round(ann_return * 100, 4)
                metrics["annualized_volatility_pct"] = round(ann_vol * 100, 4)
                metrics["sharpe_ratio"] = round(sharpe, 4)

            # max drawdown (权益曲线峰值回撤, 正百分数契约不变)
            peak = equity_curve[0]["value"]
            max_dd = 0.0
            for p in equity_curve:
                peak = max(peak, p["value"])
                dd = (peak - p["value"]) / peak if peak > 0 else 0
                max_dd = max(max_dd, dd)
            metrics["max_drawdown_pct"] = round(max_dd * 100, 4)

        # BUG-BT-503: 数据来源标注（"real"|"file"|"synthetic"）随段 metrics 上行，
        # 报告顶层聚合后写入输出 JSON（R8 DQ-BT-F702 移交项①）。
        metrics["data_origin"] = _origin_box[0] if _origin_box else "unknown"
        # R2-07 (2026-09-16): 每段（IS / OOS）**各自**消费质量凭据 —— 数据集身份
        # 含 start_date + days（窗口不同 → hash 不同），**禁止 IS 证据覆盖 OOS**。
        # require=False 默认不阻断；无现成产物 → status="UNKNOWN" + 降级标注。
        try:
            from my_trader_pkg.market.quality_guard_binding import attach_quality_status

            attach_quality_status(
                metrics,
                dataset={
                    "strategy_id": str(strategy_id),
                    "symbol": str(symbol),
                    "data_type": str(data_type),
                    "window_start": str(start_date),
                    "window_days": int(days),
                },
                run_id=None,
                require=False,
                **_quality_bridge_kwargs(quality_context),
            )
        except Exception as _quality_err:  # 标注失败不得阻断段回测
            metrics["quality_status"] = "UNKNOWN"
            metrics["quality_reason"] = f"QUALITY_BINDING_ERROR:{type(_quality_err).__name__}"
            metrics["quality_degraded"] = True
        from my_trader_pkg.common import uuid_hex
        from my_trader_pkg.adapters.backtest_reproducibility import (
            attach_job_manifest,
            build_data_snapshot,
            compute_query_snapshot_hash,
        )

        job = {
            "run_id": run_id or uuid_hex(),
            "parent_run_id": parent_run_id,
            "_execution_provenance": engine_provenance,
            "strategy_id": strategy_id,
            "parameters": params,
            "start_date": start_date,
            "allow_synthetic": data_source is None,
        }
        query_snapshot_hash = compute_query_snapshot_hash(job)
        job["query_snapshot_hash"] = query_snapshot_hash
        snapshot = build_data_snapshot(
            job=job,
            query_snapshot_hash=query_snapshot_hash,
            datasets=[
                {
                    "records": data,
                    "instrument_id": str(instrument.id),
                    "data_type": data_type,
                    "origin": _origin_box[0] if _origin_box else "unknown",
                    "source_locator": data_source,
                }
            ],
            resolved_instrument_ids=[str(instrument.id)],
            adjustment={"effective_mode": "none"},
            execution={
                "fill_model": fill_model,
                "latency_model": latency_model,
                "parameters": params,
                "business_guard_enabled": False,
                "risk_engine_bypass": False,
            },
        )
        return attach_job_manifest(
            {"metrics": metrics, "parameters": params, "data_snapshot": snapshot}, job
        )
    finally:
        try:
            engine.dispose()
        except Exception as _dispose_err:
            logger.warning(f"engine.dispose 异常: {_dispose_err}")


def run_walk_forward(
    strategy_id: str,
    symbol: str,
    start: str,
    end: str,
    train_window: int,
    test_window: int,
    step: int,
    params: dict,
    out_path: Path | None = None,
    data_source: str | None = None,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    optimize: bool = False,
    n_trials: int = 30,
    objective: str = "sharpe_ratio",
    optimization_timeout: int = 600,
    quality_context: Mapping[str, Any] | None = None,
    runtime_context: CoreLedgerRuntimeContext | None = None,
) -> dict:
    """生成 walk-forward 报告.

    DQ-BT-501 物理收敛（2026-08-19，用户裁决）：滚动切片（train/test 边界、
    步进、尾段 test_end 截断 + BUG-BT-502 的截断段实际天数）收敛至共享引擎
    ``adapters.walk_forward_core.generate_rolling_windows``（唯一权威源，与
    ``hyperopt.walk_forward_optimize`` 的等分模式共用同一切片引擎）。默认模式保留
    固定参数回测验证语义；传入 ``optimize=True`` 时，当前滚动窗口的训练段会显式
    调用 ``hyperopt.optimize_strategy``，再将其 ``best_params`` 仅用于当前 OOS 段，
    形成不前视的 IS→OOS 闭环。

    MED-05 修复 (2026-07-16): fill_model / latency_model 透传到每段 _run_one_segment,
    与单回测路径撮合配置对齐.

    LOW-13 修复 (2026-07-16): 推荐调用方设置 ``step >= test_window`` 以避免相邻 test
    段日期重叠导致聚合统计重复计数。当 ``step < test_window`` 时本函数仅打印 warning,
    不改算法 (用户可能有意 overlap, 例如想用 overlapping segments 平滑统计噪声).
    """
    if runtime_context is not None:
        # 子调用必须继续携带 provider；只把其质量 mapping 传下去会绕过
        # CoreLedger 的 running 校验，并可能把控制面 ID 升级为平台事实。
        # 入口必须先完成一次完整解析（running + bridge 完整性）再置 None：
        # 否则 bridge 不完整只会抛在段内并被 except 吞成 segment error，
        # 全段失败仍以退出码 0 呈现“成功”报告（fail-open）。
        _resolve_runtime_quality_context(None, runtime_context)
        quality_context = None
    from my_trader_pkg.adapters.walk_forward_core import generate_rolling_windows, ns_to_date_str

    # LOW-13 修复 (2026-07-16): step < test_window 会让相邻 test 段日期重叠, 导致
    # 同一段数据被聚合统计 (avg_sharpe / consistency 等) 多次计入. 推荐调用方
    # 显式设置 step >= test_window; 此处只 warn 不改算法 (允许用户有意 overlap).
    if step < test_window:
        logger.warning(
            "step=%d < test_window=%d, adjacent test segments will overlap",
            step,
            test_window,
        )

    # DQ-BT-501: 切片（含 LOW-12 尾段截断与 BUG-BT-502 截断段实际天数）由共享
    # 引擎唯一权威生成；截断后为空的尾段已在引擎侧丢弃。
    windows = generate_rolling_windows(
        start=start, end=end, train_window=train_window, test_window=test_window, step=step
    )

    from my_trader_pkg.common import uuid_hex
    from my_trader_pkg.adapters.backtest_reproducibility import (
        build_job_manifest,
        research_input_row,
    )

    parent_run_id = uuid_hex()
    segments: list[dict] = []
    for w in windows:
        # BUG-BT-502 (2026-08-19): days 取截断后实际窗口天数 —— 该逻辑已随
        # DQ-BT-501 上移至共享引擎（w.oos_days），此处直接消费。
        test_start_str = ns_to_date_str(w.test_start_ns)
        test_end_str = ns_to_date_str(w.test_end_ns)
        segment_params = dict(params)
        optimization: dict[str, Any] | None = None
        try:
            if optimize:
                if n_trials < 1:
                    raise ValueError(f"n_trials 必须 >= 1, 实际 {n_trials}")
                from my_trader_pkg.adapters.hyperopt import optimize_strategy

                # 显式传入 IS 边界，禁止优化器回退到当前时间造成前视偏差。
                is_result = optimize_strategy(
                    strategy_id=strategy_id,
                    n_trials=n_trials,
                    symbol=symbol,
                    days=w.is_days,
                    data_source=data_source,
                    objective=objective,
                    timeout=optimization_timeout,
                    start_ts_ns=w.train_start_ns,
                    end_ts_ns=w.train_end_ns,
                    fill_model=fill_model,
                    latency_model=latency_model,
                    **_quality_context_kw(quality_context),
                    runtime_context=runtime_context,
                )
                best_params = is_result.get("best_params") if isinstance(is_result, dict) else None
                if isinstance(best_params, dict) and best_params:
                    segment_params = dict(best_params)
                optimization = {
                    "enabled": True,
                    "objective": objective,
                    "n_trials": n_trials,
                    "best_params": dict(segment_params),
                    "best_value": is_result.get("best_value")
                    if isinstance(is_result, dict)
                    else None,
                }
            result = _run_one_segment(
                run_id=uuid_hex(),
                parent_run_id=parent_run_id,
                strategy_id=strategy_id,
                symbol=symbol,
                start_date=test_start_str,
                days=w.oos_days,
                params=segment_params,
                data_source=data_source,
                fill_model=fill_model,
                latency_model=latency_model,
                **_quality_context_kw(quality_context),
                runtime_context=runtime_context,
            )
            seg_metrics = result["metrics"]
            seg_error: str | None = None
        except Exception as e:
            logger.warning(f"段 {w.idx} ({test_start_str} → {test_end_str}) 跑测异常: {e}")
            seg_metrics = {}
            seg_error = f"{type(e).__name__}: {e}"
        seg = {
            "idx": w.idx,
            "train_start": ns_to_date_str(w.train_start_ns),
            "train_end": ns_to_date_str(w.train_end_ns),
            "test_start": test_start_str,
            "test_end": test_end_str,
            "metrics": seg_metrics,
            "job_manifest": result.get("job_manifest") if seg_error is None else None,
            "data_snapshot": result.get("data_snapshot") if seg_error is None else None,
            "error": seg_error,
            "optimization": optimization,
        }
        segments.append(seg)
        logger.info(
            f"[seg {w.idx}] {test_start_str} → {test_end_str} "
            f"sharpe={seg['metrics'].get('sharpe_ratio', 'NA')} "
            f"return={seg['metrics'].get('total_return_pct', 'NA')}%"
        )

    # 聚合
    sharpes = [
        s["metrics"].get("sharpe_ratio")
        for s in segments
        if s["metrics"].get("sharpe_ratio") is not None
    ]
    returns = [
        s["metrics"].get("total_return_pct")
        for s in segments
        if s["metrics"].get("total_return_pct") is not None
    ]
    drawdowns = [
        s["metrics"].get("max_drawdown_pct")
        for s in segments
        if s["metrics"].get("max_drawdown_pct") is not None
    ]

    def _median(lst: Any) -> Any:
        # MED-09 修复 (2026-07-16): 空列表返回 None (JSON null) 而非 0.0,
        # 避免 0.0 被误读为合法指标值.
        s = sorted(lst)
        n = len(s)
        if n == 0:
            return None
        m = n // 2
        return round((s[m] if n % 2 else (s[m - 1] + s[m]) / 2), 4)

    # LOW-02 修复 (2026-07-16): 段异常被 except 捕获后 seg_metrics={}, 此前聚合统计
    # (avg_sharpe / consistency) 仅基于有 metrics 的成功段, 失败段被静默排除 →
    # consistency 比例失真 (e.g. 10 段 5 失败 5 正收益, 旧逻辑报 100% 而非 50%).
    # 现显式计入 n_failed. 不改 try/except 行为 (仍捕获异常继续下一段), 只改聚合统计.
    n_segments = len(segments)
    n_failed = sum(1 for s in segments if s.get("error"))

    # MED-09 修复 (2026-07-16): 空列表 (全部段失败 / 无 metrics) 时聚合统计返回 None
    # (JSON 序列化为 null) 而非 0.0. 此前 0.0 会被误读为合法指标值 (如 sharpe=0
    # 看似中性策略, 实际是全部段跑测失败). 以下 avg_sharpe / median_sharpe /
    # avg_return_pct / worst_drawdown_pct / failure_rate / consistency 空时均返回 None.
    #
    # LOW-14 修复 (2026-07-16): 统一分母语义 —— avg_return_pct 仅对成功段 (有
    # return 数据的段) 平均, 语义"成功段的平均收益"; consistency 改为成功率
    # (successful_segments / total_segments), 此前是"正收益段比例"与 avg_return_pct
    # 分母不一致且语义混淆.
    total_segments = n_segments
    successful_segments = n_segments - n_failed

    aggregate = {
        "n_segments": n_segments,
        "n_failed": n_failed,
        # MED-09: 空时 None 而非 0.0
        "failure_rate": round(n_failed / n_segments, 4) if n_segments else None,
        # MED-09: 空时 None
        "avg_sharpe": round(sum(sharpes) / len(sharpes), 4) if sharpes else None,
        "median_sharpe": _median(sharpes),
        # LOW-14: consistency = 成功率 (successful_segments / total_segments)
        "consistency": (
            round(successful_segments / total_segments, 4) if total_segments > 0 else None
        ),
        # LOW-14: avg_return_pct = 成功段的平均收益 (仅含有 return 数据的段, 分母=len(returns))
        "avg_return_pct": round(sum(returns) / len(returns), 4) if returns else None,
        # MED-09: 空时 None
        "worst_drawdown_pct": round(max(drawdowns), 4) if drawdowns else None,
    }

    # BUG-BT-503: 顶层聚合数据来源 —— 任一段 synthetic 即标 synthetic（保守警示）。
    origins = [
        str(s["metrics"].get("data_origin")) for s in segments if s["metrics"].get("data_origin")
    ]
    data_origin = "synthetic" if "synthetic" in origins else (origins[0] if origins else "unknown")

    report = {
        "config": {
            "strategy": strategy_id,
            "instrument": symbol,
            "start": start,
            "end": end,
            "train_window": train_window,
            "test_window": test_window,
            "step": step,
            "params": params,
            "optimize": optimize,
            "optimization_trials": n_trials if optimize else None,
            "objective": objective if optimize else None,
            "data_origin": data_origin,
            # 与 MED-06 的 UTC 语义一致（此前 naive 本地时间，跨时区部署不可比）
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        },
        "segments": segments,
        "aggregate": aggregate,
    }

    report["job_manifest"] = build_job_manifest(
        {"run_id": parent_run_id, "strategy_id": strategy_id},
        engine="nt",
        semantic_mode="execution_fidelity",
        evidence_status="unverified",
    )
    if out_path:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
        )
        logger.info(f"报告已写入 {out_path}")

    # MED-09 修复 (2026-07-16): 聚合字段可能为 None (全段失败时), 日志需容错;
    # 同时 LOW-14 把 consistency 语义改为"成功率".
    _consistency = aggregate["consistency"]
    _worst_dd = aggregate["worst_drawdown_pct"]
    logger.info(
        f"========== Walk-Forward 完成 =========="
        f"\n  segments={aggregate['n_segments']}"
        f"\n  avg sharpe={aggregate['avg_sharpe']}"
        f"\n  consistency={f'{_consistency * 100:.0f}%' if _consistency is not None else 'NA'} (成功率)"
        f"\n  worst dd={f'{_worst_dd:.2f}%' if _worst_dd is not None else 'NA'}"
    )
    return report


def main() -> Any:
    ap = argparse.ArgumentParser(description="Walk-forward 回测工具")
    ap.add_argument("--strategy", help="策略 ID（_STRATEGY_REGISTRY 中注册的）")
    ap.add_argument("--instrument", default="600000.SH", help="标的代码")
    ap.add_argument("--start", help="起始日期 YYYY-MM-DD")
    ap.add_argument("--end", help="结束日期 YYYY-MM-DD")
    ap.add_argument("--train-window", type=int, default=90, help="训练窗口（天）")
    ap.add_argument("--test-window", type=int, default=30, help="测试窗口（天）")
    ap.add_argument("--step", type=int, default=30, help="滚动步长（天）")
    ap.add_argument("--params", default="{}", help="策略参数 JSON")
    ap.add_argument("--out", default="", help="输出 JSON 路径")
    ap.add_argument("--data-source", default=None, help="数据源路径 (CSV/Parquet，默认: 合成数据)")
    ap.add_argument(
        "--fill-model",
        default="",
        help="fill_model 配置 JSON (如 '{\"prob_slippage\": 0.001}'), 空则用 NT 默认",
    )
    ap.add_argument(
        "--latency-model",
        default="",
        help="latency_model 配置 JSON (如 '{\"base_latency_ns\": 1000000}'), 空则用 NT 默认",
    )
    ap.add_argument(
        "--optimize",
        action="store_true",
        help="每段先在训练窗口寻优，再用 best_params 运行 OOS（默认关闭，固定参数模式）",
    )
    ap.add_argument(
        "--optimization-trials",
        type=int,
        default=30,
        help="--optimize 每段训练窗口的 Optuna trial 数（默认 30）",
    )
    ap.add_argument(
        "--optimization-timeout",
        type=int,
        default=600,
        help="--optimize 每段训练窗口的最长秒数（默认 600）",
    )
    ap.add_argument(
        "--objective",
        default="sharpe_ratio",
        choices=("sharpe_ratio", "total_return_pct", "profit_factor", "calmar_ratio"),
        help="--optimize 的训练目标（默认 sharpe_ratio）",
    )
    ap.add_argument(
        "--quality-context",
        default=None,
        help="上游运行上下文 JSON 文件（含 quality_evidence_ref/platform_run_id/quality_receipt_id/bridge）",
    )
    ap.add_argument("--selfcheck", action="store_true", help="自检模式（合成数据 + 默认参数）")
    args = ap.parse_args()

    if args.selfcheck:
        # 自检：跑 my_ema_cross 几段（默认注册的 ID 见 backtest_runner._register_default_strategies）
        from my_trader_pkg.adapters.backtest_runner import _get_registry

        registry = _get_registry()
        # 优先 my_ema_cross，否则取第一个
        for cand in ("my_ema_cross", "rsi_divergence", "spread_monitor", "level2_imbalance"):
            if cand in registry:
                args.strategy = cand
                break
        else:
            avail = list(registry.keys())
            if not avail:
                logger.error("无可用策略，注册表为空（strategies/ import 失败）")
                return 1
            args.strategy = avail[0]
        logger.info(f"selfcheck 选用策略: {args.strategy}")
        args.start = "2024-01-01"
        args.end = "2024-08-01"
        args.train_window = 60
        args.test_window = 30
        args.step = 30
        args.out = "reports/walkforward/selfcheck.json"
        # selfcheck 默认参数：my_ema_cross 字段名是 fast_ema_period/slow_ema_period
        if args.params == "{}":
            args.params = '{"trade_size": "100", "fast_ema_period": 10, "slow_ema_period": 20}'

    if not (args.strategy and args.start and args.end):
        ap.error("缺少 --strategy / --start / --end（或用 --selfcheck）")

    try:
        params = json.loads(args.params)
    except json.JSONDecodeError as e:
        ap.error(f"--params JSON 解析失败: {e}")

    out_path = Path(args.out) if args.out else None
    # MED-05 修复: CLI 解析 fill_model / latency_model JSON, 透传到 run_walk_forward.
    fill_model_cfg: dict | None = None
    if args.fill_model:
        try:
            fill_model_cfg = json.loads(args.fill_model)
        except json.JSONDecodeError as e:
            ap.error(f"--fill-model JSON 解析失败: {e}")
    latency_model_cfg: dict | None = None
    if args.latency_model:
        try:
            latency_model_cfg = json.loads(args.latency_model)
        except json.JSONDecodeError as e:
            ap.error(f"--latency-model JSON 解析失败: {e}")
    runtime_context = None
    try:
        runtime_context = _load_runtime_context(args.quality_context)
        report = run_walk_forward(
            strategy_id=args.strategy,
            symbol=args.instrument,
            start=args.start,
            end=args.end,
            train_window=args.train_window,
            test_window=args.test_window,
            step=args.step,
            params=params,
            out_path=out_path,
            data_source=args.data_source,
            fill_model=fill_model_cfg,
            latency_model=latency_model_cfg,
            optimize=args.optimize,
            n_trials=args.optimization_trials,
            objective=args.objective,
            optimization_timeout=args.optimization_timeout,
            quality_context=None
            if runtime_context is not None
            else _load_quality_context(args.quality_context),
            runtime_context=runtime_context,
        )
    finally:
        if runtime_context is not None:
            runtime_context.close()
    return 0 if report["aggregate"]["n_segments"] > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
