"""策略参数贝叶斯优化模块（基于 Optuna）.

与 Web 网格搜索（`web_monitor/routers/backtest_optimization.py` 的 grid 端点）互补：
  - 网格搜索：适合低维参数空间（≤4 维），暴力枚举
  - Optuna：适合高维参数空间，智能采样（TPE 算法），支持早停

用法：
  python my_trader_pkg/adapters/hyperopt.py --strategy my_ema_cross \\
      --trials 100 --symbol 600000.XSHG --days 365 --objective sharpe_ratio

在代码中使用：
  from my_trader_pkg.adapters.hyperopt import optimize_strategy
  result = optimize_strategy("my_ema_cross", n_trials=100)
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, get_type_hints
from uuid import NAMESPACE_URL, uuid5

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex

from my_trader_pkg.adapters.walk_forward_core import WalkForwardWindow, generate_equal_windows
from my_trader_pkg.adapters.backtest_config import RESEARCH_BACKTEST_INITIAL_CASH, opt_friction
from my_trader_pkg.common.logging_setup import ensure_basic_logging

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
for _p in (_PROJECT_ROOT,):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

logger = logging.getLogger(__name__)


def _quality_bridge_kwargs(context: Mapping[str, Any] | None) -> dict[str, Any]:
    """把调用方提供的质量上下文转成 ``attach_quality_status`` 参数。

    研究消费者不得自行生成平台运行或质量收据身份。上下文缺失时返回空字典，
    维持旧的 evidence-only 降级语义；上下文只要部分存在，就交给质量桥接层
    fail-closed 校验，避免这里静默补默认值。
    """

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
    """仅在调用方显式提供上下文时才向下游增加新关键字。"""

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
    """从真实运行入口读取上游质量上下文；不创建或补齐任何身份。"""

    if path is None:
        return None
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(payload, Mapping):
        raise ValueError("quality_context 文件必须是 JSON 对象")
    return dict(payload)


def _load_runtime_context(path: str | Path | None) -> CoreLedgerRuntimeContext | None:
    payload = _load_quality_context(path)
    return CoreLedgerRuntimeContext.from_descriptor(payload) if payload is not None else None


# BS-3 (审计 2026-09-15): 绝对锚对齐 backtest_api._RESULTS_DIR 口径 —— 旧相对路径
# "logs/backtest_results" 随进程 CWD 漂移 (wf job 在 web 进程 to_thread 内执行,
# 结果文件锚定的是 web 进程 CWD 而非包根)。SED-BT-501 移除导入期 mkdir 副作用
# 但未修锚定口径; 目录创建仍保持写入前惰性 (SED-BT-501 语义不变)。
# ED-F11 (2026-09-22): 收敛单源 backtest_results_paths —— 缺省值不变 (仓库根绝对),
# 另开始尊重 MT_BACKTEST_RESULTS_DIR 覆盖 (旧实现无视 env, wf 寻优产物与 runner
# 结果目录分叉); 惰性 mkdir 语义保持 (用 resolve 而非 ensure)。
from my_trader_pkg.backtest_results_paths import resolve_results_dir
from my_trader_pkg.research.runtime_context import CoreLedgerRuntimeContext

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


_RESULTS_DIR = resolve_results_dir()


def _get_strategy_entry(strategy_id: str) -> Any:
    from my_trader_pkg.adapters.backtest_runner import _get_registry
    from strategies.backtest_entries import ensure_backtest_registered

    # 研究编排进程可能没有经过 backtest_runner 的 spec 构造入口；按需懒注册
    # 保证 walk-forward/grid 的首个 trial 不会因空 registry 静默返回 None。
    ensure_backtest_registered(strategy_id)
    return _get_registry().get(strategy_id)


STRATEGY_PARAM_SPACES: dict[str, Callable] = {}


def _register_default_param_spaces() -> None:
    """注册默认策略的参数搜索空间定义."""

    def my_ema_cross_space(trial: Any) -> Any:
        return {
            "fast_ema_period": trial.suggest_int("fast_ema_period", 3, 50),
            "slow_ema_period": trial.suggest_int("slow_ema_period", 10, 200),
            "trade_size": trial.suggest_int("trade_size", 100, 5000, step=100),
        }

    def rsi_divergence_space(trial: Any) -> Any:
        return {
            "rsi_period": trial.suggest_int("rsi_period", 5, 50),
            "overbought": trial.suggest_float("overbought", 60, 85, step=1),
            "oversold": trial.suggest_float("oversold", 15, 40, step=1),
            "trade_size": trial.suggest_int("trade_size", 100, 5000, step=100),
        }

    def level2_imbalance_space(trial: Any) -> Any:
        return {
            "imbalance_threshold": trial.suggest_float("imbalance_threshold", 0.1, 0.7, step=0.05),
            "trade_size": trial.suggest_int("trade_size", 100, 5000, step=100),
        }

    def spread_monitor_space(trial: Any) -> Any:
        return {
            "spread_threshold": trial.suggest_float("spread_threshold", 0.01, 0.20, step=0.005),
            "log_every_n_ticks": trial.suggest_int("log_every_n_ticks", 50, 500, step=50),
        }

    STRATEGY_PARAM_SPACES["my_ema_cross"] = my_ema_cross_space
    STRATEGY_PARAM_SPACES["rsi_divergence"] = rsi_divergence_space
    STRATEGY_PARAM_SPACES["level2_imbalance"] = level2_imbalance_space
    STRATEGY_PARAM_SPACES["spread_monitor"] = spread_monitor_space


_register_default_param_spaces()


# V2.10.3: Optuna sampler / pruner 运行时配置 — 默认 None (走 Optuna 默认: TPE + Median)
# 调用 set_runtime_optuna_config() 临时切换, 不修改 optimize_strategy 签名
_RUNTIME_SAMPLER_NAME: str | None = None
_RUNTIME_PRUNER_NAME: str | None = None


def set_runtime_optuna_config(sampler: str | None = None, pruner: str | None = None) -> None:
    """V2.10.3: 设置下一次 optimize_strategy 用的 sampler / pruner.

    sampler: ``TPE`` | ``Random`` | ``CmaEs`` | None (走 TPE 默认)
    pruner:  ``Median`` | ``Hyperband`` | ``SuccessiveHalving`` | ``None`` | None
    """
    global _RUNTIME_SAMPLER_NAME, _RUNTIME_PRUNER_NAME
    _RUNTIME_SAMPLER_NAME = sampler
    _RUNTIME_PRUNER_NAME = pruner


def _sampler_instance(name: str | None) -> Any:
    """按名称构造 Optuna sampler；``None``/``TPE`` → ``None``（Optuna 默认 TPESampler）.

    BUG-BT-504 (2026-08-19): 自 ``_get_runtime_sampler`` 抽出的按名构造函数，
    供显式参数与模块级 runtime 全权两条路径共用（消除并发 wf job 下
    ``set_runtime_optuna_config`` 全局 last-set-wins 互踩）。
    """
    n = (name or "").upper()
    if not n or n == "TPE":
        return None
    try:
        from optuna.samplers import CmaEsSampler, RandomSampler, TPESampler

        return {
            "TPE": TPESampler(),
            "RANDOM": RandomSampler(),
            "CMAES": CmaEsSampler(),
            "CMA_ES": CmaEsSampler(),
        }.get(n)
    except ImportError:
        return None


def _pruner_instance(name: str | None) -> Any:
    """按名称构造 Optuna pruner；``None``/``NONE`` → ``None``（不剪枝）."""
    n = (name or "").upper()
    if not n or n == "NONE":
        return None
    try:
        from optuna.pruners import HyperbandPruner, MedianPruner, SuccessiveHalvingPruner

        return {
            "MEDIAN": MedianPruner(),
            "HYPERBAND": HyperbandPruner(),
            "SUCCESSIVEHALVING": SuccessiveHalvingPruner(),
            "SUCCESSIVE_HALVING": SuccessiveHalvingPruner(),
        }.get(n)
    except ImportError:
        return None


def _get_runtime_sampler() -> Any:
    return _sampler_instance(_RUNTIME_SAMPLER_NAME)


def _get_runtime_pruner() -> Any:
    return _pruner_instance(_RUNTIME_PRUNER_NAME)


def _run_single_trial(
    strategy_id: str,
    symbol: str,
    days: int,
    initial_capital: float | None = None,
    parameters: dict[str, Any] | None = None,
    data_source: str | None = None,
    venue_config: dict | None = None,
    start_ts_ns: int | None = None,
    end_ts_ns: int | None = None,
    data_period: str | None = None,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    conditional_orders: list[dict[str, Any]] | None = None,
    sizing_method: str | None = None,
    sizing_params: dict[str, Any] | None = None,
    extra_venues: list[dict[str, Any]] | None = None,
    run_id: str | None = None,
    parent_run_id: str | None = None,
    quality_context: Mapping[str, Any] | None = None,
    runtime_context: CoreLedgerRuntimeContext | None = None,
) -> dict[str, Any] | None:
    """运行单次试验回测，返回 metrics dict.

    MED-16 修复 (2026-07-16): 增加 ``venue_config`` / ``initial_capital`` (Optional)
    透传字段, 使 walkforward 链路对 venue 配置可感知. 两个新参数默认 None,
    None 时走 add_venue_and_instrument 默认 venue (NETTING/CASH/CNY/
    RESEARCH_BACKTEST_INITIAL_CASH/L1_MBP), 保持原行为; 非 None 时与
    backtest_runner.run_single_backtest 口径对齐.

    AUDIT-2026-07-17 B-02 修复: 增加 ``start_ts_ns`` / ``end_ts_ns`` (Optional)
    显式时间窗边界, 供 walk_forward_optimize 下传不相交 IS/OOS 段边界, 杜绝
    IS/OOS 终点均落在 ``clock.perf_ns()`` 造成 OOS ⊂ IS 的前视偏差. 两者均 None
    时保持原行为 (以 now 为终点倒推 start); 同时给定时按窗口长度校正 days.

    2.5 (2026-08-04): 增加 ``data_period`` (Optional) — 寻优链路数据周期透传,
    非 None 时 load_data 按该周期取数且 BarType 对齐; None 时维持 legacy
    (1m BarType 默认), 与单回测路径口径对齐.

    BS-1 (审计 2026-09-15): 费率三键 (commission_rate/slippage/stamp_tax) 透传到
    venue 装配 —— 旧实现只读 9 键, wf 寻优链路 (前端 buildVenueConfig 无条件打包
    三费率键 → 路由 H-F1 白名单放行 → 最后一公里丢弃) 恒零费寻优, IS/OOS 指标
    系统性偏乐观, 选出的参数在有费主路径上劣化. 口径对齐 backtest_api (H-F1).

    BS-5 (审计 2026-09-15): 增加 ``fill_model`` / ``latency_model`` (Optional)
    透传 —— wf 提交体此前前端发送但路由接收即弃, 全链路从未生效. 口径对齐
    backtest_api (H-04: dict → 原样透传 / 非 dict → None 不生效).
    GAP-08 (2026-09-20): 研究编排的条件单、sizing 和额外 venue 与主回测共用
    NautilusTrader ``BacktestEngine`` 装配；每个 trial 都会消费这些字段并把结果
    元数据回写，不能只停留在 job/config 字典。
    """
    run_id = run_id or uuid_hex()
    quality_context = _resolve_runtime_quality_context(quality_context, runtime_context)
    from my_trader_pkg.strategy_support._backtest_helpers import (
        add_venue_and_instrument,
        add_venues_and_instruments,
        apply_slippage_fill_models,
        collect_results,
        infer_price_ref,
        load_data,
        make_bar_type,
        make_imbalance_actor,
        make_instrument,
        resolve_time_range,
    )
    from nautilus_trader.config import LoggerConfig as LoggingConfig, RiskEngineConfig
    from nautilus_trader.model import TraderId

    from my_trader_pkg.adapters.nt_engine_factory import create_nt_backtest_engine

    entry = _get_strategy_entry(strategy_id)
    if entry is None:
        return None

    # registry 已由 4 元组重构为 StrategyEntry dataclass（不可迭代解包），
    # 改走属性访问，与 backtest_runner / backtest_api 口径一致。
    # 旧写法 `strategy_cls, config_cls, uses_actor, data_type = entry`
    # 对任何合法策略都会抛 TypeError: cannot unpack non-iterable StrategyEntry。
    strategy_cls = entry.strategy_cls
    config_cls = entry.config_cls
    uses_actor = entry.uses_actor
    data_type = entry.data_type
    instrument = make_instrument(symbol)
    _, parsed_days = resolve_time_range(end_date="")
    actual_days = days if days > 0 else parsed_days
    _NS_PER_DAY = 24 * 3600 * 1_000_000_000
    # AUDIT-2026-07-17 B-02 修复: 显式时间窗优先. 旧实现恒以 clock.perf_ns() 为
    # 终点倒推 start, 导致 walk_forward IS/OOS 段终点重叠在 now → OOS ⊂ IS 前视偏差.
    # start_ts_ns 给定时优先使用; end_ts_ns 同时给定时按窗口长度校正 days, 保证
    # load_data 加载的区间与 walk_forward_optimize 计算的不相交段边界一致.
    # AUDIT-2026-07-17 E-01 修复: clock.perf_ns() 返回单调计数器 (~1e13-1e15),
    # 远小于真实市场数据时间戳 (~1.7e18) → load_data 过滤掉所有真实 CSV/parquet 行
    # → 静默回退合成数据 → metrics 失真. 改用 clock.wall_ns() (Unix nanos).
    if start_ts_ns is None:
        start_ts_ns = int(clock.wall_ns() - actual_days * _NS_PER_DAY)
    elif end_ts_ns is not None:
        actual_days = max(1, int((end_ts_ns - start_ts_ns) / _NS_PER_DAY))

    # P0-4 修复 (2026-07-20): data_source=None 时显式 allow_synthetic=True opt-in
    # (向后兼容), 避免静默回退合成数据污染 hyperopt 指标.
    # BUG-BT-503 (2026-08-19): 传 origin_out 采集数据来源（对齐 backtest_api 的
    # H-L1 模式）—— 合成回退在返回 metrics 中显式标注 data_origin，结果文件
    # 不再对数据来源沉默（R8 DQ-BT-F702 移交项①）。
    _origin_box: list[str] = []
    data = load_data(
        instrument,
        data_type,
        data_source,
        start_ts_ns,
        actual_days,
        allow_synthetic=(data_source is None),
        origin_out=_origin_box,
        # 2.5 (2026-08-04): 寻优链路数据周期透传 (None 时 load_data 维持 legacy)
        bar_period=data_period,
    )
    if not data:
        return None

    # GAP-08: 研究编排路径必须与 /api/backtest/run 使用同一套 NT 装配。
    # sizing 在 StrategyConfig 构造前解析，保证最终订单仍走 NT OrderFactory；
    # reference_price 缺失时只允许 target_quantity 的确定性旁路，禁止猜价。
    sizing_plan = None
    sizing_quantity: int | None = None
    if sizing_method not in (None, ""):
        from my_trader_pkg.adapters.backtest_sizing import build_sizing_plan

        _sizing_params = sizing_params if isinstance(sizing_params, dict) else {}
        _reference_price = _sizing_params.get("reference_price")
        if _reference_price is None and _sizing_params.get("target_quantity") is not None:
            _reference_price = 1.0
        if _reference_price is None:
            _reference_price = infer_price_ref(data)
        if _reference_price is None:
            raise ValueError("sizing 需要正的 reference_price，且当前数据无法推断")
        sizing_plan = build_sizing_plan(
            sizing_method,
            _sizing_params,
            initial_capital=float(initial_capital or RESEARCH_BACKTEST_INITIAL_CASH),
            reference_price=float(_reference_price),
            lot_size=int(_sizing_params.get("lot_size", 100) or 100),
        )
        # `build_sizing_plan` 声明 `SizingPlan | None`, 但其 None 分支是 `method in (None, "")`
        # —— 正是本分支启用条件已排除的情形 ⇒ None 实际不可达; mypy 跨函数推不出来, 故显式收窄,
        # 与下方 `if sizing_quantity is not None:` 同口径(零行为变化)。
        sizing_quantity = sizing_plan.quantity(None) if sizing_plan is not None else None

    bar_type = (
        make_bar_type(instrument.id, period=data_period or "1m") if data_type == "bar" else None
    )

    config_kwargs: dict[str, Any] = {}
    # P2-14 修复 (2026-06-17): 用 get_type_hints 替代 __annotations__, 包含继承字段.
    try:
        _hints = get_type_hints(config_cls)
    except Exception:
        _hints = {}
    if "instrument_id" in _hints:
        config_kwargs["instrument_id"] = instrument.id
    if "bar_type" in _hints and bar_type is not None:
        config_kwargs["bar_type"] = bar_type
    # MED-16 修复 (2026-07-16): parameters 现为 Optional (签名向后兼容需给默认值),
    # None 时按空字典处理, 与原 `parameters={}` 调用等价.
    config_kwargs.update(parameters or {})
    if sizing_quantity is not None:
        if "trade_size" in _hints:
            from decimal import Decimal

            config_kwargs["trade_size"] = Decimal(str(sizing_quantity))
        elif "order_quantity" in _hints:
            config_kwargs["order_quantity"] = int(sizing_quantity)
        else:
            raise ValueError(
                f"sizing_method 已请求，但策略 {strategy_id!r} 没有可接线的 trade_size/order_quantity 字段"
            )

    try:
        strategy_config = config_cls(**config_kwargs)
        strategy_instance = strategy_cls(config=strategy_config)
    except Exception as e:
        logger.warning(f"策略实例化失败({strategy_id}): {e}")
        return None

    engine, engine_provenance = create_nt_backtest_engine(
        trader_id=TraderId(f"HP-{run_id[:8]}"),
        risk_engine=RiskEngineConfig(bypass=False),
        logging=_build_logging_config(LoggingConfig, "WARNING"),
    )
    # AUDIT-2026-07-17-R2 HO-01 修复: 旧实现 engine 构造 (L230) 在 try 块外,
    # add_venue_and_instrument / add_data / add_strategy (L243-263) 也全在 L265
    # 才开始的 try 块外. 任一调用抛异常, engine 永不 dispose → NT BacktestEngine
    # 内部 LiveDataClient/Cache/MessageBus/调度器线程泄漏. 改用 try/finally:
    # 所有 add_* 调用进入 try 块, finally 块无条件 dispose (含异常路径).
    # engine.run() 异常仍按原语义 catch 返回 None (Optuna objective_fn 期望 metrics=None
    # 走 -inf 而非抛错); 但 add_venue/add_data/add_strategy 异常 **必须** 上抛
    # (配置错误不应静默吞成 "trial 失败" — 应让调用方看到真实根因).
    # MED-16 修复 (2026-07-16): 透传 venue_config / initial_capital 到 venue 配置,
    # 与 backtest_runner.run_single_backtest 口径对齐. venue_config 为空 (None/{})
    # 时所有字段走 add_venue_and_instrument 默认值, 保持原行为; initial_capital
    # 仅作为 starting_balance 兜底, 当 venue_config 显式指定 starting_balance 时
    # 以 venue_config 为准.
    _vc = venue_config or {}
    _ic = initial_capital if initial_capital is not None else RESEARCH_BACKTEST_INITIAL_CASH
    try:
        # 异构 kwargs 袋: 每个值在构造处已按被调方声明归一(str()/float()/bool()/isinstance 守卫),
        # 但字面量异构 ⇒ mypy 推断 `dict[str, object]` ⇒ 展开到 16 个**显式类型**的关键字参数时
        # 逐参报 arg-type。标注 `dict[str, Any]` 表达「按 key 的静态校验发生在构造处」——
        # 不是放宽值域(值仍由上面的构造约束), 也不必复制一份 16 键 TypedDict 去跟被调方漂移。
        _venue_kwargs: dict[str, Any] = {
            "oms_type": str(_vc.get("oms_type", "NETTING")),
            "account_type": str(_vc.get("account_type", "CASH")),
            "base_currency": str(_vc.get("base_currency", "CNY")),
            "starting_balance": float(_vc.get("starting_balance", _ic)),
            "book_type": str(_vc.get("book_type", "L1_MBP")),
            "default_leverage": float(_vc.get("default_leverage", 1.0)),
            "commission_rate": opt_friction(_vc.get("commission_rate")),
            "slippage": opt_friction(_vc.get("slippage")),
            "stamp_tax": opt_friction(_vc.get("stamp_tax")),
            "fill_model": fill_model if isinstance(fill_model, dict) else None,
            "latency_model": latency_model if isinstance(latency_model, dict) else None,
            "bar_execution": bool(_vc.get("bar_execution", True)),
            "trade_execution": bool(_vc.get("trade_execution", True)),
            "reject_stop_orders": bool(_vc.get("reject_stop_orders", True)),
        }
        if extra_venues:
            # 额外 venue 需要批量装配器的显式 add_venue 分支；主 venue 的
            # slippage 仍在数据加载后由 apply_slippage_fill_models 回补。
            native_stamp_tax_rates = add_venues_and_instruments(
                engine,
                [instrument],
                **_venue_kwargs,
                extra_venues=[dict(x) for x in extra_venues],
            )
        else:
            # 保留原单 venue 装配路径，保证已有的费率/参考价契约不漂移。
            native_stamp_tax_rates = add_venue_and_instrument(
                engine,
                instrument,
                **_venue_kwargs,
                slippage_price_ref=infer_price_ref(data),
            )

        # add_venues_and_instruments 先装配 venue 再加载数据；滑点需要数据参考价，
        # 因此在数据已就绪后按 NT FillModel 语义回补。
        _slippage = opt_friction(_vc.get("slippage"))
        if _slippage is not None:
            # `price_refs` 声明为 `dict[str, float]`, 而 `infer_price_ref` 返回 `float | None`。
            # 推断不到时**省略该键**而非塞 None: 被调方用 `.get()` 取数, 缺失与 None 都落到同一个
            # `continue`; 空字典与「有键值为 None」在 `not price_refs` 早退上也同结论 ⇒ 零行为变化。
            _price_ref = infer_price_ref(data)
            apply_slippage_fill_models(
                engine,
                [instrument],
                slippage=_slippage,
                price_refs={} if _price_ref is None else {str(instrument.id): _price_ref},
                explicit_fill_cfg=fill_model if isinstance(fill_model, dict) else None,
            )

        if uses_actor and data_type == "bar":
            signals = [(int(len(data) * 0.3), 0.5), (int(len(data) * 0.6), -0.5)]
            actor = make_imbalance_actor(instrument, bar_type, signals)
            engine.add_actor(actor)

        engine.add_data(data)
        engine.add_strategy(strategy_instance)

        conditional_tracker = None
        if conditional_orders not in (None, "", [], {}):
            from my_trader_pkg.conditional.backtest_conditional_binder import (
                attach_conditional_orders,
            )
            from my_trader_pkg.conditional.backtest_conditional_plan import (
                parse_conditional_orders,
            )

            conditional_plan = parse_conditional_orders(conditional_orders, symbol=symbol)
            conditional_tracker = attach_conditional_orders(strategy_instance, conditional_plan)

        try:
            engine.run()
            result = collect_results(
                engine,
                strategy_instance,
                native_stamp_tax_rates=native_stamp_tax_rates,
            )
            metrics = result.get("metrics", {})
            # BUG-BT-503: 数据来源标注（"real"|"file"|"synthetic"）随 metrics 上行，
            # walk_forward_optimize 顶层聚合后写入结果 JSON。
            metrics["data_origin"] = _origin_box[0] if _origin_box else "unknown"
            if conditional_tracker is not None:
                conditional_tracker.mark_anchor_undefined()
                metrics["conditional_orders_applied"] = [
                    rec.to_dict() for rec in conditional_tracker.applied
                ]
            metrics["sizing"] = (
                {
                    "method": sizing_plan.method,
                    "reference_price": sizing_plan.reference_price,
                    "quantity": sizing_quantity,
                }
                if sizing_plan is not None
                else None
            )
            metrics["extra_venues"] = [dict(x) for x in (extra_venues or [])]
            # R2-07 (2026-09-16): 每 trial **独立**消费质量凭据 —— 禁继承上一
            # trial 的凭据（SPEC §9.2）。use require=False 默认不阻断；无现成
            # 质量产物 → status="UNKNOWN" + 降级标注，**不伪造**。
            try:
                from my_trader_pkg.market.quality_guard_binding import (
                    attach_quality_status,
                )

                attach_quality_status(
                    metrics,
                    dataset={
                        "strategy_id": str(strategy_id),
                        "symbol": str(symbol),
                        "data_type": str(data_type),
                        "data_period": str(data_period or ""),
                        "bar_count": len(data),
                    },
                    run_id=None,
                    require=False,
                    **_quality_bridge_kwargs(quality_context),
                )
            except Exception as _quality_err:  # 标注失败不得阻断寻优 trial
                metrics["quality_status"] = "UNKNOWN"
                metrics["quality_reason"] = f"QUALITY_BINDING_ERROR:{type(_quality_err).__name__}"
                metrics["quality_degraded"] = True
            from my_trader_pkg.adapters.backtest_reproducibility import (
                attach_job_manifest,
                build_adjustment_block,
                build_data_snapshot,
                compute_query_snapshot_hash,
            )

            trial_job = {
                "job_id": run_id,
                "parent_run_id": parent_run_id,
                "_execution_provenance": engine_provenance,
                "strategy_id": strategy_id,
                "symbol": symbol,
                "parameters": parameters or {},
                "data_type": data_type,
                "data_period": data_period,
                "adjust_mode": "none",
                "data_source": data_source,
                "allow_synthetic": data_source is None,
                "start_date": str(start_ts_ns),
                "end_date": str(end_ts_ns),
            }
            snapshot = build_data_snapshot(
                job=trial_job,
                query_snapshot_hash=compute_query_snapshot_hash(trial_job),
                datasets=[
                    {
                        "instrument_id": str(instrument.id),
                        "data_type": data_type,
                        "origin": metrics["data_origin"],
                        "records": data,
                    }
                ],
                resolved_instrument_ids=[str(instrument.id)],
                adjustment=build_adjustment_block(
                    [str(instrument.id)],
                    "none",
                    data_origins=[metrics["data_origin"]],
                    data_type=data_type,
                ),
                execution={
                    "venue_config": _venue_kwargs,
                    "fill_model": _venue_kwargs["fill_model"],
                    "latency_model": _venue_kwargs["latency_model"],
                    "initial_capital": _ic,
                    "conditional_orders": conditional_orders,
                    "sizing_method": sizing_method,
                    "sizing_params": sizing_params,
                    "extra_venues": extra_venues,
                    "risk_engine_bypass": False,
                    "parameters": parameters or {},
                },
            )
            metrics.update(
                {
                    "job_id": run_id,
                    "data_snapshot": snapshot,
                    "reproducibility_status": snapshot["reproducibility_status"],
                    "parameters": parameters or {},
                    "risk_engine_bypass": False,
                }
            )
            attach_job_manifest(metrics, trial_job)
            return metrics
        except Exception as e:
            logger.warning(f"回测运行失败({strategy_id}): {e}")
            return None
    finally:
        try:
            engine.dispose()
        except Exception as cleanup_err:
            logger.debug(f"回测引擎清理失败: {cleanup_err}")


def optimize_strategy(
    strategy_id: str,
    n_trials: int = 100,
    symbol: str = "600000.XSHG",
    days: int = 180,
    initial_capital: float | None = None,
    data_source: str | None = None,
    objective: str = "sharpe_ratio",
    timeout: int = 3600,
    study_name: str | None = None,
    storage: str | None = None,
    venue_config: dict | None = None,
    start_ts_ns: int | None = None,
    end_ts_ns: int | None = None,
    data_period: str | None = None,
    sampler: str | None = None,
    pruner: str | None = None,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    conditional_orders: list[dict[str, Any]] | None = None,
    sizing_method: str | None = None,
    sizing_params: dict[str, Any] | None = None,
    extra_venues: list[dict[str, Any]] | None = None,
    run_id: str | None = None,
    parent_run_id: str | None = None,
    param_space_fn: Callable[[Any], dict[str, Any]] | None = None,
    quality_context: Mapping[str, Any] | None = None,
    runtime_context: CoreLedgerRuntimeContext | None = None,
) -> dict[str, Any]:
    """使用 Optuna 对策略参数做贝叶斯优化.

    参数:
        strategy_id: 策略注册ID
        n_trials: 最大试验次数
        symbol: 回测标的
        days: 回测天数
        initial_capital: 初始资金
        data_source: 数据源路径
        objective: 目标函数 (sharpe_ratio, total_return_pct, profit_factor, calmar_ratio)
        timeout: 最大优化时间（秒）
        study_name: 研究名称（用于持久化）
        storage: Optuna 存储 (如 sqlite:///optuna.db)
        start_ts_ns: 回测起点纳秒时间戳 (Optional; walk_forward_optimize 下传)
        end_ts_ns: 回测终点纳秒时间戳 (Optional; walk_forward_optimize 下传)
        sampler: Optuna sampler 名 (TPE|Random|CmaEs; BUG-BT-504 显式传参，
            None 时回落模块级 runtime 全局)
        pruner: Optuna pruner 名 (Median|Hyperband|SuccessiveHalving|NONE)
        fill_model: 撮合模型配置 (Optional; BS-5 透传到每个 trial)
        latency_model: 延迟模型配置 (Optional; BS-5 透传到每个 trial)
        conditional_orders: 条件单配置 (Optional; GAP-08 透传到每个 trial)
        sizing_method/sizing_params: 仓位计算配置 (Optional; GAP-08 透传到每个 trial)
        extra_venues: 命名额外 venue 配置 (Optional; GAP-08 透传到每个 trial)

    返回:
        {
            "best_params": {...},
            "best_value": float,
            "best_trial_number": int,
            "n_trials": int,
            "study_name": str,
        }

    Raises:
        ValueError: 策略无预定义参数空间 / ``n_trials < 1`` / timeout<=0 且未产生
            任何 trial（BS-2: 显式 fail-fast, 替代 Optuna 内部误导性
            "Record does not exist"）。

    AUDIT-2026-07-17 B-02 修复: ``start_ts_ns`` / ``end_ts_ns`` 透传到
    ``_run_single_trial`` → ``load_data``, 杜绝 walk-forward IS/OOS 段终点
    重叠在 ``clock.perf_ns()`` 的前视偏差. 两者均 None 时保持原行为.
    """
    run_id = run_id or uuid_hex()
    quality_context = _resolve_runtime_quality_context(quality_context, runtime_context)
    # 先校验策略名，未知策略一律 ``ValueError``——不依赖 optuna 是否装着，
    # 让 ``test_unknown_strategy`` 在没装 optuna 的精简环境里也能跑通；
    # optuna 只在确认策略合法、需要进入 study 阶段时再 import.
    resolved_param_space = param_space_fn or STRATEGY_PARAM_SPACES.get(strategy_id)
    if resolved_param_space is None:
        raise ValueError(
            f"策略 '{strategy_id}' 无预定义参数空间.可用策略: {list(STRATEGY_PARAM_SPACES.keys())}"
        )
    # BS-2 (审计 2026-09-15): n_trials 零/负值入口校验 —— Optuna 对 n_trials=0
    # 静默不跑任何 trial, 随后 ``study.best_value`` 抛内部 "Record does not
    # exist" ValueError (CLI ``--trials 0`` 可触发)。显式 fail-fast 给出正确语义。
    if n_trials < 1:
        raise ValueError(f"n_trials 必须 >= 1, 实际 {n_trials}")

    try:
        import optuna
    except ImportError as e:
        raise ImportError("optuna 未安装.安装: pip install optuna") from e

    child_results: list[dict[str, Any]] = []

    def objective_fn(trial: optuna.Trial) -> float:
        params = resolved_param_space(trial)
        # MED-16 修复 (2026-07-16): 透传 venue_config / initial_capital 到底层试验,
        # 使 walkforward 链路对 venue 配置可感知 (此前全走 NT 默认 venue).
        metrics = _run_single_trial(
            strategy_id=strategy_id,
            symbol=symbol,
            days=days,
            initial_capital=initial_capital,
            parameters=params,
            data_source=data_source,
            venue_config=venue_config,
            start_ts_ns=start_ts_ns,
            end_ts_ns=end_ts_ns,
            data_period=data_period,
            # BS-5: 撮合/延迟模型随 trial 透传 (口径对齐单回测 H-04)。
            fill_model=fill_model,
            latency_model=latency_model,
            conditional_orders=conditional_orders,
            sizing_method=sizing_method,
            sizing_params=sizing_params,
            extra_venues=extra_venues,
            run_id=uuid5(NAMESPACE_URL, f"{run_id}:trial:{trial.number}").hex,
            parent_run_id=run_id,
            **_quality_context_kw(quality_context),
        )
        # BUG-BT-501 (2026-08-19): IS 优化侧对齐 HO-02 的 isfinite 口径 ——
        # ``_resolve_objective_value`` 的非有限守卫此前只盖 OOS 聚合侧，
        # ``profit_factor=inf``（无亏损交易）/ ``sharpe_ratio=NaN`` 的 trial 会
        # 凭借非有限值直接当选 best_params，且 ``best_value=inf`` 以非标 JSON
        # ``Infinity`` 写入结果文件。非有限/缺失统一 → ``-inf``。
        # BUG-BT-503R (2026-08-19 追修): trial 级数据来源随 user_attrs 持久化，
        # 供顶层聚合进结果文件（CLI 直跑 optimize_strategy 也不对来源沉默）。
        trial.set_user_attr(
            "data_origin",
            str(metrics.get("data_origin", "unknown")) if metrics else "unknown",
        )
        if metrics is not None:
            child_results.append(metrics)
            trial.set_user_attr("execution_result", metrics)
        return _objective_value(objective, metrics)

    study_name = study_name or f"{strategy_id}_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"

    # V2.10.3: 允许通过模块级变量临时注入 sampler / pruner (避免
    # optimize_strategy 签名爆炸). BUG-BT-504 (2026-08-19): 增加显式
    # sampler/pruner 参数 —— 显式值优先，None 时回落模块级 runtime 全局
    # （消除并发 wf job 下 set_runtime_optuna_config last-set-wins 互踩）.
    sampler_inst = _sampler_instance(sampler if sampler is not None else _RUNTIME_SAMPLER_NAME)
    pruner_inst = _pruner_instance(pruner if pruner is not None else _RUNTIME_PRUNER_NAME)

    if storage:
        study = optuna.create_study(
            study_name=study_name,
            storage=storage,
            direction="maximize",
            load_if_exists=True,
            sampler=sampler_inst,
            pruner=pruner_inst,
        )
    else:
        study = optuna.create_study(
            study_name=study_name,
            direction="maximize",
            sampler=sampler_inst,
            pruner=pruner_inst,
        )

    logger.info(
        f"Optuna 优化开始 strategy={strategy_id} n_trials={n_trials} "
        f"objective={objective} study={study_name} "
        f"sampler={type(sampler_inst).__name__ if sampler_inst else 'default'} "
        f"pruner={type(pruner_inst).__name__ if pruner_inst else 'default'}"
    )
    study.optimize(objective_fn, n_trials=n_trials, timeout=timeout, show_progress_bar=True)

    # BS-2 (审计 2026-09-15): 零 trial 守卫 —— timeout<=0 时 Optuna 立即返回
    # (deadline 已过), study 无任何 trial; 访问 ``study.best_value`` 抛内部
    # "Record does not exist" ValueError, 被 CLI ``except ValueError`` 报成误导性
    # "参数错误"。BUG-BT-501R 只处理了 best_value=-inf 的 JSON 序列化, 未盖零
    # trial 路径。显式 fail-fast 给出正确语义 (wf 段级 try/except 有兜底)。
    if not study.trials:
        raise ValueError(
            f"study 无任何 trial (n_trials={n_trials}, timeout={timeout}s) — "
            f"未产生可比较结果 (检查 timeout 是否 <= 0)"
        )

    # BUG-BT-503R (2026-08-19 追修): 顶层聚合 trial 级数据来源 —— 任一 trial
    # synthetic 即标 synthetic（保守警示优先，与 walk_forward_optimize 顶层
    # 口径一致）；CLI 直跑的结果文件不再对数据来源沉默。
    _trial_origins = [
        str(t.user_attrs.get("data_origin"))
        for t in study.trials
        if isinstance(getattr(t, "user_attrs", None), dict) and t.user_attrs.get("data_origin")
    ]
    data_origin = (
        "synthetic"
        if "synthetic" in _trial_origins
        else (_trial_origins[0] if _trial_origins else "unknown")
    )
    # BUG-BT-501R (2026-08-19 追修): 全部 trial 非有限/失败时
    # ``study.best_value=-inf``（Optuna 内部合法）原样进 result dict 会让
    # REST ``GET /api/backtest/walkforward/{job_id}``（回内存 job，
    # starlette ``JSONResponse.render`` 为 ``allow_nan=False``）直接
    # ValueError → HTTP 500；WS 段进度广播发出 ``-Infinity`` 文本崩前端
    # ``JSON.parse``；CLI 落盘 ``hyperopt_*.json`` 含非标 token。非有限 →
    # ``None``（JSON null，语义 = 无有效 trial）。
    _best_value = study.best_value
    result = {
        "strategy_id": strategy_id,
        "best_params": study.best_params,
        "best_value": (
            _best_value
            if isinstance(_best_value, (int, float)) and math.isfinite(_best_value)
            else None
        ),
        "best_trial_number": study.best_trial.number,
        "n_trials": len(study.trials),
        "study_name": study_name,
        "objective": objective,
        "data_origin": data_origin,
    }

    from my_trader_pkg.adapters.backtest_reproducibility import attach_aggregate_manifest

    result["child_results"] = child_results
    result["job_id"] = run_id
    attach_aggregate_manifest(
        result,
        {"job_id": run_id, "parent_run_id": parent_run_id, "strategy_id": strategy_id},
        children=child_results,
        effective_config={
            "objective": objective,
            "n_trials": n_trials,
            "sampler": sampler,
            "pruner": pruner,
            "venue_config": venue_config,
        },
    )
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    # SED-BT-501: 写入前惰性创建结果目录（不再依赖模块导入期 mkdir 副作用）
    _RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    output_path = _RESULTS_DIR / f"hyperopt_{strategy_id}_{timestamp}.json"
    # 501R 口径补全（2026-11-12）：#9960 把 trial 原件 metrics（child_results）
    # 并入落盘结果后，真实可达的非有限值（BE-19 上游：无亏损交易 →
    # profit_factor=inf）撞 #9707 的 allow_nan=False 直接 ValueError —— 与
    # REST allow_nan=False 同炸面。顶层 best_value 已按 501R 非有限 → None；
    # 子原件落盘同口径净化（BE-17 同款 sanitize），内存原件身份不动。
    from my_trader_pkg.engine.persistence import _sanitize_for_json

    output_path.write_text(
        json.dumps(
            _sanitize_for_json(result),
            ensure_ascii=False,
            indent=2,
            default=str,
            allow_nan=False,
        ),
        encoding="utf-8",
    )
    logger.info(
        f"Optuna 优化完成 best_value={study.best_value:.4f} "
        f"best_params={study.best_params} saved={output_path}"
    )

    return result


def _resolve_objective_value(objective: str, metrics: dict[str, Any]) -> float | None:
    """AUDIT-2026-07-17 B-04 修复: 把 objective 名解析为 metrics 中的实际数值.

    旧实现 `objective.replace("_pct","")` 把 ``total_return_pct`` 误转成 ``total_return``
    (非 metrics 键), 导致 OOS 取值恒 None, walk-forward 聚合失真. 此处直接按 objective
    原名取值; 对 ``calmar_ratio`` (非直接 metrics 键, 由 annualized_return_pct /
    max_drawdown_pct 派生) 复用 optimize_strategy.objective_fn 的算法, 保证 IS/OOS 口径一致.

    AUDIT-2026-07-17-R3 HO-02 修复: 加 math.isfinite 守卫过滤 NaN/±inf. 旧实现
    `return float(v) if isinstance(v, (int, float))` — isinstance(NaN, float)=True,
    isinstance(inf, float)=True → NaN/inf 直接返回, 污染 walk_forward_optimize 的
    oos_values 聚合 (sum([..., NaN])=NaN → oos_mean=NaN, oos_std=NaN). 这是 BE-19
    NaN 写入 DB payload 列的上游 root cause (零方差收益序列 → sharpe=NaN / 无亏损
    交易 → profit_factor=inf). isfinite 守卫把 NaN/±inf 转为 None, walk_forward 聚合
    时跳过 None 段.
    """
    if not isinstance(metrics, dict) or not metrics:
        return None
    if objective == "calmar_ratio":
        ann_ret = metrics.get("annualized_return_pct", 0)
        max_dd = metrics.get("max_drawdown_pct", 0)
        # R8 C2 (2026-09-06): 回测主链 (collect_results) 产出 NT 负值域回撤,
        # 旧守卫 `max_dd > 0` 使 calmar 目标全 trial 恒 None; 取 abs 兼容
        # 负值域 (NT) 与正值域 (walk_forward 自算) 两种口径。
        dd_abs = abs(max_dd)
        if dd_abs > 0 and math.isfinite(ann_ret) and math.isfinite(max_dd):
            return ann_ret / dd_abs
        return None
    v = metrics.get(objective)
    return float(v) if isinstance(v, (int, float)) and math.isfinite(v) else None


_VALID_OBJECTIVES = frozenset({"sharpe_ratio", "total_return_pct", "profit_factor", "calmar_ratio"})


def _objective_value(objective: str, metrics: dict[str, Any] | None) -> float:
    """objective 求值统一入口（BUG-BT-501, 2026-08-19）.

    IS 优化（``optimize_strategy.objective_fn``）与 OOS 聚合
    （``_resolve_objective_value``）共用同一口径：非有限（NaN/±inf）或缺失
    的指标一律不可用。对 Optuna 的返回语义：不可用 → ``-inf``（合法的
    「最差」值，trial 完成但不当选 best）。未知 objective 名回退
    sharpe_ratio（保持旧 fallback 行为；CLI/路由侧已限白名单）。
    """
    if not isinstance(metrics, dict) or not metrics:
        return float("-inf")
    eff = objective if objective in _VALID_OBJECTIVES else "sharpe_ratio"
    v = _resolve_objective_value(eff, metrics)
    return float(v) if v is not None else float("-inf")


def walk_forward_optimize(
    strategy_id: str,
    *,
    symbol: str = "600000.XSHG",
    total_days: int = 365,
    n_segments: int = 6,
    is_oos_ratio: float = 0.7,
    n_trials_per_segment: int = 30,
    initial_capital: float | None = None,
    data_source: str | None = None,
    objective: str = "sharpe_ratio",
    progress_cb: Callable[[dict[str, Any]], None] | None = None,
    venue_config: dict | None = None,
    data_period: str | None = None,
    sampler: str | None = None,
    pruner: str | None = None,
    fill_model: dict | None = None,
    latency_model: dict | None = None,
    conditional_orders: list[dict[str, Any]] | None = None,
    sizing_method: str | None = None,
    sizing_params: dict[str, Any] | None = None,
    extra_venues: list[dict[str, Any]] | None = None,
    run_id: str | None = None,
    parent_run_id: str | None = None,
    quality_context: Mapping[str, Any] | None = None,
    runtime_context: CoreLedgerRuntimeContext | None = None,
) -> dict[str, Any]:
    """Walk-forward 滚动参数优化.

    把 ``total_days`` 切成 ``n_segments`` 段；每段 ``is_oos_ratio`` 的天数做
    in-sample（IS，跑 Optuna 找 best params），剩余 ``1 - is_oos_ratio`` 做
    out-of-sample（OOS，用 IS 找到的 best params 跑一次回测验证泛化）.

    返回每段的 ``{is_metrics, oos_metrics, best_params}`` + 总体 OOS 加权 sharpe.

    progress_cb 可选；每段完成时调一次（用于 IPC 推前端进度）.

    DQ-BT-501 物理收敛（2026-08-19，用户裁决）：滚动切片（等分模式窗口生成、
    is_oos_ratio 边界校验 [0.3, 0.9] 与 is/oos 天数换算）收敛至共享引擎
    ``adapters.walk_forward_core.generate_equal_windows``（唯一权威源），
    本函数只保留寻优语义（每窗 IS 优化 + OOS 验证）。与
    ``run_walk_forward.py`` CLI 的关系：CLI 是固定参数滚动回测验证，同样消费
    ``walk_forward_core``（滚动模式 ``generate_rolling_windows``）—— 两入口
    共享同一套切片引擎，参数模型（寻优 vs 固定）与消费面（前端路由 vs CLI）
    保持原有分工。

    BUG-BT-504 (2026-08-19): ``sampler`` / ``pruner`` 显式逐段下传到
    ``optimize_strategy`` —— 消除对模块级 ``set_runtime_optuna_config``
    全局的依赖（并发 wf job 下 last-set-wins 互踩）。
    """
    run_id = run_id or uuid_hex()
    quality_context = _resolve_runtime_quality_context(quality_context, runtime_context)
    # AUDIT-2026-07-17 B-02 修复（语义随 DQ-BT-501 收敛至引擎）: 按段计算不相交
    # 且有序的 IS/OOS 时间窗边界（IS 结束 == OOS 开始，杜绝 IS/OOS 终点重叠在
    # now 的前视偏差）；E-01 修复: 段边界基于 clock.wall_ns()（Unix nanos），
    # 不得用 perf_ns 单调计数器（~1e13-1e15 会过滤掉所有真实数据）。
    # 校验（n_segments >= 2 / is_oos_ratio ∈ [0.3, 0.9]）由引擎唯一权威执行。
    windows: list[WalkForwardWindow] = generate_equal_windows(
        total_days=total_days,
        n_segments=n_segments,
        is_oos_ratio=is_oos_ratio,
        end_ns=clock.wall_ns(),
    )
    is_days = windows[0].is_days
    oos_days = windows[0].oos_days

    results: list[dict[str, Any]] = []
    for w in windows:
        # IS 段：跑 Optuna 找 best params
        try:
            # MED-16 修复 (2026-07-16): 透传 venue_config / initial_capital 到 IS 段优化.
            is_result = optimize_strategy(
                strategy_id=strategy_id,
                n_trials=n_trials_per_segment,
                symbol=symbol,
                days=w.is_days,
                initial_capital=initial_capital,
                data_source=data_source,
                objective=objective,
                timeout=600,
                study_name=f"wf_{strategy_id}_seg{w.idx}_{int(clock.wall_sec())}",
                venue_config=venue_config,
                start_ts_ns=w.train_start_ns,
                end_ts_ns=w.train_end_ns,
                data_period=data_period,
                # BUG-BT-504: sampler/pruner 显式逐段下传（不再依赖模块级全局）
                sampler=sampler,
                pruner=pruner,
                # BS-5: 撮合/延迟模型逐段下传（口径对齐单回测 H-04）。
                fill_model=fill_model,
                latency_model=latency_model,
                conditional_orders=conditional_orders,
                sizing_method=sizing_method,
                sizing_params=sizing_params,
                extra_venues=extra_venues,
                run_id=uuid5(NAMESPACE_URL, f"{run_id}:is:{w.idx}").hex,
                parent_run_id=run_id,
                **_quality_context_kw(quality_context),
            )
        except Exception as e:
            logger.warning(f"WF segment {w.idx} IS 优化失败: {e}")
            results.append(
                {
                    "segment": w.idx,
                    "is_days": w.is_days,
                    "oos_days": w.oos_days,
                    "best_params": None,
                    "is_metrics": None,
                    "oos_metrics": None,
                    "error": str(e),
                }
            )
            if progress_cb:
                progress_cb({"segment": w.idx, "n_segments": n_segments, "status": "FAILED"})
            continue

        # OOS 段：用 best_params 跑一次回测
        # MED-16 修复 (2026-07-16): 透传 venue_config / initial_capital 到 OOS 段验证回测.
        oos_metrics = _run_single_trial(
            strategy_id=strategy_id,
            symbol=symbol,
            days=w.oos_days,
            initial_capital=initial_capital,
            parameters=is_result["best_params"],
            data_source=data_source,
            venue_config=venue_config,
            start_ts_ns=w.test_start_ns,
            end_ts_ns=w.test_end_ns,
            data_period=data_period,
            # BS-5: OOS 验证段同样透传撮合/延迟模型（与 IS 段同口径）。
            fill_model=fill_model,
            latency_model=latency_model,
            conditional_orders=conditional_orders,
            sizing_method=sizing_method,
            sizing_params=sizing_params,
            extra_venues=extra_venues,
            run_id=uuid5(NAMESPACE_URL, f"{run_id}:oos:{w.idx}").hex,
            parent_run_id=run_id,
            **_quality_context_kw(quality_context),
        )

        seg = {
            "segment": w.idx,
            "is_days": w.is_days,
            "oos_days": w.oos_days,
            "best_params": is_result["best_params"],
            "is_value": is_result["best_value"],
            "is_metrics": {"objective": objective, "value": is_result["best_value"]},
            "is_result": is_result,
            "oos_metrics": oos_metrics,
        }
        results.append(seg)
        if progress_cb:
            progress_cb(
                {
                    "segment": w.idx,
                    "n_segments": n_segments,
                    "status": "DONE",
                    "best_params": is_result["best_params"],
                    "is_value": is_result["best_value"],
                    "oos_value": _resolve_objective_value(objective, oos_metrics or {}),
                }
            )

    # 汇总：OOS 平均
    oos_values: list[float] = []
    for s in results:
        m = s.get("oos_metrics") or {}
        v = _resolve_objective_value(objective, m if isinstance(m, dict) else {})
        if v is not None:
            oos_values.append(float(v))
    oos_mean = sum(oos_values) / len(oos_values) if oos_values else 0.0

    # BUG-BT-503 (2026-08-19): 顶层聚合数据来源 —— 任一 OOS 段为 synthetic
    # 即标 synthetic（保守警示优先，对齐 backtest_api 的 data_quality.origin 语义）。
    origins: list[str] = []
    for s in results:
        m = s.get("oos_metrics")
        origin = m.get("data_origin") if isinstance(m, dict) else None
        if origin:
            origins.append(str(origin))
    data_origin = "synthetic" if "synthetic" in origins else (origins[0] if origins else "unknown")

    aggregate = {
        "strategy_id": strategy_id,
        "symbol": symbol,
        "total_days": total_days,
        "n_segments": n_segments,
        "is_days_per_segment": is_days,
        "oos_days_per_segment": oos_days,
        "objective": objective,
        "segments": results,
        "data_origin": data_origin,
        "oos_mean_value": oos_mean,
        "oos_std_value": (
            (sum((v - oos_mean) ** 2 for v in oos_values) / len(oos_values)) ** 0.5
            if len(oos_values) > 1
            else 0.0
        ),
    }

    from my_trader_pkg.adapters.backtest_reproducibility import attach_aggregate_manifest

    aggregate["job_id"] = run_id
    children = [
        segment[key]
        for segment in results
        for key in ("is_result", "oos_metrics")
        if isinstance(segment.get(key), dict)
    ]
    return attach_aggregate_manifest(
        aggregate,
        {"job_id": run_id, "parent_run_id": parent_run_id, "strategy_id": strategy_id},
        children=children,
        effective_config={"objective": objective, "n_segments": n_segments},
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="策略参数贝叶斯优化 (Optuna)")
    parser.add_argument("--strategy", required=True, help="策略ID")
    parser.add_argument("--trials", type=int, default=100, help="最大试验次数")
    parser.add_argument("--symbol", default="600000.XSHG", help="回测标的")
    parser.add_argument("--days", type=int, default=180, help="回测天数")
    parser.add_argument(
        "--capital", type=float, default=RESEARCH_BACKTEST_INITIAL_CASH, help="初始资金"
    )
    parser.add_argument("--data-source", default=None, help="数据源路径")
    parser.add_argument(
        "--objective",
        default="sharpe_ratio",
        choices=["sharpe_ratio", "total_return_pct", "profit_factor", "calmar_ratio"],
    )
    parser.add_argument("--timeout", type=int, default=3600, help="最大优化时间(秒)")
    parser.add_argument("--storage", default=None, help="Optuna 存储 (如 sqlite:///optuna.db)")
    parser.add_argument(
        "--quality-context",
        default=None,
        help="上游运行上下文 JSON 文件（含 quality_evidence_ref/platform_run_id/quality_receipt_id/bridge）",
    )
    args = parser.parse_args()

    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )

    runtime_context = None
    try:
        runtime_context = _load_runtime_context(args.quality_context)
        result = optimize_strategy(
            strategy_id=args.strategy,
            n_trials=args.trials,
            symbol=args.symbol,
            days=args.days,
            initial_capital=args.capital,
            data_source=args.data_source,
            objective=args.objective,
            timeout=args.timeout,
            storage=args.storage,
            quality_context=None
            if runtime_context is not None
            else _load_quality_context(args.quality_context),
            runtime_context=runtime_context,
        )
        logger.info(f"最优参数: {result['best_params']}")
        # BUG-BT-501R: best_value=None（全部 trial 非有限/失败）时不得格式化
        # （旧 ``f"{None:.4f}"`` 直接 TypeError）。
        _bv = result["best_value"]
        logger.info(
            f"最优目标值: {_bv:.4f}"
            if _bv is not None
            else "最优目标值: 无有效 trial (全部非有限/失败)"
        )
        logger.info(f"数据来源: {result.get('data_origin', 'unknown')}")
        logger.info(f"试验次数: {result['n_trials']}")
    except ImportError as e:
        logger.error(f"缺少依赖: {e}")
        sys.exit(1)
    except ValueError as e:
        logger.error(f"参数错误: {e}")
        sys.exit(1)
    finally:
        if runtime_context is not None:
            runtime_context.close()


if __name__ == "__main__":
    main()
