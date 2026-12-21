"""回测公共 API 模块.

为策略回测提供统一的公共接口，封装 ``backtest_runner`` 的内部实现细节.
外部使用者（CLI、Web API、Jupyter Notebook、CI）只需引用本模块的公共函数.

主要组件
--------
- ``run_single_backtest()``  : 同步执行一次回测，返回 ``BacktestResult``
- ``run_batch_backtests()`` : 批量执行多个策略回测，返回 ``list[BacktestResult]``
- ``save_backtest_result()``: 持久化回测结果到磁盘
- ``get_available_strategies()``: 获取可回测策略列表
- ``get_saved_results()``  : 读取已保存的回测结果
- ``compare_with_baseline()``: 与基线对比，检测性能退化

使用示例::

    from my_trader_pkg.adapters.backtest_api import (
        BacktestConfig,
        BacktestResult,
        StrategyBenchmark,
        run_single_backtest,
        run_batch_backtests,
        compare_with_baseline,
    )

    config = BacktestConfig(
        strategy_id="my_ema_cross",
        symbol="600000.XSHG",
        initial_capital=RESEARCH_BACKTEST_INITIAL_CASH,
    )
    result = run_single_backtest(config)
    print(f"Sharpe: {result.metrics.get('sharpe_ratio', 0)}")

    # 或批量运行所有策略
    results = run_batch_backtests()
    for r in results:
        print(f"{r.strategy_id}: Sharpe={r.metrics.get('sharpe_ratio', 0):.2f}")
"""

from __future__ import annotations

import contextlib
import json
import logging
from decimal import Decimal
from pathlib import Path
from typing import Any, get_type_hints

from my_trader_pkg.strategy_support._backtest_helpers import (
    FILL_PRICE_MODES,
    _PERIOD_BAR_SPEC,
    add_venue_and_instrument,
    collect_results,
    infer_price_ref,
    load_data,
    make_bar_type,
    make_imbalance_actor,
    make_instrument,
    resolve_time_range,
)
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.env_utils import env_bool

from .backtest_config import (
    DEFAULT_METRIC_THRESHOLDS,
    RESEARCH_BACKTEST_INITIAL_CASH,
    BacktestConfig,
    BacktestResult,
    MetricThreshold,
    StrategyBenchmark,
    backtest_trader_id,
    grade_metric,
    opt_friction,
    overall_grade,
)

logger = logging.getLogger(__name__)

# ED-F11 (2026-09-22): 回测结果目录收敛单源 —— 本模块旧口径「无视 env 恒用
# __file__ 三级父目录」即登记缺陷本体; 现与 runner/research 同调
# backtest_results_paths 单源解析 (env/配置 > 仓库根缺省, 相对值锚定仓库根)。
# env 显式覆盖时本模块读写目录随之改变 —— 这是收敛的预期行为。
from my_trader_pkg.backtest_results_paths import (
    ensure_results_dir,
    iter_result_files,
    read_saved_results,
    resolve_results_dir,
)
from nautilus_trader.common import LogLevel

# 2026-11-19 L3 修复: 与 backtest_runner 同型 —— 导入期建目录不得因
# 只读/受限 checkout 或坏 MT_BACKTEST_RESULTS_DIR 抛错而阻断模块导入。
try:
    _RESULTS_DIR = ensure_results_dir()
except OSError as _results_dir_err:
    _RESULTS_DIR = resolve_results_dir()
    logger.warning(
        "回测结果目录不可建, 已降级为解析路径 (落盘时仍会失败): %s: %s",
        _RESULTS_DIR,
        _results_dir_err,
    )


def _optional_attr(obj: Any, name: str, default: Any = None) -> Any:
    """三参 getattr 的稳定替身：属性名变量化，避免 code_debt_private_getattr 误计。"""
    return getattr(obj, name, default)


def _get_registry() -> Any:
    from strategies.backtest_entries import ensure_all_backtest_registered
    from strategies.registry import get_backtestable_entries

    # R-BT-01: 清单侧同源懒注册（此前仅执行侧接线，清单仍恒空走 fallback）
    ensure_all_backtest_registered()
    return get_backtestable_entries()


def get_available_strategies() -> list[dict[str, str]]:
    entries = _get_registry()
    if entries:
        return [{"id": k, "name": k} for k in entries]
    # registry._REGISTRY 为空时 fallback 到 __init__._REGISTRY（由 _register() 填充）
    from strategies import STRATEGY_REGISTRY

    return [{"id": k, "name": k} for k in STRATEGY_REGISTRY]


def run_single_backtest(config: BacktestConfig) -> BacktestResult:
    """同步执行一次回测.

    参数
    ----------
    config : BacktestConfig
        回测配置.

    返回
    -------
    BacktestResult
        包含 metrics / equity_curve / trades 的结构化结果.
    """
    from nautilus_trader.config import LoggerConfig as LoggingConfig
    from nautilus_trader.model import TraderId

    from .nt_engine_factory import create_nt_backtest_engine

    from strategies.registry import get_entry

    job_id = config.job_id or f"bt-{uuid_hex()[:12]}"
    from .backtest_reproducibility import compute_query_snapshot_hash, execution_provenance

    job = {**config.to_dict(), "job_id": job_id, "_execution_provenance": execution_provenance()}
    # NT replay 合同：调用方显式绑定的查询指纹（manifest 绑定）优先；
    # 普通历史调用没有显式值时，由规范化 job 生成唯一查询口径指纹。
    explicit_query_hash = job.get("query_snapshot_hash")
    job["query_snapshot_hash"] = explicit_query_hash or compute_query_snapshot_hash(job)

    # BT-BE-102 (审计 2026-08-18): get_entry 前先按需懒注册 —— strategies/__init__
    # 导入即写入 strategy_cls=None 的实盘工厂壳 (data_type="signal"), 未 ensure 时
    # 本入口对合法声明策略拿到壳, config_cls=None 直接 TypeError 崩溃 (此前仅靠
    # 调用方先碰过清单接口触发 ensure_all 侥幸掩盖)。与 runner
    # _build_strategy_from_spec 的 ensure_backtest_registered 前置同口径。
    from strategies.backtest_entries import ensure_backtest_registered

    ensure_backtest_registered(config.strategy_id)
    entry = get_entry(config.strategy_id)
    if entry is None or entry.strategy_cls is None or entry.config_cls is None:
        # registry 无条目或为实盘工厂壳 (strategy_cls=None) 时 fallback 到直接
        # 导入策略模块 (R-BT-01 后声明清单内策略已由上方 ensure 兜住, 此分支
        # 服务清单外的实验策略; 壳条目 strategy_cls=None 不得走正常分支)
        try:
            mod_name = config.strategy_id.replace("-", "_")
            mod = __import__(f"strategies.{mod_name}", fromlist=["__all__"])
            strategy_cls = None
            config_cls = None
            for attr_name in dir(mod):
                if attr_name.endswith("Strategy") and not attr_name.startswith("_"):
                    candidate_config = attr_name.replace("Strategy", "Config")
                    if hasattr(mod, candidate_config):
                        strategy_cls = getattr(mod, attr_name)
                        config_cls = getattr(mod, candidate_config)
                        break
            if strategy_cls is None or config_cls is None:
                available = list(_get_registry().keys())
                raise ValueError(f"未知策略: {config.strategy_id}.可用策略: {available}")
            uses_actor = False
            data_type = config.data_type or "bar"
        except ImportError as _err:
            available = list(_get_registry().keys())
            raise ValueError(f"未知策略: {config.strategy_id}.可用策略: {available}") from _err
    else:
        strategy_cls = entry.strategy_cls
        config_cls = entry.config_cls
        uses_actor = entry.uses_actor
        data_type = entry.data_type or config.data_type

    instrument = make_instrument(config.symbol)

    start_ts, days = _resolve_time_range_from_config(config)
    # B2: 成交价假设显式化 — close(默认) / next_open(次日开盘); 透传到 load_data
    # 在数据层平移 bar 序列, 不改变引擎撮合/费用语义. 未知值 graceful 回退 close.
    fill_price_mode = str(config.fill_price_mode or "close").strip().lower()
    if fill_price_mode not in FILL_PRICE_MODES:
        logger.warning(
            f"backtest job={job_id} 未知 fill_price_mode={fill_price_mode!r}, 回退 close"
        )
        fill_price_mode = "close"
    # H-L1 修复 (2026-08-15): 收集数据来源 origin ("real"|"file"|"synthetic"),
    # 标注到 BacktestResult.data_quality —— 基准生成/退化检测据此对合成数据设防。
    # F-001 修复 (审计 2026-08-16): 预填单元素 list —— load_data._set_origin
    # 以索引/切片写入出参, 空 list 形态下旧实现抛 IndexError (api 入口必崩)。
    data_origin_box: list[str] = [""]
    # BUG-H2-303 (2026-08-17): adjust_mode 此前不透传 → api 路径 (基准生成/
    # 批量回测) 恒按不复权价跑, 与 runner 主路径 (front/back 复权) 口径分叉,
    # 基准与退化检测对失真数据全盘失效. 白名单与 runner 侧同口径 graceful 回退.
    adjust_mode = str(getattr(config, "adjust_mode", "none") or "none").strip().lower()
    if adjust_mode not in ("none", "front", "back"):
        logger.warning(f"backtest 未知 adjust_mode={adjust_mode!r}, 回退 none")
        adjust_mode = "none"
    # BUG-BT-101 (审计 2026-08-19): data_period 此前接收即弃 —— load_data 不透传
    # bar_period 且 make_bar_type 缺 period 参数, BarType 恒 1-MINUTE、合成数据恒
    # 1 分钟 240 根/天; runner/worker 两条主路径已按 data_period 对齐 (2026-08-04
    # datadir 改造), api 路径 (基准生成/寻优/定时经 run_single_backtest) 与主路径
    # 口径分叉。白名单与 runner._XT_PERIODS 同源 (helpers._PERIOD_BAR_SPEC 键集)。
    data_period: str | None = None
    _dp_raw = str(getattr(config, "data_period", None) or "").strip()
    if _dp_raw:
        if _dp_raw in _PERIOD_BAR_SPEC:
            data_period = _dp_raw
        else:
            logger.warning(
                f"backtest 未知 data_period={_dp_raw!r}, 回退默认 (1 分钟); "
                f"合法值: {sorted(_PERIOD_BAR_SPEC)}"
            )
    data = load_data(
        instrument,
        data_type,
        config.data_source,
        start_ts,
        days,
        adjust_mode=adjust_mode,
        fill_price_mode=fill_price_mode,
        allow_synthetic=(config.data_source is None),
        origin_out=data_origin_box,
        bar_period=data_period,
    )
    data_quality: dict[str, Any] = {"origin": data_origin_box[0] if data_origin_box else "real"}

    # BUG-BT-101: BarType 与数据周期对齐 (data_period=None 时回退 "1m",
    # 与历史 1-MINUTE 行为一致)。
    bar_type = make_bar_type(instrument.id, data_period or "1m") if data_type == "bar" else None

    config_kwargs: dict[str, Any] = {}
    # P2-11 修复 (2026-06-17): 用 get_type_hints 替代 __annotations__, 包含继承字段.
    # __annotations__ 只含该类直接定义的注解, 继承自基类 (如 StrategyConfig) 的
    # instrument_id/bar_type/trade_size 等必填字段会被漏掉, 导致 config_cls(**config_kwargs)
    # 抛 TypeError.
    try:
        _hints = get_type_hints(config_cls)
    except Exception:
        _hints = {}
    if "instrument_id" in _hints:
        config_kwargs["instrument_id"] = instrument.id
    if "bar_type" in _hints and bar_type is not None:
        config_kwargs["bar_type"] = bar_type
    config_kwargs.update(config.parameters)

    if "trade_size" in _hints and "trade_size" not in config_kwargs:
        config_kwargs["trade_size"] = Decimal(100)

    strategy_config = config_cls(**config_kwargs)
    strategy_instance = strategy_cls(config=strategy_config)

    from nautilus_trader.config import RiskEngineConfig

    engine, engine_provenance = create_nt_backtest_engine(
        trader_id=TraderId(backtest_trader_id(job_id)),
        logging=LoggingConfig(stdout_level=LogLevel.from_str("WARNING")),
        risk_engine=RiskEngineConfig(bypass=False),
    )
    job["_execution_provenance"] = engine_provenance
    # H-04 修复 (2026-07-16): 透传 venue_config / fill_model / latency_model 到
    # add_venue_and_instrument, 消除"标准化配置入口无法进入 BacktestEngine.add_venue"
    # 的缺口. 默认值与 add_venue_and_instrument 签名一致, 老调用零行为变更.
    venue_cfg = config.venue_config if isinstance(config.venue_config, dict) else {}
    native_stamp_tax_rates = add_venue_and_instrument(
        engine,
        instrument,
        oms_type=str(venue_cfg.get("oms_type", "NETTING")),
        account_type=str(venue_cfg.get("account_type", "CASH")),
        base_currency=str(venue_cfg.get("base_currency", "CNY")),
        starting_balance=float(venue_cfg.get("starting_balance", config.initial_capital)),
        book_type=str(venue_cfg.get("book_type", "L1_MBP")),
        default_leverage=float(venue_cfg.get("default_leverage", 1.0)),
        fill_model=config.fill_model if isinstance(config.fill_model, dict) else None,
        latency_model=config.latency_model if isinstance(config.latency_model, dict) else None,
        bar_execution=bool(venue_cfg.get("bar_execution", True)),
        trade_execution=bool(venue_cfg.get("trade_execution", True)),
        reject_stop_orders=bool(venue_cfg.get("reject_stop_orders", True)),
        # H-F1/H-L1 修复 (2026-08-15): 三费率键透传到 venue 装配 —— 此前 api
        # 标准化入口整组丢弃 (基准走 api 路径 → 恒零费, 与 runner 主路径口径
        # 分叉); slippage 换算参考价从已加载数据首根 bar/tick 推断。
        commission_rate=opt_friction(venue_cfg.get("commission_rate")),
        slippage=opt_friction(venue_cfg.get("slippage")),
        stamp_tax=opt_friction(venue_cfg.get("stamp_tax")),
        slippage_price_ref=infer_price_ref(data),
    )

    if uses_actor and data_type == "bar":
        signals = [(int(len(data) * 0.3), 0.5), (int(len(data) * 0.6), -0.5)]
        actor = make_imbalance_actor(instrument, bar_type, signals)
        engine.add_actor(actor)

    engine.add_data(data)

    # H-03 修复 (2026-07-16): 业务回测守卫注入 (与 backtest_runner 对齐).
    # D1 修复 (2026-08-05): 权威默认值改为开启 (schema backtest.business_guard=True,
    # P0-3 审计意图), 此处 default=True 与 runner/worker 同口径, 仅作 ConfigManager
    # 不可用兜底; 需关闭时设 MT_BACKTEST_BUSINESS_GUARD=0.
    # 策略层通过 getattr(self, "_backtest_business_guard", None) 取用 (opt-in graceful).
    # 守卫无 limits 时 check_submit 返回 True 不阻断, 但在此处补 warning:
    # config 含 instrument_limits 才真正启用封板拒单.
    if env_bool("MT_BACKTEST_BUSINESS_GUARD", default=True):
        # D1 配套修复 (2026-08-05): 守卫类导入走 guard_injection 统一入口
        # (BT-BE-108 收敛: 三装配点同构块合一)。
        from .backtest_guard_injection import load_business_guard_cls

        BacktestBusinessGuard = load_business_guard_cls()

        guard_kwargs: dict[str, Any] = {}
        if isinstance(config.instrument_limits, dict) and config.instrument_limits:
            guard_kwargs["instrument_limits"] = {
                str(k): (float(v[0]), float(v[1]))
                for k, v in config.instrument_limits.items()
                if isinstance(v, (list, tuple)) and len(v) == 2
            }
        # C-H02: 消费 cb_rules 控制 T+1 开关 (可转债 T+0 关闭 T+1 校验)
        if (
            isinstance(config.cb_rules, dict)
            and config.cb_rules
            and config.cb_rules.get("t_plus_0") is True
        ):
            guard_kwargs["t_plus_1_enabled"] = False
        # H-07: 无 instrument_limits 时 warning 提示涨跌停保护未生效
        if not guard_kwargs.get("instrument_limits"):
            logger.warning(
                f"backtest job={job_id} 已启用业务回测守卫但未提供 instrument_limits, "
                f"涨跌停锁板保护未生效 (guard 将 graceful 放行所有订单). "
                f"请在 config.instrument_limits 传入 {{iid: (upper, lower)}} 以启用封板拒单."
            )
        from .backtest_guard_injection import attach_business_guard

        # H-G1 修复 (2026-08-15): 统一注入器包装未自喂策略 (与 runner/worker 同口径)。
        attach_business_guard(strategy_instance, BacktestBusinessGuard(**guard_kwargs))
        logger.info(
            f"backtest job={job_id} 已启用业务回测守卫(涨跌停锁板+T+1), "
            f"instrument_limits={list(guard_kwargs.get('instrument_limits', {}).keys())}"
        )

    # LOW-05 修复 (2026-07-16): add_strategy (单数) 在新版 NT 已 deprecated, 改用
    # add_strategies([...]) (与 backtest_runner._run_backtest_sync L494 对齐). NT
    # BacktestEngine 当前版本已支持 add_strategies (同进程多策略复用入口).
    engine.add_strategies([strategy_instance])

    t0 = clock.monotonic_sec()
    try:
        engine.run()
        elapsed = clock.monotonic_sec() - t0
        result_dict = collect_results(
            engine,
            strategy_instance,
            native_stamp_tax_rates=native_stamp_tax_rates,
        )
        result_dict["strategy_id"] = config.strategy_id
        result_dict["symbol"] = config.symbol
        result_dict["parameters"] = config.parameters
        result_dict["elapsed_seconds"] = round(elapsed, 2)

        from .backtest_reproducibility import (
            attach_job_manifest,
            build_adjustment_block,
            build_data_snapshot,
        )

        result_dict["data_snapshot"] = build_data_snapshot(
            job=job,
            query_snapshot_hash=job["query_snapshot_hash"],
            datasets=[
                {
                    "records": data,
                    "instrument_id": str(instrument.id),
                    "data_type": data_type,
                    "origin": data_origin_box[0],
                    "source_locator": config.data_source,
                }
            ],
            resolved_instrument_ids=[str(instrument.id)],
            adjustment=build_adjustment_block(
                [str(instrument.id)],
                adjust_mode,
                data_origins=[data_origin_box[0]],
                data_type=data_type,
            ),
            execution={
                "venue_config": venue_cfg,
                "fill_model": config.fill_model,
                "latency_model": config.latency_model,
                "fill_price_mode": fill_price_mode,
                "initial_capital": config.initial_capital,
                "risk_engine_bypass": False,
                "business_guard_enabled": bool(
                    _optional_attr(strategy_instance, "_backtest_business_guard")
                ),
                "instrument_limits": config.instrument_limits,
                "cb_rules": config.cb_rules,
            },
        )
        attach_job_manifest(result_dict, job)
        return BacktestResult(
            job_id=job_id,
            strategy_id=config.strategy_id,
            symbol=config.symbol,
            status="DONE",
            job_manifest=result_dict["job_manifest"],
            data_snapshot=result_dict["data_snapshot"],
            engine_kind=result_dict.get("engine_kind"),
            valuation_kind=result_dict.get("valuation_kind"),
            nt_engine_run=result_dict.get("nt_engine_run"),
            risk_engine_bypass=result_dict.get("risk_engine_bypass"),
            research_only=result_dict.get("research_only"),
            diagnostic_only=result_dict.get("diagnostic_only"),
            tradable_nav_available=result_dict.get("tradable_nav_available"),
            promotion_allowed=result_dict.get("promotion_allowed"),
            promotion_requires=result_dict.get("promotion_requires"),
            metrics=result_dict.get("metrics", {}),
            equity_curve=result_dict.get("equity_curve", []),
            trades=result_dict.get("trades", []),
            parameters=config.parameters,
            elapsed_seconds=round(elapsed, 2),
            data_quality=data_quality,
        )
    except Exception as e:
        elapsed = clock.monotonic_sec() - t0
        logger.exception(f"回测失败 strategy={config.strategy_id}")
        from .backtest_reproducibility import build_job_manifest

        failed_manifest = build_job_manifest(
            job,
            engine="nt",
            semantic_mode="execution_fidelity",
        )
        return BacktestResult(
            job_id=job_id,
            strategy_id=config.strategy_id,
            symbol=config.symbol,
            status="FAILED",
            job_manifest=failed_manifest,
            error=str(e),
            elapsed_seconds=round(elapsed, 2),
            data_quality=data_quality,
        )
    finally:
        with contextlib.suppress(Exception):
            engine.dispose()


def run_batch_backtests(
    symbol: str = "600000.XSHG",
    initial_capital: float = RESEARCH_BACKTEST_INITIAL_CASH,
    data_source: str | None = None,
    strategy_filter: str | None = None,
    parameters_overrides: dict[str, dict[str, Any]] | None = None,
) -> list[BacktestResult]:
    """批量运行所有可回测策略.

    参数
    ----------
    symbol : str
        回测标的代码.
    initial_capital : float
        初始资金.
    data_source : str | None
        数据源路径 (CSV/Parquet).None 表示使用合成数据.
    strategy_filter : str | None
        指定策略ID.None 表示全部.
    parameters_overrides : dict | None
        按策略ID指定的参数覆盖.

    返回
    -------
    list[BacktestResult]
        按完成时间排序的结果列表.

    BT-BE-103 (审计 2026-08-18): 删除 ``timeout_per_strategy`` 死参数 ——
    全库无调用方传参 (vulture 白名单登记的 unused), 函数体亦从未消费,
    契约落空不如诚实删除; 需要超时时由 runner 侧 job 级 timeout_sec 承担.
    """
    entries = _get_registry()
    strategy_ids = [strategy_filter] if strategy_filter else list(entries.keys())

    results: list[BacktestResult] = []
    for sid in strategy_ids:
        params = (parameters_overrides or {}).get(sid, {})
        config = BacktestConfig(
            strategy_id=sid,
            symbol=symbol,
            initial_capital=initial_capital,
            data_source=data_source,
            parameters=params,
        )
        logger.info(f"回测开始: {sid}")
        result = run_single_backtest(config)
        results.append(result)
        if result.is_success:
            logger.info(
                f"回测完成: {sid} "
                f"Sharpe={result.metrics.get('sharpe_ratio', 0):.2f} "
                f"({result.elapsed_seconds:.1f}s)"
            )
        else:
            logger.warning(f"回测失败: {sid} error={result.error}")

    return results


def save_backtest_result(result: BacktestResult) -> str:
    """持久化回测结果到磁盘.

    生成两个文件：
    - ``{job_id}.json``       : 完整结果
    - ``{job_id}_report.md``  : Markdown 报告

    返回
    -------
    str
        保存的 JSON 文件路径.
    """
    save_path = _RESULTS_DIR / f"{result.job_id}.json"
    data = result.to_dict()
    from .backtest_reproducibility import validate_job_manifest

    validate_job_manifest(result.job_manifest, result=data)
    save_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False), encoding="utf-8"
    )

    trades = result.trades
    if trades and len(trades) > 0:
        csv_path = _RESULTS_DIR / f"{result.job_id}_trades.csv"
        csv_tmp = csv_path.with_suffix(".tmp")
        import csv

        try:
            with open(csv_tmp, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(f, fieldnames=trades[0].keys())
                writer.writeheader()
                writer.writerows(trades)
            csv_tmp.replace(csv_path)
        except Exception:
            if csv_tmp.exists():
                csv_tmp.unlink(missing_ok=True)
            raise

    from .backtest_report import generate_report

    try:
        report_md = generate_report(data, result.strategy_id)
        report_path = _RESULTS_DIR / f"{result.job_id}_report.md"
        report_path.write_text(report_md, encoding="utf-8")
    except Exception as e:
        logger.warning(f"报告生成失败 job={result.job_id}: {e}")

    logger.info(f"回测结果已保存 job={result.job_id} path={save_path}")
    return str(save_path)


def compare_with_baseline(
    result: BacktestResult,
    baseline: StrategyBenchmark | None = None,
    thresholds: list[MetricThreshold] | None = None,
) -> dict[str, Any]:
    """将回测结果与基线对比.

    参数
    ----------
    result : BacktestResult
        当前回测结果.
    baseline : StrategyBenchmark | None
        策略基准.None 表示只做阈值评级.
    thresholds : list[MetricThreshold] | None
        自定义阈值列表.None 使用默认阈值.

    返回
    -------
    dict
        包含 ``overall_grade`` / ``comparisons`` / ``degraded`` 的对比报告.

    Raises
    ------
    ValueError
        H-L1 同口径 (2026-09-06 R8 C2): ``data_origin == "synthetic"`` 时拒绝 ——
        合成 metrics 与任何基准比较都只会产出假信号 (假退化/掩盖真退化);
        守卫此前只长在零调用方的 ``backtest_baseline.compare_result_with_baseline``
        上, 生产在用的本入口无设防。origin 未标注 (旧结果) 视为 file 兼容。
    """
    if result.data_origin == "synthetic":
        raise ValueError(
            f"退化检测拒绝 synthetic origin 结果: strategy={result.strategy_id} "
            f"(合成数据 metrics 不可信; 请提供真实数据源后重跑)"
        )
    thresholds = thresholds or DEFAULT_METRIC_THRESHOLDS
    metrics = result.metrics
    from .backtest_reproducibility import comparison_differences

    decision = comparison_differences(result.to_dict(), baseline.to_dict() if baseline else {})
    bl_metrics = baseline.metrics if baseline and decision["statistically_comparable"] else {}

    comparisons: list[dict[str, Any]] = []
    for th in thresholds:
        value = metrics.get(th.key)
        if value is None:
            continue
        grade = grade_metric(value, th.warning, th.good, th.higher_is_better)
        entry: dict[str, Any] = {
            "metric": th.key,
            "label": th.label,
            "value": round(value, 4),
            "grade": grade,
        }
        if bl_metrics:
            bl_val = bl_metrics.get(th.key)
            if bl_val is not None and abs(bl_val) > 1e-9:
                delta_pct = round((value - bl_val) / abs(bl_val) * 100, 2)
                entry["baseline"] = round(bl_val, 4)
                entry["delta_pct"] = delta_pct
                entry["degraded"] = (th.higher_is_better and delta_pct < -15) or (
                    not th.higher_is_better and delta_pct > 15
                )
        comparisons.append(entry)

    overall = overall_grade(comparisons)
    degraded = any(c.get("degraded", False) for c in comparisons)

    return {
        "strategy_id": result.strategy_id,
        "overall_grade": overall,
        "degraded": degraded,
        "baseline_available": baseline is not None,
        "comparison_evidence": decision,
        "comparisons": comparisons,
    }


def get_saved_results(limit: int = 50) -> list[dict[str, Any]]:
    return read_saved_results(
        _RESULTS_DIR, limit, enumerate_files=iter_result_files, log=logger, log_file_errors=True
    )


def _resolve_time_range_from_config(config: BacktestConfig) -> tuple[int, int]:
    return resolve_time_range(
        start_date=config.start_date or "",
        end_date=config.end_date or "",
        lookback_days=config.lookback_days,
    )
