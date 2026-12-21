"""因子自动评估管线 —— 端到端自动化：生成 → 诊断 → 筛选 → 回测 → 报告 → 入库

工作流 (v2)
-----------
::

    1. 数据加载     Qlib bin → 行情面板 + forward returns
    2. 种群初始化   随机生成 N 个因子表达式
    3. 遗传演化     N 代迭代：评估 IC → 选择 → 交叉 → 变异
    4. 因子诊断     衰减分析 / IC_IR / 分层回测 / 稳定性
    5. 相关性分析   截面相关矩阵 / 冗余检测 / 增量 IC
    6. Top-K 筛选  综合评分取最优
    7. 回测验证     等权 / 行业中性 / 多成本敏感性
    8. 报告生成     Markdown 报告输出
    9. 注册入库     因子表达式 / 指标 / 快照写入 FactorStore

CLI
::

    python -m my_trader_pkg.research.factor_pipeline \\
        --provider-uri data/qlib_cn_day \\
        --train-start 2020-01-01 --train-end 2023-12-31 \\
        --backtest-start 2024-01-01 --backtest-end 2024-12-31 \\
        --signal-root data/alpha \\
        --db data/factor_store.db \\
        --top-k 10 \\
        --diagnose --correlate --rolling \\
        --industry-neutral --cost-scan \\
        --report-out data/reports/factor_report.md

设计要点
--------
- 所有步骤可独立运行、跳过
- ``progress_callback`` 支持异步进度通知
- 集成 ``factor_metrics`` / ``industry_neutral_optimizer`` / ``portfolio_simulator``
- 自动生成 Markdown 报告
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import shutil
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from my_trader_pkg.common.tz_utils import now_cn
from pathlib import Path
from tempfile import mkdtemp
from typing import Any, cast

import numpy as np
import pandas as pd
from my_trader_pkg.common.clock import clock

try:
    from ._qlib_patch import activate as _activate_qlib_patch

    _activate_qlib_patch()
except ImportError:
    logging.getLogger(__name__).debug("qlib patch 不可用, 按未打补丁运行", exc_info=True)

import contextlib

from .factor_expression import EvalContext, evaluate, inspect_expr
from .factor_generator import (
    EvolutionConfig,
    EvolutionResult,
    evolve,
)
from .factor_metrics import (
    CorrelationResult,
    FactorDiagnostics,
    compute_factor_correlation,
    diagnose_factor,
)
from .factor_store import FactorStore
from my_trader_pkg.common.logging_setup import ensure_basic_logging

logger = logging.getLogger(__name__)

ProgressCallback = Callable[[str, float, dict[str, Any] | None], None] | None


# ═══════════════════════════════════════════════════════════════════════════
# Pipeline config
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class PipelineConfig:
    provider_uri: str = "data/qlib_cn_day"
    train_start: str = "2020-01-01"
    train_end: str = "2023-12-31"
    backtest_start: str = "2024-01-01"
    backtest_end: str = "2024-12-31"
    market: str = "all"

    evolution: EvolutionConfig = field(default_factory=EvolutionConfig)

    top_k: int = 10
    min_ic: float = 0.02

    # N-055 修复 (2026-08-16): 研究链信号根目录与实盘 data/alpha 隔离.
    signal_root: str = "data/alpha_research"
    top_n_holdings: int = 30
    cost_bps: float = 5.0
    holding_days: int = 1

    db_path: str = "data/factor_store.db"
    snapshots_dir: str = "data/factor_snapshots"

    skip_evolve: bool = False
    skip_backtest: bool = False
    skip_store: bool = False

    diagnose: bool = False
    correlate: bool = False
    rolling: bool = False
    industry_neutral: bool = False
    cost_scan: bool = False
    report_out: str | None = None

    # 独立研究入口只产生证据，不具备正式晋级资格；正式任务必须由
    # Web/ResearchContext 绑定 manifest、quality 和 artifact receipt。
    manifest_ref: str | None = None
    artifact_ref: str | None = None

    candidate_expressions: list[str] = field(default_factory=list)
    rolling_window_years: int = 3
    rolling_step_years: int = 1
    cost_scan_values: list[float] = field(default_factory=lambda: [0.0, 3.0, 5.0, 8.0, 10.0, 15.0])

    progress_callback: ProgressCallback = None

    def validate(self: Any) -> None:
        self.evolution.validate()


# ═══════════════════════════════════════════════════════════════════════════
# Step 1: 数据加载
# ═══════════════════════════════════════════════════════════════════════════


def _load_qlib_data(
    provider_uri: str | Path,
    start: str,
    end: str,
    market: str = "all",
) -> tuple[EvalContext, pd.DataFrame]:
    import qlib
    from qlib.data import D

    qlib.init(provider_uri=str(Path(provider_uri).resolve()), region="cn")
    instruments = D.instruments(market=market)
    logger.info("Qlib 加载: instruments=%d, %s ~ %s", len(instruments), start, end)

    fields = ["$open", "$high", "$low", "$close", "$volume", "$vwap"]
    raw = D.features(instruments, fields, start_time=start, end_time=end, freq="day")

    data: EvalContext = {}
    for field_name, qlib_field in [
        ("open", "$open"),
        ("high", "$high"),
        ("low", "$low"),
        ("close", "$close"),
        ("volume", "$volume"),
        ("vwap", "$vwap"),
    ]:
        if qlib_field in raw.columns:
            panel = raw[qlib_field].unstack(level="instrument")
            panel.index = pd.to_datetime(panel.index)
            data[field_name] = panel.astype(np.float64)

    if "vwap" in data and "volume" in data:
        data["amount"] = data["volume"] * data["vwap"]
    else:
        data["amount"] = pd.DataFrame(index=data.get("close", pd.DataFrame()).index)

    if "close" in data:
        close = data["close"]
        forward_returns = close.shift(-2) / close.shift(-1) - 1.0
    else:
        raise RuntimeError("Qlib 数据缺少 close 字段")

    logger.info("数据就绪: %d 字段, close shape=%s", len(data), close.shape)
    return data, forward_returns


# ═══════════════════════════════════════════════════════════════════════════
# Step 2: 因子诊断（新增）
# ═══════════════════════════════════════════════════════════════════════════


def _diagnose_candidates(
    candidates: list[dict[str, Any]],
    data: EvalContext,
    close_panel: pd.DataFrame,
) -> list[FactorDiagnostics]:
    diagnostics = []
    for i, c in enumerate(candidates):
        expr = c.get("expression", "")
        if not expr:
            continue
        logger.info("[diagnose %d/%d] %s ...", i + 1, len(candidates), expr[:50])
        try:
            fv = evaluate(expr, data)
            fv = fv.replace([np.inf, -np.inf], np.nan)
            diag = diagnose_factor(expr, fv, close_panel)
            diagnostics.append(diag)
            logger.info(
                "  score=%.1f verdict=%s",
                diag.score,
                diag.verdict,
            )
        except Exception as exc:
            logger.warning("诊断失败 %s: %s", expr[:40], exc)
    diagnostics.sort(key=lambda d: d.score, reverse=True)
    return diagnostics


# ═══════════════════════════════════════════════════════════════════════════
# Step 2b: 相关性分析（新增）
# ═══════════════════════════════════════════════════════════════════════════


def _correlate_candidates(
    candidates: list[dict[str, Any]],
    data: EvalContext,
) -> CorrelationResult | None:
    if len(candidates) < 2:
        return None
    factor_panels: dict[str, pd.DataFrame] = {}
    for c in candidates[:30]:
        expr = c.get("expression", "")
        if not expr:
            continue
        try:
            fv = evaluate(expr, data)
            fv = fv.replace([np.inf, -np.inf], np.nan)
            factor_panels[expr] = fv
        except Exception:
            logger.debug("因子表达式求值失败跳过: %s", expr, exc_info=True)
    if len(factor_panels) < 2:
        return None
    result = compute_factor_correlation(factor_panels)
    logger.info(
        "相关性分析: %d 因子, %d 冗余组",
        len(result.expressions),
        len(result.redundant_groups),
    )
    for grp in result.redundant_groups:
        logger.info("  冗余组: %s", " ↔ ".join(e[:30] for e in grp))
    return result


# ═══════════════════════════════════════════════════════════════════════════
# Step 3: 回测验证
# ═══════════════════════════════════════════════════════════════════════════


def _backtest_single_factor(
    expression: str,
    data: EvalContext,
    forward_returns: pd.DataFrame,
    close_panel: pd.DataFrame,
    *,
    top_n: int = 30,
    cost_bps: float = 5.0,
    holding_days: int = 1,
    signal_root: str = "data/alpha_research",
    industry_neutral: bool = False,
) -> dict[str, Any]:
    from .portfolio_simulator import simulate_top_n
    from .signal_publisher import publish_predictions
    from my_trader_pkg.intel.lt.diagnostic_contract import diagnostic_fields

    fv = evaluate(expression, data)
    fv = fv.replace([np.inf, -np.inf], np.nan)

    model_id = "factor_" + hashlib.md5(expression.encode(), usedforsecurity=False).hexdigest()[:10]

    dates = sorted(fv.index)
    pred_rows = []
    for dt in dates:
        cross = fv.loc[dt].dropna()
        for col in cross.index:
            pred_rows.append((col, dt, cross[col]))
    if not pred_rows:
        return {
            "expression": expression,
            "model_id": model_id,
            "total_return": float("nan"),
            "sharpe": float("nan"),
            "max_drawdown": float("nan"),
            "error": "no valid factor values",
            **diagnostic_fields(),
        }

    idx = pd.MultiIndex.from_tuples(
        [(r[0], r[1]) for r in pred_rows], names=["instrument", "datetime"]
    )
    pred_series = pd.Series([r[2] for r in pred_rows], index=idx)

    # 暖机及中部全空日没有预测截面，只发布本次实际有效的日期。
    dates = sorted(pred_series.index.get_level_values("datetime").unique())
    # 每次调用独占目录，避免同表达式的历史空日信号混入本轮读取。
    root = Path(signal_root)
    root.mkdir(parents=True, exist_ok=True)
    tmp_root = Path(mkdtemp(prefix=f"{model_id}_", dir=root))
    # 信号只在本函数内写入并读回；目录不回收会被 _cost_scan_backtest 按成本档
    # 逐次放大，成功与异常路径都必须清理。发布与读取故障仍按 #8019/#8020 合同
    # 显式上抛（不落入下方仅吞组合模拟故障的 except）。
    try:
        # N-055 修复: 原实现对每个交易日把全量 pred_series 传入 publish
        # (其内部 xs 截取) → O(N^2) 扫描; 改为逐日切片后发布.
        for dt in dates:
            cross = pred_series.xs(dt, level="datetime")
            publish_predictions(
                cross,
                model_id=model_id,
                trade_date=dt,
                out_root=tmp_root,
            )

        from .portfolio_simulator import load_signals

        signals = load_signals(tmp_root, model_id)
        close_panel_bt = close_panel.loc[close_panel.index.intersection(fv.index)]

        try:
            if industry_neutral:
                from .industry_map import load_industry_map
                from .portfolio_simulator import simulate_industry_neutral_lp

                ind_map = load_industry_map("data/industry")
                result = simulate_industry_neutral_lp(
                    signals=signals,
                    close_panel=close_panel_bt,
                    industry_map=ind_map,
                    cost_bps=cost_bps,
                    holding_days=holding_days,
                )
            else:
                result = simulate_top_n(
                    signals=signals,
                    close_panel=close_panel_bt,
                    top_n=top_n,
                    cost_bps=cost_bps,
                    holding_days=holding_days,
                )
            return {
                "expression": expression,
                "model_id": model_id,
                "total_return": result.total_return,
                "annual_return": result.annual_return,
                "sharpe": result.sharpe,
                "max_drawdown": result.max_drawdown,
                "avg_turnover": result.avg_turnover,
                "n_days": result.n_days,
                "equity_curve": result.equity_curve.to_dict()
                if hasattr(result.equity_curve, "to_dict")
                else None,
                "weight_policy": "industry_neutral_lp" if industry_neutral else "top_n",
                **diagnostic_fields(),
            }
        except Exception as exc:
            return {
                "expression": expression,
                "model_id": model_id,
                "total_return": float("nan"),
                "sharpe": float("nan"),
                "max_drawdown": float("nan"),
                "error": str(exc)[:200],
                "weight_policy": "industry_neutral_lp" if industry_neutral else "top_n",
                **diagnostic_fields(),
            }
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)


def _cost_scan_backtest(
    expression: str,
    data: EvalContext,
    close_panel: pd.DataFrame,
    forward_returns: pd.DataFrame,
    *,
    top_n: int = 30,
    cost_values: list[float],
    signal_root: str = "data/alpha_research",
    holding_days: int = 1,
    industry_neutral: bool = False,
) -> list[dict[str, Any]]:
    results = []
    for cost in cost_values:
        # N-034a 修复: 原成本扫描丢失 holding_days/industry_neutral,
        # 测的是与主回测不同的策略.
        bt = _backtest_single_factor(
            expression,
            data,
            forward_returns,
            close_panel,
            top_n=top_n,
            cost_bps=cost,
            holding_days=holding_days,
            signal_root=signal_root,
            industry_neutral=industry_neutral,
        )
        bt["cost_bps"] = cost
        results.append(bt)
    return results


def backtest_top_candidates(
    candidates: list[dict[str, Any]],
    data: EvalContext,
    close_panel: pd.DataFrame,
    forward_returns: pd.DataFrame,
    *,
    top_n: int = 30,
    cost_bps: float = 5.0,
    holding_days: int = 1,
    signal_root: str = "data/alpha_research",
    industry_neutral: bool = False,
    cost_scan: bool = False,
    cost_scan_values: list[float] | None = None,
) -> list[dict[str, Any]]:
    results = []
    for i, c in enumerate(candidates):
        expr = c.get("expression", "")
        if not expr:
            continue
        logger.info(
            "[bt %d/%d] %s (neutral=%s) ...", i + 1, len(candidates), expr[:50], industry_neutral
        )

        if cost_scan and cost_scan_values:
            scanned = _cost_scan_backtest(
                expr,
                data,
                close_panel,
                forward_returns,
                top_n=top_n,
                cost_values=cost_scan_values,
                signal_root=signal_root,
                holding_days=holding_days,
                industry_neutral=industry_neutral,
            )
            for sc in scanned:
                sc.update(
                    {k: c.get(k) for k in ("ic", "rank_ic", "fitness", "node_count") if k in c}
                )
            results.extend(scanned)
        else:
            bt = _backtest_single_factor(
                expr,
                data,
                forward_returns,
                close_panel,
                top_n=top_n,
                cost_bps=cost_bps,
                holding_days=holding_days,
                signal_root=signal_root,
                industry_neutral=industry_neutral,
            )
            bt.update({k: c.get(k) for k in ("ic", "rank_ic", "fitness", "node_count") if k in c})
            results.append(bt)

    def _bt_sort_key(x: dict[str, Any]) -> tuple[float, float]:
        # RSHA-05: `or` 短路把 sharpe==0.0 (有效平值) 沉底、error 行的 nan 反而
        # truthy 保留 —— 改显式 None/NaN 判定.
        def _rank(key: str) -> float:
            v = x.get(key)
            if v is None or (isinstance(v, float) and v != v):
                return float("-inf")
            return float(v)

        return (_rank("sharpe"), _rank("total_return"))

    results.sort(key=_bt_sort_key, reverse=True)
    return results


# ═══════════════════════════════════════════════════════════════════════════
# Step 3b: 滚动窗口 OOS 回测（新增）
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class RollingWindowResult:
    expression: str
    window_start: str
    window_end: str
    ic: float
    rank_ic: float
    sharpe: float
    max_drawdown: float
    total_return: float


def _rolling_backtest(
    expression: str,
    provider_uri: str,
    full_start: str,
    full_end: str,
    market: str,
    *,
    window_years: int = 3,
    step_years: int = 1,
    top_n: int = 30,
    cost_bps: float = 5.0,
    signal_root: str = "data/alpha_research",
) -> list[RollingWindowResult]:
    full_start_dt = pd.Timestamp(full_start)
    full_end_dt = pd.Timestamp(full_end)

    window = pd.DateOffset(years=window_years)
    step = pd.DateOffset(years=step_years)

    current_start = full_start_dt
    results: list[RollingWindowResult] = []

    while True:
        train_end = current_start + window
        if train_end > full_end_dt:
            break
        # N-022 修复: 原 oos_start = train_end 边界日重叠 (该日因子已参与
        # 训练窗选择); +1 天消除选择污染.
        oos_start = train_end + pd.Timedelta(days=1)
        oos_end = min(oos_start + step, full_end_dt)
        if oos_end <= oos_start:
            break

        try:
            data, forward_returns = _load_qlib_data(
                provider_uri,
                str(current_start.date()),
                str(train_end.date()),
                market,
            )
            oos_data, oos_forward_returns = _load_qlib_data(
                provider_uri,
                str(oos_start.date()),
                str(oos_end.date()),
                market,
            )
            oos_close = oos_data.get("close", pd.DataFrame())

            fv = evaluate(expression, data)
            fv = fv.replace([np.inf, -np.inf], np.nan)

            # N-022 修复: 报告的 IC 原为训练窗(选择窗)内样本 IC, 与 OOS sharpe
            # 并列展示会系统性高估"滚动 OOS"可信度. 现在 fitness 直接在 OOS 窗
            # 数据上评估 (evaluate_fitness 内部求值因子值).
            from .factor_generator import evaluate_fitness as _eval_fit

            metrics = _eval_fit(
                __import__("my_trader_pkg.research.factor_expression", fromlist=["parse"]).parse(
                    expression
                ),
                oos_data,
                oos_forward_returns,
            )

            bt = _backtest_single_factor(
                expression,
                oos_data,
                forward_returns,
                oos_close,
                top_n=top_n,
                cost_bps=cost_bps,
                signal_root=signal_root,
            )

            results.append(
                RollingWindowResult(
                    expression=expression,
                    window_start=str(current_start.date()),
                    window_end=str(oos_end.date()),
                    ic=metrics.get("ic", float("nan")),
                    rank_ic=metrics.get("rank_ic", float("nan")),
                    sharpe=bt.get("sharpe", float("nan")),
                    max_drawdown=bt.get("max_drawdown", float("nan")),
                    total_return=bt.get("total_return", float("nan")),
                )
            )
            logger.info(
                "  rolling [%s ~ %s] ic=%+.4f sharpe=%.3f",
                current_start.date(),
                oos_end.date(),
                metrics.get("ic", float("nan")),
                bt.get("sharpe", float("nan")),
            )
        except Exception as exc:
            logger.warning("rolling 窗口 %s 失败: %s", current_start.date(), exc)

        current_start += step

    return results


# ═══════════════════════════════════════════════════════════════════════════
# Step 4: 入库
# ═══════════════════════════════════════════════════════════════════════════


def store_results(
    backtest_results: list[dict[str, Any]],
    store: FactorStore,
    *,
    source: str = "auto_gen",
    universe: str = "all",
) -> Any:
    registered = []
    for bt in backtest_results:
        try:
            fid = store.register_factor(
                expression=bt["expression"],
                display_name=bt.get("model_id", ""),
                source=source,
                status="candidate",
                description=f"NodeCount={bt.get('node_count', '?')} Depth={bt.get('depth', '?')}",
            )
            store.record_metrics(
                factor_id=fid,
                ic=bt.get("ic"),
                rank_ic=bt.get("rank_ic"),
                sharpe=bt.get("sharpe"),
                max_drawdown=bt.get("max_drawdown"),
                turnover=bt.get("avg_turnover"),
                universe=universe,
            )
            registered.append(fid)
            logger.info(
                "入库: %s → %s (sharpe=%.3f)",
                fid,
                bt["expression"][:50],
                bt.get("sharpe", float("nan")),
            )
        except Exception as exc:
            logger.warning("入库失败 %s: %s", bt.get("expression", "?")[:40], exc)
    return registered


# ═══════════════════════════════════════════════════════════════════════════
# Step 5: 报告生成（新增）
# ═══════════════════════════════════════════════════════════════════════════


def _generate_report(
    config: PipelineConfig,
    candidates: list[dict[str, Any]],
    backtest_results: list[dict[str, Any]],
    diagnostics: list[FactorDiagnostics] | None,
    correlation: CorrelationResult | None,
    rolling_results: dict[str, list[RollingWindowResult]] | None,
    total_elapsed: float,
) -> str:
    lines = [
        "# 因子研究流水线报告",
        "",
        f"_生成时间: {now_cn():%Y-%m-%d %H:%M:%S}_",
        f"_总耗时: {total_elapsed:.1f}s_",
        "",
        "## 配置",
        "",
        "| 参数 | 值 |",
        "|---|---|",
        f"| 训练区间 | {config.train_start} ~ {config.train_end} |",
        f"| 回测区间 | {config.backtest_start} ~ {config.backtest_end} |",
        f"| 种群大小 | {config.evolution.population_size} |",
        f"| 演化代数 | {config.evolution.generations} |",
        f"| Top-K | {config.top_k} |",
        f"| 持仓数 | {config.top_n_holdings} |",
        f"| 手续费 | {config.cost_bps} bps |",
        f"| 行业中性 | {'是' if config.industry_neutral else '否'} |",
        f"| 成本扫描 | {'是' if config.cost_scan else '否'} |",
        "",
        "## 候选因子",
        "",
        "| IC | Rank IC | Fitness | 表达式 |",
        "|---|---|---|---|",
    ]

    for c in candidates[: config.top_k]:
        lines.append(
            f"| {c.get('ic', '?'):+.4f} | {c.get('rank_ic', '?'):+.4f} | "
            f"{c.get('fitness', '?'):.4f} | `{c.get('expression', '')[:60]}` |"
        )
    lines.append("")

    if diagnostics:
        lines.extend(
            [
                "## 因子诊断",
                "",
                "| 表达式 | 评分 | 评价 |",
                "|---|---|---|",
            ]
        )
        for d in diagnostics[: config.top_k]:
            lines.append(f"| `{d.expression[:50]}` | {d.score:.1f} | {d.verdict} |")
        lines.append("")

    if correlation and correlation.redundant_groups:
        lines.extend(
            [
                "## 因子相关性",
                "",
                f"**{len(correlation.redundant_groups)} 个冗余组**",
                "",
            ]
        )
        for grp in correlation.redundant_groups:
            lines.append(f"- {' ↔ '.join(e[:30] for e in grp)}")
        lines.append("")

    if rolling_results:
        lines.extend(
            [
                "## 滚动窗口 OOS",
                "",
            ]
        )
        for expr, wins in list(rolling_results.items())[:5]:
            lines.append(f"### `{expr[:60]}`")
            lines.append("")
            lines.append("| 训练窗起点 ~ OOS 终点 | IC (OOS) | Sharpe | MDD |")
            lines.append("|---|---|---|---|")
            for w in wins[:10]:
                lines.append(
                    f"| {w.window_start} ~ {w.window_end} | "
                    f"{w.ic:+.4f} | {w.sharpe:.3f} | {w.max_drawdown:.2%} |"
                )
            lines.append("")

    lines.extend(
        [
            "## 回测结果",
            "",
            "| 表达式 | Sharpe | 总收益 | MDD | 换手 |",
            "|---|---|---|---|---|",
        ]
    )
    for bt in backtest_results[: min(config.top_k, len(backtest_results))]:
        lines.append(
            f"| `{bt.get('expression', '')[:50]}` | {bt.get('sharpe', '?'):.3f} | "
            f"{bt.get('total_return', '?'):+.2%} | {bt.get('max_drawdown', '?'):.2%} | "
            f"{bt.get('avg_turnover', '?'):.3f} |"
        )
    lines.append("")

    if config.cost_scan:
        lines.extend(
            [
                "## 成本敏感性",
                "",
                "略（请查看 JSON 输出中的 `cost_scan` 字段）",
                "",
            ]
        )

    lines.extend(
        [
            "## 解读参考",
            "",
            "- 夏普 > 1.0 可生产；> 0.5 有信息含量",
            "- 最大回撤 > 30% 难以承受",
            "- 平均换手 > 50% 暗示信号更新过快",
            "- IC_IR > 0.5 优于纯 IC",
        ]
    )

    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════════
# Main pipeline (v2)
# ═══════════════════════════════════════════════════════════════════════════


@dataclass
class PipelineResult:
    config: PipelineConfig
    evolution_result: EvolutionResult | None
    candidates: list[dict[str, Any]]
    backtest_results: list[dict[str, Any]]
    registered_ids: list[str]
    diagnostics: list[FactorDiagnostics] | None
    correlation: CorrelationResult | None
    rolling_results: dict[str, list[RollingWindowResult]] | None
    report: str | None
    total_elapsed_s: float
    research_only: bool = True
    promotion_allowed: bool = False
    manifest_ref: str | None = None
    artifact_ref: str | None = None


def _notify(
    config: PipelineConfig, stage: str, progress: float, extra: dict[str, Any] | None = None
) -> None:
    if config.progress_callback:
        with contextlib.suppress(Exception):
            config.progress_callback(stage, progress, extra)


def run_pipeline(config: PipelineConfig) -> PipelineResult:
    config.validate()
    t0 = clock.wall_sec()

    diagnostics: list[FactorDiagnostics] | None = None
    correlation: CorrelationResult | None = None
    rolling_results: dict[str, list[RollingWindowResult]] | None = None

    _notify(config, "loading", 0.05)

    # ── 1. 数据加载 ──────────────────────────────────────────────────────
    logger.info("=== Step 1: 数据加载 ===")
    data, forward_returns = _load_qlib_data(
        config.provider_uri,
        config.train_start,
        config.train_end,
        config.market,
    )

    if not config.skip_backtest and "close" in data:
        # N-008 修复 (2026-08-16): 原 Step 3 用训练期 data 求因子信号却配回测期
        # close_panel, 日期交集为空 → simulate 抛"完全错配"被吞成 NaN error 行,
        # 回测验证在默认配置下结构性失效. 现在回测因子/收益都用回测期数据.
        bt_data, bt_forward_returns = _load_qlib_data(
            config.provider_uri,
            config.backtest_start,
            config.backtest_end,
            config.market,
        )
        close_panel = bt_data.get("close", pd.DataFrame())
        bt_factors_data, bt_fr = bt_data, bt_forward_returns
    else:
        close_panel = data.get("close", pd.DataFrame())
        bt_factors_data, bt_fr = data, forward_returns

    evolution_result = None

    _notify(config, "evolving", 0.10)

    # ── 2. 因子生成 / IC 评估 ────────────────────────────────────────────
    if config.skip_evolve and config.candidate_expressions:
        logger.info("=== Step 2: 候选因子 IC 评估 (跳过演化) ===")
        candidates = _evaluate_candidates_static(
            config.candidate_expressions,
            data,
            forward_returns,
        )
    elif not config.skip_evolve:
        logger.info("=== Step 2: 遗传演化 ===")
        evolution_result = evolve(
            data,
            forward_returns,
            config=config.evolution,
        )
        population = sorted(
            evolution_result.final_population,
            key=lambda x: x.fitness,
            reverse=True,
        )
        candidates = []
        for ind in population[: config.top_k]:
            info = inspect_expr(ind.tree)
            candidates.append(
                {
                    "expression": ind.expression,
                    "ic": ind.ic,
                    "rank_ic": ind.rank_ic,
                    "fitness": ind.fitness,
                    "node_count": info.node_count,
                    "depth": info.depth,
                    "variables": info.variables,
                    "functions": info.functions,
                }
            )
    else:
        logger.warning("没有候选因子（请提供 --candidate-expressions 或启用演化）")
        candidates = []

    logger.info("候选因子数: %d", len(candidates))
    for c in candidates[:10]:
        logger.info(
            "  ic=%+.4f  r_ic=%+.4f  fit=%.4f  expr=%s",
            c.get("ic", float("nan")),
            c.get("rank_ic", float("nan")),
            c.get("fitness", float("-inf")),
            c.get("expression", "")[:70],
        )

    _notify(config, "diagnosing", 0.30)

    # ── 2b. 因子诊断（可选） ─────────────────────────────────────────────
    if config.diagnose and candidates:
        logger.info("=== Step 2b: 因子诊断 (%d 个候选) ===", len(candidates))
        # RSHA-01 (anchor-wave3): 诊断因子值取自训练期 data, close_panel 必须同为
        # 训练期 (N-008 只修了回测面, 诊断面错配回测期 close → 日期交集为空,
        # decay/quantile/IC 类诊断结构性全 NaN 无警告).
        diagnostics = _diagnose_candidates(candidates, data, data.get("close", pd.DataFrame()))

    # ── 2c. 相关性分析（可选） ────────────────────────────────────────────
    if config.correlate and candidates:
        logger.info("=== Step 2c: 相关性分析 ===")
        correlation = _correlate_candidates(candidates, data)

    _notify(config, "backtesting", 0.50)

    # ── 3. 回测验证 ──────────────────────────────────────────────────────
    backtest_results: list[dict[str, Any]] = []
    if not config.skip_backtest and candidates:
        logger.info("=== Step 3: 回测验证 (%d 个候选) ===", len(candidates))
        # N-023 修复 (2026-08-16): 回测验证只测正向 top-N (nlargest),
        # abs(IC) 筛选会放行反向(负 IC)因子 → 回测必惨败被误杀. 筛选改用
        # 正 IC (反向因子走单独的翻转流程, 见 LONG_TERM_GAP_EXECUTION_BACKLOG).
        valid = []
        n_negative_skipped = 0
        for c in candidates:
            ic = c.get("ic", 0.0) or 0.0
            if np.isnan(ic):
                continue
            if ic < 0:
                n_negative_skipped += 1
                continue
            if ic >= config.min_ic:
                valid.append(c)
        if n_negative_skipped:
            logger.info(
                "IC 筛选: 跳过 %d 个负 IC 因子 (top-N 长仓回测无法验证反向因子)",
                n_negative_skipped,
            )
        logger.info("IC 筛选后: %d/%d (min_ic=%.3f)", len(valid), len(candidates), config.min_ic)

        backtest_results = backtest_top_candidates(
            valid[: config.top_k],
            bt_factors_data,
            close_panel,
            bt_fr,
            top_n=config.top_n_holdings,
            cost_bps=config.cost_bps,
            holding_days=config.holding_days,
            signal_root=config.signal_root,
            industry_neutral=config.industry_neutral,
            cost_scan=config.cost_scan,
            cost_scan_values=config.cost_scan_values if config.cost_scan else None,
        )

    # ── 3b. 滚动窗口 OOS（可选） ──────────────────────────────────────────
    if config.rolling and candidates:
        logger.info("=== Step 3b: 滚动窗口 OOS ===")
        rolling_results = {}
        top_exprs = [c.get("expression", "") for c in candidates[: min(5, len(candidates))]]
        for expr in top_exprs:
            if not expr:
                continue
            try:
                rolling_results[expr] = _rolling_backtest(
                    expr,
                    config.provider_uri,
                    config.train_start,
                    config.backtest_end,
                    config.market,
                    window_years=config.rolling_window_years,
                    step_years=config.rolling_step_years,
                    top_n=config.top_n_holdings,
                    cost_bps=config.cost_bps,
                    signal_root=config.signal_root,
                )
            except Exception as exc:
                logger.warning("rolling 失败 %s: %s", expr[:40], exc)

    _notify(config, "storing", 0.80)

    # ── 4. 入库 ──────────────────────────────────────────────────────────
    registered_ids: list[str] = []
    if not config.skip_store and backtest_results:
        logger.info("=== Step 4: 入库 ===")
        store = FactorStore(config.db_path)
        registered_ids = store_results(backtest_results, store)
        if evolution_result is not None:
            store.record_evolution_run(
                config={
                    "pop_size": config.evolution.population_size,
                    "generations": config.evolution.generations,
                    "max_depth": config.evolution.max_tree_depth,
                },
                best_expression=evolution_result.best_individual.expression,
                best_ic=evolution_result.best_individual.ic,
                best_rank_ic=evolution_result.best_individual.rank_ic,
                best_fitness=evolution_result.best_individual.fitness,
                n_generations=len(evolution_result.history),
                elapsed_s=evolution_result.total_elapsed_s,
            )
        store.close()

    _notify(config, "reporting", 0.90)

    # ── 5. 报告生成（新增） ───────────────────────────────────────────────
    total_elapsed = clock.wall_sec() - t0
    report_str: str | None = None
    if config.report_out:
        logger.info("=== Step 5: 报告生成 ===")
        report_str = _generate_report(
            config,
            candidates,
            backtest_results,
            diagnostics,
            correlation,
            rolling_results,
            total_elapsed,
        )
        report_path = Path(config.report_out)
        report_path.parent.mkdir(parents=True, exist_ok=True)
        report_path.write_text(report_str, encoding="utf-8")
        logger.info("报告 → %s", report_path)

    _notify(config, "done", 1.0)

    logger.info("=== Pipeline 完成 (%.1fs) ===", total_elapsed)
    logger.info(
        "候选: %d / 回测: %d / 入库: %d %s",
        len(candidates),
        len(backtest_results),
        len(registered_ids),
        f"/ 诊断: {len(diagnostics)}" if diagnostics else "",
    )

    return PipelineResult(
        config=config,
        evolution_result=evolution_result,
        candidates=candidates,
        backtest_results=backtest_results,
        registered_ids=registered_ids,
        diagnostics=diagnostics,
        correlation=correlation,
        rolling_results=rolling_results,
        report=report_str,
        total_elapsed_s=total_elapsed,
        research_only=True,
        promotion_allowed=False,
        manifest_ref=config.manifest_ref,
        artifact_ref=config.artifact_ref,
    )


def _evaluate_candidates_static(
    expressions: list[str],
    data: EvalContext,
    forward_returns: pd.DataFrame,
) -> list[dict[str, Any]]:
    from .factor_expression import parse
    from .factor_generator import evaluate_fitness

    results = []
    for expr in expressions:
        try:
            tree = parse(expr)
        except Exception as exc:
            results.append(
                {
                    "expression": expr,
                    "ic": float("nan"),
                    "error": str(exc),
                    "fitness": float("-inf"),
                }
            )
            continue
        metrics = evaluate_fitness(tree, data, forward_returns)
        info = inspect_expr(tree)
        results.append(
            {
                "expression": expr,
                "ic": metrics["ic"],
                "rank_ic": metrics["rank_ic"],
                "fitness": metrics["fitness"],
                "node_count": info.node_count,
                "depth": info.depth,
                "variables": info.variables,
                "functions": info.functions,
            }
        )
    results.sort(
        key=lambda x: cast(float, x.get("fitness", float("-inf")) or float("-inf")),
        reverse=True,
    )
    return results


# ═══════════════════════════════════════════════════════════════════════════
# CLI
# ═══════════════════════════════════════════════════════════════════════════


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser("factor_pipeline")
    p.add_argument("--provider-uri", default="data/qlib_cn_day")
    p.add_argument("--train-start", default="2020-01-01")
    p.add_argument("--train-end", default="2023-12-31")
    p.add_argument("--backtest-start", default="2024-01-01")
    p.add_argument("--backtest-end", default="2024-12-31")
    p.add_argument("--market", default="all")
    p.add_argument("--pop-size", type=int, default=100)
    p.add_argument("--gens", type=int, default=20)
    p.add_argument("--max-depth", type=int, default=7)
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--top-k", type=int, default=10)
    p.add_argument("--min-ic", type=float, default=0.02)
    p.add_argument(
        # 债-38 (2026-09-14): CLI 默认写进实盘消费根 data/alpha —— N-055 已把
        # 函数级默认改 data/alpha_research, CLI 漏改(研究链信号混入生产信号根)。
        "--signal-root",
        default="data/alpha_research",
    )
    p.add_argument("--db", default="data/factor_store.db")
    p.add_argument("--skip-evolve", action="store_true")
    p.add_argument(
        "--candidate-expressions",
        type=str,
        nargs="*",
        default=[],
        help="跳过演化时的手动候选表达式列表",
    )
    p.add_argument("--skip-backtest", action="store_true")
    p.add_argument("--skip-store", action="store_true")
    p.add_argument("--output", type=Path, default=None)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--diagnose", action="store_true", help="运行因子诊断（衰减+分层+稳定性）")
    p.add_argument("--correlate", action="store_true", help="运行因子相关性分析")
    p.add_argument("--rolling", action="store_true", help="运行滚动窗口 OOS 回测")
    p.add_argument("--industry-neutral", action="store_true", help="启用行业中性化回测")
    p.add_argument("--cost-scan", action="store_true", help="运行成本敏感性扫描")
    p.add_argument("--report-out", type=str, default=None, help="Markdown 报告输出路径")
    p.add_argument("--rolling-window-years", type=int, default=3)
    p.add_argument("--holding-days", type=int, default=1)
    return p.parse_args()


def main() -> int:
    ensure_basic_logging(
        level=logging.INFO, fmt="%(asctime)s [%(levelname)s] %(message)s", datefmt=None
    )
    args = _parse_args()

    config = PipelineConfig(
        provider_uri=args.provider_uri,
        train_start=args.train_start,
        train_end=args.train_end,
        backtest_start=args.backtest_start,
        backtest_end=args.backtest_end,
        market=args.market,
        evolution=EvolutionConfig(
            population_size=args.pop_size,
            generations=args.gens,
            max_tree_depth=args.max_depth,
            parallel_workers=args.workers,
            seed=args.seed,
        ),
        top_k=args.top_k,
        min_ic=args.min_ic,
        signal_root=args.signal_root,
        db_path=args.db,
        holding_days=args.holding_days,
        skip_evolve=args.skip_evolve,
        skip_backtest=args.skip_backtest,
        skip_store=args.skip_store,
        candidate_expressions=args.candidate_expressions,
        diagnose=args.diagnose,
        correlate=args.correlate,
        rolling=args.rolling,
        industry_neutral=args.industry_neutral,
        cost_scan=args.cost_scan,
        report_out=args.report_out,
        rolling_window_years=args.rolling_window_years,
    )

    result = run_pipeline(config)

    output = {
        "candidates": result.candidates[:20],
        "backtest_results": [
            {k: v for k, v in bt.items() if k != "equity_curve"}
            for bt in result.backtest_results[:20]
        ],
        "registered_ids": result.registered_ids,
        "diagnostics": [
            {
                "expression": d.expression,
                "score": d.score,
                "verdict": d.verdict,
            }
            for d in (result.diagnostics or [])
        ][:20],
        "correlation": {
            "n_factors": len(result.correlation.expressions) if result.correlation else 0,
            "redundant_groups": result.correlation.redundant_groups if result.correlation else [],
        },
        "rolling": (
            {
                expr: [
                    {
                        "window": w.window_start + " ~ " + w.window_end,
                        "ic": w.ic,
                        "sharpe": w.sharpe,
                    }
                    for w in wins
                ]
                for expr, wins in (result.rolling_results or {}).items()
            }
        ),
        "total_elapsed_s": result.total_elapsed_s,
        "config": {
            k: v
            for k, v in result.config.__dict__.items()
            if k not in ("evolution", "progress_callback")
        },
    }
    print(json.dumps(output, ensure_ascii=False, indent=2, default=str, allow_nan=False))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(
            json.dumps(output, ensure_ascii=False, indent=2, default=str, allow_nan=False),
            encoding="utf-8",
        )
    return 0


__all__ = [
    "PipelineConfig",
    "PipelineResult",
    "RollingWindowResult",
    "_load_qlib_data",
    "_rolling_backtest",
    "backtest_top_candidates",
    "run_pipeline",
    "store_results",
]

if __name__ == "__main__":
    raise SystemExit(main())
