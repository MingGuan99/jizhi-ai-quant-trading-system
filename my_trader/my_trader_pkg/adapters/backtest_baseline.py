"""回测基线管理模块.

职责：
1. 保存/加载策略性能基准（``StrategyBenchmark``）
2. 与当前回测结果对比并检测退化
3. 一键生成所有已注册策略的基准
4. 导出基线汇总表（CSV / Markdown）

用法::

    python -m my_trader_pkg.adapters.backtest_baseline generate  # 生成所有策略基准
    python -m my_trader_pkg.adapters.backtest_baseline summary   # 打印基线汇总表
"""

from __future__ import annotations

import json
import logging
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .backtest_config import (
    DEFAULT_METRIC_THRESHOLDS,
    RESEARCH_BACKTEST_INITIAL_CASH,
    BacktestConfig,
    BacktestResult,
    StrategyBenchmark,
)

logger = logging.getLogger(__name__)

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
_BASELINES_DIR = _PROJECT_ROOT / "data" / "backtest_baselines"

# SED-BT-501 (2026-08-19): 移除模块导入期 mkdir 副作用（对照
# signal_reconciliation._ensure_data_dir 的惰性创建模式）—— 任何进程
# import 本模块不应触发目录创建；写入路径（save_baseline /
# export_summary_csv）改为写入前惰性创建。

# LOW-16: strategy_id 白名单校验，防止路径穿越（如 ../../etc/passwd）
_STRATEGY_ID_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")


def _validate_strategy_id(strategy_id: str) -> None:
    """校验 strategy_id 仅含安全字符，防止路径穿越."""
    if not _STRATEGY_ID_RE.match(strategy_id):
        raise ValueError(f"Invalid strategy_id: {strategy_id!r}")


# MED-15: 从 DEFAULT_METRIC_THRESHOLDS 派生指标方向，避免硬编码
# higher_is_better=True 表示值越高越好；False 表示越低越好（如 max_drawdown_pct）
_METRIC_DIRECTION: dict[str, bool] = {t.key: t.higher_is_better for t in DEFAULT_METRIC_THRESHOLDS}


def save_baseline(benchmark: StrategyBenchmark) -> str:
    """保存策略性能基准到磁盘.

    参数
    ----------
    benchmark : StrategyBenchmark
        策略基准数据.

    返回
    -------
    str
        保存的文件路径.
    """
    from .backtest_reproducibility import validate_job_manifest

    validate_job_manifest(benchmark.job_manifest, result=benchmark.to_dict())
    # LOW-16: 校验 strategy_id 防止路径穿越
    _validate_strategy_id(benchmark.strategy_id)
    # SED-BT-501: 写入前惰性创建基线目录
    _BASELINES_DIR.mkdir(parents=True, exist_ok=True)
    path = _BASELINES_DIR / f"{benchmark.strategy_id}.json"
    # LOW-15: 覆盖前归档旧基线为 {strategy_id}.{timestamp}.json，便于回滚
    if path.exists():
        archive_path = path.with_name(f"{path.stem}.{int(time.time())}.json")
        path.rename(archive_path)
        logger.info(f"Archived previous baseline: {archive_path}")
    path_tmp = path.with_suffix(".tmp")
    path_tmp.write_text(
        json.dumps(benchmark.to_dict(), ensure_ascii=False, indent=2, allow_nan=False),
        encoding="utf-8",
    )
    path_tmp.replace(path)
    logger.info(f"基准已保存 strategy={benchmark.strategy_id} path={path}")
    return str(path)


def save_baseline_from_result(result: BacktestResult, *, allow_synthetic: bool = False) -> str:
    """从回测结果保存基准.

    参数
    ----------
    result : BacktestResult
        回测结果.
    allow_synthetic : bool
        H-L1 同口径 (2026-09-06 R8 C2): 显式允许合成数据入库 (仅算法 sanity
        check 场景); 合成数据 metrics 不可信, 默认拒绝 —— 守卫此前只长在
        ``generate_all_baselines`` 上, 本入口 (scripts/batch_backtest
        ``--save-baselines``) 可把合成 metrics 写成退化检测基准。

    返回
    -------
    str
        保存的文件路径.
    """
    if result.data_origin == "synthetic" and not allow_synthetic:
        raise ValueError(
            f"基准入库拒绝 synthetic origin 结果: strategy={result.strategy_id} "
            f"(合成数据 metrics 不可信, 不得作为退化检测基准); 如确需 (算法 "
            f"sanity check) 请显式传 allow_synthetic=True"
        )
    benchmark = StrategyBenchmark(
        strategy_id=result.strategy_id,
        symbol=result.symbol,
        metrics=result.metrics,
        parameters=result.parameters,
        job_manifest=result.job_manifest,
        data_snapshot=result.data_snapshot,
        risk_metadata={
            k: getattr(result, k)
            for k in (
                "engine_kind",
                "valuation_kind",
                "nt_engine_run",
                "risk_engine_bypass",
                "research_only",
                "diagnostic_only",
                "tradable_nav_available",
                "promotion_allowed",
                "promotion_requires",
            )
        },
    )
    return save_baseline(benchmark)


def load_baseline(strategy_id: str) -> StrategyBenchmark | None:
    """加载策略性能基准.

    参数
    ----------
    strategy_id : str
        策略标识符.

    返回
    -------
    StrategyBenchmark | None
        策略基准，不存在时返回 None.
    """
    # LOW-16: 校验 strategy_id 防止路径穿越
    _validate_strategy_id(strategy_id)
    path = _BASELINES_DIR / f"{strategy_id}.json"
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return StrategyBenchmark.from_dict(data)
    except Exception as e:
        logger.warning(f"基准加载失败 strategy={strategy_id} path={path}: {e}")
        return None


def load_all_baselines() -> dict[str, StrategyBenchmark]:
    """加载所有已保存的策略基准.

    返回
    -------
    dict[str, StrategyBenchmark]
        strategy_id → StrategyBenchmark 映射.
    """
    baselines: dict[str, StrategyBenchmark] = {}
    # BUG-H2-403 (2026-08-17): save 归档 ``{sid}.{ts}.json`` 与现行基准同目录,
    # 旧 glob 全量加载归档旧基准, 仅靠 sorted 顺序巧合让现行版最后覆盖 (ASCII
    # '.' < 数字, 归档恒排现行版之前). 显式跳过 ``{stem}.{10+位数字}.json`` 归档.
    for path in sorted(_BASELINES_DIR.glob("*.json")):
        if re.fullmatch(r".+\.\d{10,}\.json", path.name):
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
            bm = StrategyBenchmark.from_dict(data)
            baselines[bm.strategy_id] = bm
        except Exception as e:
            logger.warning(f"基准加载失败 path={path}: {e}")
    return baselines


def get_baseline_metrics(strategy_id: str) -> dict[str, float] | None:
    """获取策略基准指标（便捷方法）.

    参数
    ----------
    strategy_id : str
        策略标识符.

    返回
    -------
    dict[str, float] | None
    """
    baseline = load_baseline(strategy_id)
    return baseline.metrics if baseline else None


def generate_all_baselines(
    symbol: str = "600000.XSHG",
    initial_capital: float = RESEARCH_BACKTEST_INITIAL_CASH,
    data_source: str | None = None,
    force: bool = False,
    allow_synthetic: bool = False,
) -> list[StrategyBenchmark]:
    """生成所有已注册策略的基准.

    参数
    ----------
    symbol : str
        回测标的代码.
    initial_capital : float
        初始资金.
    data_source : str | None
        数据源路径.
    force : bool
        True 时覆盖已有基准.
    allow_synthetic : bool
        H-L1 (2026-08-15): 显式允许合成数据入库 (仅算法 sanity check 场景;
        合成数据 metrics 不可信, 默认拒绝).

    返回
    -------
    list[StrategyBenchmark]
        生成的所有基准.
    """
    from strategies.registry import get_backtestable_entries

    from .backtest_api import run_single_backtest

    entries = get_backtestable_entries()
    benchmarks: list[StrategyBenchmark] = []
    skipped: list[str] = []

    for strategy_id in sorted(entries.keys()):
        existing = load_baseline(strategy_id)
        if existing and not force:
            skipped.append(strategy_id)
            benchmarks.append(existing)
            logger.info(f"基准已存在 strategy={strategy_id}，跳过")
            continue

        config = BacktestConfig(
            strategy_id=strategy_id,
            symbol=symbol,
            initial_capital=initial_capital,
            data_source=data_source,
        )
        logger.info(f"生成基准: {strategy_id} ...")
        result = run_single_backtest(config)

        # H-L1 修复 (2026-08-15): 合成数据基准不入库 —— api 路径 data_source=None
        # 静默回退合成数据时 metrics 不可信, 退化检测对失真基准全盘失效。
        # origin 未标注 (旧调用方) 视为 file 兼容; 显式拒绝仅针对 synthetic。
        if result.is_success and result.data_origin == "synthetic" and not allow_synthetic:
            logger.error(
                f"基准生成被拒绝: {strategy_id} 数据来源为 synthetic (合成数据 "
                f"metrics 不可信, 不得作为退化检测基准); 如确需 (算法 sanity "
                f"check) 请显式传 allow_synthetic=True"
            )
            continue

        if result.is_success:
            benchmark = StrategyBenchmark(
                strategy_id=result.strategy_id,
                symbol=result.symbol,
                metrics=result.metrics,
                parameters=result.parameters,
                data_source=data_source or "synthetic",
                job_manifest=result.job_manifest,
                data_snapshot=result.data_snapshot,
                risk_metadata={
                    k: getattr(result, k)
                    for k in (
                        "engine_kind",
                        "valuation_kind",
                        "nt_engine_run",
                        "risk_engine_bypass",
                        "research_only",
                        "diagnostic_only",
                        "tradable_nav_available",
                        "promotion_allowed",
                        "promotion_requires",
                    )
                },
            )
            save_baseline(benchmark)
            benchmarks.append(benchmark)
            logger.info(
                f"基准生成成功: {strategy_id} "
                f"Sharpe={result.metrics.get('sharpe_ratio', 0):.2f} "
                f"({result.elapsed_seconds:.1f}s) origin={result.data_origin or 'unknown'}"
            )
        else:
            logger.error(f"基准生成失败: {strategy_id} error={result.error}")

    if skipped:
        logger.info(f"跳过 {len(skipped)} 个已有基准: {skipped}")
    logger.info(
        f"基准生成完成: {len(benchmarks)} 个总基准 (新增 {len(benchmarks) - len(skipped)} 个)"
    )
    return benchmarks


def build_summary_table(
    baselines: list[StrategyBenchmark] | None = None,
) -> str:
    """生成基线汇总 Markdown 表格.

    参数
    ----------
    baselines : list[StrategyBenchmark] | None
        基准列表.None 时加载所有已保存基准.

    返回
    -------
    str
        Markdown 格式的汇总表.
    """
    if baselines is None:
        baselines = list(load_all_baselines().values())

    if not baselines:
        return "**无已保存的基准数据.**\n\n运行 `python -m my_trader_pkg.adapters.backtest_baseline generate` 生成.\n"

    lines = [
        "# 策略回测基线汇总",
        "",
        f"> 生成时间：{datetime.now(UTC).strftime('%Y-%m-%d %H:%M:%S UTC')}",
        "",
        "| 策略ID | Sharpe | 最大回撤% | 胜率% | 盈亏比 | 年化收益% | 交易笔数 | 更新日期 |",
        "|--------|--------|----------|-------|--------|----------|---------|---------|",
    ]

    for bm in sorted(baselines, key=lambda b: b.strategy_id):
        m = bm.metrics
        lines.append(
            f"| {bm.strategy_id} "
            f"| {m.get('sharpe_ratio', 0):.2f} "
            f"| {m.get('max_drawdown_pct', 0):.2f} "
            f"| {m.get('win_rate_pct', 0):.1f} "
            f"| {m.get('profit_factor', 0):.2f} "
            f"| {m.get('annualized_return_pct', m.get('total_return_pct', 0)):.2f} "
            f"| {m.get('total_trades', 0):.0f} "
            f"| {bm.updated_at[:10]} |"
        )

    return "\n".join(lines)


def export_summary_csv(output_path: str | None = None) -> str:
    """导出基线汇总为 CSV.

    参数
    ----------
    output_path : str | None
        输出路径.None 时使用默认路径.

    返回
    -------
    str
        保存的文件路径.
    """
    baselines = load_all_baselines()
    path = Path(output_path or str(_BASELINES_DIR / "baselines_summary.csv"))
    path.parent.mkdir(parents=True, exist_ok=True)  # SED-BT-501: 惰性创建
    path_tmp = path.with_suffix(".tmp")

    import csv

    fieldnames = [
        "strategy_id",
        "symbol",
        "sharpe_ratio",
        "max_drawdown_pct",
        "win_rate_pct",
        "profit_factor",
        "total_return_pct",
        "annualized_return_pct",
        "total_trades",
        "updated_at",
    ]
    with open(path_tmp, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for sid, bm in sorted(baselines.items()):
            row: dict[str, Any] = {
                "strategy_id": sid,
                "symbol": bm.symbol,
                "updated_at": bm.updated_at,
            }
            row.update(bm.metrics)
            writer.writerow(row)

    path_tmp.replace(path)
    logger.info(f"基线汇总 CSV 已导出 path={path}")
    return str(path)


def delete_baseline(strategy_id: str) -> bool:
    """删除策略基准.

    参数
    ----------
    strategy_id : str
        策略标识符.

    返回
    -------
    bool
        是否成功删除.
    """
    # LOW-16: 校验 strategy_id 防止路径穿越
    _validate_strategy_id(strategy_id)
    path = _BASELINES_DIR / f"{strategy_id}.json"
    if path.exists():
        path.unlink()
        logger.info(f"基准已删除 strategy={strategy_id}")
        return True
    logger.warning(f"基准不存在 strategy={strategy_id}")
    return False


def compare_result_with_baseline(
    result: BacktestResult,
    strategy_id: str | None = None,
    degradation_threshold_pct: float = 15.0,
) -> dict[str, Any]:
    """将回测结果与基线进行详细对比.

    参数
    ----------
    result : BacktestResult
        当前回测结果.
    strategy_id : str | None
        策略ID.None 时使用 result.strategy_id.
    degradation_threshold_pct : float
        退化阈值百分比.

    返回
    -------
    dict
        {'degraded': bool, 'degraded_metrics': [...], 'comparisons': [...]}
    """
    sid = strategy_id or result.strategy_id
    # H-L1 修复 (2026-08-15): 合成数据的当前结果不可作退化判定 —— 合成 metrics
    # 不可信, 与任何基准比较都只会产出假信号 (假退化/掩盖真退化)。
    if result.data_origin == "synthetic":
        raise ValueError(
            f"退化检测拒绝 synthetic origin 结果: strategy={sid} "
            f"(合成数据 metrics 不可信; 请提供真实数据源后重跑)"
        )
    baseline = load_baseline(sid)
    from .backtest_reproducibility import comparison_differences

    decision = comparison_differences(result.to_dict(), baseline.to_dict() if baseline else {})
    bl_metrics = baseline.metrics if baseline and decision["statistically_comparable"] else {}

    comparisons: list[dict[str, Any]] = []
    degraded_metrics: list[str] = []

    # MED-15: 仅遍历 DEFAULT_METRIC_THRESHOLDS 中定义的 key 做退化判断
    # （排除 iteration_count/initial_balance 等非性能指标）
    for key in sorted(_METRIC_DIRECTION.keys()):
        value = result.metrics.get(key)
        if value is None:
            continue
        bl_val = bl_metrics.get(key)

        entry: dict[str, Any] = {
            "metric": key,
            "value": round(value, 4),
        }

        if bl_val is not None and abs(bl_val) > 1e-9:
            delta_pct = round((value - bl_val) / abs(bl_val) * 100, 2)
            entry["baseline"] = round(bl_val, 4)
            entry["delta_pct"] = delta_pct

            # MED-15: higher_is_better 从 MetricThreshold 派生，避免硬编码
            # 漏掉 annualized_volatility_pct 等越低越好的指标
            higher_is_better = _METRIC_DIRECTION[key]
            is_degraded = (higher_is_better and delta_pct < -degradation_threshold_pct) or (
                not higher_is_better and delta_pct > degradation_threshold_pct
            )
            entry["degraded"] = is_degraded
            if is_degraded:
                degraded_metrics.append(key)

        comparisons.append(entry)

    return {
        "strategy_id": sid,
        "baseline_available": baseline is not None,
        "comparison_evidence": decision,
        "degraded": len(degraded_metrics) > 0,
        "degraded_metrics": degraded_metrics,
        "comparisons": comparisons,
    }


# ---------------------------------------------------------------------------
# CLI 入口
# ---------------------------------------------------------------------------


def _cli_main() -> None:
    import argparse

    parser = argparse.ArgumentParser(description="回测基线管理工具")
    sub = parser.add_subparsers(dest="command", required=True)

    gen = sub.add_parser("generate", help="生成所有策略基准")
    gen.add_argument("--symbol", default="600000.XSHG")
    gen.add_argument("--capital", type=float, default=RESEARCH_BACKTEST_INITIAL_CASH)
    gen.add_argument("--data-source", default=None)
    gen.add_argument("--force", action="store_true", help="覆盖已有基准")

    sub.add_parser("summary", help="打印基线汇总表")

    export = sub.add_parser("export", help="导出基线汇总CSV")
    export.add_argument("--output", default=None, help="输出路径")

    delete = sub.add_parser("delete", help="删除指定策略基准")
    delete.add_argument("strategy_id")

    sub.add_parser("list", help="列出所有已保存基准的策略ID")

    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    if args.command == "generate":
        generate_all_baselines(
            symbol=args.symbol,
            initial_capital=args.capital,
            data_source=args.data_source,
            force=args.force,
        )
    elif args.command == "summary":
        print(build_summary_table())
    elif args.command == "export":
        path = export_summary_csv(args.output)
        print(f"已导出: {path}")
    elif args.command == "delete":
        ok = delete_baseline(args.strategy_id)
        print(f"{'已删除' if ok else '不存在'}: {args.strategy_id}")
    elif args.command == "list":
        baselines = load_all_baselines()
        if baselines:
            print("\n".join(sorted(baselines.keys())))
        else:
            print("(无已保存基线)")


if __name__ == "__main__":
    _cli_main()
