"""标准化回测报告模板 —— 基准对比与 CI 集成

为 ``backtest_runner`` 提供统一的报告生成能力：
- :func:`generate_report`      生成 Markdown 报告（含基准对比）
- :func:`generate_json_report` 生成机器可读 JSON 报告（CI / 自动化）
- :func:`build_report_from_result` 从 ``BacktestResult`` 生成报告

报告包含：核心指标（Sharpe / Sortino / 最大回撤 / 胜率 / 盈亏比 / 年化收益）、
权益曲线摘要、交易统计和基准偏离告警.

用法::

    from my_trader_pkg.adapters.backtest_report import generate_report, generate_json_report

    report_md = generate_report(result_dict, strategy_id="my_strategy")
    report_json = generate_json_report(result_dict, strategy_id="my_strategy")
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from .backtest_config import (
    DEFAULT_METRIC_THRESHOLDS,
    BacktestResult,
    MetricThreshold,
    grade_metric,
    overall_grade,
)

logger = logging.getLogger(__name__)

# 从权威源 DEFAULT_METRIC_THRESHOLDS 派生，消除重复（权威源唯一原则）
_THRESHOLDS: dict[str, tuple[float, float]] = {
    t.key: (t.warning, t.good) for t in DEFAULT_METRIC_THRESHOLDS
}

# LOW-17: 从 DEFAULT_METRIC_THRESHOLDS 派生指标方向，避免硬编码
# 与 MED-15 在 backtest_baseline.py 的修复保持一致；
# 新增低优指标时自动同步，无需在此处再维护硬编码白名单
_METRIC_DIRECTION: dict[str, bool] = {t.key: t.higher_is_better for t in DEFAULT_METRIC_THRESHOLDS}

METRIC_LABELS: dict[str, str] = {t.key: t.label for t in DEFAULT_METRIC_THRESHOLDS}

METRIC_FORMATS: dict[str, str] = {t.key: t.format_spec for t in DEFAULT_METRIC_THRESHOLDS}


def _escape_markdown_cell(s: Any) -> str:
    """转义 Markdown 表格单元格中的特殊字符 | 和换行。"""
    # LOW-18: 防止 params / metrics 值含 | 或换行破坏表格结构
    if s is None:
        return ""
    s = str(s)
    s = s.replace("|", "\\|").replace("\n", "<br>").replace("\r", "")
    return s


def _load_baseline(strategy_id: str) -> dict[str, Any] | None:
    # SED-H2-02 (2026-08-17): 收敛到权威实现 backtest_baseline.load_baseline ——
    # 本文件旧实现直接 ``_BASELINES_DIR / f"{strategy_id}.json"`` 拼路径, 无
    # strategy_id 校验 (可路径穿越), 与权威实现双轨漂移. 权威实现已含
    # _validate_strategy_id + 统一错误语义, 委托后此处不再重复.
    from my_trader_pkg.adapters.backtest_baseline import load_baseline as _load_validated_baseline

    try:
        benchmark = _load_validated_baseline(strategy_id)
    except Exception as e:
        logger.warning(f"基准文件加载失败 strategy={strategy_id}: {e}")
        return None
    if benchmark is None:
        return None
    return benchmark.to_dict()


def _compare_baseline(
    metrics: dict[str, float],
    baseline: dict[str, float] | None,
) -> list[dict[str, Any]]:
    comparisons: list[dict[str, Any]] = []
    for key, (warn, good) in _THRESHOLDS.items():
        value = metrics.get(key)
        if value is None:
            continue
        # LOW-17: 从 _METRIC_DIRECTION 派生，新增低优指标时自动同步
        higher_is_better = _METRIC_DIRECTION.get(key, True)
        grade = grade_metric(value, warn, good, higher_is_better)
        entry: dict[str, Any] = {
            "metric": key,
            "label": METRIC_LABELS.get(key, key),
            "value": round(value, 4),
            "grade": grade,
        }
        if baseline:
            bl_val = baseline.get(key)
            if bl_val is not None and abs(bl_val) > 1e-9:
                delta_pct = round((value - bl_val) / abs(bl_val) * 100, 2)
                entry["baseline"] = round(bl_val, 4)
                entry["delta_pct"] = delta_pct
                entry["degraded"] = (higher_is_better and delta_pct < -15) or (
                    not higher_is_better and delta_pct > 15
                )
        comparisons.append(entry)
    return comparisons


def _format_md_report(
    result: dict[str, Any],
    comparisons: list[dict[str, Any]],
    baseline: dict[str, float] | None,
    overall: str,
) -> str:
    status = result.get("status", "UNKNOWN")
    strategy_id = result.get("strategy_id", "N/A")
    symbol = result.get("symbol", "N/A")
    params = result.get("parameters", {})
    equity_curve = result.get("equity_curve", [])
    trades = result.get("trades", [])
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    # LOW-18: 表头表动态值转义，防止 | 或换行破坏表格
    lines = [
        f"# 回测报告：{strategy_id}",
        "",
        "| 项目 | 值 |",
        "|------|-----|",
        f"| 策略 | `{_escape_markdown_cell(strategy_id)}` |",
        f"| 标的 | `{_escape_markdown_cell(symbol)}` |",
        f"| 综合评级 | **{_escape_markdown_cell(overall)}** |",
        f"| 状态 | {_escape_markdown_cell(status)} |",
        f"| 生成时间 | {_escape_markdown_cell(now)} |",
    ]

    uni_meta = result.get("universe_meta")
    if result.get("universe"):
        src = (uni_meta or {}).get("source", "?")
        lines.append(f"| 股票池(universe) | `{_escape_markdown_cell(result['universe'])}` |")
        lines.append(f"| universe 数据源 | `{_escape_markdown_cell(src)}` |")
    if result.get("universe_is_mock"):
        lines.append("")
        lines.append(
            "> ⚠ **本次回测 universe 为模拟占位数据 (stub 假码), 结论不可用于任何决策与阈值校准.**"
        )
    if params:
        lines.append("")
        lines.append("## 回测参数")
        lines.append("")
        lines.append("| 参数 | 值 |")
        lines.append("|------|-----|")
        for k, v in params.items():
            # LOW-18: 转义 params 键值，防止 | 或换行破坏表格
            lines.append(f"| {_escape_markdown_cell(k)} | {_escape_markdown_cell(v)} |")

    lines.append("")
    lines.append("## 核心指标")
    lines.append("")
    header = "| 指标 | 值 | 评级 |"
    if baseline:
        header += " 基准 | 偏离 (%) | 预警 |"
    lines.append(header)
    lines.append("|" + "|".join(["------"] * (4 + (3 if baseline else 0))) + "|")
    for c in comparisons:
        fmt = METRIC_FORMATS.get(c["metric"], ".4f")
        # LOW-18: 转义指标行动态字符串值，防止 | 或换行破坏表格
        value_str = _escape_markdown_cell(f"{c['value']:{fmt}}")
        label_str = _escape_markdown_cell(c["label"])
        grade_str = _escape_markdown_cell(c["grade"])
        row = f"| {label_str} | {value_str} | {grade_str} |"
        if baseline:
            bl = c.get("baseline")
            bl_str = f"{bl:{fmt}}" if bl is not None else "—"
            dp = c.get("delta_pct")
            dp_str = f"{dp:+.1f}%" if dp is not None else "—"
            flag = "⚠️" if c.get("degraded") else "✅"
            row += (
                f" {_escape_markdown_cell(bl_str)} "
                f"| {_escape_markdown_cell(dp_str)} "
                f"| {_escape_markdown_cell(flag)} |"
            )
        lines.append(row)

    if equity_curve:
        ev_start = equity_curve[0]["value"]
        ev_end = equity_curve[-1]["value"] if equity_curve else ev_start
        lines.append("")
        lines.append("## 权益曲线")
        lines.append("")
        lines.append(f"- 起点：{ev_start:,.2f}")
        lines.append(f"- 终点：{ev_end:,.2f}")
        if abs(ev_start) > 1e-9:
            total_ret = (ev_end - ev_start) / abs(ev_start) * 100
            lines.append(f"- 总收益：{total_ret:+.2f}%")
        lines.append(f"- 数据点：{len(equity_curve)}")

    if trades:
        lines.append("")
        lines.append("## 交易统计")
        lines.append("")
        buy_trades = [t for t in trades if str(t.get("side", "")).upper() in ("BUY", "BID")]
        sell_trades = [t for t in trades if str(t.get("side", "")).upper() in ("SELL", "ASK")]
        lines.append(f"- 总成交笔数：{len(trades)}")
        lines.append(f"- 买入：{len(buy_trades)}")
        lines.append(f"- 卖出：{len(sell_trades)}")

    lines.append("")
    lines.append("## 综合评级")
    lines.append("")
    lines.append(f"综合评级 **{overall}**（A=优秀 B=良好 C=一般 D=较差 F=不合格）")
    lines.append("")
    lines.append(f"评级基于 {len(comparisons)} 项核心指标与预设阈值比较.")

    return "\n".join(lines)


def generate_report(
    result: dict[str, Any],
    strategy_id: str | None = None,
) -> str:
    metrics = result.get("metrics", {})
    sid = strategy_id or result.get("strategy_id", "unknown")
    baseline = _load_baseline(sid)
    from .backtest_reproducibility import comparison_differences

    decision = comparison_differences(result, baseline or {})
    comparisons = _compare_baseline(
        metrics,
        baseline.get("metrics") if baseline and decision["statistically_comparable"] else None,
    )
    overall = overall_grade(comparisons)
    report = _format_md_report(
        result, comparisons, baseline.get("metrics") if baseline else None, overall
    )
    manifest = result.get("job_manifest") or {}
    if manifest.get("semantic_mode") in {
        "nt_research_diagnostic",
        "idealized_diagnostic",
        "signal_research",
    }:
        report += "\n\n> 本结果为研究/理想诊断，不能直接作为交易晋级证据。"
    if manifest.get("pit_status") != "verified":
        report += "\n\n> 历史可得性未证，结论仅限固定快照研究。"
    if baseline and not decision["statistically_comparable"]:
        report += "\n\n> 输入证据不足或比较口径不同，未计算基线差异。"
    return report


def generate_json_report(
    result: dict[str, Any],
    strategy_id: str | None = None,
) -> dict[str, Any]:
    metrics = result.get("metrics", {})
    sid = strategy_id or result.get("strategy_id", "unknown")
    baseline = _load_baseline(sid)
    from .backtest_reproducibility import comparison_differences

    decision = comparison_differences(result, baseline or {})
    comparisons = _compare_baseline(
        metrics,
        baseline.get("metrics") if baseline and decision["statistically_comparable"] else None,
    )
    overall = overall_grade(comparisons)
    return {
        "strategy_id": sid,
        "job_manifest": result.get("job_manifest"),
        "timestamp": datetime.now(UTC).isoformat(),
        "overall_grade": overall,
        "status": result.get("status", "UNKNOWN"),
        "metrics": metrics,
        "comparisons": comparisons,
        "baseline_available": baseline is not None,
        "comparison_evidence": decision,
        "baseline_metrics": baseline.get("metrics") if baseline else None,
        "degraded": any(c.get("degraded", False) for c in comparisons),
        "universe": result.get("universe"),
        "universe_meta": result.get("universe_meta"),
        "universe_is_mock": bool(result.get("universe_is_mock")),
    }


def build_report_from_result(
    backtest_result: BacktestResult,
) -> tuple[str, dict[str, Any]]:
    """从 ``BacktestResult`` 生成 Markdown + JSON 报告.

    BUG-BT-505 (2026-08-19): 移除 ``thresholds`` 死参数（接收即弃，L4 家族 ——
    旧签名声明「自定义阈值」但函数体从未消费，评级恒用模块级 ``_THRESHOLDS``）。

    参数
    ----------
    backtest_result : BacktestResult
        标准化回测结果.

    返回
    -------
    tuple[str, dict[str, Any]]
        (markdown_report, json_report)
    """
    data = backtest_result.to_dict()
    sid = backtest_result.strategy_id

    md = generate_report(data, sid)
    js = generate_json_report(data, sid)
    return md, js


def build_batch_summary_report(
    results: list[BacktestResult],
) -> str:
    """生成批量回测汇总 Markdown 报告.

    参数
    ----------
    results : list[BacktestResult]
        批量回测结果列表.

    返回
    -------
    str
        Markdown 格式汇总报告.
    """
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S UTC")
    succeeded = [r for r in results if r.is_success]
    failed = [r for r in results if not r.is_success]

    lines = [
        "# 批量回测汇总报告",
        "",
        f"> 生成时间：{now}",
        "",
        f"- 总策略数：{len(results)}",
        f"- 成功：{len(succeeded)}",
        f"- 失败：{len(failed)}",
        "",
    ]

    if succeeded:
        lines.append("## 成功策略")
        lines.append("")
        lines.append("| 策略ID | Sharpe | 最大回撤% | 胜率% | 盈亏比 | 收益% | 交易 | 耗时(s) |")
        lines.append("|--------|--------|----------|-------|--------|-------|------|---------|")
        for r in sorted(succeeded, key=lambda x: x.metrics.get("sharpe_ratio", -999), reverse=True):
            m = r.metrics
            lines.append(
                f"| {r.strategy_id} "
                f"| {m.get('sharpe_ratio', 0):.2f} "
                f"| {m.get('max_drawdown_pct', 0):.2f} "
                f"| {m.get('win_rate_pct', 0):.1f} "
                f"| {m.get('profit_factor', 0):.2f} "
                f"| {m.get('total_return_pct', m.get('annualized_return_pct', 0)):.2f} "
                f"| {m.get('total_trades', 0):.0f} "
                f"| {r.elapsed_seconds:.1f} |"
            )

        lines.append("")
        best = max(succeeded, key=lambda x: x.metrics.get("sharpe_ratio", -999))
        lines.append(
            f"**最佳 Sharpe**：{best.strategy_id} = {best.metrics.get('sharpe_ratio', 0):.2f}"
        )

    if failed:
        lines.append("")
        lines.append("## 失败策略")
        lines.append("")
        for r in failed:
            lines.append(f"- `{r.strategy_id}`: {r.error or '未知错误'}")

    return "\n".join(lines)


def thresholds_from_template_backtest_reference(strategy_id: str) -> list[MetricThreshold] | None:
    """从策略模板的 BacktestReference 构建阈值.

    如果策略在模板系统中定义了 ``BacktestReference``，
    将参考值转换为评级阈值（越高越好指标：参考值 × 0.7 → warning；
    越低越好指标（如回撤）：参考值 × 1.3 → warning；参考值 → good）.
    BUG-BT-505 (2026-08-19): docstring 旧文「参考值 × 0.8」与实现（0.7/1.3）
    不符，已按实现如实更正。

    参数
    ----------
    strategy_id : str
        策略ID.

    返回
    -------
    list[MetricThreshold] | None
        策略专用阈值列表.模板无参考值则返回 None.
    """
    try:
        from strategies.templates import get_template_by_strategy_id
    except ImportError:
        return None

    tmpl = get_template_by_strategy_id(strategy_id)
    if tmpl is None or tmpl.backtest is None:
        return None

    ref = tmpl.backtest
    thresholds: list[MetricThreshold] = []

    mapping: list[tuple[str, str, bool]] = [
        ("sharpe_ratio", "sharpe_ratio", True),
        ("max_drawdown_pct", "max_drawdown", False),
        ("win_rate_pct", "win_rate", True),
        ("calmar_ratio", "calmar_ratio", True),
    ]

    labels: dict[str, str] = {
        "sharpe_ratio": "Sharpe 比率",
        "max_drawdown_pct": "最大回撤 (%)",
        "win_rate_pct": "胜率 (%)",
        "calmar_ratio": "Calmar 比率",
    }

    for metric_key, ref_field, higher in mapping:
        ref_val = getattr(ref, ref_field, None)
        if ref_val is not None and ref_val != 0.0:
            if higher:
                thresholds.append(
                    MetricThreshold(
                        key=metric_key,
                        label=labels[metric_key],
                        warning=ref_val * 0.7,
                        good=ref_val,
                        higher_is_better=True,
                        format_spec=".2f",
                    )
                )
            else:
                thresholds.append(
                    MetricThreshold(
                        key=metric_key,
                        label=labels[metric_key],
                        warning=ref_val * 1.3,
                        good=ref_val,
                        higher_is_better=False,
                        format_spec=".2f",
                    )
                )

    return thresholds if thresholds else None
