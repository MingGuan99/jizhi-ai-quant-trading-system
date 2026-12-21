"""backtest_analysis 路由的响应模型（response_model_debt 清偿 2026-10-26 批 Q17）。

逐站按处理器真实返回键集建模；统计检验/相关性等段落由 _backtest_helpers
权威产出（web 侧不复制其 schema），保持 dict 原始行；trend 的 available 键
仅在不可用分支出现，可空字段承接（不剔 None，防键缩水）。

独立成模块因由：backtest_analysis.py 已在 python_large_files 1000 行形状档
阈值上，本批模型内联会把该文件顶破阈值（形状档增量闸零容忍）。

配套约定：backtest_analysis.py 以 ``_m`` 引用本模块、以链式别名 ``_r`` 引用
router —— 两者让 12 个装饰器保持单行（折行会把文件再次顶破 1000 行档），
response_model 声明本体（kwarg 形态）不受影响。
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class SnapshotFingerprintsOut(BaseModel):
    """三类公开快照指纹；旧 ``data_snapshot_hash`` 不出现在响应中。"""

    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


# ── 响应模型（response_model_debt 清偿 2026-10-26 批 Q17）──────────────────
# 逐站按处理器真实返回键集建模；统计检验/相关性等段落由 _backtest_helpers
# 权威产出（web 侧不复制其 schema），保持 dict 原始行；trend 的 available 键
# 仅在不可用分支出现，可空字段承接（不剔 None，防键缩水）。


class BacktestCompareOut(BaseModel):
    """POST /api/backtest/compare 响应（来源：端点字面量）。"""

    comparisons: list[dict[str, Any]] = Field(description="逐任务对比行（job_id + summary KPI）")
    missing: list[str] = Field(description="缺失/无权限的 job_id（不中断整次对比）")
    comparison_differences: dict[str, Any] = Field(description="统计比较资格与原件差异")
    snapshot_fingerprints: dict[str, SnapshotFingerprintsOut] = Field(default_factory=dict)


class BacktestCorrelationOut(BaseModel):
    """POST /api/backtest/correlation 响应（来源：端点字面量）。"""

    correlation_matrix: dict[str, Any] = Field(description="净值相关性矩阵（job 两两）")
    job_ids: list[str] = Field(description="参与对比的 job 顺序")
    method: str = Field(description="pearson / spearman / kendall")
    statistical_comparison_allowed: bool
    comparison_differences: dict[str, Any]
    snapshot_fingerprints: dict[str, SnapshotFingerprintsOut] = Field(default_factory=dict)


class BacktestBaselineSetOut(BaseModel):
    """POST /api/backtest/baseline/set 响应（来源：端点字面量）。"""

    strategy_id: str = Field(description="策略 id")
    baseline_job_id: str = Field(description="被设为基线的 job id")


class BaselineCompareOut(BaseModel):
    """GET /api/backtest/baseline/compare/{job_id} 响应。

    前五键来自 compare_with_baseline rich 结构，后三键为端点兼容字段（字面量）。
    """

    strategy_id: str = Field(description="策略 id")
    overall_grade: str = Field(description="全指标综合评级")
    degraded: bool = Field(description="任一指标 delta_pct 越过 ±15% 阈值")
    baseline_available: bool = Field(description="是否取得可用基线")
    comparisons: list[dict[str, Any]] = Field(description="逐指标对比行（value/grade/delta_pct）")
    job_id: str = Field(description="当前 job id（兼容字段）")
    baseline_job_id: str | None = Field(description="基线 job id；未取得为 null")
    has_baseline: bool = Field(description="是否命中基线（兼容字段）")
    comparison_differences: dict[str, Any]
    snapshot_fingerprints: dict[str, SnapshotFingerprintsOut] = Field(default_factory=dict)


class BaselineTrendPointOut(BaseModel):
    """基线趋势单点行（metrics 采样行）。"""

    job_id: str = Field(description="job id")
    created_at: str = Field(description="结果文件 mtime ISO8601（UTC）")
    sharpe_ratio: Any = Field(description="夏普比率")
    total_return_pct: Any = Field(description="总收益率 %")
    max_drawdown_pct: Any = Field(description="最大回撤 %")
    win_rate_pct: Any = Field(description="胜率 %")
    profit_factor: Any = Field(description="盈亏比")
    degraded: bool = Field(description="该点是否相对基线退化")
    overall_grade: str = Field(description="该点综合评级")
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


class BaselineTrendOut(BaseModel):
    """GET /api/backtest/baseline/trend/{strategy_id} 响应（来源：端点三分支字面量并集）。

    available 键仅在不可用分支（目录不可读/可见集未知）出现；正常分支序列化
    为 null（不做 exclude_none，防不可用分支键被删）。
    """

    strategy_id: str = Field(description="策略 id")
    symbol: str = Field(description="标的")
    points: list[dict[str, Any]] = Field(description="基线趋势点行（created_at 升序）")
    available: bool | None = Field(default=None, description="趋势可用性；正常分支为 null")


class SensitivityOut(BaseModel):
    """POST /api/backtest/sensitivity 响应（来源：端点字面量）。"""

    param_name: str = Field(description="变动的参数名")
    base_job_id: str = Field(description="基准 job id")
    target_metric: str = Field(description="目标指标键")
    sensitivity: list[dict[str, Any]] = Field(
        description="逐参数值子任务行（job_id/status/base_value）"
    )
    total_jobs: int = Field(description="生成子任务总数")
    pending_jobs: int = Field(description="仍为 PENDING 的子任务数")
    snapshot_fingerprints: dict[str, SnapshotFingerprintsOut] = Field(default_factory=dict)


class StatisticalTestsOut(BaseModel):
    """POST /api/backtest/statistical_tests/{job_id} 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    statistical_tests: dict[str, Any] = Field(
        description="t-test + bootstrap 结果（helper 权威产出）"
    )
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


class OverfittingOut(BaseModel):
    """POST /api/backtest/overfitting/{job_id} 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    overfitting: dict[str, Any] = Field(description="DSR/PBO/偏度/峰度（helper 权威产出）")
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


class MonteCarloOut(BaseModel):
    """POST /api/backtest/monte_carlo/{job_id} 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    monte_carlo: dict[str, Any] = Field(description="终端值分位数分布（helper 权威产出）")
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


class SurvivorshipOut(BaseModel):
    """POST /api/backtest/survivorship/{job_id} 响应（来源：端点字面量）。"""

    job_id: str = Field(description="job id")
    survivorship: dict[str, Any] = Field(description="幸存者偏差检查结论（helper 权威产出）")
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None


class StatisticalSignificanceOut(BaseModel):
    """POST /api/backtest/statistical_significance 响应（来源：端点字面量）。"""

    significance_matrix: dict[str, Any] = Field(
        description="两两 t-test 矩阵（t_statistic/p_value/significant/mean_diff）"
    )
    job_ids: list[str] = Field(description="参与检验的 job 顺序")
    statistical_comparison_allowed: bool
    comparison_differences: dict[str, Any]
    snapshot_fingerprints: dict[str, SnapshotFingerprintsOut] = Field(default_factory=dict)
