"""标准化回测配置定义.

为回测执行提供统一、可复用的配置模型：

- ``BacktestConfig``  : 一次回测运行的完整参数
- ``BacktestResult``  : 回测完成后产出的结构化结果
- ``MetricThreshold`` : 单项指标评级阈值定义
- ``StrategyBenchmark``: 策略性能基准（用于回归检测）

所有配置类均为 frozen dataclass，确保不可变性.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.constants import DEFAULT_RISK_FREE_RATE
from my_trader_pkg.common.serializable_mixin import SerializableMixin

if TYPE_CHECKING:
    from nautilus_trader.config import CacheConfig

logger = logging.getLogger(__name__)

# G2 (2026-08-26): 回测族身份与资金单源 (账户管理 SPEC §4.2/§6) ——
# TraderId 拼装唯一入口 + 初始资金默认值唯一常量. 新增回测入口一律引用,
# 禁止再写 1_000_000 字面量默认或自行拼装 "BT-{job_id[:8]}".
RESEARCH_BACKTEST_INITIAL_CASH: float = 1_000_000.0


def backtest_trader_id(job_id: str) -> str:
    """平台回测 job 的 NT TraderId 唯一拼装 (账户管理 SPEC §4.2 白名单)."""
    return f"BT-{job_id[:8]}"


def opt_friction(value: Any) -> float | None:
    """venue 费率键解析: 缺失/非法/非正值 → None (不生效), 其余转 float.

    BS-1 (审计 2026-09-15): 自 backtest_api._opt_friction 上移公开 —— hyperopt
    寻优链路需同口径消费费率三键, 私有符号跨模块引用违 authority_sources
    单源纪律。当前消费方: backtest_api / hyperopt 两条装配路径 (runner/worker
    走装配点内联归一 + apply_slippage_fill_models 回补, 口径不在此重叠)。
    """
    if value is None:
        return None
    v: float | None = None
    try:
        v = float(value)
    except (TypeError, ValueError) as e:
        # 非法费率键 → 按未配置处理 (None = 不生效)。留痕而非静默: 费率键拼错
        # 在回测里「少算成本」会让结果好于真实, 必须可观测。不在此 return None
        # (棘轮 code_debt_fail_open_returns 判定形态), 由下方统一出口返回。
        logger.warning("opt_friction 费率键不可解析 %r: %s (按未配置处理)", value, e)
    return v if v is not None and v > 0 else None


def validate_file_ts_label(value: str) -> str:
    """文件 K 线时间标签唯一合同；非法口径不得隐式换算。"""
    if value not in ("open", "close"):
        raise ValueError(f"file_ts_label 必须为 open 或 close，实际: {value!r}")
    return value


def build_backtest_cache_config(cache_bar_capacity: int | None = None) -> CacheConfig:
    """仅覆盖回测 K 线容量，保留 NT 引擎全部缓存默认值。"""
    validate_cache_bar_capacity(cache_bar_capacity)
    from nautilus_trader.config import BacktestEngineConfig, CacheConfig

    # NT 2.0.0rc7：``CacheConfig`` 已不是 ``msgspec.Struct``（``msgspec.structs.replace``
    # 运行期直接 TypeError），且 ``BacktestEngineConfig().cache`` 默认 None ——
    # or 分支即裸 ``CacheConfig()``。覆盖容量改为逐字段回灌（值的口径与原 ``replace``
    # 语义一致），只替换 ``bar_capacity``。
    cache = BacktestEngineConfig().cache or CacheConfig()
    if cache_bar_capacity is None:
        return cache
    return CacheConfig(
        encoding=cache.encoding,
        timestamps_as_iso8601=cache.timestamps_as_iso8601,
        buffer_interval_ms=cache.buffer_interval_ms,
        bulk_read_batch_size=cache.bulk_read_batch_size,
        use_trader_prefix=cache.use_trader_prefix,
        use_instance_id=cache.use_instance_id,
        flush_on_start=cache.flush_on_start,
        drop_instruments_on_reset=cache.drop_instruments_on_reset,
        tick_capacity=cache.tick_capacity,
        bar_capacity=cache_bar_capacity,
        save_market_data=cache.save_market_data,
        persist_account_events=cache.persist_account_events,
    )


def validate_cache_bar_capacity(value: int | None) -> None:
    """显式容量只能为正整数；None 表示使用 NT 原生默认。"""
    if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value <= 0):
        raise ValueError(f"cache_bar_capacity 必须为正整数或 None，实际: {value!r}")


@dataclass(frozen=True)
class BacktestConfig(SerializableMixin):
    """一次回测运行的标准化配置.

    D-30 收敛 (2026-05-09): 继承 SerializableMixin, to_dict 走 default
    (字段集合等价); 无 from_dict.
    """

    strategy_id: str
    symbol: str = "600000.XSHG"
    start_date: str = ""
    end_date: str = ""
    initial_capital: float = RESEARCH_BACKTEST_INITIAL_CASH
    parameters: dict[str, Any] = field(default_factory=dict)
    data_source: str | None = None
    data_type: str = "bar"
    # 文件标签默认开盘；收盘标签经既有 loader 保留原时间。
    file_ts_label: str = "open"
    # None 保留 NT 原生容量；长窗口可显式扩大历史 K 线保留量。
    cache_bar_capacity: int | None = None
    strategy_commit_sha: str | None = None
    # NT replay 合同：查询条件指纹必须由调用方显式提供，不能以内容指纹代替。
    # 普通历史调用可保持 None；验收 CLI 会在入口处 fail-closed。
    query_snapshot_hash: str | None = None

    # B-01 收敛 (2026-05-09): 默认值走 common.constants 单源,
    # 与 nav_estimator / risk_analytics 一致, 上层可由 ConfigManager
    # (backtest.risk_free_rate) 显式覆盖.
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE
    benchmark_symbol: str = "hs300"
    lookback_days: int = 180

    job_id: str | None = None
    parent_run_id: str | None = None

    # M-07 修复 (2026-07-16): 高级 venue / 撮合模型 / 业务守卫配置透传字段.
    # 默认值均为空/None, 老调用方零行为变更; run_backtest_from_config /
    # run_single_backtest 会把这些字段透传到 BacktestEngine.add_venue 与
    # BacktestBusinessGuard, 消除"高级配置无法从标准化配置入口进入回测"的缺口.
    venue_config: dict[str, Any] = field(default_factory=dict)
    fill_model: dict[str, Any] | None = None
    latency_model: dict[str, Any] | None = None
    # 业务守卫: instrument_limits={iid: (upper, lower)}, cb_rules 控制 T+1 开关
    instrument_limits: dict[str, Any] = field(default_factory=dict)
    cb_rules: dict[str, Any] | None = None

    # B3: 复权模式 — none(不复权) / front(前复权) / back(后复权)
    adjust_mode: str = "none"

    # B2 (2026-07-19): 成交价假设显式化 — close(当根收盘, 默认) / next_open(次日开盘).
    # 控制回测中订单 fill 价格的基准: close 模拟「信号产生当根 bar 收盘即成交",
    # next_open 模拟「信号产生后次日开盘成交", 更符合实盘无法预知收盘价的约束.
    # 默认 close 保持老行为零变更; 新调用方可通过 fill_price_mode 显式选择.
    fill_price_mode: str = "close"

    # 2.5 (2026-08-04): 数据周期透传 (1m/5m/15m/30m/60m/1d/1w/1M), None = legacy
    # 行为. 寻优/网格/定时路径经本字段把 data_period 传入 run_backtest_from_config,
    # 与单回测路径 (backtest_run) 口径对齐.
    data_period: str | None = None

    # R2-08 / T04 (2026-09-19): 回测条件单（wire 原样列表）。
    # None = 不挂条件单（零行为变更）；语义见
    # docs/audit-archive/platform-gap-r2-20260916/R2剩余四项_增量设计_20260918.md
    # §1.3 + §8（实测改判：一律柜台侧 NO_TRIGGER 触发；trailing_stop 本批拒绝）。
    conditional_orders: list[dict[str, Any]] | None = None

    # GAP-08：高级 NT BacktestEngine 参数。
    sizing_method: str | None = None
    sizing_params: dict[str, Any] = field(default_factory=dict)
    extra_venues: list[dict[str, Any]] = field(default_factory=list)

    # 2026-10-15（NT 研究链输入身份统一）：湖仓封存日线输入的**声明身份** ——
    # intel 链经 ``--daily-market-input/--daily-market-sha256`` 消费同一对
    # （产者 ``lakehouse/daily_history_job.py:74``），而回测链此前完全不引用它
    # ⇒ 同一批行情在两条链上身份口径不统一。此处只做透传与记账，不承担数据职责：
    # 回测仍按 ``data_source`` 取数，本对用于「本次回测声明消费了哪份封存输入」。
    daily_market_input: str | None = None
    daily_market_sha256: str | None = None

    def __post_init__(self) -> None:
        validate_file_ts_label(self.file_ts_label)
        validate_cache_bar_capacity(self.cache_bar_capacity)
        # 成对出现（与 intel 链 ``run_batch`` 的成对约束同语义）：只给一半会让
        # manifest 记下不可核验的身份 —— 宁可入口显式拒绝，不静默记半条。
        if (self.daily_market_input is None) != (self.daily_market_sha256 is None):
            raise ValueError(
                "daily_market_input 与 daily_market_sha256 必须成对提供（要么都给、要么都不给）"
            )
        digest = self.daily_market_sha256
        if digest is not None and (
            len(digest) != 64 or any(ch not in "0123456789abcdef" for ch in digest)
        ):
            raise ValueError("daily_market_sha256 必须是 64 位小写十六进制 sha256")

    def with_job_id(self, job_id: str) -> BacktestConfig:
        """返回带 job_id 的副本.

        BT-BE-107 (审计 2026-08-18): 标量字段改由 ``dataclasses.replace`` 覆盖
        —— 此前 20 个字段手工逐个拷贝, 新增字段忘同步本方法时会被静默丢弃
        (寻优/定时路径丢配置的机械脆弱面)。可变 dict 字段保留既有防御性浅拷贝
        契约 (killer 断言新旧 dict 不同引用, 防批量变体共享可变状态)。
        """
        from dataclasses import replace

        out = replace(self, job_id=job_id)
        for dict_field in (
            "parameters",
            "venue_config",
            "instrument_limits",
            "cb_rules",
            "sizing_params",
        ):
            value = getattr(out, dict_field)
            if value is not None:
                object.__setattr__(out, dict_field, dict(value))
        # R2-08/T04 (2026-09-19): 列表字段同样防御性拷贝（逐项拷 dict），
        # 避免寻优/网格批量变体共享同一份条件单对象（同 BT-BE-107 契约）。
        for list_field in ("conditional_orders", "extra_venues"):
            value = getattr(out, list_field)
            if value is not None:
                object.__setattr__(
                    out,
                    list_field,
                    [dict(item) if isinstance(item, dict) else item for item in value],
                )
        return out

    # D-30: to_dict 由 SerializableMixin 默认实现提供 (12 个字段全部输出, 等价).


@dataclass(frozen=True)
class MetricThreshold:
    """单项指标的评级阈值.

    ``warning`` 和 ``good`` 的值语义取决于 ``higher_is_better``：
    - ``higher_is_better=True`` : value >= good → A, value >= warning → B, else C
    - ``higher_is_better=False``: value <= good → A, value <= warning → B, else C
    """

    key: str
    label: str
    warning: float
    good: float
    higher_is_better: bool = True
    format_spec: str = ".4f"


DEFAULT_METRIC_THRESHOLDS: list[MetricThreshold] = [
    MetricThreshold("sharpe_ratio", "Sharpe 比率", 0.5, 1.0, True, ".2f"),
    MetricThreshold("sortino_ratio", "Sortino 比率", 0.7, 1.2, True, ".2f"),
    # R8 C2 (2026-09-06): max_drawdown_pct 为 NT 负值域 (collect_results 口径,
    # -25 = 25% 回撤), 数值越大 (越接近 0) 回撤越浅 → higher_is_better=True。
    # 旧声明 False 使评级与退化判定方向整体反转 (深回撤评 A / 改善误报退化),
    # 四处消费点 (api/baseline/report) 均经本表单源派生, 翻转即全链修复。
    MetricThreshold("max_drawdown_pct", "最大回撤 (%)", -20.0, -10.0, True, ".2f"),
    MetricThreshold("win_rate_pct", "胜率 (%)", 35.0, 45.0, True, ".1f"),
    MetricThreshold("profit_factor", "盈亏比", 1.2, 1.5, True, ".2f"),
    MetricThreshold("total_return_pct", "总收益率 (%)", 1.0, 5.0, True, ".2f"),
    # BUG-H2-304 (2026-08-17): key 与生产者/消费方对齐 —— helpers 产出与
    # baseline/report 消费的都是 ``annualized_return_pct``, 旧 key 恒 miss,
    # 年化收益评级在所有报告里缺席.
    MetricThreshold("annualized_return_pct", "年化收益率 (%)", 5.0, 15.0, True, ".2f"),
    MetricThreshold("calmar_ratio", "Calmar 比率", 0.3, 0.8, True, ".2f"),
]


@dataclass(frozen=True)
class StrategyBenchmark(SerializableMixin):
    """策略性能基准.

    保存某策略在某标的上的参考性能指标，用于 CI 回归检测.

    D-30 收敛 (2026-05-09): 继承 SerializableMixin, to_dict 走 default;
    保留 from_dict 因有显式默认值兜底逻辑.
    """

    strategy_id: str
    symbol: str
    metrics: dict[str, float]
    updated_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    parameters: dict[str, Any] = field(default_factory=dict)
    data_source: str = "synthetic"
    lookback_days: int = 180
    job_manifest: dict[str, Any] | None = None
    data_snapshot: dict[str, Any] | None = None
    risk_metadata: dict[str, Any] = field(default_factory=dict)

    # D-30: to_dict 由 SerializableMixin 默认实现提供.

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> StrategyBenchmark:
        from .backtest_reproducibility import validate_job_manifest

        validate_job_manifest(data.get("job_manifest"), result=data)
        return cls(
            strategy_id=data.get("strategy_id", "unknown"),
            symbol=data.get("symbol", ""),
            metrics=data.get("metrics", {}),
            updated_at=data.get("updated_at", ""),
            parameters=data.get("parameters", {}),
            data_source=data.get("data_source", "synthetic"),
            lookback_days=data.get("lookback_days", 180),
            job_manifest=data["job_manifest"],
            data_snapshot=data.get("data_snapshot"),
            risk_metadata=data.get("risk_metadata") or {},
        )


@dataclass(frozen=True)
class BacktestResult(SerializableMixin):
    """一次回测完成后的结构化结果.

    D-30 收敛 (2026-05-09): 继承 SerializableMixin, to_dict 走 default;
    保留 from_dict 因有显式默认值兜底逻辑.
    """

    job_id: str
    strategy_id: str
    symbol: str
    status: str
    metrics: dict[str, float] = field(default_factory=dict)
    equity_curve: list[dict[str, Any]] = field(default_factory=list)
    trades: list[dict[str, Any]] = field(default_factory=list)
    parameters: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    progress: float = 0.0
    elapsed_seconds: float = 0.0
    # H-L1 (2026-08-15): 数据来源标注 {"origin": "real"|"file"|"synthetic", ...}
    # —— backtest_api 经 load_data(origin_out=...) 填充; 基准生成/退化检测据此
    # 对合成数据设防 (synthetic 基准不入库, synthetic 结果不作退化判定)。
    data_quality: dict[str, Any] | None = None
    job_manifest: dict[str, Any] | None = None
    data_snapshot: dict[str, Any] | None = None
    query_snapshot_hash: str | None = None
    content_snapshot_hash: str | None = None
    manifest_hash: str | None = None
    engine_kind: str | None = None
    valuation_kind: str | None = None
    nt_engine_run: bool | None = None
    risk_engine_bypass: bool | None = None
    research_only: bool | None = None
    diagnostic_only: bool | None = None
    tradable_nav_available: bool | None = None
    promotion_allowed: bool | None = None
    promotion_requires: str | None = None

    @property
    def data_origin(self) -> str | None:
        """数据来源 ("real"/"file"/"synthetic"); 未标注返回 None (旧结果兼容)."""
        if isinstance(self.data_quality, dict):
            origin = self.data_quality.get("origin")
            return str(origin) if origin else None
        return None

    @property
    def is_success(self) -> bool:
        return self.status == "DONE" and self.error is None

    # D-30: to_dict 由 SerializableMixin 默认实现提供.

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BacktestResult:
        from .backtest_reproducibility import validate_job_manifest

        validate_job_manifest(data.get("job_manifest"), result=data)
        return cls(
            job_id=data.get("job_id", ""),
            strategy_id=data.get("strategy_id", ""),
            symbol=data.get("symbol", ""),
            status=data.get("status", "UNKNOWN"),
            metrics=data.get("metrics", {}),
            equity_curve=data.get("equity_curve", []),
            trades=data.get("trades", []),
            parameters=data.get("parameters", {}),
            error=data.get("error"),
            progress=data.get("progress", 0.0),
            elapsed_seconds=data.get("elapsed_seconds", 0.0),
            # BUG-H2-305 (2026-08-17): 反序列化丢 data_quality → data_origin 恒
            # None, 基准生成/退化检测的 synthetic 设防对落盘后重读的结果失效.
            data_quality=data.get("data_quality"),
            job_manifest=data.get("job_manifest"),
            data_snapshot=data.get("data_snapshot"),
            query_snapshot_hash=data.get("query_snapshot_hash") or data.get("data_snapshot_hash"),
            content_snapshot_hash=data.get("content_snapshot_hash"),
            manifest_hash=data.get("manifest_hash"),
            engine_kind=data.get("engine_kind"),
            valuation_kind=data.get("valuation_kind"),
            nt_engine_run=data.get("nt_engine_run"),
            risk_engine_bypass=data.get("risk_engine_bypass"),
            research_only=data.get("research_only"),
            diagnostic_only=data.get("diagnostic_only"),
            tradable_nav_available=data.get("tradable_nav_available"),
            promotion_allowed=data.get("promotion_allowed"),
            promotion_requires=data.get("promotion_requires"),
        )


def grade_metric(value: float, warning: float, good: float, higher_is_better: bool) -> str:
    if higher_is_better:
        if value >= good:
            return "A"
        if value >= warning:
            return "B"
        return "C"
    else:
        if value <= good:
            return "A"
        if value <= warning:
            return "B"
        return "C"


def overall_grade(comparisons: list[dict[str, Any]]) -> str:
    scores = {"A": 4, "B": 3, "C": 2, "D": 1, "F": 0}
    total = sum(scores.get(c["grade"], 0) for c in comparisons)
    max_score = len(comparisons) * 4
    if max_score == 0:
        return "N/A"
    ratio = total / max_score
    grade_thresholds = [("A", 0.85), ("B", 0.70), ("C", 0.50), ("D", 0.30)]
    for grade, threshold in sorted(grade_thresholds, key=lambda x: -x[1]):
        if ratio >= threshold:
            return grade
    return "F"
