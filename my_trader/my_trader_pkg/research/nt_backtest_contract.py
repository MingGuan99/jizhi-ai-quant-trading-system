"""NT 研究回测合同。

研究入口复用 ``BacktestEngine`` 的撮合、Portfolio 和 Cache，但当前三条
研究链显式关闭 NT ``RiskEngine``，因为策略 sizing/业务守卫由研究链自行
注入。该旁路只允许出现在研究包，结果必须带机器可读的「不可晋级」标记。
生产回测/实盘配置不得调用本模块。
"""

from __future__ import annotations

from typing import Any

from nautilus_trader.config import RiskEngineConfig

RESEARCH_RISK_ENGINE_BYPASS = True
RESEARCH_ENGINE_KIND = "nautilus_backtest"
RESEARCH_VALUATION_KIND = "nt_backtest_diagnostic"
#: 标准（非旁路）NT RiskEngine 回测的执行身份；只有这类结果可进入晋级判定。
STANDARD_ENGINE_KIND = "nautilus_backtest"
STANDARD_VALUATION_KIND = "nt_backtest_execution"
STANDARD_SEMANTIC_MODE = "execution_fidelity"


def build_research_risk_engine_config() -> RiskEngineConfig:
    """构造研究专用 RiskEngine 配置；旁路意图集中在唯一入口。"""

    return RiskEngineConfig(bypass=RESEARCH_RISK_ENGINE_BYPASS)


def research_backtest_fields() -> dict[str, Any]:
    """返回研究回测产物的统一元数据。

    ``nt_engine_run=True`` 只表示确实调用了 NT BacktestEngine；
    ``tradable_nav_available=False`` 表示本轮 RiskEngine 旁路结果不能直接
    进入交易净值、排名或晋级。需要晋级时必须另跑标准 RiskEngine 回测。
    """

    return {
        "engine_kind": RESEARCH_ENGINE_KIND,
        "valuation_kind": RESEARCH_VALUATION_KIND,
        "nt_engine_run": True,
        "risk_engine_bypass": RESEARCH_RISK_ENGINE_BYPASS,
        "research_only": True,
        "diagnostic_only": True,
        "tradable_nav_available": False,
        "promotion_allowed": False,
        "promotion_requires": "standard_nt_backtest_risk_engine",
    }


def assert_research_result_not_promotable(result: dict[str, Any]) -> None:
    """阻止旁路研究结果被当作可交易净值消费。"""

    fields = research_backtest_fields()
    for key in (
        "engine_kind",
        "valuation_kind",
        "risk_engine_bypass",
        "research_only",
        "diagnostic_only",
        "nt_engine_run",
        "tradable_nav_available",
        "promotion_allowed",
    ):
        if result.get(key) != fields[key]:
            raise ValueError(
                f"NT 研究回测合同失败: {key}={result.get(key)!r}, 期望 {fields[key]!r}"
            )


def _identity_text(value: Any) -> str:
    return value if isinstance(value, str) else ""


def promotable_backtest_identity(result: dict[str, Any]) -> dict[str, str] | None:
    """返回标准风险执行证据的策略身份；研究/诊断/旁路或缺身份一律返回 ``None``。

    「可晋级证据」= 标准 NT RiskEngine 执行（``execution_fidelity``、未旁路）且
    ``tradable_nav_available=True``；研究诊断产物必须按
    :func:`assert_research_result_not_promotable` 拒绝，不能仅因形状合法就喂入
    晋级布尔。身份取自任务封套与配置，供调用方与本次评估的策略、版本对齐。

    返回值键：``strategy_id`` / ``model_id`` / ``strategy_version``（缺失为空串）。
    """

    manifest = result.get("job_manifest")
    manifest = manifest if isinstance(manifest, dict) else {}
    config = result.get("config")
    config = config if isinstance(config, dict) else {}
    standard = (
        result.get("engine_kind") == STANDARD_ENGINE_KIND
        and result.get("valuation_kind") == STANDARD_VALUATION_KIND
        and result.get("nt_engine_run") is True
        and result.get("risk_engine_bypass") is False
        and result.get("research_only") is False
        and result.get("diagnostic_only") is False
        and result.get("tradable_nav_available") is True
        and manifest.get("engine") == "nt"
        and manifest.get("semantic_mode") == STANDARD_SEMANTIC_MODE
    )
    if not standard:
        return None
    return {
        "strategy_id": _identity_text(manifest.get("strategy_id"))
        or _identity_text(config.get("strategy_id")),
        "model_id": _identity_text(config.get("model_id")),
        "strategy_version": _identity_text(config.get("strategy_version"))
        or _identity_text(result.get("strategy_version"))
        or _identity_text(manifest.get("strategy_version")),
    }


def attach_research_manifest(
    result: dict[str, Any],
    job: dict[str, Any],
    *,
    inputs: list[dict[str, Any]],
    effective_config: dict[str, Any],
) -> dict[str, Any]:
    """研究执行者绑定实际输入与旁路事实；不借标准 NT 输入合同。"""
    from my_trader_pkg.adapters.backtest_reproducibility import attach_job_manifest

    result.update(research_backtest_fields())
    return attach_job_manifest(
        result,
        job,
        engine="nt",
        semantic_mode="nt_research_diagnostic",
        research_input=inputs,
        research_effective_config=effective_config,
    )


__all__ = [
    "RESEARCH_ENGINE_KIND",
    "RESEARCH_RISK_ENGINE_BYPASS",
    "RESEARCH_VALUATION_KIND",
    "STANDARD_ENGINE_KIND",
    "STANDARD_SEMANTIC_MODE",
    "STANDARD_VALUATION_KIND",
    "assert_research_result_not_promotable",
    "build_research_risk_engine_config",
    "promotable_backtest_identity",
    "research_backtest_fields",
    "attach_research_manifest",
]
