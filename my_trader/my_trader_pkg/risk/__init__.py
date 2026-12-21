"""风控模块 (Risk Management)

本目录汇聚所有风控相关守卫与分析组件，按层级组织：

风控分层
--------
**Layer 1 — 硬限制（致命）**:
- ``DailyLossGuard``      : 日内亏损硬限制
- ``NetExposureGuard``    : 净敞口硬限制
- ``EnginePositionGuard`` : 自营仓位硬限制

**Layer 2 — 规则引擎（严重）**:
- ``RiskRuleEngine``      : 参数化规则引擎（JSON/YAML 规则, 热加载）
- ``RiskPipeline``        : 改单/撤单前风控流水线（经 adapters/huaxin/risk_pipeline）

**Layer 2.5~2.9 — 专项守卫**:
- ``SectorExposureGuard``           : 行业/板块暴露限制
- ``ComplianceLimitManager``        : 合规限额管理
- ``InvestmentRestrictionValidator``: 投资限制合规校验
- ``RestrictedListManager``         : 限制名单管理
- ``LiquidityRiskMonitor``          : 流动性风险监控
- ``ComplianceFilingManager``       : 合规备案管理

**Layer 3 — Fat Finger / 熔断**:
- ``FatFingerGuard``      : 胖手指防护
- ``PriceLimitTracker``   : 涨跌停价追踪

**Layer 4 — 分析层**:
- ``RiskAnalytics``       : 实时风险分析（VaR, CVaR, Sharpe, Beta）
- ``ScenarioStressTester``: 情景压力测试
- ``ValuationEngine``     : 估值引擎（MtM / PE / PB / BookValue）

**配置**:
- ``HxRiskEngineConfig``  : 风控引擎配置
- ``ComplianceReport``    : 合规报告生成

预交易检查管道已收敛至权威实现 ``adapters.common.risk_pipeline.RiskPipeline``
（原 ``pre_trade_pipeline`` 薄包装 2026-07-25 移除，决议见
``docs/architecture_decisions/archive/20260725-pre-trade-pipeline-overdue-removal.md``）。

用法::

    from risk import (
        DailyLossGuard,
        NetExposureGuard,
        RiskRuleEngine,
        RiskAnalytics,
        SectorExposureGuard,
    )
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

# 门面改为惰性导出：``import risk.daily_loss_guard`` 不得先跑完全部门面，
# 否则会经根层 shim 绕回同包，触发循环导入。
_EXPORTS: dict[str, tuple[str, str]] = {
    "BaseValuation": (".valuation_model", "BaseValuation"),
    "BookValueValuation": (".valuation_model", "BookValueValuation"),
    "CheckResult": (".compliance_limits", "CheckResult"),
    "ComplianceFilingManager": (".compliance_filing", "ComplianceFilingManager"),
    "ComplianceFilingRecord": (".compliance_filing", "ComplianceFilingRecord"),
    "ComplianceLimitManager": (".compliance_limits", "ComplianceLimitManager"),
    "ComplianceLimitSnapshot": (".compliance_limits", "ComplianceLimitSnapshot"),
    "ComplianceReport": (".compliance_report", "ComplianceReport"),
    "ComplianceSnapshot": (".compliance_limits", "ComplianceLimitSnapshot"),
    "DailyLossGuard": (".daily_loss_guard", "DailyLossGuard"),
    "EnginePositionGuard": (".engine_position_guard", "EnginePositionGuard"),
    "FatFingerGuard": (".fat_finger_guard", "FatFingerGuard"),
    "HxRiskEngineConfig": (".hx_risk_engine_config", "HxRiskEngineConfig"),
    "InstrumentMetadata": (".scenario_stress", "InstrumentMetadata"),
    "InvestmentComplianceSnapshot": (".investment_restrictions", "InvestmentComplianceSnapshot"),
    "InvestmentRestrictionValidator": (
        ".investment_restrictions",
        "InvestmentRestrictionValidator",
    ),
    "LimitConfig": (".compliance_limits", "LimitConfig"),
    "LimitType": (".compliance_limits", "LimitType"),
    "LiquidationStressResult": (".liquidity_risk_monitor", "LiquidationStressResult"),
    "LiquidityCheckResult": (".liquidity_risk_monitor", "LiquidityCheckResult"),
    "LiquidityRiskMetrics": (".liquidity_risk_monitor", "LiquidityRiskMetrics"),
    "LiquidityRiskMonitor": (".liquidity_risk_monitor", "LiquidityRiskMonitor"),
    "LiquiditySnapshot": (".liquidity_risk_monitor", "LiquiditySnapshot"),
    "MarkToMarketValuation": (".valuation_model", "MarkToMarketValuation"),
    "MarketShock": (".scenario_stress", "MarketShock"),
    "NetExposureGuard": (".net_exposure_guard", "NetExposureGuard"),
    "PBValuation": (".valuation_model", "PBValuation"),
    "PEValuation": (".valuation_model", "PEValuation"),
    "PortfolioPosition": (".risk_analytics", "PortfolioPosition"),
    "PositionStressResult": (".scenario_stress", "PositionStressResult"),
    "PriceLimitTracker": (".price_limit_tracker", "PriceLimitTracker"),
    "RestrictedListManager": (".restricted_list", "RestrictedListManager"),
    "RestrictedListSnapshot": (".restricted_list", "RestrictedListSnapshot"),
    "RestrictionCheckResult": (".investment_restrictions", "RestrictionCheckResult"),
    "RestrictionEntry": (".restricted_list", "RestrictionEntry"),
    "RestrictionRule": (".investment_restrictions", "RestrictionRule"),
    "RestrictionType": (".investment_restrictions", "RestrictionType"),
    "RiskAnalytics": (".risk_analytics", "RiskAnalytics"),
    "RiskReport": (".risk_analytics", "RiskReport"),
    "RiskRuleConfigError": (".risk_rule_engine", "RiskRuleConfigError"),
    "RiskRuleContext": (".risk_rule_engine", "RiskRuleContext"),
    "RiskRuleEngine": (".risk_rule_engine", "RiskRuleEngine"),
    "RiskRuleError": (".risk_rule_engine", "RiskRuleError"),
    "RiskRuleEvalError": (".risk_rule_engine", "RiskRuleEvalError"),
    "RuleDefinition": (".risk_rule_engine", "RuleDefinition"),
    "RuleEvaluationResult": (".risk_rule_engine", "RuleEvaluationResult"),
    "ScenarioResult": (".scenario_stress", "ScenarioResult"),
    "ScenarioStressTester": (".scenario_stress", "ScenarioStressTester"),
    "ScenarioType": (".scenario_stress", "ScenarioType"),
    "SectorExposureGuard": (".sector_exposure_guard", "SectorExposureGuard"),
    "SectorExposureSnapshot": (".sector_exposure_guard", "SectorExposureSnapshot"),
    "SectorLimit": (".sector_exposure_guard", "SectorLimit"),
    "SingleCheckResult": (".investment_restrictions", "SingleCheckResult"),
    "StressTestReport": (".scenario_stress", "StressTestReport"),
    "ValuationEngine": (".valuation_model", "ValuationEngine"),
    "ValuationMethod": (".valuation_model", "ValuationMethod"),
    "ValuationResult": (".valuation_model", "ValuationResult"),
    "build_risk_engine_config": (".hx_risk_engine_config", "build_risk_engine_config"),
    "compute_beta": (".risk_analytics", "compute_beta"),
    "compute_cvar": (".risk_analytics", "compute_cvar"),
    "compute_max_drawdown": (".risk_analytics", "compute_max_drawdown"),
    "compute_sharpe_ratio": (".risk_analytics", "compute_sharpe_ratio"),
    "compute_var": (".risk_analytics", "compute_var"),
    "generate_risk_report": (".risk_analytics", "generate_risk_report"),
    "get_compliance_filing_manager": (".compliance_filing", "get_compliance_filing_manager"),
    "get_compliance_limit_manager": (".compliance_limits", "get_compliance_limit_manager"),
    "get_compliance_report": (".compliance_report", "get_compliance_report"),
    "get_engine_position_guard": (".engine_position_guard", "get_engine_position_guard"),
    "get_fat_finger_guard": (".fat_finger_guard", "get_fat_finger_guard"),
    "get_investment_restriction_validator": (
        ".investment_restrictions",
        "get_investment_restriction_validator",
    ),
    "get_liquidity_risk_monitor": (".liquidity_risk_monitor", "get_liquidity_risk_monitor"),
    "get_restricted_list_manager": (".restricted_list", "get_restricted_list_manager"),
    "get_risk_rule_engine": (".risk_rule_engine", "get_risk_rule_engine"),
    "get_sector_exposure_guard": (".sector_exposure_guard", "get_sector_exposure_guard"),
    "load_sector_config_from_env": (".sector_exposure_guard", "load_sector_config_from_env"),
    "reset_fat_finger_guard": (".fat_finger_guard", "reset_fat_finger_guard"),
    "shutdown_engine_position_guard": (".engine_position_guard", "shutdown_engine_position_guard"),
}


def __getattr__(name: str) -> Any:
    spec = _EXPORTS.get(name)
    if spec is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr = spec
    value = getattr(import_module(mod_name, __name__), attr)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))


__all__ = [
    "BaseValuation",
    "BookValueValuation",
    "CheckResult",
    "ComplianceFilingManager",
    "ComplianceFilingRecord",
    "ComplianceLimitManager",
    "ComplianceLimitSnapshot",
    "ComplianceReport",
    "ComplianceSnapshot",
    # Layer 1 — 硬限制
    "DailyLossGuard",
    "EnginePositionGuard",
    # Layer 3
    "FatFingerGuard",
    # Config
    "HxRiskEngineConfig",
    "InstrumentMetadata",
    "InvestmentComplianceSnapshot",
    "InvestmentRestrictionValidator",
    "LimitConfig",
    "LimitType",
    "LiquidationStressResult",
    "LiquidityCheckResult",
    "LiquidityRiskMetrics",
    "LiquidityRiskMonitor",
    "LiquiditySnapshot",
    "MarkToMarketValuation",
    "MarketShock",
    "NetExposureGuard",
    "PBValuation",
    "PEValuation",
    "PortfolioPosition",
    "PositionStressResult",
    "PriceLimitTracker",
    "RestrictedListManager",
    "RestrictedListSnapshot",
    "RestrictionCheckResult",
    "RestrictionEntry",
    "RestrictionRule",
    "RestrictionType",
    # Layer 4 — 分析
    "RiskAnalytics",
    "RiskReport",
    "RiskRuleConfigError",
    "RiskRuleContext",
    # Layer 2 — 规则引擎
    "RiskRuleEngine",
    "RiskRuleError",
    "RiskRuleEvalError",
    "RuleDefinition",
    "RuleEvaluationResult",
    "ScenarioResult",
    "ScenarioStressTester",
    "ScenarioType",
    # Layer 2.5~2.9
    "SectorExposureGuard",
    "SectorExposureSnapshot",
    "SectorLimit",
    "SingleCheckResult",
    "StressTestReport",
    "ValuationEngine",
    "ValuationMethod",
    "ValuationResult",
    "build_risk_engine_config",
    "compute_beta",
    "compute_cvar",
    "compute_max_drawdown",
    "compute_sharpe_ratio",
    "compute_var",
    "generate_risk_report",
    "get_compliance_filing_manager",
    "get_compliance_limit_manager",
    "get_compliance_report",
    "get_engine_position_guard",
    "get_fat_finger_guard",
    "get_investment_restriction_validator",
    "get_liquidity_risk_monitor",
    "get_restricted_list_manager",
    "get_risk_rule_engine",
    "get_sector_exposure_guard",
    "load_sector_config_from_env",
    "reset_fat_finger_guard",
    "shutdown_engine_position_guard",
]
