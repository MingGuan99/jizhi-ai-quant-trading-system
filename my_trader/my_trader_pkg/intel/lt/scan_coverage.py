"""lt_scan 评分覆盖率与价格就绪诊断 (LM-N13b, 2026-11-29)。

**两条不同语义的阈值至此分离**:
- 行情面就绪: ``market_data_sync.feed_freshness`` + ``FEED_COVERAGE_MIN`` (读取侧,
  判末根行情日与样本覆盖率) —— 本模块不消费、不改动;
- 评分覆盖率: 可投域内成功评分只数 / 可投域只数, 阈值单源
  ``IntelConfig.lt_score_coverage_min`` (默认 ``LT_SCORE_COVERAGE_MIN`` = 0.9,
  与迁移前误用值同值 ⇒ 行为等价)。

``with_price_n`` (有行情的可投域只数) 从死变量落为独立 ``price_ready`` 诊断:
``unscored_with_price_n`` 说明「有价但未评分」只数, 与无价不可评区分。分母恒为
可投域, 评分结论不变; 监控只发结构化 WARNING, 不阻断批。
"""

from __future__ import annotations

import logging
from typing import Any

from my_trader_pkg.intel.config import LT_SCORE_COVERAGE_MIN

logger = logging.getLogger("intel.lt.scan_coverage")

# 监控阈值 (不阻断): 覆盖率低于此值 → 覆盖率 WARNING; 结构性不可评占比高于
# 此值 → 结构性 WARNING。与评分拒写闸 ``lt_score_coverage_min`` (默认 0.9) 分层。
SCORE_COVERAGE_WARN_MIN = 0.93
STRUCTURAL_UNSCORED_WARN_MAX = 0.08

# 结构性不可评原因: 输入面缺失导致无法评分 (非评分算法波动)。新增原因时显式登记。
_STRUCTURAL_REASONS = frozenset({"no_factor_pack", "insufficient_factors"})


def score_coverage_min(cfg: Any) -> float:
    """评分覆盖闸阈值: 配置单源优先; 测试替身 cfg 缺字段时回退模块常量。"""
    return float(getattr(cfg, "lt_score_coverage_min", LT_SCORE_COVERAGE_MIN))


def _pack_price(pack: Any) -> Any:
    """因子包内的价格读数; 与迁移前 ``is not None`` 计数口径一致。"""
    if not isinstance(pack, dict):
        return None
    factors = pack.get("factors")
    if not isinstance(factors, dict):
        return None
    pf = factors.get("pf") or {}
    return pf.get("price") if isinstance(pf, dict) else None


def _coverage_warnings(coverage_ratio: float, structural_ratio: float) -> list[dict[str, Any]]:
    """结构化监控告警 (不阻断), 逐条带 code/值/阈值/说明。"""
    warnings: list[dict[str, Any]] = []
    if coverage_ratio < SCORE_COVERAGE_WARN_MIN:
        warnings.append(
            {
                "code": "score_coverage_low",
                "severity": "warning",
                "blocking": False,
                "value": round(coverage_ratio, 4),
                "threshold": SCORE_COVERAGE_WARN_MIN,
                "message": (
                    f"评分覆盖率 {coverage_ratio:.2%} < 监控线 "
                    f"{SCORE_COVERAGE_WARN_MIN:.0%} (不阻断)"
                ),
            }
        )
    if structural_ratio > STRUCTURAL_UNSCORED_WARN_MAX:
        warnings.append(
            {
                "code": "structural_unscored_high",
                "severity": "warning",
                "blocking": False,
                "value": round(structural_ratio, 4),
                "threshold": STRUCTURAL_UNSCORED_WARN_MAX,
                "message": (
                    f"结构性不可评占比 {structural_ratio:.2%} > 监控线 "
                    f"{STRUCTURAL_UNSCORED_WARN_MAX:.0%} (不阻断)"
                ),
            }
        )
    return warnings


def emit_coverage_warnings(warnings: list[dict[str, Any]]) -> None:
    """把结构化监控告警落到日志 (WARNING 级, 不改变批结论)。"""
    for warning in warnings:
        logger.warning("lt_scan 覆盖率监控 WARNING [%s]: %s", warning["code"], warning["message"])


def scan_coverage_diagnostics(
    codes: list[str],
    packed: dict[str, Any],
    *,
    scored_codes: set[str],
    threshold: float,
) -> dict[str, Any]:
    """计算评分覆盖闸判据与诊断计数 (分母恒为可投域, 不改评分行为)。

    返回 ``insufficient`` (是否低于评分覆盖闸)、``warnings`` (监控告警) 与
    ``stats`` (写入批次 stats 与 lt_primary 产物的覆盖诊断块)。
    """
    investable_n = len(codes)
    scored_n = len(scored_codes)
    with_price_n = 0
    unscored_with_price_n = 0
    structural_n = 0
    unscored_by_reason: dict[str, int] = {}
    for code in codes:
        pack = packed.get(code)
        priced = _pack_price(pack) is not None
        with_price_n += int(priced)
        if code in scored_codes:
            continue
        reason = "no_factor_pack" if not isinstance(pack, dict) else "insufficient_factors"
        unscored_by_reason[reason] = unscored_by_reason.get(reason, 0) + 1
        if reason in _STRUCTURAL_REASONS:
            structural_n += 1
        unscored_with_price_n += int(priced)
    coverage_ratio = scored_n / investable_n if investable_n else 1.0
    structural_ratio = structural_n / investable_n if investable_n else 0.0
    price_ready_ratio = with_price_n / investable_n if investable_n else 0.0
    warnings = _coverage_warnings(coverage_ratio, structural_ratio)
    stats = {
        "investable_n": investable_n,
        "scored_n": scored_n,
        "unscored_n": investable_n - scored_n,
        "unscored_by_reason": unscored_by_reason,
        "structural_unscored_n": structural_n,
        "structural_unscored_ratio": structural_ratio,
        "with_price_n": with_price_n,
        "price_ready_ratio": price_ready_ratio,
        "unscored_with_price_n": unscored_with_price_n,
        "coverage_ratio": coverage_ratio,
        "coverage_threshold": threshold,
        "coverage_warnings": warnings,
    }
    return {
        "insufficient": coverage_ratio < threshold,
        "warnings": warnings,
        "stats": stats,
    }


__all__ = [
    "LT_SCORE_COVERAGE_MIN",
    "SCORE_COVERAGE_WARN_MIN",
    "STRUCTURAL_UNSCORED_WARN_MAX",
    "emit_coverage_warnings",
    "scan_coverage_diagnostics",
    "score_coverage_min",
]
