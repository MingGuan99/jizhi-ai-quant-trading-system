"""申万行业补件的失败板块采集与校验（从 supplemental_inputs 拆出，控制单文件行数）。"""

from __future__ import annotations

from typing import Any


def capture_sw1_industry(market: Any, xtdata: Any) -> tuple[dict[str, str], dict[str, str]]:
    """采集申万板块成员；单板块异常记名后继续，其余板块照常封存。"""
    from .limit_inputs import sw1_industry_by_symbol

    failed: dict[str, str] = {}
    mapping = sw1_industry_by_symbol(
        symbols=list(market.codes), xtdata=xtdata, failed_sectors=failed
    )
    return mapping or {}, failed


def build_limit_specs(
    market: Any, business_day: Any, industry_by_code: Any, failures: Any
) -> dict[str, Any]:
    """按封存口径构建涨停池输入（行业映射与失败板块一并透传）。"""
    from .limit_inputs import build_limit_inputs

    return build_limit_inputs(
        market, business_day, industry_by_code=industry_by_code, failed_sectors=failures
    )


def build_industry_specs(
    market: Any, business_day: Any, industry_by_code: Any, observed_at: str, failures: Any
) -> dict[str, Any]:
    """独立封存申万一级映射；与涨停池构建各自失败、互不覆盖。"""
    from .limit_inputs import build_industry_inputs

    return build_industry_inputs(
        market,
        business_day,
        industry_by_code=industry_by_code,
        source_observed_at=observed_at,
        failed_sectors=failures,
    )


def merge_failed_sectors(raw: Any, merged: dict[str, str]) -> dict[str, str]:
    if raw is None:
        return merged
    if not isinstance(raw, dict) or any(
        not isinstance(key, str) or not key or not isinstance(value, str) or not value
        for key, value in raw.items()
    ):
        raise ValueError("SDK 补件行业板块失败记录非法")
    for sector, reason in raw.items():
        # 同日多份采集对同一板块原因可能不同；保留首份记录，不因提示性原因中止其余数据集。
        merged.setdefault(sector, reason)
    return merged
