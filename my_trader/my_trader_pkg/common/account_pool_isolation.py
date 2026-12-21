"""账户/股票池复合键隔离校验。"""

from __future__ import annotations

from typing import Any, Iterable


def validate_account_pool_isolation(records: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """检查账户/池/策略/标的复合键，并对空样本 fail closed。

    ``resource`` 是历史诊断输入的兼容别名；新生产记录必须显式提供
    ``strategy_id`` 和 ``instrument_id``，避免同一账户/池内不同策略串账。
    """
    items = list(records)
    errors: list[str] = []
    keys: set[tuple[str, str, str, str]] = set()
    if not items:
        return {
            "schema_version": "account-pool-isolation.v2",
            "records": 0,
            "composite_keys": 0,
            "errors": ["NO_RECORDS"],
            "isolated": False,
        }
    for item in items:
        account = item.get("account_id")
        pool = item.get("pool_id")
        strategy = item.get("strategy_id")
        instrument = item.get("instrument_id") or item.get("resource")
        # 逐项显式收窄（不用 any(... for ...)：mypy 不收窄生成器表达式里的判断，
        # 那样下面 .strip() 会被判成「对 Any | None 取属性」）。
        if (
            not isinstance(account, str)
            or not account.strip()
            or not isinstance(pool, str)
            or not pool.strip()
            or not isinstance(strategy, str)
            or not strategy.strip()
            or not isinstance(instrument, str)
            or not instrument.strip()
        ):
            errors.append("missing_or_invalid_account_pool_strategy_instrument")
            continue
        account, pool, strategy, instrument = (
            account.strip(),
            pool.strip(),
            strategy.strip(),
            instrument.strip(),
        )
        key = (account, pool, strategy, instrument)
        if key in keys:
            errors.append(f"duplicate_composite_key:{account}:{pool}:{strategy}:{instrument}")
        keys.add(key)
    return {
        "schema_version": "account-pool-isolation.v2",
        "records": len(items),
        "composite_keys": len(keys),
        "errors": sorted(set(errors)),
        "isolated": not errors,
    }


__all__ = ["validate_account_pool_isolation"]
