"""池节点的财务来源展示投影（RD-N08）。

只读已发布产物 ``payload.meta.financial`` 中的 as-of、滞后与来源，原样透传到目录节点
与成员节点；不参与降级、发布或准入判定，缺失或形态非法一律给 ``None``，不推断健康。
"""

from __future__ import annotations

from typing import Any

_KEYS = (
    "financial_as_of",
    "lag_trading_days",
    "max_lag_trading_days",
    "source",
    "degraded",
    "note",
)


def financial_display(meta: dict[str, Any]) -> dict[str, Any] | None:
    """从池读取元数据的原产物载荷取财务证据白名单字段。"""
    payload = meta.get("payload")
    payload_meta = payload.get("meta") if isinstance(payload, dict) else None
    evidence = payload_meta.get("financial") if isinstance(payload_meta, dict) else None
    if not isinstance(evidence, dict):
        return None
    return {key: evidence.get(key) for key in _KEYS}
