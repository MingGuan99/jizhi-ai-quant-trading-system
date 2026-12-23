"""首页实盘权益曲线采样（DataStore 资金入口的唯一写入方）。

2026-12-11 现场：首页「权益曲线 0 点 / 等待权益数据…」—— ``DataStore._equity_curve``
只有读取端（``/api/dashboard``、绩效/风控视图），全仓库无任何写入方，曲线恒空。
现由 ``EVT_DASHBOARD_METRICS``（唯一资金入口）按 ``EQUITY_SAMPLE_INTERVAL_MS``
节流采样：首点立即落，其后每间隔一点；无有效总权益（trader 未接入 / 资产回调空窗）
的 tick 不造点，避免把「无数据」画成 0 权益断崖。点格式
``{time: epoch 毫秒, value: 总权益, pnl: 策略总盈亏}`` 与前端 ``EquityPoint`` 一致。
"""

from __future__ import annotations

import math
import time
from collections import deque
from collections.abc import Iterable
from typing import Any

# dashboard tick 约 1Hz，逐 tick 落点会让 1440 点环形缓冲只覆盖 24 分钟；
# 按分钟采样可覆盖一整天。与前端 stores/app.ts 的同名常量同值。
EQUITY_SAMPLE_INTERVAL_MS: int = 60_000


def _finite(v: Any) -> float | None:
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return None
    fv = float(v)
    return fv if math.isfinite(fv) else None


def sample_equity_point(
    curve: deque[dict[str, Any]],
    metrics: dict[str, Any],
    strategy_pnls: Iterable[Any],
) -> bool:
    """按节流把本 tick 的总权益追加进 ``curve``；返回是否落点。调用方负责加锁。"""
    value = _finite(metrics.get("total_equity"))
    if value is None or value <= 0:
        return False
    now_ms = int(time.time() * 1000)
    if curve:
        last_ms = _finite(curve[-1].get("time"))
        if last_ms is not None and now_ms - last_ms < EQUITY_SAMPLE_INTERVAL_MS:
            return False
    pnl = sum((p for p in (_finite(x) for x in strategy_pnls) if p is not None), 0.0)
    curve.append({"time": now_ms, "value": round(value, 4), "pnl": round(pnl, 4)})
    return True
