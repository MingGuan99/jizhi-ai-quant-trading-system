"""账户净值 / 持仓盈亏聚合 —— ``/api/nav`` 与 ``/api/positions/pnl`` 只读端点.

自 ``extras.py`` 第四刀拆出（P2-17 大文件拆分第四批, 2026-10-25; 原净值/持仓盈亏段
位于 ``extras.py`` 2072-2167 行）; 除本文件头外逐字平移. 唯一消费入口是
``web_monitor.routers.extras`` 薄壳的位置化 re-export（名称在壳内原位绑定, 路由经
共用 ``extras_router`` 载体按原注册位置挂载）, 外部禁止直连本模块.

缝约定: 本段无壳缝符号 —— ``_get_data_store`` / ``_to_float`` 为段内自用 helper
（随段平移, 壳内与测试面均无直连补丁）; 数据源经调用期惰性
``from web_monitor.routers import api`` 取 ``api_mod._data_store`` 现值, 测试面对
``_data_store`` 的补丁不受落点影响.
"""

from __future__ import annotations

import math
import time
from typing import Any

from fastapi import Depends

try:
    from ..auth import User, get_current_user
    from ..schemas import NavOut, PositionsPnlOut
    from .extras_router import extras_router
except ImportError:
    from web_monitor.auth import User, get_current_user
    from web_monitor.schemas import NavOut, PositionsPnlOut
    from web_monitor.routers.extras_router import extras_router

# ═══════════════════════════════════════════════════════════════
# 账户净值 / 持仓盈亏聚合 + 系统自检（只读，B 档）
# ═══════════════════════════════════════════════════════════════


def _get_data_store() -> Any | None:
    """懒取 api.py 注入的共享 DataStore 单例（与 pools.py:_quote_store 同范式）。

    惰性 import 避免模块加载期循环引用；DataStore 是 web 进程自有的内存快照
    （由 Engine WS 推送写入），非 Engine 侧守卫单例，直读合法（见 web_monitor/AGENTS.md）。
    """
    try:
        from web_monitor.routers import api as api_mod

        return api_mod._data_store
    except Exception:
        return None


def _dashboard_summary() -> dict[str, Any]:
    """取 live+cache 合并后的 dashboard summary（唯一实现，避免第二份回填逻辑）。

    2026-12-03：engine/trader 断连或资金字段缺失时，api 层会回填 last-known-good
    缓存并标 ``stale``/``as_of``/``data_source``；本模块只消费其结果，不重复实现。
    """
    try:
        from web_monitor.routers import api as api_mod

        return api_mod._dashboard_summary_with_cache()
    except Exception:
        store = _get_data_store()
        return store.get_dashboard_summary() if store is not None else {}


def _to_float(value: Any) -> float:
    """NaN/Inf/非法值安全转 float（0.0 兜底），防 JSON 序列化失败。"""
    try:
        fv = float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0
    return fv if math.isfinite(fv) else 0.0


# response_model_exclude_none=True：``reason`` 只在 available=False 分支、``ts`` 只在
# available=True 分支出现 —— 可空 + 剔除 None 才能逐分支对齐（否则各分支会多吐一个
# ``null`` 键）。同 ``/api/corporate-actions`` 先例。
@extras_router.get(
    "/api/nav",
    summary="账户净值估值",
    response_model=NavOut,
    response_model_exclude_none=True,
)
async def api_nav(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """数据面 = /api/dashboard 的 total_equity / equity（来自 Engine metrics）。

    Engine 离线 / 未推 metrics 且无 last-known-good 缓存 → available:false（不伪造
    nav=0）；有缓存时回填缓存值并以 ``source="cache"`` + ``ts=<快照秒>`` 显式标注
    （NavOut schema 归属另一改动面，暂不能新增 stale 键，故用 source/ts 表达）。
    """
    summary = _dashboard_summary()
    total_equity = summary.get("total_equity")
    equity = summary.get("equity")
    if total_equity is None and equity is None:
        return {
            "available": False,
            "reason": "engine_metrics_unavailable",
            "nav": None,
            "equity": None,
            "total_equity": None,
            "source": "engine",
        }
    nav = _to_float(total_equity) if total_equity is not None else _to_float(equity)
    from_cache = summary.get("data_source") == "cache"
    cached_as_of = summary.get("as_of")
    return {
        "available": True,
        "nav": nav,
        "equity": _to_float(equity) if equity is not None else None,
        "total_equity": _to_float(total_equity) if total_equity is not None else None,
        "source": "cache" if from_cache else "engine",
        "ts": int(cached_as_of)
        if from_cache and isinstance(cached_as_of, (int, float))
        else int(time.time()),
    }


@extras_router.get("/api/positions/pnl", summary="持仓盈亏聚合", response_model=PositionsPnlOut)
async def api_positions_pnl(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """对 get_all_positions() 求和 unrealized/realized；数据源同 /api/positions。

    2026-12-03：DataStore 实时持仓为空（engine data-only / Web 刚重启）时回退
    last-known-good 缓存持仓；live 有持仓仍以 live 为准（不改变既有口径）。
    """
    store = _get_data_store()
    positions = store.get_all_positions() if store is not None else []
    if not positions:
        summary = _dashboard_summary()
        cached_positions = summary.get("positions")
        if summary.get("stale") is True and isinstance(cached_positions, list):
            positions = [p for p in cached_positions if isinstance(p, dict)]
    total_unrealized = 0.0
    total_realized = 0.0
    items: list[dict[str, Any]] = []
    for p in positions:
        upnl = _to_float(p.get("unrealized_pnl"))
        rpnl = _to_float(p.get("realized_pnl"))
        total_unrealized += upnl
        total_realized += rpnl
        items.append(
            {
                "instrument_id": p.get("instrument_id"),
                "side": p.get("side"),
                "quantity": p.get("quantity"),
                "avg_entry_price": p.get("avg_entry_price"),
                "unrealized_pnl": upnl,
                "realized_pnl": rpnl,
            }
        )
    return {
        "available": True,
        "total_unrealized_pnl": round(total_unrealized, 4),
        "total_realized_pnl": round(total_realized, 4),
        "positions": items,
        "count": len(items),
    }
