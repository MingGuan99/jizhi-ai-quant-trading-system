"""华鑫条件单 Actor 行情 / 事件入口的 wire 转换 helper（G-5 拆分自 conditional_orders.py）.

``ConditionalOrderActor`` 在 ``_on_order`` / ``_on_quote`` 入口需要把 NT 事件 / 行情
tick 转成内部 wire dict，并从 ``MarketDataView`` 回填 last_price 字段。
这些函数完全不触碰 ``ConditionalOrderManager`` / ``ConditionalOrderActor`` 的任何实例
状态（只 mutate 传入的 wire dict 并只读 MDV singleton），故下沉为独立无状态模块。

``conditional_orders.py`` 仍 import 回这两个名字，``_on_order`` / ``_on_quote`` 调用点与
公共 API 零改动。行为逐字不变。
"""

from __future__ import annotations

import logging
import math
from typing import Any

from my_trader_pkg.adapters.quote_extras_cache import get_extras

logger = logging.getLogger(__name__)


def _event_to_dict(event: Any) -> dict[str, Any] | None:
    """NT 事件 → dict. 委托给 nt_event_utils.nt_event_to_dict."""
    from my_trader_pkg.common.nt_event_utils import nt_event_to_dict

    return nt_event_to_dict(event)


def _apply_last_price(wire: dict[str, Any], lp: Any) -> None:
    """有效 last_price (>0 有限值) 写入 wire; 无效静默跳过 (两路富化共用)."""
    if lp is None:
        return
    try:
        v = float(lp)
        if math.isfinite(v) and v > 0:
            wire["last_price"] = v
    except (TypeError, ValueError):
        logger.debug("条件单 wire last_price 转换失败按跳过富化继续: lp=%r", lp, exc_info=True)
        pass


def _enrich_wire_with_limit_fields(wire: dict[str, Any], mdv: Any = None) -> None:
    """回填 last_price —— extras 缓存优先, mdv 有界 RPC 只作未命中回落.

    NT QuoteTick 经 nt_event_to_dict 转换后只剩 bid/ask，没有 last_price。
    ConditionalOrderManager.on_quote 以 ``tick["last_price"]`` 为价格驱动，
    缺失则整条 on_quote 早返回，移动止损永不 trail/触发。

    Phase 7（NT 迁移）：upper_limit / lower_limit / is_suspended 回填随
    simple-PRICE 行情触发（process_simple_quote）删除，本函数仅保留 last_price。

    R4-05 FIX: mdv 参数由调用方缓存传入，避免每次 on_quote 重复查找 singleton.

    全推吞吐修复 (2026-08-28, py-spy 实锤): 本函数挂在 actor 的
    ``msgbus.subscribe("data.quotes.*")`` 通配上, 全推带宽下每秒数千条 quote
    逐条走 ``mdv.get_rich_quote`` → ``xtdata.get_full_tick`` 有界 RPC
    (daemon 线程 + join, 超时上限秒级), 且整个链路跑在 NT DataEngine
    ``_run_data_queue`` 即引擎 asyncio 主循环内 —— 主循环被逐 tick 阻塞,
    心跳广播 / IPC 命令应答 / snapshot 全部饿死 (Web 端表现为
    「snapshot 拉取超时」)。改为**先读进程内 ``quote_extras_cache``**:
    适配器发布每条 tick 前刚写过 (``xtdata_client._convert_and_handle_inner``
    → ``set_extras``), 键即交易所 venue 形 "600000.SH", O(1) 无 RPC;
    未命中 (合成行情 / 非 xtdata 源) 才回落旧 mdv 路径。

    棘轮注 (code_debt_silent_swallow 本文件基线=1): extras 读取走模块级
    import + 免守卫调用 (纯字典读, 键守卫在 get_extras 内); 浮点转换收敛为
    _apply_last_price 单点 (两路共用, 本文件 pass-only 处理器保持 1 个)。
    """
    inst = wire.get("instrument_id")
    if not inst:
        return
    if wire.get("last_price") is not None:
        # 已有 last_price 无需富化 (旧实现此处也会白走一次回查)。
        return
    snap = get_extras(str(inst))
    if snap is not None:
        _apply_last_price(wire, snap.get("last_price"))
        return
    # extras 未命中回落: 保留旧 mdv 语义 (合成行情等非 xtdata 源)。
    # R4-05 FIX: 使用缓存的 mdv 引用，避免重复查找 singleton
    if mdv is None or mdv is False:
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view

            mdv = get_market_data_view()
        except Exception:
            return
        if mdv is None or mdv is False:
            return
    try:
        rich = mdv.get_rich_quote(inst)
    except Exception:
        return
    if rich is None:
        return
    # P0-004 FIX: NT QuoteTick 无 last_price —— on_quote 缺它即整条早返回。
    _apply_last_price(wire, getattr(rich, "last_price", None))
