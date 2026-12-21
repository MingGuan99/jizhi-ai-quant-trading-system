"""市场数据 AI 工具集 (Phase 1 S1.2, 2026-05-15).

将平台已有的市场数据查询能力 (MarketDataView / kline_aggregator /
instrument_provider / sector_map) 暴露为 LLM 可调用的标准化工具.

定位
----
- **只读** —— ``side_effect="read"``, 不触发任何写操作
- **延迟分级** —— ``latency_class="read_snapshot"`` (架构 §4.1):
  目前实现走 HFT 进程内单例 + IPC; 未来 Sprint 接 mmap/SHM 后可
  在 AI Service 进程内本地零拷贝读取
- **通道无感** —— ``venue_aware=False``, AI 不感知双通道, 由
  ``venue_router`` 路由 (架构 §4.5)
- **限速** —— 防止 LLM 失控刷查询; 默认 60/min, kline 与 screen 适当放松

工具清单 (8)
============
1. ``get_quote``            —— 当前最优买卖价 + 中间价
2. ``get_orderbook_l2``     —— 十档行情 (基于 rich_quote provider)
3. ``get_kline``            —— OHLCV K 线 (DuckDB/Parquet/xtdata 回落)
4. ``list_kline_symbols``   —— 本地已有 K 线数据的标的列表
5. ``list_instruments``     —— 全市场标的元数据 (含板块/行业/股本)
6. ``screen_stocks``        —— 基于元数据的简单筛选 (市场/板块/行业/ST)
7. ``get_industry``         —— 行业与板块归属
8. ``get_market_status``    —— 交易时段/系统时钟状态 (启发式)

红线对应
========
- R1: 工具不进入 HFT tick 回调; 数据来自既有 NT Cache / 文件缓存
- R2: 工具实现位于 ``python/ai_tools/tools/``, AI Service 与 HFT
  共用同一注册表 (跨进程通过 ``ipc/ai_bridge.py`` 路由)
- R3: 工具不构造 ``Venue("HUAXIN"/"XTQUANT")``; ``InstrumentId`` 永远是
  交易所 venue, 双通道路由透明
"""

from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p
from my_trader_pkg.market.trading_session import (
    is_a_share_trading_session,
    is_trading_day,
)

logger = logging.getLogger("hx.ai_tools.market_data")


# ──────────────────────────────────────────────────────────────────
# 内部辅助
# ──────────────────────────────────────────────────────────────────


def _decimal_to_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        if isinstance(v, Decimal):
            if v.is_nan() or v.is_infinite():
                return None
            return float(v)
        return float(v)
    except Exception:
        return None


def _get_mdv() -> Any | None:
    """获取 MarketDataView 单例 (失败返回 None)."""
    try:
        from my_trader_pkg.market.market_data_view import get_market_data_view

        return get_market_data_view()
    except Exception:
        # G-016: 数据源持续不可用时须 warning 留痕 (与 risk_query._load_pnl_series 同口径).
        logger.warning("MarketDataView 不可用", exc_info=True)
        return None


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _get_quote(*, instrument_id: str, **_: Any) -> dict[str, Any]:
    """返回 instrument_id 当前最优买卖价 + 中间价.

    数据源: NT Cache 的 QuoteTick (经 MarketDataView 包装).
    Cache 未绑定时返回 ``ready=False`` 但 ``success=True`` 让 AI 感知.
    """
    if not instrument_id:
        return _err("instrument_id is required")
    mdv = _get_mdv()
    if mdv is None:
        return _err("market_data_view_unavailable")
    if not mdv.ready:
        return _ok(ready=False, instrument_id=instrument_id, note="NT Cache 未绑定")
    bid_ask = mdv.get_bid_ask(instrument_id)
    mid = mdv.get_price_or_none(instrument_id)
    # G-017: 返回行情年龄 (quote_age_ns) —— 停牌/断流标的返回的最后一笔旧 tick
    # 必须可辨; server_time 是服务器时钟, 判不了 tick 新鲜度.
    age_ns: int | None = None
    if hasattr(mdv, "quote_age_ns"):
        try:
            age_ns = mdv.quote_age_ns(instrument_id)
        except Exception:
            logger.debug("quote_age_ns 不可用", exc_info=True)
    return _ok(
        ready=True,
        instrument_id=instrument_id,
        bid=_decimal_to_float(bid_ask[0]) if bid_ask else None,
        ask=_decimal_to_float(bid_ask[1]) if bid_ask else None,
        mid=_decimal_to_float(mid),
        quote_age_ns=age_ns,
    )


async def _get_orderbook_l2(*, instrument_id: str, depth: int = 10, **_: Any) -> dict[str, Any]:
    """返回 instrument_id 的十档行情 (尽力而为).

    依赖 MarketDataView 的 rich_quote provider (华鑫 Level2 通道注入).
    provider 未注册或返回 None 时返回 ``available=False`` 但 ``success=True``.
    """
    if not instrument_id:
        return _err("instrument_id is required")
    depth = max(1, min(int(depth or 10), 10))
    mdv = _get_mdv()
    if mdv is None:
        return _err("market_data_view_unavailable")
    rq = mdv.get_rich_quote(instrument_id)
    if rq is None:
        return _ok(available=False, instrument_id=instrument_id, note="rich quote 未就绪")

    def _pluck(name: str, idx: int) -> Any:
        # 同时兼容 bid_price_1/ask_price_1 (1-based) 与 bid_prices[0] (list-based)
        attr_single = getattr(rq, f"{name}_{idx + 1}", None)
        if attr_single is not None:
            return _decimal_to_float(attr_single)
        attr_list = getattr(rq, f"{name}s", None)
        if attr_list is not None:
            try:
                return _decimal_to_float(attr_list[idx])
            except Exception:
                return None
        return None

    bids = [
        {"price": _pluck("bid_price", i), "size": _pluck("bid_volume", i)} for i in range(depth)
    ]
    asks = [
        {"price": _pluck("ask_price", i), "size": _pluck("ask_volume", i)} for i in range(depth)
    ]
    last_price = _decimal_to_float(getattr(rq, "last_price", None))
    upper_limit = _decimal_to_float(getattr(rq, "upper_limit", None))
    lower_limit = _decimal_to_float(getattr(rq, "lower_limit", None))
    timestamp_ns = getattr(rq, "timestamp_ns", None)
    return _ok(
        available=True,
        instrument_id=instrument_id,
        depth=depth,
        bids=bids,
        asks=asks,
        last_price=last_price,
        upper_limit=upper_limit,
        lower_limit=lower_limit,
        timestamp_ns=int(timestamp_ns) if isinstance(timestamp_ns, int) else timestamp_ns,
    )


async def _get_kline(
    *,
    instrument_id: str,
    period: str = "1d",
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 480,
    fq: str = "none",
    **_: Any,
) -> dict[str, Any]:
    """OHLCV K 线; 周期支持 1m/5m/15m/30m/60m/1d.

    底层走 本地 Parquet(DuckDB/pyarrow) → xtdata 多级回落；**两段都取不到即返回空**
    （fail-closed，2026-09-28 起）。合成柱默认关闭：仅当该机显式设
    ``MT_MARKET_DATA_KLINE_DEMO_FALLBACK=1``（开发/演示）时才可能返回，届时
    ``source="synthetic"`` 且 ``synthetic_count>0`` 可判别，**不得用于交易决策**。
    ``fq`` 复权类型 none/front/back (G-002: 透传 kline_aggregator, 与前端口径一致;
    默认 none=不复权, 除权除息日附近指标需注意).
    入参非法时直接返回错误 (不抛异常, 让 LLM 感知).
    """
    if not instrument_id:
        return _err("instrument_id is required")
    if fq not in ("none", "front", "back"):
        return _err(f"invalid fq: {fq!r}, expected none/front/back")
    try:
        from my_trader_pkg.market.kline_aggregator import get_kline_bars

        bars = get_kline_bars(
            instrument_id,
            period,
            start_date=start_date,
            end_date=end_date,
            limit=max(1, min(int(limit or 480), 5000)),
            fq=fq,
        )
        # G-001: synthetic 兜底柱在 bar 级有 ``synthetic: true`` 弱标注, LLM 逐根
        # 检查 480+ 根 bar 不可行 —— 工具级聚合 source/synthetic_count, 让「整段
        # 假行情」一眼可辨; 降级文案不得误导 Agent 决策.
        synthetic_count = sum(1 for b in bars if isinstance(b, dict) and b.get("synthetic"))
        if synthetic_count:
            source = "synthetic"
            source_note = (
                f"K 线含合成假数据 ({synthetic_count}/{len(bars)} 根), 仅供演示, "
                "不得用于交易决策; 本地 Parquet 与 xtdata 均无数据时触发"
            )
        elif bars:
            source = "market"
            source_note = None
        else:
            source = "empty"
            source_note = "本地与数据源均无该标的 K 线"
        return _ok(
            instrument_id=instrument_id,
            period=period,
            count=len(bars),
            bars=bars,
            source=source,
            synthetic_count=synthetic_count,
            source_note=source_note,
        )
    except ValueError as e:
        return _err(str(e), instrument_id=instrument_id, period=period)
    except Exception as e:
        logger.exception("get_kline 异常 (%s, %s)", instrument_id, period)
        return _err(f"kline_failed: {e}", instrument_id=instrument_id)


async def _list_kline_symbols(**_: Any) -> dict[str, Any]:
    """返回本地 ``data/quotes/`` 下已有 K 线 Parquet 的标的列表."""
    try:
        from my_trader_pkg.market.kline_aggregator import list_kline_symbols

        symbols = list_kline_symbols()
        return _ok(count=len(symbols), symbols=symbols)
    except Exception as e:
        logger.exception("list_kline_symbols 异常")
        return _err(str(e))


async def _list_instruments(
    *,
    market: str | None = None,
    board: str | None = None,
    industry: str | None = None,
    is_st: bool | None = None,
    limit: int = 200,
    **_: Any,
) -> dict[str, Any]:
    """列出全市场标的 (含元数据), 可按多维度过滤."""
    try:
        from my_trader_pkg.market.instrument_provider import get_instrument_provider
    except Exception as e:
        return _err(f"instrument_provider_unavailable: {e}")

    try:
        full = get_instrument_provider().get_instruments()
    except Exception as e:
        logger.exception("get_instruments 异常")
        return _err(str(e))

    items = full.get("instruments") or []
    if market:
        items = [x for x in items if str(x.get("market", "")).upper() == market.upper()]
    if board:
        items = [x for x in items if str(x.get("board", "")).upper() == board.upper()]
    if industry:
        items = [x for x in items if str(x.get("industry", "")) == industry]
    if is_st is not None:
        items = [x for x in items if bool(x.get("is_st", False)) == bool(is_st)]
    total = len(items)
    limit = max(1, min(int(limit or 200), 5000))
    items = items[:limit]
    return _ok(
        total=total,
        returned=len(items),
        source=full.get("source"),
        cached_at=full.get("cached_at"),
        instruments=items,
    )


async def _screen_stocks(
    *,
    market: str | None = None,
    board: str | None = None,
    industry: str | None = None,
    exclude_st: bool = True,
    limit: int = 50,
    **_: Any,
) -> dict[str, Any]:
    """筛选股票 —— ``list_instruments`` 的便捷封装, 默认排除 ST.

    Phase 1 仅做元数据筛选 (市场/板块/行业/ST); 后续可扩展接 Feature Store
    做 PE/PB/动量/波动率筛选 (Phase 2).
    """
    inner = await _list_instruments(
        market=market,
        board=board,
        industry=industry,
        is_st=False if exclude_st else None,
        limit=int(limit or 50),
    )
    if not inner.get("success"):
        return inner
    return _ok(
        criteria={
            "market": market,
            "board": board,
            "industry": industry,
            "exclude_st": exclude_st,
        },
        total=inner.get("total", 0),
        returned=inner.get("returned", 0),
        instruments=inner.get("instruments", []),
        note="Phase 1 仅基于元数据筛选; 量价/财务因子待 Phase 2 接 Feature Store",
    )


async def _get_industry(*, instrument_id: str, **_: Any) -> dict[str, Any]:
    """返回 instrument_id 的行业 (内置 fallback 表) 和板块归属."""
    if not instrument_id:
        return _err("instrument_id is required")
    try:
        from my_trader_pkg.market.sector_map import get_sector, infer_board

        sector = get_sector(instrument_id)
        board = infer_board(instrument_id)
        venue = instrument_id.split(".")[-1] if "." in instrument_id else None
        # G-029: 内置 sector_map 未匹配返回 "其他" —— 不得当真实行业静默使用
        # (LLM 用于风控/合规分类会产生静默错分).
        matched = bool(sector) and sector != "其他"
        return _ok(
            instrument_id=instrument_id,
            industry=sector if matched else None,
            matched=matched,
            board=board,
            venue=venue,
            source="builtin_sector_map",
            note=(
                "内置 sector_map 未覆盖该标的 (仅约 22 只热门股), 行业为 None; "
                "需真实行业请走 KG / instrument_provider"
            )
            if not matched
            else None,
        )
    except Exception as e:
        logger.exception("get_industry 异常: %s", instrument_id)
        return _err(str(e))


def _is_a_share_trading_session(now: datetime) -> tuple[bool, str]:
    """**兼容薄壳**（2026-09-24 单源化）：真实现在
    ``my_trader_pkg.market.trading_session.is_a_share_trading_session``。

    保留同名函数而非直接 import，是为了让历史 killer 测试的
    ``patch.object(market_data, "_is_a_share_trading_session")`` 继续有效
    （该 patch 依赖「名字是本模块内定义」）—— 行为与共享实现逐字等价。
    """
    return is_a_share_trading_session(now)


async def _get_market_status(**_: Any) -> dict[str, Any]:
    """返回 A 股交易时段状态 (启发式) + 系统时钟.

    返回字段
    --------
    - ``session_open``: bool, 当前是否在交易时段
    - ``session_state``: morning_session / afternoon_session / closed /
      pre_open_auction / post_close_settle / weekend
    - ``server_time``: ISO 格式服务器时间 (Asia/Shanghai)
    - ``mdv_ready``: MarketDataView 是否已绑定 NT Cache
    """
    # G-028: 交易时段判定必须按 Asia/Shanghai, 不得依赖进程本地时区
    # (云端 UTC 容器部署时 datetime.now() 会把上午盘判成凌晨 closed).
    from my_trader_pkg.common.tz_utils import now_cn

    now = now_cn()
    is_open, state = _is_a_share_trading_session(now)
    mdv = _get_mdv()
    return _ok(
        session_open=is_open,
        session_state=state,
        server_time=now.isoformat(timespec="seconds"),
        mdv_ready=bool(mdv and mdv.ready),
        note="启发式: 未接入交易日历, 节假日需结合行情时间戳判断 (时区固定 Asia/Shanghai)",
    )


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """在 Engine / AI Service 启动时注册所有市场数据 AI 工具.

    ``dispatcher`` 参数保留以保持与 ``cash_management.register_all(dispatcher)``
    同一签名, 当前实现不依赖 dispatcher (所有工具走模块单例).
    """
    del dispatcher  # 未使用; 留作未来扩展
    registry = get_tool_registry()

    # ── 1. get_quote ────────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_quote",
            description=(
                "查询单个标的当前最优买卖价与中间价 (mid=(bid+ask)/2). "
                "数据源为 NautilusTrader 内存 Cache, 取自双通道当前激活的行情订阅. "
                "若 Cache 未就绪返回 ready=false. 调用方应配合 server_time 判断行情新鲜度. "
                "属于只读快照查询, 不触达 HFT 热路径."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p(
                        "string",
                        "标的代码, 格式 XXXXXX.SH/SZ/BJ, 例如 600519.SH",
                    ),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "ready": p("boolean", "Cache 是否就绪"),
                    "instrument_id": p("string"),
                    "bid": p("number", "买一价"),
                    "ask": p("number", "卖一价"),
                    "mid": p("number", "中间价"),
                    "quote_age_ns": p("integer", "最新 tick 年龄 (ns), 无 tick 为 None"),
                    "error": p("string"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["行情", "查询", "Quote"],
            rate_limit="120/min",
            cost_estimate={"latency_ms": 5},
        ),
        handler=_get_quote,
    )

    # ── 2. get_orderbook_l2 ─────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_orderbook_l2",
            description=(
                "查询单个标的的十档买卖盘 (Level2). "
                "数据来自华鑫 Level2 通道的 rich quote 数据源; "
                "provider 未注册或非交易时段返回 available=false (success 仍为 true). "
                "支持 depth 1-10, 默认 10."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码 XXXXXX.SH/SZ/BJ"),
                    "depth": p("integer", "档位数 1-10, 默认 10", minimum=1, maximum=10),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "available": p("boolean"),
                    "instrument_id": p("string"),
                    "depth": p("integer"),
                    "bids": p("array", "买盘 [{price, size}, ...]"),
                    "asks": p("array", "卖盘 [{price, size}, ...]"),
                    "last_price": p("number"),
                    "upper_limit": p("number", "涨停价"),
                    "lower_limit": p("number", "跌停价"),
                    "timestamp_ns": p("integer"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["行情", "Level2", "十档"],
            rate_limit="120/min",
            cost_estimate={"latency_ms": 10},
            # 债-19 (2026-09-14): 十档 L2 属高频敏感行情, 收紧到受信角色
            # (research 只读面不再可直接拉取; 与引擎侧 L2 事件推送红线同向)
            rbac_scope=["admin", "agent", "trader"],
        ),
        handler=_get_orderbook_l2,
    )

    # ── 3. get_kline ─────────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_kline",
            description=(
                "查询历史 OHLCV K 线. period 取 1m/5m/15m/30m/60m/1d. "
                "底层数据源依次为本地 DuckDB Parquet → xtdata API → 合成兜底. "
                "fq 复权类型 none/front/back (默认 none=不复权, 与前端口径一致). "
                "返回字段 [{t,o,h,l,c,v}], t 为 ms 时间戳, 升序. "
                "limit 默认 480, 最大 5000. "
                "source 标注数据来源 (market/synthetic/empty), synthetic=合成假数据不得用于交易决策."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码 XXXXXX.SH/SZ/BJ"),
                    "period": p(
                        "string",
                        "周期",
                        enum=["1m", "5m", "15m", "30m", "60m", "1d"],
                        default="1d",
                    ),
                    "start_date": p("string", "起始日期 YYYY-MM-DD (含)"),
                    "end_date": p("string", "截止日期 YYYY-MM-DD (含)"),
                    "limit": p(
                        "integer", "最大返回条数 1-5000", minimum=1, maximum=5000, default=480
                    ),
                    "fq": p(
                        "string",
                        "复权类型 none/front/back",
                        enum=["none", "front", "back"],
                        default="none",
                    ),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "instrument_id": p("string"),
                    "period": p("string"),
                    "count": p("integer"),
                    "bars": p("array", "OHLCV 数组"),
                    "source": p("string", "market / synthetic / empty"),
                    "synthetic_count": p("integer"),
                    "source_note": p("string"),
                    "error": p("string"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["K线", "历史", "OHLCV"],
            rate_limit="60/min",
            cost_estimate={"latency_ms": 200},
        ),
        handler=_get_kline,
    )

    # ── 4. list_kline_symbols ────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_kline_symbols",
            description=(
                "列出本地已有 K 线 Parquet 数据的标的代码. 用于 LLM 选股或回测前确认数据可用性."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "count": p("integer"),
                    "symbols": p("array", items=p("string")),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["K线", "数据可用性"],
            rate_limit="30/min",
        ),
        handler=_list_kline_symbols,
    )

    # ── 5. list_instruments ──────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_instruments",
            description=(
                "列出全市场标的元数据 (代码/名称/市场/板块/行业/总股本/流通股本/ST). "
                "数据源为 xtdata.get_stock_list_in_sector + 本地缓存 (TTL 24h). "
                "支持按 market / board / industry / is_st 过滤. "
                "默认 limit=200, 最大 5000."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "market": p(
                        "string",
                        "市场 SH/SZ/BJ, 不传不过滤",
                        enum=["SH", "SZ", "BJ"],
                    ),
                    "board": p(
                        "string",
                        # E2-411R (PR #3543 追审 2026-08-17): E2-411 修复后
                        # _infer_board 永不产生 "ST" (由 is_st 正交表达),
                        # 枚举残留 "ST" 会引导调用方传 board=ST 恒得空列表。
                        "板块 MAIN/STAR/CHINEXT/BJ (ST 过滤走 is_st 参数)",
                        enum=["MAIN", "STAR", "CHINEXT", "BJ"],
                    ),
                    "industry": p("string", "申万一级行业名称, 例如 银行 / 食品饮料"),
                    "is_st": p("boolean", "是否仅含 (true) 或排除 (false) ST 股"),
                    "limit": p(
                        "integer",
                        "最大返回条数 1-5000",
                        minimum=1,
                        maximum=5000,
                        default=200,
                    ),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer", "过滤后总数"),
                    "returned": p("integer", "本次返回条数"),
                    "source": p("string", "xtdata / fallback / minimal"),
                    "cached_at": p("integer"),
                    "instruments": p("array"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["标的", "universe", "元数据"],
            rate_limit="30/min",
        ),
        handler=_list_instruments,
    )

    # ── 6. screen_stocks ─────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="screen_stocks",
            description=(
                "基于元数据筛选股票 (市场/板块/行业, 默认排除 ST). "
                "便利封装 list_instruments, 适合 LLM 一句话生成候选池. "
                "Phase 1 仅做静态字段筛选; 量价/财务因子筛选待 Phase 2 接 Feature Store."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "market": p(
                        "string",
                        "市场 SH/SZ/BJ",
                        enum=["SH", "SZ", "BJ"],
                    ),
                    "board": p(
                        "string",
                        "板块",
                        enum=["MAIN", "STAR", "CHINEXT", "BJ"],
                    ),
                    "industry": p("string", "行业名称"),
                    "exclude_st": p("boolean", "是否排除 ST, 默认 true", default=True),
                    "limit": p("integer", "最大返回条数", minimum=1, maximum=500, default=50),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "criteria": p("object"),
                    "total": p("integer"),
                    "returned": p("integer"),
                    "instruments": p("array"),
                    "note": p("string"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["选股", "screener", "筛选"],
            rate_limit="30/min",
        ),
        handler=_screen_stocks,
    )

    # ── 7. get_industry ──────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_industry",
            description=(
                "查询单个标的的行业归属与板块. "
                "数据源为内置 sector_map (覆盖约 22 只热门股的申万归类) + 代码段板块推断. "
                "未匹配返回 industry='其他'. 用于风控/合规快速分类."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "instrument_id": p("string", "标的代码 XXXXXX.SH/SZ/BJ"),
                },
                "required": ["instrument_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "instrument_id": p("string"),
                    "industry": p("string"),
                    "matched": p("boolean", "内置 sector_map 是否命中 (未命中 industry=None)"),
                    "board": p("string", "沪主板/科创板/深主板/创业板/北交所/其他"),
                    "venue": p("string", "SH/SZ/BJ"),
                    "source": p("string"),
                    "note": p("string"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["行业", "板块"],
            rate_limit="120/min",
        ),
        handler=_get_industry,
    )

    # ── 8. get_market_status ─────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="get_market_status",
            description=(
                "查询当前 A 股交易时段状态 (启发式, 未接交易日历). "
                "返回 session_open / session_state (morning_session / afternoon_session / "
                "closed / weekend / pre_open_auction / post_close_settle) + 服务器时间 + "
                "MarketDataView Cache 就绪状态."
            ),
            parameters={"type": "object", "properties": {}, "required": []},
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "session_open": p("boolean"),
                    "session_state": p("string"),
                    "server_time": p("string"),
                    "mdv_ready": p("boolean"),
                    "note": p("string"),
                },
            },
            category="market_data",
            latency_class="read_snapshot",
            tags=["交易时段", "时钟"],
            rate_limit="60/min",
        ),
        handler=_get_market_status,
    )

    logger.info("AI 市场数据工具已注册 (8 个)")


__all__ = ["register_all"]
