"""回测标的池与数据目录。"""

from __future__ import annotations

import asyncio
import json
import logging
import math
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

try:
    from my_trader_pkg.ipc import messages as ipc_msgs
    from my_trader_pkg.engine.persistence import BacktestJobRepo

    from ..audit_log import write_audit_log
    from ..auth import User, get_current_user, require_admin
    from ..ipc_bridge import COMMAND_TIMEOUT_SEC, get_bridge
    from ..schemas import BacktestPredefinedUniversesOut
    from .backtest_common import (
        # N-03 (2026-07-21): 基准常量单一来源 (此前裸名引用 → NameError 500)
        _BENCHMARK_SYMBOLS,
        _validate_json_body,
        # R11-A-2: 基准数据目录改惰性函数 (原 import 期常量 CWD 相对/撞只读安装区)
        benchmark_data_dir,
        logger,
    )
except ImportError:
    from web_monitor.auth import User, get_current_user, require_admin
    from web_monitor.schemas import BacktestPredefinedUniversesOut
    from web_monitor.routers.backtest_common import (
        _BENCHMARK_SYMBOLS,
        _validate_json_body,
        benchmark_data_dir,
        logger,
    )

logger = logging.getLogger(__name__)

from web_monitor.public_error import internal_http, public_error_text

backtest_universes_router = APIRouter(tags=["backtest_universes"])


# ── 响应模型（response_model_debt 清偿 2026-10-26 Q18 批）────────────────────
# 降级分支才出现的 ``error`` 键统一可空 + response_model_exclude_none
# （同本文件 /universes/predefined 与 /api/corporate-actions 先例）。


class BacktestUniversesAllOut(BaseModel):
    """来源：GET /api/backtest/universes（三族聚合）。"""

    predefined: list[dict[str, Any]] = Field(description="预定义 universe 列表")
    industries: list[dict[str, Any]] = Field(description="申万一级行业列表")
    concepts: list[dict[str, Any]] = Field(description="热门概念列表")
    error: str | None = Field(default=None, description="聚合失败时的脱敏错误标识")


class BacktestUniversesIndustriesOut(BaseModel):
    """来源：GET /api/backtest/universes/industries。"""

    industries: list[dict[str, Any]] = Field(description="申万一级行业列表")
    error: str | None = Field(default=None, description="查询失败时的脱敏错误标识")


class BacktestUniversesConceptsOut(BaseModel):
    """来源：GET /api/backtest/universes/concepts。"""

    concepts: list[dict[str, Any]] = Field(description="热门概念列表")
    error: str | None = Field(default=None, description="查询失败时的脱敏错误标识")


class BacktestUniversesWarmupOut(BaseModel):
    """来源：POST /api/backtest/universes/warmup（provider 多分支返回键并集）。"""

    warmed_up: bool
    cached: bool | None = None
    duration_sec: float | None = None
    not_connected: bool | None = None
    cooldown: bool | None = None
    in_progress: bool | None = None
    reason: str | None = None
    error: str | None = None


class BacktestUniversesSectorsOut(BaseModel):
    """来源：GET /api/backtest/universes/sectors。"""

    sectors: list[str] = Field(description="板块名列表（xtquant 不可用时为空）")
    source: str = Field(description="数据源：xtquant / xtquant_unavailable / unavailable")
    count: int | None = Field(default=None, description="板块数量（仅成功分支）")
    error: str | None = Field(default=None, description="查询失败时的脱敏错误标识")


class BacktestUniversesPreviewOut(BaseModel):
    """来源：POST /api/backtest/universes/preview（preview_universe 返回键并集）。"""

    symbols: list[Any] = Field(description="前 n 个 symbol")
    total: int = Field(description="全量 symbol 数")
    is_mock: bool = Field(description="是否 stub 占位数据")
    source: str = Field(description="数据源：xtquant/eastmoney/tonghuashun/stub")
    error: str | None = None
    note: str | None = None


class BacktestCatalogStatsOut(BaseModel):
    """来源：GET /api/backtest/catalog/stats（catalog_stats 返回键并集）。"""

    root: str
    n_instruments: int
    n_files: int
    total_bytes: int
    by_data_type: dict[str, Any]
    instruments: list[dict[str, Any]]
    error: str | None = Field(default=None, description="扫描失败时的脱敏错误标识")


class BacktestCatalogDataTypesOut(BaseModel):
    """来源：GET /api/backtest/catalog/data-types。"""

    data_types: list[dict[str, Any]]
    catalog_root: str
    error: str | None = Field(default=None, description="扫描失败时的脱敏错误标识")


class BacktestCatalogBrowseOut(BaseModel):
    """来源：GET /api/backtest/catalog/browse（catalog_browse 返回键）。"""

    symbol: str
    date: str | None = None
    files: list[dict[str, Any]]


class BacktestBenchmarkOut(BaseModel):
    """来源：GET /api/backtest/benchmark/{symbol}（可用与未配置双分支合一）。"""

    symbol: str
    available: bool
    reason: str | None = None
    equity_curve: list[dict[str, Any]] | None = None
    annual_return_pct: float | None = None
    source: str | None = None


class BacktestBenchmarkSeedOut(BaseModel):
    """来源：POST /api/backtest/benchmark/seed。"""

    seeded: list[dict[str, Any]]
    skipped: list[dict[str, Any]]
    count: int
    note: str


@backtest_universes_router.get(
    "/api/backtest/universes",
    response_model=BacktestUniversesAllOut,
    response_model_exclude_none=True,
)
async def backtest_universes_all(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """聚合预定义/行业/概念三族 universe（sectors 走 xtquant 可选，单列于 /sectors）。"""
    try:
        from my_trader_pkg.market.universes import (
            list_concepts,
            list_industries,
            list_predefined_universes,
        )

        return {
            "predefined": list_predefined_universes(),
            "industries": list_industries(),
            "concepts": await asyncio.to_thread(list_concepts),
        }
    except Exception as e:
        logger.warning(f"universes 聚合失败: {e}")
        return {"predefined": [], "industries": [], "concepts": [], "error": "unavailable"}


# response_model_exclude_none=True：``error`` 只在降级分支出现，成功分支键集无
# error —— 可空 + 剔除 None 才能逐分支对齐（同 ``/api/corporate-actions`` 先例）。
@backtest_universes_router.get(
    "/api/backtest/universes/predefined",
    response_model=BacktestPredefinedUniversesOut,
    response_model_exclude_none=True,
)
async def backtest_universes_predefined(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.12: 列出预定义 universe (HS300/ZZ500/CYB50/KCB50/CB_ALL/ETF_ALL/A_STOCK_ALL)."""
    try:
        from my_trader_pkg.market.universes import list_predefined_universes

        return {"universes": list_predefined_universes()}
    except Exception as e:
        logger.warning(f"universes/predefined 失败: {e}")
        # I2-028 (2026-08-16): 200 内嵌 error 脱敏 (异常原文只进日志)
        return {"universes": [], "error": "unavailable"}


@backtest_universes_router.get(
    "/api/backtest/universes/industries",
    response_model=BacktestUniversesIndustriesOut,
    response_model_exclude_none=True,
)
async def backtest_universes_industries(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.12: 列出申万一级行业."""
    try:
        from my_trader_pkg.market.universes import list_industries

        return {"industries": list_industries()}
    except Exception as e:
        logger.warning(f"universes/industries 失败: {e}")
        return {"industries": [], "error": "unavailable"}


@backtest_universes_router.get(
    "/api/backtest/universes/concepts",
    response_model=BacktestUniversesConceptsOut,
    response_model_exclude_none=True,
)
async def backtest_universes_concepts(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.12: 列出热门概念."""
    try:
        from my_trader_pkg.market.universes import list_concepts

        # soak 审计 2026-09-16 (SOAK-1): list_concepts 内含外部源同步 IO
        # (东财分页拉取 + 同花顺有界 join 2s), 直接调会阻塞事件循环
        # (实测单请求 1.2s~4.3s), 卸载到线程池 (D-5 catalog_stats 同款先例).
        return {"concepts": await asyncio.to_thread(list_concepts)}
    except Exception as e:
        logger.warning(f"universes/concepts 失败: {e}")
        return {"concepts": [], "error": "unavailable"}


@backtest_universes_router.post(
    "/api/backtest/universes/warmup",
    response_model=BacktestUniversesWarmupOut,
    response_model_exclude_none=True,
)
async def backtest_universes_warmup(user: User = Depends(require_admin)) -> dict[str, Any]:
    """V2.13: 触发 xtquant 同步板块/指数权重元数据 (一次性, 阻塞几秒).

    在第一次使用 Universe 前调用一次, 让后续 get_index_weight /
    get_stock_list_in_sector 不返回空. xtquant 未连接时返回 not_connected=True.
    """
    try:
        from my_trader_pkg.market.universes_xt import get_provider

        result = await asyncio.to_thread(get_provider().warmup)
        return result
    except Exception as e:
        logger.exception("universes/warmup 失败")
        return {"warmed_up": False, "error": public_error_text(str(e)), "not_connected": True}


@backtest_universes_router.get(
    "/api/backtest/universes/sectors",
    response_model=BacktestUniversesSectorsOut,
    response_model_exclude_none=True,
)
async def backtest_universes_sectors(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.13: 从 xtquant 动态拉取板块列表 (申万行业 + 概念 + 自定义).

    xtquant 不可用时返回空 list, 前端继续用 _INDUSTRIES / _CONCEPTS 静态列表.
    """
    try:
        from my_trader_pkg.market.universes_xt import get_provider

        prov = get_provider()
        # L-12 (audit_miniqmt_findings.md): is_available 已改成非阻塞、首次
        # 访问恒 False (避免 Web polling 阻塞), 不再用它做提前守卫. 改用
        # _disabled 状态位 + list_sectors() 内部 _try_connect 兜底.
        if prov._disabled:
            return {"sectors": [], "source": "xtquant_unavailable"}
        lst = prov.list_sectors()
        if lst is None:
            return {"sectors": [], "source": "xtquant_unavailable"}
        return {"sectors": lst, "source": "xtquant", "count": len(lst)}
    except Exception as e:
        logger.warning(f"universes/sectors 失败: {e}")
        return {"sectors": [], "error": "unavailable", "source": "xtquant_unavailable"}


@backtest_universes_router.post(
    "/api/backtest/universes/preview",
    response_model=BacktestUniversesPreviewOut,
    response_model_exclude_none=True,
)
async def backtest_universes_preview(
    req: Request, user: User = Depends(get_current_user)
) -> dict[str, Any]:
    """V2.12: 给定 universe spec 预览前 N 个 symbol + 总数.

    Body: ``{type: "predefined|industry|concept|custom", value: ..., max_size?: int, n?: int}``
    """
    # L-30 修复 (2026-07-21): 走 wire schema helper.
    body = await _validate_json_body(req, endpoint_name="/api/backtest/universes/preview")
    try:
        from my_trader_pkg.market.universes import UniverseSpec, preview_universe

        # LOW-10 修复 (2026-07-16): max_size 强制 int + 上限 1000, 类型错误返回 400.
        # 旧实现直接把 body.get("max_size") 透传给 UniverseSpec, 非整数 / 超大值
        # 会引发下游 TypeError 或 OOM (前端传 max_size=1e9 时全量展开).
        max_size = body.get("max_size")
        if max_size is not None:
            try:
                max_size = int(max_size)
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail="max_size must be an integer") from e
            if max_size < 1:
                raise HTTPException(status_code=400, detail="max_size must be >= 1")
            max_size = min(max_size, 1000)
        spec = UniverseSpec(
            type=str(body.get("type") or "").strip(),
            value=body.get("value"),
            max_size=max_size,
        )
        n = int(body.get("n", 20))
        if n < 1 or n > 100:
            raise HTTPException(status_code=400, detail="n must be in [1, 100]")
        # soak 审计 2026-09-16 (SOAK-1/SOAK-2): resolve 链含 xtquant RPC 与
        # 同花顺有界 join(2s), 同步调用阻塞事件循环, 卸载到线程池.
        return await asyncio.to_thread(preview_universe, spec, n=n)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except HTTPException:
        # 400 校验异常是 Exception 子类, 须先于兜底分支重抛, 否则退化成 500
        raise
    except Exception as e:
        logger.exception("universes/preview failed")
        raise internal_http(500, "universe_query_failed", e, logger) from e


@backtest_universes_router.get(
    "/api/backtest/catalog/stats",
    response_model=BacktestCatalogStatsOut,
    response_model_exclude_none=True,
)
async def backtest_catalog_stats(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.9.3: Parquet catalog 全局统计 (instrument × data_type × 大小 + 总览)."""
    try:
        from my_trader_pkg.market.historical import catalog_stats
    except ImportError:
        return {
            "root": "",
            "n_instruments": 0,
            "n_files": 0,
            "total_bytes": 0,
            "by_data_type": {},
            "instruments": [],
        }
    try:
        # D-5 (2026-08-04): catalog_stats 全量扫描 catalog (glob symbol=* +
        # 逐文件 stat + 读 parquet footer schema), 属同步重 IO, 必须卸载到
        # 线程池, 不得在事件循环内直接执行 (实测慢扫描冻死全部 API 20+ 分钟).
        return await asyncio.to_thread(catalog_stats)
    except Exception as e:
        logger.warning(f"catalog_stats 查询失败: {e}")
        return {
            "root": "",
            "n_instruments": 0,
            "n_files": 0,
            "total_bytes": 0,
            "by_data_type": {},
            "instruments": [],
            "error": public_error_text(str(e)),
        }


@backtest_universes_router.get(
    "/api/backtest/catalog/data-types",
    response_model=BacktestCatalogDataTypesOut,
    response_model_exclude_none=True,
)
async def backtest_catalog_data_types(user: User = Depends(get_current_user)) -> dict[str, Any]:
    """V2.10.4: 列出后端支持的回测数据类型 + 当前 catalog 是否有该类型数据.

    用于前端 data_type select 显示 "有数据 / 无数据" 标记, 让用户知道
    选了 orderbook_deltas 但 catalog 里没数据时会退回合成数据.

    L3 真实数据 (MBO market-by-order) 接入框架已在 S2.9.4 就绪 (parquet_to_orderbook_deltas),
    需要外部 L3 录制工具产出符合 schema 的 parquet 才能真正回测; 我们没有华鑫 tora MBO
    通道, 此项标 has_data=False 直到接入真实数据源.
    """
    stats: dict[str, Any] = {}
    catalog_error: str | None = None
    try:
        from my_trader_pkg.market.historical import catalog_stats

        # D-5 (2026-08-04): 同 catalog_stats 端点, 同步重 IO 卸载到线程池.
        stats = await asyncio.to_thread(catalog_stats)
    except Exception as e:
        # D-08 (J4 切片6, 2026-10-25): 扫描失败旧实现静默吞掉, 全部 has_data=false
        # 与「确实无数据」在响应上同形, 前端误标「无数据」。对齐本文件 catalog_stats
        # 端点口径: WARNING 留痕 + 响应附 error 字段 (生产经 public_error_text 收敛)。
        logger.warning("catalog data-types 扫描失败, has_data 全部按 false 呈现: %s", e)
        catalog_error = public_error_text(str(e))
    present_dts: set[str] = set(stats.get("by_data_type", {}).keys())

    out: dict[str, Any] = {
        "data_types": [
            {
                "value": "bar",
                "label": "Bar (K 线)",
                "supported": True,
                "has_data": "bar" in present_dts,
                "note": "NT BarType 接收 open/high/low/close/volume",
            },
            {
                "value": "tick",
                "label": "Tick / QuoteTick (逐笔)",
                "supported": True,
                "has_data": "quote_tick" in present_dts or "trade_tick" in present_dts,
                "note": "NT QuoteTick (bid/ask) 或 TradeTick (price/size)",
            },
            {
                "value": "orderbook_deltas",
                "label": "OrderBookDeltas (L2/L3 增量)",
                "supported": True,
                "has_data": "orderbook_deltas" in present_dts,
                "note": "S2.9.4 撮合框架就绪, L3 MBO 真实数据需外部录制",
            },
        ],
        "catalog_root": stats.get("root", ""),
    }
    # D-08: error 只在降级分支出现 (同文件 catalog_stats 端点同款形状)。
    if catalog_error is not None:
        out["error"] = catalog_error
    return out


# 不剔 None：date 键恒在（未指定时值为 null），剔除即缩水。
@backtest_universes_router.get(
    "/api/backtest/catalog/browse",
    response_model=BacktestCatalogBrowseOut,
)
async def backtest_catalog_browse(
    symbol: str,
    date: str | None = None,
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """V2.9.3: 浏览某 symbol (可选 date) 下的所有 parquet 文件 + schema."""
    try:
        from my_trader_pkg.market.historical import catalog_browse
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="historical module unavailable") from exc
    try:
        # D-5 (2026-08-04): catalog_browse glob 全部 date=*/*.parquet 并逐文件
        # 读 parquet footer schema, 属同步重 IO. 在 async handler 内直接调用会
        # 独占事件循环, 实测一次慢扫描冻死全部 API (含 /api/health) 20+ 分钟.
        # 用 asyncio.to_thread 卸载到线程池, 不改业务逻辑与返回契约.
        return await asyncio.to_thread(catalog_browse, symbol, date)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:
        logger.warning(f"catalog_browse 失败: {e}")
        raise internal_http(500, "universe_query_failed", e, logger) from e


# 注: _parse_instrument_list 权威实现在 routers/extras.py (有活调用方), 本文件副本已删


@backtest_universes_router.get(
    "/api/backtest/benchmark/{symbol}",
    response_model=BacktestBenchmarkOut,
    response_model_exclude_none=True,
)
async def backtest_benchmark(symbol: str, user: User = Depends(get_current_user)) -> dict[str, Any]:
    """返回指定基准的标准化权益曲线。

    支持的 symbol: hs300, csi500, csi1000, sz50
    返回: { symbol, available, equity_curve: [{time, value}], annual_return_pct, source }

    ``source`` 透传数据文件自述来源（``"reference"`` = admin 播种的**近似参考值**，
    非真实指数行情；真实采集数据为其它值）。前端据此显式标注，避免把参考值当行情读。
    """
    symbol = symbol.strip().lower()
    if symbol not in _BENCHMARK_SYMBOLS:
        raise HTTPException(
            status_code=400,
            detail=f"不支持的基准 symbol: {symbol!r}，支持: {', '.join(sorted(_BENCHMARK_SYMBOLS))}",
        )

    file_path = benchmark_data_dir() / f"{symbol}.json"
    if not file_path.is_file():
        # R11-A-2: 原文案「请先运行数据采集」指向一条**不存在**的采集通道（全仓无
        # 该入口），客户照做只会扑空。如实报「未配置」。
        return {
            "symbol": symbol,
            "available": False,
            "reason": "基准数据未配置",
        }

    try:
        raw = json.loads(file_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as e:
        logger.warning(f"benchmark 数据读取失败 ({symbol}): {e}")
        return {
            "symbol": symbol,
            "available": False,
            "reason": "基准数据读取失败",
        }

    equity_curve = raw.get("equity_curve", [])
    annual_return_pct = raw.get("annual_return_pct", 0.0)

    return {
        "symbol": symbol,
        "available": True,
        "equity_curve": equity_curve,
        "annual_return_pct": annual_return_pct,
        "source": str(raw.get("source", "")),
    }


@backtest_universes_router.post(
    "/api/backtest/benchmark/seed",
    response_model=BacktestBenchmarkSeedOut,
)
async def backtest_benchmark_seed(user: User = Depends(require_admin)) -> dict[str, Any]:
    """生成**近似参考值**基准文件（基于公开统计口径的年化收益率估算）。

    数据来源：中证指数公司公开历史统计的近似年化收益率。
    **本质是近似参考值，非真实指数行情** —— 曲线是按固定年化率复利外推出来的
    合成序列（``source="reference"``），不是任何指数的真实历史点位/收益率。
    仅供 UI 演示与回测对比参考，不可作为投资决策依据。需 admin 权限。

    R11-A-2: 落盘目录由 ``benchmark_data_dir()`` 解析（env ``MT_BENCHMARK_DATA_DIR``
    → 缺省 ``terminal_state_root()/data/benchmarks``），不再写 CWD 相对的
    ``data/benchmarks``（发行形态下那会落进只读安装区）。
    """
    from datetime import UTC
    from datetime import datetime as _dt

    data_dir = benchmark_data_dir()
    data_dir.mkdir(parents=True, exist_ok=True)

    # 基于公开历史统计的参考年化收益率（近 10 年近似）
    reference_rates: dict[str, float] = {
        "hs300": 0.052,
        "csi500": 0.068,
        "csi1000": 0.085,
        "sz50": 0.041,
    }

    # 基准起始时间戳 —— 固定锚点 2020-01-01 00:00:00 UTC (J4-12, 2026-09-22:
    # 原注释「3 年前的 1 月 1 日」与硬编码漂移, 注释随时间失真; 实际口径为
    # 固定起始 + n_days=756 个交易日外推, 产物 source=reference 仅作 UI 演示)。
    start_ts = 1577836800  # 2020-01-01 00:00:00 UTC

    seeded: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    for symbol, annual_rate in reference_rates.items():
        file_path = data_dir / f"{symbol}.json"
        if file_path.exists():
            try:
                existing_source = str(
                    json.loads(file_path.read_text(encoding="utf-8")).get("source", "")
                )
            except Exception:
                existing_source = ""
            if existing_source and existing_source != "reference":
                # 真实采集数据禁止被参考假数据覆盖 (无备份, 覆盖即失真)
                skipped.append({"symbol": symbol, "reason": f"existing source={existing_source!r}"})
                continue
        n_days = 756  # 3 年交易日
        equity_curve: list[dict[str, Any]] = []
        for i in range(n_days):
            time_ms = (start_ts + i * 86400) * 1000
            years = i / 252
            value = round(math.pow(1 + annual_rate, years), 6)
            equity_curve.append({"time": time_ms, "value": value})

        data = {
            "symbol": symbol,
            "equity_curve": equity_curve,
            "annual_return_pct": round(annual_rate * 100, 2),
            "source": "reference",
            "note": "近似参考值（公开统计口径），非真实指数行情",
            "generated_at": _dt.now(UTC).isoformat(),
        }
        file_path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        seeded.append({"symbol": symbol, "annual_return_pct": data["annual_return_pct"]})

    try:
        from web_monitor.audit_log import write_audit_log

        write_audit_log(
            "BACKTEST_BENCHMARK_SEED",
            {"seeded": seeded, "skipped": skipped},
        )
    except Exception:  # 审计失败不阻断响应, 但留日志
        logger.warning("benchmark seed 审计日志写入失败")
    return {
        "seeded": seeded,
        "skipped": skipped,
        "count": len(seeded),
        # R11-A-2: 生成物**是近似参考值而非真实行情**，前端展示必须显式标注。
        "note": "近似参考值（公开统计口径），非真实指数行情",
    }
