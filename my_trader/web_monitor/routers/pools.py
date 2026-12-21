"""股票池只读目录 + 仿真部署写入 (SPEC 2026-08-23).

读路径: catalog / members / member / funnel / diff / evidence.
写路径只允许 ``IntelConfig.deployed_dir`` (禁写 high_pool).
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
from types import SimpleNamespace
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from web_monitor.quote_basis import quote_basis as _quote_basis
from web_monitor.quote_basis import quote_timestamp_ns as _quote_timestamp_ns

from web_monitor.audit_log import write_audit_log
from web_monitor.auth import User, get_current_user, require_admin
from web_monitor.pool_input_status import annotate_input_publication

logger = logging.getLogger(__name__)

pools_router = APIRouter(tags=["pools"])

_LIMIT_DEFAULT = 200
_LIMIT_MAX = 500


def _http(exc: Exception) -> HTTPException:
    from my_trader_pkg.intel.pools_ui import PoolUiError

    if isinstance(exc, PoolUiError):
        return HTTPException(status_code=exc.status, detail=exc.message)
    # 非业务异常: 原文进响应体会泄漏内部路径, 统一脱敏 (细节靠日志)
    return HTTPException(status_code=500, detail="internal error")


# B2-02 (J4 batch2A 2026-10-24): universe_summary / cohort_evidence 对内部异常
# ``except Exception: return {"available": False, "reason": str(exc)}``（pools_ui
# 分析层），库路径 / SQL / OSError 原文会经本路由原样回传。已知业务降级文案白名单
# 放行；其余 reason（含切片6 固定 reason「本地库读取失败」——按 J4 契约钉测收敛为
# 结构化码）一律收敛，原文只进日志（与 K1-012/013、_http 同口径）。
# 24h 审计 2026-10-25 补一条：store 层健康路径的正常业务态「无当日可投域快照」
# （read_universe_summary 空行分支，库健康仅该日无快照）——被改写会把正常态
# 误标库故障并刷不实 WARNING。
_ANALYTICS_SAFE_REASONS = frozenset(
    {"无本地库", "周度 cohort 尚未积累 (样本不足)", "无当日可投域快照"}
)


def _sanitize_analytics_degradation(endpoint: str, body: Any) -> Any:
    """universe/cohorts 降级体脱敏：非白名单 reason 一律替换为结构化码。"""
    if not isinstance(body, dict) or body.get("available") is not False:
        return body
    reason = body.get("reason")
    if isinstance(reason, str) and reason in _ANALYTICS_SAFE_REASONS:
        return body
    logger.warning("pools/%s: 降级原因含内部细节, 已替换为结构化码: %r", endpoint, reason)
    body["reason"] = "local_db_unavailable"
    return body


#: 行情帧口径（盘中/收盘/跨日旧帧）唯一实现见 web_monitor.quote_basis。


def _quote_store() -> Any | None:
    try:
        from web_monitor.routers import api as api_mod

        return api_mod._data_store
    except Exception:
        return None


def _quote_for(instrument_id: str | None) -> Any | None:
    store = _quote_store()
    if store is None or not instrument_id:
        return None
    try:
        return store.get_quote(instrument_id)
    except Exception:
        return None


def _valid_limit_price(quote: Any | None, field: str) -> float | None:
    """行情里的涨/跌停价：只认有限正数，缺失 / 0 / 负数 / NaN / Inf 一律视为不可得。

    引擎推进行情仓库的行情不带涨跌停（xtdata 扩展字段不含，wire 缺省 0.0 或 -1.0）；
    快照旁路的涨跌停来自合约详情回填，详情超时、闸门拒绝或等锁超时都会留空。
    缺值不得当成「未涨停」放行（``upstream_parse_zero_guard.md``：无效值不得静默降零）。
    """
    raw = getattr(quote, field, None) if quote is not None else None
    # 只收数值；字符串占位（如 "--"）、None、bool 都不是价格。
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    value = float(raw)
    if not math.isfinite(value) or value <= 0:
        return None
    return value


def _is_st_name(name: str | None) -> bool:
    # 前缀锚定: 子串匹配会把任何含 "ST" 字母的英文名误标 watch
    return bool(re.match(r"^(\*|S\*|S)?ST", (name or "").upper()))


def _optional_lrm_watch(instrument_id: str) -> str | None:
    """LRM 仅在已有样本时提示；Web 空单例 / sample_count=0 不参与判定。"""
    try:
        from my_trader_pkg.risk.liquidity_risk_monitor import get_liquidity_risk_monitor

        metrics = get_liquidity_risk_monitor().get_metrics(instrument_id)
        if metrics.sample_count <= 0:
            return None
        if 0 < metrics.avg_daily_turnover < 1_000_000:
            return "流动性不足"
    except Exception as exc:
        logger.info("可投性: LRM 不可用: %s", exc)
    return None


_COMPLIANCE_SKIP_REASONS = ("总市值不可用", "非有限值", "价格不可用", "无法获取标的价格")


def _optional_compliance_watch(
    instrument_id: str, *, precheck_shares: int = 100, quote: Any | None = None
) -> str | None:
    """选池触限提示：只用公开 snapshot/check；基建失败不黄、不改绿。

    precheck_shares: 预检名义 = 现价×股数 (与 _assess_tradability 同参数化口径).
    quote: 调用方已取到的行情（快照补齐的成分不在行情仓库里）；缺省读行情仓库。
    """
    try:
        from my_trader_pkg.risk.compliance_limits import get_compliance_limit_manager

        mgr = get_compliance_limit_manager()
        snap = mgr.snapshot()
        if int(getattr(snap, "total_limits", 0) or 0) <= 0:
            return None
        if quote is None:
            quote = _quote_for(instrument_id)
        last = float(getattr(quote, "last_price", 0) or 0) if quote is not None else 0.0
        if last <= 0:
            return None
        result = mgr.check(
            instrument_id=instrument_id, market_value=last * precheck_shares, side="BUY"
        )
        reason = (getattr(result, "reason", None) or "") + " ".join(
            getattr(result, "WARNINGS", None) or []
        )
        if any(token in reason for token in _COMPLIANCE_SKIP_REASONS):
            return None
        if not result.allowed:
            return (result.reason or "投资合规限额")[:80]
        warnings = getattr(result, "WARNINGS", None) or []
        if warnings or getattr(result, "severity", "") == "warning":
            return (warnings[0] if warnings else result.reason or "投资合规限额")[:80]
    except Exception as exc:
        logger.info("可投性: 合规限额不可用: %s", exc)
    return None


def _assess_tradability(
    instrument_id: str | None,
    *,
    name: str | None = None,
    precheck_shares: int = 100,
    fallback_quote: Any | None = None,
) -> dict[str, Any]:
    """选池阶段可投性: 取不到通道显示未知; 无行情红; 全过才绿.

    precheck_shares: 合规限额预检名义 = 现价×股数 (参数化, 调用方可按实际
    建仓目标名义调整; 默认 100 股=最小探测单位, 2026-08-28 用户裁决参数化).
    fallback_quote: 行情仓库没有该标的时使用的快照行情（见 ``_snapshot_quotes_for``）；
    仓库里有行情时始终以仓库为准，只有仓库行情缺涨停价时才借用快照的涨停价。

    涨停价不可得（仓库与快照都没有有效值）时不判可投：其余检查都放行则结果为
    「未知 / 涨停价不可得」；其余检查已命中观察 / 禁买的照常返回该结果。
    跌停价不参与买入可投判定（跌停时买单可成交），缺失不影响结果。
    """
    if not instrument_id:
        return {"state": "unknown", "label": "未知", "reasons": ["交易所未解析"]}
    try:
        from my_trader_pkg.risk.restricted_list import RestrictionType, get_restricted_list_manager

        mgr = get_restricted_list_manager()
        result = mgr.check(instrument_id=instrument_id, side="BUY")
        rtype = (result.details or {}).get("restriction_type")
        if not result.allowed:
            label = "禁买"
            if rtype == RestrictionType.WATCH.value or rtype == "WATCH":
                label = "观察名单"
            return {
                "state": "blocked" if label == "禁买" else "watch",
                "label": label,
                "reasons": [result.reason or label],
            }
        if mgr.is_watched(instrument_id):
            return {
                "state": "watch",
                "label": "观察名单",
                "reasons": [mgr.get_restriction_reason(instrument_id) or "观察名单"],
            }
    except Exception as exc:
        logger.info("可投性: 限制名单不可用: %s", exc)
        return {"state": "unknown", "label": "未知", "reasons": ["限制名单不可用"]}

    display_name = name or ""
    # 行情仓库（引擎推送）与快照旁路是两条独立来源：引擎离线时快照仍可评估，
    # 只有两条都取不到才判「未知」。
    store = _quote_store()
    quote = _quote_for(instrument_id)
    from_snapshot = quote is None and fallback_quote is not None
    if from_snapshot:
        quote = fallback_quote
    if quote is None:
        if store is None:
            return {"state": "unknown", "label": "未知", "reasons": ["行情通道未接入"]}
        return {"state": "unknown", "label": "未知", "reasons": ["无当日行情"]}
    last = float(getattr(quote, "last_price", 0) or 0)
    basis = _quote_basis(quote)
    if last <= 0 or basis is None:
        return {"state": "blocked", "label": "停牌或无行情", "reasons": ["停牌或行情过期"]}

    def _result(state: str, label: str, reasons: list[str]) -> dict[str, Any]:
        result: dict[str, Any] = {"state": state, "label": label, "reasons": reasons}
        if basis == "close":
            # 收盘后按当日最后一帧评估：只在该口径下显式标注，盘中结果保持原形状。
            result["basis"] = "close"
        return result

    upper = _valid_limit_price(quote, "upper_limit")
    if upper is None and not from_snapshot:
        # 仓库行情不带涨跌停：借快照（合约详情回填）的涨停价，现价仍以仓库为准。
        upper = _valid_limit_price(fallback_quote, "upper_limit")
    if upper is not None and last >= upper * 0.995:
        return _result("watch", "涨停无法买入", ["涨停无法买入"])
    qname = display_name or getattr(quote, "name", None) or ""
    if _is_st_name(str(qname)):
        return _result("watch", "ST", ["ST 标的"])
    lrm = _optional_lrm_watch(instrument_id)
    if lrm:
        return _result("watch", "流动性不足", [lrm])
    turnover = float(getattr(quote, "turnover", 0) or 0)
    if turnover > 0 and turnover < 1_000_000:
        return _result("watch", "流动性不足", ["成交额偏低"])
    if from_snapshot:
        # 快照行情不在行情仓库里，须显式带给限额预检；仓库行情沿用原调用形态。
        limit_hit = _optional_compliance_watch(
            instrument_id, precheck_shares=precheck_shares, quote=quote
        )
    else:
        limit_hit = _optional_compliance_watch(instrument_id, precheck_shares=precheck_shares)
    if limit_hit:
        return _result("watch", "投资合规限额", [limit_hit])
    if upper is None:
        return _result("unknown", "未知", ["涨停价不可得"])
    return _result("ok", "可投", [])


_SNAPSHOT_FALLBACK_BATCH = 500


def _snapshot_quotes_for(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """行情仓库没有的成分（或仓库行情缺涨停价），用 Web 进程的 xtdata 快照旁路补齐行情
    （同步，供线程池调用）。

    行情仓库只收引擎为「前端关注标的」推送的行情；股票池页面不再让引擎逐只关注全部
    成分（引擎的运行期行情注册有上限，超出部分永远没有行情），成分行情改由
    ``get_full_tick`` 一次取回。这里只读、不订阅、不经引擎。

    跨日旧帧（停牌、上周残留）不采用；收盘后当日最后一帧按 close 口径采用，
    避免 19:00 之后整池退化成「未知」。旁路不可用或失败时返回空，调用方照旧显示未知。
    """
    missing: list[str] = []
    seen: set[str] = set()
    for row in rows:
        instrument_id = row.get("instrument_id")
        if not isinstance(instrument_id, str) or not instrument_id or instrument_id in seen:
            continue
        seen.add(instrument_id)
        if row.get("tradability") is not None:
            continue
        # 仓库缺行情，或仓库行情缺涨停价（引擎推送的行情不带涨跌停）都要快照补齐。
        store_quote = _quote_for(instrument_id)
        if store_quote is None or _valid_limit_price(store_quote, "upper_limit") is None:
            missing.append(instrument_id)
    if not missing:
        return {}
    # 通道适配器只允许经 extras 的快照入口读取（import-linter 分层合同）；惰性导入避开
    # 路由模块间的导入环。
    from .extras import read_quote_snapshots

    out: dict[str, Any] = {}
    for start in range(0, len(missing), _SNAPSHOT_FALLBACK_BATCH):
        batch = missing[start : start + _SNAPSHOT_FALLBACK_BATCH]
        try:
            snapshots = read_quote_snapshots(batch)
        except Exception as exc:
            logger.info("可投性: 快照旁路读取失败: %s", exc)
            break
        if snapshots is None:
            break
        for instrument_id, snapshot in snapshots.items():
            if not isinstance(snapshot, dict):
                continue
            quote = SimpleNamespace(**snapshot)
            if _quote_timestamp_ns(quote) <= 0 or _quote_basis(quote) is None:
                continue
            out[str(instrument_id)] = quote
    return out


def _attach_tradability(
    rows: list[dict[str, Any]], *, fallback_quotes: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        if item.get("tradability") is None:
            instrument_id = item.get("instrument_id")
            fallback_quote = None
            if fallback_quotes and isinstance(instrument_id, str):
                fallback_quote = fallback_quotes.get(instrument_id)
            item["tradability"] = _assess_tradability(
                instrument_id,
                name=item.get("name"),
                fallback_quote=fallback_quote,
            )
        item.pop("raw", None)
        out.append(item)
    return out


def _filter_tradability(rows: list[dict[str, Any]], tradability: str) -> list[dict[str, Any]]:
    if not tradability:
        return rows
    wanted = {p.strip() for p in tradability.split(",") if p.strip()}
    return [r for r in rows if (r.get("tradability") or {}).get("state") in wanted]


def _filter_members(
    rows: list[dict[str, Any]],
    *,
    grade: str,
    admitted: str,
    needs_review: str,
    veto: str,
) -> list[dict[str, Any]]:
    out = rows
    if grade:
        wanted = {p.strip().upper() for p in grade.split(",") if p.strip()}
        out = [r for r in out if str(r.get("grade") or "").upper() in wanted]
    if admitted in {"true", "false", "1", "0"}:
        want = admitted in {"true", "1"}
        out = [r for r in out if bool(r.get("admitted")) is want]
    if needs_review in {"true", "false", "1", "0"}:
        want = needs_review in {"true", "1"}
        out = [r for r in out if bool(r.get("needs_review")) is want]
    if veto in {"true", "false", "1", "0"}:
        want = veto in {"true", "1"}
        out = [r for r in out if bool(r.get("veto")) is want]
    return out


def _live_gate_label() -> str:
    from my_trader_pkg.env_utils import env_str

    allow = env_str("MT_LIVE_TRADING_ALLOW", "").strip() == "1"
    return "live" if allow else "dry-run"


@pools_router.get("/api/pools/catalog", response_model=dict[str, Any])
async def pools_catalog(
    date: str = Query(default=""),
    lane: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, catalog, parse_biz_date

    try:
        d = parse_biz_date(date) if date.strip() else None
        body = await asyncio.to_thread(catalog, d, lane=lane or None)
        nodes = await asyncio.to_thread(
            annotate_input_publication, body["nodes"], parse_biz_date(body["date"])
        )
        return {**body, "nodes": nodes}
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/members", response_model=dict[str, Any])
async def pools_members(
    pool: str = Query(default=""),
    date: str = Query(default=""),
    limit: int = Query(default=_LIMIT_DEFAULT, ge=1, le=_LIMIT_MAX),
    offset: int = Query(default=0, ge=0),
    tradability: str = Query(default=""),
    grade: str = Query(default=""),
    admitted: str = Query(default=""),
    needs_review: str = Query(default=""),
    veto: str = Query(default=""),
    snapshot_quotes: bool = Query(default=False),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """池成分。

    ``snapshot_quotes``：行情仓库没有行情（或缺涨停价）的成分，改用 xtdata 快照旁路
    评估可投性（股票池页面当日视图开启；缺省关闭 = 只认行情仓库，缺涨停价判未知）。
    """
    from my_trader_pkg.intel.pools_ui import (
        PoolUiError,
        attach_sim_holders,
        load_current_members,
        load_members,
        parse_biz_date,
    )

    if not pool.strip():
        raise HTTPException(status_code=400, detail="pool 为必填字段")
    try:
        if date.strip():
            d = parse_biz_date(date)
            loaded = await asyncio.to_thread(load_members, pool.strip(), d)
        else:
            loaded = await asyncio.to_thread(load_current_members, pool.strip())
            d = parse_biz_date(loaded["node"]["use_biz_date"])
    except PoolUiError as exc:
        raise _http(exc) from exc
    # 只认显式 True：路由函数被直接调用时缺省值是 Query 对象（恒真），不得误开旁路。
    if snapshot_quotes is True:
        # 逐只合约详情回填涨跌停是秒级同步调用，放线程池，不占事件循环。
        fallback_quotes = await asyncio.to_thread(_snapshot_quotes_for, loaded["members"])
        rows = _attach_tradability(loaded["members"], fallback_quotes=fallback_quotes)
    else:
        rows = _attach_tradability(loaded["members"])
    # 跨户持仓索引的收集在内部逐户跑 tasklist 探活（~秒级），冷缓存时一次全量
    # 收集可达 ~10s —— 挪线程池避免占住事件循环（2026-09-15 股票池超时根因之二）。
    rows = await asyncio.to_thread(attach_sim_holders, rows, d)
    rows = _filter_members(
        rows, grade=grade, admitted=admitted, needs_review=needs_review, veto=veto
    )
    rows = _filter_tradability(rows, tradability)
    total = len(rows)
    page = rows[offset : offset + limit]
    counts = {"ok": 0, "watch": 0, "blocked": 0, "unknown": 0}
    for r in rows:
        st = (r.get("tradability") or {}).get("state") or "unknown"
        if st in counts:
            counts[st] += 1
    annotated = await asyncio.to_thread(annotate_input_publication, [loaded["node"]], d)
    return {
        "node": annotated[0],
        "members": page,
        "total": total,
        "limit": limit,
        "offset": offset,
        "tradability_counts": counts,
    }


@pools_router.get("/api/pools/member", response_model=dict[str, Any])
async def pools_member(
    code: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, member_trace, parse_biz_date

    if not code.strip():
        raise HTTPException(status_code=400, detail="code 为必填字段")
    try:
        body = await asyncio.to_thread(
            member_trace, code.strip(), parse_biz_date(date) if date.strip() else None
        )
    except PoolUiError as exc:
        raise _http(exc) from exc
    body["pools"] = _attach_tradability(body.get("pools") or [])
    body["tradability"] = _assess_tradability(body.get("instrument_id"))
    return body


@pools_router.get("/api/pools/funnel", response_model=dict[str, Any])
async def pools_funnel(
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, funnel, parse_biz_date

    try:
        # B2-03 (J4 batch2A 2026-10-24): 与同文件 catalog/members/evidence/diff/
        # universe/cohorts 口径一致，池 parquet/JSON 读卸载 worker 线程。
        # RD-09：省略日期走默认视图（逐池使用日 T + 来源日 D），与目录/成员页同口径。
        return await asyncio.to_thread(funnel, parse_biz_date(date) if date.strip() else None)
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/diff", response_model=dict[str, Any])
async def pools_diff(
    left: str = Query(default=""),
    right: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, diff_pools, parse_biz_date

    if not left.strip() or not right.strip():
        raise HTTPException(status_code=400, detail="left 与 right 为必填字段")
    try:
        body = await asyncio.to_thread(
            diff_pools, left.strip(), right.strip(), parse_biz_date(date) if date.strip() else None
        )
    except PoolUiError as exc:
        raise _http(exc) from exc
    for key in ("entered", "stayed", "exited"):
        body[key] = _attach_tradability(body[key])
    return body


@pools_router.get("/api/pools/evidence", response_model=dict[str, Any])
async def pools_evidence(
    pool: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, evidence, parse_biz_date

    if not pool.strip():
        raise HTTPException(status_code=400, detail="pool 为必填字段")
    try:
        from my_trader_pkg.intel.pools_ui import (
            capacity_vs_turnover,
            cohort_performance,
            load_current_members,
            load_members,
            position_overlap,
        )

        explicit_day = parse_biz_date(date) if date.strip() else None
        body = await asyncio.to_thread(evidence, pool.strip(), explicit_day)
        # 默认视图的使用日取自证据节点，后续持仓/队列/容量与之同日。
        d = explicit_day or parse_biz_date(body["date"])
        store = _quote_store()
        positions = None
        quote_lookup = None
        nav = None
        nav_fallback = False
        if store is not None:

            def _lookup(inst: str | None) -> Any | None:
                return _quote_for(inst)

            quote_lookup = _lookup
            try:
                positions = store.get_all_positions()
            except Exception:
                positions = None
            # NAV 口径 (2026-08-28 裁决): 优先引擎总权益 (含现金, 半仓时容量
            # 占比不被高估), 引擎指标缺失才回退持仓市值合计
            try:
                metrics = store.get_engine_metrics() or {}
                te = metrics.get("total_equity") or metrics.get("equity")
                if te is not None:
                    nav = float(te)
            except Exception:
                nav = None
            if nav is None:
                # J-B2 (2026-09-17 清账): 回退口径不含现金 → 容量占比高估。
                # meta 显式标注 + WARNING, 前端/消费方可区分降级口径与引擎真值。
                nav_fallback = True
                logger.warning(
                    "pools/evidence: 引擎总权益缺失, NAV 回退持仓市值合计(不含现金), "
                    "容量占比为高估口径: pool=%s date=%s",
                    pool.strip(),
                    d,
                )
                try:
                    for pos in positions or []:
                        mv = pos.get("market_value") or pos.get("notional")
                        if mv is not None:
                            nav = (nav or 0.0) + float(mv)
                except Exception:
                    nav = None
        if nav_fallback:
            body.setdefault("meta", {})["nav_fallback_positions_only"] = True
        if explicit_day is None:
            members = (await asyncio.to_thread(load_current_members, pool.strip()))["members"]
        else:
            members = (await asyncio.to_thread(load_members, pool.strip(), d))["members"]
        # viewer 脱敏: 持仓重叠明细 (具体票/数量) 仅 trade 权限可见, 其余只给计数
        body["position_overlap"] = position_overlap(members, positions, detail=user.can_trade)
        body["cohort"] = await asyncio.to_thread(
            cohort_performance, pool.strip(), d, quote_lookup=quote_lookup
        )
        body["capacity"] = capacity_vs_turnover(members, d=d, portfolio_nav=nav)
        return body
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/universe", response_model=dict[str, Any])
async def pools_universe(
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """可投域规模/排除分布/覆盖率 (股票池建设 SPEC 20260824 §7).

    P2-38 扩面：内部已改只读短命连接（不构造 IntelStore），此处再经
    asyncio.to_thread 卸载，事件循环不被库初始化/锁等待阻塞。
    """
    from my_trader_pkg.intel.pools_ui import PoolUiError, parse_biz_date, universe_summary

    try:
        return _sanitize_analytics_degradation(
            "universe", await asyncio.to_thread(universe_summary, parse_biz_date(date))
        )
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/cohorts", response_model=dict[str, Any])
async def pools_cohorts(
    layer: str = Query(default=""),
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """淘汰 cohort 周度统计 (股票池建设 SPEC 20260824 §9.2, 池证据抽屉数据源).

    P2-38 扩面：内部只读短命连接 + 这里 to_thread 卸载（同 /api/pools/universe）。
    """
    from my_trader_pkg.intel.pools_ui import PoolUiError, cohort_evidence, parse_biz_date

    try:
        return _sanitize_analytics_degradation(
            "cohorts",
            await asyncio.to_thread(
                cohort_evidence, parse_biz_date(date), layer=layer.strip() or None
            ),
        )
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/dsh_review_status", response_model=dict[str, Any])
async def pools_dsh_review_status(
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    """DSH 中级池评审状态（《前端UI与DSH集成接缝_SPEC_20260828.md》裁-C，只读心跳）。

    权威源 = 17:30 dsh_midpool_review 任务的心跳文件（与 intel_batch_watchdog 同源
    口径），不拉评审全文。心跳缺失/解析失败如实上报 unknown，不抛错。
    """
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    result: dict[str, Any] = {"state": "unknown", "note": "无评审心跳", "deep_exists": False}
    hb = cfg.heartbeat_dir / "midpool_review.json"
    try:
        payload = json.loads(hb.read_text(encoding="utf-8-sig"))
    except (OSError, ValueError):
        logger.debug("pools: midpool_review 心跳缺失或不可解析")
        return result
    result.update(
        {
            "date": payload.get("date", ""),
            "state": payload.get("state", "unknown"),
            "note": payload.get("note", ""),
            "ts": payload.get("ts", ""),
        }
    )
    biz_date = str(payload.get("date", "") or "")
    if biz_date:
        # 24h 审计补3 (2026-08-29): biz_date 白名单校验 —— 心跳为本地文件但可被
        # 同机进程投毒, 含路径分隔符的 date 会让 f"skip_{biz_date}.json" 拼出
        # ../ 段, 借本端点探测 data_dir 之外的任意文件存在性并回显其内容。
        # 复用 pools_ui.parse_biz_date 单源 (YYYYMMDD 严格口径, 与
        # pools_deploy_previous 同源), 非法即停探测。
        from my_trader_pkg.intel.pools_ui import PoolUiError, parse_biz_date

        try:
            parse_biz_date(biz_date)
        except PoolUiError:
            logger.warning("pools: midpool 心跳 biz_date 非法 (%r), 跳过路径探测", biz_date)
            return result
        skip = cfg.data_dir / "mid_pool" / f"skip_{biz_date}.json"
        try:
            skip_payload = json.loads(skip.read_text(encoding="utf-8-sig"))
        except (OSError, ValueError):
            logger.debug("pools: midpool skip 标记缺失或不可解析")
        else:
            result["skip_reason"] = skip_payload.get("reason", "")
        deep = cfg.data_dir / "mid_pool_deep" / f"mid_pool_deep_{biz_date}.json"
        result["deep_exists"] = deep.is_file()
    return result


@pools_router.get("/api/pools/deploy/previous", response_model=dict[str, Any])
async def pools_deploy_previous(
    date: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, parse_biz_date, previous_deploy_diff

    _ = user
    try:
        # B2-03: 同步 IO 口径与同文件一致（to_thread 卸载）。
        return await asyncio.to_thread(previous_deploy_diff, parse_biz_date(date))
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.get("/api/pools/deploy/preview", response_model=dict[str, Any])
async def pools_deploy_preview(
    pool: str = Query(default=""),
    date: str = Query(default=""),
    mode: str = Query(default="replace"),
    codes: str = Query(default=""),
    user: User = Depends(get_current_user),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, parse_biz_date, preview_deploy

    _ = user

    if not pool.strip():
        raise HTTPException(status_code=400, detail="pool 为必填字段")
    try:
        picked = [c for c in codes.split(",") if c.strip()] if codes.strip() else None
        # B2-03: 同步 IO 口径与同文件一致（to_thread 卸载）。
        return await asyncio.to_thread(
            preview_deploy,
            pool.strip(),
            parse_biz_date(date),
            codes=picked,
            mode=mode or "replace",
        )
    except PoolUiError as exc:
        raise _http(exc) from exc


@pools_router.post("/api/pools/deploy/review", response_model=dict[str, Any])
async def pools_deploy_review(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import (
        HashConflict,
        PoolUiError,
        approve_deployed,
        parse_biz_date,
    )
    from web_monitor.routers.backtest_common import _validate_json_body

    body = await _validate_json_body(
        req,
        {
            "date": (str, False, None),
            "expected_hash": (str, True, lambda v: bool(str(v).strip())),
        },
        endpoint_name="/api/pools/deploy/review",
    )
    try:
        payload = await asyncio.to_thread(
            approve_deployed,
            d=parse_biz_date(str(body.get("date") or "")),
            operator=user.username,
            expected_hash=str(body.get("expected_hash") or ""),
        )
    except HashConflict as exc:
        write_audit_log(
            "POOL_DEPLOY_REVIEW",
            {"operator": user.username},
            success=False,
            error=exc.message,
        )
        raise _http(exc) from exc
    except PoolUiError as exc:
        write_audit_log(
            "POOL_DEPLOY_REVIEW",
            {"operator": user.username},
            success=False,
            error=exc.message,
        )
        raise _http(exc) from exc
    except Exception as exc:  # 落盘 OSError 等兜底: 生效动作失败必须留审计痕
        write_audit_log(
            "POOL_DEPLOY_REVIEW",
            {"operator": user.username},
            success=False,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise
    write_audit_log(
        "POOL_DEPLOY_REVIEW",
        {"operator": user.username, "version": payload.get("version")},
        success=True,
    )
    return {"ok": True, "deployed": payload}


@pools_router.post("/api/pools/deploy", response_model=dict[str, Any])
async def pools_deploy(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import (
        HashConflict,
        PoolUiError,
        is_deploy_default_member,
        load_members,
        parse_biz_date,
        write_deployed,
    )
    from web_monitor.routers.backtest_common import _validate_json_body

    body = await _validate_json_body(
        req,
        {
            "pool_id": (str, True, lambda v: bool(str(v).strip())),
            "mode": (str, False, lambda v: str(v) in {"replace", "union"}),
            "date": (str, False, None),
            "codes": (list, False, None),
            "expected_hash": (str, False, None),
            "note": (str, False, None),
            "source_content_hash": (str, False, None),
            "tradability_overrides": (list, False, None),
        },
        endpoint_name="/api/pools/deploy",
    )
    source_pool_id = str(body["pool_id"]).strip()
    mode = str(body.get("mode") or "replace")
    try:
        d = parse_biz_date(str(body.get("date") or ""))
        # 口径 (2026-08-28): 默认名单与溯源哈希取部署时刻 today 快照 (用户所见),
        # d 仅作生效日传入 write_deployed —— 与写方锁内校验口径一致
        today = parse_biz_date("")
        source = await asyncio.to_thread(load_members, source_pool_id, today)
        server_source_hash = str(source["node"].get("content_hash") or "")
        client_source_hash = str(body.get("source_content_hash") or "")
        if client_source_hash and client_source_hash != server_source_hash:
            # 来源摘要以服务端当刻重读的节点为准，客户端不一致即乐观锁冲突。
            raise HashConflict("source_content_hash 与服务端来源不一致")
        raw_codes = body.get("codes")
        if raw_codes is None:
            codes = [r["code"] for r in source["members"] if is_deploy_default_member(r)]
        else:
            codes = [str(c) for c in raw_codes]
        overrides = [str(x) for x in (body.get("tradability_overrides") or [])]
        payload = await asyncio.to_thread(
            write_deployed,
            source_pool_id=source_pool_id,
            d=d,
            codes=codes,
            mode=mode,
            operator=user.username,
            expected_hash=str(body["expected_hash"]) if body.get("expected_hash") else None,
            note=str(body.get("note") or ""),
            tradability_overrides=overrides,
            live_gate=_live_gate_label(),
            source_content_hash=server_source_hash,
        )
    except HashConflict as exc:
        write_audit_log(
            "POOL_DEPLOY",
            {"pool_id": source_pool_id, "operator": user.username},
            success=False,
            error=exc.message,
        )
        raise _http(exc) from exc
    except PoolUiError as exc:
        write_audit_log(
            "POOL_DEPLOY",
            {"pool_id": source_pool_id, "operator": user.username},
            success=False,
            error=exc.message,
        )
        raise _http(exc) from exc
    except Exception as exc:
        write_audit_log(
            "POOL_DEPLOY",
            {"pool_id": source_pool_id, "operator": user.username},
            success=False,
            error=str(exc),
        )
        raise
    write_audit_log(
        "POOL_DEPLOY",
        {
            "pool_id": source_pool_id,
            "operator": user.username,
            "codes_n": len(payload.get("codes") or []),
            "mode": mode,
            "version": payload.get("version"),
        },
        success=True,
    )
    return {"ok": True, "deployed": payload}


@pools_router.post("/api/pools/deploy/revoke", response_model=dict[str, Any])
async def pools_deploy_revoke(
    req: Request,
    user: User = Depends(require_admin),
) -> dict[str, Any]:
    from my_trader_pkg.intel.pools_ui import PoolUiError, parse_biz_date, revoke_deployed
    from web_monitor.routers.backtest_common import _validate_json_body

    body = await _validate_json_body(
        req,
        {"date": (str, False, None)},
        endpoint_name="/api/pools/deploy/revoke",
    )
    try:
        d = parse_biz_date(str(body.get("date") or ""))
        result = await asyncio.to_thread(revoke_deployed, d=d, operator=user.username)
    except PoolUiError as exc:
        write_audit_log(
            "POOL_DEPLOY_REVOKE",
            {"operator": user.username},
            success=False,
            error=exc.message,
        )
        raise _http(exc) from exc
    except Exception as exc:
        write_audit_log(
            "POOL_DEPLOY_REVOKE",
            {"operator": user.username},
            success=False,
            error=str(exc),
        )
        raise
    write_audit_log(
        "POOL_DEPLOY_REVOKE",
        {"operator": user.username, "date": result.get("date")},
        success=True,
    )
    return {"ok": True, **result}


__all__ = ["pools_router"]
