"""ms 跨泳道移交 (SPEC 20260909 §8.5, 2026-09-10 补缺).

- ms.core 趋势型持仓满 3 个月、趋势未破但催化兑现完毕、产业逻辑中线化 →
  提示移交 mt.watch (人工复核, 重签 hypothesis + 止损口径切换);
- mt.watch / lt.watch 标的出现短窗加速 (连续涨停 / RPS 短窗跃升) →
  进 ms.scan 监控并提示, 核心池归属不自动变更;
- 移交全部走人工审批 + pool_admission_log 留痕 (本模块只出提示, 不自动改池;
  监控提示落 ``ms_dir/monitor/ms_transfer_monitor_YYYYMMDD.json`` 供 ms_scan /
  ms_trend 打标, 打标不改评分、不改池成员 —— 同 §14-4「只打标不加分」精神).
  打标落点唯一权威 = 池文件 ``entries[].reviews`` 段 (``ms_transfer`` 键,
  ms_scan 与 ms_trend 同径); **禁止**落 ``ms_scores.payload`` —— payload 整行
  进 ``review_binding.score_hash``, 标签一变同日 ``cmd_approve`` 即误报
  ``review_binding_changed`` (2026-09-11 审计 N12 裁决)。

纯函数为主; store 读取集中在装配函数, 历史输入显式注入 (测试友好).
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.market.trading_session import is_trading_day_strict, previous_trading_day

logger = logging.getLogger("intel.ms.transfer")

_DEF_TREND_MONTHS = 3
_DEF_LIMIT_UP_HINT = 2
_DEF_RPS60_MIN = 85.0  # RPS 短窗跃升阈值 (§6.2 trend_surge 用 RPS120≥85, 短窗取 60 日同阈, 标定域)
# RPS60 横截面最小样本数 (2026-09-11 审计 C1): 分位基准必须是可投域全市场,
# 样本过少时分位不稳 → 不产出触发 (诚实降级)
_DEF_RPS_MIN_CROSS_SECTION = 50


def _add_months(d: _dt.date, months: int) -> _dt.date:
    """日期加自然月 (月同日对齐; 目标月无该日 → 取该月最后一日)."""
    total = d.month - 1 + months
    year = d.year + total // 12
    month = total % 12 + 1
    if month == 12:
        last = 31
    else:
        last = (d.replace(year=year, month=month + 1, day=1) - _dt.timedelta(days=1)).day
    return _dt.date(year, month, min(d.day, last))


def _parse_day(value: Any) -> _dt.date | None:
    """ISO 串 (可带时间) → date; 缺值/不可解析 → None (调用侧跳过, 不猜)."""
    try:
        return _dt.date.fromisoformat(str(value or "")[:10])
    except ValueError:
        return None


def _months_since(entered_at: Any, biz_date: _dt.date) -> int | None:
    """入池至给定日期的自然月数 (展示用; 判据走 ``_add_months`` 月同日对齐)."""
    text = str(entered_at or "")[:10]
    try:
        entered = _dt.date.fromisoformat(text)
    except ValueError:
        return None
    if biz_date < entered:
        return 0
    return (biz_date.year - entered.year) * 12 + (biz_date.month - entered.month)


def _limit_up_streak(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    code: str,
    biz_date: _dt.date,
) -> int:
    """code 截至 biz_date 的**连续**涨停天数 (当日未涨停/无行 → 0; PIT).

    SPEC §8.5 口径 = 「连续涨停」; 旧实现是窗口累计计数 (docstring 写「近 5 个
    交易日」而实际遍历整窗 8 日), 板间断的票会误触发 (2026-09-11 审计 C2).
    """
    streak = 0
    day = biz_date
    while day in board_by_day and is_trading_day_strict(day):
        hit = any(str(r.get("code")) == code and r.get("is_limit_up") for r in board_by_day[day])
        if not hit:
            break
        streak += 1
        day = previous_trading_day(day)
    return streak


def ms_to_mt_suggestions(
    st: Any,
    biz_date: _dt.date,
    *,
    trend_months: int = _DEF_TREND_MONTHS,
) -> list[dict[str, Any]]:
    """ms.core 趋势型满月数 → 提示移交 mt.watch (§8.5).

    满月判据 = 「月同日对齐」(入池日 + N 个自然月, 目标月无该日取月末), 旧实现
    按月差整数相减, 2026-06-28 → 2026-09-01 即计 3 个月 (实际仅 ~65 天),
    边界偏差大 (2026-09-11 审计 C5).
    返回 [{code, entered_at, months, reason}] — 提示供人工复核, 不改池.
    """
    out: list[dict[str, Any]] = []
    for e in st.ms_pool_entries(layer="core", active_only=True):
        if str(e.get("path_type") or "") != "trend_surge":
            continue
        entered_day = _parse_day(e.get("entered_at"))
        entered_raw = str(e.get("entered_at") or "")[:10]
        months = _months_since(e.get("entered_at"), biz_date)
        if months is None or entered_day is None:
            logger.debug("ms.core 条目 entered_at 不可解析, 满月提示跳过: %r", entered_raw)
            continue
        due = _add_months(entered_day, trend_months)
        if biz_date < due:
            continue
        out.append(
            {
                "code": str(e["code"]),
                "entered_at": entered_raw,
                "months": months,
                "due_at": due.isoformat(),
                "reason": (
                    f"趋势型入池 {entered_raw} 满 {trend_months} 个自然月 ({due.isoformat()}): "
                    "人工复核 — 若趋势未破但催化兑现完毕/产业逻辑中线化 → 移交 mt.watch "
                    "(重签 hypothesis + 止损口径切换)"
                ),
            }
        )
    return out


def mt_lt_to_ms_suggestions(
    st: Any,
    biz_date: _dt.date,
    *,
    limit_up_hint: int = _DEF_LIMIT_UP_HINT,
    board_by_day: dict[_dt.date, list[dict[str, Any]]] | None = None,
) -> list[dict[str, Any]]:
    """mt.watch / lt.watch 短窗加速 (连续涨停) → 提示进 ms.scan 监控 (§8.5).

    同码同时挂 mt/lt.watch 时只留 mt 一条 (与 rps 路径同口径, 防重复打标被
    last-wins 覆盖 — 2026-09-11 审计 C4).
    返回 [{code, source_lane, limit_up_streak, reason}] — 核心池归属不自动变更,
    只进 ms.scan 监控候选.
    """
    if board_by_day is None:
        board_by_day = {}
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for lane, getter in (
        ("mt", lambda: st.mt_pool_entries(layer="watch", active_only=True)),
        ("lt", lambda: st.lt_pool_entries(layer="watch", active_only=True)),
    ):
        for e in getter():
            code = str(e["code"])
            if code in seen:
                continue
            seen.add(code)
            days = _limit_up_streak(board_by_day, code=code, biz_date=biz_date)
            if days < limit_up_hint:
                continue
            out.append(
                {
                    "code": code,
                    "source_lane": lane,
                    "limit_up_streak": days,
                    "reason": (
                        f"{lane}.watch 连续涨停 {days} 天 ≥{limit_up_hint} (短窗加速): "
                        "提示进 ms.scan 监控, 核心池归属不自动变更 (人工复核后走审批留痕)"
                    ),
                }
            )
    return out


def _watch_codes(st: Any) -> list[tuple[str, str]]:
    """(lane, code) 清单: mt.watch ∪ lt.watch 活跃条目 (去重保序)."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for lane, getter in (
        ("mt", lambda: st.mt_pool_entries(layer="watch", active_only=True)),
        ("lt", lambda: st.lt_pool_entries(layer="watch", active_only=True)),
    ):
        for e in getter():
            code = str(e["code"])
            if code in seen:
                continue
            seen.add(code)
            out.append((lane, code))
    return out


def default_rps60_loader(
    codes: list[str],
    *,
    universe_codes: list[str] | None = None,
    as_of: _dt.date | None = None,
    min_cross_section: int = _DEF_RPS_MIN_CROSS_SECTION,
    price_loader: Any = None,
) -> dict[str, float | None]:
    """RPS60 短窗相对强度 (横截面分位 0-100) —— 复用 ms.factors.rps_n.

    ``universe_codes`` = 分位**基准截面** (当日可投域全市场); 缺席 → 不产出
    (诚实降级)。旧实现在 mt/lt.watch 清单内部算分位 (通常个位数只票) ——
    样本内最高分恒 =100 ≥85, 每个运行日必有一只 watch 票触发「RPS60 跃升」,
    阈值失去筛选意义 (2026-09-11 审计 C1, 恒亮噪声信号)。``as_of`` 透传行情
    装载 (PIT: 历史重跑不得用最新行情回填 — 2026-09-11 审计 C3)。
    取数失败/截面样本不足 → 空 dict (诚实降级, 调用方不产出 RPS 触发).
    """
    if not codes:
        return {}
    cross = sorted({str(c).split(".")[0] for c in (universe_codes or []) if str(c).strip()})
    if not cross:
        logger.warning("RPS60 横截面基准缺失 (无可投域快照), 不产出短窗跃升触发")
        return {}
    if len(cross) < min_cross_section:
        logger.warning(
            "RPS60 横截面样本不足 (%d < %d), 不产出短窗跃升触发", len(cross), min_cross_section
        )
        return {}
    try:
        from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
        from my_trader_pkg.intel.lt.factors import load_price_series
        from my_trader_pkg.intel.ms.factors import rps_n

        syms: list[str] = []
        for c in cross:
            try:
                s = route_plain_to_xt_symbol(c)
            except Exception:
                s = ""
            if s:
                syms.append(s)
        if not syms:
            return {}
        closes_map = (price_loader or load_price_series)(syms, as_of=as_of)
        if len(closes_map) < min_cross_section:
            logger.warning(
                "RPS60 行情覆盖不足 (%d < %d), 不产出短窗跃升触发",
                len(closes_map),
                min_cross_section,
            )
            return {}
        rps = rps_n(list(closes_map), closes_map, 60)
        return {c: rps.get(c) for c in codes}
    except Exception as e:  # 行情不可用 → 诚实空, 不编造 RPS
        logger.warning("RPS60 取数失败, 短窗跃升触发跳过: %s", str(e)[:120])
        return {}


def rps_surge_suggestions(
    st: Any,
    *,
    biz_date: _dt.date | None = None,
    universe_codes: list[str] | None = None,
    rps60_min: float = _DEF_RPS60_MIN,
    rps_loader: Callable[[list[str]], dict[str, float | None]] | None = None,
) -> list[dict[str, Any]]:
    """mt.watch / lt.watch 标的 RPS 短窗跃升 → 提示进 ms.scan 监控 (§8.5).

    RPS60 ≥ ``rps60_min`` (§6.2 trend_surge 用 RPS120≥85, 短窗取 60 日同阈,
    标定域) 即视为短窗加速; RPS 不可得 → 不产出 (诚实, 不编造).
    默认装载走可投域全市场截面 + ``biz_date`` PIT 截断; ``rps_loader`` 注入时
    由注入方负责口径 (测试替身)。
    """
    pairs = _watch_codes(st)
    if not pairs:
        return []
    watch = [code for _lane, code in pairs]
    if rps_loader is not None:
        rps = rps_loader(watch) or {}
    else:
        rps = default_rps60_loader(watch, universe_codes=universe_codes, as_of=biz_date)
    out: list[dict[str, Any]] = []
    for lane, code in pairs:
        value = rps.get(code)
        if value is None or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            continue
        if float(value) < rps60_min:
            continue
        out.append(
            {
                "code": code,
                "source_lane": lane,
                "trigger": "rps_surge",
                "rps60": round(float(value), 4),
                "reason": (
                    f"{lane}.watch RPS60={round(float(value), 2)} ≥ {rps60_min} (短窗相对强度跃升): "
                    "提示进 ms.scan 监控, 核心池归属不自动变更 (人工复核后走审批留痕)"
                ),
            }
        )
    return out


def monitor_file_path(cfg: Any, biz_date: _dt.date) -> Any:
    """监控提示落盘路径 (ms_dir/monitor/ms_transfer_monitor_YYYYMMDD.json)."""
    return cfg.ms_dir / "monitor" / f"ms_transfer_monitor_{biz_date.strftime('%Y%m%d')}.json"


def write_transfer_monitor(cfg: Any, payload: dict[str, Any]) -> Any:
    """监控提示落盘 (ms_scan 日批调用; 供当日打标与人工复核留痕).

    ``payload["date"]`` 取前 10 位解析 (与 ``_months_since`` 同口径, 容忍
    ISO datetime 串); 非法/缺失 → ValueError (调用方须给合法日期).
    """
    day = _dt.date.fromisoformat(str(payload.get("date") or "")[:10])
    path = monitor_file_path(cfg, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_json(path, payload)
    return path


class _TransferMonitorUnavailable(Exception):
    """当日移交提示缺失或不可校验；缺证不得折叠为确定空值。"""


def _read_transfer_monitor_day(cfg: Any, day: _dt.date) -> dict[str, Any]:
    path = monitor_file_path(cfg, day)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise _TransferMonitorUnavailable(f"{path.name}: {exc}") from exc
    if not isinstance(payload, dict) or _parse_day(payload.get("date")) != day:
        raise _TransferMonitorUnavailable(f"{path.name}: 业务日不匹配")
    for key in ("mt_lt_to_ms", "ms_to_mt"):
        rows = payload.get(key)
        if rows is not None and (
            not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows)
        ):
            raise _TransferMonitorUnavailable(f"{path.name}: {key} 条目无法校验")
    return payload


def read_transfer_monitor(cfg: Any, biz_date: _dt.date) -> dict[str, Any] | None:
    """读取当日提示，缺证时至多采用每日批的上一个已验证交易日。"""
    current: dict[str, Any] | None
    try:
        current = _read_transfer_monitor_day(cfg, biz_date)
    except _TransferMonitorUnavailable as exc:
        logger.warning("移交提示 %s 缺证", exc)
        current = None
    if current is not None:
        return current
    prior_day = previous_trading_day(biz_date)
    if not is_trading_day_strict(prior_day):
        return None
    prior: dict[str, Any] | None
    try:
        prior = _read_transfer_monitor_day(cfg, prior_day)
    except _TransferMonitorUnavailable as exc:
        logger.warning("移交提示 %s 缺证", exc)
        prior = None
    if prior is None:
        return None
    return {
        **prior,
        "source_biz_date": prior_day.isoformat(),
        "requested_biz_date": biz_date.isoformat(),
        "degraded": True,
    }


def monitor_tags(payload: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """按代码装配监控标签，保留回退提示的源日和请求日。"""
    if not payload:
        return {}
    out: dict[str, dict[str, Any]] = {}
    source_day = payload.get("source_biz_date")
    requested_day = payload.get("requested_biz_date")
    fallback = (
        {"source_biz_date": source_day, "requested_biz_date": requested_day, "degraded": True}
        if payload.get("degraded") is True
        and isinstance(source_day, str)
        and isinstance(requested_day, str)
        else {}
    )
    for item in payload.get("mt_lt_to_ms") or []:
        code = str(item.get("code") or "")
        if code:
            out[code] = {
                "source_lane": item.get("source_lane"),
                "trigger": item.get("trigger") or "limit_up",
                "reason": item.get("reason") or "",
                **fallback,
            }
    return out


def run_ms_transfer_suggest(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    board_by_day: dict[_dt.date, list[dict[str, Any]]] | None = None,
    rps_loader: Callable[[list[str]], dict[str, float | None]] | None = None,
) -> dict[str, Any]:
    """装配两向移交提示 (内嵌 ms_scan 日批 / ms_review 周批; 测试可注入).

    ``board_by_day`` 缺省从 store 读 (ms_board_series 近 8 日);
    ``rps_loader`` 注入 RPS60 取数 (缺省走行情, 不可得则不产 RPS 触发).
    """
    if board_by_day is None:
        board_by_day = {d: st.ms_board_series_rows(d) for d in st.ms_board_series_dates(limit=8)}
    to_mt = ms_to_mt_suggestions(st, biz_date, trend_months=int(cfg.ms_transfer_trend_months))
    to_ms = mt_lt_to_ms_suggestions(
        st,
        biz_date,
        limit_up_hint=int(cfg.ms_transfer_limit_up_hint),
        board_by_day=board_by_day,
    )
    for item in to_ms:
        item.setdefault("trigger", "limit_up")
    seen = {str(i["code"]) for i in to_ms}
    for item in rps_surge_suggestions(
        st,
        biz_date=biz_date,
        universe_codes=_investable_codes(st, biz_date),
        rps60_min=float(cfg.ms_transfer_rps60_min),
        rps_loader=rps_loader,
    ):
        if str(item["code"]) in seen:  # 同一票双触发只留一条 (涨停优先, 防重复打标)
            continue
        to_ms.append(item)
    return {
        "date": biz_date.isoformat(),
        "ms_to_mt": to_mt,
        "mt_lt_to_ms": to_ms,
        "note": "移交提示仅供人工复核, 实际移交走 pool_admission_log 留痕 (§8.5)",
    }


def _investable_codes(st: Any, biz_date: _dt.date) -> list[str] | None:
    """当日可投域码 (RPS60 分位基准截面); 快照缺席/store 替身无该方法 → None."""
    try:
        return [str(r["code"]) for r in st.universe_rows(biz_date) if r.get("in_investable")]
    except Exception as e:
        logger.debug("可投域快照读取失败, RPS60 分位基准缺省: %r", e)
        return None


__all__ = [
    "default_rps60_loader",
    "monitor_file_path",
    "monitor_tags",
    "ms_to_mt_suggestions",
    "mt_lt_to_ms_suggestions",
    "read_transfer_monitor",
    "rps_surge_suggestions",
    "run_ms_transfer_suggest",
    "write_transfer_monitor",
]
