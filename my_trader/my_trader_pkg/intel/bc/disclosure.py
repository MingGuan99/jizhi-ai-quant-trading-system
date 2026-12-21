"""bc 公告面两腿的数据访问：送转预期「披露日历」+ 股权变动公告解析（SPEC §6.2/§5.4）。

数据源 = akshare ``stock_report_disclosure``（公开披露预约表）。**网络源，故走缓存**：
由 ``bc_validate``（周批）月度刷新到 ``<bc_dir>/bc_disclosure_calendar.json``，
``bc_scan``（日批）只读缓存 —— 与作顶成交额校准缓存（``bc_top_turnover.json``）同款
「重源离线、轻源在线」模式；缓存缺失 → 送转加分项按缺读数置 0（**不伪造**，§5.4）。

口径：披露日历给出**预约/实际披露日**；§6.9-21 的「披露前 3~5 日窗口」= 该日前的
``[date-5, date-3]`` 闭区间（参数表 ``bonus_sr_window_days`` 控制上界，下界固定 3 日，
与全典「提前 3~5 天潜伏」原文一致）。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from collections.abc import Iterable
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common.atomic_io import atomic_write_json

logger = logging.getLogger("intel.bc.disclosure")

CACHE_NAME = "bc_disclosure_calendar.json"
#: 送转窗口下界（交易日不敏感，自然日近似；原文「提前 3~5 天」）
_WINDOW_MIN_DAYS = 3


def _valid_day(value: Any) -> str:
    """披露日候选值 → ``YYYY-MM-DD`` 字符串；缺失 / NaN / NaT / 非日期 → 空串。

    pandas 的 NaN、NaT 布尔值为真，``a or b`` 不会回落到下一列；``str()`` 后得到
    "nan" / "NaT"，长度过滤会把这只票整只丢掉（BC-N13）。这里逐列解析，无效即换下一列。
    """
    text = str(value if value is not None else "")[:10]
    try:
        return _dt.date.fromisoformat(text).isoformat()
    except ValueError:
        return ""


def _row_disclosure_day(row: Any) -> str:
    """优先「实际披露」，其值无效（缺失 / NaN / NaT）时回落「首次预约」。"""
    return _valid_day(row.get("实际披露")) or _valid_day(row.get("首次预约"))


_REQUIRED_COLUMNS = ("股票代码",)
_DAY_COLUMNS = ("实际披露", "首次预约")


def refresh_disclosure_calendar(
    cfg: Any,
    *,
    as_of: _dt.date,
    fetcher: Callable[[], dict[str, list[str]]] | None = None,
) -> dict[str, Any]:
    """拉披露日历并落缓存；网络失败 / 任一期失败**不写缓存**（保留旧缓存，不伪装成功）。

    默认取数把「各期拉取」与「schema 校验」的结果分开记录：只要有一期失败或列名漂移，
    就保留已有的完整缓存并报告缺哪几期（BC-N13），不用残缺的新表替换旧的完整表。
    """
    failed_periods: list[str] = []
    if fetcher is None:

        def fetcher() -> dict[str, list[str]]:
            import akshare as ak

            out: dict[str, list[str]] = {}
            year = as_of.year
            for period in (f"{year}年报", f"{year}半年报", f"{year - 1}年报"):
                try:
                    df = ak.stock_report_disclosure(market="沪深京", period=period)
                except Exception as e:  # 单期失败留痕，整体不落缓存
                    logger.warning("披露日历取数失败 period=%s: %r", period, e)
                    failed_periods.append(period)
                    continue
                columns = set(getattr(df, "columns", ()))
                if not all(c in columns for c in _REQUIRED_COLUMNS) or not any(
                    c in columns for c in _DAY_COLUMNS
                ):
                    logger.warning(
                        "披露日历 schema 不符 period=%s columns=%s", period, sorted(columns)
                    )
                    failed_periods.append(period)
                    continue
                for _, row in df.iterrows():
                    code = str(row.get("股票代码") or "").zfill(6)
                    day = _row_disclosure_day(row)
                    if len(code) == 6 and code.isdigit() and day:
                        out.setdefault(code, []).append(day)
            return out

    try:
        table = fetcher()
    except Exception as e:
        logger.warning("披露日历刷新失败（保留旧缓存）: %r", e)
        return {"refreshed": False, "reason": f"fetch_failed: {e!r}"}
    if failed_periods:
        logger.warning("披露日历部分期次失败 %s，保留旧缓存", failed_periods)
        return {
            "refreshed": False,
            "reason": f"partial_fetch: {','.join(failed_periods)}",
            "failed_periods": list(failed_periods),
        }
    # 幽灵码防线（24h 审计 RE-5）：列名漂移时 ``row.get("股票代码") or ""`` 得空串,
    # zfill(6) = "000000" 且 isdigit 校验仍过 → 全表只剩幽灵键; 过滤后为空即拒写
    # （否则缓存被「成功」覆盖, 送转腿静默恒 0 且无任何留痕）。
    table = {k: v for k, v in table.items() if k != "000000"}
    if not table:
        return {"refreshed": False, "reason": "过滤幽灵码 000000 后为空（疑似列名漂移），不写缓存"}
    cfg.bc_dir.mkdir(parents=True, exist_ok=True)
    payload = {"as_of": as_of.isoformat(), "codes": len(table), "calendar": table}
    atomic_write_json(cfg.bc_dir / CACHE_NAME, payload)
    return {"refreshed": True, "codes": len(table), "as_of": as_of.isoformat()}


def read_disclosure_snapshot(cfg: Any) -> tuple[dict[str, list[str]], Any]:
    """一次读缓存同时取 ``(calendar, as_of 原值)``：同一份字节，避免两次读之间被刷新（BC-N13）。

    缺失/损坏 → ``({}, None)``（送转腿按缺读数处理，不编造）。
    """
    path: Path = cfg.bc_dir / CACHE_NAME
    if not path.is_file():
        return {}, None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        logger.warning("披露日历缓存不可读: %r", e)
        return {}, None
    if not isinstance(payload, dict):
        return {}, None
    cal = payload.get("calendar")
    table = {str(k): list(v) for k, v in cal.items()} if isinstance(cal, dict) else {}
    return table, payload.get("as_of")


def load_disclosure_calendar(cfg: Any) -> dict[str, list[str]]:
    """读缓存；缺失/损坏 → 空字典（送转腿按缺读数处理，不编造）。"""
    return read_disclosure_snapshot(cfg)[0]


def in_sr_window(
    calendar: dict[str, list[str]], code: str, biz_date: _dt.date, *, max_days: int
) -> bool | None:
    """该码是否处于「披露前 3~``max_days`` 日」窗口；日历缺该码 → None（不可判）。"""
    days = calendar.get(str(code))
    if not days:
        return None
    valid_seen = False
    for raw in days:
        try:
            d = _dt.date.fromisoformat(str(raw)[:10])
        except ValueError:
            logger.debug("披露日历日期非法, 跳过: raw=%r", raw)
            continue
        valid_seen = True
        delta = (d - biz_date).days
        if _WINDOW_MIN_DAYS <= delta <= max(1, int(max_days)):
            return True
    # 该码只有非法日期 = 不可判，不能按「确实没进窗口」计 False（BC-N13）
    return False if valid_seen else None


def coverage_bounds(calendar: dict[str, list[str]]) -> tuple[_dt.date, _dt.date] | None:
    """日历整体覆盖区间 ``(最早, 最晚)``；空表/全非法 → None。

    **覆盖判定**（§3.4 诚实纪律）：查询窗口落在区间外时该腿是「**不可算**」而非
    「未命中」。反例：本缓存是固定期次（2025 年报 / 2026 半年报 / 2026 年报）
    的快照，2023-2025 的预约表根本不在其中 —— 若把那些日子的 ``in_sr_window()``
    返回值（恒 False，因为该码有 2026 条目却不在窗口内）当「确实没进窗口」灌进
    miss 侧，会把送转腿的基率稀释成近 0，报告读出来就是假的「加分项无增量」
    （2026-09-13 实测：缓存 11035 条日期全部落在 2026-01-20~2026-08-31）。
    """
    days: list[_dt.date] = []
    for raws in calendar.values():
        for raw in raws or ():
            try:
                days.append(_dt.date.fromisoformat(str(raw)[:10]))
            except ValueError:
                # 非法日期只影响覆盖区间端点，跳过并留痕（不静默吞没：棘轮
                # code_debt_silent_swallow ceiling=0；同文件 in_sr_window 同款）
                logger.debug("披露日历日期非法, 跳过: raw=%r", raw)
                continue
    return (min(days), max(days)) if days else None


def sr_window_covered(
    cov: tuple[_dt.date, _dt.date] | None, biz_date: _dt.date, *, max_days: int
) -> bool:
    """送转窗口 ``[biz+3, biz+max_days]`` 是否**整体**落在日历覆盖区间内（覆盖闸，回放用）。

    不覆盖 ⇒ 该腿对这一日**不可算**（``in_sr_window`` 对「快照里没有那一年预约表」的码
    会返回 False，但那是「日历不认识这一天」，不是「确实没进窗口」）。
    """
    if cov is None:
        return False
    lo = biz_date + _dt.timedelta(days=_WINDOW_MIN_DAYS)
    hi = biz_date + _dt.timedelta(days=max(1, int(max_days)))
    return cov[0] <= lo and hi <= cov[1]


def equity_event_codes_from_rows(rows: Iterable[dict[str, Any]]) -> set[str]:
    """股权变动公告行 → 命中码集（``symbols`` JSON → 裸码）。

    解析实现**唯一**（``pools._equity_event_codes`` 与基率回放同调本函数，禁第二实现）；
    ``symbols`` 解析失败诚实跳过并留痕，不当「无事件」。
    """
    hits: set[str] = set()
    for row in rows:
        try:
            syms = json.loads(row.get("symbols") or "[]")
        except (json.JSONDecodeError, TypeError) as e:
            logger.debug("股权文档 symbols 解析失败, 跳过 %s: %r", row.get("doc_id"), e)
            continue
        for sym in syms if isinstance(syms, list) else []:
            hits.add(str(sym).split(".")[0])
    return hits


__all__ = [
    "CACHE_NAME",
    "coverage_bounds",
    "equity_event_codes_from_rows",
    "in_sr_window",
    "load_disclosure_calendar",
    "read_disclosure_snapshot",
    "refresh_disclosure_calendar",
    "sr_window_covered",
]
