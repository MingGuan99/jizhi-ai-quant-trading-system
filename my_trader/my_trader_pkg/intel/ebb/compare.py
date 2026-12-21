"""盘中选股效果对比: ebb 动量池 vs 三级池 (初级/中级/高级).

对比两层 (同一日、同一行情源, 仿真账户初始资金统一 1000 万):

1. **选股层**: 等权持有 admitted 标的的现价涨幅均值 —— 与策略无关,
   直接回答「哪套池子今天挑得更好」;
2. **仿真账户层**: 三级池 ``paper_portfolio`` (高级池 × 7 策略) vs
   ebb ``minute_loop`` / launch 账本 (动量三件套).

日型旗标只作分层标注 (``day_mode``), 非退潮分歧日同样产出对比。
永不接真钱。用法: ``python -m my_trader_pkg.intel.ebb.compare [--date YYYYMMDD]``
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import math
from collections.abc import Iterable
from pathlib import Path
from statistics import mean
from typing import Any

from my_trader_pkg.adapters.common.a_share_market_rules import split_code_exchange
from my_trader_pkg.adapters.common.code_resolver import route_plain_to_xt_symbol
from my_trader_pkg.common.quote_utils import is_valid_price
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb import day_flag
from my_trader_pkg.intel.heartbeat import write_heartbeat
from my_trader_pkg.intel.nt_sim_accounts import FAMILY_EBB, family_account_id

logger = logging.getLogger("intel.ebb.compare")


def _read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("读取失败 %s: %s", path, exc)
        return None
    return payload if isinstance(payload, dict) else None


def _as_float(raw: Any) -> float | None:
    try:
        return float(raw)
    except (TypeError, ValueError, OverflowError):
        return None


def _norm_code(code: Any) -> str:
    raw = str(code or "").strip()
    return raw.split(".")[0] if raw else ""


def _quote_symbol(code: str) -> str | None:
    bare, exchange = split_code_exchange(code)
    if exchange is None and code.strip().upper() not in (bare, f"{bare}.XTQUANT"):
        return None
    symbol = route_plain_to_xt_symbol(bare) if len(bare) == 6 else None
    if exchange and symbol != f"{bare}.{exchange}":
        return None
    return symbol


def _unique_admitted_codes(codes: Iterable[str]) -> list[str]:
    unique: dict[str, str] = {}
    for code in codes:
        if code:
            unique.setdefault(_quote_symbol(code) or code, code)
    return list(unique.values())


def _admitted_codes_from_pool(payload: dict[str, Any] | None) -> list[str]:
    """从 mid/high/ebb mid 池 payload 取 admitted 代码 (保序去重)."""
    if not payload:
        return []
    out: list[str] = []
    for entry in payload.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        final = entry.get("final") or {}
        admitted = final.get("admitted") if final else entry.get("admitted")
        if admitted is False:
            continue
        # 三级中级池 auction_rule 条目无 final, 入池即候选
        if final and not admitted:
            continue
        if final and final.get("veto"):
            continue
        out.append(str(entry.get("code") or ""))
    return _unique_admitted_codes(out)


def _read_high_pool(
    cfg: IntelConfig, today: _dt.date, *, as_of: _dt.datetime
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """按裁决④读取截至 ``as_of`` 的最新有效高级池发布。

    与 D1 / paper 共用 ``pool_universe_provider.load_universe(selection="as_of")``：
    日期、来源身份、摘要和必需输入都通过才可见，有效空同样是结论。较新的降级发布
    只更新健康证据（保留旧有效事实、显式禁止据此新增开仓）；损坏/无法验证显式阻断，
    绝不退化成「空池」。``read_status`` 把缺失与失败分开，不写 0 冒充通过。
    """
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    result = load_universe(
        "high_pool", today, data_dir=cfg.data_dir, as_of=as_of, selection="as_of"
    )
    status = result.status.value
    health: dict[str, Any] = {
        "read_status": status,
        "requested_as_of": as_of.isoformat(),
        "snapshot_id": result.provenance.get("snapshot_id"),
        "published_as_of": result.provenance.get("as_of"),
        "conclusion_valid": result.conclusion_valid,
        "selected_conclusion_valid": result.selected_conclusion_valid,
        "note": result.note,
        "execution_blocked": True,
        "blocked_reason": f"high_pool_{status.lower()}",
    }
    if status == "DEGRADED":
        # 较新降级: 旧有效事实仍可对照, 但不得作为新增开仓依据。
        health["latest_publication"] = result.latest_publication
        if result.selected_conclusion_valid is True:
            return {"entries": list(result.entries)}, health
        return None, health
    if status in {"VALID_NONEMPTY", "VALID_EMPTY"}:
        health["execution_blocked"] = False
        health.pop("blocked_reason")
        return {"entries": list(result.entries)}, health
    # MISSING / INVALID / UNREADABLE / STALE: 显式阻断, 不退成空池。
    return None, health


def _high_admitted(payload: dict[str, Any] | None) -> list[str]:
    """高级池只取 final.admitted=True (闸门终值)."""
    if not payload:
        return []
    out: list[str] = []
    for entry in payload.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        final = entry.get("final") or {}
        if not final.get("admitted"):
            continue
        out.append(str(entry.get("code") or ""))
    return _unique_admitted_codes(out)


def _pct_map_from_entries(payload: dict[str, Any] | None) -> dict[str, float]:
    """从池条目提取入池时记录的涨幅（%）。"""
    out: dict[str, float] = {}
    if not payload:
        return out
    for entry in payload.get("entries") or []:
        if not isinstance(entry, dict):
            continue
        symbol = _quote_symbol(str(entry.get("code") or ""))
        if symbol is None:
            continue
        raw = entry.get("pct")
        if raw is None:
            ctx = entry.get("context")
            if isinstance(ctx, dict):
                raw = ctx.get("pct")
                if raw is None:
                    raw = ctx.get("open_pct")
        if isinstance(raw, bool):
            continue
        parsed = _as_float(raw)
        if parsed is None or not math.isfinite(parsed):
            continue
        out[symbol] = parsed
    return out


def _pct_sample(symbols: list[str | None], pcts: dict[str, float]) -> list[float]:
    return [pcts[symbol] for symbol in symbols if symbol is not None and symbol in pcts]


def _mean(values: list[float]) -> float | None:
    if not values:
        return None
    return round(mean(values), 4)


def _winner(a: float | None, b: float | None) -> str:
    """a=ebb, b=high; 更高者胜. 缺一侧 → insufficient; 相等 → tie."""
    if a is None or b is None:
        return "insufficient"
    if abs(a - b) < 1e-9:
        return "tie"
    return "ebb" if a > b else "high_pool"


def _account_comparison_gap(
    ebb_acct: dict[str, Any] | None,
    paper_acct: dict[str, Any] | None,
    today: _dt.date,
) -> str | None:
    """账户层收益比较前提：双方同日且均为完整市场估值。``None`` = 可比较。"""
    if ebb_acct is None:
        return "ebb_account_missing"
    if paper_acct is None:
        return "paper_account_missing"
    stamp = today.isoformat()
    if ebb_acct.get("date") != stamp or paper_acct.get("date") != stamp:
        return "account_date_mismatch"
    ebb_status = str(ebb_acct.get("valuation_status") or "unknown")
    if ebb_status != "market_valuation":
        return f"ebb_valuation_{ebb_status}"
    paper_status = str(paper_acct.get("valuation_status") or "unknown")
    if paper_status != "market_valuation":
        return f"paper_valuation_{paper_status}"
    return None


def _paper_account_snapshot(cfg: IntelConfig, today: _dt.date) -> dict[str, Any] | None:
    stamp = today.strftime("%Y%m%d")
    payload = _read_json(cfg.data_dir / "paper_portfolio" / f"paper_{stamp}.json")
    if payload is None:
        return None
    initial = _as_float(payload.get("initial_cash")) or None
    pnl_f = _as_float(payload.get("pnl"))
    ret = None
    if pnl_f is not None and initial and initial > 0:
        ret = round(pnl_f / initial * 100.0, 4)
    return {
        "source": "paper_portfolio",
        "account": "PAPER-PF-001",
        "date": today.isoformat(),
        "initial_cash": initial,
        "pnl": pnl_f,
        "return_pct": ret,
        "positions_n": int(payload.get("positions_n") or 0),
        "fills_n": int(payload.get("fills_n") or 0),
        "status": payload.get("status"),
        "valuation_status": (
            "market_valuation" if pnl_f is not None and initial else "unavailable"
        ),
    }


def _ebb_account_snapshot(cfg: IntelConfig, today: _dt.date) -> dict[str, Any] | None:
    stamp = today.strftime("%Y%m%d")
    minute = _read_json(cfg.ebb_dir / f"minute_loop_{stamp}.json")
    launch = _read_json(cfg.ebb_dir / "engine" / f"launch_{stamp}.json")
    if minute is None and launch is None:
        return None
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH

    initial = _as_float((launch or {}).get("initial_cash")) or PAPER_SIM_INITIAL_CASH
    cash_remaining = None
    total_cost = None
    fills_n = 0
    positions_n = 0
    source = "launch_meta"
    fin: dict[str, Any] = {}
    if minute:
        raw_final = minute.get("final")
        fin = raw_final if isinstance(raw_final, dict) else {}
        cash_remaining = _as_float(fin.get("cash_remaining"))
        total_cost = _as_float(fin.get("total_cost") or 0.0)
        fills_n = int(fin.get("fills_n") or 0)
        positions_n = len(fin.get("positions") or {})
        source = "minute_loop"
        if minute.get("account") and "initial_cash" not in (launch or {}):
            initial = PAPER_SIM_INITIAL_CASH
    # 估值状态：显式 nav/pnl 才视为完整市场估值；否则「剩余现金 + 持仓成本」
    # 只是成本占位（未实现未重估），不得升级为可比账户收益。
    pnl = None
    ret = None
    valuation_status = "unavailable"
    nav = _as_float(fin.get("nav"))
    explicit_pnl = _as_float(fin.get("pnl"))
    if minute and initial > 0 and nav is not None:
        pnl = round(nav - initial, 2)
    elif minute and initial > 0 and explicit_pnl is not None:
        pnl = round(explicit_pnl, 2)
    if pnl is not None:
        ret = round(pnl / initial * 100.0, 4)
        valuation_status = "market_valuation"
    elif cash_remaining is not None and total_cost is not None:
        pnl = round(cash_remaining + total_cost - initial, 2)
        ret = round(pnl / initial * 100.0, 4) if initial > 0 else None
        valuation_status = "cost_placeholder"
    return {
        "source": source,
        "account": (minute or {}).get("account")
        or (launch or {}).get("account_tag")
        # 审计 F1 修复 (2026-08-29): FAMILY_EBB 在 catalog 有 engine + paper_ledger
        # 两户, 无 scope 反查必 ValueError (债-04b fail-closed); 兜底口径须显式
        # scope="engine" (SIM-EBB-001, 与 #4573 前硬编码值一致)
        or family_account_id(FAMILY_EBB, scope="engine"),
        "date": today.isoformat(),
        "initial_cash": initial,
        "pnl": pnl,
        "return_pct": ret,
        "positions_n": positions_n,
        "fills_n": fills_n,
        "valuation_status": valuation_status,
        "note": "minute_loop 成本口径未实现按市值重估"
        if source == "minute_loop"
        else "引擎账本 v1 尽力",
    }


def _mtm_from_ticks(
    symbols: list[str], ticks: Any, day: _dt.date, as_of: _dt.datetime
) -> dict[str, float]:
    """只采纳这次快照中业务日同日、价格字段有效的标的。"""
    if not isinstance(ticks, dict):
        return {}
    midnight = _dt.datetime.combine(day, _dt.time.min, tzinfo=CN_TZ)
    start_ms = midnight.timestamp() * 1000
    end_ms = (midnight + _dt.timedelta(days=1)).timestamp() * 1000
    as_of_ms = _project_as_cn(as_of).timestamp() * 1000
    values: dict[str, float] = {}
    for symbol in symbols:
        tick = ticks.get(symbol)
        if not isinstance(tick, dict):
            continue
        time_ms = _as_float(tick.get("time"))
        if (
            time_ms is None
            or not start_ms <= time_ms < end_ms
            or time_ms > as_of_ms
            or not time_ms.is_integer()
        ):
            continue
        last: Any = tick.get("lastPrice")
        prev: Any = tick.get("lastClose")
        if not is_valid_price(last) or not is_valid_price(prev):
            continue
        pct = (float(last) / float(prev) - 1.0) * 100.0
        if math.isfinite(pct):
            values[symbol] = pct
    return values


def build_compare(
    cfg: IntelConfig,
    today: _dt.date,
    *,
    xtdata: Any = None,
    now_fn: Any = None,
) -> dict[str, Any]:
    """汇总盘中对比；显式 naive 时间按北京解释，aware 时间转换为北京。"""
    stamp = today.strftime("%Y%m%d")
    now = now_cn() if now_fn is None else now_fn()
    as_of = _project_as_cn(now) if isinstance(now, _dt.datetime) else now_cn()
    day_mode, flag = day_flag.resolve_day_mode(cfg, today)

    ebb_mid = _read_json(cfg.ebb_dir / f"mid_pool_{stamp}.json")
    ebb_gate = _read_json(cfg.ebb_dir / f"gate_report_{stamp}.json")
    ebb_primary = _read_json(cfg.ebb_dir / f"ebb_primary_pool_{stamp}.json")
    # 与 D1 同一 as_of 选择同一健康版本 (裁决④); 固定规范名会把晚到的健康归档版本漏掉。
    high, high_read = _read_high_pool(cfg, today, as_of=as_of)
    mid3 = _read_json(cfg.data_dir / "mid_pool" / f"mid_pool_{stamp}.json")
    logger.info(
        "高级池读取 status=%s snapshot=%s conclusion_valid=%s blocked=%s note=%s",
        high_read["read_status"],
        high_read["snapshot_id"],
        high_read["conclusion_valid"],
        high_read["execution_blocked"],
        high_read["note"],
    )

    if ebb_gate:
        ebb_codes = _unique_admitted_codes(
            str(e["code"])
            for e in ebb_gate.get("entries") or []
            if isinstance(e, dict) and e.get("admitted") and e.get("code")
        )
    else:
        ebb_codes = _high_admitted(ebb_mid) or _admitted_codes_from_pool(ebb_mid)

    high_codes = _high_admitted(high)
    mid3_codes = _admitted_codes_from_pool(mid3)

    ebb_symbols = [_quote_symbol(code) for code in ebb_codes]
    high_symbols = [_quote_symbol(code) for code in high_codes]
    ebb_keys = {_norm_code(symbol) for symbol in ebb_symbols if symbol is not None}
    high_keys = {_norm_code(symbol) for symbol in high_symbols if symbol is not None}
    overlap = sorted(ebb_keys & high_keys)
    ebb_only = sorted(ebb_keys - high_keys)
    high_only = sorted(high_keys - ebb_keys)

    ebb_entry_pcts = _pct_map_from_entries(ebb_primary)
    ebb_entry_pcts.update(_pct_map_from_entries(ebb_mid))
    high_entry_pcts = _pct_map_from_entries(mid3)
    high_entry_pcts.update(_pct_map_from_entries(high))

    current_pcts: dict[str, float] = {}
    symbols = list(
        dict.fromkeys(symbol for symbol in (*ebb_symbols, *high_symbols) if symbol is not None)
    )
    if symbols and isinstance(now, _dt.datetime) and _project_as_cn(now).date() == today:
        try:
            if xtdata is None:
                from xtquant import xtdata as sdk_xtdata

                xtdata = sdk_xtdata

            ticks = xtdata.get_full_tick(symbols)
        except Exception as exc:
            logger.warning("对比行情快照失败: %r", exc)
        else:
            # 生产钟用查询返回时点，允许请求期间新到的合法报价。
            now = now_cn() if now_fn is None else now
            current_pcts = _mtm_from_ticks(symbols, ticks, today, now)

    ebb_pcts = _pct_sample(ebb_symbols, current_pcts)
    high_pcts = _pct_sample(high_symbols, current_pcts)
    ebb_mean = _mean(ebb_pcts)
    high_mean = _mean(high_pcts)

    paper_acct = _paper_account_snapshot(cfg, today)
    ebb_acct = _ebb_account_snapshot(cfg, today)
    paper_ret = (paper_acct or {}).get("return_pct")
    ebb_ret = (ebb_acct or {}).get("return_pct")

    selection_winner = _winner(ebb_mean, high_mean)
    account_gap = _account_comparison_gap(ebb_acct, paper_acct, today)
    if account_gap is None:
        account_winner = _winner(
            float(ebb_ret) if ebb_ret is not None else None,
            float(paper_ret) if paper_ret is not None else None,
        )
    else:
        account_winner = "insufficient"
    if account_winner != "insufficient":
        overall = account_winner
        overall_basis = "sim_account_return"
    else:
        overall = selection_winner
        overall_basis = "equal_weight_pct"

    payload: dict[str, Any] = {
        "date": today.isoformat(),
        # 心跳 ts 必须带时区 (aware): watchdog 用 aware now 相减判停滞,
        # 裸时间戳会 TypeError 令 watcher 静默死 (2026-08-27 实证)
        "generated_at": _project_as_cn(now).isoformat(timespec="seconds")
        if hasattr(now, "isoformat")
        else str(now),
        "day_mode": day_mode,
        "is_ebb_divergence": day_mode == day_flag.DAY_MODE_EBB,
        "day_flag": flag,
        "pools": {
            "ebb": {
                "name": "ebb 盘中动量池",
                "primary_n": len((ebb_primary or {}).get("entries") or []),
                "admitted": ebb_codes,
                "admitted_n": len(ebb_codes),
                "equal_weight_pct": ebb_mean,
                "pct_sample_n": len(ebb_pcts),
                "pct_missing_n": len(ebb_codes) - len(ebb_pcts),
                "entry_equal_weight_pct": _mean(_pct_sample(ebb_symbols, ebb_entry_pcts)),
            },
            "high_pool": {
                "name": "三级池·高级池",
                "mid_n": len(mid3_codes),
                "admitted": high_codes,
                "admitted_n": len(high_codes),
                "equal_weight_pct": high_mean,
                "pct_sample_n": len(high_pcts),
                "pct_missing_n": len(high_codes) - len(high_pcts),
                "entry_equal_weight_pct": _mean(_pct_sample(high_symbols, high_entry_pcts)),
                # 有效发布身份与健康 (裁决④): 读端与 D1 同源, 降级/损坏显式阻断。
                "read_status": high_read["read_status"],
                "snapshot_id": high_read["snapshot_id"],
                "published_as_of": high_read["published_as_of"],
                "conclusion_valid": high_read["conclusion_valid"],
                "execution_blocked": high_read["execution_blocked"],
                "read_note": high_read["note"],
                **(
                    {"blocked_reason": high_read["blocked_reason"]}
                    if "blocked_reason" in high_read
                    else {}
                ),
                **(
                    {"latest_publication": high_read["latest_publication"]}
                    if "latest_publication" in high_read
                    else {}
                ),
            },
        },
        "overlap": {
            "codes": overlap,
            "n": len(overlap),
            "ebb_only": ebb_only,
            "high_only": high_only,
        },
        "accounts": {
            "ebb": ebb_acct,
            "high_pool_paper": paper_acct,
        },
        "verdict": {
            "selection_winner": selection_winner,
            "account_winner": account_winner,
            "account_comparison": {
                "valid": account_gap is None,
                "reason": account_gap or "",
            },
            "overall": overall,
            "overall_basis": overall_basis,
        },
    }
    cfg.ebb_dir.mkdir(parents=True, exist_ok=True)
    out = cfg.ebb_dir / f"compare_{stamp}.json"
    # R2-B8 (盲审F2-N2): 原子写 —— web api 活读, 半写窗口 HTTP 500
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(out, payload)
    write_heartbeat(
        "ebb_compare",
        data_dir=cfg.data_dir,
        ts=payload["generated_at"],
        date=payload["date"],
        day_mode=day_mode,
        overall=overall,
        ebb_n=len(ebb_codes),
        high_n=len(high_codes),
    )
    logger.info(
        "盘中对比落盘: day_mode=%s overall=%s ebb=%d high=%d overlap=%d",
        day_mode,
        overall,
        len(ebb_codes),
        len(high_codes),
        len(overlap),
    )
    payload["report_path"] = str(out)
    return payload


def format_compare_md(payload: dict[str, Any]) -> list[str]:
    """把对比快照编成日报段落 (reconcile 复用)."""
    pools = payload.get("pools") or {}
    ebb = pools.get("ebb") or {}
    high = pools.get("high_pool") or {}
    ov = payload.get("overlap") or {}
    ver = payload.get("verdict") or {}
    accts = payload.get("accounts") or {}
    label = {
        "ebb": "ebb 盘中动量池",
        "high_pool": "三级池·高级池",
        "tie": "打平",
        "insufficient": "样本不足 (暂不裁决)",
    }
    lines = [
        "## 盘中对比 (ebb vs 三级池)",
        "",
        f"- 日型: {payload.get('day_mode')} (旗标={'有' if payload.get('is_ebb_divergence') else '无, 日常观察'})",
        f"- ebb admitted {ebb.get('admitted_n', 0)} 只, 等权涨幅 "
        f"{_fmt_pct(ebb.get('equal_weight_pct'))}（有效报价 {ebb.get('pct_sample_n', 0)} 只）",
        f"- 三级高级池 admitted {high.get('admitted_n', 0)} 只, 等权涨幅 "
        f"{_fmt_pct(high.get('equal_weight_pct'))}（有效报价 {high.get('pct_sample_n', 0)} 只）",
        f"- 重叠 {ov.get('n', 0)} 只; ebb 独有 {len(ov.get('ebb_only') or [])} / "
        f"高级池独有 {len(ov.get('high_only') or [])}",
        f"- 选股层胜者: {label.get(str(ver.get('selection_winner')), ver.get('selection_winner'))}",
        f"- 仿真账户层胜者: {label.get(str(ver.get('account_winner')), ver.get('account_winner'))}",
        f"- 综合: {label.get(str(ver.get('overall')), ver.get('overall'))} "
        f"(依据 {ver.get('overall_basis')})",
    ]
    if high.get("execution_blocked"):
        lines.append(
            f"- 高级池读取 {high.get('read_status')}: 禁止据此新增开仓"
            f"（snapshot={high.get('snapshot_id')}, note={high.get('read_note') or '无'}）"
        )
    if "entry_equal_weight_pct" in ebb or "entry_equal_weight_pct" in high:
        lines.append(
            f"- 入池等权涨幅：ebb {_fmt_pct(ebb.get('entry_equal_weight_pct'))}，"
            f"三级高级池 {_fmt_pct(high.get('entry_equal_weight_pct'))}"
        )
    ebb_acct = accts.get("ebb")
    paper = accts.get("high_pool_paper")
    if ebb_acct:
        lines.append(
            f"- ebb 仿真账户 {ebb_acct.get('account')}: pnl={ebb_acct.get('pnl')} "
            f"收益 {_fmt_pct(ebb_acct.get('return_pct'))} ({ebb_acct.get('source')})"
        )
    if paper:
        lines.append(
            f"- 三级池 paper 账户 {paper.get('account')}: pnl={paper.get('pnl')} "
            f"收益 {_fmt_pct(paper.get('return_pct'))}"
        )
    return lines


def _fmt_pct(v: Any) -> str:
    if v is None:
        return "不可得"
    try:
        return f"{float(v):+.2f}%"
    except (TypeError, ValueError):
        return "不可得"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="ebb 盘中池 vs 三级池对比")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # R2-B8 (盲审F2-N3): CN 交易日历对齐 (day_flag.py 同款先例)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig.from_env()
    try:
        payload = build_compare(cfg, today, xtdata=None)
    except Exception:
        logger.exception("ebb compare 失败")
        return 1
    print(json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False))
    return 0


__all__ = ["build_compare", "format_compare_md", "main"]


if __name__ == "__main__":
    raise SystemExit(main())
