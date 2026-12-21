"""动能确认收盘日报 (计划任务 15:10).

合并三级池 + 五窗口系列池 + 5 账户账本 → summary_YYYYMMDD.{json,md}:

- 池链规模 (初级/中级/高级/五窗口);
- 每账户: 当日成交 (买入/卖出/费用估算/已实现盈亏), 持仓 (最新价估值/
  未实现盈亏), 现金/NAV/总盈亏 (对初始 1000 万);
- 估值行情: 15:10 get_full_tick (收盘价, 陈旧合法只取 lastPrice);
- 历史回看 (``--date`` 早于今日): 流水按截面重放、不取实时行情, 当日已封存的
  摘要原样保留 (MC-V2-02b);
- 空池日/未拉起日也出报告 (诚实留痕)。用法:
  python -m my_trader_pkg.intel.momentum_confirm.report [--date YYYYMMDD]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import re
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any, NamedTuple

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.num_utils import to_finite_float
from my_trader_pkg.common.tz_utils import CN_TZ, date_stamp, parse_iso_cn
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.momentum_confirm.config import (
    SERIES,
    McConfig,
    atomic_write_text,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    cn_today as _cn_today,
)
from my_trader_pkg.intel.momentum_confirm.restore import (
    _open_qty_field,
    _rows_of,
    ledger_open_qty,
)
from my_trader_pkg.intel.source_registry import batch_key_fields

logger = logging.getLogger("intel.momentum_confirm.report")

#: 流水日期须是策略落账的 ``YYYYMMDD`` (``strategies/momentum_confirm.py::_today_str``),
#: 否则无法判定落在截面前后。
_FLOW_DATE_RE = re.compile(r"[0-9]{8}")
_QTY_EPS = 1e-6


def _load_json(
    path: Path, validate_shape: Callable[[dict[str, Any]], bool]
) -> dict[str, Any] | Unknown:
    """读取单份日报输入，保留缺失、不可读、语法与结构失败的区别。"""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return Unknown("missing")
    except OSError as e:
        logger.warning("日报输入不可读 %s: %r", path, e)
        return Unknown("unreadable")
    except ValueError as e:
        logger.warning("日报输入 JSON 无效 %s: %r", path, e)
        return Unknown("invalid_json")
    if not isinstance(data, dict) or not validate_shape(data):
        logger.warning("日报输入结构无效 %s", path)
        return Unknown("invalid_shape")
    return data


def _read_input(
    path: Path,
    data_dir: Path,
    input_status: dict[str, str] | None,
    validate_shape: Callable[[dict[str, Any]], bool],
) -> dict[str, Any] | Unknown:
    data = _load_json(path, validate_shape)
    if input_status is not None:
        status = data.reason if is_unknown(data) else "ok" if data else "empty"
        input_status[path.relative_to(data_dir).as_posix()] = status
    return data


def _has_scalar_fields(data: dict[str, Any], *keys: str) -> bool:
    return all(not isinstance(data.get(key), (dict, list)) for key in keys)


def _has_pool_shape(data: dict[str, Any], key: str) -> bool:
    count = data.get(key)
    return (not data or (type(count) is int and count >= 0)) and _has_scalar_fields(
        data, "entries_n", "admitted_n", "filter_mode"
    )


def _has_series_shape(data: dict[str, Any]) -> bool:
    return (
        _has_pool_shape(data, "entries_n")
        and isinstance(data.get("counts", {}), dict)
        and _has_scalar_fields(data, "note")
    )


def _has_holding_shape(data: dict[str, Any]) -> bool:
    code = data.get("code")
    return (
        isinstance(code, str)
        and bool(code.strip())
        and _has_scalar_fields(data, "open_qty", "avg_px", "buy_date")
    )


def _trade_number(value: Any) -> float | None:
    if isinstance(value, str):
        try:
            value = float(value)
        except ValueError:
            value = None
    return to_finite_float(value)


def _has_trade_shape(row: dict[str, Any]) -> bool:
    qty = _trade_number(row.get("qty"))
    price = _trade_number(row.get("px"))
    realized = row.get("realized")
    return (
        qty is not None
        and qty > 0
        and price is not None
        and price > 0
        and to_finite_float(qty * price) is not None
        and (realized is None or _trade_number(realized) is not None)
        and _has_scalar_fields(row, "date")
    )


def _has_ledger_shape(data: dict[str, Any]) -> bool:
    return _has_holding_shape(data) and all(
        isinstance(rows, list)
        and all(isinstance(row, dict) and _has_trade_shape(row) for row in rows)
        for rows in (data.get("buys", []), data.get("sells", []))
    )


def _fees_bps(mc_cfg: McConfig, side: str) -> float:
    """单边费用估算 (万分之): 买=佣金+过户, 卖=佣金+印花+过户."""
    base = mc_cfg.commission_bps + mc_cfg.transfer_fee_bps
    return base + mc_cfg.stamp_tax_bps if side == "SELL" else base


def load_account_ledgers(
    mc_cfg: McConfig, k: int, *, input_status: dict[str, str] | None = None
) -> list[dict[str, Any]]:
    """账户 k 的逐标的账本 (accounts/<k>/*.json, 排除 gap_*)."""
    ad = mc_cfg.account_dir(k)
    if not ad.exists():
        return []
    out = []
    for f in sorted(ad.glob("*.json")):
        if f.name.startswith("gap_"):
            continue
        data = _read_input(f, mc_cfg.data_dir, input_status, _has_ledger_shape)
        if not is_unknown(data):
            out.append(data)
    return out


class _AsOfLedger(NamedTuple):
    """单份账本在截面日的重放结果。"""

    buys: list[dict[str, Any]] | None  # None = 流水日期不可判定, 截面无从切分
    sells: list[dict[str, Any]] | None
    held: tuple[float, float, str] | None  # (量, 均价, 末次买入日); 无持仓或不可验证为 None
    issue: str = ""


def _replay_as_of(lg: dict[str, Any], stamp: str) -> _AsOfLedger:
    """按 ``date <= stamp`` 截面重放单份账本 (MC-V2-02b)。

    流水解析复用恢复侧 ``restore._rows_of`` 的 fail-closed 口径; 持仓按策略平均成本法
    重放 (``strategies/momentum_confirm.py::holding_after_buy/holding_after_sell``: 加仓
    按量加权、减仓不改均价、清仓后重新起算; 当日买入不当日卖, 故同日先卖后买)。
    可验证 = 全量流水重放终值与账本 ``open_qty`` 字段 (``restore._open_qty_field``) 一致;
    不一致 (如 ``zeroed_ledger`` 只归零字段) 或流水超卖时截面持仓不可验证, 不回填、不臆造。
    """
    buys_raw = list(lg.get("buys", []))
    sells_raw = list(lg.get("sells", []))
    buys = _rows_of(buys_raw)
    sells = _rows_of(sells_raw)
    if (
        buys is None
        or sells is None
        or any(not _FLOW_DATE_RE.fullmatch(day) for _, _, day in (*buys, *sells))
    ):
        return _AsOfLedger(None, None, None, "undated_flow")
    kept_buys = [raw for raw, row in zip(buys_raw, buys, strict=True) if row[2] <= stamp]
    kept_sells = [raw for raw, row in zip(sells_raw, sells, strict=True) if row[2] <= stamp]
    events = sorted(
        [(day, 0, qty, px) for qty, px, day in sells]
        + [(day, 1, qty, px) for qty, px, day in buys],
        key=lambda event: (event[0], event[1]),
    )
    qty = cost = 0.0
    buy_date = ""
    as_of: tuple[float, float, str] | None = None
    for day, side, q, px in events:
        if as_of is None and day > stamp:
            as_of = (qty, cost, buy_date)
        if side:
            qty += q
            cost += q * px
            buy_date = day
            continue
        if q > qty + _QTY_EPS:
            return _AsOfLedger(kept_buys, kept_sells, None, "oversell")
        cost -= cost * q / qty
        qty -= q
        if qty <= _QTY_EPS:
            qty = cost = 0.0
            buy_date = ""
    field_qty = _open_qty_field(lg.get("open_qty"))
    if is_unknown(field_qty) or round(field_qty, 6) != round(qty, 6):
        return _AsOfLedger(kept_buys, kept_sells, None, "field_flow_mismatch")
    held_qty, held_cost, held_date = as_of or (qty, cost, buy_date)
    if held_qty <= _QTY_EPS:
        return _AsOfLedger(kept_buys, kept_sells, None)
    return _AsOfLedger(
        kept_buys,
        kept_sells,
        (round(held_qty, 6), round(held_cost / held_qty, 4), held_date),
    )


def summarize_account(
    mc_cfg: McConfig,
    k: int,
    ledgers: list[dict[str, Any]],
    ticks: dict[str, Any],
    stamp: str,
    *,
    as_of_replay: bool = False,
) -> dict[str, Any]:
    """单账户汇总: 成交/持仓/现金/NAV/盈亏 (费用按报表口径估算).

    ``as_of_replay=True`` (历史回看): 只计 ``date <= stamp`` 的流水, 持仓由截面重放
    (:func:`_replay_as_of`), 不读 ``ticks`` —— 账本 ``open_qty``/``avg_px`` 与实时行情都是
    「现在」的状态, 混入会让历史 NAV 随以后的成交和报价漂移。无当日封存报价的持仓不估值,
    有持仓或截面不可验证的账户 NAV/盈亏记不可算; 流水日期不可判定时现金同样不可算。
    缺省 False = 当日口径, 与原实现一致。
    """
    buys_n = 0
    sells_n = 0
    buys_today = 0
    sells_today = 0
    buy_notional = 0.0
    sell_notional = 0.0
    fees = 0.0
    realized = 0.0
    positions: list[dict[str, Any]] = []
    position_unknowns: list[dict[str, Any]] = []
    replay_issues: list[str] = []
    cash_known = True
    for lg in ledgers:
        buys: list[dict[str, Any]] = lg.get("buys", [])
        sells: list[dict[str, Any]] = lg.get("sells", [])
        replay = _AsOfLedger(buys, sells, None)
        if as_of_replay:
            replay = _replay_as_of(lg, stamp)
            if replay.issue:
                replay_issues.append(f"{replay.issue}:{lg.get('code')}")
            if replay.buys is None or replay.sells is None:
                cash_known = False
                continue
            buys, sells = replay.buys, replay.sells
        for b in buys:
            notional = float(b.get("qty") or 0) * float(b.get("px") or 0)
            buys_n += 1  # 累计口径 (现金/NAV 推导用)
            buy_notional += notional
            if str(b.get("date", "")) == stamp:
                buys_today += 1
        for s in sells:
            notional = float(s.get("qty") or 0) * float(s.get("px") or 0)
            sells_n += 1
            sell_notional += notional
            realized += float(s.get("realized") or 0.0)
            if str(s.get("date", "")) == stamp:
                sells_today += 1
        if as_of_replay:
            if replay.held is not None:
                held_qty, held_avg, held_date = replay.held
                positions.append(
                    {
                        "code": lg.get("code"),
                        "qty": int(held_qty) if held_qty.is_integer() else held_qty,
                        "avg_px": held_avg,
                        "buy_date": held_date,
                        "last": 0.0,
                        # 历史日无封存报价: 不估值, 更不拿实时价顶替
                        "valuation_source": "unavailable",
                        "valuation_price": None,
                        "unrealized": None,
                    }
                )
            continue
        qty_value = ledger_open_qty(lg)
        if is_unknown(qty_value):
            # 未知持仓不作零仓：保留坏账本事实，NAV 记不可算待人工核对。
            position_unknowns.append(
                {"code": lg.get("code"), "reason": getattr(qty_value, "reason", "unknown")}
            )
            continue
        qty = int(qty_value) if float(qty_value).is_integer() else qty_value
        if qty > 0:
            avg_px = float(lg.get("avg_px") or 0.0)
            last = _last_from_tick(ticks.get(str(lg.get("code", ""))))
            has_quote = last > 0
            positions.append(
                {
                    "code": lg.get("code"),
                    "qty": qty,
                    "avg_px": avg_px,
                    "buy_date": lg.get("buy_date"),
                    "last": last,
                    "valuation_source": "market_quote" if has_quote else "cost",
                    "valuation_price": last if has_quote else avg_px,
                    "unrealized": round((last - avg_px) * qty, 2) if has_quote else None,
                }
            )
    fees += buy_notional * _fees_bps(mc_cfg, "BUY") / 10000.0
    fees += sell_notional * _fees_bps(mc_cfg, "SELL") / 10000.0
    cash_est = mc_cfg.initial_cash - buy_notional + sell_notional - fees
    # 缺行情时估值按成本占位，覆盖数只计入有效行情。
    mkt_value = sum(
        p["qty"] * p["valuation_price"] for p in positions if p["valuation_price"] is not None
    )
    market_quote_n = sum(p["valuation_source"] == "market_quote" for p in positions)
    nav = cash_est + mkt_value
    summary = {
        "account": f"SIM-MC-{k:03d}",
        "series": k,
        "initial_cash": mc_cfg.initial_cash,
        "buys_n": buys_n,
        "sells_n": sells_n,
        "buys_today": buys_today,
        "sells_today": sells_today,
        "buy_notional": round(buy_notional, 2),
        "sell_notional": round(sell_notional, 2),
        "fees_est": round(fees, 2),
        "realized": round(realized, 2),
        "open_positions": positions,
        "position_unknowns": position_unknowns,
        "position_unknown_n": len(position_unknowns),
        "position_data_complete": not position_unknowns,
        "market_quote_n": market_quote_n,
        "missing_quote_n": len(positions) - market_quote_n,
        "cash_est": round(cash_est, 2),
        "nav": round(nav, 2),
        "pnl": round(nav - mc_cfg.initial_cash, 2),
        # initial_cash 可经 MC_INITIAL_CASH 置 0 (env 非 strict 档), 除零会让整份
        # 日报缺失, 与「空池日也出报告」的承诺相悖 → 零资金时收益率记 0。
        "pnl_pct": (
            round((nav / mc_cfg.initial_cash - 1.0) * 100.0, 2) if mc_cfg.initial_cash else 0.0
        ),
    }
    if position_unknowns:
        summary.update(nav=None, pnl=None, pnl_pct=None)
        summary["nav_unavailable_reason"] = "position_unknown"
    if as_of_replay:
        summary["position_replay"] = "; ".join(replay_issues) or "verified"
        if not cash_known:
            reason = "undated_flow"
        elif replay_issues:
            reason = "position_replay_unverifiable"
        elif positions:
            reason = "no_sealed_quote"
        else:
            reason = ""
        if reason:
            summary.update(nav=None, pnl=None, pnl_pct=None, nav_unavailable_reason=reason)
            if not cash_known:
                summary["cash_est"] = None
    return summary


def _last_from_tick(tk: Any) -> float:
    if not isinstance(tk, dict):
        return 0.0
    try:
        last = to_finite_float(float(tk.get("lastPrice") or 0.0))
    except (OverflowError, TypeError, ValueError):
        return 0.0
    return last if last is not None and last > 0 else 0.0


def _sealed_summary(path: Path, today: _dt.date) -> dict[str, Any] | None:
    """报告日当天生成的摘要 = 已封存 (含当日收盘报价), 历史回看只读不覆盖。

    事后回看生成的摘要 (``generated_at`` 晚于报告日) 不算封存: 它不含当日报价证据。
    """
    data = _load_json(
        path,
        lambda d: d.get("date") == today.isoformat() and isinstance(d.get("generated_at"), str),
    )
    if is_unknown(data):
        return None
    generated = parse_iso_cn(data["generated_at"])
    return data if generated is not None and generated.date() == today else None


def _quote_candidate(lg: dict[str, Any]) -> bool:
    """估值报价候选：未知持仓按「可能持仓」纳入，不静默当零仓。"""
    qty = ledger_open_qty(lg)
    if is_unknown(qty):
        return True
    return qty > 0


def run_daily_report(mc_cfg: McConfig, today: _dt.date, *, xtdata: Any = None) -> dict[str, Any]:
    """生成收盘日报 (json + md). 空池日/未拉起日也出报告.

    ``today`` 早于当前 CN 日 = 历史回看: 流水按截面重放、不取实时行情
    (:func:`summarize_account`), 报告日当天已封存的摘要原样返回、不重写。
    """
    as_of_replay = today < _cn_today()
    if xtdata is None and not as_of_replay:
        from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

        prepare_xtquant_entry()
        from xtquant import xtdata as _xt

        xtdata = _xt

    mc_cfg.ensure_dirs()
    stamp = date_stamp(today)
    rdir = mc_cfg.reports_dir
    if as_of_replay:
        sealed = _sealed_summary(rdir / f"summary_{stamp}.json", today)
        if sealed is not None:
            logger.info("历史回看 %s: 当日封存摘要已在, 保留原件不覆盖", stamp)
            return sealed
    input_status: dict[str, str] = {}
    ledgers_by_k: dict[int, list[dict[str, Any]]] = {}
    ledger_input_complete: dict[int, bool] = {}
    for k in SERIES:
        account_inputs: dict[str, str] = {}
        ledgers_by_k[k] = load_account_ledgers(mc_cfg, k, input_status=account_inputs)
        ledger_input_complete[k] = all(state == "ok" for state in account_inputs.values())
        input_status.update(account_inputs)
    # 持仓估值行情 (批量 get_full_tick; 15:10 收盘后 lastPrice=收盘价)。
    # 历史回看不取: 实时价不是报告日价格。
    open_codes = sorted(
        {
            str(lg.get("code", ""))
            for ledgers in ledgers_by_k.values()
            for lg in ledgers
            if not as_of_replay and _quote_candidate(lg)
        }
    )
    ticks: dict[str, Any] = {}
    if open_codes:
        for i in range(0, len(open_codes), 500):
            try:
                ticks.update(xtdata.get_full_tick(open_codes[i : i + 500]) or {})
            except Exception:
                logger.warning("估值行情批量查询失败 (本批跳过)", exc_info=True)

    pool_summary: dict[str, dict[str, Any]] = {}
    for name in ("primary", "intermediate", "advanced"):
        count_key = "admitted_n" if name == "advanced" else "entries_n"
        data = _read_input(
            mc_cfg.pool_dir / f"{name}_{stamp}.json",
            mc_cfg.data_dir,
            input_status,
            partial(_has_pool_shape, key=count_key),
        )
        if not is_unknown(data):
            pool_summary[name] = {
                "entries_n": data.get("entries_n"),
                "admitted_n": data.get("admitted_n"),
                "filter_mode": data.get("filter_mode"),
            }
    series_summary: dict[str, dict[str, Any]] = {}
    for k in SERIES:
        data = _read_input(
            mc_cfg.series_dir / f"series_{k}_{stamp}.json",
            mc_cfg.data_dir,
            input_status,
            _has_series_shape,
        )
        if not is_unknown(data):
            series_summary[str(k)] = {
                "entries_n": data.get("entries_n"),
                "counts": data.get("counts"),
                "note": data.get("note", ""),
            }
    gaps: dict[str, list[dict[str, Any]]] = {}
    for k in SERIES:
        for f in sorted(mc_cfg.account_dir(k).glob(f"gap_{stamp}_*.json")):
            data = _read_input(f, mc_cfg.data_dir, input_status, _has_holding_shape)
            if not is_unknown(data):
                gaps.setdefault(str(k), []).append(data)

    accounts = []
    for k in SERIES:
        account = summarize_account(
            mc_cfg, k, ledgers_by_k[k], ticks, stamp, as_of_replay=as_of_replay
        )
        account["ledger_input_complete"] = ledger_input_complete[k]
        if not ledger_input_complete[k]:
            account.update(cash_est=None, nav=None, pnl=None, pnl_pct=None)
        accounts.append(account)
    total_pnl_complete = all(ledger_input_complete.values()) and all(
        a["pnl"] is not None for a in accounts
    )
    total_pnl = round(sum(a["pnl"] for a in accounts), 2) if total_pnl_complete else None
    input_errors = {
        path: state
        for path, state in input_status.items()
        if state not in {"ok", "empty", "missing"}
    }
    input_health = {
        "input_degraded": bool(input_errors) or not total_pnl_complete,
        "input_errors_n": len(input_errors),
        "total_pnl_complete": total_pnl_complete,
    }
    valuation_coverage = {
        "open_positions_n": sum(len(a["open_positions"]) for a in accounts),
        "market_quote_n": sum(a["market_quote_n"] for a in accounts),
        "missing_quote_n": sum(a["missing_quote_n"] for a in accounts),
    }
    report = {
        "date": today.isoformat(),
        "generated_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "pools": pool_summary,
        "series": series_summary,
        "gaps": gaps,
        "accounts": accounts,
        "total_pnl": total_pnl,
        "input_status": input_status,
        "input_errors": input_errors,
        **input_health,
        **valuation_coverage,
    }
    if as_of_replay:
        report["valuation_mode"] = "as_of_replay"
        logger.info("历史回看 %s: 按截面流水重放, 未取实时行情", stamp)
    # 原子落盘 (与子系统其余产物同纪律): 直写在与手工重跑并发/写中途被杀时会留下
    # 半截 JSON, 而读侧 _load_json 把 ValueError 吞成 None → 静默当成「没有报告」。
    atomic_write_json(rdir / f"summary_{stamp}.json", report)
    atomic_write_text(rdir / f"summary_{stamp}.md", _render_markdown(mc_cfg, report))
    atomic_write_json(
        mc_cfg.heartbeat_dir / "mc_report.json",
        {
            "ts": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "date": today.isoformat(),
            "accounts_n": len(accounts),
            "total_pnl": total_pnl,
            **input_health,
            **valuation_coverage,
            **batch_key_fields("mc_report", mc_cfg.heartbeat_dir.parent, today=today),
        },
    )
    logger.info("动能确认日报落盘: %s (总盈亏 %s)", rdir / f"summary_{stamp}.md", total_pnl)
    return report


def _render_markdown(mc_cfg: McConfig, report: dict[str, Any]) -> str:
    lines = [f"# 动能确认股票池系列日报 {report['date']}", ""]
    lines.append(f"账户: {len(report['accounts'])} 个 × 初始 {mc_cfg.initial_cash:,.0f} 元")
    as_of_replay = report.get("valuation_mode") == "as_of_replay"
    if as_of_replay:
        lines.append(
            "> 历史回看: 持仓按本日及以前流水重放, 未取实时行情;"
            " 无当日封存报价的持仓不估值, 所在账户净值和盈亏不可算。"
        )
    if report.get("input_degraded"):
        lines.append("## 部分输入不可用")
        for path, state in report["input_errors"].items():
            lines.append(f"- `{path}`：{state}")
        incomplete = [a["account"] for a in report["accounts"] if not a["ledger_input_complete"]]
        if incomplete:
            lines.append(f"> 账本不完整的账户净值和总盈亏不可算：{', '.join(incomplete)}。")
        for a in report["accounts"]:
            if a.get("nav_unavailable_reason"):
                lines.append(
                    f"> {a['account']} 历史截面净值不可算：{a['nav_unavailable_reason']}"
                    f"（持仓重放 {a['position_replay']}）。"
                )
    if report["pools"]:
        lines.append("## 池链")
        for name, info in report["pools"].items():
            extra = ""
            if info.get("filter_mode"):
                extra = f" (filter_mode={info['filter_mode']})"
            if name == "advanced":
                lines.append(f"- 高级池: admitted {info.get('admitted_n')} 条{extra}")
            else:
                lines.append(f"- {name}: {info.get('entries_n')} 只")
    if report["series"]:
        lines.append("## 五窗口系列池")
        for k, info in sorted(report["series"].items()):
            lines.append(
                f"- 系列 {k} (09:30-09:{30 + int(k):02d}): {info.get('entries_n')} 只 {info.get('counts') or ''}"
            )
    if report["gaps"]:
        lines.append("## 引擎重启缺口 (Sandbox 状态不持久, 持仓清零留痕)")
        for k, items in report["gaps"].items():
            for g in items:
                lines.append(
                    f"- 账户 {k}: {g.get('code')} 原持仓 {g.get('open_qty')} 股 @{g.get('avg_px')} 已清零"
                )
        lines.append(
            "> NAV 口径注: 引擎重启后 Sandbox 资金/持仓回到初始值, 当日 NAV/盈亏"
            "与重启前不可直接比较, 缺口以上表为准。"
        )
    lines.append("## 账户汇总")
    if "market_quote_n" in report:
        lines.append(
            f"行情估值覆盖 {report['market_quote_n']}/{report['open_positions_n']} 笔持仓。"
        )
    lines.append("| 账户 | 今日买入 | 今日卖出 | 累计已实现 | 持仓数 | NAV | 总盈亏 | 收益率 |")
    lines.append("|---|---|---|---|---|---|---|---|")
    for a in report["accounts"]:
        nav = f"{a['nav']:,.2f}" if a["nav"] is not None else "不可算"
        pnl = f"{a['pnl']:,.2f}" if a["pnl"] is not None else "不可算"
        pnl_pct = f"{a['pnl_pct']}%" if a["pnl_pct"] is not None else "不可算"
        lines.append(
            f"| {a['account']} | {a['buys_today']} | {a['sells_today']} | {a['realized']:,.2f} "
            f"| {len(a['open_positions'])} | {nav} | {pnl} | {pnl_pct} |"
        )
    total_pnl = f"{report['total_pnl']:,.2f}" if report["total_pnl"] is not None else "不可算"
    lines.append(f"| **合计** | | | | | | **{total_pnl}** | |")
    for a in report["accounts"]:
        if a["open_positions"]:
            lines.append(f"### {a['account']} 持仓")
            for p in a["open_positions"]:
                up = f"{p['unrealized']:,.2f}" if p["unrealized"] is not None else "无行情"
                lines.append(
                    f"- {p['code']} {p['qty']} 股 成本 {p['avg_px']:.3f} "
                    f"(买入日 {p['buy_date']}) 未实现 {up}"
                )
            if a["missing_quote_n"] and as_of_replay:
                lines.append(
                    f"> 注: 其中 {a['missing_quote_n']} 只无当日封存报价, 未估值 (净值不可算)。"
                )
            elif a["missing_quote_n"]:
                # 缺价持仓按成本价兜底估值 → NAV 不再被"行情缺失"读成"策略巨亏",
                # 但读数仍须显式标注, 否则 md 与 json 的口径注记不对称 (审计 2026-08-22)
                lines.append(
                    f"> 注: 其中 {a['missing_quote_n']} 只无行情, 已按成本价估值 (NAV 未含其涨跌)。"
                )
    lines.append("")
    lines.append(
        "> 全仿真口径: NT Sandbox 本地撮合 (零滑点零费率), 费用/滑点按报表参数"
        f" (佣金 {mc_cfg.commission_bps}‱ 印花 {mc_cfg.stamp_tax_bps}‱ 过户 "
        f"{mc_cfg.transfer_fee_bps}‱) 估算。"
    )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.env_utils import load_channel_env, scoped_env

    _cur = Path(__file__).resolve().parents[2]
    load_channel_env(_cur, _cur.parent)
    parser = argparse.ArgumentParser(description="动能确认收盘日报 (15:10)")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    # PYTHONUTF8 是**进程级口径覆盖**, 权威入口 = env_utils.scoped_env
    # (.trae/rules/authority_sources.md §环境变量): 退出即还原。原
    # os.environ.setdefault 只在缺失时写入却**永不还原** —— 测试/宿主在 pytest
    # 长驻进程内直调 main() 会把 UTF-8 模式永久留在宿主 env, 而宿主解释器启动
    # 早于本行、locale 仍是 cp936 ⇒ 后续 subprocess.run(..., text=True) 由父进程
    # 按 GBK 解子进程 UTF-8 输出 ⇒ reader 线程 UnicodeDecodeError ⇒
    # result.stderr=None（2026-09-30 S16 定位: pytest-5p 分片顺序/批量态假红触发源）。
    with scoped_env("PYTHONUTF8", "1"):
        today = (
            _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
            if args.date
            else _cn_today()
        )
        mc_cfg = McConfig.from_env()
        try:
            run_daily_report(mc_cfg, today)
        except Exception:
            logger.exception("report 失败")
            return 1
        return 0


__all__ = ["load_account_ledgers", "run_daily_report", "summarize_account"]


if __name__ == "__main__":
    import sys

    sys.exit(main())
