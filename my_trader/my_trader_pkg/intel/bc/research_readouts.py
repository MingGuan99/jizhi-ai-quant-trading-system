"""bc.watch 研究批价格类退出读数装配（从 ``bc.research`` 下沉，签名与口径不变）。

在池复盘与准入预跑（WATCH-01-B）共用同一实现；``cache`` 让同一批内第二次装配复用第一次
的全市场行情与作顶分档表（P3-1，2026-12-11 独审：预跑不再重复全量装载全市场行情），
只为缓存未覆盖的代码补取 bar。行情装载函数由调用方注入（研究批传入其模块级
``_default_market_loader``，测试替换该名即生效）。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any, Callable, Mapping, Sequence

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc import params as bcparams
from my_trader_pkg.intel.bc import research_pack as pack
from my_trader_pkg.intel.bc import watch_exits
from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.bc.research")

Readouts = tuple[
    Mapping[str, Any] | None,
    dict[str, Any],
    dict[str, float],
    dict[str, float],
    float | None,
    float | None,
    dict[str, Any],
]


def _no_jgjj(_symbols: Any) -> dict[str, Any]:
    return {}


def _load_market(
    cfg: Any,
    store: Any,
    biz_date: _dt.date,
    row_codes: set[str],
    p: bcparams.BcParams,
    loader: Callable[..., Any],
) -> dict[str, Any]:
    """全市场（可投域 ∪ 行代码）行情 + 作顶分档表 + 接不住阈值，一次装配。"""
    # 接不住阈值与作顶分档表同文件、同 PIT 闸（C-04 残留：观察池退出此前只传指数不传阈值，
    # evaluate_exits 恒记 overload_threshold_missing ⇒「接不住」退出从未判定）。
    from my_trader_pkg.intel.bc.scan_helpers import top_turnover_table_pit_gated

    top_table, top_note = top_turnover_table_pit_gated(cfg, biz_date)
    if top_note:
        logger.info("bc.watch 退出读数：%s", top_note)
    threshold = bcexits.overload_threshold_from_table(top_table, biz_date) if top_table else None
    universe = {str(r["code"]) for r in store.universe_rows(biz_date) or [] if r["in_investable"]}
    codes = sorted((universe | row_codes) - {""})
    market = loader(cfg, codes, biz_date, jgjj_loader=_no_jgjj) or {}
    bars = dict(market.get("bars_by_code") or {})
    shares = dict(market.get("float_shares_by_code") or {})
    as_of, days, cursor = biz_date.isoformat(), [], biz_date
    for _ in range(int(p.top_rolling_days)):
        days.append(cursor.isoformat())
        cursor = previous_trading_day(cursor)
    days.sort()
    table: dict[str, float] = {}
    if bars and shares:
        records = bcexits.top_turnover_records(bars, shares, p, trading_days=days, as_of=as_of)
        cells = bcexits.calibrate_top_turnover(records, p, trading_days=days, as_of=as_of)["table"]
        for name, cell in cells.items():
            amount = pack.finite_or_none(cell.get("amount"))
            if amount is not None and amount > 0:
                table[str(name)] = amount
    return {"codes": set(codes), "bars": bars, "shares": shares, "table": table, "th": threshold}


def exit_readouts(
    cfg: Any,
    store: Any,
    biz_date: _dt.date,
    rs: Sequence[Mapping[str, Any]],
    p: bcparams.BcParams,
    *,
    loader: Callable[..., Any],
    cache: dict[str, Any] | None = None,
) -> Readouts:
    """退出读数：环境行/全市场 bars/分档作顶表/逐票作顶额/接不住指数/接不住阈值/隔日校验。

    装配失败时调用方整体降级为「价格类退出闸本轮不判定」。``cache`` 非 ``None`` 时首次装配
    结果写入其中，后续调用只为缓存未覆盖的代码补取 bar（作顶分档表沿用首次口径）。
    """
    env_row = store.bc_env_by_date(biz_date)
    raw = env_row.get("overload_index") if isinstance(env_row, Mapping) else None
    overload = float(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
    if not rs:
        return env_row, {}, {}, {}, overload, None, {}
    row_codes = {str(row.get("code") or "") for row in rs} - {""}
    market = cache.get("market") if cache is not None else None
    if market is None:
        market = _load_market(cfg, store, biz_date, row_codes, p, loader)
        if cache is not None:
            cache["market"] = market
    elif missing := sorted(row_codes - market["codes"]):
        extra = loader(cfg, missing, biz_date, jgjj_loader=_no_jgjj) or {}
        market["bars"].update(extra.get("bars_by_code") or {})
        market["shares"].update(extra.get("float_shares_by_code") or {})
        market["codes"].update(missing)
    bars, shares, table = market["bars"], market["shares"], market["table"]
    as_of = biz_date.isoformat()
    top_by_code: dict[str, float] = {}
    checks: dict[str, Any] = {}
    for row in rs:
        code = str(row.get("code") or "")
        by_day = {str(bar.biz_date): bar for bar in bcbars.as_bars(bars.get(code) or [])}
        shares_n = shares.get(code)
        usable = [bar for bar in by_day.values() if str(bar.biz_date) <= as_of]
        if usable and isinstance(shares_n, (int, float)) and not isinstance(shares_n, bool):
            value = table.get(p.bucket_of(usable[-1].close * float(shares_n)))
            if value is not None:
                top_by_code[code] = value
        # 隔日溢价（D-11，2026-12-03 用户裁决 R11 选 B；SPEC §9.4）：T+1=使用日（payload.use_date）
        # 开盘对昨收=研究日 D 收盘，使用日当晚即判。2026-12-10 口径修订后 entered_at 是研究日 D，
        # 不再直接当 T+1 用；单行 use_date 脏值只降级该行的隔日读数，不得清空整批价格退出证据。
        day = watch_exits.use_day(row)
        if day is None:
            logger.warning(
                "bc.watch 退出读数跳过不可解析使用日: code=%s entered_at=%r",
                code,
                row.get("entered_at"),
            )
            continue
        prev = previous_trading_day(day)
        if day <= biz_date and day.isoformat() in by_day and prev.isoformat() in by_day:
            checks[code] = bcexits.next_day_check(by_day[day.isoformat()], by_day[prev.isoformat()])
    return env_row, bars, table, top_by_code, overload, market["th"], checks


__all__ = ["Readouts", "exit_readouts"]
