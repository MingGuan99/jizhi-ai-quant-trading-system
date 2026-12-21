"""长线池撮合桥 v2 (B5 #12 增强, 2026-09-14 用户指令一次到位).

v1 (2026-09-14, #5422) 已落地确定性撮合 (T+1 开盘买/T+5 收盘卖/涨跌停/量能帽/
费用)。v2 收掉 v1 的三处「未建模」+ 一处真缺陷，并补资金账本:

1. **停牌顺延 (v1 真缺陷)**: v1 用 df 位置索引迭代，停牌缺 bar 会让后一日
   bar 静默顶位 —— 成交日错、昨收基准错、defer 恒 0。v2 改**日历驱动**:
   逐交易日经注入日历 ``next_td`` (缺省 ``market.trading_session.next_trading_day``,
   XSHG 权威) 枚举，按日期查 bar; 期望日无 bar 且 ≤ 数据地平线 = 停牌 (跳过、
   不消耗跌停顺延预算); 期望日 > 数据地平线 = ``insufficient_bars`` (诚实区分)。
2. **ST 档位 5 日持有期内变动**: 档位不再只看决策日 name —— ``day_rows``
   覆盖 entry/exit 窗口日，逐日取 universe PIT ``is_st`` 旗标直调
   ``a_share_market_rules.limit_coefficient`` (与 ``limit_pct_for`` 同一权威表,
   非新权威); 缺日回退决策日 name; ``as_of`` 日期感知主板 ST 5%→10% 新规。
3. **资金账本 (替代 v1 各信号独立定额)**: 日历顺序事件循环 + 现金簿/持仓簿;
   信号日等额切片 ``budget=capital/n_signal`` 以**可用现金**为硬上限 (现金
   不足按代码序先到先得、剩余成员 ``cash_shortage`` 诚实跳过) —— v1 在信号
   日 <5 时并发持仓名义 > 本金 (静默加杠杆) 的问题在此消除; 卖出 (含顺延)
   成交日回款。逐交易日 mark-to-market 净值曲线。
4. **换手度量**: SPEC §8.2 语义是「年换手率度量对照机构 1-2 倍参考线」——
   输出日换手 (Σ成交名义 / 2×NAV) + 年化估算, **不加硬帽** (度量非闸门)。
5. **顺延/停牌强平**: 跌停顺延 > ``max_defer_days`` 或 entry 后超
   ``_HARD_EXIT_CAP_DAYS`` 交易日仍未成交 → 按当日收盘强制平仓, 计入
   ``exit_reasons`` 的 forced 类 + ``n_a_kill_forced`` (顺延损失计入 PnL 与
   A 杀统计, intel.board_liquidity docstring「回测域计入 A 杀统计」的落地)。
6. **滑点参数化**: 初值 ``_LT_SLIPPAGE=0.1%`` 提升为配置
   ``IntelConfig.lt_backtest_slippage`` (标定域); 标定触发 = lt 泳道 paper
   成交 ≥30 笔 (数据源 data/intel/paper_portfolio/paper_*.json fills),
   重估 → 人工审批 → 改 config (长线 SPEC §10.3 参数生命周期)。

本模块只做「规则判定 + 成交回放 + 组合记账」纯函数 (无 IO); 行情/快照/日历
由调用方注入 (``bars_by_code`` / ``day_rows`` / ``next_td``)。
验收用例见 tests/test_intel_lt_matching_bridge.py。
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from my_trader_pkg.adapters.common.a_share_market_rules import limit_coefficient
from my_trader_pkg.intel import capacity
from my_trader_pkg.intel.lt.diagnostic_contract import diagnostic_fields
from my_trader_pkg.intel.momentum_entry import limit_pct_for
from my_trader_pkg.intel import board_liquidity as liquidity

# 长线大盘股双边滑点标定域初值 (未标定): 结构上界 = 半价差 + ADV 参与度冲击,
# 长线大盘股保守取 0.1%; 配置覆盖键 = IntelConfig.lt_backtest_slippage。
_LT_SLIPPAGE = 0.001
# 卖出跌停顺延预算 (交易日; 顺延只计跌停日, 停牌日不消耗)
_MAX_DEFER_DAYS = 5
# fwd5 持有期: D+1 开盘买入 → D+5 收盘首卖 (首卖日 = entry 后 4 个交易日)
_HOLD_DAYS = 5
# entry 后超出该交易日数仍未成交 → 强制平仓 (A 杀极端段; 2026-09-14 用户裁决)
_HARD_EXIT_CAP_DAYS = 10
# 默认回测资金 (元)
_DEFAULT_CAPITAL = 1_000_000.0
# A 股最小价格档位 (元)
_PRICE_TICK = 0.01
# A 股整手股数
_LOT_SIZE = 100
# 年化交易日数 (换手年化口径, 与 portfolio_simulator 同款)
_TRADING_DAYS_PER_YEAR = 250

_BUY = "BUY"
_SELL = "SELL"


@dataclass(frozen=True)
class LtFill:
    """单边成交记录 (买/卖各一条, 交易由买卖两条配对)。"""

    layer: str
    code: str
    decision_date: _dt.date
    side: str
    fillable: bool
    fill_date: _dt.date | None
    fill_price: float | None  # 含滑点成交价 (四舍五入到分)
    shares: int
    notional: float  # 实际成交名义 (元, 未成交时 0)
    fee: float  # 该笔费用 (元, 未成交时 0)
    reason: str
    defer_days: int


@dataclass(frozen=True)
class LtTrade:
    """一笔完整交易 (买入 + 卖出配对), PnL 含双边费用。"""

    layer: str
    code: str
    decision_date: _dt.date
    entry: LtFill
    exit: LtFill
    pnl: float | None  # None = 数据地平线外未成交 (未实现盈亏进 NAV 盯市)
    ret_pct: float | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "layer": self.layer,
            "code": self.code,
            "decision_date": self.decision_date.isoformat(),
            "entry_date": self.entry.fill_date.isoformat() if self.entry.fill_date else None,
            "entry_price": self.entry.fill_price,
            "exit_date": self.exit.fill_date.isoformat() if self.exit.fill_date else None,
            "exit_price": self.exit.fill_price,
            "shares": self.entry.shares,
            "entry_fee": round(self.entry.fee, 2),
            "exit_fee": round(self.exit.fee, 2),
            "exit_reason": self.exit.reason,
            "exit_defer_days": self.exit.defer_days,
            "pnl": round(self.pnl, 2) if self.pnl is not None else None,
            "ret_pct": round(self.ret_pct, 6) if self.ret_pct is not None else None,
        }


@dataclass
class _Pos:
    """持仓簿行 (内部态, 事件循环内变异)。"""

    layer: str
    code: str
    decision_date: _dt.date
    entry_date: _dt.date
    entry_price: float
    shares: int
    entry_notional: float
    entry_fee: float
    exit_due: _dt.date  # 首卖日 = entry 后 4 个交易日 (D+5)
    last_close: float  # 最近可见收盘 (盯市)
    name: str = ""  # 决策日名称 (档位回退口径)
    state: str = "open"  # open / exited / open_data_end
    defer_days: int = 0
    suspension_days: int = 0
    exit: LtFill | None = None


@dataclass
class _Ledger:
    """层内可变账本 (现金簿/持仓簿/留痕), 事件循环内变异。"""

    cash: float
    positions: list[_Pos] = field(default_factory=list)
    trades: list[LtTrade] = field(default_factory=list)
    reasons: dict[str, int] = field(default_factory=dict)
    exit_reasons: dict[str, int] = field(default_factory=dict)
    nav_curve: list[dict[str, Any]] = field(default_factory=list)
    day_traded: dict[_dt.date, float] = field(default_factory=dict)


def _date_index(df: Any) -> list[_dt.date]:
    """df.index → date 列表, 与 df 行逐位对齐 (哨兵契约同 board_fill_simulator)。"""
    import pandas as pd

    out: list[_dt.date] = []
    for x in list(df.index):
        parsed = pd.to_datetime(x, errors="coerce")
        out.append(_dt.date.min if pd.isna(parsed) else parsed.date())
    return out


def _venue_class(code: str) -> tuple[str, str]:
    """6 位裸码 → (instrument_class, market_id) —— 费用单源口径。"""
    prefix = code[:1]
    if prefix == "6":
        return "SSE_STOCK", "1"
    if prefix in ("0", "3"):
        return "SZSE_STOCK", ""
    return "BSE_STOCK", ""


def _close_of(df: Any, pos: int) -> float:
    return float(df.iloc[pos]["close"])


def _open_of(df: Any, pos: int) -> float:
    return float(df.iloc[pos]["open"])


def _amount_of(df: Any, pos: int) -> float | None:
    """当日成交额 (元); 缺 amount 列回退 volume × close。"""
    row = df.iloc[pos]
    if "amount" in df.columns and row["amount"] is not None:
        amount = float(row["amount"])
        if math.isfinite(amount) and amount > 0:
            return amount
    if "volume" in df.columns and row["volume"] is not None:
        volume = float(row["volume"])
        close = _close_of(df, pos)
        if math.isfinite(volume) and math.isfinite(close) and volume > 0 and close > 0:
            return volume * close
    return None


def _fill_price(price: float, side: str, slippage: float) -> float:
    """成交价 = 基准价 × (1 ± 滑点), 四舍五入到分。"""
    if side == _BUY:
        return round(price * (1.0 + slippage) / _PRICE_TICK) * _PRICE_TICK
    return round(price * (1.0 - slippage) / _PRICE_TICK) * _PRICE_TICK


def _tier(
    code: str, day: _dt.date, day_rows: dict[str, dict[str, dict[str, Any]]], fallback_name: str
) -> float:
    """当日涨跌停档位: 优先 universe PIT is_st 旗标直调权威表; 缺行回退 name 口径。

    ``limit_coefficient`` 与 ``limit_pct_for`` 同为
    ``adapters.common.a_share_market_rules`` 权威表消费方 (非双实现);
    主板 ST 5%→10% 新规由 ``as_of`` 日期感知。
    """
    row = (day_rows.get(day.isoformat()) or {}).get(code)
    if row is not None and isinstance(row.get("is_st"), (int, float)):
        return float(limit_coefficient(code, is_st=bool(row["is_st"]), as_of=day))
    return limit_pct_for(code, fallback_name, day)


def _add_trading_days(start: _dt.date, n: int, next_td: Callable[[_dt.date], _dt.date]) -> _dt.date:
    """start 后第 n 个交易日 (n=0 → start 本身)。"""
    out = start
    for _ in range(n):
        out = next_td(out)
    return out


def _close_position(
    lg: _Ledger,
    p: _Pos,
    sell_price: float,
    *,
    fee_manager: Any,
) -> None:
    """卖出成交: 回款现金 + 计费 + 生成交易记录 (p.exit 已含 reason/fill_date)。"""
    prev = p.exit
    if prev is None or prev.fill_date is None:
        # 调用方契约: 先落 p.exit (reason/fill_date/defer_days) 再入账
        raise RuntimeError("_close_position 需调用方先设置 p.exit 及其 fill_date")
    proceeds = p.shares * sell_price
    exit_fee = float(fee_manager.estimate_total(proceeds, _SELL, *_venue_class(p.code)))
    p.exit = LtFill(
        p.layer,
        p.code,
        p.decision_date,
        _SELL,
        True,
        prev.fill_date,
        sell_price,
        p.shares,
        round(proceeds, 2),
        round(exit_fee, 2),
        prev.reason,
        prev.defer_days,
    )
    lg.cash += proceeds - exit_fee
    pnl = proceeds - p.entry_notional - p.entry_fee - exit_fee
    lg.trades.append(
        LtTrade(
            p.layer,
            p.code,
            p.decision_date,
            LtFill(
                p.layer,
                p.code,
                p.decision_date,
                _BUY,
                True,
                p.entry_date,
                p.entry_price,
                p.shares,
                p.entry_notional,
                p.entry_fee,
                "filled",
                0,
            ),
            p.exit,
            round(pnl, 2),
            round(pnl / p.entry_notional, 6) if p.entry_notional else None,
        )
    )
    # 卖腿按**实际卖出名义** (shares × sell_price) 记账 (2026-09-15 增量审计
    # IB-6): 旧实现用 entry_notional —— 持有期涨跌后两者可偏离数成, 换手
    # 度量 (SPEC §8.2 成交名义口径) 对涨跌大的成员失真; 买腿 entry_notional
    # 即买腿实际成交名义, 两侧对称。
    lg.day_traded[prev.fill_date] = lg.day_traded.get(prev.fill_date, 0.0) + proceeds


def _exit_one(
    lg: _Ledger,
    p: _Pos,
    t: _dt.date,
    *,
    bars_by_code: dict[str, Any],
    pos_by_date: dict[str, dict[_dt.date, int]],
    horizon: dict[str, _dt.date | None],
    day_rows: dict[str, dict[str, dict[str, Any]]],
    slippage: float,
    max_defer_days: int,
    fee_manager: Any,
    next_td: Callable[[_dt.date], _dt.date],
) -> None:
    """单仓卖出尝试 (t 为日历交易日): 停牌跳过/跌停顺延/超帽强平/地平线停摆。"""
    h = horizon.get(p.code)
    if h is None or t > h:
        p.state = "open_data_end"
        p.exit = LtFill(
            p.layer,
            p.code,
            p.decision_date,
            _SELL,
            False,
            None,
            None,
            0,
            0.0,
            0.0,
            "insufficient_bars",
            p.defer_days,
        )
        lg.exit_reasons["insufficient_bars"] = lg.exit_reasons.get("insufficient_bars", 0) + 1
        return
    hard_cap = _add_trading_days(p.entry_date, _HARD_EXIT_CAP_DAYS, next_td)
    i = pos_by_date.get(p.code, {}).get(t)
    if i is None:
        # 停牌 (数据地平线内缺 bar): 不消耗顺延预算; 超硬帽按最后可见收盘强平
        p.suspension_days += 1
        if t >= hard_cap:
            price = _fill_price(p.last_close, _SELL, slippage)
            p.state = "exited"
            p.exit = LtFill(
                p.layer,
                p.code,
                p.decision_date,
                _SELL,
                True,
                t,
                price,
                p.shares,
                round(p.shares * price, 2),
                0.0,
                "window_exhausted_forced",
                p.defer_days,
            )
            lg.exit_reasons["a_kill_forced"] = lg.exit_reasons.get("a_kill_forced", 0) + 1
            _close_position(lg, p, price, fee_manager=fee_manager)
        return
    # i ≥ 1 恒成立 (entry 已要求 i≥1, 卖出日晚于 entry 日)
    prev_close = _close_of(bars_by_code[p.code], i - 1)
    close = _close_of(bars_by_code[p.code], i)
    tier = _tier(p.code, t, day_rows, p.name)
    if liquidity.limit_down_open(close, prev_close, tier):
        p.defer_days += 1
        if p.defer_days > max_defer_days or t >= hard_cap:
            price = _fill_price(close, _SELL, slippage)
            p.state = "exited"
            p.exit = LtFill(
                p.layer,
                p.code,
                p.decision_date,
                _SELL,
                True,
                t,
                price,
                p.shares,
                round(p.shares * price, 2),
                0.0,
                "limit_down_defer_exhausted_forced",
                p.defer_days,
            )
            lg.exit_reasons["a_kill_forced"] = lg.exit_reasons.get("a_kill_forced", 0) + 1
            _close_position(lg, p, price, fee_manager=fee_manager)
        return
    price = _fill_price(close, _SELL, slippage)
    p.state = "exited"
    p.exit = LtFill(
        p.layer,
        p.code,
        p.decision_date,
        _SELL,
        True,
        t,
        price,
        p.shares,
        round(p.shares * price, 2),
        0.0,
        "filled",
        p.defer_days,
    )
    _close_position(lg, p, price, fee_manager=fee_manager)


def _mark(
    lg: _Ledger,
    t: _dt.date,
    *,
    bars_by_code: dict[str, Any],
    pos_by_date: dict[str, dict[_dt.date, int]],
    capital: float,
) -> None:
    """逐交易日 mark-to-market: 更新持仓收盘价并落净值点。"""
    value = lg.cash
    for p in lg.positions:
        if p.state == "exited":
            continue
        i = pos_by_date.get(p.code, {}).get(t)
        if i is not None:
            p.last_close = _close_of(bars_by_code[p.code], i)
        value += p.shares * p.last_close
    lg.nav_curve.append(
        {
            "biz_date": t.isoformat(),
            "nav": round(value / capital, 6),
            "cash": round(lg.cash, 2),
            "position_value": round(value - lg.cash, 2),
        }
    )


def _run_layer(
    *,
    cfg: Any,
    series: dict[str, Any],
    layer: str,
    days: list[str],
    bars_by_code: dict[str, Any],
    day_rows: dict[str, dict[str, dict[str, Any]]],
    capital: float,
    slippage: float,
    max_defer_days: int,
    fee_manager: Any,
    next_td: Callable[[_dt.date], _dt.date],
    top_n: int | None,
) -> dict[str, Any]:
    """单层撮合回放 (模块级, 避免 B023 闭包捕获循环变量)。"""
    from my_trader_pkg.intel.lt.pit_series import lt_pit_investable_members

    # 信号日 = 有可投成员的观测日; 买入日 = 下一交易日 (日历口径)
    entries_by_day: dict[_dt.date, list[tuple[str, _dt.date, str, float | None]]] = {}
    for day_text in days:
        day = _dt.date.fromisoformat(day_text)
        members = lt_pit_investable_members(series, day, layer)
        if top_n is not None and len(members) > top_n:
            members = members[:top_n]
        if not members:
            continue
        entry_day = next_td(day)
        rows = day_rows.get(day_text) or {}
        for code in members:
            row = rows.get(code)
            name = str((row or {}).get("name") or "")
            adv = (row or {}).get("adv_20d")
            entries_by_day.setdefault(entry_day, []).append((code, day, name, adv))
    # IB-4 (2026-09-16 S4 清算): 桥自称模拟 lt 泳道组合的可交易净值, 参与度
    # 帽口径须与该泳道组合约束一致 (portfolio._lt_capacity_cfg 覆盖为
    # lt_participation_limit=10%, §9.1「只换配置不改公式」) —— 旧实现直读父链
    # cfg.participation_limit (5%), ADV 受限成员的成交名义被系统性腰斩。
    _lt_limit = float(getattr(cfg, "lt_participation_limit", 0) or 0)
    if _lt_limit:
        try:
            import dataclasses

            cap_cfg = dataclasses.replace(cfg, participation_limit=_lt_limit)
        except TypeError:  # 非 dataclass 测试替身 → 轻量视图 (portfolio 同款)
            import types

            cap_cfg = types.SimpleNamespace(participation_limit=_lt_limit)
    else:
        cap_cfg = cfg

    budget_per_day = capital / len(entries_by_day) if entries_by_day else 0.0

    # 逐码日期→位置索引 + 数据地平线 (一次性构建)
    pos_by_date: dict[str, dict[_dt.date, int]] = {}
    horizon: dict[str, _dt.date | None] = {}
    all_codes = {c for v in entries_by_day.values() for c, _, _, _ in v}
    for code in all_codes:
        df = bars_by_code.get(code)
        if df is None or len(df) == 0:
            pos_by_date[code] = {}
            horizon[code] = None
            continue
        dates = _date_index(df)
        pos_by_date[code] = {d: i for i, d in enumerate(dates)}
        horizon[code] = dates[-1]

    lg = _Ledger(cash=capital)
    # 日历事件循环: 首买入日 → 末持仓硬帽日
    first_day = min(entries_by_day) if entries_by_day else None
    last_day = None
    for t0 in entries_by_day:
        cap = _add_trading_days(t0, _HARD_EXIT_CAP_DAYS, next_td)
        if last_day is None or cap > last_day:
            last_day = cap
    if first_day is not None and last_day is not None:
        t = first_day
        while t <= last_day:
            for p in [p for p in lg.positions if p.state == "open" and p.exit_due <= t]:
                _exit_one(
                    lg,
                    p,
                    t,
                    bars_by_code=bars_by_code,
                    pos_by_date=pos_by_date,
                    horizon=horizon,
                    day_rows=day_rows,
                    slippage=slippage,
                    max_defer_days=max_defer_days,
                    fee_manager=fee_manager,
                    next_td=next_td,
                )
            for code, decision, name, adv in sorted(entries_by_day.get(t, [])):
                df = bars_by_code.get(code)
                if df is None:
                    lg.reasons["no_bar"] = lg.reasons.get("no_bar", 0) + 1
                    continue
                i = pos_by_date.get(code, {}).get(t)
                if i is None:
                    h = horizon.get(code)
                    if h is None or t > h:
                        lg.reasons["insufficient_bars"] = lg.reasons.get("insufficient_bars", 0) + 1
                    else:
                        lg.reasons["suspension_no_bar"] = lg.reasons.get("suspension_no_bar", 0) + 1
                    continue
                if i == 0:
                    lg.reasons["no_prev_close"] = lg.reasons.get("no_prev_close", 0) + 1
                    continue
                tier = _tier(code, t, day_rows, name)
                prev_close = _close_of(df, i - 1)
                open1 = _open_of(df, i)
                buy = liquidity.buy_fill(open1, prev_close, tier, slippage=slippage)
                fill_price = buy.fill_price
                if not buy.fillable or fill_price is None:
                    lg.reasons["one_side_limit"] = lg.reasons.get("one_side_limit", 0) + 1
                    continue
                if not (isinstance(adv, (int, float)) and math.isfinite(adv) and adv > 0):
                    lg.reasons["adv_missing"] = lg.reasons.get("adv_missing", 0) + 1
                    continue
                cap_pct = capacity.participation_cap_pct(float(adv), capital, cap_cfg)
                cap_adv = (cap_pct / 100.0) * capital if cap_pct is not None else lg.cash
                amount1 = _amount_of(df, i)
                vol_limit = float(
                    getattr(cap_cfg, "participation_limit", None) or cfg.participation_limit
                )
                cap_vol = amount1 * vol_limit if amount1 else lg.cash
                day_members = len(entries_by_day[t])
                target = min(budget_per_day, lg.cash) / day_members
                notional = min(target, cap_adv, cap_vol, lg.cash)
                shares = int(notional // fill_price // _LOT_SIZE) * _LOT_SIZE
                if shares <= 0:
                    if lg.cash < fill_price * _LOT_SIZE:
                        lg.reasons["cash_shortage"] = lg.reasons.get("cash_shortage", 0) + 1
                    else:
                        lg.reasons["size_zero"] = lg.reasons.get("size_zero", 0) + 1
                    continue
                entry_notional = shares * fill_price
                entry_fee = float(
                    fee_manager.estimate_total(entry_notional, _BUY, *_venue_class(code))
                )
                # 费用未预留: 整手取整恰好吃满现金时, 后扣的费用把现金推负
                # (docstring 承诺「Σ买入名义+费 ≤ 现金」被击穿, 2026-09-15
                # 增量审计 IB-2 实证 min cash = -260.0) —— 逐手回退直到
                # 名义+费回到现金内; 一手都放不下则记 cash_shortage 跳过。
                while shares > 0 and entry_notional + entry_fee > lg.cash:
                    shares -= _LOT_SIZE
                    entry_notional = shares * fill_price
                    entry_fee = float(
                        fee_manager.estimate_total(entry_notional, _BUY, *_venue_class(code))
                    )
                if shares <= 0:
                    lg.reasons["cash_shortage"] = lg.reasons.get("cash_shortage", 0) + 1
                    continue
                lg.cash -= entry_notional + entry_fee
                lg.positions.append(
                    _Pos(
                        layer=layer,
                        code=code,
                        decision_date=decision,
                        entry_date=t,
                        entry_price=fill_price,
                        shares=shares,
                        entry_notional=round(entry_notional, 2),
                        entry_fee=round(entry_fee, 2),
                        exit_due=_add_trading_days(t, _HOLD_DAYS - 1, next_td),
                        last_close=_close_of(df, i),
                        name=name,
                    )
                )
                lg.day_traded[t] = lg.day_traded.get(t, 0.0) + entry_notional
            _mark(lg, t, bars_by_code=bars_by_code, pos_by_date=pos_by_date, capital=capital)
            t = next_td(t)

    # 换手度量 (SPEC §8.2 度量口径, 非硬闸): 日换手 = Σ成交名义 / (2×NAV)
    turnover_daily: list[float] = []
    for d in sorted(lg.day_traded):
        nav_point = next((n for n in lg.nav_curve if n["biz_date"] == d.isoformat()), None)
        nav_val = nav_point["nav"] * capital if nav_point else capital
        if nav_val > 0:
            turnover_daily.append(lg.day_traded[d] / (2.0 * nav_val))
    avg_turnover = (sum(turnover_daily) / len(turnover_daily)) if turnover_daily else 0.0
    annualized_turnover = round(avg_turnover * _TRADING_DAYS_PER_YEAR, 4)

    realized = [tr for tr in lg.trades if tr.pnl is not None]
    total_fees = round(sum(tr.entry.fee + tr.exit.fee for tr in realized), 2)
    net_pnl = round(sum(tr.pnl for tr in realized if tr.pnl), 2)
    wins = sum(1 for tr in realized if (tr.pnl or 0.0) > 0)
    open_positions = [p for p in lg.positions if p.state != "exited"]
    max_leverage = 1.0
    for nav_point in lg.nav_curve:
        nav_val = nav_point["nav"] * capital
        pos_val = nav_point["position_value"]
        if nav_val > 0 and pos_val > 0:
            lev = pos_val / nav_val
            if lev > max_leverage:
                max_leverage = lev

    return {
        "n_days": len(days),
        "n_signal_days": len(entries_by_day),
        "member_day_observations": sum(len(v) for v in entries_by_day.values()),
        "budget_per_day": round(budget_per_day, 2),
        "n_trades": len(realized),
        # n_exits_unfilled 已移除 (2026-09-15 增量审计 IB-5): lg.trades 只在
        # _close_position (已成交平仓) append, len(trades)-len(realized) 结构性
        # 恒 0 的死指标; 未成交退出在 skipped_reasons.insufficient_bars 与
        # n_open_positions 里, 全仓零消费方 (rg 证实), 留之徒增误读面。
        "n_open_positions": len(open_positions),
        "n_a_kill_forced": lg.exit_reasons.get("a_kill_forced", 0),
        "skipped_reasons": lg.reasons,
        "exit_reasons": lg.exit_reasons,
        "win_rate": round(wins / len(realized), 6) if realized else None,
        "total_fees": total_fees,
        "net_pnl": net_pnl,
        "cum_return_pct": round(net_pnl / capital * 100.0, 4) if capital else None,
        "avg_daily_turnover": round(avg_turnover, 6),
        "annualized_turnover": annualized_turnover,
        "turnover_reference": "机构参考线 1-2 倍年换手 (SPEC §8.2: 超 3 倍触发参数复核)",
        "max_leverage": round(max_leverage, 4),
        "nav_curve": lg.nav_curve,
        "nav_last": lg.nav_curve[-1]["nav"] if lg.nav_curve else None,
        "trades": [tr.as_dict() for tr in lg.trades],
    }


def bridge_lt_matching(
    cfg: Any,
    series: dict[str, Any],
    *,
    bars_by_code: dict[str, Any],
    day_rows: dict[str, dict[str, dict[str, Any]]],
    top_n: int | None = None,
    layers: Iterable[str] | None = None,
    capital: float = _DEFAULT_CAPITAL,
    slippage: float | None = None,
    max_defer_days: int = _MAX_DEFER_DAYS,
    fee_manager: Any | None = None,
    next_td: Callable[[_dt.date], _dt.date] | None = None,
) -> dict[str, Any]:
    """撮合桥 v2: 日历驱动事件循环 + 现金账本 (停牌/档位/排队/换手度量)。

    - ``bars_by_code``: {6 位裸码: 1d DataFrame}, 索引=交易日升序, 列含
      open/close/amount(或 volume);
    - ``day_rows``: {业务日 iso: {code: {"adv_20d": 亿元, "name": str, "is_st": int}}}
      (universe_snapshots PIT 截面, 覆盖 entry/exit 窗口日; 缺日空 dict);
    - ``slippage``: None → ``cfg.lt_backtest_slippage`` → 模块初值 0.1%;
    - ``next_td``: 交易日历注入 (缺省 ``market.trading_session.next_trading_day``);
    - 现金不变量: 可用现金为买入硬上限 (Σ当日买入名义+费 ≤ 现金), 无负现金。
    """
    from my_trader_pkg.intel.lt.pit_series import LAYERS, assert_no_lookahead

    assert_no_lookahead(series)
    if fee_manager is None:
        from my_trader_pkg.configs.commission import get_commission_manager

        fee_manager = get_commission_manager()
    if slippage is None:
        slippage = float(getattr(cfg, "lt_backtest_slippage", _LT_SLIPPAGE))
    if next_td is None:
        from my_trader_pkg.market.trading_session import next_trading_day

        next_td = next_trading_day
    present = [
        l
        for l in (list(layers) if layers is not None else LAYERS)
        if (series.get("layers") or {}).get(l)
    ]

    layers_out: dict[str, Any] = {}
    for layer in present:
        days = sorted((series["layers"][layer] or {}).keys())
        layers_out[layer] = _run_layer(
            cfg=cfg,
            series=series,
            layer=layer,
            days=days,
            bars_by_code=bars_by_code,
            day_rows=day_rows,
            capital=capital,
            slippage=slippage,
            max_defer_days=max_defer_days,
            fee_manager=fee_manager,
            next_td=next_td,
            top_n=top_n,
        )

    return {
        "ok": True,
        "lane": "lt",
        "matching": "implemented_v2",
        # 诊断字段唯一权威: diagnostic_contract.diagnostic_fields()。
        # engine_kind="not_applicable" + nt_engine_run=False 明示本桥
        # **未经 NT BacktestEngine.run()** (自建日历事件循环 + 现金账本),
        # tradable_nav_available=False 明示**禁止当可交易净值解读**。
        **diagnostic_fields(valuation_kind="diagnostic_forward_return"),
        "portfolio": {
            "weight": "equal",
            "top_n": top_n,
            "budget": "capital / n_signal_days (等额日切片, 可用现金硬上限)",
            "capital": capital,
            "capital_unit": "CNY",
            "member_source": "lt_pit_investable_members (PIT 在池 ∧ 当日正面可投证据)",
            "entry": "D+1 开盘 (一字板拒; 停牌跳过)",
            "exit": "D+5 收盘 (跌停顺延 ≤5 日; 停牌不消耗顺延预算; entry 后 10 交易日硬帽强平)",
            "sizing": "min(日预算, ADV 参与度帽, 当日量能帽, 可用现金) → 整手",
            "accounting": "日历事件循环 + 现金簿/持仓簿, 逐日盯市净值",
        },
        "cost_model": {
            "slippage": slippage,
            "slippage_source": (
                "config(lt_backtest_slippage)"
                if slippage != _LT_SLIPPAGE
                else "module_default(_LT_SLIPPAGE)"
            ),
            "slippage_note": (
                "长线大盘股标定域初值 0.1%; 标定触发 = lt paper 成交 ≥30 笔 "
                "(SPEC §10.3 参数生命周期)"
            ),
            "fees": "CommissionManager.estimate_total (实盘单源: 佣金/印花/过户)",
        },
        "matching_implemented": [
            "涨跌停/一字板可成交判定 (D+1 开盘)",
            "T+1 卖出可成交性 (D+5 收盘跌停顺延, 停牌日历感知)",
            "量能约束 (ADV 参与度帽 + 当日量能帽, 整手部分成交)",
            "费用与滑点 (实盘同款费用单源 + 标定域滑点, 配置化)",
            "资金账本 (现金硬上限, 无静默加杠杆; 逐日盯市净值)",
            "换手度量 (日换手/年化, 机构参考线对照; 度量非硬闸)",
            "ST 档位 PIT (is_st 旗标逐日权威档位, 主板 ST 新规 as_of 感知)",
        ],
        "matching_not_implemented": [
            "行业风格/总仓带等组合约束 (lt SPEC §9.1, 组合约束引擎域)",
            "停牌期间的信息事件处理 (仅日历跳过, 不建模复牌跳空以外的行为)",
            "资金跨层共享 (各层独立资金池, 非全组合单池)",
        ],
        "layers": layers_out,
        "caveats": [
            "诊断对照口径: 自建日历事件循环 + 现金账本, 逐日 mark-to-market "
            "(cash + shares×last_close), **未经 NT BacktestEngine.run()** "
            "(NT 唯一回测口径); 产物 engine_kind=not_applicable / "
            "tradable_nav_available=False / nt_engine_run=False, "
            "禁止进入策略排名/晋级/可交易净值比较, 亦禁止当可交易净值解读",
            "(matching_not_implemented 三项) 与标定域滑点初值",
            "顺延/超帽强制平仓按当日收盘计 PnL 并计入 A 杀统计 (intel.board_liquidity 口径落地)",
            "数据地平线外未成交持仓以最后可见收盘盯市, 计 n_open_positions (不编造成交)",
        ],
    }


__all__ = [
    "LtFill",
    "LtTrade",
    "bridge_lt_matching",
]
