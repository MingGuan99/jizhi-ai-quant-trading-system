"""ms 反身性快环 (SPEC 20260909 §8.4, 2026-09-10 补缺).

- 快环日频 (内嵌 ms_scan): 连板高度极值分位 / 晋级率三连降 / 涨停溢价转负 /
  高位股炸板率 / 总龙首阴 —— 五项全部 1d 可得 (炸板 = 当日最高价触及涨停价
  而收盘未封住, §8.4 数据面已由 ``ms_board_series`` 炸板行承载).
- 慢环周频 (内嵌 ms_review): 融资余额环比与价格钝化 / 龙虎榜席位换手 /
  题材成交额占比极值 —— 当前仅龙虎榜活跃度 + 动量分位环比代理已接线,
  融资余额 (温度计 C4 同款 akshare best-effort 降级源) 与题材成交额占比
  **数据面未接线 → 诚实 None 并显式标注**, 不编造 (SPEC §7.1: 融资余额为
  best-effort 降级源, 接入走 P4 深度研究接线).
- 正反馈衰竭 (快环) + 利好钝化 (慢环) 双确认 → 连板型离场 / 趋势型减半并
  触发逻辑复核 (§8.4). 仅快环单确认 → 降级建议 + 诚实标注「慢环缺数据」.

纯函数为主 (测试友好); store 读取集中在装配函数, 历史输入显式注入.
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any, Callable

from my_trader_pkg.market.trading_session import previous_trading_day

logger = logging.getLogger("intel.ms.reflexivity")

# 前一交易日导航 (审计 MS-02, 2026-11-24): 晋级率/炸板率/总龙首阴的「昨日」一律取
# 交易日历的前一交易日 (权威 ``market.trading_session.previous_trading_day``), 不再取
# ``ms_board_series`` 里相邻的有记录日 —— 序列缺日时旧实现会把十几个交易日前的
# 涨停池当「昨日」(生产 11-20 晋级率拿 11-04 当昨日)。前一交易日缺序列 → 读数
# None 并标 ``gap``, 不桥接更早记录日。测试可注入确定性导航。
PrevTradingDayOf = Callable[[_dt.date], _dt.date]

# 反身性衰竭判定默认参数 (config ms_reflex_*, 标定域)
_DEF_HIGH_WINDOW = 60
_DEF_PROMO_3DOWN = 3
_DEF_PREMIUM_NEG = 0.0
# 题材成交额占比的诚实闸: 有题材映射且成交额有效的行占比阈值 / 最少题材数
# (覆盖率不足时分母塌缩会造出占比 1.0 的假极值; 2026-09-11 实机核对新增)
_MIN_THEME_COVERAGE = 0.5
_MIN_THEME_N = 3
# 慢环动量分位环比钝化阈值 (百分点; config ms_reflex_momentum_dulled_pct 覆盖;
# 原实现硬编码 -20.0 —— 2026-09-11 审计 B8 入标定域)
_DEF_MOMENTUM_DULLED_PCT = -20.0
# 高位股定义: 昨日连板 ≥ 此值 (连板梯队位置在 2 板及以上 = 高位, §8.4 口径;
# 定义常量非标定参数, 变更须改本文档与 SPEC)
_DEF_HIGH_PREV_BOARDS = 2


def promotion_rate_series(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    biz_date: _dt.date,
    days: int = 5,
    prev_trading_day_of: PrevTradingDayOf | None = None,
) -> list[dict[str, Any]]:
    """近 N 个**交易日**逐日晋级率 (前一交易日涨停码 ∩ 当日涨停码 / 前一交易日涨停码).

    从 ms_board_series 历史重算 (PIT, 1d 可得), 沿交易日历自 ``biz_date`` 回溯。
    缺日诚实 None 并标 ``gap`` (审计 MS-02): 当日无序列 → ``gap="day_missing"``;
    前一交易日无序列 → ``gap="prev_missing"`` (附 ``prev_date``), 不桥接更早记录日。
    前一交易日早于序列首日 = 历史起点 (非缺日), 停止回溯。前一交易日无涨停 → None.
    返回按日升序 [{date, promotion_rate, prev_limit_n, promoted_n[, gap, prev_date]}].
    """
    if biz_date not in board_by_day:
        return []
    prev_of = prev_trading_day_of or previous_trading_day
    earliest = min(board_by_day)
    out: list[dict[str, Any]] = []
    d = biz_date
    while not days or len(out) < days:
        prev_day = prev_of(d)
        if prev_day < earliest:
            break
        if d not in board_by_day or prev_day not in board_by_day:
            gap = "day_missing" if d not in board_by_day else "prev_missing"
            entry: dict[str, Any] = {
                "date": d.isoformat(),
                "promotion_rate": None,
                "prev_limit_n": 0,
                "promoted_n": 0,
                "gap": gap,
            }
            if gap == "prev_missing":
                entry["prev_date"] = prev_day.isoformat()
            out.append(entry)
            d = prev_day
            continue
        prev = board_by_day[prev_day]
        today = board_by_day[d]
        prev_limit = {str(r["code"]) for r in prev if r.get("is_limit_up")}
        today_limit = {str(r["code"]) for r in today if r.get("is_limit_up")}
        promoted = len(prev_limit & today_limit)
        out.append(
            {
                "date": d.isoformat(),
                "promotion_rate": round(promoted / len(prev_limit), 4) if prev_limit else None,
                "prev_limit_n": len(prev_limit),
                "promoted_n": promoted,
            }
        )
        d = prev_day
    out.reverse()
    return out


def high_board_series(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    biz_date: _dt.date,
    window: int = _DEF_HIGH_WINDOW,
) -> list[dict[str, Any]]:
    """近 window 日逐日最高连板高度 (高标序列, 分位判定用)."""
    out: list[dict[str, Any]] = []
    for d in sorted(board_by_day):
        if d > biz_date:
            break
        rows = board_by_day[d]
        highs = [
            int(r.get("board_count") or 0)
            for r in rows
            if r.get("is_limit_up") and r.get("board_count")
        ]
        out.append(
            {
                "date": d.isoformat(),
                "high_board": max(highs) if highs else 0,
            }
        )
    return out[-window:] if window else out


def _pctile_high(value: int, series: list[int]) -> float | None:
    """当前高标在历史高标序列中的分位 (0-1, 越高越极端).

    基线剔除 0 值日 —— 「当日无涨停」不等于「高标高度 0」, 含 0 日会把分位
    系统性抬高 (影子期暖机/退潮段零涨停日多时尤甚, 2026-09-11 审计 B5);
    基线全空 → None (诚实). 严格小于口径 (2026-09-11 第二轮审计: ``<=`` 含
    当日自身是 CDF 非「越高越极端」, 低值主导的平坦分布中当日最低值也得高分位
    误判极端; 调用侧传不含当日的历史序列).
    """
    baseline = [v for v in series if v > 0]
    if not baseline:
        return None
    below = sum(1 for v in baseline if v < value)
    return round(below / len(baseline), 4)


def high_board_break_rate(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    biz_date: _dt.date,
    high_prev_boards: int = _DEF_HIGH_PREV_BOARDS,
    prev_trading_day_of: PrevTradingDayOf | None = None,
) -> dict[str, Any]:
    """高位股炸板率 (§8.4 快环日频, 2026-09-10 补缺).

    口径: 昨日连板 ≥ ``high_prev_boards`` 的「高位股」集合为分母 (PIT: 昨日
    连板已知), 其中**今日触及涨停但收盘未封住** (炸板, ``touched_limit`` 或
    payload 标记) 的占比为分子 —— 1d OHLC 可得 (最高价 ≥ 涨停价), 无需盘中
    tick. 今日停牌/未触及涨停者计入分母不计入分子 (未炸板).

    昨日无高位股 或 今日无序列 → ``break_rate=None`` (诚实, 不编造).
    当日序列无任何 high 读数 (1d 帧缺 high 列) → 同样 None: 「0 炸板」与
    「high 缺席」必须可分, 不得把数据缺位伪装成 0% 健康读数 (2026-09-11 审计 B3).
    「昨日」= 交易日历前一交易日 (审计 MS-02); 其序列缺席而更早有记录 → None 并标
    ``gap="prev_missing"``, 不桥接更早记录日.
    """
    if biz_date not in board_by_day or not any(d < biz_date for d in board_by_day):
        return {"high_n": 0, "break_n": 0, "break_rate": None}
    prev_day = (prev_trading_day_of or previous_trading_day)(biz_date)
    if prev_day not in board_by_day:
        return {
            "high_n": 0,
            "break_n": 0,
            "break_rate": None,
            "gap": "prev_missing",
            "prev_date": prev_day.isoformat(),
        }
    prev = board_by_day[prev_day]
    high_codes = {
        str(r.get("code"))
        for r in prev
        if r.get("is_limit_up") and int(r.get("board_count") or 0) >= high_prev_boards
    }
    if not high_codes:
        return {"high_n": 0, "break_n": 0, "break_rate": None}
    today_rows = board_by_day[biz_date]
    if not any(
        ((r.get("payload") or {}).get("high")) is not None or r.get("high") is not None
        for r in today_rows
    ):
        return {
            "high_n": len(high_codes),
            "break_n": 0,
            "break_rate": None,
            "note": "当日 1d high 读数缺席, 炸板率不可算 (诚实 None, 不报 0)",
        }
    today_by_code = {str(r.get("code")): r for r in today_rows}
    break_n = 0
    for code in high_codes:
        row = today_by_code.get(code)
        if row is None:
            continue  # 今日无行 (停牌/未触及涨停) → 未炸板
        touched = bool(row.get("touched_limit")) or bool(
            (row.get("payload") or {}).get("touched_limit")
        )
        if touched and not row.get("is_limit_up"):
            break_n += 1
    return {
        "high_n": len(high_codes),
        "break_n": break_n,
        "break_rate": round(break_n / len(high_codes), 4),
    }


def daily_quick_loop(
    *,
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    biz_date: _dt.date,
    avg_premium: float | None = None,
    high_board_window: int = _DEF_HIGH_WINDOW,
    promotion_3down: int = _DEF_PROMO_3DOWN,
    premium_negative_pct: float = _DEF_PREMIUM_NEG,
    high_break_rate_pct: float = 40.0,
    prev_trading_day_of: PrevTradingDayOf | None = None,
) -> dict[str, Any]:
    """快环日频读数 (§8.4): 高标分位 / 晋级率三连降 / 溢价转负 / 炸板率 / 总龙首阴.

    返回 {current_high_board, high_board_pctile, promotion_trend,
    premium_negative, high_break_rate, high_break_rate_extreme,
    top_leader_first_yin, prev_trading_day, prev_day_gap, exhausted, signals}.
    ``prev_day_gap`` = 交易日历前一交易日 ``prev_trading_day`` 无涨停序列 (审计
    MS-02): 晋级率/炸板率/总龙首阴不桥接更早记录日, 读数 None / False 并留痕.
    ``exhausted`` = 快环衰竭 (高标分位 ≥0.9 且 (溢价转负 或 晋级率三连降 或
    高位炸板率极值)), 或 溢价转负 且 晋级率三连降 双确认 (不依赖高标分位).
    """
    if biz_date not in board_by_day:
        # 当日无涨停序列 (数据未覆盖/空批): 快环读数诚实空, **键位齐全** ——
        # 下游 (ms_scan env 落盘 / ms_review) 按固定键读, 缺键会炸整批.
        return {
            "current_high_board": 0,
            "high_board_pctile": None,
            "promotion_trend": [],
            "promotion_3down": False,
            "premium_negative": False,
            "high_board_break": {"high_n": 0, "break_n": 0, "break_rate": None},
            "high_break_rate": None,
            "high_break_rate_extreme": False,
            "top_leader_first_yin": False,
            "top_leader_note": None,
            "prev_trading_day": None,
            "prev_day_gap": False,
            "exhausted": False,
            "signals": [],
            "note": "当日无涨停序列, 快环读数空 (诚实)",
        }
    prev_of = prev_trading_day_of or previous_trading_day
    prev_day = prev_of(biz_date)
    has_history = any(d < biz_date for d in board_by_day)
    prev_day_gap = has_history and prev_day not in board_by_day
    hs = high_board_series(board_by_day, biz_date=biz_date, window=high_board_window)
    hs_values = [h["high_board"] for h in hs]
    current = hs_values[-1] if hs_values else 0
    pctile = _pctile_high(current, hs_values[:-1])
    promo = promotion_rate_series(
        board_by_day, biz_date=biz_date, days=promotion_3down + 1, prev_trading_day_of=prev_of
    )
    rates = [p["promotion_rate"] for p in promo if p.get("promotion_rate") is not None]
    # 「三连降」= 3 次严格下降 ⇒ 需要 4 个连续读数; 旧实现 len(rates) >= 3 只检验
    # 2 次下降却判三连降 (2026-09-11 审计 B2); promo 沿交易日历回溯, 缺日项读数
    # None 被滤掉, 故 len >= 4 才真正禁止缺日桥接 (审计 MS-02: 旧版按相邻记录日
    # 回溯, 序列缺日时 09-29/10-08/11-04/11-20 被当成「连续 4 日」).
    promo_3down = len(rates) >= promotion_3down + 1 and all(
        rates[i] < rates[i - 1] for i in range(1, len(rates))
    )
    premium_neg = avg_premium is not None and avg_premium < premium_negative_pct
    brk = high_board_break_rate(board_by_day, biz_date=biz_date, prev_trading_day_of=prev_of)
    break_rate = brk["break_rate"]
    break_extreme = break_rate is not None and break_rate * 100.0 >= high_break_rate_pct
    today_rows = board_by_day[biz_date]
    # 总龙首阴 (§8.4/§3.5): **昨日**最高连板（总龙, 同高并列取任一）今日未封板即
    # 首阴. 旧实现从**当日涨停行**里挑候选再判「今日是否涨停」——恒 False 的死信号
    # (2026-09-10 盲审 D2). 分母/候选取昨日序列 (PIT), 判据取今日行; 今日行缺失
    # (停牌) 视同未封板 (首阴, 不编造替代读数).
    # 弱市门槛 (2026-09-11 审计 B6): 昨日最高连板 <2 时不存在「总龙」(首板次日
    # 晋级率本就 ~18-48%, 任何首板股未晋级都会判首阴 → 信号近乎恒真、丧失辨别力),
    # 判无总龙=False 并留痕, 与高位口径 _DEF_HIGH_PREV_BOARDS 对齐.
    top_leader_first_yin = False
    top_leader_note: str | None = None
    if prev_day_gap:
        top_leader_note = (
            f"前一交易日 {prev_day.isoformat()} 无涨停序列 (缺日): 总龙首阴不可判, 不桥接更早记录日"
        )
    elif has_history:
        prev_rows = board_by_day[prev_day]
        prev_boards = [
            (int(r.get("board_count") or 0), str(r.get("code")))
            for r in prev_rows
            if r.get("is_limit_up")
        ]
        if prev_boards:
            top_board = max(b for b, _ in prev_boards)
            if top_board < _DEF_HIGH_PREV_BOARDS:
                top_leader_note = (
                    f"昨日最高连板 {top_board} < {_DEF_HIGH_PREV_BOARDS}: 无总龙, 首阴不适用"
                )
            else:
                top_codes = sorted(code for board, code in prev_boards if board == top_board)
                today_by_code = {str(r.get("code")): r for r in today_rows}
                top_leader_first_yin = any(
                    (today_by_code.get(c) is None) or (not today_by_code[c].get("is_limit_up"))
                    for c in top_codes
                )
    signals: list[str] = []
    if pctile is not None and pctile >= 0.9:
        signals.append("high_board_extreme")
    if promo_3down:
        signals.append("promotion_3down")
    if premium_neg:
        signals.append("premium_negative")
    if break_extreme:
        signals.append("high_break_rate_extreme")
    if top_leader_first_yin:
        signals.append("top_leader_first_yin")
    exhausted = bool(
        (premium_neg and promo_3down)
        or (pctile is not None and pctile >= 0.9 and (premium_neg or promo_3down or break_extreme))
    )
    return {
        "current_high_board": current,
        "high_board_pctile": pctile,
        "promotion_trend": promo,
        "promotion_3down": promo_3down,
        "premium_negative": premium_neg,
        "high_board_break": brk,
        "high_break_rate": break_rate,
        "high_break_rate_extreme": break_extreme,
        "top_leader_first_yin": top_leader_first_yin,
        "top_leader_note": top_leader_note,
        "prev_trading_day": prev_day.isoformat(),
        "prev_day_gap": prev_day_gap,
        "exhausted": exhausted,
        "signals": signals,
    }


def read_c4_wow(cfg: Any, biz_date: _dt.date) -> float | None:
    """当日温度计 C4 (两融余额周环比, §8.4 慢环融资读数).

    单一权威源 = 温度计 16:15 批落盘文件 (akshare 上交所源, C4 权威实现
    ``thermometer.margin_wow_pct``); ms 只读读数不另拉源 (禁同语义双实现).
    读数缺失 (当日未跑/降级) → None (诚实).
    """
    try:
        from my_trader_pkg.intel.thermometer import read_thermo

        thermo = read_thermo(cfg, biz_date)
        for ind in (thermo or {}).get("indicators") or []:
            if ind.get("id") == "C4":
                value = ind.get("value")
                if type(value) in (int, float) and math.isfinite(value):
                    return float(value)
                return None
    except Exception as e:
        logger.debug("温度计 C4 读数失败 (%s): %r", biz_date, e)
    return None


def theme_amount_share_series(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    biz_date: _dt.date,
    window: int = 60,
) -> list[dict[str, Any]]:
    """逐日「最大题材成交额占比」序列 (§8.4 慢环题材成交额占比极值).

    口径 (诚实标注, 涨停域代理): 当日 ``ms_board_series`` 全部行 (涨停+炸板)
    的 amount 合计为分母, 各 theme_id 行合计为分子 —— 即题材在**活跃涨停股域**
    内的成交额集中度, 与温度计 C3 (全市场前 5% 成交占比) 同量级的拥挤读数;
    全市场口径需全市场 1d amount, 取数成本与周频慢环不成比例.

    **覆盖率诚实闸** (2026-09-11 实机核对发现): 有题材映射的行占比 <
    ``_MIN_THEME_COVERAGE`` 或不同题材数 <3 时, 该日**不产出样本** —— 否则
    分母塌缩会把「映射覆盖不全」误报成占比 1.0 的假极值 (实机 09-10 即此形).
    返回 [{date, top_theme_id, top_share, theme_n, coverage}] ≤ window 条.
    """
    out: list[dict[str, Any]] = []
    for d in sorted(board_by_day):
        if d > biz_date:
            break
        by_theme: dict[str, float] = {}
        total = 0.0
        for r in board_by_day[d]:
            amount = r.get("amount")
            if isinstance(amount, bool) or not isinstance(amount, (int, float)):
                continue
            if not math.isfinite(amount) or amount <= 0:
                continue
            total += float(amount)
            tid = str(r.get("theme_id") or "")
            if tid:
                by_theme[tid] = by_theme.get(tid, 0.0) + float(amount)
        if total <= 0 or not by_theme:
            continue
        theme_amt = sum(by_theme.values())
        coverage = theme_amt / total
        if coverage < _MIN_THEME_COVERAGE or len(by_theme) < _MIN_THEME_N:
            continue  # 覆盖率/题材数不足 → 该日无样本 (防空分母假极值)
        top_tid, top_amt = max(by_theme.items(), key=lambda kv: kv[1])
        out.append(
            {
                "date": d.isoformat(),
                "top_theme_id": top_tid,
                "top_share": round(top_amt / theme_amt, 4),
                "theme_n": len(by_theme),
                "coverage": round(coverage, 4),
            }
        )
    return out[-window:] if window else out


def theme_amount_extreme(
    board_by_day: dict[_dt.date, list[dict[str, Any]]],
    *,
    biz_date: _dt.date,
    window: int = 60,
    pctile_threshold: float = 0.9,
) -> dict[str, Any]:
    """题材成交额占比极值判定 (§8.4): 当前最大题材占比在近 window 日自身序列的分位.

    分位 ≥ ``pctile_threshold`` → 极值 (拥挤). 历史样本 < 5 日 (序列表未回建/
    积累不足) → 分位 None (诚实, 不编造极值结论). **当日无样本** (被覆盖率/
    成交额诚实闸挡掉) → 全 None + note (不把前一日读数当当日结论)。
    """
    series = theme_amount_share_series(board_by_day, biz_date=biz_date, window=window)
    values = [s["top_share"] for s in series]
    if not values or biz_date not in board_by_day:
        return {"top_theme_id": None, "top_share": None, "pctile": None, "extreme": False}
    # 当日样本必须是「当日」而非被覆盖率闸跳过后回退的旧日 (2026-09-11 审计:
    # 原实现取 series[-1] 不校验日期, 旧样本充当「今日极值」且分位含自身)
    if series[-1]["date"] != biz_date.isoformat():
        # 诚实标注 (与 high_board_break_rate 的缺席分支同款): 当日无样本 ≠ 前一日
        # 读数; 下游按 note 可归因, 不把陈旧读数当当日结论 (2026-09-11 收口).
        return {
            "top_theme_id": None,
            "top_share": None,
            "pctile": None,
            "extreme": False,
            "note": (
                "当日题材占比无样本 (覆盖率/成交额诚实闸挡掉), 分位不可算 "
                "(诚实 None, 不报前一日读数)"
            ),
        }
    current = values[-1]
    history = values[:-1]
    if len(history) < 5:
        return {
            "top_theme_id": series[-1]["top_theme_id"],
            "top_share": current,
            "pctile": None,
            "extreme": False,
        }
    # 严格小于 + 不含当日自身 (与 _pctile_high 同口径)
    below = sum(1 for v in history if v < current)
    pctile = round(below / len(history), 4)
    return {
        "top_theme_id": series[-1]["top_theme_id"],
        "top_share": current,
        "pctile": pctile,
        "extreme": bool(pctile >= pctile_threshold),
    }


def weekly_slow_loop(
    *,
    lhb_active_n: int | None = None,
    momentum_pctile_change: float | None = None,
    financing_wow: float | None = None,
    theme_amount_pctile: float | None = None,
    dulled_pct: float = _DEF_MOMENTUM_DULLED_PCT,
    lhb_diag: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """慢环周频读数 (§8.4, 2026-09-11 P4 接线: 三读数齐).

    - 融资余额环比: ``financing_wow`` = 当日温度计 C4 周环比 (读数注入,
      缺席 None 诚实降级; 单一权威源, ms 不另拉 akshare);
    - 龙虎榜席位换手: ``lhb_active_n`` = 近 5 交易日上榜条数 (观察字段, 绝对
      量无环比语义, 不参与「资金进场」判定 —— 2026-09-11 审计: 原 ``>0`` 近乎
      恒真, 致 dulled 退化为单条件);
    - 题材成交额占比极值: ``theme_amount_pctile`` = 当前最大题材占比在近
      60 日序列的分位 (涨停域代理口径, 历史不足 → None);
    - **利好钝化 (dulled)** = 动量分位环比 ≤ ``dulled_pct`` (价格不涨) 且融资环比
      > 0 (资金仍在进场) —— 「融资新高但价格不涨」的机械表达;
      或 题材成交额占比极值 (分位 ≥ 0.9, 拥挤末端). 任一命中即 dulled=True.
    ``dulled_pct`` = 动量分位环比钝化阈值 (config ``ms_reflex_momentum_dulled_pct``,
    标定域; 原实现硬编码 -20.0 — 2026-09-11 审计 B8).
    ``lhb_diag`` = 龙虎榜采集收据三态诊断 (MS-V2-P3-03), 仅随产物透出供复盘,
    不参与 ``dulled`` 判定; 缺席时不进输出 (既有调用方零改动)。
    """
    price_dulled = momentum_pctile_change is not None and momentum_pctile_change <= dulled_pct
    money_still_in = financing_wow is not None and financing_wow > 0
    crowded = theme_amount_pctile is not None and theme_amount_pctile >= 0.9
    dulled = (price_dulled and money_still_in) or crowded
    notes = "融资读数=温度计 C4 (单一权威源); 题材占比=涨停域代理口径 (全市场口径成本不成比例)"
    out: dict[str, Any] = {
        "financing_wow": financing_wow,
        "lhb_active_n": lhb_active_n,
        "momentum_pctile_change": momentum_pctile_change,
        "theme_amount_pctile": theme_amount_pctile,
        "dulled": bool(dulled),
        "notes": notes,
    }
    if lhb_diag is not None:
        out["lhb_diag"] = lhb_diag
    return out


def reflexivity_signal(
    quick: dict[str, Any],
    slow: dict[str, Any],
) -> dict[str, Any]:
    """快环衰竭 + 慢环钝化双确认 → 动作建议 (§8.4).

    - 双确认 (quick.exhausted and slow.dulled): 连板型离场 / 趋势型减半并触发
      逻辑复核;
    - 仅快环衰竭: 降级建议 (连板型减仓观察, 趋势型不加仓), 诚实标注慢环缺数据;
    - 无衰竭: 维持观察.

    MS-V2-03 (2026-11-29): 快环读数带 ``status`` (fresh/stale/invalid/missing) 与
    ``source_day``/``age_days``。只有 ``fresh`` 才允许参与双确认 —— 过期/坏/缺当前
    文件时快环事实为 unknown, 即使源文件写着 ``fast_exhausted=true`` 也不得与当日
    慢环钝化组成双确认。``fast_exhausted`` 字段表示「确认后的快环衰竭」, 故 stale
    时为 False; 原始状态另由 ``fast_status``/``fast_source_day`` 披露。
    """
    status = "missing" if not quick else str(quick.get("status") or "fresh")
    source_day = quick.get("source_day")
    age_days = quick.get("age_days")
    fresh = status == "fresh"
    q = fresh and bool(quick.get("exhausted"))
    s = bool(slow.get("dulled"))
    if q and s:
        action = "board_exit_and_trend_half"
        message = "正反馈衰竭 + 利好钝化双确认: 连板型离场, 趋势型减半并触发逻辑复核"
    elif q:
        action = "reduce_exposure"
        message = "快环衰竭 (慢环钝化缺数据, 单确认): 连板型减仓观察, 趋势型不加仓"
    elif s and not fresh:
        action = "hold"
        message = (
            f"快环读数 {status} (源日 {source_day or '缺'}, 年龄 {age_days} 天), "
            "快环事实未知不作双确认; 慢环钝化仅观察"
        )
    else:
        action = "hold"
        message = "反身性无衰竭信号, 维持观察"
    return {
        "action": action,
        "message": message,
        "fast_exhausted": q,
        "slow_dulled": s,
        "fast_status": status,
        "fast_source_day": source_day,
        "fast_age_days": age_days,
    }


def _lhb_window_dates(st: Any, biz_date: _dt.date, window: int) -> list[_dt.date]:
    """近 window 个 ms 板块序列业务日 (≤ biz_date, 升序); 与 lhb_activity_n 同口径."""
    return [d for d in st.ms_board_series_dates(limit=window + 3) if d <= biz_date][-window:]


# 龙虎榜采集收据三态 (MS-V2-P3-03, 2026-11-29). 收据 = source_health (source_id='lhb').
# 本组状态只作诊断: 不参与慢环钝化/动作判定, lhb_activity_n 的数值结论保持原口径。
_LHB_STATE_HAS_ROWS = "has_rows"
_LHB_STATE_NO_BOARD = "no_board"
_LHB_STATE_CORRUPT = "corrupt"
_LHB_STATE_NOT_COLLECTED = "not_collected"
_LHB_STATES = (
    _LHB_STATE_HAS_ROWS,
    _LHB_STATE_NO_BOARD,
    _LHB_STATE_CORRUPT,
    _LHB_STATE_NOT_COLLECTED,
)


def _as_receipt_rows(value: Any) -> int | None:
    """source_health.n_rows 容错读取; 缺失/非数值/负数 → None (不冒充 0 行收据)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    n = int(value)
    return n if n >= 0 else None


def _lhb_receipt_summary(st: Any, biz_date: _dt.date) -> dict[str, Any]:
    """读取该业务日 lhb 采集收据 (source_health) 摘要; 只读, 异常不改变慢环读数.

    ``receipt``: ``ok`` = 有成功采集收据 / ``failed`` = 收据存在但全部失败 /
    ``missing`` = 当日无 lhb 收据 / ``unavailable`` = 读取面缺失或异常。
    多条 run_kind 收据时，「成功」优先（成功采集即证明当日覆盖），声称行数取
    成功收据的最大 n_rows。n_rows 缺失按 0 行收据处理（保守，不据此判损坏）。
    """
    empty: dict[str, Any] = {
        "receipt": "missing",
        "ok": False,
        "n_rows": None,
        "silent_empty": False,
        "note": "",
    }
    getter = getattr(st, "source_health_for", None)
    if not callable(getter):
        return {**empty, "receipt": "unavailable"}
    try:
        rows = getter(biz_date)
    except Exception as e:  # 诊断读取面任何异常都不得改变慢环读数
        logger.debug("lhb 采集收据读取失败 %s: %r", biz_date, e)
        return {**empty, "receipt": "unavailable"}
    lhb_rows = [dict(r) for r in (rows or []) if str((r or {}).get("source_id") or "") == "lhb"]
    if not lhb_rows:
        return empty
    notes = [str(r.get("note") or "") for r in lhb_rows if str(r.get("note") or "")]
    ok_rows = [r for r in lhb_rows if bool(r.get("ok"))]
    if not ok_rows:
        return {
            "receipt": "failed",
            "ok": False,
            "n_rows": None,
            "silent_empty": False,
            "note": "; ".join(dict.fromkeys(notes))[:200],
        }
    claimed = max((_as_receipt_rows(r.get("n_rows")) or 0) for r in ok_rows)
    return {
        "receipt": "ok",
        "ok": True,
        "n_rows": claimed,
        "silent_empty": any(bool(r.get("silent_empty")) for r in ok_rows),
        "note": "; ".join(dict.fromkeys(notes))[:200],
    }


def _lhb_day_state(rows_n: int, receipt: dict[str, Any]) -> str:
    """收据 + 解析行数 → 逐日诊断态; 收据声称多于解析行时按「损坏」优先."""
    if receipt["receipt"] == "ok":
        claimed = int(receipt["n_rows"] or 0)
        if claimed > rows_n:
            return _LHB_STATE_CORRUPT
        return _LHB_STATE_HAS_ROWS if rows_n > 0 else _LHB_STATE_NO_BOARD
    return _LHB_STATE_HAS_ROWS if rows_n > 0 else _LHB_STATE_NOT_COLLECTED


def lhb_activity_n(st: Any, biz_date: _dt.date, *, window: int = 5) -> int | None:
    """近 window 交易日龙虎榜上榜条数 (慢环「席位换手」代理, 事实口径).

    数据面缺席 (无 lhb 文档) → 0 是事实 (当日确实无上榜), 非缺数据; 完全无
    交易日序列 → None (诚实). 代理语义: 上榜活跃度骤降 = 游资/机构接力衰减.

    只合计解析行, 不区分「真无榜 / 坏文档 / 未采集」——需要三态时读
    ``lhb_activity_diag`` (只读增强, 数值结论与本函数同值)。
    """
    dates = _lhb_window_dates(st, biz_date, window)
    if not dates:
        return None
    return sum(len(st.lhb_rows(d)) for d in dates)


def lhb_activity_diag(st: Any, biz_date: _dt.date, *, window: int = 5) -> dict[str, Any]:
    """近 window 交易日龙虎榜上榜条数 + 采集收据三态诊断 (MS-V2-P3-03, 仅诊断).

    ``lhb_activity_n`` 只合计解析行, 无文档/坏文档/真无榜同形记 0 (复审报告 v2
    2026-11-26)。本函数用采集收据 (``source_health``, source_id='lhb') 把逐日
    状态分开, 但 ``n`` 与原结论逐字同值, 不参与钝化/动作判定:

    - ``no_board`` 真无榜: 有成功收据且收据记 0 行;
    - ``corrupt`` 损坏: 收据声称有行, 但解析面缺失/少于声称 (坏文档/数据面丢失);
    - ``not_collected`` 未采集: 无成功收据 (缺收据或采集失败) → 未证实覆盖;
    - ``has_rows`` 有解析行 (收据未声称更多行时的正常态)。

    完全无交易日序列 → ``n=None`` 且 ``days=[]`` (与 ``lhb_activity_n`` 一致)。
    返回结构: ``n`` / ``window`` / ``dates`` / ``days`` / ``state_counts`` /
    ``no_board_days`` / ``corrupt_days`` / ``not_collected_days``。
    """
    dates = _lhb_window_dates(st, biz_date, window)
    counts: dict[str, int] = dict.fromkeys(_LHB_STATES, 0)
    days: list[dict[str, Any]] = []
    for d in dates:
        rows_n = len(st.lhb_rows(d))
        receipt = _lhb_receipt_summary(st, d)
        state = _lhb_day_state(rows_n, receipt)
        counts[state] += 1
        day: dict[str, Any] = {
            "date": d.isoformat(),
            "rows": rows_n,
            "state": state,
            "receipt": receipt["receipt"],
        }
        if receipt["receipt"] == "ok":
            day["receipt_n_rows"] = int(receipt["n_rows"] or 0)
        if receipt["note"]:
            day["receipt_note"] = receipt["note"]
        days.append(day)
    return {
        "n": sum(day["rows"] for day in days) if dates else None,
        "window": window,
        "dates": [d.isoformat() for d in dates],
        "days": days,
        "state_counts": counts,
        "no_board_days": [day["date"] for day in days if day["state"] == _LHB_STATE_NO_BOARD],
        "corrupt_days": [day["date"] for day in days if day["state"] == _LHB_STATE_CORRUPT],
        "not_collected_days": [
            day["date"] for day in days if day["state"] == _LHB_STATE_NOT_COLLECTED
        ],
    }


def momentum_pctile_change(st: Any, biz_date: _dt.date, *, window: int = 5) -> float | None:
    """近 window 交易日 vs 前 window 交易日 ms 候选 mom20 分位均值环比 (百分点).

    价格钝化的机械读数 (动量分位环比走弱 = 价格对利好不涨); 任一周样本缺失 → None.
    """
    dates = st.ms_score_dates(limit=window * 2, before=biz_date)
    if len(dates) < window * 2:
        return None

    def _mean_mom(days: list[_dt.date]) -> float | None:
        values: list[float] = []
        for d in days:
            seen: set[str] = set()  # 同码多引擎行 (board/trend/event) 只计一次, 防重复加权
            for row in st.ms_scores_rows(d):
                code = str(row.get("code") or "")
                if code in seen:
                    continue
                v = (row.get("payload") or {}).get("mom20")
                if isinstance(v, (int, float)) and math.isfinite(v):
                    values.append(float(v))
                    seen.add(code)
        return sum(values) / len(values) if values else None

    recent = _mean_mom(dates[-window:])
    prior = _mean_mom(dates[:window])
    if recent is None or prior is None:
        return None
    return round(recent - prior, 4)


def _quick_readout(
    *,
    status: str,
    source_day: str | None,
    age_days: int | None,
    reflex: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """快环读数的统一返回面: 状态/来源日/年龄与归一化读数同体, 消费者可判来源。"""
    segment = reflex or {}
    return {
        "status": status,
        "source_day": source_day,
        "age_days": age_days,
        "exhausted": bool(segment.get("fast_exhausted")),
        "signals": list(segment.get("signals") or []),
        "day_action": segment.get("action"),
        "high_board_pctile": segment.get("high_board_pctile"),
        "promotion_3down": segment.get("promotion_3down"),
        "source": "ms_env",
    }


def read_latest_quick(
    cfg: Any,
    biz_date: _dt.date,
    *,
    max_age_days: int | None = None,
) -> dict[str, Any] | None:
    """≤ biz_date 最近一份 ms_env 文件的快环读数 (快慢环双确认的日频半边).

    ms_scan 日批把快环读数内嵌 ``ms_env_*.json`` 落盘 (pools.run_ms_scan); 周批
    ms_review 装配慢环后需要日频半边才能产 ``reflexivity_signal`` 动作 —— 旧实现
    两个半边从不汇合, ``board_exit_and_trend_half`` 分支在生产构造性不可达
    (2026-09-11 审计 B1). 无 ≤ biz_date 文件 → None (诚实, 不编造).

    返回**归一化**快环结构 (键名与 ``daily_quick_loop`` 输出同构): env 落盘段用
    ``fast_exhausted``, 而 ``reflexivity_signal`` 读 ``exhausted`` —— 不归一化会
    让汇合后的动作恒为 hold (跨模块契约键名断裂, 与本仓台账同型).

    MS-V2-03 (2026-11-29): 只认**最新一份** ≤ biz_date 的文件并显式携带
    ``status``/``source_day``/``age_days``:

    - ``fresh``: 文件业务日距 biz_date ≤ ``max_age_days`` (默认取快环独立上限
      ``ms_reflex_quick_max_age_days`` (A4-08), 日历日, 上限日本身有效);
    - ``stale``: 文件存在但超过窗口 —— 快环事实 unknown, 不得参与双确认;
    - ``invalid``: 最新文件不可读或没有 reflexivity 段 —— 不静默回退到更早文件,
      如实返回当前来源日与坏状态。
    """
    import json

    max_age = (
        int(max_age_days)
        if max_age_days is not None
        else int(getattr(cfg, "ms_reflex_quick_max_age_days", 2))
    )
    for candidate in sorted(cfg.ms_dir.glob("ms_env_*.json"), reverse=True):
        stamp = candidate.stem.rsplit("_", 1)[-1]
        if len(stamp) != 8 or not stamp.isdigit() or stamp > biz_date.strftime("%Y%m%d"):
            continue
        age_days = (biz_date - _dt.date(int(stamp[:4]), int(stamp[4:6]), int(stamp[6:]))).days
        try:
            payload = json.loads(candidate.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.debug("ms_env 快环读数不可读 %s: %r", candidate.name, e)
            return _quick_readout(status="invalid", source_day=stamp, age_days=age_days)
        reflex = payload.get("reflexivity") if isinstance(payload, dict) else None
        if not isinstance(reflex, dict) or not reflex:
            logger.debug("ms_env 快环段缺失 %s, 不作有效读数", candidate.name)
            return _quick_readout(status="invalid", source_day=stamp, age_days=age_days)
        status = "fresh" if age_days <= max_age else "stale"
        if status == "stale":
            logger.warning(
                "ms_env 快环读数过期 %s (源日 %s, %d 天 > 上限 %d 天), 不作双确认",
                candidate.name,
                stamp,
                age_days,
                max_age,
            )
        return _quick_readout(status=status, source_day=stamp, age_days=age_days, reflex=reflex)
    return None


def run_ms_reflexivity_slow(cfg: Any, st: Any, biz_date: _dt.date) -> dict[str, Any]:
    """慢环装配 (周批 ms_review, 2026-09-11 P4 接线: 三读数齐).

    融资余额环比 = 当日温度计 C4 读数 (单一权威源); 题材成交额占比极值 =
    ms_board_series 近 60 日最大题材占比分位 (涨停域代理口径, 历史不足 →
    分位 None 诚实降级); 另保留 lhb 活跃度与动量分位环比两个代理, 并附带
    龙虎榜采集收据三态诊断 (``lhb_diag``, 仅诊断, 不改 ``lhb_active_n`` 数值)。
    """
    window = int(cfg.ms_reflex_theme_amount_window)
    board_by_day = {
        d: st.ms_board_series_rows(d) for d in st.ms_board_series_dates(limit=window + 5)
    }
    extreme = theme_amount_extreme(board_by_day, biz_date=biz_date, window=window)
    return weekly_slow_loop(
        lhb_active_n=lhb_activity_n(st, biz_date),
        momentum_pctile_change=momentum_pctile_change(st, biz_date),
        financing_wow=read_c4_wow(cfg, biz_date),
        theme_amount_pctile=extreme["pctile"],
        dulled_pct=float(cfg.ms_reflex_momentum_dulled_pct),
        lhb_diag=lhb_activity_diag(st, biz_date),
    )


def run_ms_reflexivity(
    cfg: Any,
    st: Any,
    biz_date: _dt.date,
    *,
    avg_premium: float | None = None,
    lhb_active_n: int | None = None,
    momentum_pctile_change: float | None = None,
    board_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """装配快环 + 慢环 + 衰竭判定 (内嵌 ms_scan/ms_review; 测试可注入).

    ``avg_premium`` 由 ms_scan 当日溢价三指标传入; ``lhb_active_n`` /
    ``momentum_pctile_change`` 由周批 (ms_review) 传入 (慢环代理).

    ``board_rows`` (A2-03): ms_scan 在 ``ms_publish_batch`` 已提交本轮 board 行、
    但 ``publish_board_artifact`` 尚未切换 pointer 的窗口内调用本函数。此时
    ``st.ms_board_series_rows(biz_date)`` 读到的仍是上一代 envelope (同日重跑)
    或空集 (首发前指针), 与本轮结论不同代。调用方显式传入本轮落库行,
    当日窗口以它为准; 缺省 (``None``) 保持原有 store 读法以兼容周批调用方。
    """
    board_by_day: dict[_dt.date, list[dict[str, Any]]] = {}
    dates = list(st.ms_board_series_dates(limit=int(cfg.ms_reflex_high_board_window) + 2))
    if board_rows is not None and biz_date not in dates:
        dates.append(biz_date)
    for d in dates:
        if board_rows is not None and d == biz_date:
            board_by_day[d] = [dict(row) for row in board_rows]
        else:
            board_by_day[d] = st.ms_board_series_rows(d)
    quick = daily_quick_loop(
        board_by_day=board_by_day,
        biz_date=biz_date,
        avg_premium=avg_premium,
        high_board_window=int(cfg.ms_reflex_high_board_window),
        promotion_3down=int(cfg.ms_reflex_promotion_3down),
        premium_negative_pct=float(cfg.ms_reflex_premium_negative_pct),
        high_break_rate_pct=float(cfg.ms_reflex_high_break_rate_pct),
    )
    slow = weekly_slow_loop(
        lhb_active_n=lhb_active_n,
        momentum_pctile_change=momentum_pctile_change,
        dulled_pct=float(cfg.ms_reflex_momentum_dulled_pct),
    )
    signal = reflexivity_signal(quick, slow)
    return {"date": biz_date.isoformat(), "quick": quick, "slow": slow, **signal}


__all__ = [
    "daily_quick_loop",
    "high_board_break_rate",
    "high_board_series",
    "lhb_activity_diag",
    "lhb_activity_n",
    "momentum_pctile_change",
    "promotion_rate_series",
    "read_c4_wow",
    "read_latest_quick",
    "reflexivity_signal",
    "run_ms_reflexivity",
    "run_ms_reflexivity_slow",
    "theme_amount_extreme",
    "theme_amount_share_series",
    "weekly_slow_loop",
]
