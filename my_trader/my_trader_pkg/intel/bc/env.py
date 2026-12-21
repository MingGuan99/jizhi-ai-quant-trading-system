"""bc 环境闸 (SPEC 20260912 §6.4/§6.5/§6.8): 复用 st 五档 + 周历 + 双冰点 +
失灵熔断 + 底部信号。

**权威边界（禁双实现）**：情绪五档判定唯一权威是 ``intel.st.env.classify_stage``
（由 st_scan 落 ``st_env`` 行）；bc 只**消费**其档位结果，不重算、不自造阶段
命名（§6.4 v1.1 修正）。本模块在其上叠加 bc 专有的四件：周历系数、冰点计数、
失灵熔断（§6.5 必选件）、底部信号叠加分（仅作环境输入，不做个股抄底信号）。

环境系数纪律（§6.4）：``env_coeff`` 仅用于研究域名单缩放与仿真参照，
**禁接任何生产仓位控制路径**（红线 §13-3）。

纯函数无 IO：行情/档位/广度全部由调用方（``bc.pools``）装载后传入，
故 PIT 回放与日批共用同一份判定。
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import math
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc.params import BcParams

# 熔断状态受控枚举（§6.5）
FUSING_NORMAL = "normal"
FUSING_DEGRADED = "degraded"

# st 五档受控枚举的 bc 侧只读引用（**不自造新名**，§6.4）；E-8 起单源定义在
# intel.pool_enums，本模块仅薄 re-export（同一对象，避免双源漂移）。
from my_trader_pkg.intel.pool_enums import STAGE_ICE, STAGE_RECEDE


def weekday_adjust(biz_date: _dt.date, p: BcParams) -> float:
    """周历系数（§6.4/§6.9-13）：周一/周五 +δ，周二至周四 −δ。

    仅作环境读数落 ``bc_env.weekday_adjust`` 与 UI 展示；**不折进 final_score**
    （§6.7 总分公式只含 env_coeff × 三层加权；标定依据 B9 显示周历幅度极小、
    且「买入日」与「收益日」方向可相反，故先记录不参与，待 B9 标定后再议）。
    """
    wd = biz_date.weekday()
    if wd in p.env_weekday_plus:
        return float(p.env_weekday_delta)
    if wd in p.env_weekday_minus:
        return -float(p.env_weekday_delta)
    return 0.0


def count_ice_streak(
    stages: Sequence[str], *, ice_stage: str = STAGE_ICE, lookback: int = 5
) -> int:
    """连续冰点计数（含当日，从最近一日往回数；``lookback`` 为最长回溯）。

    输入 ``stages`` 为按业务日升序的五档序列（末位 = 当日）。非冰点即断链。
    """
    streak = 0
    for stage in reversed(list(stages)[-max(1, lookback) :]):
        if str(stage) != ice_stage:
            break
        streak += 1
    return streak


def contiguous_history(
    rows: Sequence[dict[str, Any]],
    biz_date: _dt.date,
    previous_trading_day: Callable[[_dt.date], _dt.date],
) -> tuple[list[dict[str, Any]], str]:
    """截取以「前一交易日」结尾、逐交易日连续的环境历史（升序；审计 BC-04）。

    冰点次日比、冰点连续计数与熔断窗口都假定 ``rows[-1]`` 恰是前一交易日。bc 停摆
    多日后恢复, 「最近 N 行」会把停摆前的旧行当作昨日 —— 冰点次日比拿错日收盘、
    冰点计数跨缺口续接、熔断状态延续。本函数只保留严格早于 ``biz_date`` 且逐日相接的
    后缀; 最近一行不是前一交易日时返回空历史与留痕文本 (由调用方落 note), 三项一并重置。
    交易日判定由调用方注入 (本模块保持纯函数)。首日无任何历史不是缺口, 不留痕。
    """
    by_day = {str(r.get("biz_date")): r for r in rows if str(r.get("biz_date")) < str(biz_date)}
    out: list[dict[str, Any]] = []
    day = previous_trading_day(biz_date)
    while day.isoformat() in by_day:
        out.append(by_day[day.isoformat()])
        day = previous_trading_day(day)
    out.reverse()
    if out or not by_day:
        return out, ""
    return [], (
        f"环境历史断档: 最近一行 {max(by_day)} ≠ 前一交易日 {previous_trading_day(biz_date)}"
        "，冰点次日比/冰点连续计数/熔断窗口重置（熔断状态保留最后确认值，见 BC-N01）"
    )


def fusing_across_gap(
    rows: Sequence[dict[str, Any]],
    contiguous_rows: Sequence[dict[str, Any]],
    biz_date: _dt.date,
    p: BcParams,
) -> tuple[str, dict[str, Any]]:
    """熔断状态机起点：断档时保留断档前最后确认状态（审计 BC-N01）。

    连续历史可用时与旧口径一致（取末行状态）。历史断档（``contiguous_history`` 返空
    但更早仍有 ``bc_env`` 行）时，旧实现回 ``normal`` 等于把缺口当「新的正常」，熔断被
    静默解除；这里改读断档前最后一条可信行的持久状态，并把缺口与解除条件落成独立
    字段。恢复仍只由 ``evaluate_fusing`` 的连续恢复证据触发：缺口期样本不足 ⇒ 维持原
    状态（不合成缺失日、不回填伪真记录）。首日无任何历史不是缺口，回 ``normal``。
    """
    if contiguous_rows:
        return str(contiguous_rows[-1].get("fusing_state") or FUSING_NORMAL), {}
    prior = [r for r in rows if str(r.get("biz_date")) < str(biz_date)]
    if not prior:
        return FUSING_NORMAL, {}
    last = max(prior, key=lambda r: str(r.get("biz_date")))
    held = str(last.get("fusing_state") or FUSING_NORMAL)
    return held, {
        "detected": True,
        "last_trusted_biz_date": str(last.get("biz_date")),
        "held_state": held,
        "recover_condition": (
            f"逐交易日连续历史恢复后，连续 {int(p.env_fusing_recover_days)} 个冰点信号"
            f"次日上涨占比 ≥{p.env_fusing_recover_ratio:.0%}"
        ),
    }


def env_history_with_fusing(
    rows: Sequence[dict[str, Any]],
    biz_date: _dt.date,
    previous_trading_day: Callable[[_dt.date], _dt.date],
    p: BcParams,
) -> tuple[list[dict[str, Any]], str, str, dict[str, Any]]:
    """``contiguous_history`` + 熔断起点状态（BC-N01）一次取给日批调用方。

    返回 ``(连续历史行, 断档留痕, 熔断前状态, 缺口字段)``；缺口字段为空 dict 表示
    不断档（首日无历史同样为空，不冒充缺口）。
    """
    contiguous, note = contiguous_history(rows, biz_date, previous_trading_day)
    prev_state, gap = fusing_across_gap(rows, contiguous, biz_date, p)
    return contiguous, note, prev_state, gap


def overload_index(board_amount_topn: float | None, market_amount: float | None) -> float | None:
    """接不住指数 = 高辨识度高标成交额合计 ÷ 两市成交额（§6.6；分母禁为 0）。

    任一读数缺失/非有限/分母 ≤ 0 → None（不编造、不 fail-closed：这是环境
    读数而非安全闸）。
    """
    if board_amount_topn is None or market_amount is None:
        return None
    if not (math.isfinite(board_amount_topn) and math.isfinite(market_amount)):
        return None
    if market_amount <= 0 or board_amount_topn < 0:
        return None
    return float(board_amount_topn) / float(market_amount)


def overload_index_by_day(
    bars_by_code: Mapping[str, Sequence[bcbars.Bar]],
    days: Iterable[str],
    *,
    min_cross_section: float = 0.5,
) -> dict[str, float | None]:
    """按日线回算历史接不住指数（周批补 ``bc_env`` 缺行用，不写回 ``bc_env``）。

    与日批同口径：当日有效 bar 且成交额有限的码，成交额计入两市合计，其中
    ``board_count >= 2`` 计入高标合计，最后经 **同一个** ``overload_index`` 求比。
    当日参与码数低于「窗口内最大日参与码数 × ``min_cross_section``」的残缺横截面不出样本
    （值 ``None``）。只读 ``days`` 内的 bar，不触及其后数据。
    """
    wanted = set(days)
    market: dict[str, float] = {}
    board: dict[str, float] = {}
    n_codes: dict[str, int] = {}
    for bars in bars_by_code.values():
        for bar in bars:
            amt = bar.amount
            if bar.biz_date not in wanted or not bar.valid or amt is None:
                continue
            if not math.isfinite(float(amt)):
                continue
            day = bar.biz_date
            market[day] = market.get(day, 0.0) + float(amt)
            n_codes[day] = n_codes.get(day, 0) + 1
            if int(bar.board_count or 0) >= 2:
                board[day] = board.get(day, 0.0) + float(amt)
    floor = max(n_codes.values(), default=0) * min_cross_section
    return {
        d: (
            overload_index(board.get(d, 0.0), market.get(d) or None)
            if n_codes.get(d, 0) >= floor and n_codes.get(d, 0) > 0
            else None
        )
        for d in wanted
    }


def evaluate_fusing(
    ratios: Sequence[float | None],
    p: BcParams,
    *,
    prev_state: str = FUSING_NORMAL,
) -> tuple[str, dict[str, Any]]:
    """失灵熔断状态机（§6.5）：滚动窗口 = ``env_fusing_window`` 个冰点信号，冰点次日市场
    上涨占比均值 < ``env_fusing_up_ratio_min`` → ``degraded``；恢复条件 = 连续
    ``env_fusing_recover_days`` 个信号占比 ≥ ``env_fusing_recover_ratio``。

    阈值一律取参数表（初值 20/0.40 经 B10 全区间回放标定为 **12/0.43**，2026-09-13 棘轮收紧，
    理由与读数见 SPEC §6.5 与 §6.9-10/11；此处不写死数值以免再次漂移）。

    ``ratios`` = 每个冰点信号日的「次日市场上涨占比」（升序，末位最新；None =
    该信号日读数缺失）。**样本不足窗口 → 不判定**（保持 ``prev_state`` 并留痕
    ``insufficient``）——诚实优先于凑判，也不引入未登记阈值。熔断优先级高于
    档位：``degraded`` 时环境系数一律 0（只观察不输出，§6.4）。
    """
    window = int(p.env_fusing_window)
    # 先滤「信号」再切窗（2026-09-13 深检修复）：原实现先切最近 window 个**自然行**
    # 再滤 None —— 而批内每个环境行只有一个 ratio（仅前一日为冰点才非 None），
    # 于是 len == window 要求「连续 20 个交易日都是冰点」，熔断恒不触发（SPEC §6.5
    # 原文是「滚动 20 个**冰点信号**」，故须先滤后切）。
    limited = [r for r in ratios if r is not None and math.isfinite(r) and 0.0 <= r <= 1.0][
        -window:
    ]
    detail: dict[str, Any] = {
        "window": window,
        "samples": len(limited),
        # 样本够窗才是「已判定」；不足时 state 只是沿用 prev_state，不得被读成「正常」
        "evaluable": len(limited) >= window,
        "prev_state": prev_state,
        "state": prev_state,
    }
    if len(limited) < window:
        detail["verdict"] = f"insufficient ({len(limited)}/{window} 信号，不判定)"
        return prev_state, detail
    if prev_state == FUSING_DEGRADED:
        tail = limited[-int(p.env_fusing_recover_days) :]
        recovered = len(tail) == int(p.env_fusing_recover_days) and all(
            r >= p.env_fusing_recover_ratio for r in tail
        )
        detail["tail_ratios"] = [round(r, 4) for r in tail]
        if recovered:
            detail["state"] = FUSING_NORMAL
            detail["verdict"] = (
                f"恢复: 连续 {len(tail)} 个信号占比 ≥{p.env_fusing_recover_ratio:.0%}"
            )
        else:
            detail["verdict"] = "维持 degraded（恢复条件未满足）"
        return str(detail["state"]), detail
    mean_ratio = sum(limited) / len(limited)
    detail["mean_up_ratio"] = round(mean_ratio, 4)
    if mean_ratio < p.env_fusing_up_ratio_min:
        detail["state"] = FUSING_DEGRADED
        detail["verdict"] = (
            f"触发: 近 {window} 个冰点信号次日上涨占比 {mean_ratio:.1%} "
            f"< {p.env_fusing_up_ratio_min:.0%}"
        )
    else:
        detail["verdict"] = f"正常: 占比 {mean_ratio:.1%}"
    return str(detail["state"]), detail


def bottom_signal_score(
    index_bars: Sequence[bcbars.Bar],
    p: BcParams,
    *,
    as_of: _dt.date | None = None,
) -> tuple[float, list[str]]:
    """底部信号叠加分（§6.4/§6.8）：指数长下影 + 连续 2 日不破低 + 缩量。

    三项各 1/3 权重，0~1 归一；样本不足的项不参与（分母按可算项数），
    全不可算 → 0.0 + 注记。**仅作环境输入**，不做个股抄底信号（§6.4 区域论）。

    ``as_of``（业务日）给出时启用**陈旧闸**: 指数末根 != 业务日 ⇒ 不出分
    （0.0 + 注记）。2026-09-13 24h 审计: ``bc.market_loader._load_index`` 的陈旧闸
    只把 ``index_ret`` 置 None, 而 bc 域**无任何** ``index_ret`` 消费点; 真正外流的
    ``index_bars`` 原样传进本函数 ⇒ 约 30 个交易日前的 bar 仍算出 0.6667 的底部
    信号分并落 ``bc_env``, 而调用侧 note 已宣称「底部信号与 §6.4 交叉验证降级」。
    """
    bars = [b for b in index_bars if b.valid]
    hits = 0
    total = 0
    notes: list[str] = []
    if not bars:
        return 0.0, ["底部信号不可判: 指数日线缺失"]
    last = bars[-1]
    if as_of is not None and last.biz_date != as_of.isoformat():
        return 0.0, [f"底部信号不可判: 指数末根 {last.biz_date} != 业务日 {as_of}（陈旧）"]
    ratio = bcbars.shadow_ratio(last, "lower")
    total += 1
    if ratio is not None and ratio >= p.env_bottom_shadow_ratio:
        hits += 1
        notes.append(f"长下影: 下影/实体 {ratio:.2f} ≥ {p.env_bottom_shadow_ratio:g}")
    no_new_low_days = int(p.env_bottom_no_new_low_days)
    if len(bars) >= no_new_low_days + 1:
        total += 1
        lows = [b.low for b in bars[-(no_new_low_days + 1) : -1]]
        if lows and last.low >= max(lows):
            hits += 1
            notes.append(f"连续 {no_new_low_days} 日不破低")
    vol_ma = bcbars.ma(bars, int(p.env_bottom_ma_days), field="volume")
    if vol_ma is not None and math.isfinite(last.volume) and vol_ma > 0:
        total += 1
        if last.volume < vol_ma * p.env_bottom_shrink_ratio:
            hits += 1
            notes.append(
                f"缩量: 量/20日均量 {last.volume / vol_ma:.2f} < {p.env_bottom_shrink_ratio:g}"
            )
    score = round(hits / total, 4) if total else 0.0
    return score, notes


def stage_coeff(stage: str, p: BcParams, *, ice_streak: int, fusing_state: str) -> float:
    """env_coeff = 档位基础系数 × 冰点上限，熔断优先（§6.4 精确映射表）。

    - 熔断 ``degraded`` → 一律 0（只观察不输出，优先级高于档位）；
    - 冰点且 ``ice_streak ≥ ice_streak_min``（双冰点头铁档）→ ``min(base×1.2, 1.2)``。
    """
    if fusing_state == FUSING_DEGRADED:
        return 0.0
    base = p.stage_coeff(stage)
    if stage == STAGE_ICE and ice_streak >= int(p.env_ice_streak_min):
        return min(base * p.env_ice_streak_cap, p.env_ice_streak_cap)
    return base


def st_active_fingerprint(codes: Iterable[str]) -> dict[str, Any]:
    """st 活跃集指纹（v1.18）：把「让位口径」的**外部依赖**落成可比对留痕（纯函数无 IO）。

    **为什么需要它**：``admitted`` 含 ``yield_to_st``，而
    ``yield_to_st = p.yield_to_st AND code in st_active``，``st_active`` 读的是
    **跑批那一刻**的 st 池状态（``st_pool_entries(active_only=True)``）——**没有
    as-of 业务日的 PIT 快照**。

    后果实测（2026-09-21 重跑 09-14~09-18）：同一业务日、同一代码，不同墙钟时间跑
    得到**不同的 ``admitted``**（09-15 39→48、09-16 89→100、09-17 76→79、
    09-18 91→94；差异 **100% 落在 ``yield_to_st``**）⇒ **bc 的历史日回算不可重现**。

    本函数**不改判据**（改判据属策略变更，另立项），只把该依赖显式落成指纹：
    两次跑批 ``hash`` 不同 ⇒ 差异可归因到 st 活跃集漂移而非策略改动；
    ``n`` 便于量化漂移幅度。

    Args:
        codes: 该批**实际使用**的 st 活跃码集合（由 ``bc.pools`` 装载后传入）。

    Returns:
        ``{"n": 去重后码数, "hash": 排序去重后 sha256 前 16 位}``。
        空集也产指纹（``n=0`` + 空串哈希），与「未加载/未取到」在留痕上可区分。
    """
    uniq = sorted({str(c) for c in codes if str(c)})
    digest = hashlib.sha256("\n".join(uniq).encode("utf-8")).hexdigest()[:16]
    return {"n": len(uniq), "hash": digest}


def build_env(
    biz_date: _dt.date,
    p: BcParams,
    *,
    stage: str,
    stages_history: Sequence[str],
    fusing_ratios: Sequence[float | None],
    prev_fusing_state: str = FUSING_NORMAL,
    index_bars: Sequence[bcbars.Bar] = (),
    board_amount_topn: float | None = None,
    market_amount: float | None = None,
    thermo_stage: str = "",
    fusing_history_gap: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """装配 bc_env 行（§6.8 口径示意 → 落地值全部走参数表）。

    返回 dict 键与 ``bc_env`` 表列一一对应（pools 落库直接消费），另带
    ``notes``/``fusing_detail``/``bottom_notes`` 三个留痕字段（入 payload）。
    """
    streak = count_ice_streak(stages_history, lookback=5)
    fusing_state, fusing_detail = evaluate_fusing(fusing_ratios, p, prev_state=prev_fusing_state)
    if fusing_history_gap:
        fusing_detail["history_gap"] = fusing_history_gap
    bottom_score, bottom_notes = bottom_signal_score(index_bars, p, as_of=biz_date)
    overload = overload_index(board_amount_topn, market_amount)
    wd_adjust = weekday_adjust(biz_date, p)
    coeff = stage_coeff(stage, p, ice_streak=streak, fusing_state=fusing_state)
    notes: list[str] = []
    if fusing_state == FUSING_DEGRADED:
        notes.append("失灵熔断 degraded：环境闸只观察不输出（env_coeff=0）")
    if fusing_history_gap:
        notes.append(
            f"熔断状态跨缺口保留 {fusing_history_gap['held_state']}"
            f"（最后可信行 {fusing_history_gap['last_trusted_biz_date']}）"
        )
    if streak >= int(p.env_ice_streak_min):
        notes.append(f"连续冰点 {streak} 日（双冰点头铁档上限 {p.env_ice_streak_cap:g}）")
    if overload is None:
        notes.append("接不住指数不可判（高标成交额或两市成交额缺失）")
    notes.extend(bottom_notes)
    return {
        "biz_date": biz_date.isoformat(),
        "stage": stage,
        "weekday_adjust": wd_adjust,
        "ice_streak": streak,
        "bottom_signal_score": bottom_score,
        "overload_index": overload,
        "fusing_state": fusing_state,
        # False = 熔断样本不足窗口/历史断档，fusing_state 只是沿用旧值而非判定结果（C-05）
        "fusing_evaluable": bool(fusing_detail["evaluable"]),
        "env_coeff": coeff,
        "thermo_stage": thermo_stage,
        "notes": notes,
        "fusing_detail": fusing_detail,
        "bottom_notes": bottom_notes,
    }


__all__ = [
    "FUSING_DEGRADED",
    "FUSING_NORMAL",
    "STAGE_ICE",
    "STAGE_RECEDE",
    "bottom_signal_score",
    "build_env",
    "contiguous_history",
    "count_ice_streak",
    "env_history_with_fusing",
    "evaluate_fusing",
    "fusing_across_gap",
    "overload_index",
    "stage_coeff",
    "st_active_fingerprint",
    "weekday_adjust",
]
