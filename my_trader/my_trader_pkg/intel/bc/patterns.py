"""bc 战法形态触发器 (SPEC 20260912 §6.3 六类, 纯函数无 IO)。

六类形态（全典第九卷）：揉搓线 / 断板回踩 / 一字开板 / 横盘断档 / N 字 /
尾盘反包。阈值全部来自 ``configs/bc_params.toml``（§6.9 第 15-18 项）。

两条共同约束（§6.3）：
- 形态触发只在环境闸**非退潮档**生效（全典「任何战法都不是一年四季都有用」，
  §3.2-2）—— 退潮档一律不评估（不计命中也不计不可判）；
- 「新题材初期不参与」由 ``bc.scoring`` 的轨 1/轨 2 处置（本模块不重复实现）。

诚实降级：尾盘反包需要「尾盘 30 分钟回封」的分时/Level2 读数，而数据面
**无分时通道**（§1.3 非目标、§5.4）→ 该形态返回不可判（``None``），进
``unverifiable`` 留痕，**不用 1d 收盘反推冒充分时回封**。

形态得分 ``score`` = 命中数 ÷ 可评估形态数。日线、形态必需读数、
分时可用性及退潮档共同决定各形态是否计入分母。
"""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence
from typing import Any

import numpy as np

from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import patterns as bcpatterns
from my_trader_pkg.intel.bc.baserate_stage_stats import _ACTIVE_LIMIT_DAYS, _ratio, _rolling
from my_trader_pkg.intel.pool_enums import STAGE_RECEDE  # E-8：五档共享家（§6.3 退潮档不评估）
from my_trader_pkg.intel.bc.params import BcParams

logger = logging.getLogger("intel.bc.patterns")

#: 形态受控枚举（§6.3 六类）
PATTERN_KEYS = (
    "rub_line",
    "pullback",
    "open_board",
    "sideways_gap",
    "n_shape",
    "tail_reversal",
)

#: 环境退潮档（§6.3 共同约束：退潮档不评估形态；受控枚举定义在 env 模块，此处同源引用）


def _close_ma(bars: Sequence[bcbars.Bar], days: int) -> float | None:
    if any(bar.close <= 0 for bar in bars[-days:]):
        return None
    return bcbars.ma(bars, days)


def _volume_ma(bars: Sequence[bcbars.Bar], days: int) -> float | None:
    # 零量有定义，负量与缺失/非有限量无法用于比较放量或缩量，且**不得当 0 参与均量**
    # （缺省 0 会把均量结构性拉低、把「缺读数」伪装成「缩量」，2026-12-02 审计 P3-15）。
    window = bars[-days:]
    if any(bar.volume < 0 or not math.isfinite(bar.volume) for bar in window):
        return None
    return bcbars.ma(bars, days, field="volume")


def hit_rub_line(bars: Sequence[bcbars.Bar], p: BcParams, *, theme_alive: bool) -> bool:
    return _rub_line_result(bars, p, theme_alive=theme_alive) is True


def _rub_line_result(bars: Sequence[bcbars.Bar], p: BcParams, *, theme_alive: bool) -> bool | None:
    """揉搓线（全典 §9.4）：昨收上影线 + 今日下影线 + 有题材标签。

    影体比 > ``pat_shadow_ratio_min``；实体为 0（一字/平收）不可判。
    """
    if len(bars) < 2:
        return None
    y, t = bars[-2], bars[-1]
    up = bcbars.shadow_ratio(y, "upper")
    low = bcbars.shadow_ratio(t, "lower")
    if up is None or low is None:
        return None
    return theme_alive and up > p.pat_shadow_ratio_min and low > p.pat_shadow_ratio_min


def hit_pullback(
    bars: Sequence[bcbars.Bar],
    p: BcParams,
    *,
    theme_rank: int | None,
    board_count_10d: int,
    broken_board: bool,
) -> bool:
    return (
        _pullback_result(
            bars,
            p,
            theme_rank=theme_rank,
            board_count_10d=board_count_10d,
            broken_board=broken_board,
        )
        is True
    )


def _pullback_result(
    bars: Sequence[bcbars.Bar],
    p: BcParams,
    *,
    theme_rank: int | None,
    board_count_10d: int,
    broken_board: bool,
) -> bool | None:
    """断板回踩（全典 §9.3）：板块龙头 + 近 10 日 ≥3 板 + 断板后回踩 6/12 日线。

    回踩判定：当日最低 ≤ 12 日线 ×(1+容差) 且收盘站上 6 日线（防瞬时击穿口径，
    全典原话「不用 5/10 日线」）。

    ``theme_rank=None``（题材排名读数缺失）= **不可判**（``None``），不是「非龙头
    未命中」；后者会把不可判折叠进分母、结构性压低触发率（2026-12-02 审计 P3-16）。
    """
    if theme_rank is None:
        return None
    ma_fast = _close_ma(bars, int(p.pullback_ma_fast))
    ma_slow = _close_ma(bars, int(p.pullback_ma_slow))
    if ma_fast is None or ma_slow is None or not bars[-1].valid:
        return None
    today = bars[-1]
    return (
        theme_rank == 1
        and board_count_10d >= int(p.pat_pullback_boards_10d)
        and broken_board
        and today.low <= ma_slow * (1.0 + p.pat_pullback_ma_band)
        and today.close > ma_fast
    )


def hit_open_board(
    bars: Sequence[bcbars.Bar],
    p: BcParams,
    *,
    prev_one_word_streak: int,
    amount: float | None,
    top_turnover_value: float | None,
    theme_alive: bool,
) -> bool | None:
    """一字开板（全典 §9.1）：连续一字后首次开板 + 成交额 < 作顶档位 + 题材未证伪。

    作顶校准读数缺失 → ``None``（**不可判**，与尾盘反包同款诚实降级，不计入分母）。


    1d 口径代理：前段存在一字板（``prev_one_word_streak ≥ 1``）且今日**开盘即
    最高但非一字**（竞价涨停后开板），成交额低于作顶分档值（未到顶）。
    """
    if prev_one_word_streak < 1 or not theme_alive or len(bars) < 2:
        return False
    today = bars[-1]
    if not today.valid or today.one_word:
        return False
    if abs(today.open - today.high) > 1e-6:
        return False
    if amount is None or not math.isfinite(amount) or amount <= 0:
        return None  # 成交额缺失 → 不可判（同上，不把缺读数当「未命中」）
    if top_turnover_value is None or not math.isfinite(top_turnover_value):
        # 作顶校准表缺失 = **不可判**（不是未命中）→ 调用方归 unverifiable 且不计分母
        # （2026-09-13 深检：原实现返回 False，读数缺失被当成「未命中」，pattern_score
        # 结构性偏低且无留痕 —— 与 tail_reversal 的诚实降级口径自相矛盾）
        return None
    return amount < top_turnover_value


def hit_sideways_gap(bars: Sequence[bcbars.Bar], p: BcParams) -> bool:
    return _sideways_gap_result(bars, p) is True


def _sideways_gap_result(bars: Sequence[bcbars.Bar], p: BcParams) -> bool | None:
    """横盘断档（全典 §9.2）：一字加速后横盘 5~20 日 + 箱体底部缩量 十字星/下影线。

    机械口径（阈值均取参数表）：横盘窗口 = 最近 ``sideways_min``~``sideways_max``
    根中可用的最长窗口且窗口内无涨停一字加速；「箱体底部」= 当日收盘 ≤ 窗口内
    收盘中位数（不新设振幅阈值——振幅不是本 SPEC 登记参数）；缩量 = 量 <
    ``env_bottom_ma_days`` 均量 ×``pat_shrink_ratio``；十字星/下影 = 下影/实体 >
    ``pat_shadow_ratio_min`` 或实体/收盘极小的十字星。
    """
    if len(bars) <= int(p.pat_sideways_min):
        return None
    window_len = min(int(p.pat_sideways_max), len(bars) - 1)
    window = bars[-window_len:]
    today = bars[-1]
    if any(b.one_word for b in window):
        return False
    if not all(b.valid for b in window):
        return None
    # 箱外的真实一字涨停提供加速证据，箱内平价但未涨停的记录仍可用于计算。
    prev_bars = bars[:-window_len][-int(p.pat_sideways_max) :]
    if not any(b.one_word for b in prev_bars):
        return False if all(b.valid for b in prev_bars) else None
    closes = [b.close for b in window]
    if today.close > sorted(closes)[len(closes) // 2]:
        return False
    vol_ma = _volume_ma(bars, int(p.env_bottom_ma_days))
    if vol_ma is None or vol_ma <= 0 or not math.isfinite(today.volume):
        return None
    if not today.volume < vol_ma * p.pat_shrink_ratio:
        return False
    low_shadow = bcbars.shadow_ratio(today, "lower")
    if low_shadow is not None and low_shadow > p.pat_shadow_ratio_min:
        return True
    return today.body / today.close < 0.005  # 十字星（实体不足收盘 0.5%）


def hit_n_shape(bars: Sequence[bcbars.Bar], p: BcParams) -> bool:
    return _n_shape_result(bars, p) is True


def _n_shape_result(bars: Sequence[bcbars.Bar], p: BcParams) -> bool | None:
    """N 字（术语表）：涨停 → 回调不破 10 日线 → 再启动放量阳线。

    回看窗口复用 ``pat_reversal_days``（20 日，形态层既有窗口，不新设常量）；
    回调段（涨停 bar 之后）最低价不破 10 日线；当日为放量阳线
    （量 ≥ 20 日均量 ×``pat_volume_surge_ratio`` 且收阳）且非涨停（再启动非追板）。
    """
    if len(bars) < int(p.pat_reversal_days) + 1:
        return None
    window = bars[-(int(p.pat_reversal_days) + 1) :]
    today = window[-1]
    if not today.valid:
        return None
    if today.is_limit_up or not today.is_bullish:
        return False
    idx = next(
        (i for i in range(len(window) - 2, -1, -1) if window[i].is_limit_up),
        None,
    )
    if idx is None:
        return False if all(b.valid for b in window) else None
    # 用**位置索引**取 MA 前缀（`bars.index(bar)` 在重复 bar/同日期复制行时会命中首次出现，
    # 2026-09-13 深检）
    offset = len(bars) - len(window)
    for j in range(idx + 1, len(window) - 1):
        bar = window[j]
        ma10 = _close_ma(bars[: offset + j + 1], int(p.pat_n_shape_ma_days))
        if ma10 is None or not bar.valid:
            return None
        if bar.low < ma10:
            return False
    vol_ma = _volume_ma(bars, int(p.env_bottom_ma_days))
    if vol_ma is None or vol_ma <= 0 or not math.isfinite(today.volume):
        return None
    return today.volume >= vol_ma * p.pat_volume_surge_ratio


def hit_tail_reversal(
    p: BcParams,
    *,
    prev_break_times: int | None,
    recognizable: bool,
    closed_board: bool,
) -> bool | None:
    """尾盘反包（全典 §9.7）：昨日炸板 + 有辨识度 + 尾盘 30 分钟回封。

    **不可判**（``None``）：尾盘 30 分钟回封需分时/Level2 读数，数据面不可得
    （§1.3/§5.4）；``pat_intraday_available=False`` 时一律返回 ``None`` 并留痕，
    即使其余条件命中也不判 True（禁用日线反推冒充分时）。
    """
    if not p.pat_intraday_available:
        return None
    if prev_break_times is None:
        return None
    return prev_break_times >= 1 and recognizable and closed_board


def evaluate_patterns(
    p: BcParams,
    *,
    bars: Sequence[bcbars.Bar],
    stage: str,
    theme_alive: bool,
    theme_rank: int | None = None,
    board_count_10d: int = 0,
    broken_board: bool = False,
    prev_one_word_streak: int = 0,
    amount: float | None = None,
    top_turnover_value: float | None = None,
    prev_break_times: int | None = None,
    recognizable: bool = False,
    closed_board: bool = False,
) -> dict[str, Any]:
    """六形态统一评估 → ``{"hits", "unverifiable", "score", "notes"}``。

    退潮档 → 空评估（``evaluable`` 为空、score 0.0）、注记「退潮档形态不评估」
    （§6.3 共同约束）；不可判形态进 ``unverifiable`` 且 **不计入分母**（诚实：
    不可判 ≠ 未命中）。
    """
    if stage == STAGE_RECEDE:
        return {
            "hits": [],
            "unverifiable": [],
            "evaluable": [],
            "score": 0.0,
            "notes": ["退潮档形态不评估（§6.3 共同约束）"],
        }
    hits: list[str] = []
    unverifiable: list[str] = []
    evaluable: list[str] = []
    notes: list[str] = []

    opened = None
    if len(bars) >= 2 and all(bar.valid for bar in bars[-2:]):
        opened = hit_open_board(
            bars,
            p,
            prev_one_word_streak=prev_one_word_streak,
            amount=amount,
            top_turnover_value=top_turnover_value,
            theme_alive=theme_alive,
        )
    tail = hit_tail_reversal(
        p,
        prev_break_times=prev_break_times,
        recognizable=recognizable,
        closed_board=closed_board,
    )
    results = (
        ("rub_line", _rub_line_result(bars, p, theme_alive=theme_alive)),
        (
            "pullback",
            _pullback_result(
                bars,
                p,
                theme_rank=theme_rank,
                board_count_10d=board_count_10d,
                broken_board=broken_board,
            ),
        ),
        ("open_board", opened),
        ("sideways_gap", _sideways_gap_result(bars, p)),
        ("n_shape", _n_shape_result(bars, p)),
        ("tail_reversal", tail),
    )
    for key, result in results:
        if result is None:
            unverifiable.append(key)
        else:
            evaluable.append(key)
            if result:
                hits.append(key)

    if opened is None:
        notes.append("一字开板不可判：日线、成交额或作顶校准读数缺失")
    if tail is None:
        notes.append("尾盘反包不可判：无分时/Level2 读数（§1.3/§5.4，禁日线反推）")

    score = round(len(hits) / len(evaluable), 6) if evaluable else 0.0
    return {
        "hits": hits,
        "unverifiable": unverifiable,
        "evaluable": evaluable,
        "score": score,
        "notes": notes,
    }


# ---- 形态扫描辅助（2026-09-13 自 ``baserate_stage`` 原样搬迁，函数体逐字节未改）----
# ``_hit`` 按模块自身别名 ``bcpatterns.hit_*`` 调用（``bcpatterns`` = 本模块，见文件头 import）
def _window_bars(cd: dict[str, Any], end: int, lookback: int) -> list[bcbars.Bar]:
    """逐码 ``[max(0,end-lookback+1), end]`` 的 ``Bar`` 序列（形态/因子纯函数输入）。"""
    pre_closes = cd.get("pre_close")
    limit_pcts = cd.get("limit_pct")
    return [
        bcbars.Bar(
            biz_date=cd["dates"][i].isoformat(),
            open=float(cd["open"][i]),
            high=float(cd["high"][i]),
            low=float(cd["low"][i]),
            close=float(cd["close"][i]),
            volume=float(cd["volume"][i]),
            amount=float(cd["amount"][i]) if math.isfinite(cd["amount"][i]) else None,
            is_limit_up=bool(cd["ups"][i]),
            is_limit_down=bool(cd["downs"][i]),
            board_count=int(cd["boards"][i]),
            pre_close=float(pre_closes[i]) if pre_closes is not None else None,
            limit_pct=limit_pcts[i] if limit_pcts is not None else None,
        )
        for i in range(max(0, end - lookback + 1), end + 1)
    ]


def _min_history(pattern: str, params: BcParams) -> int:
    """形态判定所需最小历史根数（不足则不可判，跳过不评估）。"""
    if pattern == "n_shape":
        return int(params.pat_reversal_days)
    return int(params.pullback_ma_slow) if pattern == "pullback" else 1


def _hit(pattern: str, window: list[bcbars.Bar], params: BcParams, board_count_10d: int) -> bool:
    """布尔命中判定（权威 ``bc.patterns`` 唯一实现；降级口径见模块头「已知降级」）。

    公共 ``hit_*`` 包装会把「不可判」折叠成 ``False``；基率回放**不得**用本函数
    计分母，改用三态入口 ``_hit_result``（2026-12-02 审计 P3-14）。
    """
    if pattern == "rub_line":
        return bcpatterns.hit_rub_line(window, params, theme_alive=True)
    if pattern == "n_shape":
        return bcpatterns.hit_n_shape(window, params)
    return bcpatterns.hit_pullback(
        window, params, theme_rank=1, board_count_10d=board_count_10d, broken_board=True
    )


def _hit_result(
    pattern: str, window: list[bcbars.Bar], params: BcParams, board_count_10d: int
) -> bool | None:
    """三态命中判定（``None`` = 不可判）：与生产 ``evaluate_patterns`` 同口径。

    回放须把「不可判」与「未命中」分开留痕 —— 不可判记 ``unverifiable_{key}``、
    不进 ``eval_{key}`` 分母（2026-12-02 审计 P3-14）。
    """
    if pattern == "rub_line":
        return _rub_line_result(window, params, theme_alive=True)
    if pattern == "n_shape":
        return _n_shape_result(window, params)
    return _pullback_result(
        window, params, theme_rank=1, board_count_10d=board_count_10d, broken_board=True
    )


def _pattern_event(cd: dict[str, Any], code: str, idx: int, pattern: str) -> dict[str, Any]:
    """形态事件 + 1/3 日收益（前复权；紧邻交易日要求，缺失 → None 不拼接）。"""
    pos, n, aclose = cd["pos"], cd["n"], cd["aclose"]
    return {
        "pattern": pattern,
        "code": code,
        "idx": int(idx),
        "r1_next": _ratio(aclose[idx + 1], aclose[idx])
        if idx + 1 < n and int(pos[idx + 1]) == int(pos[idx]) + 1
        else None,
        "r3_next": _ratio(aclose[idx + 3], aclose[idx])
        if idx + 3 < n and int(pos[idx + 3]) == int(pos[idx]) + 3
        else None,
    }


def _scan_patterns(
    codes: dict[str, dict[str, Any]],
    calendar: Sequence[str],
    params: BcParams,
    diag: dict[str, int],
) -> list[dict[str, Any]]:
    """B4/B5 形态事件面（评估域 = 近 ``_ACTIVE_LIMIT_DAYS`` 日 ≥1 次涨停的活跃子集）。

    候选预筛只放**形态函数的必要条件**（近 10 日有涨停、当日非涨停收阳、连板数门槛、断板状态、
    样本长度），命中判定一律由 ``bc.patterns`` 给出 —— 不另写形态逻辑。
    """
    events: list[dict[str, Any]] = []
    n_days, lb = len(calendar), _ACTIVE_LIMIT_DAYS
    for seq, (code, cd) in enumerate(codes.items()):
        ups, pos, n, boards = cd["ups"], cd["pos"], cd["n"], cd["boards"]
        if n < lb + 2:
            continue
        counts10 = np.zeros(n, dtype="int64")
        counts10[lb - 1 :] = _rolling(ups.astype("int64"), lb, mode="sum")[: n - lb + 1]
        board_max_prev = np.zeros(n, dtype="int64")
        board_max_prev[lb:] = _rolling(boards, lb, mode="max")[: n - lb]
        cand = (counts10 > 0) & cd["eligible"] & (pos >= 0)
        if not cand.any():
            continue
        idxs = {
            "rub_line": np.flatnonzero(cand),
            "n_shape": np.flatnonzero(cand & ~ups & (cd["close"] > cd["open"])),
            "pullback": np.flatnonzero(
                cand
                & (boards == 0)
                & (board_max_prev >= 2)
                & (counts10 >= int(params.pat_pullback_boards_10d))
            ),
        }
        bars_all = _window_bars(cd, n - 1, n)
        for key, idx_list in idxs.items():
            for i in idx_list:
                if int(pos[i]) + 1 >= n_days or cd["one_word"][i] or i < _min_history(key, params):
                    continue
                # 三态口径：不可判（None）只记 unverifiable、不进 eval 分母（P3-14）。
                result = _hit_result(key, bars_all[: i + 1], params, int(counts10[i]))
                if result is None:
                    diag[f"unverifiable_{key}"] += 1
                    continue
                diag[f"eval_{key}"] += 1
                if result:
                    events.append(_pattern_event(cd, code, int(i), key))
        if seq and seq % 1000 == 0:
            logger.info("形态扫描进度 %d/%d（触发 %d）", seq, len(codes), len(events))
    return events


__all__ = [
    "PATTERN_KEYS",
    "STAGE_RECEDE",
    "evaluate_patterns",
    "hit_n_shape",
    "hit_open_board",
    "hit_pullback",
    "hit_rub_line",
    "hit_sideways_gap",
    "hit_tail_reversal",
]
