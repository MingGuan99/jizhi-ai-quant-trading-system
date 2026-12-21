"""bc 总分装配与分型 (SPEC 20260912 §6.7/§6.3, 纯函数无 IO)。

``final_score = env_coeff × (w1·recog_score + w2·bonus_score + w3·pattern_score)``
（§6.7 初值 w1=.5 / w2=.2 / w3=.3，权重取参数表）。

另承载 §6.3 的两轨保守设计：轨 1（默认）把「题材首日 + 一字/涨幅 >7%」标
``unbuyable`` **不入池**；轨 2（观察轨）对同题材非一字且辨识度达标者入池但
``confidence=low``、仓位系数 ×0.5（参数表 ``track2_*``）。轨 2 是否升为正式轨
由影子期 cohort 数据裁决，**不得凭观感提前放开**。

「辨识度达标」用**相对口径**（高于当日可评估候选的中位数）而非新造绝对阈值
——绝对阈值属标定域，参数表未登记前不引入（§6.9 纪律①）。

**分型与形态态是两个维度**（2026-09-21 v1.17）：``classify_play_type`` 出
``play_type``（六型），``pattern_state_of`` 出 ``pattern_state``（三态：命中 /
无命中 / 退潮不评估）。前者回答「走的是哪个战法」，后者回答「当日到底有没有走出
战法形态」—— 二者并列落库，避免「无形态」被 `low_suck` 一个值糊过去。
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.intel.pool_enums import STAGE_RECEDE

#: 战法分型受控枚举（§5.3 bc_hypotheses.play_type；与全典第九卷六类形态对齐）
PLAY_LOW_SUCK = "low_suck"  # 低吸潜伏（默认族：非涨停机械买点）
PLAY_PULLBACK = "pullback"  # 断板回踩
PLAY_OPEN_BOARD = "open_board"  # 一字开板
PLAY_SIDEWAYS = "sideways_gap"  # 横盘断档
PLAY_RUB_LINE = "rub_line"  # 揉搓线
PLAY_N_SHAPE = "n_shape"  # N 字（2026-09-21 v1.17 补齐：全典第九卷六类之一，原漏接线）
PLAY_TAIL_REVERSAL = "tail_reversal"  # 尾盘反包

#: 分型优先级表（形态命中取最高优先者；无形态命中 → 低吸潜伏）。
#: 本节须与 ``bc.patterns.PATTERN_KEYS`` **全量对齐** —— 漏一项即意味着该形态
#: 的命中会被兜底族吞掉（2026-09-21 v1.17 实证：`n_shape` 原缺失，8 条 N 字命中
#: 被 `broken_board` 兜底冒充成 `pullback`；见 SPEC 附录 B v1.17）。
#: **既有项次序不得改动**（次序即语义：同命中多形态时决定取哪个）—— v1.17 只做
#: 「插入 `n_shape`」，其余五项保持 v1.16 原序，故除 N 字外零行为变更。
#: 2026-09-21 由 `PLAY_PRIORITY` 更名公开：它与形态表的一致性本身是**契约级结构
#: 不变量**（测试须能直接钉），且私有名会令测试侧断言计入 `tests_assert_private`
#: 棘轮 —— 公开后测试用公开面即可，不推高债务。零行为变更（纯更名）。
PLAY_PRIORITY = (
    PLAY_PULLBACK,
    PLAY_OPEN_BOARD,
    PLAY_RUB_LINE,
    PLAY_SIDEWAYS,
    PLAY_N_SHAPE,
    PLAY_TAIL_REVERSAL,
)

#: 形态判定态受控枚举（§6.3；与 ``play_type`` **正交**的第二维度）。
#: 存在的理由：六型 `play_type` 里 `low_suck` 身兼「真·低吸形态」与「无形态兜底」
#: 两职，单看 `play_type` 无法区分「这只票走了某个战法」与「这只票什么形态都没有」。
#: 2026-09-21 v1.17 把该维度显式化 —— 不新增第七个分型值（那会把「无信号」包装成
#: 「一种战法」，§6.9 纪律①禁止自造初值），而是并列落一个可机械判读的态。
PATTERN_STATE_HIT = "hit"  # 有形态命中 → play_type 即该形态（权威）
PATTERN_STATE_NONE = "none"  # 无形态命中 → play_type 落默认族 low_suck（兜底）
PATTERN_STATE_ALL_UNVERIFIABLE = "all_unverifiable"  # 退潮档：形态一律不评估
PATTERN_STATES = (
    PATTERN_STATE_HIT,
    PATTERN_STATE_NONE,
    PATTERN_STATE_ALL_UNVERIFIABLE,
)

#: 轨受控枚举（§6.3）
TRACK_MAIN = "track1"
TRACK_OBSERVE = "track2"

#: 不入池原因受控枚举
REASON_UNBUYABLE = "unbuyable"
REASON_RECEDE = "env_recede"
REASON_OBSERVE = "track2_observe"
#: 当日涨停票的题材首日不可判（行业或同口径前一日行业集合缺失）：不准入、待复核（C-03）
REASON_THEME_UNVERIFIABLE = "theme_unverifiable"
#: 判定为不准入的两轨原因（生产装配与回放共用，禁各写一份集合）
NON_ADMIT_REASONS = frozenset({REASON_UNBUYABLE, REASON_THEME_UNVERIFIABLE})


def classify_play_type(
    pattern_hits: Sequence[str],
    *,
    is_board_candidate: bool,
    broken_board: bool,
) -> str:
    """形态命中 → 战法分型（§6.3 六类；无形态命中 → 默认族「低吸潜伏」）。

    **断板是候选入池来源，不是战法形态**：§6.3 的三源并集是「形态命中 / 涨停 /
    断板」，`broken_board` 只说明该票进了当日候选，不代表它走出了「断板回踩」
    形态 —— 后者是 `bc.patterns.hit_pullback` 的三条件合取（板块内位次第一档
    + 近 10 日 ≥3 板 + 断板后回踩 6/12 日线达标，SPEC §6.3 表）。

    2026-09-21 修复：原实现在无形态命中时对 `broken_board` 兜底返回
    `PLAY_PULLBACK`，「入池来源」被冒充成「形态」。后果可证伪 ——
    (a) 产物自相矛盾：`pattern_hits == []` 却 `play_type == "pullback"`
    （实证 605058 澳弘电子 2026-09-18：5 连板后高位断板，收盘 47.40 较 12 日线
    35.28 溢价 +34.4%，当日最低 46.68 远在 `MA12×1.01 = 35.63` 之上，根本没有
    回踩，仍被标为「断板回踩」）；
    (b) 该分型失去判别力：真命中与单纯断板在 `play_type` 上不可区分，
    `bc_validate` 按战法分型切 cohort 的统计被污染（§8.2）。

    断板事实不丢失：候选载荷与 `bc_factors_daily.payload.broken_board` 独立
    保留该布尔，下游如需「断板候选」可直接读该字段。

    2026-09-21 v1.17 补齐：`PLAY_PRIORITY` 原**漏 `n_shape`**（全典第九卷六类之一、
    `bc.patterns.PATTERN_KEYS` 里有、`evaluate_patterns` 也评估它），致 N 字命中的票
    掉进兜底族 —— v1.16 修复前被冒充成 `pullback`（实证 8 条：002201 / 002560 /
    002631 / 688004 等），v1.16 修复后落 `low_suck`（**仍不贴切**：它有真形态）。
    本次把 `n_shape` 接进优先级表，六型与 `PATTERN_KEYS` 自此全量对齐。
    未被识别为形态的候选（零命中）其「无形态」属性由 `pattern_state_of` 并列表达。

    `is_board_candidate` 保留为形参（调用面兼容，生产/研究/测试三处按关键字
    传参）；六型枚举中无「连板/涨停」型，故它当前不改变分型结果，仅作语义位。
    """
    hits = set(pattern_hits)
    for play in PLAY_PRIORITY:
        if play in hits:
            return play
    # 无形态命中 → 默认族。六型枚举无「无形态」值，涨停候选/断板候选同落此族
    # （与 docstring 及既有 `test_classify_play_type_default_low_suck` 口径一致）。
    # 该族的「兜底」属性由并列字段 `pattern_state` 显式化（v1.17），不靠 play_type 自身承载。
    return PLAY_LOW_SUCK


def pattern_state_of(
    pattern_hits: Sequence[str],
    *,
    evaluable: Sequence[str] | None = None,
) -> str:
    """形态判定态（§6.3；与 ``play_type`` 正交的第二维度，纯函数）。

    三态受控枚举（``PATTERN_STATE_*``）：

    - ``hit``：有形态命中 → ``play_type`` 即那个形态，可直接当战法读数；
    - ``none``：无形态命中 → ``play_type`` 落兜底族 ``low_suck``，**该票当日
      没有走出任何战法形态**，其 ``low_suck`` 标签不构成战法读数；
    - ``all_unverifiable``：可评估面为空（退潮档不评估 / 读数缺失致全部不可判）
      —— 既非命中亦非未命中，**不得读作「无形态」**（诚实降级，§6.3 共同约束）。

    ``evaluable`` 传 ``bc.patterns.evaluate_patterns`` 返回的 ``evaluable`` 列表；
    传 ``None`` 表示调用方不掌握可评估面 → 退化为按 ``pattern_hits`` 二态判
    （不臆造 `all_unverifiable`）。**空列表与 None 语义不同**：空列表是「评估了，
    一个都不可判」，None 是「没评估过」。

    为什么不用「新增第七个 play_type」表达同一件事：那会把「零信号」包装成
    「一种战法」，让 §8.2 的分型 cohort 为它切出一个无意义胜率段（§6.9 纪律①
    禁自造初值）。本字段把该维度显式并列，既有 cohort 切段不受影响。
    """
    if evaluable is not None and not evaluable:
        return PATTERN_STATE_ALL_UNVERIFIABLE
    return PATTERN_STATE_HIT if set(pattern_hits) else PATTERN_STATE_NONE


def final_score(
    p: BcParams,
    *,
    env_coeff: float,
    recog_score: float,
    bonus_score: float,
    pattern_score: float,
) -> float:
    """§6.7 总分：``env_coeff × (w1·辨识度 + w2·副属性 + w3·形态)``。

    任一输入非有限 → 抛 ``ValueError``（不静默出分；调用方须先保证可算）。
    """
    vals = (env_coeff, recog_score, bonus_score, pattern_score)
    if any(not math.isfinite(float(v)) for v in vals):
        raise ValueError(f"final_score 输入非有限: {vals!r}")
    inner = p.score_w1 * recog_score + p.score_w2 * bonus_score + p.score_w3 * pattern_score
    return round(float(env_coeff) * inner, 6)


def resolve_track(
    p: BcParams,
    *,
    theme_first_day: bool | None,
    one_word: bool,
    gain_pct: float | None,
    stage: str,
    recog_score: float,
    recog_median: float | None,
    limit_up: bool | None = None,
) -> tuple[str, str]:
    """两轨判定 → ``(track, reason)``（§6.3）。

    - 题材首日**不可判**（``None``，C-03）：当日涨停票（``limit_up=True``）→
      ``theme_unverifiable``（不准入、待复核）；非涨停形态票不受题材首日规则约束 → 轨 1。
      ``None`` 时调用方必须声明 ``limit_up``，否则抛错（不把不可判静默当作非首日）；
    - 非题材首日 → 轨 1（无标记）；
    - 题材首日 + （一字 或 涨幅 > ``track2_first_day_gain_pct``）→ ``unbuyable``
      （轨 1 默认不买，全典 §5.4「好票买不到，买到就是面」）；
    - 题材首日 + 涨幅**不可证实**（缺读数/非有限/前一根非紧邻交易日）→ ``unbuyable``：
      BC-V2-07 起只有可证实未触上限才开放观察轨（缺读数 ≠ 未触上限）；
    - 题材首日 + 非一字 + 辨识度达标（高于当日候选**中位数**）+ 非退潮档 →
      轨 2 观察（``reason=track2_observe``，仓位系数 ×0.5、confidence=low）；
    - 题材首日 + 非一字 + 辨识度不达标 → 轨 1 但 ``unbuyable``（不够格观察）。
    """
    if theme_first_day is None:
        if limit_up is None:
            raise ValueError("题材首日不可判时必须声明是否当日涨停票")
        return (TRACK_MAIN, REASON_THEME_UNVERIFIABLE) if limit_up else (TRACK_MAIN, "")
    if not theme_first_day:
        return TRACK_MAIN, ""
    verified_gain = float(gain_pct) if gain_pct is not None and math.isfinite(gain_pct) else None
    high_gain = verified_gain is not None and (verified_gain * 100.0 > p.track2_first_day_gain_pct)
    if one_word or high_gain:
        return TRACK_MAIN, REASON_UNBUYABLE
    if stage == STAGE_RECEDE:
        return TRACK_MAIN, REASON_RECEDE
    if verified_gain is None:
        return TRACK_MAIN, REASON_UNBUYABLE
    if recog_median is not None and recog_score > recog_median:
        return TRACK_OBSERVE, REASON_OBSERVE
    return TRACK_MAIN, REASON_UNBUYABLE


#: 轨 1 默认（满档）置信度 / 仓位系数 —— SPEC §6.3 只对轨 2 规定降档契约，
#: 轨 1 即基准档，此处是该基准的唯一落点（禁散落到装配层硬编码）。
CONFIDENCE_MAIN = "normal"
POSITION_COEFF_MAIN = 1.0


def sizing_for_track(p: BcParams, track: str) -> tuple[str, float]:
    """轨 → ``(confidence, position_coeff)``（§6.3：轨 2 观察档 = low / ×0.5）。

    这两个读数是**下游仓位契约**（研究域至仿真域，禁接生产仓位路径）：落在日文件
    ``entries[].final`` 上，使「观察轨仓位减半」可被盘前清单/仿真路径机械判读，
    而不是只存在于 SPEC 文本与参数表里。轨 1 → ``(normal, 1.0)``。
    """
    if str(track) == TRACK_OBSERVE:
        return str(p.track2_confidence), round(float(p.track2_position_coeff), 6)
    return CONFIDENCE_MAIN, POSITION_COEFF_MAIN


def select_core(entries: Sequence[dict[str, Any]], p: BcParams) -> tuple[list[str], dict[str, Any]]:
    """核心池挑选（§6.7 核心池 3~8 只，镜像 st 组合口径）。

    只从 ``final.admitted=True`` 的条目里按 ``final_score`` 降序取至多
    ``core_max`` 只；不足 ``core_min`` 时**如实留痕** ``shortfall``（不凑数、
    不放宽准入）。同分按代码升序稳定排序（幂等：同日重跑同结果）。
    """
    scored: list[tuple[float, str, dict[str, Any]]] = []
    for e in entries:
        if not (e.get("final") or {}).get("admitted"):
            continue
        score = _score_of(e)
        if score is None:
            continue
        scored.append((score, str(e.get("code") or ""), e))
    # 同分按代码升序稳定排序（幂等：同日重跑同结果）
    scored.sort(key=lambda item: (-item[0], item[1]))
    admitted = [item[2] for item in scored]
    picked = [str(e["code"]) for e in admitted[: int(p.core_max)]]
    shortfall = max(0, int(p.core_min) - len(picked))
    return picked, {
        "admitted_n": len(admitted),
        "picked_n": len(picked),
        "shortfall": shortfall,
        "note": (
            f"核心池 {len(picked)} 只 (目标 {p.core_min}~{p.core_max}); "
            "不足下限属样本事实，不凑数 (影子期如实留痕)"
            if shortfall
            else f"核心池 {len(picked)} 只 (目标 {p.core_min}~{p.core_max})"
        ),
    }


def _score_of(entry: dict[str, Any]) -> float | None:
    value = (entry.get("final") or {}).get("score")
    if isinstance(value, (int, float)) and math.isfinite(float(value)):
        return float(value)
    return None


__all__ = [
    "CONFIDENCE_MAIN",
    "NON_ADMIT_REASONS",
    "PATTERN_STATE_ALL_UNVERIFIABLE",
    "PATTERN_STATE_HIT",
    "PATTERN_STATE_NONE",
    "PATTERN_STATES",
    "PLAY_LOW_SUCK",
    "PLAY_N_SHAPE",
    "PLAY_OPEN_BOARD",
    "PLAY_PRIORITY",
    "PLAY_PULLBACK",
    "PLAY_RUB_LINE",
    "PLAY_SIDEWAYS",
    "PLAY_TAIL_REVERSAL",
    "POSITION_COEFF_MAIN",
    "REASON_OBSERVE",
    "REASON_RECEDE",
    "REASON_THEME_UNVERIFIABLE",
    "REASON_UNBUYABLE",
    "TRACK_MAIN",
    "TRACK_OBSERVE",
    "classify_play_type",
    "final_score",
    "pattern_state_of",
    "resolve_track",
    "select_core",
    "sizing_for_track",
]
