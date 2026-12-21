"""ms 组合约束引擎 (SPEC 20260909 §9.1, 2026-09-10 补缺; 2026-09-12 风格结构读数).

§9.1 组合约束 (v1 初值, 全部标定域):
- 持股 3~8 只 (龙头战法集中持仓; 规模不足不硬凑, 宁缺毋滥 —— 下限是组合
  构建目标, 审批闸只拦上限, 防止批准第一只即被「未达 3 只」误拒);
- 单票上限: 连板型 ≤10% / 趋势型 ≤15% (config ms_board/trend_single_cap_pct);
  单题材 ≤40% (ms_sector_cap_pct); event_pulse 合计 ≤20% (ms_event_theme_cap_pct,
  2026-09-10 补缺: 失败重合度纪律同 mt 事件主线上限);
- 单笔风险双口径 (§9.1 v1.2 修正):
  - 常态止损口径 (绩效归因基准): 连板型 5%×10% = 0.5% 账户 / 趋势型
    7%×15% = 1.05% 账户; event_pulse 单票 ≤1.5% 账户由「15% 单票帽 × 7%
    止损 = 1.05%」自动满足 (无需额外闸);
  - 尾险口径 (仓位上限真实约束, 悲观 D=-15%): 连板型 10%×15% = 1.5%
    账户/票, 组合连板型尾险合计 ≤5% (满配 ≤3 只); 趋势型 15%×15% =
    2.25% 账户/票, 合计 ≤6.75% (≤3 只满配) —— 尾险预算超限先降连板型
    (event_pulse 无独立尾险预算, 由 20% 合计帽约束);
- 总仓位 = 情绪环境闸系数 (ms_env_coeff_*, 可空仓);
- 风格结构 (§9.1 原文: 「发酵期趋势型 60% + 连板型 40% 参考；试错期只允许
  趋势型底仓」): 「参考」= **非硬闸** —— 本模块只出读数 (``style_mix_readout``)，
  审批 pass/fail 全在 ``portfolio_constraint_check``；试错期「只允许趋势型底仓」
  按 §6.4 表「冰点/试错」行（**连板型核心仓禁止 / 趋势型底仓可 / 连板型仅 watch
  试错标记**）机械落地（2026-09-13 裁决）—— 只拦核心池连板型，拒绝码
  ``trial_only_trend``；读数缺失/空按 §6.4「fail-closed 按冰点档」拒
  ``trial_only_trend_reading_missing``（**独立码**，与真冰点可区分供审计归因）。

本模块纯函数 (无 IO): 审批批 (cli.cmd_approve) 消费; 组合构建周批可复用。
"""

from __future__ import annotations

import math
from typing import Any

from my_trader_pkg.intel.ms.sentiment_gate import ENV_CONFIRM, ENV_FERMENT, ENV_ICE

# 悲观情景尾险系数 (§9.1 v1.2: 连板 D=-15% 跌停卖不出 / 趋势 D=-15% 短窗止损,
# 双口径同一悲观基准; 标定域)
_TAIL_RISK_PCT = 0.15

# §9.1 风格结构参考值 (SPEC 原文「发酵期趋势型 60% + 连板型 40% 参考」)。
# **参考非硬闸**: 只作读数, 不参与任何准入判定; 试错期硬闸的落点是
# ``portfolio_constraint_check`` (见模块头), 不在读数里实施。
STYLE_TREND_TARGET_PCT = 60.0
STYLE_BOARD_TARGET_PCT = 40.0

# 发酵期 = 环境档 {启动发酵, 发酵确认} (§6.4 表「启动/发酵」「发酵确认」两行);
# 试错期 = 环境档「冰点」(§6.4 表「冰点/试错」行: 只允许趋势型底仓, 连板型核心仓
# 禁止 —— 环境档常量唯一权威 = ``sentiment_gate``, 本模块不另立档位字面量)。
_STYLE_FERMENT_STAGES = (ENV_FERMENT, ENV_CONFIRM)
_STYLE_TRIAL_STAGE = ENV_ICE


def tail_risk_pct(cap_pct: float) -> float:
    """单票尾险占账户 = 仓位 (%) × 15% (悲观缺口, §9.1 v1.2 尾险口径)."""
    if cap_pct is None or cap_pct <= 0:
        return 0.0
    return round(float(cap_pct) * _TAIL_RISK_PCT, 4)


def tail_risk_budget_cap(cfg: Any, path_type: str) -> float:
    """组合内某路径尾险合计预算 (账户 %): 连板型 ≤5% / 趋势型 ≤6.75%
    (config ms_board/trend_tail_risk_cap_pct; §9.1 满配 3 只口径)."""
    if path_type == "board_leader":
        return float(cfg.ms_board_tail_risk_cap_pct)
    return float(cfg.ms_trend_tail_risk_cap_pct)


def portfolio_constraint_check(
    cfg: Any,
    core_entries: list[dict[str, Any]],
    *,
    code: str,
    path_type: str,
    position_cap: float,
    env_coeff: float,
    theme_id: str = "",
    env_stage: str | None = None,
) -> tuple[bool, str]:
    """核心池新增审批组合约束 (§9.1, 2026-09-10 补缺).

    ``core_entries`` = 现有核心池条目 (active_only, 不含待批新票);
    ``position_cap`` = 新票仓位上限 (%) = 单票基础帽 × 情绪闸系数;
    ``theme_id`` = 新票主题 (单题材帽比对用); ``env_stage`` = 当日情绪环境档
    (§6.4, 缺失/空 = 读数不可得).
    校验: 持股数量 ≤8 (§9.1 上限; 3 只是组合构建目标非准入闸, 宁缺毋滥) /
    总仓位 ≤ 情绪闸系数 / 单题材 ≤40% / event_pulse 合计 ≤20% /
    尾险双口径预算 (连板型合计 ≤5% / 趋势型合计 ≤6.75%, 超限先降连板型 ——
    由审批批报原因, 本函数只判预算) / **试错期风格硬闸** (§6.4 表「冰点/试错」
    行, 2026-09-13 裁决落地 —— 见下方纪律).
    返回 (ok, reason); 全部通过 → (True, "ok").

    **试错期风格硬闸纪律 (2026-09-13)**:
    - 作用域 = 仅 ``path_type == "board_leader"``: §6.4 同格明示「趋势型底仓可，
      连板型仅 watch 试错标记」→ 趋势型 (底仓) 与 event_pulse (独立 ≤20% 单列帽 +
      人工双签) 不受本闸影响; watch 层**不经本函数** (调用点只在 core 分支),
      「连板型仅 watch 试错标记」通道保持开放;
    - 真读数冰点 (``ENV_ICE``) → 拒 ``trial_only_trend``; 读数缺失/空 (None / "")
      → §6.4「读数缺失/过期 fail-closed 按『冰点』档」拒
      ``trial_only_trend_reading_missing`` (**独立码**: 「读数不可得」与「真冰点」
      是两种审计事实, 合并成一条即无法归因 —— 恒不留放行兜底);
    - 退潮档 (``ENV_RECEDE``) 不在此重复实现: ``env_coeff=0`` 已由 ``env_zero``
      拦死 (调用点另有 ``zero_position_cap`` 兜底);
    - 本闸排在既有约束之后 (先报核心满/总仓/题材/尾险预算等既有码, 归因不变)。
    """
    if len(core_entries) + 1 > int(cfg.ms_core_max):
        return False, "core_full"
    if position_cap is None or position_cap <= 0:
        return False, "invalid_position_cap"
    if env_coeff is None or env_coeff <= 0:
        return False, "env_zero"
    total = position_cap
    theme = position_cap
    event_total = position_cap if path_type == "event_pulse" else 0.0
    board_tail = 0.0
    trend_tail = 0.0
    for e in core_entries:
        payload = e.get("payload") or {}
        cap_text = payload.get("position_cap")
        if not isinstance(cap_text, str) or not cap_text.endswith("%"):
            return False, "existing_core_cap_unknown"
        try:
            weight = float(cap_text[:-1])
        except ValueError:
            return False, "existing_core_cap_unknown"
        if not (0 < weight <= 100):
            return False, "existing_core_cap_invalid"
        total += weight
        if theme_id and payload.get("theme_id") == theme_id:
            theme += weight
        epath = str(e.get("path_type") or "")
        if epath == "board_leader":
            board_tail += tail_risk_pct(weight)
        elif epath == "event_pulse":
            event_total += weight
        else:
            trend_tail += tail_risk_pct(weight)
    if total > env_coeff * 100.0:
        return False, "portfolio_cap"
    if theme > float(cfg.ms_sector_cap_pct) * env_coeff:
        return False, "theme_cap"
    if event_total > float(cfg.ms_event_theme_cap_pct):
        return False, "event_theme_cap"
    if path_type == "board_leader":
        board_tail += tail_risk_pct(position_cap)
    elif path_type == "trend_surge":
        trend_tail += tail_risk_pct(position_cap)
    if board_tail > float(cfg.ms_board_tail_risk_cap_pct):
        return False, "board_tail_risk_budget"
    if trend_tail > float(cfg.ms_trend_tail_risk_cap_pct):
        return False, "trend_tail_risk_budget"
    if path_type == "board_leader":
        stage = str(env_stage or "").strip()
        if not stage:
            return False, "trial_only_trend_reading_missing"
        if stage == _STYLE_TRIAL_STAGE:
            return False, "trial_only_trend"
    return True, "ok"


def _entry_cap_pct(entry: dict[str, Any]) -> float | None:
    """存量条目的仓位帽读数 (%), 口径与 ``portfolio_constraint_check`` 逐字同源.

    ``payload.position_cap`` 文本 ``"<num>%"``; 不可解析 / 越界 → None ——
    调用方计数留痕, **不得**当 0 静默混入风格结构分母 (审计: 静默 0 会把缺失
    条目的仓位从分母挤掉, 使占比虚高).
    """
    payload = entry.get("payload") or {}
    cap_text = payload.get("position_cap")
    if not isinstance(cap_text, str) or not cap_text.endswith("%"):
        return None
    try:
        weight = float(cap_text[:-1])
    except ValueError:
        return None
    if not math.isfinite(weight) or not (0 < weight <= 100):
        return None
    return weight


def style_mix_readout(
    cfg: Any,
    core_entries: list[dict[str, Any]],
    *,
    path_type: str,
    position_cap: float,
    env_stage: str | None = None,
) -> dict[str, Any]:
    """风格结构读数 (§9.1「发酵期趋势型 60% + 连板型 40% 参考」, 2026-09-12 补缺).

    **只读不改判定**: 审批 pass/fail 全交 ``portfolio_constraint_check``; 本函数
    返回值仅供留痕与人读 (审批载荷 ``style_mix`` 段), 不参与任何 return 判定。

    口径 (与 ``portfolio_constraint_check`` 同一入参语义):
    - ``core_entries`` = 现有核心池条目 (**不含**待批新票); ``path_type`` /
      ``position_cap`` = 待批新票的路径与仓位帽 (%); 读数 = 现有 + 待批
      (**审批后视图**);
    - 分桶: ``board_leader`` → 连板; ``event_pulse`` → 事件 (**单列**, §9.1
      「event_pulse 合计 ≤20% 单列」, 既不进风格结构分子也不进分母); 其余
      (``trend_surge`` 与未判定 ``""``) → 趋势 —— 与 ``portfolio_constraint_check``
      的尾险分桶逐字一致;
    - 分母 = 趋势 + 连板仓位帽合计 (风格结构口径); 各条目 position_cap 均为审批期
      「单票帽 × 当日情绪系数」读数, 跨日系数不同**不归一** (诚实读数, 不假装跨期
      可比); 账户总仓位由 env 系数独立约束 (``portfolio_cap``);
    - ``board_pct`` + ``trend_pct`` 恒 = 100.00 (趋势取补数, 防两次独立四舍五入
      出现 99.99/100.01); ``deviation_pp`` = 趋势读数 − 目标 (正 = 趋势超配);
    - ``target_trend_pct`` / ``deviation_pp``: **仅发酵期有目标** (60/40); 其余
      环境档 (试错/退潮/高潮/未读数) 如实置 None, 并在 ``note`` 标注「无目标，
      参考值仅发酵期有效」; 试错期另标注 SPEC 硬性语义已实施 (落点 =
      ``portfolio_constraint_check``, 本读数仍只读留痕、不改判定);
    - 仓位帽不可解析的存量条目与不可用的待批票帽**不计入**分母 (``invalid_cap_n``
      计数 + ``note`` 留痕)。
    - ``cfg`` 与 ``portfolio_constraint_check`` 同签名 (同一消费点调用); 当前目标值
      为 SPEC §9.1 常量, 若日后走 §10.3 参数生命周期收进 config, 读取点即此处。
    """
    board = 0.0
    trend = 0.0
    event = 0.0
    invalid_n = 0
    counted_n = 0
    for entry in core_entries:
        weight = _entry_cap_pct(entry)
        if weight is None:
            invalid_n += 1
            continue
        counted_n += 1
        epath = str(entry.get("path_type") or "")
        if epath == "board_leader":
            board += weight
        elif epath == "event_pulse":
            event += weight
        else:
            trend += weight
    pending: float | None = None
    if isinstance(position_cap, (int, float)) and not isinstance(position_cap, bool):
        value = float(position_cap)
        if math.isfinite(value) and value > 0:
            pending = value
    if pending is not None:
        counted_n += 1
        if path_type == "board_leader":
            board += pending
        elif path_type == "event_pulse":
            event += pending
        else:
            trend += pending

    structure = board + trend
    if structure > 0:
        board_pct = round(board / structure * 100.0, 2)
        trend_pct = round(100.0 - board_pct, 2)
    else:
        board_pct = 0.0
        trend_pct = 0.0
    all_cap = structure + event
    event_pct = round(event / all_cap * 100.0, 2) if all_cap > 0 else 0.0

    ferment = env_stage in _STYLE_FERMENT_STAGES
    target = STYLE_TREND_TARGET_PCT if ferment else None
    deviation = round(trend_pct - target, 2) if target is not None else None

    parts: list[str] = []
    if structure > 0:
        parts.append(
            f"趋势 {trend_pct:.2f}% / 连板 {board_pct:.2f}%"
            f"（分母 = 趋势+连板仓位帽合计 {structure:g}%）"
        )
    else:
        parts.append("风格结构读数不可得（趋势/连板仓位帽合计为 0）")
    if target is not None:
        parts.append(
            f"发酵期参考 趋势 {STYLE_TREND_TARGET_PCT:g}% / 连板 "
            f"{STYLE_BOARD_TARGET_PCT:g}%，当前偏离 {deviation:+.2f}pp"
            "（参考非硬闸，仅读数）"
        )
    else:
        parts.append(f"无目标，参考值仅发酵期有效（当前环境档 {env_stage or '未读数'}）")
    if env_stage == _STYLE_TRIAL_STAGE:
        parts.append(
            "SPEC 要求只允许趋势型底仓 —— 硬闸已实施（§6.4 核心仓禁用连板型；本读数仍为只读留痕）"
        )
    if event > 0:
        parts.append(
            f"event_pulse {event_pct:.2f}% 单列不计入风格结构（§9.1 event_pulse 合计帽独立）"
        )
    if invalid_n:
        parts.append(f"{invalid_n} 条存量条目仓位帽不可解析，未计入分母")
    if pending is None:
        parts.append(f"待批票仓位帽不可用（{position_cap!r}），未计入读数")

    return {
        "board_pct": board_pct,
        "trend_pct": trend_pct,
        "target_trend_pct": target,
        "board_target_pct": STYLE_BOARD_TARGET_PCT if ferment else None,
        "deviation_pp": deviation,
        "target_active": ferment,
        "env_stage": str(env_stage or ""),
        "structure_cap_pct": round(structure, 4),
        "event_pulse_pct": event_pct,
        "n_entries": counted_n,
        "invalid_cap_n": invalid_n,
        "note": "；".join(parts),
    }


__all__ = [
    "STYLE_BOARD_TARGET_PCT",
    "STYLE_TREND_TARGET_PCT",
    "portfolio_constraint_check",
    "style_mix_readout",
    "tail_risk_budget_cap",
    "tail_risk_pct",
]
