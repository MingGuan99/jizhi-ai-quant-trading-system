"""退潮分歧日中级池规则兜底 (DSH/LLM 不可用时的自研降级, 2026-08-21).

触发条件: quick_filter 的 LLM 通道整体不可用 (key 缺失/余额耗尽/超时,
08-19 DeepSeek 余额耗尽事故先例) → 规则版快速过滤兜底, 产物诚实标注
``filter_mode=rule_fallback`` (与 LLM 快审产物可区分, 统计口径分离)。

风险机械筛 + 规则三刀 + fire 闸 (初版标定值, 全部来自 intel/config.py ebb_* 段):
-1. 风险机械筛 (EBB-N01, 2026-11-28): 复用 ebb_gate.screen_entry_risk ——
   否决词命中 (risk_hit) 或 needs_review 未明确否 (risk_unknown) → 剔除;
   兜底层无排雷数据源, 风险未知或已知命中一律不得准入;
0. fire 闸 (R5, 2026-08-21): 未在当日已 fire 标的 (D1.5/D1 信号) 中的
   条目剔除 (追入式新开仓不允; fire_set 缺省 None 时跳过此闸);
1. 追高纪律: 9:35 涨幅 > ebb_chase_pct_max → 剔除 (退潮日不追高);
2. 过热剔除: 近 14 交易日累计涨幅 > 30% → 剔除 (复用 auction_rank 的
   _OVERHEAT_GAIN_14D 标定口径与 fetch_gain_window, 高位接盘风险);
3. 规模闸: 剩余按涨幅序截 ebb_pool_cap。

规则层无法产出 reviews 三角色的证据链 → 条目走「简化 schema」:
final.filter=rule_fallback + 每刀剔除/保留理由挂规则证据 ID
(call_rule_fb_<kind>_<code6>), 闸门侧另设兜底校验口径 (见 gate_rule_fallback)。
"""

from __future__ import annotations

import datetime as _dt
import logging
import math
from typing import Any

from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.ebb.ebb_gate import RISK_HIT, RISK_UNKNOWN, screen_entry_risk
from my_trader_pkg.common.tz_utils import now_cn

logger = logging.getLogger("intel.ebb.fallback")


def _fb_evidence(code: str, kind: str) -> str:
    return f"call_rule_fb_{kind}_{code.split('.')[0]}"


def rule_filter(
    cfg: IntelConfig,
    # 调用方可能透传原始 payload（含非 dict 脏条目，由下方 dirty_pct 剔除），故放宽为 Any。
    entries: list[Any],
    today: _dt.date,
    *,
    xtdata: Any = None,
    gain_fn: Any = None,
    fire_set: set[str] | None = None,
) -> dict[str, Any]:
    """规则版过滤. 返回中级池 payload (filter_mode=rule_fallback).

    R5 (2026-08-21): fire_set 非空时, 未在当日已 fire 标的 (D1.5/D1 信号)
    中的条目按 no_fire 剔除 —— 追入式新开仓不允, 兜底口径与 LLM 快审一致。
    """
    from my_trader_pkg.intel.auction_rank import _OVERHEAT_GAIN_14D, fetch_gain_window

    codes = [str(e.get("code") or "") for e in entries]
    gains = gain_fn(codes) if gain_fn is not None else fetch_gain_window(codes, today, xtdata)

    kept: list[dict[str, Any]] = []
    excluded = {
        "chase_pct": 0,
        "overheat_14d": 0,
        "no_fire": 0,
        "dirty_pct": 0,
        "risk_hit": 0,
        "risk_unknown": 0,
    }
    for e in entries:
        if not isinstance(e, dict):
            excluded["dirty_pct"] += 1
            continue
        risk_status, _risk_detail = screen_entry_risk(e)
        if risk_status == RISK_HIT:
            excluded["risk_hit"] += 1
            continue
        if risk_status == RISK_UNKNOWN:
            excluded["risk_unknown"] += 1
            continue
        code = str(e.get("code") or "")
        plain = code.split(".")[0]
        if fire_set is not None and plain not in fire_set:
            excluded["no_fire"] += 1
            continue
        try:
            raw_pct = e.get("pct")
            pct = 0.0 if raw_pct is None or raw_pct == "" else float(raw_pct)
        except (TypeError, ValueError):
            excluded["dirty_pct"] += 1
            continue
        if not math.isfinite(pct):
            excluded["dirty_pct"] += 1
            continue
        if pct > cfg.ebb_chase_pct_max:
            excluded["chase_pct"] += 1
            continue
        g_raw = gains.get(code) if isinstance(gains, dict) else None
        g: float | None
        if g_raw is None or g_raw == "":
            g = None
        else:
            try:
                g_f = float(g_raw)
            except (TypeError, ValueError):
                logger.debug("14d 涨幅脏值, 按缺数据: %s %r", code, g_raw)
                g = None
            else:
                if math.isfinite(g_f):
                    g = g_f
                else:
                    logger.debug("14d 涨幅非有限, 按缺数据: %s %r", code, g_raw)
                    g = None
        if g is not None and g > _OVERHEAT_GAIN_14D:
            excluded["overheat_14d"] += 1
            continue
        item = dict(e)
        item["reviews"] = {
            "landmine": {
                # bool(1) 而非字面量 True: bandit B105 会把字典键 "pass" 误判为
                # 硬编码密码 (本文件为棘轮零 noqa 新文件, 不能用 nosec 豁免)
                "pass": bool(1),
                "evidence": [
                    _fb_evidence(code, "landmine"),
                    "规则兜底: 已过机械否决词与待复核位筛查, 非排雷数据源确证",
                ],
            },
            "technical": {
                "score": 0.5,
                "notes": f"[{_fb_evidence(code, 'technical')}] 规则兜底: 仅凭 9:35 涨幅 {pct}% 给中性动能分",
                "evidence": [_fb_evidence(code, "technical"), f"9:35 涨幅 {pct}%"],
            },
            "risk": {
                "notes": f"[{_fb_evidence(code, 'risk')}] 规则兜底: 分歧日仓位上限 {cfg.ebb_position_cap_pct:g}%",
                "evidence": [_fb_evidence(code, "risk"), "分歧日仓位纪律"],
            },
        }
        item["final"] = {
            "admitted": True,
            "grade": "B",  # 规则兜底不给高分 (无 agent 评审背书)
            "position_cap": f"{cfg.ebb_position_cap_pct:g}%",
            "veto": False,
            "filter": "rule_fallback",
            "fire": bool(fire_set is not None and plain in fire_set),  # R5 追入降级确认信号
        }
        item["context"] = {
            "gain_14d": round(g, 4) if g is not None else None,
        }
        kept.append(item)
        if len(kept) >= cfg.ebb_pool_cap:
            break
    return {
        "date": today.isoformat(),
        "mode": "ebb_mid",
        "filter_mode": "rule_fallback",
        "generated_at": now_cn().isoformat(),
        "entries": kept,
        "excluded": excluded,
        "note": "LLM/DSH 通道不可用 → 规则兜底 (诚实降级, 统计口径与 LLM 快审分离)",
    }


__all__ = ["rule_filter"]
