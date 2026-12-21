"""退潮分歧日中级池纪律闸门 (仿 P3 mid_pool_gate, 最终防线不进依赖).

三道机械检查 (口径与 dsh/intel_review/workflow.md 纪律接线同构, 维度
裁剪为分歧日快速过滤的三角色):

1. **schema 形状校验**: reviews{landmine,technical,risk} 与 final 必需字段;
2. **「结论必须挂证据 ID」**: 每个 reviews 维度须带 evidence 列表且
   evidence[0] 匹配工具调用 ID 形态 (复用 mid_pool_gate.TOOL_ID_RE;
   极简快审的规则层证据 ID 命名 call_rule_ebb_<dim>_<code6>);
3. **A6 风控否决优先**: final.veto=true 或 landmine pass=false → 拒收;
4. **条目自带风险机械筛** (EBB-N01, 2026-11-28): 候选 reason_summary /
   延续主题命中风险硬闸共用否决词 → 否决; needs_review 非明确否 → 风险未知,
   needs_review。证据 ID 正则只验形状, 形状合法的证据不能当风险确证。

处置 (保守失败, 不猜不修): 任一检查不过 → needs_review, admitted 强制
False。消费方: quick_filter 落盘前先过闸; launcher 只消费 admitted 条目。
CLI: ``python -m my_trader_pkg.intel.ebb.ebb_gate [--date YYYYMMDD]``。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
from pathlib import Path
from typing import Any

from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.call_auction_agent_filter import _VETO_KEYWORDS
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.mid_pool_gate import (
    CODE_RE,
    GRADES,
    POS_CAP_RE,
    TOOL_ID_RE,
    resolve_veto,
)

logger = logging.getLogger("intel.ebb.ebb_gate")

# 分歧日快速过滤三角色: landmine 有否决位; technical/risk 只验证据链
# (risk 的否决语义在 final.veto, 与 mid_pool_gate 的 A6 口径一致)。
REVIEW_DIMS = ("landmine", "technical", "risk")
_VETO_DIMS = ("landmine",)


RISK_CLEAR = "clear"
RISK_HIT = "hit"
RISK_UNKNOWN = "unknown"


def _has_tool_id(text: str) -> bool:
    return bool(TOOL_ID_RE.search(str(text)))


def screen_entry_risk(entry: dict[str, Any]) -> tuple[str, str]:
    """条目自带风险的机械筛 (EBB-N01). 返回 (状态, 命中说明).

    - 已知命中: reason_summary 或 continuation.pool_theme 含风险硬闸共用否决词
      (与集合竞价/动量确认规则降级同一词集) → ``RISK_HIT``;
    - 风险未知: needs_review 不是明确的否 (缺省/None/False/整数 0) → ``RISK_UNKNOWN``;
    - 其余 → ``RISK_CLEAR`` (只表示机械筛未命中, 不是排雷数据源确证)。
    已知命中优先于未知, 两者都不得准入。
    """
    texts: list[Any] = [entry.get("reason_summary")]
    cont = entry.get("continuation")
    if isinstance(cont, dict):
        texts.append(cont.get("pool_theme"))
    blob = " ".join(str(t) for t in texts if t is not None)
    hit = next((k for k in _VETO_KEYWORDS if k in blob), "")
    if hit:
        return RISK_HIT, hit
    nr = entry.get("needs_review")
    if not (nr is None or nr is False or (type(nr) is int and nr == 0)):
        return RISK_UNKNOWN, f"needs_review={nr!r}"
    return RISK_CLEAR, ""


def validate_entry(entry: dict[str, Any]) -> tuple[bool, bool, list[str]]:
    """校验单条目. 返回 (admitted, needs_review, violations)."""
    violations: list[str] = []
    code = str(entry.get("code") or "")
    if not CODE_RE.match(code):
        violations.append(f"code 格式非法: {code!r} (须 XXXXXX.SH/SZ/BJ)")

    reviews = entry.get("reviews")
    if not isinstance(reviews, dict):
        violations.append("reviews 缺失或非对象")
        return False, True, violations

    for dim in REVIEW_DIMS:
        d = reviews.get(dim)
        if not isinstance(d, dict):
            violations.append(f"reviews.{dim} 缺失")
            continue
        if dim in _VETO_DIMS and not isinstance(d.get("pass"), bool):
            violations.append(f"reviews.{dim}.pass 非布尔")
        ev = d.get("evidence")
        if not isinstance(ev, list) or not ev:
            violations.append(f"reviews.{dim}.evidence 缺失 (结论须挂证据 ID)")
        elif not _has_tool_id(str(ev[0])):
            violations.append(f"reviews.{dim}.evidence[0] 无证据 ID: {ev[0]!r}")
        if dim == "landmine" and d.get("pass") is False:
            flags = d.get("flags")
            if not isinstance(flags, list) or not flags:
                violations.append("reviews.landmine pass=false 但 flags 为空 (否决须带证据)")
            else:
                for f in flags:
                    if not _has_tool_id(str(f)):
                        violations.append(f"reviews.landmine flag 无证据 ID: {f!r}")

    final = entry.get("final")
    if not isinstance(final, dict):
        violations.append("final 缺失")
        return False, True, violations
    grade = final.get("grade")
    if grade not in GRADES:
        violations.append(f"final.grade 非法: {grade!r} (须 S/A/B/C)")
    pos_cap = str(final.get("position_cap") or "")
    if not POS_CAP_RE.match(pos_cap):
        violations.append(f"final.position_cap 非法: {pos_cap!r} (须如 5% / 3.5%)")

    # landmine 维度可能是脏载荷 (None/列表, 上方已记 violations) —— 否决位
    # 读取须守卫, 否则最终防线在脏数据上 AttributeError 炸链而非保守拒收
    _lm = reviews.get("landmine")
    # ARC-05 (2026-11-29): final.veto 三态解析与 mid 闸共用唯一权威
    # mid_pool_gate.resolve_veto —— 不可解析 = 风险未知转 needs_review,
    # 不得用 bool(...) 读成明确否决 (旧实现丢失待复核状态)。
    raw_veto = final.get("veto")
    veto_flag, veto_violation = resolve_veto(raw_veto)
    if veto_violation is not None:
        violations.append(veto_violation)
        logger.warning("ebb 闸门 %s final.veto 不可解析 %r ⇒ needs_review", code, raw_veto)
    vetoed = veto_flag or (isinstance(_lm, dict) and _lm.get("pass") is False)
    # EBB-N01: 条目自带风险独立于评审自述 —— 自造/形状合法的证据 ID 不能盖过
    risk_status, risk_detail = screen_entry_risk(entry)
    if risk_status == RISK_HIT:
        vetoed = True
        violations.append(f"条目风险否决词命中: {risk_detail}")
    elif risk_status == RISK_UNKNOWN:
        violations.append(f"条目风险未知 ({risk_detail}), 须复核")
    needs_review = not vetoed and (bool(violations) or bool(final.get("needs_review")))
    # admitted 只认布尔 True: 字符串 "false" 的 bool() 为 True, 最终防线会误放行
    admitted = final.get("admitted") is True and not vetoed and not needs_review
    if final.get("admitted") and not admitted:
        reasons = []
        if vetoed:
            reasons.append("否决位命中")
        if needs_review and not violations:
            reasons.append("needs_review=true")
        if violations:
            reasons.append("校验不过")
        violations.append(f"admitted=true 但被强制 False ({'、'.join(reasons)})")
    return admitted, needs_review, violations


def validate_mid_pool(payload: dict[str, Any]) -> dict[str, Any]:
    """校验整份中级池 JSON. 返回闸门报告."""
    entries = payload.get("entries")
    if not isinstance(entries, list):
        return {
            "ok": False,
            "date": payload.get("date"),
            "entries_n": 0,
            "admitted_n": 0,
            "gated_n": 0,
            "violations": ["entries 缺失或非列表"],
            "entries": [],
        }
    out: list[dict[str, Any]] = []
    gated = 0
    for item in entries:
        if not isinstance(item, dict):
            gated += 1
            out.append(
                {
                    "code": None,
                    "admitted": False,
                    "needs_review": True,
                    "violations": ["条目非对象"],
                }
            )
            continue
        admitted, needs_review, violations = validate_entry(item)
        if needs_review or not admitted:
            gated += 1
        out.append(
            {
                "code": item.get("code"),
                "admitted": admitted,
                "needs_review": needs_review,
                "violations": violations,
            }
        )
    return {
        "ok": gated == 0,
        "date": payload.get("date"),
        "entries_n": len(entries),
        "admitted_n": sum(1 for e in out if e["admitted"]),
        "gated_n": gated,
        "entries": out,
    }


def write_gate_report(
    cfg: IntelConfig, today: _dt.date, report: dict[str, Any], *, stamp: str = ""
) -> Path:
    """原子落盘闸门报告（**唯一落盘点**）—— R3-29 清账（2026-09-17）。

    命名与 `mid_pool_{YYYYMMDD}{stamp}.json` 一一对应（`mid_pool_` → `gate_report_`）。
    `report["path"]` 沿用既有口径：记**源 mid_pool 文件名**（不是本报告文件名），
    `reconcile` / `compare` 依赖该字段。

    为什么要有这个函数：`gate_ebb_mid_pool`（从盘上读 payload 过闸）与
    `quick_filter.run_quick_filter`（**落盘前**以内存 payload 过闸并回写）是两条
    产生同一份报告的路径，命名/原子写/`path` 口径必须完全一致，否则两条路会
    各写一份不同形状的文件。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    mid_name = f"mid_pool_{today.strftime('%Y%m%d')}{stamp}.json"
    report["path"] = mid_name
    out_path = cfg.ebb_dir / mid_name.replace("mid_pool_", "gate_report_", 1)
    # R2-B8 (B8-1): 原子写
    atomic_write_json(out_path, report)
    return out_path


def gate_ebb_mid_pool(
    cfg: IntelConfig, today: _dt.date, *, stamp: str = ""
) -> dict[str, Any] | None | Unknown:
    """读当日 ebb 中级池 → 过闸 → 落 gate_report. 文件缺失返 ``None``.

    exec-20260926 三态收敛: ``path.exists()`` 前置守承载「确定缺失」；except 是纯
    「读值未知」→ ``Unknown``。调用方对两种情况都按「无闸门报告」保守处理，
    行为不变（``admitted_codes`` 返空、``main`` rc=1）。

    stamp 非空时读写带分钟后缀的文件 (逐分钟滚动编排)。
    """
    path = cfg.ebb_dir / f"mid_pool_{today.strftime('%Y%m%d')}{stamp}.json"
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("ebb 中级池读取失败 (读值未知) %s: %s", path, exc)
        return Unknown("ebb mid_pool unreadable")
    report = validate_mid_pool(payload)
    write_gate_report(cfg, today, report, stamp=stamp)
    return report


def admitted_codes_from_report(report: dict[str, Any]) -> list[str]:
    """提取已通过中级池纪律闸的标的代码。"""
    return [str(e["code"]) for e in report["entries"] if e["admitted"] and e["code"]]


def admitted_codes(cfg: IntelConfig, today: _dt.date, *, stamp: str = "") -> list[str]:
    """当日 admitted 标的代码列表 (launcher 消费入口; 无文件/全被闸 → [])."""
    report = gate_ebb_mid_pool(cfg, today, stamp=stamp)
    if report is None or is_unknown(report):
        return []
    return admitted_codes_from_report(report)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮分歧日中级池纪律闸门")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--data-dir", default="", help="覆盖数据目录")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    cfg = IntelConfig(data_dir=Path(args.data_dir)) if args.data_dir else IntelConfig.from_env()
    report = gate_ebb_mid_pool(cfg, today)
    if report is None or is_unknown(report):
        print(
            json.dumps(
                {"ok": False, "note": "mid_pool 不存在"}, ensure_ascii=False, allow_nan=False
            )
        )
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    return 0 if report["gated_n"] == 0 else 1


__all__ = [
    "REVIEW_DIMS",
    "admitted_codes",
    "admitted_codes_from_report",
    "gate_ebb_mid_pool",
    "screen_entry_risk",
    "validate_entry",
    "validate_mid_pool",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
