"""P3 纪律闸门 (施工 3.7, 最终防线不进依赖) — 中级池输出校验.

两道机械检查 (依据 dsh/intel_review/workflow.md §落盘 schema / §纪律接线):

1. **schema 形状校验**: 每个条目的 reviews/final 必需字段 (缺 → 整条拒收);
2. **「结论必须挂工具调用 ID」**: 每个 reviews 维度须带 evidence 列表,
   且 evidence[0] 必须匹配 mcp__/toolu_/call_ 形态的工具调用 ID
   (评审 skill 证据链格式: ``[tool_call_id] 工具名 参数摘要 → 结论``).

处置 (保守失败, 不猜不修):

- 任一检查不过 → 该标的整条降 needs_review, final.admitted 强制 False;
- A6 否决优先级最高: final.veto=true 或 purity/landmine pass=false
  → 不入中级池 (admitted 强制 False).

消费方: :mod:`intel.review_validate` 在算过滤增益前先过闸, 只统计
admitted && !needs_review 的条目。CLI: ``python -m my_trader_pkg.intel.mid_pool_gate``.

维度参数化 (2026-08-21 horizon 细分池复用): validate_entry/validate_mid_pool
接受 review_dims/veto_dims (默认 = 四维口径, 中/高级池行为不变);
horizon 细分池传 review_dims=("horizon",) + veto_dims=() 复用同套
schema+证据 ID 纪律。
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import re
from pathlib import Path
from typing import Any

from my_trader_pkg.intel.source_registry import business_day

logger = logging.getLogger("intel.mid_pool_gate")

# DSH 可见的工具调用 ID 三形态: mcp 工具 (mcp__mytrader__xxx) / 原生工具
# (toolu_xxx) / 通用调用 id (call_xxx). 评审 skill 要求结论行以 [id] 开头.
TOOL_ID_RE = re.compile(
    r"(mcp__[A-Za-z0-9_]+(?:__[A-Za-z0-9_]+)+|toolu_[A-Za-z0-9]{4,}|call_[A-Za-z0-9]{4,})"
)
CODE_RE = re.compile(r"^\d{6}\.(SH|SZ|BJ)$")
POS_CAP_RE = re.compile(r"^\d{1,2}(\.\d+)?%$")
GRADES = ("S", "A", "B", "C")
# 四评审维度 → 各自的 pass 载体 (purity/landmine 有 pass 位, technical/
# sentiment 无 → 无否决位, 只看证据链).
REVIEW_DIMS = ("purity", "landmine", "technical", "sentiment")
_VETO_DIMS = ("purity", "landmine")


def _has_tool_id(text: str) -> bool:
    return bool(TOOL_ID_RE.search(str(text)))


def validate_entry(
    entry: dict[str, Any],
    *,
    review_dims: tuple[str, ...] = REVIEW_DIMS,
    veto_dims: tuple[str, ...] = _VETO_DIMS,
) -> tuple[bool, bool, list[str]]:
    """校验单条目. 返回 (admitted, needs_review, violations).

    admitted 为闸门强制后的终值 (否决/拒收 → False).
    review_dims/veto_dims 默认四维口径; horizon 细分池传参数化维度.
    """
    violations: list[str] = []
    code = str(entry.get("code") or "")
    if not CODE_RE.match(code):
        violations.append(f"code 格式非法: {code!r} (须 XXXXXX.SH/SZ/BJ)")

    reviews = entry.get("reviews")
    if not isinstance(reviews, dict):
        violations.append("reviews 缺失或非对象")
        return False, True, violations

    for dim in review_dims:
        d = reviews.get(dim)
        if not isinstance(d, dict):
            violations.append(f"reviews.{dim} 缺失")
            continue
        if dim in veto_dims and not isinstance(d.get("pass"), bool):
            violations.append(f"reviews.{dim}.pass 非布尔")
        ev = d.get("evidence")
        if not isinstance(ev, list) or not ev:
            violations.append(f"reviews.{dim}.evidence 缺失 (结论须挂工具调用 ID)")
        elif not _has_tool_id(str(ev[0])):
            violations.append(f"reviews.{dim}.evidence[0] 无工具调用 ID: {ev[0]!r}")
        # 排雷否决的 flags 是负向结论, 每条也必须挂 ID.
        if dim == "landmine" and d.get("pass") is False:
            flags = d.get("flags")
            if not isinstance(flags, list) or not flags:
                violations.append("reviews.landmine pass=false 但 flags 为空 (否决须带证据)")
            else:
                for f in flags:
                    if not _has_tool_id(str(f)):
                        violations.append(f"reviews.landmine flag 无工具调用 ID: {f!r}")
        if dim == "technical" and not _has_tool_id(str(d.get("notes") or "")):
            violations.append("reviews.technical.notes 无工具调用 ID")

    final = entry.get("final")
    if not isinstance(final, dict):
        violations.append("final 缺失")
        return False, True, violations

    grade = final.get("grade")
    if grade not in GRADES:
        violations.append(f"final.grade 非法: {grade!r} (须 S/A/B/C)")
    pos_cap = str(final.get("position_cap") or "")
    if not POS_CAP_RE.match(pos_cap):
        violations.append(f"final.position_cap 非法: {pos_cap!r} (须如 6% / 3.5%)")

    raw_veto = final.get("veto")
    # BC-09 (2026-11-24 审计) / ARC-05 (2026-11-29): veto 缺省 (未给/null) 与
    # 给了却不可解析必须分开读 —— 前者 = 未否决, 后者 = 风险位未知, 记违例转
    # needs_review (不放行)。三态解析唯一权威 = resolve_veto, 与 ebb 闸共用。
    veto_flag, veto_violation = resolve_veto(raw_veto)
    if veto_violation is not None:
        violations.append(veto_violation)
        logger.warning("中池闸门 %s final.veto 不可解析 %r ⇒ needs_review", code, raw_veto)
    vetoed = veto_flag or any(
        # 维度值显式为 null 时 .get(dim, {}) 返回 None → .get 崩溃
        # (2026-08-28 深审产物 688175 purity=null 实证); null 已在上方
        # 循环记 "缺失" violation, 此处按无 pass=False 处理交 needs_review.
        (reviews.get(dim) or {}).get("pass") is False
        for dim in veto_dims
    )
    # A6 否决优先级最高: 否决 = 拒收 (已有结论), 不置 needs_review,
    # 即使同时存在 schema 校验不过 (否决不回炉重审).
    needs_review = not vetoed and (bool(violations) or bool(final.get("needs_review")))
    # needs_review 永不自动入池: 标了 review 的条目 admitted 强制 False.
    # A6 否决 (vetoed) = 拒收, 不置 needs_review (已有结论, 非待人工复核).
    admitted = (
        as_bool_strict(final.get("admitted"), default=False) and not vetoed and not needs_review
    )
    if as_bool_strict(final.get("admitted"), default=False) and not admitted:
        reasons = []
        if vetoed:
            reasons.append("否决位命中")
        if needs_review and not violations:
            reasons.append("needs_review=true")
        if violations:
            reasons.append("校验不过")
        violations.append(f"admitted=true 但被强制 False ({'、'.join(reasons)})")

    return admitted, needs_review, violations


def as_bool_tri(value: Any) -> bool | None:
    """LLM 布尔位三态解析（BC-N02）：明确真 / 明确假 / 未知（None）。

    只认 bool、int 与明确真假字面量；缺键、空串、词集外字符串（如「待复核」「不通过」）
    及其它类型一律返回 ``None``，由调用方按**未知**处理（风险位未知不得读成放行）。
    词集沿用既有契约，不扩充。
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return bool(value)
    if isinstance(value, str):
        s = value.strip().lower()
        if s in ("true", "1", "yes", "y", "是"):
            return True
        if s in ("false", "0", "no", "n", "否"):
            return False
    return None


def resolve_veto(raw_veto: Any) -> tuple[bool, str | None]:
    """``final.veto`` 三态解析（BC-09 / ARC-05 单一权威）。

    两条同合同纪律闸（:func:`mid_pool_gate.validate_entry` /
    :func:`intel.ebb.ebb_gate.validate_entry`）**必须**共用本函数，不得各自
    写 ``bool(...)`` 或各记一份违例文案。返回 ``(vetoed, violation)``：

    - 缺省（键缺失 / ``None``）= 明确未否决 → ``(False, None)``；
    - 明确真 / 明确假（:func:`as_bool_tri` 可解析）→ ``(parsed, None)``；
    - 给了却不可解析（词集外字符串、容器等）→ ``(False, <违例文案>)``：风险位
      未知，调用方记 ``violations`` 后条目落 ``needs_review``，既不按放行、也不
      按明确否决处理（``bool("待复核") is True`` 会把未知误读成确定拒收）。
    """
    if raw_veto is None:
        return False, None
    parsed = as_bool_tri(raw_veto)
    if parsed is None:
        return False, f"final.veto 不可解析: {raw_veto!r} (按 needs_review 处理, 不放行)"
    return parsed, None


def as_bool_strict(value: Any, *, default: bool) -> bool:
    """LLM 布尔位严格解析（审计 W1-D4-01，2026-09-15）。

    ``bool("false") is True`` —— 直接 ``bool(...)`` 会把模型的**否定**读成**通过**：
    字符串 ``"false"`` / ``"0"`` / ``"否"`` 全被强转成真，机械闸看到的已是清洗过的
    真布尔，无违例可拦（合成层与闸门双层同时失明）。本函数只认 bool 与明确真假
    字面量，其余一律回退 ``default``（不猜），使"类型不符"退化为既定缺省而非静默放行。
    风险位（pass / veto）**不得**用本函数回退到放行方向，须用 ``as_bool_tri`` 显式处理未知。
    """
    parsed = as_bool_tri(value)
    return default if parsed is None else parsed


def validate_mid_pool(
    payload: dict[str, Any],
    *,
    review_dims: tuple[str, ...] = REVIEW_DIMS,
    veto_dims: tuple[str, ...] = _VETO_DIMS,
) -> dict[str, Any]:
    """校验整份池 JSON (默认四维口径; horizon 池传参数化维度). 返回闸门报告."""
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
        admitted, needs_review, violations = validate_entry(
            item, review_dims=review_dims, veto_dims=veto_dims
        )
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


def apply_gate_admitted(payload: dict[str, Any], report: dict[str, Any]) -> dict[str, Any]:
    """把闸门强制后的 admitted/needs_review 回写 payload (落盘前唯一收口).

    背景 (2026-08-21 24h 复审): 闸门强制 False 只存在于旁路 gate_report,
    payload 保留 LLM 原始 admitted —— 下游 (decision.load_high_pool_candidates /
    horizon_pools / 策略 worker) 按 payload 消费, 否决/待复核条目漏入候选域
    (写而不读, 高级池「最终防线」形同虚设)。本函数在 run_and_persist 落盘前
    以闸门终值为准原地回写, 幂等可重跑; 报告缺失/条目数不齐 → 防错位不改写
    (宁缺毋错位, 调用方日志可见)。admitted 以 gate 终值为准; needs_review
    只升不降 (2026-08-26 修正, 见实现处注释)。
    """
    entries = payload.get("entries")
    rep_entries = report.get("entries") if isinstance(report, dict) else None
    if not isinstance(entries, list) or not isinstance(rep_entries, list):
        return payload
    if len(entries) != len(rep_entries):
        logger.error(
            "闸门报告条目数 (%d) 与 payload (%d) 不一致, 不回写 admitted (防错位)",
            len(rep_entries),
            len(entries),
        )
        return payload
    changed = 0
    for item, ge in zip(entries, rep_entries, strict=True):
        if not isinstance(item, dict) or not isinstance(ge, dict):
            continue
        final = item.get("final")
        if not isinstance(final, dict):
            continue
        g_admitted = bool(ge.get("admitted"))
        g_review = bool(ge.get("needs_review"))
        if final.get("admitted") != g_admitted:
            final["admitted"] = g_admitted
            changed += 1
        # needs_review 只升不降: gate 的证据链校验与合成层评审状态是两个语义,
        # gate 置 True (证据链坏) 必须生效; payload 已置 True (诚实降级/待复核)
        # 不得被 gate 的 False 抹掉 (08-26 实证: 未过 A1-A4 条目合成层
        # needs_review=True 被回写抹成 False, 审计状态失真)。
        if g_review and not bool(final.get("needs_review")):
            final["needs_review"] = True
            changed += 1
    if changed:
        logger.warning(
            "闸门 admitted 回写: %d 条 payload 终值被强制改写 (以 gate_report 为准)", changed
        )
    return payload


GATE_SCAN_DIRS = ("mid_pool", "mid_pool_deep")
"""闸门扫描目录（S5, 策略库 SPEC §9）: mid_pool_deep/ 为 DSH 深审抽检独立路径
(PR #4292, 17:30 抽检档) —— 此前闸门只扫 mid_pool/, 深审产物无闸属 A4 收尾
活口, 此处补齐; 两目录同 schema 同校验, 报告各自落原目录。"""


def gate_mid_pool_dir(
    data_dir: Path,
    *,
    today: _dt.date | None = None,
    only_date: str | None = None,
) -> dict[str, Any]:
    """扫 mid_pool/ 与 mid_pool_deep/ 目录, 逐日闸门, 落 gate_report. 返回汇总.

    only_date: YYYYMMDD, 非空时只扫该日文件.
    """
    today = business_day(today)
    from my_trader_pkg.common.atomic_io import atomic_write_json

    reports: list[dict[str, Any]] = []
    gated_total = 0
    dirs_breakdown: dict[str, dict[str, int]] = {}
    for sub in GATE_SCAN_DIRS:
        sub_dir = data_dir / sub
        if not sub_dir.is_dir():
            dirs_breakdown[sub] = {"files": 0, "gated_total": 0, "skipped": 0}
            continue
        sub_gated = 0
        sub_files = 0
        sub_skipped = 0
        for path in sorted(sub_dir.glob("mid_pool_*.json")):
            if only_date and only_date not in path.name:
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                logger.warning("mid_pool 读取失败 %s: %s", path, exc)
                continue
            if payload.get("mode") == "auction_rule":
                # auction_rank 规则层产物 (无 reviews 四维 schema, 候选已过硬闸):
                # deep 纪律闸门不适用 —— 08-26 实证对 107 条规则产物跑 deep 校验
                # 全部误报「reviews 缺失或非对象」拒收 (gate_report ok:false 失真)。
                sub_skipped += 1
                continue
            report = validate_mid_pool(payload)
            report["path"] = f"{sub}/{path.name}"
            sub_gated += report["gated_n"]
            out_path = sub_dir / path.name.replace("mid_pool_", "gate_report_", 1)
            atomic_write_json(out_path, report)
            reports.append(report)
            sub_files += 1
        dirs_breakdown[sub] = {
            "files": sub_files,
            "gated_total": sub_gated,
            "skipped": sub_skipped,
        }
        gated_total += sub_gated
    return {
        "today": today.isoformat(),
        "files": len(reports),
        "gated_total": gated_total,
        "dirs": dirs_breakdown,
        "reports": reports,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="P3 纪律闸门: 中级池输出 schema + 工具调用 ID 校验"
    )
    parser.add_argument("--data-dir", default="", help="覆盖数据目录 (默认 env MT_INTEL_DATA_DIR)")
    parser.add_argument(
        "--date",
        default="",
        help="YYYYMMDD: 只扫文件名含该日的产物; 缺省扫描全部历史文件 (不限今日)",
    )
    args = parser.parse_args(argv)

    # 退出码契约 (2026-08-28 诚实化): 0 = 校验完成; 2 = 致命 (无法完成校验)。
    # 条目有违规 (gated_total>0) 是**数据**而非进程失败 —— 落 gate_report 即完成
    # 职责, 由报告/汇总消费方统计。原契约「有违规条目返 1」与未捕获异常的退出
    # 码 1 不可区分: 08-27 17:30 深审链 gate 因 reviews 维度 null 崩溃, 宿主
    # ps1 无法判失败, 心跳记 ok / 脚本 exit 0, 哨兵与 watchdog 双盲 (#4482 已
    # 修数据侧崩溃, 此处修退出码语义; argparse 用法错沿用其自身退出码 2)。
    from my_trader_pkg.intel.config import IntelConfig

    try:
        cfg = IntelConfig.from_env()
        if args.data_dir:
            cfg = IntelConfig(data_dir=Path(args.data_dir))
        summary = gate_mid_pool_dir(cfg.data_dir, only_date=args.date or None)
        print(json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False))
    except Exception:
        logger.exception("mid_pool_gate 校验未完成 (gate_report 可能缺失)")
        return 2
    return 0


__all__ = [
    "TOOL_ID_RE",
    "resolve_veto",
    "validate_entry",
    "validate_mid_pool",
    "gate_mid_pool_dir",
    "main",
]


if __name__ == "__main__":
    raise SystemExit(main())
