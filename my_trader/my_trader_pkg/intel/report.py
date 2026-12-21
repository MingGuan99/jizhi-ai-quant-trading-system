"""intel 晨报渲染 — v11 §6.2 晨报契约的 Markdown 产出.

落盘 data/intel/reports/morning_YYYYMMDD.md (Web Monitor 页 Phase 0.3 再接,
先保证本地 markdown 权威产物存在).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from my_trader_pkg.intel.store import PoolEntry


def _line(e: PoolEntry) -> str:
    review = " ⚠需复核" if e.needs_review else ""
    theme = e.theme_id or "无题材"
    pct = f"{e.business_pct:.0%}" if e.business_pct is not None else "-"
    src = _src_cell(e.source_url)
    return (
        f"| {e.code} | {e.name or '-'} | {e.event_grade} | {e.composite:.2f} "
        f"| {theme} | {pct} | {e.freshness:.2f} | {e.reason_summary or '-'}{review} | {src} |"
    )


def _src_cell(url: str) -> str:
    """来源出处单元格: 可点击 markdown 链接 (可核实第三方出处)."""
    if not url:
        return "-"
    short = url if len(url) <= 40 else url[:37] + "..."
    return f'[源]({url} "{short}")'


_HEAD = (
    "| 代码 | 名称 | 级 | 分 | 题材 | 主营占比 | 新鲜度 | 理由 | 来源 |\n"
    "|---|---|---|---|---|---|---|---|---|"
)


def _doctor_section(doctor: dict | None) -> list[str]:
    """健康度段内「源诊断」小节 (G6 接线 2026-09-08): 渲染 source_doctor
    黄红牌建议行 (R6 规则版, 建议不自动生效, 降级/复位须人工确认)。

    doctor=None (当日诊断缺失/损坏, 读侧 `_latest_doctor_report` 返回 None)
    → 整段诚实跳过, 不留空段标题; 有产物但无黄红牌 → 单行占位, 同样不留空段。
    """
    if not doctor:
        return []
    lines = [f"### 源诊断 (R6 规则版, {doctor.get('date', '?')})"]
    items = [
        i for i in (doctor.get("items") or []) if i.get("action") in ("observe", "degrade_advice")
    ]
    if not items:
        lines.append("- 无黄红牌建议")
        return ["", *lines]
    items.sort(key=lambda i: 0 if i.get("action") == "degrade_advice" else 1)  # 红牌先示
    for i in items:
        badge = "红牌" if i.get("action") == "degrade_advice" else "黄牌"
        deg = " [已降级]" if i.get("already_degraded") else ""
        advice = str(i.get("advice") or "").strip()
        lines.append(
            f"- {badge} {i.get('source_id')} (连续失败 {i.get('fail_days')} 日){deg}"
            + (f": {advice}" if advice else "")
        )
    return ["", *lines]


def render(
    d: date,
    prev: list[PoolEntry],
    curr: list[PoolEntry],
    *,
    negatives: list[str] | None = None,
    health: dict[str, str] | None = None,
    themes_top: list[dict] | None = None,
    universe: dict | None = None,
    cohort: dict | None = None,
    doctor: dict | None = None,
) -> str:
    """渲染晨报. prev=昨日池, curr=今日池 (均已衰减/出池处理完毕).

    themes_top: 题材强度 Top (题材库 SPEC G2, 昨日收盘强度快照, PIT 严格早于当日;
    每行带 `promotion_eligible` / `lineage_reason` 血缘标记 —— 补算/重建截面
    照常展示但明示不可晋级; None 或空 → 无快照占位行);
    universe=可投域快照摘要 (股票池 SPEC §7.1, 缺失则标注准入层降级);
    cohort=最近一期 cohort 周报 (股票池 SPEC §9.2, 尚无报告诚实缺段);
    doctor=最近一期源诊断 payload (source_doctor JSON, G6 接线 2026-09-08;
    None → 健康度段无「源诊断」小节, 诚实跳过)。
    """
    prev_keys = {e.event_key for e in prev}
    curr_map = {e.event_key: e for e in curr}
    added = [curr_map[k] for k in curr_map.keys() - prev_keys]
    kept = [curr_map[k] for k in curr_map.keys() & prev_keys]
    exited = [e for e in prev if e.event_key not in curr_map]
    top = sorted(curr, key=lambda e: -e.composite)[:10]
    review_q = [e for e in curr if e.needs_review]

    parts = [f"# 初级利好池晨报 {d.isoformat()}", ""]
    parts.append(
        f"**池规模** {len(curr)} (软目标 30/硬上限 200) · "
        f"新增 {len(added)} · 续持 {len(kept)} · 出池 {len(exited)}"
    )
    parts += ["", "## ① 今日 S/A 级事件 (Top10 按综合分)", "", _HEAD]
    parts += [_line(e) for e in top if e.event_grade in ("S", "A")] or [
        "| - | - | - | - | - | - | - | - | - |"
    ]
    parts += ["", "## ② 新增", "", _HEAD]
    parts += [_line(e) for e in sorted(added, key=lambda e: -e.composite)] or [
        "| - | - | - | - | - | - | - | - | - |"
    ]
    parts += ["", "## ③ 出池", ""]
    parts += [
        f"- {e.code} {e.name or ''} ({e.exit_reason or 'freshness_exhausted'})" for e in exited
    ] or ["- 无"]
    parts += ["", "## ④ 利空/证伪清单 (喂 9:10 闸门与持仓红线)", ""]
    parts += [f"- {n}" for n in (negatives or [])] or ["- 无"]
    parts += ["", "## ⑤ needs_review 队列 (人工审边界样本)", ""]
    parts += [f"- {e.code} {e.reason_summary or ''}" for e in review_q] or ["- 无"]
    parts += ["", "## ⑥ 健康度", ""]
    for k, v in (health or {}).items():
        parts.append(f"- {k}: {v}")
    if not health:
        parts.append("- 源成功率: - · token 实耗: 0 (纯规则版) · LLM: 未接入")
    parts += _doctor_section(doctor)
    parts += ["", "## ⑦ 题材强度 Top (昨日收盘快照, S/A 前 5)", ""]
    if themes_top:
        parts += [
            "| 题材 | 级 | 综合分 | 热度 | 资金 | 趋势 | promotion_eligible |",
            "|---|---|---|---|---|---|---|",
        ]
        for t in themes_top:
            flag = t.get("promotion_eligible")
            if flag is False:
                mark = f"False ({t.get('lineage_reason') or 'blocked'})"
            elif flag is True:
                mark = "True"
            else:
                mark = "未知"
            parts.append(
                f"| {t.get('name') or t['theme_id']} | {t['grade']} | {t['composite']:+.2f} "
                f"| {t['heat']:.2f} | {t['fund_flow']:+.2f} | {t['trend']:+.2f} | {mark} |"
            )
    else:
        parts.append("- 暂无强度快照 (15:50 强度批未跑)")
    if universe is not None:
        parts += ["", "## ⑧ 可投域 (当日准入底座, 股票池 SPEC §7.1)", ""]
        if universe.get("available"):
            ex = " ".join(f"{k}×{v}" for k, v in (universe.get("excluded") or {}).items()) or "无"
            parts.append(
                f"- 全市场 {universe['total']} · 可投 {universe['investable_n']} · 排除: {ex}"
            )
            parts.append(
                f"- 详情覆盖率 {universe.get('coverage', 1.0):.0%}"
                + (" ⚠<80% 准入层当日跳过个股闸" if universe.get("degraded") else "")
            )
        else:
            parts.append("- 缺失 (准入层当日降级: 无个股级流动性/时长闸)")
    if cohort is not None:
        parts += ["", "## ⑨ 淘汰 cohort (周度过滤器错杀监控, 股票池 SPEC §9.2)", ""]
        shown = False
        for s in cohort.get("layers") or []:
            if s.get("conclusion") == "insufficient_sample":
                continue
            alarm = " ⚠连续2周错杀" if s.get("alarm") else ""
            parts.append(
                f"- {s.get('pool_layer')}: kill_ratio {s.get('kill_ratio')} "
                f"(admitted {s.get('n_admitted')} / rejected {s.get('n_rejected')}){alarm}"
            )
            shown = True
        if not shown:
            parts.append("- 样本不足 (周度积累期), 不下结论")
    parts.append("")
    return "\n".join(parts)


def write_report(md: str, report_dir: Path, d: date) -> Path:
    """落盘并返回路径 (report_dir 须已存在)."""
    from my_trader_pkg.common.atomic_io import atomic_write_text

    path = report_dir / f"morning_{d.strftime('%Y%m%d')}.md"
    atomic_write_text(path, md)
    return path


__all__ = ["render", "write_report"]
