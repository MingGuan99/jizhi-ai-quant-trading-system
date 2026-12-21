"""AB 实验报告的**渲染层** —— markdown / SLO 输出（自 ``report.py`` 拆出）。

拆分缘由（2026-09-30，PR #6799 独立复核）：``report.py`` 在钱侧 C 组收口轮后达
1032 行、复核修补后 1055 行，越过质量棘轮 ``python_large_files`` 的 1000 行阈值
（该棘轮对**新增**大文件 ``allowed=0`` 零豁免，规定解法即拆分）。按「聚合/构建」
与「渲染」的天然接缝切分：``report.py`` 留 dataclass 与 :class:`ABReportBuilder`，
本模块只放纯渲染函数（对 :class:`ABReport` 只读，不回写）。

依赖方向单向：``report_format`` → ``report``（本模块导入 ABReport / ABVariantStats /
_min_outcomes_threshold / _ts_to_day_iso），``report`` 不导入本模块 ⇒ 无循环。
公共出口仍是包级 ``my_trader_pkg.ab_live``（``__init__`` 同时 re-export 两侧），
既有 ``from my_trader_pkg.ab_live import format_markdown`` 调用面零变化。
"""

from __future__ import annotations

from typing import Any

from .report import ABReport, ABVariantStats, _min_outcomes_threshold, _ts_to_day_iso


def _fmt_pct(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v * 100:.1f}%"


def _fmt_num(v: float | None, digits: int = 2) -> str:
    if v is None:
        return "—"
    return f"{v:.{digits}f}"


def _fmt_int(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{int(v)}"


# ABL-N1 (2026-09-30 钱侧收口): 判定链差值格式化 —— None 显示 "—" 而非
# 折算 0 后的 "+0.0" (缺失维度不得冒充 0 差值)。
def _fmt_signed_pct(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v:+.1%}"


def _fmt_signed_num(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v:+.2f}"


def _fmt_signed_latency(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v:+.2f} ms"


def format_markdown(report: ABReport) -> str:
    """渲染 :class:`ABReport` 为人类可读 markdown (GHA 周报 / docs 用).

    若 ``report.by_day`` 非空 (即 build_with_days 路径), 会额外输出"每日明细"小节.
    """
    champ = report.find_variant("champion")
    cand = report.find_variant("candidate")

    period_lo = _ts_to_day_iso(report.period_start) if report.period_start > 0 else "—"
    period_hi = _ts_to_day_iso(report.period_end) if report.period_end > 0 else "—"
    window_label = f"{period_lo} ~ {period_hi}"
    if report.days is not None:
        window_label += f" ({report.days} 日窗口, UTC)"

    lines: list[str] = []
    lines.append(f"# A/B Live 报告 — `{report.experiment_id}`")
    lines.append("")
    lines.append(f"- 生成时间: `{report.generated_at}`")
    lines.append(f"- 窗口: {window_label}")
    lines.append(f"- 总决策: **{report.total_decisions}**, 总回报: **{report.total_outcomes}**")
    lines.append("")

    lines.append("## SLO 总览 (Champion vs Candidate)")
    lines.append("")
    lines.append(
        "| variant | 决策数 | 回报数 | win_rate | avg_pnl | sum_pnl | latency p99 | errors | share |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    total_dec = report.total_decisions or 0

    def _row(label: str, v: ABVariantStats | None) -> str:
        if v is None:
            return f"| {label} | — | — | — | — | — | — | — | — |"
        share = v.n_decisions / total_dec if total_dec else None
        return (
            f"| {label} | {v.n_decisions} | {v.n_outcomes} | "
            f"{_fmt_pct(v.win_rate)} | {_fmt_num(v.avg_pnl)} | {_fmt_num(v.sum_pnl)} | "
            f"{_fmt_num(v.latency_ms_p99)} | {v.n_errors} | {_fmt_pct(share)} |"
        )

    lines.append(_row("champion", champ))
    lines.append(_row("candidate", cand))
    lines.append("")

    if report.by_day:
        lines.append("## 每日明细 (UTC)")
        lines.append("")
        lines.append(
            "| 日期 | champ 决策 | cand 决策 | cand share | "
            "champ win | cand win | champ p99 | cand p99 | champ sumPnL | cand sumPnL |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for b in report.by_day:
            lines.append(
                f"| {b.day_iso} | {b.champion_decisions} | {b.candidate_decisions} | {_fmt_pct(b.candidate_share)} | {_fmt_pct(b.champion_win_rate)} | {_fmt_pct(b.candidate_win_rate)} | "
                f"{_fmt_num(b.champion_latency_p99)} | {_fmt_num(b.candidate_latency_p99)} | {_fmt_num(b.champion_sum_pnl)} | {_fmt_num(b.candidate_sum_pnl)} |"
            )
        lines.append("")

    if report.forced_reasons:
        lines.append("## 强制 champion 计数")
        lines.append("")
        for reason, cnt in sorted(report.forced_reasons.items()):
            lines.append(f"- `{reason}`: **{cnt}**")
        lines.append("")

    # 简单结论
    lines.append("## 自动判定")
    lines.append("")
    champ_n = champ.n_outcomes if champ else 0
    cand_n = cand.n_outcomes if cand else 0
    # MS-C-06 (2026-09-14): champion 零样本同样不可比 —— 双零/单零一律「样本不足」,
    # 不得把零样本 champion 的 win_rate=0 当基准判「放量」。
    if champ is None or cand is None or cand_n == 0 or champ_n == 0:
        lines.append(
            "- 样本不足, 无法判定; 至少需要 champion 与 candidate 均具备回报数据"
            f" (champion_n={champ_n}, candidate_n={cand_n})."
        )
    else:
        # C3-C02 (2026-09-30 钱侧收口): 最小样本量闸 —— 任一侧回报数低于
        # ``MT_ABLIVE_MIN_OUTCOMES`` (默认 30) 时不给占优/回退结论 (小样本噪声
        # 易误判; 行为变化登记见 MIN_OUTCOMES_DEFAULT 处注释)。
        min_n = _min_outcomes_threshold()
        if min_n > 0 and (champ_n < min_n or cand_n < min_n):
            lines.append(
                f"- 样本不足（最小样本量 {min_n} 未达: champion_n={champ_n}, "
                f"candidate_n={cand_n}），不给占优/回退结论"
            )
        else:
            # ABL-N1 (2026-09-30 钱侧收口): 任一侧指标为 None 时差值记 None ——
            # 不得 ``or 0.0`` 静默折算 (pnl/latency 无样本时 avg_pnl/p99 本就是
            # None, 折算 0 会产出恒假 delta)。
            win_delta = (
                cand.win_rate - champ.win_rate
                if (cand.win_rate is not None and champ.win_rate is not None)
                else None
            )
            pnl_delta = (
                cand.avg_pnl - champ.avg_pnl
                if (cand.avg_pnl is not None and champ.avg_pnl is not None)
                else None
            )
            p99_delta = (
                cand.latency_ms_p99 - champ.latency_ms_p99
                if (cand.latency_ms_p99 is not None and champ.latency_ms_p99 is not None)
                else None
            )
            lines.append(
                f"- candidate vs champion: win_rate **{_fmt_signed_pct(win_delta)}**, "
                f"avg_pnl **{_fmt_signed_num(pnl_delta)}**, "
                f"p99 latency **{_fmt_signed_latency(p99_delta)}** "
                f"(candidate_n={cand_n}, champion_n={champ_n})"
            )
            missing = [
                name
                for name, delta in (
                    ("win_rate", win_delta),
                    ("avg_pnl", pnl_delta),
                    ("latency_ms_p99", p99_delta),
                )
                if delta is None
            ]
            if missing:
                lines.append(
                    f"- missing_metrics: {', '.join(missing)} 任一侧为 None, "
                    "对应维度不参与判定 (不以 0 冒充)"
                )
            # C3-C03 (2026-09-30 钱侧收口): pnl 口径闸 —— 即将解读 pnl 差值时,
            # 双侧 pnl_basis 不一致或任一缺失 → 警示行 (不阻断报告)。
            if pnl_delta is not None:
                champ_basis = ",".join(champ.pnl_bases) if champ.pnl_bases else "未登记"
                cand_basis = ",".join(cand.pnl_bases) if cand.pnl_bases else "未登记"
                if (
                    not champ.pnl_bases
                    or not cand.pnl_bases
                    or set(champ.pnl_bases) != set(cand.pnl_bases)
                ):
                    lines.append(
                        f"- ⚠ 口径未对齐（champion={champ_basis} candidate={cand_basis}）, "
                        "pnl 差值不可直接解读"
                    )
            verdict = "需继续观察"
            # ABL-N1: 占优 = 三维度全部可用且联合条件成立 (缺失维度无法确认
            # 「好且不坏」, 保守不判); 回退 = 可用维度任一触发 (缺失维度不冒充
            # 0 去触发回退)。三维度的 ``is not None`` 逐条写全 (等价于
            # ``not missing``) —— mypy 不经 ``missing`` 列表反推窄化。
            if (
                win_delta is not None
                and pnl_delta is not None
                and p99_delta is not None
                and win_delta > 0.02
                and pnl_delta > 0
                and p99_delta <= 5
            ):
                # MS-C-07 (2026-09-14): 结论附「未做显著性检验」诚实注记, 放量须人工复核
                verdict = "候选占优, 可考虑放量 (建议人工复核; 未做显著性检验, 样本量见上)"
            elif (
                (win_delta is not None and win_delta < -0.02)
                or (pnl_delta is not None and pnl_delta < 0)
                or (p99_delta is not None and p99_delta > 20)
            ):
                verdict = "候选回退, 建议暂停灰度 (`disable`)"
            lines.append(f"- 建议: **{verdict}** (仅供参考, 由 ops 复核决定)")
    lines.append("")

    return "\n".join(lines).rstrip() + "\n"


def format_slo_summary(report: ABReport) -> dict[str, Any]:
    """SLO 仪表盘字段 (web_monitor /slo 端点用); 字段 ≥ 6.

    返回 ``{ experiment_id, days, window, champion, candidate, deltas, decision_share }``
    其中 champion/candidate 为窄字段 (p99/win/pnl/decisions); deltas 计算 candidate-champion 差.
    """
    champ = report.find_variant("champion")
    cand = report.find_variant("candidate")
    total = report.total_decisions or 0

    def _slim(v: ABVariantStats | None) -> dict[str, Any]:
        if v is None:
            return {
                "n_decisions": 0,
                "n_outcomes": 0,
                "win_rate": None,
                "avg_pnl": None,
                "sum_pnl": None,
                "latency_ms_p99": None,
                "n_errors": 0,
            }
        return {
            "n_decisions": v.n_decisions,
            "n_outcomes": v.n_outcomes,
            "win_rate": v.win_rate,
            "avg_pnl": v.avg_pnl,
            "sum_pnl": v.sum_pnl,
            "latency_ms_p99": v.latency_ms_p99,
            "n_errors": v.n_errors,
        }

    def _delta(a: float | None, b: float | None) -> float | None:
        if a is None or b is None:
            return None
        return a - b

    champ_slim = _slim(champ)
    cand_slim = _slim(cand)
    decision_share = {
        "champion": (champ.n_decisions / total) if (champ and total) else None,
        "candidate": (cand.n_decisions / total) if (cand and total) else None,
    }
    deltas = {
        "win_rate": _delta(cand_slim["win_rate"], champ_slim["win_rate"]),
        "avg_pnl": _delta(cand_slim["avg_pnl"], champ_slim["avg_pnl"]),
        "latency_ms_p99": _delta(cand_slim["latency_ms_p99"], champ_slim["latency_ms_p99"]),
    }
    return {
        "experiment_id": report.experiment_id,
        "generated_at": report.generated_at,
        "days": report.days,
        "window": {
            "period_start": report.period_start,
            "period_end": report.period_end,
        },
        "total_decisions": report.total_decisions,
        "total_outcomes": report.total_outcomes,
        "champion": champ_slim,
        "candidate": cand_slim,
        "decision_share": decision_share,
        "deltas": deltas,
        "forced_reasons": dict(report.forced_reasons),
    }


__all__ = [
    "format_markdown",
    "format_slo_summary",
]
