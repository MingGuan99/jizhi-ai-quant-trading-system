"""CFReportBuilder — 反事实运行聚合报告 (Phase 4 S4.3, 2026-05-15).

为每个 scenario_id 输出:
- ``n_runs``               总运行次数
- ``n_errors``             失败次数
- ``mutation_types``       涉及的 mutation type 集合
- ``predictor_ids``        参与的 predictor id 集合
- ``delta_pnl_mean/median/min/max`` 成功 run 的 PnL 偏差分布
- ``best_run`` / ``worst_run``   delta_pnl 极值对应的 run 摘要
- ``sample_errors``        前 5 条错误信息
- ``model_version_aliases_unresolved``  C8-19: 未解析到真 id 的 champion 别名
- ``pnl_is_estimate``      CF-N9: 聚合含估算口径 PnL (不可与含费 PnL 直接对比)
"""

from __future__ import annotations

import logging
import math
import statistics
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .journal import CFJournal, iter_journal_lines
from .types import CFRunResult

# 线性插值百分位 —— 单源收敛 (R8 B 线残留清偿, 2026-09-22): 本地副本与
# ab_live/shadow report 三处逐字重复, 归一到 common/num_utils,
# 行为逐字节等价 (函数体为三拷贝共同原文)。
from my_trader_pkg.common.num_utils import percentile_linear as _percentile

logger = logging.getLogger("hx.counterfactual.report")


@dataclass(slots=True)
class CFReport:
    """单 scenario 的报告."""

    scenario_id: str
    generated_at: str
    period_start: float
    period_end: float
    n_runs: int
    n_errors: int
    mutation_types: list[str]
    predictor_ids: list[str]

    delta_pnl_mean: float | None = None
    delta_pnl_median: float | None = None
    delta_pnl_min: float | None = None
    delta_pnl_max: float | None = None

    model_version_ids: list[str] = field(default_factory=list)
    """O-007: 参与聚合的 champion 版本 id (升序). 冠军切换后新旧版本 delta 不得混算
    时, 下游可按此字段分层."""

    model_version_aliases_unresolved: list[str] = field(default_factory=list)
    """C8-19 (2026-09-30): predictor 未能解析到真 id 的 champion 别名 (如
    ``champion:<model_id>``). 只进本字段, 不混入 ``model_version_ids`` 正式口径 ——
    报告消费方可据此区分「已解析真 id」与「未解析别名」."""

    pnl_is_estimate: bool = False
    """CF-N9 (2026-09-30): 聚合内任一 run 声明 PnL 为估算口径 (如 lgbm_champion
    的 score×position×price 无费用毛口径) 时为 True. 下游展示须加
    「不可与含费 PnL 直接对比」脚注."""

    best_run_id: str | None = None
    """delta_pnl 最大的 run."""

    worst_run_id: str | None = None
    """delta_pnl 最小的 run."""

    sample_errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


# _percentile 已收敛到 common/num_utils.percentile_linear (顶部 import as 接线,
# R8 B 线残留清偿 2026-09-22); 防新副本 tripwire 见
# tests/audit_regression/test_exec_debt_c1_arch_r8_20260922.py。


# ──────────────────────────────────────────────────────────────────────────────
# Builder
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class _ScenarioAcc:
    scenario_id: str
    n_runs: int = 0
    n_errors: int = 0
    deltas: list[tuple[float, str]] = field(default_factory=list)
    """list of (delta_pnl, run_id), 成功的 run."""
    mutation_types: set[str] = field(default_factory=set)
    predictor_ids: set[str] = field(default_factory=set)
    model_version_ids: set[str] = field(default_factory=set)
    # C8-19: 未解析到真 id 的 champion 别名单列, 不混正式口径
    model_version_aliases_unresolved: set[str] = field(default_factory=set)
    # CF-N9: 任一 run 声明估算口径即置位
    pnl_is_estimate: bool = False
    error_samples: dict[str, int] = field(default_factory=dict)
    ts_min: float | None = None
    ts_max: float | None = None


class CFReportBuilder:
    """从 in-memory journal 或离线 JSONL 聚合."""

    def __init__(self) -> None:
        self._accs: dict[str, _ScenarioAcc] = {}

    def feed_run(self, run: CFRunResult | dict[str, Any]) -> None:
        d = run.to_dict() if isinstance(run, CFRunResult) else dict(run)
        sid = d.get("scenario_id") or ""
        acc = self._accs.get(sid)
        if acc is None:
            acc = _ScenarioAcc(scenario_id=sid)
            self._accs[sid] = acc
        acc.n_runs += 1
        ts = d.get("ts")
        if isinstance(ts, (int, float)):
            acc.ts_min = ts if acc.ts_min is None else min(acc.ts_min, ts)
            acc.ts_max = ts if acc.ts_max is None else max(acc.ts_max, ts)
        for m in d.get("mutations_applied") or []:
            mt = m.get("type") if isinstance(m, dict) else None
            if mt:
                acc.mutation_types.add(str(mt))
        pid = d.get("predictor_id")
        if pid:
            acc.predictor_ids.add(str(pid))
        outcome = d.get("counterfactual_outcome")
        if isinstance(outcome, dict):
            vid = outcome.get("model_version_id")
            # C8-19: predictor 显式声明 model_version_resolved=False 的别名只进
            # 未解析集合; 其余 (含未声明该标记的 predictor) 维持 O-007 原口径
            resolved = outcome.get("model_version_resolved", True)
            if vid:
                if resolved is False:
                    acc.model_version_aliases_unresolved.add(str(vid))
                else:
                    acc.model_version_ids.add(str(vid))
            # CF-N9: PnL 估算口径透传 (run 级字段优先, 兜底读 outcome 内声明)
            if d.get("pnl_is_estimate") or outcome.get("pnl_is_estimate"):
                acc.pnl_is_estimate = True
        elif d.get("pnl_is_estimate"):
            acc.pnl_is_estimate = True
        err = d.get("error")
        if err:
            acc.n_errors += 1
            acc.error_samples[str(err)] = acc.error_samples.get(str(err), 0) + 1
            return
        dpnl = d.get("delta_pnl")
        # O-012: NaN/Inf 不参与聚合, 防污染 mean/min/max
        if isinstance(dpnl, (int, float)) and not isinstance(dpnl, bool) and math.isfinite(dpnl):
            acc.deltas.append((float(dpnl), d.get("run_id") or ""))

    def feed_journal(self, journal: CFJournal) -> None:
        for r in journal.runs():
            self.feed_run(r)

    def feed_paths(
        self,
        paths: Iterable[str | Path],
        *,
        since_ts: float | None = None,
        until_ts: float | None = None,
    ) -> None:
        for p in paths:
            for rec in iter_journal_lines(p, since_ts=since_ts, until_ts=until_ts):
                if rec.get("kind") == "cf_run":
                    self.feed_run(rec)

    def build(self, scenario_id: str) -> CFReport:
        acc = self._accs.get(scenario_id) or _ScenarioAcc(scenario_id=scenario_id)
        report = CFReport(
            scenario_id=scenario_id,
            generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
            period_start=acc.ts_min or 0.0,
            period_end=acc.ts_max or 0.0,
            n_runs=acc.n_runs,
            n_errors=acc.n_errors,
            mutation_types=sorted(acc.mutation_types),
            predictor_ids=sorted(acc.predictor_ids),
            model_version_ids=sorted(acc.model_version_ids),
            model_version_aliases_unresolved=sorted(acc.model_version_aliases_unresolved),
            pnl_is_estimate=acc.pnl_is_estimate,
        )
        if acc.deltas:
            vals = [d for d, _ in acc.deltas]
            report.delta_pnl_mean = statistics.fmean(vals)
            report.delta_pnl_median = _percentile(vals, 50)
            report.delta_pnl_min = min(vals)
            report.delta_pnl_max = max(vals)
            best = max(acc.deltas, key=lambda kv: kv[0])
            worst = min(acc.deltas, key=lambda kv: kv[0])
            report.best_run_id = best[1] or None
            report.worst_run_id = worst[1] or None
        if acc.error_samples:
            top = sorted(acc.error_samples.items(), key=lambda kv: -kv[1])[:5]
            report.sample_errors = [f"{msg} (x{cnt})" for msg, cnt in top]
        return report

    def build_all(self) -> list[CFReport]:
        return [self.build(sid) for sid in sorted(self._accs.keys())]

    @classmethod
    def from_journal(
        cls,
        journal: CFJournal,
        *,
        scenario_id: str | None = None,
    ) -> list[CFReport] | CFReport:
        b = cls()
        b.feed_journal(journal)
        if scenario_id is not None:
            return b.build(scenario_id)
        return b.build_all()

    @classmethod
    def from_paths(
        cls,
        paths: Iterable[str | Path],
        *,
        scenario_id: str | None = None,
        since_ts: float | None = None,
        until_ts: float | None = None,
    ) -> list[CFReport] | CFReport:
        b = cls()
        b.feed_paths(paths, since_ts=since_ts, until_ts=until_ts)
        if scenario_id is not None:
            return b.build(scenario_id)
        return b.build_all()


__all__ = ["CFReport", "CFReportBuilder"]
