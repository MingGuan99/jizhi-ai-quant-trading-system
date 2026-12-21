"""ABReportBuilder — 灰度实验每日报告聚合器 (Phase 4 S4.2, 2026-05-15).

为每个 experiment 输出 per-variant 的:
- ``n_decisions``        : route() 次数
- ``n_outcomes``         : 回报次数 (≤ n_decisions, 回报可能缺失)
- ``n_success``          : success=True 的回报数
- ``win_rate``           : ``n_success / n_outcomes`` (有回报才有效)
- ``avg_pnl`` / ``sum_pnl``
- ``latency_ms_p50/p99/max``
- ``n_errors``           : success=False 的回报数
- ``sample_error_msgs``  : 前 5 条不同 error 字符串 + 次数

输入支持:
- in-memory :class:`ABJournal`
- 多个 ``ab_decisions.jsonl`` 文件路径

聚合通过 ``decision_id`` 把 decision/outcome 串起来 — 同一 decision 可能多个
outcome (理论上业务侧只写一次, 但容忍重复).

Sprint 2-C followup (2026-05-19)
=================================
- :class:`ABDayBucket`        : 单日 per-variant 轻聚合
- :meth:`ABReportBuilder.build_with_days` : 7 日滑动窗口 (默认), 输出含 by_day

渲染层（markdown / SLO 输出）已于 2026-09-30 拆至 :mod:`.report_format`
（``format_markdown`` / ``format_slo_summary``）—— 本文件越过棘轮
``python_large_files`` 的 1000 行阈值，按「聚合/构建 vs 渲染」接缝拆分；
包级出口 ``my_trader_pkg.ab_live`` 的 re-export 面不变。
"""

from __future__ import annotations

import contextlib
import logging
import statistics
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from .journal import ABJournal, iter_journal_lines
from .types import VARIANT_CANDIDATE, VARIANT_CHAMPION, ABDecision, ABOutcome, ABVariant

# 线性插值百分位 —— 单源收敛 (R8 B 线残留清偿, 2026-09-22): 本地副本与
# counterfactual/shadow report 三处逐字重复, 归一到 common/num_utils,
# 行为逐字节等价 (函数体为三拷贝共同原文)。
from my_trader_pkg.common.num_utils import percentile_linear as _percentile
from my_trader_pkg.env_utils import env_str

SEC_PER_DAY = 86400

# C3-C02 (2026-09-30 钱侧收口): 最小样本量闸 —— 任一侧回报数低于阈值时
# 自动判定不给「占优/回退」结论 (原 1 笔即可判, 小样本噪声易误判)。
# env ``MT_ABLIVE_MIN_OUTCOMES`` 可配; 解析失败回落默认并 warning。
# 行为变化登记: 生产路径 HX_ABLIVE_ORDER_ROUTING=0 默认关, 影响可控。
MIN_OUTCOMES_DEFAULT = 30
_MIN_OUTCOMES_ENV = "MT_ABLIVE_MIN_OUTCOMES"

logger = logging.getLogger("hx.ab_live.report")


def _min_outcomes_threshold() -> int:
    """读 ``MT_ABLIVE_MIN_OUTCOMES`` (int); 坏值回落默认 + warning (C3-C02).

    每次调用现读 env (报告生成低频路径, 不缓存以便测试/运维即时生效);
    ``<= 0`` 视为关闸 (不拦), 由调用方处理。

    独立审计 2026-09-30（#6799 复核）：改走 ``env_utils.env_str`` 而非裸
    ``os.environ.get`` —— 后者被 ``code_debt_env_bypass`` 计为绕开配置权威源
    （该文件额度为 0）。``env_str`` 保持 os.environ 第一优先级（monkeypatch /
    运维即时覆盖照常生效），并额外接上 ConfigManager 第二优先级。
    """
    raw = env_str(_MIN_OUTCOMES_ENV, "")
    if not raw:
        return MIN_OUTCOMES_DEFAULT
    try:
        return int(raw)
    except ValueError:
        logger.warning("%s=%r 解析失败, 回落默认 %d", _MIN_OUTCOMES_ENV, raw, MIN_OUTCOMES_DEFAULT)
        return MIN_OUTCOMES_DEFAULT


# ──────────────────────────────────────────────────────────────────────────────
# Stats output
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ABVariantStats:
    """单 variant 在某实验内的聚合."""

    variant: ABVariant

    n_decisions: int = 0
    n_outcomes: int = 0
    n_success: int = 0
    n_errors: int = 0

    win_rate: float | None = None
    avg_pnl: float | None = None
    sum_pnl: float | None = None

    latency_ms_p50: float | None = None
    latency_ms_p99: float | None = None
    latency_ms_max: float | None = None

    pnl_bases: list[str] = field(default_factory=list)
    """C3-C03 (2026-09-30 钱侧收口): 该 variant 聚合到的 pnl 计价基准标签集合
    (排序去重)。空 = 口径未登记 —— 跨臂 pnl 差值比较前必须核对 (format_markdown
    口径闸消费)。"""

    sample_error_msgs: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class ABDayBucket:
    """Sprint 2-C followup: 单日 per-variant 轻聚合 (markdown / SLO 仪表盘用).

    与 :class:`ABVariantStats` 不同, 它只保留 markdown 报告需要的核心字段;
    日级表格不展示 sample_error_msgs / latency_p50 等噪声列.
    """

    day_iso: str
    """UTC 日期 ``YYYY-MM-DD``."""
    champion_decisions: int = 0
    champion_outcomes: int = 0
    champion_wins: int = 0
    champion_sum_pnl: float = 0.0
    champion_latency_p99: float | None = None
    candidate_decisions: int = 0
    candidate_outcomes: int = 0
    candidate_wins: int = 0
    candidate_sum_pnl: float = 0.0
    candidate_latency_p99: float | None = None

    @property
    def total_decisions(self) -> int:
        return self.champion_decisions + self.candidate_decisions

    @property
    def candidate_share(self) -> float | None:
        total = self.total_decisions
        if total == 0:
            return None
        return self.candidate_decisions / total

    @property
    def champion_win_rate(self) -> float | None:
        if self.champion_outcomes == 0:
            return None
        return self.champion_wins / self.champion_outcomes

    @property
    def candidate_win_rate(self) -> float | None:
        if self.candidate_outcomes == 0:
            return None
        return self.candidate_wins / self.candidate_outcomes

    def to_dict(self) -> dict[str, Any]:
        return {
            "day_iso": self.day_iso,
            "champion_decisions": self.champion_decisions,
            "champion_outcomes": self.champion_outcomes,
            "champion_wins": self.champion_wins,
            "champion_sum_pnl": self.champion_sum_pnl,
            "champion_latency_p99": self.champion_latency_p99,
            "champion_win_rate": self.champion_win_rate,
            "candidate_decisions": self.candidate_decisions,
            "candidate_outcomes": self.candidate_outcomes,
            "candidate_wins": self.candidate_wins,
            "candidate_sum_pnl": self.candidate_sum_pnl,
            "candidate_latency_p99": self.candidate_latency_p99,
            "candidate_win_rate": self.candidate_win_rate,
            "total_decisions": self.total_decisions,
            "candidate_share": self.candidate_share,
        }


@dataclass(slots=True)
class ABReport:
    """单实验的完整报告."""

    experiment_id: str
    generated_at: str
    period_start: float
    period_end: float
    total_decisions: int
    total_outcomes: int
    variants: list[ABVariantStats]
    forced_reasons: dict[str, int]
    """e.g. ``{"global_disabled": 12, "status_paused": 3}``."""

    by_day: list[ABDayBucket] = field(default_factory=list)
    """Sprint 2-C followup: 仅 :meth:`ABReportBuilder.build_with_days` 路径填充."""
    days: int | None = None
    """Sprint 2-C followup: 窗口跨度 (天). ``None`` = 旧路径 (单一窗口聚合)."""

    malformed_decisions: int = 0
    """ABL-N2 (2026-09-30 钱侧收口): **本实验**缺/畸 ``variant`` 的 decision 记录数
    —— 丢弃不聚合 (原 ``or "champion"`` 默认归 champion 会污染 champion 基线),
    只在此计数供报告核对。按 ``experiment_id`` 归属 (与本报告同实验口径);
    缺 ``experiment_id`` 的畸记录归不到任何实验, 由 builder 侧 warning 留痕。"""

    def to_dict(self) -> dict[str, Any]:
        # asdict() 自带级联, 但 ABDayBucket 的 @property 不会被 asdict 序列化 →
        # 手动 to_dict 保持 markdown / json 字段一致.
        return {
            "experiment_id": self.experiment_id,
            "generated_at": self.generated_at,
            "period_start": self.period_start,
            "period_end": self.period_end,
            "total_decisions": self.total_decisions,
            "total_outcomes": self.total_outcomes,
            "variants": [asdict(v) for v in self.variants],
            "forced_reasons": dict(self.forced_reasons),
            "by_day": [d.to_dict() for d in self.by_day],
            "days": self.days,
            "malformed_decisions": self.malformed_decisions,
        }

    def find_variant(self, variant: ABVariant) -> ABVariantStats | None:
        for v in self.variants:
            if v.variant == variant:
                return v
        return None


# ──────────────────────────────────────────────────────────────────────────────
# Internal accumulator
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class _VariantAcc:
    variant: ABVariant
    n_decisions: int = 0
    decision_ids: set[str] = field(default_factory=set)
    n_outcomes: int = 0
    n_success: int = 0
    n_errors: int = 0
    pnls: list[float] = field(default_factory=list)
    latencies: list[float] = field(default_factory=list)
    error_samples: dict[str, int] = field(default_factory=dict)
    # C3-C03 (2026-09-30 钱侧收口): pnl 计价基准标签聚合 (跨臂口径闸用)。
    pnl_bases: set[str] = field(default_factory=set)

    def add_decision(self, dec_id: str) -> None:
        self.n_decisions += 1
        self.decision_ids.add(dec_id)

    def add_outcome(
        self,
        *,
        success: bool,
        pnl: float | None,
        latency_ms: float | None,
        error: str | None,
        pnl_basis: str | None = None,
    ) -> None:
        self.n_outcomes += 1
        if success:
            self.n_success += 1
        else:
            self.n_errors += 1
            if error:
                self.error_samples[error] = self.error_samples.get(error, 0) + 1
        if pnl is not None:
            with contextlib.suppress(TypeError, ValueError):
                self.pnls.append(float(pnl))
        if latency_ms is not None:
            with contextlib.suppress(TypeError, ValueError):
                self.latencies.append(float(latency_ms))
        # C3-C03: 口径标签随回报透传聚合 (空串/None 不计)。
        if pnl_basis:
            self.pnl_bases.add(str(pnl_basis))

    def to_stats(self) -> ABVariantStats:
        out = ABVariantStats(variant=self.variant)
        out.n_decisions = self.n_decisions
        out.n_outcomes = self.n_outcomes
        out.n_success = self.n_success
        out.n_errors = self.n_errors
        if self.n_outcomes > 0:
            out.win_rate = self.n_success / self.n_outcomes
        if self.pnls:
            out.avg_pnl = statistics.fmean(self.pnls)
            out.sum_pnl = sum(self.pnls)
        if self.latencies:
            out.latency_ms_p50 = _percentile(self.latencies, 50)
            out.latency_ms_p99 = _percentile(self.latencies, 99)
            out.latency_ms_max = float(max(self.latencies))
        if self.pnl_bases:
            out.pnl_bases = sorted(self.pnl_bases)
        if self.error_samples:
            top = sorted(self.error_samples.items(), key=lambda kv: -kv[1])[:5]
            out.sample_error_msgs = [f"{msg} (x{cnt})" for msg, cnt in top]
        return out


# _percentile 已收敛到 common/num_utils.percentile_linear (顶部 import as 接线,
# R8 B 线残留清偿 2026-09-22); 防新副本 tripwire 见
# tests/audit_regression/test_exec_debt_c1_arch_r8_20260922.py。


# ──────────────────────────────────────────────────────────────────────────────
# Builder
# ──────────────────────────────────────────────────────────────────────────────


class ABReportBuilder:
    """按 experiment_id 拆分, 每实验生成一份 :class:`ABReport`."""

    def __init__(self) -> None:
        # experiment_id → variant → _VariantAcc
        self._exp_variant: dict[str, dict[ABVariant, _VariantAcc]] = {}
        # decision_id → (experiment_id, variant)  (轻量 join 索引)
        self._dec_index: dict[str, tuple[str, ABVariant]] = {}
        # Sprint 2-C followup: decision_id → decision_ts (outcome 落 daily bucket 用)
        self._dec_ts: dict[str, float] = {}
        # experiment_id → forced_reason → count
        # C8-15 (2026-09-30 钱侧收口): 改存 (ts, reason) 逐条记录 —— build()
        # 全期聚合不变; build_with_days() 按窗口裁切, 消除「全期计数冒充窗口计数」。
        self._forced: dict[str, list[tuple[float, str]]] = {}
        # experiment_id → (min_ts, max_ts)
        self._period: dict[str, tuple[float, float]] = {}
        # ABL-N2: 缺/畸 variant 的 decision 计数 (丢弃不聚合)。
        # 独立审计 2026-09-30 (#6799 复核): 按 experiment_id 分桶 —— 原全局单计数
        # 被盖到每个实验的报告上, 干净实验会背上别人的畸记录 (错归属)。
        self._malformed_by_exp: dict[str, int] = {}
        # 全局 totals
        self._total_decisions = 0
        self._total_outcomes = 0
        # Sprint 2-C followup: experiment_id → day_iso → ABDayBucket (永久累积).
        self._daily: dict[str, dict[str, ABDayBucket]] = {}
        # 单 variant 单日的 latency 列表 (p99 计算用), key=(eid, day_iso, variant).
        self._daily_lat: dict[tuple[str, str, ABVariant], list[float]] = {}
        # ABL-N3 (2026-09-30 钱侧收口): 单 variant 单日的非 None pnl 计数,
        # key 同上 —— days 路径 avg_pnl 分母改用 pnl 计数 (对齐 to_stats 的
        # fmean 语义), 不把 None 回报当 0 摊薄均值。
        self._daily_pnl_n: dict[tuple[str, str, ABVariant], int] = {}
        # C3-C03: 单 variant 单日的 pnl_basis 集合 (days 窗口口径闸用)。
        self._daily_bases: dict[tuple[str, str, ABVariant], set[str]] = {}

    # ──────────────────────────────────────────────────────────────
    # 输入
    # ──────────────────────────────────────────────────────────────

    def feed_decision(self, decision: ABDecision | dict[str, Any]) -> None:
        d = decision.to_dict() if isinstance(decision, ABDecision) else dict(decision)
        eid = d.get("experiment_id") or ""
        # ABL-N2 (2026-09-30 钱侧收口): 缺/畸 variant 不得默认归 champion ——
        # 丢弃并按 experiment_id 计数 (malformed_decisions), 不污染 champion 基线。
        variant = d.get("variant")
        if variant not in ("champion", "candidate"):
            self._malformed_by_exp[eid] = self._malformed_by_exp.get(eid, 0) + 1
            if not eid:
                # 无 experiment_id ⇒ 归不到任何实验报告, 显式留痕避免静默消失。
                logger.warning(
                    "ab report: decision 缺/畸 variant=%r 且无 experiment_id, "
                    "不计入任何实验的 malformed_decisions (归属不可得)",
                    variant,
                )
            return
        variant = cast(ABVariant, variant)
        dec_id = d.get("decision_id") or ""
        ts = float(d.get("ts") or 0.0)
        self._total_decisions += 1
        v_map = self._exp_variant.setdefault(eid, {})
        acc = v_map.get(variant)
        if acc is None:
            acc = _VariantAcc(variant=variant)
            v_map[variant] = acc
        acc.add_decision(dec_id)
        if dec_id:
            self._dec_index[dec_id] = (eid, variant)
            if ts > 0:
                self._dec_ts[dec_id] = ts
        if ts > 0:
            lo, hi = self._period.get(eid, (ts, ts))
            self._period[eid] = (min(lo, ts), max(hi, ts))
            self._daily_add_decision(eid, _ts_to_day_iso(ts), variant)
        fr = d.get("forced_reason") or ""
        if fr:
            # C8-15: 逐条存 (ts, reason); ts<=0 的记录仅 build() 全期聚合可见。
            self._forced.setdefault(eid, []).append((ts, str(fr)))

    def feed_outcome(self, outcome: ABOutcome | dict[str, Any]) -> None:
        o = outcome.to_dict() if isinstance(outcome, ABOutcome) else dict(outcome)
        dec_id = o.get("decision_id") or ""
        if not dec_id or dec_id not in self._dec_index:
            # outcome 没有 decision (decision 滚到旧文件 / 跨进程缺失) → 跳过
            return
        eid, variant = self._dec_index[dec_id]
        acc = self._exp_variant.get(eid, {}).get(variant)
        if acc is None:
            return
        self._total_outcomes += 1
        success = bool(o.get("success"))
        pnl = o.get("pnl")
        latency_ms = o.get("latency_ms")
        pnl_basis = o.get("pnl_basis")
        acc.add_outcome(
            success=success,
            pnl=pnl,
            latency_ms=latency_ms,
            error=o.get("error"),
            pnl_basis=pnl_basis,
        )
        # Sprint 2-C followup: outcome 落到 decision 所在那一天 (跨日 outcome 也归属 decision day).
        dec_ts = self._dec_ts.get(dec_id)
        if dec_ts is not None and dec_ts > 0:
            self._daily_add_outcome(
                eid,
                _ts_to_day_iso(dec_ts),
                variant,
                success=success,
                pnl=pnl,
                latency_ms=latency_ms,
                pnl_basis=pnl_basis,
            )

    def feed_journal(self, journal: ABJournal) -> None:
        for d in journal.decisions():
            self.feed_decision(d)
        for o in journal.outcomes():
            self.feed_outcome(o)

    def feed_paths(
        self,
        paths: Iterable[str | Path],
        *,
        since_ts: float | None = None,
        until_ts: float | None = None,
    ) -> None:
        """读取 JSONL — 两遍法 (C3-C05, 2026-09-30 钱侧收口).

        第一遍全部 ``decision`` 建 join 索引, 第二遍全部 ``outcome`` 落聚合 —
        与 cli.py ``verify`` 的口径对齐。原实现按出现顺序单遍处理, 在
        「decision 在旧轮转文件、outcome 在新 base 文件」的跨轮转场景下,
        outcome 先到时 join 失败被静默丢弃 (轮转文件在路径序上可能排在
        base 之后)。未知 kind 第一遍告警一次, 第二遍静默跳过。
        """
        path_list = list(paths)
        for p in path_list:
            for rec in iter_journal_lines(p, since_ts=since_ts, until_ts=until_ts):
                kind = rec.get("kind")
                if kind == "decision":
                    self.feed_decision(rec)
                elif kind != "outcome":
                    logger.warning("ab journal 未知 kind: %r (跳过)", kind)
        for p in path_list:
            for rec in iter_journal_lines(p, since_ts=since_ts, until_ts=until_ts):
                kind = rec.get("kind")
                if kind == "outcome":
                    self.feed_outcome(rec)

    # ──────────────────────────────────────────────────────────────
    # 输出
    # ──────────────────────────────────────────────────────────────

    def _aggregate_forced(
        self,
        experiment_id: str,
        *,
        lo: float | None = None,
        hi_excl: float | None = None,
    ) -> dict[str, int]:
        """C8-15: forced_reason 计数聚合 — ``lo/hi_excl`` 均给定时按窗口裁切
        (要求 ts>0 且 ``lo <= ts < hi_excl``); 均为 None 时全期 (含无 ts 记录)。"""
        out: dict[str, int] = {}
        windowed = lo is not None or hi_excl is not None
        for ts, fr in self._forced.get(experiment_id, []):
            if windowed and (
                ts <= 0
                or ts < (lo if lo is not None else 0.0)
                or ts >= (hi_excl if hi_excl is not None else float("inf"))
            ):
                continue
            out[fr] = out.get(fr, 0) + 1
        return out

    def build(self, experiment_id: str) -> ABReport:
        v_map = self._exp_variant.get(experiment_id, {})
        variants_out: list[ABVariantStats] = []
        # 保证 champion / candidate 顺序固定 (即使其中一个无数据)
        for variant in ("champion", "candidate"):
            if variant in v_map:
                variants_out.append(v_map[variant].to_stats())
        lo, hi = self._period.get(experiment_id, (0.0, 0.0))
        total_decs = sum(v.n_decisions for v in v_map.values())
        total_outs = sum(v.n_outcomes for v in v_map.values())
        return ABReport(
            experiment_id=experiment_id,
            generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
            period_start=lo,
            period_end=hi,
            total_decisions=total_decs,
            total_outcomes=total_outs,
            variants=variants_out,
            forced_reasons=self._aggregate_forced(experiment_id),
            malformed_decisions=self._malformed_by_exp.get(experiment_id, 0),
        )

    def build_all(self) -> list[ABReport]:
        return [self.build(eid) for eid in sorted(self._exp_variant.keys())]

    # ──────────────────────────────────────────────────────────────
    # Sprint 2-C followup: 多日窗口 + by_day
    # ──────────────────────────────────────────────────────────────

    def _daily_add_decision(self, eid: str, day_iso: str, variant: ABVariant) -> None:
        by_day = self._daily.setdefault(eid, {})
        bucket = by_day.get(day_iso)
        if bucket is None:
            bucket = ABDayBucket(day_iso=day_iso)
            by_day[day_iso] = bucket
        if variant == "champion":
            bucket.champion_decisions += 1
        else:
            bucket.candidate_decisions += 1

    def _daily_add_outcome(
        self,
        eid: str,
        day_iso: str,
        variant: ABVariant,
        *,
        success: bool,
        pnl: Any,
        latency_ms: Any,
        pnl_basis: Any = None,
    ) -> None:
        by_day = self._daily.setdefault(eid, {})
        bucket = by_day.get(day_iso)
        if bucket is None:
            bucket = ABDayBucket(day_iso=day_iso)
            by_day[day_iso] = bucket
        if variant == "champion":
            bucket.champion_outcomes += 1
            if success:
                bucket.champion_wins += 1
            if pnl is not None:
                with contextlib.suppress(TypeError, ValueError):
                    bucket.champion_sum_pnl += float(pnl)
                    # ABL-N3: 分母计数与 sum 同口径 —— 仅 float() 成功的 pnl 计入。
                    self._daily_pnl_n[(eid, day_iso, "champion")] = (
                        self._daily_pnl_n.get((eid, day_iso, "champion"), 0) + 1
                    )
        else:
            bucket.candidate_outcomes += 1
            if success:
                bucket.candidate_wins += 1
            if pnl is not None:
                with contextlib.suppress(TypeError, ValueError):
                    bucket.candidate_sum_pnl += float(pnl)
                    self._daily_pnl_n[(eid, day_iso, "candidate")] = (
                        self._daily_pnl_n.get((eid, day_iso, "candidate"), 0) + 1
                    )
        # C3-C03: 口径标签按 (experiment, decision_day, variant) 聚合。
        if pnl_basis:
            self._daily_bases.setdefault((eid, day_iso, variant), set()).add(str(pnl_basis))
        if latency_ms is not None:
            try:
                lat = float(latency_ms)
                self._daily_lat.setdefault((eid, day_iso, variant), []).append(lat)
            except (TypeError, ValueError):
                logger.debug("latency 转 float 失败, 不纳入 p99: %r", latency_ms, exc_info=True)
                pass

    def _finalize_daily_latency(self, eid: str) -> None:
        """把 daily latency list 转成 p99 写回 bucket (单次操作, 调用一次即可)."""
        by_day = self._daily.get(eid, {})
        for day_iso, bucket in by_day.items():
            ch_lat = self._daily_lat.get((eid, day_iso, "champion"))
            cd_lat = self._daily_lat.get((eid, day_iso, "candidate"))
            if ch_lat:
                bucket.champion_latency_p99 = _percentile(ch_lat, 99)
            if cd_lat:
                bucket.candidate_latency_p99 = _percentile(cd_lat, 99)

    def build_with_days(
        self,
        experiment_id: str,
        *,
        days: int = 7,
        until_ts: float | None = None,
    ) -> ABReport:
        """以 ``until_ts`` 为右界 (含), 回看 ``days`` 天的滑动窗口报告.

        - ``until_ts`` 默认为 ``datetime.now(UTC)`` (即今日 UTC)
        - 窗口左界 = ``until_ts - days * SEC_PER_DAY`` (含)
        - ``by_day`` 按日升序, 含**所有**窗口内的 UTC 日 (即使该日 0 决策也填零桶)
        - ``variants`` 字段为窗口内累积聚合 (与 :meth:`build` 一致但限定窗口)

        日划分按 UTC 日历日 (``YYYY-MM-DD``). 因此跨时区运维同学读 markdown 时
        要注意 "day_iso=2026-05-19" 指的是 UTC 00:00 ~ 24:00.
        """
        if days < 1:
            raise ValueError(f"days 必须 ≥1, got {days}")
        now_ts = float(until_ts) if until_ts is not None else datetime.now(UTC).timestamp()
        # 窗口右界对齐当日 00:00 + days 天 (含今日)
        until_day_start = _day_start_epoch(now_ts)
        since_ts = until_day_start - (days - 1) * SEC_PER_DAY
        until_ts_excl = until_day_start + SEC_PER_DAY  # 不含
        # 收集已有 by_day, 裁切到窗口
        self._finalize_daily_latency(experiment_id)
        existing = self._daily.get(experiment_id, {})
        by_day: list[ABDayBucket] = []
        day_iso_set: list[str] = []
        for i in range(days):
            day_start = since_ts + i * SEC_PER_DAY
            day_iso = _ts_to_day_iso(day_start)
            day_iso_set.append(day_iso)
            bucket = existing.get(day_iso)
            if bucket is None:
                bucket = ABDayBucket(day_iso=day_iso)
            by_day.append(bucket)
        # 用 from_paths 路径如果跑过两遍, _daily 里可能有更早 / 更晚的日子, 不进 by_day.
        # variants 字段重新基于窗口内 daily 累加 (不读 _exp_variant — 那是全期累积).
        win_acc: dict[ABVariant, _VariantAcc] = {
            "champion": _VariantAcc(variant="champion"),
            "candidate": _VariantAcc(variant="candidate"),
        }
        # 把 by_day 累成 variant 总和 (counts/pnl); latency p99 用窗口全期重算.
        win_lat: dict[ABVariant, list[float]] = {"champion": [], "candidate": []}
        for b in by_day:
            win_acc["champion"].n_decisions += b.champion_decisions
            win_acc["champion"].n_outcomes += b.champion_outcomes
            win_acc["champion"].n_success += b.champion_wins
            win_acc["champion"].n_errors += b.champion_outcomes - b.champion_wins
            win_acc["candidate"].n_decisions += b.candidate_decisions
            win_acc["candidate"].n_outcomes += b.candidate_outcomes
            win_acc["candidate"].n_success += b.candidate_wins
            win_acc["candidate"].n_errors += b.candidate_outcomes - b.candidate_wins
        # latency / pnl 列表用 _exp_variant 全期数据 (decisions ts 在窗口内的 outcome 才纳入).
        for variant in ("champion", "candidate"):
            acc_all = self._exp_variant.get(experiment_id, {}).get(variant)
            if acc_all is None:
                continue
            # 注: 我们没有按 outcome 单粒度记录 ts, _exp_variant.pnls 是全期 list.
            # 限制窗口的最稳办法是基于 dec_id → dec_ts join, 但 _VariantAcc 没存 outcome-ts.
            # 妥协: 窗口的 sum_pnl / avg_pnl 用 daily 累积 (分母为窗口内非 None pnl
            # 计数, ABL-N3 2026-09-30 对齐 to_stats 的 fmean 语义 —— None 回报不摊薄
            # 均值, 也不冒充 0); 窗口的 p99 latency 用 daily latency 合并 (准确,
            # 因为 _daily_lat 已经按 day 拆).
            for i in range(days):
                day_iso = day_iso_set[i]
                lat_list = self._daily_lat.get((experiment_id, day_iso, variant))
                if lat_list:
                    win_lat[variant].extend(lat_list)
        # 注入回 variants
        variants_out: list[ABVariantStats] = []
        for variant in (VARIANT_CHAMPION, VARIANT_CANDIDATE):
            acc = win_acc[variant]
            sum_pnl = (
                sum(b.champion_sum_pnl for b in by_day)
                if variant == "champion"
                else sum(b.candidate_sum_pnl for b in by_day)
            )
            # ABL-N3: 窗口内非 None pnl 计数 (跨日求和)。
            pnl_n = sum(
                self._daily_pnl_n.get((experiment_id, day_iso_set[i], variant), 0)
                for i in range(days)
            )
            stats = ABVariantStats(variant=variant)
            stats.n_decisions = acc.n_decisions
            stats.n_outcomes = acc.n_outcomes
            stats.n_success = acc.n_success
            stats.n_errors = acc.n_errors
            if acc.n_outcomes > 0:
                stats.win_rate = acc.n_success / acc.n_outcomes
                if pnl_n > 0:
                    stats.avg_pnl = sum_pnl / pnl_n
                stats.sum_pnl = sum_pnl
            # C3-C03: 窗口内口径标签 union (跨日)。
            win_bases: set[str] = set()
            for i in range(days):
                win_bases |= self._daily_bases.get((experiment_id, day_iso_set[i], variant), set())
            if win_bases:
                stats.pnl_bases = sorted(win_bases)
            lat = win_lat[variant]
            if lat:
                stats.latency_ms_p50 = _percentile(lat, 50)
                stats.latency_ms_p99 = _percentile(lat, 99)
                stats.latency_ms_max = float(max(lat))
            variants_out.append(stats)
        # C8-15 (2026-09-30 钱侧收口): forced_reasons 按报告窗口 [since_ts,
        # until_ts_excl) 裁切计数 —— decision 记录自带 ts (feed_decision 处可得),
        # 原实现拿全期计数冒充窗口计数 (注释自认「近似」), 现消除。
        forced = self._aggregate_forced(experiment_id, lo=since_ts, hi_excl=until_ts_excl)
        return ABReport(
            experiment_id=experiment_id,
            generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
            period_start=since_ts,
            period_end=until_ts_excl - 1,
            total_decisions=sum(v.n_decisions for v in variants_out),
            total_outcomes=sum(v.n_outcomes for v in variants_out),
            variants=variants_out,
            forced_reasons=forced,
            by_day=by_day,
            days=days,
            malformed_decisions=self._malformed_by_exp.get(experiment_id, 0),
        )

    # ──────────────────────────────────────────────────────────────
    # 便捷工厂
    # ──────────────────────────────────────────────────────────────

    @classmethod
    def from_journal(
        cls,
        journal: ABJournal,
        *,
        experiment_id: str | None = None,
    ) -> list[ABReport] | ABReport:
        b = cls()
        b.feed_journal(journal)
        if experiment_id is not None:
            return b.build(experiment_id)
        return b.build_all()

    @classmethod
    def from_paths(
        cls,
        paths: Iterable[str | Path],
        *,
        experiment_id: str | None = None,
        since_ts: float | None = None,
        until_ts: float | None = None,
    ) -> list[ABReport] | ABReport:
        b = cls()
        b.feed_paths(paths, since_ts=since_ts, until_ts=until_ts)
        if experiment_id is not None:
            return b.build(experiment_id)
        return b.build_all()

    @classmethod
    def from_paths_days(
        cls,
        paths: Iterable[str | Path],
        *,
        experiment_id: str,
        days: int = 7,
        until_ts: float | None = None,
    ) -> ABReport:
        """Sprint 2-C followup: 读 JSONL → 多日窗口报告.

        与 :meth:`from_paths` 区别:
        - 必须指定 ``experiment_id`` (单实验报告)
        - 返回的 ABReport 含 ``by_day`` + ``days``
        - 内部按日切桶, 适合 7 日 markdown 报告
        """
        b = cls()
        # 不传 since/until 给 feed_paths — 全期读取, build_with_days 再裁切
        # (这样跨日 outcome 也能 join 到对应 decision day).
        b.feed_paths(paths)
        return b.build_with_days(experiment_id, days=days, until_ts=until_ts)


# ──────────────────────────────────────────────────────────────────────────────
# Sprint 2-C followup: markdown / SLO 输出
# ──────────────────────────────────────────────────────────────────────────────


def _ts_to_day_iso(ts: float) -> str:
    """epoch 秒 → UTC ``YYYY-MM-DD``."""
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d")


def _day_start_epoch(ts: float) -> float:
    """epoch 秒 → 当日 UTC 00:00 的 epoch 秒."""
    dt = datetime.fromtimestamp(ts, tz=UTC)
    day_start = datetime(dt.year, dt.month, dt.day, tzinfo=UTC)
    return day_start.timestamp()


__all__ = [
    "ABDayBucket",
    "ABReport",
    "ABReportBuilder",
    "ABVariantStats",
]
