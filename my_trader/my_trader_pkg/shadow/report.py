"""ShadowReportBuilder — 影子模型每日报告聚合器 (Phase 4 S4.1, 2026-05-15).

输入
====
- in-memory ``ShadowJournal`` 实例 (实时模式), 或
- 一个 / 多个 ``shadow_predictions.jsonl`` 文件路径 (T+1 / 离线模式)

输出
====
:class:`DailyShadowReport`, 含 per-shadow-version 的:

- ``n_pairs``:      与冠军成功对照的样本数
- ``n_errors``:     影子推理报错的样本数
- ``n_timeouts``:   影子超时的样本数
- ``agreement_*``:  一致率分布 (mean / p50 / p10 / min)
- ``latency_us_*``: 影子延迟分布 (mean / p50 / p99 / max)
- ``avg_bias``:     mean(shadow - champion), 数值场景才有
- ``avg_abs_bias``: mean(|shadow - champion|)

报告可以 ``to_dict()`` 序列化为 JSON, 由 ``/api/shadow/report`` 或
CLI 输出.

性能
====
聚合走纯 Python (无 numpy 强依赖), 单文件 10 万行 ~ 数十 ms 量级.
若日均预测量 > 100k, 调用方应预先按日期切文件 (audit_worm 已按大小轮转).
"""

from __future__ import annotations

import logging
import math
import statistics
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .journal import ShadowJournal, ShadowRecord, iter_journal_lines

# 线性插值百分位 —— 单源收敛 (R8 B 线残留清偿, 2026-09-22): 本地副本与
# ab_live/counterfactual report 三处逐字重复, 归一到 common/num_utils,
# 行为逐字节等价 (函数体为三拷贝共同原文)。
from my_trader_pkg.common.num_utils import percentile_linear as _percentile

# C8-14 (2026-09-30): period 起止的跨偏移 ISO 比较 —— 与 journal_support 的
# 时间窗过滤同源 (解析后按时刻比较, 解析失败回退字典序), 消灭裸字符串
# min/max 对 ``-05:00`` / ``+02:00`` 写法取反的问题。
from my_trader_pkg.common.journal_support import ts_gt, ts_lt

logger = logging.getLogger("hx.shadow.report")


# ──────────────────────────────────────────────────────────────────────────────
# Data classes
# ──────────────────────────────────────────────────────────────────────────────


@dataclass(slots=True)
class ShadowVersionReport:
    """单个影子版本的聚合统计."""

    version_id: str

    n_pairs: int = 0
    n_errors: int = 0
    n_timeouts: int = 0

    agreement_mean: float | None = None
    agreement_p50: float | None = None
    agreement_p10: float | None = None
    agreement_min: float | None = None

    latency_us_mean: float | None = None
    latency_us_p50: float | None = None
    latency_us_p99: float | None = None
    latency_us_max: float | None = None

    avg_bias: float | None = None
    avg_abs_bias: float | None = None
    """shadow - champion 的平均偏差/绝对偏差 (bias = shadow - champion,
    与模块 docstring 及 ``_Acc.consume`` 的 ``s - c`` 口径一致; C4-F7 勘误,
    原文方向写反); 标的为数值时填."""

    sample_error_messages: list[str] = field(default_factory=list)
    """前 N 条不同 error 字符串, 给运维快速定位."""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class DailyShadowReport:
    """每日影子模型对照报告."""

    generated_at: str
    """ISO UTC."""

    period_start: str
    period_end: str

    model_id: str | None
    """如果聚合时锁定单 model_id, 这里给出. None = 跨模型."""

    champion_version_ids: list[str] = field(default_factory=list)
    """期间出现的冠军版本 (常 1 个; 若期间发生 champion 切换会有多个)."""

    total_records: int = 0
    versions: list[ShadowVersionReport] = field(default_factory=list)
    """按 version_id 字典序排序."""

    warnings: list[str] = field(default_factory=list)
    """C4-F5 (2026-09-30): 报告级告警 —— e.g. 零记录 (文件存在但无有效记录,
    可能被时间窗过滤或全部坏行)。``success`` 语义不变, 仅显式提示."""

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        return d

    def find_version(self, version_id: str) -> ShadowVersionReport | None:
        for v in self.versions:
            if v.version_id == version_id:
                return v
        return None


# ──────────────────────────────────────────────────────────────────────────────
# Aggregator state (per-version accumulator)
# ──────────────────────────────────────────────────────────────────────────────


@dataclass
class _Acc:
    version_id: str
    agreements: list[float] = field(default_factory=list)
    latencies_us: list[int] = field(default_factory=list)
    biases: list[float] = field(default_factory=list)
    abs_biases: list[float] = field(default_factory=list)
    n_pairs: int = 0
    n_errors: int = 0
    n_timeouts: int = 0
    error_samples: dict[str, int] = field(default_factory=dict)

    def consume(
        self,
        *,
        champion_pred: Sequence[Any],
        shadow_entry: dict[str, Any],
    ) -> None:
        if shadow_entry.get("timed_out"):
            self.n_timeouts += 1
            err = shadow_entry.get("error") or "shadow timeout"
            self.error_samples[err] = self.error_samples.get(err, 0) + 1
            return
        if shadow_entry.get("error"):
            self.n_errors += 1
            err = str(shadow_entry["error"])
            self.error_samples[err] = self.error_samples.get(err, 0) + 1
            return

        self.n_pairs += 1
        ag = shadow_entry.get("agreement")
        if isinstance(ag, (int, float)) and not math.isnan(float(ag)):
            self.agreements.append(float(ag))
        lat = shadow_entry.get("latency_us")
        if isinstance(lat, (int, float)):
            self.latencies_us.append(int(lat))

        # 偏差: 双方都是数值序列时计算
        shadow_pred = shadow_entry.get("pred") or []
        if not shadow_pred or len(shadow_pred) != len(champion_pred):
            return
        try:
            c_floats = [float(v) for v in champion_pred]
            s_floats = [float(v) for v in shadow_pred]
        except (TypeError, ValueError):
            return
        for c, s in zip(c_floats, s_floats, strict=False):
            self.biases.append(s - c)
            self.abs_biases.append(abs(s - c))

    def to_report(self) -> ShadowVersionReport:
        r = ShadowVersionReport(version_id=self.version_id)
        r.n_pairs = self.n_pairs
        r.n_errors = self.n_errors
        r.n_timeouts = self.n_timeouts
        if self.agreements:
            r.agreement_mean = statistics.fmean(self.agreements)
            r.agreement_p50 = _percentile(self.agreements, 50)
            r.agreement_p10 = _percentile(self.agreements, 10)
            r.agreement_min = min(self.agreements)
        if self.latencies_us:
            r.latency_us_mean = statistics.fmean(self.latencies_us)
            r.latency_us_p50 = _percentile(self.latencies_us, 50)
            r.latency_us_p99 = _percentile(self.latencies_us, 99)
            r.latency_us_max = float(max(self.latencies_us))
        if self.biases:
            r.avg_bias = statistics.fmean(self.biases)
            r.avg_abs_bias = statistics.fmean(self.abs_biases)
        if self.error_samples:
            # 按出现次数倒序前 5
            samples = sorted(self.error_samples.items(), key=lambda kv: -kv[1])[:5]
            r.sample_error_messages = [f"{msg} (x{cnt})" for msg, cnt in samples]
        return r


# _percentile (简单百分位, 线性插值, 0<=q<=100, 与 numpy np.percentile 一致级别)
# 已收敛到 common/num_utils.percentile_linear (顶部 import as 接线,
# R8 B 线残留清偿 2026-09-22); 防新副本 tripwire 见
# tests/audit_regression/test_exec_debt_c1_arch_r8_20260922.py。


# ──────────────────────────────────────────────────────────────────────────────
# Builder
# ──────────────────────────────────────────────────────────────────────────────


class ShadowReportBuilder:
    """从 in-memory journal 或离线 JSONL 文件聚合每日报告."""

    def __init__(self, *, model_id: str | None = None) -> None:
        self._model_id = model_id
        self._accs: dict[str, _Acc] = {}
        self._champion_versions: set[str] = set()
        self._total = 0
        self._period_start: str | None = None
        self._period_end: str | None = None

    # ────────────────────────────────────────────────────────────
    # 输入
    # ────────────────────────────────────────────────────────────

    def feed_record(self, record: ShadowRecord | dict[str, Any]) -> None:
        """喂一条 :class:`ShadowRecord` (或等价 dict). model_id 过滤已应用."""
        rec = record.to_dict() if isinstance(record, ShadowRecord) else dict(record)
        if self._model_id and rec.get("model_id") != self._model_id:
            return
        self._total += 1
        ts = rec.get("ts") or ""
        if ts:
            # C8-14 (2026-09-30): period 起止用跨偏移 ISO 比较 (字典序对
            # ``+02:00`` / ``-05:00`` 写法会取反), 与时间窗过滤同源 helper。
            if self._period_start is None or ts_lt(ts, self._period_start):
                self._period_start = ts
            if self._period_end is None or ts_gt(ts, self._period_end):
                self._period_end = ts
        champ_vid = rec.get("champion_version_id") or ""
        if champ_vid:
            self._champion_versions.add(champ_vid)
        champion_pred = rec.get("champion_pred") or []
        for sh in rec.get("shadows") or []:
            vid = sh.get("version_id")
            if not vid:
                continue
            acc = self._accs.get(vid)
            if acc is None:
                acc = _Acc(version_id=vid)
                self._accs[vid] = acc
            acc.consume(champion_pred=champion_pred, shadow_entry=sh)

    def feed_journal(self, journal: ShadowJournal) -> None:
        """从 in-memory journal 一次性灌入 (常用于实时模式)."""
        for rec in journal.entries():
            self.feed_record(rec)

    def feed_paths(
        self,
        paths: Iterable[str | Path],
        *,
        since_ts: str | None = None,
        until_ts: str | None = None,
    ) -> None:
        """从一个或多个 JSONL 文件聚合 (含轮转后的 ``.1``/``.2`` 备份)."""
        for p in paths:
            for rec in iter_journal_lines(p, since_ts=since_ts, until_ts=until_ts):
                self.feed_record(rec)

    # ────────────────────────────────────────────────────────────
    # 输出
    # ────────────────────────────────────────────────────────────

    def build(self) -> DailyShadowReport:
        versions = [self._accs[k].to_report() for k in sorted(self._accs.keys())]
        report_warnings: list[str] = []
        if self._total == 0:
            # C4-F5 (2026-09-30): 零记录成功报告显式告警 —— 「文件存在但无有效
            # 记录（可能被时间窗过滤或全部坏行）」不再与有数据的报告无差别沉默。
            report_warnings.append("零记录：文件存在但无有效记录（可能被时间窗过滤或全部坏行）")
        return DailyShadowReport(
            generated_at=datetime.now(UTC).isoformat(timespec="seconds"),
            period_start=self._period_start or "",
            period_end=self._period_end or "",
            model_id=self._model_id,
            champion_version_ids=sorted(self._champion_versions),
            total_records=self._total,
            versions=versions,
            warnings=report_warnings,
        )

    # ────────────────────────────────────────────────────────────
    # 便捷工厂
    # ────────────────────────────────────────────────────────────

    @classmethod
    def from_journal(
        cls,
        journal: ShadowJournal,
        *,
        model_id: str | None = None,
    ) -> DailyShadowReport:
        b = cls(model_id=model_id)
        b.feed_journal(journal)
        return b.build()

    @classmethod
    def from_paths(
        cls,
        paths: Iterable[str | Path],
        *,
        model_id: str | None = None,
        since_ts: str | None = None,
        until_ts: str | None = None,
    ) -> DailyShadowReport:
        b = cls(model_id=model_id)
        b.feed_paths(paths, since_ts=since_ts, until_ts=until_ts)
        return b.build()


__all__ = [
    "DailyShadowReport",
    "ShadowReportBuilder",
    "ShadowVersionReport",
]
