"""intel 信号池闸 (股票池 × NT 回测整合 SPEC 20260825 §8).

信号消费侧把「信号 ∩ 当日池 = 可交易信号集合」: 回测日 T 的信号只允许
落在 pool_series(trade_date=T) 成员内 —— 策略代码零改动, 池约束在数据层
落地。fail-visible: 池序列缺失时当日信号全部拦下并标注 pool_missing,
禁止静默按全市场跑完出结论 (SPEC 设计原则 5)。

降级重建日 (股票池全域逐行精读审计 F-14, 2026-09-13): 三级降级里
``universe_backfill`` 用**全可投域**当「池」→ 降级日 pool_n 数千且
``pool_missing=False``, 「池是否带来超额」的对照结论被静默稀释。现**载体层日**
(:data:`DEGRADED_LAYERS`, 即「全市场当池」这一病理) **默认与 ``pool_missing``
同向全拦**; 需纳入研究时显式 ``allow_degraded=True`` (meta 标
``degraded_included=True``, 报告须据此声明)。缺可信历史输入的近似回放也需要显式
纳入，其成员仍来自回放批链。其余降级口径按 SPEC 20260825 §7.2
的既定机制**披露而非拦阻**: 二级降级 ``admission_replay`` (池仍来自真实准入
留痕) 与 ``universe_ok=0`` (可投域重建失败) 只落 ``meta["sources"]`` /
``meta["true_pool"]`` / ``meta["universe_ok"]`` 供报告逐日列示。

确定性: 纯过滤无 LLM; 无副作用 (只读池序列表)。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from my_trader_pkg.intel.pool_series import TRUE_POOL_SOURCE, is_approximate_replay

# 降级载体层: rebuild_pool_series 的第三级降级 (universe_backfill) 以该层写入
# 全可投域 —— 默认成员并集必须剔除, 否则「池」= 全市场 (F-14)。
DEGRADED_LAYERS: tuple[str, ...] = ("universe",)


def _row_degraded(row: dict[str, Any]) -> bool:
    """逐行降级判据：全可投域载体及缺历史决策输入的近似回放均需显式纳入。

    全可投域载体使用 ``layer="universe"``，近似回放使用独立的 ``source``。
    全可投域载体的既有契约如下。

    - **触发条件（可判定）**: ``universe_backfill`` 是 ``rebuild_pool_series.rebuild_day``
      auto 阶梯的**第三级**，仅在 L1 ``replay_chain`` **与** L2 ``admission_replay``
      **双双抛异常**时才可达（逐级回落，错误经 ``degraded_from`` 带回）。
    - **本条是预防性收口，不是事故后修复**（2026-09-18 更正措辞）: 原始审计
      `docs/audit-archive/batch-20260930/股票池全域逐行精读审计_复核与修复报告_20260912.md` §1.3「不修理由」栏
      对 F-14 的判定是 **「未发作」** —— 「``universe_backfill`` 稀释**从未发生**
      （生产 17 天全 ``replay_chain``）」，当时建议业主裁决「降级日是否默认全拦」后再改；
      本防护即该裁决的落地。**截至 2026-09-18 复核仍为零实例**
      （``pool_series`` 21 天 / 2101 行：``layer`` 仅 ``primary``/``auction_watch``、
      ``source`` 全 ``replay_chain``、``universe_backfill`` 与 ``layer='universe'`` 均 0 命中）。
      ⇒ **不得据本条声称「曾发生降级稀释事故」**（原注释写作「实测危害」，属结论强度
      超出证据强度，会让后续审计误判为历史事故，已按三档口径纠正为「可达机制」）。

    - ``admission_replay`` (二级降级): 池仍来自当日真实准入留痕, 是合法研究口径
      (仓内 ``test_audit_lt_mt_seams_20260910`` 等直接用 ``rebuild_admission``
      构建回测日), 故不拦 —— 只落 ``meta["sources"]`` / ``meta["true_pool"]``;
    - ``universe_ok=0`` (可投域重建失败): SPEC 20260825 §7.2 对该情形的既定机制是
      **逐日列示口径构成**(披露)而非拦阻, 故只落 ``meta["universe_ok"]``, 不默认拦。

    同一天由一次 ``replace_date`` 单事务写入、口径全日一致 (``pool_series.summary``
    同款前提), 故「任一行降级 ⇒ 该日降级」与逐行汇总等价, 不依赖
    ``MAX(source)`` 这类字典序近似。
    """
    return str(row.get("layer") or "") in DEGRADED_LAYERS or is_approximate_replay(row)


@dataclass(frozen=True)
class GateResult:
    """过滤结果: df_in (池内) / df_out (池外或无法对齐) / meta (口径)."""

    df_in: pd.DataFrame
    df_out: pd.DataFrame
    meta: dict[str, Any] = field(default_factory=dict)


def plain_code_of(instrument_id: str) -> str | None:
    """``600000.SH`` / ``sh600000`` → ``600000``; 无法解析返回 None.

    DEPRECATED (回测总装 SPEC D-4/F6, 2026-08-31): 存量自写符号转换 ——
    符号/venue 转换权威 = ``adapters.common.code_resolver``。本函数是纯 6 位
    代码对齐 (与 code_resolver 的 venue 路由语义不同, 不迁移), 只服务
    filter_signals 的池代码对齐, 新增转换逻辑禁止在此扩充。

    parquet 的 instrument_id 契约 = ``600000.SH`` (portfolio_simulator 口径);
    qlib 风格 (``sh600000``) 兜底兼容 (nt_backtest 双向转换的对称侧)。
    """
    s = str(instrument_id).strip()
    if not s:
        return None
    parts = s.split(".")
    if len(parts) == 2:
        code = parts[0]
        return code if code.isdigit() and len(code) == 6 else None
    if len(s) == 8 and s[:2].lower() in ("sh", "sz", "bj") and s[2:].isdigit():
        return s[2:]
    return None


def filter_signals(
    day: _dt.date | str,
    df: pd.DataFrame,
    series_store: Any,
    *,
    score_col: str = "score",
    allow_degraded: bool = False,
) -> GateResult:
    """按当日池过滤信号截面. 返回 GateResult(df_in, df_out, meta).

    df 列契约与 data/alpha/<model_id>/<date>.parquet 一致 (instrument_id +
    分数列); 池代码 6 位, 经 plain_code_of 对齐。当日池序列缺失 → 全部进
    df_out 且 meta.pool_missing=True (保守不交易); 当日池为空 → 合法空池
    (df_in 空, meta.pool_n=0, 不标 missing)。

    降级重建日：默认拦下全可投域载体和缺历史决策输入的近似回放，
    并记录 ``meta.degraded=True``。``allow_degraded=True`` 时按对应来源取成员，
    ``meta.degraded_included=True`` 供报告标注。其余降级口径按 SPEC 20260825
    §7.2 披露不拦: ``admission_replay`` / ``universe_ok=0`` 落
    ``meta["sources"]`` / ``meta["true_pool"]`` / ``meta["universe_ok"]``。
    """
    if "instrument_id" not in df.columns:
        raise ValueError("信号 df 缺少 instrument_id 列")
    td = str(day)[:10]  # date 与 pd.Timestamp 统一取 YYYY-MM-DD (Timestamp 的 isoformat 带时间分量)
    day_rows = series_store.members(td)
    # 单日点查判存在 (无参 dates() 是升序 LIMIT 截断的全表快照, 库超过
    # limit 日后新日期会全部误标 pool_missing → 组 a 全拦出系统性假差异)
    known = bool(series_store.dates(start=td, end=td))
    degraded = any(_row_degraded(r) for r in day_rows)
    sources = sorted({str(r.get("source") or "") for r in day_rows})
    meta: dict[str, Any] = {
        "pool_n": len({str(r.get("code")) for r in day_rows}),
        "pool_missing": not known,
        "degraded": degraded,
        "degraded_included": bool(degraded and allow_degraded),
        # 逐日口径构成 (报告层须据此声明「重建口径, 非生产历史照片」); 混合 source
        # 日按集合如实列出, 不做 MAX 字典序近似。
        "sources": sources,
        "true_pool": sources == [TRUE_POOL_SOURCE],
        "universe_ok": all(bool(r.get("universe_ok")) for r in day_rows),
        "unmapped": [],
        "in_n": 0,
        "out_n": 0,
    }
    if not known or (degraded and not allow_degraded):
        meta["out_n"] = int(len(df))
        return GateResult(df.iloc[0:0].copy(), df.copy(), meta)
    if df.empty:
        return GateResult(df.copy(), df.copy(), meta)

    # 已按日判断可用性，取当日全部层的成员并集。
    members = {str(r.get("code")) for r in day_rows}

    codes = df["instrument_id"].map(plain_code_of)
    mask = codes.isin(members)
    unmapped = df.loc[codes.isna(), "instrument_id"].astype(str).tolist()
    df_in = df.loc[mask & codes.notna()].copy()
    df_out = df.loc[~mask | codes.isna()].copy()
    meta["in_n"] = int(len(df_in))
    meta["out_n"] = int(len(df_out))
    meta["unmapped"] = unmapped
    return GateResult(df_in, df_out, meta)


__all__ = ["DEGRADED_LAYERS", "GateResult", "filter_signals", "plain_code_of"]
