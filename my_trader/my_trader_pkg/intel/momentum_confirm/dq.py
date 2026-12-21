"""动能确认 DQ 闸 (SPEC v2 §5.2, P0-2) —— 数据质量校验, degraded 拒绝开仓.

D-6 教训 (2026-09): 候选域连续 3 个交易日读取陈旧 1d 数据 (末根停在
09-07) 且全链静默 —— 根因是「链上没有任何一处回答『我读的是哪一天的
数据』」。本模块只做判定 (纯函数, 无 IO), 落盘与拒绝开仓由 pool_chain
侧执行: 初级池落盘带 ``dq`` 块与 ``last_bar_day``, 系列池快照见 degraded
即置空 (note=dq_degraded), 心跳带 dq 状态。

degraded 语义 = 当日不产生任何买入候选 (fail-closed), 但池文件仍落盘
(含实际取到的数据), 供运维诊断 —— 不因数据坏而假装无事, 也不因数据坏
而丢失诊断现场。
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DqRule:
    """单条 DQ 规则判定结果 (id 受控枚举: DQ-1/DQ-2/DQ-3/DQ-CAL)."""

    id: str
    passed: bool
    value: Any
    expect: Any = None

    def as_dict(self) -> dict[str, Any]:
        return {"id": self.id, "pass": self.passed, "value": self.value, "expect": self.expect}


@dataclass(frozen=True)
class DqVerdict:
    """DQ 总判定: status ∈ {"ok", "degraded"}, 任一规则失败即 degraded."""

    status: str
    rules: tuple[DqRule, ...]
    last_bar_day: str  # 实际取到的末根交易日 (iso, 未知为 "")
    expect_bar_day: str  # 期望的上一交易日 (iso, 未知为 "")

    @property
    def ok(self) -> bool:
        return self.status == "ok"

    def payload(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "expect_bar_day": self.expect_bar_day,
            "last_bar_day": self.last_bar_day,
            "rules": [r.as_dict() for r in self.rules],
        }


def expect_bar_day(today: _dt.date) -> _dt.date | None:
    """上一交易日 (交易日历权威, 返回 None 表示日历完全不可用).

    ``previous_trading_day`` 自身不抛异常 (日历失败按工作日近似), 此处再兜
    一层 import 失败; None 由 check_data_quality 的 DQ-CAL 规则转为 degraded
    (fail-closed: 无法校验新鲜度即不交易)。
    """
    try:
        from my_trader_pkg.market.trading_session import previous_trading_day

        return previous_trading_day(today)
    except Exception:
        return None


def check_data_quality(
    *,
    expect_bar_day: _dt.date | None,
    last_bar_day: _dt.date | None,
    universe_n: int,
    covered_n: int,
    fresh_n: int,
    candidates_n: int,
    prev_candidates_n: int | None,
    coverage_min: float = 0.99,
    fresh_ratio_min: float = 0.90,
    candidates_floor_ratio: float = 0.5,
) -> DqVerdict:
    """DQ 判定 (纯函数).

    - DQ-CAL: 交易日历不可用 → degraded (无此规则则永远拿不到期望日);
    - DQ-2 (源覆盖率): covered_n / universe_n >= coverage_min;
    - DQ-3 (新鲜度): 末根众数日 == 上一交易日 且 新鲜占比 >= fresh_ratio_min
      (两者任一不满足即 degraded —— 全体停更与部分停更都要抓);
    - DQ-1 (候选域环比): candidates_n >= prev_candidates_n × candidates_floor_ratio
      (前值缺失/不可读时跳过本规则, 不误杀首日)。
    """
    exp_iso = expect_bar_day.isoformat() if expect_bar_day else ""
    last_iso = last_bar_day.isoformat() if last_bar_day else ""
    rules: list[DqRule] = []

    if expect_bar_day is None:
        rules.append(DqRule("DQ-CAL", False, None, "previous_trading_day 不可用"))

    cov = covered_n / universe_n if universe_n > 0 else 0.0
    rules.append(DqRule("DQ-2", cov >= coverage_min, round(cov, 4), coverage_min))

    if expect_bar_day is not None and covered_n > 0:
        fresh_ratio = fresh_n / covered_n
        rules.append(
            DqRule(
                "DQ-3",
                last_bar_day == expect_bar_day and fresh_ratio >= fresh_ratio_min,
                {"last_bar_day": last_iso, "fresh_ratio": round(fresh_ratio, 4)},
                {"last_bar_day": exp_iso, "fresh_ratio_min": fresh_ratio_min},
            )
        )

    if prev_candidates_n is not None and prev_candidates_n > 0:
        floor = prev_candidates_n * candidates_floor_ratio
        rules.append(DqRule("DQ-1", candidates_n >= floor, candidates_n, round(floor, 1)))

    status = "ok" if all(r.passed for r in rules) else "degraded"
    return DqVerdict(
        status=status, rules=tuple(rules), last_bar_day=last_iso, expect_bar_day=exp_iso
    )


__all__ = ["DqRule", "DqVerdict", "check_data_quality", "expect_bar_day"]
