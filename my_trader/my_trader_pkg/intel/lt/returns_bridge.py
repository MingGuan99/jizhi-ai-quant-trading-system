"""长线池收益/撮合桥 (从 pit_series 拆出, 2026-09-11 L3 大文件清偿).

拆分只为让 ``pit_series.py`` 回到 1000 行棘轮内; 语义零改动(原样迁移)。
与 ``pit_series`` 的 3 个高层函数(``assert_no_lookahead`` / ``lt_pit_day`` /
``lt_pit_investable_members``)以**函数级惰性 import** 解耦, 避免模块级循环依赖。
"""

from __future__ import annotations

import datetime as _dt
import logging
from typing import Any, Callable, Iterable

from my_trader_pkg.intel.lt._pit_common import (
    LANE,
    PitSeriesError,
    _MIN_SEGMENT_PERIODS,
    _MIN_SEGMENT_SAMPLES,
    _NAV_STEP,
    _RETURN_BASIS,
    _biz_date,
    _canon_layer,
    _finite,
    _mean,
)
from my_trader_pkg.intel.lt.diagnostic_contract import diagnostic_fields

logger = logging.getLogger("intel.lt.returns_bridge")


def _lazy_xtdata() -> Any:
    """惰性 import xtquant (离线/单测注入 returns_fn, 不依赖真包)."""
    try:
        from xtquant import xtdata
    except Exception as exc:
        raise PitSeriesError(
            f"xtquant 不可用, 收益桥需注入 returns_fn(biz_date, code, *, as_of): {exc!r}"
        ) from exc
    return xtdata


def _default_returns_fn(
    biz_date: _dt.date, code: str, *, as_of: _dt.date | None
) -> tuple[float | None, float | None]:
    """默认前向收益 = ``cohort.fwd_returns`` 既有口径 (T+1 开盘→收盘 / T+1→T+5 收盘).

    ``as_of`` 限制可见行情日 (未成熟收益不读取未来行情), 缺省透传 None 时按
    「无截断」处理 —— 桥层强制传系列 end, 不做无截断取数。
    """
    from my_trader_pkg.intel.cohort import fwd_returns

    return fwd_returns(_lazy_xtdata(), biz_date, code, horizon=5, as_of=as_of)


def _nav_curve(rows: list[dict[str, Any]], horizon: str, step: int) -> list[dict[str, Any]]:
    """净值曲线: 按 step 取非重叠信号 (fwd5 = 5 日持有期, 避免重叠窗口重复计收益)。

    注意序列为观测日网格 (稀疏观测日而非连续交易日) —— 非重叠为近似口径, 记入
    ``caveats``, 不当作逐日盯市净值。
    """
    curve: list[dict[str, Any]] = []
    nav = 1.0
    for i, row in enumerate(rows):
        if i % step != 0:
            continue
        nav = round(nav * (1.0 + row["ret"][horizon]), 6)
        curve.append(
            {
                "biz_date": row["biz_date"],
                "nav": nav,
                "ret": row["ret"][horizon],
                "n_evaluable": row["n_evaluable"][horizon],
            }
        )
    return curve


def _segment(daily: list[dict[str, Any]], horizon: str, *, series_ok: bool) -> dict[str, Any]:
    """单段 (层 × 期限) 汇总: 净值曲线 + 可评估样本数 + 诚实样本状态。"""
    evaluated = [row for row in daily if row["ret"][horizon] is not None]
    total = sum(row["n_evaluable"][horizon] for row in evaluated)
    step = _NAV_STEP[horizon]
    curve = _nav_curve(evaluated, horizon, step)
    if len(evaluated) < _MIN_SEGMENT_PERIODS:
        status = "insufficient_history"
        reason = f"可评估信号日 {len(evaluated)} < 门槛 {_MIN_SEGMENT_PERIODS} (历史太短/未成熟)"
    elif total < _MIN_SEGMENT_SAMPLES:
        status = "insufficient_sample"
        reason = f"可评估样本 {total} < 门槛 {_MIN_SEGMENT_SAMPLES} (样本不足不结论)"
    else:
        status = "sufficient_sample"
        reason = ""
    return {
        "horizon": horizon,
        "basis": _RETURN_BASIS[horizon],
        "n_signals": len(daily),
        "n_signals_evaluable": len(evaluated),
        "n_evaluable": total,
        "nav_step": step,
        "nav_curve": curve,
        "nav_points": len(curve),
        "nav_last": curve[-1]["nav"] if curve else None,
        "cum_return": (
            round(curve[-1]["nav"] - 1.0, 6) if curve and status == "sufficient_sample" else None
        ),
        "sample_status": status,
        "sample_reason": reason,
        "series_history_status": "ok" if series_ok else "insufficient_history",
    }


def bridge_lt_returns(
    cfg: Any,
    series: dict[str, Any],
    *,
    returns_fn: Callable[..., tuple[float | None, float | None]] | None = None,
    as_of: _dt.date | str | None = None,
    top_n: int | None = None,
    layers: Iterable[str] | None = None,
) -> dict[str, Any]:
    """收益桥: 序列成员 → 等权/固定规模组合 → 逐日前向收益 → 净值曲线 + 段样本数。

    - ``returns_fn(biz_date, code, *, as_of) -> (fwd1, fwd5)`` 注入点 (缺省走
      ``cohort.fwd_returns`` + 本机 xtdata), 测试/离线一律注入;
    - ``as_of`` 限制可见行情日 (不得读未来); 缺省取 **序列 end** —— 只声明序列
      自身数据地平线, 不放宽可见性 (保守);
    - 组合构造: 可选成员等权, ``top_n`` 固定规模 (按代码序确定性截断, 不编造排序);
    - 样本不足一律 ``insufficient_history``/``insufficient_sample``, 结论字段
      (``cum_return``) 记 None; 净值曲线作为诊断量照出并显式标注 (不冒充结论);
    - 入口先跑 :func:`assert_no_lookahead` —— 前视污染的序列在消费边界即被拦。

    ③ 撮合桥: **已实现** (``matching_bridge.bridge_lt_matching``, 2026-09-14, B5 #12)
    —— 完整撮合 (涨跌停/一字板/量能/费用滑点) 在撮合桥半边落地; 本收益桥自身
    仍只做前向收益统计, 未实现清单在 ``bridge_status.matching_not_implemented``
    继续显式登记自身口径, 本桥净值保持「诊断量」定位 —— 可交易净值口径见
    撮合桥产物 (含费用滑点与涨跌停约束)。
    """
    # 2026-09-11 拆分: 高层函数与常量保留在 pit_series,
    # 在此函数级惰性 import 解偶循环。
    from my_trader_pkg.intel.lt.pit_series import (
        HORIZONS,
        LAYERS,
        assert_no_lookahead,
        lt_pit_day,
        lt_pit_investable_members,
    )

    del cfg  # 预留: 产物落盘路径由调用方决定 (本批只返回 dict, 不落盘)
    assert_no_lookahead(series)
    series_end = _biz_date(series.get("end"))
    visible_as_of = _biz_date(as_of) or series_end
    if visible_as_of is None:
        raise PitSeriesError("序列缺 end 且未给 as_of —— 无法确定可见行情界 (拒绝无界取数)")
    fn = returns_fn or _default_returns_fn
    if layers is None:
        present = [layer for layer in LAYERS if (series.get("layers") or {}).get(layer)]
    else:
        present = [_canon_layer(layer) for layer in layers]

    layers_out: dict[str, Any] = {}
    statuses: list[str] = []
    nav_statuses: list[str] = []
    fill_risk_observations = 0
    for layer in present:
        days = sorted((series["layers"][layer] or {}).keys())
        daily: list[dict[str, Any]] = []
        for day_text in days:
            day = _biz_date(day_text)
            if day is None:
                continue
            members = lt_pit_investable_members(series, day, layer)
            if top_n is not None and len(members) > top_n:
                members = members[:top_n]
            day_payload = lt_pit_day(series, day, layer) or {}
            risk = day_payload.get("fill_risk") or {}
            fill_risk_observations += sum(1 for code in members if code in risk)
            n_evaluable = {h: 0 for h in HORIZONS}
            values: dict[str, list[float]] = {h: [] for h in HORIZONS}
            for code in members:
                ret = fn(day, code, as_of=visible_as_of)
                if not isinstance(ret, (tuple, list)) or len(ret) < len(HORIZONS):
                    raise PitSeriesError(
                        f"returns_fn 返回形态非法 (需 (fwd1, fwd5) 二元组): {ret!r}"
                    )
                for i, horizon in enumerate(HORIZONS):
                    value = ret[i]
                    if value is None:
                        continue
                    if not _finite(value):
                        continue
                    values[horizon].append(float(value))
                    n_evaluable[horizon] += 1
            daily.append(
                {
                    "biz_date": day_text,
                    "n_members": len(members),
                    "n_evaluable": n_evaluable,
                    "ret": {
                        horizon: (_mean(values[horizon]) if values[horizon] else None)
                        for horizon in HORIZONS
                    },
                }
            )
        segments = {
            horizon: _segment(
                daily, horizon, series_ok=(series.get("stats") or {}).get("history_status") == "ok"
            )
            for horizon in HORIZONS
        }
        statuses.extend(seg["sample_status"] for seg in segments.values())
        nav_statuses.append(
            "diagnostic_only_insufficient_sample"
            if any(seg["nav_curve"] for seg in segments.values())
            else "unavailable"
        )
        layers_out[layer] = {
            "daily": daily,
            "segments": segments,
            "n_days": len(daily),
            "member_day_observations": sum(row["n_members"] for row in daily),
        }

    returns_status = _aggregate_status(statuses)
    bridge_status = {
        "series": (series.get("stats") or {}).get("history_status") or "unknown",
        "returns": returns_status,
        "nav": "diagnostic_only_insufficient_sample" if nav_statuses else "unavailable",
        "matching": "not_implemented",
        "tradable_nav_source": "my_trader_pkg.intel.lt.matching_bridge.bridge_lt_matching",
        # 本函数只做前向收益统计；撮合桥是另一个明确的产物边界。
        # 诊断字段唯一权威 = diagnostic_contract.diagnostic_fields()（R2-03 收敛，
        # 与 matching_bridge 同源）: 本桥净值禁止当可交易净值解读（B4 diagnostic_only
        # 隔离契约），可交易净值口径见撮合桥产物。
        **diagnostic_fields(valuation_kind="diagnostic_forward_return"),
        "matching_implemented": [
            "信号日可见成交风险标注计数 (series.fill_risk: 停牌天数/ADV, 源自信号日可投域快照)"
        ],
        "matching_not_implemented": [
            "涨跌停/一字板可成交判定",
            "成交量约束与部分成交",
            "T+1 卖出可成交性 (跌停卖出受阻)",
            "费用与滑点",
            "仓位/换手上限与调仓成本",
        ],
        "matching_note": (
            "撮合桥已由 matching_bridge.bridge_lt_matching 实现 (2026-09-14, B5 #12); "
            "本收益桥自身仍只做前向收益统计, 不冒充成交仿真 —— 未实现部分在此显式"
            "登记**本桥口径**, 本桥净值禁止当可交易净值解读, 可交易净值口径见撮合桥产物"
        ),
    }
    degraded = returns_status != "ok"
    return {
        "ok": True,
        "degraded": degraded,
        "message": (
            f"收益桥完成: 层 {len(present)} 个, 样本状态 {returns_status}; "
            "撮合桥未实现 (见 bridge_status.matching_not_implemented)"
        ),
        "lane": LANE,
        "series": {
            "start": series.get("start"),
            "end": series.get("end"),
            "payload_hash": series.get("payload_hash"),
            "observed_biz_days": (series.get("stats") or {}).get("observed_biz_days", 0),
            "history_status": (series.get("stats") or {}).get("history_status"),
        },
        "as_of": visible_as_of.isoformat(),
        "portfolio": {
            "weight": "equal",
            "top_n": top_n,
            "member_source": "lt_pit_investable_members (PIT 在池 ∧ 当日正面可投证据)",
            "rebalance": "逐业务日 (序列观测日)",
        },
        "return_basis": dict(_RETURN_BASIS),
        "fill_risk_observations": fill_risk_observations,
        "layers": layers_out,
        "bridge_status": bridge_status,
        "caveats": [
            "净值曲线为诊断量: 样本不足时 cum_return 记 None (样本不足不结论, SPEC §10.1)",
            "fwd5 段按 5 个可评估信号日步长拼接 (非重叠近似): 序列是观测日网格而非连续交易日",
            "returns_fn 的 as_of 限制可见行情日: 未成熟窗口一律 None, 不读取未来行情",
            "撮合桥未实现: 净值/收益不含费用、滑点、涨跌停与量能约束",
        ],
    }


def _aggregate_status(statuses: list[str]) -> str:
    """段状态归并: 全 sufficient → ok; 有 sufficient 也有不足 → insufficient_sample;
    全部不足 → 取其中更保守的 insufficient_history (历史太短优先暴露)。"""
    if not statuses:
        return "unavailable"
    if all(s == "sufficient_sample" for s in statuses):
        return "ok"
    if any(s == "sufficient_sample" for s in statuses):
        return "insufficient_sample"
    if all(s == "insufficient_history" for s in statuses):
        return "insufficient_history"
    return "insufficient_sample"
