"""bc.watch 机械退出（SPEC 20261130 §9.4，纯函数无 IO）。

只产出**受控枚举**内的退出原因：``watch_ttl_expired`` / ``logic_falsified`` /
``break_ma`` / ``top_signal`` / ``premium_failed``。环境闸关闭**不是**退出原因
（§9.4），本模块不返回它。

数据不足一律**不猜**：跳过该闸并把 ``insufficient:<gate>`` 记进该条的 ``detail``，
不得默认退出（退出判定不是安全闸，与 ``bc.exits.evaluate_exits`` 的「缺失不判定」
同纪律）。落库（``bc_pool_exit`` + admission ``exited``）由批入口负责。
"""

from __future__ import annotations

import datetime as _dt
import math
from typing import Any, Mapping, Sequence

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.bc import bars as bcbars
from my_trader_pkg.intel.bc import exits as bcexits
from my_trader_pkg.intel.bc.params import BcParams
from my_trader_pkg.market.trading_session import previous_trading_day

#: 受控退出原因（§9.4 子集，按判定优先级排列）
EXIT_TTL = "watch_ttl_expired"
EXIT_LOGIC = "logic_falsified"
EXIT_BREAK_MA = "break_ma"
EXIT_TOP_SIGNAL = "top_signal"
EXIT_PREMIUM_FAILED = "premium_failed"
# 新增签后退出原因必须进本集合，否则人工重复 approve 会复活该退出（见 watch_sign）
EXIT_REASONS: tuple[str, ...] = (
    EXIT_LOGIC,
    EXIT_TOP_SIGNAL,
    EXIT_PREMIUM_FAILED,
    EXIT_BREAK_MA,
    EXIT_TTL,
)
#: 同日强制重研撤回上一版准入（D-04，2026-12-03 用户裁决 R9）：不是机械退出，不进
#: ``EXIT_REASONS`` 判定序；由研究批落库时写入，``_in_cooldown`` 不把它计为再入冷却。
EXIT_SUPERSEDED = "research_superseded"

#: 交易日回溯上限（防御性；TTL 天数极小，超出即视为不可判）
_MAX_TRADING_LOOKBACK = 60

#: ``bc.exits.evaluate_exits`` 的 ``skipped`` 原因 → 本模块退出码（留痕归属；
#: 未列出的按破位闸记 ``break_ma``，与接入前的口径一致）
_SKIP_GATE: dict[str, str] = {
    "top_turnover_table_missing": EXIT_TOP_SIGNAL,
    "amount_missing": EXIT_TOP_SIGNAL,
    "overload_index_missing": EXIT_TOP_SIGNAL,
    "overload_threshold_missing": EXIT_TOP_SIGNAL,
    "overload_hit_but_not_stalling": EXIT_TOP_SIGNAL,
    "next_day_unverifiable": EXIT_PREMIUM_FAILED,
}


def _parse_day(value: Any) -> _dt.date | None | Unknown:
    """严格 ISO 日期：非字符串/空 → ``None``；字符串但非法日期 → ``Unknown``。"""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return _dt.date.fromisoformat(value.strip())
    except ValueError as exc:
        return Unknown(f"非 ISO 日期 {value!r}: {exc}")


def _trading_days_since(start: _dt.date, end: _dt.date) -> int | None:
    """``start``（含后续交易日）到 ``end`` 的交易日数；不可判返回 None。"""
    if start > end:
        return 0
    cursor = end
    elapsed = 0
    while cursor > start:
        cursor = previous_trading_day(cursor)
        elapsed += 1
        if elapsed > _MAX_TRADING_LOOKBACK:
            return None
    return elapsed


def _ttl_gate(
    entry: Mapping[str, Any],
    *,
    biz_date: _dt.date,
    params: BcParams,
    detail: dict[str, Any],
) -> str | None:
    entered = _parse_day(entry.get("entered_at"))
    detail["entered_at"] = entry.get("entered_at")
    detail["ttl_days"] = int(params.watch_ttl_days)
    if entered is None or is_unknown(entered):
        detail["insufficient"].append("insufficient:watch_ttl_expired")
        return None
    elapsed = _trading_days_since(entered, biz_date)
    detail["elapsed_trading_days"] = elapsed
    if elapsed is None:
        detail["insufficient"].append("insufficient:watch_ttl_expired")
        return None
    if elapsed >= int(params.watch_ttl_days):
        return EXIT_TTL
    return None


def _node_gate(
    entry: Mapping[str, Any],
    *,
    biz_date: _dt.date,
    detail: dict[str, Any],
) -> str | None:
    payload = entry.get("payload")
    plan = payload.get("plan") if isinstance(payload, Mapping) else None
    node_raw = plan.get("node") if isinstance(plan, Mapping) else None
    detail["node"] = node_raw
    node = _parse_day(node_raw)
    if node is None or is_unknown(node):
        detail["insufficient"].append("insufficient:logic_falsified")
        return None
    if node < biz_date:
        detail["logic"] = f"plan.node {node.isoformat()} 早于业务日 {biz_date.isoformat()}"
        return EXIT_LOGIC
    return None


def _price_gate(
    entry: Mapping[str, Any],
    *,
    code: str,
    biz_date: _dt.date,
    params: BcParams,
    bars: Mapping[str, Sequence[bcbars.Bar]] | None,
    detail: dict[str, Any],
    top_turnover_value: float | None = None,
    top_turnover_by_code: Mapping[str, float] | None = None,
    overload_index: float | None = None,
    overload_threshold: float | None = None,
    next_day_check: tuple[float | None, float | None] | None = None,
) -> str | None:
    """破位/作顶/隔日闸：复用 ``bc.exits.evaluate_exits``（五闸顺序由它保证）。

    ``top_turnover_value``（全局作顶分档值）与 ``top_turnover_by_code``（逐票所属档
    的作顶值）二选一：后者命中该票时优先，未命中回落到前者；都缺失 →
    ``insufficient:top_signal:no_calibration``。``overload_index`` 缺失 →
    ``insufficient:top_signal:no_overload``；``overload_threshold``（周批分位阈值）缺失 →
    ``insufficient:top_signal:overload_threshold_missing``；``next_day_check`` 缺失 →
    ``insufficient:premium_failed:no_next_day_bar``。缺失只留痕，**不判定也不退出**
    （不编造阈值，§6.6）。
    """
    value = top_turnover_value
    if top_turnover_by_code:
        value = top_turnover_by_code.get(code, top_turnover_value)
    if value is None:
        detail["insufficient"].append("insufficient:top_signal:no_calibration")
    if overload_index is None:
        detail["insufficient"].append("insufficient:top_signal:no_overload")
    if next_day_check is None:
        detail["insufficient"].append("insufficient:premium_failed:no_next_day_bar")
    if not bars:
        detail["insufficient"].append("insufficient:break_ma")
        return None
    raw = bars.get(code)
    if not raw:
        detail["insufficient"].append("insufficient:break_ma")
        return None
    key = biz_date.strftime("%Y%m%d")
    usable = [bar for bar in raw if str(bar.biz_date).replace("-", "") <= key]
    if not usable:
        detail["insufficient"].append("insufficient:break_ma")
        return None
    # 末根必须**就是业务日且有效**：停牌/取数断档时末根停在更早日期，旧收盘（甚至
    # 入池前 bar）会被 `evaluate_exits` 当成「今日」判破位/作顶并永久退出。缺当日
    # bar = 数据未交付，不是新的退出结论（bc/pools.py BC-N05 的覆盖口径同款）。
    last_bar = usable[-1]
    if not last_bar.valid or str(last_bar.biz_date).replace("-", "") != key:
        detail["insufficient"].append("insufficient:break_ma:stale_bar")
        return None
    entry_ref = entry.get("entry_ref")
    entry_price = (
        float(entry_ref)
        if isinstance(entry_ref, (int, float))
        and not isinstance(entry_ref, bool)
        and math.isfinite(float(entry_ref))
        and float(entry_ref) > 0
        else None
    )
    reason, gate_detail = bcexits.evaluate_exits(
        params,
        entry_price=entry_price,
        bars=usable,
        top_turnover_value=value,
        overload_index=overload_index,
        overload_threshold=overload_threshold,
        next_day_check=next_day_check,
    )
    for skipped in gate_detail.get("skipped") or []:
        gate = _SKIP_GATE.get(str(skipped), EXIT_BREAK_MA)
        detail["insufficient"].append(f"insufficient:{gate}:{skipped}")
    if reason == bcexits.EXIT_TOP_TURNOVER:
        detail["top_turnover"] = gate_detail.get("top_turnover", "")
        return EXIT_TOP_SIGNAL
    if reason == bcexits.EXIT_TOP_OVERLOAD:
        detail["top_overload"] = gate_detail.get("top_overload", "")
        return EXIT_TOP_SIGNAL
    if reason == bcexits.EXIT_NEXT_DAY:
        detail["next_day"] = gate_detail.get("next_day", "")
        return EXIT_PREMIUM_FAILED
    if reason == bcexits.EXIT_BREAK:
        detail["break_ma"] = gate_detail.get("break", "")
        return EXIT_BREAK_MA
    return None


def plan_exits(
    entries: Sequence[Mapping[str, Any]],
    *,
    store: Any,
    biz_date: _dt.date,
    params: BcParams,
    bars: Mapping[str, Sequence[bcbars.Bar]] | None = None,
    top_turnover_value: float | None = None,
    top_turnover_by_code: Mapping[str, float] | None = None,
    overload_index: float | None = None,
    overload_threshold: float | None = None,
    next_day_checks: Mapping[str, tuple[float | None, float | None]] | None = None,
) -> list[dict[str, Any]]:
    """对 active watch 逐条评估机械退出，返回 ``[{code, exit_reason, detail}]``。

    优先级（§9.4）：逻辑证伪 > 作顶 > 隔日无溢价 > 破位 > TTL，命中即停。``store``
    保留为签名契约（供未来读取假设/行情），当前判定不依赖它。
    ``top_turnover_value``（全局作顶校准值）/ ``top_turnover_by_code``（逐票所属档
    作顶值，优先于全局值）/ ``overload_index``（接不住指数）/ ``next_day_checks``
    （``code → (T+1 开盘, 昨收)``）缺省全 None ⇒ 对应闸不判定、只留痕
    ``insufficient:*``，行为与未接线时一致。
    """
    _ = store
    out: list[dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, Mapping):
            continue
        code = str(entry.get("code") or "").strip()
        if not code:
            continue
        detail: dict[str, Any] = {"insufficient": []}
        reason = _node_gate(entry, biz_date=biz_date, detail=detail)
        if reason is None:
            next_day_check = next_day_checks.get(code) if next_day_checks else None
            reason = _price_gate(
                entry,
                code=code,
                biz_date=biz_date,
                params=params,
                bars=bars,
                detail=detail,
                top_turnover_value=top_turnover_value,
                top_turnover_by_code=top_turnover_by_code,
                overload_index=overload_index,
                overload_threshold=overload_threshold,
                next_day_check=next_day_check,
            )
        if reason is None:
            reason = _ttl_gate(entry, biz_date=biz_date, params=params, detail=detail)
        if reason is not None:
            out.append({"code": code, "exit_reason": reason, "detail": detail})
    return out


__all__ = [
    "EXIT_BREAK_MA",
    "EXIT_LOGIC",
    "EXIT_PREMIUM_FAILED",
    "EXIT_REASONS",
    "EXIT_SUPERSEDED",
    "EXIT_TOP_SIGNAL",
    "EXIT_TTL",
    "plan_exits",
]
