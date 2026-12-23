"""ms 快闸命中 → 核心池自动出池「进严出宽」(2026-12-12 用户裁决, 三池节奏改造 P1)。

背景: ``ms.exits.run_ms_fast_exits`` 每日 ms_scan 批尾机械扫描三快闸, 原只留痕
(pool_layer=ms_exit) 不改池成员; 核心池成员只在周五 ms_review 变动, 与 SPEC §8.2 连板型
「日度进出, 板在人在、板走人走」矛盾。

裁决 (pool_contract §7「进严出宽」条): 快闸命中且动作为**离场** (``next_day_exit`` /
``clear``) 的 ms.core 在池成员, 当日盘后由本模块直接出池, **对次一交易日生效**, 出池不需签字;
进核心池仍须双签 (ms_review + 人工 CLI, 本模块不碰准入)。减仓类动作 (``halve`` /
``reduce_to_env_coeff``) 只留痕, 不出池 —— 仓位层建议由人工执行。

写法复用既有单事务 ``store.ms_pool_exit_and_log`` (退出 + 冷却 + ms_core 台账三写), 冷却天数
与人工 ``ms.cli exit`` 同口径 (连板型 / 趋势型分路径); 出池理由取受控枚举原值。台账 payload
标 ``auto=True`` / ``effective=next_trading_day``, 与人工退出可区分。不下单、不碰交易通道。
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
from typing import Any, Sequence

from my_trader_pkg.intel.ms.exits_gates import ACTION_CLEAR, ACTION_NEXT_DAY_EXIT, GATE_ENV

logger = logging.getLogger("intel.ms.core_exit")

#: 触发自动出池的快闸动作 (离场类); 减仓类只留痕。
REMOVAL_ACTIONS = frozenset({ACTION_NEXT_DAY_EXIT, ACTION_CLEAR})

#: 情绪闸环境档命中非连板型 ms.core 成员时的留痕决策 (2026-12-13 用户确认): 不出池, 交人工复核。
DECISION_LOGIC_REVIEW = "logic_review"


def _code(hit: dict[str, Any]) -> str:
    return str(hit.get("code") or "").split(".")[0]


def _hits_by_code(exits: Sequence[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """每码取首个离场类命中 (按 exits 的扫描顺序, 非闸优先级)。"""
    out: dict[str, dict[str, Any]] = {}
    for hit in exits:
        code = _code(hit)
        if code and code not in out and str(hit.get("action") or "") in REMOVAL_ACTIONS:
            out[code] = hit
    return out


def apply_core_removals(
    cfg: Any, st: Any, biz_date: _dt.date, exits: Sequence[dict[str, Any]]
) -> dict[str, Any]:
    """离场类快闸命中的 ms.core 在池成员出池; 返回
    ``{removed, reduce_only, logic_review, errors, entered_after_biz}`` (非生产当日另带 ``skipped``)。

    单码写失败只记 ``errors``, 不影响其余码与主批 (失败可见, 不静默)。入池日晚于
    ``biz_date`` 的成员不出池 (``entered_after_biz``), 防判定日与在池期错配。``biz_date``
    不是生产当日 (``source_registry.business_day()``) 时整体跳过 (``skipped``), 不改池、
    不登记冷却、不写台账 —— 与调用方 ``run_ms_fast_exits(core_removal=True)`` 双重把关。
    """
    from my_trader_pkg.common.tz_utils import as_cn
    from my_trader_pkg.intel.ms.cli import _EXIT_WITH_COOLDOWN, REENTRY_THEME
    from my_trader_pkg.market.trading_session import add_trading_days

    from my_trader_pkg.intel.source_registry import business_day

    if biz_date != business_day(None):  # 函数级守卫: 非生产当日一律不写 (C1-a, #11960 RV-1/F6)
        logger.info("ms.core 自动出池跳过: %s 非生产当日 (历史回放不改池)", biz_date)
        return {
            "removed": [],
            "reduce_only": [],
            "logic_review": [],
            "errors": [],
            "entered_after_biz": [],
            "skipped": "not_production_day",
        }
    hits = _hits_by_code(exits)
    core = {str(e["code"]): e for e in st.ms_pool_entries(layer="core", active_only=True)}
    reduce_only = sorted(({_code(h) for h in exits} & core.keys()) - hits.keys())
    removed: list[dict[str, Any]] = []
    errors: list[str] = []
    later: list[str] = []
    now_iso = as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(timespec="seconds")
    for code in sorted(hits.keys() & core.keys()):
        hit, entry = hits[code], core[code]
        if str(entry.get("entered_at") or "")[:10] > biz_date.isoformat():
            later.append(code)  # 入池晚于判定日: 命中不属于本次在池期, 不出池
            continue
        reason = str(hit.get("reason") or "")
        reenterable: str | None = None
        if reason in _EXIT_WITH_COOLDOWN:
            days = (
                cfg.ms_board_cooldown_trading_days
                if entry.get("path_type") == "board_leader"
                else cfg.ms_trend_cooldown_trading_days
            )
            reenterable = add_trading_days(biz_date, int(days)).isoformat()
        payload = json.dumps(
            {
                "source": "ms_fast_exit",
                "auto": True,
                "effective": "next_trading_day",
                "gate": hit.get("gate"),
                "action": hit.get("action"),
                "clause": hit.get("clause"),
                "rule": "pool_contract §7 进严出宽 (2026-12-12)",
            },
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
        )
        try:
            st.ms_pool_exit_and_log(
                code,
                "core",
                reason,
                exited_at=now_iso,
                admission_biz_date=biz_date.isoformat(),
                admission_reason=reason,
                admission_payload=payload,
                theme_id=REENTRY_THEME,
                reenterable_at=reenterable,
            )
        except Exception as exc:
            logger.warning("ms.core 自动出池失败 %s: %s", code, exc)
            errors.append(f"{code}: {str(exc)[:80]}")
            continue
        removed.append({"code": code, "reason": reason, "action": hit.get("action")})
    review = _log_env_reviews(st, biz_date, exits, set(reduce_only), errors)
    return {
        "removed": removed,
        "reduce_only": reduce_only,
        "logic_review": review,
        "errors": errors,
        "entered_after_biz": later,
    }


def _log_env_reviews(
    st: Any,
    biz_date: _dt.date,
    exits: Sequence[dict[str, Any]],
    reduce_only: set[str],
    errors: list[str],
) -> list[str]:
    """情绪闸环境档命中、未出池的 ms.core 成员记 ``logic_review`` (pool_layer=ms_core)。

    2026-12-13 用户确认: 环境档退潮时只对连板型自动出池, 趋势型等其他类型只留痕并标逻辑复核;
    冰点档全部类型只留痕 (``trace_only``) 并标逻辑复核, 不出池。写失败进 ``errors`` (失败可见), 不影响出池结果。
    """
    rows: list[tuple[str, str, str, str, str, str]] = []
    for hit in exits:
        code = _code(hit)
        if code in reduce_only and hit.get("gate") == GATE_ENV:
            reduce_only.discard(code)  # 每码一行
            payload = {"source": "ms_fast_exit", "action": hit.get("action"), "auto": True}
            rows.append(
                (
                    biz_date.isoformat(),
                    "ms_core",
                    code,
                    DECISION_LOGIC_REVIEW,
                    str(hit.get("reason") or ""),
                    json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False),
                )
            )
    try:
        st.log_admissions(rows)
    except Exception as exc:
        logger.warning("ms.core 逻辑复核留痕失败: %s", exc)
        errors.append(f"logic_review: {str(exc)[:80]}")
        rows.clear()  # 未落库不报已复核; 失败已进 errors 供批消息/心跳/watchdog 告警
    return [r[2] for r in rows]


__all__ = ["DECISION_LOGIC_REVIEW", "REMOVAL_ACTIONS", "apply_core_removals"]
