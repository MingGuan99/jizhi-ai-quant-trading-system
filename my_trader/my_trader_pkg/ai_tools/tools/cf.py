"""Counterfactual AI 工具 (Sprint 4-A / §6.1 工具补全清单 cf.* 4 个).

将 ``python/counterfactual/`` 模块暴露为 LLM 可调用工具.

工具清单
========
1. ``cf_create_scenario``  —— 创建反事实场景 (落 CFScenarioRegistry)
2. ``cf_run``              —— 跑反事实模拟 (走 CFSimulator)
3. ``cf_compare``          —— 对比同 scenario 的多次 run (基于 CFReport)
4. ``cf_archive``          —— 归档场景 (软删除)

R1 守护
=======
- 仅读写 ``counterfactual.*`` 单例, 不进 HFT 域.
- 反事实是只读模拟, 不接撮合; ``MT_CF_ENABLED`` 控制总开关.
- ``cf_create_scenario`` / ``cf_archive`` 是 write/destructive, 走 ToolRegistry 审批链.

调用样例
========
::

    {"name": "cf_create_scenario", "input": {
        "scenario_id": "slip_3bp_aapl",
        "title": "AAPL +3bp 滑点",
        "baseline_state": {"position": 100, "price": 180.0},
        "mutations": [{"mutation_type": "PriceShift", "params": {"delta_pct": 0.03}}]
    }}
    {"name": "cf_run", "input": {"scenario_id": "slip_3bp_aapl"}}
    {"name": "cf_compare", "input": {"scenario_id": "slip_3bp_aapl"}}
    {"name": "cf_archive", "input": {"scenario_id": "slip_3bp_aapl", "reason": "已分析完"}}
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.cf")


def _load_cf() -> dict[str, Any] | None:
    """加载 cf 模块单例."""
    try:
        from my_trader_pkg.counterfactual import (
            CFScenario,
            get_default_cf_registry,
            get_default_simulator,
        )
        from my_trader_pkg.counterfactual.report import CFReportBuilder
    except ImportError as exc:
        # G-016: 数据源持续不可用时须 warning 留痕, 不得 debug 静默.
        logger.warning("counterfactual 模块不可导入: %s", exc)
        return None
    try:
        return {
            "registry": get_default_cf_registry(),
            "simulator": get_default_simulator(),
            "CFScenario": CFScenario,
            "CFReportBuilder": CFReportBuilder,
        }
    except Exception as exc:
        logger.warning("get_default_* 异常: %s", exc)
        return None


# ──────────────────────────────────────────────────────────────────
# Handlers
# ──────────────────────────────────────────────────────────────────


async def _cf_create_scenario(
    *,
    scenario_id: str,
    title: str = "",
    description: str = "",
    baseline_state: dict[str, Any] | None = None,
    baseline_outcome: dict[str, Any] | None = None,
    mutations: list[dict[str, Any]] | None = None,
    metadata: dict[str, Any] | None = None,
    status: str = "active",
    **_: Any,
) -> dict[str, Any]:
    """创建 / 更新反事实场景."""
    if not scenario_id or not scenario_id.strip():
        return _err("scenario_id_required")
    if not mutations:
        return _err("mutations_required (至少一个 mutation)")

    api = _load_cf()
    if api is None:
        return _err("cf_module_unavailable")

    try:
        # CF-N7a (2026-09-30): CFScenario 是 slots dataclass, 无 mutations 字段 ——
        # 对齐 web from_preset 的既有模式, mutations 以元数据形态存
        # ``scenario.metadata["mutations"]``, 供 cf_run 回取应用.
        from my_trader_pkg.counterfactual.types import CFMutation

        muts = []
        for m in mutations:
            m_any: Any = m  # 运行时载荷可能违约
            if not isinstance(m_any, dict):
                return _err(f"mutation 应为 dict, 实际 {type(m).__name__}")
            mt = m.get("mutation_type") or m.get("type")
            if not mt:
                return _err("mutation 缺少 mutation_type")
            muts.append(
                CFMutation(
                    mutation_type=str(mt),
                    params=dict(m.get("params") or {}),
                )
            )
    except Exception as e:
        logger.exception("解析 mutations 异常")
        return _err(f"invalid_mutations: {e}")

    # G-023: 同 scenario_id 静默覆盖会改写后续 cf_run 的基线 (对比结论漂移无预警)
    # —— 覆盖时显式返回 overwritten=true + 旧场景更新时间.
    existing = None
    try:
        existing = api["registry"].get(scenario_id)
    except Exception:
        existing = None

    try:
        merged_meta = dict(metadata or {})
        # 保留调用方传入的其余 metadata 键, mutations 键以本工具管理为准
        merged_meta["mutations"] = [m.to_dict() for m in muts]
        scenario = api["CFScenario"](
            scenario_id=scenario_id,
            title=title or scenario_id,
            description=description,
            baseline_state=dict(baseline_state or {}),
            baseline_outcome=dict(baseline_outcome or {}),
            # CF-N7a: 默认 active —— 工具链要求 create→run 闭环 (draft 场景
            # 会被 simulator 的 O-009 拒跑, AI 工具创建后无 PATCH 途径激活)。
            # 非法 status 由 CFScenario.__post_init__ 抛 ValueError, 下方
            # except 承接为 _err (api 字典值为 Any, mypy 不检查此调用)。
            status=status,
            metadata=merged_meta,
        )
        saved = api["registry"].upsert(scenario)
        saved_muts = saved.metadata.get("mutations") or []
        return _ok(
            scenario_id=saved.scenario_id,
            status=saved.status,
            mutation_count=len(saved_muts),
            created_at=saved.created_at,
            updated_at=saved.updated_at,
            overwritten=existing is not None,
            previous_updated_at=getattr(existing, "updated_at", None) if existing else None,
        )
    except Exception as e:
        logger.exception("cf_create_scenario 异常")
        return _err(str(e))


async def _cf_run(
    *,
    scenario_id: str,
    predictor_id: str = "",
    tag: str = "",
    **_: Any,
) -> dict[str, Any]:
    """跑一次反事实模拟."""
    if not scenario_id:
        return _err("scenario_id_required")

    api = _load_cf()
    if api is None:
        return _err("cf_module_unavailable")

    # CF-N7a 配套: 场景创建时 mutations 存于 metadata, run 侧回取应用 ——
    # 否则 simulator.run 无 mutations 输入, 反事实退化成基线重放 (假 Δ=0)
    #
    # 24h 审计 2026-10-01 清偿: 「登记了突变但读不出」必须 **fail-visible** ——
    # 原实现 registry.get 抛异常 / mutations 形态坏时只记日志、以 mutations=None
    # 继续跑, 恰好复活 CF-N7a 要消灭的「假 Δ=0」且结果不带任何标记。口径:
    #   - registry.get 抛异常 → cf_scenario_lookup_failed (场景存在与否未知, 不盲跑);
    #   - metadata 是 dict 且 mutations 键存在但非「全 dict 的非空 list」
    #     → cf_mutations_unreadable (含静默过滤非 dict 项的旧路径 —— 丢条目不响);
    #   - 键缺失 / 空列表 / metadata 非 dict (桩与既有场景无该结构) → mutations=None,
    #     显式零突变场景的基线重放合法, 行为不变。
    mutations: list[dict[str, Any]] | None = None
    try:
        sc = api["registry"].get(scenario_id)
    except Exception:
        logger.exception("cf_run 场景读取失败 (scenario=%s)", scenario_id)
        return _err("cf_scenario_lookup_failed", scenario_id=scenario_id)
    if sc is not None:
        meta = getattr(sc, "metadata", None)
        if isinstance(meta, dict):
            muts_meta = meta.get("mutations")
            if muts_meta is None or muts_meta == []:
                mutations = None
            elif (
                isinstance(muts_meta, list)
                and muts_meta
                and all(isinstance(m, dict) for m in muts_meta)
            ):
                mutations = [dict(m) for m in muts_meta]
            else:
                logger.error(
                    "cf_run 场景 %s 的 metadata.mutations 形态坏 (%r) —— 拒跑, 不降级为基线重放",
                    scenario_id,
                    type(muts_meta).__name__ if not isinstance(muts_meta, list) else "mixed-list",
                )
                return _err("cf_mutations_unreadable", scenario_id=scenario_id)

    try:
        result = api["simulator"].run(
            scenario_id=scenario_id,
            mutations=mutations,
            predictor_id=predictor_id or "",
            tag=tag or "",
        )
    except Exception as e:
        logger.exception("cf_run 异常 (scenario=%s)", scenario_id)
        return _err(str(e))

    if result.error:
        return _err(
            result.error,
            scenario_id=result.scenario_id,
            run_id=result.run_id,
        )

    return _ok(
        run_id=result.run_id,
        scenario_id=result.scenario_id,
        ts=result.ts,
        mutations_applied=[
            {"mutation_type": m.mutation_type, "params": m.params} for m in result.mutations_applied
        ],
        baseline_outcome=result.baseline_outcome,
        counterfactual_outcome=result.counterfactual_outcome,
        delta_pnl=result.delta_pnl,
        delta_summary=result.delta_summary,
        predictor_id=result.predictor_id,
        tag=result.tag,
        # CF-N9: PnL 估算口径透传 (不可与含费 PnL 直接对比)
        pnl_is_estimate=result.pnl_is_estimate,
    )


async def _cf_compare(
    *,
    scenario_id: str | None = None,
    limit: int = 50,
    **_: Any,
) -> dict[str, Any]:
    """对比同 scenario 的多次 run, 出 mean/median/min/max delta_pnl + 分布.

    CF-N7b (2026-09-30): 修复两处生产死链 ——
    1. ``CFReportBuilder.build`` 无 ``limit`` 形参 (旧调用 TypeError);
    2. builder 构造后从不 feed (旧聚合恒空). 现按真实 API: 先 feed
    simulator in-memory journal 的最近 N 条 run, 再 ``build(scenario_id)``;
    返回字段对齐 :class:`CFReport` 真实字段 (n_runs / delta_pnl_mean 等).
    """
    api = _load_cf()
    if api is None:
        return _err("cf_module_unavailable")

    try:
        limit_i = max(1, min(int(limit or 50), 500))
        sim = api["simulator"]
        runs = sim.journal.runs()
        if scenario_id:
            runs = [r for r in runs if r.scenario_id == scenario_id]
        runs = runs[-limit_i:]
        builder = api["CFReportBuilder"]()
        # 全局聚合 (scenario_id 未传) 用虚拟键归并所有 run, 单 scenario 保持原键
        agg_id = scenario_id or "__all__"
        for r in runs:
            d = r.to_dict()
            d["scenario_id"] = agg_id
            builder.feed_run(d)
        report = builder.build(agg_id)
        return _ok(
            scenario_id=scenario_id or "",
            n_runs=report.n_runs,
            n_errors=report.n_errors,
            mutation_types=report.mutation_types,
            predictor_ids=report.predictor_ids,
            delta_pnl_mean=report.delta_pnl_mean,
            delta_pnl_median=report.delta_pnl_median,
            delta_pnl_min=report.delta_pnl_min,
            delta_pnl_max=report.delta_pnl_max,
            best_run_id=report.best_run_id,
            worst_run_id=report.worst_run_id,
            sample_errors=report.sample_errors,
            # CF-N9: PnL 估算口径透传 (不可与含费 PnL 直接对比)
            pnl_is_estimate=report.pnl_is_estimate,
        )
    except Exception as e:
        logger.exception("cf_compare 异常 (scenario=%s)", scenario_id)
        return _err(str(e))


async def _cf_archive(
    *,
    scenario_id: str,
    reason: str = "",
    **_: Any,
) -> dict[str, Any]:
    """归档场景 (软删除, status -> archived)."""
    if not scenario_id:
        return _err("scenario_id_required")
    if not reason or not reason.strip():
        return _err("reason_required (审计必填)")

    api = _load_cf()
    if api is None:
        return _err("cf_module_unavailable")

    try:
        scenario = api["registry"].archive(scenario_id)
    except KeyError:
        return _err(f"scenario_not_found: {scenario_id!r}")
    except Exception as e:
        logger.exception("cf_archive 异常")
        return _err(str(e))

    return _ok(
        scenario_id=scenario.scenario_id,
        status=scenario.status,
        reason=reason[:500],
        archived_at=scenario.updated_at,
    )


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册 counterfactual AI 工具 (Sprint 4-A, 4 个)."""
    del dispatcher
    registry = get_tool_registry()

    # ── 1. cf_create_scenario ────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="cf_create_scenario",
            description=(
                "创建 / 更新反事实场景. 提供 baseline_state + mutations 列表 "
                "(每个含 mutation_type 与 params, 如 PriceShift / PositionScale / LatencyInject). "
                "落 CFScenarioRegistry; 同 scenario_id 重复 upsert 覆盖. write side_effect. "
                "mutations 以元数据形态存 scenario.metadata['mutations'], cf_run 自动回取应用; "
                "status 默认 active (draft 场景会被拒跑). "
                "注意: 当前唯一注册 predictor lgbm_champion 只消费 price_shift/position_scale, "
                "其余 mutation type 的 run 会显式返回 mutation_not_consumed_by_predictor 错误."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "scenario_id": p("string", "场景唯一 ID"),
                    "title": p("string", "标题"),
                    "description": p("string", "描述"),
                    "baseline_state": p("object", "基线状态"),
                    "baseline_outcome": p("object", "基线结果 (可选)"),
                    "mutations": {
                        "type": "array",
                        "items": {"type": "object"},
                        "description": "mutation 列表, 每个含 mutation_type + params",
                    },
                    "metadata": p("object", "元信息 (可选)"),
                    "status": p("string", "场景状态 draft/active/archived, 默认 active"),
                },
                "required": ["scenario_id", "mutations"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "scenario_id": p("string"),
                    "status": p("string"),
                    "mutation_count": p("integer"),
                    "created_at": p("number"),
                    "updated_at": p("number"),
                    "overwritten": p("boolean", "是否覆盖了同 scenario_id 的已有场景"),
                    "previous_updated_at": p("number", "被覆盖场景的 updated_at"),
                    "error": p("string"),
                },
            },
            category="cf",
            latency_class="ai_decision",
            side_effect="write",
            # J57-12 (2026-09-22): 对齐同文件 cf_archive 形态 (rbac + 审批)。
            # 旧实现 write 却无 rbac 无审批 —— 注册表层任意角色可直调改写场景
            # 基线 (G-023 已证静默覆盖会漂移 cf_run 对比结论)。
            # 行为变化: AI/MCP 调用 cf_create_scenario 现进入审批队列, 且
            # caller_role 须为 admin/agent。
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin", "agent"],
            tags=["反事实", "场景", "创建"],
            rate_limit="30/min",
        ),
        handler=_cf_create_scenario,
    )

    # ── 2. cf_run ────────────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="cf_run",
            description=(
                "跑一次反事实模拟. 调 CFSimulator.run, 走注册的 predictor "
                "(默认走 champion:* 别名). 返回 run_id + counterfactual_outcome + delta_pnl. "
                "只读型工具 (不下单), MT_CF_AUTOWRITE_ENABLED 控制 journal 落盘. "
                "场景 metadata['mutations'] 登记的突变自动回取应用; 登记存在但读不出 "
                "(lookup 失败/形态坏) 时返回 cf_scenario_lookup_failed / "
                "cf_mutations_unreadable, 不降级为基线重放 (2026-10-01)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "scenario_id": p("string", "场景 ID, 必须先 cf_create_scenario"),
                    "predictor_id": p("string", "predictor ID, 留空走默认 champion"),
                    "tag": p("string", "本次 run 标签, 便于复盘"),
                },
                "required": ["scenario_id"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "run_id": p("string"),
                    "scenario_id": p("string"),
                    "ts": p("number"),
                    "mutations_applied": p("array"),
                    "baseline_outcome": p("object"),
                    "counterfactual_outcome": p("object"),
                    "delta_pnl": p("number"),
                    "delta_summary": p("object"),
                    "predictor_id": p("string"),
                    "tag": p("string"),
                    "pnl_is_estimate": p("boolean", "PnL 是否为估算口径 (不可与含费 PnL 直接对比)"),
                    "error": p("string"),
                },
            },
            category="cf",
            latency_class="ai_decision",
            tags=["反事实", "模拟", "run"],
            rate_limit="20/min",
            cost_estimate={"tokens": 0, "latency_ms": 2000, "usd": 0.0},
        ),
        handler=_cf_run,
    )

    # ── 3. cf_compare ────────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="cf_compare",
            description=(
                "汇总同一 scenario 的多次 run (simulator in-memory journal 最近 limit 条), "
                "输出 n_runs / n_errors / delta_pnl mean / median / min / max 与极值 run. "
                "scenario_id 不传则全局聚合. 全只读. "
                "pnl_is_estimate=true 时为无费用毛口径估算, 不可与含费 PnL 直接对比."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "scenario_id": p("string", "场景 ID; 不传 = 全部 run 聚合"),
                    "limit": p("integer", "最多取多少条 run", minimum=1, maximum=500, default=50),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "scenario_id": p("string"),
                    "n_runs": p("integer"),
                    "n_errors": p("integer"),
                    "mutation_types": p("array"),
                    "predictor_ids": p("array"),
                    "delta_pnl_mean": p("number"),
                    "delta_pnl_median": p("number"),
                    "delta_pnl_min": p("number"),
                    "delta_pnl_max": p("number"),
                    "best_run_id": p("string"),
                    "worst_run_id": p("string"),
                    "sample_errors": p("array"),
                    "pnl_is_estimate": p("boolean", "PnL 是否为估算口径"),
                    "error": p("string"),
                },
            },
            category="cf",
            latency_class="read_snapshot",
            tags=["反事实", "汇总", "report"],
            rate_limit="20/min",
        ),
        handler=_cf_compare,
    )

    # ── 4. cf_archive ────────────────────────────────────────────────
    registry.register(
        ToolSchema(
            name="cf_archive",
            description=(
                "归档场景 (软删除, status -> archived). reason 必填 (审计). "
                "已归档场景不会再被 cf_run 拿来执行, 但 cf_compare 仍可查历史."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "scenario_id": p("string", "场景 ID"),
                    "reason": p("string", "归档原因 ≤500 字, 必填"),
                },
                "required": ["scenario_id", "reason"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "scenario_id": p("string"),
                    "status": p("string"),
                    "reason": p("string"),
                    "archived_at": p("number"),
                    "error": p("string"),
                },
            },
            category="cf",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin", "agent"],
            tags=["反事实", "归档", "destructive"],
            rate_limit="10/min",
        ),
        handler=_cf_archive,
    )

    logger.info("AI CF 工具已注册 (4 个: cf_create_scenario / cf_run / cf_compare / cf_archive)")


__all__ = ["register_all"]
