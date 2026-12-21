"""合规管理 AI 工具集 (Phase 1 S1.4, 2026-05-15).

将 ``compliance_limits.ComplianceLimitManager`` 的限额配置接口暴露为 AI 工具.
**读工具任意调用**, **写工具属 destructive + admin RBAC + WORM 审计**,
对应架构 §3.3 铁律: 风控配置必须强审批 + 不可绕过.

工具清单 (3)
============
1. ``list_compliance_limits``   —— 列出已配置限额 (只读)
2. ``add_compliance_limit``     —— 增加限额 (destructive, admin)
3. ``remove_compliance_limit``  —— 移除限额 (destructive, admin)

红线对应
========
- R1: 不进 HFT 热路径; 加/删限额只改 ``ComplianceLimitManager._limits`` 字典
- R2: 工具的写操作必须经审批工作流 (S1.6 ApprovalsView)
- R3: 与双通道无关; 限额体系对两个通道一视同仁

为什么 add / remove 是 destructive
==================================
限额是风控硬约束。任意更改都可能放大风险敞口, 必须:
- ``require_confirmation=True`` (审批工作流强制)
- ``audit_level="worm"`` (写入 WORM 归档, 不可篡改)
- ``rbac_scope=["admin"]`` (仅管理员可调用)
- ``rate_limit="3/min"`` (防止 AI 高频改限额)
"""

from __future__ import annotations

import logging
from typing import Any

from ._common import err as _err, ok as _ok

from my_trader_pkg.ai_tools.registry import get_tool_registry
from my_trader_pkg.ai_tools.schema import ToolSchema, p

logger = logging.getLogger("hx.ai_tools.compliance")


# ──────────────────────────────────────────────────────────────────
# 内部辅助
# ──────────────────────────────────────────────────────────────────


def _get_manager() -> Any | None:
    try:
        from my_trader_pkg.risk.compliance_limits import get_compliance_limit_manager

        return get_compliance_limit_manager()
    except Exception:
        # G-016: 数据源持续不可用时须 warning 留痕, 不得 debug 静默.
        logger.warning("ComplianceLimitManager 不可用", exc_info=True)
        return None


def _serialize_limit(key: str, cfg: Any) -> dict[str, Any]:
    """LimitConfig → dict (LLM 友好)."""
    return {
        "key": key,
        "type": getattr(cfg.limit_type, "value", str(cfg.limit_type)),
        "max_value": float(cfg.max_value),
        "warn_value": (
            float(cfg.warn_value)
            if getattr(cfg, "warn_value", None) is not None
            else float(cfg.effective_warn_value)
        ),
        "description": str(getattr(cfg, "description", "") or ""),
        "scope": getattr(cfg, "scope", None),
    }


# ──────────────────────────────────────────────────────────────────
# 工具实现
# ──────────────────────────────────────────────────────────────────


async def _list_compliance_limits(*, type_filter: str | None = None, **_: Any) -> dict[str, Any]:
    """列出当前已配置的所有合规限额."""
    mgr = _get_manager()
    if mgr is None:
        return _err("compliance_manager_unavailable")
    try:
        with mgr._lock:
            items = list(mgr._limits.items())
        out: list[dict[str, Any]] = []
        for key, cfg in items:
            d = _serialize_limit(key, cfg)
            if type_filter and d["type"] != type_filter.upper():
                continue
            out.append(d)
        return _ok(total=len(out), limits=out, type_filter=type_filter)
    except Exception as e:
        logger.exception("list_compliance_limits 异常")
        return _err(str(e))


async def _add_compliance_limit(
    *,
    limit_type: str,
    max_value: float,
    warn_value: float | None = None,
    description: str = "",
    scope: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """新增 / 更新合规限额. 同 (limit_type, scope) 会覆盖旧值.

    Notes
    -----
    - max_value: 比例口径 (0,1] —— 引擎评估一律按比例比较, 无绝对金额形态
      (UC-AUDIT-01 收口; 绝对金额限额请用 fat_finger.max_notional)
    - warn_value: 留空自动设为 max_value × 0.9
    """
    try:
        from my_trader_pkg.risk.compliance_limits import LimitType
        from my_trader_pkg.risk.compliance_limits import is_evaluable_limit_type
    except Exception as e:
        return _err(f"compliance_limits_unavailable: {e}")

    mgr = _get_manager()
    if mgr is None:
        return _err("compliance_manager_unavailable")

    if not limit_type:
        return _err("limit_type is required")
    try:
        lt = LimitType(str(limit_type).upper())
    except ValueError:
        return _err(f"invalid limit_type: {limit_type!r}")

    # 审计 2026-09-13 (MS-A-09): 与 load_from_file 的 BUG-DG-201 政策对齐 ——
    # 引擎只评估白名单内 6 类, 其余类型注册后静默落空。对外注册口必须拒绝,
    # 不得返回 ok 让用户以为限额已生效（"配了但没生效" = 静默放行）。
    if not is_evaluable_limit_type(lt):
        return _err(
            f"limit_type {lt.value} is not evaluable by the engine "
            "(check_can_open supports 6 types); rejected to avoid a "
            "silently-unenforced limit"
        )

    try:
        max_v = float(max_value)
    except Exception:
        return _err(f"invalid max_value: {max_value!r}")
    if max_v <= 0:
        return _err("max_value must be > 0")
    # UC-AUDIT-01: 比例单口径 (与 ComplianceLimitManager.add_limit 同源契约),
    # 越界注册即拒, 防「按绝对金额理解的比例限额」静默永不触发。
    if max_v > 1:
        return _err(
            f"max_value must be a ratio in (0, 1], got {max_v!r}; "
            "use fat_finger.max_notional for absolute-amount limits"
        )

    warn_v = float(warn_value) if warn_value is not None else None
    if warn_v is not None and warn_v >= max_v:
        return _err("warn_value must be < max_value")

    # G-004: add 是覆盖语义 (同 limit_type+scope 覆盖旧值) —— 审批/回滚链需要
    # 旧值快照. rollback_tool=remove 是错误语义 (把「调大限额」回滚成「删限额」,
    # 比原操作更危险); 正确回滚=用 previous_value 重新 add 恢复旧值.
    previous: dict[str, Any] | None = None
    try:
        snap = mgr.snapshot()
        details = getattr(snap, "details", {}) or {}
        for detail in details.values():
            if str(detail.get("type", "")) == lt.value and detail.get("scope") == scope:
                previous = dict(detail)
                break
    except Exception:
        logger.warning("add_compliance_limit 旧值快照失败", exc_info=True)

    try:
        mgr.add_limit(
            limit_type=lt,
            max_value=max_v,
            warn_value=warn_v,
            description=str(description or "")[:500],
            scope=str(scope) if scope else None,
        )
        return _ok(
            limit_type=lt.value,
            max_value=max_v,
            warn_value=warn_v,
            scope=scope,
            description=description,
            previous_value=previous.get("max_value") if previous else None,
            previous_warn_value=previous.get("warn_value") if previous else None,
        )
    except Exception as e:
        logger.exception("add_compliance_limit 异常")
        return _err(str(e))


async def _remove_compliance_limit(
    *,
    limit_type: str,
    scope: str | None = None,
    **_: Any,
) -> dict[str, Any]:
    """移除合规限额. 返回 ``removed=true/false`` 表示是否真的删除了一条."""
    try:
        from my_trader_pkg.risk.compliance_limits import LimitType
    except Exception as e:
        return _err(f"compliance_limits_unavailable: {e}")

    mgr = _get_manager()
    if mgr is None:
        return _err("compliance_manager_unavailable")

    if not limit_type:
        return _err("limit_type is required")
    try:
        lt = LimitType(str(limit_type).upper())
    except ValueError:
        return _err(f"invalid limit_type: {limit_type!r}")

    try:
        removed = mgr.remove_limit(lt, str(scope) if scope else None)
        return _ok(removed=bool(removed), limit_type=lt.value, scope=scope)
    except Exception as e:
        logger.exception("remove_compliance_limit 异常")
        return _err(str(e))


# ──────────────────────────────────────────────────────────────────
# 注册入口
# ──────────────────────────────────────────────────────────────────


def register_all(dispatcher: Any | None = None) -> None:
    """注册合规管理工具 (1 读 + 2 写)."""
    del dispatcher  # 未使用
    registry = get_tool_registry()

    # ── 1. list_compliance_limits ────────────────────────────────────
    registry.register(
        ToolSchema(
            name="list_compliance_limits",
            description=(
                "列出当前 ComplianceLimitManager 中已配置的所有合规限额. "
                "可按 type_filter 过滤 (SINGLE_INSTRUMENT / SINGLE_INDUSTRY / "
                "SINGLE_ISSUER / LIQUIDITY_RATIO / TOTAL_EQUITY_RATIO 等)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "type_filter": p("string", "限额类型过滤"),
                },
                "required": [],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "total": p("integer"),
                    "limits": p("array"),
                    "type_filter": p("string"),
                },
            },
            # RULING-5 (2026-09-28 用户裁决实施): 账户/资金/交易意图类读面收紧到
            # [trader,pm,admin] —— research 最小权出口 (DSH) 只服务研究数据,
            # 实盘账户明细不在其用途内; 单用户 admin/trader 登录不受影响。
            rbac_scope=["trader", "pm", "admin"],
            category="compliance",
            latency_class="read_snapshot",
            tags=["合规", "限额", "查询"],
            rate_limit="60/min",
        ),
        handler=_list_compliance_limits,
    )

    # ── 2. add_compliance_limit ──────────────────────────────────────
    registry.register(
        ToolSchema(
            name="add_compliance_limit",
            description=(
                "新增或更新合规限额. 同 (limit_type, scope) 已存在则覆盖, "
                "覆盖时返回 previous_value/previous_warn_value. "
                "max_value 为比例口径 (0, 1]; > 1 会被拒绝 (绝对金额限额请用 "
                "fat_finger.max_notional / net_exposure.max). "
                "⚠️ destructive 操作, 需 admin 权限 + 审批 + WORM 审计. "
                "回滚指引: 覆盖类变更的回滚 = 以 previous_value 重新 add 恢复旧值, "
                "不得调 remove_compliance_limit (删限额比调大更危险)."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "limit_type": p(
                        "string",
                        "限额类型",
                        enum=[
                            "SINGLE_INSTRUMENT",
                            "SINGLE_INSTRUMENT_NAV",
                            "SINGLE_INDUSTRY",
                            "SINGLE_ISSUER",
                            "TOTAL_EQUITY_RATIO",
                            "LIQUIDITY_RATIO",
                            "SINGLE_SECTOR",
                            "CUSTOM",
                            "ASSET_ALLOCATION_EQUITY_MAX",
                            "ASSET_ALLOCATION_EQUITY_MIN",
                            "TOP5_HOLDINGS",
                            "TOP10_HOLDINGS",
                        ],
                    ),
                    "max_value": p("number", "比例上限 (0, 1]; > 1 拒绝", minimum=0),
                    "warn_value": p("number", "预警值; 留空则自动 = max_value × 0.9"),
                    "description": p("string", "限额描述 (≤ 500 字)"),
                    "scope": p("string", "范围 (如行业名/发行人名), 留空表示组合层"),
                },
                "required": ["limit_type", "max_value"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "limit_type": p("string"),
                    "max_value": p("number"),
                    "warn_value": p("number"),
                    "scope": p("string"),
                    "description": p("string"),
                    "error": p("string"),
                },
            },
            category="compliance",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            # G-004 审计追补: add 是覆盖语义, 一键回滚指向 remove 会把「调大限额」
            # 回滚成「删限额」(更危险); 正确回滚 = 用返回的 previous_value 重新 add.
            rollback_tool="add_compliance_limit",
            tags=["合规", "限额", "新增", "需审批", "admin"],
            rate_limit="3/min",
        ),
        handler=_add_compliance_limit,
    )

    # ── 3. remove_compliance_limit ───────────────────────────────────
    registry.register(
        ToolSchema(
            name="remove_compliance_limit",
            description=(
                "移除合规限额. 返回 removed=true 表示真的删除了一条, false 表示原本就没有. "
                "⚠️ destructive 操作: 移除限额等于放开风险敞口, 需 admin + 审批 + WORM 审计. "
                "回滚指引: 回滚 = 以被删规则完整参数 (limit_type/max_value/warn_value/scope) "
                "重新 add, 删除前须先从 WORM 审计链取回规则快照."
            ),
            parameters={
                "type": "object",
                "properties": {
                    "limit_type": p("string", "限额类型"),
                    "scope": p("string", "范围, 留空表示组合层"),
                },
                "required": ["limit_type"],
            },
            returns={
                "type": "object",
                "properties": {
                    "success": p("boolean"),
                    "removed": p("boolean"),
                    "limit_type": p("string"),
                    "scope": p("string"),
                    "error": p("string"),
                },
            },
            category="compliance",
            latency_class="ai_decision",
            side_effect="destructive",
            require_confirmation=True,
            audit_level="worm",
            rbac_scope=["admin"],
            rollback_tool="add_compliance_limit",
            tags=["合规", "限额", "移除", "需审批", "admin"],
            rate_limit="3/min",
        ),
        handler=_remove_compliance_limit,
    )

    logger.info("AI 合规管理工具已注册 (3 个: 1 读 + 2 写)")


__all__ = ["register_all"]
