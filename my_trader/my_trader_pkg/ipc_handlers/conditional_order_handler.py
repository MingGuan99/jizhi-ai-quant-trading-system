"""条件单/简单条件单处理器 (C-06 收敛拆分).

IPC 薄适配：sanitize / 审计 / 调 ``ConditionalService``。
建设权威：``docs/条件单彻底收敛_完整建设SPEC_20260825.md``。
禁止再 ``getattr(nt_cond_manager)`` 或合并两套 manager 投影。

历史（2026-08-21 Phase 5/6）：OCO / Bracket / PRICE 曾直连
``NTConditionalManager``，trailing / TIME_AT 走旧引擎，撤销/列表双路由。
该双路由已被 2026-08-25 门面取代，不得再当现行口径。
"""

from __future__ import annotations

import logging
import math
import re
from typing import Any

from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.rate_limiter import SlidingWindowCounter
from nautilus_trader.model import OrderSide
from typing import Any as Order

from my_trader_pkg.ipc_handlers.base import CommandHandler, _not_wired_reason

logger = logging.getLogger(__name__)

# P2-04 FIX: 参数注入攻击防护
# 允许的字符：字母、数字、下划线、连字符、点、冒号、斜杠
_SAFE_STRING_PATTERN = re.compile(r"^[\w\-\.:/]+$")
# 最大字符串长度
_MAX_STRING_LENGTH = 256
# 危险字符模式（SQL 注入、脚本注入等）
_DANGEROUS_PATTERNS = [
    re.compile(r'[;\'"\\]'),  # SQL 注入相关字符
    re.compile(r"<[^>]*>"),  # HTML/XML 标签
    re.compile(r"\$\{.*\}"),  # 模板注入
    re.compile(r"__\w+__"),  # Python 魔法方法
]

# Service 级 kill switch（与 ConditionalService.enabled 同源）：
# 关闭后创建失败；列表仍返回账本（标注 disabled）；撤销仍可用。
_CONDITIONAL_ORDERS_ENABLED = True

_CONDITIONAL_DISABLED_REASON = (
    "条件单创建功能当前已禁用：运维已将条件单创建开关回退"
    "（_CONDITIONAL_ORDERS_ENABLED=False 或 ConditionalService.enabled=False）。"
    "列表与撤销仍可用，以便处理 ORPHAN。"
)


def _sanitize_string(value: Any, field_name: str, max_length: int = _MAX_STRING_LENGTH) -> str:
    """清理字符串参数，防止注入攻击.

    P2-04 FIX: 参数注入攻击防护。

    Args:
        value: 输入值
        field_name: 字段名（用于错误消息）
        max_length: 最大长度

    Returns:
        清理后的字符串

    Raises:
        ValueError: 如果检测到危险字符或长度超限
    """
    if value is None:
        return ""
    s = str(value).strip()
    if len(s) > max_length:
        raise ValueError(f"{field_name} 长度超限（最大 {max_length}）")
    # 检查危险模式
    for pattern in _DANGEROUS_PATTERNS:
        if pattern.search(s):
            raise ValueError(f"{field_name} 包含不允许的字符")
    return s


def _sanitize_instrument_id(value: Any) -> str:
    """清理 instrument_id 参数.

    P2-04 FIX: 专门处理 instrument_id 格式（如 SSE.600000）。
    """
    if value is None:
        return ""
    s = str(value).strip().upper()
    if len(s) > 32:
        raise ValueError("instrument_id 长度超限")
    if s and not _SAFE_STRING_PATTERN.match(s):
        raise ValueError("instrument_id 包含非法字符")
    return s


# P2-20260522-05 姊妹:OCO/Bracket sub-order 必须为数值的字段白名单.
# mgr 端 conditional_shared._validate_order_dict 用 int(raw_qty) / float(raw_price)
# 把 quantity=True 当 1 张、price=True 当 1.0 元通过校验下单 (int(True)=1, float(True)=1.0).
# 在 IPC handler 入口提前拦截 bool, 与 trailing/simple handler 的姊妹防御策略对齐.
# bool 在 NumericFields 之外的字段允许 (reduce_only/post_only 等扩展位).
_NUMERIC_FIELDS_REJECTING_BOOL = frozenset(
    {
        "quantity",
        "price",
        "trigger_price",
        "activation_price",
        "trail_distance",
        "trail_pct",
        "expire_at",
        "stop_price",
    }
)


def _sanitize_order_dict(order: Any, field_name: str, max_depth: int = 5) -> dict[str, Any]:
    """清理订单字典参数.

    P2-04 FIX: 递归清理订单字典中的字符串值。
    AUDIT-10 FIX: 添加 max_depth 防止无限递归。
    P2-20260522-05 姊妹: numeric 字段 bool 入参拒。
    """
    if max_depth <= 0:
        raise ValueError("嵌套深度超限")
    if not isinstance(order, dict):
        raise ValueError(f"{field_name} 必须是字典")
    result = {}
    for k, v in order.items():
        # 键名白名单
        if not isinstance(k, str) or not _SAFE_STRING_PATTERN.match(k):
            raise ValueError(f"{field_name} 包含非法键名: {k!r}")
        # C-11 FIX: IPC 入口忽略内部字段，由服务端自动生成
        _INTERNAL_FIELDS = {"__conditional_id", "__conditional_type", "__conditional_source"}
        if k in _INTERNAL_FIELDS:
            continue
        # 值清理
        if isinstance(v, str):
            result[k] = _sanitize_string(v, f"{field_name}.{k}")
        elif isinstance(v, bool):
            # MUST 在 (int, float) 之前 —— bool 是 int 子类, isinstance(True, int) 为 True.
            # numeric 字段的 bool 走类型攻击路径, 立即拒.
            if k in _NUMERIC_FIELDS_REJECTING_BOOL:
                raise ValueError(f"{field_name}.{k} 必须为数值类型 (int/float), 禁止 bool")
            result[k] = v  # type: ignore[assignment]
        elif isinstance(v, (int, float, type(None))):
            # 第八轮 G1 修复: 数值字段 NaN/Inf 经 msgpack 帧可达, 原样收纳会在
            # nt_conditional_factory 才被拒(账本已写 PENDING_PERSIST + 审计前缀
            # 丢失)。handler 层 isfinite 预检, fail-closed。
            if isinstance(v, float) and not math.isfinite(v):
                raise ValueError(f"{field_name}.{k} 必须为有限数: {v!r}")
            result[k] = v  # type: ignore[assignment]
        elif isinstance(v, dict):
            result[k] = _sanitize_order_dict(v, f"{field_name}.{k}", max_depth - 1)  # type: ignore[assignment]
        else:
            raise ValueError(f"{field_name}.{k} 类型不支持: {type(v).__name__}")
    return result


# ──────────────────────────────────────────────────────────────────────────
# Phase 5 重锚：NT 侧订单构建与投影辅助（权威实现，AI 工具面复用）
# ──────────────────────────────────────────────────────────────────────────

# NT 订单状态唯一权威源是 NT 订单 FSM（nt_conditional_manager 不维护第二份状态机），
# 投影仅读取腿订单当前状态；终态集合与 NT Order.is_closed 语义一致。
_NT_CLOSED_STATUSES = frozenset({"FILLED", "CANCELED", "REJECTED", "EXPIRED", "DENIED"})

# 简单条件单 TIME_AT 触发类型常量（口径对齐 conditional_shared._SIMPLE_TRIGGER_TIME_AT）
_SIMPLE_TRIGGER_TIME_AT = "TIME_AT"

# 简单条件单「涨跌幅 % 触发」（R11 ⚖B-5b）：这两个方向**不是**引擎触发类型，
# 只在 handler 入口做「百分比 → 绝对价」换算，换算后落回 PRICE_ABOVE/PRICE_BELOW，
# 复用既有触发求值链路（不新增第二套 eval）。见 conditional/conditional_pct_trigger.py。
_SIMPLE_TRIGGER_PCT_ABOVE = "PCT_ABOVE"
_SIMPLE_TRIGGER_PCT_BELOW = "PCT_BELOW"
_SIMPLE_VALID_TRIGGER_TYPES = (
    "PRICE_ABOVE",
    "PRICE_BELOW",
    _SIMPLE_TRIGGER_TIME_AT,
    _SIMPLE_TRIGGER_PCT_ABOVE,
    _SIMPLE_TRIGGER_PCT_BELOW,
)


def nt_cond_manager_not_wired_reason(feature: str) -> str:
    """条件单门面未接线时的明确中文说明（区别于禁用闸文案）."""
    return (
        f"{feature}暂不可用：ConditionalService 未接线。"
        "该门面由 setup_ipc_and_bridge 构造并注入 dispatcher.conditional_service；"
        "注入失败时创建入口保持关闭。"
    )


def _new_cond_coid() -> str:
    """生成条件单腿 client_order_id（口径对齐工厂默认 COND-<uuid16>）."""
    return f"COND-{uuid_hex()[:16]}"


def _spec_coid(spec: dict[str, Any]) -> str:
    """取 spec 中合法的 client_order_id（仅 str 认可），缺失/非法则生成."""
    raw = spec.get("client_order_id")
    if isinstance(raw, str) and raw:
        return raw
    return _new_cond_coid()


def _oco_specs_with_linked_coids(
    primary: dict[str, Any], secondary: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """为 OCO 两腿补齐互指 client_order_id.

    NT 订单构建后属性只读，OCO 关联字段（contingency_type / linked_order_ids）
    必须在工厂构建期写入；两腿互指需要先确定彼此 coid。
    """
    p_coid = _spec_coid(primary)
    s_coid = _spec_coid(secondary)
    return (
        dict(primary, client_order_id=p_coid),
        dict(secondary, client_order_id=s_coid),
    )


def _order_side_str(order: Order) -> str:
    """订单方向 → 旧口径字符串（BUY/SELL）."""
    return "BUY" if order.side == OrderSide.BUY else "SELL"


def _leg_summary(order: Order, role: str) -> dict[str, Any]:
    """单腿摘要投影（供创建响应 data.legs 与列表渲染）."""
    # 注意: 触发型订单（StopMarket 等）没有 price 属性（Cython 属性访问抛
    # AttributeError）, 必须先 getattr 取 price, 缺失再取 trigger_price.
    price = getattr(order, "price", None)
    if price is None:
        price = getattr(order, "trigger_price", None)
    return {
        "role": role,
        "client_order_id": order.client_order_id.value,
        "instrument_id": str(order.instrument_id),
        "side": _order_side_str(order),
        "quantity": int(order.quantity),
        "price": float(price) if price is not None else None,
        "order_type": order.order_type.name,
        "status": order.status_string(),
    }


def _project_nt_condition(
    cond_id: str,
    kind: str,
    legs: list[tuple[str, Order]],
    notes: str,
) -> dict[str, Any]:
    """创建成功响应的 data 投影（旧 to_wire 字段兼容 + 新增 legs/states 摘要）.

    字段映射（旧 ``ConditionalOrderBase.to_wire`` → 新投影）：

    - ``id`` / ``type``: 同旧语义（cond_id / OCO|BRACKET|SIMPLE）；
    - ``status``: 聚合投影 —— 存在未终态腿为 ACTIVE，全终态为 CLOSED（NT 订单
      FSM 是唯一状态权威源，逐腿状态见 ``states`` 与 ``legs[].status``）；
    - ``instrument_id`` / ``strategy_id``: 取首腿订单对应字段；
    - ``created_at_ns`` / ``updated_at_ns``: 取首腿订单 ``ts_init`` / ``ts_last``；
    - ``notes``: 创建请求回显（NT 订单模型无 notes 字段，不回写订单；规格元数据
      规格耐久走 SQLite 账本，禁止再走 ``persist_conditional_meta``）；
    - ``error_message``: 恒 None（新模型无该字段）；
    - ``states``: 新增 —— ``"<KIND> role=STATUS,..."`` 腿状态投影串（同 manager.states）；
    - ``legs``: 新增 —— 逐腿摘要（role/client_order_id/instrument_id/side/quantity/
      price/order_type/status）。
    """
    statuses = [f"{role}={order.status_string()}" for role, order in legs]
    states = f"{kind} " + ",".join(statuses)
    closed = bool(legs) and all(order.is_closed for _, order in legs)
    first = legs[0][1]
    return {
        "id": cond_id,
        "type": kind,
        "status": "CLOSED" if closed else "ACTIVE",
        "states": states,
        "instrument_id": str(first.instrument_id),
        "strategy_id": first.strategy_id.value,
        "created_at_ns": first.ts_init,
        "updated_at_ns": first.ts_last,
        "notes": notes,
        "error_message": None,
        "legs": [_leg_summary(order, role) for role, order in legs],
    }


def _project_nt_list_entries(states: dict[str, str]) -> list[dict[str, Any]]:
    """把 manager.states() 投影成列表条目（合并列表视图的 NT 侧）.

    ``states()`` 是 NT 管理器唯一公开状态投影（cond_id → ``"<KIND> role=STATUS,..."``），
    不含标的信息，故 ``instrument_id`` 置空、``type``/``status`` 由投影串解析：

    - ``type``: 投影串首段（OCO / BRACKET / SIMPLE）；
    - ``status``: 聚合（存在未终态腿 → ACTIVE；全终态 → CLOSED）；
    - ``states``: 原投影串（保留逐腿状态细节）；
    - ``legs``: ``[{"role", "status"}]`` 解析腿表；
    - ``source``: 固定 ``"nt"``（标识来源为 NT 管理器）。
    """
    entries: list[dict[str, Any]] = []
    for cond_id, text in states.items():
        kind, _, legs_text = text.partition(" ")
        parsed_legs: list[dict[str, str]] = []
        leg_statuses: list[str] = []
        for part in legs_text.split(","):
            role, _, status = part.partition("=")
            if role and status:
                parsed_legs.append({"role": role, "status": status})
                leg_statuses.append(status)
        closed = bool(leg_statuses) and all(s in _NT_CLOSED_STATUSES for s in leg_statuses)
        entries.append(
            {
                "id": cond_id,
                "type": kind,
                "status": "CLOSED" if closed else "ACTIVE",
                "states": text,
                "legs": parsed_legs,
                "instrument_id": "",
                "source": "nt",
            }
        )
    return entries


class ConditionalOrderHandler(CommandHandler):
    """条件单/简单条件单处理器."""

    # P1-07 FIX: 创建操作速率限制（滑动窗口）
    # A-12 收敛 (2026-05-09): 走 common.rate_limiter.SlidingWindowCounter 统一原语,
    # 替代 list-of-timestamps + 手动 cutoff 实现; 行为等价 (10s 窗口, 30 次上限).
    _rate_limit_window: float = 10.0  # 窗口大小（秒）
    _rate_limit_max: int = 30  # 窗口内最大创建次数

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._rate_limit_counter = SlidingWindowCounter(
            window_seconds=self._rate_limit_window,
            max_count=self._rate_limit_max,
        )

    def _check_rate_limit(self) -> bool:
        """检查创建操作是否超过速率限制.

        Returns:
            True 表示允许，False 表示超限
        """
        import time

        return self._rate_limit_counter.try_acquire(time.monotonic())

    def _conditional_disabled_response(
        self, audit_cmd: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """条件单创建 kill switch：模块开关或 Service.enabled=False 时硬禁用创建.

        撤销 / 查询入口不调用本方法。关闭后列表仍可读账本。
        """
        svc = getattr(self._d, "conditional_service", None)
        service_on = True if svc is None else bool(getattr(svc, "enabled", True))
        if _CONDITIONAL_ORDERS_ENABLED and service_on:
            return None
        self.audit(audit_cmd, payload, False, _CONDITIONAL_DISABLED_REASON)
        return {"success": False, "error": _CONDITIONAL_DISABLED_REASON}

    def nt_cond_manager(self) -> Any:
        """兼容旧测试名：返回 Service 私有 NT 管理器，生产路径禁止当路由用."""
        svc = self.conditional_service()
        if svc is not None:
            return svc.nt_manager
        return None

    def conditional_service(self) -> Any:
        """取 ConditionalService（唯一产品门面）."""
        return getattr(self._d, "conditional_service", None)

    # ---- 高级条件单 ----

    async def on_conditional_create_oco(self, payload: dict[str, Any]) -> dict[str, Any]:
        # 灰度回退闸（kill switch，保留在最前；Phase 6 起默认 True，回退运维口径见模块头部注释）.
        _disabled = self._conditional_disabled_response("cmd_conditional_create_oco", payload)
        if _disabled is not None:
            return _disabled
        # P1-07 FIX: 速率限制检查
        if not self._check_rate_limit():
            err = "创建操作过于频繁，请稍后重试"
            self.audit("cmd_conditional_create_oco", payload, False, err)
            return {"success": False, "error": err}
        svc = self.conditional_service()
        if svc is None:
            err = nt_cond_manager_not_wired_reason("条件单 OCO")
            self.audit("cmd_conditional_create_oco", payload, False, err)
            return {"success": False, "error": err}
        # P2-04 FIX: 参数注入攻击防护
        # P2-20260522-05 姊妹: ValueError 统一前缀 "invalid args:", 与
        # on_conditional_create_trailing / on_simple_conditional_create 一致,
        # 保证 audit grep 拒单留痕模式统一.
        try:
            primary_raw = payload.get("primary_order")
            secondary_raw = payload.get("secondary_order")
            if not isinstance(primary_raw, dict) or not isinstance(secondary_raw, dict):
                raise ValueError("primary_order and secondary_order dicts required")
            primary = _sanitize_order_dict(primary_raw, "primary_order")
            secondary = _sanitize_order_dict(secondary_raw, "secondary_order")
            # P3 follow-up (PR #239/#242 trigger_time 收口外延): notes 字面值容器逃逸.
            # 一刀切: 非 str (且非 None, _sanitize_string 把 None 折成 "") 即拒.
            notes_raw = payload.get("notes", "")
            if notes_raw is not None and not isinstance(notes_raw, str):
                raise ValueError(f"notes 必须为字符串, 禁止 {type(notes_raw).__name__} 类型")
            notes = _sanitize_string(notes_raw, "notes")
        except ValueError as e:
            err = f"invalid args: {e}"
            self.audit("cmd_conditional_create_oco", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = svc.create(
                {
                    "type": "OCO",
                    "primary_order": primary,
                    "secondary_order": secondary,
                    "notes": notes,
                }
            )
            self.audit(
                "cmd_conditional_create_oco",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("create_oco 执行异常")
            self.audit("cmd_conditional_create_oco", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_conditional_create_bracket(self, payload: dict[str, Any]) -> dict[str, Any]:
        # 灰度回退闸（kill switch，保留在最前；Phase 6 起默认 True，回退运维口径见模块头部注释）.
        _disabled = self._conditional_disabled_response("cmd_conditional_create_bracket", payload)
        if _disabled is not None:
            return _disabled
        # P1-07 FIX: 速率限制检查
        if not self._check_rate_limit():
            err = "创建操作过于频繁，请稍后重试"
            self.audit("cmd_conditional_create_bracket", payload, False, err)
            return {"success": False, "error": err}
        svc = self.conditional_service()
        if svc is None:
            err = nt_cond_manager_not_wired_reason("条件单 Bracket")
            self.audit("cmd_conditional_create_bracket", payload, False, err)
            return {"success": False, "error": err}
        # P2-04 FIX: 参数注入攻击防护
        # P2-20260522-05 姊妹: ValueError 统一前缀 "invalid args:" 见 OCO 同段注释.
        try:
            entry_raw = payload.get("entry_order")
            tp_raw = payload.get("take_profit_order")
            sl_raw = payload.get("stop_loss_order")
            if (
                not isinstance(entry_raw, dict)
                or not isinstance(tp_raw, dict)
                or not isinstance(sl_raw, dict)
            ):
                raise ValueError("entry_order, take_profit_order, stop_loss_order dicts required")
            entry = _sanitize_order_dict(entry_raw, "entry_order")
            tp = _sanitize_order_dict(tp_raw, "take_profit_order")
            sl = _sanitize_order_dict(sl_raw, "stop_loss_order")
            # P3 follow-up: notes 容器逃逸, 同 OCO handler 注释.
            notes_raw = payload.get("notes", "")
            if notes_raw is not None and not isinstance(notes_raw, str):
                raise ValueError(f"notes 必须为字符串, 禁止 {type(notes_raw).__name__} 类型")
            notes = _sanitize_string(notes_raw, "notes")
        except ValueError as e:
            err = f"invalid args: {e}"
            self.audit("cmd_conditional_create_bracket", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = svc.create(
                {
                    "type": "BRACKET",
                    "entry_order": entry,
                    "take_profit_order": tp,
                    "stop_loss_order": sl,
                    "notes": notes,
                }
            )
            self.audit(
                "cmd_conditional_create_bracket",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("create_bracket 执行异常")
            self.audit("cmd_conditional_create_bracket", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_conditional_create_trailing(self, payload: dict[str, Any]) -> dict[str, Any]:
        # 灰度回退闸（kill switch，保留在最前；Phase 6 起默认 True，回退运维口径见模块头部注释）.
        _disabled = self._conditional_disabled_response("cmd_conditional_create_trailing", payload)
        if _disabled is not None:
            return _disabled
        # P1-07 FIX: 速率限制检查
        if not self._check_rate_limit():
            err = "创建操作过于频繁，请稍后重试"
            self.audit("cmd_conditional_create_trailing", payload, False, err)
            return {"success": False, "error": err}
        svc = self.conditional_service()
        if svc is None:
            err = _not_wired_reason("条件单 Trailing Stop", "trader")
            self.audit("cmd_conditional_create_trailing", payload, False, err)
            return {"success": False, "error": err}
        # P2-04 FIX: 参数注入攻击防护
        # P2-20260522-05 姊妹 FIX: bool/NaN/Inf 必须在 handler 层就拒
        #   - `bool` 是 `int` 子类: float(True)=1.0、int(True)=1 把 downstream
        #     helpers (_is_positive_finite_number / _is_positive_integer,
        #     conditional_shared.py) 的显式 isinstance(bool) 拒绝绕过.
        #   - NaN/Inf 经 mgr 抛 ValueError 走 except Exception, audit 文本不
        #     带 "invalid args:" 前缀, 巡检 grep 漏报 — 在 handler 层统一拒.
        try:
            inst = _sanitize_instrument_id(payload.get("instrument_id"))
            side = _sanitize_string(payload.get("side", "LONG"), "side").upper()
            # C-14 FIX: 安全解析 quantity，避免 float 精度丢失
            raw_qty = payload.get("quantity")
            if isinstance(raw_qty, bool):  # bool: int(True)=1 真下 1 股
                raise ValueError("quantity 不能为 bool 类型")
            # 第八轮 G1 修复: int(float('inf')) 抛 OverflowError 逃逸出 handler
            # (except 只捕 TypeError/ValueError, 零审计留痕); 1.5 被 int() 静默
            # 截断为 1。float 预检 isfinite/is_integer, fail-closed。
            if isinstance(raw_qty, float):
                if not math.isfinite(raw_qty) or not raw_qty.is_integer():
                    raise ValueError(f"quantity 必须为正整数: {raw_qty!r}")
                raw_qty = int(raw_qty)
            try:
                qty = int(raw_qty) if raw_qty is not None else 0
            except (TypeError, ValueError, OverflowError):
                qty = 0
            if qty <= 0:
                raise ValueError("quantity 必须为正整数")
            raw_td = payload.get("trail_distance")
            if isinstance(raw_td, bool):  # bool: float(True)=1.0 元绝对距离
                raise ValueError("trail_distance 不能为 bool 类型")
            trail_dist = float(raw_td or 0)
            if not math.isfinite(trail_dist):
                raise ValueError(f"trail_distance 必须为有限数: {trail_dist!r}")
            # P2-20260522-05 姊妹: trail_pct / activation_price 的 float() 转换
            # 必须在外层 try 内, 否则 list/dict 入参的 TypeError 会逃逸 handler、
            # 跳过拒单审计 (原 P2-20260522-05 漏点); 同时显式拒 bool / NaN / Inf.
            trail_pct = payload.get("trail_pct")
            if trail_pct is not None:
                if isinstance(trail_pct, bool):  # bool: float(True)=1.0 = 100% trail 幅度
                    raise ValueError("trail_pct 不能为 bool 类型")
                trail_pct = float(trail_pct)
                if not math.isfinite(trail_pct):
                    raise ValueError(f"trail_pct 必须为有限数: {trail_pct!r}")
            activation = payload.get("activation_price")
            if activation is not None:
                if isinstance(activation, bool):  # bool: float(True)=1.0 元立即触发
                    raise ValueError("activation_price 不能为 bool 类型")
                activation = float(activation)
                if not math.isfinite(activation):
                    raise ValueError(f"activation_price 必须为有限数: {activation!r}")
            # P3 follow-up (PR #239/#242 trigger_time 收口外延): strategy_id / notes
            # 字面值容器逃逸. 一刀切: 非 str 即拒 (None 由 _sanitize_string 折空).
            strategy_id_raw = payload.get("strategy_id", "")
            if strategy_id_raw is not None and not isinstance(strategy_id_raw, str):
                raise ValueError(
                    f"strategy_id 必须为字符串, 禁止 {type(strategy_id_raw).__name__} 类型"
                )
            strategy_id = _sanitize_string(strategy_id_raw, "strategy_id")
            notes_raw = payload.get("notes", "")
            if notes_raw is not None and not isinstance(notes_raw, str):
                raise ValueError(f"notes 必须为字符串, 禁止 {type(notes_raw).__name__} 类型")
            notes = _sanitize_string(notes_raw, "notes")
        except (ValueError, TypeError, OverflowError) as e:
            err = f"invalid args: {e}"
            self.audit("cmd_conditional_create_trailing", payload, False, err)
            return {"success": False, "error": err}
        if not inst or side not in ("LONG", "SHORT") or qty <= 0 or trail_dist <= 0:
            err = (
                f"invalid args: instrument_id={inst!r}, side={side!r}, "
                f"quantity={qty}, trail_distance={trail_dist}"
            )
            self.audit("cmd_conditional_create_trailing", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = svc.create(
                {
                    "type": "TRAILING_STOP",
                    "instrument_id": inst,
                    "side": side,
                    "quantity": qty,
                    "trail_distance": trail_dist,
                    "trail_pct": trail_pct,
                    "activation_price": activation,
                    "strategy_id": strategy_id,
                    "notes": notes,
                    "source": "Web",
                }
            )
            self.audit(
                "cmd_conditional_create_trailing",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("create_trailing_stop 执行异常")
            self.audit("cmd_conditional_create_trailing", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_conditional_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        svc = self.conditional_service()
        if svc is None:
            err = _not_wired_reason("条件单撤销", "trader")
            self.audit("cmd_conditional_cancel", payload, False, err)
            return {"success": False, "error": err}
        cond_id = str(payload.get("id") or "").strip()
        if not cond_id:
            err = "id required"
            self.audit("cmd_conditional_cancel", payload, False, err)
            return {"success": False, "error": err}
        if len(cond_id) > 128 or not all(c.isalnum() or c in "-_" for c in cond_id):
            err = "id 格式非法"
            self.audit("cmd_conditional_cancel", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = svc.cancel(cond_id)
            self.audit(
                "cmd_conditional_cancel",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            return result
        except Exception as e:
            logger.exception("conditional_cancel 执行异常")
            self.audit("cmd_conditional_cancel", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_conditional_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        svc = self.conditional_service()
        if svc is None:
            # 第八轮 G1 修复: 未接线时返回 success=True+空列表, 与「无条件单」不可
            # 区分(前端/对账据此下「没有挂单」结论)。与 create/cancel 的
            # fail-closed 口径对齐。
            err = _not_wired_reason("条件单列表", "trader")
            self.audit("CONDITIONAL_LIST", payload, False, err)
            return {"success": False, "error": err}
        try:
            orders = svc.list(payload if isinstance(payload, dict) else {})
        except Exception as e:
            self.audit("CONDITIONAL_LIST", payload, False, str(e))
            return {"success": False, "error": str(e)}
        self.audit("CONDITIONAL_LIST", payload, True, None)
        return {"success": True, "orders": orders}

    # ---- 简单条件单（PRICE_ABOVE / PRICE_BELOW / TIME_AT） ----

    async def on_simple_conditional_create(self, payload: dict[str, Any]) -> dict[str, Any]:
        # 灰度回退闸（kill switch，保留在最前；Phase 6 起默认 True，回退运维口径见模块头部注释）.
        _disabled = self._conditional_disabled_response("simple_conditional_create", payload)
        if _disabled is not None:
            return _disabled
        # P1-07 FIX: 速率限制检查
        if not self._check_rate_limit():
            err = "创建操作过于频繁，请稍后重试"
            self.audit("simple_conditional_create", payload, False, err)
            return {"success": False, "error": err}
        # P2-04 FIX: 参数注入攻击防护
        try:
            instrument_id = _sanitize_instrument_id(payload.get("instrument_id"))
            trigger_type = _sanitize_string(payload.get("trigger_type", ""), "trigger_type")
            side = _sanitize_string(payload.get("side", "BUY"), "side").upper()
            # 第八轮 G1 修复: 核心形状校验前置到 handler 层。此前 instrument_id/
            # trigger_type/side 的非法值下沉到 ConditionalService._create_trigger 才
            # 被拒(先写账本 PENDING_PERSIST 再拒 + 错误文本不带 "invalid args:"
            # 前缀, 巡检 grep 漏报 + 账本污染)。
            if not instrument_id:
                raise ValueError("instrument_id 必填")
            if trigger_type not in _SIMPLE_VALID_TRIGGER_TYPES:
                raise ValueError(
                    "trigger_type 必须为 PRICE_ABOVE/PRICE_BELOW/TIME_AT/"
                    f"PCT_ABOVE/PCT_BELOW: {trigger_type!r}"
                )
            if side not in ("BUY", "SELL"):
                raise ValueError(f"side 必须为 BUY/SELL: {side!r}")
            # P2-20260522-05 FIX: 非数值 quantity (None / list / dict) 会让 int(...)
            # 抛 TypeError, 与 on_conditional_create_trailing 的 C-14 安全解析做法对齐.
            # P2-20260522-05 姊妹 FIX: 显式拒 bool — int(True)=1 真下 1 股,
            # downstream helper _is_positive_integer 的 bool 拒绝被 int(...) 转换吞掉.
            raw_qty = payload.get("quantity")
            if isinstance(raw_qty, bool):
                # P3 FIX (PR #244 follow-up): 错误前缀统一 "invalid args:", 与
                # trailing/oco/bracket handler 对齐. 巡检 grep "invalid args"
                # 才能完整捕获 simple handler 所有 args 校验拒单.
                err = "invalid args: quantity 不能为 bool 类型"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
            # 第八轮 G1 修复: 同 trailing 的 OverflowError/截断逃逸（float 预检）。
            if isinstance(raw_qty, float):
                if not math.isfinite(raw_qty) or not raw_qty.is_integer():
                    err = f"invalid args: quantity 必须为正整数: {raw_qty!r}"
                    self.audit("simple_conditional_create", payload, False, err)
                    return {"success": False, "error": err}
                raw_qty = int(raw_qty)
            try:
                quantity = int(raw_qty) if raw_qty is not None else 0
            except (TypeError, ValueError, OverflowError):
                quantity = 0
            if quantity <= 0:
                err = "invalid args: quantity 必须为正整数"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
            action = _sanitize_string(payload.get("action", "LIMIT_ORDER"), "action")
            # P3 follow-up (PR #239/#242 trigger_time 收口外延): strategy_id / notes
            # 字面值容器逃逸. 一刀切: 非 str 即拒 (None 由 _sanitize_string 折空).
            strategy_id_raw = payload.get("strategy_id", "")
            if strategy_id_raw is not None and not isinstance(strategy_id_raw, str):
                raise ValueError(
                    f"strategy_id 必须为字符串, 禁止 {type(strategy_id_raw).__name__} 类型"
                )
            strategy_id = _sanitize_string(strategy_id_raw, "strategy_id")
            notes_raw = payload.get("notes", "")
            if notes_raw is not None and not isinstance(notes_raw, str):
                raise ValueError(f"notes 必须为字符串, 禁止 {type(notes_raw).__name__} 类型")
            notes = _sanitize_string(notes_raw, "notes")
            # R-08 FIX: trigger_time 清洗
            trigger_time_raw = payload.get("trigger_time")
            # P3 FIX: trigger_time 类型攻击白名单一刀切.
            # 改成白名单: 必须 None | str. 任何其他类型一律拒. 必须在 truthy 判断
            # 之前 — 否则 0/0.0 走 falsy 短路为 None 绕过此拒.
            if trigger_time_raw is not None and not isinstance(trigger_time_raw, str):
                # P3 FIX (PR #244 follow-up): raise 不自带 "invalid args:" 前缀, 由
                # except 统一加, 与 trailing/oco/bracket handler 风格一致.
                raise ValueError(
                    f"trigger_time 必须为字符串或 None, 禁止 {type(trigger_time_raw).__name__} 类型"
                )
            trigger_time = (
                _sanitize_string(trigger_time_raw, "trigger_time", max_length=64)
                if trigger_time_raw
                else None
            )
        except ValueError as e:
            err = f"invalid args: {e}"
            self.audit("simple_conditional_create", payload, False, err)
            return {"success": False, "error": err}
        # Input type validation (defense in depth)
        # P2-20260522-05 姊妹 FIX: 显式拒 bool, 统一走 "...必须为数值类型" 错误前缀.
        # P3 FIX (PR #244 follow-up): args 校验分支统一 "invalid args:" 前缀.
        for field in ("trigger_price", "price"):
            val = payload.get(field)
            if val is None:
                continue
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                err = f"invalid args: {field} 必须为数值类型"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
            if not math.isfinite(val):
                err = f"invalid args: {field} 必须为有限数: {val!r}"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
        expire_val = payload.get("expire_at")
        if expire_val is not None:
            if isinstance(expire_val, bool) or not isinstance(expire_val, (int, float)):
                err = "invalid args: expire_at 必须为数值类型"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
            if not math.isfinite(expire_val):
                err = f"invalid args: expire_at 必须为有限数: {expire_val!r}"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
        # ⚖B-5b: 涨跌幅 % 触发必须带数值型 trigger_pct（正幅值，单位 %）。
        if trigger_type in (_SIMPLE_TRIGGER_PCT_ABOVE, _SIMPLE_TRIGGER_PCT_BELOW):
            pct_val = payload.get("trigger_pct")
            if isinstance(pct_val, bool) or not isinstance(pct_val, (int, float)):
                err = "invalid args: 涨跌幅触发必须带数值型 trigger_pct"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
            if not math.isfinite(pct_val) or pct_val <= 0:
                err = f"invalid args: trigger_pct 必须为正有限数: {pct_val!r}"
                self.audit("simple_conditional_create", payload, False, err)
                return {"success": False, "error": err}
        svc = self.conditional_service()
        if svc is None:
            err = (
                _not_wired_reason("简单条件单", "trader")
                if trigger_type == _SIMPLE_TRIGGER_TIME_AT
                else nt_cond_manager_not_wired_reason("简单条件单")
            )
            self.audit("simple_conditional_create", payload, False, err)
            return {"success": False, "error": err}
        # ⚖B-5b: 涨跌幅 % → 绝对价（创建时一次换算；昨收缓存陈旧/缺失 ⇒ 拒建，
        # 绝不静默用旧值）。换算后 trigger_type 落回 PRICE_ABOVE/PRICE_BELOW，
        # 既有触发求值链路零改动。
        effective_trigger_type = trigger_type
        effective_trigger_price = payload.get("trigger_price")
        if trigger_type in (_SIMPLE_TRIGGER_PCT_ABOVE, _SIMPLE_TRIGGER_PCT_BELOW):
            try:
                from my_trader_pkg.conditional.conditional_pct_trigger import (
                    PctTriggerRejected,
                    resolve_pct_trigger,
                )

                # 标 `Any`：payload 取值类型为 `Any | None`，直接 `float()` 会被 mypy 判
                # arg-type；`None`/非数值仍照旧抛 TypeError/ValueError（语义不变）。
                raw_trigger_pct: Any = payload.get("trigger_pct")
                effective_trigger_type, effective_trigger_price = resolve_pct_trigger(
                    instrument_id, trigger_type, float(raw_trigger_pct)
                )
            except PctTriggerRejected as e:
                # 昨收缺失/无效/陈旧属数据前置条件拒建（非 args 校验），文案已面向客户。
                self.audit("simple_conditional_create", payload, False, str(e))
                return {"success": False, "error": str(e)}
        try:
            result = svc.create(
                {
                    "type": "TIME_AT"
                    if trigger_type == _SIMPLE_TRIGGER_TIME_AT
                    else "SIMPLE_PRICE",
                    "instrument_id": instrument_id,
                    "trigger_type": effective_trigger_type,
                    "side": side,
                    "quantity": quantity,
                    "action": action,
                    "trigger_price": effective_trigger_price,
                    "trigger_time": trigger_time,
                    "price": payload.get("price"),
                    "expire_at": payload.get("expire_at"),
                    "strategy_id": strategy_id,
                    "notes": notes,
                    "source": "Web",
                }
            )
            self.audit(
                "simple_conditional_create",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            return result
        except ValueError as e:
            self.audit("simple_conditional_create", payload, False, str(e))
            return {"success": False, "error": str(e)}
        except Exception as e:
            logger.exception("simple_conditional_create 执行异常")
            self.audit("simple_conditional_create", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_simple_conditional_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        svc = self.conditional_service()
        if svc is None:
            err = _not_wired_reason("简单条件单撤销", "trader")
            self.audit("simple_conditional_cancel", payload, False, err)
            return {"success": False, "error": err}
        cond_id = str(payload.get("id") or payload.get("order_id") or "").strip()
        if not cond_id:
            self.audit("simple_conditional_cancel", payload, False, "id required")
            return {"success": False, "error": "id required"}
        if len(cond_id) > 128 or not all(c.isalnum() or c in "-_" for c in cond_id):
            err = "id 格式非法"
            self.audit("simple_conditional_cancel", payload, False, err)
            return {"success": False, "error": err}
        try:
            result = svc.cancel(cond_id)
            self.audit(
                "simple_conditional_cancel",
                payload,
                bool(result.get("success")),
                result.get("error"),
            )
            if result.get("success"):
                return {"success": True, "cancelled": result.get("cancelled", [])}
            return result
        except Exception as e:
            logger.exception("simple_conditional_cancel 执行异常")
            self.audit("simple_conditional_cancel", payload, False, str(e))
            return {"success": False, "error": str(e)}

    async def on_simple_conditional_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        svc = self.conditional_service()
        if svc is None:
            # 第八轮 G1 修复: 同 on_conditional_list, 未接线 fail-closed。
            err = _not_wired_reason("简单条件单列表", "trader")
            self.audit("CONDITIONAL_LIST", payload, False, err)
            return {"success": False, "error": err}
        payload = payload if isinstance(payload, dict) else {}
        instrument_id = payload.get("instrument_id")
        status = payload.get("status")
        try:
            orders = []
            for o in svc.list(payload):
                typ = o.get("type")
                if typ not in {"SIMPLE", "SIMPLE_PRICE", "TIME_AT"}:
                    continue
                if instrument_id and o.get("instrument_id") != instrument_id:
                    continue
                if status and o.get("status") != status:
                    continue
                orders.append(o)
        except Exception as e:
            self.audit("CONDITIONAL_LIST", payload, False, str(e))
            return {"success": False, "error": str(e)}
        self.audit("CONDITIONAL_LIST", payload, True, None)
        return {"success": True, "orders": orders}
