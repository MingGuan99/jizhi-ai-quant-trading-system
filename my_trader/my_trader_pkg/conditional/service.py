"""条件单产品门面 —— 创建 / 撤 / 改 / 列表 / 恢复的唯一入口.

建设权威：``docs/条件单彻底收敛_完整建设SPEC_20260825.md``。
IPC / AI / 装配禁止再直连两套 Manager。
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Callable
from typing import Protocol

from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.common.unknown import is_unknown
from my_trader_pkg.conditional.ledger import NT_TYPES
from my_trader_pkg.conditional.ledger import STATUS_ARMED
from my_trader_pkg.conditional.ledger import STATUS_LIVE
from my_trader_pkg.conditional.ledger import STATUS_ORPHAN
from my_trader_pkg.conditional.ledger import STATUS_PENDING_PERSIST
from my_trader_pkg.conditional.ledger import STATUS_TERMINAL
from my_trader_pkg.conditional.ledger import TRIGGER_TYPES
from my_trader_pkg.conditional.ledger import TYPE_BRACKET
from my_trader_pkg.conditional.ledger import TYPE_OCO
from my_trader_pkg.conditional.ledger import TYPE_SIMPLE_PRICE
from my_trader_pkg.conditional.ledger import TYPE_TIME_AT
from my_trader_pkg.conditional.ledger import TYPE_TRAILING_STOP
from my_trader_pkg.conditional.ledger import ConditionalLedger
from my_trader_pkg.conditional.ledger import LedgerFlushError
from my_trader_pkg.conditional.ledger import MemoryLedger
from my_trader_pkg.conditional.ledger import build_record
from my_trader_pkg.conditional.ledger import normalize_type
from my_trader_pkg.env_utils import env_truthy_strict_one

logger = logging.getLogger(__name__)

# Service 级 kill switch（与历史 handler 模块开关同源，关闭后创建失败，列表/撤销仍开）
_CONDITIONAL_ORDERS_ENABLED = True

_DISABLED_REASON = (
    "条件单创建功能当前已禁用：运维已将条件单创建开关回退"
    "（ConditionalService.enabled=False）。列表与撤销仍可用，以便处理 ORPHAN。"
)

_DEGRADED_CREATE_REASON = (
    "条件单恢复汇总不闭合或账本不可写（health=degraded），创建口 fail-closed；"
    "撤/查仍开，请先处理 ORPHAN / 账本。"
)


_ACTIVE_BROKER_STATUSES = frozenset({"SUBMITTING", "SUBMITTED", "ACCEPTED", "PART_FILLED"})
# 柜台已终态：全部腿落在此集合 → 条件单已闭合，恢复时吸收为 TERMINAL 而非 ORPHAN
# （依赖 find_legs_by_coids 富查询；仅活动查询的实现查不到，维持 ORPHAN 保守姿态）。
_TERMINAL_BROKER_STATUSES = frozenset({"FILLED", "CANCELED", "CANCELLED", "REJECTED", "EXPIRED"})
# OCO 任一腿成交（含部分成交）即须撤兄弟腿；FILLED 已不在活动集合里。
_FILL_EVIDENCE_STATUSES = frozenset({"FILLED", "PART_FILLED"})
# 旧引擎运行时枚举，恢复时与账本 ARMED/LIVE 同等视为「触发器仍活」
_TRIGGER_ALIVE_STATUSES = frozenset({STATUS_ARMED, STATUS_LIVE, "ACTIVE", "TRAILING", "TRIGGERING"})
# BS-V04（独立复核 20260929）：``runtime_status`` 的两态区分 ——
# ``ENTRY_FILLED`` 是「激活 pending 子腿」的证据（桥在提交子腿**前**落账本，BS-S08；
# O7 缩量激活下入场是**部分**成交后终态，实际持仓量证据在同笔 ``entry_filled_qty``，
# 标记不蕴含「完全成交」—— 恢复侧按该字段缩量重建）；
# ``CHILDREN_SUBMITTED`` 是「TP/SL 子腿已全部提交柜台」的稳态标记（桥在每条
# 子腿提交**成功后**回写）。恢复侧只认「ENTRY_FILLED + pending_legs 非空」为
# 「崩溃在提交前」，稳态（pending_legs 已清零）不得被误判为重激活对象。
_RUNTIME_ENTRY_FILLED = "ENTRY_FILLED"
_RUNTIME_CHILDREN_SUBMITTED = "CHILDREN_SUBMITTED"

# BS-V23: 账本回写失败（`_rewrite` 返回 False）的成因枚举（日志/error_message 统一措辞）。
_REWRITE_FAIL_REASON = "行缺失/公司行为失效/CAS 未命中/落盘失败"
# BS-X29（24h 审计 20260929 轮，20260930 清偿）: OTO 子腿规格快照表容量上限。
# 快照仅服务「提交返回非 False 但柜台异步拒绝」的回退（BS-W01），正常成交/终态
# 路径不回收 ⇒ 进程内单调增长（引擎常驻 = 慢泄漏）。超上限逐出最旧（LRU）；
# 被逐出的腿若随后被拒，回退走既有「无快照 ⇒ 不回退、留可见告警」分支
# （fail-visible）。4096 条 ≈ 2048 个 bracket 的余量，正常交易日远达不到。
_REMOVED_LEG_SPEC_CAP = 4096
# A2（24h 审计 20260929 轮，20260930 清偿）：拒单回退后的**同进程**重提上限。
# 现状（修复前）：回退只挂回 pending_legs，唯一重激活入口在重启恢复链 ⇒ 已建仓
# 头寸当日退出保护悬空到重启。回退落盘后立即复用 ``_activate_pending_if_needed``
# （含 BS-V18 柜台在途去重 + O7 缩量重建）重提；1 次 = 瞬态拒因（可用量/时序）
# 多一次当日恢复机会，确定性拒因（精度/风控）重提一次即达上限落回「待提交 +
# ERROR」（fail-visible），防拒单风暴。重启后计数归零（恢复链自带 venue 去重）。
_OTO_LEG_RESUBMIT_CAP = 1
#: 重提计数字表容量上限（拒单是稀有事件，1024 远超日常量；防极端日无界增长）。
_OTO_RESUBMIT_COUNT_CAP = 1024
# BS-V18: 「柜台已确认」的本地证据等级 —— 只有这些状态才算「该子腿已到柜台」。
# 关键反直觉点（独立盲审 20260929 实证）：``broker_orders`` 行是在 **order_stock 发送前**
# 写的（status=SUBMITTING），故「有行」≠「已到柜台」；把 SUBMITTING 当已提交会静默
# 丢掉还没真正上柜台的退出保护。
_ACKED_BROKER_STATUSES = frozenset({"SUBMITTED", "ACCEPTED", "PART_FILLED", "FILLED"})
# 已终止且**未成交** —— 保护已失效（仓位可能仍在），不得重提交，且必须 fail-visible。
_CLOSED_UNFILLED_STATUSES = frozenset({"CANCELED", "CANCELLED", "REJECTED", "EXPIRED"})


def _keep_precise_error(ledger: Any, cond_id: str, fallback: str) -> str:
    """BS-V18: ORPHAN 落盘时保留更精确的既有 ``error_message``（不被通用文案覆盖）.

    BS-V18 的收敛路径会写入点名 coid/状态的精确原因；调用方随后写通用原因会丢掉定位
    信息（独立盲审 P2-lite：状态与计数都对，只是归因错）。既有消息为空/不可读时用
    ``fallback``。
    """
    try:
        row = ledger.load_by_id(cond_id)
    except Exception:
        return fallback
    if isinstance(row, dict):
        existing = str(row.get("error_message") or "").strip()
        if existing:
            return existing
    return fallback


def _item_coid(item: dict[str, Any]) -> str:
    """BS-V18: pending 项的子腿 coid（顶层优先，``spec`` 回退；无则空串）.

    单源（此前三处各自拼 ``item.get("client_order_id") or spec.get(...)``，且在同一表达式里
    重复调用 ``item.get("spec")`` 令 mypy 无法收窄类型）。非 dict 的 ``spec`` 按缺失处理。
    """
    spec = item.get("spec")
    if not isinstance(spec, dict):
        spec = {}
    return str(item.get("client_order_id") or spec.get("client_order_id") or "")


def _pending_leg_venue_verdict(rec: dict[str, Any] | None) -> str:
    """BS-V18: 本地 ``broker_orders`` 视图对「该子腿是否已到柜台」的证据等级.

    - ``acked``：柜台已确认（``SUBMITTED``/``ACCEPTED``/``PART_FILLED``/``FILLED``）
      → 视为已提交，不重提交；
    - ``closed``：柜台已终止且未成交（``CANCELED``/``REJECTED``/``EXPIRED``）
      → 不重提交**但保护已失效**，调用方必须 fail-visible（ORPHAN 点名人工）；
    - ``weak``：仅有发送前写的 ``SUBMITTING`` 行或状态未知 → 证据不足，不参与去重；
    - ``absent``：无记录。
    """
    if rec is None:
        return "absent"
    status = str(rec.get("status") or "").upper()
    if status in _ACKED_BROKER_STATUSES:
        return "acked"
    if status in _CLOSED_UNFILLED_STATUSES:
        return "closed"
    return "weak"


class VenueLookup(Protocol):
    """柜台委托查询（走既有 xtquant 恢复适配器，禁止第四套查询）."""

    def find_active_by_coids(self, coids: list[str]) -> dict[str, Any]:
        """返回仍活动的 coid → 柜台记录（有则命中）."""
        ...

    def find_legs_by_coids(self, coids: list[str]) -> dict[str, Any]:
        """返回账本 ``leg_coids`` 在 Repo 中的全部记录（含 FILLED 等终态）."""
        ...


def _load_broker_order_rec(coid: str) -> dict[str, Any] | None:
    from my_trader_pkg.engine.persistence import BrokerOrderRepo

    rec = BrokerOrderRepo.load_by_client_order_id(str(coid), venue="XTQUANT")
    if rec is None:
        rec = BrokerOrderRepo.load_by_client_order_id(str(coid))
    return rec


class BrokerOrderVenueLookup:
    """L3：只查账本 ``leg_coids``，复用 ``BrokerOrderRepo``（xtquant 恢复已写入）.

    禁止再写第四套柜台查询。活动查询不把终态当命中；拆腿对账走 ``find_legs_by_coids``。
    """

    def find_active_by_coids(self, coids: list[str]) -> dict[str, Any]:
        hits: dict[str, Any] = {}
        for coid in coids:
            if not coid:
                continue
            rec = _load_broker_order_rec(str(coid))
            if rec is None:
                continue
            status = str(rec.get("status") or "").upper()
            if status in _ACTIVE_BROKER_STATUSES:
                hits[str(coid)] = rec
        return hits

    def find_legs_by_coids(self, coids: list[str]) -> dict[str, Any]:
        hits: dict[str, Any] = {}
        for coid in coids:
            if not coid:
                continue
            rec = _load_broker_order_rec(str(coid))
            if rec is not None:
                hits[str(coid)] = rec
        return hits


@dataclass
class RestoreSummary:
    ledger: int = 0
    cache_hit: int = 0
    venue_hit: int = 0
    orphan: int = 0
    pending_no_resubmit: int = 0
    terminal_closed: int = 0
    unknown: int = 0
    closed: bool = True
    messages: list[str] = field(default_factory=list)

    def line(self) -> str:
        return (
            f"ledger={self.ledger} cache_hit={self.cache_hit} "
            f"venue_hit={self.venue_hit} orphan={self.orphan} "
            f"pending_no_resubmit={self.pending_no_resubmit} "
            f"terminal_closed={self.terminal_closed} unknown={self.unknown}"
        )

    def check_closed(self) -> bool:
        total = (
            self.cache_hit + self.venue_hit + self.orphan + self.pending_no_resubmit + self.unknown
        )
        self.closed = self.ledger == total
        return self.closed


def _ok(**extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"success": True}
    out.update(extra)
    return out


def _err(msg: str, **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"success": False, "error": msg}
    out.update(extra)
    return out


def _cancel_hook_sent_count(result: Any, requested: Sequence[str]) -> int:
    """解释 ``cancel_legs`` 返回值：空集合=未发出；无返回值的桩视为已受理."""
    if isinstance(result, (list, tuple, set)):
        return len([item for item in result if item])
    if result is None:
        return len([item for item in requested if item])
    return 1 if result else 0


def _instrument_from_spec(spec: dict[str, Any]) -> str:
    for key in ("instrument_id", "symbol"):
        raw = spec.get(key)
        if isinstance(raw, str) and raw:
            return raw
    for nest in (
        spec.get("primary_order"),
        spec.get("entry_order"),
        spec.get("trigger"),
    ):
        if isinstance(nest, dict):
            raw = nest.get("instrument_id") or nest.get("symbol")
            if isinstance(raw, str) and raw:
                return raw
    return ""


def _new_cond_id(prefix: str) -> str:
    return f"{prefix}-{uuid_hex()[:12]}"


def _scalar(value: Any) -> float | int | str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        return value
    return None


def _wire_or_id(obj: Any, cond_id: str) -> dict[str, Any]:
    """把触发器对象折成 dict；MagicMock / 非 dict to_wire 回退为 id."""
    raw = obj.to_wire() if hasattr(obj, "to_wire") else None
    if isinstance(raw, dict):
        return raw
    oid = getattr(obj, "id", cond_id)
    return {"id": oid if isinstance(oid, str) else cond_id}


def _cache_order(cache: Any, coid: str) -> Any | None:
    if cache is None or not coid:
        return None
    getter = getattr(cache, "order", None)
    if getter is None:
        return None
    try:
        from nautilus_trader.model import ClientOrderId

        found = getter(ClientOrderId(coid))
        if found is not None:
            return found
    except Exception:
        logger.debug("Cache.order(ClientOrderId) 未命中，回退原始 coid", exc_info=True)
    found = None
    query_failed = False
    try:
        found = getter(coid)
    except Exception:
        logger.debug("Cache.order 原始 coid 查询失败 coid=%s", coid, exc_info=True)
        query_failed = True
    if query_failed:
        return None
    return found


def _order_status_name(order: Any) -> str:
    status = getattr(order, "status", None)
    name = getattr(status, "name", None)
    out = name if isinstance(name, str) and name else str(status or "")
    out = out.upper()
    # NT 枚举名 PARTIALLY_FILLED 与账本/柜台词汇 PART_FILLED 分裂（xtquant
    # order_state_mapping / BrokerOrderRepo 均写 PART_FILLED）—— 不归一
    # 则 cache 侧部分成交在 _FILL_EVIDENCE / _ACTIVE 两集合都匹配不上。
    if out == "PARTIALLY_FILLED":
        out = "PART_FILLED"
    return out


def _venue_leg_map(venue: VenueLookup | None, coids: list[str]) -> dict[str, Any] | Unknown:
    """柜台腿映射（L3 权威）；查询失败返回 Unknown，禁止折叠成确定空（A-2 三态收敛）."""
    if venue is None:
        return {}
    finder = getattr(venue, "find_legs_by_coids", None)
    if callable(finder):
        try:
            found = finder(coids)
            if isinstance(found, dict):
                return {str(k): v for k, v in found.items()}
        except Exception:
            logger.warning("柜台 find_legs_by_coids 失败，回退活动查询", exc_info=True)
    try:
        found = venue.find_active_by_coids(coids)
    except Exception as e:
        logger.warning("柜台活动委托查询失败: %s", e)
        return Unknown(f"find_active_by_coids failed: {e}")
    return {str(k): v for k, v in (found or {}).items()}


def _merge_leg_statuses(
    coids: list[str],
    *,
    cache: Any,
    venue_map: dict[str, Any],
) -> dict[str, str]:
    statuses: dict[str, str] = {}
    for coid in coids:
        # L2 NT 快照先写；L3 柜台对账（venue_map ← BrokerOrderRepo，恢复适配
        # 器刚从柜台拉回）为权威、后写覆盖。旧序 cache 覆盖 Repo 会把 Repo 已
        # 记的 FILLED 证据盖回陈旧 ACCEPTED → 拆腿检测整体失效。
        found = _cache_order(cache, coid)
        if found is not None:
            statuses[coid] = _order_status_name(found)
        rec = venue_map.get(coid)
        if isinstance(rec, dict):
            statuses[coid] = str(rec.get("status") or "").upper()
    return statuses


def _order_dict_coid(order: Any) -> str:
    if not isinstance(order, dict):
        return ""
    raw = order.get("client_order_id")
    return str(raw) if isinstance(raw, str) and raw else ""


def _bracket_leg_roles(row: dict[str, Any], coids: Sequence[str]) -> tuple[str, str, str]:
    """从 spec / pending_legs / leg_coids 解析 entry / TP / SL。"""
    spec = row.get("spec") if isinstance(row.get("spec"), dict) else {}
    entry = _order_dict_coid((spec or {}).get("entry_order"))
    tp = _order_dict_coid((spec or {}).get("take_profit_order"))
    sl = _order_dict_coid((spec or {}).get("stop_loss_order"))
    for item in row.get("pending_legs") or []:
        if not isinstance(item, dict):
            continue
        role = str(item.get("role") or "")
        cid = str(item.get("client_order_id") or "")
        if not cid:
            cid = _order_dict_coid(item.get("spec"))
        if role == "entry" and cid:
            entry = entry or cid
        elif role == "take_profit" and cid:
            tp = tp or cid
        elif role == "stop_loss" and cid:
            sl = sl or cid
    if not entry and coids:
        entry = str(coids[0])
    return entry, tp, sl


def _invalidation_leg_coids(row: dict[str, Any]) -> list[str]:
    """BRACKET 创建账本的 TP/SL 位于 pending_legs，激活不保证回写 leg_coids。"""
    coids = [str(c) for c in row.get("leg_coids", []) if c]
    if normalize_type(row.get("type"), row) == TYPE_BRACKET:
        coids.extend(c for c in _bracket_leg_roles(row, coids) if c)
    return list(dict.fromkeys(coids))


def _validate_modify_quantity_patch(row: dict[str, Any], patch: dict[str, Any]) -> str | None:
    """D8（申报数量契约差集审计 2026-09-28）：``service.modify`` 改量补闸.

    旧实现把 patch（含 quantity）直接 ``spec.update`` 落账本，改量绕过创建侧
    全部校验 —— 688 BUY 改 150 可落账，恢复/触发后才被通道闸拒。此处对
    quantity patch 过同域工厂权威（整手/科创下限/正整数），SELL 零股不拦。
    返回错误串（拒绝改单）或 ``None``（放行）。
    """
    if "quantity" not in patch:
        return None
    raw = patch.get("quantity")
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return f"改单 quantity 必须为整数，收到 {raw!r}"
    try:
        qty_f = float(raw)
    except (OverflowError, ValueError):
        # 巨整（10**400）无法表达为有限 float：与 inf/nan 同类非法数量。旧写法
        # 直接 ``float(raw).is_integer()`` 会抛未捕获 OverflowError，冒泡成
        # web 500 / IPC Internal error（#4655 同型防御；口径对齐便捷链
        # ``_coerce_int_quantity`` 的 fail-closed 拒收）。
        return f"改单 quantity 非法（超出可表达范围），收到 {type(raw).__name__}"
    if not math.isfinite(qty_f) or not qty_f.is_integer():
        return f"改单 quantity 必须为整数，收到 {raw!r}"
    qty = int(qty_f)
    if qty <= 0:
        return f"改单 quantity 必须为正整数，收到 {raw!r}"
    spec = row.get("spec") or {}
    from my_trader_pkg.conditional.nt_conditional_factory import validate_buy_lot_for_spec

    try:
        validate_buy_lot_for_spec(
            str(spec.get("instrument_id") or ""), str(spec.get("side") or ""), qty
        )
    except ValueError as e:
        return f"改单 quantity 校验失败: {e}"
    return None


def _preserve_settled_status(
    current_status: str, cancel_sent: object, fallback: str, *, keep_orphan: bool = False
) -> str:
    """BS-X18 同族口径：并发窗口内落下的**终态/已撤**原样保留；ORPHAN 人工标志不被擦.

    - `current_status` 取自调用点自己的 fresh read；**注意**：四个委托点的 fresh read 目前发生在
      `_ledger_write_lock` **之外**——`_rewrite` 锁内会自行重读后 CAS（必成功），**并不闭合**
      「守卫读 → 取锁」窗口内的并发写（见本文件 `_rewrite` 附近对 cancel 路径的同类自认），故本函数
      只保证「按现值保留」的口径，不保证「读与写同一临界区」（独立盲审 2026-10-03 指出原文档的
      「必须取自锁内」与代码不符；残余竞态 2026-10-03 已登记 audit24h 台账：低概率、`cancel_sent`
      字段全行合并不丢、下游闸兜底、自愈）；
    - 终态（`STATUS_TERMINAL`）或已发撤单（`cancel_sent` 真值）⇒ **原样返回** `current_status`
      （既不复活成 LIVE，也不降级成 ORPHAN）；
    - `keep_orphan=True` 且当前为 `STATUS_ORPHAN` ⇒ 返回 `STATUS_ORPHAN`（"需人工核对"不可被擦）；
    - 否则返回 `fallback`（调用点各自的既有语义，如 `STATUS_LIVE` / `STATUS_ORPHAN`）。

    收敛为**唯一实现**的原因：四处调用点各自内联同一判据 ⇒ 钉无法做确定性单测（此前三枚钉
    都因"必须凑内部路径"而失败，见 `P-20261003-evidencejudge`）。
    """
    if current_status == STATUS_TERMINAL or cancel_sent:
        return current_status
    if keep_orphan and current_status == STATUS_ORPHAN:
        return STATUS_ORPHAN
    return fallback


class ConditionalService:
    """条件单唯一产品门面."""

    def __init__(
        self,
        *,
        ledger: Any | None = None,
        nt_manager: Any | None = None,
        trigger_manager: Any | None = None,
        bridge: Any | None = None,
        enabled: bool | None = None,
        shadow: bool | None = None,
        venue_lookup: VenueLookup | None = None,
        submit_plain: Callable[[Any], None] | None = None,
        cancel_legs: Callable[[Sequence[str]], Any] | None = None,
    ) -> None:
        self.ledger = ledger if ledger is not None else ConditionalLedger()
        self._lifecycle_lock = threading.RLock()
        # 叶子锁（BS-X18 叶子锁批）：护**账本读-算-写**的最小互斥，专治「同一账本行被
        # 多条路径交错改写」。锁序**恒为** ``_lifecycle_lock → _ledger_write_lock``（单向）：
        # · cancel/modify：先生命周期锁（状态机序列化）→ 再叶子锁（RMW 互斥）；
        # · 事件回调 / 触发闭包（本就不该取生命周期锁）：**只**取叶子锁 ⇒ 杜绝 ABBA。
        self._ledger_write_lock = threading.RLock()
        self._nt = nt_manager
        self._trigger = trigger_manager
        self._bridge = bridge
        self._venue = venue_lookup
        self._submit_plain = submit_plain
        self._cancel_legs = cancel_legs
        if enabled is None:
            try:
                from my_trader_pkg.ipc_handlers.conditional_order_handler import (
                    _CONDITIONAL_ORDERS_ENABLED as _handler_enabled,
                )

                self._enabled = bool(_handler_enabled) and _CONDITIONAL_ORDERS_ENABLED
            except Exception:
                logger.debug("读取 handler 创建开关失败，回退 Service 默认值", exc_info=True)
                self._enabled = _CONDITIONAL_ORDERS_ENABLED
        else:
            self._enabled = bool(enabled)
        if shadow is None:
            self._shadow = env_truthy_strict_one("MT_CONDITIONAL_SHADOW")
        else:
            self._shadow = bool(shadow)
        self._health = "ok"
        self._ledger_writable = True
        self._last_restore: RestoreSummary | None = None
        if self._trigger is not None and self._submit_plain is not None:
            # 写前落盘包装: 开火出腿前先把账本推进到 LIVE+leg_coids,
            # 否则重启后按 ARMED 重注触发器造成重复下单（见 _wrap_plain_submit）。
            self._trigger.plain_submit = self._wrap_plain_submit(self._submit_plain)
        # BS-S08/BS-V04（20260928 / 独立复核 20260929）: 桥 OTO 进度回调 →
        # ① 提交子腿前落 ENTRY_FILLED 标记（FILLED 终态回报会删 broker_orders 行；
        # 崩溃后恢复侧 Cache 无/柜台行无时凭标记重激活 pending TP/SL，否则断保）；
        # ② 每条子腿提交成功后消减 pending_legs（缺此回写时正常成交的稳态账本行与
        # 「提交前崩溃」窗口逐字段相同，恢复侧会用同一 coid 重复提交 TP/SL）。
        # BS-W01（第三次独立复核 20260929）: child_coid → 该腿从 pending_legs 被摘除
        # 时的规格快照（内存态）。被柜台异步拒绝时据此把规格挂回 pending_legs；
        # 同一进程内「提交成功 → 拒绝回报」必成对到达。
        # BS-X29（20260930 有界化）: 经 ``_remember_removed_leg_spec`` 写入，容量
        # 钳 ``_REMOVED_LEG_SPEC_CAP``（超限逐出最旧），不再进程内单调增长。
        self._removed_leg_specs: OrderedDict[str, dict[str, Any]] = OrderedDict()
        # A2（20260930）：拒单回退后的同进程重提计数（child coid → 已重提次数），
        # 有界 LRU（超 ``_OTO_RESUBMIT_COUNT_CAP`` 逐出最旧）。
        self._oto_leg_resubmit_counts: OrderedDict[str, int] = OrderedDict()
        if self._bridge is not None:
            _set_notifier = getattr(self._bridge, "set_oto_progress_notifier", None)
            if callable(_set_notifier):
                _set_notifier(self._on_oto_progress)

    @property
    def nt_manager(self) -> Any:
        return self._nt

    @property
    def bridge(self) -> Any:
        return self._bridge

    @property
    def cancel_legs_wired(self) -> bool:
        return callable(self._cancel_legs)

    def _idle_cancel_without_venue(
        self,
        row: dict[str, Any],
        coids: Sequence[str],
        *,
        venue: VenueLookup | None,
        active_absent: bool | None = None,
    ) -> bool:
        """ORPHAN / PENDING_PERSIST 且柜台无活动腿：用户再撤是空操作，不是假成功.

        LIVE 即使柜台暂无命中也不得走此路——可能是恢复缺口，腿仍挂在柜台上。
        ``active_absent``：调用方**锁外**预查 ``venue.find_active_by_coids`` 的结果
        （True=无活动腿 / False=有活动腿或查询失败）；None=未预查，由本函数自查
        （锁内调用须预查传入，防柜台 I/O 关进叶子锁 —— 2026-10-02 24h 审计 P3）。
        """
        status = str(row.get("ledger_status") or row.get("status") or "")
        if status not in {STATUS_ORPHAN, STATUS_PENDING_PERSIST}:
            return False
        if venue is None or not coids:
            return True
        if active_absent is None:
            active_absent = False
            try:
                active_absent = not bool(venue.find_active_by_coids(list(coids)) or {})
            except Exception as e:
                logger.warning("柜台活动委托查询失败，按有活动腿保守处理（不判定空操作）: %s", e)
                active_absent = False
        return active_absent

    @property
    def enabled(self) -> bool:
        return self._enabled

    @enabled.setter
    def enabled(self, value: bool) -> None:
        self._enabled = bool(value)

    def health(self) -> str:
        if not self._ledger_writable:
            return "degraded"
        if self._last_restore is not None and not self._last_restore.closed:
            return "degraded"
        return self._health

    def _mark_degraded(self, reason: str) -> None:
        self._health = "degraded"
        logger.error("ConditionalService health=degraded: %s", reason)

    def _resolve_cond_id_by_coid(self, coid: str) -> str:
        """按腿 coid 反查条件单 id（耐久的已提交/待提交腿优先，名字解析兜底）.

        BS-V04（独立复核 20260929）: ENTRY_FILLED 标记与「子腿已提交」回写共用
        同一反查口径（单源），避免两条回写路径对「同一 coid 属于哪张条件单」
        给出不同答案。
        """
        rows = self._safe_load_all_rows()
        if rows and not is_unknown(rows):
            for row in rows:
                legs = [str(c) for c in (row.get("leg_coids") or []) if str(c)]
                # 拒单回退会把 coid 从已提交腿移回 pending；重启重放仍须查同一耐久意图。
                pending = {
                    _item_coid(item)
                    for item in (row.get("pending_legs") or [])
                    if isinstance(item, dict)
                }
                if coid in legs or coid in pending:
                    return str(row.get("id") or "")
        if coid.count("-") >= 2:
            return coid.rsplit("-", 2)[0]
        return ""

    def _on_oto_progress(
        self,
        entry_coid: str,
        child_coid: str | None = None,
        failure: str = "",
        phase: str = "",
        entry_filled_qty: int | None = None,
    ) -> bool:
        """BS-S08/BS-V04/BS-W01/BS-V23: 桥 OTO 进度回调入口.

        - ``child_coid=None`` ⇒ 提交子腿**前**（落 ENTRY_FILLED 标记）；
          ``entry_filled_qty`` 非空 = O7 缩量激活（入场**部分**成交后终态），
          部分成交证据随标记**同笔**落账本 —— 标记自此不再蕴含「完全成交」，
          恢复侧重建子腿时按该字段缩量（无字段 = 完全成交历史路径，行为不变）；
        - ``phase="attempt"`` ⇒ **本条子腿即将提交**（BS-V23：先落「尝试」标记，
          崩溃后能分辨「从未提交」与「已尝试但无回报」）；
        - ``phase="aborted"`` ⇒ 该腿**本地提交调用抛异常**（从未到达柜台）→ 清掉尝试标记，
          恢复侧仍可安全重提交（保住退出保护）；
        - ``child_coid`` 非空、``failure`` 空 ⇒ 该子腿已提交柜台；
        - ``failure`` 非空 ⇒ 该子腿被柜台**拒绝**（桥以 ``entry_coid=""`` 调用，
          账本行由 ``child_coid`` 反查）。
        """
        # BS-X18 叶子锁批（2026-10-01）：本回调**只取叶子锁** ``_ledger_write_lock``，绝不取
        # ``_lifecycle_lock`` —— 回调侧取生命周期锁会新建 ``manager._lock → _lifecycle_lock`` 边，
        # 与既有的 ``_lifecycle_lock → manager._lock``（cancel/create/modify/restore 在锁内调
        # ``self._nt.*``）构成 **ABBA 锁序反转**（独立盲审最小模型两线程确定性互等，实测）。
        # 含**外部副作用**的 A2 同进程重提（桥回注 → 真下单）由 ``_mark_child_submit_failed_in_ledger``
        # 在**叶子锁之外**执行（否则生命周期 API 被柜台/桥调用绑住 = HOL 阻塞）。
        # 残留边界（登记在 findings BS-X18）：``restore``/``create`` 路径的写前落盘只持生命周期锁
        # （restore 跑在事件线程起来之前；create 的写前落盘已加叶子锁），与本回调的交错面另批收口。
        if phase not in ("", "attempt", "aborted"):
            return False
        if not child_coid and not failure and not phase:
            with self._ledger_write_lock:
                return self._mark_entry_filled_in_ledger(
                    entry_coid, entry_filled_qty=entry_filled_qty
                )
        child = str(child_coid or "")
        durable = False
        try:
            # 在拒单回退摘除 coid 前固定同一账本身份；不靠日志推断成功。
            cond_id = self._resolve_cond_id_by_coid(str(entry_coid or child))
            if not cond_id or not child:
                logger.warning(
                    "条件单 OTO 进度未确认：账本中查不到该 entry 或子腿身份为空 "
                    "(entry=%r child=%r phase=%r)",
                    entry_coid,
                    child,
                    phase,
                )
                return False
            if failure:
                # 同进程重提有外部副作用，沿用叶子锁外调用，禁止ABBA。
                self._mark_child_submit_failed_in_ledger(entry_coid or child, child, failure)
            else:
                with self._ledger_write_lock:
                    if phase == "attempt":
                        self._mark_child_submit_attempt_in_ledger(entry_coid, child)
                    elif phase == "aborted":
                        self._clear_child_submit_attempt(entry_coid, child)
                    else:
                        self._mark_children_submitted_in_ledger(entry_coid, child)
            with self._ledger_write_lock:
                saved = self.ledger.load_by_id(cond_id)
                if saved is None:
                    return False
                pending = {
                    _item_coid(item)
                    for item in saved.get("pending_legs", [])
                    if isinstance(item, dict)
                }
                recorded = {str(coid) for coid in saved.get("leg_coids", [])}
                attempts = saved.get("child_submit_attempts") or {}
                if failure:
                    if (
                        saved.get("cancel_sent")
                        or str(saved.get("ledger_status") or saved.get("status") or "")
                        == STATUS_TERMINAL
                    ):
                        return True  # 已撤/终态明确吸收拒绝，不复活退出腿。
                    if failure not in str(saved.get("error_message") or ""):
                        return False
                    # 只有本次回退已把腿放回 pending 且从已提交集合移除，
                    # 才能确认本次拒单已经耐久处理；旧 error_message 不能充当回执。
                    return child in pending and child not in recorded
                if phase == "attempt":
                    return child in pending and child not in recorded and child in attempts
                if phase == "aborted":
                    return child in pending and child not in recorded and child not in attempts
                return child in recorded and child not in pending and child not in attempts
        except Exception as exc:
            logger.warning("条件单 OTO 进度无法确认耐久成功，保留待交付: %s", exc)
            durable = False
        return durable

    def _mark_child_submit_failed_in_ledger(
        self, entry_coid: str, child_coid: str, reason: str
    ) -> None:
        """BS-W01 + BS-X18 叶子锁批：子腿被柜台异步拒绝 → 锁内回退标记；**锁外**做同进程重提.

        分层的理由（独立盲审处方）：账本「读-算-写」必须在叶子锁内（与 cancel/modify 及其它
        回调写者互斥）；而 A2 同进程重提会经桥回注**真下单**，属外部副作用，必须移出锁外，
        否则生命周期 API 会被柜台/桥调用绑住（HOL 阻塞），且把「锁内做外部调用」的风险面放大。
        """
        with self._ledger_write_lock:
            plan = self._rollback_child_submit_in_ledger(entry_coid, child_coid, reason)
        if plan is not None:
            self._resubmit_child_after_failure(plan[0], plan[1], reason)

    def _rollback_child_submit_in_ledger(
        self, entry_coid: str, child_coid: str, reason: str
    ) -> tuple[str, str] | None:
        """（叶子锁内调用）回退「已提交」标记；返回 ``(cond_id, child)`` 表示需锁外重提."""

        """BS-W01（第三次独立复核 20260929）: 子腿被柜台异步拒绝 → 回退「已提交」标记.

        ``_mark_children_submitted_in_ledger`` 以 ``submit_order`` **调用返回**为准
        落「该腿已上柜台」；而 NT 引擎侧拒单（价格精度 / 风控 / 可用量）经
        ``OrderDenied`` / ``OrderRejected`` **异步**回报 —— 提交返回非 False 不等于
        订单存活（仓内铁律 ``nt_order_derived_price.md``）。

        若不回退：被拒腿在账本里留下 ``pending_legs=[]`` + ``CHILDREN_SUBMITTED``
        + 无 error ⇒ 恢复侧判据（``pending_legs`` 非空 且 ``ENTRY_FILLED``）不再命中，
        柜台可见兄弟腿时走 ``venue_hit`` 静默闭合 ⇒ **该退出腿永久零保护、无重试、
        无 ORPHAN**（相对 #6623 之前是行为回退）。

        回退语义（与恢复侧判据同源）：
        - 该腿规格挂回 ``pending_legs``（取回 ``_removed_leg_specs`` 快照）；
        - 从 ``leg_coids`` 摘除（它从未在柜台留存）；
        - ``runtime_status`` 退回 ``ENTRY_FILLED``（= 至少一条子腿尚未提交）；
        - 拒绝原因写进 ``error_message``（可见，不静默）；
        - A2（20260930 清偿）：回退落盘后**同进程有界重提**（``_OTO_LEG_RESUBMIT_CAP``
          次/腿），复用 ``_activate_pending_if_needed``（含 BS-V18 柜台在途去重 + O7
          缩量重建）—— 修复前重激活只在重启恢复链，已建仓头寸当日退出保护悬空到重启；
          超限保持待提交（重启恢复/人工，fail-visible）。
        任何异常只告警不抛（回调契约为「永不抛」）。

        **适用面（F6，独立盲审 20260929）**：仅「有 OTO 子腿规格快照（role ∈
        {take_profit, stop_loss}）」的 coid 才回退；OCO 腿 / 入场腿 coid 等一律
        不回退、不写账本（避免污染账本语义与不诚实回执）。

        **已知残余窗口（F8，如实登记）**：``cancel()`` 只要撤腿请求**已发出/部分发出**
        就落 ``cancel_sent``（不改终态）。若该腿实际仍在柜台存活、随后被拒，本回退会被
        撤销闸抑制 ⇒ 该腿仍被永久记为「已提交」（原零保护洞在「撤销尝试后腿仍活」条件下
        复现）。这是**有意的优先级折中**（宁可漏回退，不可复活已撤销腿），需人工按
        ``cancel_sent`` 行核对柜台。
        """
        entry = str(entry_coid or "")
        child = str(child_coid or "")
        if not entry or not child:
            return None
        try:
            cond_id = self._resolve_cond_id_by_coid(entry)
            if not cond_id:
                logger.warning(
                    "子腿拒绝回退: entry=%s 反查 cond_id 失败（child=%s，规格快照保留）",
                    entry,
                    child,
                )
                return None
            target = self.ledger.load_by_id(cond_id)
            if target is None:
                return None
            recorded = [str(c) for c in (target.get("leg_coids") or []) if str(c)]
            pending_now = [
                str((i or {}).get("client_order_id") or "")
                for i in target.get("pending_legs") or []
            ]
            if child not in recorded or child in pending_now:
                # BS-W01: 只对「账本记为已提交」的子腿回退 —— 未登记（从未回调已提交）
                # 或已在 pending 的腿说明本回退不适用（幂等，防重复处理/误挂）。
                return None
            spec_item = self._removed_leg_specs.get(child)
            role = str((spec_item or {}).get("role") or "")
            if spec_item is None or role not in ("take_profit", "stop_loss"):
                # F6（独立盲审 20260929）: 回退**只**适用于本条件单的 OTO 子腿（其提交
                # 成功时 pending 规格被摘除并缓存）。OCO 腿 / 入场腿 coid 等一旦走进原
                # 闸会被写 BRACKET 专用 ``runtime_status``、摘除 ``leg_coids``，且
                # ``error_message`` 谎称「已回退为待提交」而实际什么都没挂回（回执与事实
                # 矛盾）。无规格快照 ⇒ 一律不回退、不写账本，只留可见告警。
                logger.warning(
                    "条件单 %s: coid=%s 被柜台拒绝，但无 OTO 子腿规格快照（role=%r）"
                    "→ 不回退账本（如需处置请人工核对 leg_coids 与柜台）",
                    cond_id,
                    child,
                    role,
                )
                return None
            logger.error(
                "条件单 %s: 子腿 %s 被柜台拒绝（%s）—— 回退账本「已提交」标记"
                "（否则该退出腿永久零保护且重启不回注）",
                cond_id,
                child,
                reason,
            )
            if (
                target.get("cancel_sent")
                or str(target.get("ledger_status") or target.get("status") or "") == STATUS_TERMINAL
            ):
                # BS-W01 追加（独立盲审 20260929 实证）: 该条件单已撤销/已终态
                # （``cancel_sent`` 由 ``cancel()`` 落账本）。此时到达的异步拒单属
                # 正常收尾，**不得**把该腿挂回 ``pending_legs`` —— 否则重启会重新
                # 下出已撤销的退出腿（新行为回归）。
                logger.info(
                    "条件单 %s: 子腿 %s 被拒，但该条件单已撤销/终态（cancel_sent=%s）→ 不回退账本",
                    cond_id,
                    child,
                    bool(target.get("cancel_sent")),
                )
                return None
            coids = [str(c) for c in (target.get("leg_coids") or []) if str(c) and str(c) != child]
            pending = [item for item in (target.get("pending_legs") or []) if item]
            pending.append(spec_item)
            # BS-V23: 柜台已明确拒绝 ⇒ 该腿**未到柜台**，清掉「尝试」标记，
            # 让恢复侧回到「可安全重建重提交」的既有语义（保住退出保护）。
            attempts = dict(target.get("child_submit_attempts") or {})
            attempts.pop(child, None)
            extra: dict[str, Any] = {
                "leg_coids": coids,
                "pending_legs": pending,
                "child_submit_attempts": attempts,
                "runtime_status": _RUNTIME_ENTRY_FILLED,
                "error_message": f"子腿 {child} 被柜台拒绝（{reason}），已回退为待提交",
            }
            # BS-X18 B1（独立盲审 v8，2026-10-03）：回退写不得把 ORPHAN 擦成 LIVE。
            # ORPHAN 是需人工核对的可见标志；其余状态保持既有 LIVE 语义。
            current_status = str(target.get("ledger_status") or target.get("status") or "")
            # F4（独立盲审 2026-10-03）：同族口径统一委托。本处旧式**只看 ORPHAN**、不读
            # `cancel_sent` ⇒ 显式传 False。**等价性前提**：本函数入口的早退守卫（见上方
            # `cancel_sent`/TERMINAL 判据）已排除终态与已撤行 ⇒ 运行期可达组合与旧式全等
            # （盲审计入守卫后 42 组合 0 差异；守卫若被收窄，则本处会由 LIVE 变为更保守的
            # 「保留终态」，属**故意**方向，但届时需重新评估）。
            write_status = _preserve_settled_status(
                current_status, False, STATUS_LIVE, keep_orphan=True
            )
            written = self._rewrite(cond_id, ledger_status=write_status, extra=extra)
            if not written:
                logger.error(
                    "条件单 %s: 子腿 %s 被拒后的账本回退**未落盘**（_rewrite 返回 False）"
                    "—— 恢复侧仍会把它当已提交，需人工核仓",
                    cond_id,
                    child,
                )
                return None
            logger.warning(
                "条件单 %s: 子腿 %s 被柜台拒绝（%s）→ 账本回退为待提交（pending_legs=%d）",
                cond_id,
                child,
                reason,
                len(pending),
            )
            # A2（24h 审计 20260929 轮，20260930 清偿）：回退落盘后**同进程有界重提** ——
            # 修复前唯一重激活入口在重启恢复链（_restore_one/_register_recovered），
            # 已建仓头寸当日退出保护悬空到重启。此处复用恢复侧同一套机制（BS-V18
            # 柜台在途去重 + O7 缩量重建），每腿限 ``_OTO_LEG_RESUBMIT_CAP`` 次，
            # 超限保持待提交（重启恢复/人工），防确定性拒因的拒单风暴。
            # ``_OTO_LEG_RESUBMIT_CAP<=0`` = 显式关断（只回退不重提，等重启/人工）。
            # 回退状态持久确认后才消费内存规格；写失败须保留供重试。
            if _OTO_LEG_RESUBMIT_CAP <= 0:
                return None
            # （命名区分：BS-V23 的 attempts 是 child_submit_attempts 标记 dict，
            #  本变量是 A2 同进程重提计数 int —— 同函数异义，禁同名防再撞。）
            resubmit_count = self._oto_leg_resubmit_counts.get(child, 0)
            if resubmit_count >= _OTO_LEG_RESUBMIT_CAP:
                logger.error(
                    "条件单 %s: 子腿 %s 拒单重提已达同进程上限（%d 次，最近拒因 %s）"
                    "—— 保持待提交，等待重启恢复或人工处置（fail-visible）",
                    cond_id,
                    child,
                    _OTO_LEG_RESUBMIT_CAP,
                    reason,
                )
                return None
            self._removed_leg_specs.pop(child, None)
            self._oto_leg_resubmit_counts[child] = resubmit_count + 1
            self._oto_leg_resubmit_counts.move_to_end(child)
            while len(self._oto_leg_resubmit_counts) > _OTO_RESUBMIT_COUNT_CAP:
                self._oto_leg_resubmit_counts.popitem(last=False)
            return cond_id, child
        except Exception as e:
            logger.warning("条件单子腿拒绝回退失败（不阻断事件链，账本可能仍记为已提交）: %s", e)

        return None

    def _resubmit_child_after_failure(self, cond_id: str, child: str, reason: str) -> None:
        """A2：拒单回退后的**同进程有界重提**（含真下单）—— 必须在叶子锁之外执行."""
        try:
            fresh = self.ledger.load_by_id(cond_id)
            if fresh is None:
                logger.error(
                    "条件单 %s: 拒单重提前账本行消失（回读失败）—— 保持待提交，需人工核对",
                    cond_id,
                )
                return
            # A2-R3（24h 审计 20260930R3 清偿）：重提前**复查**撤销/终态 —— 回退链
            # 起点的 cancel_sent 检查与本处之间无闸门，撤单线程在该窗口内落
            # ``cancel_sent=True`` 后重提会把已撤销条件单的退出腿复活到柜台
            # （且桥级 at-most-once 信用可能已被终态躯壳消费，复活后无人再撤）。
            if (
                fresh.get("cancel_sent")
                or str(fresh.get("ledger_status") or fresh.get("status") or "") == STATUS_TERMINAL
            ):
                logger.warning(
                    "条件单 %s: 子腿 %s 重提前复查到撤销/终态（cancel_sent=%s）—— 放弃"
                    "同进程重提，保持待提交等待人工/重启核对",
                    cond_id,
                    child,
                    bool(fresh.get("cancel_sent")),
                )
                return
            resubmit_reason = self._activate_pending_if_needed(fresh, None)
            if resubmit_reason:
                logger.error(
                    "条件单 %s: 子腿 %s 拒单后同进程重提未收敛（%s）—— 该行已按既有"
                    "语义落账，需人工核对",
                    cond_id,
                    child,
                    resubmit_reason,
                )
            else:
                logger.warning(
                    "条件单 %s: 子腿 %s 拒单回退后已尝试同进程重提（第 %d 次）",
                    cond_id,
                    child,
                    self._oto_leg_resubmit_counts.get(child, 0),
                )
        except Exception as e:
            logger.warning("条件单子腿拒单重提失败（不阻断事件链，账本已回退为待提交）: %s", e)

    def _mark_entry_filled_in_ledger(
        self, entry_coid: str, *, entry_filled_qty: int | None = None
    ) -> bool:
        """BS-S08（业务状态专项 20260928）: 入场成交证据落账本.

        桥在提交 TP/SL 子腿前回调（见 ``NTConditionalBridgeActor.set_oto_progress_notifier``）。
        反查优先扫账本 ``leg_coids``（名字格式无关），退化为 ``{cond_id}-{label}-{uuid16}``
        名字解析；幂等（已标记/已 TRIGGERING 不重写）；只有明确耐久成功返回 True，
        未知/写失败返回 False，供桥保留待处理进度。

        BS-V05（独立复核 20260929）: ``_rewrite`` 返回 False（CAS 未命中/行不在/
        落盘失败）时**不得**再 INFO 谎报「标记已落」—— 该标记是恢复侧重激活的
        唯一依据，静默失败会把「未验证」当「已验证」（本仓既有教训）。

        O7（20260929 24h 审计）: ``entry_filled_qty`` 非空 = 缩量激活（入场**部分**
        成交后终态），与标记**同一笔** ``_rewrite`` 落 ``entry_filled_qty`` —— 恢复侧
        按该字段缩量重建子腿；无该字段 = 完全成交历史路径，语义不变。
        """
        coid = str(entry_coid or "")
        if not coid:
            return False
        marked = False
        try:
            requested_qty = None
            if entry_filled_qty is not None:
                if isinstance(entry_filled_qty, bool) or int(entry_filled_qty) <= 0:
                    return False
                requested_qty = int(entry_filled_qty)

            def proven(row: dict[str, Any] | None) -> bool:
                if row is None:
                    return False
                state = str(row.get("runtime_status") or "")
                if state not in (_RUNTIME_ENTRY_FILLED, "TRIGGERING", _RUNTIME_CHILDREN_SUBMITTED):
                    return False
                return requested_qty is None or row.get("entry_filled_qty") == requested_qty

            cond_id = self._resolve_cond_id_by_coid(coid)
            if not cond_id:
                return False
            target = self.ledger.load_by_id(cond_id)
            if target is None:
                return False
            if proven(target):
                return True
            if str(target.get("runtime_status") or "") in (
                _RUNTIME_ENTRY_FILLED,
                "TRIGGERING",
                _RUNTIME_CHILDREN_SUBMITTED,
            ):
                return False  # 已有缩量证据与请求冲突，不授权按另一数量出腿。
            extra: dict[str, Any] = {"runtime_status": _RUNTIME_ENTRY_FILLED}
            if requested_qty is not None:
                extra["entry_filled_qty"] = requested_qty
            written = self._rewrite(
                cond_id,
                ledger_status=str(
                    target.get("ledger_status") or target.get("status") or STATUS_ARMED
                ),
                extra=extra,
            )
            if written is not True:
                if proven(self.ledger.load_by_id(cond_id)):
                    return True
                logger.warning(
                    "条件单 %s: ENTRY_FILLED 标记未落盘（_rewrite 返回 False，回读亦未确认）",
                    cond_id,
                )
                return False
            logger.info(
                "条件单 %s: ENTRY_FILLED 标记已落盘（entry_filled_qty=%s）", cond_id, requested_qty
            )
            marked = True
        except Exception as exc:
            logger.warning("条件单 ENTRY_FILLED 标记失败，返回未确认并保留待交付: %s", exc)
            marked = False
        return marked

    def _mark_child_submit_attempt_in_ledger(self, entry_coid: str, child_coid: str) -> None:
        """BS-V23: 子腿**即将提交**时先落「尝试」标记（区分「从未提交」与「已尝试无回报」）.

        为什么需要它：``broker_orders`` 行会被终态回报**物理删除**（``update_persisted_status``
        → ``BrokerOrderRepo.delete``，EXPIRED 除外），而「已提交」回写一旦失败，重启后
        恢复侧看到的就是「``ENTRY_FILLED`` + ``pending_legs`` 非空」这一**与「提交前崩溃」
        逐字段相同**的形状 ⇒ 会重建并**重复提交**同一 coid 退出单。而本路径
        ``reduce_only`` **零兜底**（桥不传 ``position_id`` ⇒ NT ``reduce_only`` 闸不可达；
        XTA ``order_stock`` 无开平/仅平仓参数），重复卖出没有可靠拦截。

        标记写在 ``child_submit_attempts``（行级 ``{coid: 尝试时刻 ms}``，与
        ``pending_legs`` 项形状解耦），随账本 payload 跨重启存活，且**不被终态回报删除**。
        恢复侧据此把「有尝试标记但柜台无已确认证据」的腿判为**不可盲目重提交**（ORPHAN
        点名人工核对）。

        失败只告警不阻断（保护优先：退出腿该发还是要发）—— 与同文件 BS-V05 的
        ``ENTRY_FILLED`` 标记同口径：标记缺失只退化为「恢复侧无法分辨」这一旧行为。
        """
        entry = str(entry_coid or "")
        child = str(child_coid or "")
        if not entry or not child:
            # BS-V23 尾巴：裸 return 曾无痕（独立复核指出同方法 3 处）。入参 coid 为空属
            # **调用方契约被破坏**，正常流程不可达，但一旦发生「腿已到柜台却无证据」无人知。
            logger.warning(
                "条件单子腿「提交尝试」标记跳过 —— 入参 coid 为空（entry=%r child=%r），"
                "调用方契约被破坏；该腿若已到柜台将无尝试证据（BS-V23）",
                entry_coid,
                child_coid,
            )
            return
        try:
            cond_id = self._resolve_cond_id_by_coid(entry)
            if not cond_id:
                # 同族缺口：标记**无处可落**（该 entry coid 在账本查不到；行已删或从未落）。
                # 与 follow-up ① 同类后果：若该腿确已提交，重启后恢复侧无法分辨 ⇒ 必须留痕。
                logger.warning(
                    "条件单 entry coid %s: 子腿 %s 的「提交尝试」标记无处可落 —— "
                    "账本中查不到该 entry（行已删/从未落）；若该腿已到柜台则恢复侧无法分辨（BS-V23）",
                    entry,
                    child,
                )
                return
            for _attempt in range(2):  # CAS 未命中（并发写）重读一次基线即可
                target = self.ledger.load_by_id(cond_id)
                if target is None:
                    # 两次读取之间行消失（并发删除/终态回收）⇒ 同上，留痕点名。
                    logger.warning(
                        "条件单 %s: 子腿 %s 的「提交尝试」标记无处可落 —— 行在读取间消失"
                        "（并发删除/终态回收）；若该腿已到柜台则恢复侧无法分辨（BS-V23）",
                        cond_id,
                        child,
                    )
                    return
                pending_ids = [
                    str(_item_coid(item))
                    for item in (target.get("pending_legs") or [])
                    if isinstance(item, dict)
                ]
                if child not in pending_ids:
                    # 静默跳过曾是缺口（独立盲审 follow-up ①）：`spec` 缺 client_order_id 的
                    # 存量行会被工厂**现场生成随机 coid**（见 nt_conditional_factory），于是
                    # 标记找不到落点、pending 项也永远消不掉 ⇒ 每轮重启都重建重提交且**无痕**。
                    # 这里至少留痕点名（当前创建路径不产生该形状，但存量库无法先验排除）。
                    logger.warning(
                        "条件单 %s: 子腿 %s 的「提交尝试」标记跳过 —— 该 coid 不在 pending_legs"
                        "（pending=%s）⇒ 若为 spec 缺 coid 生成的随机腿，标记无处可落且 pending "
                        "永不消减，重启会反复重建重提交；请人工核对该行 (BS-V23①)",
                        cond_id,
                        child,
                        pending_ids,
                    )
                    return
                attempts = dict(target.get("child_submit_attempts") or {})
                attempts[child] = int(time.time() * 1000)
                written = self._rewrite(
                    cond_id,
                    ledger_status=str(
                        target.get("ledger_status") or target.get("status") or STATUS_LIVE
                    ),
                    extra={"child_submit_attempts": attempts},
                )
                if written:
                    logger.info(
                        "条件单 %s: 子腿 %s 落「提交尝试」标记（重启后可分辨从未提交/已尝试无回报）",
                        cond_id,
                        child,
                    )
                    return
            # 升级为 ERROR（独立盲审 follow-up ②：原先仅 WARNING，与 ack 路径的
            # 「连续失败即 degraded」口径不一致）。**有意不置 degraded**：此处 CAS 未命中
            # 多为瞬态并发写，而 ack 路径的 degraded 对应「腿已确认在柜台却记不下来」这一
            # 确定的不一致；标记缺失只退化为「恢复侧无法分辨」的旧行为，用 ERROR 让它可见
            # 即可，不因此冻结创建口。账本确实不可写时由既有 _ledger_writable 路径收口。
            logger.error(
                "条件单 %s: 子腿 %s 的「提交尝试」标记未落盘（_rewrite 返回 False）—— "
                "若随后崩溃，恢复侧无法分辨该腿是否已到柜台，可能重提交同一退出单（BS-V23②）",
                cond_id,
                child,
            )
        except Exception as e:
            logger.warning("条件单子腿「尝试」标记写入异常（不阻断下单）: %s", e)

    def _clear_child_submit_attempt(self, entry_coid: str, child_coid: str) -> None:
        """BS-V23: 清除「尝试」标记（本地提交调用抛异常 / 柜台拒绝 ⇒ 该腿未到柜台）.

        清掉后恢复侧回到既有语义：该腿**从未到达柜台**，可安全重建重提交（保住退出保护）。
        """
        entry = str(entry_coid or "")
        child = str(child_coid or "")
        if not child:
            return
        try:
            cond_id = self._resolve_cond_id_by_coid(entry) if entry else ""
            if not cond_id:
                cond_id = self._resolve_cond_id_by_coid(child)
            if not cond_id:
                return
            target = self.ledger.load_by_id(cond_id)
            if target is None:
                return
            attempts = dict(target.get("child_submit_attempts") or {})
            if child not in attempts:
                return
            attempts.pop(child, None)
            written = self._rewrite(
                cond_id,
                ledger_status=str(
                    target.get("ledger_status") or target.get("status") or STATUS_LIVE
                ),
                extra={"child_submit_attempts": attempts},
            )
            if not written:
                logger.warning(
                    "条件单 %s: 子腿 %s 的「尝试」标记未能清除（_rewrite 返回 False）—— "
                    "下次恢复会把该腿判为「可能已在柜台」而落 ORPHAN（偏保守，需人工核对）",
                    cond_id,
                    child,
                )
        except Exception as e:
            logger.warning("条件单子腿「尝试」标记清除异常: %s", e)

    def _remember_removed_leg_spec(self, child: str, item: dict[str, Any]) -> None:
        """BS-X29（20260930）：登记 OTO 子腿规格快照（有界 LRU）。

        超 ``_REMOVED_LEG_SPEC_CAP`` 逐出最旧 —— 快照仅服务 BS-W01 异步拒单回退，
        被逐出的腿若被拒走既有「无快照 ⇒ 不回退、留可见告警」分支（fail-visible）。
        """
        self._removed_leg_specs[child] = item
        self._removed_leg_specs.move_to_end(child)
        while len(self._removed_leg_specs) > _REMOVED_LEG_SPEC_CAP:
            evicted, _ = self._removed_leg_specs.popitem(last=False)
            logger.debug("OTO 子腿规格快照超容量逐出最旧（BS-X29 有界化）: %s", evicted)

    def _mark_children_submitted_in_ledger(self, entry_coid: str, child_coid: str) -> None:
        """BS-V04（独立复核 20260929）: 子腿已提交柜台 → 账本消减 pending_legs.

        桥在每条 TP/SL 子腿 ``_submit`` 成功后回调（见
        ``NTConditionalBridgeActor.set_oto_progress_notifier``）。语义：

        - 该腿从 ``pending_legs`` 移除（它已上柜台，不再是「待激活规格」）；
        - 该腿 coid 追加进 ``leg_coids``（恢复侧 ``venue_map`` 由此看见柜台在途腿）；
        - ``pending_legs`` 清空时把 ``runtime_status`` 记为
          ``CHILDREN_SUBMITTED``（稳态标记，与「提交前崩溃」的 ENTRY_FILLED 区分）。

        不变量（恢复分支的唯一依据）：``runtime_status == ENTRY_FILLED`` 且
        ``pending_legs`` 非空 ⇔ 至少一条子腿**尚未**提交柜台。任何异常只告警不抛
        ——下单链已完成，不得因回写失败打断下单链。

        BS-V23（残留清偿 20260929）：回写失败**不再只 WARNING** —— 连续 3 次失败
        （含 CAS 未命中重试）后按同一意图状态落 ``ORPHAN`` + ``error_message`` 点名该
        腿，并把健康面置 ``degraded``；ORPHAN 亦不可写时置 ``_ledger_writable=False``。
        原因：该腿已在柜台，而终态回报会物理删除 ``broker_orders`` 行，恢复侧看到
        「``ENTRY_FILLED`` + pending 非空」这一与「提交前崩溃」同形的行就会**重复提交**
        同一 coid 退出单，而本路径 ``reduce_only`` 零兜底（桥不传 position_id ⇒ NT
        闸不可达；XTA ``order_stock`` 无开平参数）。
        """
        entry = str(entry_coid or "")
        child = str(child_coid or "")
        if not entry or not child:
            return
        try:
            cond_id = self._resolve_cond_id_by_coid(entry)
            if not cond_id:
                logger.warning(
                    "子腿提交回写: entry=%s 反查 cond_id 失败（跳过，child=%s）"
                    "—— 稳态回写缺位会让恢复侧用同 coid 重复提交，需核对账本",
                    entry,
                    child,
                )
                return
            extra: dict[str, Any] | None = None
            for _attempt in range(3):  # BS-V23: CAS 未命中（并发写）重读基线重试
                target = self.ledger.load_by_id(cond_id)
                if target is None:
                    break
                coids = [str(c) for c in (target.get("leg_coids") or []) if str(c)]
                if child not in coids:
                    coids.append(child)
                pending = []
                removed_item: dict[str, Any] | None = None
                for item in target.get("pending_legs") or []:
                    if isinstance(item, dict) and _item_coid(item) == child:
                        removed_item = dict(item)
                        continue
                    pending.append(item)
                if removed_item is not None:
                    # BS-W01: 留一份规格快照，供「提交返回非 False 但柜台异步拒绝」时回退
                    # （BS-X29: 经有界 LRU 写入，不再单调增长）。
                    self._remember_removed_leg_spec(child, removed_item)
                attempts = dict(target.get("child_submit_attempts") or {})
                attempts.pop(child, None)  # 已确认提交 ⇒ 撤掉「尝试」标记
                extra = {
                    "leg_coids": coids,
                    "pending_legs": pending,
                    "child_submit_attempts": attempts,
                }
                if not pending:
                    extra["runtime_status"] = _RUNTIME_CHILDREN_SUBMITTED
                # BS-V23: 已经 ORPHAN（需人工）的行**不得**被后续腿的确认写降级回 LIVE
                # —— 否则「回写失败已落 ORPHAN」的人工可见标志会在同一次激活里被擦掉。
                # BS-X18 终态复活批（独立盲审 2026-10-02）：同理，**终态行 / 已置 cancel_sent 的行
                # 也不得被"补证据"的确认写复活成 LIVE** —— 撤单已把行吸收为终态（或已发出撤单）后，
                # 迟到的子腿成功回调只能补 `leg_coids`/`pending_legs`/`child_submit_attempts`，
                # **状态必须原样保留**；复活会让恢复侧按 LIVE 重建、在柜台已撤的情况下重挂退出保护。
                current_status = str(
                    target.get("ledger_status") or target.get("status") or STATUS_LIVE
                )
                # F4（独立盲审 2026-10-03）：旧式「ORPHAN 优先 → 终态/已撤原样 → 否则 LIVE」
                # 与 helper 语义一致（ORPHAN ∧ cancel_sent 真值时两者都返回 ORPHAN）⇒ 统一委托。
                write_status = _preserve_settled_status(
                    current_status,
                    target.get("cancel_sent"),
                    STATUS_LIVE,
                    keep_orphan=True,
                )
                if self._rewrite(cond_id, ledger_status=write_status, extra=extra):
                    logger.info(
                        "条件单 %s: 子腿 %s 已提交柜台，账本消减 pending_legs（剩 %d 条未提交）",
                        cond_id,
                        child,
                        len(pending),
                    )
                    return
            # BS-V23: 三次都没落盘 ⇒ 必须 fail-visible（登记项：回写失败仍仅 WARNING 会让
            # 恢复侧按「提交前崩溃」重建重提交；而该腿其实已在柜台）。改用同一次意图状态
            # 落 ORPHAN + 点名 error_message，并把健康面置 degraded（创建口 fail-closed）。
            reason = (
                f"子腿 {child} 已提交柜台但账本回写连续失败（{_REWRITE_FAIL_REASON}）—— "
                "该腿已在柜台，自动重提交已抑制，需人工核对柜台后决定 (BS-V23)"
            )
            logger.error("条件单 %s: %s", cond_id, reason)
            orphan_extra = dict(extra or {})
            orphan_extra["error_message"] = reason
            # BS-X18 B1（独立盲审 v12，2026-10-03）：兜底写 ORPHAN 前**先看重现值** ——
            # 若并发路径已把该行落为**终态**、ORPHAN 或已发撤单，不得改写成 ORPHAN
            # （终态行不属 `load_active` 可见面；降级会把它重新拖回人工/恢复视野，
            #  且抹掉"已终态"这一更强的语义；已发撤单的状态也必须保持）。此时只保留
            # `error_message` 证据。
            _cur = self.ledger.load_by_id(cond_id)
            _cur_status = (
                str((_cur or {}).get("ledger_status") or (_cur or {}).get("status") or "")
                if _cur is not None
                else ""
            )
            _fallback_status = (
                _cur_status
                if _cur_status in {STATUS_TERMINAL, STATUS_ORPHAN}
                or (_cur or {}).get("cancel_sent")
                else STATUS_ORPHAN
            )
            if self._rewrite(cond_id, ledger_status=_fallback_status, extra=orphan_extra):
                self._mark_degraded(
                    f"子腿 {child} 已提交柜台但账本回写失败，已落 ORPHAN 待人工核对 (BS-V23)"
                )
                return
            # BS-V23 审计清偿（20260930）: ``_rewrite`` 返回 False 不区分「行级良性拒写」
            # 与「真账本不可写」—— 行已被终态清理删除（load_by_id=None，行不再进
            # ``load_active`` 恢复面，无重提交风险）、或已被公司行为失效
            # （``corporate_action_invalidated``，失效流程已人工在环）时，confirm 回写
            # 失败是**预期行为**。若不分成因一律置 ``_ledger_writable=False`` 单向闩，
            # 良性业务流程会把创建口永久 fail-closed（重启才恢复）。置闩前重读行区分；
            # 只有「行在且可写（flag 关）仍写不进」才是真账本故障。
            probe = self.ledger.load_by_id(cond_id)
            if probe is None:
                logger.error(
                    "条件单 %s: 子腿 %s 已提交柜台，但账本行已不存在（可能已被终态清理/"
                    "人工删除）—— 无处回写，留痕待人工核对 (BS-V23)",
                    cond_id,
                    child,
                )
                return
            if probe.get("corporate_action_invalidated"):
                logger.error(
                    "条件单 %s: 子腿 %s 已提交柜台，但账本行已被公司行为失效，confirm 回写"
                    "按设计拒写 —— 留痕待人工核对 (BS-V23)",
                    cond_id,
                    child,
                )
                return
            self._ledger_writable = False
            self._mark_degraded(
                "子腿已提交柜台但账本回写失败且 ORPHAN 亦未落盘（账本不可写）—— "
                f"cond_id={cond_id} child={child}，重启可能重复提交该腿 (BS-V23)"
            )
        except Exception as e:
            logger.error(
                "条件单子腿提交回写失败（不阻断下单，恢复侧可能重复提交该腿，须人工核对）: %s",
                e,
            )

    def _advance_trigger_leg_ledger(self, cond_id: str, coid: str) -> None:
        """（**叶子锁内**调用）触发出腿前的账本推进：读行 → 追加 leg_coids → 写 LIVE/TRIGGERING.

        BS-X18 叶子锁批：本 RMW 原先**无锁** —— 独立盲审实测「撤单持锁期间本闭包 0.0s 完成并写入
        LIVE+leg_coids」= 漏网写路径（先撤单 → 触发出腿 → 退出单在途）。现纳入叶子锁
        ``_ledger_write_lock``，与 cancel/modify 及其它回调写者互斥；失败仍 fail-closed（抛异常
        阻断出腿，交由既有重试/失败链处置）。
        """
        try:
            row = self.ledger.load_by_id(cond_id)
        except Exception:
            row = None
        if row is not None:
            # P0/P1（独立盲审 2026-10-02）：行已被**终态吸收**或**已发撤单** ⇒ 不得推进为 LIVE
            # 并出腿 —— 否则「先撤单 → 触发出腿 → 退出单在途」，且与"已撤"事实矛盾
            # （审计实测：撤单后 ARMED+cancel_sent 的行经本闭包写 LIVE 且真提交出腿）。
            # 方向与 MS-B-09 的写前落盘失败一致：**fail-closed 阻断提交**（不置 degraded ——
            # 这是合法的竞态而非故障），交既有失败链/人工处置。
            current_status = str(row.get("ledger_status") or row.get("status") or "")
            if current_status == STATUS_TERMINAL or row.get("cancel_sent"):
                logger.error(
                    "条件单 %s: 行已撤/终态（status=%s cancel_sent=%s），拒绝触发出腿（防退出腿复活）",
                    cond_id,
                    current_status,
                    bool(row.get("cancel_sent")),
                )
                raise RuntimeError(f"条件单 {cond_id} 已撤/终态，拒绝出腿（防退出腿复活）")
            legs = [str(c) for c in (row.get("leg_coids") or []) if str(c)]
            if coid not in legs:
                legs.append(coid)
            ok = False
            try:
                ok = self._rewrite(
                    cond_id,
                    ledger_status=STATUS_LIVE,
                    for_submission=True,
                    # CD-01（2026-09-15 审计）: 出腿即消费 pending_legs ——
                    # 残留的 time_at 角色规格会在重启恢复 venue_hit 分支被
                    # _activate_pending_if_needed 误当 BRACKET OTO 子腿重建
                    # 回注，entry 成交后激活提交 → 双倍下单。
                    extra={
                        "leg_coids": legs,
                        "pending_legs": [],
                        "runtime_status": "TRIGGERING",
                    },
                )
            except Exception:
                ok = False
            if not ok:
                # MS-B-09：账本写失败必须阻断提交（fail-closed）。账本未推进
                # LIVE+leg_coids 就出腿，重启后按 ARMED 重注触发器会立即
                # 再触发 → 柜台重复下单。抛异常交给 _submit_with_retry /
                # _submit_simple_with_retry 走重试 → 耗尽置 FAILED 的既有
                # 失败链，账本恢复后重试仍可先落盘再出腿。
                self._ledger_writable = False
                self._mark_degraded(f"条件单 {cond_id}: 触发出腿账本推进失败")
                logger.error(
                    "条件单 %s: 触发出腿账本推进失败，拒绝提交（防重启重复下单）",
                    cond_id,
                )
                raise RuntimeError(
                    f"条件单 {cond_id} 出腿前账本落盘失败，已拒绝提交（fail-closed）"
                )
            logger.info("条件单 %s: 触发出腿写前落盘 LIVE coid=%s", cond_id, coid)

    def _wrap_plain_submit(self, submit: Callable[[Any], None]) -> Callable[[Any], None]:
        """触发出腿的写前落盘包装（24h 审计 r4b, P1-2）.

        触发器开火经 conditional_order_eval._submit_conditional_order 提交, 出腿
        coid 形如 "{cond_id}-{label}-{uuid16}"。而 publish_update 合并恒把行
        status 折回 ledger_status（ARMED）, 若不先推进账本, 重启后 _restore_one
        按 ARMED 重注触发器 → 过去时刻立即再触发 → 柜台重复下单。此处先把行
        落成 LIVE 并追加 leg_coids 再提交: 崩溃后重启走柜台对账分支（对不上
        标 ORPHAN 人工处理）, 不再重发。cond_id 反解失败或行不存在时静默放行,
        不改变无账本路径的行为。
        """

        def _plain(order: Any) -> None:
            coid = str(getattr(order, "client_order_id", "") or "")
            # P1-1（独立盲审 2026-10-02）：SIMPLE/TIME_AT 的 coid 形如 ``SIMPLE-<12hex>-<16hex>``，
            # **不含 cond_id** —— 内联 ``rsplit`` 会反解出 "SIMPLE" 使 ``load_by_id`` 为 None，
            # 闸门与写前落盘整段被跳过（同族逃逸）。改用唯一反查单源 `_resolve_cond_id_by_coid`
            # （扫 leg_coids 等），保留内联式仅作兜底。
            cond_id = self._resolve_cond_id_by_coid(coid) or (
                coid.rsplit("-", 2)[0] if coid.count("-") >= 2 else ""
            )
            if cond_id:
                with self._ledger_write_lock:
                    self._advance_trigger_leg_ledger(cond_id, coid)
            submit(order)

        return _plain

    def _advance_before_submit(
        self,
        cond_id: str,
        *,
        ledger_status: str,
        extra: dict[str, Any],
        what: str,
    ) -> dict[str, Any] | None:
        """BS-X16: 出腿**前**先落账本身份/规格（写前落盘）；失败即拒提交（fail-closed）.

        旧实现在 ``create_oco`` / ``create_bracket`` / ``create_simple``（以及薄触发器
        ``create_*``）**之后**才把 ``leg_coids`` / ``pending_legs`` / ``order_list_id``
        写进账本，且**忽略返回值**：写失败时响应仍为成功、行停在 ``PENDING_PERSIST``
        且无 coids ⇒ 重启既不查柜台也不重发 ⇒ **入场已提交而 TP/SL 规格永久丢失**
        （第三次独立复核 BS-X16 P1）。本方法把该写提前到外部副作用之前，与
        ``_wrap_plain_submit``（触发出腿写前落盘）同款纪律。

        Returns
        -------
        dict | None
            ``None`` = 已落盘、可继续提交；非 ``None`` = 错误回执，调用方须原样返回
            （且**不得**产生任何外部副作用）。
        """
        # BS-X18 叶子锁批：创建路径已持生命周期锁，这里再取**叶子锁**把「读-算-写」与
        # 事件回调 / 触发闭包互斥（锁序 lifecycle → ledger_write，单向；见 __init__ 注释）。
        with self._ledger_write_lock:
            written = self._rewrite(cond_id, ledger_status=ledger_status, extra=extra)
        if written:
            return None
        self._ledger_writable = False
        self._mark_degraded(f"条件单 {cond_id}: {what}写前落盘失败")
        logger.error(
            "条件单 %s: %s写前落盘失败，拒绝提交（防重启丢失腿身份/规格）",
            cond_id,
            what,
        )
        return _err(f"{what}写前账本落盘失败，禁止提交（fail-closed）", id=cond_id)

    def _create_blocked(self) -> dict[str, Any] | None:
        if not self._enabled:
            return _err(_DISABLED_REASON)
        if self.health() == "degraded":
            return _err(_DEGRADED_CREATE_REASON)
        return None

    # ------------------------------------------------------------------
    # 创建
    # ------------------------------------------------------------------

    def create(self, spec: dict[str, Any]) -> dict[str, Any]:
        with self._lifecycle_lock:
            return self._create_serialized(spec)

    def _create_serialized(self, spec: dict[str, Any]) -> dict[str, Any]:
        blocked = self._create_blocked()
        if blocked is not None:
            return blocked
        cond_type = str(spec.get("type") or "").upper()
        if cond_type == "SIMPLE":
            trigger = str(spec.get("trigger_type") or "").upper()
            cond_type = TYPE_TIME_AT if trigger == "TIME_AT" else TYPE_SIMPLE_PRICE
        if cond_type == "PRICE":
            cond_type = TYPE_SIMPLE_PRICE
        if cond_type not in {
            TYPE_OCO,
            TYPE_BRACKET,
            TYPE_SIMPLE_PRICE,
            TYPE_TRAILING_STOP,
            TYPE_TIME_AT,
        }:
            return _err(f"未知条件单 type={spec.get('type')!r}")
        if cond_type == TYPE_TIME_AT and not spec.get("trigger_time"):
            return _err("TIME_AT 必须提供 trigger_time")

        cond_id = str(spec.get("id") or "") or self._alloc_id(cond_type, spec)
        prior = self.ledger.load_by_id(cond_id)
        if prior is not None and (
            prior.get("corporate_action_invalidated")
            or prior.get("corporate_action_invalidation_pending")
        ):
            return _err("该条件单已因公司行为失效，禁止复用标识重新出腿", id=cond_id)
        instrument_id = _instrument_from_spec(spec)
        pending_legs = list(spec.get("pending_legs") or [])
        # ED-D10（2026-09-22，幂等重放演练 O-1）：spec["request_id"] = 调用方请求幂等键。
        # 同一 request_id 重放（响应丢失后重试 / IPC 重复投递）必须返回同一实体，
        # 不得新建重复条件单（IP-D 家族）。当前 8 个调用方（ai_tools 4 + ipc_handlers 4）
        # 尚未传键——本参数是「接自动重试通道前必须补齐」的 service 侧前置。
        request_id = str(spec.get("request_id") or "")
        if request_id:
            priors = self._safe_load_all_rows()
            if is_unknown(priors):
                # ED-D10 收口 (exec-20260926): 查重读账本失败 → **拒绝创建**。
                # 旧实现返回 [] 退化为「无去重」直接放行 ⇒ 响应丢失后重试/重复
                # 投递可创建重复条件单（IP-D 家族真缺陷）。幂等键在场时宁拒建，
                # 不可用时宁可失败也不制造重复。
                logger.error(
                    "条件单 create 幂等查重读账本失败 (request_id=%s)，拒绝创建防重复单",
                    request_id,
                )
                return _err("条件单幂等查重读账本失败，拒绝创建")
            for prior in priors:
                if str(prior.get("request_id") or "") == request_id:
                    prior_id = str(prior.get("id") or "")
                    logger.info(
                        "条件单 create 幂等命中 request_id=%s → 既有 %s（不新建）",
                        request_id,
                        prior_id,
                    )
                    return _ok(id=prior_id, data=self.get(prior_id), replayed=True)
        extra: dict[str, Any] = {}
        if request_id:
            extra["request_id"] = request_id
        if cond_type in NT_TYPES:
            extra["order_list_id"] = cond_id if cond_type in {TYPE_OCO, TYPE_BRACKET} else None
            extra["strategy_id"] = str(spec.get("strategy_id") or "COND-STRAT")
        if cond_type == TYPE_TRAILING_STOP:
            extra["stop_price"] = spec.get("stop_price")
            extra["activation_price"] = spec.get("activation_price")
            extra["extreme_price"] = spec.get("extreme_price")
        if cond_type == TYPE_TIME_AT:
            extra["trigger_time"] = spec.get("trigger_time")

        record = build_record(
            cond_id=cond_id,
            cond_type=cond_type,
            ledger_status=STATUS_PENDING_PERSIST,
            instrument_id=instrument_id,
            spec=spec,
            pending_legs=pending_legs,
            notes=str(spec.get("notes") or ""),
            extra=extra,
        )
        try:
            self.ledger.persist_sync(record)
        except LedgerFlushError as e:
            self._ledger_writable = False
            self._mark_degraded(f"创建写前落盘失败: {e}")
            return _err(f"账本落盘失败，禁止提交: {e}")
        except Exception as e:
            self._ledger_writable = False
            self._mark_degraded(f"创建写前落盘失败: {e}")
            return _err(f"账本落盘失败，禁止提交: {e}")

        if self._shadow:
            self._rewrite(cond_id, ledger_status=STATUS_ARMED, extra={"shadow": True})
            return _ok(id=cond_id, data=self.get(cond_id), shadow=True)

        try:
            return self._dispatch_create(cond_id, cond_type, spec)
        except Exception as e:
            logger.exception("条件单提交失败 cond_id=%s", cond_id)
            reason = str(e)
            self._rewrite(
                cond_id,
                ledger_status=STATUS_PENDING_PERSIST,
                extra={"error_message": reason, "submit_failed": True},
            )
            return _err(reason, id=cond_id)

    def _safe_load_all_rows(self) -> list[dict[str, Any]] | Unknown:
        """ED-D10 + exec-20260926：create 幂等查重用全量读。

        读失败 → 返回 ``Unknown``（**不再**折叠为 ``[]``）。旧实现的 ``[]`` 让
        调用方退化为「无去重」继续创建 —— 响应丢失后重试／IPC 重复投递会制造
        重复条件单（真缺陷）。调用方必须 ``is_unknown → 拒绝创建``。
        """
        try:
            return self.ledger.load_all()
        except Exception:
            logger.warning(
                "条件单 create 幂等查重读账本失败，返回 Unknown（调用方拒建）", exc_info=True
            )
            return Unknown("conditional ledger load_all failed")

    def _alloc_id(self, cond_type: str, spec: dict[str, Any]) -> str:
        if cond_type == TYPE_OCO:
            return _new_cond_id("OCO")
        if cond_type == TYPE_BRACKET:
            return _new_cond_id("BRKT")
        if cond_type == TYPE_TRAILING_STOP:
            return _new_cond_id("TRAIL")
        if cond_type == TYPE_TIME_AT:
            return _new_cond_id("SIMPLE")
        raw = spec.get("client_order_id")
        if isinstance(raw, str) and raw:
            return raw
        return f"COND-{uuid_hex()[:16]}"

    def _dispatch_create(
        self, cond_id: str, cond_type: str, spec: dict[str, Any]
    ) -> dict[str, Any]:
        if cond_type in NT_TYPES:
            return self._create_nt(cond_id, cond_type, spec)
        return self._create_trigger(cond_id, cond_type, spec)

    def _create_nt(self, cond_id: str, cond_type: str, spec: dict[str, Any]) -> dict[str, Any]:
        if self._nt is None:
            self._rewrite(
                cond_id,
                ledger_status=STATUS_PENDING_PERSIST,
                extra={"error_message": "NTConditionalManager 未接线"},
            )
            return _err("条件单 NT 管理器未接线", id=cond_id)
        from my_trader_pkg.conditional.nt_conditional_factory import build_simple_trigger_order
        from my_trader_pkg.conditional.nt_conditional_factory import nt_order_from_spec
        from nautilus_trader.model import ContingencyType
        from nautilus_trader.model import ClientOrderId

        notes = str(spec.get("notes") or "")
        if cond_type == TYPE_OCO:
            primary = dict(spec["primary_order"])
            secondary = dict(spec["secondary_order"])
            p_coid = str(primary.get("client_order_id") or f"COND-{uuid_hex()[:16]}")
            s_coid = str(secondary.get("client_order_id") or f"COND-{uuid_hex()[:16]}")
            primary["client_order_id"] = p_coid
            secondary["client_order_id"] = s_coid
            primary_order = nt_order_from_spec(
                primary,
                contingency_type=ContingencyType.OCO,
                linked_order_ids=[ClientOrderId(s_coid)],
            )
            secondary_order = nt_order_from_spec(
                secondary,
                contingency_type=ContingencyType.OCO,
                linked_order_ids=[ClientOrderId(p_coid)],
            )
            coids = [primary_order.client_order_id.value, secondary_order.client_order_id.value]
            # BS-X16: 先落腿身份（LIVE + leg_coids + order_list_id）再提交
            abort = self._advance_before_submit(
                cond_id,
                ledger_status=STATUS_LIVE,
                extra={"leg_coids": coids, "order_list_id": cond_id},
                what="OCO 出腿",
            )
            if abort is not None:
                return abort
            actual = self._nt.create_oco(primary_order, secondary_order, cond_id=cond_id)
            if not isinstance(actual, str) or not actual:
                actual = cond_id
            legs = [("primary", primary_order), ("secondary", secondary_order)]
            data = self._project_nt(actual, TYPE_OCO, legs, notes)
            return _ok(id=actual, data=data)
        if cond_type == TYPE_BRACKET:
            entry = dict(spec["entry_order"])
            tp = dict(spec["take_profit_order"])
            sl = dict(spec["stop_loss_order"])
            entry_coid = str(entry.get("client_order_id") or f"COND-{uuid_hex()[:16]}")
            tp_coid = str(tp.get("client_order_id") or f"COND-{uuid_hex()[:16]}")
            sl_coid = str(sl.get("client_order_id") or f"COND-{uuid_hex()[:16]}")
            entry["client_order_id"] = entry_coid
            tp["client_order_id"] = tp_coid
            sl["client_order_id"] = sl_coid
            entry_order = nt_order_from_spec(
                entry,
                contingency_type=ContingencyType.OTO,
                linked_order_ids=[ClientOrderId(tp_coid), ClientOrderId(sl_coid)],
            )
            take_profit_order = nt_order_from_spec(
                tp,
                contingency_type=ContingencyType.OUO,
                linked_order_ids=[ClientOrderId(sl_coid)],
                parent_order_id=ClientOrderId(entry_coid),
                reduce_only=True,
            )
            stop_loss_order = nt_order_from_spec(
                sl,
                contingency_type=ContingencyType.OUO,
                linked_order_ids=[ClientOrderId(tp_coid)],
                parent_order_id=ClientOrderId(entry_coid),
                reduce_only=True,
            )
            pending = [
                {"role": "take_profit", "client_order_id": tp_coid, "spec": tp},
                {"role": "stop_loss", "client_order_id": sl_coid, "spec": sl},
            ]
            # BS-X16: 先落入场/子腿身份与规格（ARMED + leg_coids + pending_legs）再提交
            # —— 旧实测：写失败仍返回成功，重启既不查柜台也不重发 ⇒ TP/SL 规格永久丢失
            abort = self._advance_before_submit(
                cond_id,
                ledger_status=STATUS_ARMED,
                extra={
                    "leg_coids": [entry_coid],
                    "pending_legs": pending,
                    "order_list_id": cond_id,
                },
                what="BRACKET 出腿",
            )
            if abort is not None:
                return abort
            actual = self._nt.create_bracket(
                entry_order, take_profit_order, stop_loss_order, cond_id=cond_id
            )
            if not isinstance(actual, str) or not actual:
                actual = cond_id
            legs = [
                ("entry", entry_order),
                ("take_profit", take_profit_order),
                ("stop_loss", stop_loss_order),
            ]
            data = self._project_nt(actual, TYPE_BRACKET, legs, notes)
            return _ok(id=actual, data=data)
        # SIMPLE_PRICE
        trigger_spec = {
            "instrument_id": spec.get("instrument_id"),
            "side": spec.get("side", "BUY"),
            "quantity": spec.get("quantity"),
            "trigger_type": spec.get("trigger_type"),
            "trigger_price": spec.get("trigger_price"),
            "action": spec.get("action", "LIMIT_ORDER"),
            "price": spec.get("price"),
            "client_order_id": cond_id,
        }
        order = build_simple_trigger_order(trigger_spec)
        # BS-X16: 先落腿身份（ARMED + leg_coids）再提交触发单
        abort = self._advance_before_submit(
            cond_id,
            ledger_status=STATUS_ARMED,
            extra={"leg_coids": [order.client_order_id.value]},
            what="SIMPLE_PRICE 出腿",
        )
        if abort is not None:
            return abort
        actual = self._nt.create_simple(order)
        if not isinstance(actual, str) or not actual:
            actual = cond_id
        data = self._project_nt(actual, TYPE_SIMPLE_PRICE, [("trigger", order)], notes)
        return _ok(id=actual, data=data)

    def _create_trigger(self, cond_id: str, cond_type: str, spec: dict[str, Any]) -> dict[str, Any]:
        if self._trigger is None:
            self._rewrite(
                cond_id,
                ledger_status=STATUS_PENDING_PERSIST,
                extra={"error_message": "薄触发器未接线"},
            )
            return _err("条件单触发器未接线", id=cond_id)
        if cond_type == TYPE_TRAILING_STOP:
            # BS-X16: 先落身份（ARMED + spec 侧 activation_price）再注册触发器。运行期
            # 价格快照（stop/extreme）只能在注册后取，属**可复原的展示快照**（恢复侧按
            # spec 的 trail_distance/trail_pct/activation_price 重建），故其写失败只
            # ERROR 留痕，不回滚已成事实的注册（避免回执谎报失败）。
            abort = self._advance_before_submit(
                cond_id,
                ledger_status=STATUS_ARMED,
                extra={"activation_price": _scalar(spec.get("activation_price"))},
                what="TRAILING 注册",
            )
            if abort is not None:
                return abort
            obj = self._trigger.create_trailing_stop(
                instrument_id=str(spec.get("instrument_id") or ""),
                side=str(spec.get("side") or "LONG"),
                quantity=int(spec.get("quantity") or 0),
                trail_distance=float(spec.get("trail_distance") or 0),
                trail_pct=spec.get("trail_pct"),
                activation_price=spec.get("activation_price"),
                strategy_id=str(spec.get("strategy_id") or ""),
                notes=str(spec.get("notes") or ""),
                source=str(spec.get("source") or "API"),
                cond_id=cond_id,
            )
            wire = _wire_or_id(obj, cond_id)
            if not self._rewrite(
                cond_id,
                ledger_status=STATUS_ARMED,
                extra={
                    "stop_price": _scalar(getattr(obj, "current_stop_price", None)),
                    "activation_price": _scalar(getattr(obj, "activation_price", None)),
                    "extreme_price": _scalar(getattr(obj, "extreme_price", None)),
                },
            ):
                logger.error(
                    "条件单 %s: 动态止损运行期价格快照未落盘（身份/规格已在盘，恢复侧按 spec 重建）",
                    cond_id,
                )
            return _ok(id=cond_id, data={**wire, "ledger_status": STATUS_ARMED})
        pending = [
            {
                "role": "time_at",
                "spec": {
                    "instrument_id": spec.get("instrument_id"),
                    "side": spec.get("side"),
                    "quantity": spec.get("quantity"),
                    "price": spec.get("price"),
                    "action": spec.get("action"),
                },
            }
        ]
        # BS-X16: 先落触发规格（ARMED + pending_legs + trigger_time）再注册 TIME_AT 触发器
        abort = self._advance_before_submit(
            cond_id,
            ledger_status=STATUS_ARMED,
            extra={"pending_legs": pending, "trigger_time": spec.get("trigger_time")},
            what="TIME_AT 注册",
        )
        if abort is not None:
            return abort
        obj = self._trigger.create_simple_order(
            instrument_id=str(spec.get("instrument_id") or ""),
            trigger_type="TIME_AT",
            side=str(spec.get("side") or "BUY"),
            quantity=int(spec.get("quantity") or 0),
            action=str(spec.get("action") or "LIMIT_ORDER"),
            trigger_price=spec.get("trigger_price"),
            trigger_time=spec.get("trigger_time"),
            price=spec.get("price"),
            expire_at=spec.get("expire_at"),
            strategy_id=str(spec.get("strategy_id") or ""),
            notes=str(spec.get("notes") or ""),
            source=str(spec.get("source") or "API"),
            cond_id=cond_id,
        )
        wire = _wire_or_id(obj, cond_id)
        return _ok(id=cond_id, order_id=cond_id, data={**wire, "ledger_status": STATUS_ARMED})

    def _project_nt(
        self,
        cond_id: str,
        kind: str,
        legs: list[tuple[str, Any]],
        notes: str,
    ) -> dict[str, Any]:
        from nautilus_trader.model import OrderSide

        projected: list[dict[str, Any]] = []
        for role, order in legs:
            price = getattr(order, "price", None)
            if price is None:
                price = getattr(order, "trigger_price", None)
            projected.append(
                {
                    "role": role,
                    "client_order_id": order.client_order_id.value,
                    "instrument_id": str(order.instrument_id),
                    "side": "BUY" if order.side == OrderSide.BUY else "SELL",
                    "quantity": int(order.quantity),
                    "price": float(price) if price is not None else None,
                    "order_type": order.order_type.name,
                    "status": order.status.name,
                }
            )
        statuses = [f"{p['role']}={p['status']}" for p in projected]
        first = legs[0][1]
        closed = bool(legs) and all(order.is_closed for _, order in legs)
        return {
            "id": cond_id,
            "type": kind,
            "status": "CLOSED" if closed else "ACTIVE",
            "ledger_status": STATUS_LIVE if kind == TYPE_OCO else STATUS_ARMED,
            "states": f"{kind} " + ",".join(statuses),
            "instrument_id": str(first.instrument_id),
            "strategy_id": first.strategy_id.value,
            "created_at_ns": first.ts_init,
            "updated_at_ns": first.ts_last,
            "notes": notes,
            "error_message": None,
            "legs": projected,
        }

    def _rewrite(
        self,
        cond_id: str,
        *,
        ledger_status: str,
        extra: dict[str, Any] | None = None,
        for_submission: bool = False,
    ) -> bool:
        """账本回写；返回 True=已落盘，False=行不存在或落盘失败.

        MS-B-09：返回值让触发出腿写前落盘路径能 fail-closed（写失败拒绝提交）；
        其余调用点忽略返回值，行为不变。
        """
        # BS-X18 B1（2026-10-03）：账本写自带叶子锁，收口读-合并-CAS之间的竞态。
        # RLock 允许既有持锁调用点重入；锁不跨外部调用，避免扩大 HOL 阻塞。
        with self._ledger_write_lock:
            row = self.ledger.load_by_id(cond_id)
            if (
                row is None
                or row.get("corporate_action_invalidated")
                or (for_submission and row.get("corporate_action_invalidation_pending"))
            ):
                return False
            # BS-X18 收口（独立盲审 2026-10-03，TOCTOU）：调用方的 `ledger_status` 多是在**锁外**读到的
            # 快照上算出来的；锁内这次 fresh read 若显示该行**已落终态或已发撤单**，则陈旧决策不得把它
            # 复活/降级 —— 原样保留现值，只合并 `extra` 证据（与四处 `_preserve_settled_status` 同口径，
            # 但**读发生在锁内** ⇒ 消掉「读 → 取锁」窗口）。
            # 边界（不越权）：只拦「非 TERMINAL 请求覆盖终态/已撤行」；写 TERMINAL（撤单确认）与
            # ORPHAN 相关的细粒度取舍仍由各调用点的既有守卫负责（本处不改变其语义）。
            # 边界（严格收窄，避免静默吞掉别的守卫写）：
            #   · 锁内现值**已是终态** ⇒ 抑制一切**非 TERMINAL** 请求（复活/降级都不允许）；
            #   · 锁内现值**已发撤单**（cancel_sent 真值）⇒ **只抑制 LIVE 请求**（撤单在途不得被复活），
            #     ORPHAN 等 fail-visible 写**照常落账**（此处不改其语义，仍归各调用点既有守卫）。
            # 空值加固：现值取不到时回落**请求值**，避免把脏行的空状态写成空串。
            # 表述订正（复核盲审登记项）：本守卫**只改** `ledger_status`/`status`；`extra` 仍**无条件合并**
            # ⇒ 三处调用点传入的 `cancel_sent`（`_mark_oco_split_orphan` / `_mark_bracket_ouo_split_orphan`
            # / cancel 路径）可覆盖**已落**的值 ⇒ **不得**声称「`cancel_sent` 全行合并不丢」。
            _cur_status = str(row.get("ledger_status") or row.get("status") or ledger_status)
            if _cur_status == STATUS_TERMINAL:
                if ledger_status != STATUS_TERMINAL:
                    ledger_status = _cur_status
            elif row.get("cancel_sent") and ledger_status == STATUS_LIVE:
                ledger_status = _cur_status
            expected = dict(row)
            row["ledger_status"] = ledger_status
            row["status"] = ledger_status
            if extra:
                row.update(extra)
            written = False
            try:
                written = bool(self.ledger.compare_and_upsert(expected, row))
            except LedgerFlushError as e:
                logger.error("账本回写失败 cond_id=%s: %s", cond_id, e)
                written = False
            if not written:
                return False
            return written

    # ------------------------------------------------------------------
    # 撤 / 改 / 查
    # ------------------------------------------------------------------

    def invalidate_instrument(
        self, instrument_id: str, reason: str, *, created_before_ns: int, offline: bool = False
    ) -> bool:
        with self._lifecycle_lock:
            return self._invalidate_serialized(
                instrument_id,
                reason,
                created_before_ns=created_before_ns,
                offline=offline,
                venue=self._venue,
            )

    def _invalidate_serialized(
        self,
        instrument_id: str,
        reason: str,
        *,
        created_before_ns: int,
        venue: VenueLookup | None,
        offline: bool = False,
    ) -> bool:
        """公司行为统一失效入口；有外部腿须确认柜台终态，未确认保留待办。

        离线只能处理未出腿的 ARMED/PENDING 行，整批先验证再修改，避免部分误报。
        """
        self.ledger.flush()
        rows = [
            row
            for row in self.ledger.load_active()
            if (row.get("instrument_id") or row.get("symbol")) == instrument_id
            and int(row.get("created_at_ns") or int(row.get("created_ts", 0)) * 1_000_000_000)
            <= created_before_ns
        ]
        if offline and any(
            row.get("leg_coids")
            or str(row.get("ledger_status") or row.get("status"))
            not in {STATUS_ARMED, STATUS_PENDING_PERSIST, "ACTIVE"}
            for row in rows
        ):
            raise RuntimeError("离线公司行为失效遇已出腿/状态不明条件单，请先由引擎核对并撤销")
        complete = True
        for row in rows:
            cid = str(row["id"])
            if not row.get("corporate_action_invalidation_pending"):
                intent = dict(row)
                intent.update(
                    corporate_action_invalidation_pending=True,
                    corporate_action_invalidation_reason=reason,
                )
                if not self.ledger.compare_and_upsert(row, intent):
                    complete = False
                    continue
                row = self.ledger.load_by_id(cid)
                if row is None:
                    complete = False
                    continue
            coids = _invalidation_leg_coids(row)
            bridge = None
            if self._bridge is not None:
                from my_trader_pkg.conditional.nt_conditional_bridge import NTConditionalBridgeActor

                if isinstance(self._bridge, NTConditionalBridgeActor):
                    bridge = self._bridge
            if bridge is not None:
                bridge.watch_pending_cancellations(coids)
            locally_canceled = set(row.get("corporate_action_locally_canceled_coids") or [])
            if bridge:
                locally_canceled.update(bridge.confirmed_pending_cancellations())
            locally_canceled.intersection_update(coids)
            terminal = False
            if coids and venue is not None:
                evidence = venue.find_legs_by_coids(coids)
                terminal = all(
                    (c not in evidence and c in locally_canceled)
                    or str((evidence.get(c) or {}).get("status", "")).upper()
                    in _TERMINAL_BROKER_STATUSES
                    for c in coids
                )
            if not offline and not terminal:
                result = self.cancel(cid) if venue is self._venue else self.cancel(cid, venue=venue)
                if not result.get("success"):
                    raise RuntimeError(str(result.get("error") or "条件单失效撤单失败"))
                extra_coids = [
                    c
                    for c in coids
                    if c not in row.get("leg_coids", [])
                    and c not in result.get("cancelled", [])
                    and c not in locally_canceled
                ]
                if extra_coids:
                    self._request_cancel_remaining(cid, extra_coids)
            # cancel 可与触发交错；只对取消后最新权威腿集合判断终态。
            latest = self.ledger.load_by_id(cid)
            if latest is None:
                complete = False
                continue
            latest_coids = _invalidation_leg_coids(latest)
            if latest_coids:
                evidence = venue.find_legs_by_coids(latest_coids) if venue else {}
                locally_canceled = set(latest.get("corporate_action_locally_canceled_coids") or [])
                if bridge:
                    locally_canceled.update(bridge.confirmed_pending_cancellations())
                locally_canceled.intersection_update(latest_coids)
                # 真正本地撤销的凭证先随现有账本持久化，终态CAS首败/重启不再激活它。
                if locally_canceled != set(
                    latest.get("corporate_action_locally_canceled_coids") or []
                ):
                    receipt = dict(latest)
                    receipt["corporate_action_locally_canceled_coids"] = sorted(locally_canceled)
                    if not self.ledger.compare_and_upsert(latest, receipt):
                        complete = False
                        continue
                    latest = self.ledger.load_by_id(cid)
                    if latest is None or {k: v for k, v in latest.items() if k != "updated_ts"} != {
                        k: v for k, v in receipt.items() if k != "updated_ts"
                    }:
                        # 持久层只应更新时间；并发新腿/状态必须留到下一轮重新取证。
                        complete = False
                        continue
                if not all(
                    (c not in evidence and c in locally_canceled)
                    or str((evidence.get(c) or {}).get("status", "")).upper()
                    in _TERMINAL_BROKER_STATUSES
                    for c in latest_coids
                ):
                    complete = False
                    continue
            terminal_row = dict(latest)
            terminal_row.update(
                ledger_status=STATUS_TERMINAL,
                status=STATUS_TERMINAL,
                error_message=reason,
                runtime_status="EXPIRED",
                corporate_action_invalidated=True,
                corporate_action_invalidation_pending=False,
            )
            # 验证后新腿先落盘则 CAS 失败；CAS 先完成则写前落盘拒绝复活与出腿。
            if not self.ledger.compare_and_upsert(latest, terminal_row):
                complete = False
            elif bridge is not None:
                bridge.forget_pending_cancellations(coids)
        return complete

    def cancel(self, cond_id: str, *, venue: VenueLookup | None = None) -> dict[str, Any]:
        """BS-X18（第三次独立复核 20260929，2026-09-30 清偿）: 撤单走**同一条生命周期锁**.

        旧实现只在 ``create`` 侧取 ``_lifecycle_lock`` ⇒ 撤单与改单可在「读行 → 算新状态 →
        写回」窗口内交错，把对方的写入静默覆盖（丢更新），落成「柜台已撤而账本仍 pending」
        / 「账本已终态而退出单在途」。
        锁是 ``RLock`` ⇒ **同线程重入安全**（实证调用方：``_invalidate_serialized`` 持锁时调
        ``self.cancel``，约 service.py:1554 一带）。
        **锁域（BS-X18 HOL 收窄批，2026-10-02）**：本包装**只取生命周期锁**（序列化状态机转移：
        与 create/invalidate/restore 及 modify 互斥）；**叶子账本锁** ``_ledger_write_lock``
        由 `_cancel_serialized` 在**终态写那一小段**单独取（锁内重读 → 重算 ``keep`` → 写），
        以消除上批的 HOL：此前叶子锁包住整段序列化体，而其中含
        ``_nt.cancel_conditional`` / 柜台查询 ``venue.find_active_by_coids`` / ``_trigger.cancel``
        等外部调用 ⇒ 一次撤/改期间事件线程上的 OTO 进度回写全被挡住（自愈但有延迟）。
        桥的 OTO 进度回写回调**只取叶子锁、绝不取生命周期锁**（取生命周期锁会构成 ABBA）。
        锁序不变：``_lifecycle_lock → _ledger_write_lock``（单向）。
        """
        with self._lifecycle_lock:
            return self._cancel_serialized(cond_id, venue=venue)

    def _cancel_serialized(
        self, cond_id: str, *, venue: VenueLookup | None = None
    ) -> dict[str, Any]:
        venue = venue if venue is not None else self._venue
        try:
            self.ledger.flush()
        except LedgerFlushError as e:
            return _err(f"撤单前账本 flush 失败: {e}")
        row = self.ledger.load_by_id(cond_id)
        if row is None:
            return _err(f"条件单不存在: {cond_id!r}")
        cond_type = normalize_type(row.get("type"), row) or str(row.get("type") or "")
        cancelled: list[str] = []
        coids = (
            _invalidation_leg_coids(row)
            if row.get("corporate_action_invalidation_pending")
            else [str(c) for c in (row.get("leg_coids") or []) if c]
        )
        if cond_type in NT_TYPES:
            if self._nt is None and not callable(self._cancel_legs):
                return _err(f"条件单无法撤销（NT 执行器与 cancel_legs 均未接线）: {cond_id!r}")
            if self._nt is not None:
                try:
                    affected = self._nt.cancel_conditional(cond_id)
                    cancelled = [getattr(c, "value", str(c)) for c in affected]
                except Exception as e:
                    return _err(str(e))
            remaining = [c for c in coids if c not in cancelled]
            legs_sent = False
            if remaining:
                legs_sent = self._request_cancel_remaining(cond_id, remaining)
                if legs_sent:
                    cancelled.extend(remaining)
            if not cancelled and not legs_sent:
                # cancel_conditional 对未注册 cond 幂等返回空列表; 重启后
                # 未注册回 NT 管理器时，若 cancel_legs 也没发出则不得谎报成功。
                registered = True
                if self._nt is not None:
                    try:
                        registered = cond_id in self._nt.states()
                    except Exception:
                        registered = True
                if self._nt is None or not registered:
                    # BS-X18 HOL 收窄批：本早退路径同样只把叶子锁留在「重读 → 落账」段
                    # （此前由整段宽锁覆盖，收窄后必须显式补回，否则该分支的落账会与回调写者竞态）。
                    # 2026-10-02 24h 审计 P3: 柜台查询 venue.find_active_by_coids 是外呼,
                    # 必须在**锁外**预查（与 TRIGGER_TYPES 分支同款先查后锁）—— 收窄批
                    # 曾把它随 _idle_cancel_without_venue 包回锁内, ORPHAN/PENDING_PERSIST
                    # 撤单时 OTO 进度回调会被一次柜台 I/O 全程挡住。查询结果不依赖行内容,
                    # 预查后锁内只做纯内存判据; 查询失败 ⇒ 不可判空操作 ⇒ 不走早退（保守撤单路径）。
                    idle_active_absent: bool | None = None
                    if venue is not None and coids:
                        try:
                            idle_active_absent = not bool(
                                venue.find_active_by_coids(list(coids)) or {}
                            )
                        except Exception:
                            idle_active_absent = False
                    with self._ledger_write_lock:
                        fresh_idle = self.ledger.load_by_id(cond_id)
                        base_idle = fresh_idle if fresh_idle is not None else row
                        if self._idle_cancel_without_venue(
                            base_idle, coids, venue=venue, active_absent=idle_active_absent
                        ):
                            keep_status = str(base_idle.get("ledger_status") or STATUS_ORPHAN)
                            self._rewrite(
                                cond_id,
                                ledger_status=keep_status,
                                extra={"cancel_sent": False},
                            )
                            return _ok(cancelled=[], idle_orphan=True)
                    return _err(
                        f"条件单 {cond_id!r} 未在本会话 NT 管理器注册（重启后恢复缺口），"
                        "撤单未发出：请人工核对柜台挂单后处理"
                    )
        elif cond_type in TRIGGER_TYPES and self._trigger is not None:
            # CD-02（2026-09-15 审计）: 已出腿（leg_coids 非空）的条件单撤销必须先撤
            # 柜台腿 —— 旧引擎 _generic_cancel_conditional 仅在 exec_client 接线时收集
            # 外部 coid，生产装配恒 execution_client=None（engine_assembly），旧链对
            # TRIGGERED 单直接落 CANCELED 并假报成功，柜台限价腿继续挂着成交。
            if coids:
                active_legs = None
                if venue is not None:
                    try:
                        active_legs = venue.find_active_by_coids(list(coids)) or {}
                    except Exception as venue_err:
                        # 复核 P3（2026-09-15）: 查询失败不得静默 —— 保守对全部腿
                        # 发撤并留痕（fail-closed，防查询故障窗口跳过撤腿）。
                        logger.warning(
                            "条件单 %s: 撤销前柜台活动腿查询失败，保守对全部 %d 腿发撤: %s",
                            cond_id,
                            len(coids),
                            venue_err,
                        )
                if active_legs is None:
                    # 无柜台查询面/查询失败：保守对全部腿发撤（终态腿由桥侧跳过）。
                    remaining_legs = list(coids)
                else:
                    remaining_legs = [c for c in coids if c in active_legs]
                if remaining_legs:
                    legs_sent = self._request_cancel_remaining(cond_id, remaining_legs)
                    if not legs_sent:
                        return _err(
                            f"条件单 {cond_id!r} 已出腿 {remaining_legs} 柜台撤单未发出，"
                            "撤销中止（请人工核对柜台挂单）"
                        )
            try:
                result = self._trigger.cancel(cond_id)
                if not result.get("success", False):
                    return result
                cancelled = [cond_id]
            except Exception as e:
                return _err(str(e))
        else:
            return _err(f"条件单无法撤销（类型={cond_type} 且对应执行器未接线）: {cond_id!r}")
        # 撤单命令已发出 ≠ 柜台已确认；TERMINAL 会让 load_active 丢行。
        # BS-X18 HOL 收窄批：终态写只在**叶子锁内**做「重读 → 重算 keep → 写」——
        # ①与外呼解耦（外呼期间不再占叶子锁，消 HOL）；
        # ②锁内重读 ⇒ 既不会被并发回调的账本写覆盖，也不会拿外呼之前的旧快照把期间已变
        #   TERMINAL 的行**降级**（`_rewrite` 自身的 CAS 抓不到"陈旧决策"：它会重读后再写，
        #   CAS 必成功）；
        # ③`cancel_sent=True` 与回调的 `leg_coids`/`pending_legs` 更新因此**各自保留**（无丢更新）。
        with self._ledger_write_lock:
            fresh = self.ledger.load_by_id(cond_id)
            base = fresh if fresh is not None else row
            keep = str(base.get("ledger_status") or base.get("status") or STATUS_LIVE)
            if keep == STATUS_TERMINAL:
                # 外呼期间该行已被并发路径落为**终态** ⇒ 如实保留，**禁止降级**回 LIVE/ARMED
                # （降级会把终态行复活成活单，A2-R3 的复查即按「cancel_sent 或 TERMINAL」判放弃）。
                keep = STATUS_TERMINAL
            elif keep not in {STATUS_ARMED, STATUS_LIVE, STATUS_PENDING_PERSIST, STATUS_ORPHAN}:
                keep = STATUS_LIVE
            self._rewrite(cond_id, ledger_status=keep, extra={"cancel_sent": True})
        return _ok(cancelled=cancelled)

    def modify(self, cond_id: str, patch: dict[str, Any]) -> dict[str, Any]:
        """BS-X18 HOL 收窄批: 改单只取生命周期锁；叶子锁只护「重读 → 算 → 写」段.

        收窄理由与前置改造（**独立盲审 + 语义勘查**）：`_modify_serialized` 原先用
        `persist_sync(row)` **整行覆盖**（无 CAS），且 `row` 是进外呼之前读的 ⇒ 若只把叶子锁
        包小，就会把"撤改期间回写被挡（时延）"换成"**整行覆盖掉并发写者的字段（丢数据）**"。
        因此收窄与改造必须同时做：写段在叶子锁内**重读最新行**再应用 patch（见下方 `with` 块），
        回滚同理。锁序不变：`_lifecycle_lock → _ledger_write_lock`。
        """
        with self._lifecycle_lock:
            return self._modify_serialized(cond_id, patch)

    def _modify_serialized(self, cond_id: str, patch: dict[str, Any]) -> dict[str, Any]:
        try:
            self.ledger.flush()
        except LedgerFlushError as e:
            return _err(f"改单前账本 flush 失败: {e}")
        row = self.ledger.load_by_id(cond_id)
        if row is None:
            return _err(f"条件单不存在: {cond_id!r}")
        orig_spec = dict(row.get("spec") or {})
        orig_trigger_time = row.get("trigger_time")
        # D8（2026-09-28）：quantity patch 先过同域校验再落账本（改量绕过
        # 创建侧校验的窗口收口）。
        _qty_patch_err = _validate_modify_quantity_patch(row, patch)
        if _qty_patch_err is not None:
            return _err(_qty_patch_err)
        spec = dict(orig_spec)
        spec.update(patch)
        row["spec"] = spec
        if "trigger_time" in patch:
            row["trigger_time"] = patch["trigger_time"]
        if "trail_distance" in patch or "trail_pct" in patch:
            row.setdefault("spec", {}).update(patch)
        # 叶子锁只护「重读 → 算 → 写」段（BS-X18 HOL 收窄批）：锁内**重读最新行**再应用 patch，
        # 既与事件回调/触发闭包的账本写互斥，也不会用进外呼之前的旧快照**整行覆盖**掉并发写者的字段。
        with self._ledger_write_lock:
            fresh = self.ledger.load_by_id(cond_id)
            if fresh is not None:
                row = fresh
                spec = dict(row.get("spec") or {})
                spec.update(patch)
                row["spec"] = spec
                if "trigger_time" in patch:
                    row["trigger_time"] = patch["trigger_time"]
                if "trail_distance" in patch or "trail_pct" in patch:
                    row.setdefault("spec", {}).update(patch)
            try:
                self.ledger.persist_sync(row)
            except LedgerFlushError as e:
                return _err(f"改单账本落盘失败: {e}")

        def _rollback_ledger() -> None:
            # 执行侧失败须回滚账本, 否则账本=新值/内存与柜台=旧值,
            # 重启后按账本重建会造成修改"延迟生效"的状态分叉。
            try:
                with self._ledger_write_lock:
                    cur = self.ledger.load_by_id(cond_id)
                    target = cur if cur is not None else row
                    target["spec"] = orig_spec
                    target["trigger_time"] = orig_trigger_time
                    self.ledger.persist_sync(target)
            except LedgerFlushError:
                logger.error("改单失败回滚账本落盘失败 cond_id=%s", cond_id)

        cond_type = normalize_type(row.get("type"), row)
        if (
            cond_type in NT_TYPES
            and self._nt is not None
            and patch.get("trigger_price") is not None
        ):
            from nautilus_trader.model import Price

            ok = self._nt.modify_trigger(cond_id, Price.from_str(str(patch["trigger_price"])))
            if not ok:
                _rollback_ledger()
                return _err("ModifyOrder 未发出（无触发价腿或已终态），账本已回滚")
        if cond_type in TRIGGER_TYPES and self._trigger is not None:
            trigger_err: str | None = None
            if cond_type == TYPE_TRAILING_STOP and hasattr(self._trigger, "modify_trailing"):
                result = self._trigger.modify_trailing(
                    cond_id,
                    trail_distance=patch.get("trail_distance"),
                    trail_pct=patch.get("trail_pct"),
                )
                if isinstance(result, dict) and not result.get("success", True):
                    trigger_err = str(result.get("error") or "trailing 触发器修改失败")
            if cond_type == TYPE_TIME_AT and hasattr(self._trigger, "modify_simple"):
                result = self._trigger.modify_simple(
                    cond_id, trigger_time=patch.get("trigger_time")
                )
                if isinstance(result, dict) and not result.get("success", True):
                    trigger_err = str(result.get("error") or "TIME_AT 触发器修改失败")
            if trigger_err is not None:
                _rollback_ledger()
                return _err(f"触发器侧修改失败，账本已回滚: {trigger_err}")
        return _ok(id=cond_id, data=self.get(cond_id))

    def get(self, cond_id: str) -> dict[str, Any] | None:
        row = self.ledger.load_by_id(cond_id)
        if row is None:
            return None
        return self._project_row(row)

    def list(self, filter: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        filt = filter or {}
        include_terminal = bool(filt.get("include_terminal"))
        instrument_id = filt.get("instrument_id")
        status = filt.get("status")
        want_type = filt.get("type")
        rows = self.ledger.load_all() if include_terminal else self.ledger.load_active()
        out: list[dict[str, Any]] = []
        for row in rows:
            entry = self._project_row(row)
            if not include_terminal and entry.get("ledger_status") == STATUS_TERMINAL:
                continue
            if instrument_id and entry.get("instrument_id") != instrument_id:
                continue
            if status and entry.get("status") != status and entry.get("ledger_status") != status:
                continue
            if want_type:
                mapped = normalize_type(entry.get("type"), row) or entry.get("type")
                if mapped != want_type and entry.get("type") != want_type:
                    continue
            if not self._enabled:
                entry["disabled"] = True
            out.append(entry)
        return out

    def _project_row(self, row: dict[str, Any]) -> dict[str, Any]:
        cond_id = str(row.get("id") or "")
        cond_type = normalize_type(row.get("type"), row) or str(row.get("type") or "")
        ledger_status = str(row.get("ledger_status") or row.get("status") or "")
        legs: list[dict[str, Any]] = []
        states = ""
        if self._nt is not None and cond_type in NT_TYPES:
            try:
                projection = self._nt.states().get(cond_id, "")
            except Exception:
                projection = ""
            if not isinstance(projection, str):
                projection = ""
            states = projection
            if projection:
                _, _, legs_text = projection.partition(" ")
                for part in legs_text.split(","):
                    role, _, st = part.partition("=")
                    if role and st:
                        legs.append({"role": role, "status": st})
        if not legs:
            for coid in row.get("leg_coids") or []:
                legs.append({"client_order_id": coid, "status": ledger_status})
        return {
            "id": cond_id,
            "type": cond_type or row.get("type"),
            "status": ledger_status,
            "ledger_status": ledger_status,
            "instrument_id": row.get("instrument_id") or row.get("symbol") or "",
            "notes": row.get("notes") or "",
            "leg_coids": list(row.get("leg_coids") or []),
            "pending_legs": list(row.get("pending_legs") or []),
            "states": states,
            "legs": legs,
            "source": "ledger",
            "error_message": row.get("error_message"),
            "spec": row.get("spec") or {},
        }

    # ------------------------------------------------------------------
    # 恢复
    # ------------------------------------------------------------------

    def restore(self, cache: Any = None, venue: VenueLookup | None = None) -> RestoreSummary:
        with self._lifecycle_lock:
            return self._restore_serialized(cache, venue)

    def _restore_serialized(
        self, cache: Any = None, venue: VenueLookup | None = None
    ) -> RestoreSummary:
        summary = RestoreSummary()
        venue = venue if venue is not None else self._venue
        try:
            self.ledger.flush()
        except LedgerFlushError as e:
            self._ledger_writable = False
            self._mark_degraded(f"恢复前 flush 失败: {e}")
            summary.messages.append(str(e))
            summary.closed = False
            self._last_restore = summary
            logger.error("条件单恢复汇总 %s（flush 失败）", summary.line())
            return summary

        corrupt_ids: list[str] = []
        rows = self.ledger.load_active(collect_corrupt=corrupt_ids)
        summary.ledger = len(rows) + len(corrupt_ids)
        if corrupt_ids:
            # BS-E04（业务状态专项 20260928 追补）：损坏行静默出恢复范围 = 仓位
            # 保护可能裸奔但汇总照常闭合（与 engine_snapshot 的
            # SnapshotCorruptError fail-closed 口径相反）。显式计入 ledger 分母
            # 使 check_closed 必假 + 消息点名人工处理。
            summary.messages.append(
                "BS-E04: "
                + str(len(corrupt_ids))
                + " 行条件单 payload 损坏未入恢复范围（保护状态未知），恢复不闭合，需人工核对: "
                + ",".join(corrupt_ids[:10])
            )
            logger.error("条件单恢复发现损坏行（不闭合）: %s", corrupt_ids)
        for row in rows:
            try:
                self._restore_one(row, cache, venue, summary)
            except Exception as e:
                cond_id = str(row.get("id") or "?")
                logger.exception("条件单恢复单行异常 cond_id=%s", cond_id)
                summary.messages.append(f"{cond_id}: 恢复异常: {e}")
                try:
                    self._rewrite(
                        cond_id,
                        ledger_status=STATUS_ORPHAN,
                        extra={"error_message": f"恢复异常: {e}"},
                    )
                    summary.orphan += 1
                except Exception as rewrite_err:
                    summary.messages.append(f"{cond_id}: ORPHAN 回写失败: {rewrite_err}")
                    summary.closed = False
                    self._mark_degraded(f"恢复中断 {cond_id}: {e}")
        if not summary.check_closed():
            self._mark_degraded(f"恢复汇总不闭合 {summary.line()}")
        self._last_restore = summary
        logger.info("条件单恢复汇总 %s closed=%s", summary.line(), summary.closed)
        return summary

    def _restore_one(
        self,
        row: dict[str, Any],
        cache: Any,
        venue: VenueLookup | None,
        summary: RestoreSummary,
    ) -> None:
        cond_id = str(row.get("id") or "")
        if row.get("corporate_action_invalidation_pending"):
            # 失效副作用前已写入意图；恢复只续撤销，绝不按entry成交回注旧价子腿。
            try:
                done = self._invalidate_serialized(
                    str(row.get("instrument_id") or row.get("symbol") or ""),
                    str(row.get("corporate_action_invalidation_reason") or "公司行为失效"),
                    venue=venue,
                    created_before_ns=int(
                        row.get("created_at_ns") or int(row.get("created_ts", 0)) * 1_000_000_000
                    ),
                )
            except Exception:
                logger.warning("条件单 %s: 公司行为失效恢复仍待确认", cond_id, exc_info=True)
                done = False
            if done:
                summary.terminal_closed += 1
                summary.venue_hit += 1
            else:
                summary.orphan += 1
            summary.messages.append(f"{cond_id}: 公司行为失效恢复{'完成' if done else '待确认'}")
            return
        cond_type = normalize_type(row.get("type"), row)
        if cond_type is None:
            self._rewrite(
                cond_id,
                ledger_status=STATUS_ORPHAN,
                extra={"error_message": f"无法识别 type={row.get('type')!r}"},
            )
            summary.orphan += 1
            summary.messages.append(f"{cond_id}: 未知 type，ORPHAN")
            return
        ledger_status = str(row.get("ledger_status") or row.get("status") or "")
        coids = [str(c) for c in (row.get("leg_coids") or []) if c]

        cache_legs: list[Any] = []
        for coid in coids:
            found = _cache_order(cache, coid)
            if found is not None:
                cache_legs.append(found)

        venue_map: dict[str, Any] = {}
        if coids:
            venue_raw: dict[str, Any] | Unknown = {}
            try:
                venue_raw = _venue_leg_map(venue, coids)
            except Exception as e:
                logger.warning("条件单 %s: 柜台查询异常，按未知处理: %s", cond_id, e)
                summary.unknown += 1
                summary.messages.append(f"{cond_id}: 柜台状态未知，本轮待确认")
                return
            legs = venue_raw
            if is_unknown(legs):
                logger.warning("条件单 %s: 柜台状态未知，本轮待确认", cond_id)
                summary.unknown += 1
                summary.messages.append(f"{cond_id}: 柜台状态未知，本轮待确认")
                return
            venue_map = legs

        # ED-B02 残留 / MS-S0-01（2026-09-22）：入场腿（leg_coids[0]）柜台权威状态
        # 下传激活路径 —— 重启后 Cache 已空，入场 FILLED 证据只能来自柜台对账。
        entry_venue_status: str | None = None
        entry_status_merged = ""
        if coids:
            entry_rec = venue_map.get(coids[0])
            if isinstance(entry_rec, dict) and entry_rec.get("status"):
                entry_venue_status = str(entry_rec["status"]).upper()
            merged_statuses = _merge_leg_statuses([coids[0]], cache=cache, venue_map=venue_map)
            entry_status_merged = merged_statuses.get(coids[0], "")

        if cond_type == TYPE_OCO and self._mark_oco_split_orphan(
            cond_id, coids, cache=cache, venue_map=venue_map, summary=summary
        ):
            return
        if cond_type == TYPE_BRACKET and self._mark_bracket_ouo_split_orphan(
            cond_id, coids, row=row, cache=cache, venue_map=venue_map, summary=summary
        ):
            return

        if cache_legs and len(cache_legs) == len(coids):
            if self._register_recovered(
                cond_id,
                cond_type,
                cache_legs,
                row,
                cache,
                entry_venue_status=entry_venue_status,
                venue=venue,
            ):
                summary.cache_hit += 1
                return
            # MS-B-10：注册失败（NT 管理器未接线 / register_recovered 异常 /
            # 触发器回注失败 / CD-03 已出腿防重复触发拒绝回注）不得计 cache_hit
            # 报闭合，fail-closed 标 ORPHAN（真因见 warning 日志）。
            # BS-V18: 若 _register_recovered 内部已写入更精确的 error_message
            # （如子腿终止未成交点名 coid），**不得覆盖**（否则归因错、丢定位信息）。
            self._rewrite(
                cond_id,
                ledger_status=STATUS_ORPHAN,
                extra={
                    "error_message": _keep_precise_error(
                        self.ledger,
                        cond_id,
                        "恢复注册失败（执行器未接线/注册异常/已出腿防重复触发拒绝回注），需人工处理",
                    )
                },
            )
            summary.orphan += 1
            summary.messages.append(f"{cond_id}: 恢复注册失败，ORPHAN")
            return

        venue_hit = False
        active_map = {
            coid: rec
            for coid, rec in venue_map.items()
            if str((rec or {}).get("status") or "").upper() in _ACTIVE_BROKER_STATUSES
        }
        if coids and venue is not None and not active_map:
            # 兼容只实现 find_active_by_coids 的查询桩
            try:
                active_map = venue.find_active_by_coids(coids) or {}
            except Exception as e:
                logger.warning(
                    "条件单 %s: 第二次柜台查询失败，按无活动腿继续（fail-visible）: %s",
                    cond_id,
                    e,
                )
                summary.messages.append(f"{cond_id}: 柜台查询失败: {e}")
                active_map = {}
        if active_map:
            if self._nt is not None and cond_type in NT_TYPES and cache_legs:
                # 复核 D-1（2026-09-15 独立复核）: venue_hit 分支注册失败不得无条件
                # 计闭合（对齐 MS-B-10 的 cache_hit 分支语义）—— fail-closed 标
                # ORPHAN 人工对账，防止 NT 未注册/pending 未回注被 venue_hit 假绿。
                if not self._register_recovered(
                    cond_id,
                    cond_type,
                    cache_legs,
                    row,
                    cache,
                    entry_venue_status=entry_venue_status,
                    venue=venue,
                ):
                    self._rewrite(
                        cond_id,
                        ledger_status=STATUS_ORPHAN,
                        extra={
                            "error_message": _keep_precise_error(
                                self.ledger, cond_id, "venue_hit 恢复注册失败，需人工处理"
                            )
                        },
                    )
                    summary.orphan += 1
                    summary.messages.append(f"{cond_id}: venue_hit 注册失败，ORPHAN")
                    return
            else:
                reason = self._activate_pending_if_needed(
                    row, cache, entry_venue_status=entry_venue_status, venue=venue
                )
                if reason:
                    # BS-V18: 子腿终止未成交/不可重建/落盘失败 → 计 orphan（禁 venue_hit 假闭合）；
                    # 账本已由 _settle_promoted_legs 以精确 error_message 落 ORPHAN，此处只计数与点名。
                    summary.orphan += 1
                    summary.messages.append(f"{cond_id}: {reason}")
                    return
            summary.venue_hit += 1
            return

        if ledger_status == STATUS_PENDING_PERSIST and not venue_hit:
            summary.pending_no_resubmit += 1
            summary.messages.append(f"{cond_id}: PENDING_PERSIST 不自动重发")
            return

        # TIME_AT / trailing 未触发出腿：账本身份回注薄触发器，不算 ORPHAN。
        # MS-B-10：回注失败（执行器未接线 / 创建异常）不得再计 cache_hit 报闭合
        # —— 触发器未注册时条件永不触发（漏触发假绿），fail-closed 标 ORPHAN。
        if cond_type in TRIGGER_TYPES and ledger_status in _TRIGGER_ALIVE_STATUSES and not coids:
            if self._reinject_trigger(cond_type, row):
                if ledger_status not in {STATUS_ARMED, STATUS_LIVE}:
                    self._rewrite(cond_id, ledger_status=STATUS_ARMED)
                summary.cache_hit += 1
                summary.messages.append(f"{cond_id}: 触发器由账本回注")
            else:
                self._rewrite(
                    cond_id,
                    ledger_status=STATUS_ORPHAN,
                    extra={"error_message": "触发器回注失败（执行器未接线或创建异常），需人工处理"},
                )
                summary.orphan += 1
                summary.messages.append(f"{cond_id}: 触发器回注失败，ORPHAN")
            return

        # 全部腿在柜台都有终态记录 → 条件单已闭合, 吸收为 TERMINAL 而非 ORPHAN
        if (
            coids
            and venue_map
            and all(
                str((venue_map.get(c) or {}).get("status") or "").upper()
                in _TERMINAL_BROKER_STATUSES
                for c in coids
            )
        ):
            # ED-B02 残留（2026-09-22）：入场腿 FILLED 且 OTO 子腿仍在 pending_legs
            # （尚未激活/未上柜台）时，禁止吸收 TERMINAL —— 那会把 TP/SL 静默吞掉，
            # 仓位无止损裸奔（ED-D01 同族）。先走激活路径（MS-S0-01），保持账本行活态。
            if entry_status_merged == "FILLED" and (row.get("pending_legs") or []):
                reason = self._activate_pending_if_needed(
                    row, cache, entry_venue_status=entry_venue_status, venue=venue
                )
                if reason:
                    summary.orphan += 1
                    summary.messages.append(f"{cond_id}: {reason}")
                    return
                summary.venue_hit += 1
                summary.messages.append(
                    f"{cond_id}: 入场腿 FILLED 且 pending 子腿未激活，转激活路径（不吸收 TERMINAL）"
                )
                return
            self._rewrite(cond_id, ledger_status=STATUS_TERMINAL)
            summary.terminal_closed += 1
            summary.messages.append(f"{cond_id}: 腿全部终态, 账本吸收为 TERMINAL")
            return

        # BS-S08（业务状态专项 20260928）: 入场腿 FILLED 证据存于账本 ENTRY_FILLED
        # 标记时，「Cache 无、柜台行无」不构成 ORPHAN —— FILLED 终态回报已把
        # broker_orders 行删除（update_persisted_status 终态删除），行缺失恰是
        # 「入场已成交、子腿激活窗口崩溃」的特征。凭标记重激活 pending TP/SL
        # （与 ED-B02 分支同语义，恢复已成交仓位的退出保护）。
        #
        # BS-V04（独立复核 20260929）: 本分支的判据是**合取**，缺一不可 ——
        # ``pending_legs`` 非空（= 至少一条子腿尚未提交柜台）**且** 标记为
        # ENTRY_FILLED。子腿提交成功后由桥回调 ``_mark_children_submitted_in_ledger``
        # 消减 pending_legs，故正常成交的稳态行不再命中本分支（否则每次重启都会
        # 用同一 coid 重复提交 TP/SL = 重复退出单）。``CHILDREN_SUBMITTED`` 稳态
        # 标记由上面的 pending 判据兜住，此处不必再列。
        if (row.get("pending_legs") or []) and str(
            row.get("runtime_status") or ""
        ) == _RUNTIME_ENTRY_FILLED:
            reason = self._activate_pending_if_needed(
                row, cache, entry_venue_status="FILLED", venue=venue
            )
            if reason:
                summary.orphan += 1
                summary.messages.append(f"{cond_id}: {reason}")
                return
            summary.venue_hit += 1
            summary.messages.append(
                f"{cond_id}: 入场已成交（账本 ENTRY_FILLED 标记），重激活 pending 子腿保护 (S08)"
            )
            return

        # 同族锐化（BS-S08 残余窗口）: pending 子腿在场但无 ENTRY_FILLED 标记、
        # Cache/柜台行皆无 —— 入场可能在终态删行后、标记落账本前崩溃。此处
        # 无法机判入场成交状态，保持 ORPHAN 但把「仓位可能裸奔」显式化给人工。
        if row.get("pending_legs") or []:
            self._rewrite(
                cond_id,
                ledger_status=STATUS_ORPHAN,
                extra={
                    "error_message": (
                        "恢复对账失败：Cache 无、柜台无，且存在未激活子腿 —— "
                        "入场可能在 FILLED 删行与标记落账之间崩溃，若实际持仓存在需人工补退出保护 (S08)"
                    )
                },
            )
            summary.orphan += 1
            summary.messages.append(f"{cond_id}: ORPHAN（含未激活子腿，人工核仓）")
            return

        self._rewrite(
            cond_id,
            ledger_status=STATUS_ORPHAN,
            extra={"error_message": "恢复对账失败：Cache 无、柜台无"},
        )
        summary.orphan += 1
        summary.messages.append(f"{cond_id}: ORPHAN")

    def _mark_oco_split_orphan(
        self,
        cond_id: str,
        coids: Sequence[str],
        *,
        cache: Any,
        venue_map: dict[str, Any],
        summary: RestoreSummary,
    ) -> bool:
        """OCO 一腿已成交、另一腿仍挂着：撤剩余腿并标 ORPHAN，禁止当双活 venue_hit.

        SPEC §10.2.2：重启后另一腿须为已撤或 ORPHAN，禁止仍显示双活且再下一腿。
        只在有明确成交证据时触发，避免「Repo 只写到一腿」的创建窗口误撤。
        """
        if len(coids) < 2:
            return False
        statuses = _merge_leg_statuses(list(coids), cache=cache, venue_map=venue_map)
        filled = [c for c, st in statuses.items() if st in _FILL_EVIDENCE_STATUSES]
        # PART_FILLED 同属证据/活动两集合：对端整腿 FILLED 时，部分成交腿的
        # 余量也须撤 —— 旧判定把它从 remaining 排除，FILLED+PART_FILLED 重启
        # 态漏检 → 双腿当双活 venue_hit 回注，幸存腿余量继续成交（双倍敞口）。
        any_fully_filled = any(statuses.get(c, "") == "FILLED" for c in coids)
        remaining = [
            c
            for c in coids
            if statuses.get(c, "") in _ACTIVE_BROKER_STATUSES
            and (any_fully_filled or c not in filled)
        ]
        if not filled or not remaining:
            return False
        sent = self._request_cancel_remaining(cond_id, remaining)
        # FILLED+PART_FILLED 组合下 B 同时是证据腿与撤单目标 —— 文案只列
        # 非撤单目标的成交腿，避免「B 已成交又须撤」的歧义（B 撤的是余量）。
        evidence = [c for c in filled if c not in remaining]
        reason = f"OCO 单腿已成交（{','.join(evidence)}），剩余腿须撤: {','.join(remaining)}"
        if not sent:
            reason += "；自动撤腿未发出（cancel_legs 钩子未接线且条件单未注册），须人工撤剩余腿"
        self._rewrite(
            cond_id,
            ledger_status=STATUS_ORPHAN,
            extra={
                "error_message": reason,
                "cancel_sent": sent,
                "remaining_leg_coids": remaining,
            },
        )
        summary.orphan += 1
        summary.messages.append(f"{cond_id}: {reason}")
        return True

    def _mark_bracket_ouo_split_orphan(
        self,
        cond_id: str,
        coids: Sequence[str],
        *,
        row: dict[str, Any],
        cache: Any,
        venue_map: dict[str, Any],
        summary: RestoreSummary,
    ) -> bool:
        """Bracket 保护腿 OUO：一腿已成交、另一腿仍挂着 → 撤剩余腿并标 ORPHAN.

        仅入场成交、TP/SL 都还活着是正常保护，不得当拆腿。
        """
        _entry, tp_coid, sl_coid = _bracket_leg_roles(row, coids)
        if not tp_coid or not sl_coid:
            return False
        statuses = _merge_leg_statuses(list(coids), cache=cache, venue_map=venue_map)
        tp_st = statuses.get(tp_coid, "")
        sl_st = statuses.get(sl_coid, "")
        # 同 OCO：对端整腿 FILLED 时部分成交腿余量也须撤（PART_FILLED 同属
        # 证据/活动两集合，旧判定把它排除 → FILLED+PART_FILLED 漏检双活）。
        any_fully_filled = tp_st == "FILLED" or sl_st == "FILLED"
        remaining = []
        filled = []
        if (
            tp_st in _FILL_EVIDENCE_STATUSES
            and sl_st in _ACTIVE_BROKER_STATUSES
            and (any_fully_filled or sl_st not in _FILL_EVIDENCE_STATUSES)
        ):
            filled.append(tp_coid)
            remaining.append(sl_coid)
        elif (
            sl_st in _FILL_EVIDENCE_STATUSES
            and tp_st in _ACTIVE_BROKER_STATUSES
            and (any_fully_filled or tp_st not in _FILL_EVIDENCE_STATUSES)
        ):
            filled.append(sl_coid)
            remaining.append(tp_coid)
        if not filled or not remaining:
            return False
        sent = self._request_cancel_remaining(cond_id, remaining)
        reason = f"BRACKET 保护腿已成交（{','.join(filled)}），剩余腿须撤: {','.join(remaining)}"
        if not sent:
            reason += "；自动撤腿未发出（cancel_legs 钩子未接线且条件单未注册），须人工撤剩余腿"
        self._rewrite(
            cond_id,
            ledger_status=STATUS_ORPHAN,
            extra={
                "error_message": reason,
                "cancel_sent": sent,
                "remaining_leg_coids": remaining,
            },
        )
        summary.orphan += 1
        summary.messages.append(f"{cond_id}: {reason}")
        return True

    def retry_orphan_cancels(self) -> int:
        """exec 就绪后，对 ORPHAN 行 ``remaining_leg_coids`` 再撤一次.

        ``restore`` 常在 ``node.build`` 时跑，此时柜台客户端可能尚未 CONNECTED。
        返回本次交给 ``cancel_legs`` 的 coid 数。
        """
        hook = self._cancel_legs
        if not callable(hook):
            logger.error("cancel_legs 未接线，无法补撤 ORPHAN 剩余腿")
            return 0
        n = 0
        for row in self.ledger.load_active():
            if str(row.get("ledger_status") or "") != STATUS_ORPHAN:
                continue
            extra = row.get("remaining_leg_coids") or []
            coids = [str(c) for c in extra if c]
            if not coids:
                continue
            try:
                n += _cancel_hook_sent_count(hook(coids), coids)
            except Exception:
                logger.warning(
                    "条件单 %s: 补撤 remaining_leg_coids 失败",
                    row.get("id"),
                    exc_info=True,
                )
        return n

    def _request_cancel_remaining(self, cond_id: str, coids: Sequence[str]) -> bool:
        """尽力撤剩余腿; 返回是否真正发出过撤单（供账本如实记 cancel_sent）。

        ``cancel_legs`` 若返回 list/tuple/set：空集合 = 未发出，不得记 True。
        无返回值的测试桩（如 ``list.extend``）视为已受理。
        """
        sent = False
        hook = self._cancel_legs
        if callable(hook):
            try:
                sent = _cancel_hook_sent_count(hook(list(coids)), coids) > 0
            except Exception:
                logger.warning(
                    "条件单 %s: cancel_legs 钩子失败 coids=%s",
                    cond_id,
                    coids,
                    exc_info=True,
                )
        else:
            logger.error(
                "条件单 %s: cancel_legs 未接线，剩余腿无法撤 coids=%s",
                cond_id,
                list(coids),
            )
        if self._nt is not None:
            try:
                if self._nt.cancel_conditional(cond_id):
                    sent = True
            except Exception:
                logger.warning("条件单 %s: NT 撤剩余腿失败", cond_id, exc_info=True)
        return sent

    def _register_recovered(
        self,
        cond_id: str,
        cond_type: str,
        legs: Sequence[Any],
        row: dict[str, Any],
        cache: Any = None,
        *,
        entry_venue_status: str | None = None,
        venue: VenueLookup | None = None,
    ) -> bool:
        """注册恢复的条件单；返回 True=已注册，False=未接管（注册失败 / BS-V18 子腿需人工）."""
        if self._nt is None or cond_type not in NT_TYPES:
            if cond_type in TRIGGER_TYPES:
                # CD-03（2026-09-15 审计）: 已出腿（leg_coids 非空）的触发器型条件单
                # 不得回注薄触发器 —— 重建的 ACTIVE 单遇已过 trigger_time 会立即再
                # 触发出腿（重复下单）。与 _restore_one 主分支的 not coids 守卫对齐：
                # 返回 False 让调用方标 ORPHAN 走柜台对账/人工处理。
                legged = [str(c) for c in (row.get("leg_coids") or []) if c]
                if legged:
                    logger.warning(
                        "条件单 %s: 已出腿 %s 的 %s 不回注触发器（防重复触发），标 ORPHAN",
                        cond_id,
                        legged,
                        cond_type,
                    )
                    return False
                return self._reinject_trigger(cond_type, row)
            return False
        kind = "SIMPLE" if cond_type == TYPE_SIMPLE_PRICE else cond_type
        register_failed = False
        try:
            self._nt.register_recovered(cond_id, kind, legs)
        except Exception as e:
            logger.warning("register_recovered 失败 %s: %s", cond_id, e)
            register_failed = True
        if register_failed:
            return False
        # ED-B02 残留（2026-09-22）：柜台权威入场状态透传激活路径（重启后 Cache 空，
        # 入场 FILLED 证据不依赖 Cache）。
        _activate_reason = self._activate_pending_if_needed(
            row, cache, entry_venue_status=entry_venue_status, venue=venue
        )
        if _activate_reason:
            # BS-X18 B1-4（独立盲审 P2，2026-10-03）：本函数对外只有 True/False，**原因串若在此丢弃**，
            # 调用方（`_restore_one`）只能写通用「恢复注册失败」文案 ⇒ 归因不可见（人工要重新翻账本猜）。
            # 契约不变（仍只返回布尔），但把精确原因落一条 ERROR 让归因可追。
            logger.error(
                "条件单 %s: 恢复注册未收敛（%s）—— 调用方将按未接管标 ORPHAN，需人工核对 (BS-X18 B1-4)",
                cond_id,
                _activate_reason,
            )
        return _activate_reason is None

    def _reinject_trigger(self, cond_type: str, row: dict[str, Any]) -> bool:
        """把账本身份回注薄触发器；返回 True=触发器已注册或注册成功.

        MS-B-10：执行器未接线 / 创建异常一律返回 False，调用方据此不再计
        cache_hit 报闭合（漏注册 = 漏触发，必须可见）。
        """
        if self._trigger is None:
            return False
        spec = dict(row.get("spec") or {})
        spec.setdefault("instrument_id", row.get("instrument_id"))
        inject_failed = False
        try:
            known_trails = (
                self._trigger._trailing_stops if hasattr(self._trigger, "_trailing_stops") else {}
            )
            known_simple = (
                self._trigger._simple_orders if hasattr(self._trigger, "_simple_orders") else {}
            )
            if cond_type == TYPE_TRAILING_STOP:
                if row.get("id") in known_trails:
                    return True
                self._trigger.create_trailing_stop(
                    instrument_id=str(spec.get("instrument_id") or row.get("instrument_id") or ""),
                    side=str(spec.get("side") or "LONG"),
                    quantity=int(spec.get("quantity") or 0),
                    trail_distance=float(spec.get("trail_distance") or 0),
                    trail_pct=spec.get("trail_pct"),
                    activation_price=spec.get("activation_price") or row.get("activation_price"),
                    strategy_id=str(spec.get("strategy_id") or ""),
                    notes=str(spec.get("notes") or ""),
                    source="RESTORE",
                    cond_id=str(row.get("id")),
                )
                return True
            if cond_type == TYPE_TIME_AT:
                if row.get("id") in known_simple:
                    return True
                self._trigger.create_simple_order(
                    instrument_id=str(spec.get("instrument_id") or row.get("instrument_id") or ""),
                    trigger_type="TIME_AT",
                    side=str(spec.get("side") or "BUY"),
                    quantity=int(spec.get("quantity") or 0),
                    action=str(spec.get("action") or "LIMIT_ORDER"),
                    trigger_time=spec.get("trigger_time") or row.get("trigger_time"),
                    price=spec.get("price"),
                    expire_at=spec.get("expire_at"),
                    strategy_id=str(spec.get("strategy_id") or ""),
                    notes=str(spec.get("notes") or ""),
                    source="RESTORE",
                    cond_id=str(row.get("id")),
                )
                return True
        except Exception as e:
            logger.warning("触发器恢复注入失败 %s: %s", row.get("id"), e)
            inject_failed = True
        if inject_failed:
            return False
        # 非触发器型（无匹配分支）：本函数无注入动作，与异常路径同值不同因。
        return False

    def _pending_legs_at_venue(
        self, coids: Sequence[str], venue: VenueLookup | None = None
    ) -> dict[str, Any]:
        """BS-V18: 返回 pending 子腿在**本地在途视图**里的记录（coid → 记录）.

        查询源与恢复链同一处（``VenueLookup``，生产 = ``BrokerOrderVenueLookup`` →
        ``BrokerOrderRepo``）；**注意这不是柜台实时真相**：条件单恢复早于 ``_connect``
        里的柜台对账，且 ``broker_orders`` 行在 ``order_stock`` 发送**前**就落库
        （status=SUBMITTING），故证据分级由 ``_pending_leg_venue_verdict`` 负责。

        ``venue`` 未显式传入时用构造注入的 ``self._venue``；``restore(venue=...)`` 的
        显式权威由调用方透传（避免同一轮恢复出现两个查询源）。

        查询源不可用时返回空 dict —— **fail-open 到既有语义**（仍按账本回注）并**留痕**：
        去重是可用的护栏，不是新的失败面；但静默空转会让护栏永久失效无人知。
        仅有 ``find_active_by_coids`` 的实现（缺富查询）回退活动子集去重（更保守）。

        **查询异常则上抛**（不折叠成空 dict）：由 ``_restore_serialized`` 的行级兜底把该行
        转 ORPHAN（fail-visible、行级隔离不拖垮整轮恢复、下次重启重试）。这个方向的代价是
        「本地 SQLite 瞬时读失败（如启动期锁争用）会把受影响行落 ORPHAN 而非按旧语义回注」
        —— 属可自愈的可见噪声（``summary.orphan`` + 行状态），不是 ``degraded``；
        与 ``code_debt_fail_open_returns`` 的「禁 except 折叠确定空值」方向一致。
        """
        wanted = [str(c) for c in coids if c]
        if not wanted:
            return {}
        lookup = venue if venue is not None else self._venue
        if lookup is None:
            logger.warning(
                "条件单 pending 子腿去重：无查询源（venue_lookup 未注入），本轮不去重 (BS-V18)"
            )
            return {}
        finder = getattr(lookup, "find_legs_by_coids", None)
        if not callable(finder):
            finder = getattr(lookup, "find_active_by_coids", None)
            if not callable(finder):
                logger.warning(
                    "条件单 pending 子腿去重：查询源既无 find_legs_by_coids 也无 "
                    "find_active_by_coids，本轮不去重 (BS-V18)"
                )
                return {}
        try:
            hits = finder(wanted) or {}
        except Exception:
            # 查询炸了**不得**折叠成「无在途」——那会让去重静默失效、护栏消失无人知
            # （与 common/unknown.py 三态收敛方向相反）。上抛由 `_restore_serialized`
            # 的行级兜底转 ORPHAN（fail-visible）；代价＝这一行本轮不做在途去重，
            # 但比静默假绿诚实。
            logger.error("条件单 pending 子腿在途去重查询异常（上抛转 ORPHAN）", exc_info=True)
            raise
        wanted_set = set(wanted)
        return {str(k): v for k, v in hits.items() if str(k) in wanted_set}

    def _activate_pending_if_needed(
        self,
        row: dict[str, Any],
        cache: Any,
        *,
        entry_venue_status: str | None = None,
        venue: VenueLookup | None = None,
    ) -> str | None:
        """按账本 pending_legs 回注 OTO 子腿; ``entry_venue_status`` 为柜台权威状态
        （MS-S0-01，2026-09-14 钱侧批 5：重启后 Cache 已空，柜台 FILLED 证据不再
        依赖 Cache 判定入场成交状态）。

        **返回 None = 已按既有语义处理完**；**返回非空字符串 = 本行需人工处理/未确认
        收敛的原因**（BS-V18：子腿终止未成交、或存在**不可重建且未提交**的 OTO 子腿、
        或收敛写盘失败 —— 前两者已落 ORPHAN 且保留 pending）。调用方据此计 ``orphan``
        而非 ``venue_hit`` 并把原因写进汇总 —— 否则行已被标 ORPHAN、汇总却仍宣称闭合
        （假绿）。
        """
        # P0/P1（独立盲审 2026-10-02）：**已撤/终态行不得被重新激活回注子腿** —— 审计实测
        # restore 链会经本函数回注桥并**真出腿**（重建退出单），且汇总仍报 venue_hit/closed
        # （假闭合）。此处按 BS-V18 同口径返回**原因串**（调用方据此计 orphan 并写进汇总），
        # 保持原状态、保留 pending 证据，不回注、不出腿。
        _row_status = str(row.get("ledger_status") or row.get("status") or "")
        if _row_status == STATUS_TERMINAL or row.get("cancel_sent"):
            logger.error(
                "条件单 %s: 行已撤/终态（status=%s cancel_sent=%s），拒绝重新激活子腿",
                row.get("id") or row.get("cond_id"),
                _row_status,
                bool(row.get("cancel_sent")),
            )
            return "已撤/终态行不得重新激活子腿（BS-X18 终态复活批）"
        pending = row.get("pending_legs") or []
        if not pending:
            return None
        coids = [str(c) for c in (row.get("leg_coids") or []) if c]
        entry_filled = False
        for coid in coids:
            order = _cache_order(cache, str(coid))
            if order is not None and getattr(order, "is_closed", False):
                status = getattr(order, "status", None)
                name = getattr(status, "name", str(status))
                if str(name).upper() == "FILLED":
                    entry_filled = True
        if entry_venue_status is not None and str(entry_venue_status).upper() == "FILLED":
            # 柜台对账是入场成交状态的权威（重启后内存 Cache 空、无 Redis 持久化）。
            entry_filled = True
        elif entry_venue_status is None and (
            str(row.get("runtime_status") or "") == _RUNTIME_ENTRY_FILLED
        ):
            # BS-W01 追加（独立盲审 20260929 实证「第三态」）: 账本 ``ENTRY_FILLED``
            # 标记是「激活 pending 子腿」的证据（桥在提交子腿前落它，见 BS-S08）。
            # O7（20260929 24h 审计更正）：缩量激活路径下入场是**部分**成交后终态，
            # 标记**不再蕴含「完全成交」** —— 实际持仓量证据在 ``entry_filled_qty``
            # （随标记同笔落盘），重建子腿时按其缩量。入场行随 FILLED/CANCELED 终态
            # 被删 + Cache 空时，若这里不认标记，pending 子腿只进内存 pending、
            # **永不提交**（venue_hit 分支下也不落 ORPHAN）⇒ 退出保护静默缺失。
            # 只在柜台状态**未知**时采信该标记；柜台明确给出非 FILLED 时不覆盖（保守）。
            entry_filled = True
        hook = None
        if self._bridge is not None and hasattr(self._bridge, "reinject_pending_children"):
            candidate = self._bridge.reinject_pending_children
            if callable(candidate) and not type(candidate).__module__.startswith("unittest.mock"):
                hook = candidate
        if hook is None:
            if entry_filled:
                logger.info(
                    "条件单 %s: 入场已成交，pending_legs=%d 规格留在账本待桥激活",
                    row.get("id"),
                    len(pending),
                )
            else:
                logger.info(
                    "条件单 %s: 入场未成交或未知，丢弃 pending_legs=%d（规格留在账本审计）",
                    row.get("id"),
                    len(pending),
                )
            return None
        from my_trader_pkg.conditional.nt_conditional_factory import nt_order_from_spec
        from my_trader_pkg.conditional.nt_conditional_factory import shrink_order_to_filled_quantity
        from nautilus_trader.model import ContingencyType
        from nautilus_trader.model import ClientOrderId

        entry_coid = coids[0] if coids else ""
        if not entry_coid:
            logger.warning(
                "条件单 %s: pending_legs 无入场 coid，禁止回注以免裸挂",
                row.get("id"),
            )
            return None
        # O7（20260929 24h 审计）: 账本 ``entry_filled_qty``（缩量激活时随
        # ENTRY_FILLED 标记同笔落盘）= 入场**部分**成交后终态的实际持仓量证据。
        # 存在且 >0 ⇒ pending 子腿按其缩量重建；缺失 ⇒ 按**原 spec 数量**重建 ——
        # 多数是完全成交历史路径（语义正确），但**含一批不可区分的存量行**：修复
        # 57b6fe240 之前（10421f8be 引入缩量当日起）落账的缩量行没有该字段，对
        # 它们按原量重建即原缺陷形态（见审计报告 §残余窗口，运维须核对活账本）。
        shrink_qty: int | None = None
        raw_filled_qty = row.get("entry_filled_qty")
        try:
            if raw_filled_qty is not None and int(raw_filled_qty) > 0:
                shrink_qty = int(raw_filled_qty)
        except (TypeError, ValueError):
            shrink_qty = None
        if shrink_qty is not None:
            logger.warning(
                "条件单 %s: 入场部分成交后终态（entry_filled_qty=%d）—— pending 子腿"
                "按实际持仓量缩量重建，不得按原始 spec 数量整单重提（防超额退出单）",
                row.get("id"),
                shrink_qty,
            )
        # BS-V18（独立复核 20260929 残留清偿）: **重建前的在途去重** —— pending 子腿若
        # 已有「柜台已确认」的本地证据（升级前的存量稳态行：`ENTRY_FILLED` + pending 非空
        # 但子腿其实已提交；或上次「已提交」回写失败的行），不得再次回注提交（同 coid 二次
        # 退出单）。证据分级见 `_pending_leg_venue_verdict`：**只认柜台已确认状态**
        # （SUBMITTED/ACCEPTED/PART_FILLED/FILLED）—— 发送前写的 `SUBMITTING` 行不算
        # 「已到柜台」（独立盲审实证：行在发送前落库），此类弱证据维持既有回注语义并留痕。
        # 已终止未成交（CANCELED/REJECTED/EXPIRED）不重提交，但**必须 fail-visible**：
        # 其退出保护已失效，静默落 LIVE 等于把裸奔仓位藏起来。
        # 说明：查询源是本地 `BrokerOrderRepo` 视图（`BrokerOrderVenueLookup`），**不是**
        # 柜台实时真相 —— 条件单恢复早于 `_connect` 里的柜台对账（见 run_hft_engine 时序），
        # 故此处判据名实为「本地在途视图去重」，柜台真相以恢复对账为准。
        pending_coids = [
            c
            for c in (
                _item_coid(item)
                for item in pending
                if isinstance(item, dict)
                and str(item.get("role") or "") in ("take_profit", "stop_loss")
                and isinstance(item.get("spec"), dict)
            )
            if c
        ]
        at_venue = self._pending_legs_at_venue(pending_coids, venue)
        sibling_ids = [
            c for c in (_item_coid(item) for item in pending if isinstance(item, dict)) if c
        ]
        orders: list[Any] = []
        promoted: list[str] = []
        protection_lost: list[tuple[str, str]] = []
        # BS-V18（盲审二轮 blocker）: OTO 角色但**既未 promote 也未重建**的项必须被追踪 ——
        # 否则「另一条腿被 promote」会把整表 pending 清掉，该腿既不重提交也不落 ORPHAN、
        # 也不进 leg_coids（已成交仓位永久无保护且汇总闭合）。追踪到的项一律保留在
        # pending 并落 ORPHAN 点名（fail-visible）。
        unresolved: list[dict[str, Any]] = []
        # BS-V23: 「已尝试提交但柜台无已确认证据」的项（行内有 child_submit_attempts 标记）。
        # 与 unresolved 分开记账：它**不是**规格问题，而是**可能已在柜台**——
        # `reduce_only` 在本路径零兜底，盲目重提交＝重复退出单，故一律 ORPHAN 点名人工核对。
        uncertain: list[dict[str, Any]] = []
        attempts_map = row.get("child_submit_attempts") or {}
        for item in pending:
            if not isinstance(item, dict):
                continue
            # CD-01（2026-09-15 审计）: 只回注 BRACKET OTO 子腿角色 —— time_at 角色
            # 是 TIME_AT 触发规格（无 client_order_id、语义不是腿），重建为 OUO 子腿
            # 会在 entry 成交后被桥自动激活提交（双倍下单）。存量行兜底：无 role 的
            # 未知项同样跳过（fail-closed，防未知角色误挂单）。
            role = str(item.get("role") or "")
            if role not in ("take_profit", "stop_loss"):
                logger.info(
                    "条件单 %s: pending_legs 角色 %r 非 OTO 子腿，跳过回注（不重建挂单）",
                    row.get("id"),
                    role or "<无 role>",
                )
                continue
            spec = item.get("spec")
            if not isinstance(spec, dict):
                unresolved.append(item)
                continue
            cid = str(item.get("client_order_id") or spec.get("client_order_id") or "")
            rec = at_venue.get(cid) if cid else None
            verdict = _pending_leg_venue_verdict(rec)
            attempted = bool(attempts_map.get(cid)) if isinstance(attempts_map, dict) else False
            if attempted and verdict in ("absent", "weak"):
                # BS-V23（残留清偿）: 该腿**已尝试提交**（发送前落过尝试标记），而柜台侧
                # 没有「已确认」证据（行被终态回报物理删除 / 回报未到）⇒ 它**可能已在
                # 柜台**。本路径 `reduce_only` 零兜底（桥不传 position_id ⇒ NT reduce_only
                # 闸不可达；XTA `order_stock` 无开平/仅平仓参数），盲目重建重提交会产生
                # **重复退出单** ⇒ 不重提交、保留 pending、落 ORPHAN 点名人工核对。
                uncertain.append(item)
                logger.error(
                    "条件单 %s: pending 子腿 %s 已有提交尝试标记但柜台无已确认证据"
                    "（verdict=%s）—— 可能已在柜台，不重提交，落 ORPHAN 待人工核对柜台 (BS-V23)",
                    row.get("id"),
                    cid,
                    verdict,
                )
                continue
            if verdict == "acked":
                promoted.append(cid)
                logger.warning(
                    "条件单 %s: pending 子腿 %s 本地已见柜台确认（status=%s），按已提交处理，不重提交",
                    row.get("id"),
                    cid,
                    str((rec or {}).get("status") or ""),
                )
                continue
            if verdict == "closed":
                promoted.append(cid)
                protection_lost.append((cid, str((rec or {}).get("status") or "")))
                logger.error(
                    "条件单 %s: pending 子腿 %s 已终止未成交（status=%s）—— 退出保护可能缺失，"
                    "不重提交但必须人工核仓 (BS-V18)",
                    row.get("id"),
                    cid,
                    str((rec or {}).get("status") or ""),
                )
                continue
            if verdict == "weak":
                logger.warning(
                    "条件单 %s: pending 子腿 %s 仅有发送前 SUBMITTING 行（柜台未确认），"
                    "证据不足以去重 —— 维持既有回注语义 (BS-V18)",
                    row.get("id"),
                    cid,
                )
            linked: list[ClientOrderId | str] = [
                ClientOrderId(s) for s in sibling_ids if s and s != cid
            ]
            if not linked:
                linked = [ClientOrderId(entry_coid)]
            try:
                rebuilt = nt_order_from_spec(
                    spec,
                    contingency_type=ContingencyType.OUO,
                    linked_order_ids=linked or None,
                    parent_order_id=ClientOrderId(entry_coid),
                    reduce_only=True,
                )
                if shrink_qty is not None:
                    # O7（20260929 24h 审计）: 入场部分成交后终态的缩量激活 ——
                    # 退出量不得超过账本 ``entry_filled_qty``，也不得放大 O6 允许的
                    # 原始小腿；桥与恢复共用同一数量上界。
                    rebuilt = shrink_order_to_filled_quantity(rebuilt, shrink_qty)
            except Exception as e:
                logger.warning(
                    "条件单 %s: pending 规格无法重建订单: %s",
                    row.get("id"),
                    e,
                )
                unresolved.append(item)
                continue
            if rebuilt.parent_order_id is None:
                logger.warning(
                    "条件单 %s: pending 重建后无 parent，丢弃以免裸挂",
                    row.get("id"),
                )
                unresolved.append(item)
                continue
            orders.append(rebuilt)
        if not orders:
            if promoted or unresolved or uncertain:
                # BS-V18: 全部 OTO 子腿都已有柜台已确认证据 → 不触发桥回注，只收敛账本。
                # BS-V23: uncertain（已尝试提交但无柜台证据）同样必须 fail-visible。
                return self._settle_promoted_legs(
                    str(row.get("id") or ""),
                    coids,
                    promoted,
                    protection_lost,
                    at_venue,
                    unresolved,
                    uncertain=uncertain,
                )
            logger.info(
                "条件单 %s: pending_legs=%d 无可用规格，保留账本行",
                row.get("id"),
                len(pending),
            )
            return None
        remaining = (
            hook(entry_coid, orders, cache=cache, entry_filled=True)
            if entry_filled
            else hook(entry_coid, orders, cache=cache)
        )
        if remaining == 0 and entry_filled:
            new_coids = list(coids)
            for item in pending:
                if not isinstance(item, dict):
                    continue
                pending_coid = _item_coid(item)
                if pending_coid and pending_coid not in new_coids:
                    new_coids.append(pending_coid)
            if protection_lost or unresolved or uncertain:
                # 缺腿已补交，但另有子腿已终止未成交 / 规格不可重建 / 已尝试提交但无柜台证据
                # → 不得静默落 LIVE。
                return self._settle_promoted_legs(
                    str(row.get("id") or ""),
                    new_coids,
                    promoted,
                    protection_lost,
                    at_venue,
                    unresolved,
                    uncertain=uncertain,
                )
            # BS-V23（盲审 P3）: 同一次恢复轮里，本成功写**不得**把刚落的 ORPHAN 擦回 LIVE
            # —— 否则「子腿已提交但账本曾回写失败」的人工可见标志只在进程内 health 上
            # 停留（重启即失），账本面被抹平。
            # A-1（独立审计 2026-10-01，#6741 残留 P2）：判据必须 **fresh read**，不能用
            # 调用方传进来的 `row` 快照 —— `row` 是在 hook（attempt/confirm 回调）**之前**
            # 读的（5 个调用点里只有 :793 传 fresh，其余传各自循环里的 row），本轮内由回调
            # 新落的 ORPHAN 在快照里看不见 ⇒ 仍会被写成 LIVE，恰好是上面注释要防的事，
            # 且汇总随之计 venue_hit = 假闭合。同文件 _settle_promoted_legs 的 kept_orphan
            # 已是 fresh read（load_by_id）—— 两处同语义必须同形态。
            # fresh 取不到（行已消失）时回落快照，把行为差异压到最小。
            _cur_row = self.ledger.load_by_id(str(row.get("id") or "")) or row
            _cur_status = str(_cur_row.get("ledger_status") or _cur_row.get("status") or "")
            stuck_orphan = _cur_status == STATUS_ORPHAN
            # BS-X18 B1（同族 P1 `[uncovered-live]`）：外呼窗口内并发落下的**终态/已撤**
            # 也不得被收敛写覆盖成 LIVE；按 ORPHAN 同形返回原因串 ⇒ 调用方计 orphan（fail-visible）。
            stuck_terminal = _cur_status == STATUS_TERMINAL or bool(_cur_row.get("cancel_sent"))
            written = self._rewrite(
                str(row.get("id") or ""),
                ledger_status=_preserve_settled_status(
                    _cur_status,
                    _cur_row.get("cancel_sent"),
                    STATUS_ORPHAN if stuck_orphan else STATUS_LIVE,
                ),
                extra={"leg_coids": new_coids, "pending_legs": []},
            )
            if not written:
                logger.error(
                    "条件单 %s: 子腿激活后账本未落盘（_rewrite 返回 False）—— 账本仍留 "
                    "pending_legs，下次恢复会重试；不得视为已收敛 (BS-V18)",
                    row.get("id"),
                )
                return "子腿激活后账本未落盘（_rewrite 返回 False），下次恢复重试 (BS-V18)"
            if stuck_orphan:
                # 行仍是 ORPHAN（此前有子腿已提交但账本回写失败）⇒ 汇总必须计 orphan，
                # 否则「行 ORPHAN + summary 计 venue_hit」= 假闭合（S5 纪律）。
                logger.error(
                    "条件单 %s: 子腿已重建提交，但该行仍为 ORPHAN（此前子腿已提交而账本曾回写"
                    "失败）—— 保持人工可见，需核对柜台 (BS-V23)",
                    row.get("id"),
                )
                return "行仍为 ORPHAN（子腿曾提交但账本回写失败），需人工核对柜台 (BS-V23)"
            if stuck_terminal:
                logger.error(
                    "条件单 %s: 子腿已重建提交，但该行在外呼窗口内已终态/已撤"
                    "（status=%s cancel_sent=%s）—— 保留终态并计 orphan，待人工核对 (BS-X18 B1)",
                    row.get("id"),
                    _cur_status,
                    bool(_cur_row.get("cancel_sent")),
                )
                return "行在外呼窗口内已终态/已撤：保留终态并计 orphan（BS-X18 B1）"
            logger.info(
                "条件单 %s: 入场已成交，pending_legs 已按账本规格经桥激活",
                row.get("id"),
            )
            return None
        logger.info(
            "条件单 %s: pending_legs 已回注桥 remaining=%s entry_filled=%s",
            row.get("id"),
            remaining,
            entry_filled,
        )
        return None

    def _settle_promoted_legs(
        self,
        cond_id: str,
        base_coids: Sequence[str],
        promoted: Sequence[str],
        protection_lost: Sequence[tuple[str, str]],
        at_venue: dict[str, Any],
        unresolved: Sequence[dict[str, Any]] | None = None,
        *,
        uncertain: Sequence[dict[str, Any]] | None = None,
    ) -> str | None:
        """BS-V18: 收敛「子腿已有柜台已确认证据」的账本落态（不触发桥回注）.

        分流（独立盲审要求的状态分级，防静默丢保护）：
        - 存在**不可重建/未提交**的 OTO 子腿（``unresolved``）→ ``ORPHAN`` 且**保留**
          这些项在 ``pending_legs``（点名 coid），不得整表清空（盲审二轮 blocker：
          否则该腿既不重提交也不可见 = 已成交仓位永久无保护且汇总闭合）；
        - 存在**已尝试提交但柜台无确认证据**的 OTO 子腿（``uncertain``，BS-V23）→
          ``ORPHAN`` 且保留（该腿可能已在柜台，重提交即重复退出单）；
        - 有子腿**已终止未成交**且无任一条已成交 → ``ORPHAN`` + 点名 coid/状态；
        - 全部子腿 ``FILLED``（退出已执行完） → 吸收 ``TERMINAL``（bracket 正常收尾：
          TP 成交 → 兄弟 SL 被 OUO 撤销，属正常闭合，不报人工）；
        - 其余（活态，或活态 + 已成交混合） → ``LIVE`` + 稳态标记 ``CHILDREN_SUBMITTED``。

        ``_rewrite`` 返回 False 时**诚实告警且不改账本**（行仍留 pending，下次恢复重试）——
        与同文件 BS-V05 同口径，禁「未落盘却宣称已收敛」。

        返回 **非空字符串 = 需人工/未确认收敛的原因**（ORPHAN 或写盘失败），供调用方计 orphan。
        """
        new_coids = list(base_coids)
        for c in promoted:
            if c not in new_coids:
                new_coids.append(c)
        unresolved = list(unresolved or [])
        uncertain = list(uncertain or [])
        has_filled = any(
            str((at_venue.get(c) or {}).get("status") or "").upper() == "FILLED" for c in promoted
        )
        all_terminal = bool(promoted) and all(
            str((at_venue.get(c) or {}).get("status") or "").upper() in _TERMINAL_BROKER_STATUSES
            for c in promoted
        )
        if unresolved or uncertain or (protection_lost and not has_filled):
            # BS-V18: 不可重建/未提交的 OTO 子腿必须留痕并保留在 pending（盲审二轮 blocker）；
            # 「已终止未成交」仅在**无任一条已成交**时才算保护缺失（TP 成交 + 兄弟 SL 被
            # OUO 撤销 = bracket 正常收尾，不该报人工）。
            # BS-V23: ``uncertain``（已尝试提交但柜台无确认证据）同样 ORPHAN 并保留 pending ——
            # 它可能已在柜台，重提交即重复退出单。
            pend_keep = [
                item
                for item in (unresolved + uncertain)
                if isinstance(item, dict) and item.get("role") in ("take_profit", "stop_loss")
            ]
            parts: list[str] = []
            if unresolved:
                keep_ids = [_item_coid(item) or "<无 coid>" for item in unresolved]
                parts.append("规格不可重建/未提交的子腿：" + "、".join(keep_ids))
            if uncertain:
                uncertain_ids = [_item_coid(item) or "<无 coid>" for item in uncertain]
                parts.append(
                    "已尝试提交但柜台无确认证据（可能已在柜台）：" + "、".join(uncertain_ids)
                )
            if protection_lost and not has_filled:
                parts.append(
                    "已在本地记录中终止且未成交："
                    + "、".join(f"{c}({s or '未知'})" for c, s in protection_lost)
                )
            detail = "；".join(parts)
            # BS-X18 B1（同族，2026-10-03）：本 ORPHAN 写**不得**把外呼窗口内并发落下的
            # 终态/已撤行降级（确定性钉已复现 TERMINAL→ORPHAN）。终态/已撤原样保留，只补证据。
            _bs18_c0 = self.ledger.load_by_id(cond_id)
            _bs18_s0 = str(
                (_bs18_c0 or {}).get("ledger_status") or (_bs18_c0 or {}).get("status") or ""
            )
            _bs18_status0 = _preserve_settled_status(
                _bs18_s0, (_bs18_c0 or {}).get("cancel_sent"), STATUS_ORPHAN
            )
            written = self._rewrite(
                cond_id,
                ledger_status=_bs18_status0,
                extra={
                    "leg_coids": new_coids,
                    "pending_legs": pend_keep,
                    "error_message": (
                        f"退出保护可能缺失（{detail}）—— 不自动重提交，需人工核仓 (BS-V18/BS-V23)"
                    ),
                },
            )
            if not written:
                logger.error(
                    "条件单 %s: ORPHAN 落盘失败（_rewrite 返回 False）—— 账本保持原状，"
                    "下次恢复重试 (BS-V18)",
                    cond_id,
                )
                return "子腿保护待人工核仓且 ORPHAN 落盘失败，下次恢复重试 (BS-V18)"
            logger.error(
                "条件单 %s: %s —— 落 ORPHAN 待人工核仓 (BS-V18)",
                cond_id,
                detail,
            )
            return f"子腿退出保护可能缺失（{detail}）需人工核仓 (BS-V18)"
        if all_terminal:
            # 退出腿全落终态（含正常收尾 TP 成交 + 兄弟 SL 被 OUO 撤销）→ 吸收 TERMINAL
            # （与既有「腿全部终态吸收 TERMINAL」同语义）
            # BS-X18 B1（同族，2026-10-03）：已 ORPHAN（"需人工核对"的可见标志）的行
            # **不得**被本写擦成 TERMINAL —— 与 v8 回退写、回调写同口径。
            _bs18_c1 = self.ledger.load_by_id(cond_id)
            _bs18_s1 = str(
                (_bs18_c1 or {}).get("ledger_status") or (_bs18_c1 or {}).get("status") or ""
            )
            # 注意（严格等价）：本写点改造前**只看 ORPHAN**、不看 `cancel_sent` ⇒ 这里显式传 False，
            # 保证与改造前逐格等价（"是否把 cancel_sent 纳入本写点"是另一个议题，不在本次重构内）。
            _bs18_status1 = _preserve_settled_status(
                _bs18_s1, False, STATUS_TERMINAL, keep_orphan=True
            )
            written = self._rewrite(
                cond_id,
                ledger_status=_bs18_status1,
                extra={"leg_coids": new_coids, "pending_legs": []},
            )
            kept_orphan = _bs18_status1 == STATUS_ORPHAN
        else:
            # BS-V23（盲审 P3）: 已 ORPHAN 的行保持 ORPHAN（人工可见标志不被本事后写擦除）。
            _cur = self.ledger.load_by_id(cond_id)
            kept_orphan = (
                str((_cur or {}).get("ledger_status") or (_cur or {}).get("status") or "")
                == STATUS_ORPHAN
            )
            # BS-X18 B1（同族）：终态/已撤 ⇒ 原样保留（不写 LIVE，也不降成 ORPHAN）。
            # F3（独立盲审 2026-10-03）：与上面 `kept_orphan` 共用**同一次** fresh read
            # —— 原先两次独立读存在窗口（读1=ORPHAN、读2=终态 时旧写 ORPHAN、新写终态）。
            _bs18_c2 = _cur
            _bs18_s2 = str(
                (_bs18_c2 or {}).get("ledger_status") or (_bs18_c2 or {}).get("status") or ""
            )
            _bs18_status2 = _preserve_settled_status(
                _bs18_s2,
                (_bs18_c2 or {}).get("cancel_sent"),
                STATUS_ORPHAN if kept_orphan else STATUS_LIVE,
            )
            written = self._rewrite(
                cond_id,
                ledger_status=_bs18_status2,
                extra={
                    "leg_coids": new_coids,
                    "pending_legs": [],
                    "runtime_status": _RUNTIME_CHILDREN_SUBMITTED,
                },
            )
        if not written:
            logger.error(
                "条件单 %s: 子腿在途收敛未落盘（_rewrite 返回 False）—— 账本仍留 pending_legs，"
                "下次恢复重试；不得视为已收敛 (BS-V18)",
                cond_id,
            )
            return "子腿在途收敛未落盘（_rewrite 返回 False），下次恢复重试 (BS-V18)"
        if kept_orphan:
            logger.error(
                "条件单 %s: pending 子腿已有柜台确认证据，但该行仍为 ORPHAN（此前子腿已提交而"
                "账本曾回写失败）—— 保持人工可见，需核对柜台 (BS-V23)",
                cond_id,
            )
            return "行仍为 ORPHAN（子腿曾提交但账本回写失败），需人工核对柜台 (BS-V23)"
        logger.warning(
            "条件单 %s: pending 子腿 %d 条已有柜台确认证据，按「已提交」落账本（不重提交）",
            cond_id,
            len(promoted),
        )
        return None

    def submit_triggered_plain(self, spec: dict[str, Any]) -> str:
        """TIME_AT / trailing 触发后只出 NT 普通单（经桥 submit_order / Gate 0）."""
        from my_trader_pkg.conditional.nt_conditional_factory import nt_order_from_spec

        order = nt_order_from_spec(spec)
        if self._submit_plain is not None:
            self._submit_plain(order)
        elif self._bridge is not None and hasattr(self._bridge, "submit_leg"):
            self._bridge.submit_leg(order)
        else:
            raise RuntimeError("无普通单提交通路")
        return str(order.client_order_id)


def attach_test_service(
    dispatcher: Any,
    *,
    nt_manager: Any | None = None,
    trigger_manager: Any | None = None,
    ledger: Any | None = None,
    enabled: bool = True,
) -> ConditionalService:
    """测试辅助：给 dispatcher 挂一份 Service（MemoryLedger 默认）."""
    svc = ConditionalService(
        ledger=ledger if ledger is not None else MemoryLedger(),
        nt_manager=nt_manager,
        trigger_manager=trigger_manager,
        enabled=enabled,
    )
    dispatcher.conditional_service = svc
    return svc
