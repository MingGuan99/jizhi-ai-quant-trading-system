"""NT 1.231 对账产物审计防御（上游 issue #4739 缺口，2026-09-05 立项）。

背景（1.231 ``live/execution_engine.py`` 源码实证）：
``LiveExecEngineConfig(generate_missing_orders=False)`` 只门控 **position 对账**
路径（4 处 ``not self.generate_missing_orders`` 分支）；**订单/成交对账路径不受
flag 约束**——``_reconcile_order_report`` 遇 venue 报来的、cache 中不存在的
``OrderStatusReport`` 时，无论 flag 如何都会走
``_generate_order(report, is_external=True)`` 合成 ``strategy_id=EXTERNAL``、
``tags=["VENUE"]`` 的订单进 cache，随后 fill-mismatch 分支用
``create_inferred_order_filled_event`` 补推断成交。即冷缓存启动对账 + 净敞口
非零时，引擎会「伪造」策略从未提交的 FILLED 订单（上游 issue #4739，修复仅在
2.0.0rc4：``handle_external_order`` 尊重 flag）。

本模块 **不改引擎行为**，只做侦测与告警（真金系统：宁可告警不可失明）：

- :func:`audit_cache_orders`：cache 扫描审计（EOD / 手动 / 启动后兜底层）
- :func:`audit_order_event`：单事件审计（msgbus ``events.order.*`` 实时层）
- :func:`make_recon_artifact_audit_handler`：msgbus handler 工厂（实时层装配件）
- :class:`ReconciliationAuditActor`：NT Actor 薄接线（on_start 订阅、on_stop 退订）

紧急止血闸（改行为，默认关）：``MT_NT_FILTER_UNCLAIMED_EXTERNAL=1`` 时
``build_live_exec_engine_config()`` 附加 ``filter_unclaimed_external_orders=True``
——引擎将丢弃未声明的 EXTERNAL 订单（不进 cache）。代价：重启后 NT 侧对隔夜
真实订单「失明」（自研账本仍完整），见 engine_assembly 注记。

判定口径：订单 ``strategy_id == "EXTERNAL"`` 即对账合成产物；状态 FILLED 为
HIGH（#4739 伪造形态：合成单 + 推断成交污染 cache 状态权威），其余状态 INFO。
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger("hx.reconciliation_audit")

EXTERNAL_STRATEGY_ID = "EXTERNAL"

SEVERITY_HIGH = "high"
SEVERITY_INFO = "info"

REASON_SYNTHETIC_FILLED = (
    "synthetic_external_order_filled: #4739 形态 —— 对账合成的 EXTERNAL FILLED "
    "订单 + 推断成交写进 cache（generate_missing_orders=False 不约束此路径）"
)
REASON_SYNTHETIC_ORDER = "synthetic_external_order: 对账合成的 EXTERNAL 订单（非 FILLED）"


@dataclass(frozen=True)
class ReconArtifactFinding:
    """单条对账合成产物 finding。"""

    client_order_id: str
    severity: str
    reason: str
    venue_order_id: str | None = None
    instrument_id: str | None = None
    order_status: str | None = None
    tags: tuple[str, ...] = ()

    def log_line(self) -> str:
        return (
            f"[RECON-ARTIFACT:{self.severity}] {self.client_order_id} "
            f"(venue={self.venue_order_id} instrument={self.instrument_id} "
            f"status={self.order_status} tags={list(self.tags)}) {self.reason}"
        )


def _order_strategy_id(order: Any) -> str:
    sid = getattr(order, "strategy_id", None)
    return str(getattr(sid, "value", sid) or "")


def _order_status_str(order: Any) -> str | None:
    status = getattr(order, "status", None)
    if status is None:
        return None
    # OrderStatus 枚举转 str 形如 "OrderStatus.FILLED"，取末段纯值
    text = str(getattr(status, "name", status))
    return text.rsplit(".", 1)[-1]


def _order_tags(order: Any) -> tuple[str, ...]:
    tags = getattr(order, "tags", None) or ()
    return tuple(str(t) for t in tags)


def _is_finding_order(order: Any) -> bool:
    return _order_strategy_id(order) == EXTERNAL_STRATEGY_ID


def audit_cache_orders(orders: Iterable[Any]) -> list[ReconArtifactFinding]:
    """扫描订单集合，返回全部对账合成产物 finding（duck-typed，可离线测试）。"""
    findings: list[ReconArtifactFinding] = []
    for order in orders:
        if not _is_finding_order(order):
            continue
        status = _order_status_str(order)
        coid = getattr(order, "client_order_id", None)
        void = getattr(order, "venue_order_id", None)
        iid = getattr(order, "instrument_id", None)
        findings.append(
            ReconArtifactFinding(
                client_order_id=str(getattr(coid, "value", coid) or ""),
                severity=SEVERITY_HIGH if status == "FILLED" else SEVERITY_INFO,
                reason=REASON_SYNTHETIC_FILLED if status == "FILLED" else REASON_SYNTHETIC_ORDER,
                venue_order_id=str(getattr(void, "value", void)) if void is not None else None,
                instrument_id=str(getattr(iid, "value", iid)) if iid is not None else None,
                order_status=status,
                tags=_order_tags(order),
            )
        )
    return findings


def audit_order_event(
    event: Any, order_lookup: Callable[[Any], Any | None]
) -> ReconArtifactFinding | None:
    """实时层单事件审计：事件对应订单若为 EXTERNAL 合成单则返回 finding。

    仅对成交类事件报警（hasattr ``trade_id``，即 OrderFilled）——合成单进 cache
    的危害形态是「FILLED + 推断成交」；其余 EXTERNAL 事件留给 cache 扫描层。
    """
    if not hasattr(event, "trade_id"):
        return None
    coid = getattr(event, "client_order_id", None)
    order = order_lookup(coid)
    if order is None or not _is_finding_order(order):
        return None
    return ReconArtifactFinding(
        client_order_id=str(getattr(coid, "value", coid) or ""),
        severity=SEVERITY_HIGH,
        reason=REASON_SYNTHETIC_FILLED,
        venue_order_id=str(getattr(order, "venue_order_id", None) or ""),
        order_status=_order_status_str(order),
        tags=_order_tags(order),
    )


def make_recon_artifact_audit_handler(
    order_lookup: Callable[[Any], Any | None],
    alert: Callable[[str], None] | None = None,
) -> Callable[[Any], None]:
    """构造 msgbus ``events.order.*`` handler：EXTERNAL 合成单成交即告警。

    handler 内部捕获一切异常（审计层绝不反噬引擎事件循环）。
    """
    sink = alert or (lambda line: logger.error(line))

    def handler(event: Any) -> None:
        try:
            finding = audit_order_event(event, order_lookup)
            if finding is not None:
                sink(finding.log_line())
        except Exception:  # pragma: no cover - 防御层自身故障不外溢
            logger.exception("reconciliation artifact audit handler 内部异常（已吞，不影响引擎）")

    return handler


_NT_ACTOR_BASE: type = object
_NAUTILUS_OK = False
try:  # 延迟导入, NAUTILUS 缺失环境(纯单测)回落 object 基类 (HeldPositionSubscriber 同款)
    from nautilus_trader.common import DataActor as _NTActorBase

    _NT_ACTOR_BASE = _NTActorBase
    _NAUTILUS_OK = True
except ImportError:
    logger.debug("nautilus_trader 不可用, ReconciliationAuditActor 回落 object 基类 (纯单测形态)")


class ReconciliationAuditActor(_NT_ACTOR_BASE):
    """NT Actor 接线：订阅 ``events.order.*`` 接实时审计 handler。

    挂载走 ``trader.add_actor`` → NT Cython 侧立即读 ``is_running`` 等**基类属性**,
    纯 duck-typed 对象必 AttributeError 撕掉引擎启动 (09-06 e2e 71 红实证: 单测
    纯 Python 实例化绿, 真 NT 挂载全红)。故 NT 可用时**必须**继承
    ``nautilus_trader.common.actor.Actor`` (HeldPositionSubscriber/nav_actor 同款
    条件基类); 仅 NAUTILUS 不可用的纯单测环境回落 object —— msgbus 访问仍全
    ``getattr`` 防御, 订阅失败不拦引擎启动。
    """

    def __new__(cls, *args: Any, **kwargs: Any) -> Any:
        """rc7 pyo3 DataActor.__new__ 不接受自定义关键字参数.

        子类构造关键字（如 order_lookup）在 type.__call__ 阶段先到基类
        tp_new，直接 TypeError；这里只吞掉关键字交给 __init__ 处理，保持
        「独立实例化可注入 lookup」的公开契约。生产 run_hft_engine 的
        无参构造路径不变。同型先例见 execution/algo_nt.py。
        """
        return super().__new__(cls)

    def __init__(self, order_lookup: Callable[[Any], Any | None] | None = None) -> None:
        if _NAUTILUS_OK:
            super().__init__()
        self._order_lookup = order_lookup
        self._business_events: Any = None
        self._handler = make_recon_artifact_audit_handler(
            order_lookup=self._resolve_order,
        )

    # -- Actor 生命周期钩子（由 NT Actor 基类调用；独立实例化时直接调用即可） --

    def set_business_events(self, delivery: Any) -> None:
        self._business_events = delivery

    def on_start(self) -> None:
        if self._business_events is None:
            logger.warning("ReconciliationAuditActor 未绑定业务交付入口，实时审计未挂（引擎继续）")
            return
        self._business_events.subscribe("reconciliation-audit", self._handler)

    def on_stop(self) -> None:
        if self._business_events is None:
            return
        self._business_events.unsubscribe("reconciliation-audit")

    # -- 内部 --

    def _resolve_order(self, client_order_id: Any) -> Any | None:
        """事件 → 订单解析：优先注入的 lookup，回退 cache 查找（同 Strategy 语义）。"""
        if self._order_lookup is not None:
            return self._order_lookup(client_order_id)
        cache = getattr(self, "cache", None)
        if cache is not None:
            try:
                return cache.order(client_order_id)
            except Exception:
                # cache 查找失败 (订单不在 cache / cache 未就绪) = 事件无法归属
                # → 审计层返回 None (该事件跳过), debug 留痕不吞无声。
                logger.debug("reconciliation_audit cache.order(%r) 失败, 事件跳过", client_order_id)
                return None
        return None


def run_and_report_cache_audit(
    cache: Any, alert: Callable[[str], None] | None = None
) -> list[ReconArtifactFinding]:
    """对整个 cache 跑一次扫描审计并逐条告警（EOD / 手动入口用）。"""
    sink = alert or (lambda line: logger.error(line))
    try:
        orders = cache.orders()
    except Exception:
        logger.exception("cache.orders() 失败，对账产物审计跳过本轮")
        return []
    findings = audit_cache_orders(orders)
    for f in findings:
        sink(f.log_line())
    if not findings:
        logger.info("对账产物审计：cache 无 EXTERNAL 合成订单（干净）")
    return findings
