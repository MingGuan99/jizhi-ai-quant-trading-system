"""
Trailing Stop / TIME_AT 条件单引擎

基于 NautilusTrader Actor 实现，通过订阅行情与订单事件，
在客户端侧管理条件单的生命周期.

Phase 7（NT 迁移，2026-08-21）：OCO / Bracket / simple-PRICE 机制已删除
（创建/状态机/持久化均已重锚 NT 侧 NTConditionalManager，见 nt_conditional_*.py），
本引擎仅保留 Trailing Stop 与 TIME_AT 时间条件单（NT 订单模型无时间触发对应）。

条件单类型
----------
- **Trailing Stop**：跟踪止损，随价格有利方向移动止损位
- **SimpleConditionalOrder (TIME_AT)**：时间条件单，到点后提交限价/市价单

架构
----
- ``ConditionalOrderManager`` 是 NautilusTrader Actor，订阅 ``data.quotes.*``
  和 ``events.order.*``，在每个 quote tick 中检查条件触发.
- 通过 ``HuaxinExecutionClient`` 提交/撤销订单.
- 状态变更通过 ``EventBridge`` 推送到 Web Monitor（``EVT_CONDITIONAL_UPDATE``）.

状态机
------
TrailingStop:
    ACTIVE → (price_reaches_activation) → TRAILING
    TRAILING → (price_favorable) → update_stop
    TRAILING → (price_hits_stop) → submit_stop → TRIGGERED
    TRIGGERED → (stop_fills) → COMPLETED
    Any → (user_cancel) → cancel_stop → CANCELED

SimpleConditionalOrder (TIME_AT):
    ACTIVE → (time_reached) → TRIGGERING → (submit_ok) → TRIGGERED
    TRIGGERED → (fills) → COMPLETED
    Any → (user_cancel) → CANCELED
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
from typing import Any, cast

from my_trader_pkg.adapters.common.metric_helper import (
    inc_conditional_events_total as _inc_conditional_events_total,
)

# A-08 修复：条件单指标统一到 MetricsRegistry（通过 metric_helper 委托）
# 旧代码直接使用 prometheus_client 导致指标不在 /metrics 端点输出
from my_trader_pkg.adapters.common.metric_helper import (
    inc_conditional_orders_total as _inc_conditional_orders_total,
)
from my_trader_pkg.adapters.common.metric_helper import (
    observe_conditional_trigger_latency as _observe_conditional_trigger_latency,
)
from my_trader_pkg.adapters.common.metric_helper import (
    set_active_conditional_orders as _set_active_conditional_orders,
)
from my_trader_pkg.common.clock import clock

from .conditional_shared import NAUTILUS_AVAILABLE

# 2026-08-14 恢复 (#3296 误删): conditional_order_modify_spec 经 _orders_module()
# 动态属性访问 co._is_positive_finite_number / co._is_positive_integer 做 modify
# 校验 —— 静态引用图证伪不到该动态消费, 删除后 modify 校验路径运行时
# AttributeError。保留为 monkeypatch 锚点 re-export (modify_spec 头注释契约)。
from .conditional_shared import (  # re-export (动态消费 + monkeypatch 锚点)
    _is_positive_finite_number,
    _is_positive_integer,
)

_CONDITIONAL_ORDERS_TOTAL = _inc_conditional_orders_total
_CONDITIONAL_TRIGGER_LATENCY = _observe_conditional_trigger_latency
_ACTIVE_CONDITIONALS = _set_active_conditional_orders
_CONDITIONAL_EVENTS_TOTAL = _inc_conditional_events_total
from my_trader_pkg.common.config_constants import get_conditional_config
from my_trader_pkg.common.retry import RetryPolicy

# G-5 拆分 (2026-06-19): Actor 行情 / 事件入口的无状态 wire 转换 helper 已迁入
# conditional_actor_wire.py（不触碰 Manager/Actor 实例状态）。原「import 回这两个
# 名字」的 re-export 已于 #3296 引用图清理时删除，调用方改从 conditional_actor_wire
# 直接导入（_event_to_dict / _enrich_wire_with_limit_fields）。

# G-5 拆分 (2026-07-26): 查询/指标/审计 7 方法迁入 conditional_observability.py Mixin
from my_trader_pkg.conditional.conditional_observability import ConditionalObservabilityMixin

# G-5 拆分 (2026-07-26): 创建族 8 方法迁入 conditional_order_create.py Mixin
from my_trader_pkg.conditional.conditional_order_create import ConditionalCreateMixin
from my_trader_pkg.conditional.conditional_order_eval import (
    _handle_submit_failure,
    _log_future_exception,
    _submit_simple_with_retry,
    _submit_with_retry,
    _trigger_simple_order,
    _trigger_trailing_stop,
    calc_trail_distance,
    cancel_simple,
    cancel_trailing,
    check_simple_time_triggers,
    is_activated,
    process_simple_event,
    process_trail_event,
    process_trailing_stop,
)
from my_trader_pkg.conditional.conditional_order_eval import (
    pre_trade_risk_check as _pre_trade_risk_check,
)

# G-5 拆分 (2026-07-26): 生命周期族 5 方法迁入 conditional_order_lifecycle.py Mixin
from my_trader_pkg.conditional.conditional_order_lifecycle import ConditionalLifecycleMixin

# G-5 拆分 (2026-07-25): modify_* 无状态校验/规格归一化迁入 conditional_order_modify_spec.py,
# 此处 re-export 保持 monkeypatch 锚点与公共面兼容。
# Phase 7（NT 迁移）：normalize_bracket_modify_fields 随 modify_bracket 删除。
from my_trader_pkg.conditional.conditional_order_modify_spec import (
    normalize_simple_modify_fields,
    normalize_trailing_modify_fields,
)
from my_trader_pkg.conditional.conditional_order_persist import (
    cleanup_terminal_orders,
    maybe_cleanup_terminal_orders,
    publish_update,
    restore_from_db,
)
from my_trader_pkg.conditional.conditional_shared import (
    _SIMPLE_TRIGGER_TIME_AT,
    ConditionalOrderStatus,
    SimpleConditionalOrder,
    TrailingStop,
)
from my_trader_pkg.conditional.quote_health import (
    get_quote_health as _get_quote_health,
)

logger = logging.getLogger(__name__)

# AC-20260725-02 收敛: IPC 补偿重试退避走 RetryPolicy 权威源（authority_sources.md
# 「退避算法唯一源」），替代旧手写 ``2 ** retry_count``。参数对齐旧行为：
# 第 1..4 次重试退避 2/4/8/16s（base 2 × factor 2，封顶 16s），无抖动保持时序确定性。
_IPC_COMPENSATION_RETRY_POLICY = RetryPolicy(
    max_attempts=5,
    base_delay=2.0,
    backoff_factor=2.0,
    max_delay=16.0,
    jitter=False,
)


# 参数校验函数、条件单数据模型（TrailingStop / SimpleConditionalOrder）及简单
# 条件单常量已迁入 conditional_shared.py（A-01 循环依赖修复, 2026-05-10）。
# Phase 7（NT 迁移）：OCOGroup / BracketOrder 已随 OCO/Bracket 机制删除。
# 当前文件通过顶层 import 从 conditional_shared 重新导入所有符号，
# 外部调用方无需修改 import 路径。


# ---------------------------------------------------------------------------
# 条件单管理器（核心引擎）
# ---------------------------------------------------------------------------


class ConditionalOrderManager(
    ConditionalCreateMixin,
    ConditionalLifecycleMixin,
    ConditionalObservabilityMixin,
):
    """条件单管理器 —— 不依赖 NautilusTrader Actor 的纯引擎核心.

    通过 :meth:`on_quote` 和 :meth:`on_order_event` 接收行情和订单事件，
    驱动条件单状态机.

    使用方式
    --------
    1. 构造实例，传入 execution_client 和 event_bridge
    2. 在每个 quote tick 调用 ``on_quote(tick_dict)``
    3. 在每个 order event 调用 ``on_order_event(event_dict)``
    4. 通过 ``create_trailing_stop`` / ``create_simple_order`` 创建条件单
    5. 通过 ``cancel(id)`` 取消条件单

    Parameters
    ----------
    execution_client :
        HuaxinExecutionClient 实例，用于提交/撤销真实订单.
        None 时进入 DRY-RUN 模式（仅状态机，不下单）.
    event_bridge :
        EventBridge 实例，用于推送条件单状态到 IPC.
        None 时不推送.
    """

    def __init__(
        self,
        execution_client: Any = None,
        event_bridge: Any = None,
        risk_engine: Any = None,
        circuit_breaker: Any = None,
        daily_loss_guard: Any = None,
        position_guard: Any = None,
        allowed_strategies: frozenset[str] | None = None,
        allowed_instrument_ids: frozenset[str] | None = None,
    ) -> None:
        self._exec_client = execution_client
        self._event_bridge = event_bridge
        self._risk_engine = risk_engine
        self._circuit_breaker = circuit_breaker
        self._daily_loss_guard = daily_loss_guard
        self._position_guard = position_guard
        self._lock = threading.RLock()
        self._loop: asyncio.AbstractEventLoop | None = None

        # R10-C-2（2026-09-22 第十轮复核）：行情健康监视 —— 条件单是纯行情驱动的，
        # 断流期间无回调可等，必须在行情到达侧记账、由引擎定时循环侧判跳变。
        # 单例（进程内唯一），引擎 conditional_quote_health_loop 与 API 读同一份。
        self._quote_health = _get_quote_health()

        # 条件单恢复时的标的准入白名单。None 表示不限制（向后兼容）；
        # 实盘启动时传入当前订阅标的列表，过滤掉测试残留的条件单。
        self._allowed_instrument_ids: frozenset[str] | None = allowed_instrument_ids

        _cond_cfg = get_conditional_config()

        if allowed_strategies is not None:
            self._allowed_strategies: frozenset[str] | None = allowed_strategies
        else:
            raw = _cond_cfg.allowed_strategies
            if raw.strip():
                self._allowed_strategies = frozenset(s.strip() for s in raw.split(",") if s.strip())
            else:
                self._allowed_strategies = None

        self._trailing_stops: dict[str, TrailingStop] = {}
        self._simple_orders: dict[str, SimpleConditionalOrder] = {}

        # C-08 FIX: TIME_AT 触发索引，避免 check_simple_time_triggers 全量扫描
        self._time_trigger_ids: set[str] = set()

        # P0-04: instrument_id 倒排索引，加速 on_quote 查找
        self._instrument_trail_index: dict[str, set[str]] = {}
        # Phase 7（NT 迁移）：_instrument_simple_index 仅服务 _check_limits 的
        # 按标的计数（on_quote 的 PRICE 触发查找已随 simple-PRICE 机制删除）
        self._instrument_simple_index: dict[str, set[str]] = {}

        # R-02 FIX: client_order_id → (conditional_id, type) 反向索引
        # 加速 on_order_event 从 O(N) 降为 O(1)
        self._coid_to_conditional: dict[str, tuple[str, str]] = {}
        # Reverse index: conditional_id → set[client_order_id] for O(k) cleanup
        # 双向索引需与 _coid_to_conditional 保持原子性更新，所有操作必须在 _lock 保护下进行
        self._conditional_to_coids: dict[str, set[str]] = {}

        # R-07 FIX: Prometheus Gauge 更新计数器
        self._prometheus_update_counter: int = 0

        # P1-01: 事件去重缓冲（key: f"{coid}:{event_type}", value: 处理时间戳）
        self._processed_events: dict[str, float] = {}
        self._processed_events_max = 10000
        # P1-04 FIX: 事件去重窗口（秒），C-18 收敛至 ConditionalConfig
        self._event_dedup_window: float = max(
            0.1, min(getattr(_cond_cfg, "event_dedup_window", 5.0), 300.0)
        )

        # P1-02 FIX: IPC补偿队列（确保持久化与IPC最终一致性）
        self._pending_ipc_updates: list[dict[str, Any]] = []

        # P0-17 FIX: 实例级计数器（避免类变量共享）
        self._ipc_retry_counter: int = 0
        self._quote_cleanup_counter: int = 0
        self._event_cleanup_counter: int = 0
        self._time_trigger_counter: int = (
            0  # P0-B FIX: on_quote 中冗余调用 check_simple_time_triggers
        )

        # P0-05: 重试定时器跟踪（用于取消和清理）
        self._retry_timers: dict[str, threading.Timer] = {}

        # P1-05: 条件单数量上限 — C-18 收敛：统一走 get_conditional_config()
        self._max_per_instrument = max(1, _cond_cfg.max_per_instrument)
        self._max_total = max(1, _cond_cfg.max_total)
        # C-10 FIX: 单笔数量上限
        self._max_quantity_per_order = getattr(_cond_cfg, "max_quantity_per_order", 1000000)

        # 重试配置 — C-18 收敛
        self._max_retries = max(0, min(_cond_cfg.max_retries, 10))
        self._retry_delay = max(0.1, min(_cond_cfg.retry_delay, 60.0))
        # P1-NEW-07 FIX: 初始化时创建 RetryPolicy 实例，避免每次重试新建
        self._retry_policy = RetryPolicy(
            max_attempts=self._max_retries + 1,
            base_delay=self._retry_delay,
            backoff_factor=2.0,
            max_delay=float("inf"),
            jitter=False,
        )

        # 清理配置 — C-18 收敛
        self._last_cleanup_time = 0.0
        self._cleanup_interval = max(5.0, min(_cond_cfg.clean_interval, 3600.0))

        # FAILED 终态保留配置 — C-18 收敛
        self._failed_retention_sec = max(
            300.0, min(float(_cond_cfg.failed_retention_sec), 604800.0)
        )
        # BOTH_FILLED 双成交竞态保留配置（默认 7 天），超期后归档清理
        self._both_filled_retention_sec = max(
            300.0, min(float(getattr(_cond_cfg, "both_filled_retention_sec", 604800)), 2592000.0)
        )

        # 审计日志 (ring buffer)
        from my_trader_pkg.common.audit import InMemoryAuditLog

        self._audit_store = (
            InMemoryAuditLog()
        )  # P2-06 收敛: 默认值来自 ConfigManager audit.max_entries / audit.trim_to

        # 监控指标
        self._metrics: dict[str, Any] = {
            "pending_count": 0,
            "active_trail_count": 0,
            "active_simple_count": 0,
            "triggered_last_5min": 0,
            "triggered_total": 0,
            "failed_total": 0,
            "rejected_by_risk": 0,
            "canceled_total": 0,
            "expired_total": 0,
            "avg_trigger_latency_ms": 0.0,
            "trigger_attempts": 0,
            "persist_failures": 0,
        }
        self._trigger_latency_samples: list[float] = []
        self._trigger_latency_max_samples = 100

        restore_from_db(self)

    def _restore_from_db(self) -> None:
        restore_from_db(self)

    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """获取当前事件循环引用，避免使用已废弃的 asyncio.get_event_loop()."""
        with self._lock:
            if self._loop is not None and self._loop.is_running():
                return self._loop
            try:
                loop = asyncio.get_running_loop()
                self._loop = loop
                return loop
            except RuntimeError:
                logger.debug("条件单获取运行循环失败按缓存兜底: loop=%r", self._loop, exc_info=True)
                pass
            if self._loop is not None:
                return self._loop
            raise RuntimeError(
                "ConditionalOrderManager: 无可用事件循环.请在 async 上下文中初始化或手动设置 _loop."
            )

    # _check_conditional_permission / set_allowed_strategies 已迁入
    # conditional_order_create.py ConditionalCreateMixin

    # R-03 / R-05 FIX (2026-05-10): 线程安全的 _metrics 递增辅助方法
    # _metrics 字典在多处被读写（部分在锁内、部分在锁外），
    # 其值的 += 操作在 Python 中非原子（__getitem__ + + + __setitem__），
    # 在多线程下可能丢失更新。统一通过此方法在锁保护下递增。
    def _metric_inc(self, key: str, delta: int = 1) -> None:
        with self._lock:
            self._metrics[key] = self._metrics.get(key, 0) + delta

    # ------------------------------------------------------------------
    # 索引维护（P0-04）
    # ------------------------------------------------------------------

    def _index_add_trail(self, trail: TrailingStop) -> None:
        inst = trail.instrument_id
        if inst:
            self._instrument_trail_index.setdefault(inst, set()).add(trail.id)

    def _index_remove_trail(self, trail_id: str, instrument_id: str) -> None:
        ids = self._instrument_trail_index.get(instrument_id)
        if ids is not None:
            ids.discard(trail_id)
            if not ids:
                self._instrument_trail_index.pop(instrument_id, None)

    def _index_add_simple(self, order: SimpleConditionalOrder) -> None:
        inst = order.instrument_id
        if inst:
            self._instrument_simple_index.setdefault(inst, set()).add(order.id)
        # C-08 FIX: 维护 TIME_AT 触发索引
        if getattr(order, "trigger_type", None) == _SIMPLE_TRIGGER_TIME_AT:
            self._time_trigger_ids.add(order.id)

    def _index_remove_simple(self, order_id: str, instrument_id: str) -> None:
        ids = self._instrument_simple_index.get(instrument_id)
        if ids is not None:
            ids.discard(order_id)
            if not ids:
                self._instrument_simple_index.pop(instrument_id, None)
        # C-08 FIX: 从 TIME_AT 触发索引移除
        self._time_trigger_ids.discard(order_id)

    # R-02 FIX: client_order_id 双向索引维护
    def _coid_index_add(self, client_order_id: str, conditional_id: str, cond_type: str) -> None:
        # P2-02 NOTE: 本函数内部获取 self._lock（RLock 允许嵌套），
        # 因为调用方已在 _lock 上下文中（如 submit_limit_order 的 coid、
        # 状态写入操作需要原子性），再次获取同一 RLock 是安全的且为设计意图
        with self._lock:
            if client_order_id:
                self._coid_to_conditional[client_order_id] = (conditional_id, cond_type)
                self._conditional_to_coids.setdefault(conditional_id, set()).add(client_order_id)

    def _coid_index_remove(self, client_order_id: str) -> None:
        with self._lock:
            entry = self._coid_to_conditional.pop(client_order_id, None)
            if entry is not None:
                conditional_id, _ = entry
                coids = self._conditional_to_coids.get(conditional_id)
                if coids is not None:
                    coids.discard(client_order_id)
                    if not coids:
                        self._conditional_to_coids.pop(conditional_id, None)

    def _coid_index_remove_conditional(self, conditional_id: str) -> None:
        with self._lock:
            coids = self._conditional_to_coids.pop(conditional_id, None)
            if coids is not None:
                for coid in coids:
                    self._coid_to_conditional.pop(coid, None)

    # ------------------------------------------------------------------
    # 事件去重（P1-01）
    # ------------------------------------------------------------------

    def _is_duplicate_event(self, coid: str, event_type: str, event_id: str | None = None) -> bool:
        key = f"{coid}:{event_id or event_type}"
        now = clock.wall_sec()
        with self._lock:
            last_ts = self._processed_events.get(key)
            dedup_window = getattr(self, "_event_dedup_window", 5.0)
            if last_ts is not None and (now - last_ts) < dedup_window:
                return True
            self._processed_events[key] = now
            if len(self._processed_events) > self._processed_events_max:
                cutoff = now - 300.0
                expired_keys = [k for k, v in self._processed_events.items() if v <= cutoff]
                for k in expired_keys:
                    del self._processed_events[k]
        return False

    # _check_limits / _check_quantity_limit / create_oco / create_bracket /
    # create_trailing_stop / create_simple_order 已迁入
    # conditional_order_create.py ConditionalCreateMixin

    # create_oco / create_bracket / create_trailing_stop / create_simple_order
    # / cancel / cancel_all 已迁入 ConditionalCreateMixin / ConditionalLifecycleMixin

    # ------------------------------------------------------------------
    # 行情驱动
    # ------------------------------------------------------------------

    # P1-04 FIX: IPC 补偿队列处理间隔（秒）—— 从计数器模式改为时间模式
    # 旧计数器模式下低频行情（1 tick/s）需 100s 才补偿一次，改为时间模式确保
    # 最大补偿延迟 ≤ 5s（低延迟环境）或 ≤ 15s（高延迟环境）
    _IPC_RETRY_INTERVAL_SEC: float = 5.0  # IPC 补偿队列处理间隔（秒）
    _IPC_RETRY_INTERVAL_COUNT: int = 100  # 保底：每 100 次 on_quote 也处理一次

    # P2-01 FIX: 终态条件单清理间隔（类常量）
    _CLEANUP_INTERVAL: int = 1000  # 每 1000 次 on_quote 调用清理一次终态条件单

    def on_quote(self, tick: dict[str, Any]) -> None:
        """处理行情驱动条件单触发.

        P1-01 FIX: 优化锁粒度，减少锁竞争，提升并发性能。
        采用"快照+批量处理"模式，单次获取所有需要处理的条件单。

        P1-04 FIX: 定期处理 IPC 补偿队列。

        P2-01 FIX: 将终态条件单清理移到锁外，避免在行情处理热路径中引入延迟。
        """
        inst = tick.get("instrument_id", "")
        if not inst:
            return
        last_price_raw = tick.get("last_price")
        if last_price_raw is None:
            return
        try:
            last_price = float(last_price_raw)
        except (TypeError, ValueError):
            return
        if not math.isfinite(last_price):
            return

        # R10-C-2（2026-09-22 第十轮复核）：行情健康记账 —— 只需一次性取钟 + 写字段
        # （纯内存，无 I/O），供引擎定时循环判定「行情断流盲区」跳变并告警。
        self._quote_health.note_quote(inst)

        # P1-04 FIX: 时间+计数器双模式 IPC 补偿队列处理
        # 时间模式确保最大延迟 ≤ _IPC_RETRY_INTERVAL_SEC 秒
        # 计数器模式保底（高频行情下避免检查过于频繁）
        self._ipc_retry_counter += 1
        _now_sec = clock.wall_sec()
        _should_retry = self._ipc_retry_counter >= self._IPC_RETRY_INTERVAL_COUNT
        if not _should_retry:
            _last_ipc_retry = getattr(self, "_last_ipc_retry_sec", 0.0)
            if _now_sec - _last_ipc_retry >= self._IPC_RETRY_INTERVAL_SEC:
                _should_retry = True
        if _should_retry:
            self._ipc_retry_counter = 0
            self._last_ipc_retry_sec = _now_sec
            try:
                self._process_ipc_retry_queue()
            except Exception as e:
                logger.warning("IPC 补偿队列处理异常: %s", e)

        # P2-01 FIX: 定期清理终态条件单（每 N 次 on_quote 调用）
        self._quote_cleanup_counter += 1
        if self._quote_cleanup_counter >= self._CLEANUP_INTERVAL:
            self._quote_cleanup_counter = 0
            try:
                maybe_cleanup_terminal_orders(self)
            except Exception as e:
                logger.warning("终态条件单清理异常: %s", e)

        # P1-01 FIX: 单次加锁获取所有需要处理的条件单快照
        # C-08 FIX: 快速路径 - 无活跃条件单时提前返回
        # Phase 7（NT 迁移）：simple-PRICE 行情触发已删除，on_quote 仅驱动
        # TrailingStop；SimpleConditionalOrder(TIME_AT) 由时间监控循环驱动。
        with self._lock:
            trail_ids = self._instrument_trail_index.get(inst)

            # C-08 FIX: 快速路径 - 该标的没有任何条件单
            if not trail_ids:
                return

            # 获取TrailingStop快照（避免多次获取锁）
            trail_snapshots = []
            if trail_ids:
                for tid in trail_ids:
                    trail = self._trailing_stops.get(tid)
                    if trail is not None:
                        trail_snapshots.append(trail)
            # P1-NEW-02 FIX: 移除空 instrument_id 的索引查找
            # 空 instrument_id 的 TrailingStop 不应在创建时被允许，
            # 不再在此处无条件处理

        # P1-01 FIX: 锁外处理（process_*函数内部会按需重新获取锁）
        # P0-05 FIX: 锁外 refetch —— 快照在锁释放后可能已被并发删除
        for trail in trail_snapshots:
            with self._lock:
                _refetched = self._trailing_stops.get(trail.id)
            if _refetched is not None:
                process_trailing_stop(self, _refetched, last_price)

        # P0-B FIX (防御性): 冗余调用 check_simple_time_triggers
        # 独立定时器 _time_monitor_loop（1秒间隔）是主路径，
        # 此处为降级保障：当 Actor 未启动或定时器异常时仍能触发 TIME_AT 条件单
        self._time_trigger_counter += 1
        if self._time_trigger_counter >= 100:  # 每 100 次 on_quote 调用一次
            self._time_trigger_counter = 0
            try:
                check_simple_time_triggers(self)
            except Exception as e:
                logger.warning("on_quote 中 check_simple_time_triggers 异常: %s", e)

    def on_order_event(self, event: dict[str, Any]) -> None:
        client_order_id = event.get("client_order_id") or event.get("order_id", "")
        if not client_order_id:
            return
        event_type = event.get("type", "")

        # P1-01: 事件去重——重连后柜台可能重推已处理事件
        if self._is_duplicate_event(client_order_id, event_type, event.get("event_id")):
            logger.debug(
                "条件单引擎: 跳过重复事件 coid=%s type=%s",
                client_order_id,
                event_type,
            )
            return

        # R-02 FIX: 通过反向索引 O(1) 定位条件单，替代 O(N) 全量扫描
        with self._lock:
            lookup = self._coid_to_conditional.get(client_order_id)

        if lookup is not None:
            cond_id, cond_type = lookup
            obj: object = None
            with self._lock:
                if cond_type == "TRAILING_STOP":
                    obj = self._trailing_stops.get(cond_id)
                elif cond_type == "SIMPLE":
                    obj = self._simple_orders.get(cond_id)
            if obj is not None:
                if cond_type == "TRAILING_STOP":
                    process_trail_event(self, obj, client_order_id, event_type, event)
                elif cond_type == "SIMPLE":
                    process_simple_event(self, obj, client_order_id, event_type, event)
        else:
            # R-02 FIX: 反向索引未命中时 fallback 到全量扫描（兼容恢复期等场景）
            # C-11 FIX: 找到匹配后修复索引，防止后续扫描遗漏
            # P0-A2 FIX: 单次锁获取全量拷贝+索引修复，避免 4 次锁获取引入 TOCTOU
            # P0-004 FIX: ConditionalOrderActor 订阅 events.order.* 会喂入全部订单
            # 事件（绝大多数是非条件单的普通订单）。未命中 != 索引漏洞 —— 告警与
            # coid_index_miss_count 计数移到全量扫描"确实命中"之后（见下方 if found），
            # 否则每条普通订单事件都误报"索引缺失告警"并刷屏。
            with self._lock:
                trail_copies = dict(self._trailing_stops)
                simple_copies = dict(self._simple_orders)

            found = False
            if not found:
                for trail in trail_copies.values():
                    if client_order_id == trail.stop_client_order_id:
                        with self._lock:
                            self._coid_to_conditional[client_order_id] = (trail.id, "TRAILING_STOP")
                        process_trail_event(self, trail, client_order_id, event_type, event)
                        found = True
                        break

            if not found:
                for simple in simple_copies.values():
                    if client_order_id == simple.client_order_id:
                        with self._lock:
                            self._coid_to_conditional[client_order_id] = (simple.id, "SIMPLE")
                        process_simple_event(self, simple, client_order_id, event_type, event)
                        found = True
                        break

            if found:
                # 全量扫描命中 = 反向索引确实漏了一条真·条件单（恢复期未重建 /
                # coid_index 漏洞）→ 此时才告警 + 计数；索引已在上面就地修复。
                logger.warning(
                    "反向索引未命中但全量扫描命中 coid=%s（索引已就地修复）",
                    client_order_id,
                )
                # R-05 FIX: 改用 _metric_inc 原子递增
                self._metric_inc("coid_index_miss_count")
                if self._metrics.get("coid_index_miss_count", 0) % 50 == 1:
                    logger.error(
                        "条件单反向索引缺失告警: 已发生 %d 次 O(N) 全量扫描, "
                        "可能的原因: coid_index 漏洞或恢复期索引未完全重建",
                        self._metrics["coid_index_miss_count"],
                    )
            else:
                logger.debug("订单事件 coid=%s 非条件单，忽略", client_order_id)

        # P1-NEW-01 FIX: cleanup 改为计数器模式，每 N 次事件才清理一次
        # 避免高频场景下每次事件都触发清理影响延迟
        self._event_cleanup_counter += 1
        if self._event_cleanup_counter >= self._CLEANUP_INTERVAL:
            self._event_cleanup_counter = 0
            try:
                cleanup_terminal_orders(self)
            except Exception as e:
                logger.warning("on_order_event cleanup 异常: %s", e)

    # 查询方法 (get_all / get / should_reconcile_feed) 已迁入
    # conditional_observability.py ConditionalObservabilityMixin
    # Phase 7（NT 迁移）：OCO/Bracket 内部 wrapper 与 simple-PRICE 行情触发
    # wrapper 已随对应机制删除，仅保留 TrailingStop / SimpleConditionalOrder 链。

    # ------------------------------------------------------------------
    # Trailing Stop 内部逻辑（实现已抽出至 conditional_order_eval）
    # ------------------------------------------------------------------

    def _is_activated(self, trail: TrailingStop, price: float) -> bool:
        return is_activated(trail, price)

    def _calc_trail_distance(self, trail: TrailingStop, price: float) -> float:
        return calc_trail_distance(trail, price)

    def _process_trailing_stop(self, trail: TrailingStop, price: float) -> None:
        return process_trailing_stop(self, trail, price)

    def _trigger_trailing_stop(self, trail: TrailingStop, price: float) -> None:
        return _trigger_trailing_stop(self, trail, price)

    def _process_trail_event(
        self, trail: TrailingStop, coid: str, event_type: str, event: dict[str, Any]
    ) -> None:
        return process_trail_event(self, trail, coid, event_type, event)

    def _cancel_trailing(self, trail: TrailingStop) -> dict[str, Any]:
        return cancel_trailing(self, trail)

    def _process_simple_event(
        self, order: SimpleConditionalOrder, coid: str, event_type: str, event: dict[str, Any]
    ) -> None:
        return process_simple_event(self, order, coid, event_type, event)

    # ------------------------------------------------------------------
    # SimpleConditionalOrder 内部逻辑（实现已抽出至 conditional_order_eval）
    # ------------------------------------------------------------------

    def _trigger_simple_order(self, order: SimpleConditionalOrder) -> None:
        return _trigger_simple_order(self, order)

    def _check_simple_time_triggers(self) -> None:
        return check_simple_time_triggers(self)

    def _cancel_simple(self, order: SimpleConditionalOrder) -> dict[str, Any]:
        return cancel_simple(self, order)

    # ------------------------------------------------------------------
    # 辅助方法
    # ------------------------------------------------------------------

    def _cancel_external_order(
        self, client_order_id: str, *, instrument_id: str = "", strategy_id: str = ""
    ) -> bool:
        """按 coid 调用通道正式撤单接口；True 仅表示已排队，不表示柜台终态。

        通道拒绝与异常均由 Future 回调显式记录，缺少接口时拒绝直构 rc7 命令。
        """
        if self._exec_client is None:
            logger.warning("条件单引擎: 无 exec_client, 外部撤单未受理 coid=%s", client_order_id)
            return False
        if not NAUTILUS_AVAILABLE:
            if not isinstance(instrument_id, str) or not instrument_id.strip():
                raise ValueError("instrument_id must be provided for external cancellation")
            logger.warning("条件单引擎: Nautilus 不可用, 外部撤单未受理 coid=%s", client_order_id)
            return False
        try:
            cancel = self._exec_client.cancel_single_pending

            async def cancel_checked() -> None:
                result = await cancel(client_order_id)
                if not isinstance(result, dict) or result.get("success") is not True:
                    raise RuntimeError(f"外部撤单未被受理 coid={client_order_id}: {result!r}")

            future = asyncio.run_coroutine_threadsafe(cancel_checked(), self._get_loop())
            future.add_done_callback(
                lambda f: _log_future_exception(f, f"cancel:{client_order_id}")
            )
            logger.debug("条件单引擎: 撤销外部订单 coid=%s", client_order_id)
            return True
        except Exception as e:
            # 批 4 MS-B-14 语义保留：撤单指令发出失败必须重抛 —— 调用方
            # （_generic_cancel_conditional / invalidate_instrument）据此把失败
            # 计入 errors / 告警并回报 success=False；旧实现只记日志不重抛，
            # 撤单永远回报成功（假绿）。
            logger.error("条件单引擎: 撤销订单失败 coid=%s: %s", client_order_id, e)
            raise

    def _lookup_cached_order(self, coid: Any) -> Any | None:
        """从 exec client 的 NT cache 还原订单上下文（无 cache / miss 返回 None）.

        残留缺陷补充 (2026-09-14): 供 _cancel_external_order 构造合法撤单命令;
        cache miss 时调用方以 instrument/strategy 占位回退。真 NT Order 必带
        TraderId/InstrumentId 实例, 以类型校验排除鸭子替身/伪对象。
        2026-09-15 审计 A6: NT Cython 基类的 cache 属性存 C 层/类属性形态,
        不落在子类实例 __dict__ —— vars() 查不到须 getattr 三参兜底
        (与 portfolio_access 同法), 否则还原分支生产不可达、撤单恒走占位
        TraderId/StrategyId 污染审计留痕。
        """
        cache = vars(self._exec_client).get("_cache")
        if cache is None:
            cache = vars(self._exec_client).get("cache")
        if cache is None:
            # NT Cython 基类属性不入实例 __dict__ —— 变参 getattr 整对象探测
            # (三参私有 getattr 形态受 code_debt_private_getattr 棘轮管辖);
            # 探测序与 portfolio_access._cache_of 同一权威 (cache 优先)。
            for _attr in ("cache", "_cache"):
                try:
                    found = getattr(self._exec_client, _attr)
                except AttributeError:
                    found = None
                if found is not None:
                    cache = found
                    break
        if cache is None:
            return None
        try:
            from nautilus_trader.model import InstrumentId, TraderId

            cached = cache.order(coid)
            if (
                cached is not None
                and isinstance(getattr(cached, "trader_id", None), TraderId)
                and isinstance(getattr(cached, "instrument_id", None), InstrumentId)
            ):
                return cached
            return None
        except Exception:
            return None

    def _publish_update(self, obj: Any) -> None:
        """发布条件单状态更新（委托到 conditional_order_persist.publish_update）.

        P0-A FIX: 消除双重持久化路径，统一走 publish_update() 裸函数。
        C-05 FIX: 持久化失败时不推送 IPC，避免状态不一致。
        """
        publish_update(self, obj)

    def _enqueue_ipc_retry(self, wire: dict[str, Any]) -> None:
        """将失败的IPC更新加入补偿队列。

        P1-02 FIX: 后台任务会定期重试这些更新，确保最终一致性。
        """
        retry_entry = {
            "wire": wire,
            "retry_count": 0,
            "next_retry_at": clock.wall_sec() + 1.0,
            "created_at_ns": clock.wall_ns(),
        }
        with self._lock:
            self._pending_ipc_updates.append(retry_entry)
            # 限制队列大小，防止内存泄漏
            if len(self._pending_ipc_updates) > 10000:
                # 保留最新的5000条
                self._pending_ipc_updates = self._pending_ipc_updates[-5000:]
                logger.warning("IPC补偿队列超限，已丢弃最旧的5000条")

    def _process_ipc_retry_queue(self) -> None:
        """处理IPC补偿队列。

        P1-02 FIX: 定期调用此方法重试失败的IPC推送。
        建议每5秒调用一次（可在定时任务中执行）。
        """
        if self._event_bridge is None:
            return

        now = clock.wall_sec()
        to_retry: list[dict[str, Any]] = []

        with self._lock:
            for entry in self._pending_ipc_updates:
                if entry["next_retry_at"] <= now:
                    to_retry.append(entry)

        # P2-20260522-04 FIX: 旧实现按 wire["id"] (条件单 ID) 加入 completed_ids,
        # 再用 id 过滤删除. 但同一条件单经历多次状态转换会在队列产生 id 相同、
        # status 不同的多条目, 处理一条致同 id 未到期/未耗尽条目被连带误删,
        # 其携带的状态更新永久丢失 (违背 _enqueue_ipc_retry/process docstring 的
        # 「最终一致性」承诺). 改用 entry 对象身份 id(entry) 标识完成项, 锁外处理
        # 期间即便 _pending_ipc_updates 被并发修改, 也只过滤掉本轮处理的具体条目.
        # (前注释 "P2-ITER4-01 FIX: 基于索引的删除会误删未重试的条目" 的初衷正确,
        # 但 wire["id"] 不是真唯一键, 仍同类误删.)
        completed_entry_ids: set[int] = set()
        for entry in to_retry:
            wire = entry["wire"]
            entry_id = wire.get("id", "")
            try:
                self._event_bridge.publish_conditional_update(wire)
                completed_entry_ids.add(id(entry))
                logger.debug("IPC补偿成功: %s", entry_id)
            except Exception:
                entry["retry_count"] += 1
                # 审计修复(GLM-5.1 #779 C5, P3): 补 exc_info=True,让运维看到异常类型
                # 与 traceback,而非仅重试计数(IPC 补偿失败难以从计数定位根因)。
                if entry["retry_count"] >= 5:
                    completed_entry_ids.add(id(entry))
                    logger.error(
                        "IPC补偿重试耗尽，放弃推送: %s, retry_count=%d",
                        entry_id,
                        entry["retry_count"],
                        exc_info=True,
                    )
                else:
                    # AC-20260725-02: 退避延迟委托 RetryPolicy 权威源（序列 2/4/8/16s
                    # 与旧手写 2**retry_count 完全一致，见 tests/audit_regression/
                    # test_audit_ac20260725_02_ipc_retry_backoff_authority.py 行为锁）。
                    delay = _IPC_COMPENSATION_RETRY_POLICY.delay_for_attempt(entry["retry_count"])
                    entry["next_retry_at"] = now + delay
                    logger.warning(
                        "IPC补偿失败，将在%.0fs后重试: %s, retry_count=%d",
                        delay,
                        entry_id,
                        entry["retry_count"],
                        exc_info=True,
                    )

        if completed_entry_ids:
            with self._lock:
                self._pending_ipc_updates = [
                    e for e in self._pending_ipc_updates if id(e) not in completed_entry_ids
                ]

    def set_execution_client(self, client: Any) -> None:
        self._exec_client = client

    def set_event_bridge(self, bridge: Any) -> None:
        self._event_bridge = bridge

    def set_risk_engine(self, engine: Any) -> None:
        self._risk_engine = engine

    def set_circuit_breaker(self, cb: Any) -> None:
        self._circuit_breaker = cb

    def set_daily_loss_guard(self, guard: Any) -> None:
        self._daily_loss_guard = guard

    def set_position_guard(self, guard: Any) -> None:
        self._position_guard = guard

    # ------------------------------------------------------------------
    # 事前风控检查
    # ------------------------------------------------------------------

    def _pre_trade_risk_check(self, order_context: dict[str, Any]) -> bool:
        return _pre_trade_risk_check(self, order_context)

    # ------------------------------------------------------------------
    # 带重试的委托提交
    # ------------------------------------------------------------------

    def _cancel_retry_timer(self, owner_id: str) -> None:
        """P0-05: 取消指定条件单的重试定时器."""
        with self._lock:
            timer = self._retry_timers.pop(owner_id, None)
        if timer is not None:
            timer.cancel()
            logger.debug("条件单引擎: 已取消重试定时器 %s", owner_id)

    def _submit_with_retry(
        self,
        order_spec: dict[str, Any],
        owner: Any,
        label: str,
        success_status: ConditionalOrderStatus,
        failed_status: ConditionalOrderStatus,
        attempt: int = 0,
        on_success: Any = None,
        on_failure: Any = None,
    ) -> None:
        return _submit_with_retry(
            self,
            order_spec,
            owner,
            label,
            success_status,
            failed_status,
            attempt,
            on_success,
            on_failure,
        )

    def _handle_submit_failure(
        self,
        order_spec: dict[str, Any],
        owner: Any,
        label: str,
        success_status: ConditionalOrderStatus,
        failed_status: ConditionalOrderStatus,
        attempt: int,
        exc: Exception,
        on_success: Any,
        on_failure: Any,
    ) -> None:
        return _handle_submit_failure(
            self,
            owner,
            attempt,
            exc,
            failed_status=failed_status,
            cleanup_trailing_sentinel=True,
            on_failure=on_failure,
            _retry_func=lambda mgr, _owner, _next: _submit_with_retry(
                mgr,
                order_spec,
                _owner,
                label,
                success_status,
                failed_status,
                _next,
                on_success=on_success,
                on_failure=on_failure,
            ),
        )

    def _submit_simple_with_retry(self, order: SimpleConditionalOrder, attempt: int = 0) -> None:
        return _submit_simple_with_retry(self, order, attempt)

    def _handle_simple_submit_failure(
        self, order: SimpleConditionalOrder, attempt: int, exc: Exception
    ) -> None:
        from my_trader_pkg.conditional.conditional_shared import ConditionalOrderStatus as _CS

        return _handle_submit_failure(
            self,
            order,
            attempt,
            exc,
            failed_status=_CS.FAILED,
            log_prefix="SimpleConditionalOrder ",
            _retry_func=lambda mgr, _owner, _next: _submit_simple_with_retry(mgr, _owner, _next),
        )

    # ------------------------------------------------------------------
    # 审计与监控
    # ------------------------------------------------------------------

    def _audit(
        self,
        event: str,
        cond_id: str,
        cond_type: str,
        instrument_id: str = "",
        strategy_id: str = "",
        source: str = "",
        extra: dict[str, Any] | None = None,
    ) -> None:
        """记录条件单审计日志.

        P3-01 FIX: 增加 source 参数记录创建来源（Web/API/Strategy）。
        """
        entry: dict[str, Any] = {
            "timestamp_ns": clock.wall_ns(),
            "event": event,
            "cond_id": cond_id,
            "cond_type": cond_type,
            "instrument_id": instrument_id,
            "strategy_id": strategy_id,
            "source": source,  # P3-01 FIX: 记录创建来源
        }
        if extra:
            entry.update(extra)
        import json as _json

        structured_msg = _json.dumps(entry, default=str, separators=(",", ":"), allow_nan=False)
        with self._lock:
            self._audit_store.record(
                level=entry.get("event", "INFO"),
                instrument_id=instrument_id,
                messages=[structured_msg],
            )
        try:
            from my_trader_pkg.common.audit import get_commands_audit_writer

            writer = get_commands_audit_writer()
            writer.write(
                "CONDITIONAL_ORDER",
                True,
                entry,
            )
        except Exception as _audit_err:
            # P2-05 FIX: 审计写入失败至少记录 warning
            logger.warning("条件单审计写入失败: %s", _audit_err)

    # 指标/审计方法 (_update_metrics / _update_prometheus_active_gauges /
    # get_metrics / get_audit_log) 已迁入 conditional_observability.py Mixin

    # reset_timestamps / invalidate_instrument / batch_invalidate_instruments
    # 已迁入 conditional_order_lifecycle.py ConditionalLifecycleMixin

    # ------------------------------------------------------------------
    # 条件单修改操作
    # ------------------------------------------------------------------

    def modify_simple(
        self,
        order_id: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """修改 SimpleConditionalOrder 参数.

        可修改字段：
        - trigger_price: float
        - price: float (限价单价格)
        - quantity: int
        - expire_at: float (unix timestamp, 设为0清除)
        - trigger_time: str
        """
        with self._lock:
            order = self._simple_orders.get(order_id)
            if order is None:
                return {"success": False, "error": f"SimpleConditionalOrder {order_id!r} 不存在"}
            _current_status = order.status
            _strategy_id = order.strategy_id
            _trigger_type = order.trigger_type
            _action = order.action
        if _current_status != ConditionalOrderStatus.ACTIVE:
            return {
                "success": False,
                "error": f"仅 ACTIVE 状态可修改，当前: {_current_status.value}",
            }
        self._check_conditional_permission(_strategy_id, f"modify_simple({order_id})")

        try:
            changed, normalized = normalize_simple_modify_fields(
                kwargs,
                trigger_type=_trigger_type,
                action=_action,
                max_quantity_per_order=getattr(self, "_max_quantity_per_order", 0),
            )
        except (TypeError, ValueError) as e:
            return {"success": False, "error": str(e)}

        if not changed:
            return {"success": True, "id": order_id, "message": "无变更"}

        with self._lock:
            if order.status != ConditionalOrderStatus.ACTIVE:
                return {
                    "success": False,
                    "error": f"条件单状态已变更为 {order.status.value}，修改取消",
                }
            if "trigger_price" in normalized:
                order.trigger_price = normalized["trigger_price"]
            if "price" in normalized:
                order.price = normalized["price"]
            if "quantity" in normalized:
                order.quantity = normalized["quantity"]
            if "expire_at" in normalized:
                order.expire_at = normalized["expire_at"]
            if "trigger_time" in normalized:
                order.trigger_time = normalized["trigger_time"]
            order.updated_at_ns = clock.wall_ns()
        self._audit(
            "MODIFIED",
            order.id,
            order.type.value,
            order.instrument_id,
            order.strategy_id,
            extra={"changed": changed},
        )
        self._publish_update(order)
        logger.info("SimpleConditionalOrder %s: 已修改 %s", order_id, changed)
        return {"success": True, "id": order_id, "changed": changed}

    def modify_trailing(
        self,
        trail_id: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        """修改 TrailingStop 参数.

        可修改字段：
        - trail_distance: float
        - trail_pct: float (设为0清除)
        - activation_price: float (设为0清除)
        - quantity: int
        """
        with self._lock:
            trail = self._trailing_stops.get(trail_id)
            if trail is None:
                return {"success": False, "error": f"TrailingStop {trail_id!r} 不存在"}
            _current_status = trail.status
            _strategy_id = trail.strategy_id
        if _current_status not in (ConditionalOrderStatus.ACTIVE, ConditionalOrderStatus.TRAILING):
            return {
                "success": False,
                "error": f"仅 ACTIVE/TRAILING 状态可修改，当前: {_current_status.value}",
            }
        self._check_conditional_permission(_strategy_id, f"modify_trailing({trail_id})")

        try:
            changed, normalized = normalize_trailing_modify_fields(kwargs)
        except (TypeError, ValueError) as e:
            return {"success": False, "error": str(e)}

        if not changed:
            return {"success": True, "id": trail_id, "message": "无变更"}

        with self._lock:
            if trail.status not in (ConditionalOrderStatus.ACTIVE, ConditionalOrderStatus.TRAILING):
                return {
                    "success": False,
                    "error": f"条件单状态已变更为 {trail.status.value}，修改取消",
                }
            if "trail_distance" in normalized:
                trail.trail_distance = normalized["trail_distance"]
            if "trail_pct" in normalized:
                trail.trail_pct = normalized["trail_pct"]
            if "activation_price" in normalized:
                trail.activation_price = normalized["activation_price"]
            if "quantity" in normalized:
                trail.quantity = normalized["quantity"]
            trail.updated_at_ns = clock.wall_ns()
        self._audit(
            "MODIFIED",
            trail.id,
            trail.type.value,
            trail.instrument_id,
            trail.strategy_id,
            extra={"changed": changed},
        )
        self._publish_update(trail)
        logger.info("TrailingStop %s: 已修改 %s", trail_id, changed)
        return {"success": True, "id": trail_id, "changed": changed}


# G-5 拆分 (2026-06-20): ConditionalOrderActor（NT Actor 包装）+ _NTActor/_NT_OK 守卫
# 已迁入 conditional_actor.py。底部 re-export 破循环导入（Manager 定义在前、Actor 在后）,
# engine_assembly.py / 测试从本模块 import ConditionalOrderActor 保持零改动。
from my_trader_pkg.conditional.conditional_actor import ConditionalOrderActor
