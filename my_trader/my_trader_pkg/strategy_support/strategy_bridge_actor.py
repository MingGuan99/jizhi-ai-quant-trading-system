"""StrategyBridgeActor —— HFT 端 NT MessageBus ↔ StrategyIPCServer 双向桥.

定位
----
HFT Engine 进程内的 NautilusTrader Strategy（继承自 Actor），充当远程
RemoteStrategy（运行在 Strategy Worker 进程）的"代理人"：

- **OUT**：订阅 NT MessageBus 上的 ``events.order.*`` / ``events.position.*``，
  转换为 ``OrderResultPayload`` / ``PositionSyncPayload`` 通过 IPC 推送给 Worker
- **IN**：注册到 ``StrategyIPCServer`` 的 ``CMD_ORDER_INTENT``：
  收到 Worker 的下单意图后，构造 NT Order 并通过 ``self.submit_order``
  走完 HFT 端 8 层 pre-trade 风控
- **BAR**：``CMD_SUBSCRIBE_BARS`` → ``self.subscribe_bars(BarType)``；
  自身的 ``on_bar`` 回调 → ``broadcast_bar``
- **持仓查询**：``CMD_QUERY_POSITION`` → 从 ``self.cache`` / ``self.portfolio``
  即时拉取并推 ``EVT_POSITION_SYNC``

为什么继承 Strategy 而非 Actor？
--------------------------------
Strategy 是 Actor 的子类，提供 ``order_factory`` / ``submit_order`` /
``cancel_order`` 等高层下单 API；Actor 没有.继承 Strategy 让 BridgeActor
能用 NT 标准方式提交订单（自动走 cache.add_order + risk engine 命令分发）.

骨架阶段限制
------------
- ~~不实现策略热加载 / 热卸载~~ → 已实现（2026-07-31）：
  ``CMD_LOAD_STRATEGY`` / ``CMD_UNLOAD_STRATEGY`` 支持运行时加载/卸载策略，
  Engine 转发至目标 Worker session 执行。
  （RD-011, 2026-09-22 退役：原 ``CMD_QUERY_STRATEGIES`` 查询面零生产者。）
- 不在自身重做 pre-trade 风控（依赖 NT RiskEngine 的标准链路）
- 不维护 intent_id ↔ ClientOrderId 持久化映射（Engine 重启后旧 intent
  的订单结果会按 strategy_id 前缀路由回 Worker，见
  ``WorkerEngine._lookup_strategy_by_intent``）
"""

from __future__ import annotations

import asyncio
import logging
import math
import threading
import uuid
from typing import TYPE_CHECKING, Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.unknown import Unknown, display, is_unknown
from my_trader_pkg.ipc import messages
from my_trader_pkg.ipc.strategy_protocol import (
    AccountBalancePayload,
    BarPayload,
    CancelIntentPayload,
    InstrumentMetaPayload,
    OrderIntentPayload,
    OrderResultPayload,
    PositionSyncPayload,
    QueryPositionPayload,
    QuoteFeedPayload,
)
from my_trader_pkg.adapters.nautilus_to_wire import nt_order_event_to_wire
from my_trader_pkg.common.nt_event_utils import nt_event_to_dict

if TYPE_CHECKING:
    from my_trader_pkg.ipc.strategy_server import StrategyIPCServer

logger = logging.getLogger(__name__)


def _order_intent_fail(intent_ref: Any, error: str) -> dict[str, Any]:
    """失败回执必须带回 intent_id，否则 Worker 无法释放 pending。"""
    if isinstance(intent_ref, dict):
        intent_id = str(intent_ref.get("intent_id") or "")
    else:
        intent_id = str(intent_ref or "")
    ack: dict[str, Any] = {"success": False, "error": error}
    if intent_id.strip():
        ack["intent_id"] = intent_id
    return ack


_NAUTILUS_OK = False
_NT_STRATEGY_BASE: type = object
_NT_STRATEGY_CONFIG: type | None = None
_NT_BAR_TYPE: type | None = None
_NT_INSTRUMENT_ID: type | None = None
_NT_ORDER_SIDE: type | None = None
_NT_TIME_IN_FORCE: type | None = None
_NT_CLIENT_ORDER_ID: type | None = None

try:
    from nautilus_trader.config import StrategyConfig as _NT_STRATEGY_CONFIG
    from nautilus_trader.model import BarType as _NT_BAR_TYPE
    from nautilus_trader.model import OrderSide as _NT_ORDER_SIDE
    from nautilus_trader.model import TimeInForce as _NT_TIME_IN_FORCE
    from nautilus_trader.model import ClientOrderId as _NT_CLIENT_ORDER_ID
    from nautilus_trader.model import InstrumentId as _NT_INSTRUMENT_ID
    from nautilus_trader.trading import Strategy as _StrategyBase

    _NT_STRATEGY_BASE = _StrategyBase
    _NAUTILUS_OK = True
except ImportError:
    logger.debug("bridge: nautilus 不可用, 占位基类: %r", _NAUTILUS_OK, exc_info=True)


import contextlib

from my_trader_pkg.adapters.common.safe_parse import safe_float as _parse_money_float
from my_trader_pkg.common.quote_utils import safe_float as _safe_float
from my_trader_pkg.common.quote_utils import safe_int as _safe_int


def _event_to_dict(event: Any) -> dict[str, Any]:
    """NT 事件 → dict. 委托给 nt_event_utils.nt_event_to_dict."""
    return nt_event_to_dict(event)


def _now_ns() -> int:
    return clock.wall_ns()


def _money_to_float(balance: Any, *attrs: str) -> float:
    """NT AccountBalance 显式字段取值（DQ-XTA-2 去 duck-chain）.

    按 ``attrs`` 顺序取第一个有效非负 Money 字段，合法零余额不得回退；
    不再用 ``or`` 链把不同语义字段（free/cash/total）混为一个回退桶。
    """
    for attr in attrs:
        obj = getattr(balance, attr, None)
        if obj is None:
            continue
        val = obj.as_double() if hasattr(obj, "as_double") else obj
        if type(val) is float:
            if val >= 0 and math.isfinite(val):
                return val
            continue
        if val is False:
            continue
        f = _parse_money_float(val, -1.0, reject_bool=False)
        if f >= 0:
            return f
    return 0.0


# ────────────────────────────────────────────────────────────
# StrategyBridgeActor
# ────────────────────────────────────────────────────────────


class StrategyBridgeActor(_NT_STRATEGY_BASE):
    def __new__(
        cls,
        server: StrategyIPCServer | None = None,
        *,
        skip_nt_subscribe: bool = False,
    ) -> StrategyBridgeActor:
        # ``server`` 默认 None 仅为保住「仓内 15+ 处单测/压测 helper 用
        # ``__new__`` 绕过 ``__init__``」的类级契约（见下方类级默认值注释）；
        # 生产构造仍走 ``__init__``，server 在那里仍是必填。
        return super().__new__(cls)

    """NT 端 ↔ Strategy Worker 进程的桥.

    使用方式（HFT Engine 启动流程）::

        server = StrategyIPCServer(default_strategy_socket_path())
        await server.start()

        bridge = StrategyBridgeActor(server)
        node.add_strategy(bridge)
        ...
        node.run()
    """

    # IPC-SP1 补完 (2026-08-29): per-worker factory 状态。类属性仅兜单测
    # ``__new__`` 绕过 ``__init__`` 的构造路径(可变默认禁止共享 → None + 惰性建)。
    _worker_factories: dict[str, Any] | None = None
    _worker_sid_map: dict[str, str] | None = None
    _position_lock = threading.RLock()
    _position_stream_id = ""
    _position_sequence = 0
    _worker_tag_seq: int = 0
    _trader_id_ref: Any = None
    _clock_ref: Any = None
    # SB-01 修复 (2026-09-17): `_safe_broadcast` 的 loop 句柄与失败计数同样给
    # 类级默认值 —— 仓内 15+ 处单测/压测 helper 用 ``__new__`` 绕过 ``__init__``,
    # 类级兜底可避免逐个 helper 补字段（漏一处即 AttributeError 崩）。
    # ``_bind_loop()`` 在 on_start 内覆盖为真实 loop。
    _loop_ref: Any = None
    _loop_thread_id: int | None = None
    _broadcast_dispatch_failures: int = 0
    # 独立盲审修正: ``_broadcast_failure_causes`` 与 ``_inflight_broadcasts``
    # 同样必须有**可用**的类级兜底 —— 否则 ``__new__`` 绕过 ``__init__`` 的
    # helper 一旦触发留痕路径就会 AttributeError。可变默认值禁止共享，
    # 故类级给 None + 惰性访问器（见 _inflight() / _causes()）。
    _broadcast_failure_causes: dict[str, int] | None = None
    _inflight_broadcasts: set[Any] | None = None
    # loop 存在但停滞（在途任务无限积压）的判定阈值。稳态在途应远小于此值；
    # 超阈值即认为 loop 未在消耗任务（详见 broadcast_health）。
    _INFLIGHT_STALL_THRESHOLD: int = 5000
    # ── SB-03 语义更正 (2026-09-18 实证) ────────────────────────────────
    # 桥**只**为「远程 Worker 经 ``_handle_order_intent`` 下的单」负责回报路由。
    # 进程内策略（MC 五户 ``momentum_confirm``）自己调 NT ``submit_order``，
    # 从不发 ``CMD_ORDER_INTENT`` ⇒ 映射表**天然为空**，其订单事件的 intent_id
    # 必然解析不出。旧实现把这类事件一律记 ERROR 并计入 ``dispatch_failures``，
    # 导致纯进程内部署下 ``broadcast_health().healthy`` **恒为 False** ——
    # 恒红的健康指标等于没有指标（S5：闸门失效必须报警，而非常年狼来了）。
    #
    # 现按「该 coid 是否曾属本桥」×「是否存在 Worker 消费者」四分类，且
    # **任何分类都留痕**（S3 禁止静默跳过 —— 跳过 ≠ 成功），只是非缺陷类
    # 走独立分桶、不进 ``dispatch_failures``（该计数器语义 = 真缺陷数）。
    # 「曾属本桥」与「已终结」两张表都必须**有界**，防无界增长（P1-1 泄漏面）。
    _owned_coids: dict[str, None] | None = None
    _completed_coids: dict[str, None] | None = None
    _benign_skips: dict[str, int] | None = None
    _COID_REGISTRY_CAPACITY: int = 5000

    def _owned(self) -> dict[str, None]:
        """惰性取「曾属本桥」coid 登记表（``__new__`` 路径下自动补齐）.

        语义 = 该 client_order_id 在**本实例**上被 ``_handle_order_intent``
        登记过映射。是「登记后被清（真缺陷）」与「从未登记（设计边界）」
        的唯一判据。dict 保序，超容量按 FIFO 淘汰最老键。
        """
        cur = self.__dict__.get("_owned_coids")
        if not isinstance(cur, dict):
            cur = {}
            self.__dict__["_owned_coids"] = cur
        return cur

    def _completed(self) -> dict[str, None]:
        """惰性取「已终结（映射已清）」coid 登记表.

        终态事件会主动清 coid→intent 映射（防无界增长）。此后若再有
        迟到/重复事件抵达，它虽「曾属本桥」但已合法终结 ⇒ 属良性，
        不得误判为「映射被过早清理」。
        """
        cur = self.__dict__.get("_completed_coids")
        if not isinstance(cur, dict):
            cur = {}
            self.__dict__["_completed_coids"] = cur
        return cur

    def _benign(self) -> dict[str, int]:
        """惰性取「非缺陷跳过」分桶计数（按 reason 分桶，供健康快照聚合）.

        与 ``_causes()`` 分开存放是刻意的：``_causes()`` 全部计入
        ``dispatch_failures``（真缺陷），本表**不计入** —— 否则又回到
        「恒红指标」。但必须可见，否则就是静默跳过。
        """
        cur = self.__dict__.get("_benign_skips")
        if not isinstance(cur, dict):
            cur = {}
            self.__dict__["_benign_skips"] = cur
        return cur

    def _registry_add(self, reg: dict[str, None], key: str) -> None:
        """有界登记：已存在则不重复；超容量 FIFO 淘汰最老键."""
        if not key or key in reg:
            return
        reg[key] = None
        while len(reg) > self._COID_REGISTRY_CAPACITY:
            reg.pop(next(iter(reg)))

    def _mark_owned(self, client_order_id: str) -> None:
        """登记「该 coid 曾属本桥」（``_handle_order_intent`` 内调用）."""
        self._registry_add(self._owned(), client_order_id)

    def _mark_completed(self, client_order_id: str) -> None:
        """登记「该 coid 的映射已合法清理」（``_cleanup_intent_mapping`` 内调用）."""
        self._registry_add(self._completed(), client_order_id)

    def _note_benign_skip(self, reason: str) -> None:
        """记录一次非缺陷跳过（可见但不计入 dispatch_failures）."""
        benign = self._benign()
        benign[reason] = benign.get(reason, 0) + 1

    def _consumer_count(self) -> int | Unknown:
        """当前可接收订单回报的 Worker 会话数（0 = 无消费者）.

        判据来源：``StrategyIPCServer.worker_count`` —— 仅在 Worker 完成
        socket 握手时递增（见 ``strategy_server`` 的 ``worker connected``）。
        引擎内策略（MC 五户）不建立会话，故恒为 0。

        用 ``getattr`` 兜底：单测/压测里的 fake server 往往没有该属性，
        缺失时按 0 处理（= 无消费者 = 进程内场景），与真实 MC 语义一致。

        三态（``common/unknown.py`` 权威）：``worker_count`` 的**属性访问器
        自身抛异常**时返回 ``Unknown`` —— 这是「消费者数不可知」，**不得**折叠成
        ``0``：``_classify_unresolved`` 把 ``0`` 读作「无消费者 = 引擎内策略自己
        下的单 = 良性不计数」，一旦把「读炸了」当成 ``0``，真实的路由缺陷
        （映射被过早清理 / 有消费者却未登记）就被洗成 benign，健康判据失效。
        """
        try:
            n = getattr(self._server, "worker_count", 0)
        except Exception as exc:  # pragma: no cover - 属性访问器自身抛异常
            logger.error(
                "BridgeActor: worker_count 读取异常（消费者数不可知，"
                "将由 _classify_unresolved 按 fail-closed 归类）: %s",
                exc,
            )
            return Unknown(f"worker_count 读取异常: {type(exc).__name__}: {exc}")
        return n if isinstance(n, int) and n > 0 else 0

    def _classify_unresolved(self, client_order_id: str) -> tuple[str, bool]:
        """把「intent_id 解析不出」细分，返回 ``(归类, 是否非缺陷)``.

        SB-03 语义更正 (2026-09-18)。四分类的判据与含义：

        ==========================  ======  ==============================================
        归类                        非缺陷  含义 / 处置
        ==========================  ======  ==============================================
        ``completed_order``         是      曾属本桥且已合法终结（终态时映射按设计已清），
                                            本事件属迟到/重复 ⇒ 良性，不进 dispatch_failures
        ``local_strategy_order``    是      从未属本桥，且**无 Worker 消费者** ⇒ 引擎内策略
                                            自己下的单，桥从不负责其回报路由（MC 五户形态）
        ``mapping_evicted``         否      曾属本桥、尚未终结却查不到 ⇒ **真缺陷**：映射被
                                            过早清理，Worker 会永久等不到回报
        ``intent_unresolved``       否      从未属本桥，但**存在 Worker 消费者** ⇒ 有消费者
                                            却未登记其订单 ⇒ **真异常**（须与 SB-04 配对排查）
        ==========================  ======  ==============================================

        判据互斥且有序：先判「已终结」（``completed ⊂ owned``，必须先判），
        再判「曾属本桥」，最后才用消费者数区分「进程内」与「真异常」。

        fail-closed 补充（三态收敛）：消费者数**不可知**（``_consumer_count``
        返回 ``Unknown``）时**不得**判为 ``local_strategy_order``（良性、不计数）
        ——「查不到消费者」不等于「没有消费者」，把前者当后者正是「真缺陷被洗成
        benign」的形态。此时按 ``intent_unresolved``（真异常、进 dispatch_failures）
        上报，让健康判据可见。
        """
        if client_order_id in self._completed():
            return "completed_order", True
        if client_order_id in self._owned():
            return "mapping_evicted", False
        consumers = self._consumer_count()
        if is_unknown(consumers):
            logger.error(
                "BridgeActor: 消费者数不可知 (%s) → 按「有消费者」fail-closed 归类为 "
                "intent_unresolved，禁止洗成 benign local_strategy_order (coid=%s)",
                consumers.reason,
                client_order_id,
            )
            return "intent_unresolved", False
        if consumers == 0:
            return "local_strategy_order", True
        return "intent_unresolved", False

    def _inflight(self) -> set[Any]:
        """惰性取在途集合 —— ``__new__`` 路径下自动补齐（独立盲审 P2）。

        逐实例判断 ``isinstance(..., set)``：若实例属性缺失或是类级 None，
        就地建一个挂到实例上（**不写类级**，避免跨实例共享）。
        """
        cur = self.__dict__.get("_inflight_broadcasts")
        if not isinstance(cur, set):
            cur = set()
            self.__dict__["_inflight_broadcasts"] = cur
        return cur

    def _causes(self) -> dict[str, int]:
        """惰性取失败原因分桶 —— 同上（独立盲审 P2）."""
        cur = self.__dict__.get("_broadcast_failure_causes")
        if not isinstance(cur, dict):
            cur = {}
            self.__dict__["_broadcast_failure_causes"] = cur
        return cur

    def __init__(
        self,
        server: StrategyIPCServer,
        *,
        skip_nt_subscribe: bool = False,
    ) -> None:
        """
        Parameters
        ----------
        skip_nt_subscribe : bool
            True 时不调用 NT ``subscribe_bars`` / ``subscribe_quote_ticks`` ——
            仅更新 server 端订阅记录（让 broadcast 仍按订阅过滤），用于 fake_quotes
            等无 NT data client 的场景，避免 NT DataEngine 内部 logger.error 噪声.
        """
        if _NAUTILUS_OK:
            if _NT_STRATEGY_CONFIG is None:
                raise RuntimeError("NT StrategyConfig 不可用: _NT_STRATEGY_CONFIG 为 None")
            super().__init__(config=_NT_STRATEGY_CONFIG())
        self._position_lock = threading.RLock()
        self._position_stream_id = uuid.uuid4().hex
        self._position_sequence = 0
        self._server = server
        self._skip_nt_subscribe = skip_nt_subscribe
        self._intent_to_coid: dict[str, str] = {}
        self._coid_to_intent: dict[str, str] = {}
        self._intent_to_strategy: dict[str, str] = {}
        # SB-03 语义更正 (2026-09-18): 两张有界登记表 + 非缺陷跳过分桶。
        # 详见类级声明处注释（_owned_coids / _completed_coids / _benign_skips）。
        self._owned_coids: dict[str, None] = {}
        self._completed_coids: dict[str, None] = {}
        self._benign_skips: dict[str, int] = {}
        # IPC-SP1 补完 (2026-08-29 24h 审计): per-worker OrderFactory。
        # 桥自己 order_factory 产的订单 strategy_id 恒为桥 id (默认
        # "StrategyBridgeActor-001"), NT fill/position 从订单继承该 id →
        # Worker 侧 _positions_by_strategy 键恒为桥 id, own_net_position /
        # snapshot(self.name) 恒 miss (own 视图全体失明)。为每个 worker 策略
        # 建独立 factory, 订单/成交/持仓的 strategy_id 才归属 worker。
        self._worker_factories = {}
        self._worker_sid_map = {}  # NT sid 串(如 name-W1) → worker 名
        self._worker_tag_seq = 0
        # per-worker factory 构造所需 NT 只读属性的普通引用(同 _cache_ref 模式)
        self._trader_id_ref: Any = None
        self._clock_ref: Any = None
        self._subscribed_bar_types: set[str] = set()
        self._instrument_id_cache: dict[str, Any] = {}
        self._bar_type_cache: dict[str, Any] = {}
        self._wired = False

        # NT 把 ``msgbus`` / ``cache`` / ``order_factory`` / ``portfolio`` 等定义为
        # cython readonly 属性槽位（生产时由 NT 内部组件 register 阶段注入）.
        # 我们额外保留一份普通 Python 引用，便于：
        # 1. on_start 时一次性 snapshot，避免重复 getattr
        # 2. 单测可以直接 setattr 这些 ``_*_ref`` 字段注入 mock，绕开 cython 限制
        self._msgbus_ref: Any = None
        self._cache_ref: Any = None
        self._order_factory_ref: Any = None
        self._portfolio_ref: Any = None
        # 测试 / 单元运行时可以直接覆盖下面这两个 callable，避开 NT 真实下单
        self._submit_order_call: Any = None
        self._cancel_order_call: Any = None
        self._subscribe_bars_call: Any = None
        self._subscribe_quote_ticks_call: Any = None
        # 鲁棒性加固：fire-and-forget broadcast 任务的强引用集合.
        # 旧实现 ``loop.create_task(awaitable)`` 不持引用 → asyncio 文档明确警告
        # 任务可能被 GC 提前清理（"Important: Save a reference to the result of
        # this function, to avoid a task disappearing mid-execution"）.
        # 用 set + done callback 自动清理，零内存增长.
        self._inflight_broadcasts = set()
        # 独立盲审修正: 按 cause 分桶的失败计数（详见 broadcast_health）.
        self._broadcast_failure_causes: dict[str, int] = {}

        # 策略热加载/卸载转发：探针（外部 client）发 cmd_load_strategy /
        # cmd_unload_strategy 到 Engine，Engine 转发至目标 Worker session，
        # Worker 执行后回 cmd_*_ack（payload 带 forward_id），Engine 据此 resolve
        # 对应 future 并把 ack relay 给原请求方。key=forward_id, value=future。
        # 关联用 payload 里的 forward_id（而非 message_id）—— 这样 EventHandler
        # 签名保持 2-arg (msg_type, payload) 不变，零侵入既有 40+ 调用方。
        self._pending_forwards: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._business_events: Any = None

    def set_business_events(self, delivery: Any) -> None:
        """接入正式业务事实源，供订单意图和重连结果恢复使用。"""
        if delivery is None:
            raise ValueError("business event delivery 不得为空")
        self._business_events = delivery
        sid_map = self.__dict__.get("_worker_sid_map")
        if not isinstance(sid_map, dict):
            sid_map = {}
            self._worker_sid_map = sid_map
        for nt_sid, owner in delivery.list_state("worker-owner-map").items():
            if isinstance(owner, dict) and owner.get("strategy_name"):
                sid_map[str(nt_sid)] = str(owner["strategy_name"])

    def _query_order_results(
        self, worker_id: str, intent_ids: tuple[str, ...] | list[str]
    ) -> dict[str, Any]:
        """从耐久订单事实恢复 Worker 尚未确认的订单结果。"""
        del worker_id  # 恢复允许 Worker 重连后更换进程标识。
        delivery = self.__dict__.get("_business_events")
        if delivery is None:
            return {"order_results": [], "unknown_intent_ids": list(intent_ids)}
        results: list[dict[str, Any]] = []
        unknown: list[str] = []
        source = getattr(delivery, "source", None)
        for intent_id in intent_ids:
            state = delivery.load_state("worker-order-intents", intent_id)
            if not isinstance(state, dict):
                unknown.append(intent_id)
                continue
            client_order_id = str(state.get("client_order_id") or "")
            if not client_order_id:
                unknown.append(intent_id)
                continue
            found = False
            for event in delivery.order_events_all(client_order_id):
                data = _event_to_dict(event)
                wire = (
                    source.order_wire(event) if source is not None else nt_order_event_to_wire(data)
                )
                if wire is None:
                    continue
                found = True
                status = str(wire.get("status") or "") or self._extract_order_status(event, data)
                results.append(
                    self._build_order_result_payload(
                        event, data, intent_id, client_order_id, status
                    ).to_dict()
                )
            if not found:
                unknown.append(intent_id)
        return {"order_results": results, "unknown_intent_ids": unknown}

    def _build_order_result_payload(
        self,
        event: Any,
        data: dict[str, Any],
        intent_id: str,
        client_order_id: str,
        status: str,
    ) -> OrderResultPayload:
        """统一构造正式订单回执：实时推送与重连恢复必须同身份、同口径.

        ``order_wire`` 的累计口径会被 Worker 视为与已消费回执不同的内容，且
        ``event_id`` 是 Worker 去重与重连比对的唯一身份；故恢复回包按实时路径
        的事件级口径重建并补上 ``event_id``，两侧 canonical 才能一致。
        """
        return OrderResultPayload(
            intent_id=intent_id,
            venue_order_id=str(data.get("venue_order_id", "") or data.get("venueOrderId", "")),
            client_order_id=client_order_id,
            status=status,
            filled_quantity=_safe_int(data.get("last_qty", 0) or data.get("filled_qty", 0)),
            avg_fill_price=_safe_float(
                data.get("last_px", 0)
                or data.get("avg_fill_px", 0)
                or data.get("avg_px", 0)
                or data.get("avg_px_open", 0)
            ),
            rejection_reason=str(data.get("reason", "")),
            timestamp_ns=_safe_int(data.get("ts_event", 0)) or _now_ns(),
            event_id=str(data.get("event_id", "") or getattr(event, "event_id", "")),
        )

    # ── 生命周期 ───────────────────────────────────────────────

    def on_start(self) -> None:
        if not _NAUTILUS_OK:
            logger.warning("NautilusTrader 不可用，StrategyBridgeActor 退化为 no-op")
            return
        # NT 真实环境下，register 完成后 msgbus / cache / order_factory 已注入
        # 到父类（cython 属性）.我们 snapshot 引用到普通字段，便于后续访问.
        self._msgbus_ref = getattr(self, "msgbus", None)
        self._cache_ref = getattr(self, "cache", None)
        self._order_factory_ref = getattr(self, "order_factory", None)
        self._portfolio_ref = getattr(self, "portfolio", None)
        self._trader_id_ref = getattr(self, "trader_id", None)
        self._clock_ref = getattr(self, "clock", None)
        self._submit_order_call = self.submit_order
        self._cancel_order_call = self.cancel_order
        self._subscribe_bars_call = self.subscribe_bars
        # rc7: subscribe_quote_ticks 已改名 subscribe_quotes（单 instrument_id 同签名）。
        self._subscribe_quote_ticks_call = getattr(self, "subscribe_quotes", None)
        # SB-01 修复 (2026-09-17): 在 on_start 内快照当前事件循环 —— NT 回调
        # 可能来自非 asyncio 线程（如 xtquant 行情线程、Rust FFI 回调线程），
        # 届时 ``asyncio.get_running_loop()`` 必然抛 RuntimeError.
        self._bind_loop()
        self._wire_msgbus()
        self._wire_server_handlers()
        # Phase 4a：主动推一轮 instrument_meta + account_balance（NT cache 已就绪）
        self._push_all_instrument_meta()
        self._push_all_account_balances()
        self._wired = True
        logger.info("StrategyBridgeActor on_start: msgbus + server handlers 已连线")

    def on_stop(self) -> None:
        if not _NAUTILUS_OK or not self._wired:
            return
        self._unwire_msgbus()
        # 独立盲审修正 (2026-09-17, P2): 停机后 loop 即将关闭，若不清掉句柄，
        # 残余回调会落到「无可用事件循环」兜底分支并递增 dispatch_failures，
        # 在停机窗口制造噪声告警（掩盖真实故障）。此处显式置空。
        self._loop_ref = None
        self._loop_thread_id = None
        self._wired = False
        logger.info("StrategyBridgeActor on_stop")

    # ── NT MessageBus 订阅 ───────────────────────────────────

    def _wire_msgbus(self) -> None:
        msgbus = self._msgbus_ref
        if msgbus is None:
            logger.warning("BridgeActor: msgbus 不可用，跳过订阅（test/no-NT 场景）")
            return
        try:
            msgbus.subscribe(topic="events.order.*", handler=self._on_order_event)
            msgbus.subscribe(topic="events.position.*", handler=self._on_position_event)
            msgbus.subscribe(topic="events.account.*", handler=self._on_account_event)
        except Exception as e:
            logger.warning("BridgeActor: 订阅 NT MessageBus 失败: %s", e)

    def _unwire_msgbus(self) -> None:
        msgbus = self._msgbus_ref
        if msgbus is None:
            return
        for topic, handler in (
            ("events.order.*", self._on_order_event),
            ("events.position.*", self._on_position_event),
            ("events.account.*", self._on_account_event),
        ):
            with contextlib.suppress(Exception):
                msgbus.unsubscribe(topic=topic, handler=handler)

    # ── NT 事件 → IPC 推送 ────────────────────────────────────

    def _on_order_event(self, event: Any) -> None:
        data: dict[str, Any] = {}
        try:
            data = _event_to_dict(event)
            client_order_id = str(data.get("client_order_id", "") or data.get("clientOrderId", ""))
            if not client_order_id:
                # SB-02 修复 (2026-09-17): 原先此处直接 ``return`` —— 零日志、零计数，
                # 订单事件**在抵达 _safe_broadcast 之前**就被静默吞掉，与 SB-01
                # (广播派发静默丢弃) 是两个独立的静默出口。走到这里的订单事件
                # 一定携带 NT Order 语义（缺 coid 属异常形态），必须留痕。
                self._note_broadcast_dispatch_failure(
                    "订单事件缺 client_order_id → 无法广播（event=%s, keys=%s）",
                    type(event).__name__,
                    sorted(data.keys()),
                    cause="coid_missing",
                    level=logging.ERROR,
                )
                return
            business_events = self.__dict__.get("_business_events")
            if business_events is not None:
                business_events.record(event, replayed=False)
            intent_id = self._coid_to_intent.get(client_order_id, "")
            if not intent_id and business_events is not None:
                for candidate, state in business_events.list_state("worker-order-intents").items():
                    if (
                        isinstance(state, dict)
                        and str(state.get("client_order_id") or "") == client_order_id
                    ):
                        intent_id = str(candidate)
                        self._intent_to_coid[intent_id] = client_order_id
                        self._coid_to_intent[client_order_id] = intent_id
                        self._intent_to_strategy[intent_id] = str(state.get("strategy_id") or "")
                        self._mark_owned(client_order_id)
                        break
            status = self._extract_order_status(event, data)
            if status == "FILLED" and self._cache_ref is not None:
                status = self._refine_filled_status(client_order_id, status)
            payload = self._build_order_result_payload(
                event, data, intent_id, client_order_id, status
            )
            target_worker = None
            if intent_id and status in ("FILLED", "REJECTED", "CANCELED", "EXPIRED"):
                self._cleanup_intent_mapping(intent_id, client_order_id)
            elif not intent_id:
                # SB-03/SB-04 修复 (2026-09-17): intent_id 解析不出来 —— Worker 端
                # ``_pending_intents.get("")`` → None、
                # ``_lookup_strategy_by_intent("")`` → None（intent_id 无 "-" 直接
                # return None），于是**既不调策略 on_order_result、也不留任何日志**，
                # 策略永久等不到该状态更新（=「订单无回报」）。
                #
                # 独立盲审修正 (2026-09-17): 原先只覆盖四个终态，漏了
                # SUBMITTED / ACCEPTED / PARTIALLY_FILLED / UNKNOWN 等中间态 ——
                # 这些状态在 Worker 侧**同样**必然路由失败且同样静默，只是
                # 后果略轻（pending 不会被误释放）。判定改为「只要 intent_id
                # 为空就留痕」，与 SB-04 的「None 即留痕」口径对齐。
                #
                # 分级：终态 → ERROR（策略永久等不到终局，业务后果重）；
                # 中间态 → WARNING（仍可被后续终态事件补救）。
                # **并且必须清掉 coid→intent 映射** —— 否则无映射的订单事件
                # 会让 ``_coid_to_intent`` 无界增长（独立盲审 P1-1 实测 5000 条
                # 终态事件残留 5000 项）。``_cleanup_intent_mapping("", coid)``
                # 对空 intent_id 安全（只 pop coid）。
                #
                # ★ SB-03 语义更正 (2026-09-18 实证，MC 五户 39 条现场) ──────
                # 上面「策略永久等不到该状态更新」的前提是**存在 Worker 消费者**。
                # 若本引擎根本没有 Worker 会话（引擎内策略部署形态，如 MC 五户
                # ``momentum_confirm`` 直接调 NT ``submit_order``），则：
                #   ① 该订单从来不属于本桥（桥的映射只由 ``_handle_order_intent``
                #      登记，而进程内策略从不发 ``CMD_ORDER_INTENT``）；
                #   ② 即便广播出去也**没有任何消费者**（``worker_count == 0``）。
                # 此时记 ERROR 并计入 ``dispatch_failures`` 是**假红**：它使
                # ``broadcast_health().healthy`` 恒为 False（恒红指标 = 没有指标），
                # 且把真正的新缺陷淹没在噪声里。现货证据：09-18 五户 39 条全部
                # 此类，而同期 13 笔成交经 NT 原生 ``on_event`` **全部落账**
                # （1/2/3/3/3+... 即账户 1/2/3/4/5 = 1/2/3/3/4），功能零损失。
                # 故改为先分类，再决定「留痕级别 + 是否计数」。
                is_terminal = status in ("FILLED", "REJECTED", "CANCELED", "EXPIRED")
                cause, benign = self._classify_unresolved(client_order_id)
                if benign:
                    # 非缺陷但仍**必须留痕**（S3：禁止静默跳过 —— 跳过 ≠ 成功）。
                    # 计数进独立分桶，不进 ``dispatch_failures``（该计数器语义
                    # 已收窄为「真缺陷数」，健康判据才能重新可用）。
                    self._note_benign_skip(cause)
                    logger.debug(
                        "BridgeActor: 订单事件无需桥路由，按设计跳过"
                        "（coid=%s, status=%s, 归类=%s, Worker 会话=%s）",
                        client_order_id,
                        status,
                        cause,
                        # 展示类: 消费者数不可知时落占位 "--"，禁止打成 0
                        # （0 会被读成「确定无消费者」，与不可知混淆）。
                        display(self._consumer_count()),
                    )
                    self._cleanup_intent_mapping("", client_order_id)
                    # 无消费者 ⇒ 广播必然空转（且载荷 intent_id 为空、Worker
                    # 侧必路由失败），直接返回，不再产生无意义 IPC 投递。
                    return
                self._note_broadcast_dispatch_failure(
                    "订单%s无法解析 intent_id → Worker 将丢弃该回报"
                    "（coid=%s, status=%s, 映射表大小=%d, 归类=%s）",
                    "终态" if is_terminal else "状态",
                    client_order_id,
                    status,
                    len(self._coid_to_intent),
                    cause,  # 第 5 个格式参数：填进 msg 的「归类=%s」
                    # 同一归类同时作为计数分桶键（关键字参数，不占 *arg）——
                    # 位置 `cause` 被 ``*arg`` 吸收为格式参数，二者角色不同，
                    # 非重复传参（见 ``_note_broadcast_dispatch_failure`` 签名）。
                    cause=cause,
                    level=logging.ERROR if is_terminal else logging.WARNING,
                )
                self._cleanup_intent_mapping("", client_order_id)
            self._safe_broadcast(
                self._server.broadcast_order_result(payload, target_worker=target_worker)
            )
        except Exception:
            logger.exception("BridgeActor: 处理订单事件异常")
            # DN-v9 修复: 异常时通知 Worker 一个 ERROR 状态的 OrderResult,
            # 避免 Worker 永远等待该订单状态更新而导致持仓视图不一致
            try:
                client_order_id = str(
                    data.get("client_order_id", "") or data.get("clientOrderId", "")
                )
                intent_id = self._coid_to_intent.get(client_order_id, "")
                error_payload = OrderResultPayload(
                    intent_id=intent_id,
                    venue_order_id="",
                    client_order_id=client_order_id,
                    status="ERROR",
                    filled_quantity=0,
                    avg_fill_price=0.0,
                    rejection_reason="BridgeActor 内部异常,订单状态未知",
                    timestamp_ns=_now_ns(),
                )
                if intent_id:
                    self._cleanup_intent_mapping(intent_id, client_order_id)
                self._safe_broadcast(
                    self._server.broadcast_order_result(error_payload, target_worker=None)
                )
            except Exception:
                logger.exception("BridgeActor: 发送异常通知也失败")

    def _on_account_event(self, event: Any) -> None:
        try:
            payload = self._account_to_payload(event)
            if payload is not None:
                self._safe_broadcast(self._server.broadcast_account_balance(payload))
        except Exception:
            logger.exception("BridgeActor: 处理账户事件异常")

    def _on_position_event(self, event: Any) -> None:
        try:
            data = _event_to_dict(event)
            instrument_id = str(data.get("instrument_id", "") or data.get("instrumentId", ""))
            if not instrument_id:
                # 同型补修 (2026-09-17, 独立盲审发现): 这是 SB-02 在**持仓侧**
                # 的孪生体 —— 持仓帧同样在抵达 _safe_broadcast 之前静默丢弃。
                # 持仓视图不同步会直接导致策略按错误仓位下单，后果不比订单
                # 回报丢失轻，故一并补留痕。
                self._note_broadcast_dispatch_failure(
                    "持仓事件缺 instrument_id → 无法广播（event=%s, keys=%s）",
                    type(event).__name__,
                    sorted(data.keys()),
                    cause="position_frame_invalid",
                    level=logging.ERROR,
                )
                return
            with self._position_lock:
                if not self._position_stream_id:
                    self._position_stream_id = uuid.uuid4().hex
                self._position_sequence += 1
                payload = PositionSyncPayload(
                    instrument_id=instrument_id,
                    account_id=str(data.get("account_id", "") or data.get("accountId", "")),
                    # IPC-SP1: NT PositionEvent.to_dict 已含 strategy_id, 透传使
                    # Worker 侧可按策略重建持仓视图(防跨策略串仓)。
                    # 归一: per-worker 工厂产出的 "{name}-W{n}" 还原为 worker 名,
                    # 与 Worker 侧 RemoteStrategy.name 分桶键对齐。
                    strategy_id=self._normalize_sid(str(data.get("strategy_id", "") or "")),
                    quantity=_safe_int(
                        data.get("net_qty", 0)
                        or data.get("signed_qty", 0)
                        or data.get("quantity", 0)
                    ),
                    avg_px=_safe_float(
                        data.get("avg_px_open", 0)
                        or data.get("avg_open_price", 0)
                        or data.get("avg_px", 0)
                    ),
                    realized_pnl=_safe_float(data.get("realized_pnl", 0)),
                    unrealized_pnl=_safe_float(data.get("unrealized_pnl", 0)),
                    position_stream_id=self._position_stream_id,
                    position_sequence=self._position_sequence,
                    timestamp_ns=_safe_int(data.get("ts_event", 0)) or _now_ns(),
                )
                self._safe_broadcast(self._server.broadcast_position_sync(payload))
        except Exception:
            logger.exception("BridgeActor: 处理持仓事件异常")

    def on_bar(self, bar: Any) -> None:
        """NT 默认 Strategy on_bar 回调 —— 自身订阅的 BarType 完成后触发."""
        if not _NAUTILUS_OK:
            return
        try:
            payload = self._bar_to_payload(bar)
            if payload is not None:
                self._safe_broadcast(self._server.broadcast_bar(payload))
        except Exception:
            logger.exception("BridgeActor: 处理 Bar 异常")

    def on_quote_tick(self, tick: Any) -> None:
        """NT Strategy on_quote_tick —— 自身订阅了 instrument_id 时触发."""
        if not _NAUTILUS_OK:
            return
        try:
            payload = self._quote_to_payload(tick)
            if payload is not None:
                self._safe_broadcast(self._server.broadcast_quote(payload))
        except Exception:
            logger.exception("BridgeActor: 处理 QuoteTick 异常")

    # ── StrategyIPCServer handler 注册 ───────────────────────

    def _wire_server_handlers(self) -> None:
        self._server.register_handler(messages.CMD_ORDER_INTENT, self._handle_order_intent)
        # 2026-08-21: worker 握手完成时重推 instrument_meta / account_balance ——
        # 修复 probe 连接晚于 on_start 一次性广播导致 meta 丢失的竞态
        # (xtquant_channel e2e 实测: 负载高时连接晚 2s → meta 30s 超时)。
        self._server.set_on_worker_ready(self._on_worker_ready)
        self._server.register_handler(messages.CMD_CANCEL_INTENT, self._handle_cancel_intent)
        self._server.register_handler(messages.CMD_QUERY_POSITION, self._handle_query_position)
        # CMD_SUBSCRIBE_BARS：在默认 handler 之上叠加：把订阅落实到 NT
        self._server.register_handler(messages.CMD_SUBSCRIBE_BARS, self._handle_subscribe_bars)
        self._server.register_handler(messages.CMD_SUBSCRIBE_QUOTES, self._handle_subscribe_quotes)
        # 策略热加载/卸载（探针 → Engine 转发至目标 Worker session）
        self._server.register_handler(messages.CMD_LOAD_STRATEGY, self._handle_load_strategy)
        self._server.register_handler(messages.CMD_UNLOAD_STRATEGY, self._handle_unload_strategy)
        # Worker 回的 ack：注册 handler 返回 None，抑制 Engine 自动 ack-of-ack。
        # 这些 handler 仅负责 resolve _pending_forwards 里对应的 future。
        self._server.register_handler(
            messages.ack_type_of(messages.CMD_LOAD_STRATEGY), self._handle_forwarded_load_ack
        )
        self._server.register_handler(
            messages.ack_type_of(messages.CMD_UNLOAD_STRATEGY),
            self._handle_forwarded_unload_ack,
        )

    # ── IPC 命令 handler ──────────────────────────────────────

    async def _handle_order_intent(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        try:
            intent = OrderIntentPayload.from_dict(payload)
        except Exception as e:
            return _order_intent_fail(payload, f"invalid intent payload: {e}")

        delivery = self.__dict__.get("_business_events")
        if delivery is not None:
            existing = delivery.load_state("worker-order-intents", intent.intent_id)
            if existing is not None:
                if (
                    not isinstance(existing, dict)
                    or existing.get("intent_payload") != intent.to_dict()
                ):
                    return _order_intent_fail(intent.intent_id, "intent 身份冲突")
                existing_coid = str(existing.get("client_order_id") or "")
                if not existing_coid:
                    return _order_intent_fail(intent.intent_id, "耐久意图缺少 client_order_id")
                self._intent_to_coid[intent.intent_id] = existing_coid
                self._coid_to_intent[existing_coid] = intent.intent_id
                self._intent_to_strategy[intent.intent_id] = intent.strategy_id
                self._mark_owned(existing_coid)
                return {
                    "success": True,
                    "intent_id": intent.intent_id,
                    "client_order_id": existing_coid,
                }

        # 2026-11-24 用户裁决：前端关注触发的运行期补注册合约只供行情、不可下单。
        # 在构单前拦：paper Sandbox 撮合不经柜台风控链，只能在此兜住。
        from my_trader_pkg.adapters.common.market_only_instruments import (
            is_market_only,
            market_only_reject_reason,
        )

        if is_market_only(intent.instrument_id):
            return _order_intent_fail(
                intent.intent_id, market_only_reject_reason(intent.instrument_id)
            )

        order = self._build_order(intent)
        if is_unknown(order):
            # 构造抛异常 ⇒ 原因不可知（旧实现与「cache 未就绪」共用 None，
            # 真实异常原因零留痕）。回执带上原因，Worker 侧可定位。
            logger.error(
                "BridgeActor: 构造 NT Order 异常 (intent=%s): %s", intent.intent_id, order.reason
            )
            return _order_intent_fail(
                intent.intent_id,
                f"无法构造 NT Order（内部异常）: {order.reason}",
            )
        if order is None:
            return _order_intent_fail(
                intent.intent_id,
                "无法构造 NT Order（cache 未就绪 / instrument 未注册 / 金额非法）",
            )

        try:
            client_order_id = str(order.client_order_id)
        except Exception:
            client_order_id = ""

        # 记录 intent ↔ client_order_id 双向映射
        if client_order_id:
            self._intent_to_coid[intent.intent_id] = client_order_id
            self._coid_to_intent[client_order_id] = intent.intent_id
            self._intent_to_strategy[intent.intent_id] = intent.strategy_id
            # SB-03 语义更正 (2026-09-18): 登记「该 coid 曾属本桥」——
            # 这是此后区分「登记后被清（真缺陷）」与「从未登记（进程内策略，
            # 设计边界）」的**唯一判据**，必须在写入映射的同时记账。
            self._mark_owned(client_order_id)

        submit = self._submit_order_call or getattr(self, "submit_order", None)
        if submit is None:
            self._cleanup_intent_mapping(intent.intent_id, client_order_id)
            return _order_intent_fail(intent.intent_id, "submit_order 不可用（BridgeActor 未启动）")
        try:
            submit(order)
        except Exception as e:
            self._cleanup_intent_mapping(intent.intent_id, client_order_id)
            logger.exception(
                "BridgeActor: submit_order 抛异常 (worker=%s intent=%s)",
                worker_id,
                intent.intent_id,
            )
            return _order_intent_fail(intent.intent_id, f"submit_order 异常: {e}")

        if delivery is not None:
            delivery.save_state(
                "worker-order-intents",
                intent.intent_id,
                {
                    "client_order_id": client_order_id,
                    "strategy_id": intent.strategy_id,
                    "worker_id": worker_id,
                    "intent_payload": intent.to_dict(),
                },
            )

        return {
            "success": True,
            "intent_id": intent.intent_id,
            "client_order_id": client_order_id,
        }

    async def _handle_cancel_intent(
        self, _worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        try:
            cancel = CancelIntentPayload.from_dict(payload)
        except Exception as e:
            return {"success": False, "error": f"invalid cancel payload: {e}"}

        coid_str = self._intent_to_coid.get(cancel.intent_id, "")
        if not coid_str:
            return {"success": False, "error": "未知 intent_id（已清理或从未提交）"}

        if not _NAUTILUS_OK or _NT_CLIENT_ORDER_ID is None:
            return {"success": False, "error": "nautilus_trader 不可用"}

        cache = self._cache_ref
        if cache is None:
            return {"success": False, "error": "NT cache 未就绪"}
        try:
            order = cache.order(_NT_CLIENT_ORDER_ID(coid_str))
        except Exception:
            order = None
        if order is None:
            return {"success": False, "error": "Order 在 NT cache 未找到"}

        cancel_fn = self._cancel_order_call or getattr(self, "cancel_order", None)
        if cancel_fn is None:
            return {"success": False, "error": "cancel_order 不可用"}
        try:
            cancel_fn(order)
            return {"success": True, "intent_id": cancel.intent_id}
        except Exception as e:
            return {"success": False, "error": f"cancel_order 异常: {e}"}

    async def _handle_query_position(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        try:
            query = QueryPositionPayload.from_dict(payload)
        except Exception as e:
            return {"success": False, "error": f"invalid query payload: {e}"}

        if not _NAUTILUS_OK:
            return {"success": False, "error": "nautilus_trader 不可用"}

        portfolio = self._portfolio_ref
        cache = self._cache_ref
        if portfolio is None or cache is None:
            return {"success": False, "error": "NT portfolio / cache 未就绪"}

        # 快照与事件共享发布序号；交易事件时间只供展示，不承担版本判断。
        with self._position_lock:
            sent = 0
            if not self._position_stream_id:
                self._position_stream_id = uuid.uuid4().hex
            snapshot_sequence = self._position_sequence
            snapshot_time = _now_ns()
            snapshot_rows: list[dict[str, Any]] = []
            try:
                for pos in cache.positions_open():
                    iid = str(pos.instrument_id)
                    if query.instrument_ids and iid not in query.instrument_ids:
                        continue
                    from my_trader_pkg.position.portfolio_access import _safe_net_qty

                    _signed_qty = _safe_net_qty(pos, strict=True)
                    # BUG-008 修复: NT Position.unrealized_pnl 为 callable（需参考价），
                    # 不是可直接 safe_float 的数值属性。
                    _upnl_attr = getattr(pos, "unrealized_pnl", 0)
                    if callable(_upnl_attr):
                        _upnl_val = 0.0
                        try:
                            _qt = cache.quote(pos.instrument_id)
                            if _qt is not None:
                                _bid_price = getattr(_qt, "bid_price", None)
                                _ask_price = getattr(_qt, "ask_price", None)
                                # 多头优先 bid；空头优先 ask；任一缺失时双向降级。
                                if _signed_qty < 0:
                                    _ref_price = _ask_price or _bid_price
                                else:
                                    _ref_price = _bid_price or _ask_price
                                if _ref_price is not None:
                                    _upnl_money = _upnl_attr(_ref_price)
                                    _upnl_val = _safe_float(_upnl_money)
                        except Exception:
                            logger.debug("bridge: 引用价解析失败: %r", iid, exc_info=True)
                    else:
                        _upnl_val = _safe_float(_upnl_attr)
                    payload_dict = PositionSyncPayload(
                        instrument_id=iid,
                        account_id=str(getattr(pos, "account_id", "") or ""),
                        # IPC-SP1: NT Position 对象自带 strategy_id, 主动 query 同口径透传
                        # (归一对齐 Worker 侧分桶键, 见 _normalize_sid)。
                        strategy_id=self._normalize_sid(str(getattr(pos, "strategy_id", "") or "")),
                        quantity=_signed_qty,
                        avg_px=_safe_float(getattr(pos, "avg_px_open", 0)),
                        realized_pnl=_safe_float(getattr(pos, "realized_pnl", 0)),
                        unrealized_pnl=_upnl_val,
                        timestamp_ns=snapshot_time,
                        position_stream_id=self._position_stream_id,
                        position_sequence=snapshot_sequence,
                    ).to_dict()
                    # 主动 query 路径：直接推给请求 worker，不走订阅过滤
                    # （broadcast_position_sync 会按 subscribed_instruments 过滤，
                    #  请求侧未订阅的标的会被丢；query 语义是"全量拉"）
                    if query.snapshot_request_id:
                        snapshot_rows.append(payload_dict)
                        continue
                    session = self._server._sessions.get(worker_id)
                    if session is not None:
                        if not self._server._enqueue_to_session(
                            session, messages.EVT_POSITION_SYNC, payload_dict
                        ):
                            raise RuntimeError("持仓帧入队失败")
                        sent += 1
            except Exception as e:
                logger.exception("BridgeActor: 查询持仓异常")
                return {"success": False, "error": f"query 异常: {e}"}

            if query.snapshot_request_id:
                try:
                    order_recovery = self._query_order_results(worker_id, query.pending_intent_ids)
                except Exception as exc:
                    logger.exception("BridgeActor: 查询耐久订单结果异常")
                    return {"success": False, "error": f"订单恢复查询异常: {exc}"}
                return {
                    "success": True,
                    "snapshot_request_id": query.snapshot_request_id,
                    "snapshot_timestamp_ns": snapshot_time,
                    "positions": snapshot_rows,
                    "position_stream_id": self._position_stream_id,
                    "snapshot_sequence": snapshot_sequence,
                    **order_recovery,
                }
            return {"success": True, "sent": sent, "strategy_id": query.strategy_id}

    async def _handle_subscribe_bars(
        self, worker_id: str, msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        # 先调默认 handler 更新 server session 订阅
        ack = await self._server._default_subscribe_bars(worker_id, msg_id, payload)
        if not _NAUTILUS_OK:
            return ack
        bar_types = payload.get("bar_types") or []
        for bt_str in bar_types:
            self._ensure_subscribed_bar(str(bt_str))
        return ack

    async def _handle_subscribe_quotes(
        self, worker_id: str, msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        ack = await self._server._default_subscribe_quotes(worker_id, msg_id, payload)
        if not _NAUTILUS_OK:
            return ack
        iids = payload.get("instrument_ids") or []
        for iid_str in iids:
            self._ensure_subscribed_quote(str(iid_str))
        return ack

    # ── 策略热加载/卸载/查询 handler ────────────────────────────

    def _find_worker_session(self, exclude_worker_id: str) -> Any:
        """找到目标 Worker session（排除请求方）。

        探针（外部 client）与真实 Worker 都是 Engine strategy server 的 session；
        探针的 ``registered_strategies`` 为空且不注册策略。这里选第一个
        ``handshake_done`` 且 ``worker_id != exclude_worker_id`` 的 session。
        多 Worker 部署的精确路由（按 strategy_name 归属）是后续增强，当前
        单 Worker 部署下足够。
        """
        for wid, session in self._server._sessions.items():
            if wid == exclude_worker_id:
                continue
            if getattr(session, "handshake_done", False):
                return session
        return None

    async def _handle_load_strategy(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """转发 cmd_load_strategy 至目标 Worker session，等待 Worker ack 后 relay。

        流程：
        1. 找到目标 Worker session（排除请求方）
        2. 生成 forward_id，注册 pending future
        3. 把命令（payload 附加 forward_id）推给目标 session
        4. 等待 Worker 回 cmd_load_strategy_ack（带 forward_id）resolve future
        5. 返回 ack payload → Engine 自动 ack 给原请求方
        """
        target = self._find_worker_session(worker_id)
        if target is None:
            return {"success": False, "error": "no worker session available"}
        forward_id = messages.new_message_id()
        loop = asyncio.get_event_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending_forwards[forward_id] = fut
        forwarded_payload = dict(payload)
        forwarded_payload["forward_id"] = forward_id
        ok = self._server._enqueue_to_session(target, messages.CMD_LOAD_STRATEGY, forwarded_payload)
        if not ok:
            self._pending_forwards.pop(forward_id, None)
            return {"success": False, "error": "forward enqueue failed (queue full)"}
        try:
            ack = await asyncio.wait_for(fut, timeout=20.0)
        except TimeoutError:
            self._pending_forwards.pop(forward_id, None)
            return {"success": False, "error": "worker ack timeout"}
        return ack

    async def _handle_unload_strategy(
        self, worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """转发 cmd_unload_strategy 至目标 Worker session，等待 ack 后 relay。"""
        target = self._find_worker_session(worker_id)
        if target is None:
            return {"success": False, "error": "no worker session available"}
        forward_id = messages.new_message_id()
        loop = asyncio.get_event_loop()
        fut: asyncio.Future[dict[str, Any]] = loop.create_future()
        self._pending_forwards[forward_id] = fut
        forwarded_payload = dict(payload)
        forwarded_payload["forward_id"] = forward_id
        ok = self._server._enqueue_to_session(
            target, messages.CMD_UNLOAD_STRATEGY, forwarded_payload
        )
        if not ok:
            self._pending_forwards.pop(forward_id, None)
            return {"success": False, "error": "forward enqueue failed (queue full)"}
        try:
            ack = await asyncio.wait_for(fut, timeout=20.0)
        except TimeoutError:
            self._pending_forwards.pop(forward_id, None)
            return {"success": False, "error": "worker ack timeout"}
        return ack

    async def _handle_forwarded_load_ack(
        self, _worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Worker 回的 cmd_load_strategy_ack：resolve 对应 future，返回 None 抑制自动 ack。"""
        forward_id = str(payload.get("forward_id", ""))
        fut = self._pending_forwards.pop(forward_id, None)
        if fut is not None and not fut.done():
            fut.set_result(payload)
        return None

    async def _handle_forwarded_unload_ack(
        self, _worker_id: str, _msg_id: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Worker 回的 cmd_unload_strategy_ack：resolve 对应 future，返回 None 抑制自动 ack。"""
        forward_id = str(payload.get("forward_id", ""))
        fut = self._pending_forwards.pop(forward_id, None)
        if fut is not None and not fut.done():
            fut.set_result(payload)
        return None

    # ── 主动推送：on_start 时一次性推 instrument_meta + account_balance ───

    def _on_worker_ready(self, worker_id: str) -> None:
        """worker 握手完成: 重推 meta/balance (连接晚于 on_start 也能拿到)."""
        self._push_all_instrument_meta()
        self._push_all_account_balances()

    def _push_all_instrument_meta(self) -> None:
        cache = self._cache_ref
        if cache is None:
            return
        try:
            instruments = cache.instruments()
        except Exception:
            return
        for inst in instruments:
            payload = self._instrument_to_meta(inst)
            if payload is None:
                continue
            self._safe_broadcast(self._server.broadcast_instrument_meta(payload))

    def _push_all_account_balances(self) -> None:
        cache = self._cache_ref
        if cache is None:
            return
        try:
            from my_trader_pkg.strategy_support.nt_cache_compat import accounts_for_venues

            accounts = accounts_for_venues(cache, ("SH", "SZ", "BJ"))
        except Exception:
            return
        for acct in accounts:
            payload = self._account_to_payload(acct)
            if payload is None:
                continue
            self._safe_broadcast(self._server.broadcast_account_balance(payload))

    # ── NT 数据转 IPC payload ─────────────────────────────────

    def _bar_to_payload(self, bar: Any) -> BarPayload | None:
        try:
            bt = getattr(bar, "bar_type", None)
            if bt is None:
                return None
            iid = getattr(bt, "instrument_id", None)
            return BarPayload(
                instrument_id=str(iid) if iid is not None else "",
                bar_type=str(bt),
                open=_safe_float(bar.open),
                high=_safe_float(bar.high),
                low=_safe_float(bar.low),
                close=_safe_float(bar.close),
                volume=_safe_float(bar.volume),
                ts_event_ns=_safe_int(getattr(bar, "ts_event", 0)),
                ts_init_ns=_safe_int(getattr(bar, "ts_init", 0)),
            )
        except Exception:
            return None

    def _account_to_payload(self, account: Any) -> AccountBalancePayload | None:
        """NT Account / AccountState 事件 → AccountBalancePayload.

        兼容两种输入：
        - NT Account 对象（持有 ``balances`` / ``id``）
        - NT AccountState 事件（含 ``balances`` list）
        """
        try:
            # BUG-ACCT-1 修复 (2026-07-26): NT AccountState 事件的 ``.id`` 是
            # **事件 UUID**（每帧唯一），不是账户 ID——旧实现 ``id or account_id``
            # 恒取到事件 UUID，导致 account_balance 帧的 account_id 每次随机轮换
            # （下游按账户 key 的全部组件看到 N 个“账户”，状态碎片化；xtquant
            # 通道 e2e 实测坐实）。AccountState 用 ``account_id``；
            # NT Account 对象的账户 ID 才叫 ``id``，放兜底位。
            account_id = str(getattr(account, "account_id", "") or getattr(account, "id", ""))
            balances = getattr(account, "balances", None)
            # P2-20260522-06 FIX: 旧条件 `is None or callable(balances) and not balances`
            # 对 truthy callable (真实 NT Account.balances 是 cython 方法, bool() 恒 True)
            # 整体为 False, 致 callable 分支死代码、list(<method>) 抛 TypeError 被吞
            # → _account_to_payload 恒返回 None. 改为「balances 是 None 或 callable
            # 就尝试调用」.
            if callable(balances):
                try:
                    balances = balances()
                except Exception:
                    balances = None
            if not balances:
                return None
            # balances 可能是 dict[Currency, AccountBalance] 或 list
            items = list(balances.values()) if isinstance(balances, dict) else list(balances)
            if not items:
                return None
            first = items[0]
            currency = str(getattr(first, "currency", "CNY"))
            # DQ-XTA-2/3 (2026-08-19 资金口径权威化): 历史 duck-chain
            # (free or cash or total / total or equity or cash / locked or margin_init)
            # 让同名字段在不同上游对象上漂移出多种语义 (XTAS-003 三种总资产口径;
            # margin=locked 与 equity=纯现金 两处错位)。收敛为显式两跳:
            #   NT AccountBalance 字段语义固定 —— free=可用现金, locked=冻结,
            #   total=总现金(不含市值)。
            #   Worker 协议 (strategy_protocol.py:411) equity=cash+持仓市值的
            #   市值部分经 PortfolioAccess canonical 槽 (total_fund, 柜台直报/
            #   推导的含市值总资产) 取得; PA 槽未就绪时回退 total(总现金,
            #   不含市值, 行为与历史一致)。
            #   margin_used 按 2026-08-19 裁决 A 股现货恒 0 (冻结语义归
            #   cash_frozen, 不冒充保证金)。
            cash_val = _money_to_float(first, "free", "total")
            canonical = self._canonical_equity(account_id)
            if is_unknown(canonical):
                # 市值不可知 ⇒ 显式回退 NT total（不含市值，保守），并留 WARNING。
                # 禁止把 Unknown 直接塞进 `or`（旧写法 ``canonical or fallback``
                # 会在 Unknown 上触发 TypeError，或若未来放宽 __bool__ 则静默当 0）。
                logger.warning(
                    "_account_to_payload: 市值槽不可知 (%s)，equity 回退 NT total (account=%s)",
                    canonical.reason,
                    account_id,
                )
                equity_val = _money_to_float(first, "total", "free")
            else:
                equity_val = canonical or _money_to_float(first, "total", "free")
            margin_val = 0.0
            return AccountBalancePayload(
                account_id=account_id,
                currency=currency,
                cash=cash_val,
                equity=equity_val,
                margin=margin_val,
                timestamp_ns=_safe_int(getattr(account, "ts_event", 0)) or _now_ns(),
            )
        except Exception:
            logger.warning("_account_to_payload 账户余额转换失败", exc_info=True)
            return None

    def _canonical_equity(self, account_id: str) -> float | Unknown:
        """DQ-XTA-2: Worker 协议 equity(=cash+持仓市值) 的市值部分取
        PortfolioAccess canonical 槽（total_fund/total_asset，柜台直报或推导的
        含市值总资产）。PA 槽未就绪返回 0.0（调用方回退 NT total）。

        只读缓存槽、不触发 provider 惰性穿透 —— 本路径在引擎事件循环内，
        同步柜台 RPC（XTAS-008b 同族，最坏 3s）会把整个循环冻住。

        三态（``common/unknown.py`` 权威）: ``0.0`` 是**确定无 canonical 市值**
        （PA 槽未就绪，正常状态，消费方回退 NT total）；PA 读取**抛异常**时返回
        ``Unknown`` —— 这是「市值不可知」，与「确定没有市值」必须分开：消费方
        显式回退 NT total 并升级为 WARNING 留痕（旧实现 debug 级静默，PA 通道
        故障在实盘里完全不可见）。
        """
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            balance = PortfolioAccess.get_instance().get_cached_fund_balance(account_id)
            if balance is None:
                return 0.0
            # P1-21（2026-10-18）：假值默认收敛为「默认 None + 链式 ``or`` 显式兜底」，
            # 缺失/None → 0.0 与历史逐字节等价；None 不穿透到 equity。
            equity = _safe_float(
                getattr(balance, "total_fund", None) or getattr(balance, "total_asset", None) or 0.0
            )
            return equity if equity > 0 else 0.0
        except Exception as exc:
            logger.warning(
                "_canonical_equity: PA canonical 槽读取失败 (account=%s)，回退 NT total: %s",
                account_id,
                exc,
                exc_info=True,
            )
            return Unknown(f"PA canonical 槽读取失败: {type(exc).__name__}: {exc}")

    def _instrument_to_meta(self, instrument: Any) -> InstrumentMetaPayload | None:
        """NT Instrument → InstrumentMetaPayload."""
        try:
            iid = getattr(instrument, "id", None) or getattr(instrument, "instrument_id", None)
            if iid is None:
                return None
            lot_size = getattr(instrument, "lot_size", None)
            if lot_size is not None and hasattr(lot_size, "as_double"):
                lot_size = int(lot_size.as_double())
            else:
                lot_size = int(lot_size or 100)
            tick_size = getattr(instrument, "price_increment", None)
            if tick_size is not None and hasattr(tick_size, "as_double"):
                tick_size = float(tick_size.as_double())
            else:
                tick_size = float(tick_size or 0.01)
            min_qty = getattr(instrument, "min_quantity", None)
            if min_qty is not None and hasattr(min_qty, "as_double"):
                min_qty = int(min_qty.as_double())
            else:
                min_qty = int(min_qty or 0)
            max_qty = getattr(instrument, "max_quantity", None)
            if max_qty is not None and hasattr(max_qty, "as_double"):
                max_qty = int(max_qty.as_double())
            else:
                max_qty = int(max_qty or 0)
            multiplier = getattr(instrument, "multiplier", None)
            if multiplier is not None and hasattr(multiplier, "as_double"):
                multiplier = float(multiplier.as_double())
            else:
                multiplier = float(multiplier or 1.0)
            return InstrumentMetaPayload(
                instrument_id=str(iid),
                lot_size=lot_size,
                tick_size=tick_size,
                min_qty=min_qty,
                max_qty=max_qty,
                multiplier=multiplier,
            )
        except Exception as e:
            logger.debug(
                "_instrument_to_meta 合约元数据转换失败: %s",
                type(e).__name__,
                exc_info=True,
            )
            return None

    def _quote_to_payload(self, tick: Any) -> QuoteFeedPayload | None:
        try:
            iid = getattr(tick, "instrument_id", None)
            return QuoteFeedPayload(
                instrument_id=str(iid) if iid is not None else "",
                bid_price=_safe_float(getattr(tick, "bid_price", 0)),
                ask_price=_safe_float(getattr(tick, "ask_price", 0)),
                bid_size=_safe_float(getattr(tick, "bid_size", 0)),
                ask_size=_safe_float(getattr(tick, "ask_size", 0)),
                last_price=_safe_float(getattr(tick, "last_price", 0)),
                ts_event_ns=_safe_int(getattr(tick, "ts_event", 0)),
            )
        except Exception:
            logger.debug("_quote_to_payload 行情数据转换失败", exc_info=True)
            return None

    # ── 算法母单提交（xtquant NT 路径入口）──────────────────

    def submit_algo_primary(
        self,
        symbol: str,
        side: str,
        total_qty: int,
        params: dict[str, Any],
        algo_id: str,
    ) -> dict[str, Any]:
        """构造并提交算法母单（exec_algorithm_id=ASHARE_EXEC → NT 路由至算法）.

        B1-xtquant Phase 2 接线（2026-08-22，按当前 master 重写，对照备份分支
        12b012f31 原设计）：xtquant 通道算法单经本入口把母单送进 NT OMS。
        母单为 MARKET 单携带 ``exec_algorithm_id`` + 全量切片参数 —— 路由键
        **经 order_factory 注入**（Strategy.submit_order 不接受该 kwarg，
        NT 1.231 wheel 实测：common/factories.pyx 的 market/limit 均收
        exec_algorithm_id / exec_algorithm_params），提交后 strategy.pyx 走
        ``send_algo_command`` 直送 AShareExecAlgo.on_order（不经 RiskEngine）；
        母单本身不触柜台（算法 spawn 子单并以 reduce_primary 收缩母单余额）。
        华鑫旧 AlgoExecutor 路径不变，本方法仅被 xtquant 算法桥调用。

        与备份分支原实现的差异（按当前 master 修正）：exec_algorithm_params
        **必须含 algo_id**（algo_nt.on_order 按 _PARAM_KEYS 逐键校验，缺一即
        拒母单）—— 原实现剥除 algo_id 与现算法本体契约不符；且不再写入
        ``_intent_to_coid``（该映射专供 Worker 订单结果路由，算法进度走
        progress_cb → EVT_ALGO_UPDATE，母单事件照常经 events.order.* 广播，
        不占 intent 通道）。

        Parameters
        ----------
        symbol : 标的（如 "600519.SH"）
        side : "BUY" | "SELL"
        total_qty : 母单总量（股）
        params : exec_algorithm_params 全量字段（algo_type/symbol/side/
            total_qty/slices/duration_sec/display_qty/price_limit/algo_id/notes）
        algo_id : 前端算法单 id（进度契约键，params 缺 algo_id 时兜底写入）

        Returns
        -------
        dict {"success": bool, "client_order_id": str | "error": str}
        """
        if not _NAUTILUS_OK:
            return {"success": False, "error": "NT 不可用, 无法提交算法母单"}
        # 方法内惰性 import（与 _refine_filled_status 同款）—— 避免模块级
        # `type | None` 重定义注解所需的 mypy 忽略注释（棘轮 type_ignore 债务）
        try:
            from nautilus_trader.model import ExecAlgorithmId
            from nautilus_trader.model import InstrumentId
        except ImportError:
            return {"success": False, "error": "NT identifiers 不可用, 无法提交算法母单"}
        cache = self._cache_ref
        order_factory = self._order_factory_ref
        if cache is None or order_factory is None:
            return {"success": False, "error": "order_factory 未就绪 (BridgeActor 未启动)"}
        iid = self._instrument_id_cache.get(symbol)
        if iid is None:
            try:
                iid = InstrumentId.from_str(symbol)
                self._instrument_id_cache[symbol] = iid
            except Exception:
                return {"success": False, "error": f"非法标的: {symbol}"}
        instrument = cache.instrument(iid)
        if instrument is None:
            return {"success": False, "error": f"instrument 未注册: {symbol}"}
        # 母单直送算法、不经柜台风控链：运行期补注册合约（只供行情）在此拒。
        from my_trader_pkg.adapters.common.market_only_instruments import (
            is_market_only,
            market_only_reject_reason,
        )

        if is_market_only(symbol):
            return {"success": False, "error": market_only_reject_reason(symbol)}
        try:
            qty = instrument.make_qty(int(total_qty))
        except Exception as e:
            return {"success": False, "error": f"数量非法: {e}"}
        side_enum = self._parse_order_side(side)
        if side_enum is None:
            return {"success": False, "error": f"非法方向: {side}"}
        # 母单参数必须含 algo_id（algo_nt.on_order 按 _PARAM_KEYS 校验缺一即拒）
        algo_params = dict(params)
        algo_params.setdefault("algo_id", algo_id)
        try:
            order = order_factory.market(
                instrument_id=iid,
                order_side=side_enum,
                quantity=qty,
                exec_algorithm_id=ExecAlgorithmId("ASHARE_EXEC"),
                exec_algorithm_params=algo_params,
            )
        except Exception as e:
            return {"success": False, "error": f"母单构造失败: {e}"}
        try:
            coid = str(order.client_order_id)
        except Exception:
            coid = ""
        submit = self._submit_order_call or getattr(self, "submit_order", None)
        if submit is None:
            return {"success": False, "error": "submit_order 不可用 (BridgeActor 未启动)"}
        try:
            submit(order)
        except Exception as e:
            logger.exception("BridgeActor: 算法母单提交异常 (algo=%s)", algo_id)
            return {"success": False, "error": f"母单提交异常: {e}"}
        logger.info(
            "BridgeActor: 算法母单已提交 algo=%s side=%s %s qty=%s coid=%s",
            algo_id,
            side,
            symbol,
            total_qty,
            coid,
        )
        return {"success": True, "client_order_id": coid}

    # ── OrderIntent → NT Order ────────────────────────────────

    def _factory_for_worker(self, worker_name: str) -> Any | None:
        """IPC-SP1 补完: 按 worker 策略名取(或建)专属 OrderFactory。

        NT 订单的 strategy_id 来自 OrderFactory 构造参数(common/factories.pyx
        ``strategy_id=self.strategy_id``, 无 per-call 覆写), 仿真/实盘两条执行链
        的 fill strategy_id 又都源自订单对象(sim/execution.py pending entry /
        xttrader_callback cache.order) —— 所以只有 per-worker factory 才能让
        「订单→成交→持仓」全链 strategy_id 归属 worker, Worker 侧 own 视图
        (_positions_by_strategy 按 self.name 分桶)才有数据源。

        缺省(空名 / NT 引用未就绪 / 构造失败)回退桥工厂, 行为与旧版一致。
        """
        if not worker_name:
            return self._order_factory_ref
        factories = self._worker_factories
        sid_map = self._worker_sid_map
        if factories is None or sid_map is None:  # 单测 __new__ 构造兜底
            factories = self._worker_factories = {}
            sid_map = self._worker_sid_map = {}
        cached = factories.get(worker_name)
        if cached is not None:
            return cached
        trader_id = self._trader_id_ref
        clock = self._clock_ref
        if trader_id is None or clock is None or self._cache_ref is None:
            return self._order_factory_ref
        try:
            from nautilus_trader.common import OrderFactory
            from nautilus_trader.model import StrategyId

            self._worker_tag_seq += 1
            # StrategyId 须含连字符(name-tag); tag 逐 worker 唯一 ——
            # ClientOrderId 构成含 strategy tag(generators.pyx), 同秒同 tag
            # 同 count 会撞 coid 被 duplicate 拒单。
            nt_sid = f"{worker_name}-W{self._worker_tag_seq}"
            factory = OrderFactory(
                trader_id=trader_id,
                strategy_id=StrategyId(nt_sid),
                clock=clock,
            )
        except Exception:
            logger.exception(
                "BridgeActor: per-worker OrderFactory 创建失败 (worker=%s), 回退桥工厂", worker_name
            )
            return self._order_factory_ref
        factories[worker_name] = factory
        sid_map[nt_sid] = worker_name
        return factory

    def _normalize_sid(self, raw: str) -> str:
        """NT 形式 strategy_id(如 ``factor_signal_remote-W1``)归一回 worker 名。

        仅归一本桥 per-worker 工厂产出的 sid; 引擎内真实策略 / 手动仓等
        原样透传, 不改写。
        """
        sid_map = self._worker_sid_map
        if not sid_map:
            return raw
        return sid_map.get(raw, raw)

    def _build_order(self, intent: OrderIntentPayload) -> Any | None | Unknown:
        """构造 NT Order（三态）。

        - ``None``    = **确定无法构造**（NT 未就绪 / cache 或 per-worker 工厂缺失 /
          instrument 未注册 / 方向非法 / LIMIT 价格非法）—— 这些都是已知的、
          可枚举的拒绝原因，调用方按固定文案回执；
        - ``Unknown`` = 构造过程**抛异常**（``from_str`` / ``make_qty`` /
          ``order_factory``）⇒ 「为何构造不出」不可知。

        为什么必须分开（清债点）: 旧实现在 ``from_str`` / ``make_qty`` 两处
        **零日志** ``return None``，与「cache 未就绪」等已知原因共用同一个
        ``None`` ⇒ 调用方只能回一句笼统的「cache 未就绪 / instrument 未注册 /
        金额非法」，而**真正的异常原因（含订单被丢）在日志里完全不存在** ——
        Worker 侧只看到一条模糊回执，排障时无从下手。现在异常原因随
        ``Unknown.reason`` 透出到回执与日志。
        """
        if not _NAUTILUS_OK or _NT_INSTRUMENT_ID is None:
            return None
        cache = self._cache_ref
        order_factory = self._factory_for_worker(getattr(intent, "strategy_id", "") or "")
        if cache is None or order_factory is None:
            return None
        iid = self._instrument_id_cache.get(intent.instrument_id)
        if iid is None:
            try:
                iid = _NT_INSTRUMENT_ID.from_str(intent.instrument_id)  # type: ignore[attr-defined]
                self._instrument_id_cache[intent.instrument_id] = iid
            except Exception as exc:
                logger.warning(
                    "BridgeActor: instrument_id 解析异常（订单被丢）iid=%r intent=%s: %s",
                    intent.instrument_id,
                    intent.intent_id,
                    exc,
                    exc_info=True,
                )
                return Unknown(f"instrument_id 解析异常: {type(exc).__name__}: {exc}")
        instrument = cache.instrument(iid)
        if instrument is None:
            return None
        try:
            qty = instrument.make_qty(intent.quantity)
        except Exception as exc:
            logger.warning(
                "BridgeActor: make_qty 转换异常（订单被丢）qty=%r intent=%s: %s",
                intent.quantity,
                intent.intent_id,
                exc,
                exc_info=True,
            )
            return Unknown(f"make_qty 转换异常: {type(exc).__name__}: {exc}")
        side = self._parse_order_side(intent.side)
        if side is None:
            return None
        tif = self._parse_time_in_force(intent.time_in_force)
        order_type = (intent.order_type or "LIMIT").upper()
        try:
            if order_type == "MARKET":
                return order_factory.market(
                    instrument_id=iid,
                    order_side=side,
                    quantity=qty,
                    time_in_force=tif,
                )
            if order_type == "LIMIT":
                if intent.price <= 0:
                    return None
                price = instrument.make_price(intent.price)
                return order_factory.limit(
                    instrument_id=iid,
                    order_side=side,
                    quantity=qty,
                    price=price,
                    time_in_force=tif,
                    post_only=intent.post_only,
                )
        except Exception as exc:
            logger.exception("BridgeActor: order_factory 构造失败 (intent=%s)", intent.intent_id)
            return Unknown(f"order_factory 构造异常: {type(exc).__name__}: {exc}")
        # 其它类型暂未支持
        logger.warning("BridgeActor: 暂未支持的 order_type=%s", order_type)
        return None

    def _ensure_subscribed_bar(self, bar_type_str: str) -> None:
        if bar_type_str in self._subscribed_bar_types:
            return
        if _NT_BAR_TYPE is None:
            return
        bt = self._bar_type_cache.get(bar_type_str)
        if bt is None:
            try:
                bt = _NT_BAR_TYPE.from_str(bar_type_str)  # type: ignore[attr-defined]
                self._bar_type_cache[bar_type_str] = bt
            except Exception:
                logger.warning("BridgeActor: 非法 BarType=%s", bar_type_str)
                return
        if self._skip_nt_subscribe:
            self._subscribed_bar_types.add(bar_type_str)
            return
        sub_fn = self._subscribe_bars_call or getattr(self, "subscribe_bars", None)
        if sub_fn is None:
            return
        try:
            sub_fn(bt)
            self._subscribed_bar_types.add(bar_type_str)
        except Exception:
            logger.exception("BridgeActor: subscribe_bars(%s) 失败", bar_type_str)
            return
        # 接线: 订阅成功后通知 venue_router 跟踪, 供通道切换 (switch_to) 时在新通道迁移
        # 该 bar 的底层 tick (LAST→trade / 其它→quote); 不接则 bar 订阅在切换后断流.
        # 与 _ensure_subscribed_quote 的 B-A 接线对称 —— 二者都不经对方漏斗.
        self._notify_router_track_bar_subscription(bar_type_str)

    def _ensure_subscribed_quote(self, instrument_id_str: str) -> None:
        if _NT_INSTRUMENT_ID is None:
            return
        iid = self._instrument_id_cache.get(instrument_id_str)
        if iid is None:
            try:
                iid = _NT_INSTRUMENT_ID.from_str(instrument_id_str)  # type: ignore[attr-defined]
                self._instrument_id_cache[instrument_id_str] = iid
            except Exception:
                return
        if self._skip_nt_subscribe:
            return
        sub_fn = self._subscribe_quote_ticks_call or getattr(self, "subscribe_quotes", None)
        if sub_fn is None:
            return
        try:
            sub_fn(iid)
        except Exception:
            logger.debug(
                "BridgeActor: subscribe_quote_ticks(%s) 失败（可能已订阅）",
                instrument_id_str,
            )
        # B-A 接线: 订阅成功后通知 venue_router 跟踪, 供通道切换 (switch_to) 时在新通道
        # data client 上重订阅; 不接则 _subscribed_instruments 永空, 切换后存量订阅断流
        # (cache.quote / 策略 on_quote_tick). 注: 下单价格风控走独立的 rich-quote
        # provider 通道 (不读 cache.quote), 不依赖此, 故本接线是订阅连续性的设计补全,
        # 非防拒单. 统一在此 over-track (切换多订无害, 少订才断流, 是 fail-safe 方向);
        # untrack 不接 per-worker 退订 —— NT 订阅多 worker 共享、单调不拆, 在那 untrack
        # 会让本集合与 NT 实际订阅发散、丢别 worker 仍需的标的.
        self._notify_router_track_subscription(instrument_id_str)

    @staticmethod
    def _notify_router_track_subscription(instrument_id_str: str) -> None:
        """软连接 venue_router: 通知其跟踪该订阅, 供通道切换 (switch_to) 时重订阅 (B-A).

        软依赖: venue_router 未初始化 (单通道 / 装配前) 或 import 失败时静默跳过, 不影响
        订阅本身. router 由 engine_assembly.wire_venue_routing 经 set_router 注入.
        """
        try:
            from my_trader_pkg.execution.venue_router import get_router

            router = get_router()
            if router is not None:
                router.track_subscription(instrument_id_str)
        except Exception:
            logger.debug("BridgeActor: venue_router track_subscription(%s) 跳过", instrument_id_str)

    @staticmethod
    def _notify_router_track_bar_subscription(bar_type_str: str) -> None:
        """软连接 venue_router: 通知其跟踪该 bar 订阅, 供通道切换时迁移底层 tick.

        见 ``_notify_router_track_subscription`` (quote 版) 同款软依赖告诫. bar 走
        ``track_bar_subscription_safe`` (内部已 None-safe), 这里再包一层 import 兜底.
        """
        try:
            from my_trader_pkg.execution.venue_router import track_bar_subscription_safe

            track_bar_subscription_safe(bar_type_str)
        except Exception:
            logger.debug("BridgeActor: venue_router track_bar_subscription(%s) 跳过", bar_type_str)

    # ── 工具 ──────────────────────────────────────────────────

    @staticmethod
    def _parse_order_side(side: str) -> Any | None:
        if _NT_ORDER_SIDE is None:
            return None
        s = (side or "").upper().strip()
        if s == "BUY":
            return _NT_ORDER_SIDE.BUY  # type: ignore[attr-defined]
        if s == "SELL":
            return _NT_ORDER_SIDE.SELL  # type: ignore[attr-defined]
        return None

    @staticmethod
    def _parse_time_in_force(tif: str) -> Any:
        if _NT_TIME_IN_FORCE is None:
            return None
        s = (tif or "DAY").upper().strip()
        # rc7 pyo3 ``TimeInForce`` 枚举不可迭代（1.231 Python enum 可迭代）；
        # 改为按成员名常量解析，两代同名成员语义一致（GTC/DAY/IOC/FOK/GTD 等）。
        member = getattr(_NT_TIME_IN_FORCE, s, None)
        if member is not None:
            return member
        return _NT_TIME_IN_FORCE.DAY  # type: ignore[attr-defined]

    @staticmethod
    def _extract_order_status(event: Any, data: dict[str, Any]) -> str:
        cls = type(event).__name__ if event is not None else ""
        # P2-20260521-02 注: "OrderPartiallyFilled" 在 NT 1.226 实际不存在 (每笔
        # 成交无论部分/全部都发 OrderFilled). 此处保留映射条目以防未来 NT 版本
        # 引入该事件; 当前生产路径用 _refine_filled_status 区分部分/全部成交.
        #
        # XFU-101R (2026-08-19): NT 中间态事件统一归 ACCEPTED —— wire
        # 契约 ORDER_STATUS_VALUES 只有 7 值, 出界字符串会被 web_monitor
        # _ingest_order 的 fail-safe 丢弃(修复后), 或修复前被错误 fallback 成
        # SUBMITTED. 归 ACCEPTED 语义正确 (订单仍活跃已被柜台接受); 对
        # PARTIALLY_FILLED(rank2) 单产生的 rank 退化由前端 STATUS_RANK 防线
        # 丢弃事件、反而保真 (改单不改成交状态).
        # 真实生产路径只有 Triggered/PendingCancel/CancelRejected;
        # Modified/Updated/PendingUpdate 无生产路径 (XFU-120R 证伪: NT 1.231
        # 无 OrderModified 事件类, 本仓亦无 update_price/update_quantity 调用,
        # 三通道改单均撤旧下新) —— 映射保留仅作防御性收敛, 同 OrderPartiallyFilled.
        mapping = {
            "OrderAccepted": "ACCEPTED",
            "OrderRejected": "REJECTED",
            "OrderDenied": "REJECTED",  # SB7-F1: 风控拒单归 REJECTED —— 旧实现漏映射
            # → 落 fallback 产出契约外 "ORDERDENIED"(OrderDenied.to_dict 无 status
            # 键), Worker 终态集不含它 → pending intent 永不释放 + 桥双向映射泄漏。
            "OrderFilled": "FILLED",
            "OrderPartiallyFilled": "PARTIALLY_FILLED",  # NT 1.226 死分支, 保留兼容未来版本
            "OrderCanceled": "CANCELED",
            "OrderCancelRejected": "ACCEPTED",  # XFU-101R: 撤单被拒 → 订单仍活跃
            "OrderExpired": "EXPIRED",
            "OrderSubmitted": "SUBMITTED",
            "OrderModified": "ACCEPTED",  # NT 1.231 无此事件类, 防御性收敛
            "OrderUpdated": "ACCEPTED",  # 本仓无 update_* 调用方, 防御性收敛
            "OrderPendingCancel": "ACCEPTED",  # XFU-101R: 撤单在途 → 订单仍活跃
            "OrderPendingUpdate": "ACCEPTED",  # 本仓无改单在途路径, 防御性收敛
            "OrderTriggered": "ACCEPTED",  # XFU-101R: 止损触发转执行 → 订单活跃
        }
        if cls in mapping:
            return mapping[cls]
        st = str(data.get("status", "") or data.get("order_status", "")).upper()
        return st or cls.upper() or "UNKNOWN"

    def _refine_filled_status(self, client_order_id: str, current_status: str) -> str:
        """对 OrderFilled 事件再细分 FILLED / PARTIALLY_FILLED.

        NT 1.226 每笔成交 (无论是否打满) 都发 OrderFilled. 单一事件类无法区分
        部分/全部, 需要通过 cache 查 Order 当前累计状态:
        - is_completely_filled / leaves_qty == 0 → FILLED
        - 否则 → PARTIALLY_FILLED

        cache 不可用或 order 找不到时, fail-closed 返回 PARTIALLY_FILLED.
        原先返回 FILLED (fail-open) 会导致部分成交被误报为全部成交, Worker
        端清理 pending intent 后策略不再追单, 持仓视图与实盘发散 (P1-4).
        fail-closed 会让策略认为订单未完成而继续追单, 最坏情况是重复下单
        (由下游风控/对账兜底), 优于持仓静默发散.
        """
        try:
            from nautilus_trader.model import ClientOrderId
        except ImportError:
            return "PARTIALLY_FILLED"
        try:
            order = self._cache_ref.order(ClientOrderId(client_order_id))
        except Exception:
            return "PARTIALLY_FILLED"
        if order is None:
            return "PARTIALLY_FILLED"
        # NT Order: is_completely_filled bool 属性 (False = 还有剩余); 或用 leaves_qty
        is_full = getattr(order, "is_completely_filled", None)
        if is_full is False:
            return "PARTIALLY_FILLED"
        if is_full is True:
            return "FILLED"
        # 没有 is_completely_filled 属性, 回退到 leaves_qty 比较
        leaves_qty = getattr(order, "leaves_qty", None)
        if leaves_qty is not None:
            try:
                if int(getattr(leaves_qty, "as_double", lambda: leaves_qty)()) > 0:
                    return "PARTIALLY_FILLED"
                # leaves_qty == 0 表示无剩余, 即全部成交
                return "FILLED"
            except Exception:
                logger.debug("bridge: leaves_qty 判定失败: %r", leaves_qty, exc_info=True)
        # cache 命中但无法判定 is_completely_filled/leaves_qty 时, 保守返回 PARTIALLY_FILLED
        return "PARTIALLY_FILLED"

    def _cleanup_intent_mapping(self, intent_id: str, client_order_id: str) -> None:
        """清理 intent↔coid 映射；**曾属本桥**的 coid 同时登记为「已终结」.

        SB-03 语义更正 (2026-09-18): 清理动作即「本桥对该 coid 的责任已结束」
        的语义。此后若再有迟到/重复事件抵达（NT 重放、重订阅等），它虽
        「曾属本桥」但已合法终结 ⇒ 必须归为良性（``completed_order``），
        否则会把迟到事件误判成「映射被过早清理」的真缺陷。

        ★ 必须**先判 owned**：对从未被本桥拥有的 coid（引擎内策略自己下的单，
          其事件会途经本函数清理）绝不能登记为 completed —— 否则该单的后续
          每个状态事件都会被归为 ``completed_order``，掩盖其真实归类
          ``local_strategy_order``，且让「进程内跳过量」被记成一个不成立的
          名目。此点由 ``test_sb03_healthy_stays_true_for_inprocess_orders``
          的「39 条必须逐条可见于 local_strategy_order」钉住。
        """
        if intent_id:
            self._intent_to_coid.pop(intent_id, None)
            self._intent_to_strategy.pop(intent_id, None)
        if client_order_id:
            self._coid_to_intent.pop(client_order_id, None)
            if client_order_id in self._owned():
                self._mark_completed(client_order_id)

    def _bind_loop(self) -> None:
        """快照当前 asyncio loop 与其线程 id（SB-01, 2026-09-17）."""
        try:
            self._loop_ref = asyncio.get_running_loop()
        except RuntimeError:
            self._loop_ref = None
            self._loop_thread_id = None
            return
        import threading

        self._loop_thread_id = threading.get_ident()

    def _safe_broadcast(self, awaitable: Any) -> bool:
        """把 broadcast 协程 schedule 到事件循环（fire-and-forget）.

        SB-01 修复 (2026-09-17): 旧实现在两个出口上**静默丢弃**协程 ——
        ①``get_running_loop()`` 抛 RuntimeError 时直接 ``return``（零日志）；
        ②``create_task`` 抛异常时 ``logger.exception`` 后 ``return``，但协程
        对象仍未被 await，GC 时抛 ``RuntimeWarning: coroutine ... was never
        awaited``。这两条正是 09:34:06 首次发单后「订单无回报」的现场特征。

        现改为三分支派发，且**任何**丢弃路径都必须留痕（ERROR + 计数）：
        1. 当前线程有 running loop → ``create_task``（原路径，最快）；
        2. 无 running loop 但 on_start 绑定的 loop 仍可用 →
           ``asyncio.run_coroutine_threadsafe`` 跨线程投递（NT 回调常来自
           行情/FFI 线程，这是订单回报链路的真实必经路径）；
        3. 两者皆无 → 显式 ERROR 并 ``close()`` 协程，不留 never-awaited 警告。

        任务存入 ``_inflight_broadcasts`` 持强引用，done 后自动 discard，
        避免 asyncio 在弱引用场景下提前 GC 任务；该 set 上限受 broadcast
        速率与单帧编码耗时约束，稳态下应保持在小规模（<100）.

        Returns
        -------
        bool
            True 表示协程已被成功派发（不代表执行成功），False 表示已丢弃。
        """
        if awaitable is None:
            return True

        loop = self._loop_ref
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        # 首选：当前线程就在 loop 里
        if running is not None:
            try:
                task = running.create_task(awaitable)
            except Exception:
                self._note_broadcast_dispatch_failure(
                    "create_task 失败（loop=%r）", running, exc_info=True
                )
                self._discard_awaitable(awaitable)
                return False
            self._inflight().add(task)
            task.add_done_callback(self._inflight().discard)
            return True

        # 次选：跨线程派发到 on_start 绑定的 loop
        if loop is not None and not loop.is_closed():
            try:
                fut = asyncio.run_coroutine_threadsafe(awaitable, loop)
            except Exception:
                self._note_broadcast_dispatch_failure(
                    "run_coroutine_threadsafe 失败（loop=%r）", loop, exc_info=True
                )
                self._discard_awaitable(awaitable)
                return False
            self._inflight().add(fut)
            fut.add_done_callback(self._on_cross_thread_done)
            return True

        # 兜底：无可用 loop —— 这是事故，必须显式可见
        self._note_broadcast_dispatch_failure(
            "无可用事件循环（_loop_ref=%r, closed=%s）→ 广播丢弃",
            loop,
            getattr(loop, "is_closed", lambda: None)(),
            level=logging.ERROR,
        )
        self._discard_awaitable(awaitable)
        return False

    def _on_cross_thread_done(self, fut: Any) -> None:
        """``run_coroutine_threadsafe`` 返回的 concurrent.futures.Future 收尾."""
        self._inflight().discard(fut)
        try:
            exc = fut.exception()
        except Exception:  # 取消 / 已结束等边缘形态
            return
        if exc is not None:
            logger.warning("BridgeActor: 跨线程广播执行失败: %r", exc)

    def _discard_awaitable(self, awaitable: Any) -> None:
        """丢弃未派发的协程对象 —— 主动 ``close()`` 消除 never-awaited 警告."""
        close = getattr(awaitable, "close", None)
        if close is None:
            return
        with contextlib.suppress(Exception):
            close()

    def _note_broadcast_dispatch_failure(
        self,
        msg: str,
        *arg: Any,
        level: int = logging.ERROR,
        exc_info: bool = False,
        cause: str = "dispatch",
    ) -> None:
        """广播派发失败/丢弃的统一留痕出口（SB-01/SB-02/SB-03, 2026-09-17）.

        计数与日志必须成对 —— 只记日志则无法被健康探针聚合，
        只计数则丢失现场（09:34 事故即因两者皆无而只能人肉翻日志推断）。

        独立盲审修正 (2026-09-17): 三类**异质**事件原先共用一个计数器，
        监控无法区分「loop 死了」与「映射丢了」—— 排查方向完全不同。
        现按 ``cause`` 分桶：``dispatch``（派发失败）/ ``intent_unresolved``
        （订单事件解析不出 intent_id）/ ``coid_missing``（订单事件缺 coid）。
        ``_broadcast_dispatch_failures`` 保留为总数（向后兼容既有断言）。
        """
        self._broadcast_dispatch_failures += 1
        self._causes()[cause] = self._causes().get(cause, 0) + 1
        logger.log(level, "BridgeActor: " + msg, *arg, exc_info=exc_info)

    def broadcast_health(self) -> dict[str, Any]:
        """广播链路健康快照（SB-01, 2026-09-17）—— 供监控/探针聚合.

        ``dispatch_failures`` 稳态应恒为 0；非 0 即代表订单回报链路
        存在被丢弃的广播，必须立即排查。

        ★ SB-03 语义更正 (2026-09-18): ``dispatch_failures`` 的语义已
        **收窄为「真缺陷数」** —— 只统计
        ``mapping_evicted`` / ``intent_unresolved`` / ``dispatch`` /
        ``coid_missing``。引擎内策略（无 Worker 消费者）的订单本就不归
        本桥路由，其跳过记入 ``benign_skips``（可见但**不计入**本计数器）。
        此前一律计入导致 ``healthy`` 在纯进程内部署下恒为 False ——
        恒红的健康指标等于没有指标。
        两类都必须可见：``failure_causes`` 看真缺陷方向，
        ``benign_skips`` 看设计边界跳过量（异常放大即需核查）。

        独立盲审修正 (2026-09-17) —— **P0 假阴性**：原先 ``loop_bound``
        只判 ``not loop.is_closed()``，不判 loop 是否真的在转。若 loop
        存在但停滞（被长任务阻塞 / 线程已死），``run_coroutine_threadsafe``
        投递的任务永远不 resolve，全部堆在 ``_inflight_broadcasts`` 里，
        而 ``dispatch_failures`` 恒为 0 → **监控全绿但订单全丢**，
        正是本次事故的形态被复刻。故新增 ``healthy`` 与 ``stalled``：
        在途数超过 ``_INFLIGHT_STALL_THRESHOLD`` 即判定链路停滞。
        """
        loop = self._loop_ref
        inflight = len(self._inflight())
        loop_bound = loop is not None and not loop.is_closed()
        stalled = inflight > self._INFLIGHT_STALL_THRESHOLD
        # 消费者数不可知（属性访问器抛异常）→ 落 None（JSON 可序列化且与 0 可辨）,
        # 监控据此看到「未知」而不是被 0 骗成「确定没有 Worker 会话」。
        consumers = self._consumer_count()
        return {
            "loop_bound": loop_bound,
            "loop_closed": loop.is_closed() if loop is not None else None,
            "loop_thread_id": self._loop_thread_id,
            "inflight": inflight,
            "dispatch_failures": self._broadcast_dispatch_failures,
            "failure_causes": dict(self._causes()),
            "benign_skips": dict(self._benign()),
            "consumer_count": None if is_unknown(consumers) else consumers,
            "stalled": stalled,
            # healthy 是给监控的单一判据：派发零失败 **且** 在途未积压.
            "healthy": loop_bound and self._broadcast_dispatch_failures == 0 and not stalled,
        }


__all__ = ["StrategyBridgeActor"]
