"""Phase 6：条件单 NT 侧接线桥（NTConditionalBridgeActor，SPEC docs/条件单NT迁移独立工程_SPEC_20260821.md）.

本模块把 Phase 3 的 :class:`~conditional.nt_conditional_manager.NTConditionalManager`
接入 NautilusTrader（NT）1.231 生产运行环境：构造期把 manager 的 ``send_order`` /
``send_command`` 回调绑定到本桥，运行期经 NT MessageBus（``events.order.*``）把
订单事件喂给 manager 做状态投影，并承担 bracket 的 OTO 本地激活与影子模式。

NT 1.231 wheel 源码核实结论（2026-08-21 实测，逐条对应实现决策）：

1. **接线类必须继承 ``Strategy`` 而非 ``Actor``**（``common/actor.pyx`` /
   ``common/actor.pxd`` 实测）：1.231 的 ``Actor`` 基类**没有**
   ``submit_order`` / ``submit_order_list`` / ``cancel_order`` / ``modify_order``
   等下单原语（pxd 只有订阅 / on_* 回调 / register_base），下单原语是
   ``trading/strategy.pyx`` 的 ``Strategy`` 专有（``submit_order``:805 /
   ``submit_order_list``:899 / ``modify_order``:1011 / ``cancel_order``:1089），
   经 ``self._manager.send_risk_command / send_emulator_command / send_exec_command``
   路由到 RiskEngine / OrderEmulator / ExecutionEngine——即 NT 标准 OMS 链路。
   本仓库先例同款结论：``strategy_bridge_actor.py`` 的 ``StrategyBridgeActor``
   （「Strategy 是 Actor 的子类，提供 submit_order 等高层下单 API；Actor 没有」）。
   因此本桥继承 Strategy 并经 ``node.trader.add_strategy`` 注册（add_actor 会因
   ``Strategy._start`` 读 ``order_factory`` 为 None 而卡死 Trader.start，先例
   run_hft_engine.py 注释已登记）。
2. **OrderEmulator 无需显式注册**（``system/kernel.py`` 实测）：内核在构造期
   ``OrderEmulator(portfolio, msgbus, cache, clock, config=config.emulator)``
   （kernel.py:469）并在 ``kernel.start()`` / ``start_async()`` 无条件
   ``self._emulator.start()``（kernel.py:999/1033），emulator 自身在构造期已
   ``msgbus.register(endpoint="OrderEmulator.execute", ...)``（emulator.pyx:147）。
   正确姿势 = 把 ``build_order_emulator_config()`` 经 ``TradingNodeConfig.emulator``
   传入（``NautilusKernelConfig.emulator`` 字段，system/config.py:115），装配层
   ``build_trading_node_config`` 已在本阶段补上该参数；**没有** ``add_actor`` /
   手动 start 的注册面。
3. **提交通道：OCO / Bracket 走 NT 列表，SIMPLE / 薄触发器仍逐腿**
   （2026-08-26 收敛）：
   - xtquant 已覆写 ``_submit_order_list``：遍历 ``OrderList``，父单为 OTO 的
     子腿 **skip**（镜像 emulator.pyx），其余构造 ``SubmitOrder`` 调既有
     ``submit_order_impl``（Gate 0–3 不绕过）。仍是多笔普通 ``order_stock``，
     **不是**柜台原生条件单。
   - 生产 ``NTConditionalManager`` 注入 ``send_order_list=bridge.send_order_list``
     （命名避开 ``Strategy.submit_order_list`` 遮蔽）。未注入时回退逐腿
     ``submit_leg``（测试替身）。
   - 激活口径**保持完全成交才挂 TP/SL**（禁止 silent 改成原生 OTO 部分成交改量）：
     本桥 ``send_order_list`` 把 OUO 子腿**从提交列表中滤除**（venue 无关硬不变量，
     2026-08-27 kill-9 实证 Sandbox 不 skip 子腿 → 裸挂成交 + 激活期二次提交炸引擎），
     子腿只记 pending，entry ``filled_qty == quantity`` 才 ``_submit``。
     SQLite ``pending_legs`` 必须留
     （kill-9 后 Cache 空，规格源在账本）；内存 pending 只服务本进程激活 / 回注。
4. **互撤权威源 = Strategy 基类原生 OrderManager（桥不重复实现）**：
   ``trading/strategy.pyx`` 实测：Strategy 在注册期（``register()``）创建
   ``OrderManager(active_local=False, cancel_order_handler=self.cancel_order,
   modify_order_handler=self.modify_order, ...)`` 并订阅
   ``events.order.{self.id}``（handler=self.handle_event）；``handle_event`` 在
   ``manage_contingent_orders=True`` 时把事件转发给该原生 OrderManager，其
   ``handle_event``（``execution/manager.pyx`` 实测）对 OCO（成交撤另一腿）、
   OUO（终态撤另一腿）、OTO（子腿激活）做原生互撤与比例联动。因此：
   - 本桥配置必须显式 ``manage_contingent_orders=True``——该字段默认 **False**
     （``trading/config.py`` 实测），不开启则基类 ``handle_event`` 不转发事件、
     原生互撤整体失效；
   - 本桥**不**再手动把事件喂给任何 OrderManager（历史版本的
     ``handle_event`` / ``handle_contingencies`` 手动转发分支已删除——其
     ``_oms_manager_ref`` 经 ``getattr(self, "_manager")`` 读到的是 Python
     子类 ``__dict__`` 遮蔽的同名 NTConditionalManager 属性（基类 cdef
     ``_manager`` 对 Python 侧不可见，实测），hasattr 守卫恒 False、转发整体
     静默失效；且转发与基类原生处理会双重驱动）；
   - **strategy_id 对齐**：订单事件经 ExecutionEngine ``_get_order_events_topic``
     按 ``order.strategy_id`` 发布（``execution/engine.pyx`` 实测），基类只订阅
     ``events.order.{self.id}``——腿订单 strategy_id 与桥 self.id 不一致时事件
     **不会命中**基类原生互撤（``Strategy.submit_order`` 对异 strategy_id 订单
     不拒单、也不把事件重路由到 self.id，属「走不同路径」，wheel 实测）。订单
     属性构造后只读（``model/orders/base.pxd`` ``cdef readonly StrategyId
     strategy_id`` 实测），对齐只能经**真实重建**等价订单
     （``realign_order_strategy_id``），在 ``_submit`` 统一执行：OCO / OUO 腿
     重建为桥 self.id；OTO 父单**不**重建——原生 ``handle_order_filled`` 的
     OTO 分支对 ``linked_order_ids`` 子腿做 ``cache.order(...)``，子腿 pending
     未入 Cache 时抛 RuntimeError（``execution/manager.pyx`` 实测），父单事件
     不进基类订阅，OTO 激活由桥 pending 机制承担；NO_CONTINGENCY（SIMPLE）腿
     无互撤需求，保持原 strategy_id；
   - **OrderDenied 无特判**：不在原生 ``handle_event`` 分派表
     （``execution/manager.pyx`` 实测，仅 Rejected / Canceled / Expired /
     Updated / Filled / PositionEvent）——被拒腿的兄弟撤单由 manager 侧兜底
     驱动承担（结论 4b），桥不再补 ``handle_contingencies`` 特判。
4b. **manager 驱动兜底（事件先 apply 后 publish）**：ExecutionEngine 收到回报后
   **先** ``_apply_event_to_order``（order.apply）**再** ``msgbus.publish_c``
   （``execution/engine.pyx`` 实测）——本桥收到的生产事件是**已应用到 Cache
   订单对象**的实例；manager ``on_event`` 对与 Cache 同对象的腿 apply 会命中
   ``InvalidStateTrigger``（历史实现捕获后 ``applied=False`` 早退、manager 驱动
   在生产接线中整体失效——P1 盲核审计实证）。修复（2026-08-22）：manager
   ``on_event`` 在事件已应用（``InvalidStateTrigger`` / 重复回报）时改按腿订单
   **当前** ``OrderStatus`` 驱动（读当前状态而非重放事件，见
   ``nt_conditional_manager.on_event``）。修复后 manager 与基类原生 OrderManager
   构成**双驱动并存**，双撤由三层幂等闸收敛为单撤：live 腿的 PENDING_CANCEL
   FSM 状态在 ``Strategy._create_cancel_order`` 拦截后续撤单（wheel 实测）；
   manager 侧 ``cancel_sent`` 集合 at-most-once；桥级 per-coid 撤单去重
   （``_cancel_sent_coids``，结论 4c）。
4c. **桥级 per-coid 撤单去重**：manager 发出的 ``CancelOrder`` 全部经
   ``send_command`` → ``_handle_cancel`` 单口收敛，桥在该口记录已发撤单的 coid
   （``_cancel_sent_coids``，at-most-once）——即便 manager 双驱动 / 重复事件
   造成对同一 coid 的多次撤单请求，柜台只收到一次。原生 OrderManager 的撤单
   不经该口（走 ``Strategy.cancel_order`` 直发），其防双撤由 PENDING_CANCEL
   FSM 闸承担（结论 4b）。
5. **影子模式**：环境变量 ``MT_CONDITIONAL_SHADOW`` 严格 ``== "1"`` 时开启——
   所有 submit / cancel / modify **只打 WARNING 日志、不真正发出**（pending 表
   簿记照跑，影子观测与实际流程同构）；真实下单闸仍由 dry-run 层兜底（见结论 6）。
   运维口径：影子对照期（SPEC §六 D2）设 ``MT_CONDITIONAL_SHADOW=1`` 与旧引擎
   并跑比对日志；确认无偏离后**显式移除**该变量进入灰度放量。日志检索关键词
   ``[条件单影子模式]``。
6. **dry-run 闸继承证据链**（普通单与条件单 NT 路径共用同一拦截层）：
   ``Strategy.submit_order`` → RiskEngine（msgbus ``RiskEngine.execute``）→
   ExecutionEngine → ``client.submit_order(command)`` →
   ``XtQuantLiveExecClient._submit_order`` → **Gate 0**
   （``adapters/xtquant/xttrader_submit.py:296``：``xtquant_live_trading_verdict``
   严格校验 ``XTQUANT_ALLOW_LIVE_TRADING == "1"`` + ``XTQUANT_SIM_ACCOUNT_IDS``
   账号白名单，拒绝时 ``generate_order_rejected`` + 审计留痕、**不触柜台**）。
   条件单 NT 路径与本桥没有任何绕过：本桥只经 ``Strategy.submit_order /
   cancel_order / modify_order`` 原语出单，故 Gate 0 与普通单完全一致地生效；
   撤单 / 改单路径同款门控（xttrader_client.py:936-941 注释实测）。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from collections.abc import Callable
from collections.abc import Sequence
from types import SimpleNamespace
from typing import Any

from my_trader_pkg.adapters.common.market_only_instruments import guard_market_only_order
from my_trader_pkg.conditional.conditional_shared import (
    Order,
    _ORDER_EVENT_TYPES,
    OrderEvent,
    TradingCommand,
)

from my_trader_pkg.env_utils import env_truthy_strict_one
from nautilus_trader.core import UUID4
from nautilus_trader.live import CancelOrder
from nautilus_trader.live import ModifyOrder

from nautilus_trader.model import ContingencyType
from nautilus_trader.model import OrderCanceled
from nautilus_trader.model import OrderDenied

from nautilus_trader.model import OrderExpired
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import OrderRejected
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import StrategyId
from nautilus_trader.model import TraderId
from nautilus_trader.model import VenueOrderId

from nautilus_trader.config import StrategyConfig
from nautilus_trader.trading import Strategy

from my_trader_pkg.conditional.nt_conditional_factory import realign_order_strategy_id
from my_trader_pkg.conditional.nt_conditional_factory import shrink_order_to_filled_quantity
from my_trader_pkg.conditional.nt_conditional_manager import NTConditionalManager
from my_trader_pkg.conditional.nt_conditional_shrink import handle_entry_terminal_unfilled
from my_trader_pkg.conditional.nt_conditional_shrink import (
    submit_child_once,
    notify_entry_filled_marker,
    reconcile_uncertain_children,
)

logger = logging.getLogger(__name__)

# 影子模式环境变量名（严格 "1" 开启，与 XTQUANT_ALLOW_LIVE_TRADING 同款严格语义）
SHADOW_ENV = "MT_CONDITIONAL_SHADOW"

# 本桥注册为 NT Strategy 的稳定身份（订单 / 日志可辨识；tag 与自动分配的
# 数字 tag "000"/"001"... 不冲突，先例 StrategyBridgeActor 亦走 add_strategy）
_BRIDGE_ORDER_ID_TAG = "NTCONDBRIDGE"

# 影子模式日志前缀（运维检索关键词，见模块 docstring 结论 5）
_SHADOW_LOG_PREFIX = "[条件单影子模式]"


class NTConditionalBridgeActor(Strategy):
    """条件单 NT 侧接线桥：绑定 NTConditionalManager 的提交通道并驱动 OTO 激活.

    继承 ``Strategy`` 而非 ``Actor`` 的 wheel 核实理由见模块 docstring 结论 1。

    Parameters
    ----------
    shadow : bool, optional
        影子模式开关；None 时读环境变量 ``MT_CONDITIONAL_SHADOW``（严格 ``"1"``
        开启）。开启后所有 submit / cancel / modify 只打 WARNING 日志不真正发出
        （真实下单闸仍由 dry-run 层兜底）。

    使用方式（engine_assembly.setup_ipc_and_bridge 已接线）::

        bridge = NTConditionalBridgeActor()
        manager = NTConditionalManager(
            send_order=bridge.submit_leg,
            send_command=bridge.send_command,
            send_order_list=bridge.send_order_list,
        )
        bridge.attach_manager(manager)
        node.add_strategy(bridge)   # 必须在 node.build() 之前
    """

    def __new__(cls, *, shadow: bool | None = None) -> NTConditionalBridgeActor:
        return super().__new__(cls)

    def __init__(self, *, shadow: bool | None = None) -> None:
        super().__init__(
            config=StrategyConfig(
                order_id_tag=_BRIDGE_ORDER_ID_TAG,
                # 互撤权威源 = 基类原生 OrderManager（模块 docstring 结论 4）：
                # 该字段默认 False，必须显式开启，否则基类 handle_event 不把
                # events.order.{self.id} 事件转发给内部 OrderManager，OCO/OUO
                # 原生互撤整体失效。
                manage_contingent_orders=True,
                # 本桥经 events.order.* 自持订单事件流，关闭基类事件日志避免
                # 与订单事件双写噪声（基类仅订阅 events.order.{self.id}，条件单
                # 事件在 events.order.{order.strategy_id}，不冲突但保持安静）。
                log_events=False,
            )
        )
        # 本桥持有的 NTConditionalManager（命名为 _nt_manager：Strategy 基类的
        # cdef 属性 _manager 对 Python 侧不可见，同名 Python 属性会经子类
        # __dict__ 遮蔽——历史版本 on_start 用 getattr(self, "_manager") 读到的
        # 是 NTConditionalManager 而非基类原生 OrderManager，手动原生联动分支
        # 整体静默失效（P1 盲核审计实证，见模块 docstring 结论 4）。
        self._nt_manager: NTConditionalManager | None = None
        self._shadow = shadow if shadow is not None else env_truthy_strict_one(SHADOW_ENV)

        # bracket 的 OTO 子腿 pending 簿记（结论 3）：entry coid → 未提交子腿
        self._pending_children: dict[str, list[Order]] = {}
        # BS-S08/BS-V04（20260928 / 独立复核 20260929）: OTO 进度通知器（service 注入）。
        # 构造即置 None —— 后续直读属性（非三参 getattr，code_debt_private_getattr 净零）。
        self._oto_progress_notifier: Any = None
        self._oto_completion_pending: dict[str, set[str]] = {}
        self._oto_uncertain_children: dict[str, dict[str, Order]] = {}
        self._pending_lock = threading.RLock()
        self._pending_coids: set[str] = set()
        self._pending_parent: dict[str, str] = {}
        # 仅公司行为失效请求关注的未提交腿保留撤销凭证；账本确认后立即回收。
        self._pending_cancel_evidence: dict[str, bool] = {}

        # 桥级撤单幂等闸（结论 4c）：已发 CancelOrder 的 coid，at-most-once
        self._cancel_sent_coids: set[str] = set()
        # restore 常在 exec 未 CONNECTED 时跑：先记下来，exec 接线后再刷
        self._deferred_cancel_coids: set[str] = set()
        self._exec_cancel_call: Callable[[str], Any] | None = None
        self._venue_rec_loader: Callable[[str], dict[str, Any] | None] | None = None

        # NT 注册后快照引用（StrategyBridgeActor 同款做法：on_start 一次性
        # snapshot；单测直接 setattr 注入 mock，绕开 Cython 只读槽位）。
        self._msgbus_ref: Any = None
        self._cache_ref: Any = None
        self._strategy_id_ref: Any = None  # rc7 未注册单测注入用
        self._submit_order_call: Any = None
        self._submit_order_list_call: Any = None
        self._cancel_order_call: Any = None
        self._modify_order_call: Any = None
        self._subscribed = False
        self._business_events: Any = None
        # MS-B-11：manager 事件驱动连续失败计数（观测 manager/桥层失效）
        self._manager_drive_failures = 0

    # ------------------------------------------------------------------
    # 装配面（engine_assembly / 测试注入）
    # ------------------------------------------------------------------

    def attach_manager(self, manager: NTConditionalManager) -> None:
        """注入 NTConditionalManager（构造期把本桥回调绑进 manager 后调用）."""
        self._nt_manager = manager
        logger.info(
            "NTConditionalBridgeActor 已绑定 NTConditionalManager (shadow=%s)",
            self._shadow,
        )

    @property
    def manager(self) -> NTConditionalManager | None:
        """当前绑定的 NTConditionalManager（未接线为 None）."""
        return self._nt_manager

    @property
    def shadow(self) -> bool:
        """影子模式是否开启（只读，构造期固定）."""
        return self._shadow

    @property
    def pending_oto_children_count(self) -> int:
        """当前 pending 的 bracket OTO 子腿数（可观测性，测试与运维诊断用）."""
        with self._pending_lock:
            return len(self._pending_coids)

    def watch_pending_cancellations(self, coids: Sequence[str]) -> None:
        with self._pending_lock:
            for coid in coids:
                self._pending_cancel_evidence.setdefault(coid, False)

    def confirmed_pending_cancellations(self) -> frozenset[str]:
        """仅返回既有本地撤销路径真实移除过的腿；已提交腿不产生凭证。"""
        with self._pending_lock:
            return frozenset(
                c for c, confirmed in self._pending_cancel_evidence.items() if confirmed
            )

    def forget_pending_cancellations(self, coids: Sequence[str]) -> None:
        with self._pending_lock:
            for coid in coids:
                self._pending_cancel_evidence.pop(coid, None)

    def attach_exec_cancel(self, cancel_command: Callable[[str], Any]) -> None:
        """注入柜台 CancelOrder 出口（exec client.cancel_order，过 Gate 0）."""
        self._exec_cancel_call = cancel_command

    def attach_venue_loader(self, loader: Callable[[str], dict[str, Any] | None]) -> None:
        """注入 L3 柜台记录查询（默认 BrokerOrderRepo，禁止第四套查询）."""
        self._venue_rec_loader = loader

    def cancel_legs(self, coids: Sequence[str]) -> list[str]:
        """生产撤剩余腿：Cache → 柜台回退 → 未就绪则推迟.

        重启后 NT Cache / NTConditionalManager 都是空的，只靠
        ``Strategy.cancel_order`` 会静默丢掉柜台挂单。本方法是
        ``ConditionalService`` 的唯一生产 ``cancel_legs`` 钩子。
        """
        sent: list[str] = []
        for raw in coids:
            coid = str(raw or "")
            if not coid:
                continue
            if self._cancel_one_leg(coid):
                sent.append(coid)
        return sent

    def flush_deferred_cancels(self) -> list[str]:
        """exec 接线后补发 restore 时推迟的撤单."""
        pending = list(self._deferred_cancel_coids)
        self._deferred_cancel_coids.clear()
        return self.cancel_legs(pending)

    # ------------------------------------------------------------------
    # NTConditionalManager 构造回调（send_order / send_command）
    # ------------------------------------------------------------------

    def submit_leg(self, order: Order) -> None:
        """``send_order`` 回调：逐腿回退 / SIMPLE / 薄触发器 / 账本回注.

        OUO+parent 仍挂 pending（完全成交才激活）。生产 OCO/Bracket 走
        ``send_order_list``，不再靠本方法创建期逐腿提交。
        """
        if order.parent_order_id is not None and order.contingency_type == ContingencyType.OUO:
            self._defer_oto_child(order)
            return
        self._submit(order)

    def send_order_list(self, order_list: Any) -> None:
        """``send_order_list`` 回调：逐腿 ``submit_order``（rc7 无 OrderList 可构造）。

        执行顺序：按腿组顺序（OCO 两腿 / bracket entry 先、TP/SL 后）逐腿提交；
        OUO 子腿**不随组下发**（保持 pending，entry 完全成交后 ``_maybe_activate_oto_children``
        激活），与历史列表通道的「子腿滤除」不变量一致。
        拒单回滚：任一步 ``submit_order`` 抛错即停止后续腿并向上抛出（整体视为未提交），
        已提交腿由原生 OMS 事件/账本兜底；互撤依赖订单自身 contingency/linked 字段。
        """
        raw_orders = list(getattr(order_list, "orders", None) or [])
        aligned = [self._aligned_order(guard_market_only_order(o)) for o in raw_orders]
        immediate = [
            o
            for o in aligned
            if not (o.parent_order_id is not None and o.contingency_type == ContingencyType.OUO)
        ]
        for order in immediate:
            if self._shadow:
                logger.warning(
                    "%s 不实际提交订单(逐腿): coid=%s id=%s",
                    _SHADOW_LOG_PREFIX,
                    order.client_order_id.value,
                    getattr(getattr(order_list, "id", None), "value", "?"),
                )
                continue
            submit = self._submit_order_call or self.submit_order
            try:
                submit(order)
            except Exception as e:
                logger.warning(
                    "条件单桥逐腿提交失败，停止后续腿（整体未提交）: coid=%s err=%r",
                    order.client_order_id.value,
                    e,
                )
                raise
        for order in aligned:
            if order.parent_order_id is not None and order.contingency_type == ContingencyType.OUO:
                self._defer_oto_child(order)

    def send_command(self, command: TradingCommand) -> None:
        # rc8 起 live 命令类不可从 Python 侧构造，manager._build_command 退回同字段
        # SimpleNamespace 替身；对替身按字段形状分派（ModifyOrder 才有 trigger_price），
        # 未知类型显式告警留痕，禁止静默丢弃撤单/改单命令。
        if isinstance(command, (CancelOrder, ModifyOrder, SimpleNamespace)):
            if isinstance(command, ModifyOrder) or hasattr(command, "trigger_price"):
                return self.modify_leg(
                    command.client_order_id,
                    **{
                        name: getattr(command, name, None)
                        for name in ("quantity", "price", "trigger_price")
                    },
                )
            return self.cancel_leg(command.client_order_id)
        logger.warning("条件单桥: 未知命令类型被忽略 type=%s", type(command).__name__)

    dispatch_command = send_command

    def set_oto_progress_notifier(self, notifier: Any) -> None:
        """注册 OTO 进度回调，供恢复账本记录提交/失败阶段。"""
        self._oto_progress_notifier = notifier

    def _notify_oto_progress(
        self, entry_coid: str, child_coid: str | None = None, failure: str = "", phase: str = ""
    ) -> bool:
        """回写进度；返回 False 保持待交付，不能用日志替代耐久确认。"""
        if not callable(self._oto_progress_notifier):
            return False
        delivered = False
        try:
            delivered = (
                self._oto_progress_notifier(entry_coid, child_coid, failure, phase) is not False
            )
        except Exception as exc:
            logger.warning("条件单桥 OTO 进度回调失败，保持待交付: %s", exc)
        return delivered

    def reinject_pending_children(
        self,
        entry_coid: str,
        children: list[Order],
        *,
        cache: Any = None,
        entry_filled: bool | None = None,
    ) -> int:
        """从账本回注 OTO 子腿；按显式成交证据决定立即激活或继续 pending。"""
        if cache is not None:
            self._cache_ref = cache
        for child in children:
            self._defer_oto_child(child)
        if entry_coid:
            self._maybe_activate_oto_children(entry_coid, entry_filled=entry_filled)
        return len(self._pending_children.get(entry_coid, []))

    def cancel_leg(self, target: Any) -> None:
        """撤单回调（rc7 ``Strategy.cancel_order`` 语义；target 可为 Order 或 coid）.

        rc7 已删除可构造的 ``CancelOrder`` 命令对象；桥对 manager 暴露订单级回调，
        内部走 ``Strategy.cancel_order(client_order_id)``（或测试注入的
        ``_cancel_order_call``）。幂等/延迟语义与原命令通道保持一致：
        pending 子腿撤销丢弃、已发撤单 at-most-once、Cache 无单时推迟到 exec 接线。
        """
        if hasattr(target, "client_order_id"):
            order = target
            coid = order.client_order_id.value
        else:
            coid = str(target)
            order = self._cached_order(coid)
        with self._pending_lock:
            if self._drop_pending_child(coid, reason="条件单撤销命中未提交腿"):
                self._deferred_cancel_coids.discard(coid)
                return
            if coid in self._pending_coids:
                self._deferred_cancel_coids.add(coid)
                return
        if coid in self._cancel_sent_coids:
            self._deferred_cancel_coids.discard(coid)
            logger.info("条件单桥撤单: coid=%s 已发过撤单（at-most-once 闸），跳过", coid)
            return
        if order is not None:
            if order.is_closed:
                # 终态躯壳：撤单意图转 deferred（若该 coid 被重提，提交后立即补撤），
                # 不消费 at-most-once 信用。
                self._deferred_cancel_coids.add(coid)
                logger.info("条件单桥撤单: coid=%s 已闭合，撤单意图转 deferred", coid)
                return
            self._emit_cached_cancel(coid, order)
            return
        if self._emit_venue_or_defer(coid):
            return
        logger.warning("条件单桥撤单: coid=%s 不在 Cache / 柜台记录，且无 exec 出口", coid)

    def set_business_events(self, delivery: Any) -> None:
        """装配期注入本引擎唯一业务交付入口。"""
        if self._subscribed:
            raise RuntimeError("条件单桥运行期间不能替换业务交付入口")
        self._business_events = delivery

    def on_start(self) -> None:
        """正式策略生命周期仅绑定原语；跨 owner 事实由业务交付入口提供。"""
        if self._business_events is None:
            raise RuntimeError("条件单桥缺少业务交付入口")
        if self._cache_ref is None:
            self._cache_ref = self.cache
        self._submit_order_call = self.submit_order
        self._submit_order_list_call = self.submit_order_list
        self._cancel_order_call = self.cancel_order
        self._modify_order_call = self.modify_order
        self._business_events.subscribe("conditional-orders", self._on_order_event)
        self._subscribed = True
        logger.info("NTConditionalBridgeActor 已接入业务事实交付: id=%s", self.strategy_id)

    def on_stop(self) -> None:
        """停止订阅请求；最终排空前保留 OTO 责任簿记与 cache 引用。

        rc7 停止 Actor 早于停止 Strategy；后者还可能产生撤单/平仓事实。
        交付入口在最后排空后才兑现退订，不能在此丢弃未完成子腿。
        """
        if self._business_events is not None and self._subscribed:
            self._business_events.unsubscribe("conditional-orders")
        self._subscribed = False
        logger.info("NTConditionalBridgeActor 已停止，待最终业务事实排空")

    # ------------------------------------------------------------------
    # 事件驱动
    # ------------------------------------------------------------------

    def _on_order_event(self, event: Any) -> bool:
        """``events.order.*`` 处理器：manager 投影/兜底驱动 + OTO 激活（结论 4b）.

        OCO / OUO 互撤由 Strategy 基类原生 OrderManager 承担（基类订阅
        ``events.order.{self.id}`` + ``manage_contingent_orders=True``，wheel 实测），
        本桥不重复实现。处理顺序：① manager.on_event（状态投影 + 兜底驱动；生产面
        事件已被 ExecutionEngine 先 apply 后 publish）；② entry 有 pending 子腿 →
        OTO 激活 / 丢弃（OTO 父单 strategy_id 未对齐，事件不进基类原生订阅）。

        ``OrderDenied`` / ``OrderRejected`` 两处动作：入场腿未成交即终态 →
        ``_drop_pending_children``；已提交子腿被拒 → 回调 service 回退账本标记（BS-W01）。
        """
        if not isinstance(event, _ORDER_EVENT_TYPES):
            return True
        coid = event.client_order_id.value
        # 先快照「事件到达时该腿是否持有 pending 子腿」：manager.on_event 会经
        # send_command 丢弃 pending 子腿，不快照则本桥的 pending 判断落空。
        has_pending = (
            coid in self._pending_children
            or coid in self._oto_completion_pending
            or coid in self._oto_uncertain_children
        )
        manager = self._nt_manager
        owned = manager is not None and manager.owns_order(coid)
        manager_failed = False
        if manager is not None:
            # MS-B-11：manager 驱动失败不得 suppress(Exception) 零留痕 ——
            # 例外必须留 ERROR + 连续失败计数（manager/桥层失效可见），
            # 但不冒泡进 msgbus 发布者（避免炸掉引擎事件循环）。
            try:
                manager.on_event(event)
            except Exception:
                self._manager_drive_failures += 1
                logger.error(
                    "条件单桥 manager.on_event 驱动失败 coid=%s event=%s（连续失败 %d 次）",
                    coid,
                    type(event).__name__,
                    self._manager_drive_failures,
                    exc_info=True,
                )
                manager_failed = True
        if manager_failed:
            return not manager_failed  # 保持待交付，不能把记录日志算作处理成功。
        if not has_pending:
            # BS-W01: 子腿被柜台异步拒绝（提交返回非 False ≠ 订单存活）→ 回调回退账本。
            if owned and isinstance(event, (OrderDenied, OrderRejected)):
                return self._notify_oto_progress(
                    "", coid, str(getattr(event, "reason", "") or type(event).__name__)
                )
            return True
        if (
            coid in self._oto_completion_pending or coid in self._oto_uncertain_children
        ) and coid not in self._pending_children:
            return self._maybe_activate_oto_children(coid, entry_filled=True)
        if isinstance(event, OrderFilled):
            return self._maybe_activate_oto_children(coid)
        elif self._is_terminal_unfilled(event):
            return handle_entry_terminal_unfilled(self, event, coid)  # O7：部分成交终态缩量
        return True

    def _maybe_activate_oto_children(
        self,
        entry_coid: str,
        *,
        entry_filled: bool | None = None,
        shrink_quantity: int | None = None,
    ) -> bool:
        """父单完全成交时激活子腿；部分成交继续等待。"""
        if not reconcile_uncertain_children(self, entry_coid):
            return False
        # 子腿已提交但完成标记失败时，只补记进度，绝不再次提交该腿。
        unfinished = self._oto_completion_pending.get(entry_coid, set())
        for child_coid in tuple(unfinished):
            if not self._notify_oto_progress(entry_coid, child_coid):
                return False
            unfinished.discard(child_coid)
        if not unfinished:
            self._oto_completion_pending.pop(entry_coid, None)
        if not self._pending_children.get(entry_coid):
            return True
        if entry_filled is None:
            order = self._cached_order(entry_coid)
            if order is None:
                logger.warning(
                    "条件单桥 OTO 激活: entry=%s 不在 Cache，无法判定成交量（保持 pending）",
                    entry_coid,
                )
                return True
            if order.filled_qty != order.quantity:
                logger.warning(
                    "条件单桥 OTO 激活: entry=%s 部分成交 filled=%s/qty=%s，"
                    "子腿继续 pending 待完全成交",
                    entry_coid,
                    order.filled_qty,
                    order.quantity,
                )
                return True
        elif not entry_filled:
            logger.warning(
                "条件单桥 OTO 激活: entry=%s 未完全成交（调用方证据），子腿继续 pending 待完全成交",
                entry_coid,
            )
            return True
        with self._pending_lock:
            children = list(self._pending_children.get(entry_coid, []))
        if not children:
            return True
        # BS-S08: 入场成交证据先落账本再提交子腿（FILLED 删行后崩溃，恢复侧凭标记
        # 重激活 pending 子腿）；O7 缩量证据随标记同笔落账（见 nt_conditional_shrink）。
        if notify_entry_filled_marker(self, entry_coid, shrink_quantity) is False:
            return False
        # 逐腿原子领取后才提交：已领取的腿不能再获得“本地未提交撤销”证明。
        # 锁不覆盖下单调用，避免桥锁与 manager 锁互等；失败必须原位回挂（MS-B-12）。
        failed = 0
        for child in children:
            coid_value = child.client_order_id.value
            with self._pending_lock:
                if self._pending_parent.get(coid_value) != entry_coid:
                    continue  # 遍历快照中的腿已被并发撤销或另一轮领取。
                remaining = [
                    item
                    for item in self._pending_children.get(entry_coid, [])
                    if item.client_order_id.value != coid_value
                ]
                if remaining:
                    self._pending_children[entry_coid] = remaining
                else:
                    self._pending_children.pop(entry_coid, None)
                # parent 已移除而 coid 仍在集合 = 正在提交；撤销只排队，不先发柜台。
                self._pending_parent.pop(coid_value, None)
                if coid_value in self._pending_cancel_evidence:
                    self._pending_cancel_evidence[coid_value] = False
            attempt_committed = False
            try:
                if shrink_quantity is not None:  # O7 缩量：重建等价订单（保留 coid/linkage）
                    child = shrink_order_to_filled_quantity(child, shrink_quantity)
                # BS-V23: 先证据后动作 —— attempt 标记（护栏在 _notify_oto_progress 内，永不抛）
                if not self._notify_oto_progress(entry_coid, coid_value, phase="attempt"):
                    raise RuntimeError("子腿提交意图未耐久保存")
                attempt_committed = True
                submit_child_once(self, child)
            except Exception:
                logger.error(
                    "条件单桥 OTO 激活: 子腿提交失败 coid=%s，挂回 pending 待重试/人工处理",
                    coid_value,
                    exc_info=True,
                )
                with self._pending_lock:
                    self._pending_coids.discard(coid_value)
                    if attempt_committed:
                        # 可能已经入队；保留 attempt，核实前不能再次发送。
                        self._oto_uncertain_children.setdefault(entry_coid, {})[coid_value] = child
                    elif (
                        coid_value not in self._cancel_sent_coids
                        and coid_value not in self._deferred_cancel_coids
                    ):
                        self._defer_oto_child(child)
                failed += 1
                continue
            with self._pending_lock:
                self._pending_coids.discard(coid_value)
                cancel_after_submit = coid_value in self._deferred_cancel_coids
            # BS-V04: 本腿已提交柜台 → 回调消减 pending_legs（否则稳态与「提交前
            # 崩溃」窗口同形，重启会重复提交）。
            self._oto_completion_pending.setdefault(entry_coid, set()).add(coid_value)
            if self._notify_oto_progress(entry_coid, coid_value):
                self._oto_completion_pending[entry_coid].discard(coid_value)
                if not self._oto_completion_pending[entry_coid]:
                    self._oto_completion_pending.pop(entry_coid)
            else:
                failed += 1
            if cancel_after_submit:
                self._cancel_one_leg(coid_value)
        if failed:
            logger.warning(
                "条件单桥 OTO 激活: entry=%s 完全成交，%d 个子腿提交失败已挂回 pending",
                entry_coid,
                failed,
            )
        else:
            logger.info(
                "条件单桥 OTO 激活: entry=%s 完全成交，提交 TP/SL 子腿 %d 个",
                entry_coid,
                len(children),
            )
        return failed == 0

    def _drop_pending_children(self, entry_coid: str, *, reason: str) -> None:
        """entry 未成交即终态 → 丢弃全部 pending 子腿（永不下柜台）."""
        with self._pending_lock:
            children = self._pending_children.pop(entry_coid, [])
            if not children:
                return
            for child in children:
                self._pending_coids.discard(child.client_order_id.value)
                self._pending_parent.pop(child.client_order_id.value, None)
                if child.client_order_id.value in self._pending_cancel_evidence:
                    self._pending_cancel_evidence[child.client_order_id.value] = True
        logger.warning(
            "条件单桥 OTO 撤销: entry=%s %s，丢弃 %d 个未提交子腿",
            entry_coid,
            reason,
            len(children),
        )

    def _drop_pending_child(self, child_coid: str, *, reason: str) -> bool:
        """按子腿 coid 丢弃 pending（撤单命令 / 整体撤条件单命中未提交腿时）."""
        with self._pending_lock:
            parent_coid = self._pending_parent.pop(child_coid, None)
            if parent_coid is None:
                return False
            self._pending_coids.discard(child_coid)
            if child_coid in self._pending_cancel_evidence:
                self._pending_cancel_evidence[child_coid] = True
            remaining = [
                c
                for c in self._pending_children.get(parent_coid, [])
                if c.client_order_id.value != child_coid
            ]
            if remaining:
                self._pending_children[parent_coid] = remaining
            else:
                self._pending_children.pop(parent_coid, None)
        logger.warning("条件单桥: pending 子腿 %s 丢弃（%s）", child_coid, reason)
        return True

    # ------------------------------------------------------------------
    # 下单 / 撤单 / 改单原语（影子模式闸 + dry-run 继承层，见结论 5/6）
    # ------------------------------------------------------------------

    def _submit(self, order: Order) -> None:
        order = self._aligned_order(guard_market_only_order(order))
        if self._shadow:
            logger.warning(
                "%s 不实际提交订单: coid=%s type=%s side=%s qty=%s inst=%s",
                _SHADOW_LOG_PREFIX,
                order.client_order_id,
                order.order_type.name,
                order.side.name,
                order.quantity,
                order.instrument_id,
            )
            return
        submit = self._submit_order_call or self.submit_order
        submit(order)
        manager = self._nt_manager
        if manager is not None and order is not None:
            manager.replace_leg(order.client_order_id.value, order)

    def _aligned_order(self, order: Order) -> Order:
        """把需要 NT 原生互撤管理的腿对齐到桥 self.id（真实重建，结论 4）.

        - OCO / OUO / SIMPLE：对齐到桥 ``self.id``。NETTING OMS 的仓位 id 是
          ``{instrument}-{strategy_id}``；SIMPLE 不对齐则 PRICE 成交落在
          ``COND-STRAT`` 仓，OCO 卖腿在桥仓仍是空头，Sandbox 现金户直接拒。
        - OTO 父单：**不**对齐——原生 ``handle_order_filled`` 的 OTO 分支会对
          linked_order_ids 子腿做 ``cache.order(...)``，pending 子腿未入 Cache
          时抛 RuntimeError（``execution/manager.pyx`` 实测）；父单事件不进
          基类订阅，OTO 激活由桥 pending 机制承担。
        """
        if order.contingency_type == ContingencyType.OTO:
            return order
        bridge_id = self.strategy_id
        if order.strategy_id != bridge_id:
            return realign_order_strategy_id(order, bridge_id)
        return order

    def _cancel_one_leg(self, coid: str) -> bool:
        with self._pending_lock:
            if self._drop_pending_child(coid, reason="条件单撤销命中未提交腿"):
                self._deferred_cancel_coids.discard(coid)
                return True
            if coid in self._pending_coids:
                self._deferred_cancel_coids.add(coid)
                return True  # 已排队，不把尚未送达的撤单写入幂等集合。
        if coid in self._cancel_sent_coids:
            self._deferred_cancel_coids.discard(coid)
            return False
        return self._cancel_cached_or_defer(coid) or self._emit_venue_or_defer(coid)

    def _cancel_cached_or_defer(self, coid: str) -> bool:
        """A2-R3（20260930R3）：缓存订单终态 ⇒ 撤单意图转 deferred（不消耗
        at-most-once 信用；A2 重提复活该 coid 后提交即补撤，无复活则无害）。"""
        order = self._cached_order(coid)
        if order is None:
            return False
        if not getattr(order, "is_closed", False):
            return self._emit_cached_cancel(coid, order)
        with self._pending_lock:
            self._deferred_cancel_coids.add(coid)
        logger.warning("条件单桥撤单: coid=%s 已终态 —— 撤单意图转 deferred（复活即补撤）", coid)
        return True

    def _emit_cached_cancel(self, coid: str, order: Order) -> bool:
        if self._shadow:
            logger.warning("%s 不实际撤单: coid=%s", _SHADOW_LOG_PREFIX, coid)
            self._cancel_sent_coids.add(coid)
            self._deferred_cancel_coids.discard(coid)
            return True
        self._cancel_sent_coids.add(coid)
        cancel = self._cancel_order_call
        if cancel is None:
            from nautilus_trader.model import ClientOrderId

            # rc7 原生原语：Strategy.cancel_order(client_order_id)
            self.cancel_order(ClientOrderId(coid))
        else:
            cancel(order)
        self._deferred_cancel_coids.discard(coid)
        return True

    def _dispatch_exec_cancel(self, coid: str) -> bool:
        """柜台 exec 撤单出口（rc7：回调只接 coid，不再构造 CancelOrder 命令对象）."""
        hook = self._exec_cancel_call
        if hook is None:
            return False
        if self._shadow:
            logger.warning("%s 不实际撤单: coid=%s", _SHADOW_LOG_PREFIX, coid)
            self._cancel_sent_coids.add(coid)
            return True
        try:
            hook(coid)
        except Exception as exc:
            logger.warning("条件单桥撤单: exec cancel 失败 coid=%s", coid, exc_info=True)
            self._deferred_cancel_coids.add(coid)
            raise RuntimeError(f"exec cancel 失败: coid={coid}") from exc
        self._cancel_sent_coids.add(coid)
        self._deferred_cancel_coids.discard(coid)
        return True

    def _emit_venue_or_defer(self, coid: str) -> bool:
        rec = self._load_venue_rec(coid)
        if rec is None:
            self._deferred_cancel_coids.add(coid)
            logger.warning("条件单桥撤单: coid=%s 柜台无记录，推迟到 exec 接线后再试", coid)
            return False
        status = str(rec.get("status") or "").upper()
        from my_trader_pkg.conditional.service import _ACTIVE_BROKER_STATUSES

        if status not in _ACTIVE_BROKER_STATUSES:
            return False
        if self._dispatch_exec_cancel(coid):
            return True
        self._deferred_cancel_coids.add(coid)
        logger.info("条件单桥撤单: coid=%s 已入推迟队列（exec 未接线）", coid)
        return True

    def _load_venue_rec(self, coid: str) -> dict[str, Any] | None:
        loader = self._venue_rec_loader
        if loader is not None:
            rec: Any = None
            try:
                rec = loader(coid)
            except Exception:
                logger.warning("条件单桥撤单: 柜台查询失败 coid=%s", coid, exc_info=True)
            return rec if isinstance(rec, dict) else None
        from my_trader_pkg.conditional.service import _load_broker_order_rec

        return _load_broker_order_rec(coid)

    def modify_leg(
        self,
        target: Any,
        *,
        quantity: Any = None,
        price: Any = None,
        trigger_price: Any = None,
    ) -> None:
        """改单回调（rc7 ``Strategy.modify_order`` 语义；target 可为 Order 或 coid）."""
        if hasattr(target, "client_order_id"):
            order = target
            coid = order.client_order_id.value
        else:
            coid = str(target)
            order = self._cached_order(coid)
        if coid in self._pending_coids:
            logger.warning(
                "条件单桥改触发价: pending 未提交腿 coid=%s 无法修改（激活提交时按构造价），忽略",
                coid,
            )
            return
        if order is None:
            logger.warning("条件单桥改触发价: coid=%s 不在 Cache，忽略", coid)
            return
        if self._shadow:
            logger.warning(
                "%s 不实际改单: coid=%s trigger_price=%s",
                _SHADOW_LOG_PREFIX,
                coid,
                trigger_price,
            )
            return
        modify = self._modify_order_call
        if modify is None:
            from nautilus_trader.model import ClientOrderId

            self.modify_order(
                ClientOrderId(coid),
                quantity=quantity,
                price=price,
                trigger_price=trigger_price,
            )
            return
        modify(
            order,
            quantity=quantity,
            price=price,
            trigger_price=trigger_price,
        )

    def _defer_oto_child(self, order: Order) -> None:
        """把 bracket 的 OUO 子腿（TP/SL）挂 pending，等 entry 完全成交后激活."""
        parent = order.parent_order_id
        if parent is None:
            self._submit(order)
            return
        parent_coid = parent.value
        child_coid = order.client_order_id.value
        with self._pending_lock:
            if child_coid in self._pending_cancel_evidence:
                self._pending_cancel_evidence[child_coid] = False
            self._pending_children.setdefault(parent_coid, []).append(order)
            self._pending_coids.add(child_coid)
            self._pending_parent[child_coid] = parent_coid
        logger.info("条件单桥: bracket 子腿 %s pending（parent=%s）", child_coid, parent_coid)

    def _open_position_id(self, instrument_id: Any) -> Any:
        """只回传本桥 NETTING 仓位 id（``{instrument}-{self.id}``）；外策略仓会被 ExecutionEngine 拒。"""
        if instrument_id is None:
            return None
        expected: Any = None
        try:
            from nautilus_trader.model import PositionId

            expected = PositionId(f"{instrument_id}-{self.strategy_id}")
        except Exception:
            logger.debug(
                "条件单桥: PositionId 构造失败 %r，按未知降级", instrument_id, exc_info=True
            )
            expected = None
        if expected is None:
            return None
        cache = self._cache_ref
        if cache is None:
            return None
        lookup = getattr(cache, "position", None)
        if callable(lookup):
            try:
                pos = lookup(expected)
            except Exception:
                pos = None
            if pos is not None:
                return expected
        positions: Any = None
        try:
            positions = cache.positions_open(instrument_id=instrument_id)
        except Exception:
            logger.debug("条件单桥: positions_open 查询失败，按无匹配降级", exc_info=True)
            positions = None
        for pos in positions or []:
            if getattr(pos, "id", None) == expected:
                return expected
        return None

    def _cached_order(self, coid: str) -> Order | None:
        """从 NT Cache 取腿订单对象（未注册 / 不在 Cache 返回 None）."""
        cache = self._cache_ref
        if cache is None:
            return None
        found: Any = None
        try:
            found = cache.order(ClientOrderId(coid))
        except Exception as e:
            logger.debug("条件单桥 Cache 查询失败 coid=%s: %s", coid, e)
        return found

    @staticmethod
    def _is_terminal_unfilled(event: OrderEvent) -> bool:
        """入场腿「未成交即终态」事件判定（CANCELED / REJECTED / EXPIRED / DENIED）."""
        return isinstance(event, (OrderCanceled, OrderRejected, OrderExpired, OrderDenied))
