"""Phase 3：条件单 NT 侧管理器（SPEC docs/条件单NT迁移独立工程_SPEC_20260821.md）.

本模块提供 :class:`NTConditionalManager` —— 条件单迁移到 NautilusTrader（NT）1.231
的**事件驱动管理器**（纯逻辑、依赖注入、无全局状态），承担条件单的生命周期管理：
创建登记（OCO / Bracket / Simple）、订单事件驱动状态机（成交撤另一腿、入场成交激活
TP/SL 的投影、触发单完成）、整体撤单、触发价修改与状态投影。

设计约束（D1 / D2 / D3 启动会裁决，本模块据此实现并在此注记分工）：

- **D1 混合**：本阶段只实现**本地触发**语义（OrderEmulator 思路的事件驱动状态机）——
  触发仿真由 NT OrderEmulator 承担，本管理器只做事件驱动的关联动作与投影；
  柜台端条件单（真实柜台原生触发）二期不做。
- **D2 影子对照**：先按 NT 原生 OCO / bracket 语义实现，**不预写 A 股特例分支**。
  A 股校验（涨跌停 / 停牌 / T+1 / 集合竞价）不在本模块实现——由调用方在提交前经
  ``adapters/common/risk_pipeline`` 完成（旧链路 ``ConditionalOrderManager`` 亦如此分工）。
- **D3**：本模块**不碰持仓 / Portfolio**；成交事件仅驱动状态流转与关联单操作
  （撤单命令 / 状态投影），不更新任何仓位。

NT 1.231 关键 API 核实结论（wheel 源码实测，2026-08-21，逐条对应实现决策）：

1. **订单状态唯一权威源 = NT 订单 FSM**（``model/orders/base.pyx`` 的 ``Order``
   状态机）：本管理器**不维护第二份状态机**，只存关联关系（cond_id → 订单 id 映射、
   腿角色、兄弟腿 / 子腿关联）；状态一律从 ``Order.status`` / ``Order.is_closed``
   读取。订单事件经 ``Order.apply`` 应用到持有的 Order 对象后驱动动作。
2. **CancelOrder / ModifyOrder 构造签名**（``execution/messages.pyx`` 实测）：
   ``CancelOrder(trader_id, strategy_id, instrument_id, client_order_id,
   venue_order_id, command_id, ts_init, client_id=None, params=None,
   correlation_id=None)``；``ModifyOrder(..., quantity, price, trigger_price,
   command_id, ts_init, ...)``。二者均为 ``TradingCommand`` 子类，故本管理器统一走
   ``send_command: Callable[[TradingCommand], None]`` 单通道发命令（不单独注入
   ``cancel_order`` 回调），调用方可把命令统一路由到 OMS / OrderEmulator。
3. **trigger_price 可修改（本地触发语义内）**：``ModifyOrder`` 携带 ``trigger_price``
   字段（``messages.pyx:1027`` 实测）；``OrderEmulator._handle_modify_order``
   （``execution/emulator.pyx:464`` 实测）会按命令构造 ``OrderUpdated``（含
   ``trigger_price``）下发，触发型订单子类 ``_updated`` 会把新触发价写回订单
   （``stop_market.pyx / limit_if_touched.pyx / market_if_touched.pyx`` 实测）并重挂
   匹配核心。仅 ``has_trigger_price`` 的订单类型可改；真实柜台是否支持改触发价属
   柜台能力（D1 范围内不做柜台侧判断）。
4. **OrderList 经 OMS / OrderEmulator 提交后 OCO / OTO / OUO 均为 NT 原生行为**
   （``execution/manager.pyx`` ``handle_order_filled`` / ``handle_contingencies``
   与 ``execution/emulator.pyx`` ``_handle_submit_order_list`` 实测）：
   - OCO 腿任何成交事件 → ``OrderManager`` 原生撤另一腿；OCO 腿 CANCELED / REJECTED /
     EXPIRED → ``handle_contingencies`` 同样撤另一腿；
   - bracket 的 OUO 子腿（TP / SL）在 OrderList 提交时被 emulator **跳过**
     （``parent.contingency_type == OTO`` 则 ``continue``），入场单成交后由
     ``OrderManager`` 原生 ``create_new_submit_order`` **自动激活提交**（含数量同步）；
   - OUO 腿终态（FILLED / CANCELED / REJECTED / EXPIRED）→ ``handle_contingencies``
     原生撤另一 OUO 腿。
   结论：**本管理器对上述场景做同语义的影子驱动**（OCO 成交撤另一腿 / OUO 终态
   撤另一腿 / entry 未成交即终态撤 TP/SL），**不重提 TP/SL**（激活提交由 NT
   原生 OrderManager 完成）、不做无条件双撤；与 NT 原生互撤构成双驱动并存，
   防双撤由 ``_cancel_leg`` 三重闸 + 桥级 per-coid 撤单去重保证收敛为单撤。
   > **口径提示（BS-V23 follow-up ④，2026-10-02）**：上面「OUO 子腿由 NT 原生
   > ``OrderManager`` 自动激活提交」是**本管理器 / OrderList 路径**的描述。当前
   > BRACKET/OTO 生产装配走 ``nt_conditional_bridge.py``：OUO 子腿在 OrderList 提交前
   > 就被**摘出 defer**，由桥在入场完全成交后自行提交并落「提交尝试/已提交」证据
   > （见桥 docstring 结论 3/4）。该装配下原生自动激活**无对象可激活**。下述三条钉钉住的是**推理前提**，
   > 故结论由此推出 —— 既有钉：``test_send_order_list_bracket_defers_tp_sl`` /
   > ``test_send_order_list_bracket_filters_ouo_children``（子腿从不下提交表 ⇒ 原生与
   > emulator 侧都看不到它们）、``test_oto_entry_keeps_original_strategy_id``（父单保持
   > 原 ``_STRAT`` 且 ``!= bridge.id`` ⇒ 只订桥自身事件的基类原生订阅收不到其成交）。
   > **证据边界**：以上是**接线层机械实测**；NT 原生 ``OrderManager`` 的整节点运行时行为
   > 未在本机复现（**未证实**）——若将来可达则与桥构成重复提交，须另行钉住。
   生产接线中事件已被 ExecutionEngine 先 apply 后 publish（``execution/
   engine.pyx`` 实测），本管理器按腿当前状态驱动（见 ``on_event`` docstring）。
5. **事件构造签名**（``model/events/order.pyx`` 实测）：见 ``on_event`` docstring
   与测试构造辅助；``OrderTriggered`` 仅 STOP_LIMIT / TRAILING_STOP_LIMIT /
   LIMIT_IF_TOUCHED 可 apply（``base.pyx`` ``TRIGGERABLE_ORDER_TYPES``），
   StopMarket / MIT 触发走 ``OrderReleased`` → 转换市场单路径——事件 apply 失败时
   本管理器按幂等事件处理（debug 记录，不驱动动作）。

与旧状态机语义的对应关系（D2 影子对照口径，旧实现为
``conditional/conditional_orders.py`` 的 ``ConditionalOrderManager`` +
``conditional/conditional_order_eval.py`` 的 ``process_oco_event`` /
``process_bracket_event`` / ``process_simple_event``）：

- 旧 ``create_oco`` → ACTIVE + 两腿提交；旧 ``process_oco_event`` 一腿成交 → 撤另一腿
  → COMPLETED。本管理器 ``create_oco`` + ``on_event`` 同语义，但撤腿动作带 at-most-once
  去重（旧实现由事件去重窗口兜底，本实现由 ``cancel_sent`` 集合机械保证）。
- 旧 ``create_bracket`` 入场成交 → ``_place_tp_sl`` 下 TP/SL；NT 侧该激活由
  OrderManager 原生完成（见结论 4），本管理器 ``on_event`` 仅投影入场成交状态。
- 旧 ``modify_simple`` 支持改触发价（本地对象变更 + 重新提交）；NT 侧改走
  ``ModifyOrder(trigger_price=...)`` 命令（见结论 3），对无触发价订单类型返回 False。
- 旧 ``CANCELLING → CANCELED`` 等过渡状态不再维护：撤销过程由 NT 订单 FSM 的
  PENDING_CANCEL / CANCELED 表达，本管理器只投影。
"""

from __future__ import annotations

import logging
import threading
import time
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Callable

from nautilus_trader.core import UUID4
from nautilus_trader.live import CancelOrder
from nautilus_trader.live import ModifyOrder

from nautilus_trader.model import OrderStatus


from nautilus_trader.model import OrderFilled
from nautilus_trader.model import ClientOrderId
from nautilus_trader.model import OrderListId
from nautilus_trader.model import Price

from nautilus_trader.model import OrderList

from my_trader_pkg.conditional.conditional_shared import (
    Order,
    _ORDER_EVENT_TYPES,
    OrderEvent,
    TradingCommand,
    InvalidStateTrigger,
)
from my_trader_pkg.conditional.nt_conditional_bridge_rc7 import OrderLegGroup

from my_trader_pkg.conditional.nt_conditional_factory import build_bracket_orders
from my_trader_pkg.conditional.nt_conditional_factory import build_oco_orders

logger = logging.getLogger(__name__)

# 腿角色常量（登记与投影用，与旧状态机语义一一对应）
_ROLE_OCO_PRIMARY = "primary"
_ROLE_OCO_SECONDARY = "secondary"
_ROLE_BRACKET_ENTRY = "entry"
_ROLE_BRACKET_TP = "take_profit"
_ROLE_BRACKET_SL = "stop_loss"
_ROLE_SIMPLE_TRIGGER = "trigger"

_KIND_OCO = "OCO"
_KIND_BRACKET = "BRACKET"
_KIND_SIMPLE = "SIMPLE"

# _apply_event 结果分类（供 on_event 决定是否驱动关联动作）：
# - 成功应用（单测直喂未应用事件）；
# - 事件已应用（InvalidStateTrigger 乱序/重放 或 KeyError 重复成交回报）——
#   生产接线中 ExecutionEngine 先 apply 后 publish（execution/engine.pyx 实测），
#   全部事件都属此类，**不阻断**驱动（on_event 改按腿当前 OrderStatus 驱动）；
# - 数据不一致（ValueError）——不驱动任何关联动作（防误撤）。
_APPLY_APPLIED = "applied"
_APPLY_ALREADY = "already_applied"
_APPLY_INCONSISTENT = "inconsistent"


@dataclass
class _ConditionalRecord:
    """单个条件单的内部登记：只存关联关系与 cond_id → 订单映射（不维护第二份状态机）.

    Attributes
    ----------
    cond_id : str
        条件单标识（OCO / bracket 取 OrderListId.value；simple 取订单 coid value）。
    kind : str
        条件单类型：``OCO`` / ``BRACKET`` / ``SIMPLE``。
    order_list_id : OrderListId or None
        包装 OrderList 的 id（simple 无 OrderList 为 None）。
    legs : dict[str, Order]
        client_order_id.value → 腿订单（插入序 = 腿角色序，NT 订单 FSM 为状态权威源）。
    roles : dict[str, str]
        client_order_id.value → 腿角色（primary/secondary/entry/take_profit/stop_loss/trigger）。
    siblings : dict[str, str]
        client_order_id.value → 成交 / 终态后需撤的兄弟腿 coid（OCO 两腿互指；
        bracket 的 TP ↔ SL 互指）。
    children : dict[str, list[str]]
        OTO 父单 coid → 子单 coid 列表（bracket 的 entry → [tp, sl]），父单未成交
        即终态时撤子腿用。
    cancel_sent : set[str]
        已由本管理器发出 CancelOrder 的腿 coid（at-most-once 机械闸，防双撤）。
    """

    cond_id: str
    kind: str
    order_list_id: OrderListId | None
    legs: dict[str, Order] = field(default_factory=dict)
    roles: dict[str, str] = field(default_factory=dict)
    siblings: dict[str, str] = field(default_factory=dict)
    children: dict[str, list[str]] = field(default_factory=dict)
    cancel_sent: set[str] = field(default_factory=set)


def _entry_terminal_without_fill(leg: Order) -> bool:
    """entry 已终态且零成交（部分成交不撤子腿，见 on_event 注释 O7）."""
    return bool(leg.is_closed and leg.status != OrderStatus.FILLED and leg.filled_qty == 0)


def _has_trigger_price(order: Order) -> bool:
    """rc7：仅触发型订单子类暴露 has_trigger_price；其余类型语义为 False."""
    return bool(getattr(order, "has_trigger_price", False))


def _build_command(cls: Any, **fields: Any) -> Any:
    """构造撤单/改单命令；rc8 的 Cython final 命令类不可实例化时退回同字段轻量对象.

    rc8 起 ``live.CancelOrder`` / ``live.ModifyOrder`` 由 Rust 侧持有且
    ``TypeError: cannot create ... instances``（与 ``live.SubmitOrder`` 同）；
    调用方只读取命令字段，故退回 ``SimpleNamespace`` 同形替身（与
    ``execution/venue_router._instantiate_or_fields`` 同口径）。
    """
    try:
        return cls(**fields)
    except (TypeError, ValueError):
        from types import SimpleNamespace

        return SimpleNamespace(**fields)


class NTConditionalManager:
    """条件单 NT 侧管理器：事件驱动状态机 + 生命周期（创建 / 撤单 / 改触发价 / 投影）.

    纯逻辑、依赖注入、无全局状态：订单提交与命令发送全部经构造注入的回调完成，
    本类不持有任何 NT OMS / Portfolio / 行情组件引用（D3 分工）。

    Parameters
    ----------
    send_order : Callable[[Order], None]
        单腿提交回调：simple 触发单必走此口；OCO / Bracket 在未注入
        ``send_order_list`` 时回退逐腿调用（测试替身 / 旧接线）。
    send_command : Callable[[TradingCommand], None]
        命令发送回调：本管理器统一经此通道发送 ``CancelOrder`` / ``ModifyOrder``
        （二者均为 ``TradingCommand`` 子类），不单独注入 ``cancel_order`` 回调——
        单一通道便于调用方把命令统一路由到 OMS 风险引擎 / OrderEmulator。
    send_order_list : Callable[[OrderList], None] or None
        生产必须注入。OCO / Bracket 一次提交 ``OrderList``，走 NT 列表通道 +
        xtquant ``_submit_order_list``（OTO 子腿由适配器 skip）。命名不用
        ``submit_order_list``，避免遮蔽 ``Strategy.submit_order_list``。

    Notes
    -----
    线程安全：全部状态读写经内部 RLock 串行化；回调在锁内被调用（RLock 可重入，
    调用方在回调中再调本管理器方法是安全的）。注册先于提交：``create_*`` 先登记
    后逐腿 ``send_order``，提交回调抛异常会向上传播且登记保留（同 cond_id 重建会
    抛 ValueError 重复登记），调用方自行决定重试或清理——与旧管理器
    ``_handle_submit_failure`` 的自动重试语义的差异在此注记。
    """

    def __init__(
        self,
        send_order: Callable[[Order], None],
        send_command: Callable[[TradingCommand], None] | None = None,
        send_order_list: Callable[[OrderLegGroup | OrderList], None] | None = None,
        *,
        cancel_order: Callable[[Order], None] | None = None,
        modify_order: Callable[..., None] | None = None,
    ) -> None:
        self._send_order = send_order
        self._send_command = send_command
        self._cancel_order_cb = cancel_order
        self._modify_order_cb = modify_order
        self._send_order_list = send_order_list
        self._lock = threading.RLock()
        # cond_id → 登记；client_order_id.value → cond_id 反向索引（O(1) 事件路由）
        self._conds: dict[str, _ConditionalRecord] = {}
        self._coid_to_cond: dict[str, str] = {}

    # ------------------------------------------------------------------
    # 创建登记
    # ------------------------------------------------------------------

    def create_oco(self, primary: Order, secondary: Order, *, cond_id: str | None = None) -> str:
        """创建 OCO 条件单：``build_oco_orders`` 包装校验 → 登记 → 提交两腿.

        ``cond_id`` 可选：账本写前落盘时先生成 ``OCO-<uuid12>``，再传入以免
        账本 id 与 OrderListId 不一致。

        Parameters
        ----------
        primary / secondary : Order
            已构建的 NT 订单（构建期已携带 ``ContingencyType.OCO`` 与互为指向的
            ``linked_order_ids``，由 ``nt_order_from_spec`` 工厂写入；校验与包装
            复用 Phase 2 ``build_oco_orders``）。

        Returns
        -------
        str
            cond_id —— 取包装 OrderList 的 id（``OCO-<uuid12>`` 或调用方工厂生成）。

        Raises
        ------
        ValueError
            - 两腿校验失败（标的不一致 / 方向未相反 / coid 相同 / 关联字段不符，
              由 ``build_oco_orders`` 抛出）；
            - 重复登记：cond_id 或任一腿 coid 已被本管理器跟踪。
        回调异常
            ``send_order`` 抛出的异常原样传播（登记已保留，见类 docstring）。

        与旧状态机语义对应：旧 ``ConditionalOrderManager.create_oco`` 建 ``OCOGroup``
        （ACTIVE）并提交两腿；本方法同语义，互撤动作由 ``on_event`` 驱动（或由 NT
        OrderManager 原生完成，见模块 docstring 结论 4）。
        """
        order_list = build_oco_orders(primary, secondary, order_list_id=cond_id)
        cond_id = order_list.id.value
        with self._lock:
            self._check_duplicate(cond_id, [primary.client_order_id, secondary.client_order_id])
            cond = _ConditionalRecord(
                cond_id=cond_id,
                kind=_KIND_OCO,
                order_list_id=order_list.id,
            )
            for leg, role in ((primary, _ROLE_OCO_PRIMARY), (secondary, _ROLE_OCO_SECONDARY)):
                coid = leg.client_order_id.value
                cond.legs[coid] = leg
                cond.roles[coid] = role
                self._coid_to_cond[coid] = cond_id
            cond.siblings[primary.client_order_id.value] = secondary.client_order_id.value
            cond.siblings[secondary.client_order_id.value] = primary.client_order_id.value
            self._conds[cond_id] = cond
        self._emit_created(order_list, [primary, secondary])
        logger.info(
            "条件单 %s: OCO 已创建并提交两腿 %s / %s",
            cond_id,
            primary.client_order_id,
            secondary.client_order_id,
        )
        return cond_id

    def create_bracket(
        self,
        entry: Order,
        take_profit: Order,
        stop_loss: Order,
        *,
        cond_id: str | None = None,
    ) -> str:
        """创建 Bracket 条件单：``build_bracket_orders`` 包装校验 → 登记 → 提交三腿.

        ``cond_id`` 可选：账本写前落盘时先生成 ``BRKT-<uuid12>``。

        Parameters
        ----------
        entry / take_profit / stop_loss : Order
            已构建的三腿订单：entry 携带 ``ContingencyType.OTO``；TP/SL 携带
            ``ContingencyType.OUO``、``reduce_only`` 且 ``parent_order_id`` 指向
            entry（``OrderList.is_bracket()`` 硬契约，由 Phase 2 工厂校验）。

        Returns
        -------
        str
            cond_id —— 取包装 OrderList 的 id（``BRKT-<uuid12>`` 或调用方工厂生成）。

        Raises
        ------
        ValueError
            - 三腿校验失败（标的不一致 / 方向未相反 / 价格关系非法 / 关联字段不符，
              由 ``build_bracket_orders`` 抛出）；
            - 重复登记：cond_id 或任一腿 coid 已被本管理器跟踪。
        回调异常
            ``send_order`` 抛出的异常原样传播（登记已保留，见类 docstring）。

        与旧状态机语义对应：旧实现入场成交后才 ``_place_tp_sl`` 下 TP/SL；NT 侧三腿
        在创建时即提交，但 OrderEmulator 会**原生推迟** OUO 子腿（见模块 docstring
        结论 4），入场成交后由 OrderManager 原生激活——本管理器 ``on_event`` 对入场
        成交只做状态投影，不重提 TP/SL（避免重复挂单）。
        """
        order_list = build_bracket_orders(entry, take_profit, stop_loss, order_list_id=cond_id)
        cond_id = order_list.id.value
        legs = [entry, take_profit, stop_loss]
        with self._lock:
            self._check_duplicate(cond_id, [leg.client_order_id for leg in legs])
            cond = _ConditionalRecord(
                cond_id=cond_id,
                kind=_KIND_BRACKET,
                order_list_id=order_list.id,
            )
            roles = (_ROLE_BRACKET_ENTRY, _ROLE_BRACKET_TP, _ROLE_BRACKET_SL)
            for leg, role in zip(legs, roles, strict=True):
                coid = leg.client_order_id.value
                cond.legs[coid] = leg
                cond.roles[coid] = role
                self._coid_to_cond[coid] = cond_id
            tp_coid = take_profit.client_order_id.value
            sl_coid = stop_loss.client_order_id.value
            cond.siblings[tp_coid] = sl_coid
            cond.siblings[sl_coid] = tp_coid
            cond.children[entry.client_order_id.value] = [tp_coid, sl_coid]
            self._conds[cond_id] = cond
        self._emit_created(order_list, legs)
        logger.info(
            "条件单 %s: BRACKET 已创建并提交三腿 entry=%s tp=%s sl=%s",
            cond_id,
            entry.client_order_id,
            take_profit.client_order_id,
            stop_loss.client_order_id,
        )
        return cond_id

    def create_simple(self, order: Order) -> str:
        """创建简单触发条件单：登记 → 提交单腿触发单.

        Parameters
        ----------
        order : Order
            经 Phase 2 ``build_simple_trigger_order`` 产出的触发单
            （StopMarketOrder / LimitIfTouchedOrder / MarketIfTouchedOrder 之一，
            携带 ``emulation_trigger`` 本地仿真触发）。

        Returns
        -------
        str
            cond_id —— 单腿条件单的身份即其订单 coid（``str(order.client_order_id)``）。

        Raises
        ------
        ValueError
            - 订单无触发价（非触发型订单，如普通 LimitOrder / MarketOrder）——
              简单条件单必须是触发型订单；
            - 重复登记：cond_id 或该腿 coid 已被本管理器跟踪。
        回调异常
            ``send_order`` 抛出的异常原样传播（登记已保留，见类 docstring）。

        D1 注记：本地触发语义——单腿触发成交（``OrderFilled``）后即投影完成；触发
        仿真由 OrderEmulator 承担（BID_ASK 触发，见工厂 ``build_simple_trigger_order``）。
        柜台端原生触发（``emulation_trigger=NO_TRIGGER`` 挂真实柜台触发单）属二期，
        本管理器对该场景只做事件投影、不做柜台侧逻辑。
        """
        if not _has_trigger_price(order):
            raise ValueError(
                f"simple 条件单必须为触发型订单（has_trigger_price=True），"
                f"got {type(order).__name__} {order.client_order_id}"
            )
        cond_id = order.client_order_id.value
        with self._lock:
            self._check_duplicate(cond_id, [order.client_order_id])
            cond = _ConditionalRecord(
                cond_id=cond_id,
                kind=_KIND_SIMPLE,
                order_list_id=None,
            )
            cond.legs[cond_id] = order
            cond.roles[cond_id] = _ROLE_SIMPLE_TRIGGER
            self._coid_to_cond[cond_id] = cond_id
            self._conds[cond_id] = cond
        self._send_order(order)
        logger.info("条件单 %s: SIMPLE 已创建并提交触发单 %s", cond_id, order.client_order_id)
        return cond_id

    # ------------------------------------------------------------------
    # 恢复注入（Phase 4 nt_conditional_recovery.RecoveredConditionalSink 契约）
    # ------------------------------------------------------------------

    def register_recovered(self, cond_id: str, kind: str, legs: list[Order]) -> bool:
        """把**已存在**的腿订单登记进本管理器（崩溃恢复注入入口）.

        Phase 4 恢复契约（``nt_conditional_recovery.RecoveredConditionalSink``）：
        NT Cache 重启恢复扫描产出快照后经本入口逐条注入。**不重新 send_order /
        send_command**——腿订单已在柜台 / OMS 存活，本方法只重建登记表与事件路由
        索引，状态机投影以腿订单当前 ``OrderStatus`` 为唯一权威源。

        Parameters
        ----------
        cond_id : str
            条件单标识（恢复快照的 cond_id；OCO/BRACKET 为 OrderListId.value）。
        kind : str
            ``OCO`` / ``BRACKET`` / ``SIMPLE``（非三者之一返回 False）。
        legs : list[Order]
            腿订单（OCO 2 腿、BRACKET 3 腿、SIMPLE 1 腿；数量不符返回 False）。

        Returns
        -------
        bool
            True 表示注入成功；False 表示跳过（cond_id 已登记 / kind 或腿数非法），
            不抛异常——恢复是幂等收敛过程，单条失败以日志呈现、不阻断其余快照。

        Notes
        -----
        与 ``create_*`` 的差异：本入口不做工厂包装校验（订单关联字段在恢复时已
        固化于腿订单自身），只校验数量与唯一性；腿角色按 kind 固定顺序指派。
        """
        if kind not in (_KIND_OCO, _KIND_BRACKET, _KIND_SIMPLE):
            logger.warning("恢复注入: 未知条件单类型 %s (cond_id=%s)，跳过", kind, cond_id)
            return False
        expected = {_KIND_OCO: 2, _KIND_BRACKET: 3, _KIND_SIMPLE: 1}[kind]
        if len(legs) != expected:
            logger.warning(
                "恢复注入: %s 腿数 %d != 期望 %d (cond_id=%s)，跳过",
                kind,
                len(legs),
                expected,
                cond_id,
            )
            return False
        with self._lock:
            coids = [leg.client_order_id for leg in legs]
            if cond_id in self._conds or any(c.value in self._coid_to_cond for c in coids):
                logger.info("恢复注入: cond_id=%s 已登记（或腿 coid 重复），跳过", cond_id)
                return False
            cond = _ConditionalRecord(cond_id=cond_id, kind=kind, order_list_id=None)
            if kind == _KIND_OCO:
                oco_roles = (_ROLE_OCO_PRIMARY, _ROLE_OCO_SECONDARY)
                for leg, role in zip(legs, oco_roles, strict=True):
                    cond.legs[leg.client_order_id.value] = leg
                    cond.roles[leg.client_order_id.value] = role
                    self._coid_to_cond[leg.client_order_id.value] = cond_id
                cond.siblings[coids[0].value] = coids[1].value
                cond.siblings[coids[1].value] = coids[0].value
            elif kind == _KIND_BRACKET:
                bracket_roles = (_ROLE_BRACKET_ENTRY, _ROLE_BRACKET_TP, _ROLE_BRACKET_SL)
                for leg, role in zip(legs, bracket_roles, strict=True):
                    cond.legs[leg.client_order_id.value] = leg
                    cond.roles[leg.client_order_id.value] = role
                    self._coid_to_cond[leg.client_order_id.value] = cond_id
                cond.children[coids[0].value] = [coids[1].value, coids[2].value]
                cond.siblings[coids[1].value] = coids[2].value
                cond.siblings[coids[2].value] = coids[1].value
            else:  # SIMPLE
                leg = legs[0]
                cond.legs[leg.client_order_id.value] = leg
                cond.roles[leg.client_order_id.value] = _ROLE_SIMPLE_TRIGGER
                self._coid_to_cond[leg.client_order_id.value] = cond_id
            self._conds[cond_id] = cond
        logger.info("恢复注入: cond_id=%s kind=%s 腿数=%d 登记完成", cond_id, kind, len(legs))
        return True

    # ------------------------------------------------------------------
    # 事件驱动状态机
    # ------------------------------------------------------------------

    def owns_order(self, client_order_id: str) -> bool:
        """判断订单是否属于本条件单管理器；与事件路由使用同一索引。"""
        with self._lock:
            return client_order_id in self._coid_to_cond

    def on_event(self, event: OrderEvent) -> None:
        """处理订单事件：apply 到腿订单（NT FSM 权威源）后按类型驱动关联动作.

        事件流向（D1 本地触发语义）：调用方把 OMS / OrderEmulator 产生的
        ``OrderEvent`` 逐条喂入本方法。事件含不认识的 ``client_order_id``
        （非本管理器跟踪的 cond 或腿）一律忽略并 debug 日志。

        Parameters
        ----------
        event : OrderEvent
            NT 订单事件（``OrderFilled`` / ``OrderAccepted`` / ``OrderCanceled`` /
            ``OrderRejected`` / ``OrderTriggered`` / ``OrderExpired`` /
            ``OrderPendingCancel`` / ``OrderPendingUpdate`` / ``OrderUpdated`` /
            ``OrderSubmitted`` 等，构造签名见 ``model/events/order.pyx``）。

        Returns
        -------
        None

        各类型驱动规则（影子对照旧 ``process_oco_event`` / ``process_bracket_event`` /
        ``process_simple_event``，并叠加 NT 原生行为核实结论，见模块 docstring 结论 4）：

        - **OCO**：任一腿收到 ``OrderFilled``（含部分成交——与 NT OrderManager 原生
          语义一致）或进入终态（CANCELED / REJECTED / EXPIRED / DENIED）→ 对另一腿
          发 ``CancelOrder``（at-most-once，另一腿已终态 / 已 PENDING_CANCEL 则跳过）。
          两腿都成交后取消无动作（无待撤腿）。
        - **BRACKET**：entry ``OrderFilled`` → 仅投影（TP/SL 激活提交由 NT
          OrderManager 原生完成，本管理器不重提、避免重复挂单）；entry 未成交即
          终态 → 撤 TP/SL 子腿（NT 原生 OTO 关单撤子单语义）；TP / SL 任一腿进入
          终态 → 撤另一腿（NT 原生 OUO 联动语义 + 旧 COMPLETED 语义）。
        - **SIMPLE**：仅投影——``OrderFilled`` 即完成（D1：单腿触发成交后即完成）；
          撤单 / 拒绝 / 过期同样只投影。

        生产接线要点（2026-08-22 盲核审计 P1 修复）：ExecutionEngine 对回报**先**
        ``_apply_event_to_order`` 再 ``msgbus.publish_c``（``execution/engine.pyx``
        实测），本管理器收到的生产事件**已应用**到 Cache 订单对象；腿订单与
        Cache 订单同对象时（SIMPLE / OTO 父单 / 恢复注入腿）``leg.apply`` 会抛
        ``InvalidStateTrigger``。此时**不**再丢弃驱动（历史实现 ``applied=False``
        早退导致 manager 驱动在生产接线整体失效），改按腿订单**当前**
        ``OrderStatus`` 继续驱动（``_APPLY_ALREADY`` 不阻断，``_drive`` 读当前
        状态而非重放事件）；仅数据不一致事件（``ValueError``，``_APPLY_INCONSISTENT``）
        不驱动（防误撤）。与 NT 原生 OrderManager 双驱动并存下的防双撤见
        ``_cancel_leg`` docstring。

        事件幂等：重复回报（同 trade_id 的 ``OrderFilled``）与非法状态迁移
        （``InvalidStateTrigger``）apply 失败时 debug 记录，仍按当前状态驱动
        （机械防双撤闸保证不重复发单，见 ``_cancel_leg``）。
        """
        coid = event.client_order_id.value
        with self._lock:
            cond_id = self._coid_to_cond.get(coid)
            cond = self._conds.get(cond_id) if cond_id is not None else None
            if cond is None or coid not in cond.legs:
                logger.debug(
                    "条件单管理器: 忽略无关订单事件 coid=%s type=%s", coid, type(event).__name__
                )
                return
            leg = cond.legs[coid]
            result = self._apply_event(leg, event)
            if result is _APPLY_INCONSISTENT:
                return  # 数据不一致事件：仅投影现有状态，不驱动（防误撤）
            self._drive(cond, coid, leg, event)

    # ------------------------------------------------------------------
    # 撤单 / 修改
    # ------------------------------------------------------------------

    def cancel_conditional(self, cond_id: str) -> list[ClientOrderId]:
        """撤销条件单全部未终态腿.

        Parameters
        ----------
        cond_id : str
            条件单标识（``create_*`` 返回值）。

        Returns
        -------
        list[ClientOrderId]
            本次实际发出 ``CancelOrder`` 的腿 client_order_id 列表（已终态 /
            已 PENDING_CANCEL / 本管理器已发过撤单的腿跳过，不重复发）——
            旧 ``cancel_oco`` / ``cancel_bracket`` / ``cancel_simple`` 的
            CANCELLING 过渡由 NT 订单 FSM 的 PENDING_CANCEL / CANCELED 表达。

        Notes
        -----
        未知 cond_id 返回空列表（不抛异常，幂等）。撤单确认（``OrderCanceled``
        回报）经 ``on_event`` 投影到 ``states()``。
        """
        with self._lock:
            cond = self._conds.get(cond_id)
            if cond is None:
                logger.debug("条件单管理器: cancel_conditional 未知 cond_id=%s", cond_id)
                return []
            affected: list[ClientOrderId] = []
            for coid in list(cond.legs):
                sent = self._cancel_leg(cond, coid)
                if sent is not None:
                    affected.append(sent)
            return affected

    def modify_trigger(self, cond_id: str, new_trigger_price: Price) -> bool:
        """修改条件单触发价：对可改腿发 ``ModifyOrder(trigger_price=...)``.

        NT 1.231 核实结论（详见模块 docstring 结论 3）：``ModifyOrder`` 构造支持
        ``trigger_price`` 字段，且本地触发语义内（OrderEmulator）该字段会经
        ``OrderUpdated`` 应用到订单并重挂匹配核心——因此触发价**可改**。但仅
        ``has_trigger_price`` 的订单类型可携带触发价：OCO 两腿为普通限价/市价单
        （无触发价）时返回 False；bracket 的 SL（StopMarket）与 simple 触发单可改。
        真实柜台是否支持改触发价属柜台能力（D1 范围内不做柜台侧判断）。

        降级面对照：旧 ``modify_simple`` 支持改触发价；本实现在同一能力范围内
        （本地触发语义），无功能降级——对无触发价订单类型 / 未知 cond / 全部腿
        已终态的情况返回 False。

        Parameters
        ----------
        cond_id : str
            条件单标识（``create_*`` 返回值）。
        new_trigger_price : Price
            新触发价（正数，由 ``Price`` 构造器保证）。

        Returns
        -------
        bool
            True：至少对一条腿发出了 ``ModifyOrder``；False：未知 cond_id、无
            可改腿（订单类型无触发价）或全部腿已终态 / 已 PENDING_CANCEL /
            已 PENDING_UPDATE。
        """
        with self._lock:
            cond = self._conds.get(cond_id)
            if cond is None:
                logger.debug("条件单管理器: modify_trigger 未知 cond_id=%s", cond_id)
                return False
            sent = False
            for coid in list(cond.legs):
                leg = cond.legs[coid]
                if not _has_trigger_price(leg):
                    continue
                if leg.is_closed or leg.is_pending_cancel or leg.is_pending_update:
                    continue
                if self._modify_order_cb is not None:
                    self._modify_order_cb(
                        leg,
                        quantity=None,
                        price=None,
                        trigger_price=new_trigger_price,
                    )
                    sent = True
                    logger.info(
                        "条件单 %s: 已回调 modify_order 改触发价 coid=%s → %s",
                        cond_id,
                        coid,
                        new_trigger_price,
                    )
                    continue
                if self._send_command is None:
                    raise RuntimeError(
                        "NTConditionalManager: 未注入 send_command，无法发送 ModifyOrder"
                    )
                command = _build_command(
                    ModifyOrder,
                    trader_id=leg.trader_id,
                    strategy_id=leg.strategy_id,
                    instrument_id=leg.instrument_id,
                    client_order_id=leg.client_order_id,
                    venue_order_id=leg.venue_order_id,
                    quantity=None,
                    price=None,
                    trigger_price=new_trigger_price,
                    command_id=UUID4(),
                    ts_init=time.time_ns(),
                )
                self._send_command(command)
                sent = True
                logger.info(
                    "条件单 %s: 已发 ModifyOrder 改触发价 coid=%s → %s",
                    cond_id,
                    coid,
                    new_trigger_price,
                )
            return sent

    # ------------------------------------------------------------------
    # 状态投影
    # ------------------------------------------------------------------

    def states(self) -> dict[str, str]:
        """返回 cond_id → 状态投影（单一权威源 = NT 订单状态）.

        投影格式：``"<KIND> <role>=<status>,<role>=<status>..."``，腿序为登记序
        （OCO: primary, secondary；BRACKET: entry, take_profit, stop_loss；
        SIMPLE: trigger），status 取自 ``Order.status.name``（NT 订单 FSM，
        如 INITIALIZED / SUBMITTED / ACCEPTED / TRIGGERED / PARTIALLY_FILLED /
        FILLED / PENDING_CANCEL / CANCELED / REJECTED / EXPIRED / DENIED）。

        本类不维护第二份状态机：投影只做字符串拼接，不含任何状态转换逻辑；旧
        ``OCOGroup.status`` 等（ACTIVE / COMPLETED / CANCELED ...）由调用方按
        腿状态自行推导。

        Returns
        -------
        dict[str, str]
            cond_id → 投影字符串；含已终态条件单（本管理器不做自动清理，清理
            与持久化由调用方负责）。
        """
        with self._lock:
            return {cond_id: self._project(cond) for cond_id, cond in self._conds.items()}

    # ------------------------------------------------------------------
    # 内部实现
    # ------------------------------------------------------------------

    def _emit_created(self, order_list: OrderLegGroup | OrderList, legs: list[Order]) -> None:
        """生产走列表通道；未注入 ``send_order_list`` 时回退逐腿（测试兼容）."""
        if self._send_order_list is not None:
            self._send_order_list(order_list)
            return
        for leg in legs:
            self._send_order(leg)

    def _check_duplicate(self, cond_id: str, coids: list[ClientOrderId]) -> None:
        """登记前查重：cond_id 或任一腿 coid 已被跟踪则抛 ValueError."""
        if cond_id in self._conds:
            raise ValueError(f"条件单重复登记: cond_id={cond_id!r} 已存在")
        for coid in coids:
            if coid.value in self._coid_to_cond:
                raise ValueError(
                    f"订单腿重复登记: {coid} 已被条件单 {self._coid_to_cond[coid.value]!r} 跟踪"
                )

    def _apply_event(self, leg: Order, event: OrderEvent) -> str:
        """把事件应用到腿订单（NT FSM 为唯一状态权威源），返回应用结果分类.

        结果分类（模块常量）：
        - ``_APPLY_APPLIED``：本管理器成功应用（单测直喂未应用事件的场景）；
        - ``_APPLY_ALREADY``：事件已应用——``InvalidStateTrigger``（乱序 / 重放）
          或 ``KeyError``（相同 trade_id 的重复成交回报）。生产接线中
          ExecutionEngine 先 apply 后 publish（``execution/engine.pyx`` 实测），
          全部事件都属此类；**不阻断驱动**（``on_event`` 改按腿当前状态驱动）；
        - ``_APPLY_INCONSISTENT``：数据不一致（rc8 起 ``Order.apply`` 不再校验
          venue_order_id，改由本方法显式比对后返回；其余 ``ValueError`` 如
          StopMarket 收到 OrderTriggered）——不驱动任何关联动作。
        """
        event_venue = getattr(event, "venue_order_id", None)
        if (
            event_venue is not None
            and leg.venue_order_id is not None
            and event_venue != leg.venue_order_id
        ):
            # rc8 起 Order.apply 不再校验事件 venue_order_id（1.231 抛 ValueError），
            # 此处显式保留「数据不一致不驱动」闸：venue 对不上的事件不得驱动撤兄弟腿。
            logger.warning(
                "条件单管理器: 事件 venue_order_id 不匹配被忽略 coid=%s type=%s (event=%s leg=%s)",
                leg.client_order_id,
                type(event).__name__,
                event_venue,
                leg.venue_order_id,
            )
            return _APPLY_INCONSISTENT
        try:
            leg.apply(event)
        except InvalidStateTrigger:
            logger.debug(
                "条件单管理器: 事件已应用（非法状态迁移）coid=%s type=%s status=%s，按当前状态驱动",
                leg.client_order_id,
                type(event).__name__,
                leg.status.name,
            )
            return _APPLY_ALREADY
        except KeyError:
            logger.debug(
                "条件单管理器: 重复成交回报 coid=%s trade_id=%s，按当前状态驱动",
                leg.client_order_id,
                getattr(event, "trade_id", "?"),
            )
            return _APPLY_ALREADY
        except ValueError as e:
            # 生产接线：提交腿经桥 realign 重建为桥 strategy_id 后在 Cache 接受事件，
            # 而管理器台账保留调用方原始腿 → rc7 Order.apply 对 strategy_id 不一致抛
            # ValueError。此属「事件已应用到 Cache 对应订单」的同源情形，按当前状态
            # 驱动（与 InvalidStateTrigger / 重复回报同口径），不得当数据不一致丢弃。
            if getattr(event, "strategy_id", None) != leg.strategy_id:
                logger.debug(
                    "条件单管理器: 事件 strategy_id 与台账腿不同（realign 同源）coid=%s type=%s，按当前状态驱动",
                    leg.client_order_id,
                    type(event).__name__,
                )
                return _APPLY_ALREADY
            logger.warning(
                "条件单管理器: 事件数据不一致被忽略 coid=%s type=%s (%s)",
                leg.client_order_id,
                type(event).__name__,
                e,
            )
            return _APPLY_INCONSISTENT
        except RuntimeError as e:
            # rc7 Order.apply 对已应用事件 / strategy_id realign 同源统一抛 RuntimeError
            # （1.231 用 InvalidStateTrigger/ValueError），一律按「已应用」处理并继续
            # 按腿当前状态驱动；生产事件本身已在 Cache 订单上 apply（engine 先 apply
            # 后 publish），此处重复 apply 失败不代表数据不一致。
            logger.debug(
                "条件单管理器: 事件 RuntimeError 视作已应用 coid=%s type=%s (%s)，按当前状态驱动",
                leg.client_order_id,
                type(event).__name__,
                e,
            )
            return _APPLY_ALREADY
        return _APPLY_APPLIED

    def _drive(
        self,
        cond: _ConditionalRecord,
        coid: str,
        leg: Order,
        event: OrderEvent,
    ) -> None:
        """按条件单类型驱动关联动作（在 ``_lock`` 保护下调用）.

        驱动判据基于腿订单**当前** ``OrderStatus``（NT 订单 FSM 权威源）与事件
        类型，不依赖事件是否由本管理器成功应用：生产接线中事件已被
        ExecutionEngine 先 apply 后 publish（``execution/engine.pyx`` 实测），
        本管理器 apply 抛 ``InvalidStateTrigger`` / 重复回报（``_APPLY_ALREADY``）
        时仍按当前状态驱动；重复驱动由 ``_cancel_leg`` 三重闸 + 桥级 per-coid
        撤单去重保证 at-most-once。

        驱动规则与 NT 原生行为核实结论（模块 docstring 结论 4）保持一致的影子：
        - OCO：任何 OrderFilled（含部分成交）或腿终态 → 撤兄弟腿；
        - BRACKET：entry 未成交即终态 → 撤 TP/SL 子腿；TP/SL 任一终态 → 撤另一腿；
          entry 成交仅投影（TP/SL 激活由 NT OrderManager 原生完成）；
        - SIMPLE：仅投影（成交即完成，D1）。
        """
        if cond.kind == _KIND_OCO:
            sibling = cond.siblings.get(coid)
            if sibling is not None and (isinstance(event, OrderFilled) or leg.is_closed):
                self._cancel_leg(cond, sibling)
        elif cond.kind == _KIND_BRACKET:
            role = cond.roles[coid]
            if role == _ROLE_BRACKET_ENTRY:
                # entry 成交仅投影（TP/SL 激活由 NT OrderManager 原生提交，见模块
                # docstring 结论 4）；entry 未成交即终态 → 撤 TP/SL 子腿（NT 原生
                # OTO 关单撤子单语义）。entry 未终态则无动作。
                # O7（2026-09-29）：entry **部分成交**后终态（``filled_qty>0``，
                # 如 PARTIALLY_FILLED→CANCELED）**不撤子腿**——桥已按 filled
                # 缩量激活提交（对齐 NT 原生 ``manager.pyx`` OTO 分支 filled>0
                # 缩量语义）；连带撤会把刚挂上的退出保护撤掉，持仓裸奔。
                if _entry_terminal_without_fill(leg):
                    for child_coid in cond.children.get(coid, []):
                        self._cancel_leg(cond, child_coid)
                return
            sibling = cond.siblings.get(coid)
            if sibling is not None and leg.is_closed:
                self._cancel_leg(cond, sibling)

    def replace_leg(self, coid: str, order: Order) -> bool:
        """把登记腿替换为桥 realign 后的真实提交对象（rc7 事件 strategy_id 对齐）.

        rc7 Order.apply 校验事件 strategy_id 与订单一致；桥提交前会把腿重建为桥
        strategy_id。此处回写台账使后续 OrderEvent 可直接 apply 到真实订单对象，
        状态投影/终态驱动不再依赖「事件已应用」降级分支。
        """
        with self._lock:
            cond_id = self._coid_to_cond.get(coid)
            if cond_id is None:
                return False
            cond = self._conds.get(cond_id)
            if cond is None or coid not in cond.legs:
                return False
            cond.legs[coid] = order
            return True

    def _cancel_leg(self, cond: _ConditionalRecord, coid: str) -> ClientOrderId | None:
        """对单腿发 ``CancelOrder``（在 ``_lock`` 保护下调用），返回发出的 coid 或 None.

        三重防双撤闸：
        1. 腿已终态（``Order.is_closed``，FILLED / CANCELED / REJECTED / EXPIRED /
           DENIED）→ 不撤（旧 ``cancel_oco`` 等语义的「已终态无动作」）；
        2. 腿已 ``PENDING_CANCEL`` → 撤单已在途，不重复发——这是与 NT 原生互撤
           （OrderManager 在成交回报时已原生撤兄弟腿）并存时的**关键闸**：live
           腿的首个撤单命令由 ``Strategy._create_cancel_order`` 在发出前把
           ``OrderPendingCancel`` **同步应用**到订单（wheel 实测，
           ``trading/strategy.pyx``），此后任何驱动（本管理器 / 桥 / NT 原生
           OrderManager）的重复撤单都会因 PENDING_CANCEL 状态被拦截，不会重复
           到达柜台。注意：emulator 侧的 ``is_order_pending_cancel_local`` 幂等
           闸（``cache.pyx``）**只保护本地仿真腿，不保护 live 腿**——live 腿的
           防双撤由本闸（PENDING_CANCEL FSM 状态）承担，并叠加第 3 重与桥级
           per-coid 撤单去重（``NTConditionalBridgeActor._cancel_sent_coids``）
           兜底；
        3. 本管理器已对该腿发过撤单（``cancel_sent`` 集合，at-most-once 机械闸）→
           不重复发。
        """
        leg = cond.legs.get(coid)
        if leg is None:
            return None
        if leg.is_closed or leg.is_pending_cancel or coid in cond.cancel_sent:
            return None
        if self._cancel_order_cb is not None:
            cancel_cb = self._cancel_order_cb
            cancel_cb(leg)
            cond.cancel_sent.add(coid)
            logger.info("条件单 %s: 已回调 cancel_order 撤腿 %s", cond.cond_id, coid)
            return leg.client_order_id
        if self._send_command is None:
            raise RuntimeError("NTConditionalManager: 未注入 send_command，无法发送 CancelOrder")
        command = _build_command(
            CancelOrder,
            trader_id=leg.trader_id,
            strategy_id=leg.strategy_id,
            instrument_id=leg.instrument_id,
            client_order_id=leg.client_order_id,
            venue_order_id=leg.venue_order_id,
            command_id=UUID4(),
            ts_init=time.time_ns(),
        )
        cond.cancel_sent.add(coid)
        self._send_command(command)
        logger.info("条件单 %s: 已发 CancelOrder 撤腿 %s", cond.cond_id, coid)
        return leg.client_order_id

    def _project(self, cond: _ConditionalRecord) -> str:
        """拼接状态投影字符串（纯投影，无状态转换逻辑，见 ``states``）."""
        parts = [f"{cond.roles[coid]}={cond.legs[coid].status.name}" for coid in cond.legs]
        return f"{cond.kind} " + ",".join(parts)
