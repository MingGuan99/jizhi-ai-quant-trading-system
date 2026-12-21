"""xtquant 算法执行 NT 路径接线桥（B1-xtquant 独立工程 Phase 2，SPEC §4.2）.

定位
----
把 Phase 1 的通道无关算法本体 :class:`algo_nt.AShareExecAlgo` 接进 xtquant 通道：
IPC ``cmd_algo_start`` 按通道分流后，xtquant 侧算法单经本桥创建 NT 母单
（``exec_algorithm_id=ASHARE_EXEC``），切片子单由算法本体经 NT OMS 原语下发，
进度回投投影到既有 IPC 进度契约（EVT_ALGO_UPDATE + AlgoOrderRepo 持久化，
与旧 :class:`algo_executor.AlgoExecutor` 的 ``_emit`` 同款）。华鑫旧 AlgoExecutor
路径冻结不动，两套并存：华鑫 = 旧自研、xtquant = 新 NT。

各接线点实现与选型（对照 SPEC §4.2 接线设计表）
------------------------------------------------
- **母单入口分流**：在 ``ipc_dispatcher.py`` 算法命令段按 venue 路由 —— 当前激活
  通道为 xtquant（``venue_router.current_channel() == "xtquant_miniqmt"``）且开关
  放行时走本桥 ``start``；华鑫/其余通道走旧 AlgoExecutor 原路径（不改）。
- **quote_fn（取价选型）**：复用引擎内行情获取路径
  ``market_data_view.MarketDataView.get_rich_quote``（run_hft_engine 装配的
  ``build_algo_quote_fn``）—— 与条件单 / 风控 RiskPipeline 的 Price /
  LimitBoard / MarketSlippage guard 同源取价（各通道经 ``rich_quote_provider``
  提供，xtquant 侧即 ``xttrader_risk._provide_rich_quote`` 的 xtdata 快照，
  含 last_price / upper_limit / lower_limit）。算法价格保护与涨跌停跳片
  用的与下单风控是同一份行情口径，杜绝双源漂移。
- **lot_size_fn（XT-09 整手口径）**：本模块 ``xt_a_share_lot_size`` —— 对照
  ``adapters/xtquant/xttrader_converter.validate_a_share_buy_lot``（XT-09 唯一
  权威实现）同款规则：沪市科创板股票（688）与存托凭证（689）整手 200、其余
  沪/深主板 100、其他场地默认 100（柜台兜底）；入口校验（``_build_order``）
  同款：SELL 零股合法不校验、688/689 买入 ≥200 份后可 1 份递增、其余买入须
  100 整数倍。刻意不反向 import 条件单域
  （``nt_conditional_factory._validate_a_share_buy_lot``），只做同口径实现。
- **inflight_fn（在途节流）**：``build_inflight_fn(cache)`` 统计 NT Cache 中
  ``exec_algorithm_id=ASHARE_EXEC`` 且 ``is_spawned``（子单，排除母单簿记）且
  ``is_open``（未到终态）的 (标的, 方向) 订单数 —— 与 xtquant 客户端 SelfTrade
  guard 的 ``_build_self_trade_context`` 同源（都枚举 NT Cache 活跃订单，
  ``cache.orders_for_exec_algorithm`` 索引），单实例多路复用下跨算法单共享
  计数。**与 NT RiskEngine 双 Throttler 的分工**：inflight_fn 是业务级切片
  节流（C2-R 语义：未决子单数 ≥ max_inflight 时算法推迟下一片，防自己把
  自成交在途计数顶穿）；RiskEngine 的 ``_order_submit_throttler`` +
  ``_order_modify_throttler``（risk/engine.pyx:145/163，配置
  ``max_order_submit_rate`` / ``max_modify_submit_rate``）是系统级下单频率
  兜底 —— 子单经 ``ExecAlgorithm.submit_order`` → RiskEngine 必然过双
  Throttler，与普通单完全一致，双层互不替代。
- **SelfTrade（接线点与判定理由）**：接线点在**母单提交前**（本桥
  ``_check_self_trade``，``start`` 内校验后、``submit_algo_primary`` 前）。
  判定理由：母单带 ``exec_algorithm_id`` 经 ``Strategy.submit_order`` →
  ``send_algo_command`` **直送算法 ``on_order``，绕过 RiskEngine 与柜台
  执行客户端**（trading/strategy.pyx:894-895 wheel 实测），客户端侧
  RiskPipeline 的 SelfTrade guard 对母单**不生效** —— 必须由本桥补上，否则
  同账户同标的反向挂单与算法母单的价交叉/在途计数防护对母单敞口整体缺失；
  子单经 ``ExecAlgorithm.submit_order`` → RiskEngine → ExecutionEngine →
  ``XtQuantLiveExecClient._submit_order`` → ``submit_order_impl`` 的
  ``_pre_trade_risk_check``（xttrader_submit.py:408，RiskPipeline 含
  validate_self_trade，risk_pipeline.py:1496）—— 子单与普通单同管线，
  **不再重复接线**（无双计）。实现同源：母单校验用与子单 guard 同一
  ``_build_self_trade_context`` 上下文（含 pending/cross/opposite 三口径），
  ``validate_self_trade``（adapters/common/order_validators.py:425，与普通单
  风险管线同源）。母单为 MARKET 单无价，``order_price=None`` 跳过价交叉判定
  （与普通市价单同口径），计数闸保留。exec_client 未接线（dry-run / fake
  部署）时退化为不校验 —— 母单本身不触柜台，真实下单闸由子单 Gate 0 兜底
  （与旧 AlgoExecutor「未接线退化为不校验」口径一致）。
- **开关（对齐 P0-004 教训，Phase 3 已翻转）**：``ALGO_NT_ENABLED`` 现为
  **True**（2026-08-22 Phase 3 验收翻转 —— 接线已完成：母单入口分流、回调注入
  （quote/lot/inflight）、SelfTrade 接线、算法注册、dry-run 证据链全部实证，
  见本模块各接线点条）。禁用闸 ``ALGO_NT_DISABLED_REASON`` 保留在创建入口最前，
  作为**灰度回退 kill switch**（对齐条件单 ``_CONDITIONAL_ORDERS_ENABLED``
  Phase 6 先例）：影子对照偏离 / 故障回退时运维把 ``ALGO_NT_ENABLED`` 改回
  False（经发布回滚）即全量恢复硬禁用，dispatcher 返回明确中文原因 + audit
  留痕，防「以为在跑切片、实则零执行」；撤销 / 查询不受影响。
- **影子模式**：环境变量 ``MT_ALGO_SHADOW`` 严格 ``== "1"`` 开启（对齐
  ``nt_conditional_bridge`` 的 ``env_truthy_strict_one`` 用法）——
  ``XtQuantExecAlgo.submit_order`` 拦截子单只打 WARNING 日志不发出，算法簿记
  （spawn / 母单减量 / submitted_qty / 进度回投）照常运行，影子观测与实际
  流程同构；真实下单闸仍由 dry-run 层兜底（见下）。日志检索关键词
  ``[算法影子模式]``。

dry-run 继承证据链（逐层实证，2026-08-22 对 .venv 1.231 wheel 源码核实）
-----------------------------------------------------------------------
子单只经 NT ``Strategy``/``ExecAlgorithm`` 下单原语出单，无任何绕过：

1. 算法子单：``AShareExecAlgo._submit_slice`` → ``ExecAlgorithm.submit_order``
   （execution/algorithm.pyx:1137）→ ``_send_risk_command`` →
   msgbus ``RiskEngine.execute``；
2. RiskEngine 预处理（双 Throttler 等）→ ExecutionEngine 按 venue 路由 →
   ``XtQuantLiveExecClient._submit_order`` → ``submit_order_impl``
   （adapters/xtquant/xttrader_submit.py）→ **Gate 0**
   （xttrader_submit.py:296：``xtquant_live_trading_verdict`` 严格校验
   ``XTQUANT_ALLOW_LIVE_TRADING == "1"`` + 账号级模拟白名单，拒绝时
   ``generate_order_rejected`` + 审计留痕、**不触柜台**）—— 与普通单、
   条件单完全一致的拦截层（条件单 Phase 6 同款证据链，见
   nt_conditional_bridge 模块 docstring 结论 6）。
3. 母单：MARKET 单带 ``exec_algorithm_id`` 直送算法，**不进柜台**（不消耗
   通道下单能力，也不越过任何柜台闸）；撤单（stop 路径）经
   ``ExecAlgorithm.cancel_order`` → ExecutionEngine → xtquant 撤单门控
   （xttrader_orders.XT-CANCEL-01 dry-run 闸）。
4. 装配层遵守「dry-run 不下真单」：MT_LIVE_TRADING_ALLOW 未设置时
   XTQUANT_ALLOW_LIVE_TRADING 未设置 → Gate 0 恒拒；本模块不读任何
   allow_live 类环境变量来放行。

ExecAlgorithm 陷阱清单逐条对照结论（wheel 实证出处）
-----------------------------------------------------
1. **算法注册时序**：``add_exec_algorithm`` 在 trader 已启动时只记 error 并
   return（trading/trader.py:460）—— 装配层在 ``node.build()`` 后、
   trader start（``node.run_async`` 内部）前调用 ``wire_nt_exec_algo``，
   满足时序；TraderId 用现有 "HFT-NODE-001"（含 '-'）。
2. **FSM RUNNING 才 execute**：算法 ``execute()`` 对 FSM != RUNNING 的命令
   **静默丢弃**（execution/algorithm.pyx:300 区域）—— 母单由 BridgeActor
   **运行时**提交（IPC cmd_algo_start 必然在引擎运行期到达），无
   ``on_start`` 提交被丢的竞态。
3. **母单路由键**：``Strategy.submit_order`` 不接受 ``exec_algorithm_id``
   kwarg，路由键经 ``order_factory.market(..., exec_algorithm_id=,
   exec_algorithm_params=)`` 注入（common/factories.pyx:244 实测）——
   ``StrategyBridgeActor.submit_algo_primary`` 按此实现；提交后
   strategy.pyx 走 ``send_algo_command`` 直送算法 ``on_order``。
4. **母单量禁止减到 0**：``spawn_limit`` 的 ``_reduce_primary_order`` 生成
   ``OrderUpdated``，其构造 ``Condition.positive(quantity)``
   （model/events/order.pyx OrderUpdated.__init__）—— 母单余额减到 0 抛
   ValueError。算法本体末片用 ``reduce_primary=False``（algo_nt.py 已按
   此实现），母单以残量留在缓存作算法簿记。
5. **成交路由无双计**：子单由 ``spawn_limit`` 自动携带
   ``exec_algorithm_id=self.id`` + ``exec_spawn_id=母单 coid``
   （execution/algorithm.pyx spawn_limit 实测），其 OrderFilled 事件经
   ``_handle_event`` 按 ``order.exec_algorithm_id == self.id`` 过滤自动路由回
   算法 ``on_order_filled`` —— 本桥与 exec_client 侧**不重复注入** fill
   （无双计；旧 AlgoExecutor.on_fill 的 coid 反查机制不适用于 NT 路径）。
6. **complete_sequence 自带**：基类 ExecAlgorithm 无 ``complete_sequence``
   （algorithm.pyx 方法表实测，TWAP 示例类才有）—— 由 AShareExecAlgo 自带
   （clock.cancel_timer），本桥不补。
"""

from __future__ import annotations

import logging
import math
import threading
from typing import Any, Callable

from nautilus_trader.model import ClientId, PositionId

from .algo_nt import ALGO_ID, AShareExecAlgo
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.num_utils import coerce_int_quantity
from my_trader_pkg.env_utils import env_truthy_strict_one

logger = logging.getLogger(__name__)

# 算法创建开关（B1-xtquant Phase 3, 2026-08-22 已翻转为 True —— 接线验收完成，
# 见模块 docstring 各接线点与 dry-run 证据链；Phase 2 期默认 False 的硬禁用闸
# 保留为灰度回退 kill switch：影子对照偏离 / 故障回退时改回 False 即全量恢复
# 硬禁用，对齐 P0-004 教训与条件单 _CONDITIONAL_ORDERS_ENABLED Phase 6 先例）。
ALGO_NT_ENABLED = True

ALGO_NT_DISABLED_REASON = (
    "xtquant 通道算法执行 NT 路径当前已禁用：运维已将算法创建开关回退"
    "（ALGO_NT_ENABLED=False），通常用于 xtquant 算法 NT 迁移影子对照偏离或"
    "故障回退场景。请勿用算法单做风险保护；确认修复后由运维重新放行（发布回滚）。"
)

# 影子模式环境变量名（严格 "1" 开启，与 MT_CONDITIONAL_SHADOW 同款严格语义）
SHADOW_ENV = "MT_ALGO_SHADOW"

# 影子模式日志前缀（运维检索关键词，见模块 docstring）
_SHADOW_LOG_PREFIX = "[算法影子模式]"

# 算法 NT 路径的目标通道 id（venue_router.current_channel() 返回值）
XTQUANT_CHANNEL_ID = "xtquant_miniqmt"

_ALGO_TYPES = frozenset({"TWAP", "VWAP", "ICEBERG", "POV"})

# 算法 progress_cb 允许写入 record 的增量键（其余键忽略，防污染进度契约）
_PROGRESS_KEYS = frozenset({"status", "submitted_qty", "filled_qty", "child_count", "error"})

# 进度 record（IPC 契约字段，镜像 AlgoOrder.to_dict）→ exec_algorithm_params 键
# （algo_nt._PARAM_KEYS 权威定义）。两套键名是既有契约：IPC 面用 "type"/"id"，
# 算法母单参数用 "algo_type"/"algo_id" —— 母单提交时按本表投影，防键名漂移。
_RECORD_PARAM_MAP: dict[str, str] = {
    "algo_type": "type",
    "symbol": "symbol",
    "side": "side",
    "total_qty": "total_qty",
    "slices": "slices",
    "duration_sec": "duration_sec",
    "display_qty": "display_qty",
    "price_limit": "price_limit",
    "algo_id": "id",
    "notes": "notes",
}


def xt_a_share_lot_size(symbol: str) -> int:
    """XT-09 整手口径的标的整手数（主板 100 / 沪市科创 688+689 → 200）.

    口径对照权威源 ``adapters/xtquant/xttrader_converter.validate_a_share_buy_lot``：
    沪市科创板股票与存托凭证单笔 ≥200 份后可 1 份递增 —— 切片按 200 取整是
    合法子集。不得改走 ``_code_table_lot_size``（可转债 10 会切出 330）。
    """
    from my_trader_pkg.adapters.common.a_share_market_rules import is_sse_star_instrument

    s = str(symbol or "").strip().upper()
    if is_sse_star_instrument(s):
        return 200
    return 100


def build_inflight_fn(cache: Any) -> Callable[[str, str], int]:
    """构造 ``inflight_fn`` —— NT Cache 中 ASHARE_EXEC 未了结子单数（xtquant 在途口径）.

    按 (标的, 方向) 统计 ``exec_algorithm_id=ASHARE_EXEC`` 且 ``is_spawned``
    （子单，排除母单簿记）且 ``is_open``（未到终态）的订单数。与 xtquant 客户端
    SelfTrade guard 的 ``_build_self_trade_context`` 同源（都经 NT Cache 的
    活跃订单枚举/索引）；单实例多路复用下跨算法单共享计数，是 C2-R 业务级
    节流的读数源。系统级下单频率由 NT RiskEngine 双 Throttler 兜底
    （分工见模块 docstring）。查询异常 / cache 未接线退化返回 0（不节流），
    与旧 AlgoExecutor「未接线退化为不节流」口径一致。
    """
    from nautilus_trader.model import OrderSide
    from nautilus_trader.model import InstrumentId

    def _count(symbol: str, side: str) -> int:
        if cache is None:
            return 0
        try:
            iid = InstrumentId.from_str(str(symbol))
            _side = (
                OrderSide.BUY if str(side).upper().rsplit(".", 1)[-1] == "BUY" else OrderSide.SELL
            )
            orders = cache.orders_for_exec_algorithm(ALGO_ID, instrument_id=iid, side=_side)
        except Exception:
            return 0
        return sum(
            1
            for o in orders
            if bool(getattr(o, "is_spawned", False)) and bool(getattr(o, "is_open", False))
        )

    return _count


class XtQuantExecAlgo(AShareExecAlgo):
    """xtquant 通道算法实例 —— AShareExecAlgo + 影子模式子单拦截（MT_ALGO_SHADOW）.

    算法本体（切片/定价/整手/涨跌停跳片/暂停恢复/在途节流/进度回投）全部复用
    :class:`AShareExecAlgo` 不重写；本类只叠加影子模式闸：开启时子单只打
    WARNING 日志不发出，算法簿记（spawn / 母单减量 / submitted_qty / 进度回投）
    照常运行，影子观测与实际流程同构。真实下单闸仍由 xttrader_submit Gate 0
    兜底（dry-run 铁律，见模块 docstring 证据链）。

    Parameters
    ----------
    shadow : bool, optional
        影子模式开关；None 时读环境变量 ``MT_ALGO_SHADOW``（严格 ``"1"`` 开启，
        与 nt_conditional_bridge 的 env_truthy_strict_one 同款用法）。
    """

    def __init__(self, *args: Any, shadow: bool | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._shadow = shadow if shadow is not None else env_truthy_strict_one(SHADOW_ENV)

    @property
    def shadow(self) -> bool:
        """影子模式是否开启（只读，构造期固定）."""
        return self._shadow

    def submit_order(
        self,
        order: Any,
        position_id: PositionId | None = None,
        client_id: ClientId | None = None,
    ) -> None:
        """影子模式拦截点：只记账（簿记在 _submit_slice 内照跑）不发出.

        ``position_id`` / ``client_id`` 为 rc7 ``ExecutionAlgorithm.submit_order``
        可选参数（算法子单重投/定向路径用）；本类只做影子闸，原样透传给父类，
        不改变任何提交语义。
        """
        if self._shadow:
            # NT LoggerAdapter.warning 只收单条消息参数 —— 先格式化再单参传入
            message = (
                f"{_SHADOW_LOG_PREFIX} 不实际提交子单: "
                f"coid={getattr(order, 'client_order_id', '?')} "
                f"side={getattr(getattr(order, 'side', None), 'name', '?')} "
                f"qty={getattr(order, 'quantity', '?')} "
                f"inst={getattr(order, 'instrument_id', '?')}"
            )
            self.log.warning(message)
            return
        if position_id is None and client_id is None:
            # rc7 默认路径：保持原有的单参调用形态（不改变既有提交语义）
            super().submit_order(order)
        else:
            # rc7 新增可选参数（定向/重投路径）原样透传
            super().submit_order(order, position_id, client_id)


class XtQuantAlgoBridge:
    """xtquant 算法 NT 路径控制桥 —— 投影 IPC cmd_algo_* 契约到 AShareExecAlgo.

    对外接口对齐旧 :class:`algo_executor.AlgoExecutor` 控制面
    （start / control / list_orders / get_order），供 CommandDispatcher 按
    通道分流调用（华鑫仍走旧 AlgoExecutor，本桥仅服务 xtquant 通道 NT 路径）。

    Parameters
    ----------
    bridge_actor : StrategyBridgeActor, optional
        母单提交代理（``submit_algo_primary``，装配期注入）.
    algo : XtQuantExecAlgo, optional
        已按本通道语义包装的算法实例（progress_cb 由装配层绑定到本桥
        ``_on_progress``）.
    exec_client : XtQuantLiveExecClient, optional
        xtquant 执行客户端 —— 提供 SelfTrade 上下文（``_build_self_trade_context``，
        与普通单风险管线同源）；未接线（dry-run）时跳过母单 SelfTrade 校验.
    publish_cb : callable, optional
        ``EventBridge.publish_algo_update`` —— EVT_ALGO_UPDATE 推送
        （旧 AlgoExecutor._emit 同款契约）.
    """

    def __init__(
        self,
        *,
        bridge_actor: Any = None,
        algo: XtQuantExecAlgo | None = None,
        exec_client: Any = None,
        publish_cb: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._bridge_actor = bridge_actor
        self._algo = algo
        self._exec_client = exec_client
        self._publish_cb = publish_cb
        self._cache_ref: Any = None
        self._lot_size_fn: Callable[[str], int] | None = None
        # algo_id → 进度 record（IPC 进度契约字段，镜像 AlgoOrder.to_dict）
        self._records: dict[str, dict[str, Any]] = {}
        # algo_id → 母单 ClientOrderId 字符串（control 反查算法状态）
        self._algo_id_to_coid: dict[str, str] = {}
        # progress_cb 由 NT 计时器/成交事件线程回调，与 IPC 线程并发读写
        # record —— threading.Lock 保护（旧 AlgoExecutor._state_lock 同款理由）.
        self._lock = threading.Lock()
        # A-4 同型 (2026-09-15): 进度落库失败计数 —— 旧实现仅 debug 级日志，
        # 生产级别下持久化丢失不可见；与 AlgoExecutor.persist_fail_count 对齐。
        self.persist_fail_count = 0

    # ------------------------------------------------------------------
    # 装配面（engine_assembly / run_hft_engine / 测试注入）
    # ------------------------------------------------------------------

    @property
    def algo(self) -> XtQuantExecAlgo | None:
        """当前绑定的算法实例（未接线为 None）."""
        return self._algo

    @property
    def shadow(self) -> bool:
        """影子模式是否开启（透传算法实例）."""
        return bool(getattr(self._algo, "shadow", False))

    @property
    def is_ready(self) -> bool:
        """算法 NT 路径是否具备 Engine/API 可宣称的最小接线。"""

        return self._algo is not None and self._bridge_actor is not None

    def set_bridge_actor(self, bridge_actor: Any) -> None:
        """注入母单提交代理（StrategyBridgeActor）."""
        self._bridge_actor = bridge_actor

    def set_exec_client(self, exec_client: Any) -> None:
        """注入 xtquant 执行客户端（SelfTrade 上下文来源）."""
        self._exec_client = exec_client

    def set_cache_ref(self, cache: Any) -> None:
        """注入 NT Cache 只读面（inflight_fn 已绑定 cache 时此项仅供观测）."""
        self._cache_ref = cache

    def configure(
        self,
        *,
        quote_fn: Callable[[str], dict[str, Any] | None] | None = None,
        lot_size_fn: Callable[[str], int] | None = None,
        inflight_fn: Callable[[str, str], int] | None = None,
        max_inflight: int | None = None,
        exec_client: Any = None,
        cache: Any = None,
    ) -> None:
        """运行期接线（node.build() 后、trader start 前由 run_hft_engine 调用）.

        trader build 期创建算法实例时执行客户端尚未解析，行情/整手/在途计数/
        SelfTrade 上下文等通道能力依赖运行时对象，故经本方法后置注入
        （旧 AlgoExecutor.configure_inflight_throttle / configure_lot_size
        的等价入口，外加 quote/exec_client/cache）。
        """
        if self._algo is not None:
            self._algo.configure(
                quote_fn=quote_fn,
                lot_size_fn=lot_size_fn,
                inflight_fn=inflight_fn,
                max_inflight=max_inflight,
            )
        if lot_size_fn is not None:
            self._lot_size_fn = lot_size_fn
        if exec_client is not None:
            self._exec_client = exec_client
        if cache is not None:
            self._cache_ref = cache

    # ------------------------------------------------------------------
    # IPC 控制面（对齐旧 AlgoExecutor：start / control / list_orders / get_order）
    # ------------------------------------------------------------------

    async def start(self, payload: dict[str, Any]) -> dict[str, Any]:
        """处理 ``cmd_algo_start``（xtquant NT 路径）.

        流程：开关闸 → 入参校验（XT-09 整手口径）→ 母单 SelfTrade 校验
        （与普通单风险管线同源，接线理由见模块 docstring）→ BridgeActor 提交
        NT 母单（exec_algorithm_id=ASHARE_EXEC）→ record 落账 + 进度推送。
        """
        if not ALGO_NT_ENABLED:
            return {"success": False, "error": ALGO_NT_DISABLED_REASON}
        if self._algo is None or self._bridge_actor is None:
            return {"success": False, "error": "算法 NT 路径未接线（algo/bridge_actor 缺失）"}
        try:
            record = self._build_order(payload)
        except ValueError as e:
            return {"success": False, "error": str(e)}
        ok, reason = self._check_self_trade(record["symbol"], record["side"])
        if not ok:
            return {"success": False, "error": reason}
        # R8-G4-K-BUG-01/02：record 必须在母单提交**之前**落账 —— BridgeActor
        # submit_algo_primary 会同步触发 AShareExecAlgo.on_order 首切片，其
        # progress_cb（本桥 _on_progress）在提交调用栈内即到达，若此时
        # _records 尚未登记则首片进度被静默丢弃（小单 submitted_qty 永为 0）。
        # 同 id 防重闸与旧 AlgoExecutor.start 对齐（防 IPC 重试重复建母单）；
        # 提交失败回滚登记，不留幽灵 record。
        with self._lock:
            if record["id"] in self._records:
                return {"success": False, "error": f"algo {record['id']!r} already exists"}
            self._records[record["id"]] = record
        ack = self._submit_primary(record)
        if not ack.get("success"):
            with self._lock:
                self._records.pop(record["id"], None)
            return {"success": False, "error": str(ack.get("error") or "母单提交失败")}
        coid = str(ack.get("client_order_id") or "")
        with self._lock:
            if coid:
                self._algo_id_to_coid[record["id"]] = coid
        self._emit(record)
        logger.info(
            "XtQuantAlgoBridge: 已创建算法单 %s algo=%s coid=%s symbol=%s qty=%s",
            record["type"],
            record["id"],
            coid,
            record["symbol"],
            record["total_qty"],
        )
        return {"success": True, "id": record["id"]}

    async def control(self, action: str, algo_id: str) -> dict[str, Any]:
        """pause / resume / stop —— 投影到 AShareExecAlgo 控制面（旧控制语义对齐）."""
        with self._lock:
            coid_str = self._algo_id_to_coid.get(algo_id)
            rec = self._records.get(algo_id)
        if rec is None:
            return {"success": False, "error": f"algo {algo_id!r} not found"}
        if coid_str is None:
            return {"success": False, "error": f"algo {algo_id!r} 母单 coid 缺失"}
        algo = self._algo
        if algo is None:
            return {"success": False, "error": "算法实例未接线"}
        try:
            from nautilus_trader.model import ClientOrderId

            primary_coid = ClientOrderId(coid_str)
        except Exception as e:
            return {"success": False, "error": f"非法母单 coid: {e}"}

        if action == "pause":
            if rec["status"] != "RUNNING":
                return {
                    "success": False,
                    "error": f"can only pause RUNNING (current: {rec['status']})",
                }
            if not algo.pause(primary_coid):
                return {"success": False, "error": f"algo {algo_id!r} pause 失败（状态机拒绝）"}
            self._update_status(algo_id, "PAUSED")
            return {"success": True, "id": algo_id, "status": "PAUSED"}
        if action == "resume":
            if rec["status"] != "PAUSED":
                return {
                    "success": False,
                    "error": f"can only resume PAUSED (current: {rec['status']})",
                }
            if not algo.resume(primary_coid):
                return {"success": False, "error": f"algo {algo_id!r} resume 失败（状态机拒绝）"}
            self._update_status(algo_id, "RUNNING")
            return {"success": True, "id": algo_id, "status": "RUNNING"}
        if action == "stop":
            if rec["status"] in ("DONE", "STOPPED"):
                return {"success": True, "id": algo_id, "noop": True}
            try:
                algo.stop_algo(primary_coid)
            except Exception as e:
                return {"success": False, "error": f"stop 异常: {e}"}
            self._update_status(algo_id, "STOPPED")
            return {"success": True, "id": algo_id, "status": "STOPPED"}
        return {"success": False, "error": f"invalid action: {action}"}

    def list_orders(self) -> list[dict[str, Any]]:
        """全部算法单进度快照（旧 AlgoExecutor.list_orders 同款契约）."""
        with self._lock:
            return [dict(r) for r in self._records.values()]

    def get_order(self, algo_id: str) -> dict[str, Any] | None:
        """单算法单进度快照（旧 AlgoExecutor.get_order 同款契约）."""
        with self._lock:
            rec = self._records.get(algo_id)
            return dict(rec) if rec is not None else None

    def has_algo(self, algo_id: str) -> bool:
        """该 algo_id 是否由本桥接管（dispatcher 控制命令分流依据）."""
        with self._lock:
            return algo_id in self._records

    # ------------------------------------------------------------------
    # progress_cb 投影（装配层绑定为算法的 progress_cb）
    # ------------------------------------------------------------------

    def _on_progress(self, algo_id: str, updates: dict[str, Any]) -> None:
        """算法进度增量 → 合并 record → 持久化 + IPC 推送.

        由 NT 计时器/成交事件线程回调，与 IPC 线程并发 —— threading.Lock
        保护（理由见 __init__ 注释）；未知 algo_id（簿记迟到）静默丢弃。
        """
        with self._lock:
            rec = self._records.get(algo_id)
            if rec is None:
                return
            for key, value in updates.items():
                if key in _PROGRESS_KEYS:
                    rec[key] = value
            snapshot = dict(rec)
        self._publish(snapshot)

    def _update_status(self, algo_id: str, status: str) -> None:
        """控制命令驱动的状态投影（pause/resume/stop）并推送."""
        with self._lock:
            rec = self._records.get(algo_id)
            if rec is None:
                return
            rec["status"] = status
            snapshot = dict(rec)
        self._publish(snapshot)

    # ------------------------------------------------------------------
    # 内部：构造 / 校验 / 提交 / 发布
    # ------------------------------------------------------------------

    def _build_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        """校验并构造算法单 record（镜像旧 AlgoExecutor._build_order 契约）.

        XT-09 整手口径入口校验（P1H-008 同款防「柜台静默向下取整致算法误判
        DONE 系统性欠成」）：BUY + 沪/深标的时 688/689 须 ≥200 份、其余须 100
        整数倍；SELL 零股合法不校验；其他场地不本地校验（柜台兜底）。
        """
        algo = payload.get("algo") if "algo" in payload else payload
        if not isinstance(algo, dict):
            raise ValueError("payload missing 'algo' dict")
        algo_type = str(algo.get("type", "")).upper()
        if algo_type not in _ALGO_TYPES:
            raise ValueError(f"invalid algo type: {algo_type!r}")
        symbol = str(algo.get("symbol") or "").strip().upper()
        if not symbol:
            raise ValueError("symbol required")
        raw_side = algo.get("side")
        if not raw_side:
            raise ValueError("side is required")
        side = str(raw_side).upper()
        if side not in ("BUY", "SELL"):
            raise ValueError(f"invalid side: {side!r}")
        # Q4-4（第四批独立审计 2026-09-29）：数量输入收严统一走
        # ``common.num_utils.coerce_int_quantity`` —— 旧裸 ``int()`` 把
        # ``total_qty=200.5`` 静默截断为 200、``display_qty=True`` 变 100、
        # ``display_qty=0/50/99`` 被 ``max(100, ...)`` 静默抬到 100；extras/REST
        # （D9/QC-C4）与便捷链（D6）同口径已 fail-closed，本 IPC 入口是漏网点
        # （J57-10「裸 int() 静默截断 = 资金路径活雷」同型）。
        # 上界沿用既有语义：显式越界（<100）显式拒，不再静默抬高。
        total_qty, _total_err = coerce_int_quantity(algo.get("total_qty"), name="total_qty")
        if total_qty is None:
            raise ValueError(f"total_qty 非法: {_total_err}")
        try:
            slices = max(2, int(algo.get("slices") or 10))
            duration_sec = max(60, int(algo.get("duration_sec") or 1800))
            # D2（申报数量契约差集审计 2026-09-28）：display 缺省值按标的整手口径
            # 取（科创 688/689 → 200，其余 100）—— 旧缺省恒 100 会让默认参数的
            # 科创 ICEBERG/POV 母单被 display 校验整单错拒。
            _display_default = max(100, xt_a_share_lot_size(symbol))
            _raw_display = algo.get("display_qty")
            display_qty, _disp_err = coerce_int_quantity(
                _display_default if _raw_display is None else _raw_display,
                name="display_qty",
            )
            if display_qty is None:
                raise ValueError(_disp_err or "display_qty 非法")
            if display_qty < 100:
                # D9（2026-09-28）同口径：越界显式拒，不做 ``max(100, ...)`` 静默钳位。
                raise ValueError(f"display_qty 低于下限 100: {_raw_display!r}")
        except (TypeError, ValueError) as e:
            raise ValueError(f"algo 参数非法: {e}") from e
        self._validate_a_share_lot(symbol, side, total_qty, display_qty, algo_type)
        price_limit_raw = algo.get("price_limit")
        try:
            price_limit = float(price_limit_raw) if price_limit_raw is not None else None
        except (TypeError, ValueError) as e:
            raise ValueError(f"price_limit 非法: {e}") from e
        # G6-4 (执行域审计 2026-09-15): 桥层兜底校验（与 apply_preset 单源口径
        # 一致）—— NaN/负/inf 价格放行至算法 = 整单静默零执行。
        if price_limit is not None and (not math.isfinite(price_limit) or price_limit <= 0):
            raise ValueError(f"price_limit 必须为正有限数值: {price_limit_raw!r}")
        algo_id = str(algo.get("id") or f"{algo_type}-{uuid_hex()[:10]}")
        now_ms = int(clock.wall_sec() * 1000)
        return {
            "id": algo_id,
            "type": algo_type,
            "symbol": symbol,
            "side": side,
            "total_qty": total_qty,
            "filled_qty": 0,
            "submitted_qty": 0,
            "child_count": 0,
            "slices": slices,
            "duration_sec": duration_sec,
            "display_qty": display_qty,
            "price_limit": price_limit,
            "status": "RUNNING",
            "started_at": now_ms,
            "ends_at": now_ms + duration_sec * 1000,
            "notes": str(algo.get("notes") or "")[:200],
            "error": None,
        }

    def _validate_a_share_lot(
        self, symbol: str, side: str, total_qty: int, display_qty: int, algo_type: str = "TWAP"
    ) -> None:
        """XT-09 整手口径入口校验（同口径实现，见模块 docstring lot_size_fn 条）.

        D2（申报数量契约差集审计 2026-09-28）：``display_qty`` 只对**消费它**
        的算法（ICEBERG/POV —— 子单量=display）校验申报口径；TWAP/VWAP 的
        切片由 total/slices/weights 推导、根本不读 display（algo_nt._slice_qty），
        对不消费该字段的算法强加校验会把默认 display=100 的科创 TWAP 整单
        错拒。母单（total_qty）是产品目标而非交易所申报，单笔申报上限作用
        于子单：ICEBERG/POV 的 display 即子单量，超限在此拒（T15）。
        """
        if side != "BUY":
            return
        from my_trader_pkg.adapters.xtquant.xttrader_converter import (
            validate_a_share_buy_lot,
            validate_a_share_submit_cap,
        )

        sym = str(symbol or "").strip().upper()
        if not sym.endswith((".SH", ".SZ", ".XSHG", ".XSHE", ".SS")):
            return
        ok, reason = validate_a_share_buy_lot(sym, total_qty)
        if not ok:
            raise ValueError(reason)
        if algo_type not in ("ICEBERG", "POV"):
            return
        ok_disp, reason_disp = validate_a_share_buy_lot(sym, display_qty)
        if not ok_disp:
            raise ValueError(f"display_qty {reason_disp}")
        cap_ok, cap_reason = validate_a_share_submit_cap(sym, display_qty, "limit")
        if not cap_ok:
            raise ValueError(f"display_qty {cap_reason}")

    def _check_self_trade(self, symbol: str, side: str) -> tuple[bool, str]:
        """母单提交前 SelfTrade 校验（接线点与判定理由见模块 docstring SelfTrade 条）.

        与普通单风险管线同源：经 xtquant 客户端 ``_build_self_trade_context``
        构建同款上下文（pending / cross / opposite 三口径，读 NT Cache 活跃
        订单），喂 ``validate_self_trade``。母单为 MARKET 单无价，
        ``order_price=None`` 跳过价交叉判定（与普通市价单同口径）。exec_client
        未接线时退化为不校验（dry-run；母单不触柜台，子单 Gate 0 兜底）。
        """
        ec = self._exec_client
        if ec is None:
            logger.warning(
                "XtQuantAlgoBridge: exec_client 未接线，跳过母单 SelfTrade 校验（dry-run 口径）"
            )
            return True, ""
        if not hasattr(ec, "_build_self_trade_context"):
            logger.warning(
                "XtQuantAlgoBridge: exec_client 无 _build_self_trade_context，"
                "跳过母单 SelfTrade 校验"
            )
            return True, ""
        build_ctx = ec._build_self_trade_context
        if not callable(build_ctx):
            logger.warning(
                "XtQuantAlgoBridge: exec_client 无 _build_self_trade_context，"
                "跳过母单 SelfTrade 校验"
            )
            return True, ""
        try:
            strategy_id = str(getattr(getattr(self._bridge_actor, "id", None), "value", "") or "")
            ctx = build_ctx(str(symbol), str(side).upper(), strategy_id=strategy_id)
        except Exception as e:
            # 上下文构建失败 fail-closed 拒单（与 RiskPipeline 侧同口径）
            return False, f"自成交上下文构建失败: {e}"
        if not isinstance(ctx, dict):
            return False, "自成交上下文构建失败: 返回非法结构"
        if "error" in ctx:
            return False, f"自成交上下文构建失败: {ctx['error']}"
        try:
            from my_trader_pkg.adapters.common.order_validators import validate_self_trade

            ok, reason = validate_self_trade(
                pending_count=int(ctx.get("pending_count", 0) or 0),
                max_pending=int(ctx.get("max_pending", 3) or 3),
                instrument_id=str(symbol),
                cross_pending_count=int(ctx.get("cross_pending_count", 0) or 0),
                max_cross_pending=int(ctx.get("max_cross_pending", 5) or 5),
                side=str(side).upper(),
                order_price=None,  # 母单 MARKET 无价：跳过价交叉判定（与普通市价单同口径）
                opposite_pending_orders=ctx.get("opposite_pending_orders") or [],
            )
        except Exception as e:
            return False, f"SelfTrade 校验异常: {e}"
        return ok, reason

    def _submit_primary(self, record: dict[str, Any]) -> dict[str, Any]:
        """经 BridgeActor 提交 NT 母单（exec_algorithm_id=ASHARE_EXEC）."""
        submit = getattr(self._bridge_actor, "submit_algo_primary", None)
        if not callable(submit):
            return {"success": False, "error": "BridgeActor 缺少 submit_algo_primary（未接线）"}
        # 投影 IPC record → exec_algorithm_params（algo_nt._PARAM_KEYS 全量键，
        # 含 algo_id —— on_order 逐键校验缺一即拒母单）
        params = {param_key: record[rec_key] for param_key, rec_key in _RECORD_PARAM_MAP.items()}
        try:
            ack = submit(
                symbol=record["symbol"],
                side=record["side"],
                total_qty=int(record["total_qty"]),
                params=params,
                algo_id=record["id"],
            )
        except Exception as e:
            logger.exception("XtQuantAlgoBridge: 母单提交异常 (algo=%s)", record["id"])
            return {"success": False, "error": f"母单提交异常: {e}"}
        if not isinstance(ack, dict):
            return {"success": False, "error": "submit_algo_primary 返回非法 ack"}
        return ack

    def _emit(self, record: dict[str, Any]) -> None:
        with self._lock:
            snapshot = dict(record)
        self._publish(snapshot)

    def _publish(self, snapshot: dict[str, Any]) -> None:
        """进度快照落账：AlgoOrderRepo 持久化 + EVT_ALGO_UPDATE 推送（旧契约同款）."""
        from my_trader_pkg.engine.persistence import AlgoOrderRepo

        try:
            AlgoOrderRepo.upsert(snapshot)
        except Exception as e:
            # A-4 同型 (2026-09-15): 旧实现仅 debug —— 进度落库失败零告警，
            # 重启恢复/审计流水静默停留旧快照。升级 warning + 失败计数。
            with self._lock:
                self.persist_fail_count += 1
                fails = self.persist_fail_count
            logger.warning(
                "XtQuantAlgoBridge: persist failed (algo_id=%s, fail_count=%d): %s",
                snapshot.get("id"),
                fails,
                e,
            )
        if self._publish_cb is None:
            return
        try:
            self._publish_cb(snapshot)
        except Exception as e:
            logger.warning("XtQuantAlgoBridge: publish event failed: %s", e)


__all__ = [
    "ALGO_NT_DISABLED_REASON",
    "ALGO_NT_ENABLED",
    "SHADOW_ENV",
    "XTQUANT_CHANNEL_ID",
    "XtQuantAlgoBridge",
    "XtQuantExecAlgo",
    "build_inflight_fn",
    "xt_a_share_lot_size",
]
