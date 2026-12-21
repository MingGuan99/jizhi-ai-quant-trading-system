"""IPCDispatcher —— IPC命令分发器 (C-06 收敛拆分后)

把 Web 下发的命令路由到真实的策略对象与执行客户端.

C-06 收敛：原 2403 行 God Object 已按领域拆分为 6 个独立 handler：
  - ipc_handlers.order_handler: 订单/算法/回测/改单
  - ipc_handlers.strategy_handler: 策略生命周期管理
  - ipc_handlers.risk_handler: 紧急停止/风控/合规/基础设施健康
  - ipc_handlers.system_handler: 快照/账户/策略市场
  - ipc_handlers.conditional_order_handler: 条件单/简单条件单
  - ipc_handlers.special_handler: FOF/逆回购/IPO/隔夜/盘后/资金

AI 原生平台（下沉同质化功能为 AI 工具）：
  install_handlers() 末尾调用 ai_tools.bootstrap.register_all_tools(self)，
  一次性注册全部 16 个工具模块（89 个工具）。「该注册哪些工具模块」的清单
  由 ai_tools.bootstrap.ALL_TOOL_MODULES 单一事实源定义 —— HFT Engine /
  MCP Server 两进程共用同一份清单，结构上杜绝漂移
  （集成审计收敛，见 docs/AI_NATIVE_INTEGRATION_AUDIT_2026-05-20.md F1）。
  全部通过 ToolRegistry 单例暴露给 LLM / Web UI / MCP / AI Service 进程。

本文件保留：
  - CommandDispatcher 类：薄路由层 + 共享状态 + 审计日志 + 注入接口
  - 所有外部 API 不变（构造函数签名、install_handlers、set_*、register_strategy 等）
  - handler 方法改为单行委托
"""
# 从 ipc_dispatcher.py 抽出（C-06 God Object CommandDispatcher 收敛，第 1 步拆分）

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from my_trader_pkg.risk.fat_finger_guard import FatFingerGuard, get_fat_finger_guard
from my_trader_pkg.ipc import messages
from my_trader_pkg.ipc.engine_server import EngineIPCServer

logger = logging.getLogger(__name__)

# ======================================================================
# 审计日志脱敏（C-01 收敛：统一到 common.audit 权威源）
# ======================================================================


# ---------------------------------------------------------------------------
# Fallback 文案统一辅助（P1-2）
# 保留在此处供 handler 引用，同时 ipc_handlers.base._not_wired_reason
# 也内嵌了同样的逻辑（避免 handler 依赖本文件的模块级常量）。
# ---------------------------------------------------------------------------

_REASON_NEEDS_TRADER = (
    "需要 trader 已登录.请确认：(1) MT_LIVE_TRADING_ALLOW=1；"
    "(2) HUAXIN_TRADER_FRONT / HUAXIN_ACCOUNT / HUAXIN_PASSWORD 完整；"
    "(3) 不在 --fake-quotes 模式.登录链见 trader_login.py"
    "（attempt_connect_login；主链已收敛至 adapters/huaxin/client_lifecycle.py）."
)

_REASON_WEB_SUBMIT_NOT_ENABLED = (
    "Web UI 手动下单未启用.手动下单请通过策略提交（HuaxinExecutionClient."
    "submit_market_order / submit_limit_order）；本通道仅用于 close/reverse/"
    "cancel/modify 等管控类操作."
)

_REASON_STRUCTURAL_FALLBACK = (
    "理论上 dispatcher 启动时已注入此回调；若看到此消息说明 set_execution_callbacks 被"
    "覆写空 dict 或 dispatcher 实例化路径偏离 run_hft_engine 装配"
    "（engine_assembly.wire_execution_callbacks）.请检查 Engine 启动日志."
)


def _not_wired_reason(feature: str, scenario: str) -> str:
    """生成清晰的 not-wired 失败 error 字段."""
    table = {
        "trader": _REASON_NEEDS_TRADER,
        "web_submit": _REASON_WEB_SUBMIT_NOT_ENABLED,
        "structural": _REASON_STRUCTURAL_FALLBACK,
    }
    return f"{feature} 暂不可用：{table.get(scenario, scenario)}"


def _to_jsonable(v: Any) -> Any:
    """把执行回调的返回值转成 JSON 可序列化形式（已是基础类型则原样返回）."""
    if v is None or isinstance(v, (bool, int, float, str, list, dict)):
        return v
    if hasattr(v, "to_dict") and callable(v.to_dict):
        try:
            return v.to_dict()
        except Exception as e:
            logger.debug(f"to_dict failed: {e}")
    return str(v)


def _wrap_callback_result(result: Any) -> dict[str, Any]:
    """把执行回调的返回值归一成 ack dict."""
    if isinstance(result, dict) and "success" in result:
        ack: dict[str, Any] = {}
        for k, v in result.items():
            ack[k] = _to_jsonable(v)
        return ack
    return {"success": True, "result": _to_jsonable(result)}


# ======================================================================
# 算法单通道分流辅助（B1-xtquant Phase 2）
# ======================================================================


def _algo_nt_enabled() -> bool:
    """算法 NT 路径开关（xtquant_algo_bridge.ALGO_NT_ENABLED，Phase 3 已翻转为 True）.

    False 时为灰度回退 kill switch（影子对照偏离 / 故障回退口径，对齐条件单
    _CONDITIONAL_ORDERS_ENABLED Phase 6 先例），回退即全量恢复硬禁用。
    """
    from my_trader_pkg.execution.xtquant_algo_bridge import ALGO_NT_ENABLED

    return bool(ALGO_NT_ENABLED)


def _algo_nt_disabled_reason() -> str:
    """算法 NT 路径灰度回退（kill switch）禁用时的明确中文原因（对齐 P0-004 教训）."""
    from my_trader_pkg.execution.xtquant_algo_bridge import ALGO_NT_DISABLED_REASON

    return ALGO_NT_DISABLED_REASON


def _algo_channel_is_xtquant() -> bool:
    """当前激活通道是否为 xtquant（venue_router 未初始化时 False，走旧路径）.

    延迟 import：venue_router 为引擎侧运行时单例，dispatcher 在 engine_assembly
    装配期早于 router 初始化被构造，模块级 import 会读到未初始化的单例.
    """
    try:
        from my_trader_pkg.execution.venue_router import current_channel
        from my_trader_pkg.execution.xtquant_algo_bridge import XTQUANT_CHANNEL_ID
    except ImportError:
        return False
    return current_channel() == XTQUANT_CHANNEL_ID


# ======================================================================
# CommandDispatcher — 薄路由层
# ======================================================================


class CommandDispatcher:
    """命令分发器 —— 对接真实交易操作.

    外部通过 :meth:`install_handlers` 把自身注册到 ``EngineIPCServer``.
    每个命令的执行路径由 ``strategy_registry`` + ``execution_client`` 注入，
    允许在单测/演示模式下跑不真正下单的 mock.

    C-06 收敛后，具体处理逻辑已委托给 ipc_handlers/ 下的领域处理器，
    本类仅保留：
      - 共享状态（_strategies, _execs, _audit_* 等）
      - 注入接口（set_*, register_*）
      - 审计日志（_audit, close）
      - 路由注册（install_handlers）

    Parameters
    ----------
    ipc_server : EngineIPCServer
        已初始化的 IPC 服务.
    strategy_registry : dict
        策略注册表 ``{strategy_id: Strategy实例}``.
    execution_callbacks : dict, optional
        关键操作回调.
    snapshot_provider : callable, optional
        返回当前完整状态的 zero-arg 函数.
    audit_log_path : Path | None
        审计开关 (D-06/A-18 收敛 2026-05-09): None=禁用审计;
        非 None=启用 (实际值仅做布尔判断, 真路径由
        ``common.audit.get_commands_audit_writer`` 根据 ``web.log_dir`` /
        ``MT_WEB_LOG_DIR`` 决定, 不再依赖本入参的路径分量).
    """

    def __init__(
        self,
        ipc_server: EngineIPCServer,
        *,
        strategy_registry: dict[str, Any] | None = None,
        execution_callbacks: dict[str, Callable[..., Awaitable[Any] | Any]] | None = None,
        snapshot_provider: Callable[[], dict[str, Any]] | None = None,
        audit_log_path: Path | None = None,
        emergency_stop_timeout: float = 1.0,
        algo_executor: Any = None,
        cond_order_manager: Any = None,
    ) -> None:
        self._ipc = ipc_server
        self._strategies = strategy_registry if strategy_registry is not None else {}
        self._execs = execution_callbacks or {}
        self._account_execs: dict[str, dict[str, Callable]] = {}
        self._exec_lock = threading.Lock()
        self._snapshot_provider = snapshot_provider
        # D-06/A-18 收敛 (2026-05-09): _audit_path 仅做开关 (truthy 即启用),
        # 真实路径由 common.audit.get_commands_audit_writer 集中管理.
        # 旧实现 _audit_lock / _audit_file / _audit_futures 全部废弃删除.
        self._audit_path = audit_log_path
        self._audit_writer: Any = None
        self._emergency_stop_timeout = emergency_stop_timeout
        self._algo_executor = algo_executor
        self._xt_algo_bridge: Any = None
        # GAP-08：Engine 维护算法执行能力的唯一事实。
        self._algorithm_submission_ready = False
        self._cond_order_manager = cond_order_manager
        self.conditional_service: Any = None
        self._reverse_repo_manager: Any = None
        self._ipo_manager: Any = None
        self._overnight_manager: Any = None
        self._after_hours_manager: Any = None
        self._account_after_hours: dict[str, Any] = {}
        self._funds_manager: Any = None
        self._fat_finger_guard: FatFingerGuard = get_fat_finger_guard()
        self._daily_loss_guard: Any = None
        self._daily_loss_guards: dict[str, Any] = {}
        self._engine_position_guards: dict[str, Any] = {}
        self._sector_exposure_guard: Any = None
        self._quote_degradation_provider: Any = None
        self._vpn_reconnect_provider: Any = None
        # 审计 INT-9:CTP 交易连接健康 provider(connected/degraded/disconnect_count/断开时长),
        # web 经 cmd_infra_health 拉取(与 quote_degradation 同款延迟解析范式)。
        self._ctp_connection_health_provider: Any = None
        # O-2 (audit 2026-09-17): xtquant 行情通道健康 provider(订阅丢失/全推失败/
        # 连接 hub/重连计数/tick 年龄/depth_mode)。xtquant 无 tier 分级降级语义,
        # 故独立成段而**不**塞进 quote_degradation(免造 tier 假信号)。
        self._xtdata_channel_health_provider: Any = None
        # NT 内核只读快照（cmd_kernel_snapshot）；由 run_hft_engine 在 node.build 后注入。
        self._kernel_snapshot_provider: Callable[[], dict[str, Any] | None] | None = None
        self._investment_restriction_validator: Any = None
        self._fof_manager: Any = None
        self._marketplace_manager: Any = None
        self._restricted_list_manager: Any = None
        # P2-20260527-01 第2部分: EventBridge 注入口, 供 StrategyHandler 在策略
        # start/stop/pause/resume 成功后实时发 EVT_STRATEGY_STATUS 给 Web.
        self._event_bridge: Any = None
        self._loop: asyncio.AbstractEventLoop | None = None
        import atexit

        atexit.register(self.close)

        # ---- C-06: 初始化领域处理器 ----
        self._init_handlers()

    # ------------------------------------------------------------------
    # C-06: Handler 初始化
    # ------------------------------------------------------------------
    def _init_handlers(self) -> None:
        """延迟初始化领域处理器（避免循环导入）."""
        from my_trader_pkg.ipc_handlers.conditional_order_handler import ConditionalOrderHandler
        from my_trader_pkg.ipc_handlers.order_handler import OrderHandler
        from my_trader_pkg.ipc_handlers.risk_handler import RiskHandler
        from my_trader_pkg.ipc_handlers.special_handler import SpecialHandler
        from my_trader_pkg.ipc_handlers.strategy_handler import StrategyHandler
        from my_trader_pkg.ipc_handlers.system_handler import SystemHandler

        self._order_handler = OrderHandler(self)
        self._strategy_handler = StrategyHandler(self)
        self._risk_handler = RiskHandler(self)
        self._system_handler = SystemHandler(self)
        self._cond_order_handler = ConditionalOrderHandler(self)
        self._special_handler = SpecialHandler(self)

    # ------------------------------------------------------------------
    # 事件循环
    # ------------------------------------------------------------------
    def _get_loop(self) -> asyncio.AbstractEventLoop:
        """获取事件循环引用，优先使用缓存的 loop."""
        if self._loop is not None and self._loop.is_running():
            return self._loop
        try:
            loop = asyncio.get_running_loop()
            self._loop = loop
            return loop
        except RuntimeError:
            logger.debug("获取运行循环失败按缓存兜底: loop=%r", self._loop, exc_info=True)
            pass
        if self._loop is not None:
            return self._loop
        raise RuntimeError("No event loop available for emergency stop")

    # ------------------------------------------------------------------
    # 注入接口（由 engine_assembly.wire_execution_callbacks 在 TradingNode
    # 初始化后调用，装配线入口 run_hft_engine.py）
    # ------------------------------------------------------------------
    def set_algo_executor(self, executor: Any) -> None:
        """注入 AlgoExecutor 实例."""
        self._algo_executor = executor

    def set_algorithm_submission_ready(self, ready: bool) -> None:
        """记录旧 AlgoExecutor 的真实子单提交接线状态。"""

        self._algorithm_submission_ready = bool(ready)

    def capability_snapshot(self) -> dict[str, Any]:
        """返回 Engine 唯一算法能力快照，供 REQ_SNAPSHOT/API/UI 同源消费。"""

        bridge = self._xt_algo_bridge
        if bridge is not None:
            enabled = bool(getattr(bridge, "is_ready", False))
            reason = "xtquant_nt_path_ready" if enabled else "xtquant_nt_path_unwired"
            source = "xtquant_nt_bridge"
        elif self._algo_executor is not None:
            enabled = self._algorithm_submission_ready
            reason = "legacy_algo_executor_ready" if enabled else "algo_submit_callback_unwired"
            source = "algo_executor"
        else:
            enabled = False
            reason = "engine_algorithm_executor_missing"
            source = "engine"
        return {
            "schema_version": "capability.v2",
            "capabilities": [
                {
                    "name": "algorithm_execution",
                    "enabled": enabled,
                    "status": "available" if enabled else "unavailable",
                    "reason": reason,
                    "source": source,
                    "supported_algorithms": ["TWAP", "VWAP", "ICEBERG", "POV"],
                }
            ],
        }

    def set_xtquant_algo_bridge(self, bridge: Any) -> None:
        """注入 xtquant 算法 NT 路径桥（B1-xtquant Phase 2，XtQuantAlgoBridge）.

        由 engine_assembly.create_xtquant_algo_bridge 在装配期注入；算法命令
        （cmd_algo_start/pause/resume/stop）按目标通道分流到本桥（xtquant）或
        旧 AlgoExecutor（华鑫/其余通道）.
        """
        self._xt_algo_bridge = bridge

    def set_cond_order_manager(self, manager: Any) -> None:
        """注入 ConditionalOrderManager 实例（薄触发器，仅 Service 私有依赖）."""
        self._cond_order_manager = manager

    def set_conditional_service(self, service: Any) -> None:
        """注入 ConditionalService（创建/撤/改/列表/恢复唯一门面）."""
        self.conditional_service = service

    def set_event_bridge(self, bridge: Any) -> None:
        """注入 EventBridge 实例 (P2-20260527-01 第2部分).

        供 StrategyHandler 在策略 start/stop/pause/resume 成功后调
        ``bridge.publish_strategy_status(...)`` 实时推 EVT_STRATEGY_STATUS,
        让 Web 无需刷新即可更新策略状态.
        """
        self._event_bridge = bridge

    def set_reverse_repo_manager(self, manager: Any) -> None:
        """注入 ReverseRepoManager 实例."""
        self._reverse_repo_manager = manager

    def set_ipo_manager(self, manager: Any) -> None:
        """注入 IPOSubscriptionManager 实例."""
        self._ipo_manager = manager

    def set_overnight_manager(self, manager: Any) -> None:
        """注入 OvernightOrderManager 实例."""
        self._overnight_manager = manager

    def set_after_hours_manager(self, manager: Any) -> None:
        """注入 AfterHoursTradingManager 实例（科创板/创业板盘后固定价格 15:05-15:30）."""
        self._after_hours_manager = manager

    def set_after_hours_manager_for_account(self, account_id: str, manager: Any) -> None:
        """AHT-01 (24h 审计 2026-08-16): 按账户注入盘后 manager (与 _account_execs 同构)."""
        with self._exec_lock:
            self._account_after_hours[account_id] = manager

    def get_after_hours_manager(self, account_id: str | None = None) -> Any:
        """AHT-01: 按账户解析盘后 manager, 语义对齐 ``_get_exec_callback``.

        ``account_id`` 非空且非 "default" → 严格查账户表, 未命中返回 None
        (handler fail-closed 报 execution not wired, 防跨账户错操作);
        None/""/"default" → 全局兜底槽 (第一账户, 兼容旧 client / 单账户)。
        """
        if account_id and account_id != "default":
            return self._account_after_hours.get(account_id)
        return self._after_hours_manager

    def set_funds_manager(self, manager: Any) -> None:
        """注入 FundsTransferManager 实例（出入金 / 银证转账）."""
        self._funds_manager = manager

    def set_daily_loss_guard(self, guard: Any) -> None:
        """注入 DailyLossGuard 实例."""
        self._daily_loss_guard = guard

    def set_daily_loss_guard_for_account(self, account_id: str, guard: Any) -> None:
        """按账户注入 DailyLossGuard 实例.

        审计修复(GLM-5.1 #768, P3 — 定级较源报告下调): 单数 ``_daily_loss_guard``
        仅作 ``risk_handler.on_risk_guards_status`` 在**无 account_id** 时的 fallback
        (一个只读的 Web 状态查询端点,不参与任何下单/拒单风控判定)。原实现每次
        覆写 → 多账户下 fallback 取「最后注入」账户、随装配顺序漂移。改为 first-wins
        (仅首次为空时赋值),使无 account_id 的状态查询稳定返回首账户,与 NEG
        ``_initial_equity`` first-wins 风格一致。注:这不是「风控用错 guard」——
        实际风控按账户走 ``_daily_loss_guards`` 字典,源报告所称 tick_diff_suppressor
        fallback 在本类并不存在(其自持独立 guard)。
        """
        self._daily_loss_guards[account_id] = guard
        if self._daily_loss_guard is None:
            self._daily_loss_guard = guard

    def set_engine_position_guard_for_account(self, account_id: str, guard: Any) -> None:
        """按账户注入 EnginePositionGuard 实例."""
        self._engine_position_guards[account_id] = guard

    def set_sector_exposure_guard(self, guard: Any) -> None:
        """注入 SectorExposureGuard 实例."""
        self._sector_exposure_guard = guard

    def set_investment_restriction_validator(self, validator: Any) -> None:
        """注入 InvestmentRestrictionValidator 实例."""
        self._investment_restriction_validator = validator

    def set_fof_manager(self, manager: Any) -> None:
        """注入 FofManager 实例（FOF/MOM 多策略资金管理）."""
        self._fof_manager = manager

    def set_marketplace_manager(self, manager: Any) -> None:
        """注入 StrategyMarketplace 实例（策略市场管理）."""
        self._marketplace_manager = manager

    def set_restricted_list_manager(self, manager: Any) -> None:
        """注入 RestrictedListManager 实例（限制名单事前拦截）."""
        self._restricted_list_manager = manager

    def set_quote_degradation_provider(self, provider: Any) -> None:
        """注入行情降级状态 provider."""
        self._quote_degradation_provider = provider

    def set_vpn_reconnect_provider(self, provider: Any) -> None:
        """注入 VPN 重连状态 provider."""
        self._vpn_reconnect_provider = provider

    def set_ctp_connection_health_provider(self, provider: Any) -> None:
        """注入 CTP 交易连接健康快照 provider(审计 INT-9,cmd_infra_health 消费)."""
        self._ctp_connection_health_provider = provider

    def set_xtdata_channel_health_provider(self, provider: Any) -> None:
        """注入 xtquant 行情通道健康快照 provider(审计 O-2,cmd_infra_health 消费)."""
        self._xtdata_channel_health_provider = provider

    def set_kernel_snapshot_provider(
        self, provider: Callable[[], dict[str, Any] | None] | None
    ) -> None:
        """注入 NT 内核只读快照 provider（``collect_kernel_snapshot(node)`` 闭包）。"""
        self._kernel_snapshot_provider = provider

    def register_strategy(self, name: str, instance: Any) -> None:
        with self._exec_lock:
            self._strategies[name] = instance

    def set_execution_callbacks(
        self, callbacks: dict[str, Callable[..., Awaitable[Any] | Any]]
    ) -> None:
        with self._exec_lock:
            self._execs = dict(callbacks)

    def update_execution_callbacks(
        self, callbacks: dict[str, Callable[..., Awaitable[Any] | Any]]
    ) -> None:
        """合并注入 execution callbacks（``self._execs.update``），与
        :meth:`set_execution_callbacks` 的整表替换语义相区别。

        使用场景：既有管控回调（close_position / cancel_order 等）已注入后，
        追加注入不依赖 exec client 的回调（如 ``wire_backtest_callbacks`` 的
        backtest_run / backtest_cancel）。用整表 set 会把既有管控回调全部
        覆盖掉（2026-08-07 修复：wire_backtest_callbacks 曾因此 wipe 管控回调，
        单账户部署下 Web 撤单/平仓/反手/改单/全撤一律 fail-closed）。
        """
        with self._exec_lock:
            self._execs.update(callbacks)

    def set_execution_callbacks_for_account(
        self, account_id: str, callbacks: dict[str, Callable[..., Awaitable[Any] | Any]]
    ) -> None:
        with self._exec_lock:
            self._account_execs[account_id] = dict(callbacks)

    def _get_exec_callback(self, cmd_name: str, account_id: str | None = None) -> Callable | None:
        """S-007-followup-fix (2026-05-24, max-recall 评审 P0):
        ``account_id`` 非空且 ≠ "default" 时:
          - 命中 ``_account_execs[account_id]`` 即用其 callback
          - 未命中 (账户名拼错 / 未注册 / 配置漂移) 直接 return None →
            handler 端 fail-closed 返回 "execution not wired",避免静默
            fall back 到全局 ``_execs`` (=第一注入账户) 导致跨账户错操作.
          - 命中但 cmd 缺失 callback (partial wire 损坏) 同样 fail-closed.
        ``account_id`` 为 None / 空串 / "default" 才走全局 ``_execs`` 兜底,
        兼容旧 client 与单账户部署.

        旧行为(回归保护): 未知 account_id 静默 fall back 第一账户,危害 ——
        Web typo / 保留字 / 未注册 ID 三种触发都打第一账户。本 fix 把"未知"
        与"显式 default/未传"两种语义分离,前者 fail-closed,后者保留兜底.
        """
        if account_id and account_id != "default":
            # 非空且非保留字 → 严格按账户表查,未命中 fail-closed
            account_cbs = self._account_execs.get(account_id)
            if account_cbs is None:
                # 账户未注册: fail-closed,避免跨账户串账
                return None
            cb = account_cbs.get(cmd_name)
            if cb is None:
                # 账户存在但 cmd callback 缺失 (partial wire): 同样 fail-closed
                return None
            return cb
        # account_id is None / "" / "default" → 走全局兜底 (兼容旧 client / 单账户)
        return self._execs.get(cmd_name)

    def set_snapshot_provider(self, provider: Callable[[], dict[str, Any]]) -> None:
        self._snapshot_provider = provider

    # ------------------------------------------------------------------
    # 路由注册
    # ------------------------------------------------------------------
    def install_handlers(self) -> None:
        """把所有 cmd_* / req_* 处理器注册到 IPC 服务."""
        self._ipc.register_handler(messages.REQ_SNAPSHOT, self._on_req_snapshot)
        self._ipc.register_handler(messages.CMD_CLOSE_POSITION, self._on_close_position)
        self._ipc.register_handler(messages.CMD_REVERSE_POSITION, self._on_reverse_position)
        self._ipc.register_handler(messages.CMD_CANCEL_ORDER, self._on_cancel_order)
        self._ipc.register_handler(messages.CMD_STRATEGY_START, self._on_strategy_start)
        self._ipc.register_handler(messages.CMD_STRATEGY_STOP, self._on_strategy_stop)
        self._ipc.register_handler(messages.CMD_STRATEGY_PAUSE, self._on_strategy_pause)
        self._ipc.register_handler(messages.CMD_STRATEGY_RESUME, self._on_strategy_resume)
        self._ipc.register_handler(messages.CMD_UPDATE_PARAMS, self._on_update_params)
        self._ipc.register_handler(messages.CMD_EMERGENCY_STOP, self._on_emergency_stop)
        self._ipc.register_handler(messages.CMD_RESUME_TRADING, self._on_resume_trading)
        self._ipc.register_handler(messages.CMD_ALGO_START, self._on_algo_start)
        self._ipc.register_handler(messages.CMD_ALGO_PAUSE, self._on_algo_pause)
        self._ipc.register_handler(messages.CMD_ALGO_RESUME, self._on_algo_resume)
        self._ipc.register_handler(messages.CMD_ALGO_STOP, self._on_algo_stop)
        self._ipc.register_handler(messages.CMD_MODIFY_ORDER, self._on_modify_order)
        self._ipc.register_handler(messages.CMD_SUBMIT_ORDER, self._on_submit_order)
        self._ipc.register_handler(messages.CMD_BACKTEST_RUN, self._on_backtest_run)
        self._ipc.register_handler(messages.CMD_BACKTEST_CANCEL, self._on_backtest_cancel)
        self._ipc.register_handler(
            messages.CMD_CONDITIONAL_CREATE_OCO, self._on_conditional_create_oco
        )
        self._ipc.register_handler(
            messages.CMD_CONDITIONAL_CREATE_BRACKET, self._on_conditional_create_bracket
        )
        self._ipc.register_handler(
            messages.CMD_CONDITIONAL_CREATE_TRAILING, self._on_conditional_create_trailing
        )
        self._ipc.register_handler(messages.CMD_CONDITIONAL_CANCEL, self._on_conditional_cancel)
        self._ipc.register_handler(messages.CMD_CONDITIONAL_LIST, self._on_conditional_list)
        self._ipc.register_handler(
            messages.CMD_SIMPLE_CONDITIONAL_CREATE, self._on_simple_conditional_create
        )
        self._ipc.register_handler(
            messages.CMD_SIMPLE_CONDITIONAL_CANCEL, self._on_simple_conditional_cancel
        )
        self._ipc.register_handler(
            messages.CMD_SIMPLE_CONDITIONAL_LIST, self._on_simple_conditional_list
        )
        self._ipc.register_handler(messages.CMD_REVERSE_REPO_AUTO, self._on_reverse_repo_auto)
        self._ipc.register_handler(
            messages.CMD_REVERSE_REPO_BEST_RATE, self._on_reverse_repo_best_rate
        )
        self._ipc.register_handler(messages.CMD_IPO_SUBSCRIBE, self._on_ipo_subscribe)
        self._ipc.register_handler(messages.CMD_IPO_SUBSCRIBE_ALL, self._on_ipo_subscribe_all)
        self._ipc.register_handler(messages.CMD_IPO_LIST, self._on_ipo_list)
        self._ipc.register_handler(messages.CMD_OVERNIGHT_PLACE, self._on_overnight_place)
        self._ipc.register_handler(messages.CMD_OVERNIGHT_CANCEL, self._on_overnight_cancel)
        self._ipc.register_handler(messages.CMD_OVERNIGHT_LIST, self._on_overnight_list)
        self._ipc.register_handler(messages.CMD_AFTER_HOURS_PLACE, self._on_after_hours_place)
        self._ipc.register_handler(messages.CMD_AFTER_HOURS_BATCH, self._on_after_hours_batch)
        self._ipc.register_handler(messages.CMD_FUNDS_TRANSFER, self._on_funds_transfer)
        self._ipc.register_handler(messages.CMD_FUNDS_BALANCE, self._on_funds_balance)
        self._ipc.register_handler(messages.CMD_FUNDS_HISTORY, self._on_funds_history)
        # R11-B-2 / R11-B-3 (2026-09-23): 柜台流水（只读）+ 交割单导出
        self._ipc.register_handler(messages.CMD_FUNDS_BANK_STREAM, self._on_funds_bank_stream)
        self._ipc.register_handler(
            messages.CMD_FUNDS_SETTLEMENT_EXPORT, self._on_funds_settlement_export
        )
        self._ipc.register_handler(messages.CMD_RISK_GUARDS_STATUS, self._on_risk_guards_status)
        self._ipc.register_handler(messages.CMD_RISK_RULES, self._on_risk_rules)
        self._ipc.register_handler(messages.CMD_LIQUIDITY_QUERY, self._on_liquidity_query)
        self._ipc.register_handler(messages.CMD_INFRA_HEALTH, self._on_infra_health)
        self._ipc.register_handler(messages.CMD_KERNEL_SNAPSHOT, self._on_kernel_snapshot)
        self._ipc.register_handler(messages.CMD_FOF_REBALANCE, self._on_fof_rebalance)
        self._ipc.register_handler(messages.CMD_FOF_SNAPSHOT, self._on_fof_snapshot)
        self._ipc.register_handler(messages.CMD_FOF_RISK, self._on_fof_risk)
        self._ipc.register_handler(messages.CMD_FOF_REPORT, self._on_fof_report)
        self._ipc.register_handler(messages.CMD_FOF_STRATEGIES, self._on_fof_strategies)
        self._ipc.register_handler(messages.CMD_FOF_PERFORMANCE, self._on_fof_performance)
        self._ipc.register_handler(messages.CMD_FOF_CAPITAL_FLOW, self._on_fof_capital_flow)
        self._ipc.register_handler(messages.CMD_ACCOUNT_LIST, self._on_account_list)
        self._ipc.register_handler(messages.CMD_ACCOUNT_SWITCH, self._on_account_switch)
        self._ipc.register_handler(
            messages.CMD_TRADE_CHANNEL_SWITCH,
            self._on_trade_channel_switch,
        )
        self._ipc.register_handler(
            messages.CMD_TRADE_CHANNEL_STATUS,
            self._on_trade_channel_status,
        )
        self._ipc.register_handler(
            messages.CMD_MARKETPLACE_LIST_TEMPLATES, self._on_marketplace_list_templates
        )
        self._ipc.register_handler(
            messages.CMD_MARKETPLACE_GET_TEMPLATE, self._on_marketplace_get_template
        )
        self._ipc.register_handler(messages.CMD_MARKETPLACE_DEPLOY, self._on_marketplace_deploy)
        self._ipc.register_handler(
            messages.CMD_MARKETPLACE_LIST_INSTANCES, self._on_marketplace_list_instances
        )
        self._ipc.register_handler(messages.CMD_MARKETPLACE_CONTROL, self._on_marketplace_control)
        self._ipc.register_handler(
            messages.CMD_MARKETPLACE_GET_CATEGORIES, self._on_marketplace_get_categories
        )
        self._ipc.register_handler(messages.CMD_MARKETPLACE_GET_TAGS, self._on_marketplace_get_tags)

        # AI 工具注册 —— 全部 16 个工具模块收敛到 ai_tools.bootstrap 单一事实源.
        # (原为 14 个内联 register_all try/except 块, 与 mcp_server / run_ai_service
        #  长期漂移; 收敛见 docs/AI_NATIVE_INTEGRATION_AUDIT_2026-05-20.md 发现 F1.)
        try:
            from my_trader_pkg.ai_tools.bootstrap import register_all_tools

            register_all_tools(self)
        except Exception as _ai_tools_err:
            logger.warning("AI 工具注册失败: %s", _ai_tools_err)

        # Phase 1 S1.7: ai_decision.jsonl 审计 hook (HMAC-SHA256 签名)
        try:
            from my_trader_pkg.ai_tools.audit import install_ai_audit_hook

            install_ai_audit_hook()
        except Exception as _ai_audit_err:
            logger.warning("AI 审计 hook 注册失败: %s", _ai_audit_err)

        # WORM 双写必须挂在 HFT 真执行 Registry (批准后 execute_approved 走此进程).
        # 仅 AI Service Stub Registry 注册会导致 destructive 工具不进 WORM 链.
        try:
            from my_trader_pkg.ai_tools.audit import install_worm_sink_hook

            install_worm_sink_hook()
        except Exception as _worm_err:
            required = False
            try:
                from my_trader_pkg.env_utils import env_bool as _eb

                # 与 AI Service._install_worm_sink_hook 对齐: 生产/实盘默认要求
                prod = False
                try:
                    from my_trader_pkg.env_utils import env_str
                    from my_trader_pkg.ipc.constants import PRODUCTION_ENV_NAMES

                    name = (
                        env_str("MT_ENV", "").strip() or env_str("ENV_NAME", "").strip()
                    ).lower()
                    prod = name in PRODUCTION_ENV_NAMES
                except Exception:
                    prod = False
                from my_trader_pkg.env_utils import live_worm_required

                required = _eb(
                    "MT_WORM_SINK_REQUIRED",
                    default=live_worm_required() and (prod or _eb("MT_LIVE_TRADING_ALLOW", False)),
                )
            except Exception:
                required = False
            if required:
                logger.critical("HFT: WORM sink 注册失败且门控要求阻断启动: %s", _worm_err)
                raise
            logger.warning("HFT: WORM sink hook 注册失败 (审计降级, 不阻断启动): %s", _worm_err)

        # BUG-D4 (audit GLM-5.1 v2): 全部 IPC 命令 handler 注册完毕后, 启动期 fail-fast
        # 校验"已注册 handler ⊆ engine_server._VALID_CMD_TYPES 白名单". 白名单门控在
        # _dispatch_and_reply 查 handler 表之前执行, 缺项会把已注册命令静默短路成
        # "no handler" (历史 C5/P1: CMD_TRADE_CHANNEL_SWITCH + 7 个 CMD_FOF_* 漏白名单).
        # 此处是 IPC 命令 handler 的权威注册单点 (AI 工具/可视化走独立注册表, 不进
        # self._ipc._handlers), 在此自检可把双源漂移转成启动期硬失败, 根治根因.
        self._ipc.verify_handler_whitelist_consistency()

    # ------------------------------------------------------------------
    # 薄路由委托 —— 订单/算法/回测/改单
    # ------------------------------------------------------------------
    async def _on_req_snapshot(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_req_snapshot(payload)

    async def _on_close_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_close_position(payload)

    async def _on_reverse_position(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_reverse_position(payload)

    async def _on_cancel_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_cancel_order(payload)

    async def _on_submit_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_submit_order(payload)

    async def _on_modify_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_modify_order(payload)

    async def _on_algo_start(self, payload: dict[str, Any]) -> dict[str, Any]:
        """cmd_algo_start —— 按目标通道路由（B1-xtquant Phase 2）.

        - 开关放行 + 桥已注入 + 当前通道 xtquant → NT 算法路径（XtQuantAlgoBridge，
          经 BridgeActor 提交 exec_algorithm_id=ASHARE_EXEC 的 NT 母单）；
        - 开关回退未放行（灰度回退 kill switch，Phase 3 起默认放行）+ 当前通道
          xtquant → 硬禁用拒绝（明确中文原因 + audit 留痕，对齐 P0-004 教训，
          防「以为在跑切片、实则零执行」）；
        - 其余通道（华鑫等）→ 旧 AlgoExecutor 原路径（不改）。
        """
        if _algo_channel_is_xtquant():
            if _algo_nt_enabled():
                if self._xt_algo_bridge is None:
                    err = _not_wired_reason("算法单（xtquant NT 路径）", "structural")
                    self._order_handler.audit("cmd_algo_start", payload, False, err)
                    return {"success": False, "error": err}
                try:
                    ack = await self._xt_algo_bridge.start(payload)
                except Exception as e:
                    # 与 _xt_algo_control_if_owned 同口径：桥内部异常也须 audit
                    # 留痕（dispatch 层只兜底回 "Internal error"，不留审计）
                    ack = {"success": False, "error": f"算法单创建异常: {e}"}
                self._order_handler.audit(
                    "cmd_algo_start", payload, bool(ack.get("success")), ack.get("error")
                )
                return ack
            err = _algo_nt_disabled_reason()
            self._order_handler.audit("cmd_algo_start", payload, False, err)
            return {"success": False, "error": err}
        return await self._order_handler.on_algo_start(payload)

    async def _xt_algo_control_if_owned(
        self, action: str, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        """算法控制命令分流：桥已接管该 algo_id 时转发 NT 路径，否则返回 None（走旧路径）.

        pause/resume/stop 以「桥是否持有该 algo_id」为准（而非当前通道）—— 通道
        切换或开关回退后，已创建的算法单仍由其创建路径控制，避免跨界误操作.
        """
        if self._xt_algo_bridge is None:
            return None
        algo_id = str(payload.get("id") or "").strip()
        if not algo_id or not self._xt_algo_bridge.has_algo(algo_id):
            return None
        try:
            ack = await self._xt_algo_bridge.control(action, algo_id)
        except Exception as e:
            ack = {"success": False, "error": str(e)}
        self._order_handler.audit(
            f"cmd_algo_{action}", payload, bool(ack.get("success")), ack.get("error")
        )
        return ack

    async def _on_algo_pause(self, payload: dict[str, Any]) -> dict[str, Any]:
        ack = await self._xt_algo_control_if_owned("pause", payload)
        if ack is not None:
            return ack
        return await self._order_handler.on_algo_pause(payload)

    async def _on_algo_resume(self, payload: dict[str, Any]) -> dict[str, Any]:
        ack = await self._xt_algo_control_if_owned("resume", payload)
        if ack is not None:
            return ack
        return await self._order_handler.on_algo_resume(payload)

    async def _on_algo_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        ack = await self._xt_algo_control_if_owned("stop", payload)
        if ack is not None:
            return ack
        return await self._order_handler.on_algo_stop(payload)

    async def _on_backtest_run(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_backtest_run(payload)

    async def _on_backtest_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._order_handler.on_backtest_cancel(payload)

    # ------------------------------------------------------------------
    # 薄路由委托 —— 策略生命周期
    # ------------------------------------------------------------------
    async def _on_strategy_start(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._strategy_handler.on_strategy_start(payload)

    async def _on_strategy_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._strategy_handler.on_strategy_stop(payload)

    async def _on_strategy_pause(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._strategy_handler.on_strategy_pause(payload)

    async def _on_strategy_resume(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._strategy_handler.on_strategy_resume(payload)

    async def _on_update_params(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._strategy_handler.on_update_params(payload)

    # ------------------------------------------------------------------
    # 薄路由委托 —— 紧急停止/风控/合规/基础设施健康
    # ------------------------------------------------------------------
    async def _on_resume_trading(self, payload: dict[str, Any]) -> dict[str, Any]:
        """cmd_resume_trading —— 急停在线恢复（BS-F03 终局轮，用户裁决「建设」）。"""
        return await self._risk_handler.on_resume_trading(payload)

    async def _on_emergency_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._risk_handler.on_emergency_stop(payload)

    def schedule_emergency_stop(self, reason: str, pnl: str) -> None:
        """从非 async 上下文（如回调线程）安全调度紧急停止."""
        self._risk_handler.schedule_emergency_stop(reason, pnl)

    async def _on_risk_guards_status(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._risk_handler.on_risk_guards_status(payload)

    def _on_risk_rules(self, payload: dict[str, Any] | None) -> dict[str, Any]:
        """风控规则定义只读透传。payload 必须为空；写字段一律忽略。"""
        return self._risk_handler.on_risk_rules(payload if isinstance(payload, dict) else {})

    async def _on_liquidity_query(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._risk_handler.on_liquidity_query(payload)

    async def _on_infra_health(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._risk_handler.on_infra_health(payload)

    def _on_kernel_snapshot(self, payload: dict[str, Any] | None) -> dict[str, Any]:
        """NT 内核只读快照。payload 必须为空；写字段一律忽略。"""
        body: dict[str, Any]
        raw_payload = payload if isinstance(payload, dict) else {}
        ignored = sorted(str(k) for k in raw_payload)
        provider = self._kernel_snapshot_provider
        if provider is None:
            body = {
                "success": False,
                "error": "node_missing",
                "snapshot": None,
                "ts_ns": None,
            }
            self._audit(messages.CMD_KERNEL_SNAPSHOT, raw_payload, False, "node_missing")
        else:
            try:
                snap = provider()
            except Exception as exc:
                logger.warning("cmd_kernel_snapshot introspect_error: %s", exc)
                body = {
                    "success": False,
                    "error": "introspect_error",
                    "detail": str(exc)[:200],
                    "snapshot": None,
                    "ts_ns": None,
                }
                self._audit(messages.CMD_KERNEL_SNAPSHOT, raw_payload, False, "introspect_error")
            else:
                if snap is None:
                    body = {
                        "success": False,
                        "error": "node_missing",
                        "snapshot": None,
                        "ts_ns": None,
                    }
                    self._audit(messages.CMD_KERNEL_SNAPSHOT, raw_payload, False, "node_missing")
                else:
                    import time as _time

                    body = {
                        "success": True,
                        "error": None,
                        "snapshot": snap,
                        "ts_ns": int(_time.time_ns()),
                    }
                    self._audit(messages.CMD_KERNEL_SNAPSHOT, raw_payload, True, None)
        if ignored:
            body["ignored_keys"] = ignored
        return body

    # ------------------------------------------------------------------
    # 薄路由委托 —— 条件单/简单条件单
    # ------------------------------------------------------------------
    async def _on_conditional_create_oco(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_conditional_create_oco(payload)

    async def _on_conditional_create_bracket(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_conditional_create_bracket(payload)

    async def _on_conditional_create_trailing(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_conditional_create_trailing(payload)

    async def _on_conditional_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_conditional_cancel(payload)

    async def _on_conditional_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_conditional_list(payload)

    async def _on_simple_conditional_create(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_simple_conditional_create(payload)

    async def _on_simple_conditional_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_simple_conditional_cancel(payload)

    async def _on_simple_conditional_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._cond_order_handler.on_simple_conditional_list(payload)

    # ------------------------------------------------------------------
    # 薄路由委托 —— FOF/逆回购/IPO/隔夜/盘后/资金
    # ------------------------------------------------------------------
    async def _on_fof_rebalance(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_rebalance(payload)

    async def _on_fof_snapshot(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_snapshot(payload)

    async def _on_fof_risk(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_risk(payload)

    async def _on_fof_report(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_report(payload)

    async def _on_fof_strategies(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_strategies(payload)

    async def _on_fof_performance(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_performance(payload)

    async def _on_fof_capital_flow(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_fof_capital_flow(payload)

    async def _on_reverse_repo_auto(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_reverse_repo_auto(payload)

    async def _on_reverse_repo_best_rate(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_reverse_repo_best_rate(payload)

    async def _on_ipo_subscribe(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_ipo_subscribe(payload)

    async def _on_ipo_subscribe_all(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_ipo_subscribe_all(payload)

    async def _on_ipo_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_ipo_list(payload)

    async def _on_overnight_place(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_overnight_place(payload)

    async def _on_overnight_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_overnight_cancel(payload)

    async def _on_overnight_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_overnight_list(payload)

    async def _on_after_hours_place(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_after_hours_place(payload)

    async def _on_after_hours_batch(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_after_hours_batch(payload)

    async def _on_funds_transfer(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_funds_transfer(payload)

    async def _on_funds_balance(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_funds_balance(payload)

    async def _on_funds_history(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_funds_history(payload)

    async def _on_funds_bank_stream(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_funds_bank_stream(payload)

    async def _on_funds_settlement_export(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._special_handler.on_funds_settlement_export(payload)

    # ------------------------------------------------------------------
    # 薄路由委托 —— 多账户/策略市场
    # ------------------------------------------------------------------
    async def _on_account_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_account_list(payload)

    async def _on_account_switch(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_account_switch(payload)

    async def _on_trade_channel_switch(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_trade_channel_switch(payload)

    async def _on_trade_channel_status(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_trade_channel_status(payload)

    async def _on_marketplace_list_templates(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_list_templates(payload)

    async def _on_marketplace_get_template(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_get_template(payload)

    async def _on_marketplace_deploy(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_deploy(payload)

    async def _on_marketplace_list_instances(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_list_instances(payload)

    async def _on_marketplace_control(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_control(payload)

    async def _on_marketplace_get_categories(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_get_categories(payload)

    async def _on_marketplace_get_tags(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._system_handler.on_marketplace_get_tags(payload)

    # ------------------------------------------------------------------
    # 审计 — P-03 收敛 (2026-05-08): 委托 common.audit.AuditWriter
    # ------------------------------------------------------------------
    def _get_audit_writer(self) -> Any:
        if self._audit_writer is not None:
            return self._audit_writer
        try:
            from my_trader_pkg.common.audit import get_commands_audit_writer

            self._audit_writer = get_commands_audit_writer(success_format="OK/FAIL")
            return self._audit_writer
        except Exception:
            return None

    def _audit(
        self,
        cmd: str,
        args: dict[str, Any],
        success: bool,
        error: str | None,
    ) -> None:
        if self._audit_path is None:
            # BUG-009 修复:审计路径未配置时发出 WARNING,遵循权威源
            # common/audit.py 的 _warn_hmac_key_missing() 模式——缺失配置必告警。
            # 首次触发后不再重复告警(防日志洪泛)。
            if not getattr(self, "_audit_path_none_warned", False):
                logger.warning(
                    "审计日志路径(_audit_path)未配置，所有命令审计记录将被静默丢弃。"
                    "请在配置中设置 audit_log_path。"
                )
                self._audit_path_none_warned = True
            return
        writer = self._get_audit_writer()
        if writer is not None:
            from my_trader_pkg.common.tracing import get_trace_id_or

            trace_id = get_trace_id_or("")
            writer.write_async(
                event_type=cmd,
                success=success,
                args=args,
                error=error or "",
                trace_id=trace_id,
                event_loop=self._loop,
            )
            return
        logger.warning(
            "AuditWriter 不可用，审计记录丢失: cmd=%s success=%s",
            cmd,
            success,
        )

    # A-18 收敛 (2026-05-09): _audit_write 已废弃 — 审计写入已统一走
    # common.audit.AuditWriter (D-06 收敛). 旧 _audit_file / _audit_lock /
    # _audit_futures / _audit_write_callback 在 R3-followup-5 (2026-05-17)
    # 全部清除. close() 保留为 no-op 兼容 atexit 注册与显式调用.

    def close(self) -> None:
        """No-op (D-06/A-18 收敛后保留兼容 atexit 调用).

        审计写入由 ``common.audit.AuditWriter`` 集中管理, dispatcher
        不再持有文件句柄; close() 不再需要做任何事.
        """
        return
