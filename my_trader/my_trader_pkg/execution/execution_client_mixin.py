"""ExecutionClient 公共行为 Mixin (架构收敛 FATAL-05).

提取 ``HuaxinExecutionClient`` (adapters/huaxin/execution.py) 与
``PaperTradingExecutionClient`` (sim/execution.py, 已随 RD-102 退役删除)
之间重复的 guard 注入接口与便捷下单/撤单方法; 现役消费方为 xtquant
执行客户端族（xttrader_client / callback / recovery 的便捷方法与
``notify_algo_on_fill_if_set`` 调用）。

2026-05-07 创建: 消除两套 ExecutionClient 中约 200 行重复代码.

用法::

    class MyExecutionClient(ExecutionClientMixin, LiveExecutionClient):
        ...
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class ExecutionClientMixin:
    """共享的 guard setter 与便捷下单/撤单接口.

    本 Mixin 期望宿主类已定义以下实例字段 (由 ``__init__`` 初始化):
      - ``_daily_loss_guard``
      - ``_engine_position_guard``
      - ``_net_exposure_guard``
      - ``_compliance_limit_manager``
      - ``_risk_rule_engine``
      - ``_liquidity_risk_monitor``
      - ``_algo_executor``
      - ``_circuit_breaker``
      - ``_fat_finger_guard`` (可选)
    """

    # 宿主 __init__ 注入的市价单滑点/价差护栏配置槽（纯声明，零运行时行为；
    # 与 xttrader_client / huaxin execution 的既有实例槽同名同义）。
    _max_slippage_bps: float
    _max_spread_bps: float

    # ── 公有只读护栏配置读口（code_debt_private_getattr 清偿 2026-11-14）──────
    # risk_pipeline 的 MarketSlippage guard 是**共享层**，同时服务 xtquant 与
    # huaxin 两个执行客户端；二者都只把配置落在 _max_slippage_bps /
    # _max_spread_bps 私有槽上，此前由共享层三参 getattr 直读私有名。现把读口
    # 上移到本共享 Mixin：两个宿主都继承它，故共享层改读公有名后取值逐字不变
    # （槽在则返回槽值，槽缺失仍兜底 0.0 = 禁用语义），且无需触碰冻结的华鑫
    # 适配器文件。兜底 0.0 与 schema execution.max_slippage_bps /
    # execution.max_spread_bps 默认对齐。

    @property
    def max_slippage_bps(self) -> float:
        """市价单滑点上限（bps，0=禁用；schema execution.max_slippage_bps）。"""
        value = self._max_slippage_bps if hasattr(self, "_max_slippage_bps") else 0.0
        return float(value) if isinstance(value, (int, float)) else 0.0

    @property
    def max_spread_bps(self) -> float:
        """买一/卖一价差上限（bps，0=禁用；schema execution.max_spread_bps）。"""
        value = self._max_spread_bps if hasattr(self, "_max_spread_bps") else 0.0
        return float(value) if isinstance(value, (int, float)) else 0.0

    @staticmethod
    def _expect_has(guard: object, required_methods: list[str]) -> None:
        """Runtime duck-type check: verify *guard* has all *required_methods*.

        审计修复(audit/opus48-20260615, C13/P0): 各 setter 的 required_methods 必须与
        被注入对象的**真实契约**一致, 不能一律要求 ["check","evaluate","on_fill"]:
        真实 guard(继承 AbstractGuard)只有 ``check``(fill 回灌走 ``on_trade``);
        ``RiskRuleEngine`` 只有 ``evaluate``; ``AlgoExecutor`` 只有 ``on_fill``;
        ``CircuitBreaker`` 只有 ``try_acquire``/``record_failure``/``record_success``。
        旧的统一三件套要求会对**任何真实对象**抛 TypeError, 经 wire_multi_account_guards
        的 fail-fast 致华鑫/xtquant 引擎拒绝启动。
        """
        if guard is None:
            return
        missing = [
            m for m in required_methods if not hasattr(guard, m) or not callable(getattr(guard, m))
        ]
        if missing:
            raise TypeError(f"Guard {type(guard).__name__} missing required methods: {missing}")

    def set_daily_loss_guard(self, guard: object) -> None:
        """注入日内亏损硬限制守卫."""
        self._expect_has(guard, ["check"])
        self._daily_loss_guard = guard

    def set_engine_position_guard(self, guard: object) -> None:
        """注入 Engine 级仓位硬限制守卫."""
        self._expect_has(guard, ["check"])
        self._engine_position_guard = guard

    def set_net_exposure_guard(self, guard: object) -> None:
        """注入组合级净敞口 / 总敞口 / 回撤 / 行业集中度守卫."""
        self._expect_has(guard, ["check"])
        self._net_exposure_guard = guard

    def set_compliance_limit_manager(self, manager: object) -> None:
        """注入合规限额管理器."""
        self._expect_has(manager, ["check"])
        self._compliance_limit_manager = manager

    def set_risk_rule_engine(self, engine: object) -> None:
        """注入风控规则引擎."""
        self._expect_has(engine, ["evaluate"])
        self._risk_rule_engine = engine

    def set_liquidity_risk_monitor(self, monitor: object) -> None:
        """注入流动性风险监控器."""
        self._expect_has(monitor, ["check"])
        self._liquidity_risk_monitor = monitor

    def set_algo_executor(self, executor: object) -> None:
        """注入算法执行器."""
        self._expect_has(executor, ["on_fill"])
        self._algo_executor = executor

    def notify_algo_on_fill_if_set(
        self, client_order_id: str, last_qty: Any, trade_id: Any
    ) -> None:
        """S-009-followup F1（2026-05-24）：把成交回灌到 AlgoExecutor.on_fill,
        让 AlgoExecutor.filled_qty 跟随真实成交进度推进 (Web 算法单进度展示).

        所有 fill 触达点（execution_reporter._emit_order_filled_event 正常路径 +
        execution_cond._reconcile_single_order/_process_qry_order_reconciliation
        重连/定期对账补发 + crash_recovery 崩溃恢复补发）都应**统一**调本 helper,
        避免 S-009 patch 只覆盖正常路径致对账/恢复路径的 algo on_fill 漏接.

        ``AlgoExecutor.on_fill`` 内部按 ``(coid, trade_id)`` 去重,重复 fill 安全.
        ``_algo_executor`` 未注入 (None) 时静默跳过; on_fill 异常 try/except 吞掉
        不阻断主链路 (下游持仓 / journal 推送仍须继续).

        Parameters
        ----------
        client_order_id : str
            子单 client_order_id (str 化). AlgoExecutor 用其查 ``_child_to_algo``
            映射定位 algo_id.
        last_qty : Any
            本笔增量成交数量. 内部 ``int(last_qty)`` 转换 (兼容 NT Quantity
            Cython 对象 / Python int).
        trade_id : Any
            成交唯一标识 (NT TradeId / str). 内部 ``str(trade_id)`` 转换.
            用于 ``AlgoExecutor.on_fill`` 内部 ``_seen_fills`` 去重.
        """
        _algo_executor = getattr(self, "_algo_executor", None)
        if _algo_executor is None:
            return
        try:
            _algo_executor.on_fill(str(client_order_id), int(last_qty), str(trade_id))
        except Exception as _algo_err:
            # P1-05 修复: 升级日志级别 warning→error + 审计计数器,
            # 便于运维监控算法成交丢失 (不阻断主链路).
            _algo_fill_lost = getattr(self, "_algo_fill_lost_count", 0) + 1
            self._algo_fill_lost_count = _algo_fill_lost
            logger.error(
                "S-009-followup: algo_executor.on_fill 回灌失败 coid=%s last_qty=%s "
                "(累计丢失=%d): %s",
                client_order_id,
                last_qty,
                _algo_fill_lost,
                _algo_err,
            )

    def set_circuit_breaker(self, breaker: object) -> None:
        """注入熔断器."""
        self._expect_has(breaker, ["try_acquire", "record_failure", "record_success"])
        self._circuit_breaker = breaker

    async def submit_limit_order(
        self,
        symbol: str,
        side: str,
        quantity: int,
        price: float,
    ) -> dict[str, Any]:
        """限价单 (子类应覆盖实现)."""
        raise NotImplementedError("submit_limit_order")

    async def submit_market_order(
        self,
        symbol: str,
        side: str,
        quantity: int,
    ) -> dict[str, Any]:
        """市价单 (子类应覆盖实现)."""
        raise NotImplementedError("submit_market_order")

    async def close_position(
        self,
        symbol: str,
        side: str,
        quantity: int | None = None,
        price: float = 0.0,
    ) -> dict[str, Any]:
        """平仓 (子类应覆盖实现)."""
        raise NotImplementedError("close_position")

    async def reverse_position(
        self,
        symbol: str,
        current_side: str,
        quantity: int | None = None,
        price: float = 0.0,
    ) -> dict[str, Any]:
        """反手 (子类应覆盖实现)."""
        raise NotImplementedError("reverse_position")

    async def cancel_all_pending(self) -> dict[str, Any]:
        """撤销全部未成交订单 (子类应覆盖实现)."""
        raise NotImplementedError("cancel_all_pending")


__all__ = ["ExecutionClientMixin"]
