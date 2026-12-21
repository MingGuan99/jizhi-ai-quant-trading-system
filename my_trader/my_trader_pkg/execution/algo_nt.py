"""A 股执行算法 —— NT ExecAlgorithm 原生实现（TWAP / VWAP / ICEBERG / POV）.

复活注记：从备份分支 nt-reuse/unmerged-b1-c1（12b012f31）复活
（2026-08-22，B1-xtquant 立项 SPEC docs/B1算法执行xtquant通道_NT迁移独立工程_SPEC_20260822.md，
启动会裁决 D1 全量四类/D2 复用现成件/D3 对齐条件单门控）。本文件为算法本体（通道无关），
xtquant 通道接线在后续阶段完成。

NT 复用迁移（审计 B1, 2026-08-21）：原 ``algo_executor.py`` 自研 asyncio 切片引擎
（``_run``/``_slice_qty``/``_resolve_price``/``_submit_child``）整体替换为本模块的
NT :class:`ExecAlgorithm` 子类：

- **母单提交**：策略（BridgeActor）以 ``exec_algorithm_id=ASHARE_EXEC`` +
  ``exec_algorithm_params``（algo_type/slices/duration_sec/display_qty/price_limit
  /symbol/side/notes）提交母单，NT 路由至本算法 ``on_order``。
- **子单提交**：``spawn_limit`` → ``self.submit_order`` → NT OMS（RiskEngine →
  ExecutionEngine → 按 venue 注册的执行客户端）——**通道无关**，子单统一经 NT OMS
  下发，具体通道由各通道执行客户端承接（xtquant / paper 沙箱等，接线在后续阶段完成）。
- **进度回投**：``on_order_filled``（子单带 exec_algorithm_id，事件自动路由回
  算法）→ ``progress_cb(algo_id, updates)`` → 控制层投影到 IPC 契约。

A 股特有规则内聚于此（NT 缺失能力）：
- 整手 lot_size：切片量向下取整到标的整手倍数（lot_size_fn 未接线退化为 100）
- 涨跌停跳片：最新价触及涨/跌停时跳过该片（M-10 防护）
- odd-lot 尾片：末片 SELL 允许 <lot 零股清仓，BUY 强制 ≥lot
- 暂停/恢复：pause()/resume() 置标志，计时器期间挂起切片
- 价格保护：price_limit 优先，否则取 quote_fn 的 last_price
- 在途节流：inflight_fn(symbol, side) ≥ max_inflight 时推迟该片至下一 tick

单实例多路复用：一个 ``AShareExecAlgo`` 实例（id=ASHARE_EXEC）在 trader build 期
注册，按母单 client_order_id 维护多组独立状态（NT 原生 ExecAlgorithm 用法）。

NT 1.231.0 API 适配记录（复活时对照 .venv 实包核实）：
- ``Order.is_active_local_c()`` 在 1.231 已移除 → 改用 ``is_active_local`` property
  （语义同源：base.pyx 内部仍委托 is_active_local_c）。
- ``ClientOrderId.to_str()`` 在 1.231 已移除 → 改用 ``.value``。
- 基类无 ``on_time_event`` / ``complete_sequence``（1.231 未提供），由本类自带，
  无覆盖冲突；计时器回调与 NT TWAP 示例同语义。
"""

from __future__ import annotations

import logging
import contextlib
import math
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Callable, overload

from nautilus_trader.trading import (
    ExecutionAlgorithm as ExecAlgorithm,
    ExecutionAlgorithmConfig as ExecAlgorithmConfig,
)
from nautilus_trader.model import TimeInForce
from nautilus_trader.model import OrderFilled
from nautilus_trader.model import ClientOrderId, ExecAlgorithmId
from nautilus_trader.model import Price
from typing import Any as Order

from my_trader_pkg.adapters.common.a_share_market_rules import max_submit_qty

logger = logging.getLogger(__name__)

ALGO_ID = ExecAlgorithmId("ASHARE_EXEC")

# 母单 exec_algorithm_params 携带的字段（每单独立配置，NT 原生约定）。
_PARAM_KEYS = (
    "algo_type",
    "symbol",
    "side",
    "total_qty",
    "slices",
    "duration_sec",
    "display_qty",
    "price_limit",
    "algo_id",
    "notes",
)

ProgressCb = Callable[[str, dict[str, Any]], None]
QuoteFn = Callable[[str], dict[str, Any] | None]
LotSizeFn = Callable[[str], int]
InflightFn = Callable[[str, str], int]


def _vwap_weights(n: int) -> list[float]:
    """30 桶 U 形 VWAP 分布（开盘+收盘高、午盘低）."""
    if n <= 1:
        return [1.0]
    out: list[float] = []
    for i in range(n):
        x = i / (n - 1)
        # 0~1 的 U 形：中段 ~0.6，两端 ~2.0
        u = 0.6 + 1.4 * (2 * x - 1) ** 2
        out.append(u)
    s = sum(out)
    return [v / s for v in out]


@dataclass
class _AlgoState:
    """单个母单的切片状态（对应原 AlgoExecutor.AlgoOrder 的运行期字段）."""

    algo_id: str
    algo_type: str
    symbol: str
    side: str
    total_qty: int
    slices: int
    duration_sec: int
    display_qty: int
    price_limit: float | None

    submitted_qty: int = 0
    filled_qty: int = 0
    child_count: int = 0
    slice_index: int = 0
    paused: bool = False
    stopped: bool = False
    submit_done: bool = False
    error: str | None = None
    # G6-1 (执行域审计 2026-09-15): duration 硬收口 —— clock.timestamp() 时刻
    # 超过本值即强制 STOPPED（对齐旧 AlgoExecutor 的 deadline 语义，NT 迁移
    # 时丢失的 duration 收口在此补回）。ns 口径与 clock.timestamp() 一致。
    deadline_ts_ns: float = 0.0


class AShareExecAlgo(ExecAlgorithm):
    """A 股切片执行算法（TWAP / VWAP / ICEBERG / POV）—— NT ExecAlgorithm 单实例多路复用.

    Parameters
    ----------
    progress_cb : callable, optional
        ``progress_cb(algo_id, updates)``，updates 含 status/submitted_qty/
        filled_qty/child_count/error 等增量键。由控制层（AlgoExecutor）注入，
        用于投影 IPC 进度契约与持久化。
    quote_fn : callable, optional
        ``quote_fn(symbol) -> dict``，dict 含 ``last_price``/``upper_limit``/
        ``lower_limit``。用于价格保护与涨跌停跳片。未接线时无价格则跳过该片。
    lot_size_fn : callable, optional
        ``lot_size_fn(symbol) -> int`` 标的整手数。未接线退化为 100。
    inflight_fn : callable, optional
        ``inflight_fn(symbol, side) -> int`` 在途未决子单数（与 SelfTrade guard
        同源的 _pending_count_by_key 计数）。未接线不节流。
    max_inflight : int, default 3
        在途切片上限（严格小于才放行，与历史 C2-R 语义一致）。
    """

    def __new__(cls, *args: Any, **kwargs: Any) -> AShareExecAlgo:
        """rc7 pyo3 ``ExecutionAlgorithm.__new__`` 不接受自定义关键字参数.

        构造期只传递 config；行情/整手/在途等通道能力走 ``configure()`` 后置注入。
        """
        return super().__new__(cls)

    def __init__(
        self,
        config: ExecAlgorithmConfig | None = None,
        *,
        progress_cb: ProgressCb | None = None,
        quote_fn: QuoteFn | None = None,
        lot_size_fn: LotSizeFn | None = None,
        inflight_fn: InflightFn | None = None,
        max_inflight: int = 3,
    ) -> None:
        super().__init__(config or ExecAlgorithmConfig(exec_algorithm_id=ALGO_ID))
        self._progress_cb = progress_cb
        self._quote_fn = quote_fn
        self._lot_size_fn = lot_size_fn
        self._inflight_fn = inflight_fn
        self._max_inflight = max(0, int(max_inflight))
        self._states: dict[ClientOrderId, _AlgoState] = {}
        self._child_primary: dict[ClientOrderId, ClientOrderId] = {}

    def configure(
        self,
        *,
        quote_fn: QuoteFn | None = None,
        lot_size_fn: LotSizeFn | None = None,
        inflight_fn: InflightFn | None = None,
        max_inflight: int | None = None,
    ) -> None:
        """运行期接线（run_hft_engine 在执行客户端解析后调用）.

        trader build 期创建算法实例时执行客户端尚未解析，行情/整手/在途计数
        等通道能力依赖客户端运行时对象，故经本方法后置注入（原 AlgoExecutor
        configure_inflight_throttle / configure_lot_size 的等价入口）。
        """
        if quote_fn is not None:
            self._quote_fn = quote_fn
        if lot_size_fn is not None:
            self._lot_size_fn = lot_size_fn
        if inflight_fn is not None:
            self._inflight_fn = inflight_fn
        if max_inflight is not None:
            self._max_inflight = max(0, int(max_inflight))

    # ── 母单入口（NT 路由）───────────────────────────────────────────────

    def _resolve_params(self, order: Order) -> dict[str, Any] | None:
        """母单切片参数来源（默认原样透传 ``exec_algorithm_params``）.

        生产 live 路径（BridgeActor 投影的全量参数）零变化；回测专用子类
        :class:`my_trader_pkg.execution.twap_exec.TWAPExecAlgorithm` 覆写本钩子
        补缺省切片参数，避免把回测缺省逻辑写进 A 股实盘算法本体。
        """
        return order.exec_algorithm_params

    def on_order(self, order: Order) -> None:
        """接收带 ``exec_algorithm_id=ASHARE_EXEC`` 的母单（system hook）."""
        params = self._resolve_params(order) or {}
        missing = [k for k in _PARAM_KEYS if k not in params]
        if missing:
            self.log.error(f"ASHARE_EXEC 母单参数缺失 {missing}: {order.client_order_id}")
            return

        try:
            algo_type = str(params["algo_type"]).upper()
            symbol = str(params["symbol"] or "").strip().upper()
            side = str(params["side"]).upper()
            total_qty = int(params["total_qty"])
            slices = max(2, int(params["slices"]))
            duration_sec = max(60, int(params["duration_sec"]))
            display_qty = max(100, int(params["display_qty"]))
            _pl = params.get("price_limit")
            price_limit = float(_pl) if _pl is not None else None
            algo_id = str(params["algo_id"] or order.client_order_id.value)
        except (TypeError, ValueError) as e:
            self.log.error(f"ASHARE_EXEC 母单参数非法: {e} coid={order.client_order_id}")
            return

        state = _AlgoState(
            algo_id=algo_id,
            algo_type=algo_type,
            symbol=symbol,
            side=side,
            total_qty=total_qty,
            slices=slices,
            duration_sec=duration_sec,
            display_qty=display_qty,
            price_limit=price_limit,
        )
        # G6-1: deadline = 启动时刻 + duration。⚠️ 单位纪律(增量审计 MF-1):
        # NT 1.231 ``clock.timestamp()`` 返回**秒**、``timestamp_ns()`` 返回纳秒
        # (LiveClock/TestClock 同口径) —— 两侧必须统一用 timestamp_ns, 混用会让
        # deadline 漂移 ~57,000 年(修复 inert, 实证见独立审计)。
        clock = self.clock
        # 组件未注册到 trader 时基类属性为 None（裸实例/测试替身会显式注入替身），
        # 此处窄化仅为类型收口；运行时语义与原先属性访问一致。
        assert clock is not None
        state.deadline_ts_ns = float(clock.timestamp_ns()) + duration_sec * 1_000_000_000.0
        self._states[order.client_order_id] = state

        interval = max(1.0, duration_sec / slices)
        clock.set_timer(
            name=order.client_order_id.value,
            interval=timedelta(seconds=interval),
            callback=self.on_time_event,
        )
        self.log.info(
            f"ASHARE_EXEC started {algo_type} {algo_id} {side} {symbol} qty={total_qty}",
        )
        # 立即提交第一片（与历史行为一致：首片不等 interval）
        self._submit_slice(order, state)

    def on_time_event(self, event: Any) -> None:
        """计时器回调（system hook）."""
        primary_coid = ClientOrderId(event.name)
        cache = self.cache
        assert cache is not None  # 计时器回调只可能来自已注册组件
        primary = cache.order(primary_coid)
        state = self._states.get(primary_coid)
        if primary is None or state is None:
            return
        if state.stopped:
            # G6-3 (执行域审计 2026-09-15): STOPPED 后的收尾核验 —— 扫描残留
            # 活体子单（撤单被柜方拒绝 / stop 扫描与切片提交的竞态），有则重发
            # 撤单；全部终态才撤计时器。旧实现 stop 即撤计时器 + fire-and-forget
            # 撤单，拒撤无重试无告警，GTC 子单留在场内继续被动成交而进度冻结。
            self._reap_residual_children(primary_coid, state)
            return
        # G6-1 (执行域审计 2026-09-15): duration 硬收口 —— 无价（停牌/盘后/
        # 未订阅/NaN 价）时跳片分支会让计时器永续空转、状态恒 RUNNING、每 tick
        # 一次 DB upsert+IPC 广播直到进程重启。到点强制 STOPPED（残量入 error，
        # 在场子单交由 G6-3 收尾核验/人工处置，不强撤）。防御式读取：测试替身
        # 状态/clock 缺席时按「无 deadline」跳过（与旧行为等价）。
        _deadline_ns = float(getattr(state, "deadline_ts_ns", 0.0) or 0.0)
        if _deadline_ns:
            try:
                # MF-1: 与赋值侧同单位 —— 统一 timestamp_ns()（纳秒）。
                clock = self.clock
                assert clock is not None
                _now_ns = float(clock.timestamp_ns())
            except Exception:
                _now_ns = 0.0
            if _now_ns and _now_ns >= _deadline_ns:
                state.stopped = True
                _residual = state.total_qty - state.filled_qty
                state.error = (state.error or "") + (
                    f" deadline exceeded after {state.duration_sec}s "
                    f"(submitted={state.submitted_qty} filled={state.filled_qty} residual={_residual})"
                )
                state.error = state.error[-200:]
                self._emit(state, {"status": "STOPPED", "error": state.error})
                self._reap_residual_children(primary_coid, state)
                return
        if primary.is_closed:
            self._finalize(primary_coid, state)
            return
        if state.paused:
            return  # 暂停期间不切片（计时器继续，恢复后下一 tick 补上）
        if state.submit_done:
            # R8-G4-K-RELIAB-01：提交完成后子单全部终态而未满量 → 残腿如实
            # 收口（STOPPED + 残量入 error + 撤计时器），不再悬挂 SUBMITTED
            # 让计时器空转到进程重启。残量是否补发属交易行为决策，登记裁决，
            # 不在本修范围。
            if self._children_all_terminal(primary_coid):
                if state.filled_qty >= state.total_qty:
                    return  # 成交侧满量收口由 on_order_filled 处理
                state.stopped = True
                residual = state.total_qty - state.filled_qty
                state.error = (state.error or "") + (
                    f" residual {residual} unfilled after children terminal"
                )
                state.error = state.error[-200:]
                self._emit(state, {"status": "STOPPED", "error": state.error})
                self.complete_sequence(primary_coid)
            return
        self._submit_slice(primary, state)

    def _children_all_terminal(self, primary_coid: ClientOrderId) -> bool:
        """本母单全部子单是否已到终态（缓存缺失/仍在途 → False，宁等勿误收）."""
        cache = self.cache
        assert cache is not None
        found = False
        for child_coid, parent in self._child_primary.items():
            if parent != primary_coid:
                continue
            found = True
            child = cache.order(child_coid)
            if child is None or child.is_active_local:
                return False
        return found

    # ── 子单事件（NT 自动路由）────────────────────────────────────────────

    def on_order_filled(self, event: OrderFilled) -> None:
        """子单成交 → 累加 filled_qty，满量置 DONE."""
        primary_coid = self._child_primary.get(event.client_order_id)
        if primary_coid is None:
            return
        state = self._states.get(primary_coid)
        if state is None:
            return
        if state.stopped:
            # G6-3 (执行域审计 2026-09-15): STOPPED 后子单仍可能成交（撤单被拒/
            # 竞态在场）—— 进度如实累计并回投，不再冻结在停止时刻（旧实现让
            # 用户以为已停、实际敞口继续被动变化）。终态保持 STOPPED 不翻 DONE。
            state.filled_qty += int(event.last_qty)
            self._emit(state, {"filled_qty": state.filled_qty, "status": "STOPPED"})
            return
        state.filled_qty += int(event.last_qty)
        self._emit(state, {"filled_qty": state.filled_qty})
        if state.filled_qty >= state.total_qty:
            state.stopped = True  # 终态
            self._emit(state, {"status": "DONE"})
            self.complete_sequence(primary_coid)

    def _log_error_safe(self, msg: str) -> None:
        """G6-3: 未注册引擎的裸实例（测试替身）无 logger 时的安全日志."""
        _log = getattr(self, "log", None)
        if _log is None:
            return
        with contextlib.suppress(Exception):
            _log.error(msg)

    def on_order_cancel_rejected(self, event: Any) -> None:
        """G6-3 (执行域审计 2026-09-15): 子单撤单被柜方拒绝 —— CRITICAL 告警 + 状态留痕.

        旧实现继承基类空实现：撤单被拒（撮合中订单撤单可失败，见
        docs/xttrader.md cancel_order_stock 返回口径）完全静默，子单留在场内
        继续成交。此处留痕 + 计入 state.error；重发撤单由 _reap_residual_children
        在后续计时器 tick 兜底。
        """
        event_coid = getattr(event, "client_order_id", None)
        if event_coid is None:
            return
        primary_coid = self._child_primary.get(event_coid)
        if primary_coid is None:
            return
        state = self._states.get(primary_coid)
        if state is None:
            return
        _reason = getattr(getattr(event, "reason", None), "value", "") or ""
        state.error = (state.error or "") + f" child cancel rejected: {_reason}".strip()
        state.error = state.error[-200:]
        self._log_error_safe(
            f"ASHARE_EXEC 子单撤单被拒 (母单 {primary_coid.value}): reason={_reason!r} "
            "—— 子单留在场内可能继续成交, 将于下一计时 tick 重发撤单"
        )
        self._emit(state, {"error": state.error})

    def on_order_rejected(self, event: Any) -> None:
        """子单被柜台拒绝后的异步状态回写。

        ``ExecutionAlgorithm`` 基类对该回调是空实现。若不在这里收口，
        ``submit_order`` 返回成功但随后收到 ``OrderRejected`` 时，算法仍会
        保持 RUNNING/SUBMITTED，进度消费者看不到拒单原因，母单也可能继续
        按计时器提交切片。拒单是终态：停止母单新增切片并回投明确的
        ``REJECTED`` 状态；活跃的其它子单由后续 ``on_time_event`` 的残腿
        回收逻辑处理。
        """
        self._handle_child_order_rejection(event, kind="rejected")

    def on_order_denied(self, event: Any) -> None:
        """风控/装配层异步拒绝（``OrderDenied``）的同口径回写。"""
        self._handle_child_order_rejection(event, kind="denied")

    def _handle_child_order_rejection(self, event: Any, *, kind: str) -> None:
        """将拒单/拒绝事件映射到母单并幂等收口。"""
        event_coid = getattr(event, "client_order_id", None)
        if event_coid is None:
            return
        # 正常路径是子单映射；母单在 on_order 后收到拒单时也应可收口。
        is_child = event_coid in self._child_primary
        primary_coid = self._child_primary.get(event_coid, event_coid)
        state = self._states.get(primary_coid)
        if state is None or state.stopped:
            return
        reason_obj = getattr(event, "reason", None)
        reason = getattr(reason_obj, "value", reason_obj)
        if reason is None or not str(reason).strip():
            reason = getattr(event, "message", "") or getattr(event, "error_msg", "") or "unknown"
        state.stopped = True
        order_kind = "child" if is_child else "parent"
        state.error = (
            (state.error or "") + f" {order_kind} order {kind}: {str(reason).strip()}"
        ).strip()
        state.error = state.error[-200:]
        self._emit(state, {"status": "REJECTED", "error": state.error})

    # ── 控制面（IPC pause/resume/stop 转发）───────────────────────────────

    def pause(self, primary_coid: ClientOrderId) -> bool:
        state = self._states.get(primary_coid)
        if state is None or state.stopped or state.paused:
            return False
        state.paused = True
        return True

    @overload
    def resume(self, primary_coid: ClientOrderId) -> bool: ...

    @overload
    def resume(self) -> None: ...

    def resume(self, *args: Any, **kwargs: Any) -> bool | None:
        """恢复单个母单的切片（控制面）或转发 NT 组件生命周期恢复（system hook）.

        基类 ``ExecutionAlgorithm.resume()`` 是 Component 生命周期钩子（无参、返回
        None）；本类控制面沿用历史 ``resume(primary_coid) -> bool`` 形状（IPC
        cmd_algo_resume 经 xtquant_algo_bridge 投影）。两者按「是否传参」区分：
        传参走母单状态机（返回是否真正恢复），无参转发基类钩子。运行时对既有的
        带参调用语义零变化。
        """
        if args or kwargs:
            primary_coid: ClientOrderId = args[0] if args else kwargs["primary_coid"]
            state = self._states.get(primary_coid)
            if state is None or state.stopped or not state.paused:
                return False
            state.paused = False
            return True
        super().resume()
        return None

    def stop_algo(self, primary_coid: ClientOrderId) -> bool:
        state = self._states.get(primary_coid)
        if state is None or state.stopped:
            return True  # 幂等 noop（与历史 control stop 语义一致）
        state.stopped = True
        self._emit(state, {"status": "STOPPED"})
        # G6-3 (执行域审计 2026-09-15): 撤子单不再 fire-and-forget + 立即撤
        # 计时器 —— 经 _reap_residual_children 扫描/重发撤单，全部子单终态才
        # 撤计时器（拒撤/竞态残留子单由后续 tick 兜底重发）。
        self._reap_residual_children(primary_coid, state)
        return True

    def _reap_residual_children(self, primary_coid: ClientOrderId, state: _AlgoState) -> int:
        """G6-3: STOPPED/deadline 收口后扫描残留活体子单并重发撤单.

        全部子单终态 → 撤计时器收口；仍有活体 → 对非「待撤中」子单重发撤单
        （is_pending_cancel 的不重复发，防刷柜台）。每 tick 静默重试（告警已在
        on_order_cancel_rejected / 撤单异常处留痕，避免进度广播刷屏）。

        Returns
        -------
        int
            本次扫描见到的**仍活体**子单数（调用方用于 error 文案留痕；
            ``0`` 表示已撤计时器收口）。
        """
        active = 0
        for child_coid, parent in list(self._child_primary.items()):
            if parent != primary_coid:
                continue
            cache = self.cache
            # 有子单映射 ⇒ 组件必已注册（子单只能来自已注册实例的 spawn）；
            # 无子单的裸实例/测试替身路径照旧不触碰 cache（历史语义）。
            assert cache is not None
            child = cache.order(child_coid)
            # 1.231 的 is_active_local 为 property（原 is_active_local_c() 已移除）
            if child is None or not child.is_active_local:
                continue
            active += 1
            if getattr(child, "is_pending_cancel", False):
                continue  # 撤单在途, 不重复发
            try:
                self.cancel_order(child)
            except Exception as e:
                self._log_error_safe(f"ASHARE_EXEC 重发撤子单失败 (母单 {primary_coid.value}): {e}")
        if active == 0:
            self.complete_sequence(primary_coid)
        return active

    # ── 内部：切片与定价（A 股规则）───────────────────────────────────────

    def complete_sequence(self, primary_coid: ClientOrderId) -> None:
        """结束一个母单的切片序列：取消计时器（与 NT TWAP 示例同语义）."""
        clock = self.clock
        assert clock is not None
        if primary_coid.value in clock.timer_names():
            clock.cancel_timer(primary_coid.value)

    def _lot(self, symbol: str) -> int:
        if self._lot_size_fn is None:
            return 100
        try:
            lot = int(self._lot_size_fn(symbol))
        except Exception as e:
            logger.warning(
                "算法 %s: lot_size_fn 查询失败, 退化 100 (%s)", self.exec_algorithm_id, e
            )
            return 100
        return lot if lot > 0 else 100

    def _round_to_lot(self, qty: int, symbol: str) -> int:
        lot = self._lot(symbol)
        return (int(qty) // lot) * lot

    def _slice_qty(self, primary: Order, state: _AlgoState, is_last: bool) -> int:
        """计算当前片目标数量（与历史 _slice_qty 语义一致）."""
        remaining = int(primary.leaves_qty)
        if remaining <= 0:
            return 0
        lot = self._lot(state.symbol)
        if state.algo_type == "VWAP":
            w = _vwap_weights(state.slices)
            i = min(state.slice_index, len(w) - 1)
            qty = max(lot, round(state.total_qty * w[i] / lot) * lot)
            if is_last:
                qty = remaining
        elif state.algo_type in ("ICEBERG", "POV"):
            # POV 历史实现与 ICEBERG 同语义（预设 display_qty 切片，无成交量跟踪）
            qty = state.display_qty
            if is_last or remaining <= state.display_qty:
                qty = remaining
        else:  # TWAP
            qty = int(state.total_qty / state.slices / lot) * lot
            if is_last:
                qty = remaining
        # 末片 odd-lot：SELL 允许零股清仓；BUY 非法残量不得发出。
        # D3（申报数量契约差集审计 2026-09-28）：BUY 子单合法性按申报口径
        # 权威 validate_a_share_buy_lot 判定（STAR ≥200 后 1 股递增 / 主板
        # 100 整倍 / CB 10 张）—— 残量 1..199（或非整百）的 BUY 尾片必被通道
        # 闸拒，发出只是烧一次 spawn/coid/审计并让母单悬滞；跳过（返回 0）
        # → _submit_slice 走 _finalize 以 STOPPED 残量诚实收口。旧执行器
        # algo_executor._slice_qty 有「BUY 残量<lot 返回 0」守卫（但其 <lot
        # 判据对主板非整百残量漏拦），NT 迁移时丢失 —— 此处按权威口径找回。
        if qty < lot:
            qty = lot  # TWAP/VWAP 基片计算不足一手 → 抬到一手（历史语义）
        planned = min(remaining, qty)
        if planned < lot and state.side == "SELL":
            # SELL 零股尾量合法（余额不足 200 可一次性申报卖出），照发
            return planned
        if state.side == "BUY":
            from my_trader_pkg.adapters.xtquant.xttrader_converter import (
                validate_a_share_buy_lot,
            )

            _ok, _ = validate_a_share_buy_lot(state.symbol, planned)
            if not _ok:
                return 0
        # T15（2026-09-28）：子单（spawn 均为限价单）不超科创板单笔申报上限
        # 100,000 —— 母单总量可超上限（产品能力），拆后每笔 ≤ 上限。
        cap = max_submit_qty(state.symbol, "limit")
        if cap is not None and planned > cap:
            planned = cap
        return planned

    def _resolve_price(self, state: _AlgoState) -> float | None:
        """价格保护 + 涨跌停跳片（与历史 _resolve_price 语义一致）."""
        if state.price_limit is not None:
            if not math.isfinite(state.price_limit) or state.price_limit <= 0:
                return None
            return state.price_limit
        if self._quote_fn is None:
            return None
        q = self._quote_fn(state.symbol)
        if not q:
            return None
        last = q.get("last_price")
        if last is None:
            return None
        try:
            val = float(last)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(val) or val <= 0:
            return None
        # M-10: 涨跌停防护 —— 最新价触及涨停/跌停时跳过该切片
        for key in ("upper_limit", "lower_limit"):
            limit = q.get(key)
            if limit is None:
                continue
            try:
                lv = float(limit)
            except (TypeError, ValueError) as e:
                # 涨跌停价解析失败不能静默吞（否则把「无有效涨跌停数据」伪装成
                # 「该方向无防护」）—— 记警告后跳过该方向校验，保持历史语义。
                logger.warning(
                    "算法 %s: 涨跌停价解析失败, 跳过 %s 校验 (%s): %s",
                    self.exec_algorithm_id,
                    key,
                    limit,
                    e,
                )
                continue
            if math.isfinite(lv) and lv > 0 and abs(val - lv) < 0.001:
                return None
        return val

    def _submit_slice(self, primary: Order, state: _AlgoState) -> None:
        if state.stopped or state.submit_done:
            return
        is_last = state.slice_index >= state.slices - 1
        qty = self._slice_qty(primary, state, is_last)
        if qty <= 0:
            self._finalize(primary.client_order_id, state)
            return

        # C2-R 在途节流：满则推迟至下一 tick（不丢量，不推进索引）
        if self._inflight_fn is not None:
            try:
                inflight = int(self._inflight_fn(state.symbol, state.side))
            except Exception as e:
                self.log.warning(f"在途数查询失败，跳过节流: {e}")
                inflight = 0
            if inflight >= self._max_inflight:
                return

        price = self._resolve_price(state)
        cache = self.cache
        assert cache is not None
        instrument = cache.instrument(primary.instrument_id)
        if instrument is None:
            state.stopped = True
            self._emit(state, {"status": "STOPPED", "error": "instrument not found"})
            return
        if price is None:
            # 无价（缺行情/涨跌停）：跳过该片但推进索引（历史语义）。
            # 切片耗尽仍有余额时**不再同步递归重试**——计时器下一 tick 自然
            # 重试（盲核审计 P1：递归在无行情/封板标的会同一 tick 无限递归至
            # RecursionError，且 error 字符串无界增长）；error 尾部截断防跨
            # tick 无限累积。
            state.slice_index += 1
            state.error = (state.error or "") + f" slice#{state.slice_index - 1}_failed"
            state.error = state.error[-200:]
            self._emit(state, {"error": state.error})
            return

        child = self.spawn_limit(
            primary=primary,
            quantity=instrument.make_qty(qty),
            price=Price(price, instrument.price_precision),
            time_in_force=TimeInForce.GTC,
            # 末片不减母单余额: NT 禁止把母单量减到 0 (OrderUpdated quantity
            # 必须为正), 母单以剩余量留在缓存中作为算法簿记。
            reduce_primary=int(primary.leaves_qty) > qty,
        )
        # R8-G4-K-RELIAB-03：先登记子单→母单映射再提交 —— submit_order 在
        # sim/paper 撮合下可能同调用栈同步回投 OrderFilled，晚注册会丢首笔
        # 成交（on_order_filled 反查 _child_primary 得 None）。
        self._child_primary[child.client_order_id] = primary.client_order_id
        self.submit_order(child)
        state.submitted_qty += qty
        state.child_count += 1
        state.slice_index += 1
        self._emit(
            state,
            {"submitted_qty": state.submitted_qty, "child_count": state.child_count},
        )
        if state.submitted_qty >= state.total_qty:
            # 盲核审计 P2：DONE 只由成交侧满量触发（on_order_filled），提交侧
            # 满量仅置「提交完成/等待成交」中间态——末片被拒/未成交时不再被
            # 误投影为 DONE，filled_qty 也不因 stopped 提前冻结。
            state.submit_done = True
            if not state.stopped:
                # 同栈回投（R8-G4-K-RELIAB-03 修复后映射先注册）可能已在
                # submit_order 调用栈内满量收口 DONE —— 此时不得再回写
                # SUBMITTED 覆盖终态。
                self._emit(state, {"status": "SUBMITTED", "submitted_qty": state.submitted_qty})

    def _finalize(self, primary_coid: ClientOrderId, state: _AlgoState) -> None:
        """切片循环收尾：余额无法切片（<lot 等）→ STOPPED 终态.

        注意：提交满量不再走本函数置 DONE（盲核审计 P2 + G6-5 执行域审计
        2026-09-15 清偿残留）——DONE 由成交侧 on_order_filled 满量触发，
        提交满量仅置 SUBMITTED 中间态（_submit_slice 内）。

        2026-09-29（第四批独立审计 Q4-1，P1）：旧实现无条件
        ``complete_sequence`` 直接撤计时器 —— 而 D3 新增的「BUY 非法残量返回 0」
        路径会带着**仍在场的 GTC 子单**走到这里（687@10 实测 tick0-2 已 spawn
        3 笔 200，tick3 残量 87 非法 → 0），计时器一撤就再无人调用
        ``_reap_residual_children``：活体子单永不撤、STOPPED 终态与实际敞口
        不一致，且 ``stop_algo`` 对 ``stopped`` 幂等短路也补不回来（G6-3 的
        「全部子单终态才撤计时器」不变量被绕过）。现与 deadline/stop 路径同型：
        交 ``_reap_residual_children`` 收口 —— 仍有活体则重发撤单并保留计时器，
        由后续 tick 兜底；全部终态才撤计时器。
        """
        if state.stopped:
            return
        state.stopped = True
        # 先收口在途子单（返回仍活体数）再广播 STOPPED —— error 文案一次成型，
        # 含 residual/inflight 两个可对账读数。
        _inflight = self._reap_residual_children(primary_coid, state)
        residual = state.total_qty - state.filled_qty
        state.error = (state.error or "") + (
            f" slices exhausted with unfilled remainder (submitted={state.submitted_qty}"
            f" filled={state.filled_qty} residual={residual} inflight={_inflight})"
        )
        state.error = state.error[-200:]
        self._emit(state, {"status": "STOPPED", "error": state.error})
        if _inflight:
            self._log_error_safe(
                f"ASHARE_EXEC 收口后仍有 {_inflight} 笔活体子单 (母单 {primary_coid.value})"
                " —— 已重发撤单, 后续 tick 兜底"
            )

    def _emit(self, state: _AlgoState, updates: dict[str, Any]) -> None:
        if self._progress_cb is None:
            return
        try:
            self._progress_cb(state.algo_id, updates)
        except Exception as e:  # 投影层异常不阻断算法
            self.log.warning(f"progress_cb 失败 algo_id={state.algo_id}: {e}")
