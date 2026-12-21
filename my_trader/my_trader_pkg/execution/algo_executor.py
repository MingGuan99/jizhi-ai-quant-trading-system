"""算法订单执行器（TWAP / VWAP / ICEBERG / POV）

设计：
    单一 :class:`AlgoExecutor` 进程内对象，按 algo_id 维护一组独立的算法子任务.
    每个任务由前端通过 IPC 命令 ``cmd_algo_start`` 创建，``cmd_algo_pause/resume/stop``
    控制；进程内用 asyncio 协程驱动子单提交.

子单：通过 ``submit_order_callback``（由 run.py 注入）把子单转交给现有的
``ExecutionClient`` 或 dry-run mock.前端持续轮询 ``GET /api/algo/orders``
得到当前进度（``filled_qty / child_count / status``）.

公平性 & 安全：
    - 全部状态用 ``asyncio.Lock`` 保护；任何控制命令（pause/resume/stop）
      通过 :class:`asyncio.Event` 实现非破坏性中断.
    - 价格保护：``price_limit`` 优先，无则用 ``last_price`` 兜底；缺行情时跳过该 slice.
    - 重启即丢：算法状态不持久化，策略层自身的持久化保证已提交的子单仍在簿.

接入：
    >>> executor = AlgoExecutor(submit_order_cb=...)
    >>> dispatcher.register_algo_executor(executor)  # 见 bridge_actor.py
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.errors import AlgoExecutorError
from my_trader_pkg.engine.persistence import AlgoOrderRepo

logger = logging.getLogger(__name__)

AlgoType = Literal["TWAP", "VWAP", "ICEBERG", "POV"]
AlgoStatus = Literal["RUNNING", "PAUSED", "STOPPED", "DONE"]
SubmitCallback = Callable[..., Awaitable[bool | dict[str, Any]] | bool | dict[str, Any]]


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
class AlgoOrder:
    id: str
    type: AlgoType
    symbol: str
    side: str  # "BUY" | "SELL"
    total_qty: int
    slices: int
    duration_sec: int
    display_qty: int
    price_limit: float | None
    notes: str
    started_at_ms: int
    ends_at_ms: int

    filled_qty: int = 0
    submitted_qty: int = 0
    child_count: int = 0
    status: AlgoStatus = "RUNNING"
    error: str | None = None

    _resume_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    _stop_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False)

    # C5 (2026-09-15): 终态登记时刻 —— 超保留窗(1h, 迟到回报归属窗口)后由
    # _maybe_sweep_terminal_orders 清出 _orders/_tasks/_child_to_algo, 长驻引擎
    # 算法单对象不再无界累积。
    finished_at_ms: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "type": self.type,
            "symbol": self.symbol,
            "side": self.side,
            "total_qty": self.total_qty,
            "filled_qty": self.filled_qty,
            "submitted_qty": self.submitted_qty,
            "child_count": self.child_count,
            "slices": self.slices,
            "duration_sec": self.duration_sec,
            "display_qty": self.display_qty,
            "price_limit": self.price_limit,
            "status": self.status,
            "started_at": self.started_at_ms,
            "ends_at": self.ends_at_ms,
            "notes": self.notes,
            "error": self.error,
        }


class AlgoExecutorInitializationError(AlgoExecutorError):
    """AlgoExecutor 初始化失败.

    当构造函数缺少必需的 ``submit_order_cb`` 回调函数时抛出.
    该回调是算法执行器将子单提交给现有 :class:`ExecutionClient` 或
    dry-run mock 的唯一通道.

    正确用法::

        executor = AlgoExecutor(submit_order_cb=my_submit_callback)

    其中 ``my_submit_callback`` 的签名必须为::

        async def cb(symbol: str, side: str, quantity: int, price: float | None) -> bool
    """


class AlgoExecutor:
    """所有进行中算法单的运行宿主.

    ``submit_order_cb`` 签名：
        ``async def cb(symbol: str, side: str, quantity: int, price: float | None) -> dict``
    返回值必须包含 ``client_order_id`` 字段（由 ExecutionClient.submit_limit_order /
    submit_market_order 返回）.

    可由 ``CommandDispatcher`` 调用 :meth:`start` / :meth:`control` / :meth:`list_orders`.

    成交注入：
        ``on_fill(client_order_id, filled_qty, trade_id="")`` 由
        ExecutionClient.handle_trade_report 调用，根据子单 client_order_id 反查
        algo_id 并累加 filled_qty.调用方应当传入 trade_id（回报唯一标识），
        否则不做去重直接累加——基于 (coid, qty) 的伪去重无法区分「真重放」与
        「合法相同 qty 的 partial fill」.正常路径上 execution_reporter 已用
        (coid, trade_id) 去重，此处不会收到真重放.
    """

    def __init__(
        self,
        submit_order_cb: SubmitCallback | None = None,
        *,
        get_quote_cb: Callable[[str], dict[str, Any] | None] | None = None,
        publish_event_cb: Callable[[dict[str, Any]], None] | None = None,
        get_inflight_cb: Callable[[str, str], int] | None = None,
        lot_size_fn: Callable[[str], int] | None = None,
        max_inflight: int = 3,
        inflight_wait_timeout: float = 120.0,
        inflight_poll_interval: float = 1.0,
    ) -> None:
        if submit_order_cb is None:
            raise AlgoExecutorInitializationError(
                "submit_order_cb is required for AlgoExecutor. "
                "Provide a callable with signature: "
                "async def cb(symbol: str, side: str, quantity: int, price: float | None) -> dict"
            )
        self._submit = submit_order_cb
        self._get_quote = get_quote_cb
        self._publish = publish_event_cb
        # C2-R 切片节流：实盘下所有算法切片经 submit_limit_order 共用同一
        # _pending_count_by_key 计数键，SelfTrade guard 在计数超上限时拒单。
        # get_inflight_cb 让 _run 提交下一片前先读该计数、等在途切片消化。
        # 未接线（dry-run / 旧部署）时退化为不节流，行为与历史一致。
        self._get_inflight = get_inflight_cb
        # P1H-008: 标的整手数来源（主板 100 / 科创板 688 → 200）。接线后 _build_order
        # 拒绝非整手 total_qty/display_qty、_run 用整手取整后的量记账 submitted_qty，
        # 杜绝柜台静默向下取整致算法误判 DONE 而系统性欠成。未接线（dry-run/旧部署/
        # 测试未注入）时退化为不校验、按原量记账，行为与历史一致。
        self._lot_size_fn = lot_size_fn
        self._max_inflight = max(0, int(max_inflight))
        self._inflight_wait_timeout = max(0.0, float(inflight_wait_timeout))
        self._inflight_poll_interval = max(0.1, float(inflight_poll_interval))
        self._orders: dict[str, AlgoOrder] = {}
        self._tasks: dict[str, asyncio.Task] = {}
        self._lock = asyncio.Lock()
        # M-21 (2026-06-13): _state_lock is intentionally a threading.Lock,
        # not asyncio.Lock. It protects shared state (self._orders, self._child_to_algo,
        # AlgoOrder fields) that is accessed from BOTH synchronous callers
        # (on_fill, list_orders, get_order — called from ExecutionClient trade
        # report handlers and IPC dispatchers) and asynchronous callers
        # (start, control, _run coroutine). asyncio.Lock cannot be acquired
        # from synchronous code without a running event loop, which would
        # deadlock sync callers during startup/shutdown or when called from
        # non-asyncio threads. The lock is held only briefly (dict
        # reads/writes, attribute updates), so it never blocks the event loop
        # for meaningful durations.
        self._state_lock = threading.Lock()
        self._child_to_algo: dict[str, str] = {}
        # A-4 (2026-09-15): _emit 落库失败计数 —— 旧实现仅 debug 级日志，
        # 生产日志级别下进度持久化丢失完全不可见；计数供健康探针/巡检读取。
        self.persist_fail_count = 0
        # B5 (2026-09-15): 同窗 fill 暂存 —— submit await 期间柜台极速回报,
        # _child_to_algo[coid] 尚未登记时成交先入此缓冲, 映射登记后立即重放;
        # maxlen 限容 (非算法单流全量过 on_fill 也不爆内存).
        self._orphan_fills: deque[tuple[str, int, str]] = deque(maxlen=300)
        # B6 (2026-09-15): 事件循环引用 —— start() 时绑定; on_fill 从柜台回调
        # 线程直达时, asyncio.Event.set 经 call_soon_threadsafe 转发 (跨线程
        # 直接 set 不写 self-pipe, 等待方可能挂死到超时).
        self._loop: asyncio.AbstractEventLoop | None = None
        # C5 (2026-09-15): 终态清扫保留窗 (1h) —— 与迟到回报归属窗口对齐.
        self._terminal_sweep_retention_ms = 3600_000

        # 启动时把上次运行残留的活跃算法标为 STOPPED：进程重启后我们没有
        # asyncio 任务可恢复、也不知道哪些子单已发哪些没发.继续跑会双重下单，
        # 比较安全的做法是显式标记停止 + 写错误，让用户在 UI 看到后决定是否重新创建.
        self._restore_and_mark_stopped()

    def _restore_and_mark_stopped(self) -> None:
        try:
            active = AlgoOrderRepo.load_active()
        except Exception as e:
            logger.warning(f"AlgoExecutor 恢复失败: {e}")
            return
        if not active:
            return
        now_ms = int(clock.wall_sec() * 1000)
        for algo_id, payload in active.items():
            submitted = int(payload.get("submitted_qty", 0))
            filled = int(payload.get("filled_qty", 0))
            total = int(payload.get("total_qty", 0))
            if filled >= total:
                payload["status"] = "DONE"
                payload["error"] = None
            elif submitted >= total:
                payload["status"] = "STOPPED"
                payload["error"] = (
                    "Engine restart detected — all slices submitted but not fully filled. "
                    "Check child order status manually."
                )
            else:
                payload["status"] = "STOPPED"
                payload["error"] = (
                    "Engine restart detected — child submission state lost. "
                    f"Progress: {filled}/{total} filled, {submitted}/{total} submitted. "
                    "Please re-create this algo if you want to continue."
                )
            payload["ends_at"] = now_ms
            try:
                AlgoOrderRepo.upsert(payload)
            except Exception as e:
                logger.debug(f"标记恢复状态失败 ({algo_id}): {e}")
        logger.warning(
            f"AlgoExecutor: 检测到 {len(active)} 个上次未结束的算法单，已根据进度标记恢复状态."
        )

    def configure_inflight_throttle(
        self,
        get_inflight_cb: Callable[[str, str], int],
        max_inflight: int,
    ) -> None:
        """接线切片节流（实盘 ``exec_client`` 解析后由 ``run_hft_engine`` 调用）.

        ``get_inflight_cb(symbol, side)`` 须返回该标的+方向当前已登记的未决子单
        数 —— 即 SelfTrade guard 读的同一 ``_pending_count_by_key`` 计数。接线后
        :meth:`_run` 在提交下一片前会等该计数回落到 ``max_inflight`` 以内。
        """
        self._get_inflight = get_inflight_cb
        self._max_inflight = max(0, int(max_inflight))

    def configure_lot_size(self, lot_size_fn: Callable[[str], int]) -> None:
        """接线标的整手数来源（实盘 ``exec_client`` 解析后由 ``run_hft_engine`` 调用）.

        ``lot_size_fn(symbol)`` 返回该标的整手数（主板 100 / 科创板 688 → 200）。
        接线后 :meth:`_build_order` 拒绝非整手 total_qty/display_qty、:meth:`_run`
        用整手取整后的量记账 submitted_qty（P1H-008）。未接线时行为与历史一致。
        """
        self._lot_size_fn = lot_size_fn

    def _round_to_lot(self, qty: int, symbol: str) -> int:
        """把数量向下取整到标的整手倍数（= 柜台收口 send_order_to_huaxin 实际受理量）.

        ``lot_size_fn`` 未接线时原样返回（向后兼容）；lot_size ≤ 0 或异常时不取整.
        """
        if self._lot_size_fn is None:
            return int(qty)
        try:
            lot = int(self._lot_size_fn(symbol))
        except Exception:
            return int(qty)
        if lot <= 0:
            return int(qty)
        return (int(qty) // lot) * lot

    # ------------------------------------------------------------------
    # 公共接口
    # ------------------------------------------------------------------
    async def start(self, payload: dict[str, Any]) -> dict[str, Any]:
        """处理 cmd_algo_start payload.返回 ack 字典."""
        try:
            order = self._build_order(payload)
        except ValueError as e:
            return {"success": False, "error": str(e)}
        # B6 (2026-09-15): 绑定宿主事件循环, on_fill 跨线程事件 set 经
        # call_soon_threadsafe 转发到本 loop.
        self._loop = asyncio.get_running_loop()

        async with self._lock:
            if order.id in self._orders:
                return {"success": False, "error": f"algo {order.id!r} already exists"}
            self._orders[order.id] = order
            order._resume_event.set()  # 启动即处于 RUNNING
            self._tasks[order.id] = asyncio.create_task(self._run(order), name=f"algo-{order.id}")

        self._emit(order)
        logger.info(
            "AlgoExecutor: started %s %s %s %s qty=%s",
            order.type,
            order.id,
            order.side,
            order.symbol,
            order.total_qty,
        )
        return {"success": True, "id": order.id}

    async def control(self, action: str, algo_id: str) -> dict[str, Any]:
        async with self._lock:
            order = self._orders.get(algo_id)
            if order is None:
                return {"success": False, "error": f"algo {algo_id!r} not found"}
            with self._state_lock:
                if action == "pause":
                    if order.status != "RUNNING":
                        return {
                            "success": False,
                            "error": f"can only pause RUNNING (current: {order.status})",
                        }
                    order.status = "PAUSED"
                    order._resume_event.clear()
                elif action == "resume":
                    if order.status != "PAUSED":
                        return {
                            "success": False,
                            "error": f"can only resume PAUSED (current: {order.status})",
                        }
                    order.status = "RUNNING"
                    order._resume_event.set()
                elif action == "stop":
                    if order.status in ("DONE", "STOPPED"):
                        return {"success": True, "id": algo_id, "noop": True}
                    order.status = "STOPPED"
                    order._stop_event.set()
                    order._resume_event.set()
                else:
                    return {"success": False, "error": f"invalid action: {action}"}

        self._emit(order)
        return {"success": True, "id": algo_id, "status": order.status}

    def list_orders(self) -> list[dict[str, Any]]:
        with self._state_lock:
            return [o.to_dict() for o in self._orders.values()]

    def get_order(self, algo_id: str) -> dict[str, Any] | None:
        with self._state_lock:
            order = self._orders.get(algo_id)
            return order.to_dict() if order else None

    async def shutdown(self) -> None:
        """优雅停止所有运行中算法."""
        async with self._lock:
            ids = list(self._orders.keys())
        for algo_id in ids:
            await self.control("stop", algo_id)
        tasks = [t for t in self._tasks.values() if not t.done()]
        if tasks:
            await asyncio.wait(tasks, timeout=3.0)
        async with self._lock:
            self._orders.clear()
            self._tasks.clear()
            self._child_to_algo.clear()

    def on_fill(
        self,
        client_order_id: str,
        filled_qty: int,
        trade_id: str = "",
    ) -> None:
        # C6 (2026-09-15): _emit (SQLite 落库 + publish) 移出 _state_lock 临界区
        # —— 锁内磁盘 IO 拉长临界区, 阻塞回调链/事件循环. 锁内只做内存记账,
        # emit 快照与事件置位留到锁外.
        emit_order: AlgoOrder | None = None
        done_events: tuple[asyncio.Event, asyncio.Event] | None = None
        with self._state_lock:
            algo_id = self._child_to_algo.get(client_order_id)
            if algo_id is None:
                # B5 (2026-09-15): 同窗 fill 暂存 —— submit await 期间映射未登记,
                # 成交先入有界缓冲, _submit_child 登记映射后立即重放, 不再静默丢.
                self._orphan_fills.append(
                    (str(client_order_id), filled_qty, str(trade_id) if trade_id else "")
                )
                return
            order = self._orders.get(algo_id)
            if order is None:
                self._child_to_algo.pop(client_order_id, None)
                return
            # 去重必须依赖一个不变量；filled_qty 作为增量本身可重复（两笔合法
            # 100 股的 partial fill 是常见场景），order.filled_qty 在事件被接受
            # 后立刻变化，单凭这两者无法构造稳定 key.唯一可靠的不变量是 trade_id
            # （回报里的唯一 fill 标识）：
            #   - 提供 trade_id：按 (coid, trade_id) 去重；
            #   - 未提供 trade_id：放弃去重直接累加，避免「broken-on-arrival」
            #     的伪去重让真重放穿过却把合法 partial 误丢.上游
            #     execution_reporter.handle_trade_report 已按 (coid, trade_id)
            #     做过一次 dedup，正常调用路径不会出现真重放.
            tid = str(trade_id) if trade_id else ""
            if tid:
                if not hasattr(order, "_seen_fills"):
                    order._seen_fills = set()  # type: ignore[attr-defined]
                fill_key = (str(client_order_id), tid)
                if fill_key in order._seen_fills:  # type: ignore[attr-defined]
                    logger.debug("AlgoExecutor: fill 去重 key=%s (已处理过)", fill_key)
                    return
                order._seen_fills.add(fill_key)  # type: ignore[attr-defined]
            order.filled_qty += filled_qty
            logger.info(
                "AlgoExecutor: fill injected algo=%s coid=%s filled_qty=%d total_filled=%d/%d",
                algo_id,
                client_order_id,
                filled_qty,
                order.filled_qty,
                order.total_qty,
            )
            emit_order = order
            if order.filled_qty >= order.total_qty and order.status not in ("DONE",):
                order.status = "DONE"
                done_events = (order._stop_event, order._resume_event)
                # audit/#275 M-03: algo 完成时 sweep 掉本 algo 所有子单条目;
                # 否则长期运行下 _child_to_algo 永不释放, 一天几千单累积内存膨胀.
                # 在 algo done 边界 sweep, 不影响 partial fill 期的 lookup.
                self._sweep_child_map_for_algo(algo_id)
        # 锁外: 落库/publish + 事件置位(线程安全) + 终态清扫
        if emit_order is not None:
            self._emit(emit_order)
        if done_events is not None:
            # B6 (2026-09-15): 跨线程事件 set 经 call_soon_threadsafe 转发
            # (asyncio.Event.set 从非 loop 线程直调不写 self-pipe, 等待方挂死).
            self._schedule_event_set(done_events[0])
            self._schedule_event_set(done_events[1])
            self._emit(emit_order)  # DONE 终态快照 (既有两次 emit 语义)
        self._maybe_sweep_terminal_orders()

    def _schedule_event_set(self, ev: asyncio.Event) -> None:
        """B6 (2026-09-15): 事件置位线程安全.

        on_fill 可能从柜台回调线程直达; asyncio.Event.set 跨线程直调存在
        Future.set_result 不经 self-pipe 唤醒的问题. 若当前不在宿主 loop 线程,
        经 call_soon_threadsafe 转发到 start() 绑定的 loop 执行.
        """
        loop = self._loop
        if loop is None:
            ev.set()
            return
        try:
            current = asyncio.get_running_loop()
        except RuntimeError:
            current = None
        if current is loop:
            ev.set()
        else:
            loop.call_soon_threadsafe(ev.set)

    def _maybe_sweep_terminal_orders(self) -> None:
        """C5 (2026-09-15): 终态订单超保留窗后清出内存表.

        旧实现仅 shutdown() 清空, 长驻引擎的 DONE/STOPPED 算法单对象
        (_orders/_tasks/_child_to_algo) 无界累积. 首见终态先登记
        finished_at_ms, 超保留窗 (1h, 与迟到回报归属窗口对齐) 后清扫.
        """
        now_ms = int(clock.wall_sec() * 1000)
        with self._state_lock:
            for algo_id in list(self._orders.keys()):
                order = self._orders.get(algo_id)
                if order is None or order.status not in ("DONE", "STOPPED"):
                    continue
                if order.finished_at_ms is None:
                    order.finished_at_ms = now_ms
                    continue
                if now_ms - order.finished_at_ms > self._terminal_sweep_retention_ms:
                    self._orders.pop(algo_id, None)
                    self._tasks.pop(algo_id, None)
                    self._sweep_child_map_for_algo(algo_id)

    def _sweep_child_map_for_algo(self, algo_id: str) -> None:
        """清掉 _child_to_algo 中所有指向给定 algo 的条目.

        audit/#275 M-03: 调用方持有 ``_state_lock`` 时安全 (本方法不再获取锁).
        若不持有, 由外部用 ``with self._state_lock:`` 包.
        """
        stale = [coid for coid, aid in self._child_to_algo.items() if aid == algo_id]
        for coid in stale:
            self._child_to_algo.pop(coid, None)

    # ------------------------------------------------------------------
    # 内部：构造 + 运行
    # ------------------------------------------------------------------
    def _build_order(self, payload: dict[str, Any]) -> AlgoOrder:
        algo = payload.get("algo") if "algo" in payload else payload
        if not isinstance(algo, dict):
            raise ValueError("payload missing 'algo' dict")
        algo_type = str(algo.get("type", "")).upper()
        if algo_type not in ("TWAP", "VWAP", "ICEBERG", "POV"):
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
        total_qty = int(algo.get("total_qty") or 0)
        if total_qty <= 0:
            raise ValueError("total_qty must > 0")
        slices = max(2, int(algo.get("slices") or 10))
        duration_sec = max(60, int(algo.get("duration_sec") or 1800))
        display_qty = max(100, int(algo.get("display_qty") or 100))
        # P1H-008（方向1）：入口侧拒绝非整手 total_qty/display_qty。A 股算法母单/切片
        # 量必须是标的整手（lot_size）倍数，否则柜台收口 send_order_to_huaxin 会静默
        # 向下取整（如 250→200），而算法按取整前量记账 → 误判 DONE、系统性欠成。
        # lot_size_fn 未接线（dry-run/测试）时跳过，保持向后兼容。
        if self._lot_size_fn is not None:
            try:
                _lot = int(self._lot_size_fn(symbol))
            except Exception as _lot_err:
                # P1-04 修复: lot_size_fn 已接线但调用异常时 fail-fast,
                # 不再静默跳过整手校验导致柜台取整欠成.
                raise ValueError(
                    f"无法获取 {symbol} 整手数 (lot_size_fn 异常): {_lot_err}"
                ) from _lot_err
            if _lot > 0:
                if total_qty % _lot != 0:
                    raise ValueError(
                        f"total_qty={total_qty} 非整手({_lot})倍数："
                        f"A 股算法单数量须为整手倍数，请规整到 {_lot} 的整数倍后重试"
                    )
                if display_qty % _lot != 0:
                    raise ValueError(
                        f"display_qty={display_qty} 非整手({_lot})倍数：须为 {_lot} 的整数倍"
                    )
        price_limit_raw = algo.get("price_limit")
        try:
            price_limit = float(price_limit_raw) if price_limit_raw is not None else None
        except (TypeError, ValueError):
            # C7 (2026-09-15): list/dict 等容器类型 float() 抛 TypeError, 逃出
            # start() 的 except ValueError 直达 IPC 分发层; 统一转 ValueError。
            raise ValueError(f"price_limit 非法: {price_limit_raw!r}") from None
        algo_id = str(algo.get("id") or f"{algo_type}-{uuid_hex()[:10]}")
        now_ms = int(clock.wall_sec() * 1000)
        return AlgoOrder(
            id=algo_id,
            type=algo_type,  # type: ignore[arg-type]
            symbol=symbol,
            side=side,
            total_qty=total_qty,
            slices=slices,
            duration_sec=duration_sec,
            display_qty=display_qty,
            price_limit=price_limit,
            notes=str(algo.get("notes") or "")[:200],
            started_at_ms=now_ms,
            ends_at_ms=now_ms + duration_sec * 1000,
        )

    async def _wait_pausable(self, order: AlgoOrder, seconds: float) -> None:
        """等 ``seconds`` 秒；期间被 pause 则挂起、被 stop 则尽快返回."""
        deadline = clock.monotonic_sec() + seconds
        while clock.monotonic_sec() < deadline:
            if order._stop_event.is_set():
                return
            if not order._resume_event.is_set():
                wakeup = asyncio.create_task(order._resume_event.wait())
                stop = asyncio.create_task(order._stop_event.wait())
                _, pending = await asyncio.wait({wakeup, stop}, return_when=asyncio.FIRST_COMPLETED)
                for p in pending:
                    p.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await p
                if order._stop_event.is_set():
                    return
                continue
            remaining = deadline - clock.monotonic_sec()
            if remaining <= 0:
                return
            try:
                await asyncio.wait_for(order._stop_event.wait(), timeout=remaining)
                return
            except TimeoutError:
                return

    async def _await_inflight_capacity(self, order: AlgoOrder) -> None:
        """C2-R 切片节流：等在途未决子单数回落到自成交上限内，再放行下一片.

        所有算法切片经 ``submit_limit_order`` 共用同一 ``_pending_count_by_key``
        计数；SelfTrade guard 在 ``pending_count > max_inflight`` 时拒单。若不节流，
        前 ``max_inflight + 1`` 片未及时成交时，后续切片会被算法自己顶高的计数
        误拒、算法提前 STOPPED 少成交。

        未接线 ``get_inflight_cb``（dry-run / 旧部署）时直接返回，不改变行为。
        等待可被 pause / stop 打断；超 ``inflight_wait_timeout`` 仍未腾出容量则
        放行（让该片照旧走风控，最坏被拒并标记失败，不致永久挂起）。
        """
        if self._get_inflight is None:
            return
        deadline = clock.monotonic_sec() + self._inflight_wait_timeout
        waited = False
        while True:
            if order._stop_event.is_set():
                return
            try:
                inflight = int(self._get_inflight(order.symbol, order.side))
            except Exception as e:
                logger.warning("AlgoExecutor: 在途数查询失败，跳过本次节流: %s", e)
                return
            # P2-20260525-02 FIX: 严格小于, 不是 <=. 放行后 _submit_child 会把 pending
            # 再 +1; 若在 inflight == max_inflight 时放行, submit 后 pending = max+1,
            # 正好触发 SelfTrade validator 的 `pending > max` 拒单 (见 order_validators
            # .validate_self_trade), 节流形同虚设. 严格小于确保 submit 后 pending 至多
            # == max_inflight, 不越线.
            if inflight < self._max_inflight:
                if waited:
                    logger.info(
                        "AlgoExecutor: algo=%s 在途切片已消化 (inflight=%d<%d)，放行下一片",
                        order.id,
                        inflight,
                        self._max_inflight,
                    )
                return
            if clock.monotonic_sec() >= deadline:
                logger.warning(
                    "AlgoExecutor: algo=%s 在途切片 %.0fs 内未回落到上限 "
                    "(inflight=%d>%d)，放行下一片（该片可能被自成交上限拒）",
                    order.id,
                    self._inflight_wait_timeout,
                    inflight,
                    self._max_inflight,
                )
                return
            waited = True
            await self._wait_pausable(order, self._inflight_poll_interval)

    def _slice_qty(self, order: AlgoOrder, idx: int) -> int:
        """根据算法类型计算第 idx 个切片的目标数量（向下取整手数）.

        audit v10 P1 (G): 硬编码 100 整百 → 改用 lot_size_fn(symbol).
        lot != 100 的标的(科创 200/北交 100/1000/500 等) 被柜台静默拒单,
        或者更糟:total_qty=200, lot=200, slices=4 → slice_qty=0 → 算法 0 单完成,
        系统性欠成. ICEBERG/POV 走 display_qty 不受切片层整手影响.
        """
        remaining = order.total_qty - order.submitted_qty
        if remaining <= 0:
            return 0
        # audit v10 P1 (G): 解析当前标的的整手数. 未接线时退化到 100
        # (向后兼容 dry-run / 测试场景).
        symbol = str(order.symbol) if order.symbol else ""
        lot = 100
        if self._lot_size_fn is not None and symbol:
            try:
                lot = int(self._lot_size_fn(symbol))
                if lot <= 0:
                    lot = 100
            except Exception as e:
                logger.warning(f"AlgoExecutor: lot_size_fn({symbol}) 异常, 退到默认 100: {e}")
                lot = 100
        is_last_slice = idx >= order.slices - 1
        if order.type == "VWAP":
            w = _vwap_weights(order.slices)
            i = min(idx, len(w) - 1)
            qty = max(lot, round(order.total_qty * w[i] / lot) * lot)
            if is_last_slice:
                qty = remaining
        elif order.type in ("ICEBERG", "POV"):
            qty = order.display_qty
            if is_last_slice or remaining <= order.display_qty:
                qty = remaining
        else:  # TWAP
            # audit v10 P1 (G): 切片量按 lot 整手对齐,不再硬编码 100
            qty = int(order.total_qty / order.slices / lot) * lot
            if is_last_slice:
                qty = remaining
        # 最后一片若 remaining < lot（A 股最小手数），允许小于 lot 的零碎量
        # 仅在 SELL 方向放行（odd-lot sell）。BUY 方向零股买单柜台必拒 ——
        # C8 (2026-09-15): 旧实现把 qty 抬到 lot 后 min(remaining, qty) 仍发
        # 零股; 改为跳过该片返回 0, 由 _run 终态如实 STOPPED (submitted<total)
        # 保留残量 (R8 G4 裁决: 残量不自动补发、不超量买入).
        if qty < lot:
            if is_last_slice and order.side.upper() == "SELL":
                return remaining
            if order.side.upper() == "BUY" and remaining < lot:
                return 0
            qty = lot
        return min(remaining, qty)

    def _resolve_price(self, order: AlgoOrder) -> float | None:
        if order.price_limit is not None:
            if not math.isfinite(order.price_limit) or order.price_limit <= 0:
                return None
            return order.price_limit
        if self._get_quote is None:
            return None
        q = self._get_quote(order.symbol)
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
        # M-10: 涨跌停防护 — 最新价触及涨停/跌停时跳过该切片，避免市价单追涨杀跌
        upper = q.get("upper_limit")
        lower = q.get("lower_limit")
        if upper is not None:
            try:
                if math.isfinite(float(upper)) and abs(val - float(upper)) < 0.001:
                    return None
            except (TypeError, ValueError):
                logger.debug("涨停价解析失败，跳过涨停防护: %r", upper, exc_info=True)
                pass
        if lower is not None:
            try:
                if (
                    math.isfinite(float(lower))
                    and float(lower) > 0
                    and abs(val - float(lower)) < 0.001
                ):
                    return None
            except (TypeError, ValueError):
                logger.debug("跌停价解析失败，跳过跌停防护: %r", lower, exc_info=True)
                pass
        return val

    async def _submit_child(
        self, symbol: str, side: str, qty: int, price: float | None, algo_id: str
    ) -> bool:
        try:
            result = self._submit(symbol=symbol, side=side, quantity=qty, price=price)
            if asyncio.iscoroutine(result):
                result = await result
            if isinstance(result, dict):
                coid = result.get("client_order_id")
                if coid:
                    pending_replay: list[tuple[str, int, str]] = []
                    with self._state_lock:
                        self._child_to_algo[str(coid)] = algo_id
                        # B5 (2026-09-15): 重放 submit await 窗口内暂存的同窗 fill
                        # —— 映射已登记, 经 on_fill 正常路径去重记账.
                        pending_replay = [f for f in self._orphan_fills if f[0] == str(coid)]
                        for f in pending_replay:
                            self._orphan_fills.remove(f)
                    for f in pending_replay:
                        self.on_fill(f[0], f[1], f[2])
                # B-16 清偿 (2026-09-14): 柜台真单必有 client_order_id ——
                # success=True 但无 coid 的 dict（如 [ALGO DRY-RUN] 分支 /
                # 裸 ack）不得计入 submitted_qty, 否则 UI 进度在涨、实盘一笔
                # 未发, 算法假绿 DONE。success 缺省值同步从 True 收紧为
                # False（旧 ``result.get("success", True)`` 对缺键 dict
                # fail-open）。回滚判据: 恢复 ``bool(result.get("success", True))``
                # 后, test_submit_child_success_without_coid_not_counted 必红。
                ok = bool(result.get("success", False)) and bool(coid)
            else:
                ok = bool(result)
            return ok
        except Exception as e:
            logger.warning("submit child order failed: %s", e)
            return False

    async def _run(self, order: AlgoOrder) -> None:
        try:
            interval = max(1.0, order.duration_sec / order.slices)
            for i in range(order.slices):
                if order._stop_event.is_set():
                    break
                # 等暂停态解除
                await order._resume_event.wait()
                if order._stop_event.is_set():
                    break

                qty = self._slice_qty(order, i)
                if qty <= 0:
                    break

                # C2-R：提交下一片前先等在途切片消化，避免多切片算法把
                # 自成交在途计数顶穿、后续切片被 SelfTrade guard 误拒。
                await self._await_inflight_capacity(order)
                if order._stop_event.is_set():
                    break

                price = self._resolve_price(order)
                ok = await self._submit_child(order.symbol, order.side, qty, price, order.id)
                if ok:
                    with self._state_lock:
                        # P1H-008（方向3）：按柜台**实际受理量**（整手取整后）记账，
                        # 而非取整前 qty。即使有非整手量漏过入口校验，submitted_qty 也
                        # 不会虚高到 total_qty → 不会误判 DONE，会续下或如实标 STOPPED。
                        order.submitted_qty += self._round_to_lot(qty, order.symbol)
                        order.child_count += 1
                else:
                    # 失败不计入 filled，但仍推进 child 索引避免死循环
                    # D-009: order.error 的读改写必须在 _state_lock 下进行，与本文件
                    # 其余 order.error / order.status 访问(submit 成功分支、终态收尾、
                    # CancelledError、异常处理路径)保持一致；否则与异常处理路径里
                    # `order.error = str(e)` 的并发写构成数据竞争。
                    with self._state_lock:
                        order.error = (order.error or "") + f" slice#{i}_failed"

                self._emit(order)
                if order.submitted_qty >= order.total_qty:
                    break
                await self._wait_pausable(order, interval)

            with self._state_lock:
                # R4-06-PY 修复(2026-06-12): 旧白名单只剔除 "STOPPED",
                # 但 AlgoStatus 含 "RUNNING"/"PAUSED"/"STOPPED"/"DONE".
                # DONE/PAUSED 是合法终态, 若被覆盖回 STOPPED 会丢失
                # 暂停/完成信息, 干扰前端 get_status 与审计流水.
                if order.status not in ("STOPPED", "DONE", "PAUSED"):
                    # R8 G4 裁决(2026-09-07): 算法单残腿**不自动补发** —— 未量终止
                    # (submitted<total)一律如实标 STOPPED 并保留残量与告警, 由人工
                    # 决断是否重新发起;禁止在引擎内静默续单(G4-K-RELIAB-01-余面)。
                    order.status = "DONE" if order.submitted_qty >= order.total_qty else "STOPPED"
        except asyncio.CancelledError:
            with self._state_lock:
                order.status = "STOPPED"
            self._emit(order)
            raise
        except Exception as e:
            logger.exception("AlgoExecutor: order %s crashed", order.id)
            with self._state_lock:
                order.error = str(e)
                order.status = "STOPPED"
        finally:
            self._emit(order)
            # audit/#275 M-03: STOPPED/异常 退出时**不** sweep _child_to_algo —
            # 已发出但未成交的子单可能仍有迟到 fill 回报, sweep 会丢回报且破坏
            # "stop 后接迟到 fill" 语义 (见 test_on_fill_auto_done_when_fully_filled).
            # 内存释放由 on_fill DONE 路径 (filled_qty >= total_qty) 的 sweep 接管.

    def _emit(self, order: AlgoOrder) -> None:
        d = order.to_dict()
        try:
            AlgoOrderRepo.upsert(d)
        except Exception as e:
            # A-4 (2026-09-15): 进度落库失败旧实现仅 logger.debug —— 实盘算法单
            # 在飞时 DB 停留旧快照、重启恢复与审计流水失真且零告警。升级
            # warning（带 order_id）+ 累计 persist_fail_count，不打断 publish 链路
            # （内存态仍正确，UI 实时事件优先）。
            with self._state_lock:
                self.persist_fail_count += 1
                fails = self.persist_fail_count
            logger.warning(
                "AlgoExecutor: persist failed (order_id=%s, fail_count=%d): %s",
                order.id,
                fails,
                e,
            )
        if self._publish is None:
            return
        try:
            self._publish(d)
        except Exception as e:
            logger.warning("AlgoExecutor: publish event failed: %s", e)
