"""隔夜预埋单模块

允许交易员在盘后设置次日开盘自动下单的预埋单.
预埋单持久化到 SQLite（通过 persistence.py 的连接池），次日 09:25:00 CST
自动提交到华鑫柜台.

使用方式
-------
::

    from my_trader_pkg.execution.overnight_orders import OvernightOrderManager
    manager = OvernightOrderManager(execution_client=client)
    await manager.place_order(
        instrument_id="600519.SH",
        side="BUY",
        quantity=100,
        price=1800.0,
    )
    await manager.start()  # 启动自动提交定时器

设计原则
--------
- **持久化**：预埋单写入 SQLite，Engine 重启后自动恢复 PENDING 状态的订单
- **定时提交**：在 A 股集合竞价阶段（09:25:00 CST）自动提交
- **幂等性**：同一 order_id 不会重复提交
- **可取消**：PENDING 状态的预埋单可随时取消
- **状态追踪**：PENDING → SUBMITTED / CANCELLED / ERROR

与 persistence.py 的关系
-----------------------
本模块使用 persistence.py 的 ``get_pool()`` 获取 SQLite 连接池，
在 ``overnight_orders`` 表中持久化预埋单数据.schema 通过
persistence.py 的 ``_MIGRATIONS`` 机制管理（需在 persistence.py 中
追加 v4 迁移 SQL），本模块也提供独立的建表逻辑作为兜底.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common import uuid_hex
from my_trader_pkg.common.serializable_mixin import SerializableMixin

# 大文件棘轮拆分 (2026-09-14): 提交时序函数搬至 overnight_timing, 宿主保留再导出
# (既有调用面 / 测试 monkeypatch 路径不受影响).
from .overnight_timing import (
    _DEFAULT_SUBMIT_HOUR,
    _DEFAULT_SUBMIT_MINUTE,
    _DEFAULT_SUBMIT_SECOND,
    _get_submit_time,
    _next_trading_date,
    _seconds_until_submit,
    _today_cn,
)

logger = logging.getLogger(__name__)


# 大文件棘轮拆分 (2026-09-15): 数据结构与仓库搬至 overnight_repo.py, 此处再导出
# 保住既有调用面与测试 monkeypatch 路径（同 overnight_timing 拆分先例）。
# 除 _CREATE_TABLE_SQL（tests/test_new_features_integration.py 直接 import 的
# 建表 SQL 常量，独立审计 MF-2 清偿）外, 其余符号在宿主内均被真实使用, 无需 noqa: F401。
from .overnight_repo import (
    OvernightOrder,
    OvernightOrderRepo,
    OvernightOrderStatus,
    _CREATE_TABLE_SQL,
    _ensure_table,
)

# ---------------------------------------------------------------------------
# OvernightOrderManager
# ---------------------------------------------------------------------------


class OvernightOrderManager:
    """隔夜预埋单管理器.

    管理预埋单的生命周期：创建 → 持久化 → 定时提交 → 状态更新.

    支持两种初始化模式：
    1. **回调模式（推荐）**：传入 ``submit_order_cb`` / ``cancel_order_cb`` 回调函数
    2. **客户端模式（兼容）**：传入 ``execution_client`` 对象（需具备
       ``submit_order`` 或 ``send_order`` 方法）

    Parameters
    ----------
    execution_client : object, optional
        华鑫交易客户端实例（兼容旧接口）.如果为 None，仅管理预埋单状态，不实际提交.
    submit_order_cb : callable, optional
        异步下单回调，签名：
        ``async def cb(symbol, side, quantity, price) -> dict``
        与 ``execution_client`` 互斥，优先使用回调模式.
    cancel_order_cb : callable, optional
        异步撤单回调，签名：
        ``async def cb(order_id: str) -> dict``
        用于 PENDING 状态的预埋单在提交前撤销.

    Usage
    -----
    ::

        # 回调模式（推荐）
        manager = OvernightOrderManager(
            submit_order_cb=my_submit_fn,
            cancel_order_cb=my_cancel_fn,
        )
        # 客户端模式（兼容）
        manager = OvernightOrderManager(execution_client=client)

        order = await manager.place_order("600519.SH", "BUY", 100, 1800.0)
        await manager.start()  # 启动定时器，09:25 自动提交
        # ...
        await manager.stop()   # 停止定时器
    """

    def __init__(
        self,
        execution_client: object | None = None,
        submit_order_cb: Callable[..., Any] | None = None,
        cancel_order_cb: Callable[..., Any] | None = None,
    ) -> None:
        self._client = execution_client
        self._submit_order_cb = submit_order_cb
        self._cancel_order_cb = cancel_order_cb
        self._lock = threading.Lock()
        self._timer_task: asyncio.Task | None = None
        self._running = False
        self._submitted_ids: set[str] = set()  # 防止重复提交

        # 启动时确保表存在
        try:
            _ensure_table()
        except Exception as e:
            logger.error(f"[overnight_orders] 建表失败: {e}")

        # 恢复 PENDING 状态的预埋单到内存
        # G2-3 (执行域审计 2026-09-15): 恢复失败上抛 —— 旧实现吞异常后以空待提交表
        # 照常运行(定时器空转, 09:24:55 零提交零告警, UI 走 DB 仍显示 PENDING 的
        # 「假活」态)。上抛后装配层按「预埋单 fail-closed」不注入 manager(无
        # zombie 定时器、新落单入口同步报错), 注释声称的装配层兜底真正生效。
        self._pending_orders: dict[str, OvernightOrder] = {}
        try:
            for order in OvernightOrderRepo.load_pending():
                self._pending_orders[order.order_id] = order
            if self._pending_orders:
                logger.info(f"[overnight_orders] 恢复 {len(self._pending_orders)} 条待提交预埋单")
        except Exception as e:
            logger.error(f"[overnight_orders] 恢复预埋单失败(拒绝以空表启动): {e}")
            raise RuntimeError(f"恢复预埋单失败, 拒绝以空待提交表启动 (fail-closed): {e}") from e

        # BUG-03 (R8 G4 裁决修复 2026-09-08): 重启复活场景下, 已过期(早于当日)的
        # PENDING 直接过期, 不允许陈旧预埋单跨日反复复活/永悬。DB 写失败不炸构造
        # (与上方恢复逻辑同口径, 由装配层 fail-closed 兜底)。
        try:
            self.expire_stale_orders()
        except Exception as e:
            logger.error(f"[overnight_orders] 启动过期清理失败(不拦启动): {e}")

    def expire_stale_orders(self) -> int:
        """BUG-03 (R8 G4 裁决修复 2026-09-08): 把非当日的 PENDING 预埋单转 EXPIRED.

        旧行为: ``_submit_pending_orders`` 对 ``trade_date != today`` 的 PENDING 单
        静默 continue, ``purge_older_than`` 又排除 PENDING, ``load_pending`` 重启
        复活 —— 三者叠加导致错过提交窗的预埋单**永久停留 PENDING**且跨重启反复
        复活。现约定: 非当日 PENDING 一律转 EXPIRED 落库(留 error_message 供审计),
        并从内存待提交表移除; EXPIRED 属终态, 随 purge_older_than 正常清理。

        Returns
        -------
        int
            本次转 EXPIRED 的订单数.
        """
        today = _today_cn()
        expired = 0
        with self._lock:
            stale_ids = [
                oid
                # 仅过期(**早于**当日)才转 EXPIRED —— 未来日期单(盘后下的次日/
                # 节后首日预埋单, _next_trading_date 主场景)必须保留(盲审 B2)。
                for oid, o in self._pending_orders.items()
                if o.status == OvernightOrderStatus.PENDING and o.trade_date < today
            ]
            for oid in stale_ids:
                order = self._pending_orders.pop(oid)
                order.status = OvernightOrderStatus.EXPIRED
                order.error_message = f"过期未提交: trade_date={order.trade_date} 非当日({today})"
                OvernightOrderRepo.upsert(order)
                expired += 1
        if expired:
            logger.warning(
                f"[overnight_orders] {expired} 条非当日 PENDING 预埋单已转 EXPIRED (BUG-03)"
            )
        return expired

    async def place_order(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: float | None = None,
        order_type: str = "LIMIT",
    ) -> OvernightOrder:
        """创建一条预埋单.

        Parameters
        ----------
        instrument_id : str
            标的代码，如 "600519.SH".
        side : str
            买卖方向，"BUY" 或 "SELL".
        quantity : int
            订单数量（股；与 xtquant order_volume 官方口径一致，非「手」）.
        price : float | None
            限价单价格，None 表示市价单.
        order_type : str
            订单类型，"LIMIT" 或 "MARKET".

        Returns
        -------
        OvernightOrder
            创建的预埋单对象.

        Raises
        ------
        ValueError
            参数校验失败时.
        """
        # 参数校验
        if not instrument_id or "." not in instrument_id:
            raise ValueError(f"标的代码格式错误: {instrument_id}")
        if side not in ("BUY", "SELL"):
            raise ValueError(f"买卖方向必须是 BUY 或 SELL: {side}")
        if quantity <= 0:
            raise ValueError(f"订单数量必须大于0: {quantity}")
        if order_type == "LIMIT" and (price is None or price <= 0):
            raise ValueError(f"限价单价格必须大于0: {price}")
        if order_type not in ("LIMIT", "MARKET"):
            raise ValueError(f"订单类型必须是 LIMIT 或 MARKET: {order_type}")

        order = OvernightOrder(
            instrument_id=instrument_id,
            side=side,
            quantity=quantity,
            price=price,
            order_type=order_type,
        )

        with self._lock:
            self._pending_orders[order.order_id] = order

        # 持久化
        try:
            OvernightOrderRepo.upsert(order)
            logger.info(
                f"[overnight_orders] 创建预埋单: {order.order_id} "
                f"{instrument_id} {side} {quantity}@{price} "
                f"trade_date={order.trade_date}"
            )
        except Exception as e:
            logger.error(f"[overnight_orders] 持久化预埋单失败: {e}")
            with self._lock:
                self._pending_orders.pop(order.order_id, None)
            raise

        return order

    async def cancel_order(self, order_id: str) -> bool:
        """取消一条预埋单.

        仅 PENDING 状态的预埋单可取消.若提供了 ``cancel_order_cb``，
        会先通过回调尝试柜台撤单（某些场景下预埋单虽为 PENDING 但已
        在柜台预登记），回调失败不影响本地状态更新.

        Parameters
        ----------
        order_id : str
            预埋单 ID.

        Returns
        -------
        bool
            True 表示取消成功，False 表示订单不存在或已提交.
        """
        with self._lock:
            order = self._pending_orders.get(order_id)
            if order is None:
                logger.warning(f"[overnight_orders] 取消预埋单失败：未找到 {order_id}")
                return False
            if order.status != OvernightOrderStatus.PENDING:
                logger.warning(
                    f"[overnight_orders] 取消预埋单失败：状态非 PENDING "
                    f"({order.status}): {order_id}"
                )
                return False

            order.status = OvernightOrderStatus.CANCELLED
            del self._pending_orders[order_id]

        # 尝试柜台侧撤单（best-effort，失败不影响本地状态）
        if self._cancel_order_cb is not None:
            try:
                result = self._cancel_order_cb(order_id)
                if asyncio.iscoroutine(result):
                    await result
            except Exception as e:
                logger.debug(f"[overnight_orders] cancel_order_cb({order_id}) 异常: {e}")

        # 更新持久化
        try:
            OvernightOrderRepo.update_status(order_id, OvernightOrderStatus.CANCELLED)
            logger.info(f"[overnight_orders] 取消预埋单: {order_id}")
        except Exception as e:
            # 资金安全：撤销持久化失败绝不能静默 return True。否则 DB 行仍为 PENDING，
            # 引擎重启后 load_pending()（WHERE status='PENDING'）会"复活"该单，在
            # 09:24:55 集合竞价自动提交成真单（用户以为已撤销）。对齐 place_order 的
            # 容错对称性：回滚内存撤销态（恢复为 PENDING，与未更新的 DB 行保持一致）
            # 并向上抛出，让调用方明确感知撤单未生效，而非误判订单已消失。
            logger.error(f"[overnight_orders] 更新预埋单状态失败，回滚内存撤销态: {order_id}: {e}")
            with self._lock:
                order.status = OvernightOrderStatus.PENDING
                self._pending_orders[order_id] = order
            raise

        return True

    def list_orders(
        self,
        status: OvernightOrderStatus | None = None,
        trade_date: str | None = None,
    ) -> list[OvernightOrder]:
        """列出预埋单.

        Parameters
        ----------
        status : OvernightOrderStatus | None
            按状态筛选，None 表示全部.
        trade_date : str | None
            按交易日筛选，None 表示全部.

        Returns
        -------
        list[OvernightOrder]
            预埋单列表.
        """
        try:
            if trade_date:
                orders = OvernightOrderRepo.load_by_trade_date(trade_date)
            else:
                orders = OvernightOrderRepo.load_all()
        except Exception as e:
            # C17 (2026-09-15): DB 加载失败降级仅返回内存 PENDING 子集 —— error 级
            # 日志显式标注降级状态(最小侵入方案: 不改 list[OvernightOrder] 返回契约,
            # 调用方可从日志感知本次非全量)。
            logger.error(
                f"[overnight_orders] 加载预埋单失败(降级: 仅返回内存 PENDING 子集, 非全量): {e}"
            )
            # 降级到内存
            with self._lock:
                orders = list(self._pending_orders.values())

        if status is not None:
            orders = [o for o in orders if o.status == status]

        return orders

    async def start(self) -> None:
        """启动自动提交定时器.

        在 09:25:00 CST 自动提交所有 PENDING 状态的预埋单.
        如果当前时间已过 09:25:00，则等待到下一个交易日.
        """
        if self._running:
            logger.warning("[overnight_orders] 定时器已在运行")
            return

        self._running = True
        self._timer_task = asyncio.create_task(self._timer_loop())
        logger.info("[overnight_orders] 自动提交定时器已启动")

    async def stop(self) -> None:
        """停止自动提交定时器."""
        self._running = False
        if self._timer_task is not None:
            self._timer_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._timer_task
            self._timer_task = None
        logger.info("[overnight_orders] 自动提交定时器已停止")

    async def _timer_loop(self) -> None:
        """定时器主循环：等待到 09:25:00 后提交预埋单."""
        while self._running:
            try:
                wait_seconds = _seconds_until_submit()
                logger.info(f"[overnight_orders] 距离下次提交时间: {wait_seconds:.0f}s")
                # 分段等待，每 60 秒检查一次运行状态
                while wait_seconds > 60 and self._running:
                    await asyncio.sleep(60)
                    wait_seconds = _seconds_until_submit()

                running: bool = self._running
                if not running:
                    break

                # 最后等待
                if wait_seconds > 0:
                    await asyncio.sleep(wait_seconds)

                still_running: bool = self._running
                if not still_running:
                    break

                # 提交预埋单
                await self._submit_pending_orders()

                # 提交后等待到下一个交易日
                # 动态计算等待时间，避免重复提交
                _wait_sec = max(60.0, _seconds_until_submit())
                await asyncio.sleep(_wait_sec)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[overnight_orders] 定时器异常: {e}", exc_info=True)
                await asyncio.sleep(30)

    async def _submit_pending_orders(self) -> int:
        """提交所有 PENDING 状态的预埋单.

        Returns
        -------
        int
            成功提交的订单数.
        """
        # BUG-03: 运行中跨日滚动 —— 先把隔日 PENDING 转 EXPIRED, 下方循环只处理当日单。
        # G2-4 (执行域审计 2026-09-15): 过期清理失败(如隔日陈旧单 DB 写失败)不得
        # 中断当日单提交 —— 旧实现裸调, 任一写失败抛出后 _timer_loop 重算等待时间
        # 已指向明日, 当日整批 PENDING 全天不再尝试。清理失败仅告警降级。
        try:
            self.expire_stale_orders()
        except Exception as e:
            logger.error(f"[overnight_orders] 提交窗过期清理失败(不阻断当日提交): {e}")
        submitted_count = 0
        failed_count = 0
        today = _today_cn()

        with self._lock:
            pending = list(self._pending_orders.values())

        for order in pending:
            # 跳过非今日的预埋单
            if order.trade_date != today:
                continue
            # 跳过已提交的
            if order.order_id in self._submitted_ids:
                continue
            # 跳过非 PENDING 状态
            if order.status != OvernightOrderStatus.PENDING:
                continue

            try:
                # 撞车合并(2026-09-15): 单次调用取返回值 —— master B6 的
                # 「False=原子闸拒绝不计入」与我方 G2-5「确定失败不计入 + failed_count
                # 单列」口径一致, 合并为一次调用(旧并存形态会调用两次 = 重复提交!)。
                ok = await self._submit_single_order(order)
            except Exception as e:
                # A-1 (2026-09-15): 异常发生在 ``_persist_submitting`` 成功之后
                # （内存态 SUBMITTING 只可能由它写入）⇒ 异常源是柜台调用本身，
                # 订单**可能已到达柜台**（如发出后网络中断）。此时覆盖为 ERROR
                # 终态会诱导运维按「未提交」人工重发 → 同一笔预埋单重复下真单。
                # 保持 SUBMITTING「去向不明需人工对账」中间态（与
                # _persist_submitted 落库失败语义一致），重启 load_pending
                # （WHERE status='PENDING'）亦不命中复活。
                if getattr(order, "status", None) == OvernightOrderStatus.SUBMITTING:
                    # 执行域审计 G2-2 增量: 落 error_message 供审计查询(结果未知语义
                    # 可读), 不写终态、不 upsert 状态(保持 SUBMITTING)。
                    with self._lock:
                        order.error_message = f"提交链路异常(结果未知, 需人工对账): {e}"
                    try:
                        OvernightOrderRepo.upsert(order)
                    except Exception as persist_err:
                        # 增量审计 N-1: except 块内二次抛出会中断整批循环, 剩余当日
                        # PENDING 全天不再尝试 —— 落库失败仅降级日志(error_message
                        # 已在内存, DB 停留 SUBMITTING 不复活, 语义安全)。
                        logger.error(
                            f"[overnight_orders] 结果未知态落库失败(不阻断批次): {persist_err}"
                        )
                    logger.critical(
                        "[overnight_orders] 严重：预埋单提交异常且去向不明"
                        "（可能已到柜台），保持 SUBMITTING 供人工对账、绝不自动重发: "
                        "order_id=%s %s %s %s@%s: %s",
                        order.order_id,
                        order.instrument_id,
                        order.side,
                        order.quantity,
                        order.price,
                        e,
                    )
                    continue
                # 异常发生在 SUBMITTING 预写之前（无通道/缺方法/预写失败回滚）⇒
                # 订单从未到达柜台，按「提交失败」标 ERROR 安全（可重试）。
                logger.error(
                    f"[overnight_orders] 提交预埋单失败: {order.order_id} "
                    f"{order.instrument_id} {order.side} {order.quantity}@{order.price}: {e}"
                )
                # 更新状态为 ERROR
                with self._lock:
                    order.status = OvernightOrderStatus.ERROR
                    order.error_message = str(e)
                try:
                    OvernightOrderRepo.update_status(
                        order.order_id,
                        OvernightOrderStatus.ERROR,
                        error_message=str(e),
                    )
                except Exception as persist_err:
                    logger.error(f"[overnight_orders] 更新错误状态失败: {persist_err}")
                failed_count += 1
            else:
                if ok:
                    self._submitted_ids.add(order.order_id)
                    submitted_count += 1
                else:
                    failed_count += 1

        if submitted_count > 0 or failed_count > 0:
            logger.info(
                f"[overnight_orders] 提交完成: 成功 {submitted_count} / "
                f"失败 {failed_count} / 本轮扫描 {len(pending)}"
            )

        return submitted_count

    def _persist_submitting(self, order: OvernightOrder) -> bool:
        """柜台下单前原子置 SUBMITTING 并落库（资金安全闸门）.

        不变式: 柜台只会在 DB 已脱离 PENDING 后收到真单 —— 即便「已提交」落库
        失败 DB 停留 SUBMITTING, 重启 load_pending 也不复活重复下单。
        B6 (2026-09-15): 锁内 check-and-set, 状态已非 PENDING (并发取消/过期)
        拒绝提交返回 False; 写库失败回滚内存 PENDING 再上抛 (未到柜台, 可重试)。

        Returns: True=已置 SUBMITTING 落库; False=并发变更抢先, 放弃提交。
        """
        with self._lock:
            if order.status != OvernightOrderStatus.PENDING:
                logger.warning(
                    "[overnight_orders] 预埋单状态已非 PENDING(%s), 拒绝提交(并发取消/过期优先): %s",
                    order.status,
                    order.order_id,
                )
                return False
            order.status = OvernightOrderStatus.SUBMITTING
        try:
            OvernightOrderRepo.upsert(order)
        except Exception:
            # A-1 配套: 预写失败 ⇒ 订单从未到达柜台。回滚内存态到 PENDING 再上抛，
            # 使上层 except 按「未提交」真实语义标 ERROR；若停留 SUBMITTING 会把
            # 确定性未提交误判为「去向不明」，掩盖可安全重试的真实失败。
            with self._lock:
                order.status = OvernightOrderStatus.PENDING
            raise
        return True

    def _persist_submitted(self, order: OvernightOrder, now: float) -> None:
        """柜台已收单后推进 SUBMITTED 终态 (订单已真实存在柜台、不可回滚).

        落库失败: 绝不 re-raise (上层标 ERROR 会诱导人工重发→重复下单),
        DB 停留 SUBMITTING 重启不复活, 打 CRITICAL 留人工对账线索。
        """
        with self._lock:
            order.status = OvernightOrderStatus.SUBMITTED
            order.submitted_at = now
            self._pending_orders.pop(order.order_id, None)
        try:
            OvernightOrderRepo.upsert(order)
        except Exception as e:
            logger.critical(
                "[overnight_orders] 严重：预埋单已提交到柜台但 SUBMITTED 落库失败，"
                "DB 停留 SUBMITTING（绝不会重启复活重复下单），需人工对账: "
                "order_id=%s %s %s %s@%s: %s",
                order.order_id,
                order.instrument_id,
                order.side,
                order.quantity,
                order.price,
                e,
            )

    async def _submit_single_order(self, order: OvernightOrder) -> bool:
        """提交单条预埋单.

        优先级：
        1. submit_order_cb 回调（推荐）
        2. execution_client 的 submit_order / send_order 方法（兼容）
        3. 无回调且无客户端：fail-closed 标 ERROR + raise（B-19）

        资金安全：真实下单的两条路径（回调 / 客户端）均先 ``_persist_submitting``
        把 DB 推进到 SUBMITTING 再发柜台，杜绝「柜台已成交但 DB 停留 PENDING →
        重启复活重复下单」。无提交通道路径无柜台、不下真单，如实标 ERROR 留审计线索。

        Returns
        -------
        bool
            True=确认提交成功(计入 submitted_count);
            False=未计入 —— 含三类: ①B6 原子闸拒绝(并发取消/过期抢先变更状态,
            未发起提交); ②确定失败(已标 ERROR, G2-5 口径); ③结果未知(保持
            SUBMITTING 人工对账态, G2-2)。
        """
        now = clock.wall_sec()

        # --- 回调模式（优先） ---
        if self._submit_order_cb is not None:
            cb_kwargs: dict[str, Any] = {
                "symbol": order.instrument_id,
                "side": order.side,
                "quantity": order.quantity,
            }
            if order.price is not None:
                cb_kwargs["price"] = order.price

            # 资金安全：先把 DB 推进到 SUBMITTING，再向柜台下单（见 _persist_submitting）。
            # B6: 锁内 check-and-set 失败(状态已非 PENDING, 被并发取消) ⇒ 放弃提交。
            if not self._persist_submitting(order):
                return False

            # 撞车合并(2026-09-15): 方法内 try/except 已去重 —— 提交链路异常由调用方
            # ``_submit_pending_orders`` 的 A-1 分支统一善后(更宽: 覆盖任何 SUBMITTING
            # 预写后异常), 方法内再包一层会令 A-1 分支退化为近死代码。
            result = self._submit_order_cb(**cb_kwargs)
            if asyncio.iscoroutine(result):
                result = await result

            # B5 (2026-09-15): 旧 ``result.get("success") is False`` 过窄 —— success=0/
            # None/缺键的 dict 一律落 SUBMITTED 假绿。收紧为「dict 缺 success 键或 falsy
            # 即判失败」(algo_executor B-16 清偿先例同口径; 生产便捷面 submit_limit_order
            # success 恒带键, 无兼容风险)。非 dict 返回(如 None/订单对象)不触发, 保持
            # 「提交即 SUBMITTED」既有文档语义。
            # 撞车合并(2026-09-15): 外层取 master B5 宽守卫(缺键/0/None 全判失败),
            # 内层嵌我方 G2-2 uncertain 子分支(结果未知 ≠ 确定失败, 保 SUBMITTING)。
            if isinstance(result, dict) and not result.get("success", False):
                if result.get("uncertain") is True:
                    # G2-2 (执行域审计 2026-09-15): 下单 RPC 超时/入册查询失败等
                    # 「结果未知」场景 —— 订单可能已在柜台存活, 保持 SUBMITTING
                    # 人工对账安全态(可经 query_overnight_orders status=SUBMITTING
                    # 捞出), 不标 ERROR(误导重下)、不释放重试。
                    with self._lock:
                        order.error_message = str(result.get("error", "结果未知, 可能已入册"))
                    OvernightOrderRepo.upsert(order)
                    logger.critical(
                        "[overnight_orders] 预埋单提交结果未知(保持 SUBMITTING 待人工"
                        "对账, 勿直接重下): %s %s %s %s@%s error=%s",
                        order.order_id,
                        order.instrument_id,
                        order.side,
                        order.quantity,
                        order.price,
                        order.error_message,
                    )
                    return False
                with self._lock:
                    order.status = OvernightOrderStatus.ERROR
                    order.error_message = str(
                        result.get("error", "Callback returned success=False")
                    )
                OvernightOrderRepo.upsert(order)
                logger.error(
                    f"[overnight_orders] 预埋单提交失败(cb): {order.order_id} "
                    f"{order.instrument_id} {order.side} {order.quantity}@{order.price} "
                    f"error={order.error_message}"
                )
                # G2-5: 确定失败不计入 submitted_count(master 侧 return True 口径已由
                # 我方更严口径取代; master 无任何测试钉 True, 见撞车比对裁定)。
                return False

            self._persist_submitted(order, now)

            logger.info(
                f"[overnight_orders] 预埋单已提交(cb): {order.order_id} "
                f"{order.instrument_id} {order.side} {order.quantity}@{order.price}"
            )
            return True

        # --- 客户端模式（兼容） ---
        if self._client is None:
            # B-19 清偿 (2026-09-14): 无提交通道（无 submit_order_cb 且无
            # execution_client）时不再静默标 SUBMITTED —— 订单从未到柜台却落库
            # 「已提交」属假绿（无 ERROR、无对账线索），且与构造函数契约
            # 「execution_client 为 None 仅管理状态、不实际提交」矛盾。现
            # fail-closed 标 ERROR + raise，由上层按「提交失败」记账（不计入
            # submitted_count、不进 _submitted_ids）。回滚判据: 恢复
            # ``order.status = OvernightOrderStatus.SUBMITTED`` 分支后
            # test_dryrun_submit_marks_error 必红。
            logger.error(
                "[overnight_orders] 无提交通道（无 submit_order_cb 且无 execution_client），"
                "预埋单未实际下单，标记 ERROR: %s",
                order.order_id,
            )
            reason = "无提交通道：未配置 submit_order_cb 且无 execution_client，订单未实际提交柜台"
            with self._lock:
                order.status = OvernightOrderStatus.ERROR
                order.submitted_at = None
                order.error_message = reason
                self._pending_orders.pop(order.order_id, None)
            OvernightOrderRepo.upsert(order)
            raise RuntimeError(reason)

        submit_kwargs: dict[str, Any] = {
            "instrument_id": order.instrument_id,
            "side": order.side,
            "quantity": order.quantity,
            "order_type": order.order_type,
        }
        if order.price is not None:
            submit_kwargs["price"] = order.price

        # 能力探测（纯检查、无副作用）在落库 SUBMITTING 之前完成：客户端缺方法时
        # 直接 raise，DB 保持 PENDING（订单从未提交，可安全重试），不留 SUBMITTING 残行。
        if hasattr(self._client, "submit_order"):
            submit_fn = self._client.submit_order
        elif hasattr(self._client, "send_order"):
            submit_fn = self._client.send_order
        else:
            raise RuntimeError(
                f"交易客户端缺少 submit_order 或 send_order 方法: {type(self._client)}"
            )

        # 资金安全：先把 DB 推进到 SUBMITTING，再向柜台下单（见 _persist_submitting）。
        # B6: 锁内 check-and-set 失败 ⇒ 放弃提交。
        if not self._persist_submitting(order):
            return False

        # 撞车合并(2026-09-15): 同 cb 模式 —— 异常交由调用方 A-1 分支善后。
        result = submit_fn(**submit_kwargs)
        if asyncio.iscoroutine(result):
            result = await result

        # 资金安全（BUG-001）：客户端模式与回调模式（见上）对称 —— 柜台显式返回
        # success=False（如资金不足/风控拒单）时标记 ERROR 而非无条件 _persist_submitted。
        # 否则被拒单仍落库 SUBMITTED，监控误判已提交不再重试，导致在途单静默丢失。
        # B5 (2026-09-15): 判定从 ``is False`` 收紧为「缺 success 键/falsy 即失败」
        # (algo_executor B-16 先例同口径); 非 dict 返回(如 None / 订单对象)不触发,
        # 保持原“提交即 SUBMITTED”语义。
        # 撞车合并(2026-09-15): 外层 master B5 宽守卫 + 内层我方 G2-2 uncertain 分支。
        if isinstance(result, dict) and not result.get("success", False):
            if result.get("uncertain") is True:
                # G2-2 (执行域审计 2026-09-15): 结果未知 ≠ 确定失败, 见回调模式同款分支。
                with self._lock:
                    order.error_message = str(result.get("error", "结果未知, 可能已入册"))
                OvernightOrderRepo.upsert(order)
                logger.critical(
                    "[overnight_orders] 预埋单提交结果未知(client, 保持 SUBMITTING "
                    "待人工对账, 勿直接重下): %s %s %s %s@%s error=%s",
                    order.order_id,
                    order.instrument_id,
                    order.side,
                    order.quantity,
                    order.price,
                    order.error_message,
                )
                return False
            with self._lock:
                order.status = OvernightOrderStatus.ERROR
                order.error_message = str(
                    result.get("error", "submit_order returned success=False")
                )
            OvernightOrderRepo.upsert(order)
            logger.error(
                f"[overnight_orders] 预埋单提交失败(client): {order.order_id} "
                f"{order.instrument_id} {order.side} {order.quantity}@{order.price} "
                f"error={order.error_message}"
            )
            # G2-5: 确定失败不计入 submitted_count(同 cb 模式口径)。
            return False

        self._persist_submitted(order, now)

        logger.info(
            f"[overnight_orders] 预埋单已提交(client): {order.order_id} "
            f"{order.instrument_id} {order.side} {order.quantity}@{order.price}"
        )
        return True


__all__ = [
    "OvernightOrder",
    "OvernightOrderManager",
    "OvernightOrderRepo",
    "OvernightOrderStatus",
]
