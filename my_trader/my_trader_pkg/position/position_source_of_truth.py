"""持仓唯一权威源 (Single Source of Truth - Position) — P08 持仓视图统一.

解决4个模块各自维护持仓快照的问题：
  - ``position_feed.py`` → ``_positions`` (成交事件累计)
  - ``daily_loss_guard.py`` → ``PositionCostLedger.long/short`` (成本队列)
  - ``net_exposure_guard.py`` → ``_positions`` (敞口计算用)
  - ``nav_actor.py`` → ``_positions`` (NAV 估算用)

核心设计:
   **唯一写入权**:
     ``position_feed.py`` — 成交路径唯一写入方 (``update_from_feed()``)
     NT Portfolio 同步 — 权威源同步写入方 (``update_batch_from_nt()``)
   **只读消费方**:
     ``position_tracker.py`` / ``engine_position_guard.py`` /
     ``portfolio_access.py`` / ``net_exposure_guard.py`` /
     ``nav_actor.py`` / ``daily_loss_guard.py``

定时对账 (reconciliation) 发现不一致时以 NT Portfolio 为准并告警.

使用方式::

    from position_source_of_truth import get_position_store, PositionSnapshot

    store = get_position_store()
    pos: Optional[PositionSnapshot] = store.get("600000.SH")

.. versionadded:: 2026-05-07
    架构收敛审计 D-06 修复.

.. versionchanged:: 2026-05-08 B-03/B-04
    新增版本号 + 时间戳比较机制: FEED 写入优先级高于 NT_PORTFOLIO,
    保护窗口内 NT_PORTFOLIO 不得覆盖 FEED 写入的持仓值 (双写修复).
    ``PositionSnapshot`` 新增 ``version`` 字段用于写入顺序追踪.
"""

from __future__ import annotations

import logging
import math
import threading
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace

logger = logging.getLogger(__name__)

__all__ = [
    "PositionSnapshot",
    "PositionStore",
    "SourceOfTruth",
    "get_position_store",
    "reset_position_store",
]


class SourceOfTruth:
    """持仓数据来源标记."""

    FEED = "position_feed"
    NT_PORTFOLIO = "nt_portfolio"
    TRACKER = "position_tracker"
    RECONCILIATION = "reconciliation"
    CORPORATE_ACTION = "corporate_action"


@dataclass
class PositionSnapshot:
    """持仓快照 —— 全系统统一的数据结构.

    ``version`` 由 PositionStore 在写入时自动递增, 用于追踪写入顺序
    和双写冲突检测 (B-03/B-04). 外部构造时可不填, PositionStore
    会在写入时赋值.
    """

    instrument_id: str
    net_quantity: float = 0.0
    long_quantity: float = 0.0
    short_quantity: float = 0.0
    avg_price: float = 0.0
    cost: float = 0.0
    realized_pnl: float = 0.0
    unrealized_pnl: float = 0.0
    last_update_ns: int = 0
    source: str = SourceOfTruth.FEED
    version: int = 0

    @property
    def is_flat(self) -> bool:
        return abs(self.net_quantity) < 1e-10


class PositionStore:
    """全系统唯一的持仓状态存储（线程安全）.

    仅 ``position_feed.py`` 和 NT Portfolio 同步路径可以写入,
    其它模块只能读取. ``position_tracker.py`` / ``engine_position_guard.py``
    / ``portfolio_access.py`` / ``net_exposure_guard.py`` / ``nav_actor.py``
    等读取方通过 ``get`` / ``get_all`` 轮询读取.

    B-03/B-04 写入优先级规则:
      FEED > TRACKER > NT_PORTFOLIO
      保护窗口内 (默认 30s), NT_PORTFOLIO 不得覆盖 FEED/TRACKER
      写入的持仓值, 仅可覆盖自身写入的值. 窗口外允许覆盖但会
      记录 WARNING 日志. RECONCILIATION 为对账覆盖 source,
      不受保护窗口限制. 原 MANUAL 值已随 DQ-XTC-031 死路径删除
      (reconcile_with_nt / reconcile_with_broker, 2026-08-19).

    版本号机制:
      每次成功写入递增 per-instrument version, 存储于
      ``_version[iid]``. ``PositionSnapshot.version`` 在写入时
      由 PositionStore 赋值为当前版本号, 用于调试和冲突检测.
    """

    _FEED_PROTECT_WINDOW = 30.0
    _PROTECTED_SOURCES = frozenset(
        {SourceOfTruth.FEED, SourceOfTruth.TRACKER, SourceOfTruth.CORPORATE_ACTION}
    )

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._positions: dict[str, PositionSnapshot] = {}
        self._feed_write_ts: dict[str, float] = {}
        self._version: dict[str, int] = {}
        self._last_protected_version: dict[str, int] = {}
        self._returns_history: dict[str, list[float]] = {}
        self._returns_lock = threading.RLock()
        self._daily_equities: dict[str, tuple[str, dict[str, float]]] = {}
        self._account_returns_history: dict[tuple[str, str], list[float]] = {}

    def update_from_feed(self, snapshot: PositionSnapshot) -> None:
        """由 ``position_feed.py`` 调用, 写入成交路径的持仓数据.

        FEED 路径拥有最高写入优先级 (B-03): 写入始终成功,
        递增版本号并记录保护时间戳, 阻止后续 NT_PORTFOLIO
        在保护窗口内覆盖.
        """
        snapshot.source = SourceOfTruth.FEED
        import time as _time

        with self._lock:
            # R2F-303（2026-08-17）：FEED 快照不带均价（emit_trade 构造范式）时
            # 继承既有均价——否则会把 tracker/前值写入的真实均价洗成 0，经
            # NT 同步自指回环后主路径 avg_price 恒 0（NAV 无行情 fallback 估 0）。
            if snapshot.avg_price <= 0:
                _prev = self._positions.get(snapshot.instrument_id)
                _prev_avg = float(getattr(_prev, "avg_price", 0.0) or 0.0)
                if _prev_avg > 0:
                    snapshot.avg_price = _prev_avg
            new_ver = self._version.get(snapshot.instrument_id, 0) + 1
            self._version[snapshot.instrument_id] = new_ver
            snapshot.version = new_ver
            self._positions[snapshot.instrument_id] = snapshot
            self._feed_write_ts[snapshot.instrument_id] = _time.monotonic()
            self._last_protected_version[snapshot.instrument_id] = new_ver

    def update_batch_from_nt(
        self,
        nt_positions: dict[str, tuple[int, float]],
        *,
        prune_stale: bool = True,
        confirmed_complete: bool = False,
    ) -> None:
        """从 NT Portfolio 批量同步权威持仓, 由 ``NetExposureGuard`` /
        ``NavActor`` 的 ``_sync_positions_from_nt()`` 调用.

        ``nt_positions`` 格式: ``{instrument_id: (net_qty, avg_cost), ...}``.
        仅写入 net_qty != 0 的标的; 本地已有的、不在 nt_positions
        中的标的视为已平仓并移出（``prune_stale=False`` 时跳过该清理——
        供单标的便捷入口 :meth:`update_from_nt` 使用，防「调用即清仓」）。

        confirmed_complete仅由成熟NT缓存观察入口提供，允许成功空集合清理旧仓；
        不改变非空观察、保护窗、平仓墓碑和成本回填规则。

        B-03/B-04 双写保护:
          保护窗口内, 若现有持仓来源为 FEED 或 TRACKER (受保护来源),
          NT_PORTFOLIO **不得覆盖**该持仓值, 即使 NT 数据中包含该标的.
          这防止了 NT 同步读取到过期快照时覆盖实时成交路径的最新值.

          保护窗口外, 允许覆盖但记录 WARNING 日志, 因为此时 NT 数据
          应已追上成交事件.

        Parameters
        ----------
        nt_positions : dict[str, tuple[int, float]]
            NT Portfolio 返回的持仓快照.
        """
        skipped: list[str] = []
        with self._lock:
            import time as _time

            now = _time.monotonic()
            nt_ids: set[str] = set()
            for inst_id, (net_qty, avg_cost) in nt_positions.items():
                nt_ids.add(inst_id)
                prev = self._positions.get(inst_id)

                protected = (prev is not None and prev.source in self._PROTECTED_SOURCES) or (
                    prev is None and inst_id in self._feed_write_ts
                )
                elapsed = now - self._feed_write_ts.get(inst_id, 0.0)
                if prev is not None and abs(prev.net_quantity - float(net_qty)) < 1e-10:
                    # 同数量不能撤销来源保护；保护窗外仍须接受真实 NT 成本回填。
                    cost = float(avg_cost or 0.0)
                    if (
                        (not protected or elapsed >= self._FEED_PROTECT_WINDOW)
                        and math.isfinite(cost)
                        and cost > 0
                        and cost != prev.avg_price
                    ):
                        new_ver = self._version.get(inst_id, 0) + 1
                        self._version[inst_id] = new_ver
                        self._positions[inst_id] = replace(prev, avg_price=cost, version=new_ver)
                    continue

                if protected:
                    source = prev.source if prev is not None else "tracker_closed"
                    store_qty = prev.net_quantity if prev is not None else 0.0
                    if elapsed < self._FEED_PROTECT_WINDOW:
                        skipped.append(inst_id)
                        logger.debug(
                            "B-03 NT 写入跳过: %s 受保护 (source=%s, "
                            "elapsed=%.1fs < window=%.1fs, store_qty=%.0f, nt_qty=%d)",
                            inst_id,
                            source,
                            elapsed,
                            self._FEED_PROTECT_WINDOW,
                            store_qty,
                            net_qty,
                        )
                        continue
                    logger.warning(
                        "B-04 NT 覆盖受保护来源: %s (source=%s, "
                        "elapsed=%.1fs >= window=%.1fs, store_qty=%.0f → nt_qty=%d)",
                        inst_id,
                        source,
                        elapsed,
                        self._FEED_PROTECT_WINDOW,
                        store_qty,
                        net_qty,
                    )

                new_ver = self._version.get(inst_id, 0) + 1
                self._version[inst_id] = new_ver
                # R2F-303（2026-08-17）：NT 同步的 avg_cost 来自 get_avg_cost()
                # （读 store 自身）——数量偏差轮传 0 时继承既有真实均价，防
                # 自指回环洗零（主路径 avg_price 恒 0 → NAV 停牌 fallback 估 0）。
                _eff_avg = float(avg_cost or 0.0)
                if _eff_avg <= 0 and prev is not None:
                    _prev_avg = float(getattr(prev, "avg_price", 0.0) or 0.0)
                    if _prev_avg > 0:
                        _eff_avg = _prev_avg
                snapshot = PositionSnapshot(
                    instrument_id=inst_id,
                    net_quantity=float(net_qty),
                    avg_price=_eff_avg,
                    source=SourceOfTruth.NT_PORTFOLIO,
                    version=new_ver,
                    # J3-B2 PSOT-B2-01（2026-09-28）：三条写入路径统一填充新鲜度
                    # 时间戳（此前仅 apply_corporate_action/FEED 侧填，NT/TRACKER
                    # 快照恒 epoch 0，且该字段经 IPC wire_schema 与 ai_tools 对外
                    # 外发）。
                    last_update_ns=_time.time_ns(),
                )
                self._positions[inst_id] = snapshot
            # R2F-302（2026-08-17）：stale 清理受 prune_stale 门控——单标的便捷
            # 入口 update_from_nt 的 nt_ids 只含一个标的，不做此门控会把 store
            # 内所有其它标的误判 stale 清除（调用即清仓语义炸弹）。
            stale: list[str] = []
            if prune_stale:
                stale = [
                    iid
                    for iid in self._positions
                    if iid not in nt_ids
                    and (now - self._feed_write_ts.get(iid, 0.0)) >= self._FEED_PROTECT_WINDOW
                ]
            # XF-007 修复（独立审计 2026-08-16）：stale 删除此前完全静默——比 B-04
            # 的「窗口外覆盖」更激进的「删除」反而无任何留痕。分层留痕 + 空快照门槛：
            nonzero_stale = [
                iid
                for iid in stale
                if abs(getattr(self._positions.get(iid), "net_quantity", 0.0) or 0.0) > 1e-10
            ]
            if not nt_positions and nonzero_stale and not confirmed_complete:
                # NT 快照整体为空但 store 存在非零持仓：疑似 NT 数据异常
                # （cache 重建/账户未加载而 PortfolioAccess 已 ready），整批删除
                # 会静默清零 FEED 真实持仓、敞口/风控立即低估——fail-safe 拒绝
                # 删除非零持仓，仅允许清理零持仓（正常平仓路径不受影响）。
                logger.error(
                    "B-07 NT 快照为空但 store 存在 %d 个非零持仓，疑似 NT 数据异常，"
                    "本轮拒绝清除非零持仓（仅清零持仓）: %s",
                    len(nonzero_stale),
                    sorted(nonzero_stale)[:10],
                )
                _keep = set(nonzero_stale)
                stale = [iid for iid in stale if iid not in _keep]
            elif nonzero_stale:
                logger.warning(
                    "stale 清理含 %d 个非零持仓（NT 快照缺失该标的）: %s",
                    len(nonzero_stale),
                    sorted(nonzero_stale)[:10],
                )
            if stale:
                logger.info(
                    "stale 清理: %d 个标的自权威源移除（NT 快照缺失且超保护窗口）",
                    len(stale),
                )
            for iid in stale:
                self._positions.pop(iid, None)
                self._feed_write_ts.pop(iid, None)
        if skipped:
            logger.info(
                "B-03 NT 批量同步: %d 个标的因 FEED 保护窗口跳过",
                len(skipped),
            )

    def update_from_tracker(self, snapshot: PositionSnapshot) -> None:
        """由 ``position_tracker`` / ``NetExposureGuard.on_trade()`` 调用,
        写入本地追踪路径的持仓数据 (P2 FATAL-03 Phase1, 2026-05-07).

        ``update_from_feed()`` 是成交路径写入, ``update_batch_from_nt()`` 是
        NT 权威源批量写入.本方法为第三条路径: 本地 tracker 在 ``on_trade``
        中计算 net_qty 后写入 PositionStore.

        与 ``update_batch_from_nt()`` 的关键区别: 本方法**不清理 stale 标的**,
        仅更新单个 instrument 的快照, 不会因多标的并发成交而互相删除.

        B-03: TRACKER 与 FEED 同属受保护来源, 写入优先级高于 NT_PORTFOLIO.
        写入时递增版本号并记录保护时间戳.
        """
        snapshot.source = SourceOfTruth.TRACKER
        import time as _time

        with self._lock:
            # 与版本提交同一临界区读取旧均价，不能回写并发 FEED 更新前的成本。
            if snapshot.avg_price <= 0:
                prev = self._positions.get(snapshot.instrument_id)
                if prev is not None and prev.avg_price > 0:
                    snapshot.avg_price = prev.avg_price
            new_ver = self._version.get(snapshot.instrument_id, 0) + 1
            self._version[snapshot.instrument_id] = new_ver
            snapshot.version = new_ver
            # J3-B2 PSOT-B2-01：调用方构造快照通常不带时间戳（默认 0），入库前
            # 补齐（已有值尊重不覆盖）。经 IPC wire_schema / ai_tools 对外可见。
            if snapshot.last_update_ns <= 0:
                snapshot.last_update_ns = _time.time_ns()
            if abs(snapshot.net_quantity) < 1e-10:
                self._positions.pop(snapshot.instrument_id, None)
            else:
                self._positions[snapshot.instrument_id] = snapshot
            self._feed_write_ts[snapshot.instrument_id] = _time.monotonic()
            self._last_protected_version[snapshot.instrument_id] = new_ver

    def update_from_nt(
        self,
        instrument_id: str,
        net_qty: int,
        avg_cost: float = 0.0,
    ) -> None:
        """从 NT Portfolio 同步单个标的的持仓 (便捷入口).

        R2F-302（2026-08-17）：仅更新该标的，**不触发 stale 清理**——此前
        直接委托 :meth:`update_batch_from_nt` 会让 store 内所有其它标的被
        「不在本次 nt_ids 中」误判为 stale 而清除（调用即清仓）。
        """
        self.update_batch_from_nt({instrument_id: (net_qty, avg_cost)}, prune_stale=False)

    def apply_corporate_action(
        self, instrument_id: str, net_qty: int, *, avg_price: float = 0.0
    ) -> None:
        """应用公司行为后的持仓快照，不伪造成交事件。"""
        import time as _time

        with self._lock:
            new_ver = self._version.get(instrument_id, 0) + 1
            self._version[instrument_id] = new_ver
            if abs(net_qty) < 1e-10:
                self._positions.pop(instrument_id, None)
                return
            previous = self._positions.get(instrument_id)
            self._positions[instrument_id] = PositionSnapshot(
                instrument_id=instrument_id,
                net_quantity=float(net_qty),
                long_quantity=float(max(net_qty, 0)),
                short_quantity=float(max(-net_qty, 0)),
                avg_price=float(avg_price or (previous.avg_price if previous else 0.0)),
                source=SourceOfTruth.CORPORATE_ACTION,
                version=new_ver,
                last_update_ns=_time.time_ns(),
            )
            self._feed_write_ts[instrument_id] = _time.monotonic()
            self._last_protected_version[instrument_id] = new_ver

    def record_daily_return(self, instrument_id: str, ret: float, *, max_len: int = 260) -> None:
        """追加日收益样本 (供 ``get_returns_series`` / 相关性工具)."""
        iid = str(instrument_id or "").strip()
        if not iid:
            return
        with self._returns_lock:
            buf = self._returns_history.setdefault(iid, [])
            buf.append(float(ret))
            if len(buf) > int(max_len):
                del buf[: len(buf) - int(max_len)]

    def daily_returns_lock(self) -> AbstractContextManager[bool]:
        """让日结读取基线与批量提交共用同一把锁，跨 writer 实例也幂等。"""
        return self._returns_lock

    def daily_return_baseline(self, account_id: str) -> tuple[str, dict[str, float]] | None:
        """返回最近已提交的带日期权益；当前持仓快照不参与历史基线。"""
        with self._returns_lock:
            baseline = self._daily_equities.get(account_id)
            return (baseline[0], dict(baseline[1])) if baseline else None

    def commit_daily_returns(
        self,
        account_id: str,
        biz_date: str,
        equities: dict[str, float],
        returns: dict[str, float],
        *,
        max_len: int = 260,
    ) -> None:
        """原子提交整个账户日结：先准备全部序列，最后推进权益日期。

        与收益序列同属本 Store 权威；持久恢复只能使用本账户完整快照。
        不推断盘中损益行为收益完成凭证，不混合不同账户的同标的样本。
        """
        with self._returns_lock:
            baseline = self._daily_equities.get(account_id)
            if baseline and biz_date <= baseline[0]:
                raise ValueError("日结日期必须严格晚于已提交基线")
            staged = dict(self._account_returns_history)
            for iid, ret in returns.items():
                key = (account_id, iid)
                staged[key] = [*staged.get(key, []), float(ret)][-max(1, int(max_len)) :]
            next_equities = dict(self._daily_equities)
            next_equities[account_id] = (biz_date, dict(equities))
            self._account_returns_history = staged
            self._daily_equities = next_equities

    def export_daily_returns_account(self, account_id: str) -> dict:
        """导出本账户收益权威的持久快照；不含仓位、成本或其他账户。"""
        with self._returns_lock:
            baseline = self._daily_equities.get(account_id)
            return {
                "account_id": account_id,
                "baseline": [baseline[0], dict(baseline[1])] if baseline else None,
                "returns": {
                    iid: list(values)
                    for (account, iid), values in self._account_returns_history.items()
                    if account == account_id
                },
            }

    def restore_daily_returns_account(self, account_id: str, snapshot: dict) -> None:
        """校验完整快照后一次恢复；已有更晚水位保持不变，坏数据不部分写入。"""
        from datetime import date

        if snapshot.get("account_id") != account_id:
            raise ValueError("收益快照账户不匹配")
        raw_baseline = snapshot.get("baseline")
        raw_returns = snapshot.get("returns")
        if not isinstance(raw_returns, dict):
            raise ValueError("收益快照缺少序列映射")
        baseline = None
        if raw_baseline is not None:
            if not isinstance(raw_baseline, (list, tuple)) or len(raw_baseline) != 2:
                raise ValueError("收益快照基线格式非法")
            day, values = raw_baseline
            if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
                raise ValueError("收益快照基线日期非法")
            if not isinstance(values, dict) or not values:
                raise ValueError("收益快照基线权益为空")
            if any(
                not isinstance(iid, str)
                or not iid
                or isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                or value <= 0
                for iid, value in values.items()
            ):
                raise ValueError("收益快照基线权益非法")
            baseline = (day, {iid: float(value) for iid, value in values.items()})
        staged_returns = {}
        for iid, values in raw_returns.items():
            if not isinstance(iid, str) or not iid or not isinstance(values, list):
                raise ValueError("收益快照序列格式非法")
            if any(
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(value)
                for value in values
            ):
                raise ValueError("收益快照序列值非法")
            staged_returns[(account_id, iid)] = [float(value) for value in values]
        if baseline is None and staged_returns:
            raise ValueError("收益序列不能没有日期基线")
        with self._returns_lock:
            current = self._daily_equities.get(account_id)
            if current is not None and (baseline is None or current[0] >= baseline[0]):
                return
            returns = {
                key: values
                for key, values in self._account_returns_history.items()
                if key[0] != account_id
            }
            returns.update(staged_returns)
            equities = dict(self._daily_equities)
            if baseline is not None:
                equities[account_id] = baseline
            self._account_returns_history = returns
            self._daily_equities = equities

    def get_returns_series(
        self,
        instrument_id: str,
        *,
        lookback: int = 60,
        account_id: str | None = None,
    ) -> list[float]:
        """返回标的近期日收益序列; 无历史则空列表.

        ``query_correlation`` 等工具依赖本接口; 由日终/成交路径调用
        ``record_daily_return`` 填充. 未填充时工具降级 insufficient_returns_history.
        """
        iid = str(instrument_id or "").strip()
        with self._returns_lock:
            if account_id is not None:
                buf = list(self._account_returns_history.get((account_id, iid), []))
            else:
                account_series = [
                    values
                    for (_, code), values in self._account_returns_history.items()
                    if code == iid
                ]
                # 旧消费方没有账户维度时，歧义须显式空历史，不能把两户同日当两天。
                buf = (
                    list(account_series[0])
                    if len(account_series) == 1
                    else ([] if account_series else list(self._returns_history.get(iid, [])))
                )
        if lookback > 0:
            return buf[-int(lookback) :]
        return buf

    def get(self, instrument_id: str) -> PositionSnapshot | None:
        """获取指定标的的最新权威持仓快照."""
        with self._lock:
            return self._positions.get(instrument_id)

    def get_all(self) -> dict[str, PositionSnapshot]:
        """获取全部持仓快照的浅拷贝."""
        with self._lock:
            return dict(self._positions)

    def get_net_positions(self) -> dict[str, float]:
        """返回 ``{instrument_id: net_quantity}`` 映射 (用于 Guard 快速查询)."""
        with self._lock:
            return {
                iid: snap.net_quantity
                for iid, snap in self._positions.items()
                if abs(snap.net_quantity) >= 1e-10
            }

    def get_long_positions(self) -> dict[str, float]:
        """返回 ``{instrument_id: long_quantity}`` 映射 (仅多头手数 > 0 的标的).

        与 :meth:`get_net_positions` 同形,供期货风控横切 helper(§11 G0)及 B 块
        多空敞口计算读「多头手数」原料.**只读现有字段,不自行推导.**

        .. note:: 权威源边界(§11 G0 决策 X)

           期货多空真值的权威账本是
           ``adapters.ctp.position_ledger.CtpPositionLedger``(分 多/空 × 今/昨 手数).
           ``PositionSnapshot.long_quantity`` 当前**仅在
           ``position_converter.fund_positions_to_snapshots`` 转换路径填充**
           (原 ``reconcile_with_broker`` 对账路径已随 DQ-XTC-031 死路径删除,
           2026-08-19).成交主路径(``update_from_feed`` / ``update_batch_from_nt`` /
           ``update_from_tracker``)及 NT Portfolio 同步暂不填(NT 只回 net_qty,无原生
           多空拆分)→ 本访问器对主路径标的**如实返回 0**.

           已裁决(2026-09-18 用户, 约束 G0-LS-1):**不扩**本路径填充 long/short.
           A 股现货无多空方向,net 即真值,填 long/short 会伪造方向性声明;
           期货多空真值经 ``CtpPositionLedger`` 注入 NEG/EPG(§11 决策 X),在本 store
           再写一份即撞 ``authority_sources.md`` 硬性约束 1「同语义双实现」.
           **G0-LS-1(须遵守)**:任何把**期货**持仓写入本 store 的**新**路径必须同时
           填充 long/short,否则 ``liquidity_risk_monitor`` 的 gross 口径
           (``max(|long|+|short|, |net|)``)退化为 ``|net|``,多空对冲后净额≈0 会
           低估敞口(BUG-004 / C-10 同型缺陷).
           权威登记:``.trae/rules/authority_sources.md`` 权威行「期货多空持仓真值」
           + 硬性约束第 5 条;决策依据存档 ``docs/audit-archive/batch-20260930/期货多空填充范围_裁决与边界登记_20260918.md``.
        """
        with self._lock:
            return {
                iid: snap.long_quantity
                for iid, snap in self._positions.items()
                if abs(snap.long_quantity) >= 1e-10
            }

    def get_short_positions(self) -> dict[str, float]:
        """返回 ``{instrument_id: short_quantity}`` 映射 (仅空头手数 > 0 的标的).

        语义与权威源边界同 :meth:`get_long_positions`(期货多空真值权威 =
        ``CtpPositionLedger``;主路径暂不填充 ``short_quantity`` → 如实返回 0).
        """
        with self._lock:
            return {
                iid: snap.short_quantity
                for iid, snap in self._positions.items()
                if abs(snap.short_quantity) >= 1e-10
            }

    def reconcile(self, external: dict[str, PositionSnapshot], source_label: str) -> list[str]:
        """对账: 将外部来源与权威源对比, 返回不一致的标的列表.

        Parameters
        ----------
        external : dict
            外部来源的持仓快照, 如 ``position_tracker`` 的累计结果.
        source_label : str
            外部来源标签, 用于日志.

        Returns
        -------
        list[str]
            不一致的 ``instrument_id`` 列表. 若为空则完全一致.
        """
        mismatches: list[str] = []
        with self._lock:
            for iid, ext_snap in external.items():
                auth = self._positions.get(iid)
                if auth is None:
                    if abs(ext_snap.net_quantity) > 1e-10:
                        mismatches.append(iid)
                        logger.warning(
                            f"对账不一致 [{source_label}]: {iid} 存在 {ext_snap.net_quantity} "
                            f"但权威源无持仓记录"
                        )
                elif abs(auth.net_quantity - ext_snap.net_quantity) > 1e-10:
                    mismatches.append(iid)
                    logger.warning(
                        f"对账不一致 [{source_label}]: {iid} "
                        f"权威源={auth.net_quantity}, {source_label}={ext_snap.net_quantity}"
                    )
        return mismatches

    def reset(self) -> None:
        """清除所有持仓数据 (仅用于测试/重置)."""
        with self._lock:
            self._positions.clear()
            self._version.clear()
            self._last_protected_version.clear()
            self._feed_write_ts.clear()
            # R2F-314（2026-08-17）：补清 _returns_history——原漏清导致
            # record_daily_return 接线后测试间/单例 shutdown 复位残留历史。
            with self._returns_lock:
                self._returns_history.clear()
                self._daily_equities.clear()
                self._account_returns_history.clear()


# ── 全局单例 ────────────────────────────────────────────────────

from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_get_position_store_impl, _reset_position_store_impl = threadsafe_lazy_with_shutdown(
    PositionStore, lambda s: s.reset()
)
get_position_store = _get_position_store_impl


def reset_position_store() -> None:
    _reset_position_store_impl()
