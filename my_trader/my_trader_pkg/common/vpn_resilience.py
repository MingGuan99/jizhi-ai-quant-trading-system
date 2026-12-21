"""VPN 断线自适应 + 本地数据缓存

处理 VPN 隧道中断时的状态保持与自动恢复.

核心能力
--------
1. **连接健康检测** — TCP keepalive + 应用层心跳双保险
2. **本地数据缓存** — 断线期间缓存行情/订单状态到本地 SQLite
3. **自动重连** — 指数退避 + 抖动，防止惊群效应
4. **状态恢复** — 重连后恢复订单簿快照和持仓状态
5. **离线模式降级** — 长时间断线时前端以只读模式继续服务

环境变量
--------
- ``MT_VPN_RECONNECT_INITIAL_S`` : 首次重连等待秒数（默认 1）
- ``MT_VPN_RECONNECT_MAX_S``    : 最大重连等待秒数（默认 60）
- ``MT_VPN_RECONNECT_MAX_ATTEMPTS`` : 最大重连次数（默认 100，≈1小时）
- ``MT_VPN_OFFLINE_CACHE_ENABLED``  : 启用离线缓存（默认 "1"）

P02 收敛 (2026-05-07):
  - OfflineCache 改用 persistence.get_pool() 统一连接池
  - 配置项收敛到 ConfigManager
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
from collections import deque
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from .clock import clock
from my_trader_pkg.engine.persistence import get_pool

# C-19 修复：使用 configs 权威源
from my_trader_pkg.configs import get_config

logger = logging.getLogger(__name__)

# 配置收敛
_cfg = get_config()
_MAX_CACHE_ENTRIES = 10000
_CACHE_DB_DIR = Path(_cfg.get("vpn.cache_dir", "logs/vpn_cache"))


# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: vpn.*); 保留 _env_*
# 别名 import 因 tests/test_vpn_resilience.py 直接 from vpn_resilience import
# _env_bool / _env_float / _env_int 测试这些 helper 行为.

from my_trader_pkg.configs import get_config as _vpn_cfg_get


class OfflineCache:
    """离线缓存：断线期间暂存行情/订单事件到内存 + SQLite.

    双层存储：
    - 内存队列：高吞吐、低延迟（最近 100 条）
    - SQLite 落盘：持久化，重启不丢（最近 10000 条）

    P02 收敛: 使用 persistence.get_pool() 统一连接池
    """

    def __init__(self) -> None:
        # 构造期读最新单例 (而非 import 期冻结的模块级 _cfg), 使 reset_config()+env
        # 能感知 MT_VPN_OFFLINE_CACHE_ENABLED 开关 (schema: vpn.offline_cache_enabled)。
        self._enabled = get_config().get_bool("vpn.offline_cache_enabled", True)
        self._lock = threading.Lock()
        self._queue: deque[dict[str, Any]] = deque(maxlen=100)
        self._db_path = _CACHE_DB_DIR / "offline_cache.db"
        self._pool: Any = None
        self._count = 0
        if self._enabled:
            self._init_db()

    def _get_conn(self) -> Any:
        """获取数据库连接（从统一连接池）."""
        if self._pool is None:
            self._pool = get_pool()
        return self._pool.get()

    def _init_db(self) -> Any:
        try:
            _CACHE_DB_DIR.mkdir(parents=True, exist_ok=True)
            conn = self._get_conn()
            # M-48 fix: 启用 WAL 模式，提升并发读写性能
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS offline_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts REAL NOT NULL,
                    event_type TEXT NOT NULL,
                    instrument_id TEXT,
                    payload TEXT NOT NULL
                )
            """)
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_offline_ts ON offline_events(ts)
            """)
        except Exception as e:
            logger.warning("OfflineCache SQLite 初始化失败: %s", e)

    def put(self, event_type: str, payload: dict[str, Any], instrument_id: str = "") -> None:
        if not self._enabled:
            return
        entry = {
            "ts": clock.wall_sec(),
            "event_type": event_type,
            "instrument_id": instrument_id,
            "payload": payload,
        }
        with self._lock:
            self._queue.append(entry)
            self._count += 1
            if self._count % 10 == 0:
                self._flush_to_db()

    def _flush_to_db(self) -> Any:
        try:
            conn = self._get_conn()
            entries_to_flush = list(self._queue)
            # BUG-002 修复：连接池为 autocommit（isolation_level=None），逐条 INSERT 会
            # 立即提交。原实现若第 N 条失败，前 N-1 条已落库但 self._queue 未清空，下次
            # flush 会重复 INSERT（offline_events 无唯一约束）→ drain() 返回重复事件、
            # 下游可能重复处理交易信号。改用显式事务包裹整批：任一条失败则 ROLLBACK
            # 整批，队列保持不变以待重试，杜绝部分写入产生的冗余行。
            try:
                conn.execute("BEGIN")
                for entry in entries_to_flush:
                    conn.execute(
                        "INSERT INTO offline_events (ts, event_type, instrument_id, payload) "
                        "VALUES (?, ?, ?, ?)",
                        (
                            entry["ts"],
                            entry["event_type"],
                            entry["instrument_id"],
                            json.dumps(entry["payload"], ensure_ascii=False, allow_nan=False),
                        ),
                    )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            self._queue.clear()
            conn.execute(
                """
                DELETE FROM offline_events
                WHERE id NOT IN (
                    SELECT id FROM offline_events ORDER BY id DESC LIMIT ?
                )
            """,
                (_MAX_CACHE_ENTRIES,),
            )
        except Exception as e:
            logger.warning("OfflineCache 落盘失败: %s", e)

    def drain(self) -> list[dict[str, Any]]:
        """排空缓存并返回所有事件（按时间排序）."""
        with self._lock:
            self._flush_to_db()
            entries: list[dict[str, Any]] = []
            try:
                conn = self._get_conn()
                rows = conn.execute(
                    "SELECT ts, event_type, instrument_id, payload FROM offline_events ORDER BY ts"
                ).fetchall()
                for ts_val, evt_type, inst_id, payload_str in rows:
                    try:
                        payload = json.loads(payload_str)
                    except json.JSONDecodeError:
                        payload = {}
                    entries.append(
                        {
                            "ts": ts_val,
                            "event_type": evt_type,
                            "instrument_id": inst_id,
                            "payload": payload,
                        }
                    )
                conn.execute("DELETE FROM offline_events")
            except Exception as e:
                logger.warning("OfflineCache 排空失败: %s", e)
            self._count = 0
        return entries

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self._enabled,
                "queue_size": len(self._queue),
                "total_cached": self._count,
                "db_path": str(self._db_path),
            }

    def close(self) -> None:
        self._pool = None


class VpnReconnectManager:
    """VPN 弹性 / 离线缓存场景的 async 重连管理器.

    A-19 收敛 (2026-05-09): 类名改为 ``VpnReconnectManager`` 避免与
    ``adapters.huaxin.market.reconnect_manager.ReconnectManager`` (thread 版)
    同名混淆. 模块底部保留 ``ReconnectManager = VpnReconnectManager`` 别名
    向后兼容现有 import.

    指数退避 + 随机抖动的自动重连，支持：
    - 可配置的退避参数
    - 每个重连循环的状态回调
    - 最大重连次数限制
    - 成功/失败钩子
    """

    def __init__(
        self,
        *,
        initial_delay_s: float | None = None,
        max_delay_s: float | None = None,
        max_attempts: int | None = None,
        connect_timeout_s: float | None = None,
        on_state_change: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        # C-04 收敛（2026-05-07）：复用 ``common.retry.RetryPolicy`` 统一退避.
        # 旧实现在 next_delay 内自写 ``base * 2**(attempt-1) + jitter``，与
        # market/reconnect_manager 已用的 RetryPolicy 不一致；本次切换到统一源，
        # 行为等价（指数退避 + 抖动 + max cap）.
        from my_trader_pkg.common.retry import RetryPolicy as _RetryPolicy

        _vpn_cfg = _vpn_cfg_get()
        self._initial_delay = initial_delay_s or _vpn_cfg.get_float("vpn.reconnect_initial_s", 1.0)
        self._max_delay = max_delay_s or _vpn_cfg.get_float("vpn.reconnect_max_s", 60.0)
        self._max_attempts = max_attempts or _vpn_cfg.get_int("vpn.reconnect_max_attempts", 100)
        # 单次 connect_fn 超时；默认 30s。单测可压到毫秒级避免卡死门禁。
        self._connect_timeout_s = (
            float(connect_timeout_s)
            if connect_timeout_s is not None
            else float(_vpn_cfg.get_float("vpn.connect_timeout_s", 30.0))
        )
        self._on_state_change = on_state_change

        self._policy = _RetryPolicy(
            max_attempts=self._max_attempts,
            base_delay=self._initial_delay,
            backoff_factor=2.0,
            max_delay=self._max_delay,
            jitter=True,
        )

        self._attempt = 0
        self._state = "connected"
        self._last_reconnect_time: float = 0.0

    @property
    def state(self) -> str:
        return self._state

    @property
    def attempt(self) -> int:
        return self._attempt

    @property
    def last_reconnect_time(self) -> float:
        return self._last_reconnect_time

    def _notify_state(self, state: str, extra: dict[str, Any] | None = None) -> None:
        self._state = state
        if self._on_state_change:
            try:
                info = {"state": state, "attempt": self._attempt}
                if extra:
                    info.update(extra)
                self._on_state_change(state, info)
            except Exception:
                logger.exception("状态回调异常")

    def next_delay(self) -> float:
        """计算下一次重连等待时间（C-04：委托到 common.retry.RetryPolicy）."""
        # 用 self._attempt（当前次数）作为 RetryPolicy.delay_for_attempt 入参；
        # 该方法内部 attempt < 1 时夹紧到 1，保证"指数退避只增不减".
        return float(self._policy.delay_for_attempt(self._attempt))

    async def run_loop(
        self,
        connect_fn: Callable[[], Awaitable[Any]],
        *,
        on_before_reconnect: Callable[[], None | Awaitable[None]] | None = None,
        on_after_reconnect: Callable[[], None | Awaitable[None]] | None = None,
    ) -> None:
        """运行重连循环.

        当连接断开时自动调用 connect_fn 尝试重连.
        每次重连之间等待指数退避延迟.

        Parameters
        ----------
        connect_fn : callable
            连接函数.返回非 None 表示连接成功.
        on_before_reconnect : callable, optional
            重连前钩子（如清理旧连接）；支持同步或 async (coroutine 会被 await).
        on_after_reconnect : callable, optional
            重连成功后的钩子（如恢复订阅）；支持同步或 async.
        """
        while self._attempt < self._max_attempts:
            self._attempt += 1
            delay = self.next_delay()

            logger.info(
                "重连尝试 %d/%d, 等待 %.1fs",
                self._attempt,
                self._max_attempts,
                delay,
            )
            self._notify_state("reconnecting", {"delay": delay})

            await asyncio.sleep(delay)

            if on_before_reconnect:
                try:
                    res = on_before_reconnect()
                    if asyncio.iscoroutine(res):
                        await res
                except Exception:
                    logger.exception("重连前钩子异常")

            try:
                self._last_reconnect_time = clock.wall_sec()
                result = await asyncio.wait_for(connect_fn(), timeout=self._connect_timeout_s)
                if result is not None:
                    successful_attempt = self._attempt
                    self._attempt = 0
                    self._state = "connected"
                    logger.info("重连成功 (attempt #%d)", successful_attempt)
                    self._notify_state("connected")

                    if on_after_reconnect:
                        try:
                            res = on_after_reconnect()
                            if asyncio.iscoroutine(res):
                                await res
                        except Exception:
                            logger.exception("重连后钩子异常")
                    return
            except TimeoutError:
                logger.warning(f"重连超时 (attempt #{self._attempt})")
            except Exception as e:
                logger.warning(f"重连失败 (attempt #{self._attempt}): {e}")

        logger.critical(
            "重连已达上限 (%d 次)，进入离线模式",
            self._max_attempts,
        )
        self._notify_state("offline", {"max_attempts": self._max_attempts})

    def reset(self) -> None:
        self._attempt = 0
        self._state = "connected"

    _VALID_STATES = frozenset({"connected", "disconnected", "reconnecting", "offline"})

    def restore_state(
        self,
        state: str,
        attempt: int,
        last_reconnect_time: float,
    ) -> None:
        if state not in self._VALID_STATES:
            raise ValueError(f"Invalid state: {state}")
        if attempt < 0:
            raise ValueError(f"Attempt must be non-negative: {attempt}")
        if last_reconnect_time < 0:
            raise ValueError(f"Invalid timestamp: {last_reconnect_time}")
        self._state = state
        self._attempt = attempt
        self._last_reconnect_time = last_reconnect_time

    def get_stats(self) -> dict[str, Any]:
        return {
            "state": self._state,
            "attempt": self._attempt,
            "max_attempts": self._max_attempts,
            "next_delay": self.next_delay(),
            "last_reconnect_time": self._last_reconnect_time,
            "settings": {
                "initial_delay_s": self._initial_delay,
                "max_delay_s": self._max_delay,
            },
        }


class VPNResilienceManager:
    """VPN 断线自适应主管理器.

    组合 ReconnectManager + OfflineCache，提供完整的断线恢复方案.

    使用场景
    --------
    Engine 侧（行情/交易链路断线）::

        mgr = VPNResilienceManager()
        await mgr.run_with_resilience(
            connect_fn=create_huaxin_connection,
            on_disconnected=stop_strategies,
            on_reconnected=restore_subscriptions,
        )

    Web 侧（前端 WS 断线）::

        mgr = VPNResilienceManager()
        mgr.cache_event("quote", {"symbol": "600000", "price": 10.50})
    """

    def __init__(self) -> None:
        self._reconnect = ReconnectManager()
        self._cache = OfflineCache()
        self._disconnected_since: float = 0.0
        self._lock = threading.Lock()

    def mark_disconnected(self) -> None:
        with self._lock:
            if self._disconnected_since == 0:
                self._disconnected_since = clock.wall_sec()
            self._reconnect._notify_state("disconnected")

    def mark_connected(self) -> None:
        with self._lock:
            self._disconnected_since = 0.0
            self._reconnect.reset()

    def cache_event(
        self, event_type: str, payload: dict[str, Any], instrument_id: str = ""
    ) -> None:
        self._cache.put(event_type, payload, instrument_id)

    def drain_cache(self) -> list[dict[str, Any]]:
        return self._cache.drain()

    @property
    def is_disconnected(self) -> bool:
        with self._lock:
            return self._disconnected_since > 0

    @property
    def disconnected_duration_s(self) -> float:
        with self._lock:
            if self._disconnected_since == 0:
                return 0.0
            return clock.wall_sec() - self._disconnected_since

    async def run_with_resilience(
        self,
        connect_fn: Callable[[], Any],
        *,
        on_disconnected: Callable[[], Any] | None = None,
        on_reconnected: Callable[[], Any] | None = None,
    ) -> None:
        """以断线恢复能力运行连接.

        连接断开时：
        1. 标记 disconnected，调用 on_disconnected 钩子
        2. 启动缓存（自动记录行情/订单事件）
        3. 启动指数退避重连
        4. 重连成功后排空缓存，调用 on_reconnected 钩子

        Parameters
        ----------
        connect_fn : callable
            建立连接的异步函数.
        on_disconnected : callable, optional
            断线时触发的回调.
        on_reconnected : callable, optional
            重连后触发的回调.
        """

        async def _connect() -> Any:
            try:
                await connect_fn()
                return True
            except Exception as e:
                logger.warning("VPNResilience: 连接尝试失败: %s", e)
                return None

        async def _before() -> None:
            self.mark_disconnected()
            if on_disconnected:
                try:
                    await on_disconnected() if asyncio.iscoroutinefunction(
                        on_disconnected
                    ) else on_disconnected()
                except Exception:
                    logger.exception("断线钩子异常")

        async def _after() -> None:
            self.mark_connected()
            cached_events = self.drain_cache()
            if cached_events:
                logger.info("VPNResilience: 恢复 %d 条缓存事件", len(cached_events))
            if on_reconnected:
                try:
                    await on_reconnected() if asyncio.iscoroutinefunction(
                        on_reconnected
                    ) else on_reconnected()
                except Exception:
                    logger.exception("重连钩子异常")

        await self._reconnect.run_loop(
            _connect,
            on_before_reconnect=_before,
            on_after_reconnect=_after,
        )

    def get_stats(self) -> dict[str, Any]:
        return {
            "is_disconnected": self.is_disconnected,
            "disconnected_duration_s": self.disconnected_duration_s,
            "reconnect": self._reconnect.get_stats(),
            "cache": self._cache.get_stats(),
        }

    def close(self) -> None:
        self._cache.close()


# A-19 收敛: 向后兼容别名 — tests/test_vpn_resilience.py +
# tests/test_network_fault_injection.py + python/common/reconnect.py 文档
# 都用 ReconnectManager 字面 import. 新代码请用 VpnReconnectManager.
ReconnectManager = VpnReconnectManager
