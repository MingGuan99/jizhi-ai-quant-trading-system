"""Web 侧 IPC 桥

- 单例持有 :class:`EventsClient` 和 :class:`CommandClient`
- 启动时连 Engine 的两个 UDS，把事件灌进 :class:`DataStore`
- 提供 ``send_command`` 门面给 HTTP 路由调用

本模块设计为 **幂等且可重启**：Engine 先启动、Web 后启动 → 正常连上；Web
重启后会自动发 ``req_snapshot`` 重建本地状态。Engine 挂掉时 Web 继续提供
只读服务（缓存已有快照），所有命令下发返回 HTTP 503。
"""

from __future__ import annotations

import asyncio
import logging
import math
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, TypeVar

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.append(str(_PROJECT_ROOT))

import contextlib
from collections import OrderedDict

from my_trader_pkg.env_utils import env_bool, env_float, env_str
from my_trader_pkg.ipc import messages
from my_trader_pkg.ipc.web_client import CommandClient, EventsClient
from my_trader_pkg.level2_processor import (
    aggregate_10_to_5,
    compute_all_metrics,
)

try:
    from .schemas import (
        DataStore,
        OrderEventRecord,
        OrderEventType,
        PositionSnapshot,
        QuoteSnapshot,
        StrategyStatus,
    )
except ImportError:  # pragma: no cover
    from web_monitor.schemas import (
        DataStore,
        OrderEventRecord,
        OrderEventType,
        PositionSnapshot,
        QuoteSnapshot,
        StrategyStatus,
    )

logger = logging.getLogger(__name__)

_Default = TypeVar("_Default", float, int, None)


def _wire_float(value: Any, default: _Default) -> float | _Default:
    """沿用线载荷的宽松转换；缺失/非法值由字段自己的默认值决定。"""
    if value is None:
        return default
    try:
        number = float(value)
    except (ValueError, TypeError):
        return default
    if math.isnan(number) or math.isinf(number):
        return default
    return number


def _wire_int(value: Any, default: _Default) -> int | _Default:
    """整数载荷额外拒绝溢出，避免非法字段导致整条事件丢弃。"""
    if value is None:
        return default
    try:
        return int(value)
    except (ValueError, TypeError, OverflowError):
        return default


def _default_runtime_dir() -> str:
    """C-29 修复：委托到 ipc.socket_utils._runtime_dir 消除重复."""
    try:
        from my_trader_pkg.ipc.socket_utils import _runtime_dir

        return _runtime_dir()
    except ImportError:
        if sys.platform.startswith("linux"):
            xdg = env_str("XDG_RUNTIME_DIR")
            if xdg:
                return xdg
        return tempfile.gettempdir()


EVENTS_SOCK: str = env_str(
    "MT_IPC_EVENTS_SOCK", str(Path(_default_runtime_dir()) / "hx_events.sock")
)
CMDS_SOCK: str = env_str("MT_IPC_CMDS_SOCK", str(Path(_default_runtime_dir()) / "hx_cmds.sock"))
# G-002 (2026-08-16): 默认 3.0s 短于引擎命令执行超时 (engine_server._CMD_EXEC_TIMEOUT=10s) ——
# 慢命令在 3~10s 内成功时客户端假超时, 用户重试(新 message_id)绕过引擎幂等缓存 → 重复下单。
# 默认抬到 12s (10s + 2s 余量), MT_IPC_CMD_TIMEOUT 仍可覆盖。
COMMAND_TIMEOUT_SEC: float = max(0.5, min(env_float("MT_IPC_CMD_TIMEOUT", 12.0), 30.0))

# G35 修复 (2026-08-04): Engine 断连回测僵尸任务收割器 (reaper) 配置.
# - 低频周期检查 events 通道真实连接状态;
# - 断连需连续持续至少 _REAPER_CONFIRM_CYCLES 个周期才收割, 防单次抖动误杀;
# - 不引入任何基于时长的 job 超时判定 (长回测合法存在).
_REAPER_CHECK_INTERVAL_SEC: float = 30.0
_REAPER_CONFIRM_CYCLES: int = 2
_REAPER_REASON: str = "Engine 断连，任务中止"

# D-2 修复 (2026-08-05): /api/health 命令管道健康信号配置.
# 最后一次 IPC 命令往返成功距今超过该阈值且无更新往返 → cmd_state=stale.
# 仅供 health 纯内存读判定, 不引入主动探测命令 (不新增 IPC 流量/阻塞调用,
# 吸取 D-5/D-9 事件循环冻结系列教训).
_CMD_HEALTH_STALE_SEC: float = max(10.0, env_float("MT_HEALTH_CMD_STALE", 600.0))


class WebIPCBridge:
    """把 Engine 推来的事件写入 DataStore；把 Web 的命令发给 Engine。

    Parameters
    ----------
    data_store : DataStore
        Web 侧内存数据源（WebSocket 广播、REST GET 都从这里读）。
    ws_manager : optional
        如果提供，事件到达时也会通过 ``broadcast_to_topic`` 转给浏览器，
        保持旧 WebSocket 客户端体验。
    """

    def __init__(
        self,
        data_store: DataStore,
        ws_manager: Any | None = None,
        events_path: str | None = None,
        cmds_path: str | None = None,
    ) -> None:
        self._data_store = data_store
        self._ws_manager = ws_manager
        self._events_path = events_path or EVENTS_SOCK
        self._cmds_path = cmds_path or CMDS_SOCK

        self._events_client: EventsClient | None = None
        self._cmd_client: CommandClient | None = None

        self._engine_online: bool = False
        self._last_snapshot_ts: float = 0.0
        self._capability_snapshot: dict[str, Any] = {
            "schema_version": "capability.v2",
            "capabilities": [],
        }
        # D-2 修复: 记录最后一次 IPC 命令往返成功/失败 (纯内存, 供 /api/health
        # 的 engine.cmd_state 只读消费; 事件通道在线不代表命令管道可用).
        self._last_cmd_ok_ts: float = 0.0
        self._last_cmd_err_ts: float = 0.0
        self._last_cmd_err: str = ""
        # snapshot 重试状态：Engine 刚启动时 snapshot 可能尚未就绪，
        # 旧实现仅记日志后置 _engine_online=False，导致 Web 永远卡在"离线"。
        # 改为失败后 schedule 一个延迟重试任务，并用 token 防多重叠加。
        self._snapshot_retry_task: asyncio.Task[None] | None = None
        self._snapshot_retry_attempts: int = 0
        self._snapshot_retry_max: int = 6  # 5,10,20,30,60,120s ~ 4 分钟内放弃
        self._snapshot_retry_base_sec: float = 5.0

        # D5 修复 (2026-08-05): Engine IPC 断连 watchdog —— events 通道从
        # 已连接 → 断开时, 将仍处 PENDING/RUNNING 的回测任务置 FAILED,
        # 避免 Engine 死亡后任务永久 RUNNING (此前仅 _on_reconnect 补快照,
        # 无断连兜底)。只在「连过再断」边沿触发, 避免 Web 冷启动/Engine
        # 未就绪期间误杀从 DB 恢复的任务。
        # (与 G35 收割器并存: watchdog 边沿触发快速兜底, 收割器低频巡检幂等
        # 兼顾, 两者均只碰非终态任务, 重复触发无副作用。)
        self._conn_watchdog_task: asyncio.Task[None] | None = None
        self._conn_watchdog_was_connected: bool = False
        # 单测可覆写的轮询间隔 (生产 2s 足够, IPC 断连感知延迟可接受)
        self._conn_watchdog_interval: float = 2.0
        # G35 修复: Engine 断连收割器状态.
        # _engine_offline_streak: 连续检测到 events 断连的周期数 (在线即清零);
        # _reaped_this_outage: 同一次断连窗口只收割一次, 幂等防重复广播.
        self._reaper_task: asyncio.Task[None] | None = None
        self._engine_offline_streak: int = 0
        self._reaped_this_outage: bool = False
        self._backtest_original_tasks: set[asyncio.Task[None]] = set()

    @property
    def last_snapshot_ts(self) -> float:
        return self._last_snapshot_ts

    @property
    def capability_snapshot(self) -> dict[str, Any]:
        """最近一次 Engine 能力快照；桥未连接时保持未知空快照。"""

        return {
            "schema_version": self._capability_snapshot.get("schema_version", "capability.v2"),
            "capabilities": [
                dict(item)
                for item in self._capability_snapshot.get("capabilities", [])
                if isinstance(item, dict)
            ],
        }

    # ---------- 生命周期 -----------------------------------------------
    def start(self) -> None:
        """启动事件接收循环 + 命令通道。需要在 asyncio 事件循环中调用。"""
        if self._events_client is not None or self._cmd_client is not None:
            logger.warning("WebIPCBridge.start() called while already running, skipping")
            return
        self._events_client = EventsClient(
            self._events_path,
            on_event=self._on_event,
            on_reconnect=self._on_reconnect,
        )
        self._events_client.start()
        self._cmd_client = CommandClient(self._cmds_path, default_timeout=COMMAND_TIMEOUT_SEC)
        # D5: 启动断连 watchdog (与 events/cmds 同生命周期, stop() 中一并取消)
        try:
            loop = asyncio.get_running_loop()
            self._conn_watchdog_task = loop.create_task(self._connection_watchdog())
        except RuntimeError:
            logger.warning("D5: 无运行中 event loop, 断连 watchdog 未启动")
        # G35 修复: 启动低频收割检查任务 — Engine 断连时把僵尸回测 job 置 FAILED.
        self._reaper_task = asyncio.create_task(self._reaper_loop(), name="backtest_reaper")
        logger.info(f"WebIPCBridge 已启动 (events={self._events_path} cmds={self._cmds_path})")

    async def stop(self) -> None:
        # G35 修复: 先停收割器, 避免 stop 过程中误触发收割.
        if self._reaper_task is not None:
            self._reaper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._reaper_task
            self._reaper_task = None
        if self._conn_watchdog_task is not None:
            self._conn_watchdog_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._conn_watchdog_task
            self._conn_watchdog_task = None
        if self._snapshot_retry_task is not None:
            self._snapshot_retry_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._snapshot_retry_task
            self._snapshot_retry_task = None
        if self._events_client is not None:
            try:
                await self._events_client.stop()
            except Exception as e:
                logger.warning(f"Failed to stop events_client: {e}")
            self._events_client = None
        originals = tuple(self._backtest_original_tasks)
        for task in originals:
            task.cancel()
        if originals:
            await asyncio.gather(*originals, return_exceptions=True)
        self._backtest_original_tasks.clear()
        if self._cmd_client is not None:
            try:
                await self._cmd_client.close()
            except Exception as e:
                logger.warning(f"Failed to close cmd_client: {e}")
            self._cmd_client = None

    @property
    def engine_online(self) -> bool:
        return (
            self._engine_online
            and self._events_client is not None
            and self._events_client.connected
        )

    # ---------- D5: Engine IPC 断连兜底 --------------------------------
    async def _connection_watchdog(self) -> None:
        """轮询 events 通道连接状态, 检测「连过再断」边沿.

        EventsClient 自带自动重连但无 on_disconnect 钩子, 此处以 connected
        属性轮询补位: True→False 跳变时调 _fail_orphan_backtest_jobs 把
        PENDING/RUNNING 回测任务置 FAILED (Engine 死亡后运行中回测的结果
        永远无法回推, 任务不应继续显示 RUNNING)。重连回 True 后复位边沿
        状态; 断连期间的重复检测不会二次触发 (was_connected 已复位)。
        """
        while True:
            try:
                await asyncio.sleep(self._conn_watchdog_interval)
                client = self._events_client
                if client is None:
                    continue
                connected = bool(client.connected)
                if connected:
                    self._conn_watchdog_was_connected = True
                elif self._conn_watchdog_was_connected:
                    # 连过再断 → 断连兜底 (冷启动从未连上不触发)
                    self._conn_watchdog_was_connected = False
                    self._engine_online = False
                    logger.warning("D5: Engine IPC 断连, 将未终态回测任务置 FAILED")
                    # LV-B3-04（2026-09-17 清账）: 兜底扫描里含同步 SQLite 写
                    # （`BacktestJobRepo.upsert_job`）—— 原先整段跑在事件循环线程上，
                    # 断连瞬间的批量置 FAILED 会阻塞 loop。整段挪线程池：本路径是
                    # 低频边沿触发（连过再断），包线程池不改变任何幂等语义。
                    await asyncio.to_thread(self._fail_orphan_backtest_jobs)
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.warning(f"D5: 断连 watchdog 异常 (下轮继续): {e}")

    def _fail_orphan_backtest_jobs(self) -> None:
        """把仍处 PENDING/RUNNING 的回测任务置 FAILED (Engine 断连兜底).

        与 _ingest_backtest 终态保护协同: 只碰非终态任务, 已 DONE/FAILED/
        CANCELLED 的任务不受影响; 若 Engine 重连后晚到的 DONE 事件到达,
        _ingest_backtest 的 local 终态保护会保住 FAILED 不被覆盖。
        error_code 用权威码表 ENGINE_CRASH (引擎异常退出), error_hint
        显式说明 Engine IPC 断连原因。
        """
        try:
            from my_trader_pkg.engine.persistence import BacktestJobRepo

            from .routers import extras as _extras

            _hint = "Engine 进程断连, 运行中的回测任务被标记失败, 请重启 Engine 后重跑"
            for sjid, job in list(_extras._backtest_jobs.items()):
                job_raw: Any = job  # 运行时载荷可能违约，防御性守卫保留
                if not isinstance(job_raw, dict):
                    continue
                if job.get("status") not in ("PENDING", "RUNNING"):
                    continue
                updated = {
                    **job,
                    "status": "FAILED",
                    "error": "Engine IPC 断连, 回测任务被强制终止",
                    "error_code": "ENGINE_CRASH",
                    "error_hint": _hint,
                }
                _extras._backtest_jobs[sjid] = updated
                try:
                    BacktestJobRepo.upsert_job(updated)
                except Exception as e:
                    logger.warning(f"D5: 断连兜底持久化 job={sjid} 失败: {e}")
                logger.info(f"D5: 回测 job={sjid} 因 Engine 断连置 FAILED")
        except Exception as e:
            logger.warning(f"D5: _fail_orphan_backtest_jobs 异常: {e}")

    # ---------- D-2: 命令管道健康信号 (纯内存, health 只读) ----------
    def _note_cmd_success(self) -> None:
        """记录一次命令往返成功 (IPC 层送达 ack, 含业务 success=False).

        LV-B3-02 (2026-09-16): 墙钟存/比 —— NTP 前拨把 ok 翻 stale、回拨产出
        负 age 畸形展示。纯内存判活改 monotonic (与 ws_manager 心跳同口径)。
        """
        self._last_cmd_ok_ts = time.monotonic()

    def _note_cmd_error(self, err: str) -> None:
        """记录命令往返失败及简述 (限长防长错误文本内存膨胀)."""
        self._last_cmd_err_ts = time.monotonic()
        self._last_cmd_err = err[:200]

    def cmd_health(self) -> dict[str, Any]:
        """命令管道可用性信号, 供 /api/health 的 engine 段 (纯内存读, 无 IO).

        cmd_state 四态:
        - unknown: 尚未发生过任何命令往返 (Engine 未启动 / 未拉到 snapshot);
        - error  : 最近一次往返失败 (HMAC 认证不匹配 / 连接拒绝 / 超时等);
        - stale  : 最近一次成功往返距今超过 _CMD_HEALTH_STALE_SEC 且无更新往返;
        - ok     : 最近一次往返成功且在阈值内。
        """
        now = time.monotonic()
        ok_age = (now - self._last_cmd_ok_ts) if self._last_cmd_ok_ts > 0.0 else None
        err_age = (now - self._last_cmd_err_ts) if self._last_cmd_err_ts > 0.0 else None
        if ok_age is None and err_age is None:
            state = "unknown"
        elif self._last_cmd_err_ts > self._last_cmd_ok_ts:
            state = "error"
        elif ok_age is not None and ok_age > _CMD_HEALTH_STALE_SEC:
            state = "stale"
        else:
            state = "ok"
        return {
            "cmd_state": state,
            "last_cmd_ok_age_sec": round(ok_age, 3) if ok_age is not None else None,
            "last_cmd_error_age_sec": round(err_age, 3) if err_age is not None else None,
            "last_cmd_error": self._last_cmd_err or None,
        }

    # ---------- 事件分发 -----------------------------------------------
    async def _on_reconnect(self) -> None:
        """事件通道接上后立即拉取全量快照。失败则安排延迟重试。"""
        await self._fetch_snapshot_with_retry_on_failure()

    async def _fetch_snapshot_with_retry_on_failure(self) -> None:
        """尝试拉 snapshot；失败时调度延迟重试，避免 Engine 启动时 Web 长期"离线"。"""
        try:
            if self._cmd_client is None:
                return
            snap: Any = await self._cmd_client.send(messages.REQ_SNAPSHOT, {}, timeout=5.0)
            if not isinstance(snap, dict):
                # F-039: 协议越界 —— snapshot 必须是 dict。非 dict 一律视为失败:
                # 不置 engine_online(旧实现先置 True 再发现类型不对, /readyz 会对
                # 坏数据报 ready)、不安排退避重试(重试不会让畸形响应变好),
                # 等事件通道下次重连再拉。
                logger.warning(f"snapshot 拉取返回非 dict 类型: {type(snap).__name__}，保持离线")
                self._engine_online = False
                self._note_cmd_error(f"snapshot 类型非法: {type(snap).__name__}")
                return
            self._ingest_snapshot(snap)
            self._last_snapshot_ts = time.time()
            self._engine_online = True
            # D-2: snapshot 也是一次真实命令管道往返, 成功即最早的 cmd_ok 证据.
            self._note_cmd_success()
            self._snapshot_retry_attempts = 0  # 成功 → 重置退避计数
            logger.info(
                f"snapshot 拉取完成: strategies={len(snap.get('strategies', []))} "
                f"positions={len(snap.get('positions', []))} "
                f"orders={len(snap.get('orders', []))}"
            )
            if self._ws_manager is not None:
                try:
                    await self._ws_manager.broadcast_to_topic(
                        "system.status",
                        {"type": "snapshot_loaded", "data": {"engine_online": True}},
                    )
                except Exception as e:
                    logger.debug(f"broadcast snapshot_loaded after reconnect: {e}")
        except TimeoutError:
            logger.warning("snapshot 拉取超时（Engine 可能暂未就绪），将延迟重试")
            self._engine_online = False
            self._note_cmd_error("snapshot 拉取超时")
            self._schedule_snapshot_retry()
        except ConnectionError as e:
            logger.warning(f"snapshot 拉取连接失败: {e}，将延迟重试")
            self._engine_online = False
            self._note_cmd_error(f"snapshot 连接失败: {e}")
            self._schedule_snapshot_retry()
        except Exception as e:
            logger.warning(f"snapshot 拉取失败（Engine 可能暂未就绪）: {e}，将延迟重试")
            self._engine_online = False
            self._note_cmd_error(f"snapshot 拉取失败: {type(e).__name__}: {e}")
            self._schedule_snapshot_retry()

    def _schedule_snapshot_retry(self) -> None:
        """以指数退避调度下一次 snapshot 重试。

        并发安全：多次失败不会堆积多个 task；若已有未完成的重试任务，直接返回。
        重试次数封顶（_snapshot_retry_max），超过后停止——避免 Engine 长期不
        可达时无限重试占用 event loop。
        """
        if self._cmd_client is None:
            return
        if self._snapshot_retry_task is not None and not self._snapshot_retry_task.done():
            return
        if self._snapshot_retry_attempts >= self._snapshot_retry_max:
            logger.warning(
                f"snapshot 重试已达上限 {self._snapshot_retry_max} 次；"
                "等待事件通道下次重连再触发拉取"
            )
            return
        attempt = self._snapshot_retry_attempts
        self._snapshot_retry_attempts += 1
        # 指数退避：5s, 10s, 20s, 30s, 60s, 120s（封顶）
        delay = min(self._snapshot_retry_base_sec * (2**attempt), 120.0)
        logger.info(f"调度 snapshot 第 {attempt + 1} 次重试（{delay:.1f}s 后）")
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            logger.warning("调度 snapshot 重试时 event loop 不可用，跳过")
            return
        self._snapshot_retry_task = loop.create_task(self._snapshot_retry_loop(delay))

    async def _snapshot_retry_loop(self, delay: float) -> None:
        try:
            await asyncio.sleep(delay)
        except asyncio.CancelledError:
            return
        await self._fetch_snapshot_with_retry_on_failure()

    async def _on_event(self, event_type: str, payload: dict[str, Any]) -> None:
        _t0 = time.monotonic()
        success = False
        try:
            if event_type == messages.EVT_ORDER_UPDATE:
                self._ingest_order(payload)
            elif event_type == messages.EVT_POSITION_UPDATE:
                self._ingest_position(payload)
            elif event_type == messages.EVT_QUOTE_UPDATE:
                self._ingest_quote(payload)
            elif event_type == messages.EVT_STRATEGY_STATUS:
                self._ingest_strategy(payload)
            elif event_type == messages.EVT_DASHBOARD_METRICS:
                self._ingest_metrics(payload)
            elif event_type == messages.EVT_SNAPSHOT_DATA:
                self._ingest_snapshot(payload)
            elif event_type == messages.EVT_ALERT:
                pass
            elif event_type == messages.EVT_ALGO_UPDATE:
                self._ingest_algo(payload)
            elif event_type == messages.EVT_BACKTEST_UPDATE:
                self._ingest_backtest(payload)
            elif event_type == messages.EVT_TCA_UPDATE:
                # TCA 已被 Engine 持久化到 SQLite，Web 侧不需缓存；只走 WS 转发给前端
                pass
            elif event_type == messages.EVT_ATTRIBUTION_UPDATE:
                # 同上：Engine 写表，前端走 REST 拉 + WS 实时推
                pass
            elif event_type == messages.EVT_ACCOUNT_STATUS:
                self._ingest_account_status(payload)
            elif event_type == messages.EVT_NAV_UPDATE:
                # NAV 估算无需落本地 _data_store: 实时值由 NAVActor 直接广播到
                # WS 'nav' 频道 (见 _event_to_ws_topics), 历史曲线走 SQLite/
                # REST 拉. 这里只 ack 一下不再 warning, 避免每 2s 刷一行噪声.
                pass
            elif event_type == messages.EVT_KLINE_UPDATE:
                # 服务端 1m K 线增量: 由 ``KlineBarAggregator`` 从 quote_update
                # 聚合, watch-list 已过滤. 不落本地 _data_store (历史 bars 走
                # ``/api/kline/bars`` REST), 只走 WS 'kline' 频道直推前端.
                pass
            elif event_type == messages.EVT_HELLO or event_type == messages.EVT_HELLO_ACK:
                pass
            else:
                # 降 debug: 单跑 web (HFT engine 没起) / 握手期 stale 事件 / 老版本 engine
                # 发的废弃事件类型每次都 warning, 实测启动 30s 内会刷 5-10 行干扰 IPC bridge
                # 与 auth 等关键 INFO 的阅读. 真正"开发期忘加路由"的遗漏可以 -v 跑或直接看
                # 心跳监控指标. NAV/KLINE/HELLO 已显式白名单, 剩下的 unknown 不值得每条都 warn.
                logger.debug(f"忽略未知事件类型: {event_type}")
                return
            success = True
        except Exception as e:
            logger.exception(f"处理事件 {event_type} 异常: {e}")

        if self._ws_manager is not None:
            _metrics = getattr(self._ws_manager, "_metrics_collector", None)
            if _metrics is not None:
                _elapsed_ns = (time.monotonic() - _t0) * 1e9
                _metrics.record_latency(_elapsed_ns)
                _metrics.record_throughput(1)

        if success and self._ws_manager is not None:
            # L2-N5: quote 事件的 L2 衍生层在两 topic 均无订阅者时短路
            _l2_layers = True
            if event_type == messages.EVT_QUOTE_UPDATE:
                _has_subs = getattr(self._ws_manager, "has_topic_subscribers", None)
                if callable(_has_subs):
                    _l2_layers = bool(_has_subs("l2_metrics")) or bool(_has_subs("l2_aggregated"))
            topic_msgs = _event_type_to_topic(event_type, payload, l2_layers=_l2_layers)
            # C3 修复 (2026-08-07): dashboard tick (Engine 1Hz) 顺带广播实时风险摘要
            # 到 'risk' 频道 — 计算与 /api/risk/summary 同一权威实现
            # (web_monitor.risk_summary.compute_risk_summary), 前端 RiskView 订阅
            # 推送替代 5s 盲轮询. 计算只读内存 data_store, 持仓量级小, 1Hz 开销可忽略;
            # 无订阅者时 broadcast_to_topic 自然空转.
            if event_type == messages.EVT_DASHBOARD_METRICS:
                try:
                    try:
                        from .risk_summary import compute_risk_summary
                    except ImportError:  # pragma: no cover - 顶层模块导入风格兜底
                        from web_monitor.risk_summary import compute_risk_summary

                    summary = compute_risk_summary(self._data_store)
                    # compute 内部异常时返回 {"error": ...}（REST 端点会按降级处理），
                    # WS 推送跳过该 payload —— 前端 riskSummary 只承载完整摘要，
                    # 降级由「Engine 离线 → 本地估算」路径表达。
                    if "error" not in summary:
                        topic_msgs.append(("risk", {"type": "risk_summary", "data": summary}))
                except Exception as e:
                    logger.debug(f"risk_summary 广播计算失败 (下轮 tick 重试): {e}")
            for topic, ws_msg in topic_msgs:
                try:
                    await self._ws_manager.broadcast_to_topic(topic, ws_msg)
                except (ConnectionError, asyncio.CancelledError) as e:
                    logger.debug(f"broadcast_to_topic({topic}) 连接错误: {e}")
                except Exception as e:
                    logger.debug(f"broadcast_to_topic({topic}): {e}")

    # ---------- 快照合并 -----------------------------------------------
    def _ingest_snapshot(self, snap: dict[str, Any]) -> None:
        if not snap or not isinstance(snap, dict):
            return
        raw_capabilities = snap.get("capabilities")
        if isinstance(raw_capabilities, dict) and isinstance(
            raw_capabilities.get("capabilities"), list
        ):
            self._capability_snapshot = {
                "schema_version": str(raw_capabilities.get("schema_version") or "capability.v2"),
                "capabilities": [
                    dict(item)
                    for item in raw_capabilities["capabilities"]
                    if isinstance(item, dict)
                ],
            }
        strategies = [s for s in (snap.get("strategies") or []) if s and isinstance(s, dict)]
        positions = [p for p in (snap.get("positions") or []) if p and isinstance(p, dict)]
        orders = [o for o in (snap.get("orders") or []) if o and isinstance(o, dict)]
        quotes = [q for q in (snap.get("quotes") or []) if q and isinstance(q, dict)]
        self._data_store.clear_all()
        for s in strategies:
            self._ingest_strategy(s)
        for p in positions:
            self._ingest_position(p)
        for o in orders:
            self._ingest_order(o)
        for q in quotes:
            self._ingest_quote(q)

    def _ingest_order(self, d: dict[str, Any]) -> None:
        if not d or not d.get("order_id"):
            return
        try:
            raw_status = d.get("status") or "SUBMITTED"
            try:
                status = OrderEventType(raw_status)
            except ValueError:
                # XFU-101R (2026-08-19): 未知 status 不得错误归类为 SUBMITTED（活跃态）。
                # 旧实现 fallback SUBMITTED 会把终态/中间态静默改写成「已报」——
                # 改单成功显示旧价（MODIFIED→SUBMITTED 还会被前端 rank 防线丢弃）、
                # 撤单被拒静默。fail-safe: 丢弃该事件并告警，UI 停留在上一个已知状态。
                logger.warning(
                    f"ingest_order: unknown status {raw_status!r}, dropping event "
                    f"(order_id={d.get('order_id')!r}) — 上游须将 NT 事件状态收敛到 wire 7 值"
                )
                return

            record = OrderEventRecord(
                order_id=str(d.get("order_id") or ""),
                instrument_id=str(d.get("instrument_id") or ""),
                side=str(d.get("side") or ""),
                order_type=str(d.get("order_type") or ""),
                quantity=_wire_float(d.get("quantity"), 0.0),
                filled_quantity=_wire_float(d.get("filled_quantity"), 0.0),
                avg_fill_price=_wire_float(d.get("avg_fill_price"), 0.0),
                status=status,
                strategy_id=str(d.get("strategy_id") or ""),
                # F-027: 透传 wire 层 account_id(多账户聚合字段),不得坍缩为默认值
                account_id=str(d.get("account_id") or "default"),
                timestamp_ns=_wire_int(d.get("timestamp_ns"), 0) or time.time_ns(),
                rejection_reason=str(d.get("rejection_reason") or ""),
                commission=_wire_float(d.get("commission"), 0.0),
                slippage=_wire_float(d.get("slippage"), 0.0),
            )
            self._data_store.add_order_event(record)
        except Exception as e:
            logger.warning(f"ingest_order: {e}  payload={d}")

    def _ingest_quote(self, d: dict[str, Any]) -> None:
        if not d or not d.get("instrument_id"):
            return
        try:
            last_price = _wire_float(d.get("last_price"), None)
            bid_price = _wire_float(d.get("bid_price"), None)
            ask_price = _wire_float(d.get("ask_price"), None)
            if last_price is None and bid_price is None and ask_price is None:
                return

            _open = _wire_float(d.get("open"), None)
            if _open is None:
                _open = _wire_float(d.get("open_price"), None)
            _high = _wire_float(d.get("high"), None)
            if _high is None:
                _high = _wire_float(d.get("high_price"), None)
            _low = _wire_float(d.get("low"), None)
            if _low is None:
                _low = _wire_float(d.get("low_price"), None)
            _close = _wire_float(d.get("pre_close"), None)
            if _close is None:
                _close = _wire_float(d.get("close_price"), None)
            if _close is None:
                _close = _wire_float(d.get("close"), None)
            _upper = _wire_float(d.get("upper_limit"), None)
            _lower = _wire_float(d.get("lower_limit"), None)

            raw_ts = _wire_int(d.get("timestamp_ns"), 0)
            timestamp_ns = raw_ts if raw_ts > 0 else time.time_ns()

            snap = QuoteSnapshot(
                instrument_id=str(d.get("instrument_id") or ""),
                exchange=str(d.get("exchange") or ""),
                bid_price=bid_price if bid_price is not None else -1.0,
                ask_price=ask_price if ask_price is not None else -1.0,
                bid_size=_wire_float(d.get("bid_size"), 0.0),
                ask_size=_wire_float(d.get("ask_size"), 0.0),
                last_price=last_price if last_price is not None else -1.0,
                volume=_wire_float(d.get("volume"), 0.0),
                turnover=_wire_float(d.get("turnover"), 0.0),
                open=_open if _open is not None else -1.0,
                high=_high if _high is not None else -1.0,
                low=_low if _low is not None else -1.0,
                pre_close=_close if _close is not None else -1.0,
                upper_limit=_upper if _upper is not None else -1.0,
                lower_limit=_lower if _lower is not None else -1.0,
                num_trades=_wire_int(d.get("num_trades"), 0),
                timestamp_ns=timestamp_ns,
                bid_prices=[
                    v
                    for v in (d.get("bid_prices") or [])
                    if isinstance(v, (int, float)) and math.isfinite(v)
                ],
                bid_sizes=[
                    v
                    for v in (d.get("bid_sizes") or [])
                    if isinstance(v, (int, float)) and math.isfinite(v)
                ],
                ask_prices=[
                    v
                    for v in (d.get("ask_prices") or [])
                    if isinstance(v, (int, float)) and math.isfinite(v)
                ],
                ask_sizes=[
                    v
                    for v in (d.get("ask_sizes") or [])
                    if isinstance(v, (int, float)) and math.isfinite(v)
                ],
            )
            self._data_store.update_quote(snap)
        except Exception as e:
            logger.warning(f"ingest_quote: {e}  payload={d}")

    def _ingest_position(self, d: dict[str, Any]) -> None:
        if not d or not d.get("instrument_id"):
            return
        try:
            _avg_entry = _wire_float(d.get("avg_entry_price"), 0.0)

            snap = PositionSnapshot(
                instrument_id=str(d.get("instrument_id") or ""),
                side=str(d.get("side") or "LONG"),
                # F-027: 透传 wire 层 account_id,与持仓表键的账户维度配套
                account_id=str(d.get("account_id") or "default"),
                quantity=max(0.0, _wire_float(d.get("quantity"), 0.0)),
                avg_entry_price=_avg_entry,
                unrealized_pnl=_wire_float(d.get("unrealized_pnl"), 0.0),
                realized_pnl=_wire_float(d.get("realized_pnl"), 0.0),
                margin_used=_wire_float(d.get("margin_used"), 0.0),
                timestamp_ns=max(0, _wire_int(d.get("timestamp_ns"), 0)) or time.time_ns(),
                today_qty=_wire_int(d.get("today_qty"), None),
                yesterday_qty=_wire_int(d.get("yesterday_qty"), None),
            )
            self._data_store.update_position(snap)
        except Exception as e:
            logger.warning(f"ingest_position: {e}  payload={d}")

    def _ingest_strategy(self, d: dict[str, Any]) -> None:
        if not d or not d.get("strategy_id"):
            return
        try:
            existing = self._data_store.get_strategy(str(d["strategy_id"]))

            def _pick(key: str, default: Any) -> Any:
                if key in d and d[key] is not None:
                    return d[key]
                return default

            def _safe_float(key: str, default: float = 0.0) -> float:
                v = _pick(key, default)
                try:
                    fv = float(v)
                except (ValueError, TypeError):
                    return default
                if math.isnan(fv) or math.isinf(fv):
                    return default
                return fv

            def _safe_int(key: str, default: int) -> int:
                # BUG-003 同根: 数值字段来自跨进程 IPC, 上游若发来非数字(如 "N/A"、
                # 浮点字符串 "3.5"), 裸 int() 抛 ValueError 被外层 try 吞 → 整条策略状态
                # 更新静默丢失。与 _safe_float 对称地兜底, 非数字降级为 default。
                v = _pick(key, default)
                try:
                    return int(v)
                # OverflowError: int(float('inf')) —— msgpack 原生支持 IEEE inf,
                # 不在 (ValueError, TypeError) 之列,需显式捕获否则逃逸丢整条事件。
                except (ValueError, TypeError, OverflowError):
                    return default

            # BUG-003 修复: parameters 来自跨进程 IPC 事件,上游若发来非 dict(字符串/
            # 整数等畸形载荷),原代码直接 .items() 抛 AttributeError,被外层 try 吞掉
            # 导致整条策略状态更新静默丢失。先做 isinstance 守卫,非 dict 降级为空 dict。
            _raw_params = _pick("parameters", existing.parameters if existing else {})
            _params = (
                {
                    k: (dict(v) if isinstance(v, dict) else list(v) if isinstance(v, list) else v)
                    for k, v in _raw_params.items()
                }
                if isinstance(_raw_params, dict)
                else {}
            )
            merged = StrategyStatus(
                strategy_id=str(d["strategy_id"]),
                strategy_name=str(
                    _pick("strategy_name", existing.strategy_name if existing else "")
                ),
                status=str(_pick("status", existing.status if existing else "RUNNING")),
                parameters=_params,
                position_count=_safe_int(
                    "position_count", existing.position_count if existing else 0
                ),
                order_count=_safe_int("order_count", existing.order_count if existing else 0),
                total_pnl=_safe_float("total_pnl", existing.total_pnl if existing else 0.0),
                win_rate=_safe_float("win_rate", existing.win_rate if existing else 0.0),
                sharpe_ratio=_safe_float(
                    "sharpe_ratio", existing.sharpe_ratio if existing else 0.0
                ),
                max_drawdown=_safe_float(
                    "max_drawdown", existing.max_drawdown if existing else 0.0
                ),
                trades_today=_safe_int("trades_today", existing.trades_today if existing else 0),
                last_update_ns=_safe_int("last_update_ns", time.time_ns()),
            )
            self._data_store.update_strategy(merged)
        except Exception as e:
            logger.warning(f"ingest_strategy: {e}  payload={d}")

    def _ingest_metrics(self, d: dict[str, Any]) -> None:
        if not d:
            return
        try:
            self._data_store.update_engine_metrics(d)
        except Exception as e:
            logger.warning(f"ingest_metrics: {e}  payload={d}")
        self._update_portfolio_cache(d)

    def _update_portfolio_cache(self, payload: dict[str, Any]) -> None:
        """E1（2026-12-03 用户现场）：dashboard tick 含有效账户数据时写 last-known-good。

        写入判据在 ``portfolio_cache`` 内（非 None 总权益或非空持仓才覆盖）：引擎
        data-only / 资产回调空窗的 tick 不含资金字段，不能拿它冲掉上一份好数据；
        有效 tick 则按字段合并更新，供断连 / Web 重启后的读取侧回填。
        """
        try:
            try:
                from .portfolio_cache import SNAPSHOT_KEYS, get_portfolio_cache
            except ImportError:
                from web_monitor.portfolio_cache import SNAPSHOT_KEYS, get_portfolio_cache

            snapshot = {key: payload.get(key) for key in SNAPSHOT_KEYS if key in payload}
            get_portfolio_cache().update(snapshot, payload.get("fund_as_of"))
        except Exception as e:  # 缓存是旁路能力，失败不得影响事件落库/WS 分发
            logger.warning(f"portfolio cache update 失败（非致命）: {e}")

    def _ingest_account_status(self, d: dict[str, Any]) -> None:
        if not d or not isinstance(d, dict):
            return
        try:
            from my_trader_pkg.execution.accounts import set_account_connected, set_active_account

            account_id = str(d.get("account_id", ""))
            if account_id:
                is_connected = bool(d.get("is_connected", False))
                set_account_connected(account_id, is_connected)
                if d.get("is_active"):
                    set_active_account(account_id)
        except ImportError:
            # WC-2 (2026-09-15 核心层审计): 装配断裂须可观测 —— 本链路有真实生产者
            # (引擎 G5-1 xttrader_lifecycle 状态翻转时发 EVT_ACCOUNT_STATUS),
            # accounts 模块导入失败会令前端 is_connected 镜像静默停更。事件仅在
            # 状态翻转时到达（低频），逐条 warning 不会刷屏。
            logger.warning("ingest_account_status: accounts 模块导入失败, 账户连接状态镜像不可用")
        except Exception as e:
            logger.warning(f"ingest_account_status: {e}")

    def _ingest_algo(self, d: dict[str, Any]) -> None:
        if not d or not isinstance(d, dict):
            return
        algo_id = d.get("id")
        if not algo_id:
            return
        try:
            from my_trader_pkg.engine.persistence import AlgoOrderRepo

            from .routers import extras as _extras

            _extras._algo_orders[str(algo_id)] = d
            AlgoOrderRepo.upsert(d)
            _extras._trim_lru_with_db(_extras._algo_orders, 1000, AlgoOrderRepo.delete)
        except Exception as e:
            logger.warning(f"ingest_algo: {e}")

    async def _ingest_backtest_original(self, event: dict[str, Any]) -> None:
        """极小终态帧只作引用；在线程中取回同一次运行的 schema1 原件。"""
        from my_trader_pkg.adapters.backtest_reproducibility import (
            stable_hash,
            validate_job_manifest,
        )
        from my_trader_pkg.adapters.backtest_runner import get_result_by_job_id

        try:
            job_id = str(event["job_id"])
            original = await asyncio.to_thread(get_result_by_job_id, job_id)
            if not isinstance(original, dict):
                raise ValueError("truncated backtest original missing")
            manifest = original.get("job_manifest")
            validate_job_manifest(manifest, result=original)
            if not isinstance(manifest, dict):
                raise ValueError("truncated backtest original manifest missing")
            if manifest["run_id"] != job_id or original.get("status") != event.get("status"):
                raise ValueError("truncated backtest original identity/status mismatch")
            if stable_hash(manifest) != event.get("job_manifest_sha256"):
                raise ValueError("truncated backtest original evidence mismatch")
            self._ingest_backtest({**original, "result_truncated": True}, original_loaded=True)
        except Exception:
            logger.warning(
                "truncated backtest original rejected job=%s", event.get("job_id"), exc_info=True
            )

    def _ingest_backtest(self, d: dict[str, Any], *, original_loaded: bool = False) -> None:
        if not d or not isinstance(d, dict):
            return
        job_id = d.get("job_id")
        if not job_id:
            return
        if d.get("result_truncated") and not original_loaded:
            try:
                task = asyncio.get_running_loop().create_task(
                    self._ingest_backtest_original(dict(d))
                )
                self._backtest_original_tasks.add(task)
                task.add_done_callback(self._backtest_original_tasks.discard)
            except RuntimeError:
                logger.warning("truncated backtest requires active event loop job=%s", job_id)
            return
        try:
            from my_trader_pkg.engine.persistence import BacktestJobRepo

            from .routers import extras as _extras

            sjid = str(job_id)
            from my_trader_pkg.adapters.backtest_reproducibility import validate_job_manifest

            manifest = d.get("job_manifest")
            if not isinstance(manifest, dict):
                raise ValueError("backtest IPC job_manifest missing")
            validate_job_manifest(manifest, result=d)
            if manifest["run_id"] != sjid:
                raise ValueError("backtest IPC run_id differs from job_id")
            local = _extras._backtest_jobs.get(sjid, {})
            # M-17 审计修复: 合并前检测 strategy_id / symbol / operator / kind 冲突.
            # Engine 回推的事件若与本地提交时的权威值不一致 (例如 job_id 碰撞或
            # Engine 串流), 盲目 merge 会用 Engine 侧字段覆盖本地权威提交字段,
            # 污染 owner 过滤 (H-11) 与审计链路. 冲突时保留本地权威值并记 warning.
            _conflict_keys = ("strategy_id", "symbol", "operator", "kind")
            for _ck in _conflict_keys:
                _local_v = local.get(_ck)
                _remote_v = d.get(_ck)
                if _local_v is not None and _remote_v is not None and _local_v != _remote_v:
                    logger.warning(
                        f"ingest_backtest: job={sjid} 字段 {_ck} 冲突 "
                        f"local={_local_v!r} remote={_remote_v!r}, 保留本地权威值"
                    )
                    d[_ck] = _local_v
            # MED-07 修复 (2026-07-16): 保护 local 终态, 防陈旧 PENDING/RUNNING 事件
            # 覆盖已 DONE/FAILED/CANCELLED 的终态. Engine 侧事件可能因 WS 重连 /
            # 重试把早期 PENDING 事件再推一次, 盲目 merge 会把已完成的 job 状态
            # 回退到 PENDING, 前端 UI 显示"运行中"但实际已完成.
            # AUDIT-2026-07-17-R2 IP-01 修复: 双重 bug.
            # (1) 旧条件 `if local_status in TERMINAL and remote_status not in TERMINAL`
            # 意思是"local 终态 + remote 非终态才保护", 但 remote=DONE 也是终态 →
            # 走 else 分支 merged={**local, **d}, remote DONE 覆盖 local CANCELLED.
            # 场景: 用户取消 job → local status=CANCELLED → Engine 侧未及时收到
            # 取消信号继续跑完推回 status=DONE + equity_curve → local 被覆盖为 DONE,
            # 前端显示"取消后又变完成". 改: 只要 local 是终态就保护, 不看 remote 状态.
            # (2) 旧 `if d.get("status") == "DONE"` 用 remote d 而非 merged, 即使 (1)
            # 修了保护 local 终态, L709 仍会基于 remote DONE 触发 upsert_result 写
            # _backtest_results + DB result 列. 改: 用 merged.get("status").
            _TERMINAL_STATUSES = {"DONE", "FAILED", "CANCELLED"}
            local_status = local.get("status")
            if local_status in _TERMINAL_STATUSES:
                merged = {**local, **d, "status": local_status}
                if isinstance(local.get("job_manifest"), dict):
                    # 终态重放不能把既有终版证据降回提交期 pending。
                    merged["job_manifest"] = local["job_manifest"]
            else:
                merged = {**local, **d}
            BacktestJobRepo.upsert_job(merged)
            _extras._backtest_jobs[sjid] = merged
            # run_trace_id 贯穿 (2026-08-05): 终态事件回传时写入日志键, 使
            # 提交→排队→执行→产出→回推全生命周期可凭同一 id 在 Web 侧重建.
            if merged.get("status") in _TERMINAL_STATUSES:
                logger.info(
                    "回测回传终态 job=%s status=%s run_trace_id=%s",
                    sjid,
                    merged.get("status"),
                    str(merged.get("run_trace_id") or "-"),
                )
            # AUDIT-2026-07-17-R3 IP-02 修复: IP-01 不完整修复. IP-01 把 status
            # 检查从 d.get 改为 merged.get, 但同一行 equity_curve 存在性检查仍用
            # `"equity_curve" in d` (remote), result dict 也从 d.get 取值. 场景:
            # Engine WS 重连后推回 status-only DONE 事件 (无 equity_curve) →
            # "equity_curve" in d=False → 跳过 result 持久化, 即使 local
            # _backtest_jobs[sjid] (merged) 已含 equity_curve (来自前序增量事件),
            # LRU 驱逐后 DB result 列永远为空. 改: 用 merged 判断 equity_curve 存在性
            # + 从 merged 取值, 与 IP-01 的 merged 语义对齐.
            if merged.get("status") == "DONE" and "equity_curve" in merged:
                result = {
                    "job_id": job_id,
                    "equity_curve": merged.get("equity_curve") or [],
                    "trades": merged.get("trades") or [],
                    "metrics": merged.get("metrics") or {},
                }
                # P0 修复 (2026-08-04): 数据正确性字段随 Engine 回推事件透传 ——
                # 旧实现白名单重建丢失 data_quality/data_period/data_warnings,
                # 前端警示条与合成数据标识拿不到数据. 仅在 Engine 侧有值时覆盖.
                for _dqk in (
                    "job_manifest",
                    "result_truncated",
                    "parameters",
                    "engine_kind",
                    "valuation_kind",
                    "nt_engine_run",
                    "risk_engine_bypass",
                    "research_only",
                    "diagnostic_only",
                    "tradable_nav_available",
                    "promotion_allowed",
                    "promotion_requires",
                    "data_quality",
                    "data_period",
                    "data_warnings",
                    "universe_meta",
                    "query_snapshot_hash",
                    "content_snapshot_hash",
                    "manifest_hash",
                    "data_snapshot",
                    "reproducibility_status",
                ):
                    if merged.get(_dqk) is not None:
                        result[_dqk] = merged.get(_dqk)
                # 3.1 (2026-08-04): 分享页契约补全 — DONE 持久化补结果元字段
                # (strategy_id/symbol/status/时间/日期区间). 全部从 merged 可选取值
                # (merged = 本地 job 权威字段 + Engine 事件合并), 旧事件无字段时
                # 不报错不编造; 仅从 merged 读, 不引入新冲突键, M-17 冲突保护
                # 语义不变. created_at 在提交时已落 job (ms); finished_at job 中
                # 无此字段时需兜底. 评审修复⑥ (2026-08-04): 优先沿用已有 result 的
                # finished_at — WS 重连重放 DONE 事件会反复重建 result, 旧实现每次
                # 都兜底当前时间, 完成时间被不断改写; 仅确无历史值时才用当前时间
                # (DONE 摄入时刻≈完成时刻).
                for _mk in (
                    "strategy_id",
                    "symbol",
                    "status",
                    "created_at",
                    "finished_at",
                    "start_date",
                    "end_date",
                ):
                    if merged.get(_mk) is not None:
                        result[_mk] = merged.get(_mk)
                if result.get("finished_at") is None:
                    _prev_finished = (_extras._backtest_results.get(sjid) or {}).get("finished_at")
                    if _prev_finished is not None:
                        result["finished_at"] = _prev_finished
                    else:
                        result["finished_at"] = int(time.time() * 1000)
                _extras._backtest_results[sjid] = result
                BacktestJobRepo.upsert_result(sjid, result)
                # IP-02 site2: 用 _BACKTEST_JOBS_MAX 常量而非 magic 200. backtest_common.py
                # _BACKTEST_JOBS_MAX=200 是 LRU 容量权威源, _backtest_jobs /
                # _backtest_results 应共用同一上限. 旧实现硬编码 200, 配置调整 (如降
                # 到 100) 时不跟随 → _backtest_results 比 _backtest_jobs 多 100 条,
                # 内存泄漏.
                from .routers.backtest_common import _BACKTEST_JOBS_MAX

                _extras._trim_lru_with_db(
                    _extras._backtest_results, _BACKTEST_JOBS_MAX, lambda _: None
                )
        except Exception as e:
            logger.warning(f"ingest_backtest: {e}")

    # ---------- 命令门面 -----------------------------------------------
    async def send_command(
        self,
        cmd_type: str,
        payload: dict[str, Any],
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """向 Engine 发送命令并等待 ack。

        Raises
        ------
        ConnectionError
            命令通道不可用（Engine 未启动或套接字文件不存在）。
        asyncio.TimeoutError
            Engine 未在 ``timeout`` 内回 ack。
        """
        if self._cmd_client is None:
            raise ConnectionError("IPC bridge 未启动")
        # 旧实现用 ``engine_online`` 做硬门控，但这个属性是"事件通道在线 + 已拉到
        # snapshot"——事件通道短暂断开但命令通道仍连接时，合法命令会被无谓拒绝。
        # 改为：直接尝试发送，让底层 CommandClient 通过 ``_ensure_connected`` 自行
        # 判定 / 重连命令通道；命令通道真不可达时再以 ConnectionError 反馈。
        try:
            ack = await self._cmd_client.send(cmd_type, payload, timeout=timeout)
        except Exception as e:
            # D-2 修复: 往返失败 (连接拒绝 / 超时 / HMAC 认证不匹配等) 记录失败
            # 信号, 让 /api/health 的 cmd_state 反映命令管道真实状态;
            # CancelledError 属 BaseException 不会被捕获, 不影响任务取消语义.
            self._note_cmd_error(f"{type(e).__name__}: {e}")
            if isinstance(e, ConnectionError):
                # 命令通道也确实断了：标记 engine 离线，让上层走重试路径
                self._engine_online = False
            raise
        # D-2: 收到 ack 即命令管道往返送达 (业务层 success=False 也是 IPC 通).
        self._note_cmd_success()
        # LV-B3-01 (2026-09-16 并发与判活专项): _engine_online 此前只有
        # 「snapshot 成功」一个置 True 点 —— cmds 通道单独故障置 False 后,
        # snapshot 重试预算 (≤6 次) 耗尽即永久 offline (/readyz 永久 503 的
        # 半死态盲区, 探针实锤命令恢复往返成功也不复置)。命令往返成功 + 事件
        # 通道在线 = 引擎活着的强证据, 在此恢复 online; snapshot 状态机仍是
        # 置 False 的唯一权威面, 语义不冲突。
        if (
            not self._engine_online
            and self._events_client is not None
            and self._events_client.connected
        ):
            self._engine_online = True
            logger.info("命令往返成功且事件通道在线, 恢复 engine_online")
        return ack

    # ---------- G35: Engine 断连回测僵尸任务收割 ---------------------
    async def _reaper_loop(self) -> None:
        """低频周期检查 Engine 事件通道连接, 确认断连后收割僵尸回测 job."""
        while True:
            try:
                await asyncio.sleep(_REAPER_CHECK_INTERVAL_SEC)
            except asyncio.CancelledError:
                return
            try:
                await self._reaper_check_once()
            except Exception as e:
                logger.warning(f"backtest reaper 检查异常: {e}")

    async def _reaper_check_once(self) -> None:
        """单次收割检查 (单测直接驱动, 不经 30s sleep).

        防误杀判据 (最高优先级):
        - 只看 events_client 的**真实连接状态** (connected 属性), 不看
          ``_engine_online`` —— 后者会被 snapshot 超时/瞬时失败翻 False
          而 Engine 实际仍在线, 不能作为收割依据;
        - 断连需连续持续至少 _REAPER_CONFIRM_CYCLES 个检查周期, 防单次抖动;
        - 同一次断连窗口只收割一次 (_reaped_this_outage), 幂等.
        """
        events = self._events_client
        if events is not None and events.connected:
            # 在线: 清零抖动计数并解锁下次断连窗口的收割资格
            self._engine_offline_streak = 0
            self._reaped_this_outage = False
            return
        self._engine_offline_streak += 1
        if self._engine_offline_streak < _REAPER_CONFIRM_CYCLES or self._reaped_this_outage:
            return
        reaped = await self._reap_zombie_backtest_jobs(_REAPER_REASON)
        self._reaped_this_outage = True
        logger.warning(
            f"backtest reaper: Engine 断连已持续 {self._engine_offline_streak} 个检查周期, "
            f"收割 {reaped} 个非终态回测 job → FAILED (reason={_REAPER_REASON})"
        )

    async def _reap_zombie_backtest_jobs(self, reason: str) -> int:
        """把所有非终态回测 job 置 FAILED, 返回收割数量.

        幂等: 只触碰非终态 job; 终态集合 {DONE, FAILED, CANCELLED} 与
        ``_ingest_backtest`` 的 IP-01 终态保护语义一致, 一律不覆盖.
        覆盖范围: 普通回测内存表 ``_backtest_jobs`` + walkforward/grid
        内存表; DB 侧 (含内存表之外的历史 job 与 backtest_async_task_state
        元状态表) 复用 MED-13/L-39 的 _cleanup_stale_walkforward_grid_jobs
        状态机并传入同一 reason.
        """
        # 延迟导入避免与 routers 的循环依赖 (与 _ingest_backtest 同模式)
        from my_trader_pkg.engine.persistence import BacktestJobRepo

        from .routers import backtest_common as _bc

        _TERMINAL_STATUSES = {"DONE", "FAILED", "CANCELLED"}
        ws_manager = getattr(_bc, "_ws_manager", None)
        reaped = 0
        # 持引用防 GC 中途丢弃广播 task(与 engine_assembly/engine_server 同款
        # 防坑): done 回调自清理, 防集合无界增长。
        _broadcast_tasks: set[asyncio.Task] = set()

        def _try_broadcast(topic: str, msg: dict[str, Any]) -> None:
            if ws_manager is None:
                return
            with contextlib.suppress(Exception):
                task = asyncio.get_running_loop().create_task(
                    ws_manager.broadcast_to_topic(topic, msg)
                )
                _broadcast_tasks.add(task)
                task.add_done_callback(_broadcast_tasks.discard)

        async def _reap_table(
            table: dict[str, dict[str, Any]], topic: str, msg_type: str, with_progress: bool
        ) -> None:
            nonlocal reaped
            for job in list(table.values()):
                job_raw: Any = job  # 运行时载荷可能违约，防御性守卫保留
                if not isinstance(job_raw, dict):
                    continue
                status = str(job.get("status", "")).upper()
                # 终态与无状态记录均不触碰, 只收割明确的非终态 job
                if not status or status in _TERMINAL_STATUSES:
                    continue
                # run_trace_id 贯穿 (2026-08-05): 收割日志/广播携带提交时生成的
                # 关联标识, 断连场景下凭 id 即可在日志中定位该 job 的完整生命周期.
                _rtid = str(job.get("run_trace_id") or "-")
                job["status"] = "FAILED"
                job["error"] = reason
                job["finished_at"] = int(time.time() * 1000)
                reaped += 1
                logger.warning(
                    "backtest reaper: 收割僵尸 job=%s run_trace_id=%s status=%s→FAILED reason=%s",
                    job.get("job_id", ""),
                    _rtid,
                    status,
                    reason,
                )
                try:
                    # LV-B3-04（2026-09-17 清账）: 收割路径的同步 SQLite 写挪出事件循环
                    # 线程 —— 本路径天然是低频批量（先 `list(table.values())` 快照再逐条
                    # 改状态），包线程池不改变幂等语义。
                    await asyncio.to_thread(BacktestJobRepo.upsert_job, job)
                except Exception as e:
                    logger.warning(f"backtest reaper: upsert_job 失败 ({job.get('job_id')}): {e}")
                data: dict[str, Any] = {
                    "job_id": job.get("job_id", ""),
                    "status": "FAILED",
                    "error": reason,
                }
                if job.get("run_trace_id"):
                    data["run_trace_id"] = job["run_trace_id"]
                if with_progress:
                    data["progress"] = job.get("progress", 0)
                _try_broadcast(topic, {"type": msg_type, "data": data})

        # 普通回测 (Engine 经 IPC 推进, 断连后永无后续事件) → backtest.progress
        await _reap_table(_bc._backtest_jobs, "backtest.progress", "backtest_update", False)
        # walkforward / grid → 后端巡检修复 (2026-08-08): 终态统一走 progress
        # 通道 (walkforward_progress / grid_progress, status=FAILED) ——
        # 前端 websocket.ts 只处理这两类, 旧 walkforward_failed / grid_failed
        # 类型不在 wire 白名单内, 入站即被丢弃, 收割事件前端永远收不到.
        await _reap_table(
            _bc._walkforward_jobs, "backtest.walkforward", "walkforward_progress", True
        )
        await _reap_table(_bc._grid_jobs, "backtest.grid", "grid_progress", True)

        # DB 侧孤儿同步收割 (幂等): 复用 MED-13/L-39 startup 清理同一状态机,
        # 与 Web 重启清理共存 — 先触发者生效, 后触发者无 job 可改.
        try:
            from .routers.backtest_optimization import _cleanup_stale_walkforward_grid_jobs

            # LV-B3-04（2026-09-17 清账）: DB 侧孤儿收割同为同步 SQLite 读写，
            # 与上方 upsert_job 同族 —— 一并挪出事件循环线程。
            await asyncio.to_thread(_cleanup_stale_walkforward_grid_jobs, reason=reason)
        except Exception as e:
            logger.warning(f"backtest reaper: DB 侧收割失败: {e}")
        return reaped


def _contains_nonfinite(obj: Any, _depth: int = 0) -> bool:
    """纯扫描 (零分配): 是否含 NaN/Inf float. D-11(b) 两段式 sanitize 第一段."""
    if _depth > 20:
        # 24h 审计 20260908 午间轮: 超深子树不再「无证据判无 NaN」—— 保守判
        # 可能含非有限值走重建路径 (重建在 depth>20 丢子树 = 旧行为), 否则
        # 零拷贝直返会把深层 NaN 透传给 json.dumps(allow_nan=True) 产出非法 JSON.
        return True
    if isinstance(obj, float):
        return math.isnan(obj) or math.isinf(obj)
    if isinstance(obj, dict):
        return any(_contains_nonfinite(v, _depth + 1) for v in obj.values())
    if isinstance(obj, (list, tuple)):
        return any(_contains_nonfinite(v, _depth + 1) for v in obj)
    return False


def _sanitize_payload(obj: Any, _depth: int = 0) -> Any:
    """D-11(b) 两段式: 先纯扫描, 无 NaN/Inf 直返原对象 (零拷贝); 命中才重建.

    深拷贝的真实目的是拦 NaN/Inf (json 序列化会产出非法 JSON 崩前端),
    非防下游 mutate —— payload 每帧全新 dict. 上游多道守卫下命中率 ~99.9%.
    需要改写返回值的分支 (dashboard _qc) 自行局部拷贝.
    回滚: MT_SANITIZE_NOCOPY=0 恒重建 (旧行为).
    """
    if env_bool("MT_SANITIZE_NOCOPY", True) and not _contains_nonfinite(obj):
        return obj
    if _depth > 20:
        return None
    if isinstance(obj, float):
        if math.isnan(obj) or math.isinf(obj):
            return None
        return obj
    if isinstance(obj, dict):
        return {k: _sanitize_payload(v, _depth + 1) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_sanitize_payload(v, _depth + 1) for v in obj]
    return obj


def _coerce_to_float_list(value: Any) -> list[float]:
    if value is None:
        return []
    if isinstance(value, list):
        result: list[float] = []
        for v in value:
            try:
                fv = float(v)
                if math.isfinite(fv):
                    result.append(fv)
            except (TypeError, ValueError):
                logger.debug("浮点列表元素转换失败，丢弃该元素继续: %r", v, exc_info=True)
                pass
        return result
    return []


# R2-5.4 行情新鲜度阈值（秒）。超过视为断流（stale），从未推送视为 none。
# 阈值参考：EventBridge 默认 10Hz/instrument，正常活跃下 last_emit_age_sec << 1s；
# 5s 已足够说明回调链路异常或所有标的长时间不动。
QUOTE_FRESH_THRESHOLD_SEC = 5.0


def classify_quote_state(qc: dict | None) -> str:
    """quote_channel 字典 → "active" | "stale" | "none"（唯一权威实现）.

    none   —— Engine 还没推过任何 quote（emit_count == 0 或 last_emit_age_sec=None）
    stale  —— 推过但最近一条超过阈值（行情断流）
    active —— 在阈值内有过推送

    消费方：WS 分发点（``_event_type_to_topic`` 的 EVT_DASHBOARD_METRICS 分支）
    与 REST ``/api/health``。此前仅 /api/health 计算 state，WS 路径 quote_channel
    恒缺该字段 → 前端 ConnectionBanner 的 ``state === 'active'`` 恒 false，
    行情实时推送中也挂「非交易时段/暂无推送」（交易时段误报「Engine 未推送行情」）。
    UX 巡检 2026-08-06 (docs/audit-archive/batch-20260930/frontend_ux_review_2026-08-06.md 问题 1)。
    """
    if not qc:
        return "none"
    age = qc.get("last_emit_age_sec")
    emit = qc.get("emit_count") or 0
    if age is None or emit <= 0:
        return "none"
    try:
        return "active" if float(age) <= QUOTE_FRESH_THRESHOLD_SEC else "stale"
    except (TypeError, ValueError):
        return "none"


# D-11(a) + L2-N5: L2 衍生指标+聚合 签名缓存 —— 指标是确定性纯函数,
# 时间字段 (ts_event/timestamp_ns) 排除在键外, 命中只重戳. OrderedDict FIFO.
_L2_METRIC_CACHE_MAX = 5000
# agg 失败缓存 None(同输入同失败, 审计契约: metrics 不连坐) → 值元组第二位 Optional
_l2_metric_cache: OrderedDict[tuple, tuple[dict, dict | None]] = OrderedDict()


def _compute_l2_layers_cached(
    instrument_id: str,
    bid_prices: list[float],
    bid_sizes: list[float],
    ask_prices: list[float],
    ask_sizes: list[float],
    ts_event: int,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """compute_all_metrics + aggregate_10_to_5 的签名缓存封装 (web 侧).

    键 = (instrument_id, 四档数组 tuple); 值 = (metrics.to_dict(), agg.to_dict()).
    L2-N5 单遍语义: 同一输入只计算一次 (引擎差分只比 top-5 五元组, 十档粘性
    高 → 命中率 60-90%); level2_processor 本体不碰 (缓存只在 web 侧).
    回滚: MT_L2_METRIC_CACHE=0 恒重算 (旧行为).
    """
    key = (
        instrument_id,
        tuple(bid_prices),
        tuple(bid_sizes),
        tuple(ask_prices),
        tuple(ask_sizes),
    )
    if env_bool("MT_L2_METRIC_CACHE", True):
        cached = _l2_metric_cache.get(key)
        if cached is not None:
            # 命中: 浅拷贝 + 重戳时间字段 (ts_event 随输入, timestamp_ns 随墙钟)
            m, a = cached
            m2 = dict(m)
            a2 = dict(a) if a is not None else None
            now_ns = time.time_ns()
            m2["ts_event"] = ts_event
            m2["timestamp_ns"] = now_ns
            if a2 is not None:
                a2["ts_event"] = ts_event
                a2["timestamp_ns"] = now_ns
            _l2_metric_cache.move_to_end(key)
            return m2, a2
    metrics = compute_all_metrics(
        instrument_id=instrument_id,
        bid_prices=bid_prices,
        bid_sizes=bid_sizes,
        ask_prices=ask_prices,
        ask_sizes=ask_sizes,
        ts_event=ts_event,
    )
    # 2026-08-13 审计契约回归(2026-09-08 修复): 聚合失败只缺席 l2_aggregated,
    # 不连坐 l2_metrics —— D-11 曾把两算耦合为原子对, aggregate_10_to_5 异常
    # 会让 metrics 一并消失(前端零 L2 观测)。agg 失败缓存 None(同输入同失败,
    # 缓存有界); metrics 失败仍由调用方 try 统一降级。
    try:
        agg = aggregate_10_to_5(
            instrument_id=instrument_id,
            bid_prices=bid_prices,
            bid_sizes=bid_sizes,
            ask_prices=ask_prices,
            ask_sizes=ask_sizes,
            ts_event=ts_event,
        )
        agg_dict: dict[str, Any] | None = agg.to_dict()
    except Exception:
        logger.warning(
            "L2 聚合计算失败（l2_aggregated 缺席, metrics 不连坐）: instrument_id=%s",
            instrument_id,
            exc_info=True,
        )
        agg_dict = None
    value = (metrics.to_dict(), agg_dict)
    if env_bool("MT_L2_METRIC_CACHE", True):
        _l2_metric_cache[key] = value
        while len(_l2_metric_cache) > _L2_METRIC_CACHE_MAX:
            _l2_metric_cache.popitem(last=False)
    return value


def _event_type_to_topic(
    event_type: str, payload: dict[str, Any], l2_layers: bool = True
) -> list[tuple[str, dict[str, Any]]]:
    safe_payload = _sanitize_payload(payload)
    if event_type == messages.EVT_QUOTE_UPDATE:
        normalized = dict(safe_payload)
        for src, dst in (
            ("open_price", "open"),
            ("high_price", "high"),
            ("low_price", "low"),
            ("close_price", "pre_close"),
        ):
            if src in normalized:
                if dst not in normalized or normalized[dst] is None:
                    normalized[dst] = normalized[src]
                del normalized[src]
        # ── Level2 处理管道：在合规截断前提取并加工 ──────────────────
        _l2_bid_prices = _coerce_to_float_list(normalized.get("bid_prices"))
        _l2_bid_sizes = _coerce_to_float_list(normalized.get("bid_sizes"))
        _l2_ask_prices = _coerce_to_float_list(normalized.get("ask_prices"))
        _l2_ask_sizes = _coerce_to_float_list(normalized.get("ask_sizes"))
        _instrument = normalized.get("instrument_id", "")
        _ts_event = normalized.get("timestamp_ns", 0) or 0

        results: list[tuple[str, dict[str, Any]]] = []

        #   Layer 1 — L1 全量 quote (不含 Level2 数组)
        _L2_FORBIDDEN_KEYS = ("bid_prices", "bid_sizes", "ask_prices", "ask_sizes")
        for key in _L2_FORBIDDEN_KEYS:
            normalized.pop(key, None)
        results.append(("quotes", {"type": "quote", "data": normalized}))

        #   Layer 2/3 — L2-N5 订阅短路: 调用方探得 l2_metrics/l2_aggregated
        #   均无订阅者时整段跳过 (无订阅者 20-50µs → 0); 有订阅者走 D-11(a)
        #   签名缓存 (同一输入只计算一次, 命中只重戳时间字段).
        if l2_layers and _l2_bid_prices and _l2_ask_prices:
            try:
                _eff_bid_sizes = _l2_bid_sizes if _l2_bid_sizes else [0.0] * len(_l2_bid_prices)
                _eff_ask_sizes = _l2_ask_sizes if _l2_ask_sizes else [0.0] * len(_l2_ask_prices)
                metrics_d, agg_d = _compute_l2_layers_cached(
                    instrument_id=_instrument,
                    bid_prices=_l2_bid_prices,
                    bid_sizes=_eff_bid_sizes,
                    ask_prices=_l2_ask_prices,
                    ask_sizes=_eff_ask_sizes,
                    ts_event=_ts_event,
                )
                results.append(("l2_metrics", {"type": "l2_metrics", "data": metrics_d}))
                if agg_d is not None:
                    results.append(("l2_aggregated", {"type": "l2_aggregated", "data": agg_d}))
            except Exception:
                # L2 衍生指标/聚合失败不阻断 quote 主链分发，但必须留痕可观测
                logger.warning(
                    "L2 指标/聚合计算失败（l2_metrics/l2_aggregated 缺失）: instrument_id=%s",
                    _instrument,
                    exc_info=True,
                )

        return results
    if event_type == messages.EVT_ORDER_UPDATE:
        return [("orders", {"type": "order_event", "data": safe_payload})]
    if event_type == messages.EVT_POSITION_UPDATE:
        return [("positions", {"type": "position_update", "data": safe_payload})]
    if event_type == messages.EVT_STRATEGY_STATUS:
        return [("strategies", {"type": "strategy_update", "data": safe_payload})]
    if event_type == messages.EVT_DASHBOARD_METRICS:
        # UX 巡检 2026-08-06 问题 1：Engine 推送的 quote_channel 只有原始字段
        # (emit_count/last_emit_age_sec/...)，不带前端 QuoteChannelHealth 必需的
        # ``state``。在 WS 分发点注入分类结果（与 /api/health 同一权威实现），
        # 否则 ConnectionBanner 的 state==='active' 恒 false → 行情实时推送中
        # 仍误挂「非交易时段/暂无推送」横幅。Engine 未推 quote_channel 时
        # （旧版本）保持原样透传，不造字段。
        # D-11(b): 两段式 sanitize 无 NaN 时直返原对象 —— 本分支要写入 state,
        # 先局部拷贝 (浅层) 再改, 不污染入站 payload.
        _qc = safe_payload.get("quote_channel")
        if isinstance(_qc, dict):
            _qc = dict(_qc)
            _qc["state"] = classify_quote_state(_qc)
            safe_payload = dict(safe_payload)
            safe_payload["quote_channel"] = _qc
        results = [("dashboard", {"type": "dashboard", "data": safe_payload})]
        sys_keys = {
            "timestamp",
            "cpu_percent",
            "cpu_cores",
            "memory_rss_mb",
            "memory_vms_mb",
            "memory_percent",
            "load_1m",
            "load_5m",
            "load_15m",
            "open_files",
            "threads",
            "latency_p99_ns",
            "throughput_per_sec",
            "uptime_seconds",
        }
        sys_data = {k: v for k, v in safe_payload.items() if k in sys_keys}
        if sys_data:
            results.append(("system.metrics", {"type": "metrics", "data": sys_data}))
        return results
    if event_type == messages.EVT_SNAPSHOT_DATA:
        return [
            (
                "dashboard",
                {
                    "type": "snapshot_loaded",
                    "data": {
                        "strategies": len(payload.get("strategies") or []),
                        "positions": len(payload.get("positions") or []),
                        "orders": len(payload.get("orders") or []),
                    },
                },
            )
        ]
    if event_type == messages.EVT_ALERT:
        return [("system.status", {"type": "alert", "data": safe_payload})]
    if event_type == messages.EVT_TCA_UPDATE:
        return [("tca", {"type": "tca_update", "data": safe_payload})]
    if event_type == messages.EVT_ATTRIBUTION_UPDATE:
        return [("attribution", {"type": "attribution_update", "data": safe_payload})]
    if event_type == messages.EVT_ACCOUNT_STATUS:
        return [("accounts", {"type": "account_status", "data": safe_payload})]
    if event_type == messages.EVT_NAV_UPDATE:
        return [("nav", {"type": "nav_update", "data": safe_payload})]
    if event_type == messages.EVT_KLINE_UPDATE:
        return [("kline", {"type": "kline_update", "data": safe_payload})]
    if event_type == messages.EVT_BACKTEST_UPDATE:
        # H-12 审计修复: 回测进度事件映射到 backtest.progress topic,
        # 让前端能订阅 WS 实时感知回测进度/完成/失败 (此前该事件仅落本地
        # _backtest_jobs, 前端只能轮询 REST, 延迟高且无失败即时通知).
        return [("backtest.progress", {"type": "backtest_update", "data": safe_payload})]
    if event_type == messages.EVT_ALGO_UPDATE:
        # C2 修复 (2026-08-07): 算法订单事件此前仅 _ingest_algo 落库, 不推 WS,
        # 前端 AlgoOrdersView 只能 2s 盲轮询 /api/algo/orders. 映射到 'algo'
        # topic, 前端订阅推送实时刷新.
        return [("algo", {"type": "algo_update", "data": safe_payload})]
    return []


# ---------------------------------------------------------------------------
# 单例
# ---------------------------------------------------------------------------
_bridge_instance: WebIPCBridge | None = None
_bridge_lock = threading.Lock()


def get_bridge() -> WebIPCBridge | None:
    return _bridge_instance


def init_bridge(data_store: DataStore, ws_manager: Any | None = None) -> WebIPCBridge:
    global _bridge_instance
    with _bridge_lock:
        if _bridge_instance is None:
            bridge = WebIPCBridge(data_store, ws_manager)
            try:
                bridge.start()
            except Exception:
                _bridge_instance = None
                raise
            _bridge_instance = bridge
        return _bridge_instance


async def close_bridge() -> None:
    global _bridge_instance
    with _bridge_lock:
        instance = _bridge_instance
        _bridge_instance = None
    if instance is not None:
        await instance.stop()
