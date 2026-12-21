"""Engine 侧 UDS 服务

职责
----
1. ``events.sock``  广播服务：Engine 单向推送事件给所有连接的 Web 客户端.
   - **非阻塞**：发送失败只记日志，不影响调用者（即交易主链路）
   - 每条事件会并发写给所有连接，一个客户端慢不拖累其他

2. ``cmds.sock``  命令服务：Web 发 JSON 命令，Engine 执行后回 ack.
   - **幂等性**：最近 5 分钟缓存 ``(cmd_id → result)``，重复 ID 直接返回缓存
   - **串行调度**：每个命令通过 Handler 协程执行，不影响广播

设计要点
--------
- 纯 asyncio + Unix Domain Socket，零外部依赖
- 事件广播通过 ``asyncio.create_task`` 派发，主链路零等待
- 套接字文件权限 ``0o600``（仅当前用户），盘前 unlink 残留
- Handler 注册采用"类型 → 回调"字典，新增命令不用改框架
- **IPC 可靠性加固 (v4.1)**：事件通道支持双向 ACK + 持久化 Journal
  - Engine 接收 Web 端的 ``events_ack`` 确认帧，追踪每个客户端的 delivery 状态
  - ``EventJournal`` 将事件帧持久化到磁盘，Engine 重启后可从 Journal 重建
    EventBuffer，确保断连/重启场景下事件不丢失
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import logging
import os
import shutil
import socket
import struct
import sys
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Self
from uuid import uuid4

from my_trader_pkg.common.clock import clock
from my_trader_pkg.env_utils import env_bool

# C-19 修复：使用 configs 权威源
from my_trader_pkg.configs import get_config

from . import messages
from .messages import (
    CMD_ACCOUNT_LIST,
    CMD_ACCOUNT_SWITCH,
    CMD_AFTER_HOURS_BATCH,
    CMD_AFTER_HOURS_PLACE,
    CMD_ALGO_PAUSE,
    CMD_ALGO_RESUME,
    CMD_ALGO_START,
    CMD_ALGO_STOP,
    CMD_BACKTEST_CANCEL,
    CMD_BACKTEST_RUN,
    CMD_CANCEL_ORDER,
    CMD_CLOSE_POSITION,
    CMD_CONDITIONAL_CANCEL,
    CMD_CONDITIONAL_CREATE_BRACKET,
    CMD_CONDITIONAL_CREATE_OCO,
    CMD_CONDITIONAL_CREATE_TRAILING,
    CMD_CONDITIONAL_LIST,
    CMD_EMERGENCY_STOP,
    CMD_RESUME_TRADING,
    CMD_FUNDS_BALANCE,
    CMD_FUNDS_BANK_STREAM,
    CMD_LIQUIDITY_QUERY,
    CMD_FUNDS_HISTORY,
    CMD_FUNDS_SETTLEMENT_EXPORT,
    CMD_FUNDS_TRANSFER,
    CMD_INFRA_HEALTH,
    CMD_IPO_LIST,
    CMD_KERNEL_SNAPSHOT,
    CMD_IPO_SUBSCRIBE,
    CMD_IPO_SUBSCRIBE_ALL,
    CMD_MARKETPLACE_CONTROL,
    CMD_MARKETPLACE_DEPLOY,
    CMD_MARKETPLACE_GET_CATEGORIES,
    CMD_MARKETPLACE_GET_TAGS,
    CMD_MARKETPLACE_GET_TEMPLATE,
    CMD_MARKETPLACE_LIST_INSTANCES,
    CMD_MARKETPLACE_LIST_TEMPLATES,
    CMD_MODIFY_ORDER,
    CMD_OVERNIGHT_CANCEL,
    CMD_OVERNIGHT_LIST,
    CMD_OVERNIGHT_PLACE,
    CMD_REVERSE_POSITION,
    CMD_REVERSE_REPO_AUTO,
    CMD_REVERSE_REPO_BEST_RATE,
    CMD_RISK_GUARDS_STATUS,
    CMD_RISK_RULES,
    CMD_SIMPLE_CONDITIONAL_CANCEL,
    CMD_SIMPLE_CONDITIONAL_CREATE,
    CMD_SIMPLE_CONDITIONAL_LIST,
    CMD_STRATEGY_PAUSE,
    CMD_STRATEGY_RESUME,
    CMD_STRATEGY_START,
    CMD_STRATEGY_STOP,
    CMD_SUBMIT_ORDER,
    CMD_UPDATE_PARAMS,
    REQ_SNAPSHOT,
    reset_event_seq_counter,
)

logger = logging.getLogger(__name__)


def _inc_metric_safe(attr: str) -> None:
    """IPC 指标 inc 兜底辅助.

    metrics_server 不可用（导入失败 / 启动期未挂载 / 单测环境）时静默忽略，
    不阻塞消息主链路。模式参考 ``adapters/xtquant/xtdata_client._inc_metric_safe``。
    """
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        metric.inc()
    except Exception:
        logger.debug("[ipc metric] %s.inc 失败 (non-fatal)", attr, exc_info=True)


def _apply_socket_buffer(sock: socket.socket, size: int = 1024 * 1024) -> None:
    """audit v10 P1-3: 统一设置 SO_SNDBUF/SO_RCVBUF.

    首次启动 socket 显式 setsockopt(SO_SNDBUF, 1024*1024),但 _rebind_listener
    直接 asyncio.start_server 重建,无 setsockopt → Windows 默认 buffer 较小
    (8KB-64KB),1MB 显式设置在高频行情推送场景下避免 syscall 次数翻倍.

    抽成公共 helper,start 和 _rebind 都调用,避免漏改.
    """
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, size)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, size)
    except (OSError, AttributeError) as e:
        # 部分平台(非典型)不支持或 sock 类型不匹配,降级处理
        logger.debug(f"setsockopt SO_SNDBUF/SO_RCVBUF={size} 失败 (降级): {e}")


# 命令类型白名单（模块级常量）.
# 之前在热路径协程内通过 `hasattr` + 类属性赋值延迟初始化，每次 dispatch 都要
# 跑 hasattr 检查，且语义模糊；改为模块级 frozenset 后，dispatch 路径上是
# 一次哈希命中，不再有"是否已初始化"的状态机分支.
_VALID_CMD_TYPES: frozenset[str] = frozenset(
    {
        CMD_ACCOUNT_LIST,
        CMD_ACCOUNT_SWITCH,
        CMD_CLOSE_POSITION,
        CMD_REVERSE_POSITION,
        CMD_CANCEL_ORDER,
        CMD_SUBMIT_ORDER,
        CMD_STRATEGY_START,
        CMD_STRATEGY_STOP,
        CMD_STRATEGY_PAUSE,
        CMD_STRATEGY_RESUME,
        CMD_UPDATE_PARAMS,
        CMD_EMERGENCY_STOP,
        CMD_RESUME_TRADING,
        REQ_SNAPSHOT,
        CMD_ALGO_START,
        CMD_ALGO_PAUSE,
        CMD_ALGO_RESUME,
        CMD_ALGO_STOP,
        CMD_MODIFY_ORDER,
        CMD_BACKTEST_RUN,
        CMD_BACKTEST_CANCEL,
        CMD_CONDITIONAL_CREATE_OCO,
        CMD_CONDITIONAL_CREATE_BRACKET,
        CMD_CONDITIONAL_CREATE_TRAILING,
        CMD_CONDITIONAL_CANCEL,
        CMD_CONDITIONAL_LIST,
        CMD_SIMPLE_CONDITIONAL_CREATE,
        CMD_SIMPLE_CONDITIONAL_CANCEL,
        CMD_SIMPLE_CONDITIONAL_LIST,
        CMD_REVERSE_REPO_AUTO,
        CMD_REVERSE_REPO_BEST_RATE,
        CMD_IPO_SUBSCRIBE,
        CMD_IPO_SUBSCRIBE_ALL,
        CMD_IPO_LIST,
        CMD_OVERNIGHT_PLACE,
        CMD_OVERNIGHT_CANCEL,
        CMD_OVERNIGHT_LIST,
        CMD_AFTER_HOURS_PLACE,
        CMD_AFTER_HOURS_BATCH,
        CMD_FUNDS_TRANSFER,
        CMD_FUNDS_BALANCE,
        CMD_LIQUIDITY_QUERY,
        CMD_FUNDS_HISTORY,
        CMD_FUNDS_BANK_STREAM,
        CMD_FUNDS_SETTLEMENT_EXPORT,
        CMD_RISK_GUARDS_STATUS,
        CMD_RISK_RULES,
        CMD_INFRA_HEALTH,
        CMD_KERNEL_SNAPSHOT,
        "subscribe_instruments",  # Phase 4: 前端订阅标的
        "unsubscribe_instruments",  # Phase 4: 前端退订标的
        CMD_MARKETPLACE_LIST_TEMPLATES,
        CMD_MARKETPLACE_GET_TEMPLATE,
        CMD_MARKETPLACE_DEPLOY,
        CMD_MARKETPLACE_LIST_INSTANCES,
        CMD_MARKETPLACE_CONTROL,
        CMD_MARKETPLACE_GET_CATEGORIES,
        CMD_MARKETPLACE_GET_TAGS,
        # 审计修复(audit/opus48-20260615, C5/P1): 以下 8 个命令已在
        # ipc_dispatcher.install_handlers 注册 handler, 但漏入本白名单 →
        # _dispatch_and_reply 的白名单门控早退回 "no handler", 致 Web 交易通道切换
        # (CMD_TRADE_CHANNEL_SWITCH, 有在线调用方)与 FOF 看板 7 命令经 Engine 命令
        # 通道一律被拒。补齐白名单, 收口"handler 注册 / 白名单"双源契约漂移。
        messages.CMD_TRADE_CHANNEL_SWITCH,
        # 只读对账命令 (2026-08-08 通道切换审计 F3): Web GET /api/trade-channel
        # 查询 engine 实际路由通道, 透出 fallback 分歧. 只读, 无下单面.
        messages.CMD_TRADE_CHANNEL_STATUS,
        messages.CMD_FOF_REBALANCE,
        messages.CMD_FOF_SNAPSHOT,
        messages.CMD_FOF_RISK,
        messages.CMD_FOF_REPORT,
        messages.CMD_FOF_STRATEGIES,
        messages.CMD_FOF_PERFORMANCE,
        messages.CMD_FOF_CAPITAL_FLOW,
    }
)

# M-15 fix: L2_RESTRICTED 唯一权威源迁移到 constants.py
from .constants import L2_RESTRICTED_EVENT_TYPES as _L2_RESTRICTED_EVENT_TYPES
from .constants import PRODUCTION_ENV_NAMES as _PRODUCTION_ENV_NAMES

# 聚合行情——仅推送给前端关注的标的.
# - quote_snapshot / kline_1m: 聚合行情通道 (per-instrument 节流后的快照)
# - quote_update: NautilusBridgeActor 桥接的 NT msgbus QuoteTick 实时增量.
#   xtquant 全推 (XTQUANT_WHOLE_MARKETS=SH,SZ,BJ) 一秒 5k+ tick, 全发会把单
#   TCP IPC 通道灌爆 (web 端 events 读 45s 超时重连). 限定到前端
#   CMD_SUBSCRIBE_INSTRUMENTS 显式订阅的 watch-list, 只发前端真正展开的标的.
_QUOTE_FILTERED_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "quote_snapshot",
        "kline_1m",
        "quote_update",
    }
)

# 重放折叠：同标的完全覆盖型快照事件。初始/增量重放时同 (event_type,
# instrument_id) 只保留最新一帧——历史快照被更新帧覆盖后无重放价值。
# kline_1m 不在此列：每根 bar 时间戳不同，断连窗口漏掉的每根都有独立价值。
_REPLAY_COLLAPSE_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "quote_snapshot",
        "quote_update",
    }
)


def _collapse_snapshot_frames(
    missed: list[tuple[str, bytes]],
) -> list[tuple[str, bytes]]:
    """把覆盖型快照帧折叠到每 (event_type, instrument_id) 最新一帧.

    missed 已按 seq 升序（events_since 保证），同键后者必更新，记录最后
    出现的下标即可。帧 payload 无 instrument_id 时退化为按 event_type 折叠
    （每类型留最新一帧），保证不丢类型级最新状态。
    """
    if not missed:
        return missed
    latest: dict[tuple[str, str], int] = {}
    for idx, (et, frame) in enumerate(missed):
        if et not in _REPLAY_COLLAPSE_EVENT_TYPES:
            continue
        inst = ""
        msg = messages.frame_from_bytes(frame)
        if msg is not None:
            payload = msg.get("payload")
            if isinstance(payload, dict):
                v = payload.get("instrument_id")
                if isinstance(v, str):
                    inst = v
        latest[(et, inst)] = idx
    if not latest:
        return missed
    keep = set(latest.values())
    return [
        (et, frame)
        for idx, (et, frame) in enumerate(missed)
        if et not in _REPLAY_COLLAPSE_EVENT_TYPES or idx in keep
    ]


# 幂等缓存 TTL（秒）
_IDEMPOTENCY_TTL: float = 5 * 60.0

# 命令执行超时（秒）—— 客户端/桥接层等待上限必须 ≥ _CMD_EXEC_TIMEOUT，
# 否则慢命令被客户端假超时后重试（新 message_id）会绕过引擎幂等缓存造成
# 重复下单（G-002）。
_EMERGENCY_CMD_TIMEOUT: float = 1.0  # 项目规则 10.3 要求急停 1 秒 SLO
_CMD_EXEC_TIMEOUT: float = 10.0


def _resolve_cmd_timeout(cmd_type: str) -> float:
    """命令级超时分级。"""
    return _EMERGENCY_CMD_TIMEOUT if cmd_type == CMD_EMERGENCY_STOP else _CMD_EXEC_TIMEOUT


# 前端订阅标的数量上限 —— 订阅对象是 watch-list，远超即视为异常输入整体拒绝（G-009）
_MAX_SUBSCRIBE_INSTRUMENTS: int = 5000

# 峰值负载审计 PL-2 (2026-09-28): 事件入站合并漏斗参数。
# publish_event 旧形态每事件一个 call_soon_threadsafe 闭包 —— loop 被拖慢时
# ready queue 闭包数无界增长（与 xtdata D-1 已修形态同构，仅行情侧修过）。
# 合并漏斗改为：线程安全 deque + 至多一个 drain 闭包 + 切片让出。
# 切片尺寸对齐 xtdata 行情切片（500 条/次），给同 loop 的急停命令留插入机会。
_EVENT_DRAIN_SLICE: int = 500
# 入站积压软上限：超过后从最旧端丢弃 quote 族事件（丢帧计数 + metric）；
# 非 quote 事件（订单/成交/告警等权威事件，且是 EventJournal 落盘源）绝不丢。
_EVENT_PENDING_SOFT_MAX: int = 10_000
# 可过载丢弃的事件族 = 聚合行情过滤族（quote_snapshot/kline_1m/quote_update）。
_EVENT_DROPPABLE_OVERLOAD: frozenset[str] = _QUOTE_FILTERED_EVENT_TYPES


def _payload_digest(payload: dict[str, Any]) -> str:
    """命令 payload 内容摘要 —— 幂等缓存键的补充因子（G-005）。

    同 (cmd_id, cmd_type) 但 payload 不同的请求不是同一请求，必须重新执行；
    摘要按 sort_keys 规范化，保证同语义 payload 的稳定哈希。
    """
    import json as _json

    try:
        canonical = _json.dumps(
            payload, sort_keys=True, default=str, ensure_ascii=False, allow_nan=False
        )
    except (TypeError, ValueError):
        canonical = repr(payload)
    return hashlib.sha256(canonical.encode("utf-8", errors="replace")).hexdigest()


# 前端订阅 TTL（秒）—— 超过此时间无活跃订阅的标的从 watched 列表中清除。
# 配合前端 120s 心跳 (HEARTBEAT_TIMEOUT=15s × 2 = 30s 宽限 × 4 = 留 5× 心跳余量)，
# 600s = 10 min 保证: 心跳抖动 1-2 个周期 + 浏览器后台/失焦短时不误清。
# 提取为常量供 tests/test_ipc_branches.py 引用, 避免魔数/测试阈值再漂移 (PR #1434 债)。
_WATCH_TTL_SECONDS: float = 10 * 60.0
_MAX_POOL_WATCH_LEASES = 256


@dataclass
class _PoolWatchLease:
    owner: str
    touched_at: float
    revision: int = 0
    instruments: set[str] = field(default_factory=set)


from .socket_utils import _enable_tcp_nodelay, _runtime_dir


def _default_runtime_dir() -> str:
    return _runtime_dir()


# C-02: _safe_env_int 已迁移到 ConfigManager，所有调用点改用 get_config().get_int() + 范围校验.
# 保留空行保持行号稳定.


def _safe_env_int(
    name: str,
    default: int,
    *,
    min_val: int | None = None,
    max_val: int | None = None,
) -> int:
    """env_int 的范围校验版 (兼容旧调用方 + 测试 fixture).

    C-02 收敛后生产代码改走 get_config().get_int(), 但仍有 dispatcher 旁路 / 外部脚本
    通过 ``ex._safe_env_int(...)`` 反射访问. 保留薄包装让 (a) 旧调用图不破裂,
    (b) test_engine_server_helpers / test_execution_connect_migration 测的范围校验
    语义有承载点. 内部委托 env_utils.env_int.
    """
    from my_trader_pkg.env_utils import env_int as _env_int
    from my_trader_pkg.env_utils import env_str as _env_str

    raw = _env_str(name)
    if not raw:
        return _env_int(name, default)
    try:
        val = int(raw)
    except (ValueError, TypeError):
        import logging as _l

        _l.getLogger(__name__).warning(
            "%s=%r 非数字，使用默认值 %d",
            name,
            raw,
            default,
        )
        return default
    if min_val is not None and val < min_val:
        import logging as _l

        _l.getLogger(__name__).warning(
            "%s=%d < min %d，使用默认值 %d",
            name,
            val,
            min_val,
            default,
        )
        return default
    if max_val is not None and val > max_val:
        import logging as _l

        _l.getLogger(__name__).warning(
            "%s=%d > max %d，使用默认值 %d",
            name,
            val,
            max_val,
            default,
        )
        return default
    return val


# 单个 writer 的出站 queue 容量；超过则丢最早的事件（滑动窗口）
_PER_CLIENT_QUEUE: int = max(1, min(get_config().get_int("ipc.per_client_queue", 512), 10000))


# =============================================================================
# EventJournal — 事件帧持久化日志
# =============================================================================
# 设计意图：
# - Engine 发布的每条事件帧在入 EventBuffer 的同时追加到 Journal
# - Journal 是 append-only 的二进制文件，条目录格式：
#     8B BE uint64  timestamp_ns (写入时间)
#     4B BE uint32   frame_len
#     N bytes        frame_bytes (已编码的帧)
# - Engine 重启时从 Journal 回放事件到 EventBuffer，确保跨重启不丢事件
# - 自动轮转：单文件超过 _max_size 后切到新文件
# - 自动清理：保留最近 _max_segments 个分片，旧分片自动删除
# =============================================================================

_JOURNAL_MAGIC: bytes = b"HXJLv01"
_JOURNAL_ENTRY_HEADER_FMT: str = ">QI"
_JOURNAL_ENTRY_HEADER_SIZE: int = struct.calcsize(_JOURNAL_ENTRY_HEADER_FMT)

# D-4 (行情热路径设计集 §4): 写线程有界队列与批量写参数.
# 条目格式 (>QI 头自定界) 逐字节不变 —— replay 解析零改动.
_JOURNAL_MAX_PENDING_BYTES: int = 8 * 1024 * 1024  # 待写字节上界 (满即丢+计数)
_JOURNAL_MAX_PENDING_ENTRIES: int = 16384  # 待写条目上界
_JOURNAL_BATCH_BYTES: int = 256 * 1024  # 单批聚合上限
_JOURNAL_BATCH_WAIT_SEC: float = 0.005  # 批窗口 (5ms)


class EventJournal:
    """事件帧持久化日志 (D-4: 独立写线程 + 有界字节队列 + 批量落盘).

    参数
    ----
    dir_path : str
        Journal 文件存放目录.默认 ``<project>/data/ipc_journal``
    max_size : int
        单个分片最大字节数，超过后自动轮转.默认 16 MiB
    max_segments : int
        最多保留的分片数量，超出的旧分片自动删除.默认 10
    async_writer : bool
        D-4 写线程模式 (默认开). 关闭则回退原「loop 线程内联同步写」路径
        (回滚开关, 条目字节与回放语义完全一致).
    max_pending_bytes / max_pending_entries : int
        写线程待写队列上界 (满即丢帧并计入 ``_dropped_frames``, 与磁盘不足
        丢帧同口径). 默认 8MiB / 16k 条.

    写线程语义
    ----------
    - 单生产者 (引擎 loop 线程 ``append``): 预打包 ``>QI`` 头条目 → 入有界
      队列 (deque + Condition notify), 满即丢; loop 线程从此零磁盘 IO.
    - 写线程 (daemon): 批量 concat 单次 ``os.write``; 轮转 / open /
      disk_usage 全部只在写线程发生; 批窗口 5ms / 256KiB.
    - 写序保真: 单 deque FIFO; 崩溃丢失窗口 = 最后 ≤5ms 批 (与原 page
      cache 语义同量级, 无 fsync).
    - ``replay()`` / ``periodic_cleanup()`` 经排空屏障 + 文件锁与写线程
      互斥, 不读半写数据.
    - per-event 指标 (segment_count/size) 改读缓存计数 (``stats()``),
      消灭原每事件 ``os.listdir``.
    """

    def __init__(
        self,
        dir_path: str | None = None,
        max_size: int = 16 * 1024 * 1024,
        max_segments: int = 10,
        *,
        async_writer: bool = True,
        max_pending_bytes: int = _JOURNAL_MAX_PENDING_BYTES,
        max_pending_entries: int = _JOURNAL_MAX_PENDING_ENTRIES,
    ) -> None:
        if dir_path is None:
            # TEST_MODE 默认化 (R3-followup-7):
            # 旧默认 `<project>/python/data/ipc_journal/` 在 TEST_MODE 下会跨
            # 测试残留旧帧, 即使 engine_server 已 reset_event_seq_counter,
            # replay() 仍会把上次跑遗留的帧注入 EventBuffer.
            # 改默认: TEST_MODE=true 走进程级 tempdir, 避免污染共享 data 目录;
            # 生产 / 未设 TEST_MODE 仍走原 <project>/data/ipc_journal/.
            if env_bool("TEST_MODE", False):
                import tempfile

                dir_path = tempfile.mkdtemp(prefix="hx_ipc_journal_test_")
            else:
                project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                dir_path = os.path.join(project_dir, "data", "ipc_journal")
        self._dir = dir_path
        self._max_size = max(4096, min(max_size, 256 * 1024 * 1024))
        self._max_segments = max(2, min(max_segments, 100))
        self._async = bool(async_writer)
        self._max_pending_bytes = max(64 * 1024, int(max_pending_bytes))
        self._max_pending_entries = max(16, int(max_pending_entries))

        self._current_fd: int = -1
        self._current_path: str = ""
        self._current_size: int = 0
        # M-14 fix: 磁盘不足/队列满丢帧计数器 (生产者与写线程都可能递增,
        # 诊断计数近似递增可接受)
        self._dropped_frames: int = 0
        self._write_lock = threading.Lock()  # 仅 inline 模式使用 (原互斥语义)
        self._file_lock = threading.Lock()  # D-4: 写线程 os.write 与 replay/清理互斥
        self._closed: bool = False
        # LV-B4-02: close 的「排空完成」标志 —— _closed 在 join 前就置位, 写线程
        # 排空期间仍须照常开文件写尾批; 只有 _close_current 完成后 (fd 已关) 才
        # 禁重开, 否则晚醒写线程会重开新段违反 close 契约。
        self._closed_done: bool = False
        # D-4: 写线程队列与屏障
        self._entries: deque[bytes] = deque()
        self._pending_bytes: int = 0
        self._qcond = threading.Condition()
        self._stop_requested: bool = False
        self._idle_evt = threading.Event()  # 写线程安全点: 队列空且已 park
        # replay 请求闸：持续 append 时让写线程在当前批次后让出文件锁，
        # 避免非公平 threading.Lock 令 replay 永久饥饿。
        self._replay_requested = threading.Event()
        self._writer_thread: threading.Thread | None = None
        # D-4: 指标缓存计数 (消灭每事件 os.listdir; open/轮转/清理点刷新)
        self._stats_segments: int = 0

    # ------------------------------------------------------------------
    # 写入
    # ------------------------------------------------------------------
    def append(self, frame: bytes) -> None:
        """将一帧追加到 Journal.

        线程安全：可在任意线程调用（通过 ``call_soon_threadsafe``）.
        写入失败只记日志，不抛异常——Journal 是辅助保障，不能阻塞交易主链路.

        D-4: ``async_writer=True`` (默认) 时本方法只做「打包 + 入队」,
        磁盘 IO 全部在独立写线程; 队列满即丢帧并计数 (与磁盘不足同口径).
        """
        if self._closed or not frame:
            return
        if not self._async:
            self._append_inline(frame)
            return
        entry = struct.pack(_JOURNAL_ENTRY_HEADER_FMT, clock.wall_ns(), len(frame)) + frame
        with self._qcond:
            if self._writer_thread is None:
                self._start_writer_locked()
            if (
                self._pending_bytes + len(entry) > self._max_pending_bytes
                or len(self._entries) >= self._max_pending_entries
            ):
                self._dropped_frames += 1
                if self._dropped_frames <= 3 or self._dropped_frames % 1000 == 0:
                    logger.warning(
                        f"EventJournal 丢帧（写队列满, loop 落后于落盘）: "
                        f"累计 {self._dropped_frames} 帧"
                    )
                return
            self._entries.append(entry)
            self._pending_bytes += len(entry)
            self._qcond.notify()

    def _append_inline(self, frame: bytes) -> None:
        """``async_writer=False`` 回滚路径: 原 loop 线程内联同步写 (语义不变)."""
        with self._write_lock:
            try:
                self._ensure_open()
                ts_ns = clock.wall_ns()
                entry = struct.pack(_JOURNAL_ENTRY_HEADER_FMT, ts_ns, len(frame))
                # LV-B4-02 盲审 2#: fd 检查与 os.write 同锁 (与 close 的
                # _close_current 互斥); 锁内复检 _closed_done —— 晚醒时 close
                # 排空已完成, 刚开的 fd 立即关闭按丢帧登记, 不重开新段。
                with self._file_lock:
                    if self._closed_done:
                        self._close_current()
                    # M-14 fix: 磁盘不足或文件打开失败时 fd < 0，计入丢帧
                    if self._current_fd < 0:
                        self._dropped_frames += 1
                        if self._dropped_frames <= 3 or self._dropped_frames % 1000 == 0:
                            logger.warning(
                                f"EventJournal 丢帧（磁盘不足/文件未打开）: "
                                f"累计 {self._dropped_frames} 帧"
                            )
                        return
                    os.write(self._current_fd, entry + frame)
                self._current_size += len(entry) + len(frame)
                if self._current_size >= self._max_size:
                    self._rotate()
                    self._refresh_stats()
            except OSError as e:
                logger.warning(f"EventJournal append 失败: {e}")
                self._dropped_frames += 1  # M-14 fix: 写入失败也计入丢帧
                self._close_current()

    # ------------------------------------------------------------------
    # D-4: 写线程
    # ------------------------------------------------------------------
    def _start_writer_locked(self) -> None:
        """启动写线程 (调用方须持 _qcond; append 首次触发, 惰性启动)."""
        self._writer_thread = threading.Thread(
            target=self._writer_loop, name="EventJournalWriter", daemon=True
        )
        self._writer_thread.start()

    def _writer_loop(self) -> None:
        while True:
            with self._qcond:
                while not self._entries or (
                    self._replay_requested.is_set() and not self._stop_requested
                ):
                    # 安全点: 队列空 (排空屏障 _wait_drained 在此被观测到)
                    self._idle_evt.set()
                    if self._stop_requested:
                        return
                    self._qcond.wait(_JOURNAL_BATCH_WAIT_SEC)
                # 取一批 (≤256KiB); 5ms 窗口由上方 wait 提供
                batch: list[bytes] = []
                size = 0
                while self._entries and size < _JOURNAL_BATCH_BYTES:
                    e = self._entries.popleft()
                    batch.append(e)
                    size += len(e)
                self._pending_bytes -= size
            self._write_batch(batch)

    def _write_batch(self, batch: list[bytes]) -> None:
        data = b"".join(batch)
        try:
            self._ensure_open()
            # LV-B4-02 (2026-09-16): fd 检查与 os.write 同锁 —— 旧实现检查在
            # _file_lock 外, close() 的 join(2s) 超时后关 fd 会落在「检查通过 →
            # 写入」之间 (EBADF 丢尾批)。检查+写入与 close 的 _close_current
            # 同锁互斥后, 晚醒写线程要么整批写完, 要么见 fd<0 按丢帧登记。
            # 盲审 2#: 锁内复检 _closed_done —— 慢盘上 _ensure_open 期间 close
            # 已排空完成, 刚开的 fd 立即关闭按丢帧登记, 不产生 close 后新段。
            with self._file_lock:
                if self._closed_done:
                    self._close_current()
                if self._current_fd < 0:
                    self._dropped_frames += len(batch)
                    if self._dropped_frames <= 3 or self._dropped_frames % 1000 == 0:
                        logger.warning(
                            f"EventJournal 丢帧（磁盘不足/文件未打开）: 累计 {self._dropped_frames} 帧"
                        )
                    return
                os.write(self._current_fd, data)
            self._current_size += len(data)
            if self._current_size >= self._max_size:
                self._rotate()
                self._refresh_stats()
        except OSError as e:
            logger.warning(f"EventJournal 批量写入失败: {e}")
            self._dropped_frames += len(batch)
            self._close_current()

    def _wait_drained(self, timeout: float = 1.0) -> bool:
        """排空屏障: 等待写线程把当前队列写完并到达安全点 (有界等待)."""
        if self._writer_thread is None:
            return True
        self._idle_evt.clear()
        with self._qcond:
            self._qcond.notify_all()  # 唤醒 park 中的写线程重新评估
        ok = self._idle_evt.wait(timeout)
        if not ok:
            logger.debug("EventJournal 排空屏障超时 (%.1fs), 继续执行 (容忍在途批)", timeout)
        return ok

    # ------------------------------------------------------------------
    # 回放
    # ------------------------------------------------------------------
    def replay(self) -> list[bytes]:
        """按写入顺序回放所有分片中的帧列表.

        Returns
        -------
        list[bytes]
            已编码的帧字节串列表.若 Journal 目录不存在或为空，返回空列表.

        Notes
        -----
        M-13: replay 与写入互斥，避免读到半写数据. D-4: async 模式经
        「排空屏障 + 文件锁」替代原 ``_write_lock`` 互斥 —— 启动期回放
        (主用场景) 队列必空, 语义与原实现一致.
        """
        if self._async:
            # 先通知写线程：完成当前批次后停在安全点，再竞争文件锁。
            # 仅依赖 threading.Lock 会在持续 append 时被写线程反复抢占，
            # 使 replay 无限等待（L3 实测可稳定复现）。
            self._replay_requested.set()
            with self._qcond:
                self._qcond.notify_all()
            try:
                self._wait_drained()
                with self._file_lock:
                    return self._replay_files()
            finally:
                self._replay_requested.clear()
                with self._qcond:
                    self._qcond.notify_all()
        with self._write_lock:
            return self._replay_files()

    def _replay_files(self) -> list[bytes]:
        frames: list[bytes] = []
        try:
            segments = self._sorted_segments()
        except OSError:
            return frames

        for seg_path in segments:
            try:
                with open(seg_path, "rb") as f:
                    data = f.read()
            except OSError as e:
                logger.warning(f"EventJournal 读取分片 {seg_path} 失败: {e}")
                continue

            offset = 0
            while offset + _JOURNAL_ENTRY_HEADER_SIZE <= len(data):
                _ts_ns, frame_len = struct.unpack_from(_JOURNAL_ENTRY_HEADER_FMT, data, offset)
                offset += _JOURNAL_ENTRY_HEADER_SIZE
                if frame_len == 0 or offset + frame_len > len(data):
                    break
                frames.append(data[offset : offset + frame_len])
                offset += frame_len

        return frames

    # ------------------------------------------------------------------
    # 清理
    # ------------------------------------------------------------------
    async def periodic_cleanup(self) -> None:
        """清理多余分片（由 Engine 定期调度）."""
        if self._async:
            self._wait_drained()
        try:
            with self._file_lock:
                segments = self._sorted_segments()
                while len(segments) > self._max_segments:
                    oldest = segments.pop(0)
                    try:
                        os.unlink(oldest)
                        logger.debug(f"EventJournal 清理旧分片: {oldest}")
                    except OSError as e:
                        logger.debug(f"EventJournal 无法删除旧分片 {oldest}: {e}")
            self._refresh_stats()
        except OSError:
            return

    def close(self) -> None:
        """关闭当前 Journal 文件 (D-4: 先排空写线程, 2s 兜底)."""
        self._closed = True
        if self._async and self._writer_thread is not None:
            with self._qcond:
                self._stop_requested = True
                self._qcond.notify_all()
            # 写线程先排空队列再退出 (drain 超时 2s 兜底关 fd)
            self._writer_thread.join(timeout=2.0)
        # LV-B4-02: 持 _file_lock 关 fd —— 与写线程「fd 检查 + os.write」同锁互斥,
        # join 超时后关 fd 不再落在写线程的检查-写入窗口之间 (EBADF 丢尾批)。
        # LV-B4-03（Tier 增量审计 2026-09-17）: _closed_done 必须与 _close_current
        # 同锁置位 —— 锁外赋值会留下「close 已关 fd、写线程随后才看到标志」的窗口,
        # 与 _ensure_open 的建段交错时仍会落新段。
        with self._file_lock:
            self._closed_done = True
            self._close_current()

    @property
    def segment_count(self) -> int:
        try:
            return len(self._sorted_segments())
        except OSError:
            return 0

    def stats(self) -> tuple[int, int]:
        """D-4: 指标缓存快照 (segments, size_bytes) —— 每事件指标读这里,
        消灭原每事件 os.listdir; 缓存在 open/轮转/清理点刷新."""
        return (self._stats_segments, self._current_size)

    @property
    def current_size(self) -> int:
        return self._current_size

    # ------------------------------------------------------------------
    # 内部
    # ------------------------------------------------------------------
    def _close_done_now(self) -> bool:
        """**锁内复检专用**读法：把 ``_closed_done`` 藏在方法调用后面。

        直接写 ``if self._closed_done:`` 时，mypy 会把本函数入口快路径那次读取
        （上面 ``if self._closed_done: return``）的收窄一直带到锁内复检处，判定
        「恒为 False」→ 报 unreachable。而锁内复检恰恰是 LV-B4-03 的要害：
        等锁期间别的线程可能已把 ``_closed_done`` 置真，必须在锁内重读。
        经方法读取可阻断收窄，运行时行为与原直读完全一致。
        """
        return self._closed_done

    def _ensure_open(self) -> None:
        if self._closed_done:
            # LV-B4-02: close 排空完成 (fd 已关) 后写线程晚醒不得重开新段
            return
        if self._current_fd >= 0:
            return
        os.makedirs(self._dir, exist_ok=True, mode=0o700)
        _disk = shutil.disk_usage(self._dir)
        if _disk.free < max(self._max_size, 100 * 1024 * 1024):
            logger.error(
                f"EventJournal 磁盘空间不足: {_disk.free / (1024 * 1024):.0f}MiB 可用, "
                f"需要 ≥{max(self._max_size, 100 * 1024 * 1024) / (1024 * 1024):.0f}MiB"
            )
            return
        segment_index = 0
        try:
            existing = [
                int(os.path.splitext(os.path.basename(p))[0]) for p in self._sorted_segments()
            ]
            if existing:
                segment_index = existing[-1]
        except (OSError, ValueError):
            logger.debug("EventJournal 段号解析失败按从 0 起继续: dir=%r", self._dir, exc_info=True)
            pass

        self._current_path = os.path.join(self._dir, f"{segment_index + 1:05d}.jlog")
        try:
            with self._file_lock:
                # LV-B4-03（Tier 增量审计 2026-09-17）: 建段与 close() 的「置
                # _closed_done + 关 fd」须同持 _file_lock —— 旧实现只在函数入口
                # 锁外读一次 _closed_done, close() 全程跑完后本协程仍会走到下面
                # 的 os.open 落一个 0 字节空段 (LV-B4-02 自述的「不重开新段」契约
                # 未达成): 该空段被 stats()/replay() 计入, 且因是最新段而挤占
                # periodic_cleanup 的保留位, 使合法旧段被提前删除。故此处锁内
                # 复检 (函数入口那次读仅作快路径)。锁序安全: 两个调用点
                # (_append_inline / _write_batch) 均在 _file_lock 之外调用本函数,
                # 全仓无「先持 _file_lock 再取 _write_lock」路径, 无反向锁序。
                if self._close_done_now():
                    self._current_path = ""
                    return
                # O_BINARY 必须显式带上: Windows 上 os.open 默认走文本模式, 会把写入
                # 字节流中的 0x0a (\n) 翻译成 0x0d 0x0a (\r\n), 使二进制 Journal 帧
                # 多出 1 字节 / 个 0x0a -> replay() 解析到错位的 frame_len -> 丢帧或
                # 整段返回 []. 帧头含 wall_ns 时间戳, 某些时刻其字节恰含 0x0a, 故表现
                # 为非确定性的偶发丢帧 (Windows 专属生产 bug). 读侧用 open(..,"rb"),
                # 写侧必须对称走二进制. O_BINARY 在 POSIX 上不存在, getattr 兜底为 0.
                self._current_fd = os.open(
                    self._current_path,
                    os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0),
                    0o600,
                )
                self._current_size = os.fstat(self._current_fd).st_size
            self._refresh_stats()
        except OSError as e:
            logger.warning(f"EventJournal 无法打开 {self._current_path}: {e}")
            self._current_fd = -1
            self._current_path = ""

    def _rotate(self) -> None:
        self._close_current()

    def _close_current(self) -> None:
        if self._current_fd >= 0:
            with contextlib.suppress(OSError):
                os.close(self._current_fd)
            self._current_fd = -1
            self._current_path = ""
            self._current_size = 0

    def _sorted_segments(self) -> list[str]:
        if not os.path.isdir(self._dir):
            return []
        files = [
            os.path.join(self._dir, f)
            for f in os.listdir(self._dir)
            if f.endswith(".jlog") and f[:-5].isdigit() and len(f[:-5]) == 5
        ]
        files.sort()
        return files

    def _refresh_stats(self) -> None:
        """D-4: 刷新 segment 数缓存 (只在 open/轮转/清理等低频点调用)."""
        try:
            self._stats_segments = len(self._sorted_segments())
        except OSError:
            self._stats_segments = 0


# 命令处理器签名：(payload) -> 返回 ack payload 的 dict
#   支持同步函数或 async 函数，返回值必须可 JSON 序列化
CommandHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]] | dict[str, Any]]


# 生产环境白名单 _PRODUCTION_ENV_NAMES 已迁移到 constants.py 作唯一权威源
# （顶部 import；与 peer_auth._is_strict_auth 共享，消除"是否生产"判定口径漂移）。


def _require_hmac_when_no_secret(env_name: str) -> bool:
    """无 IPC 密钥时判定是否仍强制 HMAC(把当前环境视为受保护/生产环境)。

    信任边界专项 (2026-09-15, F-4 单源化): 判定逻辑已收口到
    ``messages.require_hmac_when_no_secret``(Engine↔Web / HFT↔AI / HFT↔Worker
    三通道共用同一权威源), 本函数保留为薄代理 —— 既有内部调用与按名 patch 的
    测试不失效。安全契约不变: 生产白名单恒 True; MT_IPC_REQUIRE_HMAC 只能收紧
    不能放松。
    """
    return messages.require_hmac_when_no_secret(env_name)


class EngineIPCServer:
    """Engine 侧 IPC 服务器（事件广播 + 命令响应）.

    用法
    ----
    >>> server = EngineIPCServer(
    ...     events_path="/tmp/hx_events.sock",
    ...     cmds_path="/tmp/hx_cmds.sock",
    ... )
    >>> server.register_handler(messages.CMD_CLOSE_POSITION, on_close)
    >>> await server.start()
    >>> # 在交易链路中：
    >>> server.publish_event(messages.EVT_ORDER_UPDATE, {"order_id": "..."})
    """

    def __init__(
        self,
        events_path: str | None = None,
        cmds_path: str | None = None,
        *,
        socket_mode: int = 0o600,
        events_port: int | None = None,
        cmds_port: int | None = None,
    ) -> None:
        if events_path is None or cmds_path is None:
            _runtime_dir_val = _runtime_dir()
            if events_path is None:
                events_path = str(Path(_runtime_dir_val) / "hx_events.sock")
            if cmds_path is None:
                cmds_path = str(Path(_runtime_dir_val) / "hx_cmds.sock")
        self._events_path = events_path
        self._cmds_path = cmds_path
        self._socket_mode = socket_mode
        # 端口解析优先级:构造参数 > env(MT_IPC_EVENTS_PORT/MT_IPC_CMDS_PORT) > config(ipc.*_port) >
        # 硬默认 19876/19877。env 覆盖让冒烟测试 / 多实例能隔离端口(默认部署不设即沿用
        # 19876/77,行为不变);_safe_env_int 做 [1024,65535] 范围校验,越界回默认 + 告警。
        self._events_port = events_port or _safe_env_int(
            "MT_IPC_EVENTS_PORT",
            max(1024, min(get_config().get_int("ipc.events_port", 19876), 65535)),
            min_val=1024,
            max_val=65535,
        )
        self._cmds_port = cmds_port or _safe_env_int(
            "MT_IPC_CMDS_PORT",
            max(1024, min(get_config().get_int("ipc.cmds_port", 19877), 65535)),
            min_val=1024,
            max_val=65535,
        )

        self._is_windows = sys.platform.startswith("win")
        self._is_test_mode = env_bool("TEST_MODE", False)

        self._events_srv: asyncio.base_events.Server | None = None
        self._cmds_srv: asyncio.base_events.Server | None = None

        # 活跃 event 客户端写队列（每连接独立，避免慢客户端拖累快的）
        self._event_queues: set[asyncio.Queue[bytes]] = set()

        # 前端关注标的管理（Phase 4：IPC 按需推送）
        self._watched_instruments: set[str] = set()
        self._watch_timestamps: dict[str, float] = {}
        self._pool_watch_leases: dict[str, _PoolWatchLease] = {}

        # 峰值负载审计 PL-2 (2026-09-28): 事件入站合并漏斗状态。
        # publish_event 从任意线程 append 到 _pending_events，loop 上至多一个
        # drain 闭包在跑（_event_drain_scheduled 门闩，drain 开始时先清零）。
        # 条目为 (event_type, payload, enq_mono) —— enq_mono 供观测任务计算
        # 最老条目年龄（P1 缺口「队列年龄」的引擎侧接线）。
        self._pending_events: deque[tuple[str, dict[str, Any], float]] = deque()
        self._event_drain_scheduled: bool = False

        # 峰值负载审计 PL-6 (2026-09-28): 引擎侧观测接线 —— loop lag 心跳 +
        # 漏斗/每客户端队列的深度与最老年龄 gauge（1Hz 快照，SPEC §5.2 必采信号）。
        self._obs_task: asyncio.Task | None = None
        self._obs_interval: float = 1.0  # 测试可注入更短周期
        self._obs_tick: asyncio.Event | None = None  # 每次快照后释放（测试可等）
        self._loop_lag_warn_ms: float = 500.0  # 超阈告警线（观测线，非 SLO）

        # 命令处理器表
        self._handlers: dict[str, CommandHandler] = {}

        # 幂等缓存：(cmd_id, cmd_type) → (expire_ts, ack_msg, payload_digest)
        # audit v10 P1-1: 之前 key 仅用 cmd_id,跨 cmd_type 误命中 —
        # 同一 cmd_id 不同 cmd_type 的请求会返回错误命令的 ack
        # (例:submit_order 后用相同 id 发 cancel_order,缓存命中后
        # 直接返回 submit_order 的 ack → cancel_order 永远不会被执行).
        # G-005: 第三元 payload_digest 区分同 id 同 type 不同 payload 的请求.
        self._idem_cache: dict[
            tuple[str, str], tuple[float, dict[str, Any] | None, str | None]
        ] = {}
        self._idem_lock = asyncio.Lock()
        self._idem_cache_max_size = 10000

        self._cmd_semaphore = asyncio.Semaphore(50)
        # Python 3.11+ event loop 用 WeakSet 持有 task 引用 —— fire-and-forget
        # asyncio.create_task() 没有外部强引用就可能被 GC 中途取消.
        # 这里维护一个强引用集合，配合 add_done_callback 自动清理.
        self._dispatch_tasks: set[asyncio.Task] = set()

        # 峰值负载审计 PL-1 (2026-09-28): 急停 handler shielded 执行的强引用
        # （wait_for 超时只作用于 ack 等待，handler 本体继续跑完撤单链）。
        # value 里的 box 由 _run_shielded_handler 持有同一引用，用于完成回调
        # 区分「ack 已超时后补结局留痕」与正常路径。
        self._shielded_handlers: dict[asyncio.Task, dict[str, Any]] = {}

        self._global_cmd_timestamps: list[float] = []
        self._cmd_rate_lock = asyncio.Lock()
        self._cfg = get_config()
        self._cmd_rate_limit = self._cfg.get_int("ipc.cmd_rate_limit", 100)
        self._cmd_rate_window = self._cfg.get_float("ipc.cmd_rate_window", 60.0)

        # 事件环形缓冲区：供 Web 重连时增量重放
        # 观察项登记 (2026-08-04 回测运行时审计): Web 断连窗口内事件超缓冲容量时
        # replay 会丢旧事件 (理论上含终态事件); 现有 DB 30s fallback 已兜底终态找回,
        # 暂不调整。
        _buf_size = max(100, min(get_config().get_int("ipc.event_buffer_size", 2000), 50000))
        self._event_buffer = messages.EventBuffer(maxlen=_buf_size)

        # 事件持久化 Journal：Engine 重启后重建 EventBuffer
        _journal_dir = self._cfg.get_str("ipc.journal_dir", "")
        _journal_max_size = self._cfg.get_int("ipc.journal_max_size_mb", 16)
        _journal_max_segments = self._cfg.get_int("ipc.journal_max_segments", 10)
        # D-4: 写线程模式默认开; ipc.journal_async=false 一键回退内联同步写
        _journal_async = self._cfg.get_bool("ipc.journal_async", True)
        self._journal = EventJournal(
            dir_path=_journal_dir if _journal_dir else None,
            max_size=_journal_max_size * 1024 * 1024,
            max_segments=_journal_max_segments,
            async_writer=_journal_async,
        )

        # 每客户端 delivery 追踪：peer_key → {"last_acked": {event_type: seq}, "last_ack_ts": monotonic}
        self._client_ack_state: dict[str, dict[str, Any]] = {}
        self._ack_timeout: float = max(
            15.0, min(self._cfg.get_float("ipc.ack_timeout", 30.0), 120.0)
        )
        # 事件客户端写循环 drain 超时：复用 ipc.send_drain_timeout 权威键
        # （与 strategy_client 发送路径同语义）。假死 Web 端（进程活着但不再
        # 读 socket）会让无超时的 drain 无限阻塞：handler 协程连同
        # _event_queues 中的队列永久泄漏，且 ACK 超时机制投送的断开哨兵
        # 也永远等不到写循环消费——"主动断开"在最需要它的场景完全失效。
        self._event_drain_timeout: float = max(
            2.0, min(self._cfg.get_float("ipc.send_drain_timeout", 10.0), 120.0)
        )

        # 每个出站队列的序列号追踪：queue_id → {"last_enqueued": {event_type: seq}, "peer": str}
        self._queue_seq_state: dict[int, dict[str, Any]] = {}

        self._loop: asyncio.AbstractEventLoop | None = None
        self._started: bool = False
        self._start_stop_lock: asyncio.Lock = asyncio.Lock()
        self._cleanup_event: asyncio.Event = asyncio.Event()

        self._handshake_timeout: float = max(
            0.5, min(self._cfg.get_float("ipc.handshake_timeout", 5.0), 60.0)
        )

        # 静默期心跳：收盘后无业务事件下发时，Web 端 read_loop 会因 HEARTBEAT_TIMEOUT 触发重连.
        # 服务端定期广播 EVT_HEARTBEAT 帧（不进 EventBuffer / EventJournal，不消耗 seq）刷新对端时钟，
        # 同时配合 Web 端 keepalive ACK，避免 ACK 超时 / 心跳超时引起的循环重连日志噪声.
        self._heartbeat_interval: float = max(
            1.0, min(self._cfg.get_float("ipc.heartbeat_interval", 5.0), 60.0)
        )
        self._heartbeat_task: asyncio.Task | None = None

        # IPC listener watchdog: 定期检查 events/cmds Server 是否还 serving,
        # 死了 (Windows WinError 64) 就 rebind. 间隔默认 5s, 上下界
        # [1, 60]; 配 ``ipc.listener_watchdog_interval`` 可调.
        self._ipc_watchdog_interval_sec: float = max(
            1.0, min(self._cfg.get_float("ipc.listener_watchdog_interval", 5.0), 60.0)
        )
        self._ipc_listener_watchdog_task: asyncio.Task | None = None

        # ── Phase 2 S2.1: 可选 KafkaEventTap (默认关) ──
        # 配置 kafka.enabled=True 时, _start_impl 内启动 producer 并把每条
        # 入队的事件帧抄送一份到 Redpanda. 启动失败 / broker 不可达不影响
        # HFT 主路径; 失败模式见 ipc/kafka_tap.py.
        self._kafka_tap: Any = None  # KafkaEventTap | None (lazy)

        # ── AI 事件旁路 (subscribe_event, 2026-07-12) ──
        # 与 KafkaEventTap 同款"抄送不替换"模式: run_hft_engine 装配时把
        # AIIPCServer.publish_event_threadsafe 的包装挂进来, _enqueue_event
        # 内同步调用 (包装内部仅做白名单判断 + run_coroutine_threadsafe 入队,
        # 微秒级不阻塞 event loop). L2 raw 在 publish_event 上游已被拦截,
        # 永不到达本 tap (监管红线).
        self._ai_event_tap: Callable[[str, dict[str, Any]], None] | None = None

    # ------------------------------------------------------------------
    # 公共 API
    # ------------------------------------------------------------------
    def set_ai_event_tap(self, fn: Callable[[str, dict[str, Any]], None] | None) -> None:
        """挂载/卸载 AI 事件旁路 ``fn(event_type, payload)``.

        约束: ``fn`` 必须非阻塞 (内部应只做集合判断 + threadsafe 入队);
        抛异常会被 ``_enqueue_event`` 隔离, 不影响 Web 广播主路径.
        传 ``None`` 卸载.
        """
        self._ai_event_tap = fn

    def register_handler(self, cmd_type: str, handler: CommandHandler) -> None:
        """注册命令处理器.同一类型重复注册会覆盖（并记警告）."""
        if cmd_type in self._handlers:
            logger.warning(f"IPC handler for {cmd_type!r} overwritten")
        self._handlers[cmd_type] = handler

    def verify_handler_whitelist_consistency(self) -> None:
        """启动期自检: 每个已注册 handler 的 cmd_type 必须 ∈ ``_VALID_CMD_TYPES``.

        ``_dispatch_and_reply`` 在查 handler 表 (``self._handlers.get``) **之前**, 先用
        ``_VALID_CMD_TYPES`` 白名单门控 (见本文件 ``if cmd_type and cmd_type not in
        _VALID_CMD_TYPES`` 分支): 白名单缺项 → 已注册 handler 被静默短路成
        ``"no handler for ..."``, 永远拿不到真正的 handler.

        白名单 (模块级 frozenset) 与 handler 注册 (运行期 ``register_handler``) 是
        **双源**, 历史已漂移过一次 —— ``CMD_TRADE_CHANNEL_SWITCH`` + 7 个 ``CMD_FOF_*``
        在 ``ipc_dispatcher.install_handlers`` 已注册 handler 却漏入白名单, 致 Web 交易
        通道切换与 FOF 看板 7 命令一律被拒 (audit/opus48 C5/P1, 已补齐). 但既有回归测试
        仅硬编码校验那 8 个常量, **根因 (静默双源漂移) 未消除**: 任何新增 handler 若漏入
        白名单仍会重蹈覆辙.

        本自检把"静默漂移"转成**启动期 fail-fast**, 根治 audit GLM-5.1 v2 的 BUG-D4.
        由 ``ipc_dispatcher.install_handlers`` 在注册完所有命令 handler 后调用 (该处是
        IPC 命令 handler 的权威注册单点; AI 工具/可视化等走独立注册表, 不进 self._handlers).

        Raises
        ------
        RuntimeError
            存在已注册但不在白名单内的 cmd_type 时抛出, 阻断引擎启动.
        """
        orphans = sorted(set(self._handlers) - _VALID_CMD_TYPES)
        if orphans:
            raise RuntimeError(
                "IPC 命令白名单漂移 (engine_server._VALID_CMD_TYPES): 以下 cmd_type "
                "已注册 handler 但不在白名单内, 会被 _dispatch_and_reply 白名单门控静默拒绝成 "
                "'no handler for ...'; 请把它们补进 _VALID_CMD_TYPES: "
                + ", ".join(repr(c) for c in orphans)
            )

    async def start(self) -> None:
        """启动两个 IPC 服务.必须在 asyncio 主循环内 await.

        Windows 上使用 TCP 回环端口替代 Unix Domain Socket（UDS 不可用）.
        Linux 上继续使用 UDS.
        """
        async with self._start_stop_lock:
            if self._started:
                return
            return await self._start_impl()

    async def _start_impl(self) -> None:
        self._loop = asyncio.get_running_loop()

        # 确保 IPC 共享密钥存在（Engine 侧自动生成，Web 侧自动读取）
        try:
            messages.ensure_ipc_secret()
            messages.ensure_ipc_launch_token()
        except Exception as e:
            _env_name = self._cfg.get_str("env.name", "").strip().lower()
            if _env_name in _PRODUCTION_ENV_NAMES:
                raise RuntimeError(f"[SEC-04] 生产环境 IPC 密钥自举失败，拒绝启动: {e}") from e
            logger.warning(
                f"[SEC-04] IPC 密钥自举失败 (ensure_ipc_secret/launch_token): {e}，"
                f"非生产环境允许跳过 IPC 认证 (MT_IPC_SECRET 未配置)"
            )

        if self._is_windows:
            # is_events 显式标记当前迭代是 events 还是 cmds:
            # 不能用 `handler is self._handle_event_client` 判别 —— 每次访问
            # `self._handle_event_client` 都生成一个**新的绑定方法对象**, `is`
            # 恒为 False, 会导致 events server 句柄被错误写进 _cmds_srv、
            # self._events_srv 永远停在 None(watchdog 自愈分支因此对 events 失效).
            for port, handler, is_events in (
                (self._events_port, self._handle_event_client, True),
                (self._cmds_port, self._handle_cmd_client, False),
            ):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                try:
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                    _apply_socket_buffer(sock)
                    sock.bind(("127.0.0.1", port))
                    sock.listen(128)
                except Exception:
                    sock.close()
                    raise
                srv = await asyncio.start_server(handler, sock=sock)
                if is_events:
                    self._events_srv = srv
                else:
                    self._cmds_srv = srv
            logger.info(
                f"Engine IPC 服务已启动 (TCP): events=127.0.0.1:{self._events_port} "
                f"cmds=127.0.0.1:{self._cmds_port}"
            )
        else:
            for path in (self._events_path, self._cmds_path):
                self._unlink_stale_socket(path)

            socket_dir = os.path.dirname(self._events_path)
            if socket_dir and sys.platform.startswith("linux"):
                try:
                    os.makedirs(socket_dir, exist_ok=True)
                    os.chmod(socket_dir, 0o700)
                except OSError:
                    logger.debug("socket 目录权限设置失败按默认继续: %r", socket_dir, exc_info=True)
                    pass

            events_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            # audit v10 P1-3: 用公共 helper 统一设置 buffer,避免漏改
            _apply_socket_buffer(events_sock)
            try:
                old_umask = os.umask(0o177)
                try:
                    events_sock.bind(self._events_path)
                finally:
                    os.umask(old_umask)
                self._events_srv = await asyncio.start_unix_server(
                    self._handle_event_client,
                    sock=events_sock,
                )
            except Exception:
                events_sock.close()
                raise

            cmds_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            # audit v10 P1-3: 用公共 helper 统一设置 buffer,避免漏改
            _apply_socket_buffer(cmds_sock)
            try:
                old_umask = os.umask(0o177)
                try:
                    cmds_sock.bind(self._cmds_path)
                finally:
                    os.umask(old_umask)
                self._cmds_srv = await asyncio.start_unix_server(
                    self._handle_cmd_client,
                    sock=cmds_sock,
                )
            except Exception:
                cmds_sock.close()
                raise

            logger.info(
                f"Engine IPC 服务已启动 (UDS): events={self._events_path} cmds={self._cmds_path}"
            )

        # 启动定时清理任务
        self._cleanup_task = self._loop.create_task(self._periodic_cleanup())

        # 启动静默期心跳广播
        self._heartbeat_task = self._loop.create_task(self._heartbeat_broadcast())

        # PL-6 (2026-09-28): 观测接线 —— loop lag 心跳 + 漏斗/每客户端队列
        # 深度与最老年龄 gauge（SPEC §5.2 必采信号的引擎侧数据源）
        self._obs_tick = asyncio.Event()
        self._obs_task = self._loop.create_task(self._observability_loop())

        # Windows IocpProactor 在 accept 阶段被对端 RST 时会抛
        # ``OSError(WinError 64, '指定的网络名不再可用')``, asyncio 内部把整个
        # ``asyncio.Server`` 标成不再 serving (``is_serving()=False``), 之后所有
        # 新连接全被拒. 引擎其它端口活, 但 events/cmds 端口死掉, web 端
        # 无法重连. 这里跑一个 watchdog 周期 self-heal: server 死了就同端口
        # 重新 start_server. Linux UDS 不复现, 仍跑 watchdog 但通常 no-op.
        self._ipc_listener_watchdog_task = self._loop.create_task(self._ipc_listener_watchdog())

        # Phase 4: 自动注册标的管理处理器
        self.register_handler("subscribe_instruments", self._handle_subscribe_instruments)
        self.register_handler("unsubscribe_instruments", self._handle_unsubscribe_instruments)

        self.register_handler(CMD_ACCOUNT_SWITCH, self._handle_account_switch)
        self.register_handler(CMD_ACCOUNT_LIST, self._handle_account_list)

        self._started = True

        # G-010: install_handlers 的启动自检跑在本方法注册的 4 个 handler 之前,
        # 存在「注册后不再自检」的时序窗口 —— 此处收口: 任何注册但漏入
        # _VALID_CMD_TYPES 白名单的 cmd_type 在启动期 fail-fast, 防止
        # 「handler 注册 / 白名单」双源静默漂移复发。
        self.verify_handler_whitelist_consistency()

        # ── Phase 2 S2.1: 启动 KafkaEventTap (若开关打开) ──
        # 失败任何环节都不阻断 engine_server.start; 只记 warning, tap=None,
        # 后续 _enqueue_event 自然 skip. 这保留了"流总线挂掉不影响 HFT"的红线.
        try:
            from my_trader_pkg.configs import kafka_config

            if kafka_config.enabled():
                from .kafka_tap import KafkaEventTap

                self._kafka_tap = KafkaEventTap()
                await self._kafka_tap.start()
                logger.info("KafkaEventTap 已挂载 (degraded=%s)", self._kafka_tap.is_degraded)
        except Exception as e:
            logger.warning("KafkaEventTap 启动失败 (engine 继续, 无 tap): %s", e)
            self._kafka_tap = None

        # 从 EventJournal 回放历史事件到 EventBuffer（Engine 重启后仍可增量重放）
        # 测试模式下重置全局 seq 计数器，避免跨测试累积导致回放旧 seq 与新事件不连续
        if self._is_test_mode:
            reset_event_seq_counter()
        try:
            _journal_frames = self._journal.replay()
            # F-3426-02: 初始化必须先于 `if _journal_frames:` 守卫 —— 空 journal
            # (首次启动/清空, replay() 契约返回 [])时下方 dedent 出守卫的
            # seq 推进/完成日志引用未绑定名, 会被 except 吞成假「回放失败」告警.
            _imported = 0
            _max_journal_seq = 0
            if _journal_frames:
                for _frame in _journal_frames:
                    try:
                        _msg = messages.frame_from_bytes(_frame)
                        if isinstance(_msg, dict):
                            _et = str(_msg.get("type", ""))
                            _s = _msg.get("seq")
                            _seq = int(_s) if isinstance(_s, int) else 0
                            self._event_buffer.append(_et, _frame, _seq)
                            _imported += 1
                            # audit v10 P0-1: 跟踪回放中的最大 seq,新事件计数器从 max+1 起
                            _max_journal_seq = max(_max_journal_seq, _seq)
                    except Exception:
                        self._event_buffer.append("__journal__", _frame, 0)
                        _imported += 1
            # audit v10 P0-1: 防止 Engine 重启后 _EVENT_SEQ_COUNTER 从 1 重新开始
            # 与 Journal 回放的旧 seq 冲突,导致重连客户端永久丢失重启后新事件
            if _max_journal_seq > 0:
                messages.advance_event_seq_counter(_max_journal_seq)
            logger.info(
                f"EventJournal 回放完成:{_imported}/{len(_journal_frames)} 条历史事件已注入 EventBuffer "
                f"(max_seq={_max_journal_seq},新事件 seq 起点 {_max_journal_seq + 1})"
            )
        except Exception as e:
            logger.warning(f"EventJournal 回放失败（不影响启动）: {e}")

    async def _periodic_cleanup(self) -> None:
        # 不要在这里重新构造 self._cleanup_event：__init__ 里已建好；
        # 若在 task 启动前 stop() 已 set() 旧事件，重建会丢掉这个信号，
        # 导致这一轮 cleanup 等满 60s 才通过 _started 标志感知到关停.
        while self._started:
            try:
                await asyncio.wait_for(self._cleanup_event.wait(), timeout=60.0)
                break
            except TimeoutError:
                logger.debug("定时清理等待超时按本轮继续: %r", self._cleanup_event, exc_info=True)
                pass
            started: bool = self._started
            if not started:
                break
            try:
                await self._prune_idem_cache()
                await self._journal.periodic_cleanup()
                await self._cleanup_stale_watches()
            except Exception as e:
                logger.warning(f"定时清理异常: {e}")

    async def _ipc_listener_watchdog(self) -> None:
        """监视 events/cmds Server 是否还在 serving, 死了就同端口重建.

        Windows IocpProactor 在 accept_coro 内部撞到对端 RST 时会抛
        ``OSError(WinError 64)``, asyncio 不重试, 整个 ``asyncio.Server``
        标记成不再 serving. 引擎其它通道还活, 但 9777/9778 永久拒新连接.

        逻辑:
        - 每 ``_ipc_watchdog_interval_sec`` 检查一次 (默认 5s).
        - ``srv.is_serving()`` 返回 False → 视为死, 调 ``_rebind_listener``
          关掉旧 server (best-effort) 后 ``asyncio.start_server`` 重建.
        - 失败下个周期再试, 不退避——前端正等着重连, 越快越好.
        - 仅 TCP (Windows) 路径有效; UDS 路径正常情况下不会触发, 但同样
          会跑这段以兜底.
        - 关停期 (``self._started == False``) 安静退出, 不重建.
        """
        interval = self._ipc_watchdog_interval_sec
        logger.info(f"IPC listener watchdog 已启动 (interval={interval}s)")
        while self._started:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                return
            started: bool = self._started
            if not started:
                break
            try:
                # events server
                if self._events_srv is not None and not self._events_srv.is_serving():
                    logger.error(
                        "IPC events server 不再 serving (疑似 Windows WinError 64), "
                        "尝试同端口 rebind"
                    )
                    await self._rebind_listener("events")
                # cmds server
                if self._cmds_srv is not None and not self._cmds_srv.is_serving():
                    logger.error("IPC cmds server 不再 serving, 尝试同端口 rebind")
                    await self._rebind_listener("cmds")
            except Exception as e:
                logger.warning(f"IPC listener watchdog 异常 (继续运行): {e}")

    async def _rebind_listener(self, which: str) -> None:
        """关掉旧 ``asyncio.Server`` 实例, 同端口/同路径重新 ``start_server``.

        ``which`` 取 ``"events"`` / ``"cmds"``. 失败抛异常由调用方记 warning.
        """
        if which == "events":
            old = self._events_srv
            handler = self._handle_event_client
            port = self._events_port
            path = self._events_path
        elif which == "cmds":
            old = self._cmds_srv
            handler = self._handle_cmd_client
            port = self._cmds_port
            path = self._cmds_path
        else:
            raise ValueError(f"未知 listener: {which!r}")

        # 关旧 server (best-effort, 不卡 wait_closed 因为客户端可能还在阻塞读)
        if old is not None:
            try:
                old.close()
            except Exception as e:
                logger.debug(f"close 旧 {which} server 异常: {e}")

        if self._is_windows:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                _apply_socket_buffer(sock)
                sock.bind(("127.0.0.1", port))
                sock.listen(128)
                new_srv = await asyncio.start_server(handler, sock=sock)
            except Exception:
                sock.close()
                raise
            logger.info(f"IPC {which} server 已重新绑定: 127.0.0.1:{port}")
        else:
            # UDS: 先 unlink stale, 重建 socket
            import socket as _socket

            self._unlink_stale_socket(path)
            sock = _socket.socket(_socket.AF_UNIX, _socket.SOCK_STREAM)
            try:
                # audit v10 P1-3: 首次启动时设置了 1MB buffer,rebind 也必须保持
                _apply_socket_buffer(sock)
                old_umask = os.umask(0o177)
                try:
                    sock.bind(path)
                finally:
                    os.umask(old_umask)
                new_srv = await asyncio.start_unix_server(handler, sock=sock)
            except Exception:
                sock.close()
                raise
            logger.info(f"IPC {which} server 已重新绑定 (UDS): {path}")

        if which == "events":
            self._events_srv = new_srv
        else:
            self._cmds_srv = new_srv

    async def _heartbeat_broadcast(self) -> None:
        """周期性向所有 event 客户端广播 EVT_HEARTBEAT 帧（无 seq，不入 buffer/journal）.

        作用：在非交易时段或长时间无业务事件下发时，向 Web 端提供存活信号，
        避免对端的 read_loop 因 HEARTBEAT_TIMEOUT 而误判 Engine 假死并触发重连.
        心跳帧不消耗 seq、不写 EventJournal、不影响增量重放逻辑.
        """
        interval = self._heartbeat_interval
        logger.info(f"心跳广播任务已启动 (interval={interval}s)")
        _tick = 0
        while self._started:
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                return
            started: bool = self._started
            if not started:
                return
            _tick += 1
            if not self._event_queues:
                continue
            # 整圈兜底：encode_frame / _enqueue_frame 之外的任何意外异常
            # (例如 create_message 走到 new_trace_id 时下游 tracing 模块抛错)
            # 都不能让心跳任务静默退出 —— 一旦退出, Web 端会在静默 15s 后
            # 触发 "Engine 假死" 重连噪声且不可恢复.
            try:
                try:
                    frame = messages.encode_frame(
                        messages.create_message(messages.EVT_HEARTBEAT, {})
                    )
                except (TypeError, ValueError) as e:
                    logger.debug(f"heartbeat 帧编码失败: {e}")
                    continue
                try:
                    self._enqueue_frame(frame)
                except Exception as e:
                    logger.warning(f"heartbeat 广播异常: {e}")
            except Exception as e:
                logger.warning(f"heartbeat 任务意外异常 (已吞掉, 继续下一轮): {e}")

    async def stop(self) -> None:
        """关闭 Engine IPC 服务，释放所有资源.

        关闭顺序要点：**先投递 sentinel 解除 handler 阻塞，再 wait_closed**.
        否则 ``asyncio.Server.wait_closed`` 会无限等待仍在 ``q.get()`` 上阻塞
        的事件广播 handler，导致死锁.
        """
        async with self._start_stop_lock:
            if not self._started:
                return
            self._started = False

        return await self._stop_impl()

    async def _stop_impl(self) -> None:

        if hasattr(self, "_cleanup_event") and self._cleanup_event is not None:
            self._cleanup_event.set()

        if hasattr(self, "_cleanup_task") and self._cleanup_task is not None:
            self._cleanup_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._cleanup_task

        # 三任务在 __init__ 已置 None 默认（L1004/L1094/L1102），无须 getattr 防御读
        _ht = self._heartbeat_task
        if _ht is not None:
            _ht.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _ht
            self._heartbeat_task = None

        _wt = self._ipc_listener_watchdog_task
        if _wt is not None:
            _wt.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _wt
            self._ipc_listener_watchdog_task = None

        _ot = self._obs_task
        if _ot is not None:
            _ot.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _ot
            self._obs_task = None

        # 1) 通知所有 event 客户端队列"下游已关闭"（sentinel）
        #    必须在 wait_closed 之前，否则 broadcast handler 卡在 q.get() 上不退.
        for q in list(self._event_queues):
            sentinel_delivered = False
            for _attempt in range(5):
                try:
                    q.put_nowait(b"")  # sentinel
                    sentinel_delivered = True
                    break
                except asyncio.QueueFull:
                    try:
                        q.get_nowait()
                    except asyncio.QueueEmpty:
                        logger.debug("队列清空失败按重试投递继续: q=%r", q, exc_info=True)
                        continue
            if not sentinel_delivered:
                try:
                    await asyncio.wait_for(q.put(b""), timeout=2.0)
                    sentinel_delivered = True
                except (TimeoutError, asyncio.QueueFull):
                    logger.debug("sentinel 限时投递失败按放弃继续: q=%r", q, exc_info=True)
                    pass
            if not sentinel_delivered:
                logger.warning(
                    "sentinel 投递失败（队列可能处于极端竞争状态），该 handler 可能无法及时退出"
                )
        self._event_queues.clear()

        # 2) 关闭监听 socket（不影响已有连接）
        for srv in (self._events_srv, self._cmds_srv):
            if srv is not None:
                srv.close()

        # 3) 等各自 handler 任务收敛；已拿到 sentinel，理论上立即返回
        for srv in (self._events_srv, self._cmds_srv):
            if srv is not None:
                try:
                    await asyncio.wait_for(srv.wait_closed(), timeout=3.0)
                except TimeoutError:
                    logger.warning("server wait_closed timeout，强制继续 shutdown")
                except Exception as e:  # pragma: no cover
                    logger.debug(f"server wait_closed: {e}")

        if not self._is_windows:
            for path in (self._events_path, self._cmds_path):
                try:
                    Path(path).unlink()
                except FileNotFoundError:
                    logger.debug("IPC socket 文件已不存在按忽略继续: path=%r", path, exc_info=True)
                    pass
                except OSError as e:
                    logger.debug(f"unlink {path}: {e}")

        logger.info("Engine IPC 服务已停止")

        # ── Phase 2 S2.1: 优雅关闭 KafkaEventTap ──
        # flush 限时 5s; 超时不阻塞 engine shutdown.
        if self._kafka_tap is not None:
            try:
                await self._kafka_tap.stop(flush_timeout_s=5.0)
            except Exception as e:
                logger.warning("KafkaEventTap stop 异常: %s", e)
            self._kafka_tap = None

        try:
            self._journal.close()
        except Exception as e:
            logger.debug(f"EventJournal close: {e}")

    def publish_event(
        self,
        event_type: str,
        payload: dict[str, Any],
        *,
        instrument_id: str = "",
    ) -> None:
        """向所有连接的 Web 客户端推送事件（**非阻塞**）.

        可以从任意线程/协程调用.如果队列已满，会丢弃最早一条事件而非阻塞
        调用方 —— 这是交易热路径安全的必要设计.

        JSON 编码（:func:`messages.encode_frame`）被推迟到事件循环线程执行，
        确保 MessageBus 回调路径不被同步 I/O 阻塞.

        即使当前无连接客户端，事件仍会写入 EventBuffer，
        确保后续 Web 重连时能增量重放.

        **Phase 4 过滤层**：
        - Level2 原始数据（quote_tick / trade_tick / order_queue）：**绝不出机房**，
          任何时候都不进入 IPC 通道
        - 聚合快照（quote_snapshot / kline_1m）：仅推送给前端关注的标的

        Parameters
        ----------
        event_type : str
            事件类型常量，如 :data:`messages.EVT_ORDER_UPDATE`
        payload : dict
            业务数据，必须可 JSON 序列化
        instrument_id : str
            关联的标的代码（用于按需过滤）.空字符串表示全局事件（不过滤）.
        """
        # Phase 4: Level2 原始数据绝不出机房（监管红线——审计日志 + 指标监控）
        if event_type in _L2_RESTRICTED_EVENT_TYPES:
            logger.debug(
                "L2 原始数据已按监管合规丢弃: event_type=%s instrument_id=%s",
                event_type,
                instrument_id,
            )
            from my_trader_pkg.adapters.common.metric_helper import inc_ipc_l2_restricted_discarded

            inc_ipc_l2_restricted_discarded(event_type)
            return

        # Phase 4: 聚合行情仅推送给前端关注的标的.
        # ``instrument_id`` kwarg 是显式入口, 但 ``EventBridge.publish_quote
        # → publish_event(EVT_QUOTE_UPDATE, quote)`` 历史上不传 kwarg, 把
        # instrument_id 塞在 payload 里. 这里做兜底解析, 避免因入参姿势漏
        # 掉 watch-list 过滤导致 IPC 通道被全推灌爆.
        if event_type in _QUOTE_FILTERED_EVENT_TYPES:
            inst = instrument_id
            if not inst and isinstance(payload, dict):
                _candidate = payload.get("instrument_id")
                if isinstance(_candidate, str) and _candidate:
                    inst = _candidate
            if inst and inst not in self._watched_instruments:
                logger.debug(
                    "聚合行情因前端未关注而丢弃: event_type=%s instrument_id=%s",
                    event_type,
                    inst,
                )
                from my_trader_pkg.adapters.common.metric_helper import (
                    inc_ipc_quote_filtered_discarded,
                )

                inc_ipc_quote_filtered_discarded(event_type)
                return

        if not self._started:
            return

        # 跨线程安全：将 JSON 编码推迟到事件循环线程，调用线程仅做
        # deque append（线程安全）+ 至多一个 drain 闭包调度，不阻塞 MessageBus。
        # 即使无连接客户端，仍编码并写入 EventBuffer 供后续重连重放.
        # PL-2 (2026-09-28): 旧形态每事件一个 call_soon_threadsafe 闭包 ——
        # loop 被拖慢（DB 忙 / 回测争用 / 慢消费）时 ready queue 闭包数无界
        # 增长，急停命令与行情切片共享同一 loop、排队深度被放大。
        if self._loop is not None and self._loop.is_running():
            self._pending_events.append((event_type, payload, time.monotonic()))
            self._shed_event_overflow()
            if not self._event_drain_scheduled:
                self._event_drain_scheduled = True
                try:
                    self._loop.call_soon_threadsafe(self._drain_pending_events)
                except RuntimeError:
                    self._event_drain_scheduled = False
                    self._pending_events.clear()
                    logger.warning(
                        f"Engine event loop 已关闭，事件 {event_type} 推送失败（Engine 可能正在停机）"
                    )
            from my_trader_pkg.adapters.common.metric_helper import (
                inc_ipc_events_published,
                set_ipc_event_clients,
            )

            inc_ipc_events_published(event_type)
            set_ipc_event_clients(len(self._event_queues))
        else:
            logger.warning(f"Engine event loop 未运行，事件 {event_type} 被丢弃")

    def _shed_event_overflow(self) -> None:
        """入站积压软上限泄压：只从最旧端丢 quote 族（计数），非 quote 权威事件永不丢。

        只看队头：队头是非 quote 事件即停止（保持权威事件有序到达；此时内存
        超限只能继续增长 —— 与旧形态行为一致，不引入新的丢弃面）。仅在超过
        软上限（_EVENT_PENDING_SOFT_MAX）时执行，正常负载零成本。
        """
        if len(self._pending_events) <= _EVENT_PENDING_SOFT_MAX:
            return
        dropped = 0
        while len(self._pending_events) > _EVENT_PENDING_SOFT_MAX:
            if self._pending_events[0][0] not in _EVENT_DROPPABLE_OVERLOAD:
                break
            self._pending_events.popleft()
            dropped += 1
        if dropped:
            from my_trader_pkg.adapters.common.metric_helper import inc_ipc_event_drop

            inc_ipc_event_drop("inbound_overload_shed")
            logger.warning(
                "IPC 事件入站积压超软上限，丢弃最旧 quote 族事件 %d 条 (pending=%d, 软上限=%d)",
                dropped,
                len(self._pending_events),
                _EVENT_PENDING_SOFT_MAX,
            )

    def _drain_pending_events(self) -> None:
        """在事件循环线程分片处理入站事件（至多 _EVENT_DRAIN_SLICE 条后重排自身）。

        门闩在 drain **开始**时清零：处理期间新到达的事件若看到门闩为 False
        会自行再调度一个 drain（最坏出现两个 drain 空转，无正确性影响），
        不存在「事件滞留无人调度」的窗口 —— 与 xtdata `_pending_scheduled`
        单闭包排水同一形态。
        """
        self._event_drain_scheduled = False
        processed = 0
        while self._pending_events and processed < _EVENT_DRAIN_SLICE:
            event_type, payload, _enq_mono = self._pending_events.popleft()
            try:
                self._enqueue_event(event_type, payload)
            except Exception:
                logger.exception("IPC 事件入站处理异常 (event_type=%s)", event_type)
            processed += 1
        if self._pending_events:
            self._event_drain_scheduled = True
            try:
                assert self._loop is not None
                self._loop.call_soon_threadsafe(self._drain_pending_events)
            except (RuntimeError, AssertionError):
                self._event_drain_scheduled = False
                self._pending_events.clear()
                logger.warning("Engine event loop 已关闭，丢弃未排干的入站事件")

    # ------------------------------------------------------------------
    # 内部：事件服务端
    # ------------------------------------------------------------------
    def _enqueue_event(self, event_type: str, payload: dict[str, Any]) -> None:
        """在事件循环线程内编码并广播事件帧.

        从 :meth:`publish_event` 通过 ``call_soon_threadsafe`` 调度，
        将 JSON 编码从调用线程（MessageBus / C++ 回调）推迟到事件循环线程，
        消除同步 IPC 对 MessageBus 的阻塞.

        同时附加全局单调递增序列号（seq）并写入环形缓冲区，
        供 Web 重连时增量重放.
        """
        seq = messages.new_event_seq()
        try:
            frame = messages.encode_frame(messages.create_message(event_type, payload, seq=seq))
        except (TypeError, ValueError) as e:
            logger.warning(f"event {event_type} 编码失败: {e}")
            return
        self._event_buffer.append(event_type, frame, seq)
        self._journal.append(frame)

        # ── Phase 2 S2.1: KafkaEventTap 抄送 (非阻塞, 默认关) ──
        # tap() 内部只做 Queue.put_nowait + 几个 dict 查询 (~微秒级),
        # 实际 aiokafka I/O 在独立的 _drain_loop task 上, 不阻塞 event loop.
        if self._kafka_tap is not None:
            try:
                self._kafka_tap.tap(frame, event_type, seq, payload=payload)
            except Exception as e:
                # 防御:tap 内部已有完善的失败处理 (DLQ 兜底), 这里再兜一道
                logger.debug("KafkaEventTap.tap raised (rare): %s", e)

        # ── AI 事件旁路 (subscribe_event): 抄送给 AIIPCServer 订阅方 ──
        if self._ai_event_tap is not None:
            try:
                self._ai_event_tap(event_type, payload)
            except Exception as e:
                logger.debug("AI event tap raised (rare): %s", e)

        from my_trader_pkg.adapters.common.metric_helper import (
            set_ipc_event_journal_segments,
            set_ipc_event_journal_size_bytes,
        )

        # D-4: 读写线程维护的缓存计数 —— 消灭原每事件 os.listdir
        _seg_count, _size_bytes = self._journal.stats()
        set_ipc_event_journal_segments(_seg_count)
        set_ipc_event_journal_size_bytes(_size_bytes)

        self._enqueue_frame(frame, event_type, seq)

    def _update_observability_gauges(self, loop_lag_ms: float) -> dict[str, float]:
        """PL-6 (2026-09-28): 队列/漏斗快照 gauge（同步、可单测直调）。

        输出同时返回 dict（测试与诊断用）；写入走 metric_helper（fail-soft）。
        """
        from my_trader_pkg.adapters.common.metric_helper import (
            set_engine_loop_lag_ms,
            set_ipc_event_client_queue_frames,
            set_ipc_event_client_queue_oldest_age_ms,
            set_ipc_event_funnel_oldest_age_ms,
            set_ipc_event_funnel_pending,
        )

        now = time.monotonic()
        pending = len(self._pending_events)
        oldest_funnel = self._pending_events[0][2] if pending else None
        funnel_age_ms = (now - oldest_funnel) * 1000.0 if oldest_funnel else 0.0

        frames = 0
        oldest_q_mono: float | None = None
        for q in list(self._event_queues):
            frames += q.qsize()
            _st = self._queue_seq_state.get(id(q))
            _ts = (_st or {}).get("oldest_enqueued_mono")
            if _ts is not None and (oldest_q_mono is None or _ts < oldest_q_mono):
                oldest_q_mono = _ts
        queue_age_ms = (now - oldest_q_mono) * 1000.0 if oldest_q_mono else 0.0

        set_engine_loop_lag_ms(loop_lag_ms)
        set_ipc_event_funnel_pending(pending)
        set_ipc_event_funnel_oldest_age_ms(funnel_age_ms)
        set_ipc_event_client_queue_frames(frames)
        set_ipc_event_client_queue_oldest_age_ms(queue_age_ms)
        return {
            "loop_lag_ms": loop_lag_ms,
            "funnel_pending": float(pending),
            "funnel_oldest_age_ms": funnel_age_ms,
            "client_queue_frames": float(frames),
            "client_queue_oldest_age_ms": queue_age_ms,
        }

    async def _observability_loop(self) -> None:
        """PL-6: 1Hz 心跳 —— sleep 超时量即事件循环滞后（loop lag）。

        loop lag 是「同 loop」才可测的信号（SPEC §5.2）：观测任务与行情转换/
        回调处理/急停 dispatch 共享同一事件循环，sleep(1s) 的实际超时量就是
        该循环被同步段/IO 阻塞的总和。超观测告警线（500ms，非 SLO）打 warning。
        """
        try:
            while True:
                t0 = time.monotonic()
                await asyncio.sleep(self._obs_interval)
                lag_ms = max(0.0, (time.monotonic() - t0 - self._obs_interval) * 1000.0)
                try:
                    self._update_observability_gauges(lag_ms)
                except Exception:
                    logger.debug("观测 gauge 快照失败（non-fatal）", exc_info=True)
                if lag_ms > self._loop_lag_warn_ms:
                    logger.warning(
                        "事件循环滞后 %.0fms > 观测线 %.0fms", lag_ms, self._loop_lag_warn_ms
                    )
                if self._obs_tick is not None:
                    self._obs_tick.set()
                    self._obs_tick = asyncio.Event()
        except asyncio.CancelledError:
            raise

    def _enqueue_frame(self, frame: bytes, event_type: str = "", seq: int = 0) -> None:
        for q in list(self._event_queues):
            try:
                # PL-6: 空→非空转移时记录最老帧入队时刻（消费者排空时清除），
                # 供观测任务计算每客户端队列最老帧年龄。
                _was_empty = q.empty()
                q.put_nowait(frame)
                _entry = self._queue_seq_state.get(id(q))
                # G6 审计 C-4（2026-10-01）：最老帧时刻的记录**不得**挂在 ``seq > 0``
                # 门内 —— 心跳帧（seq 恒 0）常是排空后第一帧，漏记会让「排空→心跳
                # 占位→突堵」时序下年龄 gauge 恒 0（0=全空哨兵），恰漏掉突堵证据形态。
                # ``last_enqueued`` 的 seq 追踪仍在门内（心跳无 seq 语义，不污染重传闸门）。
                if _entry is not None and _was_empty:
                    _entry["oldest_enqueued_mono"] = time.monotonic()
                if seq > 0 and _entry is not None:
                    _entry["last_enqueued"][event_type] = max(
                        _entry["last_enqueued"].get(event_type, 0), seq
                    )
            except asyncio.QueueFull:
                from my_trader_pkg.adapters.common.metric_helper import (
                    inc_ipc_command_handled,
                    inc_ipc_event_drop,
                )

                inc_ipc_command_handled("event_drop", "queue_full")
                topic = event_type if event_type else "unknown"
                inc_ipc_event_drop(topic)
                # 勿在丢帧时把 last_enqueued 回退为 0: 它仅作重传闸门, 丢的帧仍在
                # EventBuffer, 保持高位才能让下次 ACK 触发重传补回; 重置为 0 会在最需要
                # 重传时关掉重传(regression)。(GLM5 审计曾提此"修复", 复核为误判)
                # D-06 FIX: 先检查队列是否仍满再丢弃队头，避免竞态导致意外丢帧
                if q.full():
                    with contextlib.suppress(asyncio.QueueEmpty):
                        q.get_nowait()
                try:
                    q.put_nowait(frame)
                    if seq > 0:
                        _entry = self._queue_seq_state.get(id(q))
                        if _entry is not None:
                            _entry["last_enqueued"][event_type] = max(
                                _entry["last_enqueued"].get(event_type, 0), seq
                            )
                except asyncio.QueueFull:
                    from my_trader_pkg.adapters.common.metric_helper import inc_ipc_event_drop

                    inc_ipc_event_drop(event_type if event_type else "unknown")
                    logger.info(f"事件帧丢弃：队列满 (event_type={event_type or 'unknown'})")

    async def _handshake(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        peer: str,
    ) -> tuple[bool, dict[str, int]]:
        """IPC 版本握手 + HMAC 认证：发送 hello(challenge) → 等待 hello_ack(hmac_response) → 校验.

        Returns
        -------
        (success, last_seqs)
            success 为 True 表示握手通过；last_seqs 是客户端上报的各事件类型
            最后收到的序列号，Engine 用于增量重放判定.
        """
        challenge = messages.generate_challenge()
        try:
            hello = messages.create_hello({"challenge": challenge})
            writer.write(messages.encode_frame(hello))
            await asyncio.wait_for(writer.drain(), timeout=self._handshake_timeout)
        except Exception as e:
            logger.warning(f"握手失败：发送 hello 时错误 {peer}: {e}")
            return False, {}

        try:
            ack = await asyncio.wait_for(
                messages.read_frame(reader),
                timeout=self._handshake_timeout,
            )
        except TimeoutError:
            logger.warning(f"握手失败：等待 hello_ack 超时 {peer}")
            try:
                err = messages.create_message(
                    messages.EVT_HELLO_ACK,
                    {"success": False, "error": "handshake timeout: no hello_ack received"},
                )
                await messages.write_frame(writer, err)
            except Exception:
                logger.warning("握手超时后发送错误帧失败 (对端可能已断开)", exc_info=True)
            return False, {}
        except (ValueError, asyncio.IncompleteReadError, ConnectionError, OSError) as e:
            logger.warning(f"握手失败：读取 hello_ack 错误 {peer}: {e}")
            return False, {}

        if ack is None:
            logger.warning(f"握手失败：对端 EOF (无 hello_ack) {peer}")
            return False, {}

        ack_type = str(ack.get("type", ""))
        if ack_type != messages.EVT_HELLO_ACK:
            logger.warning(f"握手失败：期望 hello_ack，收到 {ack_type} {peer}")
            try:
                err = messages.create_message(
                    messages.EVT_HELLO_ACK,
                    {
                        "success": False,
                        "error": f"handshake protocol error: expected hello_ack, got {ack_type}",
                    },
                )
                await messages.write_frame(writer, err)
            except Exception:
                logger.warning("协议不匹配后发送错误帧失败", exc_info=True)
            return False, {}

        ack_payload = ack.get("payload") or {}
        if not isinstance(ack_payload, dict):
            ack_payload = {}

        peer_version = ack_payload.get("protocol_version", 0)
        if not isinstance(peer_version, int):
            peer_version = 0
        ok, detail = messages.check_protocol_version(peer_version)
        if not ok:
            logger.warning(f"握手失败：{detail} {peer}")
            try:
                err = messages.create_message(
                    messages.EVT_HELLO_ACK,
                    {"success": False, "error": detail},
                )
                await messages.write_frame(writer, err)
            except Exception:
                logger.warning("协议版本不匹配后发送错误帧失败", exc_info=True)
            return False, {}

        ipc_secret = messages.get_ipc_secret()
        last_seqs: dict[str, int] = {}
        _raw_last_seqs = ack_payload.get("last_seqs")
        if isinstance(_raw_last_seqs, dict):
            for k, v in _raw_last_seqs.items():
                if isinstance(k, str) and isinstance(v, int) and v >= 0:
                    last_seqs[k] = v

        if ipc_secret:
            hmac_response = ack_payload.get("hmac_response", "")
            if not isinstance(hmac_response, str) or not hmac_response:
                logger.warning(f"握手失败：缺少 hmac_response {peer}")
                try:
                    err = messages.create_message(
                        messages.EVT_HELLO_ACK,
                        {
                            "success": False,
                            "error": "authentication required: missing hmac_response",
                        },
                    )
                    await messages.write_frame(writer, err)
                except Exception:
                    logger.warning("HMAC 缺失响应后发送错误帧失败", exc_info=True)
                return False, {}
            expected = messages.compute_ipc_hmac(ipc_secret, challenge)
            if not hmac.compare_digest(hmac_response, expected):
                logger.warning(f"握手失败：HMAC 认证不匹配 {peer}")
                try:
                    err = messages.create_message(
                        messages.EVT_HELLO_ACK,
                        {
                            "success": False,
                            "error": "authentication failed: hmac_response mismatch",
                        },
                    )
                    await messages.write_frame(writer, err)
                except Exception:
                    logger.debug("HMAC 认证失败后发送错误帧失败", exc_info=True)
                return False, {}
            logger.info(f"握手成功（HMAC 认证通过）：{detail} {peer}")
        else:
            # SEC-04 fix + GLM5.2 审计 BUG-003b 加固:无密钥时判定是否要求 HMAC。
            # 生产环境(env.name 命中白名单)恒要求密钥,不可被 MT_IPC_REQUIRE_HMAC=0
            # 降级为无认证(fail-open);env 变量只能收紧。详见 _require_hmac_when_no_secret。
            is_production = _require_hmac_when_no_secret(self._cfg.get_str("env.name", ""))
            if is_production:
                logger.error(
                    f"握手失败：生产环境必须配置 IPC 密钥 (MT_IPC_SECRET 或 .ipc_secret) {peer}"
                )
                try:
                    err = messages.create_message(
                        messages.EVT_HELLO_ACK,
                        {
                            "success": False,
                            "error": "production requires IPC secret (MT_IPC_SECRET)",
                        },
                    )
                    await messages.write_frame(writer, err)
                except Exception:
                    logger.warning("生产环境密钥缺失后发送错误帧失败", exc_info=True)
                return False, {}
            logger.warning(f"IPC 握手未配置密钥，跳过 HMAC 认证（非生产环境可接受）{peer}")
            logger.info(f"握手成功（无密钥）：{detail} {peer}")

        return True, last_seqs

    async def _handle_event_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """事件广播：每个客户端一个出站协程，从自己的 queue 拿帧写出.

        同时从 reader 读取 Web 端发来的 ``events_ack`` 确认帧，
        追踪每个客户端的事件 delivery 状态.

        IPC v4.1 可靠性加固：收到 ACK 后对比 EventBuffer 中的序列号，
        若发现客户端已确认的 seq 落后于 EventBuffer 中已 enqueue 的 seq，
        则将缺失事件帧加入出站队列重传.
        """
        # 鲁棒性加固 #3：禁 Nagle.Web 推流大多是 burst（10Hz quote tick）+
        # 间歇心跳，UDS 上 setsockopt 自动 no-op.
        _enable_tcp_nodelay(writer)
        q: asyncio.Queue[bytes] = asyncio.Queue(maxsize=_PER_CLIENT_QUEUE)
        # D-14 FIX: 延迟将队列加入 _event_queues，握手成功后再加入，
        # 避免握手失败期间 publish_event 向未完成握手的客户端写入帧
        peer = _writer_peer(writer)
        logger.info(f"Web 事件客户端已接入: {peer}")

        # 跟踪本客户端已成功写出（drain）的最高 seq
        _sent_seqs: dict[str, int] = {}

        if not _check_peer_cred(writer):
            logger.warning(f"事件客户端身份验证失败，关闭连接: {peer}")
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            return

        handshake_ok, last_seqs = await self._handshake(reader, writer, peer)
        if not handshake_ok:
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            return

        # D-14 FIX: 握手成功后才将队列加入广播列表
        self._event_queues.add(q)
        self._queue_seq_state[id(q)] = {
            "last_enqueued": {},
            "peer": peer,
        }

        self._client_ack_state[peer] = {
            "last_acked": dict(last_seqs),
            "last_ack_ts": clock.monotonic_sec(),
        }

        # 握手成功后，从环形缓冲区增量重放 Web 错过的丢失事件。
        # 覆盖型快照折叠：quote_update/quote_snapshot 是同标的完全覆盖型快照，
        # 历史帧被更新帧覆盖后毫无重放价值，却是 fresh 客户端重放风暴的主体
        # （2.5h 长稳实测：Web 进程重启后 fresh 连接被全量灌 50000 条陈旧行情，
        # engine_r1.log 14:46:03）。折叠到「每标的最新一帧」后，客户端仍拿到
        # 最新行情，状态类事件（订单/告警/K线）一条不丢——kline_1m 每根 bar
        # 时间戳不同、各有独立价值，不参与折叠。
        missed = _collapse_snapshot_frames(self._event_buffer.events_since(last_seqs))
        if missed:
            logger.info(
                f"增量重放 {len(missed)} 条事件给 {peer}"
                f"（last_seqs 含 {len(last_seqs)} 种事件类型）"
            )
            replay_msg = messages.create_message(messages.EVT_REPLAY, {"count": len(missed)})
            try:
                writer.write(messages.encode_frame(replay_msg))
                for _evt_type, frame in missed:
                    writer.write(frame)
                done_msg = messages.create_message(messages.EVT_REPLAY_DONE, {})
                writer.write(messages.encode_frame(done_msg))
                await asyncio.wait_for(writer.drain(), timeout=self._event_drain_timeout)
            except (ConnectionError, BrokenPipeError, OSError, TimeoutError) as e:
                logger.warning(f"增量重放写入失败 {peer}: {e}")
                self._event_queues.discard(q)
                self._queue_seq_state.pop(id(q), None)
                self._client_ack_state.pop(peer, None)
                with _suppress_errors():
                    writer.close()
                    await writer.wait_closed()
                return

        # 启动期心跳：握手成功后立即下发一帧 EVT_HEARTBEAT.
        # 周期心跳任务 _heartbeat_broadcast 在 Engine 主协程做长 sync 初始化
        # (TradingNode / data feed bootstrap) 时可能被 event loop 调度饿死,
        # 导致 Web 端在握手后的首个 15s 窗口内拿不到任何帧而误判 "Engine 假死"
        # 并触发重连噪声.主动送一帧立即把 Web 端的 last_heartbeat 推后,
        # 保证至少第一个心跳超时窗口内有数据.heartbeat 帧不消耗 seq,
        # 不进 EventBuffer/EventJournal,不会污染 ack/replay 逻辑.
        try:
            writer.write(messages.encode_frame(messages.create_message(messages.EVT_HEARTBEAT, {})))
            await asyncio.wait_for(writer.drain(), timeout=self._event_drain_timeout)
        except (ConnectionError, BrokenPipeError, OSError, TimeoutError) as e:
            logger.warning(f"握手后初始心跳写入失败 {peer}: {e}")
            self._event_queues.discard(q)
            self._queue_seq_state.pop(id(q), None)
            self._client_ack_state.pop(peer, None)
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            return

        # 读取 Web 端发来的 control 消息（events_ack）
        # IPC v4.1: 收到 ACK 后触发缺失事件重传
        async def _retransmit_if_missed(last_acked: dict[str, int]) -> None:
            _q_entry = self._queue_seq_state.get(id(q))
            if _q_entry is None:
                return
            _last_enqueued = _q_entry.get("last_enqueued", {})
            for _et, _acked_seq in last_acked.items():
                _enqueued_seq = _last_enqueued.get(_et, 0)
                if _enqueued_seq <= _acked_seq:
                    continue
                # audit v10 P1-2: 改用 per-type 索引,O(Mi) 而非 O(N) 全扫
                _missed_frames = self._event_buffer.events_since_for(_et, _acked_seq)
                for _frame in _missed_frames:
                    try:
                        q.put_nowait(_frame)
                    except asyncio.QueueFull:
                        logger.debug(f"重传帧入队失败（队列满）: {_et} seq>{_acked_seq}")
                        break

        async def _read_control() -> None:
            _last_seen: dict[str, int] = {}
            try:
                while True:
                    msg = await asyncio.wait_for(
                        messages.read_frame(reader),
                        timeout=self._ack_timeout,
                    )
                    if msg is None:
                        break
                    msg_type = str(msg.get("type", ""))
                    if msg_type == messages.EVT_EVENTS_ACK:
                        _ack_payload = msg.get("payload") or {}
                        if isinstance(_ack_payload, dict):
                            _acked = _ack_payload.get("last_seqs")
                            if isinstance(_acked, dict):
                                _safe_acked: dict[str, int] = {}
                                for k, v in _acked.items():
                                    if isinstance(k, str) and isinstance(v, int) and v >= 0:
                                        _safe_acked[k] = v
                                _state = self._client_ack_state.get(peer)
                                if _state is not None:
                                    _state["last_acked"] = dict(_safe_acked)
                                    _state["last_ack_ts"] = clock.monotonic_sec()
                                    from my_trader_pkg.adapters.common.metric_helper import (
                                        set_ipc_event_ack_lag,
                                    )

                                    # 滞后 = 已入队 - 已确认（未确认事件数），
                                    # 之前误填原始 acked seq，gauge 语义失真。
                                    _q_entry = self._queue_seq_state.get(id(q))
                                    _last_enqueued = (_q_entry or {}).get("last_enqueued", {})
                                    for _et, _seq in _safe_acked.items():
                                        _lag = _last_enqueued.get(_et, 0) - _seq
                                        set_ipc_event_ack_lag(max(0, _lag), _et)

                                if _safe_acked != _last_seen:
                                    _last_seen = dict(_safe_acked)
                                    await _retransmit_if_missed(_safe_acked)
            except TimeoutError:
                logger.warning(
                    f"事件客户端 {peer} ACK 超时（{self._ack_timeout:.0f}s），"
                    f"可能 Web 端假死，主动断开"
                )
            except (ValueError, asyncio.IncompleteReadError, ConnectionError, OSError) as e:
                logger.debug(f"事件客户端 control 读异常 {peer}: {e}")
            except asyncio.CancelledError:
                logger.debug("事件客户端 control 读被取消按退出继续: peer=%r", peer, exc_info=True)
                pass
            except Exception as e:
                logger.warning(f"事件客户端 control 读未知异常 {peer}: {e}")
            finally:
                try:
                    q.put_nowait(b"")
                except asyncio.QueueFull:
                    logger.debug("哨兵帧入队失败：队列满")

        ctrl_task = asyncio.create_task(_read_control())
        try:
            while True:
                frame = await q.get()
                if frame == b"":  # sentinel
                    break
                try:
                    writer.write(frame)
                    # drain 必须有超时：对端假死（不读 socket）时内核缓冲填满，
                    # 无超时的 drain 会永久阻塞，handler 协程/队列随之泄漏；
                    # 超时即判定对端假死，break 走 finally 关闭连接。
                    await asyncio.wait_for(writer.drain(), timeout=self._event_drain_timeout)
                    _q_entry = self._queue_seq_state.get(id(q))
                    if _q_entry is not None:
                        for _et, _seq in _q_entry.get("last_enqueued", {}).items():
                            _sent_seqs[_et] = max(_sent_seqs.get(_et, 0), _seq)
                        # PL-6: 帧写完且队列已排空 → 清除最老帧年龄基准
                        if q.empty():
                            _q_entry["oldest_enqueued_mono"] = None
                except (ConnectionError, BrokenPipeError) as e:
                    logger.info(f"事件客户端断开: {peer} ({e})")
                    break
                except TimeoutError:
                    logger.warning(
                        f"事件客户端 {peer} 写出超时（drain > "
                        f"{self._event_drain_timeout:.0f}s），判定对端假死，主动断开"
                    )
                    break
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.warning(f"事件客户端异常: {peer} {e}")
        finally:
            ctrl_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ctrl_task
            self._event_queues.discard(q)
            self._queue_seq_state.pop(id(q), None)
            self._client_ack_state.pop(peer, None)
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()

    # ------------------------------------------------------------------
    # 内部：命令服务端
    # ------------------------------------------------------------------
    async def _handle_cmd_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """命令通道：循环读帧 → 分发 → 回 ack.

        网络异常（ConnectionReset/OSError）与协议异常（IncompleteRead/ValueError）
        都被吸收掉；这些都是"客户端异常断开"的信号，应关闭该连接并继续服务.
        """
        # 鲁棒性加固 #3：命令路径间歇请求最易触发 Nagle 尖峰，必须关闭.
        _enable_tcp_nodelay(writer)
        peer = _writer_peer(writer)
        logger.info(f"Web 命令客户端已接入: {peer}")

        if not _check_peer_cred(writer):
            logger.warning(f"命令客户端身份验证失败，关闭连接: {peer}")
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            return

        handshake_ok, _ = await self._handshake(reader, writer, peer)
        if not handshake_ok:
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            logger.warning(f"命令客户端握手失败，已关闭: {peer}")
            return

        try:
            _CMD_READ_IDLE_TIMEOUT = 300.0  # 5 分钟无帧则断开闲置连接
            while True:
                try:
                    msg = await asyncio.wait_for(
                        messages.read_frame(reader),
                        timeout=_CMD_READ_IDLE_TIMEOUT,
                    )
                except TimeoutError:
                    logger.warning(
                        "命令客户端闲置超时 (%.0fs)，断开: %s", _CMD_READ_IDLE_TIMEOUT, peer
                    )
                    break
                except (
                    asyncio.IncompleteReadError,
                    ValueError,
                    ConnectionError,
                    OSError,
                ) as e:
                    logger.info(f"命令客户端断开: {peer} {type(e).__name__}({e})")
                    break
                if msg is None:
                    break

                # 用 monotonic 计时，避免 NTP 调时绕过/冻结滑动窗口：
                # - wall clock 倒退：刚追加的 timestamp 比新 now 还大 → 全部被过滤掉 → 限速失效
                # - wall clock 前跳：窗口内所有 timestamp 被视为过期 → 同样被绕过
                now = clock.monotonic_sec()
                # SECURITY FIX: 急停命令豁免全局限流闸门（与 _dispatch_and_reply 已有的信号量 /
                # 幂等 / 超时三处急停豁免对齐，保持"急停享最高优先级"语义）。否则命令洪泛
                # (>= cmd_rate_limit / window) 下,Web 手动急停 web_client.send_emergency 经
                # IPC 帧到这里会被一视同仁限流拒绝(回 "command rate limit exceeded" + continue,
                # 永不进 dispatch)——风险域最严重的安全缺陷。急停直接跳过这道闸门、且不占用
                # 限流窗口配额(与信号量用 nullcontext 不占槽位的语义一致)。
                cmd_type = str(msg.get("type", ""))
                # CRITICAL FIX 1: _cmd_rate_lock 必须用 `async with`（asyncio.Lock 不支持同步 with）.
                # CRITICAL FIX 2: 旧代码把限速 ack 的 try/continue 放在了和 if 同级缩进，
                # 导致**每条命令**都被回写 "rate limit exceeded" 并被 continue 跳过 dispatch.
                # 这里恢复正确语义：只有真正超限时才回 ack 并 continue；正常路径累计时间戳后 dispatch.
                rate_limited = False
                if cmd_type != CMD_EMERGENCY_STOP:
                    async with self._cmd_rate_lock:
                        self._global_cmd_timestamps = [
                            t
                            for t in self._global_cmd_timestamps
                            if now - t < self._cmd_rate_window
                        ]
                        if len(self._global_cmd_timestamps) >= self._cmd_rate_limit:
                            rate_limited = True
                        else:
                            self._global_cmd_timestamps.append(now)

                if rate_limited:
                    logger.warning(
                        f"命令速率超限: {peer} ({len(self._global_cmd_timestamps)}/{self._cmd_rate_window}s)"
                    )
                    # 旧实现把限速 ack 写成 {type, id, error} 顶层字段，
                    # 但 web_client._read_loop 只把 msg["payload"] 路由给 future，
                    # 顶层 error 会被丢失，调用方拿到空 dict 还得自己揣测原因.
                    # 用 envelope 形式让客户端 future.set_result(payload) 能拿到 success/error.
                    try:
                        ack_type = messages.ack_type_of(str(msg.get("type", "")))
                        ack_msg = messages.create_message(
                            ack_type,
                            {"success": False, "error": "command rate limit exceeded"},
                            message_id=str(msg.get("id", "")),
                        )
                        writer.write(messages.encode_frame(ack_msg))
                        # drain 必须有超时：命令客户端假死不读 socket 时无阻塞 drain
                        # 会挂起 _handle_cmd_client 协程.超时即判定对端假死，断开连接.
                        await asyncio.wait_for(writer.drain(), timeout=self._event_drain_timeout)
                    except Exception:
                        logger.warning("限速 ack 写入失败，断开命令客户端")
                        break
                    continue

                # 必须保留强引用 —— Python 3.11+ event loop 不再强引用未捕获的 task.
                task = asyncio.create_task(self._dispatch_and_reply(msg, writer))
                self._dispatch_tasks.add(task)
                task.add_done_callback(self._dispatch_tasks.discard)
        finally:
            with _suppress_errors():
                writer.close()
                await writer.wait_closed()
            logger.info(f"命令客户端已关闭: {peer}")

    async def _shield_and_wait(
        self,
        task: asyncio.Task,
        cmd_type: str,
        cmd_timeout: float,
    ) -> Any:
        """安全关键命令（急停）的 shielded 等待：超时只作用于 ack。

        峰值负载审计 PL-1 (2026-09-28)：``wait_for(handler(...), timeout)`` 超时会
        **取消**被包装协程 —— 对急停这意味着 1s 预算到点时撤单链被拦腰取消
        （置闩已生效、cancel_all/条件单撤单中断、handler 末尾 audit 跳过），
        恰恰发生在最需要完整执行的安全动作上。这里用 shield 让超时只截断
        ack 等待：handler 本体继续跑完（撤单/停策略/审计一个不缺），完成时
        若 ack 已按超时回过则补一条引擎侧结局留痕；客户端 1s×3 同 message_id
        重试（急停豁免幂等缓存）随后会拿到快速成功的 ack。
        """

        def _done(t: asyncio.Task) -> None:
            box = self._shielded_handlers.pop(t, None)
            if box is None or not box.get("timed_out"):
                return  # 正常路径：结果已被 await 消费，无需补留痕
            if t.cancelled():
                logger.error(
                    "[shielded] %s handler 在 ack 超时后被取消（撤单链可能不完整）",
                    cmd_type,
                )
            elif t.exception() is not None:
                logger.error(
                    "[shielded] %s handler 在 ack 超时后异常完成: %r",
                    cmd_type,
                    t.exception(),
                )
            else:
                logger.warning(
                    "[shielded] %s handler 在 ack 超时后已完成（安全动作已执行）: result=%s",
                    cmd_type,
                    t.result(),
                )

        box: dict[str, Any] = {"timed_out": False}
        self._shielded_handlers[task] = box
        task.add_done_callback(_done)
        try:
            return await asyncio.wait_for(asyncio.shield(task), timeout=cmd_timeout)
        except TimeoutError:
            box["timed_out"] = True
            raise

    async def _dispatch_and_reply(
        self,
        msg: dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """分发一条命令到对应 handler，写回 ack."""
        # BUG-006: 提前提取 cmd_type，以便在信号量选择前判断是否为紧急停止命令
        cmd_type = str(msg.get("type", ""))
        _sem_ctx = (
            contextlib.nullcontext() if cmd_type == CMD_EMERGENCY_STOP else self._cmd_semaphore
        )
        async with _sem_ctx:
            cmd_id = str(msg.get("id", ""))
            trace_id = str(msg.get("trace_id", "")) or None
            payload = msg.get("payload") or {}
            if not isinstance(payload, dict):
                payload = {}
            payload_digest = _payload_digest(payload)

            if cmd_type and cmd_type not in _VALID_CMD_TYPES:
                logger.warning(f"未知命令类型: {cmd_type!r}")
                # 关键：之前 lint 引入了 `await self._write_frame(...)`，但
                # EngineIPCServer 根本没有 _write_frame 方法 → AttributeError，
                # 整个 dispatch 协程崩溃，未知命令永远拿不到错误 ack.
                # 这里复用现成的 _safe_write + envelope 协议（与正常路径完全一致），
                # 让 client 的 future.set_result(payload) 能拿到 success/error.
                # error 信息保留 "no handler" 关键字，与 handler is None 的兜底分支
                # 错误格式保持一致，便于调用方按统一规则识别（也兼容现有测试断言）.
                ack_type = messages.ack_type_of(cmd_type)
                reply = messages.create_message(
                    ack_type,
                    {"success": False, "error": f"no handler for {cmd_type!r}"},
                    message_id=cmd_id,
                )
                await _safe_write(writer, reply, peer=cmd_id, timeout=self._event_drain_timeout)
                return

            # 1) 幂等缓存命中（整个判断和占位在锁内完成，防止并发相同 cmd_id 绕过幂等性）
            # CRITICAL FIX: 旧实现在持锁时调用 _prune_idem_cache()，而后者也尝试 acquire 同一把锁
            # （asyncio.Lock 非可重入）→ 触发死锁.改成内联清理 + 占位写入.
            # 同时修复 cached_msg 可能为 None（占位）时写入 None 帧的崩溃.
            # audit v10 P1-1: 缓存 key 改为 (cmd_id, cmd_type) 防止跨 cmd_type 误命中.
            # G-005: 缓存条目第三元 payload_digest —— 同 id 同 type 但 payload 不同
            # 的请求不是同一请求, 命中时摘要不一致即清缓存重走执行路径, 防吞单.
            _PLACEHOLDER_TTL = 15.0
            _placeholder_ttl = max(_PLACEHOLDER_TTL, _resolve_cmd_timeout(cmd_type))
            _skip_idem = cmd_type == CMD_EMERGENCY_STOP
            cached_msg: dict[str, Any] | None = None
            _placeholder_inserted = False
            _idem_key = (cmd_id, cmd_type) if cmd_id else None
            if not _skip_idem and _idem_key is not None:
                async with self._idem_lock:
                    if len(self._idem_cache) > self._idem_cache_max_size * 0.8:
                        self._prune_idem_cache_locked()
                    cached = self._idem_cache.get(_idem_key)
                    # IPC-P1-02: 惰性过期 —— 物理移除靠 60s 周期 prune,期间过期
                    # 条目仍会命中:泄漏占位最坏挡住同 id 重试 ~75s。读路径上与
                    # _prune_idem_cache_locked 同语义,过期即当 miss。
                    if cached is not None and cached[0] <= clock.monotonic_sec():
                        self._idem_cache.pop(_idem_key, None)
                        cached = None
                    if cached is not None:
                        cached_msg = cached[1]
                        # 兼容历史/测试直插的 2 元条目: 无摘要时维持命中语义
                        _cached_digest = cached[2] if len(cached) >= 3 else None
                        if _cached_digest is not None and _cached_digest != payload_digest:
                            self._idem_cache.pop(_idem_key, None)
                            cached = None
                            cached_msg = None
                    if cached is None:
                        self._idem_cache[_idem_key] = (
                            clock.monotonic_sec() + _placeholder_ttl,
                            None,
                            payload_digest,
                        )
                        _placeholder_inserted = True
            else:
                cached = None

            try:
                if cached is not None:
                    if cached_msg is not None:
                        await _safe_write(
                            writer, cached_msg, peer=cmd_id, timeout=self._event_drain_timeout
                        )
                    else:
                        # 占位：原命令仍在处理中.返回 in-flight 错误，避免重复执行.
                        inflight_ack = messages.create_message(
                            messages.ack_type_of(cmd_type),
                            {
                                "success": False,
                                "error": "duplicate command id; original still in progress",
                            },
                            message_id=cmd_id,
                        )
                        await _safe_write(
                            writer, inflight_ack, peer=cmd_id, timeout=self._event_drain_timeout
                        )
                    return

                # 2) 调度处理器
                handler = self._handlers.get(cmd_type)
                ack_type = messages.ack_type_of(cmd_type)
                metric_result = "error"  # 默认; success/timeout 路径覆盖
                if handler is None:
                    ack_payload: dict[str, Any] = {
                        "success": False,
                        "error": f"no handler for {cmd_type!r}",
                    }
                else:
                    # H-07 FIX: 紧急停止命令使用 1 秒超时（项目规则 10.3 要求 1 秒 SLO），
                    # 其他命令使用 10 秒超时。客户端/桥接层等待上限必须 ≥ 该值（G-002）。
                    # P-104: 可视化回测等长任务命令走 _resolve_cmd_timeout 分级放行。
                    cmd_timeout = _resolve_cmd_timeout(cmd_type)
                    # R-18: 把 IPC 命令上的 trace_id 注入 contextvar，让 handler 链路
                    # 内的所有日志/审计/子任务都能拿到同一个 id（跨 await 自动传播）.
                    try:
                        from my_trader_pkg.common.tracing import use_trace_id as _use_trace
                    except ImportError:
                        from contextlib import contextmanager

                        @contextmanager
                        def _use_trace(_tid: str | None) -> Iterator[None]:  # type: ignore[misc]
                            yield

                    try:
                        with _use_trace(trace_id):
                            if asyncio.iscoroutinefunction(handler):
                                if cmd_type == CMD_EMERGENCY_STOP:
                                    # PL-1: 急停 handler shielded —— 超时不得取消撤单链
                                    result = await self._shield_and_wait(
                                        asyncio.ensure_future(handler(payload)),
                                        cmd_type,
                                        cmd_timeout,
                                    )
                                else:
                                    result = await asyncio.wait_for(
                                        handler(payload), timeout=cmd_timeout
                                    )
                            else:
                                call_result = handler(payload)
                                if asyncio.iscoroutine(call_result):
                                    if cmd_type == CMD_EMERGENCY_STOP:
                                        result = await self._shield_and_wait(
                                            asyncio.ensure_future(call_result),
                                            cmd_type,
                                            cmd_timeout,
                                        )
                                    else:
                                        result = await asyncio.wait_for(
                                            call_result, timeout=cmd_timeout
                                        )
                                else:
                                    result = call_result
                        if result is None:
                            # 动态审计 2026-06-19: handler 漏写 return / 静默返回 None
                            # → 显式失败,不假成功(原代码把 None 包成 success=True,
                            # 客户端收到假成功 ack 且 metric 记 success).
                            result = {"success": False, "error": "handler returned None"}
                        elif not isinstance(result, dict):
                            result = {"success": True, "result": result}
                        result.setdefault("success", True)
                        ack_payload = result
                        metric_result = "success" if ack_payload.get("success") else "error"
                    except TimeoutError:
                        logger.error(f"handler {cmd_type!r} 超时")
                        ack_payload = {"success": False, "error": "Handler timeout"}
                        metric_result = "timeout"
                        if _idem_key is not None:
                            async with self._idem_lock:
                                self._idem_cache.pop(_idem_key, None)
                            _placeholder_inserted = False
                    except Exception as e:
                        logger.exception(f"handler {cmd_type!r} 异常: {e}")
                        ack_payload = {"success": False, "error": "Internal error"}
                        metric_result = "error"
                        if _idem_key is not None:
                            async with self._idem_lock:
                                self._idem_cache.pop(_idem_key, None)
                            _placeholder_inserted = False

                from my_trader_pkg.adapters.common.metric_helper import inc_ipc_command_handled

                inc_ipc_command_handled(cmd_type, metric_result)

                ack_msg = messages.create_message(ack_type, ack_payload, message_id=cmd_id)

                # 3) 写入幂等缓存（仅缓存成功结果，失败结果不缓存以允许重试）
                #    若失败，必须 pop 掉先前写入的占位（TTL 按命令预算分级），否则同一
                #    cmd_id 重试会撞上占位，被错误地拒为 "in-flight".
                if _idem_key is not None:
                    if ack_payload.get("success", False):
                        async with self._idem_lock:
                            self._idem_cache[_idem_key] = (
                                clock.monotonic_sec() + _IDEMPOTENCY_TTL,
                                ack_msg,
                                payload_digest,
                            )
                        _placeholder_inserted = False
                    else:
                        async with self._idem_lock:
                            self._idem_cache.pop(_idem_key, None)
                        _placeholder_inserted = False

                # 4) 发回
                await _safe_write(writer, ack_msg, peer=cmd_id, timeout=self._event_drain_timeout)
            finally:
                # 占位泄漏防护：协程被取消 / 未达 success-cache 也未 pop 时，
                # 主动清掉占位，否则同一 cmd_id 重试会被误判为 in-progress 直至 TTL 过期.
                if _placeholder_inserted and _idem_key is not None:
                    try:
                        async with self._idem_lock:
                            cached_now = self._idem_cache.get(_idem_key)
                            if cached_now is not None and cached_now[1] is None:
                                self._idem_cache.pop(_idem_key, None)
                    except Exception:
                        logger.debug("idem 缓存清理失败 (忽略)", exc_info=True)

    # ------------------------------------------------------------------
    # Phase 4: 前端标的管理（IPC 按需推送）
    # ------------------------------------------------------------------
    @staticmethod
    def _coerce_instrument_list(payload: dict[str, Any]) -> tuple[list[str] | None, str]:
        """校验订阅/退订命令的 instruments 字段（G-009）。

        拒绝非列表输入（字符串会被 list() 拆成单字符集合, watch 过滤静默失效）、
        非字符串条目与超限列表；空串条目剔除。返回 (合法列表, "") 或 (None, 错误说明)。
        """
        raw = payload.get("instruments")
        # 缺省视为空列表（历史行为: 缺省 no-op 成功, 见 test_ipc_branches.test_subscribe_empty_list_ok）
        if raw is None:
            return [], ""
        if not isinstance(raw, (list, tuple)):
            return None, "instruments must be a list of instrument_id strings"
        out: list[str] = []
        for item in raw:
            if not isinstance(item, str):
                return None, f"instruments must contain only strings, got {type(item).__name__}"
            cleaned = item.strip()
            if cleaned:
                out.append(cleaned)
        if len(out) > _MAX_SUBSCRIBE_INSTRUMENTS:
            return None, f"instruments count {len(out)} exceeds limit {_MAX_SUBSCRIBE_INSTRUMENTS}"
        return out, ""

    def _sync_quote_watches(self) -> None:
        watched = set(self._watch_timestamps)
        for lease in self._pool_watch_leases.values():
            watched.update(lease.instruments)
        # TickDiffSuppressor 持有同一个集合对象。
        self._watched_instruments.intersection_update(watched)
        self._watched_instruments.update(watched)
        try:
            _update_rust_watched(self._watched_instruments)
        except Exception as e:
            logger.debug(f"同步 Rust 关注列表失败: {e}")

    def _apply_pool_watch(
        self, scope: object, instruments: list[str], *, subscribe: bool
    ) -> dict[str, Any]:
        """在引擎事件循环内确认租约和版本，再更新关注集合。"""
        if not isinstance(scope, dict) or not isinstance(owner := scope.get("owner"), str):
            return {"success": False, "error": "invalid_pool_watch"}
        lease_id, revision = scope.get("lease"), scope.get("revision")
        now = clock.monotonic_sec()
        if subscribe and lease_id is None and revision is None and not instruments:
            if len(self._pool_watch_leases) >= _MAX_POOL_WATCH_LEASES:
                return {"success": False, "error": "pool_watch_capacity"}
            lease_id = uuid4().hex
            self._pool_watch_leases[lease_id] = _PoolWatchLease(owner, now)
            return {"success": True, "pool_watch": {"lease": lease_id, "revision": 0}}
        if not isinstance(lease_id, str):
            return {"success": False, "error": "invalid_pool_watch"}
        lease = self._pool_watch_leases.get(lease_id)
        if lease is not None and lease.owner != owner:
            return {"success": False, "error": "pool_watch_missing"}
        if not subscribe and revision is None and not instruments:
            if self._pool_watch_leases.pop(lease_id, None) is not None:
                self._sync_quote_watches()
            return {"success": True, "pool_watch": {"lease": lease_id, "revision": 0}}
        if type(revision) is not int or revision < 1 or not instruments:
            return {"success": False, "error": "invalid_pool_watch"}
        if lease is None or now - lease.touched_at >= _WATCH_TTL_SECONDS:
            if lease is not None:
                del self._pool_watch_leases[lease_id]
                self._sync_quote_watches()
            return {"success": False, "error": "pool_watch_missing"}
        if revision <= lease.revision:
            return {"success": False, "error": "stale_pool_watch"}
        if subscribe:
            lease.instruments.update(instruments)
        else:
            lease.instruments.difference_update(instruments)
        lease.revision, lease.touched_at = revision, now
        self._sync_quote_watches()
        return {"success": True, "pool_watch": {"lease": lease_id, "revision": revision}}

    async def _handle_subscribe_instruments(self, payload: dict[str, Any]) -> dict[str, Any]:
        """前端订阅标的行情快照.

        payload:
            instruments: list[str] — 标的代码列表（非法/超限输入整体拒绝）
            data_types: list[str] — 保留字段, 当前实现仅支持 quote_snapshot 族, 忽略

        更新内部关注集合，并同步到 Rust 派发队列的分级丢弃名单（P0 级别）.
        """
        instruments, err = self._coerce_instrument_list(payload)
        if instruments is None:
            return {"success": False, "error": err}
        if "pool_watch" in payload:
            return self._apply_pool_watch(payload["pool_watch"], instruments, subscribe=True)
        for inst in instruments:
            self._watch_timestamps[inst] = clock.monotonic_sec()
        self._sync_quote_watches()

        logger.info(
            "前端订阅标的: count=%d, total_watched=%d",
            len(instruments),
            len(self._watched_instruments),
        )
        return {
            "success": True,
            "subscribed": list(instruments),
            "total_watched": len(self._watched_instruments),
        }

    async def _handle_unsubscribe_instruments(self, payload: dict[str, Any]) -> dict[str, Any]:
        """前端退订标的行情快照.

        payload:
            instruments: list[str] — 标的代码列表（非法/超限输入整体拒绝）
        """
        instruments, err = self._coerce_instrument_list(payload)
        if instruments is None:
            return {"success": False, "error": err}
        if "pool_watch" in payload:
            return self._apply_pool_watch(payload["pool_watch"], instruments, subscribe=False)
        for inst in instruments:
            self._watch_timestamps.pop(inst, None)
        self._sync_quote_watches()

        logger.info(
            "前端退订标的: count=%d, remaining=%d",
            len(instruments),
            len(self._watched_instruments),
        )
        return {
            "success": True,
            "unsubscribed": list(instruments),
            "total_watched": len(self._watched_instruments),
        }

    async def _cleanup_stale_watches(self) -> None:
        """清理超过 _WATCH_TTL_SECONDS (600s) 无活跃订阅的标的 (配合前端 120s 心跳)."""
        now = clock.monotonic_sec()
        stale = {
            inst for inst, ts in self._watch_timestamps.items() if now - ts > _WATCH_TTL_SECONDS
        }
        expired_leases = [
            key
            for key, lease in self._pool_watch_leases.items()
            if now - lease.touched_at >= _WATCH_TTL_SECONDS
        ]
        for inst in stale:
            del self._watch_timestamps[inst]
        for key in expired_leases:
            del self._pool_watch_leases[key]
        if stale or expired_leases:
            self._sync_quote_watches()
            logger.info("清理过期前端关注: %d 个标的，%d 个池租约", len(stale), len(expired_leases))

    async def _handle_account_switch(self, payload: dict[str, Any]) -> dict[str, Any]:
        """处理前端发来的账户切换命令."""
        account_id = str(payload.get("account_id", "") or payload.get("id", ""))
        if not account_id:
            return {"success": False, "error": "缺少 account_id"}

        try:
            from my_trader_pkg.execution.accounts import set_active_account
        except ImportError:
            return {"success": False, "error": "accounts 模块不可用"}

        ok = set_active_account(account_id)
        if not ok:
            return {"success": False, "error": f"无效的账户 ID: {account_id}"}

        return {"success": True, "active": account_id}

    async def _handle_account_list(self, payload: dict[str, Any]) -> dict[str, Any]:
        """处理前端发来的账户列表查询."""
        try:
            from my_trader_pkg.execution.accounts import (
                get_active_account,
                get_all_account_statuses,
            )
        except ImportError:
            return {"success": True, "accounts": [], "active": "default"}

        accounts = get_all_account_statuses()
        active = get_active_account()
        return {"success": True, "accounts": accounts, "active": active}

    async def _prune_idem_cache(self) -> None:
        """清理过期的幂等缓存条目（O(n)，命令频率低，够用）.

        当缓存超过最大限制时，额外清理最旧的条目防止内存泄漏.
        会自行获取 ``_idem_lock``，调用方**不能**已持有该锁
        （asyncio.Lock 非可重入，重入会死锁）.
        """
        async with self._idem_lock:
            self._prune_idem_cache_locked()

    def _prune_idem_cache_locked(self) -> None:
        """同 ``_prune_idem_cache`` 但假设调用方已持有 ``_idem_lock``.

        L12 修复：清理策略改为按 expiry 时间排序而非依赖 dict 插入顺序.
        旧实现注释"Python 3.7+ dict 保持插入顺序"在 *只 push 不 pop* 的场景下
        是真，但本缓存路径上 expired 条目会被中间 pop，剩余 dict 顺序就**不再
        严格反映"最旧先入"**——`pop(cmd_id)` 之后再插入新 cmd_id，原本"较新"
        的条目反而排在尾部，溢出时被误清理的可能性增加.

        现在显式按 (exp, key) 排序，保证溢出清理的语义稳定.
        """
        now = clock.monotonic_sec()
        expired = [k for k, (exp, *_) in self._idem_cache.items() if exp < now]
        for k in expired:
            self._idem_cache.pop(k, None)

        # 显式按到期时间排序，最早到期的优先被清理（语义 = "最旧先入"）.
        if len(self._idem_cache) > self._idem_cache_max_size:
            overflow = len(self._idem_cache) - self._idem_cache_max_size
            sorted_keys = sorted(
                self._idem_cache.keys(),
                key=lambda k: self._idem_cache[k][0],
            )
            for k in sorted_keys[:overflow]:
                self._idem_cache.pop(k, None)
            logger.warning(f"幂等缓存超出上限，清理了 {overflow} 个最早到期条目")

    # ------------------------------------------------------------------
    # 内部工具
    # ------------------------------------------------------------------
    @staticmethod
    def _unlink_stale_socket(path: str) -> None:
        p = Path(path)
        if p.is_symlink():
            logger.warning(f"套接字路径 {path} 是符号链接，可能遭受攻击，拒绝使用")
            raise RuntimeError(f"UDS path {path} is a symlink, refusing to bind")
        if p.exists():
            try:
                p.unlink()
            except OSError as e:
                logger.warning(f"无法删除残留套接字 {path}: {e}")


def _update_rust_watched(instruments: set[str]) -> None:
    """同步前端关注集合到 Rust 派发队列（分级丢弃 P0 名单）.

    ``huaxin_adapter`` 仅华鑫 FFI 提供。单通道发行包无此扩展，静默跳过。
    模块在但缺 ``set_watched_symbols`` 仍抛 AttributeError（调用方 catch）。
    """
    try:
        import huaxin_adapter
    except ImportError:
        logger.debug("huaxin_adapter 不可用，跳过 Rust 关注集合同步（单通道发行包预期）")
        return
    huaxin_adapter.set_watched_symbols(list(instruments))


class _suppress_errors:
    """上下文管理器：抑制内部清理时的异常（避免 finally 冒泡）."""

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        return True


async def _safe_write(
    writer: asyncio.StreamWriter,
    msg: dict[str, Any],
    *,
    peer: str = "",
    timeout: float | None = None,
) -> None:
    """安全写入一帧.对**所有**失败模式兜底：

    - 连接错误（ConnectionError/BrokenPipeError/OSError）：对端掉线，记 debug 日志
    - 编码错误（TypeError/ValueError）：ack_payload 含非 JSON 值，回退为错误 ack
      并再试一次（若再失败就放弃）
    - ``timeout`` 传入时，对 ``write_frame``（内含 ``drain``）加超时：命令客户端
      假死（不读 socket）时内核缓冲填满，无超时的 ``drain`` 会永久阻塞，
      导致 ``_dispatch_and_reply`` 协程挂起、幂等占位泄漏（同一 cmd_id 重试
      被误判 in-flight 直至 TTL 过期）。

    不兜底会导致 task 抛出后被 asyncio 吞掉，Web 端 Future 永远得不到 ack → 3s 超时.
    """
    try:
        if timeout is not None:
            await asyncio.wait_for(messages.write_frame(writer, msg), timeout=timeout)
        else:
            await messages.write_frame(writer, msg)
        return
    except TimeoutError:
        # 必须先于 OSError：TimeoutError 是 OSError 子类, 原先位于其后恒不可达
        # (pyright 交叉审计 2026-08-15), 超时一直被当成连接错误 debug 吞掉,
        # ipc_ack_write_timeout_total 从未递增.
        logger.warning(f"write ack to {peer} 超时（drain > {timeout:.0f}s），判定对端假死，放弃")
        _inc_metric_safe("ipc_ack_write_timeout_total")
        return
    except (ConnectionError, BrokenPipeError, OSError) as e:
        logger.debug(f"write ack to {peer} failed (conn): {e}")
        return
    except (TypeError, ValueError) as e:
        logger.warning(f"ack for {peer} 编码失败 ({e})；回退为错误 ack")
        _inc_metric_safe("ipc_ack_encode_failed_total")

    # 编码失败的兜底：构造一条最小可序列化的错误 ack，复用原 id 和 ver.
    # 必须经过 create_message 以保证 'ver' 字段存在，否则 read_frame 会以
    # "missing required 'ver' field" 拒绝兜底帧，掩盖真正的编码错误.
    fallback = messages.create_message(
        str(msg.get("type", "")) or "ack",
        {
            "success": False,
            "error": "ack encode failed (non-serializable result)",
        },
        message_id=str(msg.get("id", "")) or None,
    )
    try:
        if timeout is not None:
            await asyncio.wait_for(messages.write_frame(writer, fallback), timeout=timeout)
        else:
            await messages.write_frame(writer, fallback)
    except Exception as e:  # pragma: no cover - 都写不出就放弃
        logger.debug(f"fallback ack to {peer} also failed: {e}")


def _writer_peer(writer: asyncio.StreamWriter) -> str:
    """返回 UDS peer 描述，兼容无 peername 的情况.

    BUG-004 修复 (GLM-5.1 审计 2026-06-15): UDS 连接 peername 通常为 None,
    旧实现一律返回固定 "uds-client",多个 UDS 客户端(如两个 Web Monitor 实例)
    共享同一 _client_ack_state key → 后连者覆盖先连者的 ACK 状态、断开时
    pop 误删全部。改用 id(writer) 作后缀保证每连接唯一(同一连接生命周期内
    writer 对象不变,id 稳定;连接结束才回收)。
    """
    try:
        info = writer.get_extra_info("peername")
        if info:
            return str(info)
    except Exception:
        logger.debug("Failed to get UDS peername, using default")
    return f"uds-client-{id(writer)}"


# P0-01/P0-03 Phase 2 (2026-06-10): 对等身份验证逻辑已提取到共享模块.
# 以下导入保持向后兼容 —— engine_server 内部仍然可用旧函数名.
from my_trader_pkg.ipc.peer_auth import check_peer_cred as _check_peer_cred
