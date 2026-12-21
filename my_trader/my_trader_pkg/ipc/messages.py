"""IPC 消息帧编解码与类型常量

帧格式（WIRE_VERSION=2）
----------------------
    ┌──────────┬─────────────────┬─────────────────────────────┬──────────┐
    │ 1B ver   │ 4B BE uint32    │  N bytes payload            │ 4B CRC32 │
    │(=WIRE_VERSION)│ (= payload len) │                             │          │
    └──────────┴─────────────────┴─────────────────────────────┴──────────┘

    - 1B ver: 帧线格式版本号（见 wire_schema.WIRE_VERSION）
    - 4B BE uint32: payload 字节长度
    - N bytes payload: 序列化后的消息内容（JSON 或 MsgPack）
    - 4B CRC32: payload 的 CRC-32 校验和（IEEE 多项式）

每条消息是 JSON/MsgPack 对象，字段：
    - ``type`` (str): 消息类型常量（定义于 ``wire_schema.py``，本模块 re-export 以保持兼容）
    - ``id`` (str): nanosecond monotonic + counter，用于请求-响应匹配
    - ``ts`` (float): Unix 时间戳（秒，带小数）
    - ``payload`` (dict): 业务数据

设计要点
--------
- 优先使用 ``orjson``（3-5x 序列化速度），不可用时回退 ``json``
- 4B 大端长度前缀：标准做法，对齐网络字节序
- 最大帧长限制 8 MiB：防止恶意/错位数据吃光内存
- CRC32 帧尾校验：检测传输层数据损坏（位翻转、截断）
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import itertools
import logging
import os
import struct
import threading
import time
import zlib
from collections import deque
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.serialization import (
    HAS_MSGPACK,
    get_format_name,
    json_loads,
)
from my_trader_pkg.common.serialization import (
    is_msgpack_frame as _is_msgpack_frame,
)
from my_trader_pkg.common.serialization import (
    json_dumps as _json_dumps,
)
from my_trader_pkg.common.serialization import (
    msgpack_dumps as _msgpack_dumps,
)
from my_trader_pkg.common.serialization import (
    msgpack_loads as _msgpack_loads,
)
from my_trader_pkg.common.serialization import (
    set_format as _set_serialization_format,
)
from my_trader_pkg.env_utils import env_bool, env_str


def get_serialization_format() -> str:
    return get_format_name()


def set_serialization_format(fmt: str) -> None:
    _set_serialization_format(fmt)


# 帧最大长度，超出则视为协议错误并断连
# 支持通过环境变量 MT_IPC_MAX_FRAME_SIZE 覆盖，默认 8 MiB
# D-16 收敛 (2026-05-09): 走 ConfigManager (schema: ipc.max_frame_size).
from my_trader_pkg.configs import get_config as _get_config

_raw_frame_size = _get_config().get_int("ipc.max_frame_size", 8388608)
# 边界检查确保 MAX_FRAME_SIZE 在合理范围内 [1KiB, 16MiB]
MAX_FRAME_SIZE: int = max(1024, min(_raw_frame_size, 16 * 1024 * 1024))

import contextlib

from .wire_schema import (
    # Ack / Handshake
    ACK_SUFFIX,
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
    CMD_CANCEL_INTENT,
    CMD_CANCEL_ORDER,
    CMD_CLOSE_POSITION,
    CMD_CONDITIONAL_CANCEL,
    CMD_CONDITIONAL_CREATE_BRACKET,
    CMD_CONDITIONAL_CREATE_OCO,
    CMD_CONDITIONAL_CREATE_TRAILING,
    CMD_CONDITIONAL_LIST,
    CMD_EMERGENCY_STOP,
    CMD_RESUME_TRADING,
    CMD_FOF_CAPITAL_FLOW,
    CMD_FOF_PERFORMANCE,
    CMD_FOF_REBALANCE,
    CMD_FOF_REPORT,
    CMD_FOF_RISK,
    CMD_FOF_SNAPSHOT,
    CMD_FOF_STRATEGIES,
    CMD_FUNDS_BALANCE,
    CMD_FUNDS_BANK_STREAM,
    CMD_FUNDS_HISTORY,
    CMD_FUNDS_SETTLEMENT_EXPORT,
    CMD_FUNDS_TRANSFER,
    CMD_INFRA_HEALTH,
    CMD_IPO_LIST,
    CMD_KERNEL_SNAPSHOT,
    CMD_IPO_SUBSCRIBE,
    CMD_IPO_SUBSCRIBE_ALL,
    CMD_LIQUIDITY_QUERY,
    CMD_LOAD_STRATEGY,
    CMD_MARKETPLACE_CONTROL,
    CMD_MARKETPLACE_DEPLOY,
    CMD_MARKETPLACE_GET_CATEGORIES,
    CMD_MARKETPLACE_GET_TAGS,
    CMD_MARKETPLACE_GET_TEMPLATE,
    CMD_MARKETPLACE_LIST_INSTANCES,
    CMD_MARKETPLACE_LIST_TEMPLATES,
    CMD_MODIFY_ORDER,
    CMD_ORDER_INTENT,
    CMD_OVERNIGHT_CANCEL,
    CMD_OVERNIGHT_LIST,
    CMD_OVERNIGHT_PLACE,
    CMD_QUERY_POSITION,
    CMD_REGISTER_STRATEGY,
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
    CMD_SUBSCRIBE_BARS,
    CMD_SUBSCRIBE_QUOTES,
    CMD_TRADE_CHANNEL_STATUS,
    CMD_TRADE_CHANNEL_SWITCH,
    CMD_UNLOAD_STRATEGY,
    CMD_UNREGISTER_STRATEGY,
    CMD_UPDATE_PARAMS,
    # Type sets
    EVENT_TYPES,
    EVT_ACCOUNT_BALANCE,
    EVT_ACCOUNT_STATUS,
    EVT_ALERT,
    EVT_ALGO_UPDATE,
    EVT_ATTRIBUTION_UPDATE,
    EVT_BACKTEST_UPDATE,
    # HFT ↔ Worker protocol
    EVT_BAR_FEED,
    EVT_CONDITIONAL_UPDATE,
    EVT_DASHBOARD_METRICS,
    EVT_EVENTS_ACK,
    EVT_HEARTBEAT,
    EVT_HELLO,
    EVT_HELLO_ACK,
    EVT_INSTRUMENT_META,
    EVT_KLINE_UPDATE,
    EVT_NAV_UPDATE,
    EVT_ORDER_RESULT,
    # Event types
    EVT_ORDER_UPDATE,
    EVT_POSITION_SYNC,
    EVT_POSITION_UPDATE,
    EVT_QUOTE_FEED,
    EVT_QUOTE_UPDATE,
    EVT_REPLAY,
    EVT_REPLAY_DONE,
    EVT_SNAPSHOT_DATA,
    EVT_STRATEGY_STATUS,
    EVT_TCA_UPDATE,
    # Request/Command types
    REQ_SNAPSHOT,
    STRATEGY_COMMAND_TYPES,
    STRATEGY_FEED_EVENT_TYPES,
)
from my_trader_pkg.common.schema_registry import SchemaRegistry, SchemaSpec
from .wire_schema import (
    MIN_COMPATIBLE_WIRE_VERSION as _MIN_WIRE_VERSION,
)
from .wire_schema import (
    MIN_PEER_VERSION as _WIRE_MIN_PV,
)
from .wire_schema import (
    PROTOCOL_VERSION as _WIRE_PV,
)
from .wire_schema import (
    WIRE_VERSION as _WIRE_VERSION,
)

logger = logging.getLogger(__name__)

IPC_PROTOCOL_VERSION: int = _WIRE_PV
IPC_SCHEMA_REGISTRY = SchemaRegistry()
IPC_SCHEMA_REGISTRY.register(
    SchemaSpec(
        name="ipc.envelope",
        version=IPC_PROTOCOL_VERSION,
        required_fields=frozenset({"ver", "type", "id", "trace_id", "ts", "payload"}),
    )
)

# 兼容的协议版本范围（从 wire_schema.py 派生，保持单源一致）
COMPATIBLE_PROTOCOL_VERSIONS: frozenset[int] = frozenset({_WIRE_MIN_PV, _WIRE_PV})


def check_protocol_version(peer_version: int) -> tuple[bool, str]:
    """检查对端协议版本是否兼容.

    Returns
    -------
    (ok, message)
        ok 为 True 表示兼容；False 时 message 包含人类可读的错误描述.
    """
    # G-004 修复: 非整数 ver (str/dict/list/float) 会让下方 `<` 比较抛 TypeError,
    # 逃逸 read_frame 的 ValueError 契约、击穿各连接 handler 的 except 元组。
    # 入口归一: 非整数一律判为不兼容, 走协议拒绝路径。
    if not isinstance(peer_version, int) or isinstance(peer_version, bool):
        return False, f"peer protocol version {peer_version!r} is not an integer"
    if peer_version in COMPATIBLE_PROTOCOL_VERSIONS:
        return True, f"protocol version {peer_version} compatible"
    if peer_version < min(COMPATIBLE_PROTOCOL_VERSIONS):
        return False, (
            f"peer protocol version {peer_version} is too old. "
            f"Minimum required: {min(COMPATIBLE_PROTOCOL_VERSIONS)}. "
            f"Please upgrade the client."
        )
    return False, (
        f"peer protocol version {peer_version} is not supported. "
        f"Server version: {IPC_PROTOCOL_VERSION}. "
        f"Please upgrade the server or downgrade the client."
    )


def create_hello(extra: dict[str, Any] | None = None) -> dict[str, Any]:
    """构造握手 hello 消息."""
    payload = {"protocol_version": IPC_PROTOCOL_VERSION}
    if extra:
        payload.update(extra)
    return create_message(EVT_HELLO, payload)


def create_hello_ack(extra: dict[str, Any] | None = None) -> dict[str, Any]:
    """构造握手 hello_ack 响应."""
    payload = {"protocol_version": IPC_PROTOCOL_VERSION}
    if extra:
        payload.update(extra)
    return create_message(EVT_HELLO_ACK, payload)


def create_events_ack(last_seqs: dict[str, int]) -> dict[str, Any]:
    """构造事件通道 ACK 消息（Web → Engine）.

    Parameters
    ----------
    last_seqs : dict[str, int]
        各事件类型最后收到的序列号映射，如 ``{"order_update": 42, "position_update": 15}``
    """
    return create_message(EVT_EVENTS_ACK, {"last_seqs": dict(last_seqs)})


def _read_ipc_secret_raw() -> str | None:
    """读取 IPC 基础共享密钥（不含 launch token 混合）."""
    secret = env_str("MT_IPC_SECRET", "")
    if secret:
        return secret
    secret_file = env_str("MT_IPC_SECRET_FILE", "")
    if not secret_file:
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        secret_file = os.path.join(project_dir, ".ipc_secret")
    try:
        with open(secret_file, encoding="utf-8") as f:
            secret = f.read().strip()
    except FileNotFoundError:
        return None
    except OSError as e:
        logger.warning(f"读取 IPC 密钥文件失败: {e}")
        return None
    return secret if secret else None


def _lock_identity_line() -> str:
    """本进程锁身份行: ``pid create_time`` (psutil 不可得时 create_time=0)。"""
    created = 0.0
    try:
        import psutil

        created = float(psutil.Process(os.getpid()).create_time())
    except Exception:
        # 棘轮清偿: psutil 不可得时 create_time 记 0, 对侧退 mtime 龄闸兜底
        logger.debug("psutil 不可得, 锁身份 create_time 记 0 (退 mtime 龄闸)")
    return f"{os.getpid()} {created}\n"


def _try_steal_stale_lock(lock_file: str) -> bool:
    """判活后尝试接管孤儿锁文件 (LV-B8-01, 2026-09-16 并发与判活专项).

    旧判据 = 裸 mtime>30s: 活持有者停顿 >30s (fsync 挂死/系统休眠) 即被误判孤儿;
    POSIX 上 unlink 成功 → 两写者并发进临界区双写密钥; Windows 上 unlink 被句柄
    占用挡下 → 重试耗尽 → 密钥文件与进程内存分歧 (跨进程 HMAC 全断, 需重启)。
    新判据 = 锁内 pid+create_time 双证 (E-01 market_data_sync 范式): 持有者存活
    则永不接管; pid 复用 (create_time 不符)/判死/无身份 (预留窗口) 才走 mtime
    龄闸。unlink 失败如实留痕 (LV-B8-02, 原实现吞掉后谎报「清理后重试」)。
    psutil 缺失时写侧 create_time=0 且判活不可得 → 退裸 mtime 龄闸兜底
    (盲审 C 观察: 现网进程恒有 psutil, 风险受控)。**在 psutil 可得的判活分支内,
    created<=0.0（身份不可知, 含身份行第 2 字段不可解析）一律保守按活、不接管**
    —— 把「不可知」当确定值比较会反过来接管活持有者 (LV-B8-03, Tier 增量审计
    2026-09-17)。该保守**只覆盖 psutil 可得分支**: psutil 不可得时仍按上一句退
    裸 mtime 龄闸（既有行为, 本次修复未改变）。返回 True = 已接管。
    """
    pid = 0
    created = 0.0
    try:
        with open(lock_file, encoding="ascii") as f:
            content = f.read()
        parts = content.split()
        if len(parts) >= 2:
            pid = int(parts[0])
            created = float(parts[1])
    except (OSError, ValueError):
        # 无身份/畸形内容 = 预留窗口或半写残留, 走 mtime 龄闸
        logger.debug("锁文件身份解析失败 (%s), 按无身份处理", lock_file)
    if pid > 0:
        # LV 棘轮清偿 (2026-09-16): 判活分支不在 except 内 return/裸 pass ——
        # 探测不可得一律归为「保守按活」(alive=True), 语义不变且不留
        # silent_swallow/fail_open_returns 债。
        psutil_mod: Any = None
        try:
            import psutil

            psutil_mod = psutil
        except Exception:
            logger.debug("psutil 不可用, 退 mtime 龄闸兜底")
        if psutil_mod is not None and psutil_mod.pid_exists(pid):
            alive = True
            if created <= 0.0:
                # LV-B8-03（Tier 增量审计 2026-09-17）: created<=0.0 是**身份不可知**
                # （写侧 psutil 不可得 / 身份行第 2 字段不可解析），不是确定值。
                # 旧实现把它直接代入 abs(real - 0.0) < 1.0 —— 真实 create_time
                # (~1.79e9) 与 0 的差值恒 >1.0 ⇒ 判「pid 复用/已死」⇒ 若锁 mtime
                # 超 30s 即 unlink 接管**活持有者**的锁 ⇒ 两写者并发进临界区双写
                # .ipc_secret / .ipc_launch_token（正是 LV-B8-01 要堵的方向）。
                # 身份不可知时保守按活。
                logger.debug("锁身份 created 不可得 (%r), 保守按持有者存活", created)
            else:
                try:
                    alive = abs(float(psutil_mod.Process(pid).create_time()) - created) < 1.0
                except Exception:
                    alive = True  # 探测不可得: 保守按活
            if alive:
                return False  # 持有者存活 (双证相符): 永不接管
    stolen = False
    try:
        if time.time() - os.path.getmtime(lock_file) <= 30.0:
            return False
        os.unlink(lock_file)
        stolen = True
    except OSError as e:
        logger.warning("孤儿锁清理失败 (%s): %s —— 按持有者存活继续等待", lock_file, e)
    return stolen


def get_ipc_launch_token() -> str | None:
    """读取 Engine per-launch 随机 token.

    优先级：
    1. 环境变量 ``MT_IPC_LAUNCH_TOKEN``
    2. 文件 ``MT_IPC_LAUNCH_TOKEN_FILE``（默认 ``.ipc_launch_token``）

    共享服务器上 Engine 每次启动都会生成新的 launch token，
    Web Monitor 通过同一路径读取.即使攻击者拿到持久化的
    ``.ipc_secret``，缺少 per-launch token 也无法完成 HMAC 握手.
    """
    token = env_str("MT_IPC_LAUNCH_TOKEN", "")
    if token:
        return token
    token_file = env_str("MT_IPC_LAUNCH_TOKEN_FILE", "")
    if not token_file:
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        token_file = os.path.join(project_dir, ".ipc_launch_token")
    try:
        with open(token_file, encoding="utf-8") as f:
            token = f.read().strip()
    except FileNotFoundError:
        return None
    except OSError as e:
        logger.warning(f"读取 IPC launch token 文件失败: {e}")
        return None
    return token if token else None


def ensure_ipc_launch_token() -> str:
    """确保 per-launch token 存在，不存在 / 损坏才生成新值（默认幂等）.

    供 Engine 侧启动时调用.行为由环境变量 ``MT_IPC_TOKEN_ROTATE_ON_RESTART`` 控制：

    - **默认（=false）幂等**：若文件已存在且内容非空，直接读取并复用，
      不动文件.这样 Engine 重启不会让在跑的 Web Monitor 失效.
    - **=true rotate**：每次调用都强制生成新 token 并覆盖旧文件，
      与历史防重放语义一致（旧客户端连接立即作废）.

    Returns
    -------
    str
        当前 launch token。token 仅落盘到文件供跨进程共享（P0-025：不再写环境变量，
        同进程后续 :func:`get_ipc_launch_token` 经文件读取获得同一值）。
    """
    token_file = env_str("MT_IPC_LAUNCH_TOKEN_FILE", "")
    if not token_file:
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        token_file = os.path.join(project_dir, ".ipc_launch_token")

    # 信任边界专项 (2026-09-15, F-1): 发行 launcher 经 env 注入 per-launch token
    # (web/engine 两子进程同值)。直接采用 env 值、跳过文件生成 —— 若在此处
    # 生成第二个 token 写盘, 引擎内存态 (env) 与文件态分歧, 同源进程 (独立启动的
    # Worker/AI 经文件读取) 的 HMAC 必败。文件权威源由 launcher 预写 (用户目录,
    # 经 MT_IPC_LAUNCH_TOKEN_FILE 指向), 此处不重复落盘。
    env_token = env_str("MT_IPC_LAUNCH_TOKEN", "").strip()
    if env_token:
        return env_token

    rotate = env_bool("MT_IPC_TOKEN_ROTATE_ON_RESTART", default=False)

    if not rotate:
        try:
            with open(token_file, encoding="utf-8") as f:
                existing = f.read().strip()
            if existing:
                # P0-025: removed env write, use file-based secret - os.environ["MT_IPC_LAUNCH_TOKEN"] = existing
                logger.debug("IPC launch token 已复用现有 %s", token_file)
                return existing
        except FileNotFoundError:
            logger.debug("messages: launch token 文件缺失, 生成新: %r", token_file, exc_info=True)
        except OSError as e:
            logger.warning(f"读取已有 IPC launch token 文件失败: {e}，将生成新 token")

    new_token = os.urandom(64).hex()
    # V-03 修复 (2026-06-10): 与 _write_ipc_secret_file 同步使用 O_EXCL 原子锁，
    # 防止多 Engine 并发启动时 launch token 文件竞态损坏。
    # 注意：调用方已处理"复用已有 token"逻辑（rotate=False 时提前返回），
    # 此处到达意味着需要写入新 token，不做"持锁发现已有则跳过"。
    lock_file = token_file + ".lock"
    written = False
    for _attempt in range(3):
        try:
            lock_fd = os.open(lock_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.write(lock_fd, _lock_identity_line().encode("ascii"))
            try:
                fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(new_token + "\n")
                    f.flush()
                    os.fsync(f.fileno())
                written = True
                break
            finally:
                os.close(lock_fd)
                with contextlib.suppress(OSError):
                    os.unlink(lock_file)
        except FileExistsError:
            if _try_steal_stale_lock(lock_file):
                continue
            time.sleep(0.1)
            # 等待锁释放后重试
            continue
        except OSError as e:
            logger.warning(
                f"写入 IPC launch token 文件 {token_file} 失败: {e}，"
                "token 仅本进程内存可见（跨进程 HMAC 将不可用）"
            )
            # P0-025: removed env write, use file-based secret - os.environ["MT_IPC_LAUNCH_TOKEN"] = new_token
            return new_token

    if not written:
        logger.warning(
            f"多次重试后仍无法写入 IPC launch token 文件 {token_file}，"
            "token 仅本进程内存可见（跨进程 HMAC 将不可用）"
        )
        # P0-025: removed env write, use file-based secret - os.environ["MT_IPC_LAUNCH_TOKEN"] = new_token
        return new_token

    logger.debug("已生成 IPC per-launch token %s（chmod 600）", token_file)
    # P0-025: removed env write, use file-based secret - os.environ["MT_IPC_LAUNCH_TOKEN"] = new_token
    return new_token


def get_ipc_secret() -> str | None:
    """读取 IPC 共享密钥（含 per-launch token 混合）.

    优先级：
    1. 环境变量 ``MT_IPC_SECRET``
    2. 文件 ``MT_IPC_SECRET_FILE``（默认 ``.ipc_secret``）

    若存在 per-launch token（``MT_IPC_LAUNCH_TOKEN`` 或
    ``.ipc_launch_token``），则将基础密钥与 launch token 做
    HMAC-SHA256 混合后返回，确保 Engine 重启后旧密钥立即失效.

    密钥为空或文件不存在时返回 None.
    """
    base_secret = _read_ipc_secret_raw()
    if not base_secret:
        return None
    launch_token = get_ipc_launch_token()
    if launch_token:
        return hmac.new(
            base_secret.encode("utf-8"),
            launch_token.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
    return base_secret


def ensure_ipc_secret() -> str:
    """确保 IPC 共享密钥存在，不存在则自动生成.

    供 Engine 侧启动时调用.读取优先级同 :func:`get_ipc_secret`.
    若不存在则生成 32 字节密钥写入 ``.ipc_secret`` 文件（权限 0o600），
    返回密钥字符串.

    多 Engine 并发启动场景：最后写入者胜出，使用文件内容为最终密钥.
    共享服务器上 .ipc_secret 权限为 0o600，仅同 UID 可读.

    .. note:: XA-046 (2026-08-16): 创建面已用 ``os.open(..., 0o600)`` (POSIX 生效);
       Windows 忽略 mode, 文件继承用户 profile ACL (本人+SYSTEM+Administrators) ——
       HMAC 对同用户进程不构成隔离, 进程级隔离是主防线 (D 组口径), dev 无密钥时
       HMAC 整层跳过属设计行为.

    .. versionchanged:: 2026-05-14
       当 raw secret 仅来自环境变量而文件不存在时，自动写回文件，
       确保文件始终为权威源，避免双进程 env 加载不一致导致 HMAC 握手失败.
    """
    raw_secret = _read_ipc_secret_raw()
    if raw_secret:
        secret_file = _resolve_ipc_secret_file()
        if not os.path.exists(secret_file):
            _write_ipc_secret_file(secret_file, raw_secret)
        return get_ipc_secret() or raw_secret

    secret_file = _resolve_ipc_secret_file()
    new_secret = os.urandom(32).hex()
    _write_ipc_secret_file(secret_file, new_secret)
    return get_ipc_secret() or new_secret


def _resolve_ipc_secret_file() -> str:
    secret_file = env_str("MT_IPC_SECRET_FILE", "")
    if not secret_file:
        project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        secret_file = os.path.join(project_dir, ".ipc_secret")
    return secret_file


def get_ipc_exec_secret() -> str | None:
    """读取「已批准执行」通道的独立密钥 (F-01/XA-005, 2026-08-16).

    仅从环境变量 ``MT_IPC_EXEC_SECRET`` 读取 —— **不落文件、不自动生成**:
    该密钥只应存在于 Web Monitor 进程的环境 (经部署配置注入), AI Service
    进程环境不含它, 从而堵死「被攻陷 AI 进程伪造 human 触发已批准记录执行」
    的时点劫持通道 (execute_approved 帧须附以此密钥计算的 HMAC).
    未配置返回 None → 服务端回退连接级 source 钉死校验 (开发口径).
    """
    raw = os.environ.get("MT_IPC_EXEC_SECRET", "").strip()
    return raw or None


def _write_ipc_secret_file(secret_file: str, secret: str) -> bool:
    """原子写入 IPC 密钥文件（跨平台文件锁防止并发竞态）.

    使用锁文件 ``.lock`` 做原子互斥：
    - 获取锁成功 → 检查目标文件是否已有有效密钥 → 写入或重读
    - 获取锁失败 → 说明其他进程正在写入，短暂等待后读取已有密钥
      供调用方重读取得最终一致的密钥.

    V-05 修复 (2026-06-10): 递归重试改为循环重试，最多 3 次，防止栈溢出.
    """
    import time as _time

    lock_file = secret_file + ".lock"
    for _attempt in range(3):
        try:
            # 阶段 1: 获取排他锁 (O_CREAT|O_EXCL 在 POSIX+Windows 上均为原子操作)
            lock_fd = os.open(lock_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.write(lock_fd, _lock_identity_line().encode("ascii"))
            try:
                # 阶段 2: 检查目标文件是否已被其他进程先行写入
                if os.path.exists(secret_file) and os.path.getsize(secret_file) > 0:
                    # 已有有效密钥，解锁后返回 True 让调用方重读
                    return True

                # 阶段 3: 写入新密钥
                fd = os.open(secret_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(secret + "\n")
                    f.flush()
                    os.fsync(f.fileno())
            finally:
                os.close(lock_fd)
                with contextlib.suppress(OSError):
                    os.unlink(lock_file)
            # 写入成功
            logger.info(f"已生成 IPC 密钥文件 {secret_file}（chmod 600）")
            # P0-025: removed env write, use file-based secret - os.environ["MT_IPC_SECRET"] = secret
            return True
        except FileExistsError:
            # 锁文件已存在 → 判活后接管孤儿锁 (LV-B8-01: pid+create_time 双证,
            # 活持有者停顿 >30s 不再被误判孤儿; unlink 失败如实留痕 LV-B8-02)
            if _try_steal_stale_lock(lock_file):
                continue  # 重试循环而非递归
            _time.sleep(0.1)
            if os.path.exists(secret_file) and os.path.getsize(secret_file) > 0:
                return True
            # 未获取到锁且无有效密钥，继续循环重试
            continue
        except OSError as e:
            logger.warning(f"写入 IPC 密钥文件 {secret_file} 失败: {e}，回退至进程内环境变量")
            return False

    # 3 次重试后仍无法获取锁
    logger.warning(f"多次重试后仍无法获取锁写入 IPC 密钥文件 {secret_file}")
    return bool(os.path.exists(secret_file) and os.path.getsize(secret_file) > 0)


def compute_ipc_hmac(secret: str, challenge: str) -> str:
    """计算 IPC 握手 HMAC-SHA256 响应.

    Parameters
    ----------
    secret : str
        共享密钥
    challenge : str
        服务端发送的随机挑战字符串

    Returns
    -------
    str
        十六进制编码的 HMAC-SHA256 摘要
    """
    return hmac.new(
        secret.encode("utf-8"),
        challenge.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def generate_challenge() -> str:
    """生成随机挑战字符串（32 字节 hex = 64 字符）."""
    return os.urandom(32).hex()


def require_hmac_when_no_secret(env_name: str) -> bool:
    """无 IPC 密钥时判定是否仍强制 HMAC（把当前环境视为受保护/生产环境）。

    信任边界专项 (2026-09-15, F-4 单源化)：原 engine_server._require_hmac_when_no_secret
    与 ai_bridge._ai_require_hmac_when_no_secret 同语义双实现（违 authority_sources
    「禁同语义双实现」），现收口到本函数 —— Engine↔Web / HFT↔AI / HFT↔Worker
    三通道共用同一判定。

    安全契约：
    - ``env_name`` 命中生产白名单（PRODUCTION_ENV_NAMES）→ 恒返回 True
      （必须有密钥，无密钥则拒绝握手）；
    - ``MT_IPC_REQUIRE_HMAC`` 只能「收紧」（非生产环境额外强制 HMAC），
      **绝不能「放松」** —— 即便 MT_IPC_REQUIRE_HMAC=0 也不能把生产环境
      静默降级为无认证（fail-open）。
    """
    from .constants import PRODUCTION_ENV_NAMES

    env_is_production = (env_name or "").strip().lower() in PRODUCTION_ENV_NAMES
    return env_is_production or env_bool("MT_IPC_REQUIRE_HMAC", False)


def ack_type_of(req_type: str) -> str:
    """根据请求类型生成对应的 ack 类型字符串.

    例如 ``cmd_close_position`` → ``cmd_close_position_ack``
    ``req_snapshot`` → ``snapshot_data``（特例，为 schema 可读性保留）
    """
    if req_type == REQ_SNAPSHOT:
        return EVT_SNAPSHOT_DATA
    return req_type + ACK_SUFFIX


def new_message_id() -> str:
    """生成新的消息 ID（纳秒时间戳 + PID + 自增计数器，16 进制编码）.

    比 UUID4 快 100+ 倍（~30ns vs 3-10μs），进程内单调递增，
    结合时间高位 + PID 确保重启后不碰撞.
    """
    return f"{clock.monotonic_ns():x}-{os.getpid():x}-{next(_MSG_COUNTER):06x}"


_MSG_COUNTER = itertools.count()

_EVENT_SEQ_COUNTER = itertools.count(1)


def new_event_seq() -> int:
    return next(_EVENT_SEQ_COUNTER)


def reset_event_seq_counter() -> None:
    global _EVENT_SEQ_COUNTER
    _EVENT_SEQ_COUNTER = itertools.count(1)


def advance_event_seq_counter(max_seen: int) -> None:
    """audit v10 P0-1: 将全局 seq 计数器推到 max_seen 之后.

    用于 Engine 重启后回放 EventJournal 时,保证新事件 seq 与历史事件 seq
    全局唯一,避免"客户端按 last_seqs=9500 拉增量,新事件从 1 开始"导致
    重连客户端永久丢失重启后新事件.
    """
    global _EVENT_SEQ_COUNTER
    if max_seen < 0:
        raise ValueError(f"max_seen must be non-negative, got {max_seen}")
    # 不可变整型:itertools.count 一旦 next() 推进就无法回退,因此直接替换
    _EVENT_SEQ_COUNTER = itertools.count(max_seen + 1)


def new_trace_id() -> str:
    """P-21 修复：纯委托到 tracing.py 权威源.

    旧实现在此处独立生成 trace_id，与 tracing.py 的 ContextVar 传播脱节.
    现统一委托到 ``tracing.new_trace_id()``，保持向后兼容.
    ImportError fallback 仅在 tracing 模块完全不可用时触发（极端情况）.
    """
    from my_trader_pkg.common.tracing import new_trace_id as _new_trace_id

    return _new_trace_id()


def create_message(
    msg_type: str,
    payload: dict[str, Any] | None = None,
    *,
    message_id: str | None = None,
    trace_id: str | None = None,
    seq: int | None = None,
) -> dict[str, Any]:
    """构造一条符合协议的消息字典.

    Parameters
    ----------
    msg_type : str
        消息类型常量（见本模块 EVT_*/CMD_*/REQ_*）
    payload : dict, optional
        业务数据.默认空 dict.
    message_id : str, optional
        若提供则复用（用于 ack 关联请求）；否则调用 :func:`new_message_id` 生成
        纳秒级单调序列号（格式：``{monotonic_ns}:x-{pid}:x-{counter:06x}``）.
    trace_id : str, optional
        跨服务追踪 ID.Web 端收到 HTTP 请求时分配；Engine 写审计 / 关联订单
        事件时使用.未提供时新建一个.
    seq : int, optional
        事件序列号.Engine 侧自动附加，用于 Web 端间隙检测与增量重放.
        非事件类型消息（命令/ACK）可忽略.
    """
    if not msg_type or not isinstance(msg_type, str):
        raise ValueError(f"msg_type must be a non-empty string, got {msg_type!r}")
    msg: dict[str, Any] = {
        "ver": IPC_PROTOCOL_VERSION,
        "type": msg_type,
        "id": message_id or new_message_id(),
        "trace_id": trace_id or new_trace_id(),
        "ts": clock.wall_sec(),
        "payload": payload or {},
    }
    if seq is not None:
        msg["seq"] = seq
    IPC_SCHEMA_REGISTRY.validate("ipc.envelope", msg, version=IPC_PROTOCOL_VERSION)
    return msg


def encode_frame(msg: dict[str, Any], *, fmt: str | None = None) -> bytes:
    """将一条消息编码为帧字节串.

    线格式（WIRE_VERSION=2）::

        ┌──────────┬─────────────────┬─────────────────────────────┬──────────┐
        │ 1B ver   │ 4B BE uint32    │  N bytes payload            │ 4B CRC32 │
        │(=WIRE_VERSION)│ (= payload len) │                             │          │
        └──────────┴─────────────────┴─────────────────────────────┴──────────┘

    根据 :data:`_SERIALIZATION_FORMAT` 选择序列化引擎：
    - ``"json"``：JSON（orjson 优先，回退 json）
    - ``"msgpack"``：MsgPack（二进制紧凑编码，typ. 200-400ns）

    P6 优化：使用 thread-local bytearray 避免 struct.pack 重复分配 4B bytes 对象.

    Parameters
    ----------
    msg : dict[str, Any]
        消息字典.
    fmt : str | None
        显式指定序列化格式（``"json"`` 或 ``"msgpack"``）。
        为 None 时使用全局 :func:`get_format_name` 设定的格式。

    Raises
    ------
    ValueError
        编码后负载超过 :data:`MAX_FRAME_SIZE`，或内容不可序列化.
    """
    active_fmt = fmt or get_format_name()
    if active_fmt == "msgpack" and HAS_MSGPACK:
        try:
            body = _msgpack_dumps(msg)
        except (TypeError, ValueError) as e:
            raise ValueError(f"payload not MsgPack serializable: {e}") from e
        if len(body) > MAX_FRAME_SIZE:
            raise ValueError(f"encoded frame too large: {len(body)} > {MAX_FRAME_SIZE}")
        crc = zlib.crc32(body) & 0xFFFFFFFF
        buf = getattr(_local_buf, "header", None)
        if buf is None:
            buf = bytearray(9)  # 1B version + 4B length + 4B CRC (header part)
            _local_buf.header = buf
        buf[0] = _WIRE_VERSION
        struct.pack_into(">I", buf, 1, len(body))
        struct.pack_into(">I", buf, 5, crc)
        return bytes(buf[:5]) + body + bytes(buf[5:9])

    try:
        body = _json_dumps(msg)
    except (TypeError, ValueError) as e:
        raise ValueError(f"payload not JSON serializable: {e}") from e
    if len(body) > MAX_FRAME_SIZE:
        raise ValueError(f"encoded frame too large: {len(body)} > {MAX_FRAME_SIZE}")

    crc = zlib.crc32(body) & 0xFFFFFFFF
    buf = getattr(_local_buf, "header", None)
    if buf is None:
        buf = bytearray(9)
        _local_buf.header = buf
    buf[0] = _WIRE_VERSION
    struct.pack_into(">I", buf, 1, len(body))
    struct.pack_into(">I", buf, 5, crc)
    return bytes(buf[:5]) + body + bytes(buf[5:9])


# P6: thread-local 4-byte header buffer 复用
_local_buf = threading.local()


async def read_frame(reader: asyncio.StreamReader) -> dict[str, Any] | None:
    """从 asyncio StreamReader 读取一帧并反序列化为消息字典.

    帧格式（WIRE_VERSION=2）::

        ┌──────────┬─────────────────┬─────────────────────────────┬──────────┐
        │ 1B ver   │ 4B BE uint32    │  N bytes payload            │ 4B CRC32 │
        │(=WIRE_VERSION)│ (= payload len) │                             │          │
        └──────────┴─────────────────┴─────────────────────────────┴──────────┘

    自动检测序列化格式：
    - 首字节 ``{`` (0x7B)：视为 JSON
    - 首字节为 MsgPack fixmap/array 前缀：视为 MsgPack

    Returns
    -------
    dict or None
        完整消息.对端优雅关闭或读到 EOF 时返回 ``None``.

    Raises
    ------
    asyncio.IncompleteReadError
        读到部分字节后对端断开.
    ValueError
        帧长声明超过 :data:`MAX_FRAME_SIZE`，帧格式版本不兼容，CRC32 校验失败，
        或解析失败.
    """
    # 1. 读取 1 字节帧格式版本号
    try:
        ver_byte = await reader.readexactly(1)
    except asyncio.IncompleteReadError as e:
        if len(e.partial) == 0:
            return None
        raise

    wire_ver = ver_byte[0]
    if wire_ver < _MIN_WIRE_VERSION:
        raise ValueError(
            f"wire format version {wire_ver} is too old, "
            f"minimum required: {_MIN_WIRE_VERSION}. "
            f"Please upgrade the peer."
        )
    if wire_ver > _WIRE_VERSION:
        raise ValueError(
            f"wire format version {wire_ver} is not supported, "
            f"server version: {_WIRE_VERSION}. "
            f"Please upgrade this process or downgrade the peer."
        )

    # 2. 读取 4 字节 payload 长度
    try:
        header = await reader.readexactly(4)
    except asyncio.IncompleteReadError as e:
        if len(e.partial) == 0:
            return None
        raise

    (length,) = struct.unpack(">I", header)
    if length == 0:
        # 二次审计 (R4-audit2) 反馈: 全代码库没有任何位置发送 length=0
        # 的帧 — heartbeat 用 create_message(EVT_HEARTBEAT, {}), 序列化
        # 后含 type/ver, 长度 > 0. 协议 v2 文档上 "空 payload" 是边缘
        # 情况, 实际从未出现. 把 length=0 视为 EOF 与上游
        # `if frame is None: break` 契约一致; 若改为返回 {}, 4 个调用
        # 路径 (engine_server/strategy_server/strategy_client/web_client)
        # 都会把空 dict 派发出去, 触发 idem_cache 污染 / "未注册处理器"
        # 警告 等回归. 因此回退: length=0 → EOF, 维持原契约.
        return None
    if length > MAX_FRAME_SIZE:
        raise ValueError(f"frame size {length} exceeds limit {MAX_FRAME_SIZE}")

    # 3. 读取 payload
    body = await reader.readexactly(length)

    # 4. 读取 4 字节 CRC32 校验和
    try:
        crc_bytes = await reader.readexactly(4)
    except asyncio.IncompleteReadError as e:
        raise ValueError(
            f"incomplete frame: missing CRC32 trailer (got {len(e.partial)} bytes, expected 4)"
        ) from e

    (expected_crc,) = struct.unpack(">I", crc_bytes)
    actual_crc = zlib.crc32(body) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        logger.warning(
            "IPC 帧 CRC32 校验失败: expected=0x%08X actual=0x%08X, payload 长度=%d, 帧已丢弃",
            expected_crc,
            actual_crc,
            length,
        )
        raise ValueError(f"CRC32 mismatch: expected 0x{expected_crc:08X}, got 0x{actual_crc:08X}")

    # 5. 反序列化 payload
    if HAS_MSGPACK and _is_msgpack_frame(body):
        try:
            msg = _msgpack_loads(body)
        except (ValueError, TypeError) as e:
            raise ValueError(f"invalid MsgPack payload: {e}") from e
        if not isinstance(msg, dict):
            raise ValueError(f"message must be a dict, got {type(msg).__name__}")
        msg_ver = msg.get("ver")
        if msg_ver is None:
            raise ValueError("IPC message missing required 'ver' field")
        ver_ok, ver_msg = check_protocol_version(msg_ver)
        if not ver_ok:
            raise ValueError(f"IPC protocol version incompatible: {ver_msg}")
        if "type" not in msg or not msg["type"]:
            raise ValueError("IPC message missing required 'type' field")
        return msg

    try:
        msg = json_loads(body)
    except ValueError as e:
        raise ValueError(f"invalid JSON payload: {e}") from e
    if not isinstance(msg, dict):
        raise ValueError(f"message must be a JSON object, got {type(msg).__name__}")
    msg_ver = msg.get("ver")
    if msg_ver is None:
        raise ValueError("IPC message missing required 'ver' field")
    ver_ok, ver_msg = check_protocol_version(msg_ver)
    if not ver_ok:
        raise ValueError(f"IPC protocol version incompatible: {ver_msg}")
    if "type" not in msg or not msg["type"]:
        raise ValueError("IPC message missing required 'type' field")
    return msg


async def write_frame(writer: asyncio.StreamWriter, msg: dict[str, Any]) -> None:
    """向 asyncio StreamWriter 写入一帧并 drain.

    对端已关闭时会抛 ``ConnectionError``，调用方应捕获并清理.
    """
    writer.write(encode_frame(msg))
    await writer.drain()


def decode_frame(frame: bytes) -> dict[str, Any] | None:
    """将已编码的帧字节串反序列化为消息字典（同步版本）.

    自动检测 JSON / MsgPack 格式.用于 EventJournal 回放、审计日志解析等
    非网络 I/O 场景.不做 ver 校验（回放时版本语义已由存储侧保证）.
    """
    if HAS_MSGPACK and _is_msgpack_frame(frame):
        try:
            msg = _msgpack_loads(frame)
        except (ValueError, TypeError):
            return None
        if not isinstance(msg, dict):
            return None
        return msg
    try:
        msg = json_loads(frame)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(msg, dict):
        return None
    return msg


def frame_from_bytes(data: bytes) -> dict[str, Any] | None:
    """从带帧头版本号 + 4B 长度前缀 + CRC32 帧尾的帧字节中解析消息字典.

    帧格式（WIRE_VERSION=2）::

        1B ver + 4B length + N bytes payload + 4B CRC32
    """
    if len(data) < 9:  # 1 + 4 + 4 最小帧长度（空 payload）
        return None
    wire_ver = data[0]
    if wire_ver < _MIN_WIRE_VERSION or wire_ver > _WIRE_VERSION:
        return None
    frame_len = struct.unpack(">I", data[1:5])[0]
    if frame_len == 0 or frame_len > MAX_FRAME_SIZE:
        return None
    payload_end = 5 + frame_len
    crc_end = payload_end + 4
    if len(data) < crc_end:
        return None
    # 校验 CRC32
    expected_crc = struct.unpack(">I", data[payload_end:crc_end])[0]
    actual_crc = zlib.crc32(data[5:payload_end]) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        logger.warning(
            "frame_from_bytes: CRC32 校验失败 expected=0x%08X actual=0x%08X",
            expected_crc,
            actual_crc,
        )
        return None
    return decode_frame(data[5:payload_end])


# audit/#Trae-20260621 BUG-001: 关键事件类型集合 —— 这些事件进入独立缓冲,
# 不参与主缓冲 FIFO 竞争, 防止行情 burst 把风控告警挤出导致重连客户端监控盲区.
_CRITICAL_EVENT_TYPES: frozenset[str] = frozenset({"alert"})


class EventBuffer:
    """事件环形缓冲区，用于增量重放.

    存储最近 N 条事件的 (event_type, frame_bytes, seq) 三元组,
    在 Web 重连时从中找出 seq > last_seq 的事件进行增量重放.

    audit v10 P1-2: 维护 per-event_type 的 (deque of (frame, seq)),
    避免 events_since_for 在大缓冲区上 O(N) 全扫. 索引随 _buf 同步滚动:
    每次 append 时, 若 _buf 即将弹出最旧元素, 同步弹出 _by_type[old_type]
    的最旧元素(因 seq 单调递增, 最旧必是 deque 首元素). 这样 _by_type
    与 _buf 严格保持一致, 不需要 dirty/rebuild 机制.

    audit/#Trae-20260621 BUG-001: 关键事件(EVT_ALERT)进入独立 _critical_buf,
    不参与主缓冲 FIFO 竞争. 行情 burst 占满 _buf 时不会挤出关键告警,
    重连客户端可正常获取. _by_type 索引同时覆盖两个缓冲.
    """

    def __init__(self, maxlen: int = 2000) -> None:
        self._buf: deque[tuple[str, bytes, int]] = deque(maxlen=maxlen)
        # audit v10 P1-2: 按 event_type 维护的次级索引(单调递增 seq)
        self._by_type: dict[str, deque[tuple[bytes, int]]] = {}
        # audit/#Trae-20260621 BUG-001: 关键事件独立缓冲, 不被行情 burst 挤出
        self._critical_buf: deque[tuple[str, bytes, int]] = deque(maxlen=maxlen)

    def _evict_oldest_if_full(self, target: deque[tuple[str, bytes, int]]) -> None:
        """若 target 缓冲满, 弹出最旧元素并同步 _by_type 索引."""
        if target.maxlen is not None and len(target) == target.maxlen:
            old_et, _, _ = target[0]
            old_typed = self._by_type.get(old_et)
            if old_typed is not None:
                if len(old_typed) == 1:
                    self._by_type.pop(old_et, None)
                else:
                    old_typed.popleft()

    def append(self, event_type: str, frame: bytes, seq: int) -> None:
        is_critical = event_type in _CRITICAL_EVENT_TYPES
        # 关键事件进独立缓冲, 非关键事件进主缓冲(各自独立 maxlen 淘汰)
        target = self._critical_buf if is_critical else self._buf
        self._evict_oldest_if_full(target)
        target.append((event_type, frame, seq))
        typed = self._by_type.get(event_type)
        if typed is None:
            self._by_type[event_type] = deque([(frame, seq)])
        else:
            typed.append((frame, seq))

    def events_since(self, last_seqs: dict[str, int]) -> list[tuple[str, bytes]]:
        """返回所有 seq > last_seqs[event_type] 的事件帧列表.

        按原始发送顺序(seq 单调递增)排列.若某 event_type 不在 last_seqs 中,
        则默认 last_seq=0(返回该类型所有已缓冲事件).

        audit/#Trae-20260621 BUG-001: 合并主缓冲与关键缓冲, 按 seq 排序
        以保持原始发送顺序(关键事件与非关键事件在时间上交错).
        """
        merged: list[tuple[int, str, bytes]] = []
        for event_type, frame, seq in self._buf:
            last = last_seqs.get(event_type, 0)
            if seq > last:
                merged.append((seq, event_type, frame))
        for event_type, frame, seq in self._critical_buf:
            last = last_seqs.get(event_type, 0)
            if seq > last:
                merged.append((seq, event_type, frame))
        merged.sort(key=lambda x: x[0])
        return [(et, frame) for _, et, frame in merged]

    def events_since_for(self, event_type: str, last_seq: int) -> list[bytes]:
        """audit v10 P1-2: 单类型过滤, 避免 O(N) 全扫.

        返回 seq > last_seq 的 frames 列表(按原顺序).
        _by_type 索引同时覆盖主缓冲与关键缓冲, 无需修改.
        """
        typed = self._by_type.get(event_type)
        if typed is None:
            return []
        return [frame for frame, seq in typed if seq > last_seq]

    def __len__(self) -> int:
        return len(self._buf) + len(self._critical_buf)
