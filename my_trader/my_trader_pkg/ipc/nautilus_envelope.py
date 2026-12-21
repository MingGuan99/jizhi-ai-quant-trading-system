"""NautilusTrader MsgPack envelope 对齐适配层.

实现 HX IPC 消息 ↔ NautilusTrader MessageBus 消息的双向零格式转换.

设计目标
--------
1. **零格式转换**: 两侧都使用 MsgPack 二进制编码,无需 JSON↔MsgPack 互转.
2. **双向全保真**: HX→NT 和 NT→HX 两个方向均保留全部字段,无信息丢失.
3. **自动检测**: ``is_nautilus_envelope`` 通过 MsgPack 首字节自动区分 NT/HX 格式.
4. **无依赖 NT 运行时**: 适配层仅做 dict↔dict 映射,不 import nautilus_trader 的 Rust
   扩展; 仅在测试中作为可选依赖验证互通性.

Envelope 结构对照
-----------------

HX IPC Message (MsgPack dict)            NautilusTrader Message (MsgPack dict)
┌──────────────────────────────┐        ┌──────────────────────────────────┐
│ ver: int        (协议版本)    │        │ nt_type: str    (类名字符串)     │
│ type: str       (消息类型)    │ ◄══════│ nt_id: str      (UUID4)          │
│ id: str         (monotonic)   │        │ ts_init: int    (ns uint64)      │
│ trace_id: str                 │        │ ts_event: int   (ns uint64)      │
│ ts: float       (wall_sec)    │        │ ...business fields (flat)...     │
│ payload: dict                 │        └──────────────────────────────────┘
│ seq?: int                     │
└──────────────────────────────┘

字段映射规则
-----------

HX → NT:
  ``type``                     → ``nt_type``
  ``id``                       → ``nt_id``
  ``ts`` (float sec)           → ``ts_init`` (int ns, *1e9)
  ``ts`` (float sec)           → ``ts_event`` = ts_init (无事件源时同值)
  ``trace_id``                 → ``hx_trace_id`` (保留在定制字段)
  ``payload`` 内字段            → 提升到 NT dict 顶层 (flat)
  ``payload["ts_event"]``      → ``ts_event`` (若有,覆盖 ts 派生值)
  ``ver``, ``seq``             → ``hx_ver``, ``hx_seq`` (保留在定制字段)

NT → HX:
  ``nt_type``                  → ``type``
  ``nt_id``                    → ``id``
  ``ts_init`` (int ns)         → ``ts`` (float sec, /1e9)
  ``hx_ver`` / ``hx_seq``      → ``ver`` / ``seq``
  ``hx_trace_id``              → ``trace_id``
  其余所有非元字段              → 收入 ``payload`` dict

元字段识别
----------
NT dict 中以 ``nt_`` 或 ``hx_`` 开头的键视为元字段,不放入 payload.
``id`` / ``ts_init`` / ``ts_event`` 也视为 NT 元字段.

增补策略
--------
NT→HX 方向:
  - 若无 ``nt_id`` → 自动生成 ``new_message_id()``
  - 若无 ``ts_init`` → 使用 ``time.time()``
  - 若无 ``nt_type`` → 使用 "unknown_nt_event"
"""

from __future__ import annotations

import logging
import math
import time
from typing import Any

from my_trader_pkg.common.serialization import (
    is_msgpack_frame as _is_msgpack_frame,
)
from my_trader_pkg.common.serialization import (
    msgpack_dumps as _msgpack_dumps,
)
from my_trader_pkg.common.serialization import (
    msgpack_loads as _msgpack_loads,
)

from .messages import (
    IPC_PROTOCOL_VERSION,
    new_message_id,
    new_trace_id,
)

# ── MsgPack fixmap 首字节范围 (0x80-0x8F for fixmap 0-15 entries) ──
# 用于快速区分 NT MsgPack dict 与 JSON 文本.
_MSGPACK_FIXMAP_LO: int = 0x80
_MSGPACK_FIXMAP_HI: int = 0x8F


# ──────────────────────────────────────────────────────────────────
# 元字段集合
#
# F-20 阶段 2 评估结论(2026-05-07):
# 本文件的 frozenset 都是**协议层元字段**(信封头 — 类型标识、序列号、
# trace_id 等), 与 ``ipc/wire_schema.py`` 的 ``*_WIRE_FIELDS`` (信封体业务
# 字段如 instrument_id / price / quantity) 不在同一抽象层级. **不合并**:
# - 元字段控制协议路由/版本/审计追踪(本文件)
# - 业务字段是 payload 的 schema(wire_schema.py)
# 强行合并会模糊"协议头 vs payload"的边界, 反而增加复杂度.
#
# 阶段 2 实际产出: 文档边界澄清 + 不迁移. 见
# docs/audit-archive/F20_IPC_Protocol_Unification_Blueprint.md §5.
# ──────────────────────────────────────────────────────────────────

_NT_META_KEYS: frozenset[str] = frozenset(
    {
        "nt_type",
        "nt_id",
        "ts_init",
        "ts_event",
    }
)

_HX_META_KEYS: frozenset[str] = frozenset(
    {
        "ver",
        "type",
        "id",
        "trace_id",
        "ts",
        "payload",
        "seq",
    }
)

_NAUTILUS_RESERVED_KEYS: frozenset[str] = frozenset(
    {
        "nt_type",
        "nt_id",
        "ts_init",
        "ts_event",
        "hx_ver",
        "hx_seq",
        "hx_trace_id",
    }
)


def _is_nt_meta_key(key: str) -> bool:
    """判断一个键是否为 NT 元字段."""
    return key in _NT_META_KEYS or key.startswith(("nt_", "hx_"))


# ──────────────────────────────────────────────────────────────────
# 格式检测
# ──────────────────────────────────────────────────────────────────


def is_nautilus_envelope(data: bytes) -> bool:
    """检测 MsgPack 帧是否为 NautilusTrader envelope 格式.

    通过检查解码后 dict 中是否包含 NT 元字段 (``nt_type`` / ``ts_init``)
    来区分. 若解码失败或缺少关键字段,返回 False.

    注意: 本函数仅用于自动检测; 消费者可显式指定格式跳过本检查.
    """
    if not data:
        return False
    # 快速路径: 如果是 JSON 文本, 肯定不是 NT MsgPack envelope
    first = data[0]
    if first == 0x7B:  # '{'
        return False
    if not _is_msgpack_frame(data):
        return False
    try:
        obj = _msgpack_loads(data)
    except (ValueError, TypeError, RuntimeError):
        return False
    if not isinstance(obj, dict):
        return False
    return "nt_type" in obj or "ts_init" in obj


# ──────────────────────────────────────────────────────────────────
# HX → NT
# ──────────────────────────────────────────────────────────────────


def to_nautilus_dict(hx_msg: dict[str, Any]) -> dict[str, Any]:
    """将 HX IPC 消息 dict 转换为 NautilusTrader 兼容的 MsgPack dict.

    映射规则见模块文档.所有字段无损保留:
      - 元字段以 ``nt_`` / ``hx_`` 前缀放入 NT dict
      - payload 内字段提升到 NT dict 顶层
      - 时间戳从 float 秒转为 int 纳秒
    """
    nt: dict[str, Any] = {}

    # 核心映射
    nt["nt_type"] = hx_msg.get("type", "unknown_hx_message")
    nt["nt_id"] = hx_msg.get("id", "")

    # G-006: ts 非法 (str/None 等) 时 float() 会抛 ValueError/TypeError 上抛,
    # 击穿调用方 —— 归一化失败回退当前时间并留痕。
    # F-3426-04: nan/inf 是 float() 的合法转换, 但 int(nan*1e9) 抛 ValueError/
    # int(inf*1e9) 抛 OverflowError —— 同样必须回退, 不得击穿调用方。
    ts_raw = hx_msg.get("ts", 0.0)
    try:
        ts_sec = float(ts_raw)
    except (TypeError, ValueError):
        _log = logging.getLogger(__name__)
        _log.warning("to_nautilus_dict: ts=%r 非法，回退当前时间", ts_raw)
        ts_sec = time.time()
    if not math.isfinite(ts_sec):
        logging.getLogger(__name__).warning(
            "to_nautilus_dict: ts=%r 非有限值（nan/inf），回退当前时间", ts_raw
        )
        ts_sec = time.time()
    _ts_product = ts_sec * 1_000_000_000
    if not math.isfinite(_ts_product):
        # NE-01 (24h 审计): 超大有界浮点 (如 1e300) 乘积溢出 float 上限,
        # int(inf) 抛 OverflowError 击穿调用方 —— 与 nan/inf 同口径回退。
        logging.getLogger(__name__).warning(
            "to_nautilus_dict: ts=%r 乘积溢出（超出 ns 表示范围），回退当前时间", ts_raw
        )
        ts_sec = time.time()
        _ts_product = ts_sec * 1_000_000_000
    ts_ns = int(_ts_product)
    nt["ts_init"] = ts_ns

    # ts_event: 优先取 payload 中的 ts_event, 否则用 ts_init
    payload = hx_msg.get("payload", {})
    # MsgPack 可编码 bytes key, 但 NT envelope 字段名恒为 str —— 非 str key 会在
    # 下方 _is_nt_meta_key 前缀匹配抛 TypeError, 逃逸 encode 自身的 ValueError
    # 契约（且产出的帧 decode 侧同样拒绝）。与 decode 侧守卫对称 fail-closed;
    # 生产 HX 消息 key 恒为 str, 不受影响（2026-08-15, 随 crash-4741992e 闭环）。
    if not all(isinstance(k, str) for k in hx_msg) or (
        isinstance(payload, dict) and not all(isinstance(k, str) for k in payload)
    ):
        raise ValueError("HX message keys must be str")
    if isinstance(payload, dict) and "ts_event" in payload:
        try:
            nt["ts_event"] = int(payload["ts_event"])
        except (ValueError, TypeError):
            nt["ts_event"] = ts_ns
    else:
        nt["ts_event"] = ts_ns

    # 保留定制元字段
    # I-01 修复 (2026-06-11): to_nautilus_dict 中增加 ver 校验
    ver_raw = hx_msg.get("ver", IPC_PROTOCOL_VERSION)
    _log = logging.getLogger(__name__)
    try:
        ver_int = int(ver_raw)
    except (TypeError, ValueError):
        _log.warning(
            "to_nautilus_dict: ver=%r 非整数，使用当前版本 %d", ver_raw, IPC_PROTOCOL_VERSION
        )
        ver_int = IPC_PROTOCOL_VERSION
    nt["hx_ver"] = ver_int
    if "seq" in hx_msg:
        nt["hx_seq"] = hx_msg["seq"]
    trace_id = hx_msg.get("trace_id", "")
    if trace_id:
        nt["hx_trace_id"] = trace_id

    # payload 字段提升到 NT dict 顶层
    if isinstance(payload, dict):
        for k, v in payload.items():
            if _is_nt_meta_key(k):
                # G-006: 命中 nt_/hx_ 元字段前缀的业务键被丢弃时必须留痕, 不得静默丢数据
                logging.getLogger(__name__).warning(
                    "to_nautilus_dict: payload 键 %r 命中 nt_/hx_ 元字段前缀，已被丢弃", k
                )
                continue
            nt[k] = v

    return nt


def encode_nautilus(hx_msg: dict[str, Any]) -> bytes:
    """完整 HX→NT 编码链: HX dict → NT dict → MsgPack bytes.

    Raises
    ------
    ValueError
        若 msgpack 库不可用, 消息 / payload 含非 str key, 或 payload 中有不可序列化的类型.
    """
    nt_dict = to_nautilus_dict(hx_msg)
    return _msgpack_dumps(nt_dict)


# ──────────────────────────────────────────────────────────────────
# NT → HX
# ──────────────────────────────────────────────────────────────────


def from_nautilus_dict(nt_msg: dict[str, Any]) -> dict[str, Any]:
    """将 NautilusTrader MsgPack dict 转换为 HX IPC 消息 dict.

    映射规则见模块文档.反向无损恢复:
      - ``nt_type`` → ``type``
      - ``nt_id`` → ``id``
      - ``ts_init`` (ns) → ``ts`` (float sec)
      - ``hx_*`` 前缀字段恢复到对应 HX 元字段
      - 其余非元字段收入 ``payload``
    """
    hx: dict[str, Any] = {}

    # 核心映射
    hx["type"] = nt_msg.get("nt_type", "unknown_nt_event")
    nt_id = nt_msg.get("nt_id", "")
    hx["id"] = str(nt_id) if nt_id else new_message_id()

    ts_init_raw = nt_msg.get("ts_init")
    if ts_init_raw is not None and ts_init_raw != 0:
        try:
            hx["ts"] = float(int(ts_init_raw)) / 1_000_000_000.0
        except (ValueError, TypeError):
            hx["ts"] = time.time()
    else:
        hx["ts"] = time.time()

    # 恢复定制元字段
    # I-P1-03 修复:校验 ver 字段兼容性,防止协议降级攻击
    # I-01 修复 (2026-06-11): 缺失 hx_ver 时打 warning
    has_hx_ver = "hx_ver" in nt_msg
    ver_raw = nt_msg.get("hx_ver", IPC_PROTOCOL_VERSION)
    _log = logging.getLogger(__name__)
    if not has_hx_ver:
        _log.warning(
            "from_nautilus_dict: NT 消息缺失 hx_ver 字段，使用当前版本 %d 兜底",
            IPC_PROTOCOL_VERSION,
        )
    try:
        ver_int = int(ver_raw)
    except (TypeError, ValueError):
        _log.warning(
            "from_nautilus_dict: ver=%r 非整数，使用当前版本 %d", ver_raw, IPC_PROTOCOL_VERSION
        )
        ver_int = IPC_PROTOCOL_VERSION
    if ver_int > IPC_PROTOCOL_VERSION:
        _log.warning(
            "from_nautilus_dict: ver=%d > 当前 %d，可能不兼容",
            ver_int,
            IPC_PROTOCOL_VERSION,
        )
    if ver_int < IPC_PROTOCOL_VERSION - 1:
        _log.warning(
            "from_nautilus_dict: ver=%d 过旧(当前 %d)，协议可能不兼容",
            ver_int,
            IPC_PROTOCOL_VERSION,
        )
    hx["ver"] = ver_int
    if "hx_seq" in nt_msg:
        hx["seq"] = nt_msg["hx_seq"]
    hx["trace_id"] = nt_msg.get("hx_trace_id", new_trace_id())

    # 剩余字段 → payload
    payload: dict[str, Any] = {}
    for k, v in nt_msg.items():
        if k in _NAUTILUS_RESERVED_KEYS or k in _NT_META_KEYS:
            continue
        if k.startswith(("nt_", "hx_")):
            continue
        payload[k] = v
    hx["payload"] = payload

    return hx


def decode_nautilus(data: bytes) -> dict[str, Any]:
    """完整 NT→HX 解码链: MsgPack bytes → NT dict → HX dict.

    Raises
    ------
    ValueError
        若 msgpack 库不可用或数据不是有效的 MsgPack dict.
    """
    try:
        obj = _msgpack_loads(data)
    except (ValueError, TypeError, RuntimeError) as e:
        raise ValueError(f"invalid NautilusTrader MsgPack envelope: {e}") from e
    if not isinstance(obj, dict):
        raise ValueError(f"expected MsgPack dict, got {type(obj).__name__}")
    # MsgPack 允许 bytes key（strict_map_key 不拦）, 而 NT envelope 字段名恒为 str;
    # 非 str key 若放行, from_nautilus_dict 的前缀匹配会抛 TypeError,
    # 逃逸「decode 只抛 ValueError」入口契约（atheris crash-4741992e, 2026-08-15）。
    if not all(isinstance(k, str) for k in obj):
        raise ValueError("NT envelope MsgPack keys must be str")
    return from_nautilus_dict(obj)


# ──────────────────────────────────────────────────────────────────
# 便捷方法: 内联 read_frame 风格解码
# ──────────────────────────────────────────────────────────────────


def decode_frame_auto(data: bytes, *, prefer: str | None = None) -> dict[str, Any]:
    """自动检测帧格式并解码为 HX IPC 消息 dict.

    识别顺序:
      1. 若 ``prefer="nautilus"`` → 按 NT envelope 解码
      2. 若 ``prefer="hx"`` → 按 HX IPC 帧解码 (4B length prefix + MsgPack body)
      3. 自动检测: 无 4B prefix 且为 NT envelope → NT 解码; 其余 → HX 解码

    Parameters
    ----------
    data : bytes
        帧字节.I/O 层已剥离长度前缀, 此处接收裸 payload.
    prefer : str or None
        显式指定解码格式: ``"nautilus"`` 或 ``"hx"``. None 为自动检测.
    """
    if prefer == "nautilus":
        return decode_nautilus(data)
    if prefer == "hx":
        from .messages import decode_frame

        result = decode_frame(data)
        if result is None:
            raise ValueError("failed to decode HX IPC frame")
        return result
    # 自动检测
    if is_nautilus_envelope(data):
        return decode_nautilus(data)
    from .messages import decode_frame

    result = decode_frame(data)
    if result is None:
        raise ValueError("failed to decode frame (unknown format)")
    return result


# ──────────────────────────────────────────────────────────────────
# 批处理辅助
# ──────────────────────────────────────────────────────────────────


def batch_to_nautilus(messages: list[dict[str, Any]]) -> list[bytes]:
    """批量将 HX 消息编码为 NT MsgPack bytes 列表."""
    return [encode_nautilus(m) for m in messages]


def batch_from_nautilus(data_list: list[bytes]) -> list[dict[str, Any]]:
    """批量将 NT MsgPack bytes 解码为 HX 消息列表."""
    return [decode_nautilus(d) for d in data_list]


__all__ = [
    "batch_from_nautilus",
    "batch_to_nautilus",
    "decode_frame_auto",
    "decode_nautilus",
    "encode_nautilus",
    "from_nautilus_dict",
    "is_nautilus_envelope",
    "to_nautilus_dict",
]
