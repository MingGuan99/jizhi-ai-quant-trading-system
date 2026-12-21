"""统一序列化接口

消除 ``ipc/messages.py`` 中 JSON / MsgPack 双模切换的裸实现，
提供一层薄抽象 ``SerializationFormat``，让整个 IPC 层通过此接口统一访问。

使用方式::

    from my_trader_pkg.common.serialization import get_format, set_format, JsonFormat, MsgPackFormat

    fmt = get_format()
    data = fmt.dumps({"type": "QUOTE", "price": 10.5})
    obj = fmt.loads(data)

保持与 ``ipc/messages.py`` 现有 API 的 100% 向后兼容.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Protocol

from my_trader_pkg.env_utils import env_str

logger = logging.getLogger(__name__)


class SerializationFormat(Protocol):
    """序列化格式抽象协议."""

    def dumps(self, obj: Any) -> bytes: ...
    def loads(self, data: bytes) -> Any: ...
    @property
    def name(self) -> str: ...
    @property
    def content_type(self) -> str: ...
    def is_binary_frame(self, data: bytes) -> bool: ...


# ── JSON 实现 ──────────────────────────────────────────────────


# P1-3 修复 (2026-06-12): 注入自定义 default 编码器处理 Decimal/NaN/Inf，
# 防止 IPC 消息中含 Decimal 时序列化崩溃（orjson.dumps 遇 Decimal 抛 TypeError）。
# NaN/Inf 转为 None (null)，Decimal 转为 float，保障序列化健壮性。
def _safe_json_default(obj: Any) -> Any:
    """JSON 编码器 fallback：Decimal NaN/Inf → None, Decimal 正常值 → float."""
    from decimal import Decimal as _Decimal

    if isinstance(obj, _Decimal):
        # Decimal NaN/Inf 不能转为 float 再交给 JSON 编码器：
        # stdlib json.dumps 不对 float 调用 default 回调（float 是原生类型），
        # 所以 float('inf') 会直接输出 Infinity（非法 JSON）。
        # 必须在此处拦截，直接返回 None。
        if obj.is_nan() or obj.is_infinite():
            return None
        return float(obj)
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


_orjson: Any
try:
    import orjson as _orjson

    def _reject_non_finite_tree(obj: Any) -> None:
        """CMNB-01 (anchor-wave3): orjson 分支的 float NaN/±inf 前置扫描.

        债-27 的 allow_nan=False 只落在 stdlib 回退分支（非生产路径）——生产
        姿态（orjson 已装）下 float('nan') 被**静默序列化为 null**（无异常无
        日志），与 loads 侧 parse_constant 拒收不对称。此处显式拒收 float
        非有限值（ValueError），两分支核心承诺对齐为「拒收」。
        注：Decimal NaN/Inf 不在此拒（`_safe_json_default` 契约 = 转 None，
        由 default 回调处理；债-27 钉子显式锁定该语义）。
        """
        import math as _math

        stack: list[Any] = [obj]
        while stack:
            cur = stack.pop()
            if isinstance(cur, float):
                if not _math.isfinite(cur):
                    raise ValueError(
                        f"JSON 序列化拒绝非法浮点: {cur!r}（NaN/Infinity 不得静默换值）"
                    )
            elif isinstance(cur, dict):
                stack.extend(cur.keys())
                stack.extend(cur.values())
            elif isinstance(cur, (list, tuple)):
                stack.extend(cur)

    def _json_fast_dumps(obj: Any) -> bytes:
        _reject_non_finite_tree(obj)
        return _orjson.dumps(obj, default=_safe_json_default)

    _HAS_ORJSON = True
except ImportError:
    _orjson = None
    _HAS_ORJSON = False

    def _json_fast_dumps(obj: Any) -> bytes:
        return json.dumps(
            obj,
            ensure_ascii=False,
            separators=(",", ":"),
            default=_safe_json_default,
            # 债-27 (2026-09-14): 与 loads 侧 parse_constant 拒收对称 ——
            # 不加 allow_nan=False 会把 float('nan') 直出非法 JSON NaN, 自产自不消。
            allow_nan=False,
        ).encode("utf-8")


def _reject_nan_inf(constant: str) -> None:
    """拒绝 NaN / Infinity 反序列化，防止序列化投毒传播."""
    raise ValueError(f"JSON 中包含非法浮点常量: {constant!r}，已拒绝反序列化")


class JsonFormat:
    """JSON (orjson 优先) 序列化."""

    def dumps(self, obj: Any) -> bytes:
        return _json_fast_dumps(obj)

    def loads(self, data: bytes) -> Any:
        if _orjson is not None:
            return _orjson.loads(data)
        return json.loads(data, parse_constant=_reject_nan_inf)

    @property
    def name(self) -> str:
        return "json"

    @property
    def content_type(self) -> str:
        return "application/json"

    def is_binary_frame(self, data: bytes) -> bool:
        return bool(data) and data[0] == 0x7B


# ── MsgPack 实现 ───────────────────────────────────────────────

try:
    import msgpack as _msgpack

    _HAS_MSGPACK = True
except ImportError:
    _msgpack = None
    _HAS_MSGPACK = False


class MsgPackFormat:
    """MsgPack 二进制序列化."""

    def dumps(self, obj: Any) -> bytes:
        if _msgpack is None:
            raise RuntimeError("msgpack library not available")
        # P1-3 修复: msgpack 同样注入 default 编码器处理 Decimal
        return _msgpack.packb(obj, default=_safe_json_default, use_bin_type=True)

    def loads(self, data: bytes) -> Any:
        if _msgpack is None:
            raise RuntimeError("msgpack library not available")
        return _msgpack.unpackb(data, raw=False, strict_map_key=True)

    @property
    def name(self) -> str:
        return "msgpack"

    @property
    def content_type(self) -> str:
        return "application/x-msgpack"

    def is_binary_frame(self, data: bytes) -> bool:
        if not data:
            return False
        first = data[0]
        return 0x80 <= first <= 0x8F or first in (
            0xDE,
            0xDF,
            0xDC,
            0xDD,
            0x90,
            0x91,
            0x92,
            0x93,
            0x94,
        )


# ── 全局注册表 ─────────────────────────────────────────────────

_FORMATS: dict[str, SerializationFormat] = {
    "json": JsonFormat(),
    "msgpack": MsgPackFormat(),
}

_ACTIVE_FORMAT: str = "msgpack"


def _init_active_format() -> None:
    """从 ConfigManager 读取 ipc.serialization 配置，消除与 schema 的默认值漂移.

    C-02 修复 (2026-06-11): 优先走 ConfigManager 单源，env 仅作 fallback。
    schema.py 的 ipc.serialization 默认值已同步为 "msgpack"（反映实际行为）。
    """
    global _ACTIVE_FORMAT
    # 优先从 ConfigManager 读取（单源权威）
    try:
        from my_trader_pkg.configs import get_config as _gc

        cfg_val = _gc().get_str("ipc.serialization", None)  # type: ignore[arg-type]
        if cfg_val is not None:
            raw = cfg_val.lower()
            if raw in _FORMATS:
                _ACTIVE_FORMAT = raw
                return
            logger.warning("ipc.serialization=%s 不是合法值，回退到 msgpack", raw)
            _ACTIVE_FORMAT = "msgpack"
            return
    except Exception:
        logger.debug("读取 %r 失败，回退环境变量取值", "ipc.serialization", exc_info=True)
        pass
    # fallback: 环境变量
    raw = env_str("MT_IPC_SERIALIZATION", "msgpack").lower()
    if raw not in _FORMATS:
        logger.warning("MT_IPC_SERIALIZATION=%s 不是合法值，回退到 msgpack", raw)
        _ACTIVE_FORMAT = "msgpack"
    else:
        _ACTIVE_FORMAT = raw


_init_active_format()


def get_format(name: str | None = None) -> SerializationFormat:
    if name is not None:
        fmt = _FORMATS.get(name.lower())
        if fmt is None:
            valid = list(_FORMATS)
            raise ValueError(f"unsupported serialization format: {name!r}, must be one of {valid}")
        return fmt
    return _FORMATS[_ACTIVE_FORMAT]


def set_format(name: str) -> None:
    global _ACTIVE_FORMAT
    name_lower = name.lower()
    if name_lower not in _FORMATS:
        valid = list(_FORMATS)
        raise ValueError(f"unsupported serialization format: {name!r}, must be one of {valid}")
    _ACTIVE_FORMAT = name_lower


def get_format_name() -> str:
    return _ACTIVE_FORMAT


# ── 便捷函数（向后兼容 ipc/messages.py 的裸函数 API） ────────


def dumps(obj: Any, fmt: str | None = None) -> bytes:
    return get_format(fmt).dumps(obj)


def loads(data: bytes, fmt: str | None = None) -> Any:
    return get_format(fmt).loads(data)


def json_dumps(obj: Any) -> bytes:
    return JsonFormat().dumps(obj)


def json_loads(data: bytes) -> Any:
    return JsonFormat().loads(data)


def msgpack_dumps(obj: Any) -> bytes:
    return MsgPackFormat().dumps(obj)


def msgpack_loads(data: bytes) -> Any:
    return MsgPackFormat().loads(data)


def is_msgpack_frame(data: bytes) -> bool:
    return MsgPackFormat().is_binary_frame(data)


HAS_ORJSON: bool = _HAS_ORJSON
HAS_MSGPACK: bool = _HAS_MSGPACK


__all__ = [
    "HAS_MSGPACK",
    "HAS_ORJSON",
    "JsonFormat",
    "MsgPackFormat",
    "SerializationFormat",
    "dumps",
    "get_format",
    "get_format_name",
    "is_msgpack_frame",
    "json_dumps",
    "json_loads",
    "loads",
    "msgpack_dumps",
    "msgpack_loads",
    "set_format",
]
