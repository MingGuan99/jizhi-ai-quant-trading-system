"""统一序列化 Mixin (D-30 收敛 — 渐进迁移, 2026-05-09).

Python 侧 64 处 ``to_dict`` / 38 处 ``from_dict`` 各自独立实现, 字段处理
约定不统一; 本 mixin 提供 default 行为让 dataclass 零代码继承即可.

迁移姿势 (新代码默认继承)::

    from dataclasses import dataclass
    from my_trader_pkg.common.serializable_mixin import SerializableMixin

    @dataclass
    class HuaxinFundBalance(SerializableMixin):
        available_fund: float
        frozen_fund: float = 0.0
        timestamp: str = ""

        # 不需要再写 to_dict / from_dict — mixin 已提供 default 实现.
        # 仅当字段需要特殊编码 (Decimal / datetime / Enum) 时 override.

支持的字段类型 (default 编码):
- 基本类型 (str / int / float / bool / None) — 原样输出
- ``datetime.datetime`` — ``.isoformat()``
- ``datetime.date`` — ``.isoformat()``
- ``decimal.Decimal`` — ``str()``
- ``enum.Enum`` — ``.value``
- ``set / frozenset`` — ``list(sorted(...))`` (确保 deterministic)
- 嵌套 dataclass (递归) / dict / list / tuple — 递归编码

不支持 (子类按需 override):
- bytes — 子类自行 ``.hex()`` / base64
- 自定义对象 (非 dataclass) — 子类 override ``to_dict`` 显式编码

为什么不用 ``dataclasses.asdict``:
- asdict 不处理 enum / Decimal / datetime, 拿到的 dict 不能直接 JSON 序列化;
- asdict 对 set 不稳定; 本 mixin 强制排序 set, 让审计 / hash 可重现.
"""

from __future__ import annotations

import dataclasses
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from typing import Any, ClassVar, Self, get_type_hints


def _encode_value(value: Any) -> Any:
    """JSON-friendly 递归编码."""
    if value is None:
        return value
    # Enum 必须在 (str, int, float, bool) 检查之前 — Python 允许
    # ``class X(str, Enum)`` 这种 mixin, isinstance(X.MEMBER, str) 是 True
    # 但我们要返回 .value 而不是 Enum 实例本身.
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, (bool, str, int, float)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (set, frozenset)):
        return [_encode_value(v) for v in sorted(value, key=lambda x: str(x))]
    is_dataclass_value = dataclasses.is_dataclass(value)
    if is_dataclass_value:
        if isinstance(value, SerializableMixin):
            return value.to_dict()
        return {f.name: _encode_value(getattr(value, f.name)) for f in dataclasses.fields(value)}
    if isinstance(value, dict):
        return {_json_safe_key(k): _encode_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode_value(v) for v in value]
    # 兜底: 尝试字符串化, 让调用方在审计中至少看到信息而非崩溃.
    return repr(value)


def _json_safe_key(key: Any) -> Any:
    """dict 键编码为 ``json.dumps`` 能接受的标量（R4-F2-K-BUG-01）.

    旧实现只递归 value、原样保留 key。Decimal / Enum / datetime 作键时
    ``json.dumps`` 抛 TypeError，Worker / 审计帧会炸。str-Enum 必须先走
    Enum 分支（``isinstance(strEnum, str)`` 为 True）。
    """
    if isinstance(key, Enum):
        encoded = _encode_value(key)
    elif key is None or isinstance(key, (bool, str, int, float)):
        return key
    else:
        encoded = _encode_value(key)
    if encoded is None or isinstance(encoded, (bool, str, int, float)):
        return encoded
    return str(encoded)


class SerializableMixin:
    """default ``to_dict`` / ``from_dict`` 实现.

    适用对象: ``@dataclass`` 装饰的数据载体类. 非 dataclass 也可继承,
    但 ``to_dict`` 仅遍历 ``__dict__``, 不处理类属性.

    约定:
    - ``to_dict()`` 返回 JSON-safe dict (可直接 ``json.dumps``)
    - ``from_dict(cls, data)`` 构造类实例; 字段缺失时使用 dataclass default
    - 子类如需特殊字段处理 (例: bytes / 自定义对象), override ``to_dict``
      并自行调用 ``super().to_dict()`` 拿基础结果再修改.
    """

    # 子类可定义 _serializable_exclude 跳过敏感字段:
    #   class Order(SerializableMixin):
    #       _serializable_exclude: ClassVar[frozenset[str]] = frozenset({"password"})
    _serializable_exclude: ClassVar[frozenset[str]] = frozenset()

    def to_dict(self) -> dict[str, Any]:
        """递归编码为 JSON-safe dict."""
        is_dataclass_self = dataclasses.is_dataclass(self)
        if is_dataclass_self:
            result: dict[str, Any] = {}
            dataclass_self: Any = self
            for f in dataclasses.fields(dataclass_self):
                if f.name in self._serializable_exclude:
                    continue
                result[f.name] = _encode_value(getattr(self, f.name))
            return result
        # 非 dataclass 兜底
        return {
            k: _encode_value(v)
            for k, v in self.__dict__.items()
            if k not in self._serializable_exclude
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Self:
        """从 dict 构造实例 (字段缺失走 dataclass default).

        子类如需 reverse 解码 (例: isoformat → datetime), override 之.

        P1 增强 (2026-05-10): 若字段声明为 ``tuple[...]`` 且传入 ``list``，
        自动转为 ``tuple``，使 IPC wire format 的 list 传输与 dataclass
        tuple 字段声明的类型对齐。
        """
        is_dataclass_cls = dataclasses.is_dataclass(cls)
        if not is_dataclass_cls:
            raise TypeError(f"{cls.__name__}.from_dict 需要 cls 是 @dataclass; 子类应 override.")
        try:
            hints = get_type_hints(cls)
        except Exception:
            hints = {}
        kwargs: dict[str, Any] = {}
        dataclass_cls: Any = cls
        for f in dataclasses.fields(dataclass_cls):
            if f.name not in data:
                continue
            v = data[f.name]
            hint = hints.get(f.name)
            if hint is not None:
                origin = getattr(hint, "__origin__", None)
                if origin is tuple and isinstance(v, list):
                    v = tuple(v)
            kwargs[f.name] = v
        return cls(**kwargs)


__all__ = ["SerializableMixin"]
