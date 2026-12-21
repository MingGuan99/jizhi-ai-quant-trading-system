"""配置对象替换 —— ``msgspec.Struct`` / ``dataclass`` / NT 原生配置 (**单一权威**, 债-14).

NT 2.0.0rc8 的 ``StrategyConfig`` 是 pyo3 扩展类(运行时 ``__mro__`` 仅
``[StrategyConfig, object]``, ``dataclasses.is_dataclass`` 为 ``False``,
``isinstance(config, msgspec.Struct)`` 亦为 ``False``), 字段是只读
``getset_descriptor``, ``copy.copy`` 因不可 pickle 而失败。其唯一受支持的
字段级复制方式是**按现有字段重建同一类型实例** —— 构造器自身完成字段名与类型
校验(非法值由构造器拒绝), 无需也不得用 ``object.__setattr__`` 改冻结对象。

历史链路: 策略侧 ``strategies/close_order_utils.py`` 与 handler 侧
``ipc_handlers/strategy_handler.py`` 旧实现一律用 ``dataclasses.replace``
→ 对 rc8 原生配置恒抛 ``TypeError``, 热更新恒失败(2026-09-14 审计 P0)。

消费方一律调本函数, 禁再内联 ``dataclasses.replace(config, ...)`` 同语义分支
(对齐 ``authority_sources.md``「禁止同语义、双实现」)。
"""

from __future__ import annotations

import dataclasses
import logging
import types
from typing import Any, cast

logger = logging.getLogger(__name__)

_MISSING = object()

# rc8 stub: nautilus_trader/trading/__init__.pyi:1024-1073。
# 这些字段属于 C 层/Rust 消费的 StrategyConfig 基类; 新配置只要在这些字段上有
# 任何差异, Rust 侧就仍持旧配置, 热更新会「返回 success 但不生效」, 必须
# fail-closed 要求重启。项目子类新增的 Python 层字段不在其中, 可安全热更新。
_FRAMEWORK_CONFIG_FIELDS = frozenset(
    {
        "strategy_id",
        "order_id_tag",
        "oms_type",
        "external_order_instrument_ids",
        "manage_contingent_orders",
        "manage_gtd_expiry",
        "manage_stop",
        "market_exit_interval_ms",
        "market_exit_max_attempts",
        "market_exit_time_in_force",
        "market_exit_reduce_only",
        "use_uuid_client_order_ids",
        "use_hyphens_in_client_order_ids",
        "log_events",
        "log_commands",
        "log_rejected_due_post_only_as_warning",
    }
)

# pyo3 / Python 子类的只读字段描述符: 仅取这些属性作为可重建字段, 避免把方法或
# 类常量误当配置字段传给构造器。
_DATA_DESCRIPTORS = (
    property,
    types.GetSetDescriptorType,
    types.MemberDescriptorType,
)


def _nt_strategy_config_base() -> Any:
    """返回 nautilus ``StrategyConfig`` 基类; 环境无 NT 时返回 ``None``。"""
    try:
        from nautilus_trader.config import StrategyConfig
    except ImportError:  # pragma: no cover - NT 为硬依赖, 仅防御
        logger.debug("nautilus_trader 不可用, 不支持原生配置热更新", exc_info=True)
    else:
        return StrategyConfig
    return None


def _nt_config_fields(config: Any) -> dict[str, Any]:
    """收集 NT 配置实例的全部可重建字段(只读描述符 + 非 dataclass 子类实例属性)。"""
    fields: dict[str, Any] = {}
    for name in dir(type(config)):
        if name.startswith("_"):
            continue
        if not isinstance(getattr(type(config), name, None), _DATA_DESCRIPTORS):
            continue
        fields[name] = getattr(config, name)
    try:
        instance_dict = vars(config)
    except TypeError:
        instance_dict = {}
    for name, value in instance_dict.items():
        if not name.startswith("_") and not callable(value):
            fields.setdefault(name, value)
    return fields


def _replace_nt_config(config: Any, changes: dict[str, Any]) -> Any:
    """按字段重建 NT 原生配置; 构造器负责字段类型校验(fail-closed)。"""
    fields = _nt_config_fields(config)
    unknown = sorted(k for k in changes if k not in fields)
    if unknown:
        raise ValueError(
            f"replace_config: 字段 {unknown} 不存在于 {type(config).__name__} 配置, 拒绝热更新"
        )
    try:
        return type(config)(**{**fields, **changes})
    except (TypeError, ValueError) as exc:
        raise ValueError(f"replace_config: {type(config).__name__} 字段值非法: {exc}") from exc


def replace_config(config: Any, **changes: Any) -> Any:
    """返回替换若干字段后的新配置对象(原对象不变).

    优先 ``msgspec.structs.replace``(NT 配置族), 回退 ``dataclasses.replace``
    (自研 dataclass 配置), 再回退 NT 原生配置按字段重建; 三者皆不适用时抛
    ``TypeError`` —— fail-closed, 绝不静默返回原对象(那会让调用方误以为已更新)。
    未知字段与非法字段显式抛 ``ValueError``, 与「不支持的配置类型」区分。
    """
    try:
        import msgspec

        if isinstance(config, msgspec.Struct):
            return msgspec.structs.replace(config, **changes)
    except ImportError:  # pragma: no cover - msgspec 为硬依赖, 仅防御
        logger.debug("msgspec 不可用, 回退 dataclasses.replace", exc_info=True)
    # is_dataclass(实例) 为 True 而 is_dataclass(类) 亦为 True, 排除类对象。
    if dataclasses.is_dataclass(config) and not isinstance(config, type):
        return dataclasses.replace(config, **changes)
    nt_base = _nt_strategy_config_base()
    if nt_base is not None and isinstance(config, nt_base):
        return _replace_nt_config(config, changes)
    raise TypeError(
        f"replace_config: {type(config).__name__} 既非 msgspec.Struct 也非 dataclass 实例, "
        "也非 NautilusTrader StrategyConfig, 无法做字段级热更新"
    )


def _is_frozen_dataclass_instance(obj: Any) -> bool:
    """是否为 frozen dataclass 实例(此类宿主只能用 ``object.__setattr__`` 写入)."""
    if not dataclasses.is_dataclass(obj) or isinstance(obj, type):
        return False
    params = cast(Any, type(obj)).__dataclass_params__
    return bool(params.frozen)


def _framework_config_of(strategy: Any) -> Any:
    """返回 rc8 ``Strategy`` C 层持有的原始配置; 非 NT 策略返回 ``_MISSING``."""
    try:
        from nautilus_trader.trading import Strategy
    except ImportError:  # pragma: no cover - NT 为硬依赖, 仅防御
        logger.debug("nautilus_trader 不可用, 跳过框架字段校验", exc_info=True)
        return _MISSING
    if not isinstance(strategy, Strategy):
        return _MISSING
    # 必须绕过 Python property 覆写, 直接读 C 层描述符持有的真实配置对象。
    return Strategy.__dict__["config"].__get__(strategy, type(strategy))


def _changed_framework_fields(old_config: Any, new_config: Any) -> list[str]:
    """返回旧/新配置在 C 层消费字段上的差异(升序); 无差异返回空列表."""
    changed: list[str] = []
    for name in _FRAMEWORK_CONFIG_FIELDS:
        old_value = getattr(old_config, name, _MISSING)
        new_value = getattr(new_config, name, _MISSING)
        if old_value is _MISSING and new_value is _MISSING:
            continue
        if old_value is _MISSING or new_value is _MISSING or old_value != new_value:
            changed.append(name)
    return sorted(changed)


def apply_strategy_config(strategy: Any, new_config: Any) -> Any:
    """把 ``new_config`` 写入策略, 保证 Python 读取方与 C 层框架字段一致。

    NT 2.0.0rc8 的 ``Strategy.config`` 是 C 层只读 getset 描述符(无 setter),
    直接赋值与 ``object.__setattr__`` 均抛 ``AttributeError: ... is not writable``,
    官方也不提供任何参数热更新接口。本项目策略用 Python 属性 ``_config`` 承载配置
    并覆写 ``config`` property 返回它, 该路径可写且覆盖全部 Python 读取方; 但
    C 层仍持有旧配置对象, 因此**框架字段**必须先校验无差异(见
    ``_FRAMEWORK_CONFIG_FIELDS``), 有差异直接 fail-closed。

    处理顺序:
    1. NT ``Strategy`` → 校验 C 层消费字段无差异, 有差异抛 ``TypeError``(需重启);
    2. frozen dataclass 宿主 → 沿用 ``object.__setattr__`` 原可行路径;
    3. ``config`` 可写(普通宿主) → 直接赋值并回读校验;
    4. NT ``Strategy`` 子类且存在实例 ``_config`` → 写 ``_config`` 并校验 ``config``
       property 已跟随; 任何校验异常都回滚旧对象;
    5. 皆不可用 → ``TypeError`` fail-closed。

    失败一律抛错, 绝不静默返回原对象, 也不返回「success 但不生效」。
    """
    framework_config = _framework_config_of(strategy)
    if framework_config is not _MISSING:
        changed = _changed_framework_fields(framework_config, new_config)
        if changed:
            raise TypeError(
                f"{type(strategy).__name__} 框架字段 {changed} 变更无法热更新"
                "(NT 2.0.0rc8 的 Rust 侧仍持旧配置), 需重启策略"
            )

    if _is_frozen_dataclass_instance(strategy):
        object.__setattr__(strategy, "config", new_config)
        if getattr(strategy, "config", _MISSING) is new_config:
            return new_config
        raise TypeError(
            f"{type(strategy).__name__} 的 config 写入后回读不一致, 拒绝热更新, 需重启策略"
        )

    try:
        strategy.config = new_config
    except (AttributeError, TypeError) as exc:
        logger.debug("%s 的 config 不可直接写, 回退 _config 槽: %s", type(strategy).__name__, exc)
    else:
        if getattr(strategy, "config", _MISSING) is new_config:
            return new_config
        raise TypeError(
            f"{type(strategy).__name__} 的 config 写入后回读不一致, 拒绝热更新, 需重启策略"
        )

    try:
        instance_vars = vars(strategy)
    except TypeError:
        instance_vars = {}
    old_config = instance_vars.get("_config", _MISSING)
    if old_config is _MISSING:
        raise TypeError(
            f"{type(strategy).__name__} 未提供可写配置槽: NT 2.0.0rc8 的 Strategy.config "
            "为 C 层只读属性, 当前策略不支持参数热更新, 需重启策略"
        )
    try:
        strategy._config = new_config
    except (AttributeError, TypeError) as exc:
        raise TypeError(
            f"{type(strategy).__name__}._config 不可写: 当前 NT 版本不支持参数热更新, 需重启策略"
        ) from exc
    applied = False
    try:
        if getattr(strategy, "config", _MISSING) is not new_config:
            raise TypeError(
                f"{type(strategy).__name__} 的 config 属性未跟随 _config(存在两套真相), "
                "拒绝热更新, 需重启策略"
            )
        applied = True
    finally:
        if not applied:
            strategy._config = old_config
    return new_config


__all__ = ["apply_strategy_config", "replace_config"]
