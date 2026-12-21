"""统一配置加载器 (C-11 彻底收敛 2026-05-08, P-03 架构审计修复).

原实现自建 ``_CONFIG_CACHE`` + ``_load_yaml`` + ``_coerce_env`` 整套并行系统，
与 ``configs/manager.py::ConfigManager`` 功能重叠、缓存独立。

P-03 收敛后：
  - ``load_config()`` → 优先委托 ConfigManager；不可用时直接读 YAML
  - ``get_param()`` → 优先委托 ConfigManager；不可用时回退 env → YAML → default
  - ``get_all_env_keys()`` / ``dump_active_config()`` → 保留为独立工具函数
  - ``clear_cache()`` → 同步清空 ConfigManager 内部缓存 + 本地回退缓存
  - 删除独立的 ``_LEGACY_CACHE`` / ``_load_yaml`` / ``_coerce_env`` / ``_env_key``

读取优先级:
  ConfigManager 可用时: ``ConfigManager.get(name)`` → ``config_name`` YAML → default
  ConfigManager 不可用时: env → ``config_name`` YAML → default

API 向后兼容，所有现有调用方无需修改.

用法::

    from my_trader_pkg.common.config_loader import load_config, get_param
    cfg = load_config("strategy_defaults")
    atr_period = get_param("atr_period", default=14)
"""

from __future__ import annotations

import contextlib
import logging
import os
from pathlib import Path
from typing import Any

_logger = logging.getLogger(__name__)

_FALLBACK_YAML_CACHE: dict[str, dict] = {}


def _get_cm() -> Any:
    """延迟获取 ConfigManager 单例（避免循环导入）."""
    try:
        from my_trader_pkg.configs import get_config  # C-19 修复：使用 configs 权威源

        return get_config()
    except Exception:
        return None


def _yaml_search_dirs() -> list[Path]:
    """返回 YAML 配置文件的候选搜索目录（按优先级）."""
    base = Path(__file__).resolve().parent
    return [
        base.parent / "configs",
        base.parent.parent / "configs",
    ]


def _try_env_get(name: str) -> Any | None:
    """尝试从环境变量获取配置值.

    查找顺序:
      1. ConfigSchema 中注册的精确 env_var 名
      2. MT_ 平台前缀约定 (e.g. market_data.stale_timeout → MT_MARKET_DATA_STALE_TIMEOUT)
    """
    try:
        from my_trader_pkg.configs.schema import ConfigSchema

        info = ConfigSchema.field_info(name)
        if info is not None:
            env_var = info[2]
            env_val = os.environ.get(env_var, "")
            if env_val.strip():
                return env_val.strip()
    except Exception:
        _logger.debug("schema 环境键解析失败，回退 MT_ 前缀约定: %r", name, exc_info=True)
        pass

    env_key = "MT_" + name.upper().replace(".", "_")
    env_val = os.environ.get(env_key, "")
    if env_val.strip():
        return env_val.strip()

    return None


def _try_yaml_resolve(config_name: str, name: str) -> Any | None:
    """尝试从指定 YAML 文件解析配置键（支持点分路径）."""
    try:
        import yaml as _yaml
    except ImportError:
        return None

    cache_key = config_name
    if cache_key not in _FALLBACK_YAML_CACHE:
        yaml_file = f"{config_name}.yaml"
        for search_dir in _yaml_search_dirs():
            yaml_path = search_dir / yaml_file
            if yaml_path.exists():
                try:
                    with open(yaml_path, encoding="utf-8") as f:
                        data = _yaml.safe_load(f)
                    _FALLBACK_YAML_CACHE[cache_key] = data if isinstance(data, dict) else {}
                except Exception:
                    _FALLBACK_YAML_CACHE[cache_key] = {}
                break
        else:
            _FALLBACK_YAML_CACHE[cache_key] = {}

    data = _FALLBACK_YAML_CACHE[cache_key]
    if not data:
        return None

    parts = name.split(".")
    node = data
    for part in parts:
        if not isinstance(node, dict) or part not in node:
            return None
        node = node[part]
    return node if node is not None else None


def load_config(name: str, *, reload: bool = False) -> dict[str, Any]:
    """加载并缓存配置文件.

    优先通过 ``ConfigManager`` 读取；不可用时直接加载 YAML 文件.
    """
    if reload and name in _FALLBACK_YAML_CACHE:
        del _FALLBACK_YAML_CACHE[name]

    cm = _get_cm()
    if cm is not None:
        try:
            data = cm._get_yaml(f"{name}.yaml")
            if data:
                return data
        except Exception:
            _logger.debug("ConfigManager 读取 YAML 失败，回退本地候选目录: %r", name, exc_info=True)
            pass

    if name not in _FALLBACK_YAML_CACHE:
        yaml_file = f"{name}.yaml"
        for search_dir in _yaml_search_dirs():
            yaml_path = search_dir / yaml_file
            if yaml_path.exists():
                try:
                    import yaml as _yaml

                    with open(yaml_path, encoding="utf-8") as f:
                        data = _yaml.safe_load(f)
                    _FALLBACK_YAML_CACHE[name] = data if isinstance(data, dict) else {}
                except Exception:
                    _FALLBACK_YAML_CACHE[name] = {}
                break
        else:
            _FALLBACK_YAML_CACHE[name] = {}

    result = _FALLBACK_YAML_CACHE.get(name, {})
    if not result:
        _logger.debug("[config_loader] 配置文件未找到: %s", name)
    return result


def get_param(
    name: str,
    default: Any = None,
    *,
    config_name: str | None = None,
    env: bool = True,
) -> Any:
    """获取单个配置参数.

    优先级:
      1. ConfigManager.get(name)（若可用；内部已实现 schema 键的 env → YAML → default）
      2. 环境变量（若 ``env=True``；schema 键由 CM 已覆盖，此处主要服务非 schema 键）
      3. ``config_name`` 指定的 YAML 文件
      4. default

    :param name: 配置键名（支持点分路径，如 ``market_data.stale_timeout``）
    :param default: 所有来源均未命中时的默认值
    :param config_name: 指定 YAML 配置文件名（不含 .yaml 后缀），
        用于 ConfigManager 未覆盖的键或 ConfigManager 不可用时
    :param env: 是否检查环境变量作为回退
    """
    cm = _get_cm()
    if cm is not None:
        try:
            val = cm.get(name)
            if val is not None:
                return val
        except Exception:
            _logger.debug("ConfigManager 读取参数失败，按默认兜底: %r", name, exc_info=True)
            pass

    if env:
        env_val = _try_env_get(name)
        if env_val is not None:
            return env_val

    if config_name is not None:
        yaml_val = _try_yaml_resolve(config_name, name)
        if yaml_val is not None:
            return yaml_val

    return default


def get_all_env_keys(prefix: str = "MT_") -> dict[str, str]:
    """返回所有匹配前缀的环境变量，供启动日志打印。"""
    return {k: v for k, v in sorted(os.environ.items()) if k.startswith(prefix)}


def dump_active_config(prefix: str = "MT_") -> str:
    """生成当前生效环境变量摘要。"""
    items = get_all_env_keys(prefix)
    if not items:
        return "无 MT_ 前缀环境变量"
    lines = [f"  {k}={v}" for k, v in items.items()]
    return "\n".join(lines)


def clear_cache() -> None:
    """清除配置缓存（仅供测试使用）."""
    _FALLBACK_YAML_CACHE.clear()
    cm = _get_cm()
    if cm is not None:
        with contextlib.suppress(Exception):
            cm._yaml_cache.clear()
