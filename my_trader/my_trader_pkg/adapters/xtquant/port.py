"""xtdata 连接端口权威源（D-8）.

唯一合法读取点：``resolve_xtdata_port()``。
schema ``xtquant.data_port`` / 环境变量 ``XTQUANT_DATA_PORT``，默认 58610。
``XTQUANT_UNIVERSE_CONNECT_PORT`` 仅作弃用别名（设了则 warning 后回落权威源）。
"""

from __future__ import annotations

import logging
import warnings

logger = logging.getLogger(__name__)

_DEFAULT_PORT = 58610
_RESOLVED: int | None = None


def resolve_xtdata_port(*, force_refresh: bool = False) -> int:
    """返回进程内唯一的 xtdata 端口。

    优先级：
    1. ConfigManager ``xtquant.data_port``（若可导入且 >0）
    2. ``XTQUANT_DATA_PORT`` 环境变量（>0）
    3. 默认 58610

    若仅设置了废弃的 ``XTQUANT_UNIVERSE_CONNECT_PORT``，打 deprecation warning，
    仍以权威源为准（不让 universe 静默抢端口）。
    """
    global _RESOLVED
    if _RESOLVED is not None and not force_refresh:
        return _RESOLVED

    from my_trader_pkg.env_utils import env_int

    # 废弃别名：只告警，不覆盖权威源
    legacy = env_int("XTQUANT_UNIVERSE_CONNECT_PORT", 0)
    if legacy and legacy > 0:
        warnings.warn(
            "XTQUANT_UNIVERSE_CONNECT_PORT 已废弃，请改用 XTQUANT_DATA_PORT / "
            "xtquant.data_port；进程级 xtdata 单例以 resolve_xtdata_port() 为准",
            DeprecationWarning,
            stacklevel=2,
        )
        logger.warning(
            "D-8: XTQUANT_UNIVERSE_CONNECT_PORT=%s 已忽略，请改用 XTQUANT_DATA_PORT",
            legacy,
        )

    port = 0
    try:
        from my_trader_pkg.configs import get_config

        raw = get_config().get_int("xtquant.data_port", 0)
        if isinstance(raw, int) and raw > 0:
            port = raw
    except Exception:
        port = 0

    if port <= 0:
        port = env_int("XTQUANT_DATA_PORT", 0) or 0
    if port <= 0:
        port = _DEFAULT_PORT

    _RESOLVED = int(port)
    return _RESOLVED


def warn_if_port_mismatch(requested: int, *, caller: str) -> None:
    """已连接后再次请求不同端口时告警（进程单例静默忽略后设）。"""
    auth = resolve_xtdata_port()
    if requested and requested > 0 and int(requested) != int(auth):
        logger.warning(
            "D-8: %s 请求 xtdata port=%s 与权威源 port=%s 不一致；"
            "C++ 客户端进程级单例将忽略后设端口",
            caller,
            requested,
            auth,
        )


def reset_resolved_port_for_tests() -> None:
    """仅供测试重置缓存。"""
    global _RESOLVED
    _RESOLVED = None
