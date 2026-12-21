"""大QMT Redis 口令引用解析（唯一实现）。

2026-12-04 自 ``adapters/xtquant/factories.py::_redis_client_from_config`` 逐字抽出：
launcher 启动期 Redis 只读体检（``_launcher_env_diag``）需要与引擎**同一**口令引用
语义，但 launcher 进程不能为此导入 factories（会连带导入 nautilus_trader 与
ConfigManager，实测多 ~3s 并触发配置诊断横幅）。抽到本轻量模块后两侧共用，
避免同语义双实现；factories 侧行为、报错文案零改动。

纪律：本模块只返回口令值给调用方建立连接，**不得**记录、打印或落盘口令。
"""

from __future__ import annotations

from typing import Any

from my_trader_pkg.env_utils import env_str_raw

#: ``redis_password_ref`` 的环境变量引用前缀（大小写不敏感），如 ``env:BIGQMT_REDIS_PASSWORD``。
ENV_REF_PREFIX = "env:"


def resolve_bigqmt_redis_password(password_ref: Any, password_env: Any) -> str | None:
    """按 ``redis_password_ref`` → ``password_env`` 优先级解析 Redis 口令。

    - ``password_ref`` 非空：``env:<NAME>`` 或裸 ``<NAME>`` 均按环境变量名解析；
      名字为空抛 ``RuntimeError("BigQMT Redis password reference is empty")``，
      变量未设置/为空抛 ``RuntimeError("BigQMT Redis password environment variable is not set")``；
    - 否则 ``password_env`` 非空：同上（允许带 ``env:`` 前缀）；
    - 两者都未配置：返回 ``None``（调用方沿用其显式口令或无口令）。
    """
    if password_ref not in (None, ""):
        reference = str(password_ref).strip()
        env_name = (
            reference[4:].strip() if reference.lower().startswith(ENV_REF_PREFIX) else reference
        )
        if not env_name:
            raise RuntimeError("BigQMT Redis password reference is empty")
        password = env_str_raw(env_name, "") or None
        if password is None:
            raise RuntimeError("BigQMT Redis password environment variable is not set")
        return password
    if password_env not in (None, ""):
        env_name = str(password_env).strip()
        if env_name.lower().startswith(ENV_REF_PREFIX):
            env_name = env_name[4:].strip()
        if not env_name:
            raise RuntimeError("BigQMT Redis password environment variable name is empty")
        password = env_str_raw(env_name, "") or None
        if password is None:
            raise RuntimeError("BigQMT Redis password environment variable is not set")
        return password
    return None
