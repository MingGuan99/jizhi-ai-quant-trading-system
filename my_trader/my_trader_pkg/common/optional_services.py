"""可选能力开关（Strategy Worker / AI Service）的**单一权威**（R11-A-3）。

背景
----
``inventory doc`` 自述 Strategy Worker / AI Service 是「可选能力」，但此前**只有
命令行开关**（``run_xtquant_launcher.py`` 的 ``--with-worker`` / ``--with-ai``，默认关），
设置页没有任何入口 ⇒ 对客户而言「可选能力」不可达（R11-A-3 缺口）。

本模块把这两个开关收敛成**一份**可读可写的权威，供三处消费：

- ``run_xtquant_launcher``（启动期决定是否拉起 Worker/AI 进程）；
- ``web_monitor`` 设置页端点（读/写偏好）；
- 前端设置页（通过端点读写）。

键与读取归属
------------
- 键名 ``MT_WITH_WORKER`` / ``MT_WITH_AI``（沿用仓内「显式 env 覆盖」登记惯例，与
  ``MT_STATE_DB`` / ``MT_WEB_LOG_DIR`` / ``MT_HOT_CONFIG_DIR`` 同族）。
- 读取一律走 ``env_utils.env_str_raw``（**白名单读法**：只读进程环境、不经
  ConfigManager）—— 裸读 ``os.environ`` 会撞棘轮 ``code_debt_env_bypass``。
  这些键的语义是「运维/客户显式覆盖」，必须能在进程环境层面压过落盘偏好。

落盘位置
--------
``runtime_paths.hot_config_dir()`` 派生的 ``optional_services/state.env``
（``MT_HOT_CONFIG_DIR`` 覆盖 → 缺省 ``<state_root>/configs/hot``）。发行态代码根是
``C:\\Program Files\\<产品名>``（只读），落代码根必败；``hot_config_dir()`` 是唯一权威。

**刻意不用 ``.yaml`` 后缀**：``configs.hot_watcher.HotConfigWatcher`` 只 glob
``*.yaml``，``state.env`` 不会被误纳入热重载触发源（写自己的文件触发自己重载这类
自打环在这里根本不成立）。

生效时机
--------
Worker / AI 是**启动期**决定的进程（launcher 在 ``main()`` 里按启动计划拉起），
故本开关**下次启动生效**——本模块只负责把偏好落盘/读回，不做（也做不到）运行期热
启停；设置页文案必须如实写「下次启动生效」。
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from my_trader_pkg.common.runtime_paths import hot_config_dir
from my_trader_pkg.common.unknown import UNKNOWN, Unknown, is_unknown
from my_trader_pkg.env_utils import env_str_raw

logger = logging.getLogger(__name__)

#: Worker 开关的环境键（显式 env 覆盖；白名单读法见模块 docstring）。
WORKER_ENV = "MT_WITH_WORKER"

#: AI Service 开关的环境键。
AI_ENV = "MT_WITH_AI"

#: 逻辑名 → 环境键（对外 API 与前端只用逻辑名 ``worker`` / ``ai``）。
_FLAG_ENVS: dict[str, str] = {
    "worker": WORKER_ENV,
    "ai": AI_ENV,
}

#: 环境键 → 逻辑名（落盘文件按环境键写，读回时反查）。
_ENV_FLAGS: dict[str, str] = {v: k for k, v in _FLAG_ENVS.items()}

#: 落盘位置：``hot_config_dir()`` 下的派生子目录（见模块 docstring「落盘位置」）。
STATE_SUBDIR = "optional_services"
STATE_FILENAME = "state.env"

_TRUTHY = frozenset({"1", "true", "yes", "on"})


def state_path() -> Path:
    """可写偏好文件落点（惰性；``hot_config_dir()`` 是唯一权威）。"""
    return hot_config_dir() / STATE_SUBDIR / STATE_FILENAME


def _parse_truthy(raw: str) -> bool:
    return raw.strip().lower() in _TRUTHY


def _read_persisted() -> dict[str, bool] | Unknown:
    """读落盘的偏好；**读不出来时返回 ``UNKNOWN``（三态），不是空字典**。

    「确认没设过」（文件不存在 → ``{}``）与「设过但读炸了」（``OSError`` →
    ``UNKNOWN``）必须区分：前者是确定的「无偏好」，后者只是「不可知」，折叠成同一个
    空字典会让消费方无从判断（仓内 ``common/unknown.py`` 三态权威的收敛方向）。

    消费方向安全：``UNKNOWN`` 一律按「未设置」处理 ⇒ 可选能力保持**关**（不臆造「开」），
    同时上面已 ``logger.warning`` 留痕 —— 既不阻断启动，也不静默。
    """
    path = state_path()
    if not path.is_file():
        return {}
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, ValueError) as e:
        # CMNB-02 (anchor-wave3): ValueError 族（含 UnicodeDecodeError——外部
        # 损坏/坏扇区/历史半截写的非 UTF-8 state.env）必须同样收敛为 UNKNOWN；
        # 旧实现只捕 OSError，解码异常向上逃逸打崩 launcher 启动。
        logger.warning("可选能力开关偏好读取失败（按未设置处理，回落缺省关）: %s", e)
        return UNKNOWN
    out: dict[str, bool] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        name = _ENV_FLAGS.get(key.strip())
        if name is not None:
            out[name] = _parse_truthy(value)
    return out


def _persisted_map() -> dict[str, bool]:
    """``_read_persisted()`` 的消费侧归一：``UNKNOWN`` → 空字典（缺省关）。"""
    persisted = _read_persisted()
    return {} if is_unknown(persisted) else persisted


def flag_enabled(name: str) -> bool:
    """读单个开关的有效值：进程环境 > 落盘偏好 > 缺省关。

    ``name`` 为逻辑名（``worker`` / ``ai``）。未知名抛 :class:`ValueError`
    （调用点是固定枚举，静默返回 False 会掩盖接线写错）。
    """
    if name not in _FLAG_ENVS:
        raise ValueError(f"unknown optional service: {name!r}")
    raw = env_str_raw(_FLAG_ENVS[name]).strip()
    if raw:
        return _parse_truthy(raw)
    return _persisted_map().get(name, False)


def worker_enabled() -> bool:
    """Strategy Worker 是否启用（进程环境 > 落盘 > 缺省关）。"""
    return flag_enabled("worker")


def ai_enabled() -> bool:
    """AI Service 是否启用（进程环境 > 落盘 > 缺省关）。"""
    return flag_enabled("ai")


def describe() -> dict[str, dict[str, Any]]:
    """设置页读取面：每个开关的有效值 + 取值来源（供 UI 说明「谁定的」）。"""
    persisted = _persisted_map()
    out: dict[str, dict[str, Any]] = {}
    for name, env_key in _FLAG_ENVS.items():
        raw = env_str_raw(env_key).strip()
        if raw:
            out[name] = {
                "enabled": _parse_truthy(raw),
                "source": "env",
                "env_var": env_key,
                "takes_effect": "next_start",
            }
        elif name in persisted:
            out[name] = {
                "enabled": persisted[name],
                "source": "settings",
                "env_var": env_key,
                "takes_effect": "next_start",
            }
        else:
            out[name] = {
                "enabled": False,
                "source": "default",
                "env_var": env_key,
                "takes_effect": "next_start",
            }
    return out


def set_flag(name: str, enabled: bool) -> Path:
    """把单个开关写入落盘偏好，返回落点路径（原子写，见 ``_write_state``）。

    **环境键覆盖优先**：若该键已在进程环境显式设置，落盘值不会改有效值
    （``flag_enabled`` 走 env 优先）—— 这是「显式 env 覆盖」语义的必然结果，
    设置页文案据此点明来源（见 :func:`describe`）。
    """
    if name not in _FLAG_ENVS:
        raise ValueError(f"unknown optional service: {name!r}")
    current = _persisted_map()
    current[name] = bool(enabled)
    return _write_state(current)


def _write_state(flags: dict[str, bool]) -> Path:
    """全量重写偏好文件（tmp + ``os.replace`` 原子落地）。

    全量重写而非增量：文件只有两行，读-改-写整份可避免「半截行」解析歧义；
    ``os.replace`` 保证并发读方（launcher / 另一 Web 进程）永远看到旧版或新版。
    """
    path = state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = ["# R11-A-3 可选能力开关（设置页写入；下次启动生效）"]
    for name, env_key in _FLAG_ENVS.items():
        lines.append(f"{env_key}={'1' if flags.get(name, False) else '0'}")
    body = "\n".join(lines) + "\n"
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        tmp.write_text(body, encoding="utf-8", newline="\n")
        os.replace(tmp, path)
    except BaseException:
        import contextlib

        with contextlib.suppress(OSError):
            tmp.unlink()
        raise
    return path


def apply_launch_defaults(args: Any) -> Any:
    """把落盘偏好填成 CLI 参数的**缺省**（就地改并返回 ``args``，便于单测）。

    只在 CLI **未**显式给 ``--with-worker`` / ``--with-ai`` 时兜底：``store_true``
    参数「没给」与「给了」在解析后都是 False 无法区分，故这里采用「CLI 只能显式
    打开、设置页负责关」的口径；要临时全覆盖用 ``--safe``（``resolve_launch_plan``
    仍会整体忽略这两个开关，安全模式语义不变）。

    从 ``main()`` 抽出是为了让「设置页开关 → 启动计划」这段接线可被单测直接断言，
    不必起真进程。
    """
    if not bool(getattr(args, "with_worker", False)):
        args.with_worker = worker_enabled()
    if not bool(getattr(args, "with_ai", False)):
        args.with_ai = ai_enabled()
    return args


__all__ = [
    "WORKER_ENV",
    "AI_ENV",
    "STATE_SUBDIR",
    "STATE_FILENAME",
    "state_path",
    "flag_enabled",
    "worker_enabled",
    "ai_enabled",
    "describe",
    "set_flag",
    "apply_launch_defaults",
]
