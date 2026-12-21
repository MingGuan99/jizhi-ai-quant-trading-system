"""xtquant 数据自愈的 I/O 与协议面（2026-12-03）。

本模块是 ``common.xtquant_selfheal`` 的**纯 I/O / 协议半身**，供 launcher、Web 控制面
与自愈监督器共用，自身不含监督/重启决策（决策在 :mod:`common.xtquant_selfheal`）：

1. **userdata_mini 候选探测**：现有 ``qmt_finder`` 常规四源探测为空时的兜底顺序 ——
   ① ``XTQUANT_USERDATA_DIR`` 环境变量；② 常见安装路径（``D:\\QMT`` / ``C:\\QMT`` /
   迅投极速策略交易系统交易终端 等）；③ 运行中 ``XtMiniQmt.exe`` 进程路径 → 父级
   userdata_mini；④ 注册表 uninstall 项 ``InstallLocation`` → userdata_mini。
   命中即 :func:`build_xtquant_env` 构造三键 env 并 :func:`persist_user_env`
   best-effort 持久化 ``HKCU\\Environment``（失败仅告警，不影响本次启动）。
2. **控制面协议**：``<data>/xtquant/control.json`` 读取/校验/回写 ``applied_at``
   （字段 ``{"schema":1,"request_id","data_enabled","repair","requested_at"}``）。
3. **状态文件协议**：``selfheal_status.json`` schema 归一与原子写。
4. **data dir 解析**：``MT_INTEL_DATA_DIR`` → ``terminal_state_root()/data/intel``。
5. **web health 只读拉取**与行情状态解析（超时/失败 ⇒ ``unknown``，不抛不阻塞）。

拆分背景（2026-12-03，launcher 数据自愈任务）：新文件零豁免受
``python_large_files``（>1000 行）棘轮约束，把 I/O/协议面与决策面分文件，两者均
远低于阈值；**行为与字段零改动**（原实现逐字迁移，公共入口名保持不变）。
"""

from __future__ import annotations

import json
import logging
import math
import os
import subprocess
import sys
import urllib.request
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

logger = logging.getLogger("hx.launcher")

#: 文件协议版本（control.json / selfheal_status.json 的 ``schema`` 字段）。
SCHEMA_VERSION = 1

# ── 环境变量键 / 注册表 / 目录名 ───────────────────────────────────────────
XTQUANT_USERDATA_DIR_ENV = "XTQUANT_USERDATA_DIR"
XTQUANT_DATA_ENABLED_ENV = "XTQUANT_DATA_ENABLED"
XTQUANT_ONLY_ENV = "XTQUANT_ONLY"
MT_INTEL_DATA_DIR_ENV = "MT_INTEL_DATA_DIR"
#: HKCU 用户环境变量注册表根键（``reg add <key> /v NAME`` 持久化）。
USER_ENV_REGISTRY_KEY = r"HKCU\Environment"
#: userdata_mini 目录名（MiniQMT 数据目录；有效候选必须真实存在该目录）。
USERDATA_MINI_DIRNAME = "userdata_mini"

#: 控制面 / 状态文件落点名（相对 ``<data>/xtquant``）。
XTQUANT_STATE_SUBDIR = "xtquant"
CONTROL_FILENAME = "control.json"
STATUS_FILENAME = "selfheal_status.json"

#: 候选来源标签（顺序即探测优先级，见模块 docstring）。
CANDIDATE_SOURCE_ENV = "env"
CANDIDATE_SOURCE_KNOWN_PATH = "known_path"
CANDIDATE_SOURCE_PROCESS = "process"
CANDIDATE_SOURCE_REGISTRY = "registry"

#: 常见 MiniQMT 安装根目录（按优先级排序）。命中条件 = 根目录下存在真实
#: ``userdata_mini/``；不要求 ``XtMiniQmt.exe``（兜底面只关心数据目录，进程/注册表
#: 两源本身已携带可执行文件信息）。
DEFAULT_KNOWN_QMT_ROOTS: tuple[str, ...] = (
    r"D:\QMT",
    r"C:\QMT",
    r"D:\迅投极速策略交易系统交易终端",
    r"C:\迅投极速策略交易系统交易终端",
    r"D:\迅投极速策略交易系统交易终端 华鑫证券QMT",
    r"C:\迅投极速策略交易系统交易终端 华鑫证券QMT",
    r"D:\迅投极速策略交易系统交易终端 华鑫证券QMT实盘",
    r"C:\迅投极速策略交易系统交易终端 华鑫证券QMT实盘",
    r"D:\迅投极速策略交易系统交易终端 浙商证券金桥版",
    r"C:\迅投极速策略交易系统交易终端 浙商证券金桥版",
    r"D:\MiniQMT",
    r"C:\MiniQMT",
)

#: web health 单次读取默认超时（秒）：超时即 unknown，绝不阻塞主循环。
DEFAULT_HEALTH_TIMEOUT_SEC = 0.5
#: 交易日 quote 断流默认阈值（秒）；决策面使用，放在协议面避免双份常量。
DEFAULT_QUOTE_STALE_SEC = 90.0

#: 行情状态枚举（与状态文件 schema 共用）。
QUOTE_ACTIVE = "active"
QUOTE_STALE = "stale"
QUOTE_NONE = "none"
QUOTE_UNKNOWN = "unknown"
QUOTE_STATES: frozenset[str] = frozenset({QUOTE_ACTIVE, QUOTE_STALE, QUOTE_NONE, QUOTE_UNKNOWN})

#: 子进程 CLI 统一不弹控制台窗口（pythonw 宿主下 reg 等控制台工具的既有约束，
#: 与 ``qmt_finder._NO_WINDOW`` 同口径；本模块不反向 import 适配器）。
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


# ── userdata_mini 候选探测 ─────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class UserdataCandidate:
    """一个 userdata_mini 候选（``path`` 已是 userdata_mini 目录本身）。"""

    path: str
    source: str


def _normalized_key(path: str) -> str:
    """候选去重键：``abspath + normcase``（Windows 大小写/分隔符不敏感）。"""
    return os.path.normcase(os.path.abspath(path))


def _as_userdata_dir(raw: str | os.PathLike[str] | None) -> str | None:
    """把「userdata_mini 目录」或「QMT 安装根目录」归一为**真实存在**的 userdata 目录。

    - 入参本身是 ``.../userdata_mini`` 且存在 ⇒ 原样返回；
    - 入参是安装根目录且 ``<root>/userdata_mini`` 存在 ⇒ 返回该子目录；
    - 其余（不存在/空串/非目录）⇒ ``None``，调用方继续下一候选。
    """
    text = str(raw or "").strip().strip('"')
    if not text:
        return None
    expanded = os.path.expandvars(os.path.expanduser(text))
    if not os.path.isdir(expanded):
        return None
    if os.path.basename(os.path.normpath(expanded)).lower() == USERDATA_MINI_DIRNAME:
        return os.path.normpath(expanded)
    child = os.path.join(expanded, USERDATA_MINI_DIRNAME)
    if os.path.isdir(child):
        return os.path.normpath(child)
    return None


def _probe_process_userdata_candidates() -> list[str]:
    """候选源③：运行中 ``XtMiniQmt.exe`` 进程路径 → 父级 userdata_mini。

    复用 ``qmt_finder`` 的只读进程探测（tasklist/wmic，wmic 被移除时该源静默失效，
    已有 warning 留痕）；任何失败都只是「该源无候选」，绝不外抛。
    """
    roots: Sequence[str] | None = None
    try:
        from my_trader_pkg.adapters.xtquant import qmt_finder
    except Exception as exc:  # 探测失败不影响启动：仅该候选源为空
        logger.debug("xtquant 自愈：进程探测源不可用（忽略）: %s", exc)
    else:
        try:
            roots = qmt_finder._probe_running_qmt_process()
        except Exception as exc:
            logger.debug("xtquant 自愈：XtMiniQmt.exe 进程探测失败（忽略）: %s", exc)
    # 两段探测失败都汇成 roots=None，统一在 handler 外返回空候选。
    if roots is None:
        return []
    return [str(root) for root in roots]


def _probe_registry_userdata_candidates() -> list[str]:
    """候选源④：注册表 uninstall 项 ``InstallLocation`` → userdata_mini。

    复用 ``qmt_finder._read_registry_uninstall`` 的只读枚举（HKLM/HKCU 三根键）；
    失败只记 debug，返回空。
    """
    roots: Sequence[str] | None = None
    try:
        from my_trader_pkg.adapters.xtquant import qmt_finder
    except Exception as exc:
        logger.debug("xtquant 自愈：注册表探测源不可用（忽略）: %s", exc)
    else:
        try:
            roots = qmt_finder._read_registry_uninstall()
        except Exception as exc:
            logger.debug("xtquant 自愈：注册表 InstallLocation 探测失败（忽略）: %s", exc)
    # 两段探测失败都汇成 roots=None，统一在 handler 外返回空候选。
    if roots is None:
        return []
    return [str(root) for root in roots]


def iter_userdata_candidates(
    *,
    env: Mapping[str, str] | None = None,
    known_roots: Sequence[str] | None = None,
    process_probe: Callable[[], Sequence[str]] | None = None,
    registry_probe: Callable[[], Sequence[str]] | None = None,
) -> Iterator[UserdataCandidate]:
    """按契约优先级惰性产出 ``userdata_mini`` 候选（去重，保留最先命中来源）。

    优先级：① 环境变量 → ② 常见安装路径 → ③ 运行中进程路径 → ④ 注册表
    InstallLocation。只在候选目录**真实存在**时产出；探测源之间的失效互不影响。
    """
    seen: set[str] = set()
    env_source = env if env is not None else os.environ
    sources = (
        ([str(env_source.get(XTQUANT_USERDATA_DIR_ENV, "") or "")], CANDIDATE_SOURCE_ENV),
        (
            [
                str(root)
                for root in (DEFAULT_KNOWN_QMT_ROOTS if known_roots is None else tuple(known_roots))
            ],
            CANDIDATE_SOURCE_KNOWN_PATH,
        ),
        (
            _probe_process_userdata_candidates() if process_probe is None else process_probe(),
            CANDIDATE_SOURCE_PROCESS,
        ),
        (
            _probe_registry_userdata_candidates() if registry_probe is None else registry_probe(),
            CANDIDATE_SOURCE_REGISTRY,
        ),
    )
    for raw_roots, source in sources:
        for raw in raw_roots:
            path = _as_userdata_dir(raw)
            if not path:
                continue
            key = _normalized_key(path)
            if key in seen:
                continue
            seen.add(key)
            yield UserdataCandidate(path=path, source=source)


def detect_userdata_candidate(
    *,
    env: Mapping[str, str] | None = None,
    known_roots: Sequence[str] | None = None,
    process_probe: Callable[[], Sequence[str]] | None = None,
    registry_probe: Callable[[], Sequence[str]] | None = None,
) -> UserdataCandidate | None:
    """返回第一个有效候选（``None`` = 四源全部未命中）。"""
    return next(
        iter(
            iter_userdata_candidates(
                env=env,
                known_roots=known_roots,
                process_probe=process_probe,
                registry_probe=registry_probe,
            )
        ),
        None,
    )


def detect_userdata_dir(**kwargs: Any) -> str | None:
    """返回第一个有效的 ``userdata_mini`` 目录（``None`` = 未命中）。"""
    candidate = detect_userdata_candidate(**kwargs)
    return candidate.path if candidate is not None else None


def build_xtquant_env(userdata_dir: str) -> dict[str, str]:
    """构造兜底命中后的**最小**注入环境（契约三键，不夹带其他通道开关）。"""
    return {
        XTQUANT_USERDATA_DIR_ENV: str(userdata_dir),
        XTQUANT_DATA_ENABLED_ENV: "1",
        XTQUANT_ONLY_ENV: "1",
    }


def persist_user_env(
    values: Mapping[str, str],
    *,
    runner: Callable[..., Any] | None = None,
    platform: str | None = None,
) -> bool:
    """把用户环境变量 best-effort 持久化到 ``HKCU\\Environment``。

    非 Windows 直接 ``False``；逐键 ``reg add ... /f``，单键失败只 warning，不中断
    其余键；**任何异常都不外抛**（失败只影响「重启后仍生效」，不影响本次启动）。

    Returns:
        ``True`` = 全部键写入成功（空映射视为成功）；``False`` = 有键失败/非 Windows。
    """
    if platform is None:
        platform = sys.platform
    if platform != "win32":
        logger.info("xtquant 自愈：非 Windows 平台，跳过用户环境变量持久化")
        return False
    run = runner if runner is not None else subprocess.run
    all_ok = True
    for name, value in values.items():
        argv = [
            "reg",
            "add",
            USER_ENV_REGISTRY_KEY,
            "/v",
            str(name),
            "/t",
            "REG_SZ",
            "/d",
            str(value),
            "/f",
        ]
        try:
            completed = run(
                argv,
                capture_output=True,
                check=False,
                timeout=5.0,
                creationflags=_NO_WINDOW,
            )
            returncode = int(getattr(completed, "returncode", 1))
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            logger.warning(
                "xtquant 自愈：持久化用户环境变量失败（仅告警，不影响本次启动）: %s=%s (%s)",
                name,
                value,
                exc,
            )
            all_ok = False
            continue
        if returncode != 0:
            logger.warning(
                "xtquant 自愈：持久化用户环境变量失败（仅告警，不影响本次启动）: %s=%s "
                "(reg returncode=%s)",
                name,
                value,
                returncode,
            )
            all_ok = False
    if all_ok:
        logger.info("xtquant 自愈：用户环境变量已持久化到 %s: %s", USER_ENV_REGISTRY_KEY, values)
    return all_ok


# ── data dir / 控制面 / 状态文件 ────────────────────────────────────────────


def resolve_xtquant_state_dir(
    data_dir: str | os.PathLike[str] | None = None,
) -> Path:
    """解析 ``<data>/xtquant`` 落点。

    ``data_dir`` 显式优先（launcher 传它注入子进程的 ``MT_INTEL_DATA_DIR``，保证
    与 Web 子进程读写同一份）；缺省读 ``MT_INTEL_DATA_DIR``；再缺省用
    ``terminal_state_root()/data/intel``（:func:`runtime_paths.runtime_data_dirs`）。
    """
    if data_dir is not None:
        base = Path(data_dir)
    else:
        from my_trader_pkg.env_utils import env_str_raw

        raw = env_str_raw(MT_INTEL_DATA_DIR_ENV).strip()
        if raw:
            base = Path(raw)
        else:
            from my_trader_pkg.common.runtime_paths import runtime_data_dirs

            base = runtime_data_dirs()["intel"]
    return base / XTQUANT_STATE_SUBDIR


@dataclass(frozen=True, slots=True)
class ControlRequest:
    """已校验的 control.json 请求（幂等键 = ``request_id``）。"""

    request_id: str
    data_enabled: bool | None
    repair: bool
    requested_at: str


def read_control(path: str | os.PathLike[str]) -> dict[str, Any] | None:
    """只读解析控制面文件；不存在/半写/非法 JSON 一律 ``None``（下轮重试）。"""
    text: str | None = None
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        # 文件不存在 = 本轮无请求：不写日志，由下方统一返回 None。
        text = None
    except OSError as exc:
        logger.debug("xtquant 自愈：控制面读取失败（忽略本轮）: %s", exc)
    if text is None:
        return None
    payload: Any = None
    try:
        payload = json.loads(text)
    except json.JSONDecodeError as exc:
        logger.debug("xtquant 自愈：控制面 JSON 非法（忽略本轮）: %s", exc)
    return payload if isinstance(payload, dict) else None


def parse_control_request(payload: Mapping[str, Any] | None) -> ControlRequest | None:
    """校验控制面请求；不合契约返回 ``None``（不执行任何动作）。

    严格点：``schema`` 必须为 1、``request_id`` 必须非空字符串、``data_enabled``
    必须是 bool 或 null、``repair`` 必须是 bool（缺省按 False，兼容只切开关的请求）。
    """
    if not isinstance(payload, Mapping):
        return None
    if payload.get("schema") != SCHEMA_VERSION:
        logger.warning("xtquant 自愈：控制面 schema 非法（%r），忽略请求", payload.get("schema"))
        return None
    request_id = str(payload.get("request_id") or "").strip()
    if not request_id:
        logger.warning("xtquant 自愈：控制面缺少 request_id，忽略请求")
        return None
    data_enabled = payload.get("data_enabled")
    if data_enabled is not None and not isinstance(data_enabled, bool):
        logger.warning(
            "xtquant 自愈：控制面 data_enabled 非 bool/null（%r），忽略请求", data_enabled
        )
        return None
    repair = payload.get("repair", False)
    if not isinstance(repair, bool):
        logger.warning("xtquant 自愈：控制面 repair 非 bool（%r），忽略请求", repair)
        return None
    return ControlRequest(
        request_id=request_id,
        data_enabled=data_enabled,
        repair=repair,
        requested_at=str(payload.get("requested_at") or ""),
    )


def mark_control_applied(
    path: str | os.PathLike[str],
    payload: Mapping[str, Any],
    *,
    applied_at: str,
    action: str,
) -> bool:
    """原子回写控制面：保留原字段 + 追加 ``applied_at`` / ``applied_action``。

    回写失败只 warning（调用方靠内存 ``request_id`` 去重，本轮不会重复执行）。
    """
    updated = dict(payload)
    updated["applied_at"] = applied_at
    updated["applied_action"] = action
    ok = True
    try:
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(Path(path), updated)
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("xtquant 自愈：控制面 applied_at 回写失败（本轮仍按已处理）: %s", exc)
        ok = False
    return ok


def build_selfheal_status(
    *,
    checked_at: str,
    data_enabled: bool,
    userdata_dir: str,
    engine_state: str,
    quote_state: str,
    quote_source: str,
    last_repair_at: str | None,
    repair_count: int,
    last_error: str,
) -> dict[str, Any]:
    """构造状态 payload（枚举越界归一为 ``unknown``，保证 schema 稳定）。"""
    normalized_engine = engine_state if engine_state in ENGINE_STATES else "unknown"
    normalized_quote = quote_state if quote_state in QUOTE_STATES else QUOTE_UNKNOWN
    return {
        "schema": SCHEMA_VERSION,
        "checked_at": str(checked_at),
        "data_enabled": bool(data_enabled),
        "userdata_dir": str(userdata_dir or ""),
        "engine_state": normalized_engine,
        "quote_state": normalized_quote,
        "quote_source": str(quote_source or ""),
        "last_repair_at": None if last_repair_at is None else str(last_repair_at),
        "repair_count": max(0, int(repair_count)),
        "last_error": str(last_error or ""),
    }


#: 引擎状态枚举（状态文件 schema 与决策面共用，唯一定义在此，决策面 import 使用）。
ENGINE_STARTED = "started"
ENGINE_FAILED = "failed"
ENGINE_RESTARTING = "restarting"
ENGINE_UNKNOWN = "unknown"
ENGINE_STATES: frozenset[str] = frozenset(
    {ENGINE_STARTED, ENGINE_FAILED, ENGINE_RESTARTING, ENGINE_UNKNOWN}
)


def write_selfheal_status(path: str | os.PathLike[str], payload: Mapping[str, Any]) -> bool:
    """原子写状态文件；失败只 warning（自愈面故障不得掀翻 launcher 主循环）。"""
    ok = True
    try:
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(Path(path), dict(payload))
    except (OSError, TypeError, ValueError) as exc:
        logger.warning("xtquant 自愈：状态文件写入失败（不影响主循环）: %s (%s)", path, exc)
        ok = False
    return ok


# ── web health 只读拉取 / 行情状态解析 ─────────────────────────────────────


def fetch_health_payload(
    url: str,
    *,
    timeout: float = DEFAULT_HEALTH_TIMEOUT_SEC,
    opener: Callable[..., Any] | None = None,
) -> dict[str, Any] | None:
    """只读拉取 web ``/api/health``；超时/拒绝连接/非 JSON 一律 ``None``（不抛）。"""
    open_url = opener if opener is not None else urllib.request.urlopen
    raw: bytes | None = None
    try:
        with open_url(url, timeout=max(0.05, float(timeout))) as response:
            raw = response.read()
    except Exception as exc:  # 只读探测：任何网络/超时/响应异常都降级为 unknown
        logger.debug("xtquant 自愈：web health 拉取失败（行情状态记 unknown）: %s", exc)
    if raw is None:
        return None
    payload: Any = None
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.debug("xtquant 自愈：web health 响应非合法 JSON（行情状态记 unknown）: %s", exc)
    return payload if isinstance(payload, dict) else None


def parse_quote_state(
    health: Mapping[str, Any] | None,
    stale_threshold_sec: float = DEFAULT_QUOTE_STALE_SEC,
) -> tuple[str, str]:
    """从 ``/api/health`` 响应解析 ``(quote_state, quote_source)``。

    判定只看 ``quote.last_emit_age_sec`` / ``quote.emit_count`` / ``quote.source``：
    未推送过（字段缺失 / emit_count<=0）⇒ ``none``；最近一条年龄 > 阈值 ⇒ ``stale``；
    否则 ``active``；health 不可用（None/形状不符）⇒ ``unknown``。
    """
    if not isinstance(health, Mapping):
        return QUOTE_UNKNOWN, ""
    quote = health.get("quote")
    if not isinstance(quote, Mapping):
        return QUOTE_UNKNOWN, ""
    source = str(quote.get("source") or "")
    age = quote.get("last_emit_age_sec")
    emit_count = quote.get("emit_count")
    if age is None or not isinstance(emit_count, int) or emit_count <= 0:
        return QUOTE_NONE, source
    try:
        age_sec = float(age)
    except (TypeError, ValueError):
        return QUOTE_NONE, source
    if not math.isfinite(age_sec) or age_sec < 0:
        return QUOTE_NONE, source
    threshold = max(0.0, float(stale_threshold_sec))
    return (QUOTE_STALE if age_sec > threshold else QUOTE_ACTIVE), source


__all__ = [
    "CANDIDATE_SOURCE_ENV",
    "CANDIDATE_SOURCE_KNOWN_PATH",
    "CANDIDATE_SOURCE_PROCESS",
    "CANDIDATE_SOURCE_REGISTRY",
    "CONTROL_FILENAME",
    "DEFAULT_HEALTH_TIMEOUT_SEC",
    "DEFAULT_KNOWN_QMT_ROOTS",
    "DEFAULT_QUOTE_STALE_SEC",
    "ENGINE_FAILED",
    "ENGINE_RESTARTING",
    "ENGINE_STARTED",
    "ENGINE_STATES",
    "ENGINE_UNKNOWN",
    "MT_INTEL_DATA_DIR_ENV",
    "QUOTE_ACTIVE",
    "QUOTE_NONE",
    "QUOTE_STALE",
    "QUOTE_STATES",
    "QUOTE_UNKNOWN",
    "SCHEMA_VERSION",
    "STATUS_FILENAME",
    "USERDATA_MINI_DIRNAME",
    "USER_ENV_REGISTRY_KEY",
    "XTQUANT_DATA_ENABLED_ENV",
    "XTQUANT_ONLY_ENV",
    "XTQUANT_STATE_SUBDIR",
    "XTQUANT_USERDATA_DIR_ENV",
    "ControlRequest",
    "UserdataCandidate",
    "build_selfheal_status",
    "build_xtquant_env",
    "detect_userdata_candidate",
    "detect_userdata_dir",
    "fetch_health_payload",
    "iter_userdata_candidates",
    "mark_control_applied",
    "parse_control_request",
    "parse_quote_state",
    "persist_user_env",
    "read_control",
    "resolve_xtquant_state_dir",
    "write_selfheal_status",
]
