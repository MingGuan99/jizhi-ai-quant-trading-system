"""BigQMT-only 外部进程编排、预检和单实例租约。

启动仅接受带真实 QMT/Redis/bridge 命令、已存在且摘要匹配的 bridge payload，
并逐进程执行健康检查；示例配置中的占位载荷会明确返回 ``BLOCKED``。任何
MiniQMT 镜像或旧 launcher 命令都会在 ``Popen`` 前被拒绝，真实启动仍受
``MT_LIVE_TRADING_ALLOW=1`` 人工实盘门控约束。
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib
import io
import json
import logging
import os
import re
import shlex
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, cast

from my_trader_pkg.env_utils import env_str_raw

try:
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.13 is the project baseline
    tomllib = cast(Any, None)

_APP_ROOT = Path(__file__).resolve().parents[1]
if str(_APP_ROOT) not in sys.path:
    sys.path.insert(0, str(_APP_ROOT))


logger = logging.getLogger("bigqmt.launcher")
_SINGLEFLIGHT: Any = None


@contextlib.contextmanager
def _suppress_config_diagnostics(enabled: bool) -> Any:
    """Keep ConfigManager's human diagnostics off a JSON stdout stream."""
    if not enabled:
        yield
        return
    config_logger = logging.getLogger("my_trader_pkg.configs.manager")
    previous = config_logger.disabled
    config_logger.disabled = True
    try:
        yield
    finally:
        config_logger.disabled = previous


def _singleflight() -> Any:
    """惰性加载共享单飞原语，隔离旧配置包的 import 期诊断输出。"""
    global _SINGLEFLIGHT
    if _SINGLEFLIGHT is None:
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            _SINGLEFLIGHT = importlib.import_module("my_trader_pkg.common.singleflight")
    return _SINGLEFLIGHT


BACKEND = "bigqmt_rpc"
PROFILE_EDITION = "bigqmt_only"
DATA_PROVIDER = "miniquote_xtdata_realtime"
DEFAULT_CONFIG = _APP_ROOT / "configs" / "editions" / "bigqmt_only.toml"
MINIQMT_PROCESS_NAMES = frozenset({"xtminiqmt.exe", "miniquote.exe"})
# 行情域可独立声明 conn_mode/data_port；以下字段会让 BigQMT 执行域
# 隐式回到 MiniQMT/直连交易，因此仍由 launcher fail-closed。
_DIRECT_EXECUTION_KEYS = frozenset(
    {
        "xttrader",
        "execution_port",
        "execution_facade",
        "trader_enabled",
        "exec_enabled",
    }
)


class BigQmtConfigError(ValueError):
    """canonical BigQMT profile 不满足 fail-closed 约束。"""


class BigQmtLeaseBusy(RuntimeError):
    """同一 bridge/account/client/backend 已有活跃租约。"""


class BigQmtLaunchBlocked(RuntimeError):
    """外部进程启动前置条件不满足。"""


@dataclass(frozen=True, slots=True)
class BigQmtProcessSpec:
    """一个由 BigQMT-only 启动器拥有的外部进程。"""

    role: str
    command: tuple[str, ...]
    working_dir: Path
    health_command: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class BigQmtLaunchPlan:
    """经完整校验后才允许交给编排器的启动计划。"""

    qmt: BigQmtProcessSpec
    bridge: BigQmtProcessSpec
    redis: BigQmtProcessSpec
    payload_path: Path
    payload_sha256: str
    redis_host: str
    redis_port: int
    redis_probe_timeout_seconds: float = 3.0

    @property
    def processes(self) -> tuple[BigQmtProcessSpec, ...]:
        # Redis 必须先于 QMT 和 bridge；后两者的健康探针可能依赖它。
        return (self.redis, self.qmt, self.bridge)


@dataclass(frozen=True, slots=True)
class BigQmtLaunchResult:
    """编排结果；失败始终是 BLOCKED，不把部分启动当作 PASS。"""

    status: str
    started_roles: tuple[str, ...] = ()
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "backend": BACKEND,
            "started_roles": list(self.started_roles),
            "process_start": self.status == "PASS",
            **({"error": self.error} if self.error else {}),
        }


@dataclass(frozen=True, slots=True)
class BigQmtIdentity:
    bridge_id: str
    account_id: str
    client_id: str
    backend: str = BACKEND

    def as_dict(self) -> dict[str, str]:
        return {
            "bridge_id": self.bridge_id,
            "account_id": self.account_id,
            "client_id": self.client_id,
            "backend": self.backend,
        }

    @classmethod
    def from_config(cls, config: Mapping[str, Any]) -> BigQmtIdentity:
        bigqmt = _nested(config, "xtquant.bigqmt")
        if not isinstance(bigqmt, Mapping):
            raise BigQmtConfigError("缺少 [xtquant.bigqmt] 配置")
        values = {
            name: str(bigqmt.get(name, "")).strip()
            for name in ("bridge_id", "account_id", "client_id")
        }
        missing = [name for name, value in values.items() if not value]
        if missing:
            raise BigQmtConfigError(f"BigQMT 身份字段为空: {', '.join(missing)}")
        return cls(**values)


@dataclass(frozen=True, slots=True)
class BigQmtLeaseSettings:
    path: Path
    ttl_seconds: float = 30.0
    heartbeat_seconds: float = 10.0

    @classmethod
    def from_config(
        cls, config: Mapping[str, Any], *, base_dir: Path | None = None
    ) -> BigQmtLeaseSettings:
        raw = _nested(config, "xtquant.bigqmt.lease")
        if not isinstance(raw, Mapping):
            raise BigQmtConfigError("缺少 [xtquant.bigqmt.lease] 配置")
        path_value = env_str_raw("BIGQMT_LEASE_PATH", "").strip() or raw.get("path")
        if not path_value:
            raise BigQmtConfigError("BigQMT 租约 path 为空")
        path = Path(os.path.expandvars(os.path.expanduser(str(path_value))))
        if not path.is_absolute():
            path = (base_dir or Path.cwd()) / path
        try:
            ttl = float(raw.get("ttl_seconds", 30))
            heartbeat = float(raw.get("heartbeat_seconds", 10))
        except (TypeError, ValueError) as exc:
            raise BigQmtConfigError("租约 ttl/heartbeat 必须为数字") from exc
        if ttl <= 0 or heartbeat <= 0 or heartbeat >= ttl:
            raise BigQmtConfigError("租约必须满足 0 < heartbeat_seconds < ttl_seconds")
        return cls(path=path, ttl_seconds=ttl, heartbeat_seconds=heartbeat)


def _nested(mapping: Mapping[str, Any], path: str) -> Any:
    value: Any = mapping
    for part in path.split("."):
        if not isinstance(value, Mapping) or part not in value:
            return None
        value = value[part]
    return value


def _domain_declarations(config: Mapping[str, Any]) -> tuple[Any, Any]:
    """读取显式 data/execution 域，兼容旧别名但以新字段为准。"""
    profile = config.get("profile")
    profile_map = profile if isinstance(profile, Mapping) else {}
    data = profile_map.get("data")
    data_map = data if isinstance(data, Mapping) else {}
    execution = profile_map.get("execution")
    execution_map = execution if isinstance(execution, Mapping) else {}
    data_profile = (
        profile_map.get("data_profile")
        or data_map.get("profile")
        or data_map.get("provider")
        or profile_map.get("data_provider")
        or config.get("data_profile")
        or config.get("data_provider")
        or _nested(config, "data.profile")
        or _nested(config, "data.provider")
    )
    execution_profile = (
        profile_map.get("execution_profile")
        or execution_map.get("profile")
        or execution_map.get("backend")
        or profile_map.get("execution_backend")
        or config.get("execution_profile")
        or config.get("execution_backend")
        or _nested(config, "execution.profile")
        or _nested(config, "execution.backend")
    )
    return data_profile, execution_profile


def _profile_config_values(config: Mapping[str, Any]) -> dict[str, Any]:
    """把 BigQMT TOML 的 canonical 字段映射到 ConfigManager schema。

    TOML 是发行入口的载荷格式，ConfigManager 仍是运行期唯一配置源；
    这里仅做一次显式的结构化映射，避免 launcher 和 engine 各自解析一份
    backend 配置。未登记的进程编排字段（manifest/lease/transport 等）不
    进入运行期配置。
    """
    xtquant = config.get("xtquant")
    if not isinstance(xtquant, Mapping):
        return {}
    bigqmt = xtquant.get("bigqmt")
    if not isinstance(bigqmt, Mapping):
        return {}
    data_profile, execution_profile = _domain_declarations(config)
    values: dict[str, Any] = {
        # 兼容现有执行装配入口；行情源只由显式 data_profile 消费，
        # 不能从这个 backend 推导为 BigQMT data provider。
        "xtquant.backend": execution_profile or xtquant.get("backend"),
    }
    if data_profile:
        values["xtquant.data_profile"] = data_profile
    if execution_profile:
        values["xtquant.execution_profile"] = execution_profile
    field_names = (
        "bridge_id",
        "account_id",
        "client_id",
        "redis_host",
        "redis_port",
        "redis_db",
        "redis_namespace",
        "redis_password_ref",
        "schema_version",
        "history_mode",
        "data_heartbeat_sec",
        "data_stale_sec",
        "execution_heartbeat_sec",
        "execution_rpc_timeout_sec",
        "recovery_timeout_sec",
        "reconnect_backoff_sec",
        "cursor_dir",
        "required_capabilities",
    )
    for name in field_names:
        value = bigqmt.get(name)
        if value is None and name == "history_mode":
            value = _nested(config, "profile.history_mode") or config.get("history_mode")
        if value is None and name in {"redis_host", "redis_port", "redis_db"}:
            redis = bigqmt.get("redis")
            if isinstance(redis, Mapping):
                redis_keys = {"redis_host": "host", "redis_port": "port", "redis_db": "db"}
                redis_key = redis_keys[name]
                value = redis.get(redis_key)
        if value is None:
            continue
        if name in {"required_capabilities"} and isinstance(value, (list, tuple)):
            value = ",".join(str(item).strip() for item in value if str(item).strip())
        elif name == "reconnect_backoff_sec" and isinstance(value, (list, tuple)):
            value = ",".join(str(item) for item in value)
        values[f"xtquant.bigqmt.{name}"] = value
    return values


def apply_profile_to_config_manager(config: Mapping[str, Any]) -> Any:
    """将已校验的 canonical profile 注入当前进程 ConfigManager。

    只有显式 BigQMT launcher 调用此函数；普通 ``run_hft_engine`` 进程仍由
    ConfigManager 的 env/YAML 机制决定 backend，因此 direct 默认保持不变。
    """
    values = _profile_config_values(config)
    if str(values.get("xtquant.backend", "")).strip().lower() != BACKEND:
        return None
    from my_trader_pkg.configs import get_config

    manager = get_config()
    for key, value in values.items():
        if not manager.set(key, value):
            raise BigQmtConfigError(f"无法将 canonical profile 写入 ConfigManager: {key}")
    violations = manager.validate_backend_config(require_fields=True)
    if violations:
        raise BigQmtConfigError("ConfigManager backend 校验失败: " + "; ".join(violations))
    return manager


def load_config(path: str | os.PathLike[str] = DEFAULT_CONFIG) -> dict[str, Any]:
    """读取 TOML canonical 配置，并同步显式 BigQMT profile 到 ConfigManager。"""
    candidate = Path(path).expanduser()
    if not candidate.is_file():
        raise BigQmtConfigError(f"配置文件不存在: {candidate}")
    if tomllib is None:
        raise BigQmtConfigError("当前 Python 缺少 tomllib")
    try:
        value = tomllib.loads(candidate.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError) as exc:
        raise BigQmtConfigError(f"配置文件无法解析: {candidate}") from exc
    if not isinstance(value, dict):
        raise BigQmtConfigError("配置根必须是 TOML table")
    # 仅对完整通过 launcher 校验的显式 profile 注入，避免坏 TOML 污染
    # 运行期单例；direct/历史 profile 不会改变 ConfigManager 默认行为。
    if not validate_config(value):
        # ConfigManager 的首次加载会输出历史兼容诊断横幅；launcher 的
        # ``--json`` 是机器接口，不能让该诊断污染 stdout。
        with contextlib.redirect_stdout(io.StringIO()):
            apply_profile_to_config_manager(value)
    return value


def validate_config(config: Mapping[str, Any]) -> tuple[str, ...]:
    """返回配置违规；空元组表示结构通过。"""
    from scripts.check_bigqmt_preflight import MINIQMT_DATA_PROFILES

    errors: list[str] = []
    backend = _nested(config, "xtquant.backend")
    data_profile, execution_profile = _domain_declarations(config)
    if execution_profile != BACKEND:
        errors.append(f"profile.execution_profile 必须为 {BACKEND!r}，实际为 {execution_profile!r}")
    if not isinstance(data_profile, str) or not data_profile.strip():
        errors.append("profile.data_profile 必须显式声明 MiniQMT 行情 profile")
    elif data_profile.strip().lower() in {BACKEND, "bigqmt", "bigqmt_rpc"}:
        errors.append("BigQMT execution profile 禁止把 bigqmt_rpc 设为 data provider")
    elif data_profile.strip().lower() not in MINIQMT_DATA_PROFILES:
        errors.append("profile.data_profile 必须为 MiniQMT/miniquote 行情 profile")
    if backend not in (None, "", BACKEND):
        errors.append(f"xtquant.backend 必须为空或为 {BACKEND!r}，实际为 {backend!r}")

    profile = _nested(config, "profile")
    if not isinstance(profile, Mapping) or profile.get("edition") != PROFILE_EDITION:
        errors.append("profile.edition 必须为 'bigqmt_only'")
    history_mode = _nested(config, "profile.history_mode") or config.get("history_mode")
    if history_mode != "disabled":
        errors.append("BigQMT-only live profile 的 history_mode 必须为 'disabled'")

    xtquant = _nested(config, "xtquant")
    if isinstance(xtquant, Mapping):
        direct = sorted(key for key in xtquant if str(key) in _DIRECT_EXECUTION_KEYS)
        if direct:
            errors.append(f"BigQMT execution 禁止 direct/MiniQMT 交易字段: {', '.join(direct)}")
    else:
        errors.append("缺少 [xtquant] 配置")

    try:
        identity = BigQmtIdentity.from_config(config)
    except BigQmtConfigError as exc:
        errors.append(str(exc))
    else:
        if identity.backend != BACKEND:
            errors.append("租约身份 backend 必须为 bigqmt_rpc")

    bigqmt = _nested(config, "xtquant.bigqmt")
    if not isinstance(bigqmt, Mapping) or bigqmt.get("transport") != "redis":
        errors.append("xtquant.bigqmt.transport 必须固定为 'redis'")
    redis = _nested(config, "xtquant.bigqmt.redis")
    if not isinstance(redis, Mapping):
        errors.append("缺少 [xtquant.bigqmt.redis] 配置")
    elif str(redis.get("host", "")).strip().lower() not in {"127.0.0.1", "localhost", "::1"}:
        errors.append("Redis 只允许 loopback host")

    manifest = config.get("manifest")
    if not isinstance(manifest, Mapping):
        errors.append("缺少 [manifest] 配置")
    else:
        if manifest.get("backend") != BACKEND:
            errors.append("manifest.backend 必须为 bigqmt_rpc")
        coexistence = {str(item).lower() for item in manifest.get("coexistence_process_names", ())}
        if not MINIQMT_PROCESS_NAMES.issubset(coexistence):
            errors.append(
                "manifest.coexistence_process_names 必须包含 XtMiniQmt.exe 和 miniquote.exe"
            )
        if not manifest.get("bigqmt_process_names"):
            errors.append("manifest.bigqmt_process_names 不能为空")
        payload_sha = str(manifest.get("payload_sha256", "")).strip().lower()
        if not re.fullmatch(r"[0-9a-f]{64}", payload_sha):
            errors.append("manifest.payload_sha256 必须为 64 位 SHA-256")
        if not manifest.get("bridge_command"):
            errors.append("manifest.bridge_command 不能为空")
        if not manifest.get("bridge_health_probe"):
            errors.append("manifest.bridge_health_probe 不能为空")
    try:
        BigQmtLeaseSettings.from_config(config, base_dir=_APP_ROOT)
    except BigQmtConfigError as exc:
        errors.append(str(exc))
    return tuple(errors)


_PLACEHOLDER_RE = re.compile(r"(?:<[^>]+>|replace[-_]with|TODO|TBD)", re.IGNORECASE)
_FORBIDDEN_LAUNCH_RE = re.compile(
    r"(?:xtminiqmt|miniquote|mini[_-]?qmt|run[_-]?xtquant[_-]?launcher|"
    r"run[_-]?miniqmt|old[_-]?launcher)",
    re.IGNORECASE,
)


def _command(value: Any, *, role: str) -> tuple[str, ...]:
    """解析一个不可变 argv；拒绝 shell 字符串、占位符和旧通道。"""
    if isinstance(value, str):
        # 允许以字符串配置，但在此处拆成 argv，永不交给 shell=True。
        try:
            values = tuple(shlex.split(value, posix=True))
        except ValueError as exc:
            raise BigQmtLaunchBlocked(f"{role} command 无法解析: {exc}") from exc
    elif isinstance(value, (list, tuple)):
        if any(item is None for item in value):
            values = ()
        else:
            values = tuple(str(item).strip() for item in value)
    else:
        values = ()
    if not values or any(not item for item in values):
        raise BigQmtLaunchBlocked(f"缺少 {role} command（真实进程命令未提供）")
    joined = " ".join(values)
    if _PLACEHOLDER_RE.search(joined):
        raise BigQmtLaunchBlocked(f"{role} command 仍是占位值，拒绝启动")
    if _FORBIDDEN_LAUNCH_RE.search(joined):
        raise BigQmtLaunchBlocked(f"{role} command 命中 MiniQMT/旧 launcher 禁止模式")
    return values


def _path_value(value: Any, *, role: str, base_dir: Path) -> Path:
    if not isinstance(value, (str, os.PathLike)) or not str(value).strip():
        raise BigQmtLaunchBlocked(f"缺少 {role} working_dir（真实路径未提供）")
    path = Path(os.path.expandvars(os.path.expanduser(str(value))))
    if not path.is_absolute():
        path = base_dir / path
    if not path.is_dir():
        raise BigQmtLaunchBlocked(f"{role} working_dir 不存在: {path}")
    return path


def _manifest_value(manifest: Mapping[str, Any], *keys: str) -> Any:
    for key in keys:
        value = manifest.get(key)
        if value is not None:
            return value
    return None


def _payload(manifest: Mapping[str, Any], *, base_dir: Path) -> tuple[Path, str]:
    raw_path = manifest.get("payload_path") or manifest.get("bridge_payload_path")
    if not isinstance(raw_path, (str, os.PathLike)) or not str(raw_path).strip():
        raise BigQmtLaunchBlocked("缺少 bridge payload_path，无法证明要启动的载荷")
    path = Path(os.path.expandvars(os.path.expanduser(str(raw_path))))
    if not path.is_absolute():
        path = base_dir / path
    if not path.is_file():
        raise BigQmtLaunchBlocked(f"bridge payload 不存在: {path}")
    expected = str(manifest.get("payload_sha256", "")).strip().lower()
    if not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise BigQmtLaunchBlocked("payload_sha256 缺少真实 64 位摘要")
    try:
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError as exc:
        raise BigQmtLaunchBlocked(f"bridge payload 无法读取: {path}") from exc
    if digest != expected:
        raise BigQmtLaunchBlocked(
            f"bridge payload SHA-256 不匹配: expected={expected}, actual={digest}"
        )
    return path, digest


def build_launch_plan(
    config: Mapping[str, Any], *, base_dir: Path | None = None
) -> BigQmtLaunchPlan:
    """构造 BigQMT-only 进程计划；任何缺失真实载荷/命令均直接 BLOCKED。"""
    errors = validate_config(config)
    if errors:
        raise BigQmtLaunchBlocked("；".join(errors))
    manifest = config.get("manifest")
    if not isinstance(manifest, Mapping):
        raise BigQmtLaunchBlocked("缺少 manifest，拒绝启动外部进程")
    root = (base_dir or _APP_ROOT).resolve()
    payload_path, payload_sha256 = _payload(manifest, base_dir=root)
    specs: dict[str, BigQmtProcessSpec] = {}
    command_keys = {
        "redis": ("redis_command", "redis_server_command"),
        "qmt": ("qmt_command", "bigqmt_command", "qmt_process_command"),
        "bridge": ("bridge_command",),
    }
    working_dir_keys = {
        "redis": ("redis_working_dir", "redis_cwd"),
        "qmt": ("qmt_working_dir", "bigqmt_working_dir", "qmt_cwd"),
        "bridge": ("bridge_working_dir", "bridge_cwd"),
    }
    health_keys = {
        "redis": ("redis_health_command", "redis_probe_command"),
        "qmt": ("qmt_health_command", "bigqmt_health_command"),
        "bridge": ("bridge_health_command", "bridge_probe_command"),
    }
    for role in ("redis", "qmt", "bridge"):
        command = _command(_manifest_value(manifest, *command_keys[role]), role=role)
        cwd = _path_value(
            _manifest_value(manifest, *working_dir_keys[role]),
            role=role,
            base_dir=root,
        )
        health = _command(_manifest_value(manifest, *health_keys[role]), role=f"{role} health")
        specs[role] = BigQmtProcessSpec(role, command, cwd, health)
    redis = _nested(config, "xtquant.bigqmt.redis")
    if not isinstance(redis, Mapping):
        raise BigQmtLaunchBlocked("缺少 Redis 配置，拒绝启动外部进程")
    host = str(redis.get("host", "")).strip()
    try:
        port = int(str(redis.get("port")))
    except (TypeError, ValueError) as exc:
        raise BigQmtLaunchBlocked("Redis port 必须为整数") from exc
    if host.lower() not in {"127.0.0.1", "localhost", "::1"} or not 1 <= port <= 65535:
        raise BigQmtLaunchBlocked("Redis 启动仅允许本机合法端口")
    try:
        timeout = float(redis.get("connect_timeout_seconds", 3.0))
    except (TypeError, ValueError) as exc:
        raise BigQmtLaunchBlocked("Redis connect_timeout_seconds 必须为数字") from exc
    if timeout <= 0:
        raise BigQmtLaunchBlocked("Redis connect_timeout_seconds 必须大于 0")
    return BigQmtLaunchPlan(
        qmt=specs["qmt"],
        bridge=specs["bridge"],
        redis=specs["redis"],
        payload_path=payload_path,
        payload_sha256=payload_sha256,
        redis_host=host,
        redis_port=port,
        redis_probe_timeout_seconds=timeout,
    )


def _live_gate_enabled() -> bool:
    """真实启动沿用人工实盘总闸；默认未设置即拒绝。"""
    return env_str_raw("MT_LIVE_TRADING_ALLOW", "").strip() == "1"


class BigQmtProcessOrchestrator:
    """按 Redis→QMT→bridge 顺序启动，并对每一步做可注入健康检查。"""

    def __init__(
        self,
        plan: BigQmtLaunchPlan,
        *,
        popen: Any = subprocess.Popen,
        health_probe: Any | None = None,
        sleep: Any = time.sleep,
        monotonic: Any = time.monotonic,
        live_gate: Any = _live_gate_enabled,
    ) -> None:
        self.plan = plan
        self._popen = popen
        self._health_probe = health_probe
        self._sleep = sleep
        self._monotonic = monotonic
        self._live_gate = live_gate
        self._processes: dict[str, Any] = {}

    def _default_health(self, spec: BigQmtProcessSpec, process: Any) -> bool:
        if process.poll() is not None:
            return False
        if spec.role == "redis":
            reachable = False
            try:
                with socket.create_connection(
                    (self.plan.redis_host, self.plan.redis_port),
                    timeout=self.plan.redis_probe_timeout_seconds,
                ):
                    reachable = True
            except (OSError, ValueError):
                # 连接失败 = 明确不可达（不是「未知」）：保持保守的 unhealthy 判定，
                # 不把异常折叠成成功继续放行。
                reachable = False
            if not reachable:
                return False
        completed: subprocess.CompletedProcess[Any] | None = None
        try:
            completed = subprocess.run(
                list(spec.health_command),
                cwd=str(spec.working_dir),
                capture_output=True,
                check=False,
                timeout=5.0,
                shell=False,
            )
        except (OSError, subprocess.SubprocessError):
            # 健康命令无法执行 = 健康未知，同样按不健康处理（fail-closed）。
            completed = None
        if completed is None:
            return False
        return completed.returncode == 0 and process.poll() is None

    def _healthy(self, spec: BigQmtProcessSpec, process: Any) -> bool:
        if process.poll() is not None:
            return False
        if self._health_probe is not None:
            return bool(self._health_probe(spec, process))
        return self._default_health(spec, process)

    def _cleanup(self) -> None:
        for process in reversed(tuple(self._processes.values())):
            try:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=2.0)
            except (OSError, subprocess.SubprocessError, TimeoutError):
                with contextlib.suppress(OSError, AttributeError):
                    process.kill()
        self._processes.clear()

    def start(self, *, timeout_seconds: float = 20.0) -> BigQmtLaunchResult:
        if not self._live_gate():
            return BigQmtLaunchResult("BLOCKED", error="MT_LIVE_TRADING_ALLOW=1 人工实盘门控未开启")
        if timeout_seconds <= 0:
            return BigQmtLaunchResult("BLOCKED", error="启动健康检查超时必须大于 0")
        started: list[str] = []
        deadline = self._monotonic() + timeout_seconds
        try:
            for spec in self.plan.processes:
                process = self._popen(
                    list(spec.command),
                    cwd=str(spec.working_dir),
                    shell=False,
                    start_new_session=True,
                )
                self._processes[spec.role] = process
                started.append(spec.role)
                while self._monotonic() < deadline:
                    if self._healthy(spec, process):
                        break
                    if process.poll() is not None:
                        raise BigQmtLaunchBlocked(f"{spec.role} 进程提前退出")
                    self._sleep(0.1)
                else:
                    raise BigQmtLaunchBlocked(f"{spec.role} 健康检查超时")
            return BigQmtLaunchResult("PASS", tuple(started))
        except Exception as exc:
            # 探针/启动器的任意普通异常都只能落到 BLOCKED；健康未知时不放行。
            self._cleanup()
            return BigQmtLaunchResult("BLOCKED", tuple(started), str(exc))

    def stop(self) -> None:
        """仅停止本次由编排器创建的子进程。"""
        self._cleanup()


def _read_holder(path: Path) -> tuple[int, Any] | None:
    raw: Any = None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        pid = int(raw["pid"])
    except (OSError, ValueError, TypeError, KeyError, json.JSONDecodeError):
        raw = None
        pid = 0
    if raw is None or pid <= 0:
        return None
    return pid, raw


def _write_holder(fd: int, identity: BigQmtIdentity, *, ttl_seconds: float) -> None:
    now = time.time()
    payload = {
        **identity.as_dict(),
        "pid": os.getpid(),
        "create_time": _process_create_time(),
        "acquired_at": now,
        "heartbeat_at": now,
        "expires_at": now + ttl_seconds,
    }
    os.write(
        fd,
        json.dumps(payload, ensure_ascii=False, sort_keys=True, allow_nan=False).encode("utf-8"),
    )


def _process_create_time() -> float | None:
    value = _singleflight().proc_create_time(os.getpid())
    parsed: float | None = None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        parsed = None
    return parsed


class BigQmtLease:
    """BigQMT 身份租约；底层抢占复用共享 ``singleflight`` 原语。"""

    def __init__(self, settings: BigQmtLeaseSettings, identity: BigQmtIdentity) -> None:
        self.settings = settings
        self.identity = identity
        self._held = False
        self._create_time = _process_create_time()
        self._heartbeat_stop: threading.Event | None = None
        self._heartbeat_thread: threading.Thread | None = None

    def acquire(self) -> BigQmtLease:
        self.settings.path.parent.mkdir(parents=True, exist_ok=True)
        result = _singleflight().acquire_single_flight(
            self.settings.path,
            read_holder=_read_holder,
            holder_alive=lambda pid, holder: _singleflight().psutil_holder_alive(
                pid,
                holder.get("create_time") if isinstance(holder, Mapping) else None,
            ),
            payload_writer=lambda fd: _write_holder(
                fd, self.identity, ttl_seconds=self.settings.ttl_seconds
            ),
            attempts=3,
            log=logger,
            tag="bigqmt",
        )
        if not result.acquired:
            raise BigQmtLeaseBusy(f"BigQMT 租约被占用: {self.settings.path} ({result.reason})")
        self._held = True
        return self

    def heartbeat(self) -> None:
        """刷新本进程租约；不改变身份字段。"""
        if not self._held:
            raise RuntimeError("租约尚未取得")
        holder = _read_holder(self.settings.path)
        if holder is None or holder[0] != os.getpid():
            raise BigQmtLeaseBusy("租约身份已变化，拒绝刷新")
        payload = dict(holder[1])
        now = time.time()
        payload["heartbeat_at"] = now
        payload["expires_at"] = now + self.settings.ttl_seconds
        from my_trader_pkg.common.atomic_io import atomic_write_json

        atomic_write_json(self.settings.path, payload, durable=True)

    def start_heartbeat(self) -> None:
        """在持有租约期间按配置刷新 TTL，避免长驻 HFT 进程租约过期。"""
        if not self._held:
            raise RuntimeError("租约尚未取得")
        if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
            return
        stop = threading.Event()
        self._heartbeat_stop = stop

        def _run() -> None:
            interval = max(0.1, float(self.settings.heartbeat_seconds))
            while not stop.wait(interval):
                try:
                    self.heartbeat()
                except Exception:
                    logger.critical("BigQMT 租约心跳失败，租约将在 TTL 后失效", exc_info=True)
                    return

        thread = threading.Thread(target=_run, name="bigqmt-lease-heartbeat", daemon=True)
        self._heartbeat_thread = thread
        thread.start()

    def stop_heartbeat(self) -> None:
        """停止租约心跳线程；幂等。"""
        stop = self._heartbeat_stop
        thread = self._heartbeat_thread
        self._heartbeat_stop = None
        self._heartbeat_thread = None
        if stop is not None:
            stop.set()
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=max(0.1, float(self.settings.heartbeat_seconds)) + 0.5)

    def release(self) -> bool:
        self.stop_heartbeat()
        if not self._held:
            return False
        released = _singleflight().release_single_flight(
            self.settings.path,
            read_holder=_read_holder,
            extra_matches=lambda holder: (
                isinstance(holder, Mapping)
                and holder.get("bridge_id") == self.identity.bridge_id
                and holder.get("account_id") == self.identity.account_id
                and holder.get("client_id") == self.identity.client_id
                and holder.get("backend") == BACKEND
                and (
                    self._create_time is None
                    or holder.get("create_time") is None
                    or _same_create_time(holder.get("create_time"), self._create_time)
                )
            ),
        )
        self._held = False
        return released

    def __enter__(self) -> BigQmtLease:
        return self.acquire()

    def __exit__(self, _exc_type: object, _exc: object, _tb: object) -> None:
        self.release()


def _same_create_time(value: Any, expected: float | None) -> bool:
    if expected is None or value is None:
        return True
    matches = False
    try:
        matches = abs(float(value) - expected) < _singleflight().CREATE_TIME_TOL_S
    except (TypeError, ValueError):
        matches = False
    return matches


def build_lease(config: Mapping[str, Any], *, base_dir: Path | None = None) -> BigQmtLease:
    errors = validate_config(config)
    if errors:
        raise BigQmtConfigError("；".join(errors))
    return BigQmtLease(
        BigQmtLeaseSettings.from_config(config, base_dir=base_dir or _APP_ROOT),
        BigQmtIdentity.from_config(config),
    )


def run_preflight(config: Mapping[str, Any]) -> Any:
    """调用只读 BigQMT preflight；该函数不会启动或停止进程。"""
    from scripts.check_bigqmt_preflight import check_bigqmt_preflight

    return check_bigqmt_preflight(config, require_bigqmt_only=True)


def start_external_processes(
    config: Mapping[str, Any],
    *,
    base_dir: Path | None = None,
    popen: Any = subprocess.Popen,
    health_probe: Any | None = None,
    live_gate: Any = _live_gate_enabled,
) -> tuple[BigQmtLaunchResult, BigQmtProcessOrchestrator | None]:
    """启动 BigQMT-only 三进程；计划或门控失败时绝不调用 Popen。"""
    plan = build_launch_plan(config, base_dir=base_dir)
    orchestrator = BigQmtProcessOrchestrator(
        plan,
        popen=popen,
        health_probe=health_probe,
        live_gate=live_gate,
    )
    return orchestrator.start(), orchestrator


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--preflight", action="store_true", help="运行只读证据预检")
    parser.add_argument("--acquire-lease", action="store_true", help="取得并立即释放一次单实例租约")
    parser.add_argument(
        "--start-bridge", action="store_true", help="按 BigQMT-only 计划启动 QMT/Redis/bridge"
    )
    parser.add_argument("--json", action="store_true", help="以 JSON 输出结果")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        # ConfigManager 首次加载会输出 env-only 诊断横幅；机器可读模式必须
        # 保证 stdout 首字节就是 JSON，诊断仍由非 JSON 模式保留原日志语义。
        with _suppress_config_diagnostics(args.json):
            if args.json:
                with contextlib.redirect_stdout(io.StringIO()):
                    config = load_config(args.config)
            else:
                config = load_config(args.config)
            errors = validate_config(config)
    except BigQmtConfigError as exc:
        result = {"status": "BLOCKED", "backend": BACKEND, "errors": [str(exc)]}
        print(
            json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
            if args.json
            else f"[BLOCKED] {exc}"
        )
        return 2

    if args.start_bridge:
        try:
            launch, _orchestrator = start_external_processes(config)
            result = launch.as_dict()
        except (BigQmtConfigError, BigQmtLaunchBlocked, OSError, ValueError) as exc:
            result = {"status": "BLOCKED", "backend": BACKEND, "error": str(exc)}
        print(
            json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
            if args.json
            else f"[{result['status']}] {result.get('error', 'BigQMT 外部进程启动失败')}"
        )
        return 0 if result["status"] == "PASS" else 2
    if errors:
        result = {"status": "BLOCKED", "backend": BACKEND, "errors": list(errors)}
        print(
            json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False)
            if args.json
            else "[BLOCKED] " + "；".join(errors)
        )
        return 2

    lease_result: dict[str, Any] = {"lease": "not_requested"}
    try:
        if args.acquire_lease:
            with build_lease(config):
                lease_result = {"lease": "acquired_and_released"}
        if args.preflight:
            preflight = run_preflight(config)
            lease_result["preflight"] = preflight.as_dict()
            status = "PASS" if preflight.passed else "BLOCKED"
        else:
            status = "CONFIG_VALID"
    except (BigQmtConfigError, BigQmtLeaseBusy, OSError, ValueError) as exc:
        status = "BLOCKED"
        lease_result["error"] = str(exc)
    lease_result.update({"status": status, "backend": BACKEND, "process_start": False})
    print(
        json.dumps(lease_result, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
        if args.json
        else f"[{status}] BigQMT 配置已检查；未启动任何进程"
    )
    return 0 if status in {"CONFIG_VALID", "PASS"} else 2


__all__ = [
    "BACKEND",
    "BigQmtConfigError",
    "BigQmtIdentity",
    "BigQmtLease",
    "BigQmtLeaseBusy",
    "BigQmtLeaseSettings",
    "BigQmtLaunchBlocked",
    "BigQmtLaunchPlan",
    "BigQmtLaunchResult",
    "BigQmtProcessOrchestrator",
    "BigQmtProcessSpec",
    "apply_profile_to_config_manager",
    "build_launch_plan",
    "build_lease",
    "load_config",
    "main",
    "run_preflight",
    "start_external_processes",
    "validate_config",
]


if __name__ == "__main__":
    raise SystemExit(main())
