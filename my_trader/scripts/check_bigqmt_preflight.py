#!/usr/bin/env python3
"""BigQMT-only live profile preflight (read-only, fail-closed).

The probe never imports ``xtquant`` and never starts/stops a process.  It checks
an already collected bridge/Redis/account/capability/manifest evidence bundle,
then records MiniQMT coexistence evidence.  Per the 2026-11-09 ruling, XtMiniQmt
and miniquote may run alongside the big QMT terminal; process/port presence is
recorded rather than treated as a violation.  Missing or malformed evidence is
still a failure even when an individual probe cannot run on the host.

G3/G4 只要求五项执行查询能力；G5 才在人工门控下要求执行写能力。
MiniQMT 数据 profile 独立声明，不从 BigQMT 执行预检推导行情健康。
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Sequence, cast

try:  # Python 3.11+; keeps this script importable in older test runners.
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - project requires Python 3.13
    tomllib = None  # type: ignore[assignment]

_SCRIPTS_DIR = Path(__file__).resolve().parent
if str(_SCRIPTS_DIR) not in sys.path:
    # 追加而非前置：本模块也会被 ``from scripts.check_bigqmt_preflight import ...``
    # 导入（launcher 预检分支 / 测试），此时 ``scripts/`` 不在 sys.path，同级子包
    # 追加 scripts 路径，保持脚本直跑与模块导入顺序一致。
    sys.path.append(str(_SCRIPTS_DIR))

# 外部系统工具输出的**解码单源**（规则 ``.trae/rules/os_tool_output_codec.md`` §2：
# 解码单源 = ``os_tool_output_codec.decode_os_output``，禁自写第二实现）。
# tasklist/netstat 的管道输出编码随调用方控制台 CP 漂移（交互控制台 UTF-8；
# ``CREATE_NO_WINDOW`` 生产形态 GBK），任何单一 ``encoding=`` 都会在另一形态静默解错。
from os_tool_output_codec import decode_os_output

SCHEMA_VERSION = "bigqmt-only-preflight.v1"
BACKEND = "bigqmt_rpc"
MINIQMT_PROCESS_NAMES = ("XtMiniQmt.exe", "miniquote.exe")
MINIQMT_PORT = 58610
# The canonical live profile uses MiniQMT + xtdata for market data.  Keep the
# accepted aliases in one place so the preflight gate has the same vocabulary
# as the xtquant factories; ``bigqmt_rpc`` is deliberately absent.
MINIQMT_DATA_PROFILES = frozenset(
    {"miniquote_xtdata", "miniquote_xtdata_realtime", "miniqmt_xtdata"}
)

# 探针超时按**探针类型**给足合理余量，不再全脚本共用一个 5.0s 硬超时。
# 2026-11-02 本机中文 Windows（≈470 进程）实测：
#   tasklist /FO CSV /NH（无过滤全量）        17.07 / 25.96 / 45.72 / 56.51 / 83.44 / 161.16 s
#   tasklist /FI "IMAGENAME eq <name>"（过滤）  0.30 ~ 1.00 s
#   netstat -ano -p TCP                       0.30 ~ 5.50 s
# 旧实现跑无过滤全量 tasklist + 统一 5.0s ⇒ 必然 TimeoutExpired，异常被吞成
# "tasklist probe failed"：把「探针太慢」错报成「探针不可用」，且 detail 丢掉原始错误。
# 现改为按禁止镜像名逐个过滤查询（快 1~2 个数量级），超时只留足观测上界余量，
# 不靠无脑大超时掩盖卡死。两值均为「本机实测上界 × 约 2~3 倍」。
PROCESS_PROBE_TIMEOUT_S = 10.0
PORT_PROBE_TIMEOUT_S = 15.0
OFFICIAL_MODULES = (
    "xtquant",
    "xtquant.xtdata",
    "xtquant.xttrader",
    "xtquant.xtdatacenter",
)
OFFICIAL_CALL_KEYS = (
    "xtdata.connect",
    "xtdata.subscribe_quote",
    "xtdata.subscribe_whole_quote",
    "xtdata.unsubscribe_quote",
    "xtdata.get_full_tick",
    "XtQuantTrader",
)
#: Read-only capabilities required by the G3/G4 **execution** gates.  Market
#: data belongs to the explicit MiniQMT/xtdata data profile and must not be
#: inferred from the BigQMT execution bridge.  The bridge keeps
#: ``BIGQMT_RPC_ALLOW_ORDER_METHODS=0`` and therefore never publishes order
#: methods in the capability handshake.
READ_ONLY_CAPABILITIES = (
    "execution.account",
    "execution.asset",
    "execution.positions",
    "execution.orders",
    "execution.trades",
)
#: Order-entry capabilities are only required right before the G5 manual
#: small-order window, when the server explicitly enables order methods.
ORDER_CAPABILITIES = ("execution.submit", "execution.cancel")
EXECUTION_CAPABILITIES = (
    "execution.account",
    "execution.asset",
    "execution.positions",
    "execution.orders",
    "execution.trades",
    "execution.submit",
    "execution.cancel",
)
REQUIRED_CAPABILITIES = EXECUTION_CAPABILITIES
STAGE_G3 = "g3"
STAGE_G5 = "g5"
#: Per-stage capability requirement.  ``--stage`` is explicit so the default
#: (no stage) uses the execution-only / configured-override behaviour.
_STAGE_REQUIRED_CAPABILITIES: dict[str, tuple[str, ...]] = {
    STAGE_G3: READ_ONLY_CAPABILITIES,
    STAGE_G5: EXECUTION_CAPABILITIES,
}
CAPABILITY_ALIASES: dict[str, tuple[str, ...]] = {
    # Legacy launcher evidence names are accepted only as aggregate evidence;
    # the resulting canonical capabilities are still checked below.
    "quotes": ("data.quote", "data.snapshot", "data.instrument_detail", "data.dividend_factors"),
    "orders": ("execution.orders", "execution.trades", "execution.submit", "execution.cancel"),
    "account_query": ("execution.account", "execution.asset"),
    "positions_query": ("execution.positions",),
}
_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")


@dataclass(frozen=True, slots=True)
class Check:
    name: str
    passed: bool
    detail: str = ""
    evidence: Mapping[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "passed": self.passed,
            "detail": self.detail,
            "evidence": dict(self.evidence),
        }


@dataclass(frozen=True, slots=True)
class PreflightResult:
    passed: bool
    checks: tuple[Check, ...]
    schema_version: str = SCHEMA_VERSION
    stage: str | None = None

    @property
    def failed(self) -> tuple[Check, ...]:
        return tuple(check for check in self.checks if not check.passed)

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "backend": BACKEND,
            "stage": self.stage,
            "passed": self.passed,
            "status": "PASS" if self.passed else "BLOCKED",
            "checks": [check.as_dict() for check in self.checks],
            "failed": [check.name for check in self.failed],
        }


def _check(name: str, passed: bool, detail: str, **evidence: Any) -> Check:
    return Check(name=name, passed=bool(passed), detail=detail, evidence=evidence)


def _normalize_capabilities(value: Any) -> tuple[str, ...] | None:
    """Normalize a configured capability declaration (``None`` = not declared)."""
    if value is None:
        return None
    if isinstance(value, str):
        return (value,)
    if isinstance(value, Iterable):
        return tuple(str(item) for item in value)
    return ()


def _stage_capability_check(
    stage: str,
    *,
    required: tuple[str, ...],
    configured: tuple[str, ...] | None,
    capabilities: Mapping[str, Any],
) -> Check:
    """Validate the stage-specific capability semantics, fail-closed.

    ``g3`` is execution read-only: a configured requirement outside the
    execution read-only set or
    evidence that publishes ``execution.submit``/``execution.cancel`` fails the
    check, so G3 can never be "passed" by silently enabling server-side order
    methods.  ``g5`` requires the handshake evidence to publish both order
    capabilities.
    """
    declared = configured or ()
    if stage == STAGE_G3:
        forbidden = [name for name in declared if name not in READ_ONLY_CAPABILITIES]
        forbidden.extend(
            name
            for name in ORDER_CAPABILITIES
            if name not in forbidden and capabilities.get(name) is True
        )
        detail = (
            f"G3 read-only stage must not depend on order capabilities: {sorted(forbidden)}"
            if forbidden
            else "G3 read-only capability set is exact"
        )
        return _check(
            "capability_stage",
            not forbidden,
            detail,
            stage=stage,
            required=list(required),
            configured=list(declared),
            forbidden=forbidden,
        )
    missing_order = [name for name in ORDER_CAPABILITIES if capabilities.get(name) is not True]
    detail = (
        f"G5 stage requires execution.submit/cancel evidence: {sorted(missing_order)}"
        if missing_order
        else "G5 order capabilities are published"
    )
    return _check(
        "capability_stage",
        not missing_order,
        detail,
        stage=stage,
        required=list(required),
        configured=list(declared),
        missing_order=missing_order,
    )


def _nested(mapping: Mapping[str, Any], *paths: str) -> Any:
    """Return the first non-None dotted path value."""
    for path in paths:
        # Canonical config files may use literal dotted keys (for example
        # ``xtquant.backend``), while TOML commonly produces nested tables.
        if path in mapping and mapping[path] is not None:
            return mapping[path]
        value: Any = mapping
        for part in path.split("."):
            if not isinstance(value, Mapping) or part not in value:
                value = None
                break
            value = value[part]
        if value is not None:
            return value
    return None


def _load_document(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(str(path))
    raw = path.read_bytes()
    if path.suffix.lower() == ".toml":
        if tomllib is None:
            raise RuntimeError("tomllib unavailable")
        value = tomllib.loads(raw.decode("utf-8"))
    else:
        value = json.loads(raw.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError("configuration/manifest must be an object")
    return value


def load_config(path: str | os.PathLike[str] | None = None) -> dict[str, Any]:
    candidate = path or os.getenv("BIGQMT_CONFIG") or os.getenv("MT_BIGQMT_CONFIG")
    if not candidate:
        return {}
    return _load_document(Path(candidate).expanduser())


@dataclass(frozen=True, slots=True)
class _CommandResult:
    """只读探针命令的产物：``stdout`` 已按单源解码，失败时 ``error`` 保留原始错误文本。"""

    stdout: str = ""
    returncode: int | None = None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.returncode == 0 and not self.error


def _run_readonly(argv: Sequence[str], *, timeout: float) -> _CommandResult:
    """跑一条只读系统命令（不 shell、不写、不启停任何进程）。

    字节模式取回输出后交给单源 ``decode_os_output`` 解码（UTF-8 严格先试，失败退
    Windows ANSI 码页），避免 ``text=True`` 依赖调用方 locale 在 GBK/UTF-8 两形态中
    静默解错。超时、非零退出码、OSError 一律**保留原始错误文本**返回，禁止只回
    "probe failed" —— 那会把「探针超时」误诊成「探针不可用」，本缺陷即由此而来。
    """
    try:
        completed = subprocess.run(
            list(argv),
            capture_output=True,
            timeout=timeout,
            check=False,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except subprocess.TimeoutExpired as exc:
        return _CommandResult(error=f"timeout after {timeout:g}s: {exc!r}")
    except (OSError, subprocess.SubprocessError) as exc:
        return _CommandResult(error=f"{type(exc).__name__}: {exc}")
    stdout = decode_os_output(completed.stdout or b"")
    if completed.returncode != 0:
        stderr = decode_os_output(completed.stderr or b"").strip()
        detail = f"exit code {completed.returncode}"
        if stderr:
            detail = f"{detail}: {stderr}"
        return _CommandResult(stdout=stdout, returncode=completed.returncode, error=detail)
    return _CommandResult(stdout=stdout, returncode=completed.returncode)


@dataclass(frozen=True, slots=True)
class _ProbeResult:
    values: tuple[Any, ...]
    available: bool
    error: str | None = None


def _probe_pid(pid: int, probe: Callable[[int], bool] | None = None) -> _ProbeResult:
    """Verify that ``pid`` is currently alive without signalling or starting it.

    A positive integer in a saved evidence file is not proof that the bridge is
    still running: PIDs are recycled and stale files survive process crashes.
    The callback is intentionally injectable so Windows acceptance tests can
    provide deterministic process-table evidence without launching a bridge.
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return _ProbeResult((False,), False, "bridge pid is not a positive integer")
    if probe is not None:
        try:
            return _ProbeResult((bool(probe(pid)),), True)
        except Exception as exc:
            return _ProbeResult((False,), False, f"pid probe failed: {exc}")
    if os.name == "nt":
        tasklist = shutil.which("tasklist")
        if not tasklist:
            return _ProbeResult((False,), False, "tasklist executable unavailable")
        result = _run_readonly(
            [tasklist, "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            timeout=PROCESS_PROBE_TIMEOUT_S,
        )
        if not result.ok:
            return _ProbeResult((False,), False, f"tasklist pid probe failed: {result.error}")
        for raw in result.stdout.splitlines():
            fields = [field.strip().strip('"') for field in raw.split(",")]
            if len(fields) >= 2 and fields[1] == str(pid):
                return _ProbeResult((True,), True)
        return _ProbeResult((False,), True)
    # ``kill(pid, 0)`` performs a read-only existence/permission check.  It
    # does not terminate or otherwise mutate the target process.
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return _ProbeResult((False,), True)
    except PermissionError:
        # An inaccessible process cannot be proven to be the bridge owner;
        # fail closed instead of treating permission denial as liveness proof.
        return _ProbeResult((False,), False, "pid probe permission denied")
    except OSError as exc:
        return _ProbeResult((False,), False, f"pid probe failed: {exc}")
    return _ProbeResult((True,), True)


def _probe_redis_endpoint(
    host: str,
    port: int,
    probe: Callable[[str, int], bool] | None = None,
) -> _ProbeResult:
    """Check Redis TCP reachability with a connect-and-close read-only probe."""
    if probe is not None:
        try:
            return _ProbeResult((bool(probe(host, port)),), True)
        except Exception as exc:
            return _ProbeResult((False,), False, f"Redis endpoint probe failed: {exc}")
    try:
        with socket.create_connection((host, port), timeout=3.0):
            return _ProbeResult((True,), True)
    except (OSError, ValueError) as exc:
        return _ProbeResult((False,), True, f"Redis endpoint unreachable: {exc}")


def _tasklist_csv_image_names(stdout: str) -> list[str]:
    """从 ``tasklist /FO CSV`` 输出取首列镜像名。

    ``/FI`` 无匹配时 tasklist 会往 stdout 打一行**本地化 INFO 文本**（中文 Windows
    为 GBK 编码的「信息: 没有运行的任务匹配指定标准。」），它不是 CSV 行；本函数只
    按 CSV 首列解析，故该行解析出的整句不会命中禁止名集合，无需依赖文本内容判空。
    """
    names: list[str] = []
    for raw in stdout.splitlines():
        match = re.match(r'^"?([^",]+)', raw.strip())
        if not match:
            continue
        name = match.group(1).strip()
        if name:
            names.append(name)
    return names


def _probe_process_names(probe: Callable[[], Iterable[str]] | None = None) -> _ProbeResult:
    if probe is not None:
        try:
            return _ProbeResult(tuple(str(item) for item in probe()), True)
        except Exception as exc:
            return _ProbeResult((), False, f"process probe failed: {exc}")
    if os.name != "nt":
        return _ProbeResult((), False, "process probe requires Windows")
    tasklist = shutil.which("tasklist")
    if not tasklist:
        return _ProbeResult((), False, "tasklist executable unavailable")
    # 按禁止镜像名**逐个过滤**查询，而不是无过滤全量枚举：全量枚举在本机实测
    # 17~161s（见 PROCESS_PROBE_TIMEOUT_S 注释），过滤查询约 0.3~1.0s。
    forbidden = {item.lower() for item in MINIQMT_PROCESS_NAMES}
    found: list[str] = []
    errors: list[str] = []
    for name in MINIQMT_PROCESS_NAMES:
        result = _run_readonly(
            [tasklist, "/FI", f"IMAGENAME eq {name}", "/FO", "CSV", "/NH"],
            timeout=PROCESS_PROBE_TIMEOUT_S,
        )
        if not result.ok:
            # 拿不到某一个禁止名的进程表就不能证明「零进程」⇒ 整体 fail-closed，
            # 但错误文本必须带上原始原因与具体查询命令。
            errors.append(f'tasklist /FI "IMAGENAME eq {name}" probe failed: {result.error}')
            continue
        found.extend(
            observed
            for observed in _tasklist_csv_image_names(result.stdout)
            if observed.lower() in forbidden
        )
    if errors:
        # 已探到进程时仍以「检测到进程」为准（值非空由调用方优先判红），
        # 不把不可用错误盖过更强的阳性证据。
        return _ProbeResult(tuple(found), False, "; ".join(errors))
    return _ProbeResult(tuple(found), True)


def process_names(probe: Callable[[], Iterable[str]] | None = None) -> tuple[str, ...]:
    """Return observed MiniQMT process names (read-only)."""
    return tuple(str(item) for item in _probe_process_names(probe).values)


def _probe_listening_ports(probe: Callable[[], Iterable[int]] | None = None) -> _ProbeResult:
    if probe is not None:
        try:
            return _ProbeResult(tuple(int(item) for item in probe()), True)
        except (TypeError, ValueError, OverflowError) as exc:
            return _ProbeResult((), False, f"port probe returned invalid data: {exc}")
        except Exception as exc:
            return _ProbeResult((), False, f"port probe failed: {exc}")
    if os.name == "nt":
        netstat = shutil.which("netstat")
        if not netstat:
            return _ProbeResult((), False, "netstat executable unavailable")
        result = _run_readonly([netstat, "-ano", "-p", "TCP"], timeout=PORT_PROBE_TIMEOUT_S)
        if not result.ok:
            return _ProbeResult((), False, f"netstat probe failed: {result.error}")
        ports: list[int] = []
        for line in result.stdout.splitlines():
            if "LISTENING" not in line.upper():
                continue
            fields = line.split()
            if len(fields) < 2:
                continue
            match = re.search(r":(\d+)$", fields[1])
            if match:
                ports.append(int(match.group(1)))
        return _ProbeResult(tuple(ports), True)
    # ``ss``/``netstat`` are optional on developer machines.  A failed probe is
    # represented explicitly and is rejected by the strict BigQMT-only gate.
    probe_errors: list[str] = []
    for command in ("ss", "netstat"):
        executable = shutil.which(command)
        if not executable:
            continue
        argv = [executable, "-ltn"] if command == "ss" else [executable, "-ltn"]
        result = _run_readonly(argv, timeout=PORT_PROBE_TIMEOUT_S)
        if not result.ok:
            probe_errors.append(f"{command} probe failed: {result.error}")
            continue
        observed_ports: list[int] = []
        for line in result.stdout.splitlines():
            if "LISTEN" not in line.upper():
                continue
            matches = re.findall(r":(\d+)\b", line)
            observed_ports.extend(int(item) for item in matches)
        return _ProbeResult(tuple(observed_ports), True)
    if probe_errors:
        return _ProbeResult((), False, "; ".join(probe_errors))
    return _ProbeResult((), False, "no listening-port probe available")


def listening_ports(probe: Callable[[], Iterable[int]] | None = None) -> tuple[int, ...]:
    """Return observed listening TCP ports (read-only)."""
    return tuple(int(item) for item in _probe_listening_ports(probe).values)


def _module_evidence(config: Mapping[str, Any]) -> tuple[set[str], dict[str, int], bool]:
    evidence = _nested(config, "import_evidence", "evidence.imports", "runtime.import_evidence")
    if not isinstance(evidence, Mapping):
        return set(), {"__evidence__": 1}, False
    loaded_raw = evidence.get("loaded_modules", ())
    if isinstance(loaded_raw, (str, bytes)) or not isinstance(loaded_raw, Iterable):
        return set(), {"__loaded_modules__": 1}, False
    loaded = set(str(item) for item in loaded_raw if item)
    loaded.update(name for name in OFFICIAL_MODULES if name in sys.modules)
    calls_raw = evidence.get("calls", {})
    calls: dict[str, int] = {}
    if not isinstance(calls_raw, Mapping):
        calls["__calls__"] = 1
    else:
        for key, value in calls_raw.items():
            try:
                number = int(value)
            except (TypeError, ValueError, OverflowError):
                number = 1
            calls[str(key)] = number
    # Accept explicit aggregate counters used by launchers, while still
    # requiring the individual official call set to be zero when present.
    aggregate = evidence.get("official_xtquant_calls")
    if aggregate is not None:
        try:
            calls["__aggregate__"] = int(aggregate)
        except (TypeError, ValueError):
            calls["__aggregate__"] = 1
    declared_clean = evidence.get("official_xtquant_loaded") is False
    return loaded, calls, declared_clean


def _manifest(
    config: Mapping[str, Any], supplied: Mapping[str, Any] | None
) -> Mapping[str, Any] | None:
    if supplied is not None:
        return supplied
    value = _nested(config, "manifest", "candidate_manifest", "evidence.manifest")
    if isinstance(value, Mapping):
        return value
    path = _nested(config, "manifest_path", "candidate_manifest_path")
    if path:
        try:
            return _load_document(Path(str(path)).expanduser())
        except (OSError, ValueError, UnicodeError, json.JSONDecodeError):
            return None
    return None


def check_bigqmt_preflight(
    config: Mapping[str, Any] | None = None,
    *,
    manifest: Mapping[str, Any] | None = None,
    require_bigqmt_only: bool = True,
    stage: str | None = None,
    process_probe: Callable[[], Iterable[str]] | None = None,
    port_probe: Callable[[], Iterable[int]] | None = None,
    pid_probe: Callable[[int], bool] | None = None,
    redis_probe: Callable[[str, int], bool] | None = None,
) -> PreflightResult:
    """Run all preflight checks.  Every required evidence item is fail-closed.

    ``stage`` selects the capability requirement: ``g3`` validates the five
    execution read-only capabilities, while ``g5`` validates execution
    capabilities including order entry.  ``None`` uses the configured override
    or the execution-only default.
    """
    if stage is not None and stage not in _STAGE_REQUIRED_CAPABILITIES:
        raise ValueError(f"unsupported preflight stage: {stage!r}")
    cfg: Mapping[str, Any] = config if isinstance(config, Mapping) else {}
    checks: list[Check] = []

    checks.append(
        _check(
            "config_evidence",
            isinstance(config, Mapping) and bool(config),
            "canonical BigQMT config is missing or not an object"
            if not isinstance(config, Mapping) or not config
            else "canonical config present",
        )
    )

    backend_paths = (
        "backend",
        "xtquant.backend",
        "execution_profile",
        "execution.profile",
        "execution.backend",
        "profile.execution_profile",
        "profile.execution.profile",
        "profile.execution.backend",
        "canonical.backend",
        "canonical.xtquant.backend",
    )
    backend_values = {path: _nested(cfg, path) for path in backend_paths}
    declared_backends = {str(value) for value in backend_values.values() if value is not None}
    backend = _nested(cfg, *backend_paths)
    backend_conflict = len(declared_backends) > 1
    checks.append(
        _check(
            "backend",
            backend == BACKEND and not backend_conflict,
            f"backend={backend!r}; expected {BACKEND!r}"
            if not backend_conflict
            else "conflicting backend declarations",
            declarations=backend_values,
        )
    )

    # 新 canonical profile 显式拆分 data/execution 域；只要输入带有任一
    # 域键（或声明 canonical BigQMT edition），就必须同时声明 MiniQMT
    # data profile 与 BigQMT execution profile。
    data_profile = _nested(
        cfg,
        "data_profile",
        "data.profile",
        "data_provider",
        "data.provider",
        "profile.data_profile",
        "profile.data.profile",
        "profile.data_provider",
    )
    execution_profile = _nested(
        cfg,
        "execution_profile",
        "execution.profile",
        "execution_backend",
        "execution.backend",
        "profile.execution_profile",
        "profile.execution.profile",
        "profile.execution_backend",
    )
    data_channel = _nested(
        cfg,
        "data_channel",
        "profile.data_channel",
    )
    execution_channel = _nested(
        cfg,
        "execution_channel",
        "profile.execution_channel",
    )
    canonical_edition = _nested(cfg, "profile.edition") == "bigqmt_only"
    domain_declared = (
        canonical_edition
        or data_profile is not None
        or execution_profile is not None
        or data_channel is not None
        or execution_channel is not None
    )
    normalized_data_profile = str(data_profile or "").strip().lower()
    normalized_execution_profile = str(execution_profile or "").strip().lower()
    normalized_data_channel = str(data_channel or "").strip().lower()
    normalized_execution_channel = str(execution_channel or "").strip().lower()
    data_ok = normalized_data_profile in MINIQMT_DATA_PROFILES
    channels_ok = (data_channel is None or normalized_data_channel == "miniquote_xtquant") and (
        execution_channel is None or normalized_execution_channel == BACKEND
    )
    domain_ok = not domain_declared or (
        normalized_execution_profile == BACKEND and data_ok and channels_ok
    )
    checks.append(
        _check(
            "domain_boundary",
            domain_ok,
            "data/execution domains must be explicit: MiniQMT data + BigQMT execution"
            if not domain_ok
            else "data/execution domains are explicitly separated",
            data_profile=data_profile,
            execution_profile=execution_profile,
            data_channel=data_channel,
            execution_channel=execution_channel,
            data_provider=data_profile,
            execution_backend=execution_profile,
        )
    )

    direct_fields = {
        path: _nested(cfg, path)
        for path in (
            "xtquant.conn_mode",
            "xtquant.data_port",
            "xtquant.trader_enabled",
            "xtquant.exec_enabled",
        )
        if _nested(cfg, path) is not None
    }
    # conn_mode/data_port 描述独立 MiniQMT 行情域，可与 BigQMT execution
    # 同机存在；只有直连交易开关会造成执行域越界。
    direct_conflict_names = [
        path
        for path, value in direct_fields.items()
        if path in {"xtquant.trader_enabled", "xtquant.exec_enabled"}
        and value not in (False, 0, "0", "", None)
    ]
    checks.append(
        _check(
            "backend_configuration",
            not direct_conflict_names,
            "direct MiniQMT execution fields conflict with BigQMT backend"
            if direct_conflict_names
            else "backend-specific configuration is isolated",
            conflicting_fields=direct_conflict_names,
        )
    )

    process_probe_result = _probe_process_names(process_probe)
    names = tuple(str(item) for item in process_probe_result.values)
    observed_miniqmt = tuple(
        name for name in names if name.lower() in {item.lower() for item in MINIQMT_PROCESS_NAMES}
    )
    process_ok = process_probe_result.available or not require_bigqmt_only
    checks.append(
        _check(
            "miniqmt_coexistence",
            process_ok,
            (process_probe_result.error or "process probe unavailable")
            if not process_ok
            else "MiniQMT coexists with BigQMT (allowed by 2026-11-09 ruling)"
            if observed_miniqmt
            else "no MiniQMT process observed",
            processes=list(names),
            observed_miniqmt=list(observed_miniqmt),
            required=list(MINIQMT_PROCESS_NAMES),
            boundary_ruling="2026-11-09",
        )
    )

    port_probe_result = _probe_listening_ports(port_probe)
    ports = tuple(int(item) for item in port_probe_result.values)
    port_present = MINIQMT_PORT in ports
    port_ok = port_probe_result.available or not require_bigqmt_only
    checks.append(
        _check(
            "miniqmt_port_coexistence",
            port_ok,
            (port_probe_result.error or "port probe unavailable")
            if not port_ok
            else f"port {MINIQMT_PORT} listening; coexistence allowed by 2026-11-09 ruling"
            if port_present
            else "port not listening",
            port=MINIQMT_PORT,
            listening_ports=list(ports),
            boundary_ruling="2026-11-09",
        )
    )

    loaded, calls, declared_clean = _module_evidence(cfg)
    nonzero_calls = {key: value for key, value in calls.items() if value != 0}
    modules_ok = not (loaded & set(OFFICIAL_MODULES))
    calls_ok = not nonzero_calls
    import_ok = modules_ok and calls_ok and declared_clean
    checks.append(
        _check(
            "official_xtquant_zero",
            import_ok,
            "official xtquant module/call evidence is not clean",
            loaded_modules=sorted(loaded),
            calls=nonzero_calls,
            declared_clean=declared_clean,
        )
    )

    bridge = _nested(cfg, "bridge", "evidence.bridge", "runtime.bridge")
    bridge = bridge if isinstance(bridge, Mapping) else {}
    bridge_required = ("bridge_id", "pid", "interpreter", "payload_sha256")
    bridge_missing = [key for key in bridge_required if bridge.get(key) in (None, "")]
    bridge_pid = bridge.get("pid")
    bridge_pid_ok = (
        isinstance(bridge_pid, int) and not isinstance(bridge_pid, bool) and bridge_pid > 0
    )
    bridge_pid_value = cast(int, bridge_pid) if bridge_pid_ok else 0
    pid_probe_result = (
        _probe_pid(bridge_pid_value, pid_probe)
        if bridge_pid_ok
        else _ProbeResult((False,), False, "bridge pid is invalid")
    )
    bridge_pid_alive = bool(pid_probe_result.values[0]) if pid_probe_result.values else False
    bridge_hash = str(bridge.get("payload_sha256", ""))
    bridge_ready = bridge.get("ready") is True or bridge.get("healthy") is True
    bridge_ok = (
        not bridge_missing
        and bridge_pid_ok
        and pid_probe_result.available
        and bridge_pid_alive
        and bool(_SHA256_RE.fullmatch(bridge_hash))
        and bridge_ready
    )
    checks.append(
        _check(
            "bridge_evidence",
            bridge_ok,
            "missing, malformed, or unhealthy bridge evidence"
            if not bridge_ok
            else "bridge evidence present",
            missing=bridge_missing,
            bridge_id=bridge.get("bridge_id"),
            pid=bridge_pid,
            pid_valid=bridge_pid_ok,
            pid_probe_available=pid_probe_result.available,
            pid_alive=bridge_pid_alive,
            pid_probe_error=pid_probe_result.error,
            payload_sha256_valid=bool(_SHA256_RE.fullmatch(bridge_hash)),
        )
    )

    redis = _nested(cfg, "redis", "evidence.redis", "runtime.redis")
    redis = redis if isinstance(redis, Mapping) else {}
    redis_required = ("host", "port", "reachable")
    redis_missing = [key for key in redis_required if redis.get(key) in (None, "")]
    host = str(redis.get("host", "")).strip().lower()
    loopback = host in {"127.0.0.1", "localhost", "::1"}
    redis_port = redis.get("port")
    redis_port_ok = (
        isinstance(redis_port, int)
        and not isinstance(redis_port, bool)
        and 1 <= redis_port <= 65535
    )
    redis_port_value = cast(int, redis_port) if redis_port_ok else 0
    redis_probe_result = (
        _probe_redis_endpoint(host, redis_port_value, redis_probe)
        if loopback and redis_port_ok
        else _ProbeResult((False,), False, "Redis host/port is invalid")
    )
    redis_reachable = bool(redis_probe_result.values[0]) if redis_probe_result.values else False
    redis_ok = (
        not redis_missing
        and bool(redis.get("reachable") is True)
        and loopback
        and redis_port_ok
        and redis_probe_result.available
        and redis_reachable
    )
    checks.append(
        _check(
            "redis_evidence",
            redis_ok,
            "missing/unreachable/non-loopback Redis evidence"
            if not redis_ok
            else "Redis evidence present",
            missing=redis_missing,
            host=redis.get("host"),
            port=redis_port,
            port_valid=redis_port_ok,
            probe_available=redis_probe_result.available,
            probe_reachable=redis_reachable,
            probe_error=redis_probe_result.error,
        )
    )

    account = _nested(cfg, "account", "evidence.account", "runtime.account")
    account = account if isinstance(account, Mapping) else {}
    account_id = account.get("account_id") or account.get("id")
    account_ok = (
        isinstance(account_id, str) and bool(account_id.strip()) and account.get("verified") is True
    )
    checks.append(
        _check(
            "account_evidence",
            account_ok,
            "account evidence missing or unverified"
            if not account_ok
            else "account evidence present",
            account_id=account_id,
            verified=account.get("verified"),
        )
    )

    capabilities = _nested(cfg, "capabilities", "evidence.capabilities", "runtime.capabilities")
    capabilities = capabilities if isinstance(capabilities, Mapping) else {}
    canonical_capabilities = {str(key): value for key, value in capabilities.items()}
    for alias, expanded in CAPABILITY_ALIASES.items():
        if canonical_capabilities.get(alias) is True:
            for capability in expanded:
                canonical_capabilities.setdefault(capability, True)
    configured_capabilities = _normalize_capabilities(
        _nested(cfg, "required_capabilities", "manifest.required_capabilities")
    )
    required = (
        _STAGE_REQUIRED_CAPABILITIES[stage]
        if stage is not None
        else configured_capabilities or EXECUTION_CAPABILITIES
    )
    missing_caps = [name for name in required if canonical_capabilities.get(name) is not True]
    checks.append(
        _check(
            "capability_evidence",
            not missing_caps,
            "required capability evidence missing" if missing_caps else "capabilities present",
            missing=missing_caps,
            required=list(required),
            configured=list(configured_capabilities or ()),
            provided=sorted(
                name for name, value in canonical_capabilities.items() if value is True
            ),
        )
    )
    if stage is not None:
        checks.append(
            _stage_capability_check(
                stage,
                required=required,
                configured=configured_capabilities,
                capabilities=canonical_capabilities,
            )
        )

    candidate = _manifest(cfg, manifest)
    manifest_missing: list[str] = []
    bigqmt_process_names: tuple[str, ...] = ()
    if not isinstance(candidate, Mapping):
        manifest_missing.append("manifest")
    else:
        schema = candidate.get("schema_version")
        if schema != SCHEMA_VERSION:
            manifest_missing.append("schema_version")
        if candidate.get("backend") != BACKEND:
            manifest_missing.append("backend=bigqmt_rpc")
        raw_bigqmt_names = candidate.get("bigqmt_process_names")
        if isinstance(raw_bigqmt_names, (str, bytes)) or not isinstance(raw_bigqmt_names, Iterable):
            manifest_missing.append("bigqmt_process_names")
        else:
            bigqmt_process_names = tuple(
                str(item).strip() for item in raw_bigqmt_names if str(item).strip()
            )
            if not bigqmt_process_names:
                manifest_missing.append("bigqmt_process_names")
        # MiniQMT/miniquote 是行情域共存事实；旧 manifest 的
        # forbidden_process_names 仅作历史元数据，不参与通过/阻断判定。
        manifest_hash = str(candidate.get("payload_sha256", ""))
        if not _SHA256_RE.fullmatch(manifest_hash):
            manifest_missing.append("payload_sha256")
    checks.append(
        _check(
            "manifest_evidence",
            not manifest_missing,
            "candidate manifest missing/invalid"
            if manifest_missing
            else "candidate manifest present",
            missing=manifest_missing,
        )
    )

    checks.append(
        _check(
            "bigqmt_evidence",
            bool(bigqmt_process_names) and bridge_ok,
            "BigQMT process/bridge evidence missing or malformed"
            if not (bool(bigqmt_process_names) and bridge_ok)
            else "BigQMT process/bridge evidence present",
            process_names=list(bigqmt_process_names),
            bridge_id=bridge.get("bridge_id"),
            bridge_pid=bridge_pid,
        )
    )

    passed = all(check.passed for check in checks)
    return PreflightResult(passed=passed, checks=tuple(checks), stage=stage)


# Compatibility aliases for callers that prefer a verb-first API.
run_preflight = check_bigqmt_preflight
check = check_bigqmt_preflight


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="canonical TOML/JSON config")
    parser.add_argument("--manifest", type=Path, help="candidate manifest JSON/TOML")
    parser.add_argument(
        "--require-bigqmt-only", action="store_true", help="require every BigQMT-only evidence item"
    )
    parser.add_argument(
        "--stage",
        choices=tuple(_STAGE_REQUIRED_CAPABILITIES),
        default=None,
        help=(
            "capability stage: g3=5 execution read-only capabilities (rejects order capabilities, "
            "G3/G4); g5=execution-only capabilities including submit/cancel; omitted uses "
            "the configured override or execution-only default"
        ),
    )
    parser.add_argument("--json", action="store_true", help="emit JSON (default)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        config = load_config(args.config)
        candidate = _load_document(args.manifest) if args.manifest else None
    except (OSError, ValueError, UnicodeError, json.JSONDecodeError, RuntimeError) as exc:
        result = PreflightResult(
            False, (Check("configuration", False, str(exc)),), stage=args.stage
        )
    else:
        result = check_bigqmt_preflight(
            config,
            manifest=candidate,
            # CLI 预检恒最严（fail-closed）：探针不可用即 fail，不提供 CLI 级
            # 宽松开关（宽松口径仅供库级测试注入）。旧写法
            # ``args.require_bigqmt_only or True`` 恒真，旗标成为死参数。
            require_bigqmt_only=True,
            stage=args.stage,
        )
    print(json.dumps(result.as_dict(), ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if result.passed else 2


if __name__ == "__main__":
    raise SystemExit(main())
