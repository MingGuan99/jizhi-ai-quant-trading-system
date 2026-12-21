"""旧版登记切换的一次性只读取证，供正式注册事务核证。"""

from __future__ import annotations

import ctypes
import hashlib
import json
import logging
import os
import sqlite3
import subprocess
import sys
from base64 import b64encode
from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import get_ident
from typing import Any, Literal
from uuid import UUID

from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.proc_util import ProcessLiveness, pid_liveness
from my_trader_pkg.common.project_schedule_control import (
    _CONTROL,
    _LOCK,
    _OWNER_LOCK,
    _RECEIPT,
    _UPDATE,
    _legacy_owner,
    _read_bytes,
    _valid_token,
)
from my_trader_pkg.common.project_schedule_ledger import ACTIVE_SLOT_STATUSES
from my_trader_pkg.common.project_schedule_rpc import SubmissionUnavailable, requests

_LOG = logging.getLogger(__name__)

_BOOT_TOLERANCE = timedelta(seconds=5)
_LEDGER = "data/project_schedule.sqlite"


@dataclass(frozen=True)
class LegacyTaskFact:
    """调用方认证的归档动作、停用前状态及实际读回结果。"""

    logical_name: str | None  # None 绑定项目派发器
    physical_name: str  # 包含 Windows 任务文件夹的全名
    archived_action_sha256: str
    was_enabled: bool
    observed: Literal["absent", "present", "unknown"]
    enabled: bool | None = None
    action_sha256: str | None = None
    last_run_utc: str | None = None  # 已知从未运行时用 "never"
    effective_trigger: bool | None = None
    write_block_sha256: str | None = None
    active_instances: int | None = None


LegacyTaskReader = Callable[[], Sequence[LegacyTaskFact]]


@dataclass(frozen=True)
class LegacySlotRow:
    """SQLite 原四列字节，正式收敛需按原行做 CAS。"""

    task: bytes
    slot: bytes
    status: bytes
    detail: bytes


@dataclass(frozen=True)
class LegacyRegistrationSnapshot:
    state_root: str
    state_file_id: tuple[int, int]
    ledger_file_id: tuple[int, int]
    registration_id: str
    marker_raw: bytes
    marker_sha256: str
    registration_raw: bytes
    update_raw: bytes
    control_raw: bytes | None
    rows: tuple[LegacySlotRow, ...]
    tasks: tuple[LegacyTaskFact, ...]

    @property
    def sha256(self) -> str:
        return _digest(asdict(self))


@dataclass(frozen=True)
class WindowsBootEpoch:
    """同一次实际查询的 Windows 启动、全启动模式和 Schedule 身份。"""

    machine_id: str
    computer: str
    kernel_record_id: int
    kernel_event_utc: str
    kernel_start_utc: str
    boot_record_id: int
    boot_event_utc: str
    boot_type: int
    cim_boot_utc: str
    schedule_pid: int
    schedule_created_utc: str
    observed_utc: str


@dataclass(frozen=True)
class LegacyRecoveryPreparation:
    """可由正式入口在可信维护收据中持久化的准备事实。"""

    snapshot_sha256: str
    boot: WindowsBootEpoch
    tasks: tuple[LegacyTaskFact, ...]


@dataclass(frozen=True)
class RetiredBootEpoch:
    """仅证明旧 Windows 启动代次退出，并提供同一围栏下的原件。"""

    preparation: LegacyRecoveryPreparation
    boot: WindowsBootEpoch
    snapshot: LegacyRegistrationSnapshot
    kind: Literal["retired_boot_epoch"] = "retired_boot_epoch"

    @property
    def preparation_sha256(self) -> str:
        """正式注册事务的持久一次性消费键。"""
        return _digest(asdict(self.preparation))


def _digest(value: dict[str, Any]) -> str:
    payload = json.dumps(
        value,
        default=lambda raw: {"bytes_hex": raw.hex()},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _is_sha256(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


def _object(raw: bytes) -> dict[str, Any]:
    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("旧登记存在重复 JSON 字段")
        return value

    value = json.loads(raw, object_pairs_hook=unique)
    if not isinstance(value, dict):
        raise ValueError("旧登记证据必须为 JSON 对象")
    return value


def _utc(value: object) -> datetime:
    if not isinstance(value, str):
        raise ValueError("时间证据缺失")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("时间证据缺时区")
    return parsed.astimezone(UTC)


def _file_id(path: Path) -> tuple[int, int]:
    facts = path.stat()
    if not facts.st_ino:
        raise ValueError("状态根或调度账本文件身份不可核")
    return facts.st_dev, facts.st_ino


def _state_path(state: Path, name: str) -> Path:
    path = state / name
    if path.resolve() != path:
        raise ValueError("旧版登记文件、账本或控制围栏路径已转向")
    return path


def _read_legacy_rows(path: Path, wrapped_tasks: set[str]) -> tuple[LegacySlotRow, ...]:
    # 已知旧账本使用 rollback journal。仅在能确认只读 SQLite 不创建 WAL/SHM 时打开。
    with path.open("rb") as stream:
        header = stream.read(20)
    if header[:16] != b"SQLite format 3\x00" or header[18:20] != b"\x01\x01":
        raise ValueError("旧版账本只接受可核的 rollback journal 格式")
    for suffix in ("-journal", "-wal", "-shm"):
        try:
            path.with_name(path.name + suffix).lstat()
        except FileNotFoundError:
            _LOG.debug("旧版账本无关联文件 %s", suffix)
            continue
        raise ValueError("旧版账本仍有关联日志或共享内存文件")
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5)) as conn:
        conn.execute("BEGIN")
        if conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='schedule_windows_requests'"
        ).fetchone():
            raise ValueError("已存在现代 Windows 提交账本，须沿该账本核证")
        if requests(conn):
            raise ValueError("存在尚未核证的旧版 Windows 提交请求")
        # 与正式登记相同：包装任务检查全部活跃槽，原生任务保留全局认领围栏。
        # 旧账本早于隔离表，只按账本固定枚举取证，不引入隔离子查询。
        raw_rows = conn.execute(
            "SELECT CAST(task AS BLOB), CAST(slot AS BLOB), CAST(status AS BLOB), "
            "CAST(detail AS BLOB), typeof(task), typeof(slot), typeof(status), typeof(detail) "
            "FROM schedule_slots WHERE (task IN (SELECT value FROM json_each(?)) "
            "AND status IN (SELECT value FROM json_each(?))) "
            "OR status='claimed' ORDER BY task,slot",
            (
                json.dumps(sorted(wrapped_tasks), allow_nan=False),
                json.dumps(ACTIVE_SLOT_STATUSES, allow_nan=False),
            ),
        ).fetchall()
    if any(row[4:] != ("text",) * 4 for row in raw_rows):
        raise ValueError("旧版活跃行列类型不可核")
    return tuple(LegacySlotRow(*row[:4]) for row in raw_rows)


def _legacy_tasks(record: dict[str, Any], state: Path) -> tuple[set[str], set[str]]:
    runtime_env = record.get("runtime_env")
    root = runtime_env.get("MT_TASK_STATE_ROOT") if isinstance(runtime_env, dict) else None
    tasks = record.get("tasks")
    wrappers = record.get("wrapper_arguments")
    if (
        record.get("execution_contract_version") != 2
        or record.get("registration_state") != "committed"
        or not _valid_token(record.get("registration_id"))
        or not _is_sha256(record.get("manifest_sha256"))
        or type(record.get("dispatcher_enabled")) is not bool
        or "wrapper_fence_sha256" in record
        or not isinstance(root, str)
        or not Path(root).is_absolute()
        or Path(root).resolve(strict=True) != state
        or not isinstance(tasks, list)
        or not tasks
        or any(not isinstance(name, str) or not name.strip() for name in tasks)
        or len({name.casefold() for name in tasks}) != len(tasks)
        or not isinstance(wrappers, dict)
        or not wrappers
        or any(
            name not in tasks or not isinstance(args, str) or not args.strip()
            for name, args in wrappers.items()
        )
    ):
        raise ValueError("缺少同一状态根的已知旧版登记身份")
    return set(tasks), set(wrappers)


def _require_old_submission(row: LegacySlotRow, registration_id: str) -> str:
    detail = _object(row.detail)
    task = row.task.decode("utf-8")
    if (
        row.status != b"submitted"
        or detail.get("task_id") != task
        or detail.get("slot") != row.slot.decode("utf-8")
        or detail.get("registration_id") != registration_id
        or not _valid_token(detail.get("invocation_id"))
        or any(key in detail for key in ("started_at", "finished_at", "runner_pid", "child_pid"))
    ):
        raise ValueError("活跃行并非本次旧登记未确认启动的提交")
    _utc(detail.get("claimed_at"))
    return task


def _physical_facts(
    read_tasks: LegacyTaskReader, registered: set[str], submitted: set[str]
) -> tuple[LegacyTaskFact, ...]:
    tasks = tuple(read_tasks())
    logical_names: set[str | None] = set()
    physical_names: set[str] = set()
    for task in tasks:
        if not isinstance(task, LegacyTaskFact):
            raise ValueError("缺少受认证的物理任务归档读回")
        alias = task.physical_name
        if (
            not isinstance(alias, str)
            or not alias.startswith("\\")
            or any(part in ("", ".", "..") for part in alias[1:].split("\\"))
            or any(char in alias for char in "/\x00")
            or alias.casefold() in physical_names
            or task.logical_name in logical_names
            or (task.logical_name is not None and task.logical_name not in registered)
            or not _is_sha256(task.archived_action_sha256)
            or type(task.was_enabled) is not bool
        ):
            raise ValueError("旧物理任务别名或已认证归档动作有歧义")
        _validate_task_observation(task)
        physical_names.add(alias.casefold())
        logical_names.add(task.logical_name)
    if None not in logical_names or not submitted.issubset(logical_names):
        raise ValueError("旧派发器或活动提交缺少物理目标读回")
    return tuple(sorted(tasks, key=lambda task: task.physical_name))


def _validate_task_observation(task: LegacyTaskFact) -> None:
    if task.last_run_utc not in (None, "never"):
        _utc(task.last_run_utc)
    if task.observed == "absent":
        if any(
            value is not None
            for value in (
                task.enabled,
                task.action_sha256,
                task.effective_trigger,
                task.active_instances,
                task.write_block_sha256,
            )
        ):
            raise ValueError("旧名不存在的读回含现行动作或启用状态")
        return
    if (
        task.observed != "present"
        or type(task.enabled) is not bool
        or task.action_sha256 != task.archived_action_sha256
        or task.last_run_utc is None
        or type(task.active_instances) is not int
        or task.active_instances != 0
        or task.effective_trigger is not False
        or (task.write_block_sha256 is not None and not _is_sha256(task.write_block_sha256))
        or (task.enabled and not _is_sha256(task.write_block_sha256))
    ):
        raise ValueError("旧物理任务的动作、运行观察或失权证据不可核")


def _require_retired_tasks(
    prepared: tuple[LegacyTaskFact, ...], current: tuple[LegacyTaskFact, ...]
) -> None:
    for original, actual in zip(prepared, current, strict=True):
        _validate_task_observation(original)
        if (
            original.logical_name != actual.logical_name
            or original.physical_name != actual.physical_name
            or original.archived_action_sha256 != actual.archived_action_sha256
            or original.was_enabled != actual.was_enabled
            or original.last_run_utc != actual.last_run_utc
            or (original.observed == "absent" and actual.observed != "absent")
            or actual.enabled is True
        ):
            raise ValueError("旧物理任务仍启用，或其别名、动作及最后运行观察已变化")


def _snapshot(state: Path, read_tasks: LegacyTaskReader) -> LegacyRegistrationSnapshot:
    state_id = _file_id(state)
    marker_raw = _read_bytes(_state_path(state, _LOCK))
    receipt_raw = _read_bytes(_state_path(state, _RECEIPT))
    update_raw = _read_bytes(_state_path(state, _UPDATE))
    control_raw = _read_bytes(_state_path(state, _CONTROL))
    if marker_raw is None or _legacy_owner(marker_raw) is None:
        raise ValueError("缺少可核的旧版注册锁原标记")
    if receipt_raw is None or update_raw is None or control_raw is not None:
        raise ValueError("缺少已提交的旧版登记事务，或已存在现代控制日志")
    record = _object(receipt_raw)
    registered, wrapped_tasks = _legacy_tasks(record, state)
    update = _object(update_raw)
    if (
        update.get("phase") != "committed"
        or type(update.get("owner_pid")) is not int
        or not 0 < update["owner_pid"] < 2**32
        or update.get("restore_error") not in (None, "")
        or "control_nonce" in update
    ):
        raise ValueError("旧版登记更新日志缺少可核的提交终态")
    registration_id = str(record["registration_id"])
    ledger = _state_path(state, _LEDGER)
    ledger_id = _file_id(ledger)
    rows = _read_legacy_rows(ledger, wrapped_tasks)
    if not rows:
        raise ValueError("缺少本次旧登记待收敛的原活动行")
    submitted = {_require_old_submission(row, registration_id) for row in rows}
    return LegacyRegistrationSnapshot(
        str(state),
        state_id,
        ledger_id,
        registration_id,
        marker_raw,
        hashlib.sha256(marker_raw).hexdigest(),
        receipt_raw,
        update_raw,
        control_raw,
        rows,
        _physical_facts(read_tasks, registered, submitted),
    )


_READ_WINDOWS_EPOCH = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$request = [Console]::In.ReadToEnd() | ConvertFrom-Json
function Read-BootEvent ($provider, $id, $recordId) {
    if ($null -eq $recordId) {
        $event = Get-WinEvent -FilterHashtable @{
            LogName='System'; ProviderName=$provider; Id=$id
        } -MaxEvents 1
    } else {
        $xpath = "*[System[Provider[@Name='$provider'] and EventID=$id and EventRecordID=$recordId]]"
        $event = Get-WinEvent -LogName System -FilterXPath $xpath -MaxEvents 1
    }
    [xml]$xml = $event.ToXml()
    $values = @{}
    foreach ($item in $xml.Event.EventData.Data) {
        $values.Add($item.Name, $item.'#text')
    }
    @{
        computer=$event.MachineName
        record_id=$event.RecordId
        event_utc=$event.TimeCreated.ToUniversalTime().ToString('o')
        start_utc=$values['StartTime']
        boot_type=$values['BootType']
    }
}
function Read-ScheduleProcess {
    $service = Get-CimInstance -ClassName Win32_Service -Filter "Name='Schedule'"
    if ($service.State -cne 'Running' -or $service.ProcessId -le 0) {
        throw 'Schedule service unavailable'
    }
    $process = Get-CimInstance -ClassName Win32_Process -Filter "ProcessId=$($service.ProcessId)"
    @{
        pid=$process.ProcessId
        created_utc=$process.CreationDate.ToUniversalTime().ToString('o')
    }
}
$operatingSystem = Get-CimInstance -ClassName Win32_OperatingSystem
$serviceBefore = Read-ScheduleProcess
$kernel = Read-BootEvent 'Microsoft-Windows-Kernel-General' 12 $null
$boot = Read-BootEvent 'Microsoft-Windows-Kernel-Boot' 27 $null
$priorKernel = $null
$priorBoot = $null
if ($null -ne $request.prior_kernel_record_id) {
    $priorKernel = Read-BootEvent 'Microsoft-Windows-Kernel-General' 12 $request.prior_kernel_record_id
    $priorBoot = Read-BootEvent 'Microsoft-Windows-Kernel-Boot' 27 $request.prior_boot_record_id
}
$serviceAfter = Read-ScheduleProcess
if ($serviceBefore.pid -ne $serviceAfter.pid -or $serviceBefore.created_utc -cne $serviceAfter.created_utc) {
    throw 'Schedule service identity changed'
}
@{
    computer=$operatingSystem.CSName
    machine_id=Get-ItemPropertyValue -LiteralPath 'HKLM:\SOFTWARE\Microsoft\Cryptography' -Name MachineGuid
    cim_boot_utc=$operatingSystem.LastBootUpTime.ToUniversalTime().ToString('o')
    kernel=$kernel
    boot=$boot
    prior_kernel=$priorKernel
    prior_boot=$priorBoot
    schedule=$serviceAfter
    observed_utc=[DateTime]::UtcNow.ToString('o')
} | ConvertTo-Json -Depth 4 -Compress
"""


def _verify_boot(epoch: WindowsBootEpoch) -> None:
    if (
        not isinstance(epoch.computer, str)
        or not epoch.computer.strip()
        or not isinstance(epoch.machine_id, str)
        or UUID(epoch.machine_id).int == 0
        or type(epoch.kernel_record_id) is not int
        or type(epoch.boot_record_id) is not int
        or not 0 < epoch.kernel_record_id < epoch.boot_record_id
        or type(epoch.boot_type) is not int
        or epoch.boot_type != 0
        or type(epoch.schedule_pid) is not int
        or not 0 < epoch.schedule_pid < 2**32
    ):
        raise ValueError("缺少同一 Windows 主机的完整冷启动及 Schedule 进程身份")
    kernel_event = _utc(epoch.kernel_event_utc)
    kernel_start = _utc(epoch.kernel_start_utc)
    boot_event = _utc(epoch.boot_event_utc)
    cim_boot = _utc(epoch.cim_boot_utc)
    if (
        not kernel_start <= kernel_event <= boot_event
        or boot_event - kernel_start > _BOOT_TOLERANCE
        or abs(cim_boot - kernel_start) > _BOOT_TOLERANCE
        or not max(boot_event, cim_boot) < _utc(epoch.schedule_created_utc)
        or _utc(epoch.schedule_created_utc) > _utc(epoch.observed_utc)
    ):
        raise ValueError("Kernel-General、Kernel-Boot、CIM 或 Schedule 创生时间不吻合")


def _decode_windows_epoch(raw: bytes, prior: WindowsBootEpoch | None) -> WindowsBootEpoch:
    payload = _object(raw)
    kernel = payload["kernel"]
    boot = payload["boot"]
    computer = payload["computer"].casefold()
    if {kernel["computer"].casefold(), boot["computer"].casefold()} != {computer}:
        raise ValueError("当前 Windows 启动事件主机不一致")
    epoch = WindowsBootEpoch(
        str(UUID(payload["machine_id"])),
        computer,
        kernel["record_id"],
        kernel["event_utc"],
        kernel["start_utc"],
        boot["record_id"],
        boot["event_utc"],
        int(boot["boot_type"]),
        payload["cim_boot_utc"],
        payload["schedule"]["pid"],
        payload["schedule"]["created_utc"],
        payload["observed_utc"],
    )
    _verify_boot(epoch)
    if prior is not None:
        before_kernel = payload["prior_kernel"]
        before_boot = payload["prior_boot"]
        if (
            before_kernel["computer"].casefold() != prior.computer
            or before_kernel["record_id"] != prior.kernel_record_id
            or before_kernel["event_utc"] != prior.kernel_event_utc
            or before_kernel["start_utc"] != prior.kernel_start_utc
            or before_boot["computer"].casefold() != prior.computer
            or before_boot["record_id"] != prior.boot_record_id
            or before_boot["event_utc"] != prior.boot_event_utc
            or int(before_boot["boot_type"]) != prior.boot_type
        ):
            raise ValueError("旧启动的精确 Windows 事件已经不可追认")
    return epoch


def _read_windows_boot_epoch(prior: WindowsBootEpoch | None = None) -> WindowsBootEpoch:
    if sys.platform != "win32":
        raise ValueError("退役启动代次须在本机 Windows 读取")
    if prior is not None:
        _verify_boot(prior)
    system_dir = ctypes.create_unicode_buffer(32768)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    size = kernel32.GetSystemDirectoryW(system_dir, len(system_dir))
    if not 0 < size < len(system_dir):
        raise ValueError("无法定位本机 Windows 系统目录")
    powershell = Path(system_dir.value) / "WindowsPowerShell/v1.0/powershell.exe"
    command = b64encode(_READ_WINDOWS_EPOCH.encode("utf-16-le")).decode("ascii")
    request = (
        {}
        if prior is None
        else {
            "prior_kernel_record_id": prior.kernel_record_id,
            "prior_boot_record_id": prior.boot_record_id,
        }
    )
    result = subprocess.run(  # nosec B603 —— 固定本机系统查询，旧 RecordId 走独立标准输入。
        [str(powershell), "-NoProfile", "-NonInteractive", "-EncodedCommand", command],
        input=json.dumps(request, allow_nan=False).encode("ascii"),
        env={**os.environ, "PSMODULEPATH": str(powershell.parent / "Modules")},
        capture_output=True,
        check=True,
        timeout=20,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    return _decode_windows_epoch(result.stdout, prior)


def _require_successor(prior: WindowsBootEpoch, current: WindowsBootEpoch) -> None:
    _verify_boot(prior)
    _verify_boot(current)
    if (
        current.computer != prior.computer
        or current.machine_id != prior.machine_id
        or current.kernel_record_id <= prior.boot_record_id
        or min(_utc(current.kernel_start_utc), _utc(current.cim_boot_utc))
        <= _utc(prior.observed_utc)
    ):
        raise ValueError("尚无同一主机不同且更晚的完整 Windows 启动")


def _require_snapshot_before(
    snapshot: LegacyRegistrationSnapshot, prior: WindowsBootEpoch, *, check_pid: bool
) -> None:
    marker = _legacy_owner(snapshot.marker_raw)
    if marker is None:
        raise ValueError("旧版注册锁原标记不可核")
    marker_pid, marker_wall_s = marker
    observed = _utc(prior.observed_utc)
    if (
        datetime.fromtimestamp(marker_wall_s, UTC) > observed
        or any(_utc(_object(row.detail)["claimed_at"]) > observed for row in snapshot.rows)
        or any(
            _utc(task.last_run_utc) > observed
            for task in snapshot.tasks
            if task.last_run_utc not in (None, "never")
        )
    ):
        raise ValueError("旧版登记标记、调用或运行观察晚于准备时点")
    if check_pid and pid_liveness(marker_pid) is not ProcessLiveness.EXITED:
        raise ValueError("准备时旧版注册锁 PID 仍存活或无法核实")


@contextmanager
def _evidence_errors() -> Iterator[None]:
    try:
        yield
    except subprocess.SubprocessError as exc:
        raise SubmissionUnavailable("本机 Windows 启动或 Schedule 服务查询失败") from exc
    except (
        OSError,
        sqlite3.Error,
        ValueError,
        TypeError,
        KeyError,
        IndexError,
        AttributeError,
        OverflowError,
    ) as exc:
        raise SubmissionUnavailable("旧版登记启动代次证据不可核：" + str(exc)) from exc


class LegacyRecoveryFence:
    """只在同一 H2 稳定锁及原线程内完成双读，旧 O_EXCL 标记原地保留。"""

    def __init__(self, state: Path) -> None:
        self._state = state
        self._owner = (os.getpid(), get_ident())
        self._held = True
        self._retired = False

    def _require_owner(self) -> None:
        if not self._held or self._owner != (os.getpid(), get_ident()):
            raise SubmissionUnavailable("未持有本次旧版恢复稳定围栏")
        if self._retired:
            raise SubmissionUnavailable("本轮稳定围栏已经颁出一次退役证据")

    def prepare(self, read_tasks: LegacyTaskReader) -> LegacyRecoveryPreparation:
        """在完整重启之前绑定旧事实，由调用方持久保全可信准备收据。"""
        self._require_owner()
        with _evidence_errors():
            before = _snapshot(self._state, read_tasks)
            boot = _read_windows_boot_epoch()
            _verify_boot(boot)
            _require_snapshot_before(before, boot, check_pid=True)
            if _snapshot(self._state, read_tasks) != before:
                raise ValueError("准备期间旧登记、活动行或物理任务已变化")
            return LegacyRecoveryPreparation(before.sha256, boot, before.tasks)
        raise AssertionError("证据异常处理须拒绝继续")

    def retire(
        self, preparation: LegacyRecoveryPreparation, read_tasks: LegacyTaskReader
    ) -> RetiredBootEpoch:
        """重启后核证一次，正式入口须在退出本围栏前持久去重并 CAS 消耗。"""
        self._require_owner()
        with _evidence_errors():
            before = _snapshot(self._state, read_tasks)
            original = replace(before, tasks=preparation.tasks)
            if original.sha256 != preparation.snapshot_sha256:
                raise ValueError("准备摘要与实际状态根、旧标记、事务日志或原活动行不一致")
            _require_retired_tasks(preparation.tasks, before.tasks)
            _require_snapshot_before(original, preparation.boot, check_pid=False)
            boot = _read_windows_boot_epoch(preparation.boot)
            _require_successor(preparation.boot, boot)
            if _snapshot(self._state, read_tasks) != before:
                raise ValueError("核证期间旧登记、活动行或物理任务已变化")
            self._retired = True
            return RetiredBootEpoch(preparation, boot, before)
        raise AssertionError("证据异常处理须拒绝继续")


@contextmanager
def legacy_recovery_fence(state: Path) -> Iterator[LegacyRecoveryFence]:
    """使用 H2 同一个 owner lock，只读打开旧状态，旁证从不接管旧锁。"""
    with ExitStack() as stack:
        with _evidence_errors():
            if not state.is_absolute():
                raise ValueError("旧版恢复须提供可信绝对状态根")
            canonical_state = state.resolve(strict=True)
            if state != canonical_state:
                raise ValueError("旧版恢复须直接绑定规范状态根")
            stack.enter_context(
                exclusive_file_lock(_state_path(canonical_state, _OWNER_LOCK), blocking=False)
            )
        fence = LegacyRecoveryFence(canonical_state)
        try:
            yield fence
        finally:
            fence._held = False
