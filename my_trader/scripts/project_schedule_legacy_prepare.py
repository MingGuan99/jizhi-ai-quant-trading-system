"""旧版项目调度的现场只读预览与稳定围栏下的正式预备。"""

from __future__ import annotations

import argparse
import base64
import ctypes
import hashlib
import json
import logging
import math
import os
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import asdict
from pathlib import Path
from typing import Any

# CLI 只输出审核摘要；旧调度依赖在导入期会打印环境字段配置横幅。
_CONFIG_LOG = logging.getLogger("my_trader_pkg.configs.manager")
_previous_log_state = _CONFIG_LOG.disabled
try:
    if __name__ == "__main__":
        _CONFIG_LOG.disabled = True
    from my_trader_pkg.common.atomic_io import atomic_write_json
    from my_trader_pkg.common.project_schedule_control import _OWNER_LOCK, _RECEIPT
    from my_trader_pkg.common.project_schedule_legacy import (
        LegacyRecoveryPreparation,
        LegacyTaskFact,
        WindowsBootEpoch,
        _evidence_errors,
        _is_sha256,
        _legacy_tasks,
        _object,
        _read_windows_boot_epoch,
        _require_snapshot_before,
        _snapshot,
        _state_path,
        _utc,
        _validate_task_observation,
        _verify_boot,
        legacy_recovery_fence,
    )
    from my_trader_pkg.common.project_schedule_rpc import SubmissionUnavailable
    from scripts.project_scheduler import TASK_NAME
    from scripts.register_project_scheduler import _TASK_CLIENT, _TASK_PRINCIPAL
finally:
    if __name__ == "__main__":
        _CONFIG_LOG.disabled = _previous_log_state

PREPARATION_NAME = "project_scheduler_legacy_preparation.json"
_PREPARATION_SCHEMA = "project-scheduler-legacy-preparation-v1"
_BAT_COMMAND = re.compile(
    r'"([^"]+)" "([^"]+)" --state-root "([^"]+)" --registration-id ([0-9a-f]{32})'
)
_MANIFEST_REFUSED = "任务清单已变化，必须重新核验项目调度注册"
# 旧版客机已知的 WScript 宿主归一字节指纹，装配树中的预备程序也不得与同一目标自比。
_LEGACY_HOST_SHA256 = "64c53e9e89d0313c8751ea9afd9bc0b589d8a9c0f3684ef559fd1c15dc6dbe07"

_READ_DEFINITIONS = (
    _TASK_CLIENT
    + _TASK_PRINCIPAL
    + r"""
$rows = @{}
foreach ($name in $p.names) {
    $task = Find-Task $name
    if ($null -eq $task) { $rows[$name] = @{ observed='absent' }; continue }
    $definition = $task.Definition
    $instances = @(Get-ControlInstanceIds $task)
    if ($task.State -notin @(1,2,3,4) -or ($task.State -in @(2,4) -and $instances.Count -eq 0)) {
        throw '无法区分任务排队、运行与实例不可见'
    }
    $triggers = @(
        foreach ($trigger in $definition.Triggers) { @{ type=$trigger.Type; enabled=$trigger.Enabled } }
    )
    $actions = @(
        foreach ($action in $definition.Actions) {
            @{ type=$action.Type; path=$action.Path; arguments=$action.Arguments; working_directory=$action.WorkingDirectory }
        }
    )
    [xml]$xml = $task.Xml
    $enabled = $xml.SelectSingleNode("/*[local-name()='Task']/*[local-name()='Settings']/*[local-name()='Enabled']")
    if ($null -ne $enabled) {
        if ([Xml.XmlConvert]::ToBoolean($enabled.InnerText) -ne [bool]$task.Enabled) {
            throw '任务 Enabled 与原定义不一致'
        }
        $null = $enabled.ParentNode.RemoveChild($enabled)
    }
    $lastRun = [datetime]$task.LastRunTime
    $rows[$name] = @{
        observed='present'
        physical_name=$task.Path
        enabled=$task.Enabled
        definition_enabled=$definition.Settings.Enabled
        state=$task.State
        instances=$instances.Count
        last_run_utc=$(if ($lastRun.Year -le 2000) { 'never' } else { $lastRun.ToUniversalTime().ToString('o') })
        triggers=$triggers
        actions=$actions
        xml=$xml.OuterXml
        sddl=$task.GetSecurityDescriptor(7)
        principal_matches=$(if ($name -eq $p.dispatcher) { Test-TaskPrincipal $definition.Principal.UserId } else { $null })
    }
}
$rows | ConvertTo-Json -Depth 7 -Compress
"""
)

# 子解释器只调用已装注册的无副作用读取入口。主程序不会执行原 BAT 或任务动作。
_CHECK_INSTALLED_LOADER = r"""
import json
import sys
from pathlib import Path
app = Path(sys.argv[1])
state = Path(sys.argv[2])
sys.path[:0] = [str(app / "scripts"), str(app)]
import project_scheduler
import register_common
for module in (project_scheduler, register_common):
    if Path(module.__file__).resolve() != app / "scripts" / (module.__name__ + ".py"):
        raise ValueError("unexpected installed module")
try:
    project_scheduler.load_registered_tasks(app, state)
except ValueError as err:
    refusal = str(err) == sys.argv[3]
else:
    refusal = False
print(json.dumps({
    "manifest_refused": refusal,
    "bat_header_sha256": __import__("hashlib").sha256(register_common.bat_head().encode("gbk")).hexdigest(),
}))
"""


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _digest(data: Any) -> str:
    return _sha(
        json.dumps(data, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()
    )


def _canonical_dir(path: Path) -> None:
    if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError("旧版恢复须绑定已知的规范绝对安装根及状态根")


def _read_task_definitions(names: Sequence[str]) -> dict[str, Any]:
    if sys.platform != "win32":
        raise ValueError("物理任务须在安装主机读取")
    system_dir = ctypes.create_unicode_buffer(32768)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    size = kernel32.GetSystemDirectoryW(system_dir, len(system_dir))
    if not 0 < size < len(system_dir):
        raise ValueError("无法定位本机 Windows 系统目录")
    powershell = Path(system_dir.value) / "WindowsPowerShell/v1.0/powershell.exe"
    command = base64.b64encode(_READ_DEFINITIONS.encode("utf-16-le")).decode("ascii")
    output = subprocess.run(  # nosec B603 —— 仅固定本机 COM 查询；实际名称走 JSON 标准输入。
        [str(powershell), "-NoProfile", "-NonInteractive", "-EncodedCommand", command],
        input=json.dumps({"names": [TASK_NAME, *names], "dispatcher": TASK_NAME}).encode("ascii"),
        env={**os.environ, "PSMODULEPATH": str(powershell.parent / "Modules")},
        capture_output=True,
        check=True,
        timeout=30,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    return _object(output.stdout)


def _installed_loader_facts(app: Path, state: Path, pythonw: Path) -> dict[str, Any]:
    launcher = pythonw.with_name("python.exe")
    if launcher.resolve(strict=True) != launcher:
        raise ValueError("已装控制台解释器身份不匹配")
    output = subprocess.run(  # nosec B603 —— 已装解释器只运行固定只读注册入口。
        [
            str(launcher),
            "-B",
            "-I",
            "-c",
            _CHECK_INSTALLED_LOADER,
            str(app),
            str(state),
            _MANIFEST_REFUSED,
        ],
        env={
            **os.environ,
            "MT_TASK_RUNTIME_ROOT": str(app),
            "MT_TASK_STATE_ROOT": str(state),
            "MT_TASK_PYTHONW": str(pythonw),
        },
        cwd=app,
        capture_output=True,
        check=True,
        timeout=30,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    return _object(output.stdout.splitlines()[-1])


def _dispatcher_write_block(app: Path, state: Path, receipt: dict[str, Any]) -> str:
    vbs = _state_path(app, "scripts/run_hidden.vbs")
    if Path(receipt["vbs"]) != vbs or not vbs.is_file():
        raise ValueError("旧派发器未绑定现有安装宿主")
    bat = Path(receipt["bat"])
    if not bat.is_absolute() or not bat.is_relative_to(state) or bat.resolve(strict=True) != bat:
        raise ValueError("旧派发器 BAT 未直接绑定已知状态根")
    vbs_raw = vbs.read_bytes()
    if _sha(vbs_raw.replace(b"\r\n", b"\n")) != _LEGACY_HOST_SHA256:
        raise ValueError("已装计划任务隐藏宿主原件与权威不一致")
    bat_raw = bat.read_bytes()
    batch = bat_raw.decode("gbk")
    head, call, exit_line, empty = batch.rsplit("\r\n", 3)
    command = _BAT_COMMAND.fullmatch(call)
    if not command or exit_line != "exit /b %errorlevel%" or empty:
        raise ValueError("旧派发器 BAT 未见唯一的标准启动命令")
    pythonw_raw, dispatcher_raw, state_raw, registration_id = command.groups()
    pythonw = Path(pythonw_raw)
    dispatcher = _state_path(app, "scripts/project_scheduler.py")
    if (
        pythonw != app.parent / ".python-embedded/pythonw.exe"
        or pythonw.resolve(strict=True) != pythonw
        or Path(dispatcher_raw) != dispatcher
        or Path(state_raw) != state
        or registration_id != receipt["registration_id"]
    ):
        raise ValueError("旧派发器 BAT 的解释器、入口、状态根或登记身份不一致")
    receipt_path = _state_path(state, _RECEIPT)
    manifest = _state_path(app, "configs/scheduled_tasks.toml")
    data_before = {
        item: _sha(item.read_bytes()) for item in (vbs, bat, receipt_path, manifest, dispatcher)
    }
    if data_before[vbs] != _sha(vbs_raw) or data_before[bat] != _sha(bat_raw):
        raise ValueError("建证期间旧派发器启动原件已变化")
    if receipt["manifest_sha256"] == data_before[manifest]:
        raise ValueError("当前安装清单仍与旧登记匹配，不能证明旧派发器失权")
    observed = _installed_loader_facts(app, state, pythonw)
    if (
        observed.get("manifest_refused") is not True
        or observed.get("bat_header_sha256") != _sha((head + "\r\n").encode("gbk"))
        or any(_sha(item.read_bytes()) != digest for item, digest in data_before.items())
    ):
        raise ValueError("旧派发器标准启动链或已装入口拒绝仍待核")
    return _digest(
        {
            "reason": "installed_manifest_mismatch",
            "registered_manifest_sha256": receipt["manifest_sha256"],
            "files": {item.name: digest for item, digest in data_before.items()},
        }
    )


def _receipt_actions(receipt: dict[str, Any], names: set[str]) -> dict[str, Any]:
    wrappers = receipt.get("wrapper_arguments")
    originals = receipt.get("actions")
    disabled = receipt.get("disabled_tasks")
    if (
        not isinstance(wrappers, dict)
        or not isinstance(originals, dict)
        or set(wrappers) != set(originals)
        or not set(wrappers).issubset(names)
        or not isinstance(disabled, list)
        or not set(disabled).issubset(names)
        or len(disabled) != len(set(disabled))
    ):
        raise ValueError("旧登记动作身份或启用策略缺少完整映射")
    for name, wrapper in wrappers.items():
        original = originals[name]
        if not isinstance(original, dict):
            raise ValueError("旧登记原动作结构不一致")
        limit = original.get("execution_time_limit_s")
        if (
            not isinstance(wrapper, str)
            or not wrapper
            or not isinstance(original.get("path"), str)
            or not original["path"]
            or not isinstance(original.get("arguments"), str)
            or not isinstance(original.get("working_directory"), (str, type(None)))
            or not isinstance(limit, (int, float))
            or isinstance(limit, bool)
            or not math.isfinite(limit)
            or limit < 0
        ):
            raise ValueError("旧登记原动作结构不一致")
    return wrappers


def _read_present_task(
    name: str,
    row: dict[str, Any],
    receipt: dict[str, Any],
    wrappers: dict[str, Any],
    blocked_dispatch: str,
) -> LegacyTaskFact:
    is_dispatcher = name == TASK_NAME
    alias = "\\" + name
    enabled = row.get("enabled")
    status = row.get("state")
    instances = row.get("instances")
    triggers = row.get("triggers")
    actions = row.get("actions")
    last_run = row.get("last_run_utc")
    if (
        row.get("observed") != "present"
        or row.get("physical_name") != alias
        or type(enabled) is not bool
        or row.get("definition_enabled") is not enabled
        or type(status) is not int
        or status != (3 if enabled else 1)
        or type(instances) is not int
        or instances != 0
        or not isinstance(triggers, list)
        or not isinstance(actions, list)
        or len(actions) != 1
        or not isinstance(row.get("xml"), str)
        or not row["xml"]
        or not isinstance(row.get("sddl"), str)
        or not row["sddl"]
        or not isinstance(last_run, str)
    ):
        raise ValueError("实际任务别名、原定义、启用状态或实例待核")
    action = actions[0]
    if action.get("type") != 0 or not isinstance(action.get("path"), str) or not action["path"]:
        raise ValueError("旧物理任务缺少单一已知执行动作")
    if last_run != "never":
        _utc(last_run)
    if is_dispatcher:
        expected = f'"{receipt["vbs"]}" "{receipt["bat"]}"'
        if (
            triggers != [{"type": 9, "enabled": True}]
            or row.get("principal_matches") is not True
            or action["path"].casefold() != "wscript.exe"
            or action.get("arguments") != expected
        ):
            raise ValueError("旧派发器 LogonTrigger、主体或已登记动作不一致")
        original_enabled = bool(receipt["dispatcher_enabled"])
    else:
        if triggers:
            raise ValueError("旧业务叶子仍有独立触发器")
        if name in wrappers and (
            action["path"].casefold() != "wscript.exe"
            or action.get("arguments") != wrappers[name]
            or (action.get("working_directory") or "")
            != (receipt["actions"][name]["working_directory"] or "")
        ):
            raise ValueError("旧业务叶子的实际动作与旧包装登记不一致")
        if (
            name not in wrappers
            and "project_task_runner.py" in str(action.get("arguments")).casefold()
        ):
            raise ValueError("旧业务叶子存在未登记的包装动作")
        original_enabled = name not in receipt["disabled_tasks"]
    action_sha = _digest({"actions": actions, "xml": row["xml"], "sddl": row["sddl"]})
    block_sha = _digest({"dispatcher": blocked_dispatch, "triggers": triggers}) if enabled else None
    return LegacyTaskFact(
        None if is_dispatcher else name,
        alias,
        action_sha,
        original_enabled,
        "present",
        enabled,
        action_sha,
        last_run,
        False,
        block_sha,
        instances,
    )


def read_legacy_task_facts(
    state: Path,
    app_root: Path,
    *,
    prepared: LegacyRecoveryPreparation | None = None,
    absence_last_runs: Mapping[str, str] | None = None,
) -> tuple[LegacyTaskFact, ...]:
    """用正式 COM client 核旧物理定义。已撤下时，最后一次读回由消费方认证。"""
    with _evidence_errors():
        _canonical_dir(state)
        _canonical_dir(app_root)
        receipt_path = _state_path(state, _RECEIPT)
        receipt_raw = receipt_path.read_bytes()
        receipt = _object(receipt_raw)
        names, _wrapped = _legacy_tasks(receipt, state)
        if any("/" in name or "\\" in name or "\x00" in name for name in names) or any(
            name.casefold() == TASK_NAME.casefold() for name in names
        ):
            raise ValueError("旧任务不是单一根目录调度定义")
        wrappers = _receipt_actions(receipt, names)
        write_block = _dispatcher_write_block(app_root, state, receipt)
        definitions = _read_task_definitions(sorted(names))
        expected = names | {TASK_NAME}
        if set(definitions) != expected:
            raise ValueError("Windows 只读结果缺少精确旧任务集合")
        originals = (
            {} if prepared is None else {task.physical_name: task for task in prepared.tasks}
        )
        absent = absence_last_runs or {}
        tasks = []
        for name in sorted(expected):
            row = definitions[name]
            if row.get("observed") == "absent":
                alias = "\\" + name
                original = originals.get(alias)
                if original is None or alias not in absent:
                    raise ValueError("旧物理任务不存在，缺少可信的原动作及撤下前最后运行读回")
                task = LegacyTaskFact(
                    original.logical_name,
                    alias,
                    original.archived_action_sha256,
                    original.was_enabled,
                    "absent",
                    last_run_utc=absent[alias],
                )
                _validate_task_observation(task)
            else:
                task = _read_present_task(name, row, receipt, wrappers, write_block)
            tasks.append(task)
        if receipt_path.read_bytes() != receipt_raw:
            raise ValueError("物理定义取证期间旧登记变化")
        return tuple(tasks)
    raise AssertionError("证据异常处理须拒绝继续")


def _preparation_payload(preparation: LegacyRecoveryPreparation) -> dict[str, Any]:
    return {"schema": _PREPARATION_SCHEMA, "preparation": asdict(preparation)}


def load_legacy_preparation(state: Path) -> LegacyRecoveryPreparation:
    """正式消费只读取稳定围栏内持久落盘的预备格式。"""
    with _evidence_errors():
        _canonical_dir(state)
        path = _state_path(state, PREPARATION_NAME)
        payload = _object(path.read_bytes())
        if set(payload) != {"schema", "preparation"} or payload["schema"] != _PREPARATION_SCHEMA:
            raise ValueError("正式恢复预备格式不可核，现场预览不能用于消费")
        value = payload["preparation"]
        if set(value) != {"snapshot_sha256", "boot", "tasks"} or not _is_sha256(
            value["snapshot_sha256"]
        ):
            raise ValueError("正式恢复预备缺少精确原件摘要")
        boot = WindowsBootEpoch(**value["boot"])
        _verify_boot(boot)
        tasks = tuple(LegacyTaskFact(**task) for task in value["tasks"])
        if not tasks:
            raise ValueError("正式恢复预备缺少物理任务事实")
        for task in tasks:
            _validate_task_observation(task)
        return LegacyRecoveryPreparation(value["snapshot_sha256"], boot, tasks)
    raise AssertionError("证据异常处理须拒绝继续")


def prepare_legacy_recovery(state: Path, app_root: Path) -> LegacyRecoveryPreparation:
    """预备原件由同一 H2 围栏一次耐久落盘。"""
    with _evidence_errors(), legacy_recovery_fence(state) as fence:
        path = _state_path(state, PREPARATION_NAME)
        if path.exists() or path.is_symlink():
            raise ValueError("已存在同状态根预备原件，禁止覆盖")

        def read_maintenance_tasks() -> tuple[LegacyTaskFact, ...]:
            tasks = read_legacy_task_facts(state, app_root)
            if any(task.logical_name is None and task.enabled is not False for task in tasks):
                raise ValueError(
                    "正式预备前须先核实旧派发器已停用，避免旧登录触发器在重启后更新 LastRun"
                )
            return tasks

        prepared = fence.prepare(read_maintenance_tasks)
        atomic_write_json(path, _preparation_payload(prepared), durable=True, overwrite=False)
        return prepared
    raise AssertionError("证据异常处理须拒绝继续")


def _task_summary(tasks: Sequence[LegacyTaskFact]) -> list[dict[str, Any]]:
    return [
        {
            "logical_name": task.logical_name,
            "physical_name": task.physical_name,
            "archived_action_sha256": task.archived_action_sha256,
            "original_enabled": task.was_enabled,
            "enabled": task.enabled,
            "observed": task.observed,
            "last_run_utc": task.last_run_utc,
            "defined_triggers": (
                [{"type": 9, "enabled": True}] if task.logical_name is None else []
            )
            if task.observed == "present"
            else None,
            "effective_trigger": task.effective_trigger,
            "active_instances": task.active_instances,
            "write_block_sha256": task.write_block_sha256,
        }
        for task in tasks
    ]


def preview_legacy_preparation(state: Path, app_root: Path) -> dict[str, Any]:
    """只读预览既不打开 owner 锁，也不输出正式预备凭证。"""
    tasks = read_legacy_task_facts(state, app_root)
    report = {
        "status": "preview_only",
        "consumable": False,
        "stable_owner_file_observed": _state_path(state, _OWNER_LOCK).is_file(),
        "physical_tasks": _task_summary(tasks),
        "preparation_requirements": [
            "先核实旧派发器已停用，避免重启后的登录触发更新 LastRun"
            for task in tasks
            if task.logical_name is None and task.enabled is True
        ],
    }
    try:
        with _evidence_errors():
            before = _snapshot(state, lambda: tasks)
            boot = _read_windows_boot_epoch()
            _verify_boot(boot)
            _require_snapshot_before(before, boot, check_pid=True)
            if before != _snapshot(state, lambda: read_legacy_task_facts(state, app_root)):
                raise ValueError("预览期间原登记、槽或物理任务观察已变化")
        report.update(
            evidence_status="observed",
            registration_id=before.registration_id,
            active_rows=len(before.rows),
            kernel_record_id=boot.kernel_record_id,
        )
    except SubmissionUnavailable:
        report["evidence_status"] = "待核"
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--app-root", type=Path, required=True)
    parser.add_argument("--prepare", action="store_true", help="在稳定围栏下持久预备，默认只读预览")
    args = parser.parse_args()
    try:
        if args.prepare:
            evidence = prepare_legacy_recovery(args.state_root, args.app_root)
            report = {
                "status": "prepared",
                "snapshot_sha256": evidence.snapshot_sha256,
                "physical_tasks": _task_summary(evidence.tasks),
            }
        else:
            report = preview_legacy_preparation(args.state_root, args.app_root)
    except (SubmissionUnavailable, OSError, ValueError):
        print(json.dumps({"status": "待核", "consumable": False}))
        return 2
    print(json.dumps(report, ensure_ascii=True, sort_keys=True))
    return 2 if report.get("evidence_status") == "待核" else 0


if __name__ == "__main__":
    raise SystemExit(main())
