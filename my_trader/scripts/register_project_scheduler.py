#!/usr/bin/env python3
"""安装态收口：保留任务动作，删除本机日历触发器，注册登录保活入口。

提权注册时另加开机触发作补充；主体仍为 Interactive 令牌，无人登录时开机触发
不能拉起派发器，详见 ``_REGISTER`` 内注释。每轮注册都会重建派发器定义，
非提权重注册会退化为仅登录触发并显式告警。业务叶子与派发器统一写
RunLevel=HighestAvailable（主体仍 Interactive），读回非 1 即回滚，防止受限
令牌读不到提权写入的 state 工件。
"""

from __future__ import annotations

import base64
import argparse
import hashlib
import logging
import json
import os
import re
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path
from typing import Any, Callable, Iterable, Protocol
from contextlib import contextmanager
from collections.abc import Mapping
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from threading import RLock

_LOG = logging.getLogger(__name__)

# 嵌入式 Python 的 ._pth / -I 不加入脚本目录；必须在同级导入前自举。
_SCRIPTS = Path(__file__).resolve().parent
_ROOT = _SCRIPTS.parent
for _path in (_ROOT, _SCRIPTS):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

# 入口既可由平铺脚本直接导入，也可由 ``scripts`` 包导入；两种入口必须
# 共享同一模块对象，否则 ``_ACTIVE_UPDATE`` 会分裂成两个 ContextVar。
if __name__ == "register_project_scheduler":
    sys.modules.setdefault("scripts.register_project_scheduler", sys.modules[__name__])
elif __name__ == "scripts.register_project_scheduler":
    sys.modules.setdefault("register_project_scheduler", sys.modules[__name__])

from my_trader_pkg.common.project_schedule_rpc import (
    WINDOWS_RECOVERY_PRODUCER,
    WindowsRecoveryJournal,
    WindowsRecoveryMemento,
    WindowsRecoveryProof,
    windows_task_name_key,
)
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.project_registration_fence import (
    WRITE_REGISTRATION_JOURNAL,
    original_fence_failure,
    plan_leaf_fence,
    read_leaf_fence,
    record_leaf_fence_receipt,
    validate_leaf_fence_receipt,
)
from my_trader_pkg.common.project_schedule import (
    EXECUTION_CONTRACT_VERSION,
    SlotLedger,
    SubmissionUnavailable,
)
from my_trader_pkg.common.temporary_disable import (
    TEMPORARILY_DISABLED_MIN_AGE,
    TEMPORARILY_DISABLED_SINCE_UNKNOWN,
    overdue_temporarily_disabled,
)
from my_trader_pkg.common.registration_window import (
    EXIT_IN_BUSINESS_WINDOW,
    RegistrationBusy,
    RegistrationIntentCancelled,
    RegistrationWindowRefused,
    invocation_is_unregister,
    require_outside_business_window,
)
from project_scheduler import (
    RECEIPT_NAME,
    REGISTRATION_HEARTBEAT_TIMEOUT_S,
    TASK_NAME,
    load_registered_tasks,
    registered_windows_names,
    task_registration,
    validated_task_allowlist,
)
from project_task_runner import DEADLINE_BEFORE_SPAWN
from register_common import (
    bat_dir,
    bat_head,
    load_task_manifest,
    log_root,
    pythonw,
    query_registered_task_names,
    runtime_root,
    write_task_file,
)

_UPDATE_MUTEX = RLock()
_ACTIVE_UPDATE: ContextVar[RegistrationUpdate | None] = ContextVar(
    "project_registration_update", default=None
)

_TASK_PRINCIPAL = r"""
# 任务主体比较必须落到 SID：Task Scheduler 会把「机器\用户」规整成短账号名
# （实测 RegisterTaskDefinition 写入后读回为 "admin"），按全名相等比较会让
# 注册在自校验阶段被误判失败。
function Test-TaskPrincipal([string]$userId) {
  $current = [System.Security.Principal.WindowsIdentity]::GetCurrent()
  if ([string]::IsNullOrWhiteSpace($userId)) { return $false }
  if ($userId -match '^S-1-5-') { return ($userId -eq $current.User.Value) }
  try {
    $sid = (New-Object System.Security.Principal.NTAccount($userId)).Translate([System.Security.Principal.SecurityIdentifier])
  } catch { return $false }
  return ($sid.Value -eq $current.User.Value)
}
# 当前令牌是否为提权（Administrators 生效）令牌。UAC 过滤令牌把管理员组降为
# deny-only，IsInRole 返回假 —— 正是「非提权 launcher 注册」的判定口径。
function Test-ElevatedToken {
  $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
  return ([System.Security.Principal.WindowsPrincipal]::new($identity)).IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)
}
"""

_TASK_NAME_BINDING = r"""
function Get-PhysicalName([string]$name) {
  if ($null -ne $p.windowsNames -and $p.windowsNames.PSObject.Properties.Name -contains $name) {
    return [string]$p.windowsNames.$name
  }
  return $name
}
"""

_STOP_CONTROL = (
    _TASK_NAME_BINDING
    + r"""
function Get-ControlInstanceIds($task) {
  foreach ($instance in $task.GetInstances(0)) {
    if ([string]::IsNullOrWhiteSpace($instance.InstanceGuid)) { throw '控制任务实例身份不可核' }
    $identity = [Guid]::Parse($instance.InstanceGuid).ToString()
    if ($instance.State -notin @(2,4)) { throw '控制任务实例终态与枚举不一致' }
    $identity
  }
}
function Stop-ControlTask($task, [double]$timeoutSeconds = 10) {
  $before = @(Get-ControlInstanceIds $task)
  if ($before.Count -eq 0) {
    if ($task.State -in @(2,4)) { throw '控制任务仍活跃但实例不可见，拒绝猜测停止' }
    return @{ stopped = $false; instance_ids = @() }
  }
  $task.Stop(0)
  $watch = [Diagnostics.Stopwatch]::StartNew()
  while ($true) {
    $after = @(Get-ControlInstanceIds $task)
    if ($after.Count -eq 0 -and $task.State -notin @(2,4)) { break }
    if ($watch.Elapsed.TotalSeconds -ge $timeoutSeconds) { throw '控制任务停止请求已返回但实例退出未获确认' }
    [Threading.Thread]::Sleep(100)
  }
  return @{ stopped = $true; instance_ids = @($before) }
}
# 缺失任务必须按「不存在」处理：Windows PowerShell 5.1 对 GetTask 的
# FILE_NOT_FOUND(0x80070002) 抛 System.IO.FileNotFoundException，而 7.x 抛
# COMException —— 判据只认 HResult，不认托管异常类型，否则客户机上
# edition=dev 等未注册任务会让整轮注册在快照阶段崩掉。
function Test-TaskMissing([object]$errorItem) {
  while ($null -ne $errorItem.InnerException) { $errorItem = $errorItem.InnerException }
  return ($errorItem.HResult -eq -2147024894)
}
"""
)

_TASK_CLIENT = (
    _STOP_CONTROL
    + r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$p = [Console]::In.ReadToEnd() | ConvertFrom-Json
$service = New-Object -ComObject Schedule.Service
$service.Connect()
$folder = $service.GetFolder('\')
function Find-Task([string]$name) {
  $target = $name
  if ($null -ne $p.windowsNames -and $p.windowsNames.PSObject.Properties.Name -contains $name) {
    $target = [string]$p.windowsNames.$name
  }
  try { return $folder.GetTask($target) } catch {
    if (Test-TaskMissing $_.Exception) { return $null }
    throw
  }
}
"""
)

_QUARANTINE_TASK = (
    _TASK_CLIENT
    + r"""
function Read-WrappedTask([string]$name, [string]$arguments) {
  $task = $folder.GetTask($name)
  $def = $task.Definition
  if ($def.Triggers.Count -ne 0 -or $def.Actions.Count -ne 1) { throw "任务并非无触发器单动作: $name" }
  $action = $def.Actions.Item(1)
  if ($action.Type -ne 0 -or $action.Path -ne 'wscript.exe' -or $action.Arguments -cne $arguments) {
    throw "任务未绑定经核验的包装动作: $name"
  }
  return $task
}
$old = Read-WrappedTask $p.oldName $p.oldArguments
if ($p.phase -eq 'isolate') {
  $old.Enabled = $false
  $old = Read-WrappedTask $p.oldName $p.oldArguments
} elseif ($p.phase -notin @('stage','enable')) { throw '隔离阶段无效' }
if ($old.Enabled -or $old.Definition.Settings.Enabled) { throw '旧任务未读回禁用' }
if ($p.phase -eq 'isolate') {
  @{ path = $old.Path; xml = $old.Xml; enabled = $false } | ConvertTo-Json -Compress
  exit 0
}
$definition = $old.Definition
$principal = $definition.Principal
$sddl = $old.GetSecurityDescriptor(7)
if ($p.phase -eq 'stage' -and $null -eq (Find-Task $p.newName)) {
  $definition.Settings.Enabled = $false
  $definition.RegistrationInfo.URI = '\' + $p.newName
  $definition.Actions.Item(1).Arguments = $p.newArguments
  # TASK_CREATE，不允许更新任何已占用名称。
  $null = $folder.RegisterTaskDefinition($p.newName, $definition, 2, $principal.UserId, $null, $principal.LogonType, $sddl)
}
$new = Read-WrappedTask $p.newName $p.newArguments
$current = $new.Definition
if ($new.GetSecurityDescriptor(7) -cne $sddl -or
    $current.Principal.UserId -ne $principal.UserId -or
    $current.Principal.LogonType -ne $principal.LogonType -or
    $current.Principal.RunLevel -ne $principal.RunLevel -or
    $current.Settings.ExecutionTimeLimit -ne $definition.Settings.ExecutionTimeLimit -or
    $current.Settings.MultipleInstances -ne $definition.Settings.MultipleInstances -or
    $current.Actions.Item(1).WorkingDirectory -cne $definition.Actions.Item(1).WorkingDirectory) {
  throw '替代任务未保留旧运行约束'
}
if ($p.phase -eq 'enable') { $new.Enabled = $true }
$new = Read-WrappedTask $p.newName $p.newArguments
if ([bool]$new.Enabled -ne ($p.phase -eq 'enable') -or [bool]$new.Definition.Settings.Enabled -ne [bool]$new.Enabled) {
  throw '替代任务启用状态读回不符'
}
@{ path = $new.Path; enabled = [bool]$new.Enabled } | ConvertTo-Json -Compress
"""
)

_DISPATCHER_ACTION_CHECK = r"""
function Get-DispatcherActionError($definition, [string]$vbs, [string]$bat) {
  if ($definition.Actions.Count -ne 1 -or $definition.Actions.Item(1).Path -ne 'wscript.exe') { return 4 }
  if ($definition.Actions.Item(1).Arguments -ne ('"' + $vbs + '" "' + $bat + '"')) { return 5 }
  return 0
}
"""

_PAUSE = (
    _TASK_CLIENT
    + WRITE_REGISTRATION_JOURNAL
    + _DISPATCHER_ACTION_CHECK
    + _TASK_PRINCIPAL
    + r"""
$dispatcher = Find-Task $p.task
if ($null -ne $p.automaticController -and $null -ne $dispatcher) {
  $definition = $dispatcher.Definition
  if (-not $p.automaticController.hasReceipt -or
      (((-not [bool]$dispatcher.Enabled) -and -not [bool]$p.intentEvidence)) -or
      (Get-DispatcherActionError $definition $p.automaticController.vbs $p.automaticController.bat) -ne 0) {
    @{ identity_error = '同名派发器的动作、落点或启用状态与原登记不符，已取消自动注册' } | ConvertTo-Json -Compress
    return
  }
  if (-not (Test-TaskPrincipal $definition.Principal.UserId)) {
    @{ identity_error = '同名派发器的执行主体与当前 Windows 用户不符或无法核验，已取消自动注册' } | ConvertTo-Json -Compress
    return
  }
}
$snapshot = [ordered]@{ phase = 'pausing'; exists = ($null -ne $dispatcher); enabled = $true; running = $false; xml = ''; business = @{}; files = @(); stopped = @(); intent_enabled = $true }
if ($null -ne $p.previousLeafFence) { $snapshot.leaf_fence = $p.previousLeafFence }
if ($null -ne $p.originFailure) { $snapshot.origin_failure = $p.originFailure }
foreach ($name in $p.names) {
  $business = Find-Task $name
  if ($null -ne $business) {
    $snapshot.business[$name] = @{ xml = $business.Xml; user = $business.Definition.Principal.UserId; logon = $business.Definition.Principal.LogonType; sddl = $business.GetSecurityDescriptor(7); enabled = $business.Enabled }
    foreach ($action in $business.Definition.Actions) {
      foreach ($match in [regex]::Matches($action.Arguments, '(?i)"([^"]+\.(?:bat|cmd|vbs|py))"')) { $snapshot.files += $match.Groups[1].Value }
    }
  }
}
if ($null -ne $dispatcher) {
  $snapshot.enabled = $dispatcher.Enabled
  # F2：物理 Disabled 可能是安装器/失败事务留下，不等于用户意图。
  $snapshot.intent_enabled = ([bool]$dispatcher.Enabled) -or [bool]$p.intentEvidence
  $snapshot.running = ($dispatcher.State -in @(2,4))
  $snapshot.xml = $dispatcher.Xml
  $snapshot.user = $dispatcher.Definition.Principal.UserId
  $snapshot.logon = $dispatcher.Definition.Principal.LogonType
  $snapshot.sddl = $dispatcher.GetSecurityDescriptor(7)
  Write-RegistrationJournal $p.journal $snapshot
  try {
    $dispatcher.Enabled = $false
    $stopEvidence = Stop-ControlTask $dispatcher
    $snapshot.stop_status = if ($stopEvidence.stopped) { 'confirmed_exit' } else { 'not_running_at_stop' }
    if ($stopEvidence.stopped) {
      $snapshot.stopped += $p.task
      $snapshot.stopped_instance_ids = @($stopEvidence.instance_ids)
    }
    Write-RegistrationJournal $p.journal $snapshot
  } catch {
    # 未确认实例退出时保持禁用，不把 Stop 返回或旧 Running 当恢复授权。
    $dispatcher.Enabled = $false
    $snapshot.stop_status = 'unknown'
    $snapshot.stop_error = $_.Exception.Message
    try { Write-RegistrationJournal $p.journal $snapshot } catch { }
    throw
  }
}
$snapshot | ConvertTo-Json -Depth 10 -Compress
"""
)

_PREFLIGHT_RESTORE = (
    _TASK_CLIENT
    + _TASK_PRINCIPAL
    + r"""
# 2026-11-30 1.0.72 首启现场：非提权 launcher 触发注册 → 暂停旧派发器 → 恢复时
# $folder.RegisterTask($task, $oldXml.OuterXml, ...) 报 E_ACCESSDENIED（0x80070005）。
# 微软文档：注册带开机触发（BootTrigger）的任务需要 Administrators 令牌；旧派发器
# 由提权登记创建时带 BootTrigger，非提权令牌重登记它必定被拒。本探针只读，不写盘、
# 不动任务，供 Python 在**暂停/改写任何任务之前**判定本轮恢复是否需要提权。
$dispatcher = Find-Task $p.task
$boot = $false
if ($null -ne $dispatcher) {
  $boot = [regex]::IsMatch(
    [string]$dispatcher.Xml,
    '<BootTrigger[\s/>]',
    [Text.RegularExpressions.RegexOptions]::IgnoreCase
  )
}
@{
  elevated = [bool](Test-ElevatedToken)
  dispatcher_exists = ($null -ne $dispatcher)
  dispatcher_boot_trigger = $boot
} | ConvertTo-Json -Compress
"""
)


_LEAF_PHYSICAL_IDENTITY = r"""
function Confirm-LeafPhysicalIdentity($leaf, $expected, [string]$physical) {
  $principal = $leaf.Definition.Principal
  $observed = @{
    physical_name = [string]$leaf.Name
    user = [string]$principal.UserId
    logon = $principal.LogonType
    sddl = $leaf.GetSecurityDescriptor(7)
  }
  if ($null -eq $expected -or $observed.physical_name -cne $physical -or
      [string]::IsNullOrWhiteSpace($observed.user) -or $observed.user -cne $expected.user -or
      $null -eq $observed.logon -or $observed.logon -ne $expected.logon -or
      [string]::IsNullOrWhiteSpace($observed.sddl) -or $observed.sddl -cne $expected.sddl) {
    throw "业务叶子物理身份变化或不可核: $physical"
  }
  return $observed
}
"""

_FENCE_LEAVES = (
    _TASK_CLIENT
    + WRITE_REGISTRATION_JOURNAL
    + _LEAF_PHYSICAL_IDENTITY
    + r"""
$journal = $null
if ($p.fenceJournal) {
  $journal = Get-Content -LiteralPath $p.fenceJournal -Raw -Encoding UTF8 | ConvertFrom-Json
  if ($journal.leaf_fence.transaction_id -cne $p.fenceTransaction) { throw '业务围栏事务身份失配' }
}
foreach ($name in $p.names) {
  $old = $p.snapshot.business.$name
  if ($null -eq $old) { continue }
  $current = Find-Task $name
  if ($null -eq $current -or $current.Xml -cne $old.xml) { throw "原动作定义在围栏前变化: $name" }
  if ([bool]$current.Enabled -ne [bool]$old.enabled) { throw "原动作启用态在围栏前变化: $name" }
  if ($null -ne $journal) {
    $initial = $journal.leaf_fence.initial.$name
    $physical = Get-PhysicalName $name
    if ($initial.identity.physical_name -cne $physical) { throw "业务叶子原物理身份未登记: $name" }
    $null = Confirm-LeafPhysicalIdentity $current $initial.identity $physical
  }
  if (-not $old.enabled) { continue }
  if ($null -ne $journal) {
    if ($initial.enabled -ne $true) { throw "原动作启用态未登记: $name" }
    $journal.leaf_fence.attempting = $name
    Write-RegistrationJournal $p.fenceJournal $journal
  }
  $current.Enabled = $false
  $readback = Find-Task $name
  if ($null -eq $readback -or $readback.Enabled) { throw "业务叶子未读回禁用: $name" }
  if ($null -ne $journal) {
    $identity = Confirm-LeafPhysicalIdentity $readback $initial.identity $physical
    if ((Get-LeafDefinition $readback.Xml) -cne (Get-LeafDefinition $old.xml)) {
      throw "业务叶子禁用读回时定义变化: $name"
    }
    $proof = @{ disabled_xml = $readback.Xml; identity = $identity; originally_enabled = $true }
    $journal.leaf_fence.affected | Add-Member NoteProperty $name $proof -Force
    $journal.leaf_fence.attempting = $null
    Write-RegistrationJournal $p.fenceJournal $journal
  }
}
foreach ($name in $p.names) {
  if ($null -eq $p.snapshot.business.$name) {
    if ($p.verifyQuietReadback -and $null -ne (Find-Task $name)) { throw "业务叶子在围栏期间出现: $name" }
    continue
  }
  $current = $folder.GetTask((Get-PhysicalName $name))
  $instances = @(Get-ControlInstanceIds $current)
  if ($instances.Count -ne 0 -or $current.State -in @(2,4)) { throw "业务叶子仍在途，拒绝改写动作文件: $name" }
  if ($current.Enabled) { throw "业务叶子未读回禁用: $name" }
  if ($null -ne $journal) {
    $null = Confirm-LeafPhysicalIdentity $current $journal.leaf_fence.initial.$name.identity (Get-PhysicalName $name)
    if ((Get-LeafDefinition $current.Xml) -cne (Get-LeafDefinition $p.snapshot.business.$name.xml)) {
      throw "业务叶子静默读回时定义变化: $name"
    }
  }
}
@{ quiet = $true; quiet_tasks = @($p.names) } | ConvertTo-Json -Compress
"""
)

_VERIFY_UNREGISTERED = (
    _TASK_CLIENT
    + r"""
$absent = @()
foreach ($name in $p.targets) {
  if ($null -ne (Find-Task $name)) { throw "注销后仍存在任务: $name" }
  $absent += $name
}
@{ absent_tasks = $absent } | ConvertTo-Json -Compress
"""
)

_RELEASE_LEAVES = (
    _TASK_CLIENT
    + r"""
$readback = @{}
foreach ($name in $p.names) {
  $old = $p.snapshot.business.$name
  $current = Find-Task $name
  if ($null -eq $current) {
    if ($null -ne $p.finalEnabled -and $p.finalEnabled.PSObject.Properties.Name -contains $name) { throw "committed leaf missing: $name" }
    continue
  }
  if ($null -ne $p.finalEnabled -and $p.finalEnabled.PSObject.Properties.Name -contains $name) {
    $current.Enabled = [bool]$p.finalEnabled.$name -and $p.disabled -notcontains $name
  } elseif ($null -ne $old) {
    $current.Enabled = [bool]$old.enabled -and $p.disabled -notcontains $name
  }
  # SCH-01：重新取任务对象读回物理启用态，交 Python 与终态意图逐条核对。
  $readback[$name] = [bool](Find-Task $name).Enabled
}
@{ released = $true; readback = $readback } | ConvertTo-Json -Compress
"""
)


# 任务定义语义比较（2026-12-01，B4）：
# Windows 读回任务 XML 时会做规范化 —— 编码声明大小写、节点/属性顺序、自闭合写法、
# 补回 <RegistrationInfo><SecurityDescriptor>、按缺省值省略节点。原先用
# ``$current.Xml -cne $old.xml`` 逐字比较判「恢复读回完整」，在真实机器上恒假：
# 2026-11-30 现场提权恢复把派发器写回后仍报「未获完整读回」，事务永久停在
# partial_failed_stopped。这里只比语义字段（存在性/关键 Settings/Principal/
# Actions/Triggers），缺省值按 Task Scheduler 文档在**两端**补齐，RegistrationInfo
# 与 <Settings><Enabled>（另由任务属性读回核对）不参与比较。真定义漂移仍判红。
# 已知接受边界：SDDL/RegistrationInfo 不参与语义比较，ACL 漂移不判红（回滚本身用
# ``$old.sddl`` 重登记，ACL 由 RegisterTask 的 sddl 参数恢复）；``WakeToRun`` 等
# 白名单外 Settings 与部分 Triggers 子字段同理不比。
_TASK_SEMANTIC = r"""
function Get-TaskText($node, [string]$name) {
  if ($null -eq $node) { return '' }
  $child = $node.SelectSingleNode("*[local-name()='$name']")
  if ($null -eq $child) { return '' }
  return ([string]$child.InnerText).Trim()
}
function Format-TaskSeconds([string]$value, [double]$default) {
  if ([string]::IsNullOrWhiteSpace($value)) { return $default.ToString('0.###', [Globalization.CultureInfo]::InvariantCulture) }
  try { $seconds = ([Xml.XmlConvert]::ToTimeSpan($value.Trim())).TotalSeconds }
  catch { return 'invalid:' + $value.Trim() }
  return ([double]$seconds).ToString('0.###', [Globalization.CultureInfo]::InvariantCulture)
}
function Format-TaskBool([string]$value, [bool]$default) {
  if ([string]::IsNullOrWhiteSpace($value)) { if ($default) { return 'true' } else { return 'false' } }
  if ($value.Trim() -ieq 'true') { return 'true' }
  if ($value.Trim() -ieq 'false') { return 'false' }
  return $value.Trim()
}
function Format-TaskInt([string]$value, [int]$default) {
  if ([string]::IsNullOrWhiteSpace($value)) { return [string]$default }
  try { return [string][int]$value.Trim() } catch { return 'invalid:' + $value.Trim() }
}
# 主体按 SID 归一：Task Scheduler 会把「机器\用户」存成短账号名，逐字比较会假红。
function Format-TaskUserId([string]$userId) {
  if ([string]::IsNullOrWhiteSpace($userId)) { return '' }
  $value = $userId.Trim()
  if ($value -match '^S-1-5-') { return $value }
  try { return (New-Object System.Security.Principal.NTAccount($value)).Translate([System.Security.Principal.SecurityIdentifier]).Value }
  catch { return $value.ToLowerInvariant() }
}
# 时间边界归一：读回可能带小数秒或时区偏移，按秒级墙钟比较。
function Format-TaskBoundary([string]$value) {
  if ([string]::IsNullOrWhiteSpace($value)) { return '' }
  try {
    $parsed = [datetime]::Parse($value.Trim(), [Globalization.CultureInfo]::InvariantCulture)
    return $parsed.ToString('yyyy-MM-ddTHH:mm:ss', [Globalization.CultureInfo]::InvariantCulture)
  } catch { return $value.Trim() }
}
function Get-TaskSemantic([string]$xmlText) {
  if ([string]::IsNullOrWhiteSpace($xmlText)) { throw '任务定义 XML 为空，恢复读回语义不可核' }
  try { [xml]$doc = $xmlText } catch { throw '任务定义 XML 不可解析: ' + $_.Exception.Message }
  $task = $doc.SelectSingleNode("/*[local-name()='Task']")
  if ($null -eq $task) { throw '任务定义缺少 Task 根节点' }
  $settings = $task.SelectSingleNode("*[local-name()='Settings']")
  $idle = $null
  $restart = $null
  if ($null -ne $settings) {
    $idle = $settings.SelectSingleNode("*[local-name()='IdleSettings']")
    $restart = $settings.SelectSingleNode("*[local-name()='RestartOnFailure']")
  }
  $sem = [ordered]@{}
  # 缺省值口径：Task Scheduler 文档（未写出节点即取文档缺省），两端用同一份补齐。
  $sem['settings.execution_time_limit_s'] = Format-TaskSeconds (Get-TaskText $settings 'ExecutionTimeLimit') 259200
  $sem['settings.disallow_start_if_on_batteries'] = Format-TaskBool (Get-TaskText $settings 'DisallowStartIfOnBatteries') $true
  $sem['settings.stop_if_going_on_batteries'] = Format-TaskBool (Get-TaskText $settings 'StopIfGoingOnBatteries') $true
  $sem['settings.allow_hard_terminate'] = Format-TaskBool (Get-TaskText $settings 'AllowHardTerminate') $true
  $sem['settings.hidden'] = Format-TaskBool (Get-TaskText $settings 'Hidden') $false
  $sem['settings.start_when_available'] = Format-TaskBool (Get-TaskText $settings 'StartWhenAvailable') $false
  $sem['settings.multiple_instances'] = Get-TaskText $settings 'MultipleInstancesPolicy'
  if ($sem['settings.multiple_instances'] -eq '') { $sem['settings.multiple_instances'] = 'IgnoreNew' }
  $sem['settings.priority'] = Format-TaskInt (Get-TaskText $settings 'Priority') 7
  $sem['settings.idle_duration_s'] = Format-TaskSeconds (Get-TaskText $idle 'Duration') 600
  $sem['settings.idle_wait_timeout_s'] = Format-TaskSeconds (Get-TaskText $idle 'WaitTimeout') 3600
  $sem['settings.idle_stop_on_idle_end'] = Format-TaskBool (Get-TaskText $idle 'StopOnIdleEnd') $true
  $sem['settings.idle_restart_on_idle'] = Format-TaskBool (Get-TaskText $idle 'RestartOnIdle') $false
  $sem['settings.restart_count'] = Format-TaskInt (Get-TaskText $restart 'Count') 0
  $sem['settings.restart_interval_s'] = Format-TaskSeconds (Get-TaskText $restart 'Interval') 0
  $principal = $task.SelectSingleNode("*[local-name()='Principals']/*[local-name()='Principal']")
  $sem['principal.user_sid'] = Format-TaskUserId (Get-TaskText $principal 'UserId')
  $sem['principal.logon_type'] = Get-TaskText $principal 'LogonType'
  $sem['principal.run_level'] = Get-TaskText $principal 'RunLevel'
  $actions = $task.SelectSingleNode("*[local-name()='Actions']")
  $actionIndex = 0
  if ($null -ne $actions) {
    foreach ($action in $actions.ChildNodes) {
      if ($action.NodeType -ne [System.Xml.XmlNodeType]::Element) { continue }
      $actionIndex = $actionIndex + 1
      $command = Get-TaskText $action 'Command'
      if ($command -eq '') { $command = Get-TaskText $action 'Path' }
      $sem['actions.' + $actionIndex + '.kind'] = ([string]$action.LocalName).ToLowerInvariant()
      $sem['actions.' + $actionIndex + '.command'] = $command.ToLowerInvariant()
      $sem['actions.' + $actionIndex + '.arguments'] = Get-TaskText $action 'Arguments'
      $sem['actions.' + $actionIndex + '.working_directory'] = (Get-TaskText $action 'WorkingDirectory').ToLowerInvariant()
    }
  }
  $sem['actions.count'] = [string]$actionIndex
  $triggers = $task.SelectSingleNode("*[local-name()='Triggers']")
  $triggerIndex = 0
  if ($null -ne $triggers) {
    foreach ($trigger in $triggers.ChildNodes) {
      if ($trigger.NodeType -ne [System.Xml.XmlNodeType]::Element) { continue }
      $triggerIndex = $triggerIndex + 1
      $kind = [string]$trigger.LocalName
      $sem['triggers.' + $triggerIndex + '.kind'] = $kind
      if ($kind -in @('LogonTrigger', 'BootTrigger')) {
        $sem['triggers.' + $triggerIndex + '.user_sid'] = Format-TaskUserId (Get-TaskText $trigger 'UserId')
      } elseif ($kind -in @('TimeTrigger', 'CalendarTrigger')) {
        $sem['triggers.' + $triggerIndex + '.start_boundary'] = Format-TaskBoundary (Get-TaskText $trigger 'StartBoundary')
        $repetition = $trigger.SelectSingleNode("*[local-name()='Repetition']")
        $sem['triggers.' + $triggerIndex + '.interval_s'] = Format-TaskSeconds (Get-TaskText $repetition 'Interval') 0
      }
    }
  }
  $sem['triggers.count'] = [string]$triggerIndex
  return $sem
}
function Compare-TaskSemantic([string]$expectedXml, [string]$actualXml, [string]$label) {
  # 差异逐条写到管道（空差异 = 无输出）；调用方用 @(...).Count / foreach 消费。
  $expected = Get-TaskSemantic $expectedXml
  $actual = Get-TaskSemantic $actualXml
  foreach ($key in $expected.Keys) {
    if (-not $actual.Contains($key)) {
      $label + '.' + $key + ': 期望 ' + [string]$expected[$key] + ' / 实读 <缺失>'
    } elseif ([string]$expected[$key] -cne [string]$actual[$key]) {
      $label + '.' + $key + ': 期望 ' + [string]$expected[$key] + ' / 实读 ' + [string]$actual[$key]
    }
  }
  foreach ($key in $actual.Keys) {
    if (-not $expected.Contains($key)) {
      $label + '.' + $key + ': 期望 <缺失> / 实读 ' + [string]$actual[$key]
    }
  }
}
"""


_RESTORE_INTACT = (
    _TASK_CLIENT
    + _LEAF_PHYSICAL_IDENTITY
    + _TASK_SEMANTIC
    + r"""
function Set-EnabledNode($doc, [string]$value, [switch]$Optional) {
  $settings = $doc.SelectSingleNode("/*[local-name()='Task']/*[local-name()='Settings']")
  if ($null -eq $settings) {
    if ($Optional) { return }
    throw '任务缺少 Settings，启用状态不可核'
  }
  $node = $settings.SelectSingleNode("*[local-name()='Enabled']")
  if ($null -eq $node) {
    $node = $doc.CreateElement('Enabled', $settings.NamespaceURI)
    $null = $settings.AppendChild($node)
  }
  $node.InnerText = $value
}
$dispatcher = Find-Task $p.task
if ($null -ne $dispatcher) { $dispatcher.Enabled = $false; $null = Stop-ControlTask $dispatcher }
$restoreNames = $p.names
if ($p.fenceOnly) { $restoreNames = @($p.fenceAffected.PSObject.Properties | ForEach-Object { $_.Name }) }
foreach ($name in $restoreNames) {
  $current = Find-Task $name
  $old = $p.snapshot.business.$name
  if ($p.fenceOnly) {
    $proof = $p.fenceAffected.$name
    if ($null -eq $current -or $old.enabled -ne $true) { throw "业务叶子围栏恢复身份不可核: $name" }
    $physical = Get-PhysicalName $name
    if ($proof.identity.physical_name -cne $physical) { throw "业务叶子恢复时物理身份失配: $name" }
    $null = Confirm-LeafPhysicalIdentity $current $proof.identity $physical
    if ($current.Enabled -and $current.Xml -ceq $old.xml) { continue }
    if ($current.Enabled -or $current.Xml -cne $proof.disabled_xml) {
      throw "业务叶子围栏恢复时身份变化: $name"
    }
    $current.Enabled = $true
    continue
  }
  $physical = $name
  if ($null -ne $p.windowsNames -and $p.windowsNames.PSObject.Properties.Name -contains $name) {
    $physical = [string]$p.windowsNames.$name
  }
  if ($null -eq $old) {
    if ($null -ne $current) {
      if ($current.State -in @(2,4)) { throw "新动作已有未知运行，不能假称删除已回收: $name" }
      $folder.DeleteTask($physical,0)
    }
  } elseif ($null -eq $current) {
    $null = $folder.RegisterTask($physical,$old.xml,6,$old.user,$null,$old.logon,$old.sddl)
  } else {
    # 只在**语义**定义真变化时重登记：逐字 XML 比较在 Windows 规范化后恒假，
    # 会给每次恢复都补一次需要提权的 RegisterTask（2026-11-30 E_ACCESSDENIED 现场）。
    if (@(Compare-TaskSemantic ([string]$old.xml) ([string]$current.Xml) "业务任务 $name").Count -gt 0) {
      $null = $folder.RegisterTask($physical,$old.xml,6,$old.user,$null,$old.logon,$old.sddl)
    }
    $folder.GetTask($physical).Enabled = [bool]$old.enabled
  }
}
if ($p.snapshot.exists) {
  [xml]$oldXml = $p.snapshot.xml
  # 启用态任务 XML 允许省略 <Settings><Enabled>（缺省即 true）；恢复路径必须
  # 补出节点再置 false，不能把「缺省启用」误判为「启用状态不可核」。
  Set-EnabledNode $oldXml 'false'
  $null = $folder.RegisterTask($p.task,$oldXml.OuterXml,6,$p.snapshot.user,$null,$p.snapshot.logon,$p.snapshot.sddl)
  $dispatcher = $folder.GetTask($p.task)
} elseif ($null -ne $dispatcher) { $folder.DeleteTask($p.task,0); $dispatcher = $null }
# 读回完整性改判**结构化字段**（B4）：exists / enabled / 关键 Settings / Principal /
# Actions / Triggers 语义一致即完整，Windows 规范化（编码/顺序/自闭合/补
# RegistrationInfo）不再制造恒假；真定义漂移仍逐项判红并留下差异清单。
$mismatch = [Collections.Generic.List[string]]::new()
foreach ($name in $p.names) {
  $current = Find-Task $name
  $old = $p.snapshot.business.$name
  if (($null -eq $current) -ne ($null -eq $old)) {
    $mismatch.Add("业务任务存在性不符: $name")
    continue
  }
  if ($null -eq $current) { continue }
  if ([bool]$current.Enabled -ne [bool]$old.enabled) { $mismatch.Add("业务任务启用态不符: $name") }
  if ($p.fenceOnly -and $null -ne $old) {
    $null = Confirm-LeafPhysicalIdentity $current $old (Get-PhysicalName $name)
  }
  foreach ($item in (Compare-TaskSemantic ([string]$old.xml) ([string]$current.Xml) "业务任务 $name")) {
    $mismatch.Add($item)
  }
}
if ($p.snapshot.exists) {
  if ($null -eq $dispatcher) {
    $mismatch.Add('派发器存在性不符: 期望存在 / 实读缺失')
  } else {
    foreach ($item in (Compare-TaskSemantic ([string]$p.snapshot.xml) ([string]$dispatcher.Xml) '派发器')) {
      $mismatch.Add($item)
    }
  }
} elseif ($null -ne $dispatcher) {
  $mismatch.Add('派发器存在性不符: 期望缺失 / 实读存在')
}
# 业务叶子未被本事务停止；旧 Running 快照不能重放已自然完成的动作。
# 1) 收据身份不可核时禁止把控制循环拉回运行（fail-closed），但「已确认停止」是已知终态：
#    只要读回确认派发器确实 Disabled 且未运行，就允许事务终态化（restored + 停止标记）。
#    否则升级后失败一次的事务永远停在 partial_failed_stopped，后续注册被恢复入口永久拒绝。
# 2) 仅 Manifest 漂移（身份可核）时由 Python 侧传 allowControllerRestore=true：派发器
#    自身在清单不匹配时会进入 waiting_for_registration，不会派发，恢复运行是安全的。
$controllerLeftStopped = $false
if ($p.allowControllerRestore -eq $false) {
  if ($null -eq $dispatcher) {
    $controllerLeftStopped = $true
  } elseif ((-not $dispatcher.Enabled) -and ($dispatcher.State -notin @(2,4))) {
    $controllerLeftStopped = $true
  } else {
    $mismatch.Add('控制循环未按失败恢复约定保持停止')
  }
}
$intact = ($mismatch.Count -eq 0)
if ($intact -and $p.snapshot.exists -and $p.allowControllerRestore -ne $false) {
  try {
    $dispatcher.Enabled = $p.snapshot.enabled
    if ($p.snapshot.stopped -contains $p.task) {
      if (-not $p.snapshot.enabled) { $intact = $false }
      elseif ($dispatcher.State -notin @(2,4)) { $null = $dispatcher.Run($null) }
    }
  } catch {
    $dispatcher.Enabled = $false
    $dispatcher.Stop(0)
    throw
  }
}
if (-not $intact -and $mismatch.Count -eq 0) { $mismatch.Add('恢复读回未获完整确认') }
@{ intact = $intact; mismatches = @($mismatch); controller_left_stopped = $controllerLeftStopped } | ConvertTo-Json -Compress
"""
)


def _run_powershell_script(
    script: str,
    payload: dict,
    *,
    timeout: float | None = None,
    prefix: str = "mynautilustrader-ps-",
) -> subprocess.CompletedProcess[bytes]:
    """用受控临时脚本文件执行 PowerShell：脚本正文不进命令行，payload 仍走 stdin。

    2026-12-01 现场（1.0.73 安装态）：``_RESTORE_INTACT`` 源 14,424 字符，
    ``-EncodedCommand`` 的 base64 达 38,464 字符，连同开关超过 Windows 命令行
    上限 32,767 ⇒ CreateProcess 抛 ``[WinError 206] 文件名或扩展名太长``，恢复
    步骤**根本没有执行**，事务停在 ``partial_failed_stopped``、派发器留成 Disabled。

    因此脚本正文一律写入随机命名的受控临时 ``.ps1``（``finally`` 删除），命令行只
    保留文件路径；调用语义（stdin 传 payload、stdout 回 JSON、timeout）与原先的
    ``-EncodedCommand`` 一致，脚本大小不再受命令行上限约束。
    """
    fd, script_path = tempfile.mkstemp(prefix=prefix, suffix=".ps1")
    os.close(fd)
    try:
        Path(script_path).write_text(script, encoding="utf-8-sig")
        return subprocess.run(  # nosec B603 B607 —— 脚本正文由本模块固定生成，shell=False
            [
                "powershell",
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-File",
                script_path,
            ],
            input=json.dumps(payload, ensure_ascii=True).encode("ascii"),
            capture_output=True,
            timeout=timeout,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    finally:
        try:
            os.unlink(script_path)
        except OSError as exc:
            logging.debug("清理 PowerShell 临时脚本失败: %s", exc)


def _powershell_json(code: str, payload: dict, *, timeout: float | None = None) -> dict:
    result = _run_powershell_script(code, payload, timeout=timeout)
    if result.returncode:
        from register_common import decode_os_output

        raise RuntimeError(decode_os_output(result.stderr))
    return json.loads(result.stdout.decode("utf-8-sig"))


def _run_register_transaction(script: str, payload: dict) -> subprocess.CompletedProcess[bytes]:
    """用临时脚本文件执行注册事务，避免编码命令超过 Windows 命令行上限。"""
    # 事务内部按单调预算失败并恢复；外部硬杀会绕过 PowerShell catch。
    return _run_powershell_script(
        script, payload, timeout=None, prefix="mynautilustrader-register-"
    )


def _file_digest(path: Path) -> str | None:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else None


class WindowsQuarantineAuthority(Protocol):
    """宿主必须能核实旧动作已永久失权且旧 writer 整树退出。"""

    def isolate_old_task(
        self, journal: WindowsRecoveryJournal, wrapper_arguments: str
    ) -> tuple[bytes, bytes]:
        """返回同次 Windows 失权、排空原件；缺事实时抛错。"""

    def stage_replacement(self, journal: WindowsRecoveryJournal, wrapper_arguments: str) -> None:
        """仅创建唯一的新物理名，核验禁用、无触发器和动作读回，可安全重试。"""

    def enable_replacement(self, journal: WindowsRecoveryJournal, wrapper_arguments: str) -> None:
        """重验旧动作仍失权，再启用新物理名并读回，禁止启动业务。"""


def _installed_fence_digest(root: Path) -> str | None:
    paths = (
        "scripts/run_hidden.vbs",
        "scripts/project_scheduler.py",
        "scripts/project_task_runner.py",
        "my_trader_pkg/common/project_schedule.py",
        "my_trader_pkg/common/project_schedule_rpc.py",
        "my_trader_pkg/common/proc_util.py",
    )
    try:
        digests = [(path, hashlib.sha256((root / path).read_bytes()).hexdigest()) for path in paths]
    except FileNotFoundError:
        return None
    return hashlib.sha256(json.dumps(digests).encode()).hexdigest()


class _RegisteredWindowsQuarantine:
    """用旧登记钉住的入口围栏和同调用 Job 终态出证。"""

    def __init__(self, ledger: SlotLedger, fence_digest: str, old_arguments: str):
        self.ledger = ledger
        self.fence_digest = fence_digest
        self.old_arguments = old_arguments

    def _windows(self, journal: WindowsRecoveryJournal, phase: str, replacement: str = "") -> dict:
        memento = journal.memento
        payload = _powershell_json(
            _QUARANTINE_TASK,
            {
                "phase": phase,
                "oldName": memento.old_task_name,
                "oldArguments": self.old_arguments,
                "newName": memento.new_task_name,
                "newArguments": replacement,
            },
            timeout=60,
        )
        expected = memento.old_task_name if phase == "isolate" else memento.new_task_name
        actual = payload.get("path")
        if not isinstance(actual, str) or windows_task_name_key(actual) != windows_task_name_key(
            expected
        ):
            raise RuntimeError("Windows 实际回读的物理任务名不符")
        return payload

    def isolate_old_task(
        self, journal: WindowsRecoveryJournal, wrapper_arguments: str
    ) -> tuple[bytes, bytes]:
        memento = journal.memento
        if wrapper_arguments != self.old_arguments:
            raise RuntimeError("旧登记包装参数不符")
        windows = self._windows(journal, "isolate")
        if windows.get("enabled") is not False or not windows.get("xml"):
            raise RuntimeError("旧物理任务未读回失权")
        slots = []
        for old in journal.prepared["slots"]:
            slot = old["slot"]
            frozen = json.loads(old["detail"])
            current = self.ledger.read(memento.task_id, slot)
            if current is None:
                raise RuntimeError(f"{slot} 缺同次旧运行事实")
            status, raw = current
            record = json.loads(raw)
            if (
                (record.get("registration_id"), record.get("task_id"), record.get("slot"))
                != (memento.registration_id, memento.task_id, slot)
                or not record.get("invocation_id")
                or record["invocation_id"] != frozen.get("invocation_id")
            ):
                raise RuntimeError(f"{slot} 旧运行身份不可核")
            if (
                frozen.get("started_at")
                or record.get("started_at")
                or old["status"] == "running"
                or status in {"running", "completed", "failed"}
            ):
                tree = record.get("tree_evidence", {})
                try:
                    started, finished = (
                        datetime.fromisoformat(record[field])
                        for field in ("started_at", "finished_at")
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    raise RuntimeError(f"{slot} 尚无同次执行终态") from exc
                deadline_before_spawn = (
                    status == "missed"
                    and record.get("execution_start") == DEADLINE_BEFORE_SPAWN
                    and record.get("not_started") is True
                    and record.get("returncode") == 124
                    and record.get("tree_evidence") == {}
                    and type(record.get("runner_pid")) is int
                    and record["runner_pid"] > 0
                )
                job_drained = (
                    isinstance(tree, dict)
                    and tree.get("status") == "DRAINED"
                    and tree.get("tree_drained") is True
                    and tree.get("ownership") == "JOB"
                    and type(tree.get("root_pid")) is int
                    and tree["root_pid"] > 0
                )
                if (
                    status not in {"completed", "failed", "missed"}
                    or record.get("completion_status") != status
                    or started.tzinfo is None
                    or finished.tzinfo is None
                    or started > finished
                    or (frozen.get("started_at") and frozen["started_at"] != record["started_at"])
                    or not (deadline_before_spawn or job_drained)
                ):
                    raise RuntimeError(f"{slot} 旧 writer 整树排空事实不足")
            slots.append({"slot": slot, "status": status, "detail": raw})
        evidence = {
            "prior_state_sha256": journal.prior_state_sha256,
            "installed_fence_sha256": self.fence_digest,
        }
        return (
            json.dumps({**evidence, "windows": windows}, ensure_ascii=False).encode(),
            json.dumps({**evidence, "slots": slots}, ensure_ascii=False).encode(),
        )

    def stage_replacement(self, journal: WindowsRecoveryJournal, wrapper_arguments: str) -> None:
        if self._windows(journal, "stage", wrapper_arguments).get("enabled") is not False:
            raise RuntimeError("替代任务未读回禁用")

    def enable_replacement(self, journal: WindowsRecoveryJournal, wrapper_arguments: str) -> None:
        if self._windows(journal, "enable", wrapper_arguments).get("enabled") is not True:
            raise RuntimeError("替代任务未读回启用")


def _wrapper_arguments(
    root: Path, state: Path, registration_id: str, task: str, physical_task_name: str | None = None
) -> str:
    argv = [
        str(root / "scripts/run_hidden.vbs"),
        pythonw(),
        str(root / "scripts/project_task_runner.py"),
        "--state-root",
        str(state),
        "--registration-id",
        registration_id,
        "--task",
        task,
    ]
    if physical_task_name is not None:
        argv.extend(("--physical-task-name", physical_task_name))
    return subprocess.list2cmdline(argv)


def _persist_isolation_proofs(
    state: Path, journal: WindowsRecoveryJournal, originals: tuple[bytes, bytes]
) -> tuple[WindowsRecoveryProof, WindowsRecoveryProof]:
    if len(originals) != 2 or any(
        not isinstance(raw, bytes) or not raw.strip() for raw in originals
    ):
        raise RuntimeError("没有旧动作失权及旧 writer 整树退出原件")
    # 恢复任务名本身包含完整 SHA-256。再把它与摘要文件名叠加会在
    # Windows 长状态根下超过 MAX_PATH，目录名只承担分类用途即可。
    home = state / "data/project_schedule_recovery"
    proofs = []
    for kind, raw in zip(("old_action_fenced", "old_writer_drained"), originals, strict=True):
        digest = hashlib.sha256(raw).hexdigest()
        # 文件名只取摘要前 16 位：完整摘要已保存在凭据对象里，短名避免 Windows MAX_PATH 截断。
        write_task_file(home / f"{kind}-{digest[:16]}.json", raw)
        proofs.append(
            WindowsRecoveryProof(
                kind,
                "confirmed",
                WINDOWS_RECOVERY_PRODUCER,
                journal.memento,
                journal.prior_state_sha256,
                digest,
            )
        )
    return proofs[0], proofs[1]


def windows_quarantine_recovery(
    task_id: str,
    registration_id: str,
    recovery_id: str,
    *,
    authority: WindowsQuarantineAuthority | None = None,
) -> WindowsRecoveryJournal:
    """在当前登记中隔离并轮换单一包装任务，不认领或复跑业务槽。"""
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.project_schedule import submission_guard

    if _ACTIVE_UPDATE.get() is not None:
        raise RuntimeError("禁止在普通登记事务内执行隔离恢复")
    root, state = runtime_root(), log_root()
    path = state / RECEIPT_NAME
    fence_digest = None
    if authority is None:
        observed = json.loads(path.read_text(encoding="utf-8"))
        fence_digest = _installed_fence_digest(root)
        if (
            os.name != "nt"
            or fence_digest is None
            or observed.get("wrapper_fence_sha256") != fence_digest
        ):
            raise RuntimeError("当前登记缺少可信的旧动作失权围栏原件")
    lock_name = hashlib.sha256(task_id.casefold().encode()).hexdigest()
    with exclusive_file_lock(
        state / f"project_scheduler_recovery-{lock_name}.lock", blocking=False
    ):
        with submission_guard(state):
            receipt = json.loads(path.read_text(encoding="utf-8"))
            tasks = load_registered_tasks(root, state, receipt)
            old_arguments = receipt.get("wrapper_arguments", {}).get(task_id)
            if (
                receipt.get("registration_state") != "committed"
                or receipt.get("registration_id") != registration_id
                or not tasks.get(task_id, {}).get("enabled", task_id in tasks)
                or not old_arguments
            ):
                raise ValueError("恢复授权没有匹配当前登记的启用包装任务")
            ledger = SlotLedger(state / "data/project_schedule.sqlite")
            physical_name = registered_windows_names(receipt).get(task_id, task_id)
            if authority is None:
                if (
                    receipt.get("wrapper_fence_sha256") != fence_digest
                    or old_arguments
                    != _wrapper_arguments(root, state, registration_id, task_id, physical_name)
                    or fence_digest is None
                ):
                    raise RuntimeError("旧登记未绑定已核版本的物理动作围栏")
                authority = _RegisteredWindowsQuarantine(ledger, fence_digest, old_arguments)
            journal = ledger.read_windows_recovery(task_id)
            if journal is None or journal.memento.recovery_id != recovery_id:
                if journal is not None and (
                    journal.committed is None or physical_name != journal.memento.new_task_name
                ):
                    raise RuntimeError("本任务已有尚未发布的隔离恢复，请使用原恢复编号")
                journal = ledger.prepare_windows_recovery(
                    WindowsRecoveryMemento(recovery_id, task_id, registration_id, physical_name)
                )
            memento = journal.memento
            if memento.registration_id != registration_id or physical_name not in (
                memento.old_task_name,
                memento.new_task_name,
            ):
                raise RuntimeError("既有恢复身份与当前登记不符")
            if physical_name == memento.new_task_name:
                if journal.committed is None:
                    raise RuntimeError("物理映射缺少账本提交凭据")
                return journal

        new_arguments = _wrapper_arguments(
            root, state, registration_id, task_id, memento.new_task_name
        )
        expected = task_registration(receipt, task_id)
        if journal.committed is None:
            originals = authority.isolate_old_task(journal, old_arguments)
            fence, drained = _persist_isolation_proofs(state, journal, originals)
            authority.stage_replacement(journal, new_arguments)
            with submission_guard(state):
                current = json.loads(path.read_text(encoding="utf-8"))
                if task_registration(current, task_id) != expected:
                    raise RuntimeError("隔离期间当前任务登记发生变化")
                journal = ledger.commit_windows_recovery(
                    memento, old_action_fence=fence, old_writer_drain=drained
                )

        # 先启用并读回无触发器的新定义。发布前，派发和 runner 都看不到新绑定。
        authority.enable_replacement(journal, new_arguments)
        with submission_guard(state):
            current = json.loads(path.read_text(encoding="utf-8"))
            if task_registration(current, task_id) != expected:
                raise RuntimeError("发布前当前任务登记发生变化")
            current["windows_task_names"] = {
                **registered_windows_names(current),
                task_id: memento.new_task_name,
            }
            current["wrapper_arguments"][task_id] = new_arguments
            write_task_file(path, json.dumps(current, ensure_ascii=False))
        return journal


@dataclass
class RegistrationUpdate:
    snapshot: dict
    files: dict[Path, str | None]
    names: list[str]
    journal: Path
    action_success: bool = False
    success: bool = False
    backups: dict[Path, bytes | None] = field(default_factory=dict)
    policy_disabled: set[str] = field(default_factory=set)
    final_leaf_enabled: dict[str, bool] = field(default_factory=dict)
    windows_names: dict[str, str] = field(default_factory=dict)
    expected_registration_id: str | None = None
    carried_leaf_enabled: frozenset[str] = frozenset()
    leaf_fence_transaction_id: str | None = None

    @property
    def original_enabled(self) -> bool:
        """注册应采用的派发器启用意图（F2）。

        ``snapshot["enabled"]`` 是暂停前的物理态，可能被安装器/失败事务污染成 False；
        ``intent_enabled`` 由暂停阶段结合收据与上次恢复记录解析。缺键时回退物理态，
        保持旧行为（非 Windows/旧 journal 兼容）。
        """
        value = self.snapshot.get("intent_enabled", self.snapshot["enabled"])
        return value is True


def registration_task_snapshot(name: str) -> dict | None:
    """动作重建读取事务开始时的原定义，保账号、权限和原执行设置。"""
    active = _ACTIVE_UPDATE.get()
    return active.snapshot.get("business", {}).get(name) if active is not None else None


def track_registration_file(path: Path) -> None:
    """唯一写助手在真正改写前登记精确文件；不扫描或备份无关目录。"""
    active = _ACTIVE_UPDATE.get()
    if active is None:
        return
    target = path.absolute()
    if target not in active.backups:
        if target.is_symlink():
            raise ValueError("计划动作文件是符号链接，无法保证原文件形态恢复")
        active.backups[target] = target.read_bytes() if target.is_file() else None
        active.files.setdefault(target, _file_digest(target))


def _restore_registration_files(update: RegistrationUpdate) -> None:
    for path, content in update.backups.items():
        if content is None:
            path.unlink(missing_ok=True)
        else:
            temporary = path.with_name(path.name + ".restore-" + uuid.uuid4().hex + ".tmp")
            try:
                temporary.write_bytes(content)
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)


def _verified_task_names(observed: object, expected: list[str]) -> bool:
    return (
        isinstance(observed, list)
        and all(isinstance(name, str) for name in observed)
        and sorted(observed) == expected
    )


def _automatic_controller_identity(prior: Mapping[str, object]) -> dict[str, object]:
    if not prior:
        return {"hasReceipt": False}
    identity = {
        "vbs": runtime_root() / "scripts/run_hidden.vbs",
        "bat": bat_dir() / "project_scheduler.bat",
    }
    observed: dict[str, object] = {"hasReceipt": True}
    for key, expected in identity.items():
        value = prior.get(key)
        if not isinstance(value, str) or not Path(value).is_absolute() or Path(value) != expected:
            raise RegistrationIntentCancelled("原派发器动作落点与当前安装和状态根不符")
        observed[key] = value
    return observed


def _receipt_identity_verifiable(receipt: Mapping[str, object]) -> bool:
    """收据身份是否可核（**不含**清单摘要）。

    清单摘要不一致是升级后的正常态：派发器自己会以 ``RegistrationManifestMismatch``
    进入 waiting_for_registration，不会派发；因此恢复控制循环是安全的。只有连收据
    身份都核不了（不可读、非提交态、契约版本或动作落点不符）才必须保持停止（fail-closed）。
    """
    if not receipt:
        return False
    if receipt.get("registration_state") != "committed":
        return False
    registration_id = receipt.get("registration_id")
    if not isinstance(registration_id, str) or not registration_id:
        return False
    if receipt.get("execution_contract_version") != EXECUTION_CONTRACT_VERSION:
        return False
    expected = {
        "vbs": runtime_root() / "scripts/run_hidden.vbs",
        "bat": bat_dir() / "project_scheduler.bat",
    }
    for key, path in expected.items():
        value = receipt.get(key)
        if not isinstance(value, str) or not Path(value).is_absolute() or Path(value) != path:
            return False
    return True


def dispatcher_intent_evidence(
    prior_receipt: Mapping[str, object],
    previous_journal: Mapping[str, object] | None,
) -> bool:
    """暂停时派发器已 Disabled，是否仍有「应启用」的证据（F2）。

    人工暂停只走 operator_hold，不以禁用 Windows 任务表达（计划任务 SPEC §6.4）；
    因此物理 Disabled 只可能来自安装器暂停或上一轮失败事务，不能当作用户意图继承，
    否则一次失败会把 ``dispatcher_enabled=false`` 写进新收据，注册成功也继续暂停。

    证据：原收据 committed 且声明 ``dispatcher_enabled != false``；或上次未终态恢复
    已记录「控制循环保持停止 + 意图启用」。
    """
    if isinstance(prior_receipt, Mapping):
        registration_id = prior_receipt.get("registration_id")
        if (
            prior_receipt.get("registration_state") == "committed"
            and isinstance(registration_id, str)
            and registration_id
            and prior_receipt.get("dispatcher_enabled", True) is not False
        ):
            return True
    journal = previous_journal or {}
    return (
        journal.get("dispatcher_left_stopped") is True
        and journal.get("dispatcher_intent_enabled") is True
    )


class RegistrationPreflightRefused(RuntimeError):
    """暂停/改写任何任务之前的可写性预检拒绝本轮注册（未暂停、未改写任何任务）。

    A 档 fail-closed：预检判「本轮恢复/重写需要提权而当前令牌拿不到」时整轮放弃，
    旧派发器保持原状运行，绝不进入 partial_failed_stopped。
    """


def _restore_mismatch_detail(readback: Mapping[str, object], limit: int = 6) -> str:
    """把恢复读回的差异清单压成一行可读诊断（无明细时给明确缺省，不伪造字段名）。"""
    raw = readback.get("mismatches")
    if not isinstance(raw, list):
        return "读回未给出可核差异明细"
    items = [item for item in raw if isinstance(item, str) and item.strip()][:limit]
    if not items:
        return "读回未给出可核差异明细"
    return "；".join(items)


#: 注册失败诊断（只作排障证据，不参与 ``--if-needed`` 冷却判定）。
REGISTRATION_FAILURE_LOG = Path("data") / "project_scheduler_registration_failures.jsonl"
_FAILURE_LOG_MAX_BYTES = 256 * 1024


def record_registration_failure(
    state: Path,
    *,
    stage: str,
    detail: str,
    phase: str | None = None,
) -> None:
    """追加一条注册失败诊断：失败阶段 + 阶段错误 + journal 相位。

    与 ``plan_tasks_registration_attempt.json`` 分工：attempt 是 ``--if-needed`` 的冷却
    凭据，本文件是**排障证据**——事务/注册器/体检失败都落这里，供现场与页面读取。
    只追加、绝不抛：诊断写入失败不得反噬注册主流程。

    背景（2026-12-10）：升级后首启注册失败只留下 journal 的 ``restore_error``，
    ``commit_error`` 是局部变量随进程消失，现场只能看到「原收据身份不可核」。
    """
    record = {
        "at": datetime.now().astimezone().isoformat(),
        "pid": os.getpid(),
        "stage": stage[:40],
        "phase": phase,
        "detail": detail[:2000],
    }
    try:
        path = state / REGISTRATION_FAILURE_LOG
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.is_file() and path.stat().st_size > _FAILURE_LOG_MAX_BYTES:
            # 有界轮转：保留最近 200 条，避免无界增长。
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()[-200:]
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    except (OSError, ValueError):
        _LOG.warning("注册失败诊断留痕写入失败", exc_info=True)


def restore_preflight() -> None:
    """暂停/改写任何任务之前的可写性预检（2026-12-01，B1）。

    2026-11-30 1.0.72 首启现场：非提权 launcher 触发 --if-needed 注册，暂停旧派发器
    后恢复时 ``RegisterTask`` 报 E_ACCESSDENIED（旧派发器由提权登记创建、带开机触发），
    事务停 partial_failed_stopped、派发器被留在 Disabled，所有计划任务停摆。

    微软文档：注册带开机触发（BootTrigger）的任务需要 Administrators 令牌。因此
    「现有派发器带开机触发 + 当前令牌非提权」即可判定：本轮的恢复/重写必被 OS 拒绝。
    预检只读（不写盘、不动任务），判定不可写即抛 :class:`RegistrationPreflightRefused`，
    由调用方整轮放弃本轮自动注册；旧派发器保持原状运行。
    """
    if os.name != "nt":
        return
    try:
        observed = _powershell_json(
            _PREFLIGHT_RESTORE, {"task": TASK_NAME, "names": []}, timeout=60
        )
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
        raise RegistrationPreflightRefused(
            "可写性预检失败：当前进程无法核验计划任务身份，本轮不暂停也不改写任何任务。"
            f"原因: {exc}。可操作指引：以管理员令牌重跑注册，或先跑 --verify-registered 取证"
        ) from exc
    if not isinstance(observed, Mapping) or observed.get("elevated") is None:
        raise RegistrationPreflightRefused(
            "可写性预检返回格式非法，本轮不暂停也不改写任何任务；"
            "请以管理员令牌重跑注册，或先跑 --verify-registered 取证"
        )
    elevated = observed.get("elevated") is True
    exists = observed.get("dispatcher_exists") is True
    boot_trigger = observed.get("dispatcher_boot_trigger") is True
    if exists and boot_trigger and not elevated:
        raise RegistrationPreflightRefused(
            "旧派发器任务带开机触发（由提权登记创建），当前进程非提权：恢复/改写该任务会被"
            " Windows 拒绝（E_ACCESSDENIED）。本轮自动注册整体放弃，未暂停、未改写任何任务，"
            "旧派发器保持原状运行。可操作指引：① 以管理员令牌重跑 register_customer_tasks.py "
            "（--if-needed 或 --recover-registration）；② 非提权场景请先核 --verify-registered "
            "确认现网任务形态，不要重复触发自动注册"
        )


@contextmanager
def registration_update(
    *,
    unregister_tasks: Iterable[str] | None = None,
    automatic_admission: Callable[[], None] | None = None,
):
    """恢复本事务精确写入与确曾停止的派发循环；业务叶子终态不重放。"""
    with _UPDATE_MUTEX:
        active = _ACTIVE_UPDATE.get()
        if active is not None:
            yield active
            return
        state = log_root()
        state.mkdir(parents=True, exist_ok=True)
        if unregister_tasks is None and not invocation_is_unregister():
            # SCH-07：停派发器、围栏叶子之前先核业务窗口；注销/卸载（含经 run_with_refresh
            # 的 --unregister / --uninstall 入口）属显式停机，不受此限。
            require_outside_business_window(
                state, action="计划任务注册事务", allow_override=automatic_admission is None
            )
        from my_trader_pkg.common.project_schedule import SlotLedger, claim_registration_lock

        try:
            lock, descriptor = claim_registration_lock(state)
        except SubmissionUnavailable as exc:
            if automatic_admission is not None:
                raise RegistrationBusy(str(exc)) from exc
            raise
        token = None
        update = None
        journal = state / "project_scheduler_update.json"
        try:
            manifest_tasks = load_task_manifest()["tasks"]
            receipt_path = state / RECEIPT_NAME
            prior = {}
            prior_unreadable = False
            if receipt_path.is_file():
                try:
                    prior = json.loads(receipt_path.read_text(encoding="utf-8"))
                    if not isinstance(prior, dict):
                        raise ValueError("原登记收据必须是对象")
                except (OSError, ValueError):
                    prior = {}
                    prior_unreadable = True
            unregistration = unregister_tasks is not None
            if unregister_tasks is None:
                names = sorted(manifest_tasks)
            else:
                adopted = prior.get("tasks", [])
                if (
                    prior_unreadable
                    or not isinstance(adopted, list)
                    or any(not isinstance(name, str) or not name for name in adopted)
                ):
                    raise RuntimeError("原登记任务身份不可核，拒绝注销")
                names = sorted((set(unregister_tasks) | set(adopted)) - {TASK_NAME})
            unregister_targets = sorted([*names, TASK_NAME]) if unregistration else []
            disabled = [
                name for name, spec in manifest_tasks.items() if not spec.get("enabled", True)
            ]
            receipt_path = state / RECEIPT_NAME
            try:
                prior = (
                    json.loads(receipt_path.read_text(encoding="utf-8"))
                    if receipt_path.is_file()
                    else {}
                )
                if not isinstance(prior, dict):
                    raise ValueError("旧收据必须是对象")
            except (OSError, ValueError, TypeError):
                prior = {}
            database = state / "data/project_schedule.sqlite"
            if automatic_admission is not None and prior.get("tasks") and not database.is_file():
                raise RegistrationIntentCancelled("原登记含任务但槽位账本不可核")
            active_claims = SlotLedger.active_claims_read_only(
                database,
                prior.get("wrapper_arguments", {}),
                registration=True,
                guard_missing_wrappers=automatic_admission is not None,
            )
            if active_claims:
                detail = "旧包装调用或 Windows 请求尚未终态，未暂停原派发器: " + str(active_claims)
                if automatic_admission is not None:
                    raise RegistrationBusy(detail)
                raise RuntimeError(detail)
            if automatic_admission is not None:
                automatic_admission()
            windows_names = registered_windows_names(prior).copy()
            if database.is_file():
                ledger = SlotLedger(database)
                for task in names:
                    recovery = ledger.read_windows_recovery(task)
                    if recovery is None:
                        if task in windows_names:
                            raise RuntimeError(f"{task} 缺少物理任务恢复凭据")
                        continue
                    physical = recovery.memento.new_task_name
                    if recovery.committed is None or (
                        task in prior.get("tasks", ()) and windows_names.get(task) != physical
                    ):
                        raise RuntimeError(f"{task} 隔离恢复未完成发布，请先续办原恢复")
                    windows_names[task] = physical
            automatic_controller = None
            if automatic_admission is not None:
                require_outside_business_window(
                    state, action="计划任务注册事务", allow_override=False
                )
                automatic_controller = _automatic_controller_identity(prior)
            if unregister_tasks is None and not invocation_is_unregister():
                # 2026-11-30 现场（B1）：非提权首启自动注册在暂停之后才恢复旧派发器，
                # RegisterTask 报 E_ACCESSDENIED，事务停 partial_failed_stopped 且派发器
                # 留在 Disabled。可写性预检必须早于 _PAUSE（早于任何任务被禁用/改写），
                # 不可写就整轮放弃，旧派发器保持原状运行。
                # 2026-12-01 现场（D2）：手动 ``register_customer_tasks.py --if-needed``
                # 不走 automatic_admission，原先整段预检被漏掉；手动非提权跑仍把 Running
                # 的派发器停成 Disabled。预检按事务语义统一前置到**全部注册入口**
                # （手动 --if-needed / 自动注册 / register / refresh_registered_tasks）；
                # 注销（卸载）不在此列，它按设计就要停派发器、删任务。
                restore_preflight()
            previous_fence = read_leaf_fence(journal)
            previous_journal: dict[str, object] = {}
            try:
                loaded_journal = json.loads(journal.read_text(encoding="utf-8"))
                if isinstance(loaded_journal, dict):
                    previous_journal = loaded_journal
            except (OSError, ValueError):
                previous_journal = {}
            intent_evidence = dispatcher_intent_evidence(prior, previous_journal)
            original_receipt_digest = _file_digest(receipt_path)
            validate_leaf_fence_receipt(previous_fence, original_receipt_digest)
            origin_failure = original_fence_failure(journal) if previous_fence else None
            starting = {
                "phase": "pausing",
                "owner_pid": os.getpid(),
                "leaf_fence": previous_fence,
                "origin_failure": origin_failure,
            }
            if automatic_controller is None:
                atomic_write_json(journal, starting, durable=True)
            snapshot = _powershell_json(
                _PAUSE,
                {
                    "task": TASK_NAME,
                    "names": names,
                    "journal": str(journal),
                    "windowsNames": windows_names,
                    "automaticController": automatic_controller,
                    "previousLeafFence": previous_fence,
                    "originFailure": origin_failure,
                    "intentEvidence": intent_evidence,
                },
            )
            if error := snapshot.get("identity_error"):
                raise RegistrationIntentCancelled(str(error))
            # F2：旧实现把「暂停前的物理 Disabled」直接当意图继承（P-20261205 ②：
            # 收据写 dispatcher_enabled=false，注册成功仍暂停）。这里显式落意图，
            # 只在本轮无证据时才保持停用（fail-closed，不凭猜测启用）。
            snapshot["intent_enabled"] = snapshot.get("intent_enabled") is True
            if snapshot.get("enabled") is not True and snapshot["intent_enabled"]:
                _LOG.warning(
                    "注册暂停时派发器已处于 Disabled，但收据/上次恢复记录表明意图为启用；"
                    "本轮按启用登记（安装器或失败事务留下的 Disabled 不继承）"
                )
            try:
                leaf_fence = plan_leaf_fence(
                    previous_fence,
                    snapshot.get("business", {}),
                    windows_names,
                    receipt_sha256=original_receipt_digest,
                )
            except ValueError as exc:
                atomic_write_json(
                    journal,
                    {
                        **snapshot,
                        **starting,
                        "phase": "partial_failed_stopped",
                        "restore_error": str(exc),
                    },
                    durable=True,
                )
                raise
            atomic_write_json(
                journal, {**snapshot, **starting, "leaf_fence": leaf_fence}, durable=True
            )
            paths = {state / RECEIPT_NAME, bat_dir() / "project_scheduler.bat"}
            paths.update(
                Path(path) for path in snapshot.get("files", []) if Path(path).is_absolute()
            )
            if receipt_path.is_file():
                try:
                    snapshot["registration_id"] = prior.get("registration_id")
                    from my_trader_pkg.common.project_schedule import EXECUTION_CONTRACT_VERSION

                    snapshot["unverifiable_receipt"] = prior_unreadable or bool(
                        snapshot["exists"]
                        and (
                            not prior.get("registration_id")
                            or prior.get("execution_contract_version") != EXECUTION_CONTRACT_VERSION
                            or prior.get("registration_state") != "committed"
                            or prior.get("manifest_sha256")
                            != hashlib.sha256(
                                (runtime_root() / "configs/scheduled_tasks.toml").read_bytes()
                            ).hexdigest()
                        )
                    )
                    for action in prior.get("actions", {}).values():
                        paths.update(
                            Path(value)
                            for value in re.findall(
                                r'"([^"\n]+\.(?:bat|cmd|vbs|py))"',
                                action.get("arguments", ""),
                                re.IGNORECASE,
                            )
                            if Path(value).is_absolute()
                        )
                except (OSError, ValueError, TypeError, AttributeError):
                    snapshot["unverifiable_receipt"] = True
            elif snapshot["exists"]:
                snapshot["unverifiable_receipt"] = True
            update = RegistrationUpdate(
                snapshot,
                {path: _file_digest(path) for path in paths},
                names,
                journal,
                windows_names=windows_names,
                carried_leaf_enabled=frozenset(leaf_fence["carried"]),
                leaf_fence_transaction_id=leaf_fence["transaction_id"],
            )
            fenced_only = True
            token = _ACTIVE_UPDATE.set(update)
            fence_payload = {
                "task": TASK_NAME,
                "names": names,
                "snapshot": snapshot,
                "disabled": disabled,
                "windowsNames": windows_names,
                "verifyQuietReadback": unregistration,
                "fenceJournal": str(journal),
                "fenceTransaction": leaf_fence["transaction_id"],
            }
            fence = _powershell_json(_FENCE_LEAVES, fence_payload)
            if fence.get("quiet") is not True:
                raise RuntimeError("原业务叶子静默未获确认，未开始改写业务文件")
            from my_trader_pkg.common.project_schedule import SlotLedger

            database = state / "data/project_schedule.sqlite"
            # 与注册围栏共用 prior_day_unknown_released 解除判据：同一旧日已证死
            # unknown 不应在改写业务文件前重新阻断，否则围栏互锁、唯一能结清它的
            # 派发器无法启动。
            active_claims = SlotLedger.active_claims_read_only(
                database,
                names
                if unregistration and database.is_file()
                else prior.get("wrapper_arguments", {}),
                registration=True,
            )
            if active_claims:
                raise RuntimeError("旧包装调用尚未终态，未开始改写业务文件: " + str(active_claims))
            if unregistration and (
                not _verified_task_names(fence.get("quiet_tasks"), names)
                or (
                    snapshot.get("exists") is not False
                    and snapshot.get("stop_status") not in {"confirmed_exit", "not_running_at_stop"}
                )
            ):
                raise RuntimeError("原派发器或业务目标静默证据未完整确认，拒绝注销")
            from register_common import write_task_file

            controller = (bat_dir() / "project_scheduler.bat").absolute()
            track_registration_file(controller)
            controller_snapshot = update.backups[controller]
            controller_digest = (
                None
                if controller_snapshot is None
                else hashlib.sha256(controller_snapshot).hexdigest()
            )
            if update.files[controller] != controller_digest:
                raise RuntimeError("业务围栏期间原控制器文件已变化，拒绝接管")
            preparing = {**prior, "registration_state": "preparing"}
            if windows_names:
                preparing["pending_windows_task_names"] = windows_names
            preparing_text = json.dumps(preparing, ensure_ascii=False)
            if _file_digest(receipt_path) != original_receipt_digest:
                raise RuntimeError("业务围栏期间原登记收据已变化，拒绝覆盖")
            record_leaf_fence_receipt(
                journal, leaf_fence["transaction_id"], "outer_preparing", preparing_text
            )
            write_task_file(receipt_path, preparing_text)
            fenced_only = False
            yield update
        finally:
            try:
                if update is not None:
                    restored = False
                    restore_error = None
                    commit_error = None
                    dispatcher_left_stopped = False
                    absence_evidence = {}
                    progress = read_leaf_fence(journal)
                    if (
                        progress is None
                        or progress["transaction_id"] != leaf_fence["transaction_id"]
                    ):
                        raise RuntimeError("业务围栏回执缺失或事务身份失配")
                    if update.success:
                        try:
                            if unregistration:
                                try:
                                    receipt_path.lstat()
                                except FileNotFoundError:
                                    _LOG.debug("注销后登记收据不存在，符合缺席终态")
                                else:
                                    raise RuntimeError("注销后仍存在登记收据")
                                readback = _powershell_json(
                                    _VERIFY_UNREGISTERED, {"targets": unregister_targets}
                                )
                                if not _verified_task_names(
                                    readback.get("absent_tasks"), unregister_targets
                                ):
                                    raise RuntimeError("注销后目标集未全部读回缺席")
                                absence_evidence = {
                                    "operation": "unregister",
                                    "result_registration_id": None,
                                    "absent_tasks": readback["absent_tasks"],
                                    "fenced_quiet_tasks": unregister_targets,
                                }
                            else:
                                fence_payload["disabled"] = sorted(
                                    set(disabled) | update.policy_disabled
                                )
                                if not receipt_path.is_file():
                                    raise RuntimeError("registration receipt missing before commit")
                                receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
                                if (
                                    update.expected_registration_id is None
                                    or receipt.get("registration_id")
                                    != update.expected_registration_id
                                    or receipt.get("registration_state") != "preparing"
                                ):
                                    raise RuntimeError("登记收据未绑定本次准备事务")
                                receipt["registration_state"] = "committed"
                                committed_text = json.dumps(receipt, ensure_ascii=False)
                                record_leaf_fence_receipt(
                                    journal,
                                    leaf_fence["transaction_id"],
                                    "committed",
                                    committed_text,
                                )
                                write_task_file(receipt_path, committed_text)
                                final_leaf_enabled = {
                                    **dict.fromkeys(update.carried_leaf_enabled, True),
                                    **update.final_leaf_enabled,
                                }
                                fence_payload["finalEnabled"] = final_leaf_enabled
                                released = _powershell_json(_RELEASE_LEAVES, fence_payload)
                                if released.get("released") is not True:
                                    raise RuntimeError("业务叶子最终启用策略未获确认")
                                # SCH-01：收尾以 OS 读回的物理启用态为准，不凭写入调用返回。
                                mismatched = release_readback_mismatches(
                                    final_leaf_enabled,
                                    fence_payload["disabled"],
                                    released.get("readback"),
                                )
                                if mismatched:
                                    raise RuntimeError(
                                        "业务叶子物理启用态读回与终态意图不符: "
                                        + ", ".join(mismatched)
                                    )
                        except Exception as exc:
                            update.success = False
                            restore_error = str(exc)
                            commit_error = str(exc)
                    if not update.success:
                        try:
                            if not fenced_only:
                                _restore_registration_files(update)
                            if not all(
                                _file_digest(path) == digest
                                for path, digest in update.files.items()
                            ):
                                raise ValueError("原引用中有非本次登记写入的变化，无法核完整恢复")
                            # F1：清单摘要漂移（升级后正常态）不算身份不可核 —— 身份可核时
                            # 恢复控制循环是安全的（派发器会自行进入 waiting_for_registration）；
                            # 身份不可核才保持停止并走「已确认停止」终态（见 _RESTORE_INTACT）。
                            try:
                                prior_receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
                            except (OSError, ValueError):
                                prior_receipt = {}
                            allow_controller_restore = (
                                _receipt_identity_verifiable(prior_receipt)
                                and not progress.get("attempting")
                                and not progress["carried"]
                            )
                            readback = _powershell_json(
                                _RESTORE_INTACT,
                                {
                                    "task": TASK_NAME,
                                    "names": update.names,
                                    "windowsNames": update.windows_names,
                                    "snapshot": update.snapshot,
                                    "fenceOnly": fenced_only,
                                    "fenceAffected": progress["affected"],
                                    "allowControllerRestore": allow_controller_restore,
                                },
                            )
                            restored = readback.get("intact") is True
                            dispatcher_left_stopped = (
                                restored and readback.get("controller_left_stopped") is True
                            )
                            if not restored and restore_error is None:
                                # 结构化读回给出差异项：partial_failed_stopped 的日志要能直接看到
                                # 差在哪个字段，而不是只剩一句「未获完整读回」（2026-11-30 B4）。
                                restore_error = (
                                    "原派发器状态恢复未获完整读回（"
                                    + (_restore_mismatch_detail(readback))
                                    + "）"
                                )
                            if dispatcher_left_stopped:
                                # 收据身份不可核时按 fail-closed 不恢复控制循环；但「已确认停止」
                                # 是已知终态，必须让 journal 可终态化，否则后续注册被恢复入口永久拒绝。
                                # 现场原因留在 restore_error 之外的字段，便于诊断与下一轮恢复意图解析。
                                restore_error = None
                        except Exception as exc:
                            restore_error = str(exc)
                    phase = (
                        "unregistered"
                        if update.success and unregistration
                        else "committed"
                        if update.success
                        else "restored"
                        if restored
                        else "partial_failed_stopped"
                    )
                    failure_stage = (
                        None
                        if update.success
                        else "commit"
                        if commit_error is not None
                        else "restore"
                        if restore_error is not None
                        else "action"
                    )
                    atomic_write_json(
                        journal,
                        {
                            "phase": phase,
                            "owner_pid": os.getpid(),
                            "original_enabled": update.original_enabled,
                            "original_running": update.snapshot["running"],
                            "stopped_tasks": update.snapshot.get("stopped", []),
                            "original_registration_id": update.snapshot.get("registration_id"),
                            "restore_error": restore_error,
                            # F3：失败原因必须可读 —— commit_error 不再是只进控制台的局部变量。
                            "commit_error": commit_error,
                            "failure_stage": failure_stage,
                            "action_success": update.action_success,
                            # F2：失败事务把控制循环留在停止态时，记录「意图」供下一轮注册
                            # 解析（不能把本次失败造成的 Disabled 当成用户意图继承）。
                            "dispatcher_left_stopped": dispatcher_left_stopped,
                            "dispatcher_intent_enabled": update.original_enabled,
                            "leaf_fence": read_leaf_fence(journal) or progress,
                            "origin_failure": origin_failure,
                            "pause_snapshot": {
                                key: value
                                for key, value in update.snapshot.items()
                                if key not in {"leaf_fence", "origin_failure"}
                            },
                            **absence_evidence,
                        },
                        durable=True,
                    )
                    if not update.success:
                        record_registration_failure(
                            state,
                            stage=str(failure_stage or "unknown"),
                            detail="; ".join(text for text in (commit_error, restore_error) if text)
                            or "事务未成功且未留下错误文本",
                            phase=phase,
                        )
                    if not update.success and not restored:
                        print(
                            "[项目调度注册] 部分失败且原状态无法完整核实；保持停止，未声称回滚",
                            file=sys.stderr,
                        )
                    if commit_error is not None:
                        raise RuntimeError(
                            "注册最终提交失败；恢复状态=" + phase + ": " + commit_error
                        )
            finally:
                if token is not None:
                    _ACTIVE_UPDATE.reset(token)
                lock.release(descriptor)


def recover_partial_registration(state: Path | None = None) -> dict[str, object]:
    """恢复上次未落终态的注册事务（partial_failed_stopped / pausing）。

    2026-11-29 现场：启用态派发器的任务 XML 省略 <Settings><Enabled>，
    恢复脚本原先把“缺省启用”误判为“启用状态不可核”并抛错，事务停在
    partial_failed_stopped；残锁的属主判活又要求 journal 已是终态，
    形成“越失败越不能恢复”的死锁，升级后的首启自动注册永远起不来。

    本入口只做两件事，且都 fail-closed：
    1. 确证登记锁属主已退出、暂停快照可核后，按快照恢复旧派发器；
    2. 恢复读回完整（intact=true）才把 journal 写成终态 restored。

    2026-11-30 现场（B2）：失败后锁文件随事务被清理，只剩 journal 的 owner_pid；
    原实现一见锁缺失就永久拒绝。现在锁缺失时先核 journal 写者确已退出（proc_util
    判活），再经官方占坑入口受控重建锁身份并全程持锁恢复；仍无法确证时继续
    fail-closed，但错误文案给出可操作指引。

    返回 recovered 布尔与相位；未命中/已终态返回 recovered=False，
    属主仍存活或恢复不完整则抛错且不改 journal。
    """
    state = state or log_root()
    journal = state / "project_scheduler_update.json"
    try:
        parsed = json.loads(journal.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {"recovered": False, "phase": None, "reason": "journal_absent"}
    except (OSError, ValueError):
        raise RuntimeError("注册事务日志不可读，拒绝自动恢复") from None
    if not isinstance(parsed, dict):
        raise RuntimeError("注册事务日志不是对象，拒绝自动恢复")
    phase = parsed.get("phase")
    if phase not in {"partial_failed_stopped", "pausing"}:
        return {"recovered": False, "phase": phase, "reason": "terminal_or_unknown"}
    snapshot = parsed.get("pause_snapshot")
    if not isinstance(snapshot, dict) or snapshot.get("exists") is None:
        raise RuntimeError("注册事务缺少可核暂停快照，拒绝自动恢复")
    business = snapshot.get("business")
    if not isinstance(business, dict):
        raise RuntimeError("暂停快照缺少业务任务身份，拒绝自动恢复")

    from my_trader_pkg.common import proc_util
    from my_trader_pkg.common.project_schedule_control import registration_owner

    lock_path = state / "project_scheduler_registration.lock"
    rebuilt_lock: tuple[Any, Any] | None = None
    if lock_path.exists():
        owner = registration_owner(state)
        if owner is None:
            raise RegistrationBusy(
                "登记锁身份不可核（非进程身份形态），拒绝自动恢复。"
                f"可操作指引：确认无注册进程在跑后，把 {lock_path} 与 {journal} 移走留证，"
                "再以管理员令牌重跑 register_customer_tasks.py --if-needed"
            )
        life = proc_util.pid_liveness(owner[0])
        if life is not proc_util.ProcessLiveness.EXITED:
            raise RegistrationBusy(
                f"原登记进程 pid={owner[0]} 仍存活或判活不可证（{life.value}），拒绝并发恢复。"
                "可操作指引：等该进程退出后重跑 --recover-registration；确认已是僵死态时先人工结束它"
            )
    else:
        # 2026-11-30 现场（B2）：失败后 project_scheduler_registration.lock 随事务被清理，
        # 只剩 journal 里的 owner_pid。原实现一见锁缺失就永久拒绝，即使写者早已退出 ——
        # 「越失败越不能恢复」。这里先核 journal 记录的写者确已退出，再经官方占坑入口
        # **受控重建**锁身份并在恢复全程持锁；仍无法确证并发写者时继续 fail-closed。
        recorded_pid = parsed.get("owner_pid")
        if isinstance(recorded_pid, bool) or not isinstance(recorded_pid, int) or recorded_pid <= 0:
            raise RegistrationBusy(
                "登记事务缺少锁身份且日志无可用 owner_pid，无法确证无并发写者，拒绝自动恢复。"
                f"可操作指引：确认无注册进程在跑后，把 {journal} 移走留证，再以管理员令牌重跑 "
                "register_customer_tasks.py --if-needed（重新登记会清掉未终态事务）"
            )
        life = proc_util.pid_liveness(recorded_pid)
        if life is not proc_util.ProcessLiveness.EXITED:
            raise RegistrationBusy(
                f"日志登记的写者 pid={recorded_pid} 仍存活或判活不可证（{life.value}），"
                "拒绝并发恢复。可操作指引：等该进程退出后重跑 --recover-registration"
            )
        try:
            from my_trader_pkg.common.project_schedule import claim_registration_lock

            rebuilt_lock = claim_registration_lock(state)
        except (OSError, SubmissionUnavailable) as exc:
            raise RegistrationBusy(
                f"恢复前重建登记锁失败（{exc}）；未确证可独占写者，拒绝恢复。"
                "可操作指引：稍后重跑 --recover-registration"
            ) from exc

    try:
        result = _restore_partial_registration_locked(
            state, journal, parsed, phase, snapshot, business
        )
    finally:
        if rebuilt_lock is not None:
            rebuilt_lock[0].release(rebuilt_lock[1])
    if rebuilt_lock is None:
        # 旧路径：锁文件仍在（属主已退出），恢复终态落定后按官方入口清理残锁。
        try:
            from my_trader_pkg.common.project_schedule import claim_registration_lock

            lock, descriptor = claim_registration_lock(state)
            lock.release(descriptor)
        except (OSError, SubmissionUnavailable):
            _LOG.warning("恢复后清理残锁失败，下一次注册会重试", exc_info=True)
    return result


def _restore_partial_registration_locked(
    state: Path,
    journal: Path,
    parsed: dict[str, object],
    phase: object,
    snapshot: dict[str, object],
    business: dict[str, object],
) -> dict[str, object]:
    receipt: dict[str, object] = {}
    try:
        raw_receipt = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
        if isinstance(raw_receipt, dict):
            receipt = raw_receipt
    except (OSError, ValueError):
        receipt = {}
    windows_names = receipt.get("windows_task_names")
    if not isinstance(windows_names, dict):
        windows_names = {}
    names = sorted(str(name) for name in business)
    # F1：仅清单摘要漂移（身份可核）时允许恢复控制循环 —— 派发器会自行进入
    # waiting_for_registration，不会派发；身份不可核时保持停止，由 _RESTORE_INTACT
    # 校验「确实已停止」并回 controller_left_stopped（已知终态，可写 restored）。
    allow_controller_restore = (not bool(snapshot.get("unverifiable_receipt", False))) or bool(
        _receipt_identity_verifiable(receipt)
    )
    result = _powershell_json(
        _RESTORE_INTACT,
        {
            "task": TASK_NAME,
            "names": names,
            "snapshot": snapshot,
            "windowsNames": windows_names,
            "fenceOnly": False,
            "fenceAffected": {},
            "allowControllerRestore": allow_controller_restore,
        },
    )
    if result.get("intact") is not True:
        raise RuntimeError(
            "原派发器状态恢复未获完整读回（"
            + _restore_mismatch_detail(result)
            + "）；保持停止，未写终态。可操作指引：① 以管理员令牌重跑 "
            "register_customer_tasks.py --recover-registration；② 差异项指向业务任务时先用 "
            "--verify-registered 核对物理任务；③ 修复后本入口会自动写成 restored 并清理残锁"
        )

    controller_left_stopped = result.get("controller_left_stopped") is True
    restored = {
        **parsed,
        "phase": "restored",
        "owner_pid": os.getpid(),
        "recovered_at": datetime.now().astimezone().isoformat(),
        "recovery": {"source": "recover_partial_registration", "previous_phase": phase},
    }
    if controller_left_stopped:
        # F2：意图取自暂停快照（失败事务的 Disabled 不是用户意图），供下一轮注册解析。
        # 与 RegistrationUpdate.original_enabled 同口径：优先 intent_enabled
        # （新快照），旧快照缺该字段时回退物理 enabled。
        restored["dispatcher_left_stopped"] = True
        restored["dispatcher_intent_enabled"] = (
            snapshot.get("intent_enabled", snapshot.get("enabled")) is True
        )
    atomic_write_json(journal, restored, durable=True)
    return {"recovered": True, "phase": "restored", "previous_phase": phase, "tasks": len(names)}


def _warn_dispatcher_boot_trigger_downgrade(prior: Mapping[str, object], state: Path) -> None:
    """非提权重注册会丢掉既有开机触发；显式告警，禁止静默降级。"""
    if prior.get("dispatcher_boot_trigger") is not True:
        return
    try:
        receipt = json.loads((state / RECEIPT_NAME).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return
    if receipt.get("dispatcher_boot_trigger") is not False:
        return
    print(
        "[项目调度注册] 警告: 本次注册未取得管理员令牌，派发器开机触发(8)已移除；"
        "如需保留请以提权令牌重新登记",
        file=sys.stderr,
    )


# 参数经 JSON stdin 传输，禁止把路径拼进 PowerShell 源码。
_REGISTER = (
    _STOP_CONTROL
    + WRITE_REGISTRATION_JOURNAL
    + r"""
$ErrorActionPreference = 'Stop'
$p = [Console]::In.ReadToEnd() | ConvertFrom-Json
$s = New-Object -ComObject Schedule.Service
$s.Connect()
$folder = $s.GetFolder('\')
function Write-AtomicFile([string]$path, [byte[]]$bytes) {
  $temporary = $path + '.' + [Guid]::NewGuid().ToString('N') + '.tmp'
  try {
    [IO.File]::WriteAllBytes($temporary, $bytes)
    if ([IO.File]::Exists($path)) { [IO.File]::Replace($temporary, $path, [System.Management.Automation.Language.NullString]::Value) }
    else { [IO.File]::Move($temporary, $path) }
  } finally { [IO.File]::Delete($temporary) }
}
$original = @{}
$budget = [Diagnostics.Stopwatch]::StartNew()
function Assert-RegistrationBudget {
  if ($budget.Elapsed.TotalSeconds -gt 90) { throw '项目调度注册超出总预算' }
}
# 微软 BootTrigger 文档：只有 Administrators 组成员才能创建带开机触发的任务。
# 非提权令牌下 IsInRole 为假，此时只注册登录触发，避免开机触发把整笔注册事务拒掉；
# 实际是否带开机触发写入收据 dispatcher_boot_trigger，供 verify 精确核对。
function Test-BootTriggerAllowed {
  $identity = [System.Security.Principal.WindowsIdentity]::GetCurrent()
  return ([System.Security.Principal.WindowsPrincipal]::new($identity)).IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator)
}
$existing = $null
try { $existing = $folder.GetTask($p.task) } catch {
  if (-not (Test-TaskMissing $_.Exception)) { throw }
}
$oldScheduler = $null
if ($null -ne $existing) {
  $oldScheduler = @{ Xml = $existing.Xml; User = $existing.Definition.Principal.UserId; Logon = $existing.Definition.Principal.LogonType; Running = ($existing.State -in @(2, 4)); Enabled = $existing.Enabled }
}
$desiredEnabled = if ($null -ne $p.activate) { [bool]$p.activate } elseif ($null -ne $oldScheduler) { $oldScheduler.Enabled } else { $true }
$oldFiles = @{}
foreach ($path in @($p.bat, $p.receipt)) {
  $oldFiles[$path] = @{ Exists = [IO.File]::Exists($path); Bytes = $null }
  if ($oldFiles[$path].Exists) { $oldFiles[$path].Bytes = [IO.File]::ReadAllBytes($path) }
}
$changedScheduler = $false
$controllerRegistered = $false
$stoppedScheduler = $false
$priorReceipt = $null
try { $priorReceipt = [IO.File]::ReadAllText($p.receipt) | ConvertFrom-Json } catch { }
$guardedActions = @{}
$businessRunLevels = @{}
try {
  if ($null -ne $existing) {
    $existing.Enabled = $false
    $stopEvidence = Stop-ControlTask $existing
    $stoppedScheduler = $stopEvidence.stopped
  }
  foreach ($name in $p.names) {
    Assert-RegistrationBudget
    $physical = Get-PhysicalName $name
    $task = $folder.GetTask($physical)
    $definition = $task.Definition
    if ($p.guarded -contains $name -and $task.State -in @(2,4)) { throw "受截止约束的原动作仍在运行，拒绝重复接管: $name" }
    $original[$name] = @{ Xml = $task.Xml; User = $definition.Principal.UserId; Logon = $definition.Principal.LogonType }
    if ($p.guarded -contains $name) {
      if ($definition.Actions.Count -ne 1 -or $definition.Actions.Item(1).Type -ne 0) { throw "动作无法安全封装: $name" }
      $oldAction = $definition.Actions.Item(1)
      if ($null -ne $priorReceipt -and $priorReceipt.wrapper_arguments.$name -eq $oldAction.Arguments -and $null -ne $priorReceipt.actions.$name) {
        $guardedActions[$name] = $priorReceipt.actions.$name
      } else {
        if ($oldAction.Arguments -like '*project_task_runner.py*') { throw "缺少原动作收据，拒绝嵌套包装: $name" }
        $guardedActions[$name] = @{ path = $oldAction.Path; arguments = $oldAction.Arguments; working_directory = $oldAction.WorkingDirectory; execution_time_limit_s = [Xml.XmlConvert]::ToTimeSpan($definition.Settings.ExecutionTimeLimit).TotalSeconds }
      }
      $definition.Actions.Clear()
      $wrapped = $definition.Actions.Create(0)
      $wrapped.Path = 'wscript.exe'
      $wrapped.Arguments = $p.wrapperArguments.$name
      $wrapped.WorkingDirectory = $guardedActions[$name].working_directory
    } elseif ($definition.Actions.Count -eq 1 -and $null -ne $priorReceipt -and $priorReceipt.wrapper_arguments.$name -eq $definition.Actions.Item(1).Arguments -and $null -ne $priorReceipt.actions.$name) {
      # 同一任务取消截止包装时恢复原动作，禁止把旧 runner 嵌套成新原动作。
      $priorAction = $priorReceipt.actions.$name
      $definition.Actions.Clear()
      $restored = $definition.Actions.Create(0)
      $restored.Path = $priorAction.path
      $restored.Arguments = $priorAction.arguments
      $restored.WorkingDirectory = $priorAction.working_directory
    }
    $definition.Triggers.Clear()
    if ($null -ne $p.originalEnabled -and $p.originalEnabled.PSObject.Properties.Name -contains $name) { $definition.Settings.Enabled = [bool]$p.originalEnabled.$name }
    if ($p.disabled -contains $name) { $definition.Settings.Enabled = $false }
    if ($null -ne $p.finalEnabled -and $p.finalEnabled.PSObject.Properties.Name -contains $name) { $definition.Settings.Enabled = [bool]$p.finalEnabled.$name }
    $definition.Settings.Enabled = $false
    # 审计 H-2：注册/安装以提权令牌写入 state 工件，业务任务沿用默认 LeastPrivilege 时
    # 受限令牌读取收据会 AccessDenied（runner 失败、pythonw 吞 traceback、LastResult=1）。
    # 业务叶子与派发器统一使用最高可用令牌，主体仍是 Interactive（LogonType 不变）。
    $definition.Principal.RunLevel = 1
    # 2026-11-26 生产：未显式设置时计划任务默认 Priority=7（BELOW_NORMAL），宿主在高负载
    # 下被饿死，任务查询 15s、run_facts 60s 探针成片超时，调度从 12s 拉到 663s。
    # 4=Normal：与交互进程同档，探针不再被压到最低档。
    $definition.Settings.Priority = 4
    $null = $folder.RegisterTaskDefinition($physical, $definition, 6, $definition.Principal.UserId, $null, $definition.Principal.LogonType, $null)
    $leaf = $folder.GetTask($physical).Definition
    if ($leaf.Triggers.Count -ne 0) { throw "业务触发器仍存在: $name" }
    # 读回实际令牌等级：非提权注册不得静默退回受限令牌。
    $businessRunLevels[$name] = [int]$leaf.Principal.RunLevel
    if ($businessRunLevels[$name] -ne 1) { throw "业务任务最高可用令牌未生效: $name" }
    # 读回优先级：默认档位（BELOW_NORMAL）不得静默保留。
    $leafPriority = [int]$leaf.Settings.Priority
    if ($leafPriority -ne 4) { throw "业务任务优先级未生效: $name ($leafPriority)" }
  }
  $bootTrigger = [bool](Test-BootTriggerAllowed)
  $definition = $s.NewTask(0)
  $definition.RegistrationInfo.Description = '系统时钟驱动北京时间排程；Asia/Shanghai 与本机时区隔离'
  $definition.Principal.UserId = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
  $definition.Principal.LogonType = 3
  # 注册器由登录用户触发，但调度器必须使用该用户可用的最高令牌运行，
  # 否则受限令牌无法读取机器级状态根，启动后会在读取收据处失败。
  $definition.Principal.RunLevel = 1
  $definition.Settings.Priority = 4
  $definition.Settings.Enabled = $desiredEnabled
  $definition.Settings.StartWhenAvailable = $true
  $definition.Settings.DisallowStartIfOnBatteries = $false
  $definition.Settings.StopIfGoingOnBatteries = $false
  $definition.Settings.ExecutionTimeLimit = 'PT0S'
  $definition.Settings.MultipleInstances = 2
  $definition.Settings.RestartCount = 999
  $definition.Settings.RestartInterval = 'PT1M'
  # 登录触发（TASK_TRIGGER_LOGON=9）是现行唯一可靠的拉起通道，保持不变。
  $trigger = $definition.Triggers.Create(9)
  $trigger.UserId = $definition.Principal.UserId
  # 补充开机触发（TASK_TRIGGER_BOOT=8），只作预留，不是「重启后无人登录」的修复：
  # 主体仍是 Interactive 令牌（LogonType=3，MiniQMT/xtquant 需要交互桌面）。微软
  # TASK_LOGON_TYPE 文档写明该类型「User must already be logged on」、只在已有交互
  # 会话中运行；BootTrigger 则在任务计划服务随开机启动时触发，此时通常尚无会话，
  # 所以无人登录时这次开机触发拉不起派发器。它只在开机触发时会话已存在的场景
  # （如主机自动登录抢在触发前完成）可能更早拉起，且由 MultipleInstances=IgnoreNew
  # 与随后的登录触发去重；同时为将来改 S4U/密码主体预留触发形态。重启后无人登录的
  # 真正解法是主机配置 Windows 自动登录（系统设置，由用户自行配置，本注册器不改）。
  if ($bootTrigger) { $null = $definition.Triggers.Create(8) }
  # 每 5 分钟重复的 TimeTrigger（TASK_TRIGGER_TIME=1）：自愈兜底 —— 派发器进程
  # 挂起/崩溃后 State 回到 Ready 时，Logon/Boot 触发器不会再触发，而本触发器每
  # 5 分钟重试拉起；MultipleInstances=IgnoreNew 下已有实例在跑时触发为安全
  # no-op（审计 §2.1/§6.4，11-20/21/22 三次停摆只有 Logon+Boot 无自愈）。
  $timeTrigger = $definition.Triggers.Create(1)
  $timeTrigger.StartBoundary = '2000-01-01T00:00:00'
  $timeTrigger.Repetition.Interval = 'PT5M'
  $timeTrigger.Repetition.StopAtDurationEnd = $false
  $action = $definition.Actions.Create(0)
  $action.Path = 'wscript.exe'
  $action.Arguments = '"' + $p.vbs + '" "' + $p.bat + '"'
  $changedScheduler = $true
  Assert-RegistrationBudget
  $null = $folder.RegisterTaskDefinition($p.task, $definition, 6, $definition.Principal.UserId, $null, 3, $null)
  $controllerRegistered = $true
  $dispatcherRunLevel = [int]$folder.GetTask($p.task).Definition.Principal.RunLevel
  if ($dispatcherRunLevel -ne 1) { throw '派发器最高可用令牌未生效' }
  # 收据在本轮任务登记完成后一次写全：触发器声明与两级令牌等级都取 OS 读回事实。
  $newReceipt = [IO.File]::ReadAllText($p.stagedReceipt) | ConvertFrom-Json
  $newReceipt | Add-Member -NotePropertyName dispatcher_boot_trigger -NotePropertyValue $bootTrigger -Force
  $newReceipt | Add-Member -NotePropertyName business_run_levels -NotePropertyValue $businessRunLevels -Force
  $newReceipt | Add-Member -NotePropertyName dispatcher_run_level -NotePropertyValue $dispatcherRunLevel -Force
  $newReceipt | Add-Member -NotePropertyName actions -NotePropertyValue $guardedActions -Force
  # 只记配置意图禁用；运行期临时禁用单独留痕，禁止快照成永久禁用（2026-11-20 静默零派发）。
  $disabledIntent = @()
  if ($null -ne $p.disabled) { $disabledIntent = @($p.disabled) }
  $temporaryIntent = @()
  if ($null -ne $p.temporarilyDisabled) { $temporaryIntent = @($p.temporarilyDisabled) }
  $newReceipt | Add-Member -NotePropertyName disabled_tasks -NotePropertyValue $disabledIntent -Force
  $newReceipt | Add-Member -NotePropertyName temporarily_disabled -NotePropertyValue $temporaryIntent -Force
  $newReceipt | Add-Member -NotePropertyName dispatcher_enabled -NotePropertyValue $desiredEnabled -Force
  $newReceipt | Add-Member -NotePropertyName registration_state -NotePropertyValue 'preparing' -Force
  [IO.File]::WriteAllText($p.stagedReceipt, ($newReceipt | ConvertTo-Json -Depth 20), [Text.UTF8Encoding]::new($false))
  if ($p.fenceJournal) {
    $journal = Get-Content -LiteralPath $p.fenceJournal -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($journal.leaf_fence.transaction_id -cne $p.fenceTransaction) { throw '业务围栏事务身份失配' }
    $digest = (Get-FileHash -LiteralPath $p.stagedReceipt -Algorithm SHA256).Hash.ToLowerInvariant()
    $journal.leaf_fence.written_receipts | Add-Member NoteProperty native_preparing $digest -Force
    Write-RegistrationJournal $p.fenceJournal $journal
  }
  # 先停旧实例再提交两个文件；新实例只能看到同轮 BAT 与收据。
  Write-AtomicFile $p.bat ([IO.File]::ReadAllBytes($p.stagedBat))
  Write-AtomicFile $p.receipt ([IO.File]::ReadAllBytes($p.stagedReceipt))
  if ($desiredEnabled) {
  $null = $folder.GetTask($p.task).Run($null)
  $watch = [Diagnostics.Stopwatch]::StartNew()
  $previous = $null
  $healthy = $false
  while ($watch.Elapsed.TotalSeconds -lt __REGISTRATION_HEARTBEAT_TIMEOUT_S__) {
    Assert-RegistrationBudget
    try {
      $heartbeat = [IO.File]::ReadAllText($p.heartbeat) | ConvertFrom-Json
      if ($heartbeat.ok -and $heartbeat.registration_id -eq $p.registrationId -and $heartbeat.manifest_sha256 -eq $p.manifestSha) {
        if ($null -ne $previous -and $heartbeat.token -ne $previous) { $healthy = $true; break }
        $previous = $heartbeat.token
      }
    } catch { }
    [Threading.Thread]::Sleep(500)
  }
  if (-not $healthy) { throw '新派发器心跳没有前进' }
  }
} catch {
  $cause = $_
  $restoreErrors = @()
  $newControllerStopConfirmed = $false
  if ($changedScheduler -and $controllerRegistered) {
    try {
      $newController = $folder.GetTask($p.task)
      $newStopEvidence = Stop-ControlTask $newController
      $newControllerStopConfirmed = $true
    } catch {
      # ACK 但实例仍在或身份不可见：保留禁用/停止，禁止恢复旧控制循环造成双派发。
      $restoreErrors += $_.Exception.Message
      try { $folder.GetTask($p.task).Enabled = $false } catch { $restoreErrors += $_.Exception.Message }
    }
  } elseif ($changedScheduler) {
    # 控制器定义尚未提交，旧实例仍由此前的 Stop-ControlTask 明确交出恢复权。
    $newControllerStopConfirmed = $true
  }
  foreach ($path in $oldFiles.Keys) {
    try {
      if (-not $oldFiles[$path].Exists) { [IO.File]::Delete($path) }
      else { Write-AtomicFile $path $oldFiles[$path].Bytes }
    } catch { $restoreErrors += $_.Exception.Message }
  }
  foreach ($name in $original.Keys) {
    try {
      $old = $original[$name]
      $null = $folder.RegisterTask((Get-PhysicalName $name), $old.Xml, 6, $old.User, $null, $old.Logon, $null)
    } catch { $restoreErrors += $_.Exception.Message }
  }
  if ($changedScheduler) {
    try {
      if ($null -eq $oldScheduler) { $folder.DeleteTask($p.task, 0) }
      else { $null = $folder.RegisterTask($p.task, $oldScheduler.Xml, 6, $oldScheduler.User, $null, $oldScheduler.Logon, $null) }
    } catch { $restoreErrors += $_.Exception.Message }
  }
  if ($null -ne $oldScheduler -and $stoppedScheduler -and ((-not $changedScheduler) -or $newControllerStopConfirmed) -and $oldScheduler.Enabled -and $restoreErrors.Count -eq 0) {
    try { $null = $folder.GetTask($p.task).Run($null) } catch { $restoreErrors += $_.Exception.Message }
  }
  if ($restoreErrors.Count) { throw ($cause.Exception.Message + '; 恢复失败: ' + ($restoreErrors -join '; ')) }
  throw $cause
}
""".replace("__REGISTRATION_HEARTBEAT_TIMEOUT_S__", str(REGISTRATION_HEARTBEAT_TIMEOUT_S))
)


def receipt_disabled_intent(
    *,
    manifest: Mapping[str, Mapping],
    names: list[str],
    policy_disabled: set[str],
    original_enabled: Mapping[str, object],
) -> tuple[list[str], list[str]]:
    """收据只记录配置意图禁用；运行期临时禁用单独留痕。

    2026-11-20 现场：操作员为过注册围栏先 ``Disable-ScheduledTask`` 全部任务，
    注册把当时的 OS 状态写成 ``disabled_tasks`` 全部，之后重新启用任务仍被
    派发器判定为永久禁用，整轮静默零派发。这里把 ``enabled=false`` 与策略禁用
    视为配置意图；注册开始时原本禁用、但配置要求启用的任务只进
    ``temporarily_disabled``，绝不能写成永久禁用。
    """
    configured = [
        name for name in names if not manifest[name].get("enabled", True) or name in policy_disabled
    ]
    configured_set = set(configured)
    temporarily = [
        name
        for name in names
        if name not in configured_set and original_enabled.get(name, True) is False
    ]
    return configured, temporarily


def temporarily_disabled_since(
    temporarily: Iterable[str], prior: Mapping[str, object], now: datetime
) -> dict[str, str]:
    """为本轮 ``temporarily_disabled`` 计算首次出现时间。

    · 旧收据已有该任务的合法时间 → 原样延续（重注册不得重置时钟）；
    · 旧收据把它列入名单但没有时间（升级前的收据）→ ``unknown``；
    · 本轮新出现 → 当前时刻。
    已恢复启用的任务不在 ``temporarily`` 里，自然从映射中消失。
    """
    from my_trader_pkg.common.tz_utils import parse_iso_cn

    raw_since = prior.get("temporarily_disabled_since")
    prior_since = raw_since if isinstance(raw_since, Mapping) else {}
    raw_list = prior.get("temporarily_disabled")
    prior_listed = (
        {item for item in raw_list if isinstance(item, str)}
        if isinstance(raw_list, list)
        else set()
    )
    result: dict[str, str] = {}
    for name in temporarily:
        value = prior_since.get(name)
        if isinstance(value, str) and (
            value == TEMPORARILY_DISABLED_SINCE_UNKNOWN or parse_iso_cn(value) is not None
        ):
            result[name] = value
        elif name in prior_listed:
            result[name] = TEMPORARILY_DISABLED_SINCE_UNKNOWN
        else:
            result[name] = now.isoformat()
    return result


def physical_task_label(name: str, receipt: Mapping[str, object]) -> str:
    """启停名单必须给物理名：轮换后的 f03 任务与逻辑名不同，按旧名启停是空操作。"""
    try:
        physical = registered_windows_names(receipt).get(name, name)
    except ValueError:
        # 只用于诊断文本：映射本身无效由 verify 的收据校验另行判红，这里不再抛。
        raw = receipt.get("windows_task_names")
        physical = raw.get(name, name) if isinstance(raw, Mapping) else name
    return name if physical == name else f"{name}（物理任务 {physical}）"


def release_readback_mismatches(
    final_enabled: Mapping[str, bool], disabled: Iterable[str], readback: object
) -> list[str]:
    """注册收尾读回的叶子物理启用态与本轮终态意图不符的任务。

    读回缺失/形态不对一律按不符处理：收尾必须拿到 OS 事实，不能凭写入调用返回。
    """
    disabled_set = set(disabled)
    if not isinstance(readback, Mapping):
        return sorted(final_enabled)
    mismatches = []
    for name, enabled in final_enabled.items():
        expected = bool(enabled) and name not in disabled_set
        observed = readback.get(name)
        if not isinstance(observed, bool) or observed is not expected:
            mismatches.append(name)
    return sorted(mismatches)


def _register_transaction(
    *,
    require_standard: bool = True,
    activate: bool | None = None,
    task_allowlist: list[str] | None = None,
) -> int:
    """暂存启动文件；任务、文件和启动观察由同一失败恢复边界保护。"""
    root, state = runtime_root(), log_root()
    manifest = load_task_manifest()["tasks"]
    prior_path = state / RECEIPT_NAME
    try:
        prior = json.loads(prior_path.read_text(encoding="utf-8")) if prior_path.is_file() else {}
        policy = prior if task_allowlist is None else {"task_allowlist": task_allowlist}
        allowed = validated_task_allowlist(policy, manifest)
    except (OSError, ValueError, TypeError):
        return 1
    policy_disabled = set(manifest) - allowed if allowed is not None else set()
    active_policy_update = _ACTIVE_UPDATE.get()
    if active_policy_update is not None:
        active_policy_update.policy_disabled = policy_disabled
    live = query_registered_task_names()
    if live is None:
        return 1
    names = sorted(
        name
        for name, spec in manifest.items()
        if spec.get("dispatch", True) is not False
        and ((require_standard and spec.get("edition") == "standard") or name in live)
    )
    registration_id = uuid.uuid4().hex
    if active_policy_update is not None:
        active_policy_update.expected_registration_id = registration_id
    from my_trader_pkg.common.project_schedule import EXECUTION_CONTRACT_VERSION, requires_runner
    from my_trader_pkg.common.runtime_paths import runtime_data_env

    guarded = [name for name in names if requires_runner(manifest[name])]
    windows_names = (
        active_policy_update.windows_names
        if active_policy_update is not None
        else registered_windows_names(prior)
    )
    bat = bat_dir() / "project_scheduler.bat"
    track_registration_file(bat)
    track_registration_file(state / RECEIPT_NAME)
    receipt = {
        "execution_contract_version": EXECUTION_CONTRACT_VERSION,
        "tasks": names,
        "manifest_sha256": hashlib.sha256(
            (root / "configs/scheduled_tasks.toml").read_bytes()
        ).hexdigest(),
        "timezone": "Asia/Shanghai",
        "registration_id": registration_id,
        "vbs": str(root / "scripts/run_hidden.vbs"),
        "bat": str(bat),
        "runtime_env": {**runtime_data_env(state), "MT_TASK_STATE_ROOT": str(state)},
        "wrapper_arguments": {
            name: _wrapper_arguments(
                root, state, registration_id, name, windows_names.get(name, name)
            )
            for name in guarded
        },
    }
    if windows_names:
        receipt["windows_task_names"] = {
            name: windows_names[name] for name in names if name in windows_names
        }
    fence_digest = _installed_fence_digest(root)
    if fence_digest is not None:
        receipt["wrapper_fence_sha256"] = fence_digest
    if allowed is not None:
        receipt["task_allowlist"] = sorted(allowed)
    body = (
        bat_head()
        + f'"{pythonw()}" "{root / "scripts/project_scheduler.py"}" '
        + f'--state-root "{state}" --registration-id {registration_id}\r\n'
        + "exit /b %errorlevel%\r\n"
    )
    try:
        bat.parent.mkdir(parents=True, exist_ok=True)
        state.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="project-registration-", dir=state) as staging:
            staged_bat = Path(staging) / "scheduler.bat"
            staged_receipt = Path(staging) / "receipt.json"
            staged_bat.write_bytes(body.encode("gbk"))
            staged_receipt.write_text(json.dumps(receipt, ensure_ascii=False), encoding="utf-8")
            active_update = _ACTIVE_UPDATE.get()
            original_business = active_update.snapshot.get("business", {}) if active_update else {}
            original_enabled = {
                name: row.get("enabled", True) for name, row in original_business.items()
            }
            if active_update is not None:
                original_enabled.update(dict.fromkeys(active_update.carried_leaf_enabled, True))
            final_enabled = {
                name: bool(manifest[name].get("enabled", True))
                and name not in policy_disabled
                and bool(original_enabled.get(name, True))
                for name in names
            }
            if active_update is not None:
                active_update.final_leaf_enabled = final_enabled
            disabled_intent, temporarily_disabled = receipt_disabled_intent(
                manifest=manifest,
                names=names,
                policy_disabled=policy_disabled,
                original_enabled=original_enabled,
            )
            from my_trader_pkg.common.tz_utils import now_cn

            # SCH-01：临时禁用带首次出现时间，重注册只延续不重置；verify 按时长判红。
            disabled_since = temporarily_disabled_since(temporarily_disabled, prior, now_cn())
            receipt["temporarily_disabled_since"] = disabled_since
            staged_receipt.write_text(json.dumps(receipt, ensure_ascii=False), encoding="utf-8")
            if temporarily_disabled:
                labels = [
                    f"{physical_task_label(name, receipt)} 自 {disabled_since[name]}"
                    for name in temporarily_disabled
                ]
                print(
                    f"[项目调度注册] WARNING: 检测到 {len(temporarily_disabled)} 个任务处于"
                    "运行期临时禁用（非配置意图）；收据 disabled_tasks 只记录配置禁用，"
                    "临时态写入 temporarily_disabled（启停须按物理名）: " + "; ".join(labels),
                    file=sys.stderr,
                )
            payload = {
                "finalEnabled": final_enabled,
                "names": names,
                "windowsNames": windows_names,
                "disabled": disabled_intent,
                "temporarilyDisabled": temporarily_disabled,
                "task": TASK_NAME,
                "bat": str(bat),
                "vbs": receipt["vbs"],
                "receipt": str(state / RECEIPT_NAME),
                "stagedBat": str(staged_bat),
                "stagedReceipt": str(staged_receipt),
                "heartbeat": str(state / "data/project_scheduler.json"),
                "registrationId": registration_id,
                "manifestSha": receipt["manifest_sha256"],
                "guarded": guarded,
                "wrapperArguments": receipt["wrapper_arguments"],
                "activate": activate,
                "originalEnabled": original_enabled,
                "fenceJournal": str(active_update.journal) if active_update else None,
                "fenceTransaction": active_update.leaf_fence_transaction_id
                if active_update
                else None,
            }
            result = _run_register_transaction(_REGISTER, payload)
            if result.returncode:
                from register_common import decode_os_output

                print("[项目调度注册] " + decode_os_output(result.stderr), file=sys.stderr)
            else:
                _warn_dispatcher_boot_trigger_downgrade(prior, state)
            return result.returncode
    except (OSError, subprocess.TimeoutExpired) as exc:
        print(f"[项目调度注册] 失败: {exc}", file=sys.stderr)
        return 1


def register(
    *,
    require_standard: bool = True,
    task_allowlist: list[str] | None = None,
    activate: bool | None = None,
) -> int:
    """Register atomically, preserving policy and enabled state unless explicitly supplied.

    task_allowlist=None inherits the persisted upper bound (absent means legacy).
    [] denies every task; allowlisted tasks still obey manifest/OS disabled state.
    This is a generic policy API, not proof that arbitrary entries are research-safe.
    activate controls only the dispatcher; no business task is run by registration.
    """
    if activate is not None and type(activate) is not bool:
        raise ValueError("activate must be bool or None")
    active = _ACTIVE_UPDATE.get()
    if active is not None:
        return _register_transaction(
            require_standard=require_standard,
            activate=(active.original_enabled if activate is None else activate)
            and active.action_success,
            **({"task_allowlist": task_allowlist} if task_allowlist is not None else {}),
        )
    try:
        with registration_update() as update:
            update.action_success = True
            result = _register_transaction(
                require_standard=require_standard,
                activate=update.original_enabled if activate is None else activate,
                **({"task_allowlist": task_allowlist} if task_allowlist is not None else {}),
            )
            update.success = result == 0
            return result
    except RegistrationWindowRefused as exc:
        return _refused_in_window(exc)


def refresh_registered_tasks() -> int:
    """独立注册/注销后按 OS 实际存量刷新；不创建或要求缺席的 standard 动作。"""
    return register(require_standard=False)


def run_with_refresh(action: Callable[[], int | None]) -> int:
    """改动作前暂停；成功后只刷新一次，失败交统一边界核旧态或保持停止。"""
    marker = "MT_PROJECT_REGISTRATION_TRANSACTION"
    previous_marker = os.environ.get(marker)
    os.environ[marker] = "1"
    try:
        return _run_with_refresh_marked(action)
    finally:
        if previous_marker is None:
            os.environ.pop(marker, None)
        else:
            os.environ[marker] = previous_marker


def _run_with_refresh_marked(action: Callable[[], int | None]) -> int:
    """事务标记已置位后的实际执行体；标记跨越动作与刷新阶段。"""
    if _ACTIVE_UPDATE.get() is not None:
        return int(action() or 0)
    try:
        with registration_update() as update:
            try:
                result = int(action() or 0)
            except BaseException:
                update.action_success = False
                raise
            update.action_success = result == 0
            if result:
                return result
            try:
                refresh_result = refresh_registered_tasks()
            except Exception as exc:
                if not result:
                    raise
                print(f"[项目调度注册] 原动作失败后刷新也异常: {exc}", file=sys.stderr)
                return result
            update.success = result == 0 and refresh_result == 0
            return result if result else refresh_result
    except RegistrationWindowRefused as exc:
        return _refused_in_window(exc)


def _refused_in_window(exc: RegistrationWindowRefused) -> int:
    """SCH-07：拒绝发生在进入事务之前，派发器、业务叶子与原动作均未被触碰。"""
    print(f"[项目调度注册] 拒绝: {exc}", file=sys.stderr)
    return EXIT_IN_BUSINESS_WINDOW


def read_heartbeat() -> dict | None:
    from my_trader_pkg.common.tz_utils import now_cn, parse_iso_cn

    try:
        receipt = json.loads((log_root() / RECEIPT_NAME).read_text(encoding="utf-8"))
        heartbeat = json.loads(
            (log_root() / "data/project_scheduler.json").read_text(encoding="utf-8")
        )
        ts = parse_iso_cn(heartbeat["ts"])
        if (
            ts is None
            or not 0 <= (now_cn() - ts).total_seconds() <= 15
            or heartbeat["ok"] is not True
            or heartbeat["registration_id"] != receipt["registration_id"]
            or heartbeat["manifest_sha256"] != receipt["manifest_sha256"]
        ):
            return None
        return heartbeat
    except (OSError, ValueError, KeyError, TypeError):
        return None


#: ``verify_detailed()`` 失败码：判定面必须把「任务真的缺失」与「校验自身失败」分开。
#: 现场（2026-11-21）任何异常都被折成 ``verify() -> False``，调用方再把 False 记成
#: 「mynautilustrader_project_scheduler 未注册」—— 任务在跑却报「缺 1/69」。
VERIFY_OK = "OK"
VERIFY_CANNOT_LOAD_TASKS = "VERIFY_CANNOT_LOAD_TASKS"
RECEIPT_READ_FAILED = "RECEIPT_READ_FAILED"
VERIFY_REGISTRATION_NOT_COMMITTED = "VERIFY_REGISTRATION_NOT_COMMITTED"
VERIFY_HEARTBEAT_STALE = "VERIFY_HEARTBEAT_STALE"
VERIFY_TASK_QUERY_FAILED = "VERIFY_TASK_QUERY_FAILED"
DISPATCHER_TASK_MISSING = "DISPATCHER_TASK_MISSING"
LEAF_TASK_MISSING = "LEAF_TASK_MISSING"
LEAF_TRIGGERS_PRESENT = "LEAF_TRIGGERS_PRESENT"
LEAF_NOT_ENABLED = "LEAF_NOT_ENABLED"
LEAF_MUST_BE_DISABLED = "LEAF_MUST_BE_DISABLED"
LEAF_WRAPPER_MISMATCH = "LEAF_WRAPPER_MISMATCH"
LEAF_RUN_LEVEL_NOT_HIGHEST = "LEAF_RUN_LEVEL_NOT_HIGHEST"
DISPATCHER_ENABLED_OR_TRIGGER_MISMATCH = "DISPATCHER_ENABLED_OR_TRIGGER_MISMATCH"
DISPATCHER_ACTION_SHAPE = "DISPATCHER_ACTION_SHAPE"
DISPATCHER_ACTION_ARGUMENTS = "DISPATCHER_ACTION_ARGUMENTS"
DISPATCHER_SETTINGS = "DISPATCHER_SETTINGS"
DISPATCHER_PRINCIPAL = "DISPATCHER_PRINCIPAL"
#: SCH-01：配置要求启用的叶子被物理禁用超过阈值（见 ``TEMPORARILY_DISABLED_MIN_AGE``）。
LEAF_TEMPORARILY_DISABLED_OVERDUE = "LEAF_TEMPORARILY_DISABLED_OVERDUE"
#: 只能由运维启停物理任务修复、重注册修不好的失败码。调用方必须照常判红上报，
#: 但不得据此触发全量重注册（重注册会原样延续 OS 禁用态，反而在盘后窗口打断池链）。
OPERATIONAL_VERIFY_CODES = frozenset({LEAF_TEMPORARILY_DISABLED_OVERDUE})

_VERIFY_EXIT_CODES: dict[int, str] = {
    2: LEAF_TRIGGERS_PRESENT,
    8: LEAF_WRAPPER_MISMATCH,
    9: LEAF_NOT_ENABLED,
    10: LEAF_RUN_LEVEL_NOT_HIGHEST,
    11: LEAF_MUST_BE_DISABLED,
    12: DISPATCHER_TASK_MISSING,
    13: LEAF_TASK_MISSING,
    3: DISPATCHER_ENABLED_OR_TRIGGER_MISMATCH,
    4: DISPATCHER_ACTION_SHAPE,
    5: DISPATCHER_ACTION_ARGUMENTS,
    6: DISPATCHER_SETTINGS,
    7: DISPATCHER_PRINCIPAL,
}


@dataclass(frozen=True)
class VerifyOutcome:
    """``verify_detailed()`` 的判定结果：失败必须带可上报的原因码。"""

    ok: bool
    code: str = VERIFY_OK
    detail: str = ""

    def describe(self) -> str:
        """一行可读诊断；调用方直接打印，不把失败折叠成「缺任务」。"""
        return f"{self.code}: {self.detail}" if self.detail else self.code


def _verify_leaf_requirements(
    tasks: Mapping[str, Mapping],
    names: list[str],
    receipt: Mapping,
) -> tuple[list[str], list[str]]:
    """计算业务叶子的 OS 启用期望，按注册意图而不是 OS 快照。

    · 配置启用且**未**被记为运行期临时禁用的任务 → 必须在 OS 启用（否则派发器
      ``schtasks /run`` 拉不起来，是真红）；
    · allowlist/策略禁用、配置 ``enabled=false``、收据 ``temporarily_disabled``
      → 只表示「不派发/暂缓」，OS 启停由运维掌握，不能拿注册时刻的快照当永久
      契约（2026-11-20 操作员为过注册围栏先禁用全部任务、注册后再启用，正是
      这类快照误判）；
    · 例外：策略禁用（``load_registered_tasks`` 置 False 但不在 ``disabled_tasks``）
      仍要求 OS 禁用，保留原有安全边界。
    """
    if _ACTIVE_UPDATE.get() is not None and receipt.get("registration_state") == "preparing":
        # 注册事务内业务叶子必须全部静默；此时只允许「已禁用」。
        return [], list(names)
    temporarily = {
        item for item in receipt.get("temporarily_disabled", ()) if isinstance(item, str)
    }
    disabled_intent = {item for item in receipt.get("disabled_tasks", ()) if isinstance(item, str)}
    require_enabled: list[str] = []
    require_disabled: list[str] = []
    for name in names:
        enabled = bool(tasks[name].get("enabled", True))
        if enabled and name not in temporarily:
            require_enabled.append(name)
        elif not enabled and name not in disabled_intent:
            require_disabled.append(name)
    return require_enabled, require_disabled


def _verify_diagnostic(stdout: bytes) -> dict[str, object]:
    """解析 PowerShell 失败诊断（``{"code": 9, "task": "..."}``）；无则空 dict。"""
    from register_common import decode_os_output

    text = decode_os_output(stdout).strip()
    if not text:
        return {}
    try:
        value = json.loads(text)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def dispatcher_task_exists() -> bool:
    """用 ``schtasks /query`` 权威核派发器任务是否存在（只读）。

    与 ``verify_detailed()`` 内的 COM 校验彼此独立：任务清单/收据读不出来时，
    仍要能回答「派发器到底在不在」。存在即不得被记成「缺任务」。
    查询本身不可得（非 Windows / schtasks 不可用 / 超时 / 未知错误）抛
    ``RuntimeError``，由调用方按「校验失败」而不是「缺任务」上报。
    """
    physical = TASK_NAME
    try:
        receipt = json.loads((log_root() / RECEIPT_NAME).read_text(encoding="utf-8"))
        if isinstance(receipt, dict):
            physical = registered_windows_names(receipt).get(TASK_NAME, TASK_NAME)
    except (OSError, ValueError, TypeError) as exc:
        # 收据读不出来时仍要能回答「任务在不在」：回落逻辑名继续查，但要留痕。
        _LOG.debug("派发器存在性核验读收据失败，回落逻辑任务名 %s: %s", TASK_NAME, exc)
    try:
        result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，shell=False
            ["schtasks", "/query", "/tn", physical],
            capture_output=True,
            timeout=30,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"schtasks 查询不可得: {type(exc).__name__}: {exc}") from exc
    if result.returncode == 0:
        return True
    from register_common import decode_os_output

    message = decode_os_output(result.stderr) + decode_os_output(result.stdout)
    markers = ("cannot find", "does not exist", "找不到", "不存在")
    if any(marker in message.lower() for marker in markers):
        return False
    raise RuntimeError(f"schtasks 查询失败 rc={result.returncode}: {message.strip()[:300]}")


def verify_detailed() -> VerifyOutcome:
    """核对保活入口与每条业务动作的触发器/启用事实，失败时带原因码。

    与 ``verify()`` 的布尔结果不同，这里把「任务清单/收据读不出来」这类
    **校验自身失败**与「任务缺失/形态不符」分开上报，供 ``--verify-registered``
    给出可行动诊断，而不是把所有假值都记到派发器头上。
    """
    from project_scheduler import load_registered_tasks

    try:
        tasks = load_registered_tasks(runtime_root(), log_root())
    except Exception as exc:  # noqa: BLE001 —— 判定面：任何读取失败都必须带原因上报
        return VerifyOutcome(False, VERIFY_CANNOT_LOAD_TASKS, f"{type(exc).__name__}: {exc}")
    try:
        receipt = json.loads((log_root() / RECEIPT_NAME).read_text(encoding="utf-8"))
        if not isinstance(receipt, dict):
            raise ValueError("注册收据不是 JSON 对象")
    except (OSError, ValueError) as exc:
        return VerifyOutcome(False, RECEIPT_READ_FAILED, f"{type(exc).__name__}: {exc}")
    if receipt.get("registration_state") != "committed" and _ACTIVE_UPDATE.get() is None:
        return VerifyOutcome(
            False,
            VERIFY_REGISTRATION_NOT_COMMITTED,
            f"registration_state={receipt.get('registration_state')!r}",
        )
    names = sorted(tasks)
    require_enabled, require_disabled = _verify_leaf_requirements(tasks, names, receipt)
    try:
        payload = {
            "names": names,
            "windowsNames": registered_windows_names(receipt),
            "task": TASK_NAME,
            "vbs": receipt["vbs"],
            "bat": receipt["bat"],
            "wrappers": receipt.get("wrapper_arguments", {}),
            "leafEnabledRequired": require_enabled,
            "leafDisabledRequired": require_disabled,
            "enabled": receipt.get("dispatcher_enabled", True),
            # 旧收据无此字段：旧注册只建登录触发，按仅登录触发核对。
            "bootTrigger": receipt.get("dispatcher_boot_trigger") is True,
        }
    except (KeyError, TypeError) as exc:
        return VerifyOutcome(False, RECEIPT_READ_FAILED, f"{type(exc).__name__}: {exc}")
    code = (
        _TASK_PRINCIPAL
        + _TASK_NAME_BINDING
        + _DISPATCHER_ACTION_CHECK
        + r"""
$ErrorActionPreference = 'Stop'
function Fail([int]$code, [string]$task) {
  @{ code = $code; task = $task } | ConvertTo-Json -Compress
  exit $code
}
$p = [Console]::In.ReadToEnd() | ConvertFrom-Json
$s = New-Object -ComObject Schedule.Service
$s.Connect()
$f = $s.GetFolder('\')
foreach ($name in $p.names) {
  try { $business = $f.GetTask((Get-PhysicalName $name)).Definition } catch { Fail 13 $name }
  if ($business.Triggers.Count -ne 0) { Fail 2 $name }
  # 审计 H-2：业务叶子必须与派发器同用最高可用令牌；受限令牌读不到提权写入的 state 工件。
  if ([int]$business.Principal.RunLevel -ne 1) { Fail 10 $name }
  if ([int]$business.Settings.Priority -ne 4) { Fail 14 $name }
  # 只对「必须能派发」的叶子要求 OS 启用；配置禁用/运行期临时禁用由运维掌握启停。
  if (($p.leafEnabledRequired -contains $name) -and -not [bool]$business.Settings.Enabled) { Fail 9 $name }
  if (($p.leafDisabledRequired -contains $name) -and [bool]$business.Settings.Enabled) { Fail 11 $name }
  if ($p.wrappers.$name) {
    if ($business.Actions.Count -ne 1 -or $business.Actions.Item(1).Path -ne 'wscript.exe' -or $business.Actions.Item(1).Arguments -ne $p.wrappers.$name) { Fail 8 $name }
  }
}
try { $d = $f.GetTask($p.task).Definition } catch { Fail 12 $p.task }
if ($d.Settings.Enabled -ne $p.enabled) { Fail 3 $p.task }
# 触发器集合须与收据精确一致：时间(1)与登录(9)恒在；开机(8)仅当本次注册确实创建了它。
$triggerTypes = @(for ($i = 1; $i -le $d.Triggers.Count; $i++) { [int]$d.Triggers.Item($i).Type })
$expectedTypes = if ([bool]$p.bootTrigger) { @(1, 8, 9) } else { @(1, 9) }
if ((@($triggerTypes | Sort-Object) -join ',') -ne ($expectedTypes -join ',')) { Fail 3 $p.task }
if ([int]$d.Principal.RunLevel -ne 1) { Fail 10 $p.task }
if ([int]$d.Settings.Priority -ne 4) { Fail 14 $p.task }
$actionError = Get-DispatcherActionError $d $p.vbs $p.bat
if ($actionError -ne 0) { Fail $actionError $p.task }
if ($d.Settings.MultipleInstances -ne 2 -or $d.Settings.RestartCount -ne 999 -or $d.Settings.RestartInterval -ne 'PT1M') { Fail 6 $p.task }
if (-not (Test-TaskPrincipal $d.Principal.UserId)) { Fail 7 $p.task }
"""
    )
    try:
        result = subprocess.run(  # nosec B603 B607 —— 校验脚本由本模块固定生成，shell=False
            [
                "powershell",
                "-NoProfile",
                "-NonInteractive",
                "-EncodedCommand",
                base64.b64encode(code.encode("utf-16-le")).decode("ascii"),
            ],
            input=json.dumps(payload).encode("ascii"),
            capture_output=True,
            timeout=120,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return VerifyOutcome(False, VERIFY_TASK_QUERY_FAILED, f"{type(exc).__name__}: {exc}")
    if result.returncode:
        failure = _VERIFY_EXIT_CODES.get(result.returncode, VERIFY_TASK_QUERY_FAILED)
        diagnostic = _verify_diagnostic(getattr(result, "stdout", b"") or b"")
        task = diagnostic.get("task")
        detail = f"任务 {task}" if isinstance(task, str) and task else ""
        if failure == VERIFY_TASK_QUERY_FAILED:
            from register_common import decode_os_output

            stderr = decode_os_output(getattr(result, "stderr", b"") or b"").strip()
            detail = f"PowerShell rc={result.returncode}: {stderr[:300]}"
        return VerifyOutcome(False, failure, detail)
    if receipt.get("dispatcher_enabled") is False:
        return VerifyOutcome(True)
    if read_heartbeat() is None:
        heartbeat_path = log_root() / "data/project_scheduler.json"
        return VerifyOutcome(
            False,
            VERIFY_HEARTBEAT_STALE,
            f"{heartbeat_path} 缺失/超过 15s 未前进/身份与收据不符",
        )
    from my_trader_pkg.common.tz_utils import now_cn

    overdue = overdue_temporarily_disabled(receipt, now_cn())
    if overdue:
        return VerifyOutcome(
            False,
            LEAF_TEMPORARILY_DISABLED_OVERDUE,
            "配置要求启用但物理任务持续禁用（需运维按物理名启用，重注册不能修复）: "
            + "; ".join(
                f"{physical_task_label(name, receipt)} 自 {since}" for name, since in overdue
            ),
        )
    return VerifyOutcome(True)


def verify() -> bool:
    """兼容入口：``True`` 仅表示全部事实通过；失败原因走 ``verify_detailed()``。"""
    return verify_detailed().ok


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="在现行登记内隔离未决的 Windows 任务")
    parser.add_argument("--recover-task", required=True)
    parser.add_argument("--registration-id", required=True)
    parser.add_argument("--recovery-id", required=True, help="续办时使用发起时的同一编号")
    if argv is None and len(sys.argv) == 1:
        # 无参调用只保留导入自举语义（隔离解释器冒烟）；恢复动作必须显式传三个参数。
        return 0
    args = parser.parse_args(argv)
    try:
        journal = windows_quarantine_recovery(
            args.recover_task, args.registration_id, args.recovery_id
        )
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"[项目调度恢复] 阻断: {exc}", file=sys.stderr)
        return 1
    print(f"[项目调度恢复] {journal.memento.task_id} 已登记 {journal.memento.new_task_name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
