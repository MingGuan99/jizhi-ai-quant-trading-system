"""人工停用登记：派发器暂停与单任务禁用的唯一读写入口。

设计出处：``docs/计划任务一览与派发器管理页面_SPEC_20261126.md`` §6.4、§7.5。

清单、注册收据和物理 ``Enabled`` 三处都表达不了「人为、临时、带原因和到期时刻」的
停用：禁用派发器的 Windows 任务会被哨兵当故障重新拉起；收据的禁用名单只能由清单
推导；直接禁用叶子任务又与意外禁用无法区分。本模块维护一份独立登记，派发器、哨兵
与人工批复通道共同遵守。Web 及其他调用方只许经本模块读写，不得直接碰文件。

文件（均在状态根 ``data/`` 下）：

- ``project_schedule_operator_holds.json``：当前条目。撤销即移出；到期条目留到
  哨兵调用 :func:`collect_expired` 结转，保证「到期并恢复」只告警一次。
- ``project_schedule_operator_holds.jsonl``：只追加的历史（``placed`` /
  ``released`` / ``superseded`` / ``expired``）。

读取口径（fail-closed 且不静默）：

- 文件缺失 = 无登记；
- 文件存在但读不出或结构非法 = 按「派发器已暂停（范围 all）」处理并带
  ``unreadable`` 标记。不能因登记损坏悄悄恢复派发；标记用于让心跳与哨兵把它报出来，
  也不至于悄悄多停。损坏须人工核对后修复或删除该文件，写入口在此期间拒绝覆盖。
- 到期条目自动失效，无需任何人操作。

本模块不启停 Windows 任务，不改清单与收据，也不触碰槽位账本。
"""

from __future__ import annotations

import getpass
import json
import logging
import os
import time as _time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.tz_utils import CN_TZ, now_cn

_LOG = logging.getLogger(__name__)

HOLDS_FILE = "data/project_schedule_operator_holds.json"
HISTORY_FILE = "data/project_schedule_operator_holds.jsonl"
LOCK_FILE = "data/project_schedule_operator_holds.lock"
SCHEMA_VERSION = 1

SCOPE_DISPATCHER = "dispatcher"
SCOPE_TASK = "task"
RANGE_SCHEDULED_ONLY = "scheduled_only"
RANGE_ALL = "all"

#: 到期上限：暂停会让全部池链停产，不应跨日遗忘；单任务禁用吸取 SCH-01 教训封顶 7 天。
MAX_DISPATCHER_HOLD = timedelta(hours=24)
MAX_TASK_HOLD = timedelta(days=7)
REASON_MAX_CHARS = 200

#: 槽位账本 detail 中的标识前缀；Web 与运行健康据此区分人工停用与真实异常。
PAUSE_DETAIL_PREFIX = "operator_pause:"
HOLD_DETAIL_PREFIX = "operator_hold:"
#: 登记不可读时充当登记编号，出现在 ``operator_pause:unreadable``。
UNREADABLE_HOLD_ID = "unreadable"

ERROR_INVALID = "OPERATOR_HOLD_INVALID"
ERROR_EXPIRY_INVALID = "OPERATOR_HOLD_EXPIRY_INVALID"
ERROR_EXPIRY_TOO_LONG = "OPERATOR_HOLD_EXPIRY_TOO_LONG"
ERROR_CONFLICT = "OPERATOR_HOLD_CONFLICT"
ERROR_NOT_FOUND = "OPERATOR_HOLD_NOT_FOUND"
ERROR_UNREADABLE = "OPERATOR_HOLD_REGISTRY_UNREADABLE"
#: 提交通道（人工批复、哨兵恢复）在登记生效期间的拒绝码（SPEC §6.4）。
REFUSAL_DISPATCHER_PAUSED = "DISPATCHER_OPERATOR_PAUSED"
REFUSAL_TASK_HOLD = "TASK_OPERATOR_HOLD"

#: 读登记时遇瞬时占用（写方正在原子替换）的重试退避。
_READ_RETRY_DELAYS_S = (0.02, 0.04, 0.08)
#: 历史尾读上限，防止被异常膨胀的文件拖慢调用方。
_HISTORY_TAIL_BYTES = 512 * 1024


class OperatorHoldError(ValueError):
    """登记操作被拒；``code`` 是稳定的机读错误码。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class HoldValidationError(OperatorHoldError):
    """入参不合法（范围、原因、到期时刻等）。"""


class HoldConflictError(OperatorHoldError):
    """同一对象已有一条有效登记。"""


class HoldNotFoundError(OperatorHoldError):
    """没有这条当前登记。"""


class HoldRegistryUnreadableError(OperatorHoldError):
    """登记文件存在但不可读或结构非法；写入口拒绝覆盖，须人工处置。"""


@dataclass(frozen=True)
class Hold:
    """一条人工停用登记；时间一律为带时区的北京时间。"""

    hold_id: str
    scope: str
    pause_range: str | None
    task: str | None
    operator: str
    web_user: str | None
    reason: str
    created_at: datetime
    expires_at: datetime
    released_at: datetime | None = None
    released_by: str | None = None

    @property
    def target(self) -> str:
        """同一对象的判重键：派发器，或某个任务。"""
        return SCOPE_DISPATCHER if self.scope == SCOPE_DISPATCHER else f"{SCOPE_TASK}:{self.task}"

    def is_active(self, now: datetime) -> bool:
        return self.released_at is None and now < self.expires_at

    def to_json(self) -> dict[str, Any]:
        return {
            "hold_id": self.hold_id,
            "scope": self.scope,
            "pause_range": self.pause_range,
            "task": self.task,
            "operator": self.operator,
            "web_user": self.web_user,
            "reason": self.reason,
            "created_at": self.created_at.isoformat(),
            "expires_at": self.expires_at.isoformat(),
            "released_at": None if self.released_at is None else self.released_at.isoformat(),
            "released_by": self.released_by,
        }


@dataclass(frozen=True)
class ActiveHolds:
    """某一时刻生效的登记视图。

    ``unreadable`` 为真时登记内容不可知：按派发器全范围暂停处理，``dispatcher`` 与
    ``tasks`` 为空，``unreadable_since`` 取登记文件的修改时刻（取不到则为读取时刻）。
    """

    dispatcher: Hold | None = None
    tasks: Mapping[str, Hold] = field(default_factory=dict)
    unreadable: bool = False
    error: str = ""
    unreadable_since: datetime | None = None

    @property
    def dispatcher_paused(self) -> bool:
        return self.unreadable or self.dispatcher is not None

    @property
    def pause_id(self) -> str | None:
        if self.unreadable:
            return UNREADABLE_HOLD_ID
        return None if self.dispatcher is None else self.dispatcher.hold_id

    @property
    def pause_range(self) -> str | None:
        if self.unreadable:
            return RANGE_ALL
        return None if self.dispatcher is None else self.dispatcher.pause_range

    def submission_pause(self, spec: Mapping[str, Any]) -> str | None:
        """该排程当前是否被暂停提交；返回账本标识 ``operator_pause:<登记编号>``。

        ``scheduled_only`` 保留 ``minute`` 型任务（看门狗一类），``all`` 与登记不可读
        时全部暂停。
        """
        if self.unreadable:
            return f"{PAUSE_DETAIL_PREFIX}{UNREADABLE_HOLD_ID}"
        hold = self.dispatcher
        if hold is None:
            return None
        if hold.pause_range != RANGE_ALL and spec.get("type") == "minute":
            return None
        return f"{PAUSE_DETAIL_PREFIX}{hold.hold_id}"

    def heartbeat_fields(self) -> dict[str, Any]:
        """派发器心跳字段：``operator_pause`` / ``operator_held_n`` / ``operator_held_tasks``，
        登记不可读时另加 ``operator_hold_unreadable``。"""
        fields: dict[str, Any] = {
            "operator_pause": None,
            "operator_held_n": len(self.tasks),
            "operator_held_tasks": sorted(self.tasks),
        }
        if self.unreadable:
            fields["operator_pause"] = {
                "hold_id": UNREADABLE_HOLD_ID,
                "pause_range": RANGE_ALL,
                "operator": None,
                "web_user": None,
                "reason": "人工停用登记不可读，按派发器全范围暂停处理",
                "expires_at": None,
            }
            fields["operator_hold_unreadable"] = {
                "error": self.error,
                "since": None
                if self.unreadable_since is None
                else self.unreadable_since.isoformat(),
            }
        elif self.dispatcher is not None:
            hold = self.dispatcher
            fields["operator_pause"] = {
                "hold_id": hold.hold_id,
                "pause_range": hold.pause_range,
                "operator": hold.operator,
                "web_user": hold.web_user,
                "reason": hold.reason,
                "expires_at": hold.expires_at.isoformat(),
            }
        return fields

    def task_hold_ids(self) -> dict[str, str]:
        """被人工禁用的任务名 → 登记编号。"""
        return {name: hold.hold_id for name, hold in self.tasks.items()}


class _RegistryInvalid(ValueError):
    """登记文件内容不符合结构约定（内部信号，不外抛）。"""


class _RegistryIOError(_RegistryInvalid):
    """登记文件读不出（I/O 层失败）；与结构非法不同，可能下一拍即恢复，不得缓存。"""


def _holds_path(state_root: Path | str) -> Path:
    return Path(state_root) / HOLDS_FILE


def _instant(value: Any, name: str) -> datetime:
    if not isinstance(value, str) or not value:
        raise _RegistryInvalid(f"{name} 缺失或不是字符串")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise _RegistryInvalid(f"{name} 不可解析: {value!r}") from exc
    if parsed.tzinfo is None:
        raise _RegistryInvalid(f"{name} 必须带时区")
    return parsed.astimezone(CN_TZ)


def _text(value: Any, name: str, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if not isinstance(value, str) or not value.strip():
        raise _RegistryInvalid(f"{name} 缺失或为空")
    return value


def _hold_from_json(raw: Any) -> Hold:
    if not isinstance(raw, Mapping):
        raise _RegistryInvalid("条目不是对象")
    # 先判类型：list/dict 等不可哈希值做集合成员判断会抛 TypeError 而不是判非法。
    scope = raw.get("scope")
    if not isinstance(scope, str) or scope not in {SCOPE_DISPATCHER, SCOPE_TASK}:
        raise _RegistryInvalid(f"未知 scope: {scope!r}")
    pause_range = raw.get("pause_range")
    task = raw.get("task")
    if scope == SCOPE_DISPATCHER:
        if not isinstance(pause_range, str) or pause_range not in {
            RANGE_SCHEDULED_ONLY,
            RANGE_ALL,
        }:
            raise _RegistryInvalid(f"派发器条目的 pause_range 非法: {pause_range!r}")
        if task is not None:
            raise _RegistryInvalid("派发器条目不得带 task")
    else:
        if pause_range is not None:
            raise _RegistryInvalid("任务条目不得带 pause_range")
        _text(task, "task")
    created_at = _instant(raw.get("created_at"), "created_at")
    expires_at = _instant(raw.get("expires_at"), "expires_at")
    if expires_at <= created_at:
        raise _RegistryInvalid("expires_at 不晚于 created_at")
    released_raw = raw.get("released_at")
    return Hold(
        hold_id=str(_text(raw.get("hold_id"), "hold_id")),
        scope=scope,
        pause_range=pause_range,
        task=task,
        operator=str(_text(raw.get("operator"), "operator")),
        web_user=_text(raw.get("web_user"), "web_user", optional=True),
        reason=str(_text(raw.get("reason"), "reason")),
        created_at=created_at,
        expires_at=expires_at,
        released_at=None if released_raw is None else _instant(released_raw, "released_at"),
        released_by=_text(raw.get("released_by"), "released_by", optional=True),
    )


def _parse_registry(raw: bytes) -> tuple[Hold, ...]:
    """解析登记原文；任何内容层面的失败一律归为 ``_RegistryInvalid``，绝不外抛其他异常。

    极深嵌套会让 ``json.loads`` 抛 ``RecursionError``；字段类型错位可能在判定中抛
    ``TypeError``。两者都属「结构非法」，必须落到不可读 → 全范围暂停，而不是让调用方崩溃。
    """
    try:
        return _parse_registry_payload(raw)
    except _RegistryInvalid:
        raise
    except (TypeError, RecursionError) as exc:
        raise _RegistryInvalid(f"结构非法: {type(exc).__name__}: {exc}") from exc


def _parse_registry_payload(raw: bytes) -> tuple[Hold, ...]:
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise _RegistryInvalid(f"不是合法 JSON: {exc}") from exc
    if not isinstance(payload, Mapping):
        raise _RegistryInvalid("顶层不是对象")
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise _RegistryInvalid(f"schema_version 不是 {SCHEMA_VERSION}")
    entries = payload.get("holds")
    if not isinstance(entries, list):
        raise _RegistryInvalid("holds 不是列表")
    holds = tuple(_hold_from_json(item) for item in entries)
    ids = [hold.hold_id for hold in holds]
    if len(set(ids)) != len(ids):
        raise _RegistryInvalid("hold_id 重复")
    return holds


def _read_bytes(path: Path) -> bytes | None:
    """读登记原文；缺失返回 None，瞬时占用短退避重试，仍失败则上抛 ``OSError``。

    写方只做原子替换、从不删除文件；探测存在后才被人为删掉的，读时抛
    ``FileNotFoundError`` 并按不可读（全范围暂停）处理，偏保守。
    """
    if not path.exists():
        return None
    for delay in _READ_RETRY_DELAYS_S:
        try:
            return path.read_bytes()
        except PermissionError:
            _LOG.debug("人工停用登记被占用（写方替换中），%.2fs 后重读", delay, exc_info=True)
            _time.sleep(delay)
    return path.read_bytes()


def _load(path: Path) -> tuple[Hold, ...]:
    """读并解析；缺失为空表，不可读或结构非法抛 ``_RegistryInvalid``。"""
    try:
        raw = _read_bytes(path)
    except OSError as exc:
        raise _RegistryIOError(f"登记文件不可读: {type(exc).__name__}: {exc}") from exc
    return () if raw is None else _parse_registry(raw)


def _resolve(holds: tuple[Hold, ...], now: datetime) -> ActiveHolds:
    dispatcher: Hold | None = None
    tasks: dict[str, Hold] = {}
    for hold in holds:
        if not hold.is_active(now):
            continue
        if hold.scope == SCOPE_DISPATCHER:
            if dispatcher is not None:
                raise _RegistryInvalid("派发器同时存在多条有效登记")
            dispatcher = hold
        else:
            name = str(hold.task)
            if name in tasks:
                raise _RegistryInvalid(f"任务 {name} 同时存在多条有效登记")
            tasks[name] = hold
    return ActiveHolds(dispatcher=dispatcher, tasks=tasks)


def _unreadable(path: Path, error: str, now: datetime) -> ActiveHolds:
    try:
        since = datetime.fromtimestamp(path.stat().st_mtime, CN_TZ)
    except OSError:
        since = now
    return ActiveHolds(unreadable=True, error=error, unreadable_since=since)


def _aware_cn(value: datetime | None, name: str) -> datetime:
    if value is None:
        return now_cn()
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise HoldValidationError(ERROR_INVALID, f"{name} 必须是带时区的时刻")
    return value.astimezone(CN_TZ)


def active_holds(state_root: Path | str, now: datetime | None = None) -> ActiveHolds:
    """读回当前生效的登记（不走缓存）。读路径不创建任何文件或目录。"""
    moment = _aware_cn(now, "now")
    path = _holds_path(state_root)
    try:
        return _resolve(_load(path), moment)
    except _RegistryInvalid as exc:
        return _unreadable(path, str(exc), moment)


def submission_refusal(
    state_root: Path | str, task: str, spec: Mapping[str, Any], now: datetime | None = None
) -> tuple[str, str] | None:
    """该任务此刻能否经派发器以外的通道新提交一次；不能则返回 ``(拒绝码, 说明)``。

    任务条目优先于派发器条目；派发器暂停按范围判定（``scheduled_only`` 放行 ``minute``），
    登记不可读按全范围暂停拒绝，与派发器同口径。
    """
    holds = active_holds(state_root, now)
    held = holds.task_hold_ids().get(task)
    if held is not None:
        return REFUSAL_TASK_HOLD, f"任务人工停用中（{HOLD_DETAIL_PREFIX}{held}）"
    paused = holds.submission_pause(spec)
    if paused is not None:
        return REFUSAL_DISPATCHER_PAUSED, f"派发器人工暂停中（{paused}）"
    return None


def refuse_if_held(
    state_root: Path | str,
    task: str,
    spec: Mapping[str, Any],
    now: datetime | None,
    error: Callable[[str, str], Exception],
) -> None:
    """:func:`submission_refusal` 给出拒绝时抛 ``error(拒绝码, 说明)``。"""
    refusal = submission_refusal(state_root, task, spec, now)
    if refusal is not None:
        raise error(*refusal)


class HoldRegistryReader:
    """派发器每拍读取用：登记文件的 mtime 与大小未变时复用上次解析结果。

    到期判定每次按传入时刻重算，缓存的只是解析后的条目，不会让到期条目延迟失效。
    """

    def __init__(self, state_root: Path | str) -> None:
        self._path = _holds_path(state_root)
        self._signature: tuple[int, int] | None = None
        self._cached: tuple[Hold, ...] | str = ()

    def active(self, now: datetime | None = None) -> ActiveHolds:
        moment = _aware_cn(now, "now")
        try:
            stat = self._path.stat()
        except FileNotFoundError:
            self._signature, self._cached = None, ()
            return ActiveHolds()
        except OSError as exc:
            self._signature = None
            return _unreadable(self._path, f"登记文件不可读: {type(exc).__name__}: {exc}", moment)
        signature = (stat.st_mtime_ns, stat.st_size)
        if signature != self._signature:
            try:
                self._cached = _load(self._path)
            except _RegistryIOError as exc:
                # I/O 失败（如杀软短暂占住刚替换的文件）不缓存：文件可能不再改动，
                # 若记住签名，之后每一拍都会沿用这次失败，「恢复派发」永不生效。
                self._signature = None
                return _unreadable(self._path, str(exc), moment)
            except _RegistryInvalid as exc:
                self._cached = str(exc)
            self._signature = signature
        if isinstance(self._cached, str):
            return _unreadable(self._path, self._cached, moment)
        try:
            return _resolve(self._cached, moment)
        except _RegistryInvalid as exc:
            return _unreadable(self._path, str(exc), moment)


def _local_operator() -> str:
    try:
        return getpass.getuser() or "unknown"
    except (OSError, KeyError, ImportError):
        # 本机用户名不可得不应挡住紧急暂停，留痕为 unknown。
        _LOG.warning("本机用户名不可得，人工停用登记的 operator 记为 unknown", exc_info=True)
        return "unknown"


def _clean(value: Any, name: str, *, limit: int | None = None) -> str:
    text = value.strip() if isinstance(value, str) else ""
    if not text:
        raise HoldValidationError(ERROR_INVALID, f"缺少必填字段: {name}")
    if limit is not None and len(text) > limit:
        raise HoldValidationError(ERROR_INVALID, f"{name} 超过 {limit} 字")
    return text


def _load_for_write(path: Path) -> tuple[Hold, ...]:
    try:
        return _load(path)
    except _RegistryInvalid as exc:
        raise HoldRegistryUnreadableError(
            ERROR_UNREADABLE, f"人工停用登记不可读，拒绝覆盖，须人工核对后修复或删除 {path}: {exc}"
        ) from exc


def _write(path: Path, holds: list[Hold]) -> None:
    atomic_write_json(
        path,
        {"schema_version": SCHEMA_VERSION, "holds": [hold.to_json() for hold in holds]},
        durable=True,
    )


def _append_history(state_root: Path | str, event: str, hold: Hold, at: datetime) -> None:
    """追加一条历史并 fsync；写失败抛 ``OSError``，由调用方决定如何处置。"""
    path = Path(state_root) / HISTORY_FILE
    line = json.dumps(
        {"event": event, "at": at.isoformat(), **hold.to_json()},
        ensure_ascii=False,
        allow_nan=False,
    )
    with open(path, "a", encoding="utf-8", newline="\n") as handle:
        handle.write(line + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def _journal(state_root: Path | str, event: str, hold: Hold, at: datetime) -> None:
    """写入与撤销路径的历史留痕：登记本身已落盘，历史写失败不回滚，只记错误日志。"""
    try:
        _append_history(state_root, event, hold, at)
    except OSError:
        _LOG.error(
            "人工停用登记历史追加失败（登记已生效）: %s %s", event, hold.hold_id, exc_info=True
        )


def _locked(state_root: Path | str):
    lock = Path(state_root) / LOCK_FILE
    lock.parent.mkdir(parents=True, exist_ok=True)
    return exclusive_file_lock(lock)


def place_hold(
    state_root: Path | str,
    *,
    scope: str,
    reason: str,
    expires_at: datetime,
    task: str | None = None,
    pause_range: str | None = None,
    operator: str | None = None,
    web_user: str | None = None,
    supersede: bool = False,
    now: datetime | None = None,
) -> Hold:
    """登记一条人工停用。

    同一对象（派发器，或同一任务）同时只允许一条有效登记：已有有效条目时抛
    :class:`HoldConflictError`；``supersede=True`` 则在同一把锁内把旧条目结转为
    ``superseded`` 并写入新条目，用于「延长须重新提交并填写原因」。

    Raises:
        HoldValidationError: 范围、原因、到期时刻不合法，或超过到期上限。
        HoldConflictError: 同一对象已有有效登记。
        HoldRegistryUnreadableError: 现有登记文件不可读，拒绝覆盖。
    """
    created_at = _aware_cn(now, "now").replace(microsecond=0)
    if scope == SCOPE_DISPATCHER:
        if pause_range not in {RANGE_SCHEDULED_ONLY, RANGE_ALL}:
            raise HoldValidationError(
                ERROR_INVALID, f"派发器暂停须显式选择范围 {RANGE_SCHEDULED_ONLY}/{RANGE_ALL}"
            )
        if task is not None:
            raise HoldValidationError(ERROR_INVALID, "派发器登记不得带 task")
        limit = MAX_DISPATCHER_HOLD
    elif scope == SCOPE_TASK:
        if pause_range is not None:
            raise HoldValidationError(ERROR_INVALID, "任务登记不得带 pause_range")
        task = _clean(task, "task")
        limit = MAX_TASK_HOLD
    else:
        raise HoldValidationError(ERROR_INVALID, f"未知 scope: {scope!r}")
    reason = _clean(reason, "reason", limit=REASON_MAX_CHARS)
    if not isinstance(expires_at, datetime) or expires_at.tzinfo is None:
        raise HoldValidationError(ERROR_EXPIRY_INVALID, "expires_at 必须是带时区的时刻")
    expires = expires_at.astimezone(CN_TZ).replace(microsecond=0)
    if expires <= created_at:
        raise HoldValidationError(ERROR_EXPIRY_INVALID, "expires_at 必须晚于当前时刻")
    if expires - created_at > limit:
        raise HoldValidationError(
            ERROR_EXPIRY_TOO_LONG,
            f"到期时刻超过上限 {limit}（{scope}）：{expires.isoformat()}",
        )
    resolved_operator = _clean(operator, "operator") if operator is not None else _local_operator()
    resolved_web_user = None if web_user is None else _clean(web_user, "web_user")
    hold = Hold(
        hold_id=f"{created_at:%Y%m%d%H%M%S}-{uuid.uuid4().hex[:8]}",
        scope=scope,
        pause_range=pause_range,
        task=task,
        operator=resolved_operator,
        web_user=resolved_web_user,
        reason=reason,
        created_at=created_at,
        expires_at=expires,
    )
    path = _holds_path(state_root)
    with _locked(state_root):
        current = list(_load_for_write(path))
        clash = [
            item for item in current if item.target == hold.target and item.is_active(created_at)
        ]
        if clash and not supersede:
            raise HoldConflictError(
                ERROR_CONFLICT,
                f"{hold.target} 已有有效登记 {clash[0].hold_id}（到期 {clash[0].expires_at.isoformat()}）",
            )
        superseded = [
            replace(
                item, released_at=created_at, released_by=resolved_web_user or resolved_operator
            )
            for item in clash
        ]
        clash_ids = {item.hold_id for item in clash}
        _write(path, [item for item in current if item.hold_id not in clash_ids] + [hold])
        for item in superseded:
            _journal(state_root, "superseded", item, created_at)
        _journal(state_root, "placed", hold, created_at)
    return hold


def release_hold(
    state_root: Path | str,
    hold_id: str,
    *,
    released_by: str,
    now: datetime | None = None,
) -> Hold:
    """撤销一条当前登记（恢复派发或启用任务）；已到期未结转的条目同样可撤销。

    Raises:
        HoldNotFoundError: 当前登记里没有该编号。
        HoldRegistryUnreadableError: 现有登记文件不可读，拒绝覆盖。
    """
    released_at = _aware_cn(now, "now").replace(microsecond=0)
    who = _clean(released_by, "released_by")
    path = _holds_path(state_root)
    with _locked(state_root):
        current = list(_load_for_write(path))
        found = [item for item in current if item.hold_id == hold_id and item.released_at is None]
        if not found:
            raise HoldNotFoundError(ERROR_NOT_FOUND, f"当前登记中没有 {hold_id}")
        released = replace(found[0], released_at=released_at, released_by=who)
        _write(path, [item for item in current if item.hold_id != hold_id])
        _journal(state_root, "released", released, released_at)
    return released


def collect_expired(state_root: Path | str, now: datetime | None = None) -> list[Hold]:
    """把已到期且未撤销的条目从当前登记结转到历史，并返回这些条目。

    供哨兵调用以发出「人工停用已到期并恢复」：条目只会被结转一次，所以告警也只会
    发一次。没有到期条目时不取锁、不写盘。登记不可读时抛
    :class:`HoldRegistryUnreadableError`，由调用方按不可读告警。

    先追加 ``expired`` 历史、成功的才从当前登记移出；历史写失败的条目留在登记里
    （已到期，不再生效），下一轮重试，告警随之补发。若历史已写而登记写失败，下一轮会
    再写一条同编号历史，哨兵按编号永久去重，不会重复告警。
    """
    moment = _aware_cn(now, "now")
    path = _holds_path(state_root)

    def expired(holds: tuple[Hold, ...] | list[Hold]) -> list[Hold]:
        return [item for item in holds if item.released_at is None and moment >= item.expires_at]

    if not expired(_load_for_write(path)):
        return []
    with _locked(state_root):
        current = list(_load_for_write(path))
        done: list[Hold] = []
        for item in expired(current):
            try:
                _append_history(state_root, "expired", item, moment)
            except OSError:
                # 历史未落盘就不移出登记：条目已到期不再生效，下一轮重试并补发告警。
                _LOG.error(
                    "人工停用到期历史追加失败，条目保留待重试: %s", item.hold_id, exc_info=True
                )
            else:
                done.append(item)
        if not done:
            return []
        done_ids = {item.hold_id for item in done}
        _write(path, [item for item in current if item.hold_id not in done_ids])
    return done


def read_history(state_root: Path | str, limit: int = 50) -> list[dict[str, Any]]:
    """最近 ``limit`` 条历史（旧 → 新）；文件缺失返回空表，坏行跳过。"""
    path = Path(state_root) / HISTORY_FILE
    if not path.exists():
        return []
    with open(path, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        handle.seek(max(0, size - _HISTORY_TAIL_BYTES))
        tail = handle.read()
    lines = tail.decode("utf-8", errors="replace").splitlines()
    if size > _HISTORY_TAIL_BYTES:
        lines = lines[1:]  # 首行可能被截断
    records: list[dict[str, Any]] = []
    for line in lines:
        try:
            record = json.loads(line)
        except ValueError:
            _LOG.debug("人工停用登记历史含不可解析行，已跳过: %r", line[:200])
            continue
        if isinstance(record, dict):
            records.append(record)
    return records[-max(0, limit) :] if limit > 0 else []
