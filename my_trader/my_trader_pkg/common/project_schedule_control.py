"""调度控制面的进程互斥、外部操作意图及旧锁只读诊断。"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import stat
import threading
from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
from time import monotonic, sleep
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.audit import exclusive_file_lock
from my_trader_pkg.common.proc_util import pid_liveness
from my_trader_pkg.common.project_schedule import (
    ACCEPTED_UNVERIFIED,
    completion_evidence,
    completion_evidence_state,
    submitted_slot_state,
)
from my_trader_pkg.common.project_schedule_rpc import SubmissionUnavailable, requests
from my_trader_pkg.common.singleflight import proc_create_time
from my_trader_pkg.common.unknown import is_unknown

_LOCK = "project_scheduler_registration.lock"
_OWNER_LOCK = "project_scheduler_registration.owner.lock"
_CONTROL = "project_scheduler_control.json"
_UPDATE = "project_scheduler_update.json"
_RECEIPT = "project_scheduler_registration.json"
_PROTOCOL = "project-scheduler-control-v1"
_TERMINAL = {
    "registration_confirmed",
    "registration_unregistered",
    "untracked_task_submission_acknowledged",
}
_MUTATING = {"registration_mutating", "untracked_task_submitting"}
#: 控制日志处于这些阶段即注册或未跟踪提交尚未确认，派发被围栏；只读展示可引用。
MUTATING_PHASES = frozenset(_MUTATING)
if TYPE_CHECKING:
    from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock

_LOG = logging.getLogger(__name__)
HOST_OWNER_LOCK = "project_scheduler_host.owner.lock"
SUBMISSION_LOCK_WAIT = "waiting: 注册/提交锁不可得，本轮未认领"


def _read_bytes(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        _LOG.debug("调度控制文件不存在：%s", path)
    return None


def _json_object(raw: bytes) -> dict[str, Any]:
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError("调度控制文件不是对象")
    return value


def _read_json(path: Path) -> dict[str, Any] | None:
    raw = _read_bytes(path)
    return None if raw is None else _json_object(raw)


def _valid_token(value: Any) -> bool:
    return (
        isinstance(value, str) and len(value) == 32 and all(c in "0123456789abcdef" for c in value)
    )


def _marker_id(raw: bytes) -> str | None:
    try:
        marker = _json_object(raw)
    except ValueError:
        _LOG.debug("调度控制标记不是可核对象")
        marker = None
    if marker is None:
        return None
    marker_id = marker.get("marker_id")
    if marker.get("protocol") == _PROTOCOL and _valid_token(marker_id):
        return str(marker_id)
    return None


def _legacy_owner(raw: bytes) -> tuple[int, int] | None:
    fields = raw.split()
    if len(fields) != 2 or any(len(item) > 12 or not item.isdigit() for item in fields):
        return None
    pid, wall_seconds = map(int, fields)
    if 0 < pid < 2**32 and wall_seconds > 0:
        return pid, wall_seconds
    return None


def _pid_identity(raw: bytes) -> tuple[int, int, float | None] | None:
    parts = raw.split()
    marker = _legacy_owner(b" ".join(parts[:2]))
    if marker is None or len(parts) not in (2, 3):
        return None
    created = None
    if len(parts) == 3 and parts[2] != b"unknown":
        if not re.fullmatch(rb"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?", parts[2]):
            return None
        created = float(parts[2])
        if not math.isfinite(created) or created <= 0:
            return None
    return *marker, created


def registration_owner(state: Path) -> tuple[int, int, float | None] | None:
    """前两字段是 PID 和认领墙钟秒；新锁另存进程创建时刻。"""
    raw = _read_bytes(state / _LOCK)
    return None if raw is None else _pid_identity(raw)


def registration_owner_gone(state: Path, owner_token: str) -> bool:
    from my_trader_pkg.common import proc_util, singleflight

    owner = registration_owner(state)
    if owner is None or str(owner[0]) != owner_token:
        return False
    pid, _, recorded_start = owner
    life = proc_util.pid_liveness(pid)
    if life is proc_util.ProcessLiveness.EXITED:
        return True
    # 认领墙钟会校回，不能替代进程出生证明；旧锁的 PID 仍存在时保留围栏。
    if life is not proc_util.ProcessLiveness.ALIVE or recorded_start is None:
        return False
    current_start = singleflight.proc_create_time(pid)
    if is_unknown(current_start) or not math.isfinite(current_start) or current_start <= 0:
        return False
    return abs(current_start - recorded_start) >= singleflight.CREATE_TIME_TOL_S


def require_recovery_effects_drained(state: Path, *, owner_proven_dead: bool = False) -> None:
    """只有原注册及持久 Windows 请求均已排空才可从残锁或停摆恢复。

    ``owner_proven_dead=True`` 只放开一类：**执行已结束、根进程确已退出**的 unknown 槽
    （``runner_orphaned_before_terminal_transition``，靠人工结清工具收口）。这类槽已无
    执行者，把锁一起锁住会让唯一能结清它们的工具也拿不到锁（2026-12-02 1.0.76 现场
    死锁）。仍在跑/已提交的包装执行、未获终态回执的 Windows 请求、未终态的注册事务
    一律照旧拦截 —— 别的存活/不可证属主仍走默认口径。
    """
    from my_trader_pkg.common.project_schedule_rpc import active_claims_read_only

    try:
        _require_no_pending_effect(state)
        _require_terminal_update(state)
        receipt = _read_json(state / _RECEIPT)
        path = state / "data/project_schedule.sqlite"
        if receipt is not None and receipt.get("registration_state") != "committed":
            raise SubmissionUnavailable("原登记仍未提交或身份不可核")
        wrappers = receipt.get("wrapper_arguments", {}) if receipt else {}
        if not isinstance(wrappers, dict):
            raise SubmissionUnavailable("原包装任务登记不可核")
        try:
            mode = path.stat().st_mode
        except FileNotFoundError as exc:
            if receipt and receipt.get("tasks"):
                raise SubmissionUnavailable("原任务的 Windows 操作账本缺失") from exc
        else:
            if not stat.S_ISREG(mode):
                raise SubmissionUnavailable("原任务的 Windows 操作账本不可核")
            if active_claims_read_only(
                path,
                wrappers,
                registration=True,
                guard_missing_wrappers=True,
                owner_proven_dead=owner_proven_dead,
            ):
                raise SubmissionUnavailable("Windows 请求、包装执行或派发认领尚未终态")
    except (ValueError, OSError, sqlite3.Error) as exc:
        raise SubmissionUnavailable("注册或 Windows 操作终态不可核") from exc


#: 本进程内「已取得、尚未走完 release」的注册锁计数；仅用来区分「本进程正在持锁」与
#: 「锁文件写着本进程 pid 却无人持有」（自持残留）。键是锁文件路径，进程退出即清空。
_LOCAL_HOLDS: dict[str, int] = {}
#: 串行化本进程内的「自持残留核验 + 占坑 + 计数」，避免把另一线程刚占到的锁当残留释放。
_CLAIM_MUTEX = threading.Lock()


def _new_claim_lock(path: Path) -> tuple[SingleFlightPidLock, Callable[[], None]]:
    """构造带本进程持有计数的注册锁，并返回「记一次持有」的函数。

    基类在调用时从模块属性解析，保留测试对 ``singleflight_lock.SingleFlightPidLock`` 的
    替换面；释放仍委托官方 ``release``，只是顺带扣减持有计数。
    """
    from my_trader_pkg.common.singleflight_lock import SingleFlightPidLock as _BaseLock

    class _HeldCountingLock(_BaseLock):
        """:data:`_LOCAL_HOLDS` 的记账壳；删除失败留下的文件由下一次占坑当自持残留处理。"""

        def __init__(self, lock_path: Path) -> None:
            super().__init__(lock_path, owner_content="pid_identity")
            self._counted = False

        def mark_held(self) -> None:
            key = str(self.path)
            _LOCAL_HOLDS[key] = _LOCAL_HOLDS.get(key, 0) + 1
            self._counted = True

        def release(self, fd: int | None = None) -> None:
            try:
                super().release(fd)
            finally:
                # 先完成（或放弃）删除，再扣减：删除失败留下的文件由下一次占坑处理。
                if self._counted:
                    self._counted = False
                    key = str(self.path)
                    left = _LOCAL_HOLDS.get(key, 1) - 1
                    if left > 0:
                        _LOCAL_HOLDS[key] = left
                    else:
                        _LOCAL_HOLDS.pop(key, None)

    lock = _HeldCountingLock(path)
    return lock, lock.mark_held


def _dead_holder_takeover_ready(state: Path) -> None:
    """死属主接管前：仍拦真实未决外部动作，只放开「已结束待人工结清」的 unknown 槽。

    2026-12-02 1.0.76 现场（``project_scheduler_registration.lock`` 内容
    ``27544 1796201885 1796201424.475616``，pid 27544 已死 11 分钟）：当日两个
    ``runner_orphaned_before_terminal_transition`` 槽让原接管路径一直
    ``require_recovery_effects_drained`` 失败 ⇒ 死属主的锁永不接管，心跳停在
    ``waiting: 注册/提交锁不可得``；唯一能结清这些槽的结清工具也要拿同一把提交锁，
    闭环。现场人工删除锁后下一拍立即恢复派发，证明死属主不是并发写者。

    放开面严格限定为「执行已结束且根进程确已退出」的 unknown 槽（判据在
    ``project_schedule_fence.active_claims``）。存活属主与判活不可证仍不走本函数。
    """
    require_recovery_effects_drained(state, owner_proven_dead=True)


def _release_self_leaked_lock(state: Path, lock: SingleFlightPidLock) -> bool:
    """锁属主是本进程自身（pid 与进程创建时刻都吻合），而本进程内无人持有时，走官方释放。

    2026-11-28 08:38 生产：宿主自己持有注册锁，主线程却在主循环睡眠，之后永远「waiting:
    注册/提交锁不可得」。别的存活进程持锁、pid 复用的旧锁、创建时刻读不回的旧形态一律不
    在此处理，仍由原判活路径 fail-closed 拒绝。调用方须已持有 ``_CLAIM_MUTEX`` 与属主围栏。
    """
    from my_trader_pkg.common import singleflight

    if _LOCAL_HOLDS.get(str(lock.path), 0) > 0:
        return False
    owner = registration_owner(state)
    if owner is None or owner[0] != os.getpid() or owner[2] is None:
        return False
    current_start = singleflight.proc_create_time(os.getpid())
    if is_unknown(current_start) or abs(current_start - owner[2]) >= singleflight.CREATE_TIME_TOL_S:
        return False
    lock.release()
    if lock.path.exists():
        _LOG.error("本进程自持的注册锁残留释放失败，保留围栏: %s", lock.path)
        return False
    _LOG.warning(
        "本进程自持的注册锁残留（认领于 %s，本进程内无任何持有者），已按官方路径释放: %s",
        owner[1],
        lock.path,
    )
    return True


def _release_empty_placeholder(state: Path, lock: SingleFlightPidLock) -> bool:
    """注册锁是 0 字节空占位残留时删除它（SCH-N30，#11381 未覆盖项 3）。

    占坑方 O_EXCL 建出锁后写属主失败或写前退出，会留下 0 字节文件，属主读回为空串，
    原判活路径对它恒判「不可证死」而永久拒绝。注册锁的写入方（``claim_registration_lock``
    与 ``_claim_marker``）都在属主围栏内写，围栏是 OS 独占锁、进程退出由内核释放；本进程
    内另有 ``_CLAIM_MUTEX`` 串行。调用方已持有两者，故此刻不可能有占坑方正在写属主，
    0 字节文件只能是残留。只认严格 0 字节：空白、不可解析或 stat 失败一律不动，交原路径
    失败闭合。0 字节也可能是掉电丢了内容的真锁，所以与死属主同样先要求原注册及
    Windows 请求已排空；删除被拒（Windows 上仍有句柄占用）即保留围栏。只删这一个锁文件。
    """
    size: int | None = None
    try:
        size = lock.path.stat().st_size
    except FileNotFoundError as exc:
        # 锁文件已不存在：既无空占位也无残留可清，交回原占坑路径。
        _LOG.debug("注册锁 stat 遇文件不存在，按无残留处理: %s", exc)
    except OSError:
        _LOG.warning("注册锁 stat 失败，无法核实是否空占位，保留围栏: %s", lock.path, exc_info=True)
    if size != 0:
        return False
    require_recovery_effects_drained(state)
    if not lock.break_stale():
        _LOG.warning("注册锁空占位删除失败（可能仍有句柄占用），保留围栏: %s", lock.path)
        return False
    _LOG.warning(
        "注册锁为 0 字节空占位残留（占坑方写属主失败或写前退出，属主围栏内无人在写），"
        "已删除后重新占坑: %s",
        lock.path,
    )
    return True


def claim_registration_lock(state: Path, *, wait_s: float = 0):
    """注册和派发共用单飞锁；确认死残留自动破锁接管，否则拒绝。判活 fail-closed: 属主 pid 读不回/非数字/探测失败(Unknown)一律按活，绝不破锁。

    属主是本进程自身且进程内无人持有（自持残留）时，先按官方释放路径清掉再占坑；
    别的存活进程持锁仍拒绝。占坑成功后任何后续异常都会释放，不留自持残留。
    占坑方写属主失败留下的 0 字节空占位，在属主围栏内同样自愈（见 ``_release_empty_placeholder``）。

    死属主（pid 不存在，或 pid 已被别的进程复用）**立即接管**，不受锁龄约束，也不再
    要求账本活动调用排空 —— 后者会把「死属主 + 当日未结清 unknown 槽」锁成永久停摆
    （见 :func:`_dead_holder_takeover_ready`）。存活属主（含判活不可证）仍按原路径拒绝。
    """
    lock, mark_held = _new_claim_lock(state / "project_scheduler_registration.lock")

    def holder_dead() -> bool:
        owner = lock.owner_token()
        if is_unknown(owner) or not registration_owner_gone(state, owner):
            return False
        _dead_holder_takeover_ready(state)
        _LOG.warning(
            "注册锁属主 pid=%s 已确认不存在，立即接管（不受锁龄与账本槽位阻塞）: %s",
            owner,
            lock.path,
        )
        return True

    deadline = monotonic() + wait_s
    descriptor = None
    try:
        with _CLAIM_MUTEX, registration_owner_gate(state, wait_s=wait_s):
            _release_self_leaked_lock(state, lock)
            _release_empty_placeholder(state, lock)
            descriptor = lock.acquire_blocking(
                wait_s=max(0, deadline - monotonic()),
                poll_s=min(0.05, wait_s),
                holder_dead=holder_dead,
                retry_immediately_after_break=True,
                clock=monotonic,
            )
            if descriptor is not None:
                mark_held()
    except BaseException:
        # 占坑之后属主围栏退出等环节失败时，调用方拿不到 lock，必须在此释放。
        if descriptor is not None:
            lock.release(descriptor)
        raise
    if descriptor is None:
        raise SubmissionUnavailable("已有提交/注册事务或未核残留，拒绝并发修改；须先核原进程终态")
    return lock, descriptor


def _claim_marker(state: Path) -> str:
    path = state / _LOCK
    raw = _read_bytes(path)
    if raw is not None and not raw.strip():
        # 失败的首启/升级预检可能只留下 exclusive_file_lock 的 0 字节占位文件；
        # 本函数在 registration_owner_gate 内调用，无并发 claimant，可安全清掉占位。
        path.unlink()
        raw = None
    old_id = None if raw is None else _marker_id(raw)
    if raw is not None and old_id is None:
        raise SubmissionUnavailable("旧版或不可核的注册锁，须核原进程与 Windows 调用终态")
    _require_no_pending_effect(state)
    if old_id is not None:
        # 稳定锁已独占当前协议。旧入口在目标存在时也无法通过 O_EXCL。
        _require_terminal_update(state)
        _remove_marker(path, old_id)
    marker_id = uuid4().hex
    try:
        atomic_write_json(
            path,
            {"protocol": _PROTOCOL, "marker_id": marker_id, "owner_pid": os.getpid()},
            durable=True,
            overwrite=False,
        )
    except FileExistsError as exc:
        raise SubmissionUnavailable("旧进程已取得注册锁，须核原进程与 Windows 调用终态") from exc
    # 旧进程可能在本轮原子占位之前完成或中断。持有两道围栏后再查其日志。
    _require_terminal_update(state)
    return marker_id


def _require_terminal_update(state: Path) -> None:
    update = _read_json(state / _UPDATE)
    if update is None or update.get("phase") in ("committed", "restored"):
        return
    if update.get("phase") == "unregistered":
        effect = _read_json(state / _CONTROL)
        if (
            effect is not None
            and _effect_state(effect) == "registration_unregistered"
            and _unregistration_confirmed(state, effect, update)
        ):
            return
    raise SubmissionUnavailable("登记事务日志缺少完整提交、恢复或注销终态")


def _remove_marker(path: Path, marker_id: str) -> None:
    raw = _read_bytes(path)
    if raw is None or _marker_id(raw) != marker_id:
        raise SubmissionUnavailable("调度注册锁身份已变化")
    path.unlink()


def _effect_state(record: dict[str, Any]) -> str:
    phase = record.get("phase")
    owner = record.get("owner_pid")
    if (
        record.get("protocol") != _PROTOCOL
        or not _valid_token(record.get("marker_id"))
        or not _valid_token(record.get("control_nonce"))
        or type(owner) is not int
        or not 0 < owner < 2**32
        or not isinstance(phase, str)
        or phase not in _TERMINAL | _MUTATING
    ):
        raise ValueError("调度控制日志格式或协议身份不匹配")
    if phase.startswith("untracked_task") and not (
        isinstance(record.get("task"), str) and record["task"]
    ):
        raise ValueError("调度控制日志缺少任务身份")
    return phase


def _require_no_pending_effect(state: Path) -> None:
    effect = _read_json(state / _CONTROL)
    if effect is not None and _effect_state(effect) in _MUTATING:
        raise SubmissionUnavailable("存在未确认的 Windows 注册或提交操作，须核原操作终态")


def _canonical_targets(names: Sequence[str]) -> list[str]:
    if (
        isinstance(names, str)
        or not names
        or any(not isinstance(name, str) or not name.strip() or "\x00" in name for name in names)
    ):
        raise ValueError("注销须绑定非空的实际任务名称集合")
    if len({name.casefold() for name in names}) != len(names):
        raise ValueError("注销目标含重复任务名称")
    return sorted(names)


def unregister_targets_sha256(names: Sequence[str]) -> str:
    """保留物理任务名原字面值，使用同一顺序无关摘要绑定注销证据。"""
    encoded = json.dumps(
        _canonical_targets(names), ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


class ProjectControlGuard:
    """仅在当前进程持有稳定 OS 锁的上下文内推进本次外部操作。"""

    def __init__(self, state: Path, marker_id: str) -> None:
        self._state = state
        self._marker_id = marker_id
        self._pid = os.getpid()
        self._active = True
        self._effect: dict[str, Any] | None = None

    def _check_owner(self) -> None:
        if not self._active or self._pid != os.getpid():
            raise SubmissionUnavailable("进程未持有本次调度控制锁")

    def _begin(self, phase: str, **binding: Any) -> str:
        self._check_owner()
        if self._effect is not None:
            raise SubmissionUnavailable("本次控制锁内仍有未确认的外部操作")
        nonce = uuid4().hex
        started = proc_create_time(self._pid)
        record = {
            "protocol": _PROTOCOL,
            "marker_id": self._marker_id,
            "control_nonce": nonce,
            "owner_pid": self._pid,
            "owner_created_at": None if is_unknown(started) else started,
            "phase": phase,
            **binding,
        }
        atomic_write_json(self._state / _CONTROL, record, durable=True)
        self._effect = record
        return nonce

    def _pending(self, phase: str) -> dict[str, Any]:
        self._check_owner()
        stored = _read_json(self._state / _CONTROL)
        if stored is None or stored != self._effect or _effect_state(stored) != phase:
            raise SubmissionUnavailable("外部操作日志与本次控制锁不一致")
        return stored

    def _confirm(self, record: dict[str, Any], phase: str) -> None:
        atomic_write_json(self._state / _CONTROL, {**record, "phase": phase}, durable=True)
        self._effect = None

    def begin_registration(
        self,
        prior_registration_id: str | None,
        *,
        operation: Literal["register", "unregister"] = "register",
        unregister_targets: Sequence[str] = (),
    ) -> str:
        """首个注册变更之前落意图；注销额外绑定当前登记及物理目标。"""
        if operation == "unregister":
            self._check_owner()
            targets = _canonical_targets(unregister_targets)
            receipt = _read_json(self._state / _RECEIPT)
            if (
                not isinstance(prior_registration_id, str)
                or not prior_registration_id
                or receipt is None
                or receipt.get("registration_state") != "committed"
                or receipt.get("registration_id") != prior_registration_id
            ):
                raise SubmissionUnavailable("注销缺少已提交的原登记身份")
            return self._begin(
                "registration_mutating",
                operation=operation,
                prior_registration_id=prior_registration_id,
                unregister_targets=targets,
                unregister_targets_sha256=unregister_targets_sha256(targets),
            )
        if operation != "register" or unregister_targets:
            raise ValueError("只有注销可绑定注销目标")
        return self._begin(
            "registration_mutating",
            operation=operation,
            prior_registration_id=prior_registration_id,
        )

    def confirm_registration(self) -> None:
        """核验同轮登记、注销或恢复的事务终态。"""
        record = self._pending("registration_mutating")
        update = _read_json(self._state / _UPDATE)
        if update is not None and update.get("phase") == "unregistered":
            if not _unregistration_confirmed(self._state, record, update):
                raise SubmissionUnavailable("本次注销须核对原登记、完整目标围栏及实际缺失")
            self._confirm(record, "registration_unregistered")
            return
        receipt = _read_json(self._state / _RECEIPT)
        if not _registration_confirmed(record, update, receipt):
            raise SubmissionUnavailable("本次注册、事务终态与登记收据未匹配")
        self._confirm(record, "registration_confirmed")

    def begin_untracked_task(self, task: str) -> None:
        """为尚未使用逐任务持久收据的 Windows 提交保留全局未决证据。"""
        if not task:
            raise ValueError("Windows 提交缺少任务名")
        self._begin("untracked_task_submitting", task=task)

    def acknowledge_untracked_task_submission(self) -> None:
        """保留同次 Windows 提交的 ACK，业务启动与退出由其自身合同核对。"""
        record = self._pending("untracked_task_submitting")
        self._confirm(record, "untracked_task_submission_acknowledged")

    def _release(self) -> None:
        self._active = False
        try:
            _require_no_pending_effect(self._state)
            _remove_marker(self._state / _LOCK, self._marker_id)
        except (OSError, SubmissionUnavailable, ValueError) as exc:
            _LOG.warning("保留调度注册锁原标记：%s", exc)


def _registration_confirmed(
    record: dict[str, Any], update: dict[str, Any] | None, receipt: dict[str, Any] | None
) -> bool:
    if (
        update is None
        or update.get("control_nonce") != record["control_nonce"]
        or update.get("owner_pid") != record["owner_pid"]
        or "result_registration_id" not in update
    ):
        return False
    phase = update.get("phase")
    result_id = update["result_registration_id"]
    if phase == "restored" and result_id != record["prior_registration_id"]:
        return False
    if phase == "committed" and record.get("operation") == "unregister":
        return False
    if receipt is None:
        return phase == "restored" and result_id is None
    return (
        phase in ("committed", "restored")
        and isinstance(result_id, str)
        and bool(result_id)
        and receipt.get("registration_state") == "committed"
        and receipt.get("registration_id") == result_id
    )


def _unregistration_confirmed(state: Path, record: dict[str, Any], update: dict[str, Any]) -> bool:
    prior_id = record.get("prior_registration_id")
    targets = record.get("unregister_targets")
    digest = record.get("unregister_targets_sha256")
    if (
        record.get("operation") != "unregister"
        or update.get("operation") != "unregister"
        or update.get("control_nonce") != record["control_nonce"]
        or update.get("owner_pid") != record["owner_pid"]
        or not isinstance(prior_id, str)
        or not prior_id
        or update.get("original_registration_id") != prior_id
        or "result_registration_id" not in update
        or update["result_registration_id"] is not None
        or not isinstance(targets, list)
        or update.get("unregister_targets_sha256") != digest
    ):
        return False
    targets_ok = True
    try:
        if unregister_targets_sha256(targets) != digest:
            return False
        for field in ("fenced_quiet_tasks", "absent_tasks"):
            observed = update.get(field)
            if not isinstance(observed, list) or _canonical_targets(observed) != targets:
                return False
    except ValueError:
        _LOG.debug("注销目标摘要不可核")
        targets_ok = False
    if not targets_ok:
        return False
    try:
        (state / _RECEIPT).lstat()
    except FileNotFoundError:
        return True
    return False


@contextmanager
def registration_owner_gate(state: Path, *, wait_s: float = 0) -> Iterator[None]:
    """串行认领及残锁核验，进程退出时由内核移交所有权。"""
    deadline = monotonic() + wait_s
    with ExitStack() as stack:
        while True:
            try:
                stack.enter_context(exclusive_file_lock(state / _OWNER_LOCK, blocking=False))
            except (BlockingIOError, PermissionError) as exc:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise SubmissionUnavailable("调度控制锁正在使用或不可访问") from exc
                sleep(min(0.05, remaining))
            else:
                break
        yield


# 旧版外部操作协议的恢复入口，与现行注册共用所有者围栏。
@contextmanager
def claim_project_control(state: Path, *, wait_s: float = 0) -> Iterator[ProjectControlGuard]:
    """稳定锁随进程退出释放；外部操作意图另外保留，直到获得明确确认。"""
    with registration_owner_gate(state, wait_s=wait_s):
        try:
            marker_id = _claim_marker(state)
        except ValueError as exc:
            raise SubmissionUnavailable("调度控制日志不可核实") from exc
        guard = ProjectControlGuard(state, marker_id)
        try:
            yield guard
        finally:
            guard._release()


def _slot_record(raw: Any) -> dict[str, Any]:
    """账本 detail 只读解析；坏行返回空对象，由证据判据显式判不通过。"""
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        value = {}
    return value if isinstance(value, dict) else {}


def diagnose_project_control(
    state: Path, *, runner_required: Callable[[str], bool] | None = None
) -> dict[str, Any]:
    """仅观测文件、进程和账本；进程退出及只读登记结果无法证明 RPC 排空。

    ``completed_unproven`` 为只读分类：已写 completed 但完成证据不齐全的行
    （历史六键形状记 ``unproven_legacy``，其余记 ``absent``）。``accepted_unverified``
    仅在提供 ``runner_required`` 时列出「无 runner 且长期 submitted」的槽位。
    本函数不写账本、不建表、不回填历史。
    """
    diagnostics: dict[str, Any] = {
        "lock": {"state": "absent"},
        "rpc_drained": "unverified",
        "completed_unproven": [],
        "accepted_unverified": [],
    }
    try:
        raw = _read_bytes(state / _LOCK)
        if raw is not None:
            marker_id = _marker_id(raw)
            identity = _pid_identity(raw)
            lock: dict[str, Any] = {
                "state": "unknown",
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
            if marker_id is not None:
                lock.update(state="current_protocol", marker_id=marker_id)
            elif identity is not None:
                pid, wall_seconds, created = identity
                lock.update(
                    state="legacy" if len(raw.split()) == 2 else "pid_identity",
                    owner_pid=pid,
                    lock_wall_seconds=wall_seconds,
                    pid_liveness=pid_liveness(pid).value,
                )
                if created is not None:
                    lock["owner_created_at"] = created
            diagnostics["lock"] = lock
    except OSError:
        diagnostics["lock"] = {"state": "unreadable"}
    for key, name, fields in (
        (
            "control",
            _CONTROL,
            (
                "phase",
                "owner_pid",
                "control_nonce",
                "task",
                "operation",
                "unregister_targets_sha256",
            ),
        ),
        (
            "update",
            _UPDATE,
            ("phase", "owner_pid", "control_nonce", "operation", "unregister_targets_sha256"),
        ),
        ("registration", _RECEIPT, ("registration_id", "registration_state", "dispatcher_enabled")),
    ):
        try:
            record = _read_json(state / name)
            diagnostics[key] = (
                {field: record[field] for field in fields if field in record} if record else None
            )
        except (OSError, ValueError):
            diagnostics[key] = {"state": "unreadable"}
    try:
        uri = (state / "data/project_schedule.sqlite").resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as conn:
            conn.execute("PRAGMA query_only=ON")
            counts = dict(
                conn.execute(
                    "SELECT status,count(*) FROM schedule_slots WHERE status IN "
                    "('claimed','submitted','unknown','preparing','running') GROUP BY status"
                )
            )
            diagnostics["ledger"] = {
                "active_slots": counts,
                "windows_requests": requests(conn),
                "latest_slot": conn.execute("SELECT max(slot) FROM schedule_slots").fetchone()[0],
            }
            diagnostics["completed_unproven"] = [
                {
                    "task": task,
                    "slot": slot,
                    "state": evidence_state,
                    "reason": completion_evidence(record)[1],
                }
                for task, slot, detail in conn.execute(
                    "SELECT task,slot,detail FROM schedule_slots WHERE status='completed' "
                    "ORDER BY slot DESC"
                )
                for record in (_slot_record(detail),)
                for evidence_state in (completion_evidence_state("completed", record),)
                if evidence_state != "proven"
            ]
            if runner_required is not None:
                diagnostics["accepted_unverified"] = [
                    {
                        "task": task,
                        "slot": slot,
                        "status": ACCEPTED_UNVERIFIED,
                        "reason": "无 runner 的任务只有 Windows 接受证据，账本不回写执行终态",
                    }
                    for task, slot, status, detail in conn.execute(
                        "SELECT task,slot,status,detail FROM schedule_slots "
                        "WHERE status='submitted' ORDER BY slot DESC"
                    )
                    for record in (_slot_record(detail),)
                    if submitted_slot_state(status, record, runner_required=runner_required(task))
                    == ACCEPTED_UNVERIFIED
                ]
    except (OSError, sqlite3.Error):
        diagnostics["ledger"] = {"state": "unreadable"}
    return diagnostics
