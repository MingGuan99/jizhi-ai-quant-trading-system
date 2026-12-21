"""派发器拉起的唯一实现：检查次数 → 拉起 → 记账（SPEC 计划任务页 §6.3）。

哨兵自愈与 Web「拉起派发器」共用本模块，不各写一份：

- **围栏顺序**与原哨兵逐字一致：先非阻塞取宿主互斥锁，在锁内进入提交锁并核对恢复副作用
  已排空，随即释放宿主锁（新宿主要抢它），提交锁一直持有到本次拉起返回。
- **次数与冷却**：当日至多 :data:`DAILY_LIMIT` 次、两次间隔不少于 :data:`COOLDOWN_MIN`
  分钟，哨兵与 Web 共用同一份计数。
- **记账**：独立记账文件 ``data/dispatcher_selfheal.json``，读改写全程持有其文件锁，
  ``source`` 记明是 ``sentinel`` 还是 ``web``。不再写哨兵整份状态文件里的旧 ``_dispatcher``
  键——哨兵每轮结束整份回写状态文件，Web 写进去的计数会被覆盖。
- 拉起本身只做 ``Get/Enable/Start-ScheduledTask``，任务名是固定常量，无注入面。

异常约定与原哨兵相同：宿主锁或提交锁不可得、恢复副作用未排空抛 ``OSError`` 或
``SubmissionUnavailable``；拉起前读到控制器已在运行、排队或状态不可核也抛
``SubmissionUnavailable``。由调用方决定告警或拒绝。
"""

from __future__ import annotations

import importlib
import json
import logging
import math
import os
import re
import subprocess
import time
from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from my_trader_pkg.common import singleflight
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger(__name__)

DISPATCHER_TASK = "mynautilustrader_project_scheduler"
#: ``data/project_scheduler.json`` 超过此秒数未更新即判停摆（哨兵与 Web 同一阈值）。
HEARTBEAT_STALE_S = 180
DAILY_LIMIT = 6
COOLDOWN_MIN = 10
HEARTBEAT = "data/project_scheduler.json"
#: 轮内进度心跳（与主心跳同身份字段、更细推进）。派发器在单轮内按 schtasks 调用
#: 前后推进 beat；哨兵主动接管必须先看到它，才能在长轮里区分「推进中」与「楔死」。
HOST_PROGRESS = "data/project_scheduler.progress.json"
#: 派发器注册收据；楔死判定要求心跳登记身份与它一致。
REGISTRATION = "project_scheduler_registration.json"
LEDGER = "data/dispatcher_selfheal.json"
LEDGER_LOCK = "data/dispatcher_selfheal.json.lock"
SOURCES = ("sentinel", "web")
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

Status = Literal["started", "failed", "daily_limit", "cooldown"]


@dataclass(frozen=True)
class StartOutcome:
    """一次拉起请求的结论；``started`` 为假时其余三种状态都不计次。"""

    status: Status
    starts: int
    last_start: str | None

    @property
    def started(self) -> bool:
        return self.status == "started"


#: 楔死宿主接管审计流水（状态根相对路径）；判定 / 终止 / 接管每步各追加一条 JSONL。
HOST_TAKEOVER_AUDIT = "data/project_scheduler_host_takeover.jsonl"
#: 终止后等待内核锁真实释放的上限（秒）；超时保持围栏退出，绝不绕锁派发。
HOST_LOCK_RELEASE_TIMEOUT_S = 10.0
#: terminate 后等待进程退出的宽限（秒）；超时再 kill，仍不退则不认接管成功。
HOST_TERMINATE_GRACE_S = 5.0
#: pid + 创建时间核对容差（秒），与 :mod:`singleflight` 判活同一口径。
HOST_CREATE_TIME_TOL_S = 1.0
#: 「存活但持续硬失败」的派发进度阈值（秒）：同一宿主连续多轮异常、且距最后一次成功
#: 派发已超该时长，才按楔死接管。2026-12-01 现场：宿主在安装树替换期每拍异常仍写新鲜
#: 心跳，新实例只因「心跳在阈值内」反复围栏退出，盘前链整段未派发。
HOST_DISPATCH_STALL_WEDGE_S = 900.0
#: 触发上述接管所需的最少连续异常轮数；与 ``HOST_DISPATCH_STALL_WEDGE_S`` 同时满足。
HOST_DISPATCH_ERROR_STREAK_MIN = 3


@dataclass(frozen=True)
class HostHeartbeat:
    """宿主心跳中参与楔死判定的身份、推进与派发进度字段（任一不可核都不得判楔死）。"""

    pid: int
    create_time: float
    registration_id: str
    round: int
    beat: int
    written_at: datetime
    #: 上一完整轮是否无异常；旧心跳缺该字段时为 ``None``（不加派发进度证据）。
    ok: bool | None = None
    #: 最近一次**无异常完整轮**（``ok=True``）的写入时刻；缺失表示上游未提供。
    last_clean_round_at: datetime | None = None
    #: 连续异常轮数；只增不减直到出现一次成功轮。
    round_error_streak: int = 0
    #: 登记等待态（清单 sha 变化、等独立登记入口）：设计内状态，不得据此判楔死。
    waiting_for_registration: bool = False


@dataclass(frozen=True)
class HostVerdict:
    """一次楔死判定的结论与逐项核验值；``alert`` 只对可疑形态置真。"""

    wedged: bool
    reason: str
    alert: bool
    evidence: dict[str, Any]


def _heartbeat_evidence(value: HostHeartbeat | Unknown) -> dict[str, Any]:
    if is_unknown(value):
        return {"unavailable": value.reason}
    return {
        "pid": value.pid,
        "create_time": value.create_time,
        "registration_id": value.registration_id,
        "round": value.round,
        "beat": value.beat,
        "ts": value.written_at.isoformat(),
        "ok": value.ok,
        "last_clean_round_at": (
            None if value.last_clean_round_at is None else value.last_clean_round_at.isoformat()
        ),
        "round_error_streak": value.round_error_streak,
        "waiting_for_registration": value.waiting_for_registration,
    }


def read_host_heartbeat(path: Path) -> HostHeartbeat | Unknown:
    """读宿主心跳身份；缺失 / 损坏 / 字段不可核一律返回 ``Unknown``（不得折叠为旧）。"""
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return Unknown("heartbeat missing")
    except OSError as exc:
        return Unknown(f"heartbeat unreadable: {type(exc).__name__}")
    try:
        value = json.loads(raw)
    except ValueError:
        return Unknown("heartbeat corrupt")
    if not isinstance(value, dict):
        return Unknown("heartbeat not object")
    pid = value.get("host_pid")
    create_time = value.get("host_create_time")
    registration_id = value.get("registration_id")
    round_no = value.get("round")
    # 兼容上一候选（有身份/round、尚无 beat）的心跳：缺 beat 时以 round 作进度信号。
    # 现网旧心跳缺 host_pid/created/round，仍在上面的字段校验处 fail-closed。
    beat_no = value.get("beat", round_no)
    stamp = value.get("ts")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return Unknown("host_pid invalid")
    if (
        not isinstance(create_time, (int, float))
        or isinstance(create_time, bool)
        or not math.isfinite(float(create_time))
    ):
        return Unknown("host_create_time invalid")
    if not isinstance(registration_id, str) or not registration_id:
        return Unknown("registration_id invalid")
    if not isinstance(round_no, int) or isinstance(round_no, bool) or round_no < 0:
        return Unknown("round invalid")
    if not isinstance(beat_no, int) or isinstance(beat_no, bool) or beat_no < 0:
        return Unknown("beat invalid")
    if not isinstance(stamp, str):
        return Unknown("heartbeat ts invalid")
    try:
        written_at = datetime.fromisoformat(stamp)
    except ValueError:
        return Unknown("heartbeat ts unparsable")
    if written_at.tzinfo is None:
        return Unknown("heartbeat ts naive")
    raw_ok = value.get("ok")
    ok = raw_ok if isinstance(raw_ok, bool) else None
    raw_last_clean = value.get("last_clean_round_at")
    last_clean_round_at: datetime | None = None
    if isinstance(raw_last_clean, str) and raw_last_clean:
        try:
            parsed_last_clean = datetime.fromisoformat(raw_last_clean)
        except ValueError:
            parsed_last_clean = None
        # 不可解析 / 无时区视为「上游未提供该项证据」，不让它升级成楔死。
        if parsed_last_clean is not None and parsed_last_clean.tzinfo is not None:
            last_clean_round_at = parsed_last_clean
    raw_streak = value.get("round_error_streak")
    round_error_streak = (
        raw_streak
        if isinstance(raw_streak, int) and not isinstance(raw_streak, bool) and raw_streak >= 0
        else 0
    )
    raw_waiting = value.get("waiting_for_registration")
    waiting_for_registration = raw_waiting if isinstance(raw_waiting, bool) else False
    return HostHeartbeat(
        pid=pid,
        create_time=float(create_time),
        registration_id=registration_id,
        round=round_no,
        beat=beat_no,
        written_at=written_at,
        ok=ok,
        last_clean_round_at=last_clean_round_at,
        round_error_streak=round_error_streak,
        waiting_for_registration=waiting_for_registration,
    )


def judge_wedged_host(
    first: HostHeartbeat | Unknown,
    second: HostHeartbeat | Unknown,
    *,
    registration_id: str,
    now: datetime,
    stale_s: float,
) -> HostVerdict:
    """按四项可核证据判楔死：登记一致、同一进程（pid+创建时间）、心跳陈旧、进度 beat 未推进。

    进度 beat 由派发器在可用性探测前后、每次 launch 前后与孤儿请求复核前后推进，
    健康长轮也会持续刷新；不能用「轮次 round 未推进」代替（长轮内 round 本来就不变）。
    任一项读不回都判不通过；``alert`` 只对「心跳已陈旧且 beat 未推进」这类可疑形态置真，
    正常重复触发（心跳仍在推进）只留日志，不升级告警。
    """
    evidence: dict[str, Any] = {
        "registration_id": registration_id,
        "first_heartbeat": _heartbeat_evidence(first),
        "second_heartbeat": _heartbeat_evidence(second),
        "stale_threshold_s": stale_s,
    }
    if is_unknown(first):
        return HostVerdict(False, f"首次心跳不可核: {first.reason}", True, evidence)
    if is_unknown(second):
        return HostVerdict(False, f"复核心跳不可核: {second.reason}", True, evidence)
    registration_ok = (
        first.registration_id == registration_id and second.registration_id == registration_id
    )
    same_process = (
        first.pid == second.pid
        and abs(first.create_time - second.create_time) < HOST_CREATE_TIME_TOL_S
    )
    unchanged = first.beat == second.beat
    round_unchanged = first.round == second.round
    age_s = (now - second.written_at).total_seconds()
    stale = age_s > stale_s
    observed = singleflight.proc_create_time(second.pid)
    if is_unknown(observed):
        observed_known = False
        observed_create_time: float | None = None
        probe_error: str | None = observed.reason
    else:
        observed_known = True
        observed_create_time = float(observed)
        probe_error = None
    create_time_match = (
        observed_create_time is not None
        and abs(observed_create_time - second.create_time) < HOST_CREATE_TIME_TOL_S
    )
    alive = False
    if observed_known:
        try:
            import psutil
        except Exception:  # 依赖缺失按不可核处理，不终止
            alive = False
        else:
            try:
                alive = bool(psutil.pid_exists(second.pid))
            except Exception:  # 查询失败按不可核处理，不终止
                alive = False
    dispatch_silence_s = (
        None
        if second.last_clean_round_at is None
        else (now - second.last_clean_round_at).total_seconds()
    )
    # 心跳新鲜 ≠ 派发在推进：宿主可能每拍都异常、只把心跳刷绿。硬失败的判据同时要
    # 「两拍都自报 ok=False」「非登记等待态」「连续异常轮数达门槛」「距最后无异常轮超阈值」，
    # 避免把单拍异常、健康长轮、登记等待或 ``dispatch_ok=False``（如物理任务被人工禁用）
    # 误判成楔死。登记等待是设计内状态（清单 sha 变化/等独立登记入口），可能持续超过阈值。
    hard_failing = (
        not second.waiting_for_registration
        and first.ok is False
        and second.ok is False
        and second.round_error_streak >= HOST_DISPATCH_ERROR_STREAK_MIN
        and dispatch_silence_s is not None
        and dispatch_silence_s > HOST_DISPATCH_STALL_WEDGE_S
    )
    dispatch_progress_stalled = bool(
        registration_ok and same_process and alive and create_time_match and hard_failing
    )
    evidence.update(
        {
            "registration_id_match": registration_ok,
            "same_process": same_process,
            "beat_unchanged": unchanged,
            "round_unchanged": round_unchanged,
            "first_round": first.round,
            "second_round": second.round,
            "first_beat": first.beat,
            "second_beat": second.beat,
            "first_ts": first.written_at.isoformat(),
            "second_ts": second.written_at.isoformat(),
            "heartbeat_age_s": age_s,
            "heartbeat_stale": stale,
            "pid_alive": alive,
            "create_time_match": create_time_match,
            "recorded_create_time": second.create_time,
            "observed_create_time": observed_create_time,
            "probe_error": probe_error,
            "dispatch_ok": second.ok,
            "waiting_for_registration": second.waiting_for_registration,
            "last_clean_round_at": (
                None
                if second.last_clean_round_at is None
                else second.last_clean_round_at.isoformat()
            ),
            "dispatch_silence_s": dispatch_silence_s,
            "round_error_streak": second.round_error_streak,
            "hard_failing": hard_failing,
            "dispatch_progress_stalled": dispatch_progress_stalled,
        }
    )
    wedged = second.pid != os.getpid() and (
        (registration_ok and same_process and unchanged and stale and alive and create_time_match)
        or dispatch_progress_stalled
    )
    if wedged:
        if dispatch_progress_stalled and not (stale and unchanged):
            reason = (
                f"宿主存活但派发轮次持续硬失败（连续 {second.round_error_streak} 轮异常，"
                f"最后无异常轮在 {dispatch_silence_s:.0f}s 前）"
            )
        else:
            reason = "登记一致、同一进程、心跳陈旧且进度 beat 未推进"
    elif not stale:
        reason = f"心跳仍在阈值内（{age_s:.1f}s <= {stale_s:.1f}s）"
    elif not unchanged:
        reason = "进度 beat 在观察窗内继续推进"
    elif not registration_ok:
        reason = "登记身份不一致"
    elif not same_process:
        reason = "两次心跳的 pid/创建时间不一致"
    elif not alive:
        reason = "持锁 pid 已不可见或查询失败"
    elif not create_time_match:
        reason = "pid 已复用或创建时间不可核"
    else:
        reason = "身份与推进证据不足"
    return HostVerdict(
        wedged, reason, bool((stale and unchanged) or dispatch_progress_stalled), evidence
    )


def _append_audit(path: Path, record: dict[str, Any]) -> bool:
    written = True
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + "\n")
    except (OSError, TypeError, ValueError):
        logger.error("宿主接管审计追加失败: %s", path, exc_info=True)
        written = False
    return written


def record_host_takeover(audit_path: Path, record: dict[str, Any]) -> bool:
    """追加一条接管审计（供调用方记录取锁完成等步骤）；失败只返回 False。"""
    return _append_audit(audit_path, record)


def terminate_verified_host(
    heartbeat: HostHeartbeat,
    *,
    registration_id: str,
    evidence: dict[str, Any],
    audit_path: Path,
    now: datetime | None = None,
    grace_s: float = HOST_TERMINATE_GRACE_S,
    triggered_by: str = "new_instance",
) -> bool:
    """按 pid + 创建时间精确终止已判楔死的宿主；终止前后各复核一次身份并留审计。

    审计不可写、身份复核失败、进程未确认退出都返回 False（调用方保持围栏）。
    不删除 / 替换宿主锁文件，也不按进程名批量杀进程。

    ``triggered_by`` 区分发起方（``new_instance`` = 新实例自愈，``sentinel`` = 哨兵主动
    接管），逐条写入审计 JSONL，供审计区分两条接管来源。
    """
    intent = {
        "event": "host_takeover_intent",
        "at": (now or now_cn()).isoformat(),
        "triggered_by": triggered_by,
        "registration_id": registration_id,
        "old_pid": heartbeat.pid,
        "old_create_time": heartbeat.create_time,
        "last_heartbeat_ts": heartbeat.written_at.isoformat(),
        "last_heartbeat_round": heartbeat.round,
        "last_heartbeat_beat": heartbeat.beat,
        "evidence": evidence,
    }
    if not _append_audit(audit_path, intent):
        return False
    psutil_module: Any = None
    try:
        psutil_module = importlib.import_module("psutil")
    except Exception as exc:  # 依赖缺失 = 终止能力不可核，保持围栏
        logger.error("宿主终止不可用（psutil 缺失），保持围栏: %r", exc)
        _append_audit(
            audit_path,
            {**intent, "event": "host_takeover_refused", "reason": "psutil unavailable"},
        )
    if psutil_module is None:
        return False
    process: Any = None
    actual_create_time: float | None = None
    try:
        process = psutil_module.Process(heartbeat.pid)
        actual_create_time = float(process.create_time())
    except Exception as exc:
        logger.error("终止前复核宿主身份失败，保持围栏: %r", exc)
        _append_audit(
            audit_path,
            {**intent, "event": "host_takeover_refused", "reason": "identity probe failed"},
        )
    if (
        process is None
        or actual_create_time is None
        or abs(actual_create_time - heartbeat.create_time) >= HOST_CREATE_TIME_TOL_S
    ):
        if process is not None and actual_create_time is not None:
            logger.error("终止前复核发现 pid 已复用，保持围栏: pid=%s", heartbeat.pid)
            _append_audit(
                audit_path,
                {
                    **intent,
                    "event": "host_takeover_refused",
                    "reason": "pid reused before terminate",
                },
            )
        return False
    result: dict[str, Any] = {
        **intent,
        "event": "host_takeover_result",
        "at": now_cn().isoformat(),
        "actual_create_time": actual_create_time,
    }
    terminated = False
    failure = ""
    try:
        process.terminate()
        process.wait(timeout=grace_s)
        terminated = True
    except psutil_module.TimeoutExpired:
        try:
            process.kill()
            process.wait(timeout=grace_s)
            terminated = True
        except Exception as exc:
            logger.error("宿主 kill 后仍未退出，保持围栏: pid=%s (%r)", heartbeat.pid, exc)
            failure = "still running after kill"
    except psutil_module.NoSuchProcess:
        terminated = True
    except Exception as exc:
        logger.error("宿主终止失败，保持围栏: pid=%s (%r)", heartbeat.pid, exc)
        failure = "terminate failed"
    if not terminated:
        result.update({"terminated": False, "reason": failure or "still running"})
        _append_audit(audit_path, result)
        return False
    try:
        exited = not process.is_running()
    except Exception:
        exited = False
    result.update({"terminated": exited, "reason": "terminated" if exited else "still running"})
    _append_audit(audit_path, result)
    return exited


@dataclass(frozen=True)
class HostRegistration:
    """注册收据中参与楔死判定的身份；``state`` 未提交时任何接管都 fail-closed。"""

    registration_id: str
    state: str | None


def read_host_registration(root: Path) -> HostRegistration | Unknown:
    """读派发器注册收据；缺失 / 损坏 / 身份不可核一律 ``Unknown``。"""
    path = root / REGISTRATION
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return Unknown("registration missing")
    except OSError as exc:
        return Unknown(f"registration unreadable: {type(exc).__name__}")
    try:
        value = json.loads(raw)
    except ValueError:
        return Unknown("registration corrupt")
    if not isinstance(value, dict):
        return Unknown("registration not object")
    registration_id = value.get("registration_id")
    if not isinstance(registration_id, str) or not registration_id:
        return Unknown("registration_id invalid")
    state = value.get("registration_state")
    return HostRegistration(registration_id, state if isinstance(state, str) else None)


#: 状态根启动脚本里的派发器启动行：``"<解释器>" "<...>project_scheduler.py" ...``
#: （形状由 ``register_project_scheduler`` 生成，bat 以 GBK 落盘）。
_LAUNCH_LINE = re.compile(r'^\s*"([^"]+)"\s+"([^"]*project_scheduler\.py)"', re.IGNORECASE)


def launch_chain_problems(receipt: Mapping[str, object]) -> list[str]:
    """派发器启动链（任务动作 vbs → 状态根 bat → 解释器 + 入口脚本）里不存在的路径。

    冰川池整改 A-04 步骤 2（只读自检；派发器等待态与哨兵共用这一份实现）：只读注册收据登记的
    ``vbs`` / ``bat`` 与 bat 的启动行，不导入安装树模块、不改收据与启动脚本、不从别的目录猜
    新根。收据缺这两个键（旧形状 / 非安装态）返回空表跳过；bat 不可读或找不到启动行按
    「不可核」列出，同样要人工重新登记。
    """
    vbs, bat = receipt.get("vbs"), receipt.get("bat")
    if not isinstance(vbs, str) or not isinstance(bat, str) or not vbs or not bat:
        return []
    problems = [] if Path(vbs).is_file() else [f"任务动作 vbs 不存在: {vbs}"]
    try:
        text = Path(bat).read_bytes().decode("gbk", errors="replace")
    except FileNotFoundError:
        return [*problems, f"启动脚本不存在: {bat}"]
    except OSError as exc:
        return [*problems, f"启动脚本不可读: {bat}（{type(exc).__name__}）"]
    match = next(filter(None, map(_LAUNCH_LINE.match, text.splitlines())), None)
    if match is None:
        return [*problems, f"启动脚本里找不到派发器启动行，解释器不可核: {bat}"]
    interpreter, entry = match.groups()
    if not Path(interpreter).is_file():
        problems.append(f"启动脚本引用的解释器不存在: {interpreter}")
    if not Path(entry).is_file():
        problems.append(f"启动脚本引用的入口脚本不存在: {entry}")
    return problems


def read_host_heartbeat_sample(root: Path) -> HostHeartbeat | Unknown:
    """取主心跳与轮内进度中较新的有效样本；两者都不可核时保留主心跳的失败原因。

    与 ``scripts/project_scheduler.py::_read_host_sample`` 同口径：长轮内主心跳可能
    落后于进度 beat，只看主心跳会把仍在推进的健康宿主误判为「beat 未推进」。
    """
    main = read_host_heartbeat(root / HEARTBEAT)
    progress = read_host_heartbeat(root / HOST_PROGRESS)
    if is_unknown(progress):
        return main
    if is_unknown(main):
        return progress
    return progress if progress.written_at >= main.written_at else main


def heartbeat_age_s(root: Path, now: datetime) -> float | None | Unknown:
    """派发器心跳文件年龄（秒）。

    - 文件**确认不存在** → ``None``（从未写过心跳，调用方按停摆处理）；
    - 文件在盘但读不回（权限 / IO 故障）→ ``Unknown``（三态第三值，调用方必须显式
      分派，不得把"读失败"折叠成"无心跳"）。
    """
    path = root / HEARTBEAT
    stat: os.stat_result | None = None
    try:
        stat = path.stat()
    except FileNotFoundError:
        logger.debug("派发器心跳文件不存在: %s", path)
    except OSError as exc:
        logger.warning("派发器心跳文件不可读: %s (%r)", path, exc)
        return Unknown("heartbeat unreadable")
    if stat is None:
        return None
    return now.timestamp() - stat.st_mtime


#: 哨兵主动接管前的两次心跳采样间隔（秒）：留出 beat 推进窗口，避免把长轮内仍在
#: 推进的宿主误判为「beat 未推进」；调用方可用 ``sample_gap_s`` 覆盖。
SENTINEL_SAMPLE_GAP_S = 1.5

SentinelTakeoverStatus = Literal[
    "completed",
    "rejected",
    "refused",
    "lock_not_released",
    "start_failed",
    "blocked",
]


@dataclass(frozen=True)
class SentinelTakeoverOutcome:
    """哨兵主动接管的结论；``completed`` 才表示终止 + 锁释放 + 拉起三步都成功。"""

    status: SentinelTakeoverStatus
    reason: str
    evidence: dict[str, Any]

    @property
    def completed(self) -> bool:
        return self.status == "completed"


def _wait_host_lock_release(root: Path, timeout_s: float) -> bool:
    """等内核宿主锁真实释放；超时返回 False（调用方绝不绕锁派发）。"""
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.project_schedule_control import HOST_OWNER_LOCK

    deadline = time.monotonic() + timeout_s
    while True:
        try:
            with exclusive_file_lock(root / HOST_OWNER_LOCK, blocking=False):
                return True
        except OSError:
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.05)


def takeover_via_sentinel(
    root: Path,
    now: datetime,
    *,
    start: Callable[[], bool | None] | None = None,
    legacy_file: Path | None = None,
    stale_s: float = HEARTBEAT_STALE_S,
    sample_gap_s: float = SENTINEL_SAMPLE_GAP_S,
) -> SentinelTakeoverOutcome:
    """哨兵主动接管的**窄入口**：不经过 :func:`guarded_start` 的宿主锁围栏。

    只由哨兵在「派发停摆连续 N 拍 + 宿主心跳陈旧」时调用；本函数仍按 SCH-N26 四项
    核验 fail-closed：登记一致、两次采样同一进程（pid + 创建时间）、心跳陈旧、进度
    ``beat`` 未推进。四项全过才按 pid + 创建时间精确终止，等宿主锁真实释放后再拉起；
    任一项不满足不终止、不拉起并留审计。不删除 / 替换宿主锁，不按进程名批量杀进程。

    ``start`` 缺省为 :func:`start_dispatcher_task`；拉起成功才计入共享记账（来源仍是
    ``sentinel``，与 Web / 哨兵日常拉起共用当日上限与冷却）。
    """
    registration = read_host_registration(root)
    if is_unknown(registration):
        return SentinelTakeoverOutcome("refused", registration.reason, {})
    if registration.state != "committed":
        return SentinelTakeoverOutcome(
            "refused",
            f"注册事务未提交（registration_state={registration.state or '缺失'}）",
            {"registration_id": registration.registration_id},
        )
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.project_schedule import SubmissionUnavailable, submission_guard
    from my_trader_pkg.common.project_schedule_control import require_recovery_effects_drained

    audit_path = root / HOST_TAKEOVER_AUDIT
    (root / LEDGER).parent.mkdir(parents=True, exist_ok=True)
    # 记账锁横跨「判定→终止→等锁→拉起」：避免本函数与 Web / 哨兵另一次拉起交错，
    # 也避免在「判定可接管」与「真正拉起」之间被别人消耗掉当日额度。
    with exclusive_file_lock(root / LEDGER_LOCK):
        record = today_record(root, now, legacy_file)
        blocked = block_reason(record, now)
        if blocked is not None:
            return SentinelTakeoverOutcome(
                "blocked",
                f"当日拉起已受限（{blocked}）",
                {"starts": int(record.get("starts") or 0)},
            )
        first = read_host_heartbeat_sample(root)
        if not is_unknown(first):
            time.sleep(sample_gap_s)
        second = read_host_heartbeat_sample(root)
        verdict = judge_wedged_host(
            first,
            second,
            registration_id=registration.registration_id,
            now=now,
            stale_s=stale_s,
        )
        if not verdict.wedged or is_unknown(second):
            record_host_takeover(
                audit_path,
                {
                    "event": "host_takeover_rejected",
                    "at": now_cn().isoformat(),
                    "triggered_by": "sentinel",
                    "registration_id": registration.registration_id,
                    "reason": verdict.reason,
                    "evidence": verdict.evidence,
                },
            )
            return SentinelTakeoverOutcome("rejected", verdict.reason, verdict.evidence)
        if not terminate_verified_host(
            second,
            registration_id=registration.registration_id,
            evidence=verdict.evidence,
            audit_path=audit_path,
            now=now,
            triggered_by="sentinel",
        ):
            return SentinelTakeoverOutcome(
                "refused",
                f"楔死宿主 pid={second.pid} 终止未确认，保持围栏且不绕锁派发",
                verdict.evidence,
            )
        if not _wait_host_lock_release(root, HOST_LOCK_RELEASE_TIMEOUT_S):
            record_host_takeover(
                audit_path,
                {
                    "event": "host_takeover_lock_not_released",
                    "at": now_cn().isoformat(),
                    "triggered_by": "sentinel",
                    "registration_id": registration.registration_id,
                    "old_pid": second.pid,
                    "old_create_time": second.create_time,
                    "timeout_s": HOST_LOCK_RELEASE_TIMEOUT_S,
                },
            )
            return SentinelTakeoverOutcome(
                "lock_not_released",
                f"旧宿主已终止但宿主锁未在 {HOST_LOCK_RELEASE_TIMEOUT_S:.0f}s 内释放，不拉起派发器",
                verdict.evidence,
            )
        if not record_host_takeover(
            audit_path,
            {
                "event": "host_takeover_completed",
                "at": now_cn().isoformat(),
                "triggered_by": "sentinel",
                "registration_id": registration.registration_id,
                "old_pid": second.pid,
                "old_create_time": second.create_time,
            },
        ):
            logger.warning("哨兵主动接管取锁留痕失败（接管已完成，继续拉起派发器）")
        try:
            with submission_guard(root):
                require_recovery_effects_drained(root)
                started = (start or start_dispatcher_task)()
        except (OSError, SubmissionUnavailable) as exc:
            return SentinelTakeoverOutcome(
                "refused",
                f"宿主锁已释放但提交事务 / 恢复副作用围栏未移交：{exc}",
                verdict.evidence,
            )
        if started is None:
            return SentinelTakeoverOutcome(
                "start_failed",
                "Windows 控制器运行中、已排队或状态不可核",
                verdict.evidence,
            )
        if not started:
            return SentinelTakeoverOutcome(
                "start_failed", "Start-ScheduledTask 未成功", verdict.evidence
            )
        outcome = _record_ledger_start(root, now, "sentinel", record)
        return SentinelTakeoverOutcome(
            "completed",
            "已终止楔死宿主并拉起派发器",
            {
                **verdict.evidence,
                "old_pid": second.pid,
                "old_create_time": second.create_time,
                "starts": outcome.starts,
            },
        )


def start_dispatcher_task() -> bool | None:
    """拉起派发器控制器任务 (Start-ScheduledTask; Disabled 时先 Enable 再 Start).

    schtasks /Run 对 Disabled 任务会拒绝, 而派发器停摆形态之一正是被禁用
    (11-20/21/22 三次停摆), 故先 Enable 再 Start。任务名来自固定常量, 无注入面。
    返回 ``None`` 表示控制器已在运行/排队或状态不可核, 不得据此再拉起。
    """
    ps = (
        "$ErrorActionPreference = 'Stop'; "
        f"$t = Get-ScheduledTask -TaskName '{DISPATCHER_TASK}' -ErrorAction Stop; "
        "if ($t.State -notin @('Ready','Disabled')) { exit 3 }; "
        "if ($t.State -eq 'Disabled') { Enable-ScheduledTask -TaskName '"
        + DISPATCHER_TASK
        + "' | Out-Null }; "
        "Start-ScheduledTask -TaskName '" + DISPATCHER_TASK + "' | Out-Null; exit 0"
    )
    result: subprocess.CompletedProcess[bytes] | None = None
    try:
        result = subprocess.run(  # nosec B607 —— powershell 为 Windows 系统命令, 任务名来自固定常量
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            timeout=60,
            check=False,
            creationflags=_NO_WINDOW,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        logger.warning("拉起派发器命令未能执行: %r", exc)
    if result is None:
        return False
    return None if result.returncode == 3 else result.returncode == 0


def _empty(now: datetime) -> dict[str, Any]:
    return {"date": now.date().isoformat(), "starts": 0, "last_start": "", "events": []}


def _load(root: Path) -> dict[str, Any] | None:
    """读记账文件；不存在返回空记录形状之外的 ``None``，坏文件同样按无记录处理。"""
    value: Any = None
    try:
        value = json.loads((root / LEDGER).read_text(encoding="utf-8"))
    except FileNotFoundError:
        # 文件不存在 = 确认今日无记录（非读失败），不阻断自愈。
        logger.debug("派发器拉起记账文件不存在: %s", root / LEDGER)
    except (OSError, ValueError):
        # 与原哨兵状态文件读坏即按空处理同口径：计数从零起算，不阻断自愈。
        logger.warning("派发器拉起记账不可读，按无记录处理", exc_info=True)
    return value if isinstance(value, dict) else None


def legacy_state_file(root: Path | None = None) -> Path:
    """升级前哨兵记账所在的状态文件（``sentinel_state.json``，与哨兵同一落点）。

    给了状态根就按页面同一布局派生（``<root>/data/intel``）：Web 可能只绑
    ``MT_TASK_STATE_ROOT``，与哨兵的 ``MT_INTEL_DATA_DIR`` 不一致时不能读错根。
    不给时沿用哨兵心跳目录推导（供哨兵自己传入）。
    """
    if root is not None:
        return root / "data" / "intel" / "sentinel_state.json"
    from my_trader_pkg.intel.heartbeat import heartbeat_dir

    return heartbeat_dir().parent / "sentinel_state.json"


def legacy_record(legacy_file: Path | None, now: datetime) -> dict[str, Any] | None:
    """旧版记在哨兵状态文件 ``_dispatcher`` 键下的当日计数；只读，不写旧键。

    只用于**首次没有新记账文件**时并入当日计数：升级当天哨兵或 Web 已拉起过的次数不能归零，
    否则当日最多多拉起一轮 6 次、页面也显示 0。读不到、非当日或形状不符都按无旧记录。
    """
    if legacy_file is None:
        return None
    try:
        saved = json.loads(legacy_file.read_text(encoding="utf-8"))
        old = saved.get("_dispatcher") if isinstance(saved, dict) else None
        if not isinstance(old, dict) or old.get("date") != now.date().isoformat():
            return None
        return {
            "date": old["date"],
            "starts": int(old.get("starts") or 0),
            "last_start": str(old.get("last_start") or ""),
            "last_source": "sentinel",
            "events": [],
        }
    except (OSError, ValueError, TypeError):
        logger.debug("旧哨兵拉起记账不可读，按无旧记录处理: %s", legacy_file, exc_info=True)
    # 读失败统一走函数出口（不在 except 内直接 return None）：就地留痕后按无旧记录处理。
    return None


def today_record(root: Path, now: datetime, legacy_file: Path | None = None) -> dict[str, Any]:
    """当日记账（跨日即为空记录）；只读，不建文件。新记账文件不存在时并入旧哨兵计数。"""
    if not (root / LEDGER).exists():
        return legacy_record(legacy_file, now) or _empty(now)
    record = _load(root)
    if record is None or record.get("date") != now.date().isoformat():
        return _empty(now)
    return record


def block_reason(record: dict[str, Any], now: datetime) -> Status | None:
    """当日上限与冷却：返回拒绝原因，可拉起返回 ``None``（与原哨兵幂等闸同判据）。"""
    if record.get("date") != now.date().isoformat():
        return None
    if int(record.get("starts") or 0) >= DAILY_LIMIT:
        return "daily_limit"
    last = record.get("last_start")
    if last:
        try:
            since = (now - datetime.fromisoformat(str(last))).total_seconds() / 60.0
        except (TypeError, ValueError):
            logger.debug("派发器拉起冷却时间戳不可解析, 按无冷却处理: %r", last)
        else:
            if since < COOLDOWN_MIN:
                return "cooldown"
    return None


def _record_ledger_start(
    root: Path, now: datetime, source: str, record: dict[str, Any]
) -> StartOutcome:
    """把一次已确认的拉起写入共享记账；调用方必须已持有记账锁。"""
    at = now.isoformat()
    prior_events = record.get("events")
    events = prior_events if isinstance(prior_events, list) else []
    updated: dict[str, Any] = {
        "date": now.date().isoformat(),
        "starts": int(record.get("starts") or 0) + 1,
        "last_start": at,
        "last_source": source,
        "events": [*events, {"at": at, "source": source}][-DAILY_LIMIT:],
    }
    atomic_write_json(root / LEDGER, updated)
    return StartOutcome("started", int(updated["starts"]), at)


def guarded_start(
    root: Path,
    now: datetime,
    *,
    source: str,
    start: Callable[[], bool | None] | None = None,
    legacy_file: Path | None = None,
) -> StartOutcome:
    """围栏内检查次数、拉起并记账；``start`` 缺省为 :func:`start_dispatcher_task`。"""
    if source not in SOURCES:
        raise ValueError(f"未知拉起来源: {source!r}")
    from my_trader_pkg.common.audit import exclusive_file_lock
    from my_trader_pkg.common.project_schedule import SubmissionUnavailable, submission_guard
    from my_trader_pkg.common.project_schedule_control import (
        HOST_OWNER_LOCK,
        require_recovery_effects_drained,
    )

    with ExitStack() as submission:
        with exclusive_file_lock(root / HOST_OWNER_LOCK, blocking=False):
            submission.enter_context(submission_guard(root))
            require_recovery_effects_drained(root)
        # Start 返回之前，新宿主就可能抢锁；提交锁继续串行到本次请求返回。
        (root / LEDGER).parent.mkdir(parents=True, exist_ok=True)
        with exclusive_file_lock(root / LEDGER_LOCK):
            record = today_record(root, now, legacy_file)
            blocked = block_reason(record, now)
            if blocked is not None:
                return StartOutcome(
                    blocked, int(record.get("starts") or 0), record.get("last_start") or None
                )
            started = (start or start_dispatcher_task)()
            if started is None:
                raise SubmissionUnavailable("Windows 控制器运行中、已排队或状态不可核")
            if not started:
                return StartOutcome(
                    "failed", int(record.get("starts") or 0), record.get("last_start") or None
                )
            return _record_ledger_start(root, now, source, record)
