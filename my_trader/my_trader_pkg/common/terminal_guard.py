"""miniquote.exe 内存有界守卫 —— Job Object 硬顶 + 有界 supervisor。

设计权威：`docs/QMT行情面彻底根治一步到位_SPEC_20260929.md` §3.2，
实现清单：`docs/QMT行情面根治实现清单_20260929.md` §1。

职责边界（只做这三件，不越界）：
1. **Job Object 硬顶的复核者**：miniquote 的 8GB 内存硬顶由**常驻持有者**
   （`common/terminal_job_holder.py`）长期持有命名 Job 句柄；本短命守卫每轮只做
   「打开 → 复核成员资格与**实际限额** → 必要时就地重设」。
   **为什么守卫不自己建 Job**（2026-10-01 真机实测，见 `common/win_job_object.py`）：
   Job 对象在最后一个句柄关闭后虽仍由成员保活、限额仍在，但**名字被摘除** ⇒ 下一轮
   按名打不开，只能新建空 Job 再 assign 已在旧 Job 中的进程 ⇒ `err=50`（不允许嵌套）
   ⇒ 每轮误报「硬顶未落实」（真机 2026-09-30 19:19 起每分钟约一条：10-01 17:36 累计 1412、10-02 08:36 累计 2065，均见 logs/alert_notifier_fallback.jsonl）。
   持有者缺失时如实报 ``holder_absent``（**冷却告警**，不再每分钟刷），由
   `stack_watchdog` 互盯拉起。**绝不设** ``KILL_ON_JOB_CLOSE``（短命持有者关句柄即杀光
   Job 内进程，2026-09-30 事故成因）。
2. **有界 supervisor**：RSS 6GB 预警（只告警）/ 8GB 硬杀（有序重启，指数退避 +
   每小时封顶 + 告警留痕）。
3. **心跳落盘**：``terminal_guard.json``（与 stack_watchdog / paper_watchdog 同范式）。

不负责（交给既有机制）：引擎侧行情重订阅（`xtdata_client` 已有 crash_recovery /
stale 重连自动重订阅）；终端 XtMiniQmt 的整体重启（受控人工动作，本模块只杀失控的
miniquote 并告警）。

运行模式：短命计划任务 ``python -m my_trader_pkg.common.terminal_guard``
（探测 → 判断 → 动作 → 心跳 → 退出），周期建议 30s~1min（现象是「1 分钟涨 6–14GB」，
5min 太慢）。参照 `paper_watchdog.py`（有界重启/三态纪律）与 `stack_watchdog.py`
（短命探测 + 心跳）。

fail-closed 纪律（`common/unknown.py`）：RSS 读值未知 / 状态文件读不动时**不动作**，
只告警待人判——guard 类消费点禁止把「读不准」当「正常」去杀进程。
"""

from __future__ import annotations

import argparse
import logging
import math
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Callable

from my_trader_pkg.common import win_job_object as wjo
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.runtime_paths import terminal_state_root
from my_trader_pkg.common.tz_utils import cn_localtime as _project_localtime
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_float, env_int, env_str, env_str_raw
from my_trader_pkg.intel.heartbeat import heartbeat_dir

logger = logging.getLogger("hx.terminal_guard")

# ── 常量 ─────────────────────────────────────────────────────────────
_PROC_NAME = "miniquote.exe"  # MiniQMT 行情进程（无行情 GUI，纯行情进程）
_DEFAULT_JOB_LIMIT_GB = 8.0
_DEFAULT_WARN_GB = 6.0
_DEFAULT_BACKOFF_S = (30, 60, 120)
_DEFAULT_MAX_RESTART_PER_HOUR = 3
_DEFAULT_RELAUNCH_WAIT_S = 60
#: Job 硬顶缺口的告警冷却（同态不重复刷）。2026-10-01：修复前每轮一条 critical，
#: 自 2026-09-30 19:19 起每分钟约一条（10-02 08:36 累计 2065 条）—— 告警疲劳本身就是缺陷（真事件会被淹掉）。同态 1 小时一条，
#: 状态如实进心跳，读方随时可查（心跳是事实面，告警只是提醒面）。
_JOB_ALERT_COOLDOWN_SEC = 3600.0
# 心跳缺省路径必须**绝对锚定**（2026-09-30 审计 R3 C3）：短命计划任务经
# schtasks→bat 启动时 CWD=C:\Windows\System32，相对路径写不进（bat 不 cd）——
# 同范式范型 stack_watchdog.py 的 `_ROOT / "data" / ...` 锚定。
_ROOT = Path(__file__).resolve().parents[2]  # my_trader/
# 运行态由 bootstrap 在业务导入前注入 MT_INTEL_DATA_DIR；开发态保持原有
# ``<my_trader>/data/intel/heartbeat`` 缺省。这样 watchdog 与批次心跳共用同一
# 状态根，且不引入第二套路径推导。
_DEFAULT_HEARTBEAT = heartbeat_dir() / "terminal_guard.json"

# Windows Job Object 常量（ctypes，仅 Windows 生效）
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
_JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x00000100
# ⚠ 不设 JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE（0x2000）：本守卫是短命计划任务，
#   探测进程退出即关最后一个 Job 句柄 —— 带 KILL 标志会让内核当场杀光 Job 内
#   全部进程（= miniquote 每分钟被杀一次；2026-09-30 24h 审计 P0，已真机三证）。
_PROCESS_SET_QUOTA = 0x0100
_PROCESS_TERMINATE = 0x0001
# OpenJobObjectW 重开命名 Job 所需访问权：设限额 + 把进程塞进 Job 各需其一。
_JOB_OBJECT_SET_ATTRIBUTES = 0x0002
_JOB_OBJECT_ASSIGN_PROCESS = 0x0001


@dataclass(frozen=True)
class TerminalGuardConfig:
    """运行时配置（env 可覆盖，勿写死机器相关数值）。"""

    job_limit_mb: int
    warn_mb: int
    backoff_s: tuple[int, ...]
    max_restart_per_hour: int
    relaunch_wait_s: int
    heartbeat_path: Path


def load_config() -> TerminalGuardConfig:
    """从 env 读配置；默认值即 SPEC §3.2 的初值（8GB 硬顶 / 6GB 预警）。"""
    job_limit_gb = env_float("TERMINAL_GUARD_JOB_LIMIT_GB", _DEFAULT_JOB_LIMIT_GB)
    warn_gb = env_float("TERMINAL_GUARD_WARN_GB", _DEFAULT_WARN_GB)
    if warn_gb >= job_limit_gb:
        raise ValueError(
            f"terminal_guard 配置非法: TERMINAL_GUARD_WARN_GB={warn_gb} 必须小于 "
            f"TERMINAL_GUARD_JOB_LIMIT_GB={job_limit_gb}（否则硬杀分支不可达, 守卫静默失效）"
        )

    configured_heartbeat = env_str_raw("TERMINAL_GUARD_HEARTBEAT").strip()
    heartbeat_path = (
        Path(configured_heartbeat)
        if configured_heartbeat
        else terminal_state_root() / "data" / "intel" / "heartbeat" / "terminal_guard.json"
    )

    return TerminalGuardConfig(
        job_limit_mb=int(job_limit_gb * 1024),
        warn_mb=int(warn_gb * 1024),
        backoff_s=_parse_backoff(env_str("TERMINAL_GUARD_BACKOFF_S", "30,60,120")),
        max_restart_per_hour=env_int(
            "TERMINAL_GUARD_MAX_RESTART_PER_HOUR", _DEFAULT_MAX_RESTART_PER_HOUR
        ),
        relaunch_wait_s=env_int("TERMINAL_GUARD_RELAUNCH_WAIT_S", _DEFAULT_RELAUNCH_WAIT_S),
        heartbeat_path=heartbeat_path,
    )


def _parse_backoff(raw: str) -> tuple[int, ...]:
    vals: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            v = int(part)
        except ValueError:
            # 畸形段如实留痕再跳过：静默 continue 会让「配置坏了」与「配置干净」不可分
            logger.debug("退避序列解析跳过非整数段: %r", part, exc_info=True)
            continue
        if v > 0:
            vals.append(v)
    return tuple(vals) if vals else _DEFAULT_BACKOFF_S


# ── 依赖（可注入，便于测试）───────────────────────────────────────────
def find_miniquote_pid() -> int | None:
    """遍历进程找 miniquote.exe 的 pid（psutil 为本项目强制依赖）。"""
    import psutil

    for proc in psutil.process_iter(attrs=["name", "pid"]):
        if (proc.info["name"] or "").lower() == _PROC_NAME:
            return int(proc.info["pid"])
    return None


def read_rss_mb(pid: int) -> float | Unknown:
    """读指定 pid 的 RSS（MB）。进程消失/无权限 → Unknown（fail-closed）。"""
    import psutil

    try:
        return psutil.Process(pid).memory_info().rss / (1024 * 1024)
    except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess) as exc:
        return Unknown(f"miniquote({pid}) rss 读取失败: {type(exc).__name__}")


def terminate_miniquote(pid: int) -> tuple[bool, str]:
    """终止 miniquote：先 terminate，超时升级 kill。返回 (是否成功, 详情)。"""
    import psutil

    try:
        proc = psutil.Process(pid)
    except (psutil.NoSuchProcess, psutil.AccessDenied) as exc:
        return False, f"打开进程失败: {type(exc).__name__}"
    try:
        proc.terminate()
        proc.wait(timeout=10)
        return True, "terminated"
    except psutil.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=5)
            return True, "killed_after_timeout"
        except Exception as exc:  # 升级 kill 也失败 → 如实上报
            return False, f"kill 失败: {type(exc).__name__}: {exc}"
    except Exception as exc:  # terminate 抛异常（非超时）
        return False, f"terminate 失败: {type(exc).__name__}: {exc}"


@dataclass(frozen=True)
class JobCheck:
    """Job 硬顶的单轮**实测**结论（不是 errno 猜测）。

    **``ok=True`` 的充要条件**：进程在该 Job 内 **且** 查得内存位 **且** 实际限额 == 配置。
    其余一律 ``ok=False``（2026-10-02 独立审计 P1-1：把「查不动」或「没有内存位」报成功，
    会让缺口静默）。

    ``state`` 取值与语义（判据面，供告警与心跳口径共用）：

    ========================== ==================================================
    ``verified``               在 Job 内且限额已复核 == 配置
    ``assigned``               本轮 assign 成功（随后照常复核限额）
    ``limit_reset``            实际限额与配置不符 → 已就地重设（含**下调**）
    ``holder_absent``          ``OpenJobObjectW`` **err=2**（对象不存在 ⇒ 持有者未运行）
    ``foreign_job``            进程被**另一个** Job 持有（err=50 实测成因）：本守卫永久
                               纳管不了，且**旧 Job 的限额可能仍在生效** ⇒ 要重新纳管只能
                               重启 miniquote/XtMiniQmt（**不等于**「无硬顶」）
    ``limit_unknown``          限额查不动（fail-closed，不算成功）
    ``no_memory_limit``        Job 没有内存硬顶且未能设上（真缺口）
    ``unavailable``            探测面不可知（平台/权限/API 失败）
    ========================== ==================================================
    """

    ok: bool
    state: str
    detail: str
    limit_mb: float | None = None


def _job_name(job_name: str | None) -> str:
    return job_name or wjo.JOB_NAME_DEFAULT


def inspect_job_object(pid: int, limit_mb: int, *, job_name: str | None = None) -> JobCheck:
    """复核/补齐 miniquote 的 Job 硬顶 —— **只与常驻持有者打交道，绝不自行新建 Job**。

    为什么不再自建（2026-10-01 真机实测，见 `common/win_job_object.py` docstring）：
    短命守卫自建 Job 会在退出时把**名字**带走（对象仍由成员保活、限额仍在），此后每轮
    只能新建空 Job 再 assign 已在旧 Job 中的进程 ⇒ `err=50`、限额既不可复核也不可重设
    ⇒ 真机表现为每分钟一条「硬顶未落实」critical 告警。正确形态是 `terminal_job_holder`
    长驻持句柄：名字不消失，本函数才能「打开 → 复核 → 必要时重设」。持有者缺失时如实报
    ``holder_absent``，由 `stack_watchdog` 互盯拉起。

    **诚实边界（2026-10-02 独立审计 P1-1/P1-2/P1-3 修正）**：
    · ``ok=True`` **只**在「查得内存位且实际限额 == 配置」时成立；查询 ``Unknown`` 报
      ``limit_unknown``、未设内存位报 ``no_memory_limit``，**都不算成功**；
    · 返回的 ``limit_mb`` 永远是可 JSON 化的有限值或 ``None``（绝不 ``inf`` —— 它会让整轮
      心跳+重启台账静默不落盘）；
    · ``holder_absent`` 只在 ``OpenJobObjectW`` **err=2（对象不存在）**时给出，其余打开失败
      归 ``unavailable``（不拿 errno 之外的失败替「持有者没跑」下结论）；
    · ``foreign_job`` = 进程已被**另一个** Job 持有（典型：上一任持有者留下的无名旧 Job），
      此时**旧限额可能仍在生效**，但本守卫永远纳管不了 ⇒ 只能重启行情进程才能重新纳管。
    """
    name = _job_name(job_name)
    if not wjo.supported():
        return JobCheck(False, "unavailable", "非 Windows 平台，Job Object 不可用")
    handle, err = wjo.open_job_with_errno(name)
    if handle is None:
        if err == 2:  # ERROR_FILE_NOT_FOUND：对象不存在 ⇒ 常驻持有者没在跑
            return JobCheck(False, "holder_absent", f"命名 Job 不存在（持有者未运行, err={err}）")
        return JobCheck(False, "unavailable", f"命名 Job 打不开 (err={err})")
    try:
        in_job = wjo.is_process_in_job(handle, pid)
        if isinstance(in_job, Unknown):
            return JobCheck(False, "unavailable", str(in_job))
        if not in_job:
            assigned = wjo.assign_process(handle, pid)
            if assigned is not True:
                in_any = wjo.is_process_in_any_job(pid)
                if in_any is True:
                    return JobCheck(
                        False,
                        "foreign_job",
                        f"进程已被另一个 Job 持有（无法纳入硬顶 Job；{assigned}）—— "
                        "若来自上一任持有者的无名旧 Job，其限额可能仍在生效，"
                        "要重新纳管只能重启 miniquote/XtMiniQmt",
                    )
                return JobCheck(False, "unavailable", str(assigned))
            state = "assigned"
        else:
            state = "verified"

        actual = wjo.query_process_memory_limit_mb(handle)
        if isinstance(actual, Unknown):
            return JobCheck(False, "limit_unknown", f"限额查不动: {actual}", None)
        if actual != float(limit_mb):
            # 双向重设：升（对抗历史小限额）与**降**（配置收紧，2026-10-02 审计 P2-2）
            reset = wjo.set_process_memory_limit_mb(handle, limit_mb)
            if isinstance(reset, Unknown):
                return JobCheck(False, "unavailable", f"限额重设失败: {reset}", actual)
            state = "limit_reset" if state == "verified" else state
            # 重设后**再复核**（不拿「调用成功」当「限额已生效」）
            actual = wjo.query_process_memory_limit_mb(handle)
            if isinstance(actual, Unknown):
                return JobCheck(False, "limit_unknown", f"重设后复核失败: {actual}", None)
        if actual is None or actual != float(limit_mb):
            return JobCheck(False, "no_memory_limit", "Job 内存硬顶未生效", actual)
        return JobCheck(True, state, state, actual)
    finally:
        # 关掉**本进程**的句柄是安全的：名字由常驻持有者继续持有（这正是持有者存在的意义）
        wjo.close_job(handle)


# ── 状态（当日/当小时重启计数，参照 paper_watchdog 三态纪律）─────────────
def _read_state(path: Path) -> dict[str, Any] | Unknown:
    """读 watchdog 自身状态；读不动 → Unknown（fail-closed 不动作）。"""
    if not path.exists():
        return {}
    try:
        payload = path.read_text(encoding="utf-8")
        data = __import__("json").loads(payload)
    except (OSError, ValueError) as exc:
        return Unknown(f"terminal_guard 状态读取失败: {type(exc).__name__}: {exc}")
    if not isinstance(data, dict):
        return Unknown("terminal_guard 状态非 JSON 对象")
    return data


def _write_state(path: Path, row: dict[str, Any]) -> None:
    try:
        atomic_write_json(path, row)
    except Exception as exc:  # 状态落盘失败不得阻断判活/告警
        logger.warning("terminal_guard 状态落盘失败 (non-fatal): %s", exc)


#: CMNC-05: dry-run 标志 —— 置位时 `_alert` 不发真实告警（帮助文案「不杀、不告警」契约）
_DRY_RUN_MODE = False


def _alert(title: str, message: str, *, level: str = "warning") -> None:
    if _DRY_RUN_MODE:
        logger.info("[dry-run 抑制告警] %s: %s", title, message)
        return
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(title=title, message=message, level=level, category="system")
    except Exception as exc:  # 告警失败不得阻断主逻辑
        logger.warning("terminal_guard 告警发送失败 (non-fatal): %s", exc)


# ── 主逻辑 ────────────────────────────────────────────────────────────
def run_once(
    cfg: TerminalGuardConfig,
    *,
    now: float | None = None,
    _find: Callable[[], int | None] = find_miniquote_pid,
    _rss: Callable[[int], float | Unknown] = read_rss_mb,
    _job: Callable[[int, int], JobCheck] = inspect_job_object,
    _term: Callable[[int], tuple[bool, str]] = terminate_miniquote,
) -> dict[str, Any]:
    """单次探测 → 判断 → 动作 → 心跳。依赖可注入（测试 mock）。

    判定口径：
    - 进程不在 → ``absent``（不动作，终端可能尚未启动行情进程）
    - RSS < warn → ``healthy``
    - warn ≤ RSS < job_limit → ``warn``（告警，不杀）
    - RSS ≥ job_limit → 过退避/封顶闸后有序重启，否则 ``cooldown``/``cap_reached``

    Job 硬顶：``_job`` 返回 ``JobCheck``（**实测**结论，非 errno 猜测）；缺口告警走
    ``_JOB_ALERT_COOLDOWN_SEC`` 冷却，状态逐轮如实进心跳（同态 1 小时一条，不刷屏）。
    """
    ts = now if now is not None else time.time()
    hour_key = time.strftime("%Y%m%d%H", _project_localtime(ts))
    row: dict[str, Any] = {
        "ts": ts,
        "pid": None,
        "rss_mb": None,
        "action": "noop",
        "reason": "",
        "relaunch_n": 0,
        "backoff_remaining_s": 0,
    }

    # 2026-09-30 审计 R3 C2：心跳文件同时是重启状态存储 —— absent/healthy/warn 等
    # 非重启行覆盖写时必须**携带**当小时重启台账（hour/relaunch_n/last_restart_ts），
    # 否则杀→进程消失（absent）→再超顶的循环里台账必被抹掉，指数退避与每小时
    # 封顶全部按「第一次」处理 ⇒ 有界 supervisor 变无限杀。prior 读不动（Unknown）
    # 时不携带（_decide_restart 对超顶+不可读有自己的 fail-closed 分支）。
    _prior = _read_state(cfg.heartbeat_path)
    if isinstance(_prior, dict) and _prior.get("hour") == hour_key:
        row["hour"] = hour_key
        row["relaunch_n"] = int(_prior.get("relaunch_n") or 0)
        if _prior.get("last_restart_ts"):
            row["last_restart_ts"] = float(_prior["last_restart_ts"])
    # Job 告警冷却基准同样必须跨行携带（与重启台账同纪律）：不携带 = 每轮重新告警，
    # 正是 2026-10-01 修复前每分钟一条 critical 的成因。
    _job_alert_ts = 0.0
    if isinstance(_prior, dict) and _prior.get("job_alert_ts"):
        _job_alert_ts = float(_prior["job_alert_ts"])
        row["job_alert_ts"] = _job_alert_ts

    pid = _find()
    if pid is None:
        row["action"] = "absent"
        row["reason"] = "miniquote 进程不在"
        _write_state(cfg.heartbeat_path, row)
        return row

    row["pid"] = pid

    # Job 硬顶复核（与常驻持有者对话；缺口=防线缺失 → 冷却告警，不阻断 RSS 监控）
    job = _job(pid, cfg.job_limit_mb)
    row["job_object_ok"] = bool(job.ok)
    row["job_object_state"] = job.state
    row["job_object_detail"] = job.detail
    # 只写**有限**值：inf/None 不得进心跳（inf 会让 allow_nan=False 抛错 ⇒ 整轮心跳与
    # 重启台账静默不落盘；2026-10-02 独立审计 P1-2 实测）
    if job.limit_mb is not None and math.isfinite(float(job.limit_mb)):
        row["job_limit_mb"] = round(float(job.limit_mb), 1)
    if not job.ok and ts - _job_alert_ts >= _JOB_ALERT_COOLDOWN_SEC:
        row["job_alert_ts"] = ts
        # foreign_job 与「无硬顶」是两种不同事实：前者旧 Job 的限额**可能仍在生效**，
        # 且不可自愈（进程不可移出 Job）—— 文案不得笼统说成「硬顶未落实」。
        if job.state == "foreign_job":
            _alert(
                "miniquote Job 不可纳管（旧 Job 残留）",
                f"pid={pid} —— {job.detail}；本守卫无法复核该旧 Job 的限额（可能仍在生效），"
                f"同态告警按 {_JOB_ALERT_COOLDOWN_SEC:.0f}s 冷却。",
                level="critical",
            )
        else:
            _alert(
                "miniquote Job Object 硬顶未落实",
                f"pid={pid} state={job.state} —— {job.detail}；"
                f"同态告警按 {_JOB_ALERT_COOLDOWN_SEC:.0f}s 冷却，期间状态见心跳 "
                f"job_object_state。",
                level="critical",
            )

    rss = _rss(pid)
    if is_unknown(rss):
        row["action"] = "alert_only"
        row["reason"] = f"rss_unreadable({rss})"
        _alert(
            "miniquote RSS 不可读",
            f"pid={pid} RSS 读值未知（{rss}）—— 按纪律不动作，请人工核查。",
            level="critical",
        )
        _write_state(cfg.heartbeat_path, row)
        return row

    row["rss_mb"] = round(float(rss), 1)

    if rss < cfg.warn_mb:
        row["action"] = "healthy"
        row["reason"] = "rss 正常"
    elif rss < cfg.job_limit_mb:
        row["action"] = "warn"
        row["reason"] = "rss 预警区间"
        _alert(
            "miniquote RSS 进入预警区间",
            f"pid={pid} RSS={rss:.1f}MB（预警线 {cfg.warn_mb}MB / 硬顶 {cfg.job_limit_mb}MB）。",
            level="warning",
        )
    else:
        _decide_restart(cfg, row, pid, rss, ts, _term)

    _write_state(cfg.heartbeat_path, row)
    return row


def _decide_restart(
    cfg: TerminalGuardConfig,
    row: dict[str, Any],
    pid: int,
    rss: float,
    ts: float,
    _term: Callable[[int], tuple[bool, str]],
) -> None:
    """RSS ≥ 硬顶：过退避 + 每小时封顶闸后有序重启（有界）。"""
    prior = _read_state(cfg.heartbeat_path)
    if is_unknown(prior):
        row["action"] = "alert_only"
        row["reason"] = "state_unreadable"
        _alert(
            "miniquote 超硬顶但重启计数不可读",
            f"pid={pid} RSS={rss:.1f}MB 超硬顶 {cfg.job_limit_mb}MB，但 watchdog 状态读不动（{prior}），"
            "无法保证重启上限，按纪律不动作，请人工核查。",
            level="critical",
        )
        return

    # 当小时重启计数（跨小时归零）
    hour_key = time.strftime("%Y%m%d%H", _project_localtime(ts))
    relaunch_n = int(prior.get("relaunch_n") or 0) if prior.get("hour") == hour_key else 0
    last_ts = float(prior.get("last_restart_ts") or 0) if prior.get("hour") == hour_key else 0.0

    if relaunch_n >= cfg.max_restart_per_hour:
        row["action"] = "cap_reached"
        row["reason"] = "relaunch_cap_reached"
        row["relaunch_n"] = relaunch_n
        _alert(
            "miniquote 反复暴涨已触重启封顶",
            f"pid={pid} 当小时第 {relaunch_n} 次重启后仍超硬顶，停止自动重启，转人工排障。",
            level="critical",
        )
        return

    # 指数退避
    backoff = cfg.backoff_s[min(relaunch_n, len(cfg.backoff_s) - 1)]
    if last_ts > 0 and (ts - last_ts) < backoff:
        row["action"] = "cooldown"
        row["reason"] = "backoff"
        row["relaunch_n"] = relaunch_n
        row["backoff_remaining_s"] = round(backoff - (ts - last_ts), 1)
        return

    ok, detail = _term(pid)
    row["relaunch_n"] = relaunch_n + 1 if ok else relaunch_n
    row["action"] = "restart" if ok else "restart_failed"
    row["reason"] = detail
    if ok:
        row["hour"] = hour_key
        row["last_restart_ts"] = ts
        _alert(
            "miniquote 超硬顶已有序重启",
            f"pid={pid} RSS={rss:.1f}MB 超硬顶 {cfg.job_limit_mb}MB，已终止（当小时第 {row['relaunch_n']} 次）。"
            f"等待 XtMiniQmt 重拉行情进程；引擎侧将自动重连重订阅。若 {cfg.relaunch_wait_s}s 后未重拉，"
            "需人工/受控重启 XtMiniQmt。",
            level="critical",
        )
    else:
        _alert(
            "miniquote 超硬顶但终止失败",
            f"pid={pid} RSS={rss:.1f}MB 超硬顶，但终止失败（{detail}），请人工核查。",
            level="critical",
        )


# ── 入口 ──────────────────────────────────────────────────────────────
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="miniquote 内存有界守卫（单次探测）")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只判不动作（不杀、不告警、不 assign Job Object；心跳写独立诊断文件）",
    )
    args = parser.parse_args(argv)

    try:
        cfg = load_config()
    except Exception:  # 配置故障必须交给计划任务哨兵
        logger.exception("terminal guard 配置加载失败")
        return 2
    if args.dry_run:
        # CMNC-05 (anchor-wave3): 旧实现 dry-run="return 0" 直接短路 —— 不探测、
        # 不判，与 help「只判不动作」不符。改为照常 run_once（探测 + 判定）。
        # IND-01 (独立审计 #6874): 但 CMNC-05 让 dry-run 写**生产**心跳文件，而该
        # 文件同时是重启台账（relaunch_n / last_restart_ts / hour）与 L2 闸
        # scripts/check_terminal_budget.py 的唯一判据 —— 注入的 _no_kill 返回
        # ok=True 会让 _decide_restart 把「没发生的重启」记成 action=restart 并
        # relaunch_n+1、写退避基准。后果双向且都静默：① 真守卫下一轮撞封顶
        # cap_reached 或撞退避 cooldown ⇒ 真超硬顶时**拒杀**（最后防线 fail-open）；
        # ② L2 闸见 relaunch_n ≥ 封顶 ⇒ 假红。一次人工诊断即可让守卫失效一小时，
        # 故 dry-run 落**独立诊断文件**，生产心跳零写入。CMNC-05 担心的「误部署
        # dry-run 到计划任务 → 心跳缺失」不是假红而是**真红**（那种部署确实零保护），
        # 响亮地红比绿着失效安全。_job 同理注入 no-op：assign Job Object 属「动作」，
        # 不在契约的例外清单里。
        global _DRY_RUN_MODE
        _DRY_RUN_MODE = True
        dry_cfg = replace(
            cfg,
            heartbeat_path=cfg.heartbeat_path.with_name(f"{cfg.heartbeat_path.stem}.dry_run.json"),
        )

        def _no_kill(pid: int) -> tuple[bool, str]:
            return True, "dry-run(未真杀)"

        def _no_job(pid: int, job_limit_mb: int) -> JobCheck:
            return JobCheck(True, "dry_run", "dry-run 未做 Job 动作（诊断态不改动被守卫进程）")

        try:
            row = run_once(dry_cfg, _job=_no_job, _term=_no_kill)
        except Exception:  # 诊断入口也必须暴露失败码
            logger.exception("terminal guard dry-run 探测失败")
            return 2
        finally:
            _DRY_RUN_MODE = False
        logger.info(
            "terminal guard [dry-run] pid=%s action=%s rss=%s reason=%s "
            "（未杀进程、未 assign Job Object、未发告警；诊断心跳 → %s）",
            row.get("pid"),
            row.get("action"),
            row.get("rss_mb"),
            row.get("reason"),
            dry_cfg.heartbeat_path,
        )
        return 0

    try:
        row = run_once(cfg)
    except Exception:  # 入口异常不得被 pythonw 静默吞掉
        logger.exception("terminal guard 探测失败")
        return 2
    logger.info(
        "terminal guard pid=%s action=%s rss=%s reason=%s relaunch_n=%s",
        row.get("pid"),
        row.get("action"),
        row.get("rss_mb"),
        row.get("reason"),
        row.get("relaunch_n"),
    )
    # 计划任务合同：探测不可读、Job Object 缺失或重启失败必须向哨兵返回 2。
    # healthy/warn/absent/cooldown/restart 表示本轮已完成判定，返回 0。
    failed_actions = {"alert_only", "restart_failed", "cap_reached"}
    if row.get("action") in failed_actions or row.get("job_object_ok") is False:
        return 2
    return 0


if __name__ == "__main__":
    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging(level=logging.INFO)
    raise SystemExit(main())
