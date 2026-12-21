"""进程探测/判型/回收原语栈 —— ebb↔mc launcher 共享权威家（RD-601 / 裁决 A-6, 2026-09-22）。

收敛前现状（证据包 ``docs/audit-archive/batch-20260930/冗余消除专项_第1-2波_证据包_20260922.md`` RD-601）：
``intel/ebb/launcher.py`` 与 ``intel/momentum_confirm/launcher.py`` 各持一份
~300 行同构的进程管理栈（tasklist 探测 / wmic+PowerShell cmdline / 身份判型 /
taskkill 回收 / venv 解释器），且有 **5 组「同 bug 双修」**分叉实证（LV-B5-01
tasklist 两义、LV-B5-02/MC-F1 wmic 24H2 移除、B8-W4 unknown 判向、2026-08-25
空 pid 预留）——下一处修复仍需双改，漏改侧即双开/拒拉分叉。

本模块收编该栈为唯一实现；ebb/mc 差异经**钩子参数**保留，不再复制源码：

- 判型特征参数化：ebb = ``run_hft_engine + --paper-real + --ebb``；mc =
  ``run_hft_engine + --paper-real`` 且**不含** ``--ebb``（防姊妹引擎互杀）；
- 回收前 tasklist 预清（R3-12，mc 侧修复）：``tasklist_preclear=True`` 时启用；
  ebb 保持「classify 先行」判序（其 stale 回收路径先过 pid_alive，判序差异
  有既有钉子锁定，不在此合并）；
- 判活/回收入口接受 ``is_windows`` / ``classify`` / ``is_alive`` / ``tasklist_probe``
  钩子——launcher 模块级同名包装函数把这些钩子绑到**本模块全局名**上，使既有
  测试的 monkeypatch 面（patch launcher 属性即可生效）原样可用。

判向纪律（收敛自两侧修复史，改动前必读）：

- tasklist 返回 None 有**两义**（进程不存在 / 探测失败），以
  ``_tasklist_probe_failed`` 标志区分（LV-B5-01 / R2-B8）——探测失败须保守认
  存活，不得 unlink pid 文件重拉（误删活引擎 pid → 双实例）；
- cmdline 探测失败（wmic 缺失/超时）→ 身份 ``unknown``，调用方 fail-closed
  （B8-W4）：宁可拒杀/拒拉也不误杀无关进程；
- wmic 在 Win11 24H2+ 已移除 → PowerShell Get-CimInstance 回退（LV-B5-02/MC-F1）；
- 系统工具子进程必须 ``CREATE_NO_WINDOW``（pythonw 宿主防弹窗，2026-09-14
  弹窗风暴）+ 显式 ``encoding="gbk", errors="replace"``（中文 Windows 输出为
  GBK；text=True 无显式编码时解码崩在 reader 线程被吞 → stdout 静默变 None，
  #5473 同族）。
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Callable

from my_trader_pkg.common.unknown import Unknown, is_unknown

logger = logging.getLogger("common.process_guard")

#: 系统查询墙钟上限（无超时会让拉起/回收任务无限期卡死; 两 launcher 原值即 20.0）。
SUBPROC_TIMEOUT = 20.0

# tasklist/wmic/taskkill 等控制台工具子进程必须带 CREATE_NO_WINDOW:
# pythonw（无控制台）宿主下不带会经 Win11 默认终端闪可见窗口抢焦点
# （2026-09-14 弹窗风暴同根因, 详见 qmt_finder._NO_WINDOW 注释）；
# 非 Windows 平台该常量为 0，等价不传。
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

#: 最近一次 tasklist 探测是否失败（None 的两义判别标志; LV-B5-01/R2-B8）。
_tasklist_probe_failed = False
_tasklist_lock = threading.RLock()

#: pid 身份三态（classify 返回值）。
KIND_UNKNOWN = "unknown"
KIND_FOREIGN = "foreign"


def read_pid(path: Path) -> int | None:
    """pid 文件读取（纯数字内容）；缺失/非数字/非正数 → None。"""
    try:
        pid = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return None
    return pid if pid > 0 else None


def tasklist_row(pid: int) -> list[str] | None:
    """tasklist CSV 单行 —— 精确 PID 列匹配（修复子串误匹配: pid=1988 会误中 19880）。

    LV-B5-01: 返回 None 有两义（进程不存在 / 探测失败），调用方以
    ``_tasklist_probe_failed`` 区分。
    """
    global _tasklist_probe_failed
    with _tasklist_lock:
        _tasklist_probe_failed = False
        try:
            r = subprocess.run(  # nosec B607 —— tasklist 只读查询
                ["tasklist", "/fi", f"PID eq {pid}", "/fo", "csv", "/nh"],
                capture_output=True,
                check=False,
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=SUBPROC_TIMEOUT,
                creationflags=NO_WINDOW,
            )
        except (subprocess.TimeoutExpired, OSError) as e:
            # 无超时兜底时系统繁忙会让拉起/回收任务无限期卡住
            logger.warning("tasklist 查询失败/超时 (pid=%s): %r", pid, e)
            _tasklist_probe_failed = True
            return None
        returncode = getattr(r, "returncode", 0)
        if returncode != 0:
            logger.warning("tasklist 返回失败码 (pid=%s, rc=%s)", pid, returncode)
            _tasklist_probe_failed = True
            return None
        for line in (r.stdout or "").splitlines():
            cells = [c.strip().strip('"') for c in line.split('","')]
            if len(cells) >= 2 and cells[1] == str(pid):
                return cells
        return None


def tasklist_probe(pid: int) -> tuple[list[str] | None, bool]:
    """锁内取 (row, 探测失败位) —— 保证两义标志与行结果同源配对。"""
    with _tasklist_lock:
        row = tasklist_row(pid)
        return row, _tasklist_probe_failed


def probe_with_lock(
    row_fn: Callable[[int], list[str] | None], pid: int
) -> tuple[list[str] | None, bool]:
    """用调用方提供的 row 函数（如 launcher 模块全局 ``_tasklist_row``，测试
    monkeypatch 面）做锁内探测，返回 (row, 探测失败位)。

    row_fn 为薄转发时本函数与 process_guard 的锁可重入（RLock），不会自锁。
    """
    with _tasklist_lock:
        return row_fn(pid), _tasklist_probe_failed


def proc_cmdline(pid: int) -> str | Unknown:
    """进程命令行（Windows wmic + PowerShell 回退; POSIX /proc/<pid>/cmdline）。

    取不到（wmic 缺失/超时/POSIX 无权限）返回 ``Unknown``（读值未知）→
    ``classify_engine_pid`` 映射身份 ``unknown``，调用方 fail-closed。
    LV-B5-02/MC-F1: wmic 在 Win11 24H2+ 已移除（本机 build 26200 实证
    FileNotFoundError）→ cmdline 恒不可得 → pid 恒 unknown → 停机/回收拒杀
    结构性失效。补 PowerShell Get-CimInstance 回退。

    exec-20260926 三态收敛: 旧实现把「探测失败」折叠成 ``None``（与
    「进程已退出无 cmdline」同形）; 迁 ``Unknown`` 后消费点显式 ``is_unknown``
    分派，判向不变（两者都 → 身份 ``unknown`` = 保守拒杀/拒拉）。
    """
    if os.name == "nt":
        try:
            r = subprocess.run(  # nosec B607 —— wmic 只读查询, 参数为内部整数 pid
                [
                    "wmic",
                    "process",
                    "where",
                    f"processid={pid}",
                    "get",
                    "commandline",
                    "/format:list",
                ],
                capture_output=True,
                check=False,
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=SUBPROC_TIMEOUT,
                creationflags=NO_WINDOW,
            )
            for _line in (r.stdout or "").splitlines():
                if _line.strip().lower().startswith("commandline="):
                    cmd = _line.split("=", 1)[1].strip() or None
                    if cmd:
                        return cmd
        except (OSError, subprocess.TimeoutExpired) as e:
            # wmic 探测失败回退 PowerShell (留痕不静默)
            logger.debug("wmic 探测失败, 回退 PS: %r", e)
        try:
            r2 = subprocess.run(  # nosec B607 —— 只读 CIM 查询, pid 为内部整数
                [
                    "powershell",
                    "-NoProfile",
                    "-Command",
                    f"(Get-CimInstance Win32_Process -Filter 'ProcessId={pid}').CommandLine",
                ],
                capture_output=True,
                check=False,
                text=True,
                encoding="gbk",
                errors="replace",
                timeout=SUBPROC_TIMEOUT,
                creationflags=NO_WINDOW,
            )
        except (OSError, subprocess.TimeoutExpired) as e:
            logger.warning("cmdline 探测失败 (pid=%s, wmic+PS 均不可得): %r", pid, e)
            return Unknown("cmdline probe failed")
        return (r2.stdout or "").strip() or Unknown(f"cmdline empty for pid={pid}")
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        return raw.replace(b"\x00", b" ").decode("utf-8", errors="replace").strip() or Unknown(
            f"cmdline empty for pid={pid}"
        )
    except OSError as e:
        logger.warning("cmdline 读取失败 (pid=%s): %r", pid, e)
        return Unknown("cmdline read failed")


def classify_engine_pid(
    pid: int,
    *,
    label: str,
    required_markers: tuple[str, ...],
    forbidden_markers: tuple[str, ...] = (),
    cmdline: Callable[[int], str | Unknown] | None = None,
) -> str:
    """判定 pid 身份: ``label`` / ``foreign`` / ``unknown``（特征参数化）。

    - ebb: required = (run_hft_engine, --paper-real, --ebb)；
    - mc: required = (run_hft_engine, --paper-real), forbidden = (--ebb,)
      —— 仅 --paper-real 会把姊妹引擎误判为本引擎。
    cmdline 探测失败（wmic 缺失/超时）→ unknown，调用方 fail-closed。
    ``cmdline`` 钩子供 launcher 绑到本模块全局 ``_proc_cmdline``（测试 patch 面）。
    """
    cmd = (cmdline or proc_cmdline)(pid)
    if cmd is None or is_unknown(cmd):
        return KIND_UNKNOWN
    if all(m in cmd for m in required_markers) and not any(m in cmd for m in forbidden_markers):
        return label
    return KIND_FOREIGN


def pid_file_alive(
    path: Path,
    *,
    is_windows: bool,
    classify: Callable[[int], str],
    tasklist_probe_hook: Callable[[int], tuple[list[str] | None, bool]] | None = None,
    log: logging.Logger | None = None,
) -> bool:
    """pid 文件对应进程是否存活**且确为本域引擎**（pid 复用防线）。

    只比对 PID 号会被 pid 复用骗到（机器重启后 pid 文件残留、旧号被别的进程
    占用）：误判「已存活」→ 该实例永不重启；反向在回收路径上还可能误杀无关
    进程。Windows 侧追加映像名校验 + cmdline 引擎特征校验（classify 钩子）。

    - tasklist 返回 None 且探测失败 → **保守认存活**（不 unlink/不重拉，防活
      引擎双开；下一轮 watchdog 复核）（LV-B5-01）；
    - cmdline 不可得（unknown）→ 保守按存活（fail-closed，与 force_kill 的
      unknown 拒杀判向一致）（B8-W4）；
    - ``tasklist_probe_hook``: launcher 模块传入「绑到本模块全局 ``_tasklist_row``
      的探测函数」以保留测试 monkeypatch 面；None → 用共享 tasklist_probe。
    """
    lg = log or logger
    pid = read_pid(path)
    if pid is None:
        return False
    if is_windows:
        row, probe_failed = (
            tasklist_probe_hook(pid) if tasklist_probe_hook is not None else tasklist_probe(pid)
        )
        if row is None:
            if probe_failed:
                # 探测失败 ≠ 进程不存在 —— 保守认存活, 不 unlink/不重拉
                lg.warning("tasklist 探测失败, pid=%s 保守认存活 (不重拉)", pid)
                return True
            return False
        if "python" not in (row[0] or "").lower():
            lg.warning("pid %s 映像为 %r 而非 python → 判定陈旧 pid 文件", pid, row[0])
            return False
    else:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            # ESRCH: 进程确实不存在 → 判死（可安全清 pid + 重拉）
            return False
        except OSError:
            # EPERM 等: 进程存在但无权限探测 → **保守认存活**（fail-closed）。
            # 旧实现把 EPERM 与 ESRCH 同返 False ⇒ 判「已死」→ unlink + 重拉 ⇒
            # 活引擎双开（与 _terminal_bootstrap.py 的 ProcessLookupError/
            # PermissionError 拆分形态对齐）。
            lg.warning("pid %s kill(0) 探测失败 (存在但无权限?), 保守认存活", pid)
            return True
    kind = classify(pid)
    if kind == KIND_FOREIGN:
        lg.warning("pid %s 存在但并非本域引擎 → 判定陈旧 pid 文件", pid)
        return False
    if kind == KIND_UNKNOWN:
        lg.warning("pid %s 身份探测不可得 (unknown) → 保守按存活处理", pid)
        return True
    return True


def _force_kill_now(
    path: Path,
    *,
    is_windows: bool,
    classify: Callable[[int], str],
    is_alive: Callable[[Path], bool],
    label: str,
    tasklist_preclear: bool = False,
    tasklist_probe_hook: Callable[[int], tuple[list[str] | None, bool]] | None = None,
    log: logging.Logger | None = None,
) -> bool:
    """强制回收残留引擎进程（cmdline 级身份校验，防 pid 漂移误杀他进程）。

    - 本域引擎: 终止后清 pid 文件, 返回 True;
    - foreign（明确非本引擎, 含姊妹引擎）: 拒杀, 清陈旧 pid, 返回 True
      （可安全继续拉起）;
    - unknown（cmdline 不可得）: 拒杀、不删 pid、返回 False —— 禁止谎报回收成功。

    ``tasklist_preclear``（R3-12，mc 侧修复）: Windows 回收前先 tasklist 预清——
    ``row is None`` 有二义（进程不存在 / 探测失败），原实现合流处理会提前
    ``return True`` 既谎报「回收成功」又 unlink pid 文件，且使下方身份判定整段
    不执行 → watchdog 重拉 → 活引擎 + 新实例双开。ebb 侧保持 classify 先行
    判序（stale 回收路径先过 pid_alive；判序差异由两侧既有钉子锁定，不在此合并）。
    """
    lg = log or logger
    pid = read_pid(path)
    if pid is None:
        return False
    if is_windows and tasklist_preclear:
        row, probe_failed = (
            tasklist_probe_hook(pid) if tasklist_probe_hook is not None else tasklist_probe(pid)
        )
        if row is None and probe_failed:
            lg.error(
                "无法确认 pid=%s 身份 (tasklist 探测失败), 拒杀且保留 pid 文件 (fail-closed)",
                pid,
            )
            return False
        if row is None or "python" not in (row[0] or "").lower():
            if row is not None:
                lg.warning("pid 文件指向非 python 进程 (%s), 拒杀, 按陈旧文件清理", row[0])
            with contextlib.suppress(OSError):
                path.unlink()
            return True
    kind = classify(pid)
    if kind == KIND_UNKNOWN:
        lg.error(
            "无法确认 pid=%s 身份 (cmdline 不可得), 拒杀且保留 pid 文件 (fail-closed)",
            pid,
        )
        return False
    if kind == KIND_FOREIGN:
        lg.warning("pid 文件指向进程并非 %s 引擎 (pid=%s), 拒杀, 按陈旧文件清理", label, pid)
        with contextlib.suppress(OSError):
            path.unlink()
        return True
    if is_windows:
        try:
            subprocess.run(  # nosec B607 —— taskkill 只杀已确认身份的残留引擎
                # /T 连子孙进程一并回收 (引擎会派生工作子进程)
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                capture_output=True,
                check=False,
                text=True,
                # 中文 Windows 的 taskkill 输出 GBK; text=True 无显式编码时
                # reader 线程解码崩, 异常被线程机制吞掉 → stdout 静默变 None
                # 且不抛给调用方。2026-09-14 #5473 同文件同族漏站点。
                encoding="gbk",
                errors="replace",
                timeout=SUBPROC_TIMEOUT,
                creationflags=NO_WINDOW,
            )
        except (subprocess.TimeoutExpired, OSError) as e:
            lg.warning("taskkill 失败/超时 (pid=%s): %r", pid, e)
            return False
    else:
        try:
            os.kill(pid, 9)
        except OSError:
            return False
    if not is_alive(path):
        with contextlib.suppress(OSError):
            path.unlink()
        return True
    return False


def force_kill_engine(
    path: Path,
    *,
    is_windows: bool,
    classify: Callable[[int], str],
    is_alive: Callable[[Path], bool],
    label: str,
    tasklist_preclear: bool = False,
    tasklist_probe_hook: Callable[[int], tuple[list[str] | None, bool]] | None = None,
    graceful_request_file: Path | None = None,
    grace_timeout: float | None = None,
    log: logging.Logger | None = None,
) -> bool:
    """回收残留引擎；``graceful_request_file`` 非空时先请求优雅停机再回落强杀。

    计划任务收盘回收（``graceful_request_file`` 提供）必须走优雅通道：paper 引擎的
    journal 会话证据只有引擎自证执行排空后才清理，硬杀会留下 ``.active.*`` ⇒
    次日启动被 ``assert_paper_journal_healthy`` 拒启。启动期残留/看门狗回收保持
    原强杀语义（不传该参数时行为逐字段不变）。
    """
    if graceful_request_file is not None:
        return stop_engine_gracefully(
            path,
            stop_request_file=graceful_request_file,
            is_windows=is_windows,
            classify=classify,
            is_alive=is_alive,
            force_kill=lambda target: _force_kill_now(
                target,
                is_windows=is_windows,
                classify=classify,
                is_alive=is_alive,
                label=label,
                tasklist_preclear=tasklist_preclear,
                tasklist_probe_hook=tasklist_probe_hook,
                log=log,
            ),
            label=label,
            grace_timeout=grace_timeout,
            log=log,
        )
    return _force_kill_now(
        path,
        is_windows=is_windows,
        classify=classify,
        is_alive=is_alive,
        label=label,
        tasklist_preclear=tasklist_preclear,
        tasklist_probe_hook=tasklist_probe_hook,
        log=log,
    )


def stop_engine_gracefully(
    path: Path,
    *,
    stop_request_file: Path,
    is_windows: bool,
    classify: Callable[[int], str],
    is_alive: Callable[[Path], bool],
    force_kill: Callable[[Path], bool],
    label: str,
    grace_timeout: float | None = None,
    log: logging.Logger | None = None,
) -> bool:
    """计划任务收盘回收：**先请求引擎优雅停机，超时才回落强杀**。

    为什么不能直接 taskkill /F（2026-11-30 G5-b 单引擎实测）：paper 运行面的
    journal 会话证据（``.active.*``）只有在引擎自己证明「执行已排空 + 节点
    STOPPED」后才清理；硬杀会把它留在磁盘上，下次启动
    ``assert_paper_journal_healthy`` 以「未对账」**拒启** —— MC 五户/ebb 引擎
    是「每日 15:05 回收、次日 09:28 拉起」的 paper 常驻进程，硬杀会让次日全户
    拒启（5 日证据链第 2 天即断）。

    通道：写 ``MT_ENGINE_STOP_FILE`` 请求文件（引擎 ``_run`` 内的 watcher 轮询到
    即置停止位走优雅关停链）。**不用 CTRL_BREAK**：计划任务/pythonw 无控制台，
    ``GenerateConsoleCtrlEvent`` 跨会话不可靠 —— 文件轮询是唯一稳定的外部请求
    通道。身份纪律与 ``force_kill_engine`` 完全一致：unknown 拒杀 fail-closed、
    foreign 只清陈旧 pid。grace 到期仍未退 ⇒ 回落 ``force_kill``（失败收口不放松）。
    """
    lg = log or logger
    pid = read_pid(path)
    if pid is None:
        return False
    kind = classify(pid)
    if kind == KIND_UNKNOWN:
        lg.error("无法确认 pid=%s 身份 (cmdline 不可得), 拒杀且保留 pid 文件 (fail-closed)", pid)
        return False
    if kind == KIND_FOREIGN:
        lg.warning("pid 文件指向进程并非 %s 引擎 (pid=%s), 拒杀, 按陈旧文件清理", label, pid)
        with contextlib.suppress(OSError):
            path.unlink()
        return True
    try:
        stop_request_file.parent.mkdir(parents=True, exist_ok=True)
        stop_request_file.write_text(
            json.dumps(
                {"request": "graceful_stop", "pid": pid, "ts": time.time()},
                allow_nan=False,
            ),
            encoding="utf-8",
        )
    except OSError as exc:
        lg.warning("优雅停机请求文件写入失败 (%s): %r，直接回落强杀", stop_request_file, exc)
        return force_kill(path)
    lg.info("%s 引擎优雅停机请求已落盘: %s (pid=%s)", label, stop_request_file, pid)
    if grace_timeout is None:
        from my_trader_pkg.env_utils import env_float

        grace_timeout = env_float("MT_ENGINE_STOP_GRACE_SEC", 22.0)
    deadline = time.monotonic() + max(0.0, float(grace_timeout))
    while time.monotonic() < deadline:
        if not is_alive(path):
            with contextlib.suppress(OSError):
                path.unlink()
            with contextlib.suppress(OSError):
                stop_request_file.unlink()
            lg.info("%s 引擎优雅停机完成 (pid=%s)，journal 会话证据已由引擎自证清理", label, pid)
            return True
        time.sleep(0.2)
    lg.warning(
        "%s 引擎 %.0fs 内未按优雅请求退出 (pid=%s)，回落强杀（会话证据可能需要人工对账）",
        label,
        float(grace_timeout),
        pid,
    )
    return force_kill(path)


def venv_python(root: Path, *, is_windows: bool) -> str:
    """引擎子进程解释器: 权威 venv python（缺失回落 ``sys.executable``）。

    计划任务 bat 用基础 pythonw 拉起 launcher, 而 ``run_hft_engine`` 的解释器
    守卫（interpreter_guard, #3999）只放行 ``my_trader/.venv`` → ``sys.executable``
    透传基础解释器会被 FATAL 拒启（2026-08-25 实跑实证, ebb/mc 同修）。
    """
    cand = (
        root / ".venv" / "Scripts" / "python.exe"
        if is_windows
        else root / ".venv" / "bin" / "python"
    )
    return str(cand) if cand.is_file() else sys.executable


__all__ = [
    "KIND_FOREIGN",
    "KIND_UNKNOWN",
    "NO_WINDOW",
    "SUBPROC_TIMEOUT",
    "classify_engine_pid",
    "force_kill_engine",
    "pid_file_alive",
    "probe_with_lock",
    "proc_cmdline",
    "read_pid",
    "tasklist_probe",
    "tasklist_row",
    "venv_python",
]
