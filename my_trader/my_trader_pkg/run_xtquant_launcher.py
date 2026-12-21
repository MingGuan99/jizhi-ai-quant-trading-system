"""迅投 MiniQMT 单通道一键启动器。

自动探测本机 QMT 安装 → 设环境变量 → 启动 Web Monitor + HFT Engine。

用法::

    # 命令行（自动探测 QMT，带 Web Monitor）
    python run_xtquant_launcher.py

    # 指定标的
    python run_xtquant_launcher.py --symbols 600000.SH,000001.SZ

    # 仅 Web：跳过交易栈、QMT 探测和客户任务注册
    python run_xtquant_launcher.py --web-only

    # 跳过 Web Monitor（仅引擎，无前端）
    python run_xtquant_launcher.py --no-web
"""

from __future__ import annotations

import sys

# ── 安装目录零写入（2026-09-25 R12-D 真机验收；2026-10-01 G10 审计前移）─────
# 官方 MSI 装在 <INSTDIR>。本 launcher 与其派生的 web/engine/worker/ai 都由
# <INSTDIR>\resources\.python-embedded\python.exe 运行, 被 import 的业务源码在
# <INSTDIR>\resources\app。CPython 默认把每个被 import 模块的 .pyc 写到**源文件
# 旁的 __pycache__** ⇒ 装后一跑即在安装目录内长字节码缓存 (实测一次运行
# 390 文件 / 7,974,843 B):
#   · resources\.python-embedded\**\__pycache__  365 文件 / 7,620,515 B
#     —— 属 MSI File 表载荷 (卸载会删), 但每次重装后首跑必重写, mtime 漂移;
#   · resources\app\my_trader_pkg\**\__pycache__  25 文件 / 354,328 B
#     —— **不在载荷内** ⇒ 卸载不清、随使用无限增长 (更严重的那一半)。
# 与 delivery_chain_reconciliation.md §1 铁律 3「运行期写绝不可落在安装目录」同族。
# 治法 = 让解释器不写字节码, 两层各管一段:
#   ① 本进程 —— 嵌入解释器 stdlib 也在安装目录内, 置位必须先于**一切** import
#      (含 stdlib; 2026-10-01 G10 审计前移, 等价 `python -B`, 纯进程内开关);
#   ② 子进程 —— _run_subprocess 是四个子进程的统一创建漏斗(漏斗外调用点就地
#      显式注入), 在漏斗处统一注入 PYTHONDONTWRITEBYTECODE=1 ⇒ 孙进程一并覆盖。
# 语义中性: 只禁 .pyc 落盘, 出处见 .trae/rules/windows_installer.md §1 铁律 11。
sys.dont_write_bytecode = True
from typing import Any, Callable
import argparse
import atexit
import contextlib
import logging
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
#: 代码根（``my_trader/``）的**公有只读入口**（2026-11-13 清偿 tests_assert_private）：
#: 测试与外部消费方断言「子进程 PYTHONPATH 首项 = 代码根」这类契约时应读本名字，
#: 不再直取私有的 ``_ROOT``。``_ROOT`` 保留不动 —— 本文件内既有引用与历史调用方
#: 零改动；二者是**同一对象**（别名，不是第二处路径推导）。
PROJECT_ROOT = _ROOT
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

# #4573 (I-P2-09) 收编后 import 必须在 sys.path 引导之后 —— 子进程
# (sys.executable 全新解释器) 无 pytest 的 sys.path 继承, 顶层提前 import
# my_trader_pkg 会 ModuleNotFoundError → --help rc=1 (08-29 23:40 轮 4b 红)
from my_trader_pkg.common import engine_start_failure
from my_trader_pkg.common import license as license_common
from my_trader_pkg.common import singleflight
from my_trader_pkg.common.miniqmt_launch import (
    MINIQMT_LAUNCH_DIR_ENV,
    MiniQmtLaunch,
    gate_miniqmt_trader,
)
from my_trader_pkg.common.product_version import resolve_product_version
from my_trader_pkg.common.logging_setup import (
    ensure_basic_logging,
    prefix_multiline_records_in_root,
)
from my_trader_pkg.common.optional_services import apply_launch_defaults
from my_trader_pkg.common.terminal_mode import MODE_ENV, STACK, WEB_ONLY
from my_trader_pkg.env_utils import env_str_raw, load_channel_env
from my_trader_pkg._launcher_license import (
    FAIL_CLOSED_EXIT_CODE,
    LICENSE_EXIT_HINT,
    LICENSE_FILE_NAME,
    _apply_license_env,
    _license_fail_closed_hint,
    _license_file_path,
)

# P1 可观测性（2026-09-25）：本进程的 stdout/stderr 由 stack_watchdog 以 fd
# 继承方式直接落到 logs/stack_launch.log —— 该文件**无日期后缀、不轮转、跨天
# 累积**。裸 ``datefmt="%H:%M:%S"`` 会让任何一天的 [HH:MM:SS] 行无法归属日期：
# 消费方 scripts/collect_mc_order_chain_evidence.py 会把这类常驻文件**全量**
# 读入（其注释已点明这条路径），故 09-17 的历史行完全可能被当成当日证据。
# 这里显式补上日期，与 configs/logging.yaml 的 ``detailed`` formatter 同口径
# （同为 "%(asctime)s.%(msecs)03d …" 配 "%Y-%m-%d %H:%M:%S"），%(msecs)03d 毫秒仍有效。
# 边界：6 个引擎/服务入口共用的 L14 契约（logging_setup._BASIC_LOG_DATEFMT）不动 ——
# 本调用是本进程私有的，未改共享默认。
ensure_basic_logging(
    level=logging.INFO,
    fmt="[%(asctime)s.%(msecs)03d] [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
# G3 合并后独立审计 (2026-09-29)：多行记录（异常栈）的**续行**也要带日期前缀 ——
# stdlib Formatter 对一条记录只渲染一次 asctime，traceback 续行无前缀 ⇒ 跨天累积的
# stack_launch.log 里最关键的诊断行（异常类型 / 文件行号）仍不可归属日期
# （本进程 :556 / :778 两处 exc_info=True 即该形态）。
# 已知残余（未修、已登记）：四个子进程的 stderr 经 fd 继承**直写**同一文件
# （stack_watchdog），不经本 formatter ⇒ 那部分行仍是无前缀裸行。
prefix_multiline_records_in_root()
logger = logging.getLogger("hx.launcher")

# 子进程管理
_procs: list[subprocess.Popen] = []
_proc_names: dict[int, str] = {}
_reported_exit_procs: set[int] = set()
# ENG-004（2026-08-16）：需要优雅停机信号的子进程 pid 集合（Windows 上向引擎
# 发 CTRL_BREAK → SIGBREAK → KeyboardInterrupt 走引擎优雅关停链，而非
# TerminateProcess 硬杀丢终态快照）。
_graceful_signal_procs: set[int] = set()

# ── P0-B Web 子进程监督（有界重启，2026-09-29）──────────────────────────────
# 事故形态（G2，2026-09-29 取证）：主循环此前只做「报告退出 + 全死才退」，Web 子进程
# 一旦退出（崩溃，或被事件环存活自检自我了结）就**永不被重启** —— 只要引擎还活着，
# launcher 就一直转，而 Web 永久缺席（当天靠人工 kill 才恢复）。
# 修法三段：
#   ① 创建收成单一漏斗 ``_spawn_web``：初次启动与每次重启共用**同一份** secure_env
#      （IPC 密钥/launch token 单点计算 ⇒ 单源，绝不出现第二处密钥计算）；
#   ② 主循环每拍 ``WebSupervisor.tick()`` 监督一次：非关停期退出 ⇒ 结构化 WARNING
#      （含 returncode）⇒ 有界退避重启（10s 起、翻倍、封顶 60s）；默认 5 次/小时
#      （``MT_LAUNCHER_WEB_RESTART_MAX_PER_HOUR`` 可配），用尽 ⇒ ERROR + **永久停止**
#      重启该子进程，但 launcher 与引擎照常活着（交易连接不受影响）；
#   ③ 关停期（信号/Ctrl+C/finally/atexit）由 ``mark_shutting_down()`` 单点置位
#      ⇒ 绝不重启（否则「正在关」与「正在起」互相追着跑 = 越关越多）。
# ── Web 监督面已抽至 ``_launcher_web_supervisor``（2026-09-30，独立审计
# #6710 合并清偿：master #6705 内容并入后 launcher 重新越过 1000 行棘轮
# 阈值）：保留**重导出**，既有测试经 ``launcher.<name>`` 访问，入口与语义
# 不变。留在本文件的监督接线（依赖模块级进程编排全局）：
# ``_web_supervisor`` / ``mark_shutting_down`` / ``install_web_supervisor`` /
# ``should_exit_main_loop`` / ``build_web_supervisor`` / ``_spawn_web`` /
# ``_start_web_monitor`` / ``web_supervision_snapshot`` 薄壳。
from my_trader_pkg._launcher_web_supervisor import (
    WEB_LOOP_GUARD_EXIT_CODE,
    WEB_RESTART_BACKOFF_INITIAL_SEC,
    WEB_RESTART_BACKOFF_MAX_SEC,
    WEB_RESTART_MAX_PER_HOUR_DEFAULT,
    WEB_RESTART_MAX_PER_HOUR_ENV,
    WEB_RESTART_WINDOW_SEC,
    WebSupervisor,
    _web_exit_hint,
    _web_supervision_snapshot,
    resolve_web_restart_max_per_hour,
    supervise_web_once,
)

# ── 安全模式落点 + ``--symbols`` 注入面已抽至 ``_launcher_safe_mode``（2026-11-13，
# L1 棘轮 python_large_files 清偿：launcher 1016 行 → 低于 1000 行阈值）──
# 抽取面 = 安全模式一次性空热配置目录（``_make_safe_hot_dir``）+ 用户自由文本
# ``--symbols`` 的注入面收敛（``_sanitize_symbols``）+ 两个常量，**逐字搬迁**。
# 保留**同名再导出**：``launcher.<name>`` 访问入口与 monkeypatch 形态不变，
# ``main()`` / ``resolve_launch_plan`` 仍经本模块全局名调用（与 ``_launcher_env``
# 同款薄壳），语义零改动。
from my_trader_pkg._launcher_safe_mode import (
    SAFE_DEFAULT_SYMBOLS,
    SAFE_HOT_DIR_PREFIX,
    _make_safe_hot_dir,
    _sanitize_symbols,
)

#: Web 子进程默认端口 / 监听地址（与 argparse 默认同源，避免两处漂移）。
DEFAULT_WEB_PORT = 8765
DEFAULT_WEB_HOST = "127.0.0.1"

#: 关停期标志：信号处理 / Ctrl+C / 主循环 finally / ``_kill_all`` 置位。
#: 关停期**绝不**重启子进程 —— 唯一权威读点是 ``mark_shutting_down()`` 与快照函数。
_shutting_down = False
_registration_start_once = threading.Lock()
_registration_shutdown = threading.Event()
#: 模块级 Web 监督器（``None`` = 无 Web 或 ``--no-web`` ⇒ 无监督、无重启）。
_web_supervisor: WebSupervisor | None = None


def _kill_all() -> None:
    """终止所有子进程。

    Windows 下先给注册过的引擎子进程发 CTRL_BREAK_EVENT（引擎侧注册了
    SIGBREAK handler 转 KeyboardInterrupt 优雅关停），留最多 3 秒优雅
    窗口等其自行退出；窗口内没退的再 terminate / kill 兜底。ENG-004。

    2026-09-29（P0-B）：进入本函数即意味着「栈正在关停」—— 首行先置关停标志，
    否则 atexit 路径（不经 main 的 finally）杀掉 Web 后，若还有一拍监督在跑，
    会把它**重启回来**（越关越多）。
    """
    mark_shutting_down()
    if sys.platform == "win32" and _graceful_signal_procs:
        # 审计补修 (2026-08-17, PR #3491): 只向仍存活的登记进程发信号（防
        # pid 复用误伤无关进程组）；且发完必须先等优雅窗口再 terminate ——
        # 原实现发完 CTRL_BREAK 立即 terminate()（Windows 即 TerminateProcess
        # 硬杀），优雅关停窗口为零，修复形同虚设。
        for p in _procs:
            if p.poll() is None and p.pid in _graceful_signal_procs:
                with contextlib.suppress(OSError):
                    os.kill(p.pid, signal.CTRL_BREAK_EVENT)
        graceful_deadline = time.monotonic() + 3.0
        while time.monotonic() < graceful_deadline:
            if all(p.poll() is not None for p in _procs if p.pid in _graceful_signal_procs):
                break
            time.sleep(0.1)
    for p in _procs:
        if p.poll() is None:
            p.terminate()
    # 等 3 秒，不死的 force kill
    deadline = time.monotonic() + 3.0
    for p in _procs:
        timeout = max(0.0, deadline - time.monotonic())
        try:
            p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            p.kill()


atexit.register(_kill_all)


def _on_signal(signum: int, _frame: Any) -> None:
    logger.info("收到信号 %s，正在停止所有子进程...", signum)
    mark_shutting_down()
    _kill_all()
    sys.exit(0)


signal.signal(signal.SIGINT, _on_signal)
signal.signal(signal.SIGTERM, _on_signal)


def _run_subprocess(
    args: list[str],
    name: str,
    env: dict | None = None,
    *,
    win32_process_group: bool = False,
    headless: bool = False,
    capture_output: bool = False,
) -> subprocess.Popen:
    """启动子进程并注册到全局列表。

    win32_process_group=True 时（Windows）以 CREATE_NEW_PROCESS_GROUP 创建，
    否则 CTRL_BREAK 信号发不出（ENG-004）；副作用是子进程脱离控制台 Ctrl+C 组，
    停机信号统一走 launcher → CTRL_BREAK 路径。

    ORCH-1（2026-09-15 P1）：子进程 stdout/stderr 默认**继承本进程句柄**（不走
    PIPE）—— 旧实现单 reader 线程猝死后 PIPE 写满，引擎写日志在 WriteFile 上永久
    阻塞、主事件循环卡死，watchdog 对半死态全盲。继承句柄后 launcher 存亡与引擎
    输出解耦（发行态 stdout=stack_launch.log），代价是失去 [engine]/[web] 行前缀。
    ``capture_output=True`` 是唯一例外（仅引擎入口）：PIPE 由
    ``engine_start_failure`` 守护线程边转发边留尾部，转发失败只关转发、读取继续
    排空管道，不复现 reader 猝死阻塞。
    """
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)
    # 发行树子进程必须优先导入同一安装包内的 my_trader_pkg：开发机共享 venv 的
    # editable 映射会抢在 resources/app 之前，造成引擎/Web 代码混用；应用根置
    # PYTHONPATH 首位，同时保留调用方显式追加的路径供诊断/测试使用。
    app_root = str(_ROOT)
    existing_pythonpath = merged_env.get("PYTHONPATH", "").strip()
    merged_env["PYTHONPATH"] = (
        app_root if not existing_pythonpath else os.pathsep.join((app_root, existing_pythonpath))
    )
    # 安装目录零写入 (2026-09-25 R12-D)：本函数是全部子进程的唯一创建漏斗，
    # 在此钉 PYTHONDONTWRITEBYTECODE=1 即全覆盖（显式赋值防调用方传反向值）。
    # 成因与实测数据见文件头「安装目录零写入」段。
    merged_env["PYTHONDONTWRITEBYTECODE"] = "1"
    creationflags = 0
    if sys.platform == "win32":
        if win32_process_group:
            creationflags |= subprocess.CREATE_NEW_PROCESS_GROUP
        if headless:
            creationflags |= subprocess.CREATE_NO_WINDOW
    proc = subprocess.Popen(
        args,
        env=merged_env,
        creationflags=creationflags,
        stdin=subprocess.DEVNULL if headless else None,
        stdout=subprocess.PIPE if capture_output else None,
        stderr=subprocess.PIPE if capture_output else None,
    )
    _procs.append(proc)
    _proc_names[id(proc)] = name
    logger.info("[%s] PID=%s 已启动: %s", name, proc.pid, " ".join(args))
    return proc


def _report_child_exits() -> None:
    """记录每个子进程的最终退出码，避免常驻栈静默死亡。"""
    for proc in _procs:
        proc_key = id(proc)
        if proc_key in _reported_exit_procs:
            continue
        returncode = proc.poll()
        if returncode is None:
            continue
        _reported_exit_procs.add(proc_key)
        name = _proc_names.get(proc_key, "unknown")
        if returncode == 0:
            logger.info("[%s] 子进程 PID=%s 正常退出，returncode=0", name, proc.pid)
        else:
            logger.error(
                "[%s] 子进程 PID=%s 异常退出，returncode=%s；请检查子进程日志和 fault.log",
                name,
                proc.pid,
                returncode,
            )


def mark_shutting_down() -> None:
    """置**关停期**标志（信号 / Ctrl+C / 主循环 ``finally`` / ``_kill_all`` 的唯一置位口）。

    关停期绝不重启子进程：否则「正在关」与「正在起」互相追着跑，出现「越关越多」。
    同时清掉监督器里已排定的重启（``note_shutdown``）—— 否则主循环退出判定会被
    一个永不执行的待重启拖住。
    """
    global _shutting_down
    _shutting_down = True
    _registration_shutdown.set()
    supervisor = _web_supervisor
    if supervisor is not None:
        supervisor.note_shutdown()


def install_web_supervisor(supervisor: WebSupervisor | None) -> None:
    """登记模块级 Web 监督器（``None`` = 无监督）。``--no-web`` 路径不会调用它。"""
    global _web_supervisor
    _web_supervisor = supervisor


def should_exit_main_loop() -> bool:
    """主循环退出判定（2026-09-29 从 ``main()`` 抽出，语义 = 今天的行为 + 监督增量）。

    ① 还有存活子进程 ⇒ ``False``（今天的「只要还有活的就继续转」不变）；
    ② 全死但**有到点/待执行的 Web 重启** ⇒ ``False``（新：Web 退出后 launcher 不再
       立刻收摊，留出退避窗口把它拉回来）；
    ③ 其余（全死且无待重启）⇒ ``True``（今天的「全死才退」整体退出）。
    """
    if any(proc.poll() is None for proc in _procs):
        return False
    supervisor = _web_supervisor
    return not (supervisor is not None and supervisor.restart_pending())


def build_web_supervisor(args: Any, secure_env: dict[str, str]) -> WebSupervisor | None:
    """按启动参数构造 Web 监督器；``--no-web`` ⇒ ``None``（无监督、不重启）。

    ``spawn`` 闭包绑定**调用方传入的同一个** ``secure_env``：初次启动
    （:meth:`WebSupervisor.start`）与每次重启都经 ``_spawn_web`` 走同一份 IPC
    密钥 / launch token —— 密钥单源，禁止第二处计算（见
    ``_build_secure_runtime_env`` 的 B-2 记录）。
    """
    if bool(getattr(args, "no_web", False)):
        return None
    return WebSupervisor(
        spawn=lambda: _spawn_web(secure_env, args),
        now=time.monotonic,
        max_per_hour=resolve_web_restart_max_per_hour(),
    )


def web_supervision_snapshot() -> dict[str, Any]:
    """Web 监督面的**只读**快照（重启次数 / 上次重启时刻 / 最近退出码 / 限额状态）。

    绑定模块级全局（``_web_supervisor`` / ``_shutting_down``）的薄壳 —— 快照本体
    在 ``_launcher_web_supervisor._web_supervision_snapshot``（2026-09-30 抽取，
    逐字搬迁；无参签名是既有消费方接口，保持不变）。
    """
    return _web_supervision_snapshot(_web_supervisor, _shutting_down)


def _register_customer_tasks_async() -> None:
    """首启后台注册，只在本终端存活期间续办同一份登记请求。"""
    from my_trader_pkg.common import registration_window as window

    app_root = Path(__file__).resolve().parents[1]
    script = app_root / "scripts" / "register_customer_tasks.py"
    if not script.is_file():
        logger.warning("[任务注册] %s 不存在，跳过", script)
        return
    if _registration_shutdown.is_set() or not _registration_start_once.acquire(blocking=False):
        return
    argv = [sys.executable, str(script), "--if-needed", "--timeout-sec", "600"]
    argv.append(window.REGISTRATION_INTENT_FLAG)

    def attempt(intent: str | None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            argv if intent is None else [*argv, intent],
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=660.0,
            check=False,
            cwd=str(app_root),
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
        )

    def _worker() -> None:
        try:
            window.run_registration_retry(attempt, _registration_shutdown, logger)
        except (subprocess.TimeoutExpired, OSError) as exc:
            logger.warning("[任务注册] 触发失败: %s", exc)

    try:
        threading.Thread(target=_worker, name="customer-task-reg", daemon=True).start()
    except RuntimeError:
        _registration_start_once.release()
        logger.exception("[任务注册] 无法启动后台注册线程")


# ── 子进程 env 构造面已抽至 ``_launcher_env``（2026-09-30，独立审计
# #6710 合并清偿，同上）：保留**重导出**，既有测试经 ``launcher.<name>``
# 访问（含函数内 ``from ... import _resolve_qmt_env`` 形态），入口与语义不变。
from my_trader_pkg._launcher_env import (
    ACCOUNT_SOURCE_DIRECT,
    apply_engine_channel_env,
    apply_launcher_env_fallbacks,
    apply_safe_mode_env,
    bootstrap_bigqmt_channel,
    build_launcher_selfheal,
    launch_mode_text,
    tick_selfheal_quietly,
    _atomic_write_value,
    _build_bigqmt_engine_env,
    _build_env_from_qmt_finder,
    _build_secure_runtime_env,
    _resolve_qmt_env,
    _spa_dist_dir,
    resolve_qmt_env_with_retry,
    resolve_trading_account,
)


# ── 信任边界专项 (2026-09-15, F-1): 发行终端安全姿态 ──────────────────
# 用户裁决「发行开鉴权 + 首启随机密码」: launcher 是发行包默认入口, 装到最终
# 用户机器上 —— 旧实现硬编码免鉴权 (匿名=admin 全控制面) + IPC 零认证, 依赖
# web_auth_posture.md 的「单开发者·仅本机」豁免前提, 该前提在发行形态不成立。
# 修复: 首启生成 JWT secret + admin 初始密码 (持久于用户目录, 幂等), 每次启动
# 注入随机 IPC 密钥/launch token 到 web/engine 两子进程 + STRICT_AUTH=1。
# dry-run 三道置零铁律不动 (见 _start_hft_engine)。


# ── 终端引导面已抽至 ``_terminal_bootstrap``（2026-09-26，棘轮大文件阈值）──
# 保留**重导出**：既有测试经 ``launcher.<name>`` 访问，入口不变。
# 2026-09-26（L3 清红）：F401 已在 ``pyproject.toml`` 的 ``[tool.ruff.lint].ignore``
# 全局豁免 ⇒ 行内 ``noqa`` 是**惰性冗余**，且会被棘轮 ``python_noqa`` 按文件照数
# （该池 per-file 锁 0 ⇒ 自造违规）。已摘除。
from my_trader_pkg._terminal_bootstrap import (
    CredentialPersistError,  # P1-17/O-6（2026-10-24）：凭证落盘 fail-closed 异常随引导面重导出
    _SINGLE_INSTANCE_LOCK_NAME,
    _acquire_single_instance_lock,
    _desktop_dir as _desktop_dir,  # 明确保留既有动态属性访问的重导出接口
    _holder_alive,
    _load_or_create_web_credentials,
    _lock_ref,
    _pid_alive,
    _read_lock_pid,
    _read_lock_started_wall,
    _release_single_instance_lock,
    _terminal_config_dir,
    _write_first_run_hint,
    _write_instance_payload,
    run_install_catchup_async,
    run_startup_catchup_async,
)


def _spawn_web(secure_env: dict[str, str], args: Any) -> subprocess.Popen:
    """Web 子进程的**唯一**创建漏斗：初次启动与监督重启都只走这里。

    P0-B（2026-09-29）新增的存在理由：重启路径若各自组装 env，就会出现**第二处**
    secure_env 计算/来源，Web↔引擎的 HMAC（IPC secret + launch token）必然分歧。
    这里把「重建子进程」这件事收敛成一个可被监督器反复调用的无状态动作，密钥面由
    调用方（``build_web_supervisor`` 的闭包）单点绑定。
    """
    port = int(getattr(args, "web_port", DEFAULT_WEB_PORT) or DEFAULT_WEB_PORT)
    host = str(getattr(args, "web_host", DEFAULT_WEB_HOST) or DEFAULT_WEB_HOST)
    launch_dir = getattr(args, "miniqmt_launch_dir", "")
    if launch_dir:
        secure_env = {**secure_env, MINIQMT_LAUNCH_DIR_ENV: launch_dir}
    return _start_web_monitor(
        port=port, host=host, secure_env=secure_env, headless=bool(getattr(args, "web_only", False))
    )


def _start_web_monitor(
    port: int = DEFAULT_WEB_PORT,
    host: str = DEFAULT_WEB_HOST,
    *,
    secure_env: dict[str, str],
    headless: bool = False,
) -> subprocess.Popen:
    """启动 Web Monitor 后端。secure_env 必须单点传入（HMAC 同源，独立审计观察项 2）。"""
    args = [
        sys.executable,
        *(["-I", "-B"] if headless else []),
        str(_ROOT / "start_web.py"),
    ]
    env = {
        "MT_WEB_PORT": str(port),
        "MT_WEB_HOST": host,
        "MT_ENV": "dev",
        # 发行单通道：Web 快照隐藏华鑫柜台，激活通道锁 MiniQMT
        "XTQUANT_ONLY": "1",
        "MT_CHANNEL": "xtquant",
        # 发行包解释器是 resources/.python-embedded，不是 my_trader/.venv。
        "MT_ALLOW_NON_VENV": "1",
        "MT_LIVE_TRADING_ALLOW": "0",
        "XTQUANT_ALLOW_LIVE_TRADING": "0",
        "CTP_ALLOW_LIVE_TRADING": "0",
    }
    # 信任边界专项 (F-1): 开鉴权 + IPC HMAC（MT_WEB_REQUIRE_AUTH=true / JWT secret /
    # admin 密码 / IPC 密钥 / STRICT_AUTH=1）。launcher 注入优先于 .env 的
    # setdefault 语义 —— 发行姿态不可被安装目录残留 .env 放松。
    env.update(secure_env)
    env.setdefault(MINIQMT_LAUNCH_DIR_ENV, "")
    env[MODE_ENV] = WEB_ONLY if headless else STACK
    proc = _run_subprocess(args, "web", env, win32_process_group=True, headless=headless)
    if proc.pid is not None and not headless:
        _graceful_signal_procs.add(proc.pid)
    return proc


#: SPA 构建产物子目录判定已随 ``_spa_dist_dir`` 搬入 ``_launcher_env``
#: （2026-12-03，行数棘轮中性搬移；launcher 侧保留同名再导出入口）。
def _print_frontend_hint(port: int, *, indent: str = "") -> None:
    """打印「前端怎么访问」——按 SPA 是否随包二选一（R11-A-8）。

    发行包**只带桌面壳 + 后端**，``web_frontend/dist`` 不随包 ⇒ 旧实现无条件打印
    ``前端地址: http://127.0.0.1:<port>``，客户照着在浏览器打开只会拿到 404，
    白跑一趟支持通道。判据与 ``web_monitor/app.py`` 挂载 SPA 的判据**同源**
    （同一目录存在与否），不另立标准。
    """
    if _spa_dist_dir().is_dir():
        print(f"{indent}前端地址: http://127.0.0.1:{port}")
    else:
        print(f"{indent}前端界面请在桌面壳窗口内访问（本机未随包 SPA 静态资源）。")


def resolve_launch_plan(args: Any) -> dict[str, Any]:
    """将 CLI 折算为纯启动计划，所有模式保持 dry-run。

    safe 模式只用默认标的，并由 main 创建隔离热目录；safe 与显式 Web-only
    都禁止 Worker/AI。Web-only 的参数冲突和 Engine 禁用由 main 统一约束。
    """
    safe = bool(getattr(args, "safe", False))
    web_only = bool(getattr(args, "web_only", False))
    raw_symbols = str(getattr(args, "symbols", "") or "")
    # 2026-09-29：用户自由文本必须先过注入面收敛（`-` 开头 token 一律剔除），
    # 否则 `--symbols "600000.SH,--fake-quotes"` 会让引擎整机改跑合成行情。
    symbols = _sanitize_symbols(raw_symbols)
    if safe:
        symbols = [SAFE_DEFAULT_SYMBOLS]
    if not symbols:
        symbols = [SAFE_DEFAULT_SYMBOLS]
    return {
        "safe": safe,
        "web_only": web_only,
        "symbols": symbols,
        "with_worker": bool(getattr(args, "with_worker", False)) and not (safe or web_only),
        "with_ai": bool(getattr(args, "with_ai", False)) and not (safe or web_only),
        "hot_dir": None,  # main() 在安全模式下填 _make_safe_hot_dir()
        "dry_run": True,
    }


def _resolve_license_dev_mode(env: dict[str, str]) -> str:
    """真 license 优先（B 轨清偿 2026-09-16）：返回 MT_LICENSE_DEV_MODE 的取值。
    - 用户机器（.env/.env.xtquant/系统环境）配置了 ``MT_LICENSE_KEY`` 或
      ``MT_LICENSE_FILE`` → 返回 "0"：透传给引擎走正式 fail-closed 校验
      （edition/通道/过期），不再 dev 直通；
    - 两者都缺 → 返回 "1"：dev license 保持单机终端开箱即用（2026-08-14
      FIX-1 裁决的缺省面不变，商用分级自此有闸）。
    """
    if env.get("MT_LICENSE_KEY") or env.get("MT_LICENSE_FILE"):
        return "0"
    return "1"


def _apply_license_bootstrap(env: dict[str, str]) -> str:
    """与引擎同口径接入授权面：先注入用户目录授权，再显式落 ``MT_LICENSE_DEV_MODE``。

    引擎、Strategy Worker、AI Service 共用（2026-12-02 1.0.76 现场：AI/Worker 只更新
    secure_env、没有授权环境，edition_bootstrap 按「未找到 license」退出码 2）。
    顺序不可换（先注入文件再判 dev_mode，否则「有授权文件但未配 env」被误判未授权）；
    "0"/"1" 都显式写入，防止子进程 load_env_file 的 setdefault 复活用户 .env 的 1。
    """
    _apply_license_env(env)
    dev_mode = _resolve_license_dev_mode(env)
    env["MT_LICENSE_DEV_MODE"] = dev_mode
    return dev_mode


def _start_hft_engine(
    symbols: list[str],
    qmt_env: dict[str, str],
    account: str | None = None,
    *,
    secure_env: dict[str, str],
) -> subprocess.Popen:
    """启动 HFT Engine（xtquant-only）：默认 dry-run 置零华鑫/xtquant/CTP 三套实盘开关，
    仅 ``MT_TERMINAL_LIVE_ORDERS=1`` 且非 ``--safe`` 才开 xtquant 单通道真单门；
    真单也可直接跑 run_hft_engine.py 显式设 ALLOW_LIVE_TRADING=1。
    """
    args = [sys.executable, str(_CUR / "run_hft_engine.py"), *symbols]
    env = dict(qmt_env)
    # R10-D-1 方案 B：授权面与 dev_mode 口径见 _apply_license_bootstrap（顺序不可换）。
    env["MT_ENV"] = "dev"
    dev_mode = _apply_license_bootstrap(env)
    if dev_mode == "1":
        logger.info(
            "未配置 MT_LICENSE_KEY/MT_LICENSE_FILE，桌面壳按 dev license 启动（功能全开；"
            "商用分级请配置正式 license 后重启）"
        )
    # 信任边界专项 (F-1): IPC 密钥 + launch token + STRICT_AUTH=1（替换旧硬编码
    # "0"）。launch token 与 web 子进程同值 —— 见 _build_secure_runtime_env。
    env.update(secure_env)
    # audit 2026-08-14（A 组 FIX-1 闭环）：本启动器是 xtquant 专属入口，
    # 显式声明通道 → 引擎入口 load_env_file（load_channel_env）会加载
    # .env.xtquant 通道 overlay，用户在 .env.xtquant 里配的凭证/开关生效。
    env["MT_CHANNEL"] = "xtquant"
    env["XTQUANT_ONLY"] = "1"
    # 不钉 MT_EDITION=standard：真实 license.edition 常是 enterprise，
    # 硬钉会与 bootstrap 一致性校验互斥。发行包 enterprise.yaml 已改写成纯 xtquant。
    # 官方 MSI 解释器是 resources/.python-embedded，守卫只认 my_trader/.venv。
    env["MT_ALLOW_NON_VENV"] = "1"
    # 双门控置零（独立审计 P1 修复, 2026-08-12）：显式置 "0" 而非 pop ——
    # run_hft_engine.main() 会无条件 load_env_file()，其 setdefault 语义下
    # pop 掉后 .env 里的实盘开关会被重新注入、静默复活。置 "0" 后 os.environ
    # 已有该键，.env 注入不覆盖；引擎判定要求严格 == "1"，"0" 即 dry-run。
    for _k, _v in (
        ("MT_LIVE_TRADING_ALLOW", "0"),
        ("XTQUANT_ALLOW_LIVE_TRADING", "0"),
        ("CTP_ALLOW_LIVE_TRADING", "0"),
        ("CTP_DATA_ENABLED", "0"),
        ("CTP_TRADER_ENABLED", "0"),
        # 官方入口不带 --paper；必须显式钉 sidecar，否则宿主 .env 的
        # MT_PAPER_SIDECAR=0 会经 load_env_file setdefault 把纸交易卸掉，
        # GET overlay 把「纸交易」标灰，顶栏点击被静默忽略。
        ("MT_PAPER_SIDECAR", "1"),
        # 2026-09-29（发行版「不得编造行情」裁决的延续，同 docs/xtquant_bug_library.md
        # 2026-09-28 条 / PR #6614）：宿主 .env 或系统环境里一行 ``MT_ENGINE_FAKE_QUOTES=1``
        # 即可让**整机**改跑随机游走合成行情（含主图 K 线 + WS 实时柱）——
        # ``engine_config.fake_quotes = "--fake-quotes" in argv or env_bool("MT_ENGINE_FAKE_QUOTES")``，
        # 与该命令行开关**等价**。兄弟 launcher（``intel/ebb/launcher.py``、
        # ``intel/momentum_confirm/launcher.py``）都显式清了该键，本入口此前漏了
        # ⇒ 与同元组里「三套实盘开关置零」属同一纪律：官方入口不得被宿主残留改变行为。
        # 开发/冒烟要合成行情请直接跑 ``run_hft_engine.py --fake-quotes``（同 ALLOW_LIVE_TRADING 口径）。
        ("MT_ENGINE_FAKE_QUOTES", "0"),
        # 2026-09-30（24h 审计，MT_ENGINE_FAKE_QUOTES 同族）：宿主一行 ``MT_ENGINE_PAPER_TRADING=1`` 即
        # 静默翻成 paper 撮合；兄弟 launcher（ebb:264 / momentum_confirm:372）都已钉 "0"。
        ("MT_ENGINE_PAPER_TRADING", "0"),
        # 同族最后一项 ``MT_ENGINE_PAPER_REAL_QUOTES``（``run_hft_engine.py:2912``）同为裸 env 判定：
        # 宿主一行残留即卸掉 ``:1407`` 的纸交易 sidecar 并把 bar type 翻成 MID-INTERNAL。
        ("MT_ENGINE_PAPER_REAL_QUOTES", "0"),
    ):
        env[_k] = _v
        # R8 P3 收敛: env_utils.scoped_env 同款原子映射写法 (pop/update 族,
        # 不引入 env_bypass 债); 置零语义与理由见上注释, 不变
        os.environ.update({_k: _v})
    gate_miniqmt_trader(env, account)
    engine_start_failure.reset_engine_start_failure()  # 清上一轮留痕；非 0 退出由 observe_exit 落盘
    proc = _run_subprocess(args, "engine", env, win32_process_group=True, capture_output=True)
    engine_start_failure.attach_output_capture(proc, env_profile=env)
    # ENG-004: Windows 下登记引擎 pid 入优雅停机集合（_kill_all 先发
    # CTRL_BREAK 让引擎走 SIGBREAK→KeyboardInterrupt 优雅关停，留 3s 优雅
    # 窗口，再 terminate 兜底；CREATE_NEW_PROCESS_GROUP 由 _run_subprocess
    # 传入，否则 CTRL_BREAK 发不出）
    if proc.pid is not None:
        _graceful_signal_procs.add(proc.pid)
    return proc


def _start_strategy_worker(*, secure_env: dict[str, str]) -> subprocess.Popen:
    """启动 Strategy Worker（R6-08：此前发行 launcher 无 Worker 启动路径）。

    与引擎共用 secure_env 的 IPC secret/launch token（HMAC 握手同源，见
    _build_secure_runtime_env docstring）。发行版强制 dry-run（置零三套实盘开关）。
    """
    args = [sys.executable, str(_CUR / "run_strategy_worker.py")]
    env = {
        "MT_ENV": "dev",
        "MT_CHANNEL": "xtquant",
        "XTQUANT_ONLY": "1",
        "MT_ALLOW_NON_VENV": "1",
        "MT_LIVE_TRADING_ALLOW": "0",
        "XTQUANT_ALLOW_LIVE_TRADING": "0",
        "CTP_ALLOW_LIVE_TRADING": "0",
        # Worker 与 HFT 使用不同 exporter 端口，避免四进程发行版启动时
        # 共享默认 9100 导致指标静默缺失（R7-N2）。可由部署环境覆盖。
        "MT_METRICS_PORT": env_str_raw("MT_WORKER_METRICS_PORT") or "9101",
    }
    # 与引擎同口径：缺授权文件时按 dev license 兜底，有真 license 仍走正式
    # fail-closed（见 _apply_license_bootstrap）。2026-12-02 1.0.76 现场：缺这一段
    # ⇒ Worker 以「未找到 license」直接退出码 2，而引擎在同一轮启动里正常。
    dev_mode = _apply_license_bootstrap(env)
    if dev_mode == "1":
        logger.info("未配置 MT_LICENSE_KEY/MT_LICENSE_FILE，Strategy Worker 按 dev license 启动")
    env.update(secure_env)
    proc = _run_subprocess(args, "worker", env, win32_process_group=True)
    if proc.pid is not None:
        _graceful_signal_procs.add(proc.pid)
    return proc


def _start_ai_service(*, secure_env: dict[str, str]) -> subprocess.Popen:
    """启动 AI Service（R6-08：此前发行 launcher 无 AI 启动路径）。

    共用 secure_env（IPC HMAC 同源）；AI Service 不直接下单，无需置零实盘开关。
    """
    args = [sys.executable, str(_CUR / "run_ai_service.py")]
    env = {
        "MT_ENV": "dev",
        "MT_CHANNEL": "xtquant",
        "XTQUANT_ONLY": "1",
        "MT_ALLOW_NON_VENV": "1",
    }
    # 与引擎同口径：AI Service 同样经 edition_bootstrap 装载授权，缺兜底即 fail-closed
    # （2026-12-02 1.0.76 现场：launcher 日志 [ai] 子进程 returncode=2）。
    dev_mode = _apply_license_bootstrap(env)
    if dev_mode == "1":
        logger.info("未配置 MT_LICENSE_KEY/MT_LICENSE_FILE，AI Service 按 dev license 启动")
    env.update(secure_env)
    proc = _run_subprocess(args, "ai", env, win32_process_group=True)
    if proc.pid is not None:
        _graceful_signal_procs.add(proc.pid)
    return proc


def _run_pre_flight_checks_log_only() -> None:
    """启动引擎前跑一次实盘环境自检，**只留痕、不阻断启动**（ED-D05 最小接线）。

    接线史（RD2-001，2026-09-26）：#6133 把钉子合进 master 时自述「接线点在
    run_xtquant_launcher.py，本次未纳入本提交」⇒ 钉子红了 3 天，且
    ``engine/pre_flight_check.py``（1,763 行）持续零生产消费方。本函数即该缺失的一半。

    为什么 fail-open：**阻断启动属行为变更，须独立裁决**（口径见
    ``engine.pre_flight_check.PreFlightChecker`` docstring 的「消费形态」一节）。
    自检器自身 import / 构造 / 运行崩溃同样只 ERROR 留痕 —— 自检面故障不得让
    终端起不来（发行面可用性优先，与 ``readiness_summary`` 的「只补信息不改行为」同向）。
    """
    try:
        from my_trader_pkg.engine import pre_flight_check as _pfc

        results = _pfc.PreFlightChecker(use_color=False).run_all()
        fail_status = _pfc.CheckStatus.FAIL
        warn_status = _pfc.CheckStatus.WARN
    except Exception as exc:
        logger.error("实盘前自检不可用（不阻断启动）：%s", exc, exc_info=True)
        return

    failed = 0
    for item in results:
        if item.status == fail_status:
            failed += 1
            logger.error("实盘前自检 FAIL %s：%s", item.name, item.message)
        elif item.status == warn_status:
            logger.warning("实盘前自检 WARN %s：%s", item.name, item.message)
        else:
            logger.info("实盘前自检 %s %s：%s", item.status, item.name, item.message)
    logger.info(
        "实盘前自检完成：共 %d 项，FAIL %d 项 —— 只留痕，不阻断启动（阻断属行为变更须独立裁决）",
        len(results),
        failed,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="迅投 MiniQMT 单通道一键启动器")
    parser.add_argument(
        "--symbols",
        default="600000.SH",
        help="监盘标的，逗号分隔 (默认 600000.SH)",
    )
    parser.add_argument("--web-only", action="store_true", help="仅 Web，不探测 QMT 或注册客户任务")
    parser.add_argument("--no-engine", action="store_true", help="不启动 HFT Engine")
    parser.add_argument("--no-web", action="store_true", help="不启动 Web Monitor")
    parser.add_argument("--web-port", type=int, default=8765, help="Web Monitor 端口 (默认 8765)")
    parser.add_argument(
        "--skip-detect",
        action="store_true",
        help="跳过 QMT 自动探测 (用已有环境变量)",
    )
    parser.add_argument(
        "--account",
        default=None,
        help="资金账号 (XTQUANT_ACCOUNT_ID)。不填则用自动探测到的账号；未探测到则跳过交易登录（dry-run）",
    )
    parser.add_argument(
        "--with-worker",
        action="store_true",
        help="同时拉起 Strategy Worker（四进程架构；R6-08。默认只起 Web+Engine）",
    )
    parser.add_argument(
        "--with-ai",
        action="store_true",
        help="同时拉起 AI Service（四进程架构；R6-08。默认只起 Web+Engine）",
    )
    parser.add_argument(
        "--safe",
        action="store_true",
        help=(
            "安全模式（崩溃自救，R11-C-5②）：跳过用户热配置、只跑默认标的、"
            "强制 dry-run、不拉起 Worker/AI。后端反复启动失败时用这个起得来"
        ),
    )
    args = parser.parse_args()

    if args.web_only:
        conflicts = ("no_web", "with_worker", "with_ai", "safe", "account")
        if any(getattr(args, name) for name in conflicts):
            parser.error("--web-only 不可与 --no-web/--with-worker/--with-ai/--safe/--account 同用")
        if env_str_raw("MT_ALLOW_MULTI_INSTANCE") == "1":
            parser.error("--web-only 不允许 MT_ALLOW_MULTI_INSTANCE=1；切换模式须先停止原 owner")
        args.no_engine = args.skip_detect = True
    else:
        apply_launch_defaults(args)

    plan = resolve_launch_plan(args)
    if plan["safe"]:
        plan["hot_dir"] = _make_safe_hot_dir()

    if not args.web_only:
        try:
            load_channel_env(_CUR, _CUR.parent, channel="xtquant")
        except (OSError, UnicodeError) as exc:
            logger.warning("加载 .env/.env.xtquant 失败，按进程环境判定账号: %s", exc)
        apply_launcher_env_fallbacks()  # task-8: 缺失键从 HKCU\Environment 只读回退
    # 控制台口径同 _start_hft_engine：只有 --account/XTQUANT_ACCOUNT_ID 是直连账号。
    effective_account = None
    if not args.web_only:
        _acct, _src = resolve_trading_account(args.account)
        if _src in ACCOUNT_SOURCE_DIRECT:
            effective_account = _acct or None
    bigqmt_profile = bootstrap_bigqmt_channel(args.web_only, effective_account)  # env→HKCU→profile
    # 两种模式共用单实例锁，取得锁之前不生成凭证/IPC 或启动子进程。
    acquired = (
        _acquire_single_instance_lock(strict=True)
        if args.web_only
        else _acquire_single_instance_lock()
    )
    if not acquired:
        return

    print("=" * 60)
    print(f"  迅投 MiniQMT 单通道量化交易终端 v{resolve_product_version()}")
    print("=" * 60)
    print()
    # Web-only 不触发客户任务注册；普通终端仍保留首启注册。
    if not args.web_only:
        _register_customer_tasks_async()
        run_install_catchup_async()
        run_startup_catchup_async()
    print(launch_mode_text(safe=bool(plan["safe"]), account=str(effective_account or "")))
    if plan["safe"]:
        print("  [模式] 安全模式（--safe）：已跳过用户热配置，仅使用默认标的，不启动 Worker/AI")
    print()

    def resolve_qmt(attempts: int) -> dict[str, str]:
        return resolve_qmt_env_with_retry(skip_detect=args.skip_detect, attempts=attempts)

    miniqmt = (
        None
        if args.no_engine
        else MiniQmtLaunch(share_with_web=not args.no_web, skip_detect=args.skip_detect)
    )
    qmt_env = miniqmt.probe(resolve_qmt) if miniqmt and args.no_web else {}
    args.miniqmt_launch_dir = miniqmt.directory if miniqmt else ""

    # 2. 信任边界专项 (F-1): 首启凭证 + 安全姿态 env 块只算一次 ——
    # web/engine 两子进程必须共用同一 IPC secret/launch token (否则 HMAC 必败)。
    secure_env: dict[str, str] | None = None
    if (
        not args.no_web
        or (not args.no_engine and qmt_env)
        or plan["with_worker"]
        or plan["with_ai"]
    ):
        web_creds = _load_or_create_web_credentials()
        secure_env = _build_secure_runtime_env(web_creds)
    # R11-C-5②：安全模式把热配置目录整体指到空目录 —— 写方
    # (configs.manager._persist_to_hot) 与读方 (configs.get_hot_watcher) 同看
    # 这一个键，故指空即「用户热配置不生效」。放在 env 组装之后单独注入，
    # 是为了让该键在**所有**子进程（web/engine/worker/ai）上都成立。
    if plan["safe"] and secure_env is not None:
        apply_safe_mode_env(secure_env, plan)
        logger.info("安全模式：已把热配置目录指到空目录 %s", plan["hot_dir"])

    # 3. 启动 Web Monitor
    if not args.no_web:
        assert secure_env is not None  # 条件 2 保证已计算 (mypy 收窄)
        print("[Web] 正在启动 Web Monitor...")
        # P0-B（2026-09-29）：初次启动与后续重启走**同一个** spawn 闭包 ⇒ 同一份
        # secure_env（IPC 密钥/launch token 单源）；监督器在主循环里每拍监督一次。
        web_supervisor = build_web_supervisor(args, secure_env)
        assert web_supervisor is not None, "--no-web 分支已在上方排除"  # mypy 收窄
        install_web_supervisor(web_supervisor)
        web_supervisor.start()
        time.sleep(1.5)
        _print_frontend_hint(args.web_port, indent="[Web] ")
        print()

    # 首次启动和手动重试共用安全环境、自检与子进程启动口。
    def start_engine(qmt_env: dict[str, str]) -> subprocess.Popen:
        assert secure_env is not None
        symbols = list(plan["symbols"])
        print(f"[Engine] 正在启动 HFT Engine (标的: {symbols})...")
        if not effective_account and not bigqmt_profile:
            print("[提示] 未配置交易账号（或大QMT 执行域未接入），按仅行情模式启动。")
        _run_pre_flight_checks_log_only()
        return _start_hft_engine(symbols, qmt_env, account=effective_account, secure_env=secure_env)

    if miniqmt and not args.no_web:
        qmt_env = miniqmt.probe(resolve_qmt)
    # xtquant 数据自愈监督器（2026-12-03）：判定/状态/候选探测在 common 模块，launcher 只接线。
    selfheal = (
        None
        if miniqmt is None
        else build_launcher_selfheal(miniqmt, resolve_qmt, start_engine, secure_env, qmt_env, args)
    )
    if miniqmt and qmt_env:
        miniqmt.start(qmt_env, start_engine)
        for _ in range(8):
            exit_code = miniqmt.observe_exit()
            tick_selfheal_quietly(selfheal, exit_code)
            if exit_code is not None:
                license_hint = _license_fail_closed_hint(exit_code, env=secure_env)
                if license_hint:
                    print(license_hint)
                print("[错误] 引擎启动后退出，请检查 MiniQMT 登录状态、端口占用和引擎日志。")
                break
            time.sleep(1.0)

    # 仅普通模式按启动计划启用 Worker/AI；Web-only 不读取或采纳用户偏好。
    if plan["with_worker"] and secure_env is not None:
        print("[Worker] 正在启动 Strategy Worker...")
        _start_strategy_worker(secure_env=secure_env)
        print()
    if plan["with_ai"] and secure_env is not None:
        print("[AI] 正在启动 AI Service...")
        _start_ai_service(secure_env=secure_env)
        print()

    print("=" * 60)
    print("  按 Ctrl+C 停止。")
    if not args.no_web:
        _print_frontend_hint(args.web_port, indent="  ")
        # P0-B 可观测面：把「Web 有监督」这件事在启动横幅里说清楚（客户/运维不看
        # 日志也知道 Web 崩了会被自动拉起，以及上限是多少）。
        _web_snapshot = web_supervision_snapshot()
        print(
            f"  [Web 监督] 退出后自动重启：退避 "
            f"{WEB_RESTART_BACKOFF_INITIAL_SEC:.0f}→{WEB_RESTART_BACKOFF_MAX_SEC:.0f}s，"
            f"限额 {_web_snapshot['max_per_hour']} 次/小时"
            f"（{WEB_RESTART_MAX_PER_HOUR_ENV} 可配，0 = 关闭）"
        )
    print("=" * 60)
    print()

    # 等待自有子进程退出，沿用同一 Web 有界重启监督器。
    try:
        while True:
            _report_child_exits()
            if miniqmt:
                engine_exit = miniqmt.observe_exit()
                if not _shutting_down:
                    miniqmt.retry_if_requested(resolve_qmt, start_engine)
                    tick_selfheal_quietly(selfheal, engine_exit)
            # G8 审计：监督拍异常不得外溢（详见 _launcher_web_supervisor.supervise_web_once）
            supervise_web_once(_web_supervisor)
            # 自愈监督器有待执行的重启时不得收摊：否则引擎崩溃后 launcher 会在
            # 退避窗口内整体退出，自动修复永远执行不到。
            if should_exit_main_loop() and not (
                selfheal is not None and selfheal.restart_pending()
            ):
                break
            time.sleep(1.0)
    finally:
        # 关停标志必须在杀子进程**之前**置位：_kill_all 会杀掉 Web，而关停期绝不
        # 允许监督器把它重启回来（越关越多）。
        mark_shutting_down()
        print("\n正在停止所有服务...")
        _kill_all()
        if miniqmt:
            miniqmt.close()
        print("已停止。")


if __name__ == "__main__":
    main()
