"""发行栈（Web Monitor + HFT Engine）拉起与自愈看门狗。

计划任务入口（scripts/register_stack_tasks.py 注册两条，同模块）：
- mynautilustrader_stack_launch   工作日 09:26 —— 发行栈拉起
- mynautilustrader_stack_watchdog 每 5 分钟    —— 发行栈自愈

两条任务同语义：探测 → 缺什么拉起什么 → 心跳 → 退出（短命任务）。
拉起目标永远走 ``run_xtquant_launcher``（发行栈唯一入口，强制 dry-run：
三套 ALLOW_LIVE_TRADING 置零，见其 _start_hft_engine docstring「发行版
铁律」）—— 本模块不复制其 QMT 探测 / env 注入 / 停机逻辑。

背景（2026-09-14 实机 09:48 重启实证）：mc 泳道有 mc_watchdog 每 5 分钟
自愈，Web Monitor / 主 HFT Engine 却无任何计划任务入口，重启后只能人工
拉起（09:48 断到 10:10+，盘中约 22 分钟空窗）。

判活口径：
- Web: **真 HTTP 探活** GET ``http://127.0.0.1:8765/api/health``（launcher
  --web-port 默认值，唯一权威），超时 ``_WEB_PROBE_TIMEOUT_SEC``（2s）；任何异常 /
  超时 / 非 2xx ⇒ 判死（进入判定矩阵）。**不是**裸 TCP connect —— 2026-09-29 实机：
  Web Monitor 进程（PID 5136）应用层卡死（``curl -m 8 /api/health`` → HTTP 000
  超时、访问日志 1h50m 零增长、py-spy 主线程常驻 starlette 中间件）时裸
  ``TcpClient.Connect`` 仍然成功（内核 accept 队列照收），只探传输层 ⇒ 心跳恒
  ``web: true`` ⇒ 自愈永不触发。**传输层通 ≠ 应用层活**。

「非 2xx ⇒ 判死」**不等于**「非 2xx ⇒ 必然拉起」——如实口径（2026-09-29 盲审
A1-2 更正，原 docstring 把前半句读成后半句）：

1. 判死只决定**进入判定矩阵**，矩阵输出的是候选动作（``spawned`` /
   ``blocked_lock_holder`` / ``degraded_qmt`` / ``cooldown``）；
2. 候选动作**还要过终端单实例锁闸**（``_lock_view`` → ``blocked_by_live_holder``）：
   持有者是**活着的他人进程**时本轮**直接 return，不拉起**。发行拓扑下持有者通常
   就是常驻的 ``run_xtquant_launcher``（其 ``_acquire_single_instance_lock()``
   成功即登记 ``atexit`` 释放，主循环期间**全程持锁**，见
   ``run_xtquant_launcher.py`` 主流程）——而此时恰恰可能正是「它拉起的 Web 应用层
   卡死」：**launcher 活着 ⇒ 锁闸拦下拉起 ⇒ 看门狗无法自愈**（2026-09-29 实机即
   人工 kill 持有者后才恢复）。这不是缺陷，是「单实例闸优先于自愈」的**有意序**；
   放开锁闸属**行为变更，须独立裁决**（本模块不自行放开）；
3. 故该形态下**必须人工/受控重启**：结束持有者进程（锁随 ``atexit`` 释放）→ 下一轮
   看门狗自动补位。心跳以 ``action_hint`` 显式给出该下一步（``blocked_by_live_holder``
   ⇒「结束持有者 PID」，``manual_restart_required`` ⇒「人工判读后受控重启」），
   读方无须自行从 action 标签反推处置。
- 引擎: engine_config.PID_FILE（惰性解析 MT_ENGINE_PID_FILE，与
  launcher 拉起的引擎同默认路径）+ tasklist 映像名 + cmdline 含
  run_hft_engine 三重确认。**任一确认不可得即按「已死」发起拉起** ——
  真活引擎由引擎侧 pid 守卫（write_pid_file 拒覆盖存活 PID）兜底拒绝
  第二实例，误判代价 = 一次失败拉起；反向（误判存活而跳过）才是不能
  自愈的半死态，故判向取「宁拉勿跳」。
- QMT 不可达（resolve_xtdata_port 连不通）且引擎缺失 → 本轮跳过引擎
  拉起（launcher 无 QMT 本就只起 Web，空拉起纯噪音），记 degraded。
- 冷却：10 分钟内已拉起过且状态未变 → 跳过本轮拉起（防 tasklist 探测
  系统性失败时每 5 分钟一轮的空拉起刷屏）。

心跳：data/intel/heartbeat/stack_watchdog.json（每轮原子写，含
web/engine 状态与 action），与 mc_watchdog.json 同范式。
**Web 或引擎任一不通的轮次**另带：

- ``lock_holder_pid`` —— 终端单实例锁的**存活**持有者（无活持有者一律 ``null``）；
- ``lock_state`` —— 锁的**四态**，不再折叠进 ``null``（2026-09-29 盲审 A1-1）：

  ==================== ========================================== ============================
  ``lock_state``       含义（互斥）                                ``lock_holder_pid``
  ==================== ========================================== ============================
  ``no_lock``          无锁文件 / 锁身份缺失 / 本进程自持          ``null``
  ``stale_dead_holder`` 锁文件在、持有者**已死**（僵尸残留）       ``null``（旧折叠口径同值）
  ``unknown``          探测面不可知（导入/读取/判活异常）          ``null``
  ``live_holder``      持有者**活着**（他人进程，锁闸据此拦拉起）  该 pid
  ==================== ========================================== ============================

  2026-09-29 实机现场正是 ``stale_dead_holder``（``terminal.lock`` pid=45632，
  持有者 ``run_xtquant_launcher`` 已死 13h）—— 旧口径只落 ``null``，读方**分不清**
  「无锁 / 探测不可知 / 僵尸残留」三种成因完全不同的态。
- ``lock_holder_reason`` —— 仅 ``unknown`` 轮出现（``Unknown.reason``，探测失败原因）；
- ``action_hint`` —— 读方直接可执行的下一步（``healthy`` / ``spawn`` /
  ``cooldown`` / ``blocked_by_live_holder`` / ``manual_restart_required``）。

新增字段只增不删：既有字段（web/engine/worker/ai/missing_components/action/
last_spawn_ts_ns）语义与形状一字不动。
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import http.client
import json
import logging
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Callable, TypedDict

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir, readonly_anchors
from my_trader_pkg.intel.heartbeat import heartbeat_dir

logger = logging.getLogger(__name__)

#: 终端单实例锁探测的原始结果形状（探测值, 锁身份态）—— 见 ``_lock_probe``。
LockProbe = tuple[int | None | Unknown, str]


class LockFields(TypedDict, total=False):
    """锁相关心跳字段（``_lock_view`` 产出, 只增不删）。"""

    lock_holder_pid: int | None
    lock_state: str
    lock_holder_reason: str


class LockView(TypedDict):
    """``_lock_view`` 的完整产出（字段面 + 调用方判据）。"""

    fields: LockFields
    has_live_holder: bool


_ROOT = Path(__file__).resolve().parents[1]  # my_trader
_WEB_PORT = 8765  # run_xtquant_launcher --web-port 默认值（唯一权威）
# 系统探针固定到 Windows 系统目录，避免从 PATH 解析出不受控的同名程序。
# 通过运行时路径权威源读取 SystemRoot，避免在看门狗内新增配置旁路。
_SYSTEM_ROOT = next(
    (anchor for anchor in readonly_anchors() if anchor.name.casefold() == "windows"),
    Path(r"C:\Windows"),
)
_TASKLIST_EXE = str(_SYSTEM_ROOT / "System32" / "tasklist.exe")
_TASKKILL_EXE = str(_SYSTEM_ROOT / "System32" / "taskkill.exe")
# taskkill「请求没有终止任何进程」的稳定退出码（本地化输出不可靠，只认 rc）。
# 注意该码并**不**精确等于「进程不存在」：本机实测对「存在但无法终止」（拒绝
# 访问/关键进程）同样返回 128 —— 终态由下方五探针复核独立兜底。
_TASKKILL_NOT_FOUND_RC = 128
_POWERSHELL_EXE = str(_SYSTEM_ROOT / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe")
# 两个落盘点在模块导入时绑定到统一状态环境。
_HEARTBEAT = heartbeat_dir() / "stack_watchdog.json"
_SPAWN_LOG = runtime_log_dir(root=_ROOT) / "stack_launch.log"
_SPAWN_COOLDOWN_SEC = 600.0  # 10 分钟（2 轮 watchdog）
_PROBE_TIMEOUT_SEC = 5.0
# Web 应用层探活超时（1~3s 量级）: 卡死的 Web 必须落在单轮预算内判死,
# 与拉起后的下一次探测不叠加成分钟级停顿。
_WEB_PROBE_TIMEOUT_SEC = 2.0

# tasklist/powershell 探测子进程必须带 CREATE_NO_WINDOW: pythonw（无控制台）
# 宿主下不带会经 Win11 默认终端闪可见窗口抢焦点（2026-09-14 弹窗风暴同根因,
# 详见 qmt_finder._NO_WINDOW 注释）；非 Windows 平台该常量为 0，等价不传。
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

# 分离拉起位标志: 字面量而非 subprocess 常量 —— DETACHED_PROCESS /
# CREATE_NEW_PROCESS_GROUP 在 typeshed 仅 win32 平台声明, 直接引用会挂非
# Windows 口径的 mypy (仓内先例: intel/ebb/launcher.py、momentum_confirm/launcher.py)。
_DETACHED_FLAGS = 0
if os.name == "nt":
    _DETACHED_FLAGS = 0x00000008 | 0x00000200

# 分离且隐藏: 新进程组保留(不受父 Ctrl+C 广播), CREATE_NO_WINDOW(0x08000000) 给
# 子进程一个**隐藏**控制台 —— 解释器经由 uv trampoline 二跳 spawn 真控制台子进程时,
# 继承的是隐藏控制台而非新建可见窗口(台账 P-20261002-gui-host-console-popup ④:
# DETACHED_PROCESS 宿主下永远给控制台子进程带隐藏标志; 2026-10-02 24h 审计 P3).
_HIDDEN_SPAWN_FLAGS = 0
if os.name == "nt":
    _HIDDEN_SPAWN_FLAGS = 0x00000200 | 0x08000000


def _now() -> str:
    # tz 用**关键字**传参: 心跳时间戳恒 UTC aware, 位置传参形态会被 naive_datetime
    # 债务扫描计为「未传 tz」(检测器只认 tz= 关键字)。
    return _dt.datetime.now(tz=_dt.UTC).isoformat(timespec="seconds")


def _web_listening() -> bool:
    """Web Monitor 判活 = **应用层**真探活（GET ``/api/health``），带超时。

    保留函数名（判活唯一调用点 + 既有测试的打桩名），语义按 2026-09-29 实机修正：
    **裸 TCP connect 不是判活**（内核 accept 队列照收半死进程的连接）。故只认
    HTTP 2xx；任何异常 / 超时 / 非 2xx ⇒ False（宁多拉一次，不放过半死 Web）。
    标准库实现（``http.client``，禁新增 requests 依赖）。
    """
    conn: http.client.HTTPConnection | None = None
    probe_ok = False
    try:
        conn = http.client.HTTPConnection("127.0.0.1", _WEB_PORT, timeout=_WEB_PROBE_TIMEOUT_SEC)
        conn.request("GET", "/api/health")
        resp = conn.getresponse()
        resp.read()  # 读完响应体, 及时释放连接
        probe_ok = 200 <= int(resp.status) < 300
    except Exception:  # 探测面: 构造/超时/拒连/非 2xx(HTTPError)/协议错 一律判死
        logger.warning("watchdog: Web /api/health 探活异常，按判死处理", exc_info=True)
        probe_ok = False
    finally:
        if conn is not None:
            conn.close()
    if probe_ok:
        return True
    return probe_ok


def _engine_pid() -> int | None:
    # engine_config.PID_FILE 是惰性属性 (ENG-001): 访问时才读 MT_ENGINE_PID_FILE,
    # 本进程 env 未设 → 默认 runtime_dir/hx_engine.pid, 与 launcher 拉起的引擎同路径.
    from my_trader_pkg.engine.engine_config import PID_FILE

    pid: int | None = None
    try:
        pid = int(PID_FILE.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        logger.warning("watchdog: 引擎 PID 文件读取/解析失败，按未运行处理")
        pid = None
    if pid is None:
        return None
    return pid


def _proc_image_and_cmdline(pid: int) -> tuple[str | None, str | None]:
    """tasklist 映像名 + PowerShell CIM cmdline。任一探测失败返回 None（不区分原因）。

    输出统一 GBK 解码 (errors=replace): 中文 Windows 下系统命令输出 GBK,
    text=True 默认编码受 PYTHONUTF8 影响会 UnicodeDecodeError。
    cmdline 探测用 PowerShell CIM 而非 wmic —— 本机 wmic 已从系统移除
    (2026-09-14 实机验收实证 qmt_finder 同款警告), CIM 为现役通道。
    """
    try:
        r = subprocess.run(  # nosec B607 —— 系统查询命令, 参数由本模块构造
            [_TASKLIST_EXE, "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            encoding="gbk",
            errors="replace",
            timeout=_PROBE_TIMEOUT_SEC,
            check=False,  # 探测命令, 非零码由下方 returncode 分支自行判读
            creationflags=_NO_WINDOW,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None, None
    if r.returncode != 0 or "INFO:" in r.stdout:
        return None, None
    first = r.stdout.splitlines()[0] if r.stdout.strip() else ""
    cols = [c.strip().strip('"') for c in first.split('","')]
    if len(cols) < 2 or not cols[1].isdigit() or int(cols[1]) != pid:
        return None, None
    image = cols[0]
    try:
        r2 = subprocess.run(  # nosec B607 —— 同上
            [
                _POWERSHELL_EXE,
                "-NoProfile",
                "-Command",
                f"(Get-CimInstance Win32_Process -Filter 'ProcessId={pid}').CommandLine",
            ],
            capture_output=True,
            text=True,
            encoding="gbk",
            errors="replace",
            timeout=_PROBE_TIMEOUT_SEC,
            check=False,  # 探测命令, 空输出/失败由下方空行分支自行判读
            creationflags=_NO_WINDOW,
        )
    except (subprocess.TimeoutExpired, OSError):
        return image, None
    lines = [ln for ln in r2.stdout.splitlines() if ln.strip()]
    cmdline = lines[0] if lines else None
    return image, cmdline


def engine_alive() -> bool:
    pid = _engine_pid()
    if pid is None:
        return False
    image, cmdline = _proc_image_and_cmdline(pid)
    if image is None or "python" not in image.lower():
        return False
    # cmdline 不可得 / 不含引擎特征 → 不认存活（宁拉勿跳，pid 守卫兜底）.
    return cmdline is not None and "run_hft_engine" in cmdline


def pid_file_alive(path: Path, feature: str) -> bool:
    """按 PID 文件 + 进程命令行确认可选发行组件存活。"""
    pid: int | None = None
    try:
        pid = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        logger.warning("watchdog: PID 文件读取/解析失败，按未存活处理: %s", path)
        pid = None
    if pid is None:
        return False
    image, cmdline = _proc_image_and_cmdline(pid)
    return bool(image and "python" in image.lower() and cmdline and feature in cmdline)


def _worker_alive() -> bool:
    from my_trader_pkg.run_strategy_worker import _resolve_pid_file

    return pid_file_alive(_resolve_pid_file(), "run_strategy_worker")


def _ai_alive() -> bool:
    from my_trader_pkg.run_ai_service import _resolve_pid_file

    return pid_file_alive(_resolve_pid_file(), "run_ai_service")


def _job_holder_alive() -> bool:
    """常驻 Job 硬顶持有者判活（`terminal_job_holder`）。

    为什么 watchdog 必须看它（2026-10-01）：miniquote 的 8GB 内存硬顶挂在**命名 Job**
    上，而命名 Job 的**名字随最后一个句柄关闭被摘除**（真机实测）——只有一个常驻进程
    长期持句柄，守卫才能每轮「打开 → 复核实际限额 → 必要时重设」。持有者缺失时硬顶
    不可复核（历史形态：每分钟一条 critical 告警）。判活口径与 worker/ai 同源（PID
    文件 + python 映像 + cmdline 含模块名），不做第二套。
    """
    alive = False
    # 探测面：模块不可导入 / PID 读失败一律按「未见持有者」处理，由本模块下轮冷却窗重拉
    with contextlib.suppress(Exception):
        from my_trader_pkg.common.terminal_job_holder import ENTRY_MODULE, pid_file_path

        alive = bool(pid_file_alive(pid_file_path(), ENTRY_MODULE))
    return alive


def _qmt_reachable() -> bool:
    port: int | None = None
    resolve_failed = False
    try:
        from my_trader_pkg.adapters.xtquant.port import resolve_xtdata_port

        port = resolve_xtdata_port()
    except Exception:  # 探测路径, 失败按不可达 (BLE001 已全局 ignore, 无需 noqa)
        logger.warning("watchdog: QMT 端口解析失败，按不可达处理", exc_info=True)
        resolve_failed = True
    if resolve_failed:
        return False
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(1.0)
        connect_ok = False
        try:
            s.connect(("127.0.0.1", port))
            connect_ok = True
        except OSError:
            logger.debug("watchdog: QMT 端口连接失败，按不可达处理")
            connect_ok = False
        if connect_ok:
            return True
        return connect_ok


def _read_heartbeat() -> dict[str, object]:
    heartbeat: dict[str, object] = {}
    try:
        data = json.loads(_HEARTBEAT.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            heartbeat = data
    except (OSError, ValueError):
        logger.warning("watchdog: 心跳文件读取/解析失败，按空心跳处理")
        heartbeat = {}
    if not heartbeat:
        return {}
    return heartbeat


def _write_heartbeat(payload: dict[str, object]) -> None:
    # 复用 common 原子落盘权威件 (架构收敛 C-03): 自带 allow_nan=False (心跳
    # payload 带监控读数, NaN 直透 JSON 出口是结构性缺口) + 同目录 tmp +
    # pid 后缀 (裸 .tmp 在两任务实例交叠时互踩)。
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(_HEARTBEAT, payload)


def _spawn_job_holder() -> None:
    """拉起常驻 Job 硬顶持有者（缺失即拉起，与 launcher 同分离起进程范式）。

    与 `_spawn_launcher` 的区别：持有者**不属于发行栈**（不碰 Web/引擎/终端锁），
    只长期持有命名 Job 句柄 ⇒ 守卫每轮可复核 8GB 限额。单实例由持有者自身的 PID
    文件占位保证（重复拉起时后到者立即退出）。
    """
    log = _SPAWN_LOG.parent / "terminal_job_holder.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as out:
        subprocess.Popen(  # nosec B603 —— 参数全部由本模块构造, 无外部输入
            [sys.executable, "-m", "my_trader_pkg.common.terminal_job_holder"],
            cwd=str(_ROOT),
            stdout=out,
            stderr=subprocess.STDOUT,
            creationflags=_HIDDEN_SPAWN_FLAGS,
            close_fds=True,
        )


def _spawn_launcher(flags: list[str]) -> int:
    # env 经 env_utils 单一权威源 (ConfigManager 契约); 裸 os.environ 直读
    # 属 code_debt_env_bypass (configs 域外绕行)。
    from my_trader_pkg.env_utils import env_str

    symbols = env_str("MT_STACK_SYMBOLS", "600000.SH")
    _SPAWN_LOG.parent.mkdir(parents=True, exist_ok=True)
    with _SPAWN_LOG.open("ab") as out:
        proc = subprocess.Popen(  # nosec B603 —— 参数全部由本模块构造, 无外部输入
            [
                sys.executable,
                *(
                    ["-I", "-B", str(_ROOT / "my_trader_pkg" / "run_xtquant_launcher.py")]
                    if "--web-only" in flags
                    else ["-m", "my_trader_pkg.run_xtquant_launcher"]
                ),
                *([] if "--web-only" in flags else ["--symbols", symbols]),
                *flags,
            ],
            cwd=str(_ROOT),
            stdout=out,
            stderr=subprocess.STDOUT,
            creationflags=_HIDDEN_SPAWN_FLAGS if "--web-only" in flags else _DETACHED_FLAGS,
            stdin=subprocess.DEVNULL if "--web-only" in flags else None,
            close_fds=True,
        )
    return int(proc.pid)


_NO_PID: int | None = None


def stop(*, web_only: bool = False, owner: dict | None = None) -> dict[str, object]:
    """停止由发行栈 launcher 管理的整棵进程树并复核已排空。"""

    if web_only:
        from my_trader_pkg.common import stack_web_owner

        return stack_web_owner.stop(
            SimpleNamespace(**globals()), owner or stack_web_owner.owner_context()
        )
    heartbeat = _read_heartbeat()
    if heartbeat.get("mode") == "web-only" and heartbeat.get("action") != "stopped":
        raise ValueError("Web-only owner 必须使用同模式停止合同")
    candidates: list[tuple[int, str]] = []
    launcher_pid = _to_int(heartbeat.get("launcher_pid"))
    if launcher_pid:
        candidates.append((launcher_pid, "run_xtquant_launcher"))
    engine_pid = _engine_pid()
    if engine_pid:
        candidates.append((engine_pid, "run_hft_engine"))
    for path_resolver, feature in (
        ("my_trader_pkg.run_strategy_worker", "run_strategy_worker"),
        ("my_trader_pkg.run_ai_service", "run_ai_service"),
        ("my_trader_pkg.common.terminal_job_holder", "terminal_job_holder"),
    ):
        try:
            module = __import__(path_resolver, fromlist=["_resolve_pid_file", "pid_file_path"])
            resolver = module.__dict__.get("pid_file_path")
            if resolver is None:
                resolver = module.__dict__.get("_resolve_pid_file")
            if resolver is None:
                raise AttributeError("缺少 PID 文件解析器")
            pid = _pid_from_path(resolver())
        except (ImportError, AttributeError, OSError, TypeError, ValueError):
            pid = _NO_PID
        if pid:
            candidates.append((pid, feature))
    killed: list[int] = []
    stop_errors = 0
    for pid, feature in candidates:
        image, command = _proc_image_and_cmdline(pid)
        if not image or not command or feature not in command:
            continue
        try:
            result = subprocess.run(
                [_TASKKILL_EXE, "/PID", str(pid), "/T", "/F"],
                check=False,
                capture_output=True,
                creationflags=_NO_WINDOW,
            )
        except OSError:
            stop_errors += 1
            continue
        # taskkill 返回码必须判读：此前无条件 killed.append 会把杀失败（拒绝访问/
        # 部分子树失败）的 pid 也计入 killed_pids，结果失真。rc=128 = 请求未终止
        # 任何进程（含核验后窄窗内自行退出、以及存在但拒绝访问两种形态），
        # 既非本轮回杀也非可确认的杀失败，不计入任何一侧；终态以五探针复核为准。
        if result.returncode == 0:
            killed.append(pid)
        elif result.returncode != _TASKKILL_NOT_FOUND_RC:
            stop_errors += 1

    def _still_alive(probe: Callable[[], bool]) -> bool:
        try:
            return bool(probe())
        except (OSError, RuntimeError, TypeError, ValueError):
            return _STOP_UNKNOWN_ALIVE

    _STOP_UNKNOWN_ALIVE = True
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if (
            not _still_alive(engine_alive)
            and not _still_alive(_web_listening)
            and not _still_alive(_job_holder_alive)
            and not _still_alive(_worker_alive)
            and not _still_alive(_ai_alive)
        ):
            break
        time.sleep(0.1)
    stopped = (
        not _still_alive(engine_alive)
        and not _still_alive(_web_listening)
        and not _still_alive(_job_holder_alive)
        and not _still_alive(_worker_alive)
        and not _still_alive(_ai_alive)
    )
    payload = {
        "ts": _now(),
        "ts_ns": time.time_ns(),
        "web": False,
        "engine": False,
        "worker": False,
        "ai": False,
        "terminal_job_holder": False,
        "missing_components": [],
        "action": "stopped" if stopped else "stop_failed",
        "last_spawn_ts_ns": _to_ns(heartbeat.get("last_spawn_ts_ns", 0)),
    }
    _write_heartbeat(payload)
    return {"stopped": stopped, "killed_pids": killed, "stop_errors": stop_errors}


def _pid_from_path(path: Path) -> int | None:
    try:
        value = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return _NO_PID
    return value if value > 0 else _NO_PID


def _lock_probe() -> LockProbe:
    """终端单实例锁探测 —— 原始三态结果 **＋ 锁身份四态**（不再折叠）。

    返回 ``(probe, lock_state)``：

    - ``probe`` 沿用执行三态收敛口径（与 ``common/unknown.py`` 同源），是**调用方
      决策面**：``int`` = 活持有者；``None`` = 确定无活持有者；``Unknown`` = 读值不可知
      （调用方按「宁拉勿停」继续拉起）。既有测试/调用对 ``_lock_holder_pid`` 的
      ``int | None | Unknown`` 打桩形态因此**零破坏**。
    - ``lock_state`` 是**读方面**（心跳字段），把原先一起被折叠成 ``None`` 的两种成因
      拆开：``stale_dead_holder``（锁文件在、持有者已死 = 2026-09-29 实机僵尸残留）
      与 ``no_lock``/``unknown`` 各自成态。四态见模块 docstring 表格。

    为什么必须拆（2026-09-29 盲审 A1-1）：「锁文件被死进程残留」正是当日实机现场，
    而旧口径下它与「无锁」「探测不可知」在心跳里**同为 ``null``** —— 读方拿不到
    「要不要人工清残留锁」这一步判断。

    为什么 watchdog 必须看它（2026-09-28 真机事故）：本模块的「补位栈」通过 launcher
    拉起，而 launcher **无差别持有整机终端锁**（``terminal.lock``）—— 补位栈又不提供
    Web Monitor ⇒ 一旦它在跑，用户终端的「启动后端」会被单实例闸顶回，Web 永远起不来。
    现场：dev watchdog 每 5 分钟拉一个 ``--no-web --no-engine --with-ai`` 补位栈，
    叠加旧版写入口径的 PID 复用误判，堆到 6 个实例、8765 全程无监听、终端界面只能
    显示「等待仪表盘数据…」。故**锁被活着的他人持有时不拉起**，只留心跳（含 holder pid）
    供人判读；真需要修复完整栈时，应先把持有者处理掉。
    """
    try:
        from my_trader_pkg._terminal_bootstrap import (
            _SINGLE_INSTANCE_LOCK_NAME,
            _holder_alive,
            _lock_ref,
            _terminal_config_dir,
        )
    except Exception as exc:  # 探测面不可得 → 读值不可知（调用方宁拉勿停）
        return Unknown(f"terminal bootstrap import failed: {exc}"), "unknown"
    try:
        ref = _lock_ref(_terminal_config_dir() / _SINGLE_INSTANCE_LOCK_NAME)
    except Exception as exc:
        return Unknown(f"lock ref read failed: {exc}"), "unknown"
    if ref is None:
        # 锁文件不存在 / 无 pid 身份（_lock_ref 折叠口径）⇒ 无锁可持。
        return None, "no_lock"
    pid, started_wall = ref
    if pid == os.getpid():
        return None, "no_lock"
    try:
        alive = _holder_alive(pid, started_wall)
    except Exception as exc:
        return Unknown(f"holder liveness probe failed: {exc}"), "unknown"
    return (pid, "live_holder") if alive else (None, "stale_dead_holder")


def _lock_holder_pid() -> int | None | Unknown:
    """终端单实例锁的**存活**持有者 pid（执行三态：活 / 无 / 不可知）。

    探测不可知 → ``Unknown``（原因留痕供心跳 ``lock_holder_reason``）；无锁 /
    僵尸残留 / 本进程自持 → ``None``（确定无活持有者）。**决策面**口径与历史一致
    （调用方对 ``Unknown`` 按「宁拉勿停」处置）——「无锁」与「僵尸残留」的区分走
    ``_lock_probe`` 的 ``lock_state`` 字段，不靠本函数的返回值。
    """
    probe, _state = _lock_probe()
    return probe


#: 本模块 ``_lock_holder_pid`` 的**原始**函数对象（身份比对基准，见 ``_resolve_lock_probe``）。
_LOCK_HOLDER_PID_ORIG = _lock_holder_pid


def _resolve_lock_probe() -> object:
    """本轮要用的锁探测结果（**兼容旧打桩形态**，单点取值）。

    为什么需要这层兼容（2026-09-29 实现期实测）：``_lock_holder_pid`` 是本模块既有的
    探测入口，仓内**不在本次写作范围**的旧测试仍把它打成 ``lambda: None`` /
    ``lambda: 4242``（``tests/test_stack_watchdog.py`` 的 ``isolated`` 夹具与那两条锁
    用例）。若 ``ensure()`` 只认新入口 ``_lock_probe``，这些旧桩会**静默失效** ——
    探测落到真实现，用例转去读本机真实 ``terminal.lock``（实测 9 条转红，且属环境
    相关的伪红，与本轮修复无关）。故此处按身份比对适配：

    - ``_lock_holder_pid`` 仍是本模块原件（未被替换）⇒ 走新入口 ``_lock_probe``
      （带 ``lock_state``，僵尸残留可辨）；
    - 它已被替换（旧桩）⇒ 调那个桩，并把读数归一成新形状（``int`` ⇒ ``live_holder``、
      ``None`` ⇒ ``no_lock``、``Unknown`` ⇒ ``unknown``）—— 桩语义与历史逐字一致。
    """
    if _lock_holder_pid is not _LOCK_HOLDER_PID_ORIG:
        legacy = _lock_holder_pid()
        if is_unknown(legacy):
            return legacy, "unknown"
        return (legacy, "live_holder") if legacy is not None else (None, "no_lock")
    return _lock_probe()


def _unknown_reason(probe: Unknown) -> str:
    """``Unknown.reason`` 的安全取用（空/非字符串一律退化为固定文案）。"""
    return str(getattr(probe, "reason", "") or "") or "探测不可知"


def _lock_view(probe: object) -> LockView:
    """把探测结果归一成心跳字段 + 调用方判据（**单点**，防两处口径漂移）。

    入参**故意宽**（``object``）：既有测试与调用把 ``_lock_holder_pid`` 打桩成
    ``int``（活持有者）/ ``None``（无活持有者）/ ``Unknown``（不可知），本函数把
    这三种形态与真实现的 ``(holder, lock_state)`` 元组一并吃下 —— 打桩形态零破坏。

    返回 ``{"lock_holder_pid", "lock_state", "lock_holder_reason"(仅 unknown)}``；
    另一个返回值 ``has_live_holder`` 是**调用方判据**：True 当且仅当「锁被活着的
    他人持有」⇒ 本轮不拉起（见 ``_lock_probe`` / 模块 docstring 的锁闸序）。
    """
    holder: int | None = None
    reason: str | None = None
    if isinstance(probe, tuple) and len(probe) == 2:
        holder_raw, state_raw = probe
        if is_unknown(holder_raw):
            # 元组形态下 holder 就是 ``Unknown`` 本体（``_lock_probe`` 的真返回形状）
            # ⇒ 原因必须一并透出，否则 ``lock_holder_reason`` 只在天真的裸 Unknown
            # 打桩下才出现（真探测链反而丢原因 —— 本函数实现期实测踩到）。
            reason = _unknown_reason(holder_raw)
        else:
            holder = holder_raw if isinstance(holder_raw, int) else None
        lock_state = str(state_raw)
    elif is_unknown(probe):
        lock_state = "unknown"
        reason = _unknown_reason(probe)
    elif probe is None:
        lock_state = "no_lock"
    elif isinstance(probe, int):
        lock_state = "live_holder"
        holder = probe
    else:
        # 打桩给回非约定类型（如字符串）：既非活持有者也非确定无锁 ⇒ 按不可知处置
        # （宁拉勿停），并留痕说明形态。
        lock_state = "unknown"
        reason = f"锁探测返回非约定类型 {type(probe).__name__}"
    fields: LockFields = {"lock_holder_pid": holder, "lock_state": lock_state}
    if reason is not None:
        fields["lock_holder_reason"] = reason
    return {"fields": fields, "has_live_holder": lock_state == "live_holder"}


def _action_hint(action: str | None, lock_state: str) -> str:
    """读方**直接可执行**的下一步（与 action 标签同源，但不要求读方反推）。

    取值为固定六态之一；``spawn`` 族在「锁文件有死持有者残留」时补注接管提示
    （下一轮 launcher 的 O_EXCL 接管会顶掉残留锁，无须人工干预）。
    """
    if action is None:
        return "manual_restart_required"  # 早退/不可判定轮: 由人判读后受控重启
    if action in {"spawned", "spawned_components"}:
        return "spawn"
    if action == "blocked_lock_holder":
        return "blocked_by_live_holder"  # 下一步 = 结束持有者 PID（锁随 atexit 释放）
    if action == "cooldown":
        return "cooldown"
    if action == "degraded_qmt":
        # 本分支不拉起, 且未过锁闸判定 ⇒ 无自愈动作可期, 只能人工判读后受控重启。
        return "manual_restart_required"
    if action == "healthy":
        return "healthy"
    return "manual_restart_required"


def _to_ns(value: object) -> int:
    """心跳时戳字段稳健 int 化; 失败返回 0 (显式值, 非吞异常)."""
    parsed: int | None = None
    try:
        parsed = int(str(value))
    except (TypeError, ValueError):
        logger.debug("watchdog: 时间戳字段非法，按 0 处理: %r", value)
        parsed = None
    if parsed is None:
        return 0
    return parsed


def _last_spawn_ts_ns(prev: dict[str, object]) -> int:
    """最后拉起时刻 (ns); 心跳 last_spawn_ts_ns 优先, 旧格式回落 spawned 行的 ts_ns."""
    raw = prev.get("last_spawn_ts_ns")
    if raw is not None:
        n = _to_ns(raw)
        if n > 0:
            return n
    if prev.get("action") == "spawned":
        return _to_ns(prev.get("ts_ns", 0))
    return 0


def _to_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        return _NO_PID
    try:
        number = int(value)
    except ValueError:
        return _NO_PID
    return number if number > 0 else _NO_PID


def _cooldown_skip(prev: dict[str, object], action: str) -> bool:
    """冷却判据 = 距**最后拉起** < 10 分钟 (防探测失败刷屏).

    2026-09-15 审计 A5: 旧判据要求 prev.action == "spawned", 而冷却命中轮
    会把心跳 action 改写为 "cooldown" → 下一轮判据失配放行, 冷却只挡一轮,
    拉起周期退化为 2×interval。改为独立 last_spawn_ts_ns 字段 (冷却写转发)。
    """
    if action not in {"spawned", "spawned_components"}:
        return False
    last = _last_spawn_ts_ns(prev)
    if last <= 0:
        return False
    return (time.time_ns() - last) < int(_SPAWN_COOLDOWN_SEC * 1e9)


def ensure(*, web_only: bool = False) -> int:
    if web_only:
        from my_trader_pkg.common import stack_web_owner

        return stack_web_owner.ensure(SimpleNamespace(**globals()))
    previous = _read_heartbeat()
    if previous.get("mode") == "web-only" and previous.get("action") != "stopped":
        raise ValueError("Web-only owner 未排空，不得切换整栈模式")
    web_ok = _web_listening()
    engine_ok = engine_alive()
    # PID 文件只在 --with-worker/--with-ai 启动过且进程仍应运行时存在；
    # 文件不存在表示该可选组件未启用，不会改变默认 Web+HFT 启动语义。
    worker_pid = None
    ai_pid = None
    try:
        from my_trader_pkg.run_strategy_worker import _resolve_pid_file as _worker_pid_path
        from my_trader_pkg.run_ai_service import _resolve_pid_file as _ai_pid_path

        worker_pid = _worker_pid_path()
        ai_pid = _ai_pid_path()
    except Exception:
        logger.debug("可选组件 PID 文件路径解析失败，按未启用继续", exc_info=True)
        pass
    worker_expected = bool(worker_pid and worker_pid.exists())
    ai_expected = bool(ai_pid and ai_pid.exists())
    worker_ok = _worker_alive() if worker_expected else True
    ai_ok = _ai_alive() if ai_expected else True
    # Job 硬顶持有者（2026-10-01）：与 web/engine 矩阵**正交**的独立组件 —— 栈全健康也
    # 必须可见（硬顶与栈健康无关）。真实分工：**拉起归本模块**（持有者不是计划任务，
    # 只能由常驻/定时看门狗补位），`terminal_guard` 每轮只做**复核**（它没有拉起代码）。
    holder_ok = _job_holder_alive()
    prev = _read_heartbeat()
    launcher_pid = _to_int(prev.get("launcher_pid"))
    # 拉起冷却（2026-10-02 独立审计 P2-5）：持有者若**永远起不来**（如 Job 建不出来），
    # 无冷却就是「每 5 分钟一个新进程 + 日志无界增长」；按 launcher 同款冷却（10 分钟）+
    # 心跳留痕 `holder_spawn_ts_ns`。
    holder_spawn_ts_ns = _to_ns(prev.get("holder_spawn_ts_ns", 0))
    if not holder_ok:
        now_ns = time.time_ns()
        if holder_spawn_ts_ns <= 0 or (now_ns - holder_spawn_ts_ns) >= int(
            _SPAWN_COOLDOWN_SEC * 1e9
        ):
            with contextlib.suppress(Exception):
                _spawn_job_holder()  # 失败不抛：下个冷却窗口自然重试，心跳如实记 holder_ok
            holder_spawn_ts_ns = now_ns

    # 锁诊断（2026-09-29 补, 同轮 A1-1/A1-2 扩字段）: Web 或引擎任一不通时,
    # 「锁被谁持有、是哪一态」是现场第一判读项（补位栈抢整机终端锁事故, 见
    # ``_lock_probe``）—— 所有非健康分支的心跳都带 ``lock_holder_pid`` /
    # ``lock_state``; 健康轮不新增探测, 既有字段一字不动。
    lock_fields: LockFields = {}
    if not (web_ok and engine_ok):
        lock_fields = _lock_view(_resolve_lock_probe())["fields"]
    lock_state = str(lock_fields["lock_state"]) if "lock_state" in lock_fields else ""
    # 锁闸判据单点: 真实现走 ``_lock_view``；两侧健康但缺可选组件时那条路径还
    # **未探过锁**，故此处按需补探一次（每轮至多一次，读数与决策同源）。
    has_live_holder = bool(lock_fields.get("lock_holder_pid"))

    missing_optional = []
    if worker_expected and not worker_ok:
        missing_optional.append("worker")
    if ai_expected and not ai_ok:
        missing_optional.append("ai")

    def _hb(
        action: str, *, last_spawn_ts_ns: int, launcher_pid: int | None = launcher_pid
    ) -> dict[str, object]:
        """心跳装配单点（四个写点共用, 防某个分支漏带锁信息）。

        ``action_hint`` 与 ``action`` 同源但**不要求读方反推**：卡死 Web 被锁闸拦下
        时的下一步（结束持有者 PID）在 ``blocked_lock_holder`` 轮里不靠猜（A1-2）。
        锁字段只在**非健康轮**出现（``lock_fields`` 健康轮为空 ⇒ 本装配函数自动
        不产出锁字段与 ``action_hint``），既有健康轮心跳形状因此一字不动。
        """
        payload: dict[str, object] = {
            "ts": _now(),
            "ts_ns": time.time_ns(),
            "web": web_ok,
            "engine": engine_ok,
            "worker": worker_ok,
            "ai": ai_ok,
            "terminal_job_holder": holder_ok,
            "holder_spawn_ts_ns": holder_spawn_ts_ns,
            "missing_components": missing_optional,
            "action": action,
            **lock_fields,
            "last_spawn_ts_ns": last_spawn_ts_ns,
        }
        if launcher_pid is not None:
            payload["launcher_pid"] = launcher_pid
        if lock_state:
            payload["action_hint"] = _action_hint(action, lock_state)
        return payload

    # 判定矩阵: 两侧健康 → 不拉; 引擎在 Web 缺 → 只补 Web; Web 在引擎缺 →
    # QMT 可达才补引擎; 两侧皆缺 → QMT 可达全量拉起, 不可达只起 Web
    # (launcher 无 QMT 本就跳过引擎, 显式 --no-engine 免空拉起噪音).
    #
    # ⚠ 「只缺可选组件」分支的前提是 **Web 与 Engine 已健康**（2026-09-28 真机事故修正）：
    # 旧写法把它排在矩阵**之前**，于是「AI/Worker 缺 + Web 也缺」时会拉一个
    # ``--no-web --no-engine --with-ai`` 补位栈 —— 它**补不上 Web**（自相矛盾），
    # 却照样抢整机终端锁（见 ``_lock_probe``）⇒ Web 永远起不来。
    if missing_optional and web_ok and engine_ok:
        action = "spawned_components"
        flags = ["--no-web", "--no-engine"]
        if "worker" in missing_optional:
            flags.append("--with-worker")
        if "ai" in missing_optional:
            flags.append("--with-ai")
    elif web_ok and engine_ok:
        action = "healthy"
        # 此处不写类型注解：``flags`` 已由上面的分支赋值推断为 ``list[str]``，
        # 再带注解会被 mypy 判为 [no-redef]（同一作用域的重复声明）。
        flags = []
    elif not web_ok and engine_ok:
        action = "spawned"
        flags = ["--no-engine"]
    elif web_ok and not engine_ok and not _qmt_reachable():
        # 2026-09-29: 本分支原先只写 degraded_qmt 即 return, 令专为 2026-09-28 抢锁
        # 事故加的 ``blocked_lock_holder`` 可见性被分支序永久短路。实机组合
        # 「Web 卡死(判活假阳性) + 引擎死 + QMT 不可达 + 锁被僵尸持有」落在此分支,
        # 故这里也必须带锁信息, 否则心跳里对该组合零信息（A1-1）。
        #
        # 本分支**不经锁闸**（不打拉起的算盘），故 action 保持 ``degraded_qmt``;
        # 但 action_hint 必须诚实给出下一步 —— 无自愈动作可期 ⇒ 人工受控重启。
        _write_heartbeat(_hb("degraded_qmt", last_spawn_ts_ns=_last_spawn_ts_ns(prev)))
        print(
            f"[stack-watchdog] Web={web_ok} Engine={engine_ok} QMT 不可达 → 跳过引擎拉起"
            f"（锁 state={lock_state} holder={lock_fields.get('lock_holder_pid')}）"
        )
        return 0
    elif web_ok and not engine_ok:
        action = "spawned"
        flags = ["--no-web"]
    else:  # 两侧皆缺
        action = "spawned"
        flags = ["--no-engine"] if not _qmt_reachable() else []

    if action in {"spawned", "spawned_components"}:
        # 锁被活着的他人持有 ⇒ 本轮不拉起：补位栈会抢整机终端锁且不提供 Web，
        # 拉起只会把「Web 缺失」锁死（2026-09-28 真机事故，见 _lock_probe）。
        # ★ 如实口径（A1-2）：发行拓扑下持有者通常就是**常驻 launcher**，即「Web 卡死
        #   的那个栈自己的父进程」⇒ 本条 return 就是「卡死 Web 不会自愈」的现场机制；
        #   放开锁闸属行为变更，须独立裁决（本模块不自行放开），故这里只把
        #   action_hint 显式指到「结束持有者 PID」，让人工/受控重启成为可执行下一步。
        if not lock_fields:  # 两侧健康但缺可选组件: 本条路径同样要看锁, 且每轮只探一次
            lock_fields = _lock_view(_resolve_lock_probe())["fields"]
            lock_state = str(lock_fields.get("lock_state") or "unknown")
            has_live_holder = bool(lock_fields.get("lock_holder_pid"))
        if lock_state == "unknown":
            # 探测不可知：按「宁拉勿停」继续拉起（与旧折叠口径一致），但留痕可见
            print(
                f"[stack-watchdog] 终端锁持有者探测不可知"
                f"（{lock_fields.get('lock_holder_reason')}）→ 按可拉起处理"
            )
        if has_live_holder:
            _write_heartbeat(_hb("blocked_lock_holder", last_spawn_ts_ns=_last_spawn_ts_ns(prev)))
            print(
                f"[stack-watchdog] 终端单实例锁被 PID {lock_fields['lock_holder_pid']} 持有"
                " → 本轮不拉起（补位栈会抢锁且不提供 Web Monitor）;"
                " 需人工/受控重启: 结束该持有者进程即可释放锁"
            )
            return 0
        if _cooldown_skip(prev, action):
            # 冷却心跳转发最后拉起时刻 —— 判据不随 action 标签改写而失配
            _write_heartbeat(
                _hb("cooldown", last_spawn_ts_ns=_last_spawn_ts_ns(prev) or time.time_ns())
            )
            print("[stack-watchdog] 冷却期内, 跳过本轮拉起")
            return 0
        launcher_pid = _spawn_launcher(flags)
        print(f"[stack-watchdog] 已拉起发行栈 (flags={flags or '[]'})")

    _write_heartbeat(
        _hb(
            action,
            # 拉起轮记锚点; 非拉起轮转发旧锚点 (无则缺省 0 → 判据自然放行)
            last_spawn_ts_ns=(
                time.time_ns()
                if action in {"spawned", "spawned_components"}
                else _last_spawn_ts_ns(prev)
            ),
            launcher_pid=launcher_pid,
        )
    )
    print(f"[stack-watchdog] Web={web_ok} Engine={engine_ok} action={action}")
    return 0


def main(argv: list[str] | None = None) -> int:
    """运行一轮发行栈探测，校验计划任务声明的入口角色。

    ``scheduled_tasks.toml`` 为固定拉起和分钟自愈任务分别声明
    ``--role launch`` / ``--role watchdog``。两种角色目前共享同一套
    ``ensure`` 判定矩阵；仍保留无参数默认值以兼容已生成的旧 bat 入口。
    """
    parser = argparse.ArgumentParser(description="发行栈拉起与自愈看门狗")
    parser.add_argument(
        "--role",
        choices=("launch", "watchdog"),
        default="watchdog",
        help="计划任务角色（默认 watchdog，兼容旧版无参数入口）",
    )
    parser.add_argument("--web-only", action="store_true", help="只管理本候选 Web owner")
    parser.add_argument("--stop", action="store_true", help="停止同模式 owner 的自有进程树")
    args = parser.parse_args(argv)
    if args.stop:
        return 0 if stop(web_only=args.web_only).get("stopped") is True else 2
    return ensure(web_only=True) if args.web_only else ensure()


if __name__ == "__main__":
    sys.exit(main())
