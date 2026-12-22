#!/usr/bin/env python3
"""计划任务注册四件单源 (AR-02 / CI 与门禁体系 SPEC R11)。

历史: `_pythonw()` (pyvenv.cfg home 探测) 6 份逐字拷贝、schtasks+GBK bat
模板 7 份 —— 修一个坑 (GBK 编码 / 路径转义 / 8-20 事故根因) 要改 N 处。
本模块收敛四件:
1. `pythonw()`    基础解释器 pythonw 探测 (禁 uv 跳板弹窗, 8-19/8-20 事故);
2. `bat_head()`   GBK bat 公共头 (清代理 + PYTHONPATH 补 .venv site-packages;
                  客户态另钉 `PYTHONDONTWRITEBYTECODE=1`, 禁写安装目录字节码缓存);
3. `register_task()` / `unregister_task()`  schtasks 幂等注册/注销;
4. `load_task_manifest()`  读 `configs/scheduled_tasks.toml` 单源清单。

存量 register_*.py 逐批迁移 (迁移前先有 TOML↔schtasks 一致性钉子,
tests/test_scheduled_tasks_consistency_20260827.py)。
"""

from __future__ import annotations

import importlib
import json
import logging
import os
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from pathlib import Path
from typing import Any

try:
    from os_tool_output_codec import decode_os_output
except ModuleNotFoundError:  # 作为 scripts 包导入时，依赖位于同级目录
    from scripts.os_tool_output_codec import decode_os_output

# Windows 上「无控制台宿主启动控制台程序」必须带 CREATE_NO_WINDOW（否则弹出可见控制台窗口）:
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

_ROOT = Path(__file__).resolve().parent.parent  # my_trader

# ── 落点改道（R9-A-1，2026-09-21）──────────────────────────────────────────
# 背景：本模块原以「开发机主树」为唯一假设 —— 代码根 = 脚本上两级、bat 落
# scripts/intel_tasks/、解释器走 .venv。**客户机（安装态）三条全不成立**：
# 代码在 <安装目录>/resources/app 且 Program Files 非管理员**只读**；解释器是随包
# 嵌入式 python（无 .venv）；bat 与运行期状态必须落**可写用户目录**。
# 这是 R9-A-1「82 计划任务客户机零注册」的架构前置：注册器不改路径假设，
# 就无法在客户机上生成可用的 bat。
#
# 纪律：三个 env 全缺省时，返回值与改动前**逐字节一致** ⇒ 开发机零行为变化
# （钉子 tests/test_register_common_paths_r9.py 正/负双向锁死）。
ROOT_ENV = "MT_TASK_RUNTIME_ROOT"  # 代码根（安装态 = resources/app）
BAT_DIR_ENV = "MT_TASK_BAT_DIR"  # bat 落点（安装态必须可写，不能在 Program Files）
PYTHONW_ENV = "MT_TASK_PYTHONW"  # 解释器（安装态 = 嵌入式 pythonw.exe）
STATE_ROOT_ENV = "MT_TASK_STATE_ROOT"  # 运行时状态根（安装态必须可写；缺省 = 代码根）


def write_task_file(
    path: Path, content: str | bytes, *, encoding: str = "utf-8", errors: str = "strict"
) -> None:
    """注册产物唯一写口：先纳入当前局部事务，再保留原编码/换行语义原子替换。"""
    try:
        from register_project_scheduler import track_registration_file
    except ModuleNotFoundError:
        from scripts.register_project_scheduler import track_registration_file

    track_registration_file(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        if isinstance(content, bytes):
            temporary.write_bytes(content)
        else:
            temporary.write_text(content, encoding=encoding, errors=errors)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


# ── 长路径前缀剥离（2026-11-12 盘后批全线 exit 3 根因）──────────────────────
# ``\\?\`` 只对 Win32 文件系统 API 有效：Python 自身的 import 可容忍它，但 cmd
# 用它**启动可执行文件**会直接报 "The system cannot find the path specified."
# 并返回 3。2026-11-12 实测：intel_universe / intel_st_scan / intel_bc_scan 三个
# 计划任务因此全在 Python 启动前就死，连批日志都写不出来（心跳不更新，表面看
# 像"调度漏跑"）。故凡要写进 bat 或作为 argv 传出去的路径一律剥离该前缀。
def strip_long_path_prefix(value: str | Path) -> str:
    r"""剥离 ``\\?\`` / ``\\?\UNC\`` 前缀；无前缀的路径原样返回。"""
    text = str(value)
    if text.startswith("\\\\?\\UNC\\"):
        return "\\\\" + text[len("\\\\?\\UNC\\") :]
    if text.startswith("\\\\?\\"):
        return text[len("\\\\?\\") :]
    return text


def runtime_root(root: Path | None = None) -> Path:
    """代码根：`MT_TASK_RUNTIME_ROOT` 优先，缺省 = 仓库内 my_trader/（原行为）。"""
    raw = os.environ.get(ROOT_ENV, "").strip()
    if raw:
        return Path(strip_long_path_prefix(raw))
    return root or _ROOT


def bat_dir(root: Path | None = None) -> Path:
    """bat 落点：`MT_TASK_BAT_DIR` 优先，缺省 = <代码根>/scripts/intel_tasks（原行为）。"""
    raw = os.environ.get(BAT_DIR_ENV, "").strip()
    if raw:
        return Path(raw)
    return runtime_root(root) / "scripts" / "intel_tasks"


def expected_bat_name(task: str) -> str:
    """任务名 → 该任务动作应引用的 bat 文件名（单一推导，禁第二张映射表）。

    注册器当前把 bat 文件名写在各自的 schtasks 参数里；本函数是**只读核验面**的
    同一口径：``--verify-registered`` 用它把「缺哪条任务」展开成「期望哪个 bat」，
    注册器用它把「bat 没落盘」变成 rc≠0。1.0.42 事故里 ``intel_lhb_refresh.bat``
    从未生成、注册清单 68 vs TOML 69，派发器 ``load_registered_tasks`` 直接抛
    ``ValueError`` 启动即退 —— 缺 bat 必须能被点名，不再静默漏注册。

    命名规则来自五个 standard 注册器的实际落点（``scripts/intel_tasks``）：
    · ``mynautilustrader_intel_<x>`` / ``mynautilustrader_paper_<x>`` → ``intel_<x>.bat``
    · ``mynautilustrader_ebb_<x>`` → ``intel_ebb_<x>.bat``
    · ``mynautilustrader_auction_full`` → ``intel_auction_full.bat``
    · ``mynautilustrader_task_sentinel`` → ``intel_task_sentinel.bat``
    · ``mynautilustrader_fund_health_watchdog`` → ``intel_fund_health_watchdog.bat``
    · 两个历史例外：``eod_reconcile.bat`` / ``project_scheduler.bat``。
    · 两个**复用主 bat** 的重试触发点：``intel_market_data_sync_retry`` /
      ``intel_bc_scan_retry`` 的动作仍指向主批 bat（20:16 与 16:05 重试不另生成
      bat，见 ``register_intel_scheduled_tasks.register()`` 注释）；
      ``intel_bc_research_retry`` 同款（19:10 重试复用 ``intel_bc_research.bat``）；
      ``intel_bc_research_late`` 亦同（21:30 晚槽复用 ``intel_bc_research.bat``，A-08）。
    """
    suffix = task.removeprefix("mynautilustrader_")
    if suffix == "project_scheduler":
        return "project_scheduler.bat"
    if suffix == "eod_reconcile":
        return "eod_reconcile.bat"
    if suffix == "intel_market_data_sync_retry":
        return "intel_market_data_sync.bat"
    if suffix == "intel_bc_scan_retry":
        return "intel_bc_scan.bat"
    if suffix in ("intel_bc_research_retry", "intel_bc_research_late"):
        return "intel_bc_research.bat"
    if suffix.startswith("intel_"):
        suffix = suffix[len("intel_") :]
    return f"intel_{suffix}.bat"


def expected_bat_path(task: str, directory: Path | None = None) -> Path:
    """``expected_bat_name`` 的落点展开；默认走 :func:`bat_dir` 当前权威。"""
    base = bat_dir() if directory is None else directory
    return base / expected_bat_name(task)


def log_root(root: Path | None = None) -> Path:
    """日志/状态根：`MT_TASK_STATE_ROOT` 优先，缺省 = 代码根（**原行为，逐字节一致**）。

    为什么必须与代码根分开（R9-A-1）：安装态代码根是 ``C:\\Program Files\\<产品名>``
    （WiX ``InstallScope="perMachine"``，实测 ``main.wxs:28``），非管理员**只读**，
    而各注册器的 bat 模板把 ``mkdir``/``2>>`` 错误日志一律锚在 ``{root}\\logs``
    ⇒ 客户机上 mkdir 失败、重定向失败，任务**还没跑到业务代码就死在 bat 里**。
    开发机上两者同值，故缺省行为零变化（钉子锁死正/负双向）。
    """
    raw = os.environ.get(STATE_ROOT_ENV, "").strip()
    if raw:
        return Path(raw)
    return runtime_root(root)


def _windows_registration_names() -> dict[str, str]:
    from my_trader_pkg.common.project_schedule import REGISTRATION_RECEIPT

    try:
        receipt = json.loads((log_root() / REGISTRATION_RECEIPT).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if receipt.get("registration_state") == "preparing" and "pending_windows_task_names" in receipt:
        return receipt["pending_windows_task_names"]
    from scripts.project_scheduler import registered_windows_names

    return registered_windows_names(receipt)


def windows_registration_task_name(task: str) -> str:
    """普通注册与注销沿用已隔离任务的新物理名。"""
    return _windows_registration_names().get(task, task)


def state_env_block(root: Path | None = None) -> dict[str, str]:
    """客户态要注入 bat 的状态落点 env（缺省态返回空 dict ⇒ bat 逐字节不变）。

    权威是 ``my_trader_pkg.common.runtime_paths``（与 launcher 侧同一份布局，
    禁止第二实现）—— 读写必须同源：批次写用户目录而 Web 读安装目录会让前端
    股票池恒空。惰性 import：注册器早期阶段 ``my_trader_pkg`` 可能还没上 sys.path，
    且缺省态根本不需要它。
    """
    raw = os.environ.get(STATE_ROOT_ENV, "").strip()
    if not raw:
        return {}
    state_root = Path(raw)
    try:
        sys.path.insert(0, str(runtime_root(root)))
        from my_trader_pkg.common.runtime_paths import runtime_data_env
    except ImportError as exc:
        print(
            f"[register_common] 无法从 {runtime_root(root)} 导入 my_trader_pkg.common."
            "runtime_paths —— 状态落点权威缺失，拒绝出半成品 bat（客户机上会静默写只读目录）",
            file=sys.stderr,
        )
        raise SystemExit(2) from exc
    return runtime_data_env(state_root)


def knowledge_cache_env_block(state_block: dict[str, str]) -> dict[str, str]:
    """客户态 bat 要显式绑定的 embedding 模型缓存落点（HF_HOME 唯一权威 = state_paths）。

    2026-11-27 盘后批 embedding 全线降级：开发用的用户级 ``HF_HOME`` 指向不存在的
    目录，bat 又不设该键，批进程继承宿主值，``cluster.hf_cache_dirs()`` 显式值优先
    => 在 ``local_files_only`` 下去空目录找模型。故 bat 必须**显式**覆盖：

    - ``HF_HOME`` = 由本 bat 已绑定的 ``MT_INTEL_DATA_DIR`` 经
      ``knowledge.state_paths`` 派生（本函数不复制路径布局）；
    - ``HF_HUB_CACHE`` 置空：宿主残留的 hub 缓存键优先级高于 ``HF_HOME``，
      不清掉同样会绕过 state 缓存。

    ``state_block`` 缺 ``MT_INTEL_DATA_DIR``（缺省态）时返回空 dict => bat 逐字节不变。
    """
    intel = state_block.get("MT_INTEL_DATA_DIR", "").strip()
    if not intel:
        return {}
    from my_trader_pkg.knowledge.state_paths import (
        HF_CACHE_SUBDIR,
        HF_HOME_ENV,
        knowledge_rag_root,
    )

    return {
        HF_HOME_ENV: str(knowledge_rag_root(intel) / HF_CACHE_SUBDIR),
        "HF_HUB_CACHE": "",
    }


# 24h 审计补3 (2026-08-29): schtasks 调用统一超时 —— 对齐
# register_intel_scheduled_tasks._SCHTASKS_TIMEOUT 口径, 服务卡死时
# 注册/注销命令不再无限挂起。
_SCHTASKS_TIMEOUT = 30


EMBEDDED_PYTHON_DIRNAME = ".python-embedded"


def embedded_interpreter(root: Path | None = None) -> Path | None:
    """安装态随包解释器：``<代码根>/../.python-embedded/pythonw.exe``。

    这只是**布局探测**，不依赖任何改道 env；开发机的 ``<仓库>/my_trader`` 上两级
    不存在该目录，故缺省行为与改动前一致。优先 ``pythonw.exe``（GUI 子系统，
    计划任务链不弹控制台窗），缺失才回落 ``python.exe``。
    """
    resources = runtime_root(root).parent
    for name in ("pythonw.exe", "python.exe"):
        candidate = resources / EMBEDDED_PYTHON_DIRNAME / name
        if candidate.is_file():
            return candidate
    return None


def pythonw(root: Path | None = None) -> str:
    """计划任务解释器: 基础解释器原生 pythonw, 不落 uv 跳板。

    .venv/Scripts/pythonw.exe 是 uv trampoline, 会拉起基础 python.exe
    (控制台程序) → 每次任务运行都经默认终端弹可见窗口 (2026-08-19 用户
    反馈根因)。基础 pythonw 是 GUI 子系统, 零控制台请求。经 pyvenv.cfg
    home 探测, 跨 uv 版本自动跟随。

    依赖解析 (8-20 事故二层根因): 基础解释器无 xtquant/pandas 等三方包
    (仅 .venv 有), 而 .venv 的 pythonw 实测为控制台子系统 (会弹窗) 不可用
    —— 故 bat 内 PYTHONPATH 追加 .venv/Lib/site-packages (见 bat_head),
    让 GUI pythonw 也能解析全部依赖 (实测 pandas/numpy/xtquant 导入 OK)。
    """
    root = root or _ROOT
    # 安装态改道（R9-A-1）：客户机无 .venv，解释器是随包嵌入式 python。
    # 显式 env 优先于 pyvenv.cfg 探测；缺省时下方逻辑与改动前完全一致。
    override = os.environ.get(PYTHONW_ENV, "").strip()
    if override:
        # 安装态探测可能带回 ``\\?\`` 长路径前缀；cmd 无法用它启动 exe（2026-11-12
        # 盘后批全线 exit 3 根因），故解释器路径出参前统一剥离。
        return strip_long_path_prefix(override)
    # 安装态自证先于 .venv 探测（2026-11-20 1.0.42 事故）：客户机直接跑注册器时
    # 没有 MT_TASK_PYTHONW，旧逻辑会回落到 <代码根>\.venv\Scripts\pythonw.exe ——
    # 该路径只在开发机存在，写进 bat 就是「任务指向空气」。只要 <代码根>/../.python-embedded
    # 有随包解释器（发行布局的独立判据），就必须用它，绝不把 .venv 写进客户机 bat。
    embedded = embedded_interpreter(root)
    if embedded is not None:
        return strip_long_path_prefix(embedded)
    if os.name != "nt":
        return sys.executable
    cfg = root / ".venv" / "pyvenv.cfg"
    try:
        for line in cfg.read_text(encoding="utf-8").splitlines():
            if line.strip().startswith("home"):
                home = line.split("=", 1)[1].strip().strip('"')
                cand = Path(home) / "pythonw.exe"
                if cand.exists():
                    return str(cand)
    except OSError:
        logging.getLogger(__name__).debug("忽略异常继续", exc_info=True)
        pass
    return str(root / ".venv" / "Scripts" / "pythonw.exe")


def bat_head(root: Path | None = None, *, with_pythonpath: bool = True) -> str:
    """GBK bat 公共头: 清代理 (大小写双套) + PYTHONUTF8 + 可选 PYTHONPATH.

    与 register_intel_scheduled_tasks._BAT_TEMPLATE 同款 (AR-02 收敛为唯一
    权威)。清代理为 8-20 事故前科 (内网代理吞行情请求); PYTHONPATH 为 8-20
    事故二层根因 (基础 pythonw 无三方包, 补 .venv site-packages 后导入 OK)。
    `with_pythonpath=False` 供 powershell 宿主批使用 (midpool 深审 ps1 自管
    env, bat 只清代理 —— 既有契约见 test_intel_phase0)。

    客户态 (``MT_TASK_STATE_ROOT`` 已设 ⇒ ``state_block`` 非空) 额外发
    ``set PYTHONDONTWRITEBYTECODE=1``: 彼时 ``PYTHONPATH`` 指向安装目录, 不钉这条
    计划任务一跑就长 ``__pycache__`` (2026-09-26 R12-D2, 与 R12-D 同族的第三条路径)。
    缺省态一行都不出 ⇒ 开发机 bat 逐字节不变 (钉子正/负双向: 缺省无 / 客户态有)。
    """
    root = runtime_root(root)
    r = strip_long_path_prefix(root).replace("/", "\\")
    head = (
        "@echo off\r\n"
        "chcp 936 >nul\r\n"
        "set HTTP_PROXY=\r\n"
        "set HTTPS_PROXY=\r\n"
        "set http_proxy=\r\n"
        "set https_proxy=\r\n"
        "set NO_PROXY=*\r\n"
        "set no_proxy=*\r\n"
        "set PYTHONUTF8=1\r\n"
    )
    if with_pythonpath:
        # 三方包落点随解释器形态而变（R9-A-1）：
        # - 开发机：基础解释器无三方包，须补 .venv\Lib\site-packages（8-20 事故二层根因）；
        # - 安装态：无 .venv，嵌入式 python 自带 Lib\site-packages（embed_python.ps1 已
        #   改写 ._pth 启用 import site），故补**解释器同级**的 site-packages，
        #   绝不指向不存在的 .venv（那会让 bat 静默跑在缺依赖的解释器上）。
        override = os.environ.get(PYTHONW_ENV, "").strip()
        if override:
            site_packages = (
                Path(strip_long_path_prefix(override)).resolve().parent / "Lib" / "site-packages"
            )
        else:
            site_packages = root / ".venv" / "Lib" / "site-packages"
        sp = strip_long_path_prefix(site_packages).replace("/", "\\")
        head += (
            "rem PYTHONPATH: 仓库代码 + 三方包落点 (基础解释器无三方包, 8-20 事故二层根因)\r\n"
            f"set PYTHONPATH={r};{sp}\r\n"
        )
    # 客户态状态落点改道（R9-A-1）—— MT_TASK_STATE_ROOT 缺省时本段一行都不出，
    # bat 与改动前**逐字节一致**（开发机零行为变化，钉子正/负双向锁死）。
    #
    # 两类默认落点在安装态全废，必须同时治：
    #   ① 锚定代码根的绝对默认（data/intel、logs、backups）→ 撞只读 Program Files；
    #   ② 继承 CWD 的相对默认（"logs"、"data/reconciliation"、"logs/reports"、
    #      "logs/dependency-health"）→ schtasks→wscript→bat 从不 cd，
    #      CWD = C:\Windows\System32，非管理员写不进。
    # ① 由下方 set 逐键改道；② 由 `cd /d` 一次性收口（按构造覆盖**未来新增**的
    #    相对默认，不必逐个枚举 —— 这是选 cd 而不是再补 N 个 env 的理由）。
    state_block = state_env_block(root)
    if state_block:
        # 安装目录零写入（2026-09-26 R12-D2）：本头是客户态唯一 bat 模板源，而客户态
        # PYTHONPATH 指向安装目录（<INSTDIR>\resources\app）⇒ CPython 默认把每个被 import
        # 模块的 .pyc 写到**源文件旁的 __pycache__**，计划任务一跑就在安装目录内长字节码
        # 缓存（R12-D 实测同族落点：resources\app\my_trader_pkg\**\__pycache__，**不在 MSI
        # File 表载荷内** ⇒ 卸载不清、随使用无限增长）。R12-D 已钉死桌面壳与 launcher 两路，
        # 此处补齐计划任务 bat 这第三路。
        #
        # 门控在客户态（与下方状态落点改道**同一把闸**）：缺省时本段一行都不出 ⇒ 开发机
        # bat 与改动前**逐字节一致**（R9 纪律 1，含 #3683/#3684 悬空前科）。开发机 PYTHONPATH
        # 指仓库，字节码本就该落在仓库里（无只读面、无可增长面），装开关只是白丢 pyc 热缓存。
        #
        # ⚠ 下面那行 rem 里**不得**写出该 env 的字面名：静态闸
        # （pack_release_invariants_check.py 第 7 项）按**值形态**在源码里找它，
        # rem 里再写一遍会给闸送假绿（牙齿 T4 打的就是这个）。
        head += (
            "rem 安装目录零写入 (R12-D2): 禁解释器写字节码缓存 (PYTHONPATH 指向安装目录)\r\n"
            "set PYTHONDONTWRITEBYTECODE=1\r\n"
        )
        # 运行根自证（H-4，2026-11-18）：代码根随 bat 显式下发，批入口据此拒绝
        # 「用 A 树的环境执行 B 树代码」的跨树恢复/手工批（2026-11-17 实证：客户态
        # 任务状态被开发主树代码加载）。仅客户态下发；开发态本段一行都不出 ⇒
        # bat 与改动前逐字节一致（R9 纪律 1）。
        head += f'rem 运行根自证 (H-4): 子进程据此拒绝跨树执行\r\nset "{ROOT_ENV}={r}"\r\n'
        sr = str(log_root(root)).replace("/", "\\")
        head += (
            "rem 状态落点改道 (R9-A-1): 安装目录只读(perMachine/Program Files), "
            "且计划任务链从不 cd (CWD=System32)\r\n"
            f'if not exist "{sr}" mkdir "{sr}"\r\n'
            f'cd /d "{sr}"\r\n'
            f'if not exist "{sr}\\logs" mkdir "{sr}\\logs"\r\n'
        )
        # 排序输出：bat 内容必须可复现（同一状态根两次生成逐字节相同），
        # 否则每次注册都改写 bat、mtime 抖动会污染哨兵的新鲜度判据。
        # 24h 审计清偿（2026-09-22，F-D-04）：`set "KEY=value"` 引号形态 —— 状态根
        # 源自 %LOCALAPPDATA%（必含用户名），Windows 用户名允许 & ^ 等字符，裸
        # `set KEY=value&x` 会被 cmd 截断并把残余串当命令执行（任务死在 bat 头部）。
        # 引号内 & ^ 不再有特殊语义（%VAR% 展开仍会发生，但用户名含 % 属极端罕见，
        # 见同族 mkdir/cd 均已带引号）。
        for key in sorted(state_block):
            head += f'set "{key}={state_block[key]}"\r\n'
        # embedding 模型缓存：显式绑定 state 派生落点并清宿主 hub 缓存键（见函数说明）。
        cache_block = knowledge_cache_env_block(state_block)
        if cache_block:
            head += "rem embedding 模型缓存 (2026-11-27): 不继承宿主 HF_HOME / HF_HUB_CACHE\r\n"
            for key in sorted(cache_block):
                head += f'set "{key}={cache_block[key]}"\r\n'
    return head


def _hidden_task_command(task: str, bat: Path, vbs: Path, schedule: list[str]) -> list[str]:
    """隐藏任务的覆盖创建命令；执行与错误策略由调用方保留。"""
    return [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        task,
        "/tr",
        f'"wscript.exe" "{vbs}" "{bat}"',
        *schedule,
    ]


def _is_os_driven_task(task: str) -> bool:
    """清单里 ``dispatch=false`` 的任务只由 OS 触发器驱动（没有派发器）。

    判据唯一权威仍是 ``configs/scheduled_tasks.toml`` 的 ``dispatch`` 字段：不在清单
    或读清单失败一律按「有派发器」处理，保持既有事务语义（不为异常添加新分支）。
    """
    try:
        spec = load_task_manifest()["tasks"].get(task) or {}
    except Exception:  # noqa: BLE001 —— 清单不可读按原语义走，不在此处新增失败面
        return False
    return spec.get("dispatch", True) is False


@contextmanager
def action_only_command(argv: list[str], *, settings: dict[str, str | bool] | None = None):
    """从创建瞬间仅注册动作，清单日历统一由北京时间派发器解释。

    保留注册器传入的动作与任务名；绝不先创建本机日历再清除，防中途失败
    留下两套调度。查询、注销命令原样传递，临时 XML 仅在本次调用期间存在。
    """
    lower = [value.lower() for value in argv]
    if "/tn" in lower:
        task_index = lower.index("/tn") + 1
        logical = argv[task_index]
        physical = windows_registration_task_name(logical)
    else:
        logical = physical = ""
    if "/create" not in lower:
        if logical != physical:
            argv = [*argv[:task_index], physical, *argv[task_index + 1 :]]
        yield argv
        return
    name = logical
    command = argv[lower.index("/tr") + 1]
    if not command.startswith('"wscript.exe" '):
        raise ValueError("计划动作必须使用唯一隐藏宿主 wscript.exe")
    namespace = "http://schemas.microsoft.com/windows/2004/02/mit/task"
    # 注册脚本既支持平铺入口（``register_project_scheduler``），也支持包入口
    # （``scripts.register_project_scheduler``）。同一进程若两种入口都被加载，
    # 各自的 ContextVar 不是同一个对象；只读取固定入口会漏掉另一入口已经建立的
    # 事务，随后把原始 ``/tr`` 交给测试/调用方，造成事务内动作越过 XML 重建边界。
    # 先复用已加载的模块并选择当前真正 active 的 token，避免再导入第三份实例。
    scheduler_modules = [
        module
        for name, module in sys.modules.items()
        if name.rsplit(".", 1)[-1] == "register_project_scheduler"
    ]
    if not scheduler_modules:
        try:
            scheduler_modules.append(importlib.import_module("register_project_scheduler"))
        except ModuleNotFoundError:
            scheduler_modules.append(importlib.import_module("scripts.register_project_scheduler"))

    registration_task_snapshot = None
    for scheduler in scheduler_modules:
        if scheduler._ACTIVE_UPDATE.get() is not None:
            registration_task_snapshot = scheduler.registration_task_snapshot
            break

    # 只有项目调度事务已建立时才需要 XML 重建。注册器被直接调用（例如
    # 单项诊断或测试）时保留原始 /tr 命令，避免把事务专用协议泄漏到独立入口。
    if (
        registration_task_snapshot is None
        and os.environ.get("MT_PROJECT_REGISTRATION_TRANSACTION") != "1"
    ):
        if logical != physical:
            raise RuntimeError("隔离后的物理任务必须由项目登记事务改写")
        yield argv
        return

    original = registration_task_snapshot(name) if callable(registration_task_snapshot) else None
    if _is_os_driven_task(name):
        # dispatch=false（当前唯一：task_sentinel）：该任务没有派发器，OS 触发器就是
        # 唯一驱动。事务的 XML 重建会清空触发器并把 Enabled 置 false ⇒ 注册完即
        # 「禁用 + 零触发器 + 受限令牌」，等于静默零运行（审计 #10883 F4 现场形状）。
        # 故此类任务保持原生 /sc 触发器，并显式要求最高可用令牌。
        native_argv = list(argv)
        if logical != physical:
            native_argv[task_index] = physical
        if "/rl" not in [value.lower() for value in native_argv]:
            native_argv += ["/rl", "HIGHEST"]
        yield native_argv
        return
    if original is not None:
        task = ET.fromstring(  # nosec B314 —— XML 来自同一进程核验过的计划任务快照，不接收外部文件
            original["xml"]
        )
        tag = lambda value: "{" + namespace + "}" + value
        triggers = task.find(tag("Triggers"))
        if triggers is None:
            raise ValueError("原任务定义缺触发器集合，不能猜测重建权限设置")
        triggers.clear()
        settings_node = task.find(tag("Settings"))
        actions = task.find(tag("Actions"))
        if settings_node is None or actions is None:
            raise ValueError("原任务设置/动作不完整")
        working_directory = actions.findtext(tag("Exec") + "/" + tag("WorkingDirectory"))
        for child in list(actions):
            actions.remove(child)
        values = dict(settings or {})
    else:
        task = ET.Element("Task", xmlns=namespace, version="1.2")
        tag = lambda value: value
        ET.SubElement(task, "Triggers")
        principal = ET.SubElement(ET.SubElement(task, "Principals"), "Principal", id="Author")
        ET.SubElement(principal, "LogonType").text = "InteractiveToken"
        settings_node = ET.SubElement(task, "Settings")
        actions = ET.SubElement(task, "Actions", Context="Author")
        working_directory = None
        values = {
            "MultipleInstancesPolicy": "IgnoreNew",
            "DisallowStartIfOnBatteries": False,
            "StopIfGoingOnBatteries": False,
            "AllowStartOnDemand": True,
            **(settings or {}),
        }
    allowed = {
        "MultipleInstancesPolicy",
        "DisallowStartIfOnBatteries",
        "StopIfGoingOnBatteries",
        "AllowStartOnDemand",
        "Hidden",
        "ExecutionTimeLimit",
        "StartWhenAvailable",
        "WakeToRun",
    }
    if not set(values) <= allowed:
        raise ValueError("动作注册配置只能包含 Settings 字段")
    for key, value in values.items():
        node = settings_node.find(tag(key))
        if node is None:
            node = ET.SubElement(settings_node, tag(key))
        node.text = str(value).lower() if isinstance(value, bool) else value
    # Native non-runner actions must stay fenced until the transaction commits.
    enabled = settings_node.find(tag("Enabled"))
    if enabled is None:
        enabled = ET.SubElement(settings_node, tag("Enabled"))
    enabled.text = "false"
    action = ET.SubElement(actions, tag("Exec"))
    ET.SubElement(action, tag("Command")).text = "wscript.exe"
    ET.SubElement(action, tag("Arguments")).text = command[len('"wscript.exe" ') :]
    if working_directory is not None:
        ET.SubElement(action, tag("WorkingDirectory")).text = working_directory
    with tempfile.TemporaryDirectory(prefix="project-task-") as temporary:
        xml = Path(temporary) / "action.xml"
        ET.ElementTree(task).write(xml, encoding="utf-16", xml_declaration=True)
        yield [argv[0], "/create", "/f", "/tn", physical, "/xml", str(xml)]


def register_weekday_task(task: str, bat: Path, vbs: Path, start: str, *, run: Any) -> int:
    """工作日任务旧执行器契约：不追加 timeout，不捕获执行器异常。"""
    cmd = _hidden_task_command(
        task, bat, vbs, ["/sc", "weekly", "/d", "MON,TUE,WED,THU,FRI", "/st", start]
    )
    with action_only_command(cmd) as command:
        rc, msg = run(command)
    if rc != 0:
        print(f"[FAIL] {task}: {msg}")
        return 1
    print(f"[OK] {task} → {start} 工作日 (wscript 隐藏: {bat}); 注册晚于当日触发点则次日生效")
    return 0


def unregister_task_if_present(task: str, *, timeout: float, run: Any) -> int:
    """注销任务，保留双语不存在识别、中文提示与非零归一契约。"""
    try:
        result = run(
            ["schtasks", "/delete", "/f", "/tn", windows_registration_task_name(task)],
            capture_output=True,
            timeout=timeout,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        print(f"[FAIL] 删除 {task}: {exc!r}")
        return 1
    blob = (result.stderr or b"") + (result.stdout or b"")
    not_found = (
        b"ERROR: The system cannot find" in blob
        or b"\xcf\xb5\xcd\xb3\xd5\xd2\xb2\xbb\xb5\xbd" in blob  # GBK「系统找不到」
    )
    if result.returncode != 0 and not not_found:
        print(f"[FAIL] 删除 {task}: {blob.decode('gbk', errors='replace').strip()}")
        return 1
    print(f"[OK] 已删除 {task}")
    return 0


def register_hidden_task(
    task: str,
    bat: Path,
    vbs: Path,
    *,
    schedule: list[str],
    label: str,
    timeout: float,
    run: Any,
) -> int:
    """隐藏任务覆盖创建；保留调用方调度策略、执行器与错误输出契约。"""
    cmd = _hidden_task_command(task, bat, vbs, schedule)
    try:
        with action_only_command(cmd) as command:
            result = run(command, capture_output=True, timeout=timeout)
    except (subprocess.TimeoutExpired, OSError) as exc:
        print(f"[FAIL] {task}: schtasks 失败/超时 {exc!r}")
        return 1
    if result.returncode != 0:
        message = (result.stderr or b"").decode("gbk", errors="replace").strip() or (
            result.stdout or b""
        ).decode("gbk", errors="replace").strip()
        print(f"[FAIL] {task}: {message}")
        return 1
    print(f"[OK] {task} → {label} (wscript 隐藏: {bat.name})")
    return 0


def register_task(
    name: str,
    command: str,
    *,
    sc: str = "DAILY",
    st: str | None = None,
    mo: str | None = None,
    days: str | None = None,
) -> int:
    """schtasks 幂等注册 (先删后建, 覆盖同任务)。返回 schtasks 退出码。"""
    if windows_registration_task_name(name) != name:
        raise RuntimeError("隔离后的物理任务必须由项目登记事务改写")
    unregister_task(name)
    argv = ["schtasks", "/Create", "/TN", name, "/TR", command, "/SC", sc, "/F"]
    if st:
        argv += ["/ST", st]
    if mo:
        argv += ["/MO", mo]
    if days:
        argv += ["/D", days]
    try:
        r = subprocess.run(
            argv, capture_output=True, timeout=_SCHTASKS_TIMEOUT, creationflags=_NO_WINDOW
        )  # nosec B607 —— schtasks 固定 argv、shell=False，argv 由本模块任务名/触发器常量拼装
    except (subprocess.TimeoutExpired, OSError) as exc:
        print(f"[schtasks] 调用失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return r.returncode


def unregister_task(name: str) -> int:
    """schtasks 注销 (不存在也返回 0, 幂等)。"""
    try:
        r = subprocess.run(  # nosec B607 —— schtasks 固定 argv、无 shell，任务名由本模块常量/调用方参数直传
            ["schtasks", "/Delete", "/TN", windows_registration_task_name(name), "/F"],
            capture_output=True,
            timeout=_SCHTASKS_TIMEOUT,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        print(f"[schtasks] 调用失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    return r.returncode


#: 本仓计划任务在 OS 侧的命名族前缀。与
#: ``tests/test_scheduled_tasks_consistency_20260827.py`` 第 3 条**同口径**
#: （`Get-ScheduledTask` + 前缀过滤），改一处须同步另一处（钉子锁一致）。
TASK_NAME_FAMILY_PREFIXES: tuple[str, ...] = ("mynautilustrader", "MyTrader")


def query_registered_task_names(*, timeout: int = 90) -> set[str] | None:
    """查询本机 schtasks 实况中本仓任务族的任务名集合（**只读，不写盘**）。

    T-09（2026-09-24 平台总谱 · 注册完整性自校验）新增：注册通道需要一条
    「**注册完到底在不在**」的判据 —— R9-A-1 事故的失效模式正是「注册静默没跑成
    或只跑成一部分」，而留痕文件照样写着「已注册」（留痕 ≠ 事实）。

    与 ``tests/test_scheduled_tasks_consistency_20260827.py`` 第 3 条同口径，
    区别是本函数**供产品侧调用**：那条是开发机 slow 测试（防幽灵登记），
    本函数服务于**客户机注册后的自校验**。

    **返回 ``None`` 表示「查询不适用 / 不可得」**（非 Windows / PowerShell 不可用 /
    无输出 / 解析失败）。调用方**必须区分「查不了」与「真缺」**，
    **不得**把 ``None`` 当成「全都在」—— 那正是 fail-open 假绿。
    """
    if os.name != "nt":
        return None
    like = " -or ".join(f"$_.TaskName -like '{p}*'" for p in TASK_NAME_FAMILY_PREFIXES)
    ps = (
        f"Get-ScheduledTask | Where-Object {{ {like} }} "
        "| ForEach-Object { $_.TaskName } | ConvertTo-Json -Compress"
    )
    try:
        out = subprocess.run(  # nosec B607 —— powershell 固定 argv；-Command 串由本模块常量拼装，无用户输入、shell=False
            ["powershell", "-NoProfile", "-Command", ps],
            capture_output=True,
            timeout=timeout,
            check=False,
            # 无控制台宿主（打包桌面壳 / pythonw / 分离进程）下不带本标志会弹出可见
            # PowerShell 窗口；非 Windows 无该常量，取 0 即无操作。
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    # 解码走仓库单源 decode_os_output（os_tool_output_codec.md / PR #6704：严格 UTF-8
    # 先试 + win32 回退 mbcs）—— PowerShell 管道输出编码随调用方控制台 CP 漂移，
    # 硬编码任一种都会在另一姿态下丢真实任务名（2026-10-01 G10 审计 P3-2 对齐）。
    raw = decode_os_output(out.stdout).strip()
    if not raw:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, str):
        parsed = [parsed]
    if not isinstance(parsed, list):
        return None
    names = _windows_registration_names()
    if not names:
        return {str(item) for item in parsed}
    from my_trader_pkg.common.project_schedule_rpc import windows_task_name_key

    physical = {windows_task_name_key(name): task for task, name in names.items()}
    retired = {windows_task_name_key(task) for task in names}
    return {
        physical.get(windows_task_name_key(str(item)), str(item))
        for item in parsed
        if windows_task_name_key(str(item)) not in retired
    }


def load_task_manifest() -> dict[str, Any]:
    """读 configs/scheduled_tasks.toml 单源清单 (CI-10 权威源)。"""
    import tomllib

    toml_path = _ROOT / "configs" / "scheduled_tasks.toml"
    with toml_path.open("rb") as f:
        return tomllib.load(f)
