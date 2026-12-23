#!/usr/bin/env python3
"""客户机计划任务注册唯一入口 —— R9-A-1 **第三层**（2026-09-23）。

## 为什么需要「第三层」

R9-A-1 落手时实测出三层阻断，缺一即「装了但静默不干活」：

1. **第一层 · 执行基座不在包里**（#6003）—— 顶层 ``scripts/`` 整目录不入包，
   注册器 / ``run_hidden.vbs`` / 工作脚本在客户机上全缺；
2. **第二层 · 落点全是只读/系统目录**（#6008）—— 安装态代码根是
   ``C:\\Program Files``（``main.wxs:28`` ``InstallScope="perMachine"``），
   锚定代码根的绝对默认撞只读，继承 CWD 的相对默认撞 ``System32``；
3. **第三层 · 注册通道本身未落** —— 前两层做完后，客户机上**仍然没有人去调
   注册器**。原报告原话：「现有 10 个 ``register_*.py`` 全部是**开发者在本机
   手工执行**的注册器，无任何面向客户机的自动入口」。

本模块就是第三层。它做三件事，且**只做**这三件事：

- **算落点**：把 4 个改道 env 从**已有权威**推导出来（``runtime_paths`` 是状态
  落点唯一权威，禁第二份布局）；
- **设 env**：在 **import 任何一个注册器之前**把 4 个 env 写进 ``os.environ``；
- **驱动**：import 那 6 个 standard 注册器并调它们的 ``main()``。

## 时序约束（本模块最容易做错的一点）

``register_*.py`` 里的落点是**模块级**求值：

    _TASKS_DIR = bat_dir(_ROOT)      # import 时就算完，之后改 env 不再生效

所以「先 import 再设 env」在**测试里看不出来**（同一进程 import 一次就缓存了），
到了客户机上却是「68 个 bat 全部写进只读 Program Files ⇒ 任务静默失败」。
本模块把这条时序变成**机器不变量**：``run_registrars()`` 在 import 前先核对
4 个 env 是否已在位，不在位直接 ``RuntimeError``（拒绝出半成品注册）。

## 不许做的两件事（R9 §3「违禁做法」）

- 不许把注册器写成开发者手工脚本冒充客户交付 ⇒ 本模块是**真实入口**：自带
  ``--if-needed`` 幂等语义与 4 个退出码契约（见下），可被安装器 / 启动器直接拉起，
  不是「只供人手敲的一次性脚本」；
- 不许另抄一份 bat 模板 ⇒ 本模块**只驱动** 6 个注册器（它们才是模板唯一权威，
  见 ``stage_windows_release_tree.TASK_RUNTIME_SCRIPTS``），一行 bat 都不生成。

## 退出码契约（调用方据此区分「跳过」与「失败」）

``0`` 成功（已注册 / 留痕新鲜跳过）· ``1`` 至少一个注册器失败 ·
**或（T-09）注册完整性自校验缺号 / 本机查询不可得** ·
``2`` 用法或落点不可用 · ``3`` **本机非发行安装态，拒绝执行**（预期内的跳过，
调用方**不得**当故障告警）。

## T-09：注册完整性自校验（2026-09-24 平台总谱）

注册收尾**先核对、后留痕**：``verify_standard_registered()`` 比对
``configs/scheduled_tasks.toml`` 的 ``edition=standard`` 清单（``68`` 条）与本机
schtasks 实况 —— **缺号、或本机查询不可得 ⇒ 不写留痕 + ``rc=1`` + 点名缺号**。
防的是 R9-A-1：「67 条 standard 任务在客户机上从不被创建，而**留痕照样写着已注册**」
（留痕 ≠ 事实）。只读入口 = ``--verify-registered``。

## 幂等签名的升级语义与失败冷却（2026-10-01 G11 审计清偿）

签名 = 落点五要素 **+ 产品版本 + standard 任务集指纹 + 注册器源指纹**（schema 2）⇒
MSI 原地升级（INSTDIR 不变、落点全同）后**版本必变**，``--if-needed`` 不再误判
「已注册」—— 新增任务与 bat 模板修复随升级落地。T-09 持续失败（缺号 / 查询不可得）
时，``--if-needed`` 受 :data:`REGISTRATION_RETRY_COOLDOWN_SEC` 冷却窗约束，防
「每次启动全量重注册 68 任务」的 schtasks 抖动；人工排障去掉 ``--if-needed`` 即绕过。
``--unregister`` 部分失败时**保留留痕**，防下次启动把刚注销的任务整批复活。

## 待裁决：由谁在客户机上拉起本入口

本模块落地的是「注册通道本体」；**触发点**（安装器自定义动作 / launcher 首启 /
首次运行文档指引）属集成决策，未在本 PR 内自选 —— 三者的代价与真金风险不同，
须显式裁决，见 PR 说明。故本模块目前以**显式调用**为准（``--verify`` 供现场取证、
``--dry-run`` 供出包前自检），不做任何隐式自动触发。

## 安全闸（为什么默认拒绝在源码树上跑）

本模块一旦在**开发者主树**上跑成，会把该机**真实在跑的生产计划任务**改指到
``%LOCALAPPDATA%\\hx-terminal`` —— 交易批次当场失联。故默认要求
**安装态布局取证**（``resources/app`` + ``resources/.python-embedded``），
不满足即 exit 3 拒绝；且没有 ``--force`` 之类的旁路（``--dry-run`` / ``--verify``
不写盘、不走此闸）。
"""

from __future__ import annotations

import sys

# ── 安装目录零写入（R12-D 同族，2026-10-01 G10 审计清偿）──────────────────────
# 客户指南的「手工重注册 / 注销 / 体检」排障命令就是
# `<随包python> scripts\register_customer_tasks.py --if-needed` —— 这条链
# **不经桌面壳 env、不经计划任务 bat 头**，R12-D/R12-D2 的两端守卫都盖不到它；
# 而本脚本驱动的 6 个注册器与 ``my_trader_pkg`` 全部来自安装目录 ⇒ 首跑必在
# <INSTDIR>\resources\app 下长 ``__pycache__``（不在 MSI 载荷、卸载不清）。
# 置位必须先于**一切** import（嵌入解释器的 stdlib 也在安装目录内）；开发机语义中性。
sys.dont_write_bytecode = True

import argparse
import base64
import contextlib
import hashlib
import importlib
import io
import json
import os
import shutil
import subprocess
import time
import tomllib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

# 客户机可能仍以 GBK 代码页启动 Python；注册失败时必须能完整打印中文诊断，
# 否则非安装态/权限故障会先在 stderr 编码处二次崩溃，调用方只能看到错误码 1。
if sys.platform == "win32":
    for _stream in (sys.stdout, sys.stderr):
        _reconfigure = getattr(_stream, "reconfigure", None)
        if _reconfigure is not None:
            _reconfigure(encoding="utf-8", errors="replace")

#: 驱动面 —— 只含「产出 standard 版 bat 且已随包」的注册器。
#: 判据来自 ``configs/scheduled_tasks.toml`` 的 ``edition`` 字段（唯一权威，不在
#: 代码里另立分类）；dev-only 的 judge_weekly / momentum_confirm / quote_latency /
#: mc_evidence 四个注册器**不入客户包**，故此处也不得出现，否则客户机上
#: import 直接失败。顺序 = 注册顺序（intel 是最大一族，先跑便于早暴露问题）。
STANDARD_REGISTRARS: tuple[str, ...] = (
    "register_intel_scheduled_tasks",
    "register_ebb_tasks",
    "register_eod_reconcile_task",
    "register_fullmarket_auction_task",
    "register_consistency_batch_task",
)

#: 4 个落点改道 env（权威定义在 ``scripts/register_common.py`` 顶部常量；
#: 这里按**字面值**复述是为了让本模块的时序闸不依赖「先 import register_common」，
#: 钉子 ``test_register_common_task_redirect_keys_aligned`` 锁两处一致）。
TASK_REDIRECT_ENV: tuple[str, ...] = (
    "MT_TASK_RUNTIME_ROOT",
    "MT_TASK_BAT_DIR",
    "MT_TASK_PYTHONW",
    "MT_TASK_STATE_ROOT",
)

#: 安装态布局的两个取证点（相对 ``resources/``）。
INSTALL_APP_DIRNAME = "app"
EMBEDDED_PYTHON_DIRNAME = ".python-embedded"

#: 注册留痕文件名（落状态根，**不含**时间戳 ⇒ 幂等、可逐字节对拍）。
MARKER_NAME = "plan_tasks_registration.json"
#: schema 2（2026-10-01 G11 审计）：签名并入 版本/任务集/注册器源指纹 ——
#: schema 1 只含落点五要素，MSI 原地升级（同 INSTDIR）后签名逐字节不变 ⇒
#: launcher 的 ``--if-needed`` 永远走跳过路径，**新增任务与 bat 模板修复永不达
#: 客户机**。升 schema 后旧留痕必然失配 ⇒ 升级后首个启动重注册一次（预期行为）。
MARKER_SCHEMA = 3

#: 失败尝试留痕文件名（**不是**注册凭据，只记「上次全量失败的时刻与原因」，
#: 供 ``--if-needed`` 冷却窗判定，防「持续性核验失败 ⇒ 每次启动全量重注册
#: 68 任务」的 schtasks 抖动）。
ATTEMPT_NAME = "plan_tasks_registration_attempt.json"

#: ``--if-needed`` 对「上次全量失败」的冷却窗（秒）。取 6h：launcher 通常每日
#: 一启，瞬态失败（安全软件瞬时拦截等）当日可自愈重试；持续性阻断（组策略）
#: 至多 4 次/日全量尝试。人工排障不受此窗约束（不带 ``--if-needed`` 即绕过）。
REGISTRATION_RETRY_COOLDOWN_SEC = 6 * 3600
# `--if-needed` 保留启动快路径，但不能无限期相信旧 marker。超过该窗口后，
# launcher 先做一次 OS 事实核验，避免任务被外部删除后长期假健康。
REGISTRATION_OS_VERIFY_INTERVAL_SEC = 6 * 3600

#: 退出码契约（launcher 依赖它区分「跳过」与「失败」）。
EXIT_OK = 0
EXIT_REGISTRAR_FAILED = 1
EXIT_USAGE = 2
EXIT_NOT_CUSTOMER_INSTALL = 3

TASK_NAME_PREFIX = "mynautilustrader"

#: 常驻守护任务（注册器自己拥有、每 5 分钟循环触发、几乎永远处于 Running）。
#:
#: 2026-12-02 现场：换安装落点后 76/84 条任务仍指旧 `Program Files`，注册器却在
#: 「等待业务任务自然退出：mynautilustrader_task_sentinel」处 rc=5 无限放弃 ——
#: 常驻守护被当成「在途业务批次」，而它永远不会自然退出，于是升级后永远无法重指向。
#: 口径修正：常驻守护**不算业务批次**，由注册器自行停/启（见 _stop_resident_tasks /
#: _start_resident_tasks），业务叶子（一次性批次）仍严格等其自然退出。
RESIDENT_TASK_NAMES = frozenset({f"{TASK_NAME_PREFIX}_task_sentinel"})

# 枚举根目录全部 mynautilustrader* 的在途实例。前缀有意**不带下划线**：隔离恢复
# 产生的物理任务是 ``mynautilustrader-f03-<sha>``，它们同样是业务叶子，漏掉就会在
# 围栏阶段被 ``GetPhysicalName`` 查到仍在途。用 COM 的数值 State（2=Queued /
# 4=Running）而不是 schtasks 的本地化状态文本 —— 中文 Windows 输出「正在运行」，
# 按字符串匹配会在客户机漏判。GetInstances 覆盖「State 已不新但实例未退」的窗口，
# 与 ``_FENCE_LEAVES`` 的判活口径一致。
_RUNNING_TASKS_PS = r"""
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$p = [Console]::In.ReadToEnd() | ConvertFrom-Json
$service = New-Object -ComObject Schedule.Service
$service.Connect()
$folder = $service.GetFolder('\')
$running = @()
$dispatcherEnabled = $null
foreach ($task in $folder.GetTasks([int]$p.includeHidden)) {
  if (-not $task.Name.StartsWith($p.prefix, [StringComparison]::OrdinalIgnoreCase)) { continue }
  if ($task.Name -eq $p.dispatcher) { $dispatcherEnabled = [bool]$task.Enabled }
  $instances = @($task.GetInstances(0))
  if ($instances.Count -gt 0 -or $task.State -in @(2,4)) { $running += $task.Name }
}
@{ running = @($running); dispatcher_enabled = $dispatcherEnabled } | ConvertTo-Json -Compress
"""


# 只读结构化收据的版本与状态。该模式只记录源码/安装布局和 marker 静态事实；
# 客户机 OS 任务、heartbeat 与最近执行结果没有静态证据时必须保持 UNKNOWN。
STATIC_RECEIPT_SCHEMA = "customer-task-registration-static.v1"
STATIC_RECEIPT_KIND = "customer_task_registration_static"


# ── T-09（2026-09-24 平台总谱 · 安装器注册完整性自校验）───────────────────────
#
# 事故背景：R9-A-1 —— 67 条 standard 任务在**客户机上从不被创建**，而仓库侧四处
# 登记（TOML / 哨兵表 / 注册器 / 文档）全都齐备。失效模式是「**留痕 ≠ 事实**」：
# 留痕文件写着「已注册」，OS 侧却一条都没有。
#
# 修复：把「注册完到底在不在」变成**注册收尾的机器不变量** —— 只有**核过 OS 实况**
# 才写留痕；核不过（或核不了）一律**不写留痕**并**非零退出 + 点名缺号**。
#
# ⚠ 判据面选择（与既有钉子互补，不重复）：
# · `tests/test_scheduled_tasks_consistency_20260827.py` 第 3 条 = **开发机** slow 测试，
#   防「幽灵登记」（仓库侧改了 TOML 但 OS 没有）；
# · 本处 = **客户机注册时**自校验，防「注册静默没跑成」（R9-A-1 本体）。
# edition=standard 条数契约（数字权威在 TOML，此值由钉子锁）：2026-11-20 随
# lhb_refresh（龙虎榜后置补采，standard）由 68 同步为 69（TOML 真值：standard 69
# + dev 26 = 全量 95）；盘前简报 standard 加入后为 70 / 全量 96；MS-06b 当日/次日
# 龙虎榜晚到重评两任务均为 standard ⇒ 72 / 全量 98；2026-11-30 #11101 概念成分
# 派生题材成员名册（bc_research + bc_research_retry，均 standard）⇒ 74 / 全量 100；
# 2026-12-03 冰川池审计 A-08 研究晚槽 bc_research_late（standard）⇒ 75 / 全量 101；
# 同日 B-02 涨停池独立补采 zt_pool_refresh（standard）⇒ 76 / 全量 102；
# 2026-12-04 B-02 步骤 3 人气榜独立快批 hot_rank_refresh（standard）⇒ 77 / 全量 103；
# 2026-12-09 #11850 题材雷达 theme_radar（standard）⇒ 78 / 全量 104（台账漏登，本 PR 补）；
# 2026-12-09 盘前股票池刷新 preopen_pool_refresh（standard）⇒ 79 / 全量 105。
# 2026-12-10 ST 开盘 gap 建议 intel_st_gap_advice（#11895，standard）⇒ 80 / 全量 106。
# 2026-12-17 退潮早盘分时点初级池 ebb_early_scan（standard）⇒ 81 / 全量 107。
# 2026-12-20 打板泳道初筛 intel_lu_scan（standard）⇒ 82 / 全量 108。
EXPECTED_STANDARD_TASK_COUNT = 82


def _ensure_scripts_on_path() -> None:
    """把 ``scripts/`` 放进 ``sys.path``（惰性 import ``register_common`` 前置）。"""
    here = str(Path(__file__).resolve().parent)
    if here not in sys.path:
        sys.path.insert(0, here)


def expected_standard_task_names() -> list[str]:
    """standard 版任务名清单 —— 走 ``register_common.load_task_manifest()`` 单源。

    权威源是 ``configs/scheduled_tasks.toml`` 的 ``edition`` 字段（CI-10），
    本模块**不另立分类**（与 ``STANDARD_REGISTRARS`` 同一判据面）。
    """
    _ensure_scripts_on_path()
    from register_common import load_task_manifest

    tasks = load_task_manifest().get("tasks", {})
    return sorted(
        name
        for name, spec in tasks.items()
        if isinstance(spec, dict) and spec.get("edition") == "standard"
    )


@dataclass(frozen=True)
class RegistrationCheck:
    """注册完整性核验结果：**真缺号**与**校验自身失败**分开上报。

    2026-11-21 现场：``verify()`` 只返回布尔，任何异常/不匹配都被折成 False，
    调用方再把 False 记成「mynautilustrader_project_scheduler 未注册」——
    任务实际 Running 却报「缺 1/69」。该结构把失败原因码与真缺号分开。
    """

    missing: list[str]
    expected: int
    failure_code: str | None = None
    failure_detail: str = ""

    @property
    def ok(self) -> bool:
        return not self.missing and self.failure_code is None

    @property
    def operational_only(self) -> bool:
        """注册形态完整、只差运维启停物理任务（SCH-01）：判红上报，但重注册修不好。"""
        if self.missing or self.failure_code is None:
            return False
        _ensure_scripts_on_path()
        from register_project_scheduler import OPERATIONAL_VERIFY_CODES

        return self.failure_code in OPERATIONAL_VERIFY_CODES

    def describe_failure(self) -> str:
        """一行可打印的失败诊断（含具体异常/任务名）。"""
        if self.failure_code is None:
            return ""
        if self.failure_detail:
            return f"{self.failure_code}: {self.failure_detail}"
        return self.failure_code


def check_standard_registered() -> RegistrationCheck:
    """核对 standard 任务是否**真的**注册在 schtasks 里，并区分两类失败。

    · ``missing`` 非空 ⇒ 真缺号（或任务查询不可得，fail-closed）；
    · ``failure_code`` 非空 ⇒ 任务都在，但**校验逻辑自身失败**（收据/清单读不出、
      动作形态不符等），调用方必须单独上报，**不得**记成缺任务。

    查询**不可得**时仍按 fail-closed 处理：返回全部期望名 + 失败码，绝不把
    ``None``（查不了）当「全都在」。
    """
    _ensure_scripts_on_path()
    from register_common import query_registered_task_names

    expected = expected_standard_task_names()
    live = query_registered_task_names()
    if live is None:
        return RegistrationCheck(
            list(expected),
            len(expected),
            "VERIFY_TASK_QUERY_FAILED",
            "本机任务查询不可得（非 Windows / PowerShell 不可用 / 输出不可解析）",
        )
    missing = [name for name in expected if name not in live]
    if missing:
        return RegistrationCheck(missing, len(expected))
    from register_project_scheduler import (
        DISPATCHER_TASK_MISSING,
        TASK_NAME,
        VERIFY_TASK_QUERY_FAILED,
        dispatcher_task_exists,
        verify_detailed,
    )

    outcome = verify_detailed()
    if outcome.ok:
        return RegistrationCheck([], len(expected))
    try:
        exists = dispatcher_task_exists()
    except RuntimeError as exc:
        return RegistrationCheck([], len(expected), VERIFY_TASK_QUERY_FAILED, str(exc))
    if not exists:
        return RegistrationCheck(
            [TASK_NAME],
            len(expected),
            DISPATCHER_TASK_MISSING,
            outcome.detail,
        )
    # 任务确实存在（schtasks 权威）：verify 的任何失败都只能算「校验失败」，
    # 绝不能记进 missing —— 那正是本次假阴性的直接成因。
    return RegistrationCheck([], len(expected), outcome.code, outcome.detail)


def verify_standard_registered() -> tuple[list[str], int]:
    """兼容入口：返回 ``(missing, expected_count)``；失败原因走 ``check_standard_registered``。

    保留旧返回形态给既有调用方/测试；新增诊断请用 ``RegistrationCheck``。
    """
    check = check_standard_registered()
    return check.missing, check.expected


@dataclass(frozen=True)
class CustomerEnv:
    """客户态落点与解释器的**解析结果**（纯计算产物，不落盘、不改 env）。"""

    app_root: Path
    resources_dir: Path
    state_root: Path
    bat_dir: Path
    pythonw: Path | None
    notes: tuple[str, ...] = field(default=())

    def as_task_env(self) -> dict[str, str]:
        """折算成 4 个改道 env。

        ``pythonw`` 缺失时**不出**该键 —— 让 ``register_common.pythonw()`` 回落它
        自己的探测（并对现场留下可见的 note），好过把一个不存在的路径塞进去让
        68 个 bat 全部指向空气。
        """
        env = {
            "MT_TASK_RUNTIME_ROOT": str(self.app_root),
            "MT_TASK_BAT_DIR": str(self.bat_dir),
            "MT_TASK_STATE_ROOT": str(self.state_root),
        }
        if self.pythonw is not None:
            env["MT_TASK_PYTHONW"] = str(self.pythonw)
        return env


def default_app_root() -> Path:
    """本脚本所在的**代码根**。

    安装态 = ``<安装目录>/resources/app``（``scripts/`` 的上两级）；开发机 =
    ``<仓库>/my_trader``。两者同形，故这一个表达式两边都对。
    """
    return Path(__file__).resolve().parent.parent


def embedded_interpreter(resources_dir: Path) -> tuple[Path | None, str]:
    """随包嵌入式解释器：优先 ``pythonw.exe``（GUI 子系统，无控制台窗口）。

    为什么非要 ``pythonw``：计划任务链是 schtasks → wscript → bat 全程隐藏窗口，
    解释器退回 ``python.exe``（控制台子系统）会**每次任务运行弹一个黑窗**，
    客户观感等同故障（8-19 事故同款根因，见 ``register_common.pythonw`` docstring）。

    返回 ``(路径 or None, 说明)``；两者都不存在时返回 ``None`` —— 调用方据此
    拒绝（fail-closed），而不是把任务注册到不存在的解释器上。
    """
    for name in ("pythonw.exe", "python.exe"):
        cand = resources_dir / EMBEDDED_PYTHON_DIRNAME / name
        if cand.is_file():
            note = (
                ""
                if name == "pythonw.exe"
                else "缺 pythonw.exe，回落 python.exe（任务会弹控制台窗口）"
            )
            return cand, note
    return None, f"未找到随包解释器 {resources_dir / EMBEDDED_PYTHON_DIRNAME}"


def terminal_state_root() -> Path:
    """状态根 —— 委托 ``runtime_paths`` 唯一权威（禁第二份布局）。

    惰性 import：本模块早期阶段 ``my_trader_pkg`` 未必在 ``sys.path`` 上。
    """
    root = str(default_app_root())
    if root not in sys.path:
        sys.path.insert(0, root)
    from my_trader_pkg.common.runtime_paths import terminal_state_root as _authority

    return _authority()


def ensure_state_root_acl(state_root: Path) -> bool:
    """状态根授权 —— 委托 ``runtime_paths.ensure_state_root_acl``（ACL 逻辑唯一家）。

    为什么注册器也要调：注册留痕/调度收据是本脚本在提权上下文里写出的，
    只靠继承拿 DACL；状态根若是提权硬化过的（现场实测只有 SYSTEM /
    Administrators / OWNER RIGHTS），留痕就变成管理员-only。这里在**写任何
    留痕之前**补一次继承授权，非提权的 ``--verify`` 与哨兵才读得到。

    失败只返回 ``False``（由调用方决定是否告警），绝不抛：授权失败不得把
    注册流程本身打断，也不引入提权依赖。
    """
    root = str(default_app_root())
    if root not in sys.path:
        sys.path.insert(0, root)
    try:
        from my_trader_pkg.common.runtime_paths import ensure_state_root_acl as _authority
    except ImportError:
        return False
    return _authority(state_root)


def describe_marker_for_verify(state_root: Path) -> str:
    """``--verify`` 展示留痕内容；留痕不可读时给诊断文案而不是抛 ``PermissionError``。

    现场后果 2：留痕被提权进程写成管理员-only 后，非提权 ``--verify`` 在打印
    内容时直接 ``PermissionError``（不是「未注册」，而是崩），构建第 3 步被拒。
    """
    path = marker_path(state_root)
    try:
        return path.read_text(encoding="utf-8")[:800]
    except OSError as exc:
        return (
            f"<不可读: {type(exc).__name__}: {exc}>"
            "（状态根 ACL 可能只含管理员；启动器或本注册器下一次运行会补继承授权）"
        )


def resolve_customer_env(
    *,
    app_root: Path | None = None,
    state_root: Path | None = None,
) -> CustomerEnv:
    """解析客户态落点（纯函数：只读文件系统探测，不写盘、不改 env）。

    ``app_root`` / ``state_root`` 显式入参供测试注入；生产调用不带参。
    """
    app = (app_root or default_app_root()).resolve()
    if str(app) not in sys.path:
        # ``--state-root`` 分支下面要 import ``my_trader_pkg.common.runtime_paths``；
        # 直接以 ``python scripts/register_customer_tasks.py`` 启动时 sys.path[0] 是
        # ``scripts/``，安装根并不在路径上（嵌入解释器的 ._pth 才会带）。缺这一段时
        # 客户现场那条排障命令会 ModuleNotFoundError，而不是给出注册结论。
        sys.path.insert(0, str(app))
    resources = app.parent
    if state_root is None:
        state = terminal_state_root().resolve()
    else:
        from my_trader_pkg.common.runtime_paths import terminal_state_root as resolve_state_root

        state = resolve_state_root(state_root).resolve()
    py, note = embedded_interpreter(resources)
    notes = (note,) if note else ()
    return CustomerEnv(
        app_root=app,
        resources_dir=resources,
        state_root=state,
        # bat 落点镜像既有相对形态（``<代码根>/scripts/intel_tasks``），只是把根
        # 从**只读代码根**换成**可写状态根** —— 保持与开发机同一套相对结构，
        # 便于两侧对拍与排障时一眼认出。
        bat_dir=state / "scripts" / "intel_tasks",
        pythonw=py,
        notes=notes,
    )


def install_layout_problems(env: CustomerEnv) -> list[str]:
    """安装态取证（fail-closed 的证据面）。空列表 = 通过。

    两条**独立**判据，任一不满足即拒绝：

    1. **布局判据**：代码根目录名必须是 ``app``，且 ``<resources>/.python-embedded``
       真实存在（``build_installer.ps1`` 的出包布局，``tauri.conf.json`` 的
       ``resources/.python-embedded/**/*`` glob 是它的随包面）；
    2. **源码树判据**：代码根的**上两级**（仓库根 / 安装目录）不得有 ``.git``
       —— 一条把「开发者主树」与「客户安装目录」分开的独立信号。

    为什么必须 fail-closed 而不是给个 ``--force``：本模块在开发主树上跑成，会把
    该机真实在跑的生产计划任务改指到用户目录，交易批次当场失联。留旁路等于把
    这个后果交给「手滑」。
    """
    problems: list[str] = []
    if env.app_root.name != INSTALL_APP_DIRNAME:
        problems.append(
            f"代码根目录名不是 {INSTALL_APP_DIRNAME!r}（实为 {env.app_root.name!r}）—— 非安装态布局"
        )
    embedded = env.resources_dir / EMBEDDED_PYTHON_DIRNAME
    if not embedded.is_dir():
        problems.append(f"缺随包解释器目录 {embedded} —— 非安装态布局")
    if (env.resources_dir / ".git").exists() or (env.resources_dir.parent / ".git").exists():
        problems.append(
            f"{env.resources_dir} 或其上级存在 .git —— 这是源码 checkout，拒绝改写本机计划任务落点"
        )
    if env.pythonw is None:
        problems.append("随包解释器不可用 ⇒ 注册出来的 bat 会指向不存在的解释器")
    notes = "；".join(env.notes)
    if notes:
        problems.append(notes)
    return problems


def marker_path(state_root: Path) -> Path:
    return state_root / MARKER_NAME


def _powershell_json(code: str, payload: Mapping[str, object], *, timeout: float = 30.0) -> dict:
    """执行固定 PowerShell 脚本并读回单个 JSON；参数只经 stdin，不拼进源码。"""
    completed = subprocess.run(  # nosec B603 B607 —— 脚本与 argv 由本模块固定生成，shell=False
        [
            "powershell",
            "-NoProfile",
            "-NonInteractive",
            "-EncodedCommand",
            base64.b64encode(code.encode("utf-16-le")).decode("ascii"),
        ],
        input=json.dumps(dict(payload), ensure_ascii=True).encode("ascii"),
        capture_output=True,
        timeout=timeout,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    if completed.returncode:
        detail = completed.stderr.decode("utf-8-sig", errors="replace").strip()
        raise RuntimeError(f"PowerShell 调用失败（rc={completed.returncode}）: {detail}")
    return json.loads(completed.stdout.decode("utf-8-sig"))


def query_running_registration_tasks(prefix: str = TASK_NAME_PREFIX) -> list[str]:
    """只读枚举根目录下的活动业务任务，含隔离恢复名与隐藏任务。"""
    if os.name != "nt":
        return []
    # 嵌入版解释器的 ._pth 不把 scripts/ 放进 sys.path；--upgrade-preflight
    # 由安装前置直接拉起时，缺这一步会在客户机报 ModuleNotFoundError（code 6）。
    _ensure_scripts_on_path()
    from project_scheduler import TASK_NAME

    snapshot = _powershell_json(
        _RUNNING_TASKS_PS, {"prefix": prefix, "dispatcher": TASK_NAME, "includeHidden": 1}
    )
    return _running_business_task_names(snapshot, TASK_NAME)


def _running_task_names(payload: Mapping[str, object]) -> list[str]:
    if not isinstance(payload, Mapping):
        raise RuntimeError("运行态查询返回格式非法")
    names = payload.get("running")
    if not isinstance(names, list) or any(not isinstance(name, str) or not name for name in names):
        raise RuntimeError("运行态查询返回格式非法")
    return sorted(names)


def _running_business_task_names(snapshot: Mapping[str, object], dispatcher: str) -> list[str]:
    """在途**业务叶子**任务名（排除派发器与常驻守护）。

    常驻守护（``RESIDENT_TASK_NAMES``）每 5 分钟循环、几乎恒为 Running，把它当业务批次
    会让注册围栏永久 busy（2026-12-02 升级换落点后 76/84 条任务指旧路径的根因）。
    它们由注册器自己停/启，不算「在途业务」。
    """
    resident = {name.casefold() for name in RESIDENT_TASK_NAMES}
    return [
        name
        for name in _running_task_names(snapshot)
        if name.casefold() != dispatcher.casefold() and name.casefold() not in resident
    ]


def _resident_task_state(name: str) -> str | None:
    """查常驻任务的 schtasks 状态文本（查不到返回 None）。"""
    try:
        result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，无外部输入
            ["schtasks", "/query", "/tn", name, "/fo", "list"],
            capture_output=True,
            timeout=30,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode:
        return None
    text = result.stdout.decode("utf-8", errors="replace")
    for line in text.splitlines():
        if "Status" in line or "状态" in line:
            return line.split(":", 1)[-1].strip()
    return ""


def stop_resident_tasks() -> list[str]:
    """停掉常驻守护（注册器自有），返回成功停下的名单；失败不抛出（记告警）。"""
    stopped: list[str] = []
    for name in sorted(RESIDENT_TASK_NAMES):
        try:
            result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，无外部输入
                ["schtasks", "/end", "/tn", name],
                capture_output=True,
                timeout=30,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except (OSError, subprocess.SubprocessError):
            print(f"[任务注册] 常驻任务 {name} 停止失败（继续注册）", file=sys.stderr)
            continue
        if result.returncode == 0:
            stopped.append(name)
    return stopped


def start_resident_tasks(names: Sequence[str]) -> list[str]:
    """把先前停下的常驻守护启回（尽力而为），返回启动成功的名单；失败只告警。"""
    started: list[str] = []
    for name in names:
        try:
            result = subprocess.run(  # nosec B603 B607 —— schtasks 固定系统命令，无外部输入
                ["schtasks", "/run", "/tn", name],
                capture_output=True,
                timeout=30,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except (OSError, subprocess.SubprocessError):
            print(f"[任务注册] 常驻任务 {name} 启回失败，请手动启动", file=sys.stderr)
            continue
        if result.returncode:
            print(
                f"[任务注册] 常驻任务 {name} 启回失败（rc={result.returncode}），请手动启动",
                file=sys.stderr,
            )
            continue
        started.append(name)
    return started


def _resume_resident_tasks(names: Sequence[str]) -> None:
    """启回本次注册停下的常驻守护并留痕（作为 ``window_scope`` 退出回调执行）。

    启回晚于注册锁释放，毫秒级空隙由哨兵的 OS 触发器兜底；只对启动成功者留痕。
    """
    started = start_resident_tasks(names)
    if started:
        print("[任务注册] 已启回常驻守护：" + "、".join(started))


def missing_task_bat_details(missing: list[str], directory: Path) -> list[tuple[str, Path]]:
    """把「缺哪条任务」展开成「期望哪个 bat」—— 现场定位用（缺 bat 才是 1.0.42 根因）。"""
    from register_common import expected_bat_path

    return [(name, expected_bat_path(name, directory)) for name in missing]


def describe_missing_task_bat(task: str, bat: Path) -> str:
    """缺失任务的一行诊断：任务名 → 期望 bat 路径 + 该 bat 在不在。"""
    return (
        f"{task} → 期望 bat: {bat}（{'bat 缺失' if not bat.is_file() else 'bat 在但任务未注册'}）"
    )


def resolve_customer_product_version() -> str:
    """产品版本（唯一权威 ``my_trader_pkg.common.product_version``，随包 pyproject.toml）。

    解析失败回落 ``0.0.0+unknown``（权威实现自带留痕，不抛异常）——回落值同样
    进签名：版本面坏了 ⇒ 签名变 ⇒ 重注册，方向保守可接受。
    """
    root = str(default_app_root())
    if root not in sys.path:
        sys.path.insert(0, root)
    from my_trader_pkg.common.product_version import resolve_product_version

    return resolve_product_version()


def _stable_sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _registrar_sources_fingerprint() -> str:
    """6 个注册器**源码内容**指纹 —— bat 模板的唯一权威就在注册器源里。

    有了它，注册器模板修复（如补 env 头、改编码）落地新版后签名即变 ⇒
    既有客户机的旧 bat 会被重刷。任一源文件缺失（裁剪形态）返回定长哨兵，
    保持确定性。
    """
    scripts = Path(__file__).resolve().parent
    digest = hashlib.sha256()
    for name in (
        *STANDARD_REGISTRARS,
        "register_common",
        "register_project_scheduler",
        "project_scheduler",
        "project_task_runner",
    ):
        path = scripts / f"{name}.py"
        try:
            digest.update(path.read_bytes())
        except OSError:
            digest.update(f"<missing:{name}>".encode())
    for relative in (
        "my_trader_pkg/common/project_schedule.py",
        "my_trader_pkg/intel/project_dispatch_evidence.py",
        # 三池执行证明自上文件按职责拆出（BC-12，2026-11-24）：保持原指纹覆盖面。
        "my_trader_pkg/intel/project_pool_scan_proof.py",
    ):
        path = scripts.parent / relative
        try:
            digest.update(path.read_bytes())
        except OSError:
            digest.update(f"<missing:{relative}>".encode())
    return digest.hexdigest()


def registration_signature(env: CustomerEnv) -> dict[str, object]:
    """幂等签名：**落点 + 解释器 + 驱动面 + 版本/任务集/模板指纹**变了才需要重注册。

    刻意不含时间戳 / 主机名 / 随机量 —— 同一输入必须逐字节同签名，否则
    「每次启动都重注册 68 个任务」，首启观感与 schtasks 抖动都不可接受。

    schema 2 追加的三个要素（2026-10-01 G11 审计 P1 清偿）：
    ``product_version`` —— MSI 原地升级（INSTDIR 不变）后落点五要素全部不变，
    唯有版本必变，它是升级路径上最可靠的「该重注册了」信号；
    ``tasks_sha256`` —— ``edition=standard`` 任务名集合指纹，新增/裁撤任务 ⇒ 变；
    ``registrars_sha256`` —— 注册器源内容指纹，bat 模板修复 ⇒ 变。
    """
    return {
        "schema": MARKER_SCHEMA,
        "app_root": str(env.app_root),
        "bat_dir": str(env.bat_dir),
        "state_root": str(env.state_root),
        "pythonw": "" if env.pythonw is None else str(env.pythonw),
        "registrars": list(STANDARD_REGISTRARS),
        "product_version": resolve_customer_product_version(),
        "tasks_sha256": _stable_sha256("\n".join(expected_standard_task_names())),
        "registrars_sha256": _registrar_sources_fingerprint(),
    }


def _receipt_source_revision(root: Path) -> str | None:
    """读取代码身份；Git 不可用时保留 ``None``，不猜测版本。"""

    git = shutil.which("git")
    if git is None:
        return None
    try:
        value = subprocess.check_output(
            [git, "-C", str(root), "rev-parse", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=5,
        ).strip()
    except (OSError, subprocess.SubprocessError):
        return None
    if len(value) != 40 or any(char not in "0123456789abcdef" for char in value.lower()):
        return None
    return value


def _receipt_file_sha256(path: Path) -> str | None:
    """返回输入文件摘要；缺失或不可读时返回 ``None``。"""

    try:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()
    except OSError:
        return None


def _receipt_relative_path(path: Path, root: Path) -> str:
    try:
        return str(path.resolve().relative_to(root.resolve()))
    except ValueError:
        return str(path)


def _read_marker_for_receipt(path: Path) -> tuple[dict[str, Any] | None, str]:
    """读取 marker 并返回 ``(内容, 静态状态)``，不触碰 marker mtime。"""

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return None, "MISSING"
    except (OSError, ValueError):
        return None, "INVALID"
    if not isinstance(payload, dict):
        return None, "INVALID"
    return payload, "READ"


def _quiet_static_call(func: Any, *args: Any, **kwargs: Any) -> Any:
    """屏蔽导入期诊断，保证 stdout receipt 是单一 JSON 文档。"""

    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        return func(*args, **kwargs)


def build_static_receipt(
    *,
    app_root: Path | None = None,
    state_root: Path | None = None,
    generated_at: str | None = None,
    source_revision: str | None = None,
) -> dict[str, Any]:
    """构造客户机任务登记的只读静态收据。

    该函数只读取布局、marker 和 standard 任务名清单；不会调用
    ``verify_standard_registered``、``schtasks``、heartbeat 或任一注册器，也不会
    创建状态目录。没有客户机 OS 事实时，收据明确保持 ``NOT_VERIFIED`` 或
    ``BLOCKED``，绝不把静态输入推断为已安装、已注册或已运行。
    """

    repo_root = Path(__file__).resolve().parent.parent
    timestamp = generated_at or datetime.now(UTC).isoformat(timespec="seconds")
    receipt: dict[str, Any] = {
        "schema_version": STATIC_RECEIPT_SCHEMA,
        "receipt_kind": STATIC_RECEIPT_KIND,
        "status": "NOT_VERIFIED",
        "generated_at": timestamp,
        "source_revision": source_revision
        if source_revision is not None
        else _receipt_source_revision(repo_root),
        "read_only": True,
        "side_effects": {
            "install": False,
            "task_registration": False,
            "os_query": False,
            "heartbeat_read": False,
        },
    }
    blocked_by: list[str] = []

    try:
        env = _quiet_static_call(resolve_customer_env, app_root=app_root, state_root=state_root)
    except (OSError, RuntimeError, ValueError, ImportError) as exc:
        receipt.update(
            {
                "status": "BLOCKED",
                "blocked_by": [f"environment:{type(exc).__name__}"],
                "errors": [f"environment_error:{type(exc).__name__}:{exc}"],
                "layout": {"status": "BLOCKED", "problems": [str(exc)]},
                "marker": {"status": "UNKNOWN", "path": None},
                "task_names": {"status": "UNKNOWN", "expected": [], "count": 0},
                "os": {
                    "status": "UNKNOWN",
                    "query_performed": False,
                    "registered": None,
                    "missing": None,
                },
                "heartbeat": {"status": "UNKNOWN", "age_s": None, "last_result": None},
            }
        )
        return receipt

    layout_problems = install_layout_problems(env)
    layout_status = "PASS" if not layout_problems else "BLOCKED"
    if layout_problems:
        blocked_by.append("layout")
    receipt["layout"] = {
        "status": layout_status,
        "app_root": str(env.app_root),
        "resources_dir": str(env.resources_dir),
        "state_root": str(env.state_root),
        "bat_dir": str(env.bat_dir),
        "embedded_interpreter": str(env.pythonw) if env.pythonw is not None else None,
        "problems": layout_problems,
    }

    marker_file = marker_path(env.state_root)
    marker_payload, marker_read_status = _read_marker_for_receipt(marker_file)
    marker_status = marker_read_status
    marker_current: bool | None = None
    marker_signature_error: str | None = None
    if marker_payload is not None:
        try:
            marker_current = marker_payload == _quiet_static_call(registration_signature, env)
            marker_status = "CURRENT" if marker_current else "STALE"
        except Exception as exc:  # noqa: BLE001 —— 静态收据必须 fail-closed 留下错误
            marker_status = "UNKNOWN"
            marker_signature_error = f"{type(exc).__name__}: {exc}"
    if marker_status in {"MISSING", "INVALID", "STALE"}:
        blocked_by.append(f"marker_{marker_status.lower()}")
    elif marker_status == "UNKNOWN":
        blocked_by.append("marker_unknown")
    receipt["marker"] = {
        "status": marker_status,
        "path": str(marker_file),
        "exists": marker_file.is_file(),
        "sha256": _receipt_file_sha256(marker_file),
        "schema": marker_payload.get("schema") if marker_payload is not None else None,
        "expected_schema": MARKER_SCHEMA,
        "current": marker_current,
        "signature_error": marker_signature_error,
    }

    task_names: list[str] = []
    task_names_error: str | None = None
    try:
        loaded = _quiet_static_call(expected_standard_task_names)
        if not isinstance(loaded, list) or any(not isinstance(name, str) for name in loaded):
            raise ValueError("standard 任务名清单类型非法")
        task_names = sorted(set(loaded))
        if not task_names:
            raise ValueError("standard 任务名清单为空")
    except Exception as exc:  # noqa: BLE001 —— 静态收据必须 fail-closed 留下错误
        task_names_error = f"{type(exc).__name__}: {exc}"
        blocked_by.append("task_names")
    task_config = repo_root / "configs" / "scheduled_tasks.toml"
    receipt["task_names"] = {
        "status": "PASS" if task_names_error is None else "BLOCKED",
        "expected": task_names,
        "count": len(task_names),
        "registrars": list(STANDARD_REGISTRARS),
        "source": {
            "path": _receipt_relative_path(task_config, repo_root),
            "sha256": _receipt_file_sha256(task_config),
        },
        "error": task_names_error,
    }

    # OS/heartbeat 字段必须显式 unknown；此模式不能把 marker 或任务名推成运行事实。
    receipt["os"] = {
        "status": "UNKNOWN",
        "query_performed": False,
        "registered": None,
        "missing": None,
        "last_result": None,
        "observed_at": None,
    }
    receipt["heartbeat"] = {"status": "UNKNOWN", "age_s": None, "last_result": None}
    receipt["blocked_by"] = blocked_by
    receipt["errors"] = blocked_by.copy()
    if blocked_by:
        receipt["status"] = "BLOCKED"
    return receipt


def write_static_receipt(receipt: Mapping[str, Any], output: Path | None = None) -> str:
    """输出静态收据；只写用户明确指定的 receipt 文件或 stdout。"""

    encoded = json.dumps(receipt, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    if output is None:
        return encoded
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(encoded, encoding="utf-8")
    return encoded


def is_registration_current(state_root: Path, signature: dict[str, object]) -> bool:
    """留痕与当前签名是否一致（读失败 / schema 不符 / 内容不符 ⇒ False，重注册）。"""
    path = marker_path(state_root)
    try:
        recorded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return recorded == signature


def registration_os_verification_due(state_root: Path, *, now: float | None = None) -> bool:
    """判断 `--if-needed` 是否需要重新核对当前 schtasks 事实。

    marker 的 mtime 代表最近一次通过注册完整性核验并写入留痕的时间。
    新鲜 marker 保留廉价跳过路径；超过有限窗口后必须查询 OS，避免永久信任
    可能已被外部删除的任务。缺失、损坏或时钟回拨均按需要核验处理。
    """
    try:
        marker_mtime = marker_path(state_root).stat().st_mtime
    except OSError:
        return True
    observed_now = time.time() if now is None else now
    age = observed_now - marker_mtime
    return age < 0 or age >= REGISTRATION_OS_VERIFY_INTERVAL_SEC


def mark_registration_os_verified(state_root: Path) -> bool:
    """更新 marker mtime，记录一次 OS 事实核验，不改变 marker 内容。"""
    try:
        os.utime(marker_path(state_root), None)
    except OSError:
        return False
    return True


def write_registration_marker(state_root: Path, signature: dict[str, object]) -> None:
    """写留痕（原子替换；先建目录，否则首启必失败）。"""
    path = marker_path(state_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    from register_common import write_task_file

    write_task_file(
        path,
        json.dumps(signature, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def attempt_path(state_root: Path) -> Path:
    return state_root / ATTEMPT_NAME


def read_failed_attempt(state_root: Path) -> dict[str, object] | None:
    """读「上次全量失败」留痕；无文件/损坏返回 ``None``（= 无冷却约束，正常重试）。

    刻意宽松：损坏的失败留痕不该把客户机焊死在「永不重试」上 —— 方向选择
    「多试一次」而不是「永久跳过」，与 T-09 的 fail-closed（不写**成功**凭据）
    分属两面，不矛盾。
    """
    try:
        obj = json.loads(attempt_path(state_root).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return obj if isinstance(obj, dict) else None


def record_failed_attempt(state_root: Path, reason: str) -> None:
    """记一次全量失败（时刻 + 原因）。**绝不抛**：登记失败只打告警，不反噬主流程。"""
    payload = {"failed_at": int(time.time()), "reason": reason[:200]}
    try:
        path = attempt_path(state_root)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
            + "\n",
            encoding="utf-8",
        )
        os.replace(tmp, path)
    except OSError as exc:
        print(f"[任务注册] [WARN] 失败尝试留痕未写成（冷却窗将失效）: {exc}", file=sys.stderr)


def clear_failed_attempt(state_root: Path) -> None:
    """注册成功后的清障：删失败留痕（缺失即无操作，同样绝不抛）。"""
    try:
        attempt_path(state_root).unlink(missing_ok=True)
    except OSError as exc:
        print(f"[任务注册] [WARN] 失败尝试留痕未删净: {exc}", file=sys.stderr)


def run_registrars(
    modules: tuple[str, ...],
    argv: tuple[str, ...] = (),
    *,
    expected_env: dict[str, str],
    scripts_dir: Path | None = None,
    timeout_sec: float | None = None,
) -> list[tuple[str, int]]:
    """依次 import 并驱动注册器，返回 ``[(模块名, 退出码)]``。

    **时序闸**：import 之前先核对 ``expected_env`` 每一项都已在 ``os.environ`` 中
    逐字就位；缺任一项即 ``RuntimeError``。理由见模块 docstring —— 注册器的落点是
    模块级求值，env 晚一步设等于没设，且这种失败**在开发机上完全不可见**。

    ``timeout_sec`` 只作为**总预算**的最后一道保险（schtasks 单条已有 30s 超时）；
    超预算即停止后续注册器并如实记 ``-1``，不假装成功。

    刻意用 ``importlib.import_module`` 而不是模块顶层的 ``import``：顶层 import 会让
    「先设 env 再 import」这条时序**在语法上就不可能保证**（import 一定先执行）。
    """
    stale = sorted(k for k, v in expected_env.items() if os.environ.get(k, "") != v)
    if stale:
        raise RuntimeError(
            "落点 env 未在 import 注册器之前就位: "
            + ", ".join(stale)
            + " —— 注册器落点是模块级求值，晚设等于没设（会写进只读安装目录）"
        )

    scripts = scripts_dir or Path(__file__).resolve().parent
    if str(scripts) not in sys.path:
        sys.path.insert(0, str(scripts))
    if str(default_app_root()) not in sys.path:
        sys.path.insert(0, str(default_app_root()))

    deadline = None if timeout_sec is None else time.monotonic() + float(timeout_sec)
    results: list[tuple[str, int]] = []
    for name in modules:
        if deadline is not None and time.monotonic() > deadline:
            results.append((name, -1))
            print(f"[任务注册] 超出总预算，跳过 {name}", file=sys.stderr)
            continue
        print(f"[任务注册] 驱动 {name} ...")
        try:
            module = importlib.import_module(name)
            code = int(module.main(list(argv)))
        except SystemExit as exc:  # 注册器内部的 argparse.error / ensure_primary_tree 守卫退出
            if isinstance(exc.code, int):
                code = exc.code
            elif exc.code is None:
                code = EXIT_OK
            else:  # sys.exit("消息") 形态：消息本身就是现场证据，别丢掉
                print(f"[任务注册] {name} 退出: {exc.code}", file=sys.stderr)
                code = EXIT_REGISTRAR_FAILED
        except Exception as exc:  # noqa: BLE001 —— 现场要的是「哪个注册器炸了」
            print(f"[任务注册] {name} 异常: {type(exc).__name__}: {exc}", file=sys.stderr)
            code = EXIT_REGISTRAR_FAILED
        results.append((name, code))
        print(f"[任务注册] {name} 退出码 {code}")
    return results


def _print_env(env: CustomerEnv, task_env: dict[str, str]) -> None:
    print("  代码根 (只读, 放代码)  :", env.app_root)
    print("  状态根 (可写, 放数据)  :", env.state_root)
    print("  bat 落点 (可写)        :", env.bat_dir)
    print("  解释器                 :", env.pythonw if env.pythonw else "(未找到)")
    print("  改道 env               :", ", ".join(sorted(task_env)))
    for note in env.notes:
        print("  [注意]", note)


def run_registration_batch(
    argv: tuple[str, ...],
    *,
    task_env: dict[str, str],
    timeout_sec: float | None,
    unregister: bool,
    update: Any,
) -> tuple[list[tuple[str, int]], list[tuple[str, int]]]:
    """整批只暂停一次、成功后只接管一次；内部注册器复用同一单飞上下文。"""
    from register_project_scheduler import register

    results = run_registrars(
        STANDARD_REGISTRARS, argv, expected_env=task_env, timeout_sec=timeout_sec
    )
    failed = [(name, code) for name, code in results if code != 0]
    update.action_success = not failed
    if not failed:
        if unregister:
            from project_scheduler import TASK_NAME
            from register_common import unregister_task

            snapshot = getattr(update, "snapshot", {})
            scheduler_rc = 0 if snapshot.get("exists") is False else unregister_task(TASK_NAME)
        else:
            scheduler_rc = register()
        if scheduler_rc:
            failed.append(("project_scheduler", scheduler_rc))
    return results, failed


def _automatic_registration_intent(
    env: CustomerEnv, signature: Mapping[str, object]
) -> tuple[str, bool, bool]:
    """绑定发行内容、登记收据和注册事务终态；缺失与不可读分别处理。"""
    from my_trader_pkg.common.project_schedule import (
        EXECUTION_CONTRACT_VERSION,
        REGISTRATION_RECEIPT,
        requires_runner,
    )
    from my_trader_pkg.common.registration_window import RegistrationIntentCancelled

    manifest_raw = (env.app_root / "configs/scheduled_tasks.toml").read_bytes()
    manifest = hashlib.sha256(manifest_raw).hexdigest()
    parts = {**signature, "manifest_sha256": manifest}
    has_receipt = False
    registered_manifest_matches = False
    journal_phase = None
    for filename in (REGISTRATION_RECEIPT, "project_scheduler_update.json"):
        try:
            raw = (env.state_root / filename).read_bytes()
        except FileNotFoundError:
            parts[filename] = None
            continue
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise RegistrationIntentCancelled(f"{filename} 不是登记对象")
        if filename == REGISTRATION_RECEIPT:
            if (
                data.get("registration_state") != "committed"
                or not isinstance(data.get("registration_id"), str)
                or not data["registration_id"]
                or not isinstance(data.get("manifest_sha256"), str)
            ):
                raise RegistrationIntentCancelled("原登记收据身份或执行边界不可核")
            tasks = data.get("tasks")
            actions = data.get("actions")
            wrappers = data.get("wrapper_arguments")
            if (
                not isinstance(tasks, list)
                or any(not isinstance(name, str) or not name for name in tasks)
                or len(set(tasks)) != len(tasks)
                or not isinstance(actions, dict)
                or not isinstance(wrappers, dict)
                or actions.keys() != wrappers.keys()
                or not wrappers.keys() <= set(tasks)
                or any(not isinstance(action, dict) for action in actions.values())
                or any(not isinstance(value, str) or not value for value in wrappers.values())
            ):
                raise RegistrationIntentCancelled("原登记任务集、动作和包装参数不一致")
            if data["manifest_sha256"] == manifest:
                specs = tomllib.loads(manifest_raw.decode("utf-8")).get("tasks")
                if (
                    not isinstance(specs, dict)
                    or any(not isinstance(specs.get(name), dict) for name in tasks)
                    or wrappers.keys() != {name for name in tasks if requires_runner(specs[name])}
                ):
                    raise RegistrationIntentCancelled("原登记任务集与同摘要清单的包装要求不一致")
            if data.get("dispatcher_enabled") is False:
                raise RegistrationIntentCancelled("原登记已停用项目派发器，保留停用意图")
            has_receipt = True
            registered_manifest_matches = (
                data["manifest_sha256"] == manifest
                and data.get("execution_contract_version") == EXECUTION_CONTRACT_VERSION
            )
        else:
            journal_phase = data.get("phase")
            if journal_phase not in ("committed", "restored", "unregistered"):
                raise RegistrationIntentCancelled("原注册事务终态不可核，需先处理原事务")
        parts[filename] = hashlib.sha256(raw).hexdigest()
    if (
        not has_receipt
        and journal_phase != "unregistered"
        and (env.state_root / "data/project_schedule.sqlite").exists()
    ):
        raise RegistrationIntentCancelled("原槽位账本存在但缺登记收据，无法核验旧执行身份")
    return (
        _stable_sha256(json.dumps(parts, sort_keys=True)),
        has_receipt,
        registered_manifest_matches,
    )


def _admit_automatic_registration(env: CustomerEnv, intent: str) -> None:
    from my_trader_pkg.common.registration_window import (
        RegistrationBusy,
        RegistrationIntentCancelled,
        require_outside_business_window,
    )
    from project_scheduler import TASK_NAME

    try:
        current_intent, has_receipt, _ = _automatic_registration_intent(
            env, registration_signature(env)
        )
        if current_intent != intent:
            raise RegistrationIntentCancelled("等待期间发行清单或登记身份已改变")
        snapshot = _powershell_json(
            _RUNNING_TASKS_PS,
            {"prefix": TASK_NAME_PREFIX, "dispatcher": TASK_NAME, "includeHidden": 1},
        )
        business = _running_business_task_names(snapshot, TASK_NAME)
        enabled = snapshot["dispatcher_enabled"]
        if enabled is False:
            raise RegistrationIntentCancelled("项目派发器已禁用，保持现场禁用")
        if (enabled is not True and enabled is not None) or (enabled is True and not has_receipt):
            raise RegistrationIntentCancelled("项目派发器的物理身份或原登记不可核")
    except RegistrationIntentCancelled:
        raise
    except (OSError, RuntimeError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        raise RegistrationIntentCancelled(f"自动注册证据不可核：{exc}") from exc
    if business:
        raise RegistrationBusy("等待业务任务自然退出：" + "、".join(business))
    require_outside_business_window(
        env.state_root, action="客户机计划任务注册", allow_override=False
    )
    _prepare_registration_directories(env)


def _report_registration_busy(
    env: CustomerEnv, signature: Mapping[str, object], business: list[str]
) -> None:
    from my_trader_pkg.common.registration_window import (
        REGISTRATION_INTENT_PREFIX,
        RegistrationIntentCancelled,
    )

    print("[任务注册] 等待业务任务自然退出：" + "、".join(business), file=sys.stderr)
    try:
        busy_intent, _, _ = _automatic_registration_intent(env, signature)
    except (OSError, ValueError, RegistrationIntentCancelled) as exc:
        print(f"[任务注册] 暂无法给出可自动续办的原登记意图：{exc}", file=sys.stderr)
    else:
        print(REGISTRATION_INTENT_PREFIX + busy_intent)


def _read_bytes_or_none(path: Path) -> bytes | None:
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


def _late_business_after_restore(journal: Path, before: bytes | None) -> list[str]:
    """仅本进程新写且完整恢复的事务终态，才允许把失败归为晚到业务的忙态。"""
    raw = _read_bytes_or_none(journal)
    if raw is None or raw == before:
        return []
    try:
        state = json.loads(raw)
    except ValueError:
        return []
    if (
        not isinstance(state, dict)
        or state.get("phase") != "restored"
        or state.get("owner_pid") != os.getpid()
        or state.get("restore_error") is not None
    ):
        return []
    try:
        return query_running_registration_tasks()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError):
        return []


def _registration_journal_detail(state_root: Path) -> str:
    """从注册事务 journal 提取失败阶段与错误文本，供失败诊断留痕（F3）。

    历史（2026-12-10）：`commit_error` 原是局部变量，随进程消失；journal 只留下
    `restore_error` 一句「原收据身份不可核」，现场无法判断真正炸在哪一步。
    """
    try:
        data = json.loads(
            (state_root / "project_scheduler_update.json").read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return ""
    if not isinstance(data, dict):
        return ""
    parts = [f"phase={data.get('phase')}"]
    for key in ("failure_stage", "commit_error", "restore_error", "dispatcher_left_stopped"):
        value = data.get(key)
        if value not in (None, "", False):
            parts.append(f"{key}={value}")
    return "; ".join(parts)


def _t09_diagnostic_detail() -> str:
    """失败诊断用的只读 T-09 体检摘要（F5）：缺哪些任务/bat 要能跟失败一起落盘。

    2026-12-10 现场：注册事务失败时 T-09 从未运行，诊断只剩一句恢复结论，
    直到人工点「立即体检」才看到缺 ``intel_theme_radar.bat``。这里在失败留痕前补一次
    只读体检；只读、绝不抛，体检自身失败记 ``t09=unavailable:<异常类型>``。
    """
    try:
        check = check_standard_registered()
    except Exception as exc:  # noqa: BLE001 —— 诊断不得反噬失败留痕
        return f"t09=unavailable:{type(exc).__name__}"
    parts = ["t09=pass" if check.ok else "t09=fail"]
    if check.missing:
        parts.append("missing=" + ",".join(check.missing[:20]))
    if check.failure_code is not None:
        parts.append(f"failure_code={check.failure_code}")
    return "; ".join(parts)


def _record_registration_failure(
    env: CustomerEnv,
    *,
    stage: str,
    detail: str,
    phase: str | None = None,
) -> None:
    """失败诊断统一入口：journal 细节 + 只读 T-09 摘要一起落盘（F5）。"""
    from register_project_scheduler import record_registration_failure

    record_registration_failure(
        env.state_root,
        stage=stage,
        detail=f"{detail} | {_t09_diagnostic_detail()}",
        phase=phase,
    )


def notify_registration_failure(state_root: Path | None, detail: str) -> int:
    """SCHED-02：发一条可区分的「任务注册失败」告警（启动器重试与安装脚本共用唯一出口）。

    2026-12-10 1.0.101 现场：注册事务失败把派发器留在停止态，唯一的外发信号是派发器
    停摆前那条通用「派发持续失败」，之后 7 小时无人察觉。本告警以
    ``registration_window.REGISTRATION_FAILURE_ALERT_PREFIX`` 开头，正文附 journal 摘要，
    送达链复用派发器同一 ``l3_alert``。只读：不改任务、不写收据。返回 0=本地落盘成功。
    """
    from my_trader_pkg.common.registration_window import (
        REGISTRATION_DEFERRED_ALERT_PREFIX,
        REGISTRATION_FAILURE_ALERT_PREFIX,
        REGISTRATION_RESTORE_PENDING_PREFIX,
    )

    if state_root is not None:
        # 审计 F8：显式状态根同时作为 l3_alert 本地落盘回落根（STATE 根唯一权威读同一变量），
        # 否则安装脚本传的 -StateRoot 与进程环境不同时，摘要读一处、告警落另一处。
        os.environ["MT_TASK_STATE_ROOT"] = str(state_root)
    state = state_root if state_root is not None else terminal_state_root()
    text = detail.strip() or "安装后计划任务注册未完成"
    kinds = {
        REGISTRATION_FAILURE_ALERT_PREFIX: "注册失败告警",
        REGISTRATION_DEFERRED_ALERT_PREFIX: "注册推迟提示",
        REGISTRATION_RESTORE_PENDING_PREFIX: "注册已提交待恢复提示",
    }
    if not text.startswith(tuple(kinds)):
        text = f"{REGISTRATION_FAILURE_ALERT_PREFIX} {text}"
    kind = next(label for prefix, label in kinds.items() if text.startswith(prefix))
    journal = _registration_journal_detail(state)
    if journal:
        text = f"{text} | 注册事务: {journal[:500]}"
    _ensure_scripts_on_path()
    try:
        import l3_alert

        delivered = l3_alert.notify(text)
    except (ImportError, OSError, RuntimeError, ValueError) as exc:  # 告警链故障如实非零
        print(f"[任务注册] {kind}发送异常：{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_REGISTRAR_FAILED
    print(f"[任务注册] {kind}已{'落盘' if delivered else '尝试发送（本地落盘失败）'}：{text[:200]}")
    return EXIT_OK if delivered else EXIT_REGISTRAR_FAILED


def _prepare_registration_directories(env: CustomerEnv) -> None:
    env.state_root.mkdir(parents=True, exist_ok=True)
    # 授权须早于动作目录与收据创建，确保非提权运行用户继承 Modify。
    if sys.platform == "win32" and not ensure_state_root_acl(env.state_root):
        print("[任务注册] 状态根 ACL 未授权：运行用户可能读不到收据或心跳", file=sys.stderr)
    env.bat_dir.mkdir(parents=True, exist_ok=True)


def _install_batch_probe(app_root: Path, state_root: Path) -> Callable[[datetime], Any]:
    """安装批槽守卫判据（``install_batch_guard_evidence``，只作围栏之外的补报）的惰性包装。

    导入放进判定调用内：守卫模块缺失/不可导入时在前置的不可核口径里按 6 拒绝，不在此崩。
    前置只把既定异常族（导入/查找/OS/运行时/类型/值/SQLite）判为不可核；守卫内部任何其他异常
    在此统一转 ``RuntimeError``（前置同样按 6 拒绝）并在 stderr 留痕，不让未预期异常绕过 6 口径。
    """

    def probe(moment: datetime) -> Any:
        try:
            from my_trader_pkg.common.proc_util import pid_liveness
            from scripts.install_batch_guard_evidence import install_batch_probe

            return install_batch_probe(app_root, state_root, pid_liveness)(moment)
        except Exception as exc:
            detail = f"{type(exc).__name__}: {exc}"
            print(f"[升级前置] 活跃批槽判据异常，按活动事实不可核拒绝：{detail}", file=sys.stderr)
            raise RuntimeError(f"活跃批槽判据异常（{detail}）") from exc

    return probe


def _upgrade_preflight(args: argparse.Namespace) -> int:
    """SCH-07：安装替换前置与注册共用同一窗口来源；不写盘（显式放行留痕除外）、不动任务。"""
    try:
        env = resolve_customer_env(
            app_root=Path(args.app_root) if args.app_root else None, state_root=args.state_root
        )
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"[升级前置] ❌ STATE 根不可核，拒绝替换程序文件：{exc}", file=sys.stderr)
        return 6  # registration_window.EXIT_ACTIVITY_UNVERIFIABLE；此处包路径可能尚未就位
    from my_trader_pkg.common.registration_window import (
        UpgradeReplacementDeferred,
        admit_program_replacement,
        force_in_window,
    )

    # 未带 --force-in-window 时作用域为空，守卫按 MT_REGISTRATION_FORCE_IN_WINDOW 判定。
    with force_in_window(args.force_in_window):
        try:
            admit_program_replacement(
                env.state_root,
                running_tasks=query_running_registration_tasks,
                installed=args.expect_installed,
                active_batches=_install_batch_probe(env.app_root, env.state_root),
                allow_active_batch=args.allow_active_batch,
            )
        except UpgradeReplacementDeferred as exc:
            print(f"[升级前置] ❌ {exc}", file=sys.stderr)
            print(
                "[升级前置] 未暂停任务、未停进程、未替换任何程序文件；请在窗口外且批次结束后重试。"
            )
            return exc.exit_code
    print("[升级前置] 放行：业务窗口外且无活动业务批，可替换程序文件")
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    # 显式放行（--force-in-window）的作用域覆盖活动核验与整个注册事务。
    with contextlib.ExitStack() as window_scope:
        return _main(argv, window_scope)


def _main(argv: list[str] | None, window_scope: contextlib.ExitStack) -> int:
    parser = argparse.ArgumentParser(
        description="客户机计划任务注册（R9-A-1 第三层；发行安装态唯一入口）"
    )
    parser.add_argument("--unregister", action="store_true", help="注销全部 standard 计划任务")
    parser.add_argument("--dry-run", action="store_true", help="只打印落点与驱动面，不写盘")
    parser.add_argument(
        "--verify",
        action="store_true",
        help="只读体检：布局取证 + 留痕新鲜度（现场排障用，不写盘）",
    )
    parser.add_argument(
        "--verify-registered",
        action="store_true",
        help="只读体检（T-09）：核对 standard 任务是否真的都在本机 schtasks（不写盘；缺号即 rc=1）",
    )
    parser.add_argument(
        "--recover-registration",
        action="store_true",
        help="恢复上次未终态的注册事务（partial_failed_stopped）后退出，不重注册",
    )
    parser.add_argument(
        "--if-needed",
        action="store_true",
        help="留痕新鲜且 OS 核验未到期时跳过；超期先核对 schtasks（launcher 每次启动调用）",
    )
    parser.add_argument(
        "--receipt",
        nargs="?",
        const="-",
        default=None,
        help="只读结构化静态收据；可选路径，省略路径时打印到 stdout（不读 OS/heartbeat）",
    )
    parser.add_argument(
        "--output",
        dest="receipt_output",
        type=Path,
        default=None,
        help="只读静态收据输出路径（等同于 --receipt <path>）",
    )
    parser.add_argument(
        "--app-root",
        default=None,
        help="覆盖代码根（仅供离线排障；默认 = 本脚本上两级）",
    )
    parser.add_argument(
        "--state-root",
        type=Path,
        default=None,
        help="安装切换时显式绑定唯一 STATE 根；须与当前用户 MT_TASK_STATE_ROOT 一致",
    )
    parser.add_argument(
        "--timeout-sec",
        type=float,
        default=900.0,
        help="全部注册器的总预算秒数（默认 900；超预算如实记失败，不假装成功）",
    )
    parser.add_argument(
        "--force-in-window",
        action="store_true",
        help=(
            "业务窗口内仍执行注册/安装（留痕）：注册窗口为交易日北京时间 06:30–09:35、"
            "15:30–19:35；安装禁装时段为 06:30–09:35、15:30–21:30，且放行不豁免活动批、"
            "调度账本活动调用与临近/补跑未关的槽"
        ),
    )
    parser.add_argument(
        "--upgrade-preflight",
        action="store_true",
        help="覆盖安装/修复前置（只读）：业务窗口外且无活动业务批才放行替换程序文件",
    )
    parser.add_argument(
        "--expect-installed",
        action="store_true",
        help="与 --upgrade-preflight 同用：调用方声明本产品已安装，缺收据且缺调度账本即按不可核拒绝",
    )
    parser.add_argument(
        "--allow-active-batch",
        action="store_true",
        help=(
            "与 --upgrade-preflight 同用：安装批槽守卫判出 run_batch 活跃批槽时降级为告警（只限退出码 7；"
            "不豁免窗口与其余活动项，禁装时段内已窗口放行时也不豁免 7），对应安装前置 -AllowActiveBatch"
        ),
    )
    parser.add_argument(
        "--launcher-registration-intent", nargs="?", const="", help=argparse.SUPPRESS
    )
    # SCHED-02：启动器对真实失败的有限重试轮次（只豁免失败冷却窗，不豁免任何注册校验）。
    parser.add_argument("--launcher-failure-retry", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument(
        "--notify-registration-failure",
        action="store_true",
        help="只发一条「任务注册失败」告警（与派发持续失败区分；附注册事务 journal 摘要）后退出",
    )
    parser.add_argument(
        "--failure-detail", default="", help="与 --notify-registration-failure 同用：失败说明"
    )
    args = parser.parse_args(argv)
    if args.notify_registration_failure:
        return notify_registration_failure(args.state_root, args.failure_detail)
    if args.launcher_failure_retry and args.launcher_registration_intent is None:
        parser.error("--launcher-failure-retry 只能与启动器自动注册入口同用")
    if args.expect_installed and not args.upgrade_preflight:
        parser.error("--expect-installed 只能与 --upgrade-preflight 同用")
    if args.allow_active_batch and not args.upgrade_preflight:
        parser.error("--allow-active-batch 只能与 --upgrade-preflight 同用")
    if args.upgrade_preflight:
        conflicting = [
            name
            for name, enabled in (
                ("--unregister", args.unregister),
                ("--dry-run", args.dry_run),
                ("--verify", args.verify),
                ("--verify-registered", args.verify_registered),
                ("--if-needed", args.if_needed),
                ("--receipt", args.receipt is not None),
                ("--output", args.receipt_output is not None),
                ("--launcher-registration-intent", args.launcher_registration_intent is not None),
            )
            if enabled
        ]
        if conflicting:
            parser.error("--upgrade-preflight 只读前置不能与 " + ", ".join(conflicting) + " 同用")
        return _upgrade_preflight(args)
    launcher_intent = args.launcher_registration_intent
    automatic = launcher_intent is not None
    if automatic and (
        not args.if_needed
        or args.unregister
        or args.dry_run
        or args.verify
        or args.verify_registered
        or args.recover_registration
        or args.receipt is not None
        or args.receipt_output is not None
        or args.force_in_window
    ):
        parser.error("启动器登记意图只可与 --if-needed 的自动注册入口组合使用")
    if args.recover_registration and (
        args.unregister
        or args.dry_run
        or args.verify
        or args.verify_registered
        or args.if_needed
        or args.receipt is not None
        or args.receipt_output is not None
    ):
        parser.error("--recover-registration 不可与注销/体检/--if-needed 组合")

    if (
        args.receipt is not None
        and args.receipt_output is not None
        and args.receipt not in {"-", ""}
    ):
        parser.error("--receipt <path> 与 --output 只能选择一个；--receipt 可与 --output 同用")
    if args.receipt is not None and args.receipt_output is not None:
        receipt_output = args.receipt_output
    elif args.receipt is not None and args.receipt not in {"-", ""}:
        receipt_output = Path(args.receipt)
    elif args.receipt_output is not None:
        receipt_output = args.receipt_output
    else:
        receipt_output = None

    if args.receipt is not None or args.receipt_output is not None:
        conflicting = [
            name
            for name, enabled in (
                ("--unregister", args.unregister),
                ("--if-needed", args.if_needed),
                ("--dry-run", args.dry_run),
                ("--verify", args.verify),
                ("--verify-registered", args.verify_registered),
            )
            if enabled
        ]
        if conflicting:
            parser.error("只读 receipt 模式不能与 " + ", ".join(conflicting) + " 同时使用")
        receipt = build_static_receipt(
            app_root=Path(args.app_root) if args.app_root else None,
            state_root=args.state_root,
        )
        encoded = write_static_receipt(receipt, receipt_output)
        if receipt_output is None:
            print(encoded, end="")
        else:
            print(f"[任务注册] 只读静态 receipt 已写入 {receipt_output}")
        # 只有静态输入自身不成立时才以非零退出；NOT_VERIFIED 是可预期的
        # 只读结果，调用方仍必须按 JSON status 阻止客户机/交易验收晋级。
        return EXIT_REGISTRAR_FAILED if receipt["status"] == "BLOCKED" else EXIT_OK

    env = resolve_customer_env(
        app_root=Path(args.app_root) if args.app_root else None, state_root=args.state_root
    )
    task_env = env.as_task_env()

    # 只读两态不看安装态闸：它们**不可能**改本机任务，且在源码树上正是最需要
    # 跑的场景（出包前自检 / 现场排障）。
    if args.verify_registered:
        # T-09（2026-09-24 平台总谱）：只读核对「注册完到底在不在」。
        # **不看安装态闸** —— 现场排障恰恰常在「客户机上任务没起来」时进行，
        # 此时要能在任何布局下回答「到底注册了几条、缺哪几条」。
        check = check_standard_registered()
        if check.ok:
            print(
                f"[任务注册] 注册完整性 {check.expected}/{check.expected}："
                "standard 任务均在本机 schtasks 中，派发器校验通过。"
            )
            return EXIT_OK
        if check.missing:
            print(
                f"[任务注册] 注册完整性：缺 {len(check.missing)}/{check.expected} 条"
                "（真缺号；查询不可得时另见下方失败码）。",
                file=sys.stderr,
            )
            for name, bat in missing_task_bat_details(check.missing, env.bat_dir):
                print(f"  缺: {describe_missing_task_bat(name, bat)}", file=sys.stderr)
        if check.failure_code is not None:
            print(
                f"[任务注册] 注册校验失败（不是缺任务）：{check.describe_failure()}",
                file=sys.stderr,
            )
        return EXIT_REGISTRAR_FAILED

    if args.dry_run:
        print("[任务注册] dry-run：以下落点将被注入（不写盘、不注册）")
        _print_env(env, task_env)
        print("  驱动面                 :", ", ".join(STANDARD_REGISTRARS))
        return EXIT_OK

    if args.verify:
        problems = install_layout_problems(env)
        _print_env(env, task_env)
        if problems:
            print("[任务注册] 布局取证未通过（安装态才会通过）：")
            for item in problems:
                print("  -", item)
            return EXIT_NOT_CUSTOMER_INSTALL
        signature = registration_signature(env)
        current = is_registration_current(env.state_root, signature)
        print("  已注册且新鲜           :", "是" if current else "否（下次启动会重注册）")
        if not current and marker_path(env.state_root).is_file():
            print("  留痕内容               :", describe_marker_for_verify(env.state_root))
        return EXIT_OK

    # 安装态闸必须在**任何写盘之前**：--if-needed 是 launcher 每次启动都会调的模式，
    # 若先建目录再判闸，开发机上每次起 launcher 都会凭空造出
    # %LOCALAPPDATA%\hx-terminal\scripts\intel_tasks 这套客户态目录。
    problems = install_layout_problems(env)
    if problems:
        print("[任务注册] 拒绝执行：本机不是发行安装态。", file=sys.stderr)
        for item in problems:
            print("  -", item, file=sys.stderr)
        print(
            "[任务注册] 说明：本入口会改写**本机计划任务**的落点，在源码树上跑会把"
            "开发者主树的生产任务改指到用户目录（交易批次失联），故 fail-closed。"
            "要在出包前自检请用 --verify / --dry-run。",
            file=sys.stderr,
        )
        return EXIT_NOT_CUSTOMER_INSTALL

    print("[任务注册] 落点：")
    _print_env(env, task_env)

    from my_trader_pkg.common.registration_window import (
        EXIT_IN_BUSINESS_WINDOW,
        EXIT_REGISTRATION_BUSY,
        FORCE_ENV,
        FORCE_FLAG,
        REGISTRATION_CANCELLED_LINE,
        REGISTRATION_COOLDOWN_LINE,
        REGISTRATION_INTENT_PREFIX,
        RegistrationBusy,
        RegistrationIntentCancelled,
        RegistrationWindowRefused,
        env_force_reason,
        force_in_window,
        require_outside_business_window,
    )

    if args.recover_registration:
        # 嵌入式解释器（python313._pth）把 sys.path[0] 指到 zip，脚本目录不在路径上；
        # 本模块级 import 必须复用既有单点自举，否则客户机上报
        # ``ModuleNotFoundError: register_project_scheduler``（2026-11-30 现场 B3）。
        _ensure_scripts_on_path()
        from register_project_scheduler import recover_partial_registration

        try:
            recovered = recover_partial_registration(env.state_root)
        except RegistrationBusy as exc:
            print(f"[任务注册] 恢复等待：{exc}", file=sys.stderr)
            return EXIT_REGISTRATION_BUSY
        except (RuntimeError, OSError) as exc:
            print(f"[任务注册] ❌ 恢复失败：{exc}", file=sys.stderr)
            return EXIT_REGISTRAR_FAILED
        if recovered.get("recovered"):
            print(
                "[任务注册] 已恢复上次未终态注册事务："
                f"{recovered.get('previous_phase')} → restored"
                f"（{recovered.get('tasks')} 个业务任务）"
            )
        else:
            print(f"[任务注册] 无需恢复（phase={recovered.get('phase')}）")
        return EXIT_OK

    intent: str | None = None
    registered_manifest_matches = True
    if not args.unregister:
        signature = registration_signature(env)
        if automatic:
            try:
                intent, _, registered_manifest_matches = _automatic_registration_intent(
                    env, signature
                )
                if launcher_intent and launcher_intent != intent:
                    raise RegistrationIntentCancelled("等待期间发行清单或登记身份已改变")
            except (OSError, ValueError, RegistrationIntentCancelled) as exc:
                print(f"[任务注册] 取消自动注册：{exc}", file=sys.stderr)
                print(REGISTRATION_CANCELLED_LINE)  # SCHED-02：启动器据此只告警、不重试
                return EXIT_REGISTRAR_FAILED
        os_verification_failed = False
        if (
            args.if_needed
            and registered_manifest_matches
            and is_registration_current(env.state_root, signature)
        ):
            if not registration_os_verification_due(env.state_root):
                print("[任务注册] 留痕与当前落点一致且 OS 核验未到期，跳过（--if-needed）")
                return EXIT_OK
            check = check_standard_registered()
            if check.ok:
                mark_registration_os_verified(env.state_root)
                print(
                    "[任务注册] 留痕与当前落点一致；定期 OS 事实核验通过 "
                    f"{check.expected}/{check.expected}，跳过（--if-needed）"
                )
                return EXIT_OK
            if check.operational_only:
                # SCH-01：物理任务被禁用只能由运维按物理名启用；全量重注册会原样延续
                # 禁用态并在盘后窗口打断池链，所以判红上报、不重注册、不记 OS 核验通过。
                print(
                    "[任务注册] ❌ 注册形态完整，但存在需运维处理的物理任务禁用（重注册不能修复，"
                    f"跳过重注册）：{check.describe_failure()}",
                    file=sys.stderr,
                )
                return EXIT_OK
            os_verification_failed = True
            reason = (
                f"verify_missing:{len(check.missing)}/{check.expected}"
                if check.missing
                else f"verify_failed:{check.failure_code}"
            )
            record_failed_attempt(env.state_root, reason=reason)
            if check.missing:
                print(
                    f"[任务注册] 旧留痕的 OS 事实核验缺少 {len(check.missing)}/{check.expected} 条，"
                    "进入全量重注册。",
                    file=sys.stderr,
                )
            else:
                print(
                    "[任务注册] 旧留痕的 OS 事实核验失败（任务存在，不是缺任务）："
                    f"{check.describe_failure()}；进入全量重注册。",
                    file=sys.stderr,
                )
        # SCHED-02：启动器有限重试轮（≤3 次、间隔 2 分钟）不受冷却窗约束 —— 冷却防的是
        # 「每次启动全量抖动」，不是同一次启动内首次失败后的有界重试。
        if args.if_needed and not os_verification_failed and not args.launcher_failure_retry:
            # 冷却窗（2026-10-01 G11 审计 P2 清偿）：T-09 fail-closed 的副作用是
            # 「持续性核验失败 ⇒ 永远写不出留痕」—— 没有这道闸，launcher 每次启动
            # 都会对 68 条任务逐条删+建（本模块注释里明说要避免的 schtasks 抖动）。
            # 窗内跳过 = 预期路径（rc=0）；人工排障绕过窗：不带 --if-needed 直接跑，
            # 或 --verify-registered 即时核验。
            attempt = read_failed_attempt(env.state_root)
            failed_at = attempt.get("failed_at") if attempt else None
            if isinstance(failed_at, (int, float)):
                age = time.time() - failed_at
                if 0 <= age < REGISTRATION_RETRY_COOLDOWN_SEC:
                    remain_h = (REGISTRATION_RETRY_COOLDOWN_SEC - age) / 3600.0
                    print(
                        f"[任务注册] 上次全量注册尝试失败（原因: "
                        f"{(attempt or {}).get('reason', '?')}），冷却窗内跳过重试"
                        f"（剩 {remain_h:.1f}h，--if-needed）；如需立即重试请去掉 --if-needed，"
                        "或用 --verify-registered 人工核验。",
                    )
                    if automatic:
                        # SCHED-02 审计 F1：冷却跳过不是本次真实失败，启动器据此不计失败、不重试。
                        print(REGISTRATION_COOLDOWN_LINE)
                    return EXIT_REGISTRAR_FAILED if automatic else EXIT_OK

    # ── 业务窗口守卫（SCH-07）──────────────────────────────────────────────
    # 活动事实核验、暂停派发器和叶子围栏都必须晚于窗口判定。
    # 注销属显式停机（MSI 卸载），不受此限；拒绝时不写失败冷却留痕，窗口外下次启动照常重试。
    if not args.unregister:
        env_reason = env_force_reason()
        window_scope.enter_context(
            force_in_window()
            if args.force_in_window
            else force_in_window(env_reason is not None, source=FORCE_ENV, reason=env_reason or "")
        )
        try:
            require_outside_business_window(
                env.state_root, action="客户机计划任务注册/安装", allow_override=not automatic
            )
        except RegistrationWindowRefused as exc:
            print(f"[任务注册] ❌ {exc}", file=sys.stderr)
            if intent is not None:
                print(REGISTRATION_INTENT_PREFIX + intent)
            return EXIT_IN_BUSINESS_WINDOW

    # ── 上次未终态注册事务恢复（2026-11-29）──────────────────────────────
    # 必须早于 registration_update() 抢锁：partial_failed_stopped 的残锁
    # 属主判活要求 journal 已是终态，先恢复成 restored 才能解锁；否则首启
    # 自动注册永远以「登记事务日志缺少完整提交、恢复或注销终态」失败。
    # 注销属显式停机，恢复会短暂拉起派发器，故只对注册路径自动恢复。
    if not args.unregister:
        # 同上：嵌入解释器下 scripts/ 不在 sys.path，惰性 import 前必须自举。
        _ensure_scripts_on_path()
        from register_project_scheduler import recover_partial_registration

        try:
            recovered = recover_partial_registration(env.state_root)
        except RegistrationBusy as exc:
            print(f"[任务注册] 等待：{exc}", file=sys.stderr)
            if intent is not None:
                print(REGISTRATION_INTENT_PREFIX + intent)
            return EXIT_REGISTRATION_BUSY
        except (RuntimeError, OSError) as exc:
            print(
                f"[任务注册] ❌ 上次未终态注册事务恢复失败，拒绝继续：{exc}",
                file=sys.stderr,
            )
            _record_registration_failure(
                env,
                stage="recovery",
                detail=(
                    f"{type(exc).__name__}: {str(exc)[:500]} | "
                    f"{_registration_journal_detail(env.state_root)}"
                ),
                phase="partial_failed_stopped",
            )
            return EXIT_REGISTRAR_FAILED
        if recovered.get("recovered"):
            print(
                "[任务注册] 已恢复上次未终态注册事务："
                f"{recovered.get('previous_phase')} → restored"
                f"（{recovered.get('tasks')} 个业务任务）"
            )

    if not args.unregister and not automatic:
        try:
            business = query_running_registration_tasks()
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
            print(f"[任务注册] ❌ 业务任务活动事实不可核，拒绝进入注册：{exc}", file=sys.stderr)
            return EXIT_REGISTRAR_FAILED
        if business:
            _report_registration_busy(env, signature, business)
            return EXIT_REGISTRATION_BUSY

    if not automatic:
        try:
            _prepare_registration_directories(env)
        except OSError as exc:
            print(f"[任务注册] 状态落点不可建: {exc}", file=sys.stderr)
            return EXIT_USAGE

    # 关键次序：先把 4 个 env 落进 os.environ，**再**触发 import（run_registrars 内）。
    os.environ.update(task_env)
    from register_project_scheduler import (
        RegistrationPreflightRefused,
        log_root,
        record_registration_failure,
        registration_update,
    )

    journal = log_root() / "project_scheduler_update.json"
    journal_before = _read_bytes_or_none(journal)
    if intent is not None:
        transaction = registration_update(
            automatic_admission=lambda: _admit_automatic_registration(env, intent)
        )
    elif args.unregister:
        transaction = registration_update(unregister_tasks=expected_standard_task_names())
    else:
        transaction = registration_update()
    # 常驻守护不算业务批次（RESIDENT_TASK_NAMES），但它会持续占着任务槽；改写任务
    # 期间先停、结束后启回，避免「刚写完就被守护拉起的旧实例」与升级后的新落点打架。
    # 启回登记为 window_scope 的退出回调：LIFO 保证它在注册事务退出（提交/恢复）之后
    # 才执行，且事务入口失败、注册批抛异常、早退返回都经同一出口启回，只启回本次停下的。
    resident_stopped: list[str] = []
    if not args.unregister:
        resident_stopped = stop_resident_tasks()
        if resident_stopped:
            window_scope.callback(_resume_resident_tasks, resident_stopped)
            print("[任务注册] 已暂停常驻守护：" + "、".join(resident_stopped))
    try:
        # 活动核验后跨进业务窗口时，事务入口再次拒绝，派发器尚未被停。
        entered = window_scope.enter_context(transaction)
    except RegistrationPreflightRefused as exc:
        # 可写性预检在暂停/改写任何任务之前拒绝：旧派发器与业务任务原状运行，
        # 不写 journal、不进 partial_failed_stopped（2026-11-30 首启停摆现场）。
        print(f"[任务注册] ❌ 可写性预检拒绝本轮注册：{exc}", file=sys.stderr)
        print(
            "[任务注册] 业务任务未暂停、未改写，旧派发器保持原状运行；"
            "常驻守护将于退出时启回（如本次曾暂停）；"
            "本轮不写失败冷却留痕，修好权限后下次启动会重试。",
            file=sys.stderr,
        )
        if intent is not None:
            print(REGISTRATION_INTENT_PREFIX + intent)
        return EXIT_REGISTRAR_FAILED
    except RegistrationWindowRefused as exc:
        if intent is not None:
            print(f"[任务注册] ❌ {exc}", file=sys.stderr)
            print(REGISTRATION_INTENT_PREFIX + intent)
            return EXIT_IN_BUSINESS_WINDOW
        print(f"[任务注册] ❌ 活动核验后进入业务窗口，注册事务未开始：{exc}", file=sys.stderr)
        print(
            "[任务注册] 派发器、业务任务和动作文件未改动。请在窗口外重试，"
            f"或沿原显式授权加 {FORCE_FLAG}。",
            file=sys.stderr,
        )
        return EXIT_IN_BUSINESS_WINDOW
    except RegistrationBusy as exc:
        print(f"[任务注册] 等待：{exc}", file=sys.stderr)
        if intent is not None:
            print(REGISTRATION_INTENT_PREFIX + intent)
        return EXIT_REGISTRATION_BUSY
    except RegistrationIntentCancelled as exc:
        print(f"[任务注册] 取消自动注册：{exc}", file=sys.stderr)
        print(REGISTRATION_CANCELLED_LINE)
        return EXIT_REGISTRAR_FAILED
    except RuntimeError as exc:
        # 首次核验后才启动的业务叶子由锁内围栏拒绝；PowerShell 诊断文本不可靠，
        # 只认本进程写下的完整恢复终态，再按只读活动事实转为可续办忙态。
        _record_registration_failure(
            env,
            stage="transaction",
            detail=f"{type(exc).__name__}: {str(exc)[:500]} | {_registration_journal_detail(env.state_root)}",
        )
        if intent is not None or args.unregister:
            raise
        late = _late_business_after_restore(journal, journal_before)
        if not late:
            raise
        _report_registration_busy(env, signature, late)
        return EXIT_REGISTRATION_BUSY
    # 事务已由 window_scope 持有（随 main 返回退出，等价于原 with 块末尾退出）。
    with contextlib.nullcontext(entered) as update:
        argv_passed: tuple[str, ...] = ("--unregister",) if args.unregister else ()
        print(
            f"[任务注册] 驱动 {len(STANDARD_REGISTRARS)} 个 standard 注册器（{'注销' if args.unregister else '注册'}）"
        )
        try:
            results, failed = run_registration_batch(
                argv_passed,
                task_env=task_env,
                timeout_sec=args.timeout_sec,
                unregister=args.unregister,
                update=update,
            )
        except Exception as exc:
            _record_registration_failure(
                env,
                stage="registration",
                detail=(
                    f"{type(exc).__name__}: {str(exc)[:500]} | "
                    f"{_registration_journal_detail(env.state_root)}"
                ),
            )
            raise
        for name, code in failed:
            print(f"[任务注册] 失败: {name} → {code}", file=sys.stderr)
        if args.unregister:
            if failed:
                # 部分注销失败 ⇒ **保留留痕**（2026-10-01 G11 审计 P2 清偿）：此时若删留痕，
                # 下次 launcher 启动 --if-needed 判「未注册」⇒ 整批复活刚被注销掉的任务，
                # 直接推翻运维的注销意图。留痕保留 = 跳过重注册；残余任务由人工重跑
                # --unregister 清（rc=1 已点名失败项）。
                print(
                    "[任务注册] 注销存在失败项，保留留痕（防下次启动整批复活）；"
                    "请按上方失败清单排查后重跑 --unregister 直至全部成功。",
                    file=sys.stderr,
                )
            else:
                # 全部注销成功：落点已无任务，删留痕以免下次启动误判「已注册」。
                from register_project_scheduler import track_registration_file
                from project_scheduler import RECEIPT_NAME

                track_registration_file(marker_path(env.state_root))
                marker_path(env.state_root).unlink(missing_ok=True)
                (env.state_root / RECEIPT_NAME).unlink(missing_ok=True)
        elif not failed:
            # T-09：**先核对、后留痕**。留痕是「已注册」的凭据，不能在缺少 OS 事实支撑时写下。
            # 查询不可得时同样不写（fail-closed；宁可下次再核，也不写假凭据）。
            check = check_standard_registered()
            if check.operational_only:
                # SCH-01：形态已完整，留痕照写（否则每次启动都全量重注册）；禁用态判红上报。
                print(
                    "[任务注册] ❌ 注册形态完整，但存在需运维处理的物理任务禁用："
                    f"{check.describe_failure()}",
                    file=sys.stderr,
                )
            elif not check.ok:
                reason = (
                    f"verify_missing:{len(check.missing)}/{check.expected}"
                    if check.missing
                    else f"verify_failed:{check.failure_code}"
                )
                record_failed_attempt(env.state_root, reason=reason)
                record_registration_failure(
                    env.state_root,
                    stage="verify",
                    detail=(
                        f"{reason}; {check.describe_failure()}"
                        if check.failure_code is not None
                        else f"{reason}; missing={','.join(check.missing[:20])}"
                    ),
                )
                if check.missing:
                    print(
                        f"[任务注册] ❌ 注册完整性自校验未过：{len(check.missing)}/{check.expected} 条"
                        " standard 任务未在本机 schtasks 中查到（**留痕不写**，以防"
                        "「留痕说已注册而 OS 没有」= R9-A-1 同型）。",
                        file=sys.stderr,
                    )
                    for name, bat in missing_task_bat_details(check.missing, env.bat_dir):
                        print(f"  缺: {describe_missing_task_bat(name, bat)}", file=sys.stderr)
                if check.failure_code is not None:
                    print(
                        "[任务注册] ❌ 注册校验失败（**不是缺任务**，留痕不写）："
                        f"{check.describe_failure()}",
                        file=sys.stderr,
                    )
                print(
                    "[任务注册] 排查建议：① 注册器退出码是否被误读（本入口已逐条打印）；"
                    "② 是否受限账户（注册计划任务需管理员）；③ 是否被安全软件/组策略拦下；"
                    "④ 失败码以 VERIFY_/RECEIPT_ 开头表示校验自身失败或任务形态不符，"
                    "按码定位，不要一律当缺任务。",
                    file=sys.stderr,
                )
                return EXIT_REGISTRAR_FAILED
            write_registration_marker(env.state_root, registration_signature(env))
            clear_failed_attempt(env.state_root)
            verdict = (
                "注册形态完整（物理任务禁用待运维处理，见上方 ❌）"
                if check.operational_only
                else f"注册完整性自校验通过 {check.expected}/{check.expected}"
            )
            print(f"[任务注册] 全部成功；{verdict}；留痕已写 {marker_path(env.state_root)}")
        if failed and not args.unregister:
            # 注册器失败同样计入冷却窗（与 verify_missing 同一份失败留痕，原因互斥）。
            record_failed_attempt(
                env.state_root,
                reason="registrar_failed:" + ",".join(name for name, _ in failed),
            )
            _record_registration_failure(
                env,
                stage="registrars",
                detail="; ".join(f"{name} rc={code}" for name, code in failed),
            )
        update.success = not failed
        return EXIT_REGISTRAR_FAILED if failed else EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
