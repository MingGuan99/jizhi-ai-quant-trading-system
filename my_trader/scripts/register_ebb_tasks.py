"""退潮分歧日子系统计划任务注册 (工作日 09:35 盘中管线 + 15:05 对账).

生成 scripts/intel_tasks/*.bat (清代理 + PYTHONPATH + 显式 venv 解释器,
与 register_intel_scheduled_tasks.py 同款三件套机制) 并 schtasks 注册:

- mynautilustrader_ebb_early_scan 工作日 09:29 (2026-12-17 用户裁决: 9:35 选股太晚):
    intel.ebb.early_scan 单进程常驻到 09:33, 在 09:30:03/:06/:09/:12/:15/:30、
    09:31/09:32/09:33 九个时点各出一份独立初级池 (筛选条件同 rank_scan; 零模型零交易)
- mynautilustrader_ebb_pipeline  工作日 09:35:
    intel.ebb.rank_scan → intel.d2_confirm (D2 确认层, 失败不阻断) →
    (rank_scan 成功才) intel.ebb.quick_filter
    (quick_filter 内部: 中级池落盘 → ebb_gate 过闸 → admitted>0 拉
     --paper-real 专用仿真引擎; 每日都跑, 旗标只作日型标注;
     随后 intel.ebb.compare 与三级池盘中对比)
    D2 (策略库 SPEC §6.2-2, 2026-08-26 接线): rank_scan 后 quick_filter 前
    落 signals/d2_*.json, quick_filter fire-set 有 D2 只认 confirm 态;
    D2 失败只记日志不阻断 —— ebb 按「无 D2 文件回落 d15/d1 R5 原语义」降级.
- mynautilustrader_ebb_minute_loop 工作日 09:36:
    intel.ebb.minute_loop 回放 09:31-09:35 (此时 1m 根已齐; 每日都跑)
- mynautilustrader_ebb_reconcile 工作日 15:05:
    intel.ebb.reconcile 收盘对账日报 (空池日也出报告)
- mynautilustrader_ebb_stop      工作日 15:06:
    intel.ebb.launcher --stop 收盘回收引擎 (无实例幂等; 不回收则次日
    拉起被 pid 存活守卫恒拒 —— 2026-08-21 审计 H3)

三件套纪律 (background_jobs.md): 短命进程 + 心跳 (data/intel/heartbeat/
ebb_*.json) + 探停滞由既有 intel_batch_watchdog 覆盖范围外 (v1 先不扩
watchdog, 心跳文件可供人工/后续接入)。

用法: python scripts/register_ebb_tasks.py [--unregister]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from _task_register_guard import ensure_primary_tree, warn_if_trigger_passed
from register_common import write_task_file, action_only_command, bat_dir, log_root

# Windows 上「无控制台宿主启动控制台程序」必须带 CREATE_NO_WINDOW（否则弹出可见控制台窗口）:
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

_ROOT = Path(__file__).resolve().parents[1]  # my_trader
# bat 落点改道（R9-A-1）：安装态 _ROOT 在 Program Files 里**只读**，写 bat 必失败。
# 走 register_common.bat_dir()（缺省 = _ROOT/scripts/intel_tasks，开发机行为不变；
# 客户机由 MT_TASK_BAT_DIR 指到可写用户目录）。_VBS 只读执行、不写，故无需改道。
_TASKS_DIR = bat_dir(_ROOT)
_VBS = _ROOT / "scripts" / "run_hidden.vbs"


def _bat_header() -> str:
    """公共 bat 头单源 (AR-02/R11): register_common.bat_head —— 修一处坑传导全部批。"""
    from register_common import bat_head

    return bat_head(_ROOT)


def _render(template: str, params: dict) -> str:
    """bat = 公共头 + 模板体 (模板体只留批自身命令与批注)。"""
    return _bat_header() + (template % params)


# 20261004 用户裁决「双编排一步收敛」(B05-C02): bat 不再四段直跑, 改单入口
# 调模块 —— 四段顺序/D2 失败不阻断/rc 透传语义由 my_trader_pkg/intel/
# ebb_pipeline.py 承载; D2 状态对 (d2_confirm_status.log 的 D2-START/
# D2-EXIT 行, 2026-09-13 零落盘根因审计的「三种结局可辨」观测) 也随编排
# 由模块经 runtime_paths.log_dir 落盘, bat 不再内联 echo。
# stderr 合并为模块级单文件 (scheduled_tasks.toml 声明 <log_dir>/ebb_*_error.log
# 落盘口径不变); -X faulthandler 保留 (原生崩溃打栈到 stderr 日志, 2026-09-13
# 审计整改); mkdir 前置行必须保留 —— cmd 重定向在目标目录不存在时整条命令
# 拒绝执行 (见 register_intel_scheduled_tasks._stderr_extra_line 坑注)。
_PIPELINE_BAT = """@echo off
rem 退潮分歧日盘中管线 (自动生成, 勿手改; 重新生成: scripts/register_ebb_tasks.py)
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -X faulthandler -m my_trader_pkg.intel.ebb_pipeline %%* 2>>"%(logroot)s\\logs\\ebb_pipeline_error.log"
exit /b %%errorlevel%%
"""

_EARLY_SCAN_BAT = """@echo off
rem 退潮早盘分时点初级池 (自动生成, 勿手改; 重新生成: scripts/register_ebb_tasks.py)
rem 09:29 触发, 单进程常驻到 09:33: 九个时点各出一份独立初级池 (起晚错过的时点不补算)
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -X faulthandler -m my_trader_pkg.intel.ebb.early_scan 2>>"%(logroot)s\\logs\\ebb_early_scan_error.log"
exit /b %%errorlevel%%
"""

_RECONCILE_BAT = """@echo off
rem 退潮分歧日收盘对账 (自动生成, 勿手改; 重新生成: scripts/register_ebb_tasks.py)
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -m my_trader_pkg.intel.ebb.reconcile 2>>"%(logroot)s\\logs\\ebb_reconcile_error.log"
"""

_MINUTE_LOOP_BAT = """@echo off
rem 退潮分歧日逐分钟回放 (自动生成, 勿手改; 重新生成: scripts/register_ebb_tasks.py)
rem 09:36 触发: 09:31-09:35 的 1m 根已齐, 一次性回放五轮 (不是 09:31 实时滚动)
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -m my_trader_pkg.intel.ebb.minute_loop 2>>"%(logroot)s\\logs\\ebb_minute_loop_error.log"
"""

_STOP_BAT = """@echo off
rem 退潮分歧日收盘引擎回收 (自动生成, 勿手改; 重新生成: scripts/register_ebb_tasks.py)
rem 引擎无自停机制, 不回收则次日 09:35 拉起被 pid 存活守卫恒拒 (2026-08-21 审计 H3).
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -m my_trader_pkg.intel.ebb.launcher --stop 2>>"%(logroot)s\\logs\\ebb_stop_error.log"
"""


def _pythonw() -> str:
    """同口径委托 register_common.pythonw (AR-02/R11 收敛单源; 事故史见该处)."""
    from register_common import pythonw

    return pythonw()


def write_bats() -> dict[str, Path]:
    _TASKS_DIR.mkdir(parents=True, exist_ok=True)
    root = str(_ROOT).replace("/", "\\")

    logroot = str(log_root(_ROOT)).replace("/", "\\")
    pyw = _pythonw().replace("/", "\\")
    pipeline = _TASKS_DIR / "intel_ebb_pipeline.bat"
    write_task_file(
        pipeline,
        _render(_PIPELINE_BAT, {"root": root, "logroot": logroot, "pyw": pyw}),
        encoding="gbk",
        errors="replace",
    )
    early_scan = _TASKS_DIR / "intel_ebb_early_scan.bat"
    write_task_file(
        early_scan,
        _render(_EARLY_SCAN_BAT, {"root": root, "logroot": logroot, "pyw": pyw}),
        encoding="gbk",
        errors="replace",
    )
    reconcile = _TASKS_DIR / "intel_ebb_reconcile.bat"
    write_task_file(
        reconcile,
        _render(_RECONCILE_BAT, {"root": root, "logroot": logroot, "pyw": pyw}),
        encoding="gbk",
        errors="replace",
    )
    minute_loop = _TASKS_DIR / "intel_ebb_minute_loop.bat"
    write_task_file(
        minute_loop,
        _render(_MINUTE_LOOP_BAT, {"root": root, "logroot": logroot, "pyw": pyw}),
        encoding="gbk",
        errors="replace",
    )
    stop = _TASKS_DIR / "intel_ebb_stop.bat"
    write_task_file(
        stop,
        _render(_STOP_BAT, {"root": root, "logroot": logroot, "pyw": pyw}),
        encoding="gbk",
        errors="replace",
    )
    print(f"写 bat: {early_scan}")
    print(f"写 bat: {pipeline}")
    print(f"写 bat: {reconcile}")
    print(f"写 bat: {minute_loop}")
    print(f"写 bat: {stop}")
    return {
        "early_scan": early_scan,
        "pipeline": pipeline,
        "reconcile": reconcile,
        "minute_loop": minute_loop,
        "stop": stop,
    }


def _register(task: str, bat: Path, st: str) -> int:
    warn_if_trigger_passed(st)
    cmd = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        task,
        "/tr",
        f'"wscript.exe" "{_VBS}" "{bat}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        st,
    ]
    with action_only_command(cmd) as command:
        r = subprocess.run(
            command, capture_output=True, text=True, errors="replace", creationflags=_NO_WINDOW
        )  # nosec B607 —— schtasks 系统命令
    if r.returncode != 0:
        print(f"[FAIL] {task}: {r.stderr.strip() or r.stdout.strip()}")
        return 1
    print(f"[OK] {task} → 工作日 {st} (wscript 隐藏: {bat.name})")
    return 0


def register() -> int:
    ensure_primary_tree(_ROOT)
    bats = write_bats()
    rc = _register("mynautilustrader_ebb_early_scan", bats["early_scan"], "09:29")
    rc |= _register("mynautilustrader_ebb_pipeline", bats["pipeline"], "09:35")
    rc |= _register("mynautilustrader_ebb_minute_loop", bats["minute_loop"], "09:36")
    rc |= _register("mynautilustrader_ebb_reconcile", bats["reconcile"], "15:05")
    rc |= _register("mynautilustrader_ebb_stop", bats["stop"], "15:06")
    if rc == 0:
        print("验收口径: 每个交易日 09:34 前早盘九时点 ebb_primary_pool_<d>_t<HHMMSS>.json")
        print("与 early_scan_<d>.json 落盘 (错过时点记 missed 不补算);")
        print("09:45 前 mid_pool 落盘 (有旗标=退潮分歧日,")
        print("无旗标=日常盘中观察); admitted>0 则引擎拉起; compare_YYYYMMDD.json")
        print("与三级池对比落盘; 09:36 逐分钟回放落盘 minute_loop_YYYYMMDD.json;")
        print("15:10 前 report 含对比裁决; 15:06 引擎回收。")
    return rc


def unregister() -> None:
    for task in (
        "mynautilustrader_ebb_early_scan",
        "mynautilustrader_ebb_pipeline",
        "mynautilustrader_ebb_minute_loop",
        "mynautilustrader_ebb_reconcile",
        "mynautilustrader_ebb_stop",
    ):
        subprocess.run(  # nosec B607  schtasks 为 Windows 系统命令 (与 local_gate 同豁免)
            ["schtasks", "/delete", "/f", "/tn", task],
            capture_output=True,
            creationflags=_NO_WINDOW,
        )
    print("已删除全部 ebb 计划任务")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--unregister", action="store_true")
    args = parser.parse_args(argv)
    if not args.unregister:
        ensure_primary_tree(_ROOT)
    from register_project_scheduler import run_with_refresh

    return run_with_refresh(unregister if args.unregister else register)


if __name__ == "__main__":
    sys.exit(main())
