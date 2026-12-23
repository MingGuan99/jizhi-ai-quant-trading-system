"""日终券商对账计划任务注册 (R8-B-1, 2026-09-21).

背景（第八波平台缺口复核 R8-B-1，见
``docs/audit-archive/platform-gap-r8-20260921/``）:

- ``my_trader_pkg/tools/eod_reconcile.py`` **实现完整**（柜台成交/持仓/资产/盈亏
  三对口 + 差异 CRITICAL 告警 + 落 ``eod_drift_status.json`` 供次日启动闸消费），
  但其唯一自动触发器是 Linux 托管机房的 本机进程 timer（deploy 冻结区）。
- Windows MiniQMT 发行面此前**三处同缺**：
  ① ``configs/scheduled_tasks.toml`` 无条目；
  ② ``scripts/task_health_sentinel.py`` 无监控行；
  ③ 仓内无注册脚本（全仓 grep ``eod_reconcile`` 在 ``*.bat`` / register_* 零命中）。
  ⇒ 若实机未手工挂任务，**收盘后券商对账从不运行**；而
  ``reconciliation/eod_drift_gate.py`` 对「状态缺失/过期」按书面设计仅打
  WARNING 放行 ⇒ 资金安全防线整体静默失效。
  （与 lt/mt 九批 2026-09-11「实机已注册而 TOML/哨兵双缺 = 断档零告警」同型盲区。）

本注册器补齐 Windows 侧调度:

- 任务 ``mynautilustrader_eod_reconcile``，工作日 **15:25**
  （晚于 本机进程 侧 15:10 —— 给引擎 ``eod_dump_loop`` 收盘 dump 落盘留余量；
  且避开已占用的 15:20/15:21 paper EOD 恢复槽位，防同分钟抢资源）。
- bat 输出追加到 ``logs/eod_reconcile.log``（pythonw 无控制台，stdout 会丢）。
- 幂等: schtasks ``/f`` 覆盖同任务；注册晚于当日触发点则当日不跑、次日生效。

同 PR 三处同步（缺一即留盲区）:
1. 本注册器 + 生成的 bat；
2. ``configs/scheduled_tasks.toml`` 条目（CI-10 台账权威源）；
3. ``scripts/task_health_sentinel.py`` 分级表（断档告警）。
另登记 ``configs/scripts_registry.toml``（scripts-registry 门禁，R2 ``register_*.py`` 名称模式）。

用法: python scripts/register_eod_reconcile_task.py [--unregister]
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

# 自钉 UTF-8 stdio（仓库约定）: 「python -I script.py --help」会忽略 PYTHONUTF8 /
# PYTHONIOENCODING（isolated 模式），此时 stdout 取系统 ANSI 码页；本脚本的 argparse
# 帮助含中文 ⇒ cp1252 下 UnicodeEncodeError ⇒ rc=1（2026-11-22 L3 实测：
# tests/test_script_command_paths.py 两例红）。reconfigure 由脚本自身决定，-I 也生效。
for _stream in (sys.stdout, sys.stderr):
    _reconfigure = getattr(_stream, "reconfigure", None)
    if callable(_reconfigure):
        _reconfigure(encoding="utf-8", errors="replace")

if __package__ in (None, ""):
    # 直接运行与包导入共用应用根，禁止依赖测试夹具插入脚本目录。
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts._task_register_guard import ensure_primary_tree, warn_if_trigger_passed
from scripts.register_common import (
    write_task_file,
    action_only_command,
    bat_dir,
    log_root,
    unregister_task_if_present,
)

# Windows 上「无控制台宿主启动控制台程序」必须带 CREATE_NO_WINDOW（否则弹出可见控制台窗口）:
_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

_ROOT = Path(__file__).resolve().parents[1]  # my_trader
# bat 落 scripts/intel_tasks/ —— 全仓注册器（ebb/momentum_confirm/stack/quote_latency/
# mc_evidence/...）共用的唯一 bat 目录（该目录 .gitignore:153，机器本地生成，不入库）。
# bat 落点改道（R9-A-1）：安装态 _ROOT 在 Program Files 里**只读**，写 bat 必失败。
# 走 register_common.bat_dir()（缺省 = _ROOT/scripts/intel_tasks，开发机行为不变；
# 客户机由 MT_TASK_BAT_DIR 指到可写用户目录）。_VBS 只读执行、不写，故无需改道。
_TASKS_DIR = bat_dir(_ROOT)
_VBS = _ROOT / "scripts" / "run_hidden.vbs"
_SCHTASKS_TIMEOUT = 30.0  # schtasks 墙钟上限（无超时会让注册脚本无限期挂住）

_TASK = "mynautilustrader_eod_reconcile"
_START = "15:25"
_BAT_NAME = "eod_reconcile.bat"
_LOG_NAME = "eod_reconcile.log"


def _bat_header() -> str:
    """公共 bat 头单源: register_common.bat_head（清代理 + PYTHONUTF8 + PYTHONPATH）。"""
    from scripts.register_common import bat_head

    return bat_head(_ROOT)


def _pythonw() -> str:
    """同口径委托 register_common.pythonw（AR-02/R11 收敛单源）。"""
    from scripts.register_common import pythonw

    return pythonw()


_BAT_TEMPLATE = """@echo off
rem eod_reconcile 任务 (自动生成, 勿手改; 重新生成: register_eod_reconcile_task.py)
if not exist "%(logroot)s\\logs" mkdir "%(logroot)s\\logs"
"%(pyw)s" -m my_trader_pkg.tools.eod_reconcile >> "%(logroot)s\\logs\\%(log)s" 2>&1
"""


def _write_bat() -> Path:

    _TASKS_DIR.mkdir(parents=True, exist_ok=True)
    body = _bat_header() + _BAT_TEMPLATE % {
        "root": str(_ROOT).replace("/", "\\"),
        "logroot": str(log_root(_ROOT)).replace("/", "\\"),
        "pyw": _pythonw().replace("/", "\\"),
        "log": _LOG_NAME,
    }
    path = _TASKS_DIR / _BAT_NAME
    write_task_file(path, body.encode("gbk", errors="replace"))
    print(f"写 bat: {path}")
    return path


def _register(bat: Path, st: str) -> int:
    warn_if_trigger_passed(st)
    cmd = [
        "schtasks",
        "/create",
        "/f",
        "/tn",
        _TASK,
        "/tr",
        f'"wscript.exe" "{_VBS}" "{bat}"',
        "/sc",
        "weekly",
        "/d",
        "MON,TUE,WED,THU,FRI",
        "/st",
        st,
    ]
    try:
        with action_only_command(cmd) as command:
            r = subprocess.run(  # nosec B607 —— schtasks 系统命令
                command,
                capture_output=True,
                timeout=_SCHTASKS_TIMEOUT,
                creationflags=_NO_WINDOW,
            )
    except (subprocess.TimeoutExpired, OSError) as e:
        print(f"[FAIL] {_TASK}: schtasks 失败/超时 {e!r}")
        return 1
    if r.returncode != 0:
        # bytes + GBK 手解（免疫中文 Windows GBK 输出；text=True 无显式编码会在
        # UTF-8 locale 下让 reader 线程崩 → 输出 None，见 win-subprocess 踩坑族）
        msg = (r.stderr or b"").decode("gbk", errors="replace").strip() or (r.stdout or b"").decode(
            "gbk", errors="replace"
        ).strip()
        print(f"[FAIL] {_TASK}: {msg}")
        return 1
    print(f"[OK] {_TASK} → 工作日 {st} (wscript 隐藏: {bat.name})")
    return 0


def register() -> int:
    ensure_primary_tree(_ROOT)
    bat = _write_bat()
    rc = _register(bat, _START)
    if rc == 0:
        # 24h 审计清偿（2026-09-22，F-H-03）：验收口径必须与实际注册时刻一致
        # （_START = "15:25"）—— 修前打印 15:20，验收者按 15:20 查运行记录会
        # 查无此运行、误判注册失效。
        print(f"验收口径: 交易日 {_START} 自动跑 python -m my_trader_pkg.tools.eod_reconcile;")
        print(f"  ① 日志 logs/{_LOG_NAME} 当日有时间戳；")
        print("  ② 当日对账报告落 eod.report_dir；")
        print("  ③ eod_drift_status.json 时间戳刷新为当日（次日启动闸据此判定）。")
        print("  复核: schtasks /query /tn " + _TASK)
    return rc


def unregister() -> int:
    return unregister_task_if_present(_TASK, timeout=_SCHTASKS_TIMEOUT, run=subprocess.run)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="日终券商对账计划任务注册 (R8-B-1)")
    parser.add_argument("--unregister", action="store_true", help="删除任务")
    args = parser.parse_args(argv)
    if not args.unregister:
        ensure_primary_tree(_ROOT)
    from register_project_scheduler import run_with_refresh

    return run_with_refresh(unregister if args.unregister else register)


if __name__ == "__main__":
    sys.exit(main())
