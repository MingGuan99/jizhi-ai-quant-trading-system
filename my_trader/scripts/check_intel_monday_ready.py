"""周一开盘前自检 — 计划任务 / bat PYTHONPATH / 竞价管线单入口.

不改注册状态, 只读核对. 08-20 事故: 裸 pythonw + 缺 site-packages →
自动档静默全灭. 本脚本把「任务在不在 / bat 环境齐不齐 / 管线 bat 是否
指向活模块入口」收成一次可重复的检查, 供周末或 08:00 前跑.

用法: python scripts/check_intel_monday_ready.py
退出码 0=全过, 1=有缺口.
"""

from __future__ import annotations
from typing import Any, Callable, TypedDict

import argparse
import os
import subprocess
import sys
import tomllib
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[1]

REQUIRED_TASKS = (
    "mynautilustrader_intel_afterclose",
    "mynautilustrader_intel_preopen",
    "mynautilustrader_intel_gate0910",
    "mynautilustrader_intel_preauction",
    "mynautilustrader_intel_reconcile",
    "mynautilustrader_intel_watchdog",
    "mynautilustrader_intel_live",
    "mynautilustrader_intel_auction",
    "mynautilustrader_intel_auction_pipeline",
    "mynautilustrader_paper_portfolio",
    "mynautilustrader_ebb_pipeline",
    "mynautilustrader_ebb_reconcile",
    "mynautilustrader_ebb_stop",
    "mynautilustrader_mc_pipeline",
    "mynautilustrader_mc_launch",
    "mynautilustrader_mc_series",
    "mynautilustrader_mc_report",
)

# MC 动能确认五户只服务开发版；客户发行包按 scheduled_tasks.toml 的
# edition=dev 规则裁掉。完整 REQUIRED_TASKS 仍作为开发版核对基线。
_DEV_ONLY_TASKS = frozenset(
    {
        "mynautilustrader_mc_pipeline",
        "mynautilustrader_mc_launch",
        "mynautilustrader_mc_series",
        "mynautilustrader_mc_report",
    }
)


def _task_editions(root: Path) -> dict[str, str]:
    """读取任务清单中的 edition；清单缺失或损坏时返回空映射。"""
    path = root / "configs" / "scheduled_tasks.toml"
    try:
        payload = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, tomllib.TOMLDecodeError):
        return {}
    tasks = payload.get("tasks")
    if not isinstance(tasks, dict):
        return {}
    return {
        str(name): str(spec.get("edition", "")).strip().lower()
        for name, spec in tasks.items()
        if isinstance(spec, dict)
    }


def _effective_required_tasks(root: Path, *, edition: str | None = None) -> tuple[str, ...]:
    """返回当前树应核对的任务，客户版自动跳过 dev-only MC 任务。"""
    requested = (edition or "").strip().lower()
    if not requested:
        requested = (
            "dev"
            if (root / "scripts" / "register_momentum_confirm_tasks.py").exists()
            else "customer"
        )
    if requested not in {"standard", "customer", "release"}:
        return REQUIRED_TASKS
    editions = _task_editions(root)
    dev_only = {name for name, value in editions.items() if value == "dev"} or set(_DEV_ONLY_TASKS)
    return tuple(name for name in REQUIRED_TASKS if name not in dev_only)


# 禁止清单纪律 (2026-09-21 补): 只列「已注销 **且** 注册权威表
# (configs/scheduled_tasks.toml) 也不再登记」的旧任务名。与注册表相交即让
# run_check 每周恒报 leftover_forbidden ⇒ 自检 exit=1 成为常态, 真缺口被
# 「狼来了」淹掉 (实证见下方移出记录的四周恒红)。
# 钉子: tests/test_intel_monday_ready.py::test_forbidden_tasks_never_conflict_with_registry
FORBIDDEN_TASKS = (
    "mynautilustrader_intel_d1",  # 已并入 auction_pipeline
    # mynautilustrader_dsh_midpool_review 于 2026-09-21 移出禁止清单: 本项按
    # 08-22 (#3875) 当时的「07:30 DSH 版已删除」事实登记, 而 08-26 A4 修正已把
    # 深审抽检挪到**盘后 17:30** 并以**同名任务重新注册** —— 现行权威注册器
    # dsh/register_midpool_review_task.py (docs/股票池系统模块清单_20260907.md §七),
    # scheduled_tasks.toml 与 task_health_sentinel._TIER_A 均在册, 实机工作日日跑
    # (dsh/dsh_midpool_review_*.log 连续, 心跳 midpool_review state=ok)。
    # 留着即「现行任务被判为残留」, 周一自检自 08-26 起恒红四周。
)

# 管线入口标记 (20261004 双编排一步收敛, F-33/F-34 消亡): bat 从五段直跑改
# 单入口调 my_trader_pkg.intel.auction_pipeline —— 五段顺序/断链语义改由模块
# 双面锁; 此处只核对「生成 bat 与注册器模板都指向活模块入口」。
_PIPELINE_ENTRY_MARKS = ("intel.auction_pipeline",)


def query_task(name: str, *, runner: Callable[..., Any] | None = None) -> bool:
    """计划任务是否存在. runner 注入便于测试 (返回 CompletedProcess)."""
    fn = runner or subprocess.run
    try:
        # 本处只读 returncode, 输出一概不消费 ⇒ 字节模式（不设 text/encoding）。
        # 不再用任一单编码硬解 schtasks 输出：编码随调用方控制台 CP 漂移
        # （os_tool_output_codec.md；2026-10-01 G11 审计清偿 #6142 残点），
        # 而只读 rc 的调用根本没有解码面——不给解码面即无解码错误面。
        r = fn(
            ["schtasks", "/query", "/tn", name],
            capture_output=True,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return getattr(r, "returncode", 1) == 0


def check_bat_env(text: str) -> list[str]:
    """bat 必须带清代理 + PYTHONPATH(含 site-packages)."""
    gaps: list[str] = []
    if "site-packages" not in text:
        gaps.append("PYTHONPATH 缺 .venv site-packages")
    if "HTTP_PROXY" not in text:
        gaps.append("未清 HTTP_PROXY")
    return gaps


def check_pipeline_template(text: str) -> list[str]:
    missing = [s for s in _PIPELINE_ENTRY_MARKS if s not in text]
    return [f"管线缺单入口 {s}" for s in missing]


def _generated_tasks_dir(root: Path) -> Path:
    """定位注册器实际写入的 bat 目录（开发树与客户安装树均适用）。"""
    raw = os.environ.get("MT_TASK_BAT_DIR", "").strip()
    if raw:
        return Path(raw)
    state = os.environ.get("MT_TASK_STATE_ROOT", "").strip()
    if state:
        return Path(state) / "scripts" / "intel_tasks"
    local_app_data = os.environ.get("LOCALAPPDATA", "").strip()
    if local_app_data:
        return Path(local_app_data) / "hx-terminal" / "scripts" / "intel_tasks"
    return root / "scripts" / "intel_tasks"


def check_register_templates(*, root: Path | None = None) -> list[str]:
    """核对注册脚本模板 (不依赖本机已生成 bat)."""
    base = root or _ROOT
    gaps: list[str] = []
    path = base / "scripts" / "register_intel_scheduled_tasks.py"
    if not path.exists():
        return ["缺少 register_intel_scheduled_tasks.py"]
    reg = path.read_text(encoding="utf-8")
    gaps.extend(check_pipeline_template(reg))
    # #4444 AR-02/R11: env 头 (清代理/PYTHONUTF8/PYTHONPATH 含 .venv site-packages)
    # 已收敛单源 register_common.bat_head —— 检查器跟权威搬家, 断言渲染真值
    # (头逻辑性丢 site-packages 也能红, 不再旁敲生成器源码文本)。
    try:
        scripts_dir = str(base / "scripts")
        inserted = scripts_dir not in sys.path
        if inserted:
            sys.path.insert(0, scripts_dir)
        try:
            if base.resolve() == _ROOT.resolve():
                from scripts import register_common as _rc
            elif (base / "scripts" / "register_common.py").is_file():
                import register_common as _rc  # type: ignore[import-not-found]
            else:
                from scripts import register_common as _rc
        finally:
            if inserted:
                sys.path.remove(scripts_dir)
        head = _rc.bat_head(base)
    except Exception as e:  # noqa: BLE001 —— 单源不可用本身即是缺口
        return [*gaps, f"register_common.bat_head 不可用: {e}"]
    if "site-packages" not in head:
        gaps.append("register_common.bat_head 缺 site-packages (8-20 事故二层根因回归)")
    return gaps


class IntelMondayReport(TypedDict):
    """intel 周一自检报告 —— bool 结论与 list[str] 缺口分列定型."""

    ok: bool
    missing_tasks: list[str]
    leftover_forbidden: list[str]
    bat_gaps: list[str]
    template_gaps: list[str]
    pipeline_bat_exists: bool


def run_check(
    *,
    runner: Callable[..., Any] | None = None,
    root: Path | None = None,
    edition: str | None = None,
) -> IntelMondayReport:
    """跑全套检查, 返回 {ok, missing_tasks, leftover_forbidden, bat_gaps, template_gaps}."""
    base = root or _ROOT
    required = _effective_required_tasks(base, edition=edition)
    missing = [n for n in required if not query_task(n, runner=runner)]
    leftover = [n for n in FORBIDDEN_TASKS if query_task(n, runner=runner)]
    bat_gaps: list[str] = []
    pipe = _generated_tasks_dir(base) / "intel_auction_pipeline.bat"
    if pipe.exists():
        txt = pipe.read_text(encoding="utf-8", errors="replace")
        bat_gaps.extend(f"pipeline.bat: {g}" for g in check_bat_env(txt))
        bat_gaps.extend(f"pipeline.bat: {g}" for g in check_pipeline_template(txt))
    template_gaps = check_register_templates(root=base)
    ok = not missing and not leftover and not bat_gaps and not template_gaps
    return {
        "ok": ok,
        "missing_tasks": missing,
        "leftover_forbidden": leftover,
        "bat_gaps": bat_gaps,
        "template_gaps": template_gaps,
        "pipeline_bat_exists": pipe.exists(),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="intel 周一开盘前自检")
    parser.add_argument(
        "--edition",
        choices=("dev", "standard", "customer"),
        default=None,
        help="任务口径；省略时按是否存在 MC 注册器自动判断",
    )
    args = parser.parse_args(argv)
    report = run_check(edition=args.edition)
    print("intel 周一开盘前自检")
    print(f"  管线 bat 已生成: {report['pipeline_bat_exists']}")
    if report["template_gaps"]:
        print("  [FAIL] 注册模板:")
        for g in report["template_gaps"]:
            print(f"    - {g}")
    if report["bat_gaps"]:
        print("  [FAIL] 已生成 bat:")
        for g in report["bat_gaps"]:
            print(f"    - {g}")
    if report["missing_tasks"]:
        print("  [FAIL] 缺计划任务:")
        for n in report["missing_tasks"]:
            print(f"    - {n}")
    if report["leftover_forbidden"]:
        print("  [FAIL] 应删除的旧任务仍在:")
        for n in report["leftover_forbidden"]:
            print(f"    - {n}")
    if report["ok"]:
        print("  [OK] 任务/模板/bat 均齐, 周一自动档可跑")
        return 0
    print("  处置: 主树跑对应 register_*.py (worktree 会 REFUSE)")
    return 1


if __name__ == "__main__":
    sys.exit(main())
