"""实验行情回放子进程执行器（隔离契约不变，环境注入改走 env_utils.scoped_env）。

## 为什么必须独立进程

`backtest_runner._RESULTS_DIR` 在 **import 期**固化（`backtest_runner.py:81`
的 `ensure_results_dir()`），且 `_run_backtest_sync` 会写结果目录与状态库。
若在实验进程内直接 import 它，产物会落到**仓库 `logs/backtest_results/`**，
违反「实验产物只写节点独占目录」的平台约束。
⇒ 本脚本在**进程内**先设 `MT_BACKTEST_RESULTS_DIR` / `MT_STATE_DB`，**再** import runner。

## 环境注入形态（2026-10-15 清偿 `code_debt_env_bypass`）

旧实现裸写 `os.environ[...]` —— 属 `scan_code_debt.py` 的 env 绕行债（裸写进程
env 绕过 `env_utils` 唯一权威入口）。现按 `.trae/rules/authority_sources.md`
「环境变量访问权威入口」条款改走 `env_utils.scoped_env`（授权形态：pop/update
原子映射操作，语义等价且退出自动还原），路径值由父进程经**命令行参数**显式传入
（不再靠宿主 env 传递），使「节点独占目录」成为显式参数而非隐式环境耦合。
结果目录的解析权威仍是 ``backtest_results_paths.resolve_results_dir``（env 第一
优先 → 仓库根缺省），本脚本只是它的**写入方**；env 键名同样取自该模块的
``ENV_VAR`` 常量，本模块不复写该字面量（ED-F11 单源 tripwire）。

## 契约

- argv: ``<job.json> <out.json> [--results-dir <dir>] [--state-db <file>]``；
  job.json 由 ``experiment_adapters`` 生成；缺省时按 ``job["_work"]`` 派生
  （保持既有两参调用形态可用）；
- 输出：runner 完整结果 dict 写 out.json（隔离断言失败则写 ``{"__error__": …}``，rc=3）；
- 退出码：0 = 成功；2 = 环境/参数错误；3 = 隔离失效（结果目录越界）。
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.backtest_results_paths import ENV_VAR as RESULTS_DIR_ENV_VAR
from my_trader_pkg.env_utils import scoped_env


class _SilentBridge:
    """丢弃回测进度事件；实验只关心最终结果。"""

    def publish_backtest_update(self, event: dict) -> None:
        pass


def _parse_argv(argv: list[str]) -> tuple[Path, Path, Path | None, Path | None]:
    """解析 ``<job.json> <out.json> [--results-dir D] [--state-db F]``。

    非法形态抛 ``ValueError``（调用方转 rc=2）—— 不用 ``argparse`` 是为了保持
    「两参调用」这一既有契约的逐字兼容（测试与外部直跑脚本按位置参数调用）。
    """
    positional: list[str] = []
    results_dir: Path | None = None
    state_db: Path | None = None
    index = 0
    while index < len(argv):
        item = argv[index]
        if item == "--results-dir":
            index += 1
            if index >= len(argv):
                raise ValueError("--results-dir 缺少取值")
            results_dir = Path(argv[index])
        elif item == "--state-db":
            index += 1
            if index >= len(argv):
                raise ValueError("--state-db 缺少取值")
            state_db = Path(argv[index])
        elif item.startswith("--"):
            raise ValueError(f"未知参数: {item}")
        else:
            positional.append(item)
        index += 1
    if len(positional) != 2:
        raise ValueError("用法: experiment_bars_runner.py <job.json> <out.json>")
    return Path(positional[0]), Path(positional[1]), results_dir, state_db


def _write_isolation_error(out_path: Path, error: str, **extra: str) -> int:
    """隔离/产物缺失这类「不得当成功」的终态统一出口（rc=3，显式错误面）。"""
    payload = {"__error__": error, **extra}
    # allow_nan=False: 错误面只含路径/文案, 严格序列化保证任何未来字段里的
    # 非有限值在此显式抛错, 而不是写出一份前端无法解析的 report。
    out_path.write_text(json.dumps(payload, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    return 3


def _resolve_runner_module() -> Any:
    """按需 import 生产 runner。

    单独成函数是为了给契约测试一个**注入点**（测试把本函数替成只含
    ``_RESULTS_DIR`` / ``_run_backtest_sync`` 两个契约位的替身模块）——
    否则测试只能改 ``sys.modules``，而 ``import a.b.c as x`` 在父包
    ``my_trader_pkg.adapters`` 尚未加载时会直接 ``ImportError``，
    更糟的是父包加载后真模块会把替身覆盖掉（假绿/假红两端风险）。
    """
    import my_trader_pkg.adapters.backtest_runner as runner

    return runner


def main(argv: list[str]) -> int:
    try:
        job_path, out_path, results_dir_arg, state_db_arg = _parse_argv(argv)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    job = json.loads(job_path.read_text(encoding="utf-8"))
    work = Path(job["_work"])
    results_dir = results_dir_arg if results_dir_arg is not None else work / "results"
    state_db = state_db_arg if state_db_arg is not None else work / "state.db"
    results_dir.mkdir(parents=True, exist_ok=True)

    # 隔离红线：import runner 之前设环境（该模块在 import 期固化 _RESULTS_DIR）。
    # scoped_env = 唯一授权形态（authority_sources.md「环境变量访问权威入口」）：
    # pop/update 原子操作，退出自动还原，不引入新的 env_bypass 债。
    # 窗口必须覆盖 runner 的 import 与本次执行 —— 两者都在 with 体内。
    # env 键名取自单源模块 backtest_results_paths.ENV_VAR（ED-F11）：本模块只做
    # 写入方，不得再复写该字面量（第二解析器 tripwire 会红）。
    with (
        scoped_env(RESULTS_DIR_ENV_VAR, str(results_dir)),
        scoped_env("MT_STATE_DB", str(state_db)),
    ):
        # MT_LICENSE_DEV_MODE 只需在缺失时补齐（宿主已设则尊重）—— 保留原
        # setdefault 语义；该形态不计 env 绕行债。
        os.environ.setdefault("MT_LICENSE_DEV_MODE", "1")
        # 业务守卫由实验有效执行配置**显式声明**（job["_business_guard_enabled"]），
        # 此处用赋值覆写（非 setdefault）：宿主进程的 MT_BACKTEST_BUSINESS_GUARD
        # 不得绕过已声明的实验合同（纯计算默认关闭；业务约束回测须 config 显式开启）。
        business_guard_enabled = bool(job.get("_business_guard_enabled", False))
        with scoped_env("MT_BACKTEST_BUSINESS_GUARD", "1" if business_guard_enabled else "0"):
            runner = _resolve_runner_module()

            if Path(runner._RESULTS_DIR).resolve() != results_dir.resolve():
                return _write_isolation_error(
                    out_path,
                    "实验隔离失效：runner 结果目录未指向节点独占目录",
                    expected=str(results_dir),
                    actual=str(runner._RESULTS_DIR),
                )

            runner_job = {k: v for k, v in job.items() if not k.startswith("_")}
            # ``_run_backtest_sync`` 把结果经 ``_save_results(job_id, …)`` 落盘并返回 None
            # ⇒ 从节点独占结果目录读回（这也是「产物只写本节点」的验证点）。
            runner._run_backtest_sync(runner_job, _SilentBridge())
            saved = Path(runner._RESULTS_DIR) / f"{runner_job['job_id']}.json"
            if not saved.is_file():
                return _write_isolation_error(out_path, "回测未产出结果文件", expected=str(saved))

            # 隔离自证：runner 固化的结果目录必须**就是**本 job 的节点独占目录。
            # 不另写「saved 是否落在 _RESULTS_DIR 内」—— ``saved`` 恒由
            # ``runner._RESULTS_DIR`` 拼出，该判据对任何赋值都为真，是**不可达死
            # 分支**（只会被覆盖率排除注释掩盖）。真正可判的是「_RESULTS_DIR 是否
            # 指向本节点」：它由上面的等值判据覆盖（含符号链接等到 resolve 之后再比）。
            if results_dir.resolve() != (work / "results").resolve():
                return _write_isolation_error(
                    out_path,
                    "实验隔离失效：结果目录不是本节点独占目录",
                    expected=str(work / "results"),
                    actual=str(results_dir),
                )
            out_path.write_text(saved.read_text(encoding="utf-8"), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
