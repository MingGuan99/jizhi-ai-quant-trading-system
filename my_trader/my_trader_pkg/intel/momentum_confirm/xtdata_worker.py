"""xtdata 有界调用 worker (Tier 2-A) —— 由 xtdata_bounded.call_bounded 以子进程启动。

协议 (**零文件 IO**): 父进程经 **stdin** 送 ``{"op", "args", "kwargs"}`` 的 pickle;
本进程调用 ``xtdata.<op>`` 后把 ``RESP_SENTINEL + pickle({"ok", "value"|"error"})``
写 **stdout** 并 flush。

为什么不落临时文件
------------------
2026-09-25 实测本机 ``D:\\temp``: ``mkdir/write/read/replace`` 均 ~0.00s, 但 **首次
``unlink`` 30.05s**、``shutil.rmtree`` 30.12s (NTFS 卷级元数据争用)。原「临时目录 +
结果文件」实现每批要多付 30s (11 批 = 330s), 生产不可接受 ⇒ 改为纯管道。

**本进程的存活时间由父进程控制** —— 这是本方案存在的全部理由: 2026-09-24 P0 实证
``get_market_data_ex`` 在 C 层挂死 71 分钟, 线程级超时 (concurrent.futures /
signal / faulthandler) 均**无法中断** C 扩展; Windows 下唯一可用的中断手段是
**进程级终止**。父进程超时即 kill；``-X faulthandler`` 对**崩溃**（段错误 / 栈溢出）
能把 Python 线程栈落 stderr、并被父进程二次收尸留档，但对**挂死**不成立 ——
TerminateProcess 不给 faulthandler 运行机会（G3 合并后独立审计 2026-09-29 校正原
「C 层栈落 stderr 供留档」的强断言：真挂死路径上 ``TimeoutExpired.stderr`` 恒为空，
留档实际来自 kill 后的二次 communicate 收尸）。

模块级 import 仅标准库 —— 可被测试安全导入 (xtquant 在 run_once 内延迟导入)。
"""

from __future__ import annotations

import pickle
import sys
from typing import IO, Any, BinaryIO

#: 结果哨兵的**开头**标记 (rfind 定位 ⇒ 免疫 xtquant 往 stdout 的杂散打印)。
RESP_SENTINEL = b"\x1eMC_XTD_RESP\x1e"


def call_xtdata(xtdata: Any, op: str, args: tuple[Any, ...], kwargs: dict[str, Any]) -> Any:
    """有界子进程与显式直调共用相同行情语义，不在父进程越过超时边界读盘。"""
    period = kwargs.get("period", args[2] if len(args) > 2 else "1d")
    if op == "get_market_data_ex" and period == "1d":
        from my_trader_pkg.intel.daily_market_data import read_daily_frames

        return read_daily_frames(xtdata, *args, **kwargs)
    return getattr(xtdata, op)(*args, **kwargs)


def run_once(stdin: BinaryIO, stdout: IO[bytes]) -> int:
    """读 stdin 的一次调用请求, 把结果(或错误)以哨兵+pickle 写 stdout。恒返回 0。

    **绝不 raise**: 任何异常都必须变成 ``{"ok": False, "error": ...}`` 回写 —— 否则
    父进程只能看到「子进程退出但无结果」, 无法与「超时被 kill」区分, 而归因正是
    Tier 2 要修的东西。
    """
    try:
        payload: dict[str, Any] = pickle.loads(stdin.read())  # nosec B301 —— 请求由本模块父进程经 stdin 管道写入, 非不可信输入
        op = str(payload["op"])
        from my_trader_pkg.intel.xtquant_entry import prepare_xtquant_entry

        prepare_xtquant_entry()
        from xtquant import xtdata  # 延迟导入: 模块级保持零依赖

        value = call_xtdata(xtdata, op, payload.get("args", ()), payload.get("kwargs", {}))
        out: dict[str, Any] = {"ok": True, "value": value}
    except BaseException as e:  # 一切失败都要可归因, 不留「无结果」（BLE001 全局豁免）
        out = {"ok": False, "error": f"{type(e).__name__}: {e}"}
    # G3 审计 #6298 P2-2 (2026-09-28): 序列化本身也可能失败 (value 不可 pickle) ——
    # 此前 dumps 在 try 外, 失败 ⇒ 哨兵未写 + traceback 落 stderr + rc=1, 父进程
    # 把它误归因为「超时挂死」。降级回写错误对象, 保证哨兵恒在、可归因。
    try:
        blob = pickle.dumps(out)
    except BaseException as e:  # 错误对象是纯 str 字典, 恒可 pickle (此分支防御面)
        blob = pickle.dumps({"ok": False, "error": f"UnpicklableResult: {type(e).__name__}: {e}"})
    stdout.write(RESP_SENTINEL + blob)
    stdout.flush()
    return 0


def main(argv: list[str] | None = None) -> int:
    if argv is not None and len(argv) != 0:
        print("用法: python -m ...xtdata_worker  (请求经 stdin, 结果经 stdout)", file=sys.stderr)
        return 2
    return run_once(sys.stdin.buffer, sys.stdout.buffer)


if __name__ == "__main__":
    sys.exit(main())
