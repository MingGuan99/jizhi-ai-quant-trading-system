"""开发版动能确认 xtdata 调用的子进程隔离。

2026-09-24 P0 实证: ``chain`` 09:20:04 启动后挂在 ``xtdata.get_market_data_ex``
内 **71 分钟**, 期间零日志、零异常、exit code 不变 (计划任务自报 SCHED_S_TASK_RUNNING)。
``xtdata`` 是 C 扩展, 调用卡在 C 层等待 ⇒ 线程级超时 (``concurrent.futures`` /
``signal`` / ``faulthandler``) **都无法中断**它; faulthandler 只能**打印栈** (已是
#6221 的能力), 不能返回。Windows 下唯一可用的中断手段 = **进程级终止**。

设计要点
--------
1. **代理模式**: ``bounded_proxy(xtdata)`` 包装日线、证券列表和全推，其余属性
   原样直通 ⇒ 调用点零改动。**测试替身零影响**: 既有测试一律
   ``monkeypatch.setattr(pool_chain, "_load_xtdata", ...)`` 或直传 ``xtdata=``,
   从不执行本包装。
2. **一次调用一个子进程**: 串行、用完即退 ⇒ 无连接泄漏 (同一时刻最多 1 个临时
   连接); 代价是每批 import xtquant 的固定开销 (分档超时已为此留余量)。
3. **零文件 IO**: 请求经 stdin、结果经 stdout (哨兵 + pickle) —— **不落临时文件**。
   2026-09-25 实测本机 ``D:\\temp`` 的 ``unlink``/``rmtree`` 首次可达 **30s**
   (NTFS 卷级元数据争用), 而 mkdir/write/read ~0.00s ⇒ 用临时目录会让每批多付 30s
   (11 批 = 330s), 生产不可接受。
4. **超时 != 数据为空**: 抛 ``XtdataTimeout``, 让调用点按「数据不可得」处置
   (跳过本批 / 记降级), 而不是把空结果当成「市场真的没有行情」。
5. **排障回退**: 既有日线超时 <= 0 可直调。盘中全推和证券列表始终使用正预算。

分档超时的**实测依据** (2026-09-22/23 池文件时间线, ``data/intel/momentum_confirm/pools``):
``chain`` 09:20:0x 启动 -> ``mc_primary_*.json`` 落盘 09:22:14 ~ 09:23:05, 即
**primary 阶段 2~3 min / 11 批 ⇒ 单批正常 11~16 s** (最慢日 09-15 全阶段 10.4 min)。
取 60 s 约 4x 余量: 远大于正常抖动 (不误伤), 又远小于实测挂死 71 min (真挂死必被 kill)。
"""

from __future__ import annotations

import logging
import math
import os
import pickle
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.proc_util import (
    PopenOptions,
    close_job,
    create_kill_on_close_job,
    popen_in_job,
)
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.momentum_confirm.xtdata_worker import RESP_SENTINEL, call_xtdata

logger = logging.getLogger("intel.momentum_confirm.xtdata_bounded")

# my_trader_pkg 的父目录 (= 项目根, 含 pyproject.toml) —— 子进程以此为 cwd 才能 -m 到本包
_PKG_ROOT = Path(__file__).resolve().parents[3]

_WORKER_MODULE = "my_trader_pkg.intel.momentum_confirm.xtdata_worker"

#: 日线保留实测分档。盘中探活最多三次，单次 10 秒加重试间隔仍小于一分钟。
#: 同一窗口的全推批次共用一个 10 秒预算，留出收尸与快照发布时间。
_DEFAULT_TIMEOUTS: dict[str, float] = {
    "get_market_data_ex": 60.0,
    "get_full_tick": 10.0,
    "get_stock_list_in_sector": 10.0,
}
_LIVE_OPERATIONS = {"get_full_tick", "get_stock_list_in_sector"}

#: 未登记 op 的兜底超时 —— 宁可宽 (不误伤) 也不可无限等。
_FALLBACK_TIMEOUT = 120.0

_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


class XtdataTimeout(RuntimeError):
    """xtdata 调用超出分档超时 (实测形态为 C 层挂死) —— 调用点应按「数据不可得」处理。"""


class XtdataWorkerNoResult(XtdataTimeout):
    """子进程**未回结果**（Popen 启动失败 / 子进程未回哨兵）—— 非超时挂死形态。

    G3 审计 #6298 P2-2 (2026-09-28): 此前一律抛 ``XtdataTimeout``，环境类故障
    （xtquant import 失败、worker 脚本破损）被记成「挂死形态」喂给连续超时
    熔断计数，归因与计数语义失真。继承 ``XtdataTimeout`` ⇒ 既有调用点的
    ``except XtdataTimeout`` fail-closed 行为（跳批 + 熔断）逐字保持；新增
    本子类只为让日志/排障能按类型分流「真挂死」与「worker 未回结果」。

    ⚠ 实际分类（G3 合并后独立审计 2026-09-29 动态校正；原 docstring 归类失准）：
    本类**只**覆盖两条 —— ① ``Popen`` 启动失败（``except OSError``）；② 子进程
    退出但 stdout 无哨兵（子进程崩溃 / 被外部杀 / 解释器启动即失败）。而
    「worker 内异常」（含 ``from xtquant import xtdata`` 失败、SDK 参数错）与
    「结果不可 pickle」走 worker 的 ``ok=False`` 回写 ⇒ 父进程在
    :func:`_decode_payload` 抛 ``RuntimeError``，由调用点 generic ``except
    Exception`` 跳批（**不计入**连续超时熔断）。两类都 fail-closed，差别只在计数与归因。
    """


def timeout_for(op: str) -> float:
    """分档超时: ``MC_XTDATA_TIMEOUT_<OP大写>`` > ``MC_XTDATA_TIMEOUT_SECS`` > 内置分档。

    走 ``env_utils.env_str_raw``（仓内 env **唯一授权读取面**）而非 ``os.environ`` 直读：
    该 helper 的语义 = 只读进程环境 + 空值视作未设置，与本函数原 ``os.environ.get(k, "").strip()``
    **逐字等价**；同时不触发 ``code_debt_env_bypass`` 棘轮（该棘轮 per_file=locked，
    禁新增文件额度 —— repo-hygiene H5）。
    """
    for key in (f"MC_XTDATA_TIMEOUT_{op.upper()}", "MC_XTDATA_TIMEOUT_SECS"):
        raw = env_str_raw(key)
        if not raw:
            continue
        try:
            val = float(raw)
        except ValueError:
            logger.warning("%s=%r 非法, 忽略", key, raw)
            continue
        if math.isnan(val) or (val > 0 and not math.isfinite(val)):
            # G3 合并后独立审计 (2026-09-29) P2: ``inf`` / ``nan`` / ``1e400``(溢出成 inf)
            # 也能通过 ``float()`` —— 原实现只把 ValueError 当非法。放行后
            # ``communicate(timeout=inf|nan)`` 抛的是 ``OverflowError`` / ``ValueError``
            # （**不是** TimeoutExpired）⇒ 不进 kill 分支 ⇒ 子进程既不杀也不 wait，仍在
            # 跑**无界**的真实 ``get_market_data_ex``（P0 挂死形态在泄漏进程里复发，
            # 11 批最多累积 11 个孤儿）。与「非法值」同路：跳过本键、回落下一级
            # （op 专属 env → 通用 env → 内置分档）。
            # ⚠ ``-inf`` **刻意放行**：``val <= 0`` 是文档化的「排障直调逃生门」
            # （``call_bounded`` 里 ``limit <= 0`` ⇒ 进程内直调，不建子进程 ⇒ 无孤儿），
            # 本轮不改其语义（G3 合并后独立审计 D-4 复核确认）。
            logger.warning("%s=%r 非有限(>0), 忽略", key, raw)
            continue
        return val
    return _DEFAULT_TIMEOUTS.get(op, _FALLBACK_TIMEOUT)


def _live_timeout(op: str) -> float:
    """盘中操作禁用直调回退，非法或非正覆盖值走默认预算。"""
    limit = timeout_for(op)
    return limit if limit > 0 else _DEFAULT_TIMEOUTS[op]


def _kill(proc: subprocess.Popen, job: list[object] | None) -> None:
    """强杀子进程 (超时唯一可用手段); 已在退出则静默。"""
    close_job(job)
    try:
        proc.kill()
    except OSError:  # 已退出 / 句柄不可用
        return
    try:
        proc.wait(timeout=10)
    except (subprocess.TimeoutExpired, OSError):
        return


def _decode_payload(out: bytes, err: bytes, returncode: int, op: str) -> Any:
    """从 worker 的 stdout 里取回结果; 无结果一律 fail-closed 抛 ``XtdataWorkerNoResult``."""
    idx = (out or b"").rfind(RESP_SENTINEL)
    if idx < 0:
        tail = (err or b"")[-400:].decode("utf-8", "replace")
        raise XtdataWorkerNoResult(f"{op} 子进程未回结果 rc={returncode} stderr尾={tail!r}")
    payload: dict[str, Any] = pickle.loads(out[idx + len(RESP_SENTINEL) :])  # nosec B301 —— 字节由本模块自己的 worker 子进程经匿名管道回写, 非不可信输入
    if not payload.get("ok"):
        # 子进程内的真异常 (非挂死): 与超时**区分**, 交调用点的 except Exception 处置
        raise RuntimeError(f"{op} 子进程内失败: {payload.get('error')}")
    return payload.get("value")


def call_bounded(
    xtdata: Any,
    op: str,
    args: tuple[Any, ...] = (),
    kwargs: dict[str, Any] | None = None,
    *,
    timeout_s: float | None = None,
    deadline: float | None = None,
) -> Any:
    """在独立子进程中执行 ``xtdata.<op>(*args, **kwargs)``; 超时即 kill ⇒ ``XtdataTimeout``。

    ``timeout_s`` <= 0 ⇒ 直调原函数 (排障回退通道, 不进子进程)。
    盘中操作的绝对截止时间覆盖子进程启动、应答等待和应答解析。
    """
    t0 = time.monotonic()
    limit = timeout_for(op) if timeout_s is None else timeout_s
    if limit <= 0:
        return call_xtdata(xtdata, op, args, kwargs or {})
    if not math.isfinite(limit):
        # G3 合并后独立审计 (2026-09-29) P2（纵深防御）: 显式传入的非有限 ``timeout_s``
        # 不得直通 ``communicate`` —— 与 env 阀同型（见 ``timeout_for``）：抛的不是
        # TimeoutExpired ⇒ 不杀不收尸 ⇒ 子进程带无界调用变孤儿。归一到内置分档。
        logger.warning("%s timeout_s=%r 非有限, 回落内置分档", op, limit)
        limit = _DEFAULT_TIMEOUTS.get(op, _FALLBACK_TIMEOUT)

    if deadline is None and op in _LIVE_OPERATIONS:
        deadline = t0 + limit
    if deadline is not None and deadline <= t0:
        raise XtdataTimeout(f"{op} 启动前行情预算已用尽")

    req = pickle.dumps({"op": op, "args": args, "kwargs": kwargs or {}})
    cmd = [sys.executable, "-X", "faulthandler", "-m", _WORKER_MODULE]
    env = dict(os.environ)
    env["PYTHONUTF8"] = "1"
    env["PYTHONPATH"] = str(_PKG_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    options: PopenOptions = {
        "cwd": str(_PKG_ROOT),
        "env": env,
        "stdin": subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "creationflags": _NO_WINDOW,
    }
    job: list[object] | None = None
    try:
        try:
            if sys.platform == "win32" and op in _LIVE_OPERATIONS:
                # Windows venv 的解释器可经启动器再起真进程，挂起入 Job 后才允许运行。
                handle = create_kill_on_close_job()
                if handle is None:
                    raise OSError("行情工作进程无法建立 Job 归属")
                job = [handle]
                proc = popen_in_job(cmd, handle, **options)
            else:
                proc = subprocess.Popen(cmd, **options)
        except (OSError, RuntimeError) as exc:
            raise XtdataWorkerNoResult(f"{op} 子进程启动失败: {exc!r}") from exc
        remaining = limit if deadline is None else min(limit, max(0.0, deadline - time.monotonic()))
        if remaining <= 0:
            _kill(proc, job)
            raise XtdataTimeout(f"{op} 工作进程启动后行情预算已用尽")
        value = _read_worker_response(proc, req, op, remaining, job)
        if deadline is not None and time.monotonic() > deadline:
            raise XtdataTimeout(f"{op} 行情结果晚于预算截止时间")
    finally:
        close_job(job)
    logger.debug("%s 有界调用完成: %.2fs / 上限 %.0fs", op, time.monotonic() - t0, limit)
    return value


def _read_worker_response(
    proc: subprocess.Popen, req: bytes, op: str, limit: float, job: list[object] | None
) -> Any:
    try:
        out, err = proc.communicate(input=req, timeout=limit)
    except subprocess.TimeoutExpired as exc:
        # G3 审计 #6298 P2-1 (2026-09-28): kill 后补一次 communicate 收尸并把
        # stderr 尾并入异常消息 —— 此前超时分支丢弃全部输出，docstring 宣称的
        # 「C 层栈落 stderr 供留档」在真实挂死路径上不成立（TerminateProcess
        # 不给 faulthandler 运行机会，但解释器关闭期/守护线程的输出仍可能有用）。
        # ⚠ 取证校正（G3 合并后独立审计 2026-09-29 实机）：真挂死路径上
        # ``TimeoutExpired.stderr`` **恒为空**（CPython 在 wait 超时分支
        # ``raise TimeoutExpired(self.args, timeout)`` 不携带 output/stderr）
        # ⇒ **第二段收尸才是留档的唯一真实来源**，第一段仅作「平台/路径差异」的
        # 防御性保留（既有钉用桩伪造第一段，属桩自证，不代表真机形态）。
        _kill(proc, job)
        _err_parts: list[bytes] = [getattr(exc, "stderr", None) or b""]
        try:
            _rest_out, _rest_err = proc.communicate(timeout=5)
            _err_parts.append(_rest_err or b"")
        except Exception as harvest_err:  # 已被收尸 / 管道已关 —— 保底不丢首段
            logger.debug("%s kill 后二次收尸无新增输出 (首段 stderr 已在手): %r", op, harvest_err)
        tail = b"".join(_err_parts)[-400:].decode("utf-8", "replace")
        raise XtdataTimeout(
            f"{op} 超时 {limit:.0f}s (已 kill 子进程; 实测挂死形态, 非数据为空; stderr尾={tail!r})"
        ) from None
    return _decode_payload(out or b"", err or b"", proc.returncode or 0, op)


class _BoundedXtd:
    """xtdata 代理: 只把 :data:`_DEFAULT_TIMEOUTS` 里登记的 op 外包到子进程, 其余直通。"""

    def __init__(self, mod: Any) -> None:
        self._mod = mod

    def get_market_data_ex(
        self,
        fields: Any,
        symbols: Any,
        period: str = "1d",
        start_time: str = "",
        end_time: str = "",
        **kwargs: Any,
    ) -> Any:
        """有界版 ``get_market_data_ex`` (2026-09-24 实测挂死点)。

        G3 审计 #6298 P2-4 (2026-09-28): 补 ``**kwargs`` 透传 (``count`` /
        ``dividend_type`` / ``fill_data`` 等) —— 此前硬编码 5 参，后续调用点经
        代理传扩展参数会 TypeError，而同参数走 ``call_bounded`` 直调或 worker
        路径却合法（``read_daily_frames`` 全签名支持），三条路径参数面分叉。
        """
        return call_bounded(
            self._mod,
            "get_market_data_ex",
            (fields, symbols),
            {"period": period, "start_time": start_time, "end_time": end_time, **kwargs},
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._mod, name)

    def get_full_tick(self, code_list: list[str], *, deadline: float | None = None) -> Any:
        limit = _live_timeout("get_full_tick") if deadline is None else deadline - time.monotonic()
        if limit <= 0:
            raise XtdataTimeout("get_full_tick 窗口行情总预算已用尽")
        return call_bounded(
            self._mod, "get_full_tick", (code_list,), timeout_s=limit, deadline=deadline
        )

    def get_stock_list_in_sector(
        self, sector_name: str, real_timetag: int | str | None = None
    ) -> Any:
        args = (sector_name,) if real_timetag is None else (sector_name, real_timetag)
        return call_bounded(
            self._mod,
            "get_stock_list_in_sector",
            args,
            timeout_s=_live_timeout("get_stock_list_in_sector"),
        )


def load_full_ticks(xtdata: Any, codes: list[str], batch_size: int) -> dict[str, Any]:
    """读取一个窗口的全推行情。任一批失败即结束该窗口，避免把残缺批次发布为有效结论。"""
    deadline = time.monotonic() + _live_timeout("get_full_tick")
    ticks: dict[str, Any] = {}
    for index in range(0, len(codes), batch_size):
        batch = codes[index : index + batch_size]
        if isinstance(xtdata, _BoundedXtd):
            raw = xtdata.get_full_tick(batch, deadline=deadline)
        else:
            raw = xtdata.get_full_tick(batch)  # 调用方注入的离线替身
        ticks.update(raw or {})
    return ticks


def bounded_proxy(xtdata: Any) -> Any:
    """把真实 xtdata 包成有界代理 (幂等: 已是代理则原样返回)。"""
    if isinstance(xtdata, _BoundedXtd):
        return xtdata
    return _BoundedXtd(xtdata)


__all__ = [
    "XtdataTimeout",
    "XtdataWorkerNoResult",
    "bounded_proxy",
    "call_bounded",
    "load_full_ticks",
    "timeout_for",
]
