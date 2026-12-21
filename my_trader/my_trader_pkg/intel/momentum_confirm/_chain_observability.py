"""池链可观测性面：卡死自证看门狗 + 分段心跳落盘（2026-09-26 从 `pool_chain.py` 抽出）。

为什么独立成模块（根因，非审美）
--------------------------------
棘轮 `python_large_files` 以 **>1000 行** 为大文件阈值，而 `pool_chain.py` 实测 1012 行，
**超阈 12 行**。本次**不做「删注释凑行数」**（那是绕过棘轮而非拆分），而是把
**一个连贯职责**整块搬走：卡死自证（`stall_watchdog` / `stage_warn_secs`）与
心跳落盘（`_write_json` / `_write_heartbeat`）。抽出后池链主线（primary → intermediate
→ advanced → series）只剩建池逻辑。

兼容面（零改调用点）
--------------------
`pool_chain` 仍**重导出**本模块的全部相关名（`stage_warn_secs` / `stall_watchdog` /
`_STAGE_WARN_SECS` / `_write_json` / `_write_heartbeat`）—— 既有测试
`tests/test_mc_pipeline_hang_observability_20260924.py` 经 `pool_chain.<name>` 访问，
故必须保持该入口。logger 名亦沿用 `intel.momentum_confirm.pool_chain`（日志过滤与
断言口径不变）。

`_stall_log_stream()` 的 ``Path(__file__).resolve().parents[3]`` 深度与本模块所在包目录
一致（与原文件同目录）⇒ 日志落点不变。

2026-09-30 追加：**段级心跳读侧**（`CHAIN_STAGES` / `chain_stage_path` /
`read_chain_stages` / `stale_chain_stages`）由 `pool_chain` 迁入本模块。
理由同 2026-09-26 那次：`pool_chain.py` 重新逼近棘轮 `python_large_files`（>1000 行）
阈值，而本次改动（初级池 1d 显式限窗 + 落盘撤回守卫）必须留在池链主线上；
按其**职责**而非行数选家 —— 这组读函数读的正是本模块 `_write_heartbeat` 写的
`mc_chain_{stage}.json`，属**写/读同一对**，分居两文件才是原本的错位。
`pool_chain` 侧保留同签名重导出（`web_monitor/routers/topology.py:119-120` 与
`tests/test_mc_chain_stage_heartbeat_20260925.py` 经 `pool_chain.<name>` 访问）。
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import logging
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.env_utils import env_str_raw
from my_trader_pkg.intel.momentum_confirm.config import McConfig

logger = logging.getLogger("intel.momentum_confirm.pool_chain")
# 卡死自证阈值 (秒): 超过该时长仍无进展 ⇒ 周期向 stderr 打卡栈。
# 2026-09-24 P0 实证: `chain` 09:20:04 启动后挂在 `xtdata.get_market_data_ex`
# 内 71 分钟, 期间 **零日志、零异常、exit code 未变** (计划任务自报
# SCHED_S_TASK_RUNNING) —— 凭错误日志与退出码完全无法定位, 只能靠外部
# py-spy 才拿到栈。faulthandler 在 C 层挂死时同样能打印线程栈, 故内建。
# 设 0 或负值可关闭; MC_CHAIN_STAGE_WARN_SECS 可覆盖。
_STAGE_WARN_SECS = 120.0


def stage_warn_secs() -> float:
    """卡死自证阈值: env ``MC_CHAIN_STAGE_WARN_SECS`` 优先, 非法值回落默认。"""
    # 经 ``env_str_raw`` 读（`env_utils` 的**直读白名单**）：本模块是 2026-09-26 从
    # `pool_chain` 抽出的新文件，`code_debt_env_bypass` 按文件配额（新文件 allowed=0），
    # 直接 ``os.environ`` 会把存量读数变成「新文件新增违规」。语义不变（内部已 strip）。
    raw = env_str_raw("MC_CHAIN_STAGE_WARN_SECS").strip()
    if not raw:
        return _STAGE_WARN_SECS
    try:
        return float(raw)
    except ValueError:
        logger.warning("MC_CHAIN_STAGE_WARN_SECS 非法 (%r), 用默认 %s", raw, _STAGE_WARN_SECS)
        return _STAGE_WARN_SECS


def _stall_log_stream() -> Any:
    """卡死自证输出流: pythonw 下 ``sys.stderr`` 可能为 None ⇒ 退到日志文件。

    计划任务以 pythonw 运行且 stderr 已 2>> 重定向到 mc_pipeline_error.log,
    故正常路径下 ``sys.stderr`` 有值; 无控制台且未重定向时退到
    ``logs/mc_pool_chain_stall.log``, 保证证据必定落地而非静默丢弃。
    """
    if sys.stderr is not None:
        return sys.stderr
    log_dir = runtime_log_dir(root=Path(__file__).resolve().parents[3])
    log_dir.mkdir(parents=True, exist_ok=True)
    return (log_dir / "mc_pool_chain_stall.log").open("a", encoding="utf-8")


@contextlib.contextmanager
def stall_watchdog() -> Iterator[None]:
    """进入后若超过阈值仍无进展, 周期打卡栈 (不终止进程, 仅留证)。

    见 ``_STAGE_WARN_SECS`` 的事故说明。退出时务必取消, 否则定时器会
    在进程后续阶段继续触发、污染日志。
    """
    secs = stage_warn_secs()
    if secs <= 0:
        yield
        return
    import faulthandler

    try:
        faulthandler.dump_traceback_later(secs, repeat=True, file=_stall_log_stream(), exit=False)
    except (OSError, RuntimeError, ValueError):
        logger.warning("卡死自证装载失败 (继续执行)", exc_info=True)
        yield
        return
    logger.info("卡死自证已装载: %.0fs 无进展即打卡栈 (MC_CHAIN_STAGE_WARN_SECS=0 可关)", secs)
    try:
        yield
    finally:
        try:
            faulthandler.cancel_dump_traceback_later()
        except (OSError, RuntimeError, ValueError):
            logger.warning("卡死自证卸载失败 (忽略)", exc_info=True)


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    """委托子系统唯一原子落盘实现 (保留本名以免改动全部调用点)."""
    atomic_write_json(path, payload)


def _write_heartbeat(mc_cfg: McConfig, today: _dt.date, name: str, payload: dict[str, Any]) -> None:
    mc_cfg.heartbeat_dir.mkdir(parents=True, exist_ok=True)
    body = {
        "ts": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "date": today.isoformat(),
        **payload,
    }
    _write_json(mc_cfg.heartbeat_dir / f"mc_{name}.json", body)
    # ── P2-02（2026-09-24 平台总谱 · 分段心跳）────────────────────────────
    # 三段（primary / intermediate / advanced）原先对**同一** ``mc_chain.json``
    # 三次覆写 ⇒ 文件只留最后成功段，前段状态被覆盖丢失；两个消费方
    # （watchdog 只看 mtime、intel_batch_watchdog 只取顶层 ts/date）都**答不了
    # 「哪一段停摆」**。
    #
    # 修法（**最小面**）：rollup ``mc_chain.json`` **原样保留**（消费方与既有测试
    # 零破坏），另按段镜像一份 ``mc_chain_{stage}.json`` 供**段级判据**。
    # 见 ``read_chain_stages()`` / ``stale_chain_stages()``。
    stage = payload.get("stage")
    if name == "chain" and isinstance(stage, str) and stage:
        _write_json(mc_cfg.heartbeat_dir / f"mc_chain_{stage}.json", body)


# ---- 段级心跳读侧（2026-09-30 由 pool_chain 迁入，与上方写侧配对）-------------

#: 池链三段（与 `_chain` 的执行序一致；SPEC §3.4-2「初级/中级/高级各自独立文件」）。
CHAIN_STAGES: tuple[str, ...] = ("primary", "intermediate", "advanced")


def chain_stage_path(mc_cfg: McConfig, stage: str) -> Path:
    """段级心跳文件路径（``mc_chain_{stage}.json``）。"""
    return mc_cfg.heartbeat_dir / f"mc_chain_{stage}.json"


def read_chain_stages(
    mc_cfg: McConfig,
    today: _dt.date,
    *,
    now: _dt.datetime | None = None,
    stale_sec: float = 1800.0,
) -> dict[str, dict[str, Any]]:
    """**段级**心跳读数（P2-02）：逐段回答「有没有 / 新不新」。

    返回 ``{stage: {"present", "fresh", "age_sec", "date_ok", "stage_field"}}``；
    顶层另带 ``"__rollup__"`` 项给出 rollup 的 ``note``（如 ``not_trading_day``）——
    非交易日**不写段级文件**属预期，调用方据此把「非交易日」与「真缺段」分开。

    · ``date_ok``：文件 ``date`` 字段 == ``today``（**防用隔日残件冒充今日**）；
    · ``fresh``：``now - ts <= stale_sec``（ts 缺失/不可解析 ⇒ False，**fail-closed**）。
    """
    now = now or _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    out: dict[str, dict[str, Any]] = {}
    for stage in CHAIN_STAGES:
        path = chain_stage_path(mc_cfg, stage)
        row: dict[str, Any] = {
            "present": path.exists(),
            "fresh": False,
            "age_sec": None,
            "date_ok": False,
            "stage_field": None,
        }
        if row["present"]:
            try:
                data = json.loads(path.read_text("utf-8"))
            except (OSError, ValueError):
                data = {}
            row["stage_field"] = data.get("stage")
            row["date_ok"] = data.get("date") == today.isoformat()
            try:
                ts = _dt.datetime.fromisoformat(str(data.get("ts")))
                row["age_sec"] = (now - ts).total_seconds()
                row["fresh"] = row["age_sec"] <= stale_sec
            except (TypeError, ValueError):
                row["age_sec"] = None
        out[stage] = row
    rollup = mc_cfg.heartbeat_dir / "mc_chain.json"
    note = None
    if rollup.exists():
        try:
            note = json.loads(rollup.read_text("utf-8")).get("note")
        except (OSError, ValueError):
            note = None
    out["__rollup__"] = {"present": rollup.exists(), "note": note}
    return out


def stale_chain_stages(
    mc_cfg: McConfig,
    today: _dt.date,
    *,
    now: _dt.datetime | None = None,
    stale_sec: float = 1800.0,
) -> list[str]:
    """**段级陈旧可判**（P2-02 出口：段级陈旧可判）：返回「缺 或 陈旧 或 非今日」的段名。

    非交易日（rollup ``note == not_trading_day``）⇒ 返回空列表（当日本就不该有段级心跳，
    属预期而非缺失）—— 把「非交易日」与「真缺段」分开是**不做假告警**的关键。
    """
    rows = read_chain_stages(mc_cfg, today, now=now, stale_sec=stale_sec)
    if rows["__rollup__"]["note"] == "not_trading_day":
        return []
    return [
        stage for stage in CHAIN_STAGES if not (rows[stage]["fresh"] and rows[stage]["date_ok"])
    ]
