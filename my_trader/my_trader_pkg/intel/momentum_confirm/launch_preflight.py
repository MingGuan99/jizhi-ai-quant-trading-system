"""MC launcher 的拉起前 preflight 与引擎 dry-run 装配自检（launcher 拆分件）。

两个正交职责，都是**可观测性/自检**，都不改变引擎运行面：

1. **paper 运行面 preflight**（2026-11-12 用户裁决 #9836 / G5-b）：引擎
   ``run_hft_engine._run`` 对显式 ``--paper`` / ``--paper-real`` 运行面做显式
   fail-closed。该门不许现场绕过；本模块在**拉起前**静态识别它并给出显式阻断结果，
   避免「launch_* 已落盘 = 看起来拉起成功，引擎数秒后 exit 1，就绪心跳被最外层
   finally 清掉」的假象（2026-11-30 现场：采集侧把原因二次归因成「rc7 装配失败」）。

2. **dry-run 装配自检**（``--assembly-selfcheck``）：只验证引擎装配段
   ``TradingNode build OK`` 与 T-03 就绪心跳链路是否可用，**不**代表 paper/订单链
   可用；回执显式标 ``mode=dry-run`` / ``order_chain_unavailable=true``，禁止被当成
   MC 订单链证据（禁止用 dry-run 冒充 paper）。

从 ``launcher.py`` 拆出（该文件触达 ``python_large_files`` 1000 行阈值）；对
launcher 的依赖用函数级 import 打破循环导入。
"""

from __future__ import annotations

import contextlib
import datetime as _dt
import json
import logging
import os
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.intel.momentum_confirm.config import SERIES, McConfig

logger = logging.getLogger("intel.momentum_confirm.launch_preflight")

_MY_TRADER_ROOT = (
    Path(__file__).resolve().parents[3]
)  # my_trader_pkg/intel/momentum_confirm → my_trader
_IS_WINDOWS = os.name == "nt"

# ── paper 运行面 preflight（#9836 / G5-b）────────────────────────────────────
PAPER_RUN_FACE_REFUSAL_REASON = "paper_run_face_not_accepted"
#: 受审原文片段（与 `tests/e2e/heavy/harness/stack.py::PAPER_RUN_SURFACE_REFUSAL`
#: 同源）。用它做**静态契约探针**：引擎入口源码里仍有该 fail-closed ⇒ G5-b 未验收。
#: 为什么读源码而不是 import 引擎模块：import 会拉起 nautilus_trader/xtquant 全量
#: 依赖（启动慢且可能因缺包失败），而本判定只关心「受审门是否还在」这一件静态事实。
_PAPER_RUN_FACE_REFUSAL_MARKER = "rc7 paper 运行面显式 fail-closed"
_ENGINE_ENTRY_RELPATH = Path("my_trader_pkg") / "run_hft_engine.py"


def engine_entry_path() -> Path:
    """引擎入口源码路径（本泳道根相对推导，供 paper 运行面静态探针使用）。"""
    return _MY_TRADER_ROOT / _ENGINE_ENTRY_RELPATH


def _read_engine_entry_source(path: Path) -> str | Unknown:
    """读引擎入口源码；读失败 = ``Unknown``（≠「源码里没有受审门」）。

    三态口径：只有**真的读到**源码才能断言受审 fail-closed 是否还在；读不到时
    必须由调用方按未验收 fail-closed 处理，禁止把「读炸了」折叠成「已验收」。
    """
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        return Unknown(f"引擎入口不可读 {path}: {exc!r}")


def paper_run_face_accepted(entry: Path | None = None) -> bool:
    """引擎入口的 paper 运行面是否已验收（G5-b 完成）。

    **fail-closed 判向**：入口文件读不到 ⇒ 无法证明已验收 ⇒ 返回 False（阻断拉起）。
    只有源码里**不再存在**受审 fail-closed 原文时才返回 True —— 这样 G5-b 完成后
    删掉该 raise 即自动放行，不在 launcher 另立第二份「已验收」常量（禁双实现）。
    """
    path = entry if entry is not None else engine_entry_path()
    source = _read_engine_entry_source(path)
    if is_unknown(source):
        logger.error(
            "paper 运行面探针读不到引擎入口 %s: %s ⇒ 按未验收 fail-closed", path, source.reason
        )
        return False
    return _PAPER_RUN_FACE_REFUSAL_MARKER not in source


def paper_run_face_refusal(*, mode: str = "paper_real") -> dict[str, Any] | None:
    """拉起前 preflight：paper 运行面未验收时返回**显式阻断结果**，否则返回 None。

    阻断结果会写进 `heartbeat/mc_launch.json`（launched=false / blocked=true /
    mode+detail），并让 launcher 以非零退出码收口 —— 计划任务可见、采集回执可
    按 reason 分层归因，不再出现「launch 说成功、引擎 exit 1」的假象。
    """
    if paper_run_face_accepted():
        return None
    return {
        "launched": False,
        "reason": PAPER_RUN_FACE_REFUSAL_REASON,
        "accounts": [],
        "blocked": True,
        "mode": mode,
        "order_chain_available": False,
        "detail": (
            "MC 引擎运行面=paper_real 依赖 HFT/MC 入口的 paper 运行面，该面在原生 "
            "Strategy 提交守卫/位置帽/缓存成交观察验收前按 2026-11-12 用户裁决（#9836）"
            "显式 fail-closed ⇒ G5-b 未完成。此处**拉起前**阻断，不 spawn 引擎（否则引擎"
            "数秒后 rc=1 并清掉就绪心跳，表现为 rc7 装配失败假象）。"
            "不是池链/数据/权限问题；G5-b 验收（删除 run_hft_engine 该 fail-closed）后"
            "本 preflight 自动放行。"
        ),
    }


def blocked_heartbeat_fields(result: dict[str, Any]) -> dict[str, Any]:
    """``result.blocked`` 时返回 mc_launch.json 需追加的字段（否则空 dict）。

    同时打 ERROR 日志（运行面前提不满足 ≠ 上游池链故障 ≠ 预期空池，必须分层可见）。
    """
    if not bool(result.get("blocked")):
        return {}
    fields: dict[str, Any] = {
        "blocked": True,
        "mode": str(result.get("mode") or ""),
        "order_chain_available": bool(result.get("order_chain_available", False)),
        "detail": str(result.get("detail") or ""),
    }
    logger.error(
        "拉起阻断: 运行面 %s 未验收 (reason=%s, #9836/G5-b) —— 未 spawn 任何引擎；detail=%s",
        fields["mode"] or "?",
        result.get("reason") or "",
        fields["detail"],
    )
    return fields


# ── 引擎装配自检（G5-b 前的 dry-run 拉链自检，不冒充订单链证据）────────────────
# 目的：把「引擎装配段 + T-03 就绪心跳链路」与「paper 订单运行面」分开取证。
# 前者现在就可验证（#10541 已实测 sidecar-only/无 --paper 可达 RUNNING），后者按
# #9836 裁决仍 fail-closed。自检**只**证明前者，回执显式标 mode=dry-run /
# order_chain_unavailable=true，禁止被当成 MC 订单链证据（禁止用 dry-run 冒充 paper）。
_SELFCHECK_SCHEMA = "mc_engine_assembly_selfcheck.v1"
_SELFCHECK_TIMEOUT_SEC = 180.0
#: 撞线稳定窗：build OK + 心跳已落盘后再观察该秒数，排除「写完心跳即崩」。
_SELFCHECK_SETTLE_SEC = 3.0
#: 引擎装配完成标志（`run_hft_engine._run` 内 node.build() 成功后打印）。
_SELFCHECK_BUILD_MARKER = "HFT TradingNode build OK"
#: 自检引擎标的：合成行情下只需一个可注册 instrument，不接真实行情。
_SELFCHECK_INSTRUMENTS = ("600000.SH",)


def _free_tcp_port() -> int:
    """探测一个当前空闲的本地端口（bind 0 取系统分配，立即释放）。"""
    sock = socket.socket()
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


def build_selfcheck_env(mc_cfg: McConfig, today: _dt.date, run_dir: Path) -> dict[str, str]:
    """自检引擎 env：引擎既有 dry-run 装配姿态 + **全量隔离**（绝不碰生产证据）。

    关键隔离项（缺一即污染 N09 证据链）：
    - `MT_INTEL_MC_ENGINE_READY_DIR` → 自检 run_dir（否则会写生产
      `heartbeat/mc_engine_1.ready.json`，把假就绪喂给采集器）；
    - `MT_ENGINE_PID_FILE` / `MT_STATE_DB` / `MT_SNAPSHOT_DB_DIR` / 审计日志 → run_dir；
    - events/cmds/metrics/strategy/AI 端口全部换空闲端口（生产 MC 用 19921+k 系）；
    - 清空 `MT_ENGINE_PAPER_REAL_QUOTES` 与 `MT_HFT_STRATEGIES`：走引擎既有 dry-run
      装配、不挂业务策略（不产生订单意图），并用官方注明的测试开关
      `MT_PAPER_SIDECAR=0`（见 `tests/robustness/test_engine_smoke_boot.py`）。
    """
    from my_trader_pkg.intel.momentum_confirm.launcher import build_launch_env

    env = build_launch_env(mc_cfg, today, min(SERIES), [])
    env.update(
        {
            # 引擎既有 dry-run 装配：合成行情 + 不挂显式 paper 运行面
            "MT_ENGINE_PAPER_REAL_QUOTES": "",
            "MT_ENGINE_PAPER_TRADING": "0",
            "MT_ENGINE_FAKE_QUOTES": "1",
            "MT_PAPER_SIDECAR": "0",
            # 无业务策略：本自检只验装配与心跳链路，不产生订单意图
            "MT_HFT_STRATEGIES": "",
            # 不带当日池宇宙文件：自检只需一个可注册 instrument（避免成百上千只合成订阅）
            "MT_UNIVERSE_FILE": "",
            # 行情活跃窗口在合成行情下无意义，显式清空避免窗口闸干扰
            "MT_QUOTE_ACTIVE_WINDOW": "",
            # 生产证据路径全部改道 run_dir
            "MT_INTEL_MC_ENGINE_READY_DIR": str(run_dir),
            "MT_ENGINE_PID_FILE": str(run_dir / "mc_selfcheck.pid"),
            "MT_STATE_DB": str(run_dir / "mc_selfcheck_state.db"),
            "MT_SNAPSHOT_DB_DIR": str(run_dir),
            "MT_AUDIT_LOG": str(run_dir / "mc_selfcheck_commands.log"),
            "MT_IPC_EVENTS_SOCK": str(run_dir / "mc_selfcheck_events.sock"),
            "MT_IPC_CMDS_SOCK": str(run_dir / "mc_selfcheck_cmds.sock"),
            # 端口全换空闲值：生产 MC 五户占 19921+/19931+/19941+/9131+
            "MT_IPC_EVENTS_PORT": str(_free_tcp_port()),
            "MT_IPC_CMDS_PORT": str(_free_tcp_port()),
            "MT_METRICS_PORT": str(_free_tcp_port()),
            "MT_IPC_STRATEGY_SOCKET": f"tcp:127.0.0.1:{_free_tcp_port()}",
            "MT_AI_SOCKET": f"tcp:127.0.0.1:{_free_tcp_port()}",
        }
    )
    # 非经 launcher 单飞预留的直连 spawn：残留 token 会让引擎写 pid 时误判预留不匹配。
    env.pop("MT_ENGINE_START_TOKEN", None)
    return env


def _read_ready_heartbeat(path: Path) -> dict[str, Any] | None | Unknown:
    """读自检心跳 JSON：缺失 = ``None``（确定未落盘），读/解析失败 = ``Unknown``。

    「文件不存在」与「文件在但读炸了/内容不是对象」排障路径不同：前者是引擎还没写，
    后者是写入损坏或并发替换窗口。折叠成同一个 None 会让自检把「坏心跳」误报成
    「未落盘」（也掩盖了损坏事实），故按 ``common/unknown.py`` 三态分开。
    """
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return Unknown(f"自检心跳读取失败 {path}: {exc!r}")
    if not isinstance(payload, dict):
        return Unknown(f"自检心跳不是对象: {path}")
    return payload


def run_assembly_selfcheck(
    mc_cfg: McConfig,
    today: _dt.date,
    *,
    timeout: float = _SELFCHECK_TIMEOUT_SEC,
) -> dict[str, Any]:
    """单引擎 dry-run 装配自检：验证 `TradingNode build OK` + T-03 就绪心跳链路。

    只 spawn **一个**引擎（轻量、不并发），跑完即回收；产物全部落
    `engine/<min-series>/assembly_selfcheck/<run_id>/`，不触碰生产心跳/pid/状态库。
    回执显式标 `mode=dry-run` / `order_chain_unavailable=true`。
    """
    from my_trader_pkg.intel.momentum_confirm.launcher import _venv_python

    started = time.monotonic()
    stamp = _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    # 微秒级 run_id：同一秒内连续自检（如门禁里连跑两次）不得复用目录，
    # 否则上一轮遗留的就绪心跳会把本轮「心跳未落盘」误判成已落盘。
    run_id = f"{today.strftime('%Y%m%d')}_{stamp.strftime('%H%M%S')}_{stamp.microsecond:06d}"
    run_dir = mc_cfg.engine_dir_for(min(SERIES)) / "assembly_selfcheck" / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    log_path = run_dir / "engine.log"
    ready_path = run_dir / f"mc_engine_{min(SERIES)}.ready.json"
    env = build_selfcheck_env(mc_cfg, today, run_dir)
    cmd = [
        _venv_python(),
        "-m",
        "my_trader_pkg.run_hft_engine",
        "--fake-quotes",
        *_SELFCHECK_INSTRUMENTS,
    ]
    build_ok = False
    ready_payload: dict[str, Any] | None = None
    ready_read_error: str | None = None
    engine_exit_code: int | None = None
    engine_exited_early = False
    stopped_by_selfcheck = False
    proc: subprocess.Popen[bytes] | None = None
    try:
        flags = (0x08000000 | 0x00000200) if _IS_WINDOWS else 0  # NO_WINDOW | NEW_GROUP
        with log_path.open("wb") as log_file:
            proc = subprocess.Popen(  # nosec B603 —— 参数全部由本模块构造, 无外部输入
                cmd,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                cwd=str(_MY_TRADER_ROOT),
                creationflags=flags,
                start_new_session=not _IS_WINDOWS,
            )
        deadline = time.monotonic() + timeout
        while True:
            with contextlib.suppress(OSError):
                text = log_path.read_text(encoding="utf-8", errors="replace")
                build_ok = _SELFCHECK_BUILD_MARKER in text
            ready_read = _read_ready_heartbeat(ready_path)
            if is_unknown(ready_read):
                # 心跳文件在但读不出 ≠ 未落盘：记下原因继续观察（引擎可能还在原子替换）。
                ready_read_error = str(ready_read.reason)
                ready_payload = None
            else:
                ready_read_error = None
                ready_payload = ready_read
            if build_ok and ready_payload is not None:
                # 稳定窗：撞线后继续观察，排除「写完心跳即崩」被误判为自检通过。
                settle_until = time.monotonic() + _SELFCHECK_SETTLE_SEC
                while time.monotonic() < settle_until and proc.poll() is None:
                    time.sleep(0.5)
                engine_exited_early = proc.poll() is not None
                break
            if proc.poll() is not None:
                engine_exited_early = True
                break
            if time.monotonic() >= deadline:
                break
            time.sleep(1.0)
    finally:
        if proc is not None and proc.poll() is None:
            stopped_by_selfcheck = True
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=15)
        if proc is not None:
            engine_exit_code = proc.returncode
    duration = time.monotonic() - started
    ready_ok = ready_payload is not None
    # 自检通过 = 装配完成 + 就绪心跳落盘 + 引擎不是自行提前退出（被自检回收属预期）。
    ok = bool(build_ok and ready_ok and not engine_exited_early)
    receipt = {
        "schema": _SELFCHECK_SCHEMA,
        "date": today.isoformat(),
        "run_id": run_id,
        "run_dir": str(run_dir),
        # 运行面口径：这是 dry-run 装配自检，不是 paper/订单链证据
        "mode": "dry-run",
        "engine_flags": ["--fake-quotes"],
        "paper_run_face": PAPER_RUN_FACE_REFUSAL_REASON,
        "order_chain_available": False,
        "order_chain_unavailable": True,
        "build_ok": build_ok,
        "ready_heartbeat_written": ready_ok,
        "ready_heartbeat_path": str(ready_path),
        "ready_heartbeat": ready_payload,
        # 心跳读不出（损坏/不可读）时的显式原因；None = 未发生或已恢复正常读取。
        "ready_heartbeat_read_error": ready_read_error,
        "engine_exited_early": engine_exited_early,
        "stopped_by_selfcheck": stopped_by_selfcheck,
        "engine_exit_code": engine_exit_code,
        "duration_sec": round(duration, 3),
        "log_path": str(log_path),
        "ok": ok,
        "note": (
            "引擎既有 dry-run 装配自检（合成行情、无业务策略、MT_PAPER_SIDECAR=0）："
            "只证明 TradingNode build + T-03 就绪心跳链路可用，**不代表** paper/订单链"
            "可用（G5-b/#9836 未验收）"
        ),
    }
    atomic_write_json(run_dir / "selfcheck.json", receipt)
    if ok:
        logger.info("引擎装配自检通过: build_ok=True ready_heartbeat=True (%s)", run_dir)
    else:
        logger.error(
            "引擎装配自检未通过: build_ok=%s ready_heartbeat=%s exited_early=%s exit=%s log=%s",
            build_ok,
            ready_ok,
            engine_exited_early,
            engine_exit_code,
            log_path,
        )
    return receipt


def selfcheck_cli(mc_cfg: McConfig, today: _dt.date) -> int:
    """``--assembly-selfcheck`` CLI 收口：打印回执 JSON，按 ``ok`` 返回 0/1。"""
    receipt = run_assembly_selfcheck(mc_cfg, today)
    print(json.dumps(receipt, ensure_ascii=False, indent=2, allow_nan=False))
    return 0 if receipt.get("ok") else 1


__all__ = [
    "PAPER_RUN_FACE_REFUSAL_REASON",
    "blocked_heartbeat_fields",
    "build_selfcheck_env",
    "engine_entry_path",
    "paper_run_face_accepted",
    "paper_run_face_refusal",
    "run_assembly_selfcheck",
    "selfcheck_cli",
]
