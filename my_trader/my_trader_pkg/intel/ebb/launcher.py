"""退潮分歧日专用仿真引擎拉起器 (NT 引擎 --paper-real, 2026-08-21).

中级池 admitted>0 时拉起**独立引擎实例** (与主引擎物理隔离):

- 模式: ``run_hft_engine.py --paper-real <中级池标的...>`` —— 真实行情
  (xtquant 数据客户端) + NT 原生 Sandbox 撮合 (永不装配真实 exec client,
  引擎 P0-1 资金安全语义: 订单永远纸面);
- 策略: MT_HFT_STRATEGIES=tick_momentum,orb_breakout,limit_up_chaser
  (动量三件套, 用户 2026-08-21 裁决; 经 STRATEGY_REGISTRY live_factory 装载);
- 账户: 专用仿真账户 —— 独立 MT_PAPER_* 参数 (初始资金 ebb_paper_initial_cash)
  + 独立账本目录 data/intel/ebb/paper_account/ + 独立 audit log;
- 隔离: MT_IPC_EVENTS_SOCK/MT_IPC_CMDS_SOCK/MT_ENGINE_PID_FILE/MT_IPC_STRATEGY_SOCKET
  全部指 data/intel/ebb/engine/ 专用路径, 不与主引擎争 socket;
- 守卫: 非交易时段/已存活实例/pid 文件互斥 → 拒拉; 14:50 后不新拉
  (时段纪律 ebb_no_new_after); 往日残留引擎进程强制回收后重启 (自愈),
  收盘由计划任务 15:06 调 --stop 回收 (stop_ebb_engine)。
- 并发: pid 文件 O_EXCL 预留即写发起者 pid (唯一裁决点), 死文件清理收敛
  到预留冲突分支, 防检查-清理-预留三段竞态致双 Popen 孤儿 (Popen 失败路径必清理).

红线: 本模块永不点亮实盘门控 (MT_LIVE_TRADING_ALLOW /
XTQUANT_ALLOW_LIVE_TRADING 显式置空); 引擎侧互斥闸仍对这些门控
fail-fast (双保险)。

用法: python -m my_trader_pkg.intel.ebb.launcher [--date YYYYMMDD] [--dry-run] [--stop]
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import json
import logging
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from my_trader_pkg.common import process_guard, singleflight
from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.intel.nt_sim_accounts import FAMILY_EBB, family_account_id
from my_trader_pkg.market.trading_session import is_trading_day

logger = logging.getLogger("intel.ebb.launcher")

_MY_TRADER_ROOT = Path(__file__).resolve().parents[3]  # python/intel/ebb → my_trader
# 债-04b: 专用仿真账户标识唯一权威 = nt_sim_accounts.ACCOUNT_CATALOG (禁硬编码).
_ACCOUNT_TAG = family_account_id(FAMILY_EBB, scope="engine")
_TRADE_START = _dt.time(9, 30)
_TRADE_END = _dt.time(15, 0)
# 空 pid 文件预留宽限 (A-6 收敛): 唯一权威 = common.singleflight.EMPTY_RESERVE_GRACE_S
# (原 30s, 2026-09-22 裁决取严值 60s —— 五调用点统一, 禁再分叉)。
_RESERVE_GRACE_SEC = singleflight.EMPTY_RESERVE_GRACE_S


def engine_dir(cfg: IntelConfig) -> Path:
    return cfg.ebb_dir / "engine"


def pid_file(cfg: IntelConfig) -> Path:
    return engine_dir(cfg) / "ebb_engine.pid"


# ── 进程管理栈 (RD-601 收敛): 实现唯一权威家 = common/process_guard.py ──
# 本节全部为保名薄转发; 各函数体把钩子绑到**本模块全局名** (_tasklist_row /
# _proc_cmdline / _classify_engine_pid / pid_alive / _IS_WINDOWS), 使既有测试
# 的 monkeypatch 面 (patch launcher 属性即生效) 原样可用。


def _read_pid(path: Path) -> int | None:
    return process_guard.read_pid(path)


# 平台门做成模块级常量: 测试验另一平台分支时 patch 本常量 —— 禁止 monkeypatch
# ``os.name`` (进程级单例, 会让 pathlib 在 Linux 上实例化 WindowsPath 而崩;
# 踩坑台账 2026-08-22 / PR #3871)。既有用例读 ``launcher.os.name`` 的照旧不受影响。
_IS_WINDOWS = os.name == "nt"


def _tasklist_row(pid: int) -> list[str] | None:
    """tasklist CSV 单行 (薄转发)。返回 None 有两义, 以共享 ``_tasklist_probe_failed`` 区分。"""
    return process_guard.tasklist_row(pid)


def _module_tasklist_probe(pid: int) -> tuple[list[str] | None, bool]:
    """把共享探测绑到本模块全局 ``_tasklist_row``（锁内取 row + 失败位）。"""
    return process_guard.probe_with_lock(_tasklist_row, pid)


def pid_alive(path: Path) -> bool:
    """pid 文件对应进程是否存活 **且确实是 ebb 引擎** (C-04 公开化 2026-09-13).

    只比对 PID 号会被 pid 复用骗到 (机器重启后 pid 文件残留、旧号被别的进程占用):
    误判「已存活」→ 该实例永不重启; 反向在回收路径上还可能误杀无关进程。复用
    ``_is_ebb_engine_process`` 做命令行级身份校验 (审计 2026-08-22, 与
    momentum_confirm 同型修复)。

    B8-W4 (2026-08-28): cmdline 探测失败 (wmic 缺失/超时 → unknown) 原实现返
    False=「死」, 而 ``_force_kill_engine`` 对 unknown 拒杀 —— 两判向不一致,
    stop/回收路径会误 unlink 活 pid 文件 (wmic 不可用日全天双实例风险)。
    unknown 按存活保守处理 (fail-closed): 宁可当天拒拉/报 identity_unknown,
    也不误删活 pid 文件。
    """
    return process_guard.pid_file_alive(
        path,
        is_windows=_IS_WINDOWS,
        classify=_classify_engine_pid,
        tasklist_probe_hook=_module_tasklist_probe,
        log=logger,
    )


_pid_alive = pid_alive  # C-04 兼容别名 (测试 monkeypatch 旧引用), 归零后退役


def _is_stale_pid_file(path: Path, today: _dt.date) -> bool:
    """pid 文件是否往日残留 (mtime 早于今日 → 昨日引擎未被回收)."""
    try:
        return _dt.datetime.fromtimestamp(path.stat().st_mtime, tz=CN_TZ).date() < today
    except OSError:
        return False


def _proc_cmdline(pid: int) -> str | Unknown:
    """进程命令行 (薄转发)。wmic 缺失/超时 → PowerShell 回退 (LV-B5-02/MC-F1)。"""
    return process_guard.proc_cmdline(pid)


def _classify_engine_pid(pid: int) -> str:
    """判定 pid 身份: ebb / foreign / unknown (特征薄转发).

    ebb 必须同时含 run_hft_engine + --paper-real + --ebb —— 仅 --paper-real
    会把动能确认 (mc) 跨日常驻引擎误判为本引擎 (同型姊妹进程).
    cmdline 探测失败 (wmic 缺失/超时) → unknown, 调用方 fail-closed.
    """
    return process_guard.classify_engine_pid(
        pid,
        label="ebb",
        required_markers=("run_hft_engine", "--paper-real", "--ebb"),
        cmdline=_proc_cmdline,  # 模块全局 (测试 patch 面)
    )


def _is_ebb_engine_process(pid: int) -> bool:
    """进程确为 ebb 仿真引擎 (命令行含 run_hft_engine + --paper-real + --ebb)."""
    return _classify_engine_pid(pid) == "ebb"


def _force_kill_engine(path: Path, *, graceful: bool = False) -> bool:
    """回收残留引擎进程 (命令行级身份校验, 防 pid 漂移误杀他进程).

    ``graceful=True``（15:06 收盘回收）先写优雅停机请求再等引擎自退、grace 到期
    回落强杀：硬杀留下的 journal ``.active.*`` 会让次日拉起被健康检查拒启；
    启动期残留回收保持强杀（缺省 False，行为逐字段不变）。

    ebb 保持 classify 先行判序 (无 tasklist 预清): stale 回收路径先过
    ``pid_alive``; 判序差异由既有钉子锁定 (RD-601 收敛时有意保留)。
    """
    return process_guard.force_kill_engine(
        path,
        is_windows=_IS_WINDOWS,
        classify=_classify_engine_pid,
        is_alive=pid_alive,  # 模块全局 (测试 patch 面)
        label="ebb",
        tasklist_preclear=False,
        tasklist_probe_hook=_module_tasklist_probe,
        graceful_request_file=path.with_name(path.stem + ".stop.request") if graceful else None,
        log=logger,
    )


def _reserve_pid_file(path: Path, *, token: str | None = None) -> str:
    """父预留能力凭据，子 Engine 在生命周期 OS 锁内消费，避免 uv PID 混淆。"""
    result = singleflight.reserve_engine_start(
        path,
        token=token or singleflight.new_engine_start_token(),
        read_holder=_pid_file_ref,
        holder_alive=lambda _pid, _extra: pid_alive(path),
        log=logger,
        tag="ebb.reserve",
    )
    return "ok" if result.acquired else "engine_already_running (pid 文件已被并发实例预留)"


def _pid_file_ref(path: Path) -> tuple[int, None] | None:
    """pid 文件 → (pid, None); 空/不可解析 → None（共享原语 read_holder 形态）。"""
    pid = _read_pid(path)
    return (pid, None) if pid is not None else None


def stop_ebb_engine(cfg: IntelConfig) -> dict[str, Any]:
    """收盘回收 ebb 专用引擎 (计划任务 15:06; 无实例时 no-op 幂等)."""
    pf = pid_file(cfg)
    if not pf.exists():
        return {"stopped": False, "reason": "no_pid_file (今日未拉起)"}
    if not pid_alive(pf):
        with contextlib.suppress(OSError):
            pf.unlink()
        return {"stopped": False, "reason": "already_dead (pid 文件已清理)"}
    if _force_kill_engine(pf, graceful=True):
        return {"stopped": True, "reason": "ok"}
    pid = _read_pid(pf)
    if pid is not None and _classify_engine_pid(pid) == "unknown":
        return {
            "stopped": False,
            "reason": "identity_unknown (cmdline 不可得, 拒杀拒清 pid)",
        }
    return {"stopped": False, "reason": "kill_failed (taskkill 后仍存活)"}


def within_trading_window(now: _dt.datetime, no_new_after: str) -> bool:
    """拉起窗口: 开盘后 ~ ebb_no_new_after (时段纪律, 之后不新开仿真实例)."""
    from my_trader_pkg.common.tz_utils import CN_TZ, allow_new_orders_before

    wall = now.astimezone(CN_TZ) if now.tzinfo is not None else now
    clock = wall.time().replace(tzinfo=None)
    return clock >= _TRADE_START and allow_new_orders_before(no_new_after, wall)


def build_launch_env(cfg: IntelConfig, today: _dt.date) -> dict[str, str]:
    """专用引擎实例的 env (隔离 socket/pid + paper 参数 + 策略三件套).

    红线自证: 返回 dict 不含任何实盘门控变量; 且显式清空三个实盘开关,
    防继承宿主环境误开 (引擎互斥闸之外的第三道保险)。
    """
    ed = engine_dir(cfg)
    ed.mkdir(parents=True, exist_ok=True)
    paper_dir = cfg.ebb_dir / "paper_account"
    paper_dir.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    # 子进程 PYTHONPATH 必须自足 (24h 审计 20260825: mc 已修 ebb 未修同型):
    # 脱离计划任务 bat (手动拉起 / Linux 无 bat) 时 env 不带 PYTHONPATH,
    # 而 build_command 直跑 .py → sys.path[0]=my_trader_pkg/, 引擎头部
    # `from my_trader_pkg.common.numa_bind import ...` 早于 _ROOT 注入,
    # import 期秒退。与 mc 同口径走 launcher_env 跨端单实现。
    from my_trader_pkg.intel.launcher_env import child_pythonpath

    env["PYTHONPATH"] = child_pythonpath(_MY_TRADER_ROOT)
    # Windows 下 strategy socket 必须是 TCP 规格 (ipc.socket_utils.parse_tcp_path),
    # 用专用端口避开主引擎默认 19880; events/cmds 端口另见下方 MT_IPC_EVENTS_PORT/
    # MT_IPC_CMDS_PORT (Windows 下 socket 文件路径不生效, 2026-08-22 审计补齐).
    strategy_sock = (
        f"tcp:127.0.0.1:{cfg.ebb_strategy_port}"
        if os.name == "nt"
        else str(ed / "ebb_strategy.sock")
    )
    env.update(
        {
            # 实盘门控显式清零 (资金安全第三道保险)
            "MT_LIVE_TRADING_ALLOW": "",
            "XTQUANT_ALLOW_LIVE_TRADING": "",
            "CTP_ALLOW_LIVE_TRADING": "",
            # 宿主 .env 常带交易开关; paper-real 只订阅行情, 禁止继承真 exec
            # (CTP_TRADER_ENABLED=1 会让 Sandbox 路径在 CTP assert 拒启)
            "XTQUANT_DATA_ENABLED": "1",
            "XTQUANT_TRADER_ENABLED": "0",
            "XTQUANT_EXEC_ENABLED": "0",
            "CTP_TRADER_ENABLED": "0",
            # paper-real 模式 (真实行情 + NT 原生 Sandbox 撮合)
            "MT_ENGINE_PAPER_REAL_QUOTES": "1",
            "MT_ENGINE_PAPER_TRADING": "0",
            "MT_ENGINE_FAKE_QUOTES": "",
            # 专用仿真账户参数
            "MT_PAPER_INITIAL_CASH": str(cfg.ebb_paper_initial_cash),
            "MT_STRATEGY_EBB_ACCOUNT_TAG": _ACCOUNT_TAG,
            # 覆盖 risk.yaml 单笔 3 万 / fat-finger 5 万, 对齐单只 1000 股口径
            "MT_RISK_MAX_NOTIONAL_PER_ORDER": "10000000",
            "MT_RISK_MAX_NOTIONAL_PER_INST": "10000000",
            "MT_RISK_FAT_FINGER_MAX_NOTIONAL": "10000000",
            # 成交 journal 不得写入共享 hx_state.db
            "MT_STATE_DB": str(paper_dir / "ebb_state.db"),
            # 快照库同款隔离 (2026-09-14, momentum_confirm/launcher 同款):
            # 引擎周期 guard 快照共写 logs/engine_snapshot.db 会与主引擎
            # 旧条目混合代际 → 主引擎 startup_restore 拒启 (fail-closed)。
            "MT_SNAPSHOT_DB_DIR": str(paper_dir),
            # 14:50 后停开新仓 (策略工厂读取; 拉起窗口同口径)
            "MT_STRATEGY_EBB_NO_NEW_AFTER": cfg.ebb_no_new_after,
            # 动量三件套
            "MT_HFT_STRATEGIES": cfg.ebb_strategies,
            # 池内多标的 fan-out (每只标的一个独立策略实例, 仿 MT_STRATEGY_SCALP_MULTI)
            "MT_STRATEGY_EBB_FANOUT": "1",
            # 单只 1000 股 (用户裁决 2026-08-21)
            "MT_STRATEGY_TICK_MOMENTUM_SIZE": "1000",
            "MT_STRATEGY_ORB_SIZE": "1000",
            "MT_STRATEGY_LIMIT_UP_SIZE": "1000",
            # 隔离 socket/pid/审计 (与主引擎零冲突)
            "MT_IPC_EVENTS_SOCK": str(ed / "ebb_events.sock"),
            "MT_IPC_CMDS_SOCK": str(ed / "ebb_cmds.sock"),
            # Windows 上 ipc.engine_server 忽略上面两个文件路径、直接 bind
            # 127.0.0.1:<port>, 端口回落默认 19876/19877 会与主引擎抢同一对端口
            # (SO_REUSEADDR 下重复绑定不报错, 表现为事件流串台 / 命令投错进程)。
            # 审计 2026-08-22: 与 momentum_confirm 同型, 一并补齐。
            "MT_IPC_EVENTS_PORT": str(cfg.ebb_events_port),
            "MT_IPC_CMDS_PORT": str(cfg.ebb_cmds_port),
            # D-12a: metrics HTTP 端口隔离 (主引擎 9100 / MC 9131+k / ebb 9130)
            "MT_METRICS_PORT": "9130",
            "MT_IPC_STRATEGY_SOCKET": strategy_sock,
            "MT_ENGINE_PID_FILE": str(pid_file(cfg)),
            "MT_AUDIT_LOG": str(ed / f"ebb_commands_{today.strftime('%Y%m%d')}.log"),
            "MT_STRATEGY_EBB_PAPER_DIR": str(paper_dir),
            "MT_STRATEGY_FORCE_INTERNAL_BARS": "1",
        }
    )
    return env


def _venv_python() -> str:
    """引擎子进程解释器: 权威 venv python (薄转发, RD-601 收敛)。

    计划任务 bat 用基础 pythonw 拉起本 launcher, 而 ``run_hft_engine``
    的解释器守卫 (#3999) 只放行 ``my_trader/.venv`` → ``sys.executable``
    透传基础解释器会被 FATAL 拒启 (与 momentum_confirm.launcher 同修,
    2026-08-25)。venv 缺失时回落 ``sys.executable``。
    """
    return process_guard.venv_python(_MY_TRADER_ROOT, is_windows=_IS_WINDOWS)


def build_command(cfg: IntelConfig, codes: list[str]) -> list[str]:
    """引擎启动命令行: --paper-real + 中级池标的."""
    return [
        _venv_python(),
        str(_MY_TRADER_ROOT / "my_trader_pkg" / "run_hft_engine.py"),
        "--paper-real",
        "--ebb",
        *codes,
    ]


def launch_ebb_engine(
    cfg: IntelConfig,
    today: _dt.date,
    codes: list[str],
    *,
    now: _dt.datetime | None = None,
    dry_run: bool = False,
) -> dict[str, Any]:
    """拉起专用仿真引擎 (detached). 返回 {launched, reason, cmd}.

    空池合法: 调用方保证 codes 非空; 本函数对空列表直接拒拉 (防凑池)。
    """
    from my_trader_pkg.common.tz_utils import now_cn

    now = now or now_cn()
    if not codes:
        return {"launched": False, "reason": "empty_codes (空池合法, 禁止凑池)", "cmd": []}
    if not is_trading_day(now):  # 债-09: 日历单源 (周末+法定节假日), 调休补班正常放行
        return {"launched": False, "reason": "weekend", "cmd": []}
    if not within_trading_window(now, cfg.ebb_no_new_after):
        return {
            "launched": False,
            "reason": f"outside_launch_window (开盘后~{cfg.ebb_no_new_after})",
            "cmd": [],
        }
    pf = pid_file(cfg)
    if pf.exists() and pid_alive(pf):
        if not _is_stale_pid_file(pf, today):
            return {"launched": False, "reason": "engine_already_running", "cmd": []}
        # 昨日引擎未被收盘回收 (15:06 stop 任务缺失/失败) → 强制回收后重启,
        # 否则次日 09:35 起本分支恒拒拉, 子系统永久停摆 (2026-08-21 审计 H3).
        logger.warning("检测到往日残留 ebb 引擎 (pid=%s), 强制回收后重启", _read_pid(pf))
        if not _force_kill_engine(pf):
            return {"launched": False, "reason": "stale_engine_reclaim_failed", "cmd": []}
    # 死/空 pid 文件不在此预清理: 检查-清理-预留三段非原子, 预清理会误删
    # 并发对手刚预留的空文件 → 双 Popen + pid 互覆 → 孤儿引擎 (2026-08-21
    # 合并后追审)。清理收敛到 _reserve_pid_file 的 O_EXCL 冲突分支。

    cmd = build_command(cfg, codes)
    env = build_launch_env(cfg, today)
    result: dict[str, Any] = {"launched": False, "reason": "", "cmd": [str(c) for c in cmd]}
    if dry_run:
        result["reason"] = "dry_run"
        return result

    log_dir = runtime_log_dir(root=_MY_TRADER_ROOT)
    log_dir.mkdir(parents=True, exist_ok=True)
    out_log = log_dir / f"ebb_engine_{today.strftime('%Y%m%d')}.log"
    flags = 0
    if os.name == "nt":
        # CREATE_NO_WINDOW 而非 DETACHED_PROCESS (2026-09-15 弹窗风暴实证,
        # 与 momentum_confirm.launcher 同修): uv venv 的 python.exe 是
        # trampoline 转发进程 —— DETACHED 下自身无控制台可继承, 转发的
        # 真实解释器会另开一个**可见**控制台窗口。CREATE_NO_WINDOW 给
        # trampoline 隐藏控制台供继承; 引擎仍持独立控制台, 不随 launcher 退。
        flags = 0x08000000 | 0x00000200  # CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP
    # 原子预留子凭据，已知 Popen 失败仅撤销本次预留；不预写父/trampoline PID。
    token = singleflight.new_engine_start_token()
    reserve_reason = _reserve_pid_file(pf, token=token)
    if reserve_reason != "ok":
        return {
            "launched": False,
            "reason": reserve_reason,
            "cmd": [str(c) for c in cmd],
        }
    # os.open 取 fd (typeshed 的 Popen 重载不收 stdout 路径字符串; 内置
    # open 裸用会撞 SIM115): fd 由子进程继承, Popen 返回后父侧关闭。
    env[singleflight.ENGINE_START_TOKEN_ENV] = token
    fd = None
    try:
        fd = os.open(out_log, os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        proc = subprocess.Popen(  # nosec B603 —— 参数全部由本模块构造, 无外部输入
            cmd,
            env=env,
            stdout=fd,
            stderr=subprocess.STDOUT,
            cwd=str(_MY_TRADER_ROOT),
            creationflags=flags,
            start_new_session=(os.name != "nt"),
        )
    except Exception:
        singleflight.cancel_engine_start(pf, token)
        raise
    finally:
        if fd is not None:
            os.close(fd)
    engine_dir(cfg).mkdir(parents=True, exist_ok=True)
    # pid 文件不预写 proc.pid (trampoline 语义见 _reserve_pid_file docstring):
    # proc.pid 是 trampoline 转发进程 pid 且引擎全生命周期存活, 预写会被引擎侧
    # write_pid_file 守卫拒覆盖 → 引擎 boot 即自杀。pid 由引擎自写, meta 里的
    # pid 仅审计留痕。
    meta = {
        "date": today.isoformat(),
        "pid": proc.pid,
        "account_tag": _ACCOUNT_TAG,
        "codes": list(codes),
        "strategies": cfg.ebb_strategies,
        "initial_cash": cfg.ebb_paper_initial_cash,
        "launched_at": now_cn().isoformat(),
        "log": str(out_log),
    }
    # R2-B8 (B8-1): 原子写
    from my_trader_pkg.common.atomic_io import atomic_write_json

    atomic_write_json(engine_dir(cfg) / f"launch_{today.strftime('%Y%m%d')}.json", meta)
    result["launched"] = True
    result["reason"] = "ok"
    result["pid"] = proc.pid
    logger.info("ebb 仿真引擎已拉起 pid=%d 标的=%s 策略=%s", proc.pid, codes, cfg.ebb_strategies)
    return result


def observe_ebb_launch(
    cfg: IntelConfig, today: _dt.date, codes: list[str] | None, *, dry_run: bool = False
) -> dict[str, Any]:
    """执行拉起请求并记录启动、预期跳过或故障。"""
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.heartbeat import write_heartbeat

    now = now_cn()
    if codes is None:
        result: dict[str, Any] = {
            "launched": False,
            "reason": "gate_input_unavailable",
            "cmd": [],
        }
    else:
        try:
            result = launch_ebb_engine(cfg, today, codes, now=now, dry_run=dry_run)
        except Exception:
            logger.exception("ebb 仿真引擎拉起异常")
            result = {"launched": False, "reason": "launch_exception", "cmd": []}
    reason = result["reason"]
    reason_code = reason.partition(" ")[0]
    if result["launched"] is True:
        status = "launched"
    elif reason_code == "dry_run":
        status = "dry_run"
    elif reason_code in {
        "empty_codes",
        "weekend",
        "outside_launch_window",
        "engine_already_running",
    }:
        status = "skipped"
    else:
        status = "failed"
    heartbeat_written = True
    try:
        write_heartbeat(
            "ebb_launch_dry_run" if dry_run else "ebb_launch",
            data_dir=cfg.data_dir,
            date=today,
            slot=now.strftime("%H:%M"),
            status=status,
            reason=reason,
            launched=result["launched"],
        )
    except OSError:
        logger.exception("ebb 仿真引擎拉起心跳写入失败")
        heartbeat_written = False
    return {**result, "status": status, "heartbeat_written": heartbeat_written}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="退潮分歧日专用仿真引擎拉起器")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--codes", default="", help="逗号分隔标的 (默认读当日 ebb 闸门 admitted)")
    parser.add_argument("--dry-run", action="store_true", help="只打印命令不拉起")
    parser.add_argument(
        "--stop", action="store_true", help="收盘回收残留引擎 (计划任务 15:06, 幂等)"
    )
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    cfg = IntelConfig.from_env()
    if args.stop:
        print(json.dumps(stop_ebb_engine(cfg), ensure_ascii=False, indent=2, allow_nan=False))
        return 0
    from my_trader_pkg.intel.source_registry import business_day

    today = (
        _dt.datetime.strptime(args.date, "%Y%m%d").replace(tzinfo=CN_TZ).date()
        if args.date
        else business_day()
    )
    codes: list[str] | None
    if args.codes.strip():
        codes = [c.strip() for c in args.codes.split(",") if c.strip()]
    else:
        from my_trader_pkg.common.unknown import is_unknown
        from my_trader_pkg.intel.ebb import ebb_gate

        report = ebb_gate.gate_ebb_mid_pool(cfg, today)
        codes = (
            None
            if report is None or is_unknown(report)
            else ebb_gate.admitted_codes_from_report(report)
        )
    result = observe_ebb_launch(cfg, today, codes, dry_run=args.dry_run)
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return int(result["status"] == "failed" or result["heartbeat_written"] is False)


__all__ = [
    "_ACCOUNT_TAG",
    "build_command",
    "build_launch_env",
    "engine_dir",
    "launch_ebb_engine",
    "main",
    "observe_ebb_launch",
    "stop_ebb_engine",
    "within_trading_window",
]


if __name__ == "__main__":
    sys.exit(main())
