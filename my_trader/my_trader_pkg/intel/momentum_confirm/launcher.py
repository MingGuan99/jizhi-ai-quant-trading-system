"""动能确认 5 账户仿真引擎拉起器 (NT 引擎 --paper-real, 2026-08-21).

高级池 admitted>0 时拉起 5 个独立引擎实例 (每系列账户一个, 物理隔离):

- 模式: run_hft_engine.py --paper-real <初级池前 N 标的...> —— 真实
  xtquant 行情 + NT 原生 Sandbox 撮合 (永不装配真实 exec client,
  订单永远纸面); 引擎启动宇宙 = 命令行「初级池前 N (按成交额降序)」∪
  ``universe_YYYYMMDD.txt`` 全量 (初级池 ∪ 高级池 ∪ **该户账本持仓**,
  N5 2026-09-29), 缓存注册不订阅, 策略每日动态订阅当日高级池 →
  新题材标的每日自然接入。**持仓标的必进该户宇宙**的原因: 引擎宇宙决定
  启动时注册哪些 instrument (Sandbox 只在 connect() 灌 cache), 未注册的
  持仓标的会被 NT 启动对账静默跳过 → 跨日恢复降级 UNAVAILABLE → 策略
  退回「纯账本虚拟卖出」, T+1 真单卖不掉;
- 策略: MT_HFT_STRATEGIES=momentum_confirm (每账户单实例多标的);
- 账户: SIM-MC-001..005, 各 1000 万 (mc_initial_cash), 独立账本
  data/intel/momentum_confirm/accounts/<k>/;
- 隔离: 每账户独立 MT_IPC_EVENTS_SOCK/MT_IPC_CMDS_SOCK/MT_ENGINE_PID_FILE/
  MT_AUDIT_LOG + strategy socket 端口 19921+k (避开主引擎 19880 / ebb 19881);
- 常驻: 引擎跨日常驻 (T+1 次日 09:35 卖出依赖进程存活, 收盘不回收);
  拉起重启仅发生在引擎死亡 (自愈) 时 —— Sandbox 状态不持久, 重启即
  持仓清零, 检测到昨日账本有持仓时写 gap 留痕 (诚实记录, 非修复);
- 行情活跃窗口 (2026-09-29 用户裁决): **进程常驻 ≠ 全天订阅** —— 窗口
  (``active_after``/``active_before``, 默认 09:28–09:45, 经
  ``MT_QUOTE_ACTIVE_WINDOW`` 注入引擎) 外引擎退订全推做降载休眠, 不再
  全天压 MiniQMT 行情服务; 窗口覆盖买入窗 (09:31–09:36) 与次日卖出时点
  (09:35), 故 T+1 卖出仍走 Sandbox 真实撮合 (非虚拟记价);
- 守卫: 非交易日/非拉起时段/已存活实例/pid 文件互斥 → 拒拉; 往日残留
  引擎进程强制回收后重启; 并发 O_EXCL 预留关双拉 TOCTOU 窗口。

红线: 本模块永不点亮实盘门控 (MT_LIVE_TRADING_ALLOW /
XTQUANT_ALLOW_LIVE_TRADING / CTP_ALLOW_LIVE_TRADING 显式置空);
引擎侧互斥闸仍 fail-fast (双保险)。

用法:
    python -m my_trader_pkg.intel.momentum_confirm.launcher [--date YYYYMMDD] [--dry-run]
    python -m my_trader_pkg.intel.momentum_confirm.launcher --status
    python -m my_trader_pkg.intel.momentum_confirm.launcher --stop   (维护用, 收盘勿排)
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
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common import process_guard, singleflight
from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.paper_account import PAPER_SIM_MAX_NOTIONAL_PER_ORDER
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_bool
from my_trader_pkg.intel.momentum_confirm import stop_artifacts as _stop_artifacts
from my_trader_pkg.intel.momentum_confirm.config import (
    SERIES,
    McConfig,
)
from my_trader_pkg.intel.momentum_confirm.config import (
    parse_biz_date as _parse_biz_date,
)
from my_trader_pkg.intel.momentum_confirm.launch_preflight import (
    PAPER_RUN_FACE_REFUSAL_REASON,
    blocked_heartbeat_fields,
    build_selfcheck_env,
    engine_entry_path,
    paper_run_face_accepted,
    paper_run_face_refusal,
    run_assembly_selfcheck,
)
from my_trader_pkg.intel.momentum_confirm.universe import (
    PrimaryPoolUnavailableError,
    _load_primary_top,
    build_universe,
    build_universes,
    universe_file,
    write_universe_file,
)
from my_trader_pkg.intel.nt_sim_accounts import mc_account_id
from my_trader_pkg.market.trading_session import is_trading_day

logger = logging.getLogger("intel.momentum_confirm.launcher")

# 上游池链缺失 = 09:20 chain 没跑成 (真故障, 非零退出码); 其余拒拉都是 预期状态 (空池合法 / 非交易日 / 已存活 / 窗口外), rc=0。
#
# 2026-09-24 P0 修正: 原集合只有 "no_primary_pool" 单一 reason, 而 chain 有三种
# 可分辨的失败形态 (初级池产物缺失 / 高级池等待超时 / 初级池文件存在但代码为空)。
# 三者排障路径完全不同 (分别指向 chain 卡死 / advanced 段失败 / 上游池内容异常),
# 混用单一 reason 会把排障误导到错误的上游。故细分并一并纳入告警面。
_UPSTREAM_FAILURE_REASONS = frozenset(
    {
        "no_primary_pool",
        "advanced_missing_after_wait",
        "primary_pool_empty",
        # 初级池产物存在但读/解析失败（Unknown）—— 真故障，且与上面三种形态排障
        # 路径不同（指向写出损坏/权限，不是 chain 卡死或内容为空），必须独立可见。
        "primary_pool_read_failed",
    }
)

_MY_TRADER_ROOT = Path(__file__).resolve().parents[3]  # python/intel/momentum_confirm → my_trader

# 09:28 拉起重试窗口: 上游 09:20 chain 的 LLM 双 agent 最坏耗时可能 越过 09:28, 在窗口内短轮询等 advanced 文件落盘 (P2-6 时序加固).
_ADVANCED_WAIT_SECS = 60.0
_ADVANCED_POLL_SECS = 5.0
#: P1-02 双条件②：「高级段心跳」允许的最大年龄。语义与 watchdog 的 `_POOL_STALE_SEC`
#: （30min，判「整条池链是否停摆」）**不同** —— 这里判的是「advanced 这一段是否**刚**
#: 完成」。取同一量级（30min）是因为池链在连续竞价前应已完成、且该值只需排除「隔日/
#: 数小时前的残件」，不必更紧（更紧会在慢机器上造成假未就绪）。
_ADVANCED_CHAIN_STALE_SEC = 30 * 60.0


def account_tag(k: int) -> str:
    # I-P2-11 收敛: 命名权威 = nt_sim_accounts.mc_account_id (债-04b 漏网点)
    return mc_account_id(k)


def pid_file(mc_cfg: McConfig, k: int) -> Path:
    return mc_cfg.engine_dir_for(k) / "mc_engine.pid"


def _read_pid(path: Path) -> int | None:
    return process_guard.read_pid(path)


# 空 pid 文件视为「引擎启动中、尚未写 pid」的新鲜度窗口。
# 引擎启动到 write_pid_file 实测 ~6s (license/风控加载)。A-6 收敛 (2026-09-22):
# 唯一权威 = common.singleflight.EMPTY_RESERVE_GRACE_S (原 30s, 五调用点取严统一
# 60s —— 宁等勿抢, 禁再分叉)。
_RESERVE_GRACE_SEC = singleflight.EMPTY_RESERVE_GRACE_S

# 平台门做成模块级常量: 测试要验另一平台的分支时 patch 本常量即可 ——
# 禁止在测试里 monkeypatch ``os.name``, 那是进程级单例, 会让 pathlib 在 Linux 上
# 实例化 WindowsPath 而在 teardown 崩 (踩坑台账 2026-08-22 / PR #3871)。
_IS_WINDOWS = os.name == "nt"

# ── 进程管理栈 (RD-601 收敛): 实现唯一权威家 = common/process_guard.py ──
# 本节全部为保名薄转发; 各函数体把钩子绑到**本模块全局名** (_tasklist_row /
# _proc_cmdline / _classify_engine_pid / pid_alive / _IS_WINDOWS), 使既有测试
# 的 monkeypatch 面 (patch launcher 属性即生效) 原样可用。


def _tasklist_row(pid: int) -> list[str] | None:
    """tasklist CSV 单行 (薄转发)。返回 None 有两义, 以共享 ``_tasklist_probe_failed`` 区分。"""
    return process_guard.tasklist_row(pid)


def _module_tasklist_probe(pid: int) -> tuple[list[str] | None, bool]:
    """把共享探测绑到本模块全局 ``_tasklist_row``（锁内取 row + 失败位）。"""
    return process_guard.probe_with_lock(_tasklist_row, pid)


def _proc_cmdline(pid: int) -> str | Unknown:
    """进程命令行 (薄转发)。wmic 缺失/超时 → PowerShell 回退 (MC-F1)。"""
    return process_guard.proc_cmdline(pid)


def _classify_engine_pid(pid: int) -> str:
    """判定 pid 身份: mc / foreign / unknown (特征薄转发).

    mc 引擎 cmdline = run_hft_engine + --paper-real (无 --ebb; ebb 姊妹引擎
    额外带 --ebb, 须区分, 防 mc 回收路径误杀 ebb 跨日常驻引擎)。
    cmdline 探测失败 (wmic 缺失/超时) → unknown, 调用方 fail-closed。
    """
    return process_guard.classify_engine_pid(
        pid,
        label="mc",
        required_markers=("run_hft_engine", "--paper-real"),
        forbidden_markers=("--ebb",),
        cmdline=_proc_cmdline,  # 模块全局 (测试 patch 面)
    )


def pid_alive(path: Path) -> bool:
    """pid 文件对应进程是否存活 **且确实是 mc 引擎** (C-04 公开化 2026-09-13).

    只比对 PID 号会被 pid 复用骗到 (机器重启后 pid 文件残留、旧号被别的进程占用):
    误判「已存活」→ 该账户永不重启 → T+1 卖出永不执行; 反向在回收路径上还会
    ``taskkill /F`` 掉一个无关的 python 进程 (审计 2026-08-22)。故 Windows 侧
    追加映像名校验; B8-W3 (2026-08-28) 再追加 cmdline 引擎特征校验 (ebb 侧
    _classify_engine_pid 先例移植) —— 映像名含 python 只排除了非 python 进程,
    pid 复用命中任意无辜 python 进程仍会误判存活。
    cmdline 不可得 (unknown) 保守认存活 (fail-closed, 与旧映像名行为一致,
    且与 _force_kill 的 unknown 拒杀判向一致)。
    """
    return process_guard.pid_file_alive(
        path,
        is_windows=_IS_WINDOWS,
        classify=_classify_engine_pid,
        tasklist_probe_hook=_module_tasklist_probe,
        log=logger,
    )


_pid_alive = pid_alive  # C-04 兼容别名 (跨域旧引用), 归零后退役


def _force_kill_engine(path: Path, *, graceful: bool = False) -> bool:
    """回收残留引擎进程 (cmdline 身份校验, 防 pid 漂移误杀他进程).

    ``graceful=True``（15:05 计划任务 --stop）先写优雅停机请求再等引擎自退，
    grace 到期回落强杀：paper journal 会话证据只有引擎自证排空后才清理，硬杀
    留下 ``.active.*`` 会让次日 09:28 拉起被健康检查以「未对账」拒启（实测）。
    启动期残留/看门狗回收保持强杀（缺省 False，行为逐字段不变）。

    R3-12 (tasklist 预清) 为 mc 侧判序: ``row is None`` 二义先分清再做身份
    判定 (防 watchdog 重拉 → 活引擎 + 新实例双开); ebb 保持 classify 先行,
    判序差异由两侧既有钉子锁定 (RD-601 收敛时有意保留)。
    """
    return process_guard.force_kill_engine(
        path,
        is_windows=_IS_WINDOWS,
        classify=_classify_engine_pid,
        is_alive=pid_alive,  # 模块全局 (测试 patch 面)
        label="mc",
        tasklist_preclear=True,
        tasklist_probe_hook=_module_tasklist_probe,
        graceful_request_file=(path.with_name(path.stem + ".stop.request") if graceful else None),
        log=logger,
    )


def stop_accounts(mc_cfg: McConfig) -> dict[str, Any]:
    """回收全部 5 账户引擎 (维护用; 无实例时 no-op 幂等)."""
    stopped: list[dict[str, Any]] = []
    for k in SERIES:
        pf = pid_file(mc_cfg, k)
        if not pf.exists():
            stopped.append({"k": k, "stopped": False, "reason": "no_pid_file"})
            continue
        if not pid_alive(pf):
            # 空 pid 文件且新鲜 = 引擎启动中尚未自写 pid (同 launch_accounts 的
            # _RESERVE_GRACE_SEC 窗口): 预留不能当 already_dead 回收, 否则引擎
            # 写 pid 后成孤儿进程、且运维被误导"已停"。陈旧空文件=启动即崩, 走清理。
            try:
                _st = pf.stat()
            except OSError:
                _st = None
            if (
                _st is not None
                and _st.st_size == 0
                and time.time() - _st.st_mtime < _RESERVE_GRACE_SEC
            ):
                stopped.append({"k": k, "stopped": False, "reason": "pid_reserved_starting"})
                continue
            with contextlib.suppress(OSError):
                pf.unlink()
            stopped.append({"k": k, "stopped": False, "reason": "already_dead"})
            continue
        if _force_kill_engine(pf, graceful=True):
            stopped.append({"k": k, "stopped": True, "reason": "ok"})
            continue
        # LV-B5-06: 回收失败按原因如实映射 (ebb.stop_ebb_engine 同款), 不再
        # 恒报 reason="ok" 误导运维「已停」。
        _pid = _read_pid(pf)
        if _pid is not None and _classify_engine_pid(_pid) == "unknown":
            stopped.append(
                {
                    "k": k,
                    "stopped": False,
                    "reason": "identity_unknown (cmdline 不可得, 拒杀拒清 pid)",
                }
            )
        else:
            stopped.append({"k": k, "stopped": False, "reason": "kill_failed (taskkill 后仍存活)"})
    return {"stopped": stopped}


def within_launch_window(now: _dt.datetime, mc_cfg: McConfig) -> bool:
    def _to_t(s: str) -> _dt.time:
        hh, mm = (int(x) for x in s.split(":"))
        return _dt.time(hh, mm)

    return _to_t(mc_cfg.launch_after) <= now.time() <= _to_t(mc_cfg.launch_before)


def build_launch_env(mc_cfg: McConfig, today: _dt.date, k: int, codes: list[str]) -> dict[str, str]:
    """账户 k 的引擎实例 env (隔离 socket/pid + paper 参数 + 策略).

    红线自证: 返回 dict 不含任何实盘门控变量; 且显式清空三个实盘开关,
    防继承宿主环境误开 (引擎互斥闸之外的第三道保险)。
    """
    del codes  # 标的不进 env (命令行参数)
    ed = mc_cfg.engine_dir_for(k)
    ed.mkdir(parents=True, exist_ok=True)
    mc_cfg.account_dir(k).mkdir(parents=True, exist_ok=True)
    mc_cfg.state_db_path(k).parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    # 子进程 PYTHONPATH 与计划任务 bat 同口径: 仓库根 + .venv site-packages
    # (跨端单实现 launcher_env, 24h 审计 20260825: 原实现只认 Windows 布局).
    # bat 走基础 pythonw (register_*_tasks._pythonw), 引擎子进程沿用
    # sys.executable → 无 venv site 则 nautilus_trader/psutil 等三方包
    # 全缺, 子进程在 import 期秒退 (2026-08-25 实跑实证); xtquant 由
    # env_utils.ensure_xtquant_package 按 .pth 机制自愈, 不在此列。
    from my_trader_pkg.intel.launcher_env import child_pythonpath as _child_pythonpath_fn

    _child_pythonpath = _child_pythonpath_fn(_MY_TRADER_ROOT)
    # Windows 下 strategy socket 必须是 TCP 规格 (ipc.socket_utils.parse_tcp_path),
    # 每账户独立端口 (19921+k) 避开主引擎 19880 / ebb 19881.
    strategy_sock = (
        f"tcp:127.0.0.1:{mc_cfg.strategy_port_base + k}"
        if _IS_WINDOWS
        else str(ed / f"mc{k}_strategy.sock")
    )
    env.update(
        {
            # 实盘门控显式清零 (资金安全第三道保险)
            "MT_LIVE_TRADING_ALLOW": "",
            "XTQUANT_ALLOW_LIVE_TRADING": "",
            "CTP_ALLOW_LIVE_TRADING": "",
            # paper-real 模式 (真实行情 + NT 原生 Sandbox 撮合)
            "MT_ENGINE_PAPER_REAL_QUOTES": "1",
            "MT_ENGINE_PAPER_TRADING": "0",
            "MT_ENGINE_FAKE_QUOTES": "",
            # 行情开关显式自足 (不依赖宿主 .env 继承): 数据开 / 交易关
            "XTQUANT_DATA_ENABLED": "1",
            "XTQUANT_TRADER_ENABLED": "0",
            # 2026-08-28 用户裁决: 废除「五户禁止抢一份全推」旧禁令 —— 单股订阅
            # 链路是 #4425 实证的引擎进程内零 tick 病根, 全推修复必须能到达五户。
            # 透传宿主解析值 (main 入口 load_channel_env 已把 .env 灌入本进程
            # os.environ, 时序早于本函数), 未配置时回落 "0" 保持默认关。旧硬编码
            # "0" 曾把 .env=1 压死, 致全推切换对 MC 五户从未生效 (08-28 盘中实证)。
            "XTQUANT_WHOLE_MARKET": "1" if env_bool("XTQUANT_WHOLE_MARKET", default=False) else "0",
            # D-12c (行情热路径设计集 §12.3c): MC 五户走池码表子集全推 ——
            # 官方支持合约代码列表, 整机 3 万+ tick/s 降到池内量级; 主引擎
            # 不设此键保持全市场. 回滚: 去掉本键 (=0) 即回退全市场订阅。
            "XTQUANT_WHOLE_POOL_ONLY": "1",
            # 行情活跃窗口 (2026-09-29 用户裁决): 窗口外退订全推做降载休眠 ——
            # 引擎进程仍常驻 (T+1 次日 09:35 卖出依赖 Sandbox 持仓存活), 只是
            # 不再被推。窗口判据唯一权威在引擎侧 (MT_QUOTE_ACTIVE_WINDOW),
            # 本处只把 McConfig 的窗口参数透传过去, 保持单源。
            "MT_QUOTE_ACTIVE_WINDOW": f"{mc_cfg.active_after}-{mc_cfg.active_before}",
            # 专用仿真账户参数
            "MT_PAPER_INITIAL_CASH": str(mc_cfg.initial_cash),
            "MT_STRATEGY_MC_ACCOUNT_TAG": account_tag(k),
            "MT_STRATEGY_MC_SERIES": str(k),
            # T-03 (2026-09-24 P0 止血): 就绪心跳目录显式注入 —— 引擎侧按
            # MT_INTEL_MC_ENGINE_READY_DIR 写 mc_engine_{k}.ready.json (liveness=pid@入口
            # 之外的 readiness 独立探针, 活/就绪分离, 设计原则 P5)。与 watchdog
            # 消费侧 (watchdog._ready_heartbeat) 同源, 禁双处硬编码推导。
            "MT_INTEL_MC_ENGINE_READY_DIR": str(mc_cfg.heartbeat_dir),
            "MT_STRATEGY_MC_POOL_DIR": str(mc_cfg.series_dir),
            "MT_STRATEGY_MC_ADVANCED_DIR": str(mc_cfg.pool_dir),
            "MT_STRATEGY_MC_ACCOUNTS_DIR": str(mc_cfg.account_dir(k)),
            # D-3 (2026-08-27): 每户独立 journal 状态库, 禁六进程共写
            # hx_state_paper.db (DLG/EPG 按 venue 键持久化, 共库五户撞行)
            "MT_STATE_DB": str(mc_cfg.state_db_path(k)),
            # 快照库同款隔离 (2026-09-14): 引擎周期 guard 快照 (snapshot_all
            # 带代际戳) 若共写 logs/engine_snapshot.db, 会与主引擎旧条目
            # (generation=None 直存代) 混合代际 → 主引擎 startup_restore
            # 代际校验拒绝恢复 → fail-closed 拒启 (当日实证: fat_finger 键
            # 被五户持续刷新, 主引擎连续两代死于 restore failed)。
            "MT_SNAPSHOT_DB_DIR": str(ed),
            "MT_STRATEGY_MC_EXIT_TIME": mc_cfg.exit_time,
            "MT_STRATEGY_MC_FIRST_WINDOW": mc_cfg.first_window,
            "MT_STRATEGY_MC_WINDOW_STEP_MINUTES": str(mc_cfg.window_step_minutes),
            "MT_STRATEGY_MC_LAST_WINDOW": mc_cfg.last_window,
            "MT_STRATEGY_MC_BUY_QTY": str(mc_cfg.buy_qty_shares),
            "MT_STRATEGY_MC_BUY_GRACE_SECS": str(mc_cfg.buy_grace_secs),
            # 动能确认策略 (每账户单实例多标的)
            "MT_HFT_STRATEGIES": mc_cfg.strategy,
            # 隔离 socket/pid/审计 (与主引擎/其他账户零冲突)
            "MT_IPC_EVENTS_SOCK": str(ed / f"mc{k}_events.sock"),
            "MT_IPC_CMDS_SOCK": str(ed / f"mc{k}_cmds.sock"),
            # events/cmds 端口必须显式隔离: Windows 上 ipc.engine_server 的分支
            # 直接 bind 127.0.0.1:<port> 且**完全忽略**上面两个 socket 文件路径,
            # 端口回落默认 19876/19877 → 5 账户与主引擎互抢; 又因 SO_REUSEADDR
            # 允许重复绑定, 表现为事件流串台 / Web 下发的平仓·急停命令投给仿真
            # 引擎并正常 ack (审计 2026-08-22)。
            "MT_IPC_EVENTS_PORT": str(mc_cfg.events_port_base + k),
            "MT_IPC_CMDS_PORT": str(mc_cfg.cmds_port_base + k),
            # D-12a: metrics HTTP 端口隔离 —— 修前六进程全撞默认 9100,
            # 五个仿真引擎指标静默丢失 (metrics_server 绑定失败不崩)。
            "MT_METRICS_PORT": str(mc_cfg.metrics_port_base + k),
            # 策略尝试次数上限透传 (原先 McConfig 有值却无通道, 参数快照说谎)
            "MT_STRATEGY_MC_MAX_BUY_ATTEMPTS": str(mc_cfg.max_buy_attempts),
            "MT_STRATEGY_MC_MAX_SELL_ATTEMPTS": str(mc_cfg.max_sell_attempts),
            # 真钱账户语义: 账户级资金池权威在策略层 (NT Sandbox 按 venue 建 CASH
            # 账户无法跨所共享, 而真实 A 股账户是单一资金池), 故把总额/仓位上限/
            # 费用缓冲透传给策略, 由它执行 1000 万硬约束 (2026-08-22 用户裁决)。
            "MT_STRATEGY_MC_INITIAL_CASH": str(mc_cfg.initial_cash),
            "MT_STRATEGY_MC_POSITION_CAP_PCT": str(mc_cfg.position_cap_pct),
            "MT_STRATEGY_MC_FEE_BUFFER_BPS": str(mc_cfg.fee_buffer_bps),
            "MT_STRATEGY_MC_ORDER_TIMEOUT_SECS": str(mc_cfg.order_timeout_secs),
            # 与日报同口径的费率 (策略据此推导可用现金, 分叉会让两侧资金长期不一致)
            "MT_STRATEGY_MC_COMMISSION_BPS": str(mc_cfg.commission_bps),
            "MT_STRATEGY_MC_STAMP_TAX_BPS": str(mc_cfg.stamp_tax_bps),
            "MT_STRATEGY_MC_TRANSFER_FEE_BPS": str(mc_cfg.transfer_fee_bps),
            # 覆盖宿主 .env / risk.yaml 残留的 3 万单笔限额 (2026-08-24
            # 实证: 未覆盖则 RiskEngine MAX_NOTIONAL_PER_ORDER=¥30000,
            # 动能确认约 100 万买单全拒). 用户裁决 200 万.
            "MT_RISK_MAX_NOTIONAL_PER_ORDER": str(int(PAPER_SIM_MAX_NOTIONAL_PER_ORDER)),
            "MT_RISK_MAX_NOTIONAL_PER_INST": str(int(PAPER_SIM_MAX_NOTIONAL_PER_ORDER)),
            "MT_RISK_FAT_FINGER_MAX_NOTIONAL": str(int(PAPER_SIM_MAX_NOTIONAL_PER_ORDER)),
            # 冷启动无成交样本时不 fail-closed (与 paper runner 同口径)
            "MT_RISK_FAT_FINGER_STRICT_ON_INSUFFICIENT": "0",
            # 宿主 .env 曾把日亏钉在 2000, 100 万仓位轻轻一晃即停机
            "MT_RISK_MAX_DAILY_LOSS": str(int(PAPER_SIM_MAX_NOTIONAL_PER_ORDER)),
            # 引擎宇宙走文件 (命令行 32767 字符上限装不下全市场): 覆盖当日初级池
            # 全量 ∪ 高级池, 使入池标的必定已注册 instrument —— Sandbox 只在
            # connect() 时把 cache 的 instrument 灌进撮合引擎, 运行期补注册进不去。
            "MT_UNIVERSE_FILE": str(universe_file(mc_cfg, k, today)),
            "MT_IPC_STRATEGY_SOCKET": strategy_sock,
            "MT_ENGINE_PID_FILE": str(pid_file(mc_cfg, k)),
            "MT_AUDIT_LOG": str(ed / f"mc{k}_commands_{today.strftime('%Y%m%d')}.log"),
            # #3999 后入口是 my_trader_pkg.run_hft_engine; 直接跑 .py 会把
            # my_trader_pkg/ 放进 sys.path[0], import my_trader_pkg 失败秒退。
            "PYTHONPATH": _child_pythonpath,
        }
    )
    return env


def _venv_python() -> str:
    """引擎子进程解释器: 权威 venv python (薄转发, RD-601 收敛)。

    计划任务 bat 经 ``register_*_tasks._pythonw`` 用**基础** pythonw 拉起
    本 launcher, ``sys.executable`` 即基础解释器; 而 ``run_hft_engine``
    的解释器守卫 (interpreter_guard, #3999) 只放行 ``my_trader/.venv`` →
    基础解释器子进程 FATAL 秒退 (2026-08-25 实跑实证)。venv 缺失时回落
    ``sys.executable`` (本机开发者直接以 venv 跑 launcher 的场景不变)。
    """
    return process_guard.venv_python(_MY_TRADER_ROOT, is_windows=_IS_WINDOWS)


def _pid_file_ref(path: Path) -> tuple[int, None] | None:
    """pid 文件 → (pid, None); 空/不可解析 → None（共享原语 read_holder 形态）。"""
    pid = _read_pid(path)
    return (pid, None) if pid is not None else None


def build_command(mc_cfg: McConfig, codes: list[str]) -> list[str]:
    del mc_cfg
    return [
        _venv_python(),
        "-m",
        "my_trader_pkg.run_hft_engine",
        "--paper-real",
        *codes,
    ]


def _finish(mc_cfg: McConfig, today: _dt.date, result: dict[str, Any]) -> int:
    """拉起结果统一收口: 心跳留痕 + 分级日志 + 退出码.

    计划任务经 run_hidden.vbs 由 pythonw 执行, ``sys.stdout`` 为 None → 原实现
    所有拒拉原因只 ``print`` 等于静默丢弃, 且恒 rc=0、不写心跳, 于是「09:20 池链
    失败 → 五账户全天空转」表现为任务成功、错误日志为空 (审计 2026-08-22)。
    """
    reason = str(result.get("reason") or "")
    upstream_failed = bool(result.get("upstream_failed")) or reason in _UPSTREAM_FAILURE_REASONS
    # blocked = 运行面前提不满足而**主动阻断**（如 paper 运行面未验收），与「上游池链
    # 故障」和「预期空池」都不同层：必须非零退出 + 心跳显式留痕，否则计划任务显示
    # 成功、运维无从分辨是空池日还是引擎拉不起来。字段与分层 ERROR 日志的唯一权威
    # 在 launch_preflight.blocked_heartbeat_fields（launcher 只做落盘与退出码收口）。
    blocked_fields = blocked_heartbeat_fields(result)
    payload: dict[str, Any] = {
        "ts": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
        "date": today.isoformat(),
        "launched": bool(result.get("launched")),
        "reason": reason,
        "upstream_failed": upstream_failed,
        "accounts": result.get("accounts", []),
    }
    if blocked_fields:
        payload.update(blocked_fields)
    atomic_write_json(mc_cfg.heartbeat_dir / "mc_launch.json", payload)
    if upstream_failed:
        logger.error("拉起中止: 上游池链产物缺失 (reason=%s) —— 先跑 pool_chain chain", reason)
    elif not blocked_fields:
        if result.get("launched"):
            logger.info("拉起完成 (reason=%s)", reason)
        else:
            logger.info("未拉起 (预期状态, reason=%s)", reason)
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return 1 if (upstream_failed or bool(blocked_fields)) else 0


def _detect_gap(mc_cfg: McConfig, k: int, today: _dt.date) -> list[str]:
    """昨日账本仍有持仓但引擎需重启 → 检测受影响标的（只检测，不落 gap 文件）.

    返回受影响的标的列表 (空 = 无 gap)。

    分工修订 (2026-09-30 审计 R3 A1): 跨日恢复链 (N4 装配接线, #6761) 落地 +
    15:05 collect 回收后, 每晨冷启动是**常态**而非事故 —— 拉起期无从判恢复成败,
    预写 gap 文件会把「恢复成功」也留痕成「持仓已清零」(日报假报 + restore 验收
    口径「无 gap_* 新增」每日必假阳性 + gap 文件无清理方无限累积)。
    真损失的唯一权威留痕 = 策略侧 ``_load_ledgers``: 它对比 ``portfolio.net_position``
    确认组合确实为空后写 gap 文件 (含虚拟卖出登记), 恢复成功则不写。
    """
    ad = mc_cfg.account_dir(k)
    if not ad.exists():
        return []
    from my_trader_pkg.intel.momentum_confirm.restore import ledger_open_qty

    affected: list[str] = []
    for f in sorted(ad.glob("*.json")):
        if f.name.startswith("gap_"):
            continue
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.debug("gap 检测账本读取失败, 跳过 %s: %r", f.name, e)
            continue
        qty = ledger_open_qty(data)
        if not is_unknown(qty) and qty > 0:
            affected.append(str(data.get("code", f.name)))
    return affected


#: 每次拉起写入的**运行分隔 banner** 边框（P1-04）。
_ENGINE_LOG_BANNER_SEP = "=" * 78


def _open_engine_log(out_log: Path, k: int) -> int:
    """打开（或创建）本户当日引擎日志并**追加运行分隔 banner**，返回交子进程的 fd。

    P1-04（2026-09-24 平台总谱 · 证据保全；验收门 SPEC E5「启动期日志注入后 30min 仍可 grep 到」）：

    · **append-only**：只用 ``O_APPEND``，任何分支都不截断 —— 重启**不得**抹掉当日早先窗口。
      事故实证（SPEC §1.7）：k1 日志 12:25 = 36KB / line125=``12:25:14 启动`` →
      12:31 = **1.17MB** / line125=``12:26:10 启动`` ⇒ 前缀被**就地重写**。
    · **运行分隔 banner**：每次拉起写一条带**拉起时刻 + 拉起方 pid**的分隔行 ——
      同一文件里的多代运行由此**可判读**（否则只能靠时间戳猜代际，正是 R8「同一秒启动未定因」的成因）。
    · **写入方指纹**：banner 含 pid ⇒ 若再次发生「前缀被就地重写」，据 banner 序列即可判定
      **是在哪次拉起之后、被哪个 pid 改写**（本次侦察未能定位改写方；留下指纹让下次现场自证）。

    注意：banner 写失败**不得**阻断拉起（它只影响可判读性，不影响交易链路）——
    但失败必须可见（WARNING），不得静默。
    """
    out_log.parent.mkdir(parents=True, exist_ok=True)
    ts = _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    banner = (
        f"\n{_ENGINE_LOG_BANNER_SEP}\n"
        f"[MC 引擎日志] 运行分隔 banner | 账户 k={k} | 拉起时刻 {ts.isoformat(timespec='seconds')} "
        f"| 拉起方 pid={os.getpid()} | 目标 {out_log.name}\n"
        f"{_ENGINE_LOG_BANNER_SEP}\n"
    )
    fd = os.open(out_log, os.O_WRONLY | os.O_CREAT | os.O_APPEND)
    try:
        os.write(fd, banner.encode("utf-8", errors="replace"))
    except OSError as exc:
        logger.warning("引擎日志 banner 写入失败（拉起继续）: %s: %s", type(exc).__name__, exc)
    return fd


def launch_accounts(
    mc_cfg: McConfig,
    today: _dt.date,
    codes: list[str],
    *,
    now: _dt.datetime | None = None,
    dry_run: bool = False,
    force: bool = False,
    universes: dict[int, list[str]] | None = None,
    codes_by_account: dict[int, list[str]] | None = None,  # 逐户命令行码, 缺键回落 codes
) -> dict[str, Any]:
    """拉起 5 个账户引擎 (detached). 返回 {launched, accounts:[{k, reason, pid}]}.
    空池合法: codes 与逐户码皆空 → 全部拒拉 (引擎常驻设计下, 昨日引擎仍在则自然跳过;
    引擎已死且空池 → 无持仓可卖, 重启无意义)。
    ``universes`` 是**逐户**宇宙映射 ``{k: [码…]}``（``build_universes`` 产物，N5 起含该户账本持仓）
    —— 共用一份即等于把别户持仓塞进本户可交易面；缺键回落 ``codes``（旧调用点零变化）。
    命令行码取 ``codes_by_account[k] or codes``（无池持仓恢复用，缺键回落 ``codes``）。
    """
    now = now or _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    if now.tzinfo is not None:
        now = now.replace(tzinfo=None)
    if not codes and not any((codes_by_account or {}).get(k) for k in SERIES):
        return {"launched": False, "reason": "empty_codes (空池合法, 禁止凑池)", "accounts": []}
    if not force:
        if not is_trading_day(now):  # 债-09: 日历单源 (周末+法定节假日), 调休补班正常放行
            return {"launched": False, "reason": "weekend", "accounts": []}
        if not within_launch_window(now, mc_cfg):
            return {
                "launched": False,
                "reason": f"outside_launch_window ({mc_cfg.launch_after}~{mc_cfg.launch_before})",
                "accounts": [],
            }
    mc_cfg.ensure_dirs()
    accounts: list[dict[str, Any]] = []
    launched_any = False
    log_dir = runtime_log_dir(root=_MY_TRADER_ROOT)
    log_dir.mkdir(parents=True, exist_ok=True)
    for k in SERIES:
        pf = pid_file(mc_cfg, k)
        if pf.exists():
            if pid_alive(pf):
                # 常驻设计: 昨日拉起至今存活 = 期望状态, 直接跳过 (勿当残留回收)
                accounts.append({"k": k, "launched": False, "reason": "engine_already_running"})
                continue
            # 空 pid 文件: 引擎 write_pid_file 前的正常窗口 (pid 由引擎自写,
            # 见下方 O_EXCL 处注释) —— mtime 新鲜视为对手预留中拒拉, 陈旧
            # (引擎没写到 pid 就崩了) 才落入下方清理自愈 (同 ebb._reserve_pid_file)。
            try:
                _st = pf.stat()
                if _st.st_size == 0 and time.time() - _st.st_mtime < _RESERVE_GRACE_SEC:
                    accounts.append(
                        {"k": k, "launched": False, "reason": "pid_reserved_concurrent"}
                    )
                    continue
            except OSError as e:
                # stat 持续失败（ACL/杀软锁文件）≠ 对手预留中 —— 报「预留中」
                # 会把该账户静默饿死且原因误导运维。仍拒拉（安全侧：无法判定
                # 就不双拉），但用可辨识原因 + warning 留痕提示人工介入。
                logger.warning("pid 文件 stat 失败, 拒拉待人工核对 (k=%s): %r", k, e)
                accounts.append({"k": k, "launched": False, "reason": "pid_file_unreadable"})
                continue
            # 死 pid 文件 (引擎已退/拉起后即崩): **不在此处清理** (LV-B5-03) ——
            # 清理收敛到下方 O_EXCL 冲突分支 (ebb._reserve_pid_file 同款)。
            # 预清理与 O_EXCL 之间隔宇宙写盘/gap 检测/慢探测, 对手可在窗口内
            # 抢注, A 的 unlink 会误删活 pid 文件 (甚至 B 引擎已写好的自 pid)
            # → 双 Popen / 孤儿引擎 (ebb/launcher.py 同族注释有记载)。
            # 死残留由 O_EXCL 冲突分支判活后清理重试一次, 自愈语义不变。
        # 宇宙文件先落盘 (env 里的 MT_UNIVERSE_FILE 指向它): 命令行只带前 N,
        # 文件带**该户**全量宇宙 (初级池 ∪ 高级池 ∪ 该户账本持仓), 保证
        # 「入池标的 + 在手持仓」都有 instrument 可交易 (N5)。
        if not (account_codes := (codes_by_account or {}).get(k) or codes):
            continue
        if not dry_run:
            write_universe_file(mc_cfg, k, today, (universes or {}).get(k) or account_codes)
        cmd = build_command(mc_cfg, account_codes)
        env = build_launch_env(mc_cfg, today, k, account_codes)
        if dry_run:
            # dry-run 零副作用: 不写 pid/gap/日志, 只回显计划
            accounts.append({"k": k, "launched": False, "reason": "dry_run", "cmd": cmd[:2]})
            continue
        gaps = _detect_gap(mc_cfg, k, today)
        if gaps:
            logger.info(
                "账户 %d 账本持仓 %d 只待恢复链重建（N4）；若恢复失败由策略侧 "
                "_load_ledgers 对比组合视图后写 gap 留痕（拉起期不预写，防恢复成功被假报清零）",
                k,
                len(gaps),
            )
        out_log = log_dir / f"mc_engine_{k}_{today.strftime('%Y%m%d')}.log"
        flags = 0
        if _IS_WINDOWS:
            # CREATE_NO_WINDOW 而非 DETACHED_PROCESS (2026-09-15 弹窗风暴实证):
            # uv venv 的 python.exe 是 trampoline 转发进程 —— DETACHED 下自身
            # 无控制台可继承, 转发的真实解释器会另开一个**可见**控制台窗口
            # (五户引擎每次重拉弹五窗, 秒级; 同组 +CREATE_NO_WINDOW 仍弹,
            # 去掉 DETACHED 后实测 0 窗)。CREATE_NO_WINDOW 给 trampoline 一个
            # 隐藏控制台供转发进程继承; 引擎仍持独立控制台, 不随 launcher 退。
            flags = 0x08000000 | 0x00000200  # CREATE_NO_WINDOW | CREATE_NEW_PROCESS_GROUP

        # 同一生命周期 OS 锁内复用 O_EXCL 预留随机子凭据；绝不预写 uv trampoline PID。
        # 子仅在凭据精确匹配后接管，并保持 OS 锁到最终写盘完成。
        # 未消费的能力未知态不按60秒回收；已知 Popen 失败才撤销本次预留。
        # pf 经具名函数在循环体内即时绑定 (ruff B023/mypy 双合规); pid_alive 仍走
        # 模块全局 (测试 patch 面)
        def _pf_alive(_pid: int, _extra: object, _pf: Path = pf) -> bool:
            return pid_alive(_pf)

        token = singleflight.new_engine_start_token()
        reserved = singleflight.reserve_engine_start(
            pf,
            token=token,
            read_holder=_pid_file_ref,
            holder_alive=_pf_alive,
            log=logger,
            tag=f"mc.reserve.k{k}",
        ).acquired
        if not reserved:
            accounts.append({"k": k, "launched": False, "reason": "pid_reserved_concurrent"})
            continue
        env[singleflight.ENGINE_START_TOKEN_ENV] = token
        fd = None
        try:
            fd = _open_engine_log(out_log, k)
            proc = subprocess.Popen(  # nosec B603 —— 参数全部由本模块构造, 无外部输入
                cmd,
                env=env,
                stdout=fd,
                stderr=subprocess.STDOUT,
                cwd=str(_MY_TRADER_ROOT),
                creationflags=flags,
                start_new_session=not _IS_WINDOWS,
            )
        except Exception:
            singleflight.cancel_engine_start(pf, token)
            raise
        finally:
            if fd is not None:
                os.close(fd)
        # pid 文件不预写 proc.pid (trampoline 语义见上方 O_EXCL 注释);
        # meta 里的 pid 是 trampoline pid, 仅审计留痕, 存活判定以 pid 文件为准。
        meta = {
            "date": today.isoformat(),
            "pid": proc.pid,
            "k": k,
            "account_tag": account_tag(k),
            "codes": list(account_codes),
            "strategies": mc_cfg.strategy,
            "initial_cash": mc_cfg.initial_cash,
            "gap_codes": gaps,
            "launched_at": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "log": str(out_log),
        }
        atomic_write_json(
            mc_cfg.engine_dir_for(k) / f"launch_{today.strftime('%Y%m%d')}.json", meta
        )
        accounts.append({"k": k, "launched": True, "reason": "ok", "pid": proc.pid})
        launched_any = True
        logger.info("账户 %d 引擎已拉起 pid=%d 标的=%d 只", k, proc.pid, len(account_codes))
    return {"launched": launched_any, "reason": "ok", "accounts": accounts}


def status(mc_cfg: McConfig) -> dict[str, Any]:
    rows = []
    for k in SERIES:
        pf = pid_file(mc_cfg, k)
        rows.append(
            {
                "k": k,
                "account_tag": account_tag(k),
                "pid": _read_pid(pf) if pf.exists() else None,
                "alive": bool(pf.exists()) and pid_alive(pf),
            }
        )
    return {"accounts": rows}


def upstream_missing_reason(mc_cfg: McConfig, today: _dt.date, adv_ready: bool) -> str:
    """区分上游池链失败的三种形态 (2026-09-24 P0)。

    - ``no_primary_pool``        初级池产物文件不存在 ⇒ chain 未跑到/卡死在初级段
    - ``advanced_missing_after_wait`` 初级池在, 但高级池等满超时仍缺 ⇒ chain 卡在高级段
    - ``primary_pool_empty``     初级池文件在且高级池已落盘, 但初级池代码为空 ⇒ 池内容异常

    原实现只回 ``no_primary_pool`` 一种, 且**丢弃** ``_wait_advanced`` 的返回值,
    使高级池超时这一独立信号在 launcher 侧不可见 (事故当天初/高级池**同缺**,
    仅凭单一 reason 无从判断断点在哪一段)。
    """
    stamp = today.strftime("%Y%m%d")
    if not (mc_cfg.pool_dir / f"mc_primary_{stamp}.json").exists():
        return "no_primary_pool"
    if not adv_ready or not (mc_cfg.pool_dir / f"advanced_{stamp}.json").exists():
        return "advanced_missing_after_wait"
    return "primary_pool_empty"


def _has_open_positions(mc_cfg: McConfig) -> bool:
    """任一账户账本仍有持仓 (昨日买入待次日卖出) → 引擎须拉起接力卖出."""
    from my_trader_pkg.intel.momentum_confirm.restore import ledger_open_qty

    for k in SERIES:
        ad = mc_cfg.account_dir(k)
        if not ad.exists():
            continue
        for f in sorted(ad.glob("*.json")):
            if f.name.startswith("gap_"):
                continue
            try:
                data = json.loads(f.read_text(encoding="utf-8"))
            except (OSError, ValueError) as e:
                logger.debug("持仓检测账本读取失败, 跳过 %s: %r", f.name, e)
                continue
            qty = ledger_open_qty(data)
            if is_unknown(qty) or qty > 0:
                # 未知持仓不得当零仓：按有仓保守处理，避免误拒/误清。
                return True
    return False


def _chain_advanced_fresh(
    mc_cfg: McConfig, today: _dt.date, *, now: _dt.datetime | None = None
) -> bool:
    """双条件的**第二条件**（P1-02）：池链**高级段**心跳新鲜且属今日。

    为什么用**段级**文件（`mc_chain_advanced.json`）而不是 rollup `mc_chain.json`：
    rollup 由 primary → intermediate → advanced **依次覆写** —— 只凭它的 mtime 新鲜
    **分不清**「advanced 已完成」还是「primary 刚写」，那正是 P-20260827-10
    「把上游完成时间当确定值用」的同型误判。段级文件由 P2-02（#6257）落盘。

    判据（任一不满足即 False，**fail-closed 到「未就绪」**）：
    ① 文件存在；② `date == today`（防用隔日残件冒充今日）；
    ③ `ts` 可解析且 `now - ts <= _ADVANCED_CHAIN_STALE_SEC`（缺失/不可解析 ⇒ False）。
    """
    path = mc_cfg.heartbeat_dir / "mc_chain_advanced.json"
    if not path.exists():
        return False
    try:
        data = json.loads(path.read_text("utf-8"))
    except (OSError, ValueError):
        return False
    if data.get("date") != today.isoformat():
        return False
    try:
        ts = _dt.datetime.fromisoformat(str(data.get("ts")))
    except (TypeError, ValueError):
        return False
    ref = now or _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    return (ref - ts).total_seconds() <= _ADVANCED_CHAIN_STALE_SEC


def _wait_advanced(
    mc_cfg: McConfig,
    today: _dt.date,
    timeout: float = _ADVANCED_WAIT_SECS,
    *,
    require_chain_heartbeat: bool = True,
) -> bool:
    """**双条件**有界等待（P1-02，SPEC §3.2-2 / P-20260827-10 配方）。

    条件 = ① 高级池产物存在 **AND** ② 池链高级段心跳新鲜（`mc_chain_advanced.json`）。

    为什么加第二条：只等产物文件「存在」会把「文件刚被创建、内容尚未写完 / 上游其实
    还停在初级段」当成就绪（P-20260827-10 的「rc=0/文件在 ≠ 跑成」同族）。心跳带
    `stage` 与 `ts`，能表达「advanced 这一段确实完成过」。

    `require_chain_heartbeat=False` 是**显式降级开关**（对齐配方「开关禁用」例）：
    心跳目录不可用（如外部编排自管心跳）时，仍保留原有的单条件行为。
    前三个位置参数**保持不变** —— 既有测试以
    `lambda cfg, today, timeout=60.0: ...` 形式打桩（`test_pool_branch_gaps_*:612`），
    改签名会打红它们。
    """
    import time

    path = mc_cfg.pool_dir / f"advanced_{today.strftime('%Y%m%d')}.json"

    def _ready() -> bool:
        if not path.exists():
            return False
        if not require_chain_heartbeat:
            return True
        return _chain_advanced_fresh(mc_cfg, today)

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if _ready():
            return True
        time.sleep(_ADVANCED_POLL_SECS)
    return _ready()


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.env_utils import load_channel_env

    _cur = Path(__file__).resolve().parents[2]
    load_channel_env(_cur, _cur.parent)
    parser = argparse.ArgumentParser(description="动能确认 5 账户仿真引擎拉起器")
    parser.add_argument("--date", default="", help="YYYYMMDD (默认今日)")
    parser.add_argument("--dry-run", action="store_true", help="只打印计划不拉起")
    parser.add_argument(
        "--force", action="store_true", help="跳过拉起窗口/周末/交易日守卫 (人工恢复用)"
    )
    parser.add_argument("--stop", action="store_true", help="回收全部账户引擎 (维护用)")
    parser.add_argument("--status", action="store_true", help="查看 5 账户引擎存活状态")
    parser.add_argument(
        "--assembly-selfcheck",
        action="store_true",
        help="单引擎 dry-run 装配自检（只验 TradingNode build + T-03 就绪心跳链路；"
        "合成行情、无业务策略，order_chain_unavailable=true，绝不冒充 paper/订单链证据）",
    )
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    mc_cfg = McConfig.from_env()
    if args.status:
        print(json.dumps(status(mc_cfg), ensure_ascii=False, indent=2, allow_nan=False))
        return 0
    try:
        today = _parse_biz_date(args.date)  # 20261004 24h 审计: 非法 --date 护栏
    except ValueError:
        print(f"[mc] 非法 --date（须 YYYYMMDD）: {args.date!r}", file=sys.stderr)
        return 2
    if args.stop:
        result = stop_accounts(mc_cfg)
        artifacts_ok = _stop_artifacts.write_stop_artifacts(mc_cfg, today, result)
        print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
        return 0 if artifacts_ok and _stop_artifacts.stop_result_ok(result) else 1
    if args.assembly_selfcheck:
        # 与交易日/拉起窗口/池链解耦：自检只验证引擎装配段与心跳链路是否可用，
        # 不读池、不 spawn 五户、不写生产心跳（见 run_assembly_selfcheck 隔离说明）。
        selfcheck = run_assembly_selfcheck(mc_cfg, today)
        print(json.dumps(selfcheck, ensure_ascii=False, indent=2, allow_nan=False))
        return 0 if selfcheck.get("ok") else 1
    if not args.force:
        try:
            from my_trader_pkg.market.trading_session import is_trading_day

            if not is_trading_day(_dt.datetime.combine(today, _dt.time(9, 30))):
                return _finish(
                    mc_cfg, today, {"launched": False, "reason": "not_trading_day", "accounts": []}
                )
        except Exception as e:
            logger.warning("交易日判定失败, 按交易日继续: %r", e)
    _wait_advanced_result = _wait_advanced(mc_cfg, today)
    codes = _load_primary_top(mc_cfg, today)
    if is_unknown(codes):
        # 未知 ≠ 空池：读炸了按上游真故障处理（非零退出 + 独立 reason），绝不
        # 走下面的「空池合法」分支静默跳过 —— 那会把池链写出损坏伪装成空池日。
        logger.error("初级池读取失败 (%s): 拒绝拉起 —— 读取失败不当作空池", codes.reason)
        return _finish(
            mc_cfg,
            today,
            {"launched": False, "reason": "primary_pool_read_failed", "accounts": []},
        )
    if not codes:
        # 2026-09-24 P0: 原实现丢弃 _wait_advanced 返回值 + 单一 reason ⇒
        # 高级池超时信号在 launcher 侧完全不可见 (见 upstream_missing_reason)。
        return _finish(
            mc_cfg,
            today,
            {
                "launched": False,
                "reason": upstream_missing_reason(mc_cfg, today, _wait_advanced_result),
                "accounts": [],
            },
        )
    if not _has_open_positions(mc_cfg):
        from my_trader_pkg.intel.momentum_confirm._chain_attempt import ChainAttempt

        refusal = ChainAttempt(mc_cfg, today).launch_refusal()
        if refusal is not None:
            return _finish(mc_cfg, today, refusal)
    # 运行面 preflight（#9836 / G5-b）：真拉起前确认 paper 运行面已验收。未验收 ⇒
    # 显式阻断并留痕，**绝不** spawn 五户让它们数秒后 rc=1 再清掉就绪心跳（假象源）。
    # `--dry-run` 只打印计划、零 Popen，不进入本阻断（保持既有计划语义）。
    if not args.dry_run:
        _face_refusal = paper_run_face_refusal(mode="paper_real")
        if _face_refusal is not None:
            return _finish(mc_cfg, today, _face_refusal)
    try:
        # N5: 逐户宇宙（池 ∪ 该户账本持仓）—— 持仓标的当日不在池内时，只有靠它
        # 才会被注册成 instrument，否则 NT 启动对账静默跳过 → 恢复降级。
        universes = build_universes(mc_cfg, today)
    except PrimaryPoolUnavailableError as exc:
        # 初级池首读成功后到逐户装配之间回落成不可读（写坏/被替换）：同样按未知处理，
        # 不拿「部分可读」的初级池去拉五户引擎。
        logger.error("初级池读取失败 (%s): 拒绝拉起 —— 宇宙装配不降级空宇宙", exc)
        return _finish(
            mc_cfg,
            today,
            {"launched": False, "reason": "primary_pool_read_failed", "accounts": []},
        )
    result = launch_accounts(
        mc_cfg,
        today,
        codes,
        dry_run=args.dry_run,
        force=args.force,
        universes=universes,
    )
    return _finish(mc_cfg, today, result)


__all__ = [
    "PAPER_RUN_FACE_REFUSAL_REASON",
    "account_tag",
    "build_command",
    "build_launch_env",
    "build_selfcheck_env",
    "build_universe",
    "build_universes",
    "engine_entry_path",
    "launch_accounts",
    "main",
    "paper_run_face_accepted",
    "paper_run_face_refusal",
    "pid_file",
    "run_assembly_selfcheck",
    "status",
    "stop_accounts",
    "within_launch_window",
]


if __name__ == "__main__":
    sys.exit(main())
