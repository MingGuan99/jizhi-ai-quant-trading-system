"""动能确认引擎自愈 watchdog (盘中每 5 分钟, 2026-08-26).

背景 (2026-08-26 实证): MC 五户引擎存在两类盘中失效, 而
``mynautilustrader_mc_launch`` 计划任务每日 09:28 一次、intel 批心跳
watchdog 不监控引擎进程 —— 失效后全天无人拉起 (08-26 户1 10:38 死亡
3 小时无告警实锤):

1. **进程死亡**: 引擎静默退出 (pid 消失) —— 本 watchdog 直接拉起
   (复用 ``launcher.launch_accounts`` 的幂等语义: 死户拉起、活户跳过)。
2. **行情推送零到达 (stale 循环)**: xtdata 订阅推送整连接零 tick,
   引擎自身每分钟 ``_disconnect_and_reconnect`` 重连**不能自愈**
   (08-24/25/26 三天全天 stale 实证), 而进程重启即恢复 (08-26
   13:52 / 14:13 两轮重启实证)。判据: 当日引擎日志最近 10 分钟
   >= ``_STALE_THRESHOLD`` 次「触发重连」(≈每分钟一次 = stale 循环)。

红线: **持仓保护** —— 病态户账本有 open 持仓时只告警不重启
(重启 = Sandbox 状态丢失 = 持仓 gap 作废, 且 T+1 卖出依赖持仓存活;
进程死亡路径不受此限 —— 死引擎的持仓本就无人卖出, 拉起至少恢复
能力, gap 留痕与现状等价)。重启冷却 ``_RESTART_COOLDOWN_SEC``
防旧日志 stale 行把刚拉起的引擎又判病态 (日志 append 共享, 旧
stale 行仍在窗口内)。

时段守卫: 交易日 09:26-15:05 才动作; 病态检测仅连续竞价时段
(09:30-11:30 / 13:00-15:00, 午休零推送是正常态)。非动作时段写
skip 心跳退出 —— 心跳永远新鲜, intel_batch_watchdog 的 age 判定
(0.2h) 全天无收盘后误报。

用法:
    python -m my_trader_pkg.intel.momentum_confirm.watchdog [--dry-run]
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import logging
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

from my_trader_pkg.common.atomic_io import atomic_write_json
from my_trader_pkg.common.runtime_paths import log_dir as runtime_log_dir
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_str
from my_trader_pkg.intel.momentum_confirm.config import (
    SERIES,
    McConfig,
)
from my_trader_pkg.intel.momentum_confirm.launcher import (
    _force_kill_engine,
    build_universes,
    launch_accounts,
    pid_alive,
    pid_file,
)
from my_trader_pkg.intel.momentum_confirm.launcher import (
    _load_primary_top as _launcher_load_primary_top,
)
from my_trader_pkg.intel.momentum_confirm.universe import PrimaryPoolUnavailableError

logger = logging.getLogger("intel.momentum_confirm.watchdog")

_MY_TRADER_ROOT = Path(__file__).resolve().parents[3]

# ---- 守护窗 (引擎生命周期: 09:28 拉起 → 跨日常驻; 15:05 后当日新决策
# 已停, 死亡留给次日 09:28 计划任务, 避免收盘重启后无人盯到收盘) ----
_GUARD_AFTER = "09:26"
_GUARD_BEFORE = "15:05"

# ---- 病态判据: 日志尾 stale 重连频率 ----
_STALE_WINDOW_SEC = 600.0  # 观察窗 (10 分钟)
_STALE_THRESHOLD = 6  # 窗口内「触发重连」次数 >= 此值 = stale 循环
_LOG_TAIL_BYTES = 512 * 1024  # 读日志尾 512KB (10 分钟 stale 循环 ≈100KB, 5 倍余量)
_STALE_LINE_RE = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?Z[^\n]*触发重连")

# ---- 重启冷却 (秒): 日志 append 共享, 重启后旧 stale 行仍在观察窗内,
# 无冷却会把刚拉起的引擎反复判病态 ----
_RESTART_COOLDOWN_SEC = 15 * 60.0

# ── T-02 (2026-09-24 P0 止血·启动感知) ─────────────────────────────────
# 事故实证: 引擎启动 13–17.6 min (import ≈4.5min + guard 装配 + 锁重试), 而
# 空 pid 文件的宽限窗仅 EMPTY_RESERVE_GRACE_S=60s ⇒ 启动 60 秒后的每一轮
# watchdog 都在枪杀**在途引擎** (11:54/12:07/12:08/12:19 四轮全户重拉)。
# 修复: pid 非空且进程活 = liveness 过, 启动期**不杀**; 仅以下两条兜底:
#   ① 启动超时上限 (_STARTUP_TIMEOUT_SEC) —— 超时先告警后动作 (防慢机器误杀,
#      平台 §7 GR5 同配方), 且需连续两轮观测相同 pid 年龄才动作 (防单次抖动);
#   ② 空 pid + mtime 陈旧 (> 宽限) 仍按死残留处理 —— 引擎启动即崩的诚实清理。
# 与 T-01 (pid 入口即写) 互补: T-01 让 pid 尽早非空, T-02 让 watchdog 在
# pid 已非空时不去猜「是不是死了」; 二者缺一不可 (T-01 单独上仍留 60s 窗口)。
_STARTUP_TIMEOUT_SEC = 25 * 60.0  # 启动超时上限 (可被 env 覆盖, 慢机器放宽)

# ── T-03 消费侧 (就绪心跳) ────────────────────────────────────────────
# readiness 独立探针 = heartbeat/mc_engine_{k}.ready.json (引擎侧写, 见
# run_hft_engine T-03 落盘段)。判「能干活」须以本文件为准; 缺失/陈旧 =
# 未就绪 (只影响「是否新拉起」的决策, 不构成杀进程理由 —— 杀与否只看
# liveness(T-01/02))。
_READY_STALE_SEC = 30 * 60.0  # 就绪心跳视为陈旧的上限 (等待/巡检用)

# ── T-04 (2026-09-24 P0 止血·池链有界补跑) ────────────────────────────
# 事故实证: 09:20 池链早夭后 **2h18m 无重触发** (sentinel B 档额度 09:44 耗尽;
# watchdog 原只拉引擎不跑池链)。修复 = watchdog 扩权重跑 pool_chain, 三护栏:
#   ① 退避冷却   ② 当日次数上限   ③ 全程留痕 (见 check_and_heal 动作 0)
# 池心跳陈旧判据: mc_chain.json 缺失或 mtime 超过 _POOL_STALE_SEC。
# 阈值取值依据: pool_chain 正常段耗时分钟级, 池链在连续竞价前应已完成;
# 30min 陈旧 = 明确异常 (事故当天 09:20→11:38 全程陈旧, 若当时有此机制
# 首轮 (09:35) 即可触发补跑, 上午不会全失)。
_POOL_STALE_SEC = 30 * 60.0
_POOL_RERUN_COOLDOWN_SEC = 20 * 60.0  # 两次补跑最小间隔 (防风暴)
_POOL_RERUN_MAX_PER_DAY = 3  # 当日补跑上限 (超出只告警)
_POOL_RERUN_STATE_NAME = "pool_rerun_state.json"
_POOL_RERUN_TIMEOUT_SEC = 20 * 60.0  # 单次补跑子进程超时 (LLM 双 agent 最坏耗时余量)

# ---- 持仓保护告警的冷却 (秒, 2026-09-19 恒红治理) ----
# 「stale 循环 + 有持仓」分支的**处置已定**（不重启，防持仓 gap 作废，留人工裁决），
# 但 watchdog 每 5 分钟跑一次 ⇒ 同一持续状态每 5 分钟重报一条 ERROR，实测 5 天 462 条。
# 状态是持续的，不必每 5 分钟喊一次：冷却窗内降 INFO，让「新出现的账户」仍能立即看到。
# 复用既有 state 持久化（与 last_restart_epoch 同机制），非新增状态载体。
_STALE_ALERT_COOLDOWN_SEC = 60 * 60.0

_STATE_NAME = "watchdog_state.json"


def _engine_log(mc_cfg: McConfig, k: int, today: _dt.date) -> Path:
    """引擎日志路径 (R2-B8/MC-F2: 引擎日志按拉起日命名, 跨日常驻活户次日
    不写「今日」文件, 原按今日拼名恒落空 → 常驻户 stale 整日不可检测;
    回退取该户最近一份日志)."""
    log_root = runtime_log_dir(root=_MY_TRADER_ROOT)
    direct = log_root / f"mc_engine_{k}_{today.strftime('%Y%m%d')}.log"
    if direct.exists():
        return direct
    cands = sorted(log_root.glob(f"mc_engine_{k}_*.log"))
    return cands[-1] if cands else direct


def _state_path(mc_cfg: McConfig, k: int) -> Path:
    return mc_cfg.engine_dir_for(k) / _STATE_NAME


def _load_state(mc_cfg: McConfig, k: int) -> dict[str, Any]:
    try:
        return json.loads(_state_path(mc_cfg, k).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        logger.debug("watchdog state 读取失败 (按无冷却态处理) k=%d: %r", k, e)
        return {}


def _save_state(mc_cfg: McConfig, k: int, state: dict[str, Any]) -> None:
    atomic_write_json(_state_path(mc_cfg, k), state)


def _mark_restart_epoch(mc_cfg: McConfig, k: int, **extra: Any) -> None:
    """读-改-写落 ``last_restart_epoch`` (20261003 审计 F-14).

    ``_save_state`` 是整文件原子覆盖, 调用点若传字面量新 dict 会把同文件里的
    其他键一并抹掉 —— 实害: ``last_stale_positions_alert_epoch`` (持仓保护
    告警冷却键) 被任一次重拉覆盖消失后, 下一轮 stale+持仓分支 ``_last_alert``
    回落 0 ⇒ 1h 冷却判定恒过 ⇒ 2026-09-19 恒红治理 (5 天 462 条 ERROR) 想压
    的重复告警原样复活。故三处重拉落 ``last_restart_epoch`` 一律走本函数的
    load→update→save, 存量键原样保留; ``extra`` 供调用点顺带更新其他键
    (如启动超时动作后清零 ``startup_timeout_strikes``)。
    """
    state = _load_state(mc_cfg, k)
    state["last_restart_epoch"] = time.time()
    state.update(extra)
    _save_state(mc_cfg, k, state)


def _pid_file_age_sec(pf: Path) -> float | None:
    """pid 文件 mtime 年龄 (秒); 不可读 → None (调用方按保守分支处理)。"""
    try:
        return max(0.0, time.time() - pf.stat().st_mtime)
    except OSError:
        return None


def _startup_timeout_sec() -> float:
    """启动超时上限: env ``MT_INTEL_MC_STARTUP_TIMEOUT_SEC`` 可覆盖 (慢机器放宽)。"""
    raw = env_str("MT_INTEL_MC_STARTUP_TIMEOUT_SEC", "").strip()
    if raw:
        try:
            v = float(raw)
            if v > 0:
                return v
        except ValueError:
            logger.warning(
                "MT_INTEL_MC_STARTUP_TIMEOUT_SEC 非数值 (%r), 回落默认 %.0fs",
                raw,
                _STARTUP_TIMEOUT_SEC,
            )
    return _STARTUP_TIMEOUT_SEC


def _ready_heartbeat(mc_cfg: McConfig, k: int) -> tuple[bool, float | None]:
    """就绪心跳 (T-03 消费侧): 返回 (是否存在且新鲜, 年龄秒).

    引擎侧写入点 = run_hft_engine T-03 段 (``mc_engine_{k}.ready.json``)。
    本函数只读; 缺失/损坏 → (False, None), 由调用方按「未就绪」处理。
    """
    path = mc_cfg.heartbeat_dir / f"mc_engine_{k}.ready.json"
    try:
        age = max(0.0, time.time() - path.stat().st_mtime)
    except OSError:
        return False, None
    return age <= _READY_STALE_SEC, age


# ── P2-10 拓扑屏的**公共读出**（2026-09-26）────────────────────────────────────
#
# 为什么加这三个: P2-10「运行拓扑屏」的过渡期数据源要读「引擎双探针 + 重拉循环」,
# 而下面三件此前只有私有名 ⇒ 消费方若各自再写一份读法, 即「同语义双实现」
# (仓规 `authority_sources.md`)。故在此**薄包装**既有实现 —— 零逻辑复制,
# 语义与阈值仍由上面的私有实现唯一提供; 后续若有更多消费方可再议内联化。
def ready_probe(mc_cfg: McConfig, k: int) -> tuple[bool, float | None]:
    """公共读出: 引擎 k 的**就绪**探针 ``(是否新鲜, 年龄秒)``。语义同 ``_ready_heartbeat``。"""
    return _ready_heartbeat(mc_cfg, k)


def pool_heartbeat_stale(mc_cfg: McConfig, today: _dt.date) -> tuple[bool, float | None]:
    """公共读出: 池链 rollup 心跳 ``(是否陈旧, 年龄秒)``。语义同 ``_pool_heartbeat_stale``。"""
    return _pool_heartbeat_stale(mc_cfg, today)


def pool_rerun_state(mc_cfg: McConfig, today: _dt.date) -> dict[str, Any] | Unknown:
    """公共读出: 当日补跑状态（``count``/``last_epoch``）。语义同 ``_load_pool_rerun_state``。

    返回值可能是 ``Unknown``（读失败/损坏）—— 消费方**必须**按「未知」保守处理,
    不得折叠成 ``{}``（那是 exec-20260926 已定的反例）。
    """
    return _load_pool_rerun_state(mc_cfg, today)


def _advanced_published_today(mc_cfg: McConfig, today: _dt.date) -> bool:
    """当日高级池是否已有可消费的发布终态 (MC-N01)。

    唯一权威 = ``ChainAttempt.read_advanced`` (标记/修订/中间件/条目校验)。
    读取异常按「未发布」处理 —— 只会多补跑一次 (受退避与日上限约束), 不会漏补。
    """
    doc: dict[str, Any] | None = None
    read_failure: str | None = None
    try:
        from my_trader_pkg.intel.momentum_confirm._chain_attempt import ChainAttempt

        doc, _reason = ChainAttempt(mc_cfg, today).read_advanced()
    except Exception as e:  # 读取失败不得让看门人自身崩溃
        # 「读失败」≠「确认未发布」: 先留痕, 再由下方显式失败分支走补跑护栏兜底。
        read_failure = repr(e)[:160]
        logger.warning("高级池发布终态读取失败 (按未发布处理): %s", read_failure)
    if read_failure is not None:
        return False
    return doc is not None


def _pool_heartbeat_stale(mc_cfg: McConfig, today: _dt.date) -> tuple[bool, float | None]:
    """池链是否需补跑 (T-04 / MC-N01): 返回 (需补跑?, 心跳年龄秒)。

    判据优先级: ① 当日高级池已有有效发布终态 ⇒ 不陈旧 (同日已完成, 心跳 mtime
    再旧也不重跑, 重跑会覆盖已确认健康的发布并重复烧 LLM); ② 否则
    ``heartbeat/mc_chain.json`` 不存在 (None) 或 mtime 超过 ``_POOL_STALE_SEC``
    ⇒ 池链未跑成/卡死, 需补跑。年龄始终按 mtime 返回, 仅供观测。
    """
    path = mc_cfg.heartbeat_dir / "mc_chain.json"
    try:
        age: float | None = max(0.0, time.time() - path.stat().st_mtime)
    except OSError:
        age = None
    if _advanced_published_today(mc_cfg, today):
        return False, age
    if age is None:
        return True, None
    return age > _POOL_STALE_SEC, age


def _load_pool_rerun_state(mc_cfg: McConfig, today: _dt.date) -> dict[str, Any] | Unknown:
    """T-04 补跑状态 (当日计数 + 上次时刻), 复用 heartbeat 目录。

    文件不存在 = 确定空（首次补跑前，放行首跑）→ ``{}``；
    读失败 / 内容损坏 / 非 dict = **未知** → ``Unknown``（调用方按「已达上限」
    保守跳过，防补跑风暴）—— exec-20260926：旧实现把未知折叠成 ``{}``
    ⇒ date 不匹配 ⇒ n_today=0 ⇒ 退避/日上限三护栏全失效。
    """
    try:
        raw = (mc_cfg.heartbeat_dir / _POOL_RERUN_STATE_NAME).read_text(encoding="utf-8")
    except FileNotFoundError:
        return {}
    except OSError:
        logger.warning("补跑状态读取失败 (读值未知), 保守跳过本轮补跑", exc_info=True)
        return Unknown("pool rerun state unreadable")
    try:
        data = json.loads(raw)
    except ValueError:
        logger.warning("补跑状态 JSON 损坏 (读值未知), 保守跳过本轮补跑")
        return Unknown("pool rerun state corrupt")
    if not isinstance(data, dict):
        return Unknown("pool rerun state not a dict")
    return data


def _save_pool_rerun_state(mc_cfg: McConfig, today: _dt.date, count: int) -> None:
    atomic_write_json(
        mc_cfg.heartbeat_dir / _POOL_RERUN_STATE_NAME,
        {"date": today.isoformat(), "count": count, "last_epoch": time.time()},
    )


def _run_pool_chain(mc_cfg: McConfig, today: _dt.date) -> tuple[bool, str]:
    """有界重跑 pool_chain (T-04): 返回 (成功?, 摘要)。

    以子进程调 ``python -m ...pool_chain chain`` —— 刻意**不复用**进程内函数:
    池链含 LLM 双 agent 且有独立 logging/异常面, 进程内调用会把 pool_chain 的
    失败 (含 sys.exit) 传染给 watchdog 本体, 违背「看门人自身必须稳」。
    子进程隔离后: 池链崩溃 ≠ watchdog 崩溃, 且可用 venv python 保证依赖完整。
    """
    import subprocess

    from my_trader_pkg.common import process_guard

    py = process_guard.venv_python(_MY_TRADER_ROOT, is_windows=(os.name == "nt"))
    cmd = [
        py,
        "-m",
        "my_trader_pkg.intel.momentum_confirm.pool_chain",
        "chain",
        "--date",
        today.strftime("%Y%m%d"),
    ]
    try:
        # ruff S603 不适用：—— 参数全由本模块构造, 无外部输入
        proc = subprocess.run(
            cmd,
            cwd=str(_MY_TRADER_ROOT),
            capture_output=True,
            timeout=_POOL_RERUN_TIMEOUT_SEC,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return False, f"timeout after {_POOL_RERUN_TIMEOUT_SEC:.0f}s"
    # ruff BLE001 不适用：—— 补跑失败不得传染 watchdog
    except Exception as e:
        return False, f"spawn_error: {type(e).__name__}: {e}"
    out = (proc.stdout or b"").decode("utf-8", errors="replace").strip().replace("\n", " ")
    err = (proc.stderr or b"").decode("utf-8", errors="replace").strip().replace("\n", " ")
    # 复验池心跳新鲜度: 退出码 0 不等于池真产出 (pool_chain 空池合法 rc=0)
    stale_after, age_after = _pool_heartbeat_stale(mc_cfg, today)
    if proc.returncode == 0 and not stale_after:
        return True, f"rc=0 pool_age={age_after:.0f}s | {out[-200:]}"
    return (
        False,
        f"rc={proc.returncode} pool_still_stale={stale_after} "
        f"age={None if age_after is None else round(age_after)}s | out={out[-160:]} | err={err[-160:]}",
    )


def count_recent_stale(log_path: Path, now_utc: _dt.datetime) -> int | Unknown:
    """当日引擎日志尾 ``_STALE_WINDOW_SEC`` 内「触发重连」行数.

    stale CRITICAL 行是 NT 引擎 logger 的 UTC ISO 时间戳
    (``2026-08-26T06:11:50.283Z``), 与本地时间行 (fund_slots 等) 格式
    不同, 正则天然只匹配前者。日志以 append 共享 (重启不清文件),
    时间窗过滤排除旧引擎遗留行。

    exec-20260926: 文件存在但**读失败** → ``Unknown``（调用方按「可疑 ⇒ 重启」
    处理，漏守护比误重启更糟）；文件从未创建（``FileNotFoundError``）= 确定空
    → ``0``（引擎尚未落第一条日志，不得据此重启）。
    """
    try:
        with log_path.open("rb") as fh:
            fh.seek(0, 2)
            size = fh.tell()
            fh.seek(max(0, size - _LOG_TAIL_BYTES))
            tail = fh.read().decode("utf-8", errors="replace")
    except FileNotFoundError:
        logger.debug("引擎日志尚未创建 (确定无 stale): %s", log_path)
        return 0
    except OSError as e:
        logger.warning("引擎日志尾读取失败 (读值未知, 按可疑处理) %s: %r", log_path, e)
        return Unknown("engine log unreadable")
    # 兼容旧调用方的 naive UTC；日志中的 Z 始终表示 UTC。
    now_utc = now_utc.astimezone(_dt.UTC) if now_utc.tzinfo else now_utc.replace(tzinfo=_dt.UTC)
    cutoff = now_utc - _dt.timedelta(seconds=_STALE_WINDOW_SEC)
    n = 0
    for m in _STALE_LINE_RE.finditer(tail):
        try:
            ts = _dt.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=_dt.UTC)
        except ValueError as e:
            logger.debug("stale 行时间戳解析失败, 跳过: %r", e)
            continue
        if ts >= cutoff:
            n += 1
    return n


def _has_open_positions(mc_cfg: McConfig, k: int) -> bool:
    """账户 k 账本任一标的 open_qty>0 (单户版, gap 文件除外)."""
    from my_trader_pkg.intel.momentum_confirm.restore import ledger_open_qty

    ad = mc_cfg.account_dir(k)
    if not ad.exists():
        return False
    for f in sorted(ad.glob("*.json")):
        if f.name.startswith("gap_"):
            continue
        try:
            data = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.debug("持仓检测账本读取失败, 跳过 %s: %r", f.name, e)
            continue
        qty = ledger_open_qty(data)
        if is_unknown(qty):
            # 未知持仓按有仓保守处理：stale 分支只告警不重启，防 gap 作废。
            logger.warning(
                "账户 %d 账本 %s 持仓未知 (按有仓处理): %s",
                k,
                f.name,
                getattr(qty, "reason", "unknown"),
            )
            return True
        if qty > 0:
            return True
    return False


def _to_t(s: str) -> _dt.time:
    hh, mm = (int(x) for x in s.split(":"))
    return _dt.time(hh, mm)


def in_guard_window(now: _dt.datetime) -> bool:
    return _to_t(_GUARD_AFTER) <= now.time() <= _to_t(_GUARD_BEFORE)


def in_continuous_session(now: _dt.datetime) -> bool:
    """连续竞价时段 (有 tick 应流动); 午休/竞价外零推送是正常态."""
    t = now.time()
    return _dt.time(9, 30) <= t <= _dt.time(11, 30) or _dt.time(13, 0) <= t <= _dt.time(15, 0)


def _is_trading_day(today: _dt.date) -> bool:
    """日期闸唯一权威 = trading_session.is_trading_day (XSHG 日历).

    债-09: 原 ``now.weekday() >= 5`` 周末自判已删除 —— XSHG 日历同时覆盖
    周末/法定节假日/调休补班, weekday<5 会把调休补班的周六误判为非交易日
    (漏守护); 判定失败保守 True (只多动作不漏守护, 与 trading_session
    fail-open 口径一致)。
    """
    try:
        from my_trader_pkg.market.trading_session import is_trading_day

        return bool(is_trading_day(_dt.datetime.combine(today, _dt.time(9, 30))))
    except Exception as e:  # 判定失败保守当交易日 (只多动作不漏守护)
        logger.warning("交易日判定失败, 按交易日继续: %r", e)
        return True


def _held_recovery_codes(mc_cfg: McConfig) -> dict[int, list[str]]:
    """无当日初级池时，逐户只返回该户账本持仓（恢复宇宙，不含扩展买入面）。

    读法唯一权威 = ``restore.held_codes``（与 ``launcher.build_universe``、恢复
    快照同源）；逐户隔离，k=1 的持仓绝不进入 k=2 的恢复宇宙。
    """
    from my_trader_pkg.intel.momentum_confirm.restore import held_codes

    out: dict[int, list[str]] = {}
    for k in SERIES:
        codes = held_codes(mc_cfg.account_dir(k))
        if codes:
            out[k] = codes
    return out


def _relaunch_rows(result: dict[str, Any]) -> list[dict[str, Any]]:
    """把 ``launch_accounts`` 逐户结果转成结构化状态行（含跳过原因）。"""
    rows: list[dict[str, Any]] = []
    for a in result.get("accounts", []) or []:
        if not isinstance(a, dict) or "k" not in a:
            continue
        if "launched" not in a and "status" in a:
            # 已是结构化行（``_relaunch_dead`` 的返回口径）：原样透传。二次转换会把
            # 真实拉起降级成 skip（2026-11-29 审计实证：pid=9001 被记成 relaunch_skipped）。
            rows.append({"k": int(a["k"]), "status": str(a["status"]), "reason": a.get("reason")})
            continue
        launched = bool(a.get("launched"))
        rows.append(
            {
                "k": int(a["k"]),
                "status": "relaunched" if launched else "skip",
                "reason": a.get("reason"),
            }
        )
    return rows


def _record_relaunch_actions(hb: dict[str, Any], result: dict[str, Any]) -> None:
    """把逐户跳过原因写进心跳 ``actions``，不把日志当唯一证据。"""
    for row in _relaunch_rows(result):
        if row["status"] == "relaunched":
            continue
        hb["actions"].append(
            {"k": row["k"], "action": "relaunch_skipped", "reason": row.get("reason")}
        )


def _relaunch_dead(mc_cfg: McConfig, today: _dt.date, *, dry_run: bool) -> dict[str, Any]:
    """拉起死户 (幂等: launch_accounts 跳过活户; 持仓由 _detect_gap 留痕).

    当日无初级池时不再一律早退：死户若有旧仓，仍按**该户持仓**构造恢复宇宙
    拉起，让 T+1 卖出链路恢复；无仓户逐户显式跳过。恢复宇宙只含本户在持码，
    不并入初级/高级池（不因恢复持仓开启新开仓），也不跨账户读取。
    """
    raw_codes = _launcher_load_primary_top(mc_cfg, today)
    pool_unreadable = is_unknown(raw_codes)
    codes: list[str]
    if is_unknown(raw_codes):
        # 未知 ≠ 当日无初级池：不当空池静默降级，ERROR 显式留痕后只走持仓恢复
        # （恢复宇宙只含本户在持码，不扩买入面；T+1 卖出链路仍要拉起来）。
        logger.error("初级池读取失败 (%s): 本轮死户拉起只做持仓恢复，不扩买入面", raw_codes.reason)
        codes = []
    else:
        codes = raw_codes
    if codes:
        if dry_run:
            return {
                "relaunched": [],
                "skipped": "dry_run",
                "accounts": [{"k": k, "status": "planned", "reason": "dry_run"} for k in SERIES],
            }
        try:
            universes = build_universes(mc_cfg, today)
        except PrimaryPoolUnavailableError as exc:
            # 首读成功后到逐户装配之间回落成不可读：不用不确定的池集合扩买入面。
            logger.error("初级池读取失败 (%s): 本轮死户拉起跳过", exc)
            return {
                "relaunched": [],
                "skipped": "primary_pool_unreadable",
                "accounts": [
                    {"k": k, "status": "skip", "reason": "primary_pool_unreadable"} for k in SERIES
                ],
            }
        result = launch_accounts(mc_cfg, today, codes, force=True, universes=universes)
        return {
            "relaunched": [
                {"k": a["k"], "pid": a.get("pid")}
                for a in result.get("accounts", [])
                if a.get("launched")
            ],
            "skipped": None,
            "accounts": _relaunch_rows(result),
        }
    recovery = _held_recovery_codes(mc_cfg)
    no_pool_reason = (
        "primary_pool_unreadable_and_no_positions"
        if pool_unreadable
        else "no_primary_pool_and_no_positions"
    )
    if not recovery:
        return {
            "relaunched": [],
            "skipped": "primary_pool_unreadable" if pool_unreadable else "no_primary_pool",
            "accounts": [{"k": k, "status": "skip", "reason": no_pool_reason} for k in SERIES],
        }
    if dry_run:
        return {
            "relaunched": [],
            "skipped": "dry_run",
            "accounts": [
                {"k": k, "status": "planned", "reason": "held_position_recovery_dry_run"}
                for k in recovery
            ],
        }
    result = launch_accounts(
        mc_cfg,
        today,
        [],
        force=True,
        universes={k: list(v) for k, v in recovery.items()},
        codes_by_account={k: list(v) for k, v in recovery.items()},
    )
    rows = _relaunch_rows(result)
    # 无持仓户不进入拉起集（launcher 不再为它们返回行），在恢复结果里显式补跳过原因，
    # 心跳 actions 才能逐户留痕「为什么没拉」。
    for row in rows:
        if row["k"] not in recovery and row["status"] == "skip":
            row["reason"] = no_pool_reason
    answered = {int(row["k"]) for row in rows}
    rows.extend(
        {"k": k, "status": "skip", "reason": no_pool_reason} for k in SERIES if k not in answered
    )
    return {
        "relaunched": [
            {"k": a["k"], "pid": a.get("pid")}
            for a in result.get("accounts", [])
            if a.get("launched")
        ],
        "skipped": "held_position_recovery",
        "accounts": rows,
    }


def check_and_heal(
    mc_cfg: McConfig,
    now: _dt.datetime | None = None,
    *,
    dry_run: bool = False,
) -> dict[str, Any]:
    """一轮检查 + 自愈. 返回心跳 dict (含 actions, 由调用方落盘)."""
    now = now or _project_as_cn(_dt.datetime.now(tz=_dt.UTC))
    now_utc = now.astimezone(_dt.UTC)
    today = now.date()
    hb: dict[str, Any] = {
        "ts": now.isoformat(),
        "date": today.isoformat(),
        "mode": "",
        "actions": [],
        "accounts": [],
    }

    def _finish(mode: str) -> dict[str, Any]:
        hb["mode"] = mode
        return hb

    # 债-09: 日期闸只认 trading_session (XSHG 日历), 不再叠加 weekday 自判.
    if not _is_trading_day(today):
        return _finish("skip_non_trading_day")
    if not in_guard_window(now):
        return _finish("skip_outside_guard_window")

    # 逐户体检
    dead: list[int] = []
    starting: list[dict[str, Any]] = []
    startup_timeout: list[dict[str, Any]] = []
    stale_loop: list[dict[str, Any]] = []
    _su_timeout = _startup_timeout_sec()
    for k in SERIES:
        pf = pid_file(mc_cfg, k)
        alive = pf.exists() and pid_alive(pf)
        ready, ready_age = _ready_heartbeat(mc_cfg, k)
        row: dict[str, Any] = {"k": k, "alive": alive, "ready": ready}
        if ready_age is not None:
            row["ready_age_sec"] = round(ready_age, 1)
        if not alive:
            age = _pid_file_age_sec(pf)
            # ── T-02: 启动感知 (三分段, 20261003 审计 F-23 重构) ──────────
            # ① ``age <= EMPTY_RESERVE_GRACE_S``: 引擎正在启动的免杀窗口
            #    (T-01 已让入口尽早写 pid, 但 trampoline 转发/冷盘 import 期
            #    仍可能有短暂空窗) ⇒ 不判死、不重拉。
            # ② 宽限窗 < age <= 启动超时上限: 仍在启动预算内 ⇒ 继续等待,
            #    与 ① 同归 starting_grace (原 else 分支语义)。
            # ③ ``age > _su_timeout``: 启动超时 —— 先告警后动作 (GR5 同配方),
            #    且按模块 T-02 注释的承诺实现「连续两轮观测仍超时才动作」:
            #    state 计数 ``startup_timeout_strikes``, 首轮只记 ERROR 留痕 +
            #    计数, 第二轮仍超时才重拉, 动作后清零 (防单次观测抖动误杀
            #    慢机器上的在途引擎)。
            # 旧实现的外层守卫 ``age <= max(_su_timeout, grace)`` 与内层
            # ``age > _su_timeout`` 矛盾: 默认 _su_timeout(1500s) > grace(60s)
            # 时 max()=1500 ⇒ ③ 恒不可达 (死分支), 超龄空 pid 全部落
            # relaunch_dead 死路、无启动超时留痕、动作 1b 永不触发。
            if age is not None and age > _su_timeout:
                state = _load_state(mc_cfg, k)
                strikes = int(state.get("startup_timeout_strikes") or 0) + 1
                # 两轮确认的持久化: 写后回读验证 —— state 文件损坏/只读导致
                # 计数累计不上时, 退化为当轮直接动作 (等价旧路径的单轮重拉,
                # 防「首轮 pending 后永远到不了第二轮」的兜底回归; 漏拉比
                # 误拉更糟, 与 liveness 判定的仓内哲学一致)。
                confirmed = strikes >= 2
                if not dry_run:
                    state["startup_timeout_strikes"] = strikes
                    try:
                        _save_state(mc_cfg, k, state)
                        if (
                            int(_load_state(mc_cfg, k).get("startup_timeout_strikes") or 0)
                            != strikes
                        ):
                            confirmed = True
                    except Exception as e:  # 计数持久化失败不得让 watchdog 自身崩
                        logger.warning(
                            "账户 %d 启动超时计数持久化失败, 本轮直接按超时处理: %r", k, e
                        )
                        confirmed = True
                logger.error(
                    "账户 %d pid 已等待 %.0fs (> 启动上限 %.0fs), 判启动失败待重拉 "
                    "(连续超时观测第 %d 轮%s)",
                    k,
                    age,
                    _su_timeout,
                    strikes,
                    "" if confirmed else ", 首轮只留痕, 下轮仍超时才重拉",
                )
                if confirmed:
                    row["action"] = "startup_timeout_relaunch"
                    startup_timeout.append({"k": k, "age_sec": round(age, 1), "strikes": strikes})
                    hb["actions"].append(
                        {
                            "k": k,
                            "action": "startup_timeout_relaunch",
                            "age_sec": round(age, 1),
                            "strikes": strikes,
                        }
                    )
                else:
                    row["action"] = "startup_timeout_pending"
                    row["pid_age_sec"] = round(age, 1)
                    hb["actions"].append(
                        {
                            "k": k,
                            "action": "startup_timeout_pending",
                            "age_sec": round(age, 1),
                            "strikes": strikes,
                        }
                    )
                hb["accounts"].append(row)
                continue
            if age is not None and age <= _su_timeout:
                # ① 免杀窗 (<= EMPTY_RESERVE_GRACE_S) 与 ② 宽限窗后仍在启动
                # 预算内: 均不判死、不重拉 (原 starting_grace 语义不变, 两段
                # 行为相同故合并不双写)
                row["action"] = "starting_grace"
                row["pid_age_sec"] = round(age, 1)
                starting.append({"k": k, "age_sec": round(age, 1)})
                hb["accounts"].append(row)
                continue
            dead.append(k)
            row["action"] = "relaunch_dead"
            hb["accounts"].append(row)
            continue
        # pid 非空且进程活 = liveness 过。启动已成功 ⇒ 复位该户的启动超时计数
        # (残留 strikes 会让**下一周期**启动超时的首轮被误读成第二轮直接重拉,
        # 两轮确认失效); 只在非零时写, 常态零读零写。
        if not dry_run:
            _st = _load_state(mc_cfg, k)
            if int(_st.get("startup_timeout_strikes") or 0):
                _st["startup_timeout_strikes"] = 0
                _save_state(mc_cfg, k, _st)
        if in_continuous_session(now):
            # ── T-03 消费侧: 就绪未达只记录, 不构成动作 (kill 权只在 liveness) ──
            if not ready:
                row["readiness"] = "not_ready"
            raw_n = count_recent_stale(_engine_log(mc_cfg, k, today), now_utc)
            stale_unknown = is_unknown(raw_n)
            # exec-20260926: 计数不可知（日志存在但读失败）→ 保守按「可疑（=阈值）」
            # 推进重启判定，漏守护（不重启 stale 引擎，全天失效）比误重启更糟；
            # 重启仍受冷却/持仓护栏约束。用阈值整数替换，避免 Unknown 顶穿
            # ``%d`` 日志格式与心跳 JSON 序列化。
            # 这里直接调 is_unknown（而非复用上面的 bool 变量）: ``is_unknown`` 是
            # TypeIs，mypy 才能把 else 分支的 raw_n 收窄为 int；bool 变量不带收窄。
            n = _STALE_THRESHOLD if is_unknown(raw_n) else raw_n
            row["stale_recent"] = n
            if stale_unknown:
                row["stale_count_unknown"] = True
            if n >= _STALE_THRESHOLD:
                state = _load_state(mc_cfg, k)
                last_restart = float(state.get("last_restart_epoch") or 0.0)
                cooldown_left = int(last_restart + _RESTART_COOLDOWN_SEC - time.time())
                if cooldown_left > 0:
                    row["action"] = "stale_loop_cooldown"
                    row["cooldown_left_sec"] = cooldown_left
                    hb["actions"].append(
                        {"k": k, "action": "alert_only_cooldown", "stale_recent": n}
                    )
                elif _has_open_positions(mc_cfg, k):
                    # 持仓保护: 重启 = 持仓 gap 作废 (engine_restart_sandbox_
                    # state_lost), T+1 卖出依赖持仓存活 —— 只告警, 留人工裁决
                    row["action"] = "stale_loop_positions_protected"
                    hb["actions"].append(
                        {"k": k, "action": "alert_only_positions", "stale_recent": n}
                    )
                    # 2026-09-19 告警冷却 (恒红治理): 本分支**处置已定**（不重启，
                    # 等人工裁决），而 watchdog 每 5 分钟跑一次 ⇒ 同一持续状态每天
                    # 重报约 50 条 ERROR（实测 5 天 462 条），属「已知且已决定」的
                    # 重复告知。冷却窗内降 INFO —— 状态仍可见（含距上次告警时长），
                    # 但不再每 5 分钟喊一次 ERROR。
                    _last_alert = float(state.get("last_stale_positions_alert_epoch") or 0.0)
                    if time.time() - _last_alert >= _STALE_ALERT_COOLDOWN_SEC:
                        state["last_stale_positions_alert_epoch"] = time.time()
                        _save_state(mc_cfg, k, state)
                        logger.error(
                            "账户 %d stale 循环 (%d 次/%ds) 但有持仓, 不自动重启 (防 gap 作废)",
                            k,
                            n,
                            int(_STALE_WINDOW_SEC),
                        )
                    else:
                        logger.info(
                            "账户 %d stale 循环持续 (%d 次/%ds) 有持仓不重启, "
                            "冷却中 (距上次告警 %.0fs)",
                            k,
                            n,
                            int(_STALE_WINDOW_SEC),
                            time.time() - _last_alert,
                        )
                else:
                    stale_loop.append({"k": k, "n": n})
                    row["action"] = "restart_stale_loop"
                    hb["actions"].append(
                        {"k": k, "action": "restart_stale_loop", "stale_recent": n}
                    )
        hb["accounts"].append(row)

    # ── 动作 0 (T-04, 2026-09-24 P0 止血): 池链有界补跑 ──────────────────
    # 事故实证: 09:20 池链早夭 → 09:28 launch 读空池拒拉 → **2h18m 无任何
    # 重触发** (task_health_sentinel 的 B 档重跑额度 1 次/日 09:44 已耗尽,
    # 且 watchdog 原实现只拉引擎不跑池链: `_relaunch_dead` 只**读**池不**算**池)
    # ⇒ 上午全失。修复: 池心跳陈旧/缺失时, 由 watchdog 有界重跑 pool_chain。
    # 上游 #6221 已把失败的**可观测性**做实 (三形态 reason 细分); 本段补的是
    # **自愈动作** —— 两者互补, 不重复 (可观测 ≠ 会自动补)。
    # 有界三护栏 (缺一不得合并, 防重跑风暴):
    #   ① 退避: 距上次补跑 < _POOL_RERUN_COOLDOWN_SEC 则跳过;
    #   ② 上限: 当日补跑次数 > _POOL_RERUN_MAX_PER_DAY 则只告警不再试;
    #   ③ 留痕: 每次尝试写 _pool_rerun_state 并记 hb["actions"]。
    # 补跑成功后**不立即**在本轮拉引擎 —— 让下一轮 (≤5min) 自然走正常链路,
    # 避免「补池 + 拉起」同轮耦合导致部分就绪的竞态。
    pool_rerun: dict[str, Any] = {"attempted": False, "reason": "", "rerun_count_today": 0}
    if in_guard_window(now):
        pool_stale, pool_age = _pool_heartbeat_stale(mc_cfg, today)
        pool_rerun["pool_heartbeat_age_sec"] = None if pool_age is None else round(pool_age, 1)
        if pool_stale:
            st = _load_pool_rerun_state(mc_cfg, today)
            state_unknown = is_unknown(st)
            # 分派处直接调 is_unknown（TypeIs 收窄）: bool 变量无法让 mypy 把
            # else 分支的 st 收窄成 dict，故两处消费点各自收窄一次。
            if is_unknown(st):
                # exec-20260926: 补跑状态不可读 → 无法确认退避/日上限 → 保守按
                # 「已达上限」跳过本轮（防补跑风暴）。旧实现折叠成 {} ⇒ n_today=0
                # ⇒ 三护栏全失效，每轮 (≤5min) 反复补跑。
                n_today = _POOL_RERUN_MAX_PER_DAY
            else:
                n_today = int(st.get("count", 0)) if st.get("date") == today.isoformat() else 0
            pool_rerun["rerun_count_today"] = n_today
            last = 0.0 if is_unknown(st) else float(st.get("last_epoch") or 0.0)
            backoff_left = int(last + _POOL_RERUN_COOLDOWN_SEC - time.time())
            if state_unknown:
                pool_rerun["reason"] = "state_unknown"
                pool_rerun["state_unknown"] = True
                hb["actions"].append(
                    {
                        "k": None,
                        "action": "pool_rerun_skip_state_unknown",
                        "pool_age_sec": None if pool_age is None else round(pool_age, 1),
                    }
                )
                logger.error("池链心跳陈旧但补跑状态不可读，保守按已达上限跳过 (防风暴)")
            elif n_today >= _POOL_RERUN_MAX_PER_DAY:
                pool_rerun["reason"] = "daily_limit_reached"
                hb["actions"].append(
                    {
                        "k": None,
                        "action": "pool_rerun_limit",
                        "count_today": n_today,
                        "pool_age_sec": None if pool_age is None else round(pool_age, 1),
                    }
                )
                logger.error(
                    "池链心跳陈旧但今日补跑已达上限 (%d/%d), 只告警不再重跑",
                    n_today,
                    _POOL_RERUN_MAX_PER_DAY,
                )
            elif backoff_left > 0:
                pool_rerun["reason"] = "backoff"
                pool_rerun["backoff_left_sec"] = backoff_left
            elif dry_run:
                pool_rerun["reason"] = "dry_run"
                logger.info("[dry-run] 将补跑池链 (池心跳陈旧 %.0fs)", pool_age or -1.0)
            else:
                ok, detail = _run_pool_chain(mc_cfg, today)
                pool_rerun["attempted"] = True
                pool_rerun["reason"] = "ok" if ok else f"failed: {detail}"
                _save_pool_rerun_state(mc_cfg, today, n_today + 1)
                pool_rerun["rerun_count_today"] = n_today + 1
                hb["actions"].append(
                    {
                        "k": None,
                        "action": "pool_rerun",
                        "ok": ok,
                        "detail": detail,
                        "count_today": n_today + 1,
                    }
                )
                if ok:
                    logger.error("池链补跑成功 (第 %d 次): %s", n_today + 1, detail)
                else:
                    logger.error("池链补跑失败 (第 %d 次): %s", n_today + 1, detail)
    hb["pool_rerun"] = pool_rerun

    # 动作 1: 死户拉起 (无持仓保护 —— 死引擎持仓本就无人卖出)
    if dead:
        if not dry_run:
            r = _relaunch_dead(mc_cfg, today, dry_run=False)
            for a in r.get("relaunched", []):
                k = int(a["k"])
                _mark_restart_epoch(mc_cfg, k)
            _record_relaunch_actions(hb, r)
            logger.error("死户拉起: %s", r)
        else:
            logger.info("[dry-run] 将拉起死户: %s", dead)

    # 动作 1b: 启动超时户重拉 (T-02 兜底路径 —— 先告警 + 两轮确认已在体检段
    # 完成, strikes>=2 才进本段; 动作后清零计数, 防残留 strikes 让下一启动
    # 周期的首轮超时被误读成第二轮直接重拉)
    if startup_timeout:
        if not dry_run:
            r = _relaunch_dead(mc_cfg, today, dry_run=False)
            for a in r.get("relaunched", []):
                k = int(a["k"])
                _mark_restart_epoch(mc_cfg, k, startup_timeout_strikes=0)
            logger.error("启动超时户重拉: %s", r)
        else:
            logger.info("[dry-run] 将重拉启动超时户: %s", [x["k"] for x in startup_timeout])
    elif starting:
        logger.info(
            "启动中户 (T-02 免杀窗口): %s",
            [(x["k"], x["age_sec"]) for x in starting],
        )

    # 动作 2: 病态户重启 (冷却 + 无持仓双重护栏已过)
    for item in stale_loop:
        k = int(item["k"])
        if dry_run:
            logger.info("[dry-run] 将重启 stale 循环户 %d (%d 次)", k, item["n"])
            continue
        pf = pid_file(mc_cfg, k)
        if _force_kill_engine(pf):
            logger.error(
                "账户 %d stale 循环 (%d 次/%ds) 无持仓, 已强杀待重拉",
                k,
                item["n"],
                int(_STALE_WINDOW_SEC),
            )
        else:
            # 杀失败 (taskkill 异常) 不重拉, 等下一轮
            logger.error("账户 %d 强杀失败, 本轮跳过", k)
            continue
    if stale_loop and not dry_run:
        r = _relaunch_dead(mc_cfg, today, dry_run=False)
        for a in r.get("relaunched", []):
            k = int(a["k"])
            _mark_restart_epoch(mc_cfg, k)
        logger.error("病态户重启: %s", r)

    return _finish("guarded")


def main(argv: list[str] | None = None) -> int:
    from my_trader_pkg.env_utils import load_channel_env

    _cur = Path(__file__).resolve().parents[2]
    load_channel_env(_cur, _cur.parent)
    parser = argparse.ArgumentParser(description="动能确认引擎自愈 watchdog")
    parser.add_argument("--dry-run", action="store_true", help="只检查不动作")
    args = parser.parse_args(argv)
    # 债-07 (L14 收敛): 委托 logging_setup 统一 drop-in (与各进程入口同格式).
    from my_trader_pkg.common.logging_setup import _INTEL_BATCH_LOG_FORMAT, ensure_basic_logging

    ensure_basic_logging(fmt=_INTEL_BATCH_LOG_FORMAT, datefmt=None)
    mc_cfg = McConfig.from_env()
    hb = check_and_heal(mc_cfg, dry_run=args.dry_run)
    mc_cfg.heartbeat_dir.mkdir(parents=True, exist_ok=True)
    atomic_write_json(mc_cfg.heartbeat_dir / "mc_watchdog.json", hb)
    # 告警型结果 (持仓保护/冷却) rc=2 让计划任务侧可区分, 动作型 rc=0
    alerted = any(str(a.get("action", "")).startswith("alert_only") for a in hb.get("actions", []))
    return 2 if alerted else 0


__all__ = [
    "check_and_heal",
    "count_recent_stale",
    "in_continuous_session",
    "in_guard_window",
    "main",
    "pool_heartbeat_stale",
    "pool_rerun_state",
    "ready_probe",
]

if __name__ == "__main__":
    sys.exit(main())
