"""Paper 仿真组合 runner —— 池源泳道 (高级池 / 长线核心池) × 7 策略, xtquant 真行情 + NT Sandbox.

P4 执行层闭环 (2026-08-21) / Sandbox 单轨 (2026-08-22): 每日读池 admitted
标的作选股池 (经统一池接口 ``intel.pool_universe_provider``, 策略库 SPEC §5),
对每标的实例化 7 个先手埋伏+趋势跟随
策略, 订阅 xtquant 实盘行情, NT ``SandboxExecutionClient`` 按 SH/SZ/BJ 本地撮合
(1000 万仿真账户), 收盘落盘盈亏。

与 ``run_hft_engine --paper-real`` 同轨: 真行情 data client + 仅 Sandbox exec;
共享接线在 ``paper_sandbox`` (费率 / journal 印花税 / cap 闸 / 资金 priming)。
不再注册自研 ``PaperTradingExecClientFactory``, 也不再需要
``PaperQuoteTapActor`` (Sandbox 直接 ``process_quote_tick``).

池源泳道 (B3a, REQ-L-018):
- ``pf`` (默认): 池源 ``high_pool`` —— 业务户 ``PAPER-PF-001``, 账本/心跳
  ``data/intel/paper_portfolio/`` + ``heartbeat/paper_portfolio.json``
  (既有 09:30 计划任务, 完全向后兼容);
- ``lt``: 池源 ``lt_core`` —— 业务户 ``SIM-LT-001``, 资金基准 ``cfg.lt_paper_cash``
  (SPEC 20260908 §14-2 裁决 = 1000 万), 账本 ``data/intel/lt_pools/paper/``,
  心跳 ``heartbeat/paper_lt.json``, journal 独立 ``data/paper_state/lt_state_paper.db``
  (防与 pf 泳道串账)。
- 选择方式: ``PAPER_POOL_SOURCE``(配置) 或 ``--pool-source``(CLI, 显式优先);
  非法值 fail-closed 拒启 (宁可空跑, 不可用错池/错资金)。

跨日生命周期语义 (lt 泳道, 机械可验):
- **条目有效期**: lt.core 季度批 (≈91 天节奏) 的**最新未超期**快照入境
  (``cfg.lt_core_validity_days``, 默认 120 天; 未来快照/超期/日期不自洽一律
  不消费) —— 报告落 ``universe_asof`` / ``universe_valid_until``;
- **退出失效**: 非当期快照 admitted 的条目不再进宇宙 → 不再新开仓; 已有持仓
  不因退出被强平 (SPEC §8.3 无机械止损 / §9.3), 只按账本继续管理;
- **跨日持仓留痕**: NT Sandbox 冷启动不恢复持仓 (见 ``_detect_cold_start_gap``),
  「延续」以账本事实落库 = ``carryover`` 块 (昨日及更早 journal 未平净仓 +
  in_universe/exited 标记), 不做状态复活;
- **账户身份稳定**: 业务户 ``SIM-LT-001`` + 账本目录逐日不变, 日报按日累积。

红线 (资金安全):
- 启动互斥闸: 任一实盘门控 (MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING /
  CTP_ALLOW_LIVE_TRADING) 为真即拒启 (与 run_hft_engine 同款 P0-1 语义);
- 本进程只注册 Sandbox exec 工厂 (按交易所 venue), 代码路径上不存在真实柜台
  exec client; 未设 ``MT_STATE_DB`` 时隔离到 ``data/paper_state/``;
- 「lt 批准源」只是 **paper 层准入** (研究域只出建议 + 人工部署通道另论),
  绝不构成实盘授权; dry-run 门控 (``MT_LIVE_TRADING_ALLOW`` 未设置) 不变。

环境变量:
  PAPER_POOL_SOURCE        池源泳道 high_pool(默认)|lt_core (CLI --pool-source 显式优先)
  PAPER_SYMBOLS            逗号分隔标的 (600127.SH 或裸代码); 缺省取泳道当日池 admitted
  PAPER_STRATEGIES         逗号分隔策略名; 缺省 7 个 (见 DEFAULT_PAPER_STRATEGIES)
  PAPER_STOP_TIME          自动停机时刻 HH:MM (默认 15:05)
  PAPER_DEFAULT_CAP_PCT    position_cap 缺失时的保守仓位上限比例 (默认 0.1)
  PAPER_TOTAL_EXPOSURE_CAP_PCT 组合累计买入敞口上限 / 初始现金 (默认 1.0)
  PAPER_CONFIRM_GATE=0    信号确认闸开关: BUY 须过当日 D2 confirm (回落 d15∪d1) fire 集
                           (J-04 步2, 2026-09-13 用户裁决「全部启用」→ 缺省开; 置 0 关闭)
  PAPER_FORCE_RUN=1        非交易日也跑 (手动冒烟用)
  MT_PAPER_INITIAL_CASH    pf 泳道 paper 初始资金 (默认 1000 万, node_builder 读)
  XTQUANT_DATA_ENABLED=1   必须 (真行情源, 缺 QMT 在线则装配期失败留痕)

落盘:
  data/intel/paper_portfolio/paper_YYYYMMDD.json  当日成交/持仓/现金/盈亏 (pf)
  data/intel/lt_pools/paper/paper_YYYYMMDD.json   lt 泳道日报 (SIM-LT-001)
  data/intel/heartbeat/paper_portfolio.json       心跳 (ts/date/pnl/positions_n)
  data/intel/heartbeat/paper_lt.json              lt 泳道心跳 (同结构)
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as _dt
import importlib.util
import json
import logging
import math
import os
import signal
import sys
import threading
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from my_trader_pkg.common.logging_setup import BeijingFormatter
from my_trader_pkg.common.runtime_paths import (
    log_dir as runtime_log_dir,
)
from my_trader_pkg.common.tz_utils import as_cn as _project_as_cn
from my_trader_pkg.env_utils import (
    env_bool,
    env_float,
    env_str,
    env_truthy_strict_one,
)
from my_trader_pkg.paper_runner_guard import (
    LOCK_ENV,
    SETTLED_REPORT_STATUSES,
    acquire_lane_lock,
    lane_lock_path,
    release_lane_lock,
    write_report_guarded,
)

if TYPE_CHECKING:
    from my_trader_pkg.intel.pool_read_contract import PoolReadResult

# 保证脚本直接 python run_paper_portfolio.py 也能 import 到同目录模块
_CUR = Path(__file__).resolve().parent
_ROOT = _CUR.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

# Windows 控制台 GBK 打中文日志会 UnicodeEncodeError (与 run_hft_engine 同款处理)
try:
    cast(Any, sys.stdout).reconfigure(encoding="utf-8", errors="replace")
    cast(Any, sys.stderr).reconfigure(encoding="utf-8", errors="replace")
except (AttributeError, OSError):
    logging.getLogger(__name__).debug("stdout/stderr reconfigure 失败, 保持默认编码")

try:
    from my_trader_pkg.common.logging_setup import ensure_basic_logging

    ensure_basic_logging()
except Exception:  # pragma: no cover - 防御性回退 (I-P2-09: 消除同格式拷贝, 仅保留极简 fail-safe)
    ensure_basic_logging(level=logging.INFO)

logger = logging.getLogger("paper.portfolio")

_RUNTIME_LOG_MARKER = "paper_portfolio_runtime"


@dataclass(frozen=True)
class PaperLane:
    """paper 池源泳道静态描述 (B3a REQ-L-018): 池源 / 业务户 / 账本落点 / 资金口径.

    账户字段 (``account_id`` / ``state_db_rel`` / ``lifecycle``) 必须与
    ``intel.nt_sim_accounts.ACCOUNT_CATALOG`` 一致 —— 注册表是账户事实的唯一
    权威, 本表只负责**接线**; 两者漂移由钉子测试机械拦截 (禁双权威)。

    ``state_db_rel`` = 相对 ``<repo>/data`` 的 journal 库; 空串 = 沿用
    ``isolate_paper_state_db`` 既有隔离路径 (pf 泳道)。
    """

    name: str
    pool_source: str
    account_id: str
    heartbeat_name: str
    state_db_rel: str
    lifecycle: str
    report_subdir: tuple[str, ...]  # 相对 IntelConfig.data_dir 的日报目录


# 默认池源: 既有 09:30 计划任务不带任何参数, 必须仍走高级池 (向后兼容红线)
DEFAULT_POOL_SOURCE = "high_pool"

PAPER_LANES: dict[str, PaperLane] = {
    "pf": PaperLane(
        name="pf",
        pool_source="high_pool",
        account_id="PAPER-PF-001",
        heartbeat_name="paper_portfolio.json",
        state_db_rel="",
        lifecycle="intraday",
        report_subdir=("paper_portfolio",),
    ),
    "lt": PaperLane(
        name="lt",
        pool_source="lt_core",
        account_id="SIM-LT-001",
        heartbeat_name="paper_lt.json",
        state_db_rel="paper_state/lt_state_paper.db",
        lifecycle="intraday",
        report_subdir=("lt_pools", "paper"),
    ),
}
LANE_BY_SOURCE: dict[str, PaperLane] = {lane.pool_source: lane for lane in PAPER_LANES.values()}

# 池源进程内覆写 (CLI --pool-source 用): 不写 os.environ —— 与 _BAR_ENV_OVERRIDES
# 同款纪律 (棘轮 code_debt_env_bypass 禁 configs 域外直写 env; CLI 本就是进程内语义)。
_LANE_ENV_OVERRIDES: dict[str, str] = {}

# 恢复批标记（--recover-eod）：批键观测**只给主跑（09:30/09:32）接**，恢复批
# （15:20/15:21）显式不写 —— 否则恢复批会用同名心跳覆盖主跑的批键（同名覆盖冲突，
# dependson-nonrunbatch 报告 T12–T15）。由 main() 在分派前置位。
_RECOVERY_RUN = False


def resolve_lane(lane: PaperLane | str | None = None) -> PaperLane:
    """泳道解析: 显式入参 > CLI 覆写 > env ``PAPER_POOL_SOURCE`` > 默认 high_pool.

    非法池源 fail-closed 抛 ``ValueError`` (调用方 main() 留痕拒启): 静默回落
    会让「想跑 lt 却跑了高级池」的错池 + 错资金口径无人察觉。
    """
    if isinstance(lane, PaperLane):
        return lane
    if isinstance(lane, str):
        return lane_by_name(lane)
    raw = (_LANE_ENV_OVERRIDES.get("PAPER_POOL_SOURCE") or "").strip() or env_str(
        "PAPER_POOL_SOURCE", ""
    ).strip()
    if not raw:
        return PAPER_LANES["pf"]
    return lane_by_source(raw)


def lane_by_name(name: str) -> PaperLane:
    """泳道短名 (pf/lt) → 泳道; 未知名 ValueError."""
    lane = PAPER_LANES.get(str(name).strip().lower())
    if lane is None:
        raise ValueError(f"未知 paper 泳道 {name!r} (合法: {sorted(PAPER_LANES)})")
    return lane


def lane_by_source(source: str) -> PaperLane:
    """池源 (high_pool/lt_core) → 泳道; 未知源 ValueError (fail-closed)."""
    lane = LANE_BY_SOURCE.get(str(source).strip())
    if lane is None:
        raise ValueError(
            f"未知 paper 池源 {source!r} (合法: {sorted(LANE_BY_SOURCE)}; "
            "默认 high_pool, lt 泳道用 lt_core)"
        )
    return lane


def lane_report_dir(lane: PaperLane) -> Path:
    """泳道日报目录 (走 IntelConfig 派生: pf→data_dir/paper_portfolio; lt→lt_pools/paper)."""
    from my_trader_pkg.intel.config import IntelConfig

    return IntelConfig.from_env().data_dir.joinpath(*lane.report_subdir)


def ensure_paper_participation(universe: list[dict[str, Any]], lane: PaperLane) -> dict[str, Any]:
    """首单前声明真实参与所；旧账本未知集合或本金变化一律拒绝启动。"""
    from my_trader_pkg.engine.node_builder import build_sandbox_exec_clients_config
    from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

    initial_cash = lane_initial_cash(lane)
    declared = tuple(
        build_sandbox_exec_clients_config(
            [item["instrument"] for item in universe],
            initial_cash=initial_cash,
        )
    )
    return get_daily_journal().ensure_participation(declared, str(initial_cash))


def lane_initial_cash(lane: PaperLane) -> float:
    """泳道资金基准: pf 走既有 MT_PAPER_INITIAL_CASH; lt 走 ``cfg.lt_paper_cash``.

    lt 侧**不得**复用 MT_PAPER_INITIAL_CASH —— 长线 paper 基准的唯一权威是
    SPEC 20260908 §14-2 裁决的 ``IntelConfig.lt_paper_cash`` (1000 万), 双通道
    会让「lt 资金规模」出现两个可改口径。
    """
    from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH

    if lane.name == "lt":
        from my_trader_pkg.intel.config import IntelConfig

        return float(IntelConfig.from_env().lt_paper_cash)
    return env_float("MT_PAPER_INITIAL_CASH", PAPER_SIM_INITIAL_CASH)


def lane_heartbeat_path(lane: PaperLane) -> Path:
    """泳道心跳文件绝对路径 (两条泳道同刻开跑, 心跳必须分开防互覆)."""
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    cfg.ensure_dirs()
    return cfg.heartbeat_dir / lane.heartbeat_name


def isolate_lane_state_db(lane: PaperLane, explicit_state_db: str = "") -> str | None:
    """把 paper journal 绑定到当前泳道的唯一状态库。

    pf/lt 同时运行时各自使用独立 journal，显式 ``MT_STATE_DB`` 仍优先，
    未显式指定时回落到代码树下的泳道数据库。
    """
    if not lane.state_db_rel:
        return None
    if explicit_state_db:
        logger.info("MT_STATE_DB 显式设置 (%s), 泳道 %s 不覆盖", explicit_state_db, lane.name)
        return explicit_state_db
    path = _ROOT / "data" / lane.state_db_rel
    path.parent.mkdir(parents=True, exist_ok=True)
    # 赋值非读取, 不属 code_debt_env_bypass 口径 (与 run_hft_engine 隔离闸同款写法)
    os.environ.update({"MT_STATE_DB": str(path)})
    logger.warning("paper 泳道 %s journal 隔离到 %s (防与 pf 泳道串账)", lane.name, path)
    return str(path)


def lane_runtime_log_name(lane: PaperLane) -> str:
    """泳道运行日志文件名 (pf 保持既有名, 其余泳道加后缀防跨泳道混日志)."""
    return "paper_portfolio_runtime.log" if lane.name == "pf" else f"paper_{lane.name}_runtime.log"


def lane_error_log_name(lane: PaperLane) -> str:
    """泳道崩溃 traceback 文件名 (同 lane_runtime_log_name 纪律)."""
    return "paper_portfolio_error.log" if lane.name == "pf" else f"paper_{lane.name}_error.log"


def _active_lane_for_logs() -> PaperLane:
    """日志相关泳道解析 (容错): 池源非法时回退默认泳道, 日志必须能落盘."""
    try:
        return resolve_lane()
    except ValueError:
        logger.error("池源非法, 日志落点回退默认泳道 (main 将 fail-closed 拒启)")
        return PAPER_LANES["pf"]


def _attach_runtime_warning_log(lane: PaperLane | None = None) -> None:
    """pythonw 吞 stderr, WARNING+ 落轮转文件 (排障盲区, 2026-09-07 实证).

    当日 runner 盘中停滞 109 分钟, 心跳采集失败/事件循环阻塞的全部 warning
    随 stderr 丢失无从归因 (崩溃 traceback 自落文件, 但 non-fatal warning
    没有任何落点)。幂等挂载, 失败不阻塞启动。按泳道分文件 (lt 泳道独立),
    否则两条泳道日志交叠 + 多进程轮转竞态, paper_portfolio.md 的「排障先读它」
    纪律失效。
    """
    active = lane or _active_lane_for_logs()
    marker = _RUNTIME_LOG_MARKER if active.name == "pf" else f"{_RUNTIME_LOG_MARKER}_{active.name}"
    try:
        from logging.handlers import RotatingFileHandler

        root = logging.getLogger()
        if any(getattr(h, "get_name", lambda: None)() == marker for h in root.handlers):
            return
        log_dir = runtime_log_dir(root=_ROOT)
        log_dir.mkdir(parents=True, exist_ok=True)
        handler = RotatingFileHandler(
            log_dir / lane_runtime_log_name(active),
            maxBytes=5 * 1024 * 1024,
            backupCount=3,
            encoding="utf-8",
        )
        handler.setLevel(logging.WARNING)
        handler.set_name(marker)
        handler.setFormatter(BeijingFormatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        root.addHandler(handler)
    except Exception:
        logging.getLogger(__name__).warning("runtime warning log 挂载失败 (non-fatal)")


# 先手埋伏+趋势跟随主线 7 策略 (避开打板/半路/T0/套利/均值回归, 台账 P4 纪律)
DEFAULT_PAPER_STRATEGIES = [
    "event_driven",
    "ml_enhanced_trend",
    "my_ema_cross",
    "macd_cross",
    "atr_trailing_stop",
    "bollinger_breakout",
    "donchian_turning_point",
]

# 策略工厂读的 bar_type env → 聚合周期。装配时按标的覆写为 MID-INTERNAL
# (见模块 docstring 第 3 点); 工厂在调用期读 env, 逐标的设置即逐标的生效。
_STRATEGY_BAR_ENV: dict[str, list[tuple[str, str]]] = {
    "my_ema_cross": [("MT_STRATEGY_EMA_BAR_TYPE", "1-MINUTE")],
    "macd_cross": [("MT_STRATEGY_MACD_BAR_TYPE", "1-MINUTE")],
    "event_driven": [("MT_STRATEGY_ED_BAR_TYPE", "1-MINUTE")],
    "bollinger_breakout": [("MT_STRATEGY_BOLL_BAR_TYPE", "1-MINUTE")],
    "atr_trailing_stop": [("MT_STRATEGY_ATR_BAR_TYPE", "1-MINUTE")],
    # Q-021: ml_enhanced_trend 为日频决策设计, 保持 1-DAY 周期不降分钟
    "ml_enhanced_trend": [("MT_STRATEGY_MLET_BAR_TYPE", "1-DAY")],
    "donchian_turning_point": [("MT_STRATEGY_DTP_BAR_TYPE", "15-MINUTE")],
}

# bar_type env 覆写层：进程内 dict，不写 os.environ（棘轮 code_debt_env_bypass 纪律：
# configs 域外禁直写 os.environ；覆写本就进程内生效，dict 语义等价）。
_BAR_ENV_OVERRIDES: dict[str, str] = {}

# SIGBREAK 优雅停机钩子 (A-2①, 2026-09-15 审计): 直接 raise KeyboardInterrupt 会
# 打在 ``_run`` finally 链的任意 ``await`` 上, 二次中断即丢弃 EOD 落盘 (09-15 双
# 实例静默死亡 rc=1 且当日日报全缺的实证形态之一)。``_run`` 装配期把 stop_event
# 挂进来 → 信号走优雅关停 (与 SIGINT 处理器同款); 未装配期 (启动早期) 回退
# KeyboardInterrupt 原语义 (ENG-004 同族)。stop_event.set() 幂等, EOD 关停期内
# 重复信号不再产生新中断。
_SHUTDOWN_HOOK: Any = None


def _win32_sigbreak_handler(*_args: Any) -> None:
    """CTRL_BREAK → 优雅停机钩子; 未装配期回退 KeyboardInterrupt."""
    hook = _SHUTDOWN_HOOK
    if hook is not None:
        hook()
        return
    raise KeyboardInterrupt


def register_win32_shutdown_signals() -> None:
    """注册 Windows 优雅停机信号; 非 win32 无操作."""
    if sys.platform == "win32":
        with contextlib.suppress(AttributeError, ValueError, OSError):
            signal.signal(signal.SIGBREAK, _win32_sigbreak_handler)


def parse_strategy_names() -> list[str]:
    """PAPER_STRATEGIES 逗号分隔解析; 缺省 7 个默认策略."""
    raw = env_str("PAPER_STRATEGIES", "").strip()
    if not raw or raw.lower() == "none":
        return list(DEFAULT_PAPER_STRATEGIES)
    return [n.strip() for n in raw.split(",") if n.strip()]


def _should_skip_non_trading_day() -> bool:
    """非交易日且未 PAPER_FORCE_RUN 时跳过。抽成函数方便全量套件单测打桩。"""
    if env_bool("PAPER_FORCE_RUN"):
        return False
    from my_trader_pkg.market.trading_session import is_trading_day

    return not is_trading_day()


def _parse_stop_time(raw: str) -> _dt.time | None:
    """``PAPER_STOP_TIME`` 严格解析 (A-4, 2026-09-15 审计): 非法输入返 None.

    旧实现用字符串比较 ``now.strftime("%H:%M") >= stop_time``: ``"9:30"`` (非补零)
    / ``"25:99"`` (非法) 等输入使比较恒假 → 永不停机整夜跑、EOD 日报全缺且无人
    告警。strptime 接受非补零小时但 ``time`` 比较与补零无关, 归一后语义稳定。
    """
    parts = raw.strip().split(":")
    # isascii: Unicode 数字 (如上标 ²) isdigit 也为 True 但 int() 会抛 —— 限 ASCII
    if len(parts) != 2 or not all(p.isascii() and p.isdigit() for p in parts):
        return None
    hh, mm = int(parts[0]), int(parts[1])
    if not (0 <= hh <= 23 and 0 <= mm <= 59):
        return None
    return _dt.time(hh, mm)


class PaperUniverse(list[dict[str, Any]]):
    """``resolve_universe`` 返回值: 条目列表 + 同一次读池的证据 ``pool_read``.

    空池留痕直接复用这份证据 (审计 20261124 RD-16: 不为写日报再读一次池,
    两次读之间池可能已变, 日报原因会与实际决策不同源)。
    """

    def __init__(self, rows: Iterable[dict[str, Any]] = (), *, pool_read: dict[str, Any]) -> None:
        super().__init__(rows)
        self.pool_read: dict[str, Any] = dict(pool_read)


def _pool_read_info(result: PoolReadResult, source: str) -> dict[str, Any]:
    """读池结果 → 留痕字段 (状态/快照身份/读取说明); 空池原因四态可辨 (RD-05)."""
    from my_trader_pkg.intel.pool_read_contract import PoolReadStatus

    status = result.status.value
    if not result.usable:
        note = result.note or f"{source} 读取状态 {status}"
    else:
        note = "" if result.records else f"{source} 有效空结论"
    verified = result.usable or result.status in {PoolReadStatus.STALE, PoolReadStatus.DEGRADED}
    provenance = result.provenance if verified else {}
    if result.status == PoolReadStatus.DEGRADED and result.latest_publication:
        # 降级留痕指向触发降级的发布，日报的池有效期仍取所选版本。
        provenance = result.latest_publication["provenance"]
    return {
        "note": note,
        "asof": (result.asof or None) if verified else None,
        "valid_until": result.valid_until,
        "pool_read_status": status,
        "pool_snapshot_id": provenance.get("snapshot_id"),
        "pool_payload_hash": provenance.get("payload_hash"),
        "pool_skipped_unverifiable": [
            item["file_name"] for item in result.skipped_unverifiable_snapshots
        ],
    }


def _pool_read_fields(info: dict[str, Any]) -> dict[str, Any]:
    """日报/心跳共用的读池留痕键 (空池时降级/缺失/非法/有效空机器可辨)."""
    fields = {
        "pool_read_status": info.get("pool_read_status"),
        "pool_snapshot_id": info.get("pool_snapshot_id"),
        "pool_payload_hash": info.get("pool_payload_hash"),
        "pool_read_note": info.get("note") or "",
        "pool_skipped_unverifiable": list(info.get("pool_skipped_unverifiable") or []),
    }
    if "pool_publication_wait" in info:
        fields["pool_publication_wait"] = info["pool_publication_wait"]
    return fields


def resolve_universe(today: _dt.date, lane: PaperLane | str | None = None) -> PaperUniverse:
    """选股池解析: PAPER_SYMBOLS 显式覆盖 > 泳道池源当日可用条目; 皆无返 [].

    返回 :class:`PaperUniverse` (list 子类), ``pool_read`` 携带本次读池证据。

    每条: ``{code, instrument, grade, position_cap, cap_pct, source, asof, valid_until}``。
    显式模式下 cap_pct/asof/valid_until=None, 由 ``compute_caps`` 落保守默认并留痕。
    pf 泳道 (high_pool) 路径经统一池接口 (策略库 SPEC §5, S2): 有界等待语义在
    Provider 内 (PAPER_UNIVERSE_WAIT_SEC, 默认 240s, 0 关闭) — 防竞态链尾落盘晚于
    09:30 整点触发造成的假空仓 (#4101)。

    lt 泳道 (lt_core, B3a REQ-L-018) 走 ``load_universe(selection="latest_not_after_as_of")`` **跨日有效期**
    口径: 季度批 (≈91 天) 的最新未超期快照入境, ``asof`` 记快照日期 (非当日),
    ``valid_until`` 记有效期截止; 未来快照/超期/日期不自洽 → 诚实空池 (不留假绿)。
    等待语义只对 high_pool 生效 (lt.core 是季度批, 与整点竞态无关)。
    """
    active = resolve_lane(lane)
    from my_trader_pkg.intel.pool_universe_provider import (
        code_to_instrument,
        load_universe,
    )

    raw = env_str("PAPER_SYMBOLS", "").strip()
    if raw:
        out: list[dict[str, Any]] = []
        for tok in raw.split(","):
            tok = tok.strip()
            if not tok:
                continue
            if "." in tok:
                instrument = tok.upper()
                code = tok.split(".")[0]
            else:
                code = tok
                instrument = code_to_instrument(code) or ""
            if not instrument:
                logger.warning("PAPER_SYMBOLS 条目 %r 无法解析 instrument, 跳过", tok)
                continue
            out.append(
                {
                    "code": code,
                    "instrument": instrument,
                    "grade": None,
                    "position_cap": "",
                    "cap_pct": None,
                    "source": "env",
                    "asof": None,
                    "valid_until": None,
                }
            )
        return PaperUniverse(
            out,
            pool_read={
                "note": "" if out else "PAPER_SYMBOLS 显式覆盖无可解析条目",
                "asof": None,
                "valid_until": None,
                "pool_read_status": "ENV_OVERRIDE",
                "pool_snapshot_id": None,
                "pool_payload_hash": None,
                "pool_skipped_unverifiable": [],
            },
        )

    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.config import IntelConfig

    cfg = IntelConfig.from_env()
    wait_status: str | None = None
    if active.pool_source == "high_pool":
        from my_trader_pkg.intel.pool_universe_provider import wait_for_publication

        waited = wait_for_publication(
            "high_pool", today, wait_sec=env_float("PAPER_UNIVERSE_WAIT_SEC", 240.0)
        )
        logger.info(
            "paper 发布等待 source=%s io_status=%s note=%s",
            waited.source,
            waited.io_status,
            waited.note,
        )
        wait_status = waited.io_status
    # 实时等待后的实际决策时点；历史读取的cutoff绝不由provider暗改。
    as_of = now_cn()
    if active.pool_source == "lt_core":
        result = load_universe(
            "lt_core",
            today,
            as_of=as_of,
            selection="latest_not_after_as_of",
            validity_days=int(cfg.lt_core_validity_days),
        )
    else:
        result = load_universe(active.pool_source, today, as_of=as_of, selection="as_of")
    logger.info(
        "paper 池读取 status=%s snapshot=%s hash=%s raw=%s selected=%s note=%s",
        result.status.value,
        result.provenance.get("snapshot_id"),
        result.provenance.get("payload_hash"),
        result.raw_count,
        result.selected_count,
        result.note,
    )
    pool_read = _pool_read_info(result, active.pool_source)
    if wait_status is not None:
        pool_read["pool_publication_wait"] = wait_status
    if not result.usable:
        return PaperUniverse(pool_read=pool_read)
    rows = [
        {
            "code": record.code,
            "instrument": record.instrument,
            "grade": record.grade,
            "position_cap": record.position_cap,
            "cap_pct": record.cap_pct,
            "source": record.source,
            "asof": record.asof,
            "valid_until": result.valid_until,
            "pool_read_status": result.status.value,
            "pool_snapshot_id": result.provenance["snapshot_id"],
            "pool_payload_hash": result.provenance["payload_hash"],
            "pool_as_of": result.provenance["as_of"],
        }
        for record in result.records
    ]
    return PaperUniverse(rows, pool_read=pool_read)


def _empty_universe_read_info(universe: list[dict[str, Any]]) -> dict[str, Any]:
    """空池留痕复用 ``resolve_universe`` 同一次读取的证据 (RD-16, 不二次读池).

    ``resolve_universe`` 被替换 (测试桩 / 调试) 而无读取证据时诚实记 ``UNRECORDED``,
    不补读、不编造状态。
    """
    info = getattr(universe, "pool_read", None)
    if isinstance(info, dict) and info:
        return info
    return {
        "note": "",
        "asof": None,
        "valid_until": None,
        "pool_read_status": "UNRECORDED",
        "pool_snapshot_id": None,
        "pool_payload_hash": None,
        "pool_skipped_unverifiable": [],
    }


def lt_universe_absence_info(today: _dt.date | None = None) -> dict[str, Any]:
    """lt 泳道独立诊断读 (只读): 空池原因 + 快照有效期.

    返回 ``{note, asof, valid_until, pool_read_status, ...}`` —— note 为空串时非空池
    (调用方按需忽略); asof/valid_until 供 no_universe 留痕 (pit-repro-20260928 F-4:
    空池时顶层 universe_asof 此前恒 null, asof 只存活在 note 文本里)。
    本函数自己读一次池, 只供没有 ``resolve_universe`` 结果的诊断调用方;
    runner 空池分支复用 ``PaperUniverse.pool_read``, 不再调用本函数 (RD-16)。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.intel.config import IntelConfig
    from my_trader_pkg.intel.pool_universe_provider import load_universe

    cfg = IntelConfig.from_env()
    day = today or now_cn().date()
    result = load_universe(
        "lt_core",
        day,
        as_of=now_cn(),
        selection="latest_not_after_as_of",
        validity_days=int(cfg.lt_core_validity_days),
    )
    return _pool_read_info(result, "lt_core")


def lt_universe_absence_note(today: _dt.date | None = None) -> str:
    """lt 泳道空池诊断 (只读, 供 no_universe 留痕): 无快照/超期/损坏可辨.

    空仓与「读不到池」必须可区分 (与 paper 日报 ``status`` 同纪律)。诊断入口,
    runner 主路径不调用 (空池原因复用 ``resolve_universe`` 的读取证据)。
    """
    return lt_universe_absence_info(today)["note"]


def compute_caps(universe: list[dict[str, Any]], initial_cash: float) -> dict[str, float]:
    """position_cap → 每标的 notional 上限 {instrument: 元}.

    长线和中线核心池的显式零仓位上限禁止开仓，由 PositionCapGate 拒绝买入。
    高级池用零值标记字段缺失，沿用 PAPER_DEFAULT_CAP_PCT，其他缺失或非法值也用该默认值。
    """
    default_pct = env_float("PAPER_DEFAULT_CAP_PCT", 0.1)
    caps: dict[str, float] = {}
    for u in universe:
        pct = u.get("cap_pct")
        if pct == 0.0 and u.get("source") in {"lt_core", "mt_core"}:
            caps[u["instrument"]] = 0.0
            continue
        if pct is None or pct <= 0:
            pct = default_pct
            logger.info(
                "position_cap 缺失/非法/占位0 (%s) → 保守默认 %.0f%%",
                u["instrument"],
                default_pct * 100,
            )
        caps[u["instrument"]] = initial_cash * pct
    return caps


def _apply_bar_env_overrides(strategy_name: str, instrument: str) -> None:
    """按标的覆写 bar_type env 为 MID-INTERNAL (工厂调用期读取).

    进程内覆写 dict 优先于 env_str 读取 (见 _paper_env_str): 策略工厂接口只认
    env 键 (经 env_utils 读取), 暂无参数化通道; 不写 os.environ —— 覆写本就
    进程内生效, 且棘轮 code_debt_env_bypass 禁 configs 域外直写 os.environ
    (#3821 曾用 __setitem__ 规避检测器, 属换形态非清偿, 已改正)。
    """
    for env_key, timeframe in _STRATEGY_BAR_ENV.get(strategy_name, []):
        _BAR_ENV_OVERRIDES[env_key] = f"{instrument}-{timeframe}-MID-INTERNAL"


def _paper_env_str(key: str, default: str = "") -> str:
    """paper 装配期 env 读取：进程内覆写优先 → env_str 兜底."""
    if key in _BAR_ENV_OVERRIDES:
        return _BAR_ENV_OVERRIDES[key]
    return env_str(key, default)


def build_paper_strategies(
    universe: list[dict[str, Any]], strategy_names: list[str]
) -> list[tuple[Any, str, str]]:
    """每标的 × 每策略实例化, 返回 [(strategy, instrument, strategy_name)].

    工厂是单标的模型 (bar_type 默认用 ``instruments[0]``), 逐标的传入
    ``[instrument]`` 即保证每实例绑对标的; NT Trader.add_strategy 对重名类
    自动编号 tag (-000/-001...), strategy id 天然唯一不串号。
    """
    from nautilus_trader.model import InstrumentId

    from strategies import STRATEGY_REGISTRY
    from strategies.registry import StrategyAssemblyRefused, ensure_strategy_assemblable

    out: list[tuple[Any, str, str]] = []
    for u in universe:
        instrument = u["instrument"]
        iid = InstrumentId.from_str(instrument)
        for name in strategy_names:
            # R8-T8 (2026-09-21): 退役/迁移中策略不装配 —— paper 泳道沿用本函数既有
            # 「点名不可用即跳过」语义（不炸整条 paper 链），但必须显式 ERROR 留痕，
            # 不允许静默按旧状态继续跑；逃生口 MT_STRATEGY_ALLOW_RETIRED=1 见 strategies.registry。
            try:
                ensure_strategy_assemblable(name)
            except StrategyAssemblyRefused as exc:
                logger.error("策略 %r 已退役/迁移中，标的 %s 跳过装配：%s", name, instrument, exc)
                continue
            factory = STRATEGY_REGISTRY.get(name)
            if factory is None:
                logger.warning("未知策略名 %r, 标的 %s 跳过该策略", name, instrument)
                continue
            _apply_bar_env_overrides(name, instrument)
            try:
                produced = factory(iid, [instrument], _paper_env_str)
            except Exception as e:
                logger.warning("策略 %s × %s 实例化失败: %s", name, instrument, e)
                continue
            if produced is None:
                logger.info("策略 %s × %s 工厂返回 None, 跳过", name, instrument)
                continue
            produced_list = produced if isinstance(produced, (list, tuple)) else [produced]
            for p in produced_list:
                if p is not None:
                    out.append((p, instrument, name))
    logger.info(
        "paper 策略装配完成: %d 标的 × %d 策略 → %d 实例",
        len(universe),
        len(strategy_names),
        len(out),
    )
    return out


class PositionCapGate:
    """高级池 position_cap 硬闸: BUY 后持仓 notional 超上限 → fail-closed 拒单.

    挂在 Sandbox ``submit_order`` 之前 (进程内包装, 不改 NT 模块),
    约束 7 策略 × 多标的的总敞口 —— 策略信号互相不知道对方存在,
    只有账户级闸门能防过度下单。NT RiskEngine ``max_notional_per_order``
    只限单笔, 盖不住累计敞口.
    """

    def __init__(
        self,
        caps: dict[str, float],
        position_qty_fn: Any,
        quote_fn: Any,
        total_cap: float | None = None,
    ) -> None:
        self._caps = dict(caps)
        self._position_qty_fn = position_qty_fn
        self._quote_fn = quote_fn
        self._total_cap = total_cap
        self._lock = threading.RLock()
        self._pending_by_key: dict[str, list[tuple[str, str, int, float]]] = {}

    def check(
        self,
        instrument_id_str: str,
        side: str,
        qty_int: int,
        limit_price: float = 0.0,
    ) -> tuple[bool, str]:
        with self._lock:
            # 单笔预检也必须计入已有在途预留，否则异步成交窗口会二次放行。
            return self._check_batch_unlocked([(instrument_id_str, side, qty_int, limit_price)])

    def _price(self, instrument_id_str: str, limit_price: float) -> float:
        price = float(limit_price or 0.0)
        if price <= 0:
            quote = None
            with contextlib.suppress(Exception):
                quote = self._quote_fn(instrument_id_str)
            if quote:
                price = float(quote.get("ask_price") or quote.get("last_price") or 0.0)
        return price

    def _held(self, instrument_id_str: str) -> int:
        return int(self._position_qty_fn(instrument_id_str) or 0)

    def _check_unlocked(
        self, instrument_id_str: str, side: str, qty_int: int, limit_price: float = 0.0
    ) -> tuple[bool, str]:
        if str(side).upper() != "BUY":
            return True, ""
        cap = self._caps.get(instrument_id_str)
        if cap is None:
            return True, ""
        if cap <= 0:
            return False, f"position_cap 闸: {instrument_id_str} 仓位上限为 0 (禁止开仓)"
        price = self._price(instrument_id_str, limit_price)
        if price <= 0 or not math.isfinite(price):
            return False, f"position_cap 闸无取价基准 ({instrument_id_str}), fail-closed"
        try:
            held = self._held(instrument_id_str)
        except Exception:
            return False, f"position_cap 闸取持仓失败 ({instrument_id_str}), fail-closed"
        projected = (held + qty_int) * price
        if projected > cap:
            return (
                False,
                f"position_cap 闸: {instrument_id_str} 买入后敞口 {projected:.0f} "
                f"超上限 {cap:.0f} (持仓 {held} + 本单 {qty_int} @ {price:.2f})",
            )
        return True, ""

    def check_batch(self, fields: list[tuple[str, str, int, float]]) -> tuple[bool, str]:
        """原子检查算法/组合订单列表，合并同标的买单后再比较累计 cap。"""
        with self._lock:
            return self._check_batch_unlocked(fields)

    def _check_batch_unlocked(self, fields: list[tuple[str, str, int, float]]) -> tuple[bool, str]:
        """在锁内检查当前持仓、在途预留和本批订单。"""
        pending: dict[str, float] = {}
        reference_prices: dict[str, float] = {}
        for reservations in self._pending_by_key.values():
            for iid, side, qty, limit_price in reservations:
                if str(side).upper() == "BUY":
                    price = self._price(iid, limit_price)
                    pending[iid] = pending.get(iid, 0.0) + qty * price
                    reference_prices[iid] = max(reference_prices.get(iid, 0.0), price)
        additions: dict[str, float] = {}
        for iid, side, qty, limit_price in fields:
            passed, reason = self._check_unlocked(iid, side, qty, limit_price)
            if not passed:
                return False, reason
            if str(side).upper() == "BUY":
                price = self._price(iid, limit_price)
                additions[iid] = additions.get(iid, 0.0) + qty * price
                reference_prices[iid] = max(reference_prices.get(iid, 0.0), price)
        for iid, notional in additions.items():
            if iid not in self._caps:
                continue
            try:
                held = self._held(iid)
                price = self._price(iid, 0.0)
            except Exception:
                return False, f"position_cap 闸取持仓失败 ({iid}), fail-closed"
            if price <= 0:
                price = reference_prices.get(iid, 0.0)
            if price <= 0 or not math.isfinite(price):
                if held:
                    return False, f"position_cap 闸无取价基准 ({iid}), fail-closed"
                continue
            projected = held * price + pending.get(iid, 0.0) + notional
            if projected > self._caps[iid]:
                return (
                    False,
                    f"position_cap 批量累计超上限 ({iid}): {projected:.0f} > {self._caps[iid]:.0f}",
                )
        if self._total_cap is not None:
            current_total = 0.0
            for iid in self._caps:
                try:
                    held = self._held(iid)
                    price = self._price(iid, 0.0)
                except Exception:
                    return False, f"组合累计 cap 取持仓失败 ({iid}), fail-closed"
                if price <= 0:
                    price = reference_prices.get(iid, 0.0)
                if held and (price <= 0 or not math.isfinite(price)):
                    return False, f"组合累计 cap 无取价基准 ({iid}), fail-closed"
                current_total += held * max(price, 0.0)
            current_total += sum(pending.values())
            if current_total + sum(additions.values()) > self._total_cap:
                return False, (
                    f"组合累计 cap: 买入后敞口 {current_total + sum(additions.values()):.0f} "
                    f"> 上限 {self._total_cap:.0f}"
                )
        return True, ""

    def reserve_batch(
        self, fields: list[tuple[str, str, int, float]], reservation_key: str
    ) -> tuple[bool, str]:
        """检查并预留在途敞口，防止 NT 持仓异步更新窗口双放行。"""
        with self._lock:
            if reservation_key in self._pending_by_key:
                return True, ""
            passed, reason = self._check_batch_unlocked(fields)
            if passed:
                self._pending_by_key[reservation_key] = list(fields)
            return passed, reason

    def release_reservation(self, reservation_key: str) -> None:
        with self._lock:
            self._pending_by_key.pop(reservation_key, None)


def install_position_cap_gate(
    paper_client: Any, gate: PositionCapGate, *, delivery: Any = None
) -> None:
    """兼容旧 paper 组合入口，将 ``PositionCapGate`` 接到 Sandbox 提交边界。"""
    if getattr(paper_client, "paper_cap_gate_installed", False):
        return
    if not hasattr(paper_client, "_pre_trade_risk_check"):
        from my_trader_pkg.common.paper_sandbox import install_position_cap_on_submit

        install_position_cap_on_submit(paper_client, gate, delivery=delivery)
        return
    orig = paper_client._pre_trade_risk_check

    def _checked(
        instrument_id_str: str,
        side: str,
        qty_int: int,
        limit_price: float = 0.0,
        order_type_str: str = "LIMIT",
        client_order_id: str = "",
        strategy_id: str = "",
    ) -> tuple[bool, str]:
        passed, reason = gate.check(instrument_id_str, side, qty_int, limit_price)
        if not passed:
            logger.warning("[PAPER CAP] 拒单: %s", reason)
            return False, reason
        return orig(
            instrument_id_str=instrument_id_str,
            side=side,
            qty_int=qty_int,
            limit_price=limit_price,
            order_type_str=order_type_str,
            client_order_id=client_order_id,
            strategy_id=strategy_id,
        )

    paper_client._pre_trade_risk_check = _checked
    paper_client.paper_cap_gate_installed = True


_NT_AVAILABLE = importlib.util.find_spec("nautilus_trader") is not None

# Sandbox 当前不能通过持久化 Cache/OMS 恢复跨进程持仓；启动期检测到 journal
# 未平仓时必须把连续性显式降级，禁止把下一交易日收益并入连续策略统计。
_CONTINUITY_STATUS = "CONTINUITY_READY"
_CONTINUITY_REASON = "no_unrestored_positions"

#: R2-02 (2026-09-19): 恢复态 —— 账本持仓经 NT 官方启动对账已落回 cache
CONTINUITY_RESTORED = "CONTINUITY_RESTORED"

#: 2026-09-29: 早退分支的连续性口径 —— **一律「未评估」**。
#: 这类分支（``no_universe`` / ``live_gate_conflict`` / ``non_trading_day`` /
#: ``bad_stop_time`` / ``no_xtquant_data`` / ``bad_pool_source``，以及带外
#: ``recover_eod`` 终态）都跑在冷启动缺口检测（``_detect_cold_start_gap``）**之前**，
#: 既没查 journal 未平仓也没建恢复快照；沿用 ``write_heartbeat`` 兜底的模块级默认
#: ``CONTINUITY_READY/no_unrestored_positions`` 等于把「未检测」写成「检测通过」
#: （28/9 实机：49 只未恢复持仓 + 49 个 gap 留痕，心跳却是 READY）。
#: 复用既有 ``CONTINUITY_UNAVAILABLE`` 词表（读方已在缺口/降级路径消费该值，
#: 不新增第二套枚举），reason 显式标注 ``*_not_evaluated`` 以便与「检测后降级」区分。
_NO_UNIVERSE_CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
_NO_UNIVERSE_CONTINUITY_REASON = "no_universe_not_evaluated"
#: R2-02: 本次运行的恢复快照（仅 READY 时赋值），供装配期/EOD 留痕读
_RESTORE_SNAPSHOT: Any = None


def paper_restore_enabled() -> bool:
    """R2-02 逃生口: ``PAPER_RESTORE=0`` 关闭跨日恢复（缺省**开**）.

    与 ``paper_confirm_gate.gate_enabled`` 同型: 缺省值唯一权威在本函数,
    调用点禁止另写默认实参（避免出现两个可改口径）。
    """
    raw = env_str("PAPER_RESTORE", "1").strip().lower()
    return raw not in ("0", "false", "no", "off", "")


def build_paper_restore_exec_engine_config() -> Any:
    """paper 泳道专用 exec engine 配置（R2-02）: 放开对账合成 + 关持续对账.

    - ``generate_missing_orders=True``: 允许执行引擎对「cache 空 / 报告有仓」
      的差异合成 RECONCILIATION 对账单 —— 恢复的唯一合法通道。
      **实盘路径恒 False**（``build_live_exec_engine_config`` 不动），此处只在
      paper 恢复态显式覆写（T03 钉子测试防串轨）。
    - ``open_check_interval_secs/position_check_interval_secs = None``: 关闭
      **盘中持续对账** —— 启动对账一次性应用即可，持续对账会把陈旧报告差异
      在盘中反复合成乱序单。

    2026-09-29（MC 五户跨日恢复 N4）: 实现**下沉**到
    ``engine.engine_assembly.build_restore_exec_engine_config`` 与 MC 泳道共用一份
    （禁同语义双实现）；本函数保留名字，是既有两个调用点
    （``plan_restore_wiring`` / T03 钉子测试）的入口，返回对象逐字段不变。
    """
    from my_trader_pkg.engine.engine_assembly import build_restore_exec_engine_config

    return build_restore_exec_engine_config()


def plan_restore_wiring(restore_snapshot: Any) -> dict[str, Any]:
    """恢复装配决策（纯函数，可脱离 NT 装配环境测）.

    - ``use_restore=False``（``None`` / 非 ``READY`` 快照）→ 三个字段全为
      「现状值」：不覆写期初现金、不传 exec engine 覆写 → ``_run`` 装配与
      恢复功能上线前**逐字段相等**（逃生口 ``PAPER_RESTORE=0``、无仓 EMPTY、
      快照降级 UNAVAILABLE 三条分支共用此路径）。
    - ``use_restore=True`` → 逐 venue 期初现金 + paper 专用 exec engine
      （``generate_missing_orders=True``；实盘配置不受影响）。

    **期初现金用 ``venue_starting_balances`` 而非 ``venue_cash_cny``**：前者 =
    账本现金 + 恢复持仓成本（NT 合成对账单会按 ``avg_px_open`` 扣一次成交额，
    直接用账本现金会双重扣减 —— 2026-09-19 E2E 实测，见 ``paper_restore`` 字段
    docstring）。日报/心跳的现金口径仍用 ``venue_cash_cny``（D1: 三户之和）。
    """
    use = bool(restore_snapshot is not None and getattr(restore_snapshot, "restorable", False))
    if not use:
        return {"use_restore": False, "venue_starting_balances": None, "exec_engine": None}
    return {
        "use_restore": True,
        "venue_starting_balances": dict(
            getattr(restore_snapshot, "venue_starting_balances", {}) or {}
        ),
        "exec_engine": build_paper_restore_exec_engine_config(),
    }


def resolve_restore_assembly(
    restore_snapshot: Any,
    instruments: list[str],
    initial_cash: float,
    *,
    owner_claims: Any = None,
    prior_restore_idempotency_key: str | None = None,
) -> dict[str, Any]:
    """恢复装配三元组：exec clients 配置 + exec engine（纯函数，可脱 NT 环境测）.

    **`_run` 装配决策的唯一权威消费点** —— 抽出来的理由（审计 P1-2）：原实现把
    「现金覆写是否真落到 exec clients 配置」「恢复态是否真用 paper 专用 exec engine」
    内联在 `_run` 里，测试只钉住了纯函数 `plan_restore_wiring`，把消费点改坏后
    94 项用例仍全绿。抽成函数后两个消费点都能被直接钉住。
    """
    wiring = plan_restore_wiring(restore_snapshot)
    # exited 只退出当期股票池，正净仓仍须注册标的并由对应 venue 完整恢复。
    assembly_instruments = list(instruments)
    if wiring["use_restore"]:
        assembly_instruments = list(
            dict.fromkeys(
                [
                    *instruments,
                    *(p.instrument_id for p in restore_snapshot.positions if p.open_qty > 0),
                ]
            )
        )
    from my_trader_pkg.engine.node_builder import build_sandbox_exec_clients_config

    restore_plan: Any = None
    if owner_claims is not None:
        from my_trader_pkg.sim.restore_owner_guard import (
            RestoreOwnerConflictError,
            cold_start_restore_plan,
        )

        restore_plan = cold_start_restore_plan(
            restore_snapshot,
            owner_claims,
            prior_restore_idempotency_key=prior_restore_idempotency_key,
        )
        if restore_plan.blocked and restore_plan.conflicts:
            raise RestoreOwnerConflictError(restore_plan.conflicts)

    return {
        "use_restore": wiring["use_restore"],
        "restore_plan": restore_plan,
        "instruments": assembly_instruments,
        "exec_clients": build_sandbox_exec_clients_config(
            assembly_instruments,
            initial_cash=initial_cash,
            venue_starting_balances=wiring["venue_starting_balances"],
            # E2E F1：账户逐 venue 配对（Sandbox <venue>-001 ↔ RESTORE_<V> 同账户），
            # 不再统一业务账户（多 venue 同 AccountId 会被 rc7 归一为单账户、少入金）。
            # E2E F2：快照 venue_cash_cny 的全部 venue 都要 Sandbox 账户入金。
            extra_venues=(
                tuple(sorted(str(v) for v in restore_snapshot.venue_cash_cny))
                if wiring["use_restore"]
                else None
            ),
            # E2E F3：恢复期启动对账合成单免佣（快照现金已含原交易费用，避免二次扣减）。
            fee_bps=0.0 if wiring["use_restore"] else None,
        ),
        "exec_engine": wiring["exec_engine"],
    }


def resolve_restore_factory(restore_snapshot: Any) -> Any:
    """恢复装配的 exec client 工厂选择（纯函数，可脱 NT 环境测）.

    恢复态 → 快照绑定工厂（``_restore_bound=True``，派生类名保持 NT 原名，见
    ``sim/restorable_sandbox`` docstring）；其余（逃生口 / 无仓 / 降级）→ NT 原生
    ``SandboxLiveExecClientFactory``（与恢复功能上线前逐字段相等）。

    2026-09-29（MC 五户跨日恢复 N4）: 实现**下沉**到
    ``sim.restorable_sandbox.select_restore_factory`` 与 MC 泳道共用一份
    （禁同语义双实现）；本函数保留名字与签名，返回的工厂对象逐字段不变。
    """
    from my_trader_pkg.sim.restorable_sandbox import select_restore_factory

    return select_restore_factory(restore_snapshot)


def _restore_verify_nt_types() -> tuple[Any, Any, Any]:
    """恢复核验只使用 rc7 公开模型类型。"""

    from nautilus_trader.model import AccountId, InstrumentId, Venue

    return AccountId, InstrumentId, Venue


def _account_cash_total(account: Any) -> float | None:
    """账户 CNY 总现金（``AccountBalance(total=Money(...))`` → float）。"""

    from nautilus_trader.model import Currency

    currency = Currency.from_str("CNY")
    balance = None
    with contextlib.suppress(Exception):
        balance = account.balance(currency)
    if balance is None:
        return None
    from my_trader_pkg.paper_restore import _cash_amount

    return _cash_amount(balance)


def _collect_restore_verification(
    cache: Any,
    portfolio: Any,
    restore_snapshot: Any,
    *,
    account_ids_by_venue: dict[str, str],
    ts_init: int = 0,
) -> Any:
    """从 node.cache/portfolio 采核验视图并调用纯核验（SPEC §8.4 L592-593）。

    E2E F1 修正（2026-10-28）：恢复态 Sandbox/报告客户端账户**逐 venue**
    ``<venue>-001``（不再统一业务账户），因此本采集器必须：

    - 持仓按 ``cache.positions_open(instrument_id=, account_id=<venue>-001)`` 逐所取，
      读取完整证券持仓集合，并由实际装配的 L2 账户逐项严格核验；
    - 现金按 ``portfolio.account(venue=Venue(v))`` **逐 venue 取账户**，禁止按
      ``id(acc)`` 分组或回退业务 ``snapshot.account_id`` —— 那会把多 venue 现金
      聚合成单账户总额，与逐 venue 核验口径冲突（E2E 首跑即此原因失败）。
    """

    from my_trader_pkg.paper_restore import verify_restore_positions

    _AccountId, _InstrumentId, Venue = _restore_verify_nt_types()
    # 核验完整原生净仓，不能按期待证券/账户预过滤而隐藏额外仓位。
    positions = list(cache.positions_open())

    cash_by_venue: dict[str, float | None] = {}
    for venue in restore_snapshot.venue_cash_cny:
        account = None
        with contextlib.suppress(Exception):
            account = portfolio.account(venue=Venue(str(venue)))
        cash_by_venue[str(venue)] = (
            _account_cash_total(account)
            if account is not None and str(account.id) == account_ids_by_venue.get(str(venue))
            else None
        )

    return verify_restore_positions(
        restore_snapshot,
        positions=positions,
        account_ids_by_venue=account_ids_by_venue,
        cash_by_venue=cash_by_venue,
        ts_init=ts_init,
    )


async def _await_restore_reconciliation(
    node: Any, snapshot: Any, *, timeout_sec: float = 30.0
) -> tuple[bool, str]:
    """等启动对账把快照持仓落回 cache（全部到位 → ``(True, "")``）.

    超时/不足 → ``(False, "restore_applied_incompletely")``：恢复不完整必须
    在日报/心跳显式降级为 ``CONTINUITY_UNAVAILABLE``（D4 口径，不给「大部分
    连续」的模糊结论）。

    2026-09-29（MC 五户跨日恢复 N4）: 实现**下沉**到
    ``sim.restorable_sandbox.await_restore_reconciliation`` 与 MC 泳道共用一份
    （禁同语义双实现）；本函数保留名字/签名/超时缺省，返回值逐字段不变。
    """
    from my_trader_pkg.sim.restorable_sandbox import await_restore_reconciliation

    return await await_restore_reconciliation(node, snapshot, timeout_sec=timeout_sec)


class _GapDetectionResult(list[dict[str, Any]]):
    """冷启动检测结果；列表兼容旧调用方，同时携带可靠性状态。"""

    def __init__(
        self,
        values: list[dict[str, Any]] | None = None,
        *,
        status: str = "OK",
        reason: str = "",
    ) -> None:
        super().__init__(values or [])
        self.status = status
        self.reason = reason


def _continuity_fields() -> dict[str, str]:
    """返回 paper 报告/心跳的连续性闸字段。"""
    return {
        "continuity_status": _CONTINUITY_STATUS,
        "continuity_reason": _CONTINUITY_REASON,
    }


def _intel_paths(lane: PaperLane | str | None = None) -> tuple[Path, Path]:
    """(泳道 paper 日报目录, 心跳目录), 走 IntelConfig 单源 (MT_INTEL_DATA_DIR 可覆盖)."""
    from my_trader_pkg.intel.config import IntelConfig

    active = resolve_lane(lane)
    cfg = IntelConfig.from_env()
    report_dir = lane_report_dir(active)
    report_dir.mkdir(parents=True, exist_ok=True)
    cfg.ensure_dirs()
    return report_dir, cfg.heartbeat_dir


def write_heartbeat(
    date_str: str,
    *,
    pnl: float | None,
    positions_n: int,
    note: str = "",
    status: str = "running",
    continuity_status: str | None = None,
    continuity_reason: str | None = None,
    lane: PaperLane | str | None = None,
    pool_read: dict[str, Any] | None = None,
) -> None:
    """心跳落盘 (watchdog 同款三件套纪律: ts/date + 业务字段); 按泳道分文件.

    ``pool_read`` = 读池留痕键 (``_pool_read_fields``), 空池分支传入 (RD-05)。

    落盘走 ``atomic_io`` 原子替换 (T3 审计 2026-09-15): 裸 ``write_text`` 半写
    会被消费方 (排障四查 / 系统健康检查) 读成解析失败——stack_watchdog 自身
    心跳同款纪律 (C-03 单一权威)。
    """
    try:
        from my_trader_pkg.common.atomic_io import atomic_write_json

        active = resolve_lane(lane)
        payload = {
            "ts": _project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat(),
            "date": date_str,
            "status": status,
            "pnl": pnl,
            "positions_n": positions_n,
            "lane": active.name,
            "account_id": active.account_id,
            "pool_source": active.pool_source,
            "continuity_status": continuity_status or _CONTINUITY_STATUS,
            "continuity_reason": continuity_reason or _CONTINUITY_REASON,
        }
        if note:
            payload["note"] = note
        if pool_read:
            payload.update(pool_read)
        if not _RECOVERY_RUN:
            # 批键观测（裁决「以乙为准」后）：只给**主跑**（09:30/09:32）接，恢复批
            # 显式不写。单独 try —— 观测字段绝不改退出码、也不得让心跳落盘失败。
            try:
                from my_trader_pkg.intel.config import IntelConfig
                from my_trader_pkg.intel.source_registry import batch_key_fields

                payload.update(
                    batch_key_fields(
                        active.heartbeat_name.removesuffix(".json"),
                        IntelConfig.from_env().data_dir,
                        today=_dt.date.fromisoformat(date_str),
                    )
                )
            except Exception as e:  # 观测字段绝不改退出码/心跳落盘（留痕在下方 debug）
                logger.debug("批键观测字段装配失败（non-fatal）: %s", e)
        atomic_write_json(lane_heartbeat_path(active), payload)
    except Exception as e:
        logger.warning("心跳落盘失败 (non-fatal): %s", e)


def _lane_fields(
    lane: PaperLane,
    universe: list[dict[str, Any]],
    *,
    snapshot_asof: str | None = None,
    snapshot_until: str | None = None,
) -> dict[str, Any]:
    """报告/心跳的泳道与有效期落库字段 (跨日语义可机械核验).

    ``universe_asof`` / ``universe_valid_until`` 只在宇宙内全部条目一致时给出
    单一值, 混合 (env 覆盖 / 多源) 时诚实记 None —— 不编造「统一有效期」。
    空宇宙时退化取池源级快照值 (pit-repro-20260928 F-4: 空池 ≠ 无溯源,
    lt_core 的 asof/valid_until 即便 0 admitted 也应机器可读)。
    """
    asofs = {str(u.get("asof")) for u in universe if u.get("asof")}
    untils = {str(u.get("valid_until")) for u in universe if u.get("valid_until")}

    def _pick(values: set[str], fallback: str | None) -> str | None:
        if len(values) == 1:
            return next(iter(values))
        if not values:  # 空宇宙 → 池源级快照值 (F-4)
            return fallback
        return None  # 混合来源 → 诚实 None

    return {
        "lane": lane.name,
        "account_id": lane.account_id,
        "pool_source": lane.pool_source,
        "universe_asof": _pick(asofs, snapshot_asof),
        "universe_valid_until": _pick(untils, snapshot_until),
    }


def _universe_projection(universe: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """日报 universe 条目投影 (含 asof/valid_until, 跨日有效期可回溯)."""
    keys = ("code", "instrument", "grade", "position_cap", "source", "asof", "valid_until")
    return [{k: u.get(k) for k in keys} for u in universe]


def collect_report_payload(
    node: Any,
    *,
    date_str: str,
    universe: list[dict[str, Any]],
    strategies_meta: list[tuple[Any, str, str]],
    initial_cash: float,
    note: str = "",
    lane: PaperLane | str | None = None,
    expected_venues: tuple[str, ...] | None = None,
    participation_scope: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """从 NT cache 采集当日 paper 组合快照 (纯采集, 无副作用).

    结构: 账户总额/现金/盈亏 + 订单与成交明细 + 持仓 + 按策略聚合贡献
    + 泳道/账户/宇宙有效期 (跨日语义落库)。
    node 为 None (装配失败路径) 时产出仅含 universe 与 note 的诚实留痕。
    """
    active = resolve_lane(lane)
    payload: dict[str, Any] = {
        "date": date_str,
        "mode": "paper",
        "initial_cash": initial_cash,
        "note": note,
        "universe": _universe_projection(universe),
        "strategies": [
            {
                "id": str(getattr(getattr(s, "id", None), "value", s)),
                "instrument": iid,
                "name": name,
            }
            for (s, iid, name) in strategies_meta
        ],
        **_lane_fields(active, universe),
        **_continuity_fields(),
    }
    if node is None:
        payload["status"] = "not_assembled"
        return payload

    from my_trader_pkg.common.paper_sandbox import is_reconciliation_fill

    if participation_scope is not None:
        payload["participation_schema_version"] = participation_scope["schema_version"]
        payload["journal_id"] = participation_scope["journal_id"]
        payload["participating_venues"] = list(participation_scope["declared_venues"])
        payload["newly_initialized"] = list(participation_scope["newly_initialized"])
    cache = node.cache
    orders: list[dict[str, Any]] = []
    fills: list[dict[str, Any]] = []
    with contextlib.suppress(Exception):
        for o in cache.orders():
            orders.append(
                {
                    "client_order_id": str(o.client_order_id),
                    "strategy_id": str(o.strategy_id),
                    "instrument_id": str(o.instrument_id),
                    "side": o.side.name if hasattr(o.side, "name") else str(o.side),
                    "quantity": float(o.quantity),
                    "price": float(o.price) if getattr(o, "price", None) is not None else None,
                    "status": o.status.name if hasattr(o.status, "name") else str(o.status),
                }
            )
            for ev in o.events():
                if type(ev).__name__ == "OrderFilled" and not is_reconciliation_fill(ev, cache):
                    # 原生 OrderFilled 字段: order_side / last_qty / last_px
                    side_name = (
                        ev.order_side.name if hasattr(ev.order_side, "name") else str(ev.order_side)
                    )
                    fills.append(
                        {
                            "client_order_id": str(o.client_order_id),
                            "strategy_id": str(o.strategy_id),
                            "instrument_id": str(o.instrument_id),
                            "side": side_name,
                            "quantity": float(ev.last_qty),
                            "price": float(ev.last_px),
                            "commission": str(ev.commission) if ev.commission is not None else None,
                            "native_commission": (
                                float(ev.commission.as_decimal())
                                if ev.commission is not None
                                else 0.0
                            ),
                        }
                    )
    positions: list[dict[str, Any]] = []
    valuation_known = True
    valuation_reason = ""
    try:
        native_positions = list(cache.positions())
    except Exception as exc:
        native_positions = []
        valuation_known = False
        valuation_reason = f"positions_unreadable:{type(exc).__name__}"
    for p in native_positions:
        iid_str = str(p.instrument_id)
        # 原生 Position 字段: avg_px_open (double) / realized_pnl (Money|None);
        # unrealized_pnl 是方法 (需行情价), 用 cache 最新 quote 中间价计算
        entry = {
            "strategy_id": str(p.strategy_id),
            "instrument_id": iid_str,
            "quantity": float(p.quantity),
            "avg_px": float(p.avg_px_open),
            "market_value": 0.0 if float(p.quantity) == 0 else None,
        }
        with contextlib.suppress(Exception):
            entry["realized_pnl"] = float(p.realized_pnl) if p.realized_pnl is not None else None
        with contextlib.suppress(Exception):
            from nautilus_trader.model import Price

            last_q = cache.quote(p.instrument_id)
            if last_q is not None:
                bid = float(last_q.bid_price)
                ask = float(last_q.ask_price)
                mid = (bid + ask) / 2.0 if (bid > 0 and ask > 0) else (ask if ask > 0 else bid)
                if mid > 0 and math.isfinite(mid):
                    native_price = Price.from_str(f"{mid:.9f}")
                    entry["market_value"] = float(p.notional_value(native_price).as_decimal())
                    entry["unrealized_pnl"] = float(p.unrealized_pnl(Price.from_str(f"{mid:.9f}")))
                else:
                    entry["unrealized_pnl"] = None
            else:
                entry["unrealized_pnl"] = None
        if float(p.quantity) != 0 and entry["market_value"] is None:
            valuation_known = False
            valuation_reason = "open_position_price_unavailable"
        positions.append(entry)

    from my_trader_pkg.common.paper_sandbox import sandbox_funds_view

    total = free = cash_total = market_value = pnl = None
    initial_total_cash = None
    charged_fees = native_fees = stamp_tax = fee_adjustment = None
    funds_view: dict[str, Any] | None = None
    try:
        funds_view = sandbox_funds_view(
            cache,
            expected_venues=expected_venues,
            trade_date=_dt.date.fromisoformat(date_str),
        )
        charged_fees = float(funds_view["journal_fee_total"])
        native_fees = float(funds_view["native_fee_total"])
        stamp_tax = float(funds_view["stamp_tax"])
        fee_adjustment = float(funds_view["journal_fee_adjustment"])
        cash_total = float(funds_view["total_fund"])
        free = float(funds_view["available_fund"])
        initial_total_cash = (
            sum(float(value) for value in participation_scope["initial_cash_by_venue"].values())
            if participation_scope is not None
            else initial_cash * funds_view["native_accounts"]
        )
        if participation_scope is not None:
            payload["participation_schema_version"] = participation_scope["schema_version"]
            payload["newly_initialized"] = list(participation_scope["newly_initialized"])
        if valuation_known:
            market_value = sum(float(position["market_value"]) for position in positions)
            total = cash_total + market_value
            pnl = total - initial_total_cash
    except Exception as exc:
        valuation_known = False
        valuation_reason = f"cash_unavailable:{type(exc).__name__}"

    realized_sum = 0.0
    unrealized_total = 0.0
    for p in positions:
        if p.get("realized_pnl") is not None:
            realized_sum += float(p["realized_pnl"])
        if p.get("unrealized_pnl") is not None:
            unrealized_total += float(p["unrealized_pnl"])
    realized_total = realized_sum - fee_adjustment if fee_adjustment is not None else None
    positions = [position for position in positions if position["quantity"] != 0]
    payload.update(
        {
            "status": "ok" if valuation_known and total is not None else "valuation_unavailable",
            "valuation_reason": valuation_reason,
            "initial_total_cash": initial_total_cash,
            "participating_venues": list(expected_venues or ()),
            "cash_total": cash_total,
            "market_value": market_value,
            "account_total": total,
            "account_free": free,
            "pnl": pnl,
            "realized_pnl": round(realized_total, 4) if realized_total is not None else None,
            "unrealized_pnl": round(unrealized_total, 4),
            "stamp_tax": stamp_tax,
            "journal_fee_total": round(charged_fees, 4) if charged_fees is not None else None,
            "native_fee_total": round(native_fees, 4) if native_fees is not None else None,
            "journal_fee_adjustment": round(fee_adjustment, 4)
            if fee_adjustment is not None
            else None,
            "orders": orders,
            "fills": fills,
            "positions": positions,
            "orders_n": len(orders),
            "fills_n": len(fills),
            "positions_n": len(positions),
        }
    )
    return payload


def persist_report(payload: dict[str, Any], lane: PaperLane | str | None = None) -> Path | None:
    """日报落盘 <泳道日报目录>/paper_YYYYMMDD.json, 返回路径.

    写侧守卫 (2026-09-14, 见 ``paper_runner_guard``): 盘上已有 ``status="ok"`` 日报时
    拒绝降级覆写 (09-09 手工第二实例把当日成交日报覆写成 no_universe 的复发路径);
    正常覆写先备份 ``.replaced-*.bak``; 落盘走 ``common.atomic_io`` 原子替换
    (裸 write_text 半写会被读侧当成「没有报告」)。
    """
    try:
        report_dir, _hb = _intel_paths(lane)
        path = report_dir / f"paper_{payload['date'].replace('-', '')}.json"
        out = write_report_guarded(path, payload)
        if out is None:
            logger.error("paper 日报未落盘 (降级覆写被守卫拒绝): %s", path)
            return None
        logger.info("paper 日报已落盘: %s", out)
        return out
    except Exception as e:
        logger.error("paper 日报落盘失败: %s", e)
        return None


def _journal_day_bounds_ns(date_str: str) -> tuple[int, int]:
    """CN 自然日 [00:00, 24:00) 的 ns 闭开界 (journal ts_event 为 ns epoch)."""
    from my_trader_pkg.common.tz_utils import CN_TZ

    day = _dt.datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=CN_TZ)
    lo = int(day.timestamp())
    return lo * 1_000_000_000, (lo + 86_400) * 1_000_000_000


def _journal_day_trades(date_str: str, journal: Any = None) -> list[dict[str, Any]]:
    """读 journal 当日成交 (升序); journal 可注入供测试, 缺省全局单例."""
    if journal is None:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        journal = get_daily_journal()
    lo, hi = _journal_day_bounds_ns(date_str)
    rows = journal.query_trades(start_ts=lo, end_ts=hi, limit=1_000_000)
    rows.sort(key=lambda r: r.get("ts_event") or 0)
    return rows


def _journal_fallback_payload(
    date_str: str,
    universe: list[dict[str, Any]],
    strategies_meta: list[tuple[Any, str, str]],
    initial_cash: float,
    *,
    journal: Any = None,
    lane: PaperLane | str | None = None,
    participation_scope: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """cache 不可用时仅保留当日成交与成本流水，账户估值明确未知。

    当日流水不包含历史现金，也不能证明停机后持仓市值；不得由当前默认本金
    拼出账户NAV。参与集合与原始本金仅来自同journal的耐久scope事实。
    """
    if journal is None:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        journal = get_daily_journal()
    if participation_scope is None:
        with contextlib.suppress(AttributeError, RuntimeError):
            participation_scope = journal.get_participation()
    rows = _journal_day_trades(date_str, journal)
    if not rows:
        return None
    from my_trader_pkg.paper_restore import replay_open_costs

    replay_states = replay_open_costs(rows)
    fills: list[dict[str, Any]] = []
    per_inst: dict[str, dict[str, float]] = {}
    total_commission = 0.0
    for r in rows:
        qty = float(r.get("quantity") or 0)
        px = float(r.get("price") or 0)
        amount = float(r.get("amount") or (qty * px))
        commission = float(r.get("commission") or 0)
        side = str(r.get("side") or "").upper()
        fills.append(
            {
                "client_order_id": str(r.get("order_id") or r.get("trade_id") or ""),
                "strategy_id": "unknown",
                "instrument_id": str(r.get("instrument_id")),
                "side": side,
                "quantity": qty,
                "price": px,
                "commission": commission,
                "ts_event": r.get("ts_event"),
            }
        )
        agg = per_inst.setdefault(
            str(r.get("instrument_id")),
            {"buy_qty": 0.0, "buy_amount": 0.0, "sell_qty": 0.0, "sell_amount": 0.0},
        )
        if side == "BUY":
            agg["buy_qty"] += qty
            agg["buy_amount"] += amount
        else:
            agg["sell_qty"] += qty
            agg["sell_amount"] += amount
        total_commission += commission

    positions: list[dict[str, Any]] = []
    realized_total = 0.0
    for iid, a in sorted(per_inst.items()):
        # avg_buy = amount 口径累计买入均价：只喂当日 realized 统计（历史指标，
        # 语义不动）；当前持仓字段（avg_px / open_cost_total）用 NT 重放成本。
        avg_buy = a["buy_amount"] / a["buy_qty"] if a["buy_qty"] > 0 else 0.0
        st = replay_states.get(iid)
        if st is None:
            # 防御兜底：重放按脏行纪律跳过的行不会进入 states（如 instrument_id
            # 缺失被重放剔除而聚合仍在）→ 数量/成本退回旧聚合口径
            open_qty = a["buy_qty"] - a["sell_qty"]
            cost_px = avg_buy
        else:
            open_qty = st.open_qty
            if st.rebuildable:
                cost_px = st.avg_px
            else:
                logger.warning(
                    "EOD 兜底 %s 成本无法按 NT 语义可靠重建, 回退历史累计买入均价 (仅估值口径)",
                    iid,
                )
                cost_px = st.cumulative_avg_px
        if open_qty != 0:
            positions.append(
                {
                    "strategy_id": "unknown",
                    "instrument_id": iid,
                    "quantity": open_qty,
                    "avg_px": round(cost_px, 6),
                    "realized_pnl": None,
                    "unrealized_pnl": None,
                }
            )
        matched = min(a["sell_qty"], a["buy_qty"])
        realized_total += a["sell_amount"] - matched * avg_buy
    realized_total -= total_commission

    # 对称披露 (A-3, 2026-09-15 审计): 本路径 commission 行已含印花税
    # (wire_sandbox_fill_journal 卖出单向外挂), 按同源费率单列 stamp_tax 字段,
    # 与 cache 主路径 (补扣后) 同日可比。
    from my_trader_pkg.common.paper_sandbox import sandbox_fee_bps

    _c_bps, stamp_bps = sandbox_fee_bps()
    stamp_tax = round(sum(a["sell_amount"] for a in per_inst.values()) * stamp_bps / 10_000.0, 4)
    payload: dict[str, Any] = {
        "date": date_str,
        "mode": "paper",
        "initial_cash": initial_cash,
        "note": (
            "eod; cache 采集为空, 已按 journal 当日成交兜底 "
            f"({len(rows)} 笔; 当日流水不证明完整账户现金或市值，估值不可用)"
        ),
        "universe": _universe_projection(universe),
        "strategies": [
            {
                "id": str(getattr(getattr(s, "id", None), "value", s)),
                "instrument": iid,
                "name": name,
            }
            for (s, iid, name) in strategies_meta
        ],
        "status": "valuation_unavailable",
        "valuation_reason": "journal_day_facts_only",
        "account_total": None,
        "account_free": None,
        "cash_total": None,
        "market_value": None,
        "pnl": None,
        "realized_pnl": round(realized_total, 4),
        "unrealized_pnl": None,
        "stamp_tax": stamp_tax,
        "orders": [],
        "fills": fills,
        "positions": positions,
        "orders_n": 0,
        "fills_n": len(fills),
        "positions_n": len(positions),
        "journal_fills_n": len(rows),
        "source": "journal_fallback",
        **_lane_fields(resolve_lane(lane), universe),
    }
    if participation_scope is not None:
        payload.update(
            participating_venues=list(participation_scope["declared_venues"]),
            participation_schema_version=participation_scope["schema_version"],
            journal_id=participation_scope["journal_id"],
            newly_initialized=list(participation_scope["newly_initialized"]),
            initial_total_cash=sum(
                float(value) for value in participation_scope["initial_cash_by_venue"].values()
            ),
        )
    return payload


def _journal_open_positions(*, journal: Any = None) -> list[dict[str, Any]]:
    """journal 全量净持仓 (买 - 卖, 非零即未平), 供冷启动缺口判定.

    不设时间下界: Sandbox 冷启动恒为空, 只要 journal 记有未平净仓
    (昨日持仓或同日重启前买入), 即与实际账户脱节, 全部计入缺口。

    当前持仓成本基价复用 ``paper_restore.replay_open_costs`` (NT
    ``Position.apply`` 语义, 2026-10-15 修正): 病态序列 (超卖/翻空) 无法按
    NT 语义可靠重建时回退历史累计买入均价并告警 —— 仅留痕口径, 不编造成本。
    """
    if journal is None:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        journal = get_daily_journal()
    rows = journal.query_trades(limit=1_000_000)
    from my_trader_pkg.paper_restore import replay_open_costs

    states = replay_open_costs(rows)
    positions: list[dict[str, Any]] = []
    for iid, st in sorted(states.items()):
        if st.open_qty <= 0:
            continue
        if not st.rebuildable:
            logger.warning(
                "journal 净持仓 %s 成本无法按 NT 语义可靠重建, 回退历史累计买入均价 (仅留痕口径)",
                iid,
            )
        positions.append(
            {
                "instrument_id": iid,
                "open_qty": st.open_qty,
                "avg_px": round(st.avg_px if st.rebuildable else st.cumulative_avg_px, 6),
            }
        )
    return positions


def _detect_cold_start_gap(
    date_str: str,
    *,
    journal: Any = None,
    report_dir: Path | None = None,
    lane: PaperLane | str | None = None,
) -> list[dict[str, Any]]:
    """冷启动持仓缺口留痕 (诚实记录, 不尝试恢复).

    NT Sandbox 账户/持仓不持久: 进程每次启动 (含盘中重启) 组合恒为初始资金,
    journal 里的未平仓位并不存在。本函数只写 ``gap_YYYYMMDD_<标的>.json``
    留痕 + warning 日志 —— 与 momentum_confirm launcher ``_detect_gap`` 同设计。
    恢复需走真实下单生命周期, 会破坏 T+1 与成本基价语义, 明确不做
    (2026-09-10 合成 OrderFilled spike 实证: NT OMS 静默丢弃无订单成交事件)。

    journal 不可读/落盘失败只 warning 不阻断启动，但必须把连续性标为
    ``CONTINUITY_UNAVAILABLE``，不能把未知状态当作无持仓。journal 已按泳道隔离
    (见 ``isolate_lane_state_db``): 读到的未平仓必属本泳道
    账户, 不会把 pf 泳道持仓记成 lt 户缺口 —— 反之亦然。
    """
    active = resolve_lane(lane)
    try:
        positions = _journal_open_positions(journal=journal)
    except Exception as e:
        logger.warning("冷启动缺口检测跳过 (journal 不可读): %s", e)
        return _GapDetectionResult([], status="UNAVAILABLE", reason="journal_unreadable")
    if not positions:
        return _GapDetectionResult()
    if report_dir is None:
        report_dir, _hb = _intel_paths(active)
    stamp = date_str.replace("-", "")
    written: list[dict[str, Any]] = []
    write_failed = False
    for p in positions:
        gap = {
            "date": date_str,
            "instrument_id": p["instrument_id"],
            "open_qty": p["open_qty"],
            "avg_px": p["avg_px"],
            "reason": "engine_restart_sandbox_state_lost",
            "lane": active.name,
            "account_id": active.account_id,
            # R2-02 T04: 留痕语义从「终态缺口」变为「待恢复清单 + 结果回填」。
            # 进入冷启动缺口分支即表示本轮**未恢复**（PAPER_RESTORE=0 或快照降级）；
            # 恢复成功路径的留痕见 ``_write_restore_gap_entries``（并在对账成功后
            # 由 ``_stamp_gap_resolution`` 回填为 restored）。
            "resolution": "unrestored",
        }
        path = report_dir / f"gap_{stamp}_{p['instrument_id']}.json"
        try:
            path.write_text(
                json.dumps(gap, ensure_ascii=False, indent=2, allow_nan=False),
                encoding="utf-8",
            )
        except (OSError, ValueError) as e:
            logger.warning("冷启动缺口留痕落盘失败 (%s): %r", path.name, e)
            write_failed = True
            continue
        written.append(gap)
    if written:
        from my_trader_pkg.paper_continuity import build_recovery_plan, write_recovery_plan

        plan = build_recovery_plan(
            date=date_str,
            lane=active.name,
            account_id=active.account_id,
            positions=written,
        )
        try:
            write_recovery_plan(report_dir / f"recovery_{stamp}.json", plan)
        except (OSError, ValueError) as e:
            logger.warning("跨日恢复计划落盘失败 (%s): %s", stamp, e)
        logger.warning(
            "冷启动持仓缺口: %d 只标的 (Sandbox 不持久已清零, 已留痕 gap_%s_*.json): %s",
            len(written),
            stamp,
            ", ".join(f"{g['instrument_id']}×{g['open_qty']:g}" for g in written),
        )
    if write_failed:
        return _GapDetectionResult(written, status="UNAVAILABLE", reason="gap_persist_failed")
    return _GapDetectionResult(written)


def _apply_gap_detection_status(date_str: str) -> None:
    """缺口检测 → 连续性状态（现状语义原样保留，供恢复关闭/降级分支复用）."""
    global _CONTINUITY_STATUS, _CONTINUITY_REASON
    gaps = _detect_cold_start_gap(date_str)
    detection_status = str(getattr(gaps, "status", "OK") or "OK")
    if detection_status != "OK":
        _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
        _CONTINUITY_REASON = str(
            getattr(gaps, "reason", "cold_start_gap_detection_unavailable")
            or "cold_start_gap_detection_unavailable"
        )
    elif gaps:
        _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
        _CONTINUITY_REASON = "engine_restart_sandbox_state_lost"
    else:
        _CONTINUITY_STATUS = "CONTINUITY_READY"
        _CONTINUITY_REASON = "no_unrestored_positions"


def _write_restore_gap_entries(
    snapshot: Any, date_str: str, lane: PaperLane, *, resolution: str = "unrestored"
) -> list[Path]:
    """恢复态留痕：把「待恢复清单」逐标的落 ``gap_*.json``（与冷启动缺口同族）.

    R2-02 §3.4：留痕从「终态缺口」变为「待恢复清单 + 恢复结果回填」——
    恢复成功后调用方传 ``resolution="restored"`` 回填（见 ``_stamp_gap_resolution``）。
    落盘失败只 warning，不阻断启动（恢复本身不依赖留痕）。
    """
    report_dir, _hb = _intel_paths(lane)
    stamp = date_str.replace("-", "")
    written: list[Path] = []
    for pos in getattr(snapshot, "positions", []) or []:
        gap = {
            "date": date_str,
            "instrument_id": pos.instrument_id,
            "open_qty": pos.open_qty,
            "avg_px": pos.avg_px,
            "reason": "engine_restart_sandbox_state_lost",
            "lane": lane.name,
            "account_id": lane.account_id,
            "resolution": resolution,
            "restore_ledger_hash": getattr(snapshot, "ledger_hash", ""),
        }
        path = report_dir / f"gap_{stamp}_{pos.instrument_id}.json"
        try:
            path.write_text(
                json.dumps(gap, ensure_ascii=False, indent=2, allow_nan=False),
                encoding="utf-8",
            )
        except (OSError, ValueError) as e:
            logger.warning("恢复留痕落盘失败 (%s): %r", path.name, e)
            continue
        written.append(path)
    if written:
        logger.info("恢复留痕: %d 只标的写入 gap 清单 (resolution=%s)", len(written), resolution)
    return written


def _stamp_gap_resolution(date_str: str, lane: PaperLane, resolution: str) -> int:
    """回填当日 gap 文件的 ``resolution``（恢复成功 → ``restored``）.

    只改 ``resolution`` 字段，其余内容原样保留（留痕只增不改的原则：此处是
    同一份留痕的结果回填，不新增也未删改历史事实）。
    """
    report_dir, _hb = _intel_paths(lane)
    stamp = date_str.replace("-", "")
    updated = 0
    for path in sorted(report_dir.glob(f"gap_{stamp}_*.json")):
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.warning("gap 留痕回填读取失败 (%s): %r", path.name, e)
            continue
        if not isinstance(payload, dict) or payload.get("resolution") == resolution:
            continue
        payload["resolution"] = resolution
        try:
            path.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False),
                encoding="utf-8",
            )
        except (OSError, ValueError) as e:
            logger.warning("gap 留痕回填落盘失败 (%s): %r", path.name, e)
            continue
        updated += 1
    if updated:
        logger.info("gap 留痕回填: %d 个文件 → resolution=%s", updated, resolution)
    return updated


def _crossday_carryover(
    date_str: str,
    universe: list[dict[str, Any]],
    *,
    journal: Any = None,
    lane: PaperLane | str | None = None,
) -> dict[str, Any]:
    """跨日延续持仓留痕 (B3a REQ-L-018 跨日语义): 今日之前 journal 未平净仓.

    语义边界 (诚实定义, 不越权):

    - **延续 = 账本事实**: NT Sandbox 冷启动不恢复持仓 (见
      ``_detect_cold_start_gap``), 本块把「昨日及更早成交留下的净持仓」逐条落库,
      供次日复核/对账; 不做状态复活, 不据此补发订单;
    - ``in_universe=True``: 该标的仍在当期有效宇宙内, 由本进程策略继续管理;
    - ``exited=True``: 条目已退出当期宇宙 (非当期 lt.core admitted) → **不再新开仓**
      (无策略实例/无 cap 条目), 既有持仓不因退出强平 (SPEC §8.3 无机械止损 /
      §9.3 建仓纪律), 仅留痕;
    - journal 读失败 → 块内 ``status=unavailable`` 留痕, 不阻断日报落盘。

    当前持仓成本基价复用 ``paper_restore.replay_open_costs`` (NT
    ``Position.apply`` 语义, 2026-10-15 修正): 病态序列 (超卖/翻空) 无法按
    NT 语义可靠重建时回退历史累计买入均价并告警 —— 仅留痕口径, 不编造成本。
    """
    active = resolve_lane(lane)
    block: dict[str, Any] = {"lane": active.name, "account_id": active.account_id}
    try:
        rows = _journal_rows_before(date_str, journal=journal)
    except Exception as e:
        logger.warning("跨日延续持仓读取失败 (non-fatal): %s", e)
        block.update({"status": "unavailable", "note": f"journal 不可读: {e}", "positions": []})
        return block

    from my_trader_pkg.paper_restore import replay_open_costs

    states = replay_open_costs(rows)
    in_universe = {str(u.get("instrument")) for u in universe}
    positions: list[dict[str, Any]] = []
    for iid, st in sorted(states.items()):
        if st.open_qty <= 0:
            continue
        if not st.rebuildable:
            logger.warning(
                "跨日延续 %s 成本无法按 NT 语义可靠重建, 回退历史累计买入均价 (仅留痕口径)",
                iid,
            )
        held = iid in in_universe
        positions.append(
            {
                "instrument_id": iid,
                "open_qty": st.open_qty,
                "avg_px": round(st.avg_px if st.rebuildable else st.cumulative_avg_px, 6),
                "in_universe": held,
                "exited": not held,
            }
        )
    exited_n = sum(1 for p in positions if p["exited"])
    block.update(
        {
            "status": "ok",
            "as_of_date": date_str,
            "positions": positions,
            "positions_n": len(positions),
            "exited_n": exited_n,
            "note": (
                f"跨日延续 {len(positions)} 只 (其中 {exited_n} 只已退出宇宙, 不再新开仓; "
                "Sandbox 冷启动不恢复持仓, 此处仅账本留痕)"
            ),
        }
    )
    if positions:
        logger.info("跨日延续持仓: %d 只 (已退出宇宙 %d 只)", len(positions), exited_n)
    return block


def _journal_rows_before(date_str: str, *, journal: Any = None) -> list[dict[str, Any]]:
    """今日 00:00 (CN) 之前的 journal 成交行 (跨日延续口径, 升序)."""
    if journal is None:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        journal = get_daily_journal()
    lo, _hi = _journal_day_bounds_ns(date_str)
    rows = journal.query_trades(end_ts=lo, limit=1_000_000)
    rows.sort(key=lambda r: r.get("ts_event") or 0)
    return rows


def _stamp_carryover(
    payload: dict[str, Any],
    date_str: str,
    universe: list[dict[str, Any]],
    *,
    journal: Any = None,
    lane: PaperLane | str | None = None,
) -> dict[str, Any]:
    """把跨日延续块写入日报 (EOD 一次, 不进 30s 心跳路径).

    R2-02 T04: 追加 ``restored`` / ``restore_manifest`` / ``restore_ledger_hash``
    —— 让「跨日延续」从「仅账本留痕」升级为「账本留痕 + 本轮恢复结果」，
    下游据此判断该轮能否作为**连续账户业绩**（I2/I6 不变式）。
    """
    active = resolve_lane(lane)
    block = _crossday_carryover(date_str, universe, journal=journal, lane=lane)
    block["restored"] = _CONTINUITY_STATUS == CONTINUITY_RESTORED
    manifest = lane_report_dir(active) / f"restore_{date_str.replace('-', '')}.json"
    if manifest.exists():
        block["restore_manifest"] = manifest.name
    if _RESTORE_SNAPSHOT is not None:
        block["restore_ledger_hash"] = str(getattr(_RESTORE_SNAPSHOT, "ledger_hash", ""))
    payload["carryover"] = block
    return payload


def _overlay_journal_crosscheck(
    payload: dict[str, Any], date_str: str, *, journal: Any = None
) -> dict[str, Any]:
    """cache 口径日报叠加 journal 对账计数, 不符时在 note 显式披露."""
    try:
        rows = _journal_day_trades(date_str, journal)
    except Exception as e:  # 对账失败不毁日报, 但必须留痕
        payload["journal_fills_n"] = None
        payload["note"] = f"{payload.get('note') or ''}; journal 对账查询失败: {e}".strip("; ")
        return payload
    payload["journal_fills_n"] = len(rows)
    cache_fills = int(payload.get("fills_n") or 0)
    if len(rows) != cache_fills:
        payload["note"] = (
            f"{payload.get('note') or ''}; ⚠ journal 对账不符: cache fills_n={cache_fills}"
            f" vs journal {len(rows)} 笔"
        ).strip("; ")
    return payload


def _eod_payload_has_dynamic(payload: dict[str, Any] | None) -> bool:
    """cache 采集是否拿到任何动态数据 (订单/成交/持仓)."""
    if not payload:
        return False
    return bool(
        payload.get("orders")
        or payload.get("fills")
        or payload.get("positions")
        or payload.get("orders_n")
        or payload.get("fills_n")
        or payload.get("positions_n")
    )


def _choose_eod_payload(
    pre_stop: dict[str, Any] | None,
    post_stop: dict[str, Any] | None,
    journal_fallback: dict[str, Any] | None,
    *,
    post_stop_complete: bool = False,
) -> dict[str, Any]:
    """原生排空且cache完整时用最终快照；否则依次使用停机前快照与journal。

    三者全空返回 ``{}`` (诚实空, 调用方 persist 前 cache/post 至少其一
    实为 dict —— collect_report_payload 不返回 None)。
    """
    if post_stop_complete and post_stop is not None:
        return post_stop
    if pre_stop is not None and _eod_payload_has_dynamic(pre_stop):
        return pre_stop
    if post_stop is not None and _eod_payload_has_dynamic(post_stop):
        return post_stop
    if journal_fallback is not None:
        return journal_fallback
    return post_stop or pre_stop or {}


def _push_paper_funds_to_pa(
    node: Any,
    account_id: str | None = None,
    *,
    expected_venues: tuple[str, ...] | None = None,
    trade_date: _dt.date | None = None,
) -> bool:
    """Sandbox 账户资金灌入 PortfolioAccess, 返回是否成功.

    账户 id 是 ``<venue>-001`` (不再是自研 sim 的 PAPER-001). 缺这步 BUY
    会被 ComplianceLimits「组合总市值不可用」 fail-closed 拒.
    """
    from my_trader_pkg.common.paper_sandbox import push_sandbox_funds_to_pa

    return push_sandbox_funds_to_pa(
        node,
        account_id=account_id,
        expected_venues=expected_venues,
        trade_date=trade_date,
    )


def _relax_fat_finger_strict_for_paper() -> None:
    """paper 进程内放宽 Fat-finger 的「样本不足 fail-closed」.

    根因 (2026-08-21 冒烟实证): FatFingerGuard.record() 唯一生产调用点在
    web 手动下单路径 (ipc_handlers.order_handler), 策略驱动下单从不积累
    样本 → 短命 paper 进程每日冷启动, strict_on_insufficient=True 下每笔
    单恒被「历史数据不足 (0/5)」拒, 组合永远空转。

    作用域: 只动本进程惰性单例的 strict 标志 (样本不足时放行并留痕),
    数量/名义/NAV 硬限依然生效; 外层另有 position_cap 硬闸 + NT
    RiskEngine 限额 + 本进程不接真实柜台, 放宽不引入资金风险。
    可用 MT_RISK_FAT_FINGER_STRICT_ON_INSUFFICIENT=1 显式恢复严格。
    """
    if env_truthy_strict_one("MT_RISK_FAT_FINGER_STRICT_ON_INSUFFICIENT"):
        return
    try:
        from my_trader_pkg.risk.fat_finger_guard import get_fat_finger_guard

        get_fat_finger_guard()._strict_on_insufficient = False
        logger.info(
            "Fat-finger strict_on_insufficient 已放宽 (paper 进程内; "
            "策略单无样本积累路径, 严格模式会全天拒首单)"
        )
    except Exception as e:
        logger.warning("Fat-finger strict 放宽失败 (non-fatal): %s", e)


# 成交即时告警 (2026-09-16): 用户诉求「买入后要收到通知」。
# 三处纪律:
#   ① **不阻塞撮合** —— Sandbox 成交回调跑在 NT 事件循环上, 而 send_alert 是
#      同步 urllib 串行多渠道 (每个最坏 10s 超时)。必须甩到独立线程池, 否则一笔
#      成交能把事件循环按住数秒 (与 adapters/huaxin/execution_cond 的 to_thread
#      同款理由);
#   ② **不刷屏** —— 拆单会把同户同标的同方向拆成多笔, 该组合在
#      _FILL_ALERT_COLLAPSE_SEC 窗内只推首条 (首条已含价量); 越窗或不同标的照推;
#   ③ **不谎报** —— 未配任何 MT_ALERT_* 渠道时 AlertNotifier 自身空转 (静默跳过
#      未配置渠道), 本模块不额外造「已通知」的假象, 只在日志留一行。
_FILL_ALERT_COLLAPSE_SEC = 60.0
_fill_alert_last: dict[tuple[str, str, str], float] = {}
_fill_alert_lock = threading.Lock()
_fill_alert_executor: ThreadPoolExecutor | None = None


def paper_fill_alerts_enabled() -> bool:
    """成交推送开关 (缺省开). 关掉走 ``PAPER_FILL_ALERTS=0``."""
    return env_bool("PAPER_FILL_ALERTS", True)


def _get_fill_alert_executor() -> ThreadPoolExecutor:
    global _fill_alert_executor
    if _fill_alert_executor is None:
        with _fill_alert_lock:
            if _fill_alert_executor is None:
                _fill_alert_executor = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="paper-fill-alert"
                )
    return _fill_alert_executor


def _should_push_fill_alert(lane: PaperLane, code: str, side: str) -> bool:
    """同 (泳道, 标的, 方向) 折叠窗判定; 返回是否应推本条."""
    key = (lane.name, code, side)
    now = time.monotonic()
    with _fill_alert_lock:
        last = _fill_alert_last.get(key)
        if last is not None and (now - last) < _FILL_ALERT_COLLAPSE_SEC:
            return False
        _fill_alert_last[key] = now
        # 有界: 只留窗内键, 防长跑进程无界增长
        for k in [k for k, t in _fill_alert_last.items() if (now - t) >= _FILL_ALERT_COLLAPSE_SEC]:
            _fill_alert_last.pop(k, None)
    return True


def _alert_fill(lane: PaperLane, code: str, side: str, qty: float, px: float) -> None:
    """成交告警投递 (线程池内执行, 异常不外泄)."""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        label = "买入" if side.upper() == "BUY" else "卖出"
        send_alert(
            title=f"paper 成交 {lane.account_id} {label} {code}",
            message=(
                f"泳道={lane.name} 账户={lane.account_id} 方向={label} 标的={code} "
                f"数量={qty:g} 价格={px:g} 金额={qty * px:,.2f} "
                f"(仿真纸面撮合, 非真实成交)"
            ),
            level="info",
            category="paper_lane",
        )
    except Exception as exc:  # 告警失败不得影响撮合
        logger.warning("成交告警发送失败 (non-fatal): %s", exc)


def wire_paper_fill_alerts(binding: Any, lane: PaperLane | str | None = None) -> None:
    """订阅 ``events.order.*``: 每笔 Sandbox 成交推一条告警 (折叠窗见上).

    只从 paper 泳道进程接线 (``_run``), 不动 ``wire_sandbox_fill_journal`` ——
    后者同时服务主引擎 paper 模式, 在那里加推送会改变主引擎运行姿态。
    """
    if not paper_fill_alerts_enabled():
        logger.info("成交告警已关闭 (PAPER_FILL_ALERTS=0)")
        return
    active = resolve_lane(lane)

    # 首次绑定前已在cache的成交只作恢复/重放，不重新发送即时告警。
    seen = {str(trade_id) for order in binding.cache.orders() for trade_id in order.trade_ids}

    def _on_order_event(event: Any) -> None:
        from nautilus_trader.model import OrderFilled

        if not isinstance(event, OrderFilled):
            return
        from my_trader_pkg.common.tz_utils import CN_TZ

        event_day = _dt.datetime.fromtimestamp(int(event.ts_event) // 1_000_000_000, CN_TZ).date()
        if event_day != binding.trade_date:
            return
        try:
            qty = float(event.last_qty)
            px = float(event.last_px)
            if not (math.isfinite(qty) and math.isfinite(px)) or qty <= 0 or px <= 0:
                return
            code = str(event.instrument_id)
            side = str(event.order_side.name)
            if not _should_push_fill_alert(active, code, side):
                return
            _get_fill_alert_executor().submit(_alert_fill, active, code, side, qty, px)
        except Exception as exc:  # 推送链路异常不阻断撮合
            logger.warning("成交告警判定失败 (non-fatal): %s", exc)

    def _on_order(order: Any) -> None:
        from my_trader_pkg.common.paper_sandbox import is_reconciliation_fill

        for event in order.events():
            trade_id = str(getattr(event, "trade_id", ""))
            if (
                not trade_id
                or trade_id in seen
                or is_reconciliation_fill(event)
                or "RECONCILIATION" in (order.tags or [])
            ):
                continue
            seen.add(trade_id)
            _on_order_event(event)

    binding.add_order_observer(_on_order)
    logger.info(
        "paper 成交告警接线完成 (lane=%s, 折叠窗=%.0fs)", active.name, _FILL_ALERT_COLLAPSE_SEC
    )


def _build_rc7_paper_builder(
    *,
    data_clients: dict[str, Any],
    exec_clients: dict[str, Any],
    instruments: list[str],
    risk_config: Any,
    exec_engine: Any,
    restore_snapshot: Any = None,
) -> Any:
    """构造 rc7 ``LiveNodeBuilder`` 并注册 paper 的行情/模拟执行客户端。

    paper 仍由官方 Sandbox 撮合；这里只把节点入口收敛到 rc7 ``LiveNode``
    切到 rc7 的 ``LiveNodeBuilder``，不改变策略、journal 或风控接线。
    """
    from nautilus_trader.adapters.sandbox import (
        SandboxExecutionClientConfig,
        SandboxExecutionClientFactory,
    )
    from nautilus_trader.config import (
        LiveExecutionEngineConfig,
        LiveNodeConfig,
        LiveRiskEngineConfig,
    )
    from nautilus_trader.live import DataClientConfig, LiveNodeBuilder, RoutingConfig
    from nautilus_trader.model import TraderId

    from my_trader_pkg.engine.engine_assembly import rc7_risk_engine_kwargs
    from my_trader_pkg.engine.live_node_compat import make_synthetic_instrument_factory
    from my_trader_pkg.run_hft_engine import _build_a_share_synthetic_instruments

    if set(data_clients) - {"XTQUANT"}:
        raise RuntimeError("PF/LT paper 只允许 XTQUANT 行情客户端")
    rc7_exec_kwargs: dict[str, Any] = {
        "generate_missing_orders": bool(getattr(exec_engine, "generate_missing_orders", False)),
        "open_check_interval_secs": getattr(exec_engine, "open_check_interval_secs", None),
        "position_check_interval_secs": getattr(exec_engine, "position_check_interval_secs", None),
    }
    filter_reports = getattr(exec_engine, "filter_position_reports", None)
    if filter_reports is not None:
        rc7_exec_kwargs["filter_position_reports"] = filter_reports
    config = LiveNodeConfig(
        trader_id=TraderId("HFT-NODE-PF-001"),
        risk_engine=LiveRiskEngineConfig(**rc7_risk_engine_kwargs(risk_config, instruments)),
        exec_engine=LiveExecutionEngineConfig(**rc7_exec_kwargs),
    )
    # client配置不进入LiveNodeConfig，均在builder上经公共注册接口绑定。
    builder = LiveNodeBuilder.from_config("paper_portfolio", config)
    for name, data_config in data_clients.items():
        from my_trader_pkg.adapters.xtquant.factories import XtQuantLiveDataClientFactory

        builder = builder.add_data_client(
            name,
            XtQuantLiveDataClientFactory,
            data_config,
            RoutingConfig(venues=["SH", "SZ", "BJ"]),
        )
    synthetic = _build_a_share_synthetic_instruments(instruments, paper=True)
    if synthetic:
        builder = builder.add_data_client(
            "A_SHARE_INSTR",
            make_synthetic_instrument_factory([equity for _iid, equity in synthetic]),
            DataClientConfig(),
            RoutingConfig(default=False),
        )
    for name, sandbox_config in exec_clients.items():
        if not isinstance(sandbox_config, SandboxExecutionClientConfig):
            raise TypeError("PF/LT paper 仅接受 rc7 官方 Sandbox 配置")
        builder = builder.add_simulated_exec_client(
            name, SandboxExecutionClientFactory(), sandbox_config
        )
    if restore_snapshot is not None and restore_snapshot.restorable:
        from my_trader_pkg.sim.restore_report_client import register_restore_report_clients

        registered = register_restore_report_clients(builder, restore_snapshot)
        logger.info("SPEC §8.4 启动报告客户端已注册: %s", registered)
    return builder


def _position_qty_fn_for(node: Any) -> Any:
    """NT cache 按标的聚合净持仓数量 (同 iid 多仓位累加, ENG-002 口径)."""
    from nautilus_trader.model import InstrumentId

    def _pos_qty(instrument_id_str: str) -> int:
        # 解析失败 raise 而非返 0 (旧形态 fail-open: 持仓算 0 → cap 闸按空仓放水):
        # PositionCapGate.check 对本函数异常 fail-closed 拒 BUY, 抛错语义严格更安全
        # (2026-09-15 审计顺手清偿, 本文件 fail_open_returns 回到每文件帽内)。
        iid = InstrumentId.from_str(str(instrument_id_str))
        positions = node.cache.positions(instrument_id=iid)
        return sum(int(p.quantity) for p in positions)

    return _pos_qty


def validate_paper_strategy_capabilities(strategies_meta: list[tuple[Any, str, str]]) -> None:
    """只验收既有七策略默认订单模式，未支持配置在节点启动前拒绝。"""
    for strategy, _instrument, name in strategies_meta:
        if name not in DEFAULT_PAPER_STRATEGIES:
            raise RuntimeError(f"PF/LT paper 策略尚未验收: {name}")
        if name == "my_ema_cross":
            config = strategy._config
            if config.entry_type != "market" or config.stop_type != "none":
                raise RuntimeError("PF/LT paper EMA 非默认复杂订单模式尚未验收")


def _install_paper_business_delivery_consumers(business_source: Any, journal_binding: Any) -> None:
    """接入 paper 进程内的 journal、portfolio 与报表事实消费者。"""
    from my_trader_pkg.engine.business_event_delivery import DeliveryIncomplete

    delivery = business_source.delivery

    def _paper_journal_consumer(_event: Any) -> bool:
        result = journal_binding.poll(limit=100)
        if journal_binding.failed or int(result.get("errors", 0)):
            raise DeliveryIncomplete("paper journal 未完成耐久确认")
        return True

    def _paper_report_consumer(event: Any) -> bool:
        delivery.save_state(
            "paper-report-events",
            str(event.event_id),
            {"event_type": type(event).__name__, "client_order_id": str(event.client_order_id)},
        )
        return True

    def _paper_portfolio_consumer(payload: Any) -> bool:
        if not isinstance(payload, dict) or not payload.get("position_id"):
            raise DeliveryIncomplete("paper portfolio 持仓快照缺少身份")
        delivery.save_state("paper-portfolio-snapshots", str(payload["position_id"]), payload)
        return True

    delivery.subscribe("paper-journal", _paper_journal_consumer)
    delivery.subscribe("paper-report", _paper_report_consumer)
    delivery.subscribe_positions("paper-portfolio", _paper_portfolio_consumer)


async def _run(
    universe: list[dict[str, Any]],
    strategy_names: list[str],
    restore_snapshot: Any = None,
) -> None:
    """LiveNode 装配 + 盘中运行 + 心跳 + 定时停机 + 日报落盘.

    ``restore_snapshot``（R2-02 T03）：非空且 ``restorable`` 时走**可恢复装配** ——
    exec engine 放开对账合成 + 关闭盘中持续对账、注册 ``RestorableSandboxExecClientFactory``、
    逐 venue 覆写期初现金；为空时装配与现状**逐字段相等**（逃生口/无仓/降级三分支共用此路径）。
    """
    from my_trader_pkg.risk.hx_risk_engine_config import build_risk_engine_config
    from my_trader_pkg.engine.node_builder import build_data_clients_config
    from my_trader_pkg.common.paper_sandbox import (
        quote_fn_from_cache,
        wire_sandbox_fill_journal,
    )

    from my_trader_pkg.common.tz_utils import now_cn

    today = now_cn().date()
    date_str = today.isoformat()
    instruments = [u["instrument"] for u in universe]
    lane = resolve_lane()
    global _CONTINUITY_STATUS, _CONTINUITY_REASON  # R2-02: 恢复校验翻终态

    initial_cash = lane_initial_cash(lane)
    participation_scope = ensure_paper_participation(universe, lane)
    if restore_snapshot is not None:
        participation_scope["newly_initialized"] = sorted(
            set(participation_scope["newly_initialized"])
            | set(getattr(restore_snapshot, "newly_initialized", ()))
        )
    stop_time_t = _parse_stop_time(env_str("PAPER_STOP_TIME", "15:05").strip() or "15:05")
    if stop_time_t is None:
        # 启动期已 fail-closed 校验 (A-4); 此处防御进程内被改坏的兜底路径
        logger.warning("PAPER_STOP_TIME 运行期解析失败, 按缺省 15:05 停机")
        stop_time_t = _dt.time(15, 5)

    if not _NT_AVAILABLE:
        raise RuntimeError("nautilus_trader 不可用, paper runner 无法启动")

    # ── LiveNode 装配 (与 run_hft_engine --paper-real 同轨) ─────────
    # 装配决策走纯函数（单点口径 + 可脱环境测）: 非恢复态三字段全为现状值；
    # 逐 venue 期初现金覆写（D1 不收敛单池）在 resolve_restore_assembly 内完成
    _assembly = resolve_restore_assembly(restore_snapshot, instruments, initial_cash)
    use_restore = bool(_assembly["use_restore"])
    # SPEC §8.4：rc7 恢复态不走旧 Python RestorableSandbox 工厂，改为官方
    # Sandbox（撮合）+ 每 venue 一个 RESTORE_* 启动报告客户端（_generate_mass_status
    # 返回账本持仓报告，NT 合成恢复订单/持仓/Portfolio）；不保留旧客户端恢复路径。
    instruments = _assembly["instruments"]
    from my_trader_pkg.engine.node_builder import build_sandbox_exec_clients_config

    if not use_restore:
        _assembly["exec_clients"] = build_sandbox_exec_clients_config(
            instruments,
            initial_cash=initial_cash,
            venue_starting_balances={
                venue: float(value)
                for venue, value in participation_scope["initial_cash_by_venue"].items()
            },
            extra_venues=tuple(participation_scope["declared_venues"]),
        )
    data_clients = build_data_clients_config()
    exec_clients = _assembly["exec_clients"]
    if set(exec_clients) != set(participation_scope["declared_venues"]):
        raise RuntimeError("PARTICIPATION_UNKNOWN: 装配参与所与耐久账本声明不一致")
    hx_risk_cfg = build_risk_engine_config(instruments=instruments)
    unsupported = set(strategy_names) - set(DEFAULT_PAPER_STRATEGIES)
    if unsupported:
        raise RuntimeError(f"PF/LT paper 策略尚未验收: {sorted(unsupported)}")
    strategies_meta = build_paper_strategies(universe, strategy_names)
    if not strategies_meta:
        raise RuntimeError("无策略实例装配成功, 拒绝空转启动")
    expected_pairs = {(item["instrument"], name) for item in universe for name in strategy_names}
    actual_pairs = {(instrument, name) for _strategy, instrument, name in strategies_meta}
    if expected_pairs - actual_pairs:
        raise RuntimeError("PF/LT paper 策略装配不完整，拒绝以部分策略冒充默认业务")
    validate_paper_strategy_capabilities(strategies_meta)
    builder = _build_rc7_paper_builder(
        data_clients=data_clients,
        exec_clients=exec_clients,
        instruments=instruments,
        risk_config=hx_risk_cfg,
        exec_engine=_assembly["exec_engine"],
        restore_snapshot=restore_snapshot if use_restore else None,
    )
    node = builder.build()
    from types import SimpleNamespace

    cache = node.cache
    portfolio = node.portfolio
    node_handle = node.handle()
    runtime = SimpleNamespace(cache=cache, portfolio=portfolio)

    # paper 与 HFT 共用正式业务事实源；必须在节点运行前挂入 actor，策略回调
    # 与公开订单历史补交才会汇入同一耐久入口。
    from my_trader_pkg.engine.business_event_source import install_business_event_source

    business_source = install_business_event_source(node)
    business_source.set_cache(cache)

    def funds_projector() -> bool:
        return _push_paper_funds_to_pa(
            runtime,
            account_id=lane.account_id,
            expected_venues=tuple(exec_clients),
            trade_date=today,
        )

    for strat, _iid, _name in strategies_meta:
        business_source.bind_strategy(strat)
        node.add_strategy(strat)
    logger.info(
        "paper %s build OK (%d 策略实例, Sandbox venues=%s)",
        "LiveNode",
        len(strategies_meta),
        list(exec_clients),
    )

    journal_binding = wire_sandbox_fill_journal(cache=cache, trade_date=today)
    wire_paper_fill_alerts(journal_binding, lane)
    # paper 进程没有 Web/IPC 桥，仍必须把持久化事实交给本进程的真实消费方。
    # 缺失任何一个都会由 BusinessEventDelivery.assert_drained() fail-closed。
    _install_paper_business_delivery_consumers(business_source, journal_binding)
    from my_trader_pkg.position.portfolio_access import PortfolioAccess
    from my_trader_pkg.common.paper_native_guard import build_paper_guard_binding
    from my_trader_pkg.paper_confirm_gate import gate_enabled, reloading_gate
    from my_trader_pkg.intel.config import IntelConfig

    PortfolioAccess.get_instance().set_portfolio_ref(lambda: portfolio)
    PortfolioAccess.get_instance().set_cache_ref(lambda: cache)
    caps = compute_caps(universe, initial_cash)
    total_cap_pct = env_float("PAPER_TOTAL_EXPOSURE_CAP_PCT", 1.0)
    total_cap = (
        initial_cash * total_cap_pct if math.isfinite(total_cap_pct) and total_cap_pct > 0 else 0.0
    )
    cap_gate = PositionCapGate(
        caps=caps,
        position_qty_fn=_position_qty_fn_for(runtime),
        quote_fn=quote_fn_from_cache(cache),
        total_cap=total_cap,
    )
    confirm_gate = (
        reloading_gate(IntelConfig.from_env().data_dir / "signals", today)
        if gate_enabled()
        else None
    )
    guard_binding = build_paper_guard_binding(
        strategies=[strategy for strategy, _iid, _name in strategies_meta],
        cache=cache,
        portfolio=portfolio,
        caps=cap_gate,
        confirm_gate=confirm_gate,
        risk_config=hx_risk_cfg,
        journal_binding=journal_binding,
        account_id=lane.account_id,
        funds_projector=funds_projector,
        delivery_health=lambda: business_source.delivery_healthy,
    )
    node.add_exec_algorithm(guard_binding.denier)
    _relax_fat_finger_strict_for_paper()

    stop_event = asyncio.Event()

    def _on_signal(*_args: Any) -> None:
        logger.info("收到停机信号, 准备关停 paper runner")
        stop_event.set()

    def _graceful_sigbreak() -> None:
        # A-2①: SIGBREAK 也走 stop_event (与 SIGINT 同款) —— 直接 raise
        # KeyboardInterrupt 会打在 EOD finally 链的任意 await 上; set() 幂等,
        # 关停期内的重复信号只是空操作, EOD 落盘不被二次中断丢弃。
        logger.info("收到 SIGBREAK, 走优雅关停 (EOD 日报不受二次中断)")
        stop_event.set()

    global _SHUTDOWN_HOOK
    _SHUTDOWN_HOOK = _graceful_sigbreak

    if sys.platform != "win32":
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, _on_signal)
    else:
        with contextlib.suppress(Exception):
            signal.signal(signal.SIGINT, _on_signal)

    # ── 周期任务: 心跳 / 停机时钟 ────────────────────────────────────────
    async def _funds_priming_loop() -> None:
        """启动期高频补灌资金 (首根 bar 下单早于 30s 心跳, 竞态实测);
        就绪后退出, 后续新鲜度由心跳循环兼管."""
        while not stop_event.is_set():
            if funds_projector():
                logger.info("paper 资金已灌入 PortfolioAccess (合规限额/FFG nav 就绪)")
                return
            await asyncio.sleep(2)

    async def _heartbeat_loop() -> None:
        while not stop_event.is_set():
            try:
                # paper 资金回灌 PA (账户状态在 client 连接后才有, 首轮可能
                # 未就绪, 每 30s 补灌保持现金/成交后市值新鲜)
                funds_projector()
                payload = collect_report_payload(
                    runtime,
                    date_str=date_str,
                    universe=universe,
                    strategies_meta=strategies_meta,
                    expected_venues=tuple(exec_clients),
                    participation_scope=participation_scope,
                    initial_cash=initial_cash,
                    lane=lane,
                )
                write_heartbeat(
                    date_str,
                    pnl=payload.get("pnl"),
                    positions_n=int(payload.get("positions_n") or 0),
                    continuity_status=payload.get("continuity_status"),
                    continuity_reason=payload.get("continuity_reason"),
                    lane=lane,
                )
            except Exception as e:
                logger.warning("心跳采集失败 (non-fatal): %s", e)
            # cancel 自然透传终止循环 (关停路径 wait_for 接管)
            await asyncio.sleep(30)

    async def _stop_clock_loop() -> None:
        while not stop_event.is_set():
            from my_trader_pkg.common.tz_utils import now_cn

            if now_cn().time() >= stop_time_t:
                logger.info("到达停机时刻 %s, 自动关停", stop_time_t.strftime("%H:%M"))
                stop_event.set()
                return
            await asyncio.sleep(15)

    journal_loop_failed = False

    async def _journal_loop() -> None:
        nonlocal journal_loop_failed
        while True:
            try:
                guard_binding.poll(limit=100)
            except Exception as exc:
                journal_loop_failed = True
                logger.critical("paper 唯一成交观察失败，准备停机并保留会话: %s", exc)
                stop_event.set()
                return
            if guard_binding.failed:
                logger.critical("paper journal 失败，停止新单并准备停机")
                stop_event.set()
            await asyncio.sleep(0.05)

    journal_task = asyncio.create_task(_journal_loop(), name="paper_journal")
    heartbeat_task = asyncio.create_task(_heartbeat_loop(), name="paper_heartbeat")
    funds_priming_task = asyncio.create_task(_funds_priming_loop(), name="paper_funds_priming")
    stop_clock_task = asyncio.create_task(_stop_clock_loop(), name="paper_stop_clock")

    # SPEC §8.4：rc7 run_async 后 node.cache/portfolio 不可再读，必须在启动前捕获。
    _restore_verify_cache: Any = cache
    _restore_verify_portfolio: Any = portfolio
    node_task = asyncio.create_task(node.run_async())

    def _node_task_done(task: asyncio.Task) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("node.run_async 抛异常并退出: %r", exc, exc_info=exc)
        else:
            logger.warning("node.run_async 已结束 (无异常)")
        stop_event.set()

    node_task.add_done_callback(_node_task_done)

    shutdown_failure: BaseException | None = None
    try:
        if use_restore:
            # 启动对账在 client.connect() 内跑, 此处等 cache 持仓补齐再定终态
            _restore_ok, _restore_why = await _await_restore_reconciliation(
                runtime, restore_snapshot
            )
            if _restore_ok:
                # SPEC §8.4 L592-593：逐账户/证券/owner 核验数量、方向、量化成本、现金，
                # 结果写回 manifest；全部通过才放行（不等 → fail-closed 拒绝启动）。
                from my_trader_pkg.paper_restore import write_restore_verification

                _verification = _collect_restore_verification(
                    _restore_verify_cache,
                    _restore_verify_portfolio,
                    restore_snapshot,
                    account_ids_by_venue={
                        str(v): str(c.account_id) for v, c in exec_clients.items()
                    },
                    ts_init=int(now_cn().timestamp() * 1_000_000_000),
                )
                try:
                    write_restore_verification(
                        restore_snapshot, _verification, lane_report_dir(lane)
                    )
                except Exception as e:  # 核验结果落盘失败也不能当通过
                    _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
                    _CONTINUITY_REASON = f"restore_verify_manifest_failed:{type(e).__name__}"
                    logger.critical("恢复核验 manifest 落盘失败，拒绝放行: %s", e)
                    raise RuntimeError("restore verification manifest write failed") from e
                if not _verification.ok:
                    _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
                    _CONTINUITY_REASON = f"restore_verify_failed:{_verification.reason}"
                    logger.critical(
                        "恢复后核验未通过 (%s)，fail-closed 拒绝启动: %s",
                        _verification.reason,
                        [c.to_dict() for c in _verification.checks],
                    )
                    raise RuntimeError(f"restore verification failed: {_verification.reason}")
                logger.info(
                    "恢复后核验通过: %d 只持仓逐账户/证券/owner 校验 + 现金校验全过 (manifest 已回写)",
                    len(_verification.checks),
                )
            if _restore_ok:
                _CONTINUITY_STATUS = CONTINUITY_RESTORED
                _CONTINUITY_REASON = "ledger_reconciliation_restored"
                if participation_scope["newly_initialized"]:
                    _CONTINUITY_REASON += ";newly_initialized=" + ",".join(
                        participation_scope["newly_initialized"]
                    )
                _stamp_gap_resolution(date_str, lane, "restored")
                logger.info(
                    "跨日恢复完成: %d 只持仓由启动对账落回 cache, 连续性=%s",
                    len(restore_snapshot.positions),
                    CONTINUITY_RESTORED,
                )
            else:
                _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
                _CONTINUITY_REASON = _restore_why
                _stamp_gap_resolution(date_str, lane, "unrestored")

        write_heartbeat(
            date_str,
            pnl=0.0,
            positions_n=0,
            note="started",
            continuity_status=_CONTINUITY_STATUS,
            continuity_reason=_CONTINUITY_REASON,
            lane=lane,
        )
        await stop_event.wait()
    except asyncio.CancelledError:
        logger.debug("paper runner 主任务取消 (CancelledError), 正常关停")
    finally:
        logger.info("paper runner 关停中…")
        for _t in (funds_priming_task, heartbeat_task, stop_clock_task):
            _t.cancel()
            with contextlib.suppress(asyncio.CancelledError, TimeoutError, Exception):
                await asyncio.wait_for(_t, timeout=2.0)
        # EOD 采集先于停机 (2026-09-07 实证: 停机后 cache 读出全空, 日报全零
        # 与 journal 45 笔成交脱节; 存活期 cache 最可信, 停机前先采一份)
        pre_stop_payload: dict[str, Any] | None = None
        with contextlib.suppress(Exception):
            pre_stop_payload = collect_report_payload(
                runtime,
                date_str=date_str,
                universe=universe,
                strategies_meta=strategies_meta,
                expected_venues=tuple(exec_clients),
                participation_scope=participation_scope,
                initial_cash=initial_cash,
                note="eod",
                lane=lane,
            )
        # 捕获引用在正常STOPPED后仍可读取；禁止dispose/清cache先于最终补尾。
        try:
            guard_binding.flush()
        except Exception as exc:
            logger.error("paper 停机前记账补尾失败，仍须关停节点: %s", exc)
        journal_node_stopped = False
        try:
            node_handle.stop()
            await asyncio.wait_for(asyncio.shield(node_task), timeout=30.0)
            journal_node_stopped = True
        except (TimeoutError, asyncio.CancelledError) as exc:
            logger.error("paper 原生节点未正常排空: %s", exc)
            node_task.cancel()
        finally:
            journal_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await journal_task
        drained = {"clean": False}
        try:
            drained = guard_binding.flush()
        except Exception as exc:
            logger.error("paper 最终记账补尾失败，保留未清会话: %s", exc)
        if journal_node_stopped and not journal_loop_failed and drained["clean"]:
            from my_trader_pkg.common.paper_sandbox import end_paper_journal_session

            end_paper_journal_session(
                node_handle=node_handle,
                node_task=node_task,
                journal_binding=journal_binding,
                execution_drained=True,
            )
        try:
            business_source.drain()
        except Exception as exc:
            shutdown_failure = exc
            logger.error("paper 业务事实最终补交失败，保留未清证据: %s", exc)
        try:
            business_source.close()
        except Exception as exc:
            if shutdown_failure is None:
                shutdown_failure = exc
            logger.exception("paper 业务事实源关闭前未证明排空，保留失败证据")
        # 终态日报: 停机前 cache > 停机后 cache > journal 兜底, 再叠 journal 对账
        final_payload = collect_report_payload(
            runtime,
            date_str=date_str,
            universe=universe,
            strategies_meta=strategies_meta,
            expected_venues=tuple(exec_clients),
            participation_scope=participation_scope,
            initial_cash=initial_cash,
            note="eod",
            lane=lane,
        )
        journal_fallback: dict[str, Any] | None = None
        with contextlib.suppress(Exception):
            journal_fallback = _journal_fallback_payload(
                date_str,
                universe,
                strategies_meta,
                initial_cash,
                lane=lane,
                participation_scope=participation_scope,
            )
        chosen_payload = _choose_eod_payload(
            pre_stop_payload,
            final_payload,
            journal_fallback,
            post_stop_complete=journal_node_stopped
            and not journal_loop_failed
            and bool(drained["clean"])
            and final_payload.get("status") == "ok",
        )
        if chosen_payload is journal_fallback:
            logger.error(
                "EOD cache 采集为空, 已按 journal 兜底 (fills_n=%s); 当日引擎状态异常, 见 %s",
                (journal_fallback or {}).get("fills_n"),
                lane_runtime_log_name(lane),
            )
        elif chosen_payload in (pre_stop_payload, final_payload):
            _overlay_journal_crosscheck(chosen_payload, date_str)
        # 跨日延续留痕 (B3a): EOD 一次, 不进 30s 心跳路径
        _stamp_carryover(chosen_payload, date_str, universe, lane=lane)
        persist_report(chosen_payload, lane=lane)
        write_heartbeat(
            date_str,
            pnl=chosen_payload.get("pnl"),
            positions_n=int(chosen_payload.get("positions_n") or 0),
            note="stopped",
            status="stopped",
            continuity_status=chosen_payload.get("continuity_status"),
            continuity_reason=chosen_payload.get("continuity_reason"),
            lane=lane,
        )
        # EOD 落盘完成后才卸钩子 (A-2①): 关停期内重复 SIGBREAK 均走幂等 set();
        # 此后再来的信号回退 KeyboardInterrupt 原语义 (进程将退出, 无 EOD 可丢)。
        _SHUTDOWN_HOOK = None
        if shutdown_failure is not None:
            raise RuntimeError("paper 停机业务事实交付未完成") from shutdown_failure


#: 日报「当日已真实结算」状态词表 (2026-09-29): 只有这些 status 才算结算证据。
#: 空跑态 (``no_universe`` / ``not_assembled``) 与坏文件都不算 —— 判据必须从
#: 「文件存在」升级为「存在 ∧ 已结算」, 否则日报被空池自锁 (28/9 实机: 13:26
#: 空池写 no_universe 日报 → 15:20/15:21 两条恢复任务空转 → 当日 49 只持仓的
#: 成交日报永久缺失, journal/gap 有痕而日报无)。
#: **单一权威家 = ``paper_runner_guard.SETTLED_REPORT_STATUSES``** (写侧不降级守卫
#: 与读侧恢复判据同源); 此处只做别名转发, 禁再写字面量 (同语义双实现必漂移)。
_SETTLED_REPORT_STATUSES = SETTLED_REPORT_STATUSES


def _report_settled(report_path: Path) -> bool:
    """当日日报是否表示「已真实结算」(存在 ∧ status 属结算词表).

    读不了/坏 JSON/非对象/缺 status 一律 False (按未结算处理 → 允许恢复路径接管;
    恢复路径自身仍有「journal 当日有成交」前置, 不会凭空伪造)。写侧守卫
    ``write_report_guarded`` 只在盘上已有 ``status="ok"`` 时拒降级覆写, 故本函数
    为 False 时覆写空跑态日报不会被守卫拦下 (旧版另存 ``.replaced-*.bak`` 留痕)。
    """
    # 单出口化（L3 棘轮 fail_open_returns 清偿）：读不了/坏 JSON 仍按「未结算」
    # 处置（既有口径与 docstring 一字不变），失败面留 debug 可见。
    payload: Any = None
    try:
        payload = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.debug("日报不可读或损坏，按未结算处理: %s", report_path, exc_info=True)
    if not isinstance(payload, dict):
        return False
    return str(payload.get("status") or "") in _SETTLED_REPORT_STATUSES


def _heartbeat_running_fresh(lane: PaperLane, *, max_age_sec: float = 600.0) -> bool:
    """泳道心跳是否 ``running`` 且新鲜 (30s 节奏, 10 分钟未更新视为死实例).

    A-2③ 判活口径: 带外恢复不得与活实例并发写日报/心跳。读失败/字段缺失一律
    False (按死实例处理 → 恢复可进行), 与单飞闸「保守按存活」互补: 锁说了算时
    跳过, 锁被禁用/自愈接管时心跳兜底。
    """
    try:
        hb = json.loads(lane_heartbeat_path(lane).read_text(encoding="utf-8"))
        ts = _dt.datetime.fromisoformat(str(hb.get("ts") or ""))
    except (OSError, ValueError, AttributeError, TypeError):
        # 读不了/坏了/非对象/无 ts → 一律按死实例处理 (锁是第一判活, 此处第二道)
        return False
    if str(hb.get("status") or "") != "running":
        return False
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=_dt.UTC)
    return (_dt.datetime.now(tz=_dt.UTC) - ts).total_seconds() < max_age_sec


def recover_eod(lane: PaperLane | str | None = None) -> int:
    """带外 EOD 恢复 (A-2③, 2026-09-15 审计): runner 静默死亡后当日日报/终态心跳兜底.

    背景: 09-10 / 09-15 生产 runner 被硬杀 (taskkill/树杀类, 进程内无解),
    15:05 自停路径整体没跑 → 「journal 有成交、日报全缺」。单飞闸与不降级守卫
    只护写入口, 护不住「该写的人死了」。

    只在四条件同时成立时回填: ① 当日日报缺失**或未真实结算** (空跑态
    ``no_universe`` 不算结算证据, 2026-09-29); ② 单飞锁无活持有者; ③ 心跳非
    「running 且新鲜」; ④ journal 当日有成交。其余情形一律不动 —— 无成交的缺
    日报是 runner 死亡的诚实证据, 不得伪造 (pool_write_retract_guard 纪律)。
    回填载荷走既有 journal 兜底口径 (source=journal_fallback) 经
    ``write_report_guarded`` 不降级守卫; 心跳补 ``stopped/eod_recovered`` 终态
    (防消费侧把死实例永远看成 running)。连续性口径显式落
    ``CONTINUITY_UNAVAILABLE/recover_eod_not_evaluated`` (本进程不做冷启动缺口
    检测, 2026-09-29) —— 不得沿用兜底的默认 ``CONTINUITY_READY`` (未评估冒充通过)。
    每进程只处理一条泳道
    (persistence 池按 MT_STATE_DB 绑定, 不做进程内切库)。
    """
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.engine.engine_config import load_env_file
    from my_trader_pkg.env_utils import env_str_raw

    load_env_file()
    active = resolve_lane(lane)
    date_str = now_cn().date().isoformat()

    report_path = lane_report_dir(active) / f"paper_{date_str.replace('-', '')}.json"
    if _report_settled(report_path):
        logger.info("EOD 恢复(%s): 当日日报已结算, 无需恢复", active.name)
        return 0

    lock = acquire_lane_lock(active.name)
    if not lock.acquired and lock.reason != "disabled":
        logger.info("EOD 恢复(%s): 单飞闸 %s (可能仍有实例), 跳过", active.name, lock.reason)
        return 0
    try:
        # LV-B2-02 (2026-09-16 并发与判活专项): 条件①「当日日报缺失」必须在
        # **拿锁之后**重查 —— 锁外检查与回填之间, 活 runner 恰完成 EOD 落盘
        # (尤其 PAPER_RUNNER_LOCK=0 逃生口分支, 锁形同虚设) 时, recover 会以
        # journal 兜底口径覆写 runner 停机前 cache 采集的精确日报 (同为
        # status=ok 不触发降级守卫)。锁后复核把检查-行动窗口压进锁临界区。
        # 2026-09-29: 判据同步升级为「已真实结算」—— 空跑态日报 (no_universe)
        # 允许被接管回填, 否则当日成交日报永久缺失 (见 ``_report_settled``)。
        if _report_settled(report_path):
            logger.info("EOD 恢复(%s): 当日日报已结算 (锁后复核), 无需恢复", active.name)
            return 0
        if _heartbeat_running_fresh(active):
            logger.info("EOD 恢复(%s): 心跳 running 且新鲜 (实例可能仍活), 跳过", active.name)
            return 0
        # journal 库按泳道绑定；显式 MT_STATE_DB 优先。
        if not env_str_raw("MT_STATE_DB", "").strip():
            isolate_lane_state_db(active, "")
            if not env_str_raw("MT_STATE_DB", "").strip():
                db_rel = active.state_db_rel or "paper_state/hx_state_paper.db"
                os.environ.update({"MT_STATE_DB": str(_ROOT / "data" / db_rel)})
        if not _journal_day_trades(date_str):
            logger.info("EOD 恢复(%s): journal 当日无成交, 缺日报即死亡证据, 不伪造", active.name)
            return 0
        payload = _journal_fallback_payload(
            date_str, [], [], lane_initial_cash(active), lane=active
        )
        if payload is None:
            return 0
        payload["note"] = (
            payload.get("note") or ""
        ) + "; eod_recovered (runner 静默死亡未落盘, 带外按 journal 回填)"
        # 连续性口径 (2026-09-29): 本函数**从不跑** ``_detect_cold_start_gap``
        # (冷启动缺口检测是 runner 启动期的事) —— 恢复进程对「未恢复持仓」一无所知,
        # 沿用 ``write_heartbeat`` 兜底 (:949) 的模块级默认
        # ``CONTINUITY_READY/no_unrestored_positions`` = 「未评估」冒充「检测通过」,
        # 而这恰在「runner 静默死亡 + 当日持仓未恢复」日触发 (9/28 形态)。
        # 日报与终态心跳同源落同一口径。
        continuity_status, continuity_reason = (
            "CONTINUITY_UNAVAILABLE",
            "recover_eod_not_evaluated",
        )
        payload["continuity_status"] = continuity_status
        payload["continuity_reason"] = continuity_reason
        out = persist_report(payload, lane=active)
        if out is None:
            logger.error("EOD 恢复(%s): 日报落盘被守卫拒绝/失败", active.name)
            return 1
        write_heartbeat(
            date_str,
            pnl=payload.get("pnl"),
            positions_n=int(payload.get("positions_n") or 0),
            note="eod_recovered",
            status="stopped",
            continuity_status=continuity_status,
            continuity_reason=continuity_reason,
            lane=active,
        )
        logger.warning(
            "EOD 恢复(%s): runner 静默死亡, 已按 journal 回填日报 %s (fills_n=%s)",
            active.name,
            out.name,
            payload.get("fills_n"),
        )
        return 0
    finally:
        if lock.acquired:
            release_lane_lock(active.name)


def _parse_cli_args(argv: list[str] | None) -> tuple[str | None, bool]:
    """CLI 解析 (``--pool-source`` / ``--recover-eod``); ``argv is None`` = 非 CLI 不解析.

    **不读 ``sys.argv``**: 程序化调用 (测试/宿主进程) 的场景下环境 argv 不是本
    runner 的参数 (pytest 参数会被 argparse 判为 unrecognized 直接 SystemExit),
    脚本入口在 ``__main__`` 里显式传 ``sys.argv[1:]``。CLI 是**显式**选择
    (手动冒烟/补跑指定泳道), 优先级高于 env; 仅作用于本进程 (进程内覆写,
    不写 os.environ)。
    """
    import argparse

    if argv is None:
        return None, False
    parser = argparse.ArgumentParser(
        prog="run_paper_portfolio",
        description="paper 仿真组合 runner (默认池源 high_pool; --pool-source lt_core 走长线泳道)",
    )
    parser.add_argument(
        "--pool-source",
        default=None,
        choices=sorted(LANE_BY_SOURCE),
        help=f"池源泳道 (默认 {DEFAULT_POOL_SOURCE}=既有高级池泳道)",
    )
    parser.add_argument(
        "--recover-eod",
        dest="recover_eod",
        action="store_true",
        help="带外 EOD 恢复: runner 静默死亡后按 journal 回填当日日报/终态心跳 (幂等)",
    )
    args = parser.parse_args(argv)
    return cast("str | None", args.pool_source), bool(args.recover_eod)


def _parse_cli_pool_source(argv: list[str] | None) -> str | None:
    """兼容入口 (旧测试/宿主只取池源分量)."""
    return _parse_cli_args(argv)[0]


def main(argv: list[str] | None = None) -> None:
    """CLI 入口: 解析池源/恢复模式后分派; CLI 覆写随进程结束清理.

    ``argv`` 缺省 = 非 CLI 调用 (不解析环境 argv, 见 ``_parse_cli_args``)。
    """
    global _RECOVERY_RUN
    cli_source, recover = _parse_cli_args(argv)
    _RECOVERY_RUN = recover
    if cli_source:
        _LANE_ENV_OVERRIDES["PAPER_POOL_SOURCE"] = cli_source
    try:
        if recover:
            sys.exit(recover_eod())
        _main()
    finally:
        # CLI 覆写只服务本次运行 (测试/同进程复用不得被上一次 CLI 选择污染)
        _LANE_ENV_OVERRIDES.pop("PAPER_POOL_SOURCE", None)
        _RECOVERY_RUN = False


def _main() -> None:
    from my_trader_pkg.common.tz_utils import now_cn
    from my_trader_pkg.engine.engine_config import load_env_file
    from my_trader_pkg.env_utils import env_str_raw

    load_env_file()
    from my_trader_pkg.run_hft_engine import isolate_paper_state_db

    # 显式 MT_STATE_DB 判定必须在任何隔离写入之前 (同 isolate_paper_state_db 语义:
    # 显式 env 优先, 否则默认隔离路径会把它伪装成「显式」)
    explicit_state_db = env_str_raw("MT_STATE_DB", "").strip()
    isolate_paper_state_db(paper=True, paper_real=False)

    today = now_cn().date()
    date_str = today.isoformat()

    # 泳道解析 (CLI > env > 默认 high_pool): 非法池源 fail-closed 拒启并留痕
    try:
        lane = resolve_lane()
    except ValueError as exc:
        logger.critical("paper 泳道配置非法: %s", exc)
        # 泳道不可解析 → 心跳只能落默认 (pf) 路径 (显式传泳道: 再走 env 解析会二次抛错)
        _attach_runtime_warning_log(PAPER_LANES["pf"])
        register_win32_shutdown_signals()
        # 心跳写前先过 pf 泳道单飞闸: 非法池源 (一个 typo 就够) 的第二实例不得把在跑
        # 实例的 running 心跳覆写成 refused —— 同「拒启不写心跳」口径 (2026-09-14)
        _pf_lock = acquire_lane_lock(PAPER_LANES["pf"].name)
        try:
            if _pf_lock.acquired or _pf_lock.reason == "disabled":
                write_heartbeat(
                    date_str,
                    pnl=None,
                    positions_n=0,
                    note="bad_pool_source",
                    status="refused",
                    continuity_status="CONTINUITY_UNAVAILABLE",
                    continuity_reason="bad_pool_source_not_evaluated",
                    lane=PAPER_LANES["pf"],
                )
            else:
                logger.critical(
                    "单飞闸: pf 泳道已有实例 (%s), 跳过 refused 心跳写入", _pf_lock.reason
                )
        finally:
            if _pf_lock.acquired:
                release_lane_lock(PAPER_LANES["pf"].name)
        sys.exit(2)

    isolate_lane_state_db(lane, explicit_state_db)
    from my_trader_pkg.common.paper_sandbox import assert_paper_journal_healthy

    try:
        assert_paper_journal_healthy()
    except RuntimeError as exc:
        logger.critical("paper journal 降级未完成人工对账，拒绝启动: %s", exc)
        sys.exit(2)
    _attach_runtime_warning_log(lane)
    register_win32_shutdown_signals()
    logger.info(
        "paper 泳道: %s | pool_source=%s account=%s lifecycle=%s",
        lane.name,
        lane.pool_source,
        lane.account_id,
        lane.lifecycle,
    )

    # 单飞闸 (2026-09-14, 见 paper_runner_guard): 同泳道同时刻只允许一个 runner。
    # 09-09 手工第二实例读到被重生成的空池, 把当日已成交日的日报覆写成 no_universe;
    # 09-10 两实例同库同日报。死持有者残留 (静默杀死/机器重启) 由守卫自愈接管。
    # 拒启分支**不写心跳**: 心跳是泳道共享文件, 写 refused 会把在跑实例的 running
    # 覆盖掉, 显示层与 watchdog 会把在跑户看成停摆。
    _lock = acquire_lane_lock(lane.name)
    if not _lock.acquired and _lock.reason != "disabled":
        if _lock.reason == "already_running":
            logger.critical(
                "单飞闸: 拒绝启动 (已有 runner 在跑: pid=%s 起于 %s) —— 第二实例会与在跑"
                "实例互覆日报/重复下单; 确认无人占用可设 %s=0 绕过",
                _lock.holder_pid,
                _lock.holder_started or "?",
                LOCK_ENV,
            )
        else:
            # 单飞闸自身异常 (锁目录/文件不可用/残留清不掉) ≠ 有实例在跑 —— 排障
            # 方向完全不同, 文案必须分开 (否则运维会去抓不存在的第二实例)
            logger.critical(
                "单飞闸: 拒绝启动 (单飞闸不可用: %s, 锁文件 %s) —— 这不是「已有实例」, "
                "请查锁目录权限/残留; 确认可安全跳过可设 %s=0",
                _lock.reason,
                lane_lock_path(lane.name),
                LOCK_ENV,
            )
        sys.exit(2)
    try:
        _main_locked(lane, today, date_str)
    finally:
        if _lock.acquired:
            release_lane_lock(lane.name)


def _main_locked(lane: PaperLane, today: _dt.date, date_str: str) -> None:
    """单飞闸之后的运行主体 (锁由调用方 ``_main`` 全程持有, 返回/异常均释放).

    拆出来是为了让单飞闸的临界区 = 整个运行期, 且释放走 ``finally`` 而不是
    ``atexit`` —— 同进程复用 (测试连跑两次 ``_main``) 不会被上一轮的锁挡住。
    """
    from my_trader_pkg.engine.engine_config import live_trading_allowed

    # 资金安全互斥闸 (与 run_hft_engine P0-1 同款): 实盘门控开着拒启
    if (
        live_trading_allowed()
        or env_truthy_strict_one("XTQUANT_ALLOW_LIVE_TRADING")
        or env_truthy_strict_one("CTP_ALLOW_LIVE_TRADING")
    ):
        logger.critical(
            "互斥闸: paper runner 与实盘门控同开, 拒绝启动。"
            "请移除 MT_LIVE_TRADING_ALLOW / XTQUANT_ALLOW_LIVE_TRADING / CTP_ALLOW_LIVE_TRADING。"
        )
        write_heartbeat(
            date_str,
            pnl=None,
            positions_n=0,
            note="live_gate_conflict",
            status="refused",
            continuity_status="CONTINUITY_UNAVAILABLE",
            continuity_reason="live_gate_conflict_not_evaluated",
            lane=lane,
        )
        sys.exit(2)

    # 交易日闸: 非交易日诚实留痕不跑 (PAPER_FORCE_RUN=1 供手动冒烟绕过)
    if _should_skip_non_trading_day():
        logger.info("非交易日, paper runner 不启动 (诚实留痕)")
        write_heartbeat(
            date_str,
            pnl=None,
            positions_n=0,
            note="non_trading_day",
            status="skipped",
            continuity_status="CONTINUITY_UNAVAILABLE",
            continuity_reason="non_trading_day_not_evaluated",
            lane=lane,
        )
        return

    # 停机时刻启动期校验 (A-4, 2026-09-15 审计): 非法值会让 _stop_clock_loop 的
    # 比较恒假 → 永不停机整夜跑、EOD 日报全缺。fail-closed 拒启优于静默空转。
    if _parse_stop_time(env_str("PAPER_STOP_TIME", "15:05").strip() or "15:05") is None:
        bad = env_str("PAPER_STOP_TIME", "15:05")
        logger.critical("PAPER_STOP_TIME 非法 (%r, 须 HH:MM), fail-closed 拒启", bad)
        write_heartbeat(
            date_str,
            pnl=None,
            positions_n=0,
            note="bad_stop_time",
            status="refused",
            continuity_status="CONTINUITY_UNAVAILABLE",
            continuity_reason="bad_stop_time_not_evaluated",
            lane=lane,
        )
        sys.exit(2)

    # 整手深池撮合对齐 (A-1, 2026-09-15 审计): 兄弟 paper-real runner
    # (run_hft_engine --paper-real / momentum_confirm 五户) 均设 MT_ENGINE_PAPER_REAL_QUOTES=1
    # 走 paper_sim_book_qty 整手深池; 本 runner 此前漏设 → Sandbox L1_MBP 按真实
    # 一档量部分成交, 生产实证 09-07/09-09 过半碎股 fill (1/2/75 股, ¥5 最低佣金
    # 对小额名义占比失控)。setdefault 尊重显式 0 (薄簿观察); 逃生口
    # MT_PAPER_SIM_FILL_FULL=0 语义不变。
    os.environ.setdefault("MT_ENGINE_PAPER_REAL_QUOTES", "1")

    strategy_names = parse_strategy_names()
    # 泳道不入参: resolve_* 内部按 CLI 覆写 > env > 默认解析 (既有 1 参打桩兼容)
    universe = resolve_universe(today)
    if not universe:
        # 池缺席 → 空仓观望, 诚实留痕 (计划里明确的降级语义; 原因分泳道可辨)
        absence = _empty_universe_read_info(universe)
        reason = str(absence.get("note") or "")
        empty_note = f"当日 {lane.pool_source} 无可用条目, 空仓观望" + (
            f" ({reason})" if reason else ""
        )
        logger.info("选股池为空: %s", empty_note)
        # 连续性**未评估**显式落盘 (2026-09-29): 本分支在冷启动缺口检测之前
        # return, 不得落默认 CONTINUITY_READY (「未检测」冒充「检测通过」)。
        write_heartbeat(
            date_str,
            pnl=0.0,
            positions_n=0,
            note="no_universe",
            status="skipped",
            continuity_status=_NO_UNIVERSE_CONTINUITY_STATUS,
            continuity_reason=_NO_UNIVERSE_CONTINUITY_REASON,
            lane=lane,
            pool_read=_pool_read_fields(absence),
        )
        persist_report(
            {
                "date": date_str,
                "mode": "paper",
                "status": "no_universe",
                "note": empty_note,
                "universe": [],
                "strategies": [],
                "continuity_status": _NO_UNIVERSE_CONTINUITY_STATUS,
                "continuity_reason": _NO_UNIVERSE_CONTINUITY_REASON,
                **_pool_read_fields(absence),
                **_lane_fields(
                    lane,
                    [],
                    snapshot_asof=absence.get("asof"),
                    snapshot_until=absence.get("valid_until"),
                ),
            },
            lane=lane,
        )
        return

    if not env_bool("XTQUANT_DATA_ENABLED"):
        logger.critical("paper runner 需要真行情: 请设置 XTQUANT_DATA_ENABLED=1 (QMT 在线)")
        write_heartbeat(
            date_str,
            pnl=None,
            positions_n=0,
            note="no_xtquant_data",
            status="refused",
            continuity_status="CONTINUITY_UNAVAILABLE",
            continuity_reason="no_xtquant_data_not_evaluated",
            lane=lane,
        )
        sys.exit(2)

    # NT 健康校验 + xtquant 包自愈 (与 run_hft_engine 同款启动期防线)
    from my_trader_pkg.env_utils import ensure_nautilus_trader_health, ensure_xtquant_package

    _nt_ok, _nt_msg = ensure_nautilus_trader_health()
    if not _nt_ok:
        logger.critical("FATAL: %s", _nt_msg)
        sys.exit(2)
    logger.info("nautilus_trader 自检: %s", _nt_msg)
    if sys.platform == "win32":
        _xt_ok, _xt_msg = ensure_xtquant_package()
        if not _xt_ok:
            logger.critical("FATAL: xtquant 包不可用: %s", _xt_msg)
            sys.exit(2)
        logger.info("xtquant 包自检: %s", _xt_msg)

    logger.info(
        "paper runner 启动 | lane=%s account=%s date=%s universe=%d 标的 strategies=%s",
        lane.name,
        lane.account_id,
        date_str,
        len(universe),
        strategy_names,
    )
    # 冷启动持仓缺口留痕: 引擎即将以空 Sandbox 起跑, journal 未平仓位即缺口。
    # 连续性状态随报告/心跳传播；不伪造 OrderFilled，也不把跨日收益标成可用。
    global _CONTINUITY_STATUS, _CONTINUITY_REASON, _RESTORE_SNAPSHOT
    participation_scope = ensure_paper_participation(universe, lane)
    restore_snapshot = None
    if not paper_restore_enabled():
        logger.warning("PAPER_RESTORE=0: 跨日恢复关闭 (逃生口), 按现状空启动")
        _apply_gap_detection_status(date_str)
    else:
        from my_trader_pkg.paper_restore import (
            STATUS_READY,
            STATUS_UNAVAILABLE,
            build_restore_snapshot,
            write_restore_manifest,
        )

        try:
            restore_snapshot = build_restore_snapshot(
                date_str, lane=lane, universe=universe, participation_scope=participation_scope
            )
        except Exception as e:  # 恢复是增益功能, 绝不拖死启动（BLE001 已全局 ignore）
            logger.error("跨日恢复快照构建异常 (%s: %s): 本轮按现状空启动", type(e).__name__, e)
            restore_snapshot = None
            _apply_gap_detection_status(date_str)
            _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
            _CONTINUITY_REASON = f"restore_snapshot_failed:{type(e).__name__}"
        if restore_snapshot is None:
            # 快照构建异常（上方 except 已设 CONTINUITY_UNAVAILABLE + gap 留痕）：
            # 保持 None 传进 _run ⇒ 装配整体退回现状，绝不让恢复功能拖死启动
            # （审计 P1-1：缺此分支时下一行 `.status` 会 AttributeError 杀 runner，
            #  与「恢复是增益功能，绝不拖死启动」及设计 §3.6 兜底口径直接冲突）。
            pass
        elif restore_snapshot.status == STATUS_UNAVAILABLE:
            # D4 保守降级: 账本坏 / 逐 venue 现金为负 / 条目非法 → **整次**不恢复,
            # 空启动 + gap 留痕 (方案 C 兜底分支)。不做「大部分连续」。
            logger.error(
                "跨日恢复放弃 (%s): 本轮空启动 + gap 留痕, 连续性降级 UNAVAILABLE",
                restore_snapshot.reason,
            )
            _apply_gap_detection_status(date_str)
            _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
            _CONTINUITY_REASON = restore_snapshot.reason
            restore_snapshot = None
        elif restore_snapshot.status == STATUS_READY:
            _RESTORE_SNAPSHOT = restore_snapshot
            _write_restore_gap_entries(restore_snapshot, date_str, lane)
            try:
                write_restore_manifest(restore_snapshot, lane_report_dir(lane))
            except Exception as e:  # 留痕失败不阻断恢复（BLE001 已全局 ignore）
                logger.warning("恢复 manifest 落盘失败 (不阻断启动): %s", e)
            # 装配期先标 UNAVAILABLE: 只有启动对账把持仓真落回 cache 才翻 RESTORED
            _CONTINUITY_STATUS = "CONTINUITY_UNAVAILABLE"
            _CONTINUITY_REASON = "restore_pending_reconciliation"
            logger.info(
                "跨日恢复: 快照 READY (%d 只持仓, ledger_hash=%s) → 装配可恢复 Sandbox 走启动对账",
                len(restore_snapshot.positions),
                str(restore_snapshot.ledger_hash)[:12],
            )
        else:  # STATUS_EMPTY 保留参与事实与本次新增所，仍不启用恢复装配。
            _CONTINUITY_STATUS = "CONTINUITY_READY"
            _CONTINUITY_REASON = "no_unrestored_positions"
            # 空账本 ⇒ 不启用恢复装配：快照必须置 None 后再进 _run，
            # 否则 EMPTY 快照会随装配传入，与「不启用恢复」注释相悖。
            restore_snapshot = None
    asyncio.run(_run(universe, strategy_names, restore_snapshot))


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except SystemExit:
        # rc=2 类诚实拒启 (live gate/单飞闸/bad_stop_time) 不是崩溃, 不落崩溃栈
        raise
    except BaseException:
        # 计划任务跑在 pythonw (stderr 被吞), 崩溃 traceback 自落文件
        # (与 intel.decision 同款纪律: 静默失败无从排障)。BaseException:
        # KeyboardInterrupt (SIGBREAK 类) 此前不落痕 → 09-15 双实例 rc=1 死亡
        # 无任何崩溃栈可查 (A-2②)。
        import traceback

        _err_name = lane_error_log_name(_active_lane_for_logs())
        try:
            _err_dir = runtime_log_dir(root=_ROOT)
            _err_dir.mkdir(parents=True, exist_ok=True)
            with (_err_dir / _err_name).open("a", encoding="utf-8") as f:
                f.write(f"--- {_project_as_cn(_dt.datetime.now(tz=_dt.UTC)).isoformat()} ---\n")
                f.write(traceback.format_exc())
        except (OSError, RuntimeError):
            logger.warning("%s 落盘失败 (路径或 OSError)", _err_name)
        raise
