"""动能确认股票池系列配置 (McConfig) —— 参数集中营 (与 IntelConfig 同纪律).

默认值 = 初版标定 (2026-08-21), 全部阈值须经仿真数据回标后方可谈实盘;
本子系统永不进真钱通道 (引擎侧互斥闸 + launcher 实盘门控三重清零).
env 覆盖: MC_* 前缀 (env_utils.env_float / env_int / env_str)。
"""

from __future__ import annotations

import datetime as _dt
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
from my_trader_pkg.common.tz_utils import CN_TZ
from my_trader_pkg.configs.commission import (
    DEFAULT_COMMISSION_RATE,
    DEFAULT_STAMP_TAX_RATE,
    DEFAULT_TRANSFER_FEE_RATE,
)
from my_trader_pkg.env_utils import env_float, env_int, env_str
from my_trader_pkg.intel.heartbeat import HEARTBEAT_SUBDIR
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig

_DEFAULT_COMMISSION_BPS = DEFAULT_COMMISSION_RATE * 10_000
_DEFAULT_STAMP_TAX_BPS = DEFAULT_STAMP_TAX_RATE * 10_000
_DEFAULT_TRANSFER_FEE_BPS = DEFAULT_TRANSFER_FEE_RATE * 10_000

# 五个买入窗口 默认 09:31..09:35 对应的系列编号 (与 ebb minute_loop 同口径)
# 人工补窗用 MC_FIRST_WINDOW / MT_STRATEGY_MC_FIRST_WINDOW, 间隔用 MC_WINDOW_STEP_MINUTES
# 系列 k = 锚点+(k-1)*step 分钟 (默认 step=1)
# last_window 非空时: 从 first 起每 step 一窗循环到收盘 (午休 11:30-13:00 跳过)
# 债-04a: SERIES 的唯一权威 = nt_sim_accounts.ACCOUNT_CATALOG (MC 五户登记),
# 经模块尾部 PEP 562 ``__getattr__`` 惰性反查 MC_SERIES (nt_sim_accounts:199
# 模块级 import 本模块, 顶层直求会循环导入); 禁止在此再硬编码 (1,2,3,4,5)。
# 下一行仅类型标注 (mypy 静态可见), 运行时绑定由 __getattr__ 惰性提供。
SERIES: tuple[int, ...]
_DEFAULT_FIRST_WINDOW = "09:31"
_DEFAULT_WINDOW_STEP_MINUTES = 1
_DEFAULT_BUY_QTY_SHARES = 1000  # 10 手, 不是 1000 手
_LUNCH_START = (11, 30)
_LUNCH_END = (13, 0)
_MAX_SLOTS_PER_DAY = 200


def parse_hhmm(s: str) -> tuple[int, int]:
    """解析严格 HH:MM, 非法值抛 ValueError."""
    hh_s, mm_s = str(s).split(":", 1)
    hh, mm = int(hh_s), int(mm_s)
    if not (0 <= hh <= 23 and 0 <= mm <= 59 and len(str(s)) == 5):
        raise ValueError(f"expected HH:MM, got {s!r}")
    return hh, mm


def parse_biz_date(raw: str) -> _dt.date:
    """解析 CLI ``--date YYYYMMDD``；空串回退今天，非法值抛 ValueError。

    20261004 24h 审计：launcher 的 ``--stop`` 移到解析之后（0bdf89d41），非法
    ``--date``（带横线/日历不存在）曾使 stop 未捕获崩溃且无留痕 —— 统一入口。
    """
    if not raw:
        return cn_today()
    return _dt.datetime.strptime(raw, "%Y%m%d").replace(tzinfo=CN_TZ).date()


def series_anchor(
    today: _dt.date,
    k: int,
    first_window: str = _DEFAULT_FIRST_WINDOW,
    window_step_minutes: int = _DEFAULT_WINDOW_STEP_MINUTES,
) -> _dt.datetime:
    """系列 k 买入/快照锚点 (naive, 本地交易日). k=1 即 first_window."""
    hh, mm = parse_hhmm(first_window)
    step = max(1, int(window_step_minutes))
    return _dt.datetime.combine(today, _dt.time(hh, mm)) + _dt.timedelta(
        minutes=(int(k) - 1) * step
    )


def series_window_label(
    k: int,
    first_window: str = _DEFAULT_FIRST_WINDOW,
    window_step_minutes: int = _DEFAULT_WINDOW_STEP_MINUTES,
) -> str:
    """系列池 JSON 的 window 标签, 默认 k=1 → 09:30-09:31."""
    end = series_anchor(_dt.date(2000, 1, 1), k, first_window, window_step_minutes)
    start = end - _dt.timedelta(minutes=max(1, int(window_step_minutes)))
    return f"{start:%H:%M}-{end:%H:%M}"


def in_lunch_break(t: _dt.datetime) -> bool:
    """A 股午休 [11:30, 13:00), 此区间不拍系列池、不开买窗."""
    return _LUNCH_START <= (t.hour, t.minute) < _LUNCH_END


#: 初级池 1d 批读的显式回看窗 (自然日) —— 取值依据见 :func:`universe_1d_window`。
#: 为什么住在这里: 它决定「初级池读到哪一天的数据」, 与 ``min_amount`` / ``min_close``
#: 同属初级池口径参数; 且棘轮 ``python_large_files`` (生产文件 >1000 行零豁免) 不允许
#: ``pool_chain.py`` 承载这段标定正文 (2026-09-30 实测: 加注释即 1029 行)。
UNIVERSE_1D_LOOKBACK_DAYS = 60


def universe_1d_window(today: _dt.date) -> tuple[str, str]:
    """初级池 1d 批读的显式时间窗 ``(start_time, end_time)``, 格式 ``YYYYMMDD``。

    **为什么必须显式限窗 (根因, 非优化)**
    ------------------------------------
    2026-09-28 的 #6486 把 ``xtdata_worker.call_xtdata`` 对
    ``get_market_data_ex(period="1d")`` 的路由改到 ``daily_market_data.read_daily_frames``
    (**权威目录链合并**: 逐个 ``resolve_datadir_candidates()`` 候选走 ``get_local_data``)。
    调用点 (``pool_chain._load_universe_1d``) 此前传 ``start_time="" / end_time=""``,
    而 xtdata 对空窗的语义是**全史** (官方原文 ``docs/xtdata.md``: 「通常以
    ``[start_time='', end_time='', count=-1]`` 表示完整数据范围, 但数据请求范围过大
    会导致返回时间变长」) ⇒ 每批 500 只 × 2 个 datadir 候选各构造 ~6400 行/只的
    DataFrame (实测单只全史 6399 行 × 11 列) = 纯 CPU 热点 (``pitfall_ledger.md``
    P-20260907-19 同型: 5218 只 × 2 目录全史批读 17min+ 无进展) ⇒ 打爆
    ``xtdata_bounded`` 的 60s 分档超时 ⇒ ``_load_universe_1d`` 三连击熔断 ⇒
    初级池 ``no_data:5226`` / ``entries_n:0`` (**09-28 / 09-29 / 09-30 三连实证**:
    09-28 09:20 即 #6486 合入前 11 批全成功产出 3484 只, 同日 11:42 补跑即空池)。

    **为什么是 60 自然日 (2026-09-30 实机标定, 只读探针, 不写业务数据)**
    ------------------------------------------------------------------
    · **语义需求只有「昨日一根 bar」**: ``build_primary`` 只用 ``close`` / ``amount``
      做流动性预筛, ``prev_close`` 取自**同一行**的 ``preClose`` 字段
      (``_load_universe_1d`` 取 ``last`` 后读 ``last.get("preClose")``), 不需要更早历史
      ⇒ 窗口只需覆盖「上一交易日」。60 自然日 ≈ 40 个交易日, 对最长休市块
      (国庆/春节 ≤ 9 自然日) 有 6 倍以上余量 (含「今日起算」的边界日)。
    · **覆盖率实测** (全市场 5226 只, 60 日窗): 覆盖 5223 只 = **0.9994 ≥ DQ-2 的 0.99**;
      缺口 3 只 (301660.SZ / 001246.SZ / 301569.SZ) 在 **1200 日窗下同样缺**
      ⇒ 属本地无日线 (未回补的新股), **不是**被窗口切掉的长期停牌票 —— 放大窗口零收益,
      反而会把「停牌票的陈旧末根」拉进 ``covered_n`` 去拉低 DQ-3 的 ``fresh_ratio``。
      该缺口与 #6486 之前「服务器全史查询」时代的 ``no_data=1~3`` (09-14~09-24 逐日
      实测) **逐值吻合** ⇒ 本窗口不改变初级池口径。
    · **成本实测**: 单批 (500 只 × 2 目录) **0.4~2.4s, 22 次调用合计 ~21s**
      (全史形态单批 >60s 已被 kill), 对 60s 分档超时留 ~20 倍余量。

    **锚在 ``today`` 参数而非墙钟**: ``_load_universe_1d`` 的 ``--date`` 回放口径要求
    「过滤界」与运行日对齐 (见其 docstring), 窗口若按墙钟算, 回放会取到未来区间。
    """
    return (
        (today - _dt.timedelta(days=UNIVERSE_1D_LOOKBACK_DAYS)).strftime("%Y%m%d"),
        today.strftime("%Y%m%d"),
    )


def iter_series_slots(
    today: _dt.date,
    *,
    first_window: str = _DEFAULT_FIRST_WINDOW,
    window_step_minutes: int = _DEFAULT_WINDOW_STEP_MINUTES,
    last_window: str = "",
) -> list[tuple[_dt.datetime, int]]:
    """返回 [(锚点 naive, 系列 k), ...] 按时间排序.

    ``last_window`` 为空: 只跑 5 个系列各一窗 (兼容 09:31-09:35).
    非空: 从 ``first_window`` 起每 ``step`` 分钟一窗循环到 ``last_window`` (含),
    午休跳过; 系列 k = (已拍窗序号 % 5) + 1.
    """
    step = max(1, int(window_step_minutes))
    last_s = str(last_window or "").strip()
    series = _mc_series()
    if not last_s:
        return _require_same_day(
            today, [(series_anchor(today, k, first_window, step), k) for k in series]
        )
    first = series_anchor(today, 1, first_window, step)
    lh, lm = parse_hhmm(last_s)
    last = _dt.datetime.combine(today, _dt.time(lh, lm))
    if last < first:
        return _require_same_day(
            today, [(series_anchor(today, k, first_window, step), k) for k in series]
        )
    out: list[tuple[_dt.datetime, int]] = []
    t = first
    emitted = 0
    while t <= last and emitted < _MAX_SLOTS_PER_DAY:
        if not in_lunch_break(t):
            out.append((t, (emitted % len(series)) + 1))
            emitted += 1
        t = t + _dt.timedelta(minutes=step)
    if t <= last:
        # R2-B8 (MC-F4): 200 窗静默截断 —— last_window 循环模式 (如 14:55/1min
        # 步长) 需 ~234 窗, 第 200 窗后窗口消失且无留痕
        import logging as _logging

        _logging.getLogger("intel.mc.config").warning(
            "iter_series_slots 触达 _MAX_SLOTS_PER_DAY=%d 截断: %s 起的尾窗被丢弃",
            _MAX_SLOTS_PER_DAY,
            t.strftime("%H:%M"),
        )
    return out


def cn_today() -> _dt.date:
    """当前 CN 交易日 (权威源 tz_utils, 见 authority_sources.md).

    原先各入口用 ``_dt.date.today()``: 机器时区非 Asia/Shanghai 时日期戳会与 tick
    timetag、策略侧 ``now_cn()`` 的日界错位 —— 属「靠部署环境兜住」而非代码保证
    (审计 2026-08-22)。
    """
    from my_trader_pkg.common.tz_utils import now_cn

    return business_day(now=now_cn())


def cn_now_naive() -> _dt.datetime:
    """CN 本地墙钟 (naive): 供快照时刻/窗口等待用, 与池链既有 naive 口径一致."""
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().replace(tzinfo=None)


# 原子写单一权威 (架构收敛 C-03, 2026-09-13): 下沉 my_trader_pkg.common.atomic_io,
# 本处 re-export 保旧 import 路径 (全仓 60+ 调用点; 退役待逐域切换清零后独立 PR)
from my_trader_pkg.common.atomic_io import atomic_write_json, atomic_write_text


@dataclass(frozen=True)
class McConfig:
    """动能确认子系统参数 (frozen, env MC_* 可覆盖)."""

    data_dir: Path

    # ---- 买入触发 (与 intel.momentum_entry R4 回测口径同源) ----
    pct_min: float = 5.0  # 09:3k 时点现价涨幅触发线 (%)
    position_cap_pct: float = 10.0  # 单标的上限仓位 (%, 1000 万账户 = 100 万)
    initial_cash: float = PAPER_SIM_INITIAL_CASH  # 每个系列账户初始资金 (元)
    # ---- 初级池预筛 ----
    min_amount: float = 50_000_000.0  # 昨日成交额下限 (元)
    min_close: float = 2.0  # 昨日收盘价下限 (元)
    new_listing_days: int = 60  # 上市自然日 <= N 剔除 (中级池阶段)
    # ---- DQ 闸 (SPEC v2 §5.2, P0-2; D-6 数据老化教训 2026-09) ----
    dq_coverage_min: float = 0.99  # DQ-2: 1d 源覆盖率下限 (covered/universe)
    dq_fresh_ratio_min: float = 0.90  # DQ-3: 末根=上一交易日占比下限
    dq_candidates_floor_ratio: float = 0.5  # DQ-1: 候选域环比下限 (前值×N)
    # ---- 策略执行 ----
    exit_time: str = "09:35"  # 次日卖出时刻 (HH:MM)
    first_window: str = _DEFAULT_FIRST_WINDOW  # 系列 1 买入/快照锚点 (HH:MM)
    window_step_minutes: int = _DEFAULT_WINDOW_STEP_MINUTES  # 系列间隔 (分钟)
    last_window: str = ""  # 非空则循环拍窗到此时点 (HH:MM, 默认 14:55 由 env 开)
    buy_qty_shares: int = _DEFAULT_BUY_QTY_SHARES  # 单标买入股数 (1000 股=10 手)
    buy_grace_secs: int = 90  # 系列池落盘后买入窗口宽限 (秒)
    # 真钱账户语义 (2026-08-22 裁决): 账户级资金池权威在策略层, 下单须预留费用;
    # 挂单超时撤单防非终态挂单永久锁死标的。
    fee_buffer_bps: float = 10.0  # 下单现金预留 (万分之)
    order_timeout_secs: int = 60  # 挂单未终态超时 → 撤单解锁 (秒)
    max_buy_attempts: int = 5  # 单标当日最大买入尝试次数 (防拒单死循环)
    max_sell_attempts: int = 10  # 单标当日最大卖出尝试次数
    strategy_port_base: int = 19921  # 5 账户 strategy socket 端口基址 (+k)
    # Windows 引擎侧 IPC 走 TCP 且忽略 socket 文件路径 (ipc/engine_server.py 的
    # Windows 分支直接 bind 端口), 故 events/cmds 也必须按账户隔离端口 —— 否则
    # 5 账户与主引擎互抢默认 19876/19877 (审计 2026-08-22)。
    events_port_base: int = 19931  # 5 账户 events IPC 端口基址 (+k, 避开主引擎 19876)
    cmds_port_base: int = 19941  # 5 账户 cmds IPC 端口基址 (+k, 避开主引擎 19877)
    # D-12a (行情热路径设计集 §12): metrics HTTP 端口基址 —— 修前五户全部回落
    # 默认 9100 与主引擎撞车, 五个进程静默无指标。
    metrics_port_base: int = 9131  # 5 账户 (+k, 避开主引擎 9100 / AI 9203)
    strategy: str = "momentum_confirm"  # MT_HFT_STRATEGIES 策略名
    # ---- agent 过滤 ----
    llm_daily_cap: int = 6  # 本子系统单日 LLM 调用上限 (双 agent 批量 + 余量)
    agent_timeout: float = 90.0  # 单次 LLM 批量调用超时 (秒)
    # ---- 报表费用估算口径 (Sandbox 撮合零费率, 报表层按此折算) ----
    # 同时是**策略侧现金推导**的口径源 (2026-08-22): 策略按这三项算可用现金,
    # 与日报 cash_est 同口径 —— 分叉会让两侧资金长期不一致。
    commission_bps: float = _DEFAULT_COMMISSION_BPS  # 佣金 (万分之, 双边)
    stamp_tax_bps: float = _DEFAULT_STAMP_TAX_BPS  # 印花税 (万分之, 卖出单边)
    transfer_fee_bps: float = _DEFAULT_TRANSFER_FEE_BPS  # 过户费 (万分之, 双边)
    # ---- 拉起窗口 (计划任务 09:28) ----
    launch_after: str = "09:25"
    launch_before: str = "09:32"
    # ---- 行情活跃窗口 (2026-09-29 用户裁决；**方案锁定**) ----
    # 进程常驻保口径 + 活跃窗口 09:28–09:45 + 窗口外降载休眠：窗口内真实行情 +
    # Sandbox 撮合照常；窗口外引擎**进程仍常驻**（T+1 次日 09:35 卖出依赖 Sandbox
    # 持仓存活 —— 如此卖腿仍是撮合而非虚拟记价），但退订全推进入休眠，不再全天压
    # MiniQMT 行情服务。窗口须覆盖 09:31–09:36 买入窗与次日 09:35 卖出时点；由
    # launcher 注入 MT_QUOTE_ACTIVE_WINDOW（引擎侧判据唯一权威 = 该 env）。
    # 注：**拉起**为计划任务 09:28（上游 09:20 池链决定，更早无池可拉）；进程常驻时
    # 09:28 自动进入活跃窗，仅「当天进程已死需复活」那天由该任务拉起。
    active_after: str = "09:28"
    active_before: str = "09:45"

    @classmethod
    def from_env(cls) -> McConfig:
        cfg = cls._from_env_unchecked()
        _validate_env_config(cfg)
        return cfg

    @classmethod
    def _from_env_unchecked(cls) -> McConfig:
        base = IntelConfig.from_env().data_dir / "momentum_confirm"
        return cls(
            data_dir=base,
            pct_min=env_float("MC_PCT_MIN", 5.0),
            position_cap_pct=env_float("MC_POSITION_CAP_PCT", 10.0),
            initial_cash=env_float("MC_INITIAL_CASH", PAPER_SIM_INITIAL_CASH),
            min_amount=env_float("MC_MIN_AMOUNT", 50_000_000.0),
            min_close=env_float("MC_MIN_CLOSE", 2.0),
            new_listing_days=env_int("MC_NEW_LISTING_DAYS", 60),
            dq_coverage_min=env_float("MC_DQ_COVERAGE_MIN", 0.99),
            dq_fresh_ratio_min=env_float("MC_DQ_FRESH_RATIO_MIN", 0.90),
            dq_candidates_floor_ratio=env_float("MC_DQ_CANDIDATES_FLOOR_RATIO", 0.5),
            exit_time=env_str("MC_EXIT_TIME", "09:35"),
            first_window=env_str("MC_FIRST_WINDOW", _DEFAULT_FIRST_WINDOW),
            window_step_minutes=env_int("MC_WINDOW_STEP_MINUTES", _DEFAULT_WINDOW_STEP_MINUTES),
            last_window=env_str("MC_LAST_WINDOW", ""),
            buy_qty_shares=env_int("MT_STRATEGY_MC_BUY_QTY", _DEFAULT_BUY_QTY_SHARES),
            buy_grace_secs=env_int("MC_BUY_GRACE_SECS", 90),
            fee_buffer_bps=env_float("MC_FEE_BUFFER_BPS", 10.0),
            order_timeout_secs=env_int("MC_ORDER_TIMEOUT_SECS", 60),
            max_buy_attempts=env_int("MC_MAX_BUY_ATTEMPTS", 5),
            max_sell_attempts=env_int("MC_MAX_SELL_ATTEMPTS", 10),
            strategy_port_base=env_int("MC_STRATEGY_PORT_BASE", 19921),
            events_port_base=env_int("MC_EVENTS_PORT_BASE", 19931),
            cmds_port_base=env_int("MC_CMDS_PORT_BASE", 19941),
            metrics_port_base=env_int("MC_METRICS_PORT_BASE", 9131),
            strategy=env_str("MC_STRATEGY", "momentum_confirm"),
            llm_daily_cap=env_int("MC_LLM_DAILY_CAP", 6),
            agent_timeout=env_float("MC_AGENT_TIMEOUT", 90.0),
            commission_bps=env_float("MC_COMMISSION_BPS", _DEFAULT_COMMISSION_BPS),
            stamp_tax_bps=env_float("MC_STAMP_TAX_BPS", _DEFAULT_STAMP_TAX_BPS),
            transfer_fee_bps=env_float("MC_TRANSFER_FEE_BPS", _DEFAULT_TRANSFER_FEE_BPS),
            launch_after=env_str("MC_LAUNCH_AFTER", "09:25"),
            launch_before=env_str("MC_LAUNCH_BEFORE", "09:32"),
            active_after=env_str("MC_ACTIVE_AFTER", "09:28"),
            active_before=env_str("MC_ACTIVE_BEFORE", "09:45"),
        )

    # ---- 派生路径 ----
    @property
    def pool_dir(self) -> Path:
        """三级池落盘目录 (primary/intermediate/advanced_YYYYMMDD.json)."""
        return self.data_dir / "pools"

    @property
    def series_dir(self) -> Path:
        """五窗口系列池落盘目录 (series_<k>_YYYYMMDD.json)."""
        return self.data_dir / "series"

    @property
    def accounts_dir(self) -> Path:
        """5 个仿真账户账本根目录 (accounts/<k>/<code>.json)."""
        return self.data_dir / "accounts"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def engine_dir(self) -> Path:
        """仿真引擎 pid/审计留痕目录 (engine/<k>/)."""
        return self.data_dir / "engine"

    @property
    def heartbeat_dir(self) -> Path:
        """与 intel 批次共用 data/intel/heartbeat."""
        return self.data_dir.parent / HEARTBEAT_SUBDIR

    def account_dir(self, k: int) -> Path:
        return self.accounts_dir / str(k)

    def state_db_path(self, k: int) -> Path:
        """账户 k 的独立 journal 状态库 (D-3 裁决 2026-08-27: 与 paper 组合
        hx_state_paper.db 分库).

        五户此前不设 MT_STATE_DB, 六进程共写共享库且 DLG daily_pnl /
        EPG engine_today_buy 按 Sandbox venue 键 (<VENUE>-001) 存储 ——
        五户同键互相覆盖/跨日恢复串号 (engine_assembly 守卫持久化实证)。
        分库后每户状态独立, 旧共享库行残留无害 (新库首日零起点恢复)。
        """
        return self.data_dir / "state" / f"mc_state_{k}.db"

    def engine_dir_for(self, k: int) -> Path:
        return self.engine_dir / str(k)

    def ensure_dirs(self) -> None:
        for p in (self.pool_dir, self.series_dir, self.reports_dir, self.heartbeat_dir):
            p.mkdir(parents=True, exist_ok=True)
        for k in _mc_series():
            self.account_dir(k).mkdir(parents=True, exist_ok=True)
            self.engine_dir_for(k).mkdir(parents=True, exist_ok=True)

    def write_config_snapshot(self, today: _dt.date) -> None:
        """每日参数快照落盘 (审计: 当日生效阈值可追溯, 改动留痕)."""
        self.data_dir.mkdir(parents=True, exist_ok=True)
        snap = {
            "date": today.isoformat(),
            "pct_min": self.pct_min,
            "position_cap_pct": self.position_cap_pct,
            "initial_cash": self.initial_cash,
            "min_amount": self.min_amount,
            "min_close": self.min_close,
            "new_listing_days": self.new_listing_days,
            "dq_coverage_min": self.dq_coverage_min,
            "dq_fresh_ratio_min": self.dq_fresh_ratio_min,
            "dq_candidates_floor_ratio": self.dq_candidates_floor_ratio,
            "exit_time": self.exit_time,
            "first_window": self.first_window,
            "window_step_minutes": self.window_step_minutes,
            "last_window": self.last_window,
            "buy_qty_shares": self.buy_qty_shares,
            "buy_grace_secs": self.buy_grace_secs,
            "fee_buffer_bps": self.fee_buffer_bps,
            "order_timeout_secs": self.order_timeout_secs,
            "max_buy_attempts": self.max_buy_attempts,
            "max_sell_attempts": self.max_sell_attempts,
            "strategy_port_base": self.strategy_port_base,
            "events_port_base": self.events_port_base,
            "cmds_port_base": self.cmds_port_base,
            "strategy": self.strategy,
            "llm_daily_cap": self.llm_daily_cap,
            "agent_timeout": self.agent_timeout,
            "commission_bps": self.commission_bps,
            "stamp_tax_bps": self.stamp_tax_bps,
            "transfer_fee_bps": self.transfer_fee_bps,
            "launch_after": self.launch_after,
            "launch_before": self.launch_before,
            "active_after": self.active_after,
            "active_before": self.active_before,
        }
        atomic_write_json(self.data_dir / f"config_{today.strftime('%Y%m%d')}.json", snap)


# (字段, 环境变量名, 下界, 上界, 下界是否含等号) —— 浮点字段须有限
_FLOAT_RULES: tuple[tuple[str, str, float, float, bool], ...] = (
    ("pct_min", "MC_PCT_MIN", 0.0, 100.0, False),
    ("position_cap_pct", "MC_POSITION_CAP_PCT", 0.0, 100.0, False),
    ("initial_cash", "MC_INITIAL_CASH", 0.0, math.inf, False),
    ("min_amount", "MC_MIN_AMOUNT", 0.0, math.inf, True),
    ("min_close", "MC_MIN_CLOSE", 0.0, math.inf, True),
    ("dq_coverage_min", "MC_DQ_COVERAGE_MIN", 0.0, 1.0, True),
    ("dq_fresh_ratio_min", "MC_DQ_FRESH_RATIO_MIN", 0.0, 1.0, True),
    ("dq_candidates_floor_ratio", "MC_DQ_CANDIDATES_FLOOR_RATIO", 0.0, 1.0, True),
    ("fee_buffer_bps", "MC_FEE_BUFFER_BPS", 0.0, 10_000.0, True),
    ("agent_timeout", "MC_AGENT_TIMEOUT", 0.0, math.inf, False),
    ("commission_bps", "MC_COMMISSION_BPS", 0.0, 10_000.0, True),
    ("stamp_tax_bps", "MC_STAMP_TAX_BPS", 0.0, 10_000.0, True),
    ("transfer_fee_bps", "MC_TRANSFER_FEE_BPS", 0.0, 10_000.0, True),
)
# (字段, 环境变量名, 下界, 上界) —— 整数字段闭区间
_INT_RULES: tuple[tuple[str, str, int, int], ...] = (
    ("new_listing_days", "MC_NEW_LISTING_DAYS", 0, 3650),
    ("window_step_minutes", "MC_WINDOW_STEP_MINUTES", 1, 240),
    ("buy_qty_shares", "MT_STRATEGY_MC_BUY_QTY", 1, 100_000_000),
    ("buy_grace_secs", "MC_BUY_GRACE_SECS", 0, 3600),
    ("order_timeout_secs", "MC_ORDER_TIMEOUT_SECS", 1, 3600),
    ("max_buy_attempts", "MC_MAX_BUY_ATTEMPTS", 1, 1000),
    ("max_sell_attempts", "MC_MAX_SELL_ATTEMPTS", 1, 1000),
    ("llm_daily_cap", "MC_LLM_DAILY_CAP", 0, 10_000),
    # 5 户 +k 偏移后仍须在端口范围内
    ("strategy_port_base", "MC_STRATEGY_PORT_BASE", 1, 65_500),
    ("events_port_base", "MC_EVENTS_PORT_BASE", 1, 65_500),
    ("cmds_port_base", "MC_CMDS_PORT_BASE", 1, 65_500),
    ("metrics_port_base", "MC_METRICS_PORT_BASE", 1, 65_500),
)
_HHMM_RULES: tuple[tuple[str, str, bool], ...] = (
    ("exit_time", "MC_EXIT_TIME", False),
    ("first_window", "MC_FIRST_WINDOW", False),
    ("last_window", "MC_LAST_WINDOW", True),
    ("launch_after", "MC_LAUNCH_AFTER", False),
    ("launch_before", "MC_LAUNCH_BEFORE", False),
    ("active_after", "MC_ACTIVE_AFTER", False),
    ("active_before", "MC_ACTIVE_BEFORE", False),
)


def _validate_env_config(cfg: McConfig) -> None:
    """MC-V2-03: env 入口先校验有限数/范围/HH:MM, 非法即 ValueError (带环境变量名).

    ``env_float`` 会放行 ``nan``/``inf`` 与负值, 之后才在写配置快照 (严格 JSON)
    等处远端炸开; 在入口收口, 错误就地可读。
    """
    for attr, env, lo, hi, lo_incl in _FLOAT_RULES:
        v = getattr(cfg, attr)
        ok = math.isfinite(v) and (v >= lo if lo_incl else v > lo) and v <= hi
        if not ok:
            raise ValueError(f"{env}={v!r} 非法: 须为有限数且在 {lo} 到 {hi} 之间")
    for attr, env, ilo, ihi in _INT_RULES:
        iv = getattr(cfg, attr)
        if not (ilo <= iv <= ihi):
            raise ValueError(f"{env}={iv!r} 非法: 须在 [{ilo}, {ihi}]")
    for attr, env, allow_empty in _HHMM_RULES:
        raw = getattr(cfg, attr)
        if allow_empty and not str(raw).strip():
            continue
        try:
            parse_hhmm(raw)
        except ValueError as exc:
            raise ValueError(f"{env}={raw!r} 非法: 须为 HH:MM") from exc


def _require_same_day(
    today: _dt.date, slots: list[tuple[_dt.datetime, int]]
) -> list[tuple[_dt.datetime, int]]:
    """MC-V2-03: 锚点必须全部落在 ``today`` 当日, 跨午夜即配置错误 (不静默滚到次日)."""
    for anchor, k in slots:
        if anchor.date() != today:
            raise ValueError(f"系列 {k} 锚点 {anchor:%Y-%m-%d %H:%M} 不在当日 {today.isoformat()}")
    return slots


def _mc_series() -> tuple[int, ...]:
    """系列编号权威值 (债-04a): 反查 nt_sim_accounts.MC_SERIES (catalog 派生).

    惰性 import 打破循环 (nt_sim_accounts:199 模块级 import 本模块)。内部使用
    一律走本函数 —— 函数名是模块实定义体, ruff F821 不报; 外部 `from ... import
    SERIES` 走 __getattr__ (类型由上方注解-only 声明提供)。
    """
    from my_trader_pkg.intel.nt_sim_accounts import MC_SERIES

    return MC_SERIES


def __getattr__(name: str) -> Any:
    """SERIES 惰性反查 ACCOUNT_CATALOG (债-04a), 打破与 nt_sim_accounts 的循环导入.

    nt_sim_accounts 模块级 import 本模块 (McConfig, 见其 L199), 且其 MC_SERIES
    定义在 ACCOUNT_CATALOG 之后 —— 本模块顶层直求会导致「部分初始化模块」
    ImportError; PEP 562 让 ``from ... import SERIES`` 与属性访问均延迟到首次
    使用。类型可见性由上方注解-only 声明提供 (mypy)。
    """
    if name == "SERIES":
        from my_trader_pkg.intel.nt_sim_accounts import MC_SERIES

        return MC_SERIES
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "McConfig",
    "SERIES",
    "UNIVERSE_1D_LOOKBACK_DAYS",
    "parse_hhmm",
    "series_anchor",
    "series_window_label",
    "in_lunch_break",
    "iter_series_slots",
    "atomic_write_json",
    "atomic_write_text",
    "cn_now_naive",
    "cn_today",
    "universe_1d_window",
]
