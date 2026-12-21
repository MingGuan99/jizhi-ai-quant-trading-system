"""NT 引擎仿真账户只读聚合 —— 前端展示唯一入口.

多户分家族 (MC 动能确认 / EBB 退潮分歧 / Paper 组合 / MS 中短线 / ST 短线池 /
LT 长线池, 权威户数见 ``ACCOUNT_CATALOG``): 独立资金语义的 Sandbox 引擎户各自跑独立
``TradingNode`` 进程 (隔离 IPC 端口), 另有逐分钟纸面账本户 (SIM-EBB-MIN-001,
PaperLedger 纯回放, 非引擎) 与预登记未启用户 (MS/ST 泳道)。Web Monitor 只连
主引擎, 因此不能靠 IPC 推送。本模块从各家族落盘产物聚合快照, 供
``GET /api/nt-sim-accounts`` 与持仓页面板消费。

权威户名单 = ``ACCOUNT_CATALOG`` (与 ``docs/audit-archive/batch-20260930/NT引擎仿真账户盘点_审核稿_20260822.md``
对照). 资金数字:

- 动能确认: 复用 ``momentum_confirm.report.summarize_account`` (禁止另算);
  若当日 ``summary_YYYYMMDD.json`` 已落盘则优先用报表 (含收盘估值);
- Paper 组合 / 长线池: 直读各自泳道日报 ``paper_YYYYMMDD.json``
  (``collect_report_payload`` 产物; 长线池读 ``ledger_dir`` 所指 lt 泳道目录,
  不读 ``data/intel/paper_portfolio`` —— 单户采集器按常量路径取数会串户);
- ebb: Sandbox 无独立账本 (reconcile v1 诚实标注), 只回 launch 元数据
  + 审计成交行数, **不编造 NAV**.

用法::

    from intel.nt_sim_accounts import collect_nt_sim_accounts
    payload = collect_nt_sim_accounts()  # 默认 CN 今日
"""

from __future__ import annotations

import datetime as _dt
import json
import logging
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from my_trader_pkg.common.paper_account import PAPER_SIM_INITIAL_CASH
from my_trader_pkg.intel.source_registry import business_day
from my_trader_pkg.intel.config import IntelConfig
from my_trader_pkg.common.tz_utils import CN_TZ, date_stamp, now_cn

logger = logging.getLogger("intel.nt_sim_accounts")

FAMILY_MC = "momentum_confirm"
FAMILY_EBB = "ebb"
FAMILY_PAPER = "paper_portfolio"
FAMILY_MS = "ms"
FAMILY_ST = "st_shortline"
FAMILY_LT = "lt_pool"

FAMILY_LABELS: dict[str, str] = {
    FAMILY_MC: "动能确认",
    FAMILY_EBB: "退潮分歧日",
    FAMILY_PAPER: "Paper 组合",
    FAMILY_MS: "中短线",
    FAMILY_ST: "短线池",
    FAMILY_LT: "长线池",
}

STATUS_RUNNING = "running"
STATUS_STOPPED = "stopped"
STATUS_IDLE = "idle"


@dataclass(frozen=True)
class AccountSpec:
    """仿真账户静态目录项 (户数/标识/家族的唯一权威).

    G1 (账户管理 SPEC 20260826 §5): 治理字段一律带默认值向后兼容, 只读登记
    (文档投影), 不参与 NT 装配/风控运行时决策. ``scope`` = engine(拉
    TradingNode) | paper_ledger(纯纸面账本); ``lifecycle`` = overnight(跨日
    常驻) | intraday(日内回收) | once. 第 8 户 SIM-EBB-MIN-001 已于 D-5
    裁决收编 (scope=paper_ledger, 见 .trae/rules/account_naming.md).
    """

    account_id: str
    family: str
    name: str
    buy_window: str = ""
    series: int | None = None
    scope: str = "engine"
    initial_cash: float = PAPER_SIM_INITIAL_CASH
    ledger_dir: str = ""
    state_db: str = "paper_state/hx_state_paper.db"
    trader_id: str = "HFT-NODE-001"
    lifecycle: str = "intraday"


ACCOUNT_CATALOG: tuple[AccountSpec, ...] = (
    AccountSpec(
        "SIM-MC-001",
        FAMILY_MC,
        "动能确认·系列1",
        buy_window="09:31",
        series=1,
        ledger_dir="intel/momentum_confirm/accounts/1",
        state_db="intel/momentum_confirm/state/mc_state_1.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-MC-002",
        FAMILY_MC,
        "动能确认·系列2",
        buy_window="09:32",
        series=2,
        ledger_dir="intel/momentum_confirm/accounts/2",
        state_db="intel/momentum_confirm/state/mc_state_2.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-MC-003",
        FAMILY_MC,
        "动能确认·系列3",
        buy_window="09:33",
        series=3,
        ledger_dir="intel/momentum_confirm/accounts/3",
        state_db="intel/momentum_confirm/state/mc_state_3.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-MC-004",
        FAMILY_MC,
        "动能确认·系列4",
        buy_window="09:34",
        series=4,
        ledger_dir="intel/momentum_confirm/accounts/4",
        state_db="intel/momentum_confirm/state/mc_state_4.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-MC-005",
        FAMILY_MC,
        "动能确认·系列5",
        buy_window="09:35",
        series=5,
        ledger_dir="intel/momentum_confirm/accounts/5",
        state_db="intel/momentum_confirm/state/mc_state_5.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-EBB-001",
        FAMILY_EBB,
        "退潮分歧日",
        ledger_dir="intel/ebb/paper_account",
        state_db="intel/ebb/paper_account/ebb_state.db",
    ),
    AccountSpec(
        "SIM-EBB-MIN-001",
        FAMILY_EBB,
        "退潮分歧·逐分钟",
        scope="paper_ledger",
        ledger_dir="intel/ebb",
        state_db="",
        lifecycle="once",
    ),
    AccountSpec(
        "PAPER-PF-001",
        FAMILY_PAPER,
        "Paper 组合",
        ledger_dir="intel/paper_portfolio",
        trader_id="HFT-NODE-PF-001",  # D-1 裁决: L1 ID 不兼任 NT 身份
    ),
    # 中短线研究泳道仿真户族 (SPEC 20260909 §14#2 裁决, P1 提前登记、P4 启用):
    # 连板型/趋势型各一户物理隔离, 各 1000 万 paper 基准 (同 PAPER_SIM_INITIAL_CASH),
    # 两户独立账本才能分别验证两条路径的赔率兑现度; event_pulse 不单独设户 (人工通道
    # 走人工台账)。登记 ≠ 启用, 户头启用按 P4 节奏 (launcher/watchdog 复用 momentum_confirm 模式)。
    AccountSpec(
        "SIM-MS-001",
        FAMILY_MS,
        "中短线·连板型仿真账户",
        ledger_dir="intel/ms/paper_account/series_1",
        state_db="intel/ms/paper_account/ms_state_1.db",
        lifecycle="overnight",
    ),
    AccountSpec(
        "SIM-MS-002",
        FAMILY_MS,
        "中短线·趋势型仿真账户",
        ledger_dir="intel/ms/paper_account/series_2",
        state_db="intel/ms/paper_account/ms_state_2.db",
        lifecycle="overnight",
    ),
    # 短线池 paper 仿真户 (SPEC 20260909 v1.1 §14-1 裁决 2026-09-10: 研究域
    # 只读起步 + paper ≥1 季度后作 D1/人工上游参考; 单户全分型合一, 登记
    # 不启用 — 启用走 P5 paper 调度)
    AccountSpec(
        "SIM-ST-001",
        FAMILY_ST,
        "短线池",
        scope="paper_ledger",
        ledger_dir="intel/st_pools/paper",
        state_db="",
        lifecycle="overnight",
    ),
    # 长线核心池 paper 仿真户 (SPEC 20260908 §9/§12 P5/§14-2 裁决; B3a REQ-L-018
    # 「1000 万长期 paper 活入口 + 专属账户 + 跨日生命周期」):
    #   - 池源 = lt.core 季度批最新未超期快照 (run_paper_portfolio --pool-source
    #     lt_core / PAPER_POOL_SOURCE=lt_core), 现金基准 = IntelConfig.lt_paper_cash;
    #   - 账本 = 日报 paper_YYYYMMDD.json 逐日累积于 ledger_dir (单户, 身份稳定);
    #   - journal **独立库** paper_state/lt_state_paper.db: 与 PAPER-PF-001 共库
    #     会把 pf 户持仓/成交串成 lt 户的跨日缺口与 EOD 兜底 (MC 五户 D-3 同款纪律);
    #   - lifecycle=intraday: 停止机制与 PAPER-PF-001 同 (15:05 内部时钟自停);
    #     跨日**持仓**语义由账本承担 (日报 carryover 块 + gap 留痕), 不是进程常驻,
    #     故不登记 overnight (注册表是事实投影, 不得登记做不到的形态);
    #   - trader_id 沿用 HFT-NODE-PF-001 (同一 runner, SPEC §4.2 白名单内, 不发明新值)。
    AccountSpec(
        "SIM-LT-001",
        FAMILY_LT,
        "长线池",
        ledger_dir="intel/lt_pools/paper",
        state_db="paper_state/lt_state_paper.db",
        trader_id="HFT-NODE-PF-001",
        lifecycle="intraday",
    ),
)

# 债-04a: MC_SERIES 由 ACCOUNT_CATALOG 派生 —— 动能确认五户的系列编号唯一权威
# 在 catalog, momentum_confirm.config.SERIES 经 PEP 562 惰性引用此处
# (禁止两侧各硬编码一份 (1,2,3,4,5) 双权威漂移).
MC_SERIES: tuple[int, ...] = tuple(
    sorted(
        spec.series
        for spec in ACCOUNT_CATALOG
        if spec.family == FAMILY_MC and spec.series is not None
    )
)

# 账户关系证据（对倒检测前置，2026-09-07 用户裁决「扩 ACCOUNT_CATALOG 加
# related_accounts 列」落地形态）：RELATED_ACCOUNT_GROUPS = 同管理人/同策略
# 指挥的账户组，每组只登记一次（组表形态而非每账户 N×(N-1) 互列——单一权威
# 防双写漂移）。消费方 = risk/wash_trading 判定的证据源（跨账户反向成交对
# 有关系证据才可定性对倒，无证据只留观察级痕迹）。登记流程与字段语义权威
# 见 docs/对倒检测_账户关系证据_SPEC_20260907.md；新增组须 PR 评审。
RELATED_ACCOUNT_GROUPS: tuple[tuple[str, ...], ...] = (
    # 动能确认五户：同策略家族、同管理人、各自独立 TradingNode —— 跨户对倒
    # 风险形态的标准样本
    ("SIM-MC-001", "SIM-MC-002", "SIM-MC-003", "SIM-MC-004", "SIM-MC-005"),
    # 退潮分歧两户：同策略家族（引擎户 + 逐分钟纸面回放户）
    ("SIM-EBB-001", "SIM-EBB-MIN-001"),
)


def related_accounts(account_id: str) -> frozenset[str]:
    """账户的关系账户全集（对称闭包：同组成员互为关系账户；无组=空集）.

    G1 只读登记口径：未登记进任何组的账户（如 PAPER-PF-001）返回空集 ——
    对倒检测据此把跨账户对降级为观察级，不误伤正常对手方交易。
    """
    for group in RELATED_ACCOUNT_GROUPS:
        if account_id in group:
            return frozenset(a for a in group if a != account_id)
    return frozenset()


def accounts_related(account_a: str, account_b: str) -> bool:
    """两账户是否具备关系证据（对倒定性的必要条件之一）."""
    return account_b in related_accounts(account_a)


def mc_account_id(k: int) -> str:
    """系列 k 的 MC 仿真账户标识 (反查 ACCOUNT_CATALOG, 债-04b 硬编码收敛).

    系列不在 catalog 即 ValueError (fail-closed, 防账户留痕错配)。
    """
    for spec in ACCOUNT_CATALOG:
        if spec.family == FAMILY_MC and spec.series == k:
            return spec.account_id
    raise ValueError(f"ACCOUNT_CATALOG 无 {FAMILY_MC} 系列 {k} 账户")


def family_account_id(family: str, *, scope: str | None = None) -> str:
    """按家族 (+可选 scope) 反查唯一账户标识 (债-04b 硬编码收敛).

    命中非唯一即 ValueError (fail-closed, 防账户留痕错配)。
    """
    hits = [
        spec.account_id
        for spec in ACCOUNT_CATALOG
        if spec.family == family and (scope is None or spec.scope == scope)
    ]
    if len(hits) != 1:
        raise ValueError(
            f"ACCOUNT_CATALOG family={family!r} scope={scope!r} 命中 {len(hits)} 户, 期望唯一"
        )
    return hits[0]


# momentum_confirm 导入刻意放在 ACCOUNT_CATALOG / MC_SERIES 之后:
# momentum_confirm.config 的 SERIES 经 PEP 562 惰性反查本模块 MC_SERIES,
# 本模块尚未定义 MC_SERIES 时被 config 反向 import 会 ImportError
# (部分初始化模块) —— 下移导入打破该循环 (债-04a)。
from my_trader_pkg.intel.momentum_confirm.config import McConfig
from my_trader_pkg.intel.momentum_confirm.report import load_account_ledgers, summarize_account


def _load_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    payload: Any = None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.warning("读取失败 %s: %s", path, exc)
    return payload if isinstance(payload, dict) else None


def _as_float(v: Any) -> float | None:
    if v is None or v == "":
        return None
    out: float | None = None
    try:
        out = float(v)
    except (TypeError, ValueError) as exc:
        logger.debug("浮点字段解析失败: %r (%s)", v, exc)
        pass
    return out if out is not None and math.isfinite(out) else None


def _float_or(v: Any, default: float) -> float:
    parsed = _as_float(v)
    return default if parsed is None else parsed


def _int_or(v: Any, default: int) -> int:
    parsed = _as_int(v)
    return default if parsed is None else parsed


def _as_int(v: Any) -> int | None:
    if v is None or v == "":
        return None
    out: int | None = None
    try:
        return int(v)
    except (TypeError, ValueError, OverflowError) as exc:
        logger.debug("整数��段解析失败: %r (%s)", v, exc)
        pass
    return out


def _base_row(spec: AccountSpec, *, initial_cash: float) -> dict[str, Any]:
    return {
        "id": spec.account_id,
        "family": spec.family,
        "family_label": FAMILY_LABELS[spec.family],
        "name": spec.name,
        "buy_window": spec.buy_window or None,
        "series": spec.series,
        "initial_cash": initial_cash,
        "cash": None,
        "nav": None,
        "pnl": None,
        "pnl_pct": None,
        "positions_n": 0,
        "fills_n": 0,
        "status": STATUS_IDLE,
        "engine_alive": False,
        "source": None,
        "note": "",
        "positions": [],
    }


def _engine_alive(check: Any) -> bool:
    """进程探活失败不当运行, 也不阻断整份快照."""
    alive = False
    try:
        alive = bool(check())
    except Exception as exc:
        logger.debug("engine_alive 探测失败: %s", exc)
    return alive


def _mc_alive(mc_cfg: McConfig, k: int) -> bool:
    from my_trader_pkg.intel.momentum_confirm.launcher import pid_alive, pid_file

    pf = pid_file(mc_cfg, k)
    return pf.exists() and _engine_alive(lambda: pid_alive(pf))


def _ebb_alive(cfg: IntelConfig) -> bool:
    from my_trader_pkg.intel.ebb.launcher import pid_alive, pid_file

    pf = pid_file(cfg)
    return pf.exists() and _engine_alive(lambda: pid_alive(pf))


def _status(*, alive: bool, launched: bool, has_snapshot: bool) -> str:
    if alive:
        return STATUS_RUNNING
    if launched or has_snapshot:
        return STATUS_STOPPED
    return STATUS_IDLE


def _collect_mc(
    spec: AccountSpec,
    mc_cfg: McConfig,
    today: _dt.date,
    report_by_id: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    row = _base_row(spec, initial_cash=float(mc_cfg.initial_cash))
    k = spec.series
    assert k is not None
    stamp = date_stamp(today)
    alive = _mc_alive(mc_cfg, k)
    launch = _load_json(mc_cfg.engine_dir_for(k) / f"launch_{stamp}.json")
    reported = report_by_id.get(spec.account_id)
    if reported:
        row.update(
            {
                "initial_cash": _float_or(reported.get("initial_cash"), row["initial_cash"]),
                "cash": _as_float(reported.get("cash_est")),
                "nav": _as_float(reported.get("nav")),
                "pnl": _as_float(reported.get("pnl")),
                "pnl_pct": _as_float(reported.get("pnl_pct")),
                "positions_n": len(reported.get("open_positions") or []),
                "fills_n": _int_or(reported.get("buys_today"), 0)
                + _int_or(reported.get("sells_today"), 0),
                "source": "daily_report",
                "positions": list(reported.get("open_positions") or []),
            }
        )
        if reported.get("missing_quote_n"):
            row["note"] = f"其中 {reported['missing_quote_n']} 只无行情, 已按成本价估值"
    else:
        ledgers = load_account_ledgers(mc_cfg, k)
        if ledgers:
            # 盘中无 xtdata: summarize_account 缺价按成本兜底 (与日报同函数)
            summary = summarize_account(mc_cfg, k, ledgers, {}, stamp)
            row.update(
                {
                    "cash": _as_float(summary.get("cash_est")),
                    "nav": _as_float(summary.get("nav")),
                    "pnl": _as_float(summary.get("pnl")),
                    "pnl_pct": _as_float(summary.get("pnl_pct")),
                    "positions_n": len(summary.get("open_positions") or []),
                    "fills_n": _int_or(summary.get("buys_today"), 0)
                    + _int_or(summary.get("sells_today"), 0),
                    "source": "ledger",
                    "positions": list(summary.get("open_positions") or []),
                }
            )
            if summary.get("missing_quote_n"):
                row["note"] = (
                    f"盘中按成本估值 (缺行情 {summary['missing_quote_n']} 只); 15:10 日报后改收盘价"
                )
    row["engine_alive"] = alive
    row["status"] = _status(
        alive=alive,
        launched=launch is not None,
        has_snapshot=bool(reported or row["source"]),
    )
    if launch and not row["note"]:
        row["note"] = f"引擎 pid={launch.get('pid')}"
    return row


def _collect_ebb(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    row = _base_row(spec, initial_cash=float(cfg.ebb_paper_initial_cash))
    stamp = date_stamp(today)
    launch = _load_json(cfg.ebb_dir / "engine" / f"launch_{stamp}.json")
    alive = _ebb_alive(cfg)
    fills_n = 0
    try:
        from my_trader_pkg.intel.ebb.reconcile import scan_audit_fills

        fills_n = len(scan_audit_fills(cfg, today))
    except Exception as exc:
        logger.debug("ebb 成交行扫描失败: %s", exc)
    if launch:
        row["initial_cash"] = _float_or(launch.get("initial_cash"), row["initial_cash"])
        row["source"] = "launch_meta"
        row["note"] = (
            "NT Sandbox 内存组合无独立账本, 不编造 NAV; "
            f"策略 {launch.get('strategies') or cfg.ebb_strategies}"
        )
    else:
        row["note"] = "当日未拉起 (空池合法或窗口外)"
    row["fills_n"] = fills_n
    row["engine_alive"] = alive
    row["status"] = _status(alive=alive, launched=launch is not None, has_snapshot=False)
    return row


def _norm_minute_positions(raw: Any) -> list[dict[str, Any]]:
    """PaperLedger 持仓 {code: {strategy: shares}} → 展示行 (qty 汇总)."""
    if not isinstance(raw, dict):
        return []
    out: list[dict[str, Any]] = []
    for code, per in raw.items():
        qty = 0
        if isinstance(per, dict):
            for v in per.values():
                qty += _int_or(v, 0) or 0
        out.append({"code": str(code), "qty": qty})
    return out


def _collect_ebb_min(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    """逐分钟纸面账本户 (SIM-EBB-MIN-001): 只读 minute_loop 落盘, 不编造 NAV.

    PaperLedger 纯回放无 NT 组合, 资金口径诚实披露 (cash 即账本现金);
    ``total_cost`` 不是市值/净值, 禁止当 NAV 上报.
    """
    row = _base_row(spec, initial_cash=float(cfg.ebb_paper_initial_cash))
    payload = _load_json(cfg.ebb_dir / f"minute_loop_{date_stamp(today)}.json")
    if payload:
        final = payload.get("final") or {}
        positions = _norm_minute_positions(final.get("positions"))
        row.update(
            {
                "cash": _as_float(final.get("cash_remaining")),
                "positions_n": len(positions),
                "fills_n": _int_or(final.get("fills_n"), 0),
                "source": "minute_loop",
                "positions": positions,
                "note": "逐分钟纸面账本回放 (PaperLedger, 非引擎户, 不编造 NAV)",
            }
        )
    else:
        row["note"] = "当日无逐分钟回放产物"
    row["status"] = _status(alive=False, launched=False, has_snapshot=payload is not None)
    return row


def _norm_paper_positions(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list):
        return []
    out: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        code = str(item.get("instrument_id") or item.get("code") or "")
        if not code:
            continue
        qty = _as_float(item.get("quantity") if "quantity" in item else item.get("qty"))
        raw_unreal = item["unrealized_pnl"] if "unrealized_pnl" in item else item.get("unrealized")
        out.append(
            {
                "code": code,
                "qty": int(qty) if qty is not None else None,
                "avg_px": _as_float(item.get("avg_px")),
                "unrealized": _as_float(raw_unreal),
            }
        )
    return out


def _paper_report_capital(payload: dict[str, Any]) -> float | None:
    """PF/LT多所报告只接受明确参与范围内的合计本金（元）。"""
    total = payload.get("initial_total_cash")
    venues = payload.get("participating_venues")
    if (
        isinstance(total, bool)
        or not isinstance(venues, list)
        or not venues
        or any(not isinstance(venue, str) or venue not in {"SH", "SZ", "BJ"} for venue in venues)
        or len(set(venues)) != len(venues)
    ):
        return None
    parsed: float | None = None
    try:
        parsed = _as_float(total)
    except OverflowError as exc:
        logger.debug("总额溢出，跳过该值: %r (%s)", total, exc)
        pass
    return parsed if parsed is not None and parsed > 0 else None


def _collect_paper(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    row = _base_row(spec, initial_cash=PAPER_SIM_INITIAL_CASH)
    stamp = date_stamp(today)
    payload = _load_json(cfg.data_dir / "paper_portfolio" / f"paper_{stamp}.json")
    heartbeat = _load_json(cfg.heartbeat_dir / "paper_portfolio.json")
    heartbeat_today: dict[str, Any] | None = None
    if isinstance(heartbeat, dict) and str(heartbeat.get("date", "")).replace("-", "") == stamp:
        heartbeat_today = heartbeat
    hb_running = (
        heartbeat_today is not None and str(heartbeat_today.get("status") or "") == "running"
    )
    if payload:
        initial = _paper_report_capital(payload)
        positions = _norm_paper_positions(payload.get("positions"))
        row.update(
            {
                "initial_cash": initial,
                "cash": _as_float(payload.get("account_free")),
                "nav": _as_float(payload.get("account_total")),
                "pnl": None,
                "positions_n": _int_or(payload.get("positions_n"), len(positions)),
                "fills_n": _int_or(payload.get("fills_n"), 0),
                "source": "paper_snapshot",
                "positions": positions,
                "note": str(payload.get("note") or payload.get("status") or ""),
            }
        )
        nav = row["nav"]
        if nav is not None and initial:
            row["pnl"] = nav - initial
            row["pnl_pct"] = round((nav / initial - 1.0) * 100.0, 2)
        if initial is None:
            row["note"] = f"{row['note']}; 合计本金/收益 Unknown：缺少有效参与范围与合计本金".strip(
                "; "
            )
    row["engine_alive"] = hb_running
    row["status"] = _status(
        alive=hb_running,
        launched=False,
        has_snapshot=payload is not None,
    )
    if heartbeat_today is not None and not payload:
        row["note"] = str(heartbeat_today.get("note") or heartbeat_today.get("status") or "")
        if heartbeat_today.get("positions_n") is not None:
            row["positions_n"] = _int_or(heartbeat_today.get("positions_n"), 0)
        row["initial_cash"] = None
        row["pnl"] = None
        row["note"] = f"{row['note']}; 合计本金/收益 Unknown：心跳缺少参与范围与合计本金".strip(
            "; "
        )
        row["source"] = "heartbeat"
    return row


def _collect_ms(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    """中短线仿真户 (SIM-MS-001/002): P1 仅预登记、P4 才启用 (SPEC 20260909 §14#2).

    启用前无账本/引擎产物, 诚实 idle 不编造 NAV (同 ebb「不编造」纪律);
    P4 启用时再按 momentum_confirm 模式接 launcher/watchdog 采集分派。
    """
    row = _base_row(spec, initial_cash=PAPER_SIM_INITIAL_CASH)
    row["note"] = "预登记未启用 (P4 启用, 复用 momentum_confirm 物理隔离模式)"
    row["status"] = STATUS_IDLE
    return row


def _collect_st(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    """短线池仿真户 (SIM-ST-001): P5 登记不启用 (SPEC 20260909 v1.1 §14-1 裁决).

    研究域只读起步, 启用前无账本/引擎产物, 诚实 idle 不编造 NAV (同 ms 预登记
    纪律); paper 仿真 ≥1 季度后升格 D1/人工上游参考, 启用走 P5 paper 调度时再按
    momentum_confirm 模式接采集分派。**不得**走 _collect_ebb_min —— 后者读 ebb
    逐分钟落盘, 会把 ebb 家族数据串到本户 (2026-09-10 独立审计修复)。
    """
    row = _base_row(spec, initial_cash=PAPER_SIM_INITIAL_CASH)
    row["note"] = "预登记未启用 (P5 paper 调度启用; 研究域只读起步, §14-1 裁决)"
    row["status"] = STATUS_IDLE
    return row


def _collect_lt(spec: AccountSpec, cfg: IntelConfig, today: _dt.date) -> dict[str, Any]:
    """长线池仿真户 (SIM-LT-001): 只读自身 lt 泳道账本 (B3a REQ-L-018).

    与 PAPER-PF-001 同产品形状 (``run_paper_portfolio`` 日报), 但**取数路径按 spec
    分化** —— 读 ``ledger_dir`` 所指 lt 泳道目录, 不读 ``data/intel/paper_portfolio``
    (2026-09-10 ST/eBB 串账本教训: 单户采集器按常量路径取数必串户); 资金基准 = 日报
    自述 ``initial_total_cash`` 与参与交易所范围，缺产物时诚实
    idle 不编造 NAV。心跳取泳道专属 ``paper_lt.json`` (与 pf 泳道分开防互覆)。
    """
    from my_trader_pkg.intel.config import IntelConfig as _IntelConfig

    lt_cfg = _IntelConfig.from_env()
    row = _base_row(spec, initial_cash=float(lt_cfg.lt_paper_cash))
    stamp = date_stamp(today)
    # ledger_dir 口径 = 相对 <data 根>/intel (注册表事实投影): 取末段拼 cfg.lt_dir,
    # 与 run_paper_portfolio.lane_report_dir 同源 (钉子测试机械对账)
    report_dir = cfg.lt_dir / Path(spec.ledger_dir).name
    payload = _load_json(report_dir / f"paper_{stamp}.json")
    heartbeat = _load_json(cfg.heartbeat_dir / "paper_lt.json")
    heartbeat_today: dict[str, Any] | None = None
    if isinstance(heartbeat, dict) and str(heartbeat.get("date", "")).replace("-", "") == stamp:
        heartbeat_today = heartbeat
    hb_running = (
        heartbeat_today is not None and str(heartbeat_today.get("status") or "") == "running"
    )
    if payload:
        initial = _paper_report_capital(payload)
        positions = _norm_paper_positions(payload.get("positions"))
        row.update(
            {
                "initial_cash": initial,
                "cash": _as_float(payload.get("account_free")),
                "nav": _as_float(payload.get("account_total")),
                "pnl": None,
                "positions_n": _int_or(payload.get("positions_n"), len(positions)),
                "fills_n": _int_or(payload.get("fills_n"), 0),
                "source": "lt_paper_snapshot",
                "positions": positions,
                "note": str(payload.get("note") or payload.get("status") or ""),
            }
        )
        nav = row["nav"]
        if nav is not None and initial:
            row["pnl"] = nav - initial
            row["pnl_pct"] = round((nav / initial - 1.0) * 100.0, 2)
        if initial is None:
            row["note"] = f"{row['note']}; 合计本金/收益 Unknown：缺少有效参与范围与合计本金".strip(
                "; "
            )
        # 跨日语义留痕: 宇宙快照日期/有效期 + 延续持仓 (report 块存在才披露)
        asof = payload.get("universe_asof")
        if asof:
            row["note"] = f"{row['note']}; 宇宙快照 asof={asof}".strip("; ")
        carry = payload.get("carryover") or {}
        if isinstance(carry, dict) and carry.get("positions_n"):
            row["note"] = (
                f"{row['note']}; 跨日延续 {carry['positions_n']} 只 "
                f"(已退出宇宙 {carry.get('exited_n', 0)} 只)"
            ).strip("; ")
    row["engine_alive"] = hb_running
    row["status"] = _status(alive=hb_running, launched=False, has_snapshot=payload is not None)
    if heartbeat_today is not None and not payload:
        row["note"] = str(heartbeat_today.get("note") or heartbeat_today.get("status") or "")
        if heartbeat_today.get("positions_n") is not None:
            row["positions_n"] = _int_or(heartbeat_today.get("positions_n"), 0)
        row["initial_cash"] = None
        row["pnl"] = None
        row["note"] = f"{row['note']}; 合计本金/收益 Unknown：心跳缺少参与范围与合计本金".strip(
            "; "
        )
        row["source"] = "heartbeat"
    if not row["source"]:
        row["note"] = "当日无 lt paper 产物 (泳道未跑或未接线调度)"
    return row


def collect_nt_sim_accounts(
    today: _dt.date | None = None,
    *,
    intel_cfg: IntelConfig | None = None,
    mc_cfg: McConfig | None = None,
) -> dict[str, Any]:
    """聚合全部登记户只读快照 (户数 = ``len(ACCOUNT_CATALOG)``). ``today`` 缺省 = 上海日历日."""
    day = business_day(today, now=None if today is not None else now_cn())
    intel = intel_cfg or IntelConfig.from_env()
    mc = mc_cfg or McConfig.from_env()
    stamp = date_stamp(day)
    report = _load_json(mc.reports_dir / f"summary_{stamp}.json")
    report_by_id: dict[str, dict[str, Any]] = {}
    if report:
        for acc in report.get("accounts") or []:
            if isinstance(acc, dict) and acc.get("account"):
                report_by_id[str(acc["account"])] = acc

    accounts: list[dict[str, Any]] = []
    for spec in ACCOUNT_CATALOG:
        # 家族优先分派 (2026-09-10 独立审计修复): paper_ledger 不再是「ebb 逐分钟户」
        # 专属 —— SIM-ST-001 同为 paper_ledger 但属 st 家族, 旧「scope 优先」会把它
        # 误路由到 _collect_ebb_min (读 ebb minute_loop 落盘, 跨家族串户/串数据)。
        if spec.family == FAMILY_MC:
            accounts.append(_collect_mc(spec, mc, day, report_by_id))
        elif spec.family == FAMILY_EBB:
            # ebb 两户: 引擎户走 launch_meta, 逐分钟纸面户 (paper_ledger) 走 minute_loop。
            # 载体**显式枚举 + 未知值 raise**: 裸 else 会让 scope 拼错/新增取值静默
            # 落进 engine 户采集函数, 显示 SIM-EBB-001 的 launch 元数据 (同族串账本,
            # 2026-09-10 独立审计注入复现)。
            if spec.scope == "paper_ledger":
                accounts.append(_collect_ebb_min(spec, intel, day))
            elif spec.scope == "engine":
                accounts.append(_collect_ebb(spec, intel, day))
            else:
                raise ValueError(f"未知载体 scope: {spec.scope!r} ({spec.account_id})")
        elif spec.family == FAMILY_PAPER:
            accounts.append(_collect_paper(spec, intel, day))
        elif spec.family == FAMILY_MS:
            accounts.append(_collect_ms(spec, intel, day))
        elif spec.family == FAMILY_ST:
            accounts.append(_collect_st(spec, intel, day))
        elif spec.family == FAMILY_LT:
            accounts.append(_collect_lt(spec, intel, day))
        else:
            raise ValueError(f"未知仿真家族: {spec.family!r}")

    with_nav = [a for a in accounts if a.get("nav") is not None]
    with_pnl = [a for a in accounts if a.get("pnl") is not None]
    totals = {
        "accounts_n": len(accounts),
        "with_data_n": sum(1 for a in accounts if a.get("source")),
        "alive_n": sum(1 for a in accounts if a.get("engine_alive")),
        "nav": round(sum(float(a["nav"]) for a in with_nav), 2) if with_nav else None,
        "pnl": round(sum(float(a["pnl"]) for a in with_pnl), 2) if with_pnl else None,
        "positions_n": sum(int(a.get("positions_n") or 0) for a in accounts),
    }
    return {
        "date": stamp,
        "as_of": now_cn().isoformat(timespec="seconds"),
        "accounts": accounts,
        "totals": totals,
        "note": f"只读落盘聚合; {len(ACCOUNT_CATALOG)} 户, 非主引擎 IPC 账户",
    }


def fill_row(
    *,
    ts: str,
    code: str,
    side: str,
    qty: Any,
    px: Any,
    trade_id: str = "",
    fee: Any = None,
    amount: Any = None,
    note: str = "",
) -> dict[str, Any]:
    """归一化一条成交明细 (各家族字段名不同, 展示列必须同形)."""
    qty_f = _as_float(qty)
    px_f = _as_float(px)
    amount_f = _as_float(amount)
    if amount_f is None and qty_f is not None and px_f is not None:
        amount_f = round(qty_f * px_f, 2)
    return {
        "ts": ts,
        "code": code,
        "side": side,
        "qty": int(qty_f) if qty_f is not None else None,
        "price": px_f,
        "amount": amount_f,
        "fee": _as_float(fee),
        "trade_id": trade_id,
        "note": note,
    }


def _mc_fills(spec: AccountSpec, mc_cfg: McConfig, stamp: str) -> tuple[list[dict[str, Any]], str]:
    """动能确认户逐笔成交: 读该系列账本 JSON 的 buys/sells 数组 (当日切片).

    账本 ``date`` 字段是 ``YYYYMMDD`` 无分隔形态, 与展示日期戳同口径直接比较。
    ``virtual`` 卖出是引擎重启时的虚拟冲销 (非真成交), 保留但按 note 标注 ——
    抹掉会让「账面为何有此笔」无从解释 (诚实披露优先于观感整洁)。
    """
    assert spec.series is not None
    rows: list[dict[str, Any]] = []
    for ledger in load_account_ledgers(mc_cfg, spec.series):
        code = str(ledger.get("code") or "")
        for side, key in (("BUY", "buys"), ("SELL", "sells")):
            for f in ledger.get(key) or []:
                if not isinstance(f, dict) or str(f.get("date") or "") != stamp:
                    continue
                rows.append(
                    fill_row(
                        ts=f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}",
                        code=code,
                        side=side,
                        qty=f.get("qty"),
                        px=f.get("px"),
                        trade_id=str(f.get("trade_id") or ""),
                        fee=f.get("fees"),
                        note=str(f.get("reason") or ("virtual" if f.get("virtual") else "")),
                    )
                )
    rows.sort(key=lambda r: (r["ts"], r["code"], r["side"]))
    return rows, "ledger"


def _journal_fills(state_db: Path, day: _dt.date) -> tuple[list[dict[str, Any]], str]:
    """NT journal ``trades`` 表当日成交 (纸面泳道 pf / lt).

    走**自带只读连接 + 显式库路径**, 不碰 ``get_daily_journal()`` 进程级单例 ——
    后者按 ``MT_STATE_DB`` 绑定一条泳道, 进程内切库会串户 (A-2③ 同款纪律:
    每进程只处理一条泳道), 而本函数要在一次请求里给出多户明细。
    """
    import sqlite3

    if not state_db.exists():
        return [], ""
    lo = int(_dt.datetime(day.year, day.month, day.day, tzinfo=CN_TZ).timestamp() * 1_000_000_000)
    hi = lo + 86_400 * 1_000_000_000
    try:
        con = sqlite3.connect(f"file:{state_db}?mode=ro", uri=True)
    except sqlite3.Error as exc:
        logger.warning("journal 只读打开失败 %s: %s", state_db, exc)
        return [], ""
    try:
        cur = con.execute(
            "SELECT trade_id, instrument_id, side, price, quantity, amount, "
            "commission, ts_event FROM trades WHERE ts_event >= ? AND ts_event < ? "
            "ORDER BY ts_event",
            (lo, hi),
        )
        rows = [
            fill_row(
                ts=_dt.datetime.fromtimestamp(int(ts) / 1e9, CN_TZ).isoformat(timespec="seconds")
                if ts
                else "",
                code=str(code or ""),
                side=str(side or "").upper(),
                qty=qty,
                px=px,
                amount=amount,
                fee=fee,
                trade_id=str(tid or ""),
            )
            for tid, code, side, px, qty, amount, fee, ts in cur.fetchall()
        ]
    except sqlite3.Error as exc:
        logger.warning("journal trades 查询失败 %s: %s", state_db, exc)
        return [], ""
    finally:
        con.close()
    return rows, "journal"


def collect_nt_sim_fills(
    account_id: str,
    today: _dt.date | None = None,
    *,
    intel_cfg: IntelConfig | None = None,
    mc_cfg: McConfig | None = None,
) -> dict[str, Any]:
    """单户当日逐笔成交明细 (前端展开行消费). 无明细即诚实空表 + 原因, 不编造.

    分派纪律与 ``collect_nt_sim_accounts`` 同源 (按 family/scope 显式枚举, 未知
    载体 raise): 结构化账本 (MC ledger / NT journal trades) 才给逐笔; 逐分钟
    纸面回放户与未启用户只有汇总口径, 明细列**诚实留白并说明** —— 用汇总数假装
    逐笔会让前端把「当日成交 N 笔」误读成可核查的明细。

    ``account_id`` 不在 ``ACCOUNT_CATALOG`` 即 ValueError (fail-closed, 防错户取数)。
    """
    day = business_day(today, now=None if today is not None else now_cn())
    stamp = date_stamp(day)
    intel = intel_cfg or IntelConfig.from_env()
    mc = mc_cfg or McConfig.from_env()
    spec = next((s for s in ACCOUNT_CATALOG if s.account_id == account_id), None)
    if spec is None:
        raise ValueError(f"ACCOUNT_CATALOG 无账户 {account_id!r}")

    fills: list[dict[str, Any]] = []
    source = ""
    note = ""
    if spec.family == FAMILY_MC:
        fills, source = _mc_fills(spec, mc, stamp)
    elif spec.family in (FAMILY_PAPER, FAMILY_LT):
        fills, source = _journal_fills(intel.data_dir.parent / spec.state_db, day)
        if not source:
            note = f"journal 库不可读或缺 trades 表 ({spec.state_db})"
    elif spec.family == FAMILY_EBB:
        note = (
            "ebb 引擎户无独立账本 (reconcile v1 诚实标注), 逐分钟户为 PaperLedger 回放"
            " —— 两户均无逐笔明细口径, 以户汇总为准"
        )
    elif spec.family in (FAMILY_MS, FAMILY_ST):
        note = "预登记未启用, 无成交明细"
    else:
        raise ValueError(f"未知仿真家族: {spec.family!r}")

    return {
        "date": stamp,
        "as_of": now_cn().isoformat(timespec="seconds"),
        "account_id": spec.account_id,
        "family": spec.family,
        "family_label": FAMILY_LABELS[spec.family],
        "source": source or None,
        "fills": fills,
        "fills_n": len(fills),
        "note": note,
    }


__all__ = [
    "ACCOUNT_CATALOG",
    "FAMILY_EBB",
    "FAMILY_LABELS",
    "FAMILY_LT",
    "FAMILY_MC",
    "FAMILY_MS",
    "FAMILY_PAPER",
    "FAMILY_ST",
    "MC_SERIES",
    "RELATED_ACCOUNT_GROUPS",
    "STATUS_IDLE",
    "STATUS_RUNNING",
    "STATUS_STOPPED",
    "AccountSpec",
    "accounts_related",
    "collect_nt_sim_accounts",
    "collect_nt_sim_fills",
    "family_account_id",
    "mc_account_id",
    "related_accounts",
]
