"""R2-02 · paper 仿真账户跨日恢复 —— 账本恢复快照计算层（T01）.

设计依据：``docs/R2-02_paper跨日恢复方案设计_20260918.md`` §3.3 / §7 T01。

本模块是**纯函数层**：只读 carryover 账本（``DailyTradeJournal``）做聚合计算，
仅复用 NT 合约金额计算、不起引擎、不写 journal —— 供启动期装配（T03）
与测试直接调用（保持 AI/Web 层可校验）。

口径（与 ``run_paper_portfolio`` 各 journal 消费方同源同 journal）：

- 持仓：``open_qty = Σbuy_qty − Σsell_qty``（>0 才算未平）；成本基价 ``avg_px``
  按 ``replay_open_costs`` 成交时序重放计算（NT ``Position.apply`` 语义，
  **不含费**）—— 清仓重开重置为成交价、持仓中买入移动加权、卖出不动成本。
  2026-10-15 修正：原 ``Σ(buy_qty×px) / Σbuy_qty`` 累计买入均价与 NT 不停机
  剩余持仓成本是**不同指标**（取证: BUY100@10 → SELL100@12 → BUY100@30:
  旧口径 20, NT 30）。``replay_open_costs`` 是当前持仓成本的**唯一权威入口**，
  ``run_paper_portfolio`` 各消费者复用，禁再写累计均价版公式；
- 现金：**每 venue 独立** ``= initial_cash + Σsell_amount − Σbuy_amount − Σcommission``
  （commission 含印花税，journal 现口径；D1 拍板：不收敛单池，日报总现金 = 三户之和）；
- **恢复真相 = 全量 journal**（不按「今日之前」切分）→ 盘中重启天然幂等。

fail-closed（D4 拍板：整次降级，不搞「大部分连续」）：账本不可读、现金推导为负、
或任一行/任一标的数据非法 → ``status=UNAVAILABLE`` + 具体 ``reason``，调用方走
§3.6 兜底分支（空启动 + gap 留痕），**绝不**部分恢复。
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import math
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

logger = logging.getLogger("paper.restore")

#: 恢复快照状态词表（结构化降级词表子集，禁自造新词）。
STATUS_READY = "READY"
STATUS_EMPTY = "EMPTY"
STATUS_UNAVAILABLE = "UNAVAILABLE"

#: paper 侧固定三所 —— 与 ``node_builder.PAPER_SIDECAR_VENUES`` 对齐（AN-02 拼写）。
RESTORE_VENUES: tuple[str, ...] = ("SH", "SZ", "BJ")

#: manifest 文件名模板（遵守账本 ``<名>_YYYYMMDD.json`` 命名纪律）。
MANIFEST_PREFIX = "restore_"

#: A 股合成 instrument 价格精度，仅用于恢复后持仓成本比对。
#: NT 2.0.0rc8 对账成交保留 avg_px_open 精度；现金预加不能先落到 tick 档。
_A_SHARE_PRICE_PRECISION = 2


@dataclass(frozen=True)
class OpenCostState:
    """单标的时序重放结果（NT ``Position.apply`` 成本基价语义）。

    ``avg_px``（剩余持仓 NT 成本基价）与 ``cumulative_avg_px``（历史累计
    买入均价）是**不同指标**：前者供恢复/当前持仓字段，后者只是历史统计，
    仅作病态序列不可靠重建时的展示兜底。
    """

    #: 净持仓量（买 − 卖，可为负 = 超卖翻空）
    open_qty: float
    #: NT 语义成本基价；仅 ``rebuildable=True`` 时可作当前持仓成本使用
    avg_px: float
    #: 历史累计买入均价 ``Σ(buy_qty×px) / Σbuy_qty``（病态序列展示兜底口径）
    cumulative_avg_px: float
    #: 是否可按 NT 语义可靠重建（出现任何翻空成交即 False）
    rebuildable: bool


@dataclass(frozen=True)
class RestorePosition:
    """单标的恢复持仓（账本净仓口径）。"""

    instrument_id: str
    venue: str
    open_qty: float
    avg_px: float
    in_universe: bool = True
    exited: bool = False


@dataclass(frozen=True)
class RestoreSnapshot:
    """启动期恢复快照：持仓清单 + 逐 venue 期初现金 + 幂等锚（ledger_hash）."""

    lane: str
    account_id: str
    as_of_date: str
    initial_cash: float
    #: 账本真实现金（日报/心跳口径，D1：三户之和）
    venue_cash_cny: dict[str, float] = field(default_factory=dict)
    #: 供 NT ``starting_balances`` 覆写的金额 = 账本现金 + 恢复持仓成本。
    #:
    #: **为何要加成本**（2026-09-19 E2E 实测发现，设计文档未预见）：NT 启动对账
    #: 合成的是**一次 FILLED 成交**（BUY ``open_qty`` @ ``avg_px_open``），执行引擎
    #: 会据此从账户扣减成交额；而账本现金**已经**含这笔买入支出 ⇒ 直接把账本现金
    #: 当 ``starting_balances`` 会**双重扣减**（实测差 6000.00 = 600×10.00）。
    #: 故装配值须预加持仓成本，对账扣减后恰等于账本现金。
    #:
    #: **成本按实际合约逐笔计算**：NT 2.0.0rc8 对账成交保留报告的均价精度，
    #: 例如 200 股 × 2.675 元扣 535 元，不能先将均价落到 2.68 元再扣 536 元。
    #: 原生对账扣款保留 Money 固定精度（1 股 × 2.685 元仍扣 2.685 元），
    #: 用 Money.from_decimal_exact 对齐精度后累计，禁止先舍入到分或 tick。
    #: 内存与 Node 装配始终保留 Decimal；manifest 同字段序列化为十进制金额字符串。
    venue_starting_balances: dict[str, Decimal] = field(default_factory=dict)
    positions: list[RestorePosition] = field(default_factory=list)
    ledger_hash: str = ""
    status: str = STATUS_EMPTY
    reason: str = ""
    participation_schema_version: int | None = None
    journal_id: str | None = None
    initial_total_cash: float | None = None
    newly_initialized: list[str] = field(default_factory=list)

    @property
    def restorable(self) -> bool:
        """是否可执行恢复（READY 才装配可恢复客户端）。"""
        return self.status == STATUS_READY


def _instrument_str(instrument_id: Any) -> str:
    """NT ``InstrumentId`` / 字符串 → 原始代码串（不增删后缀）。"""
    if instrument_id is None:
        return ""
    value = getattr(instrument_id, "value", instrument_id)
    return str(value).strip()


def venue_of(instrument_id: Any) -> str:
    """标的 → A 股 venue（SH/SZ/BJ）；无法无歧义判定返回空串（fail-close）。

    复用 ``adapters.common.code_resolver.resolve_xt_code`` 的同源代码段知识
    （禁再抄一份「6→SH 否则 SZ」）。已带 ``.SH/.SZ/.BJ`` 后缀者直接透传。
    """
    raw = _instrument_str(instrument_id)
    if not raw:
        return ""
    # 延迟 import：本模块是「纯函数层」，但 venue 知识必须来自唯一权威源
    from my_trader_pkg.adapters.common.code_resolver import resolve_xt_code

    resolved = resolve_xt_code(raw)
    for venue in RESTORE_VENUES:
        if resolved.endswith(f".{venue}"):
            return venue
    return ""


def quantize_restore_price(instrument_id: str, value: float) -> float:
    """复用实际A股官方合约的make_price，不以Python round猜NT tick舍入。

    合成合约构造器在 xtquant 通道启用时会给同一代码段**双注册**一份
    `.XTQUANT` venue 合约（见 ``_build_a_share_synthetic_instruments``），
    因此不能用「返回条数恰为 1」判可用 —— 一律按请求的 instrument_id 精确
    取对应合约；取不到（非 A 股 / 无法解析）才 fail-closed 抛错。
    """
    from decimal import Decimal
    from my_trader_pkg.run_hft_engine import _build_a_share_synthetic_instruments

    built = _build_a_share_synthetic_instruments([instrument_id], paper_real=True)
    wanted = _instrument_str(instrument_id)
    matched = [equity for iid, equity in built if str(iid) == wanted]
    if len(matched) != 1:
        raise ValueError(f"恢复合约不可用: {instrument_id}")
    return float(matched[0].make_price(Decimal(str(value))))


def restore_position_cost_cny(position: RestorePosition) -> Decimal:
    """按报告股数和均价计算 CNY 扣款，保留 NT 原生 Money 的子分精度。"""
    from nautilus_trader.model import Currency, Money

    # 与 build_position_status_reports 同源：报告数量为整数股，均价保留快照精度。
    amount = Decimal(int(position.open_qty)) * Decimal(str(position.avg_px))
    return Money.from_decimal_exact(amount, Currency.from_str("CNY")).as_decimal()


def _amount_of(row: dict[str, Any], qty: float, px: float) -> float | None:
    """行成交金额：优先账本 ``amount``，缺失/非法时回退 ``qty×px``；两者都不可用 → None。"""
    raw = row.get("amount")
    try:
        amount = float(raw) if raw is not None else float("nan")
    except (TypeError, ValueError):
        amount = float("nan")
    if math.isfinite(amount) and amount > 0:
        return amount
    if math.isfinite(px) and px > 0:
        return qty * px
    return None


def _fee_of(row: dict[str, Any]) -> float | None:
    """行费用（佣金 + 印花税，journal 现口径）：非法 → None。"""
    raw = row.get("commission")
    try:
        fee = float(raw) if raw is not None else 0.0
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fee) or fee < 0:
        return None
    return fee


def _ledger_hash(rows: list[dict[str, Any]]) -> str:
    """账本幂等锚：对关键字段规范化后**排序**再 hash（行序无关）。"""
    keys = (
        "instrument_id",
        "side",
        "price",
        "quantity",
        "amount",
        "commission",
        "ts_event",
    )
    canon = sorted(
        json.dumps(
            {k: row.get(k) for k in keys},
            ensure_ascii=False,
            sort_keys=True,
            default=str,
            allow_nan=False,
        )
        for row in rows
    )
    return hashlib.sha256("\n".join(canon).encode("utf-8")).hexdigest()


def _positive_float(raw: Any) -> float | None:
    """有限正数 → float；缺失/非法/非正 → None（宽松脏行判定）。

    解析失败折叠为 NaN 后统一校验（与 ``_amount_of`` 同款 in-file 惯用式，
    不在 except 顶层返回字面量——fail_open_returns 棘轮口径）。
    """
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = float("nan")
    if math.isfinite(value) and value > 0:
        return value
    return None


def _replay_sort_key(row: dict[str, Any]) -> tuple[float, float]:
    """成交时序键 ``(ts_event, recorded_at)`` 升序。

    journal ``query_trades`` 返回 ``ORDER BY ts_event DESC`` 倒序（见
    ``eod_reconciliation``），重放前必须显式重排；``recorded_at`` 为账本写入
    时刻（wall 秒、亚秒分辨，真实源字段），与 ``ts_event`` 组合成稳定键。
    键分量缺失/非法按 0 兜底（旧账本行无 recorded_at 时仍可重放）。
    """

    def _num(raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            value = 0.0
        return value

    return (_num(row.get("ts_event")), _num(row.get("recorded_at")))


def replay_open_costs(rows: list[dict[str, Any]] | None) -> dict[str, OpenCostState]:
    """按成交时序重放账本行 → 每标的当前持仓数量与成本基价（**唯一权威入口**）。

    NT ``Position.apply`` 语义（1.231.0 ``model/position.pyx`` 实证）：

    - FLAT 后新 BUY：``avg_px_open`` 重置为成交价（清仓重开）；
    - LONG 中 BUY：移动加权 ``(qty×avg + last_qty×last_px) / (qty + last_qty)``；
    - LONG 中 SELL：``avg_px_open`` 不变（减仓不动成本基价）；
    - 任何翻空（超卖 / 从空仓卖出）及空头回补：NT 翻转后 ``avg_px_open``
      停留旧值、语义不可靠 → ``rebuildable=False``。严格消费方
      （``build_restore_snapshot``）按 D4 整次降级，宽松消费方回退
      ``cumulative_avg_px`` 并告警 —— **不编造成本**。

    行准入（宽松口径，与既有 journal 消费方脏行纪律一致）：数量非法跳过、
    方向非法跳过；BUY 价非法（成本不可知）→ 数量照记但置 ``rebuildable=False``。
    SELL 价不参与成本计算，不作准入条件。同键 ``(ts_event, recorded_at)``
    并列时按稳定排序保留输入相对行序（recorded_at 亚秒分辨，实际不可并列）。
    """
    per: dict[str, dict[str, Any]] = {}
    for row in sorted(rows or [], key=_replay_sort_key):
        qty = _positive_float(row.get("quantity"))
        if qty is None:
            continue
        side = str(row.get("side") or "").upper()
        if side not in ("BUY", "SELL"):
            continue
        iid = _instrument_str(row.get("instrument_id"))
        if not iid:
            continue
        st = per.setdefault(
            iid,
            {
                "open_qty": 0.0,
                "avg_px": 0.0,
                "buy_qty": 0.0,
                "buy_amount": 0.0,
                "rebuildable": True,
            },
        )
        if side == "BUY":
            px = _positive_float(row.get("price"))
            if px is None:
                # 量有效价非法：数量照记（宽松消费方旧口径），成本不可靠
                st["rebuildable"] = False
            elif st["open_qty"] < 0:
                # 空头回补（含翻回多头）→ NT 翻转语义不可靠
                st["rebuildable"] = False
            else:
                # FLAT/LONG 加权；open_qty==0 时旧均价权重为 0 → 自然重置为成交价
                st["avg_px"] = (st["avg_px"] * st["open_qty"] + px * qty) / (st["open_qty"] + qty)
            st["buy_qty"] += qty
            if px is not None:
                st["buy_amount"] += qty * px
            st["open_qty"] += qty
        else:
            if qty > st["open_qty"]:
                # 超卖/从空仓卖出 → 翻空，NT 翻转语义不可靠
                st["rebuildable"] = False
            # LONG 正常减仓：avg_px 不变
            st["open_qty"] -= qty
    return {
        iid: OpenCostState(
            open_qty=st["open_qty"],
            avg_px=st["avg_px"],
            cumulative_avg_px=(st["buy_amount"] / st["buy_qty"]) if st["buy_qty"] > 0 else 0.0,
            rebuildable=st["rebuildable"],
        )
        for iid, st in per.items()
    }


def build_restore_snapshot(
    date_str: str,
    *,
    lane: Any = None,
    journal: Any = None,
    initial_cash: float | None = None,
    universe: list[dict[str, Any]] | None = None,
    participation_scope: dict[str, Any] | None = None,
) -> RestoreSnapshot:
    """账本 → 恢复快照（纯计算，不写盘、不恢复）。

    ``universe`` 缺省 ``None`` 表示调用方未提供当期宇宙 —— 此时**不宣称任何标的
    已退出**（``in_universe=True, exited=False``），不臆造退出语义。
    """
    # 延迟 import：避免与 run_paper_portfolio（T03 将反向 import 本模块）形成环
    from my_trader_pkg.run_paper_portfolio import lane_initial_cash, resolve_lane

    active = resolve_lane(lane)
    if initial_cash is None:
        initial_cash = lane_initial_cash(active)
    cash0 = float(initial_cash)

    def _fail(reason: str) -> RestoreSnapshot:
        return RestoreSnapshot(
            lane=active.name,
            account_id=active.account_id,
            as_of_date=date_str,
            initial_cash=cash0,
            status=STATUS_UNAVAILABLE,
            reason=reason,
        )

    if journal is None:
        from my_trader_pkg.reconciliation.eod_reconciliation import get_daily_journal

        journal = get_daily_journal()
    try:
        rows = journal.query_trades(limit=1_000_000)
    except Exception as e:  # journal 损坏/锁超时 → 不把未知当空仓
        logger.warning("恢复快照构建中止 (journal 不可读): %s", e)
        return _fail("journal_unreadable")
    rows = list(rows or [])

    try:
        scope = (
            participation_scope if participation_scope is not None else journal.get_participation()
        )
        if scope is None:
            return _fail("PARTICIPATION_UNKNOWN")
        from my_trader_pkg.common.paper_participation import decode_scope

        validated_scope = decode_scope(
            (
                scope["journal_id"],
                scope["schema_version"],
                json.dumps(scope["declared_venues"], allow_nan=False),
                json.dumps(scope["initial_cash_by_venue"], allow_nan=False),
            )
        )
        newly_initialized = list(scope["newly_initialized"])
        if not set(newly_initialized).issubset(validated_scope["declared_venues"]):
            return _fail("PARTICIPATION_UNKNOWN")
        scope = validated_scope
        scope["newly_initialized"] = newly_initialized
        venues = tuple(scope["declared_venues"])
        initial_by_venue = {v: float(scope["initial_cash_by_venue"][v]) for v in venues}
        if (
            not venues
            or any(v not in RESTORE_VENUES for v in venues)
            or any(not math.isfinite(value) or value < 0 for value in initial_by_venue.values())
        ):
            return _fail("PARTICIPATION_UNKNOWN")
    except (AttributeError, KeyError, TypeError, ValueError, RuntimeError):
        return _fail("PARTICIPATION_UNKNOWN")
    venue_flow: dict[str, dict[str, float]] = {
        v: {"buy": 0.0, "sell": 0.0, "fee": 0.0} for v in venues
    }
    invalid: list[str] = []
    valid_rows: list[dict[str, Any]] = []
    for row in rows:
        iid = _instrument_str(row.get("instrument_id"))
        venue = venue_of(iid)
        if venue not in venue_flow:
            invalid.append(iid or "<empty>")
            continue
        try:
            qty = float(row.get("quantity") or 0)
            px = float(row.get("price") or 0)
        except (TypeError, ValueError):
            invalid.append(iid)
            continue
        # D4 口径：量价任一非法即整行不可用 —— 即使 amount 看着有效也不放行
        # （均价/成本口径都依赖 px，静默跳过 inf 会让 avg_px 失真而现金照记，
        #  正是「部分可用」的假恢复）
        if not math.isfinite(qty) or qty <= 0 or not math.isfinite(px) or px <= 0:
            invalid.append(iid)
            continue
        side = str(row.get("side") or "").upper()
        if side not in ("BUY", "SELL"):
            invalid.append(iid)
            continue
        amount = _amount_of(row, qty, px)
        fee = _fee_of(row)
        if amount is None or fee is None:
            invalid.append(iid)
            continue
        valid_rows.append(row)
        if side == "BUY":
            venue_flow[venue]["buy"] += amount
        else:
            venue_flow[venue]["sell"] += amount
        venue_flow[venue]["fee"] += fee

    if invalid:
        # D4 拍板：个别条目非法 → 整次降级（禁「大部分连续」的实用主义口径）
        logger.warning(
            "恢复快照: 账本含非法条目 %d 条 (%s) → 整次降级 UNAVAILABLE",
            len(invalid),
            ", ".join(sorted(set(invalid))[:5]),
        )
        return _fail("restore_snapshot_invalid")

    venue_cash = {
        v: round(initial_by_venue[v] + f["sell"] - f["buy"] - f["fee"], 2)
        for v, f in venue_flow.items()
    }
    negative = [v for v, c in venue_cash.items() if c < 0]
    if negative:
        logger.warning(
            "恢复快照: 逐 venue 推导现金为负 (%s) → 放弃恢复 (负 starting_balances 会毒化 PA 资金槽)",
            ", ".join(f"{v}={venue_cash[v]:.2f}" for v in negative),
        )
        return _fail("negative_derived_cash")

    # 成本基价按 NT Position.apply 语义时序重放（2026-10-15 修正，唯一权威口径）
    replayed = replay_open_costs(valid_rows)
    non_rebuildable = sorted(
        iid for iid, st in replayed.items() if st.open_qty > 0 and not st.rebuildable
    )
    if non_rebuildable:
        # D4 纪律：剩余持仓成本无法按 NT 语义可靠重建（超卖/翻空成交）→ 不编造成本
        logger.warning(
            "恢复快照: 剩余持仓成本无法按 NT 语义可靠重建 (%s, 存在超卖/翻空成交) "
            "→ 整次降级 UNAVAILABLE",
            ", ".join(non_rebuildable[:5]),
        )
        return _fail("restore_snapshot_invalid")

    in_universe = (
        None if universe is None else {_instrument_str(u.get("instrument")) for u in universe}
    )
    positions: list[RestorePosition] = []
    venue_open_cost: dict[str, Decimal] = {v: Decimal(0) for v in venues}
    for iid, st in sorted(replayed.items()):
        if st.open_qty <= 0:
            continue
        venue = venue_of(iid)
        held = True if in_universe is None else (iid in in_universe)
        positions.append(
            RestorePosition(
                instrument_id=iid,
                venue=venue,
                open_qty=round(st.open_qty, 6),
                avg_px=round(st.avg_px, 6),
                in_universe=held,
                exited=not held,
            )
        )
        # 预加逐笔原生 Money；报告均价不是下单报价，禁止先按 tick 量化。
        venue_open_cost[venue] += restore_position_cost_cny(positions[-1])

    return RestoreSnapshot(
        lane=active.name,
        account_id=active.account_id,
        as_of_date=date_str,
        initial_cash=cash0,
        venue_cash_cny=venue_cash,
        # 装配值 = 账本现金 + 持仓成本（见字段 docstring：NT 合成单会扣一次成交额）
        venue_starting_balances={
            v: Decimal(str(venue_cash[v])) + venue_open_cost[v] for v in venues
        },
        positions=positions,
        ledger_hash=hashlib.sha256(
            json.dumps(
                {
                    "trades_hash": _ledger_hash(rows),
                    "journal_id": scope["journal_id"],
                    "schema_version": scope["schema_version"],
                    "declared_venues": sorted(scope["declared_venues"]),
                    "initial_cash_by_venue": scope["initial_cash_by_venue"],
                },
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        ).hexdigest(),
        # SPEC §8.4 修正：持仓已清零但账本有流水时，现金仍带着已实现盈亏，
        # 必须恢复；只按「有持仓」判 READY 会跳过现金恢复，重启一次就把盈亏
        # 抹回初始资金（策略侧现金按账本，两侧长期分叉）。
        status=STATUS_READY if (positions or valid_rows) else STATUS_EMPTY,
        reason="",
        participation_schema_version=scope["schema_version"],
        journal_id=scope["journal_id"],
        initial_total_cash=sum(initial_by_venue.values()),
        newly_initialized=list(scope["newly_initialized"]),
    )


# ---------------------------------------------------------------------------
# SPEC §8.4 L592-593 恢复后核验：逐账户/证券/owner 比对 node.cache / portfolio
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class RestoreVerifyCheck:
    """单标的核验结果（数量/方向/量化成本/owner）。"""

    instrument_id: str
    venue: str
    account_id: str
    owner_strategy_id: str | None
    expected_qty: float
    actual_qty: float
    expected_side: str
    actual_side: str
    expected_avg_px: float | None
    actual_avg_px: float | None
    ok: bool
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "instrument_id": self.instrument_id,
            "venue": self.venue,
            "account_id": self.account_id,
            "owner_strategy_id": self.owner_strategy_id,
            "expected_qty": self.expected_qty,
            "actual_qty": self.actual_qty,
            "expected_side": self.expected_side,
            "actual_side": self.actual_side,
            "expected_avg_px": self.expected_avg_px,
            "actual_avg_px": self.actual_avg_px,
            "ok": self.ok,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RestoreVerification:
    """恢复后核验总结果：全部通过才允许放行（fail-closed 判定在调用方）。"""

    ok: bool
    checks: tuple[RestoreVerifyCheck, ...]
    cash_expected: dict[str, float]
    cash_actual: dict[str, float]
    reason: str
    ts_init: int

    def to_manifest(self, snapshot: RestoreSnapshot) -> dict[str, Any]:
        """manifest ``verification`` 块（与 write_restore_manifest 同 schema 家族）。"""

        return {
            "ok": self.ok,
            "reason": self.reason,
            "ts_init": self.ts_init,
            "ledger_hash": snapshot.ledger_hash,
            "account_id": snapshot.account_id,
            "cash_expected": dict(self.cash_expected),
            "cash_actual": dict(self.cash_actual),
            "checks": [c.to_dict() for c in self.checks],
        }


def _norm_iid(value: Any) -> str:
    return str(value or "")


def _norm_side(value: Any) -> str:
    raw = getattr(value, "name", None) or str(value or "")
    return raw.upper()


def _norm_owner(value: Any) -> str | None:
    raw = getattr(value, "value", None) or str(value or "")
    return raw or None


def _safe_float(value: Any) -> float | None:
    number: float | None = None
    with contextlib.suppress(TypeError, ValueError, OverflowError):
        number = float(value)
    if number is None or not math.isfinite(number):
        return None
    return number


def _cash_amount(balance: Any) -> float | None:
    """``AccountBalance.total``/``Money`` → float（rc7 与 doubles 双兼容）。"""

    total = getattr(balance, "total", balance)
    for attr in ("as_decimal", "as_double"):
        fn = getattr(total, attr, None)
        if callable(fn):
            return _safe_float(fn())
    return _safe_float(total)


def verify_restore_positions(
    snapshot: RestoreSnapshot,
    *,
    positions: list[Any],
    account_ids_by_venue: dict[str, str],
    cash_by_venue: dict[str, float | None] | None = None,
    owner_by_instrument: dict[str, str] | None = None,
    ts_init: int = 0,
) -> RestoreVerification:
    """纯核验：快照 vs cache 持仓视图（数量/方向/量化成本/owner/现金）。

    ``positions`` 为 cache 持仓视图（``instrument_id``/``account_id``/``strategy_id``/
    ``side``/``quantity``/``avg_px_open``），rc7 真实 ``Position`` 与测试 doubles 同形；
    ``cash_by_venue`` 为 portfolio 账户现金（None = 现金不可读，按不符处理）。
    原生账户期待由实际装配传入，L1业务户仅用于账本身份，不充当L2账户。
    """

    by_instrument: dict[str, list[Any]] = {}
    for pos in positions or ():
        by_instrument.setdefault(_norm_iid(getattr(pos, "instrument_id", "")), []).append(pos)

    price_precision = _A_SHARE_PRICE_PRECISION
    checks: list[RestoreVerifyCheck] = []
    for expected in snapshot.positions:
        iid = str(expected.instrument_id)
        account_id = str(account_ids_by_venue.get(str(expected.venue), ""))
        candidates = by_instrument.get(iid, [])
        expected_qty = round(abs(float(expected.open_qty)), 6)
        expected_avg_px = _safe_float(expected.avg_px)
        if expected_avg_px is not None:
            expected_avg_px = quantize_restore_price(iid, expected_avg_px)
        owner_expected = (owner_by_instrument or {}).get(iid)

        if not candidates:
            checks.append(
                RestoreVerifyCheck(
                    instrument_id=iid,
                    venue=expected.venue,
                    account_id=account_id,
                    owner_strategy_id=None,
                    expected_qty=expected_qty,
                    actual_qty=0.0,
                    expected_side="LONG",
                    actual_side="",
                    expected_avg_px=expected_avg_px,
                    actual_avg_px=None,
                    ok=False,
                    reason="position_missing_in_cache",
                )
            )
            continue

        owners = {_norm_owner(getattr(p, "strategy_id", None)) for p in candidates}
        owners.discard(None)
        owner_names = sorted(owner for owner in owners if owner is not None)
        if len(candidates) > 1:
            checks.append(
                RestoreVerifyCheck(
                    instrument_id=iid,
                    venue=expected.venue,
                    account_id=account_id,
                    owner_strategy_id=owner_names[0] if owner_names else None,
                    expected_qty=expected_qty,
                    actual_qty=round(
                        sum(abs(_safe_float(getattr(p, "quantity", 0)) or 0.0) for p in candidates),
                        6,
                    ),
                    expected_side="LONG",
                    actual_side="",
                    expected_avg_px=expected_avg_px,
                    actual_avg_px=None,
                    ok=False,
                    reason="multiple_positions_same_instrument",
                )
            )
            continue

        pos = candidates[0]
        actual_qty = round(abs(_safe_float(getattr(pos, "quantity", 0)) or 0.0), 6)
        actual_side = _norm_side(getattr(pos, "side", ""))
        actual_avg_px = _safe_float(getattr(pos, "avg_px_open", None))
        if actual_avg_px is not None:
            actual_avg_px = quantize_restore_price(iid, actual_avg_px)
        actual_owner = _norm_owner(getattr(pos, "strategy_id", None))
        actual_account = str(getattr(pos, "account_id", "") or "")

        reason = ""
        if not account_id:
            reason = "account_mapping_missing"
        elif abs(actual_qty - expected_qty) > 1e-6:
            reason = "quantity_mismatch"
        elif actual_side != "LONG":
            reason = "side_mismatch"
        elif expected_avg_px is not None and (
            actual_avg_px is None or abs(actual_avg_px - expected_avg_px) > 10 ** (-price_precision)
        ):
            reason = "cost_mismatch"
        elif actual_account != account_id:
            reason = "account_mismatch"
        elif owner_expected is not None and actual_owner != owner_expected:
            reason = "owner_mismatch"
        elif owner_expected is None and len(owner_names) > 1:
            reason = "multiple_owners"

        checks.append(
            RestoreVerifyCheck(
                instrument_id=iid,
                venue=expected.venue,
                account_id=actual_account,
                owner_strategy_id=actual_owner,
                expected_qty=expected_qty,
                actual_qty=actual_qty,
                expected_side="LONG",
                actual_side=actual_side,
                expected_avg_px=expected_avg_px,
                actual_avg_px=actual_avg_px,
                ok=reason == "",
                reason=reason,
            )
        )

    expected_instruments = {str(item.instrument_id) for item in snapshot.positions}
    for iid in sorted(set(by_instrument) - expected_instruments):
        for extra in by_instrument[iid]:
            checks.append(
                RestoreVerifyCheck(
                    instrument_id=iid,
                    venue=venue_of(iid),
                    account_id=str(getattr(extra, "account_id", "") or ""),
                    owner_strategy_id=_norm_owner(getattr(extra, "strategy_id", None)),
                    expected_qty=0.0,
                    actual_qty=abs(_safe_float(getattr(extra, "quantity", 0)) or 0.0),
                    expected_side="",
                    actual_side=_norm_side(getattr(extra, "side", "")),
                    expected_avg_px=None,
                    actual_avg_px=_safe_float(getattr(extra, "avg_px_open", None)),
                    ok=False,
                    reason="unexpected_position_in_cache",
                )
            )

    cash_expected = {str(v): round(float(c), 2) for v, c in (snapshot.venue_cash_cny or {}).items()}
    cash_actual: dict[str, float] = {}
    cash_ok = all(account_ids_by_venue.get(venue) for venue in cash_expected)
    for venue, expected_cash in cash_expected.items():
        actual = _safe_float((cash_by_venue or {}).get(venue))
        if actual is None:
            cash_ok = False
            continue
        cash_actual[venue] = round(actual, 2)
        if abs(cash_actual[venue] - expected_cash) > 0.005:
            cash_ok = False

    failed = [c for c in checks if not c.ok]
    if failed:
        reason = failed[0].reason
    elif not cash_ok:
        reason = "cash_mismatch"
    else:
        reason = ""
    return RestoreVerification(
        ok=not failed and cash_ok,
        checks=tuple(checks),
        cash_expected=cash_expected,
        cash_actual=cash_actual,
        reason=reason,
        ts_init=int(ts_init),
    )


def write_restore_verification(
    snapshot: RestoreSnapshot,
    verification: RestoreVerification,
    report_dir: Path,
) -> Path:
    """把核验结果写回当日 manifest（``verification`` + ``restore_status``，原子写）。

    在 ``write_restore_manifest`` 之后调用：读取已落盘 manifest（不存在则重建最小
    骨架），补核验块与终态；失败向上抛，由调用方按 fail-closed 处理（核验结果
    落盘失败不能当通过）。
    """

    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = _manifest_path(snapshot.as_of_date, report_dir)
    payload: dict[str, Any]
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        payload = {}
    payload.setdefault("lane", snapshot.lane)
    payload.setdefault("account_id", snapshot.account_id)
    payload.setdefault("as_of_date", snapshot.as_of_date)
    payload.setdefault("ledger_hash", snapshot.ledger_hash)
    payload["verification"] = verification.to_manifest(snapshot)
    payload["restore_status"] = "RESTORED_VERIFIED" if verification.ok else "RESTORE_VERIFY_FAILED"
    payload["restore_verify_reason"] = verification.reason
    atomic_write_json(path, payload)
    return path


def _manifest_path(date_str: str, report_dir: Path) -> Path:
    return Path(report_dir) / f"{MANIFEST_PREFIX}{date_str.replace('-', '')}.json"


def write_restore_manifest(snapshot: RestoreSnapshot, report_dir: Path) -> Path:
    """恢复 manifest 落盘（``restore_YYYYMMDD.json``，原子写）。

    留痕口径：hash 相同 = 同一账本状态重启（幂等），hash 变化 = 盘中又成交后重启
    （正常，按新快照恢复）。落盘失败由调用方降级为 warning，**不阻断启动**。
    """
    from my_trader_pkg.common.atomic_io import atomic_write_json

    path = _manifest_path(snapshot.as_of_date, report_dir)
    payload = {
        "lane": snapshot.lane,
        "account_id": snapshot.account_id,
        "as_of_date": snapshot.as_of_date,
        "initial_cash": snapshot.initial_cash,
        "participating_venues": list(snapshot.venue_cash_cny),
        "participation_schema_version": snapshot.participation_schema_version,
        "journal_id": snapshot.journal_id,
        "initial_total_cash": snapshot.initial_total_cash,
        "newly_initialized": list(snapshot.newly_initialized),
        "venue_cash_cny": dict(snapshot.venue_cash_cny),
        "venue_starting_balances": {
            venue: str(amount) for venue, amount in snapshot.venue_starting_balances.items()
        },
        "positions": [
            {
                "instrument_id": p.instrument_id,
                "venue": p.venue,
                "open_qty": p.open_qty,
                "avg_px": p.avg_px,
                "in_universe": p.in_universe,
                "exited": p.exited,
            }
            for p in snapshot.positions
        ],
        "ledger_hash": snapshot.ledger_hash,
        "status": snapshot.status,
        "reason": snapshot.reason,
        "restored": snapshot.restorable,
    }
    atomic_write_json(path, payload)
    return path


def load_restore_manifest(date_str: str, report_dir: Path) -> dict[str, Any] | None:
    """读回当日 manifest（不存在/不可读 → None，不抛）。"""
    path = _manifest_path(date_str, report_dir)
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
