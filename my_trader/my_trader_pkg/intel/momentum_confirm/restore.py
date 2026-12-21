"""MC 动能确认五户 · 跨日恢复映射层（N1/N2/N3，2026-09-29）.

**要解决的问题**：MC 五户引擎（``run_hft_engine.py --paper-real``）进程重启后 Sandbox
状态清零，策略检测到「账本有货、组合无货」→ 走**纯账本虚拟卖出**
（``strategies/momentum_confirm.py`` 的 ``_virtual_sell_pending`` 路径），次日 09:35
卖不出真单。本模块是「把昨日持仓/现金经 NT 官方启动对账恢复进 Sandbox cache」的
**纯计算映射层**：只读策略 json 账本 → ``RestoreSnapshot``，不写盘、不起引擎、不 import
任何 NT 装配件（装配接线见文末 N4 清单）。

账本选源（N2 用户裁决）
----------------------
``<data_dir>/intel/momentum_confirm/accounts/<k>/<code>.json`` —— 写点在
``strategies/momentum_confirm.py:662-695``（``_write_ledger``）。**不用**
``mc_state_k.db`` 的 ``DailyTradeJournal``：后者记的是 NT 侧成交（含启动对账合成单），
口径与策略侧 T+1 视图不是一回事。

launcher 经 :func:`held_codes` 把该户持仓并入启动宇宙。旧账本缺少持仓字段时，
启动宇宙与恢复快照使用同一份流水格式与量价校验，按买量减卖量推导。

现金口径 = 策略 ``derive_cash`` 同口径
-------------------------------------
``initial_cash + Σ卖额 − Σ买额 − Σ费用``，费率按「买 = 佣金+过户费，卖 = 再加印花税」
（``strategies/momentum_confirm.py:533-538``）。**费率默认值直接取**
``intel.momentum_confirm.config`` 的 ``_DEFAULT_COMMISSION_BPS`` /
``_DEFAULT_STAMP_TAX_BPS`` / ``_DEFAULT_TRANSFER_FEE_BPS``（其本身派生自
``configs.commission`` 权威常量），env 覆盖读**与策略 Config 构造同一批键**
（``MT_INTEL_MC_*_BPS``，launcher.py:393-395 注入）—— 禁在本模块另造费率常量，否则恢复侧
现金与策略侧 ``_recompute_cash`` 长期分叉。

为什么必须恢复现金而不只是持仓（N3 用户裁决）
--------------------------------------------
策略的可用现金是**账本全流水推导**（已实现盈亏累积、跨日不回滚），而 NT Sandbox
每个 venue 重启都从 ``MT_PAPER_INITIAL_CASH`` 重开 ⇒ 不覆写就与策略视图分叉。而 NT
启动对账合成的是**一次 FILLED 成交**（BUY ``open_qty`` @ ``avg_px_open``），执行引擎
会据此再扣一次成交额 ⇒ ``starting_balances`` **必须预加持仓成本**，否则双重扣减
（R2-02 实测差 6000.00 = 600×10.00，见 ``paper_restore.RestoreSnapshot`` 字段 docstring）。
**每个 venue 都拿整个账户的「现金 + 持仓成本」**（不按所拆分）：MC 账户是单一资金池，
跨所总额/仓位上限由策略层硬约束执行（launcher.py:385-397 注释）。

⚠️ 由此产生的已知口径后果（N3 裁决的代价，非本模块缺陷）：三所 Sandbox 账户余额之和
≈ 账户真值 ×3（每所都拿全账户资金）。**N4 消费侧核对结论（2026-09-29）**：MC 链路没有
任何「按所求和」消费点 —— 日报/心跳的现金与 NAV 全部由 json 账本推导
（``intel/momentum_confirm/report.py:121-149``）、策略可用现金同样纯账本推导
（``strategies/momentum_confirm.py:551-579``）、PA 资金灌入
（``common/paper_sandbox.py:346-417``）**按账户逐户**写槽且 MC 引擎根本不走该函数
（唯一调用点 ``run_paper_portfolio.py:1738-1740`` 属 paper 泳道）。唯一残留风险是
「未来某消费方把 SH-001/SZ-001/BJ-001 三个 NT 账户求和当账户总资产」——该形态在
接线前就已存在（旧行为下每所都是 1000 万，和值同样 3×），非本次接线引入。

装配接线点（**N4，2026-09-29 已完成接线** —— 行号为接线前基线 9e07a9472）
------------------------------------------------------------------------------------
0. **装配决策唯一消费点**：``run_hft_engine.resolve_mc_restore_assembly``
   （纯函数 + env，可脱 NT 环境测）一次给出三处产物：
   ``exec_clients`` / ``exec_engine`` / ``exec_factory``；对账终态由
   ``run_hft_engine.await_mc_restore_reconciliation`` 落单一状态字段。
   接线钉子测试：``tests/test_momentum_confirm_restore_wiring_20260929.py``。
1. **构建快照**：``run_hft_engine.build_mc_restore_snapshot_from_env`` —— 读 MC
   专属 env 调 :func:`build_mc_restore_snapshot`：``MT_STRATEGY_MC_ACCOUNTS_DIR``
   （launcher.py:361，与策略 ``accounts_dir`` 同源）、``MT_STRATEGY_MC_SERIES``（:353）、
   ``MT_STRATEGY_MC_ACCOUNT_TAG``（:352）、``MT_STRATEGY_MC_INITIAL_CASH``（:398）。**以
   ``MT_STRATEGY_MC_ACCOUNTS_DIR`` 非空为唯一闸**：主引擎 / ebb 泳道没有这个键，不加闸就会
   改动非 MC 的 paper-real 装配（零行为变化红线）。
2. **期初现金覆写**：``build_sandbox_exec_clients_config(instruments,
   venue_starting_balances=wiring["venue_starting_balances"])``（N3：三所同额）；
   非激活态传 ``None`` = NT 原默认（``MT_PAPER_INITIAL_CASH``），逐字段等于现状。
3. **对账工厂**：逐 venue ``node.add_exec_client_factory(_v, exec_factory)``，
   恢复态工厂 = ``sim.restorable_sandbox.build_restorable_factory(snapshot)`` ——
   派生类名**必须仍是** ``SandboxLiveExecClientFactory``（NT ``node_builder.py:246``
   按类名精确匹配才注入 ``portfolio``）。
4. **exec engine 配置**：``engine.engine_assembly.build_restore_exec_engine_config``
   （``generate_missing_orders=True`` + ``open_check_interval_secs=None`` +
   ``position_check_interval_secs=None``），paper 泳道经
   ``run_paper_portfolio.build_paper_restore_exec_engine_config`` 薄委托**共用同一份**
   （2026-09-29 下沉，禁第二份实现）。
5. **留痕/验证**：引擎侧等对账并落单一状态字段（``run_hft_engine.mc_restore_status``）；
   MC 的 gap 留痕仍归策略侧（``strategies/momentum_confirm.py:630-640``）。恢复成功后
   组合有货 ⇒ ``_net_position(code) > 0`` ⇒ 既不再写 gap、也不进
   ``_virtual_sell_pending``，即「真实撮合卖出」取代「纯账本虚拟卖出」。验收要看
   该分支不触发 + ``state`` 库里无 ``gap_*`` 新增。

本模块**只影响 MC 泳道**：``MC_RESTORE`` 与 ``PAPER_RESTORE`` 是两个互不干涉的键
（逃生口唯一权威在本模块 :func:`restore_enabled`，测试有跨泳道钉子）。
"""

from __future__ import annotations

import json
import logging
import math
from decimal import Decimal
from pathlib import Path
from typing import Any

from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.env_utils import env_float, env_str
from my_trader_pkg.intel.momentum_confirm.config import (
    _DEFAULT_COMMISSION_BPS,
    _DEFAULT_STAMP_TAX_BPS,
    _DEFAULT_TRANSFER_FEE_BPS,
    cn_today,
)
from my_trader_pkg.paper_restore import (
    RESTORE_VENUES,
    STATUS_EMPTY,
    STATUS_READY,
    STATUS_UNAVAILABLE,
    RestorePosition,
    RestoreSnapshot,
    _ledger_hash,
    restore_position_cost_cny,
    venue_of,
)

logger = logging.getLogger("intel.momentum_confirm.restore")

#: 逃生口键（缺省**开**）—— 与 ``PAPER_RESTORE`` 同型，但两键**互不干涉**。
MC_RESTORE_ENV = "MC_RESTORE"

#: 关闭词表 —— 与 ``run_paper_portfolio.paper_restore_enabled``（:761-762）逐字同源。
_FALSE_WORDS: tuple[str, ...] = ("0", "false", "no", "off", "")

#: 非激活态的装配决策三字段（**逐字段**等于上线前现状，见 :func:`plan_mc_restore_wiring`）。
_INACTIVE_WIRING: dict[str, Any] = {
    "use_restore": False,
    "venue_starting_balances": None,
    "generate_missing_orders": False,
}

#: 降级 reason 词表：``negative_derived_cash`` 复用 ``paper_restore`` 同词表（同类降级
#: 不造新词）；``mc_*`` 前缀的是 MC 侧特有、需与 paper 侧区分的降级原因。
_REASON_DIR_MISSING = "mc_account_dir_missing"
_REASON_LEDGER_INVALID = "mc_ledger_invalid"
_REASON_FIELD_MISMATCH = "mc_ledger_field_flow_mismatch"
_REASON_CASH_NON_FINITE = "mc_derived_cash_non_finite"
_REASON_CASH_NEGATIVE = "negative_derived_cash"


def restore_enabled() -> bool:
    """逃生口：``MC_RESTORE=0`` 关闭 MC 跨日恢复（缺省**开**）。

    与 ``run_paper_portfolio.paper_restore_enabled`` 同型：缺省值的唯一权威在本函数，
    调用点禁止另写默认实参（否则出现两个可改口径）。**只影响本模块判定**，不改动
    paper 泳道任何语义（``PAPER_RESTORE`` 与本键各自独立）。
    """
    raw = env_str(MC_RESTORE_ENV, "1").strip().lower()
    return raw not in _FALSE_WORDS


def _fee_bps() -> tuple[float, float]:
    """本户现金推导费率 ``(买入 bps, 卖出 bps)`` —— 与策略在用费率**同源同键**。

    买入 = 佣金 + 过户费；卖出 = 再加印花税（``strategies/momentum_confirm.py:533-538``）。
    三个默认值取自 ``intel.momentum_confirm.config`` 的 ``_DEFAULT_*_BPS``（**不另造
    费率常量**）；env 键与 ``strategies/__init__.py:596-598`` 构造成策略 Config 时读的
    是同一批（launcher.py:393-395 注入）。非有限/负费率**回退权威默认并告警**：
    负费用会让现金凭空生钱，直通就是账本污染。
    """
    keys = (
        "MT_STRATEGY_MC_COMMISSION_BPS",
        "MT_STRATEGY_MC_TRANSFER_FEE_BPS",
        "MT_STRATEGY_MC_STAMP_TAX_BPS",
    )
    defaults = (_DEFAULT_COMMISSION_BPS, _DEFAULT_TRANSFER_FEE_BPS, _DEFAULT_STAMP_TAX_BPS)
    resolved: list[float] = []
    for key, default in zip(keys, defaults, strict=True):
        value = env_float(key, default)
        if not math.isfinite(value) or value < 0:
            logger.warning("%s=%r 非法（非有限/负），回退权威默认 %s", key, value, default)
            value = default
        resolved.append(value)
    commission, transfer, stamp = resolved
    buy_bps = commission + transfer
    return (buy_bps, buy_bps + stamp)


def _rows_of(rows: Any) -> list[tuple[float, float, str]] | None:
    """一份流水列表 → ``[(qty, px, date)]``；**任一行非法即整份不可用**（fail-closed）。

    量价任一非有限/≤0 一律拒绝整行 —— 即使该行看着有别的可用字段：均价与现金口径
    都依赖 ``qty``/``px``，静默跳过会让 ``avg_px`` 失真而现金照记，正是「部分可用」
    的假恢复（与 ``paper_restore.py:223-232`` 的 D4 口径同源）。金额（``qty*px``）也
    必须有限：溢出成 ``inf`` 会让下游 ``json.allow_nan=False`` 直接抛。

    日期一并取出只为喂 ``ledger_hash`` 的时间维（同价同量的不同日成交必须区分开），
    不参与任何资金口径。
    """
    out: list[tuple[float, float, str]] = []
    for row in rows:
        if not isinstance(row, dict):
            return None
        raw_qty = row.get("qty")
        raw_px = row.get("px")
        if isinstance(raw_qty, bool) or isinstance(raw_px, bool):
            return None
        try:
            qty = float(raw_qty or 0)
            px = float(raw_px or 0)
        except (TypeError, ValueError, OverflowError):
            # 解析失败不折叠成 handler 返回值：置 NaN 交给下方有限性闸统一拒绝,
            # 维持「整账本拒绝」语义不变（与 paper_restore D4 口径一致）。
            qty = px = math.nan
        if not math.isfinite(qty) or qty <= 0 or not math.isfinite(px) or px <= 0:
            return None
        if not math.isfinite(qty * px):
            return None
        out.append((qty, px, str(row.get("date") or "")))
    return out


def _flow_lists(data: dict[str, Any]) -> tuple[list[Any], list[Any]] | None:
    buys = data.get("buys")
    sells = data.get("sells")
    if "open_qty" in data:
        # 有显式持仓字段的账本沿用已有的空流水占位约定。
        buys = buys or []
        sells = sells or []
    buys = [] if buys is None else buys
    sells = [] if sells is None else sells
    if not isinstance(buys, list) or not isinstance(sells, list):
        return None
    return buys, sells


def _flow_open_qty(
    buys: list[tuple[float, float, str]], sells: list[tuple[float, float, str]]
) -> float:
    return sum(qty for qty, _, _ in buys) - sum(qty for qty, _, _ in sells)


def _canonical_rows(
    code: str,
    buys: list[tuple[float, float, str]],
    sells: list[tuple[float, float, str]],
    *,
    buy_bps: float,
    sell_bps: float,
) -> list[dict[str, Any]]:
    """MC 流水 → ``paper_restore._ledger_hash`` 的规范行（复用同一 hash 实现，禁第二份）。

    幂等锚（``ledger_hash``）的作用是让「同一账本状态重启」可与「盘中又成交后重启」
    区分（manifest/审计用）。行键与字段名对齐 ``paper_restore`` 的规范行（流水日 →
    ``ts_event``），故 MC 与 paper 两条泳道的 hash 语义一致、可直接对比方法而非数值。
    """
    rows: list[dict[str, Any]] = []
    for side, items, bps in (("BUY", buys, buy_bps), ("SELL", sells, sell_bps)):
        for qty, px, day in items:
            rows.append(
                {
                    "instrument_id": code,
                    "side": side,
                    "price": px,
                    "quantity": qty,
                    "amount": qty * px,
                    "commission": round(qty * px * bps / 10_000.0, 6),
                    "ts_event": day,
                }
            )
    return rows


def _open_qty_field(raw: Any) -> float | Unknown:
    """账本 ``open_qty`` 字段 → 数量；**不可解析返回 ``Unknown``**（三态，非确定空值）。

    为什么不用策略侧那句 ``int(data.get("open_qty") or 0)``
    （``strategies/momentum_confirm.py:615``）：``open_qty="abc"`` 会直接抛
    ``ValueError`` 炸掉调用方，而 JSON 布尔 ``true`` 会被算成 1 股 —— 前者把
    「拉起」变成崩溃，后者是「坏账本冒充有货」。

    为什么第三态用 ``Unknown`` 而不是 ``None``（``common/unknown.py`` 权威）：
    ``None`` 是「**确定**无值」的语义，这里表达的是「**读炸了**」—— 折叠成
    ``None`` 会让消费方无从区分「已平仓」与「账本坏了」（正是
    ``scan_code_debt.fail_open_returns`` 计量的 fail-open 长尾，棘轮只减不增）。
    真实零 ``0``/``"0"``/``0.00`` 仍如实返回 ``0.0``，不误伤已平仓账本。
    """
    if raw is None:
        return 0.0  # 保留已存在字段的历史口径，缺键由 ledger_open_qty 单独处理。
    if isinstance(raw, bool):
        return Unknown(f"open_qty 为 JSON 布尔 {raw!r}，不是数量")
    try:
        qty = float(raw)
    except (TypeError, ValueError, OverflowError) as exc:
        return Unknown(f"open_qty 不可解析（{raw!r}）: {exc}")
    if not math.isfinite(qty):
        return Unknown(f"open_qty 非有限数（{raw!r}）")
    return qty


def ledger_open_qty(data: dict[str, Any]) -> float | Unknown:
    """读取显式持仓字段。旧账本缺键时，按恢复快照的流水合同推导余量。"""
    if "open_qty" in data:
        return _open_qty_field(data["open_qty"])
    code = str(data.get("code") or "").strip()
    if venue_of(code) not in RESTORE_VENUES:
        return Unknown("旧账本标的归属无法确认")
    flows = _flow_lists(data)
    if flows is None:
        return Unknown("旧账本买卖流水应为列表")
    buys = _rows_of(flows[0])
    sells = _rows_of(flows[1])
    if buys is None or sells is None:
        return Unknown("旧账本买卖流水含非法量价")
    qty = _flow_open_qty(buys, sells)
    if not math.isfinite(qty):
        return Unknown("旧账本流水推导的持仓数量非有限数")
    return qty


def held_codes(account_dir: Path) -> list[str]:
    """账本目录中仍持仓的标的码，按文件序去重保序。

    这是「账本 → 在手持仓标的」读法的**唯一权威家**：N5 的引擎宇宙构建
    （``launcher.build_universe``）与本模块的恢复快照必须用同一份解析 ——
    各写一份 ``glob + json + open_qty`` 就会出现口径漂移（例如一边认某码、
    一边不认），而漂移的后果正是本次要消灭的「instrument not found 静默跳过」。

    语义要点（与 ``build_mc_restore_snapshot`` 严格对齐）：

    - ``gap_*.json`` **排除**：它是引擎重启留痕（非账本），
      ``strategies/momentum_confirm.py:606-608`` 同口径；
    - 目录不存在 / 空账本 ⇒ ``[]``（调用方据此保持既有行为，零变化）；
    - 缺少持仓字段的旧账本沿用恢复快照的标的归属和流水校验；
    - 单份账本读失败 / 持仓量未知 ⇒ **跳过该份并告警**（不整次失败：
      本函数服务的是「宇宙并集」，少并一个码即回到修复前的病态，
      故必须在日志里可见，而不是静默）；
    - 停牌 / 退市边缘的持仓**照样返回** —— 它们仍需注册 instrument 才卖得掉。
    """
    directory = Path(account_dir)
    if not directory.is_dir():
        return []
    out: list[str] = []
    seen: set[str] = set()
    for path in sorted(directory.glob("*.json")):
        if path.name.startswith("gap_"):
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            logger.warning("持仓码提取: 账本读取失败, 跳过 %s: %r", path.name, e)
            continue
        if not isinstance(data, dict):
            continue
        code = str(data.get("code") or "").strip()
        qty = ledger_open_qty(data)
        if is_unknown(qty):
            logger.warning("持仓码提取: 账本 %s 的 %s，该码不并入宇宙", path.name, qty.reason)
            continue
        if not code or qty <= 0 or code in seen:
            continue
        seen.add(code)
        out.append(code)
    return out


def build_mc_restore_snapshot(
    account_dir: Path,
    *,
    k: int,
    account_id: str,
    initial_cash: float,
) -> RestoreSnapshot:
    """MC 账户 json 账本 → 恢复快照（纯计算：只读账本、不写盘、不恢复）。

    Args:
        account_dir: 该户账本目录（``McConfig.account_dir(k)`` /
            ``MT_STRATEGY_MC_ACCOUNTS_DIR``），内含 ``<code>.json`` 与 ``gap_*.json``。
        k: 系列号 1-5（仅用于 ``lane`` 留痕，不参与任何资金口径）。
        account_id: 账户标识（``MT_STRATEGY_MC_ACCOUNT_TAG``，如 ``SIM-MC-003``）。
        initial_cash: 该户**初始**资金（``MT_STRATEGY_MC_INITIAL_CASH``，缺省 1000 万）。
            注意它是初始资金、不是每日重置起点：已实现盈亏由全流水推导累加。

    Returns:
        ``RestoreSnapshot``：``READY``（有持仓**或**有流水——前者要建仓，后者要保现金）、
        ``EMPTY``（无持仓且无流水）、或 ``UNAVAILABLE`` + 具体 ``reason``（整次降级，
        绝不部分恢复）。

    降级（``UNAVAILABLE``）口径与 ``paper_restore.py:210-267`` 同源（D4：整次降级，
    不搞「大部分连续」）：目录缺失、账本不可读、任一行量价非法、账本自身持仓字段与
    流水互证不一致、推导现金非有限或为负。

    关于「账本字段 vs 流水」互证：``<code>.json`` 同时有 ``open_qty`` 字段与买卖流水，
    两者本应一致。``zeroed_ledger``（账实不一致收口，
    ``strategies/momentum_confirm.py:296-309``）会**只归零字段、保留流水**；此时按流水
    聚合会「复活」一个策略已判定不存在的持仓，按字段则会让现金侧白扣一笔。两种都不是
    可用状态 ⇒ fail-closed 整次降级（reason 里点名该 code）。字段缺失（老账本）不判，
    不臆造语义。
    """
    cash0 = float(initial_cash)
    lane = f"mc{k}"
    as_of = cn_today().strftime("%Y-%m-%d")
    directory = Path(account_dir)

    def _degrade(reason: str) -> RestoreSnapshot:
        logger.warning(
            "MC 恢复快照降级 (%s): series=%s account=%s dir=%s",
            reason,
            k,
            account_id,
            directory,
        )
        return RestoreSnapshot(
            lane=lane,
            account_id=account_id,
            as_of_date=as_of,
            initial_cash=cash0,
            status=STATUS_UNAVAILABLE,
            reason=reason,
        )

    if not directory.is_dir():
        # 生产路径由 McConfig.ensure_dirs()（config.py:291-296）在拉起前建好账户目录，
        # 故「目录不存在」是配置异常而非「空账本」：静默当 EMPTY 会掩盖错路径导致的
        # 不恢复（正是本需求要消灭的降级），故 fail-closed 并点名。
        return _degrade(_REASON_DIR_MISSING)

    buy_fee_bps, sell_fee_bps = _fee_bps()

    per_code: dict[str, dict[str, float]] = {}
    canonical: list[dict[str, Any]] = []
    invalid: list[str] = []
    mismatched: list[str] = []
    flow_rows = 0
    cash = cash0
    for path in sorted(directory.glob("*.json")):
        if path.name.startswith("gap_"):
            # gap_*.json 是引擎重启留痕（非账本），与策略 `_load_ledgers`
            # （momentum_confirm.py:605-607）同口径排除。
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            invalid.append(path.name)
            continue
        if not isinstance(data, dict):
            invalid.append(path.name)
            continue
        flows = _flow_lists(data)
        if flows is None:
            invalid.append(path.name)
            continue
        buys_raw, sells_raw = flows
        code = str(data.get("code") or "").strip()
        if not code:
            # 无 code 且无流水 = 非账本文件（例如落在本目录的 manifest）：跳过而非降级
            # （策略侧同样静默跳过 code 为空的文件）；但**带流水的无 code 文件**是
            # 「身份缺失的账本」，按上游字段缺失静默降零的红线必须报错。
            if buys_raw or sells_raw:
                invalid.append(path.name)
            continue
        code_venue = venue_of(code)
        if not code_venue or code_venue not in RESTORE_VENUES:
            # 归属无歧义才能恢复：裸码/畸形后缀/产品外 venue 一律 fail-close，
            # 不猜交易所（猜错所比不恢复更糟）。venue 判定复用 paper_restore.venue_of，
            # 禁第二份「6→SH 否则 SZ」。（审计 P2-2：不得让 venue_open_cost 抛 KeyError）
            invalid.append(code)
            continue
        buys = _rows_of(buys_raw)
        sells = _rows_of(sells_raw)
        if buys is None or sells is None:
            invalid.append(code)
            continue
        flow_open = _flow_open_qty(buys, sells)
        if "open_qty" in data:
            raw_open = data.get("open_qty")
            if isinstance(raw_open, bool):
                mismatched.append(code)
                continue
            try:
                field_open = float(raw_open or 0)
            except (TypeError, ValueError, OverflowError):
                mismatched.append(code)
                continue
            if not math.isfinite(field_open) or round(field_open, 6) != round(flow_open, 6):
                mismatched.append(code)
                continue

        agg = per_code.setdefault(code, {"buy_qty": 0.0, "buy_amount": 0.0, "sell_qty": 0.0})
        for qty, px, _day in buys:
            cash -= qty * px * (1.0 + buy_fee_bps / 10_000.0)
            agg["buy_qty"] += qty
            agg["buy_amount"] += qty * px
        for qty, px, _day in sells:
            cash += qty * px * (1.0 - sell_fee_bps / 10_000.0)
            agg["sell_qty"] += qty
        canonical.extend(
            _canonical_rows(code, buys, sells, buy_bps=buy_fee_bps, sell_bps=sell_fee_bps)
        )
        flow_rows += len(buys) + len(sells)

    if invalid:
        logger.warning(
            "MC 恢复快照: 账本含非法条目 %d 处 (%s) → 整次降级",
            len(invalid),
            ", ".join(sorted(set(invalid))[:5]),
        )
        return _degrade(f"{_REASON_LEDGER_INVALID}:{','.join(sorted(set(invalid))[:3])}")
    if mismatched:
        logger.warning(
            "MC 恢复快照: 账本持仓字段与流水互证不一致 (%s) → 整次降级",
            ", ".join(sorted(set(mismatched))[:5]),
        )
        return _degrade(f"{_REASON_FIELD_MISMATCH}:{','.join(sorted(set(mismatched))[:3])}")

    if not math.isfinite(cash):
        return _degrade(_REASON_CASH_NON_FINITE)
    if cash < 0:
        # 与 paper_restore 同词表：负现金 = 账实不一致（如 Sandbox 重启后重复买入），
        # 负 starting_balances 会毒化 PA 资金槽。
        logger.warning("MC 恢复快照: 推导现金为负 (%.2f) → 放弃恢复", cash)
        return _degrade(_REASON_CASH_NEGATIVE)

    positions: list[RestorePosition] = []
    venue_open_cost: dict[str, Decimal] = {v: Decimal(0) for v in RESTORE_VENUES}
    for code, agg in sorted(per_code.items()):
        open_qty = agg["buy_qty"] - agg["sell_qty"]
        if open_qty <= 0:
            continue
        avg_px = agg["buy_amount"] / agg["buy_qty"] if agg["buy_qty"] > 0 else 0.0
        qty_rounded = round(open_qty, 6)
        px_rounded = round(avg_px, 6)
        positions.append(
            RestorePosition(
                instrument_id=code,
                venue=venue_of(code),
                open_qty=qty_rounded,
                avg_px=px_rounded,
                # MC 不宣称当期宇宙退出语义（与 paper 侧 universe=None 同口径）：
                # in_universe/exited 只影响 paper 的日报口径，恢复上报不使用。
            )
        )
        # 与 paper 共用报告扣款口径：整数股数、报告均价与原生 Money 子分精度。
        code_venue = venue_of(code)
        venue_open_cost[code_venue] += restore_position_cost_cny(positions[-1])

    book_cash = round(cash, 2)
    # SPEC §8.4 修正：每个 venue 只加**本所**持仓成本。此前把全账户成本加给每个
    # venue，三所各多算别所成本 → 期初现金槽虚增，重启后与策略侧现金分叉。
    venue_starting_balance = {
        v: Decimal(str(book_cash)) + venue_open_cost[v] for v in RESTORE_VENUES
    }
    snapshot_ = RestoreSnapshot(
        lane=lane,
        account_id=account_id,
        as_of_date=as_of,
        initial_cash=cash0,
        venue_cash_cny={v: book_cash for v in RESTORE_VENUES},
        venue_starting_balances=venue_starting_balance,
        positions=positions,
        ledger_hash=_ledger_hash(canonical),
        # 「有流水但已全部平仓」同样是 READY：现金带着已实现盈亏，必须覆写期初余额，
        # 否则每重启一次就把盈亏抹回 1000 万（策略侧现金仍按账本，两侧长期分叉）。
        status=STATUS_READY if (positions or flow_rows) else STATUS_EMPTY,
        reason="",
    )
    logger.info(
        "MC 恢复快照: series=%s account=%s status=%s 持仓 %d 只 流水 %d 行 现金 %.2f 装配值 %s",
        k,
        account_id,
        snapshot_.status,
        len(positions),
        flow_rows,
        book_cash,
        venue_starting_balance,
    )
    return snapshot_


def plan_mc_restore_wiring(snapshot: RestoreSnapshot | None) -> dict[str, Any]:
    """恢复装配决策（纯函数）—— 非激活态**逐字段**等于上线前现状。

    非激活 = 逃生口关 / 无快照 / 非 ``READY``（``EMPTY``·``UNAVAILABLE``）。
    三个字段的消费点见模块 docstring 的 N4 清单（第 2/3/4 条）：
    ``use_restore`` 决定是否换用可恢复 exec 工厂，``venue_starting_balances`` 覆写逐
    venue 期初现金，``generate_missing_orders`` 打开 NT 启动对账合成。
    """
    if not restore_enabled():
        logger.info("MC 跨日恢复已由逃生口 %s=0 关闭（装配维持现状）", MC_RESTORE_ENV)
        return dict(_INACTIVE_WIRING)
    if snapshot is None or not snapshot.restorable:
        return dict(_INACTIVE_WIRING)
    return {
        "use_restore": True,
        "venue_starting_balances": dict(snapshot.venue_starting_balances),
        "generate_missing_orders": True,
    }


__all__ = [
    "MC_RESTORE_ENV",
    "build_mc_restore_snapshot",
    "held_codes",
    "ledger_open_qty",
    "plan_mc_restore_wiring",
    "restore_enabled",
]
