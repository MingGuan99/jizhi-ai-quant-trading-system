"""交易账户公司行为事件与账务闭环。"""

from __future__ import annotations

import logging
from collections import deque
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal
from typing import Any, Callable

from my_trader_pkg.common.clock import clock

from .position_source_of_truth import get_position_store
from .position_tracker import get_position_cost_ledger

logger = logging.getLogger(__name__)

_ACTIONS = {"split", "dividend", "rights", "convert"}


def _exchange_shares(qty: int, factor: float) -> int:
    """交易所整股换算：Decimal 精确乘法后向零截断（J3-05，2026-09-22）.

    域内权威口径 = position_tracker.adjust_for_corporate_action 的 split 路径
    （``int(qty * Decimal(str(ratio)))`` 截断 + 尾差补偿）：送转/配股股数按
    精确比例**截断**，不做 half-even ``round()`` —— Python round 是银行家舍入，
    在 .5 边界（如 5 股 × 1.5 = 7.5）会多给 1 股，与交易所整股规则可差 1 股。
    本文件三处数量派生点（event_from_divid_factor / replay / _apply 幂等锚点）
    统一经本函数，防同事件多口径分叉。
    """
    return int(Decimal(qty) * Decimal(str(factor)))


@dataclass(frozen=True)
class CorporateActionEvent:
    event_id: str
    account_id: str
    instrument_id: str
    action_type: str
    event_date: str
    ratio: float = 1.0
    dividend_per_share: float = 0.0
    # C3 (24h 审计增量 2026-09-15): 配股方案参数 (每 10 股配股数), 幂等键成分。
    allot_num: float = 0.0
    new_shares: int = 0
    issue_price: float = 0.0
    quantity_before: int = 0
    quantity_after: int = 0
    quantity_delta: int = 0
    cash_impact: float = 0.0
    source: str = "xtdata.get_divid_factors"
    strategy_id: str = ""
    reason: str = ""
    recorded_at: float = field(default=0.0)

    def validate(self) -> None:
        if not self.event_id or not self.instrument_id or not self.account_id:
            raise ValueError("公司行为事件缺少 event_id/account_id/instrument_id")
        if self.action_type not in _ACTIONS:
            raise ValueError(f"不支持的公司行为类型: {self.action_type}")
        if self.quantity_after < 0 or self.quantity_before < 0:
            raise ValueError("持仓数量不能为负")

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def event_from_divid_factor(
    *,
    account_id: str,
    instrument_id: str,
    event_date: str,
    factor: dict[str, Any],
    quantity_before: int,
    event_id: str | None = None,
) -> CorporateActionEvent | None:
    """将 xtdata.get_divid_factors 官方字段规范化为事件。"""
    interest = float(factor.get("interest", 0) or 0)
    bonus = float(factor.get("stockBonus", 0) or 0)
    gift = float(factor.get("stockGift", 0) or 0)
    allot_num = float(factor.get("allotNum", 0) or 0)
    allot_price = float(factor.get("allotPrice", 0) or 0)
    if max(abs(interest), abs(bonus), abs(gift), abs(allot_num)) == 0:
        return None
    if interest:
        # J3-06 (J3 初筛 2026-09-22): 分红现金与 PnL 侧（position_tracker.py
        # adjust_for_corporate_action dividend 分支 ``Decimal(str(total_qty)) *
        # dps``）统一 Decimal 计算，消除 float/Decimal 双轨精度分叉。事件字段
        # cash_impact 存储格式为 float（dataclass 契约），仅在此处转存。
        cash = float(Decimal(quantity_before) * Decimal(str(interest)))
        action_type, ratio, new_shares = "dividend", 1.0, 0
    elif allot_num:
        # J3-05: 配股股数走交易所整股规则（Decimal 截断，非 half-even round）;
        # 缴款现金 = 新股数 × 配股价，同样 Decimal 精确计算后转存 float。
        rights_qty = _exchange_shares(quantity_before, allot_num)
        cash = float(-Decimal(rights_qty) * Decimal(str(allot_price)))
        action_type, ratio, new_shares = "rights", 1.0, rights_qty
    else:
        ratio = 1.0 + bonus + gift
        action_type, new_shares, cash = "split", 0, 0
    # J3-05: 送转（split）数量派生同口径 Decimal 截断（与 PnL 侧 split 路径
    # ``int(total_qty_before * Decimal(str(ratio)))`` 对齐，两侧守卫比对才自洽）。
    quantity_after = _exchange_shares(quantity_before, ratio) + new_shares
    # C3 (24h 审计增量 2026-09-15): 幂等键剔除数量派生值 (new_shares 由
    # quantity_before × allot_num 派生, 配股除权日持仓漂移即换 id → 同一除权
    # 事件被重复记账); 改用方案固有参数 allot_num —— 同一除权方案无论柜台
    # 数量如何漂移都收敛同一事件。
    eid = (
        event_id
        or f"{account_id}:{instrument_id}:{event_date}:{action_type}:{ratio}:{interest}:{allot_num}"
    )
    return CorporateActionEvent(
        event_id=eid,
        account_id=account_id,
        instrument_id=instrument_id,
        action_type=action_type,
        event_date=event_date,
        ratio=ratio,
        dividend_per_share=interest,
        allot_num=allot_num,
        new_shares=new_shares,
        issue_price=allot_price,
        quantity_before=quantity_before,
        quantity_after=quantity_after,
        quantity_delta=quantity_after - quantity_before,
        cash_impact=cash,
        reason="xtdata 除权因子",
    )


class CorporateActionService:
    """公司行为持久化原子提交：先记录意图，再在同一 SQLite 事务内写入
    全局成本、同账户日损益成本和 applied 标记；FIFO 副本只在提交成功后发布。
    提交后、镜像发布前中断时，重投已应用事件仅从提交后的成本补齐镜像，不再调成本。

    历史未应用事件可能来自旧版非原子路径，因此仍禁止周期自动重放；人工 replay
    必须先核对柜台差异。quantity_before 的来源是本地除权前账本，不是柜台除权后量。
    """

    def __init__(
        self,
        journal: Any | None = None,
        *,
        conditional_invalidator: Callable[..., Any] | None = None,
    ) -> None:
        self._journal = journal
        # R8-A-2 (2026-09-21): 除权成功后的条件单失效回调（``instrument_id, reason``）。
        # 由装配层注入 ``ConditionalOrderManager.invalidate_instrument``；缺省 None =
        # 未接线（不调用），保持本类可脱离条件单子系统单独测试。
        self._conditional_invalidator = conditional_invalidator

    def apply(self, event: CorporateActionEvent) -> bool:
        return self._apply(event, allow_replay=False)

    def replay(
        self,
        event: CorporateActionEvent,
        *,
        override_quantity_before: int | None = None,
    ) -> bool:
        """人工重放：显式补账入口（供排障/值守在核对柜台持仓后调用）.

        与 ``apply`` 的唯一区别是允许「事件已记录但未应用」继续施加；守卫与
        幂等判定不变 —— **调用前必须先确认柜台与本地账本的真实差异**，
        否则会撞上 apply docstring 里的窗口② 造成二次改账。

        R8-A-1（2026-09-21）: ``override_quantity_before`` 提供「事件已卡死」时的
        可执行补账路径 —— 事件基线与本地账本不一致而被守卫拒绝时，值守核对柜台
        后以本地真实除权前数量重写基线再重放（``quantity_after`` / ``quantity_delta``
        随之重算，保持事件自洽）。缺省 ``None`` = 原语义不变（宁可不改账也不放宽守卫）。
        """
        if override_quantity_before is None:
            return self._apply(event, allow_replay=True)
        before = int(override_quantity_before)
        if before < 0:
            raise ValueError("override_quantity_before 不能为负")
        # J3-05（2026-09-22）: 换股口径与 event_from_divid_factor 同口径
        # （_exchange_shares），防补账重写的 quantity_after 与首算路径在 .5 边界差 1 股。
        # 24h 审计清偿（2026-09-22）: rights 的 new_shares / cash_impact 由旧基线派生
        # （round(旧 before × allot_num)），基线重写后若沿用旧值，配股股数与现金支出会按
        # 已废弃的数量记账 —— 必须随 override 一并按方案参数重算。
        new_shares = event.new_shares
        if event.action_type == "rights" and event.allot_num:
            new_shares = _exchange_shares(before, event.allot_num)
            event = replace(
                event, cash_impact=float(-Decimal(new_shares) * Decimal(str(event.issue_price)))
            )
        elif event.action_type == "dividend":
            event = replace(
                event, cash_impact=float(Decimal(before) * Decimal(str(event.dividend_per_share)))
            )
        after = _exchange_shares(before, event.ratio) + new_shares
        rewritten = replace(
            event,
            new_shares=new_shares,
            quantity_before=before,
            quantity_after=after,
            quantity_delta=after - before,
        )
        logger.warning(
            "公司行为补账: 基线人工重写 %s %s→%s (事件 %s, %s %s)",
            event.instrument_id,
            event.quantity_before,
            before,
            event.event_id,
            event.action_type,
            event.event_date,
        )
        return self._apply(rewritten, allow_replay=True)

    def _apply(self, event: CorporateActionEvent, *, allow_replay: bool) -> bool:
        from .position_feed import get_position_feed

        feed = get_position_feed()
        with feed.serialized_updates():
            feed.require_complete_trade_deliveries()
            return self._apply_serialized(event, allow_replay=allow_replay)

    def _apply_serialized(self, event: CorporateActionEvent, *, allow_replay: bool) -> bool:
        event.validate()
        journal = self._journal
        if journal is None:
            raise ValueError("公司行为必须绑定持久化 journal")
        is_replay = False
        if journal is not None and not journal.record_corporate_action(event.to_dict()):
            if journal.is_corporate_action_applied(event.event_id):
                self._restore_committed_store(event.event_id)
                self._retry_conditional_invalidation(event.event_id)
                return False
            # 已记录但未应用：默认不自动补账（重放非幂等，见类 docstring）。
            if not allow_replay:
                logger.warning(
                    "公司行为事件已记录但未应用, 不自动补账 (重放非幂等): %s (%s %s) "
                    "→ 已由 EOD 对账登记为失败项; 核对柜台后如需补账调 replay()",
                    event.event_id,
                    event.instrument_id,
                    event.action_type,
                )
                return False
            is_replay = True
        from .portfolio_access import PortfolioAccess

        access = PortfolioAccess.get_instance()
        accounts = access._engine_account_keys
        # 全局 FIFO/Store 无账户维度。仅单账户登记或未绑定引擎的离线显式事件
        # 能证明归属；人工重放也不能把聚合数量擅自分摊给某一账户。
        offline = not accounts and access._portfolio_ref() is None and access._cache_ref() is None
        if not offline and accounts != frozenset({event.account_id}):
            reason = (
                f"公司行为账户归属不可确定: event_account={event.account_id}, "
                f"engine_accounts={sorted(accounts)}; 全局成本账本缺少账户维度，暂不改账"
            )
            logger.warning(reason)
            if journal is not None:
                journal.rewrite_unapplied_corporate_action(replace(event, reason=reason).to_dict())
            return False
        # 行情因子只说明配股方案，不证明本账户已参与/缴款。只记录待核对事件；
        # 人工 replay 的调用契约要求先核对柜台，才允许把新股和成本写到账上。
        if event.action_type == "rights" and not allow_replay:
            logger.warning("配股事件待人工确认账户参与，暂不改账: %s", event.event_id)
            return False
        store = get_position_store()
        previous = store.get(event.instrument_id)
        # 持仓基线守卫 (2026-09-15 审计 F-03): 修前为赋值链自比较
        # (``before = event.quantity_before if event.quantity_before else ...`` 后
        # 判 ``before != event.quantity_before``), 两个分支均恒假 = 死守卫。
        # 现按 PositionStore 真实比对: 本地基线缺失则无从校验, 放行;
        # 本地基线与事件声明不一致即拒绝施加 —— fail-closed, 宁可不改账
        # 也不把错误数量/成本写进 FIFO 账本 (权威方向: 柜台=真值, 不自动改写)。
        before = int(previous.net_quantity) if previous is not None else 0
        costs = get_position_cost_ledger().long
        # R8-A-1 幂等收敛 (2026-09-21): 数量变动类事件 + PositionStore 已被**外部
        # 同步**为除权后数量（券商持仓回报 / reconciliation 写入）而 FIFO 账本仍停在
        # 除权前 ⇒ 该事件结果已在账上，再施加一次即虚增（adjust_for_corporate_action
        # 不可逆非幂等）。锚点必须取 **FIFO 账本数量** —— 它只被本服务改动，是
        # 「事件是否已施加」的唯一可信基准；PositionStore 会被外部写。
        # 判据同时要求差额**恰等于本事件效应**（expected_post），避免把无关漂移当已施加。
        if previous is not None and event.quantity_after != event.quantity_before:
            # 24h 审计清偿（2026-09-22）：FIFO 账本的并发写者（成交线程的
            # NetExposureGuard on_trade）可能在无锁迭代期间 append/popleft ——
            # 迭代/求和必须持账本锁（与下方施加块同一把锁），否则 RuntimeError
            # 中断施加或幂等判定读到撕裂数量。
            with get_position_cost_ledger().lock:
                lots: deque[tuple[Decimal, int]] = costs.get(event.instrument_id) or deque()
                ledger_qty = int(sum(q for _p, q in lots))
            if lots and ledger_qty != before:
                # J3-05: 幂等锚点与首算路径同口径（_exchange_shares），否则
                # .5 边界事件会在此算出与 quantity_after 不同的 expected_post。
                expected_post = _exchange_shares(ledger_qty, event.ratio) + event.new_shares
                if expected_post == before:
                    logger.warning(
                        "公司行为已由外部同步反映, 跳过施加 (幂等收敛): %s (%s %s, "
                        "FIFO 账本=%s → 预期除权后=%s = PositionStore 现值; 如与柜台"
                        "核对后仍需改账, 调 replay(override_quantity_before=...))",
                        event.event_id,
                        event.instrument_id,
                        event.action_type,
                        ledger_qty,
                        expected_post,
                    )
                    if journal is not None:
                        journal.mark_corporate_action_applied(event.event_id, cash_impact=0.0)
                    return False
        if previous is not None and event.quantity_before and before != event.quantity_before:
            raise ValueError(
                f"公司行为持仓基线与 PositionStore 不一致: {event.instrument_id} "
                f"事件声明 quantity_before={event.quantity_before}, 本地 net_quantity={before}"
            )
        if is_replay:
            assert journal is not None
            journal.rewrite_unapplied_corporate_action(event.to_dict())
        from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

        from .position_feed import get_position_feed

        with (
            get_net_exposure_guard().prepare_corporate_action(
                event.instrument_id,
                event.action_type,
                ratio=event.ratio,
                dividend_per_share=event.dividend_per_share,
                new_shares=event.new_shares,
                issue_price=event.issue_price,
            ) as (cash, global_writer),
            get_position_feed().prepare_corporate_actions(event) as account_writers,
        ):
            journal.mark_corporate_action_applied(
                event.event_id,
                cash_impact=float(cash),
                cost_writers=[global_writer, *account_writers],
                conditional_cutoff_ns=clock.wall_ns(),
            )
        after = event.quantity_after or before + event.quantity_delta
        self._restore_committed_store(event.event_id)
        self._retry_conditional_invalidation(event.event_id)
        if is_replay:
            logger.warning(
                "公司行为事件重放补账(人工触发): %s (%s %s, 数量 %s→%s, 现金影响=%s)",
                event.event_id,
                event.instrument_id,
                event.action_type,
                event.quantity_before,
                after,
                cash,
            )
        return True

    def retry_pending_conditionals(self) -> None:
        """独立于持仓和行情回看窗口重试已提交事件的条件单待办。"""
        if self._journal is None:
            return
        from .position_feed import get_position_feed

        with get_position_feed().serialized_updates():
            for saved in self._journal.get_corporate_actions():
                if saved.get("applied") and saved.get("conditional_invalidation_pending"):
                    self._retry_conditional_invalidation(str(saved["event_id"]))

    def _retry_conditional_invalidation(self, event_id: str) -> None:
        """仅重试有持久待办的事件；历史已 applied 事件不会误撤新条件单。"""
        assert self._journal is not None
        saved = next(e for e in self._journal.get_corporate_actions() if e["event_id"] == event_id)
        if not saved.get("conditional_invalidation_pending"):
            return
        try:
            cutoff = int(saved["conditional_invalidation_cutoff_ns"])
            if self._conditional_invalidator is None:
                from my_trader_pkg.engine.persistence import ConditionalOrderRepo

                active = [
                    row
                    for row in ConditionalOrderRepo.load_active()
                    if (row.get("instrument_id") or row.get("symbol")) == saved["instrument_id"]
                    and int(row.get("created_at_ns", 0)) <= cutoff
                ]
                if active:
                    logger.warning("公司行为缺少条件单失效接线，保留待办: %s", event_id)
                    return
                completed = True
            else:
                completed = self._conditional_invalidator(
                    saved["instrument_id"],
                    "除权除息自动失效",
                    created_before_ns=cutoff,
                )
            if completed is not False:
                self._journal.mark_corporate_action_conditionals_invalidated(event_id)
        except Exception as e:
            logger.warning("公司行为后条件单失效待重试 (event=%s): %s", event_id, e)

    def _restore_committed_store(self, event_id: str) -> None:
        """从已提交事件与成本专表恢复的 FIFO 补齐内存镜像，绝不再调整 FIFO。

        仅在 FIFO 数量等于此事件结果且镜像仍是事件前/后数量时补齐；后续成交
        已改变数量则保留新状态。覆盖 commit 后、Store 发布前的进程中断窗口。
        """
        assert self._journal is not None
        saved = next(e for e in self._journal.get_corporate_actions() if e["event_id"] == event_id)
        iid = saved["instrument_id"]
        ledger = get_position_cost_ledger()
        with ledger.lock:
            lots = ledger.long.get(iid, ())
            quantity = sum(q for _, q in lots)
            avg = float(sum(p * q for p, q in lots) / quantity) if quantity else 0.0
        store = get_position_store()
        current = store.get(iid)
        expected = int(saved["quantity_after"])
        if (
            quantity == expected
            and (current is None or current.net_quantity in (saved["quantity_before"], expected))
            and (current is None or current.net_quantity != expected or current.avg_price != avg)
        ):
            store.apply_corporate_action(iid, expected, avg_price=avg)


def apply_xtdata_factors(
    service: CorporateActionService,
    *,
    account_id: str,
    instrument_id: str,
    event_date: str,
    factors: Any,
    quantity_before: int,
) -> int:
    """处理 DataFrame/字典/记录列表，返回成功应用数量。

    逐条容错 (2026-09-15 审计 F-03/R3): 单条因子被基线守卫拒绝（或解析失败）时
    **跳过该条继续**，不让一个标的的异常吞掉整批公司行为 —— 修前守卫抛出的
    ValueError 会沿调用链冒泡中断其余标的的施加，且调用方只记一行 warning。
    """
    records = factors.to_dict("records") if hasattr(factors, "to_dict") else factors
    if isinstance(records, dict):
        records = [records]
    applied = 0
    for factor in records or []:
        if not isinstance(factor, dict):
            continue
        # 各组件使用同一除权前基数。保留旧首组件的 event_id，兼容已经入库的
        # dividend/rights；遗漏的送转单独记账，重复拉取不会再发一次现金。
        components = [factor]
        if factor.get("interest") and factor.get("allotNum"):
            components.append({**factor, "interest": 0})
        if (factor.get("interest") or factor.get("allotNum")) and (
            factor.get("stockBonus") or factor.get("stockGift")
        ):
            components.append({**factor, "interest": 0, "allotNum": 0})
        for component in components:
            event = None
            try:
                event = event_from_divid_factor(
                    account_id=account_id,
                    instrument_id=instrument_id,
                    event_date=event_date,
                    factor=component,
                    quantity_before=quantity_before,
                )
                if event is not None and service.apply(event):
                    applied += 1
            except Exception as e:
                logger.warning(
                    "公司行为施加失败, 跳过该条 (instrument=%s event=%s): %s",
                    instrument_id,
                    event.event_id if event is not None else "解析失败",
                    e,
                )
    return applied
