"""CTP 持仓账本 — 期货风控改造的地基(M0).

A 股是单向持仓 + T+1 + 无平今平昨;期货是**多空双向 + T+0 + 上期所/能源中心
强制区分平今/平昨**。草案 §11 把 ``CtpPositionLedger`` 列为期货改造的地基:
开平推导(``plan_offsets``)、净敞口分多空、保证金计算都依赖一份准确的
「分 今/昨 × 多/空 × 合约」持仓账本。

数据来源:
- ``OnRspQryInvestorPosition`` 初始化(``load_snapshot``);
- ``OnRtnTrade`` 增量维护(``apply_trade``)。

§11 D2 成本基差扩展(2026-06-07)
---------------------------------
在「分 今/昨 × 多/空」手数账本之外,``apply_trade`` 同步维护一份**分桶 FIFO
成本队列**(``self._cost[side][period]``),开仓入队 ``(成交价, 手数)``、平仓 FIFO
出队算**已实现盈亏**(``apply_trade`` 返回本笔已实现增量,原始价差口径、**不含乘数**)。
只读方法 :meth:`unrealized` 据成本队列算**未实现盈亏**(多空符号正确,空头沿用
NetExposureGuard 同款 ``long - short`` 翻号),**乘数由调用方注入**(经 G0
``futures_helpers.get_multiplier``),账本层不取乘数。供 §11 D2 把期货已实现 + 未实现
盈亏接入 ``DailyLossGuard`` 日内硬限制(决策 A:期货成本走本账本,**不**混入 huaxin
共享的 ``PositionCostLedger`` —— 避开其被 DailyLoss + NEG 双写的预存坑 R1)。

FIFO 机制**复用** ``position_tracker`` 的纯函数(``record_buy`` / ``record_sell`` /
``mtm_single``,与 NEG / DailyLoss 同一套已验证实现,符合 ``authority_sources.md``
硬约束 #1「禁同语义双实现」);该依赖为纯 Python(不引 nautilus / CTP SDK),M0 友好。

**M0 边界**:本账本是纯内存模型,不连柜台。今/昨仓拆分模型(``today_position`` +
``yd_position`` 累加)与「平昨优先」策略均为合理默认,**实际今昨口径、各品种手续费
差异必须在 M1/M2 仿真用真实 ``ReqQryInvestorPosition`` / ``OnRtnTrade`` 核对**(草案 §14)。
**成本队列只由 ``apply_trade`` 的真实成交价喂入**;``load_snapshot`` 重建的快照持仓
(隔夜仓)**无可靠每笔开仓价**(CTP ``PositionCost`` 含乘数且口径因品种而异),故快照
持仓成本队列留空 → 其 :meth:`unrealized` 贡献按 0(不臆造成本→不假 breach),快照成本
口径留 M1/M2 坐实(对齐缺行情贡献 0 的同款保守约束)。
**并发**:#443 起本账本由 ``threading.RLock`` 守护(读写均经本类方法,锁内原子);
:meth:`unrealized` / :meth:`cost_instrument_ids` 与 :meth:`apply_trade` 的成本桶读写经同锁
互斥,杜绝并发撕裂 / dict-resize 竞争。手数桶 ``_pos`` 与成本桶 ``_cost`` 在 ``apply_trade``
同一锁内同步更新。**锁序**:外层 guard(如 DailyLoss ``self._lock`` / NEG ``self._lock``)
→ 本账本 ``_lock``,**不可反序**(本账本方法绝不回调外层 guard,故无环、无死锁)。
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Iterable
from decimal import Decimal, InvalidOperation
from typing import Any, Final

# §11 D2:复用 position_tracker 的纯函数 FIFO(与 NEG / DailyLoss 同一套已验证实现,
# authority_sources.md #1 禁同语义双实现)。纯 Python,不引 nautilus / CTP SDK。
from my_trader_pkg.position.position_tracker import mtm_single as _mtm_single
from my_trader_pkg.position.position_tracker import record_buy as _record_buy
from my_trader_pkg.position.position_tracker import record_sell as _record_sell

from my_trader_pkg.adapters.ctp.constants import (
    CTP_DIRECTION_BUY,
    CTP_OFFSET_CLOSE,
    CTP_OFFSET_CLOSE_TODAY,
    CTP_OFFSET_CLOSE_YESTERDAY,
    CTP_OFFSET_OPEN,
    CTP_PD_LONG,
    CTP_PD_SHORT,
    is_close_today_exchange,
    map_nt_side_to_ctp_direction,
)
from my_trader_pkg.adapters.ctp.types import CtpPosition, CtpTradeReport

logger = logging.getLogger(__name__)

LONG: Final = "long"
SHORT: Final = "short"
TODAY: Final = "today"
YESTERDAY: Final = "yesterday"

#: 成本队列类型别名:``dict[instrument_id -> deque[(Decimal price, int qty)]]``。
CostBook = dict


def _empty_side() -> dict[str, int]:
    return {"today": 0, "yesterday": 0}


def _empty_cost() -> dict[str, dict[str, CostBook]]:
    """分 多/空 × 今/昨 的 FIFO 成本账本(每桶为 ``dict[inst -> deque]``)。"""
    return {
        LONG: {TODAY: {}, YESTERDAY: {}},
        SHORT: {TODAY: {}, YESTERDAY: {}},
    }


def _coerce_price(raw: Any) -> Decimal | None:
    """成交价归一为有效正 ``Decimal``;``None`` / NaN / Inf / ``<=0`` → ``None``。"""
    if raw is None or isinstance(raw, bool):
        return None
    try:
        value = raw if isinstance(raw, Decimal) else Decimal(str(raw))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if value.is_nan() or value.is_infinite() or value <= 0:
        return None
    return value


class CtpPositionLedger:
    """分 今/昨 × 多/空 的合约持仓账本.

    内部结构::

        self._pos[instrument_id] = {
            "long":  {"today": int, "yesterday": int},
            "short": {"today": int, "yesterday": int},
        }
    """

    def __init__(self) -> None:
        self._pos: dict[str, dict[str, dict[str, int]]] = {}
        # §11 B 块接线 Blocker2(#443):本账本原无锁,但 CTP 回报线程 apply_trade 会并发改
        # self._pos(新合约建 bucket → 改 size / 平仓减手数),而 NEG / DailyLoss 等读侧并发
        # 枚举键集 + 读 long_qty/short_qty/unrealized。RLock:① 杜绝读侧遍历撞「dict changed
        # size during iteration」;② 让「先读持仓再决策」(plan_offsets)与 apply_trade 写互斥,
        # 避免撕裂读。可重入(plan_offsets 内部再调 position())。锁粒度小、几乎无竞争。
        self._lock = threading.RLock()
        # §11 D2:分 多/空 × 今/昨 的 FIFO 成本队列(与 _pos 手数桶平行维护,**同锁守护**,
        # 仅由 apply_trade 的真实成交价喂入;load_snapshot 留空,见模块 docstring)。
        self._cost: dict[str, dict[str, CostBook]] = _empty_cost()
        # §web 持仓:裸合约码 → 交易所(由 load_snapshot 行 / apply_trade 回报记录,同锁守护)。
        # 供账本驱动持仓发布把裸码补成全 NT id(rb2510.SHFE),让成交路径与快照路径产出**同一**
        # instrument_id(否则快照退 resolve_full_instrument_id 在 cache 缺失时退裸码,与成交全 id
        # 在 web 产生两行)。交易所是账本本就见到的字段(CtpPosition/CtpTradeReport 均带),不依赖 cache。
        self._exchanges: dict[str, str] = {}

    # ── 初始化 / 查询 ────────────────────────────────────────────
    def reset(self) -> None:
        with self._lock:
            self._pos.clear()
            self._cost = _empty_cost()
            self._exchanges.clear()

    def _bucket(self, instrument_id: str) -> dict[str, dict[str, int]]:
        entry = self._pos.get(instrument_id)
        if entry is None:
            entry = {LONG: _empty_side(), SHORT: _empty_side()}
            self._pos[instrument_id] = entry
        return entry

    def load_snapshot(self, rows: Iterable[CtpPosition]) -> None:
        """从 ``OnRspQryInvestorPosition`` 的持仓行重建账本(先清空再累加).

        CTP 可能按 (合约, 多空, 今/昨) 拆成多行,故同一 (合约, 方向) 的
        ``today_position`` / ``yd_position`` 在此**累加**。

        审计 P2-2 / 草案 §14(今昨仓口径核对):2026-06-06 已在 openctp TTS 实测——
        今开仓位真实返回 ``Today=1 / Yd=0 / Position=1``(= Today + Yd),多空各独立
        一行(``PosiDirection`` 2/3),本累加模型与之**一致**。**唯一待实证**:隔夜
        **昨仓**(``Yd>0`` / ``PositionDate=History``)需跨交易日才能造出,昨仓字段与
        今仓同构、推理正确但留次日 / M2 坐实(若届时发现某品种 today+yd 口径有重叠,
        再改为按 ``position_date`` 分支取值)。

        审计 INT-2(重连成本保留):手数桶/交易所映射用柜台快照真值**完全替换**,但
        **保留成本队列** —— CTP SDK 自动重连会重跑本方法(``_resync_after_reconnect``
        → ``query_positions`` → 本方法),旧实现首步 ``reset()`` 连本 session
        ``apply_trade`` 累积的 FIFO 成本基准一并清空,致重连后未实现盈亏归零、平掉
        重连前仓的已实现盈亏算 0(漏算 → 绕日亏熔断)。成本队列改为**保留 + 按重建后
        的手数桶 FIFO 裁剪对齐**(见 :meth:`_reconcile_cost_to_pos`):盘中重连(柜台
        手数 == 账本手数)成本完整保留;断线期外部平仓(柜台 < 账本)FIFO 出队差额;
        隔夜/外部开仓(柜台 > 成本队列手数)不动、超出部分无成本贡献 0(保持「快照
        持仓无可靠开仓价 → unrealized 贡献 0」既有保守语义);已不在持仓的合约清其
        成本队列。
        """
        with self._lock:
            # 手数桶/交易所映射完全替换为柜台快照真值;成本队列**保留**(下方 reconcile
            # 按新手数桶 FIFO 裁剪对齐,不丢盘中重连前已积累的成本基准)。
            self._pos.clear()
            self._exchanges.clear()
            for row in rows:
                if row.posi_direction == CTP_PD_LONG:
                    side = LONG
                elif row.posi_direction == CTP_PD_SHORT:
                    side = SHORT
                else:
                    # 净持仓(PosiDirection=Net,'1'):**刻意不建模、fail-safe 跳过**。为何不实现:
                    #  ① 我们交易的 6 期货交易所(SHFE/DCE/CZCE/CFFEX/INE/GFEX)持仓均**按多/空分行**
                    #     返回(PD_Long='2' / PD_Short='3'),§14 实测 openctp TTS 含 CFFEX 股指亦返 2/3
                    #     → 净持仓行**不会出现**;
                    #  ② 单条净持仓行**无带符号字段**可靠区分多/空(Position/Today/Yd 恒非负),凭空猜
                    #     方向会让 plan_offsets 开平路由出错(把空头当多头平)——比跳过**更危险**;
                    #  ③ TTS 造不出 PD_Net,无法实测对齐口径 → 需**真实柜台 PD_Net 数据**才能定论
                    #     (留 M2 SimNow / M3 真机)。
                    # 仅当净持仓**非零**才告警(零仓无害):非零=该账户落净持仓模式(未支持配置),
                    # 此仓未纳入账本 → NEG/EPG/保证金会**少计**,ops 须介入(勿在此配置下实盘期货)。
                    if int(row.position) or int(row.today_position) or int(row.yd_position):
                        logger.error(
                            "CtpPositionLedger 遇非零净持仓行(PosiDirection=Net,未支持)inst=%s "
                            "position=%d today=%d yd=%d —— 此仓未纳入账本,NEG/EPG/保证金将少计;"
                            "本系统按多/空分行建模,该账户疑似净持仓模式,勿在此配置下实盘期货"
                            "(净持仓口径需真实柜台数据定论,M2/M3)。",
                            row.instrument_id,
                            int(row.position),
                            int(row.today_position),
                            int(row.yd_position),
                        )
                    continue
                bucket = self._bucket(row.instrument_id)[side]
                bucket["today"] += int(row.today_position)
                bucket["yesterday"] += int(row.yd_position)
                if getattr(row, "exchange_id", ""):
                    self._exchanges[row.instrument_id] = str(row.exchange_id)
            # 审计 INT-2:成本队列按重建后的手数桶 FIFO 裁剪对齐(保留盘中重连成本基准)。
            self._reconcile_cost_to_pos()

    def _reconcile_cost_to_pos(self) -> None:
        """按重建后的手数桶把 FIFO 成本队列裁剪对齐(调用方须持 ``self._lock``)。

        成本队列不变式:每桶 ``sum(qty) ≤`` 对应 ``_pos`` 手数。``load_snapshot`` 用柜台
        快照**替换**手数桶后据此对齐成本队列:某桶成本队列手数 > 快照手数(断线期外部
        平仓 / 已全平)→ FIFO 出队超出部分(裁**最早** lots,与平仓 FIFO 同序);成本
        队列手数 ≤ 快照手数 → 保留(不足部分是隔夜/外部开仓的无成本仓,unrealized 贡献
        0)。仅由 ``load_snapshot`` 在锁内调用。
        """
        for side in (LONG, SHORT):
            for period in (TODAY, YESTERDAY):
                book = self._cost[side][period]
                for inst in list(book.keys()):
                    entry = self._pos.get(inst)
                    target = entry[side][period] if entry is not None else 0
                    self._trim_cost_queue(book, inst, target)

    @staticmethod
    def _trim_cost_queue(book: CostBook, inst: str, target_qty: int) -> None:
        """把 ``book[inst]`` 的 FIFO 成本队列出队到总手数 ≤ ``target_qty``(裁**最早** lots)。

        ``target_qty`` ≤ 0 时整条清掉(该合约已不在持仓)。出队不计已实现盈亏(纯对齐,
        非平仓)。
        """
        queue = book.get(inst)
        if queue is None:
            return
        if not queue:
            # 复核 NEW-5:record_sell 全量出队后留空 deque 不删键(预存行为)→ 借 reconcile
            # 顺手清掉,免得已平光合约永留 cost_instrument_ids 让 DailyLoss/NEG 每轮空转。
            del book[inst]
            return
        total = sum(q for _, q in queue)
        excess = total - target_qty
        if excess <= 0:
            return
        while excess > 0 and queue:
            price, qty = queue[0]
            if qty <= excess:
                queue.popleft()
                excess -= qty
            else:
                queue[0] = (price, qty - excess)
                excess = 0
        if not queue:
            del book[inst]

    def position(self, instrument_id: str, side: str) -> tuple[int, int]:
        """返回 (今仓, 昨仓);side ∈ {"long","short"}。"""
        with self._lock:
            entry = self._pos.get(instrument_id)
            if entry is None:
                return (0, 0)
            b = entry[side]
            return (b["today"], b["yesterday"])

    def instrument_ids(self) -> set[str]:
        """返回账本当前持仓合约键的**快照集合**(加锁,供 NEG 等只读枚举)。

        §11 B 块接线 Blocker2:外部(NEG 算期货敞口)需枚举账本里的全部合约键,但
        直接遍历 ``self._pos.keys()`` 会与 CTP 回报线程 ``apply_trade`` 给新合约建
        bucket 并发,撞「dictionary changed size during iteration」。本方法在锁内取
        键快照,杜绝该竞争。键 = 柜台**裸合约码**(``rb2510``,与 ``load_snapshot`` /
        ``apply_trade`` 写入口径一致;调用方按需经
        ``futures_helpers.resolve_full_instrument_id`` 补 venue 后缀)。
        """
        with self._lock:
            return set(self._pos.keys())

    def exchange_of(self, instrument_id: str) -> str:
        """返回某裸合约码记录的交易所(``"SHFE"`` 等);未知 → ``""``(加锁只读)。

        §web 持仓:供账本驱动发布把裸码补成全 NT id,**不依赖 NT cache**(交易所来自
        load_snapshot 持仓行 / apply_trade 成交回报,账本本就见到)。成交路径与快照路径
        都经本方法取同一交易所 → 发往 web 的 instrument_id 一致,杜绝裸码/全 id 两行。
        """
        with self._lock:
            return self._exchanges.get(instrument_id, "")

    def long_qty(self, instrument_id: str) -> int:
        t, y = self.position(instrument_id, LONG)
        return t + y

    def short_qty(self, instrument_id: str) -> int:
        t, y = self.position(instrument_id, SHORT)
        return t + y

    # ── 增量维护 ────────────────────────────────────────────────
    def apply_trade(self, trade: CtpTradeReport) -> Decimal:
        """据成交回报增减今昨仓,并同步维护 FIFO 成本队列。

        - 开仓(Open):买开→多头今仓 +,卖开→空头今仓 +,成交价入队成本桶;
        - 平仓(Close/CloseToday/CloseYesterday):卖平减多头,买平减空头;
          平今减今仓、平昨减昨仓、通用 Close 先减昨仓再减今仓(与 ``plan_offsets`` 一致),
          对应成本桶 FIFO 出队算已实现盈亏。

        Returns
        -------
        Decimal
            本笔**已实现盈亏增量**(原始价差口径 ``价差 × 手数``,**不含乘数**;开仓恒为 0)。
            符号:正=盈、负=亏。多头平仓 = ``(平价 − 开价) × 量``;空头平仓 = ``(开价 − 平价) × 量``
            (沿用 NEG ``record_sell`` 翻号约定)。乘数由调用方(§11 D2 接线)经 G0
            ``get_multiplier`` 注入后乘上,再喂 ``DailyLossGuard`` 已实现盈亏。**回报链既有
            调用方忽略返回值不受影响**(原签名返回 None,改为返回 Decimal 向后兼容)。
        """
        vol = int(trade.volume)
        if vol <= 0:
            return Decimal(0)
        inst = trade.instrument_id
        price = _coerce_price(trade.price)
        # #443 锁:手数桶 + 成本桶在同一锁内原子更新(防 CTP 回报线程并发撕裂)。
        with self._lock:
            if getattr(trade, "exchange_id", ""):
                self._exchanges[inst] = str(trade.exchange_id)
            bucket = self._bucket(inst)
            is_buy = trade.direction == CTP_DIRECTION_BUY

            if trade.offset_flag == CTP_OFFSET_OPEN:
                side = LONG if is_buy else SHORT
                bucket[side][TODAY] += vol
                if price is not None:
                    _record_buy(self._cost[side][TODAY], inst, price, vol)
                else:
                    logger.warning(
                        "CtpPositionLedger 开仓成交价无效 inst=%s price=%r,成本队列跳过该笔"
                        "(手数仍记;unrealized 将少计该笔)",
                        inst,
                        trade.price,
                    )
                return Decimal(0)

            # 平仓:买平减空头,卖平减多头
            side = SHORT if is_buy else LONG
            b = bucket[side]
            if trade.offset_flag == CTP_OFFSET_CLOSE_TODAY:
                closed = self._reduce(b, TODAY, vol, inst, side)
                return self._close_cost(side, TODAY, inst, price, closed)
            if trade.offset_flag == CTP_OFFSET_CLOSE_YESTERDAY:
                closed = self._reduce(b, YESTERDAY, vol, inst, side)
                return self._close_cost(side, YESTERDAY, inst, price, closed)
            # 通用 Close:先减昨仓,再减今仓(成本桶同序出队)
            taken_yd = min(vol, b[YESTERDAY])
            b[YESTERDAY] -= taken_yd
            realized = self._close_cost(side, YESTERDAY, inst, price, taken_yd)
            closed_today = self._reduce(b, TODAY, vol - taken_yd, inst, side)
            realized += self._close_cost(side, TODAY, inst, price, closed_today)
            return realized

    @staticmethod
    def _reduce(b: dict[str, int], key: str, vol: int, inst: str, side: str) -> int:
        """从手数桶扣减,返回**实际扣减量**(夹到可用量;超额平仓夹到 0 并告警)。"""
        if vol <= 0:
            return 0
        avail = b[key]
        if vol > avail:
            logger.warning(
                "CtpPositionLedger 平仓量超过%s%s持仓 inst=%s 需平=%d 现有=%d,夹到 0",
                side,
                key,
                inst,
                vol,
                avail,
            )
            b[key] = 0
            return avail
        b[key] -= vol
        return vol

    def _close_cost(
        self,
        side: str,
        period: str,
        inst: str,
        price: Decimal | None,
        qty: int,
    ) -> Decimal:
        """成本桶 FIFO 出队 ``qty`` 手,返回该桶本次已实现盈亏(不含乘数,空头翻号)。

        ``price`` 无效(None)时仍出队 ``qty``(保持成本队列与手数桶同步),但**不计**
        已实现(返回 0),避免用垃圾价污染盈亏。
        """
        if qty <= 0:
            return Decimal(0)
        cost_book = self._cost[side][period]
        sell_price = price if price is not None else Decimal(0)
        realized, _remaining = _record_sell(cost_book, inst, sell_price, qty)
        if price is None:
            return Decimal(0)
        # 多头平仓 realized = (平价 − 开价)×量 = record_sell 直出;
        # 空头平仓 = (开价 − 平价)×量 = −record_sell(沿用 NEG on_trade 翻号)。
        return realized if side == LONG else -realized

    # ── 只读未实现盈亏(§11 D2,乘数由调用方注入) ────────────────
    def unrealized(
        self,
        instrument_id: str,
        current_price: Any,
        multiplier: float,
    ) -> Decimal:
        """据成本队列算单标的**未实现盈亏**(含乘数,多空符号正确)。

        公式 = ``(多头未实现 − 空头未实现) × multiplier``,其中单侧未实现按成本队列
        平均开仓价 mark-to-market;空头沿用 NEG ``long − short`` 翻号(空头存正量,减法翻号)。
        今 + 昨两桶合并计(``mtm_single`` 逐桶之和 = 合并均价口径,数学等价)。

        Parameters
        ----------
        instrument_id
            合约标识(成本队列键)。
        current_price
            当前价(``Decimal`` / float / None)。**None / NaN / Inf / <=0 → 返回 0**
            (缺行情贡献 0,遵 §11 D2 R3「不引 fallback、不假 breach」铁律)。
        multiplier
            合约乘数(正有限 float),**由调用方经 G0 ``get_multiplier`` 注入**,账本层不取。

        Raises
        ------
        ValueError
            ``multiplier`` 非正有限值(防御性 fail-fast,与 G0 期货 fail-closed 一致;
            正常调用方注入的乘数恒有效)。
        """
        cur = _coerce_price(current_price)
        if cur is None:
            return Decimal(0)
        try:
            mult = Decimal(str(multiplier))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError(f"unrealized: multiplier 非法 {multiplier!r}") from exc
        if mult.is_nan() or mult.is_infinite() or mult <= 0:
            raise ValueError(
                f"unrealized: multiplier 必须为正有限值,实得 {multiplier!r}"
                "(应由 futures_helpers.get_multiplier 注入,期货缺乘数已在 G0 fail-closed)"
            )
        # #443 锁:读成本桶须与 apply_trade 写互斥(可重入 RLock)。
        with self._lock:
            cl = self._cost[LONG]
            cs = self._cost[SHORT]
            long_raw = _mtm_single(cl[TODAY], instrument_id, cur) + _mtm_single(
                cl[YESTERDAY], instrument_id, cur
            )
            short_raw = _mtm_single(cs[TODAY], instrument_id, cur) + _mtm_single(
                cs[YESTERDAY], instrument_id, cur
            )
            return (long_raw - short_raw) * mult

    def unrealized_side(
        self,
        instrument_id: str,
        side: str,
        current_price: Any,
        multiplier: float,
    ) -> Decimal:
        """单**侧**(多 / 空)未实现盈亏(含乘数,符号正确),供逐 side 持仓展示用。

        与 :meth:`unrealized` 同源拆分:``unrealized`` = ``unrealized_side(LONG) +
        unrealized_side(SHORT)``(数学恒等)。多头 = ``long_raw × mult``;空头沿用
        ``unrealized`` 的 ``long − short`` 翻号约定 = ``−short_raw × mult``(空头存正量,
        价涨为亏)。``side`` ∈ {``"long"``, ``"short"``}(大小写不敏感),非法 side → 0。
        价无效(None/NaN/Inf/<=0)→ 0(缺行情贡献 0,遵 R3「不假 breach」)。``multiplier``
        非正有限值 fail-fast(与 :meth:`unrealized` 一致,正常调用方经 G0 注入恒有效)。
        """
        s = side.lower()
        if s not in (LONG, SHORT):
            return Decimal(0)
        cur = _coerce_price(current_price)
        if cur is None:
            return Decimal(0)
        try:
            mult = Decimal(str(multiplier))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError(f"unrealized_side: multiplier 非法 {multiplier!r}") from exc
        if mult.is_nan() or mult.is_infinite() or mult <= 0:
            raise ValueError(f"unrealized_side: multiplier 必须为正有限值,实得 {multiplier!r}")
        with self._lock:
            book = self._cost[s]
            raw = _mtm_single(book[TODAY], instrument_id, cur) + _mtm_single(
                book[YESTERDAY], instrument_id, cur
            )
            signed = raw if s == LONG else -raw
            return signed * mult

    def cost_instrument_ids(self) -> list[str]:
        """有 FIFO 成本队列(可算 :meth:`unrealized`)的合约 id 列表(加锁只读快照)。

        供 ``DailyLossGuard`` / 风控遍历期货持仓算未实现盈亏。键 = 柜台**裸合约码**
        (``rb2510``,与 :meth:`apply_trade` 写入口径一致;调用方按需经
        ``futures_helpers.resolve_full_instrument_id`` 补 venue 后缀查行情/乘数)。
        与 :meth:`instrument_ids`(枚举**全部**持仓含快照无成本仓)不同,本方法只列
        **有成本桶**(apply_trade 喂入)的合约 —— 快照重建的隔夜仓无成本、unrealized
        本就贡献 0,不必枚举。锁内取快照,杜绝与 ``apply_trade`` 并发 resize 的竞争。
        """
        with self._lock:
            ids: set[str] = set()
            for side in (LONG, SHORT):
                for period in (TODAY, YESTERDAY):
                    ids.update(self._cost[side][period].keys())
            return list(ids)

    # ── 开平推导(M0 核心) ──────────────────────────────────────
    def plan_offsets(
        self,
        instrument_id: str,
        exchange_id: str,
        side: object,
        volume: int,
        *,
        close_today_first: bool = False,
    ) -> list[tuple[str, int]]:
        """据当前持仓把一笔报单拆成 (CombOffsetFlag, 手数) 列表.

        规则:
        - BUY 优先平掉**空头**反向持仓,SELL 优先平掉**多头**反向持仓,不足部分开仓;
        - SHFE / INE:平仓必须显式区分平今/平昨,默认**平昨优先**
          (``close_today_first=True`` 可改平今优先;平今/平昨手续费口径因品种而异,
          M2 仿真核对);
        - 其它交易所:统一 ``Close``,柜台自动匹配今昨。

        返回列表可能含多项(部分平 + 部分开,或平昨 + 平今 + 开),
        每项对应一笔独立 ``ReqOrderInsert``。``volume`` 必须 > 0。
        """
        if volume <= 0:
            raise ValueError(f"plan_offsets volume 必须 > 0,实得 {volume}")

        ctp_direction = map_nt_side_to_ctp_direction(side)
        # 反向持仓:买单平空头,卖单平多头
        opp_side = SHORT if ctp_direction == CTP_DIRECTION_BUY else LONG
        # 锁内「读持仓 → 拆腿」原子:防与 apply_trade 并发改持仓导致拆腿依据撕裂
        # (position() 经 RLock 可重入)。
        with self._lock:
            opp_today, opp_yd = self.position(instrument_id, opp_side)

            plan: list[tuple[str, int]] = []
            remaining = volume

            if is_close_today_exchange(exchange_id):
                order = (
                    [(CTP_OFFSET_CLOSE_TODAY, opp_today), (CTP_OFFSET_CLOSE_YESTERDAY, opp_yd)]
                    if close_today_first
                    else [(CTP_OFFSET_CLOSE_YESTERDAY, opp_yd), (CTP_OFFSET_CLOSE_TODAY, opp_today)]
                )
                for flag, avail in order:
                    if remaining <= 0 or avail <= 0:
                        continue
                    take = min(remaining, avail)
                    plan.append((flag, take))
                    remaining -= take
            else:
                close_qty = min(remaining, opp_today + opp_yd)
                if close_qty > 0:
                    plan.append((CTP_OFFSET_CLOSE, close_qty))
                    remaining -= close_qty

            if remaining > 0:
                plan.append((CTP_OFFSET_OPEN, remaining))
            return plan


__all__ = ["LONG", "SHORT", "CtpPositionLedger"]
