"""CtpExecState — CTP 执行客户端的纯状态层(M0,可单测).

把 ``CtpExecutionClient`` 中**不依赖 nautilus_trader** 的核心状态与逻辑抽出,
使之在最小环境可 import + 单测:

- **富行情缓存**:``_latest_quotes`` LRU + ``update_quote`` / ``get_rich_quote`` /
  ``get_rich_quote_by_full_id`` / ``get_quote_timestamp`` —— 下单风控取价(对齐华鑫:
  行情走独立缓存,不进 NT ``cache.quote_tick``)。``_latest_quotes`` 以柜台**裸合约码**
  (``rb2510``,见 ``live_data_client.update_quote``)为键;而全局 ``MarketDataView``
  按**全 NT id**(``rb2510.SHFE``)查 → 注册进 MDV 的 provider 须用
  ``get_rich_quote_by_full_id``(全 id→裸码归一),**不是**裸键的 ``get_rich_quote``。
  实际注册由 ``CtpExecutionClient._wire_ctp_rich_quote_provider`` 按期货 venue 路由完成;
- **委托编号反查**(草案 §6.5,华鑫已踩坑;**FrontID 经真机 TTS 修正**):报单回报反查键
  = ``(session_id, order_ref)``(**不含 FrontID**——openctp TTS 回报 FrontID=0 与登录不符,
  含 front 会全 miss);``order_sys_id`` → ClientOrderId;成交回报无 front/session,以
  ``order_sys_id`` 为主键反查。撤单**发送**另存正向表(保留登录 FrontID,§6.4);
- **OrderRef 分配池**:从 ``OnRspUserLogin`` 的 ``MaxOrderRef`` 播种,单调递增;
- 内嵌 :class:`CtpPositionLedger`(开平推导)与 :class:`SettlementConfirmState`
  (每日结算确认 ready 闸门)。

``CtpExecutionClient``(需 nautilus,M1 落地)继承本类并实现 NT 事件发送。
"""

from __future__ import annotations

import logging
import threading
from collections import OrderedDict
from typing import Any, Callable

from my_trader_pkg.adapters.ctp.position_ledger import CtpPositionLedger
from my_trader_pkg.adapters.ctp.quote_tick import CtpQuoteTick
from my_trader_pkg.adapters.ctp.settlement import SettlementConfirmState
from my_trader_pkg.adapters.ctp.types import CtpTradeReport

logger = logging.getLogger(__name__)

_DEFAULT_QUOTE_CACHE_SIZE = 4096

# 委托映射三表上限 (2026-08-28 审计裁决: 长跑会话无淘汰线性增长), 对齐
# execution.py _ctp_seen_trades LRU 的 20000
_MAX_MAP_ENTRIES = 20_000


class CtpExecState:
    """CTP 执行客户端纯状态层(无 nautilus 依赖)。"""

    def __init__(self, *, quote_cache_size: int = _DEFAULT_QUOTE_CACHE_SIZE) -> None:
        # 线程模型注释(审计 C-02):_latest_quotes 的 update_quote 由 tick 回调经
        # dispatch_to_loop 在 loop 线程写入;get_rich_quote* 由下单热路径(loop 线程)读取。
        # 所有访问均在同一 NT loop 线程,当前运行时安全,无需加锁。若未来有跨线程访问需求,
        # 须在此处加 threading.Lock 并在所有读写点使用。
        self._latest_quotes: OrderedDict[str, CtpQuoteTick] = OrderedDict()
        self._quote_cache_size = max(1, int(quote_cache_size))
        # 委托编号映射(SPI 回调在 C++ 线程读、下单在主线程写 → 加锁防并发)
        self._map_lock = threading.RLock()
        # ★ 反查键 = (session_id, order_ref),**不含 FrontID**。真机实测(openctp TTS):
        # OnRtnOrder/OnRtnTrade 回报里 FrontID=0(≠登录 FrontID=1),三层键含 front 会全 miss
        # → 回报被当幽灵单丢弃 → NT 收不到 accept/fill/cancel → 持仓/PnL 失真。SessionID +
        # OrderRef 在单会话内已唯一(OrderRef 单调、跨会话 SessionID 不同),足够且可靠。
        self._order_key_to_client: dict[tuple[int, str], str] = {}
        self._order_sys_id_to_client: dict[str, str] = {}
        # 正向映射 client_order_id → 该单各腿 (front_id, session_id, order_ref)。
        # 与上面的反查表在 register_order_ref **同一把锁内一并写入**,二者不会发散;
        # 撤单发送时若 NT 命令无 OrderSysID,用本表取真实 OrderRef + **登录 FrontID** 走三层键
        # 撤单(§6.4)——撤单发送需原单的登录 FrontID(≠回报里的 0),故正向表保留 front。
        self._client_to_order_keys: dict[str, list[tuple[int, int, str]]] = {}
        # OrderRef 分配池(单调递增,从 MaxOrderRef 播种)
        self._next_order_ref = 1
        # 期货持仓账本 + 每日结算确认
        self.ledger = CtpPositionLedger()
        self.settlement = SettlementConfirmState()
        # 审计 20260915 P2(RESUME 重放 vs 快照竞态):重同步查询窗口内的成交回报缓冲。
        # begin/end 由 client 侧重同步流程在 query_positions 前后于 loop 线程调用。
        self._trade_buffer_active: bool = False
        self._trade_buffer: list[tuple[float, bool, CtpTradeReport]] = []
        self._pos_query_sent_monotonic: float | None = None
        # 判别口径(接管会话收敛,替到达时刻启发式):丢弃仅当「本回报在查询请求发出**前**
        # 到达」且「本次快照确实成功落地」(否则那笔成交必不在快照内,丢弃=漏记敞口)。
        self._pos_snapshot_loaded: bool = False
        self._pos_query_started: bool = False

    # ── 富行情缓存 ──────────────────────────────────────────────
    def update_quote(self, instrument_id: str, tick: CtpQuoteTick) -> None:
        """写入/刷新富行情(LRU,超量淘汰最旧)。"""
        q = self._latest_quotes
        if instrument_id in q:
            q.move_to_end(instrument_id)
        q[instrument_id] = tick
        while len(q) > self._quote_cache_size:
            q.popitem(last=False)

    def get_rich_quote(self, instrument_id: str) -> CtpQuoteTick | None:
        """取最新富行情(无则 None)——按 ``_latest_quotes`` 的**裸合约码**键直查。

        内部调用(如 ``execution._marketable_limit_price``)传裸码(``rb2510``)用本方法;
        注册进全局 ``MarketDataView`` 须改用 :meth:`get_rich_quote_by_full_id`(MDV 按全
        NT id 查,本方法用裸键会 miss)。
        """
        return self._latest_quotes.get(instrument_id)

    def get_rich_quote_by_full_id(self, instrument_id: Any) -> CtpQuoteTick | None:
        """供 ``MarketDataView`` venue 路由注册的 provider:**全 NT id → 裸码**归一后查。

        ``MarketDataView.get_rich_quote`` 按**全 NT id**(``rb2510.SHFE``,下单风控/
        ``get_price_limits`` 传入的就是全 id)调用本 provider,而 ``_latest_quotes`` 以柜台
        **裸合约码**(``rb2510``)为键(``live_data_client.update_quote`` 写入)。两 key 空间
        不一致:直接拿全 id 查必 miss → 期货涨跌停/风控取价静默归 None(本任务要修的 blocker)。
        本方法去掉 ``venue`` 后缀(末个 ``.`` 之前为裸码)再查 ——
        是 §11 B ``futures_helpers.resolve_full_instrument_id``(裸码→全 id)的**逆向** key 归一。

        入参接 str 或 NT ``InstrumentId``(``str()`` 得 ``rb2510.SHFE``);已是裸码(无 ``.``)
        则原样查(**幂等**)。期货裸合约码本身不含 ``.``,按末个 ``.`` 切分安全。
        """
        key = str(instrument_id)
        bare = key.rsplit(".", 1)[0] if "." in key else key
        return self._latest_quotes.get(bare)

    def get_quote_timestamp(self, instrument_id: str) -> int | None:
        tick = self._latest_quotes.get(instrument_id)
        return tick.ts_event if tick is not None else None

    # ── 委托编号映射 / 反查(§6.5) ─────────────────────────────
    def alloc_order_ref(self) -> str:
        """分配一个唯一 OrderRef(单调递增)。

        审计 INT-11:加 ``_map_lock``(与 :meth:`register_order_ref` / ``connection._next_id``
        对称)。当前 HFT Engine 单 loop 线程拓扑(IPC server + NT node + build 同步段无
        await)下并发不可达,但若未来把 build/alloc 移到 ``run_in_executor`` 或多账户多线程
        下单,裸 ``+= 1`` 会 race 出**重复 OrderRef** → 污染三层反查表(回报张冠李戴记到错的
        client_order_id)。零回归预防。
        """
        with self._map_lock:
            ref = str(self._next_order_ref)
            self._next_order_ref += 1
            return ref

    def seed_order_ref(self, max_order_ref: str | int) -> None:
        """用 ``OnRspUserLogin`` 的 MaxOrderRef 播种,后续从其 +1 开始分配。"""
        try:
            base = int(max_order_ref)
        except (TypeError, ValueError):
            logger.warning(
                "seed_order_ref 收到非法 MaxOrderRef=%r,保持 %d",
                max_order_ref,
                self._next_order_ref,
            )
            return
        # 只前进不回退(防重连后 OrderRef 复用)。INT-11:与 alloc_order_ref 同锁(登录回调线程
        # 与下单线程对 _next_order_ref 的读改写互斥)。
        with self._map_lock:
            self._next_order_ref = max(self._next_order_ref, base + 1)

    def register_order_ref(
        self, front_id: int, session_id: int, order_ref: str, client_order_id: str
    ) -> None:
        """登记委托编号 ↔ ClientOrderId(下单时,双向同锁写入)。

        反查表键 = ``(session_id, order_ref)``(不含 FrontID,见 ``__init__`` 注释);
        正向表(撤单发送用)保留三层 ``(front_id, session_id, order_ref)``(需登录 FrontID)。
        """
        fid, sid, oref = int(front_id), int(session_id), str(order_ref)
        rev_key = (sid, oref)
        fwd_key = (fid, sid, oref)
        with self._map_lock:
            self._order_key_to_client[rev_key] = client_order_id
            legs = self._client_to_order_keys.setdefault(client_order_id, [])
            if fwd_key not in legs:  # 幂等:重连重报同腿不重复入表(对齐 R3-5 重连幂等)
                legs.append(fwd_key)
            self._evict_oldest_maps()

    def register_order_sys_id(self, order_sys_id: str, client_order_id: str) -> None:
        """登记 order_sys_id → ClientOrderId(报单回报带回 OrderSysID 时)。"""
        if order_sys_id:
            with self._map_lock:
                self._order_sys_id_to_client[str(order_sys_id)] = client_order_id
                self._evict_oldest_maps()

    def unregister_order_ref(
        self, front_id: int, session_id: int, order_ref: str, client_order_id: str
    ) -> None:
        """回滚一次腿登记(ReqOrderInsert rc!=0 请求未发出时,防幻影腿)。同锁删两张表。

        审计 20260915 P3(幻影腿):insert_order 先登记后发送,rc!=0 时该腿从未到达柜台、
        永无回报 —— 留在正向映射会让多腿撤单对它发注定失败的撤单(cancel_rejected 噪音),
        并抬高「多腿」腿数误判(录入错误连坐判定按腿数算)。反查表只在值仍属本 cid 时删
        (防与重登记竞态误删他人)。
        """
        fid, sid, oref = int(front_id), int(session_id), str(order_ref)
        with self._map_lock:
            if self._order_key_to_client.get((sid, oref)) == client_order_id:
                del self._order_key_to_client[(sid, oref)]
            legs = self._client_to_order_keys.get(client_order_id)
            if legs is not None:
                fwd = (fid, sid, oref)
                if fwd in legs:
                    legs.remove(fwd)
                if not legs:
                    del self._client_to_order_keys[client_order_id]

    def _evict_oldest_maps(self) -> None:
        """三张映射表超上限丢最旧(2026-08-28 审计裁决: 长跑会话无淘汰线性增长)。

        dict 保插入序; 上限对齐 execution.py ``_ctp_seen_trades`` LRU 的 20000。
        活跃单的回报在注册后数秒内到达, 被淘汰概率实际为零。
        """
        # 三表键型异构 (tuple[int,str]/str/str), 显式 Any 注解防 mypy 联合键误报
        maps: tuple[dict[Any, Any], ...] = (
            self._order_key_to_client,
            self._order_sys_id_to_client,
            self._client_to_order_keys,
        )
        for m in maps:
            while len(m) > _MAX_MAP_ENTRIES:
                oldest = next(iter(m))
                del m[oldest]

    def is_registered_order_sys_id(self, order_sys_id: str) -> bool:
        """该 OrderSysID 是否为柜台回报登记过的**真实**委托号(非合成占位号)。

        撤单发送前用于区分 NT 订单 ``venue_order_id`` 是真 OrderSysID,还是
        ``nt_events._ensure_nt_order_accepted`` / ``emit_trade_report`` 在「柜台 ACCEPT/
        成交回报未带 OrderSysID」时合成的占位号(``PENDING-{coid}`` /
        ``UNRESOLVED-{tradeid}``,审计 P2)。真实 sysid 只会经
        :meth:`register_order_sys_id`(柜台回报携 OrderSysID 时,见 connection.py)入表,
        合成占位号永不入表 → 据此可靠判别,**不依赖脆弱的字符串前缀嗅探**。
        """
        if not order_sys_id:
            return False
        with self._map_lock:
            return str(order_sys_id) in self._order_sys_id_to_client

    def resolve_client_order_id_by_order(
        self, front_id: int, session_id: int, order_ref: str
    ) -> str | None:
        """报单回报反查 → ClientOrderId。

        **键只用 (session_id, order_ref),忽略 front_id**:openctp TTS 的 OnRtnOrder 回报
        FrontID=0 与登录值不符,含 front 会全 miss。``front_id`` 形参保留仅为调用方签名兼容。
        """
        with self._map_lock:
            return self._order_key_to_client.get((int(session_id), str(order_ref)))

    def resolve_client_order_id_by_trade(self, order_sys_id: str, order_ref: str) -> str | None:
        """成交回报反查:OrderSysID 为主键;退化用 order_ref 扫描(无 front/session)。

        成交回报无 front/session,OrderSysID 优先;OrderSysID 缺失时按 order_ref
        在三层表里找唯一匹配(多 session 命中则放弃,返回 None 防张冠李戴)。
        在锁内迭代映射快照,杜绝与主线程 register_* 写入并发时
        "dictionary changed size during iteration"(审计 P2)。
        """
        with self._map_lock:
            cid = self._order_sys_id_to_client.get(str(order_sys_id))
            if cid is not None:
                return cid
            if not order_ref:
                return None
            matches = {
                v for (sid, oref), v in self._order_key_to_client.items() if oref == str(order_ref)
            }
        if len(matches) == 1:
            return next(iter(matches))
        return None

    def resolve_order_keys_by_client(self, client_order_id: str) -> list[tuple[int, int, str]]:
        """正向反查:client_order_id → 该单各腿 (front_id, session_id, order_ref)。

        撤单时若 NT 命令无 ``venue_order_id``(订单尚未拿到 OrderSysID,仍 INITIALIZED),
        用本表取回真实 OrderRef 走 (FrontID,SessionID,OrderRef) 三层键撤单(设计 §6.4)。
        返回锁内快照副本(防与下单线程 ``register_order_ref`` 并发修改时被外部改动污染)。
        无登记返回空列表。
        """
        with self._map_lock:
            return list(self._client_to_order_keys.get(client_order_id, ()))

    # ── 重同步成交缓冲(审计 20260915 P2:RESUME 重放 vs 快照竞态) ──
    # 由具体宿主(CtpTraderConnection)提供 handle_trade_report;本类经混合继承解析调用。
    handle_trade_report: Callable[[CtpTradeReport], None]

    def begin_trade_buffering(self) -> None:
        """开启成交回报缓冲(重同步 query_positions 前,client 侧在 loop 线程调用)。"""
        self._trade_buffer_active = True
        self._trade_buffer = []
        self._pos_snapshot_loaded = False
        self._pos_query_started = False

    def end_trade_buffering(self) -> tuple[int, int]:
        """关闭缓冲并按判别口径处置缓冲回报;返回 ``(dropped, replayed)``。

        仅把**查询请求发出前**已到达、且本次快照确实成功落地的回报判为快照内重放
        (丢弃防双记)。请求发出后到达的回报无法仅凭到达时间区分"续传重放"与"快照后
        的新成交",一律补放 —— 误记账会在下次快照校正,丢成交则会让本地敞口低估并
        可能放行危险新单;查询失败/超时(快照未落地)也一律补放。调用方须在
        query_positions 的 finally 中调用(含 raise 路径)。
        """
        self._trade_buffer_active = False
        buffered = self._trade_buffer
        self._trade_buffer = []
        dropped = replayed = 0
        for _arrival, after_query_start, report in buffered:
            if self._pos_snapshot_loaded and not after_query_start:
                dropped += 1
                continue
            replayed += 1
            self.handle_trade_report(report)
        if buffered:
            logger.warning(
                "CTP 重同步缓冲成交 %d 笔:丢弃 %d(判已在快照内,防双记),补放 %d",
                len(buffered),
                dropped,
                replayed,
            )
        return dropped, replayed


__all__ = ["CtpExecState"]
