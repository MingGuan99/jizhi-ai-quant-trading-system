"""UDSConnector —— NautilusTrader MessageBus → IPC 桥接

把 NautilusTrader MessageBus 的订单/持仓/行情事件通过 EventBridge 转到 IPC.

仅在 ``nautilus_trader`` 可用时才有实际作用；导入失败时 NautilusBridgeActor
退化为普通 object，允许在 --fake-quotes 或非 Nautilus 模式下安全导入.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
from typing import Any, cast

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.nt_event_utils import nt_event_to_dict
from my_trader_pkg.market.tick_diff_suppressor import EventBridge, record_quote_event

from nautilus_trader.common import DataActor as _NTActor, DataActorConfig
from nautilus_trader.model import ActorId

_DataActorConfig: type[Any] | None

try:
    # rc7/rc8 的 pyo3 DataActor.__new__ 只接受公开的 DataActorConfig；
    # bridge、skip_quotes 和分片参数属于项目构造层，不能透传到基类。
    from nautilus_trader.config import DataActorConfig as _DataActorConfig
except ImportError:  # pragma: no cover - 仅无 NT 的导入探针
    _DataActorConfig = None

_NAUTILUS_OK = True

logger = logging.getLogger(__name__)


def _metric_safe(attr: str, op: str, value: int) -> None:
    """只看行情额度指标打点（9100 /metrics）；registry 不可用时静默，不拖累刷新。"""
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        if op == "set":
            metric.set(float(value))
        else:
            metric.inc(by=value)
    except Exception:
        logger.debug("只看行情额度指标 %s 打点失败 (non-fatal)", attr, exc_info=True)


class NautilusBridgeActor(_NTActor):
    """把 NautilusTrader MessageBus 的订单/持仓/行情事件转到 IPC.

    仅在 ``nautilus_trader`` 可用时才有实际作用；否则 :class:`Actor` 退化为 ``object``，
    这个类仍可被实例化但不会被 Nautilus 注册（导入不会抛错）.

    订阅的主题：
      - ``events.order.*``    → EventBridge.publish_order_event
      - ``events.position.*`` → EventBridge.publish_position_update
      - ``data.quotes.*``    → EventBridge.publish_quote (R2-5.1-node, 2026-04-26)
      - ``data.book.*``      → 缓存 N 档深度,在 _on_quote 时合并进 wire
        (R-Level2-Unify, 2026-05-12) 让 QMT 5档 / 华鑫 L1 / 华鑫 L2
        共用同一前端 L2 流水线 —— NT QuoteTick 只携 1 档,需要从 OrderBookDepth
        补齐 N 档数组才能驱动 compute_all_metrics + aggregate_10_to_5。
    """

    # 单个 actor 最多缓存的标的数。超出时丢弃最旧的(简单 FIFO,不严格 LRU)。
    # 实际生产用户关注标的数 ≪ 1024,Sharded 模式下每个 actor 还会再分片。
    _DEPTH_CACHE_MAX_INSTRUMENTS: int = 1024
    # 「只看行情」标的（运行期补注册、只供行情）的**并发**订阅预算 = 同时在看的
    # 只数（已订阅 + 注册在途），不是生命周期累计：前端不再关注即退订归还额度。
    # 每只约 1 条/3s 转换开销，200 只覆盖自选 + 单股页 + 一个股票池页同时在看；
    # 2026-12-04 现场累计额度耗尽（201 = 启动标的 + 200）后新标的恒无行情，故改并发。
    _RUNTIME_REGISTRATION_MAX: int = 200
    # 合约注册请求无回包（客户端异常 / 不可合成 / 请求丢失）时的重试退避：
    # 首次 10s，逐次翻倍，封顶 300s；仍被关注才重试，取消关注即放弃并归还额度。
    _RUNTIME_REQUEST_RETRY_BASE_SEC: float = 10.0
    _RUNTIME_REQUEST_RETRY_MAX_SEC: float = 300.0
    # 最多请求次数（含首次）：第 6 次请求后再等一个封顶窗口（10+20+40+80+160+300s，约 10 分钟）仍未完成即放弃、归还额度。
    _RUNTIME_REQUEST_MAX_ATTEMPTS: int = 6

    def __new__(
        cls,
        *args: Any,
        config: Any | None = None,
        **kwargs: Any,
    ) -> NautilusBridgeActor:
        """以公开 ``DataActorConfig`` 构造 pyo3 基类，再由项目层消费桥参数。

        rc7/rc8 的 ``DataActor.__new__`` 是 pyo3 入口，直接调用
        ``NautilusBridgeActor(bridge=...)`` 会把 ``bridge`` 当成基类关键字并在
        ``__new__`` 阶段抛 ``TypeError``。这里显式只向 NT 传配置；其余参数留给
        ``__init__``，同时保留测试/旧调用方的 ``bridge=`` 关键字形态。
        """
        del args, kwargs  # 业务参数由 __init__ 消费，不得进入 NT __new__。
        if _NAUTILUS_OK:
            if config is None and _DataActorConfig is not None:
                config = _DataActorConfig()
            return cast(Any, _NTActor).__new__(cls, config)
        return object.__new__(cls)

    def __init__(
        self,
        bridge: EventBridge,
        *,
        skip_quotes: bool = False,
        config: Any | None = None,
    ) -> None:
        if _NAUTILUS_OK:
            if config is None and _DataActorConfig is not None:
                config = _DataActorConfig()
            super().__init__(config)
        self._bridge = bridge
        self._skip_quotes = skip_quotes
        self._business_events: Any = None
        self._business_source: Any = None
        self._shard_index = 0
        self._subscribed_topics: list[tuple[str, Any]] = []
        # 同标的最近一次 OrderBookDepth 的 N 档数组缓存。
        # 结构: {instrument_id: {"bid_prices":[...], "bid_sizes":[...],
        #                        "ask_prices":[...], "ask_sizes":[...]}}
        # 在 _on_book_depth 写入,在 _on_quote 合并到 wire dict 后再 publish_quote。
        # Actor 回调由 NT data engine 串行调度,无需加锁。
        self._depth_cache: dict[str, dict[str, list[float]]] = {}
        # 分片模式下只看行情额度由 0 号分片裁决，其余分片跟随（见 NautilusBridgePool）。
        self._runtime_leader: NautilusBridgeActor | None = None
        # 业务持仓快照（券商权威经业务交付源）里数量 > 0 的标的；只看行情额度回收时保留。
        # 业务持仓快照中数量非 0 的持仓：(account_id, position_id) → instrument_id。
        # 按持仓记键而非按标的：同一标的多持仓 / 多账户时，单个清零不误判整只无仓。
        self._held_positions: dict[tuple[str, str], str] = {}

    def set_business_events(self, delivery: Any) -> None:
        self._business_events = delivery
        if delivery.source is None:
            raise RuntimeError("UDS桥必须绑定已装配的业务源")
        self._business_source = delivery.source
        if self._shard_index == 0:
            self._business_source.bind_event_bridge(self._bridge)

    def set_business_source(self, source: Any) -> None:
        self._business_source = source
        self.set_business_events(source.delivery)

    def on_start(self) -> None:
        delivery = self._business_events
        if delivery is None:
            raise RuntimeError("订单/持仓桥未绑定正式业务交付源")
        # 分片只拆行情；订单/持仓出口只有一个写者。
        if self._shard_index == 0:
            delivery.subscribe("web-orders", self._on_order)
            delivery.subscribe_positions("web-positions", self._on_position)
        self._quote_subscriptions: set[Any] = set()
        self._init_runtime_watch_state()
        self._refresh_subscriptions()
        if not self._business_source.simulation:
            from datetime import timedelta

            self.clock.set_timer(
                name="web-market-subscriptions",
                interval=timedelta(seconds=1),
                callback=self.on_time_event,
            )

    def _init_runtime_watch_state(self) -> None:
        """只看行情标的的并发预算状态（``on_start`` 时复位）。"""
        # 本桥持有的只看行情订阅（``_quote_subscriptions`` 的子集），每只占一个额度。
        self._runtime_subscriptions: set[Any] = set()
        # 注册在途：iid → (最近一次请求的单调时刻, 已请求次数)；在途同样占额度。
        self._instrument_requests: dict[Any, tuple[float, int]] = {}
        # 因额度满被拒、尚未补上的标的：每次被拒只记一条告警 / 一次计数。
        self._runtime_rejected: set[str] = set()
        # 非股票代码段只提示一次（仍被关注期间不重复刷日志）。
        self._runtime_non_stock: set[str] = set()
        # 重试用尽而放弃注册的标的：不占额度、不再刷日志；取消关注后再关注即重来。
        self._runtime_gave_up: set[str] = set()
        self._runtime_in_use_published: int | None = None

    def _runtime_watch_in_use(self) -> int:
        """当前占用的只看行情额度 = 已订阅 + 注册在途。"""
        return len(self._runtime_subscriptions) + len(self._instrument_requests)

    def _refresh_subscriptions(self) -> None:
        if self._skip_quotes:
            return
        from nautilus_trader.model import InstrumentId, BookType

        from my_trader_pkg.adapters.common.market_only_instruments import is_market_only
        from my_trader_pkg.market import tick_diff_suppressor as _ticks

        watched = set(self._bridge._watched_instruments)
        # 前端关注 ∪ 显式录制 allowlist：只看行情标的只因这两者保留订阅。
        keep = watched | set(_ticks._record_allowlist())
        # 录制视图即 xtdata 订阅集（共享视图），本桥订阅的只看行情标的也在其中 ——
        # 若它们因此成为候选，会被自己的订阅永久留住、额度永不归还；故只看行情标的
        # 不从录制视图入选。策略对同一标的的订阅由 DataEngine 按订阅者计数保住
        # （本桥退订不会下发到 xtdata，2026-12-04 rc8 LiveNode 实测）。
        recording_view = {
            value
            for value in set(_ticks._record_subscription_view or ())
            if not is_market_only(value)
        }
        self._release_runtime_subscriptions(keep)
        candidates = keep | recording_view
        for value in tuple(candidates):
            iid = InstrumentId.from_str(value)
            if iid in self._quote_subscriptions:
                continue
            # Backtest 的正式 simulation source 可能在 DataActor cache 暴露元数据前
            # 已经注册了 watched 标的；允许该明确候选先完成订阅。实盘仍保持
            # cache.instrument() 保护，未知 watched 标的不会触发盲订阅。
            if self.cache.instrument(iid) is None and not getattr(
                self._business_source, "simulation", False
            ):
                # 只为前端关注发注册请求；录制视图（含策略订阅进 xtdata 的标的）不触发，
                # 不占只看行情额度，也不把它们变成只供行情。
                if value in watched:
                    self._request_watched_instrument(iid)
                continue
            # 只看行情标的（运行期补注册）占并发额度；启动 / 真 provider 注册的不占。
            if is_market_only(value):
                if not self._take_runtime_slot(iid):
                    continue
            else:
                # 启动标的走「启动期竞态」重投分支注册成功时不登记只看行情：在途登记
                # 照样摘除，否则它在被关注期间一直白占一个额度（审计 P3）。
                self._instrument_requests.pop(iid, None)
            self.subscribe_quotes(iid)
            self.subscribe_book_depth(iid, BookType.L2_MBP, depth=10)
            self._quote_subscriptions.add(iid)
        self._publish_runtime_watch_in_use()

    def _runtime_granted_by_leader(self) -> set[Any] | None:
        """跟随分片：返回 0 号分片当前持有的只看行情订阅集；0 号 / 单实例返回 None。"""
        leader = self._runtime_leader
        if leader is None:
            return None
        return leader.runtime_watch_granted()

    def runtime_watch_granted(self) -> set[Any]:
        """本分片当前持有的只看行情订阅集（跟随分片读 0 号的裁决；未启动时为空集）。"""
        granted = self._runtime_subscriptions if hasattr(self, "_runtime_subscriptions") else None
        return granted if isinstance(granted, set) else set()

    def _take_runtime_slot(self, iid: Any) -> bool:
        """只看行情标的订阅前占额度；注册在途转为已订阅时额度原样转移。"""
        granted = self._runtime_granted_by_leader()
        if granted is not None:
            # 分片各自记账会在超订时各选一批、互相错开（审计 P2-3）：跟随 0 号分片的
            # 裁决，0 号已订的才订，拒绝日志 / 计数只由 0 号出。
            if iid not in granted:
                return False
            self._runtime_subscriptions.add(iid)
            return True
        # 先摘在途登记（有则额度转移），再判剩余额度。
        if (
            self._instrument_requests.pop(iid, None) is None
            and self._runtime_watch_in_use() >= self._RUNTIME_REGISTRATION_MAX
        ):
            self._reject_runtime_watch(iid)
            return False
        self._runtime_subscriptions.add(iid)
        self._runtime_rejected.discard(str(iid))
        return True

    def _release_runtime_subscriptions(self, keep: set[str]) -> None:
        """不再被任何关注方引用的只看行情标的：退订并归还额度。

        只动本桥自己持有的只看行情订阅；启动 / 真注册标的不在此列。持仓标的即使
        无人关注也保留（估值需要行情）。退订只撤本桥这一个订阅者：策略 / 持仓订阅器
        （``HeldPositionSubscriber``）若也订阅了同一标的，DataEngine 按订阅者计数不会
        下发退订，xtdata 侧保持供数（2026-12-04 rc8 LiveNode 双订阅者实测，见 e2e）。
        """
        for iid in [i for i in self._instrument_requests if str(i) not in keep]:
            # 迟到的注册回包只落 cache，不再订阅；额度立即归还。
            del self._instrument_requests[iid]
        self._runtime_rejected.intersection_update(keep)
        self._runtime_non_stock.intersection_update(keep)
        self._runtime_gave_up.intersection_update(keep)
        granted = self._runtime_granted_by_leader()
        released: list[str] = []
        for iid in tuple(self._runtime_subscriptions):
            if granted is not None:
                if iid in granted:
                    continue
            elif str(iid) in keep or self._holds_open_position(iid):
                continue
            # 先摘账再退订：单只退订异常不得卡住之后每一轮刷新（审计 P3）。
            self._runtime_subscriptions.discard(iid)
            self._quote_subscriptions.discard(iid)
            self._depth_cache.pop(str(iid), None)
            try:
                self.unsubscribe_quotes(iid)
                self.unsubscribe_book_depth(iid)
            except Exception:
                logger.exception("只看行情标的退订异常（额度已归还）: %s", iid)
            released.append(str(iid))
        if released:
            logger.info(
                "只看行情标的已无关注方，退订并归还额度 %d 只（在用 %d/%d）: %s",
                len(released),
                self._runtime_watch_in_use(),
                self._RUNTIME_REGISTRATION_MAX,
                ",".join(sorted(released)[:20]),
            )
            if self._shard_index == 0:
                _metric_safe("hx_runtime_watch_released_total", "inc", len(released))

    def _holds_open_position(self, iid: Any) -> bool:
        """该标的是否有未平持仓；读不到时按「有」处理（宁可不归还也不断估值行情）。

        两个来源取并：业务交付源的持仓快照（``_on_position``，券商权威持仓经此落地，
        覆盖 NT 对账因缺合约丢弃的持仓）与 NT cache 的未平持仓。
        """
        if str(iid) in self._held_positions.values():
            return True
        try:
            return int(self.cache.positions_open_count(instrument_id=iid)) > 0
        except Exception:
            logger.debug("持仓查询失败，%s 暂不归还只看行情额度", iid, exc_info=True)
            return True

    def _reject_runtime_watch(self, iid: Any) -> None:
        """额度满：本次不订阅；仍被关注则每秒刷新时自动重判，有空额即补上。"""
        code = str(iid)
        if code in self._runtime_rejected:
            return
        self._runtime_rejected.add(code)
        logger.warning(
            "只看行情标的并发额度已满（在用 %d/%d），%s 暂无实时行情；"
            "取消其他标的关注（关页面 / 移出自选）后自动补上",
            self._runtime_watch_in_use(),
            self._RUNTIME_REGISTRATION_MAX,
            iid,
        )
        if self._shard_index == 0:
            _metric_safe("hx_runtime_watch_rejected_total", "inc", 1)

    def _publish_runtime_watch_in_use(self) -> None:
        if self._shard_index != 0:
            return
        in_use = self._runtime_watch_in_use()
        if in_use != self._runtime_in_use_published:
            self._runtime_in_use_published = in_use
            _metric_safe("hx_runtime_watch_in_use", "set", in_use)

    def _runtime_request_backoff(self, attempts: int) -> float:
        base = self._RUNTIME_REQUEST_RETRY_BASE_SEC * (2 ** max(attempts - 1, 0))
        return float(min(base, self._RUNTIME_REQUEST_RETRY_MAX_SEC))

    def _request_watched_instrument(self, iid: Any) -> None:
        """前端关注的 A 股不在 cache 时，向合成合约客户端请求注册。

        2026-11-24 现场：桌面引擎只注册启动标的（600000.SH），前端切到 300750.SZ
        后桥接永不订阅，界面「行情断流」而 xtdata 全推仍在。注册成功后下一轮
        刷新（1s 定时器）即走正常订阅。只由 0 号分片发请求；非股票代码段不请求。

        2026-12-04 起：注册在途占只看行情的并发额度；请求抛错或迟迟无回包时按
        退避（10s 起翻倍）重试，不再「一次失败永久无行情」；共 6 次仍未完成则放弃并
        归还额度（取消关注后再关注重来）；标的不再被关注即放弃请求并归还额度
        （``_release_runtime_subscriptions``）。
        """
        if self._shard_index != 0 or str(iid) in self._runtime_gave_up:
            return
        now = clock.monotonic_sec()
        pending = self._instrument_requests.get(iid)
        if pending is None:
            from my_trader_pkg.adapters.common.a_share_market_rules import is_a_share_stock

            if not is_a_share_stock(str(iid)):
                if str(iid) not in self._runtime_non_stock:
                    self._runtime_non_stock.add(str(iid))
                    logger.info(
                        "关注标的 %s 非沪深北股票代码段，不做运行期合约注册（界面无实时行情）",
                        iid,
                    )
                return
            if self._runtime_watch_in_use() >= self._RUNTIME_REGISTRATION_MAX:
                self._reject_runtime_watch(iid)
                return
            attempts = 0
        else:
            last, attempts = pending
            waited = now - last
            if waited < self._runtime_request_backoff(attempts):
                return
            if attempts >= self._RUNTIME_REQUEST_MAX_ATTEMPTS:
                # 重试用尽（约 10 分钟）：放弃并归还额度，避免永久占额与刷屏；
                # 取消关注后再关注会重新开始。
                del self._instrument_requests[iid]
                self._runtime_gave_up.add(str(iid))
                logger.warning(
                    "关注标的 %s 合约注册 %d 次均未完成，放弃并归还额度（界面无实时行情；"
                    "取消关注后再关注可重试，或检查合成合约客户端）",
                    iid,
                    attempts,
                )
                return
            logger.warning("关注标的 %s 合约注册 %.0fs 未完成，第 %d 次重试", iid, waited, attempts)
        from nautilus_trader.model import ClientId

        from my_trader_pkg.engine.live_node_compat import SYNTHETIC_INSTRUMENT_CLIENT_KEY

        self._instrument_requests[iid] = (now, attempts + 1)
        self._runtime_rejected.discard(str(iid))
        try:
            self.request_instrument(iid, client_id=ClientId(SYNTHETIC_INSTRUMENT_CLIENT_KEY))
        except Exception as exc:
            retry_in = self._runtime_request_backoff(attempts + 1)
            if attempts == 0:
                logger.exception("关注标的合约注册请求失败（%.0fs 后重试）: %s", retry_in, iid)
            else:
                # 堆栈只在首次打；重试失败只记一行。
                logger.warning(
                    "关注标的合约注册请求再次失败（%.0fs 后重试）: %s: %r", retry_in, iid, exc
                )

    def on_time_event(self, event: Any) -> None:
        self._refresh_subscriptions()

    def on_quote(self, event: Any) -> None:
        self._on_quote(event)

    def on_book_depth(self, event: Any) -> None:
        self._on_book_depth(event)

    def on_stop(self) -> None:
        source = self._business_source
        if source is not None and not source.simulation:
            self.clock.cancel_timer("web-market-subscriptions")
        for iid in getattr(self, "_quote_subscriptions", ()):
            self.unsubscribe_quotes(iid)
            self.unsubscribe_book_depth(iid)
        delivery = self._business_events
        if delivery is not None and self._shard_index == 0:
            delivery.unsubscribe("web-orders")
            delivery.unsubscribe_positions("web-positions")

    def _on_order(self, event: Any) -> None:
        source = self._business_source
        if source is None:
            raise RuntimeError("订单wire投影未绑定业务源")
        wire = source.order_wire(event)
        if wire is not None:
            self._bridge.publish_order_event(wire)

    def _note_held_position(self, data: dict[str, Any], quantity: Any) -> None:
        """按持仓快照/事件维护「有仓持仓」表（只看行情额度回收时保留其标的）。

        键 = (account_id, position_id)；缺 position_id 时退化为 (account_id, instrument_id)。
        """
        instrument_id = data.get("instrument_id")
        if not instrument_id:
            return
        key = (
            str(data.get("account_id") or ""),
            str(data.get("position_id") or instrument_id),
        )
        try:
            held = float(quantity or 0.0) != 0.0
        except (TypeError, ValueError):
            held = True  # 数量读不懂：宁可保留行情
        # 类限定调用 + hasattr 三元：只绑 _bridge 的最小替身（持仓事件契约钉）同样可驱动。
        held_positions = self._held_positions if hasattr(self, "_held_positions") else None
        if not isinstance(held_positions, dict):
            held_positions = {}
            self._held_positions = held_positions
        if held:
            held_positions[key] = str(instrument_id)
        else:
            held_positions.pop(key, None)

    def _on_position(self, event: Any) -> None:
        data = nt_event_to_dict(event)
        # BusinessEventDelivery 的持仓消费者接收的是已耐久化的完整快照，
        # 不是 MessageBus 的 Position* 事件；快照没有 ``type``，但必须保留
        # position_id/instrument_id/quantity 等字段，不能被事件类型过滤吞掉。
        if isinstance(event, dict) and data.get("position_id") and data.get("instrument_id"):
            unrealized = data.get("unrealized_pnl")
            NautilusBridgeActor._note_held_position(self, data, data.get("quantity"))
            self._bridge.publish_position_update(
                {
                    "instrument_id": data.get("instrument_id", ""),
                    "account_id": data.get("account_id", ""),
                    "side": str(data.get("side", "LONG")),
                    "quantity": float(data.get("quantity", 0.0) or 0.0),
                    "avg_entry_price": float(data.get("avg_entry_price", 0.0) or 0.0),
                    "realized_pnl": float(data.get("realized_pnl", 0.0) or 0.0),
                    "unrealized_pnl": None if unrealized is None else float(unrealized),
                    "valuation_available": bool(
                        data.get("valuation_available", unrealized is not None)
                    ),
                    "margin_used": float(data.get("margin_used", 0.0) or 0.0),
                    "timestamp_ns": int(data.get("timestamp_ns", 0) or 0),
                }
            )
            return
        if data.get("type") not in {"PositionOpened", "PositionChanged", "PositionClosed"}:
            # PositionAdjusted 只描述资金/公司行为增量，没有可用的持仓快照字段。
            # 禁止用默认值伪造 LONG/0 更新覆盖前端的真实仓位。
            return
        entry = str(data.get("entry", "BUY"))
        NautilusBridgeActor._note_held_position(
            self, data, 0.0 if data.get("type") == "PositionClosed" else data.get("quantity")
        )
        self._bridge.publish_position_update(
            {
                "instrument_id": data.get("instrument_id", ""),
                "account_id": data.get("account_id", ""),
                "side": "LONG" if entry == "BUY" else "SHORT",
                "quantity": float(data.get("quantity", 0.0) or 0.0),
                "avg_entry_price": float(data.get("avg_px_open", 0.0) or 0.0),
                "realized_pnl": float(data.get("realized_pnl", 0.0) or 0.0),
                "unrealized_pnl": float(data.get("unrealized_pnl", 0.0) or 0.0),
                "margin_used": 0.0,
                "timestamp_ns": int(data.get("ts_event", 0) or 0),
            }
        )

    def _on_quote(self, event: Any) -> None:  # pragma: no cover
        try:
            # 早期 watch-list 过滤: 不在前端订阅集中, 直接早 return, 不走
            # ``nt_quote_tick_to_wire`` / depth 合并 / ``publish_quote`` 的
            # diff+throttle 状态维护. 省 26k 全推 × 100/s ≈ 2.4M op/min 的纯
            # 无效 CPU. 从 NT event 直接读 instrument_id, 不依赖先建 wire.
            inst_attr = getattr(event, "instrument_id", None)
            inst_str = str(inst_attr) if inst_attr is not None else ""
            if inst_str and not self._bridge.is_instrument_watched(inst_str):
                # 审计 F-006 (PR#3383 合并后独立审计): 未关注标的不再让
                # MT_RECORD_QUOTES 连坐零录制 —— 早退前把最小字段集喂给
                # 录制器（top-of-book 标量; 录制未开启时近零开销）。
                record_quote_event(event)
                return

            from my_trader_pkg.adapters.nautilus_to_wire import nt_quote_tick_to_wire

            nt_dict = _event_to_dict(event)
            wire = nt_quote_tick_to_wire(nt_dict)
            if wire is None:
                return
            self._merge_depth_into_wire(wire)
            _merge_extras_into_wire(wire)
            self._bridge.publish_quote(wire)
        except Exception:
            logger.exception("_on_quote: 事件处理异常")

    def _on_book_depth(self, event: Any) -> None:  # pragma: no cover
        """OrderBookDepth10 回调:提取 N 档存入本地缓存。

        NT QuoteTick 只携 top-1,本身无法驱动 L2 流水线(compute_all_metrics
        与 aggregate_10_to_5)。本回调把同标的最近一次 N 档数组缓存下来,
        ``_on_quote`` 时合并到 wire dict —— 既保留 publish_quote 的差分/节流
        语义(签名只看 top-1 字段),又能让前端拿到完整深度。

        华鑫 L1/L2 与 QMT MiniQMT 都会通过各自的适配器把 OrderBookDepth10 喂入
        NT DataEngine,主题统一在 ``data.book.*``,本回调一次性接住三种源。
        """
        try:
            # 同 _on_quote: 早期 watch-list 过滤. depth 缓存只对前端订阅的
            # 标的有意义, 全市场全推 × 10 档全缓存属于纯内存浪费.
            inst_attr = getattr(event, "instrument_id", None)
            inst_str_early = str(inst_attr) if inst_attr is not None else ""
            if inst_str_early and not self._bridge.is_instrument_watched(inst_str_early):
                return

            inst, bp, bs, ap, asz = _extract_depth_arrays(event)
            if not inst or (not bp and not ap):
                return
            self._depth_cache[inst] = {
                "bid_prices": bp,
                "bid_sizes": bs,
                "ask_prices": ap,
                "ask_sizes": asz,
            }
            # 简单 FIFO 淘汰:超过 _DEPTH_CACHE_MAX_INSTRUMENTS 时丢最旧的。
            # dict 在 Python 3.7+ 保持插入顺序,iter(dict) 拿到的就是最旧 key。
            while len(self._depth_cache) > self._DEPTH_CACHE_MAX_INSTRUMENTS:
                try:
                    oldest = next(iter(self._depth_cache))
                except StopIteration:
                    break
                del self._depth_cache[oldest]
        except Exception:
            logger.exception("_on_book_depth: 事件处理异常")

    def _merge_depth_into_wire(self, wire: dict[str, Any]) -> None:
        """把同标的最近一次 depth 缓存合并进 quote wire dict。

        ``nt_quote_tick_to_wire`` 出来的 wire 里已经有 ``bid_prices=[bid]``
        (1 档)。如果有更深的 depth 缓存(华鑫 L2 10 档 / QMT 5 档),
        覆盖之;否则保留 1 档兜底。

        D-2′ (2026-09-05): NT book 缓存 miss 时回退读 ``quote_depth_cache``
        (L1 五档旁路 —— xtquant L1 全推已不构建 OrderBookDepth10, 桥接
        ``_on_book_depth`` 无事件 → 本回退是 L1 模式五档的唯一来源;
        L2/华鑫 book 事件路径不变, 两源同标的 latest-wins)。
        """
        inst = wire.get("instrument_id")
        if not inst:
            return
        cached = self._depth_cache.get(inst)
        if not cached:
            try:
                from my_trader_pkg.adapters.quote_depth_cache import get_depth

                cached = get_depth(str(inst))
            except Exception:
                logger.debug("quote_depth_cache 回退读取失败 (保留 1 档兜底)", exc_info=True)
        if not cached:
            return
        bp = cached.get("bid_prices") or []
        if not bp:
            return
        wire["bid_prices"] = list(bp)
        wire["bid_sizes"] = list(cached.get("bid_sizes") or [])
        wire["ask_prices"] = list(cached.get("ask_prices") or [])
        wire["ask_sizes"] = list(cached.get("ask_sizes") or [])


def _extract_depth_arrays(
    event: Any,
) -> tuple[str, list[float], list[float], list[float], list[float]]:
    """从 OrderBookDepth10 / OrderBookDelta 提取 N 档 (price, size) 数组。

    NT 的 ``OrderBookDepth10.bids`` / ``.asks`` 是 ``BookOrder`` 列表,
    每个 BookOrder 有 ``.price`` 和 ``.size`` 属性。价格 ≤0 视为占位填充,
    过滤掉只保留有效档。

    Returns
    -------
    (instrument_id, bid_prices, bid_sizes, ask_prices, ask_sizes)
        instrument_id 为空字符串时调用方应跳过。
    """
    try:
        inst_attr = getattr(event, "instrument_id", None)
        if inst_attr is None:
            return "", [], [], [], []
        inst = str(inst_attr)
        bids = getattr(event, "bids", None)
        asks = getattr(event, "asks", None)

        def _to_pairs(orders: Any) -> tuple[list[float], list[float]]:
            prices: list[float] = []
            sizes: list[float] = []
            if not orders:
                return prices, sizes
            for o in orders:
                try:
                    p = float(getattr(o, "price", 0) or 0)
                    s = float(getattr(o, "size", 0) or 0)
                except (TypeError, ValueError):
                    logger.debug("uds_connector: 档位价格/数量非法, 跳过该档: %r", o, exc_info=True)
                    continue
                if p <= 0:
                    continue
                prices.append(p)
                sizes.append(s)
            return prices, sizes

        bp, bs = _to_pairs(bids)
        ap, asz = _to_pairs(asks)
        return inst, bp, bs, ap, asz
    except Exception:
        return "", [], [], [], []


def _event_to_dict(event: Any) -> dict[str, Any]:
    """NT 事件 → dict. 委托给 nt_event_utils.nt_event_to_dict."""
    return nt_event_to_dict(event)


def _merge_extras_into_wire(wire: dict[str, Any]) -> None:
    """把 ``quote_extras_cache`` 里的扩展字段合并到 quote wire dict.

    ``nt_quote_tick_to_wire`` 出来的 wire 里 ``last_price`` 是 ``bid_price`` 兜底
    （NT QuoteTick 没 last 字段）.行情适配器（xtdata / 华鑫）若已写入扩展缓存,
    这里覆盖 ``last_price`` / ``volume`` / ``turnover`` / ``open`` / ``high`` /
    ``low`` / ``pre_close`` / ``num_trades`` 等字段, 让前端拿到**真**成交价及全量
    分时摘要.

    覆盖规则：缓存里有的字段直接覆盖；缓存里 0/None 的字段保留 wire 现值；
    D-7：若 extras 有有效交易所 ``timestamp_ns``，则覆盖 wire（优先交易所时间，
    不再「wire 已有则不覆盖」——适配器侧已把 tick ``time`` 写入 extras）。
    """
    inst = wire.get("instrument_id")
    if not inst:
        return
    try:
        from my_trader_pkg.adapters.quote_extras_cache import get_extras
    except Exception:
        return
    extras = get_extras(str(inst))
    if not extras:
        return

    for key in (
        "last_price",
        "volume",
        "turnover",
        "open",
        "high",
        "low",
        "pre_close",
        "upper_limit",
        "lower_limit",
    ):
        v = extras.get(key)
        if v is None:
            continue
        try:
            fv = float(v)
        except (TypeError, ValueError):
            logger.debug("uds_connector: extras 字段非法, 跳过: %r", key, exc_info=True)
            continue
        if fv > 0:
            wire[key] = fv

    num_trades = extras.get("num_trades")
    if isinstance(num_trades, (int, float)) and num_trades > 0:
        wire["num_trades"] = int(num_trades)

    # D-7: extras 有效交易所时间优先覆盖 wire（不论 wire 是否已有 ts_event）
    ts_extras = extras.get("timestamp_ns")
    if isinstance(ts_extras, (int, float)) and ts_extras > 0:
        wire["timestamp_ns"] = int(ts_extras)


class NautilusBridgePool:
    """NautilusBridgeActor 多实例池 —— 按 instrument_id hash 分片行情事件.

    动机：当 MessageBus 繁忙时，单个 Bridge Actor 可能成为瓶颈.
    通过创建 N 个冗余实例并将最高频的 quote 事件按标的 hash 分片，
    可线性扩展吞吐量.订单/持仓事件（低频、关键）仍广播到所有实例.

    用法::

        pool = NautilusBridgePool(bridge=event_bridge, num_instances=4)
        for actor in pool.actors:
            node.add_actor(actor)
    """

    def __init__(
        self, bridge: EventBridge, num_instances: int = 1, *, skip_quotes: bool = False
    ) -> None:
        num_instances = max(1, min(num_instances, 16))
        self._bridge = bridge
        self._num_instances = num_instances
        self._actors: list[NautilusBridgeActor] = []

        for i in range(num_instances):
            actor = _ShardedBridgeActor(
                bridge=bridge,
                shard_index=i,
                total_shards=num_instances,
                skip_quotes=skip_quotes,
            )
            self._actors.append(actor)
        # 只看行情额度由 0 号分片唯一裁决（它也是唯一发注册请求、收持仓快照的分片），
        # 其余分片跟随其已订集合，避免各片各选一批 200 只互相错开。
        for follower in self._actors[1:]:
            follower._runtime_leader = self._actors[0]

        logger.info("NautilusBridgePool 已创建 | instances=%d", num_instances)

    @property
    def actors(self) -> list[NautilusBridgeActor]:
        return list(self._actors)

    @property
    def num_instances(self) -> int:
        return self._num_instances


class _ShardedBridgeActor(NautilusBridgeActor):
    """按 instrument_id hash 分片的 Bridge Actor.

    quote 事件通过 instrument_id 哈希取模决定由哪个实例处理；
    订单/持仓事件仍广播到所有实例（低频、一致性关键）.
    """

    def __new__(
        cls,
        bridge: EventBridge,
        shard_index: int,
        total_shards: int,
        *,
        skip_quotes: bool = False,
    ) -> _ShardedBridgeActor:
        config = DataActorConfig(actor_id=ActorId(f"{cls.__name__}-{shard_index}"))
        # rc7 在原生 __new__ 中建立身份；分片必须在注册前拥有不同 actor_id。
        # wheel 的存根缺少 __new__ 签名，cast 只补类型，不改变原生分配行为。
        return cast(Any, _NTActor.__new__)(cls, config=config)

    def __init__(
        self,
        bridge: EventBridge,
        shard_index: int,
        total_shards: int,
        *,
        skip_quotes: bool = False,
    ) -> None:
        # ``__new__`` 已用该分片的 actor_id 分配原生对象；初始化阶段必须复用
        # 同一配置，不能回退到默认 ``DataActorConfig()``，否则多个分片会共享
        # ``_ShardedBridgeActor`` 身份并被 BacktestEngine 判为重复注册。
        config = DataActorConfig(actor_id=ActorId(f"{type(self).__name__}-{shard_index}"))
        super().__init__(bridge, skip_quotes=skip_quotes, config=config)
        self._shard_index = shard_index
        self._total_shards = total_shards

    def _owns_instrument(self, instrument_id: str) -> bool:
        if self._total_shards <= 1:
            return True
        h = int(hashlib.md5(instrument_id.encode(), usedforsecurity=False).hexdigest(), 16)
        return (h % self._total_shards) == self._shard_index

    def _on_quote(self, event: Any) -> None:  # pragma: no cover
        """分片行情：仅当 instrument_id 属于当前分片 + 前端 watch-list 时处理."""
        nt_dict = _event_to_dict(event)
        instrument_id = nt_dict.get("instrument_id", "")
        inst_str = str(instrument_id) if instrument_id else ""
        if inst_str and not self._owns_instrument(inst_str):
            return
        # 早期 watch-list 过滤 (与基类 _on_quote 对齐, 见父类注释).
        if inst_str and not self._bridge.is_instrument_watched(inst_str):
            # 审计 F-006 第二轮 (盲审 B1-1): 分片覆写版同样要在早退前喂录制 ——
            # MT_NAUTILUS_BRIDGE_INSTANCES>1 时全部走本覆写, 不录则未关注标的
            # 静默退回零录制。归属校验分支（上方 _owns_instrument）不录: 非本片
            # 标的由归属分片的 actor 负责录制, 多片都录会重复。
            record_quote_event(event)
            return
        from my_trader_pkg.adapters.nautilus_to_wire import nt_quote_tick_to_wire

        wire = nt_quote_tick_to_wire(nt_dict)
        if wire is None:
            return
        # 复用父类的 depth 合并逻辑:同标的的 depth 已经在 _on_book_depth 时
        # 通过分片校验缓存到本 actor 的 _depth_cache,这里直接合并即可。
        self._merge_depth_into_wire(wire)
        _merge_extras_into_wire(wire)
        self._bridge.publish_quote(wire)

    def _on_book_depth(self, event: Any) -> None:  # pragma: no cover
        """分片深度:仅当 instrument_id 属于当前分片时缓存。"""
        inst_attr = getattr(event, "instrument_id", None)
        if inst_attr is None:
            return
        instrument_id = str(inst_attr)
        if instrument_id and not self._owns_instrument(instrument_id):
            return
        super()._on_book_depth(event)


def build_bridge_actors(
    bridge: EventBridge, num_instances: int = 1, *, skip_quotes: bool = False
) -> list[NautilusBridgeActor]:
    """工厂函数：创建 N 个 Bridge Actor 实例.

    单实例 (num_instances=1) 时返回普通 NautilusBridgeActor；
    多实例时返回 NautilusBridgePool 管理的分片实例列表.
    skip_quotes=True 时不订 data.quotes.* / data.book.* —— --fake-quotes
    的 Web 扇出只走 quote_bus（完整 sim dict + source=sim），避免与
    NT 派生 wire 双路重复。
    """
    if num_instances <= 1:
        return [NautilusBridgeActor(bridge=bridge, skip_quotes=skip_quotes)]
    pool = NautilusBridgePool(bridge=bridge, num_instances=num_instances, skip_quotes=skip_quotes)
    return pool.actors
