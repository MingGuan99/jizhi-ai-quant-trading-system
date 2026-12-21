"""Venue 路由 alias —— 把 A 股交易所 venue 路由到当前激活通道的 client.

不变式（请勿违反）
==================
``InstrumentId.venue`` 永远是**真实交易所**：``Venue("SH")`` / ``Venue("SZ")`` /
``Venue("BJ")``. **禁止**写入技术通道名（``HUAXIN`` / ``XTQUANT`` / ``PAPER``）.

后者仅用于 NT 的 ``client_id`` / ``_routing_map`` 路由层，是"哪个适配器"的标识；
前者是业务层概念（订单 / 行情 / Cache key）. 两层混用会导致：

- NT Cache 入库 key 与下单查询 key 不一致 → ``cache.quote_tick(iid)`` 永远 None
- ``RiskPipeline`` 因 quote miss 走 fail-open → 涨跌停/滑点/封板检查全跳过
- venue alias 路由失效（``register_venue_routing(client, Venue("SH"))`` 找不到匹配）

⚠️ 不要为"语义清晰"把 xtdata 入库 venue 改为 ``XTQUANT``——这会破坏整条链路的
Cache 一致性. xtquant 全链路 (``xtdata_client._convert_and_handle`` 与
``xttrader_client._on_order_safe``) 都从 ``code/stock_code = "600000.SH"`` 解析，
确保入库 venue 是交易所；与华鑫 ``HuaxinQuoteTick.to_nautilus_quote_tick`` 行为
完全一致. 不变式由 ``tests/test_venue_consistency.py`` 钉死.

背景
----
NT 的 ``DataEngine`` / ``ExecEngine`` 路由订阅与命令的逻辑（见
``nautilus_trader/data/engine.pyx:921``）：

    client = self._clients.get(command.client_id)
    if client is None:
        client = self._routing_map.get(command.venue, self._default_client)

而 A 股 ``InstrumentId.from_str("600519.SH")`` 解析得到的 venue 是
``Venue("SH")``，但适配器注册的 venue 是 ``Venue("HUAXIN")`` /
``Venue("XTQUANT")``——直接路由不到，命令落到 `_default_client`，单 client
时被掩盖，多 client 共存时表现取决于注册顺序，是潜在 P0 阻断.

解决方案
--------
把 ``Venue("SH")`` / ``Venue("SZ")`` / ``Venue("BJ")`` 三个交易所 venue
全部注册到当前激活通道的 client 上：

    data_engine.register_venue_routing(active_data_client, Venue("SH"))
    data_engine.register_venue_routing(active_data_client, Venue("SZ"))
    data_engine.register_venue_routing(active_data_client, Venue("BJ"))

通道切换时：
1. 拉到老 client 上所有已订阅的 instrument_id（quote）与 bar_type；
2. 老 client `unsubscribe` 这些 quote 标的，并退订各 bar 的底层 tick；
3. 三个 venue 重新 ``register_venue_routing`` 指向新 client；
4. 让新 client `subscribe` 这些 quote 标的，并重订各 bar 的底层 tick
   （LAST→trade tick / BID·ASK·MID→quote tick / EXTERNAL→bars；保留 Cache 不丢）.

**例外（paper sidecar）**：MiniQMT → 纸交易复用同一套 XTQUANT 行情 client。
此时禁止走 2/4 的全量退订重订，也禁止 pop 再注册 data 路由——全市场
level1 重订会堵死引擎事件循环，Web 命令通道出现
``send subscribe_instruments failed after 4 attempts``，切通道 POST 超时回滚。
只切 exec 路由到 SH/SZ/BJ Sandbox。

InstrumentId 字符串格式（``600519.SH`` 等）保持不变，前端 / 持久化 / 策略
代码 0 改动.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

from my_trader_pkg.common.unknown import Unknown
from my_trader_pkg.common.unknown import is_unknown

logger = logging.getLogger(__name__)

# 适配器工厂签名: 不带参数, 返回 ``{"data": <factory_or_client>, "exec": <factory_or_client>}``.
# 由 ``load_active_channels()`` 在装配期调用; 实际工厂内部按需进一步注入
# loop / msgbus / cache / clock 等. 见 adapters/<channel>/factories.py.
AdapterFactory = Callable[[], dict[str, Any]]

# A 股三个真实交易所 venue —— 这是 InstrumentId.from_str("XXX.SH") 解析出来的
# venue 真值，不可改.
A_SHARE_VENUES: tuple[str, ...] = ("SH", "SZ", "BJ")

# 运行时 venue 重路由能力是应用层与 NautilusTrader 之间的显式契约。
# rc8 的 LiveNode 可能只提供各 client 的静态 RoutingConfig，并不提供可变的
# data/exec routing backend；此时不能把「已注册 client」误报成可运行时切换。
VENUE_ROUTING_CAPABILITY_VERSION = "venue-routing-capability.v1"
# 能力快照是**引擎级**结论，不知道用户想切到哪个通道，所以这里只能给
# 「运行时切换不可用」的中性结论；"该以哪种模式重启"由目标通道决定，
# 见 ``restart_hint_for_channel``（2026-11-15 修正：旧实现把「需以 MiniQMT
# 模式重启」写进引擎级 reason，在本来就是 MiniQMT 模式的进程里自相矛盾）。
VENUE_ROUTING_RESTART_HINT = "运行时切换需重启引擎"

# 通道 id → 该通道模式的启动提示。前端与 IPC 拒切原因共用同一份文案，
# 避免「引擎说 MiniQMT、面板说纸交易」两套口径。
# xtquant 通道现为**双域**部署（configs/editions/bigqmt_only.toml）：
# 交易走 大QMT（bigqmt_rpc），行情走 MiniQMT（miniquote_xtdata），
# 因此重启提示不能只说「MiniQMT 模式」——那会把交易端说错。
CHANNEL_RESTART_HINTS: dict[str, str] = {
    "xtquant_miniqmt": "需以 大QMT 交易 + MiniQMT 行情 模式重启引擎",
    "paper": "需以纸交易模式重启引擎（--paper-real）",
    "ctp": "需以 CTP 模式重启引擎",
}
DEFAULT_RESTART_HINT = "需重启引擎后切换"


def restart_hint_for_channel(channel_id: str) -> str:
    """返回切到 ``channel_id`` 所需的重启说法（未知通道给中性文案）。"""
    return CHANNEL_RESTART_HINTS.get(str(channel_id or ""), DEFAULT_RESTART_HINT)


# 期货六大交易所 venue —— InstrumentId.from_str("rb2510.SHFE").venue 真值.
# 权威源 = adapters.common.futures_helpers.SUPPORTED_FUTURES_EXCHANGES(2026-08-18
# 共享层迁移后); 此处刻意用字面量副本 —— venue_router 在所有 edition / worker 进程加载,
# 保持零 adapter 依赖以防 edition 模块隔离边界被隐性穿透.
# 两处 6 个交易所名须保持一致(交易所集合极稳定, 变更概率近零).
FUTURES_VENUES: tuple[str, ...] = ("SHFE", "DCE", "CZCE", "CFFEX", "INE", "GFEX")

# bar 通道切换迁移: 底层数据 kind → data client 的 (subscribe, unsubscribe) 方法名.
# 见 ``VenueRouter._subscribed_bar_types`` 注释里的 NT 聚合语义说明.
# quote 一行是 1.231 默认名; rc7 把该 protected 钩子改名为 ``_subscribe_quotes`` /
# ``_unsubscribe_quotes``, 运行期经 :func:`_quote_hook_names` 按客户端实际钩子解析,
# 否则切换通道时 ``hasattr`` 失败会把「订阅迁移失败」误判成「切换成功」。
_BAR_KIND_METHODS: dict[str, tuple[str, str]] = {
    "trade": ("_subscribe_trade_ticks", "_unsubscribe_trade_ticks"),
    "quote": ("_subscribe_quote_ticks", "_unsubscribe_quote_ticks"),
    "bar": ("_subscribe_bars", "_unsubscribe_bars"),
}

_LEGACY_QUOTE_HOOKS: tuple[str, str] = ("_subscribe_quote_ticks", "_unsubscribe_quote_ticks")
_RC7_QUOTE_HOOKS: tuple[str, str] = ("_subscribe_quotes", "_unsubscribe_quotes")


def _instantiate_or_fields(cls: Any, kwargs: dict[str, Any]) -> Any:
    """rc8 Cython 订阅命令不可直接实例化时退回同字段轻量对象.

    与 NT 总线命令不同, protected adapter 钩子只读取命令的字段(如
    ``cmd.instrument_id`` / ``cmd.bar_type``); 伪造字段对象不进入 NT 总线,
    只满足钩子读取. rc8 起部分 live 命令类为 Cython final 且无法从 Python
    侧构造, 统一在此回退, 避免每个调用点重复 try/except.
    """
    try:
        return cls(**kwargs)
    except (TypeError, ValueError):
        return SimpleNamespace(**kwargs)


def _quote_hook_names(data_client: Any) -> tuple[str, str]:
    """解析该 data client 实际可用的行情订阅钩子名（rc7 改名，1.231 不变）。

    优先旧名：1.231 与本仓库已迁移适配器仍实现旧名；旧名整体缺失（rc7 原生
    ``DataClient`` 子类只实现新名）时才退到 rc7 新名。两者都没有则显式
    ``AttributeError``（与旧行为一致，由上层 ``_apply_routing`` 兜成 warning）。
    """

    if hasattr(data_client, _LEGACY_QUOTE_HOOKS[0]):
        return _LEGACY_QUOTE_HOOKS
    if hasattr(data_client, _RC7_QUOTE_HOOKS[0]):
        return _RC7_QUOTE_HOOKS
    raise AttributeError(
        f"{type(data_client).__name__} 不支持行情订阅钩子 "
        f"{_LEGACY_QUOTE_HOOKS[0]} / {_RC7_QUOTE_HOOKS[0]}"
    )


def _as_venue(name: str) -> Any:
    """惰性 import NT 的 Venue 类型（worker 进程零 NT 依赖时不会触发）."""
    from nautilus_trader.model import Venue

    return Venue(name)


def channel_side_ready(side: Any) -> bool:
    """通道 data/exec 侧是否已接线（单 client 或 venue→client 字典）.

    Sandbox 纸交易按 SH/SZ/BJ 各注册一个 exec client，``clients_by_channel
    ["paper"]["exec"]`` 是 dict 而非单对象；空 dict / 全 None 视为未接线。
    """
    if side is None:
        return False
    if isinstance(side, dict):
        return any(client is not None for client in side.values())
    return True


def resolve_channel_client(side: Any, venue: str) -> Any | None:
    """解析某 venue 应对接的 data/exec client.

    单 client 通道（xtquant / huaxin）对所有 A 股 venue 返回同一对象；
    paper sidecar 按交易所取对应 Sandbox client。
    """
    if side is None:
        return None
    if isinstance(side, dict):
        return side.get(venue)
    return side


def same_channel_side(left: Any, right: Any) -> bool:
    """两侧是否指向同一套 client（paper sidecar 复用 MiniQMT 行情）.

    单对象用 ``is``；venue→client 字典要求每个 venue 的实例相同。
    一侧是单对象、另一侧是字典时，字典内非空值必须都是该单对象。
    空 dict / 任一侧 None 视为不同（未接线不能算「复用」）。
    """
    if left is None or right is None:
        return False
    if left is right:
        return True
    if isinstance(left, dict) and isinstance(right, dict):
        keys = set(left) | set(right)
        if not keys:
            return False
        return all(left.get(k) is right.get(k) for k in keys)
    if isinstance(left, dict) != isinstance(right, dict):
        mapping = left if isinstance(left, dict) else right
        single = right if isinstance(left, dict) else left
        if not isinstance(mapping, dict):
            return False
        values = [client for client in mapping.values() if client is not None]
        return bool(values) and all(client is single for client in values)
    return False


def _venue_of_instrument(instrument_or_bar: str) -> str:
    """从 ``600519.SH`` / ``600519.SH-1-MINUTE-MID-INTERNAL`` 抽出交易所 venue."""
    if "." not in instrument_or_bar:
        return ""
    return instrument_or_bar.rsplit(".", 1)[-1].split("-", 1)[0]


def _data_client_for_instrument(side: Any, instrument_or_bar: str) -> Any | None:
    """订阅/退订时解析标的对应的 data client（兼容单 client 与 venue 字典）."""
    if not isinstance(side, dict):
        return side
    return resolve_channel_client(side, _venue_of_instrument(instrument_or_bar))


class VenueRouter:
    """venue alias 注册与运行时通道切换的单点入口.

    生命周期：
    - **装配期**（``run_hft_engine`` 在 ``node.build()`` 后）：
      ``setup_initial_routing(...)`` —— 按当前激活通道注册三个 venue alias.
    - **运行时**（IPC ``CMD_TRADE_CHANNEL_SWITCH``）：
      ``switch_to(channel_id)`` —— 重路由 + 重订阅.
    """

    def __init__(
        self,
        data_engine: Any,
        exec_engine: Any,
        clients_by_channel: dict[str, dict[str, Any]],
        venues_by_channel: dict[str, tuple[str, ...]] | None = None,
    ) -> None:
        """
        Parameters
        ----------
        data_engine : nautilus_trader.data.engine.DataEngine
        exec_engine : nautilus_trader.execution.engine.ExecutionEngine
        clients_by_channel : dict
            通道 id → ``{"data": data_client, "exec": exec_client}``.
            示例：``{"xtquant_miniqmt": {"data": <XtData>, "exec": <XtTrader>},
                      "huaxin": {"data": <HuaxinData>, "exec": <HuaxinExec>}}``.
            paper sidecar 的 exec（及合成行情 data）可以是
            ``{"SH": <Sandbox>, "SZ": ..., "BJ": ...}`` venue→client 字典。
            缺 data 或 exec 的通道允许，装配期路由时跳过对应 engine；但运行时
            ``switch_to`` 对这类通道整体拒切 (P1-4, 防 data/exec 路由静默分裂).
        venues_by_channel : dict, optional
            通道 id → 该通道负责的 venue 元组. 未列的通道默认 ``A_SHARE_VENUES``
            (huaxin/xtquant_miniqmt/paper 都是 A 股, 走默认). CTP 期货通道传
            ``{"ctp": FUTURES_VENUES}``. 期货 venue 与 A 股 venue 不重叠, 故 CTP 与
            A 股通道可并存(经 ``register_secondary_channel`` 各自注册, 互不覆盖).
        """
        self._data_engine = data_engine
        self._exec_engine = exec_engine
        self._clients_by_channel = dict(clients_by_channel)
        self._venues_by_channel = dict(venues_by_channel or {})
        self._active_channel: str | None = None
        # 维护"哪些 instrument_id 当前是订阅的"，供切换时重订阅. 由订阅统一漏斗
        # ``StrategyBridgeActor._ensure_subscribed_quote`` 在订阅成功后通过
        # ``track_subscription`` 主动告知 (B-A 接线)，因为 NT 内部订阅集合分散在各
        # client 实例里、没有统一接口. 注意: per-worker 退订**不**调 ``untrack`` ——
        # NT 订阅多 worker 共享且单调不拆 (worker→engine 的 UNSUBSCRIBE 命令通道
        # 已随 RD-011 零生产者退役, 2026-09-22; NT 订阅生命周期即单调只增)，在退订处
        # untrack 会让本集合与 NT 实际订阅发散、丢别 worker 仍需的标的; ``untrack_subscription``
        # 仅供将来真正整体拆除订阅的调用方使用. 本字段只影响 NT data client 订阅迁移 /
        # ``cache.quote_tick`` 连续性 —— 下单价格风控走独立的 rich-quote provider 通道.
        self._subscribed_instruments: set[str] = set()
        # 维护"哪些 bar_type 当前是订阅的"，供切换时迁移其 **底层 tick** 订阅. NT 对
        # INTERNAL bar 是本地聚合 (DataEngine._subscribe_bar_aggregator, engine.pyx:3831):
        # LAST → 底层 SubscribeTrades, BID/ASK/MID → 底层 SubscribeQuotes;
        # 只有 EXTERNAL bar 才走 client.subscribe_bars. 所以切换后要保住 K 线, 迁移的是
        # **底层 tick** 而非发 SubscribeBars (两个 live adapter 都没有 _subscribe_bars).
        # ⚠️ 能力缺口 (诚实记录): huaxin ``_subscribe_trade_ticks`` 是 warn-only stub;
        # xtquant 已于 2026-08-10 实现 ``_subscribe_trade_ticks``（l2transaction 底层，
        # 依赖 L2 行情回流）—— 但失败发生在 async 协程里, 不能靠 hasattr 判定. 故 adapter 用类属性
        # ``VENUE_FAILOVER_SUPPORTED_KINDS`` 显式声明能力; LAST-INTERNAL bar(底层 trade tick)
        # 在这些通道上无源 → 迁移如实报 warning(success=False), 不静默假成功. 由
        # ``track_bar_subscription`` 填充, 调用方:
        # ``StrategyBridgeActor._ensure_subscribed_bar`` (IPC) 与 event-driven actors
        # 的 ``on_start`` (进程内). 同 ``_subscribed_instruments`` 的告诫: per-worker
        # 退订不 untrack.
        self._subscribed_bar_types: set[str] = set()
        # MED-4 M-15 收敛: switch_to / setup_initial_routing / _apply_routing 包成原子,
        # IPC handler 在不同线程并发触发时不出现 _active_channel 与 register_venue_routing
        # 不一致的中间态. RLock 而非 Lock, 允许 setup_initial_routing → _apply_routing
        # 同线程嵌套.
        self._lock: threading.RLock = threading.RLock()

    @property
    def active_channel(self) -> str | None:
        # MED-4 M-15: 读路径无锁, 依赖 GIL 对单引用赋值的原子保证. 写路径
        # (switch_to / setup_initial_routing) 在 _apply_routing 完成后才更新
        # _active_channel, 所以并发读者要么看到"切换前", 要么看到"切换后",
        # 不会观察到 partial routing 中间态.
        return self._active_channel

    @property
    def known_channels(self) -> tuple[str, ...]:
        return tuple(self._clients_by_channel.keys())

    @property
    def switchable_channels(self) -> tuple[str, ...]:
        """运行时 ``switch_to`` 不会被 P1-4 原子拒切的通道.

        ``known_channels`` 含「仅行情、无 exec」的通道（如 ``--paper-real``
        下的 ``xtquant_miniqmt``）。Web GET 若只按 known 标可用，UI 会显示
        能切、POST 却 502。本属性与 ``_assert_switch_target_complete`` 同口径.
        """
        return tuple(
            cid for cid in self._clients_by_channel if self._switch_block_reason(cid) is None
        )

    @property
    def routing_capability(self) -> dict[str, Any]:
        """返回公开动态 venue routing backend 的能力快照。

        rc8 的 LiveNode 没有 ``kernel`` 时，装配层会把两个后端显式传为
        ``None``。这不是某个目标通道暂时不可用，而是**所有运行时切换均只能
        在重启时完成**。能力快照因此单独透出，供 IPC/Web/前端共用同一原因，
        也避免调用方根据 ``known_channels`` 猜测可切换性。
        """
        missing: list[str] = []
        data_backend = self._data_engine is not None and callable(
            getattr(self._data_engine, "register_venue_routing", None)
        )
        exec_backend = self._exec_engine is not None and callable(
            getattr(self._exec_engine, "register_venue_routing", None)
        )
        if not data_backend:
            missing.append("行情 data 路由后端不可用")
        if not exec_backend:
            missing.append("执行 exec 路由后端不可用")

        runtime_switch_available = not missing
        reason = ""
        if not runtime_switch_available:
            reason = (
                "公开动态 venue routing backend 不可用（"
                f"{'；'.join(missing)}）；{VENUE_ROUTING_RESTART_HINT}"
            )
        return {
            "schema_version": VENUE_ROUTING_CAPABILITY_VERSION,
            "available": runtime_switch_available,
            "runtime_switch_available": runtime_switch_available,
            # 兼容 IPC/前端按动作模式消费的字段；restart_only=True 是 fail-closed
            # 的机器可读信号，不能只依赖中文 reason。
            "restart_only": not runtime_switch_available,
            "mode": "runtime" if runtime_switch_available else "restart_only",
            "reason": reason,
            "restart_hint": VENUE_ROUTING_RESTART_HINT if not runtime_switch_available else "",
            "backend": {"data": data_backend, "exec": exec_backend},
        }

    def get_routing_capability(self) -> dict[str, Any]:
        """方法式别名，供不使用 property 的 IPC/测试调用方消费。"""
        return dict(self.routing_capability)

    def get_active_clients(self) -> dict[str, Any]:
        """返回当前激活通道的 ``{"data": ..., "exec": ...}``，未设置时返回空 dict.

        读路径无锁 (同 active_channel property).
        """
        if self._active_channel is None:
            return {}
        return dict(self._clients_by_channel.get(self._active_channel, {}))

    def channel_clients(self, channel_id: str) -> dict[str, Any]:
        """返回指定通道在本进程注册的 ``{"data": ..., "exec": ...}`` (未注册返回空 dict).

        供 ``trade_channel._channel_available`` 做"本进程注册情况"
        对齐 (P1-4): 目标通道缺 exec client 时 ``switch_to`` 会原子拒切, Web 可用性
        查询必须给出同口径答案, 避免 UI 显示"可用"却在 POST 时被 502 拒.
        缺 data/exec 任一侧时对应 key 可能缺失或值为 None；paper sidecar 的
        exec 可能是 venue→client 字典。调用方用 ``channel_side_ready`` 判断，
        不要只写 ``clients.get("exec") is None``（空 dict 不是 None 但未接线）.
        读路径无锁 (同 active_channel property).
        """
        return dict(self._clients_by_channel.get(channel_id, {}))

    def track_subscription(self, instrument_id_str: str) -> None:
        self._subscribed_instruments.add(instrument_id_str)

    def untrack_subscription(self, instrument_id_str: str) -> None:
        self._subscribed_instruments.discard(instrument_id_str)

    def track_bar_subscription(self, bar_type_str: str) -> None:
        """跟踪一个 bar_type 订阅, 供 switch_to 时迁移其底层 tick. 见 ``_subscribed_bar_types``."""
        self._subscribed_bar_types.add(bar_type_str)

    def untrack_bar_subscription(self, bar_type_str: str) -> None:
        """停止跟踪某 bar_type. 同 ``untrack_subscription`` 的告诫: per-worker 退订**不**调,
        仅供将来真正整体拆除订阅的调用方使用."""
        self._subscribed_bar_types.discard(bar_type_str)

    def setup_initial_routing(self, channel_id: str) -> dict:
        """装配后初次注册 venue alias —— 不做 unsubscribe（首次没有老订阅）.

        Returns
        -------
        dict 含 ``data_routed`` / ``exec_routed`` / ``warnings`` 字段，便于上层日志.
        """
        # MED-4 M-15: 锁保护, 避免装配与运行时 switch_to 在不同线程交错.
        with self._lock:
            report = self._apply_routing(channel_id, resubscribe=False)
            self._active_channel = channel_id
            return report

    def register_secondary_channel(self, channel_id: str) -> dict:
        """注册一个**并存**通道的 venue —— 不改 ``_active_channel``、不 (un)subscribe.

        用于期货 CTP 与 A 股通道共存:CTP 的 ``FUTURES_VENUES`` 与 A 股
        ``A_SHARE_VENUES`` 不重叠,故可在 active A 股通道之外静态注册 CTP 的期货
        venue,互不覆盖。与运行时 ``switch_to``(同语义 A 股通道间切换)正交 ——
        期货通道无同语义竞争通道,不参与 active 切换。
        """
        with self._lock:
            return self._apply_routing(channel_id, resubscribe=False)

    def venues_for_channel(self, channel_id: str) -> tuple[str, ...]:
        """该通道负责的 venue 元组 (K-002, 2026-08-16: explain TraceStore 审计用).

        未显式映射的通道默认全 A 股 venue (与 ``_apply_routing`` 同口径).
        """
        return tuple(self._venues_by_channel.get(channel_id, A_SHARE_VENUES))

    def switch_to(self, channel_id: str, operator: str = "") -> dict:
        """运行时切换：重路由 + 重订阅.

        Parameters
        ----------
        channel_id : str
            目标通道（必须在 ``clients_by_channel`` 中）.
        operator : str, default ""
            触发切换的操作者标识 (Web 用户名 / ``ai-agent`` / ``system``);
            仅用于日志与 ``VENUE_ROUTE_SWITCH`` 审计写入. 缺省 "" 视为匿名,
            与 ``TradeChannelManager.set_active`` 同形.

        Returns
        -------
        dict 含 ``previous_channel`` / ``new_channel`` / ``data_routed`` /
        ``exec_routed`` / ``resubscribed`` / ``warnings``.

        Raises
        ------
        ValueError
            未知 channel_id；或目标通道 data/exec client 不齐全（P1-4，原子拒切，
            旧路由完整保留）. IPC handler 与 AI 工具均把它转成 ``success=False``,
            Web 端据此不持久化、不广播"已切换".
        """
        # MED-4 M-15 收敛: 整个切换路径必须原子 —— 检查目标合法性、读 previous、
        # _apply_routing、写 _active_channel. 多线程 IPC handler / Web POST 同时
        # 触发时, 不能出现 register_venue_routing 已部分注册、_active_channel 未更新
        # 这种中间态.
        with self._lock:
            if channel_id not in self._clients_by_channel:
                raise ValueError(
                    f"未知 channel_id={channel_id!r}；已注册：{list(self._clients_by_channel)}"
                )
            if channel_id == self._active_channel:
                logger.info(
                    "venue_router: 切换目标 %s 与当前一致，跳过 (operator=%s)",
                    channel_id,
                    operator or "anonymous",
                )
                return {
                    "previous_channel": self._active_channel,
                    "new_channel": channel_id,
                    "data_routed": [],
                    "exec_routed": [],
                    "resubscribed": [],
                    "warnings": ["already_active"],
                }

            # P1-4 (资金安全): 目标通道 data/exec client 缺一即整体拒切.
            # 预检在任何 unsubscribe / register_venue_routing 之前执行 —— 原子性
            # 靠"压根没动"保证, 无需回滚. 旧实现只对缺 exec 的通道
            # warnings.append("无 exec client，跳过 exec 路由") 仍继续切 data
            # 路由并更新 _active_channel; 而 _pop_old_routing 只在新路由注册前
            # 执行, 旧 exec 路由被完整保留 → data 指新通道、exec 仍指旧柜台的
            # 静默分裂, 用户以为在新通道下单, 实际真实资金错通道. 缺 data client
            # 是对称镜像 (行情 / 风控取价留在旧通道), 一并拒绝.
            # 装配期 setup_initial_routing 不受此限: 单 client 通道作为**初始**
            # 通道注册是合法用法 (见 test_channel_with_only_data_warns_about_missing_exec),
            # 分裂只在"已存在旧路由"的运行时切换产生.
            self._assert_switch_target_complete(channel_id, operator=operator)

            # G1-1 (执行域审计 2026-09-15): 在途订单清点闸(fail-closed) —— 切换会把
            # venue 路由指向新通道, 而「已提交未确认」订单(cache 中 order.account_id
            # 仍 None)的撤单命令按 venue 路由发到**新通道**, 老通道场内真实挂单在
            # 系统内无法撤销; 已确认单虽可经 account-issuer 路由撤单, 但无清单提示
            # 同样危险。存在任一在途订单即整体拒切并列出清单, 操作者须先处理
            # (撤单/等终态)再切换。盘点失败不拦切换但 CRITICAL 留痕(introspection
            # 异常 ≠ 存在在途单, fail-open 只发生在 API 漂移场景、由测试钉住)。
            _open_desc = self._open_orders_snapshot()
            if _open_desc:
                raise ValueError(
                    f"拒绝切换到 {channel_id!r}: 当前存在 {len(_open_desc)} 笔在途订单"
                    "(切换将导致撤单路由错位/老通道挂单失管), 请先撤单或等终态后重试; "
                    f"清单(前 10 笔): {_open_desc[:10]}"
                )

            previous = self._active_channel
            report = self._apply_routing(
                channel_id,
                resubscribe=True,
                previous_channel=previous,
                operator=operator,
            )
            self._active_channel = channel_id
            report["previous_channel"] = previous
            report["new_channel"] = channel_id

            # L-10: 通道切换属"人工/AI 干预"级别, 走 commands.log 审计.
            # write 失败不阻塞切换 (审计写盘异常已在 AuditWriter 内吞掉并日志).
            _write_venue_route_audit(
                previous=previous,
                new_channel=channel_id,
                operator=operator,
                data_routed=report.get("data_routed", []),
                exec_routed=report.get("exec_routed", []),
                warnings=report.get("warnings", []),
            )
            return report

    def _open_orders_snapshot(self) -> list[str]:
        """G1-1 (执行域审计 2026-09-15): 盘点 cache 全部在途(open)订单的紧凑描述.

        覆盖「已提交未确认」窗口(SUBMITTED/ACCEPTED/PARTIALLY_FILLED 等非终态)。
        盘点自身异常时返回(已积累的部分)清单并 CRITICAL 留痕 —— introspection
        失败不等于存在在途单, 不把切换功能整体锁死(该形态由 NT API 漂移测试面
        钉住)。注: except 内不直接 return 空字面量(fail_open_returns 棘轮口径)。
        """
        desc: list[str] = []
        try:
            cache = getattr(self._exec_engine, "cache", None)
            if cache is None:
                return desc
            for o in list(cache.orders_open()):
                try:
                    _coid = getattr(getattr(o, "client_order_id", None), "value", "?")
                    _iid = str(getattr(o, "instrument_id", "?"))
                    _side = getattr(getattr(o, "side", None), "value", "?")
                    _qty = getattr(o, "quantity", None)
                    _status = getattr(getattr(o, "status", None), "value", "?")
                    desc.append(f"{_coid} {_iid} {_side} qty={_qty} status={_status}")
                except Exception:
                    desc.append(f"<unrenderable:{type(o).__name__}>")
        except Exception as e:
            # 资金安全：无法确认在途订单集合时不能把未知当作空集合。
            # 否则 Cache API 漂移/短暂故障期间仍可切换路由，老通道挂单会失去
            # 撤单路径。调用方通过异常保持 active channel 与 routing 不变。
            logger.critical("venue_router: 在途订单盘点失败, 拒绝通道切换(fail-closed): %s", e)
            raise RuntimeError(f"无法确认在途订单，拒绝通道切换: {e}") from e
        return desc

    def _assert_switch_target_complete(self, channel_id: str, operator: str = "") -> None:
        """P1-4: ``switch_to`` 预检 —— 目标通道必须 data/exec client 双齐全.

        缺任一侧（client 未注册 / 对应 engine 未接线）都意味着无法为目标通道
        建立完整路由；此时继续切换必然造成 data/exec 路由分裂（一侧指新通道、
        另一侧因 ``_pop_old_routing`` 只在新路由注册前执行而残留旧通道），属
        资金安全事故. 故抛 ``ValueError`` 整体拒切：data 路由也不单独切换，
        ``_active_channel`` 与两侧 routing_map 完全不动（原子性靠"未做任何
        变更"保证，无需回滚）. 拒切同样写 ``VENUE_ROUTE_SWITCH`` 审计
        （success=False），资金相关的拒切必须有痕.
        """
        capability = self.routing_capability
        if capability["restart_only"]:
            # 引擎级 reason 只说明"不支持运行时切换"；切到哪个通道决定该以哪种
            # 模式重启，必须拼上目标提示，否则会给出「本来就是 MiniQMT 却让
            # 你以 MiniQMT 模式重启」这种自相矛盾的说法。
            reason = f"{capability['reason']}；{restart_hint_for_channel(channel_id)}"
            logger.warning(
                "venue_router: %s（operator=%s）",
                reason,
                operator or "anonymous",
            )
            _write_venue_route_audit(
                previous=self._active_channel,
                new_channel=channel_id,
                operator=operator,
                data_routed=[],
                exec_routed=[],
                warnings=[reason],
            )
            # 在任何 unsubscribe/register 之前拒绝，保持原路由与 active_channel
            # 完整不变；这是资金路径的 fail-closed 边界。
            raise ValueError(reason)

        missing = self._switch_block_reason(channel_id)
        if missing is None:
            return
        hint = ""
        if channel_id == "xtquant_miniqmt" and "exec client 未注册" in missing:
            hint = (
                "；若引擎以 --paper / --paper-real 启动，真实 大QMT 交易客户端"
                "按资金安全规则不会装配，请以 大QMT 交易 + MiniQMT 行情 模式重启引擎后再切换"
            )
        reason = (
            f"拒绝切换到 {channel_id!r}: 目标通道无法建立完整 data/exec 路由 "
            f"({missing}); 继续切换会造成下单/行情仍走旧通道的静默分裂, "
            f"已原子拒切, 当前路由保持不变{hint}"
        )
        logger.warning("venue_router: %s (operator=%s)", reason, operator or "anonymous")
        _write_venue_route_audit(
            previous=self._active_channel,
            new_channel=channel_id,
            operator=operator,
            data_routed=[],
            exec_routed=[],
            warnings=[reason],
        )
        raise ValueError(reason)

    def _switch_block_reason(self, channel_id: str) -> str | None:
        """目标通道缺哪一侧；齐全返回 None（与 ``switch_to`` 预检同口径）.

        B-15 清偿 (2026-09-14): dict 侧（paper Sandbox per-venue / per-venue
        行情）的完备性判据从 ``channel_side_ready`` 的「any 非 None」收紧为
        「该通道负责的每个 venue 都有非 None client」—— ``{"SH": c, "SZ": None}``
        旧判据放行, 切过去后 SZ 路由被 ``_apply_routing`` pop 且无人重新注册,
        NT 命令落到 ``_default_client``(可能是实盘 client), 纸交易场景真实资金
        错通道下单; 且 RiskPipeline 对该所 quote miss 会 fail-open 跳过涨跌停/
        滑点/封板检查。缺口以「exec client 未注册 (缺 venue=SZ)」形式进拒切
        理由, 与 P1-4「完整性才可切」同口径, 也使 ``switchable_channels`` /
        Web 可用性提示同口径变灰。
        """
        venues = self.venues_for_channel(channel_id)
        clients = self._clients_by_channel.get(channel_id, {})
        missing: list[str] = []
        if not channel_side_ready(clients.get("data")):
            missing.append("data client 未注册")
        elif self._data_engine is None:
            missing.append("data engine 未接线")
        elif isinstance(clients.get("data"), dict):
            absent = [v for v in venues if resolve_channel_client(clients["data"], v) is None]
            if absent:
                missing.append(f"data client 未注册 (缺 venue={','.join(absent)})")
        if not channel_side_ready(clients.get("exec")):
            missing.append("exec client 未注册")
        elif self._exec_engine is None:
            missing.append("exec engine 未接线")
        elif isinstance(clients.get("exec"), dict):
            absent = [v for v in venues if resolve_channel_client(clients["exec"], v) is None]
            if absent:
                missing.append(f"exec client 未注册 (缺 venue={','.join(absent)})")
        if not missing:
            return None
        return "; ".join(missing)

    def _apply_routing(
        self,
        channel_id: str,
        *,
        resubscribe: bool,
        previous_channel: str | None = None,
        operator: str = "",
    ) -> dict:
        clients = self._clients_by_channel.get(channel_id, {})
        new_data = clients.get("data")
        new_exec = clients.get("exec")
        warnings: list[str] = []
        data_routed: list[str] = []
        exec_routed: list[str] = []
        resubscribed: list[str] = []
        resubscribed_bars: list[str] = []
        old = self._clients_by_channel.get(previous_channel, {}) if previous_channel else {}
        old_data = old.get("data") if old else None
        # paper sidecar 与 MiniQMT 共用 XTQUANT 行情：全量退订重订会堵死命令通道
        reuse_data = bool(
            resubscribe and previous_channel and same_channel_side(old_data, new_data)
        )
        if reuse_data:
            logger.info(
                "venue_router: %s→%s 复用同一 data client，跳过行情退订/重订与 data 重注册，只切 exec",
                previous_channel,
                channel_id,
            )

        # ── 1. unsubscribe 老 client（仅切换且行情 client 真的换了） ──
        if resubscribe and previous_channel and not reuse_data:
            if channel_side_ready(old_data) and self._subscribed_instruments:
                for iid_str in list(self._subscribed_instruments):
                    try:
                        target = _data_client_for_instrument(old_data, iid_str)
                        if target is None:
                            continue
                        self._unsubscribe_instrument(target, iid_str)
                    except Exception as e:
                        warnings.append(f"unsubscribe {iid_str} on {previous_channel}: {e}")
            # bar 底层 tick 退订(老 client)
            if channel_side_ready(old_data) and self._subscribed_bar_types:
                for bt_str in list(self._subscribed_bar_types):
                    try:
                        target = _data_client_for_instrument(old_data, bt_str)
                        if target is None:
                            continue
                        self._unsubscribe_bar_underlying(target, bt_str)
                    except Exception as e:
                        warnings.append(f"unsubscribe bar {bt_str} on {previous_channel}: {e}")

        # ── 2. 注册三个交易所 venue → 新 data/exec client ────────────────
        # L-11 防御: 在 set 新 routing 前显式 pop 旧 venue, 即使 NT 当前实现
        # 是覆盖语义 (``_routing_map[venue] = client``) 也加一层显式清理.
        # 防御 NT 内部实现未来变成 ``dict[venue, list[client]]`` 的退化路径.
        # 该通道负责的 venue 集合: 默认 A 股三所; CTP 期货通道经 venues_by_channel
        # 注入 FUTURES_VENUES(SHFE/DCE/.. 与 A 股不重叠, 可与 A 股通道并存).
        venues = self._venues_by_channel.get(channel_id, A_SHARE_VENUES)
        if channel_side_ready(new_data) and self._data_engine is not None:
            if reuse_data:
                # 行情 client 未换：禁止 pop 再注册，避免瞬时无 data 路由。
                for v in venues:
                    if resolve_channel_client(new_data, v) is not None:
                        data_routed.append(v)
            else:
                for v in venues:
                    target = resolve_channel_client(new_data, v)
                    # B1 (2026-09-15): pop 旧路由前先留快照, register 失败时回滚 ——
                    # 旧实现 pop 成功而 register 抛异常时仅记 warning, 该 venue 旧路由
                    # 已卸、新路由未立, NT 命令落到 _default_client (可能是另一条通道
                    # 的实盘 client), 半路由 fail-open。
                    old_data_client = self._peek_old_routing(self._data_engine, v)
                    if is_unknown(old_data_client):
                        warnings.append(f"无法读取旧 data 路由，跳过 {v}（fail-closed）")
                        continue
                    try:
                        if target is None:
                            # 缺该所 client：显式卸旧路由，避免残留实盘 data 通道。
                            self._pop_old_routing(self._data_engine, v)
                            warnings.append(f"channel {channel_id} 无 {v} data client，已卸旧路由")
                            continue
                        # G1-2 (执行域审计 2026-09-15): 先注册后清理 —— NT register
                        # 为覆盖语义(``_routing_map[venue] = client``), 直接覆盖天然
                        # 无空洞窗口; 旧实现先 pop 后 register, register 抛异常时该
                        # venue 路由成空洞、命令落 default_client(可能是实盘)而切换
                        # 仍算成功。register 失败时旧路由完整保留(fail-safe)。
                        self._data_engine.register_venue_routing(target, _as_venue(v))
                        data_routed.append(v)
                    except Exception as e:
                        self._restore_old_routing(self._data_engine, v, old_data_client)
                        warnings.append(f"data register_venue_routing {v}: {e}（已回滚旧路由）")
        else:
            warnings.append(f"channel {channel_id} 无 data client，跳过 data 路由")

        if channel_side_ready(new_exec) and self._exec_engine is not None:
            for v in venues:
                target = resolve_channel_client(new_exec, v)
                # B1 (2026-09-15, exec 侧同型): 资金路径 —— register 失败必须回滚旧
                # exec 路由, 否则下单命令落 _default_client 造成真实资金错通道。
                old_exec_client = self._peek_old_routing(self._exec_engine, v)
                if is_unknown(old_exec_client):
                    warnings.append(f"无法读取旧 exec 路由，跳过 {v}（fail-closed）")
                    continue
                try:
                    if target is None:
                        # 缺该所 client：显式卸旧路由，避免残留实盘 exec（资金安全）。
                        self._pop_old_routing(self._exec_engine, v)
                        warnings.append(f"channel {channel_id} 无 {v} exec client，已卸旧路由")
                        continue
                    # G1-2 (执行域审计 2026-09-15): 同 data 侧 —— 先注册(覆盖语义)
                    # 后清理, register 失败旧路由完整保留, 消灭空洞窗口。
                    self._exec_engine.register_venue_routing(target, _as_venue(v))
                    exec_routed.append(v)
                except Exception as e:
                    self._restore_old_routing(self._exec_engine, v, old_exec_client)
                    warnings.append(f"exec register_venue_routing {v}: {e}（已回滚旧路由）")
        else:
            warnings.append(f"channel {channel_id} 无 exec client，跳过 exec 路由")

        # ── 3. resubscribe 新 client（仅切换且行情 client 真的换了） ──
        if (
            resubscribe
            and not reuse_data
            and channel_side_ready(new_data)
            and self._subscribed_instruments
        ):
            for iid_str in list(self._subscribed_instruments):
                try:
                    target = _data_client_for_instrument(new_data, iid_str)
                    if target is None:
                        warnings.append(f"subscribe {iid_str} on {channel_id}: 无对应 data client")
                        continue
                    self._subscribe_instrument(target, iid_str)
                    resubscribed.append(iid_str)
                except Exception as e:
                    warnings.append(f"subscribe {iid_str} on {channel_id}: {e}")

        # ── 3b. resubscribe 新 client 的 bar 底层 tick（仅切换分支） ──────
        # LAST→trade tick / BID·ASK·MID→quote tick / EXTERNAL→bars. 新通道不支持
        # 所需方法时由 _subscribe_bar_underlying 抛 AttributeError, 在此兜成 warning
        # —— 如实暴露"该通道无法恢复此 K 线", 不静默.
        if (
            resubscribe
            and not reuse_data
            and channel_side_ready(new_data)
            and self._subscribed_bar_types
        ):
            for bt_str in list(self._subscribed_bar_types):
                try:
                    target = _data_client_for_instrument(new_data, bt_str)
                    if target is None:
                        warnings.append(
                            f"subscribe bar {bt_str} on {channel_id}: 无对应 data client"
                        )
                        continue
                    self._subscribe_bar_underlying(target, bt_str)
                    resubscribed_bars.append(bt_str)
                except Exception as e:
                    warnings.append(f"subscribe bar {bt_str} on {channel_id}: {e}")

        if warnings:
            logger.warning(
                "venue_router 路由 %s 完成 (operator=%s)，含 %d 条警告",
                channel_id,
                operator or "anonymous",
                len(warnings),
            )
        else:
            logger.info(
                "venue_router 路由 %s 完成 (operator=%s, 无警告)",
                channel_id,
                operator or "anonymous",
            )

        return {
            "data_routed": data_routed,
            "exec_routed": exec_routed,
            "resubscribed": resubscribed,
            "resubscribed_bars": resubscribed_bars,
            "warnings": warnings,
            "data_reused": reuse_data,
        }

    @staticmethod
    def _routing_map_of(engine: Any) -> Any | None:
        """读 engine 的 venue 路由表: 公开 ``routing_map`` 优先, 私有 ``_routing_map`` 回退.

        NT 1.231: DataEngine 暴露公开 ``routing_map`` property, 但 ``ExecutionEngine``
        只有私有 ``_routing_map`` (cdef 属性, 无同名 property)。只读公开名时 exec 侧
        恒读失败 ⇒ 期货 venue 全部 fail-closed 跳过注册, 真机下单落 ``_default_client``。
        两者都不可得返回 ``None``, 由调用方按各自语义处理 (peek 判 Unknown fail-closed;
        pop/restore 显式跳过/报错, 不得静默假宣告"已卸旧路由")。
        """
        for attr in ("routing_map", "_routing_map"):
            try:
                return getattr(engine, attr)
            except AttributeError:
                # exec 侧（仅私有 _routing_map）必经此回退，属常态而非故障；
                # debug 级留痕，防属性探测沦为静默吞异常。
                logger.debug("venue_router engine.%s 不可得，回退下一属性", attr)
        return None

    @staticmethod
    def _peek_old_routing(engine: Any, venue_name: str) -> Any | Unknown:
        """B1 (2026-09-15): 读取 engine routing_map 中该 venue 的现存 client (无则 None).

        供 ``_apply_routing`` 在 pop 旧路由前留快照, register 失败时回滚 ——
        半路由 (旧卸新未立) 会让 NT 命令落 ``_default_client``, 资金/行情错通道。

        A-2 三态收敛: 结构不可得 / get 异常返回 ``Unknown``（读失败 ≠ 确定无路由）;
        消费方 R1/R2 据此跳过该 venue（不 pop、不 register，fail-closed）。
        属性读取经 ``_routing_map_of``（公开名 → 私有名回退）, 两者都不可得才判未知。
        """
        routing_map = VenueRouter._routing_map_of(engine)
        if routing_map is None:
            logger.warning(
                "venue_router 无法读取 engine.routing_map/_routing_map（按未知处理，fail-closed）"
            )
            return Unknown("routing_map unavailable")
        try:
            return routing_map.get(_as_venue(venue_name))
        except Exception as e:
            logger.warning("venue_router routing_map.get 失败（按未知处理，fail-closed）: %s", e)
            return Unknown(f"routing_map.get failed: {e}")

    @staticmethod
    def _restore_old_routing(engine: Any, venue_name: str, old_client: Any) -> None:
        """B1 (2026-09-15): register 失败时恢复 pop 前的旧路由 (宁可留旧通道不可无路由).

        old_client 为 None (pop 前本就无路由) 时不动; 恢复动作自身异常只打日志,
        不覆盖调用方已记录的 register 失败 warning。
        """
        if old_client is None:
            return
        if is_unknown(old_client):
            logger.error(
                "venue_router 回滚旧路由收到未知快照 (venue=%s)，拒绝写回以免制造半路由",
                venue_name,
            )
            return
        routing_map = VenueRouter._routing_map_of(engine)
        if routing_map is None:
            logger.error(
                "venue_router 回滚旧路由读不到 routing_map (venue=%s) —— "
                "旧路由状态未知, 需人工检查",
                venue_name,
            )
            return
        try:
            routing_map[_as_venue(venue_name)] = old_client
        except Exception as e:
            logger.error(
                "venue_router 回滚旧路由失败 (venue=%s): %s —— 该 venue 路由仍缺失, 需人工检查",
                venue_name,
                e,
            )

    @staticmethod
    def _pop_old_routing(engine: Any, venue_name: str) -> Any:
        """从 engine 的 routing_map 中显式 pop 旧 client (L-11 防御性清理).

        NT 当前实现 (``register_venue_routing``) 是覆盖语义, 但本方法仍显式
        ``pop(venue, None)`` 一次:
        - 提高可读性: 切换语义"先卸载、再装载"明确
        - 防御 NT 内部实现未来退化为多 client 累积时的兼容性

        属性读取经 ``_routing_map_of`` (DataEngine 公开 / ExecutionEngine 私有,
        见其 docstring)。NT 没有 deregister_venue_routing 公开 API, 修改返回的
        dict 即修改 internal state。
        """
        routing_map = VenueRouter._routing_map_of(engine)
        if routing_map is None:
            return
        # routing_map 既可能是 dict 也可能是 cython mapping 包装, 用 pop 兜底
        if hasattr(routing_map, "pop"):
            routing_map.pop(_as_venue(venue_name), None)

    @staticmethod
    def _wall_ns() -> int:
        """取 wall-clock ns 作为命令 ts_init；clock 不可用时退化为 0."""
        wall_ns = 0
        clock_failed = False
        try:
            from my_trader_pkg.common.clock import clock as _clock

            wall_ns = _clock.wall_ns()
        except Exception:
            logger.error("clock 不可用，NT 命令 ts_init 退化为 0（无效时间戳）", exc_info=True)
            clock_failed = True
        if clock_failed:
            return 0
        return wall_ns

    @staticmethod
    def _make_subscribe_cmd(data_client: Any, instrument_id_str: str, *, subscribe: bool) -> Any:
        """构造行情订阅命令；rc8 Cython 类型不可实例化时退回字段对象."""
        from nautilus_trader.core import UUID4
        from nautilus_trader.live import (
            SubscribeQuotes as SubscribeQuotes,
            UnsubscribeQuotes as UnsubscribeQuotes,
        )
        from nautilus_trader.model import InstrumentId

        iid = InstrumentId.from_str(instrument_id_str)
        cls = SubscribeQuotes if subscribe else UnsubscribeQuotes
        kwargs = {
            "instrument_id": iid,
            "client_id": data_client.id,
            "venue": iid.venue,
            "command_id": UUID4(),
            "ts_init": VenueRouter._wall_ns(),
            "params": None,
        }
        return _instantiate_or_fields(cast(Any, cls), kwargs)

    @staticmethod
    def _spawn_async(coro: Any, *, label: str, instrument_id_str: str) -> None:
        """MED-4 M-20 收敛: fire-and-forget 必须挂 done_callback, 不让异常落到
        asyncio GC-time 'Task exception was never retrieved' 兜底.

        生产环境下 venue 切换抛了 sub/unsub 异常如果只在 stderr 一闪而过, 后续行情
        / 撤单 / 改单全部静默 fail, 难以排查. 主动 log 到 venue_router logger,
        保证有迹可循.
        """
        import asyncio

        task = asyncio.ensure_future(coro)

        def _on_done(t: asyncio.Future) -> None:
            try:
                exc = t.exception()
            except asyncio.CancelledError:
                logger.warning("venue_router async %s(%s) 被取消", label, instrument_id_str)
                return
            except Exception as e:
                logger.warning(
                    "venue_router async %s(%s) done_callback 自身异常: %s",
                    label,
                    instrument_id_str,
                    e,
                )
                return
            if exc is not None:
                logger.warning("venue_router async %s(%s) 异常: %r", label, instrument_id_str, exc)

        task.add_done_callback(_on_done)

    @staticmethod
    def _subscribe_instrument(data_client: Any, instrument_id_str: str) -> None:
        """对 data_client 发起单标的行情订阅（NT 内部 protected 钩子，rc7 已改名）."""
        sub_hook = _quote_hook_names(data_client)[0]
        cmd = VenueRouter._make_subscribe_cmd(data_client, instrument_id_str, subscribe=True)
        result = getattr(data_client, sub_hook)(cmd)
        # 异步实现返回 coroutine；同步实现返回 None
        import asyncio

        if asyncio.iscoroutine(result):
            VenueRouter._spawn_async(result, label="subscribe", instrument_id_str=instrument_id_str)

    @staticmethod
    def _unsubscribe_instrument(data_client: Any, instrument_id_str: str) -> None:
        unsub_hook = _quote_hook_names(data_client)[1]
        cmd = VenueRouter._make_subscribe_cmd(data_client, instrument_id_str, subscribe=False)
        result = getattr(data_client, unsub_hook)(cmd)
        import asyncio

        if asyncio.iscoroutine(result):
            VenueRouter._spawn_async(
                result, label="unsubscribe", instrument_id_str=instrument_id_str
            )

    @staticmethod
    def _make_bar_underlying_cmd(data_client: Any, bar_type_str: str, *, subscribe: bool) -> Any:
        """构造 bar 在通道切换时要迁移的订阅命令(command_id 必须 UUID4).

        返回 ``(kind, command)``, ``kind`` ∈ {"trade","quote","bar"} 决定调 data
        client 的哪个方法 (见 ``_BAR_KIND_METHODS``). 依据 NT 聚合语义(见
        ``_subscribed_bar_types`` 注释): INTERNAL+LAST→trade tick,
        INTERNAL+其它(BID/ASK/MID)→quote tick, EXTERNAL→bar.
        """
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import BarType
        from nautilus_trader.model import PriceType

        bt = BarType.from_str(bar_type_str)
        ts_init_ns = VenueRouter._wall_ns()

        if not bt.is_internally_aggregated():
            from nautilus_trader.live import SubscribeBars, UnsubscribeBars

            bar_cls = SubscribeBars if subscribe else UnsubscribeBars
            kwargs = {
                "bar_type": bt,
                "client_id": data_client.id,
                "venue": bt.instrument_id.venue,
                "command_id": UUID4(),
                "ts_init": ts_init_ns,
                "params": None,
            }
            return "bar", _instantiate_or_fields(cast(Any, bar_cls), kwargs)

        iid = bt.instrument_id
        if bt.spec.price_type == PriceType.LAST:
            from nautilus_trader.live import (
                SubscribeTrades as SubscribeTrades,
                UnsubscribeTrades as UnsubscribeTrades,
            )

            trade_cls = SubscribeTrades if subscribe else UnsubscribeTrades
            kwargs = {
                "instrument_id": iid,
                "client_id": data_client.id,
                "venue": iid.venue,
                "command_id": UUID4(),
                "ts_init": ts_init_ns,
                "params": None,
            }
            return "trade", _instantiate_or_fields(cast(Any, trade_cls), kwargs)

        from nautilus_trader.live import (
            SubscribeQuotes as SubscribeQuotes,
            UnsubscribeQuotes as UnsubscribeQuotes,
        )

        quote_cls = SubscribeQuotes if subscribe else UnsubscribeQuotes
        kwargs = {
            "instrument_id": iid,
            "client_id": data_client.id,
            "venue": iid.venue,
            "command_id": UUID4(),
            "ts_init": ts_init_ns,
            "params": None,
        }
        return "quote", _instantiate_or_fields(cast(Any, quote_cls), kwargs)

    @staticmethod
    def _bar_kind_declared_unsupported(data_client: Any, kind: str) -> bool:
        """data client 是否**显式声明**不支持某底层 kind 的订阅迁移.

        生产 adapter 的 ``_subscribe_trade_ticks`` / ``_subscribe_bars`` 要么是 warn-only
        stub(huaxin)、要么继承 NT 基类(``NotImplementedError``, 在 async 协程里才抛)——
        二者 ``hasattr`` 恒 True 且失败发生在协程里, venue_router 同步段无法捕获, 会把
        "其实没恢复"误记成 ``resubscribed_bars`` 成功. 故改由 adapter 通过类属性
        ``VENUE_FAILOVER_SUPPORTED_KINDS`` 显式声明能力:
        - 已声明且 kind 不在其中 → 确定不支持(返回 True)→ 上层抛异常 → 如实 warning;
        - 未声明(mock / sim / 未知 client)→ 回退 ``hasattr`` 尝试(返回 False).
        """
        declared = getattr(data_client, "VENUE_FAILOVER_SUPPORTED_KINDS", None)
        # 仅认可 set/frozenset 形式的声明; 未声明 / 格式不合法(未来 adapter 笔误)→ 回退
        # hasattr 尝试(返回 False), 不因一个坏声明把整条切换搞崩或变噪声.
        if not isinstance(declared, (set, frozenset)):
            return False
        return kind not in declared

    @staticmethod
    def _subscribe_bar_underlying(data_client: Any, bar_type_str: str) -> None:
        """在新 client 上重订 bar 的底层数据(切换迁移). 声明不支持 / 方法缺失时抛异常,
        由 ``_apply_routing`` 兜成 warning —— 如实暴露"该通道无法恢复此 K 线", 不静默假成功."""
        kind, cmd = VenueRouter._make_bar_underlying_cmd(data_client, bar_type_str, subscribe=True)
        if VenueRouter._bar_kind_declared_unsupported(data_client, kind):
            raise RuntimeError(
                f"{type(data_client).__name__} 声明不支持 bar 底层 {kind} 订阅 "
                f"(bar {bar_type_str}); 切换后该 K 线不会恢复"
            )
        method = (
            _quote_hook_names(data_client)[0] if kind == "quote" else _BAR_KIND_METHODS[kind][0]
        )
        if not hasattr(data_client, method):
            raise AttributeError(
                f"{type(data_client).__name__} 不支持 {method} "
                f"(bar {bar_type_str} 底层={kind}, 切换后无法恢复 K 线)"
            )
        result = getattr(data_client, method)(cmd)
        import asyncio

        if asyncio.iscoroutine(result):
            VenueRouter._spawn_async(
                result, label=f"subscribe_bar:{kind}", instrument_id_str=bar_type_str
            )

    @staticmethod
    def _unsubscribe_bar_underlying(data_client: Any, bar_type_str: str) -> None:
        """在老 client 上退订 bar 的底层数据(切换迁移). 声明不支持的 kind 直接跳过
        —— 老通道本就从未真订阅该 kind, 无需退订, 也不产生 noise."""
        kind, cmd = VenueRouter._make_bar_underlying_cmd(data_client, bar_type_str, subscribe=False)
        if VenueRouter._bar_kind_declared_unsupported(data_client, kind):
            return
        method = (
            _quote_hook_names(data_client)[1] if kind == "quote" else _BAR_KIND_METHODS[kind][1]
        )
        if not hasattr(data_client, method):
            raise AttributeError(
                f"{type(data_client).__name__} 不支持 {method} (bar {bar_type_str} 底层={kind})"
            )
        result = getattr(data_client, method)(cmd)
        import asyncio

        if asyncio.iscoroutine(result):
            VenueRouter._spawn_async(
                result, label=f"unsubscribe_bar:{kind}", instrument_id_str=bar_type_str
            )


def _write_venue_route_audit(
    *,
    previous: str | None,
    new_channel: str,
    operator: str,
    data_routed: list[str],
    exec_routed: list[str],
    warnings: list[str],
) -> None:
    """把通道切换记录写进 commands.log (L-10 审计补全).

    走 ``common.audit.get_commands_audit_writer`` 单例, 与 ``web_monitor`` 共享
    同一文件 (success_format 选 ``OK/FAIL`` 与 ``TRADE_CHANNEL_SWITCH`` 一致).

    审计失败不阻塞切换: AuditWriter 内部已 swallow 写盘异常, 这里再加一层
    顶层 try 防止 ``common.audit`` 路径异常 (例如配置目录不可写) 把整个
    切换流程带崩.
    """
    try:
        from my_trader_pkg.common.audit import get_commands_audit_writer

        writer = get_commands_audit_writer(success_format="OK/FAIL")
        writer.write(
            event_type="VENUE_ROUTE_SWITCH",
            success=not warnings,
            args={
                "previous_channel": previous,
                "new_channel": new_channel,
                "operator": operator or "anonymous",
                "data_routed": data_routed,
                "exec_routed": exec_routed,
                "warning_count": len(warnings),
            },
            error="; ".join(warnings) if warnings else "",
        )
    except Exception as e:
        logger.warning(
            "VENUE_ROUTE_SWITCH 审计写入异常 (不阻塞切换): operator=%s new=%s err=%s",
            operator or "anonymous",
            new_channel,
            e,
        )


_router_singleton: VenueRouter | None = None
_router_lock = threading.Lock()


def set_router(router: VenueRouter | None) -> None:
    """由装配期注入，供 IPC handler 拉取."""
    global _router_singleton
    with _router_lock:
        _router_singleton = router


def get_router() -> VenueRouter | None:
    with _router_lock:
        return _router_singleton


def track_bar_subscription_safe(bar_type_str: str) -> None:
    """软连接: 通知当前 router 跟踪一个 bar 订阅, 供通道切换(switch_to)时迁移其底层
    tick. router 未初始化(单通道 / 装配前)或异常时静默跳过, 不影响订阅本身.

    供两类 bar 订阅方调用 (二者都不经 quote 漏斗 ``_ensure_subscribed_quote``):
    - ``StrategyBridgeActor._ensure_subscribed_bar`` —— IPC strategy worker 经 BridgeActor;
    - event-driven actors 的 ``on_start`` —— 进程内 NT Actor 直接 ``subscribe_bars``.
    """
    try:
        r = _router_singleton
        if r is not None:
            r.track_bar_subscription(bar_type_str)
    except Exception:
        logger.debug("venue_router track_bar_subscription_safe(%s) 跳过", bar_type_str)


# ──────────────────────────────────────────────────────────────────
# AI 原生平台 Phase 1 S1.9 公共查询接口 (2026-05-14)
# ──────────────────────────────────────────────────────────────────
#
# 这些便捷函数供 AI 工具与 Web 监控读取当前激活通道. 仅"读"操作,
# 不修改路由状态; 写操作 (通道切换) 走 ``failover_channel`` AI 工具
# → CommandDispatcher → ``VenueRouter.switch_to`` 完整路径, 经
# PreTradeRiskPipeline 审批与审计.
#
# 不变式:
# - 这些函数**读** 模块级单例, 不依赖 NT 对象, 因此 AI Service 进程
#   (零 NT 依赖) 也可安全 import 与调用 (通过 IPC 反射到 HFT engine 后).
# - 返回值始终是 ``str | None`` / ``list[str]`` / ``dict`` 等基础类型,
#   不泄漏 NT/适配器内部对象.


def current_channel() -> str | None:
    """返回当前激活通道 id (``"huaxin"`` / ``"xtquant_miniqmt"`` / ...).

    Router 尚未初始化时返回 ``None``.

    AI 工具 (``check_channel_health`` / ``failover_channel``) 通过此函数
    判断"当前在哪条通道", 供 LLM 决策与展示.
    """
    r = _router_singleton
    return r.active_channel if r is not None else None


def list_channels() -> list[str]:
    """列出所有已注册的通道 id.

    Router 尚未初始化时返回空列表.
    """
    r = _router_singleton
    return list(r.known_channels) if r is not None else []


def channel_info() -> dict[str, Any]:
    """返回路由状态摘要, 供 AI 工具与 Web 监控展示.

    Returns
    -------
    dict
        ``{
            "active": str | None,            # 当前激活通道
            "known": list[str],              # 已注册通道列表
            "subscribed_count": int,         # 当前订阅标的数 (quote)
            "subscribed_bar_count": int,     # 当前订阅 bar_type 数
            "exchange_venues": list[str],    # A 股三交易所 venue
            "available": bool,               # router 是否已初始化
        }``
    """
    r = _router_singleton
    if r is None:
        return {
            "active": None,
            "known": [],
            "subscribed_count": 0,
            "subscribed_bar_count": 0,
            "exchange_venues": list(A_SHARE_VENUES),
            "available": False,
            "routing_capability": {
                "schema_version": VENUE_ROUTING_CAPABILITY_VERSION,
                "available": False,
                "runtime_switch_available": False,
                "restart_only": True,
                "mode": "restart_only",
                "reason": (
                    "公开动态 venue routing backend 不可用（venue_router 未装配）；"
                    f"{VENUE_ROUTING_RESTART_HINT}"
                ),
                "restart_hint": VENUE_ROUTING_RESTART_HINT,
                "backend": {"data": False, "exec": False},
            },
        }
    return {
        "active": r.active_channel,
        "known": list(r.known_channels),
        "subscribed_count": len(r._subscribed_instruments),  # 内部字段, 此处合法读取
        "subscribed_bar_count": len(r._subscribed_bar_types),
        "exchange_venues": list(A_SHARE_VENUES),
        "available": True,
        "routing_capability": r.get_routing_capability(),
    }


def venue_routing_capability() -> dict[str, Any]:
    """返回当前进程的 venue routing capability（无 router 时仍 fail-closed）。"""
    return dict(channel_info()["routing_capability"])


def routing_capability() -> dict[str, Any]:
    """``venue_routing_capability`` 的短别名，供 IPC/诊断调用。"""
    return venue_routing_capability()


# ──────────────────────────────────────────────────────────────────
# Edition A/B/C 三发行版切分 (架构 §6.3 第二层, 2026-05-15)
# ──────────────────────────────────────────────────────────────────
#
# ``load_active_channels(edition_config)`` 是三层切分模型的"第二层"
# (适配器懒加载), 与 ``license.py`` 的"第三层"(License Gate) 配合:
#
#   - 第一层 (pyproject.toml extras) 决定**能装上**哪些依赖
#   - 第二层 (本函数) 决定**会 import** 哪些 adapter (按 yaml 配置)
#   - 第三层 (License Gate) 在 import 前再做一次通道白名单校验
#
# 不变式:
# - Edition A 启动时, ``adapters.huaxin`` **不被 import**, 即便仓库里有这些
#   文件, Rust 缺失也不影响运行. (2026-08-18 共享层迁移后此不变式为真:
#   xtquant 侧共享依赖已改走 adapters.common, 不再连带拉入 huaxin 包.)
# - Edition B 启动时, ``adapters.xtquant`` **不被 import**.
# - Edition C 全加载.
# - 任何通道 import 失败都会以 ``ChannelLoadError`` 形式上抛, 不静默 fallback.
#
# 设计要点:
# - 本函数返回 ``dict[channel_id, AdapterFactory]``, 每个 factory 是一个
#   **callable**, 在 NT TradingNode 装配阶段才被实际调用. 这避免了 import
#   时就实例化 NT 对象 (NT 在某些进程不可用, e.g. AI Service).
# - License Gate 在 import 前调用 ``assert_channel_allowed()``, 保证 A 版
#   用户即便手动改 yaml 也无法越权 import huaxin.
# - 失败模式 fail-closed: 任一通道 import 失败则整体抛错, 让 本机进程 /
#   supervisor 看到清晰的错误信息.


class ChannelLoadError(RuntimeError):
    """通道 adapter 加载失败 (import / license 校验)."""


# B-E: venue type (yaml ``channels[*].type``) → license ``allowed_channels`` 命名的权威映射.
#
# license 白名单用类别名 ``"xtquant_miniqmt"`` / ``"huaxin"`` (见 ``license.DEFAULT_LIMITS``,
# 该处是 RHS 命名的唯一权威源); 而 yaml 的 type 用 ``"xtquant"`` / ``"huaxin"``. 二者命名
# 不一致, 在此集中归一. License 校验必须基于 channel **类别**(type)而非 yaml 的 key
# 别名(``channel_id`` 可由用户自定义)—— 否则:
#   - 非标准 key → 精确匹配失败 → **误拒**(过严)
#   - key 伪装成 allowed 名而 type 不符 → 精确匹配通过 → **越过 license 门**(layer-3 失效)
# 新增 venue type 时同步扩此表 + 下方 type 分发分支 + ``license.DEFAULT_LIMITS``.
_VENUE_TYPE_TO_LICENSE_CHANNEL: dict[str, str] = {
    "xtquant": "xtquant_miniqmt",
    "huaxin": "huaxin",
}


def load_active_channels(
    edition_config: dict[str, Any],
    *,
    enforce_license: bool = True,
) -> dict[str, AdapterFactory]:
    """按 edition 配置懒加载并返回各通道 adapter factory.

    Parameters
    ----------
    edition_config : dict
        从 ``configs/editions/<edition>.yaml`` 解析得到的 dict, 必须包含
        ``enabled_channels: list[str]`` 字段, 与 ``channels: dict`` 字段
        (key = channel_id, value 至少含 ``type`` ∈ {"xtquant", "huaxin"}).
    enforce_license : bool, default True
        True (生产) → 在 import 前调用 ``license.current().assert_channel_allowed()``;
        False (单元测试 / 离线工具) → 跳过 license 校验.

    Returns
    -------
    dict[str, AdapterFactory]
        ``{channel_id: factory_callable}``; factory_callable() 返回
        ``{"data": <factory_class_or_instance>, "exec": <factory_class_or_instance>}``,
        以便 NT TradingNode 通过 ``add_data_client_factory`` /
        ``add_exec_client_factory`` 挂载.

    Raises
    ------
    ChannelLoadError
        - enabled_channels 为空
        - 不识别的 channel type
        - License Gate 拒绝某通道
        - adapter import 失败 (Rust 缺失 / SDK 缺失 / xtquant 未安装)
    """
    enabled = edition_config.get("enabled_channels") or []
    if not enabled:
        raise ChannelLoadError("edition_config.enabled_channels 为空, 无法启动任何交易/行情通道")

    channels_meta = edition_config.get("channels") or {}
    factories: dict[str, AdapterFactory] = {}
    license_gate = None
    if enforce_license:
        # 软引用避免循环依赖 (license.py 不 import venue_router; 但反过来 OK)
        from my_trader_pkg.common.license import current as _license_current

        license_gate = _license_current()
        if license_gate is None:
            raise ChannelLoadError(
                "License Gate 未初始化; 请先调用 license.load_from_env() 或传 "
                "enforce_license=False (仅测试/离线工具)"
            )

    for channel_id in enabled:
        meta = channels_meta.get(channel_id, {})
        ch_type = meta.get("type") or channel_id  # 缺省按 channel_id 推断 type

        if license_gate is not None:
            # 基于 channel 类别(type)归一到 license 命名后再校验 (B-E): 不能用 yaml
            # 的 key 别名 (channel_id). 未知 type 不在映射内 → 原样传入, 必被 license
            # 拒绝 (fail-closed), 与下方 "未知 channel type" 分支一致, 不放松任何越权.
            license_channel = _VENUE_TYPE_TO_LICENSE_CHANNEL.get(ch_type, ch_type)
            try:
                license_gate.assert_channel_allowed(license_channel)
            except Exception as e:
                raise ChannelLoadError(
                    f"License Gate 拒绝通道 {channel_id!r} (type={ch_type}): {e}"
                ) from e

        try:
            if ch_type == "xtquant":
                factories[channel_id] = _make_xtquant_factory()
            elif ch_type == "huaxin":
                factories[channel_id] = _make_huaxin_factory()
            else:
                raise ChannelLoadError(
                    f"未知 channel type={ch_type!r} (channel_id={channel_id!r}); "
                    f"支持的 type: xtquant / huaxin"
                )
        except ChannelLoadError:
            raise
        except ImportError as e:
            raise ChannelLoadError(
                f"通道 {channel_id!r} (type={ch_type}) adapter import 失败: {e}; "
                f"请确认对应 edition extras 已安装 "
                f"(pip install '.[edition-{ch_type if ch_type != 'xtquant' else 'standard'}]' "
                f"或 edition-pro / edition-enterprise)"
            ) from e
        except Exception as e:
            raise ChannelLoadError(
                f"通道 {channel_id!r} (type={ch_type}) factory 构造失败: {e}"
            ) from e

    if not factories:
        raise ChannelLoadError("load_active_channels 未加载到任何通道 (license 全部拒绝?)")

    logger.info(
        "venue_router.load_active_channels: 已激活 %d 个通道 %s",
        len(factories),
        sorted(factories),
    )
    return factories


def _make_xtquant_factory() -> AdapterFactory:
    """xtquant 通道 factory builder. 失败时抛 ImportError, 由调用方包成 ChannelLoadError."""
    # import 必须在函数内, 让 Edition B 用户即便跑到这里也只在调用时失败,
    # 不污染模块级 import (Edition B 没装 xtquant).
    from my_trader_pkg.adapters.xtquant.factories import (
        XtQuantLiveDataClientFactory,
        XtQuantLiveExecClientFactory,
    )

    def _factory() -> dict[str, Any]:
        return {
            "data": XtQuantLiveDataClientFactory,
            "exec": XtQuantLiveExecClientFactory,
        }

    return _factory


def _make_huaxin_factory() -> AdapterFactory:
    """huaxin 通道 factory builder. 失败时抛 ImportError, 由调用方包成 ChannelLoadError.

    注意: 华鑫 factories 即便 .pyd 缺失也能 import (内部用 placeholder 兜底),
    所以这里需要进一步检查 factory 是否是 placeholder.
    """
    from my_trader_pkg.adapters.huaxin.factories import (
        HuaxinLiveDataClientFactory,
        HuaxinLiveExecClientFactory,
    )

    # 检查是否被 placeholder 兜底了 (说明 .pyd 缺失或 SDK 不可用).
    # __init__.py 里 _make_placeholder() 创建的类有 ``__name__`` 属性指向占位名.
    for cls, name in (
        (HuaxinLiveDataClientFactory, "HuaxinLiveDataClientFactory"),
        (HuaxinLiveExecClientFactory, "HuaxinLiveExecClientFactory"),
    ):
        if getattr(cls, "__name__", "") == name and getattr(cls, "__module__", "").endswith(
            "adapters.huaxin"
        ):
            # placeholder 类的 __module__ 是 ``adapters.huaxin`` (本地定义),
            # 真实工厂的 __module__ 是 ``adapters.huaxin.factories``.
            raise ImportError(
                f"华鑫 adapter 的 {name} 是 placeholder, 实际 factory 不可用 "
                f"(可能缺少 huaxin_adapter.pyd / 华鑫 SDK / Rust 编译产物)"
            )

    def _factory() -> dict[str, Any]:
        return {
            "data": HuaxinLiveDataClientFactory,
            "exec": HuaxinLiveExecClientFactory,
        }

    return _factory


def load_edition_config(edition: str, *, base_dir: str | Path | None = None) -> dict[str, Any]:
    """读取 ``configs/editions/<edition>.yaml`` 并返回 dict.

    Parameters
    ----------
    edition : str
        ``standard`` / ``pro`` / ``enterprise``.
    base_dir : str | Path, optional
        configs 根目录; 缺省从 ConfigManager 读 ``system.config_dir``
        (env ``MT_CONFIG_DIR``, default ``configs``).

    Raises
    ------
    ChannelLoadError
        文件不存在 / yaml 解析失败 / edition 字段不一致.
    """
    if base_dir is None:
        # MED-4 M-16 收敛: 走 ConfigManager 而不是 os.environ 直读, 保证单源.
        # ConfigSchema 注册了 system.config_dir, env_var=MT_CONFIG_DIR, default=configs.
        # ConfigManager 不可用(import 失败 / 未初始化)时 fallback 到原 env 读, 与历史一致.
        try:
            from my_trader_pkg.configs import get_config

            base_dir = get_config().get_str("system.config_dir", "configs")
        except Exception:
            import os

            base_dir = os.environ.get("MT_CONFIG_DIR", "configs")
    cfg_root = Path(base_dir)
    if not cfg_root.is_absolute():
        from my_trader_pkg.configs.manager import _PROJECT_ROOT

        cfg_root = _PROJECT_ROOT / cfg_root
    cfg_path = cfg_root / "editions" / f"{edition}.yaml"
    if not cfg_path.exists():
        raise ChannelLoadError(f"edition 配置文件不存在: {cfg_path}")

    try:
        import yaml  # PyYAML 在主依赖里, 但 types-PyYAML stub 未装
    except ImportError as e:
        raise ChannelLoadError(f"PyYAML 未安装, 无法解析 edition 配置: {e}") from e

    # MED-4 M-17 收敛: edition 配置不走 ConfigSchema, 因为它是 dynamic enum —
    # ``enabled_channels`` 与 ``channels`` 字段的 key 由用户/扩展运行时定义,
    # 数量与名称不固定, 无法预先注册到 schema. 这里直接 yaml.safe_load 是
    # 经过设计的, 不是绕过 ConfigManager. (动态 enum, 不在 schema)
    try:
        data = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
    except Exception as e:
        raise ChannelLoadError(f"edition 配置 yaml 解析失败 ({cfg_path}): {e}") from e

    if not isinstance(data, dict):
        raise ChannelLoadError(
            f"edition 配置必须是 yaml mapping, got {type(data).__name__} ({cfg_path})"
        )

    declared_edition = data.get("edition")
    if declared_edition != edition:
        raise ChannelLoadError(
            f"edition 配置文件 {cfg_path} 的 edition 字段 {declared_edition!r} "
            f"与请求的 {edition!r} 不一致"
        )

    return data


__all__ = [
    "A_SHARE_VENUES",
    "CHANNEL_RESTART_HINTS",
    "DEFAULT_RESTART_HINT",
    "VENUE_ROUTING_CAPABILITY_VERSION",
    "VENUE_ROUTING_RESTART_HINT",
    # Edition A/B/C 三发行版切分 (架构 §6.3 第二层)
    "AdapterFactory",
    "ChannelLoadError",
    "VenueRouter",
    "channel_info",
    "restart_hint_for_channel",
    "routing_capability",
    "venue_routing_capability",
    # Phase 1 S1.9 公共查询接口
    "current_channel",
    "get_router",
    "list_channels",
    "load_active_channels",
    "load_edition_config",
    "set_router",
    "track_bar_subscription_safe",
]
