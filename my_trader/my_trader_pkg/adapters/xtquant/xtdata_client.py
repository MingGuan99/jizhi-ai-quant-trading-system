"""迅投 QMT xtdata 行情适配器 —— NautilusTrader rc7 MarketDataClient"""

from __future__ import annotations

import asyncio
import logging
import numbers
import threading
import time
import weakref
from collections import deque
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, cast

from nautilus_trader.live import BarsResponse as _BarsResponse
from nautilus_trader.live.clients import MarketDataClient as _MarketDataClient

from my_trader_pkg.common.retry import RetryPolicy
from my_trader_pkg.common.tz_utils import cn_localtime as _project_localtime
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn
from my_trader_pkg.common.unknown import Unknown, is_unknown
from my_trader_pkg.market.trading_session import (
    is_a_share_trading_session,
)

from ._nt_compat import (
    CustomData,
    DataType,
    InstrumentId,
    InstrumentStatus,
    MarketStatusAction,
    QuoteTick,
)

_V2_API_AVAILABLE = True
_NAUTILUS_AVAILABLE = True
_LiveMarketDataClient = _MarketDataClient

from . import _XTDATA_AVAILABLE, resolve_xt_code, xt_stock_code_to_nt_exchange_iid

if _XTDATA_AVAILABLE:
    from xtquant import xtdata
else:
    # 无 SDK 时仍绑定模块属性, 供单测 patch / 赋值方法
    # (``xtdata.get_full_tick = MagicMock(...)``)。用 SimpleNamespace 而非 None：
    # None 会导致赋值 AttributeError，并让大量 Linux 单测假红。
    # 可用性仍由 ``_XTDATA_AVAILABLE`` 门控，不会把空壳当真实 SDK。
    import types as _types

    xtdata = _types.SimpleNamespace()

import contextlib

# D-2′: 五档旁路缓存 —— 零依赖纯 dict 模块 (无回向 import), 模块级导入
# 避免 lazy import 在测试 mock 窗口后的导入序敏感 (与 set_extras 的 lazy
# 模式不同: extras 有历史环顾虑, 本模块无)。
from my_trader_pkg.adapters.common.market_only_instruments import is_market_only
from my_trader_pkg.adapters.quote_depth_cache import set_depth as _set_l1_depth
from my_trader_pkg.common.paper_account import paper_sim_inflate_l1_book

from .xtdata_converter import (
    _first_level_raw,  # list/flat 双形式首档取值的权威实现
    _parse_xt_tick_time_ns,  # R3-D12: 单源化（权威实现在 converter）
    apply_paper_sim_book_liquidity,
    xtdata_l1_depth_arrays,  # D-2′: L1 五档提取 (旁路缓存用, 不构造 NT 对象)
    xtdata_l2order_to_xt_l2_order_tick,
    xtdata_l2transaction_to_trade_tick,
    xtdata_tick_to_extras,
    xtdata_tick_to_nautilus_quote_tick,
)
from .xtdata_types import (
    XTDATA_L2_PERIOD_ORDER,
    XTDATA_L2_PERIOD_TRANSACTION,
    XTDATA_L2_PERIODS,
    XtL2OrderTick,
)

if TYPE_CHECKING:
    from datetime import datetime

    # 桩实查（nt 1.231.0）: Clock / MessageBus 在 common.component,
    # InstrumentProvider 在 common.providers, cache 类型为 cache.cache.Cache,
    # 订阅命令在 data.messages 且已改名（SubscribeQuotes → SubscribeQuotes 等）。
    from ._nt_compat import Cache, Clock, InstrumentProvider

    # rc7 已移除 SubscribeData/UnsubscribeData 命令名（改走具体 SubscribeX）；
    # 仅注解使用，用 Any 别名表达，避免 attr-defined ignore。
    type SubscribeData = Any
    type UnsubscribeData = Any
    from nautilus_trader.live import (
        ClientCache,
        SubscribeQuotes,
        SubscribeTrades,
        UnsubscribeQuotes,
        UnsubscribeTrades,
    )
    from nautilus_trader.model import Venue

logger = logging.getLogger(__name__)  # pragma: no mutate


def _data_type_name(data_type: Any) -> str:
    """统一 v1/v2 DataType 的类型名字段。"""
    value = getattr(data_type, "type_name", None)
    if isinstance(value, str) and value:
        return value
    value = getattr(data_type, "type", None)
    name = value.__name__ if value is not None and hasattr(value, "__name__") else None
    if isinstance(name, str) and name:
        return name
    return str(value or data_type)


def _command_instrument_codes(command: Any) -> list[str]:
    """从订阅/退订命令解析标的代码列表（rc8 复数优先, 1.x 单数兜底）。

    rc8 ``nautilus_trader.live.SubscribeTrades/UnsubscribeTrades`` 只有复数字段
    ``instrument_ids``，1.x 单数 ``instrument_id`` 已删除；读单数会 AttributeError
    使逐笔成交订阅整链断流。只认 list/tuple —— 宽 getattr 会命中 MagicMock 的
    自动属性，静默迭代 0 项造成空订阅。
    """
    ids = getattr(command, "instrument_ids", None)
    if not isinstance(ids, (list, tuple)):
        ids = None
    if not ids:
        legacy = getattr(command, "instrument_id", None)
        ids = [legacy] if legacy is not None else []
    return [resolve_xt_code(iid) for iid in ids]


def _custom_data_instrument_code(command: Any) -> str | None:
    """rc8 自定义数据订阅命令的标的代码（无标的时返回 None）。

    rc8 ``SubscribeCustomData`` 没有 ``instrument_id`` 字段，标的由
    ``DataType.identifier`` 承载（``DataType.topic`` 即 ``type_name.identifier=...``）；
    1.x 旧命令仍带单数 ``instrument_id``，保留兜底。
    """
    identifier = getattr(getattr(command, "data_type", None), "identifier", None)
    if isinstance(identifier, str) and identifier:
        return resolve_xt_code(identifier)
    legacy = getattr(command, "instrument_id", None)
    return resolve_xt_code(legacy) if legacy is not None else None


def _xtdata_period_for_bar_type(bar_type: Any) -> str:
    """把 rc7 ``BarType`` 的时间聚合规格映射到 xtdata 周期串。

    xtdata 历史接口只提供时间聚合柱；内部聚合柱必须由 DataEngine 从 tick/bar
    流重建，不能把外部历史柱伪装成 INTERNAL。
    """
    source = str(getattr(bar_type, "aggregation_source", "")).upper().rsplit(".", 1)[-1]
    if source and source != "EXTERNAL" and not str(bar_type).upper().endswith("-EXTERNAL"):
        raise ValueError(f"xtdata 历史柱仅支持 EXTERNAL bar_type，收到 {bar_type!s}")
    spec = getattr(bar_type, "spec", None)
    if spec is None:
        raise ValueError(f"无法解析 bar_type 聚合规格: {bar_type!s}")
    aggregation = str(getattr(spec, "aggregation", "")).upper().rsplit(".", 1)[-1]
    try:
        step = int(spec.step)
    except (AttributeError, TypeError, ValueError):
        raise ValueError(f"无法解析 bar_type 聚合步长: {bar_type!s}") from None
    if step <= 0:
        raise ValueError(f"bar_type 聚合步长必须为正数: {bar_type!s}")
    if aggregation not in {"MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "YEAR"}:
        parts = str(bar_type).upper().split("-")
        if len(parts) >= 3:
            aggregation = parts[2]
    if aggregation == "MINUTE":
        return f"{step}m"
    if aggregation == "HOUR" and step == 1:
        return "60m"
    period_map = {"DAY": "1d", "WEEK": "1w", "MONTH": "1M", "YEAR": "1y"}
    if aggregation in period_map and step == 1:
        return period_map[aggregation]
    raise ValueError(f"xtdata 不支持的时间聚合规格: {bar_type!s}")


def _coerce_fill_data(value: Any) -> bool:
    """把 rc7 请求参数中的 fill_data 规范化为布尔值。"""

    if isinstance(value, bool):
        return value
    if isinstance(value, numbers.Integral) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        token = value.strip().lower()
        if token in {"1", "true", "yes", "on"}:
            return True
        if token in {"0", "false", "no", "off"}:
            return False
    raise ValueError(f"fill_data 必须是布尔值，收到: {value!r}")


# 2026-08-08 性能专项: _convert_batch 单回调消费时间片上限. 26k 全推大 burst 整批
# 同步消费按 ~37µs/tick 实测会独占 loop ~1s, 抖动心跳广播; 切片后经 call_soon
# 让出调度. 取模块级常量而非类属性: 单测 spec'd mock 不解析类属性真值.
_BATCH_SLICE_MAX_ITEMS = 500
_BATCH_SLICE_MAX_SEC = 0.005
# 回放过滤宽限 (2026-09-09): 会话水位线 = 订阅时刻 - 本宽限。60s 覆盖行情源
# 延迟 p99(~9s) + 双钟偏差(±200ms) 余量充足, 且保住订阅前 60s 内的最新快照帧。
_REPLAY_FILTER_GRACE_MS = 60_000
# R10-A-1 (2026-09-23 第十轮复核): 断流窗口留痕/告警的最小秒数。
# 会话水位线本身就允许 60s 宽限(见上), 故只有**超过宽限**的断流才可能真丢 bar ——
# 默认取 90s(60s 宽限 + 30s 余量), 低于阈值判为网络抖动不报, 防刷屏。
# env ``XTQUANT_DATA_GAP_MIN_SEC`` 可覆盖(<=0 关闭告警, 仍留痕)。
_DATA_GAP_MIN_SEC_DEFAULT = 90.0
#: 近期断流窗口留痕条数上限(有界, 防长跑内存增长)
_DATA_GAP_HISTORY_MAX = 8
# D-6 (2026-09-05): 自适应批窗最小值 —— 模块级 (同上, spec'd mock 不解析类属性真值,
# _batch_window_sec 的替身守卫路径取本常量)
_BATCH_WINDOW_MIN_MODULE: float = 0.005

_CONNECT_ERROR_THRESHOLD = 10

# D-4: stale 主判据 —— 单实例距上次 tick 超时后触发重连；检查周期与 grace 共用 timeout。
_STALE_TIMEOUT_SEC = 60.0
_STALE_CHECK_SEC = 5.0
# R3-D3: 连续重连无 tick 恢复 → 指数退避（节假日/休市日重连风暴防护）。
# 下限 300s：即使 timeout 被调小（测试/特殊部署）也不会退化成每周期重连；
# 上限 600s：真断流时仍保持分钟级自愈尝试。tick 恢复即复位（见 _touch_instance_last_tick）。
_STALE_BACKOFF_MIN_SEC = 300.0
_STALE_BACKOFF_MAX_SEC = 600.0

# 2026-09-23/25 阶段 1 (P0-A): 全推供数**独立**判活阈值 —— 与实例 tick 时钟彻底解耦。
# 为什么是 90s: 全推回调正常形态为 25–50 次/秒(2026-09-23 五引擎反算实测中位数 50/s),
# 交易时段 90s 零回调必属异常; 与 _STALE_TIMEOUT_SEC(60s) 刻意拉开, 避免
# 「全推告警」被实例级重连节奏掩盖。告警冷却与 _STALE_BACKOFF_MIN_SEC 同量级。
_WHOLE_DRY_TIMEOUT_SEC = 90.0
_WHOLE_DRY_ALERT_COOLDOWN_SEC = 300.0


def _stale_reconnect_policy() -> RetryPolicy:
    """现网 stale 节奏：指数底为 timeout，下限 300s、上限 600s、无抖动。

    每次现读模块常量，单测 monkeypatch ``_STALE_*`` 仍生效。
    [risk-reviewed: 行情 stale 只改委托 RetryPolicy，300–600s 休市节奏不变]
    """
    return RetryPolicy(
        base_delay=_STALE_TIMEOUT_SEC,
        backoff_factor=2.0,
        max_delay=_STALE_BACKOFF_MAX_SEC,
        jitter=False,
        min_delay=_STALE_BACKOFF_MIN_SEC,
    )


def _stale_backoff_sec(strikes: int) -> float:
    """连续 stale 重连第 ``strikes`` 次的退避秒数（权威：RetryPolicy）。"""
    return _stale_reconnect_policy().delay_for_attempt(max(int(strikes), 1))


# L-03 (audit_miniqmt_findings.md): subscribe_mode 合法取值. callback 走异步批
# 推 (_batch_buffer + _flush_batch_delayed), snapshot 走 _start_snapshot_loop
# 定期 get_full_tick. 拼写错误(如 "calback"/"polling")应当 __init__ 期 fail-fast,
# 而非到 _convert_and_handle / _connect 时走奇怪分支再回落到 callback 默认值.
_VALID_SUBSCRIBE_MODES: frozenset[str] = frozenset({"callback", "snapshot"})


class WholeQuoteHealth:
    """全推供数健康度（L1 裁决返回值）。轻量、可断言、零新依赖。"""

    __slots__ = ("state", "last_cb_age_s", "reason")

    def __init__(self, state: str, last_cb_age_s: float, reason: str) -> None:
        self.state = state
        self.last_cb_age_s = last_cb_age_s
        self.reason = reason

    def __repr__(self) -> str:
        return (
            f"WholeQuoteHealth(state={self.state!r}, "
            f"last_cb_age_s={self.last_cb_age_s!r}, reason={self.reason!r})"
        )


def _send_whole_dry_alert(reason: str, *, age_s: float) -> None:
    """全推干旱告警出口（与 tick_rate_metrics 同款：懒导入 + 缺配自动静默 + 不抛）。"""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(
            f"全推行情干旱: {reason}（阈值 {_WHOLE_DRY_TIMEOUT_SEC:.0f}s）",
            level="error",
        )
    except Exception:  # pragma: no cover - 告警面故障不反噬行情链路
        logger.debug("全推干旱告警投递失败(忽略)", exc_info=True)
    _ = age_s


def whole_quote_health(client: Any, *, now_mono: float | None = None) -> WholeQuoteHealth:
    """**全推供数健康度唯一权威判据**（2026-09-23/25 阶段 1, SPEC §5 P0-A）。

    状态机：``DISABLED``（未启用/未订阅成功）· ``HEALTHY`` · ``DRY``（超阈无回调）。

    **为什么必须独立于实例 tick 时钟**：2026-09-23 五引擎盘中实测全推回调速率掉到
    0.02 次/秒（正常 25–50 次/秒）、最长连续 45 min，而 `_stale_monitor_loop`
    **全程零告警** —— 它的 age 由「任意 tick」刷新，33 只逐标的订阅把实例时钟喂饱，
    全推整条通道停摆对上层完全不可见（定因见
    `docs/audit-archive/batch-20260930/全推供数链阶段0定因报告_20260923.md`）。
    """
    enabled = bool(
        client._whole_market_enabled if hasattr(client, "_whole_market_enabled") else False
    )
    seq = client._whole_market_seq if hasattr(client, "_whole_market_seq") else None
    if not enabled or seq is None:
        return WholeQuoteHealth("DISABLED", float("inf"), "全推未启用或未订阅成功")
    age = client._whole_cb_age_s(now_mono=now_mono)
    if age == float("inf"):
        return WholeQuoteHealth("DRY", float("inf"), "订阅在册但从未收到全推回调")
    if age > _WHOLE_DRY_TIMEOUT_SEC:
        return WholeQuoteHealth(
            "DRY", age, f"{age:.1f}s 无全推回调（阈 {_WHOLE_DRY_TIMEOUT_SEC:.0f}s）"
        )
    return WholeQuoteHealth("HEALTHY", age, f"{age:.2f}s 前收到全推回调")


def whole_quote_window_status(client: Any) -> dict[str, Any]:
    """行情活跃窗口的**公开只读探针**（状态面 / 运维 / 测试共用同一出口）。

    与 ``whole_quote_health`` 同为公开判活出口，但语义分工不同：三态只描述
    「供数事实」，本探针描述「窗口语义」——窗口外是**主动退订休眠**
    （``idle=True``），与「未启用 / 订阅失败」在运维上必须可区分（否则
    每天窗口外都会看到 DISABLED 而无法判断是设计态还是故障）。

    Returns:
        ``{"idle": bool | None, "enabled": bool, "window": str | None,
        "stale_monitor": bool}``。替身上读不到真值时为 ``None``（不猜）。
    """
    spec = _quote_window_spec_of(client)
    raw_idle = client._quote_idle if hasattr(client, "_quote_idle") else None
    stale = client._stale_task if hasattr(client, "_stale_task") else None
    stale_running = stale is not None and not (hasattr(stale, "done") and stale.done())
    fails = client._quote_resub_fail_count if hasattr(client, "_quote_resub_fail_count") else None
    idle_fails = (
        client._idle_unsub_fail_count if hasattr(client, "_idle_unsub_fail_count") else None
    )
    return {
        "idle": raw_idle if isinstance(raw_idle, bool) else None,
        "enabled": parse_quote_active_window(spec) is not None and quote_window_sane(spec),
        "window": spec or None,
        "stale_monitor": bool(stale_running),
        # P2-3（独立审计 2026-09-29）：窗口内重订失败此前只有 log.error，seq=None 时
        # 健康度落 DISABLED 而告警只对 DRY 生效 ⇒ 完全无行情是静默的。计数进状态面。
        "resub_fail_count": fails if isinstance(fails, int) and not isinstance(fails, bool) else 0,
        # 2026-09-30 24h 审计：窗口外退订失败计数进状态面 —— 全推退订有效性依赖
        # SDK 未真连验证，失败若不可观测则 idle=True 谎报降载（同上 P2-3 纪律）。
        "idle_unsub_fail_count": (
            idle_fails if isinstance(idle_fails, int) and not isinstance(idle_fails, bool) else 0
        ),
    }


def _whole_quote_unknown_fields(reason: str) -> dict[str, Any]:
    """三态**不可判**时的非静默产出：``UNKNOWN`` + 人读原因（+ 时段维度）。

    为什么需要它（二轮盲审 P2，2026-09-29）：门不通过时静默 ``return {}`` 会让前端
    看到 ``whole_quote_state === undefined`` ⇒ 落进「字段缺失不显示」的兼容分支渲染
    「正常」—— 本批要修的假绿便按构造可复发（缺陷只换了个触发点）。

    与「整族字段缺失」是两件事，不可混同：缺失只属于**真·旧引擎**（后端根本没有本节
    产出）；本函数覆盖「本引擎读不到三态原始位 / 算不出回调年龄」，必须显式标
    ``UNKNOWN`` 并留痕（``logger.warning``），由前端渲染成「未知」且**不计 issue**。
    """
    logger.warning("全推三态不可判 → 状态面产出 UNKNOWN: %s", reason)
    return {
        "whole_quote_state": "UNKNOWN",
        "whole_quote_age_sec": None,
        "whole_quote_reason": reason,
        # 时段维度照常产出（纯时段判据，与三态位可读性无关）：前端据此决定是否计异常。
        "whole_quote_in_session": _whole_quote_session_actionable(),
    }


def _whole_quote_status_fields(client: Any) -> dict[str, Any]:
    """全推供数健康度接进状态面（2026-09-29 审计：干旱在 UI 上显示为「正常」）。

    定因：三态判活唯一权威 ``whole_quote_health()`` 此前**唯一**调用方是干旱告警
    函数 ``_check_whole_quote_dry()``，结果不返回任何接口；而 ``_whole_market_failed``
    只在**订阅调用失败**时置 True ⇒「订阅成功但零 tick」（DRY）时恒为 False，偏偏
    前端唯一可见字段就是它 ⇒ 干旱显示为「正常」，且引擎一死（``/metrics`` 不可达）
    连进程内 metrics 都读不到。

    返回字段（**只增不改**既有字段名与语义，供 ``get_subscription_status()`` 并入）：
        whole_quote_state: ``DISABLED`` / ``DRY`` / ``HEALTHY``（唯一权威判活出口）；
            三态不可判时为 ``UNKNOWN``（见 ``_whole_quote_unknown_fields``）
        whole_quote_age_sec: 距上次全推回调秒数；``inf``（未启用或从未收到）转
            ``None`` —— JSON 无 Infinity 字面量；两种「无年龄」语义由 state 区分
        whole_quote_reason: 人读原因（含阈值；UNKNOWN 时为被拒/异常原因）
        whole_quote_scope: ``whole_market`` / ``subset_pool``（D-12c 子集全推池）
        whole_quote_filtered_count: 白名单池外标的累计过滤计数
        whole_quote_filter_set_size: 白名单规模（订阅 ∪ 注册标的）
        whole_quote_in_session: **是否在可据此判异常的交易时段**（盲审 P2，2026-09-29）。
            只补「该不该据此告警/显示为异常」这一维度，**不改** ``whole_quote_state``
            的原始供数语义（非交易时段它仍如实为 DRY）；口径与告警通道同源
            （``_whole_quote_session_actionable`` → ``_is_a_share_trading_session``）。
        whole_quote_idle: 是否处于**行情活跃窗口外的降载休眠**（2026-09-29 用户裁决）——
            真值时全推已**主动退订**（state 如实为 DISABLED），用于把「主动休眠」与
            「未启用 / 订阅失败」区分开；不参与任何判活计算。
        whole_quote_active_window: 本实例的活跃窗口配置（``HH:MM-HH:MM``）；``None``
            ＝ 未配置（恒活跃，既有消费者行为不变）。

    **为什么是模块级函数而不是实例方法**：``get_subscription_status()`` 在测试里常被
    ``MethodType`` 绑到 ``MagicMock(spec=...)`` 替身上，而替身上对**未绑定**的方法名
    读到的是子 Mock —— 子 Mock 被 ``dict.update()`` 当空可迭代吞掉，会静默不产出任何
    字段（本函数首版即踩此坑）；模块级调用永远是真实现。

    替身兼容（本文件既有「hasattr 三元直读」纪律的延伸）：spec'd 替身上这三个原始位
    读到的是子 Mock，``whole_quote_health`` 内的 age 比较会 TypeError ⇒ 两位非真实取值
    即产出 ``UNKNOWN`` 而非空字典（二轮盲审 P2：空字典正是「假绿可复发」的入口）；
    真实客户端 ``__init__`` 恒赋真实值，生产路径不受影响。

    健康度计算本身（含 ``_whole_cb_age_s`` 读数）异常**一律不出本函数**（二轮盲审 P3）：
    上抛会让 ``get_subscription_status()`` 整体失败 —— ``engine_assembly`` 侧吞掉后
    ``subscription`` 段整段消失，前端该行无数据仍显绿。故此处内部吞异常并转
    ``UNKNOWN`` + 留痕，既有 8 键由调用方照常交付。
    """
    enabled = client._whole_market_enabled if hasattr(client, "_whole_market_enabled") else None
    seq = client._whole_market_seq if hasattr(client, "_whole_market_seq") else None
    cb_mono = client._whole_cb_mono if hasattr(client, "_whole_cb_mono") else None
    # 订阅号口径（二轮盲审 P2）：写入点 ``self._whole_market_seq = seq`` 存的是 SDK
    # 返回的**原始** seq（未归一），而本文件另有 5 处消费点用 ``int(seq)``。此前门用
    # ``isinstance(seq, int)`` ⇒ 非 Python-int 订阅号（numpy 整数是生产侧真实形态）
    # 会让**整族字段消失**，且恰在全推最健康时 ⇒ 静默假绿。改用 ``numbers.Integral``
    # （numpy 整数类型族已注册）覆盖该形态；``bool`` 不是订阅号，显式排除。
    seq_ok = seq is None or (isinstance(seq, numbers.Integral) and not isinstance(seq, bool))
    if not isinstance(enabled, bool) or not seq_ok or not isinstance(cb_mono, (int, float)):
        return _whole_quote_unknown_fields(
            "全推三态原始位不可读（"
            f"enabled={type(enabled).__name__}, seq={type(seq).__name__}, "
            f"cb_mono={type(cb_mono).__name__}）⇒ 无法判活"
        )
    try:
        health = whole_quote_health(client)
    except Exception as exc:
        return _whole_quote_unknown_fields(
            f"全推健康度计算异常（{type(exc).__name__}: {exc}）⇒ 无法判活"
        )
    out: dict[str, Any] = {
        "whole_quote_state": health.state,
        "whole_quote_age_sec": (
            None if health.last_cb_age_s == float("inf") else round(health.last_cb_age_s, 3)
        ),
        "whole_quote_reason": health.reason,
        # 盲审 P2（2026-09-29）：三态是纯 age 判据，午休/收盘后/夜间/周末恒判 DRY,
        # 而告警通道有交易时段闸（按设计不发）⇒ 面板必须拿到同一维度才不会每日误红。
        # **不参与** ``whole_quote_state`` 的计算（那是供数事实，不许被时段粉饰）。
        "whole_quote_in_session": _whole_quote_session_actionable(),
    }
    # 窗口外降载休眠维度（2026-09-29 用户裁决）：**只增字段**、不改 state 语义 ——
    # 休眠期 seq 已退订，state 如实为 DISABLED；本段让面板/日报把「主动休眠」
    # 与「未启用 / 订阅失败」区分开，且不参与任何判活计算。与公开探针
    # ``whole_quote_window_status`` **同源**（禁第二份直读副本）。
    _win = whole_quote_window_status(client)
    if _win["idle"] is not None:
        out["whole_quote_idle"] = _win["idle"]
    out["whole_quote_active_window"] = _win["window"]
    if enabled and seq is not None:
        pool = client._whole_pool_codes if hasattr(client, "_whole_pool_codes") else None
        # D-12c: ``_whole_pool_codes`` 为 set ＝本次订阅即子集池码表；None ＝全市场
        # （含池码表失败回退全市场）。与白名单 ``_whole_filter_set`` 语义分离，不可混用。
        out["whole_quote_scope"] = "subset_pool" if isinstance(pool, set) else "whole_market"
    filtered = client._whole_filtered_count if hasattr(client, "_whole_filtered_count") else None
    if isinstance(filtered, int) and not isinstance(filtered, bool):
        out["whole_quote_filtered_count"] = filtered
    filter_set = client._whole_filter_set if hasattr(client, "_whole_filter_set") else None
    if isinstance(filter_set, set):
        out["whole_quote_filter_set_size"] = len(filter_set)
    return out


def _bigqmt_dto_to_tick_payload(quote: Any) -> dict[str, Any]:
    """BigQMT ``QuoteDTO`` → 既有 xtdata tick payload（数值字段，fail-closed）。

    ``QuoteDTO.as_dict()`` 会把 Decimal 转成字符串，而既有转换器只接受 int/float
    （``xtdata_converter`` 的 ``lastPrice`` 类型守卫），因此这里按 DTO 属性直接构造：
    - ``lastPrice`` 数值；
    - ``bidPrice``/``askPrice``/``bidVol``/``askVol`` 用 list 形式（转换器只认 list 或
      ``bidPrice[0]`` 平铺键，标量放 ``bidPrice`` 会被判缺失）；
    - ``time`` 统一回毫秒，供 ``_parse_xt_tick_time_ns`` 还原 ``ts_event``。
    无 symbol 或数值非法时抛 ``ValueError``，由调用方计数丢弃（不静默降零）。
    """

    symbol = str(getattr(quote, "symbol", "") or "")
    if not symbol:
        raise ValueError("BigQMT quote symbol is required")
    try:
        last_price = float(getattr(quote, "last_price", 0) or 0)
        bid_price = float(getattr(quote, "bid_price", 0) or 0)
        ask_price = float(getattr(quote, "ask_price", 0) or 0)
        bid_size = float(getattr(quote, "bid_size", 0) or 0)
        ask_size = float(getattr(quote, "ask_size", 0) or 0)
        source_ts_ns = int(getattr(quote, "source_ts_ns", 0) or 0)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("BigQMT quote fields are invalid") from exc
    event_time_ms = source_ts_ns // 1_000_000 if source_ts_ns > 0 else 0
    return {
        "code": symbol,
        "stock_code": symbol,
        "symbol": symbol,
        "lastPrice": last_price,
        "bidPrice": [bid_price],
        "askPrice": [ask_price],
        "bidVol": [bid_size],
        "askVol": [ask_size],
        "time": event_time_ms,
        "source_ts_ns": source_ts_ns,
    }


def _whole_quote_active(client: Any) -> bool:
    """全推通道是否正在供数（P-20260827-04 唯一权威判定）.

    官方文档 (docs/xtdata.md「请求限制」) 建议单股订阅 ≤50; MC 链 5 实例
    × 111 标的 = 555 个单股订阅同压一个 MiniQMT 服务, 且单股推送通道在
    引擎进程内持续零到达 (2026-08-25~27 三日 stale 实证, 同机进程外探针
    同姿势 111/111 全到达). 全推 ``subscribe_whole_quote`` 一次覆盖全市场
    (实测 ~5400 tick/s), 订阅命令与重连恢复只登记意图 (refcount /
    ``_xt_subscriptions`` / status 语义不变), 不再逐标的触 SDK.

    实现要点 (测试替身兼容): 三态在类上有默认值 (见类体), ``MagicMock(
    spec=...)`` 替身可读且恒 truthy —— 严格身份比较判 False 走逐标的
    原路径, 显式设置真值的替身按真值判定。全推订阅失败 (failed /
    seq=None) 时返回 False, 订阅/重连恢复自动回落逐标的通道, 双通道互备.
    """
    return bool(
        client._whole_market_enabled is True
        and client._whole_market_seq is not None
        and client._whole_market_failed is False
    )


# M-03: xtdata 指标 inc 兜底辅助. metrics_server 不可用 (导入失败 / 启动期未挂载)
# 时静默忽略, 不阻塞行情主链路. 模式参考 huaxin/metric_helper._metric_call.
def _inc_metric_safe(attr: str, *, by: int = 1) -> None:
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        metric.inc(by=by)
    except Exception:
        logger.debug("[xtdata metric] %s.inc 失败 (non-fatal)", attr, exc_info=True)


# 同上, observe 形态 (直方图). e2e 延迟直方图每 tick 一采 (2026-09-08),
# observe 内部锁 + dict 写 ~µs 量级, D-12c 池内码表 (6-10k tick/s) 下
# 预算 <1% 单核。
def _observe_metric_safe(attr: str, value: float) -> None:
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        metric.observe(value)
    except Exception:
        logger.debug("[xtdata metric] %s.observe 失败 (non-fatal)", attr, exc_info=True)


def _fmt_diag_price(v: Any) -> str:
    """过滤 tick 诊断日志专用格式化: 数值 (含 ``nan`` / ``inf``) → 4 位小数;
    非数值 (``None`` / ``str`` 等) → ``repr``. 绝不抛异常 —— 诊断日志不能在
    行情热路径再制造新的故障点.
    """
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        return repr(v)
    return f"{v:.4f}"


# P1-03 (2026-07-24): 方案 B 运维兜底信号 —— 距上次成功 tick 的秒数。
# Prometheus scrape 时由 metrics_server 采样 get_last_tick_age_seconds()。
# 0.0 表示尚未收到任何 tick（告警侧应配合「引擎已启动且交易时段」条件）。
# D-3: 模块级时钟保留作全局兼容 / 无存活实例时的回退；多实例以 per-client 为准。
_LAST_TICK_MONO: float = 0.0
_LAST_TICK_LOCK = threading.Lock()
# D-3: 存活 XtQuantLiveDataClient 弱引用登记（key=str(client_id)）
_CLIENTS: weakref.WeakValueDictionary[str, Any] = weakref.WeakValueDictionary()
# 锁纪律 P3（锁分析报告 2026-08-15）：_CLIENTS 由 loop 线程增删、metrics HTTP
# 线程快照迭代，无锁迭代偶发 RuntimeError（被 metrics_server 吞掉后采样丢失）。
_CLIENTS_LOCK = threading.Lock()


def _batch_max_time(datas: dict) -> int | float | None:
    """R5-F1 v2: 批内 tick ``time`` 字段最大值 (ms)；全部缺失/脏值返回 ``None``.

    计活判据辅助 —— 只认数值型 ``time`` (官方 tick 字段, 毫秒 UTC),
    忽略缺失与脏值 (全缺时由调用方走「回调到达即计活」兜底)。
    """
    _best: int | float | None = None
    for _v in datas.values():
        if not isinstance(_v, dict):
            continue
        _t = _v.get("time")
        if isinstance(_t, (int, float)) and (_best is None or _t > _best):
            _best = _t
    return _best


def touch_last_tick() -> None:
    """热路径：成功处理一条 tick 后刷新模块级单调时钟戳（全局兼容）。"""
    global _LAST_TICK_MONO
    with _LAST_TICK_LOCK:
        _LAST_TICK_MONO = time.monotonic()


def get_last_tick_age_seconds(client_id: str | None = None) -> float:
    """返回距上次 tick 的秒数；尚未收到任何 tick 时返回 0.0。

    D-3:
    - 有 ``client_id`` → 该实例 age
    - ``None`` → 所有**活跃**存活实例 age 的 max；若无实例则回退模块 ``_LAST_TICK_MONO``
    R3-D8: 已断开实例在 ``_disconnect`` 摘除注册并复位时钟；此处再按
    ``_shutting_down`` / 零时钟过滤，杜绝停用实例让方案 B 指标永久飙高。
    """
    if client_id is not None:
        with _CLIENTS_LOCK:
            client = _CLIENTS.get(str(client_id))
        if client is None:
            return 0.0
        return float(client._instance_last_tick_age())
    with _CLIENTS_LOCK:
        clients = list(_CLIENTS.values())
    ages = [
        float(c._instance_last_tick_age())
        for c in clients
        if not (c._shutting_down if hasattr(c, "_shutting_down") else False)
    ]
    ages = [a for a in ages if a > 0.0]
    if ages:
        return max(ages)
    with _LAST_TICK_LOCK:
        ts = _LAST_TICK_MONO
    if ts <= 0.0:
        return 0.0
    return max(0.0, time.monotonic() - ts)


def has_received_tick() -> bool:
    """是否曾收到过任何 tick（模块级或任一活跃实例）—— 区分「从未供数」与「刚供数」.

    ``get_last_tick_age_seconds`` 对「从未收到」与「1 秒内刚收到」都返回 0.0
    （歧义哨兵），断连诊断等调用方需要区分「行情链路从未就绪」与「行情仍在
    刷新」（2026-09-22 24h 审计 F-C-05：修前初判把前者误报成「行情仍在更新」，
    把排障方向指向交易通道）。
    """
    with _CLIENTS_LOCK:
        clients = list(_CLIENTS.values())
    for c in clients:
        if (
            not (c._shutting_down if hasattr(c, "_shutting_down") else False)
            and float(c._instance_last_tick_age()) > 0.0
        ):
            return True
    with _LAST_TICK_LOCK:
        return _LAST_TICK_MONO > 0.0


def get_last_quote_ts_event_ns(iid_str: str) -> int:
    """某标的最近一条成功转换 tick 的 ts_event(ns), 跨存活 client 取最大; 无则 0.

    行情→指令延迟直方图 (hx_quote_to_order_latency_ms) 的行情侧锚点:
    下单发送时刻 - 本值 = 策略决策所依据的最新行情年龄 + 决策计算耗时。
    数据源 = 各 client 的 ``_ts_event_last`` 非递减钳位表 (与 L2 共用,
    生产现役通道 L2 未挂载, 实际只含 quote 路径)。锁纪律同 ``_CLIENTS``
    快照迭代 (P3 锁分析 2026-08-15); 调用频次 = 下单频次, 非热路径。
    """
    with _CLIENTS_LOCK:
        clients = list(_CLIENTS.values())
    best = 0
    for c in clients:
        # hasattr + 直读 (三参私有 getattr 会吃 private_getattr 棘轮债)
        if hasattr(c, "_shutting_down") and c._shutting_down:
            continue
        _tsel = c._ts_event_last if hasattr(c, "_ts_event_last") else None
        if not isinstance(_tsel, dict):
            continue
        v = _tsel.get(iid_str, 0)
        if isinstance(v, int) and v > best:
            best = v
    return best


def _is_a_share_trading_session(now: datetime) -> tuple[bool, str]:
    """**兼容薄壳**（2026-09-24 单源化）：真实现在
    ``my_trader_pkg.market.trading_session.is_a_share_trading_session``。

    保留本模块同名函数而非直接 import，是为了让历史 killer 测试的
    ``patch.object(xtdata_client, "_is_a_share_trading_session")`` 继续有效
    （该 patch 依赖「名字是本模块内定义」）—— 行为与共享实现逐字等价。
    """
    return is_a_share_trading_session(now)


def _whole_quote_session_actionable(now: datetime | None = None) -> bool:
    """全推干旱**该不该据此判异常/告警**的时刻闸（盲审 P2，2026-09-29）。

    时段权威源**唯一**：``_is_a_share_trading_session``（薄壳 → 共享实现
    ``my_trader_pkg/market/trading_session.py::is_a_share_trading_session``），
    本函数只承载「哪些状态算 actionable」这一条策略，**不新造第二份时段判定**。

    为什么需要它：三态判活 ``whole_quote_health()`` 是**纯 age 判据**，而午休
    （11:31–13:00）/ 收盘后 / 夜间 / 周末全推本就停推 ⇒ 恒判 DRY。诊断面板若只看
    age 就会在上述时段恒显「干旱 + warning」，而告警通道按设计**不发**
    （``_check_whole_quote_dry`` 有同时段闸）⇒ 每日复现的错误红 + 口径分叉。

    口径与 ``_check_whole_quote_dry`` 既有实现**逐字一致**（含集合竞价
    ``pre_open_auction`` 也放行），两处现共用本函数以保证同源；判定失败
    fail-closed 返回 False（无交易日历场景下不退化成全天告警风暴）。
    """
    if now is None:
        # 单源降级路径（2026-09-29 抽取到 _cn_now）：本处与窗口判据共用同一份
        # tz_utils→本地墙钟回退，不再各持一份。
        now = _cn_now()
    is_open = False
    state = ""
    try:
        is_open, state = _is_a_share_trading_session(now)
    except Exception:
        # 判定面不可得 → 保持 fail-closed（无交易日历场景不得退化成全天告警风暴），
        # 但不再静默吞掉：留 warning 让「时段判定失效」在日志里可见（同单出口化纪律）。
        logger.warning("交易时段判定失败，按非交易时段处理(fail-closed)", exc_info=True)
    return bool(is_open) or state == "pre_open_auction"


def _cn_now() -> datetime:
    """CN 时区当前时间；tz_utils 不可用时回退本地墙钟（aware）。

    单源抽取（2026-09-29）：此前 ``_whole_quote_session_actionable`` 与
    ``_stale_monitor_loop`` 各持一份同名降级路径，新增窗口判据若再抄第三份
    即成本库反复清理的「同语义、双实现」。
    """
    try:
        from my_trader_pkg.common.tz_utils import now_cn as _now_cn

        return _now_cn()
    except Exception:
        return _project_now_cn()


#: 行情活跃窗口 env（``HH:MM-HH:MM``）。**空/未设 = 恒活跃**（保持既有行为，
#: 主引擎 / ebb 等消费者不受影响）；由 MC 动能确认五户 launcher 注入
#: （2026-09-29 用户裁决：窗口外退订全推做降载休眠，进程仍常驻以保 T+1
#: 次日 09:35 的 Sandbox 真实撮合卖出）。
QUOTE_ACTIVE_WINDOW_ENV = "MT_QUOTE_ACTIVE_WINDOW"
#: 窗口边界检查周期（秒）—— 进入窗口的最坏重订延迟。
_QUOTE_WINDOW_CHECK_SEC = 20.0


def parse_quote_active_window(spec: Any) -> tuple[int, int] | None:
    """解析 ``"HH:MM-HH:MM"`` → ``(起分钟, 止分钟)``（当日分钟数）。

    空 / 非法 / 越界一律返回 ``None``（= 恒活跃）。**fail-open 是刻意的**：
    本开关只用于降载，配置写坏时退化成「照旧全天订阅」，而不是静默断流。
    """
    if spec is None:
        return None
    text = str(spec).strip()
    if not text:
        return None
    parts = text.split("-")
    if len(parts) != 2:
        return None
    out: list[int] = []
    for part in parts:
        hh_mm = part.strip().split(":")
        if len(hh_mm) != 2:
            return None
        try:
            hh, mm = int(hh_mm[0]), int(hh_mm[1])
        except ValueError:
            return None
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            return None
        out.append(hh * 60 + mm)
    return out[0], out[1]


def in_quote_active_window(now: datetime, spec: Any) -> bool:
    """``now`` 是否落在活跃窗口内；未配置 / 非法 → ``True``（恒活跃）。"""
    window = parse_quote_active_window(spec)
    if window is None:
        return True
    start, end = window
    cur = now.hour * 60 + now.minute
    if start <= end:
        return start <= cur <= end
    # 跨午夜窗口（如 21:00-02:00）：命中任一侧即算窗口内
    return cur >= start or cur <= end


def quote_supply_actionable(spec: Any, now: datetime | None = None) -> bool:
    """全推「该活跃 / 该据此判异常」的**唯一合取判据** = 活跃窗口 ∧ 交易时段。

    两处消费共用（``_stale_monitor_loop`` 的重连闸、``_check_whole_quote_dry``
    的告警闸）—— 与 ``_whole_quote_session_actionable`` 同一条纪律：判据单源、
    禁止内联复写（否则「面板报异常而重连放行」这类分叉会静默复发）。
    """
    _now = now if now is not None else _cn_now()
    return (not quote_window_sane(spec) or in_quote_active_window(_now, spec)) and (
        _whole_quote_session_actionable(_now)
    )


def _quote_window_spec_of(client: Any) -> str:
    """替身兼容地读窗口配置（**直读属性，不经实例方法**）。

    为什么必须直读：``MagicMock(spec=XtQuantLiveDataClient)`` 替身上，`_connect` /
    `_stale_monitor_loop` 常被绑成真实现而**新方法未绑定** —— 此时
    ``self._quote_window_enabled()`` 读到的是 truthy 子 Mock（首版实测：37 个既有
    用例因 ``_quote_window_task`` 直读而 AttributeError 全红）。非 ``str`` 一律回落
    空串 = 恒活跃，与本文件既有「hasattr 三元直读 + 类型守卫」纪律一致。
    """
    spec = client._quote_active_spec if hasattr(client, "_quote_active_spec") else ""
    return spec if isinstance(spec, str) else ""


#: 活跃窗口必须与之有交集的交易时段（09:15–15:00 的当日分钟数）—— P3-6 启动校验。
_TRADING_MINUTES_SPAN = (9 * 60 + 15, 15 * 60)


def quote_window_sane(spec: Any) -> bool:
    """窗口是否**语义合理**（P3-6，独立审计 2026-09-29）：起 < 止 且与交易时段有交集。

    ``parse_quote_active_window`` 只判**格式**；语义错的窗口（整体落在交易时段外，
    或起止写反被 ``start>end`` 当成跨午夜）会让引擎在交易时段整天休眠且两处闸门
    全关 ⇒ **静默无行情**。不合理一律退回「恒活跃」（= 改前行为）并留 warning，
    fail-open 方向与本文件既有「非法配置回退」一致。
    """
    window = parse_quote_active_window(spec)
    if window is None:
        return True  # 未配置 ⇒ 恒活跃，不属「不合理」
    start, end = window
    if start >= end:
        return False  # 本域不支持跨午夜；起止写反即语义错误
    lo, hi = _TRADING_MINUTES_SPAN
    return not (end < lo or start > hi)


async def _subscribe_whole_market_bounded(client: Any) -> None:
    """全推 RPC 与迟到回收共用一份在途任务；超时不能释放单飞占位。

    所有生产入口均在客户端事件循环调用本函数。RPC 与退订均在 executor
    执行，短锁只交换完成/超时状态；每次调用的等待仍受连接超时限制。
    """

    # 完成 future 不代表等待方已结算；串行结算避免旧超时清理新等待方的 seq。
    wait_lock = vars(client).get("_whole_subscribe_wait_lock")
    if not isinstance(wait_lock, asyncio.Lock):
        wait_lock = asyncio.Lock()
        client._whole_subscribe_wait_lock = wait_lock
    async with asyncio.timeout(client._connect_timeout_sec + 5.0):
        await wait_lock.acquire()
    try:

        def retire_subscription(seq: Any) -> None:
            # 清理所有权独立于当前活动 seq；休眠/断连会清后者，不能抹掉待清偿项。
            client._whole_subscribe_orphan_seq = seq
            try:
                xtdata.unsubscribe_quote(seq)
            except Exception as exc:
                # 保留订阅号，下次仅重试退订，不允许再注册第二份。
                client._log.error(f"迟到全推退订失败 (seq={seq}): {exc}")
                raise
            else:
                if client._whole_market_seq == seq:
                    client._whole_market_seq = None
                if vars(client).get("_whole_subscribe_orphan_seq") == seq:
                    client._whole_subscribe_orphan_seq = None

        def observe_completion(done: Any) -> None:
            if not done.cancelled():
                exc = done.exception()
                if exc is not None and retired.is_set():
                    client._log.error(f"全推后台订阅或迟到清理失败: {exc}")

        pending = vars(client).get("_whole_subscribe_pending")
        if pending is None or pending[0].done():
            retired = threading.Event()
            completed = threading.Event()
            completion_lock = threading.Lock()
            generation = vars(client).get("_session_gen")
            idle_epoch = vars(client).get("_quote_idle_epoch", 0)
            # 退订失败的具体 seq 仍有清理属主；先清偿，不用活动状态推断所有权。
            orphan_seq = vars(client).get("_whole_subscribe_orphan_seq")

            def subscribe_and_retire() -> None:
                if orphan_seq is not None:
                    retired.set()
                    retire_subscription(orphan_seq)
                    return
                try:
                    client._do_subscribe_whole_market()
                finally:
                    # 同一短锁握手，覆盖「线程刚完成，等待方才超时」的竞争窗口。
                    with completion_lock:
                        should_retire = (
                            retired.is_set()
                            or vars(client).get("_shutting_down") is True
                            or vars(client).get("_session_gen") != generation
                            or vars(client).get("_quote_idle_epoch", 0) != idle_epoch
                        )
                        seq = client._whole_market_seq if should_retire else None
                        if should_retire:
                            retired.set()
                        completed.set()
                    # worker 自己回收迟到结果，事件循环关停后仍可完成清理。
                    if seq is not None:
                        retire_subscription(seq)

            future = client._loop.run_in_executor(None, subscribe_and_retire)
            pending = (future, retired, completed, completion_lock)
            client._whole_subscribe_pending = pending

            future.add_done_callback(observe_completion)
        future, retired, completed, completion_lock = pending
        try:
            await asyncio.wait_for(
                asyncio.shield(future), timeout=client._connect_timeout_sec + 5.0
            )
        except BaseException:
            with completion_lock:
                already_retired = retired.is_set()
                retired.set()
                if completed.is_set() and not already_retired:
                    # worker 已经过握手点，改由回收任务接替单飞占位。
                    seq = client._whole_market_seq
                    if seq is not None:
                        cleanup = client._loop.run_in_executor(None, retire_subscription, seq)
                        client._whole_subscribe_pending = (
                            cleanup,
                            retired,
                            completed,
                            completion_lock,
                        )
                        cleanup.add_done_callback(observe_completion)
            raise
        if retired.is_set():
            raise RuntimeError("前次全推订阅已失效，回收完成后下周期重新订阅")
    finally:
        wait_lock.release()


class XtQuantLiveDataClient(_MarketDataClient):
    """迅投 QMT xtdata 行情适配器。

    支持两种连接模式：
    1. 本地 MiniQMT 模式（Windows）—— xtdata.connect(port)
    2. Token 云模式（跨平台）—— xtdatacenter.set_token() → init()
    """

    @property
    def log(self) -> Any:
        """Adapter logger for code migrated from the v1 component logger."""
        return self._log

    @property
    def _log(self) -> Any:
        # private_getattr 清偿: 旧字面 getattr("__xtquant_log") 不参与名称改写,
        # 恒读不到 setter 写入的实例属性; 保持既有可观测语义(回退模块 logger).
        return logger

    @_log.setter
    def _log(self, value: Any) -> None:
        self.__xtquant_log = value

    # v1 stores these values on private component fields; rc7 exposes the
    # corresponding public attributes.  The bridge keeps one backing value so
    # legacy mixins and the new hooks observe identical state.
    @property
    def loop(self) -> Any:
        return self._loop

    @loop.setter
    def loop(self, value: Any) -> None:
        self._loop = value

    @property
    def _loop(self) -> Any:
        """Resolve the owner loop dynamically after rc7 runtime binding."""
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（鸭子替身缺槽安全,
        # 语义与三参 getattr 缺省完全一致; 仓内先例见 recovery EPG 探测）。
        runtime = self._runtime if hasattr(self, "_runtime") else None
        bound = getattr(runtime, "event_loop", None)
        if bound is not None:
            return bound
        return self._legacy_loop if hasattr(self, "_legacy_loop") else None

    @_loop.setter
    def _loop(self, value: Any) -> None:
        self._legacy_loop = value

    @property
    def clock(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_MarketDataClient, "clock", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("clock NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（hasattr 对 C 槽
        # pre-init 的 AttributeError 同样返回 False, 各状态下与三参
        # getattr 缺省语义逐字一致）。
        return self._clock if hasattr(self, "_clock") else None

    @clock.setter
    def clock(self, value: Any) -> None:
        self._clock = value

    @property
    def cache(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_MarketDataClient, "cache", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("cache NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（同 clock 槽语义）。
        return self._cache if hasattr(self, "_cache") else None

    @cache.setter
    def cache(self, value: Any) -> None:
        self._cache = value

    @property
    def client_id(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_MarketDataClient, "client_id", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("client_id NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（桥接实例槽,
        # __init__ v1 形态构造即写; 未写期 None 为既有语义）。
        return self._client_id if hasattr(self, "_client_id") else None

    @client_id.setter
    def client_id(self, value: Any) -> None:
        self._client_id = value

    @property
    def venue(self) -> Any:
        if _V2_API_AVAILABLE:
            # Existing xtquant mixins may define the same name (for example
            # ``XtQuantRecoveryMixin.venue``). Read the NT owner descriptor
            # explicitly so a legacy class attribute cannot shadow rc7 state.
            owner_attr = getattr(_MarketDataClient, "venue", None)
            if owner_attr is not None:
                try:
                    # 非描述符属性/未绑定槽的 AttributeError 一并回退桥接槽
                    # （debug 留痕, 棘轮 silent_swallow 清偿）。
                    return owner_attr.__get__(self, type(self))
                except AttributeError:
                    logger.debug("venue NT 描述符读取失败, 回退桥接槽", exc_info=True)
        # 棘轮 private_getattr 清偿: hasattr 探测 + 直读（桥接实例槽,
        # 未写期 None 为既有语义）。
        return self._venue if hasattr(self, "_venue") else None

    @venue.setter
    def venue(self, value: Any) -> None:
        self._venue = value

    # | None = spec 替身三态 (mock 读出非 float, isinstance 守卫回最小窗; 与 D-1
    # _pending_whole 同款 mypy 兼容写法)
    _BATCH_WINDOW_SEC: float | None = 0.1
    _BATCH_MAX_SIZE: int = 500
    # D-6 (2026-09-05): 自适应批窗 —— 低活跃期不再恒吃 100ms 延迟 (实测报告
    # §S4: 批窗为端到端主导项, 低活跃场景策略 tick 链路均值 ~50ms)。窗口在
    # [MIN, _BATCH_WINDOW_SEC] 间按批速率 EMA 线性插值 (连续函数无震荡, 不需
    # 迟滞); 500 条上限触顶 flush 语义不变; XTQUANT_ADAPTIVE_BATCH=0 回滚恒定窗。
    _BATCH_WINDOW_MIN_SEC: float = _BATCH_WINDOW_MIN_MODULE
    _BATCH_RATE_LOW_HZ: float = 50.0
    _BATCH_RATE_HIGH_HZ: float = 2000.0
    _adaptive_batch_enabled: bool = True
    # 类级默认三态 (spec 替身读出 Mock 子对象 → isinstance 数值守卫回最小窗)
    _batch_rate_ema: float = 0.0
    _batch_deadline_mono: float = 0.0
    _CONNECT_ERROR_THRESHOLD: int = _CONNECT_ERROR_THRESHOLD
    _VALID_SUBSCRIBE_MODES: frozenset[str] = _VALID_SUBSCRIBE_MODES
    # P-20260827-04: 全推供数判定三态的类级默认 —— __init__ 显式覆盖, 真实对象
    # 语义不变。类级存在使 MagicMock(spec=...) 替身上可读: 替身属性恒 truthy,
    # 模块级 ``_whole_quote_active`` 的严格身份比较判 False → 自动走逐标的
    # 原路径, 存量 killers 测试零波及 (且不新增 getattr 私有访问债务)。
    _whole_market_enabled: bool = False
    _whole_market_seq: int | None = None
    _whole_market_failed: bool = False
    # 2026-08-31 全推超载治理: 白名单过滤三态类级默认 (同 _whole_market_*
    # 模式) —— spec'd mock 替身可读, 严格身份/None 比较下默认不激活过滤,
    # 存量 killers 零波及; __init__ 显式覆盖, 真实对象语义不变.
    _whole_filter_enabled: bool = True
    _whole_filter_set: set[str] | None = None
    _whole_filtered_count: int = 0
    # 2026-09-09 回放过滤三态类级默认 (同 _whole_filter_* 模式) —— spec'd mock
    # 替身可读 (Mock 子对象过 isinstance 守卫 → 过滤惰性化不丢帧, 存量测试
    # 零波及); __init__ 显式覆盖, 真实对象语义不变。
    _whole_replay_filter: bool = True
    _session_time_floor_ms: int | None = None
    _whole_replay_dropped_batches: int = 0
    _whole_replay_dropped_ticks: int = 0
    # D-12c 子集全推池码表状态 (None = 未启用/全市场回退; set = 订阅回落判定
    # 权威源, 连接时刻快照 —— 与 _whole_filter_set 白名单语义分离: 白名单随
    # 订阅增量生长, 不可当「SDK 全推码表成员资格」判定用)
    _whole_pool_codes: set[str] | None = None
    # D-2′ 深度模式类级默认 (spec 替身可读; 运行时恒 "L1" — 见 _normalize_depth_mode)
    _depth_mode: str = "L1"
    # D-1 (2026-09-05): SDK→loop pending 合并缓冲三态类级默认 (None = 未构造,
    # spec'd mock 替身回落旧直派路径; __init__ 赋真实对象后走合并背压路径)
    _pending_whole: dict[str, Any] | None = None
    _pending_lock: threading.Lock | None = None
    _pending_scheduled: bool = False
    _pending_merged_count: int = 0
    _drain_cycle_count: int = 0
    # venue_router 通道 failover 迁移 bar 底层 tick 的能力声明:
    # - quote: L1 全推/单标订阅（``_subscribe_quotes``）
    # - trade: Level2 逐笔成交订阅（``_subscribe_trades`` → period='l2transaction'，
    #   PR 2026-08-10 移植）。不在集合内的 kind 会被 venue_router 如实报 warning。
    #   见 venue_router._subscribe_bar_underlying.
    VENUE_FAILOVER_SUPPORTED_KINDS: frozenset[str] = frozenset({"quote", "trade"})

    # R5-F1 (2026-08-28): 全推回调级活性 timetag（批首元素, 单键 "*"）——
    # _on_whole_market_tick 入口计活用, 与转换层 timetag 表分离. 类级默认
    # None（spec'd mock 替身可见）, 首次回调惰性建实例字典; 回调线程写,
    # 读侧仅判推进不依赖一致性.
    _whole_cb_timetag: dict[str, Any] | None = None

    def __init__(
        self,
        *,
        name: str | None = None,
        config: Any | None = None,
        cache: Cache | None = None,
        clock: Clock | None = None,
        venue: Venue | None = None,
        instrument_provider: InstrumentProvider | None = None,
        loop: Any | None = None,
        client_id: Any | None = None,
        msgbus: Any | None = None,
        conn_mode: str = "local",
        token: str = "",
        port: int = 0,
        subscribe_mode: str = "callback",
        snapshot_interval_s: float = 3.0,
        connect_timeout_sec: float = 30.0,
        whole_market_enabled: bool = False,
        whole_markets: tuple[str, ...] = ("SH", "SZ", "BJ"),
        whole_filter_enabled: bool = True,
        whole_replay_filter: bool = True,
        depth_mode: str = "L1",
        data_port: Any | None = None,
    ) -> None:
        """Construct an rc7 :class:`MarketDataClient`.

        rc7 binds ``loop`` only when the node starts the client. Adapter settings
        are read from the v2 config object so construction remains side-effect free.
        """
        global _XTDATA_AVAILABLE, xtdata
        if not _NAUTILUS_AVAILABLE:
            raise ImportError("NautilusTrader 未安装，无法实例化 XtQuantLiveDataClient")
        if not _XTDATA_AVAILABLE and data_port is None:
            from . import _check_xtquant, bigqmt_backend_selected, xtdata_available

            if bigqmt_backend_selected():
                # 包的纯 RPC 导入不探测 SDK；现在由显式 direct 行情构造触发，
                # 仅加载 xtdata，绝不因数据装配导入/构造 XtQuantTrader。
                _check_xtquant(data_only=True)
                if xtdata_available():
                    from xtquant import xtdata as sdk_xtdata

                    xtdata = sdk_xtdata
                    _XTDATA_AVAILABLE = True
        if not _XTDATA_AVAILABLE and data_port is None:
            raise ImportError("xtquant 未安装，无法实例化 XtQuantLiveDataClient")

        # BigQMT profile 通过 DataPort 进入现有行情 client；保留该接缝后，
        # direct profile 仍按原 xtdata SDK 路径运行。DataPort 只在工厂装配，
        # 不在行情 client 内创建 Redis 或读取 backend 配置。
        self._data_port = data_port
        self._bigqmt_subscriptions: dict[str, str] = {}

        if not _V2_API_AVAILABLE:
            if (
                loop is None
                or client_id is None
                or msgbus is None
                or cache is None
                or clock is None
            ):
                raise TypeError(
                    "v1 XtQuantLiveDataClient requires loop/client_id/msgbus/cache/clock"
                )
            if subscribe_mode not in _VALID_SUBSCRIBE_MODES:
                raise ValueError(
                    f"subscribe_mode={subscribe_mode!r} 非法, 合法值: {sorted(_VALID_SUBSCRIBE_MODES)}"
                )
            # rc7 基类 __init__ 已删除 v1 的 loop/client_id/msgbus 形参；本分支
            # 只在 _V2_API_AVAILABLE 被测试替身显式置 False 时可达（模块常量恒
            # True），rc7 不存在可对齐的签名，故类型层经 Any 保持历史 v1 调用
            # 形状，运行期仍是原始 super().__init__ 委派，语义不变。
            cast(Any, super()).__init__(
                loop=loop,
                client_id=client_id,
                venue=venue,
                msgbus=msgbus,
                cache=cache,
                clock=clock,
                instrument_provider=instrument_provider,
            )
            # rc7 迁移回归修复 (2026-10-25): v1 基类(Cython)初始化不落 Python
            # 属性 ``client_id``, 迁移把 ``_CLIENTS`` 登记键改成
            # ``self._client_id`` 后, v1 形态构造即 AttributeError (s25 killer
            # 实证)。经 property setter 显式落 ``_client_id``, 恢复迁移前
            # 「构造参数登记」语义。
            self.client_id = client_id
        else:
            if name is None or config is None or cache is None or clock is None:
                raise TypeError("v2 XtQuantLiveDataClient requires name/config/cache/clock")

        def cfg(name_: str, default: Any, *aliases: str) -> Any:
            for key in (name_, *aliases):
                if hasattr(config, key):
                    value = getattr(config, key)
                    if value is not None:
                        return value
            return default

        if _V2_API_AVAILABLE:
            conn_mode = cfg("conn_mode", "local", "connection_mode")
            token = cfg("token", "")
            port = cfg("port", 0)
            subscribe_mode = cfg("subscribe_mode", "callback", "mode")
            snapshot_interval_s = cfg("snapshot_interval_s", 3.0, "snapshot_interval")
            connect_timeout_sec = cfg("connect_timeout_sec", 30.0, "connect_timeout")
            whole_market_enabled = cfg("whole_market_enabled", False, "whole_quote_enabled")
            whole_markets = cfg("whole_markets", ("SH", "SZ", "BJ"), "markets")
            whole_filter_enabled = cfg("whole_filter_enabled", True, "whole_quote_filter_enabled")
            whole_replay_filter = cfg("whole_replay_filter", True, "replay_filter_enabled")
            depth_mode = cfg("depth_mode", "L1")

        if subscribe_mode not in _VALID_SUBSCRIBE_MODES:
            raise ValueError(
                f"subscribe_mode={subscribe_mode!r} 非法, 合法值: {sorted(_VALID_SUBSCRIBE_MODES)}"
            )

        if _V2_API_AVAILABLE:
            # 上方 v2 守卫已排除 None；rc7 构造要求 name: str / config:
            # DataClientConfig / cache: ClientCache —— cache 入参注解仍是旧
            # Cache（节点实际传入 rc7 ClientCache），类型层就地收窄，运行值不变。
            super().__init__(
                name=cast(str, name),
                config=cast(Any, config),
                cache=cast("ClientCache", cache),
                clock=clock,
                venue=venue,
                instrument_provider=instrument_provider,
            )

        self._config = config

        self._conn_mode = conn_mode  # pragma: no mutate
        self._token = token  # pragma: no mutate
        self._port = port  # pragma: no mutate
        self._subscribe_mode = subscribe_mode  # pragma: no mutate
        self._snapshot_interval_s = snapshot_interval_s  # pragma: no mutate
        self._connect_timeout_sec = connect_timeout_sec  # pragma: no mutate
        self._whole_market_enabled = whole_market_enabled  # pragma: no mutate
        self._whole_markets = tuple(whole_markets) if whole_markets else ()
        # 全推白名单过滤: 仅在 _whole_quote_active 且开关开启时生效. 白名单 =
        # _xt_subscriptions ∪ 引擎注册标的 (venue 字符串形), None = 快照未就绪
        # (未过滤, 保旧行为 —— 启动首窗/注册表暂不可用时不丢数据).
        self._whole_filter_enabled = whole_filter_enabled  # pragma: no mutate
        self._whole_filter_set: set[str] | None = None  # pragma: no mutate
        self._whole_filtered_count: int = 0  # pragma: no mutate
        self._whole_pool_codes: set[str] | None = None  # pragma: no mutate
        # 回放过滤 (2026-09-09): 会话水位线 = 订阅成功时刻 - 60s 宽限; None =
        # 过滤关闭 (env/参数) 或尚未订阅。重连重订时重新钉线, 断开即清。
        self._whole_replay_filter = whole_replay_filter  # pragma: no mutate
        self._session_time_floor_ms: int | None = None  # pragma: no mutate
        self._whole_replay_dropped_batches: int = 0  # pragma: no mutate
        self._whole_replay_dropped_ticks: int = 0  # pragma: no mutate
        # R10-A-1 (2026-09-23 第十轮复核): 断流窗口留痕 —— 断开时记下时刻与最后
        # 交易所时间戳, 重连重订后算出窗口并留痕/告警。**只做可观测**: 不注入
        # 回补 bar、不改数据流、不改变策略行为(策略侧冻结/回补属独立裁决, 见
        # 第十轮复核_收口总账 §5)。
        self._last_disconnect_mono: float | None = None  # pragma: no mutate
        self._last_good_tick_ms: int | None = None  # pragma: no mutate
        self._recent_data_gaps: deque[dict[str, Any]] = deque(  # pragma: no mutate
            maxlen=_DATA_GAP_HISTORY_MAX
        )
        # D-2′: 深度模式归一 (非法值/L2/AUTO → 告警回落 L1; 恒返回 "L1")
        self._depth_mode = self._normalize_depth_mode(depth_mode)
        # 2026-08-08 性能专项: snapshot 模式叠加 whole_market 是危险组合 —— 全推
        # 回调在 snapshot 分支逐 tick 直发 _handle_data 且无批处理, 单回调可能
        # 同步处理数万 tick 独占 loop. 启动期告警 (不 fail-fast, 避免打翻存量配置).
        if subscribe_mode == "snapshot" and whole_market_enabled:
            self._log.warning(
                "subscribe_mode=snapshot 叠加 whole_market_enabled=True: 全推 tick 将"
                "逐条直发且无批处理, 大 burst 会长时间独占 event loop; 建议 callback 模式"
            )

        self._shutting_down: bool = False  # pragma: no mutate
        self._consecutive_handle_errors: int = 0  # pragma: no mutate

        self._filtered_tick_count: int = 0  # pragma: no mutate
        self._filtered_tick_log_interval: int = 100  # pragma: no mutate
        self._filtered_tick_log_min_interval_s: float = 30.0  # pragma: no mutate
        self._last_filtered_tick_log_time: float = 0.0  # pragma: no mutate

        # 启动诊断计数器: 显式在 __init__ 声明而非用 getattr 动态创建,
        # 让 mypy / IDE 能正确识别属性, 也避免运行时 AttributeError 边界
        self._handle_count: int = 0
        self._whole_callback_count: int = 0

        self._xt_subscriptions: set[str] = set()  # pragma: no mutate
        # 重连清表后尚未恢复的订阅计数（code → 订阅者数）：重连窗口内与重连失败后的
        # 退订先在此减计数，减到 0 才清 pending / 移出白名单；恢复循环按剩余计数恢复。
        # 见 _disconnect_and_reconnect / _unsubscribe_quote_code / _cache_whitelist_codes。
        self._lost_refcounts: dict[str, int] = {}  # pragma: no mutate

        # D-8 (行情热路径设计集 §8): 把订阅集共享视图注册给行情录制门控 ——
        # mutable view 零拷贝共享, 权威源唯一 (本集合); 录制集合 =
        # watch ∪ 本订阅集 ∪ MT_RECORD_INSTRUMENTS。失败不阻断适配器启动。
        try:
            from my_trader_pkg.market.tick_diff_suppressor import (
                set_record_subscription_view,
            )

            set_record_subscription_view(self._xt_subscriptions)
        except Exception as e:  # 注册失败仅损失录制超集, 不阻断适配器启动
            self._log.debug(f"D-8 录制订阅视图注册失败 (忽略): {e}")

        # D-12a (行情热路径设计集 §12): 订阅规模 gauge 生产者 —— 共享视图
        # (mutable view 零拷贝, 权威源唯一)。失败不阻断适配器启动。
        try:
            from my_trader_pkg.common.tick_rate_metrics import set_subscriptions_view

            set_subscriptions_view(self._xt_subscriptions)
        except Exception as e:
            self._log.debug(f"D-12a 订阅视图注册失败 (忽略): {e}")

        # L-04: disconnect 会清空 _xt_subscriptions, 但 D7=B 决策选了"靠
        # 上层 NT engine 重启走重订阅", 不在此实现自动重订阅. 这里保留断开
        # 前的订阅快照 + 状态位让 Web Monitor 能查到"订阅已丢失, 请用户重新
        # 订阅或重启 engine".
        self._pending_resubscribe: set[str] = set()
        self._subscriptions_lost: bool = False

        # Level2 逐笔订阅状态表（PR 2026-08-10 移植, period ∈ XTDATA_L2_PERIODS）:
        # 与 L1 quote tick 的 per-code 表（_xt_subscriptions/_sub_refcount/_sub_seqs）
        # 平行, 键为 (code, period) 二元组 —— xtdata 可对同一 code 分别订阅
        # l2transaction 与 l2order 两个周期, 返回独立 seq, per-code 键无法承载。
        # 同步复用 refcount / inflight 原子化语义（R3-D1）与断连恢复语义。
        self._l2_subscriptions: set[tuple[str, str]] = set()  # pragma: no mutate
        self._l2_sub_refcount: dict[tuple[str, str], int] = {}  # pragma: no mutate
        self._l2_sub_seqs: dict[tuple[str, str], int] = {}  # pragma: no mutate
        self._l2_sub_inflight: set[tuple[str, str]] = set()  # pragma: no mutate
        # ND-4 同根（L2）: 恢复循环 merge 并入的历史计数 —— 在途订阅 SDK 失败
        # 回滚时只撤投机增量, 历史计数保留并补登丢失上报（与 L1
        # ``_inflight_recovery_merged`` 语义对齐）。
        self._l2_inflight_recovery_merged: dict[tuple[str, str], int] = {}  # pragma: no mutate

        self._sub_refcount: dict[str, int] = {}  # pragma: no mutate
        self._sub_seqs: dict[str, int] = {}  # pragma: no mutate
        self._sub_lock = threading.Lock()  # pragma: no mutate
        # R3-D1: per-code 在途订阅占位（锁内「检查+占位」原子化）。用户订阅与
        # 重连恢复循环共用此视图，杜绝「refcount++ → 集合可见」窗口内的双 SDK
        # 订阅 / refcount 幻数（#2640 executor 化引入的并发窗口）。
        self._sub_inflight: set[str] = set()  # pragma: no mutate
        # ND-4 (audit round4): 恢复循环 merge 分支并入在途用户订阅的历史 refcount
        # 记录 —— 在途订阅 SDK 失败回滚时只撤投机增量, 历史计数保留并补登丢失
        # 上报; 成功/新重连清表时消费。code → 并入的历史计数。
        self._inflight_recovery_merged: dict[str, int] = {}  # pragma: no mutate

        self._batch_buffer: list[Any] = []  # pragma: no mutate
        self._batch_task: asyncio.Task | None = None  # pragma: no mutate
        self._batch_scheduled = False  # pragma: no mutate
        # D-6: 批窗自适应状态 (速率 EMA + 批窗首条时刻; 详见 _batch_window_sec)
        from my_trader_pkg.env_utils import env_bool

        self._adaptive_batch_enabled = env_bool("XTQUANT_ADAPTIVE_BATCH", True)
        self._batch_rate_ema = 0.0
        self._batch_deadline_mono = 0.0
        # 终审修复 (2026-08-08): F2 会话代次 (_convert_batch 切片续跑防陈旧混入)
        # 与 F4 跨线程派发丢弃计数 (loop 关闭时整批丢弃可观测).
        self._session_gen = 0  # pragma: no mutate
        self._dispatch_drop_count = 0  # pragma: no mutate
        # D-1 (2026-09-05): SDK→loop 合并背压 —— SDK 线程把 {code: payload}
        # latest-wins 覆盖进 pending, 跨线程 ready queue 至多 1 个 drain 闭包;
        # loop 落后时内存有界 (≤ 全推标的数), 过载丢中间帧可观测 (08-31 活锁
        # = 旧「每批一个闭包各持整批 dict」无界形态 + loop 慢的滞后螺旋实证)。
        self._pending_whole: dict[str, Any] = {}  # pragma: no mutate
        self._pending_lock = threading.Lock()  # pragma: no mutate
        self._pending_scheduled = False  # pragma: no mutate
        self._pending_merged_count = 0  # pragma: no mutate
        self._drain_cycle_count = 0  # pragma: no mutate

        self._snapshot_task: asyncio.Task | None = None  # pragma: no mutate
        # BigQMT RPC 事件泵。DataPort 的 Redis 读取是同步阻塞调用，必须在
        # executor 中有界轮询；任务随 client 生命周期创建/取消，不能依赖
        # RPC 端口自身的后台线程（端口只提供 poll/drain 原语）。
        self._bigqmt_poll_task: asyncio.Task | None = None  # pragma: no mutate
        self._whole_market_seq: int | None = None  # pragma: no mutate
        self._whole_subscribe_orphan_seq: int | None = None
        # B-28 修复 (xtquant 通道审计 2026-06-18): 全推订阅失败标志位,
        # 供 get_subscription_status() 暴露给用户/上层. 旧实现全推失败只 log error
        # 不设标志位 → 静默断流, 用户以为已连接但前端任何标的都拿不到行情.
        self._whole_market_failed: bool = False

        # B-06 修复 (2026-06-10): ensure_future 引用保护, 防止 GC 取消重连 Task.
        self._reconnect_task: asyncio.Task | None = None

        # M-05: _on_whole_market_tick / _convert_and_handle 同线程异常兜底计数器.
        self._unexpected_error_count: int = 0
        # M-09 (xtdata 侧): _convert_and_handle InstrumentId 解析失败计数 (节流诊断).
        self._invalid_code_count: int = 0

        # D-3: per-client last_tick 单调时钟 + 弱引用登记
        self._last_tick_mono: float = 0.0
        self._last_tick_lock = threading.Lock()

        # 2026-09-23/25 阶段 1 (P0-A/P0-B): **全推供数独立活性时钟**（连接活性语义）。
        # 只由 `_on_whole_market_tick` 刷新; 逐标的 `_on_quote_tick` / L2 路径
        # **禁止**触碰 —— 否则全推整条通道静默断供时, 会被 33 只逐标的订阅
        # 喂活实例时钟, 对上层完全不可见 (2026-09-23 实证: 盘中最长 45 min
        # 全推 0.02 次/秒 而零告警)。
        # 注意与 `_last_tick_mono` 的**语义分工**: 后者是「数据新鲜度」(回放批不
        # 计活, 由 09-08/08-28 两支钉子钉住), 本时钟只承担「供给还在推」。
        self._whole_cb_mono: float = 0.0
        self._whole_cb_lock = threading.Lock()
        # 批内 max 未推进的批数 (回放/快照重推形态) —— 只记账, 不参与判死。
        self._whole_frozen_batch_count: int = 0
        # 全推干旱监控 task / 告警冷却时间戳。
        self._whole_dry_task: asyncio.Task | None = None
        self._whole_dry_alerted_at_mono: float = 0.0
        # LIVE-D10: 按 code 记录最近计活 tick 的交易所 timetag —— snapshot 模式
        # 断连后 SDK 静默重放旧缓存（timetag 定格），仅 timetag 推进才计活，
        # 否则重放帧刷新活性时钟会让 _stale_monitor_loop 永远发现不了断流。
        # 表项数 ≤ 订阅 code 数（有界）；连接会话重置时随 _last_tick_mono 一并清空。
        self._last_tick_timetag: dict[str, Any] = {}
        # 时序审计修复 (2026-08-08, P1): per-instrument 已发 ts_event 最大值表 ——        # 非递减钳位用, 见 _convert_and_handle_inner。有界 (≤已见标的数)。
        # 刻意**不**随重连/断连清表: 清表会让新 session 首批 SDK 重放旧帧
        # (LIVE-D10 坐实, 携带旧 exchange time) 直接回绕时间轴。
        self._ts_event_last: dict[str, int] = {}
        self._ts_event_clamped_count: int = 0
        with _CLIENTS_LOCK:
            # property 读侧: v1 由上方显式赋值落键; v2 形态无值时读出 None,
            # 与迁移前 ``str(client_id)``(None→"None") 行为一致, 不在构造期崩。
            _CLIENTS[str(self.client_id)] = self

        # D-4: stale 监控 task（_connect 成功后启动）
        self._stale_task: asyncio.Task | None = None
        # R3-D4: _connect 完成时刻（单调时钟）——「已连接但零到达」断流判据
        self._connected_at_mono: float = 0.0
        # R3-D3: stale 重连退避状态（tick 恢复时复位 strikes）
        self._stale_reconnect_strikes: int = 0
        self._stale_backoff_until_mono: float = 0.0

        # 行情活跃窗口（2026-09-29 用户裁决）：窗口外退订全推做降载休眠，进程
        # 常驻以保 T+1 次日 09:35 的 Sandbox 真实撮合卖出。env 未设 = 恒活跃，
        # 非 MC 五户的消费者（主引擎 / ebb / 研究脚本）行为零变化。
        from my_trader_pkg.env_utils import env_str as _env_str

        self._quote_active_spec: str = _env_str(QUOTE_ACTIVE_WINDOW_ENV, "")
        self._quote_idle: bool = False
        self._quote_window_task: asyncio.Task | None = None
        #: 窗口内重订失败累计（P2-3：此前只有 log.error，seq=None 时健康度落
        #: DISABLED 而告警只对 DRY 生效 ⇒ 窗口内完全无行情曾是静默的）
        self._quote_resub_fail_count: int = 0
        #: 窗口外退订失败累计（2026-09-30 24h 审计：全推是会话级订阅，退订有效性
        #: 依赖 SDK 且未真连验证 —— 失败静默会让 idle=True 谎报降载且无人知晓）
        self._idle_unsub_fail_count: int = 0

    def _instance_last_tick_age(self) -> float:
        """D-3: 本实例距上次成功 tick 的秒数；从未收 tick 返回 0.0。"""
        with self._last_tick_lock:
            ts = self._last_tick_mono
        if ts <= 0.0:
            return 0.0
        return max(0.0, time.monotonic() - ts)

    def _touch_instance_last_tick(self) -> None:
        """热路径：刷新本实例 last_tick 单调时钟。"""
        with self._last_tick_lock:
            self._last_tick_mono = time.monotonic()
        # R3-D3: tick 到达 = 断流已愈，复位 stale 重连退避计数
        self._stale_reconnect_strikes = 0
        # ND-6 (audit round4): 退避窗一并复位 —— 旧窗残留会把新一轮独立断流的
        # 首次重连无端推迟（有界 ≤600s，但属无谓延迟；痊愈即清零语义自洽）。
        self._stale_backoff_until_mono = 0.0

    def _instance_never_ticked(self) -> bool:
        """哨兵：本实例是否**从未**收到过 tick（唯一权威二值判据）。

        2026-09-23 阶段 1 (P0-D)：**禁止**用 `age <= 0` 代替本判据。本平台
        ``time.monotonic()`` 实现为 ``GetTickCount64()``、粒度 **15.625 ms**
        （实测 `get_clock_info('monotonic').resolution == 0.015625`），
        「刚 touch 完立即读 age」同样得 **0.0**，与「从未收 tick」同值
        —— 用 age 判零到达会把「刚收到 tick」误报为「从未收到」。
        """
        with self._last_tick_lock:
            return self._last_tick_mono <= 0.0

    def _touch_whole_cb(self) -> None:
        """全推回调到达即刷新**连接活性**时钟（热路径：仅锁内一次赋值）。

        `hasattr` 三元直读取锁以兼容既有最小替身（`MagicMock(spec=...)` 读未列入
        spec 的实例属性会抛 AttributeError —— 09-08 / 08-28 两支钉子即用该姿势）。
        """
        _lock = self._whole_cb_lock if hasattr(self, "_whole_cb_lock") else None
        _now = time.monotonic()
        if _lock is None:
            self._whole_cb_mono = _now
            return
        with _lock:
            self._whole_cb_mono = _now

    def _read_whole_mono(self) -> float:
        """锁内读全推活性时钟（`hasattr` 三元直读兼容无锁替身）。"""
        _lock = self._whole_cb_lock if hasattr(self, "_whole_cb_lock") else None
        if _lock is None:
            return self._whole_cb_mono
        with _lock:
            return self._whole_cb_mono

    def _whole_cb_age_s(self, *, now_mono: float | None = None) -> float:
        """距上次全推回调的秒数；从未收到返回 ``inf``（与哨兵语义一致）。"""
        ts = self._read_whole_mono()
        if ts <= 0.0:
            return float("inf")
        now = time.monotonic() if now_mono is None else now_mono
        return max(0.0, now - ts)

    def _whole_cb_never_fired(self) -> bool:
        """哨兵：全推回调**一次都没到过**（连接活性二值判据）。

        与 `_whole_cb_age_s() == inf` 同义；单独成方法是为了让「零到达」判据
        读起来是二值语义（P0-D 同款约束：禁以 `age <= 0` 代替哨兵）。
        """
        return self._read_whole_mono() <= 0.0

    def _whole_supply_dead(self) -> bool:
        """全推供给**当前**是否已死：从未触发，或停摆超干旱阈（G3 审计 P1-1）。

        ``_whole_cb_never_fired()`` 只覆盖「从未到过」；「到过（哪怕只有回放批）
        → 之后彻底停摆」的真断流形态下它恒 False，若零到达判据只依赖它，
        该形态将永不重连（无自愈路径）。本判据补上「停摆超
        ``_WHOLE_DRY_TIMEOUT_SEC``」这一支 —— 回放噪声环形态下回调持续到达、
        年龄极小，不会被误判（P0-B 修复保持）。
        """
        return self._whole_cb_never_fired() or (self._whole_cb_age_s() > _WHOLE_DRY_TIMEOUT_SEC)

    def _get_sub_inflight(self) -> set[str]:
        """R3-D1: per-code 在途订阅占位集合（__init__ 初始化；hasattr 三元直读兼容最小替身，见 .trae/rules/l3_duty_pitfalls.md P36）。"""
        inflight = self._sub_inflight if hasattr(self, "_sub_inflight") else None
        if inflight is None:
            inflight = set()
            self._sub_inflight = inflight
        return inflight

    def _get_inflight_recovery_merged(self) -> dict[str, int]:
        """ND-4: 恢复 merge 并入的历史计数表（__init__ 初始化；hasattr 三元直读兼容最小替身，见 .trae/rules/l3_duty_pitfalls.md P36）。"""
        merged = (
            self._inflight_recovery_merged if hasattr(self, "_inflight_recovery_merged") else None
        )
        if merged is None:
            merged = {}
            self._inflight_recovery_merged = merged
        return merged

    def _get_lost_refcounts(self) -> dict[str, int]:
        """重连清表后尚未恢复的订阅计数（__init__ 初始化；最小替身缺表时惰性补建）。"""
        lost = self._lost_refcounts if hasattr(self, "_lost_refcounts") else None
        if not isinstance(lost, dict):
            lost = {}
            self._lost_refcounts = lost
        return lost

    def _ensure_l2_tables(self) -> None:
        """惰性初始化 Level2 逐笔订阅状态表（__init__ 初始化；测试替身兼容）。

        与 ``_get_sub_inflight`` 同款最小替身兼容模式：测试用
        ``MagicMock(spec=XtQuantLiveDataClient)`` 不携带实例属性，而
        ``_disconnect`` / ``_disconnect_and_reconnect`` 需要读写 L2 表，
        缺表即 AttributeError。生产路径 ``__init__`` 已真实初始化，本方法
        幂等无害。
        """
        if not hasattr(self, "_l2_subscriptions"):
            self._l2_subscriptions = set()  # pragma: no mutate
            self._l2_sub_refcount = {}  # pragma: no mutate
            self._l2_sub_seqs = {}  # pragma: no mutate
            self._l2_sub_inflight = set()  # pragma: no mutate
            self._l2_inflight_recovery_merged = {}  # pragma: no mutate

    def _get_l2_inflight_recovery_merged(self) -> dict[tuple[str, str], int]:
        """ND-4 同根（L2）: 恢复 merge 并入的历史计数表（hasattr 三元直读兼容最小替身）。"""
        merged = (
            self._l2_inflight_recovery_merged
            if hasattr(self, "_l2_inflight_recovery_merged")
            else None
        )
        if merged is None:
            merged = {}
            self._l2_inflight_recovery_merged = merged
        return merged

    def _rollback_failed_l2_subscribe_locked(self, key: tuple[str, str]) -> None:
        """ND-4/ND-5 同根（L2）: 在途 L2 订阅 SDK 失败的统一回滚（须已持锁）。

        与 L1 ``_rollback_failed_subscribe_locked`` 语义对齐:
        - 恢复循环 merge 并入的历史计数 → 保留并补登 pending 丢失上报;
        - 无 merge 记录 → 投机计数整体作废, 不残留幻数。
        """
        self._l2_sub_inflight.discard(key)
        merged = self._get_l2_inflight_recovery_merged()
        m = merged.pop(key, None)
        if m is not None:
            self._l2_sub_refcount[key] = m
            self._pending_resubscribe.add(key[0])
            self._subscriptions_lost = True
        elif key not in self._l2_subscriptions:
            self._l2_sub_refcount.pop(key, None)
            # BUG-XTD-102 同族（XTD 一轮）: L2 首次订阅失败同样并入 pending
            # （key[0]=标的 code），防「NT 侧误信订阅成功 + 断流永不自愈」。
            self._pending_resubscribe.add(key[0])
            self._subscriptions_lost = True

    def _rollback_failed_subscribe_locked(self, code: str) -> None:
        """ND-4/ND-5: 在途订阅 SDK 失败的统一回滚（调用方须已持 ``_sub_lock``）.

        三种形态:
        - 恢复循环 merge 分支已把历史 refcount 并入本次在途订阅 → 只撤投机
          增量, 历史计数保留并补登 ``_pending_resubscribe`` 丢失上报;
        - 在途占位已被重连清表段清除、恢复循环/并发重试已重建真实 SDK 订阅
          → 投机计数早已随清表作废, 不得再 pop 历史计数;
        - 其余（R3-D1 语义）→ 投机计数整体作废, 不得残留幻数。
        """
        self._get_sub_inflight().discard(code)
        merged = self._get_inflight_recovery_merged().pop(code, None)
        if merged is not None:
            self._sub_refcount[code] = merged
            self._pending_resubscribe.add(code)
            self._subscriptions_lost = True
        elif code not in self._xt_subscriptions:
            self._sub_refcount.pop(code, None)
            # BUG-XTD-102（XTD 一轮）: 首次订阅（无历史 merge）SDK 失败此前不进
            # _pending_resubscribe —— F1 零到达闸门「无订阅无 pending」挡死，该
            # 标的永久静默断流且 NT 侧误信订阅成功。并入 pending = 用户仍期望
            # 该订阅在等恢复（与 E2-501 闸门语义同源），重连循环重试并留下可见
            # 失败日志；恒失败标的由重连指数退避限频兜底。
            self._pending_resubscribe.add(code)
            self._subscriptions_lost = True

    def _maybe_clear_pending_locked(self, code: str) -> None:
        """BUG-XTD-102R（24h 审计 F13）: 退订路径对 pending 的对称清理.

        回滚/断连路径把 code 级登记进 ``_pending_resubscribe``，但退订此前
        不清理 —— ① 首次订阅失败回滚登记的标的（refcount 已 pop 为 0）退订时
        走 ``current <= 0`` 早退，永久滞留 pending：F1 零到达闸门恒判"有订阅"，
        纯失败单标场景反复触发重连（退避限频兜底但空转）；② 断连窗口内退订的
        标的留在 pending，重连循环重订出无 refcount 属主的 SDK 泄漏订阅。
        pending 为 code 级共享登记（quote 与 L2 各周期共用），仅当两套
        refcount 均无剩余订阅者时才移除（调用方须已持 ``_sub_lock``）。
        """
        if self._sub_refcount.get(code, 0) > 0:
            return
        if XtQuantLiveDataClient._get_lost_refcounts(self).get(code, 0) > 0:
            return  # 断连丢失的订阅者仍在等恢复
        if any(c == code and v > 0 for (c, _p), v in self._l2_sub_refcount.items()):
            return
        if code in self._pending_resubscribe:
            self._pending_resubscribe.discard(code)
            if not self._pending_resubscribe:
                self._subscriptions_lost = False
                self._log.info("xtdata 退订清理后 pending 归零, subscriptions_lost 复位")

    async def _connect(self) -> None:
        self._shutting_down = False
        self._log.info(f"Connecting xtdata (mode={self._conn_mode})...")

        if self._data_port is not None:
            required = tuple(getattr(self._config, "required_capabilities", ()) or ())
            await asyncio.wait_for(
                self._loop.run_in_executor(
                    None,
                    lambda: self._data_port.connect(required_capabilities=required),
                ),
                timeout=self._connect_timeout_sec + 5.0,
            )
            register = getattr(self._data_port, "register_quote_callback", None)
            if callable(register):
                register(self._on_bigqmt_quote)
            self._start_bigqmt_polling()
            self._connected_at_mono = time.monotonic()
            # 与 direct profile 共用 stale/reconnect 监控；BigQMT 重连实现
            # 在 `_reconnect_bigqmt_data`，不会落入 xtdata/connection_hub 路径。
            stale = self._stale_task if hasattr(self, "_stale_task") else None
            if stale is not None and not stale.done():
                stale.cancel()
            if hasattr(self, "_stale_monitor_loop"):
                self._stale_task = asyncio.ensure_future(self._stale_monitor_loop())
            self._log.info("BigQMT DataPort connected")
            return

        if self._conn_mode == "local":
            await asyncio.wait_for(
                self._loop.run_in_executor(None, self._do_local_connect),
                timeout=self._connect_timeout_sec + 5.0,  # pragma: no mutate
            )
        elif self._conn_mode == "cloud":
            await self._do_cloud_connect()
        else:
            raise ValueError(f"未知的 conn_mode: {self._conn_mode}")

        if self._subscribe_mode == "snapshot":
            self._start_snapshot_loop()

        if self._whole_market_enabled and self._whole_markets:
            try:
                await _subscribe_whole_market_bounded(self)
                self._whole_market_failed = False
            except Exception as e:
                self._log.error(f"全推订阅启动失败 (markets={self._whole_markets}): {e}")
                self._whole_market_failed = True

        self._log.info("xtdata connected")
        self._notify_instrument_status_after_reconnect()
        # R3-D3/D-4: 新连接会话复位 tick 时钟并记录连接时刻 —— stale 判据按会话
        # 计龄（重连后 grace 自然成立）；「已连接但零到达」由 _stale_monitor_loop
        # 依据 _connected_at_mono 检测（R3-D4）。
        _tick_lock = self._last_tick_lock if hasattr(self, "_last_tick_lock") else None
        if _tick_lock is not None:
            with _tick_lock:
                self._last_tick_mono = 0.0
        # 2026-09-23 阶段 1: 全推独立时钟**同点**复位（与会话语义对齐）。
        # 与 _connected_at_mono 同点写入 —— 这点很关键: 二者分离会让
        # 「零到达」计时锚点漂移（阶段 0 §1.1 排除 C3 正是靠的同点性）。
        _whole_lock = self._whole_cb_lock if hasattr(self, "_whole_cb_lock") else None
        if _whole_lock is not None:
            with _whole_lock:
                self._whole_cb_mono = 0.0
        self._connected_at_mono = time.monotonic()
        # D-4: 连接成功后启动 per-client stale 监控（先取消旧 task 防叠加）
        if self._stale_task is not None and not self._stale_task.done():
            self._stale_task.cancel()
        self._stale_task = asyncio.ensure_future(self._stale_monitor_loop())
        # 2026-09-23 阶段 1 (P0-A): 全推供数**独立**监控（只告警，**不重连**）。
        # 不重连是刻意的: 重连仍由 _stale_monitor_loop 单点负责, 两个循环各自
        # 重连会造出第二次重连风暴 (SPEC §9 风险表)。
        _whole_dry_prev = self._whole_dry_task if hasattr(self, "_whole_dry_task") else None
        if _whole_dry_prev is not None and not _whole_dry_prev.done():
            _whole_dry_prev.cancel()
        self._whole_dry_task = asyncio.ensure_future(self._whole_quote_monitor_loop())
        # 2026-09-29 用户裁决: 行情活跃窗口状态机 —— **仅配置了窗口的实例**启动
        # （MC 五户注入 MT_QUOTE_ACTIVE_WINDOW），未配置者零新增开销、零行为变化。
        # 配置读取走模块级直读（_quote_window_spec_of），不调实例方法：本方法在
        # 既有 killer 用例里被绑到 spec'd 替身上，未绑定的新方法会读出 truthy Mock。
        if parse_quote_active_window(_quote_window_spec_of(self)) is not None:
            if not quote_window_sane(_quote_window_spec_of(self)):
                # P3-6: 语义错的窗口会让交易时段整天休眠 ⇒ 退回恒活跃并留痕
                self._log.warning(
                    f"行情活跃窗口语义不合理，退回恒活跃 (窗口={_quote_window_spec_of(self)})"
                )
                return
            _win_prev = self._quote_window_task if hasattr(self, "_quote_window_task") else None
            if _win_prev is not None and not _win_prev.done():
                _win_prev.cancel()
            self._quote_window_task = asyncio.ensure_future(self._quote_window_loop())
            # P1 修复（独立审计 2026-09-29）：本方法**无条件**重订全推，而退订只发生在
            # 窗口循环里 —— 窗口末尾在飞的 `_disconnect_and_reconnect`（stale 触发，唯一
            # 生产调用方）会经本方法把订阅又装回去，落在 `_enter_quote_idle` 之后即
            # 「窗口外整夜仍持全推订阅 + idle 谎报 + 闸门全关（真断流静默）」。
            # 故连接期就按**事实**对齐：不在窗口内立即退订（循环另有转场纠偏兜底）。
            if not quote_supply_actionable(_quote_window_spec_of(self)):
                with contextlib.suppress(Exception):
                    await self._enter_quote_idle()

    def _start_bigqmt_polling(self) -> None:
        """启动 BigQMT 行情事件泵（幂等）。"""
        task = self._bigqmt_poll_task if hasattr(self, "_bigqmt_poll_task") else None
        if task is not None and not task.done():
            return
        self._bigqmt_poll_task = asyncio.ensure_future(self._bigqmt_poll_loop())

    async def _stop_bigqmt_polling(self) -> None:
        task = self._bigqmt_poll_task if hasattr(self, "_bigqmt_poll_task") else None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        self._bigqmt_poll_task = None

    async def _bigqmt_poll_loop(self) -> None:
        """在 executor 中轮询并 drain BigQMT 行情事件。"""
        port = self._data_port
        while not self._shutting_down and port is not None:
            try:
                poll_and_drain = getattr(port, "poll_and_drain", None)
                if callable(poll_and_drain):
                    await self._loop.run_in_executor(
                        None,
                        lambda fn=poll_and_drain: fn(count=100, block_ms=0, claim=False),
                    )
                else:
                    poll = getattr(port, "poll", None)
                    drain = getattr(port, "drain", None)
                    if callable(poll):
                        await self._loop.run_in_executor(
                            None, lambda fn=poll: fn(count=100, block_ms=0, claim=False)
                        )
                    if callable(drain):
                        await self._loop.run_in_executor(None, lambda fn=drain: fn(limit=100))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                mark_error = getattr(getattr(port, "health", None), "mark_error", None)
                if callable(mark_error):
                    with contextlib.suppress(Exception):
                        mark_error(exc)
                with contextlib.suppress(Exception):
                    self._log.warning(f"BigQMT DataPort 事件泵异常：{exc}")
                await asyncio.sleep(0.1)
            else:
                # 让出 event loop，避免空 stream 时 busy-spin；Redis 读取仍在
                # executor 中执行，阻塞调用不会冻结主循环。
                await asyncio.sleep(0.05)

    def _do_subscribe_whole_market(self) -> None:
        """level1 全推订阅 (xtdata.subscribe_whole_quote).

        华东/深 两市一次订阅会拿到所有标的的 level1 tick. 单次调用即覆盖
        全市场，无需逐标的 ``subscribe_quote``. 适用于"miniqmt 默认通道"
        场景：用户不需要手动加自选，前端任何标的都能立即拿到行情.

        D-12c (行情热路径设计集 §12.3c): ``XTQUANT_WHOLE_POOL_ONLY=1`` 时改传
        **池码表** (官方支持合约代码列表, docs/xtdata.md:303-306) —— MC 五户
        引擎整机 tick/s 从 3 万+ 降到池内量级 (6-10k), 同一条已实证健康的
        全推路径只缩码表. 池码表 = 连接时刻的 订阅集 ∪ 引擎注册标的 (与
        全推白名单过滤同源); 盘中池变更**不**退订重订 (SDK 重订语义未真连
        验证, 设计遗留待拍板项取保守侧: 新标的延迟到次日生效). 码表为空
        回退全市场订阅 (fail-open 不静默断流). 回滚: 不设该 env 即全市场.
        """
        if self._whole_market_seq is not None:
            return
        markets = list(self._whole_markets)  # pragma: no mutate
        codes: list[str] = markets
        from my_trader_pkg.env_utils import env_bool

        # 池码表状态每次订阅重置 (None = 全市场/未启用): 订阅回落判定权威源,
        # 与 _whole_filter_set 白名单分离 (审计 20260908 P2).
        self._whole_pool_codes = None
        if env_bool("XTQUANT_WHOLE_POOL_ONLY", False):
            pool = self._pool_codes_for_whole_subscribe()
            if pool is None or is_unknown(pool):
                self._log.warning("D-12c 池码表快照失败 → 回退全市场订阅 (fail-open 不静默断流)")
            elif pool:
                self._whole_pool_codes = set(pool)
                codes = sorted(pool)
                self._log.info(
                    f"D-12c 子集全推: {len(codes)} 只池内标的 (market 回退码表={markets})"
                )
            else:
                self._log.warning(
                    "D-12c 子集全推启用但池码表为空 (注册/订阅均未就绪) → "
                    "回退全市场订阅 (fail-open)"
                )
        seq = xtdata.subscribe_whole_quote(
            codes, callback=self._on_whole_market_tick
        )  # pragma: no mutate
        # D-2 (audit 2026-07-24): seq=-1/None 为订阅失败 —— 置失败标志、不存非法
        # seq（否则 `is not None` 守卫永久阻断重试），并上抛供 `_connect` 捕获。
        if seq is None or int(seq) < 0:
            self._whole_market_failed = True
            self._whole_market_seq = None
            raise RuntimeError(
                f"xtdata.subscribe_whole_quote 失败 (codes={codes[:5]}..., seq={seq})"
            )
        self._whole_market_seq = seq  # pragma: no mutate
        # 回放过滤水位线 (2026-09-09): 订阅成功的此刻钉线 —— 早于 (此刻 - 60s
        # 宽限) 的交易所时间帧即 SDK 回放旧帧 (盘中订阅实证回放 8-9 分钟全市场
        # 逐笔)。宽限同时保住「订阅前 60s 内的最新快照帧」作初始状态 (如
        # 09:25 开盘竞价快照对 09:26 订阅者), 并吸收行情源 p99 延迟 (~9s) 与
        # 双钟偏差 (±200ms)。env 开关关=不钉线 (保旧行为, 回放照单全收)。
        if self._whole_replay_filter and env_bool("XTQUANT_WHOLE_REPLAY_FILTER", True):
            self._session_time_floor_ms = (
                int(time.time() * 1000) - _REPLAY_FILTER_GRACE_MS
            )  # pragma: no mutate
        else:
            self._session_time_floor_ms = None
        # R10-A-1 (2026-09-23): 钉线后即算断流窗口 —— 此处是「首次订阅」与
        # 「断线重连重订」的公共汇合点, 用 _last_disconnect_mono 区分两者。
        self._note_reconnect_data_gap(now_ms=int(time.time() * 1000))
        if codes is not markets:
            self._log.info(f"xtdata 子集全推订阅已启动 ({len(codes)} 标的, seq={seq})")
        else:
            self._log.info(f"xtdata 全推订阅已启动 (markets={markets}, seq={seq})")
        try:
            from my_trader_pkg.execution.trade_channel import get_manager

            get_manager().mark_level1_whole_subscribed(True)  # pragma: no mutate
        except Exception as e:
            self._log.debug(f"mark_level1_whole_subscribed(True) failed: {e}")
        self._refresh_whole_filter_set()

    def _pool_codes_for_whole_subscribe(self) -> set[str] | Unknown:
        """D-12c: 子集全推池码表 = 订阅集 ∪ 引擎注册标的 (venue 形).

        与全推白名单过滤 (_refresh_whole_filter_set) 同源同锁协议 —— 权威
        源唯一, 不建第三份集合. MC 引擎的注册标的来自 MT_UNIVERSE_FILE
        (初级池 ∪ 高级池), 即"池码表"的运行时形态.

        审计 20260908 P2 修复: ① 订阅集快照失败返回 ``Unknown``（调用方据此
        回退全市场订阅 = 数据完整方向, 旧实现吞掉后只余注册标的 → 静默子集
        断流; exec-20260926 三态收敛: 旧返回 ``None`` 与「未启用」同形）;
        ② 补白名单侧 2026-09-06 同款**尾部对账** —— cache 迭代期间并发订阅
        落地若不收编, 该标的子集全推永不供数直到重连/重启.
        """
        s: set[str] = set()
        try:
            with self._sub_lock:
                s.update(self._xt_subscriptions)
        except Exception as e:
            self._log.warning(f"D-12c 订阅集快照失败, 返回 Unknown 回退全市场 (fail-open): {e!r}")
            return Unknown("whole-subscribe pool snapshot failed")
        s.update(XtQuantLiveDataClient._cache_whitelist_codes(self))
        with self._sub_lock:
            s.update(self._xt_subscriptions)
        return s

    def _refresh_whole_filter_set(self) -> None:
        """全推白名单快照 = L1 订阅集合 ∪ 引擎注册标的 (venue 字符串形).

        2026-08-31 全推超载治理: 全市场 ~5400 tick/s 全量走转换链会把主循环
        拖成活锁 (四户引擎 10:29-10:38 起心跳/策略/stale 全饿死实证). 白名单外
        标的的 tick 在 ``_convert_batch`` 入口丢弃, 不再走转换/入 DataEngine.
        快照失败/未就绪保持 None = 不过滤 (保旧行为, 不丢数据).

        线程协议 (2026-09-06 24h 审计修复): 本方法跑在 executor 线程
        (``_do_subscribe_whole_market`` 尾部), 与 loop 线程的订阅登记
        (``_xt_subscriptions.add`` + ``_add_whole_filter_code``) 并发 ——
        ① 订阅集读取须持 ``_sub_lock``: 无锁 ``set.update`` 遇并发 add 抛
        "changed size during iteration", 原被 suppress 静默吞掉 → 快照缺已订阅
        code → 该标的 tick 被白名单永久过滤 (直到重连); 读取失败改为放弃本次
        整刷 (保持 None = 不过滤, fail-open 不丢数据) 并告警;
        ② cache.instruments() 全量迭代 (毫秒级窗口) 期间落地的并发订阅, 由
        赋值前锁内**尾部对账**再并一次 ``_xt_subscriptions`` 收编 —— 否则增量
        add 写进「即将被整体赋值覆盖的旧 set」而被丢, 同样静默断流。
        """
        s: set[str] = set()
        try:
            with self._sub_lock:
                s.update(self._xt_subscriptions)
        except Exception as e:
            self._log.warning(f"全推白名单订阅集快照失败, 本轮保持不过滤 (fail-open): {e!r}")
            return
        s.update(XtQuantLiveDataClient._cache_whitelist_codes(self))
        with self._sub_lock:
            s.update(self._xt_subscriptions)
            self._whole_filter_set = s
        self._log.info(f"全推白名单过滤已就绪: {len(s)} 个关注标的")

    def _add_whole_filter_code(self, code: str) -> None:
        """订阅登记时增量补白名单 (None = 快照未就绪, 等下次整刷).

        持 ``_sub_lock`` 与整刷的尾部对账互斥: 无锁 add 会写进「即将被整刷
        赋值覆盖的旧 set」→ 该订阅标的全推 tick 被静默过滤直到重连
        (2026-09-06 24h 审计). 调用点均在锁外 (勿在持锁路径调用, 防自锁)。
        """
        with self._sub_lock:
            _s = self._whole_filter_set
            if _s is not None:
                _s.add(code)

    def _drop_whole_filter_code_locked(self, code: str) -> None:
        """末位退订的只看行情标的移出白名单（调用方须已持 ``_sub_lock``）。

        只看行情 = 前端关注触发的运行期补注册（``market_only_instruments``）；启动 /
        真 provider 注册标的整刷时本就经 cache 入白名单，退订后保持原行为不移出。
        """
        if XtQuantLiveDataClient._get_lost_refcounts(self).get(code, 0) > 0:
            return  # 断连丢失的订阅者仍在等恢复：保留白名单，全推照常供数
        _s = self._whole_filter_set
        if _s is not None and code in _s and is_market_only(code):
            _s.discard(code)

    def _cache_whitelist_codes(self) -> set[str]:
        """白名单/池码表的「引擎注册标的」部分：跳过只看行情标的。

        只看行情标的一经补注册就常驻 NT cache（不可撤），若按 cache 入白名单，前端
        浏览过的标的会在每次整刷（连接/重连）时全部回流；它们仍被订阅时由
        ``_xt_subscriptions`` 收编，不靠 cache。读取失败只记 debug（与旧行为一致）。
        """
        codes: set[str] = set()
        cache = self._cache if hasattr(self, "_cache") else None
        if cache is None:
            return codes
        # 订阅表被断连/重连清空、尚待恢复的标的仍是「期望订阅」：只看行情标的照旧经
        # cache 入白名单，否则恢复失败或首轮重连失败后它们的全推 tick 被静默过滤，
        # 而桥接侧仍认为已订阅、不会重订（审计 P1-1）。set() 拷贝为 C 级原子迭代。
        expected: set[str] = set(XtQuantLiveDataClient._get_lost_refcounts(self))
        held = self._pending_resubscribe if hasattr(self, "_pending_resubscribe") else None
        if isinstance(held, set):
            expected.update(set(held))
        try:
            for inst in cache.instruments():
                code = str(inst.id)
                if code in expected or not is_market_only(code):
                    codes.add(code)
        except Exception as e:
            self._log.debug(f"全推白名单注册标的快照失败: {e!r}")
        return codes

    def _normalize_depth_mode(self, mode: Any) -> str:
        """D-2′ 深度模式归一: 非法值/L2/AUTO 一律告警回落 L1 (恒返回 "L1").

        接口预留 (2026-09-05 用户裁决): L2 权限需中金财富开户、当前未开 ——
        L2 十档原生路径 (l2quote 订阅 + OrderBookDepth10 无补位直构) 待权限
        开通后接入; 在此之前 L2/AUTO 与 L1 行为一致 (五档旁路缓存)。
        """
        m = str(mode).strip().upper()
        if m not in ("L1", "L2", "AUTO"):
            self._log.warning(f"XTQUANT_DEPTH_MODE 非法值 {mode!r}, 回落 L1")
            return "L1"
        if m != "L1":
            self._log.warning(
                f"depth_mode={m} 暂不可用 (L2 权限未开通, 中金财富开户后启用) —— 回落 L1"
            )
            return "L1"
        return "L1"

    def _on_whole_market_tick(self, datas: dict) -> None:
        """全推回调 —— ``datas`` 形如 ``{code: tick_dict}``.

        全推一次回调可包含数十~数百个标的.必须**整批一次性**跨线程派发
        到 asyncio loop, 不能逐 tick ``call_soon_threadsafe``: 后者会把每个
        tick 各自塞进 loop 的 ready queue, 全市场每秒数千 tick 时 ready queue
        持续膨胀, asyncio 的 ``_run_once`` 把全部 ready callback 跑完才检查
        timer (``asyncio.sleep`` 注册的 ``_heartbeat_broadcast``), 导致心跳
        广播被 ≥15s 饿死, Web 端 ``HEARTBEAT_TIMEOUT`` 触发误判式重连.
        本路径只下一次 ``call_soon_threadsafe``, asyncio loop 拿到调度后在
        ``_convert_batch`` 内同步循环消费整个 batch.
        """
        if self._shutting_down or not isinstance(datas, dict) or not datas:
            return
        # 启动诊断：前 5 次 + 此后每 50 次回调打 INFO. K 线丢实时定位用,
        # 生产稳定可摘.
        self._whole_callback_count += 1
        cnt = self._whole_callback_count
        # M-03: 全推回调入口指标 (hx_xtdata_whole_callback_total).
        _inc_metric_safe("xtdata_whole_callback_total")
        try:  # D-12a: 全推回调速率 gauge (热路径仅 int 自增)
            from my_trader_pkg.common.tick_rate_metrics import note_whole_callback

            note_whole_callback()
        except Exception:  # pragma: no cover - 指标面故障不碰行情(留痕不反噬)
            logger.debug("whole-callback 速率 gauge 记账失败(忽略)")
        # R5-F1 v2 (2026-09-08): 计活判据从「批首 timetag 推进」改为「批内
        # time 最大值推进」。09-08 实证: SDK 批内各 tick 的 time 各自推进,
        # 而批首 tick 的 time 会长时间定格 (快照重推 / 批首 code 成交稀疏),
        # 批首判等恒 False → _last_tick_mono 恒 0 → stale 监控「从未收 tick」
        # 误报重连风暴 (全天 140 次/引擎, 重连本身无效, 每次丢 1-2s 数据 +
        # 1084 标的全推反复退订/重订)。批内 max 推进判据保留 R5-F1 防重放
        # 语义 (真断流时 SDK 重放整批旧数据, max 同样定格不刷新回调时钟),
        # 且不受批首定格影响。
        _batch_time = _batch_max_time(datas)
        if _batch_time is not None:
            _ttm = self._whole_cb_timetag
            if _ttm is None:
                _ttm = self._whole_cb_timetag = {}
            if _ttm.get("*") is None or _batch_time > _ttm["*"]:
                _ttm["*"] = _batch_time
                touch_last_tick()
                self._touch_instance_last_tick()
            else:
                # 批内 max 未推进 = SDK 快照重推/回放形态: **不计数据新鲜度**
                # (承接 09-08 / 08-28 既有钉子 `test_replay_*_no_touch` 的刻意
                #  语义, 不得改动), 但计入下方「连接活性」并计数供观测。
                # hasattr 三元直读兼容最小替身（既有钉子用 MagicMock(spec=...)）。
                self._whole_frozen_batch_count = (
                    self._whole_frozen_batch_count
                    if hasattr(self, "_whole_frozen_batch_count")
                    else 0
                ) + 1
        else:
            # 批内 time 全缺失: 无法判断新鲜度, 回调到达即计活 (连接活性
            # 兜底, 与 R5-F1 原「time 缺失 → touch」语义一致)。
            touch_last_tick()
            self._touch_instance_last_tick()
        # 2026-09-23 阶段 1 (P0-B): **连接活性**时钟 —— 与「数据新鲜度」彻底解耦。
        # 任何回调到达都证明「供给还在推」(即使内容是重放的旧批)。缺了这一步,
        # 回放/快照重推期 `_last_tick_mono` 恒 0 ⇒ 配合 `_connect` 的时钟复位 ⇒
        # stale 监控判「从未收 tick」⇒ 强制重连 ⇒ 重连再复位 ⇒ **~65s 周期重连环**
        # (2026-09-23 五引擎 31 次 + paper 节点 1 次实证; 定因见
        #  docs/audit-archive/batch-20260930/全推供数链阶段0定因报告_20260923.md §1)。
        self._touch_whole_cb()
        # 回放过滤批级快丢 (2026-09-09): 批内 time 最大值定格在会话水位线
        # 之前 = SDK 回放旧批 (与上方 R5-F1 v2 计活同源判据), 整批丢弃 ——
        # 盘中介入实测回放 ~150k 帧/分钟持续 8-9 分钟
        # (docs/audit-archive/batch-20260930/全推行情延迟盘中复测_20260909.md §3.1), 丢批省去整链转换
        # 与队列排队。上方活性计活已执行 (回调到达即连接活性, 不受过滤影响),
        # 后续派发/白名单过滤/合并 pending 均不再见旧帧。
        _floor_ms = self._session_time_floor_ms
        if (
            isinstance(_floor_ms, int)
            and isinstance(_batch_time, (int, float))
            and _batch_time < _floor_ms
        ):
            self._whole_replay_dropped_batches += 1
            _inc_metric_safe("xtdata_whole_replay_dropped_total", by=len(datas))
            if self._whole_replay_dropped_batches % 50 == 1:
                self._log.info(
                    f"全推回放旧批丢弃 #{self._whole_replay_dropped_batches} "
                    f"(codes={len(datas)}, batch_time={_batch_time}, floor={_floor_ms})"
                )
            return
        if cnt <= 5 or cnt % 50 == 0:
            with contextlib.suppress(Exception):
                self._log.info(
                    f"[xtdata 全推回调#{cnt}] codes={len(datas)} sample={list(datas.keys())[:3]}"  # pragma: no mutate
                )
        loop = self._loop
        if loop is None:
            return
        # 回调有可能从 loop 线程本身被打回(单元测试 / SDK 异步实现差异),
        # 走直通避免重复 schedule.
        if (
            hasattr(loop, "_thread_id") and threading.get_ident() == loop._thread_id
        ):  # pragma: no mutate
            # M-05: 同线程直通路径修前无 try/except, _convert_batch 抛会传
            # 播到 SDK 回调线程并撕掉后续回调. 加兜底吞 + 计数器 + 节流日志,
            # 与 _safe_handle_data 异常路径同形, 不阻 SDK.
            try:
                self._convert_batch(datas)
            except Exception as e:
                self._unexpected_error_count += 1
                _inc_metric_safe("xtdata_unexpected_error_total")
                if self._unexpected_error_count % 100 == 1:
                    self._log.warning(
                        "_on_whole_market_tick 同线程 _convert_batch 异常 "
                        f"#{self._unexpected_error_count} (已吞, 不阻 SDK 回调链): {e}"
                    )
            return
        try:
            # D-1 (2026-09-05) 合并背压: SDK 线程持锁把本批 latest-wins 覆盖进
            # pending dict (同 code 只留最新), drain 已排程则不再排程 —— 跨线程
            # ready queue 中本链路至多 1 个 drain 闭包。pending 未构造 (spec
            # 替身: 类级默认经 mock 读出为 Mock 子对象而非 None, 故以真 dict
            # 类型为三态判据) 回落旧「每批直派」路径保存量测试兼容。
            _pending_gate = self._pending_whole
            if not isinstance(_pending_gate, dict):
                loop.call_soon_threadsafe(self._convert_batch, datas)
                return
            _plock = self._pending_lock
            if _plock is None:  # pragma: no cover - pending 真 dict 时锁必已构造
                return
            with _plock:
                # 锁内重读: drain 在锁内置换 pending dict (swap 后写旧引用=静默丢数据)
                _pending = self._pending_whole
                if not isinstance(_pending, dict):  # pragma: no cover - 与 gate 间无置换路径
                    return
                merged = 0
                for code, payload in datas.items():
                    if code in _pending:
                        merged += 1  # 同 code 已有更新帧在 pending → 覆盖即丢中间帧
                    _pending[code] = payload
                if merged:
                    self._pending_merged_count += merged
                    # 2026-09-06 (24h 审计): 按被覆盖条数累加 —— 原每批 +1 把
                    # 真实丢帧数低估约一个数量级 (每批平均合并数), 「合并率>1%
                    # 告警」判据失真; /metrics 已接线 (#4727) 后口径必须真实。
                    _inc_metric_safe("xtdata_pending_merged_total", by=merged)
                if self._pending_scheduled:
                    return  # drain 已排队 → 不再排程 (核心: ≤1 闭包)
                self._pending_scheduled = True
            loop.call_soon_threadsafe(self._drain_pending_whole)
        except RuntimeError:
            # 终审修复 (2026-08-08 F4): loop 已关闭时整批(全推可达数千条)被丢 ——
            # 补计数器 + 节流 warning + metric, 不再静默消失 (正常 shutdown 前
            # 有 _shutting_down 守卫, 走到这里多为异常退出中, 需可观测).
            self._dispatch_drop_count += 1
            _inc_metric_safe("xtdata_dispatch_drop_total")
            self._clear_pending_whole()
            if self._dispatch_drop_count % 100 == 1:
                self._log.warning(
                    "xtdata 全推跨线程派发丢弃(loop 已关闭) "
                    f"#{self._dispatch_drop_count} 批大小={len(datas)}"
                )

    def _clear_pending_whole(self) -> None:
        """清空 pending 并复位排程标志 (断连/重连升代次与 loop 关闭路径)."""
        if not isinstance(self._pending_whole, dict):
            return
        _plock = self._pending_lock
        if _plock is None:  # pragma: no cover - pending 真 dict 时锁必已构造
            return
        with _plock:
            self._pending_whole.clear()
            self._pending_scheduled = False

    def _drain_pending_whole(self) -> None:
        """loop 线程排空 pending (D-1 合并背压消费侧).

        每轮: O(1) swap 出 pending → 复用 ``_convert_batch`` (白名单过滤 +
        时间片消费全语义不变); 消费完若 SDK 又灌入新数据则 ``call_soon``
        续排 (让出 loop 供 timer/心跳, 08-08 批切片同精神)。单写者 (SDK
        线程) + 单消费者 (loop) ⇒ 每 code 消费序 = 到达序, 结构性消除
        「时间片续跑与下一批无批次栅栏」的跨批交织面。
        """
        if self._shutting_down:
            self._clear_pending_whole()
            return
        while True:
            _plock = self._pending_lock
            if _plock is None:  # pragma: no cover - 替身未构造不会进 drain
                return
            _pending = self._pending_whole
            if not isinstance(_pending, dict):  # pragma: no cover - 替身未构造不会进 drain
                return
            with _plock:
                batch = _pending
                self._pending_whole = {}
                self._pending_scheduled = False
            if not batch:
                return
            self._drain_cycle_count += 1
            _inc_metric_safe("xtdata_pending_drain_cycle_total")
            try:
                self._convert_batch(batch)
            except Exception as e:
                # 与同线程直通路径 (M-05) 同形: 吞 + 计数 + 节流日志, 不阻派发链
                self._unexpected_error_count += 1
                _inc_metric_safe("xtdata_unexpected_error_total")
                if self._unexpected_error_count % 100 == 1:
                    self._log.warning(
                        f"_drain_pending_whole _convert_batch 异常 "
                        f"#{self._unexpected_error_count} (已吞): {e}"
                    )
            with _plock:
                more = bool(self._pending_whole)
                if more:
                    self._pending_scheduled = True
            if not more:
                return
            _loop = self._loop
            if isinstance(_loop, asyncio.AbstractEventLoop) and _loop.is_running():
                _loop.call_soon(self._drain_pending_whole)  # 让出 loop (timer 可调度)
                return
            # 无运行中 loop (测试替身/关闭中): 同步继续排空, 不丢已合并数据

    def _convert_batch(self, datas: dict) -> None:
        """在 loop 线程消费整批 tick.单次 callback 内部走循环, 不再逐
        tick 进 ready queue.复用 ``_convert_and_handle`` 路径, 保留批/单标
        逻辑一致.

        2026-08-08 性能专项: 消费按时间片进行 —— 单片 ≤``_BATCH_SLICE_MAX_ITEMS``
        条或 ≤``_BATCH_SLICE_MAX_SEC`` 秒, 余量经 ``loop.call_soon`` 续跑. 26k 全推
        单回调若整批同步消费, 按 ~37µs/tick 实测会独占 loop ~1s, 抖动心跳广播;
        切片后片间 loop 可调度心跳/timer, 片序由 call_soon FIFO 保证不乱序.
        切片循环内联在本方法内 (续跑用闭包, 模块级常量), 不新增实例成员依赖 ——
        单测常用 spec'd mock 只绑定 ``_convert_batch``.
        """
        if self._shutting_down:
            return
        # 终审修复 (2026-08-08 F2): 捕获本批所属会话代次; 续跑片发现升代
        # (重连/断开已清 _batch_buffer) 即停止, 防陈旧 tick 跨会话混入.
        _gen = self._session_gen if hasattr(self, "_session_gen") else None
        if not isinstance(_gen, int):
            _gen = None
        items: list[dict] = []
        # 全推白名单过滤 (2026-08-31 超载治理): 白名单 = 订阅 ∪ 注册标的,
        # 池外标的 tick 在入口丢弃, 不再走完整转换链 —— 全市场 ~5400 tick/s
        # 全量消费会把主循环拖成活锁 (10:29-10:38 四户引擎心跳/策略全饿死实证).
        # 快照未就绪 (None) 或开关关闭时不过滤, 保旧行为.
        _whole_active = self._whole_filter_enabled and _whole_quote_active(self)
        _filter_set = self._whole_filter_set
        for code, payload in datas.items():
            if _whole_active and _filter_set is not None and code not in _filter_set:
                self._whole_filtered_count += 1
                _inc_metric_safe("xtdata_whole_filtered_total")
                if self._whole_filtered_count % 1000 == 1:
                    self._log.info(f"全推池外标的过滤 # {self._whole_filtered_count} (code={code})")
                continue
            # 全推 subscribe_whole_quote 投递 {code: {tick}}; 单订阅 subscribe_quote
            # (count>=1) 可能投递 {code: [tick, ...]}. 两种格式统一成逐 tick dict 处理.
            rows = payload if isinstance(payload, list) else [payload]
            for data in rows:
                if not isinstance(data, dict):
                    continue  # pragma: no mutate
                if "code" not in data:
                    data = {**data, "code": code}  # pragma: no mutate
                items.append(data)

        end = len(items)

        def _consume(start: int) -> None:
            if self._shutting_down:
                return
            _gen_now = self._session_gen if hasattr(self, "_session_gen") else None
            if not isinstance(_gen_now, int):
                _gen_now = None
            if _gen is not None and _gen_now != _gen:
                # 会话已重置 (重连清 buffer): 余量属上一会话, 丢弃防陈旧 tick 混入.
                return
            i = start
            n = 0
            deadline = time.monotonic() + _BATCH_SLICE_MAX_SEC
            while i < end:
                self._convert_and_handle(items[i])
                i += 1
                n += 1
                if n >= _BATCH_SLICE_MAX_ITEMS:
                    break
                if n % 32 == 0 and time.monotonic() >= deadline:
                    break
            if i >= end:
                # D-6b (2026-09-06) 到达即冲刷: 本 SDK 回调批消费完 → 同步冲刷
                # 批缓冲, 零人为窗 (tick 只等同批其余标的的转换 ~0.7ms, 不等钟)。
                # D-6 的自适应延迟任务降级为看门狗: 正常路径到点时缓冲已空
                # (flush 无操作), 仅切片让步链异常拉长时兜底。
                self._flush_batch()
                self._cancel_batch_watchdog()
                return
            loop = self._loop
            if isinstance(loop, asyncio.AbstractEventLoop) and loop.is_running():
                loop.call_soon(_consume, i)
            else:
                # 无运行中 loop (测试替身/关闭中): 退化为同步消费完, 不丢 tick
                while i < end:
                    self._convert_and_handle(items[i])
                    i += 1
                # 同步收尾同样批尾冲刷 (无 loop 让步场景)
                self._flush_batch()
                self._cancel_batch_watchdog()

        _consume(0)

    def _do_local_connect(self) -> None:
        # A-2 / D-8: 经 connection_hub 唯一入口连接（端口权威源在 hub 内 resolve）
        from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

        port = self._port or None
        self._log.info(f"xtdata local connect via hub → port={port or 'resolve'}")
        if not get_hub().ensure_connected("data_client", port=port):
            raise RuntimeError(
                "xtdata hub.ensure_connected(data_client) 失败 —— "
                "请确认 MiniQMT 的「行情服务」已在设置中开启并重启"
            )

    async def _do_cloud_connect(self) -> None:
        if not self._token:
            raise RuntimeError("cloud 模式需要 XTQUANT_TOKEN")
        try:
            from xtquant import xtdatacenter as xtdc
        except ImportError as e:
            raise RuntimeError("xtdatacenter 模块不可用") from e
        xtdc.set_token(self._token)
        self._log.info("xtdatacenter token set, initializing...")
        # XTAUD-D-01 追修 (24h 审计 2026-08-21): xtdc.init 是初始化 RPC 而非
        # 清理路径, 裸 run_in_executor 挂死可无限挂起事件循环; 与本地连接
        # 同款有界等待。
        await asyncio.wait_for(
            self._loop.run_in_executor(None, xtdc.init),
            timeout=self._connect_timeout_sec + 5.0,  # pragma: no mutate
        )
        await asyncio.sleep(0.5)

    async def _disconnect(self) -> None:
        self._log.info("Disconnecting xtdata...")
        self._shutting_down = True
        if self._data_port is not None:
            await self._stop_bigqmt_polling()
            unregister = getattr(self._data_port, "unregister_quote_callback", None)
            if callable(unregister):
                with contextlib.suppress(Exception):
                    unregister(self._on_bigqmt_quote)
            with contextlib.suppress(Exception):
                await self._loop.run_in_executor(None, self._data_port.disconnect)
            stale = self._stale_task if hasattr(self, "_stale_task") else None
            if stale is not None:
                stale.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stale
                self._stale_task = None
            self._bigqmt_subscriptions.clear()
            self._xt_subscriptions.clear()
            self._sub_refcount.clear()
            self._sub_seqs.clear()
            return
        # 终审修复 (2026-08-08 F2): 会话代次递增 —— _convert_batch 切片续跑
        # 闭包持旧代次, 发现升代即丢弃余量, 防断线前陈旧 tick 混入新会话.
        _gen_now = self._session_gen if hasattr(self, "_session_gen") else None
        if isinstance(_gen_now, int):
            self._session_gen = _gen_now + 1
        # D-1: 升代次即清 pending (旧会话合并帧不得混入新会话首 drain)
        self._clear_pending_whole()

        # 回放过滤水位线复位 (2026-09-09): 断开即摘线 —— 停用实例不携带旧
        # 水位线, 重连重订时由 _do_subscribe_whole_market 重新钉线。
        self._session_time_floor_ms = None  # pragma: no mutate

        # R10-A-1 (2026-09-23): 记录断流起点, 供重连钉线后算断流窗口。
        # 墙钟用 monotonic(不受系统改钟影响, 与 _last_disconnect_mono 同源);
        # 交易所时间戳取已存在的 _last_tick_timetag["*"](口径与 bar 一致),
        # 拿不到就留 None —— 不猜、不冒充。
        self._last_disconnect_mono = time.monotonic()  # pragma: no mutate
        _ttm_gap = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
        _last_ms = _ttm_gap.get("*") if isinstance(_ttm_gap, dict) else None
        self._last_good_tick_ms = int(_last_ms) if isinstance(_last_ms, (int, float)) else None

        # R3-D8: 断开即摘除 per-client 注册并复位实例时钟 —— 杜绝停用但未 GC 的
        # 实例让 get_last_tick_age_seconds 聚合（方案 B 告警）永久飙高。
        # hasattr 三元直读/suppress 兼容最小替身（生产路径 NT 基类必有 id / 实例必有锁）。
        with contextlib.suppress(Exception), _CLIENTS_LOCK:
            _CLIENTS.pop(str(getattr(self, "id", "")), None)
        _tick_lock = self._last_tick_lock if hasattr(self, "_last_tick_lock") else None
        if _tick_lock is not None:
            with _tick_lock:
                self._last_tick_mono = 0.0
        # LIVE-D10: 完全关闭同样清 timetag 活性表（会话重置语义与上表对齐）
        _ttm = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
        if _ttm is not None:
            _ttm.clear()

        # 2026-09-23 阶段 1: 全推独立时钟同点复位。
        _whole_lock = self._whole_cb_lock if hasattr(self, "_whole_cb_lock") else None
        if _whole_lock is not None:
            with _whole_lock:
                self._whole_cb_mono = 0.0

        # D-4: 取消 stale 监控（hasattr 三元直读：测试替身可能无该属性）
        _stale = self._stale_task if hasattr(self, "_stale_task") else None
        if _stale is not None:
            _stale.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _stale
            self._stale_task = None
        # 2026-09-23 阶段 1: 同款取消全推干旱监控（静默语义: 停用实例不告警）
        _whole_dry = self._whole_dry_task if hasattr(self, "_whole_dry_task") else None
        if _whole_dry is not None:
            _whole_dry.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _whole_dry
            self._whole_dry_task = None
        # 2026-09-29: 同款取消行情活跃窗口状态机（停用实例不再切订阅）
        _win = self._quote_window_task if hasattr(self, "_quote_window_task") else None
        if _win is not None:
            _win.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await _win
            self._quote_window_task = None

        if self._snapshot_task is not None:
            self._snapshot_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._snapshot_task
            self._snapshot_task = None

        if self._batch_task is not None:
            self._batch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._batch_task
            self._batch_task = None
        # xtq-通道审计修复 (2026-06-17, 候选 1 行情侧 P2): 复位 _batch_scheduled = False,
        # 否则重连后第一条 tick 因 `if not self._batch_scheduled` 为 False 跳过
        # _flush_batch_delayed 调度, batch 只能等满 _BATCH_MAX_SIZE=500 条才 flush → 行情延迟.
        self._batch_scheduled = False

        # B-06 修复 (2026-06-10): 断开时取消重连 Task, 防止 connect-after-disconnect.
        # 无论 Task 是否已完成都清理为 None, 避免指向已完成 Task 的悬空引用.
        if self._reconnect_task is not None:
            if not self._reconnect_task.done():
                self._reconnect_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self._reconnect_task
            self._reconnect_task = None

        # L-04: 保存断开时的订阅快照. reconnect 走上层 NT engine 重启路径
        # (D7=B), 这里仅记录 "曾经订阅过哪些 code", 让 Web Monitor 通过
        # subscriptions_lost / pending_resubscribe 查到 → 弹 UI 提示用户重订阅.
        # xtq-通道审计 R2 独立复审修复 (2026-06-17, P3): 加 _sub_lock 保护
        # _xt_subscriptions 读取 + _sub_seqs 快照, 与 _disconnect_and_reconnect
        # L706-713 及 _subscribe_quotes/_unsubscribe_quotes 的锁使用一致.
        with self._sub_lock:
            if self._xt_subscriptions:
                self._pending_resubscribe = set(self._xt_subscriptions)
                self._subscriptions_lost = True
                self._log.warning(
                    f"xtdata disconnect: {len(self._pending_resubscribe)} 个单标订阅已丢失 "
                    f"({sorted(self._pending_resubscribe)[:5]}{'…' if len(self._pending_resubscribe) > 5 else ''}), "
                    "重连不会自动恢复 (D7=B 决策), 请重启 engine 或在 UI 重新订阅"
                )

            lost_seqs = dict(self._sub_seqs)
            self._xt_subscriptions.clear()
            self._sub_seqs.clear()
            self._sub_refcount.clear()

            # Level2 逐笔（2026-08-10 移植）: 同语义 —— code 并入 pending 丢失上报。
            # hasattr 三元直读兼容测试替身（MagicMock(spec=...) 不携带实例属性）。
            l2_subs = self._l2_subscriptions if hasattr(self, "_l2_subscriptions") else None
            if l2_subs is not None:
                l2_codes = {k[0] for k in l2_subs}
                if l2_codes:
                    self._pending_resubscribe.update(l2_codes)
                    self._subscriptions_lost = True
            l2_seqs = self._l2_sub_seqs if hasattr(self, "_l2_sub_seqs") else None
            lost_l2_seqs = dict(l2_seqs) if l2_seqs is not None else {}
            # P3-1（独立审计 2026-08-10）: 与 L1 self._sub_seqs.clear() 对齐 ——
            # 残留孤儿 seq 会造成状态不一致（key 已不在 _l2_subscriptions）。
            if l2_seqs is not None:
                l2_seqs.clear()
            l2_ref = self._l2_sub_refcount if hasattr(self, "_l2_sub_refcount") else None
            if l2_ref is not None:
                l2_ref.clear()
            if l2_subs is not None:
                l2_subs.clear()
            l2_inf = self._l2_sub_inflight if hasattr(self, "_l2_sub_inflight") else None
            if l2_inf is not None:
                l2_inf.clear()
            # ND-4 同根: L2 merge 标记随会话一并作废（对应历史计数已随上表清空）
            l2_merged = (
                self._l2_inflight_recovery_merged
                if hasattr(self, "_l2_inflight_recovery_merged")
                else None
            )
            if l2_merged is not None:
                l2_merged.clear()

        for seq in lost_seqs.values():
            with contextlib.suppress(Exception):
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
        for seq in lost_l2_seqs.values():
            with contextlib.suppress(Exception):
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
        self._batch_buffer.clear()

        if self._whole_market_seq is not None:
            try:
                await self._loop.run_in_executor(
                    None,
                    xtdata.unsubscribe_quote,
                    self._whole_market_seq,
                )
            except Exception as e:
                self._log.warning(f"全推退订异常 (seq={self._whole_market_seq}): {e}")
            self._whole_market_seq = None
            try:
                from my_trader_pkg.execution.trade_channel import get_manager  # pragma: no mutate

                get_manager().mark_level1_whole_subscribed(False)
            except Exception as e:
                self._log.debug(f"mark_level1_whole_subscribed(False) failed: {e}")

        # A-2: 真断连走 hub（唯一允许调用 xtdata.disconnect 的 owner）
        # R3-D6: 先 release 自身 owner（不再依赖 disconnect 清全量 owner）；
        # 他方 owner（history/xttrader_exec/universe）登记保留，refcount 语义真实化。
        def _hub_disconnect() -> None:
            from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

            hub = get_hub()
            hub.release("data_client")
            hub.disconnect(reason="data_client_disconnect")

        try:
            await self._loop.run_in_executor(None, _hub_disconnect)  # xt-pattern: XP-016
        except Exception as e:
            self._log.warning(f"xtdata hub.disconnect 异常: {e}")
        self._log.info("xtdata disconnected")

    async def _subscribe_quote_rpc_bounded(self, code: str) -> Any:
        """XA-G5-02 (适配层审计 20260915): 逐标的 ``subscribe_quote`` 有界化。

        SDK 同步 RPC 无超时; 半死态挂起在用户路径会永久悬挂订阅协程 + 在途
        占位残留 → 该标的后续订阅全挡在「已在途跳过」分支(静默断流)。XP-016
        机械规则因折行形态(``None,`` 在下一行)漏检本调用族。超时上抛
        TimeoutError 交调用方既有失败善后; 迟到成功由 done-callback 退订,
        防无人持有的孤儿订阅与后续重订形成双通道供数。
        """
        fut = self._loop.run_in_executor(
            None,
            lambda: xtdata.subscribe_quote(
                code, period="tick", count=1, callback=self._on_xtquant_tick
            ),
        )
        _timeout = vars(self).get("_connect_timeout_sec")
        if not isinstance(_timeout, (int, float)):
            _timeout = 10.0
        try:
            # shield: 让 wait_for 超时不取消包装 future —— 迟到完成仍可被
            # done-callback 观测并退订(取消态 f.result() 只会抛 CancelledError)。
            return await asyncio.wait_for(asyncio.shield(fut), timeout=float(_timeout) + 5.0)
        except TimeoutError:

            def _drop_late_subscribe(f: Any) -> None:
                try:
                    _seq = f.result()
                except Exception:
                    return
                if _seq is None or int(_seq) < 0:
                    return
                with contextlib.suppress(Exception):
                    self._loop.call_soon_threadsafe(
                        lambda: self._loop.run_in_executor(None, xtdata.unsubscribe_quote, _seq)
                    )

            fut.add_done_callback(_drop_late_subscribe)
            raise

    async def _subscribe_quotes(self, command: SubscribeQuotes) -> None:
        """L1 报价订阅入口 —— 按 rc8 ``instrument_ids`` 逐标的登记订阅意图。

        rc8 的 ``SubscribeQuotes`` 只有复数字段 ``instrument_ids``（1.x 单数已删除），
        解析统一走 ``_command_instrument_codes``（与逐笔成交同源）；解析不出标的时
        fail-closed 不订阅 —— 否则 NT 侧误信订阅成功而报价静默断流。
        """
        codes = _command_instrument_codes(command)
        if not codes:
            self._log.warning("L1 报价订阅命令未解析出任何标的 —— fail-closed 不订阅")
            return
        for code in codes:
            # 类限定调用: 与 1.x 钩子同款，最小替身只需绑入口方法即可驱动真实逐标的逻辑。
            await XtQuantLiveDataClient._subscribe_quote_code(self, code)

    async def _subscribe_quote_code(self, code: str) -> None:
        if self._data_port is not None:
            with self._sub_lock:
                current = self._sub_refcount.get(code, 0)
                self._sub_refcount[code] = current + 1
                if current:
                    return
            try:
                # subscribe_quote 是同步 Redis RPC（XADD + 轮询等待，上限
                # response_timeout_s=2s）；与 _unsubscribe_quotes 同款走
                # executor，避免在事件循环线程内阻塞心跳/回报/tick 派发。
                subscription = await self._loop.run_in_executor(
                    None, self._data_port.subscribe_quote, (code,)
                )
                self._bigqmt_subscriptions[code] = str(subscription.subscription_id)
                self._xt_subscriptions.add(code)
            except Exception:
                with self._sub_lock:
                    self._sub_refcount.pop(code, None)
                raise
            return

        # P-20260827-04: 全推供数 —— 数据由 subscribe_whole_quote 全市场覆盖,
        # 逐标的 SDK subscribe_quote 冗余 (官方建议单股订阅 ≤50). 只登记订阅
        # 意图 (refcount / _xt_subscriptions / status 语义与逐标的订阅一致),
        # 不触 SDK; 全推失败回落 (判定为 False) 自动走下方逐标的通道, 双通道
        # 互备. 判定权威 = 模块级 ``_whole_quote_active``.
        # 审计 20260908 P2: D-12c 子集全推时池码表外的标的全推不覆盖 —— 只登记
        # 意图 = 状态"已订阅"但数据恒零; 回落逐标的 SDK 通道 (主引擎同款已验证
        # 路径), 池内标的维持意图登记不变.
        _pool_codes = self._whole_pool_codes
        _outside_pool = _pool_codes is not None and code not in _pool_codes
        if _whole_quote_active(self) and not _outside_pool:
            with self._sub_lock:
                inflight = self._get_sub_inflight()
                if code in self._xt_subscriptions or code in inflight:
                    self._sub_refcount[code] = self._sub_refcount.get(code, 0) + 1
                    self._log.debug(
                        f"{code} 已有 {self._sub_refcount[code] - 1} 个订阅者（含在途），跳过"
                    )
                    return
                self._sub_refcount[code] = 1
                self._xt_subscriptions.add(code)
            # A-A2 语义对齐: 意图登记即视为订阅成功, 从 pending 摘除并复位丢失标志
            if self._pending_resubscribe:
                self._pending_resubscribe.discard(code)
                if not self._pending_resubscribe:
                    self._subscriptions_lost = False
                    self._log.info("xtdata 所有断连前订阅已恢复, subscriptions_lost 复位")
            self._log.info(f"xtdata subscribed(全推意图): {code}")
            self._add_whole_filter_code(code)
            return
        if _outside_pool:
            self._log.info(
                f"D-12c 池外标的 {code} 回落逐标的订阅 (全推码表不覆盖, 数据由 SDK 单股通道供给)"
            )

        with self._sub_lock:
            inflight = self._get_sub_inflight()
            # R3-D1: 「检查 + 占位」原子化 —— 已订阅与 SDK 在途同视为已存在；
            # 重连恢复循环也先查占位，杜绝在途窗口的双重 SDK 订阅 / refcount 幻数。
            if code in self._xt_subscriptions or code in inflight:
                self._sub_refcount[code] = self._sub_refcount.get(code, 0) + 1
                self._log.debug(
                    f"{code} 已有 {self._sub_refcount[code] - 1} 个订阅者（含在途），跳过"
                )
                return
            self._sub_refcount[code] = 1
            inflight.add(code)

        try:
            # D-1 (audit 2026-07-24): 与 unsubscribe 对称，阻塞 SDK 走 executor，勿冻 loop
            # XA-G5-02: 有界化 —— 裸 await 挂起会悬挂订阅协程 + 残留在途占位。
            seq = await self._subscribe_quote_rpc_bounded(code)
            # D-2 (audit 2026-07-24): seq=-1/None = 订阅失败，勿假成功。
            # R3-D1: 在途失败时所有投机 refcount（含并发等待者的 +1）一并作废 ——
            # 只减 1 会残留幻数计数 → 无任何 SDK 订阅却显示"已有订阅者" →
            # 该标的后续订阅全走跳过分支 → 永久静默断流。
            if seq is None or int(seq) < 0:
                with self._sub_lock:
                    self._rollback_failed_subscribe_locked(code)
                self._log.error(f"xtdata subscribe({code}) 失败: seq={seq}")
                return
            # BUG-D1 修复: _sub_seqs 和 _xt_subscriptions 写入移入锁内
            # R3-D11/R3-D1: 在途期间并发 _disconnect/_unsubscribe 可能已清映射 ——
            # refcount 已被清零的「孤儿」SDK 订阅必须立即退订，防订阅泄漏。
            with self._sub_lock:
                self._get_sub_inflight().discard(code)
                # ND-4: 成功即消费 merge 标记（并入的历史计数已由本真实 SDK
                # 订阅背书, 标记不得残留影响下轮重连）。
                self._get_inflight_recovery_merged().pop(code, None)
                if code in self._xt_subscriptions:
                    # ND-5: 在途占位已被重连清表段清除, 恢复循环/并发重试已重建
                    # 该 code 的 SDK 订阅 —— 本订阅迟到完成, 自己的 seq 是重复
                    # 订阅: 立即退订防 _sub_seqs 覆盖泄漏; 计数 +1 与历史配平。
                    self._sub_refcount[code] = self._sub_refcount.get(code, 0) + 1
                    orphan_seq: int | None = seq
                elif self._sub_refcount.get(code, 0) <= 0:
                    orphan_seq = seq
                else:
                    self._sub_seqs[code] = seq
                    self._xt_subscriptions.add(code)
                    orphan_seq = None
            if orphan_seq is not None:
                with contextlib.suppress(Exception):
                    await self._loop.run_in_executor(
                        None, xtdata.unsubscribe_quote, orphan_seq
                    )  # xt-pattern: XP-016
                self._log.warning(
                    f"xtdata subscribe({code}) 完成于断开/退订窗口，已立即退订 (seq={orphan_seq})"
                )
                return
            # A-A2 修复 (audit 2026-05-29): 订阅成功后从 _pending_resubscribe 移除该
            # code; 全部恢复后复位 _subscriptions_lost, 避免 disconnect 后该标志
            # 永不复位致 status API / Web Monitor 永久误报"订阅丢失".
            if self._pending_resubscribe:
                self._pending_resubscribe.discard(code)
                if not self._pending_resubscribe:
                    self._subscriptions_lost = False
                    self._log.info("xtdata 所有断连前订阅已恢复, subscriptions_lost 复位")
            self._log.info(f"xtdata subscribed: {code}")
            self._add_whole_filter_code(code)
        except Exception as e:
            # R3-D11: 回滚不得对已被并发清空的 key 做 ``-= 1``（KeyError 二次抛出外溢
            # 到 NT 命令处理器）；与 D-2 回滚对齐：在途失败 → 投机计数整体作废。
            # ND-4/ND-5: 统一走 _rollback_failed_subscribe_locked（merge 并入的
            # 历史计数保留 / 已被恢复重建的不得再 pop）。
            with self._sub_lock:
                self._rollback_failed_subscribe_locked(code)
            self._log.error(f"xtdata subscribe({code}) 失败: {e}")

    async def _subscribe_quote_ticks(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的行情订阅钩子。"""
        await XtQuantLiveDataClient._subscribe_quotes(self, command)

    async def _unsubscribe_quotes(self, command: UnsubscribeQuotes) -> None:
        """L1 报价退订入口 —— 与订阅同源解析 rc8 ``instrument_ids``。

        与订阅对称逐标的退订（refcount 递减 / 末位摘除语义不变）；解析不出标的时
        fail-closed 不退订并告警，避免"已退订"假象下 SDK 订阅泄漏。
        """
        codes = _command_instrument_codes(command)
        if not codes:
            self._log.warning("L1 报价退订命令未解析出任何标的 —— fail-closed 不退订")
            return
        for code in codes:
            await XtQuantLiveDataClient._unsubscribe_quote_code(self, code)

    async def _unsubscribe_quote_code(self, code: str) -> None:
        if self._data_port is not None:
            with self._sub_lock:
                current = self._sub_refcount.get(code, 0)
                if current > 1:
                    self._sub_refcount[code] = current - 1
                    return
                self._sub_refcount.pop(code, None)
                self._xt_subscriptions.discard(code)
                subscription_id = self._bigqmt_subscriptions.pop(code, None)
            if subscription_id:
                await self._loop.run_in_executor(
                    None, self._data_port.unsubscribe_quote, subscription_id
                )
            return

        # 2026-08-08 性能专项: 减计数与摘除收敛为**单一临界区**. 原两阶段锁
        # (先减计数放锁、再 pop seq/discard)存在交错窗口: 其间插入的新 subscribe
        # 会在"仍存在"分支 +1 后被第二阶段 pop 抹掉 → 新订阅者静默无数据.
        with self._sub_lock:
            current = self._sub_refcount.get(code, 0)
            if current <= 0:
                # 重连清表后（窗口内或首轮重连失败）的退订先减丢失计数：仍有其他订阅者
                # 在等恢复时保留 pending 与白名单，不断它们的全推供数（2026-12-04 复审 P2）。
                lost = XtQuantLiveDataClient._get_lost_refcounts(self)
                remaining = lost.get(code, 0) - 1
                if remaining > 0:
                    lost[code] = remaining
                    return
                lost.pop(code, None)
                # BUG-XTD-102R: refcount 已空的退订也要对称清理 pending
                # (首次订阅失败回滚登记的标的走此分支, 见 _maybe_clear_pending_locked)
                self._maybe_clear_pending_locked(code)
                # 断连丢失后仍挂 pending 的只看行情标的经 cache 留在白名单, 退订时同样移出。
                XtQuantLiveDataClient._drop_whole_filter_code_locked(self, code)
                return
            if current > 1:
                self._sub_refcount[code] = current - 1
                self._log.debug(f"{code} 仍有 {current - 1} 个订阅者，保留")
                return
            # current == 1: 最后一个订阅者, 同一临界区内原子摘除全部状态
            seq = self._sub_seqs.pop(code, None)  # pragma: no mutate
            self._xt_subscriptions.discard(code)
            self._sub_refcount.pop(code, None)
            # 只看行情标的（运行期补注册）末位退订即移出全推白名单 —— 否则前端浏览过
            # 的标的只增不减、白名单无界撑大（2026-12-04）。启动/真注册标的保持原样。
            XtQuantLiveDataClient._drop_whole_filter_code_locked(self, code)
            # BUG-XTD-102R: 断连窗口内退订的最后订阅者同样须退出 pending,
            # 否则重连循环重订出无属主的 SDK 泄漏订阅
            self._maybe_clear_pending_locked(code)
        if seq is not None:
            try:
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
            except Exception as e:
                self._log.warning(f"xtdata unsubscribe({code}) 异常: {e}")
        self._log.info(f"xtdata unsubscribed: {code}")

    async def _unsubscribe_quote_ticks(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的行情退订钩子。"""
        await XtQuantLiveDataClient._unsubscribe_quotes(self, command)

    async def _subscribe_book_depth(self, command: Any) -> None:
        """rc7 book-depth hook.

        xtdata's available L1 stream is represented by ``QuoteTick``; route the
        standard depth subscription through the same quote intent so the client
        remains usable when a DataActor requests book depth.
        """
        await self._subscribe_quotes(command)

    async def _unsubscribe_book_depth(self, command: Any) -> None:
        """rc7 counterpart to :meth:`_subscribe_book_depth`."""
        await self._unsubscribe_quotes(command)

    # -------------------------------------------------------------------------
    # Level2 逐笔订阅（period ∈ {l2transaction, l2order}）—— 2026-08-10 移植
    # -------------------------------------------------------------------------
    # 与 L1 quote tick 平行的一套 per-(code, period) 订阅状态表，语义复刻
    # R3-D1「检查+占位」原子化 / D-2 seq=-1 失败回滚 / D-1 阻塞 SDK 走 executor，
    # 保证两套表互不干扰（同 code 可同时订阅 quote tick + l2transaction +
    # l2order 三个独立 SDK seq）。

    async def _subscribe_l2_period(self, code: str, period: str) -> None:
        """订阅单个标的的 Level2 逐笔周期（l2transaction / l2order）。

        供 ``_subscribe_trades``（l2transaction）与自定义数据订阅
        （l2order）入口复用。
        """
        if period not in XTDATA_L2_PERIODS:
            self._log.error(f"非法 L2 周期: {period!r}, 合法: {sorted(XTDATA_L2_PERIODS)}")
            return
        key = (code, period)
        with self._sub_lock:
            if key in self._l2_subscriptions or key in self._l2_sub_inflight:
                self._l2_sub_refcount[key] = self._l2_sub_refcount.get(key, 0) + 1
                self._log.debug(
                    f"{code} {period} 已有 {self._l2_sub_refcount[key] - 1} 个订阅者（含在途），跳过"
                )
                return
            self._l2_sub_refcount[key] = 1
            self._l2_sub_inflight.add(key)

        try:
            # D-1: 阻塞 SDK 走 executor，勿冻 loop
            seq = await self._loop.run_in_executor(
                None,
                lambda: xtdata.subscribe_quote(
                    code,
                    period=period,
                    count=1,
                    callback=self._on_xtquant_l2_tick(period),
                ),
            )
            if seq is None or int(seq) < 0:
                with self._sub_lock:
                    # D-2 / ND-4 同根: 在途失败 → 统一回滚（merge 历史计数保留）
                    self._rollback_failed_l2_subscribe_locked(key)
                self._log.error(f"xtdata L2 subscribe({code}, {period}) 失败: seq={seq}")
                return
            with self._sub_lock:
                self._l2_sub_inflight.discard(key)
                # ND-4 同根: 成功即消费 merge 标记（并入的历史计数已由本真实 SDK
                # 订阅背书, 标记不得残留影响下轮重连）。
                self._get_l2_inflight_recovery_merged().pop(key, None)
                if key in self._l2_subscriptions:
                    # ND-5 同根: 在途占位已被重连清表段清除 → 迟到完成即重复订阅, 立即退订
                    self._l2_sub_refcount[key] = self._l2_sub_refcount.get(key, 0) + 1
                    orphan_seq: int | None = seq
                elif self._l2_sub_refcount.get(key, 0) <= 0:
                    orphan_seq = seq
                else:
                    self._l2_sub_seqs[key] = seq
                    self._l2_subscriptions.add(key)
                    orphan_seq = None
            if orphan_seq is not None:
                with contextlib.suppress(Exception):
                    await self._loop.run_in_executor(
                        None, xtdata.unsubscribe_quote, orphan_seq
                    )  # xt-pattern: XP-016
                self._log.warning(
                    f"xtdata L2 subscribe({code}, {period}) 完成于断开/退订窗口，已立即退订"
                )
                return
            # A-A2 同根: 成功即从 pending 移除, 全部恢复后复位 subscriptions_lost
            if self._pending_resubscribe:
                self._pending_resubscribe.discard(code)
                if not self._pending_resubscribe:
                    self._subscriptions_lost = False
            self._log.info(f"xtdata L2 subscribed: {code} ({period})")
        except Exception as e:
            # R3-D11 同根: 回滚不得对已被并发清空的 key 做 -= 1
            with self._sub_lock:
                self._rollback_failed_l2_subscribe_locked(key)
            self._log.error(f"xtdata L2 subscribe({code}, {period}) 失败: {e}")

    async def _unsubscribe_l2_period(self, code: str, period: str) -> None:
        """退订单个标的的 Level2 逐笔周期（l2transaction / l2order）。"""
        key = (code, period)
        with self._sub_lock:
            current = self._l2_sub_refcount.get(key, 0)
            if current <= 0:
                # BUG-XTD-102R: refcount 已空的退订对称清理 pending (quote 侧同款)
                self._maybe_clear_pending_locked(code)
                return
            if current > 1:
                self._l2_sub_refcount[key] = current - 1
                self._log.debug(f"{code} {period} 仍有 {current - 1} 个订阅者，保留")
                return
            # 最后一个订阅者: 同一临界区内原子摘除全部状态
            seq = self._l2_sub_seqs.pop(key, None)
            self._l2_subscriptions.discard(key)
            self._l2_sub_refcount.pop(key, None)
            # BUG-XTD-102R: L2 最后订阅者退出后, 若 quote/其他周期也无剩余
            # 订阅者则一并退出 pending (code 级共享登记)
            self._maybe_clear_pending_locked(code)
        if seq is not None:
            try:
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
            except Exception as e:
                self._log.warning(f"xtdata L2 unsubscribe({code}, {period}) 异常: {e}")
        self._log.info(f"xtdata L2 unsubscribed: {code} ({period})")

    async def _subscribe_trades(self, command: SubscribeTrades) -> None:
        """Level2 逐笔成交订阅 → NT ``TradeTick``（``period='l2transaction'``）。

        NT 标准订阅入口（``subscribe_trade_ticks``），DataEngine 路由到本方法。
        逐笔成交是 NT ``TradeTick`` 的权威来源 —— INTERNAL LAST bar 的底层数据，
        venue_router failover 迁移据此工作。
        """
        codes = _command_instrument_codes(command)
        if not codes:
            self._log.warning("逐笔成交订阅命令未解析出任何标的 —— fail-closed 不订阅")
            return
        for code in codes:
            await self._subscribe_l2_period(code, XTDATA_L2_PERIOD_TRANSACTION)

    async def _subscribe_trade_ticks(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的逐笔成交订阅钩子。"""
        await XtQuantLiveDataClient._subscribe_trades(self, command)

    async def _unsubscribe_trades(self, command: UnsubscribeTrades) -> None:
        for code in _command_instrument_codes(command):
            await self._unsubscribe_l2_period(code, XTDATA_L2_PERIOD_TRANSACTION)

    async def _unsubscribe_trade_ticks(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的逐笔成交退订钩子。"""
        await XtQuantLiveDataClient._unsubscribe_trades(self, command)

    async def _subscribe(self, command: SubscribeData) -> None:
        """自定义数据订阅入口 —— ``XtL2OrderTick`` → ``period='l2order'``。

        rc8 策略经
        ``client.subscribe(SubscribeCustomData(DataType(XtL2OrderTick.__name__, identifier=str(iid))))``
        订阅逐笔委托（标的由 ``DataType.identifier`` 承载）；其他 data_type 走基类告警（不静默）。
        """
        if _data_type_name(command.data_type) == XtL2OrderTick.__name__:
            code = _custom_data_instrument_code(command)
            if code is None:
                self._log.error("XtL2OrderTick 订阅缺少 instrument_id")
                return
            await self._subscribe_l2_period(code, XTDATA_L2_PERIOD_ORDER)
            return
        self._log.warning(
            f"xtquant 不支持自定义数据订阅: {command.data_type} (仅支持 XtL2OrderTick)"
        )

    async def _subscribe_custom_data(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的自定义数据订阅钩子。"""
        await XtQuantLiveDataClient._subscribe(self, command)

    async def _unsubscribe(self, command: UnsubscribeData) -> None:
        if _data_type_name(command.data_type) == XtL2OrderTick.__name__:
            code = _custom_data_instrument_code(command)
            if code is None:
                return
            await self._unsubscribe_l2_period(code, XTDATA_L2_PERIOD_ORDER)
            return
        self._log.warning(
            f"xtquant 不支持自定义数据退订: {command.data_type} (仅支持 XtL2OrderTick)"
        )

    async def _unsubscribe_custom_data(self, command: Any) -> None:
        """保留 NautilusTrader 1.x 的自定义数据退订钩子。"""
        await XtQuantLiveDataClient._unsubscribe(self, command)

    def _on_xtquant_l2_tick(self, period: str) -> Callable[[dict], None]:
        """Level2 逐笔订阅回调工厂（闭包绑定 period）.

        SDK 回调不携带周期信息, 只有回调投递 ``{code: [data, ...]}``；
        用闭包把订阅时的 period 钉进回调, 转换分发按周期分派。
        """

        def _cb(data: dict) -> None:
            if self._shutting_down or not isinstance(data, dict) or not data:
                return
            loop = self._loop
            if loop is None:
                return
            if hasattr(loop, "_thread_id") and threading.get_ident() == loop._thread_id:
                try:
                    self._convert_batch_l2(data, period)
                except Exception as e:
                    self._unexpected_error_count += 1
                    _inc_metric_safe("xtdata_unexpected_error_total")
                    if self._unexpected_error_count % 100 == 1:
                        self._log.warning(
                            f"_on_xtquant_l2_tick({period}) 同线程 _convert_batch_l2 异常 "
                            f"#{self._unexpected_error_count} (已吞): {e}"
                        )
                return
            try:
                loop.call_soon_threadsafe(self._convert_batch_l2, data, period)
            except RuntimeError:
                # BUG-E2-103 (E 组二轮审计 2026-08-17): 补齐 F4 可观测 ——
                # loop 已关闭时 L2 批次 (可达数千条逐笔) 整批被丢, 原样复制
                # F4 的计数器 + metric + 节流 warning, 不再静默消失。
                self._dispatch_drop_count += 1
                _inc_metric_safe("xtdata_dispatch_drop_total")
                if self._dispatch_drop_count % 100 == 1:
                    self._log.warning(
                        "xtdata L2 逐笔跨线程派发丢弃(loop 已关闭) "
                        f"#{self._dispatch_drop_count} period={period} 批大小={len(data)}"
                    )

        return _cb

    def _convert_batch_l2(self, datas: dict, period: str) -> None:
        """在 loop 线程消费 Level2 逐笔批次（period 已由回调闭包绑定）。

        与 ``_convert_batch`` 同构：解包 ``{code: [data, ...]}`` → 注入 code →
        ``_convert_and_handle_l2``。L2 逐笔高频量级相对 L1 全推小一个量级,
        复用同款切片语义防大 burst 独占 loop（边界保守, 不影响正确性）。
        """
        if self._shutting_down:
            return
        items: list[dict] = []
        for code, payload in datas.items():
            rows = payload if isinstance(payload, list) else [payload]
            for data in rows:
                if not isinstance(data, dict):
                    continue
                if "code" not in data:
                    data = {**data, "code": code}
                items.append(data)

        end = len(items)

        # BUG-E2-102 (E 组二轮审计 2026-08-17): 补齐 F2 会话代次守卫 ——
        # 重连/断开清 L2 表并升代后, 在途切片续跑不得把上一会话的逐笔
        # 投递进新会话 (与 _convert_batch 的 F2 语义对齐, 修复漏拷)。
        _gen = self._session_gen if hasattr(self, "_session_gen") else None
        if not isinstance(_gen, int):
            _gen = None

        def _consume(start: int) -> None:
            if self._shutting_down:
                return
            _gen_now = self._session_gen if hasattr(self, "_session_gen") else None
            if not isinstance(_gen_now, int):
                _gen_now = None
            if _gen is not None and _gen_now != _gen:
                # 会话已重置 (重连清表): 余量属上一会话, 丢弃防陈旧 tick 混入.
                return
            i = start
            n = 0
            deadline = time.monotonic() + _BATCH_SLICE_MAX_SEC
            while i < end:
                self._convert_and_handle_l2(items[i], period)
                i += 1
                n += 1
                if n >= _BATCH_SLICE_MAX_ITEMS:
                    break
                if n % 32 == 0 and time.monotonic() >= deadline:
                    break
            if i >= end:
                return
            loop = self._loop
            if isinstance(loop, asyncio.AbstractEventLoop) and loop.is_running():
                loop.call_soon(_consume, i)
            else:
                while i < end:
                    self._convert_and_handle_l2(items[i], period)
                    i += 1

        _consume(0)

    def _convert_and_handle_l2(self, data: dict, period: str) -> None:
        """转换 + 推送 Level2 逐笔数据（外层异常守卫，热路径不崩）."""
        if self._shutting_down:
            return
        try:
            self._convert_and_handle_l2_inner(data, period)
        except Exception as e:
            self._unexpected_error_count += 1
            _inc_metric_safe("xtdata_unexpected_error_total")
            if self._unexpected_error_count % 100 == 1:
                with contextlib.suppress(Exception):
                    self._log.exception(
                        f"_convert_and_handle_l2 未捕获异常 #{self._unexpected_error_count}: {e}"
                    )

    def _convert_and_handle_l2_inner(self, data: dict, period: str) -> None:
        """Level2 逐笔数据转换核心（l2transaction → TradeTick / l2order → XtL2OrderTick）."""
        code = data.get("code", data.get("stock_code", ""))
        if not code:
            # 入站边界审计 G8 (2026-08-16): 空 code 脏帧补打点 (修前零痕迹 return).
            _inc_metric_safe("xtdata_empty_code_total")
            return
        try:
            _iid_str = xt_stock_code_to_nt_exchange_iid(code or "")
            if not _iid_str:
                return
            iid = InstrumentId.from_str(_iid_str)
        except Exception as e:
            self._invalid_code_count += 1
            _inc_metric_safe("xtdata_invalid_code_total")
            if self._invalid_code_count % 100 == 1:
                self._log.warning(
                    f"xtdata L2 InstrumentId 解析失败 #{self._invalid_code_count}: "
                    f"code={code!r} err={e}"
                )
            return

        ts_init = self._clock.timestamp_ns()
        parsed_event = _parse_xt_tick_time_ns(data)
        ts_event = parsed_event if parsed_event > 0 else ts_init
        # BUG-XTD-406R（XTD 一轮追核 2026-08-19）: BUG-XTD-101 只修了 quote 路径，
        # L2（TradeTick / XtL2OrderTick）在本地钟落后交易所时同样违反 NT
        # 「ts_event <= ts_init」约定且下游按 ts_init 排序的消费方错位 ——
        # 与 L1 同族补 ts_init 垫高（本地钟正常时恒 no-op）。
        if ts_init < ts_event:
            ts_init = ts_event

        # 时序审计同根（P1 2026-08-08）: per-instrument ts_event 非递减钳位 ——
        # L2 逐笔同样存在 SDK 重放 / 跨批交织回绕路径，与 quote tick 共用钳位表。
        _tsel = self._ts_event_last if hasattr(self, "_ts_event_last") else None
        if _tsel is None:
            _tsel = self._ts_event_last = {}
        _prev_ts = _tsel.get(_iid_str, 0)
        if ts_event < _prev_ts:
            ts_event = _prev_ts
            self._ts_event_clamped_count = (
                self._ts_event_clamped_count if hasattr(self, "_ts_event_clamped_count") else 0
            ) + 1
            if self._ts_event_clamped_count % 100 == 1:
                self._log.warning(
                    f"xtdata L2 ts_event 回绕已钳位 #{self._ts_event_clamped_count}: "
                    f"code={code} parsed={parsed_event} clamped_to={_prev_ts} "
                    "(SDK 重放 / 跨批交织)"
                )
        else:
            _tsel[_iid_str] = ts_event

        inst = None
        cache = self._cache if hasattr(self, "_cache") else None
        if cache is not None:
            with contextlib.suppress(Exception):
                inst = cache.instrument(iid)
        if period == XTDATA_L2_PERIOD_TRANSACTION:
            tick = xtdata_l2transaction_to_trade_tick(data, iid, ts_init, ts_event, instrument=inst)
            if tick is None:
                # 入站边界审计 G8 (2026-08-16): 拒收分支补打点 (修前仅内部计数).
                self._filtered_tick_count += 1
                _inc_metric_safe("xtdata_l2_transaction_filtered_total")
                return
            _inc_metric_safe("xtdata_l2_transaction_total")
            # P1-3（2026-08-10 移植修复）: L2 成功 tick 刷新活性时钟 —— 纯逐笔订阅
            # 场景（venue_router failover 迁移 INTERNAL LAST bar 只订 trade tick）
            # 若不清活性, stale 监控 60s 后误判断流, 周期重连。
            # P2-1（独立审计 2026-08-10）: 与 L1 LIVE-D10 对称加 timetag 防重放过滤 ——
            # 仅 time 推进（或字段缺失无法判重）才计活；断连后 SDK 重放旧缓存（time 定格）
            # 若无条件刷新活性时钟，stale 监控将永远发现不了断流。
            _tt = data.get("time")
            _ttm = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
            if _ttm is None:
                _ttm = self._last_tick_timetag = {}
            if _tt is None or _ttm.get(code) != _tt:
                if _tt is not None:
                    _ttm[code] = _tt
                touch_last_tick()
                self._touch_instance_last_tick()
            self._safe_handle_data(tick)
            return
        if period == XTDATA_L2_PERIOD_ORDER:
            order_tick = xtdata_l2order_to_xt_l2_order_tick(data, iid, ts_init, ts_event)
            if order_tick is None:
                # 入站边界审计 G8 (2026-08-16): 同 l2transaction 侧.
                self._filtered_tick_count += 1
                _inc_metric_safe("xtdata_l2_order_filtered_total")
                return
            _inc_metric_safe("xtdata_l2_order_total")
            # P1-3 同根: 逐笔委托成功 tick 同样刷新活性时钟。
            # P2-1（独立审计 2026-08-10）: 同加 timetag 防重放过滤，与 l2transaction 分支对称。
            _tt = data.get("time")
            _ttm = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
            if _ttm is None:
                _ttm = self._last_tick_timetag = {}
            if _tt is None or _ttm.get(code) != _tt:
                if _tt is not None:
                    _ttm[code] = _tt
                touch_last_tick()
                self._touch_instance_last_tick()
            # CustomData 包装走 NT 标准自定义数据路径（DataEngine._handle_custom_data
            # → msgbus custom topic），消费方经自定义数据订阅或回调注册表取用。
            try:
                self._handle_data(
                    CustomData(
                        # v1 DataType 接受 Data 子类；rc7 DataType 接受类型名字符串。
                        # 两个版本都走 NT 官方 CustomData，不在 adapter 内复制数据类型。
                        # v1 分支（运行期不可达）传 Data 子类，rc7 传类型名字符串；
                        # 类型层按 rc7 的 str 收窄，运行表达式不变。
                        data_type=DataType(
                            cast(
                                str,
                                XtL2OrderTick if not _V2_API_AVAILABLE else XtL2OrderTick.__name__,
                            )
                        ),
                        data=order_tick,
                    )
                )
            except Exception as e:
                # P3-3（独立审计 2026-08-10）: 发布异常升级为 warning + 计数 ——
                # 自定义数据通道故障必须可见（P0-1 修复前正因 debug 吞错而静默失效）。
                self._unexpected_error_count += 1
                self._log.warning(f"XtL2OrderTick 发布异常(非致命): {e}")
            return
        self._log.warning(f"未知 L2 周期: {period}")

    async def _subscribe_bars(self, command: Any) -> None:
        self._log.warning(
            "xtquant 无柜台 bar 推送，_subscribe_bars 仅作 no-op stub；"
            "请策略改用 INTERNAL bar 由 NT DataEngine 本地聚合"
        )

    async def _unsubscribe_bars(self, command: Any) -> None:
        pass

    async def _request_bars(self, request: Any) -> None:
        """通过既有 ``xtdata_history`` 入口完成 rc7 历史柱请求。

        该 hook 只负责 NT 请求/响应对象与项目历史读取器之间的薄转换：读取器
        负责连接、分页、复权和数据清洗；成功（包括空结果）统一发送
        ``BarsResponse``，异常沿 hook 抛回 rc7 运行时。
        """
        from nautilus_trader.core import UUID4
        from nautilus_trader.model import Bar, ClientId, Price, Quantity

        if _BarsResponse is None:
            raise NotImplementedError("_request_bars 需要 NautilusTrader rc7 BarsResponse")

        bar_type = request.bar_type
        period = _xtdata_period_for_bar_type(bar_type)
        instrument_id = str(bar_type.instrument_id)
        start_date = request.start.strftime("%Y-%m-%d") if request.start else None
        end_date = request.end.strftime("%Y-%m-%d") if request.end else None
        start_ns = getattr(request, "start_ns", None)
        if start_ns is None and request.start is not None:
            start_ns = int(request.start.timestamp() * 1_000_000_000)
        end_ns = getattr(request, "end_ns", None)
        if end_ns is None and request.end is not None:
            end_ns = int(request.end.timestamp() * 1_000_000_000)
        params = dict(request.params) if request.params else None
        # rc7 历史请求采用 fail-fast 读取口径；strict 不从请求参数读取，避免
        # 调用方以 ``strict=False`` 绕过连接/SDK/查询错误的可观测性守卫。
        fq = params.get("fq", "none") if params else "none"
        fill_data = params.get("fill_data", True) if params else True

        from .xtdata_history import _PERIOD_MAP, get_kline_bars_via_xtdata

        # BarType 可表达任意分钟步长，但 xtdata 只接受白名单周期。若直接把
        # ``2m`` 之类的值传给历史读取器，它会按 fallback 契约返回空列表，
        # 进而把“不支持的周期”伪装成“没有数据”的成功响应。
        if period not in _PERIOD_MAP:
            raise ValueError(f"xtdata 不支持的历史柱周期: {period}")

        rows = get_kline_bars_via_xtdata(
            instrument_id,
            period,
            start_date=start_date,
            end_date=end_date,
            limit=max(1, int(request.limit)) if request.limit else 480,
            fq=str(fq),
            fill_data=_coerce_fill_data(fill_data),
            strict=True,
        )
        bars: list[Any] = []
        for row in rows:
            try:
                ts_event = int(row["t"]) * 1_000_000
                bars.append(
                    Bar(
                        bar_type=bar_type,
                        open=Price.from_str(str(row["o"])),
                        high=Price.from_str(str(row["h"])),
                        low=Price.from_str(str(row["l"])),
                        close=Price.from_str(str(row["c"])),
                        volume=Quantity.from_str(str(row["v"])),
                        ts_event=ts_event,
                        ts_init=ts_event,
                    )
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError(f"xtdata 历史柱格式无效: {row!r}") from exc

        ts_init = self._clock.timestamp_ns()
        client_id = request.client_id or getattr(self, "client_id", None)
        if client_id is None:
            raise ValueError("_request_bars 需要 request.client_id 或 client.client_id")
        if isinstance(client_id, str):
            from_str = getattr(ClientId, "from_str", None)
            client_id = from_str(client_id) if from_str else ClientId(client_id)
        correlation_id = request.request_id
        if isinstance(correlation_id, str):
            try:
                correlation_id = UUID4.from_str(correlation_id)
            except (TypeError, ValueError) as exc:
                raise ValueError("_request_bars request_id 必须是有效 UUID4") from exc
        if correlation_id is None:
            raise ValueError("_request_bars 需要有效 request.request_id")
        self._handle_response(
            _BarsResponse(
                client_id=client_id,
                bar_type=bar_type,
                data=bars,
                correlation_id=correlation_id,
                ts_init=ts_init,
                start=start_ns,
                end=end_ns,
                params=params,
            )
        )

    def _on_xtquant_tick(self, data: Any) -> None:
        """xtdata ``subscribe_quote`` 单订阅回调线程入口 → 跨线程派发.

        xtdata 的 ``subscribe_quote(callback=...)`` 与 ``subscribe_whole_quote``
        一样, 回调投递 ``{code: {tick...}}`` 包裹格式 (探针实测 2026-06-25). 必须经
        ``_convert_batch`` 解包 + 注入 ``"code"`` 键再交给 ``_convert_and_handle``;
        旧实现直接把整个 ``{code:{...}}`` 丢给 ``_convert_and_handle`` → 其
        ``data.get("code")`` 取不到 → ``_convert_and_handle_inner`` 的
        ``if not code: return`` 丢弃每个 tick → 单订阅模式 (``XTQUANT_WHOLE_MARKET=0``)
        下 NT INTERNAL 聚合器收不到 quote, ``on_bar`` 永不触发.
        """  # pragma: no mutate
        if self._shutting_down:
            return
        # 行情侧审计 P2-1 修复 (2026-07-26): 与全推入口对称加 isinstance
        # 守卫 + 异常兜底。SDK 投递非 dict 载荷时旧实现直通 _convert_batch →
        # datas.items() 抛 AttributeError 沿 SDK 回调线程传播, 回调链撕裂后
        # 续 tick 全静默(即 H-01/M-05 在全推路径修掉的形态, 单订阅路径敞口)。
        # 注意: 空 dict 是合法载荷(下游零迭代自然消化), 只拦非 dict。
        if not isinstance(data, dict):
            return
        loop = self._loop
        # B-02 二次修复 (xtquant 通道审计 2026-06-18, 盲审新发现 4): 与 _on_whole_market_tick
        # line 260 对称加 None 保护. 旧实现 loop 为 None 时 loop.call_soon_threadsafe
        # 抛 AttributeError(不被 except RuntimeError 捕获)传播到 SDK 回调线程. 理论问题
        # (__init__ 后 loop 不会变 None), 但与同文件其他回调入口不对称.
        if loop is None:
            return
        # 经 _convert_batch 走解包路径 (见 docstring): {code:{...}} → 注入 code → _convert_and_handle.
        if hasattr(loop, "_thread_id") and threading.get_ident() == loop._thread_id:
            try:
                self._convert_batch(data)
            except Exception:
                self._log.exception("xtdata 单订阅回调 _convert_batch 异常(已兜底)")
            return
        try:
            loop.call_soon_threadsafe(self._convert_batch, data)
        except RuntimeError:
            # 终审修复 (2026-08-08 F4): 同全推路径 —— loop 关闭时丢弃补可观测.
            self._dispatch_drop_count += 1
            _inc_metric_safe("xtdata_dispatch_drop_total")
            if self._dispatch_drop_count % 100 == 1:
                self._log.warning(
                    "xtdata 单订阅跨线程派发丢弃(loop 已关闭) "
                    f"#{self._dispatch_drop_count} code={data.get('code') if isinstance(data, dict) else '?'}"
                )

    def _on_bigqmt_quote(self, quote: Any) -> None:
        """把 DataPort DTO 转成既有 quote 转换器接受的数值字段。"""
        if self._shutting_down:
            return
        try:
            payload = _bigqmt_dto_to_tick_payload(quote)
        except (TypeError, ValueError):
            self._invalid_code_count += 1
            if self._invalid_code_count % 100 == 1:
                self._log.warning(
                    "BigQMT 行情 DTO 无效，已丢弃（累计 %d）", self._invalid_code_count
                )
            return
        self._on_xtquant_tick({payload["code"]: payload})

    def _convert_and_handle(self, data: dict) -> None:
        """在 loop 线程执行: 转换 + 推送 (外层异常守卫).

        H-01: xtdata 回调与 loop 同线程时, 任何外抛异常都会传播到 xtdata SDK 的回
        调链 → SDK 内部捕获不到, 回调线程崩溃 → 后续所有 tick 静默丢失. 行情通
        道作为实盘必需的 P0 资产, 不能让单个 tick 的转换错误连带丢光整条流. 把核
        心逻辑抽到 ``_convert_and_handle_inner``, 外层只做 ``_shutting_down`` 早返
        回 + 全异常吞 + 节流告警计数 ``_unexpected_error_count`` (每 100 次 1 条
        log) 供运维感知.
        """
        if self._shutting_down:
            return
        try:
            self._convert_and_handle_inner(data)
        except Exception as e:
            # ``_unexpected_error_count`` 已经在 __init__ 显式初始化 (PR #311 M-05);
            # H-01 在 _convert_and_handle 入口加守卫与 M-05 在 _on_whole_market_tick
            # 同线程直通路径加守卫互补 — 两条路径共享同一计数器, 便于 metric 聚合.
            self._unexpected_error_count += 1
            _inc_metric_safe("xtdata_unexpected_error_total")
            if self._unexpected_error_count % 100 == 1:
                with contextlib.suppress(Exception):
                    self._log.exception(
                        f"_convert_and_handle 未捕获异常 #{self._unexpected_error_count}: {e}"
                    )

    def _convert_and_handle_inner(self, data: dict) -> None:
        """转换 + 推送的核心逻辑.外层 ``_convert_and_handle`` 持有异常守卫."""
        code = data.get("code", data.get("stock_code", ""))
        if not code:
            # 入站边界审计 G8 (2026-08-16): 同 L2 侧.
            _inc_metric_safe("xtdata_empty_code_total")
            return

        # 启动诊断：累计 tick 处理数, 前 3 次 + 每 10000 次落日志.
        # 用来确认 xtdata 回调 → loop 线程 → _convert_and_handle 链路畅通.
        self._handle_count += 1
        cnt = self._handle_count
        try:  # D-12a: tick 转换速率 gauge + 预算预警 (热路径仅 int 自增)
            from my_trader_pkg.common.tick_rate_metrics import note_tick

            note_tick()
        except Exception:  # pragma: no cover - 指标面故障不碰行情(留痕不反噬)
            logger.debug("tick 速率 gauge 记账失败(忽略)")
        if cnt <= 3 or cnt % 10000 == 0:
            with contextlib.suppress(Exception):
                self._log.debug(
                    f"[_convert_and_handle #{cnt}] code={code} last={data.get('lastPrice')!r}"
                )

        try:
            # xtquant SDK 回调 code 形如 "002261.SZ"——使用交易所 venue (.SH/.SZ/.BJ)
            # 而非 .XTQUANT。原因:
            # 1) _register_a_share_instruments 已将 SZ/SH/BJ venue instrument 注册进 cache
            # 2) VenueRouter 将 SH/SZ/BJ → XTQUANT/HUAXIN 映射用于命令路由
            # 3) NT DataEngine bar 聚合器需要 bar_type venue == QuoteTick venue == 交易所 venue
            #    若用 .XTQUANT, bar_type 也须 .XTQUANT, 但未知 NT 是否支持自定义 venue 的
            #    bar 聚合
            # 4) huaxin adapter 已验证交易所 venue 路径可正常产出 bar
            _iid_str = xt_stock_code_to_nt_exchange_iid(code or "")
            if not _iid_str:
                return
            iid = InstrumentId.from_str(_iid_str)
        except Exception as e:
            # M-09 (xtdata 侧, PR #311 已落): InstrumentId 解析失败原本静默 return,
            # 改节流 warning + 计数器 + metric, 与 xttrader 适配器同形.
            # NEW-3 H-02 与 M-09 同形, master 版本带 metric 集成, 直接采用.
            self._invalid_code_count += 1
            _inc_metric_safe("xtdata_invalid_code_total")
            if self._invalid_code_count % 100 == 1:
                self._log.warning(
                    f"xtdata InstrumentId 解析失败 #{self._invalid_code_count}: "
                    f"code={code!r} err={e}"
                )
            return

        # D-7: ts_init=本地时钟；ts_event 优先交易所 time(ms→ns)，失败回落 ts_init
        ts_init = self._clock.timestamp_ns()
        parsed_event = _parse_xt_tick_time_ns(data)
        # 回放过滤逐帧兜底 (2026-09-09): 混合批 (回放旧帧与实时帧交织) 时批级
        # 判据 (max 新于水位线) 整批放行, 旧帧由本判据逐条丢弃 —— parsed_event
        # 为交易所时间 (ns), 早于会话水位线即 SDK 回放旧帧 (R5-F1 v2 实证重放
        # 批 time max 定格)。parsed_event<=0 (无 time/脏值) 走既有回落 ts_init
        # 语义 (fail-open 不丢), 负时钟偏差由 60s 宽限吸收。isinstance 守卫:
        # spec 替身上 _session_time_floor_ms 可能是 Mock 子对象 (非 int 不滤)。
        _floor_ms = self._session_time_floor_ms
        if isinstance(_floor_ms, int) and 0 < parsed_event < _floor_ms * 1_000_000:
            self._whole_replay_dropped_ticks += 1
            _inc_metric_safe("xtdata_whole_replay_dropped_total")
            return
        ts_event = parsed_event if parsed_event > 0 else ts_init
        # BUG-XTD-101（XTD 一轮）: 本地钟落后交易所（NTP 漂移 / VM 未对时）时
        # ts_init < ts_event —— NT 1.231 构造器不拦截（2026-08-18 动态实证），
        # 但违反 NT「ts_event <= ts_init」约定且下游按 ts_init 排序的消费方错位。
        # 对齐 CTP 侧防护（adapters/ctp/quote_tick.py 的 ts_init=max 垫高）。
        if ts_init < ts_event:
            ts_init = ts_event

        # 时序审计修复 (2026-08-08, P1): 同一 instrument 的 ts_event 必须非递减。
        # 三条回绕路径此前无任何防线: ① exchange time 缺失回落本地时钟 (异源
        # 时钟混用, 漂移/回拨即乱序); ② snapshot 断连后 SDK 静默重放旧缓存帧
        # (LIVE-D10 坐实, 携带旧 exchange time); ③ _convert_batch 时间片续跑
        # (call_soon) 与下一批 call_soon_threadsafe 无批次栅栏, 大 burst 下
        # 跨批交织。回绕帧**不丢弃** (内容仍可能是最新), 仅把 ts_event 前钳到
        # 本标的已发最大值 —— NT bar 聚合器 / 策略自研聚合器 / Cache 按
        # ts_event 消费, 非单调输入会错位回填。
        _tsel = self._ts_event_last if hasattr(self, "_ts_event_last") else None
        if _tsel is None:
            _tsel = self._ts_event_last = {}
        _prev_ts = _tsel.get(_iid_str, 0)
        if ts_event < _prev_ts:
            ts_event = _prev_ts
            self._ts_event_clamped_count = (
                self._ts_event_clamped_count if hasattr(self, "_ts_event_clamped_count") else 0
            ) + 1
            if self._ts_event_clamped_count % 100 == 1:
                self._log.warning(
                    f"xtdata ts_event 回绕已钳位 #{self._ts_event_clamped_count}: "
                    f"code={code} parsed={parsed_event} clamped_to={_prev_ts} "
                    "(异源时钟混用 / SDK 重放 / 跨批交织)"
                )
        else:
            _tsel[_iid_str] = ts_event

        # e2e 延迟直方图 (2026-09-08 常态化观测): 定稿后的 ts_event 就是下游
        # 消费方拿到的"交易所时间" —— observe(ts_init - ts_event) 即本 tick
        # 到达转换出口的全链新鲜度 (交易所→QMT→SDK→队列→转换; 钳位后的重放
        # 旧帧按下游真实视角入大桶)。parsed_event<=0 (无交易所时间) 不采样,
        # 防回落本地钟的帧把 0ms 桶刷爆。实测基线见
        # docs/audit-archive/batch-20260930/全推行情真实延迟实测_20260908.md §3 (p50≈1.0s / p90≈3.0s)。
        if parsed_event > 0:
            _observe_metric_safe("xtdata_quote_e2e_latency_ms", (ts_init - ts_event) / 1e6)

        inst = None
        cache = self._cache if hasattr(self, "_cache") else None
        if cache is not None:
            with contextlib.suppress(Exception):
                inst = cache.instrument(iid)
        tick = xtdata_tick_to_nautilus_quote_tick(data, iid, ts_init, ts_event, instrument=inst)
        if tick is not None and isinstance(tick, QuoteTick) and paper_sim_inflate_l1_book():
            with contextlib.suppress(Exception):
                tick = apply_paper_sim_book_liquidity(tick, lot_size=100)
        if tick is None:
            self._filtered_tick_count += 1
            # M-03: 过滤 tick 指标 (status=filtered).
            _inc_metric_safe("xtdata_tick_total")
            # BUG-XTD-111（XTD 一轮）: L1 拒收此前与总到达混在 xtdata_tick_total,
            # 拒收风暴在面板不可区分（L2 已有 l2_*_filtered_total 专项口径）。
            _inc_metric_safe("xtdata_tick_filtered_total")
            if self._filtered_tick_count % self._filtered_tick_log_interval == 0:
                _now = time.monotonic()  # pragma: no mutate
                if (
                    _now - self._last_filtered_tick_log_time
                    >= self._filtered_tick_log_min_interval_s
                ):  # pragma: no mutate
                    self._last_filtered_tick_log_time = _now  # pragma: no mutate
                    # M-02: 走 self._log 自动带 client_id/venue, 多通道并存
                    # 时可按 client 区分 (原模块级 logger.warning 无 client 标签).
                    # 修复 (2026-08-08): bid/ask 取值改走 converter 权威
                    # ``_first_level_raw`` (list/flat 双形式) —— 旧实现只读
                    # flat key ``bidPrice[0]``, 新版全推是 list 形式, 诊断日志
                    # 恒打 0.0000 失去意义; ``_fmt_diag_price`` 防御非数值.
                    self._log.warning(
                        f"已过滤 {self._filtered_tick_count} 个无效tick "
                        f"(最新: {code}, "
                        f"bid={_fmt_diag_price(_first_level_raw(data, 'bidPrice', 'bidPrice[0]'))}, "
                        f"ask={_fmt_diag_price(_first_level_raw(data, 'askPrice', 'askPrice[0]'))})"
                    )
            return
        # M-03: 成功 tick 指标.
        _inc_metric_safe("xtdata_tick_total")
        # P1-03 / D-3: 全局兼容时钟 + per-client 实例时钟（仅成功 tick）
        # LIVE-D10: 仅 timetag 推进（或字段缺失无法判重）才计活 —— snapshot 模式
        # 断连后 SDK 逐字节静默重放旧缓存（timetag 定格），重放帧若刷新活性
        # 时钟，_stale_monitor_loop 将永远发现不了断流（真机坐实 2026-07-26）。
        _tt = data.get("timetag", data.get("time"))
        _ttm = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
        if _ttm is None:
            _ttm = self._last_tick_timetag = {}
        if _tt is None or _ttm.get(code) != _tt:
            if _tt is not None:
                _ttm[code] = _tt
            touch_last_tick()
            self._touch_instance_last_tick()

        # 真 last/turnover/open/high/low 等 NT QuoteTick 装不下的字段写
        # 进程级缓存; NautilusBridgeActor._on_quote 在 wire 走完  # pragma: no mutate
        # nt_quote_tick_to_wire 后从这里捞回来合并.
        # 第三方独立复审修复 (2026-06-17): 对齐 depth10 隔离模式, extras 提取
        # 也用独立 try/except 隔离。修前 xtdata_tick_to_extras 无隔离, 夹在
        # tick 构造(line 548)与 tick 发布(line 601-616)之间, 若抛异常会被外层
        # _convert_and_handle 捕获 → 已构造好的 tick 丢失。与 depth10 问题同根。
        try:
            extras = xtdata_tick_to_extras(data, ts_event)
        except Exception as e:
            self._log.debug(f"xtdata tick_to_extras 异常(非致命, tick 仍发布): {e}")
            _inc_metric_safe("xtdata_extras_error_total")
            extras = None
        else:
            # 入站边界审计 G8 (2026-08-16): lastPrice<=0 拒收补打点 (修前无计数).
            if extras is None:
                _inc_metric_safe("xtdata_extras_filtered_total")

        if extras:
            try:
                from my_trader_pkg.adapters.quote_extras_cache import (
                    set_extras,
                )  # pragma: no mutate

                # M1 / 方案 A: 用交易所 venue 形 ``_iid_str``（如 ``600000.SH``）
                # 作为键 —— 与 uds_connector.get_extras(str(inst)) 消费侧一致。
                # 勿改回 .XTQUANT 键（会 extras 恒 miss）。
                set_extras(_iid_str, extras)
            except Exception as e:  # 进程级缓存任何故障不能影响主链路
                # M-02: 走 self._log, 多通道并存可按 client_id 区分.
                self._log.debug(f"quote_extras_cache.set_extras 异常 ({code}): {e}")

        # GLM5 审计修复 (2026-06-17, 缺陷 3 P2): 对齐华鑫 live_data_client.py:401-406
        # 同语义路径 —— depth10 构造用独立 try/except 隔离, 失败时 depth10=None,
        # tick 仍正常发布。修前 depth10 构造无 try/except, 若抛异常会被外层
        # _convert_and_handle(line 484-498) 捕获防崩回调线程, 但已构造好的 tick
        # 未被 append/handle(line 588-603 在 depth10 构造之后) → 单条 tick 丢失。
        # 触发概率低(OrderBookDepth10 9 参数构造稳定, 见缺陷 7/8 误报核实), 但
        # 理论存在, 且华鑫路径已隔离同款, xtquant 是遗漏的同根问题。
        # D-2′ (2026-09-05) L1 半侧: L1 全推不再构建 OrderBookDepth10 —— NT 无
        # 5 档簿类型, 5 真档补位成 10+10 BookOrder 占每 tick 转换成本 ~80%
        # (实测 51.4µs/64.2µs, 报告 §S3), 且补位档无任何消费者 (NT 构造器还会
        # 再补一遍 NULL_ORDER, 桥接层又滤 price<=0)。OrderBookDepth10 唯一生产
        # 消费者是桥接 _on_book_depth → 前端深度面板: 五档改走 quote_depth_cache
        # 旁路 (bridge wire 合并回退读取), 前端显示不降级。十档构建保留给 L2
        # (权限未开挂起备用, 见 _normalize_depth_mode; 本路径恒 L1)。
        # Any 注解: 保住 L2 备用管线 (下游 depth10 append/handle 分支) 的
        # 可达性, 防 mypy 把恒 None 收窄成 unreachable (#4691 同款教训)。
        depth10: Any = None
        if not paper_sim_inflate_l1_book():
            # paper-real 语义不变: 薄五档会盖掉刚放大的 L1 簿 → 不写旁路缓存
            try:
                _bp, _bs, _ap, _asz = xtdata_l1_depth_arrays(data)
                if _bp or _ap:
                    _set_l1_depth(_iid_str, _bp, _bs, _ap, _asz)
            except Exception as e:
                self._log.debug(f"L1 五档旁路缓存写失败(非致命, tick 仍发布): {e}")
                _inc_metric_safe("xtdata_depth_bypass_error_total")
            _inc_metric_safe("xtdata_depth10_skipped_total")

        if self._subscribe_mode == "callback":
            self._batch_buffer.append(tick)
            if depth10 is not None:
                self._batch_buffer.append(depth10)
            # BUG-D2 修复: 达到 _BATCH_MAX_SIZE 时立即 flush，防止内存尖峰
            if len(self._batch_buffer) >= self._BATCH_MAX_SIZE:
                self._flush_batch()
                self._batch_scheduled = False
                return
            if not self._batch_scheduled:
                self._batch_scheduled = True
                # D-6: 批窗自首条入批时刻起算 (非调度时刻 — 上限触顶/续入不改窗)
                self._batch_deadline_mono = time.monotonic()
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    loop = None
                if loop is not None:
                    self._batch_task = loop.create_task(self._flush_batch_delayed())
                else:
                    # 无运行中事件循环（同步单测 / 非 loop 线程）: 不调度延迟 flush,
                    # 保持与 ensure_future 无 loop 时相同的有效语义(buffer 满才 flush),
                    # 同时避免 RuntimeError 崩溃. 异步生产链路(loop 线程)行为不变.
                    # 2026-10-26 L3 回归修复: #9645 曾改回 asyncio.ensure_future 尝试
                    # 调度 —— 非 loop 线程上 get_event_loop 命中无人运行的默认 loop 时,
                    # 协程永不执行且 _batch_scheduled 卡死到 buffer 满 500 才 flush,
                    # 延迟批窗整体失效; 该写法 2026-10-04 已裁决弃用, 此处恢复.
                    self._batch_task = None
        else:
            self._safe_handle_data(tick)
            # C-T3-10 (2026-09-06): tick 注册表分发已退役(生产注册方为零)。
            if depth10 is not None:
                self._safe_handle_data(depth10)

    def _batch_window_sec(self) -> float:
        """D-6: 自适应批窗 (秒).

        - 关闭 (XTQUANT_ADAPTIVE_BATCH=0) → 恒 ``_BATCH_WINDOW_SEC`` (旧行为);
        - D-1 pending 积压在途 (若该修复在场) → 0 立即排水;
        - 速率 EMA ≤50 条/s → 最小窗 5ms; ≥2000 → 100ms; 中间线性插值
          (EMA 冷启动 0 → 5ms: 高活跃开盘 ~15ms 内 2-3 次 flush 即学到;
          低活跃快照/单标场景正是要修的 100ms 白等)。
        spec 替身读类级默认得 Mock 子对象 → isinstance 数值守卫回最小窗,
        实例显式覆盖 (如测试置 0.0) 仍被尊重 (w_min 钳到 w_max)。
        """
        w_max = self._BATCH_WINDOW_SEC
        if not isinstance(w_max, (int, float)):
            return _BATCH_WINDOW_MIN_MODULE
        if w_max <= 0:
            return 0.0
        if not self._adaptive_batch_enabled:
            return w_max
        pending = self._pending_whole
        if isinstance(pending, dict) and pending:
            return 0.0
        r = self._batch_rate_ema
        if not isinstance(r, (int, float)) or r <= 0:
            return _BATCH_WINDOW_MIN_MODULE if w_max >= _BATCH_WINDOW_MIN_MODULE else w_max
        if r <= self._BATCH_RATE_LOW_HZ:
            return min(_BATCH_WINDOW_MIN_MODULE, w_max)
        if r >= self._BATCH_RATE_HIGH_HZ:
            return w_max
        frac = (r - self._BATCH_RATE_LOW_HZ) / (self._BATCH_RATE_HIGH_HZ - self._BATCH_RATE_LOW_HZ)
        return _BATCH_WINDOW_MIN_MODULE + (w_max - _BATCH_WINDOW_MIN_MODULE) * frac

    async def _flush_batch_delayed(self) -> None:
        """D-6b: 看门狗 (原 D-6 主冲刷路径降级) —— 正常流程批尾已冲刷,
        到点时缓冲为空, flush 无操作; 仅切片让步链异常拉长时兜底冲刷."""
        window = self._batch_window_sec()
        # isinstance 守卫: spec 替身上 _batch_window_sec 可能解析为 Mock 子对象
        # (未绑定真方法), 非数值 → 跳过 sleep 直接 flush (存量测试形态兼容)
        if isinstance(window, (int, float)) and window > 0:
            deadline = self._batch_deadline_mono
            if isinstance(deadline, (int, float)) and deadline > 0:
                remaining = deadline + window - time.monotonic()
            else:
                remaining = window
            if remaining > 0:
                await asyncio.sleep(remaining)
        self._flush_batch()

    def _cancel_batch_watchdog(self) -> None:
        """D-6b: 批尾冲刷后取消看门狗任务 (省一次注定无操作的唤醒).

        cancel() 本身不抛 (任务已结束时返回 False); CancelledError 只在
        任务自身的 await 点出现, 由事件循环消化。
        """
        task = self._batch_task
        if task is not None:
            task.cancel()
            self._batch_task = None

    def _flush_batch(self) -> None:
        if not self._batch_buffer:
            self._batch_scheduled = False
            return
        n_items = len(self._batch_buffer)  # D-6: EMA 采样在清空前取
        _deadline = self._batch_deadline_mono
        self._batch_deadline_mono = 0.0
        for item in self._batch_buffer:  # pragma: no mutate
            self._safe_handle_data(item)
            # C-T3-10 (2026-09-06): 批路径注册表分发同步退役(与 snapshot 分支对称)。
        self._batch_buffer.clear()
        self._batch_scheduled = False
        # D-6: 批速率 EMA 更新 (窗口自适应依据; 首样本直取, 之后 0.7/0.3 平滑)
        if isinstance(_deadline, (int, float)) and _deadline > 0:
            elapsed = time.monotonic() - _deadline
            if elapsed > 0:
                rate = n_items / elapsed
                prev = self._batch_rate_ema
                if not isinstance(prev, (int, float)) or prev <= 0:
                    self._batch_rate_ema = rate
                else:
                    self._batch_rate_ema = 0.7 * prev + 0.3 * rate

    def _safe_handle_data(self, data: Any) -> None:
        """将行情数据通过 NT 类型化路径送入 DataEngine。

        NT 1.228 的 MarketDataClient 有两条处理路径:
        - 通用 ``_handle_data(data)`` → ``process(&dyn Any)`` → **丢弃 QuoteTick/TradeTick/Bar**
        - 类型化 ``_handle_quote_ticks(tick_list)`` / ``_handle_order_book_depths(depth_list)``
          → ``process_data(Data::Quote/Depth10)`` → **正确路由到 handle_quote + bar 聚合器**

        修复前本方法只调 ``self._handle_data(data)`` (通用路径), 导致 NT bar 聚合器收不到
        quote tick → ``subscribe_bars`` 后 ``on_bar`` 永不触发.
        """
        if self._shutting_down:
            return
        try:
            # NT 1.228 正解 (三层调用链实测确认 2026-06-25):
            #   MarketDataClient._handle_data(data)
            #     → msgbus.send("DataEngine.process", data)
            #     → DataEngine.process → DataEngine._handle_data
            #     → isinstance(QuoteTick) → _handle_quote_tick → 喂 bar 聚合器.
            # QuoteTick / OrderBookDepth10 / InstrumentStatus 均由 DataEngine._handle_data
            # 按类型正确路由, 无需(也不能)逐类型分流.
            # 旧实现误用 _handle_quote_ticks([data]) / _handle_order_book_depths([data]) ——
            # 这俩在 NT 1.228 是历史"请求响应"处理器, 签名为
            # (instrument_id, ticks, correlation_id, start, end, params) 共 6 个位置参数,
            # 传单个 [data] 必抛 "takes exactly 6 positional arguments (1 given)" → 异常被吞
            # → quote 永不进聚合器 → on_bar 不触发 (NT 1.227→1.228 升级引入的回归).
            self._handle_data(data)
            self._consecutive_handle_errors = 0
        except Exception as e:
            self._consecutive_handle_errors += 1
            self._log.error(f"_handle_data 异常（已吞）: {e}")
            if self._consecutive_handle_errors >= self._CONNECT_ERROR_THRESHOLD:
                # D-4: 连续 handle 错误不再触发重连（stale 主判据负责重连）；
                # 仅 critical 日志 + soft 计数后复位，避免错误风暴叠加重连。
                self._log.error(
                    f"[CRITICAL] _handle_data 连续失败 {self._consecutive_handle_errors} 次，"
                    f"超过阈值 {self._CONNECT_ERROR_THRESHOLD}，"
                    f"不触发重连（D-4 soft）；请查 stale 监控 / 上游数据"
                )
                _inc_metric_safe("xtdata_handle_error_soft_total")
                self._consecutive_handle_errors = 0

    async def _stale_monitor_loop(self) -> None:
        """D-4: 以 per-client tick 年龄为主判据的断流重连监控。

        R3-D3: 连续重连无 tick 恢复 → 指数退避（``_stale_backoff_sec`` 委托
        ``RetryPolicy``，上下限见 ``_STALE_BACKOFF_*``），
        抑制节假日/休市日（启发式时段判定无交易日历）的全天重连风暴；
        tick 恢复（``_touch_instance_last_tick``）即复位 strikes。
        R3-D4: 「已连接但零到达」（从未收 tick）不再永久豁免 —— 交易时段内
        ``_connected_at_mono`` 超窗仍零到达按 stale 同等处理。
        """
        # 连接后先给 grace 窗口，避免启动期误触发
        await asyncio.sleep(_STALE_TIMEOUT_SEC)
        while True:
            if self._shutting_down:
                break
            await asyncio.sleep(_STALE_CHECK_SEC)
            shutting_down: bool = self._shutting_down
            if shutting_down:
                break
            now_mono = time.monotonic()
            # R3-D3: 退避窗口内跳过（连续重连未恢复 → 降频，防重连风暴）
            if now_mono < self._stale_backoff_until_mono:
                continue
            age = self._instance_last_tick_age()
            zero_arrival = False
            # 2026-09-23 阶段 1 (P0-B/P0-D): 「零到达」= 实例时钟从未动过 **且**
            # 全推供给当前不存在（从未触发 **或** 已停摆超阈）。
            # · 判哨兵而非 `age <= 0`：本平台 monotonic 粒度 15.625ms，「刚 touch
            #   完立即读 age」亦为 0.0，用 age 会把「刚收到 tick」误报为「从未收到」。
            # · 合取全推供给判据：全推回调（含回放批）**正在到达**即证供给还在推，
            #   此时实例时钟可能因「回放不计新鲜度」而恒 0 —— 旧实现据此判「从未
            #   收 tick」并强制重连，正是 2026-09-23 ~65s 周期重连环的成因。
            # · G3 审计 P1-1 修订 (2026-09-28): 原版只看 `_whole_cb_never_fired()`
            #   这一二值哨兵，「全推收到过（哪怕只有回放批）→ 之后彻底停摆」的
            #   真断流形态下：合取恒 False、age 恒 0.0 ⇒ 本循环永不重连，而
            #   `_whole_quote_monitor_loop` 刻意只告警不重连 ⇒ 断流无自愈路径
            #   （与 SPEC L4-4「真断流 ⇒ DRY 与自愈重连都触发」矛盾）。放宽为
            #   `_whole_supply_dead()`（从未触发 **或** 停摆超阈）——回放噪声环
            #   形态下回调持续到达、`_whole_cb_age_s()` 极小，不会被误判（P0-B
            #   修复保持），真停摆形态恢复自愈（有 300–600s 退避 + 时段闸限频）。
            if self._instance_never_ticked() and self._whole_supply_dead():
                # R3-D4: 从未收 tick —— whole_market 模式下订阅已在 _connect 发生，
                # 「可能尚未订阅」的豁免不成立；连接建立超窗仍零到达 ≈ 断流。
                # 终审修复 (2026-08-08 F1): 零到达判据仅在存在活跃订阅或全推
                # seq 时生效 —— 默认配置全推关闭且尚无任何单标订阅 (策略未
                # on_start / watch-list 为空) 时零到达是预期状态, 触发重连只会
                # 造成交易时段内无限重连循环 (且 hub.disconnect 会殃及共享
                # 连接的 history owner).
                # BUG-E2-101 (E 组二轮审计 2026-08-17): L2 双轨移植 (2026-08-10)
                # 漏扩 F1 闸门 —— 纯 L2 逐笔订阅 (venue_router failover 迁
                # INTERNAL LAST bar 只订 trade tick) 场景零到达被闸门挡死,
                # 断流永不自愈且无告警。L2 订阅表同样计入"有订阅"判据。
                # AUD-E2-501 (PR #3543 独立复审 2026-08-17): 重订失败分支漏判据
                # —— 纯 L2 场景断流→重连成功但 L2 重订失败时三张订阅表全空,
                # 仅 _pending_resubscribe 残留登记, 闸门重新挡死 → 仍是断流
                # 永不自愈 (E2-101 目标场景的残留分支)。pending 非空 = 用户仍
                # 期望订阅在等恢复, 零到达不是预期状态。pending 只在订阅丢失/
                # 恢复失败时被填、订阅成功即清, 不会造成"无订阅空转重连"。
                _l2_subs = self._l2_subscriptions if hasattr(self, "_l2_subscriptions") else None
                _has_subscription = (
                    bool(self._xt_subscriptions)
                    or (self._whole_market_seq is not None)
                    or bool(_l2_subs)
                    or bool(
                        self._pending_resubscribe if hasattr(self, "_pending_resubscribe") else None
                    )
                )
                if not _has_subscription:
                    continue
                if (
                    self._connected_at_mono > 0.0
                    and now_mono - self._connected_at_mono >= _STALE_TIMEOUT_SEC
                ):
                    zero_arrival = True
                else:
                    continue
            # 非交易时段跳过；时段判定失败则 fail-closed 跳过重连
            # R3-D3: 时段判定用本地工具函数，断开对 ai_tools 私有函数的跨层依赖
            try:
                # P2 (pre-release audit 2026-08-08): 会话判定锚定 CN 时区 ——
                # datetime.now() 取进程本地时区, UTC 容器/云主机部署时北京
                # 09:30 (UTC 01:30) 会被判成"非交易时段" → stale 断流在真实
                # 交易时段永不触发自愈重连。tz_utils 不可用时回退本地时区
                # (与 xtdata_history._today_key 同口径)。
                try:
                    from my_trader_pkg.common.tz_utils import now_cn as _now_cn

                    _now = _now_cn()
                except Exception:
                    # tz_utils 不可用时的显式降级路径: 仍取本地墙钟但补 aware
                    # (astimezone() 不换算小时/分钟, 与降级前的 naive 本地时区同值;
                    #  主路径 now_cn() 本就是 aware, 两条路对齐口径)。DTZ005 清债:
                    # 原以 noqa 豁免, 撞质量棘轮 python_noqa 天花板, 改为真修。
                    _now = _project_now_cn()
                # BUG-XTD-103（XTD 一轮）: 9:15-9:30 竞价窗此前判非交易 → stale
                # 监控整窗跳过。夜间断流延续到竞价窗（本项目 v6/v7 策略 9:24:57
                # 竞价决策窗口）时拿不到数据且无法自愈，只能等 9:30 开盘。竞价窗
                # 纳入侦测：9:15-9:25 竞价帧在流；9:25-9:30 撮合间隙零到达可能
                # 触发重连 —— 由既有指数退避限频，且保证 9:30 开盘时连接就绪。
                #
                # 二轮盲审 P3（2026-09-29）: 判据**不再内联复写**，改调共享函数
                # ``_whole_quote_session_actionable`` —— 此前本处与
                # ``_whole_quote_status_fields`` 各持一份「哪些时段算 actionable」
                # 的同语义实现（第三份内联副本），任一处调参会静默分叉：面板报异常
                # 而重连闸放行（或反之）。语义等价：本处 ``continue`` ↔ 该函数
                # ``return False``（含 fail-closed：判定异常即不可 actionable）。
                #
                # 2026-09-29 窗口维度: 闸门升级为 ``quote_supply_actionable``
                # （活跃窗口 ∧ 交易时段）—— 窗口外是**主动退订休眠**，此时按 60s
                # stale 阈触发重连属误判（且 disconnect 是 09-29 现场 SDK 原生断言
                # 弹窗的诱因），必须同源拦下。
                if not quote_supply_actionable(_quote_window_spec_of(self), _now):
                    continue
            except Exception:
                logger.debug("交易时段判定失败按跳过本轮: %r", zero_arrival, exc_info=True)
                continue
            if not zero_arrival and age < _STALE_TIMEOUT_SEC:
                continue
            if self._reconnect_task is not None and not self._reconnect_task.done():
                continue
            # R3-D3: 触发即升 strikes 并进入指数退避；tick 恢复才复位
            self._stale_reconnect_strikes += 1
            backoff = _stale_backoff_sec(self._stale_reconnect_strikes)
            self._stale_backoff_until_mono = now_mono + backoff
            if zero_arrival:
                # G3 审计 P1-1 (2026-09-28): 区分两种零到达形态 —— 「从未收到过
                # 全推回调」与「收到过但已停摆」（后者是本审计恢复的自愈路径）。
                if self._whole_cb_never_fired():
                    reason = (
                        f"连接后 {now_mono - self._connected_at_mono:.1f}s 零到达（从未收 tick）"
                    )
                else:
                    reason = (
                        f"连接后 {now_mono - self._connected_at_mono:.1f}s 实例零到达"
                        f"（全推回调停摆 {self._whole_cb_age_s():.1f}s 超阈"
                        f" {_WHOLE_DRY_TIMEOUT_SEC:.0f}s）"
                    )
            else:
                reason = f"距上次 tick {age:.1f}s"
            self._log.error(
                f"[CRITICAL] xtdata stale: {reason} 超阈 {_STALE_TIMEOUT_SEC}s，"
                f"触发重连 (第 {self._stale_reconnect_strikes} 次, 退避 {backoff:.0f}s)"
            )
            with contextlib.suppress(RuntimeError):
                self._reconnect_task = asyncio.ensure_future(self._disconnect_and_reconnect())

    async def _whole_quote_monitor_loop(self) -> None:
        """P0-A: 全推供数**独立**判活监控 —— **只告警，绝不重连**。

        为什么不重连：重连权归 `_stale_monitor_loop` **单点**。两个循环各自触发
        重连会在真断流时叠加成重连风暴（SPEC §9 风险表）；且全推停摆多与 SDK 侧
        供给态有关，盲目重连正是 2026-09-23 那 31 次噪声重连的来源。
        """
        await asyncio.sleep(_STALE_TIMEOUT_SEC)
        while True:
            # ⚠ 首次判活**必须经局部量**（不要"化简"成直接读 self._shutting_down）：
            # `self._shutting_down` 有 `bool` 注解（见 __init__），mypy 的
            # `--warn-unreachable` 在 `if self._shutting_down: break` 之后会把该**成员
            # 表达式**收窄成 `Literal[False]`，且收窄**跨 `await` 不失效** ⇒ 下面
            # sleep 之后那处**运行期必须保留**的二次判活会被误报 unreachable
            # （2026-09-25 L3 轮实测：`xtdata_client.py:2815 Statement is unreachable`）。
            # 二次判活是必要防线、不是冗余：置位最常发生在 sleep 窗口内，去掉它是
            # 以"消红"之名拆掉关停守卫。经局部量做首次判定即让收窄只落在局部量上，
            # 两处判定都真跑，运行期语义零变化（钉子:
            # tests/test_whole_quote_liveness_gate.py::test_whole_quote_monitor_loop_*）。
            already_shutting_down = self._shutting_down
            if already_shutting_down:
                break
            await asyncio.sleep(_STALE_CHECK_SEC)
            if self._shutting_down:
                break
            with contextlib.suppress(Exception):
                self._check_whole_quote_dry()

    def _check_whole_quote_dry(self, *, now_mono: float | None = None) -> bool:
        """单轮判定；返回**本轮是否新发出告警**（供单测断言）。

        交易时段外不告警（休市零回调是预期态）；时段判定失败 fail-closed 不告警，
        防止无交易日历场景下退化成全天告警风暴。

        2026-09-29 盲审 P2：时段策略已抽到 ``_whole_quote_session_actionable``，
        与状态面新增的 ``whole_quote_in_session`` **共用同一函数** —— 消灭「面板报异常
        而告警不发」的口径分叉（行为与抽取前逐字等价）。

        2026-09-29 追加窗口维度：闸门改由 ``quote_supply_actionable`` 承担
        （= 活跃窗口 ∧ 交易时段）。窗口外是**主动退订休眠**，零回调是设计态 ——
        不据此告警，也不据此重连。
        """
        health = whole_quote_health(self, now_mono=now_mono)
        if health.state != "DRY":
            return False
        if not quote_supply_actionable(_quote_window_spec_of(self)):
            return False
        now = time.monotonic() if now_mono is None else now_mono
        _last_alert = (
            self._whole_dry_alerted_at_mono if hasattr(self, "_whole_dry_alerted_at_mono") else 0.0
        )
        if now - _last_alert < _WHOLE_DRY_ALERT_COOLDOWN_SEC:
            return False
        self._whole_dry_alerted_at_mono = now
        _inc_metric_safe("xtdata_whole_dry_total")
        self._log.error(f"[CRITICAL] 全推行情干旱: {health.reason}")
        _send_whole_dry_alert(health.reason, age_s=health.last_cb_age_s)
        return True

    # -- 行情活跃窗口：窗口外降载休眠（2026-09-29 用户裁决） --------------------
    def _ensure_stale_monitor(self) -> None:
        """启动 per-client stale 监控（已存在则复用，防叠加 —— 与 ``_connect`` 同纪律）。"""
        prev = self._stale_task if hasattr(self, "_stale_task") else None
        if prev is not None and not prev.done():
            return
        self._stale_task = asyncio.ensure_future(self._stale_monitor_loop())

    async def _enter_quote_idle(self) -> None:
        """进入窗口外休眠：**退订全推** + 停 stale 重连闸（**不断连接**）。

        为什么不断连接：``xtdata.disconnect()`` 会撕掉共享连接，并在 SDK 原生侧
        制造空指针窗口（2026-09-29 现场 = datacenter.pyd 的 ``px != 0`` 断言弹窗）
        —— 而窗口外只需「不再被推」这一件事，退订整推即达成：连接、策略状态与
        Sandbox 持仓/资金原样保留，次日窗口内可直接用真实行情做 T+1 卖出撮合。
        """
        self._quote_idle = True
        # 休眠转场使在途订阅失效，不能由随后一次唤醒抹掉这次退订意图。
        self._quote_idle_epoch = vars(self).get("_quote_idle_epoch", 0) + 1
        stale = self._stale_task if hasattr(self, "_stale_task") else None
        if stale is not None and not stale.done():
            stale.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stale
        self._stale_task = None
        seq = self._whole_market_seq
        self._whole_market_seq = None  # pragma: no mutate
        if seq is not None:
            self._whole_subscribe_orphan_seq = seq
            # 退订失败**不得静默**（2026-09-30 24h 审计 P1）：全推是会话级订阅
            # （P-20260929-unsubapi：SDK 无 unsubscribe_whole_quote），本退订的
            # 有效性未真连验证 —— 失败时 idle=True 谎报降载、stale 闸已停，若
            # 不可观测则「窗口外仍被全推 + 跨日重订叠加」全程无人知晓。
            # 退订 RPC 必须**有界**（2026-09-30 审计 R3 F3）：本方法被 _connect
            # 重连关键路径直调（连接期按事实对齐进 idle），SDK RPC 挂死时裸 await
            # 会把重连通道整条挂死（同型教训 XTAUD-D-01：订阅侧 :1238 早已
            # wait_for+shield）。shield 防 wait_for 超时取消包装 future（迟到
            # 完成仍交给 SDK 侧消化，不留悬挂 executor 线程写已取消 future）。
            _unsub_fut = self._loop.run_in_executor(None, xtdata.unsubscribe_quote, seq)
            _timeout = vars(self).get("_connect_timeout_sec")
            if not isinstance(_timeout, (int, float)):
                _timeout = 10.0
            try:
                await asyncio.wait_for(asyncio.shield(_unsub_fut), timeout=float(_timeout) + 5.0)
                self._idle_unsub_fail_count = 0
                if vars(self).get("_whole_subscribe_orphan_seq") == seq:
                    self._whole_subscribe_orphan_seq = None
            except TimeoutError:
                self._idle_unsub_fail_count += 1
                self._log.warning(
                    "行情活跃窗口退订全推超时 (seq=%s, >%.0fs, 连续第 %d 次) —— "
                    "按退订失败处理并放弃等待（连接保持，休眠照常进入）；降载可能未生效"
                    "（全推为会话级订阅，退订有效性依赖 SDK），窗口外若仍被推送请人工核查",
                    seq,
                    float(_timeout) + 5.0,
                    self._idle_unsub_fail_count,
                )
            except Exception as exc:
                self._idle_unsub_fail_count += 1
                self._log.warning(
                    "行情活跃窗口退订全推失败 (seq=%s, 连续第 %d 次): %s —— "
                    "降载可能未生效（全推为会话级订阅，退订有效性依赖 SDK），"
                    "窗口外若仍被推送请人工核查",
                    seq,
                    self._idle_unsub_fail_count,
                    exc,
                )
        self._log.info(
            f"行情活跃窗口外：退订全推进入降载休眠 (窗口={_quote_window_spec_of(self)}, "
            f"seq={seq})；进程常驻、Sandbox 持仓保留"
        )

    async def _leave_quote_idle(self) -> None:
        """窗口内唤醒：重订全推 + 复位供数时钟 + 恢复 stale 监控。"""
        self._quote_idle = False
        # 休眠期零回调是设计态：唤醒先把两个时钟归零（与 _connect 同点语义），
        # 否则 age 会带着整夜的时长进入第一个判活周期 ⇒ 立即误判 DRY/stale。
        _whole_lock = self._whole_cb_lock if hasattr(self, "_whole_cb_lock") else None
        if _whole_lock is not None:
            with _whole_lock:
                self._whole_cb_mono = 0.0
        _tick_lock = self._last_tick_lock if hasattr(self, "_last_tick_lock") else None
        if _tick_lock is not None:
            with _tick_lock:
                self._last_tick_mono = 0.0
        self._connected_at_mono = time.monotonic()
        self._ensure_stale_monitor()
        if self._whole_market_enabled and self._whole_markets:
            try:
                await _subscribe_whole_market_bounded(self)
                self._whole_market_failed = False
            except Exception as e:
                self._whole_market_failed = True
                # 重订失败即退回休眠态 ⇒ 窗口循环下个周期（_QUOTE_WINDOW_CHECK_SEC）
                # 会再走一次唤醒重试：窗口内订阅必须成功，静默无行情比多试几次危险。
                self._quote_idle = True
                # P2-3（独立审计 2026-09-29）：失败此前只有 log.error —— seq=None 时健康度
                # 落 DISABLED 而告警只对 DRY 生效 ⇒ **窗口内完全无行情是静默的**。补计数
                # 供状态面/运维量化（面板读 whole_quote_resub_fail_count）。
                self._quote_resub_fail_count += 1
                _inc_metric_safe("xtdata_whole_resub_fail_total")
                self._log.error(
                    f"行情活跃窗口内重订全推失败 (第 {self._quote_resub_fail_count} 次, "
                    f"下周期重试): {e}"
                )
            else:
                self._log.info(
                    f"行情活跃窗口内：恢复全推订阅 (窗口={_quote_window_spec_of(self)}, "
                    f"seq={self._whole_market_seq})"
                )
        else:
            # P2-6（独立审计 2026-09-29）：全推未启用/无市场时没有可重订的通道 ——
            # 不得置醒并宣称「已恢复全推订阅」（那是无重试、无告警的静默无行情）。
            self._quote_idle = False
            self._log.warning("行情活跃窗口内但全推未启用/无市场：无可重订通道，窗口休眠不适用")

    async def _quote_window_loop(self) -> None:
        """窗口边界状态机：离开窗口退订、进入窗口重订（未配置窗口直接返回）。

        判据失败 **fail-open**（宁可不降载，也不静默断流）：与
        ``quote_supply_actionable`` 的非法配置回退同一取向。
        """
        if parse_quote_active_window(_quote_window_spec_of(self)) is None:
            return
        if not quote_window_sane(_quote_window_spec_of(self)):
            self._log.warning(
                f"行情活跃窗口语义不合理，状态机不启动 (退回恒活跃, 窗口="
                f"{_quote_window_spec_of(self)})"
            )
            return
        while True:
            if self._shutting_down:
                break
            try:
                active = quote_supply_actionable(_quote_window_spec_of(self))
            except Exception:
                active = True
            try:
                _idle = self._quote_idle if hasattr(self, "_quote_idle") else False
                # P1 修复（独立审计 2026-09-29）：判据从「标志」改为**事实**驱动 ——
                # 只要窗口外还挂着 seq（如 `_connect` 重订落地在退订之后），无论
                # `_quote_idle` 为何都必须再退一次，否则窗口外整夜仍被推。
                _seq = self._whole_market_seq if hasattr(self, "_whole_market_seq") else None
                if not active and (not _idle or _seq is not None):
                    await self._enter_quote_idle()
                elif active and _idle:
                    await self._leave_quote_idle()
            except Exception as e:
                self._log.warning(f"行情活跃窗口切换失败 (active={active}): {e}")
            await asyncio.sleep(_QUOTE_WINDOW_CHECK_SEC)

    async def _reconnect_bigqmt_data(self) -> None:
        """独立重建 BigQMT DataPort，并恢复已有订阅意图。"""
        port = self._data_port
        if port is None:
            return
        with self._sub_lock:
            codes = tuple(code for code, count in self._sub_refcount.items() if count > 0)
        required = tuple(getattr(self._config, "required_capabilities", ()) or ())
        try:
            await self._stop_bigqmt_polling()
            await self._loop.run_in_executor(None, port.disconnect)
            await asyncio.wait_for(
                self._loop.run_in_executor(
                    None,
                    lambda: port.connect(required_capabilities=required),
                ),
                timeout=self._connect_timeout_sec + 5.0,
            )
            reset = getattr(port, "reset_subscription_state", None)
            if callable(reset):
                reset()
            for code in codes:
                subscription = await self._loop.run_in_executor(
                    None, lambda code=code: port.subscribe_quote((code,))
                )
                self._bigqmt_subscriptions[code] = str(subscription.subscription_id)
                self._xt_subscriptions.add(code)
            complete = getattr(port, "complete_recovery", None)
            if callable(complete):
                complete()
            self._start_bigqmt_polling()
            self._connected_at_mono = time.monotonic()
            self._last_tick_mono = 0.0
            self._subscriptions_lost = False
            self._log.info(f"BigQMT DataPort 重连与订阅恢复完成 ({len(codes)} 个标的)")
        except Exception as exc:
            mark_error = getattr(getattr(port, "health", None), "mark_error", None)
            if callable(mark_error):
                mark_error(exc)
            self._subscriptions_lost = True
            self._log.error(f"BigQMT DataPort 重连失败：{exc}")

    async def _disconnect_and_reconnect(self) -> None:
        """D-4 stale / 运维触发的轻量断线重连。

        轻量版重连：停 snapshot/stale loop → 退订 → hub 断开 → 重连 → **恢复单标订阅**。
        不设 _shutting_down=True（那是完全关闭），只做连接重置。

        审计修复(2026-06-11):旧实现退订后既不重订阅也不设丢失标志 →
        行情静默断流且 UI/状态 API 无任何信号;且不先停 snapshot loop,
        _connect 会再叠一个永不退出的轮询 task → tick 倍增。
        """
        if self._data_port is not None:
            # BigQMT-only 不得进入下方任何 xtdata/connection_hub 退订路径。
            await self._reconnect_bigqmt_data()
            return

        self._log.info("xtdata _disconnect_and_reconnect: 开始重连...")
        # 终审修复 (2026-08-08 F2): 升会话代次 —— 在途的 _convert_batch 切片
        # 续跑 (call_soon 排队, 不受 _batch_task.cancel 约束) 见代次变化即丢弃,
        # 堵住 B-02 修复在切片续跑路径上的回归窗口. hasattr 三元直读兜底兼容未设
        # 该属性的忠实测试替身 (跳过失活而非报错).
        _gen_now = self._session_gen if hasattr(self, "_session_gen") else None
        if isinstance(_gen_now, int):
            self._session_gen = _gen_now + 1
        # D-1: 升代次即清 pending (旧会话合并帧不得混入新会话首 drain)
        self._clear_pending_whole()
        # D-4: 重连窗口内先停 stale，避免叠加触发；_connect 成功后会再启
        if self._stale_task is not None:
            self._stale_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._stale_task
            self._stale_task = None
        # 先停 snapshot loop:_connect 在 snapshot 模式会再启动一个,不先停会叠加
        if self._snapshot_task is not None:
            self._snapshot_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._snapshot_task
            self._snapshot_task = None

        # xtq-通道审计修复 (2026-06-17, 候选 1 行情侧 P2): 复位 _batch_scheduled = False,
        # 与 _disconnect 同语义, 防止重连后第一条 tick 跳过 _flush_batch_delayed 调度.
        if self._batch_task is not None:
            self._batch_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._batch_task
            self._batch_task = None
        self._batch_scheduled = False
        # B-02 行情侧修复 (xtquant 通道审计 2026-06-18): 清空 _batch_buffer,
        # 与 _disconnect line 385 同语义. 旧实现只清 _batch_task/_batch_scheduled,
        # 不清 _batch_buffer → 重连后第一条 tick append 到旧 buffer → 陈旧 tick
        # 混入新 session 的 batch → 风控 guard 拿到断线前的陈旧价格 → 价格保护失效.
        self._batch_buffer.clear()
        with self._sub_lock:
            lost_seqs = dict(self._sub_seqs)
            prev_codes = set(self._xt_subscriptions)
            prev_refcounts = dict(self._sub_refcount)
            # 清表前把订阅计数转入丢失计数表：重连窗口内与重连失败后的退订在此配平
            # （减到 0 才清 pending / 移出白名单），恢复循环按剩余计数恢复 —— 窗口内已
            # 全部退订的不再重订，免留无属主订阅（2026-12-04 复审 P2/P3-1）。_connect
            # 尾部整刷白名单 / D-12c 池码表时，待恢复的只看行情标的经此表仍按 cache 入册。
            lost_refcounts = XtQuantLiveDataClient._get_lost_refcounts(self)
            for _code in prev_codes:
                lost_refcounts[_code] = lost_refcounts.get(_code, 0) + prev_refcounts.get(_code, 1)
            self._xt_subscriptions.clear()
            self._sub_seqs.clear()
            self._sub_refcount.clear()
            # Level2 逐笔（2026-08-10 移植）: 同 L1 语义 —— 记录 prev 供重连恢复,
            # 清表 + 退订 SDK seq。hasattr 三元直读兼容测试替身（缺表时 prev 为空,
            # 后续恢复循环自然空转, 不影响 L1 语义）。
            l2_subs = self._l2_subscriptions if hasattr(self, "_l2_subscriptions") else None
            prev_l2 = set(l2_subs) if l2_subs is not None else set()
            l2_ref = self._l2_sub_refcount if hasattr(self, "_l2_sub_refcount") else None
            prev_l2_refcounts = dict(l2_ref) if l2_ref is not None else {}
            l2_seqs = self._l2_sub_seqs if hasattr(self, "_l2_sub_seqs") else None
            lost_l2_seqs = dict(l2_seqs) if l2_seqs is not None else {}
            if l2_subs is not None:
                l2_subs.clear()
            if l2_seqs is not None:
                l2_seqs.clear()
            if l2_ref is not None:
                l2_ref.clear()
            l2_inf = self._l2_sub_inflight if hasattr(self, "_l2_sub_inflight") else None
            if l2_inf is not None:
                l2_inf.clear()
            # ND-4 同根: L2 merge 标记随会话一并作废
            l2_merged = (
                self._l2_inflight_recovery_merged
                if hasattr(self, "_l2_inflight_recovery_merged")
                else None
            )
            if l2_merged is not None:
                l2_merged.clear()
            # ND-5: 在途占位一并清除 —— SDK subscribe 永久挂起时占位残留会把同
            # code 重试永久挡在「已有订阅者（含在途），跳过」分支（静默断流）;
            # 挂起调用迟到完成由成功分支 dedup 守卫退订, 不会泄漏。
            self._get_sub_inflight().clear()
            # ND-4: 上一轮恢复的 merge 标记一并作废（对应历史计数已随上表清空,
            # 新轮 merge 会按 prev_refcounts 重新记录）。
            self._get_inflight_recovery_merged().clear()
            # LIVE-D10: timetag 活性表随会话重置一并清空 —— 新 session 首帧
            # （即便 SDK 重放旧 timetag）必须重新计活，而非被判「重放」漏计。
            _ttm = self._last_tick_timetag if hasattr(self, "_last_tick_timetag") else None
            if _ttm is not None:
                _ttm.clear()
        for _code, seq in lost_seqs.items():
            try:
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
            except Exception:
                self._log.warning(f"xtdata unsubscribe_quote 失败 seq={seq} code={_code}")
        for _key, seq in lost_l2_seqs.items():
            try:
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, seq
                )  # xt-pattern: XP-016
            except Exception:
                self._log.warning(f"xtdata L2 unsubscribe_quote 失败 seq={seq} key={_key}")
        if self._whole_market_seq is not None:
            try:
                await self._loop.run_in_executor(
                    None, xtdata.unsubscribe_quote, self._whole_market_seq
                )
            except Exception:
                self._log.warning(
                    f"xtdata unsubscribe_quote 全市场失败 seq={self._whole_market_seq}"
                )
            self._whole_market_seq = None
        # R5-F1 v2: 计活表随会话重置 —— 旧会话定格 max 残留会把新会话
        # 恢复后的首个推进批吞掉 (max 判据需干净基线), 且「从未收 tick」
        # 误判链要求每会话独立计龄。与 _disconnect 清 _last_tick_timetag
        # 同语义; 无条件清 (seq 为 None 时旧表同样作废)。
        _cb_ttm = self._whole_cb_timetag
        if isinstance(_cb_ttm, dict):
            _cb_ttm.clear()

        # A-2: 中段断连走 hub，再由 _connect → _do_local_connect → hub.ensure_connected
        # R3-D6: 重连路径保留 data_client owner 登记（随即重连），仅广播 + 真断连；
        # 他方 owner 登记同样保留，由 listener 清本地「已连」假象后按需 ensure。
        def _hub_disconnect_for_reconnect() -> None:
            from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

            get_hub().disconnect(reason="data_client_reconnect")

        try:
            await self._loop.run_in_executor(
                None, _hub_disconnect_for_reconnect
            )  # xt-pattern: XP-016
        except Exception as e:
            self._log.warning(f"xtdata hub.disconnect 异常: {e}")
        # 重连（_do_local_connect 内 hub.ensure_connected）
        try:
            await self._connect()
        except Exception as e:
            self._log.error(f"xtdata _disconnect_and_reconnect: 重连失败: {e}")
            # xtq-通道审计修复 (2026-06-20, 候选 2 行情侧 P2): 重连失败时若全推曾启用,
            # 必须置 _whole_market_failed=True. _connect 在 _do_local_connect 抛异常时
            # (line 187-190) 根本到不了全推订阅分支 (line 199-208), _whole_market_failed
            # 不被触碰而保留旧值 False; 而 _whole_market_seq 已在上方置 None → 全推实已
            # 断流, 但 get_subscription_status() 仍报 whole_market_failed=False → Web
            # Monitor / failover 据此误判通道健康. 全推-only 场景 (prev_codes 空) 更严重:
            # 连 _subscriptions_lost 也不置位, 状态字段全绿而全推下线.
            if self._whole_market_enabled:
                self._whole_market_failed = True
            # 对齐 _disconnect 语义:把订阅丢失暴露给状态 API / Web Monitor
            if prev_codes:
                # BUG-E2-104 (E 组二轮审计 2026-08-17): P3-2 的非破坏语义同样
                # 适用于失败分支 —— 覆盖赋值会抹掉上一轮恢复失败登记
                # (pending 少报 → 按状态补订时漏标的行情静默缺失)。
                pending = (
                    self._pending_resubscribe if hasattr(self, "_pending_resubscribe") else None
                )
                # 重连窗口内已全部退订的码（丢失计数已归零）不再登记待恢复。
                still_lost = XtQuantLiveDataClient._get_lost_refcounts(self)
                lost_codes = {c for c in prev_codes if still_lost.get(c, 0) > 0}
                if pending is None:
                    self._pending_resubscribe = lost_codes
                else:
                    pending.update(lost_codes)
                self._subscriptions_lost = True
            # 行情侧审计 P1-1 修复 (2026-07-26): 重连失败 ≠ 放弃重连——
            # 重挂 stale 监控,让既有退避节奏继续尝试。此前此处直接 return,
            # _stale_task 恒 None:断流进入「永断 + 无告警升级」死态,
            # 只能重启 engine(审计坐实: cancel 监控→失败→不重挂→_stale_task
            # 仅在 _connect 成功才重建,失败路径无任何恢复点)。
            if self._stale_task is None and not (
                self._shutting_down if hasattr(self, "_shutting_down") else False
            ):
                self._stale_task = asyncio.ensure_future(self._stale_monitor_loop())
            # 丢失计数保留在 _lost_refcounts：此后退订照常配平，白名单兜底同样认它。
            return
        # 重连成功:恢复单标订阅(保留原 refcount,后续 unsubscribe 才能正确配平)
        failed: list[str] = []
        # XA-G5-01 (适配层审计 20260915): 意图登记分支必须镜像用户订阅路径的
        # 两处防护 —— ① D-12c 池码表外的标的全推不覆盖(子集全推只推传入码表,
        # 官方 xtdata.md:303-306), 必须回落逐标的 SDK 重订阅; ② 意图登记须同步
        # `_add_whole_filter_code` 补白名单 —— `_connect` 尾部
        # `_refresh_whole_filter_set` 在订阅表已清空时拍快照, 此处恢复的 code
        # 不补白名单则 `_convert_batch` 把它的 tick 全部过滤丢弃(静默断流,
        # 退订单订也走「已有订阅者」早退分支修不好)。
        _pool_codes = self._whole_pool_codes
        for code in sorted(prev_codes):
            # 取走该码的剩余丢失计数作为历史计数：窗口内已全部退订的（<= 0）不再恢复。
            with self._sub_lock:
                hist = XtQuantLiveDataClient._get_lost_refcounts(self).pop(code, 0)
            if hist <= 0:
                continue
            # P-20260827-04: 全推供数 —— _connect 已重建全推订阅 (判定内含
            # seq 有效性), 重连后无需逐标的 SDK 重订阅, 仅恢复意图记账,
            # refcount 按「当前 + 历史」叠加配平, unsubscribe 才能正确退订.
            # 判定权威 = 模块级 ``_whole_quote_active``.
            _outside_pool = _pool_codes is not None and code not in _pool_codes
            if _whole_quote_active(self) and not _outside_pool:
                with self._sub_lock:
                    self._xt_subscriptions.add(code)
                    self._sub_refcount[code] = self._sub_refcount.get(code, 0) + hist
                self._add_whole_filter_code(code)
                continue
            with self._sub_lock:
                inflight = self._get_sub_inflight()
                # R3-D1: 在途占位对重连可见 —— 重连窗口内 NT 新订阅（含 SDK 在途）
                # 的同 code 不再触发第二次 SDK 订阅，只并回历史 refcount。
                if code in self._xt_subscriptions or code in inflight:
                    # 重连窗口内 NT 又订阅了该标的:并回历史 refcount,不重复向 SDK 订阅
                    self._sub_refcount[code] = self._sub_refcount.get(code, 1) + hist
                    # ND-4: 记录并入的历史计数 —— 在途用户订阅 SDK 失败回滚时
                    # 只撤投机增量, 历史计数保留并补登丢失上报
                    # （见 _rollback_failed_subscribe_locked）。
                    self._get_inflight_recovery_merged()[code] = hist
                    continue
                # R3-D1: 锁内占位后再放锁调 SDK —— 用户订阅路径可见在途态
                inflight.add(code)
            try:
                # D-1: 重连重订阅同样下 executor（本协程内逐标的，避免串行冻 loop）
                # XA-G5-02: 有界化 —— 恢复循环挂起会卡死整轮恢复(无自愈)。
                seq = await self._subscribe_quote_rpc_bounded(code)
            except Exception as e:
                with self._sub_lock:
                    self._get_sub_inflight().discard(code)
                    # 恢复失败：历史计数放回丢失表，后续退订照常配平（同重连失败分支）
                    _lost = XtQuantLiveDataClient._get_lost_refcounts(self)
                    _lost[code] = _lost.get(code, 0) + hist
                failed.append(code)
                self._log.error(f"xtdata 重连后重订阅 {code} 失败: {e}")
                continue
            # D-2: 重连恢复同样检 seq=-1，避免假成功后永不重试
            if seq is None or int(seq) < 0:
                with self._sub_lock:
                    self._get_sub_inflight().discard(code)
                    _lost = XtQuantLiveDataClient._get_lost_refcounts(self)
                    _lost[code] = _lost.get(code, 0) + hist
                failed.append(code)
                self._log.error(f"xtdata 重连后重订阅 {code} 失败: seq={seq}")
                continue
            with self._sub_lock:
                self._get_sub_inflight().discard(code)
                self._sub_seqs[code] = seq
                self._xt_subscriptions.add(code)
                # R3-D1: 在途窗口内新到的用户订阅计数已并入（get(code,0)），
                # 历史 refcount 叠加而非覆盖，unsubscribe 才能正确配平。
                self._sub_refcount[code] = self._sub_refcount.get(code, 0) + hist
        # Level2 逐笔恢复（2026-08-10 移植）: 与 L1 同构 —— 逐 (code, period)
        # 重订阅并按「当前 + 历史」叠加 refcount（unsubscribe 才能正确配平）。
        l2_failed: list[tuple[str, str]] = []
        for key in sorted(prev_l2):
            code, period = key
            with self._sub_lock:
                if key in self._l2_subscriptions or key in self._l2_sub_inflight:
                    # R3-D1 同根: 重连窗口内 NT 又订阅了该 (code, period):
                    # 并回历史 refcount, 不重复向 SDK 订阅
                    self._l2_sub_refcount[key] = self._l2_sub_refcount.get(
                        key, 0
                    ) + prev_l2_refcounts.get(key, 1)
                    # ND-4 同根: 记录并入的历史计数 —— 在途订阅 SDK 失败回滚时
                    # 只撤投机增量, 历史计数保留并补登丢失上报
                    # （见 _rollback_failed_l2_subscribe_locked）。
                    self._get_l2_inflight_recovery_merged()[key] = prev_l2_refcounts.get(key, 1)
                    continue
                # R3-D1 同根: 锁内占位后再放锁调 SDK（占位不写 refcount,
                # 与 L1 语义一致 —— 完成后统一按「当前+历史」叠加）
                self._l2_sub_inflight.add(key)
            try:
                # D-1: 重连重订阅同样下 executor
                seq = await self._loop.run_in_executor(
                    None,
                    lambda c=code, p=period: xtdata.subscribe_quote(
                        c,
                        period=p,
                        count=1,
                        callback=self._on_xtquant_l2_tick(p),
                    ),
                )
            except Exception as e:
                with self._sub_lock:
                    self._rollback_failed_l2_subscribe_locked(key)
                l2_failed.append(key)
                self._log.error(f"xtdata 重连后 L2 重订阅 {key} 失败: {e}")
                continue
            # D-2: 重连恢复同样检 seq=-1
            if seq is None or int(seq) < 0:
                with self._sub_lock:
                    self._rollback_failed_l2_subscribe_locked(key)
                l2_failed.append(key)
                self._log.error(f"xtdata 重连后 L2 重订阅 {key} 失败: seq={seq}")
                continue
            with self._sub_lock:
                self._l2_sub_inflight.discard(key)
                # ND-4 同根: 成功即消费 merge 标记（本真实 SDK 订阅已背书历史计数）
                self._get_l2_inflight_recovery_merged().pop(key, None)
                self._l2_sub_seqs[key] = seq
                self._l2_subscriptions.add(key)
                # R3-D1 同根: 在途窗口内新到的用户订阅计数已并入（get(key,0)），
                # 历史 refcount 叠加而非覆盖/取较大者, unsubscribe 才能正确配平。
                self._l2_sub_refcount[key] = self._l2_sub_refcount.get(
                    key, 0
                ) + prev_l2_refcounts.get(key, 1)
        if failed or l2_failed:
            # 部分恢复失败:不静默,走与 _disconnect 相同的丢失上报通道。
            # P3-2（独立审计 2026-08-10）: 用 update 而非覆盖赋值 —— 恢复窗口内并发
            # 订阅失败经 _rollback_failed_*_subscribe_locked 补登的 code 不能被抹掉,
            # 否则 Web Monitor 看不到「订阅丢失」, 用户不会重订阅, 数据持续缺失。
            all_failed = set(failed) | {k[0] for k in l2_failed}
            self._pending_resubscribe.update(all_failed)
            self._subscriptions_lost = True
            self._log.warning(
                f"xtdata 重连后 {len(all_failed)} 个订阅恢复失败 "
                f"({sorted(all_failed)[:5]}…), 已标记 subscriptions_lost"
            )
        else:
            # NEW-02 修复 (audit 2026-06-16): 全部订阅恢复成功后复位
            # _subscriptions_lost, 否则 get_subscription_status() / Web Monitor
            # 永久误报"订阅丢失"。对齐 _subscribe_quotes (A-A2) 的复位语义。
            # ND-4: 从 pending 中移除本次已恢复的 code; 竞态补登的未恢复 code
            # 仍保留 pending 与 lost 标志, 不得清掉新登记的丢失状态。
            restored_codes = set(prev_codes) | {k[0] for k in prev_l2}
            self._pending_resubscribe.difference_update(restored_codes)
            if self._pending_resubscribe:
                self._subscriptions_lost = True
            else:
                if self._subscriptions_lost:
                    self._subscriptions_lost = False
                    self._log.info("xtdata 重连后所有订阅已恢复, subscriptions_lost 复位")
                self._pending_resubscribe.clear()
        self._log.info(
            f"xtdata _disconnect_and_reconnect: 重连成功, "
            f"重订阅 {len(prev_codes) - len(failed)}/{len(prev_codes)}"
            f" + L2 {len(prev_l2) - len(l2_failed)}/{len(prev_l2)}"
        )
        # P2-02 (2026-07-24): _connect 末尾的 notify 在订阅恢复之前执行（本方法
        # 先 clear _xt_subscriptions），循环体恒空转。必须在重订阅之后再推
        # InstrumentStatus，策略才能收到 TRADING 刷新。
        self._notify_instrument_status_after_reconnect()

    def _note_reconnect_data_gap(self, *, now_ms: int) -> None:
        """R10-A-1 (2026-09-23): 重连重订后留痕「断流窗口」（纯可观测，不改数据流）。

        **为什么需要**：xtdata 断流→重连后，SDK 回放的旧帧被「会话水位线」
        （``_session_time_floor_ms``）整批丢弃（该丢弃本身有 2026-09-09 盘中
        实证 150k 帧/分钟风暴的书面设计理由，**不判缺陷**）；但断流窗口内的 bar
        **既无回补也无事件** —— bar 收盘驱动的策略在该窗口静默跳过信号，断点两侧
        bar 被指标当连续序列计算（口径失真），且无人知晓。本方法把「窗口起止」
        变成可查的留痕 + 告警，**消除"静默"**。

        **明确不做**：不注入回补 bar、不写状态、不改策略行为。策略侧的
        「冻结指标 / 回补注入」属独立裁决（见《第十轮复核_收口总账_20260923.md》§5）。

        首次订阅时 ``_last_disconnect_mono`` 为 None ⇒ 直接返回（不产生伪 gap）。
        """
        start_mono = self._last_disconnect_mono
        if start_mono is None:
            return
        # 只报一次：消费即清，防重订循环把同一窗口重复计入
        self._last_disconnect_mono = None
        last_tick_ms = self._last_good_tick_ms
        self._last_good_tick_ms = None

        outage_sec = max(0.0, time.monotonic() - start_mono)
        self._recent_data_gaps.append(  # pragma: no mutate
            {
                # 交易所时间口径（与 bar 同源）；拿不到则 None —— 不猜不冒充
                "gap_start_ms": last_tick_ms,
                # 重连重订时刻（墙钟）
                "gap_end_ms": now_ms,
                "outage_sec": round(outage_sec, 1),
            }
        )
        _inc_metric_safe("xtdata_data_gap_total")

        try:
            from my_trader_pkg.env_utils import env_float

            min_sec = env_float("XTQUANT_DATA_GAP_MIN_SEC", _DATA_GAP_MIN_SEC_DEFAULT)
        except Exception:
            min_sec = _DATA_GAP_MIN_SEC_DEFAULT
        if outage_sec < min_sec:
            # 低于阈值判为网络抖动：留痕但不告警（防刷屏），debug 级备查
            self._log.debug(
                f"xtdata 断流窗口 {outage_sec:.0f}s < 阈值 {min_sec:.0f}s，仅留痕不告警"
            )
            return

        _s = self._fmt_ms_for_log(last_tick_ms)
        _e = self._fmt_ms_for_log(now_ms)
        self._log.warning(
            f"xtdata 断流窗口 {outage_sec:.0f}s（起点={_s} 终点={_e}）：该窗口 bar 可能"
            f"缺失且平台不自动回补；bar 驱动策略在该窗口的信号已被静默跳过，"
            f"断点两侧指标序列不连续。"
        )
        self._fire_data_gap_alert(outage_sec, now_ms)

    @staticmethod
    def _fmt_ms_for_log(ms: int | None) -> str:
        """毫秒时间戳→本地可读串；None 如实显示为「未知」（不冒充）。"""
        if not isinstance(ms, int):
            return "未知"
        try:
            return time.strftime("%Y-%m-%d %H:%M:%S", _project_localtime(ms / 1000.0))
        except Exception:
            return str(ms)

    def _fire_data_gap_alert(self, outage_sec: float, end_ms: int) -> None:
        """断流窗口告警：daemon 线程火忘 + 时段闸 + fail-safe（同 R10-C-7 先例）。

        不阻塞行情回调线程；非「应有关注告警」时段（``is_alert_hours()``：
        交易日 + 09:15-11:35 / 12:55-15:05）不投递 —— 复用 2026-09-18 实证
        529 条收盘后误报后的判据。
        """
        try:
            from my_trader_pkg.market.trading_session import is_alert_hours

            if not bool(is_alert_hours()):
                return
        except Exception:
            self._log.debug("断流告警时段判定失败，按不告警处理", exc_info=True)
            return

        _end_txt = self._fmt_ms_for_log(end_ms)

        def _fire() -> None:
            try:
                from my_trader_pkg.adapters.alert_notifier import send_alert

                send_alert(
                    title="xtdata 行情断流窗口",
                    message=(
                        f"行情断流约 {outage_sec:.0f} 秒后已重连（{_end_txt}）。"
                        f"该窗口内 bar 可能缺失且平台不自动回补；bar 驱动策略在此期间的"
                        f"信号已静默跳过，指标序列在断点两侧不连续。"
                        f"请核对窗口内委托与指标口径。"
                    ),
                    level="warning",
                    category="xtdata_data_gap",
                )
            except Exception as e:
                self._log.warning(f"xtdata 断流窗口告警发送失败: {e}")

        try:
            threading.Thread(target=_fire, name="xtdata-gap-alert", daemon=True).start()
        except Exception as e:
            self._log.debug(f"断流告警线程启动失败: {e}")

    def get_subscription_status(self) -> dict[str, Any]:
        """L-04: 暴露订阅状态给 Web Monitor / status API.

        返回:
            active: 当前 active 的单标订阅 code 列表
            subscriptions_lost: 是否经历过 disconnect 后丢失订阅
            pending_resubscribe: 断开前曾订阅但未恢复的 code 列表
                (D7=B 决策不自动重订阅, 由用户/上层 NT engine 重启触发)
            l2_active: 当前 active 的 Level2 逐笔订阅 (code, period) 列表
                (2026-08-10 移植; period ∈ {l2transaction, l2order})
            recent_data_gaps: 近期断流窗口留痕（R10-A-1）——
                每项 {gap_start_ms, gap_end_ms, outage_sec}；gap_start_ms 为交易所
                时间口径（拿不到时 None，不冒充），gap_end_ms 为重连重订墙钟。
                有界（最多 _DATA_GAP_HISTORY_MAX 条），供 UI/运维看到"哪段时间的
                行情可能缺失"，而这些窗口内的 bar 平台**不会自动回补**。
            whole_quote_state / whole_quote_age_sec / whole_quote_reason /
                whole_quote_scope / whole_quote_filtered_count /
                whole_quote_filter_set_size: 全推供数健康度（2026-09-29 审计增量，
                见 ``_whole_quote_status_fields``）。三态不可判（原始位不可读 /
                健康度计算异常）时 state 为 ``UNKNOWN`` + reason 说明原因（二轮盲审
                P2/P3：**不得**静默缺省，否则前端落「正常」= 假绿可复发）；
                ``whole_quote_scope`` 等派生键仍按各自可读性产出。
            whole_quote_in_session: 是否在「可据此判异常（告警）」的交易时段
                （2026-09-29 盲审 P2）；非交易时段 DRY 是预期态，前端不得计为异常。
        """
        # D-5: 读路径持锁，与写路径纪律一致，避免 Set changed size during iteration
        with self._sub_lock:
            active = sorted(self._xt_subscriptions)
            pending = sorted(self._pending_resubscribe)
            lost = self._subscriptions_lost
            whole_failed = (
                self._whole_market_failed if hasattr(self, "_whole_market_failed") else False
            )
            # hasattr 三元直读兼容测试替身（与 _whole_market_failed 同款）；生产路径
            # __init__ 已初始化真实 L2 订阅表。
            l2_active = sorted(self._l2_subscriptions if hasattr(self, "_l2_subscriptions") else ())
        # R10-A-1: 快照 deque（不持 _sub_lock —— 它不是订阅表，独立读）
        gaps = list(self._recent_data_gaps if hasattr(self, "_recent_data_gaps") else ())
        # G3 审计 #6267 P2-2 (2026-09-28): 「定格批计数供观测」此前只写不读 ——
        # 「回调持续到达但批内 max 永久定格」的僵尸供数态下（whole-cb 判 HEALTHY、
        # stale 因合取+age=0 不动作、dry 不告警），这是唯一持续增长的信号，
        # 必须有出口。连同全推回调年龄一并暴露（None = 从未收到回调）。
        frozen_batches = (
            self._whole_frozen_batch_count if hasattr(self, "_whole_frozen_batch_count") else 0
        )
        try:
            _whole_age = self._whole_cb_age_s()
        except Exception:  # pragma: no cover - 测试替身缺方法的防御面
            _whole_age = float("inf")
        out: dict[str, Any] = {
            "active": active,
            "subscriptions_lost": lost,
            "pending_resubscribe": pending,
            # B-28 修复: 暴露全推订阅失败标志位, 供用户/上层通过状态 API 知道
            # 全推未启动 (否则静默断流, 用户以为已连接但前端任何标的都拿不到行情).
            "whole_market_failed": whole_failed,
            # L2 逐笔订阅状态（2026-08-10 移植）: [(code, period), ...]
            "l2_active": l2_active,
            # R10-A-1 (2026-09-23): 近期断流窗口留痕（消除"断流窗口静默"）
            "recent_data_gaps": gaps,
            # G3 审计 #6267 P2-2 (2026-09-28): 全推僵尸供数观测出口
            "whole_frozen_batches": frozen_batches,
            "whole_cb_age_s": None if _whole_age == float("inf") else round(_whole_age, 3),
        }
        # 2026-09-29 审计: 全推三态健康度接入状态面（只增字段）。三态不可判时产出
        # UNKNOWN + reason（二轮盲审 P2/P3）——不再静默缺省，故前端不会因「字段
        # 整族缺失」的兼容分支把不可判渲染成「正常」。
        # 既有字段名与语义一律不动 —— 尤其 `whole_market_failed` 仍只反映**订阅调用**
        # 失败, 不得用它冒充供数健康度（DRY 时它恒为 False, 正是「假正常」的来源）。
        # 本节产出**绝不外抛**（二轮盲审 P3）：异常会让本函数整体失败，订阅段随
        # `engine_assembly` 的 try 一起消失，前端该行无数据仍显绿。
        out.update(_whole_quote_status_fields(self))
        return out

    def _notify_instrument_status_after_reconnect(self) -> None:
        # L-04: 即便 _xt_subscriptions 是空, 只要 _pending_resubscribe 非空就
        # 说明经历过断开-重连. 此时主动 warn 一次, 让运维/UI 拿到信号.
        # D-5: 快照订阅集后再迭代
        with self._sub_lock:
            codes = list(self._xt_subscriptions)
            pending = set(self._pending_resubscribe)
        if not codes and pending:
            self._log.warning(
                f"xtquant 重连成功, 但 {len(pending)} 个原订阅未自动恢复 "
                f"(subscriptions_lost=True). 请用户在 UI 重新订阅或重启 engine."
            )
            return
        if not codes:
            self._log.info("xtquant 重连成功（无订阅标的）")
            return
        for code in codes:
            try:  # pragma: no mutate
                # 方案 A (2026-06-25) + P2-02 (2026-07-24): 与行情主路径
                # ``_convert_and_handle_inner`` 一致，使用交易所 venue (.SH/.SZ/.BJ)。
                # 旧实现归一 ``.XTQUANT`` 会导致订阅交易所 venue 的策略收不到
                # InstrumentStatus（msgbus topic 按 instrument_id 含 venue 路由）。
                _iid_str = xt_stock_code_to_nt_exchange_iid(code or "")
                if not _iid_str:
                    continue
                iid = InstrumentId.from_str(_iid_str)
                ts_now = self._clock.timestamp_ns()
                self._handle_data(
                    InstrumentStatus(
                        instrument_id=iid,
                        action=MarketStatusAction.TRADING,
                        ts_event=ts_now,
                        ts_init=ts_now,
                    )
                )
            except Exception:
                self._log.warning(f"xtquant 重连后推送 InstrumentStatus 失败 code={code}")

    def _start_snapshot_loop(self) -> None:
        # 2026-08-08 性能专项: 幂等守卫 —— 重复调用(如 _connect 被不经
        # disconnect/reconnect 包装地重入)先取消旧轮询 task 再起新,
        # 防双 loop 叠加 → 同标 tick 倍增. 主路径(_disconnect_and_reconnect /
        # _disconnect)已先停旧, 这里是兜底. hasattr 三元直读: 测试替身可能无该实例属性.
        _old_task = self._snapshot_task if hasattr(self, "_snapshot_task") else None
        if _old_task is not None and not _old_task.done():
            self._log.warning("snapshot loop 已运行, 取消旧 task 防叠加")
            _old_task.cancel()

        async def _loop() -> None:
            while not self._shutting_down:
                try:
                    # D-5: 快照订阅集
                    with self._sub_lock:
                        codes = list(self._xt_subscriptions)
                    if codes:
                        # XA-G5-02 (适配层审计 20260915): 快照轮询的 get_full_tick
                        # 同为无超时 SDK 同步 RPC(折行形态 XP-016 漏检) —— 裸 await
                        # 挂起会卡死整轮快照循环且每次泄漏一个 executor 线程。
                        # 超时按本轮缺失处理(下一轮重试), 迟到结果直接丢弃。
                        _snap_timeout = vars(self).get("_connect_timeout_sec")
                        if not isinstance(_snap_timeout, (int, float)):
                            _snap_timeout = 10.0
                        # 使用共享有界 helper：wait_for 取消 asyncio future
                        # 无法终止 SDK 线程，直接 run_in_executor 会在每次超时
                        # 泄漏一个默认执行器线程；helper 在 daemon 线程内 join
                        # 并以哨兵返回，迟到 SDK 调用不会占满线程池。
                        from my_trader_pkg.market.instrument_provider import (
                            _DETAIL_RPC_TIMEOUT,
                            _get_full_tick_bounded,
                        )

                        snapshots = await self._loop.run_in_executor(
                            None,
                            _get_full_tick_bounded,
                            xtdata,
                            codes,
                            float(_snap_timeout) + 5.0,
                        )
                        if snapshots is _DETAIL_RPC_TIMEOUT:
                            snapshots = {}
                        if isinstance(snapshots, dict):
                            for code, data in snapshots.items():
                                # X-03 (#1267): ``data`` 须是 dict 才能 ``{**data}`` 展开;
                                # 非 dict 的 truthy 值(如 list/str)会让 ``{**data}`` 抛
                                # TypeError,被外层 except 吞掉并中断**同批剩余 code**(下一轮
                                # 才恢复)。用 isinstance 守卫只跳过坏 code,不波及同批好 code。
                                if isinstance(data, dict):
                                    self._convert_and_handle({**data, "code": code})
                except asyncio.CancelledError:  # pragma: no mutate
                    break
                except Exception as e:  # pragma: no mutate
                    self._log.warning(f"snapshot loop 异常: {e}")
                await asyncio.sleep(self._snapshot_interval_s)

        self._snapshot_task = asyncio.ensure_future(_loop())  # pragma: no mutate


def _instrument_id_to_xtcode(iid: InstrumentId) -> str:
    return resolve_xt_code(iid)  # pragma: no mutate
