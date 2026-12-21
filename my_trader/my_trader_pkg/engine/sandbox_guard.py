"""Sandbox 撮合层「按标的容错」守卫 —— 全推安全开闸 (2026-08-28).

根因实证 (2026-08-28 上午, 主引擎 8 轮秒死, 复现 traceback 见会话记录):
``XTQUANT_WHOLE_MARKET=1`` 时 ``subscribe_whole_quote`` 把**未注册进 Sandbox
撮合**的标的 (北交所 920238.BJ / 沪深转债 113627.SH 等全市场代码) 整批送进
NT 数据总线, ``SandboxExecutionClient.on_data`` →
``SimulatedExchange.process_quote_tick`` 对无撮合引擎的标的抛
``RuntimeError('No matching engine found for 920238.BJ')`` → NT DataEngine
fail-fast「System will terminate immediately」杀掉整个引擎进程。

修复原则
--------
**全推广度一个不减进总线**: ``NautilusBridgeActor → Web`` 行情扇出、
``quote_extras_cache`` 富化缓存、自研回调注册表全部依赖总线,「前端任意标的
即点即有行情」是全推的立身之本, 不在适配层过滤。只把 Sandbox 客户端换成
容错子类 —— 行情类数据 (QuoteTick / TradeTick / Bar / OrderBook*) 标的不在
「已注册标的集」→ 丢弃 + 计数 + 节流日志; 在集合 → 原样放行, **已注册标的
的真异常仍上抛, fail-fast 语义不放松**。

已注册标的集两个来源 (缺一即静默饿死撮合, 两路都有钉子测试):
  1. ``connect()`` 后从 ``exchange.cache.instruments(venue)`` 播种 —— 与
     Sandbox ``connect()`` 自身为撮合加载标的**同源** (site-packages
     ``sandbox/execution.py:156``, 1.231 wheel 已核);
  2. 运行期 ``on_data(Instrument)`` 增量登记 (动态订阅流)。

播种失败语义: **fail-open** (闸门放行一切, 行为退回裸 Sandbox = 崩死风险
可见), 绝不 fail-closed —— 静默饿死全部撮合比崩死更隐蔽, 交易系统不可接受。

注入方式
--------
在 NT 1.x 中，``SandboxLiveExecClientFactory.create`` 以模块级符号引用
``SandboxExecutionClient``，本模块通过兼容层换装该类，不动 NT 源码；换装前断言
符号存在。NT 2.x（rc7）改为原生 Rust ``SandboxExecutionClientFactory``，不再
提供 Python 换装点，调用方会显式失败而不会静默退化为裸 Sandbox。
"""

from __future__ import annotations

import logging
import time
from typing import Any

from my_trader_pkg.adapters.common.metric_helper import observe_quote_to_order
from my_trader_pkg.engine.sandbox_compat import SandboxExecutionClient

try:  # NT 1.x module layout
    from nautilus_trader.model import (
        Bar,
        InstrumentClose,
        InstrumentStatus,
        OrderBookDelta,
        OrderBookDeltas,
        OrderBookDepth as _NtOrderBookDepth,
        QuoteTick,
        TradeTick,
    )

    OrderBookDepth10: type[Any] = _NtOrderBookDepth
except ModuleNotFoundError:  # NT 2.x public flat model API
    from nautilus_trader.model import (
        Bar,
        InstrumentClose,
        InstrumentStatus,
        OrderBookDelta,
        OrderBookDeltas,
        QuoteTick,
        TradeTick,
    )

    # NT 2.x native Sandbox has no Python guard injection.  Keep these marker
    # types importable so diagnostics can load without enabling paper trading.
    # The markers are bound via aliases (instead of redefining the NT 1.x
    # import names above) so the module stays importable under type checking.
    class _Rc7ModelMarker:
        pass

    _rc7_model_marker: Any = _Rc7ModelMarker
    Instrument = _rc7_model_marker
    OrderBookDepth10 = _rc7_model_marker


logger = logging.getLogger("hx.sandbox_guard")

# 进撮合前须过闸门的行情类数据 (exchange.process_* 路径, 无撮合引擎即抛
# RuntimeError 的全部类型)。盲审 P1-1 (2026-08-28): InstrumentStatus /
# InstrumentClose 同样走 matching engine 查找 (NT engine.pyx:3584/3617),
# 且 xtdata 断线重连后 _notify_instrument_status_after_reconnect 会对每个
# 显式订阅过的代码推 TRADING 状态 (xtdata_client.py:2303) —— 池外代码
# (前端订阅过的转债等) 直达 sandbox, 漏闸即同款 fail-fast 秒杀, 必须在列。
# Instrument 不在列 —— 它是登记信号, 本体透传给 exchange.update_instrument。
# Bar 现版本 topic 不达 sandbox, 仍在列防 NT 升级接线盲区 (instrument_id 经
# bar_type 回退链提取, 见 allow)。
_GATED_MARKET_DATA_TYPES: tuple[type, ...] = (
    QuoteTick,
    TradeTick,
    Bar,
    OrderBookDelta,
    OrderBookDeltas,
    OrderBookDepth10,
    InstrumentStatus,
    InstrumentClose,
)

_DROP_LOG_EVERY = 1000


def _inc_metric_safe(attr: str) -> None:
    """指标 inc 兜底 (对齐 xtdata_client._inc_metric_safe 形态).

    metrics_server 不可用 (导入失败 / 启动期未挂载) 时静默忽略, 不阻塞
    撮合链路。
    """
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        metric.inc()
    except Exception:
        logger.debug("[sandbox_guard metric] %s.inc 失败 (non-fatal)", attr, exc_info=True)


def _set_gauge_safe(attr: str, value: float) -> None:
    """gauge set 兜底, 语义同 ``_inc_metric_safe`` (不可用不阻塞主链路)."""
    try:
        from my_trader_pkg.common.metrics_server import registry as _reg

        metric = getattr(_reg, attr, None)
        if metric is None:
            return
        metric.set(value)
    except Exception:
        logger.debug("[sandbox_guard metric] %s.set 失败 (non-fatal)", attr, exc_info=True)


class _SandboxInstrumentGate:
    """已注册标的闸门 (纯逻辑, 可脱离 NT 装配环境钉测试).

    - ``register`` / ``seed_ids``: 登记 InstrumentId (InstrumentId 可哈希,
      直接入 set, 避免 tick 热路径 str() 构造开销);
    - ``allow``: 行情类数据按标的三态判定 —— 已注册放行 / 未注册丢弃并计数
      / 非 InstrumentId 型数据与 fail_open 态一律放行。
    """

    def __init__(self) -> None:
        self._known: set[Any] = set()
        self.drop_count = 0
        # 播种失败后的放行态: 语义见模块头「播种失败语义」。
        self.fail_open = False
        # 第八轮 G3 修复: gated 类型缺 instrument_id 的每 tick 静默放行计数。
        self.unknown_struct_count = 0

    def seed_ids(self, ids: Any) -> int:
        """批量登记, 返回新增数。"""
        new = [i for i in ids if i not in self._known]
        self._known.update(new)
        return len(new)

    def register(self, instrument: Any) -> None:
        """运行期登记 (on_data(Instrument) 路径)。"""
        self._known.add(instrument.id)

    def allow(self, data: Any) -> bool:
        if self.fail_open:
            return True
        if not isinstance(data, _GATED_MARKET_DATA_TYPES):
            return True
        # 盲审 P2-1 (2026-08-28): Bar 无顶层 instrument_id (在 bar_type 上),
        # 直接 getattr 会静默取 None → 放行, 闸门对 Bar 完全失效; 补回退链。
        iid = getattr(data, "instrument_id", None)
        if iid is None and isinstance(data, Bar):
            iid = getattr(getattr(data, "bar_type", None), "instrument_id", None)
        if iid is None:
            # 第八轮 G3 修复: 未知结构（NT 升级新增/改造行情类型缺
            # instrument_id）原静默放行零观测——补计数 + 一次性告警,
            # 与 fail_open gauge 同级可观测。
            self.unknown_struct_count += 1
            if self.unknown_struct_count == 1:
                logger.warning(
                    "sandbox_guard: gated 类型缺 instrument_id, 放行 (已计数, "
                    "后续同类只计数不重复告警)"
                )
            return True
        if iid in self._known:
            return True
        self.drop_count += 1
        _inc_metric_safe("sandbox_unmatched_drop_total")
        if self.drop_count % _DROP_LOG_EVERY == 1:
            logger.info(
                "Sandbox 撮合跳过未注册标的行情 #%d: %s "
                "(全推池外标的, 不撮合仅丢弃; 总线/Web 行情扇出不受影响)",
                self.drop_count,
                iid,
            )
        return False


def seed_gate_from_cache(gate: _SandboxInstrumentGate, cache: Any, venue: Any) -> int:
    """从 cache 播种闸门 (与 Sandbox connect() 加载撮合标的同源).

    Returns:
        新增登记数; 播种失败返回 -1 并置 ``gate.fail_open = True``
        (语义见模块头 —— 宁 fail-open 崩死可见, 不 fail-closed 饿死撮合)。
    """
    try:
        instruments = cache.instruments(venue=venue)
        added = gate.seed_ids(i.id for i in instruments)
        logger.info("Sandbox 容错闸门已播种: venue=%s 新增登记=%d (撮合标的全放行)", venue, added)
        return added
    except Exception:
        gate.fail_open = True
        # 盲审 P2-2 (2026-08-28): fail-open 是终态闩 (无重试), 除日志外必须
        # 有持续可观测信号 —— gauge 置 1 后 /metrics 常驻可见。
        _set_gauge_safe("sandbox_gate_fail_open", 1)
        logger.exception(
            "Sandbox 容错闸门播种失败 (venue=%s): fail-open 放行一切, "
            "行为退回裸 Sandbox —— 全推未注册标的将恢复崩死风险, 请立即排查",
            venue,
        )
        return -1


class TolerantSandboxExecutionClient(SandboxExecutionClient):
    """SandboxExecutionClient 容错子类: 未注册标的行情不进撮合 (防全推秒死).

    只重写 ``connect`` (追加播种) 与 ``on_data`` (过闸), 以及
    ``submit_order``/``submit_order_list`` (行情→指令延迟打点, 2026-09-10);
    其余行为与裸 Sandbox 完全一致; 已注册标的的撮合真异常仍由基类上抛,
    fail-fast 不放松。
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._sandbox_gate = _SandboxInstrumentGate()

    def submit_order(self, command: Any) -> Any:
        # 行情→指令打点: MC 仿真链订单唯一入口 (NT 沙箱撮合)。与 xttrader
        # 真实通道共用同一指标与权威源 (metric_helper.observe_quote_to_order),
        # 失败静默 (观测不反噬撮合路径)。发送时刻 = 本入口时刻。
        _observe_sandbox_order(command)
        return super().submit_order(command)

    def submit_order_list(self, command: Any) -> Any:
        _observe_sandbox_order(command)
        return super().submit_order_list(command)

    def connect(self) -> None:
        super().connect()
        # 与基类 connect() 同步: 基类刚从 exchange.cache.instruments(venue)
        # 加载完撮合标的 (site-packages sandbox/execution.py:156), 此刻播种
        # 与撮合引擎集合一致。
        seed_gate_from_cache(self._sandbox_gate, self.exchange.cache, self.venue)

    def on_data(self, data: Any) -> None:
        if hasattr(data, "id") and hasattr(data, "make_price"):
            # Instrument 是登记信号: 先入闸门集合, 本体透传给
            # exchange.update_instrument (动态订阅流的标的登记路径)。
            self._sandbox_gate.register(data)
        elif not self._sandbox_gate.allow(data):
            return
        super().on_data(data)


def _observe_sandbox_order(command: Any) -> None:
    """SubmitOrder/SubmitOrderList → 行情→指令延迟打点 (沙箱撮合入口).

    单订单命令取 ``command.order``; 列表命令逐腿打点 (OTO 子腿同口径)。
    任一提取失败整体静默跳过 —— 观测绝不反噬下单路径。
    """
    try:
        orders = list(getattr(getattr(command, "order_list", None), "orders", None) or ())
        if not orders:
            orders = [command.order]
    except Exception as e:
        logger.debug("沙箱订单打点提取失败 (non-fatal): %s", e)
        return
    send_ns = time.time_ns()
    try:
        from my_trader_pkg.adapters.xtquant.xtdata_client import (
            get_last_quote_ts_event_ns,
        )
    except ImportError:
        return
    for order in orders:
        try:
            iid = str(order.instrument_id)
        except Exception as e:
            logger.debug("沙箱订单打点标的提取失败 (non-fatal): %s", e)
            continue
        try:
            ts_event = get_last_quote_ts_event_ns(iid)
            if ts_event <= 0:
                continue
            observe_quote_to_order(iid, send_ns, ts_event)
        except Exception as e:
            logger.debug("sandbox 行情→指令打点失败 (non-fatal): %s", e)


_installed = False


def install_tolerant_sandbox() -> bool:
    """幂等装配: 把 factory 模块级 ``SandboxExecutionClient`` 换成容错子类.

    Returns:
        True = 本次完成换装; False = 已装配过 (幂等)。

    Raises:
        RuntimeError: factory 模块缺 ``SandboxExecutionClient`` 符号 (NT 升级
            改了内部形态) —— 显式失败, 拒绝静默退化为裸 Sandbox。
    """
    global _installed
    if _installed:
        return False
    # rc7 原生 Rust Sandbox 工厂无 Python 换装点：显式 fail-closed，禁止静默
    # 退化为无 guard 的裸 Sandbox。
    raise RuntimeError(
        "当前 NautilusTrader 使用原生 SandboxExecutionClientFactory；"
        "rc7 已移除 Python execution/factory 模块，无法注入 TolerantSandboxExecutionClient。"
        "请在原生公开 Sandbox API 上实现等价 guard 后再启用 paper 撮合。"
    )
