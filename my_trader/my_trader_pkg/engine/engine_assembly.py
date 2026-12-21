"""引擎装配函数集。

早期所有装配代码(EventBridge / Dispatcher / NAVActor / 多账户 guards / metrics
采集 / 热配置 / 策略市场...)都内联在老入口的 _run_async 里, 一千五百多行没法
复用。后来拆双进程时按主题一块块搬到这里, 现在 run_hft_engine.py 和
run_strategy_worker.py 都从这拿。

约定: wire_* 都是幂等的(或只在初始化调一次); 除了几个核心资金守卫是 fail-fast,
其余失败只打 warning 不拦引擎启动。搬过来的代码不改行为不改日志格式,
每个函数有独立单测。
"""

from __future__ import annotations

import contextlib
import inspect
import logging
import re
import threading
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.tz_utils import now_cn as _project_now_cn

if TYPE_CHECKING:
    import asyncio
    from typing import Protocol

    from strategies.event_driven_strategy import (
        IndicatorCrossActorConfig,
        PriceBreakoutActorConfig,
        VolumeSurgeActorConfig,
    )

    # rc7 的 nautilus_trader.common.DataActorConfig 存根把构造签名钉死成
    # (actor_id, log_events, log_commands, _kwargs), 而运行时是按关键字参数
    # 建立实例属性的 PyO3 类; 仓库内 *ActorConfig 子类的字段因此不在类型层可见。
    # 这里按真实调用面声明协议, 只补类型层, 不改任何运行时行为。
    class _PriceBreakoutActorConfigFactory(Protocol):
        def __call__(
            self, *, instrument_id: str, bar_type: str, lookback: int
        ) -> PriceBreakoutActorConfig: ...

    class _VolumeSurgeActorConfigFactory(Protocol):
        def __call__(
            self, *, instrument_id: str, bar_type: str, surge_multiplier: float
        ) -> VolumeSurgeActorConfig: ...

    class _IndicatorCrossActorConfigFactory(Protocol):
        def __call__(
            self, *, instrument_id: str, bar_type: str, fast_period: int, slow_period: int
        ) -> IndicatorCrossActorConfig: ...


logger = logging.getLogger(__name__)

# Public rc7 ``LiveRiskEngineConfig`` surface.  Keep this in the engine
# assembly module so every rc7 entry point (including paper) applies the same
# v1-to-rc7 projection.  ``HxRiskEngineConfig`` still carries qsize and
# graceful_shutdown_on_exception for the v1 runner; those fields are
# deliberately absent here.
RC7_LIVE_RISK_FIELDS: frozenset[str] = frozenset(
    {
        "bypass",
        "max_order_submit_rate",
        "max_order_modify_rate",
        "max_notional_per_order",
        "full_position_exit_venues",
        "debug",
    }
)


def rc7_risk_engine_kwargs(hx_risk_cfg: Any, instruments: list[str]) -> dict[str, Any]:
    """Project aggregate risk config onto rc7's public risk field surface.

    The aggregate config remains shared with the v1 runner, so unknown legacy
    fields must be filtered before constructing rc7 ``LiveRiskEngineConfig``.
    Keeping the projection here prevents paper/live rc7 entry points drifting.
    """
    legacy_risk_kwargs = dict(hx_risk_cfg.to_nt_live_risk_config(instruments))
    return {key: value for key, value in legacy_risk_kwargs.items() if key in RC7_LIVE_RISK_FIELDS}


#: clock_drift_guard_loop：连续多少轮「全部标的探测失败」后告警（轮间隔见 interval_sec，默认 60s）。
_ALL_FAIL_ALERT_ROUNDS = 5

# 紧急停机的 fire-and-forget task 必须在这强引用住 —— CPython event loop 对
# create_task() 返回值只持 WeakSet, 没外部引用的话 task 可能被 GC 中途干掉,
# 挂单就撤不干净了(真金白银的风险)。add_done_callback 本身拦不住 GC。
# engine_server 的 _dispatch_tasks 也是同款写法; 任务跑完由 done_callback 从集合摘除。
_emergency_stop_tasks: set[asyncio.Task] = set()

# 「资金槽位缺失」告警的**内容指纹**（恒红降噪, 2026-09-19）。
# 触发条件是「``_fund_slots`` 与 legacy ``_fund_balance`` 皆空」—— 在**无资产推送**的
# 部署形态下（MC 五户仿真引擎：无 xtquant ``_on_asset`` / 无 NAVActor 通道）该条件
# **恒成立**，而 ``_collect_pa_dashboard_fund`` 由周期 metrics 循环反复调用 ⇒
# 实测近 3 天 **54,353 条**（占全部活跃告警 **44%**），把真告警淹没 ——
# 恒红的指标等于没有指标。
# 改为**内容指纹去重**：``default_key`` / ``slot_count`` 不变则只告一次；真变化时
# 重告。判据本身未被削弱 —— 有资产通道的部署下 ``slot_count`` > 0，根本不会走到
# 该分支。同型先例：``configs/manager.py::_print_env_only_banner`` 的指纹去重
# （2026-09-18 修，35 分钟 34,948 次的横幅洪水）。
_pa_fund_missing_fingerprint: str | None = None


def _quote_emit_age_sec(clock_obj: Any, last_emit_ns: int) -> float | None:
    """最近一次行情 emit 距今几秒(给仪表盘看的)。

    注意 last_emit_ns 是 quote['timestamp_ns'], 壁钟域(Unix epoch, ~1.7e18 ns),
    必须拿 wall_ns() 同域相减。之前用 perf_ns()(单调计数器, 原点任意, 数量级
    差好几个量级)去减, 结果是个巨大负数, 仪表盘上"最近行情年龄"一直是垃圾值,
    行情断没断流根本看不出来。
    """
    if not last_emit_ns or last_emit_ns <= 0:
        return None
    return (clock_obj.wall_ns() - last_emit_ns) / 1e9


def wire_nav_actor(
    node: Any,
    bridge: Any,
    *,
    enabled: bool = True,
    label: str = "NAV 估算",
) -> Any:
    """建 NAVActor 挂到 TradingNode 上(node 得是还没 build 的)。

    label 只是日志标签, 用来区分 paper 和真实路径。禁用或挂失败返回 None。
    """
    if not enabled:
        return None
    try:
        from my_trader_pkg.strategy_support.nav_actor import NAVActor as _NAVActor

        nav_actor = _NAVActor(bridge=bridge)
        node.add_actor(nav_actor)
        logger.info("NAVActor 已注册（%s 已启用）", label)
        return nav_actor
    except Exception as e:
        logger.warning("NAVActor 注册失败，%s 不可用: %s", label, e)
        return None


_CHANNEL_TO_CLIENT_ID: dict[str, str] = {
    "huaxin": "HUAXIN",
    "xtquant_miniqmt": "XTQUANT",
    "paper": "PAPER",
    "ctp": "CTP",  # 期货通道, venue 走 VenueRouter.venues_by_channel
}
_A_SHARE_VENUE_IDS: frozenset[str] = frozenset({"SH", "SZ", "BJ"})
_PREFERRED_PAPER_DATA: tuple[str, ...] = ("XTQUANT", "HUAXIN", "PAPER")


def _client_id_value(cid: Any) -> str:
    value = getattr(cid, "value", None)
    if isinstance(value, str) and value:
        return value
    return str(cid)


def _find_client_by_id(clients: dict[Any, Any], name: str) -> Any | None:
    for cid, client in clients.items():
        if _client_id_value(cid) == name or str(cid) == name:
            return client
    return None


def _venue_named_clients(clients: dict[Any, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for cid, client in clients.items():
        name = _client_id_value(cid)
        if name in _A_SHARE_VENUE_IDS:
            out[name] = client
    return out


def _is_sandbox_exec_client(client: Any) -> bool:
    """认 NT Sandbox exec（类名或 isinstance，测试 MagicMock 不会误伤）."""
    if client is None:
        return False
    # rc7 不向 Python 暴露 Sandbox 客户端类型，类名是唯一可观测判据。
    return type(client).__name__ == "SandboxExecutionClient"


def _sandbox_execs_by_venue(exec_clients: dict[Any, Any]) -> dict[str, Any]:
    """按交易所归拢纸交易 Sandbox exec.

    先认 client_id ∈ {SH,SZ,BJ}（sidecar 标准键）；若工厂/注册后的 id
    不是三所字面量，再按 Sandbox 类型回扫，避免 collect 漏掉 paper、
    UI overlay 把纸交易标灰。
    """
    by_venue = _venue_named_clients(exec_clients)
    if by_venue:
        return by_venue
    out: dict[str, Any] = {}
    for cid, client in exec_clients.items():
        if not _is_sandbox_exec_client(client):
            continue
        venue_name = _client_id_value(cid)
        if venue_name not in _A_SHARE_VENUE_IDS:
            raw = getattr(client, "id", None) or getattr(client, "venue", None)
            venue_name = _client_id_value(raw) if raw is not None else ""
        if venue_name in _A_SHARE_VENUE_IDS:
            out[venue_name] = client
    return out


def collect_clients_by_channel(
    data_clients: dict[Any, Any],
    exec_clients: dict[Any, Any],
) -> dict[str, dict[str, Any]]:
    """把 NT ``_clients`` 按通道 id 归拢，并发现 SH/SZ/BJ Sandbox 纸交易通道.

    字面量 ``PAPER`` client 仍优先（旧单 client 纸交易）；否则把按交易所
    注册的 Sandbox exec（及可选的合成行情 data）收成 ``paper`` 通道，data
    优先复用 XTQUANT/HUAXIN 真实行情（paper-real / MiniQMT sidecar）。
    """
    clients_by_channel: dict[str, dict[str, Any]] = {}
    for ch_id, cli_id in _CHANNEL_TO_CLIENT_ID.items():
        entry: dict[str, Any] = {}
        dc = _find_client_by_id(data_clients, cli_id)
        ec = _find_client_by_id(exec_clients, cli_id)
        if dc is not None:
            entry["data"] = dc
        if ec is not None:
            entry["exec"] = ec
        if entry:
            clients_by_channel[ch_id] = entry

    paper_entry = clients_by_channel.get("paper")
    paper_exec_ready = bool(paper_entry and paper_entry.get("exec") is not None)
    if not paper_exec_ready:
        paper_execs = _sandbox_execs_by_venue(exec_clients)
        if paper_execs:
            paper_data = None
            for preferred in _PREFERRED_PAPER_DATA:
                paper_data = _find_client_by_id(data_clients, preferred)
                if paper_data is not None:
                    break
            if paper_data is None:
                paper_datas = _venue_named_clients(data_clients)
                if paper_datas:
                    paper_data = paper_datas
            if paper_data is not None:
                clients_by_channel["paper"] = {"data": paper_data, "exec": paper_execs}
    return clients_by_channel


def wire_venue_routing(node: Any) -> Any:
    """node.build() 之后把 SH/SZ/BJ 三个交易所 venue alias 到当前激活通道的 client。

    为什么需要: "600519.SH" 解析出来的 venue 是 Venue("SH"), 但适配器注册的是
    Venue("HUAXIN") / Venue("XTQUANT"), 对不上号, 命令全落到 _default_client,
    多 client 共存时行为取决于注册顺序 —— 等于路由靠运气。所以三个 venue 统一
    alias 过去; 运行时切通道走 VenueRouter.switch_to。

    返回 router(同时已 set_router 进单例); NT 不可用或一个通道 client 都没有时
    返回 None。
    """
    try:
        from my_trader_pkg.execution.venue_router import FUTURES_VENUES, VenueRouter, set_router
    except ImportError:
        logger.warning("venue_router 模块不可用，跳过 venue alias 装配")
        return None

    try:
        from my_trader_pkg.execution.trade_channel import get_manager as _get_channel_mgr

        active = _get_channel_mgr().get_active()
    except Exception as e:
        logger.warning("trade_channel 不可用 (%s)，venue alias 退化到第一个可用 channel", e)
        active = ""

    data_clients = {}
    exec_clients = {}

    # rc8 LiveNode 通过应用层显式属性提供路由后端；旧 1.x/rc7 节点仍从
    # kernel 取注册表。两条读取路径只用于装配 client 清单，绝不把私有
    # kernel 当成运行时动态路由后端。
    def _explicit_optional_attr(owner: Any, name: str) -> Any | None:
        value = getattr(owner, name, None)
        # MagicMock 自动属性不代表真实接线；只有显式写入实例的替身属性才算。
        if type(value).__module__ == "unittest.mock":
            try:
                if name not in vars(owner):
                    return None
            except TypeError:
                return None
        return value

    routing_data_engine = _explicit_optional_attr(node, "routing_data_engine")
    routing_exec_engine = _explicit_optional_attr(node, "routing_exec_engine")
    explicit_data_clients = _explicit_optional_attr(node, "runtime_data_clients")
    explicit_exec_clients = _explicit_optional_attr(node, "runtime_exec_clients")
    kernel = getattr(node, "kernel", None)
    legacy_data_engine = getattr(kernel, "data_engine", None)
    legacy_exec_engine = getattr(kernel, "exec_engine", None)
    # 旧节点的公开 engine 仍是可变路由后端；仅 rc8 无 kernel 时保持 None，
    # 由 VenueRouter 明确报告 restart-only。
    if routing_data_engine is None and legacy_data_engine is not None:
        routing_data_engine = legacy_data_engine
    if routing_exec_engine is None and legacy_exec_engine is not None:
        routing_exec_engine = legacy_exec_engine
    try:
        from my_trader_pkg.common.nt_compat import (
            NT_COMPAT_VERSION,
            NTExecutionClientRegistryUnavailable,
            execution_client_registry,
        )

        if str(NT_COMPAT_VERSION).startswith("2."):
            # rc8 应用层 registry 接缝（由 rc8 nt_compat 提供）。
            registry: Any = execution_client_registry
            data_clients = registry(node, kind="data")
            exec_clients = registry(node)
        else:
            # rc7/1.231 兼容接缝：只把明确的旧 engine 传给唯一适配器。
            if legacy_data_engine is None or legacy_exec_engine is None:
                raise AttributeError("node 未提供 rc8 registry 或旧 kernel engine")
            data_clients = execution_client_registry(legacy_data_engine)
            exec_clients = execution_client_registry(legacy_exec_engine)
    except (AttributeError, NTExecutionClientRegistryUnavailable, TypeError) as e:
        if isinstance(explicit_data_clients, dict) and isinstance(explicit_exec_clients, dict):
            # rc8 应用层装配器可直接暴露 client registry；没有公开动态路由
            # backend 时仍保留静态通道清单，让 VenueRouter 透出 restart-only
            # 能力，而不是把能力状态误化为整条 venue alias 消失。
            data_clients = dict(explicit_data_clients)
            exec_clients = dict(explicit_exec_clients)
            logger.warning(
                "NT execution client registry 不可用 (%s)，改用应用层 runtime client registry；"
                "动态 venue 切换仍按 capability 判定",
                e,
            )
        else:
            logger.warning("NT execution client 注册表不可用 (%s)；venue alias 跳过", e)
            return None

    clients_by_channel = collect_clients_by_channel(data_clients, exec_clients)

    if not clients_by_channel:
        logger.warning("未发现任何已注册的通道 client，venue alias 跳过")
        return None
    if "paper" in clients_by_channel:
        logger.info("venue alias 已发现 paper sidecar（运行时可切纸交易）")
    else:
        logger.warning(
            "venue alias 未发现 paper 通道（known=%s）；UI 切纸交易将被 overlay 标灰",
            list(clients_by_channel),
        )

    # trade_channel 配的激活通道本进程可能压根没注册(比如 Linux 上没装 xtquant),
    # 退到第一个真实存在的通道, web 端会显示 channel unavailable
    if active not in clients_by_channel:
        fallback = next(iter(clients_by_channel))
        logger.warning(
            "trade_channel 配置的激活通道 %r 在本进程未注册，venue alias 退到 %r",
            active,
            fallback,
        )
        active = fallback

    if routing_data_engine is None or routing_exec_engine is None:
        logger.warning(
            "NT %s 未提供公开动态 venue routing backend；保留静态 RoutingConfig，"
            "运行时通道切换将标记为 restart-only",
            NT_COMPAT_VERSION,
        )

    router = VenueRouter(
        data_engine=routing_data_engine,
        exec_engine=routing_exec_engine,
        clients_by_channel=clients_by_channel,
        venues_by_channel={"ctp": FUTURES_VENUES},  # 期货 6 交易所 venue 路由到 CTP client
    )
    report = router.setup_initial_routing(active)
    set_router(router)
    logger.info(
        "venue alias 装配完成 channel=%s data_routed=%s exec_routed=%s warnings=%d",
        active,
        report["data_routed"],
        report["exec_routed"],
        len(report["warnings"]),
    )

    # CTP 期货和 A 股通道是并存关系(期货 venue 集和 A 股不重叠), CTP 注册了但
    # 不是 active 时也要把它的期货 venue 静态注册上(不动 A 股 active 通道);
    # 顺便把 data↔exec 互相关联上 —— 两个 client 是独立工厂造的, 不补这一下,
    # 富行情写回(下单风控取价)就断了。
    if "ctp" in clients_by_channel:
        ctp_entry = clients_by_channel["ctp"]
        if active != "ctp":
            ctp_report = router.register_secondary_channel("ctp")
            logger.info(
                "CTP 期货 venue 并存注册完成 data_routed=%s exec_routed=%s warnings=%d",
                ctp_report["data_routed"],
                ctp_report["exec_routed"],
                len(ctp_report["warnings"]),
            )
        _ctp_data = ctp_entry.get("data")
        _ctp_exec = ctp_entry.get("exec")
        if (
            _ctp_data is not None
            and _ctp_exec is not None
            and hasattr(_ctp_data, "set_exec_client")
        ):
            _ctp_data.set_exec_client(_ctp_exec)
            logger.info("CTP data client 已回填 exec_client(富行情写回供下单风控取价)")

    return router


def wire_position_feed_to_bridge(bridge: Any) -> None:
    """把 PositionFeed 的持仓变化转成 EVT_POSITION_UPDATE 推给 web。

    PositionFeed 是全局单例, 多订阅者随便挂。bridge 没 start 也能先订 ——
    publish 推到 IPC 入口, IPC 服务自己有就绪检查。
    """
    from my_trader_pkg.position.position_feed import get_position_feed

    def _on_position_update(
        instrument_id: str,
        old_qty: int,
        new_qty: int,
        side: str,
        price: Any,
        trade_id: str,
        order_id: str,
        strategy_id: str,
        timestamp_ns: int = 0,
    ) -> None:
        price_f = float(price) if price is not None else 0.0
        wire_side = "LONG" if new_qty >= 0 else "SHORT"
        bridge.publish_position_update(
            {
                "instrument_id": instrument_id,
                "side": wire_side,
                "quantity": abs(new_qty),
                "old_quantity": abs(old_qty),
                "avg_entry_price": 0.0,
                "last_trade_price": price_f,
                "trade_id": trade_id,
                "order_id": order_id,
                "strategy_id": strategy_id,
                "timestamp_ns": timestamp_ns
                if timestamp_ns > 0
                else int(clock.wall_sec() * 1_000_000_000),
            }
        )

    get_position_feed().subscribe_position_update(_on_position_update)
    logger.info("PositionFeed position_update → IPC Bridge 已连接")


def _first_account(exec_clients_by_account: dict[str, Any]) -> str:
    return next(iter(exec_clients_by_account))


def _wire_neg_initial_equity(neg: Any, account_id: str) -> None:
    """给 NEG 同步注入 _initial_equity 当回撤基准。

    只从 PortfolioAccess 共享缓存读(NAVActor 周期推的); 缓存空就算了,
    不去柜台同步查 —— wire 阶段堵 100ms+ 不值得, NEG 自己的
    _lazy_init_equity_if_needed 会在后续定时检查里补。异常一律吞掉只警告,
    真正的兜底是延迟注入这条路。
    """
    from decimal import Decimal as _Dec

    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        if pa.is_fund_ready:
            # 要用 total_equity(现金+持仓市值)不能用纯 cash —— 有底仓时
            # cash < equity, peak 起点偏低, max_drawdown 就废了
            nav = pa.get_total_equity(account_id)
            if nav is not None and nav > 0:
                injected = neg.try_set_initial_equity_if_needed(_Dec(str(nav)))
                if injected:
                    logger.info(
                        "NEG: initial_equity 同步注入完成 (account_id=%s nav=%s) "
                        "— 回撤计算基准已就绪",
                        account_id,
                        nav,
                    )
                    return
                logger.info(
                    "NEG: initial_equity 已有非零基准, 跳过同步注入 (account_id=%s "
                    "current=%s nav=%s)",
                    account_id,
                    neg._initial_equity,
                    nav,
                )
                return
        logger.warning(
            "NEG: 注入 initial_equity 时账户净值未就绪 (account_id=%s) — "
            "等待 NAVActor 首次推送资金快照, _lazy_init_equity_if_needed "
            "将在后续 check_all_limits 周期补注入; max_drawdown 硬限制在此之前可能失效",
            account_id,
        )
    except Exception as e:
        logger.warning(
            "NEG: initial_equity 同步注入失败 (account_id=%s): %s — "
            "NEG._lazy_init_equity_if_needed 将通过延迟注入补救",
            account_id,
            e,
        )


def _wire_ctp_margin_guard(ec: Any, account_id: str, *, strict: bool = False) -> Any:
    """只给 CTP 期货 exec_client 注入 CtpMarginGuard, 别的账户跳过。

    用 hasattr(set_margin_guard) 分流: 华鑫/XTQUANT 的 client 没这个方法
    (股票户本来就不校验期货保证金), 直接返回 None; 无脑注入反而会
    AttributeError 误拒启动。

    是 CTP client 但注入失败 → critical + raise, 和 NEG/DLG/EPG 一个待遇 ——
    吞掉的话 _submit_order 里 _margin_guard 一直是 None, 保证金硬门槛整个
    交易日静默缺席。CtpMarginGuard 没有模块级单例工厂, 直接构造, 保证金率和
    开关它自己从 ctp.margin_rate_default / ctp.margin_guard.enabled 读。

    资金不变式 G3b(2026-09-17 审计 / 裁决建议书 §2.1):``strict=True`` 时,
    即便 ``ec`` 没有 ``set_margin_guard`` 也 **fail-fast 拒启动**。原实现静默
    return None 的假设是「没有该方法的 client 必然是华鑫/XTQUANT 股票户」——
    这个假设在本函数被 CTP 专用注入路径(run_hft_engine._inject_ctp_margin_guard)
    调用时不成立:**调用方已按 ClientId("CTP") 取到 client**,拿不到注入接口
    只可能是跨通道 client 串位或 CTP client 被换成了不带该接口的实现 —— 两种
    情形下保证金门槛都会整场缺席, 必须与 DLG/EPG 注入失败同待遇拒绝启动。
    默认 ``strict=False`` 保留原分流语义, 供既有非 CTP 调用方(如有)不受影响。
    """
    if not hasattr(ec, "set_margin_guard"):
        if strict:
            account_id_txt = str(account_id or "(unknown)")
            logger.critical(
                "CtpMarginGuard 注入失败 (account_id=%s):目标 client 无 "
                "set_margin_guard 接口。该注入函数仅在 ClientId('CTP') 已取到 client 后"
                "调用,此情形意味着跨通道 client 串位或 CTP client 实现异常;拒绝继续启动"
                "以避免期货开仓保证金硬门槛整场缺席(资金不变式 G3b)。",
                account_id_txt,
            )
            raise RuntimeError(
                f"CtpMarginGuard 注入失败 (account_id={account_id_txt}):目标 exec client "
                f"无 set_margin_guard 接口(类型={type(ec).__name__})。该注入路径已在 "
                f"exec_engine 中按 ClientId('CTP') 取到 client,故此处缺失注入接口表明"
                f"CTP client 未正确装配。引擎拒绝启动以避免保证金门槛静默缺席。"
            )
        return None
    try:
        from my_trader_pkg.adapters.ctp.margin_guard import CtpMarginGuard

        mg = CtpMarginGuard()
        ec.set_margin_guard(mg)
        logger.info(
            "CtpMarginGuard 已注入 CTP exec_client 下单热路径 (account_id=%s)",
            account_id,
        )
        return mg
    except Exception as _mg_err:
        logger.critical(
            "CtpMarginGuard 注入失败 (account_id=%s)，拒绝继续启动以避免"
            "期货开仓保证金硬门槛整场缺席: %s",
            account_id,
            _mg_err,
        )
        raise RuntimeError(
            f"CtpMarginGuard 注入失败 (account_id={account_id})，引擎拒绝启动；"
            f"请检查 ctp.margin_rate_default / ctp.margin_guard.enabled 配置。"
            f"原始错误: {_mg_err}"
        ) from _mg_err


def _register_owning_account_id(ec: Any, account_id: str) -> None:
    """登记 exec client 归属账户 id（audit 2026-08-15，D 组预审 D-8）。

    emit 侧（成交回报路由到 per-account DailyLossGuard）与 subscribe 侧
    （position_feed.subscribe_trade）必须严格同源；登记失败时 emit 回退
    `_account_id` 可能与订阅键不同源 → 该账户成交被 DLG 过滤、日内亏损漏记。
    fail-fast 对齐 DLG/EPG/NEG 注入失败口径。
    """
    try:
        ec._owning_account_id = account_id
    except Exception as _owning_err:
        raise RuntimeError(
            f"exec client 无法登记 _owning_account_id (account_id={account_id!r}): "
            f"该账户成交将无法路由到 per-account DailyLossGuard（漏记风险），拒绝启动"
        ) from _owning_err


def wire_multi_account_guards(
    node: Any,
    exec_clients_by_account: dict[str, Any],
    hx_risk_cfg: Any,
    bridge: Any,
    dispatcher: Any,
    algo_executor: Any,
    *,
    emergency_stop_cb: Callable[[], None] | None = None,
    alert_cb: Callable[[dict[str, Any]], None] | None = None,
    cond_order_manager: Any = None,
) -> dict[str, dict[str, Any]]:
    """逐账户给 exec_client 挂 DailyLossGuard / EnginePositionGuard / NEG / AlgoExecutor。

    每账户一份**独立实例**(不共享)。``DailyLossGuard`` 的阈值**可按账户配**:
    取 ``hx_risk_cfg.max_daily_loss_by_account[account_id]``, 未列出的账户回落
    全局 ``hx_risk_cfg.max_daily_loss``(见下方构造点, R8-C-2 2026-09-21)。
    PositionFeed 的成交事件会分发给所有订阅的 guard。node 必须已 build
    (要摸 node.portfolio)。

    返回 {account_id: {"daily_loss": dlg, "engine_position": epg, ...}},
    没注入成功的 guard 在内层字典里缺席。
    """
    from my_trader_pkg.position.position_feed import get_position_feed

    # 2026-09-15 审计 A1: 登记 exec 账户键集合 —— 紧急全平 per-account 视图
    # (PortfolioAccess.get_all_positions_for_account) 的单账户引擎兜底判据。
    # fail-soft: 登记失败仅告警, 视图退回严格过滤 (不劣于旧行为)。
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        PortfolioAccess.get_instance().set_engine_account_keys(exec_clients_by_account.keys())
    except Exception as _pak_err:
        logger.warning(
            "PortfolioAccess.set_engine_account_keys 登记失败 (紧急全平 per-account "
            "将维持严格账户过滤): %s",
            _pak_err,
        )

    out: dict[str, dict[str, Any]] = {}
    for account_id, ec in exec_clients_by_account.items():
        per_account: dict[str, Any] = {}

        # 给 exec client 登记它归属的 account_id, 成交回报 emit_trade 才能路由
        # 到正确的 per-account DailyLossGuard。注意必须和下面 subscribe_trade
        # 用同一个 account_id 变量 —— emit 侧(execution_reporter/xttrader_client
        # 读 _owning_account_id)和 subscribe 侧的账户字符串必须严格同源,
        # 对不上的话成交路由不到 guard, 反而漏记。
        # audit 2026-08-15（D 组预审 D-8）：登记失败 fail-fast —— 旧实现 warning
        # 吞掉后 emit 回退 _account_id 可能与订阅键不同源，该账户成交被 DLG 过滤、
        # 日内亏损漏记。对齐 DLG/EPG/NEG 注入失败 fail-fast 口径。
        _register_owning_account_id(ec, account_id)

        # DailyLossGuard
        try:
            from my_trader_pkg.risk.daily_loss_guard import DailyLossGuard

            # R2-01 事实来源收敛（2026-09-19, 棘轮 code_debt_private_getattr 清偿）：
            # 本函数是 **per-account 真 guard 的唯一构造点**（兜底占位单例由模块级
            # ``get_daily_loss_guard()`` 工厂构造，从不经此处 —— 见下方 R2-01 段）。
            # 故「本实例是否全局兜底单例」是**本处构造期已知事实**，经 DLG 的
            # **公共构造契约**（``is_global_fallback`` 关键字参数）显式声明，并以
            # **同源变量**门控日结收益写入器挂载。
            #
            # ⚠️ 旧形态 ``getattr(dlg, "_is_global_fallback", False)`` 的问题
            # （正是棘轮所钉之型）：跨对象裸读私有属性 + 默认值兜底 ⇒ DLG 内该私有
            # 属性一旦改名，这里会**静默**取默认值 False，把「兜底单例」误判成
            # 「真 guard」——挂上日结写入器后幽灵组合收益将写进 dlg 的日结序列
            # （数据污染，不只是展示错）。事实本就来自本处的构造参数，回读属冗余
            # 的跨对象私有依赖，不提供任何本处未知的信息。
            is_global_fallback = False
            # R8-C-2（2026-09-21）: 日内亏损上限**按账户**取 —— 覆盖表命中用覆盖值,
            # 否则回落全局单值（docstring 承诺的「阈值可按账户配」由此落地）。
            # hx_risk_cfg 在本函数签名里是 ``Any``（鸭子类型：测试替身只实现被读
            # 字段），故对新增字段走**显式 None 判读**：字段缺席 ⇒ 无覆盖 ⇒ 回落
            # 全局 = 本特性未启用时的缺省行为, 不会把上限变成「不限」。
            _dlg_overrides = getattr(hx_risk_cfg, "max_daily_loss_by_account", None)
            account_max_daily_loss = (
                _dlg_overrides[account_id]
                if _dlg_overrides and account_id in _dlg_overrides
                else hx_risk_cfg.max_daily_loss
            )
            dlg = DailyLossGuard(
                max_daily_loss=account_max_daily_loss,
                auto_stop=hx_risk_cfg.daily_loss_auto_stop,
                account_id=account_id,
                is_global_fallback=is_global_fallback,
            )
            # 按账户订阅: DLG 只吃本账户成交, 别的账户不来串 realized_pnl;
            # EPG/NEG 仍是 account_id=None 聚合订阅, 语义不变
            get_position_feed().subscribe_trade(dlg.on_trade, account_id=account_id)
            get_position_feed().subscribe_corporate_action(
                dlg.prepare_corporate_action, account_id=account_id
            )
            if emergency_stop_cb is not None:
                try:
                    dlg._emergency_stop_cb = emergency_stop_cb
                except Exception as _escb_err:
                    logger.critical(
                        "DailyLossGuard._emergency_stop_cb 设置失败 (account_id=%s): %s "
                        "— 日内亏损硬止损回调断线, 硬限制触发时将无法带动紧急停机！",
                        account_id,
                        _escb_err,
                        exc_info=True,
                    )
            if alert_cb is not None:
                try:
                    dlg._alert_cb = alert_cb
                except Exception as _acb_err:
                    logger.error(
                        "DailyLossGuard._alert_cb 设置失败 (account_id=%s): %s "
                        "— 告警回调断线, 日内亏损触发时推不到 Web 前端！",
                        account_id,
                        _acb_err,
                        exc_info=True,
                    )
            ec.set_daily_loss_guard(dlg)
            bridge.set_daily_loss_guard_for_account(account_id, dlg)
            dispatcher.set_daily_loss_guard_for_account(account_id, dlg)
            logger.info(
                "DailyLossGuard 已注入 exec_client + EventBridge + Dispatcher "
                "(account_id=%s max_daily_loss=%s auto_stop=%s)",
                account_id,
                # 打**生效值**(可能来自 per-account 覆盖表), 否则日志会谎报该户阈值;
                # 直接用本处构造参数而非回读 dlg 属性(不引入对守卫对象的额外依赖)
                account_max_daily_loss,
                hx_risk_cfg.daily_loss_auto_stop,
            )
            per_account["daily_loss"] = dlg

            # ── R2-01（2026-09-17）：日结收益写入器装配 ──
            # 缺口：``PositionStore.record_daily_return`` 此前**零生产写入方**，
            # 导致 IPC ``returns_history`` / Web ``/api/risk/report`` 的 ``returns``
            # / AI 相关性工具全部恒空或恒降级。这里把真实写入方挂到
            # ``DLG._do_archive`` 跨日归档钩子（U1 裁决）。
            #
            # ⚠️ U1 关键边界：**只对真 per-account guard 挂**。
            # 本段位于 per-account 循环内，构造的 ``dlg`` 必然是
            # ``is_global_fallback=False``（全局兜底单例由模块级
            # ``get_daily_loss_guard()`` 构造，不经此处）——门控读的就是**本处
            # 构造时声明的同源变量** ``is_global_fallback``（见上方构造点注释），
            # 若将来把此处改成兜底单例则**不挂**，避免兜底单例
            # （``account_id="default"``、设计上恒无成交）把幽灵收益写进组合口径序列。
            #
            # 代码根 ``AGENTS.md`` D-8/E-1 实证：``adapters`` 深度导入 ``risk``
            # 触发 NT 冷启动 +76MB/~3x 耗时，故本模块**必须**走延迟 import
            # （与同段 DLG/EPG/NEG 的导入纪律一致），禁顶层 import。
            #
            # 失败语义：收益序列是可观测性/研究输入，**不是资金闸门** ——
            # 装配失败只警告降级（IPC 侧会如实返回 ``UNAVAILABLE``），
            # 不得 fail-fast 拖垮启动（DLG 本体失败才 fail-fast，见上 except）。
            if is_global_fallback:
                logger.warning(
                    "R2-01 日结收益写入器未挂载：DailyLossGuard(account_id=%s) 被标记为"
                    "全局兜底单例（设计上恒无成交），挂载会产生幽灵组合收益",
                    account_id,
                )
            else:
                try:
                    from my_trader_pkg.risk.daily_return_writer import DailyReturnWriter

                    dlg.set_daily_return_writer(DailyReturnWriter())
                    logger.info(
                        "R2-01 日结收益写入器已挂载 DLG._do_archive (account_id=%s)",
                        account_id,
                    )
                except Exception as _drw_err:
                    logger.warning(
                        "R2-01 日结收益写入器装配失败 (account_id=%s，不阻断启动；"
                        "IPC returns_history 将如实返回 UNAVAILABLE): %s",
                        account_id,
                        _drw_err,
                    )
        except Exception as _dlg_err:
            # DLG 是核心资金守卫, 注入失败必须 fail-fast, 不能吞异常带病跑。
            # 教训: 以前只打 warning, exec_client._daily_loss_guard 停留在默认
            # None, 而风控流水线 _resolve_guard 见 client 有该属性(值 None)就
            # 返回 None 不回退全局兜底, _make_guard_check 对 None 守卫直接放行
            # —— 日内亏损硬限制整个交易日静默缺席。另外 DLG.__init__ 跨日恢复
            # 失败时会主动 raise, 本意就是"禁止启动、先修持久化数据",
            # 这里必须把这个意图传导出去而不是按住。
            logger.critical(
                "DailyLossGuard 注入失败 (account_id=%s)，拒绝继续启动以避免"
                "日内亏损硬限制整场缺席: %s",
                account_id,
                _dlg_err,
            )
            raise RuntimeError(
                f"DailyLossGuard 注入失败 (account_id={account_id})，引擎拒绝启动；"
                f"请修复持久化数据（daily_pnl 表 / MT_STATE_DB）后重启。"
                f"原始错误: {_dlg_err}"
            ) from _dlg_err

        # EnginePositionGuard
        try:
            from my_trader_pkg.risk.engine_position_guard import EnginePositionGuard

            epg = EnginePositionGuard(account_id=account_id)
            get_position_feed().subscribe_trade(epg.on_trade)
            epg.set_nt_portfolio_ref(lambda: node.portfolio, cache_ref=lambda: node.cache)
            ec.set_engine_position_guard(epg)
            dispatcher.set_engine_position_guard_for_account(account_id, epg)
            logger.info(
                "EnginePositionGuard 已注入 exec_client (account_id=%s)",
                account_id,
            )
            per_account["engine_position"] = epg
        except Exception as _epg_err:
            # 同 DLG: EPG 注入失败也 fail-fast, 否则 None 守卫被流水线直接放行,
            # 单标的仓位硬限制整场缺席
            logger.critical(
                "EnginePositionGuard 注入失败 (account_id=%s)，拒绝继续启动以"
                "避免单标的仓位硬限制整场缺席: %s",
                account_id,
                _epg_err,
            )
            raise RuntimeError(
                f"EnginePositionGuard 注入失败 (account_id={account_id})，"
                f"引擎拒绝启动；请修复 engine_today_buy 表 / MT_STATE_DB / "
                f"risk.engine_position 配置后重启。原始错误: {_epg_err}"
            ) from _epg_err

        # NEG 是组合级单例, 所有账户共享一个实例。必须注进下单热路径
        # (_pre_trade_risk_check 里调 check_can_trade), 不然净敞口/回撤/行业
        # 集中度只有事后定时器在查, 下单时根本不拦。
        try:
            from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

            _neg = get_net_exposure_guard()
            ec.set_net_exposure_guard(_neg)
            logger.info(
                "NetExposureGuard 已注入 exec_client 下单热路径 (account_id=%s)",
                account_id,
            )
            per_account["net_exposure"] = _neg

            # 注入 NEG 后马上设 _initial_equity 当回撤基准。以前 set_initial_equity
            # 只有 bench 和单测在调, 生产路径 _initial_equity 永远是 0, 回撤公式
            # (peak - equity) / peak 在 peak 恒 0 时永远算出 0%, 整场静默缺席。
            # 这里同步设失败也没关系(NAV 可能还没就绪), NEG 会在 NAVActor 推来
            # 第一份资金快照后自己补。
            _wire_neg_initial_equity(_neg, account_id)

            # 把 NT 合约 cache 给 NEG 当期货乘数源(get_multiplier 读
            # FuturesContract.multiplier)。这段是给期货预埋的, 独立 try,
            # 千万别并进上面 NEG 的 fail-fast —— 失败不能拖垮纯 A 股链路。
            # 对纯 A 股是零行为: cache 里没期货合约, 而且 NEG 只有注入了
            # CtpPositionLedger 之后才会去查这个 cache。
            try:
                nt_cache = getattr(node, "cache", None)
                if nt_cache is not None and hasattr(_neg, "set_instrument_cache"):
                    _neg.set_instrument_cache(nt_cache)
                    logger.info(
                        "NetExposureGuard 已注入 NT cache 作期货乘数源 (account_id=%s)",
                        account_id,
                    )
            except Exception as _neg_cache_err:
                logger.warning(
                    "NEG 期货乘数 cache 注入失败 (account_id=%s,不阻断启动): %s",
                    account_id,
                    _neg_cache_err,
                )
        except Exception as _neg_err:
            # 同 DLG/EPG: NEG 注入失败 fail-fast, 否则净敞口/回撤/行业集中度
            # 三道硬限制整场缺席
            logger.critical(
                "NetExposureGuard 注入 exec_client 失败 (account_id=%s)，"
                "拒绝继续启动以避免净敞口/最大回撤/行业集中度硬限制整场缺席: %s",
                account_id,
                _neg_err,
            )
            raise RuntimeError(
                f"NetExposureGuard 注入失败 (account_id={account_id})，"
                f"引擎拒绝启动；请检查 risk.net_exposure 配置 / position_store "
                f"健康 / position_cost_ledger 初始化。原始错误: {_neg_err}"
            ) from _neg_err

        # AlgoExecutor
        try:
            ec.set_algo_executor(algo_executor)
            logger.info("AlgoExecutor 已注入 exec_client (fill 回注链路)")
            per_account["algo_executor"] = algo_executor
        except Exception as _ae_err:
            logger.warning("AlgoExecutor 注入失败: %s", _ae_err)

        # ConditionalOrderManager 的接线分两半, 别改错:
        # - 反向引用 ec._cond_order_manager 要给**所有**账户 —— 以前整块被
        #   first_account 门控, 非首账户 client 上没这个引用, 对账后的条件单
        #   同步(_sync_conditional_orders_after_reconcile)对它们静默失效;
        # - set_execution_client / set_event_bridge / guard 注入只给首账户 ——
        #   cond_mgr 是组合级单例, 只持一份 _exec_client/_daily_loss_guard
        #   引用, 每个账户都调会变成"最后账户覆盖", 反而绑错。
        if cond_order_manager is not None:
            try:
                # 缺这行赋值, 对账兜底会恒早返回
                ec._cond_order_manager = cond_order_manager
                if account_id == _first_account(exec_clients_by_account):
                    cond_order_manager.set_execution_client(ec)
                    cond_order_manager.set_event_bridge(bridge)
                    if per_account.get("daily_loss") is not None:
                        cond_order_manager.set_daily_loss_guard(per_account["daily_loss"])
                    if per_account.get("engine_position") is not None:
                        cond_order_manager.set_position_guard(per_account["engine_position"])
                    logger.info("ConditionalOrderManager 已注入 exec_client + guards")
                else:
                    logger.info(
                        "ConditionalOrderManager 反向引用已注入非首账户 exec_client (account=%s)",
                        account_id,
                    )
            except Exception as _cm_err:
                logger.warning("ConditionalOrderManager 注入失败: %s", _cm_err)

        # CtpMarginGuard 只认 CTP 期货账户, 非 CTP client 在函数内自动跳过
        _mg = _wire_ctp_margin_guard(ec, account_id)
        if _mg is not None:
            per_account["margin"] = _mg

        out[account_id] = per_account

    return out


def wire_execution_callbacks(
    exec_clients_by_account: dict[str, Any],
    dispatcher: Any,
    *,
    bridge: Any = None,
) -> None:
    """把每账户 ExecutionClient 的 web 管控方法注入 CommandDispatcher。

    没这一步的话 dispatcher._execs 是空的, OrderHandler/RiskHandler 拿
    callback 全是 None, web 上的 close_position / reverse_position /
    cancel_all_orders / cancel_order / modify_order 一律 fail-closed 报
    "execution not wired"(自动紧急停机不受影响, 它直连 cancel_all_pending)。

    要在 wire_multi_account_guards 之后调(exec_client 就绪、guard 已注入)。
    目前接的就是上面那五个方法; submit_order 特意不走这条简化通道 ——
    它必须过完整风控 pipeline 验证。改单走 ec.modify_order_by_id(内部
    先撤后下, 重提单走完整下单风控), IPC 层不另搓一套风控。

    BLK-01 修复 (2026-07-16): 增加 ``bridge`` 参数解锁 web 触发的
    ``POST /api/backtest/run`` / ``backtest_cancel`` IPC 链路。backtest 回调
    注入本体已拆到 :func:`wire_backtest_callbacks`(不依赖任何 exec client);
    本函数保留 ``bridge`` 形参只为兼容旧调用方, 传入时末尾委托调用它。
    J-1 (audit 2026-08-15): 末尾另调用 ``wire_after_hours_trading`` 完成
    盘后固定价格交易管理器构造与注入（有 exec client 才注入, 无则 fail-closed）。
    注意: 无 exec client 时本函数会 early-return, **不**负责 backtest 回调
    —— fake-quotes/无凭证 dev 模式下调用方(run_hft_engine)必须另行无条件
    调 ``wire_backtest_callbacks``, 否则 web 回测全链路 fail-closed (P0)。
    """
    if dispatcher is None:
        logger.info("跳过 execution callbacks 注入 (dispatcher 为 None)")
        return
    if not exec_clients_by_account and bridge is None:
        logger.info("跳过 execution callbacks 注入 (无 exec_client 且 bridge 为 None)")
        return
    if not exec_clients_by_account:
        # fake-quotes / 无真实交易通道场景: 没有 per-account 管控 callback 可注,
        # 但 backtest_run / backtest_cancel 不依赖 exec_client, 仍须走下面的
        # bridge 注入分支 —— 否则 web POST /api/backtest/run 在 Engine 侧
        # on_backtest_run 取 cb 恒 None, 被当 structural 未接线拒掉 (502)。
        logger.info("execution callbacks: 无 exec_client, 仅注入 backtest callback (bridge 模式)")

    # 这些都是 async method, dispatcher 那边 _await_result 会自适应 awaitable
    def _build_callbacks(ec: Any) -> dict[str, Any]:
        # BS-V02（独立复核 20260929）: 急停豁免形参的**装配期能力探测**。
        # ``allow_when_halted`` 只存在于 xtquant 便捷接口（XtQuantConvenienceMixin）；
        # 华鑫/CTP 的 ``close_position`` 是固定 5 参签名（无 **kwargs）。#6577 在
        # emergency=True 时**无条件**追加该关键字，令这些通道的 Web 一键全平从
        # 「可用」变为 TypeError → error ack → HTTP 503（应急离场被阻断，虽
        # fail-closed 不反向下单，仍属回归）。此处按能力分流，探测只在装配期做
        # 一次（非下单热路径），不支持者回落到与本修复前逐字节相同的普通调用。
        _cp_callable = getattr(ec, "close_position", None)
        _supports_halt_exempt = False
        if _cp_callable is not None:
            try:
                _supports_halt_exempt = (
                    "allow_when_halted" in inspect.signature(_cp_callable).parameters
                )
            except (TypeError, ValueError):
                _supports_halt_exempt = False

        # 用默认参数把 ec 锁进闭包, 防 late binding
        def _close_position(
            *,
            symbol: str,
            side: str,
            quantity: int | None = None,
            emergency: bool = False,
            _ec: Any = ec,
            _halt_exempt_ok: bool = _supports_halt_exempt,
        ) -> Any:
            # BS-S10（业务状态专项 20260928）: 应急平仓编排（Web 一键全平阶段 3）
            # 带 emergency=True —— 急停豁免（平仓=风险缩减，A 股现金账户恒 SELL
            # 存量持仓）。旧实现阶段 1 置 halt 后阶段 3 被自己拦截，全平自锁。
            # emergency 缺省 False：普通平仓路径保持急停拦截语义不变；豁免参数
            # 仅在 emergency=True **且通道具备该形参** 时追加（BS-V02：不具备时
            # 回落普通调用，保既有通道可用；EA-A1-01 同族「按能力分流」教训）。
            if emergency and _halt_exempt_ok:
                return _ec.close_position(
                    symbol=symbol,
                    side=side,
                    quantity=quantity,
                    allow_when_halted=True,
                )
            if emergency and not _halt_exempt_ok:
                # 通道不支持豁免形参：可见地留痕（应急平仓仍走该通道原生语义，
                # 不因缺形参而断链）。与 _cancel_order 的 hasattr 分流同款纪律。
                logger.warning(
                    "应急平仓豁免不可用：通道 %s 的 close_position 无 allow_when_halted 形参，"
                    "回落普通平仓调用（BS-V02）",
                    type(_ec).__name__,
                )
            return _ec.close_position(symbol=symbol, side=side, quantity=quantity)

        def _reverse_position(
            *, symbol: str, current_side: str, quantity: int | None = None, _ec: Any = ec
        ) -> Any:
            return _ec.reverse_position(symbol=symbol, current_side=current_side, quantity=quantity)

        def _cancel_all_orders(_ec: Any = ec) -> Any:
            return _ec.cancel_all_pending()

        def _cancel_order(*, order_id: str, _ec: Any = ec) -> Any:
            # 注意调 cancel_order_by_id 不是 cancel_order —— 后者是 NT 框架契约
            # LiveExecutionClient.cancel_order(command) -> None 的覆写,
            # web 路径不能直接碰
            # EA-A1-01 (audit 2026-09-16): xtquant 通道客户端没有 cancel_order_by_id,
            # 单笔撤单是等价便捷接口 cancel_single_pending(order_id) —— 此前硬调
            # cancel_order_by_id 令单通道发行版 Web 单笔撤单恒 AttributeError 断链;
            # 按能力分流, 防未来通道接口漂移再次断链。
            if hasattr(_ec, "cancel_order_by_id"):
                return _ec.cancel_order_by_id(order_id=order_id)
            return _ec.cancel_single_pending(order_id=order_id)

        def _modify_order(
            *, order_id: str, new_price: Any = None, new_quantity: Any = None, _ec: Any = ec
        ) -> Any:
            # 同上, 调 modify_order_by_id 而不是 NT 契约的 modify_order(command)
            return _ec.modify_order_by_id(
                order_id=order_id, new_price=new_price, new_quantity=new_quantity
            )

        return {
            "close_position": _close_position,
            "reverse_position": _reverse_position,
            "cancel_all_orders": _cancel_all_orders,
            "cancel_order": _cancel_order,
            "modify_order": _modify_order,
        }

    first_callbacks: dict[str, Any] | None = None
    first_account_id: str | None = None
    first_ec: Any = None
    for account_id, ec in exec_clients_by_account.items():
        if ec is None:
            continue
        callbacks = _build_callbacks(ec)
        try:
            dispatcher.set_execution_callbacks_for_account(account_id, callbacks)
            logger.info(
                "execution callbacks 已注入 dispatcher (account_id=%s, methods=%s)",
                account_id,
                sorted(callbacks.keys()),
            )
            if first_callbacks is None:
                first_callbacks = callbacks
                first_account_id = account_id
                first_ec = ec
        except Exception as _wec_err:
            # 注入失败只 warning 不拦启动: web 管控降级成 fail-closed 但主链路
            # 无碍, 硬风险守卫的 fail-fast 在 wire_multi_account_guards 早就做完了
            logger.warning(
                "execution callbacks 注入失败 (account_id=%s): %s",
                account_id,
                _wec_err,
            )

    # 全局兜底: 把第一个账户的 callbacks 也注入全局 _execs。老的 web client /
    # 单账户部署 payload 里不带 account_id(或带保留词 "default"),
    # dispatcher._get_exec_callback 那时不查按账户表而是落全局 —— 不铺这层
    # 兜底它们全都 wire 不上。多账户想精确路由, payload 显式带 account_id 即可。
    if first_callbacks is not None:
        try:
            dispatcher.set_execution_callbacks(first_callbacks)
            logger.info(
                "execution callbacks 全局兜底已注入 dispatcher "
                "(default_account=%s, methods=%s)；payload 显式带 account_id 即可精确路由",
                first_account_id,
                sorted(first_callbacks.keys()),
            )
        except Exception as _wec_err:
            logger.warning("execution callbacks 全局兜底注入失败: %s", _wec_err)

    # J-1 (audit 2026-08-15): 盘后固定价格交易整链接线。AfterHoursTradingManager
    # 此前全仓零生产构造方, dispatcher._after_hours_manager 恒 None, AI/Web 盘后
    # 入口全部 fail-closed「未接线」。下单安全链与 algo_executor 子单同款:
    # manager 内部 15:05-15:30 严格交易日窗口 + 收盘价约束, exec client 的
    # submit_limit_order 自带急停拦截与 XTQUANT_ALLOW_LIVE_TRADING dry-run 门控。
    wire_after_hours_trading(exec_clients_by_account, dispatcher)
    # R8 G4 裁决接线 (2026-09-08): 四死链模块引擎装配 —— set_*_manager 此前
    # 全仓零生产调用方, AI/Web 入口恒 fail-closed「未接线」。
    wire_execution_managers(exec_clients_by_account, dispatcher)
    _wire_conditional_leg_cancel(exec_clients_by_account, dispatcher)

    # BLK-01 修复 (2026-07-16): backtest 回调委托给 wire_backtest_callbacks。
    # 拆出去的原因见该函数 docstring: backtest 回调不依赖 exec client,
    # 无凭证部署的调用方需要在 exec client 守卫之外单独装配它。
    wire_backtest_callbacks(dispatcher, bridge)


def _pick_exec_for_conditional_cancel(exec_clients_by_account: dict[str, Any]) -> Any:
    """优先 XTQUANT 客户端（单通道发行）；否则取第一个非空 exec."""
    for account_id, ec in exec_clients_by_account.items():
        if ec is None:
            continue
        cid = str(account_id or "")
        ec_id = str(ec.id) if hasattr(ec, "id") else ""
        blob = f"{cid} {ec_id}".upper()
        if "XTQUANT" in blob:
            return ec
    for ec in exec_clients_by_account.values():
        if ec is not None:
            return ec
    return None


def wire_corporate_action_conditional_invalidation(
    exec_clients_by_account: dict[str, Any],
    cond_service: Any,
) -> bool:
    """R8-A-2 (2026-09-21): 公司行为 → 条件单自动失效接线。

    除权成功后同标的活跃条件单须失效 —— 条件单携带绝对触发价
    （``trigger_price``）或以除权前成交锚点百分比定价（``entry_fill × (1±pct)``），
    除权日价格腰斩会**立即误触发**（真金成交损失）或**永不触发**（保护失效）。

    宿主 ``ConditionalService.invalidate_instrument``（注释自述「合约退市/
    除权除息 自动失效」）此前**全仓零生产调用方**（仅测试与文档引用），
    ``CorporateActionService.apply`` 与条件单子系统无任何联动 —— 本函数补装配侧接线。

    Parameters
    ----------
    exec_clients_by_account : dict
        执行客户端表（含 CTP 的超集或原始表均可，取「优先 XTQUANT」那个）。
    cond_service : Any
        ``ConditionalService`` 实例（dispatcher.conditional_service）。

    Returns
    -------
    bool
        是否接线成功。``False`` = 未接线（条件单失效不可用）。
    """
    if cond_service is None or not exec_clients_by_account:
        # 无执行客户端（dev/fake-quotes 模式）不算异常, 不刷告警。
        return False
    ec = _pick_exec_for_conditional_cancel(exec_clients_by_account)
    setter = getattr(ec, "set_conditional_order_invalidator", None) if ec is not None else None
    if not callable(setter):
        logger.warning(
            "公司行为→条件单失效 未接线: 执行客户端(%s)无 set_conditional_order_invalidator "
            "—— 除权日条件单可能误触发或失效",
            type(ec).__name__ if ec is not None else "None",
        )
        return False
    setter(cond_service.invalidate_instrument)
    logger.info("公司行为→条件单失效 已接线 (R8-A-2): 除权成功即失效同标的活跃条件单")
    return True


def _wire_conditional_leg_cancel(
    exec_clients_by_account: dict[str, Any],
    dispatcher: Any,
) -> None:
    """把 exec.cancel_order 接到条件单桥，并补撤 restore 时推迟的剩余腿."""
    if dispatcher is None or not exec_clients_by_account:
        return
    if not hasattr(dispatcher, "conditional_service"):
        return
    svc = dispatcher.conditional_service
    if svc is None:
        return
    if not hasattr(svc, "bridge"):
        return
    bridge = svc.bridge
    if bridge is None:
        return
    ec = _pick_exec_for_conditional_cancel(exec_clients_by_account)
    if ec is None:
        return

    def _cancel_cmd(command: Any, _ec: Any = ec) -> Any:
        return _ec.cancel_order(command)

    attach = bridge.attach_exec_cancel
    attach(_cancel_cmd)
    flush_deferred = bridge.flush_deferred_cancels
    flush_deferred()
    retry = svc.retry_orphan_cancels
    retry()
    logger.info("条件单 cancel_legs 已接到 exec.cancel_order（重启拆腿可触柜）")


def wire_execution_managers(exec_clients_by_account: dict[str, Any], dispatcher: Any) -> None:
    """R8 G4 裁决接线 (2026-09-08, 用户裁决「保留+修复+接线」): 四死链模块引擎装配.

    此前 ``set_overnight_manager`` / ``set_ipo_manager`` / ``set_reverse_repo_manager``
    / ``set_funds_manager`` 全仓零生产调用方, Web/AI 命令面(special_handler
    on_overnight_* / on_ipo_* / on_reverse_repo_* / on_funds_*)恒 fail-closed
    「未接线」。本函数在 ``wire_execution_callbacks`` 末尾按 after_hours 先例
    (J-1/AHT-01 同口径) 构造注入: 无执行通道或单项构造失败 → 该项维持
    fail-closed 只打 warning 不拦启动。

    账户口径: handler 槽位为全局单槽, 故统一用**第一账户**的执行客户端构造
    (与 after_hours 全局兜底槽一致); 多账户按 payload 路由的扩展留待独立批。

    - overnight: submit_order_cb 闭包走便捷 ``submit_limit_order``(经急停/
      live 门控/审计; MARKET 预埋单无价 fail-closed 拒交); cancel 为 PENDING
      本地取消语义, 不需柜台回调。
    - ipo: 柜台额度优先(``query_ipo_purchase_limit`` → query_new_purchase_limit,
      BUG-05 权威源); IPO 列表官方 ``query_ipo_list`` → query_ipo_data 摊平。
    - reverse_repo: 行情 cb 走 MarketDataView rich quote(bid_price_1/last_price,
      BUG-04 张口径下单); 可用资金 cb 走 XtQuantFundQueryProvider。
    - funds: 余额走 XtQuantFundQueryProvider(C-T3-01 直读柜台字段口径);
      转账走便捷 ``funds_transfer``(bank_transfer_in/out, XT_BANK_NO/
      XT_BANK_ACCOUNT 未配置 fail-closed 拒转, dry-run 一律拒)。

    不在本批: ``set_fof_manager`` —— fof 域裁决面 (2026-09-08 R8 G4/G5 尾项
    终裁: fof_manager 保留未激活标注, IPC 契约面活着, 激活=真实消费面出现时
    在此接线); multi_account_router 已随裁决退役删除 (零装配零消费)。
    """
    if not exec_clients_by_account or dispatcher is None:
        return
    first = next((ec for ec in exec_clients_by_account.values() if ec is not None), None)
    if first is None:
        return

    # ① OvernightOrderManager(隔夜预埋单)
    try:
        from my_trader_pkg.execution.overnight_orders import OvernightOrderManager

        def _overnight_submit_cb(
            symbol: str, side: str, quantity: int, price: float | None = None
        ) -> Any:
            if price is None:
                return {
                    "success": False,
                    "error": "预埋单自动提交仅支持限价单(price 缺失, MARKET 不自动提交)",
                }
            return first.submit_limit_order(
                symbol=symbol, side=side, quantity=int(quantity), price=float(price)
            )

        _overnight_mgr = OvernightOrderManager(
            execution_client=first, submit_order_cb=_overnight_submit_cb
        )
        dispatcher.set_overnight_manager(_overnight_mgr)
        # 盲审 B1: 必须拉起自动提交定时器(_timer_loop), 否则 place_order 落库后
        # 无人提交 —— 装配在 _run 协程内, 必有运行中 loop。task 强引用由
        # mgr._timer_task 持有(mgr 又被 dispatcher 槽位持有), 无 GC 中断风险。
        import asyncio  # 局部 import(模块顶层仅 TYPE_CHECKING 导入, 同 :1230 先例)

        try:
            asyncio.get_running_loop().create_task(_overnight_mgr.start())
            logger.info("OvernightOrderManager 已注入并启动自动提交定时器 (账户=第一账户)")
        except RuntimeError:  # 无运行中 loop(仅非引擎上下文): 注入保留, 定时器不启动
            logger.warning(
                "OvernightOrderManager 已注入但定时器未启动(无运行中事件循环) —— "
                "预埋单将不会自动提交"
            )
        except Exception as _timer_err:
            # EA-A1-05 (audit 2026-09-16): 定时器启动异常 ≠ 装配失败 —— manager
            # 已在 dispatcher 槽位, 预埋单可落库却无人提交; 此前被外层误记
            # 「装配失败 fail-closed」, 与真实状态相反, 误导排障。
            logger.error(
                "OvernightOrderManager 已注入但定时器启动异常 —— 预埋单将不会自动提交: %s",
                _timer_err,
            )
    except Exception as e:
        logger.warning("OvernightOrderManager 装配失败（预埋单 fail-closed）: %s", e)

    # ② IPOSubscriptionManager(新股/新债申购)
    try:
        from my_trader_pkg.execution.ipo_subscription import IPOSubscriptionManager

        # 柜台额度权威源 + 官方 IPO 列表源(仅 xtquant 便捷面具备; 其它通道退化估算)
        quota_cb = getattr(first, "query_ipo_purchase_limit", None)
        data_client = first if hasattr(first, "query_ipo_list") else None
        dispatcher.set_ipo_manager(
            IPOSubscriptionManager(
                execution_client=first,
                data_client=data_client,
                quota_query_cb=quota_cb,
            )
        )
        logger.info(
            "IPOSubscriptionManager 已注入 dispatcher (柜台额度=%s, 官方列表=%s)",
            "on" if quota_cb else "off",
            "on" if data_client else "off",
        )
    except Exception as e:
        logger.warning("IPOSubscriptionManager 装配失败（IPO 申购 fail-closed）: %s", e)

    def _rich_get(rich: Any, name: str) -> Any:
        return getattr(rich, name, None)

    # 盲审 N4: provider 一次构造、逆回购/银证转账两处复用。③ 构造前失败时
    # _fund_provider 不存在 —— ④ 显式判 None 跳过, 不得 NameError
    # (24h 审计 20260908 午间轮: 旧形态 NameError 被 ④ 自身 except 吞掉,
    # 仅表现为误导性装配失败日志)。
    _fund_provider: Any = None
    # EA-A1-02 (audit 2026-09-16): ③/④ 只在首位客户端为 xtquant 通道时装配。
    # XtQuantFundQueryProvider 构造即 activate() 覆盖全局 FundQueryProvider
    # 单例 (last-writer-wins)；非 xtquant 首位客户端 is_available 恒 False, 会以
    # 死 provider 顶掉全局余额查询（华鑫首位双通道/CTP-only 部署下 NAV/银证
    # 转账余额全退化, 静默陈旧）。
    _first_is_xtquant = hasattr(first, "_xt_trader")

    # ③ ReverseRepoManager(逆回购, BUG-04 张口径)
    try:
        if not _first_is_xtquant:
            logger.info("首位 exec client 非 xtquant 通道, 跳过逆回购/银证转账资金 provider 装配")
            return None
        from my_trader_pkg.adapters.xtquant.fund_query import XtQuantFundQueryProvider
        from my_trader_pkg.env_utils import env_float
        from my_trader_pkg.execution.reverse_repo import ReverseRepoManager
        from my_trader_pkg.market.market_data_view import get_market_data_view

        def _repo_quote_cb(instrument_id: str) -> dict[str, Any] | None:
            try:
                rich = get_market_data_view().get_rich_quote(instrument_id)
                if rich is None:
                    return None
                # 单点 getattr(棘轮 code_debt_fund_getattr_default 只减不增):
                # rich quote 字段面不承诺恒在, 缺字段按 None 降级。
                return {
                    "bid_price_1": _rich_get(rich, "bid_price_1"),
                    "last_price": _rich_get(rich, "last_price"),
                }
            except Exception:
                return None

        # 盲审 N4: provider 一次构造、逆回购/银证转账两处复用 —— 避免每次查询
        # 新建 provider 反复覆盖全局单例(last-writer-wins)。
        # XtQuantLiveExecClient 恒有 _account_id(convenience mixin 类级注解), 直连
        _fund_provider = XtQuantFundQueryProvider(client=first, account_id=first._account_id)

        def _repo_available_fund_cb() -> float:
            # HuaxinFundBalance dataclass 恒有 available_fund 字段, 直连
            return float(_fund_provider.query_fund_balance().available_fund)

        _reserve = env_float("MT_REPO_RESERVE_AMOUNT", 10000.0)
        dispatcher.set_reverse_repo_manager(
            ReverseRepoManager(
                execution_client=first,
                reserve_amount=_reserve,
                get_quote_cb=_repo_quote_cb,
                get_available_fund_cb=_repo_available_fund_cb,
            )
        )
        logger.info("ReverseRepoManager 已注入 dispatcher (张口径, reserve=%.0f)", _reserve)
    except Exception as e:
        logger.warning("ReverseRepoManager 装配失败（逆回购 fail-closed）: %s", e)

    # ④ FundsTransferManager(银证转账)
    try:
        from my_trader_pkg.execution.funds_transfer import FundsTransferManager

        if _fund_provider is None:
            logger.warning("FundsTransferManager 装配跳过: 逆回购 provider 未就绪 (③ 装配失败)")
        else:
            dispatcher.set_funds_manager(
                FundsTransferManager(execution_client=first, fund_query_provider=_fund_provider)
            )
            logger.info(
                "FundsTransferManager 已注入 dispatcher (余额=Provider, 转账=bank_transfer)"
            )
    except Exception as e:
        logger.warning("FundsTransferManager 装配失败（银证转账 fail-closed）: %s", e)


def wire_after_hours_trading(exec_clients_by_account: dict[str, Any], dispatcher: Any) -> None:
    """J-1 (audit 2026-08-15) + AHT-01/AHT-02 (24h 审计 2026-08-16): 按账户构造并注入
    AfterHoursTradingManager（盘后固定价格交易）.

    此前 ``ipc_dispatcher.set_after_hours_manager`` 全仓零生产调用方, AI/Web
    盘后入口恒 fail-closed「未接线」。由 ``wire_execution_callbacks`` 在装配
    末尾调用: 有执行通道则构造注入, 无通道或构造失败维持 fail-closed 只打
    warning 不拦启动（与 ConditionalOrderManager / backtest 回调装配同口径）。

    AHT-01: 旧实现绑定首个 client —— 双通道部署下盘后单恒发第一通道, 与
    payload 账户路由无关 (对账户 B 的盘后委托落到账户 A 通道)。改为
    per-account manager 表 + 全局兜底槽 (第一账户, 兼容旧 client 无
    account_id), 语义对齐 ``_get_exec_callback``。

    AHT-02: 收盘价来源必须带当日新鲜度校验 —— 停牌/全天无成交标的的行情
    快照可能来自前一日 (b83627c2f 只给 manager 缓存加了交易日键, 源头层
    同一失效模式残留), 陈旧价格在涨跌幅内可被柜台接受。时间戳 (timestamp_ns
    / ts_event / ts_init) 的 CN 民用日期不等于当前交易日时返回 None,
    manager 下单时 fail-closed 拒绝该笔盘后单。
    """
    if not exec_clients_by_account or dispatcher is None:
        return
    try:
        from my_trader_pkg.execution.after_hours_trading import AfterHoursTradingManager

        def _get_close_price(instrument_id: str) -> float | None:
            try:
                from datetime import datetime as _dt

                from my_trader_pkg.common.tz_utils import CN_TZ, now_cn
                from my_trader_pkg.market.market_data_view import get_market_data_view

                rich = get_market_data_view().get_rich_quote(instrument_id)
                last = getattr(rich, "last_price", None) if rich is not None else None
                if last is None:
                    return None
                ts_ns = (
                    getattr(rich, "timestamp_ns", None)
                    or getattr(rich, "ts_event", None)
                    or getattr(rich, "ts_init", None)
                )
                if ts_ns is None or int(ts_ns) <= 0:
                    return None  # 无时间戳 → 无法证明新鲜 → fail-closed
                quote_date = _dt.fromtimestamp(int(ts_ns) / 1e9, tz=CN_TZ).date()
                if quote_date != now_cn().date():
                    logger.warning(
                        "盘后收盘价: %s 行情时间戳非当日 (%s), 拒绝取价",
                        instrument_id,
                        quote_date,
                    )
                    return None
                return float(last)
            except Exception:
                return None

        _first_manager = None
        for _account_id, _ec in exec_clients_by_account.items():
            if _ec is None:
                continue
            _mgr = AfterHoursTradingManager(
                execution_client=_ec,
                get_close_price_cb=_get_close_price,
            )
            dispatcher.set_after_hours_manager_for_account(_account_id, _mgr)
            # BUG-06 (R8 G4 2026-09-08): 注册模块级成交路由表 —— on_stock_trade
            # 回调经 notify_after_hours_fill 按账户记账真实成交。
            from my_trader_pkg.execution.after_hours_trading import (
                register_after_hours_manager,
            )

            register_after_hours_manager(_account_id, _mgr)
            if _first_manager is None:
                _first_manager = _mgr
        if _first_manager is not None:
            dispatcher.set_after_hours_manager(_first_manager)
        logger.info(
            "AfterHoursTradingManager 已按账户注入 dispatcher (accounts=%s)",
            sorted(exec_clients_by_account),
        )
    except Exception as e:
        logger.warning("AfterHoursTradingManager 装配失败（盘后固定价 fail-closed）: %s", e)


def wire_backtest_callbacks(dispatcher: Any, bridge: Any = None) -> None:
    """BLK-01 修复 (2026-07-16): 注入 backtest_run / backtest_cancel callback。

    此前 create_backtest_callbacks 工厂已存在但装配线从未调它, 导致 web 触发
    的 POST /api/backtest/run 在 Engine 侧 on_backtest_run 取 cb 必为 None,
    IPC ack 永远 success=False。walkforward/grid 走 Web 进程内 asyncio.to_thread
    不经 IPC, 所以那两条路可用; 唯独普通单次回测走 IPC 死锁。

    2026-08-04 P0 修复: 从 wire_execution_callbacks 内部拆出为独立函数。
    原注入逻辑被 run_hft_engine 的 ``if cross_cut_clients:`` 守卫罩住,
    fake-quotes / 无券商凭证 dev 模式下该 dict 为空 → 整段跳过 → 所有
    回测提交立即 FAILED(「回测暂不可用：理论上 dispatcher 启动时已注入
    此回调」)。backtest 回调只依赖 bridge 不依赖任何 exec client, 故调用方
    必须无条件调用本函数(仅保留 bridge/dispatcher 判空)。
    """
    if bridge is None or dispatcher is None:
        # bridge=None: 单测 / 无 IPC 部署可省; dispatcher=None: 防御性跳过
        return
    try:
        from my_trader_pkg.adapters.backtest_runner import create_backtest_callbacks

        bt_callbacks = create_backtest_callbacks(bridge)
        # backtest 回调不依赖具体账户, 走全局兜底表 _execs。
        # 2026-08-07 修复: 历史上此处用 set_execution_callbacks
        # (`self._execs = dict(callbacks)` 整表替换语义), 会把
        # wire_execution_callbacks 先注入的 5 个管控回调 (close_position /
        # reverse_position / cancel_all_orders / cancel_order / modify_order)
        # 全部 wipe, 单账户部署下 Web 管控指令一律 fail-closed。改用
        # update_execution_callbacks 合并注入, 管控回调与 backtest 回调共存;
        # 按账户表 _account_execs 经 set_execution_callbacks_for_account
        # 独立维护, 不受影响。
        dispatcher.update_execution_callbacks(bt_callbacks)
        logger.info(
            "backtest callbacks 已注入 dispatcher (methods=%s)",
            sorted(bt_callbacks.keys()),
        )
    except Exception as _bt_err:
        # 注入失败只 warning 不拦启动: web 回测降级成 fail-closed 但主链路无碍
        logger.warning("backtest callbacks 注入失败: %s", _bt_err)


def wire_risk_pipeline() -> Any:
    """启动期就把 RiskPipeline 建好, 别等首单再 lazy 构建。

    lazy 路径的两个毛病: 首单延迟被拉满(strict 模式的 fail-fast 也错位到首单
    而不是启动期才炸), 启动日志里看不到 pipeline 注册清单没法核对。strict 模式
    下缺 critical guard 这里就 RuntimeError, 逼着部署前发现。幂等: pipeline
    已有 guard 就跳过(测试 fixture 会重复调)。

    登记 (2026-08-17 第三轮审计 SED-HX-402): 生产装配已由
    risk_pipeline 模块 import 期 bootstrap (P3-03/R2) 完整承担 —— 引擎启动必然
    import adapters.common.risk_pipeline 即完成 build+register+strict 检查,
    本函数在生产零调用方, 仅测试面 (test_engine_assembly_* 等) 直接调用。
    """
    try:
        from my_trader_pkg.adapters.common.risk_pipeline import (
            build_default_risk_pipeline,
            get_risk_pipeline,
        )
    except ImportError as e:
        logger.warning("RiskPipeline 模块不可用，跳过主动初始化: %s", e)
        return None

    pipeline = get_risk_pipeline()
    if not pipeline.is_empty():
        logger.info("RiskPipeline 已注册 guard，跳过主动初始化（幂等）")
        return pipeline

    fresh = build_default_risk_pipeline()
    for name, check in fresh._guards:
        pipeline.register(name, check)
    logger.info("RiskPipeline 主动初始化完成（启动期已注册 %d guard）", len(pipeline._guards))
    return pipeline


def wire_hot_config_reload(*, hot_dir: Any = None) -> bool:
    """启动 ConfigManager 的热配置监控线程。

    有个历史坑: start_hot_reload() 实现是完整的(HotConfigWatcher + 各 guard
    的 subscribe 回调都在), 但全仓没有一个调用方 —— 改 configs/hot/risk.yaml
    必须重启进程才生效, 各 guard 注册的回调纯属摆设。这个函数就是补上那个
    没人调的启动钩子。

    用 polling(默认 2s), 跨平台不依赖 inotify。底层 watcher.start() 重复调会
    多起 daemon 线程, 所以用模块级 sentinel 保证只启动一次。configs 模块
    不可用返回 False, 不拦引擎启动。
    """
    global _HOT_RELOAD_STARTED
    if _HOT_RELOAD_STARTED:
        logger.info("ConfigManager 热加载已启动过，跳过（幂等）")
        return True

    try:
        from my_trader_pkg.configs import get_config
    except ImportError as e:
        logger.warning("configs 模块不可用，热加载跳过: %s", e)
        return False

    try:
        get_config().start_hot_reload(hot_dir=hot_dir)
        _HOT_RELOAD_STARTED = True
        logger.info("ConfigManager 热加载已启动（risk.yaml 等修改将实时生效）")
        return True
    except Exception as e:
        logger.warning("ConfigManager 热加载启动失败（不阻断 engine 启动）: %s", e)
        return False


_HOT_RELOAD_STARTED: bool = False


def pick_primary_exec_client(
    exec_clients_by_account: dict[str, Any],
    primary_account_id: str | None,
) -> Any | None:
    """挑一个"代表通道"的 exec_client(给 PortfolioAccess / AlgoExecutor cb 等用)。

    优先级: primary_account_id 命中 dict 就用它; 不命中取 dict 第一个;
    dict 空返回 None。

    为什么单独一个函数: 以前入口里直接 dict[primary["id"]], XTQUANT_ONLY=1
    时华鑫没账户, primary 落空 → exec_client=None → AlgoExecutor cb 接不上,
    算法切片全走 [ALGO DRY-RUN], web 上进度在涨实际一单没下(踩过的坑)。
    """
    if primary_account_id is not None and primary_account_id in exec_clients_by_account:
        return exec_clients_by_account[primary_account_id]
    if exec_clients_by_account:
        first_key = next(iter(exec_clients_by_account.keys()))
        if primary_account_id is not None:
            # 走到 fallback 一般是 XTQUANT_ONLY 或 primary 凭证缺了,
            # 打 warning 让运维从 log 能看出实际选中的通道
            logger.warning(
                "pick_primary_exec_client: primary_account_id=%r 不在 exec_clients_by_account "
                "(keys=%s), fallback 到 %r",
                primary_account_id,
                list(exec_clients_by_account.keys()),
                first_key,
            )
        return exec_clients_by_account[first_key]
    return None


def wire_emergency_stop_and_alert(
    node: Any,
    bridge: Any,
    exec_clients_by_account: dict[str, Any],
    metrics_registry: Any,
) -> tuple[Callable[[], None] | None, Callable[[dict[str, Any]], None] | None]:
    """接 NetExposureGuard 的紧急停机 + 告警回调, 返回 (emergency_stop_cb, alert_cb)。

    硬限制触发时对**所有** exec_client 并发 cancel_all_pending —— 早期只闭包
    primary 华鑫一个 client, 双通道部署时 xt 那边挂单撤不掉, 改成收整张 dict,
    单 client 失败不拖累其他。调用方(run_hft_engine)传进来的其实是含 CTP 的
    横切超集, 所以期货挂单也在撤单范围内; CTP 的 guard 注入不走这条路。

    告警回调经 bridge.publish_alert 推 web, 并按 title 映射 metrics counter。
    """
    import asyncio  # 局部 import 避免影响模块顶层导入图

    from my_trader_pkg.position.position_feed import get_position_feed

    try:
        from my_trader_pkg.risk.net_exposure_guard import get_net_exposure_guard

        _guard = get_net_exposure_guard()
        # 开 NEG 自管账本(写穿持久化 + 启动恢复多空成本基准 + 周期对账)。
        # 必须在 subscribe_trade **之前**: 先把重启前的 long+short 成本基准从
        # DB 恢复回来(尤其空头, 丢了的话回撤对空头就是睁眼瞎), 再开始吃新成交。
        # 这个开关默认关、这里显式开 —— 单测/未装配场景不碰 DB 不跑对账。
        try:
            _guard.enable_self_managed_ledger()
        except Exception as _led_err:
            logger.warning("NEG 自管账本开启失败(降级:不持久化/不恢复成本基准): %s", _led_err)
        get_position_feed().subscribe_trade(_guard.on_trade)
        # NT Trader 没有公开 portfolio 属性, 只有 _portfolio, 写错属性名的话
        # ref() 被调时才 AttributeError, 很隐蔽
        _guard.set_nt_portfolio_ref(lambda: node.portfolio, cache_ref=lambda: node.cache)

        def _emergency_degraded_fallback(ec: Any) -> None:
            """cancel_all_pending 超时/失败后的降级恢复: 标 metrics → 广播告警
            → 断开交易连接(最后手段, 强制中断所有挂单)。"""
            logger.critical("紧急停机降级恢复中 — 尝试强制断开执行客户端连接...")
            with contextlib.suppress(Exception):
                metrics_registry.emergency_stop_active.set(1.0)
            try:
                bridge.publish_alert(
                    {
                        "title": "紧急停机降级",
                        "message": (
                            "cancel_all_pending 超时，已触发降级恢复："
                            "将尝试断开交易连接以强制中断所有挂单。"
                            "请立即人工检查所有持仓和挂单状态！"
                        ),
                        "level": "critical",
                        "timestamp": None,
                    }
                )
            except Exception:
                logger.exception("降级恢复: bridge.publish_alert 失败")
            try:
                if hasattr(ec, "disconnect"):
                    ec.disconnect()
                    logger.critical("执行客户端已断开连接（降级恢复完成）")
                else:
                    logger.critical(
                        "执行客户端无 disconnect 方法，降级恢复未能完成！请立即人工介入！"
                    )
            except Exception as _df_err:
                logger.critical(
                    "降级恢复 disconnect 失败: %s — 请立即人工介入！",
                    _df_err,
                )

        async def _cancel_one(account_id: str, ec: Any) -> tuple[str, bool, str | None]:
            try:
                await asyncio.wait_for(ec.cancel_all_pending(), timeout=5.0)
                return account_id, True, None
            except TimeoutError as exc:
                # 撤单超时 → 立刻对这个 client 降级恢复(标 metrics + 广播 + disconnect 兜底)
                logger.critical(
                    "⚠️ 紧急停机 cancel_all_pending 在 %s 超时 (timeout=5.0s)！"
                    "订单可能未被实际撤销，启动降级恢复...",
                    account_id,
                )
                _emergency_degraded_fallback(ec)
                return account_id, False, repr(exc)
            except Exception as exc:
                # 非超时异常也一样走降级恢复
                _emergency_degraded_fallback(ec)
                return account_id, False, repr(exc)

        async def _cancel_all_clients() -> None:
            if not exec_clients_by_account:
                logger.warning("⚠️ 紧急停机调度：exec_clients_by_account 为空，无 client 可撤")
                return
            results = await asyncio.gather(
                *[_cancel_one(aid, ec) for aid, ec in exec_clients_by_account.items()],
                return_exceptions=False,
            )
            success_ids = [aid for aid, ok, _ in results if ok]
            fail_pairs = [(aid, err) for aid, ok, err in results if not ok]
            if success_ids:
                logger.critical("⚠️ 紧急停机 cancel_all_pending 执行完成 success=%s", success_ids)
            for aid, err in fail_pairs:
                logger.error("⚠️ 紧急停机 cancel_all_pending 在 %s 失败: %s", aid, err)

        def _emergency_stop_action() -> None:
            """风控触发紧急停机：对所有 exec_client 并发发起 cancel_all_pending."""
            try:
                try:
                    loop = asyncio.get_running_loop()
                except RuntimeError:
                    loop = None
                if loop is not None:
                    task = loop.create_task(_cancel_all_clients())
                    # 强引用住 task, 防 GC 中途把撤单任务干掉(见模块顶部注释)
                    _emergency_stop_tasks.add(task)

                    def _on_emergency_done(t: asyncio.Task) -> None:
                        _emergency_stop_tasks.discard(t)
                        try:
                            t.result()
                        except Exception as exc:
                            logger.critical("⚠️ 紧急停机 cancel_all_pending 顶层异常: %s", exc)

                    task.add_done_callback(_on_emergency_done)
                    logger.critical(
                        "⚠️ NetExposureGuard 触发紧急停机：已调度 cancel_all_pending 到 %d 个 client",
                        len(exec_clients_by_account),
                    )
                else:
                    import concurrent.futures

                    def _run_in_thread() -> None:
                        try:
                            asyncio.run(_cancel_all_clients())
                        except Exception as exc:
                            logger.critical("⚠️ 紧急停机(线程) cancel_all_pending 异常: %s", exc)

                    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
                    executor.submit(_run_in_thread)
                    executor.shutdown(wait=False)
                    logger.critical(
                        "⚠️ NetExposureGuard 触发紧急停机(无线程loop)：已通过线程池调度 cancel_all_pending",
                    )
            except Exception as e:
                logger.exception("emergency_stop_action 调度失败: %s", e)
                # 连调度都失败了, 直接对所有 client 降级恢复
                for _ec in exec_clients_by_account.values():
                    _emergency_degraded_fallback(_ec)
            try:
                metrics_registry.emergency_stop_active.set(1.0)
            except Exception as _metrics_err:
                logger.warning(
                    "metrics_registry.emergency_stop_active 设置失败: %s",
                    _metrics_err,
                )

        _guard.set_emergency_stop_cb(_emergency_stop_action)

        def _alert_action(payload: dict[str, Any]) -> None:
            try:
                bridge.publish_alert(payload)
            except Exception:
                logger.exception("发布敞口告警失败")
            try:
                guard_type_map = {
                    "日内亏损硬限制触发": "daily_loss",
                    "组合风控硬限制触发": "net_exposure",
                }
                title = payload.get("title", "")
                gt = guard_type_map.get(title, "unknown")
                metrics_registry.risk_breach_total.inc(gt)
            except Exception as e:
                # EA-A1-04 (audit 2026-09-16): 原裸 except pass 令敞口告警计数
                # 失败零留痕（棘轮 code_debt_silent_swallow 存量债, 本次清偿）。
                logger.debug("risk_breach_total 计数失败: %s", e)

        _guard.set_alert_cb(_alert_action)
        logger.info("NetExposureGuard 紧急停机 + 告警回调已注入")
        return _emergency_stop_action, _alert_action
    except Exception as _guard_err:
        # 紧急停机是关键安全机制, 注入失败不许静默降级, 待遇同 DLG/EPG/NEG
        logger.error("NetExposureGuard wire 失败（紧急停机回调注入失败）: %s", _guard_err)
        raise RuntimeError(f"NetExposureGuard 紧急停机回调注入失败: {_guard_err}") from _guard_err


def wire_quote_degradation_provider(
    dispatcher: Any,
    exec_client: Any,
) -> None:
    """行情降级状态作 callable 注入 dispatcher, web 走 cmd_infra_health 拉。

    provider 是延迟解析的(闭包住 client 引用), md_client 重连/重建后不用
    重新接线。行情通道多账户共享, exec_client 传首账户的就行。

    EA-A1-03/O-2 (audit 2026-09-17)：本 provider 只对**具备 tier 分级降级语义**
    的通道有意义（当前仅华鑫：``market/quote_degradation.py``）。xtquant 通道
    结构性没有 tier（``_depth_mode`` 硬钉 L1），其真实健康状态走
    ``wire_xtdata_channel_health_provider``（独立段 ``xtdata_channel``），
    此处**不**为其造 tier 假信号。
    注：``_data_client`` 属性在本仓两通道均零赋值点（NT 侧仅 IB 适配器使用），
    故本 provider 当前两通道均返 None = web 显示「未连接」；O-2 未改此处契约
    （保持既有行为），xtquant 的行情健康由新段承载。华鑫侧的 tier 语义若需
    真正可见，属华鑫冻结区解冻后的独立议题。
    """
    try:

        def _quote_degradation_provider() -> dict[str, Any] | None:
            md = getattr(exec_client, "_data_client", None)
            if md is None or not hasattr(md, "get_degradation_status"):
                return None
            try:
                return md.get_degradation_status()
            except Exception as _e:
                logger.debug("get_degradation_status: %s", _e)
                return None

        dispatcher.set_quote_degradation_provider(_quote_degradation_provider)
        logger.info("QuoteDegradationManager provider 已注入 dispatcher (cmd_infra_health)")
    except Exception as _qd_err:
        logger.warning("QuoteDegradationManager provider 注入失败: %s", _qd_err)


def wire_xtdata_channel_health_provider(dispatcher: Any, data_client: Any) -> None:
    """xtquant 行情通道健康快照接进 ``cmd_infra_health``（新段 ``xtdata_channel``）。

    O-2 裁决（audit 2026-09-17）：xtquant 无 tier 分级降级语义，**不**移植华鑫的
    ``get_degradation_status``（造 tier 假信号会让前端恒黄/恒红）。改为聚合本通道
    **真实**信号——这些都是已实现且有测试、此前零生产消费方的「孤儿可观测」：

    - ``get_subscription_status()``：订阅丢失 / 全推失败 / 待重订阅（B-28 修复的
      显式记账，此前只有日志）
    - ``XtdataConnectionHub.snapshot()``：连接态 / port / owner
    - ``get_last_tick_age_seconds()``：tick 年龄（已在 Prometheus，补 web 面）；
      J8-06（2026-09-22）：0.0=尚未收到任何 tick 的哨兵二义在此拆解为
      ``tick_received`` + 条件性 ``tick_age_seconds``，防前端假绿
    - ``_stale_reconnect_strikes`` / ``_depth_mode``：断流重连计数与深度模式
      （私有属性直读并留痕；不为它们改适配层——在飞适配套件正在改该文件）

    纯可观测：任一段失败只缺该键，不阻断；data_client 为 None 时不注入。
    失败不拦启动（与 wire_ctp_connection_health_provider 同范式）。
    """
    if data_client is None:
        return
    try:

        def _xtdata_channel_health_provider() -> dict[str, Any] | None:
            out: dict[str, Any] = {}

            _sub = getattr(data_client, "get_subscription_status", None)
            if callable(_sub):
                try:
                    _status = _sub()
                    if isinstance(_status, dict):
                        out["subscription"] = _status
                except Exception as _e:
                    logger.debug("xtdata get_subscription_status: %s", _e)

            # BigQMT-only 运行态由 DataPort 提供完整 transport observation；
            # 这里必须先命中该 seam，避免健康页面为观测目的反向加载 MiniQMT hub。
            _port = vars(data_client).get("_data_port")
            if _port is not None:
                try:
                    observation = getattr(_port, "observation", None)
                    if observation is not None:
                        out["transport"] = {
                            "state": getattr(observation.state, "value", str(observation.state)),
                            "epoch": observation.epoch,
                            "cursor": observation.cursor,
                            "stream_lag": observation.stream_lag,
                            "last_event_ts_ns": observation.last_event_ts_ns,
                            "last_error": observation.last_error,
                        }
                    _status = getattr(_port, "get_subscription_status", None)
                    if callable(_status):
                        value = _status()
                        if isinstance(value, dict):
                            out["subscription"] = value
                    _age = getattr(_port, "get_last_tick_age_seconds", None)
                    if callable(_age):
                        age = float(_age())
                        out["tick_received"] = age > 0.0 or bool(
                            getattr(_port, "has_received_tick", lambda: False)()
                        )
                        if out["tick_received"]:
                            out["tick_age_seconds"] = age
                except Exception as _e:
                    logger.debug("BigQMT DataPort health snapshot failed: %s", _e)
                return out or None

            try:
                from my_trader_pkg.adapters.xtquant.connection_hub import get_hub

                # 注意：hub 只覆盖 **local 连接模式**（cloud 模式绕开 hub，
                # connection_hub.py 的 _connected 默认 False）→ 前端据此判「连接断开」
                # 在 cloud 模式下会误报。当前发行态为 local（XTQUANT_CONN_MODE=local），
                # 若将来切 cloud，此段需按模式分流（登记于 PR 描述「已知限制」）。
                hub_snap = get_hub().snapshot()
                if isinstance(hub_snap, dict):
                    out["hub"] = hub_snap
            except Exception as _e:
                logger.debug("xtdata connection_hub.snapshot: %s", _e)

            try:
                from my_trader_pkg.adapters.xtquant.xtdata_client import (
                    get_last_tick_age_seconds,
                )

                _tick_age = float(get_last_tick_age_seconds())
                # J8-06（审计锚点 Tier 增量 2026-09-17，观测性假绿）：0.0 二义消除。
                # get_last_tick_age_seconds 的文档语义是「0.0 = 尚未收到任何 tick」
                # （模块内部聚合也以 age > 0.0 过滤「有 tick」实例），旧实现把 0.0
                # 原样透传，前端「> 5s 才算陈旧」对 0.0 恒假 → 从未收到 tick 也
                # 渲染绿徽「正常」。此处拆两键：tick_received 显式标记是否收到过
                # tick；只有收到过才带数值年龄（未收到则**不带** tick_age_seconds，
                # 前端显示占位而非 "0.0 s"）。
                out["tick_received"] = _tick_age > 0.0
                if _tick_age > 0.0:
                    out["tick_age_seconds"] = _tick_age
            except Exception as _e:
                logger.debug("xtdata get_last_tick_age_seconds: %s", _e)

            # 私有属性直读（同 xtdata_client.py 的 hasattr+直读 惯用法、run_hft_engine
            # 直读 _trader_reconnect_state 先例）：适配层未提供公开访问器，且该文件正
            # 被在飞 PR 改动，不新增接口。
            # 用 hasattr + 直读而非 getattr(..., default)：后者计入棘轮
            # code_debt_private_getattr（按文件给 ceiling，禁止增加；盲审 M2）。
            if hasattr(data_client, "_stale_reconnect_strikes"):
                _strikes = data_client._stale_reconnect_strikes
                if isinstance(_strikes, int):
                    out["stale_reconnect_strikes"] = _strikes
            if hasattr(data_client, "_depth_mode"):
                _depth = data_client._depth_mode
                if isinstance(_depth, str):
                    out["depth_mode"] = _depth

            return out or None

        dispatcher.set_xtdata_channel_health_provider(_xtdata_channel_health_provider)
        logger.info("xtquant 行情通道健康 provider 已注入 dispatcher (xtdata_channel)")
    except Exception as _xtd_err:
        logger.warning("xtdata 通道健康 provider 注入失败: %s", _xtd_err)


def wire_ctp_connection_health_provider(dispatcher: Any, ctp_exec_client: Any) -> None:
    """CTP 交易连接健康快照(connected/degraded/断线计数/断开时长)接进 cmd_infra_health。

    connection_health() 的 snapshot 实现一直是完整的, 但全仓没有生产调用方,
    等于白做的可观测 —— 这里补上"重连耗尽 → web 可见"这半边(降级拒新单的
    兜底在 insert_order 里本来就工作)。范式和 wire_quote_degradation_provider
    一样: provider 闭包 client, 重连重建 conn 后不用重新注入; conn 没就绪
    返回 None, cmd_infra_health 就不带 ctp 段。纯可观测, 失败不拦启动。
    """
    try:

        def _ctp_connection_health_provider() -> dict[str, Any] | None:
            conn = getattr(ctp_exec_client, "_conn", None)
            if conn is None or not hasattr(conn, "connection_health"):
                return None
            try:
                return conn.connection_health()
            except Exception as _e:
                logger.debug("ctp connection_health: %s", _e)
                return None

        dispatcher.set_ctp_connection_health_provider(_ctp_connection_health_provider)
        logger.info("CTP 连接健康 provider 已注入 dispatcher (cmd_infra_health)")
    except Exception as _ch_err:
        logger.warning("CTP 连接健康 provider 注入失败: %s", _ch_err)


def wire_strategy_marketplace(
    dispatcher: Any,
) -> Any:
    """策略市场 deploy/control 回调接进 dispatcher, 成功返回 marketplace 实例。

    deploy_cb 只 import 用户指定的 source_module + 记部署元数据, 不真的启策略
    (实例化是 MT_ENGINE_STRATEGIES 在 build 阶段的事)。

    O-S-01 裁决（2026-09-17）：**control 未接线**。marketplace 的 ``instance_id``
    与运行时策略注册表（``node.strategies()`` → ``strategies_by_name``，
    键 = NT ``strategy_id``）之间**没有任何映射**，deploy 也从不实例化策略对象
    （``register_strategy`` 的生产调用方是 backtest，非本模块）。
    因此 ``start/pause/resume/stop`` 无法作用于任何实例；旧实现直接返回
    ``{"success": True}`` → 用户面假成功 + 实例 status 被假翻转
    （``strategy_marketplace.control`` 仅回调成功才翻状态）。现改为返回明确
    未接线错误：用户面走既有失败分支，status 保持不变。
    真实控制面 = ``POST /api/strategies/{strategy_id}/{action}``（``cmd_strategy_*``）。
    """
    import importlib

    try:
        from my_trader_pkg.strategy_support.strategy_marketplace import marketplace as _mp

        def _mp_deploy_cb(instance_id: str, payload: dict[str, Any]) -> dict[str, Any]:
            source_module = payload.get("source_module")
            strat_name = payload.get("name", instance_id)
            try:
                if source_module:
                    try:
                        importlib.import_module(source_module)
                    except ImportError:
                        logger.exception(
                            "部署失败: 导入模块 %s 失败",
                            source_module,
                        )
                        return {"success": False, "error": f"模块 {source_module} 不存在"}
                    logger.info(
                        "策略模块 %s 已导入 (instance=%s)",
                        source_module,
                        instance_id,
                    )

                logger.info(
                    "marketplace 部署请求: id=%s name=%s template=%s symbols=%s",
                    instance_id,
                    strat_name,
                    payload.get("template_id"),
                    payload.get("symbols", []),
                )
                return {"success": True}
            except Exception as e:
                logger.exception("marketplace 部署回调失败: %s", e)
                return {"success": False, "error": str(e)}

        def _mp_control_cb(instance_id: str, action: str) -> dict[str, Any]:
            # O-S-01: 未接线 → 一律明确失败（不得返回假成功；control() 只在
            # 回调 success 时才翻转实例 status，故失败返回同时保证状态不被假改）。
            logger.warning(
                "marketplace 控制请求被拒（未接线, 不作用于任何策略实例）: id=%s action=%s",
                instance_id,
                action,
            )
            return {
                "success": False,
                "error": (
                    f"策略市场实例控制未接线：{action} 不会作用于任何策略实例。"
                    "请在「策略」页对已注册策略执行启动/暂停/恢复/停止"
                    "（POST /api/strategies/{strategy_id}/{action}；"
                    "strategy_id 见 GET /api/strategies）。"
                ),
            }

        _mp.set_deploy_cb(_mp_deploy_cb)
        _mp.set_control_cb(_mp_control_cb)
        dispatcher.set_marketplace_manager(_mp)
        logger.info("策略市场 deploy/control 回调已注入 engine + dispatcher")
        return _mp
    except Exception as _mp_err:
        logger.warning("strategy_marketplace wire 失败: %s", _mp_err)
        return None


def wire_event_driven_actors(
    node: Any,
    *,
    enabled: bool,
    instruments_csv: str = "",
    bar_type_str: str = "1-MINUTE-LAST-INTERNAL",
    actors_csv: str = "price_breakout,volume_surge,indicator_cross",
    pb_lookback: int = 20,
    vs_multiplier: float = 2.0,
    ic_fast: int = 10,
    ic_slow: int = 30,
) -> list[Any]:
    """按 ``MT_EVENT_DRIVEN_*`` 配置注册 PriceBreakout / VolumeSurge / IndicatorCross actors.

    抽取自 ``run_engine_with_node._run_async`` line 722-811.

    Parameters
    ----------
    node : TradingNode
        已创建但未 build 的 TradingNode.
    enabled : bool
        ``MT_EVENT_DRIVEN_ENABLED == "1"`` 时为 True；否则跳过整个装配.
    instruments_csv : str
        逗号分隔的标的列表；空字符串时跳过.
    bar_type_str : str
        BarType 后缀（不含 instrument_id）.
    actors_csv : str
        要启用的 actor 类型（逗号分隔，子集化匹配）：
        ``price_breakout`` / ``volume_surge`` / ``indicator_cross``.
    pb_lookback / vs_multiplier / ic_fast / ic_slow
        各 actor 的参数.

    Returns
    -------
    list[Actor]
        注册成功的 actor 实例列表；失败 / 禁用时为空.
    """
    if not enabled:
        return []

    out: list[Any] = []
    try:
        from nautilus_trader.model import BarType

        from strategies.event_driven_strategy import (
            IndicatorCrossActor,
            IndicatorCrossActorConfig,
            PriceBreakoutActor,
            PriceBreakoutActorConfig,
            VolumeSurgeActor,
            VolumeSurgeActorConfig,
        )

        actors_set = {a.strip() for a in actors_csv.lower().split(",") if a.strip()}
        for inst_str in instruments_csv.split(","):
            inst_str = inst_str.strip()
            if not inst_str:
                continue
            bar_type = BarType.from_str(f"{inst_str}-{bar_type_str}")

            if "price_breakout" in actors_set:
                pb_config_cls = cast("_PriceBreakoutActorConfigFactory", PriceBreakoutActorConfig)
                pb_actor = PriceBreakoutActor(
                    config=pb_config_cls(
                        instrument_id=inst_str,
                        bar_type=str(bar_type),
                        lookback=int(pb_lookback),
                    )
                )
                node.add_actor(pb_actor)
                out.append(pb_actor)
                logger.info(
                    "PriceBreakoutActor 已注册 (inst=%s lookback=%d)",
                    inst_str,
                    pb_lookback,
                )

            if "volume_surge" in actors_set:
                vs_config_cls = cast("_VolumeSurgeActorConfigFactory", VolumeSurgeActorConfig)
                vs_actor = VolumeSurgeActor(
                    config=vs_config_cls(
                        instrument_id=inst_str,
                        bar_type=str(bar_type),
                        surge_multiplier=float(vs_multiplier),
                    )
                )
                node.add_actor(vs_actor)
                out.append(vs_actor)
                logger.info(
                    "VolumeSurgeActor 已注册 (inst=%s multiplier=%s)",
                    inst_str,
                    vs_multiplier,
                )

            if "indicator_cross" in actors_set:
                ic_config_cls = cast("_IndicatorCrossActorConfigFactory", IndicatorCrossActorConfig)
                ic_actor = IndicatorCrossActor(
                    config=ic_config_cls(
                        instrument_id=inst_str,
                        bar_type=str(bar_type),
                        fast_period=int(ic_fast),
                        slow_period=int(ic_slow),
                    )
                )
                node.add_actor(ic_actor)
                out.append(ic_actor)
                logger.info(
                    "IndicatorCrossActor 已注册 (inst=%s fast=%d slow=%d)",
                    inst_str,
                    ic_fast,
                    ic_slow,
                )

        logger.info(
            "Event-Driven 事件源已启用 (instruments=%s actors=%s)",
            instruments_csv,
            actors_csv,
        )
    except Exception as e:
        logger.warning("Event-Driven 事件源注册失败: %s", e)

    return out


# ──────────────────────────────────────────────────────────────────
# P0-004：ConditionalOrderActor 接入 NT MessageBus
# ──────────────────────────────────────────────────────────────────


def wire_conditional_order_actor(node: Any, cond_mgr: Any) -> Any:
    """把 ConditionalOrderManager 经 ConditionalOrderActor 接入 NT MessageBus.

    P0-004 FIX: ConditionalOrderManager 此前只注入 CommandDispatcher（供 Web
    IPC 创建条件单），但桥接行情/回报的 ConditionalOrderActor 从未在任何提交
    中被实例化 —— 管理器既收不到 on_quote 也收不到 on_order_event，移动止损 /
    价格与时间条件单 / OCO / Bracket 全部永不触发。本函数实例化 Actor 并注册到
    TradingNode，其 on_start 会订阅 ``data.quotes.*`` / ``events.order.*``。

    必须在 node 启动前调用（``add_actor`` 的前置约束）。Actor 与 cond_mgr 共享
    同一实例，exec_client / guards 由 wire_multi_account_guards 在 node 启动后
    直接注入 cond_mgr，无需本函数重复 wire。

    Parameters
    ----------
    node : TradingNode
        NT 交易节点.
    cond_mgr : ConditionalOrderManager | None
        ``setup_ipc_and_bridge`` 创建的条件单管理器；None 时跳过（条件单不可用）.

    Returns
    -------
    ConditionalOrderActor | None
        注册成功的 actor；cond_mgr 缺失或注册失败时 None.
    """
    if cond_mgr is None:
        logger.warning(
            "ConditionalOrderManager 缺失，跳过 ConditionalOrderActor 接线（条件单不会触发）"
        )
        return None
    try:
        from my_trader_pkg.conditional.conditional_orders import ConditionalOrderActor

        cond_actor = ConditionalOrderActor(cond_mgr)
        node.add_actor(cond_actor)
        logger.info(
            "ConditionalOrderActor 已注册到 TradingNode "
            "（订阅 data.quotes.* / events.order.* 驱动条件单触发）"
        )
        return cond_actor
    except Exception as e:
        logger.warning("ConditionalOrderActor 接线失败（条件单不会触发）: %s", e)
        return None


def wire_nt_conditional_bridge_actor(node: Any, nt_bridge_actor: Any) -> Any:
    """把 NTConditionalBridgeActor 注册进 TradingNode（node 启动前调用）.

    条件单 NT 迁移 Phase 6 接线：桥 actor 继承 NT Strategy（要用 submit_order /
    cancel_order / modify_order 下单原语，NT 1.231 Actor 基类没有这些方法——
    wheel 实测 + StrategyBridgeActor 同款结论），因此走 ``add_strategy`` 而非
    ``add_actor``（add_actor 注册 Strategy 子类会因 ``order_factory`` 未注入在
    ``Strategy._start`` 时 AttributeError 卡死 Trader.start，先例见
    run_hft_engine.py 注释）。

    Parameters
    ----------
    node : TradingNode
        NT 交易节点（须已构造、未 build——``add_strategy`` 前置约束）.
    nt_bridge_actor : NTConditionalBridgeActor | None
        ``setup_ipc_and_bridge`` 创建并已 attach manager 的桥 actor；None 时跳过.

    Returns
    -------
    NTConditionalBridgeActor | None
        注册成功的桥 actor；缺失或注册失败时 None（IPC 侧创建入口 fail-closed
        返回「未接线」说明）.
    """
    if nt_bridge_actor is None:
        logger.warning("NTConditionalBridgeActor 缺失，跳过注册（NT 条件单创建入口未接线）")
        return None
    try:
        node.add_strategy(nt_bridge_actor)
        logger.info(
            "NTConditionalBridgeActor 已注册到 TradingNode "
            "（submit_order/cancel_order/modify_order 原语 + events.order.* 事件流）"
        )
        return nt_bridge_actor
    except Exception as e:
        logger.warning("NTConditionalBridgeActor 注册失败（NT 条件单未接线）: %s", e)
        return None


def wire_nt_exec_algo(node: Any, algo: Any) -> Any:
    """把 xtquant 通道 AShareExecAlgo 注册进 TradingNode（node.build() 后、trader start 前调用）.

    B1-xtquant Phase 2 接线。ExecAlgorithm 陷阱清单（.venv 1.231 wheel 实证）：
    - ``Trader.add_exec_algorithm`` 在 trader 已启动时只记 error 并 return
      （trading/trader.py:460）—— 必须在 trader start（node.run_async 内部
      kernel.start → trader.start）之前注册；本函数由 run_hft_engine 在
      node.build() 之后、run_async 之前调用；
    - 算法 ``execute()`` 对 FSM != RUNNING 的命令静默丢弃（execution/algorithm.pyx）
      —— 母单由 BridgeActor 运行时提交（IPC cmd_algo_start 在引擎运行期到达），
      无策略 on_start 提交被丢的竞态；
    - TraderId 须含 '-'（model/identifiers.pyx TraderId 契约，Rust 层校验），
      本引擎 trader_id 恒为 "HFT-NODE-001"。

    Parameters
    ----------
    node : TradingNode
        NT 交易节点（须已 build——算法注册时序见上）.
    algo : XtQuantExecAlgo | None
        ``create_xtquant_algo_bridge`` 创建并已接线回调的算法实例；None 时跳过.

    Returns
    -------
    XtQuantExecAlgo | None
        注册成功的算法实例；缺失或注册失败时 None（IPC 创建入口 fail-closed
        返回「未接线」说明）.
    """
    if algo is None:
        logger.warning("xtquant 算法实例缺失，跳过注册（算法 NT 路径未接线）")
        return None
    try:
        node.add_exec_algorithm(algo)
        logger.info("AShareExecAlgo 已注册到 TradingNode（id=ASHARE_EXEC，单实例多路复用）")
        return algo
    except Exception as e:
        logger.warning("AShareExecAlgo 注册失败（算法 NT 路径未接线）: %s", e)
        return None


def create_xtquant_algo_bridge(*, bridge: Any, dispatcher: Any, bridge_actor: Any) -> Any:
    """创建 xtquant 算法 NT 路径桥（XtQuantExecAlgo + XtQuantAlgoBridge）并注入 dispatcher.

    B1-xtquant Phase 2 接线（SPEC §4.2）：算法实例在 trader build 期构造
    （XtQuantExecAlgo，影子模式读 MT_ALGO_SHADOW 严格 "1"）；运行期通道能力
    （quote_fn/lot_size_fn/inflight_fn/SelfTrade exec_client/cache）经
    ``XtQuantAlgoBridge.configure`` 在 node.build() 后由 run_hft_engine 注入；
    算法实例注册进 trader 由调用方经 ``wire_nt_exec_algo`` 完成（node.build()
    后、trader start 前）。progress_cb 绑定到桥 ``_on_progress`` —— 算法进度
    投影到既有 IPC 进度契约（EVT_ALGO_UPDATE + AlgoOrderRepo 持久化，旧
    AlgoExecutor._emit 同款）。创建失败只 warning —— IPC 创建入口 fail-closed
    返回「未接线」说明（对齐条件单 Phase 6 同款口径）。

    Returns
    -------
    XtQuantAlgoBridge | None
        已注入 dispatcher 的算法桥；创建失败时 None.
    """
    try:
        from my_trader_pkg.execution.xtquant_algo_bridge import XtQuantAlgoBridge, XtQuantExecAlgo

        algo = XtQuantExecAlgo()
        xt_bridge = XtQuantAlgoBridge(
            bridge_actor=bridge_actor,
            algo=algo,
            publish_cb=getattr(bridge, "publish_algo_update", None),
        )
        # 进度回投投影：算法 progress_cb → 桥记录合并 → 持久化 + EVT_ALGO_UPDATE
        algo._progress_cb = xt_bridge._on_progress
        dispatcher.set_xtquant_algo_bridge(xt_bridge)
        logger.info(
            "xtquant 算法 NT 路径桥已创建并注入 dispatcher（shadow=%s）",
            xt_bridge.shadow,
        )
        return xt_bridge
    except Exception as e:
        logger.warning("xtquant 算法 NT 路径桥创建失败（算法创建入口 fail-closed）: %s", e)
        return None


def restore_nt_conditionals(
    manager: Any,
    cache: Any,
    *,
    service: Any = None,
    venue: Any = None,
) -> list[str]:
    """冷启动条件单恢复：账本为主路径，NT Cache 扫描仅作辅助对账.

    发行终端无 Redis backing 是正确默认，不是缺陷。身份来自 SQLite 账本，
    柜台 mass status 给真相。禁止空快照假装成功。
    """
    if service is not None:
        try:
            summary = service.restore(cache, venue)
            for message in summary.messages:
                logger.warning("条件单恢复: %s", message)
            return list(summary.messages)
        except Exception as e:
            logger.warning("条件单账本恢复失败（不阻断启动）: %s", e)
            return [f"条件单账本恢复失败: {e}"]
    if manager is None:
        logger.warning("NTConditionalManager 缺失，跳过条件单恢复注入")
        return ["NTConditionalManager 缺失，跳过条件单恢复注入"]
    try:
        from my_trader_pkg.conditional.nt_conditional_recovery import (
            recover_conditionals,
            restore_manager,
        )

        logger.info(
            "NT Cache 扫描仅作辅助对账（无 backing 时快照可为空）；"
            "跨重启身份以 SQLite 账本为准，请注入 ConditionalService.restore。"
        )
        snapshots = recover_conditionals(cache)
        messages = restore_manager(manager, snapshots)
        for message in messages:
            logger.warning("条件单恢复注入问题: %s", message)
        return messages
    except Exception as e:
        logger.warning("条件单恢复接线失败（降级为空恢复，不阻断启动）: %s", e)
        return [f"条件单恢复接线失败: {e}"]


def strategy_registry_key(strat: Any) -> str:
    """稳定策略键：优先 NT Strategy.id.value；桥接/占位对象回退类名。

    2026-11-29 现场：两个内置桥接 actor 的 id.value 不可取时回落 str(actor)，
    把对象 repr 写进 strategies_by_name 并一路带到 /api/strategies；UI 策略页
    因此显示对象地址而非策略字段。回退类名至少稳定、可读、可去重。
    """
    sid = getattr(strat, "id", None)
    value = getattr(sid, "value", None)
    if isinstance(value, str) and value:
        return value
    return type(strat).__name__


#: 稳定枚举字符串形态（``RUNNING`` / ``ComponentState.RUNNING``）。对象 repr
#: （``<X object at 0x...>`` / ``<MagicMock id='...'>``）不匹配，禁止写进状态串。
_STATUS_ENUM_TEXT_RE = re.compile(r"(?:[A-Za-z_]\w*\.)*[A-Z][A-Z0-9_]*")


def _strategy_state_name(value: Any) -> str | None:
    """把策略 state 值归一为状态名；只接受 str / 带 .name 的枚举 / 稳定枚举字符串。"""
    name = getattr(value, "name", None)
    if isinstance(name, str) and name:
        return name
    text = value.strip() if isinstance(value, str) else str(value).strip()
    if not _STATUS_ENUM_TEXT_RE.fullmatch(text):
        return None
    return text.rsplit(".", 1)[-1]


def _strategy_status_str(strat: Any) -> str:
    """读策略真实运行状态字符串 (P2-20260527-01).

    NT ``Strategy.state`` 是 ``ComponentState`` 枚举 (``.name`` 如 RUNNING / STOPPED /
    PAUSED / ...), 与 ``metrics_tick_loop`` 的 RUNNING 计数同口径. #11516 起兼容
    ``state`` 为可调用（``state()`` 返回枚举/字符串）的形态; 其余无法归一的对象一律
    显式 ``UNKNOWN`` 并留 warning —— 绝不把对象 repr 写进状态串（2026-11-30 回归）.
    """
    st = getattr(strat, "state", None)
    if st is None:
        return "UNKNOWN"
    name = _strategy_state_name(st)
    if name is None and callable(st):
        try:
            name = _strategy_state_name(st())
        except Exception:
            return "UNKNOWN"
    if name is None:
        logger.warning(
            "策略状态不可归一（只接受 str/带 .name 的枚举/可调用返回同类），按 UNKNOWN 上报: %s",
            type(st).__name__,
        )
        return "UNKNOWN"
    return name


# ──────────────────────────────────────────────────────────────────
# 4b.4 #1：IPC server + EventBridge + Dispatcher 装配
# ──────────────────────────────────────────────────────────────────


async def setup_ipc_and_bridge(
    *,
    events_path: str,
    cmds_path: str,
    audit_log_path: Any,
    strategies_by_name: dict[str, Any],
    instruments: list[str] | None = None,
) -> tuple[Any, Any, Any, Any, Any]:
    """启动 EngineIPCServer + 创建 EventBridge + CommandDispatcher.

    抽取自 ``run_engine_with_node._run_async`` line 270-293，统一两个入口
    （单进程模式 ``run_engine_with_node.py`` + 双进程模式 ``run_hft_engine.py``）
    对 Web IPC 通道的装配代码.

    包含
    ----
    1. ``EngineIPCServer.start()`` —— UDS/TCP 监听
    2. ``EventBridge(ipc_server)`` —— TCA / Attribution 引擎的 publish 出口注入
    3. ``CommandDispatcher`` 创建 + ``install_handlers()``

    Parameters
    ----------
    events_path / cmds_path : str
        IPC socket 路径（来自 ``engine_config.EVENTS_SOCK`` / ``CMDS_SOCK``）.
    audit_log_path : Path
        ``CommandDispatcher`` 的审计日志路径.
    strategies_by_name : dict
        共享 dict 引用；外层在 build 后填充策略实例.``CommandDispatcher`` 持有该
        引用做命令路由，``snapshot_provider`` 也据此返回 strategies 列表.

    Returns
    -------
    (ipc_server, bridge, dispatcher, cond_mgr, nt_bridge_actor)
        - ipc_server / bridge / dispatcher 三件套，已 wire 完成 TCA / Attribution
          publish 出口；
        - cond_mgr 为旧引擎 ConditionalOrderManager（移动止损 / TIME_AT 路径，
          已注入 dispatcher）；
        - nt_bridge_actor 为 NTConditionalBridgeActor（已 attach
          NTConditionalManager；二者由 ConditionalService 持有，
          经 ``dispatcher.set_conditional_service`` 注入；
          调用方须在 node.build() 前经 wire_nt_conditional_bridge_actor 注册）。
    """
    from my_trader_pkg.ipc.engine_server import EngineIPCServer
    from my_trader_pkg.ipc.ipc_dispatcher import CommandDispatcher
    from my_trader_pkg.market.tick_diff_suppressor import EventBridge

    ipc_server = EngineIPCServer(events_path=events_path, cmds_path=cmds_path)
    await ipc_server.start()

    bridge = EventBridge(ipc_server)

    # TCA 推送：订单进入终态后，TCAEngine 算出指标 → publish_tca → 前端 EVT_TCA_UPDATE
    try:
        from my_trader_pkg.execution.tca import engine as _tca_engine_local

        _tca_engine_local.set_publish(bridge.publish_tca)
    except Exception as e:
        logger.warning("TCA publish wiring 失败: %s", e)

    # 业绩归因推送：周期任务每 30s 写快照 + 推前端
    try:
        from my_trader_pkg.strategy_support.attribution import (
            engine as _attr_engine_local,
        )

        _attr_engine_local.set_publish(bridge.publish_attribution)
    except Exception as e:
        logger.warning("Attribution publish wiring 失败: %s", e)

    # G5-1 (执行域审计 2026-09-15): 账户连接状态事件出口 —— xttrader 心跳把
    # 「柜台已上报 connected」同步给 Web 进程镜像（EVT_ACCOUNT_STATUS），接活
    # accounts 切换闸数据源（此前 publish_account_status 零调用方的死链）。
    # importlib 调用式注入（mixin 挂载免 noqa 债先例, 见 1500 区域 clock_skew 同款）。
    try:
        import importlib

        _lc_mod = importlib.import_module("my_trader_pkg.adapters.xtquant.xttrader_lifecycle")
        _lc_mod.set_account_status_publisher(bridge.publish_account_status)
    except Exception as e:
        logger.warning("账户状态事件发布 wiring 失败: %s", e)

    # 显式注解：snapshot_provider 闭包在同一语句内引用 dispatcher（能力快照），
    # 缺注解时 mypy 报 "Cannot determine type of dispatcher"（has-type）。
    dispatcher: Any = CommandDispatcher(
        ipc_server,
        strategy_registry=strategies_by_name,
        snapshot_provider=lambda: {
            # P2-20260527-01 FIX: 读策略真实 state, 不再把所有策略硬编码为 "RUNNING".
            # Web REQ_SNAPSHOT (启动 / 重连 / 刷新) 即可拿到 STOPPED / PAUSED 等真实状态,
            # 修复用户停/暂停策略后 UI 永久显示 RUNNING.
            "strategies": [
                {"strategy_id": k, "status": _strategy_status_str(v)}
                for k, v in strategies_by_name.items()
            ],
            # 2026-12-06: 持仓必须与 dashboard 同源（PA 直销快照 + 同一行构造），
            # 否则 REST /api/positions 与首屏永远空、和 dashboard 的 position_count
            # 自相矛盾。orders 尚无权威快照通路，保持空列表。
            "positions": _live_pa_position_rows(),
            "orders": [],
            "capabilities": (
                dispatcher.capability_snapshot()
                if callable(getattr(dispatcher, "capability_snapshot", None))
                else {"schema_version": "capability.v2", "capabilities": []}
            ),
        },
        audit_log_path=audit_log_path,
    )
    # P2-20260527-01 第2部分: 注入 EventBridge, 让策略 start/stop/pause/resume
    # 成功后实时发 EVT_STRATEGY_STATUS (Web 无需刷新即更新状态).
    dispatcher.set_event_bridge(bridge)
    dispatcher.install_handlers()

    cond_mgr: Any = None
    try:
        from my_trader_pkg.conditional.conditional_orders import ConditionalOrderManager

        cond_mgr = ConditionalOrderManager(
            execution_client=None,
            event_bridge=bridge,
            allowed_instrument_ids=frozenset(instruments) if instruments else None,
        )
        dispatcher.set_cond_order_manager(cond_mgr)
        logger.info("ConditionalOrderManager 已创建（薄触发器，由 ConditionalService 持有）")
    except Exception as e:
        logger.warning("ConditionalOrderManager 创建失败（条件单触发器不可用）: %s", e)

    # 条件单彻底收敛：只构造一份 ConditionalService 注入 dispatcher。
    # NTConditionalManager / 薄触发器是 Service 私有依赖，禁止 handler 再
    # getattr(nt_cond_manager) 双路由。
    nt_bridge_actor: Any = None
    nt_cond_manager: Any = None
    try:
        from my_trader_pkg.conditional.nt_conditional_bridge import NTConditionalBridgeActor
        from my_trader_pkg.conditional.nt_conditional_manager import NTConditionalManager

        nt_bridge_actor = NTConditionalBridgeActor()
        nt_cond_manager = NTConditionalManager(
            send_order=nt_bridge_actor.submit_leg,
            cancel_order=nt_bridge_actor.cancel_leg,
            modify_order=nt_bridge_actor.modify_leg,
            send_order_list=nt_bridge_actor.send_order_list,
        )
        nt_bridge_actor.attach_manager(nt_cond_manager)
        logger.info(
            "NTConditionalBridgeActor + NTConditionalManager 已创建（影子模式=%s）",
            nt_bridge_actor.shadow,
        )
    except Exception as e:
        logger.warning("NTConditionalManager/桥 创建失败（条件单 NT 路径未接线）: %s", e)

    try:
        from my_trader_pkg.conditional.ledger import ConditionalLedger
        from my_trader_pkg.conditional.service import (
            BrokerOrderVenueLookup,
            ConditionalService,
            _load_broker_order_rec,
        )

        submit_plain = None
        cancel_legs = None
        if nt_bridge_actor is not None:
            submit_plain = nt_bridge_actor.submit_leg
            cancel_legs = nt_bridge_actor.cancel_legs
            nt_bridge_actor.attach_venue_loader(_load_broker_order_rec)
        cond_service = ConditionalService(
            ledger=ConditionalLedger(),
            nt_manager=nt_cond_manager,
            trigger_manager=cond_mgr,
            bridge=nt_bridge_actor,
            submit_plain=submit_plain,
            cancel_legs=cancel_legs,
            venue_lookup=BrokerOrderVenueLookup(),
        )
        dispatcher.set_conditional_service(cond_service)
        logger.info("ConditionalService 已注入 CommandDispatcher")
    except Exception as e:
        logger.warning("ConditionalService 创建失败（条件单 IPC 不可用）: %s", e)

    logger.info("EngineIPCServer + EventBridge + CommandDispatcher 已就绪")
    return ipc_server, bridge, dispatcher, cond_mgr, nt_bridge_actor


# ──────────────────────────────────────────────────────────────────
# 4b.3 #1：周期 metrics 采集循环
# ──────────────────────────────────────────────────────────────────


def _dashboard_equity_total(bal: Any, cash: float, pos_mv: float) -> float:
    """仪表盘总权益口径：柜台直报总资产优先，缺失/异常才回退现金+本地持仓市值。

    **为什么不能只用 ``cash + pos_mv``**：xtquant 资产回调把柜台 ``total_asset``
    写入 PA 资金槽的 ``total_fund``（``_XtFundSnapshot``），而持仓快照可能因
    另一条通路没有把持仓写进 PA 而为空。此时 ``cash + pos_mv`` 只剩可用+冻结，
    会把柜台已经直报的持仓市值整块丢掉 —— 本机实测大QMT 总资产 5941.31
    （可用 816.31 + 市值 5125.00）在仪表盘退化为 816.31，再叠加「资金已陈旧」
    角标，形成「账户没钱」的错误观感。券商柜台是资金/持仓的唯一权威，
    且 ``total_fund`` 与 PA 本地持仓快照相互独立（不依赖 PA 是否收到持仓），
    所以总额优先采信柜台值。

    **回退条件**（任一命中即回退 ``cash + pos_mv``，不采信柜台值）：
    - 字段缺失，或无法转成 float；
    - 非有限值（NaN/Inf）；
    - ``<= 0``（无数据哨兵，不能当合法零资产）；
    - 小于 ``cash``（= available + frozen）—— 总资产不可能小于总现金，
      出现即说明字段自相矛盾或快照串台/陈旧。

    注意：本函数只影响仪表盘展示口径，不改风控 ``PA.get_total_equity``
    的现金+MDV 取价口径，也不改 ``cash``/``balance``/``available_cash``。
    """
    import math

    raw_total = getattr(bal, "total_fund", None)
    if raw_total is not None:
        try:
            reported_total = float(raw_total)
        except (TypeError, ValueError):
            reported_total = math.nan
        if math.isfinite(reported_total) and reported_total > 0 and reported_total >= cash:
            return reported_total
        logger.debug(
            "dashboard 资金: 柜台 total_fund=%r 不可采信（非有限/非正/小于总现金 %.2f），"
            "回退 cash+pos_mv",
            raw_total,
            cash,
        )
    return cash + pos_mv


def _dashboard_account_id() -> str:
    """dashboard / 持仓快照行的账户归属：当前活跃账户，异常或空串回退 ``default``。

    前端「交易页-持仓」按 ``p.account_id || 'default'`` 与 activeAccountId 过滤
    （PositionsView），行缺本字段会被当成 ``default`` 丢弃。读账户失败不拦采集，
    只降级为 ``default`` 并留 debug 日志（资金/持仓展示优先于账户标签）。
    """
    try:
        from my_trader_pkg.execution.accounts import get_active_account

        account_id = str(get_active_account() or "").strip()
    except Exception:
        logger.debug("读取活跃账户失败，持仓行 account_id 回退 default", exc_info=True)
        return "default"
    return account_id or "default"


def _pa_position_rows(
    pos_snapshot: Mapping[str, Any], *, account_id: str
) -> tuple[list[dict], float]:
    """把 PA 直销持仓快照转成前端持仓行，并汇总浮动盈亏（唯一 position→row 转换）。

    dashboard 周期采集与 REQ_SNAPSHOT / REST ``/api/positions`` 共用本 helper，
    禁止再出现第二份行构造。字段语义沿用 dashboard 历史契约：A 股现货
    ``side`` 恒 LONG、``margin_used`` 恒 0（DQ-XTA-3 裁决 A）；每行额外带
    ``account_id``，供前端按活跃账户过滤柜台持仓行。
    """
    import math
    import time

    unrealized_pnl = 0.0
    rows: list[dict] = []
    for _iid, _p in pos_snapshot.items():
        try:
            _qty = _p["qty"] if isinstance(_p, dict) else int(getattr(_p, "qty", 0) or 0)
            _mv = (
                _p["market_value"]
                if isinstance(_p, dict)
                else float(getattr(_p, "market_value", None) or 0.0)
            )
            _ap = (
                _p["avg_price"]
                if isinstance(_p, dict)
                else float(getattr(_p, "avg_price", 0.0) or 0.0)
            )
        except (TypeError, KeyError):
            logger.debug("持仓条目解析失败，跳过该条目: %r", _iid, exc_info=True)
            continue
        if not math.isfinite(_mv) or _qty == 0:
            continue
        _cost = abs(_qty) * _ap if math.isfinite(_ap) and _ap > 0 else 0.0
        _upnl = _mv - _cost
        if math.isfinite(_upnl):
            unrealized_pnl += _upnl
        rows.append(
            {
                "instrument_id": str(_iid),
                "side": "LONG",  # A股现货户只能做多
                "quantity": abs(_qty),
                "avg_entry_price": _ap if math.isfinite(_ap) and _ap > 0 else None,
                "unrealized_pnl": _upnl if math.isfinite(_upnl) else 0.0,
                "realized_pnl": 0.0,
                # DQ-XTA-3 (2026-08-19 资金口径权威化): margin_used 语义
                # 按裁决 A 股现货恒 0 —— 历史用持仓市值 _mv 冒充保证金
                # (XTAS-013 反向同族), 冻结语义归 cash_frozen。
                "margin_used": 0.0,
                "timestamp_ns": int(time.time_ns()),
                "account_id": account_id,
            }
        )
    return rows, unrealized_pnl


def _live_pa_position_rows() -> list[dict]:
    """读取 PA 直销持仓快照并组装持仓行；无快照或读取失败返回空列表。

    REST ``/api/positions`` 与 REQ_SNAPSHOT 首屏必须与 dashboard 同源：同一
    PA 快照、同一行构造（含 ``account_id``）。历史把 ``positions`` 硬编码为
    ``[]``，导致接口与首屏永远为空、与 dashboard 持仓数自相矛盾。
    """
    snapshot: Mapping[str, Any] | None = None
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        snapshot = PortfolioAccess.get_instance().get_position_snapshot()
    except Exception:
        logger.debug("读取 PA 持仓快照失败，REQ_SNAPSHOT positions 回退空", exc_info=True)
    if not snapshot:
        return []
    rows, _unrealized_pnl = _pa_position_rows(snapshot, account_id=_dashboard_account_id())
    return rows


def _collect_pa_dashboard_fund() -> dict[str, float]:
    """R3-4/R3-5: 从 PortfolioAccess._fund_slots 直接读真实资金, 不走 provider fallback."""
    import math

    out: dict[str, float] = {}
    try:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        default_key = getattr(pa, "_default_account_id", "") or "default"
        slot = None
        with pa._fund_lock:
            fund_slots = getattr(pa, "_fund_slots", None)
            if isinstance(fund_slots, dict):
                slot = fund_slots.get(default_key)
            if slot is None and isinstance(fund_slots, dict) and fund_slots:
                latest = max(fund_slots.values(), key=lambda s: s.ts)
                if latest.balance is not None:
                    slot = latest
        if slot is None:
            # 登记 (2026-08-17 第三轮审计 SED-HX-404): set_fund_balance 在同一把锁内
            # 同步双写 _fund_slots 与 _fund_balance, 本 legacy fallback 生产不可达,
            # 仅测试直接注入 pa._fund_balance 的路径会走到这里.
            with pa._fund_lock:
                legacy = getattr(pa, "_fund_balance", None)
            if legacy is None:
                # R3-5 诊断 (2026-06-23): _fund_slots 与 old _fund_balance 均为空,
                # 说明没有通道把资金写到 PA. 降 warning 而非 debug, 方便生产定位.
                # 2026-09-19 去重 (恒红治理): 该条件在无资产推送的部署形态下恒成立
                # （MC 五户仿真引擎实测 54,353 条 / 占活跃告警 44%），旧版每次周期
                # 采集必告一次，真告警被淹没。改为内容指纹去重，详见模块级常量说明。
                global _pa_fund_missing_fingerprint
                _slot_count = len(fund_slots) if isinstance(fund_slots, dict) else -1
                _fp = f"{default_key}\x00{_slot_count}"
                if _fp != _pa_fund_missing_fingerprint:
                    _pa_fund_missing_fingerprint = _fp
                    logger.warning(
                        "metrics: PortfolioAccess._fund_slots 为空 (default_key=%s, "
                        "slot_count=%d), 资金 dashboard 将显示 '—' —— 确认 xtquant "
                        "_on_asset_safe 已推送 / NAVActor 通道正确",
                        default_key,
                        _slot_count,
                    )
                return out
            bal = legacy
        else:
            bal = slot.balance
            if bal is None:
                return out
        # P1-21（2026-10-18）：假值默认收敛为「默认 None + ``or 0.0`` 显式兜底」，
        # 缺失/None → 0.0 与历史逐字节等价；资金字段 None 不穿透到 cash/balance。
        avail = float(getattr(bal, "available_fund", None) or 0.0)
        froz = float(getattr(bal, "frozen_fund", None) or 0.0)
        if not (math.isfinite(avail) and math.isfinite(froz)):
            return out
        cash = avail + froz
        out["cash"] = cash
        out["balance"] = cash
        # BUG-XTA-107 (XTA round1 审计 2026-08-19): 可用资金独立字段 —— cash=可用+冻结曾被
        # 前端标「可用资金」直接展示，挂单占用被当可下单额度。
        out["available_cash"] = avail
        # R3-5 (2026-06-23): 展示通道持仓优先从 PA 直销快照读 (xtquant 通道),
        # 空则回退到 NT Portfolio (华鑫/CTP 通道, 它们 instrument 在 NT Cache 已注册).
        pos_snapshot = pa.get_position_snapshot()
        if pos_snapshot:
            # xtquant 直销: 持仓含柜台直报 market_value, 无需 MDV 取价
            pos_mv = 0.0
            for _p in pos_snapshot.values():
                try:
                    _mv = (
                        _p["market_value"]
                        if isinstance(_p, dict)
                        else float(getattr(_p, "market_value", None) or 0.0)
                    )
                except (TypeError, KeyError):
                    _mv = 0.0
                if math.isfinite(_mv):
                    pos_mv += _mv
            out["position_count"] = len(pos_snapshot)
        else:
            # NT Portfolio 路径 (华鑫/CTP): 通过 MDV 取价计算持仓市值
            try:
                from my_trader_pkg.market.market_data_view import get_market_data_view

                mdv = get_market_data_view()
            except Exception:
                mdv = None
            pos_mv = 0.0
            if mdv is not None:
                for iid, qty in pa.get_all_positions().items():
                    if qty == 0:
                        continue
                    try:
                        price = mdv.get_price_or_none(iid)
                    except Exception:
                        price = None
                    if price is None or not math.isfinite(price):
                        continue
                    try:
                        pos_mv += abs(float(qty)) * float(price)
                    except (TypeError, ValueError):
                        logger.debug("持仓市值计算失败，跳过该持仓: %r", iid, exc_info=True)
                        continue
        # 2026-12-02（大QMT 实盘显示缺陷）：总权益优先柜台直报总额（``total_fund``，
        # 即柜台 ``total_asset``）；缺失/异常才回退 cash+pos_mv。不能用
        # ``cash + pos_mv`` 单独兜口径：PA 持仓快照为空时会把柜台已直报的市值丢掉，
        # 总权益退化成可用资金（本机 5941.31 → 816.31）。判据见
        # ``_dashboard_equity_total``，cash/balance/available_cash 语义不变。
        out["total_equity"] = _dashboard_equity_total(bal, cash, pos_mv)
        # DQ-XTA-8 (2026-08-19 资金口径权威化): 资金新鲜度透出 —— 历史 payload
        # 无时间戳, 断连旧值无视觉区分 (XTAS-017)。fund_as_of 为快照墙钟
        # epoch 秒, 前端据此渲染陈旧角标; 0 表示未知。键名与三处消费方
        # (schemas.py 透传白名单 / app.ts WS / DashboardView) 契约一致
        # (24h 审计 2026-08-21: 旧键 as_of 与消费方 fund_as_of 断裂, 陈旧
        # 角标恒不出现)。
        try:
            from my_trader_pkg.adapters.common.funds_caliber import normalize_timestamp_ns

            as_of_ns = normalize_timestamp_ns(getattr(bal, "timestamp", 0))
            out["fund_as_of"] = float(as_of_ns / 1_000_000_000.0) if as_of_ns > 0 else 0.0
        except Exception:
            out["fund_as_of"] = 0.0
        # R3-5 (2026-06-23): 从 PA 持仓快照构建 positions 列表和 unrealized_pnl,
        # 推送到前端渲染"持仓股"列表和"浮动盈亏"卡片.
        # 2026-12-06: 行构造收敛到 ``_pa_position_rows``（与 REQ_SNAPSHOT 同源），
        # 每行补 account_id —— 前端按活跃账户过滤，缺字段的柜台持仓会被丢弃。
        if pos_snapshot:
            positions, unrealized_pnl = _pa_position_rows(
                pos_snapshot, account_id=_dashboard_account_id()
            )
            out["unrealized_pnl"] = unrealized_pnl if math.isfinite(unrealized_pnl) else 0.0
            out["positions"] = positions  # type: ignore[assignment]
    except Exception as e:
        # R3-5 修复 (2026-06-23): 从 debug 升 warning —— 资金不显示是 dashboard
        # 首页空白/显示 '—' 的根因之一, debug 级在生产会被丢弃, 无法定位.
        logger.warning("metrics: _collect_pa_dashboard_fund 失败 (dashboard 资金将为空): %s", e)
    return out


def _client_attached(exec_client: Any) -> bool:
    """连接灯统一判定: 华鑫形态优先 ``_connected_event``, 否则回退 NT ``is_connected``.

    EA-A2-01 (audit 2026-09-16): xtquant 通道客户端没有华鑫私有
    ``_connected_event`` —— 硬读该属性（getattr 缺省一个未 set 的 Event）令真实
    通道心跳恒 disconnected；BUG-LABEL-1 只修了标签二次标定, 漏了布尔本体。
    与 kernel_snapshot.py 连接灯同权威（NT client.is_connected）。
    """
    _ce = getattr(exec_client, "_connected_event", None)
    if _ce is not None:
        return bool(_ce.is_set())
    if exec_client is None:
        return False
    # 防御性对齐 kernel_snapshot._client_connected: is_connected 缺失按未连接报
    # （安全方向），不因未知通道客户端形态抛 AttributeError。
    _ic = getattr(exec_client, "is_connected", None)
    if _ic is not None:
        return bool(_ic)
    return False


def _resolve_quote_source_state(
    *,
    fake_quotes: bool,
    paper_trading: bool,
    paper_real: bool = False,
    sim_source: Any,
    exec_client: Any,
) -> tuple[bool, str]:
    """行情源心跳 connected 与来源标签的判定（metrics_tick_loop 纯函数段）.

    BUG-SIM-301 修复 (2026-08-17): paper 优先于 fake —— 两者同开时
    （--fake-quotes --paper，heavy e2e 标准启动形态）引擎不持
    SimQuoteSource 引用（sim_source 恒 None），旧分支序让心跳恒
    connected=False、标签错标 "sim"。非 fake/paper 时标签由调用方按
    数据通道开关二次标定（BUG-LABEL-1），此处返回占位 "huaxin"。

    paper-real (2026-08-21): 真实行情 + PAPER 撮合 —— 心跳 connected
    仍以 PAPER exec client 连接态为准 (撮合侧), 标签 "paper-real"
    (与合成 paper 区分, 便于 /api/health 监控辨识)。
    """
    if paper_real:
        return exec_client is not None and exec_client.is_connected, "paper-real"
    if paper_trading:
        return exec_client is not None and exec_client.is_connected, "paper"
    if fake_quotes:
        return sim_source is not None and sim_source.running, "sim"
    return _client_attached(exec_client), "huaxin"


async def metrics_tick_loop(
    *,
    bridge: Any,
    strategies_by_name: dict[str, Any],
    exec_client: Any,
    sim_source: Any,
    attribution_engine: Any,
    fake_quotes: bool,
    paper_trading: bool,
    paper_real: bool = False,
    interval_sec: float = 1.0,
    liveness_ack: Callable[[], None] | None = None,
) -> None:
    """周期性采集多个子系统指标推送到 Prometheus + Web dashboard.

    抽取自 ``run_engine_with_node._run_async`` line 1262-1495.

    采集子系统（按子频率）
    ----------------------
    - 每 1s：huaxin_connected / circuit_breaker_state / quote channel metrics /
      strategies running / dashboard_metrics
    - 每 5s（_tick % 5 == 0）：perf_stats / risk indicators
    - 每 10s（_tick % 10 == 0）：system_load / error_metrics
    - 每 30s（_tick % 30 == 0）：attribution snapshot persist

    Parameters
    ----------
    bridge : EventBridge
        ``bridge.publish_dashboard_metrics`` / ``bridge.get_quote_metrics`` 必需.
    strategies_by_name : dict[str, Strategy]
        strategy_id → strategy；用于统计运行中的策略数.
    exec_client : ExecutionClient
        默认账户 exec_client（fake_quotes 模式下为 None）.
    sim_source : SimQuoteSource | None
        ``fake_quotes=True`` 时的合成行情源（其它模式可为 None）.
    attribution_engine : AttributionEngine
        ``attribution_engine.persist_snapshot`` 周期触发.
    fake_quotes : bool
        模式标志.
    paper_trading : bool
        模式标志.
    interval_sec : float
        每次循环 sleep 秒数（默认 1.0，与原行为一致）.
    liveness_ack : Callable[[], None] | None
        G3-5 (2026-09-06) 接线位: 主循环每轮调用一次的存活确认钩子
        （ProcessIntegrityMonitor.heartbeat_ack）。ack 失败只 debug 记日志
        —— 观测钩子不得影响指标采集主职责。注意: 该 ack 与 emitter 心跳
        线程推进 seq 重置的是同一计时器, 主循环 stall 且 emitter 心跳
        存活时仍互为掩蔽; 双计时器拆分为独立工程债。

    退出条件
    --------
    收到 ``asyncio.CancelledError`` 时优雅退出；其它异常打 debug 日志后继续.
    """
    import asyncio

    from my_trader_pkg.adapters.common.metric_helper import get_registry as _get_mh_registry

    _attribution_tick = 0
    # BUG-XTC-106（XTC 一轮 / XTCS-041）：收盘封板判重 —— 已封板的 CN 日历日.
    _kline_close_flush_day = ""
    while True:
        try:
            if liveness_ack is not None:
                try:
                    liveness_ack()
                except Exception as ack_e:
                    logger.debug(f"liveness_ack failed: {ack_e}")
            # BUG-SIM-301 修复 (2026-08-17): paper 与 fake_quotes 可同开
            # （--fake-quotes --paper 是 heavy e2e harness 的标准启动形态），
            # 且此时引擎不持 SimQuoteSource 引用（sim_source 恒 None，paper
            # 行情由 PaperTradingMarketDataClient 内部供给）。旧分支序
            # ``if fake_quotes`` 遮蔽 paper 分支 → 心跳恒 connected=False、
            # 标签错标 "sim"，与同 payload 的 trader_attached=True 自相矛盾。
            # 分支判定抽成纯函数 _resolve_quote_source_state 便于单测钉死
            # 组合形态（fake+paper 同开，既有测试仅覆盖单开）。
            connected, quote_source_label = _resolve_quote_source_state(
                fake_quotes=fake_quotes,
                paper_trading=paper_trading,
                paper_real=paper_real,
                sim_source=sim_source,
                exec_client=exec_client,
            )
            if not fake_quotes and not paper_trading and not paper_real:
                # BUG-LABEL-1 修复 (2026-07-26): 非 fake/paper 时标签曾恒为
                # "huaxin"——xtdata/CTP 通道下 /api/health 的 quote.source
                # 误报通道来源（xtquant 通道 e2e 实测坐实）。按数据通道开关标定。
                from my_trader_pkg.env_utils import env_bool as _label_env_bool

                if _label_env_bool("XTQUANT_DATA_ENABLED"):
                    quote_source_label = "xtquant"
                elif _label_env_bool("CTP_DATA_ENABLED"):
                    quote_source_label = "ctp"
                else:
                    # BigQMT 执行域会刻意关闭旧 direct 行情 env；真正的
                    # MiniQMT 行情由 canonical data_profile 驱动，不能因此
                    # 回退误标为 huaxin。
                    from my_trader_pkg.adapters.xtquant import (
                        miniquote_data_profile_selected as _miniquote_profile_selected,
                    )

                    quote_source_label = "xtquant" if _miniquote_profile_selected() else "huaxin"
                # 熔断器状态（项目规则 7.3 circuit_breaker_state Gauge）
                cb = getattr(exec_client, "_circuit_breaker", None)
                if cb is not None:
                    try:
                        cb_status = cb.get_status()
                        cb_state_str = cb_status.get("state", "CLOSED")
                        cb_name = cb_status.get("name", "execution")
                        _state_map = {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}
                        cb_val = _state_map.get(cb_state_str, 0)
                        _reg = _get_mh_registry()
                        if _reg is not None:
                            _reg.circuit_breaker_state.set(float(cb_val), cb_name)
                    except Exception as e:
                        logger.debug("熔断器状态指标采集失败: %s", e)
            _reg = _get_mh_registry()
            if _reg is not None:
                _reg.huaxin_connected.set(1.0 if connected else 0.0)

            # 业绩归因：每 30s 写一次快照 + 推前端
            _attribution_tick += 1
            if _attribution_tick % 30 == 0:
                try:
                    attribution_engine.persist_snapshot()
                except Exception as e:
                    logger.debug("attribution persist 失败: %s", e)

                # KlineBarAggregator state: 同周期持久化, engine 重启后由
                # restore_kline_bar_aggregator_state (engine startup) 拉回.
                # 失败吞下不影响主流程.
                try:
                    from my_trader_pkg.engine.persistence import KlineBarBucketRepo
                    from my_trader_pkg.market.kline_bar_aggregator import get_default_aggregator

                    _agg = get_default_aggregator()
                    if len(_agg) > 0:
                        _records = _agg.snapshot_records()
                        if _records:
                            KlineBarBucketRepo.upsert_many(_records)
                except Exception as e:
                    logger.debug("kline bar bucket snapshot 失败: %s", e)

                # BUG-XTC-106（XTC 一轮 / XTCS-041）：收盘封板 —— 15:00:05 后
                # 每日一次绕过节流强制推送当日最后一根 bar（等 15:00:00 收盘
                # quote 落桶），保证前端 close=真实收盘价；按 CN 日历日判重，
                # 次日自动复位。失败吞下（封板失败仅损失一次推送）。
                try:
                    from datetime import datetime as _dt_cn

                    from my_trader_pkg.common.tz_utils import _CN_TZ

                    _now_cn = _dt_cn.now(_CN_TZ)
                    _flush_key = _now_cn.strftime("%Y%m%d")
                    _hms = (_now_cn.hour, _now_cn.minute, _now_cn.second)
                    if _hms >= (15, 0, 5) and _kline_close_flush_day != _flush_key:
                        _kline_close_flush_day = _flush_key
                        bridge.flush_kline_close_bars(int(_now_cn.timestamp() * 1_000_000_000))
                except Exception as e:
                    logger.debug("kline 收盘封板触发失败: %s", e)

            # 时钟漂移：把 ClockSkewTracker EWMA 推到 Prometheus gauge
            try:
                from my_trader_pkg.common.clock_skew import tracker as _skew

                snap = _skew.snapshot()
                if snap["samples"] > 0:
                    _reg = _get_mh_registry()
                    if _reg is not None:
                        _reg.clock_skew_seconds.set(snap["ewma_seconds"], "engine")
            except Exception as e:
                logger.warning("clock_skew snapshot 采集失败: %s", e)

            # Rust dispatch_queue 背压 / system_load / error_metrics / perf_stats
            # 仅在真实路径采集（fake/paper 模式没有 huaxin_factory 数据）
            if not fake_quotes and not paper_trading:
                _collect_huaxin_dispatch_metrics()
                if _attribution_tick % 10 == 0:
                    _collect_huaxin_system_load_metrics()
                if _attribution_tick % 10 == 0:
                    _collect_huaxin_error_metrics()
                if _attribution_tick % 5 == 0:
                    _collect_huaxin_perf_stats_metrics()

            # 风控状态指标：每 5 次心跳（5s）采集一次
            if _attribution_tick % 5 == 0:
                _collect_risk_indicator_metrics(exec_client)

            # 策略运行数指标
            # P2-20260522-08 FIX: NT Strategy.state 是 ComponentState 枚举,
            # 其 .value 是 int (RUNNING=3), 原写法 `.value == "RUNNING"` 恒 False,
            # 致 _running_count 永远求 0 → 兜底回退到 len(strategies_by_name),
            # 与 Gauge 描述「当前 RUNNING 状态的策略数」完全脱钩(停策略后也不下降).
            # 改用 .name 字段比对字符串「RUNNING」, 同时兼容 ComponentState 枚举与
            # state() 可调用形态（#11516）；不可归一的 state 按 UNKNOWN 且不写 repr。
            try:
                _running_count = 0
                _state_unreadable_all = True
                for s in strategies_by_name.values():
                    st = getattr(s, "state", None)
                    if st is None:
                        continue
                    _state_unreadable_all = False
                    if _strategy_status_str(s) == "RUNNING":
                        _running_count += 1
                # 兜底: 仅当注册了策略但全部 state 不可读时, 回退总数避免指标全空;
                # 若 state 能读出且全部不是 RUNNING(=全停), Gauge 必须如实报 0.
                if _running_count == 0 and strategies_by_name and _state_unreadable_all:
                    _running_count = len(strategies_by_name)
                _reg = _get_mh_registry()
                if _reg is not None:
                    _reg.strategies_running.set(float(_running_count))
            except Exception as e:
                # EA-A2-02 (audit 2026-09-16): 原裸 except pass 令该 Gauge 采集
                # 静默失效无任何留痕（与同函数其它 except 分支留痕不对称）。
                logger.debug("策略运行数指标采集失败: %s", e)

            # 行情通道指标 + dashboard 推送
            qm = bridge.get_quote_metrics()
            last_emit_ns = qm["last_emit_ns"]
            last_emit_age_sec = _quote_emit_age_sec(clock, last_emit_ns)
            _fund_metrics = _collect_pa_dashboard_fund()
            bridge.publish_dashboard_metrics(
                {
                    "total_quotes": qm["emit_count"],
                    "connected": connected,
                    # EA-A2-01: trader_attached 与 connected 同源（_client_attached）,
                    # xtquant 形态回退 is_connected, 不再恒 False。
                    "trader_attached": _client_attached(exec_client),
                    "active_strategies": _running_count,
                    "strategies": len(strategies_by_name),
                    "quote_channel": {
                        "emit_count": qm["emit_count"],
                        "drop_count": qm["drop_count"],
                        # D-5: 锁竞争超时丢帧独立暴露 (正常恒 0, >0 即数据线程阻塞)
                        "lock_drop_count": qm.get("lock_drop_count", 0),
                        "active_instruments": qm["active_instruments"],
                        "last_emit_age_sec": last_emit_age_sec,
                        "source": quote_source_label,
                    },
                    **_fund_metrics,
                }
            )
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.debug("metrics loop: %s", e)
            await asyncio.sleep(interval_sec)


# ──────────────────────────────────────────────────────────────────
# S-011 修复 (2026-05-24): EOD 数据自动 dump loop
# ──────────────────────────────────────────────────────────────────


def _is_trading_day_for_eod_dump(day: Any) -> bool:
    """eod_dump_loop 的交易日闸（R10-A-6，2026-09-22 第十轮复核）。

    日历单源 = ``market.trading_session``（XSHG，含调休）；导入/判定异常时返回
    ``True``（fail-open 到「问柜台」）—— 多问一次柜台只是噪音，漏掉真交易日的
    开盘基线会让 EOD 绝对持仓核对整链退化。
    """
    try:
        from my_trader_pkg.market.trading_session import is_trading_day

        return bool(is_trading_day(day))
    except Exception:
        logger.debug("eod_dump_loop 交易日判定失败，按交易日处理", exc_info=True)
        return True


async def eod_dump_loop(
    *,
    exec_client: Any,
    log_dir: Any = None,
    interval_sec: float = 60.0,
    opening_window: tuple[str, str] = ("09:00", "09:25"),
    closing_window: tuple[str, str] = ("14:55", "15:30"),
    query_timeout: float = 15.0,
) -> None:
    """每分钟检查时间窗口,盘前 dump opening baseline / 收盘后 dump 柜台数据.

    S-011 修复:本机进程 ``hx-eod-reconcile.service`` 是独立进程,不能直接复用
    HFT Engine 已登录的 huaxin client;改由 Engine 主进程在 14:55-15:30 窗口
    内一次性把柜台 query_trades / query_all_positions 结果 dump 到
    ``logs/eod_counterparty_*_YYYYMMDD.json``,本机进程 timer 15:10 触发的
    reconcile 脚本通过 ``--counterparty-*`` 读这些 dump.

    Args:
        exec_client: 已登录的 HuaxinExecutionClient(``ec.query_trades`` /
            ``ec.query_all_positions`` 可用);为 None 时整个 loop 退出(dry-run /
            fake_quotes 无意义触发).
        log_dir: dump 输出目录(默认走 ``configs.eod.report_dir``).
        interval_sec: 时间检查周期,默认 60s(窗口宽度 30 分钟,足够窗口内被命中).
        opening_window: ``("HH:MM", "HH:MM")`` 盘前快照窗口,默认 09:00-09:25.
        closing_window: 收盘后 dump 窗口,默认 14:55-15:30(15:10 本机进程 timer 之前
            必须落地;3 分钟前移给 query 重试和写盘留余量).
        query_timeout: 单次 ec.query_* 超时,默认 15s.

    退出条件
    --------
    收到 ``asyncio.CancelledError`` 时优雅退出;exec_client 为 None 立刻退出.
    其它异常打 warning 日志后继续 — 不要让单日 dump 失败把 loop 永久杀掉.

    幂等性
    ------
    用 ``_dumped_dates`` 集合记录已 dump 的 ``(date, "open"|"close")`` 二元组,
    保证单日只 dump 一次.重启 Engine 会丢失该状态——重启后命中窗口会**重复**
    dump 一次(原子 rename 覆盖,无脏数据).
    """
    import asyncio
    from datetime import datetime
    from datetime import time as _time

    from my_trader_pkg.common.tz_utils import now_cn

    if exec_client is None:
        logger.info("eod_dump_loop: exec_client=None,跳过(dry-run/fake_quotes 模式)")
        return

    # log_dir 默认走 configs.eod.report_dir,与 eod_reconcile.py 读路径对齐.
    if log_dir is None:
        try:
            # R10-B-1（2026-09-22 第十轮复核）：改调权威函数 _get_report_dir ——
            # 旧实现只读 config 不看 MT_EOD_REPORT_DIR env 覆盖层，读侧
            # (eod_reconciliation._get_report_dir) 却是 env 优先 ⇒ 导出该 env 时
            # 引擎写 A 目录、对账读 B 目录的「写读分裂」。权威函数同时覆盖
            # env → config → "logs" 三层，与本行注释的原意图一致。
            from my_trader_pkg.reconciliation.eod_reconciliation import _get_report_dir

            log_dir = _get_report_dir()
        except Exception:
            log_dir = "logs"

    def _parse_hhmm(s: str) -> _time:
        h, m = s.split(":")
        return _time(int(h), int(m))

    open_start, open_end = _parse_hhmm(opening_window[0]), _parse_hhmm(opening_window[1])
    close_start, close_end = _parse_hhmm(closing_window[0]), _parse_hhmm(closing_window[1])

    dumped_dates: set[tuple[str, str]] = set()
    logger.info(
        "eod_dump_loop 启动: opening=%s closing=%s interval=%.0fs",
        opening_window,
        closing_window,
        interval_sec,
    )

    while True:
        try:
            from my_trader_pkg.reconciliation.eod_dump import (
                dump_counterparty_data,
                dump_opening_baseline,
            )

            cn_now: datetime = now_cn()
            t = cn_now.time().replace(microsecond=0)
            ds = cn_now.strftime("%Y%m%d")

            # R10-A-6（2026-09-22 第十轮复核）：非交易日直接跳过 —— 引擎常驻时周末/
            # 节假日窗口内会照常向（多半未登录的）柜台发 query，落「周六日期」的
            # baseline/dump 垃圾文件并刷错误日志。日历单源 = market.trading_session
            # （XSHG，含调休）；判定失败按「是交易日」保守处理（宁可多问一次柜台，
            # 也不漏真交易日的基线）。
            if not _is_trading_day_for_eod_dump(cn_now.date()):
                await asyncio.sleep(interval_sec)
                continue

            if open_start <= t <= open_end and (ds, "open") not in dumped_dates:
                logger.info("eod_dump_loop: 命中盘前窗口 %s,执行 opening_baseline dump", t)
                _baseline_path = await dump_opening_baseline(
                    exec_client, log_dir, date_str=ds, timeout=query_timeout
                )
                # R10-A-2（2026-09-22 第十轮复核）：失败不标记已做 —— 旧逻辑 await
                # 返回后无条件 add（dump_opening_baseline 失败仅 logger.error 返回
                # None 不抛），09:00 柜台尚未就绪时当日基线永久缺失且窗口内不重试,
                # 「开盘基线+日内净变动=柜台持仓」绝对核对静默坍缩为方向检查。
                # 失败保持未标记 → 下个 interval 重试直至窗口结束；NAV 跨日重置
                # 挂在成功分支（基线未落时重置日内统计无意义）。
                if _baseline_path is not None:
                    dumped_dates.add((ds, "open"))
                    # BUG-005 修复：跨日重置 NAV 日内统计（_opening_nav / _nav_high / _nav_low）
                    try:
                        from my_trader_pkg.strategy_support.nav_estimator import get_nav_estimator

                        _nav_est = get_nav_estimator()
                        if _nav_est is not None:
                            _nav_est.reset_intraday()
                    except Exception:
                        logger.debug("NAV reset_intraday 失败 (non-fatal)", exc_info=True)
                else:
                    logger.error(
                        "eod_dump_loop: opening_baseline dump 失败（%s），窗口内将于下个周期重试",
                        ds,
                    )

            if close_start <= t <= close_end and (ds, "close") not in dumped_dates:
                logger.info("eod_dump_loop: 命中收盘窗口 %s,执行 counterparty dump", t)
                await dump_counterparty_data(
                    exec_client, log_dir, date_str=ds, timeout=query_timeout
                )
                # C-4 §1/§6: 同时 dump 本地 NAV 与当日盈亏，供 eod_reconcile.py
                # 做资产总值与盈亏对账（之前因本地端未注入而跳过）
                from my_trader_pkg.reconciliation.eod_dump import dump_local_nav_pnl

                await dump_local_nav_pnl(log_dir, date_str=ds)
                # BUG-XTA-106 (XTA round1 审计 2026-08-19): 柜台资产 dump —— 此前 set_counterparty_asset
                # 生产零调用, EOD 资金对账恒跳过; 经 FundQueryProvider 全局单源取真值,
                # provider 不可用时不产文件（防假对账红）；同步函数不慢慢等。
                from my_trader_pkg.reconciliation.eod_dump import dump_counterparty_asset

                dump_counterparty_asset(log_dir, date_str=ds)
                # DQ-XTA-12 (XTA round1 审计 2026-08-19, 合并后追修): 柜台盈亏 dump
                # 接线 —— #3715 落盘了 dump 侧与 reconcile 侧注入, 但收盘窗口漏调
                # dump_counterparty_pnl, 自动发现恒缺文件 → 盈亏对账节恒跳过
                # (与 set_counterparty_asset 同族 "写而不读")。无昨日 NAV 基准 /
                # provider 不可用时函数内部跳过并返回 None (防假对账红)。
                from my_trader_pkg.reconciliation.eod_dump import dump_counterparty_pnl

                dump_counterparty_pnl(log_dir, date_str=ds)
                dumped_dates.add((ds, "close"))

            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            logger.info("eod_dump_loop 收到取消信号,退出")
            break
        except Exception as e:
            logger.warning("eod_dump_loop 异常,本轮跳过: %s", e, exc_info=True)
            await asyncio.sleep(interval_sec)


async def power_guard_loop(
    *,
    interval_sec: float = 30.0,
    wake_threshold_sec: float = 120.0,
    alert: bool = True,
) -> None:
    """R10-C-1（2026-09-22 第十轮复核）：宿主电源守夜。

    两件事：

    1. **阻止系统空闲睡眠**（``prevent_system_sleep``）—— 客户机（笔记本/办公 PC）
       交易时段睡眠会让条件单 ``TIME_AT`` 迟到静默触发、行情断流窗口无追平、
       调度批任务错过即跳；``MT_PREVENT_SYSTEM_SLEEP=0`` 可显式关闭。
    2. **检测「刚睡醒」** —— wall（含 suspend）与 monotonic（不含 suspend）增量差
       超过 ``wake_threshold_sec`` 即判定系统睡过一觉，WARNING + 告警提示核对持仓
       与未决条件单（睡醒后第一个 tick 可能以缺口价集中触发）。

    退出与容错：``asyncio.CancelledError`` 优雅退出；其余异常记 debug 后继续 ——
    守夜是增强项，不得影响引擎主循环。告警通道故障只 debug（同 EOD 缺失告警语义）。
    """
    import asyncio  # 局部 import(模块顶层不导 asyncio, 同 :1084 / :1445 先例)

    from my_trader_pkg.common.host_power import SleepWakeDetector, prevent_system_sleep

    if not prevent_system_sleep():
        logger.info("power_guard_loop: 未施加系统睡眠约束（平台不支持或已被显式关闭）")
    detector = SleepWakeDetector(threshold_sec=wake_threshold_sec)
    while True:
        try:
            slept = detector.poll()
            if slept is not None:
                _slept_sec = int(round(slept))
                logger.warning(
                    "power_guard_loop: 检测到系统休眠约 %ss 后唤醒 —— 行情/条件单/批任务"
                    "可能已错过窗口，请核对持仓与未决条件单",
                    _slept_sec,
                )
                if alert:
                    _send_alert_safe(
                        title="终端所在机器曾休眠",
                        message=(
                            f"检测到约 {_slept_sec}s 的系统休眠：睡醒后第一个行情 tick "
                            f"可能以缺口价触发条件单，且批任务可能已错过窗口，请核对持仓。"
                        ),
                        category="host",
                    )
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            logger.info("power_guard_loop 收到取消信号,退出")
            break
        except Exception as e:
            logger.debug("power_guard_loop 异常 (non-fatal): %s", e)


async def resource_guard_loop(
    *,
    interval_sec: float = 300.0,
    alert: bool = True,
) -> None:
    """R10-B-2 / R10-C-5（2026-09-22 第十轮复核）：运行期磁盘与内存水位守护。

    覆盖面：state_db 与备份落盘盘、日志盘、EOD 产物盘、**QMT 行情缓存盘**
    （``XTQUANT_USERDATA_DIR/datadir``，回测与实盘共用、只增不减 —— 此前完全不在
    监控面内；磁盘写满会把 SQLite 写失败误判成「本地抖动」并把柜台熔断器打到 OPEN）。

    语义：进入低水位与恢复各报一次（跳变语义防刷屏）；采样失败的路径按未知跳过
    （不用未知值冒充达标/告警）；``MT_RESOURCE_GUARD_ENABLED=0`` 可关。
    """
    import asyncio  # 局部 import(模块顶层不导 asyncio, 同 :1084 / :1445 先例)

    from my_trader_pkg.common.host_resources import (
        ResourceGuard,
        qmt_data_paths,
        sample_disk,
        sample_memory,
    )
    from my_trader_pkg.engine.persistence import _resolved_db_path
    from my_trader_pkg.env_utils import env_bool, env_str_raw
    from my_trader_pkg.reconciliation.eod_reconciliation import _get_report_dir

    def _collect_paths() -> dict[str, Any]:
        paths: dict[str, Any] = {}
        try:
            paths["state_db 盘"] = _resolved_db_path()
        except Exception:
            logger.debug("state_db 落点解析失败，跳过该采样点", exc_info=True)
        log_dir = env_str_raw("MT_WEB_LOG_DIR", "").strip()
        if log_dir:
            paths["日志盘"] = log_dir
        try:
            paths["EOD 产物盘"] = _get_report_dir()
        except Exception:
            logger.debug("EOD 报告目录解析失败，跳过该采样点", exc_info=True)
        paths.update(qmt_data_paths())
        return paths

    guard = ResourceGuard()
    while True:
        try:
            if env_bool("MT_RESOURCE_GUARD_ENABLED", True):
                events = guard.evaluate(
                    disk_samples=sample_disk(_collect_paths()),
                    memory=sample_memory(),
                )
                for kind, message in events:
                    if kind.startswith("disk_ok:") or kind == "mem_ok":
                        logger.info("resource_guard_loop: %s", message)
                        continue
                    logger.warning("resource_guard_loop: %s", message)
                    if alert:
                        _send_alert_safe(
                            title="终端主机资源水位告警",
                            message=f"{message}；磁盘写满/内存耗尽会影响落库与下单，请及时清理。",
                            category="host",
                        )
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            logger.info("resource_guard_loop 收到取消信号,退出")
            break
        except Exception as e:
            logger.debug("resource_guard_loop 异常 (non-fatal): %s", e)


async def clock_drift_guard_loop(
    *,
    instruments: list[str] | tuple[str, ...] | None = None,
    data_client: Any | None = None,
    interval_sec: float = 60.0,
    alert: bool = True,
    max_probe: int = 10,
) -> None:
    """R10-C-4（2026-09-22 第十轮复核）：本机时钟漂移守望。

    数据源 = 各存活 xtdata client 的最近一条 tick ``ts_event``（交易所时间戳，
    ``get_last_quote_ts_event_ns``）。每轮对最多 ``max_probe`` 个标的取**最新**
    事件时间，与本地墙钟相减得一个「延时+钟差」样本；``ClockDriftEstimator`` 取
    窗口最小增量逼近真实钟差，连续 ``min_samples`` 次超阈值才判「疑似漂移」
    （单次行情积压脉冲不报）。

    文案如实并列两种成因（本机时钟偏差 / 行情积压），不假装能分辨；「疑似」措辞
    保证不误导客户。阈值 ``MT_CLOCK_DRIFT_THRESHOLD_SEC``（默认 2s）。
    """
    import asyncio  # 局部 import(同上)

    _port = vars(data_client).get("_data_port") if data_client is not None else None
    if _port is not None:
        _get_last_quote_ts_event_ns = getattr(_port, "get_last_quote_ts_event_ns", None)
        if not callable(_get_last_quote_ts_event_ns):
            _get_last_quote_ts_event_ns = lambda _iid: 0
    else:
        # direct MiniQMT profile 的历史观测保持原有实现；BigQMT-only 必须由
        # run_hft_engine 显式传入 data_client，不能走此分支。
        from my_trader_pkg.adapters.xtquant.xtdata_client import get_last_quote_ts_event_ns

        _get_last_quote_ts_event_ns = get_last_quote_ts_event_ns
    from my_trader_pkg.common.clock import clock
    from my_trader_pkg.common.host_resources import ClockDriftEstimator
    from my_trader_pkg.market.trading_session import is_a_share_trading_session

    probe_ids = list(instruments or ())[: max(1, int(max_probe))]
    if not probe_ids:
        logger.info("clock_drift_guard_loop: 无标的可探测（instruments 为空），仅登记时钟基线")
    estimator = ClockDriftEstimator()
    # 连续「**交易时段内**所有标的均无行情时间戳」轮数 ⇒ latest_ns 恒 0 ⇒ 守望实际失效。
    # 2026-09-24 加固：此前该路径完全静默（无日志无告警），客户看不到保护已消失。
    # ⚠️ 判据必须取「交易时段」：get_last_quote_ts_event_ns 是纯字典查表、**从不抛异常**
    # （无 tick 时返回 0），故「异常计数」路径不可达；而休市/夜盘无 tick 属**正常**，
    # 若不加时段判断会每晚固定误报。

    all_fail_rounds = 0
    while True:
        try:
            latest_ns = 0
            for iid in probe_ids:
                try:
                    ts_ns = int(_get_last_quote_ts_event_ns(iid) or 0)
                except Exception:
                    logger.debug(
                        "clock_drift_guard_loop: 探测 %s 行情时间戳失败", iid, exc_info=True
                    )
                    continue
                latest_ns = max(latest_ns, ts_ns)
            if latest_ns > 0:
                all_fail_rounds = 0
                estimator.note(
                    exchange_sec=latest_ns / 1e9,
                    local_wall_sec=clock.wall_sec(),
                )
                suspected, est, transition = estimator.evaluate()
                if transition == "drift" and est is not None:
                    logger.warning(
                        "clock_drift_guard_loop: 疑似本机时钟偏差 %.2fs "
                        "（交易所最新 tick 与本地墙钟之差的最小值持续超阈值 %.1fs）",
                        est,
                        estimator.threshold_sec,
                    )
                    if alert:
                        _send_alert_safe(
                            title="疑似本机时钟偏差",
                            message=(
                                f"交易所最新行情时间与本机墙钟之差约 {est:.1f}s，持续超过阈值"
                                f" {estimator.threshold_sec:.1f}s：可能是本机时钟未同步"
                                f"（请校准 Windows 时间/NTP），也可能是行情持续积压。"
                                f"两者都会影响条件单时间触发与 EOD 日界判定。"
                            ),
                            category="host",
                        )
                elif transition == "recovered":
                    logger.info("clock_drift_guard_loop: 时钟偏移已回到阈值内 (est=%s)", est)
                    if alert:
                        _send_alert_safe(
                            title="本机时钟偏移已恢复",
                            message=f"行情时间与本机墙钟之差已回到阈值内（估计 {est}）。",
                            category="host",
                        )
            elif probe_ids and is_a_share_trading_session(_project_now_cn())[0]:
                # 交易时段内「所有标的都取不到行情时间戳」⇒ 行情链路异常，守望未在评估
                all_fail_rounds += 1
                if all_fail_rounds == _ALL_FAIL_ALERT_ROUNDS:
                    logger.warning(
                        "clock_drift_guard_loop: 交易时段内连续 %d 轮全部标的均无行情时间戳"
                        " ⇒ 时钟漂移守望实际失效（latest_ns 恒 0；条件单时间触发与 EOD 日界"
                        "判定失去该保护）——常见成因：行情连接中断、xtdata 适配器异常",
                        all_fail_rounds,
                    )
                    if alert:
                        _send_alert_safe(
                            title="时钟漂移守望失效",
                            message=(
                                f"连续 {all_fail_rounds} 轮（约 "
                                f"{all_fail_rounds * interval_sec / 60:.0f} 分钟）全部标的的行情"
                                f"时间戳探测均失败，时钟漂移守望未在评估。"
                                f"常见成因：行情连接中断、xtdata 适配器异常。"
                                f"请检查行情链路；在此期间本机时钟偏差不会被发现。"
                            ),
                            category="host",
                        )
            else:
                # 非交易时段（休市/夜盘）无 tick 属正常；标的为空同理 —— 不计入连续失败
                all_fail_rounds = 0
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            logger.info("clock_drift_guard_loop 收到取消信号,退出")
            break
        except Exception as e:
            logger.debug("clock_drift_guard_loop 异常 (non-fatal): %s", e)


async def conditional_quote_health_loop(
    *,
    interval_sec: float = 15.0,
    alert: bool = True,
) -> None:
    """R10-C-2（2026-09-22 第十轮复核）：条件单行情盲区守望。

    条件单是纯行情驱动的：断流期间**没有回调可等**，因此「行情断了」只能由定时器
    发现（``QuoteHealthMonitor.evaluate`` 做状态跳变检测）。本循环把跳变转成客户
    可见信号：

    - ``stale`` → WARNING 日志 + 告警「条件单进入行情盲区，止损/止盈暂不评估」
      （此前客户看到「条件单还在」，实际保护已在盲区）；
    - ``recovered`` → INFO 日志 + 告警「行情恢复，盲区 Ns 内可能已穿越触发价，
      请核对持仓与未触发条件单」。

    阈值 ``MT_CONDITIONAL_QUOTE_STALE_SEC``（默认 60s，``<=0`` 关闭监视）。
    首笔行情到达前监视器未武装，不产生假断流告警（冷启动/非交易时段安全）。
    """
    import asyncio  # 局部 import(同上)

    from my_trader_pkg.conditional.quote_health import get_quote_health

    monitor = get_quote_health()
    while True:
        try:
            event = monitor.evaluate()
            if event is not None:
                kind, secs = event
                if kind == "stale":
                    logger.warning(
                        "conditional_quote_health_loop: 行情断流约 %.1fs —— 条件单进入盲区"
                        "（止损/止盈暂不评估），请确认行情通道",
                        secs,
                    )
                    if alert:
                        _send_alert_safe(
                            title="条件单进入行情盲区",
                            message=(
                                f"行情已断流约 {int(round(secs))}s：条件单（移动止损/时间触发）"
                                f"在该盲区内不会被评估，止损/止盈保护暂时失效。"
                            ),
                            category="conditional",
                        )
                else:
                    logger.info("conditional_quote_health_loop: 行情恢复（盲区约 %.1fs）", secs)
                    if alert:
                        _send_alert_safe(
                            title="条件单行情已恢复",
                            message=(
                                f"行情断流约 {int(round(secs))}s 后恢复：盲区内价格可能已穿越"
                                f"条件单触发价，请核对持仓与未触发条件单。"
                            ),
                            category="conditional",
                        )
            await asyncio.sleep(interval_sec)
        except asyncio.CancelledError:
            logger.info("conditional_quote_health_loop 收到取消信号,退出")
            break
        except Exception as e:
            logger.debug("conditional_quote_health_loop 异常 (non-fatal): %s", e)


def _send_alert_safe(*, title: str, message: str, category: str) -> None:
    """告警投递兜底（R10-C-1/C-2 两条守夜循环共用）：通道故障不得影响主循环。"""
    try:
        from my_trader_pkg.adapters.alert_notifier import send_alert

        send_alert(title=title, message=message, level="warning", category=category)
    except Exception:
        logger.debug("守夜告警投递失败 (non-fatal)", exc_info=True)


async def instrument_name_refresh_loop(
    instruments: list[str], *, interval_sec: float = 300.0
) -> None:
    """ST合同启用时刷新名称；一条有界worker、一次在飞，退出停止后续RPC。

    风控查询始终只读缓存。SDK超时仅结束等待，挂起SDK线程仍受已有RPC全局闸约束。
    """
    import asyncio
    import threading

    from my_trader_pkg.common.bounded_executor import BoundedThreadPoolExecutor
    from my_trader_pkg.risk.investment_restrictions import get_investment_restriction_validator

    stop = threading.Event()
    inflight = threading.Event()
    executor = None

    def refresh() -> None:
        try:
            from my_trader_pkg.market.instrument_provider import get_instrument_provider

            get_instrument_provider().refresh_verified_names(stop, instruments)
        finally:
            inflight.clear()

    try:
        while True:
            if (
                get_investment_restriction_validator().requires_security_names()
                and not inflight.is_set()
            ):
                if executor is None:
                    executor = BoundedThreadPoolExecutor(1, 1, "hft-instrument-names")
                inflight.set()
                if not executor.submit(refresh):
                    inflight.clear()
            await asyncio.sleep(interval_sec)
    finally:
        stop.set()
        if executor is not None:
            await asyncio.to_thread(executor.shutdown)


def _maintenance_run_once() -> tuple[dict, bool]:
    """执行一轮 ``run_scheduled`` 并按 F08 语义判定成败（唯一生产触发器的语义核）.

    Returns:
        (report, ok): ``ok=False`` 表示备份失败**或备份可恢复性校验未过**（两种
        形态 purge 均已被 run_scheduled 跳过），调用方不得把当日标记为已完成，
        须在退避窗口到期后重试（B2 联动，20260930：备份落盘但不可恢复同样
        视同失败 —— 否则当日唯一「新鲜」备份是坏的且不再重试）。
    """
    from my_trader_pkg.engine.persistence import DatabaseMaintenance

    report = DatabaseMaintenance.run_scheduled()
    backup_field = str(report.get("backup"))
    purge_field = report.get("purge")
    ok = backup_field not in ("", "None", "failed")
    if isinstance(purge_field, dict) and purge_field.get("skipped") == (
        "backup_verify_failed_no_purge"
    ):
        ok = False
    if ok:
        logger.info("db_maintenance 完成: %s", report)
    else:
        logger.error(
            "db_maintenance 本轮失败 (backup=%s, purge=%s 已跳过) — 当日不标记完成, 稍后重试",
            backup_field,
            purge_field,
        )
    return report, ok


def start_db_maintenance_worker(
    *,
    interval_sec: float = 300.0,
    trigger_at: str = "15:35",
    now_fn: Any = None,
    stop_event: threading.Event | None = None,
    retry_interval_sec: float = 1800.0,
) -> threading.Thread:
    """S1-F1（存储生命周期运行验收 2026-09-28）：维护触发器独立线程化.

    生产实证：mc 引擎 asyncio 事件循环自 12:37 冻结（process_integrity
    HEARTBEAT_LOSS_SEQ, seq_age 3.5h+），寄生于事件循环的维护任务
    ``await asyncio.sleep(300)`` 永不唤醒 → 当日 15:35 维护窗口全数静默丢失。
    本 worker 以普通守护线程驱动（SQLite IO 阻塞只影响本线程），事件循环
    冻结不再吞掉维护窗口。语义（共用 ``_maintenance_run_once`` 核）：单日幂等、
    失败重试、可注入时钟。

    失败退避（2026-09-29 独立审计）：失败轮不标记完成，但**不得**按检查节拍
    连跑整链 —— ``run_scheduled`` 在备份失败轮仍执行 ``vacuum()``（全库重写 +
    排他锁）与 ``integrity_check()``（全库扫描），300s 一发即「持久故障（备份
    目录拒写/盘满）下每 5 分钟一次全库重写 + ERROR 刷屏」。改为
    ``retry_interval_sec`` 退避（默认 1800s）：窗口内不再重试，到期再试，
    当日成功即止。判定在每次等待**之前**做一次（先判后等，对齐退役的 async
    版）—— 窗口末段启动的引擎不必等满一个 interval。
    """
    from datetime import time as _time

    from my_trader_pkg.common.tz_utils import now_cn

    if now_fn is None:
        now_fn = now_cn
    h, m = trigger_at.split(":")
    trigger_time = _time(int(h), int(m))
    stop = stop_event or threading.Event()
    done_dates: set[str] = set()

    def _worker() -> None:
        logger.info(
            "db_maintenance_worker 启动(独立线程): trigger_at=%s interval=%.0fs retry=%.0fs",
            trigger_at,
            interval_sec,
            retry_interval_sec,
        )
        retry_not_before = 0.0

        def _tick() -> None:
            nonlocal retry_not_before
            now = now_fn()
            today = now.strftime("%Y-%m-%d")
            if (
                today not in done_dates
                and now.time() >= trigger_time
                and clock.monotonic_sec() >= retry_not_before
            ):
                logger.info("db_maintenance_worker: 命中 %s 维护窗口,执行 run_scheduled", today)
                _, ok = _maintenance_run_once()
                if ok:
                    done_dates.add(today)
                else:
                    # 失败退避：不断按检查节拍重跑整链（含 vacuum/integrity）
                    retry_not_before = clock.monotonic_sec() + retry_interval_sec

        # 先判后等（对齐退役的 async 版语义，2026-09-29 独立审计 P3-2）：窗口末段
        # 启动的引擎不必等满一个 interval 才第一次判定。
        while not stop.is_set():
            try:
                _tick()
            except Exception as e:  # 守护线程不得因单轮异常退出（BLE001 未启用，noqa 属惰性已摘）
                logger.warning(
                    "db_maintenance_worker 异常,退避 %.0fs 后重试: %s",
                    retry_interval_sec,
                    e,
                    exc_info=True,
                )
                retry_not_before = clock.monotonic_sec() + retry_interval_sec
                with contextlib.suppress(Exception):
                    done_dates.discard(now_fn().strftime("%Y-%m-%d"))
            stop.wait(interval_sec)

    t = threading.Thread(target=_worker, daemon=True, name="hft-db-maintenance-worker")
    t.start()
    return t


# NOTE (存储生命周期运行验收 2026-09-28): 原 async 版 ``db_maintenance_loop``
# 已退役 —— 生产实证引擎事件循环冻结 3.5h+ 时 ``await asyncio.sleep`` 永不
# 唤醒, 15:35 维护窗口全数静默丢失 (mc 5 引擎 0/5 命中)。唯一生产触发器 =
# 上方 ``start_db_maintenance_worker`` (普通守护线程); 触发/幂等/重试语义
# 由 ``_maintenance_run_once`` 核承载, 保留单实现防同语义双实现。


# ── metrics 子系统 helper（每个独立 try/except 隔离） ────────────


def _huaxin_factory() -> Any:
    """懒取华鑫数据客户端工厂类（冻结区模块、运行时可选；Any 收窄 mypy attr-defined）。"""
    from my_trader_pkg.adapters.huaxin.market.data_client_factory import (
        HuaxinLiveDataClientFactory,
    )

    return HuaxinLiveDataClientFactory


def _collect_huaxin_dispatch_metrics() -> None:
    from my_trader_pkg.adapters.common.metric_helper import get_registry as _mh_get_reg

    try:
        stats = _huaxin_factory().get_dispatch_queue_stats()
        if "queue_size" in stats:
            reg = _mh_get_reg()
            if reg is not None:
                reg.huaxin_dispatch_queue_size.set(float(stats["queue_size"]))
                reg.huaxin_dispatch_queue_peak.set(float(stats.get("peak_size", 0)))
                reg.huaxin_dispatch_queue_capacity.set(float(stats.get("capacity", 0)))
                reg.huaxin_dispatch_queue_utilization_pct.set(
                    float(stats.get("utilization_pct", 0))
                )
                reg.huaxin_dispatch_queue_drops_total.set_total(int(stats.get("total_drops", 0)))
    except Exception as e:
        logger.debug("dispatch_queue stats 采集失败: %s", e)


def _collect_huaxin_system_load_metrics() -> None:
    from my_trader_pkg.adapters.common.metric_helper import get_registry as _mh_get_reg

    try:
        sys_metrics = _huaxin_factory().get_system_load_metrics()
        if sys_metrics.get("status") != "unavailable":
            reg = _mh_get_reg()
            if reg is not None:
                for k, gauge_attr in (
                    ("load_1m", "hx_system_load_1m"),
                    ("load_5m", "hx_system_load_5m"),
                    ("load_15m", "hx_system_load_15m"),
                    ("running_threads", "hx_system_running_threads"),
                    ("total_threads", "hx_system_total_threads"),
                    ("cpu_steal_pct", "hx_system_cpu_steal_pct"),
                ):
                    v = sys_metrics.get(k)
                    if v is not None:
                        getattr(reg, gauge_attr).set(float(v))
    except Exception as e:
        logger.debug("system_load_metrics 采集失败: %s", e)


def _collect_huaxin_error_metrics() -> None:
    from my_trader_pkg.adapters.common.metric_helper import get_registry as _mh_get_reg

    try:
        err = _huaxin_factory().get_error_metrics()
        if err and "login_failures" in err:
            reg = _mh_get_reg()
            if reg is not None:
                _error_counters = [
                    "login_failures",
                    "subscribe_failures",
                    "unsubscribe_failures",
                    "callback_failures",
                    "connection_errors",
                    "data_errors",
                    "timestamp_errors",
                    "parsing_errors",
                    "memory_errors",
                    "thread_errors",
                    "gil_errors",
                    "gil_attach_failures",
                    "gil_recovery_attempts",
                    "gil_recovery_successes",
                    "ffi_errors",
                    "disconnect_failures",
                ]
                for _ek in _error_counters:
                    _val = err.get(_ek, 0)
                    if _val:
                        reg.huaxin_error_total.set_total(int(_val), _ek)
    except Exception as e:
        logger.debug("error_metrics 采集失败: %s", e)


def _collect_huaxin_perf_stats_metrics() -> None:
    from my_trader_pkg.adapters.common.metric_helper import get_registry as _mh_get_reg

    try:
        perf = _huaxin_factory().get_perf_stats()
        if "total_calls" in perf and "p99_ns" in perf:
            reg = _mh_get_reg()
            if reg is not None:
                reg.huaxin_callback_calls_total.set_total(int(perf["total_calls"]))
                for k, gauge_attr in (
                    ("p50_ns", "huaxin_callback_latency_p50_ns"),
                    ("p90_ns", "huaxin_callback_latency_p90_ns"),
                    ("p95_ns", "huaxin_callback_latency_p95_ns"),
                    ("p99_ns", "huaxin_callback_latency_p99_ns"),
                    ("p99_9_ns", "huaxin_callback_latency_p99_9_ns"),
                    ("avg_duration_ns", "huaxin_callback_latency_avg_ns"),
                    ("max_duration_ns", "huaxin_callback_latency_max_ns"),
                ):
                    getattr(reg, gauge_attr).set(float(perf.get(k, 0)))
    except Exception as e:
        logger.debug("PerfStats SLO 指标采集失败: %s", e)


def _collect_risk_indicator_metrics(exec_client: Any) -> None:
    from my_trader_pkg.adapters.common.metric_helper import get_registry as _mh_get_reg

    try:
        _risk_reg = _mh_get_reg()
        if _risk_reg is None:
            return
        # DailyLossGuard 亏损比例
        try:
            _dlg = getattr(exec_client, "_daily_loss_guard", None)
            if _dlg is not None and _dlg.max_daily_loss > 0:
                _ratio = float(abs(_dlg.total_pnl)) / float(_dlg.max_daily_loss)
                _risk_reg.daily_loss_ratio.set(_ratio)
        except Exception as _e:
            logger.debug("DailyLossGuard 指标采集失败: %s", _e)
        # NetExposureGuard 敞口比例 + 回撤
        try:
            from my_trader_pkg.risk.net_exposure_guard import (
                get_net_exposure_guard as _get_neg,
            )

            _neg = _get_neg()
            _neg_stats = _neg.get_stats()
            _neg_limits = _neg_stats.get("limits", {})
            if _neg_stats.get("enabled") and _neg_limits.get("max_net_exposure", 0) > 0:
                _net_ratio = float(_neg_stats.get("net_exposure", 0)) / float(
                    _neg_limits["max_net_exposure"]
                )
                _risk_reg.net_exposure_ratio.set(abs(_net_ratio))
            _dd = _neg_stats.get("drawdown_pct", 0)
            if _dd is not None:
                _risk_reg.drawdown_pct.set(float(_dd))
        except Exception as _e:
            logger.debug("NetExposureGuard 指标采集失败: %s", _e)
    except Exception as e:
        logger.debug("风控指标采集失败: %s", e)


# ──────────────────────────────────────────────────────────────────
# HFT 策略状态持久化 (审计 2026-07-12 P1-4)
# ──────────────────────────────────────────────────────────────────
#
# NT 内核的 save_state/load_state 依赖 CacheDatabase(Redis) 才能跨进程存活,
# 本项目 TradingNodeConfig 未配 cache database(默认内存) → 盘中重启丢
# IntradayScalp 等 T+0 策略的 _entry_price/_today_bought_qty → 当日已入场
# 仓位失管(无止损/收盘平仓, 静默变隔夜跳空敞口) + T+1 可用量计数清零。
#
# 本组用现成 EngineSnapshot(SQLite, logs/engine_snapshot.db) 直连策略的
# on_save()/on_load()(纯自有字段读写, 不需 NT 注册态), 绕开 Redis 依赖:
# - 30s 周期 + 优雅关停各存一次(崩溃路径最坏丢 30s 内变化)
# - 启动仅恢复**同一 CN 交易日**的快照: 隔夜重启一律全新启动(底仓经 NT
#   reconcile 恢复; 昨日 _today_bought_qty/_entry_* 带入今日会误扣 T+1
#   可用量、把昨日入场状态当今日管理)
# - 恢复失败/快照损坏: 按"全新启动"继续, ERROR 告警不阻断(策略状态是
#   增强恢复, 不是启动硬依赖; 损坏快照拒绝启动反而放大故障)
# ──────────────────────────────────────────────────────────────────

_STRATEGY_STATE_KEY_PREFIX = "hft_strategy_state:"


def _strategy_state_key(strategy: Any) -> str:
    """策略快照键（rc8 权威 ``strategy_id``；旧 ``id`` 与内存地址仅作兜底）.

    rc8 的 ``Strategy`` 是 Rust 类型，1.231 的 ``id`` 属性已移除；若继续读
    ``id``，``getattr(..., None)`` 恒为 None 而回落 ``id(strategy)``（进程内存
    地址）—— 重启后新实例键必变，快照永远恢复不到（静默丢当日 T+1 状态）。
    """
    sid = getattr(strategy, "strategy_id", None)
    if sid is None:
        sid = getattr(strategy, "id", None)
    value = getattr(sid, "value", sid)
    return f"{_STRATEGY_STATE_KEY_PREFIX}{value if value is not None else id(strategy)}"


def _cn_today_str() -> str:
    from my_trader_pkg.common.tz_utils import now_cn

    return now_cn().date().isoformat()


def persist_hft_strategy_states(strategies: list[Any], *, snap: Any = None) -> int:
    """把各策略 ``on_save()`` 状态写入 EngineSnapshot(带 CN 交易日戳).

    bytes payload 经 base64 编码进 JSON。单个策略失败只记 warning 不阻断
    其它策略(周期线程/关停路径都不能被单策略异常打断)。

    Returns: 成功持久化的策略数。
    """
    import base64

    if snap is None:
        from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot

        snap = get_engine_snapshot()
    today = _cn_today_str()
    saved = 0
    for strat in strategies:
        try:
            state = strat.on_save()
            if not state:
                continue
            encoded = {
                k: base64.b64encode(v).decode("ascii")
                for k, v in state.items()
                if isinstance(v, (bytes, bytearray))
            }
            if not encoded:
                continue
            snap.save(_strategy_state_key(strat), {"date": today, "states": encoded})
            saved += 1
        except Exception as e:
            logger.warning("策略状态持久化失败 (%s): %s", _strategy_state_key(strat), e)
    return saved


def restore_hft_strategy_states(strategies: list[Any], *, snap: Any = None) -> int:
    """启动期从 EngineSnapshot 恢复**当日**策略状态(盘中重启防失管).

    - 快照日期 != CN 当日 → 跳过(隔夜重启全新启动, 见模块注释)
    - 无快照 → 跳过; 损坏/恢复异常 → ERROR 告警后按全新启动继续

    Returns: 成功恢复的策略数。
    """
    import base64

    if snap is None:
        from my_trader_pkg.engine.engine_snapshot import get_engine_snapshot

        snap = get_engine_snapshot()
    today = _cn_today_str()
    restored = 0
    for strat in strategies:
        key = _strategy_state_key(strat)
        try:
            data = snap.load(key)
        except Exception as e:
            logger.error("策略状态快照损坏/不可读, 按全新启动 (%s): %s", key, e)
            continue
        if data is None:
            continue
        if data.get("date") != today:
            logger.info("策略状态快照为非当日(%s), 跳过恢复走全新启动 (%s)", data.get("date"), key)
            continue
        try:
            states = {k: base64.b64decode(v) for k, v in (data.get("states") or {}).items()}
            if not states:
                continue
            strat.on_load(states)
            restored += 1
            logger.info("已恢复当日策略状态 (%s)", key)
        except Exception as e:
            logger.error("策略状态恢复失败, 按全新启动 (%s): %s", key, e)
    return restored


async def strategy_state_snapshot_loop(
    strategies: list[Any],
    *,
    interval_sec: float = 30.0,
    snap: Any = None,
) -> None:
    """周期持久化策略状态(崩溃路径兜底, 最坏丢 interval_sec 内的变化)."""
    import asyncio  # 局部 import, 与本模块其它 loop 的惯例一致

    logger.info("策略状态快照 loop 启动: %d 个策略, 间隔 %.0fs", len(strategies), interval_sec)
    while True:
        try:
            await asyncio.sleep(interval_sec)
            persist_hft_strategy_states(strategies, snap=snap)
            _feed_strategy_drift_monitor()
        except asyncio.CancelledError:
            # 关停前存最后一份(优雅关停路径的终态快照)
            with contextlib.suppress(Exception):
                persist_hft_strategy_states(strategies, snap=snap)
            logger.info("策略状态快照 loop 退出")
            break
        except Exception as e:
            logger.warning("策略状态快照单轮失败: %s", e)


def _feed_strategy_drift_monitor() -> None:
    """G-M-01 (2026-08-15): 漂移监控的周期喂数 —— 非热路径, 由快照 loop 每轮驱动。

    - check_signal_drift(): 信号频率对基线偏移检查 (基线随窗口滑动更新)
    - on_positions_update(): 持仓市值快照 → 集中度告警检查
    fail-safe: 内部异常不扩散 (与 StrategyDriftMonitor 自身设计原则一致)。
    """
    from my_trader_pkg.strategy_support.strategy_drift_monitor import get_strategy_drift_monitor

    drift = get_strategy_drift_monitor()
    with contextlib.suppress(Exception):
        drift.check_signal_drift()
    with contextlib.suppress(Exception):
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        snap = PortfolioAccess.get_instance().get_position_snapshot()
        drift.on_positions_update(
            {str(iid): float(s.get("market_value") or 0.0) for iid, s in snap.items()}
        )


# ──────────────────────────────────────────────────────────────────
# 4b.3 #2：TradingNodeConfig 装配
# ──────────────────────────────────────────────────────────────────


def _submission_recovery_policy(name: str) -> Any | None:
    """按 NT 公共导出解析提交恢复策略；#10002 起直接 import，缺导出即 ImportError 快速失败。"""
    from nautilus_trader.live import SubmissionRecoveryPolicy

    return getattr(SubmissionRecoveryPolicy, name, None)


def build_live_exec_engine_config() -> Any:
    """构造 ``LiveExecEngineConfig``，启用 NT 原生持续对账（只读，不生成补单）。

    NT 1.231 ``LiveExecEngineConfig`` 默认 ``reconciliation=True``（启动对账已开，
    即 ``reconcile_execution_state → _reconcile_execution_mass_status``），但
    ``open_check_interval_secs`` / ``position_check_interval_secs`` 默认 ``None``
    （持续对账后台循环不跑）。本函数显式打开这两个持续检查区间，并**硬性**
    ``generate_missing_orders=False`` —— 持续对账发现差异只告警 + 补记缺失成交
    对齐 cache（NT 单一状态机权威），**绝不自动生成平仓/补仓 MARKET 单**（上真实
    资金的安全底线，见 NT `_check_positions_consistency` 里该 flag 门控）。

    ⚠️ #4739 已知缺口（2026-09-05 登记，修复仅在 NT 2.0.0rc4）：上述 flag 只门控
    **position 对账**路径；订单/成交对账路径（``_reconcile_order_report`` →
    ``_generate_order(is_external=True)``）不受 flag 约束——冷缓存启动对账遇
    venue 未知订单时仍会合成 ``strategy_id=EXTERNAL`` 的 FILLED 订单 + 推断成交
    写进 cache。侦测告警层见
    :mod:`my_trader_pkg.engine.reconciliation_audit`（实时 Actor 由
    ``run_hft_engine`` 装配，``MT_NT_RECON_ARTIFACT_AUDIT=0`` 可关）。紧急止血闸：
    ``MT_NT_FILTER_UNCLAIMED_EXTERNAL=1`` 附加 ``filter_unclaimed_external_orders=True``
    （引擎丢弃未声明 EXTERNAL 订单、不进 cache；代价是重启后 NT 侧对隔夜真实
    订单失明——自研账本不受影响，默认关，仅实盘应急处置用）。

    区间经 env 覆盖（默认 30s）；``MT_NT_CONTINUOUS_RECONCILIATION`` 严格等于
    ``"0"`` 时整体关闭（open/position 均 ``None``），供实盘排障紧急关闭。该开关
    是「关」语义的紧急阀：默认不设 = 启用，与「启用 NT 持续对账」意图一致。
    单条循环也可关：``MT_NT_OPEN_CHECK_INTERVAL_SEC=0`` /
    ``MT_NT_POSITION_CHECK_INTERVAL_SEC=0`` 按 NT 口径写成 ``None``
    （``LiveExecEngineConfig`` 字段是 ``float | None``，0.0 不能入配置）。

    Returns
    -------
    LiveExecEngineConfig
        带持续对账区间、且 ``generate_missing_orders=False`` 的执行引擎配置。
    """
    from nautilus_trader.config import LiveExecutionEngineConfig as LiveExecEngineConfig

    from my_trader_pkg.env_utils import env_enabled, env_str

    filter_unclaimed = env_enabled("MT_NT_FILTER_UNCLAIMED_EXTERNAL", default="0")
    # 启动对账门控（2026-12-03 现场）：官方 launcher 入口恒为 dry-run（不可能真下单），
    # 但冷启动若遇柜台已有持仓、本地执行缓存为空，NT 会以
    # "Unresolved positions ... instrument missing from cache / generate_missing_orders
    # is disabled / missing avg_px_open" 中止启动，导致整套行情/账户面板不可用。
    # launcher 显式置 MT_NT_STARTUP_RECONCILIATION=0 时跳过**启动**对账（持续对账仍
    # 按下方区间开启）；直接运行 run_hft_engine.py 的实盘路径不设该键 ⇒ 保持默认
    # reconciliation=True 的严格对账语义（product 安全默认不放松）。
    startup_reconciliation = env_str("MT_NT_STARTUP_RECONCILIATION").strip() != "0"

    if env_str("MT_NT_CONTINUOUS_RECONCILIATION").strip() == "0":
        logger.info("MT_NT_CONTINUOUS_RECONCILIATION=0：关闭 NT 持续对账（open/position 均 None）")
        config_kwargs: dict[str, Any] = {
            "generate_missing_orders": False,
            "filter_unclaimed_external_orders": filter_unclaimed,
            "reconciliation": startup_reconciliation,
        }
        policy = _submission_recovery_policy("RETAIN_UNRESOLVED")
        if policy is not None:
            config_kwargs["submission_recovery_policy"] = policy
        return LiveExecEngineConfig(**config_kwargs)

    config_kwargs = {
        "generate_missing_orders": False,
        "filter_unclaimed_external_orders": filter_unclaimed,
        "reconciliation": startup_reconciliation,
        "open_check_interval_secs": _continuous_check_interval_secs(
            "MT_NT_OPEN_CHECK_INTERVAL_SEC"
        ),
        "position_check_interval_secs": _continuous_check_interval_secs(
            "MT_NT_POSITION_CHECK_INTERVAL_SEC"
        ),
    }
    policy = _submission_recovery_policy("RETAIN_UNRESOLVED")
    if policy is not None:
        config_kwargs["submission_recovery_policy"] = policy
    return LiveExecEngineConfig(**config_kwargs)


def _continuous_check_interval_secs(name: str, default: float = 30.0) -> float | None:
    """读持续对账区间：未设=default；0=关闭(None)；正数=秒；非法回落 default。

    不能直接用 ``env_positive_float``：它把 ``<=0`` 一律换成 default，操作员按
    NT 文档写 ``0`` 想停某一条循环时会静默继续每 30s 打柜台。
    """
    from my_trader_pkg.env_utils import _os_env_raw, env_positive_float

    raw = _os_env_raw(name)
    if raw is not None:
        try:
            val = float(raw)
        except (TypeError, ValueError):
            val = None
        else:
            if val == 0.0:
                return None
    return env_positive_float(name, default)


def build_restore_exec_engine_config() -> Any:
    """跨日恢复专用 ``LiveExecEngineConfig``（paper 组合 / MC 五户**共用一份实现**）。

    为什么单独立一个「恢复态配置」而不是改 ``build_live_exec_engine_config``：
    实盘路径的资金安全底线是 ``generate_missing_orders=False``（持续对账发现差异
    只告警、补记成交，**绝不**自动合成平仓/补仓单）。恢复态恰恰需要相反的语义 ——
    冷启动 cache 为空而 venue 上报有仓时，**必须**允许执行引擎合成
    RECONCILIATION 对账单，这是把账本持仓落回 cache 的**唯一合法通道**
    （不伪造 ``OrderFilled``，见 ``sim/restorable_sandbox`` 模块 docstring）。
    两条语义互斥，故用两个函数把「实盘恒 False」与「恢复态 True」在**类型层面**
    分开（``tests/test_paper_restore_wiring.py::test_t03_live_exec_engine_keeps_
    generate_missing_orders_false`` 是防串轨钉子）。

    - ``generate_missing_orders=True``：允许执行引擎对「cache 空 / 报告有仓」的
      差异合成 RECONCILIATION 对账单。
    - ``open_check_interval_secs`` / ``position_check_interval_secs = None``：
      关闭**盘中持续对账** —— 启动对账一次性应用即可；开着会把陈旧报告差异在
      盘中反复合成乱序单。

    2026-09-29（MC 五户跨日恢复 N4）：原实现内联在
    ``run_paper_portfolio.build_paper_restore_exec_engine_config`` 里，MC 泳道接线时
    按「禁同语义双实现」下沉到本处；paper 侧保留同名入口作为薄委托，行为逐字段不变。
    """
    from nautilus_trader.config import LiveExecutionEngineConfig as LiveExecEngineConfig

    config_kwargs: dict[str, Any] = {
        "generate_missing_orders": True,
        "open_check_interval_secs": None,
        "position_check_interval_secs": None,
    }
    # SPEC §8.4：启动报告客户端上报的持仓报告必须全量应用，不能按
    # 「持续持仓覆盖」过滤（报告客户端 _provides_bulk_position_coverage=False
    # 只表示不声称持续覆盖，不代表报告可丢）；漏应用 = 恢复少仓。
    config_kwargs["filter_position_reports"] = False
    policy = _submission_recovery_policy("RESOLVE_LOCALLY")
    if policy is not None:
        config_kwargs["submission_recovery_policy"] = policy
    return LiveExecEngineConfig(**config_kwargs)


def build_rc7_live_node_config(
    *,
    trader_id: str,
    instruments: list[str],
    hx_risk_cfg: Any,
    data_clients: dict[str, Any] | None = None,
    exec_clients: dict[str, Any] | None = None,
    log_level: str = "INFO",
    exec_engine: Any | None = None,
    **overrides: Any,
) -> Any:
    """Construct the public NautilusTrader 2.x/rc7 ``LiveNodeConfig``.

    rc7 已用 ``LiveNodeConfig`` 取代 1.231 ``TradingNodeConfig``，客户端注册
    迁到 ``LiveNodeBuilder``；本函数是**唯一**节点配置构造入口。

    Strategies have no config-level counterpart in rc7 and are deliberately not
    accepted; add them to the built ``LiveNode`` with ``add_strategy``. Extra
    ``LiveNodeConfig`` keyword overrides are passed through for forward
    compatibility as rc7 adds fields.
    """
    try:
        from nautilus_trader.common import LoggerConfig, LogLevel
        from nautilus_trader.live import (
            LiveNodeConfig,
            LiveRiskEngineConfig,
        )
        from nautilus_trader.model import TraderId
    except (ImportError, AttributeError) as exc:
        raise RuntimeError(
            "rc7 LiveNodeConfig requires NautilusTrader 2.x public config API"
        ) from exc

    risk_config = overrides.pop("risk_engine", None)
    if risk_config is None:
        # HxRiskEngineConfig also emits v1-only qsize and
        # graceful_shutdown_on_exception fields. rc7's public
        # LiveRiskEngineConfig intentionally has a smaller surface; the shared
        # projection drops those legacy extras before construction.
        risk_config = LiveRiskEngineConfig(**rc7_risk_engine_kwargs(hx_risk_cfg, instruments))

    if exec_engine is None:
        # 实盘 exec 配置**单点**委托 ``build_live_exec_engine_config()``（2026-12-07 现场）：
        # 此处曾内联复制一份等价 kwargs，却漏了 ``reconciliation`` 字段 —— rc7 路径
        # 实际走的就是这条分支（``run_hft_engine`` 除 MC 恢复态外恒传 ``exec_engine=None``），
        # 于是 launcher 冷启动逃生口 ``MT_NT_STARTUP_RECONCILIATION=0`` 在真机上完全失效：
        # NT 默认 ``reconciliation=True``，柜台已有持仓而本地执行缓存为空时以
        # "Unresolved positions ... generate_missing_orders is disabled" 中止整套启动。
        # 委托后「实盘恒 generate_missing_orders=False」的资金安全底线不变，
        # 启动对账门控 / 持续对账区间 / 过滤器只保留一处实现（禁同语义双实现）。
        exec_engine = build_live_exec_engine_config()

    logger_config = overrides.pop("logging", None)
    if logger_config is None:
        from nautilus_trader.config import LoggerConfig as LoggingConfig

        try:
            logger_config = LoggingConfig(stdout_level=LogLevel.from_str(log_level))
        except (TypeError, ValueError):
            logger_config = LoggingConfig()
            logger.warning("非法 rc7 log_level=%r，回落默认日志级别", log_level)

    config_kwargs: dict[str, Any] = {
        "trader_id": TraderId(trader_id),
        "logging": logger_config,
        "risk_engine": risk_config,
        "exec_engine": exec_engine,
        "data_clients": data_clients or {},
        "exec_clients": exec_clients or {},
    }
    config_kwargs.update(overrides)
    return LiveNodeConfig(**config_kwargs)


def build_rc7_live_node_builder(
    name: str,
    *,
    config: Any | None = None,
    trader_id: str | None = None,
    instruments: list[str] | None = None,
    hx_risk_cfg: Any | None = None,
    data_clients: dict[str, Any] | None = None,
    exec_clients: dict[str, Any] | None = None,
    data_factories: dict[str, Any] | None = None,
    exec_factories: dict[str, Any] | None = None,
    simulated_exec_clients: dict[str, tuple[Any, Any]] | None = None,
    log_level: str = "INFO",
    exec_engine: Any | None = None,
    **overrides: Any,
) -> Any:
    """Return an rc7 ``LiveNodeBuilder`` through its public API.

    Pass an explicit ``config`` when the caller already owns a
    ``LiveNodeConfig``. Otherwise ``trader_id``, ``instruments`` and
    ``hx_risk_cfg`` are required and forwarded to
    :func:`build_rc7_live_node_config`.

    rc7 的 ``LiveNodeBuilder.from_config`` 会在构造期校验「config 中每个 client 是否已
    有 factory」；因此当 ``config`` 携带 ``data_clients/exec_clients`` 时必须同时传入
    ``data_factories``/``exec_factories``（name → factory），否则 rc7 抛
    ``ValueError: No factory registered for client``。这与 ``LiveNodeAssembly.build``
    的延迟构造契约一致（P0 修复）。

    ``simulated_exec_clients``（paper/sandbox）：rc7 的沙箱撮合不是普通 exec
    factory，必须走公共入口 ``LiveNodeBuilder.add_simulated_exec_client(name,
    factory, config)``；传普通 ``exec_factories`` 会报
    ``NotImplementedError: No execution factory extractor registered for 'SANDBOX'``。
    该映射为 ``name -> (factory, config)``，只注册不连接、不启动。
    """
    try:
        from nautilus_trader.live import LiveNodeBuilder
    except (ImportError, AttributeError) as exc:
        raise RuntimeError(
            "rc7 LiveNodeBuilder requires NautilusTrader 2.x public builder API"
        ) from exc

    if config is None:
        if trader_id is None or instruments is None or hx_risk_cfg is None:
            raise TypeError(
                "trader_id, instruments and hx_risk_cfg are required when config is omitted"
            )
        config = build_rc7_live_node_config(
            trader_id=trader_id,
            instruments=instruments,
            hx_risk_cfg=hx_risk_cfg,
            data_clients=data_clients,
            exec_clients=exec_clients,
            log_level=log_level,
            exec_engine=exec_engine,
            **overrides,
        )
    # rc7 from_config 只对第一个缺失 factory 抛错；先聚合校验，启动期一次看清缺口。
    # （#9805 聚合预校验与本切片 simulated_exec_clients 注册并集：先校验普通 factory，
    # 再 from_config，最后注册沙箱模拟 exec client；全程不 start。）
    from my_trader_pkg.engine.live_node_compat import missing_client_factories

    missing = missing_client_factories(config, data_factories or {}, exec_factories or {})
    if missing:
        raise RuntimeError(
            "rc7 LiveNodeBuilder 缺少客户端工厂（必须与 config 的 client 键一并传入）: "
            f"data={missing.get('data', [])} exec={missing.get('exec', [])}"
        )
    builder = LiveNodeBuilder.from_config(
        name,
        config,
        data_factories=data_factories or {},
        exec_factories=exec_factories or {},
    )
    for client_name, (factory, client_config) in (simulated_exec_clients or {}).items():
        builder = builder.add_simulated_exec_client(client_name, factory, client_config)
    return builder


__all__ = [
    "build_live_exec_engine_config",
    "build_rc7_live_node_builder",
    "build_rc7_live_node_config",
    "rc7_risk_engine_kwargs",
    "build_restore_exec_engine_config",
    "collect_clients_by_channel",
    "create_xtquant_algo_bridge",
    "metrics_tick_loop",
    "persist_hft_strategy_states",
    "restore_hft_strategy_states",
    "restore_nt_conditionals",
    "setup_ipc_and_bridge",
    "strategy_state_snapshot_loop",
    "wire_emergency_stop_and_alert",
    "wire_event_driven_actors",
    "wire_hot_config_reload",
    "wire_multi_account_guards",
    "wire_nav_actor",
    "wire_nt_conditional_bridge_actor",
    "wire_nt_exec_algo",
    "wire_position_feed_to_bridge",
    "wire_quote_degradation_provider",
    "wire_risk_pipeline",
    "wire_strategy_marketplace",
]
