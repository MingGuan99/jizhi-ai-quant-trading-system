"""组合级风控——净敞口、最大回撤.

P08 持仓视图统一: 不再维护独立 ``_positions`` 副本，
所有仓位读写统一经 ``PositionStore`` (``position_source_of_truth.py``).
NT Portfolio 为唯一权威仓位源，PositionStore 为其内存镜像.

行业集中度检查已委托 ``SectorExposureGuard`` (sector_exposure_guard.py),
本模块不再独立实现行业暴露计算. ``max_sector_pct`` 参数保留为向后兼容,
但内部委托给 SectorExposureGuard.

P03 收敛 (2026-05-07): 继承 AbstractGuard，复用 _lock / _cfg / _logger / _audit.
"""

from __future__ import annotations

import math
import threading
from collections import defaultdict, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from decimal import Decimal
from typing import Any, Final

import my_trader_pkg.position.position_tracker as position_tracker
from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.market.market_data_view import get_market_data_view as _get_market_data_view
from my_trader_pkg.position.position_source_of_truth import get_position_store
from my_trader_pkg.position.position_tracker import get_position_cost_ledger
from my_trader_pkg.market.sector_map import get_sector as _get_sector

# §11 期货敞口多账户聚合:NEG 是组合级单例,但需同时持有多个 CTP 账户的期货账本并
# 跨账户聚合敞口(对冲 / 多策略账户)。单账户 / 未传 account_id 的旧调用(A 股
# risk_pipeline 逐单校验 / B 块期货敞口测试)统一落到本默认键,行为与改造前的单
# ``_futures_ledger`` 字段逐字等价。
_DEFAULT_FUTURES_ACCOUNT: Final[str] = "__default__"

# §11 B 块:期货风控横切 helper(G0,唯一权威 glue,见 PR #433).
# is_futures 判期货 venue / get_multiplier 读合约乘数 / gross_notional 算
# 「乘数校正后 gross 敞口」原料.A 股路径完全不触发这些(is_futures 对 SH/SZ/BJ 返 False).
from my_trader_pkg.adapters.common.futures_helpers import (
    get_multiplier,
    gross_notional,
    is_futures,
    project_position_after,
    resolve_full_instrument_id,
)


class LedgerEnumerationError(RuntimeError):
    """债-12 (2026-09-14): 期货账本合约枚举失败 —— 「未知」≠「空账本」.

    旧实现枚举失败按 ``set()`` 计: 账本独有持仓(对冲 long≈short, store 里
    net≈0 不存在)在净/总敞口中整块蒸发 → 敞口低估 → 增仓单放行(违
    pool_write_retract_guard §0「失败≠空结论」)。抛本异常后:
    单前校验面由既有 ``except → 拒交易(安全侧)`` 自动 fail-closed;
    展示/周期面经 :meth:`_exposure_degradable_unlocked` 显式降级 + ERROR 留痕。
    """


class NetExposureGuard(AbstractGuard):
    """组合层面净头寸敞口 + 最大回撤硬限制守卫.

    线程安全，可在 ExecutionClient 下单前和行情回调中调用.

    P08: 不再维护独立 ``_positions`` 副本, 所有仓位查询/更新
    统一经 ``PositionStore``. ``_sync_positions_from_nt()`` 将
    NT Portfolio 数据写入 PositionStore, ``_compute_*_unlocked()``
    从 PositionStore 读取.
    """

    _guard_name: str = "net_exposure"
    # ledger↔store 周期对账节流(下单热路径触发,与 DailyLoss 原 5s 同频).
    _CROSS_CHECK_INTERVAL_NS: int = 5_000_000_000
    # BUG-DG-402（2026-08-17 D 组三轮审计）：无价持仓告警节流间隔，对齐
    # DailyLossGuard._log_missing_prices 范式——每标的每 60s 至多一条，
    # 防每笔下单 + D-2 30s 周期检查对常态存在的停牌/未订阅持仓持续刷屏。
    _MISSING_PRICE_LOG_INTERVAL_SEC: float = 60.0

    def __init__(
        self,
        *,
        max_net_exposure: Decimal | None = None,
        max_gross_exposure: Decimal | None = None,
        max_drawdown_pct: float | None = None,
        max_drawdown_abs: Decimal | None = None,
        max_sector_pct: float | None = None,
        emergency_stop_cb: Callable[[], object] | None = None,
        alert_cb: Callable[[dict], None] | None = None,
    ) -> None:
        super().__init__()

        self._store = get_position_store()
        self._ledger = get_position_cost_ledger()

        self._realized_pnl: Decimal = Decimal(0)
        self._peak_equity: Decimal = Decimal(0)
        self._initial_equity: Decimal = Decimal(0)
        self._breached: bool = False
        # BUG-DG-402：无价持仓告警节流状态（instrument_id → 上次告警 wall_sec）。
        self._missing_price_log_ts: dict[str, float] = {}
        self._breach_reason: str = ""
        # 动态审计 D6b 修复：NAV 非有限值（NaN/inf）时回撤检查基准不可用 → fail-closed。
        # _lazy_init_equity_if_needed 检测到非有限 NAV 时置位，_check_can_trade_locked
        # 检查此标志拒单。nav 恢复有限并成功注入后清位（非永久 latch，与 _breached 不同）。
        self._nav_nonfinite: bool = False
        # audit 2026-08-15（D 组预审 D-3）：initial_equity 未就绪的有界宽限期。
        # 旧实现 equity<=0（基准缺失）时回撤检查整体跳过、静默放行——若资金数据
        # 持续缺失（柜台资产接口异常），窗口等于整个交易日。宽限期内放行（NAVActor
        # 2s 周期自愈）+ warning；超时后 fail-closed 拒单（对齐 _nav_nonfinite 语义）。
        self._nav_missing_since_ns: int | None = None
        self._INITIAL_EQUITY_GRACE_SEC: float = 300.0
        self._covered_asset_types: set[str] = {
            "equity",
            "fund",
            "bond_convertible",
            "repo",
            "futures",
        }

        self._nt_portfolio_ref: Callable[[], object | None] = lambda: None

        # §11 B 块:期货多空双向敞口注入点(决策 X).
        # 期货多空真值的唯一权威 = CtpPositionLedger(adapters/ctp/position_ledger.py),
        # NEG 直接注入读其 long_qty/short_qty,**不**扩 PositionStore 主路径填 long/short
        # (NT Portfolio 只回 net_qty,强填多空 = authority_sources.md #1 同语义双实现).
        # A 股仍走 get_net_positions()(单向净持仓).两者均未注入 → A 股口径零变化.
        #
        # §11 多账户聚合:NEG 是组合级单例,多个 CTP 账户(对冲 / 多策略)各注册自己连接的
        # ``conn.ledger``,故这里是 ``account_id → CtpPositionLedger`` 注册表(镜像
        # ``position_today_yd._ledgers`` 范式),站台净 / 总敞口**跨账户聚合**(求和)。单账户 /
        # 未注入 → 至多一个条目(默认键),与改造前单 ``_futures_ledger`` 字段口径逐字等价。
        # 键归一化用的 ``_instrument_cache`` 是**节点级共享**(``node.cache``,同节点全 CTP
        # client 同一对象,见 ``engine_assembly.set_instrument_cache`` / ``_wire_futures_exposure_to_neg``),
        # 不分账户;乘数 / venue 反查对同一合约确定,故单份共享 cache 即够。
        self._futures_ledgers: dict[str, Any] = {}
        self._instrument_cache: Any = None
        # §11 B 块接线 Blocker1(key 空间归一化):账本以柜台**裸合约码**(rb2510)为键,
        # 而行情(get_price_or_none)/ 乘数(get_multiplier)按**全 NT id**(rb2510.SHFE)
        # 查 NT cache。裸键直接查必 miss → 期货敞口被静默算 0(P0)。首次解析经 cache 探测
        # 期货 venue(resolve_full_instrument_id),命中后缓存,避免每轮 compute 重复探测。
        self._bare_to_full: dict[str, str] = {}

        # ── NEG 自持久化 + 自跑对账(解除对 DailyLoss 的隐式耦合)──────────
        # 旧实现里 NEG 用全局 PositionCostLedger 算 long/short 未实现盈亏, 却**不**
        # 持久化/恢复这本账:多头靠 DailyLoss._restore_from_db 代管回灌、空头从不持久
        # 化 → 引擎重启后空头成本基准丢失 → 回撤硬限制对重启前空头睁眼瞎(安全洞)。
        # 这里让 NEG 自己写穿 long+short 并在启动恢复。
        #
        # **默认关闭**(``_self_managed_ledger=False``):单测/未装配场景绝不触碰 DB,
        # 也不跑对账(避免噪声 / 跨测试污染)。生产装配期由 ``engine_assembly.
        # wire_emergency_stop_and_alert`` 调 ``enable_self_managed_ledger()`` 开启
        # (该点同时把 NEG.on_trade 订到 PositionFeed,是 NEG "上线吃成交"的唯一入口)。
        self._self_managed_ledger: bool = False
        # 持久化乱序防护(对齐 DailyLoss):_capture 持锁单调分配 seq,_flush 在
        # _persist_lock 下按 seq 丢弃过时快照,防多线程 on_trade 回调旧快照覆盖新值。
        self._persist_lock = threading.Lock()
        self._ledger_snapshot_seq: int = 0
        self._last_flushed_ledger_seq: int = 0
        # ledger↔store 周期对账节流时戳(下单热路径,见 _cross_check_store_unlocked)。
        self._last_cross_check_ns: int = 0

        self._enabled = self._cfg.get_bool("risk.net_exposure.enabled", True)
        self._max_net_exposure: Decimal = (
            max_net_exposure
            if max_net_exposure is not None
            else self._cfg.get_decimal("risk.net_exposure.max", "5000000")  # type: ignore[assignment]
        )
        self._max_gross_exposure: Decimal = (
            max_gross_exposure
            if max_gross_exposure is not None
            else self._cfg.get_decimal("risk.net_exposure.max_gross", "10000000")  # type: ignore[assignment]
        )
        # K-P0-1 修复: 保存初始配置值作为热更新上界校验基准
        self._initial_max_net_exposure = self._max_net_exposure
        self._initial_max_gross_exposure = self._max_gross_exposure
        # J3-B2 F-01（2026-09-28）：**配置读取路径**（参数为 None 走 env/config）补
        # 值域校验，与热更回调（_on_*_changed）对称 —— 此前 init 信任配置层：
        # mdd_pct<=0 或 >100 ⇒ 瘫痪/静默失效、mdd_abs<0 / sector_pct<0 ⇒ 子检查
        # 静默禁用。显式构造参数**不校验**：调用方显式传 0 禁用 sector 子检查是
        # 既有合法用法（tests/test_net_exposure_guard_init.py 等），显式意图不拦截。
        _mdd_from_cfg = max_drawdown_pct is None
        self._max_drawdown_pct = (
            max_drawdown_pct
            if max_drawdown_pct is not None
            else self._cfg.get_float("risk.net_exposure.max_drawdown_pct", 10.0)
        )
        _mdd_abs_from_cfg = max_drawdown_abs is None
        self._max_drawdown_abs: Decimal = (
            max_drawdown_abs
            if max_drawdown_abs is not None
            else self._cfg.get_decimal("risk.net_exposure.max_drawdown_abs", "0")  # type: ignore[assignment]
        )
        _sector_from_cfg = max_sector_pct is None
        self._max_sector_pct = (
            max_sector_pct
            if max_sector_pct is not None
            else self._cfg.get_float("risk.net_exposure.max_sector_pct", 30.0)
        )
        if _mdd_from_cfg and (
            not math.isfinite(self._max_drawdown_pct) or not (0 < self._max_drawdown_pct <= 100)
        ):
            self._logger.error(
                "NetExposureGuard: 配置 max_drawdown_pct 非法值 %.4f（应在 0~100），回退默认 10.0",
                self._max_drawdown_pct,
            )
            self._max_drawdown_pct = 10.0
        if _mdd_abs_from_cfg and (
            not self._max_drawdown_abs.is_finite() or self._max_drawdown_abs < 0
        ):
            self._logger.error(
                "NetExposureGuard: 配置 max_drawdown_abs 非法值 %s（须 >=0），回退 0（禁用绝对额回撤线）",
                self._max_drawdown_abs,
            )
            self._max_drawdown_abs = Decimal("0")
        if _sector_from_cfg and (
            not math.isfinite(self._max_sector_pct) or self._max_sector_pct < 0
        ):
            self._logger.error(
                "NetExposureGuard: 配置 max_sector_pct 非法值 %.4f（须 >=0），回退默认 30.0",
                self._max_sector_pct,
            )
            self._max_sector_pct = 30.0

        self._emergency_stop_cb = emergency_stop_cb
        self._alert_cb = alert_cb

        self._logger.info(
            "NetExposureGuard 已就绪 | net_limit=%s gross_limit=%s "
            "mdd_pct=%.1f%% mdd_abs=%s sector_pct=%.1f%% asset_types=%s",
            self._max_net_exposure,
            self._max_gross_exposure,
            self._max_drawdown_pct,
            self._max_drawdown_abs,
            self._max_sector_pct,
            ",".join(sorted(self._covered_asset_types)),
        )
        if self._cfg.get_bool(
            "env.allow_live_trading", False
        ) and not self._cfg.is_explicitly_configured("risk.net_exposure.max"):
            self._logger.warning(
                "⚠️ 实盘模式（MT_LIVE_TRADING_ALLOW=1）但 MT_RISK_MAX_NET_EXPOSURE 未设，"
                "默认 ¥%s 对小金额账户过于宽松.建议显式设置（例如 MT_RISK_MAX_NET_EXPOSURE=100000）",
                self._max_net_exposure,
            )

        self._cfg.subscribe("risk.net_exposure.enabled", self._on_enabled_changed)
        self._cfg.subscribe("risk.net_exposure.max", self._on_net_exposure_changed)
        self._cfg.subscribe("risk.net_exposure.max_gross", self._on_gross_exposure_changed)
        self._cfg.subscribe("risk.net_exposure.max_drawdown_pct", self._on_drawdown_pct_changed)
        self._cfg.subscribe("risk.net_exposure.max_drawdown_abs", self._on_drawdown_abs_changed)
        self._cfg.subscribe("risk.net_exposure.max_sector_pct", self._on_sector_pct_changed)

    @property
    def enabled(self) -> bool:
        with self._lock:
            return self._enabled

    @property
    def breached(self) -> bool:
        with self._lock:
            return self._breached

    @property
    def breach_reason(self) -> str:
        with self._lock:
            return self._breach_reason

    def set_initial_equity(self, equity: Decimal) -> None:
        with self._lock:
            if self._initial_equity > 0 and self._initial_equity != equity:
                self._logger.critical(
                    "set_initial_equity 重复调用被拒绝: 现有=%s 新值=%s — 修改基准会破坏回撤计算",
                    self._initial_equity,
                    equity,
                )
                return
            self._initial_equity = equity
            self._peak_equity = max(self._peak_equity, equity)

    def try_set_initial_equity_if_needed(self, equity: Decimal) -> bool:
        """C-01 幂等注入: 仅在 ``_initial_equity == 0`` 且 ``equity > 0`` 时设置.

        与 :meth:`set_initial_equity` 区别: 已有非零基准时静默跳过 (不发
        critical 日志, 因为"已有就不动"是延迟注入场景的正常路径).

        用途: ``engine_assembly.wire_multi_account_guards`` 在 NEG 注入后
        立即调用一次; ``_lazy_init_equity_if_needed`` 在 ``check_all_limits``
        热路径补注入. 两条路径都安全幂等.

        Returns
        -------
        bool
            True = 本次完成注入, False = 已有值/参数无效跳过.
        """
        if equity <= 0:
            return False
        with self._lock:
            if self._initial_equity > 0:
                return False
            self._initial_equity = equity
            self._peak_equity = max(self._peak_equity, equity)
        self._logger.info("NEG: initial_equity 注入完成 equity=%s", equity)
        return True

    def _lazy_init_equity_if_needed(self) -> None:
        """C-01 自愈式延迟注入: 若 ``_initial_equity`` 仍为 0,
        尝试从 :class:`PortfolioAccess` 取最新 total_equity(现金+持仓市值)注入.

        调用时机: ``check_all_limits`` 头部 (lock 外). 由风控定时器或
        EmergencyStop 链路触发; ``PortfolioAccess.get_total_equity`` 在
        ``is_fund_ready=True`` 时返回 NAV, 也不会与 ``self._lock`` 冲突.
        注意 (BUG-XTA-210, XTA round1 审计 2026-08-19 修正): 资金槽 TTL(1s) 过期时
        该读取会穿透 FundQueryProvider 同步查询柜台（xtquant 侧 daemon join(3s)
        有界）—— 启动宽限窗口内每笔下单热路径可能付出该 RPC 延迟，非零成本.

        所以即便 ``wire_multi_account_guards`` 时柜台 ``on_stock_asset``
        尚未回调 (NAV=0, 无法同步注入), 一旦 NAVActor 首次推送资金快照,
        下一次 ``check_all_limits`` 周期内基准就会自动补齐, 回撤检查
        重新生效.

        动态审计 D6b 修复: 非有限 NAV (NaN/inf) → 置 ``_nav_nonfinite`` 标志,
        ``_check_can_trade_locked`` 检查此标志 fail-closed 拒单. 原 ``nav > 0``
        对 NaN 为 False → 静默跳过 equity 注入 → ``_initial_equity=0`` → 回撤检查
        ``if effective_peak > 0:`` 跳过 → 风控静默失效 (fail-open, 与
        fat_finger_guard nav_ratio 分支同根). NAV=NaN 的真实来源:
        ``PortfolioAccess.get_total_equity`` L551 ``pos_mv += abs(float(qty)) *
        float(price)`` —— 持仓行情 price=NaN 时不 raise 只传播.
        """
        if self._initial_equity > 0:
            return
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            pa = PortfolioAccess.get_instance()
            if not pa.is_fund_ready:
                return
            # N-1 修复 (audit 2026-05-29): 用 total_equity(cash+持仓市值)而非纯
            # cash. 持仓底仓场景 cash < equity, 用 cash 会让 peak_equity 偏低 →
            # max_drawdown_pct 长期不触发. get_total_equity 在 is_fund_ready=False
            # / MDV 不可用时返 None, None 守卫跳过(留待下次补).
            # DQ-XTA-4: 热路径侧懒注入同样只读槽内缓存（不穿透同步 RPC）。
            nav = pa.get_total_equity(allow_fallback=False)
            if nav is not None and not math.isfinite(nav):
                # 动态审计 D6b 修复：非有限 NAV（NaN/inf）→ 回撤检查基准不可用 →
                # fail-closed。原 ``nav > 0`` 对 NaN 为 False → 静默跳过 → 风控失效。
                with self._lock:
                    self._nav_nonfinite = True
                self._logger.critical(
                    "NEG: NAV 非有限值 (%s)，回撤检查基准不可用，进入 fail-closed 拒单模式"
                    "（持仓行情源可能返回 NaN price，请检查 PortfolioAccess.get_total_equity）",
                    nav,
                )
                return
            if (
                nav is not None
                and nav > 0
                and self.try_set_initial_equity_if_needed(Decimal(str(nav)))
            ):
                # nav 恢复有限并成功注入 → 清除 fail-closed 标志（非永久 latch）
                with self._lock:
                    self._nav_nonfinite = False
        except Exception as e:
            self._logger.debug("NEG _lazy_init_equity_if_needed 异常: %s", e)

    def set_nt_portfolio_ref(
        self,
        ref: Callable[[], object | None],
        cache_ref: Callable[[], object | None] | None = None,
        *,
        snapshot_ready: Callable[[], bool] | None = None,
    ) -> None:
        self._nt_portfolio_ref = ref
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        pa.set_portfolio_ref(ref, snapshot_ready=snapshot_ready, cache_ref=cache_ref)
        # R3-D6 修复 (audit round3 2026-06-17): NT 1.227.0 Portfolio 不再暴露
        # cache/_cache 属性, 需同步注入 cache_ref 避免 _iter_portfolio_positions
        # 拿不到 cache → 漏算持仓.

    def set_futures_position_ledger(
        self,
        ledger: Any,
        *,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        instrument_cache: Any = None,
    ) -> None:
        """按 ``account_id`` 注册某 CTP 账户的期货多空持仓账本(``CtpPositionLedger``).

        §11 B 块(P0):期货是多空双向 + 乘数 ≠ 1,而 ``PositionStore`` 只回净持仓
        (NT Portfolio 限制).对冲场景(long=short → net≈0)会让 gross 敞口被
        ``get_net_positions`` 整体过滤掉、风控算成 0 而放行(乘数常 10~300).

        决策 X:期货多空真值的**唯一权威** = ``adapters.ctp.position_ledger.
        CtpPositionLedger``(分 多/空 × 今/昨 手数).本注入让 NEG 算期货净/总敞口时
        **直接读该账本** ``long_qty`` / ``short_qty``,**不**扩 ``PositionStore``
        主路径填 long/short(那是 ``authority_sources.md`` #1「同语义双实现」).
        A 股标的仍走 ``get_net_positions()``,口径不变.

        §11 多账户聚合(本次改造):NEG 是组合级单例,多个 CTP 账户(对冲账户做多、另一
        账户做空 …)各自连接、各持一份 ``conn.ledger``。**按 ``account_id`` 存,不再覆盖**
        —— 否则后连接的账户账本覆盖前面的,NEG 只看到一个账户、跨账户敞口少计(对冲 /
        多账户场景风控失真)。站台净 / 总敞口 compute 会**跨所有已注册账户聚合**(求和)。
        同一 ``account_id`` 重复调(重连)= **替换**该账户旧账本(旧 conn 已死),与改造前
        单账户重连覆盖语义一致;不同 ``account_id`` = 新增。

        Parameters
        ----------
        ledger
            ``CtpPositionLedger`` 实例(``conn.ledger``);需提供
            ``long_qty(iid)->int`` / ``short_qty(iid)->int``.传 ``None`` = 解除**该账户**
            注册(等价 :meth:`unregister_futures_position_ledger`,保留旧「传 None 解除注入」契约).
        account_id
            账户标识(如 ``"CTP-<user_id>"``,与 ``CtpExecutionClient`` ``AccountId`` /
            ``position_today_yd.register_ledger`` 同口径)。缺省落到默认键(单账户 /
            旧调用 / 测试),行为与改造前单字段逐字等价.
        instrument_cache
            NT ``cache``(``node.cache``),``get_multiplier`` 读
            ``FuturesContract.multiplier`` 的引擎侧权威源.**节点级共享**(同节点全 CTP
            client 同一对象),非按账户;缺它期货乘数 fail-closed,故装配应**同时**注入.
        """
        with self._lock:
            if ledger is None:
                self._futures_ledgers.pop(account_id, None)
            else:
                self._futures_ledgers[account_id] = ledger
            if instrument_cache is not None:
                self._instrument_cache = instrument_cache
            cache_on = self._instrument_cache is not None
            n_accounts = len(self._futures_ledgers)
        self._logger.info(
            "NetExposureGuard 期货持仓账本已注入 (account_id=%s ledger=%s cache=%s 已注册账户数=%d)",
            account_id,
            type(ledger).__name__ if ledger is not None else None,
            "on" if cache_on else "off",
            n_accounts,
        )

    def unregister_futures_position_ledger(
        self, account_id: str = _DEFAULT_FUTURES_ACCOUNT
    ) -> None:
        """注销某 CTP 账户的期货持仓账本(``CtpExecutionClient._disconnect`` 调,幂等).

        §11 多账户聚合:与 ``position_today_yd.unregister_ledger`` 生命周期对齐 —— 断开
        连接时移除该账户账本,避免 NEG 继续按已死连接的陈旧账本聚合敞口(脏持仓 / 引用
        悬挂)。其余账户账本不受影响。``_instrument_cache`` 节点级共享,不随单账户注销清除.
        """
        with self._lock:
            existed = self._futures_ledgers.pop(account_id, None) is not None
            n_accounts = len(self._futures_ledgers)
        if existed:
            self._logger.info(
                "NetExposureGuard 期货持仓账本已注销 (account_id=%s 剩余账户数=%d)",
                account_id,
                n_accounts,
            )

    def set_instrument_cache(self, cache: Any) -> None:
        """单独注入/更新 NT 合约 cache(``get_multiplier`` 的乘数权威源).

        用于装配时 cache 与 ledger 不在同一时机就绪的场景;与
        :meth:`set_futures_position_ledger` 的 ``instrument_cache`` 等价.
        """
        with self._lock:
            self._instrument_cache = cache

    # ── 自持久化 + 自跑对账(解除对 DailyLoss 的隐式耦合)────────────────
    def enable_self_managed_ledger(self, *, restore: bool = True) -> None:
        """开启 NEG 自管全局账本生命周期:写穿持久化 + 启动恢复 + 周期对账.

        由 ``engine_assembly.wire_emergency_stop_and_alert`` 在装配期调用一次
        (该点同时把 ``on_trade`` 订到 PositionFeed,是 NEG "上线吃成交"的唯一入口)。
        幂等:重复调用不重复恢复(避免二次 restore 覆盖已在跑的内存账本)。

        为何要"自管"(§11 D2 R1 解耦收尾):#456 已把全局 ``PositionCostLedger``
        (``get_position_cost_ledger()``)收敛为 **NEG 单一写入方**(DailyLoss 改持私有
        账本)。但 NEG 当时仍**不持久化/不恢复**这本全局账,#456 临时让 DailyLoss
        ``_restore_from_db`` "代管回灌"全局多头成本供 NEG 重启复用 —— 而**空头从不被
        任何人持久化** → 引擎重启后空头成本基准丢失 → 回撤硬限制对重启前空头睁眼瞎
        (安全洞)。本方法让 NEG 自己写穿 long+short 并在启动恢复,#456 那段 DailyLoss
        代管回灌已随之撤掉(见 ``daily_loss_guard._restore_from_db``)。

        结果:**全局账本的写入、持久化、恢复、对账全部归 NEG 单一属主**,DailyLoss
        只管自己的私有账本,二者彻底解耦 —— DailyLoss 改动不再静默牵连 NEG 重启行为。
        long 与 short 一视同仁由 NEG 恢复(long 不再有"DailyLoss 当日覆盖"的冗余)。

        Parameters
        ----------
        restore
            True(默认)= 立即从 ``PositionCostLedgerRepo`` 恢复 long+short 成本基准
            到全局账本(引擎重启接续空头/多头浮亏的关键)。测试可传 False 只开写穿。
        """
        with self._lock:
            already = self._self_managed_ledger
            self._self_managed_ledger = True
        if already:
            self._logger.debug("NEG 自管账本已开启,跳过重复 enable")
            return
        if restore:
            self._restore_ledger_from_db()
        self._logger.info(
            "NEG 自管全局账本已开启(写穿持久化 + 启动恢复 + 周期对账),restore=%s", restore
        )

    def _restore_ledger_from_db(self) -> None:
        """启动恢复:从 DB 把 long+short 成本基准灌回全局账本(fail-soft)。

        恢复失败不阻断启动(只告警降级):此时浮亏暂不可见,但比"启动直接崩"更安全
        (下一次成交会重新写穿,运维可据告警介入)。锁序 self._lock→ledger.lock。
        """
        try:
            from my_trader_pkg.engine.persistence import PositionCostLedgerRepo

            snap = PositionCostLedgerRepo.load()
        except Exception as e:
            self._logger.error("NEG 持仓成本账本恢复读取失败(降级:浮亏暂不可见): %s", e)
            return
        if snap is None:
            return
        long_payload = snap.get("long") or {}
        short_payload = snap.get("short") or {}
        # 成对原子 (24h 审计 20260825): restore_costs_into 只保证单 payload
        # 原子; 旧实现先恢复 long 再恢复 short, short 含非法 FIFO 时 long 已
        # 换入而 short 为空 → 净敞口缺 short 侧, 风险 guard 低估敞口 (fail-open)。
        # 先在锁外重建两侧临时账本, 双侧全部合法才整体换入。
        tmp_long: dict[str, Any] = {}
        tmp_short: dict[str, Any] = {}
        try:
            position_tracker.restore_costs_into(tmp_long, long_payload)
            position_tracker.restore_costs_into(tmp_short, short_payload)
        except Exception as e:
            self._logger.error(
                "NEG 持仓成本账本恢复反序列化失败(降级:浮亏估算可能失真,运维请对账): %s", e
            )
            return
        with self._lock, self._ledger.lock:
            self._ledger.long.clear()
            self._ledger.long.update(tmp_long)
            self._ledger.short.clear()
            self._ledger.short.update(tmp_short)
        with self._ledger.lock:
            ln = len(self._ledger.long)
            sn = len(self._ledger.short)
        self._logger.info("NEG 持仓成本账本已恢复 long=%d short=%d 个标的", ln, sn)

    def _capture_ledger_snapshot_unlocked(self) -> dict[str, Any]:
        """序列化 long+short 快照供延迟持久化(调用前必须持有 self._lock)。

        ``_seq`` 在持锁时单调递增,供 ``_flush_ledger_persist`` 按序丢弃过时快照。
        """
        self._ledger_snapshot_seq += 1
        with self._ledger.lock:
            long_ser = position_tracker.serialize_costs(self._ledger.long)
            short_ser = position_tracker.serialize_costs(self._ledger.short)
        return {"_seq": self._ledger_snapshot_seq, "long": long_ser, "short": short_ser}

    def _flush_ledger_persist(self, snapshot: dict[str, Any], *, strict: bool = False) -> None:
        """把快照写入 DB(调用前必须释放 self._lock,避免持锁 I/O 阻塞下单)。

        ``_persist_lock`` 串行化写入 + 按 ``_seq`` 丢弃过时快照(对齐 DailyLoss
        持久化乱序防护:多线程 on_trade 回调旧快照不覆盖新值)。写失败 fail-soft
        (只告警)。Feed 确认交付显式传 strict=True，失败保留阶段供重试。
        """
        seq = int(snapshot.get("_seq", 0))
        with self._persist_lock:
            if seq != 0 and seq <= self._last_flushed_ledger_seq:
                return
            try:
                from my_trader_pkg.common.retry import RetryPolicy, retry_call
                from my_trader_pkg.engine.persistence import PositionCostLedgerRepo

                policy = RetryPolicy(
                    max_attempts=3, base_delay=0.1, max_delay=1.0, backoff_factor=2.0
                )

                def _do_upsert() -> None:
                    PositionCostLedgerRepo.upsert(snapshot["long"], snapshot["short"], seq)

                retry_call(_do_upsert, policy)
                if seq != 0:
                    self._last_flushed_ledger_seq = seq
            except Exception as e:
                self._logger.error(
                    "NEG 持仓成本账本持久化连续 3 次失败(状态可能不同步,请查 SQLite): %s", e
                )
                if strict:
                    raise

    @contextmanager
    def prepare_corporate_action(
        self, instrument_id: str, action_type: str, **kwargs: Any
    ) -> Iterator[tuple[Decimal, Callable[[], None]]]:
        """副本计算，提交后发布；调用方把 writer 与 journal/DLG 放在同连接事务。

        锁序 feed → guard → ledger → persist。普通 flush 只持 persist，不反取 guard。
        持锁跨提交防止旧成交快照覆盖公司行为结果；失败退出不改变任何内存成本。
        """
        from my_trader_pkg.engine.persistence import PositionCostLedgerRepo

        with self._lock, self._ledger.lock, self._persist_lock:
            prepared = {iid: deque(lots) for iid, lots in self._ledger.long.items()}
            cash = position_tracker.adjust_for_corporate_action(
                prepared, instrument_id, action_type, **kwargs
            )
            seq = self._ledger_snapshot_seq + 1
            long_serialized = position_tracker.serialize_costs(prepared)
            short_serialized = position_tracker.serialize_costs(self._ledger.short)

            def write() -> None:
                PositionCostLedgerRepo.upsert(long_serialized, short_serialized, seq)

            yield cash, write
            self._ledger.long.clear()
            self._ledger.long.update(prepared)
            self._ledger_snapshot_seq = seq
            self._last_flushed_ledger_seq = seq

    def _check_initial_equity_grace(self) -> tuple[bool, str]:
        """D-3（audit 2026-08-15）：initial_equity 未就绪的有界宽限期判定。

        首次缺失打点 + warning（NAVActor 2s 周期自愈窗口）；超过宽限期
        fail-closed 拒单（对齐 _nav_nonfinite 语义）。返回 (grace_ok, reason)。
        """
        if self._nav_missing_since_ns is None:
            self._nav_missing_since_ns = clock.wall_ns()
            self._logger.warning(
                "NEG initial_equity 未就绪（资金基准缺失），回撤检查暂缓"
                "（宽限期 %.0fs 内由 NAVActor 自愈）",
                self._INITIAL_EQUITY_GRACE_SEC,
            )
        if (
            self._INITIAL_EQUITY_GRACE_SEC <= 0
            or (clock.wall_ns() - self._nav_missing_since_ns) / 1e9 > self._INITIAL_EQUITY_GRACE_SEC
        ):
            return False, (
                "NEG 资金基准长时间未就绪（initial_equity 缺失超宽限期），"
                "fail-closed 拒单；请检查资金查询/NAVActor 链路"
            )
        return True, ""

    def _cross_check_store_unlocked(self) -> None:
        """节流式 ledger↔store 周期对账(调用前必须持有 self._lock)。

        解耦:原由 ``DailyLossGuard._cross_check_store`` "代管"对全局账本对账,现移交
        NEG 自跑(NEG 是全局账本的写入/读取主力)。仅告警不改 FIFO(D-01 P3 语义)。
        放在下单热路径(``check``)而非 ``check_all_limits`` —— 后者已由 run_hft_engine
        30s 周期循环接线（D-2，#3354；DOC-DG-404 勘误：此处「死接线」注释已过时）。
        节流 ``_CROSS_CHECK_INTERVAL_NS``(5s)。
        ``force_sync_from_store`` 内部取 ledger.lock,锁序 self._lock→ledger.lock 单向
        无环。仅在自管开启时跑(默认关闭,单测无对账噪声)。
        """
        if not self._self_managed_ledger:
            return
        now = clock.wall_ns()
        if now - self._last_cross_check_ns < self._CROSS_CHECK_INTERVAL_NS:
            return
        self._last_cross_check_ns = now
        try:
            mismatches = self._ledger.force_sync_from_store()
            if mismatches:
                self._logger.warning(
                    "NEG 交叉验证: 检出 %d 个标的 ledger↔store 不一致(仅告警,不改 FIFO)",
                    len(mismatches),
                )
        except Exception as e:
            self._logger.exception("NEG _cross_check_store 异常: %s", e)

    def _sync_positions_from_nt(self) -> None:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        if not pa.is_ready:
            return
        # 债-46: 均价改用 NT avg_px_open 权威 (get_net_positions_with_avg) ——
        # 旧实现 get_avg_cost() 读 PositionStore 自身(自指回环, 柜台真实均价
        # 永不进入)。
        nt_data: dict[str, tuple[int, float]] = {}
        complete_positions = pa.get_complete_net_positions_with_avg()
        if complete_positions is None:
            return
        for inst_str, (qty, avg_px) in complete_positions.items():
            if qty != 0:
                nt_data[inst_str] = (qty, avg_px)
        self._store.update_batch_from_nt(nt_data, confirmed_complete=True)

    def update_position(
        self,
        instrument_id: str,
        net_qty: int,
        avg_cost: Decimal,
    ) -> None:
        self._store.update_from_nt(instrument_id, net_qty, float(avg_cost))
        ledger_snapshot: dict[str, Any] | None = None
        with self._lock:
            with self._ledger.lock:
                self._ledger.long.pop(instrument_id, None)
                self._ledger.short.pop(instrument_id, None)
                if net_qty > 0:
                    self._ledger.long[instrument_id] = deque([(avg_cost, net_qty)])
                elif net_qty < 0:
                    self._ledger.short[instrument_id] = deque([(avg_cost, -net_qty)])
            if self._self_managed_ledger:
                ledger_snapshot = self._capture_ledger_snapshot_unlocked()
        if ledger_snapshot is not None:
            self._flush_ledger_persist(ledger_snapshot)

    def on_trade(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: Decimal,
        commission: Decimal = Decimal(0),
        trade_id: str = "",
        order_id: str = "",
        strategy_id: str = "",
    ) -> None:
        inst_str = str(instrument_id)
        qty_dec = Decimal(quantity)
        price_dec = price if isinstance(price, Decimal) else Decimal(str(price))

        from my_trader_pkg.position.position_feed import current_trade_delivery
        from my_trader_pkg.position.position_source_of_truth import PositionSnapshot

        delivery = current_trade_delivery(self)
        managed = delivery is not None
        stages: dict[str, Any] = delivery if delivery is not None else {}
        with self._lock:
            if not stages.get("costs_applied"):
                # Feed 固定成交前仓位；失败重投不从已写入的 Store 再做增量。
                if managed:
                    current_qty = Decimal(str(stages["old_qty"]))
                else:
                    snap = self._store.get(inst_str)
                    current_qty = (
                        Decimal(str(snap.net_quantity)) if snap is not None else Decimal(0)
                    )
                with self._ledger.lock:
                    prepared_long = {inst_str: deque(self._ledger.long.get(inst_str, ()))}
                    prepared_short = {inst_str: deque(self._ledger.short.get(inst_str, ()))}
                prepared_pnl = self._realized_pnl
                if side.upper() == "BUY":
                    new_qty = current_qty + qty_dec

                    if current_qty >= 0:
                        position_tracker.record_buy(prepared_long, inst_str, price_dec, quantity)
                        prepared_pnl -= commission
                    else:
                        realized_delta, _ = position_tracker.record_sell(
                            prepared_short, inst_str, price_dec, quantity
                        )
                        prepared_pnl -= realized_delta
                        prepared_pnl -= commission
                        if new_qty > 0:
                            prepared_short.pop(inst_str, None)
                            position_tracker.record_buy(
                                prepared_long,
                                inst_str,
                                price_dec,
                                int(new_qty.to_integral_value()),
                            )
                else:
                    new_qty = current_qty - qty_dec

                    if current_qty > 0:
                        realized_delta, remaining_qty = position_tracker.record_sell(
                            prepared_long, inst_str, price_dec, quantity, commission
                        )
                        prepared_pnl += realized_delta
                        # 审计修复(GLM-5.1 #767, P2): record_sell 仅对匹配部分按比例扣
                        # commission(position_tracker.py:97),SELL+翻空时未匹配部分(转空头
                        # 的 remaining_qty)经 record_buy 入空头账本但不扣手续费 → 该部分
                        # 手续费丢失。补扣未匹配部分,与 DailyLossGuard 同路径对齐
                        # (daily_loss_guard.py:943-952)。
                        if remaining_qty > 0 and commission != Decimal(0):
                            unmatched_commission = (
                                commission * Decimal(str(remaining_qty)) / Decimal(str(quantity))
                            )
                            prepared_pnl -= unmatched_commission
                        if new_qty < 0:
                            prepared_long.pop(inst_str, None)
                            position_tracker.record_buy(
                                prepared_short,
                                inst_str,
                                price_dec,
                                abs(int(new_qty.to_integral_value())),
                            )
                    else:
                        position_tracker.record_buy(prepared_short, inst_str, price_dec, quantity)
                        prepared_pnl -= commission

                if abs(new_qty) < Decimal(1):
                    prepared_long.pop(inst_str, None)
                    prepared_short.pop(inst_str, None)
                # 所有可能失败的 FIFO 计算均在副本上，发布和阶段确认不跨外部调用。
                with self._ledger.lock:
                    for target, prepared in (
                        (self._ledger.long, prepared_long),
                        (self._ledger.short, prepared_short),
                    ):
                        if prepared.get(inst_str):
                            target[inst_str] = prepared[inst_str]
                        else:
                            target.pop(inst_str, None)
                    self._realized_pnl = prepared_pnl
                    stages["new_qty"] = new_qty
                    stages["costs_applied"] = True

            if not stages.get("store_done"):
                try:
                    self._store.update_from_tracker(
                        PositionSnapshot(
                            instrument_id=inst_str, net_quantity=float(stages["new_qty"])
                        )
                    )
                    stages["store_done"] = True
                except Exception as exc:
                    self._logger.warning(
                        "on_trade 同步 PositionStore 失败 (instrument=%s): %s", inst_str, exc
                    )
                    if managed:
                        raise
            try:
                unrealized = self._compute_unrealized_pnl_unlocked()
                cur_equity = self._initial_equity + self._realized_pnl + unrealized
                self._peak_equity = max(self._peak_equity, cur_equity)
            except Exception as exc:
                self._logger.warning("peak_equity 更新失败: %s", exc)
            if self._self_managed_ledger and "ledger_snapshot" not in stages:
                stages["ledger_snapshot"] = self._capture_ledger_snapshot_unlocked()
        if self._self_managed_ledger:
            if managed:
                self._flush_ledger_persist(stages["ledger_snapshot"], strict=True)
            else:
                self._flush_ledger_persist(stages["ledger_snapshot"])

    def update_peak_equity(self) -> None:
        with self._lock:
            try:
                unrealized = self._compute_unrealized_pnl_unlocked()
                cur_equity = self._initial_equity + self._realized_pnl + unrealized
                self._peak_equity = max(self._peak_equity, cur_equity)
            except Exception as _e:
                self._logger.warning("peak_equity 更新失败: %s", _e)

    def _compute_unrealized_pnl_unlocked(self) -> Decimal:
        mdv = _get_market_data_view()
        with self._ledger.lock:
            long_ids = list(self._ledger.long.keys())
            short_ids = list(self._ledger.short.keys())
            prices: dict[str, Decimal] = {}
            for inst_id in (*long_ids, *short_ids):
                if inst_id in prices:
                    continue
                p = mdv.get_price_or_none(inst_id)
                if p is not None:
                    prices[inst_id] = p
            long_unrealized = position_tracker.mtm_all(self._ledger.long, prices)
            short_unrealized = position_tracker.mtm_all(self._ledger.short, prices)
        # 审计 P2:回撤维度并入**期货**未实现盈亏(原只算 A股 PositionCostLedger,期货浮亏对
        # 回撤睁眼瞎 → 期货爆亏不触发回撤硬限制)。期货账本异 key 空间、各自 RLock,在 A股
        # ledger.lock 块外算(与 daily_loss_guard._futures_unrealized_unlocked 同款)。
        return long_unrealized - short_unrealized + self._futures_unrealized_unlocked()

    def _futures_unrealized_unlocked(self) -> Decimal:
        """所有账户**期货**持仓未实现盈亏合计(审计 P2:并入回撤维度)。

        遍历 ``_futures_ledgers``(多账户 ``CtpPositionLedger``),逐合约:
        ① ``_resolve_market_iid_unlocked`` 把账本裸码补 venue → 全 NT id(无 cache/未加载 →
        None → fail-closed 跳过);② ``get_price_or_none`` 取价(缺价贡献 0,R3 停牌铁律);
        ③ ``_futures_multiplier_unlocked`` 取乘数(fail-closed 取不到跳过、**绝不按 1.0 低估**);
        ④ ``ledger.unrealized(裸码, price, mult)`` 算(多空符号正确)。未注入期货账本 → 0
        (A股 no-op,零回归)。per-合约/per-账本 try/except 兜底,绝不崩整条 compute。
        与 ``daily_loss_guard._futures_unrealized_unlocked`` 同源同款(复用 G0 + 账本,authority_sources)。
        """
        ledgers = list(self._futures_ledgers.values())
        if not ledgers:
            return Decimal(0)
        mdv = _get_market_data_view()
        total = Decimal(0)
        for ledger in ledgers:
            try:
                raw_ids = ledger.cost_instrument_ids()
            except Exception as exc:
                self._logger.warning("NEG 读期货账本成本合约集异常,本轮跳过该账本浮亏: %s", exc)
                continue
            for raw in raw_ids:
                try:
                    full_id = self._resolve_market_iid_unlocked(raw)
                    if full_id is None:
                        # INT-8:venue 探 cache(非账本 exchange_of)与乘数同源,cache 缺该合约
                        # 时乘数亦 None,统一 fail-closed 跳过(口径一致,见 DailyLoss
                        # _futures_unrealized_unlocked 同点注释)。
                        continue  # 裸码无法归一(无 cache/未加载)→ fail-closed 跳过
                    price = mdv.get_price_or_none(full_id)
                    if price is None:
                        continue  # 缺行情贡献 0(R3:停牌不假 breach)
                    mult = self._futures_multiplier_unlocked(full_id)
                    if mult is None:
                        continue  # 乘数 fail-closed 跳过,绝不按 1.0 低估
                    total += ledger.unrealized(raw, price, mult)
                except Exception as exc:
                    self._logger.warning("NEG 期货未实现盈亏计算异常 raw=%s: %s", raw, exc)
        return total

    def _one_ledger_instrument_ids(self, ledger: Any) -> set[str]:
        """**单个**账本的持仓合约键快照(账本裸键).

        §11 B 块接线 Blocker2:账本加锁后提供公开 ``instrument_ids()``(加锁键快照),
        **优先用它** —— 杜绝直接遍历无锁 ``_pos`` 撞「dict changed size」.无该方法
        (旧账本 / 测试只塞 ``_pos`` 的 fake)才**退回** ``_pos`` 反射 + 重试,保持对
        B 块并发 fake 测试的兼容.返回的是账本**裸合约码**键(调用侧 compute 经
        :meth:`_resolve_market_iid_unlocked` 补 venue 后缀再查行情 / cache).
        """
        ids_fn = getattr(ledger, "instrument_ids", None)
        if callable(ids_fn):
            try:
                return {str(k) for k in ids_fn()}
            except Exception as e:
                # 债-12: 枚举失败 ≠ 空账本 —— 上抛, 单前校验面 fail-closed 拒单,
                # 展示/周期面显式降级(不再静默按空集低估敞口)。
                raise LedgerEnumerationError(f"期货账本 instrument_ids() 读取失败: {e}") from e
        pos = getattr(ledger, "_pos", None)
        if not isinstance(pos, dict):
            return set()
        # 退化路径:账本无 instrument_ids()(无锁旧账本 / fake).CTP 回报线程可能并发
        # apply_trade 给新合约建 bucket → 改 _pos size.遍历键集若撞 size 变更会抛
        # `RuntimeError: dictionary changed size during iteration`,绝不能让它崩掉
        # 整条风控 compute.短重试取快照;连续竞争(3 次)上抛 LedgerEnumerationError
        # 由调用面分流(单前面 fail-closed / 展示面降级),不再静默按空集计。
        for _ in range(3):
            try:
                return {str(k) for k in list(pos.keys())}
            except RuntimeError:
                self._logger.debug("期货账本 _pos 键集冲突，重试枚举: %r", ledger, exc_info=True)
                continue
        raise LedgerEnumerationError(
            "期货账本 _pos 键集连续 3 次并发冲突, 本轮枚举不可用(未知 ≠ 空账本)"
        )

    def _futures_instrument_ids_unlocked(self) -> set[str]:
        """期货标的集合 = **所有已注册 CTP 账户**账本中全部合约的**并集**(账本裸键).

        对冲场景(long=short → net≈0)的合约**不在** ``PositionStore``
        (``get_net_positions`` 过滤 net≈0),只能从账本枚举.未注入任何账本 → 空集 →
        A 股口径完全不变.

        §11 多账户聚合:对冲 / 多策略下多个账户各持一份账本,期货敞口须跨账户聚合,
        故枚举键取**并集**(同一裸合约跨账户出现 → 并集去重一次、聚合手数交
        :meth:`_aggregate_ledger_qty_unlocked` 求和).单账户 / 未注入 → 至多一个账本
        (或空集),与改造前单字段口径逐字等价.单账本枚举(含并发健壮性)委托
        :meth:`_one_ledger_instrument_ids`.
        """
        ids: set[str] = set()
        for ledger in list(self._futures_ledgers.values()):
            ids |= self._one_ledger_instrument_ids(ledger)
        return ids

    def _futures_ledger_covers(self, iid: str, futures_ids: set[str]) -> bool:
        """store 期货持仓是否被账本键集覆盖（容忍 full/bare 双键空间，同
        :meth:`_ledger_qty_unlocked`）。"""
        return iid in futures_ids or ("." in iid and iid.rsplit(".", 1)[0] in futures_ids)

    def _futures_fallback_exposure_unlocked(
        self, iid: str, net_qty: Any, *, gross: bool
    ) -> Decimal | None:
        """审计 2026-09-14（钱侧批 5 MS-A-02）兜底：账本未覆盖的 store 期货持仓按
        价 × qty × 乘数 计敞口。

        价格 / 乘数任一缺失 → None（调用侧少计 + 告警），绝不按 1.0 估算
        （#436 同款 fail-closed）。gross 用 |net_qty|（store 只回 net 口径，
        与 :meth:`_compute_gross_exposure_unlocked` A 股分支同构）。
        """
        price = _get_market_data_view().get_price_or_none(iid)
        if price is None:
            self._logger.warning(
                "NEG 期货兜底敞口: 持仓 %s 无行情价,该持仓敞口少计(账本键集未覆盖)", iid
            )
            return None
        mult = self._futures_multiplier_unlocked(iid)
        if mult is None:
            # MS-A-02 残留① (2026-09-14): 与「无行情价」对称补告警，防乘数缺失静默少计
            self._logger.warning(
                "NEG 期货兜底敞口: 持仓 %s 无合约乘数,该持仓敞口少计(账本键集未覆盖)", iid
            )
            return None
        qty = abs(float(net_qty)) if gross else float(net_qty)
        return price * Decimal(str(qty)) * Decimal(str(mult))

    def _aggregate_ledger_qty_unlocked(self, ledger_key: str) -> tuple[int, int]:
        """跨**所有已注册账户**聚合某裸合约键的 ``(Σlong, Σshort)``(站台敞口用).

        §11 多账户聚合:同一裸合约可能在多个 CTP 账户各有持仓(对冲账户做多、另一账户
        做空),站台净 / 总敞口须跨账户求和(net 用 ``Σlong − Σshort``、gross 用
        ``Σlong + Σshort``,与单账户口径一致地代入乘数 × 价).单账户 / 未注入 → 至多一个
        账本贡献,与改造前 ``self._futures_ledger.long_qty`` 等价.单账本读异常不崩整体聚合
        (跳过该账本 + 告警,本轮少计该账本、下轮恢复).
        """
        total_long = 0
        total_short = 0
        for ledger in list(self._futures_ledgers.values()):
            try:
                total_long += int(ledger.long_qty(ledger_key))
                total_short += int(ledger.short_qty(ledger_key))
            except Exception as e:
                self._logger.warning(
                    "NEG 跨账户聚合期货持仓:某账本读 %s 异常,跳过该账本(本轮少计): %s",
                    ledger_key,
                    e,
                )
        return total_long, total_short

    def _resolve_market_iid_unlocked(self, ledger_key: str) -> str | None:
        """账本键(生产为**裸合约码** rb2510)→ 行情 / cache 用的**全 NT id**(rb2510.SHFE).

        §11 B 块接线 Blocker1:账本以柜台裸码为键,而 ``get_price_or_none`` /
        ``get_multiplier`` 都按全 NT id 查 NT cache,裸键直接查必 miss → 期货敞口静默
        算 0(P0).本方法委托 G0 ``resolve_full_instrument_id``(唯一权威,据 cache 探测
        正确交易所),命中后缓存.已含 venue 后缀(``.``,如 B 块 full-key 测试 / 订单全 id)
        直接返回 —— 幂等.解析不到(无 cache / 合约未加载)→ ``None``,调用侧 fail-closed.
        """
        s = str(ledger_key)
        if "." in s:
            return s
        cached = self._bare_to_full.get(s)
        if cached is not None:
            return cached
        full = resolve_full_instrument_id(s, cache=self._instrument_cache)
        if full is not None:
            self._bare_to_full[s] = full
        return full

    def _ledger_qty_unlocked(self, instrument_id: Any, account_id: str) -> tuple[int, int]:
        """从**下单账户**的账本取 ``(long_qty, short_qty)``,**容忍 bare / full 两种键空间**.

        §11 多账户:前向校验模拟「本单先平**本账户**反向持仓、剩余开仓」,故必须读**下单
        账户自己**的账本(``account_id`` 来自下单命令),**不能**用跨账户聚合 ——
        否则一个账户的开仓会被误判成另一账户反向仓的平仓(gross 增量算错,放过真实超限单 /
        误拒).账户未注册账本(``account_id`` 不在注册表)→ ``(0,0)``(视为本账户无持仓 =
        纯开仓,保守).

        站台 compute 用账本自身枚举键(精确命中,走 :meth:`_aggregate_ledger_qty_unlocked`);
        但**前向校验**入参是订单的**全 NT id**(rb2510.SHFE),而生产账本键是**裸码**
        (rb2510)→ 直接全 id 查账本必得 0,把平仓单误判成开仓(cur_long/short=0 → 当新开仓
        估满额 gross → 误拒降险的平仓单).先按原键精确命中(B 块 full-key 测试 / compute
        自身键),未命中再退裸 symbol(生产 full-id 订单 ↔ bare 账本;与
        ``CtpExecutionClient._publish_ledger_position`` 读账本的 rsplit 同口径).
        """
        ledger = self._futures_ledgers.get(account_id)
        if ledger is None:
            return 0, 0
        s = str(instrument_id)
        try:
            ids = self._one_ledger_instrument_ids(ledger)
        except LedgerEnumerationError:
            # 债-12: 此处枚举仅用于「full/bare 键空间解析」启发式(非敞口来源),
            # 枚举不可用时直接按原键查 —— 账本 long_qty/short_qty 对未知键返回 0,
            # 安全; 敞口聚合面(compute)的枚举失败 fail-closed 由单前 except 拒单
            # 保证, 不在此处重复上抛(否则 delta 计算先行炸掉整条 check)。
            return int(ledger.long_qty(s)), int(ledger.short_qty(s))
        if s not in ids and "." in s:
            bare = s.rsplit(".", 1)[0]
            if bare in ids:
                s = bare
        return int(ledger.long_qty(s)), int(ledger.short_qty(s))

    def _futures_multiplier_unlocked(self, instrument_id: str) -> float | None:
        """取期货合约乘数(委托 G0 ``get_multiplier``,显式注入 NT cache).

        §11 G0(#436)起 ``get_multiplier`` 对**期货**取不到有效乘数会 **fail-closed
        raise** ``ValueError`` —— 因为乘数=1.0 会把 IF/IC 等敞口**低估数百倍**.本函数
        **绝不**把该信号吞成 1.0(那会抵消 #436 的 fail-closed),而是返回 ``None``,由
        调用侧据上下文 fail-closed:站台 compute 跳过该合约 + 告警(不按 1.0 估算),
        前向校验**拒单**.返回 ``None`` 的情形:未注入 cache(无乘数源)/ ``get_multiplier``
        抛(期货无有效乘数).
        """
        cache = self._instrument_cache
        if cache is None:
            self._logger.warning(
                "NEG 期货乘数无 NT cache 注入(装配应同时注入 instrument_cache),"
                "fail-closed 不按 1.0 估算 iid=%s",
                instrument_id,
            )
            return None
        try:
            return get_multiplier(instrument_id, cache=cache)
        except Exception as e:
            self._logger.warning(
                "NEG 期货乘数取不到(get_multiplier fail-closed),不按 1.0 估算 iid=%s: %s",
                instrument_id,
                e,
            )
            return None

    def _compute_net_exposure_unlocked(
        self, *, futures_ids_override: set[str] | None = None
    ) -> Decimal:
        exposure = Decimal(0)
        # 债-12: futures_ids_override 供展示/周期面在枚举失败时显式降级(按无账本
        # 独有仓估算); 单前校验面不传(枚举失败直接上抛 → 既有 except 拒交易)。
        futures_ids = (
            futures_ids_override
            if futures_ids_override is not None
            else self._futures_instrument_ids_unlocked()
        )
        ledger_on = bool(self._futures_ledgers)
        # A 股 / 非期货:net = net_qty · 1 · price(口径不变).注入账本后,期货标的
        # 从 A 股 loop 排除(交账本权威计,避免与 NT net_qty 双计);未注入 → 不跳 →
        # A 股口径完全不变.
        for iid, qty_f in self._store.get_net_positions().items():
            if ledger_on and (iid in futures_ids or is_futures(iid)):
                # 审计 2026-09-14（钱侧批 5 MS-A-02）：store 有期货持仓但账本键并集
                # 未覆盖（账本注入窗口期 / 该账户账本未注册）时，旧实现 A 股循环
                # continue 跳过、期货循环只枚举账本键 → 该持仓两边都不计，净敞口
                # 静默少计（fail-open）。fail-closed：按期货口径（价 × qty × 乘数）
                # 兜底计入并告警留痕；正常路径（账本覆盖 / 未注入账本）语义零变更。
                if is_futures(iid) and not self._futures_ledger_covers(str(iid), futures_ids):
                    fallback = self._futures_fallback_exposure_unlocked(
                        str(iid), qty_f, gross=False
                    )
                    if fallback is not None:
                        exposure += fallback
                        self._logger.warning(
                            "NEG 净敞口: 持仓 %s 为期货但账本键集未覆盖(账本注入窗口期?),"
                            "已按 store 持仓 × 乘数兜底计入敞口=%s(窗口期自愈,请核对账本注册)",
                            iid,
                            fallback,
                        )
                continue
            price = _get_market_data_view().get_price_or_none(iid)
            if price is None:
                # audit 2026-08-15（D 组预审 D-18）：无价持仓静默漏算（fail-open 方向）
                # → 节流告警让运维可见；持仓数量显著时提示对账核实。
                # BUG-DG-402（2026-08-17 三轮）：实现补节流（原为裸 warning，注释
                # 与行为不符）——每标的每 _MISSING_PRICE_LOG_INTERVAL_SEC 至多一条，
                # 对齐 DailyLossGuard._log_missing_prices 范式。
                _now_log = clock.wall_sec()
                if _now_log - self._missing_price_log_ts.get(iid, 0.0) >= (
                    self._MISSING_PRICE_LOG_INTERVAL_SEC
                ):
                    self._missing_price_log_ts[iid] = _now_log
                    self._logger.warning(
                        "NEG 敞口计算: 持仓 %s 无行情价，该持仓敞口按 0 计入（漏算风险，"
                        "请核实订阅/停牌状态）",
                        iid,
                    )
                continue
            exposure += price * Decimal(str(qty_f))
        # 期货:net = (long − short) · multiplier · price(多空双向真值取 CtpPositionLedger).
        # iid 是账本裸键(rb2510),先解析为全 NT id(rb2510.SHFE)再查行情 / 乘数(Blocker1).
        for iid in futures_ids:
            market_iid = self._resolve_market_iid_unlocked(iid)
            if market_iid is None:
                # 裸键解析不到全 id(cache 未注入 / 合约未加载)→ fail-closed 跳过 + 告警,
                # 绝不用裸键瞎查或按 1.0 估算(那会静默低估净敞口).
                self._logger.warning(
                    "NEG 期货净敞口:账本键 %s 无法解析为全 NT id"
                    "(cache 未注入 / 合约未加载),fail-closed 跳过该合约",
                    iid,
                )
                continue
            price = _get_market_data_view().get_price_or_none(market_iid)
            if price is None:
                self._logger.warning(
                    "NEG 期货净敞口:合约 %s 无行情价,无法计入净敞口(账本键 %s 已解析为全 id)",
                    market_iid,
                    iid,
                )
                continue
            mult = self._futures_multiplier_unlocked(market_iid)
            if mult is None:
                # 乘数取不到 → fail-closed 跳过(已告警),绝不按 1.0 估算低估净敞口.
                continue
            # 多账户聚合:同一裸合约跨所有账户求和(账本读用原裸键,枚举键精确).
            long_q, short_q = self._aggregate_ledger_qty_unlocked(iid)
            exposure += price * Decimal(str((long_q - short_q) * mult))
        return exposure

    def _compute_gross_exposure_unlocked(
        self, *, futures_ids_override: set[str] | None = None
    ) -> Decimal:
        exposure = Decimal(0)
        # 债-12: 同 _compute_net_exposure_unlocked —— override 仅供降级消费面。
        futures_ids = (
            futures_ids_override
            if futures_ids_override is not None
            else self._futures_instrument_ids_unlocked()
        )
        ledger_on = bool(self._futures_ledgers)
        for iid, qty_f in self._store.get_net_positions().items():
            if ledger_on and (iid in futures_ids or is_futures(iid)):
                # 审计 2026-09-14（钱侧批 5 MS-A-02）：与净敞口循环同缺口 ——
                # 账本键并集未覆盖的 store 期货持仓两边循环都不计，总敞口静默
                # 少计（fail-open）。fail-closed：按期货口径兜底计入（gross 用
                # |net_qty|，store 只回 net 口径）并告警留痕。
                if is_futures(iid) and not self._futures_ledger_covers(str(iid), futures_ids):
                    fallback = self._futures_fallback_exposure_unlocked(str(iid), qty_f, gross=True)
                    if fallback is not None:
                        exposure += fallback
                        self._logger.warning(
                            "NEG 总敞口: 持仓 %s 为期货但账本键集未覆盖(账本注入窗口期?),"
                            "已按 |store 持仓| × 乘数兜底计入敞口=%s(窗口期自愈,请核对账本注册)",
                            iid,
                            fallback,
                        )
                continue
            price = _get_market_data_view().get_price_or_none(iid)
            if price is None:
                continue
            exposure += price * Decimal(str(abs(qty_f)))
        # 期货:gross = (|long| + |short|) · multiplier · price —— 对冲场景 long=short
        # 时 net≈0 但 gross>0,只看 net 会掩盖真实头寸(P0).委托 G0 gross_notional 出原料.
        # iid 是账本裸键,先解析为全 NT id 再查行情 / 乘数(Blocker1).
        for iid in futures_ids:
            market_iid = self._resolve_market_iid_unlocked(iid)
            if market_iid is None:
                self._logger.warning(
                    "NEG 期货总敞口:账本键 %s 无法解析为全 NT id"
                    "(cache 未注入 / 合约未加载),fail-closed 跳过该合约",
                    iid,
                )
                continue
            price = _get_market_data_view().get_price_or_none(market_iid)
            if price is None:
                self._logger.warning(
                    "NEG 期货总敞口:合约 %s 无行情价,无法计入总敞口(账本键 %s 已解析为全 id)",
                    market_iid,
                    iid,
                )
                continue
            mult = self._futures_multiplier_unlocked(market_iid)
            if mult is None:
                # 乘数取不到 → fail-closed 跳过(已告警),绝不按 1.0 估算低估总敞口.
                continue
            # 多账户聚合:同一裸合约跨所有账户求和(账本读用原裸键,枚举键精确).
            long_q, short_q = self._aggregate_ledger_qty_unlocked(iid)
            exposure += Decimal(str(gross_notional(long_q, short_q, mult, float(price))))
        return exposure

    def _compute_sector_exposures_unlocked(
        self,
        total_equity: Decimal,
    ) -> dict[str, float]:
        """行业暴露计算（已弃用，委托 SectorExposureGuard）.

        仅保留用于 get_stats() 向后兼容, 新代码应使用 SectorExposureGuard.
        """
        if total_equity <= 0:
            return {}
        sector_mv: dict[str, Decimal] = defaultdict(Decimal)
        for iid, qty_f in self._store.get_net_positions().items():
            price = _get_market_data_view().get_price_or_none(iid)
            if price is None or qty_f == 0:
                if price is None and qty_f != 0:
                    # P3-12（J3-14 展示面可见性，2026-10-24）：本弃用路径经
                    # get_stats()["sector_exposures"] 流向 Web 风险视图，缺价持仓
                    # 静默 continue → 行业权重系统性低估且零留痕。只补节流告警
                    # （复用 _missing_price_log_ts / 60s 范式，对齐 BUG-DG-402），
                    # 不改数值语义；拦截面（SectorExposureGuard.check_can_open）
                    # 对同行业缺价持仓已 fail-closed，展示读数不回流交易决策。
                    _now_log = clock.wall_sec()
                    if _now_log - self._missing_price_log_ts.get(iid, 0.0) >= (
                        self._MISSING_PRICE_LOG_INTERVAL_SEC
                    ):
                        self._missing_price_log_ts[iid] = _now_log
                        self._logger.warning(
                            "NEG 行业暴露(展示): 持仓 %s 无行情价, 该持仓未计入"
                            "行业权重(展示读数低估留痕, 不影响拦截判定), "
                            "请核实订阅/停牌状态",
                            iid,
                        )
                continue
            sector = _get_sector(iid)
            qty_dec = Decimal(str(qty_f))
            sector_mv[sector] += abs(price * qty_dec)
        return {s: float(mv / total_equity) * 100 for s, mv in sector_mv.items()}

    @property
    def current_equity(self) -> Decimal:
        with self._lock:
            return (
                self._initial_equity + self._realized_pnl + self._compute_unrealized_pnl_unlocked()
            )

    @property
    def peak_equity(self) -> Decimal:
        with self._lock:
            return self._peak_equity

    @property
    def drawdown_pct(self) -> float:
        with self._lock:
            equity = (
                self._initial_equity + self._realized_pnl + self._compute_unrealized_pnl_unlocked()
            )
            if self._peak_equity <= 0:
                return 0.0
            return float((self._peak_equity - equity) / self._peak_equity) * 100

    @property
    def net_exposure(self) -> Decimal:
        with self._lock:
            # 债-12: 展示面走降级读(枚举失败 ERROR + 降级不崩); 拦截面不降级。
            return self._exposure_degradable_unlocked("net")

    @property
    def gross_exposure(self) -> Decimal:
        with self._lock:
            return self._exposure_degradable_unlocked("gross")

    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        """AbstractGuard 契约实现 — 核心检查逻辑（调用时已持有 self._lock）.

        A-04 修复：不再循环委托回 check()，提取核心逻辑到
        _check_can_trade_locked，保持单向调用链.
        """
        instrument_id = kwargs.get("instrument_id", args[0] if len(args) > 0 else "")
        side = kwargs.get("side", args[1] if len(args) > 1 else "")
        qty = int(kwargs.get("qty", kwargs.get("quantity", args[2] if len(args) > 2 else 0)))
        # ★ price 必须同样兜底位置参 args[3]:check()→AbstractGuard.check(self,iid,side,qty,price,
        # account_id=...)把 price **位置传**,经 _do_check(*args,**kwargs) 落 args[3](不在 kwargs)。
        # 修前只 kwargs.get("price") → 期货前向校验恒拿 price=None → price_for_calc=0 → "价格不可用"
        # 拒掉**每一笔**期货单(与 iid/side/qty 的 args 兜底不一致的漏写;单测多走 check_can_trade
        # 直调或 keyword,真引擎 execution→neg.check(price=...) 链路才暴露,M1b TTS e2e 坐实)。
        price = kwargs.get("price", args[3] if len(args) > 3 else None)
        # §11 多账户:下单账户(期货前向校验取本账户账本);缺省落默认键(A 股 / 旧调用).
        account_id = kwargs.get("account_id", _DEFAULT_FUTURES_ACCOUNT)
        # 审计 INT-4 补全:强制开仓语义(reverse 反手开腿),期货投影不按「先平反向」误判。
        force_open = bool(kwargs.get("force_open", False))

        allowed, reason = self._check_can_trade_locked(
            instrument_id, side, qty, price, account_id, force_open=force_open
        )
        if allowed:
            return GuardResult.allow(guard_name=self._guard_name)
        return GuardResult.deny(reason=reason, guard_name=self._guard_name)

    def check(
        self,
        instrument_id: str,
        side: str,
        qty: int,
        price: Decimal | None = None,
        *,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        force_open: bool = False,
    ) -> GuardResult:
        """统一检查接口 — 委托 AbstractGuard.check → _do_check, 返回 GuardResult (E-02).

        §11 多账户:``account_id`` 为下单账户(期货前向校验取**本账户**账本模拟开平);
        缺省落默认键(A 股 / 旧调用,期货分支不触发 → 与改造前等价).
        ``force_open``(审计 INT-4 补全):本笔带强制开仓语义(Web reverse 反手开腿
        CombOffsetFlag=Open)—— 期货投影按真实 Open 终态而非「先平反向」,堵住账本仍含
        旧仓时把开腿误判成平仓 → net/gross 增量算负恒放行的前向校验失效。缺省 False
        全部既有调用零行为变更(A 股分支完全不读)。

        降险单(2026-12-09 现场):可证明的平仓 / 减仓单**永远放行**,不受已触发
        ``_breached`` latch、最大回撤、净 / 总敞口硬限制拦截(判据见
        :meth:`_is_risk_reducing_order_unlocked`)。硬限制只拦新增敞口方向。
        """
        # N-4 修复 (audit 2026-05-29): 下单热路径也补注入 _initial_equity (锁外,
        # AbstractGuard.check 持锁之前调). 否则 wire 同步注入失败 + check_all_limits
        # 定时器未到的窗口内, 下单决策的 max_drawdown 基准 _initial_equity=0 失效.
        # _lazy_init 内部幂等(>0 即跳过) + 1s TTL 缓存, 不击穿柜台.
        self._lazy_init_equity_if_needed()
        return AbstractGuard.check(
            self, instrument_id, side, qty, price, account_id=account_id, force_open=force_open
        )

    def _exposure_degradable_unlocked(self, which: str) -> Decimal:
        """展示 / 周期评估面敞口读取（债-12）: 账本枚举失败 → ERROR + 显式降级.

        单前校验面（:meth:`_check_can_trade_locked`）**不走本函数** —— 那里枚举
        失败由既有 ``except → 拒交易（安全侧）`` 直接 fail-closed 拒单, 不降级。
        本函数供展示 / 周期 breach 评估: 枚举失败时按「无账本独有仓」重算
        (与改造前展示口径等价, 但 ERROR 留痕 + 不静默), 保证监控面不崩。
        """
        try:
            return (
                self._compute_net_exposure_unlocked()
                if which == "net"
                else self._compute_gross_exposure_unlocked()
            )
        except LedgerEnumerationError as e:
            self._logger.error(
                "NEG %s敞口读取: 期货账本枚举失败(%s) —— 展示/周期面按无账本独有仓"
                "降级估算(对冲仓敞口可能少计); 单前拦截面不受影响, 仍 fail-closed 拒单",
                which,
                e,
            )
            return (
                self._compute_net_exposure_unlocked(futures_ids_override=set())
                if which == "net"
                else self._compute_gross_exposure_unlocked(futures_ids_override=set())
            )

    def _is_risk_reducing_order_unlocked(
        self,
        instrument_id: Any,
        side: str,
        qty: Any,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        *,
        force_open: bool = False,
    ) -> bool:
        """本单是否可证明为**降险单**（平仓 / 减仓）。调用前必须持有 ``self._lock``。

        2026-12-09 现场（600000.SH 多头 500 股点「平仓」被
        ``风控已触发: 最大回撤 11.0% > 10.0%`` 拒绝）：最大回撤 / 净敞口 / 总敞口
        硬限制防的是**新增敞口**，一旦 breach latch 把**所有方向**都拒掉，持仓就被
        锁死在最差状态 —— 想降险都降不了。降险单只会减少敞口，必须永远放行
        （与 EPG「降险绝不误拒」/ SEG SELL 放行 / FFG reduce_only 同源）。

        判据 fail-safe（任一不成立即 False，按原拦截面处理）：

        - 数量必须是有限正整数，side 必须是 BUY / SELL；
        - ``force_open=True``（反手开腿 / 强制开仓语义）一律不算降险；
        - 期货（已注入账本）：按 ``project_position_after`` 投影后**多空两侧都不增**、
          总敞口**严格下降**且 ``|净持仓|`` 不增 —— 平多 / 平空 / 减仓成立；
          反手（平多同时开空）与锁仓单腿（gross 降但 |net| 增）都不算降险；
        - A 股（含未注入账本的期货）：用 :meth:`_held_qty_evidence_unlocked` 汇总
          可证明持仓，SELL 只能平多头、BUY 只能补空头，且数量不超过可证明持仓
          （卖穿翻空不算降险）。
        """
        qty_int = 0
        try:
            qty_int = int(qty)
        except (TypeError, ValueError):
            # 非整型数量不可能被证明为降险（≠0 才进入下方判定）—— fail-safe。
            qty_int = 0
        if qty_int <= 0 or force_open:
            return False
        side_norm = str(side).upper()
        if side_norm not in ("BUY", "SELL"):
            return False
        iid = str(instrument_id)

        if bool(self._futures_ledgers) and is_futures(iid):
            cur_long, cur_short = self._ledger_qty_unlocked(iid, account_id)
            new_long, new_short = project_position_after(
                cur_long,
                cur_short,
                is_buy=side_norm == "BUY",
                qty=qty_int,
                force_open=False,
            )
            gross_before = cur_long + cur_short
            gross_after = new_long + new_short
            net_before = cur_long - cur_short
            net_after = new_long - new_short
            return (
                new_long <= cur_long
                and new_short <= cur_short
                and gross_after < gross_before
                and abs(net_after) <= abs(net_before)
            )

        held_long, held_short = self._held_qty_evidence_unlocked(iid)
        if side_norm == "SELL":
            if held_short != 0:
                return False
            if 0 < qty_int <= held_long:
                return True
            # store / 成本账本都没有的底仓（大QMT 持仓不进 NT）由柜台直销快照兜底；
            # 柜台是「能卖多少」的权威，读不到就按不可证明处理（安全侧）。
            return 0 < qty_int <= self._broker_snapshot_qty_unlocked(iid)
        return held_long == 0 and 0 < qty_int <= held_short

    def _held_qty_evidence_unlocked(self, instrument_id: str) -> tuple[int, int]:
        """汇总本标的可证明的 ``(多头, 空头)`` 持仓量，调用前必须持有 ``self._lock``。

        取前两处证据的最大值（任一处能证明持仓即可用于降险判定）：
        ``PositionStore``（NT 镜像，P08 唯一持仓视图）与 ``PositionCostLedger``
        （本平台成交的成本队列，重启后仍可自持久化恢复）。柜台直销快照
        （``_broker_snapshot_qty_unlocked``）在两者都不足以证明时由调用方兜底查询。
        任一源读取异常只降低可证明量，不影响其余源，也不伪造持仓。
        """
        held_long = 0
        held_short = 0
        try:
            snap = self._store.get(instrument_id)
        except Exception as exc:
            snap = None
            self._logger.debug("NEG 降险判定: PositionStore 读取失败(忽略该源): %s", exc)
        if snap is not None:
            try:
                net_qty = int(Decimal(str(snap.net_quantity)))
            except (TypeError, ValueError, ArithmeticError):
                net_qty = 0
            if net_qty > 0:
                held_long = net_qty
            elif net_qty < 0:
                held_short = -net_qty
        try:
            with self._ledger.lock:
                long_items = list(self._ledger.long.get(instrument_id, ()))
                short_items = list(self._ledger.short.get(instrument_id, ()))
            held_long = max(held_long, sum(int(q) for _, q in long_items))
            held_short = max(held_short, sum(int(q) for _, q in short_items))
        except Exception as exc:
            self._logger.debug("NEG 降险判定: 成本账本读取失败(忽略该源): %s", exc)
        return held_long, held_short

    def _broker_snapshot_qty_unlocked(self, instrument_id: str) -> int:
        """柜台直销持仓快照的**持仓数量**（MiniQMT 持仓可能不进 NT / PositionStore）。

        只作**兜底证据**：store 与成本账本都证明不了底仓时，柜台快照是「持有多少」
        的权威读口（``_live_pa_position_rows`` 同源，Web 持仓表即读它）。这里证明的
        是「可减仓的持仓量」而非「当前可卖量」—— T+1 可卖约束由柜台终裁，守卫只
        判断方向是否降险。读取失败 / 无该标的 / 多账户无法证明归属 → 0（不可证明，
        按非降险处理）。
        """
        row: Any = None
        try:
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            pa = PortfolioAccess.get_instance()
            # 快照槽只按标的保存、不带账户维度：多账户引擎下无法证明归属，不采信
            # （单账户 / 未登记账户键时照常兜底）。
            if len(pa._engine_account_keys) > 1:
                self._logger.debug("NEG 降险判定: 多账户引擎下柜台快照无法证明归属，不采信")
                return 0
            row = pa.get_position_snapshot().get(instrument_id)
        except Exception as exc:
            # 读失败 = 不可证明，不等于「确认无仓」；下方按非降险处理。
            self._logger.debug("NEG 降险判定: 柜台持仓快照读取失败(忽略该源): %s", exc)
        if not isinstance(row, dict):
            return 0
        qty = 0
        try:
            qty = int(row.get("qty") or 0)
        except (TypeError, ValueError) as exc:
            self._logger.debug("NEG 降险判定: 柜台快照数量非法(按不可证明处理): %s", exc)
            qty = 0
        return qty if qty > 0 else 0

    def _check_can_trade_locked(
        self,
        instrument_id: str,
        side: str,
        qty: Any,
        price: Any,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        *,
        force_open: bool = False,
    ) -> tuple[bool, str]:
        """净敞口前向校验核心逻辑（调用前必须持有 self._lock）.

        A-04 提取：从 check_can_trade 中提取纯检查逻辑.
        §11 多账户:``account_id`` 为下单账户,期货逐单增量取**本账户**账本(见
        :meth:`_ledger_qty_unlocked`).
        ``force_open``:见 :meth:`check`(期货投影按强制开仓终态;A 股分支不读)。
        """
        if not self.enabled:
            return True, "NetExposureGuard 已禁用"

        try:
            self._sync_positions_from_nt()
        except Exception as _e:
            self._logger.warning("S-15: _sync_positions_from_nt 异常（继续用本地快照）: %s", _e)

        # NEG 自跑 ledger↔store 周期对账(替代 DailyLoss 代管;节流 + 自管门控,
        # 默认关闭单测无噪声)。store 已刷新,此处对账最新。
        self._cross_check_store_unlocked()

        # 2026-12-09 现场（600000.SH 多头 500 股「平仓」被
        # 「风控已触发: 最大回撤 11.0% > 10.0%」拒绝）：最大回撤 / 净敞口 / 总敞口
        # 硬限制要拦的是**新增敞口**。若 breach latch 对所有方向一视同仁，一旦触发就
        # 再也平不掉仓 —— 风险敞口被锁死，用户只能看着亏损扩大。降险单（平仓/减仓）
        # 只会减少敞口，**永远放行**（EPG「降险绝不误拒」/ SEG SELL 放行 /
        # FFG reduce_only 同款纪律）。判据 fail-safe：无法证明减仓即 False，走原拦截。
        reduce_only = False
        try:
            reduce_only = self._is_risk_reducing_order_unlocked(
                instrument_id, side, qty, account_id, force_open=force_open
            )
        except Exception as _e:
            self._logger.warning(
                "NEG 降险判定异常，按非降险处理（安全侧）: inst=%s side=%s qty=%s err=%s",
                instrument_id,
                side,
                qty,
                _e,
            )
        if reduce_only:
            # 常态降险单（止损/减仓）不刷日志；只有「硬限制已触发仍放行」才是需要
            # 运维可见的风险决策，留 WARNING + 守卫审计。
            if self._breached:
                self._logger.warning(
                    "NEG 降险单放行（平仓/减仓不受已触发硬限制拦截）: inst=%s side=%s qty=%s "
                    "breach_reason=%s",
                    instrument_id,
                    side,
                    qty,
                    self._breach_reason,
                )
                self._audit(
                    "REDUCE_ONLY_ALLOWED",
                    {
                        "instrument_id": str(instrument_id),
                        "side": str(side),
                        "qty": qty,
                        "breach_reason": self._breach_reason,
                    },
                )
            else:
                self._logger.debug(
                    "NEG 降险单放行: inst=%s side=%s qty=%s", instrument_id, side, qty
                )
            return True, "降险/平仓单放行（风险缩减，不受已触发硬限制拦截）"

        if self._breached:
            return False, f"风控已触发: {self._breach_reason}"

        # 动态审计 D6b 修复：NAV 非有限值（NaN/inf）时回撤检查基准不可用 → fail-closed。
        # _lazy_init_equity_if_needed 检测到非有限 NAV 时置 _nav_nonfinite=True。
        # 与 _breached 不同：nav 恢复有限并成功注入后自动清位（非永久 latch）。
        if self._nav_nonfinite:
            return False, (
                "NAV 非有限值（NaN/inf），回撤检查基准不可用，fail-closed 拒单。"
                "请检查 PortfolioAccess.get_total_equity 及持仓行情源"
            )

        price_for_calc: Any
        if price is not None and price != Decimal(0):
            price_for_calc = price
        else:
            fallback = _get_market_data_view().get_price_or_none(instrument_id)
            price_for_calc = fallback if fallback and fallback != Decimal(0) else Decimal(0)
        if not isinstance(price_for_calc, Decimal):
            price_for_calc = Decimal(str(price_for_calc))

        snap = self._store.get(instrument_id)
        current_qty = Decimal(str(snap.net_quantity)) if snap is not None else Decimal(0)
        delta_qty = Decimal(str(qty))
        after_qty = current_qty + delta_qty if side.upper() == "BUY" else current_qty - delta_qty

        # §11 B 块:本单引起的净/总敞口增量.期货走「乘数 + 多空账本模拟开平」
        # (BUY 先平空头余开多、SELL 先平多头余开空,对齐 CtpPositionLedger.plan_offsets
        # 「先平反向」);A 股保持 net_qty 口径不变(净/总增量与改造前逐字一致).
        is_fut = bool(self._futures_ledgers) and is_futures(instrument_id)
        if is_fut:
            # 订单 instrument_id 是**全 NT id**(rb2510.SHFE;is_futures 命中即含期货 venue).
            iid_str = str(instrument_id)
            # 全 id 查行情 / 乘数;裸账本读经 _ledger_qty_unlocked 退裸 symbol(Blocker1).
            market_iid = self._resolve_market_iid_unlocked(iid_str)
            if market_iid is None:
                # 解析不到全 id(理论上全 id 入参不会到这,纯防御)→ fail-closed 拒单.
                return False, (
                    f"期货合约无法解析为全 NT id,fail-closed 拒单 (instrument_id={instrument_id})"
                )
            mult = self._futures_multiplier_unlocked(market_iid)
            if mult is None:
                # §11 G0(#436):期货乘数取不到 fail-closed 拒单,绝不按 1.0 放行
                # (乘数=1.0 会把 IF/IC 敞口低估数百倍,放过真实超限单).
                return False, (
                    f"期货合约乘数不可用,fail-closed 拒单 (instrument_id={instrument_id})"
                )
            cur_long, cur_short = self._ledger_qty_unlocked(iid_str, account_id)
            q = int(qty)
            # 「先平反向、余开仓」多空投影:复用 G0 唯一权威 project_position_after(与
            # EnginePositionGuard 单标的 gross 上限同源,authority_sources #1 禁同语义双实现)。
            # INT-4 补全:force_open(reverse 反手开腿)按真实 Open 终态投影,不误判平仓。
            new_long, new_short = project_position_after(
                cur_long, cur_short, is_buy=side.upper() == "BUY", qty=q, force_open=force_open
            )
            net_delta_unit = Decimal(str(((new_long - new_short) - (cur_long - cur_short)) * mult))
            gross_delta_unit = Decimal(
                str(((new_long + new_short) - (cur_long + cur_short)) * mult)
            )
        else:
            net_delta_unit = after_qty - current_qty
            gross_delta_unit = abs(after_qty) - abs(current_qty)

        try:
            net_before = self._compute_net_exposure_unlocked()
        except Exception as e:
            self._logger.warning(
                "净敞口计算异常 (instrument=%s)，拒绝交易（安全侧）: %s",
                instrument_id,
                e,
            )
            return False, f"净敞口计算异常，无法校验敞口限制: {e}"

        if price_for_calc > 0:
            net_after = net_before + price_for_calc * net_delta_unit
            if abs(net_after) > self._max_net_exposure:
                return False, (f"净头寸敞口超限: {abs(net_after)} > {self._max_net_exposure}")
        else:
            self._logger.warning(
                "价格数据不可用 (instrument_id=%s price_for_calc=%s)，拒绝交易以保护敞口限制",
                instrument_id,
                price_for_calc,
            )
            return False, (f"价格不可用，无法校验敞口限制 (instrument_id={instrument_id})")

        try:
            gross_before = self._compute_gross_exposure_unlocked()
        except Exception as e:
            self._logger.warning(
                "总敞口计算异常 (instrument=%s)，拒绝交易（安全侧）: %s",
                instrument_id,
                e,
            )
            return False, f"总敞口计算异常，无法校验敞口限制: {e}"

        if price_for_calc > 0:
            gross_delta = price_for_calc * gross_delta_unit
            gross_after = gross_before + gross_delta
            if gross_after > self._max_gross_exposure:
                return False, (f"总敞口超限: {gross_after} > {self._max_gross_exposure}")
        else:
            self._logger.warning(
                "价格数据不可用 (instrument_id=%s price_for_calc=%s)，拒绝交易以保护敞口限制",
                instrument_id,
                price_for_calc,
            )
            return False, (f"价格不可用，无法校验敞口限制 (instrument_id={instrument_id})")

        try:
            unrealized = self._compute_unrealized_pnl_unlocked()
        except Exception as e:
            self._logger.warning(
                "未实现盈亏计算异常 (instrument=%s)，拒绝交易（安全侧）: %s",
                instrument_id,
                e,
            )
            return False, f"未实现盈亏计算异常，无法校验回撤限制: {e}"

        equity = self._initial_equity + self._realized_pnl + unrealized
        local_peak = self._peak_equity
        effective_peak = max(equity, local_peak)

        # audit 2026-08-15（D 组预审 D-3）：initial_equity 未就绪的有界宽限期 ——
        # 已实现/未实现盈利不等于资金基准；基准缺失独立计时。宽限期内放行
        # （NAVActor 2s 周期自愈）；超时 fail-closed（对齐 _nav_nonfinite）。
        if self._initial_equity <= 0:
            grace_ok, grace_reason = self._check_initial_equity_grace()
            if not grace_ok:
                return False, grace_reason

        if effective_peak > 0:
            drawdown_ratio = float((effective_peak - equity) / effective_peak)
            if drawdown_ratio * 100 > self._max_drawdown_pct:
                return False, (
                    f"最大回撤超限: {drawdown_ratio * 100:.1f}% > {self._max_drawdown_pct}%"
                )
            if self._max_drawdown_abs > 0 and (effective_peak - equity) > self._max_drawdown_abs:
                return False, (
                    f"最大回撤(绝对)超限: {effective_peak - equity} > {self._max_drawdown_abs}"
                )

        # 行业集中度是 A 股现货概念(sector_map 仅含 A 股);期货标的无 GICS 行业,
        # 跳过本子检查(委托 SectorExposureGuard 的口径不变,A 股路径零影响).
        if self._max_sector_pct > 0 and equity > 0 and price_for_calc > 0 and not is_fut:
            try:
                from my_trader_pkg.risk.sector_exposure_guard import get_sector_exposure_guard

                seg = get_sector_exposure_guard()
                order_value = float(price_for_calc) * (
                    float(abs(after_qty)) - float(abs(current_qty))
                )
                sector_ok = True
                if order_value > 0:
                    sector_ok = seg.check_can_open(
                        instrument_id,
                        order_value,
                        total_value=float(equity),
                    )
            except Exception as _e:
                # S-AUDIT-NEG（2026-05-30 幻觉审计 #2）：行业集中度子检查异常不再
                # 静默吞噬。旧 `except Exception: pass` → `return True,"通过"` 是
                # fail-open，且会在 check_can_open 命中违规、但 _get_sector 构造告警
                # 信息抛错时漏掉真实违规。风控子检查异常一律 fail-closed。
                self._logger.warning(
                    "行业集中度子检查异常，fail-closed 拒单 (instrument_id=%s): %s",
                    instrument_id,
                    _e,
                    exc_info=True,
                )
                return False, f"行业集中度子检查异常，安全拒单: {type(_e).__name__}"

            if not sector_ok:
                # 仅告警信息用 _get_sector；构造失败也绝不能把违规变成放行。
                try:
                    sector = _get_sector(instrument_id)
                except Exception:
                    sector = instrument_id
                return False, (
                    f"行业集中度超限(下单后): {sector} 超过上限 (委托 SectorExposureGuard 拦截)"
                )

        return True, "通过"

    def check_can_trade(
        self,
        instrument_id: str,
        side: str,
        qty: int,
        price: Decimal | None = None,
        *,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
    ) -> tuple[bool, str]:
        """净敞口前向校验（向后兼容接口）.

        A-04 重构：核心逻辑委托 _check_can_trade_locked.
        推荐新代码使用 ``check()`` + GuardResult 代替.
        §11 多账户:``account_id`` 为下单账户(缺省默认键,A 股 / 旧调用与改造前等价).
        """
        # N-4: 锁外补注入 _initial_equity (check_can_trade 兼容接口路径).
        self._lazy_init_equity_if_needed()
        with self._lock:
            return self._check_can_trade_locked(instrument_id, side, qty, price, account_id)

    def check_all_limits(self) -> None:
        if not self.enabled:
            return

        # C-01: 自愈式补注入 _initial_equity. wire_multi_account_guards 时
        # 柜台账户回调可能尚未触发 (NAV=0), 此时同步注入失败; NAVActor 后续
        # 推送资金快照后, 本检查周期内会自动补齐基准 → 回撤硬限制重新生效.
        self._lazy_init_equity_if_needed()

        self._sync_positions_from_nt()
        alert_payload = None
        should_trigger_stop = False
        with self._lock:
            if self._breached:
                return

            # 动态审计 D7 独立审计补漏：NAV 非有限值时回撤检查基准不可用 → 跳过本轮
            # breach 评估（不触发误 breach，也不静默放行）。_lazy_init_equity_if_needed
            # 已在锁外置 _nav_nonfinite=True。check_all_limits 已由 run_hft_engine 30s
            # 周期循环接线（D-2，#3354；DOC-DG-404 勘误：「死接线」注释已过时）。
            if self._nav_nonfinite:
                self._logger.warning(
                    "check_all_limits: NAV 非有限值，回撤检查基准不可用，跳过本轮 breach 评估"
                )
                return

            unrealized = self._compute_unrealized_pnl_unlocked()
            equity = self._initial_equity + self._realized_pnl + unrealized
            self._peak_equity = max(self._peak_equity, equity)

            breach_reason = ""

            if self._peak_equity > 0:
                dd_pct = float((self._peak_equity - equity) / self._peak_equity) * 100
                if dd_pct > self._max_drawdown_pct:
                    breach_reason = f"最大回撤 {dd_pct:.1f}% > {self._max_drawdown_pct}%"
            if (
                not breach_reason
                and self._max_drawdown_abs > 0
                and self._peak_equity - equity > self._max_drawdown_abs
            ):
                breach_reason = f"绝对回撤 {self._peak_equity - equity} > {self._max_drawdown_abs}"
            if not breach_reason:
                net_exp = self._exposure_degradable_unlocked("net")
                if abs(net_exp) > self._max_net_exposure:
                    breach_reason = f"净敞口 {abs(net_exp)} > {self._max_net_exposure}"
            # 审计 2026-09-13 (MS-A-03): 周期评估补齐总敞口维 —— 旧实现只查 net,
            # 持仓价格漂移推高 gross（期货 / 对冲仓 long≈short 时 net≈0 尤甚，
            # 见 _compute_gross_exposure_unlocked docstring 的 P0 定性）不会置 breach、
            # 不触发急停；而 gross 硬限此前只在单前校验（_check_can_trade_locked）
            # 消费 —— 单前校验拦得住"下单导致的越限"，拦不住"价格漂移导致的越限"。
            # 口径与单前校验同源：同一 _max_gross_exposure / 同一计算函数。
            if not breach_reason:
                gross_exp = self._exposure_degradable_unlocked("gross")
                if gross_exp > self._max_gross_exposure:
                    breach_reason = f"总敞口 {gross_exp} > {self._max_gross_exposure}"

            if breach_reason:
                self._breached = True
                self._breach_reason = breach_reason
                alert_payload = {
                    "level": "critical",
                    "category": "risk",
                    "title": "组合风控硬限制触发",
                    "message": breach_reason,
                    "peak_equity": str(self._peak_equity),
                    "current_equity": str(equity),
                    "drawdown_pct": (dd_pct if self._peak_equity > 0 else 0.0),
                    "timestamp": clock.wall_sec(),
                }
                should_trigger_stop = True
                self._logger.critical("NetExposureGuard 硬限制触发: %s", breach_reason)

        if alert_payload is not None and self._alert_cb is not None:
            try:
                self._alert_cb(alert_payload)
            except Exception:
                self._logger.exception("发布敞口告警失败")
        if should_trigger_stop and self._emergency_stop_cb is not None:
            try:
                self._emergency_stop_cb()
            except Exception:
                self._logger.exception("紧急停止回调失败")

    def reset(self) -> None:
        """手动重置净敞口守卫（仅用于测试或人工干预）.

        R-02 修复 (2026-06-11): 生产环境门控。
        当 MT_LIVE_TRADING_ALLOW=1 时，reset() 需要额外设置
        MT_GUARD_RESET_ALLOWED=1 才能执行，防止误操作绕过已触发的风控拦截。
        """
        from my_trader_pkg.env_utils import env_bool, env_truthy_strict_one

        # 实盘判定严格 "1"（audit/#275 M-03/M-04；drift 审计 CD-4 20260915 收编）
        if env_truthy_strict_one("MT_LIVE_TRADING_ALLOW") and not env_bool(
            "MT_GUARD_RESET_ALLOWED", False
        ):
            self._logger.error(
                "NetExposureGuard.reset() 在生产环境被拒绝: "
                "需设置 MT_GUARD_RESET_ALLOWED=1 才能重置风控守卫"
            )
            self._audit("RESET_BLOCKED", {"reason": "production_guard_gate"})
            return
        with self._lock:
            self._breached = False
            self._breach_reason = ""
            self._peak_equity = Decimal(0)
            self._initial_equity = Decimal(0)
            # BUG-DG-401（2026-08-17 D 组三轮审计）：NAV 缺失宽限 latch 一并清零，
            # 否则人工 reset 后 (now - 打点) 已远超宽限期 → 下次 check 立即 fail-closed
            # 拒单，违背「reset 后重新给 300s 宽限」的设计意图。
            self._nav_missing_since_ns = None
            # BUG-DG-402 追修（PR #3549 审计）：无价告警节流状态一并清零——与
            # BUG-DG-401 同类的 latch 泄漏，防 reset 后旧打点继续压制告警 60s。
            self._missing_price_log_ts.clear()
            self._logger.info("NetExposureGuard 已手动重置")

    # ── 快照接口（R8 工程债三项设计稿 §1，wiring 的 get_state/set_state 对） ──

    def get_state(self) -> dict[str, Any]:
        """捕获 runtime 收紧后的限额与熔断标志（JSON-able）.

        状态面（设计稿 §1.2）：runtime 收紧后的 ``_max_net/gross_exposure``
        （``_initial_*`` 为复位基线不入快照——注入会破坏热更新上界校验的
        棘轮语义）+ 熔断标志/原因（重启即恢复 latch，免下一次 check 前的
        无保护窗口）。仓位本体不入（PositionStore 权威）。
        """
        with self._lock:
            return {
                "schema": "net_exposure_guard.v1",
                "max_net_exposure": str(self._max_net_exposure),
                "max_gross_exposure": str(self._max_gross_exposure),
                "breached": self._breached,
                "breach_reason": self._breach_reason,
            }

    def set_state(self, data: dict[str, Any]) -> None:
        """恢复快照。限额值经与热更新同口径校验（正值/有限/≤初始值 10 倍）.

        快照损坏 → ValueError（wiring 按「其余守卫恢复失败=告警降级」分级，
        设计稿 §1.5c）；上界拒绝走 warning + 保留现值（与 ``_on_*_changed``
        同语义：拒绝而非崩溃）。
        """
        if not isinstance(data, dict):
            raise ValueError(f"NetExposureGuard.set_state 快照非 dict: {data!r}")
        try:
            net = Decimal(str(data["max_net_exposure"]))
            gross = Decimal(str(data["max_gross_exposure"]))
        except Exception as e:
            raise ValueError(f"NetExposureGuard.set_state 限额反序列化失败: {e}") from e
        # J3-B2 F-03（2026-09-28）：限额超上界只拒绝**限额字段**，熔断 latch 照常
        # 恢复 —— 原实现整函数早退，若重启前已熔断且限额恰超界，重启后 breached
        # 丢失 ⇒ 下一个 30s 周期前存在无保护窗口。限额成对保留现值（防半套应用）。
        limits_rejected = False
        for name, candidate, initial in (
            ("max_net_exposure", net, self._initial_max_net_exposure),
            ("max_gross_exposure", gross, self._initial_max_gross_exposure),
        ):
            if not candidate.is_finite() or candidate <= 0:
                raise ValueError(f"NetExposureGuard.set_state 拒绝非正/非有限 {name}={candidate}")
            if initial > 0 and candidate > initial * Decimal(10):
                self._logger.warning(
                    "NetExposureGuard.set_state: %s=%s 超过初始值 %s 的 10 倍，"
                    "拒绝恢复该限额（保留现值，防静默禁用守卫；熔断 latch 不受影响）",
                    name,
                    candidate,
                    initial,
                )
                limits_rejected = True
        with self._lock:
            if not limits_rejected:
                self._max_net_exposure = net
                self._max_gross_exposure = gross
            self._breached = bool(data.get("breached", False))
            self._breach_reason = str(data.get("breach_reason", ""))
        self._logger.info(
            "NetExposureGuard.set_state: max_net=%s max_gross=%s breached=%s limits_rejected=%s",
            net,
            gross,
            self._breached,
            limits_rejected,
        )

    def set_emergency_stop_cb(self, cb: Callable[[], object] | None) -> None:
        with self._lock:
            self._emergency_stop_cb = cb
        self._logger.info("NetExposureGuard.emergency_stop_cb 已设置: %s", "on" if cb else "off")

    def set_alert_cb(self, cb: Callable[[dict], None] | None) -> None:
        with self._lock:
            self._alert_cb = cb

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            unrealized = self._compute_unrealized_pnl_unlocked()
            equity = self._initial_equity + self._realized_pnl + unrealized
            sector_pcts = self._compute_sector_exposures_unlocked(
                equity if equity > 0 else Decimal(1)
            )
            return {
                "enabled": self._enabled,
                "breached": self._breached,
                "breach_reason": self._breach_reason,
                "net_exposure": float(self._exposure_degradable_unlocked("net")),
                "gross_exposure": float(self._exposure_degradable_unlocked("gross")),
                "realized_pnl": float(self._realized_pnl),
                "unrealized_pnl": float(unrealized),
                "current_equity": float(equity),
                "peak_equity": float(self._peak_equity),
                "drawdown_pct": (
                    float((self._peak_equity - equity) / self._peak_equity) * 100
                    if self._peak_equity > 0
                    else 0.0
                ),
                "sector_exposures": sector_pcts,
                "limits": {
                    "max_net_exposure": float(self._max_net_exposure),
                    "max_gross_exposure": float(self._max_gross_exposure),
                    "max_drawdown_pct": self._max_drawdown_pct,
                    "max_drawdown_abs": float(self._max_drawdown_abs),
                    "max_sector_pct": self._max_sector_pct,
                },
            }

    def _on_enabled_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        if isinstance(new_value, bool):
            val = new_value
        elif isinstance(new_value, str):
            val = new_value.strip().lower() in ("1", "true", "yes", "on")
        else:
            val = bool(new_value)
        with self._lock:
            self._enabled = val
        self._logger.info("NetExposureGuard: enabled 运行时更新为 %s", val)

    def _on_net_exposure_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            candidate = Decimal(str(new_value))
        except Exception:
            self._logger.warning(
                "NetExposureGuard: runtime 配置 max_net_exposure 无效: %s", new_value
            )
            return
        # is_finite() 先判:NaN/Inf 短路 —— 既挡 Infinity 静默禁用守卫(>initial*10 上界
        # 之外的一致性防护),又避免 Decimal('NaN') 求 <=0 抛 InvalidOperation 逃逸出回调
        # (与 DailyLossGuard._on_max_daily_loss_changed 同口径)。
        if not candidate.is_finite() or candidate <= 0:
            self._logger.warning(
                "NetExposureGuard: 拒绝将 max_net_exposure 设为非正/非有限值 %s (当前=%s)，"
                "此操作会拒绝所有交易",
                candidate,
                self._max_net_exposure,
            )
            return
        # K-P0-1 修复: 极大值等效于禁用守卫，增加上界校验
        _MAX_EXPOSURE_MULTIPLIER = Decimal(10)
        if candidate > self._initial_max_net_exposure * _MAX_EXPOSURE_MULTIPLIER:
            self._logger.warning(
                "net_exposure 热更新值 %s 超过初始值 %s 的 %s 倍，拒绝更新（防止静默禁用守卫）",
                candidate,
                self._initial_max_net_exposure,
                _MAX_EXPOSURE_MULTIPLIER,
            )
            return
        with self._lock:
            self._max_net_exposure = candidate
        self._logger.info("NetExposureGuard: max_net_exposure 运行时更新为 %s", candidate)

    def _on_gross_exposure_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            candidate = Decimal(str(new_value))
        except Exception:
            self._logger.warning(
                "NetExposureGuard: runtime 配置 max_gross_exposure 无效: %s", new_value
            )
            return
        # is_finite() 先判:NaN/Inf 短路(与 max_net_exposure 同口径,防 InvalidOperation 逃逸)。
        if not candidate.is_finite() or candidate <= 0:
            self._logger.warning(
                "NetExposureGuard: 拒绝将 max_gross_exposure 设为非正/非有限值 %s (当前=%s)，"
                "此操作会拒绝所有交易",
                candidate,
                self._max_gross_exposure,
            )
            return
        # K-P0-1 修复: 极大值等效于禁用守卫，增加上界校验
        _MAX_EXPOSURE_MULTIPLIER = Decimal(10)
        if candidate > self._initial_max_gross_exposure * _MAX_EXPOSURE_MULTIPLIER:
            self._logger.warning(
                "gross_exposure 热更新值 %s 超过初始值 %s 的 %s 倍，拒绝更新（防止静默禁用守卫）",
                candidate,
                self._initial_max_gross_exposure,
                _MAX_EXPOSURE_MULTIPLIER,
            )
            return
        with self._lock:
            self._max_gross_exposure = candidate
        self._logger.info("NetExposureGuard: max_gross_exposure 运行时更新为 %s", candidate)

    def _on_drawdown_pct_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            val = float(new_value)
        except (ValueError, TypeError):
            self._logger.warning(
                "NetExposureGuard: runtime 配置 max_drawdown_pct 无效: %s", new_value
            )
            return
        if not math.isfinite(val) or val <= 0 or val > 100:
            self._logger.warning(
                "NetExposureGuard: 拒绝将 max_drawdown_pct 设为超范围值 %.1f%% (应在 0~100)，"
                "0 或负值会令任何回撤触发 breach",
                val,
            )
            return
        with self._lock:
            self._max_drawdown_pct = val
        self._logger.info("NetExposureGuard: max_drawdown_pct 运行时更新为 %.1f%%", val)

    def _on_drawdown_abs_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            candidate = Decimal(str(new_value))
        except Exception:
            self._logger.warning(
                "NetExposureGuard: runtime 配置 max_drawdown_abs 无效: %s", new_value
            )
            return
        if not candidate.is_finite() or candidate < 0:
            self._logger.warning(
                "NetExposureGuard: 拒绝将 max_drawdown_abs 设为负值 %s (当前=%s)",
                candidate,
                self._max_drawdown_abs,
            )
            return
        with self._lock:
            self._max_drawdown_abs = candidate
        self._logger.info("NetExposureGuard: max_drawdown_abs 运行时更新为 %s", candidate)

    def _on_sector_pct_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            val = float(new_value)
        except (ValueError, TypeError):
            self._logger.warning(
                "NetExposureGuard: runtime 配置 max_sector_pct 无效: %s", new_value
            )
            return
        if not math.isfinite(val) or val <= 0:
            self._logger.warning(
                "NetExposureGuard: 拒绝将 max_sector_pct 设为非正值 %.1f%% (当前=%.1f%%)，"
                "此操作会静默禁用行业集中度检查",
                val,
                self._max_sector_pct,
            )
            return
        with self._lock:
            self._max_sector_pct = val
        self._logger.info("NetExposureGuard: max_sector_pct 运行时更新为 %.1f%%", val)


from my_trader_pkg.common.singleton import threadsafe_lazy

# 持有已构造的全局单例引用, 供 reset_net_exposure_guard_for_test 就地清理.
# 不用 threadsafe_lazy_with_shutdown 的 swap 式 reset —— swap 会让下次 get
# 重新构造 NEG, 每次构造都向 ConfigManager 订阅 6 个回调 (见 __init__ 末尾),
# 跨成百上千测试累积 → 订阅泄漏; 且 _store / _ledger 引用会漂移.
_neg_singleton_holder: dict[str, NetExposureGuard] = {}


def _build_raw_net_exposure_guard() -> NetExposureGuard:
    inst = NetExposureGuard()
    _neg_singleton_holder["instance"] = inst
    return inst


_raw_get_net_exposure_guard = threadsafe_lazy(_build_raw_net_exposure_guard)


def reset_net_exposure_guard_for_test() -> None:
    """测试辅助: 若全局 NEG 已构造, 就地清空跨测试会泄漏的累积状态.

    根因 (C-01 自动注入 followup, PR #278): ``_lazy_init_equity_if_needed``
    在 ``check_all_limits`` 热路径会把 ``PortfolioAccess`` 的 NAV 自动注入
    ``_initial_equity``. 测试环境里 ``PortfolioAccess`` 的 NAV 可能被某个
    测试 wire 成极小值 (实测 2.0), 注入到全局单例后无 teardown → 泄漏到后续
    依赖 ``get_net_exposure_guard()`` 的下单测试, 使 equity 极小 → 任何委托
    被 ``SectorExposureGuard`` 判超行业集中度 (order_value/(equity+order_value)
    ≈ 100% > 30%) 而误拒. 全量顺序下表现为 16 个 send_order 测试预存失败,
    单独跑各受害文件却全绿.

    设计约束: 仅清测试态, **不构造** 尚未存在的单例 (避免在 mock 上下文里
    意外固化), **不 swap** 单例 (避免 ConfigManager 订阅泄漏 / 引用漂移),
    与 ``MarketDataView.reset_for_test`` 同思路.
    """
    g = _neg_singleton_holder.get("instance")
    if g is None:
        return
    with g._lock:
        g._initial_equity = Decimal(0)
        g._realized_pnl = Decimal(0)
        g._peak_equity = Decimal(0)
        g._breached = False
        g._breach_reason = ""
        # 动态审计 D7 独立审计补漏：清 _nav_nonfinite 标志，防 NaN nav 测试泄漏到
        # 后续使用全局单例的测试致意外 fail-closed 拒单（flaky test）。
        g._nav_nonfinite = False
        # §11 B 块接线:CTP exec client _connect 会把实时账本注入全局单例
        # (set_futures_position_ledger).测试若不还原,会泄漏到后续依赖
        # get_net_exposure_guard() 的测试(期货敞口口径漂移 / 引用悬挂).一并清回未注入态.
        # §11 多账户:_futures_ledger 已改为 account_id → ledger 注册表,清空整张表.
        g._futures_ledgers = {}
        g._instrument_cache = None
        g._bare_to_full = {}
        # 自管账本状态:复位回未装配态,避免某测试 enable 后泄漏到后续依赖
        # get_net_exposure_guard() 的测试(意外写 DB / 跑对账)。
        g._self_managed_ledger = False
        g._ledger_snapshot_seq = 0
        g._last_flushed_ledger_seq = 0
        g._last_cross_check_ns = 0
        # BUG-DG-401：宽限 latch 同步清零，防上一个测试的打点泄漏到后续测试
        # （宽限立即耗尽 → 意外 fail-closed 拒单 flaky）。
        g._nav_missing_since_ns = None
        # BUG-DG-402 追修：无价告警节流状态同步清零（同类跨测试污染面）。
        g._missing_price_log_ts = {}


def get_net_exposure_guard() -> NetExposureGuard:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    guard = getattr(ctx, "net_exposure_guard", None) if ctx is not None else None
    if guard is not None:
        return guard
    return _raw_get_net_exposure_guard()
