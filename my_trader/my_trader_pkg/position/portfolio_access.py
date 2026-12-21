"""统一的组合持仓查询接口.

NT Portfolio 为风控/交易侧唯一权威仓位源，所有模块通过此接口查询仓位，
而非直接访问 NT Portfolio 对象.

设计原则
--------
- **单入口**: 所有仓位查询统一经过 ``PortfolioAccess``
- **延迟绑定**: ``set_portfolio_ref()`` 注入 portfolio 引用（构造时不要求 NT 已就绪）
- **多账户就绪**: 接口预留 account_id 参数，多账户迁移仅需改此模块
- **PositionStore 优先**: 查询优先读 ``PositionStore`` 内存镜像, 避免 NT Portfolio
  锁竞争（P99 < 1µs vs NT ~5-20µs）
- **展示/交易双通道**: 展示数据走 PA 直销快照（不依赖 NT），交易风控走 NT Portfolio

架构收敛 D-06 / P08:
  ``PositionStore`` (``position_source_of_truth.py``) 为持仓唯一权威缓存.
  NT Portfolio 是唯一权威写入方, PositionStore 为其高性能只读镜像.
  本模块所有查询方法统一委托 PositionStore, NT Portfolio 仅作为 fallback.

R3-5 (2026-06-23) 展示通道快照: xtquant 通道的展示持仓（总权益/持仓数/浮动盈亏/
持仓股列表）经 ``update_position_snapshot()`` / ``get_position_snapshot()`` 直接
写入 PA, 绕过 NT Pipeline（不依赖 NT Cache 的 instrument 注册）; 华鑫/CTP 通道不写
此缓存, Dashboard 回退 ``get_all_positions()`` → NT Portfolio 路径.

D-26 收敛 (2026-05-09) 资金余额统一缓存: 原 5 个模块 (execution_cond /
execution_algo / execution_reporter / nav_actor / funds_transfer) 各自直查
``FundQueryProvider.query_fund_balance()`` 无缓存, 频繁打柜台. 本模块以
``get_cash_balance()`` / ``get_fund_balance()`` + TTL 缓存（默认 1s, 由
``MT_PORTFOLIO_FUND_BALANCE_CACHE_TTL`` 覆盖）收敛为单一资金视图; NAVActor 仍是定时刷新方,
经 ``set_fund_balance()`` 推送最新值给 PortfolioAccess（避免 NAVActor 自刷一份、
其他模块再查柜台一份的双源）。
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from decimal import Decimal, InvalidOperation
from typing import Any, TypeVar

from my_trader_pkg.common.singleton import threadsafe_lazy
from my_trader_pkg.common.unknown import Unknown

# 多账户资金槽簇 (register_default_account / _resolve_account_id /
# _warn_if_ambiguous_blind_read / set_fund_balance / get_cached_fund_balance /
# get_fund_balance / is_fund_ready / _read_fund_slot / note_nav_cash_degraded)
# 已于 2026-09-19 拆至 position/portfolio_fund.py (python_large_files 棘轮清偿)。
# re-export _FundSlot / _DEFAULT_ACCOUNT_KEY + 继承 FundSlotMixin, 既有
# ``from my_trader_pkg.position.portfolio_access import _FundSlot`` 及
# ``pa.get_fund_balance()`` 等调用路径零行为变更 (日志器名亦沿用本模块名)。
from my_trader_pkg.position.portfolio_fund import (
    _DEFAULT_ACCOUNT_KEY,
    _FundSlot,
    FundSlotMixin,
)
from my_trader_pkg.position.portfolio_snapshot import PositionSnapshotMixin

logger = logging.getLogger(__name__)

_PositionObservation = TypeVar("_PositionObservation")

# J3-09 (J3 初筛 2026-09-22): _safe_net_qty 兜底告警节流 —— NT Position 属性
# 改名重演 #768 时该函数会在遍历持仓的循环里逐条命中, 不节流会刷屏; 60s 一条
# 足够定位（类型名进日志），修复后自然停。
_SAFE_QTY_WARN_INTERVAL_SEC = 60.0
_safe_qty_warn_ts: float = 0.0


def _safe_net_qty(pos: object, *, strict: bool = False) -> int:
    """安全提取仓位净量，兼容 NT Position / Decimal / mock 对象.

    审计修复(GLM-5.1 #768/#769, P2): NT Position 无 ``net_qty`` 属性(有
    ``signed_qty``)。原实现 ``getattr(pos, "net_qty", pos)`` 对真实 NT Position
    会返回 Position 本身 → ``int(Position)`` 抛 TypeError → 静默返回 0，导致
    ``get_all_positions`` / ``get_net_positions_raw`` 把所有持仓误报为 0。
    修复为纯加法式: 原逻辑(自定义对象的 net_qty / Decimal 等标量)失败后,
    再尝试 NT Position 的真实属性 signed_qty，对原有可用路径零回归.

    strict=True 用于承重查询：解析失败抛异常，由单标查询转 Unknown，批次拒绝发布。
    默认保留旧展示调用的告警零值契约。

    J3-09 (2026-09-22): 兜底 return 0 原为零告警 —— 调用方全部按 int 数值
    消费（聚合/求和），返回 None 会沿途炸 TypeError，故维持 0 但必须节流
    WARNING 可见（持仓误报 0 是 NAV/风控静默失真，NT 再改属性名不能重演
    #768 那样无声通过）。
    """
    if strict and isinstance(pos, bool):
        raise ValueError("布尔值不能作为持仓数量")
    try:
        raw: Any = getattr(pos, "net_qty", pos)
        if strict and isinstance(raw, bool):
            raise ValueError("布尔值不能作为持仓数量")
        quantity = int(raw)
        if strict and Decimal(str(raw)) != quantity:
            raise ValueError("非整股/整合约数量不能截断为有效持仓")
        return quantity
    except (TypeError, ValueError, OverflowError, InvalidOperation):
        logger.debug("net_qty 读取失败，继续尝试 signed_qty: %r", pos, exc_info=True)
        pass
    try:
        raw = getattr(pos, "signed_qty")  # noqa: B009
        if strict and isinstance(raw, bool):
            raise ValueError("布尔值不能作为持仓数量")
        quantity = int(raw)
        if strict and Decimal(str(raw)) != quantity:
            raise ValueError("非整股/整合约数量不能截断为有效持仓")
        return quantity
    except (AttributeError, TypeError, ValueError, OverflowError, InvalidOperation) as exc:
        if strict:
            raise ValueError(f"无法读取 {type(pos).__name__} 的有效持仓数量") from exc
        global _safe_qty_warn_ts
        now = time.monotonic()
        if now - _safe_qty_warn_ts >= _SAFE_QTY_WARN_INTERVAL_SEC:
            _safe_qty_warn_ts = now
            logger.warning(
                "PortfolioAccess._safe_net_qty: 无法从 %s 提取净仓 "
                "(net_qty/signed_qty 均不可用), 按 0 处理 —— 持仓将被误报为 0, "
                "疑似 NT Position 属性改名 (#768 同型), 请核对",
                type(pos).__name__,
            )
        return 0


def _net_positions_of(portfolio: object) -> Any:
    """软探测 NT Portfolio 的内部多账户视图 ``_net_positions``.

    NT 1.227.0 起该字段不存在 (Cython ``__slots__``) ⇒ 恒返回 ``None``, 调用方
    据此 fallback 到 cache 路径 (见 :meth:`PortfolioAccess.get_all_positions_multi_account`
    的 Note)。**两处调用点共用本函数**: 同语义探测只留一处实现 (对齐
    ``authority_sources.md``), 也避免私有 ``getattr`` 计数散落各调用点。
    """
    return getattr(portfolio, "_net_positions", None)


def _cache_of(portfolio: object) -> Any:
    """软探测 NT Portfolio 的 cache 引用 (``cache`` 优先, ``_cache`` 兜底).

    Cython cdef 属性不入实例 ``__dict__``; 三处调用点共用 (单一权威,
    2026-09-15 审计 A1)。
    """
    for attr in ("cache", "_cache"):
        try:
            value = getattr(portfolio, attr)
        except AttributeError:
            value = None
        if value is not None:
            return value
    return None


class PortfolioAccess(FundSlotMixin, PositionSnapshotMixin):
    """统一的组合持仓查询接口.

    线程安全.单例模式，所有 guard/actor 共享同一实例.

    所有查询优先走 PositionStore (position_source_of_truth.py),
    仅在 PositionStore 不可用时回退 NT Portfolio.

    R3-5 xtquant 直销持仓快照簇 (update_position_snapshot /
    get_position_snapshot / get_sellable_qty) 拆分至
    ``position.portfolio_snapshot.PositionSnapshotMixin`` (2026-09-15,
    python_large_files 棘轮清偿), 本类经 Mixin 继承保持原 API 不变.
    R3-4 / D-26 资金槽簇 (register_default_account / _resolve_account_id /
    _warn_if_ambiguous_blind_read / set_fund_balance / get_cached_fund_balance /
    get_fund_balance / is_fund_ready / _read_fund_slot / note_nav_cash_degraded)
    拆分至 ``position.portfolio_fund.FundSlotMixin`` (2026-09-19,
    python_large_files 棘轮清偿), 本类经 Mixin 继承保持原 API 不变.

    Usage::

        pa = PortfolioAccess.get_instance()
        pa.set_portfolio_ref(lambda: node.portfolio)  # NT Trader 无公共 portfolio 属性
        qty = pa.get_position("600000.SH")
        all_pos = pa.get_all_positions()
    """

    def __init__(self) -> None:
        self._position_binding_lock = threading.RLock()
        self._position_binding_generation = 0
        self._position_snapshot_ready: Callable[[], bool] | None = None
        self._portfolio_ref: Callable[[], object | None] = lambda: None
        # R3-D6 修复 (audit round3 2026-06-17): NT 1.227.0 Portfolio 不再暴露
        # cache/_cache 属性 (Cython __slots__), _iter_portfolio_positions 走
        # portfolio.cache 回退路径会拿不到 cache → 返回空 → NAV 漏算持仓市值.
        # 新增 _cache_ref 让调用方 (NAVActor) 直接注入 Actor.cache (与 Portfolio
        # 内部同一个 Cache 实例), 优先用注入的 cache_ref, 回退到 portfolio.cache
        # (老版 NT 兼容).
        self._cache_ref: Callable[[], object | None] = lambda: None
        self._account_id: str = "default"
        # 引擎装配 exec 账户键集合 (2026-09-15 审计 A1): per-account 视图单账户兜底判据。
        self._engine_account_keys: frozenset[str] = frozenset()

        # D-26: 资金余额统一缓存. NAVActor 通过 set_fund_balance() 定时推送,
        # 调用方 (execution_*, funds_transfer) 通过 get_cash_balance / get_fund_balance
        # 读取. _fund_lock 与 _lock 分离, 避免持仓查询热路径与资金查询互相阻塞.
        self._fund_lock = threading.Lock()
        # R3-4 多槽存储: _fund_slots[account_id]=_FundSlot 物理隔离多账户资金.
        self._fund_slots: dict[str, _FundSlot] = {}
        # R3-5 xtquant 直销持仓缓存 (2026-06-23): 展示通道不依赖 NT Portfolio,
        # 由 xtquant _on_position_safe 直推, 用于 dashboard 总权益/持仓数/浮动盈亏.
        self._pos_lock = threading.Lock()
        self._position_slots: dict[str, dict] = {}
        # 旧单槽字段(向后兼容).
        self._fund_balance: Any = None
        self._fund_balance_ts: float = 0.0
        self._last_fund_account: str = ""
        self._fund_account_clobber_count: int = 0
        # DQ-XTA-1: 旧快照拒收计数（时序防护观测）.
        self._fund_rejected_stale_count: int = 0
        # 资金不变式 G3c(2026-09-17 二次修正): get_cash_balance 出现负现金的次数。
        # 供 infra_health / 监控消费。**负现金只留痕、不钳位** —— 钳位会 fail-open，
        # 理由与反例见 get_cash_balance 内注释。
        self._negative_cash_count: int = 0
        # 第三批(2026-09-18): 风险 guard 读现金用于 NAV 口径时**降级**的累计次数。
        # 降级 = ① PA 未就绪 或 ② 取值异常 ⇒ 该 guard 的 NAV 分母/分子**不含现金**。
        # 这是既有的、有意保留的降级语义(偏严: 分母偏小 → 敞口比偏大 → 更易拒单),
        # 但此前**两重静默**(未就绪静默跳过 + 异常 pass/debug) ⇒ 生产上无法知道
        # 某个 guard 的 NAV 口径是否已降级。计数与 note_nav_cash_degraded() 配套,
        # 由 4 个消费方(sector_exposure_guard / compliance_limits×2 /
        # investment_restrictions)统一调用。**不改任何决策语义。**
        self._nav_cash_degraded_count: int = 0
        # BUG-XTA-102: 陈旧缓存回退告警节流表 {slot_key: 上次告警单调秒}.
        self._fund_stale_warn_ts: dict[str, float] = {}
        # R3-4: 主账户解析. 空 account_id 自动解析到主账户槽.
        self._default_account_id: str = ""
        self._default_account_lock = threading.Lock()
        # R3-4F (2026-08-08 通道切换审计): 多真实账户槽并存时 account-盲读的
        # 歧义告警 once 旗标 (按解析槽键去重). 见 _warn_if_ambiguous_blind_read.
        self._blind_read_warned: set[str] = set()
        # R-11 收敛 (2026-05-09): os.environ → ConfigManager (portfolio.fund_balance_cache_ttl).
        from my_trader_pkg.env_utils import env_float

        self._fund_cache_ttl: float = env_float("MT_PORTFOLIO_FUND_BALANCE_CACHE_TTL", 1.0)
        # 两条「降级只告警一次」的 once 旗标: 显式在 __init__ 声明 (原写法用
        # getattr(self, "_x", False) 懒取默认 —— 类自有属性不该走裸 getattr,
        # 既隐状态又计入私有 getattr 债务棘轮).
        self._warned_no_position_api: bool = False
        self._total_equity_mdv_warn: bool = False

    @classmethod
    def get_instance(cls) -> PortfolioAccess:
        try:
            from my_trader_pkg.engine.engine_context import get_engine_context

            ctx = get_engine_context()
            portfolio_access = getattr(ctx, "portfolio_access", None) if ctx is not None else None
            if portfolio_access is not None:
                return portfolio_access
        except Exception:
            logger.debug("engine_context.portfolio_access 取用失败，回落模块级单例", exc_info=True)
            pass
        return _raw_get_portfolio_access()

    @classmethod
    def reset_instance(cls) -> None:
        try:
            from my_trader_pkg.position.position_source_of_truth import reset_position_store

            reset_position_store()
        except Exception:
            logger.debug("重置 position_store 失败，继续重置单例注入状态", exc_info=True)
            pass
        # 2026-05-16: 同时清现有 singleton 上注入的 _portfolio_ref 和资金缓存,
        # 但**不创建新 instance** (避免悬空引用 — 调用方持有的 PortfolioAccess
        # 旧句柄仍有效, 只是状态被重置). 这是修复跨测试残留 mock 导致后续
        # check_all_limits → _sync_positions_from_nt 取空 dict pop stale 标的
        # 的 bug; 同时保持 `orig is again` 单例契约稳定.
        try:
            from my_trader_pkg.env_utils import env_float

            inst = _raw_get_portfolio_access()
            inst.set_portfolio_ref(lambda: None)
            inst.set_cache_ref(lambda: None)
            inst._engine_account_keys = frozenset()
            with inst._fund_lock:
                inst._fund_slots = {}
                inst._fund_balance = None
                inst._fund_balance_ts = 0.0
                inst._last_fund_account = ""
                inst._fund_stale_warn_ts = {}
                # 2026-07-14: 重置 _fund_cache_ttl 到环境默认值 (默认 1.0s).
                # 修复跨测试 TTL 残留: test_coverage_portfolio_access_r8 /
                # test_coverage_tier1_priority_next / test_phase1_position_gap /
                # killers_s6/s7 直接 pa._fund_cache_ttl=0.0 测强制过期路径,
                # 但 reset_instance 漏重置 TTL → 0.0 残留到后续测试 → cache 始终
                # 过期 → get_fund_balance fallback 到默认 MockFundQueryProvider
                # (available_fund=1_000_000.0) → 覆盖 killers 期望的 NaN/Inf
                # fail-closed 0.0. reset 本应恢复初始状态 (含 TTL), 与 __init__
                # 同源读 env; test_fund_cache_ttl_default_one 正断言此契约.
                inst._fund_cache_ttl = env_float("MT_PORTFOLIO_FUND_BALANCE_CACHE_TTL", 1.0)
            with inst._pos_lock:
                inst._position_slots = {}
                inst._fund_account_clobber_count = 0
                inst._fund_rejected_stale_count = 0
            with inst._default_account_lock:
                inst._default_account_id = ""
            # once-only warning 旗标跨测试残留会让后续 killer 看不到日志
            # （如 s10 触发 H-02 后 s11 再断言 caplog 含 H-02 → 空串）
            inst._total_equity_mdv_warn = False
            inst._warned_no_position_api = False
            # R3-4F: 盲读歧义告警 once 旗标一并清零 (同 H-02 的跨测试残留考量)
            inst._blind_read_warned = set()
        except Exception:
            logger.debug("重置单例资金/仓位缓存异常，忽略并结束复位", exc_info=True)
            pass

    def set_portfolio_ref(
        self,
        ref: Callable[[], object | None],
        *,
        snapshot_ready: Callable[[], bool] | None = None,
        cache_ref: Callable[[], object | None] | None = None,
    ) -> None:
        """绑定查询引用；替换式同步另须所属运行体已启动的实时证明。"""
        with self._position_binding_lock:
            self._portfolio_ref = ref
            self._position_snapshot_ready = snapshot_ready
            if cache_ref is not None:
                self._cache_ref = cache_ref
            self._position_binding_generation += 1
        logger.info("PortfolioAccess: portfolio 引用已注入")

    def set_cache_ref(self, ref: Callable[[], object | None]) -> None:
        """注入 NT Cache 引用 (R3-D6 修复).

        NT 1.227.0 Portfolio 不再暴露 cache/_cache 属性, 调用方 (NAVActor)
        需直接注入 Actor.cache (与 Portfolio 内部同一个 Cache 实例).
        未注入时回退到 portfolio.cache/_cache (老版 NT 兼容).
        """
        with self._position_binding_lock:
            self._cache_ref = ref
            self._position_snapshot_ready = None
            self._position_binding_generation += 1
        logger.info("PortfolioAccess: cache 引用已注入")

    def set_engine_account_keys(self, keys: Iterable[str]) -> None:
        """登记引擎装配的 exec 账户键集合 (2026-09-15 审计 A1).

        集合唯一=单账户引擎 (免键形错位滤空平仓面); 多账户严格过滤; 空集合
        维持严格过滤, 不劣于旧行为。
        """
        self._engine_account_keys = frozenset(str(k) for k in (keys or ()))
        logger.info("PortfolioAccess: 引擎账户键已登记 (n=%d)", len(self._engine_account_keys))

    # ─── R3-4: 多账户资金槽 ─── 已迁至 position/portfolio_fund.py 的 FundSlotMixin
    # (2026-09-19 python_large_files 棘轮清偿): register_default_account /
    # _resolve_account_id / _warn_if_ambiguous_blind_read 由基类提供, 本类 API 不变。

    def get_position(self, instrument_id: str) -> int | Unknown:
        """查询单个标的净持仓（股数）—— 三态返回.

        PositionStore 优先, 无该标的时 NT Portfolio fallback。
        确定值 = 任一通道读到(含确认 0 仓); ``Unknown`` = 双通道读取全失败
        (三态语义与消费纪律详见 ``common/unknown.py`` 权威)。
        """
        store_error: Exception | None = None
        try:
            from my_trader_pkg.position.position_source_of_truth import get_position_store

            store = get_position_store()
            snap = store.get(instrument_id)
            if snap is not None:
                return _safe_net_qty(snap.net_quantity, strict=True)
        except Exception as e:  # 三态: 记原因, 不吞
            store_error = e

        portfolio = self._portfolio_ref()
        if portfolio is not None:
            try:
                from nautilus_trader.model import InstrumentId

                iid = InstrumentId.from_str(str(instrument_id))
                pos = portfolio.net_position(iid)  # type: ignore[attr-defined]
                if pos is not None:
                    return _safe_net_qty(pos, strict=True)
                # pos is None(真 NT 恒返回 Decimal, 此形态仅桩/异常对象可达):
                # 不写死 0, 落到下方按 store_error 判定 —— store 也炸 → Unknown
            except Exception as e:
                if store_error is not None:
                    return Unknown(f"store+NT 持仓读取均失败: store={store_error}, nt={e}")
                return Unknown(f"NT 持仓读取失败: {e}")

        if store_error is not None:
            # store 读炸且无 NT 引用可回退 → 未知
            return Unknown(f"PositionStore 读取失败且无 NT 引用: {store_error}")
        # store 确认无该标的快照且无 NT 引用 → 确定无仓
        return 0

    def get_position_fast(self, instrument_id: str) -> int | Unknown:
        """热路径快速查询：等价 ``get_position()``(兼容既有调用方的别名)."""
        return self.get_position(instrument_id)

    def _iter_portfolio_positions(self, portfolio: object) -> Iterator[tuple[str, Any]]:
        """统一兼容层：返回 [(instrument_id_str, position_obj), ...].

        老版 NT 暴露 ``portfolio.net_positions() -> dict[InstrumentId, Position]``；
        NT 1.226.0 起该方法被移除，需要走 ``cache.position_open_ids()``
        ＋ ``cache.position(id)`` 聚合.两条路径按能力选择；读取失败显式抛出，不能发布部分成功的完整快照.

        R3-D6 修复 (2026-06-17): NT 1.227.0 Portfolio 不再暴露 cache/_cache 属性
        (Cython __slots__), 走 portfolio.cache 回退路径会拿不到 cache → 返回空 →
        NAV 漏算持仓市值. 新增 _cache_ref 优先路径: 调用方 (NAVActor) 直接注入
        Actor.cache, _iter_portfolio_positions 优先用注入的 cache_ref.
        """
        net_positions = getattr(portfolio, "net_positions", None)
        if callable(net_positions):
            try:
                for iid, pos in net_positions().items():
                    yield str(iid), pos
                return
            except Exception:
                logger.exception("PortfolioAccess: portfolio.net_positions() 异常")
                raise

        # R3-D6: 优先用注入的 cache_ref (NT 1.227.0 Portfolio 不暴露 cache);
        # mypy: 合并 _cache_of 后为 object | Any, cast 以访问 position_*.
        cache: Any = self._cache_ref() or _cache_of(portfolio)
        if cache is None:
            if not self._warned_no_position_api:
                logger.warning(
                    "PortfolioAccess: NT Portfolio 既无 net_positions() 也无 cache —— "
                    "仓位聚合降级为空字典 (NT API 兼容性问题)"
                )
                self._warned_no_position_api = True
            # M1b-C03 (2026-09-16): 持仓 API 完全不可用（≠"无持仓"）—— 置标记使
            # get_total_equity fail-closed, 防 NAV 按 cash+0 计而漏算全部持仓市值。
            self._position_api_unavailable = True
            raise RuntimeError("NT 持仓快照读取接口不可用")

        try:
            position_ids = cache.position_open_ids()
        except Exception:
            logger.exception("PortfolioAccess: cache.position_open_ids() 异常")
            raise

        agg: dict[str, int] = {}
        for pid in position_ids:
            try:
                pos = cache.position(pid)
                if pos is None:
                    raise ValueError(f"活动持仓 {pid} 缺失")
                iid = str(getattr(pos, "instrument_id", ""))
                if not iid:
                    raise ValueError(f"活动持仓 {pid} 缺少证券标识")
                agg[iid] = agg.get(iid, 0) + _safe_net_qty(pos, strict=True)
            except Exception:
                logger.exception("PortfolioAccess: cache.position(%s) 异常", pid)
                raise

        closed_ids_fn = getattr(cache, "position_closed_ids", None)
        if callable(closed_ids_fn):
            try:
                for pid in closed_ids_fn():
                    try:
                        pos = cache.position(pid)
                        if pos is None:
                            continue
                        iid = str(getattr(pos, "instrument_id", ""))
                        if not iid or iid in agg:
                            continue
                        agg[iid] = 0
                    except Exception:
                        logger.exception("PortfolioAccess: cache.position(closed=%s) 异常", pid)
                        continue
            except Exception:
                logger.exception("PortfolioAccess: cache.position_closed_ids() 异常")

        for iid, qty in agg.items():
            yield iid, qty

    def get_all_positions(self) -> dict[str, int]:
        """查询所有非零仓位 {instrument_id: net_qty}.

        优先从 NT Portfolio 读取; 仅在 NT Portfolio 不可用时
        从 PositionStore 读取.

        Note
        ----
        NT Portfolio 可用但持仓全 0 时必须返回空字典 —— 表示 NT 已确认无持仓,
        不应 fallback 到 PositionStore 返回旧数据残留 (会导致 NAV 估算偏差).
        """
        portfolio = self._portfolio_ref()
        if portfolio is not None:
            result: dict[str, int] = {}
            for iid, pos in self._iter_portfolio_positions(portfolio):
                qty = _safe_net_qty(pos, strict=True)
                if qty != 0:
                    result[iid] = qty
            return result

        try:
            from my_trader_pkg.position.position_source_of_truth import get_position_store

            store = get_position_store()
            net_positions = store.get_net_positions()
            if net_positions:
                return {iid: int(qty) for iid, qty in net_positions.items() if abs(qty) >= 1e-10}
        except Exception:
            logger.exception("PortfolioAccess: 持仓镜像读取失败")
            raise

        return {}

    def get_net_positions_raw(self) -> dict[str, int]:
        """查询所有仓位（含零仓位），用于对账场景.

        直接从 NT Portfolio 读取，不经过 PositionStore.
        这是因为本方法的主要调用方是 ``_sync_positions_from_nt()``，
        其目的是从 NT Portfolio 获取权威数据来同步 PositionStore.
        如果走 PositionStore 会造成循环引用（读自己的输出）.
        """
        portfolio = self._portfolio_ref()
        if portfolio is None:
            return {}
        result: dict[str, int] = {}
        for iid, pos in self._iter_portfolio_positions(portfolio):
            result[iid] = _safe_net_qty(pos, strict=True)
        return result

    def get_all_positions_for_account(self, account_id: str) -> dict[str, int]:
        """查询**指定账户**的非零仓位 (债-15/审计 A1). ①老版 ``_net_positions``;
        ②自持 cache Position 按 ``pos.account_id`` 过滤, 单账户引擎免键形错位;
        ③均不可用 → ``{}`` (宁可少平由人工兜底, 不可超量平)。
        """
        want = str(account_id)
        portfolio = self._portfolio_ref()
        if portfolio is None:
            return {}
        result: dict[str, int] = {}
        net_positions = _net_positions_of(portfolio)
        if net_positions is not None:
            try:
                for iid, account_qty in net_positions.items():
                    if not hasattr(account_qty, "get"):
                        continue
                    qty = account_qty.get(want)
                    if qty is None:
                        continue
                    q = int(qty)
                    if q != 0:
                        result[str(iid)] = q
                return result
            except Exception:
                logger.exception(
                    "PortfolioAccess: get_all_positions_for_account() 异常, 降级 cache 路径"
                )
                result = {}
        # NT 1.227+ 路径: _net_positions 不存在 ⇒ 恒 None。cache 直读 Position
        # 对象 (与 get_net_positions_with_avg 同法; mypy: 同款 cast 注释适用)。
        cache: Any = self._cache_ref() or _cache_of(portfolio)
        if cache is None:
            return result  # ③ cache 不可达 → {} (宁可少平由人工兜底)
        single_account_engine = len(self._engine_account_keys) == 1
        # per-item 容错 (二轮审计 B3): 单条坏读只丢该条, 不整账户回 {} 重现 A1。
        try:
            open_ids = list(cache.position_open_ids())
        except Exception:
            logger.exception("PortfolioAccess: get_all_positions_for_account() 取持仓 id 异常")
            return {}
        for pid in open_ids:
            try:
                pos = cache.position(pid)
                if pos is None:
                    continue
                iid = str(getattr(pos, "instrument_id", "") or "")
                if not iid:
                    continue
                acc = getattr(pos, "account_id", None)
                if not single_account_engine and acc is not None and str(acc) != want:
                    continue
                qty = _safe_net_qty(pos)
                if qty != 0:
                    result[iid] = result.get(iid, 0) + qty
            except Exception:
                logger.exception("PortfolioAccess: per-account 单条持仓读失败 (%r), 跳过", pid)
        return result

    def get_net_positions_with_avg(self) -> dict[str, tuple[int, float]]:
        """NT 权威 ``{iid: (net_qty, avg_px_open)}`` (债-46, 2026-09-14).

        NT 1.231 Portfolio 无公开 net_positions() 且 _iter_portfolio_positions
        的 cache 路径 yield int(均价丢失) → 自持 Position 对象读
        ``avg_px_open``(position.pxd:97 readonly), 同标的多 Position 按
        |qty| 加权聚合。cache 不可达时委托严格数量查询；读取不完整则抛错，不发布部分快照。
        """
        portfolio = self._portfolio_ref()
        if portfolio is None:
            return {}
        # mypy: _cache_ref/_cache_of 合并后为 object | Any, cast 为 Any 以访问
        # position_open_ids/position (零行为变更, 2026-09-15 棘轮清偿顺手修).
        cache: Any = self._cache_ref() or _cache_of(portfolio)
        if cache is None:
            # 债-46 回退: cache 不可达 → 退 raw 数量视图(avg=0 走 store 继承),
            # 绝不因均价不可得而丢数量同步(NTSync 数量契约保持)。
            return {iid: (q, 0.0) for iid, q in self.get_net_positions_raw().items()}
        result = self._read_cached_positions_with_avg(cache)
        if not result:
            return {iid: (q, 0.0) for iid, q in self.get_net_positions_raw().items()}
        return result

    @staticmethod
    def _read_cached_positions_with_avg(cache: Any) -> dict[str, tuple[int, float]]:
        qty_agg: dict[str, int] = {}
        cost_agg: dict[str, float] = {}
        try:
            for pid in cache.position_open_ids():
                pos = cache.position(pid)
                if pos is None:
                    raise ValueError(f"活动持仓 {pid} 缺失")
                iid = str(getattr(pos, "instrument_id", "") or "")
                if not iid:
                    raise ValueError(f"活动持仓 {pid} 缺少证券标识")
                qty = _safe_net_qty(pos, strict=True)
                px = float(getattr(pos, "avg_px_open", 0.0) or 0.0)
                qty_agg[iid] = qty_agg.get(iid, 0) + qty
                cost_agg[iid] = cost_agg.get(iid, 0.0) + px * abs(qty)
        except Exception:
            # 不完整的批次不能提交为完整快照，否则同步会删除未读到的真实持仓。
            logger.exception("PortfolioAccess: 持仓批次读取失败，拒绝发布部分快照")
            raise
        return {
            iid: (q, (cost_agg[iid] / abs(q)) if q != 0 and cost_agg[iid] > 0 else 0.0)
            for iid, q in qty_agg.items()
        }

    def get_complete_net_positions_with_avg(self) -> dict[str, tuple[int, float]] | None:
        """读取可替换Store的完整NT缓存观察，未成熟返回None并保留既有仓位。

        initialized只是NT账户计算位；运行体回调证明kernel启动已经越过
        启动对账/初始化阶段。两者不构成券商实时全量凭证，也不证明重连完成。
        读取前后绑定同一引用代次；已知读取异常继续抛出，不降为空集合。
        """
        return self._read_complete_position_observation(self._read_cached_positions_with_avg)

    def get_complete_position_objects(self) -> list[Any] | None:
        """读取完整展示对象，保留账户/策略/持仓身份；未成熟不是确认空仓。"""

        def read(cache: Any) -> list[Any]:
            positions = list(cache.positions_open())
            for position in positions:
                if position is None or not str(getattr(position, "instrument_id", "") or ""):
                    raise ValueError("完整持仓批次含无效对象")
            return positions

        return self._read_complete_position_observation(read)

    def _read_complete_position_observation(
        self, reader: Callable[[Any], _PositionObservation]
    ) -> _PositionObservation | None:
        """完整读取共用成熟状态及绑定代次检查；已知查询异常继续传播。"""
        with self._position_binding_lock:
            generation = self._position_binding_generation
            portfolio_ref = self._portfolio_ref
            cache_ref = self._cache_ref
            ready = self._position_snapshot_ready
        portfolio = portfolio_ref()
        cache = cache_ref()

        def mature() -> bool:
            try:
                return (
                    portfolio is not None
                    and cache is not None
                    and ready is not None
                    and ready() is True
                    and getattr(portfolio, "initialized", False) is True
                )
            except Exception:
                logger.warning("PortfolioAccess: 持仓同步成熟状态读取失败", exc_info=True)
                return False

        if not mature():
            logger.warning("PortfolioAccess: NT初始化或运行体未就绪，保留当前持仓")
            return None
        result = reader(cache)
        same_observation = mature() and portfolio_ref() is portfolio and cache_ref() is cache
        with self._position_binding_lock:
            same_binding = generation == self._position_binding_generation
        if not same_observation or not same_binding:
            logger.warning("PortfolioAccess: 持仓同步期间引用或成熟状态变化，拒绝发布")
            return None
        return result

    def get_all_positions_multi_account(self) -> dict[str, int]:
        """查询所有非零仓位（多账户聚合）.

        用于 EnginePositionGuard 的 get_all_positions() 场景.

        Note
        ----
        NT 1.227.0 Portfolio 不暴露 ``_net_positions`` 内部字段 (Cython __slots__),
        ``getattr(portfolio, "_net_positions", None)`` 永远返回 None —— 旧实现
        在该分支直接返回空字典, 导致 Web/IPC 持仓展示永远为空.

        修复: ``_net_positions`` 不可用时 fallback 到 ``_iter_portfolio_positions``
        (与 ``get_all_positions`` 一致的 cache 路径), 保证多账户聚合视图可用.
        """
        portfolio = self._portfolio_ref()
        if portfolio is None:
            return {}
        result: dict[str, int] = {}

        # 优先尝试 _net_positions (老版 NT 多账户视图); 不可用则 fallback 到 cache 路径.
        net_positions = _net_positions_of(portfolio)
        if net_positions is not None:
            try:
                for iid, account_qty in net_positions.items():
                    total = int(sum(account_qty.values()))
                    if total != 0:
                        result[str(iid)] = total
                return result
            except Exception:
                logger.exception("PortfolioAccess: get_all_positions_multi_account() 异常")
                # fall through to cache fallback below

        # NT 1.227.0 fallback: 走 _iter_portfolio_positions (cache 路径聚合).
        for iid, pos in self._iter_portfolio_positions(portfolio):
            qty = _safe_net_qty(pos, strict=True)
            if qty != 0:
                result[iid] = qty
        return result

    @property
    def is_ready(self) -> bool:
        portfolio = self._portfolio_ref()
        return portfolio is not None

    # ─── D-26: 资金余额统一缓存 ───────────────────────────────────

    # 槽级读写原语 (set_fund_balance / get_cached_fund_balance / get_fund_balance
    # / is_fund_ready / _read_fund_slot / note_nav_cash_degraded) 已迁至
    # position/portfolio_fund.py 的 FundSlotMixin (2026-09-19 python_large_files
    # 棘轮清偿), 本类经继承保持原 API 不变; 下方保留「资金口径换算与净值合成」。

    def get_cash_balance(self, account_id: str = "") -> float:
        """便捷接口: 返回 ``available_fund + frozen_fund`` 现金口径.

        与 ``NAVActor._refresh_cash_balance_from_provider`` 的取值口径一致 —
        冻结部分虽不可下单使用, 仍属本账户资产, 应纳入 NAV 总资产.

        若 ``get_fund_balance`` 返回 None, 返回 0.0 (调用方应判 ``is_fund_ready``
        决定是否走 fail-closed).
        """
        balance = self.get_fund_balance(account_id)
        if balance is None:
            # R-P1-4 修复: 资金未就绪时记 warning 留痕, 不再静默返回 0.0
            logger.warning("get_cash_balance: 资金未就绪 (balance=None), 返回 0.0")
            return 0.0
        try:
            # P1-21（2026-10-18）：假值默认收敛为「默认 None + ``or 0.0`` 显式兜底」，
            # 缺失/None → 0.0 与历史逐字节等价（NaN/Inf 守卫仍在下方 isfinite 分支）。
            available = float(getattr(balance, "available_fund", None) or 0.0)
            frozen = float(getattr(balance, "frozen_fund", None) or 0.0)
            # A3-RF-1 修复 (audit/glm52-fleet-risk_funds-20260620): 柜台返回 NaN/Inf 时
            # fail-closed 返回 0.0, 不传播 NaN — 否则 SEG/FFG/IR/CL 等 7 个风控调用点
            # 全 fail-open (NaN>threshold=False / NaN<=0=False 跳过检查). ``or 0.0`` 只
            # 过滤 falsy(0/None/""), 不过滤 NaN(truthy)/Inf. 同根于 DLG PR#795 is_finite
            # 修复, 影响调用点: SEG:351 / IR:1136 / CL:271,627. nav_actor:260 已独立
            # 加 isfinite 防御 (NAV 快照展示/持久化路径).
            if not (math.isfinite(available) and math.isfinite(frozen)):
                logger.warning(
                    "[A3-RF-1] get_cash_balance: 资金字段非有限值 (available=%s, frozen=%s), "
                    "返回 0.0 (fail-closed) — 柜台数据损坏, 不应传播 NaN/Inf 到风控",
                    available,
                    frozen,
                )
                return 0.0
            # 资金不变式 G3c(2026-09-17) —— **负现金只留痕, 绝不钳位**。
            #
            # ⚠️ 历史教训(独立盲审 §1.1 推翻首版修法的实测反例, 请勿重蹈):
            # 首版曾把此处写成 ``return max(0.0, available + frozen)``, 自述
            # 「钳到 0 是单调变严」。**这是错的** —— 该返回值在全部真实调用点
            # 都进入「越大越宽松」的量:
            #   - sector_exposure_guard:384 / compliance_limits:316 → 敞口比**分母**
            #     (``positions_mv += cash``);
            #   - compliance_limits:785 / investment_restrictions:1608 → 流动性比率**分子**。
            # 于是钳位 = 把分母/分子抬高 = **放松风控(fail-open)**。实测反例
            # (p=持仓市值1e6, s=板块市值2.8e5, 限0.30):
            #   cash=-100000: tv=900000 敞口比=0.3111 > 0.3 → 拒单
            #   钳到 0     : tv=1000000 敞口比=0.2800 ≤ 0.3 → **放行**(不该放)
            # ⇒ 钳位会**掩盖负现金这一异常信号**, 同时放松敞口/流动性拦截。双重错误。
            #
            # 正确形态 = 「显式化」而非「掩盖」: 保持原值(下游行为与修复前一致,
            # 既不放松也不收紧), 只把静默的负值变成 warning + 计数供监控消费。
            # 这是本仓「风控静默降级 → 显式留痕」族的统一修法(与 G5b 同构)。
            #
            # 前置事实(供未来裁决): A 股**融资/信用账户**的可用资金可以为负,
            # 故「负现金」并非必定是数据异常。本处不改语义正是为了对两种前提都安全 ——
            # 若确认本交付只跑普通现金账户, 才可考虑在**调用侧**(而非本 getter)
            # 做 fail-closed; 若接融资 provider, 下游风控公式本身需按负债口径重审。
            total_cash = available + frozen
            if total_cash < 0.0:
                self._negative_cash_count += 1
                logger.warning(
                    "get_cash_balance: 现金口径为负 (available=%s + frozen=%s = %s, "
                    "第 %d 次)。**不钳位**——钳位会抬高下游敞口比分母/流动性分子"
                    "从而 fail-open(见本函数注释反例)。请核查: ① 柜台是否真实负债"
                    "(融资户) ② 授权/冻结口径是否同步异常 ③ 是否 provider 数据错误。",
                    available,
                    frozen,
                    total_cash,
                    self._negative_cash_count,
                )
            return total_cash
        except (TypeError, ValueError):
            logger.warning("get_cash_balance: 资金字段类型异常, 返回 0.0")
            return 0.0

    # ─── R3-5: xtquant 直销持仓缓存 (2026-06-23) ─────────────────────
    # 本簇 (update_position_snapshot / get_position_snapshot / get_sellable_qty)
    # 已拆分至 position/portfolio_snapshot.py 的 PositionSnapshotMixin
    # (2026-09-15 python_large_files 棘轮清偿), 本类经 Mixin 继承提供同一 API.

    def get_broker_fund_view(self, account_id: str = "") -> tuple[float | None, float, float]:
        """柜台槽 ``(total_fund, available+frozen, slot_ts)``；不穿透 provider。
        2026-12-07（FFG 分母）：大QMT 持仓不进 store/NT 时自算 NAV 只剩现金，柜台
        total_fund 才含市值；采信判据在 ``_resolve_nav_for_ffg``（>NAV、≥现金、槽龄≤阈值）。
        """
        total: float | None = None
        cash = as_of_ts = 0.0
        try:
            slot_key = self._resolve_account_id(account_id)
            with self._fund_lock:
                slot = self._fund_slots.get(slot_key)
            if slot is not None:
                as_of_ts = float(getattr(slot, "ts", 0.0) or 0.0)
                balance = slot.balance
                if balance is not None:
                    try:
                        cash = float(getattr(balance, "available_fund", None) or 0.0) + float(
                            getattr(balance, "frozen_fund", None) or 0.0
                        )
                    except (TypeError, ValueError):
                        cash = 0.0
                    if not math.isfinite(cash):
                        cash = 0.0
                    try:
                        parsed = float(getattr(balance, "total_fund", None) or math.nan)
                    except (TypeError, ValueError):
                        parsed = math.nan
                    total = parsed if math.isfinite(parsed) else None
        except Exception:
            logger.debug("get_broker_fund_view 读数失败，按无柜台总资产处理", exc_info=True)
            total, cash, as_of_ts = None, 0.0, 0.0
        return total, cash, as_of_ts

    def get_total_equity(
        self, account_id: str = "", *, allow_fallback: bool = True
    ) -> float | None:
        """返回组合总净值 = cash + 持仓市值, 资金未就绪返回 None.

        audit/#275 H-02 (2026-05-28): 用于风控守卫 (FatFingerGuard.max_nav_ratio)
        的"单笔订单占净值比例"判定. 旧 ``risk_pipeline._check_ffg`` 不传 nav,
        max_nav_ratio 配置永远不触发.

        语义
        ----
        - ``is_fund_ready=False`` → 返回 ``None``, 调用方应 fail-open + warning
          (不要因 nav 取不到就拒所有单, 让 DLG / EPG / NEG 兜底)
        - 持仓市值 = Σ |net_qty| × MDV price; 取价失败的标的跳过(不抛, 静默忽略)
        - 现金口径与 ``get_cash_balance`` 一致 (available + frozen, **负值原样保留、
          不钳位**). ⚠️ 两边必须保持一致: 独立盲审 §1.3 实测过首版只给
          ``get_cash_balance`` 加 ``max(0.0, ...)`` 的后果 —— 同一 PA 实例下
          ``get_cash_balance`` 返回 0.0 而本方法返回 -100000.0, 该 docstring 即失真。
          更严重的是钳位本身是 fail-open(见 ``get_cash_balance`` 的 G3c 注释与
          盲审报告 §1.1 反例), 故已回滚为「保留负值 + 显式留痕」。
        - ``allow_fallback=False`` (DQ-XTA-4): 资金只读槽内最后已知值, 绝不穿透
          provider 同步 RPC —— 下单热路径专用; 其余消费方保持穿透语义.

        ⚠️ 2026-12-07（审计 P1-2）：本方法**不采信**柜台 ``total_fund``（paper 槽
        total==cash，采信会把 paper 净值退化成现金）；柜台分母只由 FFG 解析点采信。
        """
        if not self.is_fund_ready:
            return None
        # A3-RF-2 修复 (audit/glm52-fleet-risk_funds-20260620): balance 字段非 finite →
        # 返回 None (fail-closed). 不依赖 get_cash_balance 的 0.0 兜底 — NAV 场景需
        # 区分"cash=0"(正常, total_equity=pos_mv) 和"数据损坏"(NaN/Inf, None 让
        # NEG/FFG fail-open + warning, 与 is_fund_ready=False 语义一致). 同根于 DLG
        # PR#795, 影响调用点: NEG:273 / engine_assembly:335 / risk_pipeline:887.
        if allow_fallback:
            _balance = self.get_fund_balance(account_id)
        else:
            _balance = self._read_fund_slot(account_id)
        if _balance is not None:
            _avail = float(getattr(_balance, "available_fund", None) or 0.0)
            _froz = float(getattr(_balance, "frozen_fund", None) or 0.0)
            if not (math.isfinite(_avail) and math.isfinite(_froz)):
                logger.warning(
                    "[A3-RF-2] get_total_equity: 资金字段非有限值 (available=%s, frozen=%s), "
                    "返回 None (fail-closed) — NAV 不可用, 调用方应 fail-open + warning",
                    _avail,
                    _froz,
                )
                return None
            # BUG-XTA-104 (XTA round1 审计 2026-08-19): 就地取 cash，不再经
            # get_cash_balance 二次调用 —— 后者内部重调 get_fund_balance，半死
            # provider 下首次穿透超时（不写槽）后第二次必再穿透，FFG 下单热路径
            # （事件循环协程内）最坏 6s → 3s。口径一致（available + frozen）。
            cash = _avail + _froz
        else:
            # 与 get_cash_balance 的 None 分支等价（0.0）：is_fund_ready=True 但槽
            # 过期且 provider 不可用 —— total_equity 退化为 pos_mv 侧的语义不变。
            cash = 0.0
        try:
            from my_trader_pkg.market.market_data_view import get_market_data_view as _get_mdv

            mdv = _get_mdv()
        except Exception as exc:
            mdv = None
            if not self._total_equity_mdv_warn:
                self._total_equity_mdv_warn = True
                logger.warning(
                    "[H-02] PortfolioAccess.get_total_equity: MDV 不可用 (%s), "
                    "持仓市值无法计入, 仅返回 cash — FFG.max_nav_ratio 可能误拒",
                    exc,
                )

        # M1b-C03 (2026-09-16): 持仓 API 不可用时不得按 0 计持仓市值（与资金侧
        # fail-closed 对齐）—— NAV 失真会污染 FFG.max_nav_ratio 等消费方。
        self._position_api_unavailable = False
        _all_positions: dict[str, int] = {}
        try:
            _all_positions = self.get_all_positions()
        except Exception:
            logger.exception("get_total_equity: 持仓快照不完整，净值保持未知")
            self._position_api_unavailable = True
        if getattr(self, "_position_api_unavailable", False):
            logger.warning(
                "get_total_equity: 持仓 API 不可用（NT Portfolio 无 net_positions/cache），"
                "返回 None (fail-closed) —— NAV 不可用，调用方应 fail-open + warning"
            )
            return None
        pos_mv = 0.0
        missing_price_count = 0
        for iid, qty in _all_positions.items():
            if mdv is None:
                continue
            try:
                price = mdv.get_price_or_none(iid)
            except Exception:
                price = None
            if price is None:
                missing_price_count += 1  # 审计修复(GLM-5.1): 记录缺失行情的持仓数
                continue
            try:
                pos_mv += abs(float(qty)) * float(price)
            except (TypeError, ValueError):
                logger.debug("持仓市值计算失败，跳过该标的: %r", iid, exc_info=True)
                continue
        # 审计修复(GLM-5.1): 有持仓行情缺失时输出 WARNING, 避免风控基于不完整净值误判
        if missing_price_count > 0:
            logger.warning(
                "[H-03] PortfolioAccess.get_total_equity: %d 个持仓标的无行情, "
                "其市值未计入总净值(当前 %.2f), 风控守卫(max_nav_ratio 等)可能误判",
                missing_price_count,
                float(cash) + pos_mv,
            )
        return float(cash) + pos_mv


_raw_get_portfolio_access = threadsafe_lazy(PortfolioAccess)


def reset_portfolio_access_for_test() -> None:
    """测试隔离: 断开全局 PortfolioAccess 的 NAV 注入源 (portfolio_ref + 资金缓存).

    根因: ``NetExposureGuard._lazy_init_equity_if_needed`` (check_all_limits 热路径)
    会读 ``PortfolioAccess.get_total_equity()`` 注入 ``NEG._initial_equity`` (N-1 修复:
    用 total_equity=现金+持仓市值, 非 get_cash_balance). 测试里
    某用例 ``set_fund_balance`` / ``set_portfolio_ref`` 注入极小 NAV (实测 2.0) 后无
    teardown, 残留 NAV 会被后续 ``check_all_limits`` (含遗留风控定时器异步触发) 反复
    注入全局 NEG, 污染下单测试 (16 个 send_order 预存失败).

    比 ``reset_instance()`` 轻: **不** swap PositionStore (那会让 NEG._store 引用漂移
    且每测试重建持仓存储), 只清 NAV 源 —— ``_fund_balance=None`` 使 ``is_fund_ready``
    返回 False, ``_lazy_init_equity_if_needed`` 提前返回, 不再注入.
    """
    inst = _raw_get_portfolio_access()
    inst.set_portfolio_ref(lambda: None)
    inst.set_cache_ref(lambda: None)
    inst._engine_account_keys = frozenset()
    with inst._fund_lock:
        inst._fund_slots = {}
        inst._fund_balance = None
        inst._fund_balance_ts = 0.0
        inst._last_fund_account = ""
        inst._fund_account_clobber_count = 0
        inst._fund_rejected_stale_count = 0
    # 持仓快照槽同属测试隔离面（2026-10-27 宽域乱序对拍）：此前只清资金面，
    # ``_position_slots`` 跨测试累积（dashboard_fund 断言 position_count==1 实测
    # 收到 1+3 泄漏）；字母序全量恰好无前置写入者而恒绿，乱序下必中。同实例
    # 原位清空——不 swap PositionStore，不触碰 NEG._store 引用，符合上文约束。
    with inst._pos_lock:
        inst._position_slots = {}


__all__ = ["PortfolioAccess"]
