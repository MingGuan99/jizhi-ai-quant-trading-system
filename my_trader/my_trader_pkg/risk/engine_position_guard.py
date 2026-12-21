"""Engine 级仓位硬限制守卫.

NT Portfolio 为唯一权威仓位源.本 guard 不维护独立仓位状态，
仅做两件事：
1. 从 NT Portfolio 查询仓位 → 执行硬上限校验（check_can_open）
2. 跟踪今日买入量 → A 股 T+1 卖出限制（check_can_sell_t_plus_1）

设计原则
--------
- **NT 为唯一权威源**：仓位不重复维护，check_can_open 直接从 NT 查询
- **T+1 辅助数据**：today_buy_qty 是 NT 不提供的衍生数据，本地维护 + SQLite 持久化
- **强制执行**：在 _submit_order 中校验，超限直接 generate_order_rejected
- **跨策略**：跟踪 Engine 级总仓位（所有策略共享同一限制）

与现有风控的关系
----------------
  Layer 1 — 价格保护           : execution.py _validate_order_price()
  Layer 1.5 — 仓位硬限制       : 本模块（Engine 级，强制；NT 权威仓位）
  Layer 2 — 日内亏损硬限制     : daily_loss_guard.py（Engine 级，强制）
  Layer 2.5 — 仓位/亏损追踪    : 由本模块与 daily_loss_guard 承担（分层权威文档 =
                                 risk/__init__.py docstring, R8 G2 沉积岩清理）
  Layer 3 — 熔断器             : circuit_breaker.py（订单失败率）

与 NT RiskEngine net-long 的边界（2026-08-23 SPEC 落地）
--------------------------------------------------------
NT RiskEngine 内置 ``_check_orders_risk_for_account`` 的 net-long oversell 检查只做
「简单净仓」判断（当前净持仓 < 0 即拒卖），无 A 股 T+1 今昨仓语义。本 guard 的
裸卖空 / 可卖量检查是更强的 A 股语义，二者**非「同语义、双实现」**：
- 裸卖空 / 可卖量维度以本 guard 为单一权威（T+1 今日买入不可卖 + 在途卖单预扣）；
- NT net-long 仅作引擎级兜底，不重复实现 T+1 语义。

P03 收敛 (2026-05-07): 继承 AbstractGuard，复用 _lock / _cfg / _logger / _audit.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.abstract_guard import AbstractGuard
from my_trader_pkg.common.guard_result import GuardResult
from my_trader_pkg.common.tz_utils import cn_trading_day
from my_trader_pkg.common.unknown import Unknown, display, is_unknown

_DEFAULT_MAX_POSITION = 0

#: §11 A 残留修复:期货账本注册的默认账户键(单账户 / 未显式传 account_id 时落此键,
#: 与 ``NetExposureGuard._DEFAULT_FUTURES_ACCOUNT`` 同值,保持两 guard 多账户口径一致)。
_DEFAULT_FUTURES_ACCOUNT = "__default__"


class LedgerReadError(RuntimeError):
    """债-10 (2026-09-14): 期货账本读取失败 —— 「未知」≠「无持仓」.

    旧实现把读异常按 ``(0,0)`` 当无持仓: 下单账户真实存量整账户丢失 →
    越限加仓单被当首次开仓放行(漏拦, 违 pool_write_retract_guard §0
    「失败≠空结论」)。抛本异常由 :meth:`_check_can_open_locked` 捕获后
    对增仓单 fail-closed、降险单放行(降险绝不误拒不推翻)。
    """


def _is_repo_instrument(instrument_id: Any) -> bool:
    """惰性委托 ``a_share_market_rules.is_repo_instrument`` 判定国债逆回购。

    G4-1 (执行域审计 2026-09-15)：与期货判定同款纪律 —— 禁止在 guard 内自判
    品种编码段（对齐 authority_sources.md「禁止同语义、双实现」），复用唯一权威。
    注: 判定失败按非逆回购(保守, 不豁免=更严); except 内不直接 return 空字面量
    (fail_open_returns 棘轮口径), 先赋值后返回。
    """
    is_repo = False
    try:
        from my_trader_pkg.adapters.common.a_share_market_rules import (
            is_repo_instrument,
        )

        is_repo = is_repo_instrument(str(instrument_id))
    except Exception as _e:
        import logging

        logging.getLogger(__name__).debug("逆回购判定委托失败, 按非逆回购(保守=不豁免)处理: %s", _e)
    return is_repo


def _is_futures(instrument_id: Any) -> bool:
    """惰性委托 §11 G0 横切 helper ``is_futures`` 判定期货标的。

    期货 T+0 当日可平,SELL 侧可卖量**不扣**"今日买入"(T+1);是否期货必须复用 G0
    唯一权威 helper ``adapters.common.futures_helpers.is_futures``,**禁止在 guard 内
    自判 venue**(对齐 ``authority_sources.md`` #1「禁止同语义、双实现」)。

    **惰性 import**:避免 guard(``python/`` 根层)顶层硬依赖 ctp adapter —— 模块首次
    导入后被缓存,后续调用开销可忽略。**fail-safe**:helper 不可用(ctp adapter 缺失
    等)时返回 ``False``,即按 A 股(T+1 生效)处理 —— 风控偏严不偏松,绝不因 helper
    故障误放当日平仓。``is_futures`` 本身对任意入参(``None`` / 字符串 / NT 对象)全
    防御、不抛异常,故仅需守卫 import。
    """
    try:
        from my_trader_pkg.adapters.common.futures_helpers import is_futures
    except Exception:  # pragma: no cover —— ctp adapter 不可用时退回 A 股语义(偏严)
        return False
    return is_futures(instrument_id)


class EnginePositionGuard(AbstractGuard):
    """Engine 级仓位硬限制.

    NT Portfolio 为唯一权威仓位源，check_can_open 每次从 NT 查询.
    today_buy_qty 本地维护 + SQLite 持久化，供 T+1 检查使用.
    """

    _guard_name: str = "engine_position"
    _CROSS_CHECK_INTERVAL_SEC: float = 10.0

    def __init__(self, account_id: str = "default") -> None:
        super().__init__()
        self._persist_failed: bool = False
        self._last_persist_error: str = ""
        self._account_id = account_id
        self._today_buy_qty: dict[str, int] = defaultdict(int)
        self._trade_date: date = cn_trading_day()
        self._pending_buy_qty: dict[str, dict[str, tuple[int, float]]] = defaultdict(dict)
        # S-001 修复 (2026-05-20): SELL 侧在途预扣, 对称 _pending_buy_qty.
        # 消除"首笔卖单未成交前(NT 持仓未下降)发第二笔, 两笔按相同持仓通过
        # 校验"的本地超卖窗口.
        self._pending_sell_qty: dict[str, dict[str, tuple[int, float]]] = defaultdict(dict)
        self._RESERVE_TTL_SEC = 60.0
        # P1H-013: 已被柜台 ACCEPTED 接受（在交易所挂单）的活动单 order_id 集合。
        # 活动单的在途预扣**不应**被 _RESERVE_TTL_SEC 兜底过期（只在订单到达终态时由
        # release / on_trade 全成交弹出）；TTL 仅用于清理"从未被柜台接受"的泄漏预扣
        # （如 pipeline 后续 guard 拒单后未释放的预扣）。否则活动限价单挂单超 60s 后，
        # 同标的下一笔订单进入 _check_can_open_locked 即把活动预扣 TTL 误清 → pending
        # 少算 → 单标的仓位硬限制被穿透 2x（SELL 侧对称致超卖）。
        self._active_order_ids: set[str] = set()
        self._last_cross_check_sec: float = 0.0
        # BUG-XTA-108: 柜台 can_use 交叉告警去重状态 (inst, local, cp)。
        self._can_use_warn_state: tuple[str, int, int] | None = None
        # 资金不变式 G5b(2026-09-17): _cross_check_today_buy 异常累计次数。
        # 该函数承载 D-08 交叉验证 + BUG-XTA-108 口径告警(注: 它**并非"纯观测"** ——
        # 详情见该函数 except 内的措辞修正),异常被吞时这段观测整段失效;
        # 原实现只 debug 留痕 → 生产不可见。此处计数供 infra_health / 监控消费,
        # 与 warning 日志配套(升日志级别 + 计数,**不动放行决策**)。
        self._cross_check_error_count: int = 0
        # EPG-01 修复: DB 恢复失败标记, 用于 _sellable_after_pending_locked 中
        # 采取 fail-closed 策略 (将全部持仓视为今日买入, sellable=0)
        self._db_restore_failed: bool = False
        # 恢复失败后写回的新成交仅为增量，重读成功也不能证明旧日内买量完整。
        self._today_buy_restore_dirty: bool = False

        self._max_positions: dict[str, int] = {}
        self._default_max_position = self._cfg.get_int(
            "risk.engine_position.max_position", _DEFAULT_MAX_POSITION
        )
        # 审计修复 (GLM-5.1 #790 BUG-005 / K-P0-1 对齐): 记录初始上限作为热更新上界基准，
        # 防止热更新棘轮式逐步把守卫放大到形同禁用(与 DailyLossGuard/NetExposureGuard 同口径)。
        self._initial_default_max_position: int = self._default_max_position
        self._nt_portfolio_ref: Callable[[], object | None] = lambda: None
        # BUG-DG-101 追修（2026-08-17 PR #3549 审计）：NT cache 引用由
        # set_nt_portfolio_ref 落储于此，供 _order_still_alive_in_cache 查订单
        # 在途态（慢 ACCEPT 时序窗续期）。原实现未存 → 续期分支生产死接线。
        self._cache_ref: Callable[[], object | None] | None = None
        # §11 A 残留修复:期货多空真值账本(决策 X 唯一权威 = CtpPositionLedger,与 NEG 同源)。
        # 注入后**期货**单标的上限改按账本 gross(|long|+|short|,跨账户聚合)而非 NT net ——
        # NT 对锁仓 long+short 折叠成 net(long−short),对冲场景 net≈0 会让 net 口径误拒锁仓平腿
        # (详见 set_futures_position_ledger / _check_can_open_locked)。account_id → ledger 注册表
        # (镜像 NEG._futures_ledgers 多账户范式);A 股 / 未注入 → 空 dict,逐字走原 net 口径。
        self._futures_ledgers: dict[str, Any] = {}

        from my_trader_pkg.configs import scan_env_prefix  # C-19 修复：使用 configs 权威源

        for inst, v in scan_env_prefix("MT_RISK_ENGINE_MAX_POSITION_").items():
            try:
                limit = int(v)
            except ValueError:
                # 第三批(2026-09-18): 原为 `except ValueError: pass`(零留痕) ——
                # 运维写了无效 env 时**静默忽略**, 该标的回退 default 上限, 而他
                # 以为覆盖已生效 ⇒ **方向偏松**。升 warning, 语义不变(仍忽略该项)。
                self._logger.warning(
                    "EPG 环境覆盖 MT_RISK_ENGINE_MAX_POSITION_%s 的值 %r 无法解析为整数 → "
                    "忽略该覆盖, 该标的将使用 default 上限(%s)。请修正该环境变量。",
                    inst,
                    v,
                    self._default_max_position,
                )
                continue
            if limit > 0:
                self._max_positions[inst] = limit
            else:
                # 非正值同样被丢弃 —— 原先静默, 现留痕(<=0 的覆盖无意义, 但运维
                # 可能本意是"禁止开仓", 必须让他知道该项未生效)。
                self._logger.warning(
                    "EPG 环境覆盖 MT_RISK_ENGINE_MAX_POSITION_%s 的值 %d 非正 → "
                    "忽略该覆盖, 该标的将使用 default 上限(%s)。",
                    inst,
                    limit,
                    self._default_max_position,
                )

        from my_trader_pkg.engine.persistence import get_pool

        self._pool = get_pool()
        self._restore_from_db()

        overrides = ", ".join(f"{k}={v}" for k, v in self._max_positions.items())
        self._logger.info(
            "EnginePositionGuard 已就绪 | account_id=%s default_max=%d overrides={%s} pool=shared",
            self._account_id,
            self._default_max_position,
            overrides or "无",
        )

        self._cfg.subscribe("risk.engine_position.max_position", self._on_max_position_changed)

        # MM-01 配置可见性 (lhb/EPG 执行方案 SPEC 2026-09-14 §2.2 修点A): 每实例
        # 构造一次 —— 未配置/半配置 (默认 0 + 按标的覆盖) 的逐单限仓状态不再静默
        # (risk.per_instrument.* 与执行点键分离的错配形态在日志可见)。
        try:
            from my_trader_pkg.risk.hx_risk_engine_config import engine_cap_visibility

            vis = engine_cap_visibility(self._cfg)
            if vis is not None:
                level, msg = vis
                (self._logger.warning if level == "WARNING" else self._logger.info)(msg)
        except Exception:
            # 可见性 best-effort, 永不阻塞守卫构造; 失败留痕非静默。
            # 第三批(2026-09-18): 原为 debug —— 注释自称「留痕非静默」, 但 debug 在
            # 生产日志级别下**不可见**, 与注释不符。升 warning(构造期仅执行一次,
            # 不会刷屏)。
            self._logger.warning("EPG 配置可见性取数失败, 跳过", exc_info=True)

    @property
    def account_id(self) -> str:
        return self._account_id

    @contextmanager
    def _get_db_conn(self) -> Iterator[Any]:
        """上下文管理器: 获取DB连接, 退出时自动归还到连接池.

        退出时自动执行 conn.commit() 确保未提交的写操作落盘,
        再归还连接池. commit 异常被静默忽略, 避免掩盖业务异常.
        """
        conn = self._pool.get()
        try:
            yield conn
        finally:
            try:
                conn.commit()
            except Exception as e:
                logger = __import__("logging").getLogger(__name__)
                logger.exception(
                    "T+1 买入量持久化失败 (磁盘满/DB损坏): %s — 重启后 T+1 限制可能被绕过",
                    e,
                )
                self._persist_failed = True
                self._last_persist_error = str(e)
            self._pool.release()

    def _restore_from_db(self) -> None:
        with self._lock:
            try:
                with self._get_db_conn() as conn:
                    today = cn_trading_day().isoformat()
                    incomplete = conn.execute(
                        "SELECT 1 FROM engine_today_buy_incomplete WHERE trade_date = ?", (today,)
                    ).fetchone()
                    if incomplete is not None:
                        self._today_buy_restore_dirty = True
                        self._db_restore_failed = True
                    rows = conn.execute(
                        "SELECT instrument_id, today_buy_qty, trade_date FROM engine_today_buy"
                    ).fetchall()
                    restored = {}
                    for inst, qty, trade_date_str in rows:
                        if trade_date_str == today:
                            if not isinstance(qty, int) or qty < 0:
                                raise ValueError(f"非法今日买入量: {inst}={qty!r}")
                            restored[inst] = qty
                if not self._today_buy_restore_dirty:
                    self._today_buy_qty.clear()
                    self._today_buy_qty.update(restored)
                    self._db_restore_failed = False
                self._logger.info(
                    "EnginePositionGuard 从 DB 读取 %d 个标的今日买入记录，恢复完整=%s",
                    len(restored),
                    not self._db_restore_failed,
                )
            except Exception as e:
                self._logger.warning("EnginePositionGuard DB 恢复失败: %s", e)
                self._db_restore_failed = True

    def _persist_today_buy(self, instrument_id: str, today_buy_qty: int) -> None:
        # 所有写入入口统一保护：SELL 零值和交叉钳制也不能覆盖未知历史后洗白。
        if self._db_restore_failed:
            self._today_buy_restore_dirty = True
        try:
            with self._get_db_conn() as conn:
                today = cn_trading_day().isoformat()
                now = clock.wall_sec()
                conn.execute("SAVEPOINT epg_today_buy")
                try:
                    if self._today_buy_restore_dirty:
                        conn.execute(
                            "INSERT OR IGNORE INTO engine_today_buy_incomplete (trade_date) VALUES (?)",
                            (today,),
                        )
                    conn.execute(
                        "INSERT OR REPLACE INTO engine_today_buy "
                        "(instrument_id, today_buy_qty, trade_date, updated_at) "
                        "VALUES (?, ?, ?, ?)",
                        (instrument_id, today_buy_qty, today, now),
                    )
                    conn.execute("RELEASE SAVEPOINT epg_today_buy")
                except Exception:
                    conn.execute("ROLLBACK TO SAVEPOINT epg_today_buy")
                    conn.execute("RELEASE SAVEPOINT epg_today_buy")
                    raise
                conn.commit()
        except Exception as e:
            # audit 2026-08-15（D 组预审 D-13）：落盘失败告警升级 critical ——
            # 盘中 INSERT 失败 + 重启 = 该标的今日买入量被低估（T+1 预检洗白）。
            # 交易所 T+1 强制兜底，但告警必须可见（旧 warning 易被日志洪流淹没）。
            self._logger.critical(
                "EnginePositionGuard DB 持久化失败 (%s): %s —— 盘中重启将低估该标的"
                "今日买入量(T+1 洗白风险), 请检查磁盘/DB",
                instrument_id,
                e,
            )

    def get_max_position(self, instrument_id: str) -> int:
        return self._max_positions.get(instrument_id, self._default_max_position)

    def max_position_semantics(self, instrument_id: str) -> str:
        """0 上限的语义判定 (M1a-C01 修点B, lhb/EPG 执行方案 SPEC 2026-09-14 §2.2).

        risk_pipeline 的 BUY 短路只对「0=不限」语义成立:
        - ``unlimited``: A 股现货 0=不限 (PR#463 有意设计) → 短路 allow 合法;
        - ``reject``: 期货 0=拒增仓 → 短路即守卫失效, 必须走完整 EPG 检查;
        - ``capped``: 上限 >0 (语义无关, 调用方照常走完整检查)。
        期货判定复用 G0 唯一权威 ``adapters.common.futures_helpers.is_futures``
        (经本模块 ``_is_futures`` 惰性委托), 禁止自判 venue。
        """
        if self.get_max_position(instrument_id) > 0:
            return "capped"
        return "reject" if _is_futures(instrument_id) else "unlimited"

    def _cross_check_today_buy(self) -> None:
        now_sec = clock.wall_sec()
        if now_sec - self._last_cross_check_sec < self._CROSS_CHECK_INTERVAL_SEC:
            return
        self._last_cross_check_sec = now_sec
        try:
            # A-29 收敛 (2026-05-09): 走 PortfolioAccess 统一入口替代直读
            # PositionStore. PortfolioAccess.get_all_positions() 内部仍走
            # PositionStore (D-08 权威源), 但消除"engine_position_guard 直读
            # 私有 store API"的腐败点; 未来 PositionStore 接口变更时
            # PortfolioAccess 是缓冲层.
            from my_trader_pkg.position.portfolio_access import PortfolioAccess

            store_positions = PortfolioAccess.get_instance().get_all_positions()
            # M-13 (2026-06-13): TOCTOU between reading store_positions outside
            # self._lock and using it inside the lock is intentional design.
            # Moving the read inside the lock would create a nested lock deadlock
            # risk (PortfolioAccess/PositionStore may internally acquire locks
            # that interact with self._lock). The worst-case consequence of a
            # stale read is a one-cycle-delayed cross-check correction, which
            # is harmless — the next cycle will catch it.
            clamped: list[str] = []
            with self._lock:
                for inst_id, buy_qty in list(self._today_buy_qty.items()):
                    if buy_qty <= 0:
                        continue
                    store_qty = int(store_positions.get(inst_id, 0))
                    if buy_qty > store_qty >= 0:
                        old = buy_qty
                        self._today_buy_qty[inst_id] = store_qty
                        clamped.append(f"{inst_id}: {old}→{store_qty}")
                        self._persist_today_buy(inst_id, store_qty)
            if clamped:
                self._logger.warning(
                    "EnginePositionGuard D-08 交叉验证: today_buy 修正 %d 个标的 (PositionStore 为权威源) — %s",
                    len(clamped),
                    ", ".join(clamped[:5]),
                )

            # BUG-XTA-108 (XTA round1 审计 2026-08-19): 柜台 can_use 交叉告警 ——
            # PA 直销快照的 can_use（柜台 T+1 权威口径）此前只写不读（生产消费
            # 方为零），本地推算与柜台偏差无任何观测。只告警不改决策（决策仍以
            # 本地 EPG + 柜台废单兜底为准；改决策须 DQ）。仅告「本地比柜台宽」
            # 方向（today_buy 低估/持仓高估的真隐患）；柜台更小常见于在途卖单
            # 占用，不告警。状态变化去重防刷屏。
            try:
                pa_snap = PortfolioAccess.get_instance().get_position_snapshot()
            except Exception:
                pa_snap = {}
            for inst_id, snap in pa_snap.items():
                cp_can_use = snap.get("can_use")
                if not isinstance(cp_can_use, int) or cp_can_use < 0:
                    continue
                local_today_buy = int(self._today_buy_qty.get(inst_id, 0))
                store_qty = int(store_positions.get(inst_id, 0))
                local_sellable = max(0, store_qty - local_today_buy)
                if local_sellable > cp_can_use:
                    _warn_key = (inst_id, local_sellable, cp_can_use)
                    if self._can_use_warn_state != _warn_key:
                        self._can_use_warn_state = _warn_key
                        self._logger.warning(
                            "EnginePositionGuard BUG-XTA-108: T+1 可卖量本地高于柜台 "
                            "%s: local=%d(持仓%d-今买%d) 柜台can_use=%d — 若无在途卖单"
                            "占用属口径漂移，持续偏差须人工核查（today_buy 低估会放行"
                            "超卖单变柜台废单）",
                            inst_id,
                            local_sellable,
                            store_qty,
                            local_today_buy,
                            cp_can_use,
                        )
                elif (
                    self._can_use_warn_state is not None and self._can_use_warn_state[0] == inst_id
                ):
                    self._can_use_warn_state = None
        except Exception as e:
            # 资金不变式 G5b(2026-09-17 资金不变式清单审计 / 裁决建议书 §2.3):
            # 本函数承载 D-08 交叉验证(用 PositionStore 权威源钳制本地 _today_buy_qty)
            # 与 BUG-XTA-108 柜台口径告警两件关键观测。原实现只在 debug 级留痕 ——
            # 生产日志级别下永不输出,观测整段静默消失,本地 today_buy 漂移 /
            # 本地可卖量高于柜台的口径背离全程无人知晓。
            #
            # 修法边界(裁决建议书 §2.3):本函数的**返回值**被 4 个调用点全部丢弃
            # (见 check_can_open / check_can_open_and_reserve /
            # check_can_sell_and_reserve / check),故只升日志级别 + 加计数,
            # **不改任何放行决策** —— 权威源一时抖动不得导致全场拒单。
            #
            # ⚠️ 措辞修正(2026-09-17 独立盲审 §1.2):本函数**不是「纯观测」**。
            # 它在 ``self._lock`` 内改写 ``self._today_buy_qty``(用 PositionStore
            # 权威源钳制本地今日买入量),而该值直接进 ``get_sellable_qty`` / T+1
            # 判定链路 —— 属**决策相关副作用**。异常若发生在取权威源那一步, 整段
            # 钳制被跳过, 本地 today_buy 可能漂移(偏松)。
            # 本次**只改 except 体**(异常分支), 未触碰该副作用, 故 diff 层「不动决策」
            # 成立; 但后人若想删改本函数, 必须先处理这个副作用, 不可因「纯观测」而
            # 误以为它无风险。
            self._cross_check_error_count += 1
            self._logger.warning(
                "EnginePositionGuard _cross_check_today_buy 异常(第 %d 次): %s(%s) — "
                "该观测(D-08 交叉验证 + 柜台 BUG-XTA-108 口径告警)本轮失效,"
                "本地 today_buy 可能漂移,请核查权威源可用性",
                self._cross_check_error_count,
                type(e).__name__,
                e,
                exc_info=True,
            )

    # E-10 (2026-05-07 v3): AbstractGuard 把 _do_check 标 abstractmethod, 子类
    # 不实现就无法实例化. 本类对外统一入口是 .check(...), _do_check 不被业务路径调用,
    # 提供 stub 满足 ABC 契约.
    def _do_check(self, *args: Any, **kwargs: Any) -> GuardResult:
        return self.check(*args, **kwargs)

    def check(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        order_id: str = "",
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        force_open: bool = False,
    ) -> GuardResult:
        # §11 A 残留修复:account_id 为下单账户(期货 gross 上限取**本账户**账本投影开平 +
        # 跨账户聚合当前敞口);缺省落默认键(A 股 / 旧调用,期货账本分支不触发 → 与改造前等价)。
        # 审计 INT-4 补全:force_open(Web reverse 反手开腿,CombOffsetFlag=Open)让期货 gross
        # 投影按真实 Open 终态而非「先平反向」—— 堵账本仍含旧仓时把开腿误判为平仓 → gross
        # 算成降恒放行的失效。缺省 False 全部既有调用零行为变更(A 股/net 分支不读)。
        if order_id:
            # 方案 A(2026-08-13): 有 order_id 走期货/双向 reserve 原子路径(预扣在途),
            # 供 _aggregate_futures_gross 计入 gross, 堵「快速连续/并发限价单穿透」窗口。
            # 审计 2026-09-13 (MS-A-01): force_open 必须一并透传 —— 旧实现 reserve 分支
            # 丢参, 反手开腿(CTP CombOffsetFlag=Open)被按「先平反向」投影 → gross 算成
            # 净减 → 拒单条件 ``gross_after > gross_before`` 恒 False → 单标的硬上限对
            # 反手开腿不可执行(INT-4 修复此前只接非 reserve 分支, 见上方注释)。
            ok, reason = self.check_can_trade_and_reserve(
                instrument_id,
                side,
                quantity,
                order_id=order_id,
                account_id=account_id,
                force_open=force_open,
            )
            if ok:
                return self._allow(guard_name=self._guard_name)
            return self._deny(reason, guard_name=self._guard_name)
        allowed, reason = self.check_can_open(
            instrument_id=instrument_id,
            side=side,
            quantity=quantity,
            order_id=order_id,
            account_id=account_id,
            force_open=force_open,
        )
        if allowed:
            return self._allow(guard_name=self._guard_name)
        return self._deny(reason, guard_name=self._guard_name)

    def _check_can_open_locked(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        *,
        force_open: bool = False,
    ) -> tuple[bool, str]:
        """check_can_open 的锁内主体, 假定调用者已 ``with self._lock``.

        P0-B (2026-05-20): 抽出以便 :meth:`check_can_open_and_reserve` 在同一
        锁内完成 check + reserve, 避免并发买单跨锁穿透.

        §11 A 残留修复:**期货 + 已注入账本**时单标的上限改按**账本 gross**
        (``|long|+|short|``,跨账户聚合)+「先平反向」投影,而非 NT net —— NT 对锁仓
        long+short 折叠成 net(对冲 net≈0),net 口径会**误拒锁仓 / 越限仓的降险平腿**
        (平一条腿在 net 看来是 ``|net|`` 增大;详见 :meth:`set_futures_position_ledger`)。
        A 股 / 单向 NETTING / 未注入账本的期货:逐字走原 net 口径,行为零变化。
        """
        # 动态审计 2026-06-16 BUG-1 修复:非法数量(<=0)fail-closed 拒单。
        # 旧实现不校验 quantity 合法性,quantity=0/-1 在 net 口径下 abs_after 不增,
        # 既不触发"降险放行"也不触发"越限拒单",直接静默放行(fail-open)。风控 guard
        # 对非法输入须 fail-closed。NT 风控 Quantity guard 已在流水线上游拦 quantity<=0,
        # 但 EPG 也被 CTP 执行 / Web 管控等非流水线路径直接调用,此处补防御纵深。
        if quantity <= 0:
            return False, f"非法订单数量: {quantity}，数量必须为正整数"
        self._expire_pending(instrument_id)
        # 期货 + 已注入账本 → 预算账本 gross 口径 (gross_before, gross_after);否则 None 走 net。
        # 债-10 (2026-09-14): 账本读失败 ≠ 无持仓 —— 捕获后对增仓单 fail-closed、
        # 降险/平仓单放行(降险绝不误拒不推翻), 修复前 (0,0) 会丢本账户全部存量
        # → 越限加仓被当首次开仓放行(漏拦)。
        fut_gross: tuple[int, int] | None = None
        fut_ledger_read_failed = False
        if self._futures_ledgers and _is_futures(instrument_id):
            try:
                fut_gross = self._aggregate_futures_gross(
                    instrument_id, side, quantity, account_id, force_open=force_open
                )
            except LedgerReadError as exc:
                fut_ledger_read_failed = True
                self._logger.error(
                    "EnginePositionGuard: %s —— 增仓单按最坏情况 fail-closed, "
                    "降险/平仓单放行; 请检查 CtpPositionLedger 可用性",
                    exc,
                )
        if fut_ledger_read_failed:
            _cur = self.get_position(instrument_id)
            if is_unknown(_cur):
                # 三态(2026-09-15): 账本读失败 + NT 持仓也未知 —— 敞口完全
                # 无法核算。BUY/SELL 双向 fail-closed: 期货 SELL 可开空增敞口,
                # 与 master 旧行为(0 折叠致 abs(_after)>abs(_cur) 恒拒)及下方
                # max_pos>0 分支同口径。
                return False, (
                    f"期货 {instrument_id} 持仓账本与 NT 净仓读取均失败, "
                    f"总敞口无法核算, 风控拒绝下单 (fail-closed, 持仓读值未知); "
                    f"请检查账本后重试"
                )
            _after = _cur + quantity if side.upper() in ("BUY", "1") else _cur - quantity
            if abs(_after) > abs(_cur):
                return False, (
                    f"期货 {instrument_id} 持仓账本读取失败, 总敞口无法核算, "
                    f"风控拒绝增仓单 (fail-closed, 当前 NT 净仓={_cur} 下单后={_after}); "
                    f"请检查账本后重试"
                )
            return True, ""

        max_pos = self.get_max_position(instrument_id)
        if max_pos <= 0:
            # B-05 收敛 (2026-05-09): MT_RISK_STRICT_RISK_MODE 走 ConfigManager
            # 单源 (risk.strict_mode), env 仍可覆盖通过 schema 路径.
            from my_trader_pkg.env_utils import env_bool

            _strict = env_bool("MT_RISK_STRICT_RISK_MODE")
            # §11 A 实盘加固:**期货**未配置单标的持仓上限(max_position=0)时,对**增仓单**
            # 一律 fail-closed 拒单(**不依赖 strict 模式**)—— 期货单标的绝对持仓上限是实盘
            # 硬要求,绝不"无限放行";否则任意大小的期货开仓 / 开空单都会过,单标的硬上限
            # 静默缺席(净/总敞口虽有 NEG 兜,但单品种过度集中无人拦)。但**减仓 / 平仓单
            # (总敞口不增)永远放行** —— 降险绝不误拒(否则未配额的隔夜仓 / 启动加载仓
            # 想平都平不掉)。是否期货复用 §11 G0 唯一权威 is_futures,禁在 guard 内自判 venue。
            if _is_futures(instrument_id):
                if fut_gross is not None:
                    # 账本 gross 口径:总敞口**上升**= 增仓 → fail-closed;不升(平腿 / 减仓)→ 放行。
                    # 修 net 口径误拒:锁仓 long+short 平一条腿 net 看似 |net| 增、实则 gross 降。
                    gross_before, gross_after = fut_gross
                    if gross_after > gross_before:
                        return False, (
                            f"期货 {instrument_id} 未配置单标的持仓上限"
                            f"(risk.engine_position.max_position=0),风控拒绝无限增仓"
                            f"(当前总敞口={gross_before} 下单后={gross_after});"
                            f"请先为该期货合约配置 max_position"
                        )
                    return True, ""
                # 未注入账本(降级):逐字走原 net 口径(现状,保持向后兼容)。
                _cur = self.get_position(instrument_id)
                if is_unknown(_cur):
                    # 三态: 期货未配额 + 持仓未知 —— 双向拒(期货 SELL 可开空
                    # 增敞口, 同上分支与 master 旧行为口径)
                    return False, (
                        f"期货 {instrument_id} 未配置单标的持仓上限"
                        f"(risk.engine_position.max_position=0)且持仓读值未知, "
                        f"风控拒绝下单 (fail-closed); 请先配置上限并检查持仓源"
                    )
                _after = _cur + quantity if side.upper() in ("BUY", "1") else _cur - quantity
                if abs(_after) > abs(_cur):
                    return False, (
                        f"期货 {instrument_id} 未配置单标的持仓上限"
                        f"(risk.engine_position.max_position=0),风控拒绝无限增仓"
                        f"(当前={_cur} 下单后={_after});请先为该期货合约配置 max_position"
                    )
                # 期货减仓 / 平仓(abs 持仓不增):放行,降险绝不误拒。
                return True, ""

            # A 股:SELL 是平仓(永远允许平),故 strict 下仅对 BUY(开仓)拒未配额单;
            # 非 strict 保持原软默认(warn + 放行)。本分支对 A 股行为与改造前逐字一致。
            # audit v6 B-05: 增加 SELL 方向裸卖空检查(仅 max_pos<=0 分支原先缺失此检查)
            # G4-1 (执行域审计 2026-09-15): 国债逆回购豁免 —— 逆回购=融出资金的
            # SELL, 账户对 204xxx/1318xx 永远零持仓, 按「裸卖空」误拒会让
            # reverse_repo_auto 生产首单必败(功能整体不可用)。
            if side.upper() in ("SELL", "2") and not _is_repo_instrument(instrument_id):
                _cur = self.get_position(instrument_id)
                if is_unknown(_cur):
                    # 三态: 持仓未知 → 无法证明是裸卖空(T+1 制度下 A 股卖出
                    # 必有底仓), 跳过本检查放行; 超卖由 T+1 闸 sellable=0 兜底
                    pass
                else:
                    _after = _cur - quantity
                    if _cur <= 0 and _after < 0 and not force_open:
                        return False, (
                            f"禁止裸卖空: {instrument_id} 当前持仓={_cur}, "
                            f"卖出={quantity} 会导致净空头(卖出后期望持仓={_after})"
                        )
            if side.upper() in ("BUY", "1") and _strict:
                return False, (
                    f"标的 {instrument_id} 未配置持仓上限(max_pos=0)，"
                    f"MT_RISK_STRICT_RISK_MODE=1 下安全拒单. "
                    f"请在 risk.yaml 中为 instrument_id 配置 max_position"
                )
            self._logger.warning(
                "EnginePositionGuard: instrument_id=%s max_position=0 "
                "(未配置限额), 允许放行. 建议配置限额或设置 MT_RISK_STRICT_RISK_MODE=1",
                instrument_id,
            )
            return True, ""

        # max_pos > 0:期货 + 账本 → gross 口径;否则(A 股 / 无账本期货)逐字走原 net 口径。
        if fut_gross is not None:
            gross_before, gross_after = fut_gross
            # 降险放行:总敞口不增的单(平仓 / 减仓 / 对冲了结)永远放行,即便当前已越限
            # (隔夜 / 启动加载的超额锁仓想平要能平);仅当本单**抬高**总敞口**且**越线才拒
            # (等价 gross_after > max(max_pos, gross_before))。
            if gross_after > max_pos and gross_after > gross_before:
                reason = (
                    f"Engine 仓位硬限制(期货总敞口): {instrument_id} "
                    f"当前总敞口={gross_before} 下单后={gross_after} 上限={max_pos}"
                )
                self._logger.warning(reason)
                return False, reason
            return True, ""

        current = self.get_position(instrument_id)
        pending_entries = self._pending_buy_qty.get(instrument_id, {})
        pending = sum(qty for qty, _ts in pending_entries.values())

        if is_unknown(current):
            # 三态(2026-09-15): 持仓读值未知(双通道失败) ≠ 持仓为 0 ——
            # 旧实现折叠 0 会把「读炸」当「确认无仓」, 增仓单绕过上限放行。
            # 分派: BUY(增仓) fail-closed 拒 —— 无法核算 after>max_pos;
            # A 股 SELL 放行(T+1 制度下卖出必是减仓, 且 T+1 闸 sellable=0
            # 兜底防超卖); 期货 SELL 拒(降级路径无账本, SELL 可开空增敞口,
            # 未知时无法核算 —— fail-closed)。
            _buy = side.upper() in ("BUY", "1")
            if _buy:
                return False, (
                    f"Engine 仓位硬限制: {instrument_id} 持仓读值未知"
                    f"(双通道读取失败), 无法核算仓位上限, 风控拒绝增仓单"
                    f" (fail-closed); 请检查 PositionStore/NT Portfolio"
                )
            if _is_futures(instrument_id):
                return False, (
                    f"Engine 仓位硬限制: {instrument_id} 期货持仓读值未知,"
                    f"卖出可能开空增敞口且无法核算, 拒单 (fail-closed)"
                )
            return True, ""

        if side.upper() in ("BUY", "1"):
            after = current + pending + quantity
        else:
            # §11 A 接线: 期货 T+0 双向 —— SELL 可"开空"(从空仓/超过多头卖出), 不是
            # 裸卖空. "禁止裸卖空"是 A 股(只能平多)专属约束, 对期货须跳过, 否则把本 guard
            # 接进 CTP _submit_order 会 fail-closed 误拒所有合法期货卖出开空(真实资金系统里
            # 等于错杀真实交易). 期货敞口仍受下方"单标的绝对持仓上限 abs(after)<=max_pos"
            # 约束(开空 after<0, abs 照样拦). 是否期货复用 G0 唯一权威 is_futures, 禁在 guard
            # 内自判 venue(对齐 authority_sources.md #1「禁止同语义、双实现」).
            if (
                current <= 0
                and not _is_futures(instrument_id)
                and not _is_repo_instrument(instrument_id)
            ):
                return False, (
                    f"Engine 仓位硬限制: {instrument_id} 禁止裸卖空 "
                    f"(当前持仓={current}, 卖出={quantity})"
                )
            after = current - quantity

        abs_after = abs(after)
        # 降险放行(与期货 gross 口径分支对称,见上方 `gross_after > gross_before` 注释):
        # 本单**严格降低**绝对敞口(abs_after < abs(current))时永远放行,即便当前已越限 ——
        # 降险绝不误拒(max_position 经 ConfigManager 运行时下调 / 隔夜 / 启动从柜台加载的
        # 超额锁仓想平要能平;同 SectorExposureGuard 的 ESC-20260524-01 SELL 减仓放行)。
        # 该谓词仅在绝对持仓**下降**时成立:A 股减仓 / 期货平多 / 平空(买回补空)均触发,
        # 而期货**开空**(|after| 增大)、A 股 BUY 加仓(after 增大)、卖穿多头翻成更大净空头
        # (|after| ≥ |current|)均不触发 —— 越限照拒,保持期货单标的硬上限与 A 股加仓安全。
        if abs_after < abs(current):
            return True, ""
        if abs_after > max_pos:
            reason = (
                f"Engine 仓位硬限制: {instrument_id} "
                f"当前={abs(current)} 下单后={abs_after} 上限={max_pos}"
            )
            self._logger.warning(reason)
            return False, reason

        return True, ""

    # ── §11 A 残留修复:期货账本 gross 口径(决策 X 唯一权威 = CtpPositionLedger)──
    def _ledger_long_short(self, ledger: Any, instrument_id: Any) -> tuple[int, int] | None:
        """从单个账本取 ``(long_qty, short_qty)``,**容忍 bare / full 两种键空间**。

        生产账本键 = 柜台**裸合约码**(``rb2510``),而下单 ``instrument_id`` 是**全 NT id**
        (``rb2510.SHFE``)。先按原键查、未命中(0/0)再退裸 symbol(与 NEG ``_ledger_qty_unlocked``
        / ``position_today_yd`` 的 rsplit 同口径)。账本键最多一个口径有非零量,取首个非零。

        债-10 (2026-09-14): 全部候选键都读异常 → ``None``(未知) —— 读失败 ≠ 无持仓,
        旧实现 ``return (0, 0)`` 会把本账户全部存量静默清零(越限加仓被当首次开仓放行)。
        """
        s = str(instrument_id)
        candidates = [s]
        if "." in s:
            candidates.append(s.rsplit(".", 1)[0])
        read_failed = False
        for key in candidates:
            try:
                lng = int(ledger.long_qty(key))
                sht = int(ledger.short_qty(key))
            except Exception:
                read_failed = True
                continue
            if lng or sht:
                return lng, sht
        if read_failed:
            return None
        return 0, 0

    def _aggregate_futures_gross(
        self,
        instrument_id: Any,
        side: str,
        quantity: int,
        account_id: str,
        *,
        force_open: bool = False,
    ) -> tuple[int, int] | None:
        """期货账本口径:返回 ``(当前总敞口, 下单后总敞口)`` = ``(Σ|long|+|short|, 投影后)``。

        调用者须持 ``self._lock``。**跨账户聚合**当前单标的总敞口(防同合约跨账户过度集中,
        与 NEG 净 / 总敞口同范式),但只在**下单账户**(``account_id``)的账本上投影本单开平
        (「先平反向、余开仓」复用 G0 ``project_position_after``)—— 其它账户持仓本单不动,
        故 ``gross_after = 总敞口 − 本账户当前 + 本账户投影后``。

        - 无任何账本注册 → ``None``(调用方降级走 NT net 口径)。
        - 下单账户未注册账本 → 该账户当前按 ``(0,0)``(纯开仓,保守),仍计其它账户聚合敞口。

        锁序:``self._lock``(已持)→ 各账本 ``_lock``(``long_qty`` / ``short_qty`` 内部加锁);
        账本绝不回调本 guard,无环、无死锁(与 NEG 同锁序)。
        """
        from my_trader_pkg.adapters.common.futures_helpers import project_position_after

        ledgers = self._futures_ledgers
        if not ledgers:
            return None
        total_gross = 0
        order_long = 0
        order_short = 0
        for acc, ledger in list(ledgers.items()):
            ls = self._ledger_long_short(ledger, instrument_id)
            if ls is None:
                # 债-10: 任一账本读失败 → 聚合敞口整体不可信(该账户存量未知),
                # 不得按 0 聚合(丢存量=漏拦), 上抛由调用方 fail-closed。
                raise LedgerReadError(
                    f"期货账本读取失败 (account_id={acc}, instrument={instrument_id}) "
                    "—— 敞口聚合不可信, 未知 ≠ 无持仓"
                )
            lng, sht = ls
            total_gross += lng + sht
            if acc == account_id:
                order_long, order_short = lng, sht
        # CTP 期货 reserve 生命周期(方案 A, 2026-08-13): 本标的在途预扣计入总敞口,
        # 未成交前无法确定开/平方向, 保守按「预扣=增敞口」计(偏严 fail-safe, 不放过超限单)。
        _pending_iid = str(instrument_id)
        _pending_gross = sum(q for q, _t in self._pending_buy_qty.get(_pending_iid, {}).values())
        _pending_gross += sum(q for q, _t in self._pending_sell_qty.get(_pending_iid, {}).values())
        total_gross += _pending_gross
        is_buy = side.upper() in ("BUY", "1")
        # INT-4 补全:force_open(reverse 反手开腿)按真实 Open 终态投影,不误判平仓。
        new_long, new_short = project_position_after(
            order_long, order_short, is_buy=is_buy, qty=int(quantity), force_open=force_open
        )
        gross_after = total_gross - (order_long + order_short) + (new_long + new_short)
        return total_gross, gross_after

    def set_futures_position_ledger(
        self,
        ledger: Any,
        *,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
    ) -> None:
        """注入 / 更新某账户的期货持仓账本(``CtpPositionLedger``)—— §11 A 残留修复。

        决策 X:期货多空真值的**唯一权威** = ``adapters.ctp.position_ledger.CtpPositionLedger``
        (分多空 × 今昨手数),与 ``NetExposureGuard`` 同源。注入后**期货**单标的持仓上限按
        账本 gross(``|long|+|short|``)而非 NT ``net_position`` —— NT 把同标的多 + 空折叠成
        net(``Σ signed_decimal_qty = long − short``),对冲 / 锁仓(``OmsType.HEDGING``)
        net≈0 时 net 口径会**误拒锁仓 / 越限仓的降险平腿**(平一条腿 net 看似 ``|net|`` 增、
        实则 gross 降)。

        §11 多账户:按 ``account_id`` 存(``CTP-<user_id>``,镜像 NEG ``_futures_ledgers`` /
        ``position_today_yd`` 范式),站台总敞口**跨账户聚合**。传 ``ledger=None`` = 解除**该
        账户**注册(等价 :meth:`unregister_futures_position_ledger`)。``CtpExecutionClient`` 不进
        ``exec_clients_by_account``,故由 ``execution._wire_engine_position_guard_ledger`` 在
        ``_connect``(``conn.ledger`` 就绪后)+ ``set_engine_position_guard`` 两处幂等注入。

        Parameters
        ----------
        ledger
            ``CtpPositionLedger`` 实例(``conn.ledger``);需提供 ``long_qty(iid)->int`` /
            ``short_qty(iid)->int``。``None`` = 解除该账户注册。
        account_id
            下单 / 持仓账户标识(关键字参数);缺省落默认键(单账户)。
        """
        with self._lock:
            if ledger is None:
                self._futures_ledgers.pop(account_id, None)
            else:
                self._futures_ledgers[account_id] = ledger
            n_accounts = len(self._futures_ledgers)
        self._logger.info(
            "EnginePositionGuard 期货持仓账本已%s (account_id=%s ledger=%s 已注册账户数=%d)",
            "注销" if ledger is None else "注入",
            account_id,
            type(ledger).__name__ if ledger is not None else None,
            n_accounts,
        )

    def unregister_futures_position_ledger(
        self,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
    ) -> None:
        """解除某账户期货账本注册(与 ``execution._disconnect`` 生命周期对齐;幂等)。

        断开后该账户回退 NT net 口径;其它账户账本不受影响。
        """
        with self._lock:
            existed = self._futures_ledgers.pop(account_id, None) is not None
            n_accounts = len(self._futures_ledgers)
        if existed:
            self._logger.info(
                "EnginePositionGuard 期货持仓账本已注销 (account_id=%s 剩余账户数=%d)",
                account_id,
                n_accounts,
            )

    def check_can_open(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        order_id: str = "",
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        force_open: bool = False,
    ) -> tuple[bool, str]:
        self._cross_check_today_buy()
        with self._lock:
            return self._check_can_open_locked(
                instrument_id, side, quantity, account_id=account_id, force_open=force_open
            )

    def check_can_open_and_reserve(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        order_id: str,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
    ) -> tuple[bool, str]:
        """check_can_open + reserve 原子操作 (P0-B 修复, 2026-05-20).

        旧实现 ``check_can_open`` 与 ``reserve`` 在 risk_pipeline._check_epg
        中分两次进入 ``self._lock``: check 释放锁后另一笔并发买单可在 reserve
        commit 前再进 check, 两笔都看到相同 pending 通过校验 → 实际持仓双倍开仓.

        本方法把 check 和 reserve 放在同一 ``with self._lock`` 内, 任何 BUY 通过
        即原子写入 ``_pending_buy_qty``, 防止跨锁穿透.

        Parameters
        ----------
        instrument_id : str
        side : str
            "BUY" / "SELL" / "1" / "2"
        quantity : int
        order_id : str
            必填; 用于 ``_pending_buy_qty`` 注册. 空串视为 check-only (不 reserve).

        Returns
        -------
        tuple[bool, str]
            (允许, 拒绝原因). 允许时若 side=BUY 且 order_id 非空则已 reserve.
        """
        self._cross_check_today_buy()
        with self._lock:
            # account_id 落默认键:reserve 变体唯一调用方是 A 股 risk_pipeline(_futures_ledgers
            # 为空 → 期货 gross 分支不触发,account_id 不参与决策),期货 CTP 热路径只走 check
            # (check-only,见 execution._submit_order)、从不走 reserve。若将来给期货账户接 reserve
            # 生命周期,须在此透传 account_id(否则默认键无账本 → 投影把减仓误判为纯开仓 → 偏严
            # 误拒,仍 fail-safe 不放过超限单)。
            ok, reason = self._check_can_open_locked(
                instrument_id, side, quantity, account_id=account_id
            )
            if ok and side.upper() in ("BUY", "1") and order_id:
                self._pending_buy_qty[instrument_id][order_id] = (
                    quantity,
                    clock.monotonic_sec(),
                )
            return ok, reason

    def check_can_sell_and_reserve(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        order_id: str,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
    ) -> tuple[bool, str]:
        """check + reserve 原子操作 — SELL 侧 (S-001 修复, 2026-05-20).

        与 :meth:`check_can_open_and_reserve` 对称. 旧实现 SELL 侧只有 check
        (``check_can_open`` 的 SELL 分支 + ``check_can_sell_t_plus_1``), 无任何
        在途预扣: 首笔卖单未成交前 (NT 持仓尚未下降) 发第二笔, 两笔都按相同
        持仓通过校验 → 本地超卖窗口 (S-001).

        本方法把"裸卖空/幅度硬限制 + T+1 + 在途卖单可用量"校验与
        ``_pending_sell_qty`` 预扣放进同一 ``with self._lock``: 任何 SELL 通过
        即原子写入预扣, 后续卖单 (串行或并发) 立刻看到该预扣量, 防跨锁穿透.

        预留在订单到达终态时由 ``cleanup._cleanup_order_state`` 调
        :meth:`release` 归还; 成交回报经 :meth:`on_trade` 弹出; 另有
        ``_RESERVE_TTL_SEC`` 超时兜底 (见 :meth:`_expire_pending`).

        Parameters
        ----------
        instrument_id : str
        side : str
            "SELL" / "2"; 传 BUY 方向时退化为纯 check (不预扣).
        quantity : int
        order_id : str
            必填; 用于 ``_pending_sell_qty`` 注册. 空串视为 check-only (不预扣).

        Returns
        -------
        tuple[bool, str]
            (允许, 拒绝原因). 允许时若 side=SELL 且 order_id 非空则已 reserve.
        """
        self._cross_check_today_buy()
        is_sell = side.upper() in ("SELL", "2")
        with self._lock:
            # account_id 落默认键(同 check_can_open_and_reserve 注释):A 股专属 reserve 路径,
            # 期货 gross 分支不触发;期货 CTP 走 check-only 不走 reserve。
            ok, reason = self._check_can_open_locked(
                instrument_id, side, quantity, account_id=account_id
            )
            if not ok:
                return ok, reason
            if is_sell and not _is_repo_instrument(instrument_id):
                # S-001 (2026-05-20 修复): 在途卖单预扣校验恒生效 —— 跨策略本地
                # 超卖防护与 T+1(今日买入不可卖)是两件独立的事, 不应被
                # t_plus_1_enabled 一并关闭. 旧实现把整个可卖量校验挂在
                # t_plus_1_enabled 开关下, 开关置 False 时在途卖单预扣 (_pending_sell_qty)
                # 写入后无人读取, 串行两笔卖单可双双通过 → S-001 本地超卖窗口
                # 重开, 且与买侧 _check_can_open_locked 中无门控的在途买单预扣
                # 不对称. 此处 t_plus_1_enabled 仅决定是否扣减"今日买入".
                #
                # §11 A (期货 T+0): 期货当日可平, 不扣"今日买入" —— 仅把 apply_t_plus_1
                # 置 False (复用 G0 唯一权威 is_futures 判定, 禁在 guard 内自判 venue).
                # 在途卖单预扣 (_pending_sell_qty) 对期货**同样恒生效** —— S-001 超卖防护
                # 与 T+1 是两件独立的事, 此处只动 apply_t_plus_1 一个布尔, 绝不把 is_sell
                # 分支或预扣挂到 is_futures 下.
                #
                # G6(2026-09-17 资金不变式第二批): **国债逆回购不走本闸** ——
                # ⚠️ 本处才是逆回购的**实际拦截面**, 裁决建议书 §2.10 与独立盲审
                # 都指向 ``check_can_sell_t_plus_1``, 那是定位偏差:后者只在
                # atomic 分支不可用(旧版 EPG / test fake)的回退路径上才走到,
                # 而 pipeline 在 ``epg.check_can_sell_and_reserve`` 存在时**优先走本方法**
                # (实测:pipeline 层逆回购 SELL 被拒的 reason 文案是「在途卖单/T+1 限制」,
                # 即本处 :962, 而非 ``check_can_sell_t_plus_1`` 的「T+1 限制」)。
                #
                # 机制: 逆回购品种(``204001.SH`` 等, 见唯一权威
                # ``a_share_market_rules.is_repo_instrument``)**不在本 guard 的持仓表**里,
                # 故 ``_sellable_after_pending_locked`` 恒返回 ``sellable=0`` ⇒
                # ``quantity > 0`` 恒成立 ⇒ **首单即被拒, 整条逆回购链路不可用**。
                # 逆回购是「融出资金」, 不存在持仓超卖概念(其真实约束是**资金占用**,
                # 由资金侧 guard 负责), 故对本闸豁免 —— 与同文件裸卖空谓词
                # (:562 / :640)既有的 ``not _is_repo_instrument(...)`` 豁免同款。
                # 复用 :66 唯一权威委托函数(对齐 authority_sources.md「禁止同语义、双实现」)。
                # 注意: 下方 :969 的在途卖单预扣**保留执行**(对逆回购无害, 不改既有记账语义),
                # 故本改动只影响「是否因 sellable 不足而拒单」这一件事。
                t_plus_1_on = self._cfg.get_bool(
                    "risk.engine_position.t_plus_1_enabled", True
                ) and not _is_futures(instrument_id)
                sellable, current, today_buy, pending = self._sellable_after_pending_locked(
                    instrument_id, apply_t_plus_1=t_plus_1_on
                )
                if quantity > sellable:
                    # 三态: current 未知(透传 Unknown)时 display 落占位; sellable=0
                    # 已含 fail-closed 禁卖语义
                    reason = (
                        f"在途卖单/T+1 限制: {instrument_id} 卖出 {quantity} 股 "
                        f"> 可卖 {sellable} 股（持仓={display(current)}, 今日买入={today_buy}, "
                        f"在途卖单={pending}"
                        + ("，今日买入须次日才可卖）" if t_plus_1_on else "）")
                    )
                    self._logger.warning(reason)
                    return False, reason
            if is_sell and order_id:
                self._pending_sell_qty[instrument_id][order_id] = (
                    quantity,
                    clock.monotonic_sec(),
                )
            return True, ""

    def check_can_trade_and_reserve(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        order_id: str,
        account_id: str = _DEFAULT_FUTURES_ACCOUNT,
        force_open: bool = False,
    ) -> tuple[bool, str]:
        """期货双向(T+0) check + reserve 原子操作 —— CTP 期货热路径专用 (方案 A, 2026-08-13)。

        复用 ``_check_can_open_locked`` 的期货 gross 口径(先平反向、余开仓,
        ``project_position_after``), 但 **SELL 不套 A 股 T+1/裸卖空/可卖量约束** ——
        期货 SELL 可从空仓合法开空(开空后 ``abs(after)`` 仍受单标的绝对持仓上限约束)。
        reserve 方向: BUY→``_pending_buy_qty``, SELL→``_pending_sell_qty``, 供
        ``_aggregate_futures_gross`` 计入在途敞口, 堵「快速连续/并发限价单穿透单标的
        硬上限」窗口。 ``order_id`` 空串 = check-only(不 reserve)。 ``account_id`` 透传
        给 gross 投影, 使「先平反向、余开仓」落在下单账户账本上(多账户隔离)。
        """
        self._cross_check_today_buy()
        is_buy = side.upper() in ("BUY", "1")
        with self._lock:
            ok, reason = self._check_can_open_locked(
                instrument_id,
                side,
                quantity,
                account_id=account_id,
                force_open=force_open,
            )
            if ok and order_id:
                pending_map = self._pending_buy_qty if is_buy else self._pending_sell_qty
                pending_map[instrument_id][order_id] = (quantity, clock.monotonic_sec())
            return ok, reason

    def _sellable_after_pending_locked(
        self, instrument_id: str, *, apply_t_plus_1: bool = True
    ) -> tuple[int, int | Unknown, int, int]:
        """锁内: 扣除在途卖单后的可卖量. 假定调用者已持 ``self._lock``.

        Parameters
        ----------
        instrument_id : str
        apply_t_plus_1 : bool
            是否扣减"今日买入"(T+1 规则). 在途卖单预扣 (``pending``) 无论该
            标志如何均恒扣 —— 跨策略本地超卖防护与 T+1 是两件独立的事
            (S-001 修复, 2026-05-20).

        Returns
        -------
        tuple[int, int | Unknown, int, int]
            ``(可卖量, 当前持仓, 今日买入, 在途卖单预扣)``; 可卖量 =
            ``max(0, 持仓 - (今日买入 if apply_t_plus_1 else 0) - 在途卖单)``.
            持仓读值未知(双通道失败)时可卖量保守取 0(禁卖防超卖),
            ``current`` 位透传 ``Unknown`` 供上层展示占位。
        """
        inst_str = str(instrument_id)
        today = cn_trading_day()
        if today != self._trade_date:
            self._today_buy_qty.clear()
            # 审计-004 修复: 跨交易日重置 DB 恢复失败标志.
            # 新交易日应重新尝试 DB 恢复, 避免隔夜仓被永久 fail-closed 锁定.
            self._db_restore_failed = False
            self._today_buy_restore_dirty = False
            self._trade_date = today
        today_buy = self._today_buy_qty.get(inst_str, 0)
        current = self.get_position(inst_str)
        if is_unknown(current):
            # 三态(2026-09-15): 持仓未知 ≠ 持仓为 0 —— 禁卖保守(fail-closed 防
            # 超卖), current 位透传 Unknown 供消费方 display() 占位
            pending_entries_u = self._pending_sell_qty.get(inst_str, {})
            return 0, current, today_buy, sum(q for q, _ts in pending_entries_u.values())
        # 恢复失败时局部新成交不代表完整日内历史，全部持仓保守视作今日买入。
        if self._db_restore_failed:
            today_buy = current
        pending_entries = self._pending_sell_qty.get(inst_str, {})
        pending = sum(qty for qty, _ts in pending_entries.values())
        t1_deduct = today_buy if apply_t_plus_1 else 0
        sellable = max(0, current - t1_deduct - pending)
        # 2026-12-07 审计 P2：柜台 ``can_use`` 是可卖量的上限（T+1 冻结/挂单占用）。
        # 兜底读到的柜台持仓若 can_use=0（今日买入或已挂卖），不得按持仓量放行卖出。
        # 只在可证明账户归属、且 can_use 为非负整数时取 min；读不到不 clamp（不猜）。
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        can_use = self._direct_venue_can_use(PortfolioAccess.get_instance(), inst_str)
        if can_use is not None:
            sellable = min(sellable, can_use)
        return sellable, current, today_buy, pending

    def reserve(self, instrument_id: str, order_id: str, quantity: int) -> None:
        with self._lock:
            self._expire_pending(instrument_id)
            self._pending_buy_qty[instrument_id][order_id] = (quantity, clock.monotonic_sec())

    def reserve_inflight(self, instrument_id: str, order_id: str, side: str, quantity: int) -> None:
        """BS-S03（业务状态专项 20260928）: 崩溃恢复后重建在途单预占（直接写）.

        预占载体是进程内存 dict（``get_state`` 不入快照），重启即清零——已发
        送、可能已被柜台受理的在途单（C04 切点）对 EPG 不可见：买侧硬上限可
        被穿透、卖侧可卖量被多算（S-001 超卖窗口重启后复发）。本方法供恢复
        链按 ``broker_orders`` 未决行**直接重建**预占——订单已是柜台事实，
        不走 ``check_and_reserve`` 校验（重启后持仓上下文未必同步，check 误拒
        = 预占丢失）。买侧写 ``_pending_buy_qty``、卖侧写 ``_pending_sell_qty``
        并标记 active（TTL 兜底不误清）；后续回报经既有 :meth:`on_trade` /
        :meth:`release` 按同 order_id 消化，重放幂等（同键覆盖写，不叠加）。
        """
        if quantity <= 0 or not order_id:
            return
        inst_str = str(instrument_id)
        is_sell = str(side).upper() in ("SELL", "2")
        with self._lock:
            target = self._pending_sell_qty if is_sell else self._pending_buy_qty
            target[inst_str][order_id] = (int(quantity), clock.monotonic_sec())
            self._active_order_ids.add(order_id)

    def release(self, instrument_id: str, order_id: str) -> None:
        # S-001: order_id 全局唯一, 同时清买/卖两侧预扣 (一笔单至多命中其一).
        with self._lock:
            for pending_map in (self._pending_buy_qty, self._pending_sell_qty):
                pending = pending_map.get(instrument_id, {})
                pending.pop(order_id, None)
                if not pending and instrument_id in pending_map:
                    del pending_map[instrument_id]
            # P1H-013: 订单到达终态 → 清除活动标记（预扣已弹出，标记不再需要）。
            self._active_order_ids.discard(order_id)

    def mark_order_active(self, instrument_id: str, order_id: str) -> None:
        """P1H-013: 标记某 order_id 的在途预扣为"活动单"（已被柜台 ACCEPTED 接受、
        在交易所挂单），使 :meth:`_expire_pending` 的 TTL 兜底不再误清该预扣。

        由订单 ACCEPTED 回报（``execution_reporter._handle_order_accepted``）与成交回报
        （:meth:`on_trade` 部分成交）驱动。仅当确有该单的在途预扣时才登记，避免
        ``_active_order_ids`` 无界增长；活动标记在订单终态（:meth:`release`）或全部成交
        （:meth:`on_trade`）时清除。
        """
        if not order_id:
            return
        inst_str = str(instrument_id)
        with self._lock:
            if order_id in self._pending_buy_qty.get(inst_str, {}) or order_id in (
                self._pending_sell_qty.get(inst_str, {})
            ):
                self._active_order_ids.add(order_id)

    def _expire_pending(self, instrument_id: str) -> None:
        # S-001: 买/卖两侧在途预扣同步做 TTL 超时兜底.
        self._expire_pending_map(self._pending_buy_qty, instrument_id)
        self._expire_pending_map(self._pending_sell_qty, instrument_id)

    def _expire_pending_map(
        self,
        pending_map: dict[str, dict[str, tuple[int, float]]],
        instrument_id: str,
    ) -> None:
        # BUG-DG-102（2026-08-17 D 组三轮审计）：预扣 TTL 时钟源从 wall_sec 换
        # monotonic_sec，对齐 clock 模块「TTL 用 monotonic」契约——NTP 前跳会
        # 缩短 TTL（放大 BUG-DG-101 窗口）、回拨则永不过期（保守误拒）。
        # reserve 侧时间戳写入（check_can_open_and_reserve / check_can_trade_and_reserve
        # / reserve）已同步换钟，读写同源。
        now = clock.monotonic_sec()
        pending = pending_map.get(instrument_id, {})
        # P1H-013: 已被柜台 ACCEPTED 接受的活动单预扣（在 _active_order_ids 内）不过期，
        # 只在订单终态由 release / on_trade 全成交弹出；TTL 仅清"从未被接受"的泄漏预扣。
        expired = [
            oid
            for oid, (_qty, ts) in pending.items()
            if oid not in self._active_order_ids and now - ts > self._RESERVE_TTL_SEC
        ]
        renewed = 0
        for oid in expired:
            qty, ts = pending[oid]
            # BUG-DG-101（2026-08-17 D 组三轮审计）：慢 ACCEPT 时序窗修复——TTL 先清
            # 预扣、mark_order_active 后到 no-op 的组合会把在途单挤出「持仓+pending」
            # 口径，同标的第二笔按未含第一笔的预算放行（硬上限可被 2x 穿透）。过期前
            # 查 NT cache：订单仍处 SUBMITTED/PENDING_UPDATE/PARTIALLY_FILLED（在途
            # 活跃态）则刷新时间戳续期而非清理；cache 不可用/查询异常保持原 TTL 兜底
            # 语义（fail-safe 不放大）。
            if self._order_still_alive_in_cache(oid):
                pending[oid] = (qty, now)
                renewed += 1
                continue
            self._logger.warning(
                "Engine 仓位预留超时释放: instrument=%s order_id=%s age=%.1fs qty=%d",
                instrument_id,
                oid,
                now - ts,
                qty,
            )
            del pending[oid]
        if renewed:
            self._logger.info(
                "Engine 仓位预留 TTL 续期: instrument=%s 在途活跃单 %d 个（NT cache 确认"
                "仍 SUBMITTED/PENDING，预扣保留）",
                instrument_id,
                renewed,
            )
        if not pending and instrument_id in pending_map:
            del pending_map[instrument_id]

    def _order_still_alive_in_cache(self, order_id: str) -> bool:
        """BUG-DG-101：查 NT cache 该订单是否仍在途（未到终态）。

        仅依据订单对象状态判定，不依赖回报时序；任何异常（cache 未注入、
        ClientOrderId 非法、查询失败）一律返回 False 走原 TTL 兜底路径。
        """
        try:
            cache_ref = getattr(self, "_cache_ref", None)
            cache = cache_ref() if cache_ref is not None else None
            if cache is None:
                return False
            from nautilus_trader.model import ClientOrderId

            order = cache.order(ClientOrderId(order_id))
            if order is None:
                return False
            from nautilus_trader.model import OrderStatus

            return order.status in (
                OrderStatus.SUBMITTED,
                # 2026-08-18 24h 审计追修: 补 ACCEPTED/PENDING_CANCEL —— 重连对账
                # (execution_cond.reconcile_after_reconnect) 与崩溃恢复
                # (crash_recovery) 两条旁路直发 generate_order_accepted, 不经
                # _handle_order_accepted 的 mark_order_active; 白名单缺 ACCEPTED
                # 时这些真实在途单的预扣会被 TTL 误清, 同标的下一单按不含在途
                # 单的预算放行, 硬上限可被 2x 穿透。PENDING_CANCEL 同为在途
                # 挂单态(撤单未成), 终态由 release/on_trade 弹出。
                OrderStatus.ACCEPTED,
                OrderStatus.PENDING_UPDATE,
                OrderStatus.PENDING_CANCEL,
                OrderStatus.PARTIALLY_FILLED,
            )
        except Exception:
            return False

    def get_position(self, instrument_id: str) -> int | Unknown:
        """读单标的净持仓 —— 三态透传(PortfolioAccess.get_position_fast).

        双通道(PositionStore→NT)读取全失败返回 ``Unknown``; guard 内消费点
        一律 ``is_unknown`` 先行分派(BUY 拒/SELL 放/sellable 保守 0,
        见 ``_check_can_open_locked`` 与 ``_sellable_after_pending_locked``)。

        2026-12-07 现场（大QMT 平仓被误拒）：大QMT 通道只经 30s 投影写 PA 柜台
        快照，**不写** NT 执行缓存/PositionStore；执行缓存为空时本方法恒返回 0，
        于是「卖 500 股底仓」被判「禁止裸卖空」、T+1 可卖量算成 0 —— 用户点了
        平仓被拒，而柜台确实有仓。券商是持仓唯一权威：store/NT 都**确认** 0 时
        用 PA 柜台直销快照兜底；读未知仍保持 ``Unknown``（不伪造），无快照保持 0。
        """
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        qty = pa.get_position_fast(instrument_id)
        if is_unknown(qty) or qty != 0:
            return qty
        return self._direct_venue_position_qty(pa, instrument_id)

    def _direct_venue_position_qty(self, pa: Any, instrument_id: str) -> int:
        """PA 柜台直销快照数量（兜底口径）；账户归属不可证明或读不到返回 0。"""
        if not self._direct_venue_account_proven(pa):
            return 0
        row = self._direct_venue_row(pa, instrument_id)
        raw = row.get("qty") if isinstance(row, dict) else getattr(row, "qty", None)
        value = self._nonneg_int_or_none(raw)
        return 0 if value is None else value

    def _direct_venue_can_use(self, pa: Any, instrument_id: str) -> int | None:
        """PA 柜台快照的可用数量 ``can_use``；不可证明/缺失/非法返回 ``None``（不 clamp）。"""
        if not self._direct_venue_account_proven(pa):
            return None
        row = self._direct_venue_row(pa, instrument_id)
        raw = row.get("can_use") if isinstance(row, dict) else getattr(row, "can_use", None)
        return self._nonneg_int_or_none(raw)

    def _direct_venue_account_proven(self, pa: Any) -> bool:
        """账户归属证明：PA 登记的引擎账户键必须恰为本 guard 账户（同 DLG 先例）。

        多账户机器上 PA 的快照是**账户盲**默认槽，拿别的账户持仓兜底会放大可卖量
        或误开仓 —— 归属不可证明时一律不兜底（返回 0 / 不 clamp）。
        """
        return pa._engine_account_keys == frozenset({self._account_id})

    @staticmethod
    def _direct_venue_row(pa: Any, instrument_id: str) -> Any:
        """PA 快照里本标的的行；快照异常/非 dict/无该标的返回 ``None``。"""
        import logging

        snapshot: Any = {}
        try:
            snapshot = pa.get_position_snapshot()
        except Exception:
            logging.getLogger(__name__).debug(
                "EnginePositionGuard: PA 柜台快照读取失败，持仓兜底按 0", exc_info=True
            )
            snapshot = None
        row: Any = None
        if isinstance(snapshot, dict):
            row = snapshot.get(str(instrument_id))
        return row

    @staticmethod
    def _nonneg_int_or_none(raw: Any) -> int | None:
        """非负整数投影；``bool``/None/非法/负数返回 ``None``（不把坏值当 0/持仓）。"""
        value: int | None = None
        if raw is not None and not isinstance(raw, bool):
            try:
                value = int(raw)
            except (TypeError, ValueError):
                value = None
        return value if value is not None and value >= 0 else None

    def set_nt_portfolio_ref(
        self,
        ref: Callable[[], object | None],
        cache_ref: Callable[[], object | None] | None = None,
    ) -> None:
        self._nt_portfolio_ref = ref
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        pa = PortfolioAccess.get_instance()
        pa.set_portfolio_ref(ref)
        # R3-D6 修复 (audit round3 2026-06-17): NT 1.227.0 Portfolio 不再暴露
        # cache/_cache 属性, 需同步注入 cache_ref 避免 _iter_portfolio_positions
        # 拿不到 cache → 漏算持仓.
        if cache_ref is not None:
            # BUG-DG-101 追修（PR #3549 审计）：同步落储到 guard 自身——原实现只转投
            # PortfolioAccess，_order_still_alive_in_cache 读 self._cache_ref 恒 None，
            # TTL 续期分支在生产永不可达（审计测试手工塞属性曾掩盖该死接线）。
            self._cache_ref = cache_ref
            pa.set_cache_ref(cache_ref)

    def on_trade(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        price: object,
        commission: object,
        trade_id: str,
        order_id: str,
        strategy_id: str = "",
    ) -> None:
        inst_str = str(instrument_id)
        with self._lock:
            today = cn_trading_day()
            if today != self._trade_date:
                self._today_buy_qty.clear()
                self._trade_date = today
                self._db_restore_failed = False
                self._today_buy_restore_dirty = False

            if side.upper() in ("BUY", "1"):
                if self._db_restore_failed:
                    self._today_buy_restore_dirty = True
                # J3-B2 EPG-02（2026-09-28）：累加侧与下方预扣递减同口径 int 归一 ——
                # 若上游传浮点成交量，float 会落库（SQLite REAL），重启恢复的
                # isinstance(qty, int) 校验失败 ⇒ 全天 sellable=0 锁卖（fail-closed
                # 可用性事故）。int 输入零行为变化。
                self._today_buy_qty[inst_str] = self._today_buy_qty.get(inst_str, 0) + int(quantity)

            today_buy = self._today_buy_qty.get(inst_str, 0)

            if order_id:
                # P0-003 修复（2026-05-22）：部分成交时按本次成交量【递减】在途
                # 预扣，仅当订单全部成交（剩余预扣 ≤ 0）才整条清除。
                # 旧实现首笔部分成交即 pop 整条预扣 → 订单剩余在途量对
                # _check_can_open_locked 的 pending 求和不可见 → 后续同标的 BUY 单
                # current+pending 少算 → 单标的仓位硬限制被静默穿透（见 P0-003）。
                # S-001 引入的 SELL 侧 _pending_sell_qty 预扣同源，一并按递减处理。
                _fill_qty = int(quantity)
                for _pending_map in (self._pending_buy_qty, self._pending_sell_qty):
                    _entries = _pending_map.get(inst_str)
                    if _entries and order_id in _entries:
                        _reserved, _ts = _entries[order_id]
                        _remaining = _reserved - _fill_qty
                        if _remaining > 0:
                            _entries[order_id] = (_remaining, _ts)
                            # P1H-013: 成交即证明订单活动（已在交易所撮合），标记活动单，
                            # 残量预扣不再被 TTL 误清（防 trade-before-accept 乱序漏标）。
                            self._active_order_ids.add(order_id)
                        else:
                            _entries.pop(order_id, None)
                            # P1H-013: 全部成交 → 预扣弹出，清除活动标记。
                            self._active_order_ids.discard(order_id)

            self._persist_today_buy(inst_str, today_buy)

    def get_sellable_qty(self, instrument_id: str) -> int:
        """可卖量 —— 委托单一权威实现 :meth:`_sellable_after_pending_locked` 的只读投影.

        审计 2026-09-13 (MS-A-08): 旧实现内联重算（第二套）—— 跨日只清
        ``_today_buy_qty`` 不重置 ``_db_restore_failed``, 且缺 EPG-01 的
        restore-fail fail-closed（DB 恢复失败 + 今日买入表空 → 全持仓按今日买入
        冻结）。本路径经 ``check_can_sell_t_plus_1`` 是 xtquant 便捷单
        (``epg_reserve=False``) **唯一** T+1 执行点（``risk_pipeline`` 回退分支）——
        与原子路径口径分裂 = 该路径可绕过 T+1 保护。统一委托后两口径逐字一致,
        ESCALATION-20260614-10 的在途卖单预扣同样由被委托方法承担。
        """
        # §11 A (期货 T+0): 期货当日可平, 可卖量不扣"今日买入"; A 股仍扣 (T+1).
        # 与 check_can_sell_and_reserve / check_can_sell_t_plus_1 同口径走 is_futures.
        apply_t_plus_1 = not _is_futures(instrument_id)
        with self._lock:
            sellable, _current, _today_buy, _pending = self._sellable_after_pending_locked(
                str(instrument_id), apply_t_plus_1=apply_t_plus_1
            )
            return sellable

    def check_can_sell_t_plus_1(
        self,
        instrument_id: str,
        quantity: int,
    ) -> tuple[bool, str]:
        # §11 A (期货 T+0): 期货当日可平, T+1 不适用 —— 与门控开关并列早返回放行
        # (复用 G0 唯一权威 is_futures, 禁在 guard 内自判 venue).
        #
        # G6(2026-09-17 资金不变式第二批): **国债逆回购同样早退**。
        # 逆回购是「融出资金」的特殊交易, 不走 T+1 可卖量口径 —— 其品种不在
        # 本 guard 的持仓表 / ``_today_buy_qty`` 里, 故 ``get_sellable_qty`` 恒 0,
        # 早退缺失时 ``quantity > 0`` 恒成立 ⇒ **首单即被误拒, 整条逆回购链路不可用**。
        # 同文件裸卖空谓词(:562 / :640)本就带 ``not _is_repo_instrument(...)`` 豁免,
        # 唯独本闸漏了(裁决建议书 §2.10 已实证机制成立)。
        #
        # 语义澄清(本轮实测, 修正建议书对 amount 的描述): ``reverse_repo`` 的
        # ``amount`` 是**张数**(``reverse_repo.py:326-327`` 明文「委托数量（张,
        # 1 张 = 100 元面值）」), 且在 ``:368`` 以 ``quantity=amount`` 直接透传,
        # 无需金额→股数换算 ⇒ 不存在「映射后 qty=0 故缺口不成立」的逃逸路径。
        #
        # 复用 :66 唯一权威委托函数(对齐 authority_sources.md「禁止同语义、双实现」;
        # 判定失败按非逆回购处理 = 保守, 不豁免 = 更严, 不放松)。
        if (
            _is_futures(instrument_id)
            or _is_repo_instrument(instrument_id)
            or not self._cfg.get_bool("risk.engine_position.t_plus_1_enabled", True)
        ):
            return True, ""

        sellable = self.get_sellable_qty(instrument_id)
        if quantity > sellable:
            inst_str = str(instrument_id)
            current = self.get_position(inst_str)
            with self._lock:
                today_buy = self._today_buy_qty.get(inst_str, 0)
            # 三态: current 未知时 display 落占位(可卖 0 已含 fail-closed 语义)
            reason = (
                f"T+1 限制: {instrument_id} 卖出 {quantity} 股 > 可卖 {sellable} 股 "
                f"（持仓={display(current)}, 今日买入={today_buy}, 今日买入须次日才可卖）"
            )
            self._logger.warning(reason)
            return False, reason
        return True, ""

    def get_all_positions(self) -> dict[str, int]:
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        return PortfolioAccess.get_instance().get_all_positions_multi_account()

    def get_all_positions_for_account(self) -> dict[str, int]:
        """**本 guard 所属账户**的非零仓位（债-15, 2026-09-14）.

        ``get_all_positions`` 是跨账户聚合视图(展示用); 紧急全平链路按账户
        逐户平仓必须用 per-account 视图, 否则同标的每账户各平一次(超额卖出/
        反向开仓)。账户键取本实例 ``self._account_id``(与装配侧 daily_loss_
        guards / engine_position_guards 同一业务账户键空间)。
        """
        from my_trader_pkg.position.portfolio_access import PortfolioAccess

        return PortfolioAccess.get_instance().get_all_positions_for_account(self._account_id)

    def close_db(self) -> None:
        pass

    def _on_max_position_changed(self, key: str, old_value: Any, new_value: Any) -> None:
        try:
            new_limit = int(new_value)
        except (ValueError, TypeError):
            self._logger.warning(
                "EnginePositionGuard: runtime 配置 max_position 无效: %s", new_value
            )
            return
        # 审计修复 (GLM-5.1 #790 BUG-005): 非正值拒绝。
        if new_limit <= 0:
            self._logger.warning(
                "EnginePositionGuard: runtime 配置 max_position 必须为正整数，拒绝: %d", new_limit
            )
            return
        # K-P0-1 对齐: 极大值等效于禁用守卫，限制热更新不得超过初始值的固定倍数
        # (与 DailyLossGuard/NetExposureGuard 同口径)。以 __init__ 记录的初始值为基准，
        # 防止逐次热更新棘轮式放大。
        _MAX_POSITION_MULTIPLIER = 10
        _initial = self._initial_default_max_position
        if _initial > 0 and new_limit > _initial * _MAX_POSITION_MULTIPLIER:
            self._logger.warning(
                "EnginePositionGuard: 热更新值 %d 超过初始值 %d 的 %d 倍，拒绝更新（防止静默禁用守卫）",
                new_limit,
                _initial,
                _MAX_POSITION_MULTIPLIER,
            )
            return
        with self._lock:
            self._default_max_position = new_limit
        self._logger.info("EnginePositionGuard: default_max_position 运行时更新为 %d", new_limit)

    # ── 快照接口（R8 工程债三项设计稿 §1，wiring 的 get_state/set_state 对） ──

    def get_state(self) -> dict[str, Any]:
        """捕获 runtime 收紧限额与降级标志（JSON-able）.

        状态面（设计稿 §1.2）：runtime 收紧的 ``_default_max_position``
        （``_initial_default_max_position`` 为复位基线不入）+ 降级标志。
        今买量 ``_today_buy_qty`` / 在途预扣 ``_pending_*_qty`` /
        活动单集合不入：今买量由 pool DB 权威重建（``_restore_from_db``），
        在途预扣内嵌 monotonic 时基（60s TTL，跨进程恢复无意义且不安全）。
        """
        with self._lock:
            return {
                "schema": "engine_position_guard.v1",
                "trade_date": self._trade_date.isoformat(),
                "default_max_position": self._default_max_position,
                "persist_failed": self._persist_failed,
                "db_restore_failed": self._db_restore_failed,
            }

    def set_state(self, data: dict[str, Any]) -> None:
        """恢复快照。日界锚校验（非当日拒绝）+ 限额热更新同口径上界校验.

        快照损坏 / 跨日 → ValueError（wiring 按「其余守卫恢复失败=告警降级」
        分级，设计稿 §1.5c）；限额越界走 warning + 保留现值（与
        ``_on_max_position_changed`` 同语义）。
        """
        if not isinstance(data, dict):
            raise ValueError(f"EnginePositionGuard.set_state 快照非 dict: {data!r}")
        try:
            snap_date = date.fromisoformat(str(data["trade_date"]))
        except (KeyError, ValueError) as e:
            raise ValueError(f"EnginePositionGuard.set_state trade_date 非法: {e}") from e
        if snap_date != cn_trading_day():
            raise ValueError(
                f"EnginePositionGuard.set_state 快照 trade_date={snap_date} 非当日"
                f"（{cn_trading_day()}），拒绝跨日恢复（日界锚守卫）"
            )
        try:
            new_limit = int(data["default_max_position"])
        except (KeyError, TypeError, ValueError) as e:
            raise ValueError(f"EnginePositionGuard.set_state 限额反序列化失败: {e}") from e
        if new_limit <= 0:
            raise ValueError(f"EnginePositionGuard.set_state 拒绝非正限额 {new_limit}")
        # 与 _on_max_position_changed 同口径上界（防静默禁用守卫棘轮）
        if (
            self._initial_default_max_position > 0
            and new_limit > self._initial_default_max_position * 10
        ):
            self._logger.warning(
                "EnginePositionGuard.set_state: %d 超过初始值 %d 的 10 倍，"
                "拒绝恢复该限额（保留现值）",
                new_limit,
                self._initial_default_max_position,
            )
            return
        with self._lock:
            self._default_max_position = new_limit
            self._persist_failed = bool(data.get("persist_failed", False))
            # v1 未包含完整今买量，历史标志不能覆盖本次 DB 恢复结果。
            # 正常完整重读或跨日才解除恢复失败，旧失败快照也不反向封死已恢复状态。
        self._logger.info("EnginePositionGuard.set_state: default_max_position=%d", new_limit)


# E-09 (2026-05-07 v3): 补回上次 commit f422c64e 截断丢失的 singleton + getter,
# risk_pipeline 把 EnginePositionGuard 列为 _CRITICAL_GUARDS, 缺 getter 会让 strict
# 模式启动 RuntimeError; execution_sender 也直接 import 此 getter.
from my_trader_pkg.common.singleton import threadsafe_lazy_with_shutdown

_get_engine_position_guard, _shutdown_engine_position_guard = threadsafe_lazy_with_shutdown(
    lambda: EnginePositionGuard(),
    shutdown=lambda g: g.close_db(),
)


def get_engine_position_guard() -> EnginePositionGuard:
    from my_trader_pkg.engine.engine_context import get_engine_context

    ctx = get_engine_context()
    guard = getattr(ctx, "engine_position_guard", None) if ctx is not None else None
    if guard is not None:
        return guard
    return _get_engine_position_guard()


def shutdown_engine_position_guard() -> None:
    _shutdown_engine_position_guard()


__all__ = [
    "EnginePositionGuard",
    "get_engine_position_guard",
    "shutdown_engine_position_guard",
]
