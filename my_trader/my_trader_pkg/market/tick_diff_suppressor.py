"""TickDiffSuppressor —— 行情差分 + 节流 + 事件发布

把 NautilusTrader / Huaxin 内部事件转发给 Web 进程的 IPC 通道.
核心功能：
  - :class:`EventBridge`: 业务事件→IPC消息转换与推送
  - 行情差分：相同 (last, bid, ask, bsize, asize) 不推
  - 行情节流：同一标的最快 ``quote_min_interval_ns`` 推一次（默认 100ms = 10Hz）
  - Per-instrument 状态：单进程一份 dict；按 instrument_id 索引

审计日志
--------
所有命令执行结果写入 ``logs/commands.log``，格式：
    ``{iso_ts} | {cmd} | {args_json} | {success} | {error}``
"""

from __future__ import annotations

import logging
import threading
from typing import Any

from my_trader_pkg.common.clock import clock
from my_trader_pkg.common.clock_skew import tracker as _clock_skew_tracker
from my_trader_pkg.env_utils import env_bool, env_str
from my_trader_pkg.ipc import messages
from my_trader_pkg.ipc.engine_server import EngineIPCServer
from my_trader_pkg.common.profiling import profile_block as _profile_block
from my_trader_pkg.execution.tca import engine as _tca_engine

# Level2 录制器（lazy-init；只有 MT_RECORD_QUOTES=1 才实例化）
_quote_recorder: Any = None
_recorder_init_failed: bool = False


def _default_quotes_dir() -> Any:
    """录制默认目录 —— 与读取端 historical._root_dir() 同基准（绝对路径）.

    BUG-E2-304 (E 组二轮审计 2026-08-17): 原默认值 "data/quotes" 按进程 CWD
    解析, 读取端恒指 ``<my_trader>/data/quotes`` —— 引擎从非 my_trader 目录
    启动时录制数据对读取端不可见 (静默零历史)。统一为 __file__ 锚定的绝对路径。
    """
    from pathlib import Path

    return Path(__file__).resolve().parent.parent.parent / "data" / "quotes"


def _maybe_init_recorder() -> Any:
    global _quote_recorder, _recorder_init_failed
    if _quote_recorder is not None:
        return _quote_recorder
    if _recorder_init_failed:
        return None
    if not env_bool("MT_RECORD_QUOTES"):
        return None
    try:
        import sys
        from pathlib import Path

        scripts_dir = Path(__file__).resolve().parent.parent.parent / "scripts"
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        from market_recorder import Level2Recorder

        out_dir = env_str("MT_HIST_DIR", str(_default_quotes_dir()))
        _quote_recorder = Level2Recorder(output_dir=out_dir)
        # E-B2 修复 (audit 2026-08-15): 实例化后必须 start() 启动 flush 线程,
        # 否则记录只积在内存 deque (满 maxlen 静默丢行), 磁盘永远零产出。
        _quote_recorder.start()
        _view = _record_subscription_view
        logger.info(
            "行情录制器已启用 (output=%s) —— D-8 录制集合语义: 已关注标的全字段"
            " + 策略订阅/allowlist 标的最小字段; 其余不录 (订阅视图 %s 项, "
            "allowlist %d 项)",
            out_dir,
            len(_view) if _view is not None else "未注册",
            len(_record_allowlist()),
        )
        return _quote_recorder
    except Exception as e:
        logger.warning(
            "行情录制器初始化失败: %s\n"
            "如需重新启用，请重启进程并确保 MT_RECORD_QUOTES=1 且 market_recorder 模块可导入.",
            e,
            exc_info=True,
        )
        _recorder_init_failed = True
        return None


def stop_quote_recorder() -> None:
    """盲审 F-005 (2026-08-15): 引擎关停时 flush 剩余缓冲.

    flush 线程是 daemon, 进程退出会直接丢弃最后 ≤60s 未落盘缓冲;
    关停序列调本方法补最后一刷。

    审计 F-001 (PR#3383 合并后独立审计, 2026-08-15): stop 后必须复位模块级
    ``_quote_recorder`` —— 否则关停窗口内继续流入的 quote 会 record 进
    已无 flush 线程的死 buffer（进程退出即丢）。复位后若仍有 quote 到达,
    ``_maybe_init_recorder`` 会重建全新活实例续录（part 序号经
    ``_scan_max_part_seq`` 续号, 不覆盖既有数据）。
    """
    global _quote_recorder
    rec = _quote_recorder
    if rec is None:
        return
    _quote_recorder = None
    try:
        rec.stop()
    except Exception as e:
        logger.warning("行情录制器关停失败: %s", e)


# D-8 (行情热路径设计集 §8): 录制门控 —— 主开关 MT_RECORD_QUOTES 语义从
# 「全市场」收窄为「录制集合」= watch-list ∪ 策略订阅集 ∪ 显式 allowlist。
# 未关注标的的早退录制 (本函数) 只放行订阅集/allowlist 命中者; 已关注标的
# 仍走 publish_quote 全字段路径 (watch 已把关)。
_record_subscription_view: set[str] | None = None
_record_allowlist_cache: frozenset[str] | None = None


def set_record_subscription_view(view: set[str] | None) -> None:
    """注册策略订阅集共享视图 (adapter 权威源 ``_xt_subscriptions`` 的
    mutable view, 零拷贝共享 —— 权威源唯一, 非第二实现)。

    收敛注记: 若 D-3 转换闸落地, 其放行集与本视图同源于
    ``xtdata_client._xt_subscriptions``, 不另建第三份。
    """
    global _record_subscription_view
    _record_subscription_view = view


def _record_allowlist() -> frozenset[str]:
    """``MT_RECORD_INSTRUMENTS`` 显式 allowlist (逗号分隔 venue 形代码,
    如 ``600000.SH,000001.SZ``); 解析一次缓存。"""
    global _record_allowlist_cache
    if _record_allowlist_cache is None:
        raw = env_str("MT_RECORD_INSTRUMENTS", "")
        _record_allowlist_cache = frozenset(x.strip() for x in raw.split(",") if x.strip())
    return _record_allowlist_cache


def _record_extra_allowed(instrument_id: str) -> bool:
    """D-8: 早退分支 (未关注标的) 录制门控 = allowlist ∪ 策略订阅集。"""
    if instrument_id in _record_allowlist():
        return True
    view = _record_subscription_view
    return view is not None and instrument_id in view


def record_quote_event(event: Any) -> None:
    """审计 F-006 (PR#3383 合并后独立审计): watch-list 门控之外的行情也进录制。

    录制器此前只挂 ``publish_quote`` 内, 而 ``uds_connector._on_quote`` 对
    未关注标的在入口早退 —— headless / 前端未订阅时 ``MT_RECORD_QUOTES=1``
    仍零录制。本函数从 NT 事件直接提取 top-of-book 标量, 供早退分支调用;
    已关注标的仍走 ``publish_quote`` 的全字段路径, 不双录。

    第二轮 (盲审 B2-5 订正): extras 缓存（last_price/volume/turnover）由
    行情适配器全市场写入、无 watch 门控 —— 本路径同样可读, 尽量补齐
    成交侧字段; depth 数组对未关注标的不缓存（_on_book_depth 分片/门控
    早退）, 未关注行深度为空是已知边界。

    录制未开启时快速返回（两次模块级判空 + 一次 env 读, 近零开销）。
    """
    if _quote_recorder is None and not _recorder_init_failed and not env_bool("MT_RECORD_QUOTES"):
        return
    rec = _maybe_init_recorder()
    if rec is None:
        return
    try:
        inst = getattr(event, "instrument_id", None)
        if inst is None:
            return
        # D-8: 未关注标的只录「录制集合」命中者 (订阅集 ∪ allowlist);
        # 误开 MT_RECORD_QUOTES 不再全市场灌盘 (26k 标的/s → ~1k 量级)。
        if not _record_extra_allowed(str(inst)):
            return
        row: dict[str, Any] = {
            "instrument_id": str(inst),
            "timestamp_ns": int(getattr(event, "ts_event", 0) or 0),
            "bid_price": getattr(event, "bid_price", None),
            "ask_price": getattr(event, "ask_price", None),
            "bid_size": getattr(event, "bid_size", None),
            "ask_size": getattr(event, "ask_size", None),
        }
        try:
            from my_trader_pkg.adapters.quote_extras_cache import get_extras

            extras = get_extras(str(inst))
            if extras:
                for k in ("last_price", "volume", "turnover"):
                    v = extras.get(k)
                    if v:
                        row[k] = v
        except Exception as e:
            logger.debug("录制未关注行情 extras 读取失败 (按缺失处理): %s", e)
        rec.record(row)
    except Exception as e:
        logger.debug("录制未关注行情失败: %s", e)


logger = logging.getLogger(__name__)

_QUOTE_CLOCK_SKEW_SAMPLE_RATE = 100  # 每 N 条 quote 采一次 clock skew


def _quantize_value(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, float):
        return round(v, 4)
    return v


# ======================================================================
# EventBridge：事件发布 + 行情差分/节流
# ======================================================================


class EventBridge:
    """把业务事件转成 IPC 消息并推给 :class:`EngineIPCServer`.

    所有 ``publish_*`` 方法**线程安全且非阻塞**，可以直接在交易热路径里调用.

    行情 (``publish_quote``) 与其它事件不同：行情频率极高（数千标的 × 100Hz+），
    全量推会吃满 UDS 通道.这里实现差分 + 节流：

      - **差分**：相同 (last_price, bid_price, ask_price, bid_size, ask_size) 不推
      - **节流（MKT-003 如实口径, 2026-10-01）**：实际判据为
        ``sig==prev AND 距上次 < quote_min_interval_ns`` 才丢弃 —— 即
        **未变化的行情最慢 10Hz 重推一次（心跳式）**，**变化中的行情不受
        10Hz 上限约束**（每条变化即推）。旧文案「同一标的最快 100ms 推一次」
        描述失真（探针实证 unchanged@+200ms 重推 / changed@+10ms 即推）。
      - **Per-instrument 状态**：单进程一份 dict；按 instrument_id 索引

    若需要"未变也定期心跳推"以让前端确认链路活着，未来可加 ``heartbeat_interval``；
    当前不做 —— Web 进程已经从 ``EVT_DASHBOARD_METRICS`` 知道 Engine 心跳.
    """

    def __init__(
        self,
        ipc_server: EngineIPCServer,
        *,
        quote_min_interval_ns: int = 100_000_000,  # 100ms = 10Hz / instrument
        quote_state_max_instruments: int = 5000,
    ) -> None:
        # D-5: publish_quote 状态锁获取超时 (秒). 语义见 publish_quote 内注释.
        self._QUOTE_LOCK_ACQUIRE_TIMEOUT_SEC: float = 0.002
        self._ipc = ipc_server
        self._quote_min_interval_ns = quote_min_interval_ns
        self._quote_state_max_instruments = quote_state_max_instruments
        # NautilusBridgeActor 早期过滤接入点: 拿 IPCServer 的 watch-list,
        # 不出 publish_quote 内的 diff/throttle / state 维护. xtquant 全推 26k+
        # 标的, 全走 diff/throttle 是 ~2.4M op/min 的纯无效 CPU. 复用同一 set
        # 对象 (mutable, 共享视图); subscribe_instruments 在 ipc_server 上做
        # ``.add()`` / ``.discard()``, 这里立刻看到.
        self._watched_instruments: set[str] = (
            ipc_server._watched_instruments
            if hasattr(ipc_server, "_watched_instruments")
            else set()
        )
        # instrument_id → (last_emit_ns, last_price_tuple)
        self._quote_state: dict[str, tuple[int, tuple]] = {}
        self._quote_state_lock = threading.Lock()
        # R2-5.3 行情通道观测：让 /api/health 区分 Engine 在线行情活跃 / 在线断流 / 离线.
        # 这些字段被 EventBridge.get_quote_metrics() 快照后由 Engine 进程的 _metrics_loop
        # 注入 EVT_DASHBOARD_METRICS.quote_channel 推给 Web.
        self._quote_emit_count = 0
        self._quote_drop_count = 0  # 被差分+节流过滤掉的总数
        # D-5: 锁竞争超时丢帧独立计数 —— 与 diff/throttle 丢弃语义不同
        # (静默丢行情且不可观测的正确性隐患), 必须分开暴露.
        self._quote_lock_drop_count = 0
        self._quote_lock_drop_warn_ns = 0
        self._quote_last_emit_ns = 0
        # KlineBarAggregator publish 路径异常累计计数, 用于 ``publish_quote``
        # 节流 WARNING 日志 (头 3 次 + 之后每 1000 次记一行, 避免 prod 静默
        # 或洪水).
        self._kline_agg_err_count: int = 0
        self._daily_loss_guard: Any = None
        self._daily_loss_guards: dict[str, Any] = {}
        self._liquidity_monitor: Any = None
        self._liquidity_sample_counter: int = 0
        # SED-HX-301（2026-08-17）: SEG/IRV 桥接已随死调用删除，两属性仅作登记面
        self._sector_exposure_guard: Any = None
        self._investment_restriction_validator: Any = None
        self._fof_manager: Any = None

    def set_daily_loss_guard(self, guard: Any) -> None:
        """注入 DailyLossGuard 实例，行情更新时自动触发 breach 检查.

        由 engine_assembly（wire_multi_account_guards）在 DailyLossGuard
        创建后调用.保留兼容单 guard 路径（向后兼容）.
        """
        self._daily_loss_guard = guard

    def set_daily_loss_guard_for_account(self, account_id: str, guard: Any) -> None:
        """按账户注入 DailyLossGuard 实例.

        每个 exec_client 的 guards 独立累计后，通过此方法注册到 EventBridge，
        行情推送时触发所有账户的 breach 检查.
        """
        self._daily_loss_guards[account_id] = guard
        logger.info(
            "EventBridge 已注册账户 %s 的 DailyLossGuard | pnl=%s breached=%s",
            account_id,
            guard.total_pnl,
            guard.breached,
        )

    def is_instrument_watched(self, instrument_id: str) -> bool:
        """前端 watch-list 命中检查. ``NautilusBridgeActor._on_quote /
        _on_book_depth`` 入口处调, 不在 watch-list 直接早 return, 避免每秒
        几万 tick 都走 ``nt_quote_tick_to_wire`` + ``publish_quote`` 的
        diff/throttle/state 维护.

        watch-list 为空时返回 False (zero-trust: 没人订阅就别推), 由前端通过
        ``CMD_SUBSCRIBE_INSTRUMENTS`` 显式纳入. web_monitor 的
        ``_opportunistic_subscribe`` 在 ``/api/quotes/{id}`` /
        ``/api/kline/bars`` 命中时自动调.
        """
        return instrument_id in self._watched_instruments

    def set_liquidity_monitor(self, monitor: Any) -> None:
        """注入 LiquidityRiskMonitor 实例，行情更新时按采样率喂 update_quote."""
        self._liquidity_monitor = monitor

    def set_sector_exposure_guard(self, guard: Any) -> None:
        # SED-DG-403/DOC-DG-404（2026-08-17 D 组三轮审计勘误）：原 docstring 称「每次
        # publish_position_update 时喂 market_value」——#3525 已删除该喂数消费段，本 setter
        # 现为「只写不读」登记面（SEG 无状态、实时读 PositionStore，无需喂数）。
        """注入 SectorExposureGuard 实例（登记面；SEG 仓位实时读 PositionStore）。"""
        self._sector_exposure_guard = guard

    def set_investment_restriction_validator(self, validator: Any) -> None:
        """注入 InvestmentRestrictionValidator 实例（登记面）.

        SED-HX-301（2026-08-17）: 原 publish_position_update 时的持仓同步桥接
        已随死调用删除，本 setter 仅作登记，不再触发任何喂数。
        """
        self._investment_restriction_validator = validator

    def publish_order_event(self, order: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_ORDER_UPDATE, order)

    def publish_tca(self, record: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_TCA_UPDATE, record)

    def publish_attribution(self, snapshot: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_ATTRIBUTION_UPDATE, snapshot)

    def publish_position_update(self, position: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_POSITION_UPDATE, position)
        # SED-HX-301 (2026-08-17): 原此处有 SEG/IRV update_position 桥接 + INT-10
        # 期货前置排除(_is_futures_inst)。因 EventBridge 的 SEG/IRV setter 生产
        # 零调用(恒 None, 整段不可达)已随死调用一并删除; 若将来恢复桥接, INT-10
        # 的 CTP 期货显式排除(account_id 前缀 + futures_helpers.is_futures 权威源)
        # 必须一并恢复, 勿回到「avg_entry_price 恰好为 0」的侥幸正确。

    def publish_strategy_status(self, status: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_STRATEGY_STATUS, status)

    def publish_dashboard_metrics(self, metrics: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_DASHBOARD_METRICS, metrics)

    def publish_algo_update(self, algo: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_ALGO_UPDATE, algo)

    def publish_backtest_update(self, job: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_BACKTEST_UPDATE, job)

    def publish_conditional_update(self, cond: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_CONDITIONAL_UPDATE, cond)

    def publish_alert(self, alert: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_ALERT, alert)

    def publish_nav_update(self, nav_payload: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_NAV_UPDATE, nav_payload)

    def publish_account_status(self, account_status: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_ACCOUNT_STATUS, account_status)

    def publish_replay(self, replay: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_REPLAY, replay)

    def publish_replay_done(self, replay: dict[str, Any]) -> None:
        self._ipc.publish_event(messages.EVT_REPLAY_DONE, replay)

    def check_all_daily_loss_guards(self) -> None:
        """E-B1 (audit 2026-08-15, E 组预审): 周期兜底驱动日亏浮亏检查.

        ``check_unrealized_breach`` 此前唯一驱动点是 ``publish_quote`` —— 前端
        watch-list 门控让未关注标的走不到那里, headless / 前端未订阅时
        breach 检查彻底停摆。引擎侧周期 loop 调本方法, 保证全仓标的的浮亏
        breach 检查不受 watch-list / 行情频度影响。单 guard 内部自带 1s 节流,
        周期调用无额外成本; 异常不阻断其余账户 (fail-open 于告警链, 与
        publish_quote 内联路径同语义)。
        """
        if self._daily_loss_guards:
            for guard in self._daily_loss_guards.values():
                try:
                    guard.check_unrealized_breach()
                except Exception as e:
                    logger.debug(
                        f"DailyLossGuard check_unrealized_breach failed for {getattr(guard, '_account_id', '?')}: {e}"
                    )
        elif self._daily_loss_guard is not None:
            try:
                self._daily_loss_guard.check_unrealized_breach()
            except Exception as e:
                logger.debug(f"DailyLossGuard check_unrealized_breach failed: {e}")

    def publish_quote(self, quote: dict[str, Any]) -> bool:
        """差分 + 节流后推一条行情.

        Returns
        -------
        bool
            True 表示真的推了；False 表示被差分/节流过滤掉.

        Notes
        -----
        热路径每条 quote 都会经过这里，所以避免：
          - 重新构造大对象
          - 阻塞式 I/O

        JSON 编码（encode_frame）已通过 EngineIPCServer.publish_event 的
        call_soon_threadsafe 推迟到事件循环线程执行，本方法仅做轻量差分检查.

        P6 热路径 Profile：通过 ``_profile_block`` 上下文管理器自动记录耗时.
        仅在 ``MT_PROFILE_HOT_PATHS=1`` 时生效（默认零开销）.
        """
        with _profile_block("bridge.publish_quote"):
            inst = quote.get("instrument_id")
            if not inst:
                return False
            ts = int(quote.get("timestamp_ns") or 0)
            sig = (
                _quantize_value(quote.get("last_price")),
                _quantize_value(quote.get("bid_price")),
                _quantize_value(quote.get("ask_price")),
                _quantize_value(quote.get("bid_size")),
                _quantize_value(quote.get("ask_size")),
            )
            # D-5: 原为 acquire(blocking=False) —— 华鑫回调线程时代的防御遗留,
            # 但若未来引入任何数据线程, 非阻塞失败即静默丢行情且与 diff/throttle
            # 丢弃混在同一计数不可观测. 改 2ms 超时: 稳态无竞争立即成功(单线程
            # 下 timeout 不产生任何等待), 真竞争 2ms 内等到锁不丢帧, 超时才丢且
            # 走独立计数 + 节流告警. 临界区内无 IO/await, 最坏持锁为 dict 操作
            # 微秒级, 2ms 上界足够宽.
            if not self._quote_state_lock.acquire(timeout=self._QUOTE_LOCK_ACQUIRE_TIMEOUT_SEC):
                self._quote_drop_count += 1
                self._quote_lock_drop_count += 1
                now_ns = clock.perf_ns()
                if now_ns - self._quote_lock_drop_warn_ns > 60_000_000_000:
                    self._quote_lock_drop_warn_ns = now_ns
                    logger.warning(
                        "publish_quote 状态锁竞争超时丢帧 (累计 %d, 近 60s 再告警): "
                        "行情线程被阻塞 >2ms, 检查新增数据线程/临界区扩张",
                        self._quote_lock_drop_count,
                    )
                return False
            try:
                prev = self._quote_state.get(inst)
                if prev is not None:
                    prev_ts, prev_sig = prev
                    if sig == prev_sig and (ts - prev_ts) < self._quote_min_interval_ns:
                        self._quote_drop_count += 1
                        return False
                self._quote_state.pop(inst, None)
                self._quote_state[inst] = (ts, sig)
                self._quote_emit_count += 1
                self._quote_last_emit_ns = ts
                should_sample_skew = self._quote_emit_count % _QUOTE_CLOCK_SKEW_SAMPLE_RATE == 0
                if len(self._quote_state) > self._quote_state_max_instruments:
                    excess = len(self._quote_state) - self._quote_state_max_instruments
                    for _ in range(excess):
                        try:
                            oldest_key = next(iter(self._quote_state))
                        except StopIteration:
                            break
                        del self._quote_state[oldest_key]
            finally:
                self._quote_state_lock.release()
            if should_sample_skew and ts > 0:
                _clock_skew_tracker.observe(ts, source="quote")
            from my_trader_pkg.adapters.common.metric_helper import (
                inc_quotes_received,
                observe_quote_e2e_latency,
                observe_quote_ingress,
            )

            inc_quotes_received()
            if should_sample_skew:
                exchange = quote.get("exchange") or "unknown"
                # ts 是墙钟域 epoch ns（xtdata_converter ms→ns；clock_skew 亦以
                # wall_ns 对拍同源），「now」必须同域相减——用 perf_ns（任意原点）
                # 相减恒为天文负值被 max(0,·) 钳 0，e2e/ingress 生产端成死数
                # （2026-10-24 24h 审计修复；同族 observe_quote_to_order 同口径）。
                now_ns = clock.wall_ns()
                ingress_ns = max(0, now_ns - ts) if ts > 0 else 0
                observe_quote_ingress(float(ingress_ns), exchange)
                e2e_ms = max(0.0, (now_ns - ts) / 1e6) if ts > 0 else 0.0
                observe_quote_e2e_latency(e2e_ms)
            try:
                _tca_engine.on_quote(quote)
            except Exception as e:
                logger.debug(f"TCA on_quote failed: {e}")
            inst_id = quote.get("instrument_id")
            if inst_id:
                # E-B1: 与周期兜底共享同一实现, 语义单源 (行情驱动快路径保留).
                self.check_all_daily_loss_guards()
            rec = _maybe_init_recorder()
            if rec is not None:
                try:
                    rec.record(quote)
                except Exception as e:
                    logger.debug(f"quote record failed: {e}")
            if self._liquidity_monitor is not None:
                self._liquidity_sample_counter += 1
                if self._liquidity_sample_counter % _QUOTE_CLOCK_SKEW_SAMPLE_RATE == 0:
                    try:
                        inst_id = quote.get("instrument_id")
                        bid = quote.get("bid_price")
                        ask = quote.get("ask_price")
                        last_px = quote.get("last_price")
                        vol = quote.get("volume") or quote.get("last_volume") or 0
                        if inst_id and bid and ask and last_px:
                            self._liquidity_monitor.update_quote(
                                inst_id,
                                bid=float(bid),
                                ask=float(ask),
                                last=float(last_px),
                                volume=float(vol),
                            )
                    except Exception as e:
                        logger.debug(f"LiquidityRiskMonitor update_quote failed: {e}")
            self._ipc.publish_event(messages.EVT_QUOTE_UPDATE, quote)

            # 服务端多周期 K 线增量: KlineBarAggregator 同一 quote 一次推 0~N
            # 条 (1m / 5m / 15m / 30m / 60m / 1d), 每个周期独立节流.
            # publish_quote 已经吃过 10Hz / instrument 节流, aggregator 在此之上
            # 再叠 1Hz / (instrument, period) 节流, 跨 bucket 边界立即推.
            # 失败任何环节都不阻断 quote 主流程, 但要看得见:
            # - 首次 3 次 + 之后每 1000 次走 WARNING 带 exc_info, 防 prod 永远
            #   debug 静默; 中间走 DEBUG.
            try:
                from my_trader_pkg.market.kline_bar_aggregator import get_default_aggregator

                for bar in get_default_aggregator().on_quote(quote):
                    self._ipc.publish_event(messages.EVT_KLINE_UPDATE, bar)
            except Exception as e:  # 聚合失败绝不能让 quote_update 整体回退
                self._kline_agg_err_count += 1
                if self._kline_agg_err_count <= 3 or self._kline_agg_err_count % 1000 == 0:
                    logger.warning(
                        "KlineBarAggregator publish 异常 (吞, 累计 %d 次): %s",
                        self._kline_agg_err_count,
                        e,
                        exc_info=True,
                    )
                else:
                    logger.debug(
                        "KlineBarAggregator publish 异常 #%d: %s",
                        self._kline_agg_err_count,
                        e,
                    )

            return True

    def flush_kline_close_bars(self, now_ns: int) -> int:
        """收盘封板推送（BUG-XTC-106，XTC 一轮 / XTCS-041）.

        由引擎 metrics 循环在 15:00:05 后每日一次调用：对全部 K 线桶
        绕过节流强制推 ``EVT_KLINE_UPDATE``，保证当日最后一根 bar 的
        close = 真实收盘价（此前最后一分钟同桶距上次推送 <1s 时收盘价
        只留内存桶）。失败吞下不抛（封板失败仅损失一次推送，不影响主链）。
        """
        try:
            from my_trader_pkg.market.kline_bar_aggregator import get_default_aggregator

            bars = get_default_aggregator().flush_final_bars(now_ns)
            for bar in bars:
                self._ipc.publish_event(messages.EVT_KLINE_UPDATE, bar)
            if bars:
                logger.info("KlineBarAggregator 收盘封板已推送 %d 条 bar", len(bars))
            return len(bars)
        except Exception as e:
            logger.warning("KlineBarAggregator 收盘封板推送失败 (吞): %s", e)
            return 0

    def get_quote_metrics(self) -> dict[str, Any]:
        """R2-5.3 行情通道观测快照，供 _metrics_loop 周期性上报.

        Returns
        -------
        dict
            ``emit_count`` —— 累计推送数（差分节流通过的）
            ``drop_count`` —— 累计被差分/节流丢弃数
            ``lock_drop_count`` —— D-5: 状态锁竞争超时丢弃数（正常应恒为 0）
            ``active_instruments`` —— 已发过快照的 instrument 数
            ``last_emit_ns`` —— 最近一次成功推送的 quote.timestamp_ns（不是 wall clock）
        """
        with self._quote_state_lock:
            return {
                "emit_count": self._quote_emit_count,
                "drop_count": self._quote_drop_count,
                "lock_drop_count": self._quote_lock_drop_count,
                "active_instruments": len(self._quote_state),
                "last_emit_ns": self._quote_last_emit_ns,
            }
