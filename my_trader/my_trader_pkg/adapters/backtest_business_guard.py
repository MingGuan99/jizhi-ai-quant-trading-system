"""业务回测守卫：A 股涨跌停锁板 + T+1 强制（策略层 pre-submit 校验）.

对应 ``backtest_validation_sop.md`` §三「A 股业务回测三大缺口」中的两条：
  1. 涨跌停封板不感知 —— NT BacktestEngine bar 撮合不感知封板，
     市价买单在涨停封板仍全额成交（高估入场）、市价卖单在跌停封板仍全额成交
     （高估下行保护）。本守卫在 submit_order 前拒绝封板反向单
     （H-B1 修复: close 触及板价即拒, 对齐实盘对手价口径, 不限一字板）。
  2. T+1 未在回测主路径强制 —— A 股当日买入须次日才可卖，NT 回测不感知此约束，
     策略可当日回转卖出（高估资金利用率）。本守卫按成交回报累加今日买入量，
     拒绝卖出超过「持仓 - 今日买入 - 在途卖单」的部分
     （H-B2 修复: 在途卖单扣减对齐实盘 engine_position_guard S-001 口径）。

设计原则：
  - **纯 Python 值接口**：核心方法接受 ``instrument_id: str`` / ``float`` 价格 / ``int`` 数量，
    不依赖 NT 对象，可独立单测（无需起 BacktestEngine 子进程）。
  - **opt-in**：构造时通过 ``t_plus_1_enabled`` / ``limit_board_check_enabled`` 开关控制，
    默认均开；backtest_runner 通过 ``MT_BACKTEST_BUSINESS_GUARD`` env 门控是否实例化。
  - **graceful degradation**：无 bar 数据 / 无涨跌停价时跳过对应检查（不阻断），
    避免数据缺失导致回测卡死。

用法（策略层）::

    guard = BacktestBusinessGuard()
    # on_bar 时喂最新 bar
    guard.update_bar(iid_str, bar.high.as_double(), bar.low.as_double(),
                     bar.close.as_double(), bar.ts_event)
    # on_order_filled 时喂成交回报（驱动 T+1 累加）
    guard.on_order_filled(iid_str, event.order_side.name,
                          int(event.last_qty), event.ts_event)
    # submit_order 前 pre-submit 校验
    ok, reason = guard.check_submit(iid_str, "SELL", qty, position_total=current_pos)
    if not ok:
        self.log.warning(reason)
        return
    self.submit_order(order)

涨跌停价来源：构造时传入 ``instrument_limits``（``{instrument_id: (upper_limit, lower_limit)}``），
由调用方从日线 pre_close × 涨跌停比例计算（复用 ``xtquant.get_instrument_detail`` PreClose
或日线 bar.pre_close，详见 backtest_validation_sop.md §二「除权日数据污染」教训）。
"""

from __future__ import annotations

import math as _math
from datetime import datetime

from my_trader_pkg.common.tz_utils import CN_TZ


class BacktestBusinessGuard:
    """回测业务守卫：涨跌停锁板 + T+1 强制.

    MED-01 修复 (2026-07-16): opt-in 契约 —— 策略层必须主动调用本守卫方法才生效,
    engine 层不强制拦截。未调用的策略涨跌停/T+1 校验完全不生效。具体而言:
      - 策略须在 ``on_bar`` 调 ``update_bar`` 喂最新 bar、在 ``on_order_filled`` 调
        ``on_order_filled`` 喂成交回报、在 ``submit_order`` 前调 ``check_submit`` pre-submit 校验;
      - backtest_runner 仅负责实例化守卫并挂到 strategy (``MT_BACKTEST_BUSINESS_GUARD=1``),
        不在 engine 撮合层注入拦截; 若策略未调用上述方法, 守卫状态为空, 所有检查
        graceful 放行 (等同未启用)。

    状态：
      - ``_latest_bars``：每标的最新 bar（high/low/close/ts_event）
      - ``_today_buy_qty``：每标的今日买入量（T+1 累加，日期变更清零）
      - ``_current_trading_day``：当前交易日（YYYY-MM-DD，用于检测日期翻转）
    """

    def __init__(
        self,
        *,
        t_plus_1_enabled: bool = True,
        limit_board_check_enabled: bool = True,
        instrument_limits: dict[str, tuple[float, float]] | None = None,
    ) -> None:
        self._t_plus_1_enabled = t_plus_1_enabled
        self._limit_board_check_enabled = limit_board_check_enabled
        # instrument_id -> (upper_limit, lower_limit)
        self._instrument_limits: dict[str, tuple[float, float]] = instrument_limits or {}
        # instrument_id -> (high, low, close, ts_event_ns, volume)
        # L-04 修复 (2026-07-16): 增加 volume 字段, 一字板判定需 volume > 0 才成立
        self._latest_bars: dict[str, tuple[float, float, float, int, float | None]] = {}
        # instrument_id -> 今日买入量（股）
        self._today_buy_qty: dict[str, int] = {}
        self._current_trading_day: str = ""

    # ── 状态喂入 ────────────────────────────────────────────────────────

    def set_instrument_limits(
        self, instrument_id: str, upper_limit: float, lower_limit: float
    ) -> None:
        """设置单标的涨跌停价（由调用方从 pre_close × 比例计算后注入）."""
        self._instrument_limits[instrument_id] = (upper_limit, lower_limit)

    def update_bar(
        self,
        instrument_id: str,
        high: float,
        low: float,
        close: float,
        ts_event: int,
        volume: float | None = None,
    ) -> None:
        """喂入最新 bar（策略 on_bar 调用），同时检测日期翻转清零 T+1.

        L-04 修复 (2026-07-16): volume 可选参数用于一字板判定校验.
        ``volume=None`` 表示调用方未提供成交量, 守卫将跳过成交量校验 (旧行为);
        ``volume=0`` 表示当日无成交 (停牌/低流动性), 即使 high==low 也不应判为一字板.
        """
        self._latest_bars[instrument_id] = (high, low, close, ts_event, volume)
        day = _trading_day_from_ns(ts_event)
        if self._current_trading_day and day != self._current_trading_day:
            self._reset_t_plus_1()
        self._current_trading_day = day

    def on_order_filled(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        ts_event: int,
    ) -> None:
        """喂入成交回报（策略 on_order_filled 调用），BUY 累加今日买入量."""
        day = _trading_day_from_ns(ts_event)
        if self._current_trading_day and day != self._current_trading_day:
            self._reset_t_plus_1()
        self._current_trading_day = day
        if side.upper() == "BUY":
            self._today_buy_qty[instrument_id] = (
                self._today_buy_qty.get(instrument_id, 0) + quantity
            )

    # ── pre-submit 校验 ─────────────────────────────────────────────────

    def check_submit(
        self,
        instrument_id: str,
        side: str,
        quantity: int,
        *,
        position_total: int = 0,
        pending_sell_qty: int = 0,
    ) -> tuple[bool, str]:
        """submit_order 前的业务校验.

        Args:
            instrument_id: 标的代码（如 ``"002261.SZ"``）
            side: ``"BUY"`` / ``"SELL"``
            quantity: 拟下单数量（股）
            position_total: 当前总持仓（股），T+1 卖出校验用
            pending_sell_qty: 在途卖单未成交量合计（股），T+1 可卖量扣减用
                （H-B2 修复 2026-08-15: 对齐实盘 ``engine_position_guard`` 口径
                ``可卖 = 持仓 - 今日买入 - 在途卖单``, 在途预扣与 T+1 独立恒生效
                —— S-001; 默认 0 保持旧口径兼容）。

        Returns:
            ``(True, "")`` 放行；``(False, reason)`` 拒绝并附原因。
        """
        side_u = side.upper()

        # 1) 涨跌停封板校验
        if self._limit_board_check_enabled:
            ok, reason = self._check_limit_board(instrument_id, side_u)
            if not ok:
                return False, reason

        # 2) T+1 + 在途卖单校验（仅卖出侧）
        if self._t_plus_1_enabled and side_u == "SELL":
            today_buy = self._today_buy_qty.get(instrument_id, 0)
            sellable = max(0, position_total - today_buy - pending_sell_qty)
            if quantity > sellable:
                return False, (
                    f"T+1/在途卖单限制: {instrument_id} 卖出 {quantity} 股 > 可卖 {sellable} 股"
                    f"（持仓={position_total}, 今日买入={today_buy}, "
                    f"在途卖单={pending_sell_qty}, 当日买入须次日才可卖）"
                )

        return True, ""

    # ── 内部实现 ────────────────────────────────────────────────────────

    def _check_limit_board(self, instrument_id: str, side: str) -> tuple[bool, str]:
        """涨跌停封板校验: close 触及板价即拒 (对齐实盘 validate_limit_board 口径).

        H-B1 修复 (2026-08-15): 旧实现仅 ``high == low`` 一字板才拒, 盘中封板
        (当日有波动 high!=low 但 close 封死在板价) 放行买入 —— 而实盘
        ``order_validators.validate_limit_board`` 口径是 ``ask >= upper_limit``
        拒买 (无一字板前提), 造成「回测允许、实盘被拒」的系统性口径分叉。
        回测 bar 无盘口, 以 bar close (撮合价) 近似对手价:

        - BUY: ``close >= upper_limit`` 拒 (封板买单排在巨量封单队尾, 回测不应撮合);
        - SELL: ``close <= lower_limit`` 拒 (对称)。

        保留既有豁免 (语义不变):
        - 无 bar 数据 → 放行 (对应实盘 quote 缺失, 回测 warm-up 期不误杀);
        - 无涨跌停价 (instrument_limits 未提供) → 放行 (对应实盘 limit 缺失
          WARN 放行, R4-3; 主路径 limits 注入属 H-B4 另行跟踪);
        - ``volume <= 0`` → 停牌/无成交豁免 (L-04: 无成交不构成封板);
        - NaN high/low → fail-safe 直接进 close vs limit 检查 (B-09)。
        """
        bar = self._latest_bars.get(instrument_id)
        if bar is None:
            return True, ""  # 无 bar 数据，无法判定，放行
        high, low, close, _ts, volume = bar
        # AUDIT-2026-07-17 B-09 修复: NaN high/low 时 `nan != nan` 为 True, 旧实现
        # `if high != low: return True, ""` 会误判 "非一字板" 提前放行, 跳过涨跌停
        # 方向检查. 当 OHLC 受污染 (high/low=NaN) 但 close 锁在涨/跌停价时, 本应
        # fail-safe 拒单却放行. 现NaN 视为 "无法排除锁板", 不走早退,
        # 直接进入 close vs limit 检查 (fail-safe).
        high_is_nan = _math.isnan(high) if isinstance(high, float) else False
        low_is_nan = _math.isnan(low) if isinstance(low, float) else False
        # L-04: volume 校验 —— volume<=0 表示无成交 (停牌/低流动性),
        # 不构成封板 (即使 close 停在板价, 无成交排队语义)
        if not (high_is_nan or low_is_nan) and volume is not None and volume <= 0:
            return True, ""
        limits = self._instrument_limits.get(instrument_id)
        if limits is None:
            return True, ""  # 无涨跌停价，无法判定方向，放行（graceful）
        upper_limit, lower_limit = limits
        # H-B1: 封板判定不再要求一字板 (high==low) —— 盘中封板 (close 触及
        # 板价) 同样拒, 对齐实盘对手价口径。
        if isinstance(close, float) and _math.isnan(close):
            return True, ""  # close NaN 无法判定, 放行 (与旧口径一致不误杀)
        # 涨停封板：买单拒绝（现实中排在巨量买单队列尾、几乎无法成交）
        if side == "BUY" and close >= upper_limit:
            return False, (
                f"涨停封板: {instrument_id} 价格封在 {close} >= 涨停价 {upper_limit}，"
                f"买单无法成交（巨量封单排队），回测不应撮合"
            )
        # 跌停封板：卖单拒绝（现实中排在巨量卖单队列尾、几乎无法成交）
        if side == "SELL" and close <= lower_limit:
            return False, (
                f"跌停封板: {instrument_id} 价格封在 {close} <= 跌停价 {lower_limit}，"
                f"卖单无法成交（巨量封单排队），回测不应撮合"
            )
        return True, ""

    def _reset_t_plus_1(self) -> None:
        """日期翻转时清零今日买入量（T+1 次日可卖）."""
        self._today_buy_qty.clear()

    def reset(self) -> None:
        """全量复位（on_reset / 测试用）."""
        self._latest_bars.clear()
        self._today_buy_qty.clear()
        self._current_trading_day = ""

    # ── 状态查询（测试/诊断用） ──────────────────────────────────────────

    @property
    def today_buy_qty(self) -> dict[str, int]:
        """今日买入量快照（只读视图，诊断用）."""
        return dict(self._today_buy_qty)

    @property
    def current_trading_day(self) -> str:
        return self._current_trading_day


def _trading_day_from_ns(ts_ns: int) -> str:
    """纳秒时间戳 → YYYY-MM-DD（Asia/Shanghai 民用日）.

    LOW-04 修复 (2026-07-16): 改用 ``tz_utils.CN_TZ`` (Asia/Shanghai) 而非 UTC 推
    交易日. A 股范围内结果不变 (收盘后 UTC 07:00 与 CN 15:00 同属一个民用日); 但
    扩展到夜盘品种时 UTC 跨日错误 (如北京时间次日 00:30 = UTC 前日 16:30, UTC 会
    归到前一日). CN_TZ 保证交易日与交易所本地日历对齐, 与 ``tz_utils.cn_trading_day``
    单源一致.

    BT-BE-110 (审计 2026-08-18): datetime/CN_TZ 收敛到模块顶部 —— 本函数是
    每 bar/每成交的热路径, 函数内 import 每次调用都走 sys.modules 查找。
    """
    return datetime.fromtimestamp(ts_ns / 1e9, tz=CN_TZ).strftime("%Y-%m-%d")


__all__ = ["BacktestBusinessGuard"]
