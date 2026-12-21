"""同账户自成交事后检测器（R8 工程债三项设计稿 §三，G2 裁定 2026-08-31）.

裁定语义（权威，勿复活旧口径）：
1. **同账户自成交 = critical**：同账户同标的 1 秒窗内反向成交对；
2. **对倒 = 跨账户**：必须具备账户关系证据才可定性，**独立检测器**，
   不与同账户检测混一个实现（账户关系证据字段属账户体系域 C 档 SPEC，
   未落地质疑前本模块不实现跨账户判定）。

定位与边界：
- **事后检测**：消费实际成交回报（xtquant on_stock_trade 观测钩子），
   抓「已成交」；与事前防线（order_validators G-08 价格交叉 +
   P1H-014 市价单 fail-close，拦「将成交」）互补、互不替代；
- **不进 pre-trade pipeline**（勿加热路径）；观测钩子 best-effort、
   非致命（检测缺席不得影响成交主链路）；
- 配对语义：滑窗 deque（与 FatFinger 滚动窗口同模式，设计稿 §3.5c
   裁定取滑窗）+ 一对一消费（每笔历史成交最多配对一次，防连环告警）；
- 告警走既有告警桥（alert_notifier + dyn_audit CAT_RISK），**不联动熔断器**
   （设计稿 §3.5b 裁定：自成交一旦发生已既成事实，联动收益存疑）。
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import deque
from typing import Any, Callable

from my_trader_pkg.env_utils import env_float

logger = logging.getLogger("hx.self_trade")

_DEFAULT_WINDOW_SEC = 1.0  # 裁定值：1 秒滑窗
_DEFAULT_MIN_NOTIONAL = 0.0  # 最小金额阈值（0=不过滤碎单）
_RECENT_EVENTS_MAX = 200  # 合规报告可见的最近检测事件上限

# P3-13（J3-12 残余 T-OBSERVE）：ts 契约防御上限。契约=epoch 秒（现值 ~1.7e9）；
# |ts| >= 1e12 必为 ms(1e12)/μs(1e15)/ns(1e18) 量级误传。
_TS_CONTRACT_UPPER = 1.0e12


def _warn_ts_out_of_contract(ts: float | None, entry: str) -> None:
    """on_fill 入参 ts 数量级/有限性契约防御——只告警不改值.

    J3-12 复核残余（j3_lowconf_recheck_20261020.md §3 N-2）：契约是 epoch 秒，
    唯一生产调用点（xttrader_callback.observe_self_trade）已显式 ns→s，当前
    非债；本防御面向**未来新增调用点**的单位回归面。选择告警而非自动除以
    1e9 归一：①归一是行为面改动，A 档敏感域「只增告警不改判向」；②静默
    归一会把调用方单位错误"修好"掩盖缺陷，且无法区分 ms/μs/ns 该除哪个；
    ③告警即可让错误调用点立即可见，滑窗判定按原值进行、漏报方向不变。
    """
    if ts is None:
        return
    ts_f = float(ts)
    if math.isfinite(ts_f) and abs(ts_f) < _TS_CONTRACT_UPPER:
        return
    logger.warning(
        "%s: ts=%r 超出 epoch 秒契约(|ts|<1e12 且须有限), 疑似误传 ms/μs/ns 级"
        "时间戳——仅告警不改值, 滑窗判定按原值进行(单位错误会使自成交/对敲"
        "告警漏报), 请调用方显式换算为秒",
        entry,
        ts,
    )


class SelfTradeDetector:
    """同账户自成交检测器（1 秒滑窗反向成交对 → CRITICAL）.

    Parameters
    ----------
    window_sec : float
        配对滑窗长度（秒），默认取 ``MT_SELF_TRADE_WINDOW_SEC``（1.0s 裁定值）.
    min_notional : float
        最小金额阈值（price*quantity），低于该值的成交不参与配对
        （过滤碎单噪音），默认取 ``MT_SELF_TRADE_MIN_NOTIONAL``（0=不过滤）.
    """

    def __init__(
        self,
        *,
        window_sec: float | None = None,
        min_notional: float | None = None,
    ) -> None:
        self._window_sec = (
            env_float("MT_SELF_TRADE_WINDOW_SEC", _DEFAULT_WINDOW_SEC)
            if window_sec is None
            else window_sec
        )
        self._min_notional = (
            env_float("MT_SELF_TRADE_MIN_NOTIONAL", _DEFAULT_MIN_NOTIONAL)
            if min_notional is None
            else min_notional
        )
        if self._window_sec <= 0:
            raise ValueError(f"window_sec 必须为正数，收到 {self._window_sec}")
        if self._min_notional < 0:
            raise ValueError(f"min_notional 不得为负，收到 {self._min_notional}")
        self._lock = threading.Lock()
        # (account_id, instrument_id) → 窗口内成交 deque（按 ts 升序追加）
        self._windows: dict[tuple[str, str], deque[dict[str, Any]]] = {}
        self._detection_count: int = 0
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=_RECENT_EVENTS_MAX)

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def detection_count(self) -> int:
        """累计检测到的自成交对数."""
        with self._lock:
            return self._detection_count

    # ── 入口（成交回报观测钩子） ─────────────────────────────────

    def on_fill(
        self,
        *,
        account_id: str,
        instrument_id: str,
        side: str,
        price: float,
        quantity: float,
        ts: float | None = None,
        order_id: str = "",
    ) -> dict[str, Any] | None:
        """记录一笔成交并检测同账户反向成交对.

        Parameters
        ----------
        account_id : str
            成交所属账户（同账户维度是 critical 判定前提）.
        instrument_id : str
            标的（如 ``600000.SH``）.
        side : str
            成交方向（``BUY`` / ``SELL``）.
        price : float
            成交价.
        quantity : float
            成交数量（股）.
        ts : float | None
            成交时间戳（epoch 秒）；缺省用当前墙钟.
        order_id : str
            关联委托号（诊断用）.

        Returns
        -------
        dict | None
            检测到自成交对时返回事件 dict（两腿明细），否则 None.
        """
        if side not in ("BUY", "SELL"):
            logger.debug("self_trade on_fill 未知 side=%r，跳过", side)
            return None
        if price < 0 or quantity <= 0:
            return None
        if self._min_notional > 0 and price * quantity < self._min_notional:
            return None  # 碎单过滤（设计稿 §3.3：默认 0=不过滤）

        # P3-13（J3-12 残余）：ts 数量级/有限性契约防御，只告警不改值。
        _warn_ts_out_of_contract(ts, "SelfTradeDetector.on_fill")
        now = ts if ts is not None else time.time()
        fill = {
            "side": side,
            "price": float(price),
            "quantity": float(quantity),
            "ts": float(now),
            "order_id": str(order_id),
        }
        opposite = "SELL" if side == "BUY" else "BUY"
        key = (str(account_id), str(instrument_id))

        with self._lock:
            window = self._windows.setdefault(key, deque())
            self._evict(window, now)
            matched = self._find_opposite(window, opposite)
            if matched is None:
                window.append(fill)
                return None
            # 一对一消费：被配对的历史成交出窗（每笔最多配对一次，防连环告警）
            window.remove(matched)
            self._detection_count += 1
            event = {
                "seq": self._detection_count,
                "account_id": key[0],
                "instrument_id": key[1],
                "gap_sec": round(now - matched["ts"], 3),
                "buy_leg": matched if matched["side"] == "BUY" else fill,
                "sell_leg": matched if matched["side"] == "SELL" else fill,
                "detected_at": time.time(),
            }
            self._recent_events.append(event)

        self._raise_alert(event)
        return event

    # ── 合规报告消费面 ───────────────────────────────────────────

    def summary(self) -> dict[str, Any]:
        """检测器摘要（compliance_report 集成只读面）."""
        with self._lock:
            return {
                "enabled": True,
                "window_sec": self._window_sec,
                "min_notional": self._min_notional,
                "detection_count": self._detection_count,
                "tracked_keys": len(self._windows),
                "recent_events": list(self._recent_events),
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _evict(self, window: deque[dict[str, Any]], now: float) -> None:
        """滑出窗口外的历史成交（deque 按 ts 升序追加，队首最旧）."""
        while window and now - window[0]["ts"] > self._window_sec:
            window.popleft()

    def _find_opposite(self, window: deque[dict[str, Any]], opposite: str) -> dict[str, Any] | None:
        for item in window:
            if item["side"] == opposite:
                return item
        return None

    def _raise_alert(self, event: dict[str, Any]) -> None:
        """CRITICAL 告警三通道（全部 best-effort，绝不影响成交主链路）."""
        msg = (
            f"账户 {event['account_id']} 标的 {event['instrument_id']} "
            f"{event['gap_sec']}s 内反向成交对：BUY@{event['buy_leg']['price']}"
            f"x{event['buy_leg']['quantity']} / SELL@{event['sell_leg']['price']}"
            f"x{event['sell_leg']['quantity']}"
        )
        logger.error("[SELF_TRADE] 同账户自成交: %s", msg)
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            _send_alert(
                title="合规告警: 同账户自成交",
                message=msg,
                level="critical",
                category="compliance",
            )
        except Exception:
            logger.warning(
                "self_trade send_alert 失败(非致命, 但**对倒合规告警未送达**): "
                "请核查告警通道可用性",
                exc_info=True,
            )
        try:
            from my_trader_pkg.common.dyn_audit import CAT_RISK, get_dyn_audit_emitter

            get_dyn_audit_emitter().emit(
                category=CAT_RISK,
                event="SELF_TRADE_DETECTED",
                severity="CRITICAL",
                payload=event,
            )
        except Exception:
            logger.warning(
                "self_trade dyn_audit emit 失败(非致命, 但**对倒事件未入审计流**): "
                "请核查 dyn_audit 可用性",
                exc_info=True,
            )


# ── 全局单例 ─────────────────────────────────────────────────────────────────

_detector: SelfTradeDetector | None = None
_detector_lock = threading.Lock()


def get_self_trade_detector(**kwargs: Any) -> SelfTradeDetector:
    """获取全局 SelfTradeDetector 单例（首次调用 kwargs 生效）."""
    global _detector
    if _detector is None:
        with _detector_lock:
            if _detector is None:
                _detector = SelfTradeDetector(**kwargs)
    return _detector


def reset_self_trade_detector_for_tests() -> None:
    """测试用：重置全局单例（检测器 1 与 2 都要复位——独立审计 blocker：

    漏复位检测器 2 会把注入的假 evidence_fn 泄漏给同会话后续测试，腐蚀
    「证据=critical 前提」钉的有效性）。"""
    global _detector, _wash_detector
    with _detector_lock:
        _detector = None
    with _wash_detector_lock:
        _wash_detector = None


__all__ = [
    "SelfTradeDetector",
    "WashTradingDetector",
    "get_self_trade_detector",
    "get_wash_trading_detector",
    "reset_self_trade_detector_for_tests",
]


# ═══════════════════════════════════════════════════════════════════════
# 检测器 2：对倒（跨账户，独立实现，R8 工程债三项 §3.3 · G2 裁定 2026-08-31）
# ═══════════════════════════════════════════════════════════════════════

_DEFAULT_WASH_WINDOW_SEC = 3.0  # 跨账户窗比同账户宽（设计稿 §3.3 建议 3s）
_DEFAULT_WASH_MIN_SYMMETRY = 0.7  # 金额对称度下限（min/max notional ≥ 0.7）


class WashTradingDetector:
    """对倒检测器（跨账户，与同账户自成交检测器**独立实现、不共享判定逻辑**）.

    裁定语义（G2 2026-08-31 + 2026-09-07 用户裁决落地）：
    - **前提 = 账户关系证据**（ACCOUNT_CATALOG 的 RELATED_ACCOUNT_GROUPS，
      ``accounts_related`` 对称闭包）——无证据不得报 critical，只留观察级
      痕迹（防误伤正常跨账户对手方交易）；
    - 判定：跨账户同标的反向成交对 + 时间窗（``MT_WASH_TRADE_WINDOW_SEC``
      默认 3s）+ 金额对称度（``MT_WASH_TRADE_MIN_SYMMETRY`` 默认 0.7）→
      有关系证据 = CRITICAL「对倒嫌疑」；无证据 = INFO 观察；
    - 与检测器 1 同模块不同类，共享的只有「滑窗 deque + 一对一消费」的
      窗口基础设施形态，判定逻辑零共享（裁定要求）。

    Parameters
    ----------
    window_sec : float | None
        配对滑窗秒数，默认取 env（3.0s）.
    min_symmetry : float | None
        金额对称度下限（两腿 notional 较小者/较大者），默认取 env（0.7）.
    evidence_fn : Callable[[str, str], bool] | None
        账户关系证据函数（默认惰性接 intel.nt_sim_accounts.accounts_related；
        注入假实现供测试）.
    """

    def __init__(
        self,
        *,
        window_sec: float | None = None,
        min_symmetry: float | None = None,
        evidence_fn: Callable[[str, str], bool] | None = None,
    ) -> None:
        self._window_sec = (
            env_float("MT_WASH_TRADE_WINDOW_SEC", _DEFAULT_WASH_WINDOW_SEC)
            if window_sec is None
            else window_sec
        )
        self._min_symmetry = (
            env_float("MT_WASH_TRADE_MIN_SYMMETRY", _DEFAULT_WASH_MIN_SYMMETRY)
            if min_symmetry is None
            else min_symmetry
        )
        if self._window_sec <= 0:
            raise ValueError(f"window_sec 必须为正数，收到 {self._window_sec}")
        if not 0 < self._min_symmetry <= 1:
            raise ValueError(f"min_symmetry 须在 (0,1]，收到 {self._min_symmetry}")
        self._evidence_fn = evidence_fn
        self._lock = threading.Lock()
        # instrument_id → 窗口内成交 deque（跨账户混窗，按标的聚合）
        self._windows: dict[str, deque[dict[str, Any]]] = {}
        self._suspect_count: int = 0
        self._observation_count: int = 0
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=_RECENT_EVENTS_MAX)

    # ── 属性 ─────────────────────────────────────────────────────

    @property
    def suspect_count(self) -> int:
        """有关系证据的对倒嫌疑计数."""
        with self._lock:
            return self._suspect_count

    @property
    def observation_count(self) -> int:
        """无证据的跨账户反向对观察计数."""
        with self._lock:
            return self._observation_count

    # ── 证据源 ───────────────────────────────────────────────────

    def _related(self, account_a: str, account_b: str) -> bool:
        if self._evidence_fn is not None:
            return bool(self._evidence_fn(account_a, account_b))
        try:
            from my_trader_pkg.intel.nt_sim_accounts import accounts_related

            return accounts_related(account_a, account_b)
        except Exception:
            logger.debug("账户关系证据查询失败，按无证据处理(观察级)", exc_info=True)
            return False

    # ── 入口 ─────────────────────────────────────────────────────

    def on_fill(
        self,
        *,
        account_id: str,
        instrument_id: str,
        side: str,
        price: float,
        quantity: float,
        ts: float | None = None,
        order_id: str = "",
    ) -> dict[str, Any] | None:
        """记录一笔成交并检测跨账户反向成交对.

        Returns: dict（含 ``kind``: "suspect"|"observation"）或 None。
        """
        if side not in ("BUY", "SELL"):
            return None
        if price < 0 or quantity <= 0:
            return None
        # P3-13（J3-12 残余）：ts 数量级/有限性契约防御，只告警不改值。
        _warn_ts_out_of_contract(ts, "WashTradingDetector.on_fill")
        now = ts if ts is not None else time.time()
        fill: dict[str, Any] = {
            "account_id": str(account_id),
            "side": side,
            "notional": float(price) * float(quantity),
            "price": float(price),
            "quantity": float(quantity),
            "ts": float(now),
            "order_id": str(order_id),
        }
        opposite = "SELL" if side == "BUY" else "BUY"
        key = str(instrument_id)

        with self._lock:
            window = self._windows.setdefault(key, deque())
            self._evict(window, now)
            matched = self._find_symmetric_cross_opposite(window, opposite, fill)
            if matched is None:
                window.append(fill)
                return None
            # 一对一消费：配对成功的历史腿出窗（每笔最多配对一次，防连环告警）
            window.remove(matched)
            symmetry = min(fill["notional"], matched["notional"]) / max(
                fill["notional"], matched["notional"]
            )
            event = {
                "instrument_id": key,
                "gap_sec": round(now - matched["ts"], 3),
                "symmetry": round(symmetry, 3),
                "buy_leg": matched if matched["side"] == "BUY" else fill,
                "sell_leg": matched if matched["side"] == "SELL" else fill,
                "evidence": self._related(str(matched["account_id"]), fill["account_id"]),
                "detected_at": time.time(),
            }
            if event["evidence"]:
                self._suspect_count += 1
                event["kind"] = "suspect"
                event["seq"] = self._suspect_count
            else:
                self._observation_count += 1
                event["kind"] = "observation"
                event["seq"] = self._observation_count
            self._recent_events.append(event)

        if event["evidence"]:
            self._raise_suspect_alert(event)
        else:
            logger.info(
                "[WASH_TRADE] 跨账户反向成交对（无关系证据，观察级）: %s↔%s %s %ss "
                "BUY@%s x%s / SELL@%s x%s",
                event["buy_leg"]["account_id"],
                event["sell_leg"]["account_id"],
                event["instrument_id"],
                event["gap_sec"],
                event["buy_leg"]["price"],
                event["buy_leg"]["quantity"],
                event["sell_leg"]["price"],
                event["sell_leg"]["quantity"],
            )
        return event

    # ── 合规报告消费面 ───────────────────────────────────────────

    def summary(self) -> dict[str, Any]:
        with self._lock:
            return {
                "window_sec": self._window_sec,
                "min_symmetry": self._min_symmetry,
                "suspect_count": self._suspect_count,
                "observation_count": self._observation_count,
                "recent_event_count": len(self._recent_events),
            }

    # ── 内部 ─────────────────────────────────────────────────────

    def _evict(self, window: deque[dict[str, Any]], now: float) -> None:
        while window and now - window[0]["ts"] > self._window_sec:
            window.popleft()

    def _find_cross_opposite(
        self, window: deque[dict[str, Any]], opposite: str, incoming_account: str
    ) -> dict[str, Any] | None:
        for item in window:
            if item["side"] == opposite and item["account_id"] != incoming_account:
                return item
        return None

    def _find_symmetric_cross_opposite(
        self, window: deque[dict[str, Any]], opposite: str, incoming: dict[str, Any]
    ) -> dict[str, Any] | None:
        """首个「跨账户反向且金额对称」的候选腿（对称度不足继续扫，防漏检）.

        独立审计观察项 1/2 清偿：候选腿逐一评估（首匹配不回溯会漏检窗内
        后续真对——[小量腿, 匹配腿] 撞小量腿失败即弃是完备性缺口）；
        两腿 notional 皆 0 的除零面同步守卫（0 价腿不参与配对）。
        """
        for item in window:
            if item["side"] != opposite or item["account_id"] == incoming["account_id"]:
                continue
            denom = max(incoming["notional"], item["notional"])
            if denom <= 0:
                continue
            if min(incoming["notional"], item["notional"]) / denom >= self._min_symmetry:
                return item
        return None

    def _raise_suspect_alert(self, event: dict[str, Any]) -> None:
        """CRITICAL「对倒嫌疑」告警（仅有关系证据时；best-effort 三通道）."""
        msg = (
            f"标的 {event['instrument_id']} {event['gap_sec']}s 内跨账户反向成交对"
            f"（关系证据在案）：BUY {event['buy_leg']['account_id']}@{event['buy_leg']['price']}"
            f"x{event['buy_leg']['quantity']} / SELL {event['sell_leg']['account_id']}"
            f"@{event['sell_leg']['price']}x{event['sell_leg']['quantity']} "
            f"对称度 {event['symmetry']}"
        )
        logger.critical("[WASH_TRADE] 对倒嫌疑: %s", msg)
        try:
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            _send_alert(
                title="合规告警: 对倒嫌疑（跨账户）",
                message=msg,
                level="critical",
                category="compliance",
            )
        except Exception:
            logger.warning(
                "wash_trading send_alert 失败(非致命, 但**跨账户对倒告警未送达**): "
                "请核查告警通道可用性",
                exc_info=True,
            )
        try:
            from my_trader_pkg.common.dyn_audit import CAT_RISK, get_dyn_audit_emitter

            get_dyn_audit_emitter().emit(
                category=CAT_RISK,
                event="WASH_TRADE_SUSPECTED",
                severity="CRITICAL",
                payload=event,
            )
        except Exception:
            logger.warning(
                "wash_trading dyn_audit emit 失败(非致命, 但**对倒事件未入审计流**): "
                "请核查 dyn_audit 可用性",
                exc_info=True,
            )


# ── 全局单例（检测器 2） ────────────────────────────────────────────────────

_wash_detector: WashTradingDetector | None = None
_wash_detector_lock = threading.Lock()


def get_wash_trading_detector(**kwargs: Any) -> WashTradingDetector:
    """获取全局 WashTradingDetector 单例（首次调用 kwargs 生效）."""
    global _wash_detector
    if _wash_detector is None:
        with _wash_detector_lock:
            if _wash_detector is None:
                _wash_detector = WashTradingDetector(**kwargs)
    return _wash_detector
