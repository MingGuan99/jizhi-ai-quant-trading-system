"""paper 信号确认闸 (J-04 步2, 2026-09-13; PAPER_CONFIRM_GATE 默认开).

执行方案权威: ``docs/九大域留白接口J01-05执行方案_SPEC_20260913.md`` §4。
语义 (与 ebb quick_filter fire-set 同源): 开启后每笔 BUY 须过当日信号
fire-set —— D2 文件存在且非空时只认 ``state=="confirm"``; 否则回落
d15∪d1 (并集成员放行, D2 空信号文件按 ebb 同语义回落不误杀)。非成员 /
无任何信号文件 → fail-closed 拒买; SELL 永不过闸 (退出/持仓管理不受影响)。

启用状态: 2026-09-13 用户裁决「全部启用」—— paper 侧默认开
(``PAPER_CONFIRM_GATE=0`` 单点可关)。本闸只拦 Sandbox 纸面买单,
永不碰真实柜台。
"""

from __future__ import annotations

import contextlib
import logging
import threading
import time
from datetime import date
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger("my_trader_pkg.paper_confirm_gate")

PAPER_CONFIRM_GATE_ENV = "PAPER_CONFIRM_GATE"


def gate_enabled() -> bool:
    """本闸是否启用（缺省值唯一权威）：``PAPER_CONFIRM_GATE=0`` 单点可关 kill-switch。

    2026-09-13 用户裁决「全部启用」→ 缺省开。生产接线（``run_paper_portfolio``）
    必须调本函数，禁止在调用点另写 ``env_bool(...)`` 默认实参 —— 2026-09-14 审计
    实证：commit 声称「默认 False→True」但调用点仍是 ``False``，且测试是恒真断言
    （``env_bool(X, True) is True``）不覆盖接线，导致裁决未落地而门禁全绿。
    """
    from my_trader_pkg.env_utils import env_bool

    return env_bool(PAPER_CONFIRM_GATE_ENV, True)


def load_fire_set(signals_dir: Path, today: date) -> tuple[dict[str, str] | None, str]:
    """当日 fire 放行集 {裸码: state} 与口径说明 —— D2 优先→回落 d15∪d1.

    无任何信号文件 → (None, "no_signals") (fail-closed, 调用方拒所有 BUY)。
    信号读写一律走 signals_schema (禁止裸 json.loads, S3 契约)。
    """
    from my_trader_pkg.intel.signals_schema import load_signals

    stamp = today.strftime("%Y%m%d")
    d2 = load_signals(signals_dir / f"d2_{stamp}.json")
    if d2 is not None and d2.signals:
        allowed = {
            str(s.code).split(".")[0]: (s.state or "") for s in d2.signals if s.state == "confirm"
        }
        return allowed, "d2_confirm"
    out: dict[str, str] = {}
    kinds: list[str] = []
    for kind in ("d15", "d1"):
        doc = load_signals(signals_dir / f"{kind}_{stamp}.json")
        if doc is None:
            continue
        kinds.append(kind)
        for s in doc.signals:
            out.setdefault(str(s.code).split(".")[0], s.state or "")
    if not kinds:
        return None, "no_signals"
    return out, "fallback_" + "+".join(kinds)


class PaperConfirmGate:
    """BUY 信号闸: 非 fire 标的拒单; 无信号文件 fail-closed 拒所有 BUY.

    ``loader`` 注入时为**重载闸** (T3 审计 2026-09-15): 每笔 BUY 前按
    ``refresh_sec`` 冷却窗重估 fire-set —— SPEC §4 口径是「每笔买入信号前查
    当日信号文件」, 09:30 装配期一次性装载会让 d2 (ebb_pipeline 09:35 产出) /
    d15 (锚 09:31) 当日结构性缺席, 口径恒退化 fallback_d1 (首单基线
    09:51-10:03 彼时 d2 已可用)。重载失败 / no_signals 保留上一版
    (数据源故障不是空结论, pool_write_retract_guard 同纪律)。
    """

    def __init__(
        self,
        allowed: dict[str, str] | None,
        mode: str,
        *,
        loader: Callable[[], tuple[dict[str, str] | None, str]] | None = None,
        refresh_sec: float | None = None,
    ) -> None:
        self._allowed = allowed
        self._mode = mode
        self._loader = loader
        self._refresh_sec = refresh_sec
        self._last_load_ts = time.monotonic()
        self._reload_lock = threading.Lock()

    @property
    def mode(self) -> str:
        return self._mode

    def _maybe_reload_locked(self) -> None:
        if self._loader is None:
            return
        now = time.monotonic()
        if self._refresh_sec is not None and (now - self._last_load_ts) < self._refresh_sec:
            return
        self._last_load_ts = now
        try:
            allowed, mode = self._loader()
        except Exception:
            logger.warning("paper 确认闸 fire-set 重载失败, 保留上一版", exc_info=True)
            return
        if mode == "no_signals":
            logger.warning(
                "paper 确认闸重载得 no_signals (信号文件缺席/损坏), 保留上一版 (mode=%s)",
                self._mode,
            )
            return
        self._allowed = allowed
        self._mode = mode

    def check(
        self,
        instrument_id_str: str,
        side: str,
        qty_int: int,
        limit_price: float = 0.0,
    ) -> tuple[bool, str]:
        del qty_int, limit_price  # 本闸只认标的口径, 数量/价格由 cap 闸与风控管
        if str(side).upper() != "BUY":
            return True, ""
        with self._reload_lock:
            self._maybe_reload_locked()
            if self._allowed is None:
                return (
                    False,
                    f"paper_confirm_gate: 当日无信号文件 ({self._mode}), fail-closed 拒买",
                )
            plain = str(instrument_id_str or "").split(".")[0]
            if plain in self._allowed:
                return True, ""
            return False, f"paper_confirm_gate: {plain} 不在当日 fire 集 ({self._mode})"


def reloading_gate(signals_dir: Path, today: date, refresh_sec: float = 60.0) -> PaperConfirmGate:
    """生产装配入口: 构造带重载能力的确认闸 (J-04 SPEC §4「每笔 BUY 前查」口径).

    首装与重载共用 ``load_fire_set`` 单一权威; ``today`` 取装配日 (runner 当日
    15:05 自停, 不跨日)。``refresh_sec`` 默认 60s: 覆盖 d2 (09:31-10:00 逐批
    落盘) 与 d15 (09:31:02 锚) 的产出节拍, 同时不给信号目录加高频读压。
    """
    allowed, mode = load_fire_set(signals_dir, today)

    def _loader() -> tuple[dict[str, str] | None, str]:
        return load_fire_set(signals_dir, today)

    return PaperConfirmGate(allowed, mode, loader=_loader, refresh_sec=refresh_sec)


def install_paper_confirm_gate(client: Any, gate: PaperConfirmGate) -> None:
    """把确认闸包装进 Sandbox 同步 ``submit_order`` (幂等, 自持旗标).

    与 ``paper_sandbox.install_position_cap_on_submit`` 同形态但该入口硬编码
    cap 旗标与语义, 复用会互相短路 —— 本模块自带薄包装; 拒单复用
    ``paper_sandbox._reject_sandbox_order`` 权威入口 (OrderRejected 不进撮合)。
    """
    if getattr(client, "paper_confirm_gate_installed", False):
        return
    from my_trader_pkg.common.paper_sandbox import _reject_sandbox_order

    orig = client.submit_order

    def _submit(command: Any) -> Any:
        order = getattr(command, "order", None)
        if order is None:
            return orig(command)
        iid = str(getattr(order, "instrument_id", "") or "")
        side_obj = getattr(order, "side", "")
        side = str(getattr(side_obj, "name", side_obj) or "")
        qty = 0
        with contextlib.suppress(Exception):
            qty = int(order.quantity.as_double())
        passed, reason = gate.check(iid, side, qty)
        if not passed:
            logger.warning("[PAPER CONFIRM] 拒单: %s", reason)
            _reject_sandbox_order(client, command, reason)
            return None
        return orig(command)

    client.submit_order = _submit
    client.paper_confirm_gate_installed = True


__all__ = [
    "PAPER_CONFIRM_GATE_ENV",
    "PaperConfirmGate",
    "gate_enabled",
    "install_paper_confirm_gate",
    "load_fire_set",
    "reloading_gate",
]
