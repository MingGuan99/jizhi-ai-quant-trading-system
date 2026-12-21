"""运行时不变量校验框架 —— 自定义检查注册 + 违规告警出口.

生产接线：引擎 B14 循环（``run_hft_engine._runtime_invariant_loop``）每 10s 调
``check_all()``，注册的是审计流自身健康检查（``emit_count`` / ``seq`` 单调 +
``write_fail`` 有界）。违规出口 = dyn_audit emitter（``INVARIANT_VIOLATION``）
+ ``send_alert(level="critical")``。

O-1 裁决（2026-09-17）：本模块原有四个业务校验方法
（``check_order_state_transition`` / ``check_position_identity`` /
``check_t1_sellable`` / ``check_funds_non_negative``）**已退役** —— 四者的语义
均已被更强、且生产在用的权威实现覆盖，且接线会撞「禁止同语义双实现」红线：

- **订单状态转换**：NautilusTrader 框架级强制（``Order.apply()`` 的
  ``FiniteStateMachine(_ORDER_STATE_TABLE)``，非法转换抛 ``InvalidStateTrigger``
  并被 ``execution/engine.pyx`` 丢弃）。事后检查只能看到**已接受**的转换，
  检出能力为零；且旧表把 ``CANCELLED`` 写成终态，与 NT「撤后补成交」的真实
  世界语义相反（本仓 ``adapters/xtquant/xttrader_lifecycle.py`` 专门处理该序列）。
- **持仓恒等**（``opening + ΣBUY − ΣSELL == current``）：``reconciliation/
  eod_reconciliation.py`` 有等价恒等式（且多计公司行为、带容差），盘中由
  ``reconciliation/intraday_position_reconcile.py``（B13）以**柜台真值**逐标的
  比对 + 告警，次日由 ``eod_drift_gate`` fail-closed 阻断 —— 均强于本地自洽检查。
- **T+1 可卖量**：``risk/engine_position_guard.py::check_can_sell_t_plus_1`` 是
  下单前原子否决（含在途卖单预扣、持仓未知 fail-closed），
  ``.trae/rules/authority_sources.md`` 明示「可卖量/当日买入计账」权威在此与
  ``strategies/close_order_utils``，**新代码禁止再自建**。
- **资金非负**：**A 股现货**三个写入口均已被 fail-closed 拒收
  （``adapters/xtquant/xttrader_callback.py`` / ``adapters/xtquant/fund_query.py``
  / ``adapters/common/fund_query.py`` 的 ``v < 0`` 守卫）。**CTP 期货通道不在本
  判定覆盖域内**：负权益（穿仓）是期货的预期状态，``adapters/ctp/execution_wiring.py``
  对 ``Balance < 0`` 有显式分支并照常上报 ``AccountBalance`` —— 本方法退役
  **不意味着**期货域已获得负资金守卫（该域按自身风险模型处理）。故此处只作
  「A 股现货侧违规条件生产不可达」的窄断言，不得读成全仓无负资金路径。

四域权威指针见 ``.trae/rules/authority_sources.md``；裁决依据见
``docs/audit-archive/batch-20260930/引擎核心装配层审计_发现台账_20260916.md``（O-1）。
"""

from __future__ import annotations

import contextlib
import logging
import time
from typing import Any, Callable

logger = logging.getLogger("hx.runtime_invariant")


class RuntimeInvariantChecker:
    """运行时不变量校验器（自定义检查注册框架）.

    Parameters
    ----------
    emitter : object | None
        dyn_audit emitter，违规时发射事件。
    """

    def __init__(self: Any, emitter: Any = None) -> None:
        self._emitter = emitter
        self._violation_count: int = 0
        self._check_count: int = 0
        self._custom_checks: list[tuple[str, Callable[[], bool]]] = []

    # ── Properties ────────────────────────────────────────────────

    @property
    def violation_count(self) -> int:
        """累计违规次数."""
        return self._violation_count

    @property
    def check_count(self) -> int:
        """累计校验调用次数."""
        return self._check_count

    # ── 通用注册接口 ─────────────────────────────────────────

    def register(self, name: str, predicate: Callable[[], bool]) -> None:
        """注册自定义不变量检查.

        Parameters
        ----------
        name : str
            检查名称.
        predicate : Callable[[], bool]
            返回 True 表示通过，False 表示违规.
        """
        self._custom_checks.append((name, predicate))

    def check_all(self) -> None:
        """执行所有已注册的自定义不变量检查."""
        self._check_count += 1
        for name, pred in self._custom_checks:
            try:
                if not pred():
                    self._violation_count += 1
                    self._emit_violation(
                        severity="ERROR",
                        payload={
                            "check": name,
                            "violation_seq": self._violation_count,
                            "ts_ns": time.time_ns(),
                        },
                    )
            except Exception as e:
                logger.warning("invariant check %r error: %s", name, e)
                self._violation_count += 1
                self._emit_violation(
                    severity="ERROR",
                    payload={
                        "check": name,
                        "error": str(e),
                        "violation_seq": self._violation_count,
                        "ts_ns": time.time_ns(),
                    },
                )

    # ── Internal ──────────────────────────────────────────────────

    def _emit_violation(self, severity: str, payload: dict[str, Any]) -> None:
        """发射违规事件."""
        if self._emitter is not None:
            # RIC-02 (audit 2026-09-16): emit 失败留痕且不得跳过 send_alert
            # 告警通道（PIM._emit 同款防御: 生产 DynAuditEmitter 契约不抛,
            # 测试桩/未来 emitter 抛异常时不得反噬 check_all）。
            try:
                self._emitter.emit(
                    category="RECONCILE",
                    event="INVARIANT_VIOLATION",
                    severity=severity,
                    payload=payload,
                )
            except Exception as _emit_err:
                logger.debug("invariant emitter emit error: %s", _emit_err)
        # XF-006 修复（独立审计 2026-08-16）：INVARIANT_VIOLATION 此前生产零消费方
        # （仅写无人读的 dyn_audit JSONL）。此处是 check_all 与 4 个内置业务校验的
        # 公共违规出口，一处接 send_alert 覆盖全部。告警通道自身故障不得影响
        # 校验主链路（suppress）；AlertNotifier 内置 300s 去重窗口防刷屏。
        with contextlib.suppress(Exception):
            from my_trader_pkg.adapters.alert_notifier import send_alert as _send_alert

            _send_alert(
                title=f"运行时不变量违规: {payload.get('check', 'unknown')}",
                message=str(payload),
                level="critical",
                category="reconcile",
            )
