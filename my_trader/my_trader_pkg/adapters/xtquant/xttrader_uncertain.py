"""xtquant 不确定单登记子域（B3/B4/B5）.

从 ``xttrader_recovery.py`` 按内聚子域拆出（python_large_files 棘轮清偿,
2026-10-26）：登记 / 解除 / TTL 逐出 / 同标的拒新单门控四方法整体迁移,
宿主 ``XtQuantLiveExecClient`` 与测试桩经由 ``XtQuantRecoveryMixin``
继承拿到同名方法，类属性面与 MRO 可见性不变（对外契约零变化）。

拆分边界：
- 状态（``_uncertain_orders`` 登记簿）仍由 ``XtQuantRecoveryMixin._init_recovery_state``
  创建，本模块只承载行为；
- 登记簿读取走 hasattr 探测 + 直读（棘轮 private_getattr 清偿形态,
  鸭子替身缺槽安全, 语义与三参 getattr 缺省一致）。
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger("hx.xtquant.recovery")


class XtQuantUncertainMixin:
    """不确定单登记/解除/逐出/门控（宿主为 ``XtQuantLiveExecClient``）."""

    def _register_xtquant_uncertain(
        self, coid: Any, instrument_id: str, kind: str = "unknown"
    ) -> None:
        """B3：登记一笔 uncertain 订单（下单 RPC 超时 / 撤单超时）."""
        from my_trader_pkg.common.clock import clock

        reg = self._uncertain_orders if hasattr(self, "_uncertain_orders") else None
        if reg is None:
            return
        try:
            reg.register(
                str(coid),
                ts_ns=clock.wall_ns(),
                instrument_id=str(instrument_id),
                kind=kind,
            )
        except Exception as e:
            logger.warning("[xtrecover] 登记 uncertain 失败: coid=%s err=%s", coid, e)

    def _unregister_xtquant_uncertain(self, coid: Any) -> None:
        """B4：收到权威回报时解除 uncertain 登记."""
        reg = self._uncertain_orders if hasattr(self, "_uncertain_orders") else None
        if reg is None:
            return
        try:
            removed = reg.unregister(str(coid))
            if removed is not None:
                logger.info(
                    "[xtrecover] 解除 uncertain 登记: coid=%s kind=%s", coid, removed.get("kind")
                )
        except Exception as e:
            logger.warning("[xtrecover] 解除 uncertain 失败: coid=%s err=%s", coid, e)

    def _evict_xtquant_uncertain(self) -> None:
        """B5：TTL 逐出过期 uncertain 登记（新单提交前调用）."""
        reg = self._uncertain_orders if hasattr(self, "_uncertain_orders") else None
        if reg is None:
            return
        try:
            from my_trader_pkg.common.clock import clock

            reg.evict_expired(clock.wall_ns())
        except Exception as e:
            logger.debug("[xtrecover] evict_expired 异常 (non-fatal): %s", e)

    def _check_xtuncertain_gate(
        self, instrument_id_str: str, side_str: str = "", coid: Any = None
    ) -> tuple[bool, str]:
        """B5：同标的存在 uncertain 订单 → 拒新单（fail-closed）.

        Returns
        -------
        ``(blocked, reason)``：blocked=True 表示应拒绝下单.
        """
        from my_trader_pkg.common.uncertain_registry import UncertainRegistry

        reg = self._uncertain_orders if hasattr(self, "_uncertain_orders") else None
        # 仅当登记簿是真实 UncertainRegistry 才断言门控；MagicMock(spec=...) 测试
        # 替身的 _uncertain_orders 是 Mock（非注册表实例），直接跳过（不含真实
        # 状态可断言，且防 Mock 返回值不可解包炸热路径）。
        if not isinstance(reg, UncertainRegistry):
            return False, ""
        self._evict_xtquant_uncertain()
        try:
            found, matched_coid, matched_kind = reg.has_for_instrument(str(instrument_id_str))
        except Exception as e:
            # P3 (独立审计 2026-08-13): 查询异常必须 fail-closed 拒新单 —— 旧实现
            # 返回 (False, "") 放行 (fail-open), 与日志「fail-closed-ish」名实不符:
            # 登记簿损坏/查询异常时同标的敞口状态不明, 放行新单可能重复下单/双倍开仓.
            logger.error("[xtrecover] uncertain gate 查询异常 (fail-closed 拒新单): %s", e)
            return True, f"uncertain 登记簿查询异常 (fail-closed): {e}"
        if not found:
            return False, ""
        reason = (
            f"该标的存在不确定态订单 {matched_coid} (kind={matched_kind})，"
            f"等待对账确认前禁止新单（fail-closed）"
        )
        logger.error(
            "[xtrecover] uncertain 标的拒新单: inst=%s side=%s new_coid=%s blocking=%s kind=%s",
            instrument_id_str,
            side_str,
            str(coid) if coid is not None else "",
            matched_coid,
            matched_kind,
        )
        return True, reason


__all__ = ["XtQuantUncertainMixin"]
